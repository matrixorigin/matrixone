// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/prashantv/gostub"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/publication"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type publicationSQLMock struct {
	*mock_frontend.MockBackgroundExec
}

func (m publicationSQLMock) execWithProcessHook(ctx context.Context, sql string, _ backExecProcessHook) error {
	return m.Exec(ctx, sql)
}

func mockPublicationTargetRows(bh *backgroundExecTest, ids ...int32) {
	rows := make([][]interface{}, 0, len(ids))
	for _, id := range ids {
		rows = append(rows, []interface{}{int64(id)})
	}
	sql := "select account_id from mo_catalog.mo_account where account_id in (" + pubsub.JoinAccountIds(ids) + ")"
	bh.sql2result[sql] = newMrsForRestoreStringRows([]string{"account_id"}, rows)
	bh.sql2result[sql+" for share"] = bh.sql2result[sql]
}

func TestLockPublicationTargetAccounts(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 7)
	bh := &backgroundExecTest{}
	bh.init()
	require.NoError(t, lockPublicationTargetAccounts(ctx, bh, nil, false))
	const query = "select account_id from mo_catalog.mo_account where account_id in (3,8)"
	targets := map[int32]*pubsub.AccountInfo{8: {Id: 8}, 3: {Id: 3}}
	mockPublicationTargetRows(bh, 3, 8)
	require.NoError(t, lockPublicationTargetAccounts(ctx, bh, targets, true))
	require.NoError(t, lockPublicationTargetAccounts(ctx, bh, targets, false))
	bh.sql2result[query] = newMrsForRestoreStringRows([]string{"account_id"}, [][]interface{}{{int64(3)}})
	require.True(t, moerr.IsMoErrCode(lockPublicationTargetAccounts(ctx, bh, targets, false), moerr.ErrTxnNeedRetry))
	fail := errors.New("locking read failed")
	bh.sql2err[query] = fail
	require.ErrorIs(t, lockPublicationTargetAccounts(ctx, bh, targets, false), fail)
}

func TestIsUserDatabaseType(t *testing.T) {
	for _, version := range []int64{defines.MORPCVersion74, defines.MORPCVersion75} {
		require.True(t, isUserDatabaseType("", version))
		require.False(t, isUserDatabaseType(catalog.SystemDBTypeSubscription, version))
		require.False(t, isUserDatabaseType("unknown", version))
	}
	require.False(t, isUserDatabaseType(catalog.SystemDBTypeDataBranch, defines.MORPCVersion74))
	require.True(t, isUserDatabaseType(catalog.SystemDBTypeDataBranch, defines.MORPCVersion75))
}

func TestPublicationMutationUsesLifecycleOwnerTxn(t *testing.T) {
	for _, testCase := range []struct {
		name string
		run  func(context.Context, *Session) error
	}{
		{
			name: "alter",
			run: func(ctx context.Context, ses *Session) error {
				return doAlterPublication(ctx, ses, &tree.AlterPublication{})
			},
		},
		{
			name: "drop",
			run: func(ctx context.Context, ses *Session) error {
				return doDropPublication(ctx, ses, &tree.DropPublication{})
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ctx := context.Background()
			ses := newTestSession(t, ctrl)
			defer ses.Close()
			ses.SetTenantInfo(&TenantInfo{
				Tenant:      sysAccountName,
				DefaultRole: moAdminRoleName,
			})
			bh := &backgroundExecTest{}
			bh.init()
			beginErr := errors.New("begin failed")
			bh.sql2err["begin;"] = beginErr
			oldNewBackgroundExec := NewBackgroundExec
			defer func() { NewBackgroundExec = oldNewBackgroundExec }()
			forcedPessimisticRC := false
			NewBackgroundExec = func(_ context.Context, _ FeSession, opts ...*BackgroundExecOption) BackgroundExec {
				for _, opt := range opts {
					forcedPessimisticRC = forcedPessimisticRC || opt != nil && opt.forcePessimisticRC
				}
				return bh
			}

			err := testCase.run(ctx, ses)
			require.ErrorIs(t, err, beginErr)
			require.True(t, forcedPessimisticRC)
		})
	}
}

const publicationExtraColumnSQL = "select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = 'extra'"

func Test_doCreatePublication(t *testing.T) {
	mockedAccountsResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(2)).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return("sys", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(2)).Return("open", nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(3)).Return(uint64(1), nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(4)).Return(true, nil).AnyTimes()

		er.EXPECT().GetInt64(gomock.Any(), uint64(1), uint64(0)).Return(int64(1), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(1)).Return("acc1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(2)).Return("open", nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(1), uint64(3)).Return(uint64(1), nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(1), uint64(4)).Return(true, nil).AnyTimes()
		return []interface{}{er}
	}

	mockedDbResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(0)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return(catalog.SystemDBTypeDataBranch, nil).AnyTimes()
		return []interface{}{er}
	}

	mockedTblResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(2)).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return("t1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(0)).Return("t2", nil).AnyTimes()
		return []interface{}{er}
	}

	mockedPublicationRelations := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(2)).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return("t1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return(catalog.SystemOrdinaryRel, nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(2)).Return("", nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(3)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(4)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(0)).Return("t2", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(1)).Return(catalog.SystemOrdinaryRel, nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(2)).Return("", nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(1), uint64(3)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(1), uint64(4)).Return(uint64(0), nil).AnyTimes()
		return []interface{}{er}
	}

	mockedSubInfoResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(0)).AnyTimes()
		return []interface{}{er}
	}

	convey.Convey("check create publication", t, func() {
		lockStub := gostub.StubFunc(&lockPublicationDatabase, catalog.SystemDBTypeDataBranch, nil)
		defer lockStub.Reset()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Service().Return("").AnyTimes()
		// get all accounts
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedAccountsResults(ctrl))
		bh.EXPECT().GetExecResultSet().Return([]interface{}{newMrsForRestoreStringRows([]string{"account_id"}, [][]interface{}{{int64(1)}})})
		// get db id and type
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedDbResults(ctrl))
		// show tables
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedTblResults(ctrl))
		// publication view scope relations
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedPublicationRelations(ctrl))
		// publication view scope stability re-read
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedPublicationRelations(ctrl))
		// insert into mo_pubs
		bh.EXPECT().GetExecResultSet().Return(nil) // pre-extra catalog
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		// getSubInfosFromPub
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedSubInfoResults(ctrl))
		// insertMoSubs
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

		stmts, err := mysql.Parse(ctx, "create publication pub1 database db1 table t1 account all comment 'this is comment'", 1)
		if err != nil {
			return
		}

		err = createPublication(ctx, bh, stmts[0].(*tree.CreatePublication), int64(1))
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestCreatePublicationRejectsMissingContextAccount(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := defines.AttachAccount(context.Background(), 99, 1, 2)
	bh := mock_frontend.NewMockBackgroundExec(ctrl)
	er := mock_frontend.NewMockExecResult(ctrl)
	er.EXPECT().GetRowCount().Return(uint64(0))
	bh.EXPECT().ClearExecResultSet()
	bh.EXPECT().Exec(gomock.Any(), getAccountIdNamesSql).Return(nil)
	bh.EXPECT().GetExecResultSet().Return([]interface{}{er})

	stmts, err := mysql.Parse(ctx, "create publication pub1 database db1 account all", 1)
	require.NoError(t, err)
	defer freeStatements(stmts)

	err = createPublication(ctx, bh, stmts[0].(*tree.CreatePublication), int64(1))
	require.ErrorContains(t, err, "account 99 does not exist")
}

// TestPublicationCreateValidatesTableScope pins which CREATE PUBLICATION
// shapes createPublication certifies under the caller-provided
// lower_case_table_names mode: only an explicit table list of a named
// database. Replay paths (PITR and snapshot restore) rely on this predicate
// to resolve the replay executor's mode exactly then, so an account-level
// publication or a TABLE * whole-database list - both certifying nothing -
// must keep replaying when the executor cannot name a mode (issue #27767
// CI: a PITR account-level replay began failing with the mode-unavailable
// error).
func TestPublicationCreateValidatesTableScope(t *testing.T) {
	parseCreate := func(sql string) *tree.CreatePublication {
		stmts, err := mysql.Parse(context.Background(), sql, 1)
		require.NoError(t, err)
		t.Cleanup(func() { freeStatements(stmts) })
		cp, ok := stmts[0].(*tree.CreatePublication)
		require.True(t, ok)
		return cp
	}

	require.False(t, publicationCreateValidatesTableScope(
		parseCreate("create publication pub1 database * account all")),
		"account-level publications certify no table scope")

	require.False(t, publicationCreateValidatesTableScope(
		parseCreate("create publication pub1 database db1 account acc1")),
		"a publication without a table list publishes the whole database")

	require.False(t, publicationCreateValidatesTableScope(
		parseCreate("create publication pub1 database db1 table `*` account acc1")),
		"TABLE * is the whole-database scope by construction")

	require.True(t, publicationCreateValidatesTableScope(
		parseCreate("create publication pub1 database db1 table t1 account acc1")),
		"an explicit table list is certified")

	require.True(t, publicationCreateValidatesTableScope(
		parseCreate("create publication pub1 database db1 table t1,t2 account acc1")),
		"an explicit multi-table list is certified")

	// Account level publications cannot carry a table list at all: the
	// statement is refused by createPublication before any scope validation,
	// so the replay must not resolve a mode for it either. Construct it
	// directly because the persisted CREATE SQL never spells this shape.
	accountLevelWithTables := &tree.CreatePublication{
		Database: "*",
		Table:    tree.TableNames{{ObjectName: "t1"}},
	}
	require.False(t, publicationCreateValidatesTableScope(accountLevelWithTables),
		"an account-level statement with tables is refused before validation")
}

func newCreatePublicationIfNotExistsTest(
	t *testing.T,
	ifNotExists bool,
	existing bool,
) (*backgroundExecTest, context.Context, *tree.CreatePublication) {
	t.Helper()
	lockStub := gostub.StubFunc(&lockPublicationDatabase, "", nil)
	t.Cleanup(lockStub.Reset)

	ctx := defines.AttachAccount(context.Background(), sysAccountID, rootID, moAdminRoleID)

	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[getAccountIdNamesSql] = newMrsForGetAllAccounts([][]interface{}{
		{int64(sysAccountID), sysAccountName, "open", uint64(1), nil},
		{int64(1), "acc1", "open", uint64(1), nil},
	})
	mockPublicationTargetRows(bh, 1)
	dbSQL, err := getSqlForGetDbIdAndType(ctx, "db1", true, uint64(sysAccountID))
	require.NoError(t, err)
	bh.sql2result[dbSQL] = newMrsForRestoreStringRows(
		[]string{"dat_id", "dat_type"},
		[][]interface{}{{uint64(7), ""}},
	)
	bh.sql2result["show tables from `db1`"] = newMrsForRestoreStringRows(
		[]string{"Tables_in_db1"},
		[][]interface{}{{"t1"}},
	)
	bh.sql2result[publicationRelationsSQL("db1", sysAccountID)] = newMrsForRestoreStringRows(
		[]string{"relname", "relkind", "viewdef", "rel_id", "rel_version"},
		[][]interface{}{{"t1", catalog.SystemOrdinaryRel, "", uint64(0), uint64(0)}},
	)
	bh.sql2result[publicationRelationsSQL("db1", 1)] = newMrsForRestoreStringRows(
		[]string{"relname", "relkind", "viewdef", "rel_id", "rel_version"},
		[][]interface{}{{"t1", catalog.SystemOrdinaryRel, "", uint64(0), uint64(0)}},
	)

	columnCheckSQL := "select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = 'account_name'"
	bh.sql2result[columnCheckSQL] = newMrsForRestoreStringRows(
		[]string{"exists"}, [][]interface{}{{1}},
	)
	pubSQL := fmt.Sprintf(getPubInfoSql, sysAccountID) + " and pub_name = 'pub1'"
	if existing {
		bh.sql2result[pubSQL] = newMrsForRestoreStringRows(
			[]string{"account_id", "account_name", "pub_name", "database_name", "database_id", "table_list", "account_list", "created_time", "update_time", "owner", "creator", "comment"},
			[][]interface{}{{int64(sysAccountID), sysAccountName, "pub1", "db1", uint64(7), "t1", pubsub.AccountAll, "", nil, uint64(0), uint64(0), "original"}},
		)
	} else {
		bh.sql2result[pubSQL] = newMrsForRestoreStringRows(
			[]string{"account_id", "account_name", "pub_name", "database_name", "database_id", "table_list", "account_list", "created_time", "update_time", "owner", "creator", "comment"},
			nil,
		)
	}

	createSQL := "create publication "
	if ifNotExists {
		createSQL += "if not exists "
	}
	createSQL += "pub1 database db1 table t1 account all"
	statements, err := mysql.Parse(ctx, createSQL, 1)
	require.NoError(t, err)
	t.Cleanup(func() { freeStatements(statements) })
	require.Len(t, statements, 1)
	return bh, ctx, statements[0].(*tree.CreatePublication)
}

func TestCreatePublicationIfNotExistsSkipsExistingPublication(t *testing.T) {
	bh, ctx, stmt := newCreatePublicationIfNotExistsTest(t, true, true)

	require.NoError(t, createPublication(ctx, bh, stmt, int64(1)))
	for _, sql := range bh.executedSQLs {
		require.NotContains(t, sql, "select account_id from mo_catalog.mo_account where account_id in")
		require.NotContains(t, sql, "insert into mo_catalog.mo_pubs")
		require.NotContains(t, sql, "mo_catalog.mo_subs")
	}
}

func TestPublicationInsertSourceMetadata(t *testing.T) {
	for _, tc := range []struct {
		name, db, raw, wantExtra string
		foreign, legacy          bool
	}{
		{name: "local sys", db: "db1", wantExtra: `'{"source_account_id":0}'`},
		{name: "foreign", db: "db1", foreign: true, wantExtra: `'{"source_account_id":1}'`},
		{name: "account level", db: "*", wantExtra: "NULL"},
		{name: "pre-column", db: "db1", legacy: true},
		{name: "restored destination replaces historical owner", db: "db1",
			raw: `{"next":18446744073709551615,"source_account_id":37}`, wantExtra: `'{"next":18446744073709551615,"source_account_id":0}'`},
		{name: "account level restore keeps extensions", db: "*",
			raw: `{"source_account_id":37,"future":{"v":"O'Brien"}}`, wantExtra: `'{"future":{"v":"O''Brien"}}'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh, ctx, _ := newCreatePublicationIfNotExistsTest(t, false, false)
			ctx = defines.AttachAccount(ctx, sysAccountID, 56, 42)
			if !tc.legacy {
				bh.sql2result[publicationExtraColumnSQL] = newMrsForRestoreStringRows([]string{"1"}, [][]interface{}{{1}})
			}
			if tc.foreign {
				bh.sql2result[fmt.Sprintf(getDbIdAndTypFormat, tc.db, 0)] = newMrsEmpty()
				bh.sql2result[fmt.Sprintf(getDbIdAndTypFormat, tc.db, 1)] = newMrsForRestoreStringRows(
					[]string{"dat_id", "dat_type"}, [][]interface{}{{uint64(8), ""}})
			}
			pub := &pubsub.PubInfo{
				PubName: "pub1", DbName: tc.db, TablesStr: pubsub.TableAll, SubAccountsStr: "acc1", Comment: "note",
				Extra: tc.raw,
			}
			stop := errors.New("insert reached")
			bh.sqlPrefixErr["insert into mo_catalog.mo_pubs"] = stop
			if tc.raw == "" {
				stmt := publicationStatementForReplay(pub)
				t.Cleanup(stmt.Free)
				require.ErrorIs(t, createPublication(ctx, bh, stmt, 1), stop)
			} else {
				require.ErrorIs(t, createPublicationFromRestoreInfo(ctx, bh, pub, 42, nil), stop)
			}
			insert := bh.executedSQLs[len(bh.executedSQLs)-1]
			if tc.legacy {
				require.NotContains(t, insert, "extra")
				require.Contains(t, insert, "now(), 42, 56, 'note');")
			} else {
				require.Contains(t, insert, "owner, creator, comment, extra)")
				require.Contains(t, insert, "now(), 42, 56, 'note', "+tc.wantExtra+");")
			}
		})
	}
}

func TestPublicationAlterSourceAssignment(t *testing.T) {
	old := uint32(7)
	t.Run("JSON null is not an object to patch", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[publicationExtraColumnSQL] = newMrsForRestoreStringRows([]string{"1"}, [][]interface{}{{1}})
		pub := &pubsub.PubInfo{DbName: "old", Extra: "null"}
		_, err := publicationSourceAssignment(defines.AttachAccountId(t.Context(), 7), bh, pub, "new", 13)
		require.ErrorContains(t, err, "expected an object")
	})
	for _, tc := range []struct {
		name, oldDB, db, raw, want string
		hint                       *uint32
		legacy, readExtra          bool
	}{
		{name: "unrelated", oldDB: "db", db: "db", hint: &old},
		{name: "wildcard unchanged", oldDB: "*", db: "*"},
		{name: "wildcard with future keys", oldDB: "*", db: "*", raw: `{"future":false}`},
		{name: "wildcard with explicit null key", oldDB: "*", db: "*", raw: `{"source_account_id":null,"future":false}`, readExtra: true,
			want: `, database_name = '*', database_id = 0, extra = '{"future":false}'`},
		{name: "backfill missing hint", oldDB: "db", db: "db",
			want: ", database_name = 'db', database_id = 1, extra = json_set(coalesce(extra, json_object()), '$.source_account_id', 7)"},
		{name: "database rebind", oldDB: "db", db: "newdb", hint: &old,
			want: ", database_name = 'newdb', database_id = 1, extra = json_set(coalesce(extra, json_object()), '$.source_account_id', 7)"},
		{name: "pre-column rebind", oldDB: "db", db: "newdb", legacy: true,
			want: ", database_name = 'newdb', database_id = 1"},
		{name: "remove sole key", oldDB: "db", db: "*", hint: &old, raw: `{"source_account_id":7}`, readExtra: true,
			want: ", database_name = '*', database_id = 0, extra = NULL"},
		{name: "remove only source key", oldDB: "db", db: "*", hint: &old, raw: `{"source_account_id":7,"k":[null,{"n":9007199254740993}]}`, readExtra: true,
			want: `, database_name = '*', database_id = 0, extra = '{"k":[null,{"n":9007199254740993}]}'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			if !tc.legacy {
				bh.sql2result[publicationExtraColumnSQL] = newMrsForRestoreStringRows([]string{"1"}, [][]interface{}{{1}})
			}
			const lockedRead = "select cast(extra as varchar) from mo_catalog.mo_pubs where account_id = 23 and pub_name = 'p' for update"
			if tc.readExtra {
				bh.sql2result[lockedRead] = newMrsForRestoreStringRows([]string{"extra"}, [][]interface{}{{tc.raw}})
			}
			pub := &pubsub.PubInfo{PubAccountId: 23, PubName: "p", DbName: tc.oldDB, SourceAccountID: tc.hint, Extra: tc.raw}
			if tc.oldDB != "*" {
				pub.DbId = 1
			}
			var dbID uint64
			if tc.db != "*" {
				dbID = 1
			}
			assignment, err := publicationSourceAssignment(defines.AttachAccountId(t.Context(), 7), bh, pub, tc.db, dbID)
			require.NoError(t, err)
			require.Equal(t, tc.want, assignment)
			switch {
			case tc.want == "":
				require.Empty(t, bh.executedSQLs)
			case tc.readExtra:
				require.Equal(t, []string{publicationExtraColumnSQL, lockedRead}, bh.executedSQLs)
				require.Equal(t, []uint32{0, 0}, bh.executionAccountIDs)
			default:
				require.Equal(t, []string{publicationExtraColumnSQL}, bh.executedSQLs)
			}
		})
	}
}

func TestCreatePublicationIfNotExistsRechecksAfterSourceValidation(t *testing.T) {
	for _, lookupErr := range []error{nil, context.Canceled} {
		t.Run(fmt.Sprintf("lookup=%v", lookupErr), func(t *testing.T) {
			bh, ctx, stmt := newCreatePublicationIfNotExistsTest(t, true, true)
			pubSQL := fmt.Sprintf(getPubInfoSql, sysAccountID) + " and pub_name = 'pub1'"
			// A concurrent DROP commits after the first lookup. The source
			// validation phase is the boundary between the two snapshots.
			lockPublicationDatabase = func(context.Context, BackgroundExec, string, uint64) (string, error) {
				bh.sql2result[pubSQL] = newMrsForRestoreStringRows(nil, nil)
				bh.sql2err[pubSQL] = lookupErr
				return "", nil
			}
			err := createPublication(ctx, bh, stmt, 1)
			if lookupErr != nil {
				require.ErrorIs(t, err, lookupErr)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "got %v", err)
			}
			for _, sql := range bh.executedSQLs {
				require.NotContains(t, sql, "select account_id from mo_catalog.mo_account where account_id in")
				require.NotContains(t, sql, "insert into mo_catalog.mo_pubs")
				require.NotContains(t, sql, "mo_catalog.mo_subs")
			}
		})
	}
}

func TestCreatePublicationIfNotExistsUsesPublisherAccount(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(fmt.Sprintf("publisher exists=%t", existing), func(t *testing.T) {
			bh, ctx, stmt := newCreatePublicationIfNotExistsTest(t, true, existing)
			stmt.AccountsSet.All = false
			stmt.AccountsSet.SetAccounts = tree.IdentifierList{"acc1"}
			ownDBSQL, err := getSqlForGetDbIdAndType(ctx, "db1", true, uint64(sysAccountID))
			require.NoError(t, err)
			bh.sql2result[ownDBSQL] = newMrsForRestoreStringRows([]string{"dat_id", "dat_type"}, nil)
			sourceSQL, err := getSqlForGetDbIdAndType(ctx, "db1", true, 1)
			require.NoError(t, err)
			bh.sql2result[sourceSQL] = newMrsForRestoreStringRows([]string{"dat_id", "dat_type"}, [][]interface{}{{uint64(7), ""}})
			sourcePubSQL := fmt.Sprintf(getPubInfoSql, 1) + " and pub_name = 'pub1'"
			bh.sql2result[sourcePubSQL] = newMrsForRestoreStringRows(
				[]string{"account_id", "account_name", "pub_name", "database_name", "database_id", "table_list", "account_list", "created_time", "update_time", "owner", "creator", "comment"},
				[][]interface{}{{int64(1), "acc1", "pub1", "db1", uint64(7), "t1", "sys", "", nil, uint64(0), uint64(0), "source publication"}},
			)
			lockPublicationDatabase = func(lockCtx context.Context, _ BackgroundExec, _ string, _ uint64) (string, error) {
				id, err := defines.GetAccountId(lockCtx)
				require.NoError(t, err)
				require.Equal(t, uint32(1), id)
				return "", nil
			}
			insertErr := errors.New("publisher insert reached")
			inserts := 0
			bh.beforeExec = func(sql string) {
				if strings.HasPrefix(sql, "insert into mo_catalog.mo_pubs") {
					inserts++
					bh.sql2err[sql] = insertErr
				}
			}
			err = createPublication(ctx, bh, stmt, int64(1))
			if existing {
				require.NoError(t, err)
				require.Zero(t, inserts)
			} else {
				require.ErrorIs(t, err, insertErr)
				require.Equal(t, 1, inserts)
			}
			require.Contains(t, bh.executedSQLs, fmt.Sprintf(getPubInfoSql, sysAccountID)+" and pub_name = 'pub1'")
			require.NotContains(t, bh.executedSQLs, sourcePubSQL)
		})
	}
}

func TestCreatePublicationIfNotExistsLegacyCatalog(t *testing.T) {
	bh, ctx, stmt := newCreatePublicationIfNotExistsTest(t, true, true)
	schemaSQL := "select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = 'account_name'"
	bh.sql2result[schemaSQL] = newMrsForRestoreStringRows(nil, nil)
	legacySQL := fmt.Sprintf(getPubInfoSqlOld, sysAccountID) + " and pub_name = 'pub1'"
	bh.sql2result[legacySQL] = newMrsForRestoreStringRows(
		[]string{"account_id", "pub_name", "database_name", "database_id", "table_list", "account_list", "created_time", "update_time", "owner", "creator", "comment"},
		[][]interface{}{{int64(sysAccountID), "pub1", "db1", uint64(7), "t1", pubsub.AccountAll, "", nil, uint64(0), uint64(0), "original"}},
	)
	require.NoError(t, createPublication(ctx, bh, stmt, int64(1)))
	require.Contains(t, bh.executedSQLs, legacySQL)
	for _, sql := range bh.executedSQLs {
		require.NotContains(t, sql, "insert into")
		require.NotContains(t, sql, "mo_catalog.mo_subs")
	}
}

func TestCreatePublicationIfNotExistsTxnOutcome(t *testing.T) {
	operationErr, rollbackErr := errors.New("operation failed"), errors.New("rollback failed")
	duplicateErr := moerr.NewDuplicateEntryNoCtx("(0,pub1)", "(account_id,pub_name)")
	for _, tc := range []struct {
		name                                   string
		existing                               bool
		ordinary                               bool
		phase                                  string
		opErr, errorOnRollback                 error
		commits, rollbacks, inserts, subWrites int
		tolerated                              bool
	}{
		{name: "existing no-op", existing: true, commits: 1},
		{name: "existing publication still validates source", existing: true, phase: "source", opErr: operationErr, rollbacks: 1},
		{name: "create", commits: 1, inserts: 1, subWrites: 1},
		{name: "ordinary duplicate", ordinary: true, phase: "insert", opErr: duplicateErr, rollbacks: 1, inserts: 1},
		{name: "schema lookup failure", phase: "schema", opErr: operationErr, rollbacks: 1},
		{name: "lookup canceled", phase: "lookup", opErr: context.Canceled, rollbacks: 1},
		{name: "duplicate", phase: "insert", opErr: duplicateErr, commits: 1, inserts: 1, tolerated: true},
		{name: "lookup failure", phase: "lookup", opErr: operationErr, rollbacks: 1},
		{name: "insert failure", phase: "insert", opErr: operationErr, rollbacks: 1, inserts: 1},
		{name: "insert canceled", phase: "insert", opErr: context.Canceled, rollbacks: 1, inserts: 1},
		{name: "subscription lookup failure", phase: "subscriptions", opErr: operationErr, rollbacks: 1, inserts: 1},
		{name: "subscription write failure", phase: "subscription write", opErr: operationErr, rollbacks: 1, inserts: 1, subWrites: 1},
		{name: "begin failure", phase: "begin", opErr: operationErr},
		{name: "commit failure", phase: "commit", opErr: operationErr, commits: 1, rollbacks: 1, inserts: 1, subWrites: 1},
		{name: "rollback failure", phase: "insert", opErr: operationErr, errorOnRollback: rollbackErr, rollbacks: 1, inserts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh, ctx, stmt := newCreatePublicationIfNotExistsTest(t, !tc.ordinary, tc.existing)
			pubSQL := fmt.Sprintf(getPubInfoSql, sysAccountID) + " and pub_name = 'pub1'"
			subSQL := getSubsSql + " and pub_account_name = 'sys' and pub_name = 'pub1'"
			bh.sql2result[subSQL] = newMrsForRestoreStringRows(nil, nil)
			switch tc.phase {
			case "source":
				lockPublicationDatabase = func(context.Context, BackgroundExec, string, uint64) (string, error) {
					return "", tc.opErr
				}
			case "schema":
				bh.sql2err["select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = 'account_name'"] = tc.opErr
			case "lookup":
				bh.sql2err[pubSQL] = tc.opErr
			case "subscriptions":
				bh.sql2err[subSQL] = tc.opErr
			case "begin":
				bh.sql2err["begin;"] = tc.opErr
			case "commit":
				bh.sql2err["commit;"] = tc.opErr
			}
			bh.sql2err["rollback;"] = tc.errorOnRollback
			inserts, subWrites := 0, 0
			bh.beforeExec = func(sql string) {
				if strings.HasPrefix(sql, "insert into mo_catalog.mo_pubs") {
					inserts++
					if tc.phase == "insert" {
						bh.sql2err[sql] = tc.opErr
					}
				}
				if strings.HasPrefix(sql, "insert into mo_catalog.mo_subs") {
					subWrites++
					if tc.phase == "subscription write" {
						bh.sql2err[sql] = tc.opErr
					}
				}
			}
			ctrl := gomock.NewController(t)
			exec := publicationSQLMock{mock_frontend.NewMockBackgroundExec(ctrl)}
			exec.EXPECT().Close().Times(1)
			exec.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(bh.Exec).AnyTimes()
			exec.EXPECT().GetExecResultSet().DoAndReturn(bh.GetExecResultSet).AnyTimes()
			exec.EXPECT().ClearExecResultSet().DoAndReturn(bh.ClearExecResultSet).AnyTimes()
			exec.EXPECT().Service().Return("").AnyTimes()
			previous := NewBackgroundExec
			NewBackgroundExec = func(_ context.Context, _ FeSession, opts ...*BackgroundExecOption) BackgroundExec {
				require.Len(t, opts, 1)
				require.True(t, opts[0].forcePessimisticRC)
				return exec
			}
			t.Cleanup(func() { NewBackgroundExec = previous })
			ses := &Session{}
			ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, DefaultRole: moAdminRoleName})
			err := doCreatePublication(ctx, ses, stmt)
			if tc.opErr == nil || tc.tolerated {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.opErr)
			}
			if tc.errorOnRollback != nil {
				require.ErrorIs(t, err, tc.errorOnRollback)
			}
			counts := map[string]int{}
			for _, sql := range bh.executedSQLs {
				counts[sql]++
			}
			require.Equal(t, 1, counts["begin;"])
			require.Equal(t, tc.commits, counts["commit;"])
			require.Equal(t, tc.rollbacks, counts["rollback;"])
			require.Equal(t, tc.inserts, inserts)
			require.Equal(t, tc.subWrites, subWrites)
			if tc.ordinary {
				require.Zero(t, counts[pubSQL])
			}
			if tc.phase == "begin" {
				require.Len(t, bh.executedSQLs, 1)
			}
			if tc.inserts == 0 || tc.phase == "insert" {
				require.Zero(t, counts[subSQL])
			}
			if tc.phase == "" && !tc.existing {
				require.Equal(t, 1, counts[subSQL])
			}
		})
	}
}

func Test_showTablesFromDbQuotesDatabaseName(t *testing.T) {
	testCases := []struct {
		name        string
		dbName      string
		expectedSQL string
	}{
		{
			name:        "chinese database name",
			dbName:      "目标数据",
			expectedSQL: "show tables from `目标数据`",
		},
		{
			name:        "database name with backtick",
			dbName:      "a`b",
			expectedSQL: "show tables from `a``b`",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			ctx := context.Background()
			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			bh.EXPECT().ClearExecResultSet()
			bh.EXPECT().Exec(gomock.Any(), tc.expectedSQL).Return(nil)

			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return("resume_data", nil).AnyTimes()
			bh.EXPECT().GetExecResultSet().Return([]interface{}{er})

			tables, err := showTablesFromDb(ctx, bh, tc.dbName)
			require.NoError(t, err)
			require.True(t, tables["resume_data"])
		})
	}
}

// showTablesFromDb runs on the DDL statement's background executor. A
// foreign-source publication stamps that executor to the source database
// owner's account, while the SHOW TABLES plan's metadata-visibility fragment
// evaluates against the DDL session's roles, which never include the foreign
// owner's objects; without the internal-executor marker the read comes back
// empty and every explicit table list fails with "table not exists".
type internalExecutorContext struct{}

func (internalExecutorContext) Matches(v any) bool {
	ctx, ok := v.(context.Context)
	return ok && defines.IsInternalExecutor(ctx)
}

func (internalExecutorContext) String() string {
	return "context marked as trusted internal executor"
}

func Test_showTablesFromDbExecutesAsInternalDiscovery(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh := mock_frontend.NewMockBackgroundExec(ctrl)
	bh.EXPECT().ClearExecResultSet()
	bh.EXPECT().Exec(internalExecutorContext{}, "show tables from `db`").Return(nil)

	er := mock_frontend.NewMockExecResult(ctrl)
	er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
	er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return("resume_data", nil).AnyTimes()
	bh.EXPECT().GetExecResultSet().Return([]interface{}{er})

	tables, err := showTablesFromDb(context.Background(), bh, "db")
	require.NoError(t, err)
	require.True(t, tables["resume_data"])
}

func TestResolvePubTableNamesDeduplicatesExplicitTables(t *testing.T) {
	ctx := context.Background()
	statements, err := mysql.Parse(ctx,
		"create publication pub database db table t2, t1, t2 account all", 1)
	require.NoError(t, err)
	require.Len(t, statements, 1)
	defer freeStatements(statements)

	showTablesSQL := "show tables from `db`"
	result := &MysqlResultSet{}
	column := &MysqlColumn{}
	column.SetName("Tables_in_db")
	result.AddColumn(column)
	result.AddRow([]interface{}{"t1"})
	result.AddRow([]interface{}{"t2"})
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[showTablesSQL] = result

	tableNames, err := resolvePubTableNames(ctx, bh, "db", statements[0].(*tree.CreatePublication).Table)
	require.NoError(t, err)
	require.Equal(t, []string{"t1", "t2"}, tableNames)
	require.Equal(t, []string{showTablesSQL}, bh.executedSQLs)
}

func TestPubTablesAllSelected(t *testing.T) {
	ctx := context.Background()
	// TABLE * is not producible by the current grammar; the guard keeps the
	// legacy whole-database meaning of a sole "*" table entry.
	all := tree.TableNames{{ObjectName: pubsub.TableAll}}
	require.True(t, pubTablesAllSelected(all))

	missingTable, err := mysql.Parse(ctx, "create publication pub database db table t1 account all", 1)
	require.NoError(t, err)
	defer freeStatements(missingTable)
	require.False(t, pubTablesAllSelected(missingTable[0].(*tree.CreatePublication).Table))
}

func Test_doAlterPublication(t *testing.T) {
	mockedAccountsResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(2)).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return("sys", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(2)).Return("open", nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(3)).Return(uint64(1), nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(4)).Return(true, nil).AnyTimes()

		er.EXPECT().GetInt64(gomock.Any(), uint64(1), uint64(0)).Return(int64(1), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(1)).Return("acc1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(2)).Return("open", nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(1), uint64(3)).Return(uint64(1), nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(1), uint64(4)).Return(true, nil).AnyTimes()
		return []interface{}{er}
	}

	mockedCheckColResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		return []interface{}{er}
	}

	mockedPubInfoResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return("sys", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(2)).Return("pub1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(3)).Return("db1", nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(4)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(5)).Return("*", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(6)).Return("*", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(7)).Return("", nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(8)).Return(true, nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(9)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(10)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(11)).Return("", nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(12)).Return(true, nil)
		return []interface{}{er}
	}

	mockedDbResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(0)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return(catalog.SystemDBTypeDataBranch, nil).AnyTimes()
		return []interface{}{er}
	}

	mockedTblResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(2)).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return("t1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(0)).Return("t2", nil).AnyTimes()
		return []interface{}{er}
	}

	mockedAlterPublicationRelations := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(2)).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return("t1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return(catalog.SystemOrdinaryRel, nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(2)).Return("", nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(3)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(4)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(0)).Return("t2", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(1)).Return(catalog.SystemOrdinaryRel, nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(2)).Return("", nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(1), uint64(3)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(1), uint64(4)).Return(uint64(0), nil).AnyTimes()
		return []interface{}{er}
	}

	mockedSubInfoResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(1), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return("acc1", nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(2)).Return(true, nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(3)).Return(true, nil).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(4)).Return(int64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(5)).Return("sys", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(6)).Return("pub1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(7)).Return("db1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(8)).Return("*", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(9)).Return("", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(10)).Return("", nil).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(11)).Return(int64(0), nil).AnyTimes()
		return []interface{}{er}
	}

	convey.Convey("check alter publication", t, func() {
		lockStub := gostub.StubFunc(&lockPublicationDatabase, catalog.SystemDBTypeDataBranch, nil)
		defer lockStub.Reset()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		bh := publicationSQLMock{mock_frontend.NewMockBackgroundExec(ctrl)}
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Service().Return("").AnyTimes()
		// begin; commit; rollback
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "commit;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		// get all accounts
		bh.EXPECT().Exec(gomock.Any(), getAccountIdNamesSql).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedAccountsResults(ctrl))
		// check col exists
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedCheckColResults(ctrl))
		// get pub info
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedPubInfoResults(ctrl))
		bh.EXPECT().GetExecResultSet().Return([]interface{}{newMrsForRestoreStringRows([]string{"account_id"}, [][]interface{}{{int64(1)}})})
		// get db id and type
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedDbResults(ctrl))
		// show tables
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedTblResults(ctrl))
		// publication view scope relations
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedAlterPublicationRelations(ctrl))
		// publication view scope stability re-read
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedAlterPublicationRelations(ctrl))
		// getSubInfosFromPub
		bh.EXPECT().GetExecResultSet().Return(mockedCheckColResults(ctrl)) // ALTER writes extra on rebind
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedSubInfoResults(ctrl))
		// updateMoSubs
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

		stmts, err := mysql.Parse(ctx, "alter publication pub1  account acc1 database db2 table t2 comment 'this is new comment'", 1)
		if err != nil {
			return
		}

		err = doAlterPublication(ctx, ses, stmts[0].(*tree.AlterPublication))
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_doAlterPublication2(t *testing.T) {
	mockedAccountsResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(2)).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return("sys", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(2)).Return("open", nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(3)).Return(uint64(1), nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(4)).Return(true, nil).AnyTimes()

		er.EXPECT().GetInt64(gomock.Any(), uint64(1), uint64(0)).Return(int64(1), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(1)).Return("acc1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(2)).Return("open", nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(1), uint64(3)).Return(uint64(1), nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(1), uint64(4)).Return(true, nil).AnyTimes()
		return []interface{}{er}
	}

	mockedCheckColResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		return []interface{}{er}
	}

	mockedPubInfoResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return("sys", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(2)).Return("pub1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(3)).Return("db1", nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(4)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(5)).Return("*", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(6)).Return("*", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(7)).Return("", nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(8)).Return(true, nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(9)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(10)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(11)).Return("", nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(12)).Return(true, nil)
		return []interface{}{er}
	}

	convey.Convey("check alter publication", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		bh := publicationSQLMock{mock_frontend.NewMockBackgroundExec(ctrl)}
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		// begin; commit; rollback
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "commit;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		// get all accounts
		bh.EXPECT().Exec(gomock.Any(), getAccountIdNamesSql).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedAccountsResults(ctrl))
		// check col exists
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedCheckColResults(ctrl))
		// get pub info
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedPubInfoResults(ctrl))
		bh.EXPECT().GetExecResultSet().Return([]interface{}{newMrsForRestoreStringRows([]string{"account_id"}, [][]interface{}{{int64(1)}})})
		// get db id and type
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		// show tables
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		// getSubInfosFromPub
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		// updateMoSubs
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

		stmts, err := mysql.Parse(ctx, "alter publication pub1  account acc1 database mo_catalog table t2 comment 'this is new comment'", 1)
		if err != nil {
			return
		}

		err = doAlterPublication(ctx, ses, stmts[0].(*tree.AlterPublication))
		convey.So(err, convey.ShouldBeError)

	})
}

func TestDoAlterPublicationDataBranchIdentityCapability(t *testing.T) {
	tests := []struct {
		name                string
		protocol            int64
		publication         string
		publicationID       uint64
		publicationAccounts string
		statement           string
		lookupDB            string
		lookupPersisted     bool
		databaseOwner       uint32
		targetLookupDB      string
		tableLookupDB       string
		wantTableAccount    uint32
		wantErr             bool
	}{
		{
			name:          "v74 explicit database rejects",
			protocol:      defines.MORPCVersion74,
			publication:   "branch_db",
			publicationID: 7,
			statement:     "alter publication pub1 account acc1 database replacement_db comment 'updated'",
			lookupDB:      "replacement_db",
			wantErr:       true,
		},
		{
			name:            "v74 effective database rejects",
			protocol:        defines.MORPCVersion74,
			publication:     "branch_db",
			publicationID:   7,
			statement:       "alter publication pub1 account acc1 comment 'updated'",
			lookupPersisted: true,
			wantErr:         true,
		},
		{
			name:          "v75 explicit database succeeds",
			protocol:      defines.MORPCVersion75,
			publication:   "branch_db",
			publicationID: 7,
			statement:     "alter publication pub1 account acc1 database replacement_db comment 'updated'",
			lookupDB:      "replacement_db",
		},
		{
			name:            "v75 effective database succeeds",
			protocol:        defines.MORPCVersion75,
			publication:     "branch_db",
			publicationID:   7,
			statement:       "alter publication pub1 account acc1 comment 'updated'",
			lookupPersisted: true,
		},
		{
			name:                "v75 effective target account database succeeds",
			protocol:            defines.MORPCVersion75,
			publication:         "branch_db",
			publicationID:       7,
			publicationAccounts: "acc1",
			statement:           "alter publication pub1 account acc1 comment 'updated'",
			lookupPersisted:     true,
			databaseOwner:       1,
		},
		{
			name:                "v75 replacement target account database succeeds",
			protocol:            defines.MORPCVersion75,
			publication:         "branch_db",
			publicationID:       7,
			publicationAccounts: "acc1",
			statement:           "alter publication pub1 account acc1 database replacement_db table t comment 'updated'",
			targetLookupDB:      "replacement_db",
			tableLookupDB:       "replacement_db",
			wantTableAccount:    1,
		},
		{
			name:        "account level remains database independent",
			protocol:    defines.MORPCVersion74,
			publication: pubsub.TableAll,
			statement:   "alter publication pub1 account acc1 comment 'updated'",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lockStub := gostub.StubFunc(&lockPublicationDatabase, catalog.SystemDBTypeDataBranch, nil)
			t.Cleanup(lockStub.Reset)
			ctrl := gomock.NewController(t)
			tenant := &TenantInfo{
				Tenant:        sysAccountName,
				User:          rootName,
				DefaultRole:   moAdminRoleName,
				TenantID:      sysAccountID,
				UserID:        rootID,
				DefaultRoleID: moAdminRoleID,
			}
			ses := newSes(nil, ctrl)
			ses.tenant = tenant

			pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
			pu.SV.SetDefaultValues()
			setPu("", pu)
			ctx := context.WithValue(context.Background(), config.ParameterUnitKey, pu)
			ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)
			setProtocolVersionForTest(t, ses.GetService(), test.protocol)

			bh := &backgroundExecTest{}
			bh.init()
			bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
			t.Cleanup(bhStub.Reset)

			bh.sql2result[getAccountIdNamesSql] = newMrsForGetAllAccounts([][]interface{}{
				{int64(sysAccountID), sysAccountName, "open", uint64(1), nil},
				{int64(1), "acc1", "open", uint64(1), nil},
			})
			mockPublicationTargetRows(bh, 1)
			columnCheckSQL := "select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = 'account_name'"
			bh.sql2result[columnCheckSQL] = newMrsForRestoreStringRows([]string{"exists"}, [][]interface{}{{1}})
			publicationAccounts := test.publicationAccounts
			if publicationAccounts == "" {
				publicationAccounts = pubsub.AccountAll
			}
			pubSQL := fmt.Sprintf(getPubInfoSql, sysAccountID) + " and pub_name = 'pub1'"
			columns := []string{"account_id", "account_name", "pub_name", "database_name", "database_id", "table_list", "account_list", "created_time", "update_time", "owner", "creator", "comment"}
			row := []interface{}{int64(sysAccountID), sysAccountName, "pub1", test.publication, test.publicationID, pubsub.TableAll, publicationAccounts, "", nil, uint64(0), uint64(0), "old"}
			if test.targetLookupDB != "" {
				bh.sql2result[publicationExtraColumnSQL] = newMrsForRestoreStringRows([]string{"1"}, [][]interface{}{{1}})
				pubSQL = fmt.Sprintf(getPubInfoWithExtraSQL, sysAccountID) + " and pub_name = 'pub1'"
				columns, row = append(columns, "extra"), append(row, `{"source_account_id":0,"future":"keep"}`)
			}
			bh.sql2result[pubSQL] = newMrsForRestoreStringRows(columns, [][]interface{}{row})
			if test.lookupDB != "" {
				dbSQL, err := getSqlForGetDbIdAndType(ctx, test.lookupDB, true, uint64(sysAccountID))
				require.NoError(t, err)
				bh.sql2result[dbSQL] = newMrsForRestoreStringRows(
					[]string{"dat_id", "dat_type"},
					[][]interface{}{{uint64(7), catalog.SystemDBTypeDataBranch}},
				)
			}
			if test.lookupPersisted {
				dbSQL := fmt.Sprintf(getDbAccountIdAndTypByIdFormat, test.publicationID, sanitizeSQLInput(test.publication))
				bh.sql2result[dbSQL] = newMrsForRestoreStringRows(
					[]string{"account_id", "dat_type"},
					[][]interface{}{{uint64(test.databaseOwner), catalog.SystemDBTypeDataBranch}},
				)
			}
			if test.targetLookupDB != "" {
				publisherSQL, err := getSqlForGetDbIdAndType(ctx, test.targetLookupDB, true, uint64(sysAccountID))
				require.NoError(t, err)
				bh.sql2result[publisherSQL] = newMrsForRestoreStringRows([]string{"dat_id", "dat_type"}, nil)
				dbSQL, err := getSqlForGetDbIdAndType(ctx, test.targetLookupDB, true, 1)
				require.NoError(t, err)
				bh.sql2result[dbSQL] = newMrsForRestoreStringRows(
					[]string{"dat_id", "dat_type"},
					[][]interface{}{{uint64(8), catalog.SystemDBTypeDataBranch}},
				)
			}
			if test.tableLookupDB != "" {
				bh.sql2result["show tables from "+sqlquote.Ident(test.tableLookupDB)] = newMrsForRestoreStringRows(
					[]string{"Tables_in_" + test.tableLookupDB},
					[][]interface{}{{"t"}},
				)
				bh.sql2result[publicationRelationsSQL(test.tableLookupDB, 1)] = newMrsForRestoreStringRows(
					[]string{"relname", "relkind", "viewdef", "rel_id", "rel_version"},
					[][]interface{}{{"t", catalog.SystemOrdinaryRel, "", uint64(0), uint64(0)}},
				)
			}
			bh.sql2result[getSubsSql+" and pub_account_name = 'sys' and pub_name = 'pub1'"] =
				newMrsForRestoreStringRows(
					[]string{"sub_account_id", "sub_account_name", "sub_name", "sub_time", "pub_account_id", "pub_account_name", "pub_name", "pub_database", "pub_tables", "pub_time", "pub_comment", "status"},
					nil,
				)

			stmts, err := mysql.Parse(ctx, test.statement, 1)
			require.NoError(t, err)
			err = doAlterPublication(ctx, ses, stmts[0].(*tree.AlterPublication))
			if test.wantErr {
				require.ErrorContains(t, err, "is not a user database")
				require.Contains(t, bh.executedSQLs, "rollback;")
				require.NotContains(t, bh.executedSQLs, "commit;")
				for _, sql := range bh.executedSQLs {
					require.NotContains(t, sql, "update mo_catalog.mo_pubs")
					require.NotContains(t, sql, "update mo_catalog.mo_subs")
					require.NotContains(t, sql, "insert into mo_catalog.mo_subs")
				}
			} else {
				require.NoError(t, err)
				require.Contains(t, bh.executedSQLs, "commit;")
			}

			if test.lookupDB == "" && !test.lookupPersisted && test.targetLookupDB == "" {
				for _, sql := range bh.executedSQLs {
					require.NotContains(t, sql, "from mo_catalog.mo_database")
				}
			}
			if test.lookupPersisted {
				persistedLookup := fmt.Sprintf(getDbAccountIdAndTypByIdFormat, test.publicationID, sanitizeSQLInput(test.publication))
				require.Contains(t, bh.executedSQLs, persistedLookup)
				publisherLookup, err := getSqlForGetDbIdAndType(ctx, test.publication, true, uint64(sysAccountID))
				require.NoError(t, err)
				require.NotContains(t, bh.executedSQLs, publisherLookup)
			}
			if test.targetLookupDB != "" {
				publisherLookup, err := getSqlForGetDbIdAndType(ctx, test.targetLookupDB, true, uint64(sysAccountID))
				require.NoError(t, err)
				targetLookup, err := getSqlForGetDbIdAndType(ctx, test.targetLookupDB, true, 1)
				require.NoError(t, err)
				require.Contains(t, bh.executedSQLs, publisherLookup)
				require.Contains(t, bh.executedSQLs, targetLookup)
				require.Contains(t, strings.Join(bh.executedSQLs, "\n"),
					"database_id = 8, extra = json_set(coalesce(extra, json_object()), '$.source_account_id', 1)")
			}
			if test.tableLookupDB != "" {
				tableSQL := "show tables from " + sqlquote.Ident(test.tableLookupDB)
				foundTableLookup := false
				for i, sql := range bh.executedSQLs {
					if sql == tableSQL {
						foundTableLookup = true
						require.Equal(t, test.wantTableAccount, bh.executionAccountIDs[i])
					}
				}
				require.True(t, foundTableLookup)
				// The view-scope relation read stays in the same source
				// account context as the table list read.
				foundRelationLookup := false
				for i, sql := range bh.executedSQLs {
					if sql == publicationRelationsSQL(test.tableLookupDB, test.wantTableAccount) {
						foundRelationLookup = true
						require.Equal(t, test.wantTableAccount, bh.executionAccountIDs[i])
					}
				}
				require.True(t, foundRelationLookup)
			}
		})
	}
}

func Test_doDropPublication(t *testing.T) {
	mockedCheckColResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		return []interface{}{er}
	}

	mockedPubInfoResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return("sys", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(2)).Return("pub1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(3)).Return("db1", nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(4)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(5)).Return("*", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(6)).Return("*", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(7)).Return("", nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(8)).Return(true, nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(9)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(10)).Return(uint64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(11)).Return("", nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(12)).Return(true, nil)
		return []interface{}{er}
	}

	mockedSubInfoResults := func(ctrl *gomock.Controller) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(1), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return("acc1", nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(2)).Return(true, nil).AnyTimes()
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(3)).Return(true, nil).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(4)).Return(int64(0), nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(5)).Return("sys", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(6)).Return("pub1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(7)).Return("db1", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(8)).Return("*", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(9)).Return("", nil).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(10)).Return("", nil).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(11)).Return(int64(0), nil).AnyTimes()
		return []interface{}{er}
	}

	convey.Convey("check drop publication", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		// check col exists
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedCheckColResults(ctrl))
		// get pub info
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedPubInfoResults(ctrl))
		// getSubInfosFromPub
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedSubInfoResults(ctrl))
		// deleteMoSubs
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

		err := dropPublication(ctx, bh, true, "acc1", "pub")
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestPublicationInsertNameValidation(t *testing.T) {
	kases := []struct {
		pubName      string
		databaseName string
		err          bool
	}{
		{
			pubName:      "abc",
			databaseName: "db1",
			err:          false,
		},
		{
			pubName:      "abc\t",
			databaseName: "db1",
			err:          true,
		},
		{
			pubName:      "abc",
			databaseName: "db1\t",
			err:          true,
		},
	}
	for _, k := range kases {
		t.Run(k.pubName+"/"+k.databaseName, func(t *testing.T) {
			bh, ctx, stmt := newCreatePublicationIfNotExistsTest(t, false, false)
			stmt.Name, stmt.Database = tree.Identifier(k.pubName), tree.Identifier(k.databaseName)
			stop := errors.New("insert reached")
			bh.sqlPrefixErr["insert into mo_catalog.mo_pubs"] = stop
			err := createPublication(ctx, bh, stmt, 1)
			if k.err {
				require.ErrorContains(t, err, "invalid input")
				require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), "insert into mo_catalog.mo_pubs")
			} else {
				require.ErrorIs(t, err, stop)
			}
		})
	}
}

func TestGetSqlForGetDbIdAndType(t *testing.T) {
	ctx := context.TODO()
	kases := []struct {
		pubName string
		want    string
		err     bool
	}{
		{
			pubName: "abc",
			want:    "select dat_id,dat_type from mo_catalog.mo_database where datname = 'abc' and account_id = 0;",
			err:     false,
		},
		{
			pubName: "abc\t",
			want:    "",
			err:     true,
		},
	}
	for _, k := range kases {
		sql, err := getSqlForGetDbIdAndType(ctx, k.pubName, true, 0)
		require.Equal(t, k.err, err != nil)
		require.Equal(t, k.want, sql)
	}
}

func TestShowPublicationsEmptyResultMetadata(t *testing.T) {
	ctrl := gomock.NewController(t)
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	setPu("", pu)
	ctx := context.WithValue(t.Context(), config.ParameterUnitKey, pu)
	ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)
	ses := newSes(nil, ctrl)
	ses.tenant = &TenantInfo{Tenant: sysAccountName, TenantID: sysAccountID}

	bh := mock_frontend.NewMockBackgroundExec(ctrl)
	stub := gostub.StubFunc(&NewBackgroundExec, bh)
	t.Cleanup(stub.Reset)
	bh.EXPECT().Close()
	bh.EXPECT().ClearExecResultSet().Times(2)
	bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).Times(2)
	result := mock_frontend.NewMockExecResult(ctrl)
	result.EXPECT().GetRowCount().Return(uint64(0)).AnyTimes()
	bh.EXPECT().GetExecResultSet().Return([]interface{}{result}).Times(2)

	require.NoError(t, doShowPublications(ctx, ses, &tree.ShowPublications{}))
	require.Empty(t, ses.mrs.Data)
	require.Len(t, ses.mrs.Columns, 8)
	for i, name := range []string{"publication", "database", "tables", "sub_account", "subscribed_accounts", "create_time", "update_time", "comments"} {
		require.Equal(t, name, ses.mrs.Columns[i].Name())
	}
	require.Equal(t, defines.MYSQL_TYPE_BLOB, ses.mrs.Columns[2].ColumnType())
	require.Equal(t, defines.MYSQL_TYPE_TIMESTAMP, ses.mrs.Columns[5].ColumnType())
}

func Test_doShowSubscriptions(t *testing.T) {
	convey.Convey("do show subscriptions", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		// ctx
		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.Background(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)
		// ses
		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant
		// ss
		stmts, err := mysql.Parse(ctx, "show subscriptions all", 1)
		if err != nil {
			return
		}

		mockedSubInfoResults := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(1), nil).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return("acc1", nil).AnyTimes()
			er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(2)).Return(true, nil).AnyTimes()
			er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(3)).Return(true, nil).AnyTimes()
			er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(4)).Return(int64(0), nil).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(5)).Return("sys", nil).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(6)).Return("pub1", nil).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(7)).Return("db1", nil).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(8)).Return("*", nil).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(9)).Return("2024-10-10 11:12:00", nil).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(10)).Return("", nil).AnyTimes()
			er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(11)).Return(int64(0), nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		// begin; commit; rollback
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "commit;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		// get subs
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedSubInfoResults(ctrl))

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		err = doShowSubscriptions(ctx, ses, stmts[0].(*tree.ShowSubscriptions))
		convey.So(err, convey.ShouldBeNil)

		// status type int8
		_, ok := ses.mrs.Data[0][8].(int8)
		convey.So(ok, convey.ShouldBeTrue)
	})
}

func Test_getSqlForDbPubCount(t *testing.T) {
	ctx := context.Background()
	_, err := getSqlForDbPubCount(ctx, "db1")
	require.Error(t, err)
	_, err = getSqlForDbPubCount(ctx, "db 1")
	require.Error(t, err)
}

func TestPublicationColumnUsesTransactionSchema(t *testing.T) {
	ctrl := gomock.NewController(t)
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	storage := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	bh := &backExec{backSes: &backSession{feSessionImpl: feSessionImpl{
		txnHandler: &TxnHandler{txnOp: txn, storage: storage},
	}}}
	ctx := defines.AttachAccountId(t.Context(), 42)
	sys := defines.AttachAccountId(ctx, catalog.System_Account)
	storage.EXPECT().Database(sys, catalog.MO_CATALOG, txn).Return(db, nil).Times(3)
	db.EXPECT().Relation(sys, catalog.MO_PUBS, nil).Return(rel, nil).Times(2)
	for _, current := range []bool{false, true} {
		def := &plan.TableDef{Cols: []*plan.ColDef{{Name: "account_name"}}}
		if current {
			def.Cols = append(def.Cols, &plan.ColDef{Name: "extra"})
		}
		rel.EXPECT().GetTableDef(sys).Return(def)
		exists, err := checkColExists(ctx, bh, catalog.MO_CATALOG, catalog.MO_PUBS, "extra")
		require.NoError(t, err)
		require.Equal(t, current, exists)
	}
	db.EXPECT().Relation(sys, catalog.MO_PUBS, nil).Return(nil, context.Canceled)
	_, err := checkColExists(ctx, bh, catalog.MO_CATALOG, catalog.MO_PUBS, "extra")
	require.ErrorIs(t, err, context.Canceled)
}

func Test_checkColExists(t *testing.T) {
	execErr := errors.New("catalog lookup failed")
	for _, tc := range []struct {
		name      string
		table     string
		column    string
		rows      uint64
		execErr   error
		badResult bool
	}{
		{name: "publication-current", table: "mo_pubs", column: "account_name", rows: 1},
		{name: "publication-legacy", table: "mo_pubs", column: "account_name"},
		{name: "subscription-current", table: "mo_subs", column: "sub_account_name", rows: 1},
		{name: "subscription-legacy", table: "mo_subs", column: "sub_account_name"},
		{name: "execution-error", table: "mo_subs", column: "sub_account_name", execErr: execErr},
		{name: "canceled", table: "mo_subs", column: "sub_account_name", execErr: context.Canceled},
		{name: "invalid-result", table: "mo_pubs", column: "account_name", badResult: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			ctx := defines.AttachAccountId(context.Background(), uint32(42))
			if tc.execErr == context.Canceled {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			// This independent SQL expectation also fails on the unscoped lookup.
			sql := fmt.Sprintf("select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = '%s' and attname = '%s'", tc.table, tc.column)
			bh.EXPECT().ClearExecResultSet()
			bh.EXPECT().Exec(gomock.Any(), sql).DoAndReturn(func(execCtx context.Context, _ string) error {
				accountID, err := defines.GetAccountId(execCtx)
				require.NoError(t, err)
				require.Equal(t, catalog.System_Account, accountID)
				if tc.execErr == context.Canceled {
					require.ErrorIs(t, execCtx.Err(), context.Canceled)
				}
				return tc.execErr
			})
			if tc.execErr == nil {
				var results []interface{}
				if tc.badResult {
					results = []interface{}{struct{}{}}
				} else {
					er := mock_frontend.NewMockExecResult(ctrl)
					er.EXPECT().GetRowCount().Return(tc.rows)
					results = []interface{}{er}
				}
				bh.EXPECT().GetExecResultSet().Return(results)
			}

			exists, err := checkColExists(ctx, bh, "mo_catalog", tc.table, tc.column)
			if tc.execErr != nil {
				require.ErrorIs(t, err, tc.execErr)
			} else if tc.badResult {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.execErr == nil && !tc.badResult && tc.rows > 0, exists)
			callerID, callerErr := defines.GetAccountId(ctx)
			require.NoError(t, callerErr)
			require.Equal(t, uint32(42), callerID)
		})
	}
}

func Test_extractPubInfosFromExecResultOld(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockedPubInfoResults := func(ctrl *gomock.Controller) []ExecResult {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(0), nil).Times(11)
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return("pub1", nil).Times(10)
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(2)).Return("db1", nil).Times(9)
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(3)).Return(uint64(0), nil).Times(8)
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(4)).Return("*", nil).Times(7)
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(5)).Return("*", nil).Times(6)
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(6)).Return("", nil).Times(5)
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(7)).Return(true, nil).Times(4)
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(8)).Return(uint64(0), nil).Times(3)
		er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(9)).Return(uint64(0), nil).Times(2)
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(10)).Return("", nil).Times(1)
		return []ExecResult{er}
	}(ctrl)
	fakeErr := moerr.NewInternalErrorNoCtx("")

	_, err := extractPubInfosFromExecResultOld(context.Background(), mockedPubInfoResults)
	require.NoError(t, err)

	mockedPubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetString(gomock.Any(), uint64(0), uint64(10)).Return("", fakeErr)
	_, err = extractPubInfosFromExecResultOld(context.Background(), mockedPubInfoResults)
	require.Error(t, err)

	mockedPubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(9)).Return(uint64(0), fakeErr)
	_, err = extractPubInfosFromExecResultOld(context.Background(), mockedPubInfoResults)
	require.Error(t, err)

	mockedPubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(8)).Return(uint64(0), fakeErr)
	_, err = extractPubInfosFromExecResultOld(context.Background(), mockedPubInfoResults)
	require.Error(t, err)

	mockedPubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(7)).Return(true, fakeErr)
	_, err = extractPubInfosFromExecResultOld(context.Background(), mockedPubInfoResults)
	require.Error(t, err)

	mockedPubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetString(gomock.Any(), uint64(0), uint64(6)).Return("", fakeErr)
	_, err = extractPubInfosFromExecResultOld(context.Background(), mockedPubInfoResults)
	require.Error(t, err)

	mockedPubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetString(gomock.Any(), uint64(0), uint64(5)).Return("*", fakeErr)
	_, err = extractPubInfosFromExecResultOld(context.Background(), mockedPubInfoResults)
	require.Error(t, err)

	mockedPubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetString(gomock.Any(), uint64(0), uint64(4)).Return("*", fakeErr)
	_, err = extractPubInfosFromExecResultOld(context.Background(), mockedPubInfoResults)
	require.Error(t, err)

	mockedPubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(3)).Return(uint64(0), fakeErr)
	_, err = extractPubInfosFromExecResultOld(context.Background(), mockedPubInfoResults)
	require.Error(t, err)

	mockedPubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetString(gomock.Any(), uint64(0), uint64(2)).Return("db1", fakeErr)
	_, err = extractPubInfosFromExecResultOld(context.Background(), mockedPubInfoResults)
	require.Error(t, err)

	mockedPubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return("pub1", fakeErr)
	_, err = extractPubInfosFromExecResultOld(context.Background(), mockedPubInfoResults)
	require.Error(t, err)

	mockedPubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(0), fakeErr)
	_, err = extractPubInfosFromExecResultOld(context.Background(), mockedPubInfoResults)
	require.Error(t, err)
}

func Test_extractSubInfosFromExecResultOld(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockedSubInfoResults := func(ctrl *gomock.Controller) []ExecResult {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(1), nil).Times(10)
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(1)).Return(true, nil).Times(9)
		er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(2)).Return(true, nil).Times(8)
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(3)).Return("sys", nil).Times(7)
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(4)).Return("pub1", nil).Times(6)
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(5)).Return("db1", nil).Times(5)
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(6)).Return("*", nil).Times(4)
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(7)).Return("", nil).Times(3)
		er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(8)).Return("", nil).Times(2)
		er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(9)).Return(int64(0), nil).Times(1)
		return []ExecResult{er}
	}(ctrl)
	fakeErr := moerr.NewInternalErrorNoCtx("")

	_, err := extractSubInfosFromExecResultOld(context.Background(), mockedSubInfoResults)
	require.NoError(t, err)

	mockedSubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(9)).Return(int64(0), fakeErr)
	_, err = extractSubInfosFromExecResultOld(context.Background(), mockedSubInfoResults)
	require.Error(t, err)

	mockedSubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetString(gomock.Any(), uint64(0), uint64(8)).Return("", fakeErr)
	_, err = extractSubInfosFromExecResultOld(context.Background(), mockedSubInfoResults)
	require.Error(t, err)

	mockedSubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetString(gomock.Any(), uint64(0), uint64(7)).Return("", fakeErr)
	_, err = extractSubInfosFromExecResultOld(context.Background(), mockedSubInfoResults)
	require.Error(t, err)

	mockedSubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetString(gomock.Any(), uint64(0), uint64(6)).Return("*", fakeErr)
	_, err = extractSubInfosFromExecResultOld(context.Background(), mockedSubInfoResults)
	require.Error(t, err)

	mockedSubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetString(gomock.Any(), uint64(0), uint64(5)).Return("db1", fakeErr)
	_, err = extractSubInfosFromExecResultOld(context.Background(), mockedSubInfoResults)
	require.Error(t, err)

	mockedSubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetString(gomock.Any(), uint64(0), uint64(4)).Return("pub1", fakeErr)
	_, err = extractSubInfosFromExecResultOld(context.Background(), mockedSubInfoResults)
	require.Error(t, err)

	mockedSubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetString(gomock.Any(), uint64(0), uint64(3)).Return("sys", fakeErr)
	_, err = extractSubInfosFromExecResultOld(context.Background(), mockedSubInfoResults)
	require.Error(t, err)

	mockedSubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(2)).Return(true, fakeErr)
	_, err = extractSubInfosFromExecResultOld(context.Background(), mockedSubInfoResults)
	require.Error(t, err)

	mockedSubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(1)).Return(true, fakeErr)
	_, err = extractSubInfosFromExecResultOld(context.Background(), mockedSubInfoResults)
	require.Error(t, err)

	mockedSubInfoResults[0].(*mock_frontend.MockExecResult).EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(1), fakeErr)
	_, err = extractSubInfosFromExecResultOld(context.Background(), mockedSubInfoResults)
	require.Error(t, err)
}

func Test_doDropCcprSubscription(t *testing.T) {
	convey.Convey("drop ccpr subscription - subscription exists", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		// Mock count result (subscription exists)
		mockedCountResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(1), nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "commit;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		// check subscription exists
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedCountResult(ctrl))
		// update drop_at
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

		dcs := tree.NewDropCcprSubscription(false, "550e8400-e29b-41d4-a716-446655440000")
		err := doDropCcprSubscription(ctx, ses, dcs)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("drop ccpr subscription - subscription not exists without if exists", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		// Mock count result (subscription not exists)
		mockedCountResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(0), nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "commit;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		// check subscription exists
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedCountResult(ctrl))

		dcs := tree.NewDropCcprSubscription(false, "550e8400-e29b-41d4-a716-446655440000")
		err := doDropCcprSubscription(ctx, ses, dcs)
		convey.So(err, convey.ShouldBeError)
	})

	convey.Convey("drop ccpr subscription - subscription not exists with if exists", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		// Mock count result (subscription not exists)
		mockedCountResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(0), nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "commit;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		// check subscription exists
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedCountResult(ctrl))

		dcs := tree.NewDropCcprSubscription(true, "550e8400-e29b-41d4-a716-446655440000")
		err := doDropCcprSubscription(ctx, ses, dcs)
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_doResumeCcprSubscription(t *testing.T) {
	convey.Convey("resume ccpr subscription - subscription exists", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		// Mock count result (subscription exists)
		mockedCountResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(1), nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "commit;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		// check subscription exists
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedCountResult(ctrl))
		// update state
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

		rcs := tree.NewResumeCcprSubscription("550e8400-e29b-41d4-a716-446655440000")
		err := doResumeCcprSubscription(ctx, ses, rcs)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("resume ccpr subscription - subscription not exists", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		// Mock count result (subscription not exists)
		mockedCountResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(0), nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "commit;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		// check subscription exists
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedCountResult(ctrl))

		rcs := tree.NewResumeCcprSubscription("550e8400-e29b-41d4-a716-446655440000")
		err := doResumeCcprSubscription(ctx, ses, rcs)
		convey.So(err, convey.ShouldBeError)
	})
}

func Test_doPauseCcprSubscription(t *testing.T) {
	convey.Convey("pause ccpr subscription - subscription exists", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		// Mock count result (subscription exists)
		mockedCountResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(1), nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "commit;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		// check subscription exists
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedCountResult(ctrl))
		// update state
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

		pcs := tree.NewPauseCcprSubscription("550e8400-e29b-41d4-a716-446655440000")
		err := doPauseCcprSubscription(ctx, ses, pcs)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("pause ccpr subscription - subscription not exists", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		// Mock count result (subscription not exists)
		mockedCountResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(0), nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "commit;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		// check subscription exists
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedCountResult(ctrl))

		pcs := tree.NewPauseCcprSubscription("550e8400-e29b-41d4-a716-446655440000")
		err := doPauseCcprSubscription(ctx, ses, pcs)
		convey.So(err, convey.ShouldBeError)
	})
}

func Test_maskPasswordInUri(t *testing.T) {
	tests := []struct {
		name     string
		uri      string
		expected string
	}{
		{
			name:     "standard uri with password",
			uri:      "mysql://user:password123@localhost:3306",
			expected: "mysql://user:***@localhost:3306",
		},
		{
			name:     "uri with account separator",
			uri:      "mysql://account#user:password@host:3306",
			expected: "mysql://account#user:***@host:3306",
		},
		{
			name:     "non mysql uri",
			uri:      "postgres://user:pass@host:5432",
			expected: "postgres://user:pass@host:5432",
		},
		{
			name:     "invalid uri format without @",
			uri:      "mysql://userpassword",
			expected: "mysql://userpassword",
		},
		{
			name:     "uri without password",
			uri:      "mysql://user@localhost:3306",
			expected: "mysql://user@localhost:3306",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := maskPasswordInUri(tt.uri)
			require.Equal(t, tt.expected, result)
		})
	}
}

func Test_extractWatermarkFromContext(t *testing.T) {
	tests := []struct {
		name        string
		contextJSON string
		expectNil   bool
	}{
		{
			name:        "empty context",
			contextJSON: "",
			expectNil:   true,
		},
		{
			name:        "invalid json",
			contextJSON: "invalid json",
			expectNil:   true,
		},
		{
			name:        "context with float watermark",
			contextJSON: `{"watermark": 1704067200000000000}`,
			expectNil:   false,
		},
		{
			name:        "context with current_snapshot_ts",
			contextJSON: `{"current_snapshot_ts": 1704067200000000000}`,
			expectNil:   false,
		},
		{
			name:        "context without watermark",
			contextJSON: `{"other_field": "value"}`,
			expectNil:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := extractWatermarkFromContext(tt.contextJSON)
			if tt.expectNil {
				require.Nil(t, result)
			} else {
				require.NotNil(t, result)
			}
		})
	}
}

func Test_doShowCcprSubscriptions(t *testing.T) {
	convey.Convey("show ccpr subscriptions", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		// Mock ccpr subscriptions result
		// SQL: SELECT task_id, db_name, table_name, sync_level, state, error_message, watermark
		mockedCcprSubResults := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			// task_id (col 0)
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return("test-task-id", nil).AnyTimes()
			// db_name (col 1, nullable)
			er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(1)).Return(false, nil).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return("testdb", nil).AnyTimes()
			// table_name (col 2, nullable)
			er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(2)).Return(true, nil).AnyTimes()
			// sync_level (col 3)
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(3)).Return("database", nil).AnyTimes()
			// state (col 4)
			er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(4)).Return(int64(0), nil).AnyTimes()
			// error_message (col 5, nullable)
			er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(5)).Return(true, nil).AnyTimes()
			// watermark (col 6, nullable)
			er.EXPECT().ColumnIsNull(gomock.Any(), uint64(0), uint64(6)).Return(true, nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "commit;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		// query ccpr subscriptions
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedCcprSubResults(ctrl))

		scs := &tree.ShowCcprSubscriptions{TaskId: "test-task-id"}
		err := doShowCcprSubscriptions(ctx, ses, scs)
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_doShowPublicationCoverage(t *testing.T) {
	type pubRow struct {
		accountID   int64
		accountName string
		dbName      string
		tables      string
		subs        string
	}

	newCheckColResult := func(ctrl *gomock.Controller, exists bool) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		n := uint64(0)
		if exists {
			n = 1
		}
		er.EXPECT().GetRowCount().Return(n).AnyTimes()
		return []interface{}{er}
	}

	newPubResult := func(ctrl *gomock.Controller, pubs []pubRow, newSchema bool) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(len(pubs))).AnyTimes()
		getStr := func(col uint64, val func(pubRow) string) {
			er.EXPECT().GetString(gomock.Any(), gomock.Any(), col).DoAndReturn(
				func(_ context.Context, r, _ uint64) (string, error) { return val(pubs[r]), nil }).AnyTimes()
		}
		getUint64 := func(col uint64, val func(pubRow) uint64) {
			er.EXPECT().GetUint64(gomock.Any(), gomock.Any(), col).DoAndReturn(
				func(_ context.Context, r, _ uint64) (uint64, error) { return val(pubs[r]), nil }).AnyTimes()
		}
		er.EXPECT().GetInt64(gomock.Any(), gomock.Any(), uint64(0)).DoAndReturn(
			func(_ context.Context, r, _ uint64) (int64, error) { return pubs[r].accountID, nil }).AnyTimes()
		if newSchema {
			// account_id, account_name, pub_name, database_name, database_id,
			// table_list, account_list, created_time, update_time, owner, creator, comment
			getStr(1, func(p pubRow) string { return p.accountName })
			getStr(2, func(p pubRow) string { return "pub1" })
			getStr(3, func(p pubRow) string { return p.dbName })
			getUint64(4, func(p pubRow) uint64 { return 0 })
			getStr(5, func(p pubRow) string { return p.tables })
			getStr(6, func(p pubRow) string { return p.subs })
			getStr(7, func(p pubRow) string { return "" })
			er.EXPECT().ColumnIsNull(gomock.Any(), gomock.Any(), uint64(8)).Return(true, nil).AnyTimes()
			getUint64(9, func(p pubRow) uint64 { return 0 })
			getUint64(10, func(p pubRow) uint64 { return 0 })
			getStr(11, func(p pubRow) string { return "" })
		} else {
			// old schema without account_name: account_id, pub_name, database_name,
			// database_id, table_list, account_list, created_time, update_time, owner, creator, comment
			getStr(1, func(p pubRow) string { return "pub1" })
			getStr(2, func(p pubRow) string { return p.dbName })
			getUint64(3, func(p pubRow) uint64 { return 0 })
			getStr(4, func(p pubRow) string { return p.tables })
			getStr(5, func(p pubRow) string { return p.subs })
			getStr(6, func(p pubRow) string { return "" })
			er.EXPECT().ColumnIsNull(gomock.Any(), gomock.Any(), uint64(7)).Return(true, nil).AnyTimes()
			getUint64(8, func(p pubRow) uint64 { return 0 })
			getUint64(9, func(p pubRow) uint64 { return 0 })
			getStr(10, func(p pubRow) string { return "" })
		}
		return []interface{}{er}
	}

	newTablesResult := func(ctrl *gomock.Controller, tables []string) []interface{} {
		er := mock_frontend.NewMockExecResult(ctrl)
		er.EXPECT().GetRowCount().Return(uint64(len(tables))).AnyTimes()
		er.EXPECT().GetString(gomock.Any(), gomock.Any(), uint64(0)).DoAndReturn(
			func(_ context.Context, r, _ uint64) (string, error) { return tables[r], nil }).AnyTimes()
		return []interface{}{er}
	}

	pubOwnedByAcc1 := pubRow{accountID: 1, accountName: "acc1", dbName: "db1", tables: "t1,t2", subs: "acc2"}

	cases := []struct {
		name        string
		tenantName  string
		tenantID    uint32
		newSchema   bool
		pubs        []pubRow
		tablesQuery bool
		tables      []string
		wantErr     string
		wantDbs     []string
		wantTables  []string
	}{
		{
			name:       "owner not in explicit subscriber list",
			tenantName: "acc1", tenantID: 1, newSchema: true,
			pubs:       []pubRow{pubOwnedByAcc1},
			wantDbs:    []string{"db1", "db1"},
			wantTables: []string{"t1", "t2"},
		},
		{
			name:       "subscriber in explicit list",
			tenantName: "acc2", tenantID: 2, newSchema: true,
			pubs:       []pubRow{pubOwnedByAcc1},
			wantDbs:    []string{"db1", "db1"},
			wantTables: []string{"t1", "t2"},
		},
		{
			name:       "unrelated account is rejected",
			tenantName: "acc3", tenantID: 3, newSchema: true,
			pubs:    []pubRow{pubOwnedByAcc1},
			wantErr: "account 'acc3' is not allowed to access publication 'pub1'",
		},
		{
			name:       "sys can inspect any publication coverage",
			tenantName: sysAccountName, tenantID: sysAccountID, newSchema: true,
			pubs:       []pubRow{pubOwnedByAcc1},
			wantDbs:    []string{"db1", "db1"},
			wantTables: []string{"t1", "t2"},
		},
		{
			name:       "own publication wins over identically named accessible publication",
			tenantName: "acc1", tenantID: 1, newSchema: true,
			pubs: []pubRow{
				{accountID: 2, accountName: "acc2", dbName: pubsub.TableAll, tables: pubsub.TableAll, subs: pubsub.AccountAll},
				pubOwnedByAcc1,
			},
			wantDbs:    []string{"db1", "db1"},
			wantTables: []string{"t1", "t2"},
		},
		{
			name:       "subscriber resolves the publication it can access when shadowed by a denied one",
			tenantName: "acc2", tenantID: 2, newSchema: true,
			pubs: []pubRow{
				{accountID: 1, accountName: "acc1", dbName: "db1", tables: "t1,t2", subs: "acc3"},
				{accountID: 3, accountName: "acc3", dbName: "db3", tables: "t9", subs: "acc2"},
			},
			wantDbs:    []string{"db3"},
			wantTables: []string{"t9"},
		},
		{
			name:       "two accessible same-named publications report ambiguity",
			tenantName: "acc2", tenantID: 2, newSchema: true,
			pubs: []pubRow{
				{accountID: 1, accountName: "acc1", dbName: "db1", tables: "t1,t2", subs: "acc2"},
				{accountID: 3, accountName: "acc3", dbName: "db3", tables: "t9", subs: "acc2"},
			},
			wantErr: "publication name 'pub1' is ambiguous: 2 publications with this name " +
				"owned by accounts 'acc1', 'acc3' are accessible to account 'acc2'",
		},
		{
			name:       "ambiguity does not depend on catalog row order",
			tenantName: "acc2", tenantID: 2, newSchema: true,
			pubs: []pubRow{
				{accountID: 3, accountName: "acc3", dbName: "db3", tables: "t9", subs: "acc2"},
				{accountID: 1, accountName: "acc1", dbName: "db1", tables: "t1,t2", subs: "acc2"},
			},
			wantErr: "publication name 'pub1' is ambiguous: 2 publications with this name " +
				"owned by accounts 'acc1', 'acc3' are accessible to account 'acc2'",
		},
		{
			name:       "sys reports ambiguity between publications it does not own",
			tenantName: sysAccountName, tenantID: sysAccountID, newSchema: true,
			pubs: []pubRow{
				{accountID: 1, accountName: "acc1", dbName: "db1", tables: "t1,t2", subs: "acc2"},
				{accountID: 3, accountName: "acc3", dbName: "db3", tables: "t9", subs: "acc3"},
			},
			wantErr: "publication name 'pub1' is ambiguous: 2 publications with this name " +
				"owned by accounts 'acc1', 'acc3' are accessible to account 'sys'",
		},
		{
			name:       "own publication wins over several accessible ones",
			tenantName: "acc1", tenantID: 1, newSchema: true,
			pubs: []pubRow{
				{accountID: 2, accountName: "acc2", dbName: pubsub.TableAll, tables: pubsub.TableAll, subs: pubsub.AccountAll},
				{accountID: 3, accountName: "acc3", dbName: pubsub.TableAll, tables: pubsub.TableAll, subs: pubsub.AccountAll},
				pubOwnedByAcc1,
			},
			wantDbs:    []string{"db1", "db1"},
			wantTables: []string{"t1", "t2"},
		},
		{
			name:       "ambiguity without account_name column reports owner ids",
			tenantName: "acc2", tenantID: 2, newSchema: false,
			pubs: []pubRow{
				{accountID: 1, dbName: "db1", tables: "t1,t2", subs: "acc2"},
				{accountID: 3, dbName: "db3", tables: "t9", subs: "acc2"},
			},
			wantErr: "publication name 'pub1' is ambiguous: 2 publications with this name " +
				"owned by accounts account_id 1, account_id 3 are accessible to account 'acc2'",
		},
		{
			name:       "missing publication reports not exist",
			tenantName: "acc1", tenantID: 1, newSchema: true,
			pubs:    nil,
			wantErr: "publication 'pub1' does not exist",
		},
		{
			name:       "owner without account_name column",
			tenantName: "acc1", tenantID: 1, newSchema: false,
			pubs:       []pubRow{pubOwnedByAcc1},
			wantDbs:    []string{"db1", "db1"},
			wantTables: []string{"t1", "t2"},
		},
		{
			name:       "owner of database level publication sees all tables",
			tenantName: "acc1", tenantID: 1, newSchema: true,
			pubs: []pubRow{
				{accountID: 1, accountName: "acc1", dbName: "db1", tables: pubsub.TableAll, subs: "acc2"},
			},
			tablesQuery: true,
			tables:      []string{"ta", "tb"},
			wantDbs:     []string{"db1", "db1", "db1"},
			wantTables:  []string{pubsub.TableAll, "ta", "tb"},
		},
		{
			name:       "sys enumerates a cold publication owner's tables",
			tenantName: sysAccountName, tenantID: sysAccountID, newSchema: true,
			pubs:        []pubRow{{accountID: 1, accountName: "acc1", dbName: "db1", tables: pubsub.TableAll, subs: "acc2"}},
			tablesQuery: true, tables: []string{"ta"},
			wantDbs: []string{"db1", "db1"}, wantTables: []string{pubsub.TableAll, "ta"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			tenant := &TenantInfo{
				Tenant:        tc.tenantName,
				User:          rootName,
				DefaultRole:   moAdminRoleName,
				TenantID:      tc.tenantID,
				UserID:        rootID,
				DefaultRoleID: moAdminRoleID,
			}
			ses := newSes(nil, ctrl)
			ses.tenant = tenant

			pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
			pu.SV.SetDefaultValues()
			setPu("", pu)

			ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
			ctx = defines.AttachAccount(ctx, tc.tenantID, rootID, moAdminRoleID)

			results := [][]interface{}{
				newCheckColResult(ctrl, false), // no extra column on legacy schemas
				newCheckColResult(ctrl, tc.newSchema),
				newPubResult(ctrl, tc.pubs, tc.newSchema),
			}
			if tc.tablesQuery {
				results = append(results, newTablesResult(ctrl, tc.tables))
			}

			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer bhStub.Reset()

			bh.EXPECT().Close().Return().AnyTimes()
			bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
			for _, res := range results {
				bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil)
				bh.EXPECT().GetExecResultSet().Return(res)
			}

			spc := &tree.ShowPublicationCoverage{Name: "pub1"}
			var activated []uint32
			ses.txnHandler.storage = &featureLimitCatalogEngine{activate: func(_ context.Context, id uint32) error {
				activated = append(activated, id)
				return nil
			}}
			err := doShowPublicationCoverage(ctx, ses, spc)
			if tc.tablesQuery && tc.tenantID != uint32(tc.pubs[0].accountID) {
				require.Equal(t, []uint32{uint32(tc.pubs[0].accountID)}, activated)
			} else {
				require.Empty(t, activated)
			}
			if tc.wantErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.wantErr)
				return
			}
			require.NoError(t, err)

			var gotDbs, gotTables []string
			for _, row := range ses.mrs.Data {
				gotDbs = append(gotDbs, row[0].(string))
				gotTables = append(gotTables, row[1].(string))
			}
			require.Equal(t, tc.wantDbs, gotDbs)
			require.Equal(t, tc.wantTables, gotTables)
		})
	}
}

func Test_parseSubscriptionUri(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		wantAccount string
		wantUser    string
		wantPass    string
		wantHost    string
		wantPort    int
		wantErr     bool
	}{
		{
			name:        "valid URI with account",
			uri:         "mysql://account1#user1:password123@127.0.0.1:6001",
			wantAccount: "account1",
			wantUser:    "user1",
			wantPass:    "password123",
			wantHost:    "127.0.0.1",
			wantPort:    6001,
			wantErr:     false,
		},
		{
			name:        "valid URI without account",
			uri:         "mysql://user1:password123@localhost:3306",
			wantAccount: "",
			wantUser:    "user1",
			wantPass:    "password123",
			wantHost:    "localhost",
			wantPort:    3306,
			wantErr:     false,
		},
		{
			name:        "valid URI with empty account prefix",
			uri:         "mysql://#user1:password123@host:3306",
			wantAccount: "",
			wantUser:    "user1",
			wantPass:    "password123",
			wantHost:    "host",
			wantPort:    3306,
			wantErr:     false,
		},
		{
			name:        "valid URI with special characters in password",
			uri:         "mysql://acc#user:p@ss:word@host:3306",
			wantAccount: "acc",
			wantUser:    "user",
			wantPass:    "p@ss:word",
			wantHost:    "host",
			wantPort:    3306,
			wantErr:     true, // This will fail due to extra @ in password
		},
		{
			name:    "invalid URI - missing prefix",
			uri:     "user:pass@host:3306",
			wantErr: true,
		},
		{
			name:    "invalid URI - wrong prefix",
			uri:     "postgres://user:pass@host:3306",
			wantErr: true,
		},
		{
			name:    "invalid URI - missing @ separator",
			uri:     "mysql://userpasshost3306",
			wantErr: true,
		},
		{
			name:    "invalid URI - missing password",
			uri:     "mysql://user@host:3306",
			wantErr: true,
		},
		{
			name:    "invalid URI - missing port",
			uri:     "mysql://user:pass@host",
			wantErr: true,
		},
		{
			name:    "invalid URI - invalid port",
			uri:     "mysql://user:pass@host:abc",
			wantErr: true,
		},
		{
			name:    "invalid URI - empty",
			uri:     "",
			wantErr: true,
		},
		{
			name:    "invalid URI - only prefix",
			uri:     "mysql://",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			account, user, password, host, port, err := parseSubscriptionUri(tt.uri)
			if tt.wantErr {
				require.Error(t, err, "expected error for URI: %s", tt.uri)
				return
			}
			require.NoError(t, err, "unexpected error for URI: %s", tt.uri)
			require.Equal(t, tt.wantAccount, account, "account mismatch")
			require.Equal(t, tt.wantUser, user, "user mismatch")
			require.Equal(t, tt.wantPass, password, "password mismatch")
			require.Equal(t, tt.wantHost, host, "host mismatch")
			require.Equal(t, tt.wantPort, port, "port mismatch")
		})
	}
}

func Test_parseSubscriptionUri_EdgeCases(t *testing.T) {
	t.Run("URI with colon in password using account format", func(t *testing.T) {
		// Format: mysql://account#user:pass:with:colons@host:port
		// The password parsing should handle colons correctly (split on first : only for user:pass)
		uri := "mysql://acc#user:pass:with:colons@host:3306"
		account, user, password, host, port, err := parseSubscriptionUri(uri)
		require.NoError(t, err)
		require.Equal(t, "acc", account)
		require.Equal(t, "user", user)
		require.Equal(t, "pass:with:colons", password)
		require.Equal(t, "host", host)
		require.Equal(t, 3306, port)
	})

	t.Run("URI with numeric account name", func(t *testing.T) {
		uri := "mysql://12345#user:pass@host:3306"
		account, user, password, host, port, err := parseSubscriptionUri(uri)
		require.NoError(t, err)
		require.Equal(t, "12345", account)
		require.Equal(t, "user", user)
		require.Equal(t, "pass", password)
		require.Equal(t, "host", host)
		require.Equal(t, 3306, port)
	})

	t.Run("URI with IPv6 host", func(t *testing.T) {
		// Note: This test may fail due to IPv6 format complexity
		uri := "mysql://user:pass@::1:3306"
		_, _, _, _, _, err := parseSubscriptionUri(uri)
		// IPv6 addresses with colons will likely fail current parser
		require.Error(t, err)
	})

	t.Run("URI with large port number", func(t *testing.T) {
		uri := "mysql://user:pass@host:65535"
		_, _, _, _, port, err := parseSubscriptionUri(uri)
		require.NoError(t, err)
		require.Equal(t, 65535, port)
	})

	t.Run("URI with zero port", func(t *testing.T) {
		uri := "mysql://user:pass@host:0"
		_, _, _, _, port, err := parseSubscriptionUri(uri)
		require.NoError(t, err)
		require.Equal(t, 0, port)
	})
}

func Test_checkUpstreamPublicationCoverage_ConnectionError(t *testing.T) {
	ctx := context.Background()

	// Stub newUpstreamExecutorFunc to return an error
	originalFunc := newUpstreamExecutorFunc
	defer func() { newUpstreamExecutorFunc = originalFunc }()

	newUpstreamExecutorFunc = func(account, user, password string, ip string, port int, retryTimes int, retryDuration time.Duration, timeout string, classifier publication.ErrorClassifier) (*publication.UpstreamExecutor, error) {
		return nil, moerr.NewInternalErrorNoCtx("connection failed")
	}

	err := checkUpstreamPublicationCoverage(ctx, "acc", "user", "pass", "host", 3306, "pub1", "database", "db1", "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "failed to connect to upstream cluster")
}

func Test_doCreateSubscription_NotAdmin(t *testing.T) {
	convey.Convey("create subscription - not admin user", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		// Create a non-admin tenant
		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          "test_user",
			DefaultRole:   "test_role",
			TenantID:      1,
			UserID:        1,
			DefaultRoleID: 1,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, 1, 1, 1)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()

		cs := tree.NewCreateSubscription(true, "testdb", "", "mysql://user:pass@host:3306", "", "pub1", 0)
		err := doCreateSubscription(ctx, ses, cs)
		convey.So(err, convey.ShouldBeError)
		convey.So(err.Error(), convey.ShouldContainSubstring, "only admin can create subscription")
	})
}

func Test_doCreateSubscription_InvalidUri(t *testing.T) {
	convey.Convey("create subscription - invalid URI", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()

		// Test with invalid URI format
		cs := tree.NewCreateSubscription(true, "testdb", "", "invalid-uri", "", "pub1", 0)
		err := doCreateSubscription(ctx, ses, cs)
		convey.So(err, convey.ShouldBeError)
		convey.So(err.Error(), convey.ShouldContainSubstring, "invalid URI format")
	})
}

func Test_doCreateSubscription_TableLevelMissingDbName(t *testing.T) {
	convey.Convey("create subscription - table level missing db name", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant
		ses.SetDatabaseName("") // No current database

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		mockedDataKeyResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return("encrypted_key", nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		// Mock AesCFBDecodeWithKey to bypass actual decryption (AES key must be 16, 24, or 32 bytes)
		decryptStub := gostub.Stub(&cdc.AesCFBDecodeWithKey, func(context.Context, string, []byte) (string, error) {
			return "0123456789abcdef", nil // 16 bytes for AES-128
		})
		defer decryptStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "commit;").Return(nil).AnyTimes()
		// Query data key
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedDataKeyResult(ctrl))

		// Table level subscription with no db name and empty current database
		cs := tree.NewCreateSubscription(false, "", "test_table", "mysql://user:pass@host:3306", "", "pub1", 0)
		err := doCreateSubscription(ctx, ses, cs)
		convey.So(err, convey.ShouldBeError)
		convey.So(err.Error(), convey.ShouldContainSubstring, "database name cannot be empty for table level subscription")
	})
}

func Test_doCreateSubscription_TableLevelMissingTableName(t *testing.T) {
	convey.Convey("create subscription - table level missing table name", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		mockedDataKeyResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return("encrypted_key", nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		// Mock AesCFBDecodeWithKey to bypass actual decryption (AES key must be 16, 24, or 32 bytes)
		decryptStub := gostub.Stub(&cdc.AesCFBDecodeWithKey, func(context.Context, string, []byte) (string, error) {
			return "0123456789abcdef", nil // 16 bytes for AES-128
		})
		defer decryptStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "commit;").Return(nil).AnyTimes()
		// Query data key
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedDataKeyResult(ctrl))

		// Table level subscription with empty table name
		cs := tree.NewCreateSubscription(false, "db1", "", "mysql://user:pass@host:3306", "", "pub1", 0)
		err := doCreateSubscription(ctx, ses, cs)
		convey.So(err, convey.ShouldBeError)
		convey.So(err.Error(), convey.ShouldContainSubstring, "table name cannot be empty for table level subscription")
	})
}

func Test_doCreateSubscription_NoDataKey(t *testing.T) {
	convey.Convey("create subscription - no data key", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses := newSes(nil, ctrl)
		ses.tenant = tenant

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)

		mockedEmptyResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(0)).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "begin;").Return(nil).AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), "rollback;").Return(nil).AnyTimes()
		// Query data key returns empty
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedEmptyResult(ctrl))

		cs := tree.NewCreateSubscription(true, "testdb", "", "mysql://user:pass@host:3306", "", "pub1", 0)
		err := doCreateSubscription(ctx, ses, cs)
		convey.So(err, convey.ShouldBeError)
		convey.So(err.Error(), convey.ShouldContainSubstring, "no data key")
	})
}

func Test_doCreateSubscription_SyncLevels(t *testing.T) {
	tests := []struct {
		name          string
		isDatabase    bool
		dbName        string
		tableName     string
		expectedLevel string
	}{
		{
			name:          "account level - empty db name",
			isDatabase:    true,
			dbName:        "",
			tableName:     "",
			expectedLevel: "account",
		},
		{
			name:          "database level",
			isDatabase:    true,
			dbName:        "testdb",
			tableName:     "",
			expectedLevel: "database",
		},
		{
			name:          "table level",
			isDatabase:    false,
			dbName:        "testdb",
			tableName:     "testtable",
			expectedLevel: "table",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cs := tree.NewCreateSubscription(tt.isDatabase, tree.Identifier(tt.dbName), tt.tableName, "mysql://user:pass@host:3306", "", "pub1", 0)

			require.Equal(t, tt.expectedLevel, subscriptionSyncLevel(cs))
		})
	}
}

// Test_buildSubscriptionContextJSON_GoodPath tests the good path of buildSubscriptionContextJSON
func Test_buildSubscriptionContextJSON_GoodPath(t *testing.T) {
	convey.Convey("buildSubscriptionContextJSON good path", t, func() {
		tableIDs := map[string]TableIDInfo{
			"db1.t1": {TableID: 100, DbID: 1, DbName: "db1", TableName: "t1"},
			"db1.t2": {TableID: 101, DbID: 1, DbName: "db1", TableName: "t2"},
		}
		indexTableMappings := map[string]string{
			"upstream_idx1": "downstream_idx1",
			"upstream_idx2": "downstream_idx2",
		}

		jsonStr, err := buildSubscriptionContextJSON(tableIDs, indexTableMappings)
		convey.So(err, convey.ShouldBeNil)
		convey.So(jsonStr, convey.ShouldNotBeEmpty)
		convey.So(jsonStr, convey.ShouldContainSubstring, "table_ids")
		convey.So(jsonStr, convey.ShouldContainSubstring, "index_table_mappings")
		convey.So(jsonStr, convey.ShouldContainSubstring, "aobject_map")
	})
}

// Test_checkDatabaseExists_GoodPath tests the good path of checkDatabaseExists
func Test_checkDatabaseExists_GoodPath(t *testing.T) {
	convey.Convey("checkDatabaseExists good path - database exists", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.Background(), sysAccountID)

		// Mock result - database exists
		mockedResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedResult(ctrl))

		exists, err := checkDatabaseExists(ctx, bh, "test_db")
		convey.So(err, convey.ShouldBeNil)
		convey.So(exists, convey.ShouldBeTrue)
	})

	convey.Convey("checkDatabaseExists good path - database not exists", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.Background(), sysAccountID)

		// Mock result - database not exists
		mockedResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(0)).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedResult(ctrl))

		exists, err := checkDatabaseExists(ctx, bh, "nonexistent_db")
		convey.So(err, convey.ShouldBeNil)
		convey.So(exists, convey.ShouldBeFalse)
	})
}

// Test_checkTableExists_GoodPath tests the good path of checkTableExists
func Test_checkTableExists_GoodPath(t *testing.T) {
	convey.Convey("checkTableExists good path - table exists", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := context.Background()

		// Mock result - table exists
		mockedResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedResult(ctrl))

		exists, err := checkTableExists(ctx, bh, "test_db", "test_table")
		convey.So(err, convey.ShouldBeNil)
		convey.So(exists, convey.ShouldBeTrue)
	})

	convey.Convey("checkTableExists good path - table not exists", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := context.Background()

		// Mock result - table not exists
		mockedResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(0)).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedResult(ctrl))

		exists, err := checkTableExists(ctx, bh, "test_db", "nonexistent_table")
		convey.So(err, convey.ShouldBeNil)
		convey.So(exists, convey.ShouldBeFalse)
	})
}

// Test_getDatabaseID_GoodPath tests the good path of getDatabaseID
func Test_getDatabaseID_GoodPath(t *testing.T) {
	convey.Convey("getDatabaseID good path", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := context.Background()

		// Mock result - database ID found
		mockedResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(0)).Return(uint64(12345), nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedResult(ctrl))

		dbID, err := getDatabaseID(ctx, bh, "test_db")
		convey.So(err, convey.ShouldBeNil)
		convey.So(dbID, convey.ShouldEqual, uint64(12345))
	})
}

// Test_getTableID_GoodPath tests the good path of getTableID
func Test_getTableID_GoodPath(t *testing.T) {
	convey.Convey("getTableID good path", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := context.Background()

		// Mock result - table ID found
		mockedResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetUint64(gomock.Any(), uint64(0), uint64(0)).Return(uint64(67890), nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return(mockedResult(ctrl))

		tableID, err := getTableID(ctx, bh, "test_db", "test_table")
		convey.So(err, convey.ShouldBeNil)
		convey.So(tableID, convey.ShouldEqual, uint64(67890))
	})
}

// Test_getDownstreamIndexTables_GoodPath tests the good path of getDownstreamIndexTables
func Test_getDownstreamIndexTables_GoodPath(t *testing.T) {
	convey.Convey("getDownstreamIndexTables good path - has index tables", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := context.Background()

		// Mock table ID result
		mockedTableIdResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(100), nil).AnyTimes()
			return []interface{}{er}
		}

		// Mock index tables result
		mockedIndexResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(2)).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return("idx_table_1", nil).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(0), uint64(1)).Return("idx_name_1", nil).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(0)).Return("idx_table_2", nil).AnyTimes()
			er.EXPECT().GetString(gomock.Any(), uint64(1), uint64(1)).Return("idx_name_2", nil).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		// First call - get table ID
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil)
		bh.EXPECT().GetExecResultSet().Return(mockedTableIdResult(ctrl))
		// Second call - get index tables
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil)
		bh.EXPECT().GetExecResultSet().Return(mockedIndexResult(ctrl))

		indexTables, err := getDownstreamIndexTables(ctx, bh, "test_db", "test_table")
		convey.So(err, convey.ShouldBeNil)
		convey.So(len(indexTables), convey.ShouldEqual, 2)
		convey.So(indexTables["idx_table_1"], convey.ShouldEqual, "idx_name_1")
		convey.So(indexTables["idx_table_2"], convey.ShouldEqual, "idx_name_2")
	})

	convey.Convey("getDownstreamIndexTables good path - no index tables", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := context.Background()

		// Mock table ID result
		mockedTableIdResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
			er.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(100), nil).AnyTimes()
			return []interface{}{er}
		}

		// Mock empty index tables result
		mockedEmptyResult := func(ctrl *gomock.Controller) []interface{} {
			er := mock_frontend.NewMockExecResult(ctrl)
			er.EXPECT().GetRowCount().Return(uint64(0)).AnyTimes()
			return []interface{}{er}
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		// First call - get table ID
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil)
		bh.EXPECT().GetExecResultSet().Return(mockedTableIdResult(ctrl))
		// Second call - get index tables (empty)
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil)
		bh.EXPECT().GetExecResultSet().Return(mockedEmptyResult(ctrl))

		indexTables, err := getDownstreamIndexTables(ctx, bh, "test_db", "test_table")
		convey.So(err, convey.ShouldBeNil)
		convey.So(len(indexTables), convey.ShouldEqual, 0)
	})
}

// Test_insertCCPRDbAndTableRecords_GoodPath tests the good path of insertCCPRDbAndTableRecords
func Test_insertCCPRDbAndTableRecords_GoodPath(t *testing.T) {
	convey.Convey("insertCCPRDbAndTableRecords good path", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := context.Background()

		tableIDs := map[string]TableIDInfo{
			"db1.t1": {TableID: 100, DbID: 1, DbName: "db1", TableName: "t1"},
			"db1.t2": {TableID: 101, DbID: 1, DbName: "db1", TableName: "t2"},
			"db2.t3": {TableID: 102, DbID: 2, DbName: "db2", TableName: "t3"},
		}

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		// Expect multiple Exec calls for inserting DB and table records
		// db1 insert (1 db + 2 tables), db2 insert (1 db + 1 table) = 5 total inserts
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

		err := insertCCPRDbAndTableRecords(ctx, bh, tableIDs, "test-task-id", uint32(1))
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_insertCCPRDbAndTableRecords_EscapesStrings(t *testing.T) {
	convey.Convey("insertCCPRDbAndTableRecords escapes SQL strings", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := context.Background()
		tableIDs := map[string]TableIDInfo{
			"db'.t'": {TableID: 100, DbID: 1, DbName: "db'name", TableName: "t'name"},
		}

		var executed []string
		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().
			Exec(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, sql string) error {
				executed = append(executed, sql)
				return nil
			}).
			Times(2)

		err := insertCCPRDbAndTableRecords(ctx, bh, tableIDs, "task'id", uint32(1))
		convey.So(err, convey.ShouldBeNil)
		convey.So(executed, convey.ShouldHaveLength, 2)
		convey.So(executed[0], convey.ShouldContainSubstring, sanitizeSQLInput("task'id"))
		convey.So(executed[0], convey.ShouldContainSubstring, sanitizeSQLInput("db'name"))
		convey.So(executed[1], convey.ShouldContainSubstring, sanitizeSQLInput("task'id"))
		convey.So(executed[1], convey.ShouldContainSubstring, sanitizeSQLInput("db'name"))
		convey.So(executed[1], convey.ShouldContainSubstring, sanitizeSQLInput("t'name"))
	})
}

func Test_getSubscriptionMeta_ErrorPropagation(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockEngine := mock_frontend.NewMockEngine(ctrl)
	mockTxn := mock_frontend.NewMockTxnOperator(ctrl)
	mockBh := mock_frontend.NewMockBackgroundExec(ctrl)

	ses := newSes(nil, ctrl)

	// Override StorageEngine after newSes (which sets its own pu with nil engine)
	pu := getPu(ses.GetService())
	pu.StorageEngine = mockEngine
	ctx := context.WithValue(context.Background(), config.ParameterUnitKey, pu)

	t.Run("returns NoDB when Database fails with ErrBadDB", func(t *testing.T) {
		badDBErr := moerr.NewBadDB(ctx, "test_db")
		mockEngine.EXPECT().Database(gomock.Any(), "test_db", mockTxn).Return(nil, badDBErr)

		_, err := getSubscriptionMeta(ctx, "test_db", ses, mockTxn, mockBh)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDB),
			"non-ExpectedEOB errors should still return NoDB for backward compatibility, got: %v", err)
	})

	t.Run("returns nil when Database fails with ExpectedEOB", func(t *testing.T) {
		mockEngine.EXPECT().Database(gomock.Any(), "invisible_db", mockTxn).Return(nil, moerr.GetOkExpectedEOB())
		silentSes, logs := newObservedProtocolSession()
		silentSes.service = ses.GetService()

		sub, err := getSubscriptionMeta(ctx, "invisible_db", silentSes, mockTxn, mockBh)
		require.NoError(t, err, "ExpectedEOB should return nil — database not visible means not a subscription")
		require.Nil(t, sub)
		require.Equal(t, 0, logs.Len())
	})

	t.Run("returns NoDB when Database fails with internal error", func(t *testing.T) {
		internalErr := moerr.NewInternalErrorNoCtx("engine failure")
		mockEngine.EXPECT().Database(gomock.Any(), "test_db", mockTxn).Return(nil, internalErr)

		_, err := getSubscriptionMeta(ctx, "test_db", ses, mockTxn, mockBh)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDB),
			"non-ExpectedEOB errors should still return NoDB, got: %v", err)
	})

	t.Run("returns nil for non-subscription database", func(t *testing.T) {
		mockDB := mock_frontend.NewMockDatabase(ctrl)
		mockDB.EXPECT().IsSubscription(gomock.Any()).Return(false)
		mockEngine.EXPECT().Database(gomock.Any(), "normal_db", mockTxn).Return(mockDB, nil)

		sub, err := getSubscriptionMeta(ctx, "normal_db", ses, mockTxn, mockBh)
		require.NoError(t, err)
		require.Nil(t, sub)
	})
}

// TestSplitPublicationPersistedTableList proves the persisted membership
// split preserves identifier bytes end to end: publication and subscription
// statements accept quoted identifiers with leading or trailing spaces, the
// list is their exact comma-joined byte sequence, and the subscriber's
// InSubMetaTables compares the exact names - so a trimmed split would
// validate a name the publisher never published (the round-15 review's
// ' t' becomes 't' and admission fails 'table t not exists') or silently
// inspect a same-named trimmed counterpart. Only genuinely empty segments
// are dropped.
func TestSplitPublicationPersistedTableList(t *testing.T) {
	require.Equal(t, []string{"base", "v_only"},
		splitPublicationPersistedTableList("base,v_only"))

	// quoted bytes survive untouched, in any position
	require.Equal(t, []string{" t", " v"},
		splitPublicationPersistedTableList(strings.Join([]string{" t", " v"}, pubsub.Sep)))
	require.Equal(t, []string{" t"},
		splitPublicationPersistedTableList(" t"))
	require.Equal(t, []string{"v_only", "  spaced  view"},
		splitPublicationPersistedTableList("v_only"+","+"  spaced  view"))
	// the split is the exact inverse of the join that persists the list
	names := []string{" t", "plain", "  spaced"}
	require.Equal(t, names,
		splitPublicationPersistedTableList(strings.Join(names, pubsub.Sep)))
	// a trailing counterpart of the same name stays distinct
	require.Equal(t, []string{"t", " t", "t "},
		splitPublicationPersistedTableList("t"+","+" t"+","+"t "))
	// genuinely empty segments are dropped without touching any byte
	require.Equal(t, []string{"base"}, splitPublicationPersistedTableList("base,,"))
	require.Empty(t, splitPublicationPersistedTableList(""))
}

func TestBatchInsertMoSubsSQLAndErrors(t *testing.T) {
	accounts := map[int32]*pubsub.AccountInfo{
		8: {Id: 8, Name: `a'\b`},
		9: {Id: 9, Name: `other`},
	}
	const want = `insert into mo_catalog.mo_subs (sub_account_id, sub_account_name, pub_account_id, pub_account_name, pub_name, pub_database, pub_tables, pub_time, pub_comment, status) values (8, 'a''\\b', 7, 'p''\\q', 'pub''x', 'db\\name', 'tab''a,tab2', now(), 'c''\\m', 0),(9, 'other', 7, 'p''\\q', 'pub''x', 'db\\name', 'tab''a,tab2', now(), 'c''\\m', 0)`
	call := func(bh *backgroundExecTest, ids []int32) error {
		return batchInsertMoSubs(context.Background(), bh, 7, `p'\q`, `pub'x`, `db\name`, `tab'a,tab2`, `c'\m`, ids, accounts)
	}
	bh := &backgroundExecTest{}
	require.NoError(t, call(bh, nil))
	require.Empty(t, bh.executedSQLs)
	require.NoError(t, call(bh, []int32{8, 9}))
	require.Equal(t, []string{want}, bh.executedSQLs)
	require.Equal(t, []uint32{catalog.System_Account}, bh.executionAccountIDs)

	sentinel := errors.New("batch insert failed")
	failed := &backgroundExecTest{sql2err: map[string]error{want: sentinel}}
	require.ErrorIs(t, call(failed, []int32{8, 9}), sentinel)
	require.Equal(t, []string{want}, failed.executedSQLs)
}
