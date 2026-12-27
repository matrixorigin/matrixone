// Copyright 2026 Matrix Origin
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
	"fmt"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

func TestRejectEvolvedPublicationTables(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 7)
	evolvedExtra := string(api.MustMarshalTblExtra(&api.SchemaExtra{FeatureFlag: features.SchemaEvolved}))
	plainExtra := string(api.MustMarshalTblExtra(&api.SchemaExtra{}))

	t.Run("DATABASE * rejects evolved user table in publisher account", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		q := fmt.Sprintf(
			"select reldatabase, relname, extra_info from mo_catalog.mo_tables where account_id = 7 and relkind = '%s' and reldatabase not in (%s)",
			catalog.SystemOrdinaryRel, quotedSystemDatabasesSQL(),
		)
		bh.sql2result[q] = newMrsForRestoreStringRows(
			[]string{"reldatabase", "relname", "extra_info"},
			[][]interface{}{
				{"db1", "plain_t", plainExtra},
				{"db2", "evo_t", evolvedExtra},
			},
		)
		err := rejectEvolvedPublicationTables(ctx, bh, 7, 0, pubsub.TableAll, pubsub.TableAll, 0)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
		require.ErrorContains(t, err, "db2.evo_t")
	})

	t.Run("DATABASE db ALL TABLES rejects evolved table in dbId", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		q := fmt.Sprintf("select relname, extra_info from mo_catalog.mo_tables where reldatabase_id = 42 and relkind = '%s'", catalog.SystemOrdinaryRel)
		bh.sql2result[q] = newMrsForRestoreStringRows(
			[]string{"relname", "extra_info"},
			[][]interface{}{{"evo_t", evolvedExtra}},
		)
		err := rejectEvolvedPublicationTables(ctx, bh, 7, 42, "appdb", pubsub.TableAll, 0)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
		require.ErrorContains(t, err, "appdb.evo_t")
	})

	t.Run("explicit table list rejects evolved listed table and allows non-evolved listed table", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		q := "select relname, relkind, extra_info from mo_catalog.mo_tables where reldatabase_id = 42 and relname in ('t1','t2')"
		bh.sql2result[q] = newMrsForRestoreStringRows(
			[]string{"relname", "relkind", "extra_info"},
			[][]interface{}{
				{"t1", catalog.SystemOrdinaryRel, plainExtra},
				{"t2", catalog.SystemOrdinaryRel, evolvedExtra},
			},
		)
		err := rejectEvolvedPublicationTables(ctx, bh, 7, 42, "appdb", "t1,t2", 0)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
		require.ErrorContains(t, err, "appdb.t2")

		// Only non-evolved table listed -> succeeds without scanning the whole DB.
		bh2 := &backgroundExecTest{}
		bh2.init()
		q2 := "select relname, relkind, extra_info from mo_catalog.mo_tables where reldatabase_id = 42 and relname in ('t1')"
		bh2.sql2result[q2] = newMrsForRestoreStringRows(
			[]string{"relname", "relkind", "extra_info"},
			[][]interface{}{{"t1", catalog.SystemOrdinaryRel, plainExtra}},
		)
		require.NoError(t, rejectEvolvedPublicationTables(ctx, bh2, 7, 42, "appdb", "t1", 0))
		require.Len(t, bh2.executedSQLs, 1)
	})

	t.Run("explicit table list containing a view rejects if DB has any evolved table without parsing view SQL", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		memberSQL := "select relname, relkind, extra_info from mo_catalog.mo_tables where reldatabase_id = 42 and relname in ('v_pub')"
		bh.sql2result[memberSQL] = newMrsForRestoreStringRows(
			[]string{"relname", "relkind", "extra_info"},
			[][]interface{}{{"v_pub", catalog.SystemViewRel, ""}},
		)
		dbScanSQL := fmt.Sprintf("select relname, extra_info from mo_catalog.mo_tables where reldatabase_id = 42 and relkind = '%s'", catalog.SystemOrdinaryRel)
		bh.sql2result[dbScanSQL] = newMrsForRestoreStringRows(
			[]string{"relname", "extra_info"},
			[][]interface{}{{"hidden_evo", evolvedExtra}},
		)
		err := rejectEvolvedPublicationTables(ctx, bh, 7, 42, "appdb", "v_pub", 0)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
		require.ErrorContains(t, err, "view appdb.v_pub")
		require.ErrorContains(t, err, "appdb.hidden_evo")

		// When DB has only plain tables, publishing view succeeds.
		bh.sql2result[dbScanSQL] = newMrsForRestoreStringRows(
			[]string{"relname", "extra_info"},
			[][]interface{}{{"plain_t", plainExtra}},
		)
		require.NoError(t, rejectEvolvedPublicationTables(ctx, bh, 7, 42, "appdb", "v_pub", 0))
	})
}

func TestAlterPublicationEvolutionChecksPreserveRevokeAndCommentOnly(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 0)
	evolvedExtra := string(api.MustMarshalTblExtra(&api.SchemaExtra{FeatureFlag: features.SchemaEvolved}))

	runAlter := func(t *testing.T, alterSQL string, existingAccounts string, existingTables string, hasEvolved bool) (error, []string) {
		t.Helper()
		ctrl := gomock.NewController(t)
		ses := newTestSession(t, ctrl)
		defer ses.Close()
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        sysAccountName,
			TenantID:      0,
			User:          "root",
			UserID:        0,
			DefaultRole:   moAdminRoleName,
			DefaultRoleID: 0,
		})
		bh := &backgroundExecTest{}
		bh.init()
		stubs := gostub.New()
		defer stubs.Reset()
		stubs.StubFunc(&NewBackgroundExec, bh)

		bh.sql2result["select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = 'account_name'"] =
			newMrsForRestoreStringRows([]string{"exists"}, [][]interface{}{{1}})
		bh.sql2result["select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_subs' and attname = 'sub_account_name'"] =
			newMrsForRestoreStringRows([]string{"exists"}, [][]interface{}{{1}})
		bh.sql2result[getAccountIdNamesSql] = newMrsForRestoreStringRows(
			[]string{"account_id", "account_name", "status", "version", "suspended_time"},
			[][]interface{}{
				{int32(0), "sys", "open", uint64(1), nil},
				{int32(2), "acc1", "open", uint64(1), nil},
				{int32(3), "acc2", "open", uint64(1), nil},
			},
		)
		pubRow := newMrsForRestoreStringRows(
			[]string{"account_id", "account_name", "pub_name", "database_name", "database_id", "table_list", "account_list", "created_time", "update_time", "owner", "creator", "comment"},
			[][]interface{}{
				{uint64(0), "sys", "pub1", "appdb", uint64(42), existingTables, existingAccounts, "2026-01-01 00:00:00", nil, uint32(0), uint32(0), "old"},
			},
		)
		bh.sql2result["select account_id, account_name, pub_name, database_name, database_id, table_list, account_list, created_time, update_time, owner, creator, comment from mo_catalog.mo_pubs where account_id = 0 and pub_name = 'pub1'"] = pubRow
		bh.sql2result["select account_id,dat_type from mo_catalog.mo_database where dat_id = 42 and datname = 'appdb';"] = newMrsForRestoreStringRows(
			[]string{"account_id", "dat_type"}, [][]interface{}{{uint64(0), ""}},
		)
		bh.sql2result["select dat_id,dat_type from mo_catalog.mo_database where datname = 'appdb' and account_id = 0;"] = newMrsForRestoreStringRows(
			[]string{"dat_id", "dat_type"}, [][]interface{}{{uint64(42), ""}},
		)
		bh.sql2result["show tables from `appdb`"] = newMrsForRestoreStringRows(
			[]string{"Tables_in_appdb"}, [][]interface{}{{"t1"}},
		)
		bh.sql2result["select relname, relkind, coalesce(viewdef, ''), rel_id, rel_version from mo_catalog.mo_tables where reldatabase = 'appdb' and account_id = 0"] = newMrsForPublicationRelations([][]interface{}{
			{"t1", catalog.SystemOrdinaryRel, ""},
		})
		bh.sql2result[getSubsSql+" and pub_account_name = 'sys' and pub_name = 'pub1'"] = newMrsForPublicationColumns(nil, nil)
		mockPublicationTargetRows(bh, 2)
		mockPublicationTargetRows(bh, 2, 3)

		if hasEvolved {
			dbScanSQL := fmt.Sprintf("select relname, extra_info from mo_catalog.mo_tables where reldatabase_id = 42 and relkind = '%s'", catalog.SystemOrdinaryRel)
			bh.sql2result[dbScanSQL] = newMrsForRestoreStringRows(
				[]string{"relname", "extra_info"}, [][]interface{}{{"t1", evolvedExtra}},
			)
			memberSQL := "select relname, relkind, extra_info from mo_catalog.mo_tables where reldatabase_id = 42 and relname in ('t1')"
			bh.sql2result[memberSQL] = newMrsForRestoreStringRows(
				[]string{"relname", "relkind", "extra_info"}, [][]interface{}{{"t1", catalog.SystemOrdinaryRel, evolvedExtra}},
			)
		}

		stubs.Stub(&lockQueryPublicationSourceRow, func(context.Context, BackgroundExec, uint32, string, string) error { return nil })
		stubs.Stub(&lockPublicationDatabase, func(context.Context, BackgroundExec, string, uint64) (string, error) {
			return "", nil
		})
		stubs.Stub(&lockPublicationSchemaEvolution, func(context.Context, BackgroundExec) error {
			bh.executedSQLs = append(bh.executedSQLs, "LOCK_ADMISSION_A_S")
			return nil
		})
		stubs.Stub(&invalidatePublicationViewMetadata, func(context.Context, BackgroundExec, string, *pubsub.PubInfo) error {
			return nil
		})

		stmts, err := mysql.Parse(ctx, alterSQL, 1)
		require.NoError(t, err)
		require.Len(t, stmts, 1)
		ap := stmts[0].(*tree.AlterPublication)
		defer ap.Free()
		err = doAlterPublication(ctx, ses, ap)
		return err, bh.executedSQLs
	}

	t.Run("account expansion rejects evolved table strictly after A-S", func(t *testing.T) {
		err, sqls := runAlter(t, "ALTER PUBLICATION pub1 ACCOUNT ADD acc2", "acc1", "*", true)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
		lockIdx := -1
		checkIdx := -1
		for i, s := range sqls {
			if s == "LOCK_ADMISSION_A_S" {
				lockIdx = i
			}
			if strings.Contains(s, "extra_info from mo_catalog.mo_tables") {
				checkIdx = i
			}
			require.NotContains(t, s, "update mo_catalog.mo_pubs")
		}
		require.Greater(t, lockIdx, -1)
		require.Greater(t, checkIdx, lockIdx, "evolution check must run strictly after A-S")
	})

	t.Run("ACCOUNT ALL rejects evolved table", func(t *testing.T) {
		err, _ := runAlter(t, "ALTER PUBLICATION pub1 ACCOUNT ALL", "acc1,acc2", "*", true)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
	})

	t.Run("source-changing ALTER TABLE rejects evolved table", func(t *testing.T) {
		err, _ := runAlter(t, "ALTER PUBLICATION pub1 TABLE t1", "acc1", "*", true)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
	})

	t.Run("account reduction (revocation) succeeds even when DB has evolved table", func(t *testing.T) {
		err, sqls := runAlter(t, "ALTER PUBLICATION pub1 ACCOUNT DROP acc2", "acc1,acc2", "t1", true)
		require.NoError(t, err)
		require.Contains(t, strings.Join(sqls, "\n"), "update mo_catalog.mo_pubs")
	})

	t.Run("comment-only ALTER succeeds even when DB has evolved table", func(t *testing.T) {
		err, sqls := runAlter(t, "ALTER PUBLICATION pub1 COMMENT 'updated'", "acc1", "*", true)
		require.NoError(t, err)
		require.Contains(t, strings.Join(sqls, "\n"), "update mo_catalog.mo_pubs")
	})
}

func TestVerifyQueryPublicationRejectsSchemaEvolvedSource(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 4)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	// Build a minimal query publication definition against one table "t".
	tableDef := &plan.TableDef{
		TblId:       101,
		LogicalId:   101,
		DbId:        10,
		DbName:      "sales",
		Name:        "t",
		TableType:   catalog.SystemOrdinaryRel,
		FeatureFlag: features.SchemaEvolved,
		Cols: []*plan.ColDef{{
			ColId:  0,
			Seqnum: 0,
			Name:   "id",
			Typ:    plan.Type{Id: int32(plan2.MakePlan2Int32ConstExprWithType(0).Typ.Id)},
		}},
	}
	meta := &plan.SubscriptionMeta{
		Name:            "qp",
		DbName:          "sales",
		AccountId:       4,
		QueryDatabaseId: 10,
	}

	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)

	eng.EXPECT().Database(gomock.Any(), "sales", gomock.Any()).Return(db, nil).AnyTimes()
	db.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
	db.EXPECT().GetDatabaseId(gomock.Any()).Return("10").AnyTimes()
	db.EXPECT().Relation(gomock.Any(), "t", gomock.Any()).Return(rel, nil).AnyTimes()
	rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(101)).AnyTimes()
	rel.EXPECT().GetTableDef(gomock.Any()).Return(tableDef).AnyTimes()

	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.txnHandler = InitTxnHandler(ses.GetService(), eng, ctx, txnOp)

	stmts, err := mysql.Parse(ctx, "select id from t", 1)
	require.NoError(t, err)
	selectStmt := stmts[0].(*tree.Select)
	defer selectStmt.Free()

	binding := InitTxnCompilerContext("sales")
	binding.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: ses})
	def, err := plan2.BuildQueryPublicationDefinition(binding, plan2.DeepCopySelect(selectStmt), meta, 1, "", 4)
	require.NoError(t, err)

	err = verifyQueryPublicationForCreate(ctx, ses, selectStmt, meta, def)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "create: %v", err)

	err = verifyQueryPublicationForReplay(ctx, ses, meta, def)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "replay: %v", err)

	pub := &pubsub.PubInfo{PubName: "qp", DbName: "sales", DbId: 10, PubAccountId: 4, ScopeKind: pubsub.PublicationScopeQuery}
	err = verifyQueryPublicationForAlter(ctx, ses, pub, meta, def, map[string]uint64{"t": 101}, true)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "alter: %v", err)

	// Clearing SchemaEvolved allows all three paths.
	tableDef.FeatureFlag = 0
	require.NoError(t, verifyQueryPublicationForCreate(ctx, ses, selectStmt, meta, def))
	require.NoError(t, verifyQueryPublicationForReplay(ctx, ses, meta, def))
	require.NoError(t, verifyQueryPublicationForAlter(ctx, ses, pub, meta, def, map[string]uint64{"t": 101}, true))
}

func TestExplicitPublicationMemberLockOrder(t *testing.T) {
	for _, account := range []uint32{0, 7} {
		t.Run(fmt.Sprint(account), func(t *testing.T) {
			ctx := defines.AttachAccountId(context.Background(), account)
			sources, err := publicationMemberSources(ctx, "db", "z,V,v,A")
			require.NoError(t, err)
			var names []string
			stub := gostub.Stub(&lockQueryPublicationSourceRow, func(ctx context.Context, _ BackgroundExec, id uint32, db, table string) error {
				actual, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, account, actual)
				require.Equal(t, account, id)
				require.Equal(t, "db", db)
				names = append(names, table)
				return nil
			})
			defer stub.Reset()
			require.NoError(t, lockPublicationMemberSources(ctx, nil, sources))
			require.Equal(t, []string{"A", "V", "a", "v", "z"}, names)
		})
	}
}

func TestExclusivePublicationDatabaseEvolutionDoesNotScan(t *testing.T) {
	ctx, batch := compile.WithSchemaEvolutionDeferredBatch(defines.AttachAccountId(context.Background(), 7))
	ctx = withSchemaEvolutionExclusiveAdmission(ctx)
	batch.RecordCreatedDatabase(42)
	batch.RecordCreatedDatabase(43)
	batch.AddTable(compile.SchemaEvolutionTarget{AccountID: 7, DatabaseID: 42, Database: "evolved", Table: "t"})
	bh := &backgroundExecTest{}
	bh.init()
	bh.beforeExec = func(sql string) { require.NotContains(t, sql, "select relname, extra_info from mo_catalog.mo_tables") }
	require.ErrorContains(t, rejectEvolvedPublicationTables(ctx, bh, 7, 42, "evolved", "*", 0), "schema-evolved table evolved.t")
	require.NoError(t, rejectEvolvedPublicationTables(ctx, bh, 7, 43, "ordinary", "*", 0))
	require.Error(t, rejectEvolvedPublicationTables(ctx, bh, 7, 44, "unknown", "*", 0))
	require.ErrorContains(t, rejectEvolvedPublicationTables(ctx, bh, 7, 0, "*", "*", 0), "schema-evolved table evolved.t")
	require.NoError(t, rejectEvolvedPublicationTables(ctx, bh, 7, 43, "ordinary", "v", 2))
	require.ErrorContains(t, rejectEvolvedPublicationTables(ctx, bh, 7, 42, "evolved", "T", 2), "schema-evolved table evolved.t")
	require.ErrorContains(t, rejectEvolvedPublicationTables(ctx, bh, 7, 44, "live", "v\xff", 2), "non-UTF8 publication member")
	require.Empty(t, bh.executedSQLs)

	// A restored view must be checked by name even when the evolved table is not listed.
	q := fmt.Sprintf("select relname from mo_catalog.mo_tables where reldatabase_id = 42 and relkind = '%s' and lower(relname) in ('v')", catalog.SystemViewRel)
	bh.sql2result[q] = newMrsForRestoreStringRows([]string{"relname"}, [][]interface{}{{"v"}})
	require.ErrorContains(t, rejectEvolvedPublicationTables(ctx, bh, 7, 42, "evolved", "V", 2), "cannot cover view evolved.v")
	require.Equal(t, []string{q}, bh.executedSQLs)
}

// A legacy catalog is confirmed by two successful probes with no rows.
// An unspecified result in backgroundExecTest is a malformed result set.
func newLegacyAdmissionExec() *backgroundExecTest {
	bh := &backgroundExecTest{}
	bh.init()
	for _, name := range []string{"scope_kind", "query_definition"} {
		sql := fmt.Sprintf("select 1 from mo_catalog.mo_columns where account_id = %d and att_database = '%s' and att_relname = '%s' and attname = '%s'", catalog.System_Account, catalog.MO_CATALOG, catalog.MO_PUBS, name)
		bh.sql2result[sql] = newMrsForRestoreStringRows([]string{"1"}, nil)
	}
	return bh
}

func TestFlushSchemaEvolutionDeferredBatch(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 7)

	t.Run("empty batch skips A and view-only batch uses A-S", func(t *testing.T) {
		bh := newLegacyAdmissionExec()
		lockCalls := 0
		stubs := gostub.New()
		defer stubs.Reset()
		stubs.Stub(&lockPublicationSchemaEvolution, func(lockCtx context.Context, _ BackgroundExec) error {
			require.False(t, useExclusiveSchemaEvolutionAdmission(lockCtx))
			lockCalls++
			return nil
		})

		_, batch := compile.WithSchemaEvolutionDeferredBatch(ctx)
		require.NoError(t, flushSchemaEvolutionDeferredBatch(ctx, bh, batch, 0))
		require.Zero(t, lockCalls)

		batch.AddView(compile.SchemaEvolutionDeferredView{AccountID: 7, DatabaseID: 42, Database: "appdb", View: "v1"})
		require.NoError(t, flushSchemaEvolutionDeferredBatch(ctx, bh, batch, 0))
		require.Equal(t, 1, lockCalls, "view-only restore/clone uses A-S")
	})

	t.Run("evolved table covered by CDC task acquires exclusive A and rejects", func(t *testing.T) {
		bh := newLegacyAdmissionExec()
		ptsJSON, err := cdc.JsonEncode(&cdc.PatternTuples{
			Pts: []*cdc.PatternTuple{{Source: cdc.PatternTable{Database: "appdb", Table: "*"}}},
		})
		require.NoError(t, err)
		bh.sql2result["select task_name, tables, coalesce(filters, '') from mo_catalog.mo_cdc_task where account_id = 7"] = newMrsForRestoreStringRows(
			[]string{"task_name", "tables", "filters"},
			[][]interface{}{{"cdc_task", ptsJSON, ""}},
		)

		var sawExclusive bool
		stubs := gostub.New()
		defer stubs.Reset()
		stubs.Stub(&lockPublicationSchemaEvolution, func(lockCtx context.Context, _ BackgroundExec) error {
			sawExclusive = useExclusiveSchemaEvolutionAdmission(lockCtx)
			return nil
		})

		_, batch := compile.WithSchemaEvolutionDeferredBatch(ctx)
		batch.AddTable(compile.SchemaEvolutionTarget{AccountID: 7, DatabaseID: 42, Database: "appdb", Table: "orders"})
		err = flushSchemaEvolutionDeferredBatch(ctx, bh, batch, 0)
		require.True(t, sawExclusive, "deferred batch flush must acquire A-X")
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
		require.ErrorContains(t, err, "cdc_task")
	})
}

func TestExclusiveAccountPublicationReplay(t *testing.T) {
	ctx, batch := compile.WithSchemaEvolutionDeferredBatch(defines.AttachAccountId(context.Background(), 7))
	ctx = withSchemaEvolutionExclusiveAdmission(ctx)
	batch.RecordCreatedDatabase(42)
	bh := &backgroundExecTest{}
	bh.init()
	q := fmt.Sprintf("select dat_id from mo_catalog.mo_database where account_id = 7 and datname not in (%s) and coalesce(dat_type, '') <> '%s'", quotedSystemDatabasesSQL(), catalog.SystemDBTypeSubscription)
	bh.sql2result[q] = newMrsForRestoreStringRows([]string{"dat_id"}, [][]interface{}{{42}, {43}})

	// An existing database cannot be proven safe without scanning its tables.
	check := func() error {
		return rejectEvolvedPublicationTables(ctx, bh, 7, 0, pubsub.TableAll, pubsub.TableAll, 0)
	}
	require.True(t, moerr.IsMoErrCode(check(), moerr.ErrTxnNeedRetryWithDefChanged))
	batch.RecordCreatedDatabase(43)
	require.NoError(t, check())
	require.Equal(t, []string{q, q}, bh.executedSQLs)
	require.Equal(t, []uint32{catalog.System_Account, catalog.System_Account}, bh.executionAccountIDs)
}

func TestSchemaEvolutionCatalogReader(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 7)
	bh := &backgroundExecTest{}
	bh.init()
	reader := bgSchemaEvolutionCatalogReader{bh: bh}

	bh.sql2result["pubs"] = newMrsForRestoreStringRows(
		[]string{"pub_name", "database_name", "table_list", "scope_kind", "query_definition"},
		[][]interface{}{{"legacy", "db", "v", nil, nil}, {"query", "db", "", pubsub.PublicationScopeQuery, "definition"}},
	)
	pubs, err := reader.QueryMoPubs(ctx, "pubs")
	require.NoError(t, err)
	require.Equal(t, []compile.SchemaEvolutionPubRow{
		{PubName: "legacy", DatabaseName: "db", TableList: "v"},
		{PubName: "query", DatabaseName: "db", ScopeKind: pubsub.PublicationScopeQuery, QueryDefinition: "definition"},
	}, pubs)

	bh.sql2result["views"] = newMrsForRestoreStringRows([]string{"relname"}, [][]interface{}{{"v"}, {"v2"}})
	views, err := reader.QueryMoTablesViews(ctx, "views")
	require.NoError(t, err)
	require.Equal(t, []string{"v", "v2"}, views)

	extra := api.MustMarshalTblExtra(&api.SchemaExtra{FeatureFlag: features.SchemaEvolved})
	bh.sql2result["tables"] = newMrsForRestoreStringRows(
		[]string{"relname", "extra_info"}, [][]interface{}{{"plain", nil}, {"evolved", string(extra)}},
	)
	tables, err := reader.QueryMoTablesOrdinary(ctx, "tables")
	require.NoError(t, err)
	require.Equal(t, []compile.SchemaEvolutionTableRow{
		{TableName: "plain"}, {TableName: "evolved", ExtraInfo: extra},
	}, tables)
	require.Equal(t, []uint32{catalog.System_Account, catalog.System_Account, catalog.System_Account}, bh.executionAccountIDs)

	bh.sql2result["pubs"] = newMrsForRestoreStringRows(
		[]string{"pub_name", "database_name", "table_list", "scope_kind", "query_definition"},
		[][]interface{}{{"legacy", "db", "v", nil, nil}, {"bad", "db", "", "invalid", nil}},
	)
	pubs, err = reader.QueryMoPubs(ctx, "pubs")
	require.Error(t, err)
	require.Nil(t, pubs, "never return partial publication coverage on a malformed scope")
}

type schemaEvolutionBatchExec struct {
	*backgroundExecTest
	op TxnOperator
}

func (b schemaEvolutionBatchExec) getTxn() TxnOperator { return b.op }

func TestDeferredCatalogAdmission(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 7)
	stubs := gostub.Stub(&lockPublicationSchemaEvolution, func(ctx context.Context, _ BackgroundExec) error {
		require.True(t, useExclusiveSchemaEvolutionAdmission(ctx))
		return nil
	})
	defer stubs.Reset()
	op := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
	op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 1}).AnyTimes()
	_, batch := compile.WithSchemaEvolutionDeferredBatch(ctx)
	for _, table := range []string{"first", "second"} {
		batch.AddTable(compile.SchemaEvolutionTarget{AccountID: 7, DatabaseID: 42, Database: "app", Table: table})
	}
	bh := schemaEvolutionBatchExec{backgroundExecTest: newLegacyAdmissionExec(), op: op}
	const metadata = "select 1 from mo_catalog.mo_columns"
	injected := moerr.NewInternalErrorNoCtx("cannot read publication catalog")
	bh.sqlPrefixErr[metadata] = injected
	require.ErrorIs(t, flushSchemaEvolutionDeferredBatch(ctx, bh, batch, 0), injected)
	require.Len(t, bh.executedSQLs, 1, "metadata failure must stop before publication or task SQL")
	delete(bh.sqlPrefixErr, metadata)
	bh.executedSQLs = nil
	require.NoError(t, flushSchemaEvolutionDeferredBatch(ctx, bh, batch, 0))
	require.Len(t, bh.executedSQLs, 4, "two column probes, one publication query and one CDC query")
	require.Contains(t, bh.executedSQLs[2], "0, '' from mo_catalog.mo_pubs")
	require.Contains(t, bh.executedSQLs[3], "mo_catalog.mo_cdc_task")
	// Reuse the same deferred targets after replay. A new barrier must observe
	// a changed catalog and a new publication, not the preceding empty result.
	scope, definition := bh.executedSQLs[0], bh.executedSQLs[1]
	present := newMrsForRestoreStringRows([]string{"1"}, [][]interface{}{{1}})
	bh.sql2result[definition] = present
	require.ErrorContains(t, flushSchemaEvolutionDeferredBatch(ctx, bh, batch, 0), "requires scope_kind")
	bh.sql2result[scope] = present
	full := strings.Replace(bh.executedSQLs[2], "0, '' from", "scope_kind, coalesce(query_definition, '') from", 1)
	bh.sql2result[full] = newMrsForRestoreStringRows(
		[]string{"pub_name", "database_name", "table_list", "scope_kind", "query_definition"},
		[][]interface{}{{"added", "app", "second", 0, ""}})
	// The first target is not explicitly listed. Resolve the point lookup
	// for "second" as an ordinary table before considering the next target.
	views := compile.BuildListedViewsPointQuerySQL(42, []string{"second"}, 0)
	bh.sql2result[views] = newMrsForRestoreStringRows([]string{"relname"}, nil)
	bh.executedSQLs = nil
	require.ErrorContains(t, flushSchemaEvolutionDeferredBatch(ctx, bh, batch, 0), "publication 'added' lists table app.second")
	require.Len(t, bh.executedSQLs, 5)
	require.Equal(t, []string{scope, definition, full, views}, bh.executedSQLs[:4])
	require.Contains(t, bh.executedSQLs[4], "mo_catalog.mo_cdc_task")
}

func TestDeferredCatalogAdmissionBorrowsLockedTransaction(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 7)
	ctrl := gomock.NewController(t)
	op := mock_frontend.NewMockTxnOperator(ctrl)
	op.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
	op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 42}).Times(1)

	// Use distinct readers to distinguish a child in the locked transaction
	// from a new statement on the restore executor. Neither may finish op.
	shared := mock_frontend.NewMockEngine(ctrl)
	service := t.Name()
	InitServerLevelVars(service)
	t.Cleanup(func() { serverVarsMap.Delete(service) })
	setPu(service, &config.ParameterUnit{StorageEngine: shared})
	owner := &backExec{backSes: &backSession{}}
	owner.backSes.service = service
	owner.backSes.txnHandler = InitTxnHandler(service, mock_frontend.NewMockEngine(ctrl), ctx, op)
	defer owner.backSes.txnHandler.Close()

	_, batch := compile.WithSchemaEvolutionDeferredBatch(ctx)
	for _, table := range []string{"one", "two"} {
		batch.AddTable(compile.SchemaEvolutionTarget{AccountID: 7, DatabaseID: 42, Database: "db", Table: table})
	}
	blocked := moerr.NewInternalErrorNoCtx("barrier unavailable")
	var lockErr error = blocked
	stubs := gostub.Stub(&lockPublicationSchemaEvolution, func(ctx context.Context, bh BackgroundExec) error {
		require.Same(t, owner, bh)
		require.True(t, useExclusiveSchemaEvolutionAdmission(ctx))
		return lockErr
	})
	defer stubs.Reset()
	require.ErrorIs(t, flushSchemaEvolutionDeferredBatch(ctx, owner, batch, 0), blocked)
	lockErr = nil
	failed := moerr.NewInternalErrorNoCtx("catalog unavailable")
	shared.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, op).Return(nil, failed)
	require.ErrorIs(t, flushSchemaEvolutionDeferredBatch(ctx, owner, batch, 0), failed)
	require.Same(t, op, owner.getTxn())
	require.False(t, owner.backSes.IsDerivedStmt())
}

func TestPublicationAdmissionMetadataFailure(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 7)
	ctrl := gomock.NewController(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	current := mock_frontend.NewMockTxnOperator(ctrl)
	historical := mock_frontend.NewMockTxnOperator(ctrl)
	bh := &backExec{backSes: &backSession{}}
	bh.backSes.txnHandler = &TxnHandler{storage: eng, txnOp: current}
	failed := moerr.NewInternalErrorNoCtx("catalog unavailable")
	eng.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, current).Return(nil, failed).Times(2)
	reader := bgSchemaEvolutionCatalogReader{bh: bh}
	_, err := reader.QueryMoPubsColumns(ctx)

	// Existing projection consumers keep their sentinel on failure. A
	// subsequent historical lookup must still read the requested snapshot.
	scope, def := publicationCatalogColumns(ctx, bh, 0)
	require.ErrorIs(t, err, failed)
	require.Equal(t, "255", scope)
	require.Equal(t, "null", def)
	current.EXPECT().Txn().Return(txn.TxnMeta{SnapshotTS: timestamp.Timestamp{PhysicalTime: 9}})
	current.EXPECT().CloneSnapshotOp(timestamp.Timestamp{PhysicalTime: 6}).Return(historical)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	eng.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, historical).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), catalog.MO_PUBS, nil).Return(rel, nil)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{Cols: []*plan.ColDef{{Name: "pub_name"}, {Name: "scope_kind"}}})
	scope, def = publicationCatalogColumns(ctx, bh, 6)
	require.Equal(t, "scope_kind", scope)
	require.Equal(t, "null", def)
}
