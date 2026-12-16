// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

func TestQueryPublicationAuthorizationRetainsLogicalRead(t *testing.T) {
	refs := []*plan.QueryPublicationReference{{
		SubscriptionName: "local_sub", SubscriptionId: 101, PublicationName: "public_result",
		PublisherId: 42, DefinitionId: "exact-authoring-identity",
		ViewPath: []*plan.ViewStep{{DatabaseName: "local", ViewName: "consumer", Snapshot: &plan.Snapshot{Tenant: &plan.SnapshotTenant{TenantID: 4}}}},
	}}
	source := &plan.Node{NodeType: plan.Node_TABLE_SCAN, QueryPublicationRef: 1, ObjRef: &plan.ObjectRef{
		SchemaName: "private", ObjName: "source", PubInfo: &plan.PubInfo{TenantId: 42},
	}}
	outer := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{SchemaName: "local", ObjName: "another"}}
	for _, nodes := range [][]*plan.Node{{source, outer}, {outer}, nil} {
		query := &plan.Query{QueryPublicationReferences: refs, Nodes: nodes}
		p := &plan.Plan{Plan: &plan.Plan_Query{Query: plan2.DeepCopyQuery(query)}}
		tips, err := extractPrivilegeTipsFromPlan(p)
		require.NoError(t, err)
		require.True(t, tips[0].queryPublication)
		require.Equal(t, "local_sub", tips[0].databaseName)
		require.Equal(t, "public_result", tips[0].tableName)
		require.Equal(t, refs[0].ViewPath, tips[0].viewPath)
		require.NotSame(t, refs[0].ViewPath[0], tips[0].viewPath[0])
		if len(nodes) != 0 {
			require.Len(t, tips, 2)
			require.Equal(t, "another", tips[1].tableName)
		} else {
			require.Len(t, tips, 1)
		}
		for _, layer := range []planReuseLayer{ordinaryPlanGeneration, preparedLogicalPlan, preparedPhysicalCompile} {
			require.False(t, planReuse(false, p, layer).reusable)
		}
	}

	bad := plan2.DeepCopyNode(source)
	bad.ObjRef.PubInfo.TenantId = 99
	p := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{QueryPublicationReferences: refs, Nodes: []*plan.Node{bad}}}}
	_, err := extractPrivilegeTipsFromPlan(p)
	require.ErrorContains(t, err, "invalid query publication scan")
}

func TestQueryPublicationCatalogScopeDecoding(t *testing.T) {
	ctx := context.Background()
	definition := pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "fddc9123-3f05-4c09-a397-39dfa4413731", SQL: "select a from t",
		Sources: []pubsub.QueryPublicationSource{{Name: "t", LogicalID: 1}},
		Columns: []pubsub.QueryPublicationColumn{{Name: "a"}},
	}
	encoded, err := json.Marshal(definition)
	require.NoError(t, err)
	definition.Unavailable = true
	encodedUnavailable, err := json.Marshal(definition)
	require.NoError(t, err)
	cases := []struct {
		name                        string
		scope                       uint8
		all, definition             any
		tables                      string
		invalid, query, unavailable bool
	}{
		{name: "legacy all", tables: "*", all: true},
		{name: "legacy empty", all: false},
		{name: "query", scope: 1, all: false, definition: string(encoded), query: true},
		{name: "unavailable query", scope: 1, all: false, definition: string(encodedUnavailable), query: true, unavailable: true},
		{name: "query missing", scope: 1, all: false, invalid: true, query: true},
		{name: "query malformed", scope: 1, all: false, definition: "{", invalid: true, query: true},
		{name: "query all conflict", scope: 1, all: true, definition: string(encoded), invalid: true, query: true},
		{name: "query table conflict", scope: 1, tables: "same_name", all: false, definition: string(encoded), invalid: true, query: true},
		{name: "legacy definition conflict", tables: "*", all: true, definition: string(encoded), invalid: true},
		{name: "unknown", scope: 42, tables: "*", all: true, invalid: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row := []any{int32(3), "publisher", "publication", "sales", uint64(5), tc.tables, "subscriber", "now",
				nil, uint32(0), uint32(1), "", tc.all, tc.scope, tc.definition}
			result := &MysqlResultSet{Columns: make([]Column, len(row)), Data: [][]any{row}}
			rows, err := extractPubInfosFromExecResult(ctx, []ExecResult{result})
			require.NoError(t, err)
			require.Len(t, rows, 1)
			got := rows[0]
			require.Equal(t, tc.invalid, got.InvalidScope)
			require.Equal(t, tc.query, got.IsQuery())
			require.Equal(t, tc.unavailable, got.QueryUnavailable)
			if tc.unavailable {
				require.Empty(t, got.DisplayTables())
				require.Contains(t, got.GetCreateSql(), "QUERY (select a from t)")
			}
			if tc.invalid || tc.query {
				require.Empty(t, got.TablesStr)
			} else {
				require.Equal(t, tc.tables, got.TablesStr)
			}
		})
	}
}

func TestQueryPublicationMetadataPlanNeverReused(t *testing.T) {
	for _, metadata := range []*plan.Plan{
		{Plan: &plan.Plan_Query{Query: &plan.Query{HasQueryPublicationMetadata: true}}},
		{Plan: &plan.Plan_Ddl{Ddl: &plan.DataDefinition{Query: &plan.Query{HasQueryPublicationMetadata: true}}}},
	} {
		for _, layer := range []planReuseLayer{ordinaryPlanGeneration, preparedLogicalPlan, preparedPhysicalCompile} {
			require.Equal(t, planReuseDecision{valid: true}, planReuse(false, plan2.DeepCopyPlan(metadata), layer))
		}
	}
	for _, malformed := range []*plan.Plan{
		{Plan: (*plan.Plan_Query)(nil)},
		{Plan: (*plan.Plan_Ddl)(nil)},
	} {
		for _, layer := range []planReuseLayer{ordinaryPlanGeneration, preparedLogicalPlan, preparedPhysicalCompile} {
			require.Equal(t, planReuseDecision{}, planReuse(false, malformed, layer))
		}
	}
}

func TestQueryPublicationAccountAlterRequiresUnchangedCatalogInput(t *testing.T) {
	original := pubsub.PubInfo{
		PubAccountId: 4, PubName: "export", DbId: 7, DbName: "db", ScopeKind: pubsub.PublicationScopeQuery,
		QueryDefinition: "initial-definition", SubAccountsStr: "a,b", Comment: "c",
	}
	unchanged := original
	require.True(t, samePublicationForAlter(&original, &unchanged))
	for _, update := range []func(*pubsub.PubInfo){
		func(p *pubsub.PubInfo) { p.SubAccountsStr = "b" },
		func(p *pubsub.PubInfo) { p.QueryDefinition = "replacement" },
		func(p *pubsub.PubInfo) { p.ScopeKind = pubsub.PublicationScopeTables },
		func(p *pubsub.PubInfo) { p.Comment = "changed" },
	} {
		current := original
		update(&current)
		require.False(t, samePublicationForAlter(&original, &current))
	}
}

func TestQueryPublicationAlterLocksAndDetectsCommittedRevocation(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 4)
	encoded, err := json.Marshal(pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "0cb30205-6369-40e9-a847-45ac784c0d5b", SQL: "select a from t",
		Sources: []pubsub.QueryPublicationSource{{Name: "t", LogicalID: 1}},
		Columns: []pubsub.QueryPublicationColumn{{Name: "a"}},
	})
	require.NoError(t, err)
	definition := string(encoded)
	observed := &pubsub.PubInfo{
		PubAccountId: 4, PubName: "export", DbName: "sales", DbId: 10, ScopeKind: pubsub.PublicationScopeQuery,
		QueryDefinition: definition, SubAccountsStr: "a,b", ScopePersisted: true, CreateTime: "now", Creator: 1,
	}
	scenarios := []struct {
		name, accounts string
		retry, found   bool
		oldMode        bool
	}{
		{name: "unchanged", accounts: "a,b", found: true},
		{name: "revoked a", accounts: "b", retry: true, found: true},
		{name: "dropped", retry: true},
		{name: "ordinary replaced with query", accounts: "a,b", retry: true, found: true, oldMode: true},
	}
	for _, tc := range scenarios {
		t.Run(tc.name, func(t *testing.T) {
			row := []any{int32(4), "publisher", "export", "sales", uint64(10), "", tc.accounts, "now",
				nil, uint32(0), uint32(1), "", false, uint8(1), definition}
			rs := &MysqlResultSet{Columns: make([]Column, len(row))}
			if tc.found {
				rs.Data = [][]any{row}
			}
			bh := &backgroundExecTest{resultSets: []any{rs}}

			from := *observed
			if tc.oldMode {
				from.QueryDefinition, from.TablesStr, from.ScopeKind = "", "private_table", pubsub.PublicationScopeTables
			}
			err := lockPublicationForAlter(ctx, bh, &from)
			if tc.retry {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry))
			} else {
				require.NoError(t, err)
			}
			require.Len(t, bh.executedSQLs, 1)
			require.Contains(t, bh.executedSQLs[0], "account_id = 4")
			require.Contains(t, bh.executedSQLs[0], "'export' for update")
		})
	}
}

func TestQueryPublicationHistoricalSourceAvailability(t *testing.T) {
	table := &plan.TableDef{
		TableType: catalog.SystemOrdinaryRel, TblId: 1, LogicalId: 1,
		Cols: []*plan.ColDef{{Name: "label", Seqnum: 2}},
	}
	definition := &pubsub.QueryPublicationDefinition{Sources: []pubsub.QueryPublicationSource{{
		Name: "source", LogicalID: 1,
		Columns: []pubsub.QueryPublicationColumn{{Name: "label", Sequence: 2}},
	}}}
	resolve := func(string) (*plan.TableDef, error) { return table, nil }
	available, err := queryPublicationHistoricalSourcesMatch(definition, resolve)
	require.NoError(t, err)
	require.True(t, available)

	table.Cols[0].Seqnum++
	available, err = queryPublicationHistoricalSourcesMatch(definition, resolve)
	require.NoError(t, err)
	require.False(t, available)
	table.Cols[0].Seqnum--
	table.LogicalId++
	available, err = queryPublicationHistoricalSourcesMatch(definition, resolve)
	require.NoError(t, err)
	require.False(t, available)

	missing := func(string) (*plan.TableDef, error) {
		return nil, moerr.NewNoSuchTable(t.Context(), "sales", "source")
	}
	available, err = queryPublicationHistoricalSourcesMatch(definition, missing)
	require.NoError(t, err)
	require.False(t, available)

	definition.Sources = append(definition.Sources, pubsub.QueryPublicationSource{Name: "other", LogicalID: 3})
	catalogErr := moerr.NewInternalError(t.Context(), "failed to access historical catalog")
	available, err = queryPublicationHistoricalSourcesMatch(definition, func(name string) (*plan.TableDef, error) {
		if name == "source" {
			return missing(name)
		}
		return nil, catalogErr
	})
	require.ErrorIs(t, err, catalogErr)
	require.False(t, available)
}

func TestEmptyTablePublicationReadsHistoricalPublisherIdentity(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newSes(nil, ctrl)
	ses.tenant = &TenantInfo{Tenant: "reader", TenantID: 7}
	ctx := defines.AttachAccountId(t.Context(), 7)
	data, authority := &backgroundExecTest{}, &backgroundExecTest{}
	authority.init()
	authority.sql2result[fmt.Sprintf(getAccountIdAndStatusFormat, "sys")] = newMrsForPublicationColumns(
		[]string{"account_id", "status"}, [][]interface{}{{int64(0), "open"}})
	authority.sql2result[fmt.Sprintf(getDbAccountIdAndTypByIdFormat, uint64(21), "shared_db")] = newMrsForPublicationColumns(
		[]string{"account_id", "dat_type"}, [][]interface{}{{uint64(7), ""}})
	current := &pubsub.PubInfo{
		PubName: "export", DbId: 21, DbName: "shared_db", SubAccountsStr: "reader",
	}
	historical := &pubsub.PubInfo{}
	sub := &pubsub.SubInfo{SubAccountId: 7, SubName: "alias", PubName: "export", PubAccountName: "sys", PubAccountId: 0}

	original := getPubInfo
	t.Cleanup(func() { getPubInfo = original })
	var historicalReads int
	getPubInfo = func(ctx context.Context, bh BackgroundExec, name string) (*pubsub.PubInfo, error) {
		require.Equal(t, sub.PubName, name)
		account, err := defines.GetAccountId(ctx)
		require.NoError(t, err)
		require.Equal(t, uint32(catalog.System_Account), account)
		if bh == authority {
			return current, nil
		}
		require.Same(t, data, bh)
		historicalReads++
		return historical, nil
	}

	meta, err := queryPublicationSubscriptionAtStatement(ctx, ses, sub, data, authority)
	require.NoError(t, err)
	require.Equal(t, int32(7), meta.AccountId, "retain the physical owner for later table reads")
	require.Empty(t, meta.Tables)
	require.Equal(t, []uint32{0, 0}, authority.executionAccountIDs)

	historical.ScopeKind = pubsub.PublicationScopeQuery
	meta, err = queryPublicationSubscriptionAtStatement(ctx, ses, sub, data, authority)
	require.ErrorContains(t, err, "query publication result export is unavailable")
	require.Nil(t, meta)
	require.Equal(t, 2, historicalReads)
}

func TestQueryPublicationStatementUsesBoundSubscriber(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
	ses := newSes(nil, gomock.NewController(t))
	ses.tenant = &TenantInfo{Tenant: sysAccountName, DefaultRole: moAdminRoleName, DefaultRoleID: moAdminRoleID}
	data, authority := &backgroundExecTest{}, &backgroundExecTest{}
	data.init()
	authority.init()
	authority.sql2result["select account_name from mo_catalog.mo_account where account_id = 7"] =
		newMrsForPublicationColumns([]string{"account_name"}, [][]interface{}{{"reader"}})
	authority.sql2result[fmt.Sprintf(getAccountIdAndStatusFormat, "sys")] =
		newMrsForPublicationColumns([]string{"account_id", "status"}, [][]interface{}{{int64(0), "open"}})
	const subColumnProbe = "select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_subs' and attname = 'sub_account_name'"
	authority.sql2result[subColumnProbe] = newMrsForPublicationColumns([]string{"found"}, [][]interface{}{{int64(1)}})
	const aliasSQL = getSubsSql + " and sub_account_id = 7 and sub_name = 'alias'"
	authority.sql2result[aliasSQL] = newMrsForPublicationColumns(make([]string, 12), [][]interface{}{
		{int64(7), "reader", "alias", nil, int64(0), "sys", "export", "sales", "", "", "", int64(pubsub.SubStatusNormal)},
	})
	aliasDBSQL, err := getSqlForGetDbIdAndType(ctx, "alias", true, 7)
	require.NoError(t, err)
	databaseRow := func(id uint64) *MysqlResultSet {
		return newMrsForPublicationColumns([]string{"dat_id", "dat_type"}, [][]interface{}{{id, catalog.SystemDBTypeSubscription}})
	}
	data.sql2result[aliasDBSQL] = databaseRow(32)
	authority.sql2result[aliasDBSQL] = databaseRow(32)

	publication := pubsub.PubInfo{
		PubName: "export", DbId: 21, DbName: "sales", SubAccountsStr: "reader",
		ScopeKind: pubsub.PublicationScopeQuery, QueryDefinition: "same frozen definition",
	}
	sub := &pubsub.SubInfo{SubAccountId: 7, SubAccountName: "old_reader_name", SubName: "alias", PubName: "export", PubAccountName: "sys"}
	original := getPubInfo
	t.Cleanup(func() { getPubInfo = original })
	getPubInfo = func(context.Context, BackgroundExec, string) (*pubsub.PubInfo, error) {
		return &publication, nil
	}

	meta, err := queryPublicationSubscriptionAtStatement(ctx, ses, sub, data, authority)
	require.NoError(t, err)
	require.Equal(t, publication.QueryDefinition, meta.QueryDefinition)
	require.Contains(t, authority.executedSQLs, aliasSQL)

	authority.sql2result[aliasDBSQL] = databaseRow(33)
	_, err = queryPublicationSubscriptionAtStatement(ctx, ses, sub, data, authority)
	require.ErrorContains(t, err, "query publication result export is unavailable")

	publication.SubAccountsStr = "other"
	_, err = queryPublicationSubscriptionAtStatement(ctx, ses, sub, data, authority)
	require.ErrorContains(t, err, "the account reader is not allowed")
}

type recordedCatalogLockRequest struct {
	tableID uint64
	rows    [][]byte
	txnID   []byte
	options lock.LockOptions
}

type recordingCatalogLockService struct {
	lockservice.LockService
	serviceID string
	requests  []recordedCatalogLockRequest
	lockErr   error
}

func (s *recordingCatalogLockService) GetServiceID() string {
	return s.serviceID
}

func (s *recordingCatalogLockService) GetConfig() lockservice.Config {
	return lockservice.Config{MaxLockRowCount: 1000}
}

func (s *recordingCatalogLockService) Lock(
	_ context.Context,
	tableID uint64,
	rows [][]byte,
	txnID []byte,
	options lock.LockOptions,
) (lock.Result, error) {
	clonedRows := make([][]byte, len(rows))
	for i, row := range rows {
		clonedRows[i] = append([]byte(nil), row...)
	}
	s.requests = append(s.requests, recordedCatalogLockRequest{
		tableID: tableID,
		rows:    clonedRows,
		txnID:   append([]byte(nil), txnID...),
		options: options,
	})
	if s.lockErr != nil {
		return lock.Result{}, s.lockErr
	}
	return lock.Result{
		NewLockAdd: true,
		Timestamp:  timestamp.Timestamp{PhysicalTime: 10},
		LockedOn: lock.LockTable{
			Valid:     true,
			Table:     tableID,
			Group:     options.Group,
			ServiceID: s.serviceID,
		},
	}, nil
}

func TestLockTableCatalogRowGroupAndKeyMatchesDDL(t *testing.T) {
	for _, tc := range []struct {
		name      string
		accountID uint32
		dbName    string
		tableName string
	}{
		{name: "sys tenant group 0", accountID: catalog.System_Account, dbName: "sales", tableName: "orders"},
		{name: "ordinary tenant group sourceAccountID", accountID: 7, dbName: "tenant_sales", tableName: "orders"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ls := &recordingCatalogLockService{serviceID: "cn-lock-test"}
			storage := mock_frontend.NewMockEngine(ctrl)
			moCatalogDB := mock_frontend.NewMockDatabase(ctrl)
			moTablesRel := mock_frontend.NewMockRelation(ctrl)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)

			txnMeta := txn.TxnMeta{
				ID:          []byte("qp-txn-1"),
				Mode:        txn.TxnMode_Pessimistic,
				Isolation:   txn.TxnIsolation_RC,
				SnapshotTS:  timestamp.Timestamp{PhysicalTime: 20},
				LockService: ls.serviceID,
			}
			txnOp.EXPECT().Txn().Return(txnMeta).AnyTimes()
			txnOp.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
			txnOp.EXPECT().CreateTS().Return(timestamp.Timestamp{PhysicalTime: 10}).AnyTimes()
			txnOp.EXPECT().AddWaitLock(uint64(catalog.MO_TABLES_ID), gomock.Any(), gomock.Any()).Return(uint64(1)).Times(1)
			txnOp.EXPECT().RemoveWaitLock(uint64(1)).Times(1)
			txnOp.EXPECT().AddLockTable(gomock.Any()).DoAndReturn(func(lt lock.LockTable) error {
				require.Equal(t, tc.accountID, lt.Group)
				require.Equal(t, uint64(catalog.MO_TABLES_ID), lt.Table)
				return nil
			}).Times(1)

			storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, txnOp).DoAndReturn(
				func(ctx context.Context, _ string, _ TxnOperator) (engine.Database, error) {
					gotAccount, err := defines.GetAccountId(ctx)
					require.NoError(t, err)
					require.Equal(t, tc.accountID, gotAccount)
					return moCatalogDB, nil
				},
			).Times(1)
			moCatalogDB.EXPECT().Relation(gomock.Any(), catalog.MO_TABLES, nil).Return(moTablesRel, nil).Times(1)
			moTablesRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(catalog.MO_TABLES_ID)).Times(1)
			moTablesRel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{
				DbName: catalog.MO_CATALOG,
				Name:   catalog.MO_TABLES,
			}).AnyTimes()
			moTablesRel.EXPECT().GetTableName().Return(catalog.MO_TABLES).AnyTimes()

			ses := newFeatureLimitTestSession(t)
			ses.proc.Base.LockService = ls
			ses.proc.Base.SessionInfo.StorageEngine = nil // verify fallback to txnHandler.GetStorage()
			getPu(ses.GetService()).StorageEngine = storage

			bh := ses.InitBackExec(txnOp, "", fakeDataSetFetcher2, &BackgroundExecOption{
				forcePessimisticRC: true,
			})
			beforeAlloc := ses.proc.Mp().CurrNB()

			err := lockTableCatalogRow(t.Context(), nil, bh, tc.accountID, tc.dbName, tc.tableName, lock.LockMode_Shared)
			require.NoError(t, err)
			require.Equal(t, beforeAlloc, ses.proc.Mp().CurrNB(), "lockTableCatalogRow must free all temporary mpool allocations")

			require.Len(t, ls.requests, 1)
			req := ls.requests[0]
			require.Equal(t, uint64(catalog.MO_TABLES_ID), req.tableID)
			require.Equal(t, tc.accountID, req.options.Group)
			require.Equal(t, lock.LockMode_Shared, req.options.Mode)
			require.Equal(t, lock.Sharding_None, req.options.Sharding)
			require.Equal(t, lock.Granularity_Row, req.options.Granularity)
			require.Len(t, req.rows, 1)

			// Verify byte-for-byte identical composite key encoding to lockMoTable/getLockBatch.
			expectedBat, err := cloneCatalogLockBatch(ses.proc, tc.accountID, tc.dbName, tc.tableName)
			require.NoError(t, err)
			defer expectedBat.Vecs[0].Free(ses.proc.Mp())
			packer := types.NewPacker()
			defer packer.Close()
			packer.EncodeStringType(expectedBat.Vecs[0].GetBytesAt(0))
			require.True(t, bytes.Equal(packer.Bytes(), req.rows[0]),
				"locked row key must match lockMoTable composite key (account_id, reldatabase, relname)")
		})
	}

	t.Run("nil and non-pessimistic guards", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		require.ErrorContains(t,
			lockTableCatalogRow(t.Context(), nil, &backgroundExecTest{}, 7, "db", "t", lock.LockMode_Shared),
			"background executor",
		)
		require.ErrorContains(t,
			lockTableCatalogRow(t.Context(), nil, (*backExec)(nil), 7, "db", "t", lock.LockMode_Shared),
			"background executor",
		)

		ses := newFeatureLimitTestSession(t)
		noTxnBH := ses.InitBackExec(nil, "", fakeDataSetFetcher2)
		require.ErrorContains(t,
			lockTableCatalogRow(t.Context(), nil, noTxnBH, 7, "db", "t", lock.LockMode_Shared),
			"active transaction",
		)

		optTxn := mock_frontend.NewMockTxnOperator(ctrl)
		optTxn.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Optimistic}).AnyTimes()
		optBH := ses.InitBackExec(optTxn, "", fakeDataSetFetcher2)
		err := lockTableCatalogRow(t.Context(), nil, optBH, 7, "db", "t", lock.LockMode_Shared)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))

		pessTxn := mock_frontend.NewMockTxnOperator(ctrl)
		pessTxn.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic}).AnyTimes()
		noLSBH := ses.InitBackExec(pessTxn, "", fakeDataSetFetcher2)
		ses.proc.Base.LockService = nil
		require.ErrorContains(t,
			lockTableCatalogRow(t.Context(), nil, noLSBH, 7, "db", "t", lock.LockMode_Shared),
			"lock service",
		)

		ses.proc.Base.LockService = &recordingCatalogLockService{serviceID: "ls"}
		ses.proc.Base.SessionInfo.StorageEngine = nil
		getPu(ses.GetService()).StorageEngine = nil
		noEngBH := ses.InitBackExec(pessTxn, "", fakeDataSetFetcher2)
		require.ErrorContains(t,
			lockTableCatalogRow(t.Context(), nil, noEngBH, 7, "db", "t", lock.LockMode_Shared),
			"storage engine",
		)

		// Verify mpool cleanup even when storage lookup fails.
		beforeFailAlloc := ses.proc.Mp().CurrNB()
		failEng := mock_frontend.NewMockEngine(ctrl)
		failEng.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, pessTxn).Return(nil, moerr.NewInternalErrorNoCtx("boom"))
		ses.proc.Base.SessionInfo.StorageEngine = failEng
		failBH := ses.InitBackExec(pessTxn, "", fakeDataSetFetcher2)
		require.ErrorContains(t,
			lockTableCatalogRow(t.Context(), nil, failBH, 7, "db", "t", lock.LockMode_Shared),
			"boom",
		)
		require.Equal(t, beforeFailAlloc, ses.proc.Mp().CurrNB())
	})
}

type queryPubTestBackExec struct {
	*backgroundExecTest
	ses FeSession
}

func (q *queryPubTestBackExec) queryPublicationSession() FeSession {
	return q.ses
}

func makeQueryPubOrdinaryTableDef(dbID, logicalID, physicalID uint64, name string, cols ...*plan.ColDef) *plan.TableDef {
	return &plan.TableDef{
		DbId:      dbID,
		TblId:     physicalID,
		LogicalId: logicalID,
		Name:      name,
		TableType: catalog.SystemOrdinaryRel,
		Cols:      cols,
	}
}

func makeQueryPubIntCol(name string, seqnum uint32) *plan.ColDef {
	return &plan.ColDef{
		Name:   name,
		Seqnum: seqnum,
		Typ:    plan.Type{Id: int32(types.T_int32), Width: 32},
	}
}

func newQueryPubDynamicStorage(
	t *testing.T,
	ctrl *gomock.Controller,
	accountID uint32,
	dbName string,
	dbID uint64,
	tables func() map[string]*plan.TableDef,
	onResolve func(string),
) (*Session, *mock_frontend.MockTxnOperator) {
	t.Helper()
	storage := mock_frontend.NewMockEngine(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{
		ID:        []byte("qp-dyn-txn"),
		Mode:      txn.TxnMode_Pessimistic,
		Isolation: txn.TxnIsolation_RC,
	}).AnyTimes()
	txnOp.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
	txnOp.EXPECT().CloneSnapshotOp(gomock.Any()).Return(txnOp).AnyTimes()

	storage.EXPECT().Database(gomock.Any(), dbName, gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ string, _ TxnOperator) (engine.Database, error) {
			gotAcc, err := defines.GetAccountId(ctx)
			require.NoError(t, err)
			require.Equal(t, accountID, gotAcc)
			db := mock_frontend.NewMockDatabase(ctrl)
			db.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
			db.EXPECT().GetDatabaseId(gomock.Any()).Return(strconv.FormatUint(dbID, 10)).AnyTimes()
			db.EXPECT().Relation(gomock.Any(), gomock.Any(), nil).DoAndReturn(
				func(ctx context.Context, relName string, _ any) (engine.Relation, error) {
					if onResolve != nil {
						onResolve(relName)
					}
					def := tables()[relName]
					if def == nil {
						return nil, moerr.NewNoSuchTable(ctx, dbName, relName)
					}
					rel := mock_frontend.NewMockRelation(ctrl)
					rel.EXPECT().GetTableID(gomock.Any()).Return(def.TblId).AnyTimes()
					rel.EXPECT().GetTableDef(gomock.Any()).Return(def).AnyTimes()
					return rel, nil
				},
			).AnyTimes()
			return db, nil
		},
	).AnyTimes()

	ses := newFeatureLimitTestSession(t)
	ses.txnHandler = InitTxnHandler(ses.GetService(), storage, t.Context(), txnOp)
	return ses, txnOp
}

func TestQueryPublicationCreateLockOrderAndTenantGroup(t *testing.T) {
	for _, tc := range []struct {
		name        string
		accountID   uint32
		accountName string
	}{
		{name: "sys tenant", accountID: catalog.System_Account, accountName: sysAccountName},
		{name: "ordinary tenant", accountID: 7, accountName: "tenant_pub"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			const (
				dbName = "sales"
				dbID   = uint64(42)
			)
			currentTables := map[string]*plan.TableDef{
				"z_orders": makeQueryPubOrdinaryTableDef(dbID, 101, 101, "z_orders",
					makeQueryPubIntCol("id", 0), makeQueryPubIntCol("amount", 1)),
				"a_customers": makeQueryPubOrdinaryTableDef(dbID, 102, 102, "a_customers",
					makeQueryPubIntCol("id", 0), makeQueryPubIntCol("score", 1)),
			}

			var events []string
			afterAdmission := false
			ses, _ := newQueryPubDynamicStorage(t, ctrl, tc.accountID, dbName, dbID,
				func() map[string]*plan.TableDef { return currentTables },
				func(relName string) {
					if afterAdmission {
						events = append(events, "rebind:"+relName)
					}
				},
			)

			ctx := defines.AttachAccount(t.Context(), tc.accountID, rootID, moAdminRoleID)
			baseBH := &backgroundExecTest{}
			baseBH.init()
			baseBH.beforeExec = func(sql string) {
				switch {
				case strings.HasPrefix(sql, "select account_id from mo_catalog.mo_account where account_id in"):
					events = append(events, "R:mo_account")
				case strings.HasPrefix(sql, "insert into mo_catalog.mo_pubs"):
					events = append(events, "write:mo_pubs")
				}
			}
			baseBH.sql2result[getAccountIdNamesSql] = newMrsForGetAllAccounts([][]interface{}{
				{int64(catalog.System_Account), sysAccountName, "open", uint64(1), nil},
				{int64(7), "tenant_pub", "open", uint64(1), nil},
				{int64(11), "reader_a", "open", uint64(1), nil},
			})
			mockPublicationTargetRows(baseBH, 11)
			dbSQL, err := getSqlForGetDbIdAndType(ctx, dbName, true, uint64(tc.accountID))
			require.NoError(t, err)
			baseBH.sql2result[dbSQL] = newMrsForRestoreStringRows([]string{"dat_id", "dat_type"}, [][]interface{}{{dbID, ""}})
			baseBH.sql2result["select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = 'account_name'"] =
				newMrsForRestoreStringRows([]string{"exists"}, [][]interface{}{{1}})
			baseBH.sql2result[getSubsSql+fmt.Sprintf(" and pub_account_name = '%s' and pub_name = 'qp_order'", tc.accountName)] =
				newMrsForPublicationColumns(nil, nil)

			bh := &queryPubTestBackExec{backgroundExecTest: baseBH, ses: ses}

			dbLockStub := gostub.Stub(&lockPublicationDatabase, func(lockCtx context.Context, _ BackgroundExec, gotDB string, gotID uint64) (string, error) {
				require.False(t, afterAdmission, "D-S must never be acquired after A-S")
				gotAcc, accErr := defines.GetAccountId(lockCtx)
				require.NoError(t, accErr)
				require.Equal(t, tc.accountID, gotAcc)
				require.Equal(t, dbName, gotDB)
				require.Equal(t, dbID, gotID)
				events = append(events, fmt.Sprintf("D-S:%d:%s", gotAcc, gotDB))
				return "", nil
			})
			defer dbLockStub.Reset()

			tblLockStub := gostub.Stub(&lockQueryPublicationSourceRow, func(lockCtx context.Context, _ BackgroundExec, gotAcc uint32, gotDB, gotTbl string) error {
				require.False(t, afterAdmission, "T-S must never be acquired after A-S")
				ctxAcc, accErr := defines.GetAccountId(lockCtx)
				require.NoError(t, accErr)
				require.Equal(t, tc.accountID, ctxAcc)
				require.Equal(t, tc.accountID, gotAcc)
				require.Equal(t, dbName, gotDB)
				events = append(events, fmt.Sprintf("T-S:%d:%s.%s", gotAcc, gotDB, gotTbl))
				return nil
			})
			defer tblLockStub.Reset()

			admitStub := gostub.Stub(&lockPublicationSchemaEvolution, func(_ context.Context, _ BackgroundExec) error {
				events = append(events, "A-S:0:mo_pubs")
				afterAdmission = true
				return nil
			})
			defer admitStub.Reset()

			stmts, err := mysql.Parse(ctx,
				"create publication qp_order database sales query (select amount + 1, a.*, z.id as exported_id from z_orders z join a_customers a on z.id = a.id) account reader_a", 1)
			require.NoError(t, err)
			defer freeStatements(stmts)

			err = createPublicationWithTableSelection(ctx, bh, stmts[0].(*tree.CreatePublication), false, 1)
			require.NoError(t, err)

			// Verify exact order: R -> D-S -> sorted T-S (a_customers before z_orders!) -> A-S -> post-barrier rebind -> write mo_pubs.
			wantPrefix := []string{
				"R:mo_account",
				fmt.Sprintf("D-S:%d:sales", tc.accountID),
				fmt.Sprintf("T-S:%d:sales.a_customers", tc.accountID),
				fmt.Sprintf("T-S:%d:sales.z_orders", tc.accountID),
				"A-S:0:mo_pubs",
			}
			require.Greater(t, len(events), len(wantPrefix))
			require.Equal(t, wantPrefix, events[:len(wantPrefix)])
			require.Equal(t, "write:mo_pubs", events[len(events)-1])
			require.Contains(t, events[len(wantPrefix):len(events)-1], "rebind:a_customers")
			require.Contains(t, events[len(wantPrefix):len(events)-1], "rebind:z_orders")
		})
	}
}

func TestQueryPublicationCreatePostBarrierDriftRetriesWithoutBackwardLock(t *testing.T) {
	cases := []struct {
		name   string
		sql    string
		mutate func(tables map[string]*plan.TableDef)
	}{
		{
			name: "physical table replaced by COPY ALTER",
			sql:  "create publication qp_drift database sales query (select id, amount from orders) account reader_a",
			mutate: func(tables map[string]*plan.TableDef) {
				tables["orders"] = makeQueryPubOrdinaryTableDef(42, 101, 201, "orders",
					makeQueryPubIntCol("id", 0), makeQueryPubIntCol("amount", 1))
			},
		},
		{
			name: "source table dropped across barrier",
			sql:  "create publication qp_drift database sales query (select id, amount from orders) account reader_a",
			mutate: func(tables map[string]*plan.TableDef) {
				delete(tables, "orders")
			},
		},
		{
			name: "column seqnum changed across barrier",
			sql:  "create publication qp_drift database sales query (select id, amount from orders) account reader_a",
			mutate: func(tables map[string]*plan.TableDef) {
				tables["orders"] = makeQueryPubOrdinaryTableDef(42, 101, 101, "orders",
					makeQueryPubIntCol("id", 0), makeQueryPubIntCol("amount", 5))
			},
		},
		{
			name: "SELECT star expanded with new column across barrier",
			sql:  "create publication qp_drift database sales query (select * from orders) account reader_a",
			mutate: func(tables map[string]*plan.TableDef) {
				tables["orders"] = makeQueryPubOrdinaryTableDef(42, 101, 101, "orders",
					makeQueryPubIntCol("id", 0), makeQueryPubIntCol("amount", 1), makeQueryPubIntCol("extra", 2))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			const (
				accountID = uint32(7)
				dbName    = "sales"
				dbID      = uint64(42)
			)
			currentTables := map[string]*plan.TableDef{
				"orders": makeQueryPubOrdinaryTableDef(dbID, 101, 101, "orders",
					makeQueryPubIntCol("id", 0), makeQueryPubIntCol("amount", 1)),
			}
			ses, _ := newQueryPubDynamicStorage(t, ctrl, accountID, dbName, dbID,
				func() map[string]*plan.TableDef { return currentTables }, nil)

			ctx := defines.AttachAccount(t.Context(), accountID, rootID, moAdminRoleID)
			baseBH := &backgroundExecTest{}
			baseBH.init()
			baseBH.sql2result[getAccountIdNamesSql] = newMrsForGetAllAccounts([][]interface{}{
				{int64(7), "tenant_pub", "open", uint64(1), nil},
				{int64(11), "reader_a", "open", uint64(1), nil},
			})
			mockPublicationTargetRows(baseBH, 11)
			dbSQL, err := getSqlForGetDbIdAndType(ctx, dbName, true, uint64(accountID))
			require.NoError(t, err)
			baseBH.sql2result[dbSQL] = newMrsForRestoreStringRows([]string{"dat_id", "dat_type"}, [][]interface{}{{dbID, ""}})
			baseBH.sql2result["select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = 'account_name'"] =
				newMrsForRestoreStringRows([]string{"exists"}, [][]interface{}{{1}})
			bh := &queryPubTestBackExec{backgroundExecTest: baseBH, ses: ses}

			afterAdmission := false
			tblLockCalls := 0
			dbLockCalls := 0
			dbLockStub := gostub.Stub(&lockPublicationDatabase, func(context.Context, BackgroundExec, string, uint64) (string, error) {
				require.False(t, afterAdmission, "D-S must not be acquired after A-S")
				dbLockCalls++
				return "", nil
			})
			defer dbLockStub.Reset()
			tblLockStub := gostub.Stub(&lockQueryPublicationSourceRow, func(context.Context, BackgroundExec, uint32, string, string) error {
				require.False(t, afterAdmission, "T-S must not be acquired after A-S")
				tblLockCalls++
				return nil
			})
			defer tblLockStub.Reset()
			admitStub := gostub.Stub(&lockPublicationSchemaEvolution, func(context.Context, BackgroundExec) error {
				afterAdmission = true
				tc.mutate(currentTables)
				return nil
			})
			defer admitStub.Reset()

			stmts, err := mysql.Parse(ctx, tc.sql, 1)
			require.NoError(t, err)
			defer freeStatements(stmts)

			err = createPublicationWithTableSelection(ctx, bh, stmts[0].(*tree.CreatePublication), false, 1)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "got %v", err)
			require.Equal(t, 1, dbLockCalls)
			require.Equal(t, 1, tblLockCalls)
			for _, executed := range baseBH.executedSQLs {
				require.NotContains(t, executed, "insert into mo_catalog.mo_pubs")
			}
		})
	}
}

func TestQueryPublicationAlterLockOrderExpansionVsRevocation(t *testing.T) {
	const (
		dbName = "sales"
		dbID   = uint64(42)
	)
	makeDef := func(unavailable bool) (*pubsub.QueryPublicationDefinition, string) {
		def := &pubsub.QueryPublicationDefinition{
			Version:               pubsub.QueryPublicationVersion,
			ID:                    "0cb30205-6369-40e9-a847-45ac784c0d5b",
			SQL:                   "select z.id, a.score from z_orders as z join a_customers as a on z.id = a.id",
			LowerCaseTableNames:   1,
			DivPrecisionIncrement: 4,
			Unavailable:           unavailable,
			Sources: []pubsub.QueryPublicationSource{
				{
					Name: "a_customers", LogicalID: 102, PhysicalID: 102,
					Columns: []pubsub.QueryPublicationColumn{
						{Name: "id", Sequence: 0, Type: plan.Type{Id: int32(types.T_int32), Width: 32}},
						{Name: "score", Sequence: 1, Type: plan.Type{Id: int32(types.T_int32), Width: 32}},
					},
				},
				{
					Name: "z_orders", LogicalID: 101, PhysicalID: 101,
					Columns: []pubsub.QueryPublicationColumn{{Name: "id", Sequence: 0, Type: plan.Type{Id: int32(types.T_int32), Width: 32}}},
				},
			},
			Columns: []pubsub.QueryPublicationColumn{
				{Name: "id", Type: plan.Type{Id: int32(types.T_int32), Width: 32}},
				{Name: "score", Type: plan.Type{Id: int32(types.T_int32), Width: 32}},
			},
		}
		raw, err := pubsub.MarshalQueryPublication(def)
		require.NoError(t, err)
		return def, string(raw)
	}

	runAlter := func(
		t *testing.T,
		accountID uint32,
		accountName string,
		existingAccounts string,
		unavailable bool,
		sqlStmt string,
		tables map[string]*plan.TableDef,
		onAdmission func(map[string]*plan.TableDef),
	) (error, []string, []string) {
		t.Helper()
		ctrl := gomock.NewController(t)
		_, rawDef := makeDef(unavailable)
		pub := &pubsub.PubInfo{
			PubAccountId:    accountID,
			PubAccountName:  accountName,
			PubName:         "qp_alter",
			DbName:          dbName,
			DbId:            dbID,
			SubAccountsStr:  existingAccounts,
			ScopeKind:       pubsub.PublicationScopeQuery,
			ScopePersisted:  true,
			QueryDefinition: rawDef,
			CreateTime:      "now",
			Creator:         rootID,
			Owner:           moAdminRoleID,
		}

		var events []string
		afterAdmission := false
		ses, _ := newQueryPubDynamicStorage(t, ctrl, accountID, dbName, dbID,
			func() map[string]*plan.TableDef { return tables },
			func(relName string) {
				if afterAdmission {
					events = append(events, "rebind:"+relName)
				}
			},
		)
		roleName, roleID := moAdminRoleName, uint32(moAdminRoleID)
		if accountID != catalog.System_Account {
			roleName, roleID = accountAdminRoleName, uint32(accountAdminRoleID)
		}
		ses.tenant = &TenantInfo{
			Tenant:        accountName,
			User:          rootName,
			DefaultRole:   roleName,
			TenantID:      accountID,
			UserID:        rootID,
			DefaultRoleID: roleID,
		}
		sysVars := &SystemVariables{mp: map[string]interface{}{"lower_case_table_names": int64(1)}}
		ses.gSysVars = sysVars
		ses.sesSysVars = sysVars.Clone()
		if accountID != catalog.System_Account {
			getPu(ses.GetService()).SV.PubAllAccounts = accountName
		}

		ctx := defines.AttachAccount(t.Context(), accountID, rootID, moAdminRoleID)
		baseBH := &backgroundExecTest{}
		baseBH.init()
		baseBH.beforeExec = func(sql string) {
			switch {
			case strings.HasPrefix(sql, "select account_id from mo_catalog.mo_account where account_id in"):
				events = append(events, "R:mo_account")
			case strings.Contains(sql, "from mo_catalog.mo_pubs") && strings.Contains(sql, "for update"):
				events = append(events, "lock:mo_pubs")
			case strings.HasPrefix(sql, "update mo_catalog.mo_pubs"):
				events = append(events, "write:mo_pubs")
			}
		}
		baseBH.sql2result[getAccountIdNamesSql] = newMrsForGetAllAccounts([][]interface{}{
			{int64(catalog.System_Account), sysAccountName, "open", uint64(1), nil},
			{int64(7), "tenant_pub", "open", uint64(1), nil},
			{int64(11), "reader_a", "open", uint64(1), nil},
			{int64(12), "reader_b", "open", uint64(1), nil},
		})
		for _, ids := range [][]int32{{0}, {7}, {11}, {12}, {0, 11}, {0, 12}, {7, 11}, {7, 12}, {11, 12}, {0, 11, 12}, {7, 11, 12}} {
			mockPublicationTargetRows(baseBH, ids...)
		}
		forUpdateSQL := fmt.Sprintf(getPubInfoSql, accountID) + " and pub_name = 'qp_alter' for update"
		pubRow := []any{
			int32(accountID), accountName, "qp_alter", dbName, dbID, "", existingAccounts, "now",
			nil, uint32(moAdminRoleID), uint32(rootID), "", false, uint8(pubsub.PublicationScopeQuery), rawDef,
		}
		baseBH.sql2result[forUpdateSQL] = &MysqlResultSet{Columns: make([]Column, len(pubRow)), Data: [][]any{pubRow}}
		baseBH.sql2result[getSubsSql+fmt.Sprintf(" and pub_account_name = '%s' and pub_name = 'qp_alter'", accountName)] =
			newMrsForPublicationColumns(nil, nil)

		bh := &queryPubTestBackExec{backgroundExecTest: baseBH, ses: ses}
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()
		pubStub := gostub.StubFunc(&getPubInfo, pub, nil)
		defer pubStub.Reset()
		invalidateStub := gostub.StubFunc(&invalidatePublicationViewMetadata, nil)
		defer invalidateStub.Reset()
		dbLockStub := gostub.Stub(&lockPublicationDatabase, func(lockCtx context.Context, _ BackgroundExec, gotDB string, gotID uint64) (string, error) {
			require.False(t, afterAdmission, "D-S must not be acquired after A-S")
			gotAcc, accErr := defines.GetAccountId(lockCtx)
			require.NoError(t, accErr)
			require.Equal(t, accountID, gotAcc)
			require.Equal(t, dbName, gotDB)
			require.Equal(t, dbID, gotID)
			events = append(events, fmt.Sprintf("D-S:%d:%s", gotAcc, gotDB))
			return "", nil
		})
		defer dbLockStub.Reset()
		tblLockStub := gostub.Stub(&lockQueryPublicationSourceRow, func(lockCtx context.Context, _ BackgroundExec, gotAcc uint32, gotDB, gotTbl string) error {
			require.False(t, afterAdmission, "T-S must not be acquired after A-S")
			ctxAcc, accErr := defines.GetAccountId(lockCtx)
			require.NoError(t, accErr)
			require.Equal(t, accountID, ctxAcc)
			require.Equal(t, accountID, gotAcc)
			require.Equal(t, dbName, gotDB)
			events = append(events, fmt.Sprintf("T-S:%d:%s.%s", gotAcc, gotDB, gotTbl))
			return nil
		})
		defer tblLockStub.Reset()
		admitStub := gostub.Stub(&lockPublicationSchemaEvolution, func(context.Context, BackgroundExec) error {
			events = append(events, "A-S:0:mo_pubs")
			afterAdmission = true
			if onAdmission != nil {
				onAdmission(tables)
			}
			return nil
		})
		defer admitStub.Reset()

		stmts, err := mysql.Parse(ctx, sqlStmt, 1)
		require.NoError(t, err)
		defer freeStatements(stmts)
		err = doAlterPublication(ctx, ses, stmts[0].(*tree.AlterPublication))
		return err, events, baseBH.executedSQLs
	}

	healthyTables := func(zPhysicalID uint64) map[string]*plan.TableDef {
		return map[string]*plan.TableDef{
			"z_orders":    makeQueryPubOrdinaryTableDef(dbID, 101, zPhysicalID, "z_orders", makeQueryPubIntCol("id", 0)),
			"a_customers": makeQueryPubOrdinaryTableDef(dbID, 102, 102, "a_customers", makeQueryPubIntCol("id", 0), makeQueryPubIntCol("score", 1)),
		}
	}

	t.Run("ordinary tenant ACCOUNT ADD obeys strict sorted lock order and allows prior compatible COPY", func(t *testing.T) {
		// z_orders has PhysicalID 201 (prior compatible COPY) while LogicalID 101 & column seqnum 0 match.
		err, events, _ := runAlter(t, 7, "tenant_pub", "reader_a", false,
			"alter publication qp_alter account add reader_b", healthyTables(201), nil)
		require.NoError(t, err)
		wantPrefix := []string{
			"R:mo_account",
			"D-S:7:sales",
			"T-S:7:sales.a_customers",
			"T-S:7:sales.z_orders",
			"A-S:0:mo_pubs",
			"lock:mo_pubs",
		}
		require.Greater(t, len(events), len(wantPrefix))
		require.Equal(t, wantPrefix, events[:len(wantPrefix)])
		require.Equal(t, "write:mo_pubs", events[len(events)-1])
	})

	t.Run("sys ACCOUNT ALL validates and locks in strict order", func(t *testing.T) {
		err, events, _ := runAlter(t, catalog.System_Account, sysAccountName, "tenant_pub,reader_a,reader_b", false,
			"alter publication qp_alter account all", healthyTables(101), nil)
		require.NoError(t, err)
		wantPrefix := []string{
			"R:mo_account",
			"D-S:0:sales",
			"T-S:0:sales.a_customers",
			"T-S:0:sales.z_orders",
			"A-S:0:mo_pubs",
			"lock:mo_pubs",
		}
		require.Greater(t, len(events), len(wantPrefix))
		require.Equal(t, wantPrefix, events[:len(wantPrefix)])
		require.Equal(t, "write:mo_pubs", events[len(events)-1])
	})

	t.Run("ACCOUNT ADD post-barrier physical drift returns retryable error without backward lock", func(t *testing.T) {
		err, events, sqls := runAlter(t, 7, "tenant_pub", "reader_a", false,
			"alter publication qp_alter account add reader_b", healthyTables(101),
			func(tables map[string]*plan.TableDef) {
				tables["z_orders"] = makeQueryPubOrdinaryTableDef(dbID, 101, 301, "z_orders", makeQueryPubIntCol("id", 0))
			})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "got %v", err)
		require.Equal(t, []string{
			"R:mo_account",
			"D-S:7:sales",
			"T-S:7:sales.a_customers",
			"T-S:7:sales.z_orders",
			"A-S:0:mo_pubs",
			"lock:mo_pubs",
		}, events[:6])
		for _, sql := range sqls {
			require.NotContains(t, sql, "update mo_catalog.mo_pubs")
		}
	})

	t.Run("ACCOUNT ADD rejects already dropped source without spinning retries", func(t *testing.T) {
		tables := healthyTables(101)
		delete(tables, "a_customers")
		err, _, sqls := runAlter(t, 7, "tenant_pub", "reader_a", false,
			"alter publication qp_alter account add reader_b", tables, nil)
		require.ErrorContains(t, err, "query publication result qp_alter is unavailable")
		for _, sql := range sqls {
			require.NotContains(t, sql, "update mo_catalog.mo_pubs")
		}
	})

	t.Run("pure revocation ACCOUNT DROP stays safe on broken and unavailable query publications", func(t *testing.T) {
		for _, unavailable := range []bool{false, true} {
			t.Run(fmt.Sprintf("unavailable=%v", unavailable), func(t *testing.T) {
				err, events, _ := runAlter(t, 7, "tenant_pub", "reader_a,reader_b", unavailable,
					"alter publication qp_alter account drop reader_b", map[string]*plan.TableDef{}, nil)
				require.NoError(t, err)
				require.Equal(t, []string{"R:mo_account", "A-S:0:mo_pubs", "lock:mo_pubs", "write:mo_pubs"}, events)
			})
		}
	})

	t.Run("comment-only ALTER stays safe on unavailable query publication", func(t *testing.T) {
		err, events, _ := runAlter(t, 7, "tenant_pub", "reader_a", true,
			"alter publication qp_alter comment 'updated'", map[string]*plan.TableDef{}, nil)
		require.NoError(t, err)
		require.Equal(t, []string{"R:mo_account", "A-S:0:mo_pubs", "lock:mo_pubs", "write:mo_pubs"}, events)
	})
}

func TestQueryPublicationReplayLockOrderAndPostBarrierVerification(t *testing.T) {
	const (
		accountID    = uint32(7)
		accountName  = "tenant_pub"
		dbName       = "sales"
		oldDBID      = uint64(42)
		restoredDBID = uint64(84)
		snapshotTS   = int64(500)
	)
	runReplay := func(t *testing.T, unavailable, mixedBatch bool, mutateOnAdmission func(map[string]*plan.TableDef)) (error, []string, []string) {
		t.Helper()
		ctrl := gomock.NewController(t)
		historicalTables := map[string]*plan.TableDef{
			"z_orders":    makeQueryPubOrdinaryTableDef(oldDBID, 101, 101, "z_orders", makeQueryPubIntCol("id", 0)),
			"a_customers": makeQueryPubOrdinaryTableDef(oldDBID, 102, 102, "a_customers", makeQueryPubIntCol("id", 0), makeQueryPubIntCol("score", 1)),
		}
		restoredTables := map[string]*plan.TableDef{
			"z_orders":    makeQueryPubOrdinaryTableDef(restoredDBID, 201, 201, "z_orders", makeQueryPubIntCol("id", 0)),
			"a_customers": makeQueryPubOrdinaryTableDef(restoredDBID, 202, 202, "a_customers", makeQueryPubIntCol("id", 0), makeQueryPubIntCol("score", 1)),
		}

		def := &pubsub.QueryPublicationDefinition{
			Version:               pubsub.QueryPublicationVersion,
			ID:                    "71ab72d1-62c0-4a8e-9b29-1c209e2f0a51",
			SQL:                   "select z.id, a.score from z_orders as z join a_customers as a on z.id = a.id",
			LowerCaseTableNames:   1,
			DivPrecisionIncrement: 4,
			Unavailable:           unavailable,
			Sources: []pubsub.QueryPublicationSource{
				{
					Name: "a_customers", LogicalID: 102, PhysicalID: 102,
					Columns: []pubsub.QueryPublicationColumn{
						{Name: "id", Sequence: 0, Type: plan.Type{Id: int32(types.T_int32), Width: 32}},
						{Name: "score", Sequence: 1, Type: plan.Type{Id: int32(types.T_int32), Width: 32}},
					},
				},
				{
					Name: "z_orders", LogicalID: 101, PhysicalID: 101,
					Columns: []pubsub.QueryPublicationColumn{{Name: "id", Sequence: 0, Type: plan.Type{Id: int32(types.T_int32), Width: 32}}},
				},
			},
			Columns: []pubsub.QueryPublicationColumn{
				{Name: "id", Type: plan.Type{Id: int32(types.T_int32), Width: 32}},
				{Name: "score", Type: plan.Type{Id: int32(types.T_int32), Width: 32}},
			},
		}
		rawDef, err := pubsub.MarshalQueryPublication(def)
		require.NoError(t, err)

		var events []string
		afterAdmission := false

		storage := mock_frontend.NewMockEngine(ctrl)
		liveTxn := mock_frontend.NewMockTxnOperator(ctrl)
		histTxn := mock_frontend.NewMockTxnOperator(ctrl)
		liveTxn.EXPECT().Txn().Return(txn.TxnMeta{
			ID:         []byte("restore-live"),
			Mode:       txn.TxnMode_Pessimistic,
			Isolation:  txn.TxnIsolation_RC,
			SnapshotTS: timestamp.Timestamp{PhysicalTime: 1000},
		}).AnyTimes()
		liveTxn.EXPECT().CloneSnapshotOp(timestamp.Timestamp{PhysicalTime: snapshotTS}).Return(histTxn).AnyTimes()
		histTxn.EXPECT().Txn().Return(txn.TxnMeta{
			ID:         []byte("restore-hist"),
			SnapshotTS: timestamp.Timestamp{PhysicalTime: snapshotTS},
		}).AnyTimes()

		makeDB := func(id uint64, tables func() map[string]*plan.TableDef, trackRebind bool) engine.Database {
			db := mock_frontend.NewMockDatabase(ctrl)
			db.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
			db.EXPECT().GetDatabaseId(gomock.Any()).Return(strconv.FormatUint(id, 10)).AnyTimes()
			db.EXPECT().Relation(gomock.Any(), gomock.Any(), nil).DoAndReturn(
				func(ctx context.Context, relName string, _ any) (engine.Relation, error) {
					if trackRebind && afterAdmission {
						events = append(events, "rebind:"+relName)
					}
					td := tables()[relName]
					if td == nil {
						return nil, moerr.NewNoSuchTable(ctx, dbName, relName)
					}
					rel := mock_frontend.NewMockRelation(ctrl)
					rel.EXPECT().GetTableID(gomock.Any()).Return(td.TblId).AnyTimes()
					rel.EXPECT().GetTableDef(gomock.Any()).Return(td).AnyTimes()
					return rel, nil
				},
			).AnyTimes()
			return db
		}
		storage.EXPECT().Database(gomock.Any(), dbName, gomock.Any()).DoAndReturn(
			func(_ context.Context, _ string, op TxnOperator) (engine.Database, error) {
				if op == histTxn {
					return makeDB(oldDBID, func() map[string]*plan.TableDef { return historicalTables }, false), nil
				}
				return makeDB(restoredDBID, func() map[string]*plan.TableDef { return restoredTables }, true), nil
			},
		).AnyTimes()

		ses := newFeatureLimitTestSession(t)
		ses.txnHandler = InitTxnHandler(ses.GetService(), storage, t.Context(), liveTxn)

		ctx := trackQueryPublicationRestore(defines.AttachAccount(t.Context(), accountID, rootID, moAdminRoleID))
		state := queryPublicationRestoreState(ctx)
		state.recreated[queryPublicationRestoreTarget{source: accountID, target: accountID, db: dbName, table: "z_orders"}] = 201
		state.recreated[queryPublicationRestoreTarget{source: accountID, target: accountID, db: dbName, table: "a_customers"}] = 202

		baseBH := &backgroundExecTest{}
		baseBH.init()
		baseBH.beforeExec = func(sql string) {
			switch {
			case strings.HasPrefix(sql, "select account_id from mo_catalog.mo_account where account_id in"):
				events = append(events, "R:mo_account")
			case strings.HasPrefix(sql, "insert into mo_catalog.mo_pubs"):
				events = append(events, "write:mo_pubs")
			}
		}
		baseBH.sql2result[getAccountIdNamesSql] = newMrsForGetAllAccounts([][]interface{}{
			{int64(accountID), accountName, "open", uint64(1), nil},
			{int64(11), "reader_a", "open", uint64(1), nil},
		})
		mockPublicationTargetRows(baseBH, 11)
		dbSQL, err := getSqlForGetDbIdAndType(ctx, dbName, true, uint64(accountID))
		require.NoError(t, err)
		baseBH.sql2result[dbSQL] = newMrsForRestoreStringRows([]string{"dat_id", "dat_type"}, [][]interface{}{{restoredDBID, ""}})
		baseBH.sql2result["select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = 'account_name'"] =
			newMrsForRestoreStringRows([]string{"exists"}, [][]interface{}{{1}})
		for _, name := range []string{"qp_replay", "qp_replay_table", "qp_replay_first"} {
			baseBH.sql2result[getSubsSql+fmt.Sprintf(" and pub_account_name = '%s' and pub_name = '%s'", accountName, name)] =
				newMrsForPublicationColumns(nil, nil)
		}
		bh := &queryPubTestBackExec{backgroundExecTest: baseBH, ses: ses}

		dbLockStub := gostub.Stub(&lockPublicationDatabase, func(lockCtx context.Context, _ BackgroundExec, gotDB string, gotID uint64) (string, error) {
			require.False(t, afterAdmission, "D-S must not be acquired after A-S")
			gotAcc, accErr := defines.GetAccountId(lockCtx)
			require.NoError(t, accErr)
			require.Equal(t, accountID, gotAcc)
			require.Equal(t, dbName, gotDB)
			require.Equal(t, restoredDBID, gotID)
			events = append(events, fmt.Sprintf("D-S:%d:%s", gotAcc, gotDB))
			return "", nil
		})
		defer dbLockStub.Reset()
		tblLockStub := gostub.Stub(&lockQueryPublicationSourceRow, func(lockCtx context.Context, _ BackgroundExec, gotAcc uint32, gotDB, gotTbl string) error {
			require.False(t, afterAdmission, "T-S must not be acquired after A-S")
			ctxAcc, accErr := defines.GetAccountId(lockCtx)
			require.NoError(t, accErr)
			require.Equal(t, accountID, ctxAcc)
			require.Equal(t, accountID, gotAcc)
			require.Equal(t, dbName, gotDB)
			events = append(events, fmt.Sprintf("T-S:%d:%s.%s", gotAcc, gotDB, gotTbl))
			return nil
		})
		defer tblLockStub.Reset()
		admitStub := gostub.Stub(&lockPublicationSchemaEvolution, func(context.Context, BackgroundExec) error {
			events = append(events, "A-S:0:mo_pubs")
			afterAdmission = true
			if mutateOnAdmission != nil {
				mutateOnAdmission(restoredTables)
			}
			return nil
		})
		defer admitStub.Reset()

		pub := &pubsub.PubInfo{
			PubAccountId:    accountID,
			PubAccountName:  accountName,
			PubName:         "qp_replay",
			DbName:          dbName,
			DbId:            oldDBID,
			SubAccountsStr:  "reader_a",
			ScopeKind:       pubsub.PublicationScopeQuery,
			ScopePersisted:  true,
			QueryDefinition: string(rawDef),
		}
		var batch publicationReplayBatch
		if mixedBatch {
			tablePub := *pub
			tablePub.PubName, tablePub.TablesStr = "qp_replay_table", pubsub.TableAll
			tablePub.ScopeKind, tablePub.QueryDefinition = pubsub.PublicationScopeTables, ""
			require.NoError(t, createPublicationFromRestoreInfo(ctx, bh, &tablePub, snapshotTS, nil, &batch))

			firstQuery := *def
			firstQuery.SQL = "select id from z_orders"
			firstQuery.Sources, firstQuery.Columns = def.Sources[1:], def.Columns[:1]
			firstRaw, err := pubsub.MarshalQueryPublication(&firstQuery)
			require.NoError(t, err)
			firstPub := *pub
			firstPub.PubName, firstPub.QueryDefinition = "qp_replay_first", string(firstRaw)
			require.NoError(t, createPublicationFromRestoreInfo(ctx, bh, &firstPub, snapshotTS, nil, &batch))
		}
		require.NoError(t, createPublicationFromRestoreInfo(ctx, bh, pub, snapshotTS, nil, &batch))
		err = batch.write(ctx, bh)
		return err, events, baseBH.executedSQLs
	}

	t.Run("active replay obeys strict sorted lock order", func(t *testing.T) {
		err, events, _ := runReplay(t, false, false, nil)
		require.NoError(t, err)
		wantPrefix := []string{
			"R:mo_account",
			"D-S:7:sales",
			"T-S:7:sales.a_customers",
			"T-S:7:sales.z_orders",
			"A-S:0:mo_pubs",
		}
		require.Greater(t, len(events), len(wantPrefix))
		require.Equal(t, wantPrefix, events[:len(wantPrefix)])
		require.Equal(t, "write:mo_pubs", events[len(events)-1])
		require.Contains(t, events[len(wantPrefix):len(events)-1], "rebind:a_customers")
		require.Contains(t, events[len(wantPrefix):len(events)-1], "rebind:z_orders")
	})

	t.Run("mixed publications lock all distinct sources before first admission", func(t *testing.T) {
		err, events, _ := runReplay(t, false, true, nil)
		require.NoError(t, err)
		wantPrefix := []string{
			"R:mo_account", "D-S:7:sales", // TABLE replay prepares before the queries.
			"R:mo_account", "D-S:7:sales",
			"R:mo_account", "D-S:7:sales",
			"T-S:7:sales.a_customers", "T-S:7:sales.z_orders",
			"A-S:0:mo_pubs", "write:mo_pubs",
		}
		require.Greater(t, len(events), len(wantPrefix))
		require.Equal(t, wantPrefix, events[:len(wantPrefix)])
		require.Equal(t, 3, strings.Count(strings.Join(events, ","), "write:mo_pubs"))
	})

	t.Run("post-barrier replaced source aborts without backward lock", func(t *testing.T) {
		err, events, sqls := runReplay(t, false, false, func(tables map[string]*plan.TableDef) {
			tables["z_orders"] = makeQueryPubOrdinaryTableDef(restoredDBID, 201, 999, "z_orders", makeQueryPubIntCol("id", 0))
		})
		require.ErrorContains(t, err, "restored query publication table was replaced")
		require.Equal(t, []string{
			"R:mo_account",
			"D-S:7:sales",
			"T-S:7:sales.a_customers",
			"T-S:7:sales.z_orders",
			"A-S:0:mo_pubs",
		}, events[:5])
		for _, sql := range sqls {
			require.NotContains(t, sql, "insert into mo_catalog.mo_pubs")
		}
	})

	t.Run("unavailable replay skips T-S and preserves R -> D-S -> A-S", func(t *testing.T) {
		err, events, _ := runReplay(t, true, false, nil)
		require.NoError(t, err)
		require.Equal(t, []string{
			"R:mo_account",
			"D-S:7:sales",
			"A-S:0:mo_pubs",
			"write:mo_pubs",
		}, events)
	})
}
