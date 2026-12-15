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
	"context"
	"fmt"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/defines"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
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
