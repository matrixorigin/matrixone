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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/lockservice"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/btree"
)

type showQueryPublicationTestSession struct {
	*Session
	catalogReader BackgroundExec
}

func (s *showQueryPublicationTestSession) GetShareTxnBackgroundExec(context.Context, bool) BackgroundExec {
	return s.catalogReader
}

type showQueryPublicationTestContext struct {
	*plan2.MockCompilerContext
	publications *TxnCompilerContext
}

func (c *showQueryPublicationTestContext) QueryPublicationCreate(name string) (*plan2.QueryPublicationCreate, error) {
	return c.publications.QueryPublicationCreate(name)
}

func (c *showQueryPublicationTestContext) Resolve(db, name string, snapshot *plan2.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	if db == catalog.MO_CATALOG && name == catalog.MO_PUBS {
		stringType := plan.Type{Id: int32(types.T_varchar), Width: 255}
		return &plan.ObjectRef{Obj: 7, SchemaName: db, ObjName: name}, &plan.TableDef{
			TblId: 7, DbName: db, Name: name,
			Cols: []*plan.ColDef{
				{Name: "account_id", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "pub_name", Typ: stringType},
				{Name: "database_name", Typ: stringType},
				{Name: "table_list", Typ: stringType},
				{Name: "account_list", Typ: stringType},
			},
		}, nil
	}
	return c.MockCompilerContext.Resolve(db, name, snapshot)
}

func TestShowCreateQueryPublicationReplaysAuthorSettings(t *testing.T) {
	const publicationSQL = "select t.a as a from t where t.a <> 'path\\new'"
	const comment = "owner's path\\new\\"
	const sqlMode = "NO_BACKSLASH_ESCAPES,NO_UNSIGNED_SUBTRACTION"
	frozen := pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "fddc9123-3f05-4c09-a397-39dfa4413731",
		SQL: publicationSQL, SQLMode: sqlMode, DivPrecisionIncrement: 8, LowerCaseTableNames: 0,
		Sources: []pubsub.QueryPublicationSource{{Name: "t", LogicalID: 1}},
		Columns: []pubsub.QueryPublicationColumn{{Name: "a"}},
	}
	encode := func(d pubsub.QueryPublicationDefinition) string {
		t.Helper()
		encoded, err := pubsub.EncodeQueryPublication(&d)
		require.NoError(t, err)
		return string(encoded)
	}
	encoded := encode(frozen)
	frozen.SQL += "; select t.a from t"
	invalidSQL := encode(frozen)

	for _, tc := range []struct {
		name       string
		missing    bool
		scope      uint8
		tables     string
		definition any
	}{
		{name: "query", scope: pubsub.PublicationScopeQuery, definition: encoded},
		{name: "table", scope: pubsub.PublicationScopeTables, tables: "t"},
		{name: "missing", missing: true},
		{name: "invalid query", scope: pubsub.PublicationScopeQuery, definition: invalidSQL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reqCtx := defines.AttachAccountId(t.Context(), 4)
			reader := &queryPublicationMetadataTestExec{t: t, read: func(_ context.Context, sql string) (ExecResult, error) {
				var row []any
				switch {
				case strings.Contains(sql, "from mo_catalog.mo_columns"):
					row = []any{1}
				case strings.Contains(sql, "from mo_catalog.mo_pubs"):
					if tc.missing {
						return &MysqlResultSet{}, nil
					}
					row = []any{int32(4), "owner", "export", "sales", uint64(5), tc.tables, "reader", "now",
						nil, uint32(0), uint32(1), comment, false, tc.scope, tc.definition}
				default:
					t.Fatalf("unexpected catalog query %s", sql)
				}
				return &MysqlResultSet{Columns: make([]Column, len(row)), Data: [][]any{row}}, nil
			}}
			reader.init()
			session := &showQueryPublicationTestSession{
				Session:       &Session{feSessionImpl: feSessionImpl{txnHandler: &TxnHandler{}}},
				catalogReader: reader,
			}
			ctx := &showQueryPublicationTestContext{
				MockCompilerContext: plan2.NewMockCompilerContext(true),
				publications:        &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: reqCtx, ses: session}},
			}
			ctx.SetContext(reqCtx)
			stmt, err := mysql.ParseOne(reqCtx, "prepare show_pub from 'show create publication export'", 1)
			require.NoError(t, err)
			defer stmt.Free()
			prepared, err := plan2.BuildPlan(ctx, stmt, false)
			if tc.name == "invalid query" {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
				return
			}
			require.NoError(t, err)
			require.True(t, queryPublicationPlanIsDynamic(prepared))
			p := prepared.GetDcl().GetPrepare().GetPlan()
			require.True(t, shouldRebuildPreparePlan(false, p))
			require.False(t, shouldCachePrepareCompile(p))
			require.False(t, checkNodeCanCache(p))
			query := p.GetQuery()
			require.True(t, query.GetHasQueryPublicationMetadata())
			columns := getPreparedResultColumnsFromPlan(&tree.ShowCreatePublications{}, prepared, false)
			if tc.scope != pubsub.PublicationScopeQuery {
				require.Equal(t, []string{"Publication", "Create Publication"}, query.GetHeadings())
				require.Len(t, columns, 2)
				return
			}

			require.Equal(t, []string{"Publication", "Create Publication", "sql_mode", "div_precision_increment", "lower_case_table_names"}, query.GetHeadings())
			require.Len(t, columns, 5)
			require.Len(t, query.Steps, 1)
			projections := query.Nodes[query.Steps[0]].ProjectList
			require.Len(t, projections, len(columns))
			proc := ctx.GetProcess()
			var stringsShown []string
			var numbersShown []int64
			for i, wantType := range []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64, types.T_int64} {
				func() {
					require.Equal(t, int32(wantType), columns[i].Typ.Id)
					executor, err := colexec.NewExpressionExecutor(proc, projections[i])
					require.NoError(t, err)
					defer executor.Free()
					value, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
					require.NoError(t, err)
					require.False(t, value.IsNull(0))
					if wantType == types.T_int64 {
						numbersShown = append(numbersShown, vector.GetFixedAtNoTypeCheck[int64](value, 0))
					} else {
						stringsShown = append(stringsShown, value.GetStringAt(0))
					}
				}()
			}
			require.Equal(t, []int64{8, 0}, numbersShown)
			require.Equal(t, "export", stringsShown[0])
			require.Equal(t, sqlMode, stringsShown[2])
			replay, err := mysql.ParseOneWithSQLMode(reqCtx, stringsShown[1], numbersShown[1], stringsShown[2])
			require.NoError(t, err)
			defer replay.Free()
			create, ok := replay.(*tree.CreatePublication)
			require.True(t, ok)
			require.Equal(t, tree.Identifier("export"), create.Name)
			require.Equal(t, tree.Identifier("sales"), create.Database)
			require.Equal(t, comment, create.Comment)
			require.NotNil(t, create.Query)
			selectClause := create.Query.Select.(*tree.SelectClause)
			comparison := selectClause.Where.Expr.(*tree.ComparisonExpr)
			require.Equal(t, "path\\new", comparison.Right.(*tree.NumVal).String())
		})
	}
}

func TestQueryPublicationAuthorizationRetainsLogicalRead(t *testing.T) {
	refs := []*plan.QueryPublicationReference{{
		SubscriptionName: "local_sub", SubscriptionId: 101, PublicationName: "public_result",
		PublisherId: 42, DefinitionId: "exact-authoring-identity",
		OriginViews: []string{"4.local.consumer"},
	}}
	source := &plan.Node{NodeType: plan.Node_TABLE_SCAN, QueryPublicationRef: 1, ObjRef: &plan.ObjectRef{
		SchemaName: "private", ObjName: "source", PubInfo: &plan.PubInfo{TenantId: 42},
	}}
	outer := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{SchemaName: "local", ObjName: "another"}}
	for _, nodes := range [][]*plan.Node{{source, outer}, {outer}, nil} {
		query := &plan.Query{QueryPublicationReferences: refs, Nodes: nodes}
		p := &plan.Plan{Plan: &plan.Plan_Query{Query: plan2.DeepCopyQuery(query)}}
		require.NoError(t, validateQueryPublicationPlan(p))
		tips := extractPrivilegeTipsFromPlan(p)
		require.True(t, tips[0].queryPublication)
		require.Equal(t, "local_sub", tips[0].databaseName)
		require.Equal(t, "public_result", tips[0].tableName)
		require.Equal(t, refs[0].OriginViews, tips[0].originViews)
		if len(nodes) != 0 {
			require.Len(t, tips, 2)
			require.Equal(t, "another", tips[1].tableName)
		} else {
			require.Len(t, tips, 1)
		}
		require.True(t, queryPublicationPlanIsDynamic(p))
		require.True(t, shouldRebuildPreparePlan(false, p))
		require.False(t, shouldCachePrepareCompile(p))
	}

	bad := plan2.DeepCopyNode(source)
	bad.ObjRef.PubInfo.TenantId = 99
	p := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{QueryPublicationReferences: refs, Nodes: []*plan.Node{bad}}}}
	err := validateQueryPublicationPlan(p)
	require.ErrorContains(t, err, "invalid query publication scan")
}

func TestQueryPublicationCatalogScopeDecoding(t *testing.T) {
	ctx := context.Background()
	encoded, err := json.Marshal(pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "fddc9123-3f05-4c09-a397-39dfa4413731", SQL: "select a from t",
		Sources: []pubsub.QueryPublicationSource{{Name: "t", LogicalID: 1}},
		Columns: []pubsub.QueryPublicationColumn{{Name: "a"}},
	})
	require.NoError(t, err)
	cases := []struct {
		name            string
		scope           uint8
		all, definition any
		tables          string
		invalid, query  bool
	}{
		{name: "legacy all", tables: "*", all: true},
		{name: "legacy empty", all: false},
		{name: "query", scope: 1, all: false, definition: string(encoded), query: true},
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
		copied := plan2.DeepCopyPlan(metadata)
		require.True(t, queryPublicationPlanIsDynamic(copied))
		require.True(t, shouldRebuildPreparePlan(false, copied))
		require.False(t, shouldCachePrepareCompile(copied))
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
			sql := fmt.Sprintf(getPubInfoSql, 4) + " and pub_name = 'export' for update"
			bh := &backgroundExecTest{sql2result: map[string]ExecResult{sql: rs}}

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

func TestQueryPublicationDropCleansSourceDirectory(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 4)
	raw, err := pubsub.EncodeQueryPublication(&pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "01234567-89ab-cdef-0123-456789abcdef", SQL: "select 1",
		Sources: []pubsub.QueryPublicationSource{
			{Name: "right_source", LogicalID: 14, PhysicalID: 99},
			{Name: "left_source", LogicalID: 13, PhysicalID: 55},
		},
		Columns: []pubsub.QueryPublicationColumn{{Name: "result"}},
	})
	require.NoError(t, err)
	const table = "delete from mo_task.mo_query_publication_sources where account_id=4"
	for _, tc := range []struct {
		name, definition string
		expected         []string
	}{
		{name: "join", definition: string(raw), expected: []string{
			table + " and database_id=51 and logical_id=13 and pub_name='export'",
			table + " and database_id=51 and logical_id=14 and pub_name='export'",
		}},
		{name: "corrupt catalog row", definition: "{", expected: []string{table + " and pub_name='export'"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := []any{int32(4), "publisher", "export", "sales", uint64(51), "", "subscriber", "now",
				nil, uint32(0), uint32(1), "", false, uint8(1), tc.definition}
			read := fmt.Sprintf(getPubInfoSql, 4) + " and pub_name = 'export'"
			drop := "delete from mo_catalog.mo_pubs where account_id = 4 and pub_name = 'export';"
			checkAccountName := "select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = 'account_name'"
			subs := getSubsSql + " and pub_account_name = 'publisher' and pub_name = 'export'"
			bh := &backgroundExecTest{sql2result: map[string]ExecResult{
				subs:                 &MysqlResultSet{},
				checkAccountName:     &MysqlResultSet{Data: [][]any{{int32(1)}}},
				read:                 &MysqlResultSet{Columns: make([]Column, len(row)), Data: [][]any{row}},
				read + " for update": &MysqlResultSet{Columns: make([]Column, len(row)), Data: [][]any{row}},
			}}
			require.NoError(t, dropPublication(ctx, bh, false, "publisher", "export"))
			require.Equal(t, []string{checkAccountName, read, read + " for update", drop}, bh.executedSQLs[:4])
			require.Equal(t, tc.expected, bh.executedSQLs[4:4+len(tc.expected)])
			for _, account := range bh.executionAccountIDs {
				require.Equal(t, uint32(catalog.System_Account), account)
			}
		})
	}
}

func TestQueryPublicationUsesAuthorSessionSettings(t *testing.T) {
	owner := newValidateSession(t)
	owner.sesSysVars = &SystemVariables{mp: map[string]interface{}{
		"lower_case_table_names": int64(0), "sql_mode": "NO_UNSIGNED_SUBTRACTION", "div_precision_increment": int64(8),
	}}
	back := &backSession{}
	back.upstream = owner
	backgroundLower, err := back.GetSessionSysVar("lower_case_table_names")
	require.NoError(t, err)
	require.Equal(t, int64(1), backgroundLower)

	lower, mode, precision := queryPublicationAuthorSettings(back)
	require.Equal(t, int64(0), lower)
	require.Equal(t, "NO_UNSIGNED_SUBTRACTION", mode)
	require.Equal(t, int32(8), precision)

	lower, mode, precision = queryPublicationAuthorSettings(nil)
	require.Equal(t, int64(1), lower)
	require.Empty(t, mode)
	require.Equal(t, int32(4), precision)
}

func TestQueryPublicationSubscriberBroadSelectScope(t *testing.T) {
	ses := newValidateSession(t)
	ses.SetTenantInfo(&TenantInfo{Tenant: "reader", User: "analyst", TenantID: 3, UserID: 4, DefaultRoleID: 5})
	roles := &btree.Set[int64]{}
	roles.Insert(5)
	shared := privilegeTips{typ: PrivilegeTypeSelect, objType: objectTypeTable, databaseName: "sub", tableName: "export", queryPublication: true}
	local := privilegeTips{typ: PrivilegeTypeSelect, objType: objectTypeTable, databaseName: "local", tableName: "source"}
	for _, test := range []struct {
		name  string
		tips  privilegeTipsArray
		level privilegeLevelType
		want  bool
	}{
		{"database grant covers export", privilegeTipsArray{shared}, privilegeLevelDatabaseStar, true},
		{"table grant cannot name the export", privilegeTipsArray{shared}, privilegeLevelDatabaseTable, false},
		{"database grant leaves local source independent", privilegeTipsArray{shared, local}, privilegeLevelDatabaseStar, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			for _, tip := range test.tips {
				for _, kind := range []PrivilegeType{PrivilegeTypeSelect, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership} {
					entry := privilegeEntriesMap[kind]
					entry.databaseName, entry.tableName = tip.databaseName, tip.tableName
					levels, err := getPrivilegeLevelsOfObjectType(t.Context(), objectTypeTable)
					require.NoError(t, err)
					for _, level := range levels {
						sql, err := getSqlForPrivilege2(t.Context(), ses, 5, entry, level)
						require.NoError(t, err)
						bh.sql2result[sql] = newMrsForRestoreStringRows([]string{"privilege"}, nil)
					}
				}
			}
			entry := privilegeEntriesMap[PrivilegeTypeSelect]
			entry.databaseName, entry.tableName = shared.databaseName, shared.tableName
			sql, err := getSqlForPrivilege2(t.Context(), ses, 5, entry, test.level)
			require.NoError(t, err)
			bh.sql2result[sql] = newMrsForRestoreStringRows([]string{"privilege"}, [][]interface{}{{int64(PrivilegeTypeSelect)}})
			priv := &privilege{objType: objectTypeTable}
			convertPrivilegeTipsToPrivilege(priv, test.tips)
			allowed, _, err := determineRoleSetHasPrivilegeSet(t.Context(), bh, ses, roles, priv, false, newCompoundPrivilegeChecks(priv))
			require.NoError(t, err)
			require.Equal(t, test.want, allowed)
		})
	}
}

func TestQueryPublicationResultWireMetadata(t *testing.T) {
	members, encoding, err := types.EncodeEnumMembers([]string{"ready", "paused", "孤,帆"})
	require.NoError(t, err)
	enum := &plan.Type{Id: int32(types.T_enum), Enumvalues: members, EnumEncoding: encoding}
	set := &plan.Type{Id: int32(types.T_uint64), Enumvalues: "yes,no"}
	emptySet := &plan.Type{Id: int32(types.T_uint64), EnumCollation: types.EnumCollationUTF8Bin}
	for _, tc := range []struct {
		name     string
		typ      plan.Type
		meta     *plan.QueryPublicationColumnMetadata
		wireType defines.MysqlType
		flags    uint32
		size     uint32
	}{
		{"enum", plan.Type{Id: int32(types.T_varchar), NotNullable: true}, &plan.QueryPublicationColumnMetadata{DeclaredType: enum, Charset: 3}, defines.MYSQL_TYPE_STRING, defines.ENUM_FLAG | defines.NOT_NULL_FLAG, 24},
		{"set", plan.Type{Id: int32(types.T_varchar)}, &plan.QueryPublicationColumnMetadata{DeclaredType: set, Charset: 3}, defines.MYSQL_TYPE_STRING, defines.SET_FLAG, 24},
		{"empty set member", plan.Type{Id: int32(types.T_varchar)}, &plan.QueryPublicationColumnMetadata{DeclaredType: emptySet, Charset: 2}, defines.MYSQL_TYPE_STRING, defines.SET_FLAG, 0},
		{"varchar", plan.Type{Id: int32(types.T_varchar), Width: 12}, &plan.QueryPublicationColumnMetadata{Width: 12}, defines.MYSQL_TYPE_VAR_STRING, 0, 36},
		{"year", plan.Type{Id: int32(types.T_year), NotNullable: true}, &plan.QueryPublicationColumnMetadata{}, defines.MYSQL_TYPE_YEAR, defines.NOT_NULL_FLAG | defines.UNSIGNED_FLAG | defines.ZEROFILL_FLAG, 4},
		{"ordinary", plan.Type{Id: int32(types.T_varchar), Width: 12, NotNullable: true}, nil, defines.MYSQL_TYPE_VAR_STRING, defines.NOT_NULL_FLAG | defines.MULTIPLE_KEY_FLAG, ^uint32(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			originType := tc.typ.Id
			if tc.meta != nil {
				originType = int32(types.T_enum)
			}
			c, err := resultMysqlColumn(t.Context(), &plan.ColDef{
				Name: "alias", OriginName: "exported", DbName: "subscription", TblName: "publication",
				Typ: tc.typ, QueryPublicationMetadata: tc.meta,
			}, &plan.Query{ResultOrigins: []plan.ResultColumnOrigin{{
				Schema: "physical_db", Table: "physical_table", Alias: "local_alias", Column: "physical_column",
				TypeId: originType, MultipleKey: true,
			}}}, 0)
			require.NoError(t, err)
			require.Equal(t, tc.wireType, c.ColumnType())
			require.Equal(t, tc.size, c.Length())
			require.Equal(t, uint16(tc.flags), c.Flag())
			if tc.meta == nil {
				require.Equal(t, "physical_column", c.OrgName())
				require.Equal(t, "physical_table", c.OrgTable())
				require.Equal(t, "physical_db", c.Schema())
				require.Equal(t, "local_alias", c.Table())
			} else {
				require.Equal(t, "exported", c.OrgName())
				require.Equal(t, "publication", c.OrgTable())
				require.Equal(t, "subscription", c.Schema())
				require.Equal(t, "publication", c.Table())
			}
		})
	}
}

type queryPublicationMetadataTestExec struct {
	backgroundExecTest
	t           *testing.T
	read        func(context.Context, string) (ExecResult, error)
	checkSource func(context.Context, uint32, string, uint64, *pubsub.QueryPublicationDefinition) (bool, error)
	closes      int
}

func (e *queryPublicationMetadataTestExec) Exec(ctx context.Context, sql string) error {
	e.t.Helper()
	result, err := e.read(ctx, sql)
	if err != nil {
		return err
	}
	e.sql2result[sql] = result
	return e.backgroundExecTest.Exec(ctx, sql)
}

func (e *queryPublicationMetadataTestExec) Close() { e.closes++ }

func (e *queryPublicationMetadataTestExec) queryPublicationSourcesAvailable(
	ctx context.Context, publisher uint32, database string, databaseID uint64, definition *pubsub.QueryPublicationDefinition,
) (bool, error) {
	e.t.Helper()
	require.NotNil(e.t, e.checkSource, "unexpected lookup of publisher source")
	return e.checkSource(ctx, publisher, database, databaseID, definition)
}

func TestBackSessionOpenQueryPublicationMetadata(t *testing.T) {
	owner := &Session{}
	owner.SetFromRealUser(true)
	backSes := &backSession{}
	backSes.upstream = owner

	ctx := t.Context()
	cursor, err := backSes.OpenQueryPublicationMetadata(ctx, pubsub.QueryPublicationMetadataLookup{})
	require.ErrorContains(t, err, "no account id in context")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "%v", err)
	require.Nil(t, cursor)

	internalCtx := context.WithValue(ctx, defines.InternalExecutorKey{}, true)
	cursor, err = backSes.OpenQueryPublicationMetadata(internalCtx, pubsub.QueryPublicationMetadataLookup{})
	require.NoError(t, err)
	require.Nil(t, cursor)
}

func TestQueryPublicationMetadataCursorSkipsInvisibleAndInvalidRows(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 4)
	frozen := pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "0cb30205-6369-40e9-a847-45ac784c0d5b", SQL: "select a as exported from t",
		Sources: []pubsub.QueryPublicationSource{{Name: "t", LogicalID: 1, PhysicalID: 10}},
		Columns: []pubsub.QueryPublicationColumn{{Name: "exported"}},
	}
	definition, err := json.Marshal(frozen)
	require.NoError(t, err)
	frozen.Sources[0].PhysicalID = 20
	remapped, err := json.Marshal(frozen)
	require.NoError(t, err)
	hidden := []any{"hidden", "private", string(definition), uint64(2), uint64(8), uint64(11), "source"}
	bad := []any{"bad", "result", "invalid JSON", uint64(3), uint64(8), uint64(11), "source"}
	different := []any{"stale", "result", string(definition), uint64(4), uint64(8), uint64(11), "source"}
	allowed := []any{"shared", "result", string(remapped), uint64(5), uint64(8), uint64(11), "source"}
	dropped := []any{"unavailable", "result", string(remapped), uint64(6), uint64(8), uint64(11), "source"}
	checkSource := func(physicalID uint64) func(context.Context, uint32, string, uint64, *pubsub.QueryPublicationDefinition) (bool, error) {
		return func(_ context.Context, publisher uint32, database string, databaseID uint64, def *pubsub.QueryPublicationDefinition) (bool, error) {
			require.Equal(t, uint32(11), publisher)
			require.Equal(t, uint64(8), databaseID)
			require.Equal(t, "source", database)
			return def.Sources[0].PhysicalID == physicalID, nil
		}
	}

	auth := &queryPublicationMetadataTestExec{t: t, checkSource: checkSource(20), read: func(ctx context.Context, query string) (ExecResult, error) {
		account, err := defines.GetAccountId(ctx)
		require.NoError(t, err)
		switch {
		case strings.Contains(query, "d.dat_id>0"):
			require.Equal(t, uint32(0), account)
			return &MysqlResultSet{Columns: make([]Column, 7), Data: [][]any{hidden}}, nil
		case strings.Contains(query, "d.dat_id>2"):
			require.Equal(t, uint32(0), account)
			return &MysqlResultSet{Columns: make([]Column, 7), Data: [][]any{bad, different, allowed, dropped}}, nil
		case strings.Contains(query, "d.dat_id>6"):
			return &MysqlResultSet{}, nil
		case strings.Contains(query, "'hidden'"):
			require.Equal(t, uint32(4), account)
			return &MysqlResultSet{}, nil
		case strings.Contains(query, "'bad','stale','shared','unavailable'"):
			require.Equal(t, uint32(4), account)
			return &MysqlResultSet{Columns: make([]Column, 1), Data: [][]any{{"bad"}, {"stale"}, {"shared"}, {"unavailable"}}}, nil
		default:
			t.Fatalf("unexpected authorization query %s", query)
			return nil, nil
		}
	}}
	data := &queryPublicationMetadataTestExec{t: t, checkSource: checkSource(10), read: func(_ context.Context, query string) (ExecResult, error) {
		require.Contains(t, query, "d.dat_id in (3,4,5,6)")
		changed := append([]any(nil), different...)
		changed[4] = uint64(9)
		before := append([]any(nil), allowed...)
		before[2] = string(definition)
		return &MysqlResultSet{Columns: make([]Column, 7), Data: [][]any{bad, changed, before, dropped}}, nil
	}}
	auth.init()
	data.init()
	c := &queryPublicationMetadataCursor{authority: auth, data: data, account: 4}
	page, err := c.Next(ctx)
	require.NoError(t, err)
	require.Equal(t, []pubsub.QueryPublicationMetadata{{
		Database: "shared", Name: "result", Columns: []pubsub.QueryPublicationColumn{{Name: "exported"}},
	}}, page)
	page, err = c.Next(ctx)
	require.NoError(t, err)
	require.Empty(t, page)
	require.Len(t, data.executedSQLs, 1)
	require.Len(t, auth.executedSQLs, 5)
	// A storage error aborts the page instead of looking like a hidden row.
	c.start = 0
	data.checkSource = func(context.Context, uint32, string, uint64, *pubsub.QueryPublicationDefinition) (bool, error) {
		return false, io.ErrUnexpectedEOF
	}
	page, err = c.Next(ctx)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Empty(t, page)
	c.Close()
	c.Close()
	require.Equal(t, 1, auth.closes)
	require.Equal(t, 1, data.closes)
}

func TestQueryPublicationMetadataCursorAppliesCatalogKeys(t *testing.T) {
	db, name := "subs'\\db", ""
	for _, tc := range []struct {
		name   string
		lookup pubsub.QueryPublicationMetadataLookup
	}{
		{"database", pubsub.QueryPublicationMetadataLookup{Database: &db}},
		{"name", pubsub.QueryPublicationMetadataLookup{Name: &name}},
		{"both", pubsub.QueryPublicationMetadataLookup{Database: &db, Name: &name}},
		{"unconstrained", pubsub.QueryPublicationMetadataLookup{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(query string) {
				if tc.lookup.Database != nil {
					require.Contains(t, query, `and d.datname='subs''\\db' and s.sub_name='subs''\\db'`)
				} else {
					// Match literal comparisons; the catalog joins also
					// compare names between their two input relations.
					require.NotContains(t, query, "and d.datname='")
					require.NotContains(t, query, "and s.sub_name='")
				}
				if tc.lookup.Name != nil {
					require.Contains(t, query, "and p.pub_name=''")
				} else {
					require.NotContains(t, query, "and p.pub_name='")
				}
			}
			row := &MysqlResultSet{Columns: make([]Column, 7), Data: [][]any{{db, name, "ignored invalid definition", uint64(2), uint64(5), uint64(11), "source"}}}
			auth := &queryPublicationMetadataTestExec{t: t, read: func(_ context.Context, query string) (ExecResult, error) {
				switch {
				case strings.Contains(query, "d.dat_id>0"):
					check(query)
					require.Contains(t, query, "order by d.dat_id limit 128")
					return row, nil
				case strings.Contains(query, "d.dat_id>2"):
					check(query)
					return &MysqlResultSet{}, nil
				default:
					return &MysqlResultSet{Columns: make([]Column, 1), Data: [][]any{{db}}}, nil
				}
			}}
			data := &queryPublicationMetadataTestExec{t: t, read: func(_ context.Context, query string) (ExecResult, error) {
				check(query)
				require.Contains(t, query, "d.dat_id in (2)")
				return row, nil
			}}
			auth.init()
			data.init()
			c := &queryPublicationMetadataCursor{authority: auth, data: data, account: 4, lookup: tc.lookup}
			defer c.Close()
			page, err := c.Next(defines.AttachAccountId(t.Context(), 4))
			require.NoError(t, err)
			require.Empty(t, page)
			require.Len(t, auth.executedSQLs, 3)
			require.Len(t, data.executedSQLs, 1)
		})
	}
}

func TestQueryPublicationMetadataCursorRejectsMalformedColumns(t *testing.T) {
	for i := range 7 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			auth := &queryPublicationMetadataTestExec{t: t, read: func(_ context.Context, query string) (ExecResult, error) {
				require.Contains(t, query, "d.dat_id>0")
				columns := []any{"sub", "export", "definition", uint64(2), uint64(5), uint64(11), "source"}
				columns[i] = struct{}{}
				return &MysqlResultSet{Columns: make([]Column, 7), Data: [][]any{columns}}, nil
			}}
			auth.init()
			c := &queryPublicationMetadataCursor{authority: auth, account: 4}
			defer c.Close()
			page, err := c.Next(t.Context())
			require.Error(t, err)
			require.Empty(t, page)
		})
	}
}

func TestPhysicalQueryPublicationScopesFailClosed(t *testing.T) {
	for _, tc := range []struct {
		name string
		line []any
		code uint16
	}{
		{"historical layout", []any{"existing tables"}, 0},
		{"table list", []any{"existing tables", uint8(0), nil}, 0},
		{"query result", []any{"", uint8(1), "definition"}, moerr.ErrNotSupported},
		{"unknown future scope", []any{"", uint8(99), nil}, moerr.ErrNotSupported},
		{"table scope with a definition", []any{"", uint8(0), "definition"}, moerr.ErrNotSupported},
		{"non-numeric scope", []any{"", "unreadable", nil}, moerr.ErrNotSupported},
		{"partial catalog projection", []any{"", uint8(0)}, moerr.ErrInvalidInput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := &MysqlResultSet{Columns: make([]Column, len(tc.line)), Data: [][]any{tc.line}}
			err := rejectPhysicalQueryPublication(t.Context(), result, 1)
			if tc.code == 0 {
				require.NoError(t, err)
			} else {
				require.True(t, moerr.IsMoErrCode(err, tc.code), "%v", err)
			}
		})
	}
}

func TestPublishedViewSubscriptionUsesDataTableMapping(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 4)
	ses := newValidateSession(t)
	ses.SetTenantInfo(&TenantInfo{Tenant: "reader", TenantID: 4})
	sub := &pubsub.SubInfo{SubName: "local", SubAccountId: 4, PubAccountId: 5, PubAccountName: "publisher", PubName: "published", PubDbName: "source", PubTables: "view_a,unrelated"}
	accountSQL, err := getSqlForAccountIdAndStatus(ctx, sub.PubAccountName, true)
	require.NoError(t, err)
	reader := func(tables, members string) *queryPublicationMetadataTestExec {
		exec := &queryPublicationMetadataTestExec{t: t, read: func(_ context.Context, query string) (ExecResult, error) {
			var row []any
			switch {
			case strings.Contains(query, "where account_id = 0 and att_database"):
				row = []any{1}
			case query == accountSQL:
				row = []any{int64(5), "open"}
			case strings.Contains(query, "from mo_catalog.mo_pubs"):
				row = []any{int32(5), "publisher", "published", "source", uint64(20), tables, members, "now",
					nil, uint32(0), uint32(1), "", false, uint8(pubsub.PublicationScopeTables), nil}
			default:
				t.Fatalf("unexpected catalog query %s", query)
			}
			return &MysqlResultSet{Columns: make([]Column, len(row)), Data: [][]any{row}}, nil
		}}
		exec.init()
		return exec
	}
	data := reader(sub.PubTables, "reader")
	authority := reader("view_a", "reader")
	meta, err := queryPublicationSubscriptionAtStatement(ctx, ses, sub, data, authority, nil, true)
	require.NoError(t, err)
	require.Equal(t, "view_a,unrelated", meta.GetTables())

	var source uint64
	meta, err = queryPublicationSubscriptionAtStatement(ctx, ses, sub, data, authority, &source, false)
	require.NoError(t, err)
	require.Equal(t, "view_a", meta.GetTables())
	require.Equal(t, uint64(20), source)

	meta, err = queryPublicationSubscriptionAtStatement(ctx, ses, sub, data, reader("view_a", "another"), nil, true)
	require.ErrorContains(t, err, "the account reader is not allowed")
	require.Nil(t, meta)
}

func TestQueryPublicationAuthorizationMatchesDataAndCurrentCatalog(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 0)
	ses := newValidateSession(t)
	ses.SetTenantInfo(&TenantInfo{Tenant: "reader", User: "analyst", TenantID: 4, UserID: 8, DefaultRoleID: 5})
	encode := func(id string, physical uint64, sequence uint32) string {
		t.Helper()
		result, err := json.Marshal(pubsub.QueryPublicationDefinition{
			Version: pubsub.QueryPublicationVersion, ID: id, SQL: "select a as exported from t",
			Sources: []pubsub.QueryPublicationSource{{
				Name: "t", LogicalID: 1, PhysicalID: physical, Columns: []pubsub.QueryPublicationColumn{{Name: "a", Sequence: sequence}},
			}},
			Columns: []pubsub.QueryPublicationColumn{{Name: "exported"}},
		})
		require.NoError(t, err)
		return string(result)
	}
	const publicationID = "0cb30205-6369-40e9-a847-45ac784c0d5b"
	expected := encode(publicationID, 101, 4)
	remapped := encode(publicationID, 100, 9)
	replacement := encode("0cb30205-6369-40e9-a847-45ac784c0d5c", 100, 9)
	invalid := encode(publicationID, 102, pubsub.InvalidQueryPublicationColumn)
	sub := pubsub.SubInfo{
		SubAccountId: 4, SubName: "local", PubAccountId: 5, PubAccountName: "publisher", PubName: "published",
		Status: pubsub.SubStatusNormal, PubDbName: "source",
	}
	accountSQL, err := getSqlForAccountIdAndStatus(ctx, sub.PubAccountName, true)
	require.NoError(t, err)
	dbSQL, err := getSqlForGetDbIdAndType(ctx, sub.SubName, true, 4)
	require.NoError(t, err)
	for _, tc := range []struct {
		name                string
		dataDefinition      string
		authorityDefinition string
		dataID              uint64
		status              pubsub.SubStatus
		sourceAvailable     bool
		wantErr             bool
		sourceErr           error
	}{
		{"matched authorization and data", expected, expected, 12, pubsub.SubStatusNormal, true, false, nil},
		{"remapped source binds prior physical table and column", remapped, expected, 12, pubsub.SubStatusNormal, true, false, nil},
		{"replaced publication", replacement, expected, 12, pubsub.SubStatusNormal, true, true, nil},
		{"recreated local subscription", expected, expected, 11, pubsub.SubStatusNormal, true, true, nil},
		{"revoked local subscription", remapped, expected, 12, pubsub.SubStatusNotAuthorized, true, true, nil},
		{"invalidated current column", remapped, invalid, 12, pubsub.SubStatusNormal, true, true, nil},
		{"dropped or replaced current source", remapped, expected, 12, pubsub.SubStatusNormal, false, true, nil},
		{"source lookup I/O failure", expected, expected, 12, pubsub.SubStatusNormal, false, true, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := func(isAuthority bool) *queryPublicationMetadataTestExec {
				result := &queryPublicationMetadataTestExec{t: t, checkSource: func(_ context.Context, publisher uint32, database string, databaseID uint64, definition *pubsub.QueryPublicationDefinition) (bool, error) {
					require.True(t, isAuthority)
					require.Equal(t, uint32(5), publisher)
					require.Equal(t, "source", database)
					require.Equal(t, uint64(20), databaseID)
					require.Equal(t, uint64(101), definition.Sources[0].PhysicalID)
					return tc.sourceAvailable, tc.sourceErr
				}, read: func(_ context.Context, query string) (ExecResult, error) {
					switch {
					case strings.Contains(query, "where account_id = 0 and att_database"):
						return &MysqlResultSet{Columns: make([]Column, 1), Data: [][]any{{1}}}, nil
					case query == accountSQL:
						return &MysqlResultSet{Columns: make([]Column, 2), Data: [][]any{{int64(5), "open"}}}, nil
					case strings.Contains(query, "from mo_catalog.mo_pubs"):
						require.Contains(t, query, "pub_name = 'published'")
						raw := tc.authorityDefinition
						if !isAuthority {
							raw = tc.dataDefinition
						}
						row := []any{int32(5), "publisher", "published", "source", uint64(20), "", "reader", "now",
							nil, uint32(0), uint32(1), "", false, uint8(1), raw}
						return &MysqlResultSet{Columns: make([]Column, len(row)), Data: [][]any{row}}, nil
					case strings.Contains(query, "from mo_catalog.mo_subs"):
						require.True(t, isAuthority)
						require.Contains(t, query, "sub_account_id = 4")
						row := []any{int32(4), "reader", "local", "then", int32(5), "publisher", "published", "source", "", "then", "", int64(tc.status)}
						return &MysqlResultSet{Columns: make([]Column, len(row)), Data: [][]any{row}}, nil
					case query == dbSQL:
						id := uint64(12)
						if !isAuthority {
							id = tc.dataID
						}
						return &MysqlResultSet{Columns: make([]Column, 2), Data: [][]any{{id, "subscription"}}}, nil
					default:
						t.Fatalf("unexpected catalog query %s", query)
						return nil, nil
					}
				}}
				result.init()
				return result
			}
			got, err := queryPublicationSubscriptionAtStatement(ctx, ses, &sub, fake(false), fake(true), nil, false)
			if tc.sourceErr != nil {
				require.ErrorIs(t, err, tc.sourceErr)
				require.Nil(t, got)
			} else if tc.wantErr {
				require.ErrorContains(t, err, "query publication result published is unavailable")
				require.Nil(t, got)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.dataDefinition, got.GetQueryDefinition())
				require.Equal(t, uint64(20), got.GetQueryDatabaseId())
			}
		})
	}
}

type queryPublicationAccountLockTestExec struct {
	*queryPublicationMetadataTestExec
	affectedRows int64
	service      string
}

func (e *queryPublicationAccountLockTestExec) Service() string { return e.service }

func (e *queryPublicationAccountLockTestExec) GetLastAffectedRows() int64 { return e.affectedRows }
func (e *queryPublicationAccountLockTestExec) SetLastAffectedRows(rows int64) {
	e.affectedRows = rows
}

type queryPublicationWrappedExec struct {
	BackgroundExec
	beforeExec func(context.Context, string)
}

func (e *queryPublicationWrappedExec) UnwrapBackgroundExec() BackgroundExec {
	return e.BackgroundExec
}

func (e *queryPublicationWrappedExec) Exec(ctx context.Context, sql string) error {
	e.beforeExec(ctx, sql)
	return e.BackgroundExec.Exec(ctx, sql)
}

func TestQueryPublicationWrappedExecutorUsesNativeCatalog(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(t.Context(), 4)
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	historicalTxn := mock_frontend.NewMockTxnOperator(ctrl)
	storage := mock_frontend.NewMockEngine(ctrl)
	database := mock_frontend.NewMockDatabase(ctrl)
	publications := mock_frontend.NewMockRelation(ctrl)
	back := &backExec{backSes: &backSession{feSessionImpl: feSessionImpl{
		txnHandler: &TxnHandler{storage: storage, txnOp: txn},
	}}}
	wrapped := &queryPublicationWrappedExec{BackgroundExec: back}
	requireDatabaseAccount := func(want uint32) func(context.Context, string, TxnOperator) {
		return func(databaseCtx context.Context, _ string, _ TxnOperator) {
			got, err := defines.GetAccountId(databaseCtx)
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
	}

	ts := timestamp.Timestamp{PhysicalTime: 10}
	txn.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 15})
	txn.EXPECT().CloneSnapshotOp(ts).Return(historicalTxn)
	storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, historicalTxn).
		Do(requireDatabaseAccount(catalog.System_Account)).Return(database, nil)
	database.EXPECT().Relation(gomock.Any(), catalog.MO_PUBS, nil).Return(publications, nil)
	publications.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{Cols: []*plan.ColDef{
		{Name: "scope_kind"}, {Name: "query_definition"},
	}})
	scope, definition := publicationCatalogColumns(ctx, wrapped, ts.PhysicalTime)
	require.Equal(t, "scope_kind", scope)
	require.Equal(t, "query_definition", definition)

	source := queryPublicationRestoreSource{account: 4, db: "db", table: "t"}
	target := queryPublicationRestoreTarget{source: 4, target: 5, db: "db", table: "t"}
	ctx = trackQueryPublicationRestore(ctx)
	state := queryPublicationRestoreState(ctx)
	state.needed = map[queryPublicationRestoreSource]struct{}{source: {}}
	restored := mock_frontend.NewMockRelation(ctrl)
	storage.EXPECT().Database(gomock.Any(), target.db, txn).
		Do(requireDatabaseAccount(target.target)).Return(database, nil)
	database.EXPECT().Relation(gomock.Any(), target.table, nil).Return(restored, nil)
	restored.EXPECT().GetTableID(gomock.Any()).Return(uint64(101))
	require.NoError(t, recordQueryPublicationRestoreTable(ctx, wrapped, target.source, target.target, &tableInfo{
		dbName: target.db, tblName: target.table, relKind: catalog.SystemOrdinaryRel,
	}, nil))
	require.Equal(t, uint64(101), state.recreated[target])
}

func TestQueryPublicationWrappedExecutorPreservesPublisherLock(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 4)
	backend := &queryPublicationAccountLockTestExec{queryPublicationMetadataTestExec: &queryPublicationMetadataTestExec{t: t}}
	backend.init()
	writes := 0
	wrapped := &queryPublicationWrappedExec{BackgroundExec: backend, beforeExec: func(lockCtx context.Context, sql string) {
		account, err := defines.GetAccountId(lockCtx)
		require.NoError(t, err)
		require.Equal(t, uint32(catalog.System_Account), account)
		require.True(t, defines.ExactCatalogRows(lockCtx))
		require.Equal(t, pubsub.QueryPublicationPublisherLockSQL(4), sql)
		writes++
	}}
	for _, affected := range []int64{1, 0} {
		backend.read = func(context.Context, string) (ExecResult, error) {
			backend.affectedRows = affected
			return &MysqlResultSet{}, nil
		}
		err := lockQueryPublicationPublisher(ctx, wrapped, 4)
		if affected == 1 {
			require.NoError(t, err)
		} else {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "%v", err)
		}
	}
	require.Equal(t, 2, writes)
}

func TestQueryPublicationPublisherSharedLockChecksAccount(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 4)
	failure := errors.New("locking read failed")
	for _, tc := range []struct {
		name string
		rows [][]any
		err  error
	}{
		{name: "publisher", rows: [][]any{{int32(4)}}},
		{name: "missing publisher"},
		{name: "different publisher", rows: [][]any{{int32(5)}}},
		{name: "more than one result", rows: [][]any{{int32(4)}, {int32(5)}}},
		{name: "lock error", err: failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &queryPublicationMetadataTestExec{t: t}
			backend.init()
			backend.read = func(lockCtx context.Context, sql string) (ExecResult, error) {
				account, err := defines.GetAccountId(lockCtx)
				require.NoError(t, err)
				require.Equal(t, uint32(catalog.System_Account), account)
				require.True(t, defines.ExactCatalogRows(lockCtx))
				require.Equal(t, "select account_id from mo_catalog.mo_account where account_id=4 for share", sql)
				return &MysqlResultSet{Columns: make([]Column, 1), Data: tc.rows}, tc.err
			}
			err := lockQueryPublicationPublisherShared(ctx, backend, 4)
			switch tc.name {
			case "publisher":
				require.NoError(t, err)
			case "lock error":
				require.ErrorIs(t, err, failure)
			default:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "%v", err)
			}
		})
	}
}

func TestQueryPublicationLocksPublisherInAccountOrder(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 4)
	for _, publisher := range []uint32{2, 4} {
		other := int32(6) - int32(publisher)
		backend := &queryPublicationAccountLockTestExec{queryPublicationMetadataTestExec: &queryPublicationMetadataTestExec{t: t}}
		backend.read = func(ctx context.Context, sql string) (ExecResult, error) {
			account, err := defines.GetAccountId(ctx)
			require.NoError(t, err)
			require.Equal(t, uint32(0), account)
			require.True(t, defines.ExactCatalogRows(ctx))
			if strings.HasPrefix(sql, "update ") {
				backend.SetLastAffectedRows(1)
				return &MysqlResultSet{}, nil
			}
			return &MysqlResultSet{Columns: make([]Column, 1), Data: [][]any{{other}}}, nil
		}
		backend.init()
		require.NoError(t, lockPublicationAccounts(ctx, backend, map[int32]*pubsub.AccountInfo{other: {Id: other}}, false, &publisher))
		shared := fmt.Sprintf("select account_id from mo_catalog.mo_account where account_id in (%d) for share", other)
		exclusive := pubsub.QueryPublicationPublisherLockSQL(publisher)
		if publisher == 2 {
			require.Equal(t, []string{exclusive, shared}, backend.executedSQLs)
		} else {
			require.Equal(t, []string{shared, exclusive}, backend.executedSQLs)
		}
	}
}

func TestQueryPublicationRestoreLocksTargetBeforeCatalogChanges(t *testing.T) {
	ctx := trackQueryPublicationRestore(defines.AttachAccountId(t.Context(), catalog.System_Account))
	state := queryPublicationRestoreState(ctx)
	state.publications = []*pubsub.PubInfo{
		{PubAccountId: 1, SubAccountsStr: "lower,higher"},
	}
	backend := &queryPublicationAccountLockTestExec{queryPublicationMetadataTestExec: &queryPublicationMetadataTestExec{t: t}}
	backend.init()
	backend.read = func(ctx context.Context, sql string) (ExecResult, error) {
		account, err := defines.GetAccountId(ctx)
		require.NoError(t, err)
		require.Equal(t, uint32(catalog.System_Account), account)
		if sql == getAccountIdNamesSql {
			return newMrsForGetAllAccounts([][]any{
				{int64(7), "higher", "open", uint64(1), nil},
				{int64(2), "lower", "open", uint64(1), nil},
				{int64(4), "target", "open", uint64(1), nil},
			}), nil
		}
		require.True(t, defines.ExactCatalogRows(ctx))
		backend.SetLastAffectedRows(1)
		return &MysqlResultSet{Columns: make([]Column, 1), Data: [][]any{{int64(1)}}}, nil
	}
	restoring, err := lockQueryPublicationRestoreTarget(ctx, backend, 4)
	require.NoError(t, err)
	require.Equal(t, []string{
		getAccountIdNamesSql,
		"select account_id from mo_catalog.mo_account where account_id in (2) for share",
		pubsub.QueryPublicationPublisherLockSQL(4),
		"select account_id from mo_catalog.mo_account where account_id in (7) for share",
	}, backend.executedSQLs)
	require.True(t, defines.QueryPublicationPublisherLocked(defines.AttachAccountId(restoring, 4), 4))
	require.False(t, defines.QueryPublicationPublisherLocked(restoring, 1))
	require.False(t, defines.QueryPublicationPublisherLocked(restoring, 2))
	require.False(t, defines.QueryPublicationPublisherLocked(ctx, 4))
	again, err := lockQueryPublicationRestoreTarget(restoring, backend, 4)
	require.NoError(t, err)
	require.Equal(t, restoring, again)
	require.Len(t, backend.executedSQLs, 4)
}

func TestAccountRestoreReservesMixedPublicationRecipients(t *testing.T) {
	const (
		target                  = uint32(4)
		ts                      = int64(1234)
		historicalPublisherPubs = getAllPubInfoSql + " {MO_TS = 1234} where account_id = 4 order by pub_name"
		historicalDB            = "select datname from mo_catalog.mo_database {MO_TS = 1234} where account_id = 4 and dat_id = 11 and datname = 'd'"
		lowerIdentity           = "select account_id from mo_catalog.mo_account {MO_TS = 1234} where account_name = 'lower'"
		higherIdentity          = "select account_id from mo_catalog.mo_account {MO_TS = 1234} where account_name = 'higher'"
	)
	definition, err := pubsub.EncodeQueryPublication(&pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "fddc9123-3f05-4c09-a397-39dfa4413731",
		SQL:     "select id from t",
		Sources: []pubsub.QueryPublicationSource{{Name: "t", LogicalID: 11}},
		Columns: []pubsub.QueryPublicationColumn{{Name: "id", Type: plan.Type{Id: int32(types.T_int64)}}},
	})
	require.NoError(t, err)

	for _, tc := range []struct {
		name               string
		allAccounts        bool
		lowerHistoricalID  int64
		historicalDBExists bool
		invalidScope       bool
		wantError          string
	}{
		{name: "explicit grants", lowerHistoricalID: 2, historicalDBExists: true},
		{name: "dynamic grant", allAccounts: true, lowerHistoricalID: 2, historicalDBExists: true},
		{name: "dynamic grant still verifies explicit recipient", allAccounts: true, lowerHistoricalID: 1,
			historicalDBExists: true, wantError: "subscriber account lower identity changed"},
		{name: "query database outside account", lowerHistoricalID: 2,
			wantError: "historical database is outside the account restore"},
		{name: "invalid historical scope", lowerHistoricalID: 2, historicalDBExists: true,
			invalidScope: true, wantError: "invalid scope"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := trackQueryPublicationRestore(defines.AttachAccountId(t.Context(), target))
			backend := &queryPublicationAccountLockTestExec{queryPublicationMetadataTestExec: &queryPublicationMetadataTestExec{t: t}}
			backend.init()
			historical := [][]any{
				{int64(4), "owner", "all_databases", "*", uint64(0), "*", "lower", "2026-12-01", nil, uint64(1), uint64(2), "", true, pubsub.PublicationScopeTables, nil},
				{int64(4), "owner", "query", "d", uint64(11), "", "higher", "2026-12-01", nil, uint64(1), uint64(2), "", false, pubsub.PublicationScopeQuery, string(definition)},
			}
			if tc.allAccounts {
				historical = append([][]any{
					{int64(4), "owner", "all_accounts", "*", uint64(0), "*", pubsub.AccountAll, "2026-12-01", nil, uint64(1), uint64(2), "", true, pubsub.PublicationScopeTables, nil},
				}, historical...)
			}
			if tc.invalidScope {
				historical[1][14] = "corrupt"
			}
			if tc.historicalDBExists {
				backend.sql2result[historicalDB] = &MysqlResultSet{Columns: make([]Column, 1), Data: [][]any{{"d"}}}
			} else {
				backend.sql2result[historicalDB] = &MysqlResultSet{}
			}
			currentPublisherPubs := fmt.Sprintf(getPubInfoSql, target) + " order by update_time desc, created_time desc"
			publisherLock := pubsub.QueryPublicationPublisherLockSQL(target)
			lowerLock := "select account_id from mo_catalog.mo_account where account_id in (2) for share"
			higherLock := "select account_id from mo_catalog.mo_account where account_id in (7) for share"
			if tc.allAccounts {
				lowerLock = "select account_id from mo_catalog.mo_account where account_id in (1,2) for share"
			}
			backend.read = func(ctx context.Context, sql string) (ExecResult, error) {
				switch sql {
				case historicalPublisherPubs:
					return &MysqlResultSet{Columns: make([]Column, 15), Data: historical}, nil
				case getAccountIdNamesSql:
					return newMrsForGetAllAccounts([][]any{
						{int64(7), "higher", "open", uint64(1), nil},
						{int64(4), "owner", "open", uint64(1), nil},
						{int64(2), "lower", "open", uint64(1), nil},
						{int64(1), "other", "open", uint64(1), nil},
					}), nil
				case lowerIdentity:
					return &MysqlResultSet{Columns: make([]Column, 1), Data: [][]any{{tc.lowerHistoricalID}}}, nil
				case higherIdentity:
					return &MysqlResultSet{Columns: make([]Column, 1), Data: [][]any{{int64(7)}}}, nil
				case lowerLock:
					require.True(t, defines.ExactCatalogRows(ctx))
					rows := [][]any{{int64(2)}}
					if tc.allAccounts {
						rows = append([][]any{{int64(1)}}, rows...)
					}
					return &MysqlResultSet{Columns: make([]Column, 1), Data: rows}, nil
				case publisherLock:
					require.True(t, defines.ExactCatalogRows(ctx))
					backend.SetLastAffectedRows(1)
					return &MysqlResultSet{}, nil
				case higherLock:
					require.True(t, defines.ExactCatalogRows(ctx))
					return &MysqlResultSet{Columns: make([]Column, 1), Data: [][]any{{int64(7)}}}, nil
				case currentPublisherPubs:
					return &MysqlResultSet{}, nil
				default:
					t.Fatalf("unexpected catalog query %s", sql)
					return nil, nil
				}
			}

			restoreCtx, err := prepareAccountPublicationRestore(ctx, backend, target, target, ts)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.NotContains(t, backend.executedSQLs, publisherLock)
				require.NotContains(t, backend.executedSQLs, currentPublisherPubs)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []string{historicalPublisherPubs, getAccountIdNamesSql, lowerIdentity,
				historicalDB, higherIdentity, lowerLock, publisherLock, higherLock, currentPublisherPubs}, backend.executedSQLs)
			require.True(t, defines.QueryPublicationPublisherLocked(restoreCtx, target))
			state := queryPublicationRestoreState(restoreCtx)
			require.Equal(t, tc.allAccounts, state.accountRecipients[1] != nil)
			require.NotContains(t, state.accountRecipients, int32(target))
			require.Contains(t, state.accountRecipients, int32(2))
			require.Contains(t, state.accountRecipients, int32(7))
			require.Contains(t, state.needed, queryPublicationRestoreSource{account: target, db: "d", table: "t"})
		})
	}
}

func TestAccountRestoreAllPublicationChecksCurrentRecipients(t *testing.T) {
	const (
		target         = uint32(catalog.System_Account)
		ts             = int64(1234)
		historicalPubs = getAllPubInfoSql + " {MO_TS = 1234} where account_id = 0 order by pub_name"
		lowerIdentity  = "select account_id from mo_catalog.mo_account {MO_TS = 1234} where account_name = 'reader'"
	)

	for _, tc := range []struct {
		name                    string
		secondRecipientReserved bool
		secondRecipientAppears  bool
	}{
		{name: "same recipients"},
		{name: "new recipient requires retry", secondRecipientAppears: true},
		{name: "retry includes new recipient", secondRecipientReserved: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := trackQueryPublicationRestore(defines.AttachAccountId(t.Context(), target))
			backend := &queryPublicationAccountLockTestExec{queryPublicationMetadataTestExec: &queryPublicationMetadataTestExec{t: t}}
			backend.init()

			accountReads := 0
			var pubWrites, subWrites []string
			accountRows := [][]any{
				{int64(0), "sys", "open", uint64(1), nil},
				{int64(2), "reader", "open", uint64(1), nil},
			}
			shareIDs := []int32{2}
			shareRows := [][]any{{int64(2)}}
			if tc.secondRecipientReserved {
				shareIDs = append(shareIDs, 7)
				shareRows = append(shareRows, []any{int64(7)})
			}
			shareSQL := "select account_id from mo_catalog.mo_account where account_id in (" + pubsub.JoinAccountIds(shareIDs) + ") for share"
			backend.read = func(ctx context.Context, sql string) (ExecResult, error) {
				switch {
				case sql == historicalPubs:
					return &MysqlResultSet{Columns: make([]Column, 12), Data: [][]any{
						{int64(0), "sys", "p_all", "*", uint64(0), "*", pubsub.AccountAll, "2026-12-01", nil, uint64(1), uint64(2), ""},
						{int64(0), "sys", "p_named", "*", uint64(0), "*", "reader", "2026-12-01", nil, uint64(1), uint64(2), ""},
					}}, nil
				case sql == getAccountIdNamesSql:
					accountReads++
					rows := accountRows
					if tc.secondRecipientReserved || tc.secondRecipientAppears && accountReads > 1 {
						rows = append(rows, []any{int64(7), "new_reader", "open", uint64(1), nil})
					}
					return newMrsForGetAllAccounts(rows), nil
				case sql == lowerIdentity:
					return &MysqlResultSet{Columns: make([]Column, 1), Data: [][]any{{int64(2)}}}, nil
				case sql == pubsub.QueryPublicationPublisherLockSQL(target):
					require.Equal(t, 1, accountReads)
					backend.SetLastAffectedRows(1)
				case sql == shareSQL:
					require.Equal(t, 1, accountReads)
					require.True(t, defines.ExactCatalogRows(ctx))
					return &MysqlResultSet{Columns: make([]Column, 1), Data: shareRows}, nil
				case sql == fmt.Sprintf(getPubInfoSql, target)+" order by update_time desc, created_time desc":
				case strings.HasPrefix(sql, getSubsSql):
				case strings.HasPrefix(sql, "insert into mo_catalog.mo_pubs "):
					pubWrites = append(pubWrites, sql)
				case strings.HasPrefix(sql, "insert into mo_catalog.mo_subs "):
					subWrites = append(subWrites, sql)
				default:
					t.Fatalf("unexpected catalog query %s", sql)
				}
				return &MysqlResultSet{}, nil
			}

			restoreCtx, err := prepareAccountPublicationRestore(ctx, backend, target, target, ts)
			require.NoError(t, err)
			err = replayAccountPublications(restoreCtx, "", backend)
			if tc.secondRecipientAppears {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "%v", err)
				require.Equal(t, 2, accountReads)
				require.Empty(t, pubWrites)
				require.Empty(t, subWrites)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 3, accountReads)
			require.Len(t, pubWrites, 2)
			require.Len(t, subWrites, 2)
			require.Contains(t, subWrites[0], "(2, 'reader', 0, 'sys', 'p_all'")
			require.Equal(t, tc.secondRecipientReserved, strings.Contains(subWrites[0], "(7, 'new_reader', 0, 'sys', 'p_all'"))
			require.Contains(t, subWrites[1], "(2, 'reader', 0, 'sys', 'p_named'")
			require.NotContains(t, subWrites[1], "'new_reader'")
		})
	}
}

func TestQueryPublicationClusterRestoreLocksExistingTargetsInIDOrder(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
	for _, failAt := range []uint32{0, 3} {
		backend := &queryPublicationAccountLockTestExec{queryPublicationMetadataTestExec: &queryPublicationMetadataTestExec{t: t}}
		backend.init()
		backend.read = func(ctx context.Context, sql string) (ExecResult, error) {
			require.True(t, defines.ExactCatalogRows(ctx))
			backend.SetLastAffectedRows(1)
			if sql == pubsub.QueryPublicationPublisherLockSQL(failAt) && failAt != 0 {
				backend.SetLastAffectedRows(0)
			}
			return &MysqlResultSet{}, nil
		}
		restoring, err := lockQueryPublicationClusterRestore(ctx, backend, []accountRecord{
			{accountId: 9}, {accountId: 0}, {accountId: 3},
		}, nil, nil)
		want := []string{pubsub.QueryPublicationPublisherLockSQL(0), pubsub.QueryPublicationPublisherLockSQL(3)}
		if failAt == 0 {
			require.NoError(t, err)
			want = append(want, pubsub.QueryPublicationPublisherLockSQL(9))
			for _, id := range []uint32{0, 3, 9} {
				require.True(t, defines.QueryPublicationPublisherLocked(restoring, id))
			}
		} else {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry))
			require.False(t, defines.QueryPublicationPublisherLocked(restoring, 0))
		}
		require.Equal(t, want, backend.executedSQLs)
	}
}

type queryPublicationLockBudget struct{ lockservice.LockService }

func (queryPublicationLockBudget) GetConfig() lockservice.Config {
	return lockservice.Config{MaxLockRowCount: 1}
}

func TestQueryPublicationAccountAllUsesExactLockChunks(t *testing.T) {
	service := t.Name()
	InitServerLevelVars(service)
	setPu(service, &config.ParameterUnit{LockService: queryPublicationLockBudget{}})
	t.Cleanup(func() { serverVarsMap.Delete(service) })
	share := func(ids string) string {
		return "select account_id from mo_catalog.mo_account where account_id in (" + ids + ") for share"
	}
	ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
	sys, other := uint32(0), uint32(4)
	for _, tc := range []struct {
		name      string
		publisher *uint32
		expected  []string
	}{
		{"sys", &sys, []string{pubsub.QueryPublicationPublisherLockSQL(0), share("2"), share("6"), share("8")}},
		{"ordinary", &other, []string{share("2"), pubsub.QueryPublicationPublisherLockSQL(4), share("6"), share("8")}},
		{"physical", nil, []string{share("2,6,8")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &queryPublicationAccountLockTestExec{queryPublicationMetadataTestExec: &queryPublicationMetadataTestExec{t: t}, service: service}
			backend.init()
			backend.read = func(ctx context.Context, sql string) (ExecResult, error) {
				require.Equal(t, tc.publisher != nil, defines.ExactCatalogRows(ctx))
				if strings.HasPrefix(sql, "update ") {
					backend.SetLastAffectedRows(1)
					return &MysqlResultSet{}, nil
				}
				rows := make([][]any, strings.Count(sql, ",")+1)
				return &MysqlResultSet{Columns: make([]Column, 1), Data: rows}, nil
			}
			recipients := map[int32]*pubsub.AccountInfo{8: {Id: 8}, 2: {Id: 2}, 6: {Id: 6}}
			require.NoError(t, lockPublicationAccounts(ctx, backend, recipients, true, tc.publisher))
			require.Equal(t, tc.expected, backend.executedSQLs)
		})
	}
}

func TestQueryPublicationClusterRestoreLocksOnlyChangedNamesBeforeIDs(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
	backend := &queryPublicationAccountLockTestExec{queryPublicationMetadataTestExec: &queryPublicationMetadataTestExec{t: t}}
	backend.init()
	recreated := accountRecord{accountName: "middle", accountId: 1}
	dropped := []accountRecord{{accountName: "zebra", accountId: 7}, {accountName: "alpha", accountId: 9}}
	current := append([]accountRecord{{accountName: "untouched_name", accountId: 4}}, dropped...)
	check, err := getSqlForCheckTenant(ctx, recreated.accountName)
	require.NoError(t, err)
	names := []string{
		fmt.Sprintf(lockMoAccountNameFormat, "alpha"),
		fmt.Sprintf(lockMoAccountNameFormat, "middle"),
		fmt.Sprintf(lockMoAccountNameFormat, "zebra"),
		check,
	}
	for _, alreadyExists := range []bool{false, true} {
		backend.executedSQLs = nil
		backend.read = func(ctx context.Context, sql string) (ExecResult, error) {
			account, err := defines.GetAccountId(ctx)
			require.NoError(t, err)
			require.Equal(t, uint32(catalog.System_Account), account)
			if strings.HasPrefix(sql, "update ") {
				backend.SetLastAffectedRows(1)
			}
			result := &MysqlResultSet{}
			if sql == check && alreadyExists {
				result.Data = [][]any{{}}
			}
			return result, nil
		}
		restoring, err := lockQueryPublicationClusterRestore(ctx, backend, current, dropped, []accountRecord{recreated})
		if alreadyExists {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry))
			require.False(t, defines.QueryPublicationPublisherLocked(restoring, 4))
			require.Equal(t, names, backend.executedSQLs)
		} else {
			require.NoError(t, err)
			require.True(t, defines.QueryPublicationPublisherLocked(restoring, 4))
			require.Equal(t, append(names,
				pubsub.QueryPublicationPublisherLockSQL(4),
				pubsub.QueryPublicationPublisherLockSQL(7),
				pubsub.QueryPublicationPublisherLockSQL(9)), backend.executedSQLs)
		}
	}
}

func TestPITRRestoreReservesPhysicalPublicationRecipients(t *testing.T) {
	ctx := trackQueryPublicationRestore(defines.AttachAccountId(t.Context(), 4))
	const ts int64 = 1234
	target := uint32(4)
	historical := getAllPubInfoSql + " {MO_TS = 1234} where true and account_id = 4 and database_name = 'publishdb'"
	backend := &queryPublicationAccountLockTestExec{queryPublicationMetadataTestExec: &queryPublicationMetadataTestExec{t: t}}
	backend.init()
	backend.read = func(ctx context.Context, sql string) (ExecResult, error) {
		switch sql {
		case historical:
			return &MysqlResultSet{Columns: make([]Column, 12), Data: [][]any{
				{int64(4), "owner", "export", "publishdb", uint64(11), "*", "lower", "2026-12-01", nil, uint64(1), uint64(2), "saved"},
			}}, nil
		case getAccountIdNamesSql:
			return newMrsForGetAllAccounts([][]any{
				{int64(2), "lower", "open", uint64(1), nil},
				{int64(4), "owner", "open", uint64(1), nil},
			}), nil
		case "select account_id from mo_catalog.mo_account where account_id in (2) for share":
			require.True(t, defines.ExactCatalogRows(ctx))
			return &MysqlResultSet{Data: [][]any{{int64(2)}}}, nil
		default:
			require.Equal(t, pubsub.QueryPublicationPublisherLockSQL(4), sql)
			backend.SetLastAffectedRows(1)
			return &MysqlResultSet{}, nil
		}
	}
	require.NoError(t, loadPublicationRestoreDependencies(ctx, backend, ts, &target, "publishdb", true))
	state := queryPublicationRestoreState(ctx)
	require.Len(t, state.physicalPITR["publishdb"], 1)
	require.Equal(t, "export", state.physicalPITR["publishdb"][0].PubName)
	require.Empty(t, state.needed)
	restoring, err := lockQueryPublicationRestoreTarget(ctx, backend, target)
	require.NoError(t, err)
	require.NoError(t, replayScopedQueryPublications(restoring, backend, target))
	require.Equal(t, []string{
		historical, getAccountIdNamesSql,
		"select account_id from mo_catalog.mo_account where account_id in (2) for share",
		pubsub.QueryPublicationPublisherLockSQL(4),
	}, backend.executedSQLs)
}

func TestVerifyHistoricalQueryPublicationSources(t *testing.T) {
	readErr := fmt.Errorf("history read failed")
	catalogErr := moerr.NewNoSuchTableNoCtx("mo_catalog", "mo_tables")
	current := &plan.TableDef{TblId: 11, LogicalId: 10}
	replacement := &plan.TableDef{TblId: 21, LogicalId: 20}
	const validSequence uint32 = 3
	for _, test := range []struct {
		name             string
		logicalID        uint64
		physicalID       uint64
		sequence         uint32
		withoutColumns   bool
		table            *plan.TableDef
		lookupErr        error
		secondLookupErr  error
		wantLookups      []string
		wantInvalid      bool
		wantLost         bool
		wantError        error
		wantInvalidInput bool
	}{
		{
			name: "unchanged", logicalID: 10, physicalID: 11, sequence: validSequence,
			table: current, wantLookups: []string{"first", "second"},
		},
		{
			name: "persisted column marker", logicalID: 10, physicalID: 11,
			sequence: pubsub.InvalidQueryPublicationColumn, wantInvalid: true,
		},
		{
			name: "persisted table marker", logicalID: pubsub.InvalidQueryPublicationTable, physicalID: 11,
			withoutColumns: true, wantInvalid: true,
		},
		{
			name: "dropped table", logicalID: 10, physicalID: 11, withoutColumns: true,
			lookupErr: moerr.NewNoSuchTableNoCtx("db", "first"), wantLookups: []string{"first", "second"},
			wantInvalid: true, wantLost: true,
		},
		{
			name: "same name replacement", logicalID: 10, physicalID: 11, sequence: validSequence,
			table: replacement, wantLookups: []string{"first", "second"}, wantInvalid: true, wantLost: true,
		},
		{
			name: "physical identity changed", logicalID: 10, physicalID: 9, sequence: validSequence,
			table: current, wantLookups: []string{"first", "second"}, wantInvalid: true, wantLost: true,
		},
		{
			name: "read error after established drift", logicalID: 10, physicalID: 11, sequence: validSequence,
			table: replacement, secondLookupErr: readErr, wantLookups: []string{"first", "second"}, wantError: readErr,
		},
		{
			name: "catalog table missing", logicalID: 10, physicalID: 11, sequence: validSequence,
			lookupErr: catalogErr, wantLookups: []string{"first"}, wantError: catalogErr,
		},
		{
			name: "incomplete historical source", logicalID: 10, physicalID: 11, sequence: validSequence,
			wantLookups: []string{"first"}, wantInvalidInput: true,
		},
		{
			name: "corrupt frozen physical identity", logicalID: 10, sequence: validSequence,
			wantInvalidInput: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			first := pubsub.QueryPublicationSource{
				Name: "first", LogicalID: test.logicalID, PhysicalID: test.physicalID,
			}
			if !test.withoutColumns {
				first.Columns = []pubsub.QueryPublicationColumn{{Name: "a", Sequence: test.sequence}}
			}
			second := pubsub.QueryPublicationSource{Name: "second", LogicalID: 30, PhysicalID: 31}
			def := &pubsub.QueryPublicationDefinition{
				ID: "fddc9123-3f05-4c09-a397-39dfa4413731", SQL: "select 1 from first join second on true",
				Sources: []pubsub.QueryPublicationSource{first, second},
			}
			want := *def
			want.Sources = []pubsub.QueryPublicationSource{first, second}
			want.Sources[0].Columns = slices.Clone(first.Columns)
			var lookups []string
			invalid, lost, err := verifyHistoricalQueryPublicationSources(t.Context(), "db", def, func(name string) (*plan.ObjectRef, *plan.TableDef, error) {
				lookups = append(lookups, name)
				if name == second.Name {
					return &plan.ObjectRef{Obj: 31}, &plan.TableDef{TblId: 31, LogicalId: 30}, test.secondLookupErr
				}
				if test.table == nil {
					return nil, nil, test.lookupErr
				}
				return &plan.ObjectRef{Obj: int64(test.table.TblId)}, test.table, test.lookupErr
			})
			switch {
			case test.wantInvalidInput:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
			case test.wantError != nil:
				require.ErrorIs(t, err, test.wantError)
			default:
				require.NoError(t, err)
			}
			require.Equal(t, test.wantInvalid, invalid)
			if test.wantLost {
				require.NotNil(t, lost)
				require.Equal(t, first, *lost)
			} else {
				require.Nil(t, lost)
			}
			require.Equal(t, test.wantLookups, lookups)
			require.Equal(t, want, *def)
		})
	}
}

func TestQueryPublicationRestoreDefinitionAtCatalogLimit(t *testing.T) {
	for _, tc := range []struct {
		name       string
		projection string
		withColumn bool
	}{
		{name: "source without columns", projection: "1 as a"},
		{name: "referenced column", projection: "a", withColumn: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			column := pubsub.QueryPublicationColumn{Name: "a", Type: plan.Type{Id: int32(types.T_int64)}}
			def := pubsub.QueryPublicationDefinition{
				Version: pubsub.QueryPublicationVersion,
				ID:      "fddc9123-3f05-4c09-a397-39dfa4413731",
				Sources: []pubsub.QueryPublicationSource{{Name: "src", LogicalID: 10, PhysicalID: 11}},
				Columns: []pubsub.QueryPublicationColumn{column},
			}
			if tc.withColumn {
				def.Sources[0].Columns = []pubsub.QueryPublicationColumn{column}
			}
			format := "select " + tc.projection + " from src where '%s' is not null"
			def.SQL = fmt.Sprintf(format, "")
			raw, err := json.Marshal(def)
			require.NoError(t, err)
			def.SQL = fmt.Sprintf(format, strings.Repeat("x", pubsub.MaxNewQueryPublicationDefinitionBytes-len(raw)))
			raw, err = json.Marshal(def)
			require.NoError(t, err)
			require.Len(t, raw, pubsub.MaxNewQueryPublicationDefinitionBytes)

			frozen, err := pubsub.DecodeQueryPublication(string(raw))
			require.NoError(t, err)
			stmt, err := plan2.ParseQueryPublicationSelect(t.Context(), frozen)
			require.NoError(t, err)
			defer stmt.Free()

			invalid, lost, err := verifyHistoricalQueryPublicationSources(t.Context(), "db", frozen, func(name string) (*plan.ObjectRef, *plan.TableDef, error) {
				return nil, nil, moerr.NewNoSuchTableNoCtx("db", name)
			})
			require.NoError(t, err)
			require.True(t, invalid)
			require.NotNil(t, lost)

			// Only a different logical ID keeps the replay unavailable for
			// readers that compare logical identity without the physical ID.
			lookup := func(logicalID uint64) func(string) (*plan.ObjectRef, *plan.TableDef, error) {
				return func(string) (*plan.ObjectRef, *plan.TableDef, error) {
					return &plan.ObjectRef{Obj: 31}, &plan.TableDef{TblId: 31, LogicalId: logicalID}, nil
				}
			}
			matches, err := queryPublicationRestoreSourceMatches(t.Context(), "db", lost, false, lookup(30))
			require.NoError(t, err)
			require.False(t, matches)
			matches, err = queryPublicationRestoreSourceMatches(t.Context(), "db", lost, false, lookup(lost.LogicalID))
			require.NoError(t, err)
			require.True(t, matches)

			replayed, err := pubsub.EncodeQueryPublication(frozen)
			require.NoError(t, err)
			require.Equal(t, raw, replayed)
			_, err = pubsub.DecodeQueryPublication(string(replayed))
			require.NoError(t, err)
		})
	}
}

func TestQueryPublicationSourcesAvailableAtExecutorSnapshot(t *testing.T) {
	const publisher, databaseID, logicalID, physicalID = 5, 100, 1001, 1002
	const databaseName = "source"
	typ := plan.Type{Id: int32(types.T_int32), NotNullable: true}
	contract := &pubsub.QueryPublicationDefinition{Sources: []pubsub.QueryPublicationSource{
		{Name: "t", LogicalID: logicalID, PhysicalID: physicalID, Columns: []pubsub.QueryPublicationColumn{{Name: "id", Sequence: 3, Type: typ}}},
	}}
	for _, tc := range []struct {
		name   string
		change func(*plan.TableDef)
		valid  bool
	}{
		{"same source", func(*plan.TableDef) {}, true},
		{"recreated table", func(d *plan.TableDef) { d.TblId++; d.LogicalId++ }, false},
		{"new logical table", func(d *plan.TableDef) { d.LogicalId++ }, false},
		{"recreated column", func(d *plan.TableDef) { d.Cols[0].Seqnum++ }, false},
		{"incompatible column", func(d *plan.TableDef) { d.Cols[0].Typ.NotNullable = false }, false},
		{"non-publisher table", func(d *plan.TableDef) { d.DbId++ }, false},
		{"external table", func(d *plan.TableDef) { d.TableType = catalog.SystemExternalRel }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ctx := defines.AttachAccountId(t.Context(), 4)
			txn := mock_frontend.NewMockTxnOperator(ctrl)
			storage := mock_frontend.NewMockEngine(ctrl)
			database := mock_frontend.NewMockDatabase(ctrl)
			relation := mock_frontend.NewMockRelation(ctrl)
			back := &backExec{backSes: &backSession{feSessionImpl: feSessionImpl{
				txnHandler: &TxnHandler{storage: storage, txnOp: txn},
			}}}
			d := &plan.TableDef{
				TblId: physicalID, LogicalId: logicalID, DbId: databaseID, TableType: catalog.SystemOrdinaryRel,
				Cols: []*plan.ColDef{{Name: "id", Seqnum: 3, Typ: typ}},
			}
			tc.change(d)
			storage.EXPECT().Database(gomock.Any(), databaseName, txn).
				Do(func(ctx context.Context, _ string, _ TxnOperator) {
					account, err := defines.GetAccountId(ctx)
					require.NoError(t, err)
					require.Equal(t, uint32(publisher), account)
				}).Return(database, nil)
			database.EXPECT().IsSubscription(gomock.Any()).Return(false)
			database.EXPECT().GetDatabaseId(gomock.Any()).Return("100")
			database.EXPECT().Relation(gomock.Any(), "t", nil).Return(relation, nil)
			relation.EXPECT().GetTableID(gomock.Any()).Return(d.TblId)
			if d.TblId == physicalID {
				relation.EXPECT().GetTableDef(gomock.Any()).Return(d)
			}
			available, err := queryPublicationSourcesAvailable(ctx, back, publisher, databaseName, databaseID, contract)
			require.NoError(t, err)
			require.Equal(t, tc.valid, available)
		})
	}
}

func TestQueryPublicationSourceLookupDistinguishesMissingTableFromFailure(t *testing.T) {
	for _, tc := range []struct {
		name        string
		lookupError error
		missing     bool
	}{
		{"missing source", moerr.NewNoSuchTableNoCtx("source", "t"), true},
		{"missing other relation", moerr.NewNoSuchTableNoCtx("mo_catalog", "mo_tables"), false},
		{"storage failure", io.ErrUnexpectedEOF, false},
		{"cancelled", context.Canceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			txn := mock_frontend.NewMockTxnOperator(ctrl)
			storage := mock_frontend.NewMockEngine(ctrl)
			database := mock_frontend.NewMockDatabase(ctrl)
			back := &backExec{backSes: &backSession{feSessionImpl: feSessionImpl{
				txnHandler: &TxnHandler{storage: storage, txnOp: txn},
			}}}
			storage.EXPECT().Database(gomock.Any(), "source", txn).Return(database, nil)
			database.EXPECT().IsSubscription(gomock.Any()).Return(false)
			database.EXPECT().GetDatabaseId(gomock.Any()).Return("100")
			database.EXPECT().Relation(gomock.Any(), "t", nil).Return(nil, tc.lookupError)
			definition := &pubsub.QueryPublicationDefinition{Sources: []pubsub.QueryPublicationSource{{Name: "t", LogicalID: 901, PhysicalID: 902}}}
			available, err := queryPublicationSourcesAvailable(t.Context(), back, 5, "source", 100, definition)
			require.False(t, available)
			if tc.missing {
				require.NoError(t, err)
			} else {
				require.Equal(t, tc.lookupError, err)
			}
		})
	}
}
