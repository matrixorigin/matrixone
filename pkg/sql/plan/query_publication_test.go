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

package plan

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/golang/mock/gomock"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestQueryPublicationSelectWhitelist(t *testing.T) {
	cases := []struct {
		sql string
		ok  bool
	}{
		{"select t.* from t", true},
		{"select o.id, c.name from orders o left join sales.customers c on o.customer_id=c.id where o.status='paid'", true},
		{"select o.id + 1 as id from orders o inner join customers c on o.customer_id=c.id and c.name is not null", true},
		{"select count(*) from t", false},
		{"select (select 1) from t", false},
		{"select x from t where false and rand()>0", false},
		{"select x from t where not (b'0')", false},
		{"select x from t where x'00'", false},
		{"select x from t where x > 0 and b'1'", false},
		{"select x from t where x > 0 or x'00'", false},
		{"select x from t where x > 0 xor x'00'", false},
		{"select x from t where !b'1'", false},
		{"select t.x from t join u on b'1'", false},
		{"select not b'0' as x from t", false},
		{"select x'01' as bytes from t where x > 0", true},
		{"select x from t union all select x from u", false},
		{"select x from t order by x", false},
		{"select x from t limit 1", false},
		{"select x from t for update", false},
		{"select x from t where x = ?", false},
		{"select x from t where x = @session", false},
		{"select * from t cross join u", false},
		{"select * from t join u using(id)", false},
		{"select t.x from t left join u on u.x = abs(t.x)", false},
		{"select x from t{snapshot='saved'}", false},
		{"with cte_source as (select 1 as x) select x from cte_source", false},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			sql := "create publication p database sales query (" + tc.sql + ") account r"
			stmts, err := mysql.ParseWithSQLMode(context.Background(), sql, 1, "")
			require.NoError(t, err)
			require.Len(t, stmts, 1)
			defer stmts[0].Free()
			cp, ok := stmts[0].(*tree.CreatePublication)
			require.True(t, ok)
			require.NotNil(t, cp.Query)
			require.Equal(t, tc.ok, ValidateQueryPublicationSelect(cp.Query))
			if tc.ok {
				formatted := tree.StringWithOpts(cp, dialect.MYSQL, tree.WithViewDefinition())
				reparsed, err := mysql.ParseWithSQLMode(context.Background(), formatted, 1, "")
				require.NoError(t, err)
				require.Len(t, reparsed, 1)
				defer reparsed[0].Free()
				require.True(t, ValidateQueryPublicationSelect(reparsed[0].(*tree.CreatePublication).Query))
			}
		})
	}
	empty, err := mysql.ParseWithSQLMode(context.Background(),
		"create publication p database sales query (select t.x from t) account ()", 1, "")
	require.NoError(t, err)
	require.Len(t, empty, 1)
	defer empty[0].Free()
	require.Empty(t, empty[0].(*tree.CreatePublication).AccountsSet.SetAccounts)

	into, err := mysql.ParseWithSQLMode(t.Context(), "select x into @out from t", 1, "")
	require.NoError(t, err)
	require.Len(t, into, 1)
	defer into[0].Free()
	intoSelect := into[0].(*tree.Select)
	require.NotEmpty(t, intoSelect.IntoVars)
	require.False(t, ValidateQueryPublicationSelect(intoSelect))

	for _, sql := range []string{
		"create publication p database sales query (select x from t into @out) account r",
		"create publication p database * query (select x from t) account r",
		"create publication p database sales table t query (select x from t) account r",
	} {
		stmts, err := mysql.ParseWithSQLMode(context.Background(), sql, 1, "")
		for _, stmt := range stmts {
			stmt.Free()
		}
		require.Error(t, err)
	}
}

func TestQueryPublicationFrozenSQLAdmission(t *testing.T) {
	d := pubsub.QueryPublicationDefinition{}
	for _, sql := range []string{
		"select * from t",
		"select id from t; select id from t",
		"select id from t where false and rand() > 0",
		"select id from (select id from t) as d",
	} {
		d.SQL = sql
		_, err := ParseQueryPublicationSelect(context.Background(), &d)
		require.Error(t, err, sql)
	}
	d.SQL = "select t.id from t"
	s, err := ParseQueryPublicationSelect(context.Background(), &d)
	require.NoError(t, err)
	defer s.Free()
	require.True(t, ValidateQueryPublicationSelect(s))
}

func TestQueryPublicationContractUsesLogicalAndColumnIdentity(t *testing.T) {
	column := pubsub.QueryPublicationColumn{Name: "filter", Sequence: 5, Type: planpb.Type{Id: 3, Width: 21}}
	definition := func(logical, physical uint64, filter pubsub.QueryPublicationColumn) *pubsub.QueryPublicationDefinition {
		return &pubsub.QueryPublicationDefinition{
			Columns: []pubsub.QueryPublicationColumn{{Name: "out", Type: planpb.Type{Id: 3}}},
			Sources: []pubsub.QueryPublicationSource{{Name: "table", LogicalID: logical, PhysicalID: physical, Columns: []pubsub.QueryPublicationColumn{filter}}},
		}
	}
	expected := definition(10, 11, column)
	require.True(t, QueryPublicationContractMatches(expected, definition(10, 12, column), true))
	require.False(t, QueryPublicationContractMatches(expected, definition(20, 12, column), true))
	require.True(t, QueryPublicationContractMatches(expected, definition(20, 12, column), false))
	recreated := column
	recreated.Sequence++
	require.False(t, QueryPublicationContractMatches(expected, definition(10, 11, recreated), true))
	require.True(t, QueryPublicationContractMatches(expected, definition(20, 12, recreated), false))
	recreated.Type.Width++
	require.False(t, QueryPublicationContractMatches(expected, definition(10, 11, recreated), false))
}

func TestQueryPublicationConversionsAreStable(t *testing.T) {
	pType := func(id types.T, width int32) Type { return Type{Id: int32(id), Width: width} }
	set := Type{Id: int32(types.T_uint64), Width: 64, Enumvalues: "no,yes"}
	require.False(t, queryPublicationTruthType(set))
	require.True(t, queryPublicationTruthType(pType(types.T_uint64, 64)))
	require.True(t, queryPublicationConversionsAreStable([]*planpb.Node{{ProjectList: []*Expr{GetColExpr(set, 0, 0)}}}))

	for _, tc := range []struct {
		from, to Type
		allowed  bool
	}{
		{pType(types.T_enum, 1), pType(types.T_bool, 0), false},
		{set, pType(types.T_bool, 0), false},
		{set, pType(types.T_uint64, 64), false},
		{set, set, true},
		{pType(types.T_json, 0), pType(types.T_bool, 0), false},
		{pType(types.T_varchar, 8), pType(types.T_int32, 32), false},
		{pType(types.T_varchar, 25), pType(types.T_timestamp, 0), false},
		{pType(types.T_datetime, 0), pType(types.T_timestamp, 0), false},
		{pType(types.T_varchar, 25), pType(types.T_char, 10), false},
		{pType(types.T_varchar, 8), pType(types.T_char, 16), true},
		{pType(types.T_bool, 0), pType(types.T_bool, 0), true},
		{pType(types.T_any, 0), pType(types.T_bool, 0), true},
		{pType(types.T_int32, 32), pType(types.T_bool, 0), true},
		{pType(types.T_int32, 32), pType(types.T_decimal128, 28), true},
	} {
		f := &Expr{Typ: tc.to, Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &ObjectRef{ObjName: "cast"},
			Args: []*Expr{{Typ: tc.from}},
		}}}
		require.Equal(t, tc.allowed, queryPublicationConversionsAreStable([]*planpb.Node{{OnList: []*Expr{f}}}))
	}

	for _, op := range []string{"and", "or", "xor", "not", "unary_mark"} {
		f := &Expr{Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &ObjectRef{ObjName: op}, Args: []*Expr{{Typ: pType(types.T_varchar, 3)}},
		}}}
		require.False(t, queryPublicationConversionsAreStable([]*planpb.Node{{ProjectList: []*Expr{f}}}))
		f.GetF().Args[0].Typ = set
		require.False(t, queryPublicationConversionsAreStable([]*planpb.Node{{ProjectList: []*Expr{f}}}))
		f.GetF().Args[0].Typ = pType(types.T_bool, 0)
		require.True(t, queryPublicationConversionsAreStable([]*planpb.Node{{ProjectList: []*Expr{f}}}))
	}
}

type queryPublicationTestContext struct {
	*MockCompilerContext
}

func (ctx queryPublicationTestContext) ResolveQueryPublicationSource(meta *SubscriptionMeta, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	obj, table, err := ctx.resolve(meta.DbName, name, snapshot)
	if obj == nil {
		return nil, table, err
	}
	obj = DeepCopyObjectRef(obj)
	obj.SchemaName = meta.DbName
	obj.PubInfo = &planpb.PubInfo{TenantId: meta.AccountId}
	return obj, table, err
}

func TestQueryPublicationRejectsSessionDependentSetTruth(t *testing.T) {
	for _, mode := range []string{"", "MATRIXONE_NATIVE"} {
		mock, proc := mysqlModeOptimizer(t)
		mock.ctxt.sqlModeOverride = &mode
		proc.GetSessionInfo().MatrixOneNativeMode = mode != ""
		ctx := queryPublicationTestContext{MockCompilerContext: &mock.ctxt}
		table := mock.ctxt.tables["enum_order_t"]
		table.DbId = 123
		table.TableType = catalog.SystemOrdinaryRel
		meta := &SubscriptionMeta{DbName: "sales", Name: "export", QueryDatabaseId: table.DbId}

		for _, test := range []struct {
			sql     string
			wantErr bool
		}{
			{"select id from enum_order_t where not (s)", true},
			{"select id from enum_order_t where !s", true},
			{"select not s as truth_value from enum_order_t", true},
			{"select id from enum_order_t where s and id = 1", true},
			{"select s and id = 1 as truth_value from enum_order_t", true},
			{"select id from enum_order_t where id = 1 or s", true},
			{"select id from enum_order_t where s xor id = 1", true},
			{"select s from enum_order_t where s = 'red'", false},
			{"select s from enum_order_t where s = 1", false},
			{"select id from enum_order_t where not id", false},
		} {
			stmts, err := mysql.ParseWithSQLMode(t.Context(), test.sql, 1, mysql.SessionSQLModeForParser(mode))
			require.NoError(t, err, "%s under %q", test.sql, mode)
			def, err := BuildQueryPublicationDefinition(ctx, stmts[0].(*tree.Select), meta, 1, mode, 4)
			stmts[0].Free()
			if test.wantErr {
				require.ErrorContains(t, err, "session-dependent", "%s under %q", test.sql, mode)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%s under %q: %v", test.sql, mode, err)
			} else {
				require.NoError(t, err, "%s under %q", test.sql, mode)
				require.Len(t, def.Columns, 1)
			}
		}
	}
}

func TestQueryPublicationEmptyEnumLabelDisplay(t *testing.T) {
	display, err := makeEnumOrSetDisplayValue(t.Context(), GetColExpr(Type{Id: int32(types.T_enum)}, 1, 0))
	require.NoError(t, err)
	adapter := display.GetF()
	require.NotNil(t, adapter)
	require.Equal(t, moEnumCastIndexToValueFun, adapter.GetFunc().GetObjName())
	require.True(t, queryPublicationConversionsAreStable([]*planpb.Node{{ProjectList: []*Expr{display}}}))

	// A zero-width string column is not proof that a cast cannot truncate it.
	require.False(t, queryPublicationCastIsStable(
		GetColExpr(Type{Id: int32(types.T_char)}, 1, 0), Type{Id: int32(types.T_varchar), Width: 1}))
}

func TestQueryPublicationOutputProtectsMetadataAndLocks(t *testing.T) {
	typ := Type{Id: int32(types.T_int32), NotNullable: true}
	base := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, QueryPublicationRef: 1,
		TableDef: &TableDef{Name: "private_table", DbName: "private_db",
			Cols: []*ColDef{{Name: "private_col", Typ: Type{Id: typ.Id, NotNullable: true, AutoIncr: true}, Primary: true}}}}
	output := &planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{0},
		ProjectList:            []*Expr{GetColExpr(typ, 0, 0)},
		QueryPublicationOutput: &planpb.QueryPublicationOutput{Reference: 1, ColumnNames: []string{"exported"}},
	}
	outer := &planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{1}, ProjectList: []*Expr{GetColExpr(typ, 0, 0)}}
	q := &Query{StmtType: planpb.Query_SELECT, Steps: []int32{2}, Nodes: []*planpb.Node{base, output, outer}, Headings: []string{"outer_alias"},
		QueryPublicationReferences: []*planpb.QueryPublicationReference{{SubscriptionName: "local", PublicationName: "public"}}}
	p := &Plan{Plan: &planpb.Plan_Query{Query: DeepCopyQuery(q)}}
	cols := GetResultColumnsFromPlan(p)
	require.Len(t, cols, 1)
	col := cols[0]
	require.Equal(t, "outer_alias", col.Name)
	require.Equal(t, "exported", col.OriginName)
	require.Equal(t, "local", col.DbName)
	require.Equal(t, "public", col.OriginTblName)
	require.False(t, col.Primary)
	require.False(t, col.Unique)
	require.False(t, col.Typ.AutoIncr)
	require.True(t, col.Typ.NotNullable)

	require.Nil(t, findResultColumnSourceAtNode(q, 0, &ColRef{ColPos: 0}, make(map[int32]bool), false))
	output.ProjectList = append(output.ProjectList, GetColExpr(typ, 0, 1))
	output.QueryPublicationOutput.ColumnNames = append(output.QueryPublicationOutput.ColumnNames, "")
	require.Nil(t, resultColumnSourceFromQueryPublication(q, output, output.QueryPublicationOutput, &ColRef{ColPos: 1}, true))
	require.Equal(t, "exported",
		resultColumnSourceFromQueryPublication(q, output, output.QueryPublicationOutput, &ColRef{ColPos: 0}, true).columnName)

	ctx := NewMockCompilerContext2(gomock.NewController(t))
	ctx.EXPECT().GetContext().Return(context.Background()).AnyTimes()
	b := &QueryBuilder{compCtx: ctx, qry: q, ctxByNode: make([]*BindContext, len(q.Nodes))}
	for _, root := range []int32{0, 1, 2} {
		targets, err := b.collectLockTargets(root, nil, lockpb.LockMode_Exclusive)
		require.ErrorContains(t, err, "locking reads of a query publication")
		require.Empty(t, targets)
	}
}

func TestQueryPublicationSelectiveFilterAdmission(t *testing.T) {
	mock, _ := mysqlModeOptimizer(t)
	ctx := queryPublicationTestContext{MockCompilerContext: &mock.ctxt}
	table := mock.ctxt.tables["enum_order_t"]
	table.DbId = 123
	table.TableType = catalog.SystemOrdinaryRel
	table.Cols[0].Typ.Id = int32(types.T_int32)
	table.Cols[0].Primary = true
	table.Cols[0].Typ.NotNullable = true
	table.Cols = append(table.Cols,
		&ColDef{Name: "batch_key", Typ: Type{Id: int32(types.T_int32)}},
		&ColDef{Name: "amount", Typ: Type{Id: int32(types.T_int32)}},
	)
	table.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}}
	table.Name2ColIndex = map[string]int32{"id": 0, "e": 1, "s": 2, "v": 3, "batch_key": 4, "amount": 5}
	indexTable := catalog.SecondaryIndexTableNamePrefix + "batch"
	table.Indexes = []*IndexDef{
		{IndexName: "by_batch", IndexTableName: indexTable, TableExist: true, Parts: []string{"batch_key", catalog.CreateAlias("id")}},
		{IndexName: "unrelated", IndexTableName: catalog.SecondaryIndexTableNamePrefix + "other", TableExist: true, Parts: []string{"v"}},
	}
	hidden := makeTestIndexTableDef()
	hidden.Name = indexTable
	hidden.TblId = 9100
	hidden.DbId = table.DbId
	hidden.TableType = catalog.SystemIndexRel
	hidden.Pkey = &planpb.PrimaryKeyDef{PkeyColName: catalog.IndexTableIndexColName, Names: []string{catalog.IndexTableIndexColName}}
	hidden.Cols[1].Typ = table.Cols[0].Typ
	mock.ctxt.tables[indexTable] = hidden
	mock.ctxt.objects[indexTable] = &ObjectRef{Obj: int64(hidden.TblId), ObjName: indexTable}
	meta := &SubscriptionMeta{AccountId: 42, DbName: "sales", Name: "export", QueryDatabaseId: table.DbId}

	cases := []struct {
		name         string
		publisherSQL string
		subscriberOp string
		subscriberAt int32
		wantIndex    bool
		wantPushdown bool
	}{
		{"publisher secondary index backfill", "select id as event_id, amount from enum_order_t where batch_key = 42", "", 0, true, false},
		{"publisher and subscriber equality", "select id as event_id from enum_order_t where batch_key = 42", "=", 0, true, true},
		{"subscriber non-key equality", "select id as event_id, batch_key from enum_order_t", "=", 1, false, false},
		{"subscriber range", "select id as event_id from enum_order_t", ">", 0, false, false},
		{"computed publisher projection", "select id as event_id, batch_key + 1 as adjusted from enum_order_t where batch_key = 42", "=", 0, false, false},
		{"computed publisher predicate", "select id as event_id from enum_order_t where batch_key + 1 = 43", "=", 0, false, false},
		{"publisher join", "select e.id as event_id from enum_order_t e join enum_order_t t on e.id = t.id", "=", 0, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, true)
			stmts, err := mysql.ParseWithSQLMode(t.Context(), tc.publisherSQL, 1, "")
			require.NoError(t, err)
			defer stmts[0].Free()
			id, _, err := builder.bindQueryPublicationSelect(stmts[0].(*tree.Select), meta, nil, 1, "", 4, 1)
			require.NoError(t, err)
			barrier := builder.qry.Nodes[id]
			require.True(t, barrier.FilterIsBarrier)
			output := builder.qry.Nodes[barrier.Children[0]]
			for _, node := range builder.qry.Nodes {
				if node.NodeType == planpb.Node_TABLE_SCAN {
					if tc.wantIndex {
						require.Len(t, node.TableDef.Indexes, 1)
						require.Equal(t, "by_batch", node.TableDef.Indexes[0].IndexName)
					} else {
						require.Empty(t, node.TableDef.Indexes)
					}
				}
			}

			if tc.subscriberOp == "" {
				pointBudget := uint64(maxCompositePointBytes)
				root, _, err := builder.optimizeFilters(id, &pointBudget)
				require.NoError(t, err)
				refs := make(map[[2]int32]int)
				builder.countColRefs(root, refs)
				root, err = builder.applyIndices(root, refs, make(map[[2]int32]*Expr))
				require.NoError(t, err)
				project := builder.qry.Nodes[builder.qry.Nodes[root].Children[0]]
				backfill := builder.qry.Nodes[project.Children[0]]
				require.Equal(t, planpb.Node_JOIN, backfill.NodeType)
				require.Equal(t, planpb.Node_INDEX, backfill.JoinType)
				index := builder.qry.Nodes[backfill.Children[1]]
				require.Equal(t, "by_batch", index.IndexScanInfo.IndexName)
				require.NotEmpty(t, index.FilterList)
				require.Equal(t, uint32(1), index.QueryPublicationRef)
				require.Equal(t, meta.AccountId, index.ObjRef.GetPubInfo().GetTenantId())
				require.Equal(t, "sales", index.ObjRef.GetSchemaName())
				require.Equal(t, indexTable, index.ObjRef.GetObjName())
				return
			}
			arg := GetColExpr(output.ProjectList[tc.subscriberAt].Typ, output.BindingTags[0], tc.subscriberAt)
			filter, err := BindFuncExprImplByPlanExpr(t.Context(), tc.subscriberOp, []*Expr{arg, MakePlan2Int64ConstExprWithType(42)})
			require.NoError(t, err)
			gotID, residual := builder.pushdownFilters(id, []*Expr{filter}, false)
			require.Equal(t, id, gotID)
			require.True(t, barrier.FilterIsBarrier)
			if !tc.wantPushdown {
				require.Equal(t, []*Expr{filter}, residual)
				return
			}
			require.Empty(t, residual)
			scan, _ := builder.queryPublicationSimpleSource(output)
			require.NotNil(t, scan)
			require.True(t, hasPrimaryKeyEquality(scan))
		})
	}
}

type showCreatePublicationTestContext struct {
	*MockCompilerContext
	createSQL string
}

func (c showCreatePublicationTestContext) QueryPublicationCreateSQL(string) (string, error) {
	return c.createSQL, nil
}

func TestShowCreatePublicationAlwaysRefreshesPreparedPlan(t *testing.T) {
	for _, tc := range []struct{ name, sql string }{
		{name: "initially table"},
		{name: "initially absent"},
		{name: "initially query", sql: "CREATE PUBLICATION export DATABASE sales QUERY (SELECT id FROM orders) ACCOUNT reader"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			const catalogTableID = 990021
			mock.ctxt.objects[catalog.MO_PUBS] = &ObjectRef{
				Obj: catalogTableID, SchemaName: catalog.MO_CATALOG, ObjName: catalog.MO_PUBS,
			}
			mock.ctxt.tables[catalog.MO_PUBS] = &TableDef{
				TblId: catalogTableID, Name: catalog.MO_PUBS, TableType: catalog.SystemOrdinaryRel,
				Cols: []*ColDef{
					{Name: "account_id", Typ: planpb.Type{Id: int32(types.T_int32), NotNullable: true}},
					{Name: "pub_name", Typ: planpb.Type{Id: int32(types.T_varchar), Width: 64}},
					{Name: "database_name", Typ: planpb.Type{Id: int32(types.T_varchar), Width: 5000}},
					{Name: "table_list", Typ: planpb.Type{Id: int32(types.T_text)}},
					{Name: "account_list", Typ: planpb.Type{Id: int32(types.T_text)}},
				},
			}
			mock.ctxt.id2name[catalogTableID] = catalog.MO_PUBS
			ctx := showCreatePublicationTestContext{MockCompilerContext: &mock.ctxt, createSQL: tc.sql}
			stmt, err := mysql.ParseOne(ctx.GetContext(), "show create publication export", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, true, nil)
			require.NoError(t, err)
			require.True(t, built.GetQuery().GetHasQueryPublicationMetadata())
			require.Equal(t, []string{"Publication", "Create Publication"}, built.GetQuery().GetHeadings())
			require.Equal(t, tc.sql == "", hasTableScanForTable(built.GetQuery(), catalog.MO_PUBS))
		})
	}
}

func TestShowQueryPublicationCountsUseExportedSchema(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	def := pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "a678a3c6-ae3a-4830-8841-c1fa95c33dc1", SQL: "select id, name from t",
		Sources: []pubsub.QueryPublicationSource{{Name: "t", LogicalID: 2}},
		Columns: []pubsub.QueryPublicationColumn{
			{Name: "export_id", Type: planpb.Type{Id: int32(types.T_int64)}},
			{Name: "ExportName", Type: planpb.Type{Id: int32(types.T_varchar), Width: 20}},
		},
	}
	raw, err := json.Marshal(def)
	require.NoError(t, err)
	ctx := &subscriptionMetadataTestContext{
		MockCompilerContext: &mock.ctxt, lowerCaseTableNames: 1,
		subscription: &SubscriptionMeta{SubName: "logical_sub", Name: "export", QueryDefinition: string(raw)},
	}
	for _, tc := range []struct{ sql, heading string }{
		{"show table_number from logical_sub", "Number of tables in logical_sub"},
		{"show column_number from logical_sub.export", "Number of columns in export"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx.GetContext(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, true, nil)
			require.NoError(t, err)
			require.True(t, built.GetQuery().GetHasQueryPublicationMetadata())
			columns := GetResultColumnsFromPlan(built)
			require.Len(t, columns, 1)
			require.Equal(t, tc.heading, columns[0].Name)
			require.Equal(t, int32(types.T_int64), columns[0].Typ.Id)
		})
	}
	stmt, err := mysql.ParseOne(ctx.GetContext(), "show column_number from logical_sub.t", 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = BuildPlan(ctx, stmt, false, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%v", err)
}
