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
	"fmt"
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
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestQueryPublicationSelectWhitelist(t *testing.T) {
	cases := []struct {
		sql string
		ok  bool
	}{
		{"select * from t", true},
		{"select * from t join u on t.x = u.y", true},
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
	enum := Type{Id: int32(types.T_enum), Enumvalues: "no,yes", EnumCollation: types.EnumCollationUTF8Bin}
	enumWithOtherEncoding := enum
	enumWithOtherEncoding.Charset = types.EnumEncodingFramed
	enumWithOtherCollation := enum
	enumWithOtherCollation.EnumCollation = types.EnumCollationGeneralCI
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
		{enum, enum, true},
		{enum, enumWithOtherEncoding, false},
		{enum, enumWithOtherCollation, false},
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

func TestQueryPublicationRuneCastBoundaries(t *testing.T) {
	runeType := func(width int32, varchar bool) Type {
		typ, ok := types.NewRuneType(width, varchar, types.CharsetLegacy)
		require.True(t, ok)
		return typ.PlanType()
	}
	char1, char2 := runeType(1, false), runeType(2, false)
	varchar1, varchar2 := runeType(1, true), runeType(2, true)
	text1 := types.New(types.T_varchar, 1, 0).PlanType()
	for _, tc := range []struct {
		name       string
		source     *Expr
		target     Type
		comparison bool
		stable     bool
	}{
		{"same width", GetColExpr(varchar1, 0, 0), varchar1, false, true},
		{"widening", GetColExpr(char1, 0, 0), char2, false, true},
		{"narrowing", GetColExpr(varchar2, 0, 0), varchar1, false, false},
		{"same oid different kind", GetColExpr(varchar1, 0, 0), char1, false, false},
		{"overlong literal packing", makePlan2StringConstExprWithType("ab"), varchar1, false, false},
		{"invalid UTF-8 packing", makePlan2StringConstExprWithType("\xff"), varchar1, false, false},
		{"unproven column packing", GetColExpr(text1, 0, 0), varchar1, false, false},
		{"CHAR padding depends on mode", GetColExpr(char1, 0, 0), text1, false, false},
		{"CHAR comparison ignores padding", GetColExpr(char1, 0, 0), text1, true, true},
		{"VARCHAR comparison can discard spaces", GetColExpr(varchar1, 0, 0), text1, true, false},
		{"narrow variable-length target", GetColExpr(varchar2, 0, 0), text1, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			overload := int32(0)
			if tc.comparison {
				overload = 2
			}
			cast, err := appendCastBeforeExprWithOverload(t.Context(), tc.source, tc.target, overload)
			require.NoError(t, err)
			require.Equal(t, tc.stable, queryPublicationConversionsAreStable([]*planpb.Node{{FilterList: []*Expr{cast}}}))
		})
	}
}

type queryPublicationTestContext struct {
	*MockCompilerContext
	subscription    *SubscriptionMeta
	currentDatabase string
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

func (ctx queryPublicationTestContext) GetSubscriptionMeta(db string, snapshot *Snapshot) (*SubscriptionMeta, error) {
	if ctx.subscription != nil && db == ctx.subscription.SubName {
		return ctx.subscription, nil
	}
	return ctx.MockCompilerContext.GetSubscriptionMeta(db, snapshot)
}

func (ctx queryPublicationTestContext) DefaultDatabase() string {
	if ctx.currentDatabase != "" {
		return ctx.currentDatabase
	}
	if ctx.subscription != nil {
		return ctx.subscription.DbName
	}
	return ctx.MockCompilerContext.DefaultDatabase()
}

func (ctx queryPublicationTestContext) DatabaseExists(db string, snapshot *Snapshot) bool {
	return ctx.subscription != nil && (db == ctx.subscription.SubName || db == ctx.subscription.DbName) ||
		ctx.MockCompilerContext.DatabaseExists(db, snapshot)
}

func (ctx queryPublicationTestContext) GetDatabaseId(db string, snapshot *Snapshot) (uint64, error) {
	if ctx.subscription != nil && db == ctx.subscription.SubName {
		return 456, nil
	}
	return ctx.MockCompilerContext.GetDatabaseId(db, snapshot)
}

func (ctx queryPublicationTestContext) install(t *testing.T, sql string) *pubsub.QueryPublicationDefinition {
	t.Helper()
	stmts, err := mysql.ParseWithSQLMode(t.Context(), sql, 1, "")
	require.NoError(t, err)
	defer stmts[0].Free()
	def, err := BuildQueryPublicationDefinition(ctx, stmts[0].(*tree.Select), ctx.subscription, 1, "", 4)
	require.NoError(t, err)
	definition, err := json.Marshal(def)
	require.NoError(t, err)
	ctx.subscription.QueryDefinition = string(definition)
	return def
}

func (ctx queryPublicationTestContext) optimize(t *testing.T, sql string) *Query {
	t.Helper()
	stmts, err := mysql.ParseWithSQLMode(t.Context(), sql, 1, "")
	require.NoError(t, err)
	defer stmts[0].Free()
	query, err := NewBaseOptimizer(ctx).Optimize(stmts[0], false, nil)
	require.NoError(t, err, "%s", sql)
	return query
}

func TestQueryPublicationShortStringComparisons(t *testing.T) {
	for _, storage := range []struct {
		name string
		mode int64
	}{
		{"varchar and char", 0},
		{"rune", 1},
	} {
		t.Run(storage.name, func(t *testing.T) {
			proc := testutil.NewPlanProcess(t)
			mock := NewMockCompilerContext(false, proc)
			fallback := NewMockCompilerContext(false, proc)
			mock.ResolveVariableFunc = func(name string, isSystem, isGlobal bool) (any, error) {
				if name == MapShortCharTypeVariable {
					return storage.mode, nil
				}
				return fallback.ResolveVariable(name, isSystem, isGlobal)
			}
			ddl, err := mysql.ParseOne(t.Context(), `create table short_src (
				id int primary key, c1 char(1), c3 char(3), c5 char(5), v1 varchar(1), v2 varchar(2), s varchar(10),
				e enum('a','b'), e_ci enum('a','b') collate utf8mb4_general_ci)`, 1)
			require.NoError(t, err)
			defer ddl.Free()
			built, err := BuildPlan(mock, ddl, false, nil)
			require.NoError(t, err)
			table := built.GetDdl().GetCreateTable().GetTableDef()
			table.TblId, table.DbId, table.TableType = 222, 123, catalog.SystemOrdinaryRel
			mock.tables[table.Name] = table
			mock.objects[table.Name] = &ObjectRef{Obj: int64(table.TblId), ObjName: table.Name, SchemaName: "sales"}
			require.Equal(t, storage.mode != 0, types.T(FindColumn(table.Cols, "c1").Typ.Id).IsRune())
			require.Equal(t, storage.mode != 0, types.T(FindColumn(table.Cols, "v1").Typ.Id).IsRune())
			require.Equal(t, int32(types.T_char), FindColumn(table.Cols, "c5").Typ.Id)
			meta := &SubscriptionMeta{DbName: "sales", Name: "export", QueryDatabaseId: table.DbId}
			ctx := queryPublicationTestContext{MockCompilerContext: mock, subscription: meta}
			for _, tc := range []struct {
				predicate string
				stable    bool
			}{
				{"c1 = c1", true},
				{"c1 = c3", true},
				{"v1 = v2", true},
				{"v1 = s", true},
				{"c1 = s", true},
				{"c1 = v1", true},
				{"v1 = 'é'", true},
				{"c1 = 'R  '", true},
				{"v1 = 'ab'", true},
				{"v1 = 1", false},
				{"e = c1", true},
				{"e = v1", true},
				{"e = c5", true},
				{"e_ci = c1", true},
				{"e_ci = v1", true},
				{"e_ci = c5", true},
			} {
				t.Run(tc.predicate, func(t *testing.T) {
					query, err := mysql.ParseOne(t.Context(), "select id from short_src where "+tc.predicate, 1)
					require.NoError(t, err)
					defer query.Free()
					def, err := BuildQueryPublicationDefinition(ctx, query.(*tree.Select), meta, 1, "", 4)
					if tc.stable {
						require.NoError(t, err)
						require.Len(t, def.Columns, 1)
					} else {
						require.ErrorContains(t, err, "session-dependent implicit conversion")
					}
				})
			}
		})
	}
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
	cast, err := appendCastBeforeExpr(t.Context(), GetColExpr(Type{Id: int32(types.T_char)}, 1, 0),
		Type{Id: int32(types.T_varchar), Width: 1})
	require.NoError(t, err)
	require.False(t, queryPublicationCastIsStable(cast))
}

func TestQueryPublicationResultMetadata(t *testing.T) {
	ctx := newQueryPublicationPlanContext(t)
	ctx.tables["publication_orders"].Cols[0].Typ.AutoIncr = true
	ctx.install(t, "select id as first_key, id as second_key, amount + 1 as computed from publication_orders")

	checkPublic := func(t *testing.T, col *ColDef, name, origin string, notNull bool) {
		t.Helper()
		require.Equal(t, name, col.Name)
		require.Equal(t, origin, col.OriginName)
		require.Equal(t, "subscriber", col.DbName)
		require.Equal(t, "export", col.TblName)
		require.Equal(t, "export", col.OriginTblName)
		require.Equal(t, notNull, col.Typ.NotNullable)
		require.Equal(t, notNull, col.NotNull)
		require.False(t, col.Primary)
		require.False(t, col.Unique)
		require.False(t, col.Typ.AutoIncr)
	}

	for _, tc := range []struct {
		name, sql string
		prepare   bool
	}{
		{"empty result", "select second_key as label from subscriber.export where false", false},
		{"prepared result", "select second_key as label from subscriber.export where first_key = ?", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmts, err := mysql.ParseWithSQLMode(t.Context(), tc.sql, 1, "")
			require.NoError(t, err)
			defer stmts[0].Free()
			p, err := bindAndOptimizeSelectQuery(planpb.Query_SELECT, ctx, stmts[0].(*tree.Select), tc.prepare, false)
			require.NoError(t, err)

			columns := GetResultColumnsFromPlan(p)
			require.Len(t, columns, 1)
			checkPublic(t, columns[0], "label", "second_key", true)
			copied := DeepCopyPlan(p)
			require.Equal(t, columns, GetResultColumnsFromPlan(copied))
			copied.GetQuery().QueryPublicationResultColumns[0].Name = "changed"
			checkPublic(t, GetResultColumnsFromPlan(p)[0], "label", "second_key", true)

			data, err := p.Marshal()
			require.NoError(t, err)
			var decoded Plan
			require.NoError(t, decoded.Unmarshal(data))
			require.Equal(t, columns, GetResultColumnsFromPlan(&decoded))
		})
	}

	t.Run("projected CTE aliases, computed values and joined local key", func(t *testing.T) {
		q := ctx.optimize(t, `with q(a, b, c) as (
			select second_key, first_key, computed from subscriber.export
		)
		select q.a as second_alias, l.id as local_key, q.b as first_alias, q.c, q.a + 1 as calc
		from publication_lines l left join q on l.id = q.b`)
		columns := GetResultColumnsFromPlan(&Plan{Plan: &planpb.Plan_Query{Query: q}})
		require.Len(t, columns, 5)
		checkPublic(t, columns[0], "second_alias", "second_key", false)
		require.Equal(t, "id", columns[1].OriginName)
		require.Equal(t, "publication_lines", columns[1].OriginTblName)
		require.True(t, columns[1].Primary)
		require.True(t, columns[1].Typ.NotNullable)
		checkPublic(t, columns[2], "first_alias", "first_key", false)
		checkPublic(t, columns[3], "c", "computed", false)
		require.Empty(t, columns[4].OriginName)
		require.Empty(t, columns[4].OriginTblName)
	})

	t.Run("shared result with local and publication columns", func(t *testing.T) {
		keyType := Type{Id: int32(types.T_int32), NotNullable: true}
		nullableType := Type{Id: int32(types.T_int32)}
		publisherKeyType := keyType
		publisherKeyType.AutoIncr = true
		// The producer reorders the left join's output to [public key, local
		// payload, local key]. This consumer prunes the payload, so its second
		// output refers to producer slot 2. The root returns the local key first.
		q := &Query{
			StmtType: planpb.Query_SELECT,
			Steps:    []int32{4, 6},
			Headings: []string{"local_key", "shared_alias"},
			Nodes: []*planpb.Node{
				{NodeType: planpb.Node_TABLE_SCAN, TableDef: &TableDef{
					DbName: "local_db", Name: "local_table",
					Cols: []*ColDef{{Name: "id", Typ: keyType, Primary: true}, {Name: "payload", Typ: nullableType}},
				}, ProjectList: []*Expr{GetColExpr(keyType, 0, 0), GetColExpr(nullableType, 0, 1)}},
				{NodeType: planpb.Node_TABLE_SCAN, QueryPublicationRef: 1, TableDef: &TableDef{
					DbName: "publisher_db", Name: "private_table",
					Cols: []*ColDef{{Name: "private_id", Typ: publisherKeyType, Primary: true}},
				}, ProjectList: []*Expr{GetColExpr(publisherKeyType, 0, 0)}},
				{NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT, Children: []int32{0, 1},
					ProjectList: []*Expr{GetColExpr(keyType, 0, 0), GetColExpr(nullableType, 0, 1), GetColExpr(nullableType, 1, 0)}},
				{NodeType: planpb.Node_PROJECT, Children: []int32{2},
					ProjectList: []*Expr{GetColExpr(nullableType, 0, 2), GetColExpr(nullableType, 0, 1), GetColExpr(keyType, 0, 0)}},
				{NodeType: planpb.Node_SINK, Children: []int32{3},
					ProjectList: []*Expr{GetColExpr(nullableType, 0, 0), GetColExpr(nullableType, 0, 1), GetColExpr(keyType, 0, 2)}},
				{NodeType: planpb.Node_SINK_SCAN, SourceStep: []int32{0},
					ProjectList: []*Expr{GetColExpr(nullableType, 0, 0), GetColExpr(keyType, 0, 2)}},
				{NodeType: planpb.Node_PROJECT, Children: []int32{5},
					ProjectList: []*Expr{GetColExpr(keyType, 0, 1), GetColExpr(nullableType, 0, 0)}},
			},
			QueryPublicationReferences: []*planpb.QueryPublicationReference{{SubscriptionName: "subscriber", PublicationName: "export"}},
			QueryPublicationResultColumns: []planpb.QueryPublicationResultColumn{
				{Position: 1, Reference: 1, Name: "first_key"},
			},
		}
		p := &Plan{Plan: &planpb.Plan_Query{Query: q}}
		columns := GetResultColumnsFromPlan(p)
		require.Len(t, columns, 2)
		require.Equal(t, &ColDef{
			Name: "local_key", DbName: "local_db", TblName: "local_table",
			OriginName: "id", OriginTblName: "local_table", Typ: keyType, Primary: true, NotNull: true,
		}, columns[0])
		checkPublic(t, columns[1], "shared_alias", "first_key", false)

		// If output provenance is unavailable, tracing through the SINK must
		// still stop at the publisher scan before recovering any physical metadata.
		q.QueryPublicationResultColumns = nil
		require.Equal(t, &ColDef{Name: "shared_alias", Typ: nullableType}, GetResultColumnsFromPlan(p)[1])

		// The same scan without a publication reference is an ordinary source.
		q.Nodes[1].QueryPublicationRef = 0
		publisherColumn := GetResultColumnsFromPlan(p)[1]
		require.Equal(t, "publisher_db", publisherColumn.DbName)
		require.Equal(t, "private_table", publisherColumn.OriginTblName)
		require.Equal(t, "private_id", publisherColumn.OriginName)
		require.True(t, publisherColumn.Primary)
		require.True(t, publisherColumn.Typ.AutoIncr)
		require.False(t, publisherColumn.Typ.NotNullable)
	})

	for _, sql := range []string{
		"select distinct first_key from subscriber.export",
		"select first_key, count(*) from subscriber.export group by first_key",
		"select first_key from subscriber.export union all select second_key from subscriber.export",
	} {
		t.Run(sql, func(t *testing.T) {
			q := ctx.optimize(t, sql)
			require.Empty(t, q.QueryPublicationResultColumns)
			columns := GetResultColumnsFromPlan(&Plan{Plan: &planpb.Plan_Query{Query: q}})
			require.NotEmpty(t, columns)
			require.Empty(t, columns[0].OriginName)
			require.Empty(t, columns[0].OriginTblName)
		})
	}
}

func TestQueryPublicationResultMetadataWithEnumAndSetNumericConsumers(t *testing.T) {
	ctx := newQueryPublicationPlanContext(t)
	table := ctx.tables["enum_order_t"]
	table.DbId = ctx.subscription.QueryDatabaseId
	table.TableType = catalog.SystemOrdinaryRel
	members := types.EnumMembers{"low,mid", "", "high"}
	payload, encoding, err := types.EncodeEnumMembers(members)
	require.NoError(t, err)
	require.Equal(t, uint32(types.EnumEncodingFramed), encoding)
	enumColumn := FindColumn(table.Cols, "e")
	require.NotNil(t, enumColumn)
	enum := &enumColumn.Typ
	enum.Enumvalues = payload
	enum.Charset = encoding
	enum.EnumCollation = types.EnumCollationUTF8Bin
	def := ctx.install(t, "select id, e as public_enum, s as public_set from enum_order_t")
	require.Equal(t, *enum, def.Columns[1].MetadataType())
	query := ctx.optimize(t, "select public_set, public_enum + 0 as numeric_enum, public_enum, public_set + 0 as numeric_set from subscriber.export")
	cols := GetResultColumnsFromPlan(&Plan{Plan: &planpb.Plan_Query{Query: query}})
	require.Len(t, cols, 4)
	require.Equal(t, "public_set", cols[0].OriginName)
	require.NotNil(t, cols[0].EnumSetResultType)
	require.Equal(t, "red,green,blue", cols[0].EnumSetResultType.Enumvalues)
	require.Equal(t, "public_enum", cols[2].OriginName)
	require.NotNil(t, cols[2].EnumSetResultType)
	require.Equal(t, types.EnumCollationUTF8Bin, cols[2].EnumSetResultType.EnumCollation)
	decoded, err := types.DecodeEnumMembers(cols[2].EnumSetResultType.Enumvalues, cols[2].EnumSetResultType.GetEnumEncoding())
	require.NoError(t, err)
	require.Equal(t, members, decoded)
	for _, i := range []int{1, 3} {
		require.Empty(t, cols[i].OriginName)
		require.Nil(t, cols[i].EnumSetResultType)
	}
}

func TestQueryPublicationOutputRejectsLocksAndHidesPhysicalSource(t *testing.T) {
	typ := Type{Id: int32(types.T_int32), NotNullable: true, AutoIncr: true}
	base := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, QueryPublicationRef: 1,
		TableDef: &TableDef{Name: "private_table", DbName: "private_db",
			Cols: []*ColDef{{Name: "private_col", Typ: typ, Primary: true}}}}
	output := &planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{0},
		ProjectList: []*Expr{GetColExpr(typ, 0, 0)}}
	outer := &planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{1}, ProjectList: []*Expr{GetColExpr(typ, 0, 0)}}
	q := &Query{Nodes: []*planpb.Node{base, output, outer}}
	require.Nil(t, findResultColumnSourceAtNode(q, 0, &ColRef{ColPos: 0}, make(map[int32]bool), false))

	ctx := NewMockCompilerContext2(gomock.NewController(t))
	ctx.EXPECT().GetContext().Return(context.Background()).AnyTimes()
	b := &QueryBuilder{compCtx: ctx, qry: q, ctxByNode: []*BindContext{nil, {queryPublicationOutput: true}, nil}}
	for _, root := range []int32{0, 1, 2} {
		targets, err := b.collectLockTargets(root, nil, lockpb.LockMode_Exclusive)
		require.ErrorContains(t, err, "locking reads of a query publication")
		require.Empty(t, targets)
	}
}

func TestQueryPublicationRejectsIcebergTimeTravel(t *testing.T) {
	ctx := newQueryPublicationPlanContext(t)
	ctx.install(t, "select id from publication_orders")
	for _, tc := range []struct {
		name    string
		sql     string
		errCode uint16
	}{
		{"snapshot", "select id from subscriber.export for iceberg snapshot 1", moerr.ErrInvalidInput},
		{"timestamp", "select id from subscriber.export for iceberg timestamp as of '2026-01-01 00:00:00'", moerr.ErrInvalidInput},
		{"named ref", "select id from subscriber.export for iceberg ref audit_branch", moerr.ErrInvalidInput},
		{"unknown table", "select id from subscriber.missing for iceberg snapshot 1", moerr.ErrNoSuchTable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
			require.True(t, moerr.IsMoErrCode(err, tc.errCode), "%v", err)
			if tc.errCode == moerr.ErrInvalidInput {
				require.ErrorContains(t, err, "FOR ICEBERG requires an Iceberg external table")
			}
		})
	}
	query := ctx.optimize(t, "select id from subscriber.export")
	require.Len(t, query.GetQueryPublicationReferences(), 1)
}

func newQueryPublicationPlanContext(t *testing.T) queryPublicationTestContext {
	t.Helper()
	mock, _ := mysqlModeOptimizer(t)
	meta := &SubscriptionMeta{AccountId: 42, DbName: "sales", SubName: "subscriber", Name: "export", QueryDatabaseId: 123}
	integer := Type{Id: int32(types.T_int32)}
	for _, source := range []struct {
		name string
		id   uint64
		cols []string
	}{
		{"publication_orders", 9100, []string{"id", "batch_key", "amount"}},
		{"publication_lines", 9101, []string{"id", "order_id"}},
	} {
		table := &TableDef{
			TblId: source.id, DbId: meta.QueryDatabaseId, Name: source.name, TableType: catalog.SystemOrdinaryRel,
			Name2ColIndex: make(map[string]int32, len(source.cols)),
			Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		}
		for i, name := range source.cols {
			col := &ColDef{Name: name, Typ: integer, Primary: i == 0, Seqnum: uint32(i)}
			col.Typ.NotNullable = col.Primary
			table.Cols = append(table.Cols, col)
			table.Name2ColIndex[name] = int32(i)
		}
		mock.ctxt.tables[source.name] = table
		mock.ctxt.objects[source.name] = &ObjectRef{Obj: int64(source.id), SchemaName: meta.DbName, ObjName: source.name}
	}
	return queryPublicationTestContext{MockCompilerContext: &mock.ctxt, subscription: meta}
}

func TestQueryPublicationParenthesizedCTEPageOrder(t *testing.T) {
	ctx := newQueryPublicationPlanContext(t)
	definition := ctx.install(t, "select id, amount as AmOuNt from publication_orders")
	require.Equal(t, []string{"id", "AmOuNt"}, ctx.optimize(t, "select * from subscriber.export").GetHeadings())
	const rootPage = "with q as (select 9 as v) (with q as (select 8 as v) select id from %s limit 2) order by %s + (select max(v) from q)"
	const nestedPage = "with n as (select 1 as k), q as (((with n as (select 2 as k) select id from %s as t) order by (select max(k) from n), t.%s desc limit 2) limit 1) select id from q"
	optimizeError := func(t *testing.T, sql string) uint16 {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		_, err = NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
		require.Error(t, err, "%s", sql)
		code, ok := moerr.GetMoErrCode(err)
		require.True(t, ok, "%v", err)
		return code
	}

	for _, tc := range []struct {
		name, page string
	}{
		{"unqualified order column", rootPage},
		{"order column with table alias", nestedPage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := ctx.optimize(t, fmt.Sprintf(tc.page, "subscriber.export", "amount"))
			require.Equal(t, []string{"id"}, query.GetHeadings())
			refs := query.GetQueryPublicationReferences()
			require.Len(t, refs, 1)
			require.Equal(t, "subscriber", refs[0].GetSubscriptionName())
			require.Equal(t, "export", refs[0].GetPublicationName())
			require.Equal(t, definition.ID, refs[0].GetDefinitionId())

			// batch_key exists on the physical table. In the subscription it
			// must fail like an absent column in the same pagination form.
			physical := ctx.optimize(t, fmt.Sprintf(tc.page, "publication_orders", "batch_key"))
			require.Empty(t, physical.GetQueryPublicationReferences())
			missing := optimizeError(t, fmt.Sprintf(tc.page, "publication_orders", "absent_order_column"))
			require.Equal(t, missing, optimizeError(t, fmt.Sprintf(tc.page, "subscriber.export", "batch_key")))
		})
	}

	t.Run("qualified star preserves public headings", func(t *testing.T) {
		query := ctx.optimize(t, "with q as (select 9 as v) (with q as (select 8 as v) select t.* from subscriber.export t limit 2) order by amount + (select max(v) from q)")
		require.Equal(t, []string{"id", "AmOuNt"}, query.GetHeadings())
		require.Len(t, query.GetQueryPublicationReferences(), 1)
	})
}

func TestQueryPublicationCatalogRelationColumnsScope(t *testing.T) {
	ctx := newQueryPublicationPlanContext(t)
	ctx.install(t, "select id, amount as AmOuNt from publication_orders")
	ctx.currentDatabase = "subscriber"
	builder := &QueryBuilder{compCtx: ctx}
	for _, tc := range []struct {
		name, schema, relation string
		scope                  BindContext
		iceberg                *tree.IcebergRefSpec
		want                   []string
	}{
		{name: "session default", relation: "export", want: []string{"id", "AmOuNt"}},
		{name: "effective database takes precedence", relation: "export", scope: BindContext{defaultDatabase: "sales"}},
		{name: "wrong relation name", schema: "subscriber", relation: "publication_orders_missing"},
		{name: "no subscription", schema: "sales", relation: "export"},
		{name: "inherited snapshot", schema: "subscriber", relation: "export", scope: BindContext{snapshot: &Snapshot{}}},
		{name: "iceberg reference", schema: "subscriber", relation: "export", iceberg: &tree.IcebergRefSpec{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			relation := tree.NewTableName(tree.Identifier(tc.relation), tree.ObjectNamePrefix{
				SchemaName: tree.Identifier(tc.schema), ExplicitSchema: tc.schema != "",
			}, nil)
			relation.IcebergRef = tc.iceberg
			scope := tc.scope
			scope.lower = 1
			require.Equal(t, tc.want, builder.catalogRelationColumns(&scope, relation))
		})
	}
}

// Only capture the expressions and boundaries under test. Projection elimination
// and join ordering can renumber nodes and columns without changing those boundaries.
func queryPublicationPredicateLocations(t *testing.T, query *Query) []string {
	t.Helper()
	var locations []string
	err := planpb.WalkQueryNodes(query, func(_ int32, node *planpb.Node) error {
		location := "residual"
		if node.NodeType == planpb.Node_TABLE_SCAN {
			location = node.ObjRef.GetObjName()
		} else if len(node.FilterList) != 0 {
			for input := node; len(input.Children) == 1; {
				input = query.Nodes[input.Children[0]]
				if input.Limit != nil {
					location = "residual above limit"
					break
				}
			}
		}
		for _, expr := range node.FilterList {
			if f := expr.GetF(); f != nil {
				locations = append(locations, location+" "+f.GetFunc().GetObjName())
			}
		}
		for _, expr := range node.OnList {
			if f := expr.GetF(); f != nil {
				locations = append(locations, node.JoinType.String()+" join "+f.GetFunc().GetObjName())
			}
		}
		return nil
	})
	require.NoError(t, err)
	return locations
}

func TestQueryPublicationUsesDerivedTablePredicates(t *testing.T) {
	ctx := newQueryPublicationPlanContext(t)
	for _, tc := range []struct {
		name, definition, outer string
		locations               []string
	}{
		{
			name: "non-key equality", definition: "select id, batch_key from publication_orders",
			outer:     "select d.id from %s d where d.batch_key = 42",
			locations: []string{"publication_orders ="},
		},
		{
			name: "range", definition: "select id from publication_orders",
			outer:     "select d.id from %s d where d.id > 42",
			locations: []string{"publication_orders >"},
		},
		{
			name: "computed projection", definition: "select id, amount + 1 as adjusted from publication_orders",
			outer:     "select d.id from %s d where d.adjusted > 42",
			locations: []string{"publication_orders >"},
		},
		{
			name: "join predicate", definition: "select o.id, l.id as line_id from publication_orders o join publication_lines l on o.id = l.order_id",
			outer:     "select d.id from %s d where d.line_id > 42",
			locations: []string{"INNER join =", "publication_lines >"},
		},
		{
			name: "null-extended side", definition: "select o.id, l.order_id from publication_orders o left join publication_lines l on o.id = l.order_id",
			outer:     "select d.id from %s d where d.order_id is null",
			locations: []string{"LEFT join =", "residual isnull"},
		},
		{
			name: "limit before outer predicate", definition: "select id, batch_key from publication_orders",
			outer:     "select id from (select id, batch_key from %s d order by id limit 2) q where batch_key = 42",
			locations: []string{"residual above limit ="},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			def := ctx.install(t, tc.definition)
			control := ctx.optimize(t, fmt.Sprintf(tc.outer, "("+def.SQL+")"))
			published := ctx.optimize(t, fmt.Sprintf(tc.outer, "subscriber.export"))
			require.Empty(t, control.QueryPublicationReferences)
			require.Len(t, published.QueryPublicationReferences, 1)
			want := queryPublicationPredicateLocations(t, control)
			require.ElementsMatch(t, tc.locations, want)
			require.ElementsMatch(t, want, queryPublicationPredicateLocations(t, published))
		})
	}
}

func TestQueryPublicationRetainsLogicalReferenceAfterJoinElimination(t *testing.T) {
	ctx := newQueryPublicationPlanContext(t)
	definition := ctx.install(t, "select id from publication_orders")
	for _, tc := range []struct {
		columns string
		hasScan bool
	}{
		{columns: "l.id"},
		{columns: "l.id, p.id", hasScan: true},
	} {
		t.Run(tc.columns, func(t *testing.T) {
			query := ctx.optimize(t, "select "+tc.columns+
				" from sales.publication_lines l left join subscriber.export p on l.order_id = p.id")
			hasScan := false
			err := planpb.WalkQueryNodes(query, func(_ int32, node *planpb.Node) error {
				if node.NodeType == planpb.Node_TABLE_SCAN && node.QueryPublicationRef != 0 {
					hasScan = true
				}
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, tc.hasScan, hasScan)
			require.Len(t, query.QueryPublicationReferences, 1)
			ref := query.QueryPublicationReferences[0]
			require.Equal(t, ctx.subscription.SubName, ref.SubscriptionName)
			require.Equal(t, ctx.subscription.Name, ref.PublicationName)
			require.Equal(t, definition.ID, ref.DefinitionId)
		})
	}
}

func TestQueryPublicationApproxCountKeepsSourceScan(t *testing.T) {
	ctx := newQueryPublicationPlanContext(t)
	table := ctx.tables["publication_orders"]
	for _, ref := range []uint32{0, 1} {
		builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, true)
		source := &planpb.Node{
			NodeType: planpb.Node_TABLE_SCAN, ObjRef: ctx.objects[table.Name], TableDef: table,
			QueryPublicationRef: ref,
		}
		call, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "approx_count", []*Expr{MakePlan2Int64ConstExprWithType(1)})
		require.NoError(t, err)
		aggregate := &planpb.Node{NodeType: planpb.Node_AGG, Children: []int32{0}, AggList: []*Expr{call}}
		builder.appendNode(source, nil)
		root := builder.appendNode(aggregate, nil)
		builder.rewriteStarApproxCount(root)

		if ref == 0 {
			require.Equal(t, "sum", aggregate.AggList[0].GetF().GetFunc().GetObjName())
			require.Equal(t, planpb.Node_FUNCTION_SCAN, builder.qry.Nodes[aggregate.Children[0]].NodeType)
		} else {
			require.Equal(t, "approx_count", aggregate.AggList[0].GetF().GetFunc().GetObjName())
			require.Same(t, source, builder.qry.Nodes[aggregate.Children[0]])
		}
	}
}

func TestQueryPublicationIndexScanIdentity(t *testing.T) {
	ctx := newQueryPublicationPlanContext(t)
	table := ctx.tables["publication_orders"]
	indexTable := catalog.SecondaryIndexTableNamePrefix + "batch"
	table.Indexes = []*IndexDef{
		{IndexName: "by_batch", IndexTableName: indexTable, TableExist: true, Parts: []string{"batch_key", catalog.CreateAlias("id")}},
	}
	hidden := makeTestIndexTableDef()
	hidden.Name = indexTable
	hidden.TblId = 9102
	hidden.DbId = table.DbId
	hidden.TableType = catalog.SystemIndexRel
	hidden.Pkey = &planpb.PrimaryKeyDef{PkeyColName: catalog.IndexTableIndexColName, Names: []string{catalog.IndexTableIndexColName}}
	hidden.Cols[1].Typ = table.Cols[0].Typ
	ctx.tables[indexTable] = hidden
	ctx.objects[indexTable] = &ObjectRef{Obj: int64(hidden.TblId), ObjName: indexTable}
	ctx.install(t, "select id, batch_key, amount from publication_orders")

	for _, tc := range []struct {
		name, selectSQL string
		backfill        bool
	}{
		{"covering", "select id from subscriber.export where batch_key = 42", false},
		{"backfill", "select amount from subscriber.export where batch_key = 42 and amount > 0", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := ctx.optimize(t, tc.selectSQL)
			var base, index, backfill *planpb.Node
			err := planpb.WalkQueryNodes(query, func(_ int32, node *planpb.Node) error {
				switch {
				case node.NodeType == planpb.Node_JOIN && node.JoinType == planpb.Node_INDEX:
					backfill = node
				case node.NodeType == planpb.Node_TABLE_SCAN && node.IndexScanInfo.IsIndexScan:
					index = node
				case node.NodeType == planpb.Node_TABLE_SCAN && node.ObjRef.GetObjName() == table.Name:
					base = node
				}
				return nil
			})
			require.NoError(t, err)
			require.NotNil(t, index)
			require.Equal(t, "by_batch", index.IndexScanInfo.IndexName)
			require.NotEmpty(t, index.FilterList)
			require.Equal(t, indexTable, index.ObjRef.GetObjName())
			require.Equal(t, uint32(1), index.QueryPublicationRef)
			require.Equal(t, ctx.subscription.AccountId, index.ObjRef.GetPubInfo().GetTenantId())
			require.Equal(t, ctx.subscription.DbName, index.ObjRef.GetSchemaName())
			if tc.backfill {
				require.NotNil(t, backfill)
				require.NotNil(t, base)
				require.Equal(t, []int32{base.NodeId, index.NodeId}, backfill.Children)
				require.Equal(t, index.QueryPublicationRef, base.QueryPublicationRef)
				require.Equal(t, index.ObjRef.GetPubInfo(), base.ObjRef.GetPubInfo())
				require.Equal(t, index.ScanSnapshot, base.ScanSnapshot)
				require.Contains(t, queryPublicationPredicateLocations(t, query), "publication_orders >")
			} else {
				require.Nil(t, base)
				require.Nil(t, backfill)
			}
		})
	}

	t.Run("unverified index is unavailable", func(t *testing.T) {
		hidden.DbId++
		t.Cleanup(func() { hidden.DbId-- })
		query := ctx.optimize(t, "select id from subscriber.export where batch_key = 42")
		require.Equal(t, []string{"publication_orders ="}, queryPublicationPredicateLocations(t, query))
		err := planpb.WalkQueryNodes(query, func(_ int32, node *planpb.Node) error {
			require.False(t, node.IndexScanInfo.IsIndexScan)
			if node.NodeType == planpb.Node_TABLE_SCAN {
				require.Equal(t, uint32(1), node.QueryPublicationRef)
				require.Equal(t, ctx.subscription.AccountId, node.ObjRef.GetPubInfo().GetTenantId())
			}
			return nil
		})
		require.NoError(t, err)
	})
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
			mock := newTestOptimizer(t)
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
	mock := newTestOptimizer(t)
	def := pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "a678a3c6-ae3a-4830-8841-c1fa95c33dc1", SQL: "select id, name from t",
		Sources: []pubsub.QueryPublicationSource{{
			Name: "t", LogicalID: 2, PhysicalID: 2,
			Columns: []pubsub.QueryPublicationColumn{{Name: "name", Sequence: 1}},
		}},
		Columns: []pubsub.QueryPublicationColumn{
			{Name: "export_id", Type: planpb.Type{Id: int32(types.T_int64)}},
			{Name: "ExportName", Type: planpb.Type{Id: int32(types.T_varchar), Width: 20}},
		},
	}
	raw, err := json.Marshal(def)
	require.NoError(t, err)
	ctx := &showQueryPublicationTestContext{
		subscriptionMetadataTestContext: subscriptionMetadataTestContext{
			MockCompilerContext: &mock.ctxt, lowerCaseTableNames: 1,
			subscription: &SubscriptionMeta{SubName: "logical_sub", Name: "export", QueryDefinition: string(raw), QueryDatabaseId: 42},
		},
		source: &TableDef{DbId: 42, LogicalId: 2, TblId: 7, TableType: catalog.SystemOrdinaryRel,
			Cols: []*ColDef{{Name: "name", Seqnum: 1}, {Name: "other", Seqnum: 2}}},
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

	// An unrelated rename and a replacement physical table with the same
	// logical identity leave the exported schema visible.
	ctx.source.Cols[1].Name = "renamed_other"
	relation, err := queryPublicationTableRelation(ctx, ctx.subscription)
	require.NoError(t, err)
	require.Equal(t, "(SELECT 'export' AS relname) exported", relation)

	// Renaming the exported column in place keeps the sequence but makes
	// the frozen name unavailable to every SHOW path.
	ctx.source.Cols[0].Name = "renamed_name"
	relation, err = queryPublicationTableRelation(ctx, ctx.subscription)
	require.NoError(t, err)
	require.Equal(t, "(SELECT 'export' AS relname WHERE FALSE) exported", relation)
	for _, sql := range []string{"show columns from logical_sub.export", "show column_number from logical_sub.export"} {
		t.Run(sql+" after rename", func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = BuildPlan(ctx, stmt, false, nil)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
		})
	}
}

type showQueryPublicationTestContext struct {
	subscriptionMetadataTestContext
	source *TableDef
}

func (c *showQueryPublicationTestContext) ResolveQueryPublicationSource(_ *SubscriptionMeta, name string, _ *Snapshot) (*ObjectRef, *TableDef, error) {
	if name != "t" {
		return nil, nil, moerr.NewNoSuchTable(c.GetContext(), "source", name)
	}
	return &ObjectRef{ObjName: name, Obj: int64(c.source.TblId)}, c.source, nil
}
