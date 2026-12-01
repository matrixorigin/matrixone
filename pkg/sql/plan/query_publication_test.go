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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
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
				formatted := tree.StringWithOpts(cp, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString())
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
	require.False(t, QueryPublicationContractMatches(expected, definition(10, 12, column), true))
	require.True(t, QueryPublicationContractMatches(expected, definition(10, 11, column), true))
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
	return ctx.Resolve(meta.DbName, name, snapshot)
}

func TestQueryPublicationRejectsSessionDependentSetTruth(t *testing.T) {
	for _, mode := range []string{"", "MATRIXONE_NATIVE"} {
		mock := newMySQLSpecialOrderMock()
		mock.ctxt.sqlModeOverride = &mode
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
	members, encoding, err := types.EncodeEnumMembers([]string{""})
	require.NoError(t, err)
	declared := Type{Id: int32(types.T_enum), Enumvalues: members, EnumEncoding: encoding}
	display, err := makeEnumOrSetDisplayValue(t.Context(), GetColExpr(declared, 1, 0))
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
		ProjectList: []*Expr{GetColExpr(typ, 0, 0)},
		QueryPublicationOutput: &planpb.QueryPublicationOutput{
			Reference: 1, ColumnNames: []string{"exported"}, ColumnMetadata: []*planpb.QueryPublicationColumnMetadata{{Width: 32}},
		},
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
	require.Equal(t, "public", col.TblName)
	require.False(t, col.Primary)
	require.False(t, col.Typ.AutoIncr)
	require.True(t, col.Typ.NotNullable)
	require.Equal(t, int32(32), col.GetQueryPublicationMetadata().GetWidth())
	require.NotSame(t, output.QueryPublicationOutput.ColumnMetadata[0], col.QueryPublicationMetadata)

	// An outer join can null-extend the exported result even though its
	// original frozen column is NOT NULL.
	p.GetQuery().Nodes[2].ProjectList[0].Typ.NotNullable = false
	cols = GetResultColumnsFromPlan(p)
	require.False(t, cols[0].Typ.NotNullable)
	require.Equal(t, int32(32), cols[0].GetQueryPublicationMetadata().GetWidth())

	for _, root := range []int32{0, 1, 2} {
		require.True(t, queryPublicationBelow(q, root))
	}
}

func TestQueryPublicationAuthorArithmeticSignature(t *testing.T) {
	mock := NewMockOptimizer(false)
	ctx := queryPublicationTestContext{MockCompilerContext: &mock.ctxt}
	mock.ctxt.objects["terms"] = &ObjectRef{Obj: 9030, ObjName: "terms"}
	mock.ctxt.tables["terms"] = &TableDef{
		TblId: 9030, DbId: 70, Name: "terms", TableType: catalog.SystemOrdinaryRel,
		Cols: []*ColDef{
			{Name: "numerator", Seqnum: 0, Typ: Type{Id: int32(types.T_decimal64), Width: 12, Scale: 2, NotNullable: true}},
			{Name: "denominator", Seqnum: 1, Typ: Type{Id: int32(types.T_decimal64), Width: 9, NotNullable: true}},
			{Name: "a", Seqnum: 2, Typ: Type{Id: int32(types.T_uint32), Width: 32, Scale: -1, NotNullable: true}},
			{Name: "b", Seqnum: 3, Typ: Type{Id: int32(types.T_uint32), Width: 32, Scale: -1, NotNullable: true}},
		},
	}
	meta := &SubscriptionMeta{DbName: "sales", Name: "export", QueryDatabaseId: 70}
	stmt, err := mysql.ParseOne(t.Context(), "select numerator/denominator as quotient, a-b as delta from terms", 1)
	require.NoError(t, err)
	defer stmt.Free()
	definition, err := BuildQueryPublicationDefinition(ctx, stmt.(*tree.Select), meta, 1, "NO_UNSIGNED_SUBTRACTION", 8)
	require.NoError(t, err)
	require.Len(t, definition.Columns, 2)
	require.Equal(t, Type{Id: int32(types.T_decimal128), Width: 20, Scale: 10}, definition.Columns[0].Type)
	require.Equal(t, Type{Id: int32(types.T_int64), Width: 64, Scale: -1, NotNullable: true}, definition.Columns[1].Type)
	reboundSQL, err := ParseQueryPublicationSelect(t.Context(), definition)
	require.NoError(t, err)
	defer reboundSQL.Free()
	subscriberMode := ""
	mock.ctxt.sqlModeOverride = &subscriberMode
	rebound, err := RebindQueryPublicationDefinition(ctx, reboundSQL, meta, nil, definition)
	require.NoError(t, err)
	require.True(t, QueryPublicationContractMatches(definition, rebound, true))
}

func TestQueryPublicationComparisonTimestampDomain(t *testing.T) {
	ts := GetColExpr(Type{Id: int32(types.T_timestamp)}, 0, 0)
	datetime := GetColExpr(Type{Id: int32(types.T_datetime)}, 0, 1)
	text := GetColExpr(Type{Id: int32(types.T_varchar)}, 0, 2)
	require.False(t, queryPublicationComparisonIsStable("=", []*Expr{ts, datetime}))
	require.False(t, queryPublicationComparisonIsStable("between", []*Expr{ts, ts, text}))
	require.True(t, queryPublicationComparisonIsStable("<=>", []*Expr{ts, &Expr{}}))
	require.True(t, queryPublicationComparisonIsStable(">=", []*Expr{ts, ts}))
	list := &Expr{Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*Expr{ts, text}}}}
	require.False(t, queryPublicationComparisonIsStable("not_in", []*Expr{ts, list}))
}

func TestQueryPublicationArithmeticCatalogSignatures(t *testing.T) {
	mock := NewMockOptimizer(false)
	ctx := queryPublicationTestContext{MockCompilerContext: &mock.ctxt}
	mock.ctxt.objects["terms"] = &ObjectRef{Obj: 9030, ObjName: "terms"}
	def := &TableDef{TblId: 9030, DbId: 70, Name: "terms", TableType: catalog.SystemOrdinaryRel}
	for i, c := range []struct {
		name         string
		oid          types.T
		width, scale int32
	}{
		{"a", types.T_decimal64, 8, 2}, {"b", types.T_decimal64, 12, 2}, {"w", types.T_decimal128, 34, 10},
		{"u", types.T_uint32, 32, -1}, {"v", types.T_uint32, 32, -1},
		{"i", types.T_int32, 32, -1}, {"j", types.T_int32, 32, -1}, {"f", types.T_float64, 0, 0},
	} {
		def.Cols = append(def.Cols, &ColDef{Name: c.name, Seqnum: uint32(i), Typ: Type{Id: int32(c.oid), Width: c.width, Scale: c.scale}})
	}
	mock.ctxt.tables["terms"] = def
	meta := &SubscriptionMeta{DbName: "sales", Name: "export", QueryDatabaseId: 70}
	for _, c := range []struct {
		expr         string
		oid          types.T
		width, scale int32
	}{
		{"a+b", types.T_decimal64, 18, 2}, {"b-a", types.T_decimal64, 18, 2},
		{"a*b", types.T_decimal128, 20, 4}, {"a/b", types.T_decimal128, 18, 10},
		{"a DIV b", types.T_int64, 9, 0}, {"b DIV a", types.T_int64, 13, 0},
		{"(a DIV b) + (b DIV a)", types.T_int64, 9, 0},
		{"(b DIV a) * (a DIV b)", types.T_int64, 13, 0},
		{"(a DIV u) + (b DIV u)", types.T_uint64, 6, 0},
		{"(b DIV u) * (a DIV u)", types.T_uint64, 10, 0},
		{"a % b", types.T_decimal64, 12, 2}, {"b % a", types.T_decimal64, 12, 2},
		{"u+v", types.T_uint64, 64, -1}, {"u-v", types.T_int64, 64, -1},
		{"u/v", types.T_float64, 0, 0}, {"u DIV v", types.T_int64, 0, 0}, {"u%v", types.T_uint32, 32, -1},
		{"i+u", types.T_uint64, 64, -1}, {"i-u", types.T_int64, 64, -1},
		{"a+i", types.T_decimal128, 13, 2}, {"a*i", types.T_decimal128, 18, 2},
		{"a DIV i", types.T_int64, 7, 0}, {"a DIV u", types.T_uint64, 6, 0},
		{"a%i", types.T_decimal128, 10, 2}, {"w+b", types.T_decimal128, 35, 10},
		{"w*b", types.T_decimal256, 46, 12}, {"w/b", types.T_decimal256, 44, 18},
		{"w DIV b", types.T_int64, 20, 0}, {"w%b", types.T_decimal128, 34, 10},
		{"i-j", types.T_int32, 32, -1}, {"i/j", types.T_float64, 0, 0},
		{"a+f", types.T_float64, 0, 2}, {"a/f", types.T_float64, 0, 2},
		{"a DIV f", types.T_int64, 0, 0}, {"a%f", types.T_float64, 0, 2},
		{"+a", types.T_decimal64, 8, 2}, {"-a", types.T_decimal64, 8, 2},
	} {
		t.Run(c.expr, func(t *testing.T) {
			parsed, err := mysql.ParseOne(t.Context(), "select "+c.expr+" as result from terms", 1)
			require.NoError(t, err)
			defer parsed.Free()
			frozen, err := BuildQueryPublicationDefinition(ctx, parsed.(*tree.Select), meta, 1, "NO_UNSIGNED_SUBTRACTION", 8)
			require.NoError(t, err)
			require.Len(t, frozen.Columns, 1)
			require.Equal(t, Type{Id: int32(c.oid), Width: c.width, Scale: c.scale}, frozen.Columns[0].Type)
		})
	}
}

func TestQueryPublicationMetadataProjectionKeepsSpatialDomain(t *testing.T) {
	columns := &TableDef{Cols: []*ColDef{{Name: "data_type"}, {Name: "column_type"}, {Name: "srs_id"}}}
	sql := queryPublicationMetadataSQL("columns", columns)
	require.Contains(t, sql, "AS `data_type`")
	require.Contains(t, sql, "AS `column_type`")
	require.Contains(t, sql, "like '% SRID %'")
	require.Contains(t, sql, "cast(split_part(upper(mo_show_visible_bin(type_bin,3)), ' SRID ', 2) as bigint)")
	stmt, err := mysql.ParseOne(t.Context(), sql, 1)
	require.NoError(t, err)
	stmt.Free()
}

func TestQueryPublicationGuardedDivisorKeepsOneOperand(t *testing.T) {
	typeFloat := Type{Id: int32(types.T_float64), NotNullable: true}
	left := GetColExpr(typeFloat, 1, 0)
	right := GetColExpr(typeFloat, 1, 1)
	var err error
	for range 12 {
		right, err = bindQueryPublicationGuardedDivisor(t.Context(), "/", []*Expr{left, right})
		require.NoError(t, err)
	}
	count := 0
	walkQueryPublicationExpr(right, func(e *Expr) {
		if e.GetCol() != nil {
			count++
		}
		if f := e.GetF(); f != nil && f.GetFunc().GetObjName() == "nullif" {
			require.Len(t, f.GetArgs(), 1)
			require.False(t, e.Typ.NotNullable)
		}
	})
	require.Equal(t, 13, count)
}

func TestQueryPublicationArithmeticExplicitNullOperands(t *testing.T) {
	for _, op := range []string{"/", "%"} {
		col := GetColExpr(Type{Id: int32(types.T_decimal64), Width: 8, Scale: 2}, 1, 0)
		null := makePlan2NullConstExprWithType()
		for _, operands := range [][]*Expr{{col, null}, {null, col}} {
			folded, err := bindQueryPublicationGuardedDivisor(t.Context(), op, operands)
			require.NoError(t, err)
			require.True(t, isNullExpr(folded))
		}
	}
	mock := NewMockOptimizer(false)
	ctx := queryPublicationTestContext{MockCompilerContext: &mock.ctxt}
	mock.ctxt.objects["terms"] = &ObjectRef{Obj: 9030, ObjName: "terms"}
	mock.ctxt.tables["terms"] = &TableDef{
		TblId: 9030, DbId: 70, Name: "terms", TableType: catalog.SystemOrdinaryRel,
		Cols: []*ColDef{
			{Name: "id", Seqnum: 0, Typ: Type{Id: int32(types.T_int32), Width: 32, Scale: -1}},
			{Name: "amount", Seqnum: 1, Typ: Type{Id: int32(types.T_decimal64), Width: 8, Scale: 2}},
			{Name: "qty", Seqnum: 2, Typ: Type{Id: int32(types.T_uint32), Width: 32, Scale: -1}},
		},
	}
	meta := &SubscriptionMeta{DbName: "sales", Name: "export", QueryDatabaseId: 70}
	statement, err := mysql.ParseOne(t.Context(), "select id, qty div id as quotient from terms "+
		"where (amount / null) is null and (null % amount) is null and (id div null) is null", 1)
	require.NoError(t, err)
	defer statement.Free()
	frozen, err := BuildQueryPublicationDefinition(ctx, statement.(*tree.Select), meta, 1, "", 4)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_int32), frozen.Columns[0].Type.Id)
	require.Equal(t, Type{Id: int32(types.T_int64)}, frozen.Columns[1].Type)
	require.Len(t, frozen.Sources[0].Columns, 3)
}

func TestQueryPublicationOriginSurvivesTransparentWindowOutput(t *testing.T) {
	textType := Type{Id: int32(types.T_varchar), Width: 6, NotNullable: true}
	rowNumber := Type{Id: int32(types.T_int64), NotNullable: true}
	declared := &Type{Id: int32(types.T_enum), Enumvalues: "ready,paused"}
	metadata := &planpb.QueryPublicationColumnMetadata{DeclaredType: declared, Charset: 3}
	export := &Node{
		NodeType:    planpb.Node_PROJECT,
		ProjectList: []*Expr{GetColExpr(textType, 0, 0)},
		QueryPublicationOutput: &planpb.QueryPublicationOutput{
			Reference: 1, ColumnNames: []string{"status"}, ColumnMetadata: []*planpb.QueryPublicationColumnMetadata{metadata},
		},
	}
	partition := &Node{NodeType: planpb.Node_PARTITION, Children: []int32{0}, ProjectList: []*Expr{GetColExpr(textType, 0, 0)}}
	window := &Node{
		NodeType: planpb.Node_WINDOW, Children: []int32{1},
		ProjectList: []*Expr{GetColExpr(textType, 0, 0), GetColExpr(rowNumber, -1, 0)},
	}
	outer := &Node{
		NodeType: planpb.Node_PROJECT, Children: []int32{2},
		ProjectList: []*Expr{GetColExpr(rowNumber, 0, 1), GetColExpr(textType, 0, 0)},
	}
	plan := &Plan{Plan: &planpb.Plan_Query{Query: &Query{
		StmtType: planpb.Query_SELECT, Steps: []int32{3}, Headings: []string{"rn", "s"},
		Nodes:                      []*Node{export, partition, window, outer},
		QueryPublicationReferences: []*planpb.QueryPublicationReference{{SubscriptionName: "sub", PublicationName: "export"}},
	}}}
	columns := GetResultColumnsFromPlan(plan)
	require.Len(t, columns, 2)
	require.Nil(t, columns[0].QueryPublicationMetadata)
	require.Empty(t, columns[0].DbName)
	require.Equal(t, "status", columns[1].OriginName)
	require.Equal(t, "sub", columns[1].DbName)
	require.Equal(t, "export", columns[1].TblName)
	require.Equal(t, metadata, columns[1].QueryPublicationMetadata)
}
