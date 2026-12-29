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
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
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

func TestQueryPublicationAuthorSelectDiagnostics(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id from terms")
	for _, tc := range []struct {
		name string
		sql  string
		want string
	}{
		{"aggregate", "select count(*) from terms group by id", "COUNT in SELECT list"},
		{"case", "select case when id > 0 then 1 else 0 end from terms", "CASE in SELECT list"},
		{"scalar function", "select lower(amount) from terms", "LOWER in SELECT list"},
		{"json function", "select json_extract(amount, '$.private') from terms", "JSON_EXTRACT in SELECT list"},
		{"first nested operand", "select (id + abs(amount)) + lower(amount) from terms", "ABS in SELECT list"},
		{"first projection", "select id, lower(amount), count(*) from terms order by id", "LOWER in SELECT list"},
		{"where", "select id from terms where false and (id > abs(amount))", "ABS in WHERE"},
		{"join on", "select a.id from terms a join terms b on (b.id = abs(a.id)) where rand() > 0", "ABS in JOIN ON"},
		{"bit truth operand", "select id from terms where id > 0 and not (b'1')", "BIT or hexadecimal literal in WHERE"},
		{"from subquery", "select d.id from (select id from terms) d where rand() > 0", "subquery in FROM"},
		{"subquery on join right side", "select a.id from terms a join (select id from terms) b on a.id = b.id", "subquery in FROM"},
		{"distinct", "select distinct lower(amount) from terms", "DISTINCT in SELECT"},
		{"select modifier", "select all id from terms", "SELECT modifier"},
		{"parenthesized select", "(select id from terms)", "parenthesized SELECT"},
		{"perform", "perform select id from terms", "PERFORM"},
		{"comma join", "select a.id from terms a, terms b where rand() > 0", "join without an ON condition in FROM"},
		{"cross join", "select a.id from terms a cross join terms b", "join without an ON condition in FROM"},
		{"right join", "select a.id from terms a right join terms b on a.id = b.id", "RIGHT join in FROM"},
		{"index hint", "select id from terms force index (primary)", "index hint in FROM"},
		{"comparison", "select id from terms where amount like '1%'", "LIKE in WHERE"},
		{"cast", "select id from terms where cast(amount as signed) > 0", "cast expression in WHERE"},
		{"range", "select id from terms where amount between 0 and 9", "BETWEEN in WHERE"},
		{"tuple", "select (id, amount) from terms", "tuple in SELECT list"},
		{"is true", "select id from terms where (amount > 0) is true", "IS TRUE in WHERE"},
		{"is not true", "select id from terms where (amount > 0) is not true", "IS NOT TRUE in WHERE"},
		{"is false", "select id from terms where (amount > 0) is false", "IS FALSE in WHERE"},
		{"is not false", "select id from terms where (amount > 0) is not false", "IS NOT FALSE in WHERE"},
		{"is unknown", "select id from terms where (amount > 0) is unknown", "IS UNKNOWN in WHERE"},
		{"is not unknown", "select id from terms where (amount > 0) is not unknown", "IS NOT UNKNOWN in WHERE"},
		{"session variable", "select a.id from terms a join terms b on b.id = @selected_id", "variable reference in JOIN ON"},
		{"unary operator", "select ~amount from terms", "~ in SELECT list"},
		{"binary operator", "select amount | 1 from terms", "| in SELECT list"},
		{"group by", "select id from terms group by id order by id", "GROUP BY"},
		{"having", "select id from terms having id > 0", "HAVING"},
		{"time window", "select id from terms interval(id, 1, second) order by id", "time window"},
		{"order by", "select id from terms order by id limit 1", "ORDER BY"},
		{"rank option", "select id from terms by rank with option 'mode=test'", "rank options"},
		{"export", "select id from terms into outfile 'publication.csv'", "INTO"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = BuildQueryPublicationDefinition(ctx, stmt.(*tree.Select), ctx.meta, 1, "", 4)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
			require.EqualError(t, err, "not supported: query publication SELECT contains "+tc.want)
		})
	}
}

func TestQueryPublicationSubscriberSelectErrorStaysGeneric(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id from terms")
	def, err := pubsub.DecodeQueryPublication(ctx.meta.QueryDefinition)
	require.NoError(t, err)
	def.SQL = "select count(*) from terms where amount > 10"
	encoded, err := json.Marshal(def)
	require.NoError(t, err)
	ctx.meta.QueryDefinition = string(encoded)

	stmt, err := mysql.ParseOne(t.Context(), "select id from sub.export", 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = bindAndOptimizeSelectQuery(planpb.Query_SELECT, ctx, stmt.(*tree.Select), false, false)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
	require.EqualError(t, err, "invalid input: query publication result export is unavailable")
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
			{"select id from enum_order_t where s", true},
			{"select a.id from enum_order_t a join enum_order_t b on (b.s)", true},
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

func TestQueryPublicationSetNumericComparisonKeepsDeclaration(t *testing.T) {
	for _, domain := range []struct {
		name      string
		collation uint32
	}{
		{"legacy", types.EnumCollationLegacy},
		{"collated", types.EnumCollationGeneralCI},
	} {
		for _, mode := range []struct{ name, sqlMode string }{
			{"mysql", ""},
			{"native", "MATRIXONE_NATIVE"},
		} {
			t.Run(domain.name+"/"+mode.name, func(t *testing.T) {
				mock := newMySQLSpecialOrderMock()
				mock.ctxt.sqlModeOverride = &mode.sqlMode
				ctx := queryPublicationTestContext{MockCompilerContext: &mock.ctxt}
				table := mock.ctxt.tables["enum_order_t"]
				table.DbId = 123
				table.TableType = catalog.SystemOrdinaryRel
				table.Cols[2].Typ.EnumCollation = domain.collation
				declared := table.Cols[2].Typ
				meta := &SubscriptionMeta{DbName: "sales", Name: "export", QueryDatabaseId: table.DbId}

				for _, test := range []struct{ name, predicate string }{
					{"bitmap_and_label", "s = 'green' and s = 2"},
					{"reversed_range", "1 < s"},
					{"numeric_column", "s = id"},
					{"negative", "s <> -1"},
					{"signed_expression", "s > id - 2"},
					{"null_safe", "s <=> null"},
				} {
					t.Run(test.name, func(t *testing.T) {
						sql := "select s from enum_order_t where " + test.predicate
						stmts, err := mysql.ParseWithSQLMode(t.Context(), sql, 1, mysql.SessionSQLModeForParser(mode.sqlMode))
						require.NoError(t, err)
						defer stmts[0].Free()
						def, err := BuildQueryPublicationDefinition(ctx, stmts[0].(*tree.Select), meta, 1, mode.sqlMode, 4)
						require.NoError(t, err)
						require.Len(t, def.Columns, 1)
						require.Equal(t, &declared, def.Columns[0].DeclaredType)
						if domain.collation == types.EnumCollationLegacy {
							require.False(t, def.Columns[0].Type.CollationCoercibilitySet)
							require.Zero(t, def.Columns[0].Type.CollationCoercibility)
						}
						require.Len(t, def.Sources, 1)
						for _, col := range def.Sources[0].Columns {
							if col.Name == "s" {
								require.Equal(t, declared, col.Type)
								return
							}
						}
						t.Fatal("SET source column missing from publication contract")
					})
				}
			})
		}
	}
}

func TestSetBitmapComparisonPreservesSignedExpression(t *testing.T) {
	declared := Type{Id: int32(types.T_uint64), Enumvalues: "red,green", EnumCollation: types.EnumCollationUTF8Bin}
	bitmap := GetColExpr(declared, 1, 0)
	id := GetColExpr(Type{Id: int32(types.T_int64)}, 1, 1)
	signed, err := BindFuncExprImplByPlanExpr(t.Context(), "-", []*Expr{id, makePlan2Int64ConstExprWithType(2)})
	require.NoError(t, err)
	require.Equal(t, int32(types.T_int64), signed.Typ.Id)

	for _, args := range [][]*Expr{{bitmap, signed}, {signed, bitmap}} {
		expr, err := BindFuncExprImplByPlanExpr(t.Context(), "<", args)
		require.NoError(t, err)
		operands := expr.GetF().GetArgs()
		require.Len(t, operands, 2)
		for _, operand := range operands {
			require.Equal(t, int32(types.T_decimal128), operand.Typ.Id)
		}
	}
	require.Equal(t, declared, bitmap.Typ)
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

	// A cast can retain the ordinal while changing the member encoding.
	legacy := declared
	legacy.Enumvalues, legacy.EnumEncoding = "", types.EnumEncodingLegacy
	require.True(t, queryPublicationCastIsStable(GetColExpr(legacy, 1, 0), declared))
	differentCollation := declared
	differentCollation.EnumCollation = types.EnumCollationGeneralCI
	require.False(t, queryPublicationCastIsStable(GetColExpr(declared, 1, 0), differentCollation))

	// A zero-width string column is not proof that a cast cannot truncate it.
	require.False(t, queryPublicationCastIsStable(
		GetColExpr(Type{Id: int32(types.T_char)}, 1, 0), Type{Id: int32(types.T_varchar), Width: 1}))
}

func TestQueryPublicationPhysicalCollation(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id from terms")
	table := ctx.tables["terms"]
	col := &ColDef{Name: "bin_text", Seqnum: 2, Typ: Type{
		Id: int32(types.T_varchar), Width: 10, Scale: types.UTF8MB4BinColumnScale,
	}}
	table.Name2ColIndex[col.Name] = int32(len(table.Cols))
	table.Cols = append(table.Cols, col)
	stmt, err := mysql.ParseOne(t.Context(), "select bin_text from sales.terms", 1)
	require.NoError(t, err)
	defer stmt.Free()
	frozen, err := BuildQueryPublicationDefinition(ctx, stmt.(*tree.Select), ctx.meta, 1, "", 4)
	require.NoError(t, err)
	require.Len(t, frozen.Sources, 1)
	require.Len(t, frozen.Sources[0].Columns, 1)
	source := frozen.Sources[0].Columns[0]
	require.True(t, source.MatchesSourceColumn(col))
	changed := *col
	changed.Typ.Scale = 0
	require.False(t, source.MatchesSourceColumn(&changed))
}

func TestQueryPublicationEmptyEnumLabelKeepsResultMetadata(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id from terms")
	members, encoding, err := types.EncodeEnumMembers([]string{""})
	require.NoError(t, err)
	declared := Type{Id: int32(types.T_enum), Enumvalues: members, EnumEncoding: encoding, NotNullable: true}
	table := ctx.tables["terms"]
	table.Name2ColIndex["empty_label"] = int32(len(table.Cols))
	table.Cols = append(table.Cols, &ColDef{Name: "empty_label", Seqnum: 2, Typ: declared})
	freezeQueryPublicationForTest(t, ctx, "select id, empty_label from sales.terms where amount > 2")

	for _, sql := range []string{
		"select empty_label as label, concat(empty_label, '') as computed from sub.export",
		"select e as label, concat(e, '') as computed from (select empty_label as e from sub.export) p",
		"select e as label, concat(e, '') as computed from (select distinct empty_label as e from sub.export) p",
	} {
		p := planQueryPublicationForTest(t, ctx, sql)
		columns := GetResultColumnsFromPlan(p)
		require.Len(t, columns, 2)
		require.Equal(t, "label", columns[0].Name)
		require.Equal(t, "empty_label", columns[0].OriginName)
		require.Equal(t, "sub", columns[0].DbName)
		require.Equal(t, "export", columns[0].TblName)
		resultType := columns[0].GetQueryPublicationMetadata().GetDeclaredType()
		require.NotNil(t, resultType)
		require.Equal(t, declared.Id, resultType.Id)
		require.True(t, sameTypeMemberDomain(&declared, resultType))
		require.Nil(t, columns[1].QueryPublicationMetadata)
	}

	grouped := planQueryPublicationForTest(t, ctx, "select empty_label, count(*) from sub.export group by empty_label")
	var ordinalGroup bool
	for _, node := range reachableIndexOrderNodes(grouped) {
		for _, key := range node.GroupBy {
			ordinalGroup = ordinalGroup || key.Typ.Id == int32(types.T_enum)
		}
	}
	require.True(t, ordinalGroup, "grouping still distinguishes an empty ENUM member from the error ordinal")
}

func TestQueryPublicationOutputProtectsMetadataAndLocks(t *testing.T) {
	typ := Type{Id: int32(types.T_int32), NotNullable: true}
	base := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, QueryPublicationRef: 1,
		TableDef: &TableDef{Name: "private_table", DbName: "private_db",
			Cols: []*ColDef{{Name: "private_col", Typ: Type{Id: typ.Id, NotNullable: true, AutoIncr: true}, Primary: true}}}}
	output := &planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{0},
		ProjectList: []*Expr{GetColExpr(typ, 0, 0)}, GroupByHashKey: []int32{1},
	}
	outer := &planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{1}, ProjectList: []*Expr{GetColExpr(typ, 0, 0)}}
	q := &Query{StmtType: planpb.Query_SELECT, Steps: []int32{2}, Nodes: []*planpb.Node{base, output, outer}, Headings: []string{"outer_alias"},
		HasQueryPublicationMetadata: true,
		QueryPublicationReferences: []*planpb.QueryPublicationReference{{SubscriptionName: "local", PublicationName: "public",
			OriginViews: []string{"outer_view"}}},
		QueryPublicationResultColumns: []*planpb.QueryPublicationResultColumn{{Reference: 1, Name: "exported",
			Metadata: &planpb.QueryPublicationColumnMetadata{Width: 32}}}}
	// Field 27 was already assigned to the warning count on 4.2 (varint 3).
	require.NoError(t, q.Unmarshal([]byte{0xd8, 0x01, 0x03}))
	// 4.2 uses field 28 for a length-delimited ResultColumnOrigin (column "id").
	require.NoError(t, q.Unmarshal([]byte{0xe2, 0x01, 0x04, 0x22, 0x02, 'i', 'd'}))
	copy := DeepCopyQuery(q)
	require.Equal(t, uint32(3), copy.WarningExpressionCount)
	require.NotSame(t, q.QueryPublicationResultColumns[0].Metadata, copy.QueryPublicationResultColumns[0].Metadata)
	copy.Nodes[1].GroupByHashKey[0] = 2
	copy.QueryPublicationReferences[0].OriginViews[0] = "copied_view"
	require.Equal(t, []int32{1}, q.Nodes[1].GroupByHashKey)
	require.Equal(t, []string{"outer_view"}, q.QueryPublicationReferences[0].OriginViews)
	wire, err := copy.Marshal()
	require.NoError(t, err)
	var decoded Query
	require.NoError(t, decoded.Unmarshal(wire))
	require.Equal(t, uint32(3), decoded.WarningExpressionCount)
	require.Equal(t, []planpb.ResultColumnOrigin{{Column: "id"}}, decoded.ResultOrigins)
	require.True(t, decoded.HasQueryPublicationMetadata)
	require.Equal(t, []int32{2}, decoded.Nodes[1].GroupByHashKey)
	require.Equal(t, []string{"copied_view"}, decoded.QueryPublicationReferences[0].OriginViews)
	p := &Plan{Plan: &planpb.Plan_Query{Query: &decoded}}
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

func TestQueryPublicationResultMetadataWithLocalSource(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id from terms")
	table := ctx.tables["terms"]
	table.Cols[0].Typ.AutoIncr = true
	table.Cols[1].Unique = true
	table.Cols[1].NotNull = true
	freezeQueryPublicationForTest(t, ctx, "select id as public_id, amount as public_amount from terms")

	for _, tc := range []struct {
		name, sql                     string
		publicNullable, localNullable bool
	}{
		{"direct", "select l.id, l.amount, p.public_id, p.public_amount from sales.terms l join sub.export p on l.id=p.public_id", false, false},
		{"published nullable side", "select l.id, l.amount, p.public_id, p.public_amount from sales.terms l left join (select public_id, public_amount from sub.export) p on l.id=p.public_id", true, false},
		{"local nullable side", "select l.id, l.amount, p.public_id, p.public_amount from sub.export p left join sales.terms l on p.public_id=l.id", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := planQueryPublicationForTest(t, ctx, tc.sql)
			cols := GetResultColumnsFromPlan(p)
			require.Len(t, cols, 4)
			require.True(t, cols[0].Primary)
			require.True(t, cols[0].Typ.AutoIncr)
			require.Equal(t, !tc.localNullable, cols[0].Typ.NotNullable)
			require.True(t, cols[1].Unique)
			require.Equal(t, !tc.localNullable, cols[1].Typ.NotNullable)
			for _, col := range cols[2:] {
				require.NotNil(t, col.QueryPublicationMetadata)
				require.Equal(t, "sub", col.DbName)
				require.Equal(t, "export", col.TblName)
				require.Equal(t, col.Name, col.OriginName)
				require.False(t, col.Primary)
				require.False(t, col.Unique)
				require.False(t, col.Typ.AutoIncr)
				require.Equal(t, !tc.publicNullable, col.Typ.NotNullable)
			}
		})
	}
}

func TestQueryPublicationUnsignedSubtractionModeIsolation(t *testing.T) {
	for _, tc := range []struct {
		name, storedMode, subscriberMode string
		publicType, localType            types.T
	}{
		{"signed publication", mysql.SQLModeNoUnsignedSubtraction, "", types.T_int64, types.T_uint32},
		{"signed subscriber", "", mysql.SQLModeNoUnsignedSubtraction, types.T_uint32, types.T_int64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newQueryPublicationOptimizerContext(t, "select id from terms")
			for _, col := range ctx.tables["terms"].Cols {
				col.Typ.Id = int32(types.T_uint32)
			}
			ctx.sqlModeOverride = &tc.subscriberMode
			stmt, err := mysql.ParseOne(t.Context(), "select amount-id as delta from terms", 1)
			require.NoError(t, err)
			defer stmt.Free()
			definition, err := BuildQueryPublicationDefinition(ctx, stmt.(*tree.Select), ctx.meta, 1, tc.storedMode, 4)
			require.NoError(t, err)
			require.Equal(t, int32(tc.publicType), definition.Columns[0].Type.Id)
			encoded, err := json.Marshal(definition)
			require.NoError(t, err)
			ctx.meta.QueryDefinition = string(encoded)

			p := planQueryPublicationForTest(t, ctx,
				"select p.delta, l.amount-l.id as local_delta from sub.export p cross join sales.terms l")
			cols := GetResultColumnsFromPlan(p)
			require.Len(t, cols, 2)
			require.Equal(t, int32(tc.publicType), cols[0].Typ.Id)
			require.Equal(t, int32(tc.localType), cols[1].Typ.Id)
		})
	}
}

func TestQueryPublicationAuthorArithmeticSignature(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id from terms")
	terms := &TableDef{
		TblId: 9030, DbId: 70, Name: "terms", TableType: catalog.SystemOrdinaryRel,
		Cols: []*ColDef{
			{Name: "numerator", Seqnum: 0, Typ: Type{Id: int32(types.T_decimal64), Width: 12, Scale: 2, NotNullable: true}},
			{Name: "denominator", Seqnum: 1, Typ: Type{Id: int32(types.T_decimal64), Width: 9, NotNullable: true}},
			{Name: "a", Seqnum: 2, Typ: Type{Id: int32(types.T_uint32), Width: 32, Scale: -1, NotNullable: true}},
			{Name: "b", Seqnum: 3, Typ: Type{Id: int32(types.T_uint32), Width: 32, Scale: -1, NotNullable: true}},
		},
	}
	ctx.tables["terms"] = terms
	quotient := Type{Id: int32(types.T_decimal128), Width: 20, Scale: 10}
	delta := Type{Id: int32(types.T_int64), Width: 64, Scale: -1, NotNullable: true}
	// Use the catalog shape written before new DECIMAL division was rejected.
	definition := &pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "3f6b3290-f870-41ac-a57d-24cc9153c9c1",
		SQL:                 "select numerator/denominator as quotient, a-b as delta from terms",
		SQLMode:             "NO_UNSIGNED_SUBTRACTION",
		LowerCaseTableNames: 1, DivPrecisionIncrement: 8,
		Columns: []pubsub.QueryPublicationColumn{{Name: "quotient", Type: quotient}, {Name: "delta", Type: delta}},
		Sources: []pubsub.QueryPublicationSource{{Name: "terms", LogicalID: 9030, PhysicalID: 9030}},
	}
	for _, i := range []int{2, 3, 1, 0} { // Catalog source columns are ordered by name.
		col := terms.Cols[i]
		definition.Sources[0].Columns = append(definition.Sources[0].Columns, pubsub.QueryPublicationColumn{
			Name: col.Name, Sequence: col.Seqnum, Type: col.Typ, Charset: pubsub.QueryPublicationCharset(col.Typ, false),
		})
	}
	frozen, err := ParseQueryPublicationSelect(t.Context(), definition)
	require.NoError(t, err)
	defer frozen.Free()
	_, err = BuildQueryPublicationDefinition(ctx, frozen, ctx.meta, 1, definition.SQLMode, definition.DivPrecisionIncrement)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
	require.ErrorContains(t, err, "DECIMAL division (/) in a query publication")

	subscriberMode := ""
	ctx.sqlModeOverride = &subscriberMode
	snapshot := &Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 123}}
	rebound, err := RebindQueryPublicationDefinition(ctx, frozen, ctx.meta, snapshot, definition)
	require.NoError(t, err)
	require.True(t, QueryPublicationContractMatches(definition, rebound, true))

	raw, err := pubsub.EncodeQueryPublication(definition)
	require.NoError(t, err)
	ctx.meta.QueryDefinition = string(raw)
	subscriber := planQueryPublicationForTest(t, ctx, "select quotient, delta from sub.export")
	require.Len(t, subscriber.GetQuery().GetQueryPublicationReferences(), 1)
	columns := GetResultColumnsFromPlan(subscriber)
	require.Len(t, columns, 2)
	require.Equal(t, quotient, columns[0].Typ)
	require.Equal(t, delta, columns[1].Typ)

	divideOverloads := func(p *Plan) []int32 {
		var overloads []int32
		for _, node := range reachableIndexOrderNodes(p) {
			for _, project := range node.ProjectList {
				walkQueryPublicationExpr(project, func(e *Expr) {
					if f := e.GetF(); f != nil {
						id, overload := function.DecodeOverloadID(f.GetFunc().GetObj())
						if id == function.DIV {
							overloads = append(overloads, overload)
						}
					}
				})
			}
		}
		return overloads
	}
	require.Equal(t, []int32{function.QueryPublicationDivideOverload}, divideOverloads(subscriber))
	ordinary := planQueryPublicationForTest(t, ctx, "select numerator/denominator from sales.terms")
	require.Equal(t, []int32{0}, divideOverloads(ordinary))
}

func TestQueryPublicationAuthorTableNameCaseInJoin(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id from terms")
	ctx.objects["rates"] = &ObjectRef{Obj: 9031, SchemaName: "sales", ObjName: "Rates"}
	ctx.tables["rates"] = &TableDef{
		TblId: 9031, DbId: 70, Name: "Rates", TableType: catalog.SystemOrdinaryRel,
		Cols:          []*ColDef{{Name: "id", Typ: ctx.tables["terms"].Cols[0].Typ, Primary: true}},
		Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0},
	}
	// The compiler context uses the reader's default mode, but the definition
	// must bind every reference using its frozen author mode.
	require.Equal(t, int64(1), ctx.GetLowerCaseTableNames())
	build := func(sql string) (*pubsub.QueryPublicationDefinition, error) {
		stmt, err := mysql.ParseOne(t.Context(), sql, 0)
		require.NoError(t, err)
		defer stmt.Free()
		return BuildQueryPublicationDefinition(ctx, stmt.(*tree.Select), ctx.meta, 0, "", 4)
	}
	definition, err := build("select terms.id as id from terms join Rates on terms.id = Rates.id")
	require.NoError(t, err)
	require.Equal(t, int64(0), definition.LowerCaseTableNames)
	encoded, err := json.Marshal(definition)
	require.NoError(t, err)
	ctx.meta.QueryDefinition = string(encoded)
	p := planQueryPublicationForTest(t, ctx, "select id from sub.export")
	require.Len(t, p.GetQuery().GetQueryPublicationReferences(), 1)
	require.Equal(t, []string{"id"}, p.GetQuery().GetHeadings())

	_, err = build("select terms.id as id from terms join Rates on terms.id = rates.id")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadFieldError), "%v", err)
	require.ErrorContains(t, err, "missing FROM-clause entry for table 'rates'")
}

func TestQueryPublicationSubscriberDatabaseQualifiers(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t,
		"select sales.terms.id as exposed_id, sales.terms.amount as exposed_amount from sales.terms")
	cases := []struct {
		name         string
		sql          string
		headings     []string
		missingTable string
		errorCode    uint16
	}{
		{name: "subscription wildcard", sql: "select sub.export.* from sub.export", headings: []string{"exposed_id", "exposed_amount"}},
		{name: "subscription column", sql: "select sub.export.exposed_id from sub.export", headings: []string{"exposed_id"}},
		{name: "wrong database wildcard", sql: "select wrong_db.export.* from sub.export", missingTable: "export", errorCode: moerr.ErrInvalidInput},
		{name: "wrong database column", sql: "select wrong_db.export.exposed_id from sub.export", missingTable: "export", errorCode: moerr.ErrBadFieldError},
		{name: "publisher database wildcard", sql: "select sales.export.* from sub.export", missingTable: "export", errorCode: moerr.ErrInvalidInput},
		{name: "publisher database column", sql: "select sales.export.exposed_id from sub.export", missingTable: "export", errorCode: moerr.ErrBadFieldError},
		{name: "alias wildcard", sql: "select e.* from sub.export as e", headings: []string{"exposed_id", "exposed_amount"}},
		{name: "alias column", sql: "select e.exposed_id from sub.export as e", headings: []string{"exposed_id"}},
		{name: "alias hides export name", sql: "select sub.export.exposed_id from sub.export as e", missingTable: "export", errorCode: moerr.ErrBadFieldError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			plan, err := BuildPlan(ctx, stmt, false)
			if tc.missingTable != "" {
				require.True(t, moerr.IsMoErrCode(err, tc.errorCode), "%v", err)
				require.ErrorContains(t, err, "missing FROM-clause entry for table '"+tc.missingTable+"'")
				return
			}
			require.NoError(t, err)
			query := plan.GetQuery()
			require.Equal(t, tc.headings, query.GetHeadings())
			references := query.GetQueryPublicationReferences()
			require.Len(t, references, 1)
			require.Equal(t, "sub", references[0].GetSubscriptionName())
		})
	}
}

func TestQueryPublicationComparisonTimestampDomain(t *testing.T) {
	ts := GetColExpr(Type{Id: int32(types.T_timestamp)}, 0, 0)
	datetime := GetColExpr(Type{Id: int32(types.T_datetime)}, 0, 1)
	text := GetColExpr(Type{Id: int32(types.T_varchar)}, 0, 2)
	require.False(t, queryPublicationComparisonIsStable("=", []*Expr{ts, datetime}))
	require.False(t, queryPublicationComparisonIsStable("between", []*Expr{ts, ts, text}))
	require.True(t, queryPublicationComparisonIsStable("<=>", []*Expr{ts, {}}))
	require.True(t, queryPublicationComparisonIsStable(">=", []*Expr{ts, ts}))
	list := &Expr{Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*Expr{ts, text}}}}
	require.False(t, queryPublicationComparisonIsStable("not_in", []*Expr{ts, list}))
}

func TestQueryPublicationDecimalDivScaling(t *testing.T) {
	mock := NewMockOptimizer(false)
	ctx := queryPublicationTestContext{MockCompilerContext: &mock.ctxt}
	mock.ctxt.objects["terms"] = &ObjectRef{Obj: 9030, ObjName: "terms"}
	def := &TableDef{TblId: 9030, DbId: 70, Name: "terms", TableType: catalog.SystemOrdinaryRel}
	for i, c := range []struct {
		name         string
		oid          types.T
		width, scale int32
	}{
		{"a", types.T_decimal256, 65, 0},
		{"b", types.T_decimal256, 65, 30},
		{"wide_left", types.T_decimal128, 21, 0},
		{"wide_right", types.T_decimal128, 21, 0},
		{"narrow128", types.T_decimal128, 20, 0},
		{"narrow64", types.T_decimal64, 16, 0},
		{"money", types.T_decimal64, 10, 2},
		{"wide_fraction", types.T_decimal128, 21, 1},
		{"narrow_integer", types.T_int32, 32, -1},
		{"wide_integer", types.T_int64, 64, -1},
		{"frac39", types.T_decimal256, 65, 39},
		{"frac58", types.T_decimal256, 65, 58},
	} {
		def.Cols = append(def.Cols, &ColDef{Name: c.name, Seqnum: uint32(i), Typ: Type{Id: int32(c.oid), Width: c.width, Scale: c.scale}})
	}
	mock.ctxt.tables["terms"] = def
	meta := &SubscriptionMeta{DbName: "sales", Name: "export", QueryDatabaseId: 70}

	for _, sql := range []string{
		"select a div b as q from terms",
		"select b div a as q from terms",
		"select a from terms where a div b > 0",
		"select l.a from terms l join terms r on l.b div r.a = 0",
		"select (a%a) div b as q from terms",
		"select wide_left div wide_right as q from terms",
		"select (a*a) div (a*a) as q from terms",
		"select narrow128 div frac39 as q from terms",
		"select frac39 div narrow128 as q from terms",
		"select narrow64 div frac58 as q from terms",
		"select frac58 div narrow64 as q from terms",
		"select frac58 div wide_integer as q from terms",
		"select (wide_integer+wide_integer) div wide_fraction as q from terms",
		"select wide_fraction div (wide_integer+wide_integer) as q from terms",
		"select 4000000000000000000 div wide_fraction as q from terms",
	} {
		t.Run(sql, func(t *testing.T) {
			definition := &pubsub.QueryPublicationDefinition{SQL: sql, LowerCaseTableNames: 1, DivPrecisionIncrement: 4}
			stmt, err := ParseQueryPublicationSelect(t.Context(), definition)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = BuildQueryPublicationDefinition(ctx, stmt, meta, 1, "", definition.DivPrecisionIncrement)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
			require.ErrorContains(t, err, "DECIMAL DIV with incompatible operand range")
			rebound, err := RebindQueryPublicationDefinition(ctx, stmt, meta, nil, definition)
			require.NoError(t, err)
			require.Len(t, rebound.Columns, 1)
			if rebound.Columns[0].Name == "q" {
				require.Equal(t, int32(types.T_int64), rebound.Columns[0].Type.Id)
			}
		})
	}
	for _, sql := range []string{
		"select narrow128 div narrow64 as q from terms",
		"select narrow128 div money as q from terms",
		"select money div narrow128 as q from terms",
		"select money div wide_integer as q from terms",
		"select narrow_integer div wide_fraction as q from terms",
		"select wide_fraction div narrow_integer as q from terms",
		"select (wide_integer+wide_integer) div narrow64 as q from terms",
		"select narrow64 div (wide_integer+wide_integer) as q from terms",
		"select 1 div wide_fraction as q from terms",
		"select wide_fraction div 1 as q from terms",
	} {
		t.Run(sql, func(t *testing.T) {
			parsed, err := mysql.ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer parsed.Free()
			definition, err := BuildQueryPublicationDefinition(ctx, parsed.(*tree.Select), meta, 1, "", 4)
			require.NoError(t, err)
			require.Len(t, definition.Columns, 1)
			require.Equal(t, int32(types.T_int64), definition.Columns[0].Type.Id)
		})
	}
}

func TestQueryPublicationDecimalDivLiteralDivisor(t *testing.T) {
	binder := baseBinder{
		sysCtx:  t.Context(),
		builder: &QueryBuilder{queryPublication: &queryPublicationBinding{newDefinition: true}},
	}
	typ := Type{Id: int32(types.T_decimal128), Width: 20}
	dividend, err := types.ParseDecimal128("40000000000000000001", typ.Width, typ.Scale)
	require.NoError(t, err)
	for _, tc := range []struct {
		divisor string
		allowed bool
	}{
		{"18446744073709551615", true}, // Largest one-word divisor.
		{"18446744073709551616", true}, // First two-word divisor. Normalization discards a zero.
		{"20000000000000000000", true},
		{"20000000000000000001", false}, // Normalization discards a one and can round the quotient up.
	} {
		t.Run(tc.divisor, func(t *testing.T) {
			divisor, err := types.ParseDecimal128(tc.divisor, typ.Width, typ.Scale)
			require.NoError(t, err)
			args := []*Expr{
				MakePlan2Decimal128ExprWithType(dividend, &typ),
				MakePlan2Decimal128ExprWithType(divisor, &typ),
			}
			expr, _, err := binder.bindQueryPublicationArithmetic("div", args)
			if !tc.allowed {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
				require.ErrorContains(t, err, "DECIMAL DIV with incompatible operand range")
				require.Nil(t, expr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, function.EncodeOverloadID(function.INTEGER_DIV, function.QueryPublicationIntegerDivideOverload), expr.GetF().GetFunc().GetObj())
		})
	}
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
		{"scaled", types.T_decimal64, 12, 10},
		{"m", types.T_decimal128, 20, 0}, {"n", types.T_decimal128, 19, 0}, {"p", types.T_decimal64, 18, 0},
		{"d", types.T_decimal128, 38, 0}, {"s", types.T_decimal128, 20, 1}, {"z", types.T_decimal256, 40, 0},
		{"q", types.T_decimal64, 8, 0}, {"bitv", types.T_bit, 64, 0}, {"bitn", types.T_bit, 63, 0},
		{"bitlow", types.T_bit, 32, 0},
		{"u", types.T_uint32, 32, -1}, {"v", types.T_uint32, 32, -1},
		{"i", types.T_int32, 32, -1}, {"j", types.T_int32, 32, -1}, {"f", types.T_float64, 0, 0},
		{"tinyu", types.T_uint8, 8, -1}, {"tinys", types.T_int8, 8, -1},
		{"smallu", types.T_uint16, 16, -1}, {"smalls", types.T_int16, 16, -1},
		{"wideu", types.T_uint64, 64, -1}, {"wides", types.T_int64, 64, -1},
		{"wideu2", types.T_uint64, 64, -1}, {"wides2", types.T_int64, 64, -1},
		{"tinyu2", types.T_uint8, 8, -1}, {"smallu2", types.T_uint16, 16, -1},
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
		{"a*b", types.T_decimal128, 20, 4},
		{"a DIV b", types.T_int64, 9, 0}, {"b DIV a", types.T_int64, 13, 0},
		{"(a DIV b) + (b DIV a)", types.T_int64, 9, 0},
		{"(b DIV a) * (a DIV b)", types.T_int64, 13, 0},
		{"a % b", types.T_decimal64, 12, 2}, {"b % a", types.T_decimal64, 12, 2},
		{"(-wideu)-wideu2", types.T_decimal256, 39, 0},
		{"tinyu+wideu", types.T_uint64, 64, -1}, {"tinyu*wideu", types.T_uint64, 64, -1},
		{"tinys+wides", types.T_int64, 64, -1}, {"tinys*wides", types.T_int64, 64, -1},
		{"u+1", types.T_uint64, 64, -1}, {"1+u", types.T_uint64, 64, -1},
		{"u*2", types.T_uint64, 64, -1}, {"2*u", types.T_uint64, 64, -1},
		{"u/v", types.T_float64, 0, 0}, {"u DIV v", types.T_int64, 0, 0}, {"u%v", types.T_uint32, 32, -1},
		{"i-u", types.T_int64, 64, -1}, {"u-i", types.T_int64, 64, -1},
		{"tinys-u", types.T_int64, 64, -1},
		{"tinyu-tinyu2", types.T_int64, 64, -1},
		{"smallu-smallu2", types.T_int64, 64, -1},
		{"u-v", types.T_int64, 64, -1},
		{"wideu-wideu2", types.T_int64, 64, -1},
		{"wideu-wides", types.T_int64, 64, -1},
		{"wides-wideu", types.T_int64, 64, -1},
		{"tinys-tinyu", types.T_int64, 64, -1},
		{"tinyu-tinys", types.T_int64, 64, -1},
		{"u-tinys", types.T_int64, 64, -1},
		{"(u-v)+1", types.T_int64, 64, -1},
		{"(u+1)-wideu", types.T_int64, 64, -1},
		{"(u+1)-4", types.T_int64, 64, -1}, {"(u+1)-v", types.T_int64, 64, -1},
		{"((u+1)-4)+1", types.T_int64, 64, -1},
		{"(((wides-u)%4)+4)+u", types.T_uint64, 64, -1},
		{"(((u-wides)%4)+4)+u", types.T_uint64, 64, -1},
		{"(wides-u)*(u*0)", types.T_uint64, 64, -1},
		{"(u-wides)*(u*0)", types.T_uint64, 64, -1},
		{"(u*0)*(wides-u)", types.T_uint64, 64, -1},
		{"(u*0)*(u-wides)", types.T_uint64, 64, -1},
		{"a+i", types.T_decimal128, 13, 2}, {"a*i", types.T_decimal128, 18, 2},
		{"a DIV i", types.T_int64, 7, 0},
		{"a%i", types.T_decimal128, 10, 2}, {"w+b", types.T_decimal128, 35, 10},
		{"m+p", types.T_decimal128, 21, 0}, {"m*p", types.T_decimal128, 38, 0},
		{"n*n", types.T_decimal128, 38, 0}, {"s*p", types.T_decimal128, 38, 1},
		{"z*m", types.T_decimal256, 60, 0}, {"(-wideu*1)*z", types.T_decimal256, 65, 0},
		{"p*bitn", types.T_decimal128, 38, 0}, {"(q*q)*bitn", types.T_decimal128, 36, 0},
		{"p*bitv", types.T_decimal128, 38, 0}, {"(q*q)*bitv", types.T_decimal128, 36, 0},
		{"(q*q)*(bitn+bitn)", types.T_decimal128, 36, 0},
		{"w DIV scaled", types.T_int64, 20, 0}, {"w%b", types.T_decimal128, 34, 10},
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
	const decimalAdd = "DECIMAL + with incompatible result type in a query publication"
	const decimalSubtract = "DECIMAL - with incompatible result type in a query publication"
	const decimalMultiply = "DECIMAL * with incompatible result type in a query publication"
	const decimalBitMultiply = "DECIMAL * with incompatible BIT operand in a query publication"
	const decimalSlash = "DECIMAL division (/) in a query publication"
	const decimalUnsignedDiv = "DECIMAL DIV with an unsigned integer in a query publication"
	const decimalDivRange = "DECIMAL DIV with incompatible operand range in a query publication"
	const mixedAdd = "mixed signed and unsigned integer + in a query publication"
	const mixedMultiply = "mixed signed and unsigned integer * in a query publication"
	const mixedSubtract = "mixed signed and unsigned integer - in a query publication"

	const narrowAdd = "narrow integer + in a query publication"
	const narrowMultiply = "narrow integer * in a query publication"
	const integerDerivedDecimalAdd = "integer-derived decimal + in a query publication"
	const integerDerivedDecimalSubtract = "integer-derived decimal - in a query publication"
	const integerDerivedDecimalMultiply = "integer-derived decimal * in a query publication"
	const widenedModulo = "modulo with mixed signed and widened unsigned arithmetic in a query publication"
	const incompatibleDiv = "integer DIV with incompatible operand types in a query publication"
	for _, c := range []struct {
		expr, rejection string
		out             types.T
		width, scale    int32
	}{
		{"w*b", decimalMultiply, types.T_decimal256, 46, 12},
		{"q*bitv", decimalBitMultiply, types.T_decimal128, 28, 0},
		{"bitv*q", decimalBitMultiply, types.T_decimal128, 28, 0},
		{"q*bitn", decimalBitMultiply, types.T_decimal128, 28, 0},
		{"bitn*q", decimalBitMultiply, types.T_decimal128, 28, 0},
		{"q*bitlow", decimalBitMultiply, types.T_decimal128, 28, 0},
		{"bitlow*q", decimalBitMultiply, types.T_decimal128, 28, 0},
		{"q*(bitn+bitn)", decimalBitMultiply, types.T_decimal128, 28, 0},
		{"(bitn+bitn)*q", decimalBitMultiply, types.T_decimal128, 28, 0},
		{"q*(bitlow*bitlow)", decimalBitMultiply, types.T_decimal128, 28, 0},
		{"(bitlow*bitlow)*q", decimalBitMultiply, types.T_decimal128, 28, 0},
		{"m*bitv", decimalMultiply, types.T_decimal256, 40, 0},
		{"m*m", decimalMultiply, types.T_decimal256, 40, 0},
		{"s*s", decimalMultiply, types.T_decimal256, 40, 2},
		{"m*wides", decimalMultiply, types.T_decimal256, 39, 0},
		{"wideu*m", decimalMultiply, types.T_decimal256, 40, 0},
		{"d+d", decimalAdd, types.T_decimal256, 39, 0},
		{"d-d", decimalSubtract, types.T_decimal256, 39, 0},
		{"(n*n)*n", decimalMultiply, types.T_decimal256, 58, 0},
		{"a/b", decimalSlash, types.T_decimal128, 18, 10},
		{"w/b", decimalSlash, types.T_decimal256, 44, 18},
		{"a DIV u", decimalUnsignedDiv, types.T_uint64, 6, 0},
		{"w DIV b", decimalDivRange, types.T_int64, 20, 0},
		{"u DIV a", decimalUnsignedDiv, types.T_uint64, 12, 0},
		{"(a DIV u) + (b DIV u)", decimalUnsignedDiv, types.T_uint64, 6, 0},
		{"(b DIV u) * (a DIV u)", decimalUnsignedDiv, types.T_uint64, 10, 0},
		{"u+v", narrowAdd, types.T_uint64, 64, -1},
		{"i*j", narrowMultiply, types.T_int64, 64, -1},
		{"tinys+tinys", narrowAdd, types.T_int64, 64, -1},
		{"tinys*tinys", narrowMultiply, types.T_int64, 64, -1},
		{"smalls+smalls", narrowAdd, types.T_int64, 64, -1},
		{"smallu*smallu", narrowMultiply, types.T_uint64, 64, -1},
		{"(tinyu+tinyu)+tinyu", narrowAdd, types.T_uint64, 64, -1},
		{"(tinyu*tinyu)-tinyu", narrowMultiply, types.T_int64, 64, -1},
		{"((smallu%tinyu)+tinyu)", narrowAdd, types.T_uint64, 64, -1},
		{"((-wideu)-wideu2)*(-wideu)", integerDerivedDecimalMultiply, types.T_decimal256, 65, 0},
		{"i+u", mixedAdd, types.T_uint64, 64, -1},
		{"u+i", mixedAdd, types.T_uint64, 64, -1},
		{"i*u", mixedMultiply, types.T_uint64, 64, -1},
		{"u*i", mixedMultiply, types.T_uint64, 64, -1},
	} {
		t.Run(c.expr, func(t *testing.T) {
			definition := &pubsub.QueryPublicationDefinition{
				SQL: "select " + c.expr + " as result from terms", LowerCaseTableNames: 1,
				SQLMode: "NO_UNSIGNED_SUBTRACTION", DivPrecisionIncrement: 8,
			}
			stmt, err := ParseQueryPublicationSelect(t.Context(), definition)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = BuildQueryPublicationDefinition(ctx, stmt, meta, 1, definition.SQLMode, definition.DivPrecisionIncrement)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
			require.ErrorContains(t, err, c.rejection)
			rebound, err := RebindQueryPublicationDefinition(ctx, stmt, meta, nil, definition)
			require.NoError(t, err)
			require.Len(t, rebound.Columns, 1)
			require.Equal(t, Type{Id: int32(c.out), Width: c.width, Scale: c.scale}, rebound.Columns[0].Type)
		})
	}
	for _, c := range []struct {
		sql, rejection string
	}{
		{"select (-wideu*1)*m as result from terms", decimalMultiply},
		{"select m*(-wideu) as result from terms", decimalMultiply},
		{"select ((-wideu*1)%d)*m as result from terms", decimalMultiply},
		{"select -((-wideu*1)%d)*m as result from terms", decimalMultiply},
		{"select +((-wideu*1)%d)*m as result from terms", decimalMultiply},
		{"select (d%(-wideu*1))*m as result from terms", decimalMultiply},
		{"select (d%(-wideu*1))*(-wideu*1) as result from terms", decimalMultiply},
		{"select ((-wideu*1)%wideu)*m as result from terms", decimalMultiply},
		{"select a from terms where (m+n)*n > 0", decimalMultiply},
		{"select l.a from terms l join terms r on l.s*r.s > 0", decimalMultiply},
		{"select -(z%d)*m as result from terms", ""},
		{"select a/i as result from terms", decimalSlash},
		{"select i/a as result from terms", decimalSlash},
		{"select 1.0/2.0 as result from terms", decimalSlash},
		{"select (a/b)+i as result from terms", decimalSlash},
		{"select a as result from terms where (a/b) > 0", decimalSlash},
		{"select l.a as result from terms l join terms r on (l.a/r.b) > 0", decimalSlash},
		{"select a as result from terms where ((a DIV u) + 1) < 0", decimalUnsignedDiv},
		{"select l.a as result from terms l join terms r on l.u DIV r.a < 0", decimalUnsignedDiv},
		{"select a DIV 9223372036854775808 as result from terms", decimalUnsignedDiv},
		{"select a as result from terms where ((i+u) * 2) < 0", mixedAdd},
		{"select l.a as result from terms l join terms r on ((l.u*r.i) + 1) < 0", mixedMultiply},
		{"select u + -1 as result from terms", mixedAdd},
		{"select -1 * u as result from terms", mixedMultiply},
		{"select (u+1)-4 as result from terms", mixedSubtract},
		{"select i-(u*2) as result from terms", mixedSubtract},
		{"select u-(u+1) as result from terms", mixedSubtract},
		{"select (u+1)-(u+v) as result from terms", narrowAdd},
		{"select ((u+1)-u)%i as result from terms", mixedSubtract},
		{"select (u+1)%i as result from terms", widenedModulo},
		{"select i % (2*u) as result from terms", widenedModulo},
		{"select ((u+1)%u)%i as result from terms", widenedModulo},
		{"select (tinyu+tinyu)%i as result from terms", narrowAdd},
		{"select (tinyu+tinyu)%tinyu as result from terms", narrowAdd},
		{"select a from terms where (tinyu+tinyu) > 10", narrowAdd},
		{"select l.a from terms l join terms r on (l.tinys*r.tinys) > 10", narrowMultiply},
		{"select wideu div ((smallu%tinyu)+tinyu) as result from terms", narrowAdd},
		{"select -wideu * -wideu as result from terms", integerDerivedDecimalMultiply},
		// With wideu = MaxUint64 - 1 and wideu2 = 1, the inner sum fits
		// UINT64, but both products exceed the ordinary DECIMAL128 range.
		{"select -wideu * (wideu+wideu2) as result from terms", integerDerivedDecimalMultiply},
		{"select ((-wideu) % (wideu+wideu2)) * (-wideu) as result from terms", integerDerivedDecimalMultiply},
		{"select (-wideu*wides)+(-wideu*wides) as result from terms", integerDerivedDecimalAdd},
		{"select (-wideu*wides)-(-(-wideu*wides)) as result from terms", integerDerivedDecimalSubtract},
		{"select (tinyu+1)+9223372036854775552 as result from terms", mixedAdd},
		{"select 18446744073709551615+i as result from terms", mixedAdd},
		{"select ((u+1)%2)+9223372036854775807 as result from terms", mixedAdd},
		{"select -(u+1)*9223372036854775807 as result from terms", mixedMultiply},
		{"select -(u+1)*i as result from terms", mixedMultiply},
		{"select -(wideu+0)*-(wideu+0) as result from terms", mixedMultiply},
		{"select -(u+1)-9223372036854775807 as result from terms", mixedSubtract},
		{"select ((tinyu+9007199254740991)%9223372036854775807) div i as result from terms", incompatibleDiv},
		{"select -(tinyu+9007199254740991) div i as result from terms", incompatibleDiv},
		{"select i-u as result from terms", ""},
		{"select u%i as result from terms", ""},
		{"select tinyu-tinyu as result from terms", ""},
		{"select u-v as result from terms", ""},
		{"select tinyu%tinyu as result from terms", ""},
		{"select wides+wides as result from terms", ""},
		{"select wideu*wideu as result from terms", ""},
		{"select tinyu+0 as result from terms", ""},
		{"select -wideu as result from terms", ""},
		{"select -(wideu+wideu2) as result from terms", ""},
		{"select -wideu*1 as result from terms", ""},
		{"select -wideu*(wides+wides2) as result from terms", ""},
		{"select (wides+wides2)*(-wideu) as result from terms", ""},
		{"select (-wideu)*(-9223372036854775808) as result from terms", ""},
		{"select (-wideu) % (wideu+wideu2) as result from terms", ""},
		{"select ((-wideu) % (wides+wides2)) * (-wideu) as result from terms", ""},
		{"select (-wideu*wides)+1 as result from terms", ""},
		{"select (-wideu*wides)-1 as result from terms", ""},
		{"select u+(2+1) as result from terms", ""},
		{"select (u+1)+1 as result from terms", ""},
		{"select (u+1)*2 as result from terms", ""},
		{"select (u*2)+3 as result from terms", ""},
		{"select (u+1)%u as result from terms", ""},
		{"select tinyu+9223372036854775552 as result from terms", ""},
		{"select (u+1)%2 as result from terms", ""},
		{"select (u*2)%0 as result from terms", ""},
		{"select (u+1)%null as result from terms", ""},
		{"select ((u+1)%2)-2 as result from terms", ""},
		{"select ((u+1)%2)-i as result from terms", ""},
		{"select ((u+1)%2)+i as result from terms", ""},
		{"select ((u+1)%2)*i as result from terms", ""},
		{"select (u+1)%-2 as result from terms", ""},
		{"select -(u+1) as result from terms", ""},
		{"select -(wideu+0) as result from terms", ""},
		{"select -(wideu+0)*1 as result from terms", ""},
		{"select -(u+1)+i as result from terms", ""},
		{"select 2*(-(u+1)) as result from terms", ""},
		{"select -(tinyu+1)*i as result from terms", ""},
		{"select -(u+1) div 2 as result from terms", ""},
		{"select -(tinyu+1) div i as result from terms", ""},
	} {
		t.Run(c.sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), c.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = BuildQueryPublicationDefinition(ctx, stmt.(*tree.Select), meta, 1, "", 4)
			if c.rejection == "" {
				require.NoError(t, err)
				return
			}
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
			require.ErrorContains(t, err, c.rejection)
		})
	}

	t.Run("mixed unsigned addition across signed BIGINT boundary", func(t *testing.T) {
		const sql = "select 9223372036854775808+i as result from terms"
		ctx.dbs[meta.DbName] = true
		proc := ctx.GetProcess()
		input := batch.NewWithSize(1)
		defer input.Clean(proc.Mp())
		input.Vecs[0] = vector.NewVec(types.T_int32.ToType())
		for _, value := range []int32{math.MinInt32, -1, 0, math.MaxInt32} {
			require.NoError(t, vector.AppendFixed(input.Vecs[0], value, false, proc.Mp()))
		}
		input.SetRowCount(4)
		const base = uint64(1) << 63
		want := []uint64{base - (1 << 31), base - 1, base, base + math.MaxInt32}
		for _, mode := range []string{"ordinary", "publication"} {
			t.Run(mode, func(t *testing.T) {
				stmt, err := mysql.ParseOne(t.Context(), sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, true)
				var expr *Expr
				if mode == "ordinary" {
					bindCtx := NewBindContext(builder, nil)
					bindCtx.defaultDatabase = meta.DbName
					_, err := builder.bindSelect(stmt.(*tree.Select), bindCtx, false)
					require.NoError(t, err)
					expr = bindCtx.projects[0]
				} else {
					id, definition, err := builder.bindQueryPublicationSelect(stmt.(*tree.Select), meta, nil, 1, "", 4, 0, true)
					require.NoError(t, err)
					require.Equal(t, int32(types.T_uint64), definition.Columns[0].Type.Id)
					expr = builder.ctxByNode[id].projects[0]
				}
				require.Equal(t, int32(types.T_uint64), expr.Typ.Id)
				// Map the sole bound column to the one-column input batch.
				expr = DeepCopyExpr(expr)
				walkQueryPublicationExpr(expr, func(e *Expr) {
					if col := e.GetCol(); col != nil {
						col.RelPos, col.ColPos = 0, 0
					}
				})
				exec, err := colexec.NewExpressionExecutor(proc, expr)
				require.NoError(t, err)
				defer exec.Free()
				result, err := exec.Eval(proc, []*batch.Batch{input}, nil)
				require.NoError(t, err)
				require.False(t, result.HasNull())
				require.Equal(t, want, vector.MustFixedColWithTypeCheck[uint64](result))
			})
		}
	})
}

func TestQueryPublicationIntegerDivTypePairs(t *testing.T) {
	binder := baseBinder{
		sysCtx:  t.Context(),
		builder: &QueryBuilder{queryPublication: &queryPublicationBinding{newDefinition: true}},
	}
	// Each row lists the registration result for all eight divisor types in
	// table order. An x marks a quotient or overflow mismatch on 4.2.
	cases := []struct {
		oid      types.T
		rejected string
	}{
		{types.T_int8, "........"},
		{types.T_int16, "........"},
		{types.T_int32, "........"},
		{types.T_int64, "xxx.xxx."},
		{types.T_uint8, "xxxx...."},
		{types.T_uint16, "xxxx...."},
		{types.T_uint32, "xxxx...."},
		{types.T_uint64, "xxxxxxx."},
	}
	for _, left := range cases {
		for i, right := range cases {
			t.Run(left.oid.String()+" DIV "+right.oid.String(), func(t *testing.T) {
				args := []*Expr{GetColExpr(Type{Id: int32(left.oid)}, 1, 0), GetColExpr(Type{Id: int32(right.oid)}, 1, 1)}
				expr, _, err := binder.bindQueryPublicationArithmetic("div", args)
				if left.rejected[i] == 'x' {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
					require.Nil(t, expr)
					return
				}
				require.NoError(t, err)
				require.Equal(t, function.EncodeOverloadID(function.INTEGER_DIV, function.QueryPublicationIntegerDivideOverload), expr.GetF().GetFunc().GetObj())
			})
		}
	}
}

func TestQueryPublicationMixedArithmeticTypePairs(t *testing.T) {
	binder := baseBinder{
		sysCtx:  t.Context(),
		builder: &QueryBuilder{queryPublication: &queryPublicationBinding{newDefinition: true}},
	}
	check := func(op string, left, right types.T) {
		t.Helper()
		for _, pair := range [][2]types.T{{left, right}, {right, left}} {
			args := []*Expr{GetColExpr(Type{Id: int32(pair[0])}, 1, 0), GetColExpr(Type{Id: int32(pair[1])}, 1, 1)}
			expr, _, err := binder.bindQueryPublicationArithmetic(op, args)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%s %s %s: %v", pair[0], op, pair[1], err)
			require.Nil(t, expr)
		}
	}
	for _, unsigned := range []types.T{types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64} {
		for _, decimal := range []types.T{types.T_decimal64, types.T_decimal128, types.T_decimal256} {
			check("div", decimal, unsigned)
		}
		for _, signed := range []types.T{types.T_int8, types.T_int16, types.T_int32, types.T_int64} {
			check("+", signed, unsigned)
			check("*", signed, unsigned)
		}
	}
}

func TestQueryPublicationMixedArithmeticLiteralBounds(t *testing.T) {
	binder := baseBinder{
		sysCtx:  t.Context(),
		builder: &QueryBuilder{queryPublication: &queryPublicationBinding{newDefinition: true}},
	}
	u32 := GetColExpr(Type{Id: int32(types.T_uint32)}, 1, 0)
	u64 := GetColExpr(Type{Id: int32(types.T_uint64)}, 1, 1)
	const maxU32Addend = math.MaxInt64 - math.MaxUint32
	const maxU32Multiplier = math.MaxInt64 / math.MaxUint32
	for _, c := range []struct {
		op       string
		unsigned *Expr
		signed   int64
		ok       bool
	}{
		{"+", u32, maxU32Addend, true},
		{"+", u32, maxU32Addend + 1, false},
		{"*", u32, maxU32Multiplier, true},
		{"*", u32, maxU32Multiplier + 1, false},
		{"+", u64, 0, true},
		{"+", u64, 1, false},
		{"*", u64, 0, true},
		{"*", u64, 1, true},
		{"*", u64, 2, false},
		{"+", makePlan2Uint64ConstExprWithType(math.MaxUint64 - 1), 1, true},
		{"+", makePlan2Uint64ConstExprWithType(math.MaxUint64), 1, false},
	} {
		signed := makePlan2Int64ConstExprWithType(c.signed)
		for _, args := range [][]*Expr{{c.unsigned, signed}, {signed, c.unsigned}} {
			expr, _, err := binder.bindQueryPublicationArithmetic(c.op, args)
			if c.ok {
				require.NoError(t, err)
				require.Equal(t, int32(types.T_uint64), expr.Typ.Id)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
				require.Nil(t, expr)
			}
		}
	}
}

func TestQueryPublicationIntegerDivRegistrationAndRebind(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id from terms")
	table := ctx.tables["terms"]
	for _, col := range []struct {
		name string
		oid  types.T
	}{
		{"s", types.T_int8}, {"u", types.T_uint8}, {"wide", types.T_uint64},
	} {
		idx := len(table.Cols)
		table.Name2ColIndex[col.name] = int32(idx)
		table.Cols = append(table.Cols, &ColDef{
			Name: col.name, Seqnum: uint32(idx), Typ: Type{Id: int32(col.oid), Width: col.oid.ToType().Width, Scale: -1},
		})
	}
	build := func(sql string) (*pubsub.QueryPublicationDefinition, error) {
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		return BuildQueryPublicationDefinition(ctx, stmt.(*tree.Select), ctx.meta, 1, "", 4)
	}
	const mixed = "select u div s as quotient from terms"
	for _, sql := range []string{
		mixed,
		"select (u div s) + 1 as quotient from terms",
		"select id from terms where ((u div s) + 1) < 0",
		"select l.id from terms l join terms r on l.id = r.id and ((l.u div r.s) + 1) < 0",
		"select 9007199254740993 div s as quotient from terms",
		"select wide div u as quotient from terms",
		"select u div -2 as quotient from terms",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := build(sql)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
			require.ErrorContains(t, err, "integer DIV with incompatible operand types in a query publication")
		})
	}
	for _, sql := range []string{
		"select 10 div s as quotient from terms",
		"select u div 2 as quotient from terms",
		"select wide div 2 as quotient from terms",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := build(sql)
			require.NoError(t, err)
		})
	}
	// Swapping these operands leaves the same BIGINT result signature and
	// source columns. Use that contract to simulate the old catalog row.
	historical, err := build("select s div u as quotient from terms")
	require.NoError(t, err)
	historical.SQL = mixed
	frozen, err := ParseQueryPublicationSelect(t.Context(), historical)
	require.NoError(t, err)
	defer frozen.Free()
	rebound, err := RebindQueryPublicationDefinition(ctx, frozen, ctx.meta,
		&Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 123}}, historical)
	require.NoError(t, err)
	require.True(t, QueryPublicationContractMatches(historical, rebound, true))
	raw, err := pubsub.EncodeQueryPublication(historical)
	require.NoError(t, err)
	ctx.meta.QueryDefinition = string(raw)
	subscriber := planQueryPublicationForTest(t, ctx, "select quotient from sub.export")
	require.Len(t, subscriber.GetQuery().GetQueryPublicationReferences(), 1)
	ordinary := planQueryPublicationForTest(t, ctx, "select u div s as quotient from sales.terms")
	for _, tc := range []struct {
		plan     *Plan
		overload int32
	}{
		{subscriber, function.QueryPublicationIntegerDivideOverload}, {ordinary, 0},
	} {
		var overloads []int32
		for _, node := range reachableIndexOrderNodes(tc.plan) {
			for _, expr := range node.ProjectList {
				if f := expr.GetF(); f != nil && f.GetFunc().GetObjName() == "div" {
					_, overload := function.DecodeOverloadID(f.GetFunc().GetObj())
					overloads = append(overloads, overload)
				}
			}
		}
		require.Equal(t, []int32{tc.overload}, overloads)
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
	statement, err := mysql.ParseOne(t.Context(), "select id, id div qty as quotient from terms "+
		"where (amount / null) is null and (null % amount) is null and (qty div null) is null and (null div id) is null", 1)
	require.NoError(t, err)
	defer statement.Free()
	frozen, err := BuildQueryPublicationDefinition(ctx, statement.(*tree.Select), meta, 1, "", 4)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_int32), frozen.Columns[0].Type.Id)
	require.Equal(t, Type{Id: int32(types.T_int64)}, frozen.Columns[1].Type)
	require.Len(t, frozen.Sources[0].Columns, 3)
}

type queryPublicationOptimizerContext struct {
	queryPublicationTestContext
	meta       *SubscriptionMeta
	stats      map[int64]*statsinfo.StatsInfo
	statsCache *StatsCache
}

func (ctx queryPublicationOptimizerContext) Stats(obj *ObjectRef, _ *Snapshot) (*statsinfo.StatsInfo, error) {
	return ctx.stats[obj.GetObj()], nil
}

func (ctx queryPublicationOptimizerContext) GetStatsCache() *StatsCache {
	return ctx.statsCache
}

func (ctx queryPublicationOptimizerContext) GetSubscriptionMeta(dbName string, _ *Snapshot) (*SubscriptionMeta, error) {
	if dbName == ctx.meta.SubName {
		return ctx.meta, nil
	}
	return nil, nil
}

type queryPublicationRestoreContext struct {
	queryPublicationOptimizerContext
	snapshot     *Snapshot
	explicit     *Snapshot
	publisherUse int
}

func (ctx *queryPublicationRestoreContext) GetSnapshot() *Snapshot {
	return ctx.snapshot
}

func (ctx *queryPublicationRestoreContext) SetSnapshot(snapshot *Snapshot) {
	ctx.snapshot = snapshot
}

func (ctx *queryPublicationRestoreContext) ResolveSnapshotWithSnapshotName(string) (*Snapshot, error) {
	return ctx.explicit, nil
}

func (ctx *queryPublicationRestoreContext) ResolveQueryPublicationSource(meta *SubscriptionMeta, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	ctx.publisherUse++
	return ctx.queryPublicationOptimizerContext.ResolveQueryPublicationSource(meta, name, snapshot)
}

func TestCollectRestoreViewDependenciesTreatsQueryPublicationAsLeaf(t *testing.T) {
	ctx := &queryPublicationRestoreContext{
		queryPublicationOptimizerContext: newQueryPublicationOptimizerContext(t, "select id as exposed_id from terms"),
		snapshot:                         &Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 123}, Tenant: &SnapshotTenant{TenantID: 42}},
	}
	ctx.explicit = &Snapshot{TS: ctx.snapshot.TS, Tenant: ctx.snapshot.Tenant}
	ctx.dbs["local_db"] = true
	for name, source := range map[string]string{"proxy": "sub.export", "proxy_mid": "local_db.proxy"} {
		view, err := json.Marshal(ViewData{
			DefaultDatabase: "local_db",
			Stmt:            "create view " + name + " as select exposed_id from " + source,
		})
		require.NoError(t, err)
		ctx.tables[name] = &TableDef{Name: name, TableType: catalog.SystemViewRel, ViewSql: &planpb.ViewDef{View: string(view)}}
		ctx.objects[name] = &ObjectRef{ObjName: name, SchemaName: "local_db"}
	}

	parse := func(sql string) tree.Statement {
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		t.Cleanup(stmt.Free)
		return stmt
	}
	collect := func(sql string) ([]string, error) {
		return CollectRestoreViewDependencies(ctx, parse(sql).(*tree.CreateView), ctx.snapshot, nil)
	}
	dependencies, err := collect("create view local_db.restored as (select exposed_id + 1 from local_db.proxy_mid)")
	require.NoError(t, err)
	views := make([]string, 0, len(dependencies))
	for _, dependency := range dependencies {
		db, view, snapshot, err := ParseViewDependencyKey(dependency)
		require.NoError(t, err)
		require.Equal(t, "local_db", db)
		require.Equal(t, ctx.snapshot, snapshot)
		views = append(views, view)
	}
	require.ElementsMatch(t, []string{"proxy_mid", "proxy"}, views)

	omitted := errors.New("restore omitted subscription")
	checkOmitted := func(schema string) (*SubscriptionMeta, error) {
		if schema == "sub" {
			return nil, omitted
		}
		return nil, nil
	}
	for _, relation := range []string{"sub.export", "local_db.proxy_mid"} {
		_, err := CollectRestoreViewDependencies(ctx, parse("create view local_db.restored as select * from "+relation).(*tree.CreateView), ctx.snapshot, checkOmitted)
		require.ErrorIs(t, err, omitted)
	}
	_, err = CollectRestoreViewDependencies(ctx,
		parse("create view local_db.restored as select * from local_db.missing").(*tree.CreateView), ctx.snapshot, checkOmitted)
	require.ErrorContains(t, err, "missing")
	require.NotErrorIs(t, err, omitted)

	// The outer statement cannot see the alias rebuilt by the restore txn.
	// Only its authorized public result definition is needed to sort this view.
	retained := ctx.meta
	ctx.meta = nil
	restoreSubscription := func(schema string) (*SubscriptionMeta, error) {
		if schema == "sub" {
			return retained, nil
		}
		return nil, nil
	}
	_, err = CollectRestoreViewDependencies(ctx,
		parse("create view local_db.restored as select exposed_id from sub.export").(*tree.CreateView), ctx.snapshot, restoreSubscription)
	require.NoError(t, err)
	ctx.meta = retained

	_, err = collect("create view local_db.restored as select amount from sub.export")
	require.ErrorContains(t, err, "amount")
	_, err = collect("create view local_db.restored as select * from local_db.proxy{snapshot='snap'}")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
	_, err = collect("create view local_db.restored as select * from local_db.proxy for update")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)

	ctx.snapshot = nil
	_, err = BuildPlan(ctx, parse("select * from local_db.proxy{snapshot='snap'}"), false)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
	require.Zero(t, ctx.publisherUse)
	_, err = BuildPlan(ctx, parse("select * from local_db.proxy"), false)
	require.NoError(t, err)
	require.Positive(t, ctx.publisherUse)
}

func TestCollectRestoreViewDependenciesRetainsCTESnapshot(t *testing.T) {
	ctx := &queryPublicationRestoreContext{
		queryPublicationOptimizerContext: newQueryPublicationOptimizerContext(t, "select id as exposed_id from terms"),
		snapshot:                         &Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 123}, Tenant: &SnapshotTenant{TenantID: 42}},
	}
	ctx.dbs["local_db"] = true
	sentinel := errors.New("pending table subscription")
	resolve := func(schema string) (*SubscriptionMeta, error) {
		if schema == "sub" {
			return nil, sentinel
		}
		return nil, nil
	}
	for _, selectSQL := range []string{
		"with chosen as (select exposed_id from sub.export) select exposed_id from chosen",
		"with a as (select exposed_id from sub.export), b as (select exposed_id from a) select exposed_id from b",
		"select exposed_id from (with a as (select exposed_id from sub.export) select exposed_id from a) q",
	} {
		t.Run(selectSQL, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "create view local_db.restored as "+selectSQL, 1)
			require.NoError(t, err)
			defer stmt.Free()
			before := ctx.snapshot
			_, err = CollectRestoreViewDependencies(ctx, stmt.(*tree.CreateView), before, resolve)
			require.ErrorIs(t, err, sentinel)
			require.Same(t, before, ctx.snapshot)
		})
	}
	stmt, err := mysql.ParseOne(t.Context(), "create view local_db.restored as with unused as (select exposed_id from sub.export) select 1", 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = CollectRestoreViewDependencies(ctx, stmt.(*tree.CreateView), ctx.snapshot, resolve)
	require.NoError(t, err)
}

func planQueryPublicationForTest(t *testing.T, ctx CompilerContext, sql string) *Plan {
	t.Helper()
	return planQueryPublicationForTestWithPrepare(t, ctx, sql, false)
}

func planQueryPublicationForTestWithPrepare(t *testing.T, ctx CompilerContext, sql string, prepare bool) *Plan {
	t.Helper()
	statement, err := mysql.ParseOne(t.Context(), sql, 1)
	require.NoError(t, err)
	defer statement.Free()
	plan, err := bindAndOptimizeSelectQuery(planpb.Query_SELECT, ctx, statement.(*tree.Select), prepare, false)
	require.NoError(t, err)
	return plan
}

func newQueryPublicationOptimizerContext(t *testing.T, definition string) queryPublicationOptimizerContext {
	t.Helper()
	mock := NewMockOptimizer(false)
	mock.ctxt.ctx = t.Context()
	mock.ctxt.dbs["sales"] = true
	mock.ctxt.dbs["sub"] = true
	mock.ctxt.GetDatabaseIdFunc = func(string, *Snapshot) (uint64, error) { return 11, nil }
	typ := Type{Id: int32(types.T_int32), Width: 32, NotNullable: true}
	mock.ctxt.objects["terms"] = &ObjectRef{Obj: 9030, SchemaName: "sales", ObjName: "terms"}
	mock.ctxt.tables["terms"] = &TableDef{
		TblId: 9030, DbId: 70, Name: "terms", TableType: catalog.SystemOrdinaryRel,
		Cols:          []*ColDef{{Name: "id", Typ: typ, Primary: true}, {Name: "amount", Seqnum: 1, Typ: typ}},
		Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "amount": 1},
	}
	ctx := queryPublicationOptimizerContext{
		queryPublicationTestContext: queryPublicationTestContext{MockCompilerContext: &mock.ctxt},
		meta:                        &SubscriptionMeta{DbName: "sales", SubName: "sub", Name: "export", QueryDatabaseId: 70},
	}
	freezeQueryPublicationForTest(t, ctx, definition)
	return ctx
}

func freezeQueryPublicationForTest(t *testing.T, ctx queryPublicationOptimizerContext, definition string) {
	t.Helper()
	statement, err := mysql.ParseOne(t.Context(), definition, 1)
	require.NoError(t, err)
	defer statement.Free()
	frozen, err := BuildQueryPublicationDefinition(ctx, statement.(*tree.Select), ctx.meta, 1, "", 4)
	require.NoError(t, err)
	encoded, err := json.Marshal(frozen)
	require.NoError(t, err)
	ctx.meta.QueryDefinition = string(encoded)
}

func newQueryPublicationPrepareForTest(t *testing.T, sql string) *tree.PrepareStmt {
	t.Helper()
	stmts, paramCount, err := mysql.ParseWithSQLModeAndParamCount(t.Context(), sql, 1, "")
	require.NoError(t, err)
	t.Cleanup(func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	})
	require.Len(t, stmts, 1)
	return &tree.PrepareStmt{
		Name:       "q",
		Stmt:       stmts[0],
		Parameters: &tree.ParameterRange{First: 1, Count: paramCount},
	}
}

func bindQueryPublicationPrepareArgsForTest(t *testing.T, ctx CompilerContext, binary []bool, raw ...[]byte) {
	t.Helper()
	proc := ctx.GetProcess()
	args := vector.NewVec(types.T_text.ToType())
	t.Cleanup(func() { args.Free(proc.Mp()) })
	for _, value := range raw {
		require.NoError(t, vector.AppendBytes(args, value, value == nil, proc.Mp()))
	}
	proc.SetPrepareParamsWithIsBin(args, binary)
	t.Cleanup(func() { proc.SetPrepareParams(nil) })
	previous := ctx.GetContext()
	ctx.SetContext(WithQueryPublicationPrepareParams(t.Context(), proc))
	t.Cleanup(func() { ctx.SetContext(previous) })
}

func queryPublicationFilterParamSlots(p *Plan) (filters, scanFilters map[int32]bool) {
	filters, scanFilters = make(map[int32]bool), make(map[int32]bool)
	for _, node := range reachableIndexOrderNodes(p) {
		for _, filter := range node.FilterList {
			walkQueryPublicationExpr(filter, func(expr *Expr) {
				if param := expr.GetP(); param != nil {
					filters[param.Pos] = true
					if node.NodeType == planpb.Node_TABLE_SCAN && node.QueryPublicationRef != 0 {
						scanFilters[param.Pos] = true
					}
				}
			})
		}
	}
	return filters, scanFilters
}

func TestQueryPublicationPreparedIntegerPredicateUsesCurrentArgument(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id from sales.terms where amount > 2")
	stmt := newQueryPublicationPrepareForTest(t, "select id from sub.export where id = ?")
	assertPlacement := func(t *testing.T, wantScan bool) {
		t.Helper()
		prepared, err := buildPrepare(stmt, ctx)
		require.NoError(t, err)
		control := prepared.GetDcl().GetPrepare()
		require.Len(t, control.GetParamTypes(), 1)
		filters, scanFilters := queryPublicationFilterParamSlots(control.GetPlan())
		require.Equal(t, map[int32]bool{0: true}, filters)
		require.Equal(t, wantScan, scanFilters[0])
	}
	t.Run("not bound at prepare", func(t *testing.T) {
		assertPlacement(t, false)
	})
	for _, tc := range []struct {
		name     string
		raw      []byte
		binary   bool
		wantScan bool
	}{
		{"first execute", []byte("65537"), false, true},
		{"invalid text", []byte("invalid"), false, false},
		{"maximum signed integer", []byte("2147483647"), false, true},
		{"integer overflow", []byte("2147483648"), false, false},
		{"binary argument", []byte("65537"), true, false},
		{"NULL parameter", nil, false, true},
		{"later execute with another key", []byte("65538"), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bindQueryPublicationPrepareArgsForTest(t, ctx, []bool{tc.binary}, tc.raw)
			assertPlacement(t, tc.wantScan)
		})
	}
}

func TestQueryPublicationPreparedPredicateWithDisplayParameter(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		keySlot   int32
	}{
		{"dense", "select ? as label, id from sub.export where id = ?", 1},
		{"pruned", "select ? as label, p.id from (select id, ? as unused from sub.export where id = ?) p", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newQueryPublicationOptimizerContext(t, "select id from sales.terms where amount > 2")
			stmt := newQueryPublicationPrepareForTest(t, tc.sql)
			for _, args := range []struct {
				name, label, key string
				wantScan         bool
			}{
				{"display text and valid key", "ok", "7", true},
				{"display text and overflowing key", "ok", "2147483648", false},
				{"numeric display and malformed key", "42", "invalid", false},
				{"display text and another valid key", "label", "8", true},
			} {
				t.Run(args.name, func(t *testing.T) {
					params := [][]byte{[]byte(args.label)}
					if tc.keySlot == 2 {
						params = append(params, []byte("2147483648"))
					}
					params = append(params, []byte(args.key))
					bindQueryPublicationPrepareArgsForTest(t, ctx, nil, params...)
					prepared, err := buildPrepare(stmt, ctx)
					require.NoError(t, err)
					control := prepared.GetDcl().GetPrepare()
					require.Len(t, control.GetParamTypes(), int(tc.keySlot)+1)
					filters, scanFilters := queryPublicationFilterParamSlots(control.GetPlan())
					require.Equal(t, map[int32]bool{tc.keySlot: true}, filters)
					require.Equal(t, args.wantScan, scanFilters[tc.keySlot])

					query := control.GetPlan().GetQuery()
					require.Equal(t, []string{"label", "id"}, query.GetHeadings())
					root := query.Nodes[query.Steps[len(query.Steps)-1]]
					require.NotEmpty(t, root.GetProjectList())
					label := root.ProjectList[0].GetP()
					require.NotNil(t, label)
					require.Zero(t, label.Pos)
				})
			}
		})
	}
}

func TestQueryPublicationPreparedPredicateWithPrunedParameter(t *testing.T) {
	const sql = "prepare prior from select ?; prepare q from select p.id from (select id, ? as unused from sub.export where id = ?) p where p.id >= ?"
	ctx := newQueryPublicationOptimizerContext(t, "select id from sales.terms where amount > 2")
	stmts, err := mysql.Parse(t.Context(), sql, 1)
	require.NoError(t, err)
	t.Cleanup(func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	})
	require.Len(t, stmts, 2)
	stmt := stmts[1].(*tree.PrepareStmt)
	require.Equal(t, &tree.ParameterRange{First: 2, Count: 3}, stmt.Parameters)

	for _, tc := range []struct {
		name  string
		key   []byte
		lower string
		slots map[int32]bool
	}{
		{"invalid key and valid range", []byte("invalid"), "7", map[int32]bool{2: true}},
		{"valid key and invalid range", []byte("7"), "2147483648", map[int32]bool{1: true}},
		{"NULL key and valid range", nil, "7", map[int32]bool{1: true, 2: true}},
		{"valid key and valid range", []byte("8"), "7", map[int32]bool{1: true, 2: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bindQueryPublicationPrepareArgsForTest(t, ctx, nil, []byte("2147483648"), tc.key, []byte(tc.lower))
			prepared, err := buildPrepare(stmt, ctx)
			require.NoError(t, err)
			control := prepared.GetDcl().GetPrepare()
			require.Len(t, control.GetParamTypes(), 3)
			filters, scanFilters := queryPublicationFilterParamSlots(control.GetPlan())
			require.Equal(t, map[int32]bool{1: true, 2: true}, filters)
			require.Equal(t, tc.slots, scanFilters)
		})
	}
}

func TestQueryPublicationPreparedRetryCopiesSampleAndRewrite(t *testing.T) {
	const rewrite = "select amount + 1 as id from sales.terms"
	const table = "sub.export"
	const sql = `/*+ {"rewrites":{"sub.export":"` + rewrite + `"}} */ select sample(id + 1, 2 rows) from sub.export where id = ?`
	stmt := newQueryPublicationPrepareForTest(t, sql)
	require.NoError(t, parsers.AddRewriteHintsWithRoleRules(t.Context(), []tree.Statement{stmt.Stmt},
		sql, "", map[string]string{table: rewrite}, 1, nil))
	original := stmt.Stmt.(*tree.Select)
	candidate := cloneTreeNode(original)

	columns := func(selectStmt *tree.Select) tree.Exprs {
		expr := selectStmt.Select.(*tree.SelectClause).Exprs[0].Expr.(*tree.SampleExpr)
		columns, isStar := expr.GetColumns()
		require.False(t, isStar)
		require.Len(t, columns, 1)
		return columns
	}
	candidateColumns := columns(candidate)
	candidateColumns[0].(*tree.BinaryExpr).Left = tree.NewUnresolvedColName("qualified_sample")
	require.Equal(t, "id", columns(original)[0].(*tree.BinaryExpr).Left.(*tree.UnresolvedName).ColName())
	candidateColumns[0] = tree.NewUnresolvedColName("replaced_sample")
	require.IsType(t, &tree.BinaryExpr{}, columns(original)[0])

	candidateRewrite := candidate.RewriteOption.Rewrites[table][0]
	require.Same(t, candidateRewrite, candidate.RewriteOption.RoleRules[table][0])
	candidateRewrite.Stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr.(*tree.BinaryExpr).Left =
		tree.NewUnresolvedColName("qualified_rewrite")
	originalRewrite := original.RewriteOption.Rewrites[table][0].Stmt.(*tree.Select)
	require.Equal(t, "amount", originalRewrite.Select.(*tree.SelectClause).Exprs[0].Expr.(*tree.BinaryExpr).Left.(*tree.UnresolvedName).ColName())
	delete(candidate.RewriteOption.Rewrites, table)
	delete(candidate.RewriteOption.RoleRules, table)
	require.Contains(t, original.RewriteOption.Rewrites, table)
	require.Contains(t, original.RewriteOption.RoleRules, table)
}

func TestQueryPublicationPreparedFallsBackWhenParamCountChanges(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id from sales.terms where amount > 2")
	stmt := newQueryPublicationPrepareForTest(t, "select id from sub.export where id = ?")
	bindQueryPublicationPrepareArgsForTest(t, ctx, nil, []byte("7"), []byte("8"))

	prepared, err := buildPrepare(stmt, ctx)
	require.NoError(t, err)
	control := prepared.GetDcl().GetPrepare()
	require.Len(t, control.GetParamTypes(), 1)
	filters, scanFilters := queryPublicationFilterParamSlots(control.GetPlan())
	require.Equal(t, map[int32]bool{0: true}, filters)
	require.Empty(t, scanFilters)
}

func TestQueryPublicationPreparedParamProofRechecksParameterSlots(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id from sales.terms where amount > 2")
	bindQueryPublicationPrepareArgsForTest(t, ctx, nil, []byte("128"), []byte("label"), []byte("18446744073709551615"))
	wider := queryPublicationParamCast{ordinal: 3, target: types.T_int32}
	narrow := queryPublicationParamCast{ordinal: 3, target: types.T_int8}
	unsigned := queryPublicationParamCast{ordinal: 4, target: types.T_uint64}
	proof := &queryPublicationParamProof{used: map[queryPublicationParamCast]struct{}{wider: {}, narrow: {}, unsigned: {}}}
	require.False(t, proof.retainProven(ctx.GetProcess(), map[int]int{3: 0, 4: 2, 5: 1}))
	require.Equal(t, map[queryPublicationParamCast]struct{}{wider: {}, unsigned: {}}, proof.used)

	retry := &queryPublicationParamProof{used: map[queryPublicationParamCast]struct{}{wider: {}, unsigned: {}}}
	require.False(t, retry.retainProven(ctx.GetProcess(), map[int]int{2: 0, 3: 1, 4: 2}))
	require.Equal(t, map[queryPublicationParamCast]struct{}{unsigned: {}}, retry.used)
	require.False(t, retry.retainProven(ctx.GetProcess(), map[int]int{2: 0, 3: 1, 5: 2}))
	require.Empty(t, retry.used)
}

func TestQueryPublicationComparisonTotality(t *testing.T) {
	for _, tc := range []struct {
		name     string
		id       int32
		domain   types.T
		nullOnly bool
		want     bool
	}{
		{"integer equality", function.EQUAL, types.T_int32, false, true},
		{"integer with NULL", function.EQUAL, types.T_int32, true, true},
		{"BIT equality", function.EQUAL, types.T_bit, false, true},
		{"BIT inequality", function.NOT_EQUAL, types.T_bit, false, false},
		{"BIT inequality with NULL", function.NOT_EQUAL, types.T_bit, true, false},
		{"YEAR ordering", function.LESS_THAN, types.T_year, false, true},
		{"YEAR BETWEEN", function.BETWEEN, types.T_year, false, false},
		{"YEAR BETWEEN with NULL", function.BETWEEN, types.T_year, true, false},
		{"unproved domain with NULL", function.EQUAL, types.T_json, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typ := Type{Id: int32(tc.domain)}
			right := GetColExpr(typ, 0, 1)
			if tc.nullOnly {
				right = &Expr{Typ: Type{Id: int32(types.T_any)}, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Isnull: true}}}
			}
			args := []*Expr{GetColExpr(typ, 0, 0), right}
			if tc.id == function.BETWEEN {
				args = append(args, right)
			}
			expr := &Expr{Expr: &planpb.Expr_F{F: &planpb.Function{
				Func: &ObjectRef{Obj: function.EncodeOverloadID(tc.id, 0)}, Args: args,
			}}}
			require.Equal(t, tc.want, queryPublicationExprIsTotal(expr))
		})
	}
}

func TestQueryPublicationDirectProjectionUsesDerivedTablePredicateRules(t *testing.T) {
	definition := "select id as first_id, id as second_id, amount from sales.terms"
	ctx := newQueryPublicationOptimizerContext(t, definition)
	for _, tc := range []struct {
		name, outer    string
		wantScanFilter bool
	}{
		{"non-key equality", "select p.second_id from %s p where p.amount = 8", true},
		{"range on expression", "select p.second_id from %s p where p.amount + p.first_id >= 8", true},
		{"outer filter stays above limit", "select k.second_id from (select p.second_id, p.amount from %s p order by p.second_id limit 3) k where k.amount = 8", false},
		{"LEFT JOIN retains preserved rows", "select p.second_id from %s p left join sales.terms t on t.id = p.first_id and p.amount = 8", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, source := range []string{"sub.export", "(" + definition + ")"} {
				p := planQueryPublicationForTest(t, ctx, strings.Replace(tc.outer, "%s", source, 1))
				q := p.GetQuery()
				var hasFilter bool
				var walk func(int32)
				walk = func(id int32) {
					node := q.Nodes[id]
					require.False(t, node.QueryPublicationBarrier)
					if node.NodeType == planpb.Node_TABLE_SCAN && node.GetObjRef().GetObjName() == "terms" &&
						(source != "sub.export" || node.QueryPublicationRef != 0) && len(node.FilterList) != 0 {
						hasFilter = true
					}
					for _, child := range node.Children {
						walk(child)
					}
				}
				walk(q.Steps[len(q.Steps)-1])
				require.Equal(t, tc.wantScanFilter, hasFilter, source)
			}
		})
	}
}

func TestQueryPublicationFilteredScanPushesTotalPredicates(t *testing.T) {
	const definition = "select id, amount from sales.terms where amount > 2"
	ctx := newQueryPublicationOptimizerContext(t, definition)
	for _, tc := range []struct {
		name, condition  string
		wantScanFilters  int
		residualFunction string
	}{
		{"primary key point", "p.id = 9", 2, ""},
		{"primary key range", "p.id <= 9", 2, ""},
		{"non-key equality", "p.amount = 8", 2, ""},
		{"non-key range", "p.amount > 4", 2, ""},
		{"mixed conjunction", "p.id = 9 and json_extract(if(p.amount = 0, 'invalid json', '{\"x\": 1}'), '$.x') is not null", 2, "json_extract"},
		{"unsafe disjunction", "(p.id = 9 and p.amount + p.id >= 8) or (p.id = 9 and p.amount + p.id <= 0)", 1, "or"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sources = []string{"sub.export"}
			if tc.residualFunction == "" {
				sources = append(sources, "("+definition+")")
			}
			for _, source := range sources {
				q := planQueryPublicationForTest(t, ctx, "select p.id from "+source+" p where "+tc.condition).GetQuery()
				var scan *Node
				var residual bool
				for node := q.Nodes[q.Steps[len(q.Steps)-1]]; ; node = q.Nodes[node.Children[0]] {
					require.False(t, node.QueryPublicationBarrier)
					if node.NodeType == planpb.Node_TABLE_SCAN {
						scan = node
						break
					}
					residual = residual || queryPublicationTestContainsFunction(node.FilterList, tc.residualFunction)
					require.Len(t, node.Children, 1)
				}
				require.Len(t, scan.FilterList, tc.wantScanFilters, source)
				require.False(t, queryPublicationTestContainsFunction(scan.FilterList, tc.residualFunction))
				require.Equal(t, tc.residualFunction != "", residual)
			}
		})
	}
}

func queryPublicationTestContainsFunction(exprs []*Expr, name string) bool {
	found := false
	if name != "" {
		for _, expr := range exprs {
			walkQueryPublicationExpr(expr, func(e *Expr) {
				found = found || e.GetF().GetFunc().GetObjName() == name
			})
		}
	}
	return found
}

func TestQueryPublicationJoinKeepsPartialPredicatesAbovePublisherRows(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id, amount from terms where amount > 2")
	q := planQueryPublicationForTest(t, ctx, "select p.id from sub.export p join sales.terms l on p.id = l.id "+
		"and json_extract(if(p.amount = l.amount, 'invalid json', '{\"x\": 1}'), '$.x') is not null "+
		"where p.id <= 9").GetQuery()
	var walk func(int32) (bool, bool)
	walk = func(id int32) (publisherScan, partialFilter bool) {
		node := q.Nodes[id]
		require.False(t, node.QueryPublicationBarrier)
		for _, child := range node.Children {
			fromPublisher, childFilter := walk(child)
			publisherScan = publisherScan || fromPublisher
			partialFilter = partialFilter || childFilter
		}
		if node.NodeType == planpb.Node_TABLE_SCAN && node.QueryPublicationRef != 0 {
			require.Len(t, node.FilterList, 2)
			require.False(t, queryPublicationTestContainsFunction(node.FilterList, "json_extract"))
			publisherScan = true
		}
		if queryPublicationTestContainsFunction(node.FilterList, "json_extract") ||
			queryPublicationTestContainsFunction(node.OnList, "json_extract") {
			require.True(t, publisherScan)
			partialFilter = true
		}
		return
	}
	publisherScan, partialFilter := walk(q.Steps[len(q.Steps)-1])
	require.True(t, publisherScan)
	require.True(t, partialFilter)
}

func TestQueryPublicationIntegerDivUsesPrivateOverload(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id from terms")
	table := ctx.tables["terms"]
	table.Name2ColIndex["decimal_amount"] = int32(len(table.Cols))
	table.Cols = append(table.Cols, &ColDef{
		Name: "decimal_amount", Seqnum: 2, Typ: Type{Id: int32(types.T_decimal64), Width: 12, Scale: 2, NotNullable: true},
	})
	freezeQueryPublicationForTest(t, ctx,
		"select id div amount as integral, decimal_amount div amount as exact from terms")
	plan := planQueryPublicationForTest(t, ctx, "select integral, exact from sub.export")
	operands := make(map[types.T]int)
	for _, node := range reachableIndexOrderNodes(plan) {
		for _, projection := range node.ProjectList {
			f := projection.GetF()
			if f == nil || f.Func.GetObjName() != "div" {
				continue
			}
			require.Equal(t, function.EncodeOverloadID(14, 2), f.Func.GetObj())
			require.Equal(t, int32(types.T_int64), projection.Typ.Id)
			require.False(t, projection.Typ.NotNullable)
			require.Len(t, f.Args, 2)
			require.Equal(t, f.Args[0].Typ.Id, f.Args[1].Typ.Id)
			operands[types.T(f.Args[0].Typ.Id)]++
		}
	}
	require.Equal(t, map[types.T]int{types.T_int64: 1, types.T_decimal256: 1}, operands)
}

func TestQueryPublicationPartialPublisherProjectionKeepsItsInput(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id, 10 div amount as score from terms where amount > 2")
	q := planQueryPublicationForTest(t, ctx, "select p.score from sub.export p where p.id = 9").GetQuery()
	var sawSubscriberFilter, sawProjection, sawPublisherFilter bool
	for node := q.Nodes[q.Steps[len(q.Steps)-1]]; ; node = q.Nodes[node.Children[0]] {
		require.False(t, node.QueryPublicationBarrier)
		if queryPublicationTestContainsFunction(node.FilterList, "=") {
			require.False(t, sawProjection)
			sawSubscriberFilter = true
		}
		if queryPublicationTestContainsFunction(node.ProjectList, "div") {
			require.True(t, sawSubscriberFilter)
			sawProjection = true
		}
		if queryPublicationTestContainsFunction(node.FilterList, ">") {
			require.True(t, sawProjection)
			sawPublisherFilter = true
		}
		if node.NodeType == planpb.Node_TABLE_SCAN {
			require.NotZero(t, node.QueryPublicationRef)
			break
		}
		require.Len(t, node.Children, 1)
	}
	require.True(t, sawSubscriberFilter && sawProjection && sawPublisherFilter)
}

func TestQueryPublicationOriginSurvivesTransparentWindowOutput(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id as first_id, id as second_id, amount from terms")
	p := planQueryPublicationForTest(t, ctx, "select row_number() over(order by s.x) as rn, s.x, s.y as aliased, "+
		"s.x + 1 as computed, l.id as local_id from sales.terms l left join "+
		"(select first_id as x, second_id as y from sub.export) s on l.id = s.x")
	columns := GetResultColumnsFromPlan(p)
	require.Len(t, columns, 5)
	require.Len(t, p.GetQuery().QueryPublicationResultColumns, 2)
	require.Nil(t, columns[0].QueryPublicationMetadata)
	require.Nil(t, columns[3].QueryPublicationMetadata)
	require.Nil(t, columns[4].QueryPublicationMetadata)
	for i, name := range []string{"first_id", "second_id"} {
		col := columns[i+1]
		require.Equal(t, name, col.OriginName)
		require.Equal(t, "sub", col.DbName)
		require.Equal(t, "export", col.TblName)
		require.False(t, col.Typ.NotNullable)
	}
	require.Equal(t, "aliased", columns[2].Name)
}

func addQueryPublicationTestIndex(ctx queryPublicationOptimizerContext) *IndexDef {
	table := ctx.tables["terms"]
	index := &IndexDef{
		IndexName: "amount_key", IndexTableName: catalog.UniqueIndexTableNamePrefix + "amount",
		TableExist: true, Unique: true, Parts: []string{"amount"},
	}
	table.Indexes = []*IndexDef{index}
	ctx.objects["terms"].PubInfo = &planpb.PubInfo{TenantId: 7}
	ctx.objects[index.IndexTableName] = &ObjectRef{Obj: 9031, SchemaName: "sales", ObjName: index.IndexTableName, PubInfo: &planpb.PubInfo{TenantId: 7}}
	ctx.tables[index.IndexTableName] = &TableDef{
		TblId: 9031, DbId: 70, Name: index.IndexTableName, TableType: catalog.SystemIndexRel,
		Pkey: &planpb.PrimaryKeyDef{PkeyColName: catalog.IndexTableIndexColName, Names: []string{catalog.IndexTableIndexColName}},
		Cols: []*ColDef{
			{Name: catalog.IndexTableIndexColName, Typ: table.Cols[1].Typ, Primary: true},
			{Name: catalog.IndexTablePrimaryColName, Typ: table.Cols[0].Typ, Seqnum: 1},
		},
		Name2ColIndex: map[string]int32{catalog.IndexTableIndexColName: 0, catalog.IndexTablePrimaryColName: 1},
	}
	ctx.meta.AccountId = 7
	return index
}

func TestQueryPublicationFilteredScanUsesPublisherIndex(t *testing.T) {
	const definition = "select id, amount from sales.terms where id > 2"
	ctx := newQueryPublicationOptimizerContext(t, definition)
	index := addQueryPublicationTestIndex(ctx)
	for _, source := range []string{"sub.export", "(" + definition + ")"} {
		q := planQueryPublicationForTest(t, ctx, "select p.id from "+source+" p where p.amount = 8").GetQuery()
		var base, indexed *Node
		var walk func(int32)
		walk = func(id int32) {
			node := q.Nodes[id]
			require.False(t, node.QueryPublicationBarrier)
			if node.NodeType == planpb.Node_TABLE_SCAN {
				switch node.GetObjRef().GetObj() {
				case 9030:
					base = node
				case 9031:
					indexed = node
				}
			}
			for _, child := range node.Children {
				walk(child)
			}
		}
		walk(q.Steps[len(q.Steps)-1])
		require.NotNil(t, base, source)
		require.NotNil(t, indexed, source)
		require.Equal(t, index.IndexName, indexed.IndexScanInfo.IndexName)
		require.Equal(t, int32(7), base.GetObjRef().GetPubInfo().GetTenantId())
		require.Equal(t, int32(7), indexed.GetObjRef().GetPubInfo().GetTenantId())
		require.True(t, queryPublicationTestContainsFunction(indexed.FilterList, "="))
		require.True(t, queryPublicationTestContainsFunction(base.FilterList, ">"))
		require.Equal(t, base.QueryPublicationRef, indexed.QueryPublicationRef)
		require.Equal(t, source == "sub.export", indexed.QueryPublicationRef != 0)
	}
}

func TestQueryPublicationSafeJoinUsesPublisherProbeIndex(t *testing.T) {
	const definition = "select id, amount from sales.terms where id > 2"
	ctx := newQueryPublicationOptimizerContext(t, definition)
	index := addQueryPublicationTestIndex(ctx)
	const buildID = 9032
	typ := ctx.tables["terms"].Cols[0].Typ
	ctx.objects["probe_keys"] = &ObjectRef{Obj: buildID, SchemaName: "sales", ObjName: "probe_keys"}
	ctx.tables["probe_keys"] = &TableDef{
		TblId: buildID, DbId: 70, Name: "probe_keys", TableType: catalog.SystemOrdinaryRel,
		Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Cols:          []*ColDef{{Name: "id", Typ: typ, Primary: true}, {Name: "enabled", Typ: typ, Seqnum: 1}},
		Name2ColIndex: map[string]int32{"id": 0, "enabled": 1},
	}
	ctx.stats = map[int64]*statsinfo.StatsInfo{
		9030:    {TableCnt: 100000, BlockNumber: 13, NdvMap: map[string]float64{"id": 100000, "amount": 100000}},
		buildID: {TableCnt: 1000, BlockNumber: 1, NdvMap: map[string]float64{"id": 1000, "enabled": 1000}},
	}
	for _, tc := range []struct{ name, source string }{
		{"publication", "sub.export"}, {"derived", "(" + definition + ")"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := planQueryPublicationForTest(t, ctx, "select p.id from "+tc.source+" p join sales.probe_keys k on p.amount = k.id where k.enabled = 1")
			var probe *Node
			for _, node := range reachableIndexOrderNodes(p) {
				if node.GetObjRef().GetObjName() == index.IndexTableName && len(node.RuntimeFilterProbeList) != 0 {
					probe = node
					break
				}
			}
			if probe == nil {
				for _, node := range reachableIndexOrderNodes(p) {
					t.Logf("node=%d type=%s obj=%s publication=%d children=%v filter=%v on=%v stats=%v",
						node.NodeId, node.NodeType, node.GetObjRef().GetObjName(), node.QueryPublicationRef,
						node.Children, node.FilterList, node.OnList, node.Stats)
				}
			}
			require.NotNil(t, probe)
			require.Equal(t, tc.name == "publication", probe.QueryPublicationRef != 0)
		})
	}

	t.Run("local sibling predicate deduction", func(t *testing.T) {
		const localQuery = "select l.id from sales.terms l join sales.probe_keys k on l.id = k.id where abs(l.id) = 1 limit 10"
		for _, sql := range []string{localQuery, "select s.id from sub.export p join (" + localQuery + ") s on p.id = s.id"} {
			p := planQueryPublicationForTest(t, ctx, sql)
			var localBuildFilter bool
			for _, node := range reachableIndexOrderNodes(p) {
				if node.GetObjRef().GetObjName() == "probe_keys" && node.QueryPublicationRef == 0 {
					localBuildFilter = queryPublicationTestContainsFunction(node.FilterList, "abs")
				}
			}
			require.True(t, localBuildFilter, sql)
		}
	})
}

func TestQueryPublicationAggregateKeepsPublicationJoinInput(t *testing.T) {
	const definition = "select a.amount from sales.terms a join sales.terms b on a.amount = b.amount"
	ctx := newQueryPublicationOptimizerContext(t, definition)
	stats := &statsinfo.StatsInfo{
		TableCnt: 1000, BlockNumber: 1, NdvMap: map[string]float64{"id": 1000, "amount": 10},
		SizeMap: map[string]uint64{"id": 4000, "amount": 4000},
	}
	ctx.stats = map[int64]*statsinfo.StatsInfo{9030: stats}
	ctx.statsCache = NewStatsCache()
	ctx.statsCache.Set(9030, stats)

	for _, test := range []struct {
		name, source string
		wantEarlySum bool
	}{
		{"publication", "sub.export", false},
		{"derived", "(" + definition + ")", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			q := planQueryPublicationForTest(t, ctx, "select sum(p.amount) from "+test.source+" p").GetQuery()
			var earlySum, resultSum, hasJoin bool
			var walk func(int32, bool)
			walk = func(id int32, belowJoin bool) {
				node := q.Nodes[id]
				if queryPublicationTestContainsFunction(node.AggList, "sum") {
					earlySum = earlySum || belowJoin
					resultSum = resultSum || !belowJoin
				}
				hasJoin = hasJoin || node.NodeType == planpb.Node_JOIN
				for _, child := range node.Children {
					walk(child, belowJoin || node.NodeType == planpb.Node_JOIN)
				}
			}
			walk(q.Steps[len(q.Steps)-1], false)
			require.True(t, hasJoin)
			require.True(t, resultSum)
			require.Equal(t, test.wantEarlySum, earlySum)
		})
	}
}

func TestQueryPublicationIndexUsesRegisteredPublisherRelation(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id from terms")
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, true)
	index := addQueryPublicationTestIndex(ctx)
	table := ctx.tables["terms"]
	scan := &planpb.Node{
		ObjRef:   &ObjectRef{Obj: 9030, SchemaName: "sales", ObjName: "terms", PubInfo: &planpb.PubInfo{TenantId: 7}},
		TableDef: table, QueryPublicationRef: 1,
	}
	ref, def, err := builder.resolveScanIndex(scan, index, nil)
	require.NoError(t, err)
	require.Equal(t, int64(9031), ref.GetObj())
	require.Equal(t, uint64(9031), def.GetTblId())

	unregistered := *index
	ref, def, err = builder.resolveScanIndex(scan, &unregistered, nil)
	require.NoError(t, err)
	require.Nil(t, ref)
	require.Nil(t, def)

	ctx.objects[index.IndexTableName].PubInfo.TenantId = 8
	ref, def, err = builder.resolveScanIndex(scan, index, nil)
	require.NoError(t, err)
	require.Nil(t, ref)
	require.Nil(t, def)
}
