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

package plan

import (
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func buildEnumRowCompareQuery(t *testing.T, ctx *MockCompilerContext, sql string) error {
	t.Helper()
	stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
	require.NoError(t, err, "%s", sql)
	defer stmts[0].Free()
	_, err = BuildPlan(ctx, stmts[0], false, nil)
	return err
}

// Row ordering uses each field before the last twice. The ENUM/SET label
// display is stable for one ordinal and declaration despite its legacy
// volatile flag (#35514).
func TestRowOrderingComparisonAdmitsEnumSetLabel(t *testing.T) {
	enumType := planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
	framedType := planpb.Type{Id: int32(types.T_enum), Enumvalues: "2#1:11:9", Charset: types.EnumEncodingFramed}
	setType := planpb.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
	const table = "constraint_test.single_idx_t"
	for _, valType := range []planpb.Type{enumType, framedType, setType} {
		for _, op := range []string{"<", "<=", ">", ">="} {
			for _, sql := range []string{
				fmt.Sprintf("select (length(val), id) %s (select 1, 2) from %s", op, table),
				fmt.Sprintf("select (concat(val, ''), id) %s (select '9', 2) from %s", op, table),
				fmt.Sprintf("select (cast(concat(val, '0') as unsigned), id) %s (select 100, 2) from %s", op, table),
				fmt.Sprintf("select (select 1, 2) %s (length(val), id) from %s", op, table),
				fmt.Sprintf("select (id, length(val)) %s (select 1, 2) from %s", op, table),
				fmt.Sprintf("select (val, id) %s (select '9', 2) from %s", op, table),
				fmt.Sprintf("select (val, id) %s (select t.val, 2) from %s t", op, table),
				fmt.Sprintf("select id from %s where (length(val), id) %s (select 1, 2)", table, op),
			} {
				ctx := enumNumericMockContext(t, planpb.Type{Id: int32(types.T_int32)}, valType)
				assert.NoError(t, buildEnumRowCompareQuery(t, ctx, sql), "%s (%s)", sql, valType.Enumvalues)
			}
		}
	}
}

// Every other input of a repeated field is still checked: a label next to a
// volatile call keeps the field single-evaluation only.
func TestRowOrderingComparisonEnumLabelKeepsOtherVolatileInputs(t *testing.T) {
	enumType := planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
	const table = "constraint_test.single_idx_t"
	for _, sql := range []string{
		"select (concat(val, rand()), id) < (select '9', 2) from " + table,
		"select (concat(val, nextval('row_cmp_seq')), id) <= (select '9', 2) from " + table,
		"select (select '9', 2) > (concat(val, rand()), id) from " + table,
		"select (length(val), id) >= (select rand(), 2) from " + table,
		"select (llm_chat('echo', '', '', '', concat(val, '')), id) < (select '9', 2) from " + table,
		"select (vector_dims(llm_embedding('echo', '', '', '', concat(val, ''))), id) < (select 1, 2) from " + table,
		"select (length(val), llm_chat('echo', '', '', '', cast(id as char)), id) < (select 1, '9', 2) from " + table,
	} {
		ctx := enumNumericMockContext(t, planpb.Type{Id: int32(types.T_int32)}, enumType)
		require.ErrorContains(t, buildEnumRowCompareQuery(t, ctx, sql), "volatile row ordering comparison", sql)
	}
	ctx := enumNumericMockContext(t, planpb.Type{Id: int32(types.T_int32)}, enumType)
	require.NoError(t, buildEnumRowCompareQuery(t, ctx,
		"select (length(val), llm_chat('echo', '', '', '', concat(val, ''))) < (select 1, '9') from "+table))
}

// SQL binding supplies the column's own declaration. Build mismatched calls
// directly and exercise the guard on a repeated subquery projection.
func TestRowOrderingAllowanceIsLabelDisplayOnly(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(false, newPlanTestProcess(t)), false, false)
	ctx := builder.GetContext()
	check := func(field *Expr, unsafe bool) {
		t.Helper()
		left := &Expr{Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*Expr{
			makePlan2StringConstExprWithType("1"), makePlan2Int64ConstExprWithType(0),
		}}}}
		_, err := builder.generateRowComparisonWithProjects("<", left, []*Expr{field, makePlan2Int64ConstExprWithType(1)}, true)
		if unsafe {
			assert.ErrorContains(t, err, "volatile row ordering comparison", field)
		} else {
			assert.NoError(t, err, field)
		}
	}

	enumType := planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
	column := &Expr{Typ: enumType, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1}}}
	for _, tc := range []struct {
		domain string
		unsafe bool
	}{
		{"1,9", false},
		{"1", true},
		{"9,1", true},
	} {
		display, err := BindFuncExprImplByPlanExpr(ctx, moEnumCastIndexToValueFun,
			[]*Expr{makePlan2StringConstExprWithType(tc.domain), column})
		require.NoError(t, err)
		require.True(t, containsVolatileFunction(display), "folding/pushdown admission stays conservative")
		check(display, tc.unsafe)
	}

	framed := &Expr{Typ: planpb.Type{Id: int32(types.T_enum), Enumvalues: "2#1:11:9", Charset: types.EnumEncodingFramed},
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1}}}
	for _, tag := range []int64{int64(types.EnumEncodingFramed), int64(types.EnumEncodingLegacy)} {
		display, err := BindFuncExprImplByPlanExpr(ctx, moEnumCastIndexToValueFun,
			[]*Expr{makePlan2StringConstExprWithType(framed.Typ.Enumvalues), framed, makePlan2Int64ConstExprWithType(tag)})
		require.NoError(t, err)
		check(display, tag != int64(types.EnumEncodingFramed))
	}

	setColumn := &Expr{Typ: planpb.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"},
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1}}}
	for _, tc := range []struct {
		domain string
		unsafe bool
	}{
		{"a,b", false},
		{"a", true},
	} {
		display, err := BindFuncExprImplByPlanExpr(ctx, moSetCastIndexToValueFun,
			[]*Expr{makePlan2StringConstExprWithType(tc.domain), setColumn})
		require.NoError(t, err)
		check(display, tc.unsafe)
	}

	// A temporal integer policy cast stays volatile here: only the guarded
	// scalar-projection lift admits it.
	temporal := types.T_datetime.ToTypeWithScale(6)
	target := types.T_int64.ToType()
	stored := &Expr{Typ: makePlan2Type(&temporal), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1}}}
	source, err := appendSyntaxExplicitCastBeforeExpr(ctx, stored, stored.Typ)
	require.NoError(t, err)
	converted, err := appendExplicitCastBeforeExpr(ctx, source, makePlan2Type(&target))
	require.NoError(t, err)
	require.True(t, isTemporalIntegerPolicyCast(converted))
	require.False(t, containsVolatileFunctionImpl(converted, true))
	check(converted, true)
}

// Under a numeric CAST, a string function can bind the ordinal instead of the
// label (#35439). A row admitted for a label must not compare such a value,
// whichever field or side holds it.
func TestRowOrderingLabelRowRejectsOrdinalAsText(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(false, newPlanTestProcess(t)), false, false)
	ctx := builder.GetContext()
	bind := func(name string, args ...*Expr) *Expr {
		t.Helper()
		expr, err := BindFuncExprImplByPlanExpr(ctx, name, args)
		require.NoError(t, err)
		return expr
	}
	castTo := func(expr *Expr, oid types.T) *Expr {
		t.Helper()
		target := oid.ToType()
		expr, err := appendExplicitCastBeforeExpr(ctx, expr, makePlan2Type(&target))
		require.NoError(t, err)
		return expr
	}
	number := makePlan2Int64ConstExprWithType
	for _, tc := range []struct {
		display string
		typ     planpb.Type
	}{
		{moEnumCastIndexToValueFun, planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}},
		{moSetCastIndexToValueFun, planpb.Type{Id: int32(types.T_uint64), Enumvalues: "4,8"}},
	} {
		column := func() *Expr {
			return &Expr{Typ: tc.typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1}}}
		}
		label := func() *Expr {
			return bind(tc.display, makePlan2StringConstExprWithType(tc.typ.Enumvalues), column())
		}
		concatOf := func(expr *Expr) *Expr {
			return castTo(bind("concat", expr, makePlan2StringConstExprWithType("0")), types.T_uint64)
		}
		for name, row := range map[string]struct {
			left, right []*Expr
			rejected    bool
		}{
			"ordinal against label":        {[]*Expr{concatOf(column()), number(0)}, []*Expr{concatOf(label()), number(0)}, true},
			"label against ordinal":        {[]*Expr{concatOf(label()), number(0)}, []*Expr{concatOf(column()), number(0)}, true},
			"ordinal in the last field":    {[]*Expr{bind("length", label()), concatOf(column())}, []*Expr{number(1), number(50)}, true},
			"ordinal next to a label":      {[]*Expr{concatOf(column()), bind("length", label()), number(0)}, []*Expr{number(50), number(0), number(0)}, true},
			"ordinal cast inside a string": {[]*Expr{bind("length", label()), concatOf(castTo(column(), types.T_uint64))}, []*Expr{number(1), number(50)}, true},
			"label on both sides":          {[]*Expr{concatOf(label()), number(0)}, []*Expr{concatOf(label()), number(0)}, false},
			"ordinal compared as a number": {[]*Expr{bind("length", label()), castTo(column(), types.T_uint64)}, []*Expr{number(1), number(5)}, false},
			"ordinal in arithmetic":        {[]*Expr{bind("length", label()), bind("+", castTo(column(), types.T_uint64), number(1))}, []*Expr{number(1), number(5)}, false},
		} {
			left := &Expr{Expr: &planpb.Expr_List{List: &planpb.ExprList{List: row.left}}}
			_, err := builder.generateRowComparisonWithProjects("<", left, row.right, true)
			if row.rejected {
				assert.ErrorContains(t, err, "ENUM or SET ordinal", "%s: %s", tc.display, name)
			} else {
				assert.NoError(t, err, "%s: %s", tc.display, name)
			}
		}
	}
}

// Comparing a string to a decimal converts both operands to DOUBLE, which can
// issue a warning. Both comparisons of the field must share that conversion,
// not just the expression below it.
func TestRowOrderingLabelSharesImplicitConversions(t *testing.T) {
	enumType := planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
	const table = "constraint_test.single_idx_t"
	for _, sql := range []string{
		"select (9.0, 0) < (select concat(t.val, 'x'), 1) from " + table + " t",
		"select (concat(val, 'x'), 0) >= (select 9.0, 1) from " + table,
		"select (concat(val, 'x'), length(val), 0) < (select 9.0, 0, 1) from " + table,
		// The right operand also occurs in a branch of the left one, which
		// only computes it for the selected rows.
		"select (if(concat(val, '') = '1', length(val), 1), 0) < (select length(t.val), 1) from " + table + " t",
		"select (case when id = 1 then concat(val, '') else '1' end, 0) >= (select concat(t.val, ''), 1) from " + table + " t",
	} {
		ctx := enumNumericMockContext(t, planpb.Type{Id: int32(types.T_int32)}, enumType)
		memos := make(map[int32]int)
		unshared := 0
		var visit func(expr *Expr, shared bool)
		visit = func(expr *Expr, shared bool) {
			if expr.AuxId < 0 {
				require.False(t, shared, "a memo below another expression's memo can cover fewer rows: %s", sql)
				memos[expr.AuxId]++
				shared = true
			}
			fn := expr.GetF()
			if fn == nil {
				return
			}
			if fn.Func.ObjName == "cast" && types.T(expr.Typ.Id) == types.T_float64 && !shared {
				unshared++
			}
			for _, arg := range fn.Args {
				visit(arg, shared)
			}
		}
		query := buildPlanForEnumNumericQuery(t, ctx, sql)
		for _, node := range query.Nodes {
			for _, expr := range node.ProjectList {
				visit(expr, false)
			}
		}
		require.NotEmpty(t, memos, sql)
		require.Zero(t, unshared, "a conversion outside the memo runs once per comparison: %s", sql)
		for id, uses := range memos {
			require.Equal(t, 2, uses, "memo %d: %s", id, sql)
		}
	}
}

// A compared field can be a reference to a value computed elsewhere in the plan.
// The ordinal check has to see it on either side of the comparison.
func TestRowOrderingLabelRowRejectsOrdinalInSubquery(t *testing.T) {
	const table = "constraint_test.single_idx_t"
	for _, valType := range []planpb.Type{
		{Id: int32(types.T_enum), Enumvalues: "1,9"},
		{Id: int32(types.T_uint64), Enumvalues: "1,9"},
	} {
		build := func(sql string) error {
			ctx := enumNumericMockContext(t, planpb.Type{Id: int32(types.T_int32)}, valType)
			return buildEnumRowCompareQuery(t, ctx, sql)
		}
		probe := "select cast(concat(val, '0') as unsigned) from " + table
		ctx := enumNumericMockContext(t, planpb.Type{Id: int32(types.T_int32)}, valType)
		ordinal := !strings.Contains(buildPlanForEnumNumericQuery(t, ctx, probe).String(), "cast_index_to")
		for _, sql := range []string{
			"select (length(t.val), 0) > (select cast(concat(u.val, '0') as unsigned), 0 from %[1]s u where u.id = t.id) from %[1]s t",
			"select (length(t.val), 0) > (select max(cast(concat(u.val, '0') as unsigned)), 0 from %[1]s u where u.id = t.id) from %[1]s t",
			"select (length(t.val), 0) > (select max(cast(concat(u.val, '0') as unsigned)), 0 from %[1]s u) from %[1]s t",
			"select (length(t.val), 0) > (select cast(concat(u.val, '0') as unsigned), 0 from %[1]s u limit 1) from %[1]s t",
			"select ((select cast(concat(u.val, '0') as unsigned) from %[1]s u where u.id = t.id), 0) < (select length(t.val), 0) from %[1]s t",
			"select (length(t.val), (select cast(concat(u.val, '0') as unsigned) from %[1]s u where u.id = t.id)) < (select 1, 50) from %[1]s t",
			"select (length(t.val), 0) > (select d.x, 0 from (select id, cast(concat(val, '0') as unsigned) x from %[1]s) d where d.id = t.id) from %[1]s t",
			"select (length(t.val), 0) > (select cast(concat(u.val, '0') as unsigned), 0 from %[1]s u where false union all select 1, 0) from %[1]s t",
			"select (length(t.val), max(cast(concat(t.val, '0') as unsigned)) over ()) < (select 1, 50) from %[1]s t",
			// Inputs that choose or order the rows behind a compared value.
			"select (length(t.val), row_number() over (order by cast(concat(t.val, '0') as unsigned))) < (select 1, 2) from %[1]s t",
			"select (length(t.val), count(*) over (partition by cast(concat(t.val, '0') as unsigned))) < (select 1, 2) from %[1]s t",
			"select (length(t.val), 0) < (select count(*), 1 from %[1]s u where cast(concat(u.val, '0') as unsigned) > 50) from %[1]s t",
			"select (length(t.val), 0) < (select count(*), 1 from %[1]s u where u.id = t.id and (u.val = '9' or cast(concat(u.val, '0') as unsigned) > 50)) from %[1]s t",
			"select (length(t.val), 0) < (select u.id, 1 from %[1]s u order by cast(concat(u.val, '0') as unsigned) limit 1) from %[1]s t",
			"select (length(t.val), 0) < (select count(*), 1 from %[1]s u join %[1]s v on cast(concat(u.val, '0') as unsigned) = v.id) from %[1]s t",
			"select (length(t.val), 0) < (select count(*), 1 from %[1]s u group by u.id having max(cast(concat(u.val, '0') as unsigned)) > 50 limit 1) from %[1]s t",
			"with c as (select id, cast(concat(val, '0') as unsigned) x from %[1]s) select (length(t.val), c.x) < (select 1, 50) from %[1]s t join c on c.id = t.id",
		} {
			err := build(fmt.Sprintf(sql, table))
			if ordinal {
				assert.ErrorContains(t, err, "ENUM or SET ordinal", sql)
			} else { // #35439 is fixed: both sides read the label
				assert.NoError(t, err, sql)
			}
		}
		for _, sql := range []string{
			"select (length(t.val), 0) > (select cast(u.val as unsigned), 0 from %[1]s u where u.id = t.id) from %[1]s t",
			"select (length(t.val), 0) > (select max(length(u.val)), 0 from %[1]s u where u.id = t.id) from %[1]s t",
			"select (length(t.val), 0) > (select count(u.val), 0 from %[1]s u) from %[1]s t",
			"select (length(t.val), row_number() over (partition by t.val order by t.val)) < (select 1, 2) from %[1]s t",
			"select (length(t.val), row_number() over (order by cast(t.val as unsigned), t.val + 1)) < (select 1, 2) from %[1]s t",
			"select (length(t.val), 0) < (select count(*), 1 from %[1]s u where u.val = 1 and u.val + 1 > 1) from %[1]s t",
			"select (length(t.val), 0) < (select count(*), 1 from %[1]s u where not (u.val = '9' or u.val is null)) from %[1]s t",
			"select (length(t.val), 0) < (select count(*), 1 from %[1]s u where u.val in ('1', '9') and concat(u.val, '') like '9%%') from %[1]s t",
			"select (length(t.val), 0) < (select u.id, 1 from %[1]s u order by u.val limit 1) from %[1]s t",
			"select (length(t.val), 0) < (select count(*), 1 from %[1]s u join %[1]s v on u.val = v.val) from %[1]s t",
		} {
			assert.NoError(t, build(fmt.Sprintf(sql, table)), sql)
		}
	}
}
