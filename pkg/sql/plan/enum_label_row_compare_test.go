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
