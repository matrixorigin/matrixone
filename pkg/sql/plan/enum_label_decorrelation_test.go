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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// An outer ENUM/SET column binds inside a subquery as its label display
// call, cast_index_to_value / cast_index_to_set_value over the correlated
// ordinal (#35440). That call is a pure function of the stored ordinal and
// the column's own declaration, so a correlated scalar projection over it
// decorrelates like any other pure projection.
func TestCorrelatedScalarProjectionOverEnumLabelDecorrelates(t *testing.T) {
	enumType := planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
	// New columns use the framed member encoding and bind the tagged display.
	framedType := planpb.Type{Id: int32(types.T_enum), Enumvalues: "2#1:11:9", Charset: types.EnumEncodingFramed}
	setType := planpb.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
	for _, tc := range []struct {
		valType planpb.Type
		sql     string
	}{
		{enumType, "select (select t.val where false) from constraint_test.single_idx_t t"},
		{enumType, "select (select t.val from constraint_test.single_idx_t u where u.id = t.id) from constraint_test.single_idx_t t"},
		{enumType, "select (select concat(t.val, '!') where false) from constraint_test.single_idx_t t"},
		{enumType, "select (select t.val from constraint_test.single_idx_t u where u.id > t.id limit 1) from constraint_test.single_idx_t t"},
		{framedType, "select (select t.val where false) from constraint_test.single_idx_t t"},
		{framedType, "select (select t.val from constraint_test.single_idx_t u where u.id = t.id) from constraint_test.single_idx_t t"},
		{setType, "select (select t.val where false) from constraint_test.single_idx_t t"},
		{setType, "select (select t.val from constraint_test.single_idx_t u where u.id = t.id) from constraint_test.single_idx_t t"},
	} {
		ctx := enumNumericMockContext(t, planpb.Type{Id: int32(types.T_int32)}, tc.valType)
		q := buildPlanForEnumNumericQuery(t, ctx, tc.sql)
		assertReachablePlanHasNoCorrelatedExpr(t, q)
	}
}

// Only the label display under the operand's own declaration is proven
// pure. Under another declaration a stored ordinal can overflow the members
// and raise an error, so that call stays volatile for the lift too. Ordinary
// SQL cannot author either call over a column (the column binds as its
// display first), so the policy is checked directly.
func TestEnumLabelDisplayGuardedLiftProof(t *testing.T) {
	ctx := context.Background()
	enumType := planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
	column := &Expr{Typ: enumType, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1}}}
	framed := &Expr{Typ: planpb.Type{Id: int32(types.T_enum), Enumvalues: "2#1:11:9", Charset: types.EnumEncodingFramed},
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1}}}
	for _, tag := range []int64{int64(types.EnumEncodingFramed), int64(types.EnumEncodingLegacy)} {
		display, err := BindFuncExprImplByPlanExpr(ctx, moEnumCastIndexToValueFun,
			[]*Expr{makePlan2StringConstExprWithType(framed.Typ.Enumvalues), framed, makePlan2Int64ConstExprWithType(tag)})
		require.NoError(t, err)
		require.Equal(t, tag != int64(types.EnumEncodingFramed), containsVolatileFunctionImpl(display, true),
			"the tag must name the operand's own encoding")
	}
	for _, tc := range []struct {
		domain string
		unsafe bool
	}{
		{"1,9", false},
		{"1", true},
	} {
		display, err := BindFuncExprImplByPlanExpr(ctx, moEnumCastIndexToValueFun,
			[]*Expr{makePlan2StringConstExprWithType(tc.domain), column})
		require.NoError(t, err)
		require.True(t, containsVolatileFunction(display), "folding/pushdown admission stays conservative")
		require.Equal(t, tc.unsafe, containsVolatileFunctionImpl(display, true), tc.domain)
	}

	setType := planpb.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
	setColumn := &Expr{Typ: setType, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1}}}
	display, err := BindFuncExprImplByPlanExpr(ctx, moSetCastIndexToValueFun,
		[]*Expr{makePlan2StringConstExprWithType("a,b"), setColumn})
	require.NoError(t, err)
	require.True(t, containsVolatileFunction(display))
	require.False(t, containsVolatileFunctionImpl(display, true))

	random, err := BindFuncExprImplByPlanExpr(ctx, "rand", nil)
	require.NoError(t, err)
	label, err := BindFuncExprImplByPlanExpr(ctx, moEnumCastIndexToValueFun,
		[]*Expr{makePlan2StringConstExprWithType("1,9"), column})
	require.NoError(t, err)
	mixed, err := BindFuncExprImplByPlanExpr(ctx, "concat", []*Expr{label, random})
	require.NoError(t, err)
	require.True(t, containsVolatileFunctionImpl(mixed, true), "other volatile inputs stay inadmissible")
}
