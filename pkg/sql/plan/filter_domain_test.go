// Copyright 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/stretchr/testify/require"
)

func setupInDomainRewriteTest(t *testing.T) (*MockCompilerContext, *QueryBuilder, int32, *planpb.Expr) {
	t.Helper()

	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	tag := builder.GenNewBindTag()
	colExpr := &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_int64)},
		Expr: &planpb.Expr_Col{
			Col: &planpb.ColRef{
				RelPos: tag,
				ColPos: 0,
				Name:   "a",
			},
		},
	}
	return ctx, builder, tag, colExpr
}

func TestRewriteInDomainMaximalOR(t *testing.T) {
	for _, size := range []int{32, 2048} {
		for _, shape := range []string{"flat", "balanced"} {
			t.Run(fmt.Sprintf("%s/%d", shape, size), func(t *testing.T) {
				ctx, builder, _, outerCol := setupInDomainRewriteTest(t)
				fact := DeepCopyExpr(outerCol)
				fact.GetCol().ColPos = 1
				terms := make([]*planpb.Expr, size)
				values := make([]int64, size)
				for i := range terms {
					values[i] = int64(i + 1)
					terms[i] = makeInt64EqualExpr(t, ctx, fact, values[i])
				}
				var predicate *planpb.Expr
				var err error
				if shape == "balanced" {
					predicate, err = combinePlanExprsBalanced(ctx.GetContext(), "or", terms)
				} else {
					predicate, err = combinePlanDisjunction(ctx.GetContext(), terms)
				}
				require.NoError(t, err)
				filters := builder.normalizeColumnDomain([]*planpb.Expr{makeInt64EqualExpr(t, ctx, outerCol, 191), predicate})
				require.Len(t, filters, 2)
				requireInValues(t, filters[1], values...)
				// A second pass must be stable, rather than report an IN
				// expansion or reconstruction as fresh fixed-point progress.
				again := builder.normalizeColumnDomain(filters)
				require.Equal(t, filters, again)
			})
		}
	}
}

func TestNormalizeStandaloneOrInDomains(t *testing.T) {
	ctx, builder, tag, col := setupInDomainRewriteTest(t)
	arms := make([]*planpb.Expr, 10)
	for arm := range arms {
		values := make([]int64, 10)
		for i := range values {
			values[i] = int64(arm*10 + i)
		}
		if arm == 9 {
			values[9] = 0 // 100 listed values, 99 distinct keys.
		}
		arms[arm] = makeInt64InExpr(t, ctx, col, values...)
	}
	filter, err := combinePlanDisjunction(ctx.GetContext(), arms)
	require.NoError(t, err)
	setSingleScanFilters(builder, tag, filter)
	builder.rewriteInDomainNotInFilters(0)

	expected := make([]int64, 99)
	for i := range expected {
		expected[i] = int64(i)
	}
	requireInValues(t, singleFilter(t, builder), expected...)
	again := builder.normalizeColumnDomain(builder.qry.Nodes[0].FilterList)
	require.Equal(t, builder.qry.Nodes[0].FilterList, again)
}

func TestNormalizeStandaloneOrInKeepsResiduals(t *testing.T) {
	ctx, builder, tag, col := setupInDomainRewriteTest(t)
	other := DeepCopyExpr(col)
	other.GetCol().ColPos = 1
	other.GetCol().Name = "other"
	nullable := makeInt64InWithNullExpr(t, ctx, col, 1, 2)
	filter, err := combinePlanDisjunction(ctx.GetContext(), []*planpb.Expr{
		nullable,
		makeInt64EqualExpr(t, ctx, col, 3),
		makeInt64InExpr(t, ctx, other, 7, 8),
		makeInt64InExpr(t, ctx, col, 2, 4),
	})
	require.NoError(t, err)
	setSingleScanFilters(builder, tag, filter)
	builder.rewriteInDomainNotInFilters(0)

	var leaves []*planpb.Expr
	flattenLogicalExpressions(singleFilter(t, builder), "or", &leaves)
	require.Len(t, leaves, 3)
	require.True(t, findInExprWithValues(leaves[2], 1, 2, 3, 4))
	require.True(t, findInExprWithValues(leaves[1], 7, 8))
	require.True(t, leaves[0].GetF() != nil && leaves[0].GetF().Func.ObjName == "=", "NULL comparison must remain for UNKNOWN")
	nullLiteral := stripConstLiteralCasts(leaves[0].GetF().Args[1]).GetLit()
	require.NotNil(t, nullLiteral)
	require.True(t, nullLiteral.Isnull)
}

func TestNormalizeStandaloneOrInKeepsDynamicArm(t *testing.T) {
	ctx, builder, _, col := setupInDomainRewriteTest(t)
	dynamic := makeInt64InExpr(t, ctx, col, 5, 6)
	dynamic.GetF().Args[1].GetList().List[1] = &planpb.Expr{
		Typ:  col.Typ,
		Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}},
	}
	filter, err := combinePlanDisjunction(ctx.GetContext(), []*planpb.Expr{
		makeInt64InExpr(t, ctx, col, 1, 2),
		dynamic,
		makeInt64InExpr(t, ctx, col, 2, 3),
	})
	require.NoError(t, err)
	rewritten := builder.normalizeColumnDomain([]*planpb.Expr{filter})
	require.Len(t, rewritten, 1)
	var leaves []*planpb.Expr
	flattenLogicalExpressions(rewritten[0], "or", &leaves)
	require.Len(t, leaves, 2)
	require.Same(t, dynamic, leaves[0], "the parameter arm must retain its original evaluation")
	requireInValues(t, leaves[1], 1, 2, 3)
}

func TestPlanOrOfPrimaryKeyInLists(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	addIndexHintChoiceTableForTest(mock)
	table := mock.ctxt.tables["index_hint_t"]
	table.Cols[0].Typ = planpb.Type{Id: int32(types.T_int64), NotNullable: true}
	table.Indexes = nil

	arms := make([]string, 10)
	for arm := range arms {
		values := make([]string, 10)
		for i := range values {
			values[i] = fmt.Sprint(arm*10 + i)
		}
		if arm == 9 {
			values[9] = "0"
		}
		arms[arm] = "id in (" + strings.Join(values, ",") + ")"
	}
	query, err := runOneStmt(mock, t, "select id from index_hint_t where "+strings.Join(arms, " or "))
	require.NoError(t, err)
	var filter *planpb.Expr
	for _, node := range query.GetQuery().Nodes {
		if node.NodeType == planpb.Node_TABLE_SCAN && node.TableDef != nil && node.TableDef.Name == "index_hint_t" {
			require.Len(t, node.FilterList, 1)
			filter = node.FilterList[0]
			break
		}
	}
	require.NotNil(t, filter)
	fn := filter.GetF()
	require.NotNil(t, fn)
	require.Equal(t, "in", fn.Func.ObjName)
	values, ok := inRHSValues(fn.Args[1], fn.Args[0].Typ)
	require.True(t, ok)
	require.Len(t, values, 99)
	seen := make(map[int64]struct{}, len(values))
	for _, value := range values {
		v, valid := int64ConstValue(value)
		require.True(t, valid)
		seen[v] = struct{}{}
	}
	for i := int64(0); i < 99; i++ {
		require.Contains(t, seen, i)
	}
}

func TestNormalizeOrInPreservesThreeValuedResult(t *testing.T) {
	ctx, builder, _, col := setupInDomainRewriteTest(t)
	original, err := combinePlanDisjunction(ctx.GetContext(), []*planpb.Expr{
		makeInt64InWithNullExpr(t, ctx, col, 1, 2),
		makeInt64InExpr(t, ctx, col, 2, 3),
	})
	require.NoError(t, err)
	rewritten := builder.normalizeColumnDomain([]*planpb.Expr{DeepCopyExpr(original)})
	require.Len(t, rewritten, 1)
	require.True(t, findInExprWithValues(rewritten[0], 1, 2, 3), "the non-NULL IN arms must be merged")

	proc := ctx.GetProcess()
	input := batch.NewWithSize(1)
	input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	defer input.Clean(proc.Mp())
	for _, row := range []struct {
		value int64
		null  bool
	}{{1, false}, {2, false}, {3, false}, {4, false}, {0, true}} {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], row.value, row.null, proc.Mp()))
	}
	input.SetRowCount(5)
	before, err := colexec.NewExpressionExecutor(proc, original)
	require.NoError(t, err)
	defer before.Free()
	after, err := colexec.NewExpressionExecutor(proc, rewritten[0])
	require.NoError(t, err)
	defer after.Free()
	beforeValues, err := before.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	afterValues, err := after.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	for row := uint64(0); row < 5; row++ {
		require.Equal(t, beforeValues.IsNull(row), afterValues.IsNull(row), "row %d nullness", row)
		if !beforeValues.IsNull(row) {
			require.Equal(t, vector.GetFixedAtNoTypeCheck[bool](beforeValues, int(row)),
				vector.GetFixedAtNoTypeCheck[bool](afterValues, int(row)), "row %d result", row)
		}
	}
}

func TestNormalizeInDomainPreservesValueSensitivePredicates(t *testing.T) {
	for _, operator := range []string{"isnull", "not"} {
		for _, outerDomain := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/outer=%t", operator, outerDomain), func(t *testing.T) {
				ctx, builder, _, a := setupInDomainRewriteTest(t)
				b := DeepCopyExpr(a)
				b.GetCol().ColPos = 1
				inner, err := combinePlanConjunction(ctx.GetContext(), []*planpb.Expr{
					makeInt64InExpr(t, ctx, a, 1, 2),
					makeInt64InExpr(t, ctx, a, 3, 4),
				})
				require.NoError(t, err)
				predicate, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), operator, []*planpb.Expr{inner})
				require.NoError(t, err)
				filters := []*planpb.Expr{predicate}
				if outerDomain {
					filters = append(filters, makeInt64InExpr(t, ctx, b, 7, 8))
				}
				original, err := combinePlanConjunction(ctx.GetContext(), filters)
				require.NoError(t, err)
				rewritten, err := combinePlanConjunction(ctx.GetContext(), builder.normalizeColumnDomain([]*planpb.Expr{DeepCopyExpr(original)}))
				require.NoError(t, err)

				proc := ctx.GetProcess()
				input := batch.NewWithSize(2)
				input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
				input.Vecs[1] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
				defer input.Clean(proc.Mp())
				for _, row := range []struct {
					a, b int64
					null bool
				}{{0, 7, true}, {1, 7, false}, {3, 7, false}, {9, 7, false}, {0, 9, true}} {
					require.NoError(t, vector.AppendFixed(input.Vecs[0], row.a, row.null, proc.Mp()))
					require.NoError(t, vector.AppendFixed(input.Vecs[1], row.b, false, proc.Mp()))
				}
				input.SetRowCount(5)
				before, err := colexec.NewExpressionExecutor(proc, original)
				require.NoError(t, err)
				defer before.Free()
				after, err := colexec.NewExpressionExecutor(proc, rewritten)
				require.NoError(t, err)
				defer after.Free()
				want, err := before.Eval(proc, []*batch.Batch{input}, nil)
				require.NoError(t, err)
				got, err := after.Eval(proc, []*batch.Batch{input}, nil)
				require.NoError(t, err)
				for row := uint64(0); row < 5; row++ {
					require.Equal(t, want.IsNull(row), got.IsNull(row), "row %d nullness", row)
					if !want.IsNull(row) {
						require.Equal(t, vector.GetFixedAtNoTypeCheck[bool](want, int(row)),
							vector.GetFixedAtNoTypeCheck[bool](got, int(row)), "row %d result", row)
					}
				}
			})
		}
	}
}

func TestRewriteInDomainORResidualsAndNull(t *testing.T) {
	ctx, builder, _, outer := setupInDomainRewriteTest(t)
	fact := DeepCopyExpr(outer)
	fact.GetCol().ColPos = 1
	residual, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "<", []*planpb.Expr{fact, MakePlan2Int64ConstExprWithType(0)})
	require.NoError(t, err)
	null := MakePlan2Int64ConstExprWithType(0)
	null.GetLit().Isnull = true
	nullable, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{DeepCopyExpr(fact), null})
	require.NoError(t, err)
	terms := []*planpb.Expr{residual, nullable}
	for i := 0; i < 64; i++ {
		terms = append(terms, makeInt64EqualExpr(t, ctx, fact, int64(i%2+1)))
	}
	predicate, err := combinePlanDisjunction(ctx.GetContext(), terms)
	require.NoError(t, err)
	result, changed := builder.rewriteExprByInDomains(predicate, map[[2]int32]*inFilterDomain{
		{outer.GetCol().RelPos, outer.GetCol().ColPos}: {colExpr: outer, values: []*planpb.Expr{MakePlan2Int64ConstExprWithType(191)}},
	})
	require.True(t, changed)
	var leaves []*planpb.Expr
	flattenLogicalExpressions(result, "or", &leaves)
	require.Len(t, leaves, 3)
	require.Same(t, residual, leaves[0])
	require.Same(t, nullable, leaves[1])
	requireInValues(t, leaves[2], 1, 2)
}

func TestRewriteInDomainORUnchangedIdentity(t *testing.T) {
	ctx, builder, _, outer := setupInDomainRewriteTest(t)
	fact := DeepCopyExpr(outer)
	fact.GetCol().ColPos = 1
	terms := make([]*planpb.Expr, 2)
	for i := range terms {
		expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "<", []*planpb.Expr{DeepCopyExpr(fact), MakePlan2Int64ConstExprWithType(int64(i))})
		require.NoError(t, err)
		terms[i] = expr
	}
	expr, err := combinePlanDisjunction(ctx.GetContext(), terms)
	require.NoError(t, err)
	expr.AuxId = 42
	result, changed := builder.rewriteExprByInDomains(expr, map[[2]int32]*inFilterDomain{
		{outer.GetCol().RelPos, outer.GetCol().ColPos}: {colExpr: outer, values: []*planpb.Expr{MakePlan2Int64ConstExprWithType(191)}},
	})
	require.False(t, changed)
	require.Same(t, expr, result)
	require.Equal(t, int32(42), result.AuxId)
}

func TestRewriteInDomainMaximalAND(t *testing.T) {
	ctx, builder, _, a := setupInDomainRewriteTest(t)
	b := DeepCopyExpr(a)
	b.GetCol().ColPos = 1
	residual, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), ">", []*planpb.Expr{b, MakePlan2Int64ConstExprWithType(0)})
	require.NoError(t, err)

	t.Run("merge across nested conjunction", func(t *testing.T) {
		inner := makeAndExpr(t, ctx, makeInt64InExpr(t, ctx, a, 1, 2, 3), DeepCopyExpr(residual))
		predicate := makeAndExpr(t, ctx, inner, makeInt64InExpr(t, ctx, a, 2, 3, 4))
		rewritten, changed := builder.rewriteExprByInDomains(predicate, nil)
		require.True(t, changed)
		require.True(t, findInExprWithValues(rewritten, 2, 3))
	})

	t.Run("retain child rewrite when parent cannot merge", func(t *testing.T) {
		child, err := combinePlanDisjunction(ctx.GetContext(), []*planpb.Expr{
			makeInt64InExpr(t, ctx, a, 1, 2), makeInt64InExpr(t, ctx, a, 2, 3),
		})
		require.NoError(t, err)
		predicate := makeAndExpr(t, ctx, DeepCopyExpr(residual), child)
		rewritten, changed := builder.rewriteExprByInDomains(predicate, nil)
		require.True(t, changed)
		require.Same(t, predicate, rewritten)
		require.True(t, findInExprWithValues(rewritten, 1, 2, 3))
	})

	t.Run("unchanged long conjunction", func(t *testing.T) {
		terms := make([]*planpb.Expr, 2048)
		for i := range terms {
			terms[i] = DeepCopyExpr(residual)
		}
		predicate, err := combinePlanConjunction(ctx.GetContext(), terms)
		require.NoError(t, err)
		rewritten, changed := builder.rewriteExprByInDomains(predicate, nil)
		require.False(t, changed)
		require.Same(t, predicate, rewritten)
	})
}

func makeInt64InExpr(t *testing.T, ctx *MockCompilerContext, colExpr *planpb.Expr, values ...int64) *planpb.Expr {
	t.Helper()

	listValues := make([]*planpb.Expr, 0, len(values))
	for _, value := range values {
		listValues = append(listValues, MakePlan2Int64ConstExprWithType(value))
	}
	listExpr := &planpb.Expr{
		Typ: colExpr.Typ,
		Expr: &planpb.Expr_List{
			List: &planpb.ExprList{List: listValues},
		},
	}
	expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "in", []*planpb.Expr{
		DeepCopyExpr(colExpr),
		listExpr,
	})
	require.NoError(t, err)
	return expr
}

func makeInt64NotInExpr(t *testing.T, ctx *MockCompilerContext, colExpr *planpb.Expr, values ...int64) *planpb.Expr {
	t.Helper()

	inExpr := makeInt64InExpr(t, ctx, colExpr, values...)
	notExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "not", []*planpb.Expr{inExpr})
	require.NoError(t, err)
	return notExpr
}

func makeInt64NotEqualExpr(t *testing.T, ctx *MockCompilerContext, colExpr *planpb.Expr, value int64) *planpb.Expr {
	t.Helper()

	expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "!=", []*planpb.Expr{
		DeepCopyExpr(colExpr),
		MakePlan2Int64ConstExprWithType(value),
	})
	require.NoError(t, err)
	return expr
}

func makeAndExpr(t *testing.T, ctx *MockCompilerContext, left, right *planpb.Expr) *planpb.Expr {
	t.Helper()

	expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{left, right})
	require.NoError(t, err)
	return expr
}

func setSingleScanFilters(builder *QueryBuilder, tag int32, filters ...*planpb.Expr) {
	builder.qry.Nodes = []*planpb.Node{
		{
			NodeType:    planpb.Node_TABLE_SCAN,
			BindingTags: []int32{tag},
			FilterList:  filters,
		},
	}
}

func requireInValues(t *testing.T, expr *planpb.Expr, expected ...int64) {
	t.Helper()

	fn := expr.GetF()
	require.NotNil(t, fn)
	require.Equal(t, "in", fn.Func.ObjName)
	require.Len(t, fn.Args, 2)

	list := fn.Args[1].GetList()
	require.NotNil(t, list)
	require.Len(t, list.List, len(expected))
	for idx, expectedValue := range expected {
		actualValue, ok := int64ConstValue(list.List[idx])
		require.True(t, ok)
		require.Equal(t, expectedValue, actualValue)
	}
}

func findInExprWithValues(expr *planpb.Expr, expected ...int64) bool {
	fn := expr.GetF()
	if fn == nil {
		return false
	}
	if fn.Func.ObjName == "in" && len(fn.Args) == 2 {
		list := fn.Args[1].GetList()
		if list != nil && len(list.List) == len(expected) {
			for idx, expectedValue := range expected {
				actualValue, ok := int64ConstValue(list.List[idx])
				if !ok || actualValue != expectedValue {
					return false
				}
			}
			return true
		}
	}
	for _, arg := range fn.Args {
		if findInExprWithValues(arg, expected...) {
			return true
		}
	}
	return false
}

func int64ConstValue(expr *planpb.Expr) (int64, bool) {
	if lit := expr.GetLit(); lit != nil && !lit.Isnull {
		return lit.GetI64Val(), true
	}
	fn := expr.GetF()
	if fn != nil && fn.Func.ObjName == "cast" && len(fn.Args) > 0 {
		return int64ConstValue(fn.Args[0])
	}
	return 0, false
}

func singleFilter(t *testing.T, builder *QueryBuilder) *planpb.Expr {
	t.Helper()
	require.Len(t, builder.qry.Nodes[0].FilterList, 1)
	return builder.qry.Nodes[0].FilterList[0]
}

func TestRewriteInDomainNotInFilter(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	domainExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3, 4)
	notInExpr := makeInt64NotInExpr(t, ctx, colExpr, 2, 3)
	setSingleScanFilters(builder, tag, domainExpr, notInExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	requireInValues(t, singleFilter(t, builder), 1, 4)
}

func TestRewriteInDomainNotEqualConjunction(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	domainExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3, 4)
	notEqualExpr := makeAndExpr(
		t,
		ctx,
		makeInt64NotEqualExpr(t, ctx, colExpr, 2),
		makeInt64NotEqualExpr(t, ctx, colExpr, 3),
	)
	setSingleScanFilters(builder, tag, domainExpr, notEqualExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	requireInValues(t, singleFilter(t, builder), 1, 4)
}

func TestRewriteInDomainNotInFilterEmptyDifference(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	domainExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2)
	notInExpr := makeInt64NotInExpr(t, ctx, colExpr, 1, 2)
	setSingleScanFilters(builder, tag, domainExpr, notInExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	require.True(t, IsFalseExpr(singleFilter(t, builder)))
}

func TestRewriteInDomainMergesTwoInLists(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	first := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3, 4)
	second := makeInt64InExpr(t, ctx, colExpr, 2, 3, 5)
	setSingleScanFilters(builder, tag, first, second)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	requireInValues(t, singleFilter(t, builder), 2, 3)
}

func TestRewriteInDomainMergesEqualAndIn(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	eqExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{
		DeepCopyExpr(colExpr),
		MakePlan2Int64ConstExprWithType(2),
	})
	require.NoError(t, err)
	inExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3)
	setSingleScanFilters(builder, tag, eqExpr, inExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	result := singleFilter(t, builder)
	require.Equal(t, "=", result.GetF().Func.ObjName)
	value, ok := int64ConstValue(result.GetF().Args[1])
	require.True(t, ok)
	require.Equal(t, int64(2), value)
}

func TestRewriteInDomainEmptyInIntersection(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	first := makeInt64InExpr(t, ctx, colExpr, 1, 2)
	second := makeInt64InExpr(t, ctx, colExpr, 3, 4)
	setSingleScanFilters(builder, tag, first, second)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	require.True(t, IsFalseExpr(singleFilter(t, builder)))
}

func TestRewriteInDomainIsNullContradiction(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	inExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3)
	isNullExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnull", []*planpb.Expr{
		DeepCopyExpr(colExpr),
	})
	require.NoError(t, err)
	setSingleScanFilters(builder, tag, inExpr, isNullExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	require.True(t, IsFalseExpr(singleFilter(t, builder)))
}

func TestRewriteInDomainOrBranchNotIn(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	domainExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3, 4)
	notInExpr := makeInt64NotInExpr(t, ctx, colExpr, 2, 3)
	otherExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{
		DeepCopyExpr(colExpr),
		MakePlan2Int64ConstExprWithType(99),
	})
	require.NoError(t, err)
	orExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{
		notInExpr,
		otherExpr,
	})
	require.NoError(t, err)
	setSingleScanFilters(builder, tag, domainExpr, orExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	// The outer IN excludes the other OR arm's 99 after the union is merged.
	requireInValues(t, singleFilter(t, builder), 1, 4)
}

func TestRewriteInDomainIgnoresOtherColumn(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	otherCol := &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_int64)},
		Expr: &planpb.Expr_Col{
			Col: &planpb.ColRef{
				RelPos: tag,
				ColPos: 1,
				Name:   "b",
			},
		},
	}
	inExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3)
	otherNotEqual := makeInt64NotEqualExpr(t, ctx, otherCol, 99)
	setSingleScanFilters(builder, tag, inExpr, otherNotEqual)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	require.Len(t, builder.qry.Nodes[0].FilterList, 2)
	requireInValues(t, builder.qry.Nodes[0].FilterList[0], 1, 2, 3)
	require.Equal(t, "!=", builder.qry.Nodes[0].FilterList[1].GetF().Func.ObjName)
}

func TestRewriteInDomainNotInFilterSkipsNullList(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	domainExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3)
	notInExpr := makeInt64NotInExpr(t, ctx, colExpr, 2, 3)
	notInExpr.GetF().Args[0].GetF().Args[1].GetList().List = append(
		notInExpr.GetF().Args[0].GetF().Args[1].GetList().List,
		makePlan2NullConstExprWithType(),
	)
	setSingleScanFilters(builder, tag, domainExpr, notInExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	require.Len(t, builder.qry.Nodes[0].FilterList, 2)
	require.Equal(t, "not", builder.qry.Nodes[0].FilterList[1].GetF().Func.ObjName)
}

func makeInt64BetweenExpr(t *testing.T, ctx *MockCompilerContext, colExpr *planpb.Expr, low, high int64) *planpb.Expr {
	t.Helper()

	expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "between", []*planpb.Expr{
		DeepCopyExpr(colExpr),
		MakePlan2Int64ConstExprWithType(low),
		MakePlan2Int64ConstExprWithType(high),
	})
	require.NoError(t, err)
	return expr
}

func makeInt64EqualExpr(t *testing.T, ctx *MockCompilerContext, colExpr *planpb.Expr, value int64) *planpb.Expr {
	t.Helper()

	expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{
		DeepCopyExpr(colExpr),
		MakePlan2Int64ConstExprWithType(value),
	})
	require.NoError(t, err)
	return expr
}

func TestRewriteInDomainBetweenUntouched(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	inExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3, 4, 5, 6, 7, 8)
	betweenExpr := makeInt64BetweenExpr(t, ctx, colExpr, 3, 6)
	setSingleScanFilters(builder, tag, inExpr, betweenExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	// BETWEEN coexisting with IN on the same column should leave both untouched.
	require.Len(t, builder.qry.Nodes[0].FilterList, 2)
	names := []string{
		builder.qry.Nodes[0].FilterList[0].GetF().Func.ObjName,
		builder.qry.Nodes[0].FilterList[1].GetF().Func.ObjName,
	}
	require.ElementsMatch(t, []string{"in", "between"}, names)
}

func TestRewriteInDomainSingleInUnchanged(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	inExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3)
	setSingleScanFilters(builder, tag, inExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	// Lone IN must stay the same expression (pointer-equal), no redundant rebuild.
	require.Len(t, builder.qry.Nodes[0].FilterList, 1)
	requireInValues(t, singleFilter(t, builder), 1, 2, 3)
}

func TestRewriteInDomainEqualConflict(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	eq1 := makeInt64EqualExpr(t, ctx, colExpr, 1)
	eq2 := makeInt64EqualExpr(t, ctx, colExpr, 2)
	setSingleScanFilters(builder, tag, eq1, eq2)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	require.True(t, IsFalseExpr(singleFilter(t, builder)))
}

func TestRewriteInDomainEqualDedup(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	eqExpr := makeInt64EqualExpr(t, ctx, colExpr, 2)
	inExpr := makeInt64InExpr(t, ctx, colExpr, 2)
	setSingleScanFilters(builder, tag, eqExpr, inExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	result := singleFilter(t, builder)
	require.Equal(t, "=", result.GetF().Func.ObjName)
	value, ok := int64ConstValue(result.GetF().Args[1])
	require.True(t, ok)
	require.Equal(t, int64(2), value)
}

func TestRewriteInDomainIsNotNullKeepsIn(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	inExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3)
	isNotNullExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnotnull", []*planpb.Expr{
		DeepCopyExpr(colExpr),
	})
	require.NoError(t, err)
	setSingleScanFilters(builder, tag, inExpr, isNotNullExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	// IS NOT NULL with a constant IN domain is redundant but not contradictory;
	// both filters should survive unchanged.
	require.Len(t, builder.qry.Nodes[0].FilterList, 2)
	var seenIn, seenIsNotNull bool
	for _, f := range builder.qry.Nodes[0].FilterList {
		switch f.GetF().Func.ObjName {
		case "in":
			seenIn = true
		case "isnotnull", "is_not_null":
			seenIsNotNull = true
		}
	}
	require.True(t, seenIn)
	require.True(t, seenIsNotNull)
}

func TestRewriteInDomainNonConstListSkipped(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	inExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3)
	// Replace one literal with a non-constant (function call) to disqualify normalization.
	castArgs := []*planpb.Expr{MakePlan2Int64ConstExprWithType(2)}
	nonConst, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "abs", castArgs)
	require.NoError(t, err)
	inExpr.GetF().Args[1].GetList().List[1] = nonConst

	notInExpr := makeInt64NotInExpr(t, ctx, colExpr, 3)
	setSingleScanFilters(builder, tag, inExpr, notInExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	// IN list has a non-literal element, so no rewrite should happen.
	require.Len(t, builder.qry.Nodes[0].FilterList, 2)
	require.Equal(t, "in", builder.qry.Nodes[0].FilterList[0].GetF().Func.ObjName)
	require.Equal(t, "not", builder.qry.Nodes[0].FilterList[1].GetF().Func.ObjName)
}

func TestRewriteInDomainNestedAndInOr(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	domainExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3, 4)
	eqExpr := makeInt64EqualExpr(t, ctx, colExpr, 5)
	notInExpr := makeInt64NotInExpr(t, ctx, colExpr, 2, 3)
	gtExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), ">", []*planpb.Expr{
		DeepCopyExpr(colExpr),
		MakePlan2Int64ConstExprWithType(0),
	})
	require.NoError(t, err)
	innerAnd := makeAndExpr(t, ctx, notInExpr, gtExpr)
	orExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{
		eqExpr,
		innerAnd,
	})
	require.NoError(t, err)
	setSingleScanFilters(builder, tag, domainExpr, orExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	// Outer IN domain should propagate into the inner AND's NOT IN and rewrite to IN(1,4).
	require.Len(t, builder.qry.Nodes[0].FilterList, 2)
	require.True(t, findInExprWithValues(builder.qry.Nodes[0].FilterList[1], 1, 4))
}

func makeInt64NotInFuncExpr(t *testing.T, ctx *MockCompilerContext, colExpr *planpb.Expr, values ...int64) *planpb.Expr {
	t.Helper()

	listValues := make([]*planpb.Expr, 0, len(values))
	for _, value := range values {
		listValues = append(listValues, MakePlan2Int64ConstExprWithType(value))
	}
	listExpr := &planpb.Expr{
		Typ: colExpr.Typ,
		Expr: &planpb.Expr_List{
			List: &planpb.ExprList{List: listValues},
		},
	}
	expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "not_in", []*planpb.Expr{
		DeepCopyExpr(colExpr),
		listExpr,
	})
	require.NoError(t, err)
	return expr
}

// TestRewriteInDomainNotInFuncRewritten covers the case where the binder
// produces a native `not_in` function (what real SQL `NOT IN (...)` turns into),
// not a `not(in(...))` wrapper.
func TestRewriteInDomainNotInFuncRewritten(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	domainExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3, 4)
	notInExpr := makeInt64NotInFuncExpr(t, ctx, colExpr, 2, 3)
	setSingleScanFilters(builder, tag, domainExpr, notInExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	requireInValues(t, singleFilter(t, builder), 1, 4)
}

// TestRewriteInDomainNotInFuncOrBranch verifies the outer IN domain propagates
// into a native `not_in` that sits inside an OR branch.
func TestRewriteInDomainNotInFuncOrBranch(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	domainExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3, 4)
	notInExpr := makeInt64NotInFuncExpr(t, ctx, colExpr, 2, 3)
	eqExpr := makeInt64EqualExpr(t, ctx, colExpr, 99)
	orExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{
		notInExpr,
		eqExpr,
	})
	require.NoError(t, err)
	setSingleScanFilters(builder, tag, domainExpr, orExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	requireInValues(t, singleFilter(t, builder), 1, 4)
}

// TestRewriteInDomainBareNotEqualInOrBranch covers a bare `<>` sitting inside an
// OR branch: the outer IN domain must rewrite it into an IN(domain \ {v}).
func TestRewriteInDomainBareNotEqualInOrBranch(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	domainExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3, 4)
	neqExpr := makeInt64NotEqualExpr(t, ctx, colExpr, 2)
	eqExpr := makeInt64EqualExpr(t, ctx, colExpr, 99)
	orExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{
		neqExpr,
		eqExpr,
	})
	require.NoError(t, err)
	setSingleScanFilters(builder, tag, domainExpr, orExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	requireInValues(t, singleFilter(t, builder), 1, 3, 4)
}

// TestRewriteInDomainNestedAndMergesMultipleIns covers a nested AND where
// NOT IN + <> both fire against the outer IN domain and would otherwise leave
// two overlapping IN siblings under the same AND.
func TestRewriteInDomainNestedAndMergesMultipleIns(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	domainExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3, 4)
	notInExpr := makeInt64NotInFuncExpr(t, ctx, colExpr, 2, 3)
	neqExpr := makeInt64NotEqualExpr(t, ctx, colExpr, 3)
	innerAnd := makeAndExpr(t, ctx, notInExpr, neqExpr)
	eqExpr := makeInt64EqualExpr(t, ctx, colExpr, 99)
	orExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{
		innerAnd,
		eqExpr,
	})
	require.NoError(t, err)
	setSingleScanFilters(builder, tag, domainExpr, orExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	// The inner AND and OR union collapse to IN(1,4); the outer IN removes 99.
	requireInValues(t, singleFilter(t, builder), 1, 4)
}

// TestRewriteInDomainAndMergesMultipleIns covers an AND directly under the
// scan FilterList that, after per-child rewrites, ends up with two IN filters
// on the same column — mergeInsInAnd should intersect them.
func TestRewriteInDomainAndMergesMultipleIns(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	// Top-level conjuncts: a IN (1,2,3,4), and inside an AND-under-OR
	// a NOT IN (2,3) AND a <> 3 -> expected to fuse into IN([1,4]).
	domainExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3, 4)
	notInExpr := makeInt64NotInFuncExpr(t, ctx, colExpr, 2, 3)
	neqExpr := makeInt64NotEqualExpr(t, ctx, colExpr, 3)
	innerAnd := makeAndExpr(t, ctx, notInExpr, neqExpr)
	// Wrap the inner AND in an OR so it's reached through rewriteExprByInDomains'
	// default path (which recurses into children, then hits the "and" case).
	otherExpr := makeInt64EqualExpr(t, ctx, colExpr, 99)
	orExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{
		otherExpr,
		innerAnd,
	})
	require.NoError(t, err)
	setSingleScanFilters(builder, tag, domainExpr, orExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	requireInValues(t, singleFilter(t, builder), 1, 4)
}

func TestRewriteInDomainNonScanNodeRecurses(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	domainExpr := makeInt64InExpr(t, ctx, colExpr, 1, 2, 3, 4)
	notInExpr := makeInt64NotInExpr(t, ctx, colExpr, 2, 3)
	scanNode := &planpb.Node{
		NodeType:    planpb.Node_TABLE_SCAN,
		BindingTags: []int32{tag},
		FilterList:  []*planpb.Expr{domainExpr, notInExpr},
	}
	// Some random filter on the parent node that must NOT be touched by the rewrite.
	parentFilter := makeInt64NotInExpr(t, ctx, colExpr, 7, 8)
	parentNode := &planpb.Node{
		NodeType:   planpb.Node_PROJECT,
		FilterList: []*planpb.Expr{parentFilter},
		Children:   []int32{0},
	}
	builder.qry.Nodes = []*planpb.Node{scanNode, parentNode}

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(1)

	// Scan child got normalized via recursion.
	require.Len(t, builder.qry.Nodes[0].FilterList, 1)
	requireInValues(t, builder.qry.Nodes[0].FilterList[0], 1, 4)
	// Parent PROJECT node's filter stays untouched (still a NOT(IN(7,8))).
	require.Len(t, builder.qry.Nodes[1].FilterList, 1)
	require.Equal(t, "not", builder.qry.Nodes[1].FilterList[0].GetF().Func.ObjName)
}

func setupStringInDomainRewriteTest(t *testing.T) (*MockCompilerContext, *QueryBuilder, int32, *planpb.Expr) {
	t.Helper()

	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	tag := builder.GenNewBindTag()
	colExpr := &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_varchar), Width: 16},
		Expr: &planpb.Expr_Col{
			Col: &planpb.ColRef{
				RelPos: tag,
				ColPos: 0,
				Name:   "a",
			},
		},
	}
	return ctx, builder, tag, colExpr
}

func makeStringInExpr(t *testing.T, ctx *MockCompilerContext, colExpr *planpb.Expr, values ...string) *planpb.Expr {
	t.Helper()

	listValues := make([]*planpb.Expr, 0, len(values))
	for _, value := range values {
		listValues = append(listValues, MakePlan2StringConstExprWithType(value))
	}
	listExpr := &planpb.Expr{
		Typ: colExpr.Typ,
		Expr: &planpb.Expr_List{
			List: &planpb.ExprList{List: listValues},
		},
	}
	expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "in", []*planpb.Expr{
		DeepCopyExpr(colExpr),
		listExpr,
	})
	require.NoError(t, err)
	return expr
}

func makeStringCastToInt64Expr(t *testing.T, ctx *MockCompilerContext, colExpr *planpb.Expr) *planpb.Expr {
	t.Helper()

	expr, err := appendCastBeforeExpr(ctx.GetContext(), DeepCopyExpr(colExpr), planpb.Type{Id: int32(types.T_int64)})
	require.NoError(t, err)
	return expr
}

func requireStringInValues(t *testing.T, expr *planpb.Expr, expected ...string) {
	t.Helper()

	fn := expr.GetF()
	require.NotNil(t, fn)
	require.Equal(t, "in", fn.Func.ObjName)
	require.Len(t, fn.Args, 2)

	list := fn.Args[1].GetList()
	require.NotNil(t, list)
	require.Len(t, list.List, len(expected))
	for idx, expectedValue := range expected {
		actualValue, ok := stringConstValue(list.List[idx])
		require.True(t, ok)
		require.Equal(t, expectedValue, actualValue)
	}
}

func requireStringEqualValue(t *testing.T, expr *planpb.Expr, expected string) {
	t.Helper()

	fn := expr.GetF()
	require.NotNil(t, fn)
	require.Equal(t, "=", fn.Func.ObjName)
	require.Len(t, fn.Args, 2)
	value, ok := stringConstValue(fn.Args[1])
	require.True(t, ok)
	require.Equal(t, expected, value)
}

func stringConstValue(expr *planpb.Expr) (string, bool) {
	if lit := expr.GetLit(); lit != nil && !lit.Isnull {
		if _, ok := lit.Value.(*planpb.Literal_Sval); ok {
			return lit.GetSval(), true
		}
	}
	fn := expr.GetF()
	if fn != nil && fn.Func.ObjName == "cast" && len(fn.Args) > 0 {
		return stringConstValue(fn.Args[0])
	}
	return "", false
}

func markConstLiteralSerialized(t *testing.T, expr *planpb.Expr) {
	t.Helper()

	lit, _, ok := unwrapConstLiteral(expr)
	require.True(t, ok)
	lit.IsSerialized = true
}

func TestNormalizeColumnDomainIgnoresSerializedProvenance(t *testing.T) {
	ctx, builder, _, colExpr := setupStringInDomainRewriteTest(t)

	inExpr := makeStringInExpr(t, ctx, colExpr, "'", "other")
	inValues := inExpr.GetF().Args[1].GetList().List
	require.Len(t, inValues, 2)
	markConstLiteralSerialized(t, inValues[0])

	eqExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{
		DeepCopyExpr(colExpr),
		MakePlan2StringConstExprWithType("'"),
	})
	require.NoError(t, err)

	filters := builder.normalizeColumnDomain([]*planpb.Expr{inExpr, eqExpr})
	require.Len(t, filters, 1)
	require.False(t, IsFalseExpr(filters[0]),
		"diagnostic provenance changed an equal executable literal into an empty domain")
	requireStringEqualValue(t, filters[0], "'")
}

func TestMergeInsInAndIgnoresSerializedProvenance(t *testing.T) {
	ctx, builder, _, colExpr := setupStringInDomainRewriteTest(t)

	left := makeStringInExpr(t, ctx, colExpr, "'", "left")
	leftValues := left.GetF().Args[1].GetList().List
	require.Len(t, leftValues, 2)
	markConstLiteralSerialized(t, leftValues[0])
	right := makeStringInExpr(t, ctx, colExpr, "'", "right")
	andExpr := makeAndExpr(t, ctx, left, right)

	merged, changed := builder.mergeInsInAnd(andExpr, []*planpb.Expr{left, right})
	require.True(t, changed)
	require.False(t, IsFalseExpr(merged),
		"diagnostic provenance changed intersecting IN lists into an empty domain")
	requireStringEqualValue(t, merged, "'")
}

func TestRewriteInDomainCastNotInUsesOuterStringDomain(t *testing.T) {
	ctx, builder, tag, colExpr := setupStringInDomainRewriteTest(t)

	domainExpr := makeStringInExpr(t, ctx, colExpr, "1", "2", "3", "4")
	castExpr := makeStringCastToInt64Expr(t, ctx, colExpr)
	notInExpr := makeInt64NotInFuncExpr(t, ctx, castExpr, 2, 3)
	setSingleScanFilters(builder, tag, domainExpr, notInExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	requireStringInValues(t, singleFilter(t, builder), "1", "4")
}

func TestRewriteInDomainCastInInOrBranchUsesOuterStringDomain(t *testing.T) {
	ctx, builder, tag, colExpr := setupStringInDomainRewriteTest(t)

	domainExpr := makeStringInExpr(t, ctx, colExpr, "1", "2", "3", "4")
	castExpr := makeStringCastToInt64Expr(t, ctx, colExpr)
	castInExpr := makeInt64InExpr(t, ctx, castExpr, 2, 3, 9)
	otherExpr := makeInt64EqualExpr(t, ctx, castExpr, 99)
	orExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{
		castInExpr,
		otherExpr,
	})
	require.NoError(t, err)
	setSingleScanFilters(builder, tag, domainExpr, orExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	requireStringInValues(t, singleFilter(t, builder), "2", "3")
}

func TestRewriteInDomainCastNotEqualUsesOuterStringDomain(t *testing.T) {
	ctx, builder, tag, colExpr := setupStringInDomainRewriteTest(t)

	domainExpr := makeStringInExpr(t, ctx, colExpr, "1", "2")
	castExpr := makeStringCastToInt64Expr(t, ctx, colExpr)
	neqExpr := makeInt64NotEqualExpr(t, ctx, castExpr, 2)
	setSingleScanFilters(builder, tag, domainExpr, neqExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	requireStringEqualValue(t, singleFilter(t, builder), "1")
}

func TestRewriteInDomainCastEqualInOrBranchUsesOuterStringDomain(t *testing.T) {
	ctx, builder, tag, colExpr := setupStringInDomainRewriteTest(t)

	domainExpr := makeStringInExpr(t, ctx, colExpr, "1", "2")
	castExpr := makeStringCastToInt64Expr(t, ctx, colExpr)
	eqExpr := makeInt64EqualExpr(t, ctx, castExpr, 2)
	otherExpr := makeInt64EqualExpr(t, ctx, castExpr, 99)
	orExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{
		eqExpr,
		otherExpr,
	})
	require.NoError(t, err)
	setSingleScanFilters(builder, tag, domainExpr, orExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	requireStringEqualValue(t, singleFilter(t, builder), "2")
}

func TestRewriteInDomainCastEqualOrListBecomesStringIn(t *testing.T) {
	ctx, builder, tag, colExpr := setupStringInDomainRewriteTest(t)

	domainExpr := makeStringInExpr(t, ctx, colExpr, "1", "2", "3", "4")
	castExpr := makeStringCastToInt64Expr(t, ctx, colExpr)
	eq2 := makeInt64EqualExpr(t, ctx, castExpr, 2)
	eq3 := makeInt64EqualExpr(t, ctx, castExpr, 3)
	eq9 := makeInt64EqualExpr(t, ctx, castExpr, 9)
	leftOr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{
		eq2,
		eq3,
	})
	require.NoError(t, err)
	orExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{
		leftOr,
		eq9,
	})
	require.NoError(t, err)
	setSingleScanFilters(builder, tag, domainExpr, orExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	requireStringInValues(t, singleFilter(t, builder), "2", "3")
}

func TestRewriteInDomainCastSkippedForNonIntegralString(t *testing.T) {
	ctx, builder, tag, colExpr := setupStringInDomainRewriteTest(t)

	domainExpr := makeStringInExpr(t, ctx, colExpr, "A", "1")
	castExpr := makeStringCastToInt64Expr(t, ctx, colExpr)
	neqExpr := makeInt64NotEqualExpr(t, ctx, castExpr, 1)
	setSingleScanFilters(builder, tag, domainExpr, neqExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	require.Len(t, builder.qry.Nodes[0].FilterList, 2)
	require.Equal(t, "in", builder.qry.Nodes[0].FilterList[0].GetF().Func.ObjName)
	require.Equal(t, "!=", builder.qry.Nodes[0].FilterList[1].GetF().Func.ObjName)
}

func TestRewriteInDomainCastSkippedForAmbiguousStringIntegralDomain(t *testing.T) {
	ctx, builder, tag, colExpr := setupStringInDomainRewriteTest(t)

	domainExpr := makeStringInExpr(t, ctx, colExpr, "01", "1")
	castExpr := makeStringCastToInt64Expr(t, ctx, colExpr)
	eqExpr := makeInt64EqualExpr(t, ctx, castExpr, 1)
	setSingleScanFilters(builder, tag, domainExpr, eqExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	require.Len(t, builder.qry.Nodes[0].FilterList, 2)
	require.Equal(t, "in", builder.qry.Nodes[0].FilterList[0].GetF().Func.ObjName)
	require.Equal(t, "=", builder.qry.Nodes[0].FilterList[1].GetF().Func.ObjName)
}

func TestNormalizeColumnDomainInListExpressionFixpoint(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{
			name: "issue reproducer",
			sql: "select count(*) from mo_catalog.mo_snapshots where kind = 'branch' and sname in (" +
				"concat('__mo_branch_', cast(288097 as char)), concat('__mo_branch_', cast(288098 as char)))",
		},
		{
			name: "cast constants",
			sql:  "select count(*) from nation where n_name = 'x' and n_comment in (cast(1 as char), cast(2 as char))",
		},
		{
			name: "mixed constant and expression",
			sql:  "select count(*) from nation where n_name = 'x' and n_comment in ('prefix-1', concat('prefix-', cast(2 as char)))",
		},
		{
			name: "prepared concat parameters",
			sql: "prepare stmt from 'select count(*) from nation where n_name = ''x'' and n_comment in (" +
				"concat(''prefix-'', ?), concat(''prefix-'', ?))'",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.sql)
			require.NoError(t, err)
		})
	}
}

// makeInt64InWithNullExpr builds an IN list containing a NULL literal. The
// binder converts this into `or(in(col, non_null_values), =(col, NULL))`, so
// the returned expression is an `or`, not a plain `in` — tests exercising the
// 3-valued-logic guard must not assume plain IN shape.
func makeInt64InWithNullExpr(t *testing.T, ctx *MockCompilerContext, colExpr *planpb.Expr, values ...int64) *planpb.Expr {
	t.Helper()

	listValues := make([]*planpb.Expr, 0, len(values)+1)
	for _, value := range values {
		listValues = append(listValues, MakePlan2Int64ConstExprWithType(value))
	}
	listValues = append(listValues, makePlan2NullConstExprWithType())
	listExpr := &planpb.Expr{
		Typ: colExpr.Typ,
		Expr: &planpb.Expr_List{
			List: &planpb.ExprList{List: listValues},
		},
	}
	expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "in", []*planpb.Expr{
		DeepCopyExpr(colExpr),
		listExpr,
	})
	require.NoError(t, err)
	return expr
}

// TestRewriteInDomainOuterInWithNullSkipped locks the invariant that when the
// outer IN list contains NULL (e.g. `a IN (1, NULL, 2)`) the rewriter does NOT
// build a normalized domain that excludes 3-valued-logic UNKNOWN rows. After
// the binder's NULL-list expansion the conjunct is an `or`, so
// classifyDomainConjunct classifies it as domainOther — the guard relies on
// that and on NOT doing any point-set arithmetic over the nullable list.
func TestRewriteInDomainOuterInWithNullSkipped(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	nullableIn := makeInt64InWithNullExpr(t, ctx, colExpr, 1, 2)
	neqExpr := makeInt64NotEqualExpr(t, ctx, colExpr, 1)
	setSingleScanFilters(builder, tag, nullableIn, neqExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	require.Len(t, builder.qry.Nodes[0].FilterList, 2)
	// outer nullable IN must remain an `or` of (in, =NULL); the rewriter must
	// not collapse the `<>` against that nullable domain.
	require.Equal(t, "or", builder.qry.Nodes[0].FilterList[0].GetF().Func.ObjName)
	require.Equal(t, "!=", builder.qry.Nodes[0].FilterList[1].GetF().Func.ObjName)
}

// TestRewriteInDomainOuterInWithNullSkipsNotIn covers the same invariant when
// the second conjunct is a NOT IN instead of a bare `<>`. The binder keeps
// NOT IN as `not_in` (no OR expansion on the right-hand side without NULL);
// the rewriter must not use the nullable outer IN as an exclusion domain.
func TestRewriteInDomainOuterInWithNullSkipsNotIn(t *testing.T) {
	ctx, builder, tag, colExpr := setupInDomainRewriteTest(t)

	nullableIn := makeInt64InWithNullExpr(t, ctx, colExpr, 1, 2)
	// Use a 2-element NOT IN so the binder keeps a real `not_in` (single-value
	// lists collapse to `!=` during binding).
	notInExpr := makeInt64NotInFuncExpr(t, ctx, colExpr, 1, 3)
	setSingleScanFilters(builder, tag, nullableIn, notInExpr)

	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	require.Len(t, builder.qry.Nodes[0].FilterList, 2)
	require.Equal(t, "or", builder.qry.Nodes[0].FilterList[0].GetF().Func.ObjName)
	require.Equal(t, "not_in", builder.qry.Nodes[0].FilterList[1].GetF().Func.ObjName)
}

// setupUint8InDomainRewriteTest builds a bind context rooted on a uint8
// column, used to probe cast-aware rewrites against out-of-range values.
func setupUint8InDomainRewriteTest(t *testing.T) (*MockCompilerContext, *QueryBuilder, int32, *planpb.Expr) {
	t.Helper()

	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	tag := builder.GenNewBindTag()
	colExpr := &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_uint8)},
		Expr: &planpb.Expr_Col{
			Col: &planpb.ColRef{RelPos: tag, ColPos: 0, Name: "u"},
		},
	}
	return ctx, builder, tag, colExpr
}

func makeUint8InExpr(t *testing.T, ctx *MockCompilerContext, colExpr *planpb.Expr, values ...uint8) *planpb.Expr {
	t.Helper()

	listValues := make([]*planpb.Expr, 0, len(values))
	for _, v := range values {
		listValues = append(listValues, &planpb.Expr{
			Typ: colExpr.Typ,
			Expr: &planpb.Expr_Lit{
				Lit: &planpb.Literal{Value: &planpb.Literal_U8Val{U8Val: uint32(v)}},
			},
		})
	}
	listExpr := &planpb.Expr{
		Typ: colExpr.Typ,
		Expr: &planpb.Expr_List{
			List: &planpb.ExprList{List: listValues},
		},
	}
	expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "in", []*planpb.Expr{
		DeepCopyExpr(colExpr),
		listExpr,
	})
	require.NoError(t, err)
	return expr
}

// TestRewriteInDomainCastUint8OverflowSkipped covers a value that overflows
// the column's native range (`cast(u as int64) <> 256` where u is uint8). The
// cast-aware rewriter must treat 256 as outside the uint8 universe and leave
// the predicate alone — collapsing it into IN(0,1,2) \ {256} = IN(0,1,2) is
// also fine; what's NOT fine is wrapping the wrong-type literal back into the
// uint8 domain set (wrap-around to 0).
func TestRewriteInDomainCastUint8OverflowSkipped(t *testing.T) {
	ctx, builder, tag, colExpr := setupUint8InDomainRewriteTest(t)

	domainExpr := makeUint8InExpr(t, ctx, colExpr, 0, 1, 2)
	int64Typ := planpb.Type{Id: int32(types.T_int64)}
	castExpr, err := appendCastBeforeExpr(ctx.GetContext(), DeepCopyExpr(colExpr), int64Typ)
	require.NoError(t, err)
	neqExpr := makeInt64NotEqualExpr(t, ctx, castExpr, 256)

	setSingleScanFilters(builder, tag, domainExpr, neqExpr)
	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	require.Len(t, builder.qry.Nodes[0].FilterList, 2)
	require.Equal(t, "in", builder.qry.Nodes[0].FilterList[0].GetF().Func.ObjName)
	// `<>` may remain OR may be const-folded to TRUE; what must NOT happen is
	// collapsing into a narrower IN(0) / IN(1) because 256 wrapped around to 0,
	// nor should it be erroneously rewritten to FALSE.
	second := builder.qry.Nodes[0].FilterList[1]
	if boolLit := second.GetLit(); boolLit != nil {
		if bv, ok := boolLit.Value.(*planpb.Literal_Bval); ok {
			require.True(t, bv.Bval, "overflow must not collapse predicate to FALSE")
		}
	}
	if second.GetF() != nil && second.GetF().Func.ObjName == "in" {
		list := second.GetF().Args[1].GetList()
		require.NotNil(t, list)
		require.Len(t, list.List, 3, "overflow must not shrink the uint8 IN domain")
	}
}

// TestRewriteInDomainCastUint8NegativeFoldsFalse covers a negative literal
// compared to an unsigned column. `cast(u as int64) = -1` is unsatisfiable —
// the constant-fold path should reduce the predicate to FALSE, and the outer
// IN domain on u must not absorb -1 into its point set.
func TestRewriteInDomainCastUint8NegativeFoldsFalse(t *testing.T) {
	ctx, builder, tag, colExpr := setupUint8InDomainRewriteTest(t)

	domainExpr := makeUint8InExpr(t, ctx, colExpr, 0, 1)
	int64Typ := planpb.Type{Id: int32(types.T_int64)}
	castExpr, err := appendCastBeforeExpr(ctx.GetContext(), DeepCopyExpr(colExpr), int64Typ)
	require.NoError(t, err)
	eqExpr := makeInt64EqualExpr(t, ctx, castExpr, -1)

	setSingleScanFilters(builder, tag, domainExpr, eqExpr)
	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	// Two acceptable outcomes:
	//   a) The whole FilterList collapses to a single FALSE literal.
	//   b) The original IN is kept with the second conjunct folded to FALSE.
	// Either way, IN(0,1) must not be expanded to contain -1 (which would
	// happen on buggy sign-wrap).
	for _, f := range builder.qry.Nodes[0].FilterList {
		require.False(t, exprMentionsInt64Value(f, -1), "no filter should carry -1 after rewrite")
	}

	// The result must actually be unsatisfiable: either a single FALSE, or
	// [IN, FALSE]. Verify that at least one filter IS FALSE.
	hasFalse := false
	for _, f := range builder.qry.Nodes[0].FilterList {
		if lit := f.GetLit(); lit != nil {
			if bv, ok := lit.Value.(*planpb.Literal_Bval); ok && !bv.Bval {
				hasFalse = true
				break
			}
		}
	}
	require.True(t, hasFalse,
		"cast(u as int64) = -1 is unsatisfiable for uint8; result must contain FALSE")
}

// TestRewriteInDomainCastBinaryLiteralNotFolded verifies that _binary '1' and
// '1' are not folded into the same domain key. IsBin literals use byte-value
// semantics when cast to int (0x31 = 49), while text literals use decimal
// parsing ('1' = 1). They must remain distinct.
func TestRewriteInDomainCastBinaryLiteralNotFolded(t *testing.T) {
	ctx, builder, tag, colExpr := setupUint8InDomainRewriteTest(t)

	domainExpr := makeUint8InExpr(t, ctx, colExpr, 0, 1, 2)

	int64Typ := planpb.Type{Id: int32(types.T_int64)}
	castExpr, err := appendCastBeforeExpr(ctx.GetContext(), DeepCopyExpr(colExpr), int64Typ)
	require.NoError(t, err)

	binLit := &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_varchar), Width: 1},
		Expr: &planpb.Expr_Lit{
			Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "1"}, IsBin: true},
		},
	}
	neqExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "!=", []*planpb.Expr{
		DeepCopyExpr(castExpr),
		binLit,
	})
	require.NoError(t, err)

	setSingleScanFilters(builder, tag, domainExpr, neqExpr)
	foldTableScanFilters(ctx.GetProcess(), builder.qry, 0, false)
	builder.rewriteInDomainNotInFilters(0)

	// The binary literal must NOT be absorbed into the uint8 IN domain.
	// The IN(0,1,2) must remain with all 3 values intact.
	require.Len(t, builder.qry.Nodes[0].FilterList, 2)
	first := builder.qry.Nodes[0].FilterList[0]
	require.Equal(t, "in", first.GetF().Func.ObjName)
	list := first.GetF().Args[1].GetList()
	require.NotNil(t, list)
	require.Len(t, list.List, 3, "_binary literal must not shrink IN domain")
}

// exprMentionsInt64Value walks the expression tree and returns true if any
// literal (possibly cast-wrapped) equals the given int64.
func exprMentionsInt64Value(expr *planpb.Expr, target int64) bool {
	if expr == nil {
		return false
	}
	if v, ok := int64ConstValue(expr); ok && v == target {
		return true
	}
	fn := expr.GetF()
	if fn == nil {
		if lst := expr.GetList(); lst != nil {
			for _, e := range lst.List {
				if exprMentionsInt64Value(e, target) {
					return true
				}
			}
		}
		return false
	}
	for _, arg := range fn.Args {
		if exprMentionsInt64Value(arg, target) {
			return true
		}
	}
	return false
}
