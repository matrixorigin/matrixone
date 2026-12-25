// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

func volatilePaginationTestExpr() *plan.Expr {
	name := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_Sval{Sval: "s"},
		}},
	}
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_uint64)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{
				Obj:     function.EncodeOverloadID(function.NEXTVAL, 0),
				ObjName: "nextval",
			},
			Args: []*plan.Expr{name},
		}},
	}
}

func paginationOperatorCounts(scopes []*Scope) map[vm.OpType]int {
	counts := make(map[vm.OpType]int)
	var visit func([]*Scope)
	visit = func(current []*Scope) {
		for _, scope := range current {
			if scope == nil {
				continue
			}
			_ = vm.HandleAllOp(scope.RootOp, func(_ vm.Operator, op vm.Operator) error {
				counts[op.OpType()]++
				return nil
			})
			visit(scope.PreScopes)
		}
	}
	visit(scopes)
	return counts
}

func TestVolatileLimitHasSinglePhysicalOwner(t *testing.T) {
	for _, ordered := range []bool{false, true} {
		t.Run(map[bool]string{false: "unordered", true: "ordered"}[ordered], func(t *testing.T) {
			c := newMergeTopFallbackTestCompile(t)
			expr := volatilePaginationTestExpr()
			node := newMergeTopFallbackTestNode(expr)
			if !ordered {
				node.OrderBy = nil
			}
			result := c.compileSort(node, newMergeTopFallbackTestScopes(c, 2))
			require.Len(t, result, 1)
			counts := paginationOperatorCounts(result)
			require.Equal(t, 1, counts[vm.Limit])
			require.Zero(t, counts[vm.Top])
			require.Zero(t, counts[vm.MergeTop])
			require.Same(t, expr, node.Limit, "physical compilation must not mutate a reusable plan")
			rootLimit, ok := result[0].RootOp.(*limit.Limit)
			require.True(t, ok)
			require.False(t, rootLimit.IsFoundRowsOwner())
			require.False(t, rootLimit.DrainsForFoundRows())
			result[0].FreeOperator(c)
			result[0].release()
			c.proc.Free()
		})
	}
}

func TestParameterLimitKeepsParallelPhysicalOwners(t *testing.T) {
	c := newMergeTopFallbackTestCompile(t)
	expr := &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
	node := newMergeTopFallbackTestNode(expr)
	node.OrderBy = nil
	result := c.compileSort(node, newMergeTopFallbackTestScopes(c, 2))
	require.Len(t, result, 1)
	counts := paginationOperatorCounts(result)
	require.Equal(t, 3, counts[vm.Limit], "local limits and the global limit are side-effect free")
	result[0].FreeOperator(c)
	result[0].release()
	c.proc.Free()
}

func TestVolatileOffsetAndLimitKeepEvaluationOrder(t *testing.T) {
	c := newMergeTopFallbackTestCompile(t)
	node := newMergeTopFallbackTestNode(volatilePaginationTestExpr())
	node.OrderBy = nil
	node.Offset = volatilePaginationTestExpr()
	result := c.compileSort(node, newMergeTopFallbackTestScopes(c, 2))
	require.Len(t, result, 1)
	counts := paginationOperatorCounts(result)
	require.Equal(t, 1, counts[vm.Limit])
	require.Equal(t, 1, counts[vm.Offset])
	require.Equal(t, vm.Offset, result[0].RootOp.GetOperatorBase().GetChildren(0).OpType())
	result[0].FreeOperator(c)
	result[0].release()
	c.proc.Free()
}
