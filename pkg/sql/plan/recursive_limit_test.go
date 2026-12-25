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
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestRecursiveCTEPrefixLimit(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		limit, offset, want uint64
	}{
		{3, 1, 4},
		{3, 0, 3},
		{0, 1, 0},
		{0, math.MaxUint64, 0},
		{math.MaxUint64, 1, math.MaxUint64},
		{1, math.MaxUint64, math.MaxUint64},
	} {
		t.Run(fmt.Sprintf("%d_%d", tc.limit, tc.offset), func(t *testing.T) {
			expr, err := recursiveCTEPrefixLimit(context.Background(), MakePlan2Uint64ConstExprWithType(tc.limit), MakePlan2Uint64ConstExprWithType(tc.offset))
			require.NoError(t, err)
			require.Equal(t, int32(types.T_uint64), expr.Typ.Id)
			executor, err := colexec.NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			t.Cleanup(func() { executor.Free() })
			result, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, vector.GetFixedAtWithTypeCheck[uint64](result, 0))
		})
	}
	limit := MakePlan2Uint64ConstExprWithType(3)
	got, err := recursiveCTEPrefixLimit(context.Background(), limit, nil)
	require.NoError(t, err)
	require.Same(t, limit, got)
	got, err = recursiveCTEPrefixLimit(context.Background(), nil, limit)
	require.NoError(t, err)
	require.Nil(t, got)

	// Failed expression binding must stop plan construction at the failing
	// stage, rather than publishing a partially bound prefix expression.
	bindErr := errors.New("bind failed")
	for _, stage := range []string{"-", "least", "+", "=", "case"} {
		t.Run("bind "+stage, func(t *testing.T) {
			calls := 0
			got, err := recursiveCTEPrefixLimitWithBinder(context.Background(), limit, limit,
				func(ctx context.Context, name string, args []*planpb.Expr) (*planpb.Expr, error) {
					calls++
					if name == stage {
						return nil, bindErr
					}
					return BindFuncExprImplByPlanExpr(ctx, name, args)
				})
			require.ErrorIs(t, err, bindErr)
			require.Nil(t, got)
			require.LessOrEqual(t, calls, 5)
		})
	}
}

func TestRecursiveCTEOffsetOutsideFeedback(t *testing.T) {
	for _, union := range []string{"union all", "union distinct"} {
		t.Run(union, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			t.Cleanup(optimizer.CurrentContext().GetProcess().Free)
			logicPlan, err := runOneStmt(optimizer, t, fmt.Sprintf(`
				with recursive c(n) as (
					select 1 %s select n + 1 from c where n < 10 limit 3 offset 1
				) select n from c`, union))
			require.NoError(t, err)
			var recursive, consumer *planpb.Node
			for _, node := range logicPlan.GetQuery().Nodes {
				if node.NodeType == planpb.Node_RECURSIVE_CTE {
					recursive = node
				}
				if node.NodeType == planpb.Node_SINK_SCAN && node.Offset != nil {
					consumer = node
				}
			}
			require.NotNil(t, recursive)
			require.Nil(t, recursive.Offset, "feedback must retain skipped rows")
			require.NotNil(t, recursive.Limit)
			require.NotNil(t, consumer, "only the result consumer may skip rows")
			require.Equal(t, uint64(1), consumer.Offset.GetLit().GetU64Val())
			require.GreaterOrEqual(t, consumer.Offset.AuxId, int32(0), "constant OFFSET needs no memo owner")
		})
	}
}

func TestRecursiveCTEVolatileOffsetMemoIdentity(t *testing.T) {
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	t.Cleanup(optimizer.CurrentContext().GetProcess().Free)
	logicPlan, err := runOneStmt(optimizer, t, `
		with recursive c(n) as (
			select 1 union all select n + 1 from c where n < 5
			limit 2 offset cast(nextval('s') as signed)
		) select n from c order by n`)
	require.NoError(t, err)
	var recursive, consumer *planpb.Node
	for _, node := range logicPlan.GetQuery().Nodes {
		if node.NodeType == planpb.Node_RECURSIVE_CTE {
			recursive = node
		}
		if node.NodeType == planpb.Node_SINK_SCAN && node.Offset != nil {
			consumer = node
		}
	}
	require.NotNil(t, recursive)
	require.NotNil(t, consumer)
	require.Less(t, consumer.Offset.AuxId, int32(0))
	ids := make(map[int32]struct{})
	collectNegativeAuxIDs(recursive.Limit, ids)
	require.Contains(t, ids, consumer.Offset.AuxId)

	// Plan copies and prepared-plan transport retain identity, never runtime state.
	clonedLimit := DeepCopyExpr(recursive.Limit)
	clonedOffset := DeepCopyExpr(consumer.Offset)
	require.Equal(t, consumer.Offset.AuxId, clonedOffset.AuxId)
	clonedIDs := make(map[int32]struct{})
	collectNegativeAuxIDs(clonedLimit, clonedIDs)
	require.Contains(t, clonedIDs, clonedOffset.AuxId)
}

func TestRecursiveCTEVolatileLimitMemoIdentity(t *testing.T) {
	for _, tc := range []struct {
		name           string
		offset         string
		volatileOffset bool
	}{
		{name: "constant offset", offset: "1"},
		{name: "volatile offset", offset: "cast(nextval('off_s') as signed)", volatileOffset: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			t.Cleanup(optimizer.CurrentContext().GetProcess().Free)
			logicPlan, err := runOneStmt(optimizer, t, fmt.Sprintf(`
				with recursive c(n) as (
					select 1 union all select n + 1 from c where n < 5
					limit cast(nextval('lim_s') as signed) offset %s
				) select n from c order by n`, tc.offset))
			require.NoError(t, err)
			var recursive, consumer *planpb.Node
			for _, node := range logicPlan.GetQuery().Nodes {
				if node.NodeType == planpb.Node_RECURSIVE_CTE {
					recursive = node
				}
				if node.NodeType == planpb.Node_SINK_SCAN && node.Offset != nil {
					consumer = node
				}
			}
			require.NotNil(t, recursive)
			require.NotNil(t, consumer)

			caseArgs := recursive.Limit.GetF().GetArgs()
			require.Len(t, caseArgs, 3)
			zeroTest := caseArgs[0].GetF().GetArgs()
			require.Len(t, zeroTest, 2)
			sum := caseArgs[2].GetF().GetArgs()
			require.Len(t, sum, 2)
			least := sum[1].GetF().GetArgs()
			require.Len(t, least, 2)
			remaining := least[1].GetF().GetArgs()
			require.Len(t, remaining, 2)
			copies := []*planpb.Expr{zeroTest[0], sum[0], remaining[1]}
			memoID := copies[0].AuxId
			require.Less(t, memoID, int32(0), "volatile LIMIT needs a shared memo identity")
			for _, copied := range copies[1:] {
				require.Equal(t, memoID, copied.AuxId, "all prefix LIMIT copies share one evaluation")
			}
			if tc.volatileOffset {
				require.Less(t, consumer.Offset.AuxId, int32(0))
				require.NotEqual(t, memoID, consumer.Offset.AuxId, "LIMIT and OFFSET remain distinct expressions")
			} else {
				require.GreaterOrEqual(t, consumer.Offset.AuxId, int32(0))
			}
		})
	}
}
