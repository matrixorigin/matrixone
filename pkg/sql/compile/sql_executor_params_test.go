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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestNormalizeInternalPreparePlan(t *testing.T) {
	collectReachableParamPositions := func(query *plan.Query) map[int32]struct{} {
		positions := make(map[int32]struct{})
		pending := append([]int32(nil), query.GetSteps()...)
		visited := make(map[int32]struct{})
		for len(pending) > 0 {
			id := pending[0]
			pending = pending[1:]
			if _, ok := visited[id]; ok {
				continue
			}
			visited[id] = struct{}{}
			node := query.GetNodes()[id]
			pending = append(pending, node.GetChildren()...)
			for _, expr := range node.GetProjectList() {
				require.NoError(t, plan.VisitExprTree(expr, func(current *plan.Expr) error {
					if ref := current.GetP(); ref != nil {
						positions[ref.Pos] = struct{}{}
					}
					return nil
				}))
			}
		}
		return positions
	}

	t.Run("prepared CTAS preserves pruned ordinal", func(t *testing.T) {
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
			"create table ctas_pruned as select a,c from (select cast(? as int) as a,cast(? as int) as b,cast(? as int) as c) s", 1)
		require.NoError(t, err)
		defer stmt.Free()

		ctx := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
		ctx.SetContext(t.Context())
		pn, err := plan2.BuildPlan(ctx, stmt, true, nil)
		require.NoError(t, err)
		require.Equal(t, map[int32]struct{}{1: {}, 3: {}}, collectReachableParamPositions(pn.GetDdl().GetQuery()))
		require.NoError(t, normalizeInternalPreparePlan(ctx, pn))
		require.Equal(t, map[int32]struct{}{0: {}, 2: {}}, collectReachableParamPositions(pn.GetDdl().GetQuery()))
		_, err = plan2.FillValuesOfParamsInPlan(t.Context(), pn, []any{int64(11), int64(22), int64(33)})
		require.NoError(t, err)
	})

	t.Run("frontend PREPARE preserves pruned ordinal", func(t *testing.T) {
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
			"prepare p from 'create table ctas_pruned as select a,c from (select cast(? as int) as a,cast(? as int) as b,cast(? as int) as c) s'", 1)
		require.NoError(t, err)
		defer stmt.Free()

		ctx := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
		ctx.SetContext(t.Context())
		pn, err := plan2.BuildPlan(ctx, stmt, false, nil)
		require.NoError(t, err)
		prepare := pn.GetDcl().GetPrepare()
		require.Len(t, prepare.GetParamTypes(), 3)
		require.Equal(t, map[int32]struct{}{0: {}, 2: {}},
			collectReachableParamPositions(prepare.GetPlan().GetDdl().GetQuery()))
	})

	for _, ddl := range []bool{false, true} {
		name := "query preserves gaps"
		positions := []int32{2, 4}
		if ddl {
			name = "ddl retains existing handling"
			positions = []int32{1, 2}
		}
		t.Run(name, func(t *testing.T) {
			ctx := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
			ctx.SetContext(context.Background())
			projection := make([]*plan.Expr, len(positions))
			for i, pos := range positions {
				projection[i] = &plan.Expr{
					Typ:  plan.Type{Id: int32(types.T_int32)},
					Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: pos}},
				}
			}
			query := &plan.Query{Steps: []int32{0}, Nodes: []*plan.Node{{ProjectList: projection}}}
			pn := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}
			if ddl {
				pn = &plan.Plan{Plan: &plan.Plan_Ddl{Ddl: &plan.DataDefinition{
					DdlType: plan.DataDefinition_CREATE_TABLE,
					Query:   query,
				}}}
			}
			require.NoError(t, normalizeInternalPreparePlan(ctx, pn))
			for i, expr := range projection {
				require.Equal(t, positions[i]-1, expr.GetP().Pos)
			}
		})
	}
	t.Run("unsupported dcl still rejected", func(t *testing.T) {
		ctx := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
		ctx.SetContext(context.Background())
		pn := &plan.Plan{Plan: &plan.Plan_Dcl{Dcl: &plan.DataControl{DclType: plan.DataControl_PREPARE}}}
		require.ErrorContains(t, normalizeInternalPreparePlan(ctx, pn), "cannot prepare TCL and DCL")
	})
}
