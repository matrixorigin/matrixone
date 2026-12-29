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
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// Exercise the emitted values: a one-worker scope runs its original operator,
// while a wider scope duplicates the operator once per partition.
func TestParallelGenerateSeriesPartitions(t *testing.T) {
	for _, tc := range []struct {
		name             string
		start, end, step int64
		widths           []int
		want             []int64
	}{
		{"two full scopes", 1, 12, 1, []int{2, 2}, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}},
		{"single worker tail", 10, -4, -3, []int{2, 1}, []int64{10, 7, 4, 1, -2}},
		{"unaligned split", -2, 7, 3, []int{2}, []int64{-2, 1, 4, 7}},
		{"signed span", math.MinInt64, math.MaxInt64, math.MaxInt64, []int{2, 1}, []int64{math.MinInt64, -1, math.MaxInt64 - 1}},
		{"minimum step", math.MaxInt64, math.MinInt64, math.MinInt64, []int{2}, []int64{math.MaxInt64, -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewMockCompile(t)
			c.anal = &AnalyzeModule{}
			c.cnList = engine.Nodes{{Mcpu: 2}, {Mcpu: 2}}
			c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{}}}
			workers := 0
			for _, width := range tc.widths {
				workers += width
			}
			node := &plan.Node{
				Stats: &plan.Stats{Cost: float64(workers * 80000)},
				TableDef: &plan.TableDef{
					Cols:    []*plan.ColDef{{Name: "result", Typ: plan.Type{Id: int32(types.T_int64)}}},
					TblFunc: &plan.TableFunction{Name: "generate_series"},
				},
				TblFuncExprList: []*plan.Expr{
					plan2.MakePlan2Int64ConstExprWithType(tc.start),
					plan2.MakePlan2Int64ConstExprWithType(tc.end),
					plan2.MakePlan2Int64ConstExprWithType(tc.step),
				},
			}
			scopes, err := c.compileTableFunction(node, nil)
			require.NoError(t, err)
			defer ReleaseScopes(scopes)
			require.Len(t, scopes, len(tc.widths))
			var got []int64
			for i, scope := range scopes {
				require.Equal(t, tc.widths[i], scope.NodeInfo.Mcpu)
				scope.Proc.BuildPipelineContext(t.Context())
				defer scope.Proc.Cancel(nil)
				root, children := newParallelScope(scope)
				if len(children) == 0 {
					children = []*Scope{root}
				}
				for _, child := range children {
					op := child.RootOp
					require.NoError(t, op.Prepare(child.Proc))
					defer op.Free(child.Proc, false, nil)
					for {
						res, err := op.Call(child.Proc)
						require.NoError(t, err)
						if res.Batch == nil {
							break
						}
						got = append(got, vector.MustFixedColWithTypeCheck[int64](res.Batch.Vecs[0])...)
						require.LessOrEqual(t, len(got), len(tc.want))
					}
				}
			}
			require.Equal(t, tc.want, got)
		})
	}
}

func TestGenerateSeriesOffsetsSerialFallback(t *testing.T) {
	for _, tc := range []struct {
		name             string
		start, end, step int64
	}{
		{"wrong direction", 1, 10, -1},
		{"fewer values than workers", 1, 3, 4},
		{"cardinality overflow", math.MinInt64, math.MaxInt64, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			offsets, ok := generateSeriesOffsets(tc.start, tc.end, tc.step, 2)
			require.False(t, ok)
			require.Nil(t, offsets)
		})
	}
}
