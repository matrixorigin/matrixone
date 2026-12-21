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

package compile

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/output"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// newSinkScanTestCompile registers two readers of one sink; only the first one
// is estimated to read rows many workers can share.
func newSinkScanTestCompile(t *testing.T, sink string, rows float64) (*Compile, *plan.Query) {
	c := newLazyUnionAllTestCompile(t)
	c.isPrepare = false
	c.execType = plan2.ExecTypeAP_ONECN
	c.ncpu = 4
	c.nodeRegs = make(map[[2]int32]*process.WaitRegister)
	c.stepRegs = make(map[int32][][2]int32)
	query := &plan.Query{Nodes: []*plan.Node{
		{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}, Stats: &plan.Stats{Dop: 4, Outcnt: rows}},
		{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}, Stats: &plan.Stats{Dop: 4, Outcnt: 1}},
		{NodeType: plan.Node_SINK, ExtraOptions: sink},
	}, Steps: []int32{2}}
	c.anal.qry = query
	require.NoError(t, c.compileSinkScan(query, 0))
	require.NoError(t, c.compileSinkScan(query, 1))
	return c, query
}

func TestSinkScanWorkers(t *testing.T) {
	const block = objectio.BlockMaxRows
	for _, tc := range []struct {
		name string
		sink string
		rows float64
		edit func(*Compile, *plan.Node)
		want int
	}{
		{"many rows", materialized.CTESinkOption, 100 * block, nil, 4},
		{"as many workers as batches", materialized.CTESinkOption, 2 * block, nil, 2},
		{"a few rows", materialized.CTESinkOption, 10, nil, 1},
		{"dop of the plan", materialized.CTESinkOption, 100 * block, func(_ *Compile, n *plan.Node) { n.Stats.Dop = 3 }, 3},
		{"no statistics", materialized.CTESinkOption, 100 * block, func(_ *Compile, n *plan.Node) { n.Stats = nil }, 1},
		{"TP query", materialized.CTESinkOption, 100 * block, func(c *Compile, _ *plan.Node) { c.execType = plan2.ExecTypeTP }, 1},
		{"streaming sink", "", 100 * block, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, query := newSinkScanTestCompile(t, tc.sink, tc.rows)
			if tc.edit != nil {
				tc.edit(c, query.Nodes[0])
			}
			scopes, err := c.compileSinkScanNode(query.Nodes[0], 0)
			require.NoError(t, err)
			require.Len(t, scopes, 1)
			require.Equal(t, tc.want, scopes[0].NodeInfo.Mcpu)
			freeLazyUnionAllTestScope(c, scopes[0])
		})
	}
}

// Node 0 is the sink scan, and each case puts other nodes on top of it.
func TestMaterializedScanIsSerial(t *testing.T) {
	limit := plan2.MakePlan2Uint64ConstExprWithType(1)
	column := func(rel int32) *plan.Expr {
		return &plan.Expr{Typ: plan2.MakePlan2Type(new(types.T_int64.ToType())),
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel}}}
	}
	equal, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), "=", []*plan.Expr{column(0), column(1)})
	require.NoError(t, err)
	less, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), "<", []*plan.Expr{column(0), column(1)})
	require.NoError(t, err)

	over := func(kind plan.Node_NodeType, children ...int32) *plan.Node {
		return &plan.Node{NodeType: kind, Children: children}
	}
	limited := func(node *plan.Node) *plan.Node {
		node.Limit = limit
		return node
	}
	ordered := func(node *plan.Node) *plan.Node {
		node.OrderBy = []*plan.OrderBySpec{{Expr: column(0)}}
		return node
	}
	// Node 1 is the other input of a join.
	join := func(kind plan.Node_JoinType, on *plan.Expr, left, right int32) *plan.Node {
		node := over(plan.Node_JOIN, left, right)
		node.JoinType, node.OnList = kind, []*plan.Expr{on}
		return node
	}
	for _, tc := range []struct {
		name  string
		above []*plan.Node // nodes 2, 3, ...; the last one is the root
		want  bool
	}{
		{"no limit", []*plan.Node{over(plan.Node_PROJECT, 0)}, false},
		{"limit", []*plan.Node{limited(over(plan.Node_PROJECT, 0))}, true},
		{"limit further up", []*plan.Node{over(plan.Node_FILTER, 0), over(plan.Node_PROJECT, 2), limited(over(plan.Node_PROJECT, 3))}, true},
		{"limit above a group by", []*plan.Node{over(plan.Node_AGG, 0), limited(over(plan.Node_PROJECT, 2))}, false},
		{"limit above a window", []*plan.Node{over(plan.Node_WINDOW, 0), limited(over(plan.Node_PROJECT, 2))}, true},
		{"group by with its own limit", []*plan.Node{limited(over(plan.Node_AGG, 0))}, false},
		{"limit below a group by", []*plan.Node{limited(over(plan.Node_PROJECT, 0)), over(plan.Node_AGG, 2)}, true},
		{"top rows", []*plan.Node{limited(ordered(over(plan.Node_SORT, 0)))}, false},
		{"limit above a join, probe side", []*plan.Node{limited(join(plan.Node_INNER, equal, 0, 1))}, true},
		{"limit above a join, build side", []*plan.Node{limited(join(plan.Node_INNER, equal, 1, 0))}, false},
		{"union all with a limit", []*plan.Node{limited(over(plan.Node_UNION_ALL, 1, 0))}, true},
		{"left join without equality", []*plan.Node{join(plan.Node_LEFT, less, 0, 1)}, false},
		{"full join with equality", []*plan.Node{join(plan.Node_OUTER, equal, 0, 1)}, true},
		{"full join with equality, build side", []*plan.Node{join(plan.Node_OUTER, equal, 1, 0)}, false},
		{"shuffled group by below such a join", []*plan.Node{func() *plan.Node {
			node := over(plan.Node_AGG, 0)
			node.Stats = &plan.Stats{HashmapStats: &plan.HashMapStats{Shuffle: true}}
			return node
		}(), join(plan.Node_OUTER, equal, 2, 1)}, true},
		{"join that returns build rows", []*plan.Node{func() *plan.Node {
			node := join(plan.Node_SEMI, equal, 0, 1)
			node.IsRightJoin = true
			return node
		}()}, true},
		{"full join without equality, probe side", []*plan.Node{join(plan.Node_OUTER, less, 0, 1)}, true},
		{"full join without equality, build side", []*plan.Node{join(plan.Node_OUTER, less, 1, 0)}, false},
		{"window below such a join", []*plan.Node{over(plan.Node_WINDOW, 0), join(plan.Node_OUTER, less, 2, 1)}, true},
		// The join does not see the scan's workers through a group by or a sort.
		{"group by below such a join", []*plan.Node{over(plan.Node_AGG, 0), join(plan.Node_OUTER, less, 2, 1)}, false},
		{"sort below such a join", []*plan.Node{ordered(over(plan.Node_SORT, 0)), join(plan.Node_OUTER, less, 2, 1)}, false},
		// Only operators known to work on part of the rows keep several workers.
		{"window", []*plan.Node{over(plan.Node_WINDOW, 0)}, true},
		{"union all", []*plan.Node{over(plan.Node_UNION_ALL, 1, 0)}, true},
		{"sample", []*plan.Node{over(plan.Node_SAMPLE, 0)}, true},
		{"insert", []*plan.Node{over(plan.Node_PROJECT, 0), over(plan.Node_INSERT, 2)}, true},
		{"insert above a group by", []*plan.Node{over(plan.Node_AGG, 0), over(plan.Node_INSERT, 2)}, false},
		{"intersect", []*plan.Node{over(plan.Node_INTERSECT_ALL, 0, 1)}, true},
		{"joins and filters", []*plan.Node{join(plan.Node_INNER, equal, 0, 1), over(plan.Node_FILTER, 2), join(plan.Node_SEMI, equal, 3, 1), over(plan.Node_PROJECT, 4)}, false},
		{"group by above such a join", []*plan.Node{join(plan.Node_OUTER, less, 0, 1), over(plan.Node_AGG, 2)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, query := newSinkScanTestCompile(t, materialized.CTESinkOption, 100*objectio.BlockMaxRows)
			query.Nodes = append([]*plan.Node{query.Nodes[0], over(plan.Node_VALUE_SCAN)}, tc.above...)
			query.Steps = []int32{int32(len(query.Nodes) - 1)}
			require.Equal(t, tc.want, c.materializedScanIsSerial(0))
			want := 4
			if tc.want {
				want = 1
			}
			require.Equal(t, want, c.materializedScanWorkers(query.Nodes[0], 0))
		})
	}
}

// Every row of the sink reaches each of its readers once, whether one worker
// reads it or several. The source can start again afterwards.
func TestParallelSinkScanReadsEveryRowOnce(t *testing.T) {
	// More than half of a batch, so that the sink does not join two of them.
	const batches, rows = 20, objectio.BlockMaxRows * 3 / 4
	c, query := newSinkScanTestCompile(t, materialized.CTESinkOption, 100*objectio.BlockMaxRows)
	parallel, err := c.compileSinkScanNode(query.Nodes[0], 0)
	require.NoError(t, err)
	require.Equal(t, 4, parallel[0].NodeInfo.Mcpu)
	serial, err := c.compileSinkScanNode(query.Nodes[1], 1)
	require.NoError(t, err)
	source := parallel[0].RootOp.(*merge.Merge).MaterializedSource

	input := make([]*batch.Batch, batches)
	want := make([]string, 0, batches*rows)
	for i := range input {
		values := make([]string, rows)
		for j := range values {
			values[j] = fmt.Sprintf("%s-%06d", strings.Repeat("x", j%50), i*rows+j) // inline and long values
		}
		input[i] = batch.NewWithSize(1)
		input[i].Vecs[0] = testutil.MakeVarcharVector(values, nil, c.proc.Mp())
		input[i].SetRowCount(rows)
		want = append(want, values...)
	}
	slices.Sort(want)
	sink, err := c.compileSinkNode(query.Nodes[2], []*Scope{
		newLazyUnionAllLeaf(c, colexec.NewMockOperator().WithBatchs(input))}, 0)
	require.NoError(t, err)

	got, seen := make([][]string, 2), make([]int, 2)
	roots := []*Scope{c.newMergeScope(parallel), c.newMergeScope(serial)}
	require.Equal(t, 4, roots[0].Proc.Reg.MergeReceivers[0].NilBatchCnt, "one end signal for each worker")
	for i, root := range roots {
		root.setRootOperator(output.NewArgument().WithFunc(func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
			if bat != nil {
				seen[i]++
				for j := range bat.RowCount() {
					got[i] = append(got[i], strings.Clone(bat.Vecs[0].GetStringAt(j)))
				}
			}
			return nil
		}))
	}
	c.scopes = append(sink, roots...)
	c.InitPipelineContextToExecuteQuery()
	require.NoError(t, source.Begin(c.proc.Mp()))

	errs := make(chan error, len(c.scopes))
	for _, s := range c.scopes {
		go func() { errs <- s.MergeRun(c) }()
	}
	for range c.scopes {
		require.NoError(t, <-errs)
	}
	for i := range got {
		slices.Sort(got[i])
		require.Equal(t, want, got[i])
		require.Equal(t, batches, seen[i], "the workers must have several batches to share")
	}

	// All workers have released their reader, so the source can start again.
	require.NoError(t, source.Begin(c.proc.Mp()))
	source.Close()
	for _, s := range c.scopes {
		s.FreeOperator(c)
		s.release()
	}
	c.proc.Free()
	require.Zero(t, c.proc.Mp().CurrNB())
}
