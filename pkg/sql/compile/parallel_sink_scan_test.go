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

// Every row of the sink reaches each of its readers once, whether one worker
// reads it or several. The source must start a second run from the beginning.
func TestParallelSinkScanReadsEveryRowOnce(t *testing.T) {
	const batches, rows = 60, 50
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
			values[j] = fmt.Sprintf("%s-%05d", strings.Repeat("x", j), i*rows+j) // inline and long values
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

	got := make([][]string, 2)
	roots := []*Scope{c.newMergeScope(parallel), c.newMergeScope(serial)}
	require.Equal(t, 4, roots[0].Proc.Reg.MergeReceivers[0].NilBatchCnt, "one end signal for each worker")
	for i, root := range roots {
		root.setRootOperator(output.NewArgument().WithFunc(func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
			if bat != nil {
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
