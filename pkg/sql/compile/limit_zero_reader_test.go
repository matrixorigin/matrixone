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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// The LIMIT 0 shortcut drops the subtree below the LIMIT. A reader in it of a
// compiled step that sends to it must still receive, or that step blocks for
// good: a sink scan is drained, a recursion keeps the subtree.
func TestLimitZeroKeepsReadersOfRunningSteps(t *testing.T) {
	for _, test := range []struct {
		name         string
		reader       plan.Node_NodeType
		edge         bool // compileSinkScan gave the reader an edge from step 0
		materialized bool
		firstStep    int32 // steps before it are not compiled
		reads        bool  // the reader receives from a running step
	}{
		{name: "sink scan of a streaming step", reader: plan.Node_SINK_SCAN, edge: true, reads: true},
		{name: "recursive scan", reader: plan.Node_RECURSIVE_SCAN, edge: true, reads: true},
		{name: "recursive cte", reader: plan.Node_RECURSIVE_CTE, edge: true, reads: true},
		{name: "sink scan of a materialized step", reader: plan.Node_SINK_SCAN, edge: true, materialized: true},
		{name: "sink scan without an edge", reader: plan.Node_SINK_SCAN},
		{name: "sink scan of a step that is not compiled", reader: plan.Node_SINK_SCAN, edge: true, firstStep: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := &Compile{nodeRegs: map[[2]int32]*process.WaitRegister{}}
			if test.edge {
				c.nodeRegs[[2]int32{0, 2}] = process.NewPipelineEdge(1, 0)
			}
			if test.materialized {
				c.materializedSinkScanNodes = map[int32][]int32{0: {2, 7}}
			}
			// LIMIT 0 -> FILTER -> reader of step 0, next to a table scan.
			nodes := []*plan.Node{
				{NodeType: plan.Node_PROJECT, Children: []int32{1, 3}},
				{NodeType: plan.Node_FILTER, Children: []int32{2}},
				{NodeType: test.reader, SourceStep: []int32{0}},
				{NodeType: plan.Node_TABLE_SCAN},
			}
			recursive := test.reader != plan.Node_SINK_SCAN
			require.Equal(t, test.reads && recursive, c.readsRunningStep(nodes, 0, test.firstStep, recursiveReader))
			require.Equal(t, test.reads && !recursive, c.readsRunningStep(nodes, 0, test.firstStep, sinkScanReader))
			require.False(t, c.readsRunningStep(nodes, 3, test.firstStep, sinkScanReader))
		})
	}
}
