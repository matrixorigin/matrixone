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

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	p2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestUnionBatchRankRequiresEagerLocalBranches(t *testing.T) {
	c := newDistinctSetTestCompile(t)
	defer c.proc.Free()
	c.addr = "local"
	c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 4}}
	c.ncpu = 4
	c.isPrepare = false
	c.execType = p2.ExecTypeAP_MULTICN
	nodes := parallelUnionProjectionTestNodes(t, c)
	key := nodes[2].ProjectList[0]
	n := &plan.Node{Children: []int32{3}, PartitionTopNWithTies: true, PartitionByCount: 1,
		Limit: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 2}}}}, OrderBy: []*plan.OrderBySpec{{Expr: key}, {Expr: key}}}
	require.NotNil(t, c.unionBatchRank(0, n, nodes, false))
	require.Nil(t, c.unionBatchRank(0, n, nodes, true), "outer demand must not make lazy branches eager")
	c.cnList = append(c.cnList, engine.Node{Addr: "remote"})
	require.Nil(t, c.unionBatchRank(0, n, nodes, false), "the scope-local hint is not a wire contract")
	c.cnList = c.cnList[:1]
	c.isPrepare = true
	require.Nil(t, c.unionBatchRank(0, n, nodes, false))
}
