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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestIgnoreConstraintR5WindowShuffle(t *testing.T) {
	for _, count := range []int{1, 2} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			const dop = int32(2)
			nodes := engine.Nodes{{Id: "cn-local", Addr: "cn-local:6001", Mcpu: int(dop)}, {Id: "cn-remote", Addr: "cn-remote:6001", Mcpu: int(dop)}}[:count]
			c := newCompileForShuffleJoinTest(t, nodes)
			if count > 1 {
				c.execType = plan2.ExecTypeAP_MULTICN
			}
			node := newShuffleJoinTestNode(dop)
			node.JoinType = plan.Node_DEDUP
			node.OnDuplicateAction = plan.Node_IGNORE
			node.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
			node.SpillMem = 4
			leftKey, rightKey := node.OnList[0].GetF().Args[0], node.OnList[0].GetF().Args[1]
			ordinal := plan2.DeepCopyExpr(rightKey)
			ordinal.GetCol().ColPos = 1
			node.WarningOrdinal = ordinal
			node.ProjectList = []*plan.Expr{rightKey, ordinal}
			left := &plan.Node{Stats: &plan.Stats{Dop: dop}, ProjectList: []*plan.Expr{leftKey}}
			right := &plan.Node{Stats: &plan.Stats{Dop: dop}, ProjectList: []*plan.Expr{rightKey, ordinal}}
			var probes, inputs []*Scope
			for _, cn := range nodes {
				probes = append(probes, newShuffleJoinTestScope(t, cn, int(dop)))
				inputs = append(inputs, newShuffleJoinTestScope(t, cn, int(dop)))
			}
			numbered := c.compileWin(newRowNumberWindowNodeForTest(), inputs)
			result := c.compileJoin(node, left, right, probes, numbered)
			defer func() {
				for _, scope := range result {
					scope.release()
				}
			}()
			require.True(t, node.Stats.HashmapStats.Shuffle)
			require.Len(t, result, count*int(dop))
			for _, root := range result {
				build := root.PreScopes[0].RootOp.(*hashbuild.HashBuild)
				require.True(t, build.IsShuffle)
				require.EqualValues(t, 4, build.SpillThreshold)
				require.EqualValues(t, 2, build.WarningOrdinal)
				walkScopeTree(root, func(s *Scope) bool {
					_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
						if op.OpType() == vm.Window {
							require.True(t, s.ipAddrMatch(c.addr))
						}
						return nil
					})
					return false
				})
			}
		})
	}
}
