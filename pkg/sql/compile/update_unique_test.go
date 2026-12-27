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

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/updateunique"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestUpdateUniqueStagesStayOnCoordinator(t *testing.T) {
	nodes := engine.Nodes{
		{Id: "cn-local", Addr: "cn-local:6001", Mcpu: 2},
		{Id: "cn-remote", Addr: "cn-remote:6001", Mcpu: 2},
	}
	c := newCompileForShuffleJoinTest(t, nodes)
	inputs := []*Scope{newRemoteMergeInputForTest(c, nodes[1], 0)}
	node := &plan.Node{UpdateUniqueCtx: &plan.UpdateUniqueCtx{
		RowId: 0, Active: 1, Keys: []plan.UpdateUniqueKey{{Original: 2, Current: 3, Proposed: 4, SnapshotHit: 5}},
	}}
	result, err := c.compileUpdateUnique(node, inputs)
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Equal(t, c.currentCNWorker().Addr, result[0].NodeInfo.Addr)
	require.Equal(t, 1, result[0].NodeInfo.Mcpu)
	op, ok := result[0].RootOp.(*updateunique.UpdateUnique)
	require.True(t, ok)
	require.Equal(t, []updateunique.Key{{Original: 2, Current: 3, Proposed: 4, SnapshotHit: 5}}, op.Keys)
}

func TestUpdateUniqueReusesSingleCoordinatorStream(t *testing.T) {
	nodes := engine.Nodes{{Id: "cn-local", Addr: "cn-local:6001", Mcpu: 2}, {Id: "cn-remote", Addr: "cn-remote:6001", Mcpu: 2}}
	for _, tc := range []struct {
		name            string
		remote, replace bool
	}{
		{name: "local"},
		{name: "remote", remote: true},
		{name: "local replace", replace: true},
		{name: "remote replace", remote: true, replace: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, nodes)
			input := newRemoteMergeInputForTest(c, nodes[0], 0)
			if tc.remote {
				input.NodeInfo.Addr = nodes[1].Addr
				input.NodeInfo.Id = nodes[1].Id
			} else {
				input.Magic = Merge
			}
			child := input.RootOp
			ctx := &plan.UpdateUniqueCtx{}
			if tc.replace {
				ctx.RowId, ctx.Active, ctx.KeepLast = -1, -1, true
				ctx.Keys = []plan.UpdateUniqueKey{{Proposed: 0}, {Proposed: 1}}
			}
			result, err := c.compileUpdateUnique(&plan.Node{UpdateUniqueCtx: ctx}, []*Scope{input})
			require.NoError(t, err)
			require.Len(t, result, 1)
			require.Equal(t, c.currentCNWorker().Addr, result[0].NodeInfo.Addr)
			op, ok := result[0].RootOp.(*updateunique.UpdateUnique)
			require.True(t, ok)
			require.Equal(t, tc.replace, op.KeepLast)
			if tc.remote {
				require.NotSame(t, input, result[0])
			} else {
				require.Same(t, input, result[0])
				require.Same(t, child, op.GetChildren(0))
			}
			require.Equal(t, tc.remote || tc.replace, c.hasMergeOp)
		})
	}
}
