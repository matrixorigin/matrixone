// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestHiveRuntimeFilterCompleteLocalBuild(t *testing.T) {
	const tag int32 = 7
	c := &Compile{proc: newPlanTestProcess(t), addr: "local:6001", deepRuntimeFilterTags: map[int32]bool{tag: true}}
	c.proc.SetMessageBoard(message.NewMessageBoard())
	cn := engine.Node{Addr: c.addr, Mcpu: 1}
	build, b := makeRuntimeFilterProducerScope(tag, cn)
	defer b.Release()
	build.Proc = c.proc.NewNoContextChildProc(0)
	local, remote := external.NewArgument(), external.NewArgument()
	defer local.Release()
	defer remote.Release()
	local.HiveRuntimeProbe = &plan.RuntimeFilterSpec{Tag: tag}
	remote.HiveRuntimeProbe = local.HiveRuntimeProbe
	peer := cn
	peer.Addr = "remote:6001"
	readers := []*Scope{{RootOp: local, Proc: c.proc, NodeInfo: cn}, {RootOp: remote, Proc: c.proc, NodeInfo: peer}, build}
	c.enableLocalHiveRuntimeFilters([]int32{tag}, readers)
	require.False(t, local.HiveRuntimeEnabled)
	c.noteCompleteBroadcastRuntimeFilterBuild(b)
	c.enableLocalHiveRuntimeFilters([]int32{tag}, readers)
	require.True(t, local.HiveRuntimeEnabled)
	require.False(t, remote.HiveRuntimeEnabled)
	build.NodeInfo.Addr = peer.Addr
	c.enableLocalHiveRuntimeFilters([]int32{tag}, readers)
	require.False(t, local.HiveRuntimeEnabled)
}
