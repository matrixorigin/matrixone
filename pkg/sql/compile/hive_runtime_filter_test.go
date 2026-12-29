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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

func TestHiveRuntimeFilterCompleteLocalBuild(t *testing.T) {
	const tag int32 = 7
	c := &Compile{proc: testutil.NewPlanProcess(t), addr: "local:6001", completeBroadcastBuilds: make(map[vm.Operator]bool)}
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
	peerBuild, pb := makeRuntimeFilterProducerScope(tag, peer)
	defer pb.Release()
	peerBuild.Proc = c.proc.NewNoContextChildProc(0)
	readers := []*Scope{
		{RootOp: local, Proc: c.proc, NodeInfo: cn},
		{RootOp: remote, Proc: c.proc, NodeInfo: peer},
		build,
		peerBuild,
	}
	c.noteCompleteBroadcastBuild(pb)
	c.noteCompleteBroadcastBuild(b)
	c.enableLocalHiveRuntimeFilters([]int32{tag}, readers)
	require.True(t, local.HiveRuntimeEnabled)
	require.False(t, remote.HiveRuntimeEnabled)
	require.NotNil(t, b.RuntimeFilterSpec)
	require.Equal(t, runtimefilter.HiveMaxKeyBytes, b.OptionalRuntimeFilterMaxKeyBytes)
	require.Nil(t, pb.RuntimeFilterSpec, "remote board has no Hive file consumer")
}

func TestHiveRuntimeFilterDormantProducers(t *testing.T) {
	const tag int32 = 7
	for _, tc := range []struct {
		name      string
		edit      func(*plan.RuntimeFilterSpec)
		requested int32
		removed   bool
	}{
		{"no reader", func(s *plan.RuntimeFilterSpec) {}, tag, true},
		{"other tag", func(s *plan.RuntimeFilterSpec) {}, tag + 1, false},
		{"required", func(s *plan.RuntimeFilterSpec) { s.MustApply = true }, tag, false},
		{"membership", func(s *plan.RuntimeFilterSpec) { s.UseMembershipFilter = true }, tag, false},
		{"scalar", func(s *plan.RuntimeFilterSpec) { s.ScalarPredicate = true }, tag, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &Compile{proc: testutil.NewPlanProcess(t), addr: "local:6001", completeBroadcastBuilds: make(map[vm.Operator]bool)}
			c.proc.SetMessageBoard(message.NewMessageBoard())
			build, b := makeRuntimeFilterProducerScope(tag, engine.Node{Addr: c.addr, Mcpu: 1})
			defer b.Release()
			tc.edit(b.RuntimeFilterSpec)
			build.Proc = c.proc.NewNoContextChildProc(0)
			c.noteCompleteBroadcastBuild(b)
			c.enableLocalHiveRuntimeFilters([]int32{tc.requested}, []*Scope{build})
			require.Equal(t, tc.removed, b.RuntimeFilterSpec == nil)
			require.Zero(t, b.OptionalRuntimeFilterMaxKeyBytes)
		})
	}
}

func TestHiveRuntimeFilterLazyBranches(t *testing.T) {
	const tag int32 = 7
	for _, tc := range []struct {
		name      string
		catalog   bool
		lazyBuild bool
	}{
		{"ordinary lazy reader", false, false},
		{"build inside Hive wave", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &Compile{proc: testutil.NewPlanProcess(t), addr: "local:6001", completeBroadcastBuilds: make(map[vm.Operator]bool)}
			c.proc.SetMessageBoard(message.NewMessageBoard())
			cn := engine.Node{Addr: c.addr, Mcpu: 1}
			build, b := makeRuntimeFilterProducerScope(tag, cn)
			defer b.Release()
			build.Proc = c.proc.NewNoContextChildProc(0)
			c.noteCompleteBroadcastBuild(b)
			reader := external.NewArgument()
			defer reader.Release()
			reader.HiveRuntimeProbe = &plan.RuntimeFilterSpec{Tag: tag}
			scan := &Scope{RootOp: reader, Proc: c.proc, NodeInfo: cn}
			lazy := &Scope{Proc: c.proc, LazyPreScopes: true, hiveCatalogWaves: tc.catalog}
			roots := []*Scope{lazy, build}
			lazy.PreScopes = []*Scope{scan}
			if tc.lazyBuild {
				roots = []*Scope{lazy, scan}
				lazy.PreScopes = []*Scope{build}
			}
			c.enableLocalHiveRuntimeFilters([]int32{tag}, roots)
			require.False(t, reader.HiveRuntimeEnabled)
			require.Nil(t, b.RuntimeFilterSpec)
		})
	}
}
