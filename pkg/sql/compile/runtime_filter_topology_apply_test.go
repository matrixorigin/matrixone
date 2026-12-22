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
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/apply"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

// TestRequiredApplyMembershipTopology checks the topology of a required membership whose
// consumers are APPLY vector searches: one complete non-shuffle producer, every consumer
// an APPLY on its CN reading its message board.
func TestRequiredApplyMembershipTopology(t *testing.T) {
	const tag int32 = 23
	proc := testutil.NewProcess(t)
	proc.SetMessageBoard(message.NewMessageBoard())
	local := engine.Node{Id: "a", Addr: "a:6001"}

	applyScope := func(cn engine.Node) *Scope {
		op := apply.NewArgument()
		op.MembershipSpec = &plan.RuntimeFilterSpec{Tag: tag, UseMembershipFilter: true, MustApply: true}
		t.Cleanup(op.Release)
		return &Scope{NodeInfo: cn, Proc: proc.NewNoContextChildProc(0), RootOp: op}
	}
	producerScope := func(cn engine.Node) *Scope {
		producer, build := makeRuntimeFilterProducerScope(tag, cn)
		build.RuntimeFilterSpec.MustApply, build.RuntimeFilterSpec.UseMembershipFilter = true, true
		t.Cleanup(build.Release)
		producer.Proc = proc.NewNoContextChildProc(0)
		return producer
	}
	check := func(roots ...*Scope) error {
		return requiredIVFTopologyError(tag, collectRuntimeFilterTopology(roots, []int32{tag}), roots)
	}

	consumer, producer := applyScope(local), producerScope(local)
	consumer.PreScopes = []*Scope{producer}
	require.NoError(t, check(consumer))

	second := applyScope(local)
	second.PreScopes = []*Scope{consumer}
	require.NoError(t, check(second), "parallel APPLY consumers share the one producer")

	extra := producerScope(local)
	consumer.PreScopes = []*Scope{producer, extra}
	require.Error(t, check(consumer), "two producers")
	consumer.PreScopes = []*Scope{producer}

	producer.RootOp.(*hashbuild.HashBuild).IsShuffle = true
	require.Error(t, check(consumer), "a shuffle producer builds a partial set")
	producer.RootOp.(*hashbuild.HashBuild).IsShuffle = false

	remote := applyScope(engine.Node{Id: "b", Addr: "b:6001"})
	remote.PreScopes = []*Scope{consumer}
	require.Error(t, check(remote), "an APPLY on another CN cannot receive the membership")

	other := applyScope(local)
	other.Proc = testutil.NewProcess(t)
	other.Proc.SetMessageBoard(message.NewMessageBoard())
	other.PreScopes = []*Scope{consumer}
	require.Error(t, check(other), "an APPLY on another message board")

	scan := makeRuntimeFilterConsumerScope(tag, local)
	scan.Proc = proc.NewNoContextChildProc(0)
	scan.PreScopes = []*Scope{consumer}
	require.Error(t, check(scan), "an APPLY and a scan cannot share one required membership")
}
