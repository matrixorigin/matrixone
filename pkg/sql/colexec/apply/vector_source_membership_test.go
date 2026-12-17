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

package apply

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

const membershipTestAlgo = "apply_membership_test"

// membershipSearches records the requests the test plugin's searches receive.
var membershipSearches []searchplugin.Request

type membershipTestPlugin struct{ indexplugin.AlgoPlugin }

func (membershipTestPlugin) Algo() string               { return membershipTestAlgo }
func (membershipTestPlugin) Search() searchplugin.Hooks { return membershipTestHooks{} }

type membershipTestHooks struct{}

func (membershipTestHooks) NewReader(_ *process.Process, _ *plan.IndexSearchScan, req searchplugin.Request) (engine.Reader, error) {
	membershipSearches = append(membershipSearches, req)
	return &scriptedVectorReader{values: []int64{1}}, nil
}

// Registered from init(): indexplugin.Register panics on a duplicate algo.
func init() {
	ivf, ok := indexplugin.Get("ivfflat")
	if !ok {
		panic("ivfflat index plugin is not registered")
	}
	indexplugin.Register(membershipTestPlugin{ivf})
}

func membershipSourceForTest(t *testing.T, proc *process.Process, required bool, rows int) *vectorSource {
	spec := vectorSourceSpec()
	spec.Index.IndexAlgo = membershipTestAlgo
	source := NewVectorSource(spec, []string{"pkid"}, []types.Type{types.T_int64.ToType()}).(*vectorSource)
	source.membershipSpec = &plan.RuntimeFilterSpec{Tag: 41, UseMembershipFilter: true, MustApply: required,
		Expr: plan2.GetColExpr(plan.Type{Id: int32(types.T_int64)}, 1, 0)}
	require.NoError(t, source.ApplyPrepare(proc))
	in := batch.NewWithSize(0)
	in.SetRowCount(rows)
	require.NoError(t, source.ApplyArgsEval(in, proc))
	return source
}

func exactMembershipForTest(t *testing.T, proc *process.Process, keys []int64) (docfilter.MembershipFilter, uint64) {
	v := testutil.MakeInt64Vector(keys, nil, proc.Mp())
	defer v.Free(proc.Mp())
	data, err := v.MarshalBinary()
	require.NoError(t, err)
	return testutil.RuntimeMembership(t, data)
}

// TestVectorSourceSharesMembershipAcrossRows checks that every provider row's search
// borrows the one membership received for the generation, which the source releases
// when the generation ends.
func TestVectorSourceSharesMembershipAcrossRows(t *testing.T) {
	proc := testutil.NewProc(t)
	board := message.NewMessageBoard()
	proc.SetMessageBoard(board)
	filter, count := exactMembershipForTest(t, proc, []int64{2, 4, 6})
	msg := message.RuntimeFilterMessage{Tag: 41, Typ: message.RuntimeFilter_MEMBERSHIP,
		Filter: filter, KeyType: types.T_int64, Card: int32(count)}
	msg.SetMemoryRelease(filter.Free)
	message.SendMessage(msg, board)
	membershipSearches = nil
	source := membershipSourceForTest(t, proc, true, 2)
	t.Cleanup(func() { proc.Free() })

	for row := range 2 {
		require.NoError(t, source.ApplyStart(row, proc, nil))
		require.NoError(t, source.ApplyEnd(proc))
	}
	require.Len(t, membershipSearches, 2)
	for _, req := range membershipSearches {
		require.True(t, req.HasMembershipFilter)
		require.True(t, req.MembershipFilterRequired)
		require.False(t, req.MembershipFilterPassed)
		require.Equal(t, uint64(3), req.MembershipCount)
		require.Same(t, membershipSearches[0].MembershipFilter, req.MembershipFilter, "received once per generation")
	}

	received := source.membership.Filter
	board.Reset()
	require.True(t, received.Valid(), "the source holds its own reference")
	source.Reset(proc, false, nil)
	require.False(t, received.Valid(), "the generation's end releases it")
	require.Nil(t, source.membership.Filter)
	source.Free(proc, false, nil)
}

// TestVectorSourceDroppedMembershipSearchesNothing checks that a producer proving the key
// set empty makes every row's search empty without reaching the index.
func TestVectorSourceDroppedMembershipSearchesNothing(t *testing.T) {
	proc := testutil.NewProc(t)
	board := message.NewMessageBoard()
	defer board.Reset()
	proc.SetMessageBoard(board)
	message.SendMessage(message.RuntimeFilterMessage{Tag: 41, Typ: message.RuntimeFilter_DROP}, board)
	membershipSearches = nil
	source := membershipSourceForTest(t, proc, true, 1)
	t.Cleanup(func() {
		source.Free(proc, false, nil)
		proc.Free()
	})

	require.NoError(t, source.ApplyStart(0, proc, nil))
	_, empty := source.reader.(*readutil.EmptyReader)
	require.True(t, empty)
	require.Empty(t, membershipSearches)
}

// TestVectorSourceRequiredMembershipMissing checks that a required membership the
// producer did not publish fails the row's search.
func TestVectorSourceRequiredMembershipMissing(t *testing.T) {
	proc := testutil.NewProc(t)
	board := message.NewMessageBoard()
	defer board.Reset()
	proc.SetMessageBoard(board)
	message.SendMessage(message.RuntimeFilterMessage{Tag: 41, Typ: message.RuntimeFilter_PASS}, board)
	membershipSearches = nil
	source := membershipSourceForTest(t, proc, true, 1)
	t.Cleanup(func() {
		source.Free(proc, false, nil)
		proc.Free()
	})

	require.Error(t, source.ApplyStart(0, proc, nil))
	require.Empty(t, membershipSearches)
}
