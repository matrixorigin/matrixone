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

package ivfflat

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	ivfflatplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/plugin/plan"
	"github.com/stretchr/testify/require"
)

func advSpec(t *testing.T, nprobe uint32) *plan.IndexSearchScan {
	opts, err := ivfflatplan.EncodeScanOptions(ivfflatplan.ScanOptions{InitialProbeCount: nprobe})
	require.NoError(t, err)
	return &plan.IndexSearchScan{AlgoOptions: opts}
}

func TestIterativeSearchStartRound(t *testing.T) {
	p := IterativeSearch{}
	spec := advSpec(t, 2)
	req := searchplugin.Request{ResultLimit: 10, CandidateBudget: 15}

	// without a membership count the start is nprobe and the round requests the budget
	r := p.StartRound(spec, req, searchplugin.SearchStats{Lists: 100})
	require.Equal(t, searchplugin.Round{ITopK: 15, NProbe: 2}, r)

	// a membership count raises nprobe to lists·k/|S| times the safety factor
	r = p.StartRound(spec, req, searchplugin.SearchStats{Lists: 100, Members: 500})
	require.Equal(t, uint64(6), r.NProbe)

	// at most the lists, and at most max_nprobe
	r = p.StartRound(spec, req, searchplugin.SearchStats{Lists: 100, Members: 1})
	require.Equal(t, uint64(100), r.NProbe)
	req.MaxNprobe = 4
	r = p.StartRound(spec, req, searchplugin.SearchStats{Lists: 100, Members: 1})
	require.Equal(t, uint64(4), r.NProbe)

	// a missing scan option starts at one list
	r = p.StartRound(&plan.IndexSearchScan{}, searchplugin.Request{CandidateBudget: 3}, searchplugin.SearchStats{})
	require.Equal(t, searchplugin.Round{ITopK: 3, NProbe: 1}, r)
}

func TestIterativeSearchNextRound(t *testing.T) {
	p := IterativeSearch{}
	spec := advSpec(t, 2)
	req := searchplugin.Request{ResultLimit: 10, CandidateBudget: 10}
	prev := searchplugin.Round{ITopK: 10, NProbe: 2}

	// doubles the lists of the previous round
	next, more := p.NextRound(spec, req, searchplugin.SearchStats{Lists: 10, Probed: 2}, prev, 3)
	require.True(t, more)
	require.Equal(t, searchplugin.Round{ITopK: 10, NProbe: 4}, next)

	// at most the lists left
	next, more = p.NextRound(spec, req, searchplugin.SearchStats{Lists: 10, Probed: 6}, next, 3)
	require.True(t, more)
	require.Equal(t, uint64(4), next.NProbe)

	// stops at the candidate budget, at the member count, at the lists, at max_nprobe
	_, more = p.NextRound(spec, req, searchplugin.SearchStats{Lists: 10, Probed: 2}, prev, 10)
	require.False(t, more)
	_, more = p.NextRound(spec, req, searchplugin.SearchStats{Lists: 10, Probed: 2, Members: 3}, prev, 3)
	require.False(t, more)
	_, more = p.NextRound(spec, req, searchplugin.SearchStats{Lists: 10, Probed: 10}, prev, 3)
	require.False(t, more)
	capped := req
	capped.MaxNprobe = 3
	next, more = p.NextRound(spec, capped, searchplugin.SearchStats{Lists: 10, Probed: 2}, prev, 3)
	require.True(t, more)
	require.Equal(t, uint64(1), next.NProbe)
	_, more = p.NextRound(spec, capped, searchplugin.SearchStats{Lists: 10, Probed: 3}, next, 3)
	require.False(t, more)

	// unknown lists: max_nprobe alone caps, else the cursor ends the search
	next, more = p.NextRound(spec, req, searchplugin.SearchStats{Probed: 2}, prev, 3)
	require.True(t, more)
	require.Equal(t, uint64(4), next.NProbe)
	_, more = p.NextRound(spec, capped, searchplugin.SearchStats{Probed: 3}, prev, 3)
	require.False(t, more)

	// a round never probes more than maxRoundLists
	next, _ = p.NextRound(spec, req, searchplugin.SearchStats{Lists: 1 << 20, Probed: 4096}, searchplugin.Round{NProbe: 4096}, 0)
	require.Equal(t, uint64(maxRoundLists), next.NProbe)
}

func TestExactMembershipCount(t *testing.T) {
	n, err := exactMembershipCount(nil, 0, false)
	require.NoError(t, err)
	require.Zero(t, n)

	mp := mpool.MustNewZero()
	payload := func(typ types.Type, appendKeys func(*vector.Vector)) []byte {
		v := vector.NewVec(typ, mp)
		defer v.Free(mp)
		appendKeys(v)
		b, err := v.MarshalBinary()
		require.NoError(t, err)
		return b
	}
	ints := payload(types.T_int64.ToType(), func(v *vector.Vector) {
		require.NoError(t, vector.AppendFixedList(v, []int64{1, 2, 3}, nil, mp))
	})
	strs := payload(types.T_varchar.ToType(), func(v *vector.Vector) {
		require.NoError(t, vector.AppendBytes(v, []byte("a"), false, mp))
		require.NoError(t, vector.AppendBytes(v, []byte("b"), false, mp))
	})
	// exact sets count their keys; a bloom filter, as for string keys, counts none unless required
	exact, count := testutil.RuntimeMembership(t, ints)
	n, err = exactMembershipCount(exact, count, false)
	require.NoError(t, err)
	require.Equal(t, uint64(3), n)
	strBloom, count := testutil.RuntimeMembership(t, strs)
	n, err = exactMembershipCount(strBloom, count, false)
	require.NoError(t, err)
	require.Zero(t, n)
	v := vector.NewVec(types.T_int64.ToType(), mp)
	defer v.Free(mp)
	bloom, err := docfilter.NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, 2, 0, nil)
	require.NoError(t, err)
	defer bloom.Free()
	n, err = exactMembershipCount(bloom, 2, false)
	require.NoError(t, err)
	require.Zero(t, n)
	n, err = exactMembershipCount(bloom, 2, true)
	require.NoError(t, err)
	require.Equal(t, uint64(2), n)
}

func TestPlanReaderWidensMembership(t *testing.T) {
	single := &planSearchGeneration{parallelism: 1}
	parallel := &planSearchGeneration{parallelism: 2}
	for _, tc := range []struct {
		name       string
		member     bool
		partitions int32
		generation *planSearchGeneration
		widens     bool
	}{
		{"no membership", false, 0, nil, false},
		{"one reader", true, 0, nil, true},
		{"one reader of a generation", true, 1, single, true},
		{"local readers of a generation", true, 1, parallel, false},
		{"one partition", true, 2, nil, true},
		{"one partition of a generation", true, 2, single, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &planReader{generation: tc.generation}
			r.req.HasMembershipFilter = tc.member
			r.req.Identity.PartitionCount = tc.partitions
			require.Equal(t, tc.widens, r.widensMembership())
		})
	}
}

func TestPlanReaderSelectsMembership(t *testing.T) {
	for _, tc := range []struct {
		name    string
		filters int
		maxKeys int64
		count   uint64
		selects bool
	}{
		{"no key bound", 0, 0, 1 << 20, true},
		{"at the key bound", 0, 100, 100, true},
		{"above the key bound", 0, 100, 101, false},
		{"filters in the search", 1, 100, 101, true},
		{"never", 0, -1, 1, false},
		{"filters in the search, never", 1, -1, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &planReader{}
			r.opts.MembershipSelectKeys = tc.maxKeys
			r.req.HasMembershipFilter = true
			r.req.MembershipCount = tc.count
			r.req.PreFilters = make([]*plan.Expr, tc.filters)
			require.Equal(t, tc.selects, r.selectsMembership())
		})
	}
}
