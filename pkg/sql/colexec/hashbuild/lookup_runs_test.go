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

package hashbuild

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func newLookupBuild(t testing.TB, limit uint64) (*HashBuild, *process.Process) {
	t.Helper()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	reg, err := mpool.NewAllocationAccountRegistry(1, 512)
	require.NoError(t, err)
	account, err := reg.Open(limit)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _, err := reg.CompleteTerminal(account)
		require.NoError(t, err)
		require.Zero(t, proc.Mp().CurrNB())
	})
	op := &HashBuild{NeedHashMap: true, NeedAllocateSels: true, NeedBatches: true}
	require.NoError(t, op.SetAllocationAccount(account))
	hb := &op.ctr.hashmapBuilder
	t.Cleanup(func() {
		hb.Free(proc)
		require.NoError(t, op.ClearAllocationAccount(account))
		require.Zero(t, account.Snapshot().Used)
	})
	typ := types.T_int64.ToType()
	require.NoError(t, hb.Prepare([]*plan.Expr{newExpr(0, typ)}, -1, -1, nil, proc))
	op.SetFullLookup(true)
	return op, proc
}

func copyLookupRunBatch(t testing.TB, hb *HashmapBuilder, proc *process.Process, keys []int64, nullRow int, encoded bool) {
	t.Helper()
	mp := proc.Mp()
	input := batch.NewWithSize(1)
	defer input.Clean(mp)
	typ := types.T_int64.ToType()
	dst := vector.NewVec(typ, mp)
	input.SetVector(0, dst)
	src := dst
	if encoded {
		src = vector.NewVec(typ, mp)
		defer src.Free(mp)
	}
	require.NoError(t, vector.AppendFixedList(src, keys, nil, mp))
	if nullRow >= 0 {
		src.GetNulls().Add(uint64(nullRow))
	}
	if encoded {
		ok, err := vector.EncodeDict(dst, src, mp)
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, dst.IsDict())
	}
	input.SetRowCount(len(keys))
	require.NoError(t, hb.CopyBuildBatch(input, proc))
}

func lookupRunInput(t testing.TB, keys []int64, nullRow int, limit uint64) (*HashBuild, *process.Process) {
	t.Helper()
	op, proc := newLookupBuild(t, limit)
	hb := &op.ctr.hashmapBuilder
	copyLookupRunBatch(t, hb, proc, keys, nullRow, false)
	hb.InputBatchRowCount = len(keys)
	return op, proc
}

func publishLookupMap(t *testing.T, keys []int64, encoded, full bool) *message.JoinMap {
	t.Helper()
	op, proc := newLookupBuild(t, 16<<20)
	op.SetFullLookup(full)
	op.JoinMapTag, op.JoinMapRefCnt = 1, 1
	proc.SetMessageBoard(message.NewMessageBoard())
	hb := &op.ctr.hashmapBuilder
	for start := 0; start < len(keys); start += colexec.DefaultBatchSize {
		rows := keys[start:min(start+colexec.DefaultBatchSize, len(keys))]
		copyLookupRunBatch(t, hb, proc, rows, -1, encoded)
	}
	// Both CloneTo (whole batches) and appendBatchRange (tail)
	// copy the logical rows into flat destinations via UnionBatch.
	for _, b := range hb.Batches.Buf {
		require.False(t, b.Vecs[0].IsDict())
		require.False(t, b.Vecs[0].IsConst())
	}
	hb.InputBatchRowCount = hb.Batches.RowCount()
	require.NoError(t, hb.BuildHashmap(false, true, false, proc))
	require.NoError(t, op.sendJoinMap(proc))
	ctx, cancel := context.WithTimeout(proc.Ctx, time.Minute)
	defer cancel()
	result, err := message.ReceiveJoinMapResult(op.JoinMapTag, false, 0, proc.GetMessageBoard(), ctx)
	jm := result.JoinMap()
	if jm != nil {
		t.Cleanup(jm.Free)
	}
	require.NoError(t, err)
	require.True(t, result.IsSuccess())
	require.NotNil(t, jm)
	return jm
}

func TestLookupRunPublishedMap(t *testing.T) {
	const size = colexec.DefaultBatchSize
	// Key 7 returns twice. Both 7 and -1 span a retained batch boundary.
	keys := make([]int64, hashmap.HashMapSizeThreshHold+512)
	for i := range keys {
		switch {
		case i >= size-128 && i < size+128:
			keys[i] = -1
		case i >= 2*size+128 && i < 3*size:
			keys[i] = 42
		default:
			keys[i] = 7
		}
	}
	for _, tc := range []struct {
		name string
		keys []int64
		dict bool
	}{
		{"recurring", keys, false},
		{"dictionary", keys, true},
		{"one group", make([]int64, len(keys)), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := publishLookupMap(t, tc.keys, tc.dict, false)
			got := publishLookupMap(t, tc.keys, tc.dict, true)
			require.Equal(t, int64(len(tc.keys)), want.GetRowCount())
			require.Equal(t, want.GetRowCount(), got.GetRowCount())
			require.Equal(t, want.HasNullKey(), got.HasNullKey())
			require.Equal(t, want.GetGroupCount(), got.GetGroupCount())
			for k := range want.GetGroupCount() {
				require.Equal(t, want.GetSels(k), got.GetSels(k))
			}
		})
	}
}

func TestLookupRuns(t *testing.T) {
	const n = hashmap.HashMapSizeThreshHold + 7
	for _, tc := range []struct {
		name    string
		key     func(int) int64
		nullRow int
	}{
		{"recurring", func(i int) int64 { return int64(i/37%9) - 4 }, -1},
		{"shuffled", func(i int) int64 { return int64(i * 73 % 211) }, -1},
		{"late fragmentation", func(i int) int64 {
			if i < 3*n/4 || i > n-512 {
				return 0
			}
			return int64(i % 3)
		}, -1},
		{"late null", func(i int) int64 { return int64(i / 37) }, n - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys := make([]int64, n)
			groups := make(map[int64]int)
			var want [][]int32
			for i := range keys {
				key := tc.key(i)
				keys[i] = key
				if i == tc.nullRow {
					continue
				}
				if _, ok := groups[key]; !ok {
					groups[key] = len(want)
					want = append(want, nil)
				}
				g := groups[key]
				want[g] = append(want[g], int32(i))
			}
			op, proc := lookupRunInput(t, keys, tc.nullRow, 16<<20)
			hb := &op.ctr.hashmapBuilder
			require.NoError(t, hb.BuildHashmap(false, true, false, proc))
			jm := hb.GetJoinMap(proc.Mp())
			if jm != nil {
				jm.IncRef(1)
				defer jm.Free()
			}
			require.NotNil(t, jm)
			hb.Reset(proc, false)
			require.False(t, hb.fullLookup)
			require.Equal(t, uint64(len(want)), jm.GetGroupCount())
			for i, rows := range want {
				require.Equal(t, rows, jm.GetSels(uint64(i)))
			}
		})
	}
}

func TestLookupRunBudget(t *testing.T) {
	keys := make([]int64, hashmap.HashMapSizeThreshHold)
	for i := range keys {
		keys[i] = int64(i / 16 % 2)
	}
	// Thousands of runs but only two distinct keys. The directory should
	// cost the same as for two long runs, and the row index less than the
	// ordinary temporary pairs plus final selections.
	build := func(limit uint64, full bool) (uint64, int64, error) {
		op, proc := lookupRunInput(t, keys, -1, limit)
		op.SetFullLookup(full)
		hb := &op.ctr.hashmapBuilder
		err := hb.BuildHashmap(false, true, false, proc)
		peak := hb.mapAllocationAccount.Snapshot().Peak
		if err != nil {
			return peak, 0, err
		}
		return peak, hb.IntHashMap.Size(), nil
	}
	peak, size, err := build(16<<20, true)
	require.NoError(t, err)
	ordinary, _, err := build(16<<20, false)
	require.NoError(t, err)
	require.Less(t, peak, ordinary)
	_, _, err = build(peak-1, true)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	for i := range keys {
		keys[i] = int64(i / (len(keys) / 2))
	}
	_, short, err := build(peak, true)
	require.NoError(t, err)
	require.Equal(t, short, size)
}

type cancelLookupInsert struct {
	hashmap.Iterator
	cancel context.CancelFunc
	after  int
	calls  int
}

func (it *cancelLookupInsert) Insert(start, count int, vecs []*vector.Vector) ([]uint64, []int64, error) {
	vals, z, err := it.Iterator.Insert(start, count, vecs)
	it.calls++
	if it.calls == it.after {
		it.cancel()
	}
	return vals, z, err
}

func TestLookupRunCancel(t *testing.T) {
	const n = hashmap.HashMapSizeThreshHold
	for _, tc := range []struct {
		name  string
		runs  int
		after int
	}{
		{"before dense allocation", 256, 256},
		{"one run left", 257, 256},
		{"before resize", 513, 512},
		{"before resize with recurring key", 514, 513},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys := make([]int64, n)
			// 512 distinct keys fill the initial table. An extra run of
			// key zero moves the next resize off the 256-run boundary.
			if tc.after >= 512 {
				for i := 8192; i < 16384; i++ {
					keys[i] = int64(max(1, (i-8192)/16))
				}
				if tc.runs == 514 {
					keys[8192] = 0
				}
				for i := 16384; i < n; i++ {
					keys[i] = 512
				}
			} else {
				for i := range keys {
					keys[i] = int64(i / (n / 256))
				}
				keys[n-1] = int64(tc.runs - 1)
			}
			// Enough room for the initial directory and runs but not
			// for the final 128 KiB row array.
			op, proc := lookupRunInput(t, keys, -1, n*8+(96<<10))
			hb := &op.ctr.hashmapBuilder
			var err error
			hb.IntHashMap, err = hashmap.NewIntHashMapWithAllocation(false, proc.Mp(), hb.mapAllocation)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(proc.Ctx)
			defer cancel()
			proc.Ctx = ctx
			itr := &cancelLookupInsert{Iterator: hb.IntHashMap.NewIterator(), cancel: cancel, after: tc.after}
			_, err = hb.buildLookupRuns(proc, itr)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, tc.after, itr.calls)
			require.Equal(t, uint64(min(tc.after, 512)), hb.GetGroupCount())
			require.Zero(t, hb.Sels.Size())
		})
	}
}
