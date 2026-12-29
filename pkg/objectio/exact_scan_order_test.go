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

package objectio

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/require"
)

func TestExactScanRangeOrder(t *testing.T) {
	var order exactRangeOrder
	// Synthetic elapsed times keep the decision independent of the clock.
	run := func(a, b [4]time.Duration, want bool) {
		t.Helper()
		for i, swapped := range []bool{false, true, true, false, false, true, true, false} {
			reverse, measure := order.next(8192)
			require.True(t, measure)
			require.Equal(t, swapped, reverse)
			elapsed := a[i/2]
			if reverse {
				elapsed = b[i/2]
			}
			order.observe(reverse, elapsed)
		}
		for range 56 {
			reverse, measure := order.next(8192)
			require.False(t, measure)
			require.Equal(t, want, reverse)
		}
	}
	base := [4]time.Duration{100, 100, 100, 100}
	run(base, [4]time.Duration{1, 99, 100, 100}, false)
	run(base, [4]time.Duration{89, 89, 89, 1000}, true)
	run(base, [4]time.Duration{90, 90, 90, 90}, false)
	run(base, [4]time.Duration{0, 20, 20, 20}, false)
	run(base, base, false)
	run(base, [4]time.Duration{20, 20, 20, 20}, true)
	for range 3 {
		reverse, _ := order.next(8192)
		order.observe(reverse, 1)
	}
	// Do not mix measurements across sizes or restart early, even
	// when the old size returns. The next full cycle can adapt again.
	for i := range 61 {
		reverse, measure := order.next(4096 + i%2*4096)
		require.False(t, reverse)
		require.False(t, measure)
	}
	require.Zero(t, order)
	run(base, [4]time.Duration{20, 20, 20, 20}, true)
	order = exactRangeOrder{rows: 8192, round: 8, reverse: true}
	for range 56 {
		reverse, measure := order.next(4096)
		require.False(t, reverse)
		require.False(t, measure)
	}
	for i := range 64 {
		reverse, measure := order.next(4096 + i%2*4096)
		require.False(t, reverse)
		require.Equal(t, i == 0, measure)
		if measure {
			order.observe(reverse, 1)
		}
	}
	run(base, base, false)
}

func TestExactScanRangeOrderOwnership(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
	const n = 8192
	decimal, date, id := types.New(types.T_decimal64, 15, 2), types.T_date.ToType(), types.T_int64.ToType()
	newVec := func(typ types.Type) *vector.Vector {
		v := vector.NewVec(typ, mp)
		t.Cleanup(func() { v.Free(mp) })
		return v
	}
	discount, shipdate, rows := newVec(decimal), newVec(date), newVec(id)
	var want []int64
	for i := range n {
		require.NoError(t, vector.AppendFixed(discount, types.Decimal64(i%11), i%107 == 0, mp))
		require.NoError(t, vector.AppendFixed(shipdate, types.Date(i%101), i%113 == 0, mp))
		require.NoError(t, vector.AppendFixed(rows, int64(i), false, mp))
		if i%11 >= 5 && i%11 <= 7 && i%107 != 0 && i%101 < 15 && i%113 != 0 && i < 7200 {
			want = append(want, int64(i))
		}
	}
	coded := newVec(decimal)
	ok, err := vector.EncodeDict(coded, discount, mp)
	require.NoError(t, err)
	require.True(t, ok)
	cols := []*vector.Vector{coded, shipdate, rows}
	// In this order the date bounds start out separated by another step.
	predicates := []ExactScanPredicate{
		{Type: decimal, Op: ExactScanGE, Value: 5},
		{Type: decimal, Op: ExactScanLE, Value: 7},
		{Column: 1, Type: date, Op: ExactScanLT, Value: 15},
		{Column: 2, Type: id, Op: ExactScanLT, Value: 7200},
		{Column: 1, Type: date, Op: ExactScanGE},
	}
	f := NewExactScanFilter(predicates)
	require.Len(t, f.steps, 3)
	state, peer := NewExactScanState(f), NewExactScanState(f)
	t.Cleanup(state.Close)
	t.Cleanup(peer.Close)
	state.order = exactRangeOrder{rows: n, round: 8, reverse: true}
	var visited []int
	column := func(i int) *vector.Vector { visited = append(visited, i); return cols[i] }
	require.True(t, tryExactRangeFirst(f.steps, column))
	// An ineligible block must not inherit the swapped order, or count
	// against the next sample. Observe the last three column accesses.
	check := func(mask *bitmap.Bitmap, size int, swapped bool) {
		t.Helper()
		visited = nil
		before := state.order
		kept, count := state.selectRowsOf(column, mask, size)
		list := []int{0, 1, 2}
		if swapped {
			list = []int{1, 0, 2}
			before.round++
		}
		require.Equal(t, list, visited[len(visited)-3:])
		require.Equal(t, before, state.order)
		found := 0
		for _, i := range want {
			if i < int64(size) && (mask == nil || mask.Contains(uint64(i))) {
				require.True(t, kept.Contains(uint64(i)))
				found++
			}
		}
		require.Equal(t, found, count)
	}
	check(nil, n, exactSIMD32[int32]())
	check(nil, 4095, false)
	var mask bitmap.Bitmap
	defer mask.Free()
	require.NoError(t, mask.InitWithSize(n, mp))
	mask.AddRange(0, n)
	check(&mask, n, false)
	mask.RemoveRange(28, n-50)
	check(&mask, n, false)
	cols[0] = discount
	check(nil, n, false)
	cols[0] = coded
	require.False(t, tryExactRangeFirst([]exactStep{f.steps[1], f.steps[0]}, column))
	require.False(t, tryExactRangeFirst(f.steps[1:], column))
	require.False(t, tryExactRangeFirst([]exactStep{f.steps[0], f.steps[0]}, column))
	codedDate := newVec(date)
	ok, err = vector.EncodeDict(codedDate, shipdate, mp)
	require.NoError(t, err)
	require.True(t, ok)
	cols[1] = codedDate
	require.False(t, tryExactRangeFirst(f.steps, column))
	check(nil, n, false)
	constant := vector.NewConstNull(date, n, mp)
	t.Cleanup(func() { constant.Free(mp) })
	cols[1] = constant
	require.False(t, tryExactRangeFirst(f.steps, column))
	cols[1] = shipdate
	impossible := slices.Clone(predicates)
	impossible[0].Value = 9
	require.False(t, tryExactRangeFirst(NewExactScanFilter(impossible).steps, column))

	entries := []fileservice.IOEntry{exactEntry(t, coded), exactEntry(t, shipdate), exactEntry(t, rows)}
	original := slices.Clone(entries[0].CachedData.Bytes())
	dst := []*vector.Vector{newVec(decimal), newVec(date), newVec(id)}
	typs := []types.Type{decimal, date, id}
	for range 3 {
		for _, v := range dst {
			v.CleanOnlyData()
		}
		stats, err := MaterializeExactScan(t.Context(), entries, typs, dst, nil, peer, nil, mp)
		require.NoError(t, err)
		require.True(t, stats.Applied)
		require.Equal(t, want, vector.MustFixedColNoTypeCheck[int64](dst[2]))
		require.Equal(t, original, entries[0].CachedData.Bytes())
		for i := range peer.views {
			require.Empty(t, peer.views[i].GetData())
		}
	}
	if exactSIMD32[int32]() {
		require.Equal(t, uint8(3), peer.order.round)
	} else {
		require.Zero(t, peer.order)
	}
	previous := peer.order
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = MaterializeExactScan(ctx, entries, typs, dst, nil, peer, nil, mp)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, previous, peer.order)
	require.Equal(t, NewExactScanFilter(predicates), f)
	peer.Close()
	require.Zero(t, peer.order)
	check(nil, n, exactSIMD32[int32]())
}
