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
	"bytes"
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/require"
)

func exactEntry(t *testing.T, v *vector.Vector) fileservice.IOEntry {
	t.Helper()
	payload, err := v.MarshalBinary()
	require.NoError(t, err)
	data := fileservice.NewBytes(append(EncodeIOEntryHeader(&IOEntryHeader{Type: IOET_ColData, Version: IOET_ColumnData_V2}), payload...))
	t.Cleanup(data.Release)
	return fileservice.IOEntry{CachedData: data}
}

func TestExactScanOwnsSelectedOutputAndReusesState(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
	typ := types.T_int64.ToType()
	src := vector.NewVec(typ, mp)
	t.Cleanup(func() { src.Free(mp) })
	require.NoError(t, vector.AppendFixedList(src, []int64{-2, -1, 0, 1, 2}, []bool{false, false, true, false, false}, mp))
	entry := exactEntry(t, src)
	before := bytes.Clone(entry.CachedData.Bytes())
	state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{{Column: 0, Type: typ, Op: ExactScanGE, Value: 0}, {Column: 0, Type: typ, Op: ExactScanLT, Value: 2}}))
	t.Cleanup(state.Close)
	dst := vector.NewVec(typ, mp)
	t.Cleanup(func() { dst.Free(mp) })
	for pass := 0; pass < 2; pass++ {
		dst.CleanOnlyData()
		stats, err := MaterializeExactScan(t.Context(), []fileservice.IOEntry{entry}, []types.Type{typ}, []*vector.Vector{dst}, rowsMask(t, []int64{0, 2, 3, 4}), state, nil, mp)
		require.NoError(t, err)
		require.True(t, stats.Applied)
		require.Equal(t, 4, stats.InputRows)
		require.Equal(t, 1, stats.OutputRows)
		require.Equal(t, []int64{1}, vector.MustFixedColNoTypeCheck[int64](dst))
		vector.MustFixedColNoTypeCheck[int64](dst)[0] = 99
		require.Equal(t, before, entry.CachedData.Bytes())
		for i := range state.views {
			require.Empty(t, state.views[i].GetData())
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	dst.CleanOnlyData()
	_, err := MaterializeExactScan(ctx, []fileservice.IOEntry{entry}, []types.Type{typ}, []*vector.Vector{dst}, nil, state, nil, mp)
	require.ErrorIs(t, err, context.Canceled)
	for i := range state.views {
		require.Empty(t, state.views[i].GetData())
	}
	dst.CleanOnlyData()
	_, err = MaterializeExactScan(t.Context(), []fileservice.IOEntry{entry}, []types.Type{typ}, []*vector.Vector{dst}, rowsMask(t, []int64{1, 5}), state, nil, mp)
	require.Error(t, err)
	require.Zero(t, dst.Length())
	state.Close()
	state.Close()
}

func TestExactScanScalarBoundariesAndConstants(t *testing.T) {
	for _, tc := range []struct {
		name   string
		typ    types.Type
		values []uint64
		bound  uint64
		op     ExactScanOp
		want   []uint64
	}{
		{"unsigned", types.T_uint64.ToType(), []uint64{0, 1 << 63, math.MaxUint64}, 1 << 63, ExactScanGE, []uint64{1 << 63, math.MaxUint64}},
		{"decimal", types.New(types.T_decimal64, 18, 2), []uint64{math.MaxUint64 - 4, 0, 5}, 0, ExactScanLT, []uint64{math.MaxUint64 - 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
			src := vector.NewVec(tc.typ, mp)
			t.Cleanup(func() { src.Free(mp) })
			require.NoError(t, vector.AppendFixedList(src, tc.values, nil, mp))
			entry := exactEntry(t, src)
			dst := vector.NewVec(tc.typ, mp)
			t.Cleanup(func() { dst.Free(mp) })
			state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{{Column: 0, Type: tc.typ, Op: tc.op, Value: tc.bound}}))
			t.Cleanup(state.Close)
			stats, err := MaterializeExactScan(t.Context(), []fileservice.IOEntry{entry}, []types.Type{tc.typ}, []*vector.Vector{dst}, nil, state, nil, mp)
			require.NoError(t, err)
			require.True(t, stats.Applied)
			require.Equal(t, tc.want, vector.MustFixedColNoTypeCheck[uint64](dst))
		})
	}
	for _, isNull := range []bool{false, true} {
		t.Run(map[bool]string{false: "constant_true", true: "constant_null"}[isNull], func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
			typ := types.T_int64.ToType()
			src, err := vector.NewConstFixed(typ, int64(7), 3, mp)
			require.NoError(t, err)
			if isNull {
				src.Free(mp)
				src = vector.NewConstNull(typ, 3, mp)
			}
			t.Cleanup(func() { src.Free(mp) })
			entry := exactEntry(t, src)
			dst := vector.NewVec(typ, mp)
			t.Cleanup(func() { dst.Free(mp) })
			state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{{Column: 0, Type: typ, Op: ExactScanEQ, Value: 7}}))
			t.Cleanup(state.Close)
			stats, err := MaterializeExactScan(t.Context(), []fileservice.IOEntry{entry}, []types.Type{typ}, []*vector.Vector{dst}, nil, state, nil, mp)
			require.NoError(t, err)
			require.True(t, stats.Applied)
			if isNull {
				require.Zero(t, dst.Length())
			} else {
				require.Equal(t, []int64{7, 7, 7}, vector.MustFixedColNoTypeCheck[int64](dst))
			}
		})
	}
}

func TestExactScanAllocationFailureClearsBorrowedViews(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
	registry, err := mpool.NewAllocationAccountRegistry(1, 8)
	require.NoError(t, err)
	account, err := registry.Open(1)
	require.NoError(t, err)
	t.Cleanup(func() {
		snap := account.Seal()
		require.Zero(t, snap.Used)
		require.Zero(t, registry.LiveAllocationMetadata())
		_, err := registry.Finalize(account)
		require.NoError(t, err)
	})
	view, err := mp.WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	typ := types.T_int64.ToType()
	src := vector.NewVec(typ, mp)
	t.Cleanup(func() { src.Free(mp) })
	require.NoError(t, vector.AppendFixedList(src, []int64{1, 2, 3}, nil, mp))
	entry := exactEntry(t, src)
	dst := vector.NewVec(typ, view)
	t.Cleanup(func() { dst.Free(view) })
	state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{{Column: 0, Type: typ, Op: ExactScanGE, Value: 2}}))
	t.Cleanup(state.Close)
	_, err = MaterializeExactScan(t.Context(), []fileservice.IOEntry{entry}, []types.Type{typ}, []*vector.Vector{dst}, nil, state, nil, view)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	for i := range state.views {
		require.Empty(t, state.views[i].GetData())
	}
	require.Zero(t, account.Snapshot().Used)
}

func TestExactScanPrimitiveTruthTables(t *testing.T) {
	for _, oid := range []types.T{types.T_int8, types.T_int16, types.T_int32, types.T_int64, types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_date, types.T_decimal64} {
		t.Run(oid.String(), func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
			typ := oid.ToType()
			src := vector.NewVec(typ, mp)
			payload := vector.NewVec(types.T_int32.ToType(), mp)
			t.Cleanup(func() { src.Free(mp); payload.Free(mp) })
			nulls := []bool{false, false, false, true}
			var err error
			bound := uint64(0)
			switch oid {
			case types.T_int8:
				err = vector.AppendFixedList(src, []int8{-1, 0, 1, 0}, nulls, mp)
			case types.T_int16:
				err = vector.AppendFixedList(src, []int16{-1, 0, 1, 0}, nulls, mp)
			case types.T_int32:
				err = vector.AppendFixedList(src, []int32{-1, 0, 1, 0}, nulls, mp)
			case types.T_int64:
				err = vector.AppendFixedList(src, []int64{-1, 0, 1, 0}, nulls, mp)
			case types.T_uint8:
				bound = 1
				err = vector.AppendFixedList(src, []uint8{0, 1, 2, 0}, nulls, mp)
			case types.T_uint16:
				bound = 1
				err = vector.AppendFixedList(src, []uint16{0, 1, 2, 0}, nulls, mp)
			case types.T_uint32:
				bound = 1
				err = vector.AppendFixedList(src, []uint32{0, 1, 2, 0}, nulls, mp)
			case types.T_uint64:
				bound = 1
				err = vector.AppendFixedList(src, []uint64{0, 1, 2, 0}, nulls, mp)
			case types.T_date:
				bound = 1
				err = vector.AppendFixedList(src, []types.Date{0, 1, 2, 0}, nulls, mp)
			case types.T_decimal64:
				err = vector.AppendFixedList(src, []types.Decimal64{types.Decimal64(math.MaxUint64), 0, 1, 0}, nulls, mp)
			}
			require.NoError(t, err)
			require.NoError(t, vector.AppendFixedList(payload, []int32{0, 1, 2, 3}, nil, mp))
			entries := []fileservice.IOEntry{exactEntry(t, src), exactEntry(t, payload)}
			for _, tc := range []struct {
				op   ExactScanOp
				want []int32
			}{
				{ExactScanEQ, []int32{1}}, {ExactScanNE, []int32{0, 2}},
				{ExactScanLT, []int32{0}}, {ExactScanLE, []int32{0, 1}},
				{ExactScanGT, []int32{2}}, {ExactScanGE, []int32{1, 2}},
			} {
				func() {
					state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{{Column: 0, Type: typ, Op: tc.op, Value: bound}}))
					defer state.Close()
					a, b := vector.NewVec(typ, mp), vector.NewVec(types.T_int32.ToType(), mp)
					defer a.Free(mp)
					defer b.Free(mp)
					stats, readErr := MaterializeExactScan(t.Context(), entries, []types.Type{typ, types.T_int32.ToType()}, []*vector.Vector{a, b}, nil, state, nil, mp)
					require.NoError(t, readErr)
					require.True(t, stats.Applied)
					require.Equal(t, tc.want, vector.MustFixedColNoTypeCheck[int32](b))
				}()
			}
		})
	}
}

func TestExactScanAllNoneAndMalformedSource(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
	typ := types.T_int64.ToType()
	src := vector.NewVec(typ, mp)
	t.Cleanup(func() { src.Free(mp) })
	require.NoError(t, vector.AppendFixedList(src, []int64{1, 2, 3}, nil, mp))
	entry := exactEntry(t, src)
	for _, bound := range []uint64{0, 4} {
		func() {
			state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{{Column: 0, Type: typ, Op: ExactScanGE, Value: bound}}))
			defer state.Close()
			dst := vector.NewVec(typ, mp)
			defer dst.Free(mp)
			stats, err := MaterializeExactScan(t.Context(), []fileservice.IOEntry{entry}, []types.Type{typ}, []*vector.Vector{dst}, nil, state, nil, mp)
			require.NoError(t, err)
			require.True(t, stats.Applied)
			if bound == 0 {
				require.Equal(t, []int64{1, 2, 3}, vector.MustFixedColNoTypeCheck[int64](dst))
			} else {
				require.Zero(t, dst.Length())
			}
		}()
	}
	state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{{Column: 0, Type: typ, Op: ExactScanGE}}))
	defer state.Close()
	dst := vector.NewVec(typ, mp)
	defer dst.Free(mp)
	for _, tc := range []struct {
		rows []int64
		want []int64
	}{
		// A bitmap selection is an ascending set: the former descending
		// {2,1,0} and duplicate {1,1,0} lists are their sets.
		{[]int64{0, 1, 2}, []int64{1, 2, 3}},
		{[]int64{0, 1}, []int64{1, 2}},
	} {
		dst.CleanOnlyData()
		_, readErr := MaterializeExactScan(t.Context(), []fileservice.IOEntry{entry}, []types.Type{typ}, []*vector.Vector{dst}, rowsMask(t, tc.rows), state, nil, mp)
		require.NoError(t, readErr)
		require.Equal(t, tc.want, vector.MustFixedColNoTypeCheck[int64](dst))
	}
	dst.CleanOnlyData()
	bad := fileservice.NewBytes([]byte{1})
	defer bad.Release()
	_, err := MaterializeExactScan(t.Context(), []fileservice.IOEntry{{CachedData: bad}}, []types.Type{typ}, []*vector.Vector{dst}, nil, state, nil, mp)
	require.Error(t, err)
	require.Zero(t, dst.Length())
	for i := range state.views {
		require.Empty(t, state.views[i].GetData())
	}
}

// The bitmap kernels agree with a row-by-row reference for every operator,
// with NULLs, an input selection, a partial last word and predicate chains.
// A dense result is published with the block's physical rows when the caller
// allows it; a sparse one, or one the caller cannot read selected, is
// compacted. Skipped columns stay empty.
func TestExactScanBitmapMatchesReference(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
	const n = 1000 // not a multiple of 64
	typ := types.T_int32.ToType()
	other := types.T_int64.ToType()
	values := make([]int32, n)
	nulls := make([]bool, n)
	wide := make([]int64, n)
	for i := range values {
		values[i] = int32((i * 7919) % 50)
		nulls[i] = i%97 == 13
		wide[i] = int64(i) * 10
	}
	src := vector.NewVec(typ, mp)
	t.Cleanup(func() { src.Free(mp) })
	require.NoError(t, vector.AppendFixedList(src, values, nulls, mp))
	src2 := vector.NewVec(other, mp)
	t.Cleanup(func() { src2.Free(mp) })
	require.NoError(t, vector.AppendFixedList(src2, wide, nil, mp))
	entries := []fileservice.IOEntry{exactEntry(t, src), exactEntry(t, src2)}
	typs := []types.Type{typ, other}

	pass := func(op ExactScanOp, v, bound int32) bool {
		switch op {
		case ExactScanEQ:
			return v == bound
		case ExactScanNE:
			return v != bound
		case ExactScanLT:
			return v < bound
		case ExactScanLE:
			return v <= bound
		case ExactScanGT:
			return v > bound
		}
		return v >= bound
	}
	var everyThird []int64
	for i := int64(0); i < n; i += 3 {
		everyThird = append(everyThird, i)
	}
	type pred struct {
		op    ExactScanOp
		bound int32
	}
	for _, chain := range [][]pred{
		{{ExactScanEQ, 7}}, {{ExactScanNE, 7}}, {{ExactScanLT, 20}}, {{ExactScanLE, 20}},
		{{ExactScanGT, 20}}, {{ExactScanGE, 20}}, {{ExactScanGE, 10}, {ExactScanLT, 30}},
		{{ExactScanNE, 49}, {ExactScanNE, 48}},
	} {
		for _, input := range [][]int64{nil, everyThird} {
			for _, out := range []*ExactScanOutput{nil, {Publish: true}, {Publish: true, Skip: []bool{true, false}}} {
				var predicates []ExactScanPredicate
				for _, p := range chain {
					predicates = append(predicates, ExactScanPredicate{Column: 0, Type: typ, Op: p.op, Value: uint64(int64(p.bound))})
				}
				var want []int64
				for i := 0; i < n; i++ {
					if nulls[i] || input != nil && i%3 != 0 {
						continue
					}
					keep := true
					for _, p := range chain {
						keep = keep && pass(p.op, values[i], p.bound)
					}
					if keep {
						want = append(want, int64(i))
					}
				}
				state := NewExactScanState(NewExactScanFilter(predicates))
				dsts := []*vector.Vector{vector.NewVec(typ, mp), vector.NewVec(other, mp)}
				var sel *bitmap.Bitmap
				if input != nil {
					sel = rowsMask(t, input)
				}
				stats, err := MaterializeExactScan(t.Context(), entries, typs, dsts, sel, state, out, mp)
				require.NoError(t, err)
				require.True(t, stats.Applied)
				require.Equal(t, len(want), stats.OutputRows)
				dense := len(want) == n || len(want)*100 > n*90
				published := out != nil && out.Publish && len(want) > 0 && dense
				require.Equal(t, published, stats.Published, "%v input=%v", chain, input != nil)
				var gotRows []int64
				if published {
					if len(want) == n {
						require.Nil(t, stats.Selection)
					} else {
						gotRows = bitmap.AppendRows(stats.Selection, gotRows)
						require.Equal(t, want, gotRows)
					}
					for c, dst := range dsts {
						if out.skips(c) {
							require.Zero(t, dst.Length())
							continue
						}
						require.Equal(t, n, dst.Length())
					}
					require.Equal(t, wide[n-1], vector.MustFixedColNoTypeCheck[int64](dsts[1])[n-1])
				} else {
					require.Equal(t, len(want), dsts[1].Length())
					for i, row := range want {
						require.Equal(t, wide[row], vector.MustFixedColNoTypeCheck[int64](dsts[1])[i])
					}
					if out.skips(0) {
						require.Zero(t, dsts[0].Length())
					} else {
						require.Equal(t, len(want), dsts[0].Length())
					}
				}
				for _, dst := range dsts {
					dst.Free(mp)
				}
				state.Close()
			}
		}
	}
}

// One state filters block after block, of other lengths and with another
// selection, and copies strings by its reused bitmap. No block may leave a row
// in a later one, change an earlier result, or write to the cache.
func TestExactScanStringsReuseState(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
	key, str := types.T_int32.ToType(), types.T_varchar.ToType()
	typs := []types.Type{key, str}
	state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{
		{Column: 0, Type: key, Op: ExactScanGE, Value: 10}, {Column: 0, Type: key, Op: ExactScanLE, Value: 29}}))
	t.Cleanup(state.Close)

	type result struct {
		dst  *vector.Vector
		want []string
	}
	lengths := []int{1000, 64, 8192, 1, 65, 1000}
	results := make([]result, 0, 2*len(lengths))
	verify := func(r result) {
		require.Equal(t, len(r.want), r.dst.Length())
		for i, w := range r.want {
			if w == "" {
				require.True(t, r.dst.IsNull(uint64(i)))
				continue
			}
			require.False(t, r.dst.IsNull(uint64(i)))
			require.Equal(t, w, r.dst.GetStringAt(i))
		}
	}
	for block, n := range lengths {
		for _, step := range []int{0, 3} { // 0: no deleted rows; 3: only every third row is left
			keys := vector.NewVec(key, mp)
			strs := vector.NewVec(str, mp)
			var input []int64
			var want []string
			for i := 0; i < n; i++ {
				k := int32((i*7919 + block*13) % 100)
				require.NoError(t, vector.AppendFixed(keys, k, false, mp))
				s := fmt.Sprintf("b%d-%d", block, i)
				if i%2 == 0 {
					s += strings.Repeat("x", 40+i%50)
				}
				null := i%11 == 5
				if null {
					s = ""
				}
				require.NoError(t, vector.AppendBytes(strs, []byte(s), null, mp))
				if step != 0 && i%step != 0 {
					continue
				}
				input = append(input, int64(i))
				if k >= 10 && k <= 29 {
					want = append(want, s)
				}
			}
			entries := []fileservice.IOEntry{exactEntry(t, keys), exactEntry(t, strs)}
			before := bytes.Clone(entries[1].CachedData.Bytes())
			var sel *bitmap.Bitmap
			if step != 0 {
				sel = rowsMask(t, input)
			}
			dsts := []*vector.Vector{vector.NewVec(key, mp), vector.NewVec(str, mp)}
			stats, err := MaterializeExactScan(t.Context(), entries, typs, dsts, sel, state, nil, mp)
			require.NoError(t, err)
			require.True(t, stats.Applied)
			require.Equal(t, before, entries[1].CachedData.Bytes())
			results = append(results, result{dst: dsts[1], want: want})
			for _, r := range results {
				verify(r)
			}
			dsts[0].Free(mp)
			keys.Free(mp)
			strs.Free(mp)
		}
	}
	for _, r := range results {
		r.dst.Free(mp)
	}
}

// TestExactKernelsMatchScalar checks every comparison kernel, word by word,
// against a per-row reference, at input densities on both sides of the
// sparse threshold, with many rows equal to the bound and a partial last
// word.
func TestExactKernelsMatchScalar(t *testing.T) {
	const n = 64*40 + 37
	values := make([]int32, n)
	for i := range values {
		values[i] = int32((i*7919 + i/3) % 9)
	}
	const bound = int32(4)
	kernels := []struct {
		name string
		f    func([]int32, int32, []uint64)
		ref  func(int32) bool
	}{
		{"EQ", andExactEQ[int32, int32], func(v int32) bool { return v == bound }},
		{"NE", andExactNE[int32, int32], func(v int32) bool { return v != bound }},
		{"LT", andExactLT[int32, int32], func(v int32) bool { return v < bound }},
		{"LE", andExactLE[int32, int32], func(v int32) bool { return v <= bound }},
		{"GT", andExactGT[int32, int32], func(v int32) bool { return v > bound }},
		{"GE", andExactGE[int32, int32], func(v int32) bool { return v >= bound }},
	}
	nw := (n + 63) / 64
	// Each word w keeps every row whose position in it is a multiple of
	// stride(w): from all 64 rows to one, so words land on both paths.
	strides := []int{1, 2, 3, 4, 5, 8, 13, 64}
	input := make([]uint64, nw)
	for i := 0; i < n; i++ {
		if (i%64)%strides[(i/64)%len(strides)] == 0 {
			input[i/64] |= 1 << uint(i%64)
		}
	}
	input[1] = 0
	for _, k := range kernels {
		words := append([]uint64(nil), input...)
		k.f(values, bound, words)
		for w := range words {
			var want uint64
			for r := w * 64; r < min(w*64+64, n); r++ {
				if input[w]&(1<<uint(r%64)) != 0 && k.ref(values[r]) {
					want |= 1 << uint(r%64)
				}
			}
			require.Equal(t, want, words[w], "%s word %d", k.name, w)
		}
	}
}
