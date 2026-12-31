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

package table_scan

import (
	"context"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

var witnessSpec = plan.WitnessPlan{Key: 0, Value: 1, Left: 2, Right: 3}

func witnessBatch(mp *mpool.MPool) *batch.Batch {
	return batch.NewWithTypes([]types.Type{types.T_int64.ToType(), types.T_int32.ToType(), types.T_int32.ToType(), types.T_int32.ToType()}, mp)
}

type witnessInput struct {
	engine.Reader
	rows   [][5]int64
	marked bool
}

func (m *witnessInput) LastReadHasKeyRuns() bool { return m.marked }
func (m *witnessInput) Close() error             { return nil }
func (m *witnessInput) Read(_ context.Context, _ []string, _ *pb.Expr, mp *mpool.MPool, b *batch.Batch) (bool, error) {
	if len(m.rows) == 0 {
		return true, nil
	}
	for _, a := range m.rows {
		if err := vector.AppendFixed(b.Vecs[0], a[0], a[4]&1 != 0, mp); err != nil {
			return false, err
		}
		for i := 1; i < 4; i++ {
			if err := vector.AppendFixed(b.Vecs[i], int32(a[i]), a[4]&(1<<i) != 0, mp); err != nil {
				return false, err
			}
		}
	}
	b.SetRowCount(len(m.rows))
	m.rows = nil
	return false, nil
}

func TestWitnessReaders(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	// 2 has a local duplicate pair and a witness with UNKNOWN predicate.
	// 3 has a conflicting late witness, 4 a witness on another lane.
	readers := []engine.Reader{
		&witnessInput{marked: true, rows: [][5]int64{{1, 1, 1, 0, 0}, {2, 3, 1, 0, 0}, {2, 3, 2, 0, 0}, {2, 5, 1, 0, 4}, {2, 6, 2, 0, 2}, {3, 1, 1, 0, 0}}},
		&witnessInput{marked: true, rows: [][5]int64{{3, 2, 2, 0, 0}, {4, 3, 1, 0, 0}}},
		&witnessInput{rows: [][5]int64{{4, 2, 0, 1, 0}, {1, 2, 1, 0, 1}, {5, 1, 1, 0, 0}}},
		&witnessInput{marked: true, rows: [][5]int64{{8, 1, 1, 0, 0}, {5, 2, 0, 1, 0}, {6, 1, 2, 0, 0}}},
	}
	WrapWitnessReaders(readers, witnessSpec, nil)
	var wg sync.WaitGroup
	bags := make([][][2]int64, len(readers))
	for i, r := range readers {
		wg.Go(func() {
			b := witnessBatch(mp)
			defer b.Clean(mp)
			defer r.Close()
			for {
				end, err := r.Read(t.Context(), []string{"k", "v", "x", "y"}, nil, mp, b)
				if err != nil {
					t.Error(err)
					return
				}
				if end {
					return
				}
				for j := range b.RowCount() {
					bags[i] = append(bags[i], [2]int64{vector.GetFixedAtNoTypeCheck[int64](b.Vecs[0], j), int64(vector.GetFixedAtNoTypeCheck[int32](b.Vecs[1], j))})
				}
			}
		})
	}
	wg.Wait()
	var got [][2]int64
	for _, bag := range bags {
		got = append(got, bag...)
	}
	require.ElementsMatch(t, [][2]int64{{2, 3}, {2, 3}, {4, 3}, {5, 1}}, got)
	require.Zero(t, mp.CurrNB())
}

func TestWitnessLargeEdges(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	b := witnessBatch(mp)
	defer b.Clean(mp)
	input := &witnessInput{marked: true}
	readers := []engine.Reader{input}
	WrapWitnessReaders(readers, witnessSpec, nil)
	r := readers[0].(*witnessReader)
	defer r.Close()
	read := func() bool {
		t.Helper()
		end, err := r.Read(t.Context(), []string{"k", "v", "x", "y"}, nil, mp, b)
		require.NoError(t, err)
		return end
	}
	for range 2 {
		input.rows = make([][5]int64, 8192)
		for i := range input.rows {
			input.rows[i] = [5]int64{1000000, 7, 1, 0, 0}
		}
		require.False(t, read())
		require.Zero(t, b.RowCount())
	}
	require.Len(t, r.set.rows, 2)
	require.Equal(t, initialWitnessRows, cap(r.set.rows))
	// A different value with UNKNOWN predicate completes the first group.
	// The next group has a conflict inside a single boundary run.
	input.rows = [][5]int64{{1000000, 4, 1, 0, 4}, {2000000, 5, 1, 0, 0}, {2000000, 6, 1, 0, 0}}
	require.False(t, read())
	input.rows = [][5]int64{{2000000, 5, 1, 0, 0}}
	require.False(t, read())
	for range 2 {
		require.False(t, read())
		require.Equal(t, 8192, b.RowCount())
		for j := range b.RowCount() {
			if r.key.read(b.Vecs[0], j) != 1000000 || r.value.read(b.Vecs[1], j) != 7 {
				t.Fatal("wrong boundary winner")
			}
		}
	}
	require.True(t, read())
}

func TestWitnessSpill(t *testing.T) {
	require.LessOrEqual(t, (initialWitnessRows+maxWitnessRows)*len(types.EncodeSlice([]witnessRow{{}})), WitnessSortBytes)
	ctx := t.Context()
	fs, err := fileservice.NewLocalFS(ctx, defines.LocalFileServiceName, t.TempDir(), fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	proc := testutil.NewProcess(t, testutil.WithFileService(fs))
	mp := proc.Mp()
	b := witnessBatch(mp)
	defer b.Clean(mp)
	input := &witnessInput{}
	readers := []engine.Reader{input}
	WrapWitnessReaders(readers, witnessSpec, proc)
	r := readers[0].(*witnessReader)
	defer r.Close()
	read := func(ctx context.Context) (bool, error) { return r.Read(ctx, []string{"k", "v", "x", "y"}, nil, mp, b) }
	// Interleaved keys. All rows are deferred. A different witness for
	// each key occurs only in the final run. Only one passes the filter.
	a := make([][5]int64, 8192)
	for i := range a {
		a[i] = [5]int64{int64(i % 2), -5, 2, 1, 0}
	}
	blocks := 2*maxWitnessRows/len(a) + 1
	for range blocks {
		input.rows = a
		end, err := read(ctx)
		require.NoError(t, err)
		require.False(t, end)
		require.Zero(t, b.RowCount())
	}
	require.Len(t, r.set.runs, 2)
	require.Equal(t, int64(blocks*len(a)), r.deferred)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = read(canceled)
	require.ErrorIs(t, err, context.Canceled)
	input.rows = [][5]int64{{0, 9, 0, 1, 0}, {1, 9, 2, 1, 0}}
	_, err = read(ctx)
	require.NoError(t, err)
	count := 0
	for {
		end, err := read(ctx)
		require.NoError(t, err)
		if end {
			break
		}
		for j := range b.RowCount() {
			if vector.GetFixedAtNoTypeCheck[int64](b.Vecs[0], j) != 0 || vector.GetFixedAtNoTypeCheck[int32](b.Vecs[1], j) != -5 {
				t.Fatal("wrong spilled key or value")
			}
			count++
		}
	}
	require.Equal(t, blocks*len(a)/2, count)
	f := r.set.file
	require.NoError(t, r.Close())
	_, err = f.Stat()
	require.Error(t, err)
}

func TestWitnessWidths(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	for _, typ := range []types.T{types.T_int16, types.T_int32, types.T_int64, types.T_uint16, types.T_uint32, types.T_uint64} {
		t.Run(typ.String(), func(t *testing.T) {
			b := batch.NewWithTypes([]types.Type{typ.ToType(), typ.ToType(), types.T_int32.ToType(), types.T_int32.ToType()}, mp)
			defer b.Clean(mp)
			r := witnessReader{spec: witnessSpec, set: &witnessSet{rows: make([]witnessRow, 0, 5)}}
			require.NoError(t, r.bind(t.Context(), b))
			keys := []int64{-1, 0, 0, 1, 1}
			if typ == types.T_uint16 || typ == types.T_uint32 || typ == types.T_uint64 {
				keys = []int64{0, 1, 1, -1, -1}
			}
			for i, k := range keys {
				require.NoError(t, r.key.append(b.Vecs[0], k, mp))
				val := int64(-1)
				if i%2 == 0 {
					val = 1
				}
				require.NoError(t, r.value.append(b.Vecs[1], val, mp))
				require.NoError(t, vector.AppendFixed(b.Vecs[2], int32(i%2), false, mp))
				require.NoError(t, vector.AppendFixed(b.Vecs[3], int32(0), false, mp))
			}
			b.SetRowCount(5)

			require.NoError(t, r.classify(t.Context(), b, true))
			require.Equal(t, []int64{1}, r.selected)
			require.NoError(t, r.set.startMerge(t.Context()))
			expected, expectedValue := r.key.read(b.Vecs[0], 3), r.value.read(b.Vecs[1], 3)
			b.CleanOnlyData()
			end, err := r.emit(t.Context(), b, mp)
			require.NoError(t, err)
			require.False(t, end)
			require.Equal(t, 1, b.RowCount())
			require.Equal(t, expected, r.key.read(b.Vecs[0], 0))
			require.Equal(t, expectedValue, r.value.read(b.Vecs[1], 0))
		})
	}
}

func TestWitnessSpillOwnership(t *testing.T) {
	for _, mode := range []string{"unstarted", "spill disk", "spill file descriptor"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			fs, err := fileservice.NewLocalFS(ctx, defines.LocalFileServiceName, t.TempDir(), fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })
			proc := testutil.NewProcess(t, testutil.WithFileService(fs))
			budget, err := process.NewExecutionResourceBudget(64<<20, 64<<20)
			require.NoError(t, err)
			disk := uint64(1024)
			if mode == "spill disk" {
				disk = 1
			}
			require.NoError(t, budget.SetSpillCaps(disk, 1))
			g, err := budget.OpenGeneration(1)
			require.NoError(t, err)
			defer g.Close()
			require.NoError(t, proc.SetExecutionResourceBudgetForTesting(g))
			if mode == "spill file descriptor" {
				fd, err := g.ReserveSpillFD(1)
				require.NoError(t, err)
				defer fd.Release()
			}
			before := g.SpillFDUsed()
			readers := []engine.Reader{&witnessInput{}, &witnessInput{}}
			cleanup := WrapWitnessReaders(readers, witnessSpec, proc)
			defer cleanup()
			s := readers[0].(*witnessReader).set
			s.rows = []witnessRow{{key: 1}}
			err = s.flush(ctx)
			if mode == "unstarted" {
				require.NoError(t, err)
				require.Positive(t, g.SpillDiskUsed())
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrOOM), "%v", err)
				require.ErrorContains(t, err, mode)
			}
			f := s.file
			require.NoError(t, readers[0].Close())
			// The second lane never enters RunWithReader.
			cleanup()
			if f != nil {
				_, err = f.Stat()
				require.Error(t, err)
			}
			require.Equal(t, before, g.SpillFDUsed())
			require.Zero(t, g.SpillDiskUsed())
			require.Nil(t, s.rows)
		})
	}
}

func TestWitnessReusesRunBounds(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	b := witnessBatch(mp)
	defer b.Clean(mp)
	input := &witnessInput{marked: true}
	readers := []engine.Reader{input}
	WrapWitnessReaders(readers, witnessSpec, nil)
	r := readers[0].(*witnessReader)
	defer r.Close()
	// Only the first and last keys in each block must wait for reconciliation.
	// Reuse a full scratch slice, then cross its capacity.
	const total = 129 + 129 + 513
	want := make([]int64, 0, total)
	got := make([]int64, 0, total)
	next := int64(0)
	for _, groups := range []int{129, 129, 513, 0} {
		for range groups {
			input.rows = append(input.rows, [5]int64{next, 1, 1, 0, 0}, [5]int64{next, 2, 0, 0, 0})
			want = append(want, next)
			next++
		}
		end, err := r.Read(t.Context(), []string{"k", "v", "x", "y"}, nil, mp, b)
		require.NoError(t, err)
		require.False(t, end)
		if groups > 0 {
			require.Equal(t, groups-2, b.RowCount())
		}
		got = append(got, vector.MustFixedColNoTypeCheck[int64](b.Vecs[0])...)
	}
	require.ElementsMatch(t, want, got)
}
