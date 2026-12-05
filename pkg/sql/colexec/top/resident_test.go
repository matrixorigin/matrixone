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

package top

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestTopOrderedResidentDoesNotRequireSpillResources(t *testing.T) {
	for _, scenario := range []struct {
		name     string
		resource string
		window   uint64
	}{
		{name: "disk, large reclamation", resource: "disk", window: 1024},
		{name: "fd, large reclamation", resource: "fd", window: 1024},
		{name: "disk, bounded reclamation", resource: "disk", window: 320},
		{name: "fd, bounded reclamation", resource: "fd", window: 320},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			expr := newExpression(0)
			expr.Typ.Id = int32(types.T_varchar)
			tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_varchar.ToType()}, 2,
				[]*plan.OrderBySpec{{Expr: expr}})
			tc.arg.WithOrderedOutput()
			// Twelve improving keys cross this window; the two live winners fit.
			// Reclamation, not input-sized replacement history, must bound memory.
			tc.arg.ctr.residentByteLimit = scenario.window
			state := installTopTestAllocation(t, tc.arg, tc.proc, 4<<20)
			t.Cleanup(func() {
				if tc.arg.NumChildren() > 0 {
					tc.arg.GetChildren(0).Free(tc.proc, false, nil)
				}
				tc.arg.Free(tc.proc, false, nil)
				finalizeTopTestAllocation(t, tc.arg, state)
				tc.proc.Free()
				require.Zero(t, tc.proc.Mp().CurrNB())
			})
			if scenario.resource == "disk" {
				blocker, err := state.generation.ReserveSpillDisk(state.generation.SpillDiskCap())
				require.NoError(t, err)
				t.Cleanup(func() { blocker.Release() })
			} else {
				blocker, err := state.generation.ReserveSpillFD(state.generation.SpillFDCap())
				require.NoError(t, err)
				t.Cleanup(func() { blocker.Release() })
			}
			for range 2 {
				bat := batch.NewWithSize(1)
				bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), tc.proc.Mp())
				resetChildren(tc.arg, []*batch.Batch{bat})
				for next := 12; next > 0; next-- {
					key := next
					// Force the ordinary replacement path so this case continues
					// to exercise reclamation with spill resources unavailable.
					if next == 12 {
						key = 11
					} else if next == 11 {
						key = 12
					}
					value := fmt.Sprintf("%02d%s", key, bytes.Repeat([]byte("x"), 62))
					require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte(value), false, tc.proc.Mp()))
				}
				bat.SetRowCount(12)
				require.NoError(t, tc.arg.Prepare(tc.proc))
				result, err := vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
				require.NotNil(t, result.Batch)
				require.Equal(t, 2, result.Batch.RowCount())
				for row := range 2 {
					require.Equal(t, fmt.Sprintf("%02d%s", row+1, bytes.Repeat([]byte("x"), 62)),
						string(result.Batch.Vecs[0].GetBytesAt(row)))
				}
				require.False(t, tc.arg.ctr.spilling)
				require.Nil(t, tc.arg.ctr.spillFile)
				require.Zero(t, tc.arg.ctr.spillOffset)
				require.LessOrEqual(t, tc.arg.ctr.residentBytes, scenario.window)
				result, err = vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
				require.Nil(t, result.Batch)
				tc.arg.GetChildren(0).Free(tc.proc, false, nil)
				tc.arg.Reset(tc.proc, false, nil)
				require.Zero(t, state.account.Snapshot().Used)
			}
		})
	}
}

func TestTopResidentSkipsUnproductiveCompaction(t *testing.T) {
	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}, 10,
		[]*plan.OrderBySpec{{Expr: newExpression(0)}})
	tc.arg.ctr.residentByteLimit = 1200
	state := installTopTestAllocation(t, tc.arg, tc.proc, 4<<20)
	var runErr error
	t.Cleanup(func() {
		tc.arg.Free(tc.proc, runErr != nil, runErr)
		finalizeTopTestAllocation(t, tc.arg, state)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})
	require.NoError(t, tc.arg.Prepare(tc.proc))
	tc.arg.ctr.n = 2
	feed := func(key int64) error {
		bat := newNullableVarcharTopBatch(t, tc.proc, key, bytes.Repeat([]byte("x"), 64), false)
		defer bat.Clean(tc.proc.Mp())
		return tc.arg.ctr.build(tc.arg, bat, tc.proc, tc.arg.OpAnalyzer)
	}
	for key := int64(100); key < 110; key++ {
		require.NoError(t, feed(key))
	}
	require.NoError(t, feed(1))
	require.NoError(t, feed(2))
	require.False(t, tc.arg.ctr.spilling)
	// The next row still fits after compaction, but discarding the small
	// replacement history would copy more than twice the estimated history.
	runErr = feed(3)
	require.NoError(t, runErr)
	require.True(t, tc.arg.ctr.spilling)
	result := vm.NewCallResult()
	done, err := tc.arg.ctr.eval(tc.arg.ctr.limit, tc.arg.ctr.n, tc.proc, &result)
	runErr = err
	require.NoError(t, err)
	require.True(t, done)
	require.Equal(t, []int64{1, 2, 3, 100, 101, 102, 103, 104, 105, 106},
		vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0]))
}

func TestTopResidentCompactionFailure(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		sealed      bool
		diskBlocked bool
	}{
		{name: "capacity falls back to spill"},
		{name: "capacity and disk exhausted", diskBlocked: true},
		{name: "sealed account remains terminal", sealed: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			mp, err := mpool.NewMPool("top-compaction-fallback", 4<<20, mpool.NoFixed)
			require.NoError(t, err)
			t.Cleanup(func() { mpool.DeleteMPool(mp) })
			tc := newTestCase(t, mp, []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}, 2,
				[]*plan.OrderBySpec{{Expr: newExpression(0)}})
			tc.arg.ctr.residentByteLimit = 1400 << 10
			state := installTopTestAllocation(t, tc.arg, tc.proc, 64<<20)
			var runErr error
			t.Cleanup(func() {
				tc.arg.Free(tc.proc, runErr != nil, runErr)
				finalizeTopTestAllocation(t, tc.arg, state)
				tc.proc.Free()
				require.Zero(t, mp.CurrNB())
			})
			require.NoError(t, tc.arg.Prepare(tc.proc))
			tc.arg.ctr.n = 2
			feed := func(key int64) error {
				bat := newNullableVarcharTopBatch(t, tc.proc, key, bytes.Repeat([]byte{byte(key)}, 400<<10), false)
				defer bat.Clean(tc.proc.Mp())
				return tc.arg.ctr.build(tc.arg, bat, tc.proc, tc.arg.OpAnalyzer)
			}
			for _, key := range []int64{10, 11, 9} {
				require.NoError(t, feed(key))
			}
			require.False(t, tc.arg.ctr.spilling)
			if scenario.sealed {
				owner := tc.arg.ctr.bat
				state.account.Seal()
				runErr = feed(8)
				require.ErrorIs(t, runErr, mpool.ErrAllocationAccountSealed)
				require.Same(t, owner, tc.arg.ctr.bat)
				require.False(t, tc.arg.ctr.spilling)
				require.Zero(t, state.generation.SpillDiskUsed())
				require.Zero(t, state.generation.SpillFDUsed())
				return
			}

			// Leave enough room for spill keys and references but not for another copy
			// of the live payload during resident compaction.
			pool := tc.arg.ctr.bufMP
			free := pool.Cap() - pool.CurrNB()
			require.Greater(t, free, int64(256<<10))
			filler, err := pool.Alloc(int(free-(128<<10)), true)
			require.NoError(t, err)
			t.Cleanup(func() {
				if filler != nil {
					pool.Free(filler)
				}
			})
			owner, used := tc.arg.ctr.bat, pool.CurrNB()
			err = tc.arg.ctr.compactResident(tc.proc)
			require.True(t, mpool.IsRetryableAllocationCapacity(err), err)
			require.Same(t, owner, tc.arg.ctr.bat)
			require.Equal(t, used, pool.CurrNB())
			if scenario.diskBlocked {
				blocker, err := state.generation.ReserveSpillDisk(state.generation.SpillDiskCap())
				require.NoError(t, err)
				t.Cleanup(func() { blocker.Release() })
			}

			runErr = feed(8)
			if scenario.diskBlocked {
				require.ErrorIs(t, runErr, process.ErrExecutionResourceAdmission)
				require.Same(t, owner, tc.arg.ctr.bat)
				require.False(t, tc.arg.ctr.spilling)
				return
			}
			require.NoError(t, runErr)
			require.True(t, tc.arg.ctr.spilling)
			pool.Free(filler)
			filler = nil

			result := vm.NewCallResult()
			done, err := tc.arg.ctr.eval(tc.arg.ctr.limit, tc.arg.ctr.n, tc.proc, &result)
			runErr = err
			require.NoError(t, err)
			require.True(t, done)
			require.Equal(t, []int64{8, 9}, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0]))
			for row, key := range []byte{8, 9} {
				require.Equal(t, bytes.Repeat([]byte{key}, 400<<10), result.Batch.Vecs[1].GetBytesAt(row))
			}
		})
	}
}

func TestTopResidentMigrationFailureKeepsOwner(t *testing.T) {
	for _, failure := range []string{"cancel", "short write"} {
		t.Run(failure, func(t *testing.T) {
			tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}, 1, []*plan.OrderBySpec{{Expr: newExpression(0)}})
			state := installTopTestAllocation(t, tc.arg, tc.proc, 4<<20)
			require.NoError(t, tc.arg.Prepare(tc.proc))
			first := newNullableVarcharTopBatch(t, tc.proc, 1, bytes.Repeat([]byte("x"), 64), false)
			tc.arg.ctr.n = 2
			require.NoError(t, tc.arg.ctr.build(tc.arg, first, tc.proc, tc.arg.OpAnalyzer))
			owner := tc.arg.ctr.bat
			if failure == "cancel" {
				ctx, cancel := context.WithCancel(tc.proc.Ctx)
				tc.proc.Ctx = ctx
				cancel()
			} else {
				tc.arg.ctr.spillWriter = shortTopSpillWriter{}
			}
			err := tc.arg.ctr.startResidentSpill(tc.proc, tc.arg.OpAnalyzer)
			if failure == "cancel" {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.ErrorIs(t, err, io.ErrShortWrite)
			}
			require.Same(t, owner, tc.arg.ctr.bat)
			require.False(t, tc.arg.ctr.spilling)
			first.Clean(tc.proc.Mp())
			tc.arg.Free(tc.proc, true, err)
			finalizeTopTestAllocation(t, tc.arg, state)
			tc.proc.Free()
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
	}
}

func TestTopRejectedBatchesDoNotSpill(t *testing.T) {
	for _, ordered := range []bool{false, true} {
		t.Run(map[bool]string{false: "resident", true: "migrated ordered spill"}[ordered], func(t *testing.T) {
			tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}, 1, []*plan.OrderBySpec{{Expr: newExpression(0)}})
			tc.arg.OrderedOutput = ordered
			if ordered {
				tc.arg.ctr.residentByteLimit = 32
			}
			state := installTopTestAllocation(t, tc.arg, tc.proc, 4<<20)
			require.NoError(t, tc.arg.Prepare(tc.proc))
			first := newNullableVarcharTopBatch(t, tc.proc, 1, bytes.Repeat([]byte("x"), 64), false)
			tc.arg.ctr.n = 2
			require.NoError(t, tc.arg.ctr.build(tc.arg, first, tc.proc, tc.arg.OpAnalyzer))
			require.Equal(t, ordered, tc.arg.ctr.spilling)
			written := tc.arg.ctr.spillOffset
			for i := 0; i < 3; i++ {
				loser := newNullableVarcharTopBatch(t, tc.proc, 2, bytes.Repeat([]byte("y"), 64), false)
				require.NoError(t, tc.arg.ctr.build(tc.arg, loser, tc.proc, tc.arg.OpAnalyzer))
				loser.Clean(tc.proc.Mp())
				require.Equal(t, written, tc.arg.ctr.spillOffset)
			}
			if !ordered {
				require.Zero(t, written)
				require.Zero(t, state.generation.SpillFDUsed())
			}
			first.Clean(tc.proc.Mp())
			tc.arg.Free(tc.proc, false, nil)
			finalizeTopTestAllocation(t, tc.arg, state)
			tc.proc.Free()
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
	}
}

func TestTopResidentWinnerAdmission(t *testing.T) {
	testTopResidentWinnerAdmission(t, false)
}

func TestTopOrderedResidentWinnerAdmission(t *testing.T) {
	testTopResidentWinnerAdmission(t, true)
}

func testTopResidentWinnerAdmission(t *testing.T, ordered bool) {
	t.Helper()
	for _, scenario := range []struct {
		name   string
		limit  int64
		wideAt int
	}{
		{name: "replacement history compacts", limit: 3, wideAt: -1},
		{name: "migrate full heap mid batch", limit: 3, wideAt: 8},
		{name: "migrate partial heap mid batch", limit: 16, wideAt: 3},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}, scenario.limit, []*plan.OrderBySpec{{Expr: newExpression(0)}})
			tc.arg.OrderedOutput = ordered
			state := installTopTestAllocation(t, tc.arg, tc.proc, 4<<20)
			tc.arg.ctr.residentByteLimit = 4096
			for attempt := 0; attempt < 2; attempt++ {
				bat := batch.NewWithSize(2)
				bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), tc.proc.Mp())
				bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), tc.proc.Mp())
				for row := 0; row < 128; row++ {
					key := int64(128 - row)
					// Keep this input non-monotone so the test still exercises
					// replacement history, compaction, and spill admission.
					if row == 0 {
						key--
					} else if row == 1 {
						key++
					}
					size := 64
					if row == scenario.wideAt {
						size = 4096
					}
					require.NoError(t, vector.AppendFixed(bat.Vecs[0], key, false, tc.proc.Mp()))
					require.NoError(t, vector.AppendBytes(bat.Vecs[1], bytes.Repeat([]byte{byte(key)}, size), false, tc.proc.Mp()))
				}
				bat.SetRowCount(128)
				resetChildren(tc.arg, []*batch.Batch{bat})
				require.NoError(t, tc.arg.Prepare(tc.proc))
				var keys []int64
				for {
					result, err := vm.Exec(tc.arg, tc.proc)
					require.NoError(t, err)
					if result.Batch == nil {
						break
					}
					for row := 0; row < result.Batch.RowCount(); row++ {
						key := vector.GetFixedAtWithTypeCheck[int64](result.Batch.Vecs[0], row)
						keys = append(keys, key)
						require.Equal(t, bytes.Repeat([]byte{byte(key)}, 64), result.Batch.Vecs[1].GetBytesAt(row))
					}
				}
				require.Len(t, keys, int(scenario.limit))
				for i, key := range keys {
					require.Equal(t, int64(i+1), key)
				}
				if scenario.wideAt < 0 {
					require.Zero(t, tc.arg.ctr.spillOffset)
					require.LessOrEqual(t, tc.arg.ctr.residentBytes, uint64(4096))
				} else {
					require.Positive(t, tc.arg.ctr.spillOffset)
				}
				tc.arg.GetChildren(0).Free(tc.proc, false, nil)
				tc.arg.Reset(tc.proc, false, nil)
				require.Zero(t, state.account.Snapshot().Used)
				require.Zero(t, state.generation.SpillDiskUsed())
				require.Zero(t, state.generation.SpillFDUsed())
			}
			tc.arg.Free(tc.proc, false, nil)
			finalizeTopTestAllocation(t, tc.arg, state)
			tc.proc.Free()
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
	}
}

// Same workload as review 5127191041. Input setup/cleanup is not timed.
// Keep this a benchmark, not a million-row ordinary unit test.
func BenchmarkReviewSmallVarlenTop(b *testing.B) {
	benchmarkSmallVarlenTop(b, false)
}

func BenchmarkOrderedSmallVarlenTop(b *testing.B) {
	benchmarkSmallVarlenTop(b, true)
}

func benchmarkSmallVarlenTop(b *testing.B, ordered bool) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		tc := newTestCase(b, mpool.MustNewZero(), []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}, 1, []*plan.OrderBySpec{{Expr: newExpression(0)}})
		tc.arg.OrderedOutput = ordered
		bats := make([]*batch.Batch, 128)
		payload := bytes.Repeat([]byte("x"), 64)
		for k := range bats {
			bat := batch.NewWithSize(2)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), tc.proc.Mp())
			bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), tc.proc.Mp())
			for j := 0; j < 8192; j++ {
				require.NoError(b, vector.AppendFixed(bat.Vecs[0], int64(k*8192+j), false, tc.proc.Mp()))
				require.NoError(b, vector.AppendBytes(bat.Vecs[1], payload, false, tc.proc.Mp()))
			}
			bat.SetRowCount(8192)
			bats[k] = bat
		}
		resetChildren(tc.arg, bats)
		b.StartTimer()
		require.NoError(b, tc.arg.Prepare(tc.proc))
		result, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(b, err)
		require.NotNil(b, result.Batch)
		require.Equal(b, 1, result.Batch.RowCount())
		require.Equal(b, int64(0), vector.GetFixedAtWithTypeCheck[int64](result.Batch.Vecs[0], 0))
		b.StopTimer()
		b.ReportMetric(float64(tc.arg.ctr.spillOffset), "spill-bytes/op")
		tc.arg.Free(tc.proc, false, nil)
		tc.arg.GetChildren(0).Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(b, tc.proc.Mp().CurrNB())
	}
}
