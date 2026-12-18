// Copyright 2023 Matrix Origin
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

package incrservice

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/RoaringBitmap/roaring/v2/roaring64"

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/constraints"
)

func TestNewColumnCache(t *testing.T) {
	defer leaktest.AfterTest(t)()
	runColumnCacheTests(
		t,
		100,
		1,
		func(
			ctx context.Context,
			c *columnCache) {
			c.Lock()
			defer c.Unlock()
			require.NoError(t, c.waitPrevAllocatingLocked(ctx))
			assert.Equal(t, 100, c.ranges.left())
		},
	)
}

func TestColumnCacheAllocate(t *testing.T) {
	defer leaktest.AfterTest(t)()
	runColumnCacheTests(
		t,
		100,
		1,
		func(
			ctx context.Context,
			c *columnCache) {
			c.Lock()
			require.NoError(t, c.waitPrevAllocatingLocked(ctx))
			require.NoError(t, c.allocateLocked(ctx, 0, 200, 0, nil))
			c.Unlock()

			c.Lock()
			defer c.Unlock()
			assert.Equal(t, 300, c.ranges.left())
		},
	)
	t.Run("manual ID in a committed refill", func(t *testing.T) {
		ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		vec := vector.NewVec(types.T_int8.ToType())
		defer vec.Free(mp)
		require.NoError(t, vector.AppendFixed[int8](vec, 50, false, mp))
		require.NoError(t, vector.AppendFixed[int8](vec, 0, true, mp))

		alloc := &countingAllocator{asyncErr: context.DeadlineExceeded}
		col := newColumnCache("", AutoColumn{ColName: "id", Step: 1}, Config{CountPerAllocate: 10000}, true, alloc)
		ts := timestamp.Timestamp{PhysicalTime: 42}
		col.pending = &pendingAllocation{
			CommitVisibilityError: &executor.CommitVisibilityError{CommitTS: ts, Err: context.Canceled},
			from:                  50,
			to:                    10050,
			wait: func(_ context.Context, at timestamp.Timestamp) (timestamp.Timestamp, error) {
				require.Equal(t, ts, at)
				return at, nil
			},
		}
		id, err := col.insertAutoValues(ctx, 0, vec, 2, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(51), id)
		require.Equal(t, []int8{50, 51}, vector.MustFixedColWithTypeCheck[int8](vec))
		require.Zero(t, alloc.asyncCalls.Load())
	})
}

func TestColumnCacheInsert(t *testing.T) {
	defer leaktest.AfterTest(t)()
	runColumnCacheTests(
		t,
		100,
		1,
		func(
			ctx context.Context,
			c *columnCache) {
			c.Lock()
			require.NoError(t, c.waitPrevAllocatingLocked(ctx))
			require.NoError(t, c.allocateLocked(ctx, 0, 200, 0, nil))
			c.Unlock()

			c.Lock()
			defer c.Unlock()
			assert.Equal(t, 300, c.ranges.left())
		},
	)
}

func TestInsertInt8(t *testing.T) {
	fillValues := []int8{1, 2, 3, 4, 5, 6, 7, 8}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[int8](
		t,
		8,
		8,
		newTestVector[int8](8, types.New(types.T_int8, 0, 0), nil, nil),
		newTestVector(8, types.New(types.T_int8, 0, 0), fillValues, fillRows),
	)
}

func TestInsertInt8WithManual(t *testing.T) {
	manualValues := []int8{6, 9}
	manualRows := []int{0, 1}

	fillValues := []int8{6, 9, 10, 11, 12, 13, 14, 15}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[int8](
		t,
		8,
		15,
		newTestVector(8, types.New(types.T_int8, 0, 0), manualValues, manualRows),
		newTestVector(8, types.New(types.T_int8, 0, 0), fillValues, fillRows),
	)
}

func TestInsertInt16(t *testing.T) {
	fillValues := []int16{1, 2, 3, 4, 5, 6, 7, 8}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[int16](
		t,
		8,
		8,
		newTestVector[int16](8, types.New(types.T_int16, 0, 0), nil, nil),
		newTestVector(8, types.New(types.T_int16, 0, 0), fillValues, fillRows),
	)
}

func TestInsertInt16WithManual(t *testing.T) {
	manualValues := []int16{6, 9}
	manualRows := []int{0, 1}

	fillValues := []int16{6, 9, 10, 11, 12, 13, 14, 15}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[int16](
		t,
		8,
		15,
		newTestVector(8, types.New(types.T_int16, 0, 0), manualValues, manualRows),
		newTestVector(8, types.New(types.T_int16, 0, 0), fillValues, fillRows),
	)
}

func TestInsertInt32(t *testing.T) {
	fillValues := []int32{1, 2, 3, 4, 5, 6, 7, 8}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[int32](
		t,
		8,
		8,
		newTestVector[int32](8, types.New(types.T_int32, 0, 0), nil, nil),
		newTestVector(8, types.New(types.T_int32, 0, 0), fillValues, fillRows),
	)
}

func TestInsertInt32WithManual(t *testing.T) {
	manualValues := []int32{6, 9}
	manualRows := []int{0, 1}

	fillValues := []int32{6, 9, 10, 11, 12, 13, 14, 15}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[int32](
		t,
		8,
		15,
		newTestVector(8, types.New(types.T_int32, 0, 0), manualValues, manualRows),
		newTestVector(8, types.New(types.T_int32, 0, 0), fillValues, fillRows),
	)
}

func TestInsertInt64(t *testing.T) {
	fillValues := []int64{1, 2, 3, 4, 5, 6, 7, 8}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[int64](
		t,
		8,
		8,
		newTestVector[int64](8, types.New(types.T_int64, 0, 0), nil, nil),
		newTestVector(8, types.New(types.T_int64, 0, 0), fillValues, fillRows),
	)
}

func TestInsertInt64WithManual(t *testing.T) {
	manualValues := []int64{6, 9}
	manualRows := []int{0, 1}

	fillValues := []int64{6, 9, 10, 11, 12, 13, 14, 15}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[int64](
		t,
		8,
		15,
		newTestVector(8, types.New(types.T_int64, 0, 0), manualValues, manualRows),
		newTestVector(8, types.New(types.T_int64, 0, 0), fillValues, fillRows),
	)
}

func TestInsertUint8(t *testing.T) {
	fillValues := []uint8{1, 2, 3, 4, 5, 6, 7, 8}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[uint8](
		t,
		8,
		8,
		newTestVector[uint8](8, types.New(types.T_uint8, 0, 0), nil, nil),
		newTestVector(8, types.New(types.T_uint8, 0, 0), fillValues, fillRows),
	)
}

func TestInsertUint8WithManual(t *testing.T) {
	manualValues := []uint8{6, 9}
	manualRows := []int{0, 1}

	fillValues := []uint8{6, 9, 10, 11, 12, 13, 14, 15}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[uint8](
		t,
		8,
		15,
		newTestVector(8, types.New(types.T_uint8, 0, 0), manualValues, manualRows),
		newTestVector(8, types.New(types.T_uint8, 0, 0), fillValues, fillRows),
	)
}

func TestInsertUint16(t *testing.T) {
	fillValues := []uint16{1, 2, 3, 4, 5, 6, 7, 8}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[uint16](
		t,
		8,
		8,
		newTestVector[uint16](8, types.New(types.T_uint16, 0, 0), nil, nil),
		newTestVector(8, types.New(types.T_uint16, 0, 0), fillValues, fillRows),
	)
}

func TestInsertUint16WithManual(t *testing.T) {
	manualValues := []uint16{6, 9}
	manualRows := []int{0, 1}

	fillValues := []uint16{6, 9, 10, 11, 12, 13, 14, 15}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[uint16](
		t,
		8,
		15,
		newTestVector(8, types.New(types.T_uint16, 0, 0), manualValues, manualRows),
		newTestVector(8, types.New(types.T_uint16, 0, 0), fillValues, fillRows),
	)
}

func TestInsertUint32(t *testing.T) {
	fillValues := []uint32{1, 2, 3, 4, 5, 6, 7, 8}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[uint32](
		t,
		8,
		8,
		newTestVector[uint32](8, types.New(types.T_uint32, 0, 0), nil, nil),
		newTestVector(8, types.New(types.T_uint32, 0, 0), fillValues, fillRows),
	)
}

func TestInsertUint32WithManual(t *testing.T) {
	manualValues := []uint32{6, 9}
	manualRows := []int{0, 1}

	fillValues := []uint32{6, 9, 10, 11, 12, 13, 14, 15}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[uint32](
		t,
		8,
		15,
		newTestVector(8, types.New(types.T_uint32, 0, 0), manualValues, manualRows),
		newTestVector(8, types.New(types.T_uint32, 0, 0), fillValues, fillRows),
	)
}

func TestInsertUint64(t *testing.T) {
	fillValues := []uint64{1, 2, 3, 4, 5, 6, 7, 8}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[uint64](
		t,
		8,
		8,
		newTestVector[uint64](8, types.New(types.T_uint64, 0, 0), nil, nil),
		newTestVector(8, types.New(types.T_uint64, 0, 0), fillValues, fillRows),
	)
}

func TestInsertUint64WithManual(t *testing.T) {
	manualValues := []uint64{6, 9}
	manualRows := []int{0, 1}

	fillValues := []uint64{6, 9, 10, 11, 12, 13, 14, 15}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[uint64](
		t,
		8,
		15,
		newTestVector(8, types.New(types.T_uint64, 0, 0), manualValues, manualRows),
		newTestVector(8, types.New(types.T_uint64, 0, 0), fillValues, fillRows),
	)
}

func TestInsertWithManualMixed(t *testing.T) {
	manualValues := []uint64{3, 6}
	manualRows := []int{1, 3}

	fillValues := []uint64{1, 3, 4, 6, 7, 8, 9, 10}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[uint64](
		t,
		8,
		10,
		newTestVector(8, types.New(types.T_uint64, 0, 0), manualValues, manualRows),
		newTestVector(8, types.New(types.T_uint64, 0, 0), fillValues, fillRows),
	)
}

func TestLastInsertValueWithNoAutoInserted(t *testing.T) {
	manualValues := []uint64{1, 2, 3, 4, 5, 6, 7, 8}
	manualRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	testColumnCacheInsert[uint64](
		t,
		8,
		0,
		newTestVector(8, types.New(types.T_uint64, 0, 0), manualValues, manualRows),
		newTestVector(8, types.New(types.T_uint64, 0, 0), manualValues, manualRows),
	)
}

func TestOverflow(t *testing.T) {
	runColumnCacheTests(
		t,
		1,
		1,
		func(
			ctx context.Context,
			cc *columnCache) {
			persist, err := cc.excludeManualValues(ctx, roaring64.BitmapOf(math.MaxUint64), &ranges{step: 1})
			require.NoError(t, err)
			require.True(t, persist)
			require.NoError(t, cc.persistManualValue(ctx, 0, math.MaxUint64, nil))
			require.True(t, cc.overflow)

			require.NoError(t,
				cc.applyAutoValues(
					ctx,
					0,
					1,
					nil,
					func(i int) bool { return false },
					func(i int, u uint64) error {
						require.Equal(t, uint64(0), u)
						return nil
					},
					nil))
		},
	)
}

func TestOverflowWithInit(t *testing.T) {
	runColumnCacheTestsWithInitOffset(
		t,
		1,
		1,
		math.MaxUint64,
		func(
			ctx context.Context,
			cc *columnCache) {
			require.True(t, cc.overflow)

			require.NoError(t,
				cc.applyAutoValues(
					ctx,
					0,
					1,
					nil,
					func(i int) bool { return false },
					func(i int, u uint64) error {
						require.Equal(t, uint64(0), u)
						return nil
					},
					nil))
		},
	)
}

func TestMergeAllocate(t *testing.T) {
	total := 3600000
	goroutines := 60
	batch := 6000
	rowsPerGoroutine := total / goroutines
	var added atomic.Uint64
	capacity := 10000
	runColumnCacheTests(
		t,
		capacity,
		1,
		func(
			ctx context.Context,
			cc *columnCache) {
			var wg sync.WaitGroup
			for i := 0; i < goroutines; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					n := rowsPerGoroutine / batch
					for i := 0; i < n; i++ {
						cc.applyAutoValues(
							ctx,
							0,
							batch,
							nil,
							func(i int) bool { return false },
							func(i int, u uint64) error {
								added.Add(1)
								return nil
							},
							nil)
					}
				}()
			}

			wg.Wait()
			assert.Equal(t, uint64(total), added.Load())
			assert.True(t, cc.allocateCount.Load() < 360)
		},
	)
}

func TestIssue9840(t *testing.T) {
	fillValues := []uint64{1, 2, 3, 4, 5, 6, 7, 8}
	fillRows := []int{0, 1, 2, 3, 4, 5, 6, 7}
	input := newTestVector[uint64](8, types.New(types.T_uint64, 0, 0), nil, nil)
	// index 0 is manual, others is null, but index 1 has a invalid value
	vector.SetFixedAtWithTypeCheck[uint64](input, 0, 1)
	vector.SetFixedAtWithTypeCheck[uint64](input, 1, 5)
	input.GetNulls().Del(0)
	testColumnCacheInsert[uint64](
		t,
		8,
		8,
		input,
		newTestVector(8, types.New(types.T_uint64, 0, 0), fillValues, fillRows),
	)
}

func testColumnCacheInsert[T constraints.Integer](
	t *testing.T,
	rows int,
	expectLastInsertValue uint64,
	input *vector.Vector,
	expect *vector.Vector) {
	runColumnCacheTests(
		t,
		10,
		1,
		func(
			ctx context.Context,
			c *columnCache) {
			lastInsertValue, err := c.insertAutoValues(ctx, 0, input, rows, nil)
			require.NoError(t, err)
			assert.Equal(t, expectLastInsertValue, lastInsertValue)
			assert.Equal(t,
				vector.MustFixedColWithTypeCheck[T](expect),
				vector.MustFixedColWithTypeCheck[T](input))
		},
	)
}

func newTestVector[T constraints.Integer](
	rows int,
	vecType types.Type,
	fillValues []T,
	fillRows []int) *vector.Vector {
	fillMap := make(map[int]T)
	for i, v := range fillRows {
		fillMap[v] = fillValues[i]
	}

	vec := vector.NewVec(vecType)
	for i := 0; i < rows; i++ {
		if v, ok := fillMap[i]; ok {
			vector.AppendFixed(vec, v, false, mpool.MustNew("test"))
		} else {
			vector.AppendFixed[T](vec, 0, true, mpool.MustNew("test"))
		}
	}
	return vec
}

func runColumnCacheTests(
	t *testing.T,
	capacity int,
	step int,
	fn func(context.Context, *columnCache),
) {
	runColumnCacheTestsWithInitOffset(
		t,
		capacity,
		step,
		0,
		fn)
}

func runColumnCacheTestsWithInitOffset(
	t *testing.T,
	capacity int,
	step int,
	offset uint64,
	fn func(context.Context, *columnCache),
) {
	sid := ""
	runtime.RunTest(
		sid,
		func(rt runtime.Runtime) {
			defer leaktest.AfterTest(t)()
			runAllocatorTests(
				t,
				func(a valueAllocator) {
					ctx, cancel := context.WithCancel(defines.AttachAccountId(context.Background(), catalog.System_Account))
					defer cancel()
					col := AutoColumn{
						ColName: "k1",
						Offset:  offset,
						Step:    uint64(step),
					}
					a.(*allocator).store.Create(
						ctx,
						0,
						[]AutoColumn{col},
						nil)
					cc := newColumnCache(sid, col, Config{CountPerAllocate: capacity}, true, a)
					require.NoError(t, cc.reserve(ctx, 0, nil))
					fn(ctx, cc)
				},
			)
		},
	)

}

// TestOldestAllocateAtFollowsConsumableRange verifies that conflict detection
// starts at the allocation timestamp of the range that can still issue values.
// A newer prefetched range must not hide manual inserts that can conflict with
// values remaining in an older range.
func TestOldestAllocateAtFollowsConsumableRange(t *testing.T) {
	defer leaktest.AfterTest(t)()

	sid := ""
	runtime.RunTest(
		sid,
		func(rt runtime.Runtime) {
			col := AutoColumn{
				ColName: "test_col",
				TableID: 100,
				Offset:  0,
				Step:    1,
			}
			cc := &columnCache{
				logger:     getLogger(sid),
				col:        col,
				cfg:        Config{CountPerAllocate: 100},
				ranges:     &ranges{step: 1, values: make([]uint64, 0, 1)},
				committed:  true,
				allocation: newAllocationAttempt(),
			}

			ts1 := timestamp.Timestamp{PhysicalTime: 1000, LogicalTime: 1}
			cc.applyAllocateLocked(1, 4, ts1, nil)
			assert.Equal(t, ts1, cc.ranges.oldestAllocateAt())

			cc.allocation = newAllocationAttempt()
			ts2 := timestamp.Timestamp{PhysicalTime: 2000, LogicalTime: 2}
			cc.applyAllocateLocked(4, 7, ts2, nil)

			assert.Equal(t, ts1, cc.ranges.oldestAllocateAt(),
				"prefetch must retain the timestamp of the range still issuing values")
			assert.Equal(t, uint64(1), cc.ranges.next())
			assert.Equal(t, uint64(2), cc.ranges.next())
			assert.Equal(t, uint64(3), cc.ranges.next())
			assert.Equal(t, ts2, cc.ranges.oldestAllocateAt(),
				"timestamp should advance after the older range is exhausted")
		},
	)
}

// TestLastAllocateAtEmptyInitial verifies that an empty allocation timestamp
// remains a safe zero timestamp and the first valid allocation is exposed.
func TestLastAllocateAtEmptyInitial(t *testing.T) {
	defer leaktest.AfterTest(t)()

	sid := ""
	runtime.RunTest(
		sid,
		func(rt runtime.Runtime) {
			col := AutoColumn{
				ColName: "test_col",
				TableID: 100,
				Offset:  0,
				Step:    1,
			}
			cc := &columnCache{
				logger:     getLogger(sid),
				col:        col,
				cfg:        Config{CountPerAllocate: 100},
				ranges:     &ranges{step: 1, values: make([]uint64, 0, 1)},
				committed:  true,
				allocation: newAllocationAttempt(),
			}

			// Verify initial state
			assert.True(t, cc.ranges.oldestAllocateAt().IsEmpty(), "Initial allocation timestamp should be empty")

			// First allocation should expose its timestamp.
			ts1 := timestamp.Timestamp{PhysicalTime: 1000, LogicalTime: 1}
			cc.applyAllocateLocked(1, 100, ts1, nil)
			assert.Equal(t, ts1, cc.ranges.oldestAllocateAt())
			assert.False(t, cc.ranges.oldestAllocateAt().IsEmpty())
		},
	)
}

func TestTerminalValueRetainsAllocateTimestamp(t *testing.T) {
	ts := timestamp.Timestamp{PhysicalTime: 1000, LogicalTime: 1}
	cc := &columnCache{
		col:        AutoColumn{Step: 1},
		ranges:     &ranges{step: 1},
		allocation: newAllocationAttempt(),
	}

	cc.applyAllocateLocked(math.MaxUint64, 0, ts, nil)

	require.True(t, cc.terminal)
	require.Equal(t, uint64(math.MaxUint64), cc.terminalValue)
	require.Equal(t, ts, cc.oldestAllocateAtLocked())
}

func TestWrappedAllocationPreservesAllTerminalValues(t *testing.T) {
	cc := &columnCache{
		col:        AutoColumn{Step: 1},
		ranges:     &ranges{step: 1},
		allocation: newAllocationAttempt(),
	}

	cc.applyAllocateLocked(math.MaxUint64-1, 0, timestamp.Timestamp{}, nil)

	require.Equal(t, uint64(math.MaxUint64-1), cc.ranges.next())
	require.True(t, cc.terminal)
	require.Equal(t, uint64(math.MaxUint64), cc.terminalValue)
}

func TestManualFloorClipsConcurrentRefill(t *testing.T) {
	t.Run("overlapping block", testManualFloorOverlappingRefill)
	t.Run("floor ahead of the whole block", func(t *testing.T) {
		ctx := defines.AttachAccountId(t.Context(), 1)
		store := NewMemStore()
		def := AutoColumn{ColName: "id", TableID: 1, Offset: 49, Step: 1}
		require.NoError(t, store.Create(ctx, 1, []AutoColumn{def}, nil))
		alloc := newValueAllocator(ctx, "", store)
		defer alloc.close()
		col := newColumnCache("", def, Config{CountPerAllocate: 49}, true, alloc)
		persist, err := col.excludeManualValues(ctx, roaring64.BitmapOf(120), &ranges{step: 1})
		require.NoError(t, err)
		require.True(t, persist)
		// The manual writer never reaches the durable update. The automatic
		// caller must recover after its first grant is fully clipped.
		var id uint64
		require.NoError(t, col.applyAutoValues(ctx, 1, 1, nil, func(int) bool { return false }, func(_ int, v uint64) error {
			id = v
			return nil
		}, nil))
		require.EqualValues(t, 121, id)
	})
}

func testManualFloorOverlappingRefill(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 1)
	store := NewMemStore()
	def := AutoColumn{ColName: "id", TableID: 1, Step: 1, Offset: 49}
	require.NoError(t, store.Create(ctx, 1, []AutoColumn{def}, nil))
	alloc := newValueAllocator(ctx, "", store)
	defer alloc.close()
	col := newColumnCache("", def, Config{CountPerAllocate: 49}, true, alloc)
	col.ranges.add(1, 50)

	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	var manualErr error
	skipped := &ranges{step: 1}
	go func() {
		defer close(done)
		persist, err := col.excludeManualValues(ctx, roaring64.BitmapOf(52), skipped)
		manualErr = err
		close(started)
		if err != nil {
			return
		}
		<-release
		if persist {
			manualErr = col.persistManualValue(ctx, 1, 52, nil)
		}
	}()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		<-done
	}()
	<-started
	var ids []uint64
	take := func(n int, skipped *ranges) error {
		return col.applyAutoValues(ctx, 1, n, skipped, func(int) bool { return false }, func(_ int, id uint64) error {
			ids = append(ids, id)
			return nil
		}, nil)
	}
	// Install and consume [50,99) while the manual writer is between
	// exclusion and SQL persistence.
	require.NoError(t, take(1, nil))
	close(release)
	<-done
	require.NoError(t, manualErr)
	skipped.updateTo(52)
	require.NoError(t, take(2, skipped))
	require.Equal(t, []uint64{53, 54, 55}, ids)
}

type warmRefillStore struct {
	IncrValueStore
	started chan context.Context
	release chan struct{}
	err     error
}

func (s warmRefillStore) Allocate(ctx context.Context, tableID uint64, col string, count int, op client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error) {
	s.started <- ctx
	<-s.release
	if err := ctx.Err(); err != nil {
		return 0, 0, timestamp.Timestamp{}, err
	}
	if s.err != nil {
		return 0, 0, timestamp.Timestamp{}, s.err
	}
	return s.IncrValueStore.Allocate(ctx, tableID, col, count, op)
}

func TestWarmRefillWaitersSurviveCallerCancellation(t *testing.T) {
	for _, tc := range []struct {
		name     string
		storeErr error
	}{
		{"success", nil},
		{"shared failure", context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := defines.AttachAccountId(t.Context(), 23)
				store := warmRefillStore{NewMemStore(), make(chan context.Context, 1), make(chan struct{}), tc.storeErr}
				def := AutoColumn{ColName: "id", TableID: 1, Step: 1, Offset: 49, epoch: 9}
				require.NoError(t, store.Create(ctx, 1, []AutoColumn{def}, nil))
				alloc := newValueAllocator(ctx, "", store)
				defer alloc.close()
				defer func() {
					select {
					case <-store.release:
					default:
						close(store.release)
					}
				}()
				col := newColumnCache("", def, Config{CountPerAllocate: 49}, true, alloc)
				caller, cancel := context.WithCancel(ctx)
				defer cancel()
				col.preAllocate(caller, 1, 1, nil)
				refillCtx := <-store.started
				tenant, err := defines.GetAccountId(refillCtx)
				require.NoError(t, err)
				require.Equal(t, uint32(23), tenant)
				require.Equal(t, autoIncrementEpoch{epoch: 9}, refillCtx.Value(autoIncrementEpochKey{}))
				_, bounded := refillCtx.Deadline()
				require.True(t, bounded)

				wait := func(ctx context.Context) <-chan error {
					result := make(chan error, 1)
					go func() {
						col.Lock()
						defer col.Unlock()
						result <- col.waitPrevAllocatingLocked(ctx)
					}()
					return result
				}
				a, b, c := wait(caller), wait(ctx), wait(ctx)
				synctest.Wait()
				cancel()
				require.ErrorIs(t, <-a, context.Canceled)
				require.NoError(t, refillCtx.Err())
				close(store.release)
				require.ErrorIs(t, <-b, tc.storeErr)
				require.ErrorIs(t, <-c, tc.storeErr)
				if tc.storeErr == nil {
					col.Lock()
					defer col.Unlock()
					require.Equal(t, uint64(50), col.ranges.next())
				}
			})
		})
	}
}

func TestPublicRefillQueueSaturationCancellation(t *testing.T) {
	for _, name := range []string{"single caller", "live follower"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := defines.AttachAccountId(t.Context(), 23)
				store := warmRefillStore{NewMemStore(), make(chan context.Context, 4), make(chan struct{}), nil}
				def := AutoColumn{ColName: "id", TableID: 1, Step: 1, Offset: 49}
				require.NoError(t, store.Create(ctx, 1, []AutoColumn{def, {ColName: "blocker", Step: 1}}, nil))
				alloc := newValueAllocator(ctx, "", store).(*allocator)
				defer alloc.close()
				release := sync.OnceFunc(func() { close(store.release) })
				defer release()
				require.NoError(t, alloc.asyncAllocate(ctx, 1, "blocker", 1, nil, func(uint64, uint64, timestamp.Timestamp, error) {}))
				<-store.started
				for range cap(alloc.c) {
					alloc.c <- action{actionType: barrierType, applyUpdate: func(error) {}}
				}

				col := newColumnCache("", def, Config{CountPerAllocate: 3}, true, alloc)
				caller, cancel := context.WithCancel(ctx)
				defer cancel()
				producer := make(chan error, 1)
				go func() {
					col.preAllocate(caller, 1, 1, nil)
					col.Lock()
					defer col.Unlock()
					producer <- col.waitPrevAllocatingLocked(caller)
				}()
				synctest.Wait()
				var follower chan error
				var id uint64
				if name == "live follower" {
					follower = make(chan error, 1)
					go func() {
						follower <- col.applyAutoValues(ctx, 1, 1, nil, func(int) bool { return false }, func(_ int, v uint64) error {
							id = v
							return nil
						}, nil)
					}()
					synctest.Wait()
				}
				cancel()
				synctest.Wait()
				select {
				case err := <-producer:
					require.ErrorIs(t, err, context.Canceled)
				default:
					t.Fatal("canceled producer is still waiting for queue space")
				}
				require.Len(t, alloc.c, cap(alloc.c))
				if follower != nil {
					require.Empty(t, follower)
				}
				release()
				if follower != nil {
					require.NoError(t, <-follower)
					require.EqualValues(t, 50, id)
					require.Len(t, store.started, 1)
					col.Lock()
					defer col.Unlock()
					require.EqualValues(t, 51, col.ranges.next())
					require.EqualValues(t, 52, col.ranges.next())
					require.True(t, col.ranges.empty())
				} else {
					synctest.Wait()
					require.Empty(t, store.started)
				}
			})
		})
	}
}
