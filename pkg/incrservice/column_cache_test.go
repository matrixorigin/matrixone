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

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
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
		GeneratedIDs{First: 1, Last: 8},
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
		GeneratedIDs{First: 10, Last: 15},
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
		GeneratedIDs{First: 1, Last: 8},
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
		GeneratedIDs{First: 10, Last: 15},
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
		GeneratedIDs{First: 1, Last: 8},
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
		GeneratedIDs{First: 10, Last: 15},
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
		GeneratedIDs{First: 1, Last: 8},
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
		GeneratedIDs{First: 10, Last: 15},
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
		GeneratedIDs{First: 1, Last: 8},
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
		GeneratedIDs{First: 10, Last: 15},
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
		GeneratedIDs{First: 1, Last: 8},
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
		GeneratedIDs{First: 10, Last: 15},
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
		GeneratedIDs{First: 1, Last: 8},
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
		GeneratedIDs{First: 10, Last: 15},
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
		GeneratedIDs{First: 1, Last: 8},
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
		GeneratedIDs{First: 10, Last: 15},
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
		GeneratedIDs{First: 1, Last: 10},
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
		GeneratedIDs{},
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
			require.NoError(t, cc.updateTo(ctx, 0, math.MaxUint64, nil))
			require.True(t, cc.overflow)

			require.NoError(t,
				cc.applyAutoValues(
					ctx,
					0,
					1,
					nil,
					func(i int) bool { return false },
					func(i int, u uint64, _ timestamp.Timestamp) error {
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
					func(i int, u uint64, _ timestamp.Timestamp) error {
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
							func(i int, u uint64, _ timestamp.Timestamp) error {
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
		GeneratedIDs{First: 2, Last: 8},
		input,
		newTestVector(8, types.New(types.T_uint64, 0, 0), fillValues, fillRows),
	)
}

func testColumnCacheInsert[T constraints.Integer](
	t *testing.T,
	rows int,
	expectGenerated GeneratedIDs,
	input *vector.Vector,
	expect *vector.Vector) {
	runColumnCacheTests(
		t,
		10,
		1,
		func(
			ctx context.Context,
			c *columnCache) {
			generated, err := c.insertAutoValues(ctx, 0, input, rows, nil)
			require.NoError(t, err)
			assert.Equal(t, expectGenerated, generated)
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
					cc, err := newColumnCache(ctx, sid, 0, col, Config{CountPerAllocate: capacity}, true, a, nil)
					require.NoError(t, err)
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
				logger:      getLogger(sid),
				col:         col,
				cfg:         Config{CountPerAllocate: 100},
				ranges:      &ranges{step: 1, values: make([]uint64, 0, 1)},
				committed:   true,
				allocatingC: make(chan error, 1), // Initialize allocatingC channel
			}

			ts1 := timestamp.Timestamp{PhysicalTime: 1000, LogicalTime: 1}
			cc.applyAllocateLocked(1, 4, ts1, nil)
			assert.Equal(t, ts1, cc.ranges.oldestAllocateAt())

			cc.allocatingC = make(chan error, 1)
			ts2 := timestamp.Timestamp{PhysicalTime: 2000, LogicalTime: 2}
			cc.applyAllocateLocked(4, 7, ts2, nil)

			assert.Equal(t, ts1, cc.ranges.oldestAllocateAt(),
				"prefetch must retain the timestamp of the range still issuing values")
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			vec := vector.NewVec(types.T_uint64.ToType())
			defer vec.Free(mp)
			for i := 0; i < 4; i++ {
				require.NoError(t, vector.AppendFixed(vec, uint64(0), true, mp))
			}
			ids, err := cc.insertAutoValues(context.Background(), 100, vec, 4, nil)
			require.NoError(t, err)
			require.Equal(t, []uint64{1, 2, 3, 4}, vector.MustFixedColWithTypeCheck[uint64](vec))
			require.Equal(t, ts1, ids.AllocationTimestamps[0])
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
				logger:      getLogger(sid),
				col:         col,
				cfg:         Config{CountPerAllocate: 100},
				ranges:      &ranges{step: 1, values: make([]uint64, 0, 1)},
				committed:   true,
				allocatingC: make(chan error, 1), // Initialize allocatingC channel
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
		col:         AutoColumn{Step: 1},
		ranges:      &ranges{step: 1},
		allocatingC: make(chan error, 1),
	}

	cc.applyAllocateLocked(math.MaxUint64, 0, ts, nil)

	require.True(t, cc.terminal)
	require.Equal(t, uint64(math.MaxUint64), cc.terminalValue)
	require.Equal(t, ts, cc.oldestAllocateAtLocked())
}

func TestWrappedAllocationPreservesAllTerminalValues(t *testing.T) {
	cc := &columnCache{
		col:         AutoColumn{Step: 1},
		ranges:      &ranges{step: 1},
		allocatingC: make(chan error, 1),
	}

	cc.applyAllocateLocked(math.MaxUint64-1, 0, timestamp.Timestamp{}, nil)

	require.Equal(t, uint64(math.MaxUint64-1), cc.ranges.next())
	require.True(t, cc.terminal)
	require.Equal(t, uint64(math.MaxUint64), cc.terminalValue)
}

func TestNarrowAutoColumnDemandAllocation(t *testing.T) {
	sid := ""
	runtime.RunTest(sid, func(rt runtime.Runtime) {
		runAllocatorTests(t, func(a valueAllocator) {
			ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
			store := a.(*allocator).store
			col := AutoColumn{TableID: 1, ColName: "id", Step: 1, onDemand: true}
			require.NoError(t, store.Create(ctx, 1, []AutoColumn{col}, nil))
			cfg := Config{}
			cfg.adjust()
			cache, err := newColumnCache(ctx, sid, 1, col, cfg, true, a, nil)
			require.NoError(t, err)
			checkOffset := func(want uint64) {
				t.Helper()
				cols, err := store.GetColumns(ctx, 1, nil)
				require.NoError(t, err)
				require.Len(t, cols, 1)
				require.Equal(t, want, cols[0].Offset)
			}
			checkOffset(0)
			cache.preAllocate(ctx, 1, 10000, nil)
			checkOffset(0)
			typ := types.T_int8.ToType()
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			vec := vector.NewVec(typ)
			defer vec.Free(mp)
			require.NoError(t, vector.AppendFixed(vec, int8(0), true, mp))
			require.NoError(t, vector.AppendFixed(vec, int8(0), true, mp))
			ids, err := cache.insertAutoValues(ctx, 1, vec, 2, nil)
			require.NoError(t, err)
			require.Equal(t, GeneratedIDs{First: 1, Last: 2}, ids)
			checkOffset(2)
			manual := vector.NewVec(typ)
			defer manual.Free(mp)
			require.NoError(t, vector.AppendFixed(manual, int8(60), false, mp))
			ids, err = cache.insertAutoValues(ctx, 1, manual, 1, nil)
			require.NoError(t, err)
			require.Empty(t, ids)
			checkOffset(60)

			cols, err := store.GetColumns(ctx, 1, nil)
			require.NoError(t, err)
			cold, err := newColumnCache(ctx, sid, 1, cols[0], cfg, true, a, nil)
			require.NoError(t, err)
			checkOffset(60)
			last := vector.NewVec(typ)
			defer last.Free(mp)
			require.NoError(t, vector.AppendFixed(last, int8(0), true, mp))
			ids, err = cold.insertAutoValues(ctx, 1, last, 1, nil)
			require.NoError(t, err)
			require.Equal(t, GeneratedIDs{First: 61, Last: 61}, ids)
			checkOffset(61)

			// A subsequent store reservation can begin below a previous
			// range's exclusive end after a transaction-local rewind.
			require.NoError(t, store.ForceSetOffset(ctx, 1, "id", 0, nil))
			mixed := vector.NewVec(typ)
			defer mixed.Free(mp)
			require.NoError(t, vector.AppendFixed(mixed, int8(0), true, mp))
			require.NoError(t, vector.AppendFixed(mixed, int8(1), false, mp))
			require.NoError(t, vector.AppendFixed(mixed, int8(0), true, mp))
			ids, err = cold.insertAutoValues(ctx, 1, mixed, 3, nil)
			require.NoError(t, err)
			require.Equal(t, []int8{2, 1, 3}, vector.MustFixedColWithTypeCheck[int8](mixed))
			require.Equal(t, GeneratedIDs{First: 2, Last: 3}, ids)
			checkOffset(3)

			// Alternating generated runs must preserve input order even
			// when each run reaches an explicit ID in the same batch.
			require.NoError(t, store.ForceSetOffset(ctx, 1, "id", 0, nil))
			mixed.CleanOnlyData()
			for _, v := range []int8{0, 1, 0, 3, 0, 5, 0, 7} {
				require.NoError(t, vector.AppendFixed(mixed, v, v == 0, mp))
			}
			ids, err = cold.insertAutoValues(ctx, 1, mixed, 8, nil)
			require.NoError(t, err)
			require.Equal(t, []int8{2, 1, 4, 3, 6, 5, 8, 7}, vector.MustFixedColWithTypeCheck[int8](mixed))
			require.Equal(t, GeneratedIDs{First: 2, Last: 8}, ids)
			checkOffset(8)
		})
	})
}

type countingDemandStore struct {
	IncrValueStore
	allocations atomic.Int64
	updates     atomic.Int64
	reads       atomic.Int64
}

func (s *countingDemandStore) Allocate(ctx context.Context, tableID uint64, name string, count int, txn client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error) {
	s.allocations.Add(1)
	return s.IncrValueStore.Allocate(ctx, tableID, name, count, txn)
}

func (s *countingDemandStore) UpdateMinValue(ctx context.Context, tableID uint64, name string, minimum uint64, txn client.TxnOperator) error {
	s.updates.Add(1)
	return s.IncrValueStore.UpdateMinValue(ctx, tableID, name, minimum, txn)
}

func (s *countingDemandStore) AllocateBatch(ctx context.Context, tableID uint64, name string, plan func(uint64, uint64) (uint64, error), txn client.TxnOperator) (timestamp.Timestamp, error) {
	s.allocations.Add(1)
	return s.IncrValueStore.AllocateBatch(ctx, tableID, name, plan, txn)
}

func (s *countingDemandStore) GetColumns(ctx context.Context, tableID uint64, txn client.TxnOperator) ([]AutoColumn, error) {
	s.reads.Add(1)
	return s.IncrValueStore.GetColumns(ctx, tableID, txn)
}

func TestNarrowAutoColumnDenseExplicit(t *testing.T) {
	for _, mode := range []string{"warm", "rebuilt", "private"} {
		t.Run(mode, func(t *testing.T) {
			t.Run("tinyint", func(t *testing.T) {
				checkMixedBatch[int8](t, mode, types.T_int8, 124, false)
			})
			t.Run("tinyint_unsigned", func(t *testing.T) {
				checkMixedBatch[uint8](t, mode, types.T_uint8, 252, false)
			})
			t.Run("smallint", func(t *testing.T) {
				checkMixedBatch[int16](t, mode, types.T_int16, 4095, false)
			})
			t.Run("smallint_unsigned", func(t *testing.T) {
				checkMixedBatch[uint16](t, mode, types.T_uint16, 4095, false)
			})
		})
	}
}

func TestNarrowAutoColumnAlternatingBatch(t *testing.T) {
	for _, mode := range []string{"warm", "rebuilt", "private"} {
		t.Run(mode, func(t *testing.T) {
			t.Run("tinyint", func(t *testing.T) {
				checkMixedBatch[int8](t, mode, types.T_int8, 62, true)
			})
			t.Run("tinyint_unsigned", func(t *testing.T) {
				checkMixedBatch[uint8](t, mode, types.T_uint8, 126, true)
			})
			t.Run("smallint", func(t *testing.T) {
				checkMixedBatch[int16](t, mode, types.T_int16, 2048, true)
			})
			t.Run("smallint_unsigned", func(t *testing.T) {
				checkMixedBatch[uint16](t, mode, types.T_uint16, 2048, true)
			})
		})
	}
}

func checkMixedBatch[T constraints.Integer](t *testing.T, mode string, typ types.T, count int, alternating bool) {
	runServiceTests(t, 2, func(ctx context.Context, services []*service, ops []client.TxnOperator) {
		a, b := services[0], services[1]
		wrapped := &countingDemandStore{IncrValueStore: a.store}
		a.store = wrapped
		a.allocator.(*allocator).store = wrapped
		col := AutoColumn{TableID: 1, ColName: "id", Step: 1, onDemand: true}
		require.NoError(t, a.Create(ctx, 1, []AutoColumn{col}, ops[0]))
		var txn client.TxnOperator
		if mode == "private" {
			txn = ops[0]
		} else {
			require.NoError(t, ops[0].Commit(ctx))
		}
		if mode == "rebuilt" {
			require.NoError(t, a.Reload(ctx, 1))
		}
		require.NoError(t, ops[1].Rollback(ctx))
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		vec := vector.NewVec(typ.ToType())
		defer vec.Free(mp)
		var first, last uint64
		want := make([]T, 0, 2*count)
		if alternating {
			first, last = 2, uint64(2*count)
			for i := 1; i <= count; i++ {
				require.NoError(t, vector.AppendFixed(vec, T(0), true, mp))
				require.NoError(t, vector.AppendFixed(vec, T(2*i-1), false, mp))
				want = append(want, T(2*i), T(2*i-1))
			}
		} else {
			first, last = uint64(count+1), uint64(count+1)
			require.NoError(t, vector.AppendFixed(vec, T(0), true, mp))
			want = append(want, T(first))
			for i := 1; i <= count; i++ {
				require.NoError(t, vector.AppendFixed(vec, T(i), false, mp))
				want = append(want, T(i))
			}
		}
		ids, err := a.InsertValues(ctx, 1, 0, txn, []*vector.Vector{vec}, len(want), 0)
		require.NoError(t, err)
		require.Equal(t, GeneratedIDs{First: first, Last: last}, ids)
		require.Equal(t, want, vector.MustFixedColWithTypeCheck[T](vec))
		require.Equal(t, int64(1), wrapped.allocations.Load())
		require.Zero(t, wrapped.updates.Load())
		require.LessOrEqual(t, wrapped.allocations.Load()+wrapped.updates.Load()+wrapped.reads.Load(), int64(4))
		cols, err := a.store.GetColumns(ctx, 1, txn)
		require.NoError(t, err)
		require.Equal(t, last, cols[0].Offset)
		if txn != nil {
			require.NoError(t, txn.Commit(ctx))
		}
		vec.CleanOnlyData()
		require.NoError(t, vector.AppendFixed(vec, T(0), true, mp))
		ids, err = b.InsertValues(ctx, 1, 0, nil, []*vector.Vector{vec}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, last+1, ids.First)
	})
}

func TestNarrowAutoColumnMixedBatchStepAndOffset(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, services []*service, ops []client.TxnOperator) {
		a, b := services[0], services[1]
		col := AutoColumn{TableID: 1, ColName: "id", Step: 2, Offset: 5, onDemand: true}
		require.NoError(t, a.Create(ctx, 1, []AutoColumn{col}, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))
		require.NoError(t, ops[1].Rollback(ctx))
		require.NoError(t, a.Reload(ctx, 1))
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		vec := vector.NewVec(types.T_int16.ToType())
		defer vec.Free(mp)
		for _, v := range []int16{0, 7, 0, 12, 0, 13, 0, 19, 0} {
			require.NoError(t, vector.AppendFixed(vec, v, v == 0, mp))
		}
		ids, err := a.InsertValues(ctx, 1, 0, nil, []*vector.Vector{vec}, 9, 0)
		require.NoError(t, err)
		require.Equal(t, GeneratedIDs{First: 9, Last: 21}, ids)
		require.Equal(t, []int16{9, 7, 11, 12, 14, 13, 16, 19, 21}, vector.MustFixedColWithTypeCheck[int16](vec))
		cols, err := a.store.GetColumns(ctx, 1, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(21), cols[0].Offset)
		vec.CleanOnlyData()
		require.NoError(t, vector.AppendFixed(vec, int16(0), true, mp))
		ids, err = b.InsertValues(ctx, 1, 0, nil, []*vector.Vector{vec}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(23), ids.First)
	})
}

func TestNarrowAutoColumnMixedBatchGolden(t *testing.T) {
	t.Run("tinyint", func(t *testing.T) {
		checkNarrowGolden[int8](t, types.T_int8, math.MaxInt8, "value 128")
	})
	t.Run("tinyint_unsigned", func(t *testing.T) {
		checkNarrowGolden[uint8](t, types.T_uint8, math.MaxUint8, "value 256")
	})
	t.Run("smallint", func(t *testing.T) {
		checkNarrowGolden[int16](t, types.T_int16, math.MaxInt16, "value 32768")
	})
	t.Run("smallint_unsigned", func(t *testing.T) {
		checkNarrowGolden[uint16](t, types.T_uint16, math.MaxUint16, "value 65536")
	})
}

func checkNarrowGolden[T constraints.Integer](t *testing.T, typ types.T, limit T, overflow string) {
	runServiceTests(t, 2, func(ctx context.Context, services []*service, ops []client.TxnOperator) {
		a, b := services[0], services[1]
		wrapped := &countingDemandStore{IncrValueStore: a.store}
		a.store = wrapped
		a.allocator.(*allocator).store = wrapped
		col := AutoColumn{TableID: 1, ColName: "id", Step: 1, onDemand: true}
		require.NoError(t, a.Create(ctx, 1, []AutoColumn{col}, ops[0]))
		defer func() { _ = ops[0].Rollback(ctx) }()
		require.NoError(t, ops[1].Rollback(ctx))
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		vec := vector.NewVec(typ.ToType())
		defer vec.Free(mp)
		for _, v := range []T{0, 3, 0, 6, 0, limit} {
			require.NoError(t, vector.AppendFixed(vec, v, v == 0, mp))
		}
		ids, err := a.InsertValues(ctx, 1, 0, ops[0], []*vector.Vector{vec}, 6, 0)
		require.NoError(t, err)
		require.Equal(t, GeneratedIDs{First: 1, Last: 7}, ids)
		require.Equal(t, []T{1, 3, 4, 6, 7, limit}, vector.MustFixedColWithTypeCheck[T](vec))
		require.Equal(t, int64(1), wrapped.allocations.Load())
		require.Zero(t, wrapped.updates.Load())
		cols, err := a.store.GetColumns(ctx, 1, ops[0])
		require.NoError(t, err)
		require.Equal(t, uint64(limit), cols[0].Offset)
		require.NoError(t, ops[0].Commit(ctx))
		vec.CleanOnlyData()
		require.NoError(t, vector.AppendFixed(vec, T(0), true, mp))
		_, err = b.InsertValues(ctx, 1, 0, nil, []*vector.Vector{vec}, 1, 0)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "%v", err)
		require.ErrorContains(t, err, overflow)
	})
}

func TestNarrowRejectedBatchCandidate(t *testing.T) {
	for _, tc := range []struct {
		name         string
		offset, step uint64
		rows         int
		want         string
	}{
		{"past_limit", 253, 1, 1, "value 254"},
		{"cross_limit", 124, 2, 2, "value 128"},
		{"skip_limit", 125, 2, 2, "value 129"},
		{"wrap", math.MaxUint64, 1, 1, "value 128"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runServiceTests(t, 2, func(ctx context.Context, services []*service, ops []client.TxnOperator) {
				col := AutoColumn{TableID: 1, ColName: "id", Step: tc.step, Offset: tc.offset, onDemand: true}
				require.NoError(t, services[0].Create(ctx, 1, []AutoColumn{col}, ops[0]))
				require.NoError(t, ops[0].Commit(ctx))
				require.NoError(t, ops[1].Rollback(ctx))
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				v := vector.NewVec(types.T_int8.ToType())
				defer v.Free(mp)
				for _, s := range services {
					v.CleanOnlyData()
					for range tc.rows {
						require.NoError(t, vector.AppendFixed(v, int8(0), true, mp))
					}
					_, err := s.InsertValues(ctx, 1, 0, nil, []*vector.Vector{v}, tc.rows, 0)
					require.ErrorContains(t, err, tc.want)
					cols, err := s.store.GetColumns(ctx, 1, nil)
					require.NoError(t, err)
					require.Equal(t, tc.offset, cols[0].Offset)
				}
			})
		})
	}
}

func TestExplicitInsertReservesCloneOffset(t *testing.T) {
	runColumnCacheTests(t, 10000, 1, func(ctx context.Context, c *columnCache) {
		// A private cache has no background refill to mask a missing reservation.
		c.committed = false
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		v := vector.NewVec(types.T_int32.ToType())
		defer v.Free(mp)
		require.NoError(t, vector.AppendFixed(v, int32(40000), false, mp))
		ids, err := c.insertAutoValues(ctx, 0, v, 1, nil)
		require.NoError(t, err)
		require.Zero(t, ids.First)
		cols, err := c.allocator.(*allocator).store.GetColumns(ctx, 0, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(50000), cols[0].Offset)
	})
}
