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

package databranchutils

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type visibleStateTestRow struct {
	Key   []byte
	Value []byte
}

func putVisibleStateTestRows(ctx context.Context, store engine.VisibleStateStore, rows []visibleStateTestRow) error {
	entries := make([]engine.VisibleStateEntry, len(rows))
	for i, row := range rows {
		entries[i] = engine.VisibleStateEntry{Key: row.Key, SourceRow: i, ValueSize: len(row.Value)}
	}
	return store.PutBatch(ctx, entries, func(row int, dst io.Writer) error {
		_, err := dst.Write(rows[row].Value)
		return err
	})
}

func TestVisibleStateStoreSpillsAndDrainsHighCardinality(t *testing.T) {
	allocator := newLimitedAllocator(256)
	store, err := NewVisibleStateStore(allocator, allocator)
	require.NoError(t, err)

	const count = 5000
	entries := make([]visibleStateTestRow, count)
	for i := range entries {
		key := make([]byte, 8)
		binary.LittleEndian.PutUint64(key, uint64(i+1))
		value := make([]byte, 48)
		binary.LittleEndian.PutUint64(value, uint64(i+100))
		entries[i] = visibleStateTestRow{Key: key, Value: value}
	}
	entries[0].Key = []byte{}
	require.NoError(t, putVisibleStateTestRows(t.Context(), store, entries))
	require.Equal(t, int64(count), store.Len())

	probe := [][]byte{entries[123].Key, []byte("absent"), entries[4321].Key}
	found := make(map[int]uint64)
	require.NoError(t, store.PopBatch(t.Context(), probe, func(index int, value []byte) error {
		found[index] = binary.LittleEndian.Uint64(value)
		return nil
	}))
	require.Equal(t, map[int]uint64{0: 223, 2: 4421}, found)

	drained := 0
	drainedEmptyKey := false
	for store.Len() > 0 {
		n, err := store.Drain(t.Context(), 137, func(key, value []byte) (bool, error) {
			if len(key) == 0 {
				require.Equal(t, entries[0].Value, value)
				drainedEmptyKey = true
			} else {
				require.Len(t, key, 8)
				require.Len(t, value, 48)
			}
			drained++
			return true, nil
		})
		require.NoError(t, err)
		require.Positive(t, n)
	}
	require.True(t, drainedEmptyKey)
	require.Equal(t, count-2, drained)
	require.NoError(t, store.Close())
	require.Zero(t, limitedAllocatorUsed(allocator))
}

func TestVisibleStateStoreReclaimsSharedAllocationBeforeRetry(t *testing.T) {
	// A put shares one allocation across shards. Evicting the first row
	// cannot release that allocation while the other shard rows retain it.
	entries := make([]visibleStateTestRow, minShardCount)
	var capacity uint64
	for candidate, added := uint64(1), 0; added < len(entries); candidate++ {
		key := binary.LittleEndian.AppendUint64(nil, candidate)
		shard := hashKey(key) % minShardCount
		if entries[shard].Key != nil {
			continue
		}
		value := make([]byte, 1<<20)
		binary.LittleEndian.PutUint64(value, candidate)
		entries[shard] = visibleStateTestRow{Key: key, Value: value}
		capacity += uint64(len(key) + len(value))
		added++
	}
	const headroom = 64 * mpool.KB
	allocator := newLimitedAllocator(capacity + headroom)
	store, err := NewVisibleStateStore(allocator, allocator)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
		require.Zero(t, limitedAllocatorUsed(allocator))
	})
	require.NoError(t, putVisibleStateTestRows(t.Context(), store, entries))
	require.False(t, store.Spilled())
	added := visibleStateTestRow{Key: []byte("next"), Value: make([]byte, headroom)}
	// The initial block can only be freed after removing entries from all shards.
	require.NoError(t, putVisibleStateTestRows(t.Context(), store, []visibleStateTestRow{added}))
	require.True(t, store.Spilled())

	found := make(map[string][]byte)
	_, err = store.Drain(t.Context(), len(entries)+1, func(key, value []byte) (bool, error) {
		found[string(key)] = bytes.Clone(value)
		return true, nil
	})
	require.NoError(t, err)
	want := map[string][]byte{string(added.Key): added.Value}
	for _, entry := range entries {
		want[string(entry.Key)] = entry.Value
	}
	require.Equal(t, want, found)
}

func TestVisibleStateStoreSpillsEntryLargerThanBudget(t *testing.T) {
	allocator := newLimitedAllocator(32)
	store, err := NewVisibleStateStore(allocator, allocator)
	require.NoError(t, err)
	key := []byte("key")
	part := make([]byte, spillBatchWriteBufferSize)
	copy(part, "value")
	err = store.PutBatch(t.Context(), []engine.VisibleStateEntry{{Key: key, ValueSize: 2 * len(part)}},
		func(_ int, dst io.Writer) error {
			for range 2 {
				if _, err := dst.Write(part); err != nil {
					return err
				}
			}
			return nil
		})
	require.NoError(t, err)
	require.True(t, store.Spilled())
	require.NoError(t, store.PopBatch(t.Context(), [][]byte{key}, func(_ int, value []byte) error {
		require.Equal(t, append(append([]byte(nil), part...), part...), value)
		return nil
	}))
	require.Zero(t, store.Len())
	require.NoError(t, store.Close())
	require.Zero(t, limitedAllocatorUsed(allocator))
}

func TestVisibleStateStoreBoundaryErrors(t *testing.T) {
	allocator := newLimitedAllocator(256)
	store, err := NewVisibleStateStore(allocator, allocator)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
		require.Zero(t, limitedAllocatorUsed(allocator))
	})

	require.NoError(t, store.PutBatch(t.Context(), nil, nil))
	require.NoError(t, store.PopBatch(t.Context(), [][]byte{[]byte("missing")}, func(int, []byte) error {
		require.FailNow(t, "missing key invoked callback")
		return nil
	}))

	require.NoError(t, putVisibleStateTestRows(t.Context(), store, []visibleStateTestRow{
		{Key: []byte{}, Value: []byte("empty-key row")},
		{Key: []byte{0}, Value: []byte("zero-byte key row")},
	}))
	var value []byte
	require.NoError(t, store.PopBatch(t.Context(), [][]byte{{}}, func(_ int, row []byte) error {
		value = bytes.Clone(row)
		return nil
	}))
	require.Equal(t, []byte("empty-key row"), value)
	callbackErr := moerr.NewInternalErrorNoCtx("drain callback failed")
	drained, err := store.Drain(t.Context(), 1, func(key, value []byte) (bool, error) {
		require.Equal(t, []byte{0}, key)
		require.Equal(t, []byte("zero-byte key row"), value)
		return false, callbackErr
	})
	require.Zero(t, drained)
	require.Same(t, callbackErr, err)

	drained, err = store.Drain(t.Context(), 0, func(_, _ []byte) (bool, error) {
		require.FailNow(t, "zero-sized drain invoked callback")
		return false, nil
	})
	require.NoError(t, err)
	require.Zero(t, drained)
	drained, err = store.Drain(t.Context(), 1, func(key, value []byte) (bool, error) {
		require.Equal(t, []byte{0}, key)
		require.Equal(t, []byte("zero-byte key row"), value)
		return false, nil
	})
	require.NoError(t, err)
	require.Zero(t, drained)
	drained, err = store.Drain(t.Context(), 1, func(key, value []byte) (bool, error) {
		require.Equal(t, []byte{0}, key)
		require.Equal(t, []byte("zero-byte key row"), value)
		return true, nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, drained)

	require.NoError(t, store.Close())
	require.Zero(t, limitedAllocatorUsed(allocator))
	require.Zero(t, store.Len())
	require.NoError(t, store.Close())

	err = putVisibleStateTestRows(t.Context(), store, []visibleStateTestRow{{Key: []byte("closed")}})
	require.ErrorContains(t, err, "store is closed")
	err = store.PopBatch(t.Context(), [][]byte{[]byte("closed")}, func(int, []byte) error { return nil })
	require.ErrorContains(t, err, "store is closed")
	_, err = store.Drain(t.Context(), 1, func(_, _ []byte) (bool, error) { return true, nil })
	require.ErrorContains(t, err, "store is closed")
}

func limitedAllocatorUsed(allocator *limitedAllocator) uint64 {
	allocator.mu.Lock()
	defer allocator.mu.Unlock()
	return allocator.used
}

func TestVisibleStateStoresShareBudget(t *testing.T) {
	allocator := newLimitedAllocator(16 * mpool.KB)
	before, err := NewVisibleStateStore(allocator, allocator)
	require.NoError(t, err)
	after, err := NewVisibleStateStore(allocator, allocator)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, after.Close())
		require.NoError(t, before.Close())
		require.Zero(t, limitedAllocatorUsed(allocator))
	})

	first := visibleStateTestRow{Key: []byte("before"), Value: make([]byte, 10*mpool.KB)}
	copy(first.Value, "before payload")
	require.NoError(t, putVisibleStateTestRows(t.Context(), before, []visibleStateTestRow{first}))
	require.False(t, before.Spilled())
	// The first store retains more than just its encoded payload.
	require.Greater(t, limitedAllocatorUsed(allocator), uint64(len(first.Key)+len(first.Value)))
	second := visibleStateTestRow{Key: []byte("after"), Value: make([]byte, 8*mpool.KB)}
	copy(second.Value, "after payload")
	require.NoError(t, putVisibleStateTestRows(t.Context(), after, []visibleStateTestRow{second}))
	require.True(t, after.Spilled())
	for _, test := range []struct {
		store engine.VisibleStateStore
		row   visibleStateTestRow
	}{{before, first}, {after, second}} {
		var found []byte
		require.NoError(t, test.store.PopBatch(t.Context(), [][]byte{test.row.Key}, func(_ int, value []byte) error {
			found = bytes.Clone(value)
			return nil
		}))
		require.Equal(t, test.row.Value, found)
	}
}

func TestVisibleStateStoreStopsWritingAfterCancellation(t *testing.T) {
	for _, test := range []struct {
		name  string
		limit uint64
	}{
		{name: "in memory", limit: 16 * mpool.KB},
		{name: "direct spill"},
	} {
		t.Run(test.name, func(t *testing.T) {
			allocator := newLimitedAllocator(test.limit)
			store, err := NewVisibleStateStore(allocator, allocator)
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, store.Close())
				require.Zero(t, limitedAllocatorUsed(allocator))
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			key := []byte("same bucket")
			entries := []engine.VisibleStateEntry{
				{Key: key, SourceRow: 0, ValueSize: len("first")},
				{Key: key, SourceRow: 1, ValueSize: len("second")},
			}
			err = store.PutBatch(ctx, entries, func(row int, dst io.Writer) error {
				require.Zero(t, row, "encoded a row after cancellation")
				_, err := io.WriteString(dst, "first")
				cancel()
				return err
			})
			require.ErrorIs(t, err, context.Canceled)
			var found []byte
			require.NoError(t, store.PopBatch(t.Context(), [][]byte{key}, func(_ int, value []byte) error {
				found = bytes.Clone(value)
				return nil
			}))
			if test.limit == 0 {
				require.Equal(t, []byte("first"), found)
			} else {
				require.Nil(t, found)
				require.Zero(t, limitedAllocatorUsed(allocator))
			}
		})
	}
}

func TestVisibleStateNestedSpillReadback(t *testing.T) {
	const limit = 1 << 20
	budget := newLimitedAllocator(limit)
	row := visibleStateTestRow{Key: []byte("same-key"), Value: bytes.Repeat([]byte("v"), 128<<10)}
	spill := func() engine.VisibleStateStore {
		store, err := NewVisibleStateStore(budget, budget)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })
		require.NoError(t, putVisibleStateTestRows(t.Context(), store, []visibleStateTestRow{row}))
		require.True(t, store.Spilled())
		return store
	}
	_, ok := budget.Acquire(limit)
	require.True(t, ok)
	before, after := spill(), spill()
	budget.Release(limit)

	// A failed visit must release both scanners and leave the row retriable.
	visitErr := moerr.NewInternalErrorNoCtx("comparison failed")
	drain := func(fail bool) (int, error) {
		return after.Drain(t.Context(), 1, func(key, value []byte) (bool, error) {
			outer := limitedAllocatorUsed(budget)
			if fail {
				assert.GreaterOrEqual(t, outer, uint64(len(value)))
			}
			err := before.PopBatch(t.Context(), [][]byte{key}, func(_ int, old []byte) error {
				assert.Equal(t, row.Value, old)
				if fail {
					assert.GreaterOrEqual(t, limitedAllocatorUsed(budget), outer+uint64(len(old)))
					return visitErr
				}
				return nil
			})
			assert.Equal(t, outer, limitedAllocatorUsed(budget))
			assert.Equal(t, row.Value, value)
			return err == nil, err
		})
	}
	n, err := drain(true)
	require.ErrorIs(t, err, visitErr)
	require.Zero(t, n)
	require.Zero(t, limitedAllocatorUsed(budget))
	require.EqualValues(t, 1, before.Len())
	require.EqualValues(t, 1, after.Len())

	// Neither side can retain scratch, but a borrowed comparison still progresses.
	_, ok = budget.Acquire(limit)
	require.True(t, ok)
	n, err = drain(false)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Zero(t, before.Len())
	require.Zero(t, after.Len())
	budget.Release(limit)
	require.Zero(t, limitedAllocatorUsed(budget))
}
