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
	"encoding/binary"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestVisibleStateStoreSpillsAndDrainsHighCardinality(t *testing.T) {
	allocator := newLimitedAllocator(256)
	store, err := NewVisibleStateStore(allocator)
	require.NoError(t, err)

	const count = 5000
	entries := make([]engine.VisibleStateEntry, count)
	for i := range entries {
		key := make([]byte, 8)
		binary.LittleEndian.PutUint64(key, uint64(i+1))
		value := make([]byte, 48)
		binary.LittleEndian.PutUint64(value, uint64(i+100))
		entries[i] = engine.VisibleStateEntry{Key: key, Value: value}
	}
	entries[0].Key = []byte{}
	require.NoError(t, store.PutBatch(entries))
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
		n, err := store.Drain(t.Context(), 137, func(key, value []byte) error {
			if len(key) == 0 {
				require.Equal(t, entries[0].Value, value)
				drainedEmptyKey = true
			} else {
				require.Len(t, key, 8)
				require.Len(t, value, 48)
			}
			drained++
			return nil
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
	entries := make([]engine.VisibleStateEntry, minShardCount)
	var capacity uint64
	for candidate, added := uint64(1), 0; added < len(entries); candidate++ {
		key := binary.LittleEndian.AppendUint64(nil, candidate)
		shard := hashKey(visibleStateStorageKey(key)) % minShardCount
		if entries[shard].Key != nil {
			continue
		}
		value := make([]byte, 1<<20)
		binary.LittleEndian.PutUint64(value, candidate)
		entries[shard] = engine.VisibleStateEntry{Key: key, Value: value}
		capacity += uint64(len(visibleStateStorageKey(key)) + len(value))
		added++
	}
	allocator := newLimitedAllocator(capacity)
	store, err := NewVisibleStateStore(allocator)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
		require.Zero(t, limitedAllocatorUsed(allocator))
	})
	require.NoError(t, store.PutBatch(entries))
	added := engine.VisibleStateEntry{Key: []byte("next"), Value: []byte("written after eviction")}
	require.NoError(t, store.PutBatch([]engine.VisibleStateEntry{added}))

	found := make(map[string][]byte)
	_, err = store.Drain(t.Context(), len(entries)+1, func(key, value []byte) error {
		found[string(key)] = value
		return nil
	})
	require.NoError(t, err)
	want := map[string][]byte{string(added.Key): added.Value}
	for _, entry := range entries {
		want[string(entry.Key)] = entry.Value
	}
	require.Equal(t, want, found)
}

func TestVisibleStateStoreRejectsUnspillableEntryAtCapacity(t *testing.T) {
	allocator := newLimitedAllocator(32)
	store, err := NewVisibleStateStore(allocator)
	require.NoError(t, err)

	err = store.PutBatch([]engine.VisibleStateEntry{{
		Key: []byte("key"), Value: make([]byte, 128),
	}})
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity))
	require.Zero(t, store.Len())
	require.NoError(t, store.Close())
	require.Zero(t, limitedAllocatorUsed(allocator))
}

func TestVisibleStateStoreBoundaryErrors(t *testing.T) {
	allocator := newLimitedAllocator(256)
	store, err := NewVisibleStateStore(allocator)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
		require.Zero(t, limitedAllocatorUsed(allocator))
	})

	require.NoError(t, store.PutBatch(nil))
	require.NoError(t, store.PopBatch(t.Context(), [][]byte{[]byte("missing")}, func(int, []byte) error {
		require.FailNow(t, "missing key invoked callback")
		return nil
	}))

	require.NoError(t, store.PutBatch([]engine.VisibleStateEntry{
		{Key: []byte{}, Value: []byte("empty-key row")},
		{Key: []byte{0}, Value: []byte("zero-byte key row")},
	}))
	var value []byte
	require.NoError(t, store.PopBatch(t.Context(), [][]byte{{}}, func(_ int, row []byte) error {
		value = row
		return nil
	}))
	require.Equal(t, []byte("empty-key row"), value)
	callbackErr := moerr.NewInternalErrorNoCtx("drain callback failed")
	drained, err := store.Drain(t.Context(), 1, func(key, value []byte) error {
		require.Equal(t, []byte{0}, key)
		require.Equal(t, []byte("zero-byte key row"), value)
		return callbackErr
	})
	require.Zero(t, drained)
	require.Same(t, callbackErr, err)

	drained, err = store.Drain(t.Context(), 0, func(_, _ []byte) error {
		require.FailNow(t, "zero-sized drain invoked callback")
		return nil
	})
	require.NoError(t, err)
	require.Zero(t, drained)

	require.NoError(t, store.Close())
	require.Zero(t, limitedAllocatorUsed(allocator))
	require.Zero(t, store.Len())
	require.NoError(t, store.Close())

	err = store.PutBatch([]engine.VisibleStateEntry{{Key: []byte("closed")}})
	require.ErrorContains(t, err, "store is closed")
	err = store.PopBatch(t.Context(), [][]byte{[]byte("closed")}, func(int, []byte) error { return nil })
	require.ErrorContains(t, err, "store is closed")
	_, err = store.Drain(t.Context(), 1, func(_, _ []byte) error { return nil })
	require.ErrorContains(t, err, "store is closed")
}

func limitedAllocatorUsed(allocator *limitedAllocator) uint64 {
	allocator.mu.Lock()
	defer allocator.mu.Unlock()
	return allocator.used
}
