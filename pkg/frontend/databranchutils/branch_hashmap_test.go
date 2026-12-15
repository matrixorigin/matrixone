// Copyright 2025 Matrix Origin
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
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestBranchHashmapBasic(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 2, 3})
	valVec := buildStringVector(t, mp, []string{"one", "two", "three"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	probe := buildInt64Vector(t, mp, []int64{2, 4})
	defer probe.Free(mp)

	results, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.Len(t, results, 2)

	require.True(t, results[0].Exists)
	require.Len(t, results[0].Rows, 1)

	tuple, _, err := bh.DecodeRow(results[0].Rows[0])
	require.NoError(t, err)
	require.Len(t, tuple, 2)
	require.Equal(t, int64(2), tuple[0])
	require.Equal(t, []byte("two"), tuple[1])

	require.False(t, results[1].Exists)
	require.Empty(t, results[1].Rows)
}

func TestBranchHashmapPopByVectors(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 2, 3})
	valVec := buildStringVector(t, mp, []string{"one", "two", "three"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	probe := buildInt64Vector(t, mp, []int64{2, 4})
	defer probe.Free(mp)

	results, err := bh.PopByVectors([]*vector.Vector{probe}, true)
	require.NoError(t, err)
	require.Len(t, results, 2)
	require.True(t, results[0].Exists)
	require.Len(t, results[0].Rows, 1)
	require.False(t, results[1].Exists)

	// Ensure the key has been removed.
	after, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.False(t, after[0].Exists)
	require.Empty(t, after[0].Rows)
}

func TestBranchHashmapPopByVectorsPartial(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 1})
	valVec := buildStringVector(t, mp, []string{"one", "uno"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	probe := buildInt64Vector(t, mp, []int64{1})
	defer probe.Free(mp)

	results, err := bh.PopByVectors([]*vector.Vector{probe}, false)
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.True(t, results[0].Exists)
	require.Len(t, results[0].Rows, 1)

	removedRow, _, err := bh.DecodeRow(results[0].Rows[0])
	require.NoError(t, err)
	require.Len(t, removedRow, 2)
	require.Equal(t, int64(1), removedRow[0])
	removedValueBytes, ok := removedRow[1].([]byte)
	require.True(t, ok)
	removedValue := string(removedValueBytes)
	require.True(t, removedValue == "one" || removedValue == "uno")

	after, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.Len(t, after, 1)
	require.True(t, after[0].Exists)
	require.Len(t, after[0].Rows, 1)
	remainingRow, _, err := bh.DecodeRow(after[0].Rows[0])
	require.NoError(t, err)
	require.Len(t, remainingRow, 2)
	require.Equal(t, int64(1), remainingRow[0])
	remainingValueBytes, ok := remainingRow[1].([]byte)
	require.True(t, ok)
	require.NotEqual(t, removedValue, string(remainingValueBytes))

	second, err := bh.PopByVectors([]*vector.Vector{probe}, false)
	require.NoError(t, err)
	require.Len(t, second, 1)
	require.True(t, second[0].Exists)
	require.Len(t, second[0].Rows, 1)
	secondRow, _, err := bh.DecodeRow(second[0].Rows[0])
	require.NoError(t, err)
	require.Len(t, secondRow, 2)
	require.Equal(t, int64(1), secondRow[0])
	secondValueBytes, ok := secondRow[1].([]byte)
	require.True(t, ok)
	require.NotEqual(t, removedValue, string(secondValueBytes))

	final, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.Len(t, final, 1)
	require.False(t, final[0].Exists)
	require.Empty(t, final[0].Rows)
}

func TestBranchHashmapItemCountInMemory(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 1, 2})
	valVec := buildStringVector(t, mp, []string{"one", "uno", "two"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.Equal(t, int64(0), bh.ItemCount())
	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))
	require.Equal(t, int64(3), bh.ItemCount())

	probeDup := buildInt64Vector(t, mp, []int64{1})
	defer probeDup.Free(mp)
	_, err = bh.PopByVectors([]*vector.Vector{probeDup}, true)
	require.NoError(t, err)
	require.Equal(t, int64(1), bh.ItemCount())

	probeSingle := buildInt64Vector(t, mp, []int64{2})
	defer probeSingle.Free(mp)
	_, err = bh.PopByVectors([]*vector.Vector{probeSingle}, true)
	require.NoError(t, err)
	require.Equal(t, int64(0), bh.ItemCount())
}

func TestBranchHashmapCompositeKey(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	key1 := buildInt64Vector(t, mp, []int64{1, 1, 2})
	key2 := buildStringVector(t, mp, []string{"a", "a", "b"})
	payload := buildInt64Vector(t, mp, []int64{10, 20, 30})
	defer key1.Free(mp)
	defer key2.Free(mp)
	defer payload.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{key1, key2, payload}, []int{0, 1}))

	probeKey1 := buildInt64Vector(t, mp, []int64{1, 2})
	probeKey2 := buildStringVector(t, mp, []string{"a", "b"})
	defer probeKey1.Free(mp)
	defer probeKey2.Free(mp)

	results, err := bh.GetByVectors([]*vector.Vector{probeKey1, probeKey2})
	require.NoError(t, err)
	require.Len(t, results, 2)

	require.True(t, results[0].Exists)
	require.Len(t, results[0].Rows, 2)

	firstRow, _, err := bh.DecodeRow(results[0].Rows[0])
	require.NoError(t, err)
	secondRow, _, err := bh.DecodeRow(results[0].Rows[1])
	require.NoError(t, err)

	values := [][]any{
		{firstRow[0], firstRow[1], firstRow[2]},
		{secondRow[0], secondRow[1], secondRow[2]},
	}

	require.ElementsMatch(t, [][]any{
		{int64(1), []byte("a"), int64(10)},
		{int64(1), []byte("a"), int64(20)},
	}, values)

	require.True(t, results[1].Exists)
	require.Len(t, results[1].Rows, 1)
	row, _, err := bh.DecodeRow(results[1].Rows[0])
	require.NoError(t, err)
	require.Equal(t, int64(2), row[0])
	require.Equal(t, []byte("b"), row[1])
	require.Equal(t, int64(30), row[2])
}

func TestBranchHashmapSpillAndRetrieve(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	allocator := newLimitedAllocator(80)
	bhIface, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapSpillRoot(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bhIface.Close())
	}()

	require.True(t, bhIface.CanProbeInMemory())

	key := buildInt64Vector(t, mp, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
	value := buildStringVector(t, mp, []string{"one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten"})
	defer key.Free(mp)
	defer value.Free(mp)

	require.NoError(t, bhIface.PutByVectors([]*vector.Vector{key, value}, []int{0}))
	require.False(t, bhIface.CanProbeInMemory())

	probe := buildInt64Vector(t, mp, []int64{9, 10})
	defer probe.Free(mp)

	results, err := bhIface.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.Len(t, results, 2)

	for i, expected := range []struct {
		key   int64
		value string
	}{
		{9, "nine"},
		{10, "ten"},
	} {
		require.Truef(t, results[i].Exists, "expected key %d to exist", expected.key)
		require.Len(t, results[i].Rows, 1)
		row, _, err := bhIface.DecodeRow(results[i].Rows[0])
		require.NoError(t, err)
		require.Equal(t, expected.key, row[0])
		require.Equal(t, []byte(expected.value), row[1])
	}
}

type failingSpillFile struct {
	spillFile
	failAt      int64
	truncateErr error
}

func (f failingSpillFile) WriteAt(p []byte, offset int64) (int, error) {
	if offset >= f.failAt {
		return 0, errors.New("injected spill write failure")
	}
	return f.spillFile.WriteAt(p, offset)
}

func (f failingSpillFile) Truncate(size int64) error {
	if f.truncateErr != nil {
		return f.truncateErr
	}
	return f.spillFile.Truncate(size)
}

type cancellationCheckingSpillFile struct {
	spillFile
	ctx context.Context
}

func (f cancellationCheckingSpillFile) ReadAt(p []byte, offset int64) (int, error) {
	if f.ctx.Err() != nil {
		return 0, errors.New("spill read attempted after cancellation")
	}
	return f.spillFile.ReadAt(p, offset)
}

func TestBranchHashmapFailedSpillDoesNotDuplicate(t *testing.T) {
	var keys [][]byte
	for i := 0; i < 10000 && len(keys) < 2; i++ {
		key := []byte(fmt.Sprintf("k%04d", i))
		if len(keys) == 0 || hashKey(key)%4 == hashKey(keys[0])%4 {
			keys = append(keys, key)
		}
	}
	require.Len(t, keys, 2)
	values := [][]byte{[]byte("a"), []byte("b")}
	initialSize := uint64(len(keys[0]) + len(values[0]) + len(keys[1]) + len(values[1]))
	bhIface, err := NewBranchHashmap(
		WithBranchHashmapAllocator(newLimitedAllocator(initialSize)),
		WithBranchHashmapSpillRoot(t.TempDir()),
		WithBranchHashmapShardCount(4),
		WithBranchHashmapSpillBucketCount(1),
		WithBranchHashmapSpillSegmentMaxBytes(uint64(spillEntryHeaderSize+len(keys[0])+len(values[0]))),
		withBranchHashmapRawEncodedKeys(),
	)
	require.NoError(t, err)
	bh := bhIface.(*branchHashmap)
	t.Cleanup(func() { require.NoError(t, bh.Close()) })
	initial := []preparedEntry{{key: keys[0], value: values[0]}, {key: keys[1], value: values[1]}}
	require.NoError(t, bh.flushPreparedEntries(t.Context(), make([][]int, bh.shardCount), initial))
	shard := bh.shards[int(hashKey(keys[0])%uint64(bh.shardCount))]
	store, err := shard.ensureSpillStore()
	require.NoError(t, err)
	file := store.file
	store.file = failingSpillFile{spillFile: file, failAt: int64(store.maxSegmentBytes)}

	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	trigger := buildInt64Vector(t, mp, []int64{999})
	t.Cleanup(func() { trigger.Free(mp) })
	require.Error(t, bh.PutByVectors([]*vector.Vector{trigger}, []int{0}))
	require.Equal(t, int64(2), bh.ItemCount())
	for i, key := range keys {
		got, err := bh.GetByEncodedKey(t.Context(), key)
		require.NoError(t, err)
		require.Equal(t, [][]byte{values[i]}, got.Rows)
	}

	store.file = file
	require.NoError(t, bh.PutByVectors([]*vector.Vector{trigger}, []int{0}))
	require.Equal(t, int64(3), bh.ItemCount())
	for i, key := range keys {
		got, err := bh.GetByEncodedKey(t.Context(), key)
		require.NoError(t, err)
		require.Equal(t, [][]byte{values[i]}, got.Rows)
	}
}

func TestSpillStoreAppendEntriesRollbackExistingSegment(t *testing.T) {
	store, err := newSpillStore(t.TempDir(), 1, 45)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.close()) })
	first := spillEntry{hash: 1, key: []byte("k1"), value: []byte("a")}
	require.NoError(t, store.appendEntries(t.Context(), 0, []spillEntry{first}))
	bucket := &store.buckets[0]
	require.Len(t, bucket.segments, 1)
	oldSize := bucket.segments[0].size
	file := store.file
	store.file = failingSpillFile{spillFile: file, failAt: store.nextOffset}
	next := []spillEntry{
		{hash: 2, key: []byte("k2"), value: []byte("b")},
		{hash: 3, key: []byte("k3"), value: []byte("c")},
	}
	require.Error(t, store.appendEntries(t.Context(), 0, next))
	require.Len(t, bucket.segments, 1)
	require.Equal(t, oldSize, bucket.segments[0].size)
	require.Equal(t, uint64(1), bucket.rowCount)
	require.Equal(t, uint64(1), store.stats.spilledEntries)
	info, err := os.Stat(file.Name())
	require.NoError(t, err)
	require.Equal(t, oldSize, info.Size())
	var keys []string
	var scan spillScanBuffer
	require.NoError(t, store.scanBucket(t.Context(), 0, scanReasonGet, &scan, func(_ uint64, key, _ []byte, _ uint64) (bool, error) {
		keys = append(keys, string(key))
		return false, nil
	}))
	require.Equal(t, []string{"k1"}, keys)
	store.file = file
	require.NoError(t, store.appendEntries(t.Context(), 0, next))
	keys = nil
	require.NoError(t, store.scanBucket(t.Context(), 0, scanReasonGet, &scan, func(_ uint64, key, _ []byte, _ uint64) (bool, error) {
		keys = append(keys, string(key))
		return false, nil
	}))
	require.Equal(t, []string{"k1", "k2", "k3"}, keys)
}

func TestSpillStoreRollbackFailureSealsReads(t *testing.T) {
	store, err := newSpillStore(t.TempDir(), 1, 45)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.close()) })
	entry := spillEntry{hash: 1, key: []byte("k1"), value: []byte("a")}
	require.NoError(t, store.appendEntries(t.Context(), 0, []spillEntry{entry}))
	store.file = failingSpillFile{
		spillFile: store.file, truncateErr: errors.New("injected rollback failure"),
	}
	require.Error(t, store.appendEntries(t.Context(), 0, []spillEntry{entry}))
	require.Error(t, store.failed)
	var rows [][]byte
	require.ErrorIs(t, store.collect(t.Context(), 0, entry.hash, entry.key, &rows, nil, true, scanReasonGet), store.failed)
	require.Empty(t, rows)
}

func TestBranchHashmapPoisonedShardDoesNotPartiallyConsume(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	keys := buildInt64Vector(t, mp, []int64{1, 2, 3, 4, 5, 6, 7, 8})
	t.Cleanup(func() { keys.Free(mp) })
	bhIface, err := NewBranchHashmap(WithBranchHashmapShardCount(4))
	require.NoError(t, err)
	bh := bhIface.(*branchHashmap)
	t.Cleanup(func() { require.NoError(t, bh.Close()) })
	require.NoError(t, bh.PutByVectors([]*vector.Vector{keys}, []int{0}))
	encoded := collectInt64EncodedKeys(t, bh)
	healthyKey := int64(1)
	poisonedKey := int64(0)
	for key := int64(2); key <= 8; key++ {
		if hashKey(encoded[key])%4 != hashKey(encoded[healthyKey])%4 {
			poisonedKey = key
			break
		}
	}
	require.NotZero(t, poisonedKey)
	shard := bh.shards[int(hashKey(encoded[poisonedKey])%4)]
	store, err := shard.ensureSpillStore()
	require.NoError(t, err)
	store.failed = errors.New("spill rollback failed")
	probe := buildInt64Vector(t, mp, []int64{healthyKey, poisonedKey})
	t.Cleanup(func() { probe.Free(mp) })
	_, err = bh.PopByVectors([]*vector.Vector{probe}, true)
	require.ErrorIs(t, err, store.failed)
	checkHealthy := func() {
		got, err := bh.GetByEncodedKey(t.Context(), encoded[healthyKey])
		require.NoError(t, err)
		require.Len(t, got.Rows, 1)
	}
	checkHealthy()
	_, err = bh.PopByVectorsStream(t.Context(), []*vector.Vector{probe}, true, nil)
	require.ErrorIs(t, err, store.failed)
	checkHealthy()
	_, err = bh.Migrate(t.Context(), []int{0}, 2)
	require.ErrorIs(t, err, store.failed)
	checkHealthy()
}

func TestBranchHashmapPopByVectorsSpilled(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	allocator := newLimitedAllocator(80)
	bhIface, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapSpillRoot(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bhIface.Close())
	}()

	key := buildInt64Vector(t, mp, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
	value := buildStringVector(t, mp, []string{"one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten"})
	defer key.Free(mp)
	defer value.Free(mp)

	require.NoError(t, bhIface.PutByVectors([]*vector.Vector{key, value}, []int{0}))

	probe := buildInt64Vector(t, mp, []int64{9, 10})
	defer probe.Free(mp)

	results, err := bhIface.PopByVectors([]*vector.Vector{probe}, true)
	require.NoError(t, err)
	require.Len(t, results, 2)
	for i, expected := range []struct {
		key   int64
		value string
	}{
		{9, "nine"},
		{10, "ten"},
	} {
		require.Truef(t, results[i].Exists, "expected key %d to exist", expected.key)
		require.Len(t, results[i].Rows, 1)
		row, _, err := bhIface.DecodeRow(results[i].Rows[0])
		require.NoError(t, err)
		require.Equal(t, expected.key, row[0])
		require.Equal(t, []byte(expected.value), row[1])
	}

	after, err := bhIface.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.False(t, after[0].Exists)
	require.False(t, after[1].Exists)
}

func TestBranchHashmapSpillScanFindsRowsAppendedAfterRemoval(t *testing.T) {
	const bucket, otherBucket uint32 = 0, 1
	store, err := newSpillStore(t.TempDir(), 2, 3*(spillEntryHeaderSize+2))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.close()) })

	appendRow := func(bucket uint32, key, value string) {
		t.Helper()
		encoded := []byte(key)
		require.NoError(t, store.appendEntries(t.Context(), bucket, []spillEntry{
			{hash: hashKey(encoded), key: encoded, value: []byte(value)},
		}))
	}
	pop := func(key, value string) {
		t.Helper()
		var rows [][]byte
		encoded := []byte(key)
		require.NoError(t, store.collect(t.Context(), bucket, hashKey(encoded), encoded, &rows,
			newRemovalPlan(false), true, scanReasonPop))
		require.Equal(t, [][]byte{[]byte(value)}, rows)
	}
	collect := func(bucket uint32) map[string]string {
		t.Helper()
		rows := make(map[string]string)
		var scan spillScanBuffer
		require.NoError(t, store.forEachEntry(t.Context(), bucket, &scan, func(key, value []byte) error {
			rows[string(key)] = string(value)
			return nil
		}))
		return rows
	}

	appendRow(bucket, "a", "1")
	appendRow(otherBucket, "x", "8")
	appendRow(bucket, "b", "2")
	pop("a", "1")
	pop("b", "2")

	appendRow(bucket, "c", "3")
	appendRow(bucket, "d", "4")
	appendRow(otherBucket, "y", "9")
	require.Equal(t, map[string]string{"c": "3", "d": "4"}, collect(bucket))
	pop("d", "4")
	require.Equal(t, map[string]string{"c": "3"}, collect(bucket))
	pop("c", "3")
	require.Empty(t, collect(bucket))

	appendRow(bucket, "e", "5")
	require.Equal(t, map[string]string{"e": "5"}, collect(bucket))
	require.Equal(t, map[string]string{"x": "8", "y": "9"}, collect(otherBucket))
}

func TestBranchHashmapSpillWriteFailureRejectsReads(t *testing.T) {
	store, err := newSpillStore(t.TempDir(), 1, 0)
	require.NoError(t, err)
	rows := []spillEntry{{hash: hashKey([]byte("a")), key: []byte("a"), value: []byte("1")}}
	require.NoError(t, store.appendEntries(t.Context(), 0, rows))
	require.NoError(t, store.file.Close())

	require.ErrorIs(t, store.appendEntries(t.Context(), 0, rows), os.ErrClosed)
	var scan spillScanBuffer
	require.ErrorIs(t, store.forEachEntry(t.Context(), 0, &scan, func(_, _ []byte) error {
		t.Error("read returned a row after a spill write failed")
		return nil
	}), os.ErrClosed)
}

func TestBranchHashmapPopByVectorsPartialSpilled(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	allocator := newLimitedAllocator(80)
	bhIface, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapSpillRoot(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bhIface.Close())
	}()

	keys := make([]int64, 10)
	for i := range keys {
		keys[i] = 1
	}
	values := []string{"one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten"}

	keyVec := buildInt64Vector(t, mp, keys)
	valVec := buildStringVector(t, mp, values)
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	require.NoError(t, bhIface.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	probe := buildInt64Vector(t, mp, []int64{1})
	defer probe.Free(mp)

	results, err := bhIface.PopByVectors([]*vector.Vector{probe}, false)
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.True(t, results[0].Exists)
	require.Len(t, results[0].Rows, 1)

	after, err := bhIface.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.Len(t, after, 1)
	require.True(t, after[0].Exists)
	require.Len(t, after[0].Rows, 9)

	_, err = bhIface.PopByVectors([]*vector.Vector{probe}, true)
	require.NoError(t, err)

	final, err := bhIface.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.Len(t, final, 1)
	require.False(t, final[0].Exists)
	require.Empty(t, final[0].Rows)
}

func TestBranchHashmapProjectChangeKey(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 2, 3, 4})
	altVec := buildStringVector(t, mp, []string{"a", "b", "a", "c"})
	payload := buildInt64Vector(t, mp, []int64{10, 20, 30, 40})
	defer keyVec.Free(mp)
	defer altVec.Free(mp)
	defer payload.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer bh.Close()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, altVec, payload}, []int{0}))

	projectedIface, err := bh.Project([]int{1}, 0)
	require.NoError(t, err)
	projected := projectedIface
	defer projected.Close()

	probe := buildStringVector(t, mp, []string{"a", "b", "c"})
	defer probe.Free(mp)

	results, err := projected.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.Len(t, results, 3)

	require.True(t, results[0].Exists)
	require.Len(t, results[0].Rows, 2)
	for _, row := range results[0].Rows {
		tuple, _, err := projected.DecodeRow(row)
		require.NoError(t, err)
		require.Equal(t, []byte("a"), tuple[1])
	}

	require.True(t, results[1].Exists)
	require.Len(t, results[1].Rows, 1)
	row, _, err := projected.DecodeRow(results[1].Rows[0])
	require.NoError(t, err)
	require.Equal(t, []byte("b"), row[1])

	require.True(t, results[2].Exists)
	require.Len(t, results[2].Rows, 1)
	row, _, err = projected.DecodeRow(results[2].Rows[0])
	require.NoError(t, err)
	require.Equal(t, []byte("c"), row[1])
}

func TestBranchHashmapDecimal256DecodedReencodePaths(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	decimalTyp := types.New(types.T_decimal256, 65, 30)
	amountA := mustParseDecimal256(t, decimalTyp, "12345678901234567890123456789012345.123456789012345678901234567890")
	amountB := mustParseDecimal256(t, decimalTyp, "-22345678901234567890123456789012345.123456789012345678901234567890")

	t.Run("project", func(t *testing.T) {
		idVec := buildInt64Vector(t, mp, []int64{1, 2})
		amountVec := buildDecimal256Vector(t, mp, decimalTyp, []types.Decimal256{amountA, amountB})
		payloadVec := buildStringVector(t, mp, []string{"a", "b"})
		defer idVec.Free(mp)
		defer amountVec.Free(mp)
		defer payloadVec.Free(mp)

		bh, err := NewBranchHashmap()
		require.NoError(t, err)
		defer bh.Close()

		require.NoError(t, bh.PutByVectors([]*vector.Vector{idVec, amountVec, payloadVec}, []int{0}))

		projected, err := bh.Project([]int{1}, 1)
		require.NoError(t, err)
		defer projected.Close()

		probe := buildDecimal256Vector(t, mp, decimalTyp, []types.Decimal256{amountA})
		defer probe.Free(mp)

		results, err := projected.GetByVectors([]*vector.Vector{probe})
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.True(t, results[0].Exists)
		require.Len(t, results[0].Rows, 1)

		tuple, _, err := projected.DecodeRow(results[0].Rows[0])
		require.NoError(t, err)
		require.Equal(t, types.EncodeDecimal256(&amountA), tuple[1])
	})

	t.Run("pop full value", func(t *testing.T) {
		amountVec := buildDecimal256Vector(t, mp, decimalTyp, []types.Decimal256{amountA, amountB})
		payloadVec := buildStringVector(t, mp, []string{"a", "b"})
		defer amountVec.Free(mp)
		defer payloadVec.Free(mp)

		bh, err := NewBranchHashmap()
		require.NoError(t, err)
		defer bh.Close()

		require.NoError(t, bh.PutByVectors([]*vector.Vector{amountVec, payloadVec}, []int{0}))

		probe := buildDecimal256Vector(t, mp, decimalTyp, []types.Decimal256{amountA})
		defer probe.Free(mp)

		results, err := bh.GetByVectors([]*vector.Vector{probe})
		require.NoError(t, err)
		require.True(t, results[0].Exists)
		require.Len(t, results[0].Rows, 1)

		removed, err := bh.PopByEncodedFullValue(t.Context(), results[0].Rows[0], true)
		require.NoError(t, err)
		require.True(t, removed.Exists)
		require.Len(t, removed.Rows, 1)

		after, err := bh.GetByVectors([]*vector.Vector{probe})
		require.NoError(t, err)
		require.False(t, after[0].Exists)
	})

	t.Run("pop exact full value", func(t *testing.T) {
		amountVec := buildDecimal256Vector(t, mp, decimalTyp, []types.Decimal256{amountA, amountA})
		payloadVec := buildStringVector(t, mp, []string{"one", "two"})
		defer amountVec.Free(mp)
		defer payloadVec.Free(mp)

		bh, err := NewBranchHashmap()
		require.NoError(t, err)
		defer bh.Close()

		require.NoError(t, bh.PutByVectors([]*vector.Vector{amountVec, payloadVec}, []int{0}))

		probe := buildDecimal256Vector(t, mp, decimalTyp, []types.Decimal256{amountA})
		defer probe.Free(mp)

		results, err := bh.GetByVectors([]*vector.Vector{probe})
		require.NoError(t, err)
		require.True(t, results[0].Exists)
		require.Len(t, results[0].Rows, 2)

		valueCopy := append([]byte(nil), results[0].Rows[0]...)
		removed, err := bh.PopByEncodedFullValueExact(t.Context(), valueCopy, false)
		require.NoError(t, err)
		require.Equal(t, 1, removed)

		after, err := bh.GetByVectors([]*vector.Vector{probe})
		require.NoError(t, err)
		require.True(t, after[0].Exists)
		require.Len(t, after[0].Rows, 1)
	})
}

func TestBranchHashmapPopByEncodedFullValues(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	key1 := buildInt64Vector(t, mp, []int64{1, 1, 2})
	val := buildStringVector(t, mp, []string{"a", "b", "c"})
	key2 := buildInt64Vector(t, mp, []int64{5, 5, 6})
	defer key1.Free(mp)
	defer val.Free(mp)
	defer key2.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer bh.Close()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{key1, val, key2}, []int{0, 2}))

	probe := buildInt64Vector(t, mp, []int64{1, 2})
	probe2 := buildInt64Vector(t, mp, []int64{5, 6})
	defer probe.Free(mp)
	defer probe2.Free(mp)

	results, err := bh.GetByVectors([]*vector.Vector{probe, probe2})
	require.NoError(t, err)
	require.True(t, results[0].Exists)
	require.Len(t, results[0].Rows, 2)
	require.True(t, results[1].Exists)
	require.Len(t, results[1].Rows, 1)

	removed, err := bh.PopByEncodedFullValue(t.Context(), results[0].Rows[0], true)
	require.NoError(t, err)
	require.True(t, removed.Exists)
	require.Len(t, removed.Rows, 2)

	after, err := bh.GetByVectors([]*vector.Vector{probe, probe2})
	require.NoError(t, err)
	require.False(t, after[0].Exists)
	require.True(t, after[1].Exists)
}

func TestBranchHashmapProjectIndependence(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 2})
	valVec := buildStringVector(t, mp, []string{"one", "two"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer bh.Close()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	projectedIface, err := bh.Project([]int{1}, 1)
	require.NoError(t, err)
	projected := projectedIface
	defer projected.Close()

	// Mutate the source map.
	probe := buildInt64Vector(t, mp, []int64{1})
	defer probe.Free(mp)
	_, err = bh.PopByVectors([]*vector.Vector{probe}, true)
	require.NoError(t, err)

	stringProbe := buildStringVector(t, mp, []string{"one"})
	defer stringProbe.Free(mp)

	after, err := projected.GetByVectors([]*vector.Vector{stringProbe})
	require.NoError(t, err)
	require.Len(t, after, 1)
	require.True(t, after[0].Exists)
	require.Len(t, after[0].Rows, 1)
}

func TestBranchHashmapMigrate(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	rowCnt := 1024
	keys := make([]int64, rowCnt)
	vals := make([]string, rowCnt)
	for i := 0; i < rowCnt; i++ {
		keys[i] = int64(i % 16)
		vals[i] = fmt.Sprintf("v-%d", i)
	}
	keyVec := buildInt64Vector(t, mp, keys)
	valVec := buildStringVector(t, mp, vals)
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer bh.Close()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	projectedIface, err := bh.Migrate(t.Context(), []int{1}, runtime.NumCPU())
	require.NoError(t, err)
	projected := projectedIface
	defer projected.Close()

	require.Equal(t, int64(0), bh.ItemCount())

	for g := 0; g < 16; g++ {
		probe := buildStringVector(t, mp, []string{fmt.Sprintf("v-%d", g)})
		res, err := projected.GetByVectors([]*vector.Vector{probe})
		probe.Free(mp)
		require.NoError(t, err)
		require.Len(t, res, 1)
		require.Truef(t, res[0].Exists, "missing group %d", g)
	}

	// Source should be empty.
	emptyProbe := buildInt64Vector(t, mp, []int64{0, 1, 2})
	defer emptyProbe.Free(mp)
	emptyResults, err := bh.GetByVectors([]*vector.Vector{emptyProbe})
	require.NoError(t, err)
	for _, r := range emptyResults {
		require.False(t, r.Exists)
	}
}

func TestBranchHashmapProjectParallelism(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	rowCnt := 2000
	keys := make([]int64, rowCnt)
	alts := make([]int64, rowCnt)
	for i := 0; i < rowCnt; i++ {
		keys[i] = int64(i)
		alts[i] = int64(rowCnt - i)
	}
	keyVec := buildInt64Vector(t, mp, keys)
	altVec := buildInt64Vector(t, mp, alts)
	defer keyVec.Free(mp)
	defer altVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer bh.Close()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, altVec}, []int{0}))

	serialIface, err := bh.Project([]int{1}, 1)
	require.NoError(t, err)
	defer serialIface.Close()

	parallelIface, err := bh.Project([]int{1}, runtime.NumCPU())
	require.NoError(t, err)
	defer parallelIface.Close()

	serialKeys := collectInt64EncodedKeys(t, serialIface)
	parallelKeys := collectInt64EncodedKeys(t, parallelIface)
	require.Equal(t, serialKeys, parallelKeys)
}

func TestBranchHashmapProjectSpilled(t *testing.T) {
	t.Run("project", func(t *testing.T) {
		testBranchHashmapRekeySpilled(t, false)
	})
	t.Run("migrate", func(t *testing.T) {
		testBranchHashmapRekeySpilled(t, true)
	})
}

func testBranchHashmapRekeySpilled(t *testing.T, consume bool) {
	t.Helper()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	allocator := newLimitedAllocator(64)
	bhIface, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapSpillRoot(t.TempDir()),
	)
	require.NoError(t, err)
	bh := bhIface
	defer bh.Close()

	rowCnt := 20
	keys := make([]int64, rowCnt)
	vals := make([]int64, rowCnt)
	for i := 0; i < rowCnt; i++ {
		keys[i] = int64(i)
		vals[i] = int64(i % 3)
	}
	keyVec := buildInt64Vector(t, mp, keys)
	valVec := buildInt64Vector(t, mp, vals)
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))
	require.False(t, bh.CanProbeInMemory())

	var projectedIface BranchHashmap
	if consume {
		projectedIface, err = bh.Migrate(t.Context(), []int{1}, runtime.NumCPU())
	} else {
		projectedIface, err = bh.Project([]int{1}, runtime.NumCPU())
	}
	require.NoError(t, err)
	defer projectedIface.Close()

	for i := 0; i < 3; i++ {
		probe := buildInt64Vector(t, mp, []int64{int64(i)})
		results, err := projectedIface.GetByVectors([]*vector.Vector{probe})
		probe.Free(mp)
		require.NoError(t, err)
		require.True(t, results[0].Exists)
		var got []int64
		for _, row := range results[0].Rows {
			tuple, _, err := projectedIface.DecodeRow(row)
			require.NoError(t, err)
			require.Equal(t, int64(i), tuple[1])
			got = append(got, tuple[0].(int64))
		}
		var want []int64
		for row := i; row < rowCnt; row += 3 {
			want = append(want, int64(row))
		}
		require.ElementsMatch(t, want, got)
	}

	sourceKeys := buildInt64Vector(t, mp, []int64{0, 3, 14})
	defer sourceKeys.Free(mp)
	source, err := bh.GetByVectors([]*vector.Vector{sourceKeys})
	require.NoError(t, err)
	for i, result := range source {
		require.Equal(t, !consume, result.Exists, "source probe %d", i)
	}
}

type cancelOnHashmapAllocation struct {
	malloc.Allocator
	cancel context.CancelFunc
}

func (a cancelOnHashmapAllocation) Allocate(size uint64, hints malloc.Hints) ([]byte, malloc.Deallocator, error) {
	a.cancel()
	return a.Allocator.Allocate(size, hints)
}

func TestBranchHashmapMigrateCancelsBeforeRemovedSpillRecord(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	// The second live row forces the migration worker to flush and allocate
	// before it reaches the trailing, deleted spill record.
	payload := strings.Repeat("x", projectBatchBytes/maxShardCount)
	keys := buildInt64Vector(t, mp, []int64{1, 1, 1})
	defer keys.Free(mp)
	values := buildStringVector(t, mp, []string{payload, payload, "deleted"})
	defer values.Free(mp)

	const memoryLimit = 4 * mpool.MB
	allocator := newLimitedAllocator(memoryLimit)
	bh, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapShardCount(maxShardCount),
		WithBranchHashmapSpillRoot(t.TempDir()),
		WithBranchHashmapSpillBucketCount(1),
		WithBranchHashmapSpillSegmentMaxBytes(1),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, bh.Close()) }()
	require.NoError(t, bh.PutByVectors([]*vector.Vector{keys, values}, []int{0}))

	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeInt64(1)
	key := packer.Bytes()
	source := bh.(*branchHashmap)
	shard := source.shards[hashKey(key)%uint64(source.shardCount)]
	shard.lock()
	_, _, err = shard.spillLocked(t.Context(), 1)
	shard.unlock()
	require.NoError(t, err)
	require.NotNil(t, shard.spill)

	packer.EncodeStringType([]byte("deleted"))
	removed, err := bh.PopByEncodedKeyValue(t.Context(), key, packer.Bytes(), false)
	require.NoError(t, err)
	require.Equal(t, 1, removed)

	// An attempted read after cancellation would return EOF instead of the
	// cancellation error. The first two segments are still readable.
	segments := shard.spill.buckets[0].segments
	require.NoError(t, os.Truncate(shard.spill.file.Name(), segments[len(segments)-1].offset))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	source.allocator = cancelOnHashmapAllocation{Allocator: allocator, cancel: cancel}
	target, err := bh.Migrate(ctx, []int{1}, 1)
	if target != nil {
		defer func() { require.NoError(t, target.Close()) }()
	}
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, target)
	available, _ := allocator.Acquire(0)
	require.EqualValues(t, memoryLimit, available)
}

func TestBranchHashmapMigrateStopsOnCancellation(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	keys := buildInt64Vector(t, mp, []int64{1, 2})
	defer keys.Free(mp)
	values := buildStringVector(t, mp, []string{"one", "two"})
	defer values.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer bh.Close()
	require.NoError(t, bh.PutByVectors([]*vector.Vector{keys, values}, []int{0}))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	target, err := bh.Migrate(ctx, []int{1}, 1)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, target)
	result, err := bh.GetByVectors([]*vector.Vector{keys})
	require.NoError(t, err)
	for i, expected := range []string{"one", "two"} {
		require.True(t, result[i].Exists)
		tuple, _, err := bh.DecodeRow(result[i].Rows[0])
		require.NoError(t, err)
		require.Equal(t, []byte(expected), tuple[1])
	}
}

func TestBranchHashmapProjectInvalidKey(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1})
	defer keyVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer bh.Close()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec}, []int{0}))

	_, err = bh.Project([]int{2}, 0)
	require.Error(t, err)
}

func TestBranchHashmapProjectClosed(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1})
	defer keyVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	require.NoError(t, bh.Close())

	_, err = bh.Project([]int{0}, 0)
	require.Nil(t, err)
}

func TestBranchHashmapPutRejectsAllocationCompletedAfterClose(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	allocator := newBlockingAllocator()
	bh, err := NewBranchHashmap(WithBranchHashmapAllocator(allocator))
	require.NoError(t, err)

	key := buildInt64Vector(t, mp, []int64{1})
	defer key.Free(mp)

	putDone := make(chan error, 1)
	go func() {
		putDone <- bh.PutByVectors([]*vector.Vector{key}, []int{0})
	}()

	select {
	case <-allocator.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("PutByVectors did not reach allocator")
	}

	require.NoError(t, bh.Close())
	close(allocator.release)

	select {
	case err := <-putDone:
		require.ErrorContains(t, err, "branchHashmap is closed")
	case <-time.After(5 * time.Second):
		t.Fatal("PutByVectors did not return after allocator was released")
	}

	require.NoError(t, bh.Close())
	require.Zero(t, allocator.retainedBytes())
}

func TestBranchHashmapPutDoesNotSpillAfterClose(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	allocator := newBlockingNilFirstAllocator()
	spillRoot := t.TempDir()
	bh, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapSpillRoot(spillRoot),
	)
	require.NoError(t, err)

	key := buildInt64Vector(t, mp, []int64{1})
	defer key.Free(mp)

	putDone := make(chan error, 1)
	go func() {
		putDone <- bh.PutByVectors([]*vector.Vector{key}, []int{0})
	}()

	select {
	case <-allocator.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("PutByVectors did not reach allocator")
	}

	require.NoError(t, bh.Close())
	close(allocator.release)

	select {
	case err := <-putDone:
		require.ErrorContains(t, err, "branchHashmap is closed")
	case <-time.After(5 * time.Second):
		t.Fatal("PutByVectors did not return after allocator was released")
	}

	entries, err := os.ReadDir(spillRoot)
	require.NoError(t, err)
	require.Empty(t, entries)
	for _, shard := range bh.(*branchHashmap).shards {
		require.Nil(t, shard.spill)
		require.Empty(t, shard.spillDir)
	}
	require.Zero(t, allocator.retainedBytes())
}

func TestBranchHashmapItemCountSpilled(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	allocator := newLimitedAllocator(80)
	bhIface, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapSpillRoot(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bhIface.Close())
	}()

	keys := []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	vals := []string{"one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten"}

	keyVec := buildInt64Vector(t, mp, keys)
	valVec := buildStringVector(t, mp, vals)
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	require.Equal(t, int64(0), bhIface.ItemCount())
	require.NoError(t, bhIface.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))
	require.Equal(t, int64(len(keys)), bhIface.ItemCount())

	probe := buildInt64Vector(t, mp, []int64{3, 10})
	defer probe.Free(mp)

	_, err = bhIface.PopByVectors([]*vector.Vector{probe}, true)
	require.NoError(t, err)
	require.Equal(t, int64(len(keys)-2), bhIface.ItemCount())
}

func TestBranchHashmapForEach(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keys := []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	values := []string{"one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten"}

	keyVec := buildInt64Vector(t, mp, keys)
	valVec := buildStringVector(t, mp, values)
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	allocator := newLimitedAllocator(80)
	bhIface, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapSpillRoot(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bhIface.Close())
	}()

	require.NoError(t, bhIface.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	collected := make(map[int64][]string)
	err = bhIface.ForEachShardParallel(func(cursor ShardCursor) error {
		return cursor.ForEach(t.Context(), func(key []byte, row []byte) error {
			tuple, _, err := bhIface.DecodeRow(key)
			require.NoError(t, err)
			require.Len(t, tuple, 1)
			keyVal, ok := tuple[0].(int64)
			require.True(t, ok)

			rowTuple, _, err := bhIface.DecodeRow(row)
			require.NoError(t, err)
			require.Len(t, rowTuple, 2)
			valueBytes, ok := rowTuple[1].([]byte)
			require.True(t, ok)
			collected[keyVal] = append(collected[keyVal], string(valueBytes))
			return nil
		})
	}, 1)
	require.NoError(t, err)

	require.Len(t, collected, len(keys))
	for idx, key := range keys {
		require.Equal(t, []string{values[idx]}, collected[key])
	}
}

func TestBranchHashmapForEachShardParallelRespectsParallelism(t *testing.T) {
	oldBudget := system.GoMaxProcs()
	t.Cleanup(func() { system.SetGoMaxProcs(oldBudget) })
	for _, tc := range []struct {
		name                    string
		budget, requested, want int
	}{
		{"explicit", 4, 2, 2}, {"default", 2, 0, 2},
		{"negative default", 1, -1, 1}, {"explicit exceeds budget", 1, 3, 3},
		{"shard bound", 8, 0, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			system.SetGoMaxProcs(tc.budget)
			bh, err := NewBranchHashmap(WithBranchHashmapShardCount(4))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, bh.Close()) })
			entered := make(chan struct{}, 4)
			release := make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			var current, peak atomic.Int32
			var visits [4]atomic.Int32
			sentinel := moerr.NewInternalErrorNoCtx("iteration callback failed")
			done := make(chan error, 1)
			joined := false
			defer func() {
				unblock()
				if !joined {
					select {
					case <-done:
					case <-time.After(10 * time.Second):
						t.Error("iteration cleanup did not finish")
					}
				}
			}()
			go func() {
				done <- bh.ForEachShardParallel(func(cursor ShardCursor) error {
					visits[cursor.(*shardCursor).shard.id].Add(1)
					cur := current.Add(1)
					for seen := peak.Load(); cur > seen; seen = peak.Load() {
						if peak.CompareAndSwap(seen, cur) {
							break
						}
					}
					entered <- struct{}{}
					<-release
					current.Add(-1)
					if tc.name == "default" {
						return sentinel
					}
					return nil
				}, tc.requested)
			}()
			timer := time.NewTimer(10 * time.Second)
			defer timer.Stop()
			for i := 0; i < tc.want; i++ {
				select {
				case <-entered:
				case <-timer.C:
					t.Fatal("workers did not reach barrier")
				}
			}
			require.Equal(t, int32(tc.want), current.Load())
			unblock()
			select {
			case err := <-done:
				joined = true
				if tc.name == "default" {
					require.ErrorIs(t, err, sentinel)
				} else {
					require.NoError(t, err)
				}
			case <-timer.C:
				t.Fatal("iteration did not finish")
			}
			require.Equal(t, int32(tc.want), peak.Load())
			require.Zero(t, current.Load())
			for i := range visits {
				require.Equal(t, int32(1), visits[i].Load())
			}
			// Failure must leave each shard usable after the iteration joins.
			require.NoError(t, bh.ForEachShardParallel(func(ShardCursor) error { return nil }, 0))
		})
	}
}

func TestBranchHashmapSerialIterationStopsOnError(t *testing.T) {
	bh, err := NewBranchHashmap(WithBranchHashmapShardCount(2))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, bh.Close()) })
	sentinel := errors.New("first shard failed")
	visits := 0
	err = bh.ForEachShardParallel(func(ShardCursor) error {
		visits++
		return sentinel
	}, 1)
	require.ErrorIs(t, err, sentinel)
	require.Equal(t, 1, visits, "later shards must not run after failure")
	visits = 0
	require.PanicsWithValue(t, sentinel, func() {
		_ = bh.ForEachShardParallel(func(ShardCursor) error {
			visits++
			panic(sentinel)
		}, 1)
	})
	require.Equal(t, 1, visits)
	visits = 0
	require.NoError(t, bh.ForEachShardParallel(func(ShardCursor) error {
		visits++
		return nil
	}, 1))
	require.Equal(t, bh.ShardCount(), visits, "iteration guards must be released for reuse")
}

func TestBranchHashmapForEachShardParallelSerialPop(t *testing.T) {
	testBranchHashmapForEachShardParallelPop(t, 1)
}

func TestBranchHashmapForEachShardParallelConcurrentPop(t *testing.T) {
	testBranchHashmapForEachShardParallelPop(t, runtime.NumCPU())
}

func TestBranchHashmapForEachShardPop(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 2, 3})
	valVec := buildStringVector(t, mp, []string{"one", "two", "three"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	err = bh.ForEachShardParallel(func(cursor ShardCursor) error {
		return cursor.ForEach(t.Context(), func(key []byte, _ []byte) error {
			keyCopy := append([]byte(nil), key...)
			res, err := cursor.PopByEncodedKey(t.Context(), keyCopy, true)
			require.NoError(t, err)
			require.True(t, res.Exists)
			require.Len(t, res.Rows, 1)
			return nil
		})
	}, 1)
	require.NoError(t, err)

	probe := buildInt64Vector(t, mp, []int64{1, 2, 3})
	defer probe.Free(mp)

	results, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	for _, res := range results {
		require.False(t, res.Exists)
	}
}

func testBranchHashmapForEachShardParallelPop(t *testing.T, parallelism int) {
	t.Helper()

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 2, 3, 4})
	valVec := buildStringVector(t, mp, []string{"one", "two", "three", "four"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	err = bh.ForEachShardParallel(func(cursor ShardCursor) error {
		return cursor.ForEach(t.Context(), func(key []byte, _ []byte) error {
			keyCopy := append([]byte(nil), key...)
			res, err := cursor.PopByEncodedKey(t.Context(), keyCopy, true)
			require.NoError(t, err)
			require.True(t, res.Exists)
			require.Len(t, res.Rows, 1)
			return nil
		})
	}, parallelism)
	require.NoError(t, err)

	probe := buildInt64Vector(t, mp, []int64{1, 2, 3, 4})
	defer probe.Free(mp)

	results, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	for _, res := range results {
		require.False(t, res.Exists)
	}
}

func TestBranchHashmapPopByEncodedKeyInMemory(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 1, 2})
	valVec := buildStringVector(t, mp, []string{"one", "uno", "two"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	encodedKeys := collectInt64EncodedKeys(t, bh)
	encodedKey, ok := encodedKeys[1]
	require.True(t, ok, "expected encoded key for value 1 from ForEach")

	popOnce, err := bh.PopByEncodedKey(t.Context(), encodedKey, false)
	require.NoError(t, err)
	require.True(t, popOnce.Exists)
	require.Len(t, popOnce.Rows, 1)

	firstRow, _, err := bh.DecodeRow(popOnce.Rows[0])
	require.NoError(t, err)
	require.Equal(t, int64(1), firstRow[0])
	firstValueBytes, ok := firstRow[1].([]byte)
	require.True(t, ok)
	firstValue := string(firstValueBytes)

	probe := buildInt64Vector(t, mp, []int64{1})
	defer probe.Free(mp)

	remaining, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.True(t, remaining[0].Exists)
	require.Len(t, remaining[0].Rows, 1)

	popRest, err := bh.PopByEncodedKey(t.Context(), encodedKey, true)
	require.NoError(t, err)
	require.True(t, popRest.Exists)
	require.Len(t, popRest.Rows, 1)
	secondRow, _, err := bh.DecodeRow(popRest.Rows[0])
	require.NoError(t, err)
	require.Equal(t, int64(1), secondRow[0])
	secondValueBytes, ok := secondRow[1].([]byte)
	require.True(t, ok)
	secondValue := string(secondValueBytes)
	require.NotEqual(t, firstValue, secondValue, "expected PopByEncodedKey to remove different rows on repeated calls")

	final, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.False(t, final[0].Exists)
	require.Empty(t, final[0].Rows)
}

func TestBranchHashmapGetByEncodedKey(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 1, 2})
	valVec := buildStringVector(t, mp, []string{"one", "uno", "two"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	encodedKeys := collectInt64EncodedKeys(t, bh)
	encodedKey, ok := encodedKeys[1]
	require.True(t, ok)

	got, err := bh.GetByEncodedKey(t.Context(), encodedKey)
	require.NoError(t, err)
	require.True(t, got.Exists)
	require.Len(t, got.Rows, 2)

	values := make(map[string]struct{}, len(got.Rows))
	for _, row := range got.Rows {
		tuple, _, err := bh.DecodeRow(row)
		require.NoError(t, err)
		require.Equal(t, int64(1), tuple[0])
		valueBytes, ok := tuple[1].([]byte)
		require.True(t, ok)
		values[string(valueBytes)] = struct{}{}
	}
	require.Len(t, values, 2)
	_, ok = values["one"]
	require.True(t, ok)
	_, ok = values["uno"]
	require.True(t, ok)
}

func TestBranchHashmapPopByEncodedKeyValue(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 1, 1})
	valVec := buildStringVector(t, mp, []string{"one", "uno", "eins"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	var (
		keyCopy      []byte
		valueCopy    []byte
		removedValue string
	)
	err = bh.ForEachShardParallel(func(cursor ShardCursor) error {
		return cursor.ForEach(t.Context(), func(key []byte, row []byte) error {
			if len(row) == 0 || len(keyCopy) > 0 {
				return nil
			}
			keyCopy = append([]byte(nil), key...)
			valueCopy = append([]byte(nil), row...)
			tuple, _, err := bh.DecodeRow(valueCopy)
			require.NoError(t, err)
			valueBytes, ok := tuple[1].([]byte)
			require.True(t, ok)
			removedValue = string(valueBytes)
			return nil
		})
	}, 1)
	require.NoError(t, err)
	require.NotEmpty(t, keyCopy)
	require.NotEmpty(t, valueCopy)

	removed, err := bh.PopByEncodedKeyValue(t.Context(), keyCopy, valueCopy, false)
	require.NoError(t, err)
	require.Equal(t, 1, removed)

	probe := buildInt64Vector(t, mp, []int64{1})
	defer probe.Free(mp)

	results, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.True(t, results[0].Exists)
	require.Len(t, results[0].Rows, 2)
	for _, row := range results[0].Rows {
		tuple, _, err := bh.DecodeRow(row)
		require.NoError(t, err)
		valueBytes, ok := tuple[1].([]byte)
		require.True(t, ok)
		require.NotEqual(t, removedValue, string(valueBytes))
	}
}

func TestBranchHashmapPopByVectorsStreamInMemory(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 1, 2})
	valVec := buildStringVector(t, mp, []string{"one", "uno", "two"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	probe := buildInt64Vector(t, mp, []int64{1, 2})
	defer probe.Free(mp)

	var (
		callbackCount int
		removedByIdx  = map[int]int{}
	)
	removed, err := bh.PopByVectorsStream(t.Context(), []*vector.Vector{probe}, true, func(idx int, key []byte, row []byte) error {
		callbackCount++
		removedByIdx[idx]++
		require.NotEmpty(t, key)
		require.NotEmpty(t, row)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 3, removed)
	require.Equal(t, 3, callbackCount)
	require.Equal(t, 2, removedByIdx[0])
	require.Equal(t, 1, removedByIdx[1])

	after, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.False(t, after[0].Exists)
	require.False(t, after[1].Exists)
}

func TestBranchHashmapPopByVectorsStreamInMemoryCallbackError(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 1, 2})
	valVec := buildStringVector(t, mp, []string{"one", "uno", "two"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()
	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	probe := buildInt64Vector(t, mp, []int64{1})
	defer probe.Free(mp)

	callbackErr := errors.New("callback failed")
	callbackCount := 0
	var deliveredValue string
	removed, err := bh.PopByVectorsStream(t.Context(), []*vector.Vector{probe}, true, func(_ int, _ []byte, row []byte) error {
		callbackCount++
		tuple, _, err := bh.DecodeRow(row)
		require.NoError(t, err)
		valueBytes, ok := tuple[1].([]byte)
		require.True(t, ok)
		deliveredValue = string(valueBytes)
		return callbackErr
	})
	require.ErrorIs(t, err, callbackErr)
	require.Equal(t, 1, callbackCount)
	require.Equal(t, 1, removed)
	require.Equal(t, int64(2), bh.ItemCount())

	after, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.True(t, after[0].Exists)
	require.Len(t, after[0].Rows, 1)
	remaining, _, err := bh.DecodeRow(after[0].Rows[0])
	require.NoError(t, err)
	valueBytes, ok := remaining[1].([]byte)
	require.True(t, ok)
	require.NotEqual(t, deliveredValue, string(valueBytes))
}

func TestBranchHashmapPopByVectorsStreamSpilled(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	allocator := newLimitedAllocator(80)
	bh, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapSpillRoot(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	key := buildInt64Vector(t, mp, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
	value := buildStringVector(t, mp, []string{"one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten"})
	defer key.Free(mp)
	defer value.Free(mp)

	require.NoError(t, bh.PutByVectors([]*vector.Vector{key, value}, []int{0}))

	probe := buildInt64Vector(t, mp, []int64{9, 10})
	defer probe.Free(mp)

	var callbackCount int
	removed, err := bh.PopByVectorsStream(t.Context(), []*vector.Vector{probe}, true, func(_ int, key []byte, row []byte) error {
		callbackCount++
		require.NotEmpty(t, key)
		require.NotEmpty(t, row)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 2, removed)
	require.Equal(t, 2, callbackCount)

	after, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.False(t, after[0].Exists)
	require.False(t, after[1].Exists)
}

func TestBranchHashmapSpillProbeCancelsBeforeUnmatchedRows(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	// Put each row in the same spill bucket. The first match is followed
	// by a spilled row that matches neither probe.
	const shardCount = 4
	var keys []int64
	var shardID uint64
	packer := types.NewPacker()
	defer packer.Close()
	for key := int64(1); key <= 256 && len(keys) < 4; key++ {
		packer.Reset()
		packer.EncodeInt64(key)
		shard := hashKey(packer.GetBuf()) % shardCount
		if len(keys) == 0 {
			shardID = shard
		}
		if shard == shardID {
			keys = append(keys, key)
		}
	}
	require.Len(t, keys, 4)

	spillRoot := t.TempDir()
	bh, err := NewBranchHashmap(
		WithBranchHashmapAllocator(newLimitedAllocator(80)),
		WithBranchHashmapSpillRoot(spillRoot),
		WithBranchHashmapShardCount(shardCount),
		WithBranchHashmapSpillBucketCount(1),
		WithBranchHashmapSpillSegmentMaxBytes(1),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, bh.Close()) }()

	value := buildStringVector(t, mp, []string{"force one resident row so the first two rows spill to disk"})
	defer value.Free(mp)
	for _, key := range keys[:3] {
		vec := buildInt64Vector(t, mp, []int64{key})
		err := bh.PutByVectors([]*vector.Vector{vec, value}, []int{0})
		vec.Free(mp)
		require.NoError(t, err)
	}
	require.False(t, bh.CanProbeInMemory())

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	probe := buildInt64Vector(t, mp, []int64{keys[0], keys[3]})
	defer probe.Free(mp)
	store := bh.(*branchHashmap).shards[shardID].spill
	require.NotNil(t, store)
	file := store.file
	store.file = cancellationCheckingSpillFile{spillFile: file, ctx: ctx}
	removed, err := bh.PopByVectorsStream(ctx, []*vector.Vector{probe}, false, func(index int, _ []byte, row []byte) error {
		require.Equal(t, 0, index)
		tuple, _, err := bh.DecodeRow(row)
		require.NoError(t, err)
		require.Equal(t, keys[0], tuple[0])
		cancel()
		return nil
	})
	store.file = file
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, removed)

	left := buildInt64Vector(t, mp, keys[:3])
	defer left.Free(mp)
	got, err := bh.GetByVectors([]*vector.Vector{left})
	require.NoError(t, err)
	require.False(t, got[0].Exists)
	require.True(t, got[1].Exists)
	require.True(t, got[2].Exists)
	require.NoError(t, bh.Close())
	entries, err := os.ReadDir(spillRoot)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestBranchHashmapPopByVectorsStreamSpilledCallbackError(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	allocator := newLimitedAllocator(80)
	bh, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapSpillRoot(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	key := buildInt64Vector(t, mp, []int64{1, 1})
	value := buildStringVector(t, mp, []string{"one", "uno"})
	defer key.Free(mp)
	defer value.Free(mp)
	require.NoError(t, bh.PutByVectors([]*vector.Vector{key, value}, []int{0}))

	fillerKey := buildInt64Vector(t, mp, []int64{2, 3, 4, 5, 6, 7, 8, 9, 10})
	fillerValue := buildStringVector(t, mp, []string{"two", "three", "four", "five", "six", "seven", "eight", "nine", "ten"})
	defer fillerKey.Free(mp)
	defer fillerValue.Free(mp)
	require.NoError(t, bh.PutByVectors([]*vector.Vector{fillerKey, fillerValue}, []int{0}))

	probe := buildInt64Vector(t, mp, []int64{1})
	defer probe.Free(mp)

	callbackErr := errors.New("callback failed")
	callbackCount := 0
	var deliveredValue string
	removed, err := bh.PopByVectorsStream(t.Context(), []*vector.Vector{probe}, true, func(_ int, _ []byte, row []byte) error {
		callbackCount++
		tuple, _, err := bh.DecodeRow(row)
		require.NoError(t, err)
		valueBytes, ok := tuple[1].([]byte)
		require.True(t, ok)
		deliveredValue = string(valueBytes)
		return callbackErr
	})
	require.ErrorIs(t, err, callbackErr)
	require.Equal(t, 1, callbackCount)
	var spilledRemoved uint64
	for _, shard := range bh.(*branchHashmap).shards {
		if shard.spill != nil {
			spilledRemoved += shard.spill.stats.removedEntries
		}
	}
	require.Equal(t, uint64(1), spilledRemoved)
	require.Equal(t, 1, removed)
	require.Equal(t, int64(10), bh.ItemCount())

	after, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.True(t, after[0].Exists)
	require.Len(t, after[0].Rows, 1)
	remaining, _, err := bh.DecodeRow(after[0].Rows[0])
	require.NoError(t, err)
	valueBytes, ok := remaining[1].([]byte)
	require.True(t, ok)
	require.NotEqual(t, deliveredValue, string(valueBytes))
}

func TestBranchHashmapCursorGetAndPopByEncodedValueDuringIteration(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 1})
	valVec := buildStringVector(t, mp, []string{"one", "uno"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()
	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	var popped bool
	err = bh.ForEachShardParallel(func(cursor ShardCursor) error {
		require.GreaterOrEqual(t, cursor.ShardID(), 0)
		if popped {
			return nil
		}
		return cursor.ForEach(t.Context(), func(key []byte, row []byte) error {
			if popped {
				return nil
			}
			keyCopy := append([]byte(nil), key...)
			rowCopy := append([]byte(nil), row...)

			got, err := cursor.GetByEncodedKey(t.Context(), keyCopy)
			require.NoError(t, err)
			require.True(t, got.Exists)
			require.Len(t, got.Rows, 2)

			removed, err := cursor.PopByEncodedKeyValue(t.Context(), keyCopy, rowCopy, false)
			require.NoError(t, err)
			require.Equal(t, 1, removed)
			popped = true
			return nil
		})
	}, 1)
	require.NoError(t, err)
	require.True(t, popped)

	probe := buildInt64Vector(t, mp, []int64{1})
	defer probe.Free(mp)
	results, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.True(t, results[0].Exists)
	require.Len(t, results[0].Rows, 1)
}

func TestBranchHashmapCursorNilMethods(t *testing.T) {
	var cursor *shardCursor
	require.Equal(t, -1, cursor.ShardID())

	got, err := cursor.GetByEncodedKey(t.Context(), []byte("k"))
	require.NoError(t, err)
	require.False(t, got.Exists)
	require.Empty(t, got.Rows)

	removed, err := cursor.PopByEncodedKeyValue(t.Context(), []byte("k"), []byte("v"), true)
	require.NoError(t, err)
	require.Equal(t, 0, removed)
}

func TestBranchHashmapPopByEncodedFullValueExact(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	keyVec := buildInt64Vector(t, mp, []int64{1, 1})
	valVec := buildStringVector(t, mp, []string{"one", "uno"})
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	var (
		valueCopy    []byte
		removedValue string
	)
	err = bh.ForEachShardParallel(func(cursor ShardCursor) error {
		return cursor.ForEach(t.Context(), func(_ []byte, row []byte) error {
			if len(row) == 0 || len(valueCopy) > 0 {
				return nil
			}
			valueCopy = append([]byte(nil), row...)
			tuple, _, err := bh.DecodeRow(valueCopy)
			require.NoError(t, err)
			valueBytes, ok := tuple[1].([]byte)
			require.True(t, ok)
			removedValue = string(valueBytes)
			return nil
		})
	}, 1)
	require.NoError(t, err)
	require.NotEmpty(t, valueCopy)

	removed, err := bh.PopByEncodedFullValueExact(t.Context(), valueCopy, false)
	require.NoError(t, err)
	require.Equal(t, 1, removed)

	probe := buildInt64Vector(t, mp, []int64{1})
	defer probe.Free(mp)

	results, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.True(t, results[0].Exists)
	require.Len(t, results[0].Rows, 1)
	remaining, _, err := bh.DecodeRow(results[0].Rows[0])
	require.NoError(t, err)
	valueBytes, ok := remaining[1].([]byte)
	require.True(t, ok)
	require.NotEqual(t, removedValue, string(valueBytes))
}

func TestBranchHashmapPopByEncodedKeySpilled(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	allocator := newLimitedAllocator(80)
	bhIface, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapSpillRoot(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bhIface.Close())
	}()

	keys := make([]int64, 10)
	for i := range keys {
		keys[i] = 1
	}
	values := []string{"v0", "v1", "v2", "v3", "v4", "v5", "v6", "v7", "v8", "v9"}

	keyVec := buildInt64Vector(t, mp, keys)
	valVec := buildStringVector(t, mp, values)
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	require.NoError(t, bhIface.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))

	encodedKeys := collectInt64EncodedKeys(t, bhIface)
	encodedKey, ok := encodedKeys[1]
	require.True(t, ok)

	popPartial, err := bhIface.PopByEncodedKey(t.Context(), encodedKey, false)
	require.NoError(t, err)
	require.True(t, popPartial.Exists)
	require.Len(t, popPartial.Rows, 1)

	probe := buildInt64Vector(t, mp, []int64{1})
	defer probe.Free(mp)

	afterPartial, err := bhIface.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.True(t, afterPartial[0].Exists)
	require.Len(t, afterPartial[0].Rows, 9)

	popRemaining, err := bhIface.PopByEncodedKey(t.Context(), encodedKey, true)
	require.NoError(t, err)
	require.True(t, popRemaining.Exists)
	require.Len(t, popRemaining.Rows, 9)

	final, err := bhIface.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.False(t, final[0].Exists)
	require.Empty(t, final[0].Rows)
}

func TestBranchHashmapValidatePutVectorTypeMismatch(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	initialKey := buildInt64Vector(t, mp, []int64{1})
	initialVal := buildStringVector(t, mp, []string{"one"})
	defer initialKey.Free(mp)
	defer initialVal.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{initialKey, initialVal}, []int{0}))

	badKey := buildInt32Vector(t, mp, []int32{2})
	newVal := buildStringVector(t, mp, []string{"two"})
	defer badKey.Free(mp)
	defer newVal.Free(mp)

	err = bh.PutByVectors([]*vector.Vector{badKey, newVal}, []int{0})
	require.Error(t, err)
	require.Contains(t, err.Error(), "vector type mismatch")
}

func TestBranchHashmapValidatePutKeyTypeMismatch(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	initialKey := buildInt64Vector(t, mp, []int64{1})
	initialVal := buildStringVector(t, mp, []string{"one"})
	defer initialKey.Free(mp)
	defer initialVal.Free(mp)

	bh, err := NewBranchHashmap()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{initialKey, initialVal}, []int{0}))

	nextKey := buildInt64Vector(t, mp, []int64{2})
	nextVal := buildStringVector(t, mp, []string{"two"})
	defer nextKey.Free(mp)
	defer nextVal.Free(mp)

	err = bh.PutByVectors([]*vector.Vector{nextKey, nextVal}, []int{1})
	require.Error(t, err)
	require.Contains(t, err.Error(), "key column type mismatch")
}

func TestBranchHashmapShardCountClamp(t *testing.T) {
	bhLow, err := NewBranchHashmap(WithBranchHashmapShardCount(1))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bhLow.Close())
	}()
	require.Equal(t, minShardCount, bhLow.(*branchHashmap).shardCount)

	bhHigh, err := NewBranchHashmap(WithBranchHashmapShardCount(1024))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bhHigh.Close())
	}()
	require.Equal(t, maxShardCount, bhHigh.(*branchHashmap).shardCount)
}

func TestBranchHashmapShardCountMethod(t *testing.T) {
	bh, err := NewBranchHashmap(WithBranchHashmapShardCount(4))
	require.NoError(t, err)

	require.Equal(t, 4, bh.ShardCount())
	require.NoError(t, bh.Close())
	require.Equal(t, 0, bh.ShardCount())
}

func TestBranchHashmapRehashSingleShard(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	const rowCnt = 900
	keys := make([]int64, rowCnt)
	values := make([]string, rowCnt)
	for i := 0; i < rowCnt; i++ {
		keys[i] = int64(i)
		values[i] = fmt.Sprintf("v%d", i)
	}

	keyVec := buildInt64Vector(t, mp, keys)
	valVec := buildStringVector(t, mp, values)
	defer keyVec.Free(mp)
	defer valVec.Free(mp)

	bh, err := NewBranchHashmap(WithBranchHashmapShardCount(1))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))
	require.Equal(t, int64(rowCnt), bh.ItemCount())

	probe := buildInt64Vector(t, mp, []int64{0, 450, 899})
	defer probe.Free(mp)

	got, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.Len(t, got, 3)
	for _, res := range got {
		require.True(t, res.Exists)
		require.Len(t, res.Rows, 1)
	}
}

func TestMemStoreRehash(t *testing.T) {
	ms := newMemStore()

	for i := 0; i < 8; i++ {
		ms.insert(memEntry{
			hash:   uint64(i + 1),
			keyLen: 1,
			valLen: 1,
		})
	}

	oldCap := len(ms.index)
	ms.rehash(oldCap * 2)
	require.Greater(t, len(ms.index), oldCap)
	require.Equal(t, 8, ms.count)
	require.Equal(t, 0, ms.tombstones)
}

func TestMemStoreReusesIndexAfterEviction(t *testing.T) {
	ms := newMemStore()
	limit := defaultMemIndexSize * 7 / 10
	for i := range limit {
		ms.insert(memEntry{hash: uint64(i + 1), keyLen: 1})
	}
	const evicted = defaultMemIndexSize / 8
	for i := range evicted {
		ms.removeEntry(int32(i))
	}
	var inserted int32
	for i := range evicted {
		inserted = ms.insert(memEntry{hash: uint64(limit + 1 + i), keyLen: 1})
	}

	require.Equal(t, defaultMemIndexSize, len(ms.index))
	require.Zero(t, ms.tombstones)
	require.Equal(t, inserted, ms.index[limit+evicted])
	require.True(t, ms.entries[evicted].inUse)
}

type cancelingStagingBudget struct {
	cancel context.CancelFunc
}

func (b cancelingStagingBudget) Acquire(size int64) (int64, bool) {
	if size > 0 {
		b.cancel()
	}
	return 0, size == 0
}

func (cancelingStagingBudget) Release(int64) int64 { return 0 }

func TestBranchHashmapStopsDeniedRowsOnCancellation(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	bh, err := NewBranchHashmap(
		WithBranchHashmapMetadataBudget(cancelingStagingBudget{cancel: cancel}),
		WithBranchHashmapSpillRoot(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, bh.Close()) }()
	keys := buildInt64Vector(t, mp, []int64{1, 2, 3})
	defer keys.Free(mp)

	err = bh.PutByVectorsWithContext(ctx, []*vector.Vector{keys}, []int{0})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, bh.ItemCount())
}

type countingSpillWriteFile struct {
	spillFile
	writes int
}

func (f *countingSpillWriteFile) WriteAt(p []byte, offset int64) (int, error) {
	f.writes++
	return f.spillFile.WriteAt(p, offset)
}

func TestBranchHashmapCoalescesDeniedRows(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	allocator := newLimitedAllocator(0)
	bh, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapMetadataBudget(allocator),
		WithBranchHashmapSpillBucketCount(1),
		WithBranchHashmapSpillRoot(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, bh.Close()) }()

	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeInt64(0)
	key := packer.Bytes()
	source := bh.(*branchHashmap)
	shard := source.shards[hashKey(key)%uint64(source.shardCount)]
	store, err := shard.ensureSpillStore()
	require.NoError(t, err)
	file := &countingSpillWriteFile{spillFile: store.file}
	store.file = file

	// A full input batch targets the same shard and bucket. The writer can
	// group its small rows into a handful of writes even with no headroom.
	const rowCount = putBatchSize
	keys := buildInt64Vector(t, mp, make([]int64, rowCount))
	defer keys.Free(mp)
	values := make([]int64, rowCount)
	for i := range values {
		values[i] = int64(i)
	}
	rows := buildInt64Vector(t, mp, values)
	defer rows.Free(mp)
	require.NoError(t, bh.PutByVectorsWithContext(t.Context(), []*vector.Vector{keys, rows}, []int{0}))
	t.Logf("%d spill writes for %d rows under sustained staging denial", file.writes, rowCount)
	require.Less(t, file.writes, rowCount)

	got, err := bh.GetByEncodedKey(t.Context(), key)
	require.NoError(t, err)
	stored := make([]int64, 0, len(got.Rows))
	for _, row := range got.Rows {
		tuple, _, err := bh.DecodeRow(row)
		require.NoError(t, err)
		stored = append(stored, tuple[1].(int64))
	}
	require.Equal(t, values, stored)
}

func TestBranchHashmapCoalescesDistributedDeniedRows(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	allocator := newLimitedAllocator(0)
	bh, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapMetadataBudget(allocator),
		WithBranchHashmapShardCount(4),
		WithBranchHashmapSpillBucketCount(128),
		WithBranchHashmapSpillRoot(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, bh.Close()) }()

	source := bh.(*branchHashmap)
	files := make([]*countingSpillWriteFile, 0, len(source.shards))
	for _, shard := range source.shards {
		store, err := shard.ensureSpillStore()
		require.NoError(t, err)
		file := &countingSpillWriteFile{spillFile: store.file}
		store.file = file
		files = append(files, file)
	}

	ids := make([]int64, putBatchSize)
	values := make([]string, len(ids))
	payload := strings.Repeat("a", 1024)
	for i := range ids {
		ids[i] = int64(i)
		values[i] = payload
	}
	keys, rows := buildInt64Vector(t, mp, ids), buildStringVector(t, mp, values)
	defer keys.Free(mp)
	defer rows.Free(mp)

	require.NoError(t, bh.PutByVectorsWithContext(t.Context(), []*vector.Vector{keys, rows}, []int{0}))
	writes := 0
	for _, file := range files {
		writes += file.writes
	}
	t.Logf("%d spill writes for %d distinct 1 KiB rows across 128 buckets", writes, len(ids))
	require.Less(t, writes, len(ids)/10, "one vector batch should coalesce writes even across many buckets")

	stored := make([]int64, 0, len(ids))
	require.NoError(t, bh.ForEachShardParallel(func(cursor ShardCursor) error {
		return cursor.ForEach(t.Context(), func(_, row []byte) error {
			tuple, _, err := bh.DecodeRow(row)
			require.NoError(t, err)
			require.Equal(t, payload, string(tuple[1].([]byte)))
			stored = append(stored, tuple[0].(int64))
			return nil
		})
	}, 1))
	slices.Sort(stored)
	require.Equal(t, ids, stored)
}

type stagingBudgetObserver struct {
	*limitedAllocator
	request        uint64
	reservedBefore int64
}

func (a *stagingBudgetObserver) Allocate(size uint64, hints malloc.Hints) ([]byte, malloc.Deallocator, error) {
	if a.request == 0 {
		a.request = size
		available, _ := a.Acquire(0)
		a.reservedBefore = int64(a.limit) - available
	}
	return a.limitedAllocator.Allocate(size, hints)
}

func TestBranchHashmapChargesStagedRowCopies(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	const limit = 4 * mpool.MB
	allocator := &stagingBudgetObserver{limitedAllocator: newLimitedAllocator(limit)}
	bh, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapMetadataBudget(allocator),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, bh.Close()) }()
	wide := strings.Repeat("k", 128*mpool.KB)
	keys := buildStringVector(t, mp, []string{wide + "1", wide + "2"})
	defer keys.Free(mp)

	require.NoError(t, bh.PutByVectors([]*vector.Vector{keys}, []int{0}))
	// The final payload allocation runs while the staging copies are live.
	require.GreaterOrEqual(t, allocator.request, uint64(4*len(wide)))
	require.GreaterOrEqual(t, allocator.reservedBefore, int64(allocator.request))
	got, err := bh.GetByVectors([]*vector.Vector{keys})
	require.NoError(t, err)
	for _, result := range got {
		require.True(t, result.Exists)
	}
	require.NoError(t, bh.Close())
	available, _ := allocator.Acquire(0)
	require.EqualValues(t, limit, available)
}

func TestSpillPointRemovalStopsBeforeRemovedRecordOnCancellation(t *testing.T) {
	store, err := newSpillStore(t.TempDir(), 1, 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.close()) }()
	key := []byte("key")
	hash := hashKey(key)
	require.NoError(t, store.appendEntries(t.Context(), 0, []spillEntry{
		{hash: hash, key: key, value: []byte("keep")},
		{hash: hash, key: key, value: []byte("deleted")},
	}))
	bucket := &store.buckets[0]
	bucket.setTombstone(1)
	// The trailing deleted record must not be read once the first match
	// cancels the request. Reading it would return EOF.
	require.NoError(t, os.Truncate(store.file.Name(), bucket.segments[1].offset))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	plan := newRemovalPlan(true)
	plan.matchRow = func([]byte) bool {
		cancel()
		return false
	}
	var rows [][]byte
	err = store.collect(ctx, 0, hash, key, &rows, plan, false, scanReasonPopValue)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.ErrorIs(t, err, context.Canceled)
}

func TestBranchHashmapSpillsWhenResidentMetadataExceedsBudget(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	const budgetBytes = 8 * mpool.KB
	allocator := newLimitedAllocator(budgetBytes)
	bh, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapMetadataBudget(allocator),
		WithBranchHashmapShardCount(4),
		WithBranchHashmapSpillRoot(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, bh.Close()) }()

	first := buildInt64Vector(t, mp, []int64{1})
	defer first.Free(mp)
	require.NoError(t, bh.PutByVectors([]*vector.Vector{first}, []int{0}))
	require.True(t, bh.CanProbeInMemory())
	available, _ := allocator.Acquire(0)
	require.Less(t, available, int64(budgetBytes)-memMetadataBytes(defaultMemIndexSize, 0))

	keys := make([]int64, 160)
	for i := range keys {
		keys[i] = int64(i) + 2
	}
	changes := buildInt64Vector(t, mp, keys)
	defer changes.Free(mp)
	// The keys fit in the remaining payload space. The extra shard indexes
	// exceed the shared budget, so some of the new keys must spill.
	require.NoError(t, bh.PutByVectors([]*vector.Vector{changes}, []int{0}))
	require.False(t, bh.CanProbeInMemory())

	keys = append([]int64{1}, keys...)
	probe := buildInt64Vector(t, mp, keys)
	defer probe.Free(mp)
	results, err := bh.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	for i, key := range keys {
		require.True(t, results[i].Exists, "missing key %d", key)
		tuple, _, err := bh.DecodeRow(results[i].Rows[0])
		require.NoError(t, err)
		require.Equal(t, key, tuple[0])
	}
	require.NoError(t, bh.Close())
	available, _ = allocator.Acquire(0)
	require.Equal(t, int64(budgetBytes), available)
}

func TestEncodeRowCoversManyTypes(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	type encodeSpec struct {
		name   string
		typ    types.Type
		append func(*vector.Vector)
		assert func(any)
	}

	decimal128Val := types.Decimal128{B0_63: 123, B64_127: 456}
	uuidVal := types.Uuid{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	var tsValue types.TS
	for i := range tsValue {
		tsValue[i] = byte(i)
	}

	specs := []encodeSpec{
		{
			name: "bool",
			typ:  types.T_bool.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, true, false, mp))
			},
			assert: func(v any) {
				require.Equal(t, true, v.(bool))
			},
		},
		{
			name: "int8",
			typ:  types.T_int8.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, int8(-8), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, int8(-8), v.(int8))
			},
		},
		{
			name: "int16",
			typ:  types.T_int16.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, int16(-16), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, int16(-16), v.(int16))
			},
		},
		{
			name: "int32",
			typ:  types.T_int32.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, int32(-32), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, int32(-32), v.(int32))
			},
		},
		{
			name: "int64",
			typ:  types.T_int64.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, int64(-64), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, int64(-64), v.(int64))
			},
		},
		{
			name: "uint8",
			typ:  types.T_uint8.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, uint8(8), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, uint8(8), v.(uint8))
			},
		},
		{
			name: "uint16",
			typ:  types.T_uint16.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, uint16(16), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, uint16(16), v.(uint16))
			},
		},
		{
			name: "uint32",
			typ:  types.T_uint32.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, uint32(32), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, uint32(32), v.(uint32))
			},
		},
		{
			name: "uint64",
			typ:  types.T_uint64.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, uint64(64), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, uint64(64), v.(uint64))
			},
		},
		{
			name: "float32",
			typ:  types.T_float32.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, float32(3.14), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, float32(3.14), v.(float32))
			},
		},
		{
			name: "float64",
			typ:  types.T_float64.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, -6.28, false, mp))
			},
			assert: func(v any) {
				require.Equal(t, -6.28, v.(float64))
			},
		},
		{
			name: "decimal64",
			typ:  types.T_decimal64.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, types.Decimal64(1234), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, types.Decimal64(1234), v.(types.Decimal64))
			},
		},
		{
			name: "decimal128",
			typ:  types.T_decimal128.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, decimal128Val, false, mp))
			},
			assert: func(v any) {
				require.Equal(t, decimal128Val, v.(types.Decimal128))
			},
		},
		{
			name: "date",
			typ:  types.T_date.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, types.Date(20240101), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, types.Date(20240101), v.(types.Date))
			},
		},
		{
			name: "time",
			typ:  types.T_time.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, types.Time(123456789), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, int64(123456789), int64(v.(types.Time)))
			},
		},
		{
			name: "datetime",
			typ:  types.T_datetime.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, types.Datetime(20240101123456), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, types.Datetime(20240101123456), v.(types.Datetime))
			},
		},
		{
			name: "timestamp",
			typ:  types.T_timestamp.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, types.Timestamp(987654321), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, types.Timestamp(987654321), v.(types.Timestamp))
			},
		},
		{
			name: "year",
			typ:  types.T_year.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, types.MoYear(2024), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, types.MoYear(2024), v.(types.MoYear))
			},
		},
		{
			name: "bit",
			typ:  types.T_bit.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, uint64(0b1011), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, uint64(0b1011), v.(uint64))
			},
		},
		{
			name: "enum",
			typ:  types.T_enum.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, types.Enum(42), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, types.Enum(42), v.(types.Enum))
			},
		},
		{
			name: "uuid",
			typ:  types.T_uuid.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, uuidVal, false, mp))
			},
			assert: func(v any) {
				require.Equal(t, uuidVal, v.(types.Uuid))
			},
		},
		{
			name: "char",
			typ:  types.T_char.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendBytes(vec, []byte("char"), false, mp))
			},
			assert: func(v any) {
				require.Equal(t, "char", string(v.([]byte)))
			},
		},
		{
			name: "array_float32",
			typ:  types.T_array_float32.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendBytes(vec, []byte{0, 1, 2}, false, mp))
			},
			assert: func(v any) {
				require.Equal(t, []byte{0, 1, 2}, v.([]byte))
			},
		},
		{
			name: "ts_default_case",
			typ:  types.T_TS.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, tsValue, false, mp))
			},
			assert: func(v any) {
				require.Equal(t, tsValue[:], v.([]byte))
			},
		},
	}

	vecs := make([]*vector.Vector, len(specs))
	indexes := make([]int, len(specs))
	for i, spec := range specs {
		vec := vector.NewVec(spec.typ, mp)
		spec.append(vec)
		vecs[i] = vec
		indexes[i] = i
		defer vec.Free(mp)
	}

	packer := types.NewPacker()
	defer packer.Close()

	require.NoError(t, encodeRow(packer, vecs, indexes, 0))
	tuple, err := types.Unpack(packer.Bytes())
	require.NoError(t, err)
	require.Len(t, tuple, len(specs))

	for i, spec := range specs {
		spec.assert(tuple[i])
	}
}

func collectInt64EncodedKeys(t *testing.T, bh BranchHashmap) map[int64][]byte {
	t.Helper()

	result := make(map[int64][]byte)
	err := bh.ForEachShardParallel(func(cursor ShardCursor) error {
		return cursor.ForEach(t.Context(), func(key []byte, _ []byte) error {
			tuple, _, err := bh.DecodeRow(key)
			require.NoError(t, err)
			require.Len(t, tuple, 1)
			keyVal, ok := tuple[0].(int64)
			require.True(t, ok)
			keyCopy := make([]byte, len(key))
			copy(keyCopy, key)
			result[keyVal] = keyCopy
			return nil
		})
	}, 1)
	require.NoError(t, err)
	return result
}

func buildInt64Vector(tb testing.TB, mp *mpool.MPool, values []int64) *vector.Vector {
	tb.Helper()
	vec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(tb, vector.AppendFixedList(vec, values, nil, mp))
	return vec
}

func buildStringVector(tb testing.TB, mp *mpool.MPool, values []string) *vector.Vector {
	tb.Helper()
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	for _, v := range values {
		require.NoError(tb, vector.AppendBytes(vec, []byte(v), false, mp))
	}
	return vec
}

func buildInt32Vector(tb testing.TB, mp *mpool.MPool, values []int32) *vector.Vector {
	tb.Helper()
	vec := vector.NewVec(types.T_int32.ToType(), mp)
	require.NoError(tb, vector.AppendFixedList(vec, values, nil, mp))
	return vec
}

func buildDecimal256Vector(tb testing.TB, mp *mpool.MPool, typ types.Type, values []types.Decimal256) *vector.Vector {
	tb.Helper()
	vec := vector.NewVec(typ, mp)
	require.NoError(tb, vector.AppendFixedList(vec, values, nil, mp))
	return vec
}

func mustParseDecimal256(tb testing.TB, typ types.Type, s string) types.Decimal256 {
	tb.Helper()
	val, err := types.ParseDecimal256(s, typ.Width, typ.Scale)
	require.NoError(tb, err)
	return val
}

type limitedAllocator struct {
	mu    sync.Mutex
	limit uint64
	used  uint64
}

type blockingAllocator struct {
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
	mu       sync.Mutex
	used     uint64
	allocs   int
	nilFirst bool
}

func newBlockingAllocator() *blockingAllocator {
	return &blockingAllocator{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func newBlockingNilFirstAllocator() *blockingAllocator {
	allocator := newBlockingAllocator()
	allocator.nilFirst = true
	return allocator
}

func (a *blockingAllocator) Allocate(size uint64, _ malloc.Hints) ([]byte, malloc.Deallocator, error) {
	a.once.Do(func() { close(a.entered) })
	<-a.release
	a.mu.Lock()
	a.allocs++
	if a.nilFirst && a.allocs == 1 {
		a.mu.Unlock()
		return nil, nil, nil
	}
	a.used += size
	a.mu.Unlock()
	return make([]byte, int(size)), &blockingDeallocator{allocator: a, size: size}, nil
}

func (a *blockingAllocator) retainedBytes() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.used
}

type blockingDeallocator struct {
	allocator *blockingAllocator
	size      uint64
}

func (d *blockingDeallocator) Deallocate() {
	d.allocator.mu.Lock()
	d.allocator.used -= d.size
	d.allocator.mu.Unlock()
}

func newLimitedAllocator(limit uint64) *limitedAllocator {
	return &limitedAllocator{limit: limit}
}

func constructKeyValVector(
	tb testing.TB, mp *mpool.MPool, rowCnt int, vecCnt int,
) ([]*vector.Vector, []*vector.Vector) {

	keyVecs := make([]*vector.Vector, vecCnt)
	valVecs := make([]*vector.Vector, vecCnt)

	cnt := 0
	for i := 0; i < vecCnt; i++ {
		keys := make([]int64, rowCnt)
		for j := 0; j < rowCnt; j++ {
			keys[j] = int64(cnt)
			cnt++
		}
		keyVecs[i] = buildInt64Vector(tb, mp, keys)
		valVecs[i] = buildInt64Vector(tb, mp, keys)
	}

	return keyVecs, valVecs
}

func BenchmarkPutByVectors(b *testing.B) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	const rowCnt = 8192
	const batCnt = 10

	keyVecs, valVecs := constructKeyValVector(b, mp, rowCnt, batCnt)

	b.Run("serial", func(b *testing.B) {
		bh, err := NewBranchHashmap()
		require.NoError(b, err)
		defer bh.Close()

		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			j := i % batCnt
			if err := bh.PutByVectors(
				[]*vector.Vector{keyVecs[j], valVecs[j]},
				[]int{0},
			); err != nil {
				b.Fatalf("PutByVectors failed: %v", err)
			}
		}
	})

	b.Run("parallel", func(b *testing.B) {
		bh, err := NewBranchHashmap()
		require.NoError(b, err)
		defer bh.Close()

		b.ReportAllocs()
		b.ResetTimer()

		var idx uint64

		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				j := int(atomic.AddUint64(&idx, 1)-1) % batCnt

				if err := bh.PutByVectors(
					[]*vector.Vector{keyVecs[j], valVecs[j]},
					[]int{0},
				); err != nil {
					panic(err)
				}
			}
		})
	})
}

func BenchmarkGetByVectors(b *testing.B) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	const rowCnt = 8192
	const batCnt = 10

	keyVecs, valVecs := constructKeyValVector(b, mp, rowCnt, batCnt)

	bh, err := NewBranchHashmap()
	require.NoError(b, err)
	defer bh.Close()

	for i := range keyVecs {
		err = bh.PutByVectors([]*vector.Vector{keyVecs[i], valVecs[i]}, []int{0})
		require.NoError(b, err)
	}

	lookup := func(idx int) {
		ret, err := bh.GetByVectors([]*vector.Vector{keyVecs[idx]})
		if err != nil {
			b.Fatalf("ForEachShardParallel error: %v", err)
		}
		for j := range ret {
			if !ret[j].Exists {
				b.Fatal("should be true")
			}
		}
	}

	b.Run("serial", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			idx := i % batCnt
			lookup(idx)
		}
	})

	b.Run("parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()

		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				idx := rand.Int() % batCnt
				lookup(idx)
			}
		})
	})
}

func BenchmarkForEachShardParallel(b *testing.B) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	const rowCnt = 8192
	const batCnt = 10

	keyVecs, valVecs := constructKeyValVector(b, mp, rowCnt, batCnt)

	bh, err := NewBranchHashmap()
	require.NoError(b, err)
	defer bh.Close()

	for i := range keyVecs {
		err = bh.PutByVectors([]*vector.Vector{keyVecs[i], valVecs[i]}, []int{0})
		require.NoError(b, err)
	}

	b.Run("serial", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			err := bh.ForEachShardParallel(func(cursor ShardCursor) error {
				return cursor.ForEach(b.Context(), func(_ []byte, _ []byte) error {
					return nil
				})
			}, 1)
			if err != nil {
				b.Fatalf("ForEachShardParallel error: %v", err)
			}
		}
	})

	b.Run("parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()

		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				err = bh.ForEachShardParallel(func(cursor ShardCursor) error {
					return cursor.ForEach(b.Context(), func(_ []byte, _ []byte) error {
						return nil
					})
				}, -1)
				if err != nil {
					b.Fatalf("ForEachShardParallel error: %v", err)
				}
			}
		})
	})
}

func BenchmarkBranchHashmapProject(b *testing.B) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	const rowCnt = 16384
	keys := make([]int64, rowCnt)
	alt := make([]int64, rowCnt)
	for i := 0; i < rowCnt; i++ {
		keys[i] = int64(i)
		alt[i] = int64(rowCnt - i)
	}
	keyVec := buildInt64Vector(b, mp, keys)
	altVec := buildInt64Vector(b, mp, alt)
	defer keyVec.Free(mp)
	defer altVec.Free(mp)

	source, err := NewBranchHashmap()
	require.NoError(b, err)
	defer source.Close()

	require.NoError(b, source.PutByVectors([]*vector.Vector{keyVec, altVec}, []int{0}))

	b.Run("serial", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			projected, err := source.Project([]int{1}, 1)
			if err != nil {
				b.Fatalf("Project failed: %v", err)
			}
			projected.Close()
		}
	})

	b.Run("parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			projected, err := source.Project([]int{1}, runtime.NumCPU())
			if err != nil {
				b.Fatalf("Project failed: %v", err)
			}
			projected.Close()
		}
	})
}

func BenchmarkBranchHashmapMigrate(b *testing.B) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	const rowCnt = 16384
	keys := make([]int64, rowCnt)
	alt := make([]int64, rowCnt)
	for i := 0; i < rowCnt; i++ {
		keys[i] = int64(i % 512)
		alt[i] = int64(rowCnt - i)
	}
	keyVec := buildInt64Vector(b, mp, keys)
	altVec := buildInt64Vector(b, mp, alt)
	defer keyVec.Free(mp)
	defer altVec.Free(mp)

	b.Run("project_only", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			source, err := NewBranchHashmap()
			require.NoError(b, err)
			require.NoError(b, source.PutByVectors([]*vector.Vector{keyVec, altVec}, []int{0}))
			projected, err := source.Project([]int{1}, runtime.NumCPU())
			if err != nil {
				b.Fatalf("Project failed: %v", err)
			}
			projected.Close()
			source.Close()
		}
	})

	b.Run("migrate", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			source, err := NewBranchHashmap()
			require.NoError(b, err)
			require.NoError(b, source.PutByVectors([]*vector.Vector{keyVec, altVec}, []int{0}))
			projected, err := source.Migrate(b.Context(), []int{1}, runtime.NumCPU())
			if err != nil {
				b.Fatalf("Migrate failed: %v", err)
			}
			projected.Close()
			source.Close()
		}
	})
}

func (l *limitedAllocator) Allocate(size uint64, _ malloc.Hints) ([]byte, malloc.Deallocator, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.used+size > l.limit {
		return nil, nil, nil
	}
	buf := make([]byte, int(size))
	l.used += size
	return buf, &limitedDeallocator{allocator: l, size: size}, nil
}

func (l *limitedAllocator) Acquire(size int64) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	available := int64(l.limit - l.used)
	if size > available {
		return available, false
	}
	l.used += uint64(size)
	return available - size, true
}

func (l *limitedAllocator) Release(size int64) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.used -= uint64(size)
	return int64(l.limit - l.used)
}

type limitedDeallocator struct {
	allocator *limitedAllocator
	size      uint64
}

func (d *limitedDeallocator) Deallocate() {
	d.allocator.mu.Lock()
	d.allocator.used -= d.size
	d.allocator.mu.Unlock()
}

func TestEncodeDecodedValue_AllTypes(t *testing.T) {
	p := types.NewPacker()
	defer p.Close()

	decimal256Typ := types.New(types.T_decimal256, 65, 30)
	decimal256Val := mustParseDecimal256(t, decimal256Typ, "12345678901234567890123456789012345.123456789012345678901234567890")
	decimal256Raw := append([]byte(nil), types.EncodeDecimal256(&decimal256Val)...)

	stringTypeOids := []types.T{
		types.T_char,
		types.T_varchar,
		types.T_blob,
		types.T_text,
		types.T_json,
		types.T_binary,
		types.T_varbinary,
		types.T_datalink,
		types.T_array_float32,
		types.T_array_float64,
	}

	baseCases := append(make([]struct {
		name   string
		typ    types.Type
		value  any
		expect any
	}, 0, 26+len(stringTypeOids)), []struct {
		name   string
		typ    types.Type
		value  any
		expect any
	}{
		{name: "nil", typ: types.T_bool.ToType(), value: nil, expect: nil},
		{name: "bool", typ: types.T_bool.ToType(), value: true, expect: true},
		{name: "int8", typ: types.T_int8.ToType(), value: int8(-8), expect: int8(-8)},
		{name: "int16", typ: types.T_int16.ToType(), value: int16(1024), expect: int16(1024)},
		{name: "int32", typ: types.T_int32.ToType(), value: int32(-2048), expect: int32(-2048)},
		{name: "int64", typ: types.T_int64.ToType(), value: int64(1 << 40), expect: int64(1 << 40)},
		{name: "uint8", typ: types.T_uint8.ToType(), value: uint8(250), expect: uint8(250)},
		{name: "uint16", typ: types.T_uint16.ToType(), value: uint16(1025), expect: uint16(1025)},
		{name: "uint32", typ: types.T_uint32.ToType(), value: uint32(1 << 20), expect: uint32(1 << 20)},
		{name: "uint64", typ: types.T_uint64.ToType(), value: uint64(1 << 60), expect: uint64(1 << 60)},
		{name: "float32", typ: types.T_float32.ToType(), value: float32(1.5), expect: float32(1.5)},
		{name: "float64", typ: types.T_float64.ToType(), value: float64(-2.5), expect: float64(-2.5)},
		{name: "date", typ: types.T_date.ToType(), value: types.Date(42), expect: types.Date(42)},
		{name: "time", typ: types.T_time.ToType(), value: types.Time(123456), expect: types.Time(123456)},
		{name: "datetime", typ: types.T_datetime.ToType(), value: types.Datetime(789), expect: types.Datetime(789)},
		{name: "timestamp", typ: types.T_timestamp.ToType(), value: types.Timestamp(456), expect: types.Timestamp(456)},
		{name: "decimal64", typ: types.T_decimal64.ToType(), value: types.Decimal64(123456), expect: types.Decimal64(123456)},
		{name: "decimal128", typ: types.T_decimal128.ToType(), value: types.Decimal128{B0_63: 1, B64_127: 2}, expect: types.Decimal128{B0_63: 1, B64_127: 2}},
		{name: "decimal256_typed", typ: decimal256Typ, value: decimal256Val, expect: decimal256Raw},
		{name: "decimal256_raw", typ: decimal256Typ, value: decimal256Raw, expect: decimal256Raw},
		{name: "uuid", typ: types.T_uuid.ToType(), value: types.Uuid{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}, expect: types.Uuid{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}},
		{name: "bit", typ: types.T_bit.ToType(), value: uint64(10), expect: uint64(10)},
		{name: "enum_value", typ: types.T_enum.ToType(), value: types.Enum(7), expect: types.Enum(7)},
		{name: "enum_uint16", typ: types.T_enum.ToType(), value: uint16(9), expect: types.Enum(9)},
		{name: "ts_bytes", typ: types.T_TS.ToType(), value: []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}, expect: []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}},
		{name: "default_bytes", typ: types.T_any.ToType(), value: []byte("fallback"), expect: []byte("fallback")},
	}...)

	for _, oid := range stringTypeOids {
		baseCases = append(baseCases, struct {
			name   string
			typ    types.Type
			value  any
			expect any
		}{
			name:   oid.String(),
			typ:    oid.ToType(),
			value:  []byte("string-type"),
			expect: []byte("string-type"),
		})
	}

	for _, tc := range baseCases {
		p.Reset()
		err := encodeDecodedValue(p, tc.typ, tc.value)
		require.NoError(t, err, tc.name)

		tuple, err := types.Unpack(p.GetBuf())
		require.NoError(t, err, tc.name)
		require.Len(t, tuple, 1, tc.name)
		require.Equal(t, tc.expect, tuple[0], tc.name)
	}
}

func TestEncodeDecodedValue_TypeMismatch(t *testing.T) {
	p := types.NewPacker()
	defer p.Close()

	cases := []struct {
		name  string
		typ   types.Type
		value any
	}{
		{name: "int8_from_int16", typ: types.T_int8.ToType(), value: int16(1)},
		{name: "string_from_string", typ: types.T_varchar.ToType(), value: "not-bytes"},
		{name: "enum_invalid_type", typ: types.T_enum.ToType(), value: int32(3)},
		{name: "decimal256_invalid_raw", typ: types.New(types.T_decimal256, 65, 30), value: []byte{1, 2, 3}},
	}

	for _, tc := range cases {
		p.Reset()
		err := encodeDecodedValue(p, tc.typ, tc.value)
		require.Error(t, err, tc.name)
	}
}

func TestBranchHashmapDefaultCPUShape(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		visible, budget, want int
	}{
		{"quota", 96, 8, 8}, {"single quota", 96, 1, 1}, {"bare metal", 96, 96, 48},
		{"local", 16, 8, 8}, {"single CPU", 1, 1, 0},
		{"small quota", 96, 2, 2}, {"unset budget", 96, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.want, defaultBranchHashmapShardCount(tc.visible, tc.budget)) })
	}
	oldBudget := system.GoMaxProcs()
	t.Cleanup(func() { system.SetGoMaxProcs(oldBudget) })
	system.SetGoMaxProcs(1)
	for _, tc := range []struct{ requested, want int }{{0, 4}, {-1, 4}, {48, 48}, {1, 4}, {1024, 128}} {
		bh, err := NewBranchHashmap(WithBranchHashmapShardCount(tc.requested))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, bh.Close()) })
		require.Equal(t, tc.want, bh.ShardCount())
	}
}

// TestEncodeRuneValue: a RuneX key packs as the text of the CHAR(N) /
// VARCHAR(N) it stands for, and its decoded form packs the same way again.
func TestEncodeRuneValue(t *testing.T) {
	mp := mpool.MustNewZero()
	typ, _ := types.NewRuneType(3, true, types.CharsetUTF8)
	runes := vector.NewVec(typ, mp)
	text := vector.NewVec(typ.RuneStringType(), mp)
	appendText, err := vector.TextAppender(typ, types.TextParseOptions{})
	require.NoError(t, err)
	for _, s := range []string{"", "a", "中é", "ab "} {
		require.NoError(t, appendText(runes, s, mp))
		require.NoError(t, vector.AppendBytes(text, []byte(s), false, mp))
	}
	for i := 0; i < runes.Length(); i++ {
		got, want := types.NewPacker(), types.NewPacker()
		require.NoError(t, encodeValue(got, runes, i))
		require.NoError(t, encodeValue(want, text, i))
		require.Equal(t, want.Bytes(), got.Bytes())
		again := types.NewPacker()
		require.NoError(t, encodeDecodedValue(again, typ, text.GetBytesAt(i)))
		require.Equal(t, want.Bytes(), again.Bytes())
		got.Close()
		want.Close()
		again.Close()
	}
	runes.Free(mp)
	text.Free(mp)
	require.Zero(t, mp.CurrNB())
}

// poisoningAllocator overwrites every buffer when it is freed, the way a
// native allocator may reuse freed memory at once.
type poisoningAllocator struct{}

func (poisoningAllocator) Allocate(size uint64, _ malloc.Hints) ([]byte, malloc.Deallocator, error) {
	buf := make([]byte, int(size))
	return buf, poisoningDeallocator(buf), nil
}

type poisoningDeallocator []byte

func (d poisoningDeallocator) Deallocate() {
	for i := range d {
		d[i] = 0xFF
	}
}

// A ForEach callback may remove the entry it visits; the key and row it was
// given must stay valid until it returns.
func TestBranchHashmapCursorViewsSurviveRemovingVisitedEntry(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	bh, err := NewBranchHashmap(WithBranchHashmapAllocator(poisoningAllocator{}))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bh.Close())
	}()
	// Two puts give each row its own block, so removing one row frees its block.
	for _, value := range []string{"old", "new"} {
		keyVec := buildInt64Vector(t, mp, []int64{1})
		valVec := buildStringVector(t, mp, []string{value})
		require.NoError(t, bh.PutByVectors([]*vector.Vector{keyVec, valVec}, []int{0}))
		keyVec.Free(mp)
		valVec.Free(mp)
	}

	var visitedOld bool
	err = bh.ForEachShardParallel(func(cursor ShardCursor) error {
		return cursor.ForEach(t.Context(), func(key []byte, row []byte) error {
			tuple, _, err := bh.DecodeRow(row)
			require.NoError(t, err)
			if string(tuple[1].([]byte)) != "old" {
				return nil
			}
			visitedOld = true

			removed, err := cursor.PopByEncodedKeyValue(t.Context(), key, row, false)
			require.NoError(t, err)
			require.Equal(t, 1, removed)

			tuple, _, err = bh.DecodeRow(row)
			require.NoError(t, err)
			require.Equal(t, "old", string(tuple[1].([]byte)))
			got, err := cursor.GetByEncodedKey(t.Context(), key)
			require.NoError(t, err)
			require.Len(t, got.Rows, 1)
			tuple, _, err = bh.DecodeRow(got.Rows[0])
			require.NoError(t, err)
			require.Equal(t, "new", string(tuple[1].([]byte)))
			return nil
		})
	}, 1)
	require.NoError(t, err)
	require.True(t, visitedOld)
	require.EqualValues(t, 1, bh.ItemCount())
}
