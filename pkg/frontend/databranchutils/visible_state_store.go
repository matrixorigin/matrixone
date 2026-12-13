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
	"context"
	"io"
	"math"
	"reflect"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// These stores write and probe batches of snapshot rows. Fewer buckets reduce
// the number of files opened per input batch.
const visibleStateSpillBuckets = 128

// Include space for both the packed row descriptors and the shard index
// slices to grow. Resident index capacity is accounted separately.
var visibleStatePackedRowBytes = int64(reflect.TypeFor[memEntry]().Size() + 2*reflect.TypeFor[int]().Size())

type branchHashmapVisibleStateStore struct {
	hashmap     *branchHashmap
	drainShard  int
	drainBucket uint32
}

// NewVisibleStateStore creates the spillable raw key/value store used by
// disttae visible-state recovery. Both snapshot stores charge resident rows
// and indexes against the caller's shared memory allowance.
func NewVisibleStateStore(
	allocator malloc.Allocator, budget BranchHashmapMetadataBudget,
) (engine.VisibleStateStore, error) {
	store, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapShardCount(minShardCount),
		WithBranchHashmapSpillBucketCount(visibleStateSpillBuckets),
		WithBranchHashmapMetadataBudget(budget),
		withBranchHashmapRawEncodedKeys(),
	)
	if err != nil {
		return nil, err
	}
	return &branchHashmapVisibleStateStore{hashmap: store.(*branchHashmap)}, nil
}

func (s *branchHashmapVisibleStateStore) PutBatch(
	ctx context.Context, entries []engine.VisibleStateEntry, writeValue func(int, io.Writer) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	if s == nil || s.hashmap == nil {
		return moerr.NewInternalErrorNoCtx("visible-state store is closed")
	}
	for len(entries) != 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		var count, payloadBytes int
		for _, row := range entries[:min(putBatchSize, len(entries))] {
			size := len(row.Key) + row.ValueSize
			if row.ValueSize < 0 || uint64(size) > math.MaxUint32 {
				return moerr.NewInternalErrorNoCtx("visible-state snapshot row exceeds the supported size")
			}
			if count > 0 && payloadBytes+size > projectBatchBytes {
				break
			}
			count++
			payloadBytes += size
		}
		if err := s.putChunk(ctx, entries[:count], payloadBytes, writeValue); err != nil {
			return err
		}
		entries = entries[count:]
	}
	return ctx.Err()
}

func (s *branchHashmapVisibleStateStore) putChunk(
	ctx context.Context, entries []engine.VisibleStateEntry, payloadBytes int,
	writeValue func(int, io.Writer) error,
) error {
	bh := s.hashmap
	if bh.metadataBudget != nil {
		prepareBytes := int64(len(entries)) * visibleStatePackedRowBytes
		if _, ok := bh.metadataBudget.Acquire(prepareBytes); !ok {
			return s.spillChunk(ctx, entries, writeValue)
		}
		defer bh.metadataBudget.Release(prepareBytes)
	}
	buf, deallocator, err := bh.allocateBuffer(ctx, uint64(payloadBytes))
	if moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity) {
		return s.spillChunk(ctx, entries, writeValue)
	}
	if err != nil {
		return err
	}
	writer := &visibleStateValueBuffer{}
	return bh.storePackedRows(ctx, make([][]int, bh.shardCount), &entryBlock{buf: buf, deallocator: deallocator},
		len(entries), func(i int, dst []byte) (int, int, error) {
			row := &entries[i]
			keySize := copy(dst, row.Key)
			writer.remaining = dst[keySize : keySize+row.ValueSize]
			if err := writeValue(row.SourceRow, writer); err != nil {
				return 0, 0, err
			}
			if len(writer.remaining) != 0 {
				return 0, 0, io.ErrUnexpectedEOF
			}
			return keySize, row.ValueSize, nil
		})
}

type visibleStateValueBuffer struct {
	remaining []byte
}

func (b *visibleStateValueBuffer) Write(p []byte) (int, error) {
	n := copy(b.remaining, p)
	b.remaining = b.remaining[n:]
	if n != len(p) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

func (s *branchHashmapVisibleStateStore) spillChunk(
	ctx context.Context, entries []engine.VisibleStateEntry, writeValue func(int, io.Writer) error,
) error {
	bh := s.hashmap
	type destination struct {
		shard  uint64
		bucket uint32
	}
	type rowRef struct {
		index int
		hash  uint64
	}
	// Keep only row references while grouping writes. Even a row that
	// exceeds the memory allowance can be encoded straight to the file.
	grouped := make(map[destination][]rowRef)
	for i, row := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		hash := hashKey(row.Key)
		dst := destination{hash % uint64(bh.shardCount), uint32(hash) & (bh.spillBucketCount - 1)}
		grouped[dst] = append(grouped[dst], rowRef{index: i, hash: hash})
	}
	bh.metaMu.RLock()
	defer bh.metaMu.RUnlock()
	if bh.closed {
		return moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}
	for dst, group := range grouped {
		if err := ctx.Err(); err != nil {
			return err
		}
		shard := bh.shards[dst.shard]
		shard.lock()
		store, err := shard.ensureSpillStore()
		if err == nil {
			var written int
			written, err = store.appendRows(ctx, dst.bucket, len(group), func(i int) (uint64, []byte, int) {
				ref := group[i]
				row := &entries[ref.index]
				return ref.hash, row.Key, row.ValueSize
			}, func(i int, dst io.Writer) error {
				return writeValue(entries[group[i].index].SourceRow, dst)
			})
			atomic.AddInt64(&shard.items, int64(written))
		}
		shard.unlock()
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (s *branchHashmapVisibleStateStore) PopBatch(
	ctx context.Context, keys [][]byte, found func(index int, value []byte) error,
) error {
	if s == nil || s.hashmap == nil {
		return moerr.NewInternalErrorNoCtx("visible-state store is closed")
	}
	seen := make([]bool, len(keys))
	_, err := s.hashmap.RemoveEncodedKeysMatching(ctx, keys, func(index int, value []byte) (bool, error) {
		if seen[index] {
			return false, moerr.NewInternalErrorNoCtx("visible-state store found multiple rows for one primary key")
		}
		seen[index] = true
		err := found(index, value)
		return err == nil, err
	})
	return err
}

func (s *branchHashmapVisibleStateStore) Drain(
	ctx context.Context,
	maxEntries int,
	visit func(key, value []byte) (bool, error),
) (int, error) {
	if maxEntries <= 0 || visit == nil {
		return 0, nil
	}
	if s == nil || s.hashmap == nil {
		return 0, moerr.NewInternalErrorNoCtx("visible-state store is closed")
	}
	drained := 0
	scan := spillScanBuffer{bufferSize: spillBatchReadBufferSize}
	defer scan.close()
	for drained < maxEntries && s.drainShard < len(s.hashmap.shards) {
		if err := ctx.Err(); err != nil {
			return drained, err
		}
		shard := s.hashmap.shards[s.drainShard]
		shard.lock()
		count, stop, err := s.drainShardRows(ctx, shard, maxEntries-drained, &scan, visit)
		shard.unlock()
		drained += count
		if stop || err != nil {
			return drained, err
		}
		s.drainShard++
		s.drainBucket = 0
	}
	return drained, nil
}

func (s *branchHashmapVisibleStateStore) drainShardRows(
	ctx context.Context, shard *hashShard, limit int, scan *spillScanBuffer,
	visit func(key, value []byte) (bool, error),
) (drained int, stop bool, err error) {
	for shard.mem.lruHead >= 0 {
		if err := ctx.Err(); err != nil {
			return drained, true, err
		}
		index := shard.mem.lruHead
		entry := &shard.mem.entries[index]
		consume, err := visit(entry.keyBytes(), entry.valueBytes())
		if err != nil || !consume {
			return drained, true, err
		}
		removed, _ := shard.mem.removeEntry(index)
		shard.memInUse -= removed
		atomic.AddInt64(&shard.items, -1)
		drained++
		if drained == limit {
			return drained, true, nil
		}
	}
	if shard.spill == nil {
		return drained, false, nil
	}
	for s.drainBucket < shard.spill.bucketCount {
		err := shard.spill.scanBucket(ctx, s.drainBucket, scanReasonForEach, scan, nil, func(row *spillScanRow) (bool, error) {
			consume, err := visit(row.key, row.value)
			if err != nil || !consume {
				stop = true
				return true, err
			}
			row.remove = true
			shard.spill.stats.recordMatch(len(row.value), true)
			atomic.AddInt64(&shard.items, -1)
			drained++
			stop = drained == limit
			return stop, nil
		})
		if stop || err != nil {
			return drained, true, err
		}
		s.drainBucket++
	}
	return drained, false, nil
}

func (s *branchHashmapVisibleStateStore) Len() int64 {
	if s == nil || s.hashmap == nil {
		return 0
	}
	return s.hashmap.ItemCount()
}

func (s *branchHashmapVisibleStateStore) Spilled() bool {
	return s != nil && s.hashmap != nil && !s.hashmap.CanProbeInMemory()
}

func (s *branchHashmapVisibleStateStore) Close() error {
	if s == nil || s.hashmap == nil {
		return nil
	}
	err := s.hashmap.Close()
	s.hashmap = nil
	return err
}

var _ engine.VisibleStateStore = (*branchHashmapVisibleStateStore)(nil)
