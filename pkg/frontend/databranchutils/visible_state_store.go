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

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

var errVisibleStateDrainFull = moerr.NewInternalErrorNoCtx("visible-state drain batch is full")

// These stores write and probe batches of snapshot rows. Fewer buckets reduce
// the number of files opened per input batch.
const visibleStateSpillBuckets = 128

type branchHashmapVisibleStateStore struct {
	hashmap     *branchHashmap
	drainShard  int
	drainBucket uint32
}

// NewVisibleStateStore creates the spillable raw key/value store used by
// disttae visible-state recovery. The supplied allocator is the same shared
// Data Branch allocator used by the downstream diff hashmaps.
func NewVisibleStateStore(allocator malloc.Allocator) (engine.VisibleStateStore, error) {
	store, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapShardCount(minShardCount),
		WithBranchHashmapSpillBucketCount(visibleStateSpillBuckets),
		WithBranchHashmapStrictCapacity(),
		withBranchHashmapRawEncodedKeys(),
	)
	if err != nil {
		return nil, err
	}
	return &branchHashmapVisibleStateStore{hashmap: store.(*branchHashmap)}, nil
}

// Empty encoded keys are valid and the hash backend requires at least one
// byte. Reserve zero as an escape for empty keys and for keys starting at zero.
func visibleStateStorageKey(key []byte) []byte {
	if len(key) == 0 || key[0] == 0 {
		return append([]byte{0}, key...)
	}
	return key
}

func (s *branchHashmapVisibleStateStore) PutBatch(entries []engine.VisibleStateEntry) error {
	if len(entries) == 0 {
		return nil
	}
	if s == nil || s.hashmap == nil {
		return moerr.NewInternalErrorNoCtx("visible-state store is closed")
	}
	prepared := make([]preparedEntry, len(entries))
	for i := range entries {
		prepared[i] = preparedEntry{key: visibleStateStorageKey(entries[i].Key), value: entries[i].Value}
	}
	return s.hashmap.flushPreparedEntries(
		context.Background(),
		make([][]int, s.hashmap.shardCount),
		prepared,
	)
}

func (s *branchHashmapVisibleStateStore) PopBatch(
	ctx context.Context, keys [][]byte, found func(index int, value []byte) error,
) error {
	if s == nil || s.hashmap == nil {
		return moerr.NewInternalErrorNoCtx("visible-state store is closed")
	}
	storedKeys := make([][]byte, len(keys))
	for i, key := range keys {
		storedKeys[i] = visibleStateStorageKey(key)
	}
	return s.popStoredKeys(ctx, storedKeys, found)
}

func (s *branchHashmapVisibleStateStore) popStoredKeys(
	ctx context.Context, keys [][]byte, found func(index int, value []byte) error,
) error {
	seen := make([]bool, len(keys))
	return s.hashmap.PopByEncodedKeysStream(ctx, keys, true, func(index int, value []byte) error {
		if seen[index] {
			return moerr.NewInternalErrorNoCtx("visible-state store found multiple rows for one primary key")
		}
		seen[index] = true
		return found(index, value)
	})
}

func (s *branchHashmapVisibleStateStore) Drain(
	ctx context.Context,
	maxEntries int,
	fn func(key, value []byte) error,
) (int, error) {
	if maxEntries <= 0 || fn == nil {
		return 0, nil
	}
	if s == nil || s.hashmap == nil {
		return 0, moerr.NewInternalErrorNoCtx("visible-state store is closed")
	}
	drained := 0
	for drained < maxEntries && s.drainShard < len(s.hashmap.shards) {
		if err := ctx.Err(); err != nil {
			return drained, err
		}
		shard := s.hashmap.shards[s.drainShard]
		keys, err := s.drainKeys(ctx, shard, maxEntries-drained)
		if err != nil {
			return drained, err
		}
		if len(keys) == 0 {
			s.drainShard++
			s.drainBucket = 0
			continue
		}
		err = s.popStoredKeys(ctx, keys, func(index int, value []byte) error {
			key := keys[index]
			if key[0] == 0 {
				key = key[1:]
			}
			if err := fn(key, value); err != nil {
				return err
			}
			drained++
			return nil
		})
		if err != nil {
			return drained, err
		}
	}
	return drained, nil
}

func (s *branchHashmapVisibleStateStore) drainKeys(
	ctx context.Context, shard *hashShard, limit int,
) ([][]byte, error) {
	shard.lock()
	defer shard.unlock()
	keys := make([][]byte, 0, limit)
	for entry := shard.mem.lruHead; entry >= 0; entry = shard.mem.entries[entry].lruNext {
		keys = append(keys, bytes.Clone(shard.mem.entries[entry].keyBytes()))
		if len(keys) == limit {
			return keys, nil
		}
	}
	if shard.spill == nil {
		return keys, nil
	}
	scan := spillScanBuffer{bufferSize: spillBatchReadBufferSize}
	for s.drainBucket < shard.spill.bucketCount {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		err := shard.spill.forEachEntry(ctx, s.drainBucket, &scan, func(key, _ []byte) error {
			if len(keys) == limit {
				return errVisibleStateDrainFull
			}
			keys = append(keys, bytes.Clone(key))
			return nil
		})
		if err == errVisibleStateDrainFull {
			return keys, nil
		}
		if err != nil {
			return nil, err
		}
		s.drainBucket++
	}
	return keys, nil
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
