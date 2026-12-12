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

package fileservice

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/require"
)

func TestDiskCacheUpdatingPathsSharding(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)

	// Distinct paths should spread across many shards while mapping deterministically.
	seen := make(map[*diskCachePathShard]struct{})
	for i := range 2048 {
		p := fmt.Sprintf("/cache/obj-%06d.block", i)
		s1 := cache.pathShard(p)
		s2 := cache.pathShard(p)
		require.Same(t, s1, s2)
		seen[s1] = struct{}{}
	}
	require.Greater(t, len(seen), diskCachePathShards/2)

	// Find two paths that map to different shards and verify holding one shard's
	// lock cannot block reads/updates on the other shard.
	pathA := "/cache/shard-a"
	shardA := cache.pathShard(pathA)
	var pathB string
	for i := range 1024 {
		cand := fmt.Sprintf("/cache/shard-b-%d", i)
		if cache.pathShard(cand) != shardA {
			pathB = cand
			break
		}
	}
	require.NotEmpty(t, pathB)

	shardA.cond.L.Lock()
	defer shardA.cond.L.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		var deadline time.Time
		gen, ok := cache.startPathReadWithin(context.Background(), pathB, &deadline, time.Second)
		require.True(t, ok)
		require.NotZero(t, gen)
		cache.finishPathRead(pathB, gen)

		release := cache.startUpdate(pathB)
		require.True(t, cache.isUpdating(pathB))
		release()
		require.False(t, cache.isUpdating(pathB))
	}()

	select {
	case <-done:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("operation on another shard was blocked by holding shardA's lock")
	}
}

func TestDiskCacheUpdatingPathsConcurrentRace(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	const numPaths = 64
	const workers = 16
	const iters = 200

	paths := make([]string, numPaths)
	for i := range paths {
		paths[i] = fmt.Sprintf("/cache/concurrent-%03d", i)
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			ctx := context.Background()
			for i := range iters {
				p := paths[(id*31+i)%numPaths]
				switch (id + i) % 4 {
				case 0, 1:
					var deadline time.Time
					if gen, ok := cache.startPathReadWithin(ctx, p, &deadline, 5*time.Millisecond); ok {
						if (id+i)%8 == 0 {
							if reindexDone, ok := cache.tryStartReadReindex(p, gen); ok {
								_ = reindexDone()
							}
						}
						cache.finishPathRead(p, gen)
					}
				case 2:
					if release, ok := cache.tryStartUpdateWithCleanup(p, nil); ok {
						_ = release()
					}
				case 3:
					release := cache.startUpdate(p)
					release()
				}
			}
		}(w)
	}
	wg.Wait()
	require.Zero(t, activeDiskCacheReadGenerations(cache))
	for _, p := range paths {
		require.False(t, cache.isUpdating(p))
	}
}

func BenchmarkDiskCachePathReadParallel(b *testing.B) {
	ctx := context.Background()
	cache, err := NewDiskCache(
		ctx,
		b.TempDir(),
		fscache.ConstCapacity(1<<20),
		nil,
		false,
		nil,
		"",
	)
	require.NoError(b, err)
	b.Cleanup(func() {
		cache.Close(ctx)
	})
	const numPaths = 4096
	paths := make([]string, numPaths)
	for i := range paths {
		paths[i] = fmt.Sprintf("/cache/bench-obj-%06d.block", i)
	}
	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		idx := seq.Add(1) * 131
		var deadline time.Time
		for pb.Next() {
			p := paths[idx&(numPaths-1)]
			idx++
			gen, ok := cache.startPathReadWithin(ctx, p, &deadline, time.Second)
			if !ok {
				b.Fatal("startPathReadWithin failed")
			}
			cache.finishPathRead(p, gen)
		}
	})
}
