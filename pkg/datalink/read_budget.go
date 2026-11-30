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

package datalink

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/async"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/sync/semaphore"
)

var perProviderReads = runtime.GOMAXPROCS(0)
var localReadSlots = semaphore.NewWeighted(int64(2 * perProviderReads))
var blockingReadSlots = semaphore.NewWeighted(int64(2 * perProviderReads))

// Only admitted workers have entries. Waiters on a full provider return their
// global slot before sleeping, leaving capacity for other providers.
var blockingProviders = struct {
	sync.Mutex
	active map[string]*providerReads
}{active: make(map[string]*providerReads)}

type providerReads struct {
	count int
	room  chan struct{}
}

func acquireBlockingRead(ctx context.Context, key string) (func(), error) {
	for {
		if err := blockingReadSlots.Acquire(ctx, 1); err != nil {
			return nil, err
		}
		blockingProviders.Lock()
		p := blockingProviders.active[key]
		if p == nil {
			p = new(providerReads)
			blockingProviders.active[key] = p
		}
		if p.count < perProviderReads {
			p.count++
			blockingProviders.Unlock()
			return func() {
				blockingProviders.Lock()
				p.count--
				if p.room != nil {
					close(p.room)
					p.room = nil
				}
				if p.count == 0 {
					delete(blockingProviders.active, key)
				}
				blockingProviders.Unlock()
				blockingReadSlots.Release(1)
			}, nil
		}
		if p.room == nil {
			p.room = make(chan struct{})
		}
		room := p.room
		blockingProviders.Unlock()
		blockingReadSlots.Release(1)
		select {
		case <-room:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func readDatalink[T any](proc *process.Process, source Datalink, cachedRange bool, read func(context.Context, fileservice.FileService) (T, error)) (T, error) {
	ctx, fs := proc.Ctx, proc.GetFileService()
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}
	if _, timed := ctx.Deadline(); !timed {
		return read(process.SQLFileAccessContext(ctx, proc), fs)
	}
	path, err := source.parsedPath()
	if err != nil {
		var zero T
		return zero, err
	}
	mode, provider := fileservice.SQLReadModeForPath(fs, path, cachedRange, false)
	return readClassifiedDatalink(proc, mode, provider, read, nil)
}

// A successful read returns ownership of the input permit to its caller.
// An unsuccessful read releases it only when any detached I/O has finished.
func readClassifiedDatalink[T any](proc *process.Process, mode fileservice.SQLReadMode, provider string,
	read func(context.Context, fileservice.FileService) (T, error), releaseInput func(),
) (result T, err error) {
	if releaseInput != nil {
		defer func() {
			if releaseInput != nil {
				releaseInput()
			}
		}()
	}
	ctx, fs := proc.Ctx, proc.GetFileService()
	if err := ctx.Err(); err != nil {
		return result, err
	}
	var releaseIO func()
	switch mode {
	case fileservice.SQLReadLocal:
		err = localReadSlots.Acquire(ctx, 1)
		releaseIO = func() { localReadSlots.Release(1) }
	case fileservice.SQLReadDiskCache:
		if localReadSlots.TryAcquire(1) {
			releaseIO = sync.OnceFunc(func() { localReadSlots.Release(1) })
		} else {
			ctx = fileservice.WithSQLDiskCacheRead(ctx, nil)
		}
	case fileservice.SQLReadBlocking:
		releaseIO, err = acquireBlockingRead(ctx, provider)
	}
	if err != nil {
		return result, err
	}
	if releaseIO == nil {
		result, err = read(process.SQLFileAccessContext(ctx, proc), fs)
		if err == nil {
			releaseInput = nil
		}
		return result, err
	}

	var discard func(T)
	if releaseInput != nil {
		release := releaseInput
		discard = func(T) { release() }
		releaseInput = nil
	}
	account, role := proc.GetSessionInfo().Account, proc.GetSessionInfo().Role
	counters := new(perfcounter.CounterSet)
	stats := statistic.NewStatsInfo()
	started := time.Now()
	result, err = async.Await(ctx, releaseIO, func(worker context.Context) (T, error) {
		worker = fileservice.WithSQLFileAccess(worker, account, role)
		if mode == fileservice.SQLReadDiskCache {
			worker = fileservice.WithSQLDiskCacheRead(worker, releaseIO)
		}
		worker = perfcounter.WithCounterSet(worker, counters)
		worker = statistic.ContextWithStatsInfo(worker, stats)
		return read(worker, fs)
	}, discard)

	// A canceled worker may still update its private counters. Only the
	// caller merges the snapshot, before its query statistics can be reused.
	perfcounter.MergeStatementFileServiceCounters(ctx, counters)
	if current := statistic.StatsInfoFromContext(ctx); current != nil {
		ioTime := time.Duration(atomic.LoadInt64(&stats.IOAccessTimeConsumption))
		prefetch := time.Duration(atomic.LoadInt64(&stats.S3FSPrefetchFileIOMergerTimeConsumption))
		if ctx.Err() != nil {
			// A stalled read may not have reached the backend's accounting
			// defer yet. Count the wait observed by this query once.
			ioTime = max(ioTime, time.Since(started)-prefetch)
		}
		current.AddIOAccessTimeConsumption(ioTime)
		current.AddS3FSPrefetchFileIOMergerTimeConsumption(prefetch)
		current.AddLocalFSReadIOMergerTimeConsumption(time.Duration(atomic.LoadInt64(&stats.LocalFSReadIOMergerTimeConsumption)))
		current.AddS3FSReadIOMergerTimeConsumption(time.Duration(atomic.LoadInt64(&stats.S3FSReadIOMergerTimeConsumption)))
	}
	return result, err
}
