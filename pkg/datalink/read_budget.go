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
var localReads = newReadBudget(perProviderReads)
var blockingReads = newReadBudget(perProviderReads)

// Optional cache reads share one source distinct from filesystem paths.
const diskCacheReadSource = "\x00"

// Only admitted workers have entries. A waiter releases its shared permit
// before waiting for room at its source.
type readBudget struct {
	sync.Mutex
	slots     *semaphore.Weighted
	perSource int
	active    map[string]sourceReads
}

type sourceReads struct {
	count int
	room  chan struct{}
}

func newReadBudget(parallelism int) *readBudget {
	return &readBudget{
		slots:     semaphore.NewWeighted(int64(2 * parallelism)),
		perSource: parallelism,
		active:    make(map[string]sourceReads),
	}
}

func (b *readBudget) acquire(ctx context.Context, source string, wait bool) (func(), error) {
	for {
		if wait {
			if err := b.slots.Acquire(ctx, 1); err != nil {
				return nil, err
			}
		} else if !b.slots.TryAcquire(1) {
			return nil, nil
		}
		b.Lock()
		state := b.active[source]
		if state.count < b.perSource {
			state.count++
			b.active[source] = state
			b.Unlock()
			return func() { b.release(source) }, nil
		}
		if wait && state.room == nil {
			state.room = make(chan struct{})
			b.active[source] = state
		}
		b.Unlock()
		b.slots.Release(1)
		if !wait {
			return nil, nil
		}
		select {
		case <-state.room:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (b *readBudget) release(source string) {
	b.Lock()
	state := b.active[source]
	if state.room != nil {
		close(state.room)
		state.room = nil
	}
	state.count--
	if state.count == 0 {
		delete(b.active, source)
	} else {
		b.active[source] = state
	}
	b.Unlock()
	b.slots.Release(1)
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
	mode, key := fileservice.SQLReadModeForPath(fs, source.MoPath, path, cachedRange, false)
	return readClassifiedDatalink(proc, mode, key, read, nil)
}

// A successful read returns ownership of the input permit to its caller.
// An unsuccessful read releases it only when any detached I/O has finished.
func readClassifiedDatalink[T any](proc *process.Process, mode fileservice.SQLReadMode, source string,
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
		releaseIO, err = localReads.acquire(ctx, source, true)
	case fileservice.SQLReadDiskCache:
		releaseIO, err = localReads.acquire(ctx, diskCacheReadSource, false)
		if releaseIO != nil {
			releaseIO = sync.OnceFunc(releaseIO)
		} else {
			ctx = fileservice.WithSQLDiskCacheRead(ctx, nil)
		}
	case fileservice.SQLReadBlocking:
		releaseIO, err = blockingReads.acquire(ctx, source, true)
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
