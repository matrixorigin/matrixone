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
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/async"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/sync/semaphore"
)

var localReadSlots = semaphore.NewWeighted(int64(2 * runtime.GOMAXPROCS(0)))
var blockingReadSlots = semaphore.NewWeighted(int64(2 * runtime.GOMAXPROCS(0)))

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
	var slots *semaphore.Weighted
	switch fileservice.SQLReadModeForPath(fs, path, cachedRange) {
	case fileservice.SQLReadLocal:
		slots = localReadSlots
	case fileservice.SQLReadBlocking:
		slots = blockingReadSlots
	default:
		return read(process.SQLFileAccessContext(ctx, proc), fs)
	}

	if err := slots.Acquire(ctx, 1); err != nil {
		var zero T
		return zero, err
	}
	account, role := proc.GetSessionInfo().Account, proc.GetSessionInfo().Role
	counters := new(perfcounter.CounterSet)
	stats := statistic.NewStatsInfo()
	started := time.Now()
	result, err := async.Await(ctx, func() { slots.Release(1) }, func(worker context.Context) (T, error) {
		worker = fileservice.WithSQLFileAccess(worker, account, role)
		worker = perfcounter.WithCounterSet(worker, counters)
		worker = statistic.ContextWithStatsInfo(worker, stats)
		return read(worker, fs)
	}, nil)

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
