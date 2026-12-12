// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package readutil

import (
	"context"
	"reflect"
	"sync"
	"time"

	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/util"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
)

var ErrNoMore = moerr.NewInternalErrorNoCtx("no more")

func StreamBatchProcess(
	ctx context.Context,
	// sourcer loads data into the input batch. The input batch is always empty
	sourcer func(context.Context, *batch.Batch, *mpool.MPool) (bool, error),
	// processor always do some in-place operations on the input batch
	processor func(context.Context, *batch.Batch, *mpool.MPool) error,
	// sinker always copy the input batch
	sinker func(context.Context, *batch.Batch) error,
	buffer containers.IBatchBuffer,
	mp *mpool.MPool,
) error {
	bat := buffer.Fetch()
	defer buffer.Putback(bat, mp)
	for {
		bat.CleanOnlyData()
		done, err := sourcer(ctx, bat, mp)
		if err != nil {
			return err
		}
		if done {
			break
		}
		if err := processor(ctx, bat, mp); err != nil {
			return err
		}
		if err := sinker(ctx, bat); err != nil {
			return err
		}
	}
	return nil
}

func ForeachObjectsExecute(
	onObject func(obj *objectio.ObjectStats, isCommitted bool) error,
	nextObjectFn func() (objectio.ObjectStats, error),
	uncommittedObjects []objectio.ObjectStats,
	extraCommittedObjects []objectio.ObjectStats,
) (err error) {
	for _, obj := range uncommittedObjects {
		if err = onObject(&obj, false); err != nil {
			return
		}
	}
	for _, obj := range extraCommittedObjects {
		if err = onObject(&obj, true); err != nil {
			return
		}
	}
	if nextObjectFn != nil {
		var obj objectio.ObjectStats
		for obj, err = nextObjectFn(); err == nil; obj, err = nextObjectFn() {
			if err = onObject(&obj, true); err != nil {
				return
			}
		}
		if err == ErrNoMore {
			err = nil
		}
	}
	return
}

func FilterObjects(
	ctx context.Context,
	rangesParam engine.RangesParam,
	fastFilterOp FastFilterOp,
	loadOp LoadOp,
	objectFilterOp ObjectFilterOp,
	blockFilterOp BlockFilterOp,
	seekOp SeekFirstBlockOp,
	nextObjectFn func() (objectio.ObjectStats, error),
	uncommittedObjects []objectio.ObjectStats,
	extraCommittedObjects []objectio.ObjectStats,
	outBlocks *objectio.BlockInfoSlice,
	highSelectivityHint bool,
	metaPrefetcher func(context.Context) bool,
	fs fileservice.FileService,
) (
	totalBlocks int,
	loadHit int,
	objectFilterTotal int,
	objectFilterHit int,
	blockFilterTotal int,
	blockFilterHit int,
	fastFilterTotal int,
	fastFilterHit int,
	err error,
) {
	var (
		start     time.Time
		threshold time.Duration
	)
	if metaPrefetcher != nil {
		start = time.Now()
		ok, ms := objectio.PrefetchMetaThresholdInjected()
		if ok {
			threshold = time.Duration(ms) * time.Millisecond
		} else {
			threshold = time.Second * 10
		}
	}
	// Loading each candidate object's metadata before moving to the next one
	// serializes cache misses. Keep the I/O batch small, then apply the shared
	// zonemap evaluators and append blocks in object order.
	const metadataBatchSize = 16
	type pendingObject struct {
		stats objectio.ObjectStats
		meta  objectio.ObjectMeta
		bf    objectio.BloomFilter
		miss  bool
	}
	var pending []pendingObject
	canCancel := ctx.Done() != nil
	consume := func(objStats *objectio.ObjectStats, meta objectio.ObjectMeta, bf objectio.BloomFilter) (err error) {
		if canCancel && ctx.Err() != nil {
			return context.Cause(ctx)
		}
		var ok bool
		if objectFilterOp != nil {
			objectFilterTotal++
			if ok, err = objectFilterOp(meta, bf); err != nil || !ok {
				objectFilterHit++
				return
			}
		}

		var dataMeta objectio.ObjectDataMeta
		if meta != nil {
			dataMeta = meta.MustDataMeta()
		}
		var blockCnt int
		if dataMeta != nil {
			blockCnt = int(dataMeta.BlockCount())
		} else {
			blockCnt = int(objStats.BlkCnt())
		}

		var pos int
		if seekOp != nil {
			pos = seekOp(dataMeta)
		}

		if objStats.Rows() == 0 {
			logutil.Errorf("object stats has zero rows: %s", objStats.ObjectName().String())
			util.EnableCoreDump()
			util.CoreDump()
		}

		for ; pos < blockCnt; pos++ {
			var blkMeta objectio.BlockObject
			if dataMeta != nil && blockFilterOp != nil {
				blockFilterTotal++
				var quickBreak, ok2 bool
				blkMeta = dataMeta.GetBlockMeta(uint32(pos))
				if quickBreak, ok2, err = blockFilterOp(pos, blkMeta, bf); err != nil {
					return
				}
				if quickBreak {
					blockFilterHit++
					break
				}
				if !ok2 {
					blockFilterHit++
					continue
				}
			}
			var blk objectio.BlockInfo
			objStats.ConstructBlockInfoTo(uint16(pos), &blk)
			if err = rangesParam.AppendBlockInfo(outBlocks, &blk); err != nil {
				return
			}
		}
		return nil
	}
	isContextOnlyErr := func(err error, causes ...error) bool {
		matchesCauseDirectly := func(e error) bool {
			if e == context.Canceled || e == context.DeadlineExceeded {
				return true
			}
			ev := reflect.ValueOf(e)
			for _, c := range causes {
				if c == nil {
					continue
				}
				cv := reflect.ValueOf(c)
				if ev.Type() != cv.Type() {
					continue
				}
				if ev.Comparable() && cv.Comparable() {
					if e == c {
						return true
					}
				} else if reflect.DeepEqual(ev.Interface(), cv.Interface()) {
					return true
				}
			}
			return false
		}
		var check func(error) bool
		check = func(e error) bool {
			if e == nil {
				return false
			}
			if matchesCauseDirectly(e) {
				return true
			}
			if multi, ok := e.(interface{ Unwrap() []error }); ok {
				errs := multi.Unwrap()
				if len(errs) == 0 {
					return false
				}
				for _, sub := range errs {
					if !check(sub) {
						return false
					}
				}
				return true
			}
			if single, ok := e.(interface{ Unwrap() error }); ok {
				if inner := single.Unwrap(); inner != nil {
					return check(inner)
				}
			}
			return false
		}
		return check(err)
	}
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if loadOp != nil {
			loadHit += len(pending)
			batchCtx, cancel := context.WithCancel(ctx)
			var wg sync.WaitGroup
			var errMu sync.Mutex
			var firstStorageErr error
			var firstCancelErr error
			loadMiss := func(item *pendingObject) (err error) {
				// Query recovery cannot catch a panic in a metadata worker.
				defer func() {
					if failure := recover(); failure != nil {
						err = moerr.ConvertPanicError(batchCtx, failure)
					}
				}()
				item.meta, item.bf, err = loadOp(batchCtx, &item.stats, item.meta, item.bf, false)
				return err
			}
			for i := range pending {
				item := &pending[i]
				if !item.miss {
					continue
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					if loadErr := loadMiss(item); loadErr != nil {
						errMu.Lock()
						if isContextOnlyErr(loadErr, context.Cause(ctx), context.Cause(batchCtx)) {
							if firstCancelErr == nil {
								firstCancelErr = loadErr
							}
						} else if firstStorageErr == nil {
							firstStorageErr = loadErr
						}
						errMu.Unlock()
						cancel()
					}
				}()
			}
			wg.Wait()
			cancel()
			if firstStorageErr != nil {
				return firstStorageErr
			}
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			if firstCancelErr != nil {
				return firstCancelErr
			}
		}
		for i := range pending {
			item := &pending[i]
			if err := consume(&item.stats, item.meta, item.bf); err != nil {
				return err
			}
			pending[i] = pendingObject{}
		}
		pending = pending[:0]
		return nil
	}
	onObject := func(objStats *objectio.ObjectStats, isCommitted bool) (err error) {
		if canCancel && ctx.Err() != nil {
			return context.Cause(ctx)
		}
		// Only the local workspace enumerates uncommitted objects; remote CNs cannot take ownership.
		if isCommitted && plan2.ShouldSkipObjByShuffle(rangesParam.Rsp, objStats) {
			return
		}
		var ok bool
		totalBlocks += int(objStats.BlkCnt())
		if fastFilterOp != nil {
			fastFilterTotal++
			if ok, err = fastFilterOp(objStats); err != nil || !ok {
				fastFilterHit++
				return
			}
		}

		if metaPrefetcher != nil && time.Since(start) > threshold {
			// stop sending new request to prefetch if it was received
			if received := metaPrefetcher(ctx); received {
				metaPrefetcher = nil
			}
		}

		if loadOp == nil {
			return consume(objStats, nil, nil)
		}
		meta, bf, err := loadOp(ctx, objStats, nil, nil, true)
		if err == nil && len(pending) == 0 {
			loadHit++
			return consume(objStats, meta, bf)
		}
		if err != nil && err != errMetadataCacheMiss {
			return err
		}
		// A completed hit behind a miss must wait for that miss to preserve
		// iterator order. Only misses start workers when the batch flushes.
		if pending == nil {
			pending = make([]pendingObject, 0, metadataBatchSize)
		}
		pending = append(pending, pendingObject{stats: *objStats, meta: meta, bf: bf, miss: err != nil})
		if len(pending) == metadataBatchSize {
			return flush()
		}
		return nil
	}
	err = ForeachObjectsExecute(
		onObject,
		nextObjectFn,
		uncommittedObjects,
		extraCommittedObjects,
	)
	if err == nil {
		err = flush()
	}
	if err == nil && canCancel && ctx.Err() != nil {
		err = context.Cause(ctx)
	}
	return
}

func TryFastFilterBlocks(
	ctx context.Context,
	snapshotTS timestamp.Timestamp,
	tableDef *plan.TableDef,
	rangesParam engine.RangesParam,
	objectList objectio.ObjectList,
	extraCommittedObjects []objectio.ObjectStats,
	uncommittedObjects []objectio.ObjectStats,
	outBlocks *objectio.BlockInfoSlice,
	metaPrefetcher func(context.Context) bool,
	fs fileservice.FileService,
) (ok bool, err error) {
	return TryFastFilterBlocksWithZone(
		ctx, snapshotTS, tableDef, rangesParam, objectList,
		extraCommittedObjects, uncommittedObjects, outBlocks, metaPrefetcher, fs, nil,
	)
}

func TryFastFilterBlocksWithZone(
	ctx context.Context,
	snapshotTS timestamp.Timestamp,
	tableDef *plan.TableDef,
	rangesParam engine.RangesParam,
	objectList objectio.ObjectList,
	extraCommittedObjects []objectio.ObjectStats,
	uncommittedObjects []objectio.ObjectStats,
	outBlocks *objectio.BlockInfoSlice,
	metaPrefetcher func(context.Context) bool,
	fs fileservice.FileService,
	zone *time.Location,
) (ok bool, err error) {
	fastFilterOp, loadOp, objectFilterOp, blockFilterOp, seekOp, ok, highSelectivityHint := compileFilterExprs(
		rangesParam.BlockFilters, tableDef, fs, zone,
	)
	if !ok {
		return false, nil
	}

	err = FilterTxnObjects(
		ctx,
		rangesParam,
		snapshotTS,
		fastFilterOp,
		loadOp,
		objectFilterOp,
		blockFilterOp,
		seekOp,
		objectList,
		extraCommittedObjects,
		uncommittedObjects,
		outBlocks,
		metaPrefetcher,
		fs,
		highSelectivityHint,
	)
	return true, err
}

func FilterTxnObjects(
	ctx context.Context,
	rangesParam engine.RangesParam,
	snapshotTS timestamp.Timestamp,
	fastFilterOp FastFilterOp,
	loadOp LoadOp,
	objectFilterOp ObjectFilterOp,
	blockFilterOp BlockFilterOp,
	seekOp SeekFirstBlockOp,
	objectList objectio.ObjectList,
	extraCommittedObjects []objectio.ObjectStats,
	uncommittedObjects []objectio.ObjectStats,
	outBlocks *objectio.BlockInfoSlice,
	metaPrefetcher func(context.Context) bool,
	fs fileservice.FileService,
	highSelectivityHint bool,
) (err error) {

	var iter objectio.ObjectIter
	defer func() {
		if iter != nil {
			iter.Close()
		}
	}()

	var getNextStats func() (objectio.ObjectStats, error)

	if objectList != nil && !objectList.IsNil() {
		getNextStats = func() (objectio.ObjectStats, error) {
			if iter == nil {
				iter, err = objectList.NewObjectsIter(
					types.TimestampToTS(snapshotTS),
					true,
					false,
				)
				if err != nil {
					return objectio.ZeroObjectStats, err
				}
			}
			if !iter.Next() {
				return objectio.ZeroObjectStats, ErrNoMore
			}
			return iter.Entry().ObjectStats, nil
		}
	}

	totalBlocks, loadHit,
		objFilterTotal, objFilterHit,
		blkFilterTotal, blkFilterHit,
		fastFilterTotal, fastFilterHit,
		err := FilterObjects(
		ctx,
		rangesParam,
		fastFilterOp,
		loadOp,
		objectFilterOp,
		blockFilterOp,
		seekOp,
		getNextStats,
		uncommittedObjects,
		extraCommittedObjects,
		outBlocks,
		highSelectivityHint,
		metaPrefetcher,
		fs,
	)

	if err != nil {
		return err
	}

	v2.TxnRangesFastPathLoadObjCntHistogram.Observe(float64(loadHit))
	v2.TxnRangesFastPathSelectedBlockCntHistogram.Observe(float64(outBlocks.Len() - 1))
	if fastFilterTotal > 0 {
		v2.TxnRangesFastPathObjSortKeyZMapSelectivityHistogram.Observe(float64(fastFilterHit) / float64(fastFilterTotal))
	}
	if objFilterTotal > 0 {
		v2.TxnRangesFastPathObjColumnZMapSelectivityHistogram.Observe(float64(objFilterHit) / float64(objFilterTotal))
	}
	if blkFilterTotal > 0 {
		v2.TxnRangesFastPathBlkColumnZMapSelectivityHistogram.Observe(float64(blkFilterHit) / float64(blkFilterTotal))
	}
	if totalBlocks > 0 {
		v2.TxnRangesFastPathBlkTotalSelectivityHistogram.Observe(float64(outBlocks.Len()-1) / float64(totalBlocks))
	}

	return nil
}
