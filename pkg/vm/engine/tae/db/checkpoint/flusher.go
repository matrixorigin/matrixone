// Copyright 2021 Matrix Origin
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

package checkpoint

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/docker/go-units"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/sm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/jobs"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"go.uber.org/zap"
)

var ErrFlusherStopped = moerr.NewInternalErrorNoCtx("flusher stopped")

const maxStalledCheckpointFlushAge = checkpointIntentOldAge

type FlushCfg struct {
	EarlyTableFlushCheck    time.Duration
	ForceFlushTimeout       time.Duration
	ForceFlushCheckInterval time.Duration
	FlushInterval           time.Duration
	CronPeriod              time.Duration
}

type FlushMutableCfg struct {
	ForceFlushTimeout       time.Duration
	ForceFlushCheckInterval time.Duration
}

type tableAndSize struct {
	tbl   *catalog.TableEntry
	asize int
	dsize int
}

type Flusher interface {
	IsAllChangesFlushed(start, end types.TS, doPrint bool) bool
	FlushTable(ctx context.Context, dbID, tableID uint64, ts types.TS) error
	ForceFlush(ctx context.Context, ts types.TS) error
	ForceFlushWithInterval(ctx context.Context, ts types.TS, flushInterval time.Duration) (err error)
	ChangeForceFlushTimeout(timeout time.Duration)
	ChangeForceCheckInterval(interval time.Duration)
	GetCfg() FlushCfg
	Restart(opts ...FlusherOption)
	IsNoop() bool
	Start()
	Stop()
}

var _ Flusher = (*flusher)(nil)

type flushRequestMode uint8

const (
	flushRequestCron flushRequestMode = iota
	flushRequestCheckpointBounded
	flushRequestForce
)

type flushScheduleMode uint8

const (
	flushScheduleCron flushScheduleMode = iota
	flushScheduleCheckpointBounded
	flushScheduleForce
)

func (mode flushScheduleMode) bypassFlushReady() bool {
	return mode == flushScheduleCheckpointBounded || mode == flushScheduleForce
}

func (mode flushScheduleMode) resetFlushDeadline() bool {
	return mode != flushScheduleCheckpointBounded
}

func (mode flushScheduleMode) objectScanLowerBound(lastCkp types.TS) types.TS {
	// A checkpoint-bounded or forced flush must consider the same object set
	// as IsTableTailFlushed: every active appendable object at or before the
	// request end. Such an object can receive writes after it was created, so
	// its creation timestamp cannot be used to exclude it from recovery.
	if mode.bypassFlushReady() {
		return types.TS{}
	}
	return lastCkp
}

type FlushRequest struct {
	mode flushRequestMode
	tree *logtail.DirtyTreeEntry
}

type FlusherOption func(*flushImpl)

func WithFlusherCronPeriod(period time.Duration) FlusherOption {
	return func(flusher *flushImpl) {
		flusher.cronPeriod = period
	}
}

func WithFlusherInterval(interval time.Duration) FlusherOption {
	return func(flusher *flushImpl) {
		flusher.flushInterval = interval
	}
}

// WithEarlyTableFlushCheck enables one read-only completion check after the
// first table flush request. Zero leaves the ordinary retry cadence unchanged.
func WithEarlyTableFlushCheck(delay time.Duration) FlusherOption {
	return func(flusher *flushImpl) {
		flusher.earlyTableFlushCheck = delay
	}
}

func WithFlusherCfg(cfg FlushCfg) FlusherOption {
	return func(flusher *flushImpl) {
		WithEarlyTableFlushCheck(cfg.EarlyTableFlushCheck)(flusher)
		WithFlusherInterval(cfg.FlushInterval)(flusher)
		WithFlusherCronPeriod(cfg.CronPeriod)(flusher)
		WithFlusherForceTimeout(cfg.ForceFlushTimeout)(flusher)
		WithFlusherForceCheckInterval(cfg.ForceFlushCheckInterval)(flusher)
	}
}

func WithFlusherForceTimeout(timeout time.Duration) FlusherOption {
	return func(flusher *flushImpl) {
		for {
			var newCfg FlushMutableCfg
			oldCfg := flusher.mutableCfg.Load()
			if oldCfg == nil {
				newCfg.ForceFlushTimeout = timeout
				if flusher.mutableCfg.CompareAndSwap(oldCfg, &newCfg) {
					break
				}
			} else {
				newCfg = *oldCfg
				newCfg.ForceFlushTimeout = timeout
				if flusher.mutableCfg.CompareAndSwap(oldCfg, &newCfg) {
					break
				}
			}
		}
	}
}

func WithFlusherForceCheckInterval(interval time.Duration) FlusherOption {
	return func(flusher *flushImpl) {
		for {
			var newCfg FlushMutableCfg
			oldCfg := flusher.mutableCfg.Load()
			if oldCfg == nil {
				newCfg.ForceFlushCheckInterval = interval
				if flusher.mutableCfg.CompareAndSwap(oldCfg, &newCfg) {
					break
				}
			} else {
				newCfg = *oldCfg
				newCfg.ForceFlushCheckInterval = interval
				if flusher.mutableCfg.CompareAndSwap(oldCfg, &newCfg) {
					break
				}
			}
		}
	}
}

type flusher struct {
	rt                 *dbutils.Runtime
	catalogCache       *catalog.Catalog
	sourcer            logtail.Collector
	checkpointSchduler CheckpointScheduler

	impl atomic.Pointer[flushImpl]
}

func NewFlusher(
	rt *dbutils.Runtime,
	checkpointSchduler CheckpointScheduler,
	catalogCache *catalog.Catalog,
	sourcer logtail.Collector,
	noop bool,
	opts ...FlusherOption,
) Flusher {
	flusher := &flusher{
		rt:                 rt,
		checkpointSchduler: checkpointSchduler,
		catalogCache:       catalogCache,
		sourcer:            sourcer,
	}
	if noop {
		return flusher
	}
	flusher.impl.Store(newFlusherImpl(rt, checkpointSchduler, catalogCache, sourcer, opts...))
	// flusher.impl.Load().Start()
	return flusher
}

func (f *flusher) Start() {
	if impl := f.impl.Load(); impl != nil {
		impl.Start()
	} else {
		logutil.Info("flusher.noop.start")
	}
}

func (f *flusher) IsNoop() bool {
	return f.impl.Load() == nil
}

func (f *flusher) IsAllChangesFlushed(start, end types.TS, doPrint bool) bool {
	impl := f.impl.Load()
	if impl == nil {
		return false
	}
	return impl.IsAllChangesFlushed(start, end, doPrint)
}

func (f *flusher) Restart(opts ...FlusherOption) {
	newImpl := newFlusherImpl(
		f.rt,
		f.checkpointSchduler,
		f.catalogCache,
		f.sourcer,
		opts...,
	)

	for {
		oldImpl := f.impl.Load()
		if f.impl.CompareAndSwap(oldImpl, newImpl) {
			if oldImpl != nil {
				oldImpl.Stop()
			}
			break
		}
	}
	newImpl.Start()
}

func (f *flusher) FlushTable(ctx context.Context, dbID, tableID uint64, ts types.TS) error {
	impl := f.impl.Load()
	if impl == nil {
		return ErrFlusherStopped
	}
	return impl.FlushTable(ctx, dbID, tableID, ts)
}

func (f *flusher) ForceFlush(ctx context.Context, ts types.TS) error {
	impl := f.impl.Load()
	if impl == nil {
		return ErrFlusherStopped
	}
	return impl.ForceFlush(ctx, ts)
}

func (f *flusher) ForceFlushWithInterval(
	ctx context.Context, ts types.TS, flushInterval time.Duration,
) (err error) {
	impl := f.impl.Load()
	if impl == nil {
		return ErrFlusherStopped
	}
	return impl.ForceFlushWithInterval(ctx, ts, flushInterval)
}

func (f *flusher) ChangeForceFlushTimeout(timeout time.Duration) {
	impl := f.impl.Load()
	if impl == nil {
		logutil.Warn("flusher.stopped")
		return
	}
	impl.ChangeForceFlushTimeout(timeout)
}

func (f *flusher) ChangeForceCheckInterval(interval time.Duration) {
	impl := f.impl.Load()
	if impl == nil {
		logutil.Warn("flusher.stopped")
		return
	}
	impl.ChangeForceCheckInterval(interval)
}

func (f *flusher) GetCfg() FlushCfg {
	impl := f.impl.Load()
	if impl == nil {
		return FlushCfg{}
	}
	return impl.GetCfg()
}

func (f *flusher) Stop() {
	impl := f.impl.Load()
	if impl == nil {
		return
	}
	if f.impl.CompareAndSwap(impl, nil) {
		impl.Stop()
	}
}

type flushImpl struct {
	earlyTableFlushCheck time.Duration
	mutableCfg           atomic.Pointer[FlushMutableCfg]
	flushInterval        time.Duration
	cronPeriod           time.Duration
	flushLag             time.Duration
	flushQueueSize       int

	sourcer            logtail.Collector
	catalogCache       *catalog.Catalog
	checkpointSchduler CheckpointScheduler
	rt                 *dbutils.Runtime

	cronTrigger   *tasks.CancelableJob
	flushRequestQ sm.Queue

	objMemSizeList []tableAndSize

	stalledCheckpointPickBounded bool
	stalledCheckpointFlushAge    time.Duration

	// Log throttling for collectTableMemUsage
	logThrottleMu   sync.Mutex
	lastLogTime     time.Time
	lastLogPressure float64
	lastLogSize     int64

	onceStart sync.Once
	onceStop  sync.Once
}

func newFlusherImpl(
	rt *dbutils.Runtime,
	checkpointSchduler CheckpointScheduler,
	catalogCache *catalog.Catalog,
	sourcer logtail.Collector,
	opts ...FlusherOption,
) *flushImpl {
	flusher := &flushImpl{
		rt:                 rt,
		checkpointSchduler: checkpointSchduler,
		catalogCache:       catalogCache,
		sourcer:            sourcer,
	}
	for _, opt := range opts {
		opt(flusher)
	}

	flusher.fillDefaults()

	flusher.flushRequestQ = sm.NewSafeQueue(
		flusher.flushQueueSize,
		100,
		flusher.onFlushRequest,
	)

	flusher.cronTrigger = tasks.NewCancelableCronJob(
		"flusher",
		flusher.cronPeriod,
		flusher.triggerJob,
		true,
		1,
	)
	return flusher
}

func (flusher *flushImpl) fillDefaults() {
	if flusher.cronPeriod <= 0 {
		flusher.cronPeriod = time.Second * 5
	}
	cfg := flusher.mutableCfg.Load()
	if cfg == nil {
		cfg = new(FlushMutableCfg)
		flusher.mutableCfg.Store(cfg)
	}
	if cfg.ForceFlushTimeout <= 0 {
		cfg.ForceFlushTimeout = time.Second * 90
	}
	if cfg.ForceFlushCheckInterval <= 0 {
		cfg.ForceFlushCheckInterval = time.Millisecond * 500
	}
	if flusher.flushInterval <= 0 {
		flusher.flushInterval = time.Minute
	}
	if flusher.stalledCheckpointFlushAge <= 0 {
		flusher.stalledCheckpointFlushAge = deriveStalledCheckpointFlushAge(flusher.flushInterval)
	}
	// TODO: what is flushLag? Here just refactoring the original code.
	if flusher.flushLag <= 0 {
		if flusher.flushInterval < time.Second {
			flusher.flushLag = 0
		} else {
			flusher.flushLag = time.Second * 3
		}
	}

	if flusher.flushQueueSize <= 0 {
		flusher.flushQueueSize = 1000
	}
}

func deriveStalledCheckpointFlushAge(flushInterval time.Duration) time.Duration {
	// Give normal flushing two opportunities before using the bounded
	// recovery path. Cap the delay at the historical production threshold,
	// while allowing intentionally fast flush configurations to recover at
	// the same cadence.
	if flushInterval <= 0 || flushInterval >= maxStalledCheckpointFlushAge/2 {
		return maxStalledCheckpointFlushAge
	}
	return 2 * flushInterval
}

func (flusher *flushImpl) triggerJob(ctx context.Context) {
	if flusher.sourcer == nil {
		return
	}
	flusher.sourcer.Run(flusher.flushLag)
	var entry *logtail.DirtyTreeEntry
	mode := flushRequestCron
	intent := flusher.checkpointSchduler.PendingIncrementalCheckpoint()
	if bounded := flusher.pickStalledCheckpointFlushEntry(intent); bounded {
		entry = flusher.makeStalledCheckpointFlushEntry()
		if entry == nil {
			entry = flusher.sourcer.GetAndRefreshMerged()
		} else {
			mode = flushRequestCheckpointBounded
		}
	} else {
		entry = flusher.sourcer.GetAndRefreshMerged()
	}
	flusher.enqueueFlush(entry, mode)
	_, ts := entry.GetTimeRange()
	flusher.checkpointSchduler.TryScheduleCheckpoint(ts, false)
}

func (flusher *flushImpl) pickStalledCheckpointFlushEntry(intent *CheckpointEntry) bool {
	if !shouldScheduleStalledCheckpointFlush(intent, flusher.stalledCheckpointFlushAge) {
		flusher.stalledCheckpointPickBounded = false
		return false
	}
	flusher.stalledCheckpointPickBounded = !flusher.stalledCheckpointPickBounded
	return flusher.stalledCheckpointPickBounded
}

func (flusher *flushImpl) enqueueCronFlush(entry *logtail.DirtyTreeEntry) {
	flusher.enqueueFlush(entry, flushRequestCron)
}

func (flusher *flushImpl) enqueueFlush(entry *logtail.DirtyTreeEntry, mode flushRequestMode) {
	if entry == nil || entry.IsEmpty() {
		return
	}
	request := &FlushRequest{
		mode: mode,
		tree: entry,
	}
	flusher.flushRequestQ.Enqueue(request)
}

func (flusher *flushImpl) onFlushRequest(items ...any) {
	fromCrons, fromForce, fromCheckpointBounded := mergeFlushRequests(items...)
	flusher.scheduleFlush(fromForce, flushScheduleForce)
	for _, entry := range fromCheckpointBounded {
		flusher.scheduleFlush(entry, flushScheduleCheckpointBounded)
	}
	flusher.scheduleFlush(fromCrons, flushScheduleCron)
}

func mergeFlushRequests(items ...any) (
	fromCrons *logtail.DirtyTreeEntry,
	fromForce *logtail.DirtyTreeEntry,
	fromCheckpointBounded []*logtail.DirtyTreeEntry,
) {
	mergeEntry := func(merged, entry *logtail.DirtyTreeEntry) *logtail.DirtyTreeEntry {
		if merged == nil {
			start, end := entry.GetTimeRange()
			merged = logtail.NewDirtyTreeEntry(start, end, model.NewTree())
		}
		merged.Merge(entry)
		return merged
	}
	for _, item := range items {
		e := item.(*FlushRequest)
		switch e.mode {
		case flushRequestForce:
			fromForce = mergeEntry(fromForce, e.tree)
		case flushRequestCheckpointBounded:
			fromCheckpointBounded = append(fromCheckpointBounded, e.tree)
		default:
			fromCrons = mergeEntry(fromCrons, e.tree)
		}
	}
	if fromCrons == nil {
		fromCrons = logtail.NewEmptyDirtyTreeEntry()
	}
	if fromForce == nil {
		fromForce = logtail.NewEmptyDirtyTreeEntry()
	}
	return
}

func (flusher *flushImpl) scheduleFlush(
	entry *logtail.DirtyTreeEntry,
	mode flushScheduleMode,
) {
	if _, injected := objectio.PrintFlushEntryInjected(); injected {
		logutil.Infof("scheduleFlush: %v", entry.String())
	}
	if entry.IsEmpty() {
		return
	}
	lastCkp := types.TS{}
	if ckp := flusher.checkpointSchduler.MaxIncrementalCheckpoint(); ckp != nil {
		if ckp.IsFinished() {
			lastCkp = ckp.GetEnd()
		} else if ckp.GetStart().Physical() > 0 {
			lastCkp = ckp.GetStart().Prev()
		}
	}
	lastCkp = mode.objectScanLowerBound(lastCkp)
	pressure := flusher.collectTableMemUsage(entry, lastCkp)
	flusher.checkFlushConditionAndFire(entry, mode, pressure, lastCkp)
	// The list is reused. It must not keep tables that the catalog unloads, also
	// not behind its next, shorter length.
	clear(flusher.objMemSizeList)
	flusher.objMemSizeList = flusher.objMemSizeList[:0]
}

func (flusher *flushImpl) makeStalledCheckpointFlushEntry() *logtail.DirtyTreeEntry {
	if flusher.sourcer == nil || flusher.checkpointSchduler == nil {
		return nil
	}
	intent := flusher.checkpointSchduler.PendingIncrementalCheckpoint()
	return makeStalledCheckpointFlushEntry(flusher.sourcer, intent, flusher.stalledCheckpointFlushAge)
}

func makeStalledCheckpointFlushEntry(
	sourcer logtail.Collector,
	intent *CheckpointEntry,
	threshold time.Duration,
) *logtail.DirtyTreeEntry {
	if sourcer == nil || !shouldScheduleStalledCheckpointFlush(intent, threshold) {
		return nil
	}
	start, end := intent.GetStart(), intent.GetEnd()
	entry := sourcer.ScanInRangePruned(start, end)
	if entry.IsEmpty() {
		return nil
	}
	logutil.Info(
		"flusher.ckp.bounded",
		zap.String("start", start.ToString()),
		zap.String("end", end.ToString()),
		zap.Duration("age", intent.Age()),
		zap.Int("tables", entry.GetTree().TableCount()),
	)
	return entry
}

func shouldScheduleStalledCheckpointFlush(intent *CheckpointEntry, threshold time.Duration) bool {
	if intent == nil || !intent.IsPendding() || intent.IsFlushChecked() {
		return false
	}
	return intent.Age() > threshold
}

func foreachAobjBefore(_ context.Context,
	table *catalog.TableEntry, ts types.TS, lastCkp types.TS,
	df func(*catalog.ObjectEntry),
	tf func(*catalog.ObjectEntry),
) {

	// Note: no need to wait because it is ok to omit a commiting aobj
	// 1. it will be caught by the next run.
	// 2. the ts is lagged, lowering the possibility of missing aobj. In contrast, we have to wait when checkpoint pending checkpoint tasks
	// table.WaitDataObjectCommitted(ts)
	// table.WaitTombstoneObjectCommitted(ts)
	data := table.MakeDataObjectSnapshot()
	data.AscendGroup(catalog.ObjectListGroupAppendableCreate, lastCkp, func(item *catalog.ObjectEntry) bool {
		if item.CreatedAt.GT(&ts) {
			return false
		}
		df(item)
		return true
	})

	tomb := table.MakeTombstoneObjectSnapshot()
	tomb.AscendGroup(catalog.ObjectListGroupAppendableCreate, lastCkp, func(item *catalog.ObjectEntry) bool {
		if item.CreatedAt.GT(&ts) {
			return false
		}
		tf(item)
		return true
	})
}

func (flusher *flushImpl) collectTableMemUsage(entry *logtail.DirtyTreeEntry, lastCkp types.TS) (memPressureRate float64) {
	// reuse the list
	flusher.objMemSizeList = flusher.objMemSizeList[:0]
	sizevisitor := new(model.BaseTreeVisitor)
	var totalSize int
	_, end := entry.GetTimeRange()
	sizevisitor.TableFn = func(did, tid uint64) error {
		var table *catalog.TableEntry
		db, err := flusher.catalogCache.GetDatabaseByID(did)
		if err == nil {
			table, err = db.GetTableEntryByID(tid)
		}
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			// It was flushed after the tree was made, and then unloaded.
			return moerr.GetOkStopCurrRecur()
		}
		if err != nil {
			panic(err)
		}
		table.Stats.Init(flusher.flushInterval)
		var asize, dsize int
		df := func(obj *catalog.ObjectEntry) {
			asize += obj.GetObjectData().EstimateMemSize()
		}
		tf := func(obj *catalog.ObjectEntry) {
			dsize += obj.GetObjectData().EstimateMemSize()
		}
		foreachAobjBefore(context.Background(), table, end, lastCkp, df, tf)
		totalSize += asize + dsize
		flusher.objMemSizeList = append(flusher.objMemSizeList, tableAndSize{table, asize, dsize})
		return moerr.GetOkStopCurrRecur()
	}
	if err := entry.GetTree().Visit(sizevisitor); err != nil {
		panic(err)
	}

	slices.SortFunc(flusher.objMemSizeList, func(a, b tableAndSize) int {
		return b.asize - a.asize // sort by asize desc
	})

	pressure := float64(totalSize) / float64(RuntimeOverallFlushMemCap.Load())
	if pressure > 1.0 {
		pressure = 1.0
	}

	// Throttle logging: only log if enough time has passed or values changed significantly
	flusher.logThrottleMu.Lock()
	now := time.Now()
	shouldLog := false
	const (
		logInterval           = 1 * time.Minute   // 距离上次打印超过1分钟
		changeThreshold       = 0.2               // 相对变化超过20%
		absoluteSizeThreshold = 256 * 1024 * 1024 // 绝对大小超过256MB (约1/4的总体上限)
		pressureThreshold     = 0.5               // pressure占比超过50%
	)

	if flusher.lastLogTime.IsZero() {
		// First time, always log
		shouldLog = true
	} else {
		timeSinceLastLog := now.Sub(flusher.lastLogTime)
		pressureChange := math.Abs(pressure - flusher.lastLogPressure)
		sizeChange := math.Abs(float64(totalSize)-float64(flusher.lastLogSize)) / float64(max(flusher.lastLogSize, int64(1)))

		// Log if:
		// 1. 距离上次打印超过1分钟，或者
		// 2. 相对变化比较大（pressure或size变化超过阈值），或者
		// 3. 绝对值比较大（totalSize超过绝对阈值），或者
		// 4. 占比比较大（pressure超过阈值）
		if timeSinceLastLog >= logInterval ||
			pressureChange >= changeThreshold ||
			sizeChange >= changeThreshold ||
			totalSize >= absoluteSizeThreshold ||
			pressure >= pressureThreshold {
			shouldLog = true
		}
	}

	if shouldLog {
		flusher.lastLogTime = now
		flusher.lastLogPressure = pressure
		flusher.lastLogSize = int64(totalSize)
		flusher.logThrottleMu.Unlock()

		logutil.Info(
			"flusher.collect.mem.usage",
			zap.Float64("pressure", pressure),
			zap.String("size", units.BytesSize(float64(totalSize))),
		)
	} else {
		flusher.logThrottleMu.Unlock()
	}

	return pressure
}

func (flusher *flushImpl) fireFlushTabletail(
	table *catalog.TableEntry,
	end, lastCkp types.TS,
) error {
	return flusher.fireFlushTabletailWithPolicy(table, end, lastCkp, nil)
}

// partialReady is checked only when an older-to-newer scan stops at an object
// that cannot be compacted. Forced flushes pass nil and retry any remainder.
// flushIsSmall reports whether the objects together have less than 1 MB.
func flushIsSmall(groups ...[]*catalog.ObjectEntry) bool {
	size := 0
	for _, objects := range groups {
		for _, object := range objects {
			if object == nil {
				continue
			}
			if size += object.GetObjectData().EstimateMemSize(); size >= mpool.MB {
				return false
			}
		}
	}
	return true
}

func (flusher *flushImpl) fireFlushTabletailWithPolicy(
	table *catalog.TableEntry,
	end, lastCkp types.TS,
	partialReady func(asize, dsize int) bool,
) error {
	tableDesc := fmt.Sprintf("%d-%s", table.ID, table.GetLastestSchemaLocked(false).Name)
	metas := make([]*catalog.ObjectEntry, 0, 10)
	tombstoneMetas := make([]*catalog.ObjectEntry, 0, 10)
	df := func(obj *catalog.ObjectEntry) {
		metas = append(metas, obj)
	}
	tf := func(obj *catalog.ObjectEntry) {
		tombstoneMetas = append(tombstoneMetas, obj)
	}
	foreachAobjBefore(context.Background(), table, end, lastCkp, df, tf)
	if len(metas) == 0 && len(tombstoneMetas) == 0 {
		logutil.Warn(
			"flusher.table.tail.empty.fire",
			zap.String("table", tableDesc),
			zap.String("end", end.ToString()),
			zap.String("last-ckp", lastCkp.ToString()),
		)
		return nil
	}

	// Both create groups are ordered by CreatedAt. Do not skip a busy older
	// object and flush a newer one: only the contiguous prepared prefix is
	// eligible for this round. Data and tombstones have independent prefixes.
	readyDataCount := 0
	readyTombstoneCount := 0
	deferredData := 0
	deferredTombstones := 0
	for i, meta := range metas {
		if !meta.GetObjectData().PrepareCompact() {
			// The suffix is deferred without probing its newer objects.
			deferredData = len(metas) - i
			break
		}
		readyDataCount++
	}
	for i, meta := range tombstoneMetas {
		if !meta.GetObjectData().PrepareCompact() {
			// Keep the same oldest-first boundary as data objects.
			deferredTombstones = len(tombstoneMetas) - i
			break
		}
		readyTombstoneCount++
	}
	readyData := metas[:readyDataCount]
	readyTombstones := tombstoneMetas[:readyTombstoneCount]
	if deferredData > 0 {
		logutil.Info("flusher.data.prepare.compact.false",
			zap.String("table", tableDesc),
			zap.Int("deferred-count", deferredData),
			zap.Int("unscanned-count", deferredData-1))
	}
	if deferredTombstones > 0 {
		logutil.Info("flusher.tombstones.prepare.compact.false",
			zap.String("table", tableDesc),
			zap.String("obj", tombstoneMetas[len(tombstoneMetas)-deferredTombstones].ID().String()),
			zap.Int("unscanned-count", deferredTombstones-1))
	}
	deferred := deferredData > 0 || deferredTombstones > 0
	if len(readyData) == 0 && len(readyTombstones) == 0 {
		if deferred {
			return moerr.GetOkExpectedEOB()
		}
		return nil
	}
	if deferred && partialReady != nil {
		var asize, dsize int
		for _, meta := range readyData {
			asize += meta.GetObjectData().EstimateMemSize()
		}
		for _, meta := range readyTombstones {
			dsize += meta.GetObjectData().EstimateMemSize()
		}
		if !partialReady(asize, dsize) {
			return moerr.GetOkExpectedEOB()
		}
	}
	// A task factory retains these slices after this call returns. Copy only
	// admitted prefixes so a small task does not retain the deferred suffix's
	// backing array, and rejected rounds allocate no extra ready arrays.
	if len(readyData) > 0 {
		readyData = slices.Clone(readyData)
	} else {
		readyData = nil
	}
	if len(readyTombstones) > 0 {
		readyTombstones = slices.Clone(readyTombstones)
	} else {
		readyTombstones = nil
	}
	if len(readyData) == 0 {
		readyData = append(readyData, nil) // tombstone-only first chunk
	}

	taskType := tasks.FlushTableTailTask
	if flushIsSmall(readyData, readyTombstones) {
		taskType = tasks.FlushSmallTableTailTask
	}

	metaChunks := slices.Chunk(readyData, 400)
	firstChunk := true
	for chunk := range metaChunks {
		tombstoneOnly := len(chunk) == 1 && chunk[0] == nil
		if tombstoneOnly {
			chunk = chunk[:0] // remove the placeholder
		}
		// The factory captures this slice; keep each admitted chunk immutable.
		scopes := make([]model.ID, 0, len(chunk)+len(readyTombstones))
		for _, meta := range chunk {
			scopes = append(scopes, *meta.AsCommonID())
		}
		if firstChunk {
			for _, meta := range readyTombstones {
				scopes = append(scopes, *meta.AsCommonID())
			}
		}
		var factory tasks.TxnTaskFactory
		if firstChunk {
			factory = jobs.FlushTableTailTaskFactory(chunk, readyTombstones, flusher.rt)
			firstChunk = false
		} else {
			logutil.Info("flusher.table.tail.fire.chunk",
				zap.String("table", tableDesc),
				zap.Int("chunk-size", len(chunk)),
			)
			factory = jobs.FlushTableTailTaskFactory(chunk, nil, flusher.rt)
		}

		_, err := flusher.rt.Scheduler.ScheduleMultiScopedTxnTask(
			nil, taskType, scopes, factory)
		if err != nil {
			if err != tasks.ErrScheduleScopeConflict {
				logutil.Error("flusher.table.tail.sched.failure",
					zap.String("table", tableDesc),
					zap.Error(err),
				)
			}
			return moerr.GetOkExpectedEOB()
		}
	}

	if deferred {
		// Partial admission must not postpone retries by resetting the deadline.
		return moerr.GetOkExpectedEOB()
	}
	return nil
}

func (flusher *flushImpl) checkFlushConditionAndFire(
	entry *logtail.DirtyTreeEntry, mode flushScheduleMode, pressure float64, lastCkp types.TS,
) {
	count := 0
	_, end := entry.GetTimeRange()
	for _, ticket := range flusher.objMemSizeList {
		table, asize, dsize := ticket.tbl, ticket.asize, ticket.dsize

		if mode.bypassFlushReady() {
			logName := "flusher.force"
			if mode == flushScheduleCheckpointBounded {
				logName = "flusher.ckp.bounded.flush"
			}
			logutil.Info(
				logName,
				zap.Uint64("id", table.ID),
				zap.String("name", table.GetLastestSchemaLocked(false).Name),
			)
			if err := flusher.fireFlushTabletail(table, end, lastCkp); err == nil && mode.resetFlushDeadline() {
				table.Stats.ResetDeadline(flusher.flushInterval)
			}
			continue
		}

		// Reuse the same pressure sample for a partial prefix. A new random
		// draw could admit the whole table but reject its eligible prefix for
		// reasons unrelated to the prefix's actual size.
		pressureDraw := -1.0
		dropped := !table.IsActive()
		if dropped {
			count++
		}
		deadlinePassed := table.Stats.GetFlushDeadline().Before(time.Now())
		flushReady := func(asize, dsize int) bool {
			if dropped {
				if pressure < 0.5 || count < 200 {
					// if the table has been dropped, flush it immediately if
					// resources are available.
					// count is used to avoid too many flushes in one round
					return true
				}
				return false
			}
			// time to flush
			if deadlinePassed {
				return true
			}
			// this table is too large, flush it
			if asize+dsize > int(FlushMemCapacity.Load()) {
				return true
			}
			// unflushed data is too large, flush it
			if asize > mpool.MB {
				if pressureDraw < 0 {
					pressureDraw = rand.Float64()
				}
				return pressureDraw < pressure
			}
			return false
		}

		ready := flushReady(asize, dsize)

		if asize+dsize > 2*1000*1024 {
			logutil.Info(
				"flusher.table.tail",
				zap.String("name", table.GetLastestSchemaLocked(false).Name),
				zap.String("size", units.BytesSize(float64(asize+dsize))),
				zap.String("dsize", units.BytesSize(float64(dsize))),
				zap.Duration("count-down", time.Until(table.Stats.GetFlushDeadline())),
				zap.Bool("ready", ready),
			)
		}

		if ready {
			if err := flusher.fireFlushTabletailWithPolicy(table, end, lastCkp, flushReady); err == nil {
				table.Stats.ResetDeadline(flusher.flushInterval)
			}
		}
	}
}

func (flusher *flushImpl) ChangeForceFlushTimeout(timeout time.Duration) {
	WithFlusherForceTimeout(timeout)(flusher)
}

func (flusher *flushImpl) ChangeForceCheckInterval(interval time.Duration) {
	WithFlusherForceCheckInterval(interval)(flusher)
}

func (flusher *flushImpl) ForceFlush(
	ctx context.Context, ts types.TS,
) (err error) {
	return flusher.ForceFlushWithInterval(
		ctx, ts, 0,
	)
}

func (flusher *flushImpl) ForceFlushWithInterval(
	ctx context.Context,
	ts types.TS,
	flushInterval time.Duration,
) (err error) {
	makeRequest := func() *FlushRequest {
		tree := flusher.sourcer.ScanInRangePruned(types.TS{}, ts)
		if tree.IsEmpty() {
			return nil
		}
		entry := logtail.NewDirtyTreeEntry(types.TS{}, ts, tree.GetTree())
		request := &FlushRequest{
			mode: flushRequestForce,
			tree: entry,
		}
		// logutil.Infof("try flush %v",tree.String())
		return request
	}
	op := func() (ok bool, err error) {
		request := makeRequest()
		if request == nil {
			return true, nil
		}
		if _, err = flusher.flushRequestQ.Enqueue(request); err != nil {
			return true, err
		}
		return false, nil
	}

	cfg := flusher.mutableCfg.Load()

	if flushInterval <= 0 {
		flushInterval = cfg.ForceFlushCheckInterval
	}
	if err = util.RetryWithInterval(
		ctx,
		op,
		flushInterval,
	); err != nil {
		return moerr.NewInternalErrorf(ctx, "force flush failed: %v", err)
	}
	_, sarg, _ := fault.TriggerFault(objectio.FJ_FlushTimeout)
	if sarg != "" {
		err = moerr.NewInternalError(ctx, sarg)
	}
	return
}

func (flusher *flushImpl) GetCfg() FlushCfg {
	var cfg FlushCfg
	mCfg := flusher.mutableCfg.Load()
	cfg.ForceFlushTimeout = mCfg.ForceFlushTimeout
	cfg.ForceFlushCheckInterval = mCfg.ForceFlushCheckInterval
	cfg.EarlyTableFlushCheck = flusher.earlyTableFlushCheck
	cfg.FlushInterval = flusher.flushInterval
	cfg.CronPeriod = flusher.cronPeriod
	return cfg
}

func (flusher *flushImpl) FlushTable(
	ctx context.Context,
	dbID, tableID uint64,
	ts types.TS,
) (err error) {
	iarg, sarg, flush := fault.TriggerFault("flush_table_error")
	if flush && (iarg == 0 || rand.Int63n(iarg) == 0) {
		return moerr.NewInternalError(ctx, sarg)
	}

	interval := flusher.mutableCfg.Load().ForceFlushCheckInterval
	early := flusher.earlyTableFlushCheck
	return util.RetryWithInterval(ctx, func() (bool, error) {
		tree := flusher.sourcer.ScanInRangePruned(types.TS{}, ts)
		tableTree := tree.GetTree().GetTable(tableID)
		if tableTree == nil {
			return true, nil
		}

		nTree := model.NewTree()
		nTree.Tables[tableID] = tableTree
		request := &FlushRequest{
			mode: flushRequestForce,
			tree: logtail.NewDirtyTreeEntry(types.TS{}, ts, nTree),
		}
		if _, err := flusher.flushRequestQ.Enqueue(request); err != nil {
			return true, err
		}
		// RetryWithInterval starts its ticker before the first call. A slow
		// flush still retries on the original ticks, never on this early check.
		if early <= 0 || early >= interval {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return true, context.Cause(ctx)
		case <-time.After(early):
			early = 0
			remaining := flusher.sourcer.ScanInRangePruned(types.TS{}, ts)
			return remaining.GetTree().GetTable(tableID) == nil, nil
		}
	}, interval)
}

func (flusher *flushImpl) IsAllChangesFlushed(
	start, end types.TS, doPrint bool,
) bool {
	return IsAllDirtyFlushed(flusher.sourcer, flusher.catalogCache, start, end, doPrint)
}

func (flusher *flushImpl) Start() {
	flusher.onceStart.Do(func() {
		flusher.flushRequestQ.Start()
		flusher.cronTrigger.Start()
		cfg := flusher.mutableCfg.Load()
		logutil.Info(
			"flusher.start",
			zap.Duration("cron-period", flusher.cronPeriod),
			zap.Duration("flush-interval", flusher.flushInterval),
			zap.Duration("flush-lag", flusher.flushLag),
			zap.Duration("stalled-checkpoint-flush-age", flusher.stalledCheckpointFlushAge),
			zap.Duration("force-flush-timeout", cfg.ForceFlushTimeout),
			zap.Duration("force-flush-check-interval", cfg.ForceFlushCheckInterval),
		)
	})
}

func (flusher *flushImpl) Stop() {
	flusher.onceStop.Do(func() {
		flusher.cronTrigger.Stop()
		flusher.flushRequestQ.Stop()
		logutil.Info("flusher.stop")
	})
}
