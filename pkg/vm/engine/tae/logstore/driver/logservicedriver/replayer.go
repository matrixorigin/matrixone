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

package logservicedriver

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/btree"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver/entry"
	"github.com/samber/lo"
	"go.uber.org/zap"
)

type ReadState int32

const (
	ReadState_InLoop = iota
	ReadState_InLoopDone
	ReadState_AllDone
)

const (
	DefaultPollTruncateInterval = time.Second * 5
)

var errReplayPanicked = moerr.NewInternalErrorNoCtx("WAL replay panicked")

type pendingDSNRange struct {
	start uint64
	end   uint64
	psn   uint64
}

type ReplayOption func(*replayer)

func WithReplayerWaitMore(wait func() bool) ReplayOption {
	return func(r *replayer) {
		r.waitMoreRecords = wait
	}
}

func WithReplayerOnWriteSkip(f func(map[uint64]uint64)) ReplayOption {
	return func(r *replayer) {
		if r.onWriteSkip != nil {
			r.onWriteSkip = func(skipMap map[uint64]uint64) {
				f(skipMap)
				r.onWriteSkip(skipMap)
			}
		} else {
			r.onWriteSkip = f
		}
	}
}

func WithReplayerNeedWriteSkip(f func() bool) ReplayOption {
	return func(r *replayer) {
		r.needWriteSkip = f
	}
}

func WithReplayerOnLogRecord(f func(logservice.LogRecord)) ReplayOption {
	return func(r *replayer) {
		if r.onLogRecord != nil {
			r.onLogRecord = func(record logservice.LogRecord) {
				f(record)
				r.onLogRecord(record)
			}
		} else {
			r.onLogRecord = f
		}
	}
}

func WithReplayerOnUserLogEntry(f func(uint64, LogEntry)) ReplayOption {
	return func(r *replayer) {
		if r.onUserLogEntry != nil {
			r.onUserLogEntry = func(psn uint64, entry LogEntry) {
				f(psn, entry)
				r.onUserLogEntry(psn, entry)
			}
		} else {
			r.onUserLogEntry = f
		}
	}
}

func WithReplayerOnReplayDone(f func(error, DSNStats)) ReplayOption {
	return func(r *replayer) {
		if r.onReplayDone != nil {
			r.onReplayDone = func(resErr error, stats DSNStats) {
				f(resErr, stats)
				r.onReplayDone(resErr, stats)
			}
		} else {
			r.onReplayDone = f
		}
	}
}

func WithReplayerOnTruncate(f func(uint64)) ReplayOption {
	return func(r *replayer) {
		if r.onTruncate != nil {
			r.onTruncate = func(psn uint64) {
				f(psn)
				r.onTruncate(psn)
			}
		} else {
			r.onTruncate = f
		}
	}
}

func WithReplayerOnScheduled(f func(uint64, LogEntry)) ReplayOption {
	return func(r *replayer) {
		if r.onScheduled != nil {
			r.onScheduled = func(psn uint64, entry LogEntry) {
				f(psn, entry)
				r.onScheduled(psn, entry)
			}
		} else {
			r.onScheduled = f
		}
	}
}

func WithReplayerOnApplied(f func(*entry.Entry)) ReplayOption {
	return func(r *replayer) {
		if r.onApplied != nil {
			r.onApplied = func(e *entry.Entry) {
				f(e)
				r.onApplied(e)
			}
		} else {
			r.onApplied = f
		}
	}
}

func WithReplayerPollTruncateInterval(interval time.Duration) ReplayOption {
	return func(r *replayer) {
		r.pollTruncateInterval = interval
	}
}

func WithReplayerUnmarshalLogRecord(f func(logservice.LogRecord) LogEntry) ReplayOption {
	return func(r *replayer) {
		r.logRecordToLogEntry = f
	}
}

func WithReplayerAppendSkipCmd(f func(ctx context.Context, skipMap map[uint64]uint64) error) ReplayOption {
	return func(r *replayer) {
		r.appendSkipCmd = f
	}
}

type replayerDriver interface {
	readFromBackend(
		ctx context.Context, firstPSN uint64, maxSize int,
	) (nextPSN uint64, records []logservice.LogRecord, err error)
	getTruncatedPSNFromBackend(ctx context.Context) (uint64, error)
	getWALTruncateFromBackend(ctx context.Context) (psn, checkpointedDSN uint64, err error)
	getClientForWrite() (*wrappedClient, error)
	GetMaxClient() int
}

type replayer struct {
	readBatchSize        int
	pollTruncateInterval time.Duration
	newEntry             func() *entry.Entry

	driver replayerDriver
	handle driver.ApplyHandle

	logRecordToLogEntry func(logservice.LogRecord) LogEntry
	appendSkipCmd       func(ctx context.Context, skipMap map[uint64]uint64) error
	onLogRecord         func(logservice.LogRecord)
	onUserLogEntry      func(uint64, LogEntry)
	onScheduled         func(uint64, LogEntry)
	onApplied           func(*entry.Entry)

	needWriteSkip func() bool
	onWriteSkip   func(map[uint64]uint64)
	onTruncate    func(uint64)
	onReplayDone  func(resErr error, stats DSNStats)

	// true means wait for more records after all existing records have been read
	waitMoreRecords func() bool

	replayedState struct {
		// Pending records are ordered by their start DSN. Requiring the ranges
		// in this tree to be disjoint makes the next record schedulable by an
		// exact lookup while allowing overlap checks against only its neighbors.
		pendingRecords *btree.BTreeG[pendingDSNRange]
		readCache      readCache

		// the DSN is monotonically continuously increasing and the corresponding
		// PSN may not be monotonically increasing due to the concurrent write.
		// So when writing a record, we logs the visible safe DSN in the record,
		// which is the maximum DSN that has been safely written to the backend
		// continuously without any gaps. It means that all records with DSN <=
		// safeDSN have been safely written to the backend. When replaying, we
		// can make sure that all records with DSN <= safeDSN have been replayed
		safeDSN uint64
		// This boundary is committed atomically with physical PSN truncation.
		// Only missing DSNs at or below it may be treated as checkpointed.
		checkpointedDSN atomic.Uint64

		firstAppliedDSN uint64
		firstAppliedLSN uint64

		lastAppliedDSN uint64
		lastAppliedLSN uint64
	}

	waterMarks struct {
		// psn to read for the next batch
		psnToRead uint64

		truncatedPSN uint64

		// the DSN watermark has been scheduled for apply
		dsnScheduled uint64

		minDSN uint64
		maxDSN uint64
	}

	stats struct {
		applyDuration time.Duration
		readDuration  time.Duration

		appliedLSNCount  atomic.Int64
		readPSNCount     int
		readDSNCount     int
		schedulePSNCount int
		scheduleLSNCount int
	}
}

func newReplayer(
	handle driver.ApplyHandle,
	driver replayerDriver,
	readBatchSize int,
	opts ...ReplayOption,
) *replayer {
	r := &replayer{
		handle:        handle,
		driver:        driver,
		readBatchSize: readBatchSize,
		newEntry:      entry.NewEmptyEntry,
	}
	r.replayedState.readCache = newReadCache()
	r.replayedState.pendingRecords = btree.NewG(32, func(a, b pendingDSNRange) bool {
		return a.start < b.start
	})
	r.waterMarks.dsnScheduled = math.MaxUint64
	r.waterMarks.minDSN = math.MaxUint64
	for _, opt := range opts {
		opt(r)
	}

	if r.pollTruncateInterval <= 0 {
		r.pollTruncateInterval = DefaultPollTruncateInterval
	}

	if r.logRecordToLogEntry == nil {
		r.logRecordToLogEntry = func(record logservice.LogRecord) LogEntry {
			e, err := DecodeLogEntry(record.Payload(), nil)
			if err != nil {
				logutil.Fatal(
					"Wal-Replay",
					zap.Error(err),
					zap.Uint64("psn", record.Lsn),
					zap.Any("type", record.Type),
				)
			}
			return e
		}
	}

	if r.appendSkipCmd == nil {
		r.appendSkipCmd = r.AppendSkipCmd
	}

	if r.waitMoreRecords == nil {
		r.waitMoreRecords = func() bool {
			return false
		}
	}

	return r
}

func (r *replayer) ExportDSNStats() DSNStats {
	return DSNStats{
		Min:       r.waterMarks.minDSN,
		Max:       r.waterMarks.maxDSN,
		Truncated: r.waterMarks.truncatedPSN,
	}
}

func (r *replayer) exportFields(level int) []zap.Field {
	ret := []zap.Field{
		zap.Duration("read-duration", r.stats.readDuration),
		zap.Int("read-psn-count", r.stats.readPSNCount),
		zap.Int("read-dsn-count", r.stats.readDSNCount),
		zap.Int64("apply-lsn-count", r.stats.appliedLSNCount.Load()),
		zap.Int("schedule-psn-count", r.stats.schedulePSNCount),
		zap.Int("schedule-lsn-count", r.stats.scheduleLSNCount),
		zap.Duration("apply-duration", r.stats.applyDuration),
		zap.Uint64("first-apply-dsn", r.replayedState.firstAppliedDSN),
		zap.Uint64("first-apply-lsn", r.replayedState.firstAppliedLSN),
		zap.Uint64("last-apply-dsn", r.replayedState.lastAppliedDSN),
		zap.Uint64("last-apply-lsn", r.replayedState.lastAppliedLSN),
	}
	if level > 0 {
		ret = append(ret,
			zap.Uint64("safe-dsn", r.replayedState.safeDSN),
			zap.Uint64("min-dsn", r.waterMarks.minDSN),
			zap.Uint64("max-dsn", r.waterMarks.maxDSN),
			zap.Uint64("dsn-scheduled", r.waterMarks.dsnScheduled),
		)
	}
	if level > 1 {
		ret = append(ret,
			zap.Any("dsn-psn-map", r.pendingDSNToPSNMap()),
		)
	}
	return ret
}

func (r *replayer) pendingDSNToPSNMap() map[uint64]uint64 {
	pending := make(map[uint64]uint64, r.replayedState.pendingRecords.Len())
	r.replayedState.pendingRecords.Ascend(func(record pendingDSNRange) bool {
		pending[record.start] = record.psn
		return true
	})
	return pending
}

func (r *replayer) findPendingOverlap(current pendingDSNRange) (pendingDSNRange, bool) {
	var (
		overlap pendingDSNRange
		found   bool
	)
	r.replayedState.pendingRecords.DescendLessOrEqual(
		current,
		func(record pendingDSNRange) bool {
			if record.end >= current.start {
				overlap = record
				found = true
			}
			return false
		},
	)
	if found {
		return overlap, true
	}
	r.replayedState.pendingRecords.AscendGreaterOrEqual(
		current,
		func(record pendingDSNRange) bool {
			if record.start <= current.end {
				overlap = record
				found = true
			}
			return false
		},
	)
	return overlap, found
}

func (r *replayer) initReadWatermarks(ctx context.Context) (err error) {
	var psn, checkpointedDSN uint64
	if psn, checkpointedDSN, err = r.driver.getWALTruncateFromBackend(ctx); err != nil {
		return
	}
	r.waterMarks.truncatedPSN = psn
	r.waterMarks.psnToRead = psn + 1
	r.replayedState.checkpointedDSN.Store(checkpointedDSN)
	r.waterMarks.maxDSN = checkpointedDSN
	return
}

func (r *replayer) Replay(
	ctx context.Context,
) (err error) {
	replayCtx, cancelReplay := context.WithCancelCause(ctx)
	defer cancelReplay(nil)

	var errMsg string
	panicking := true
	defer func() {
		if panicking {
			return
		}
		// Workers have finished. Catch cancellation after the last entry
		// completed while preserving an error already returned by replay.
		if err == nil {
			err = context.Cause(replayCtx)
		}
		fields := r.exportFields(0)
		logger := logutil.Info
		if err != nil {
			logger = logutil.Error
			fields = append(fields, zap.String("err-msg", errMsg))
			fields = append(fields, zap.Error(err))
		}
		logger(
			"Wal-Replay-Info",
			fields...,
		)
		if r.onReplayDone != nil {
			r.onReplayDone(err, r.ExportDSNStats())
		}
	}()

	// init the read watermarks to use the next sequnce number of the
	// truncated PSN as the start PSN to read
	if err = r.initReadWatermarks(replayCtx); err != nil {
		panicking = false
		return
	}

	var (
		wg              sync.WaitGroup
		applyC          = make(chan *entry.Entry, 20)
		applierPanicked bool
		applierPanicVal any
	)

	wg.Add(2)
	pollCtx, cancelPoll := context.WithCancel(replayCtx)
	go func() {
		defer wg.Done()
		applierPanicked, applierPanicVal = r.streamApplying(replayCtx, applyC, cancelReplay)
	}()
	go r.pollTruncateLoop(pollCtx, &wg)

	defer func() {
		// Replay is the only owner that closes applyC. Closing it here also
		// releases streamApplying when the read path unwinds through a panic.
		close(applyC)
		cancelPoll()
		wg.Wait()
		// Preserve a producer panic if Replay is already unwinding.
		if !panicking && applierPanicked {
			panicking = true
			panic(applierPanicVal)
		}
	}()

	errMsg, err = r.scheduleReplay(replayCtx, applyC)
	panicking = false
	return
}

func (r *replayer) scheduleReplay(ctx context.Context, applyC chan<- *entry.Entry) (errMsg string, err error) {
	var (
		readDone      bool
		lastScheduled *entry.Entry
		waitTime      = time.Millisecond
	)

	// read log records batch by batch and schedule the records for apply
	for {
		select {
		case <-ctx.Done():
			err = context.Cause(ctx)
			logutil.Error(
				"Wal-Replay-Context-Done",
				zap.Error(err),
			)
			return
		default:
		}

		if readDone, err = r.readNextBatch(ctx); err != nil || (readDone && !r.waitMoreRecords()) {
			break
		}

		if readDone && r.waitMoreRecords() {
			for err == nil {
				lastScheduled, err = r.tryScheduleApply(
					ctx, applyC, lastScheduled, ReadState_InLoopDone,
				)
			}
			if err == ErrAllRecordsRead {
				err = nil
			}
			if err != nil {
				errMsg = fmt.Sprintf("read loop schedule apply error: %v", err)
				return
			}
			time.Sleep(waitTime)
			waitTime *= 2
			if waitTime > time.Millisecond*128 {
				waitTime = time.Millisecond * 128
			}
			continue
		}
		waitTime = time.Millisecond

		// when the schedule DSN is less than the safe DSN, we try to
		// schedule some entries for apply
		for r.waterMarks.dsnScheduled < r.replayedState.safeDSN {
			if lastScheduled, err = r.tryScheduleApply(
				ctx, applyC, lastScheduled, ReadState_InLoop,
			); err != nil {
				break
			}
		}

		if err != nil {
			break
		}
	}

	if err != nil {
		errMsg = fmt.Sprintf("read and schedule error in loop: %v", err)
		return
	}

	for err == nil {
		lastScheduled, err = r.tryScheduleApply(
			ctx, applyC, lastScheduled, ReadState_AllDone,
		)
	}

	if err == ErrAllRecordsRead {
		err = nil
	}

	if err != nil {
		errMsg = fmt.Sprintf("schedule apply error: %v", err)
		return
	}

	r.replayedState.readCache.clear()

	if lastScheduled != nil {
		if err = lastScheduled.WaitDone(); err != nil {
			errMsg = fmt.Sprintf("apply error: %v", err)
		}
	}

	return
}

func (r *replayer) tryScheduleApply(
	ctx context.Context,
	applyC chan<- *entry.Entry,
	lastScheduled *entry.Entry,
	readState ReadState,
) (scheduled *entry.Entry, err error) {
	scheduled = lastScheduled
	if ctx.Err() != nil {
		return scheduled, context.Cause(ctx)
	}

	// readCache isEmpty means all readed records have been scheduled for apply
	if r.replayedState.readCache.isEmpty() {
		err = ErrAllRecordsRead
		return
	}

	dsn := r.waterMarks.dsnScheduled + 1
	pendingRecord, ok := r.replayedState.pendingRecords.Get(pendingDSNRange{start: dsn})
	psn := pendingRecord.psn
	// logutil.Infof("DEBUG-1: dsn %d, psn %d, ok %v, %v", dsn, psn, ok, r.waterMarks.dsnScheduled)

	// Senario 1 [dsn not found]:
	// dsn is not found in pendingRecords, which means the record
	// with the dsn has not been read from the backend
	if !ok {
		checkpointedDSN := r.replayedState.checkpointedDSN.Load()
		if dsn <= checkpointedDSN &&
			(dsn <= r.replayedState.safeDSN || readState == ReadState_AllDone) {
			// Physical PSN truncation can leave checkpointed DSN holes among
			// surviving records because the two orders are independent.
			if r.stats.schedulePSNCount == 0 {
				r.waterMarks.minDSN = dsn + 1
			}
			r.waterMarks.dsnScheduled = dsn
			if readState == ReadState_AllDone && r.replayedState.pendingRecords.Len() == 0 {
				r.waterMarks.dsnScheduled = checkpointedDSN
				if r.stats.schedulePSNCount == 0 {
					r.waterMarks.minDSN = checkpointedDSN + 1
				}
				if checkpointedDSN > r.waterMarks.maxDSN {
					r.waterMarks.maxDSN = checkpointedDSN
				}
				err = ErrAllRecordsRead
			}
			return
		}
		appliedLSNCount := r.stats.appliedLSNCount.Load()
		if appliedLSNCount == 0 && lastScheduled != nil {
			if err = lastScheduled.WaitDone(); err != nil {
				return
			}
			appliedLSNCount = r.stats.appliedLSNCount.Load()
		}
		if ctx.Err() != nil {
			return scheduled, context.Cause(ctx)
		}

		if dsn <= r.replayedState.safeDSN {
			// [dsn not found && dsn <= safeDSN]:
			// the record should already be read from the backend

			if appliedLSNCount == 0 {
				//[dsn not found && dsn <= safeDSN && appliedLSNCount == 0]
				// there is no record applied or scheduled for apply
				// maybe there are some old non-contiguous records
				// Example:
				// PSN: 10,     11,     12,     13,     14,     15      16
				// DSN: [26,27],[24,25],[30,31],[28,29],[32,33],[36,37],[34,35]
				// Truncate: want to truncate DSN 32 and it will truncate PSN 13, remmaining: PSN 14, 15, 16
				// PSN: 14,     15,     16
				// DSN: [32,33],[36,37],[34,35]

				logutil.Info(
					"Wal-Replay-Skip-Entry",
					zap.Uint64("dsn", dsn),
					zap.Uint64("safe-dsn", r.replayedState.safeDSN),
				)
				r.waterMarks.minDSN = dsn + 1
				r.waterMarks.dsnScheduled = dsn
				return
			} else {
				// [dsn not found && dsn <= safeDSN && appliedLSNCount > 0]
				err = moerr.NewInternalErrorNoCtxf(
					"dsn %d not found", dsn,
				)
				logutil.Error(
					"Wal-Schedule-Apply-Error",
					zap.Error(err),
					zap.Uint64("dsn", dsn),
					zap.Uint64("safe-dsn", r.replayedState.safeDSN),
					zap.Any("dsn-psn", r.pendingDSNToPSNMap()),
				)
				return
			}
		} else {
			// [dsn not found && dsn > safeDSN && allReaded]
			// it can only get in here when allReaded. it means even all records have been read,
			// there are some big DSNs not found in pendingRecords.
			// Truncated: PSN 11
			// PSN: 10,     11,     12,     13,     14,	    15
			// DSN: [37,37],[35,35],[40,40],[36,36],[39,39],[38,38]
			// For DSN 36, it will get in here after all records have been read

			logutil.Debug(
				"Wal-Replay-Info",
				zap.Uint64("dsn", dsn),
				zap.Uint64("safe-dsn", r.replayedState.safeDSN),
				zap.Any("dsn-psn", r.pendingDSNToPSNMap()),
				zap.Uint64("dsn-scheduled", r.waterMarks.dsnScheduled),
			)

			if readState == ReadState_InLoop {
				panic(fmt.Sprintf("logic error, safe dsn %d, dsn %d", r.replayedState.safeDSN, dsn))
			} else if readState == ReadState_InLoopDone {
				err = ErrAllRecordsRead
				return
			}

			if appliedLSNCount == 0 {
				logutil.Info(
					"Wal-Replay-Skip-Entry",
					zap.Uint64("dsn", dsn),
					zap.Uint64("safe-dsn", r.replayedState.safeDSN),
				)
				r.waterMarks.minDSN = dsn + 1
				r.waterMarks.dsnScheduled = dsn
				if r.replayedState.pendingRecords.Len() == 0 {
					err = ErrAllRecordsRead
					return
				}
				return
			}

			// [dsn not found && dsn > safeDSN]
			if r.replayedState.pendingRecords.Len() != 0 && (r.needWriteSkip == nil || r.needWriteSkip()) {
				skipMap := r.pendingDSNToPSNMap()
				if r.onWriteSkip != nil {
					r.onWriteSkip(skipMap)
				}
				if err = r.appendSkipCmd(
					ctx, skipMap,
				); err != nil {
					return
				}
			}
			err = ErrAllRecordsRead
			return
		}
	}

	if lastScheduled == nil {
		logutil.Info(
			"Wal-Replay-First-Entry",
			zap.Uint64("dsn", dsn),
			zap.Uint64("psn", psn),
			zap.Any("read-state", readState),
		)
	}

	var record LogEntry
	if record, err = r.replayedState.readCache.getRecord(psn); err != nil {
		return
	}

	scheduleApply := func(e *entry.Entry) error {
		if err := sendReplayEntry(ctx, applyC, e); err != nil {
			return err
		}
		scheduled = e
		return nil
	}

	if err = record.forEachEntry(ctx, r.newEntry, scheduleApply); err != nil {
		return
	}

	dsnRange := record.DSNRange()
	r.updateDSN(dsnRange.End)
	r.updateDSN(dsnRange.Start)
	r.waterMarks.dsnScheduled = dsnRange.End
	r.stats.schedulePSNCount++

	r.replayedState.readCache.removeRecord(psn)
	// pendingRecords is produced by readNextBatch and consumed when scheduled.
	r.replayedState.pendingRecords.Delete(pendingRecord)

	if r.onScheduled != nil {
		r.onScheduled(psn, record)
	}

	return
}

func sendReplayEntry(ctx context.Context, applyC chan<- *entry.Entry, e *entry.Entry) (err error) {
	sent := false
	defer finishUntransferredEntry(e, &sent, &err)
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	select {
	case applyC <- e:
		sent = true
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// updateDSN updates the minDSN and maxDSN
func (r *replayer) updateDSN(dsn uint64) {
	if dsn == 0 {
		return
	}
	if dsn < r.waterMarks.minDSN {
		r.waterMarks.minDSN = dsn
	}
	if dsn > r.waterMarks.maxDSN {
		r.waterMarks.maxDSN = dsn
	}
}

func (r *replayer) pollTruncateLoop(
	ctx context.Context,
	wg *sync.WaitGroup,
) {
	var (
		err error
	)
	defer func() {
		if err != nil {
			logutil.Error(
				"Wal-Replay-Truncate-Loop",
				zap.Error(err),
			)
		}
		wg.Done()
	}()
	ticker := time.NewTicker(r.pollTruncateInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			err = context.Cause(ctx)
			return
		case <-ticker.C:
			var psn, checkpointedDSN uint64
			if psn, checkpointedDSN, err = r.driver.getWALTruncateFromBackend(ctx); err != nil {
				return
			}
			r.waterMarks.truncatedPSN = psn
			for {
				old := r.replayedState.checkpointedDSN.Load()
				if checkpointedDSN <= old ||
					r.replayedState.checkpointedDSN.CompareAndSwap(old, checkpointedDSN) {
					break
				}
			}
			if r.onTruncate != nil {
				r.onTruncate(psn)
			}
		}
	}
}

func (r *replayer) streamApplying(
	ctx context.Context,
	sourceC <-chan *entry.Entry,
	cancelReplay context.CancelCauseFunc,
) (panicked bool, panicValue any) {
	var active *entry.Entry
	settled := true
	normalExit := false
	defer func() {
		if normalExit {
			return
		}
		// Release a blocked send before draining. The producer still owns
		// the pending entry until its send succeeds and is the sole closer.
		cancelReplay(errReplayPanicked)
		if !settled {
			finishReplayEntry(active, errReplayPanicked)
		}
		for e := range sourceC {
			r.stats.scheduleLSNCount++
			finishReplayEntry(e, errReplayPanicked)
		}
	}()

	panicValue, _ = lo.TryWithErrorValue(func() error {
		// The producer can still be sending or waiting on an admitted entry.
		// Complete the entire queue even when replay has been canceled.
		for e := range sourceC {
			r.stats.scheduleLSNCount++
			if ctx.Err() != nil {
				finishReplayEntry(e, context.Cause(ctx))
				continue
			}

			active = e
			settled = false
			t0 := time.Now()

			state := r.handle(e)
			if state == driver.RE_Nomal {
				_, lsn := e.Entry.GetLsn()
				dsn := e.DSN
				if r.replayedState.lastAppliedDSN < dsn {
					r.replayedState.lastAppliedDSN = dsn
					r.replayedState.lastAppliedLSN = lsn
				}

				if r.stats.appliedLSNCount.Load() == 0 {
					r.replayedState.firstAppliedDSN = dsn
					r.replayedState.firstAppliedLSN = lsn
				}
				r.stats.appliedLSNCount.Add(1)
				if r.onApplied != nil {
					r.onApplied(e)
				}
			}
			settled = true
			finishReplayEntry(e, nil)

			r.stats.applyDuration += time.Since(t0)
		}
		normalExit = true
		return nil
	})
	// TryWithErrorValue reports success for panic(nil) with GODEBUG=panicnil=1.
	return !normalExit, panicValue
}

// this function reads the next batch of records from the backend
func (r *replayer) readNextBatch(
	ctx context.Context,
) (done bool, err error) {
	t0 := time.Now()
	nextPSN, records, err := r.driver.readFromBackend(
		ctx, r.waterMarks.psnToRead, r.readBatchSize,
	)
	if err != nil {
		return
	}

	logutil.Debug(
		"Wal-Debug-Read",
		zap.Uint64("psn-to-read", r.waterMarks.psnToRead),
		zap.Uint64("next-to-read", nextPSN),
		zap.Int("readed-cnt", len(records)),
	)

	r.stats.readDuration += time.Since(t0)
	for _, record := range records {
		if r.onLogRecord != nil {
			r.onLogRecord(record)
		}
		// skip non-user records
		if record.GetType() != pb.UserRecord {
			continue
		}
		// LogService can omit Raft commands from Read, leaving holes in the
		// returned physical LSNs. Keep the PSN attached to the record.
		psn := record.Lsn
		entry := r.logRecordToLogEntry(record)
		if updated := r.replayedState.readCache.addRecord(
			psn, entry,
		); updated {
			if r.onUserLogEntry != nil {
				r.onUserLogEntry(psn, entry)
			}

			logutil.Debug(
				"Wal-Trace-Read",
				zap.Uint64("psn", psn),
				zap.Uint64("safe-dsn", entry.GetSafeDSN()),
				zap.Uint64("start-dsn", entry.GetStartDSN()),
				zap.Int("entry-count", int(entry.GetEntryCount())),
			)

			// 1. update the safe DSN
			if r.replayedState.safeDSN < entry.GetSafeDSN() {
				r.replayedState.safeDSN = entry.GetSafeDSN()
			}

			// 2. update the stats
			r.stats.readPSNCount++
			r.stats.readDSNCount += int(entry.GetEntryCount())

			// 3. remove the skipped records if the entry is a skip entry
			if entry.GetCmdType() == uint16(Cmd_SkipDSN) {
				skipVersion := entry.GetSkipCmdVersion()
				if skipVersion != SkipCmdVersionLegacy && skipVersion != SkipCmdVersionDSNPSN {
					err = moerr.NewInternalErrorNoCtxf(
						"unsupported wal skip command version %d", skipVersion,
					)
					return false, err
				}
				cmd := SkipCmd(entry.GetEntry(0))
				skipDSNs := cmd.GetDSNSlice()
				skipPSNs := cmd.GetPSNSlice()
				var legacyPSNs map[uint64]struct{}
				if skipVersion == SkipCmdVersionLegacy {
					legacyPSNs = make(map[uint64]struct{}, len(skipPSNs))
					for _, skipPSN := range skipPSNs {
						legacyPSNs[skipPSN] = struct{}{}
					}
				}
				logutil.Info(
					"Wal-Read-Skip-Entry",
					zap.Any("skip-dsns", skipDSNs),
					zap.Any("skip-psns", skipPSNs),
					zap.Uint64("psn", psn),
					zap.Uint64("safe-dsn", entry.GetSafeDSN()),
					zap.Uint16("skip-version", uint16(skipVersion)),
					// zap.Any("dsn-psn", r.pendingDSNToPSNMap()),
				)

				for i, dsn := range skipDSNs {
					targetPSN := skipPSNs[i]
					skippedRecord, ok := r.replayedState.pendingRecords.Get(
						pendingDSNRange{start: dsn},
					)
					// Historical V2 sorting could permute the PSNs among the sorted DSNs,
					// but it preserved the PSN set. Membership therefore accepts every
					// original legacy target without letting a delayed duplicate delete a
					// later record that reused the same DSN. New commands preserve pairs
					// and can require an exact target. In either format, an absent or
					// mismatched target is a stale, idempotent no-op.
					matchesTarget := ok
					if matchesTarget {
						if skipVersion == SkipCmdVersionLegacy {
							_, matchesTarget = legacyPSNs[skippedRecord.psn]
						} else {
							matchesTarget = skippedRecord.psn == targetPSN
						}
					}
					if !matchesTarget {
						logutil.Info(
							"Wal-Replay-Stale-Skip-Entry",
							zap.Uint64("dsn", dsn),
							zap.Uint64("target-psn", targetPSN),
							zap.Uint64("pending-psn", skippedRecord.psn),
							zap.Bool("pending-found", ok),
						)
						continue
					}
					// Remove both owners for the accepted target so the skipped copy
					// cannot be scheduled or retained in the read cache.
					r.replayedState.readCache.removeRecord(skippedRecord.psn)
					r.replayedState.pendingRecords.Delete(skippedRecord)
				}
				r.replayedState.readCache.removeRecord(psn)

				continue
			}

			// 4. update the pending record index
			dsn := entry.GetStartDSN()
			safe := entry.GetSafeDSN()
			dsnRange := entry.DSNRange()

			// PSN is the physical order and DSN is the logical order. A record may
			// appear again at a larger PSN, for example when an append times out
			// after being committed and the caller retries it. Once a complete DSN
			// range has been scheduled, a later physical copy has no new logical
			// work and can be ignored. A partial overlap is not a retry of the same
			// record and violates the atomic DSN-range invariant.
			if r.stats.schedulePSNCount != 0 && dsnRange.Start <= r.waterMarks.dsnScheduled {
				if dsnRange.End > r.waterMarks.dsnScheduled {
					r.replayedState.readCache.removeRecord(psn)
					err = moerr.NewInternalErrorNoCtxf(
						"wal record dsn range [%d, %d] at psn %d partially overlaps scheduled dsn %d",
						dsnRange.Start, dsnRange.End, psn, r.waterMarks.dsnScheduled,
					)
					logutil.Error(
						"Wal-Replay-DSN-Overlap",
						zap.Error(err),
						zap.Uint64("safe-dsn", safe),
					)
					return false, err
				}

				r.replayedState.readCache.removeRecord(psn)
				logutil.Info(
					"Wal-Replay-Duplicate-Entry",
					zap.Uint64("start-dsn", dsnRange.Start),
					zap.Uint64("end-dsn", dsnRange.End),
					zap.Uint64("psn", psn),
					zap.Uint64("safe-dsn", safe),
					zap.Uint64("dsn-scheduled", r.waterMarks.dsnScheduled),
				)
				continue
			}

			current := pendingDSNRange{
				start: dsnRange.Start,
				end:   dsnRange.End,
				psn:   psn,
			}
			if overlap, ok := r.findPendingOverlap(current); ok {
				// Duplicate append is a possible source of out-of-order physical
				// records. Only an identical logical range is an idempotent retry;
				// every other overlap would make one pending record unreachable.
				if overlap.start != current.start || overlap.end != current.end {
					r.replayedState.readCache.removeRecord(psn)
					err = moerr.NewInternalErrorNoCtxf(
						"wal record dsn range [%d, %d] at psn %d overlaps pending dsn range [%d, %d] at psn %d",
						current.start, current.end, current.psn,
						overlap.start, overlap.end, overlap.psn,
					)
					logutil.Error(
						"Wal-Replay-DSN-Overlap",
						zap.Error(err),
						zap.Uint64("safe-dsn", safe),
					)
					return false, err
				}

				// Keep the first physical copy so scheduling stays stable and the
				// duplicate does not remain orphaned in readCache.
				r.replayedState.readCache.removeRecord(psn)
				logutil.Info(
					"Wal-Replay-Duplicate-Entry",
					zap.Uint64("start-dsn", dsnRange.Start),
					zap.Uint64("end-dsn", dsnRange.End),
					zap.Uint64("first-psn", overlap.psn),
					zap.Uint64("duplicate-psn", psn),
				)
				continue
			}

			r.replayedState.pendingRecords.ReplaceOrInsert(current)

			// 5. init the scheduled DSN watermark
			// it only happens there is no record scheduled for apply
			if dsn-1 < r.waterMarks.dsnScheduled {
				// logutil.Infof("DEBUG-3: dsn %d, psn %d, scheduled %d, safe %d", dsn, psn, r.waterMarks.dsnScheduled, safe)
				if safe == 0 {
					r.waterMarks.dsnScheduled = 0
				} else {
					r.waterMarks.dsnScheduled = safe - 1
				}
			}
		}
	}

	if nextPSN <= r.waterMarks.psnToRead {
		done = true
	} else {
		r.waterMarks.psnToRead = nextPSN
	}
	return
}

// PXU TODO: make sure there is no concurrent write
func (r *replayer) AppendSkipCmd(
	ctx context.Context,
	skipMap map[uint64]uint64,
) (err error) {
	var (
		now = time.Now()
	)
	defer func() {
		logger := logutil.Info
		if err != nil {
			logger = logutil.Error
		}
		logger(
			"Wal-Replay-Append-Skip-Entries",
			zap.Any("gsn-psn-map", skipMap),
			zap.Duration("duration", time.Since(now)),
			zap.Error(err),
		)
	}()

	// the skip map should not be larger than the max client count
	// FIXME: the ClientMaxCount is configurable and it may be different
	// from the last time it writes logs
	if len(skipMap) > r.driver.GetMaxClient() {
		err = moerr.NewInternalErrorNoCtxf(
			"too many skip entries, count %d", len(skipMap),
		)
		return
	}

	var client *wrappedClient
	if client, err = r.driver.getClientForWrite(); err != nil {
		return
	}
	defer client.Putback()

	entry := SkipMapToLogEntry(skipMap)

	_, err = client.Append(
		ctx, entry, moerr.CauseAppendSkipCmd,
	)
	return
}
