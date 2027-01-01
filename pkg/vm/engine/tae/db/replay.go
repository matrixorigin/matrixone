// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package db

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"

	"sync"

	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/wal"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnimpl"
)

var ErrCancelReplayAnyway = moerr.NewInternalErrorNoCtx("terminate")

var (
	skippedTbl = map[uint64]bool{
		pkgcatalog.MO_DATABASE_ID: true,
		pkgcatalog.MO_TABLES_ID:   true,
		pkgcatalog.MO_COLUMNS_ID:  true,
	}
)

// watchReplayHistoryFloor returns the inclusive prefix the dirty logtail
// cannot prove. An ICKP can consume WAL through its end, so that end normally
// needs a durable table-ID index. A GCKP built from that ICKP advances its
// timestamp by one tick and retains the ICKP's LSN. When both entries prove
// that handoff, WAL replay includes the equality tick of the GCKP (it skips
// only older timestamps and LSNs through the matched ICKP's LSN).
func watchReplayHistoryFloor(
	end types.TS,
	lsn uint64,
	latest, predecessor *checkpoint.CheckpointEntry,
) types.TS {
	if end.IsEmpty() || lsn == 0 ||
		!isIndexedReplayCheckpoint(latest) || !latest.IsGlobal() || latest.GetEnd() != end || latest.LSN() != lsn ||
		!isIndexedReplayCheckpoint(predecessor) || !predecessor.IsIncremental() || predecessor.LSN() != lsn {
		return end
	}
	previous := end.Prev()
	if predecessor.GetEnd() != previous {
		return end
	}
	return previous
}

func isIndexedReplayCheckpoint(entry *checkpoint.CheckpointEntry) bool {
	if entry == nil || !entry.IsFinished() || entry.GetVersion() != logtail.CheckpointCurrentVersion {
		return false
	}
	locations := entry.GetTableIDLocation()
	return locations.Len() > 0 && len(locations)%objectio.LocationLen == 0
}

type replayCtl struct {
	startTime   time.Time
	doneTime    time.Time
	doneCh      chan struct{}
	err         error
	causeCancel context.CancelCauseFunc
	mode        atomic.Int32
	onSuccess   func()
	replayer    *WalReplayer
}

func newReplayCtl(
	replayer *WalReplayer,
	mode driver.ReplayMode,
	onSuccess func(),
) *replayCtl {
	ctl := &replayCtl{
		doneCh:    make(chan struct{}),
		startTime: time.Now(),
		onSuccess: onSuccess,
		replayer:  replayer,
	}
	ctl.mode.Store(int32(mode))
	return ctl
}

func (ctl *replayCtl) MaxLSN() uint64 {
	return ctl.replayer.MaxLSN()
}

func (ctl *replayCtl) Wait() (err error) {
	<-ctl.doneCh
	return ctl.err
}

func (ctl *replayCtl) Done(err error) {
	ctl.err = err
	ctl.doneTime = time.Now()
	// PXU TODO: why onSuccess is called even if there is an error. since
	// any error before will be panic.(Fix it later)
	if ctl.onSuccess != nil {
		ctl.onSuccess()
	}
	close(ctl.doneCh)
}

func (ctl *replayCtl) Stop() (err error) {
	if ctl.causeCancel != nil {
		ctl.causeCancel(ErrCancelReplayAnyway)
		ctl.Wait()
		ctl.causeCancel = nil
	}

	err = ctl.err
	// ErrCancelReplayAnyway or nil means no error
	return
}

func (ctl *replayCtl) StopForWrite(ctx context.Context) (err error) {
	ctl.mode.Store(int32(driver.ReplayMode_ReplayForWrite))
	select {
	case <-ctl.doneCh:
	case <-ctx.Done():
		if ctl.causeCancel != nil {
			ctl.causeCancel(ctx.Err())
		}
		return ctx.Err()
	}
	// here cancel has no effect, just close the channel
	if ctl.causeCancel != nil {
		ctl.causeCancel(nil)
		ctl.causeCancel = nil
	}

	// nil means no error
	err = ctl.err
	return
}

func (ctl *replayCtl) GetMode() driver.ReplayMode {
	return driver.ReplayMode(ctl.mode.Load())
}

// must be called after Wait
func (ctl *replayCtl) Err() error {
	return ctl.err
}

// must be called after Wait
func (ctl *replayCtl) Duration() time.Duration {
	return ctl.doneTime.Sub(ctl.startTime)
}

// The log is read this far ahead of the transaction that is applied. The further,
// the more tables are loaded at the same time.
const (
	replayWindowTxns  = 1 << 14
	replayWindowBytes = 64 << 20
)

// replayTask is a transaction in the log that is not applied yet.
type replayTask struct {
	cmd  *txnbase.TxnCmd
	size int64 // counts for replayWindowBytes
}

type WalReplayer struct {
	window        *semaphore.Weighted
	db            *DB
	maxTs         types.TS
	once          sync.Once
	fromTS        types.TS
	applyDuration time.Duration
	readCount     int
	applyCount    int
	maxLSN        atomic.Uint64

	lsn uint64

	replayAObjectCreates map[replayAObjectCreateKey]types.TS
}

type replayAObjectCreateKey struct {
	dbID        uint64
	tableID     uint64
	objectID    objectio.ObjectId
	isTombstone bool
}

func newWalReplayer(
	db *DB,
	fromTS types.TS,
	lsn uint64,
) *WalReplayer {
	replayer := &WalReplayer{
		window:               semaphore.NewWeighted(replayWindowBytes),
		db:                   db,
		fromTS:               fromTS,
		lsn:                  lsn,
		replayAObjectCreates: make(map[replayAObjectCreateKey]types.TS),
	}
	replayer.OnTimeStamp(fromTS)
	return replayer
}

func (replayer *WalReplayer) PreReplayWal() {
	processor := new(catalog.LoopProcessor)
	processor.ObjectFn = func(entry *catalog.ObjectEntry) (err error) {
		if entry.GetTable().IsVirtual() {
			return moerr.GetOkStopCurrRecur()
		}
		dropCommit, obj := entry.TreeMaxDropCommitEntry()
		if dropCommit != nil && dropCommit.DeleteBeforeLocked(replayer.fromTS) {
			return moerr.GetOkStopCurrRecur()
		}
		if obj != nil && obj.DeleteBefore(replayer.fromTS) {
			return moerr.GetOkStopCurrRecur()
		}
		entry.InitData(replayer.db.Catalog.DataFactory)
		return
	}
	if err := replayer.db.Catalog.RecurLoop(processor); err != nil {
		if !moerr.IsMoErrCode(err, moerr.OkStopCurrRecur) {
			panic(err)
		}
	}
}

func (replayer *WalReplayer) postReplayWal() error {
	for key, createTS := range replayer.replayAObjectCreates {
		dbEntry, err := replayer.db.Catalog.GetDatabaseByID(key.dbID)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
				continue
			}
			return err
		}
		tableEntry, err := dbEntry.GetTableEntryByID(key.tableID)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
				continue
			}
			return err
		}
		if err = tableEntry.UpdateObjectCreateTS(&key.objectID, key.isTombstone, createTS); err != nil {
			if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
				continue
			}
			return err
		}
	}
	processor := new(catalog.LoopProcessor)
	processor.ObjectFn = func(entry *catalog.ObjectEntry) (err error) {
		if skippedTbl[entry.GetTable().ID] {
			return nil
		}
		if entry.IsAppendable() && entry.HasDropCommitted() {
			err = entry.GetObjectData().TryUpgrade()
		}
		return
	}
	return replayer.db.Catalog.RecurLoop(processor)
}

func (replayer *WalReplayer) RecordReplayAObjectCreate(id *model.ID, isTombstone bool, ts types.TS) {
	key := replayAObjectCreateKey{
		dbID:        id.DbID,
		tableID:     id.TableID,
		objectID:    *id.ObjectID(),
		isTombstone: isTombstone,
	}
	old, ok := replayer.replayAObjectCreates[key]
	if !ok || ts.LT(&old) {
		replayer.replayAObjectCreates[key] = ts
	}
}

func (replayer *WalReplayer) Schedule(
	ctx context.Context,
	mode driver.ReplayMode,
	onDone func(),
) (
	ctl *replayCtl,
	err error,
) {
	ctl = newReplayCtl(
		replayer,
		mode,
		func() {
			replayer.db.Catalog.ReplayTableRows()
			if onDone != nil {
				onDone()
			}
		},
	)
	ctx, ctl.causeCancel = context.WithCancelCause(ctx)
	go replayer.runReplay(ctx, ctl, make(chan replayTask, replayWindowTxns))
	return
}

func (replayer *WalReplayer) runReplay(ctx context.Context, ctl *replayCtl, cmdQueue chan replayTask) {
	var wg sync.WaitGroup
	wg.Add(1)
	go replayer.applyReplayTxnLoop(cmdQueue, &wg)

	queueClosed := false
	closeQueueAndWait := func() {
		if queueClosed {
			return
		}
		cmdQueue <- replayTask{cmd: txnbase.NewEndCmd()}
		close(cmdQueue)
		queueClosed = true
		wg.Wait()
	}

	var err error
	normalExit := false
	defer func() {
		if !normalExit {
			if err == nil {
				err = moerr.NewInternalErrorNoCtx("WAL replay panicked")
			}
			// Ordinary returns still use the completion hook to release checkpoint pins.
			ctl.onSuccess = nil
		}
		closeQueueAndWait()
		logger := logutil.Info
		if err != nil {
			logger = logutil.Error
		}
		logger(
			"Wal-Replay-Trace-End",
			zap.Duration("apply-cost", replayer.applyDuration),
			zap.Int("read-count", replayer.readCount),
			zap.Int("apply-count", replayer.applyCount),
			zap.Uint64("max-lsn", replayer.maxLSN.Load()),
			zap.Error(err),
		)
		ctl.Done(err)
	}()

	err = replayer.db.Wal.Replay(ctx, replayer.MakeReplayHandle(cmdQueue), ctl.GetMode, nil)
	closeQueueAndWait()
	opened := replayer.db.Catalog.StopReplayTables()
	logutil.Info("Wal-Replay-Open-Tables", zap.Int("count", opened))
	if err == nil {
		err = replayer.postReplayWal()
	}
	normalExit = true
}

func (replayer *WalReplayer) MaxLSN() uint64 {
	return replayer.maxLSN.Load()
}

func (replayer *WalReplayer) MakeReplayHandle(
	sender chan<- replayTask,
) wal.ApplyHandle {
	return func(
		group uint32, lsn uint64, payload []byte, typ uint16, info any,
	) driver.ReplayEntryState {
		replayer.once.Do(replayer.PreReplayWal)
		if group != wal.GroupUserTxn && group != wal.GroupC {
			return driver.RE_Internal
		}
		if !replayer.checkLSN(lsn) {
			return driver.RE_Truncate
		}
		head := objectio.DecodeIOEntryHeader(payload)
		if head.Version < txnbase.IOET_WALTxnEntry_V4 {
			return driver.RE_Nomal
		}
		codec := objectio.GetIOEntryCodec(*head)
		entry, err := codec.Decode(payload[4:])
		if err != nil {
			panic(err)
		}
		txnCmd := entry.(*txnbase.TxnCmd)
		txnCmd.Lsn = lsn
		if txnCmd.PrepareTS.GE(&replayer.fromTS) {
			var changed *model.Tree
			if txnCmd.Memo != nil {
				changed = txnCmd.Memo.GetDirty()
			}
			replayer.db.Catalog.PrefetchReplayTables(txnCmd.Cmds, changed)
		}
		// A transaction that is larger than the window waits until it is alone.
		task := replayTask{cmd: txnCmd, size: min(int64(len(payload)), replayWindowBytes)}
		if err := replayer.window.Acquire(context.Background(), task.size); err != nil {
			panic(err)
		}
		sender <- task
		return driver.RE_Nomal
	}
}

func (replayer *WalReplayer) applyReplayTxnLoop(
	receiver <-chan replayTask,
	wg *sync.WaitGroup,
) {
	defer wg.Done()
	for {
		task := <-receiver
		txnCmd := task.cmd
		if txnCmd.IsEnd() {
			break
		}
		t0 := time.Now()
		replayer.OnReplayTxn(txnCmd, txnCmd.Lsn)
		if txnCmd.Lsn > replayer.maxLSN.Load() {
			replayer.maxLSN.Store(txnCmd.Lsn)
		}
		txnCmd.Close()
		replayer.window.Release(task.size)
		replayer.applyDuration += time.Since(t0)
	}
}
func (replayer *WalReplayer) GetMaxTS() types.TS {
	return replayer.maxTs
}

func (replayer *WalReplayer) OnTimeStamp(ts types.TS) {
	if ts.GT(&replayer.maxTs) {
		replayer.maxTs = ts
	}
}
func (replayer *WalReplayer) checkLSN(lsn uint64) (needReplay bool) {
	if lsn <= replayer.lsn {
		return false
	}
	if lsn == replayer.lsn+1 {
		replayer.lsn++
		return true
	}
	panic(fmt.Sprintf("invalid lsn %d, current lsn %d", lsn, replayer.lsn))
}
func (replayer *WalReplayer) OnReplayTxn(cmd txnif.TxnCmd, lsn uint64) {
	var err error
	replayer.readCount++
	txnCmd := cmd.(*txnbase.TxnCmd)
	if len(txnCmd.Participants) > 1 {
		panic(moerr.NewNotSupportedNoCtxf(
			"replay of a transaction spanning %d TN shards", len(txnCmd.Participants),
		))
	}
	// If WAL entry splits, they share same prepareTS
	if txnCmd.PrepareTS.LT(&replayer.maxTs) {
		return
	}
	replayer.applyCount++
	txn := txnimpl.MakeReplayTxn(
		replayer.db.Runtime.Options.Ctx,
		replayer.db.TxnMgr,
		txnCmd.TxnCtx,
		lsn,
		txnCmd,
		replayer,
		replayer.db.Catalog,
		replayer.fromTS,
	)
	if err = replayer.db.TxnMgr.OnReplayTxn(txn); err != nil {
		panic(err)
	}
	commitReplayTxn(replayer.db.Opts.Ctx, txn)
}

type replayCommitter interface {
	CommitReplay(context.Context) error
}

func commitReplayTxn(ctx context.Context, txn replayCommitter) {
	if err := txn.CommitReplay(ctx); err != nil {
		panic(err)
	}
}
