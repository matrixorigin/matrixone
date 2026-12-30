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

package db

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	gc2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/gc/v3"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/merge"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/wal"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"go.uber.org/zap"
)

var (
	ErrClosed = moerr.NewInternalErrorNoCtx("tae: closed")
)

const (
	maxForceGCKPFreshICKPRetries = 8
	forceGCKPRetryInitialDelay   = 10 * time.Millisecond
	forceGCKPRetryMaximumDelay   = 500 * time.Millisecond
)

func forceGCKPRetryDelay(retry int) time.Duration {
	delay := forceGCKPRetryInitialDelay
	for i := 1; i < retry && delay < forceGCKPRetryMaximumDelay; i++ {
		delay *= 2
	}
	if delay > forceGCKPRetryMaximumDelay {
		return forceGCKPRetryMaximumDelay
	}
	return delay
}

func waitForceGCKPRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	}
}

type DBTxnMode uint32

const (
	DBTxnMode_Write DBTxnMode = iota
	DBTxnMode_Replay
)

func (m DBTxnMode) String() string {
	switch m {
	case DBTxnMode_Write:
		return "TxnWriteMode"
	case DBTxnMode_Replay:
		return "TxnReplayMode"
	default:
		return fmt.Sprintf("UnknownTxnMode(%d)", m)
	}
}

func (m DBTxnMode) IsValid() bool {
	return m == DBTxnMode_Write || m == DBTxnMode_Replay
}

func (m DBTxnMode) IsWriteMode() bool {
	return m == DBTxnMode_Write
}

func (m DBTxnMode) IsReplayMode() bool {
	return m == DBTxnMode_Replay
}

type DBOption func(*DB)

func WithTxnMode(mode DBTxnMode) DBOption {
	return func(db *DB) {
		db.TxnMode.Store(uint32(mode))
	}
}

type DB struct {
	Dir        string
	TxnMode    atomic.Uint32
	Controller *Controller

	TxnServer rpc.TxnServer

	Opts *options.Options

	usageMemo *logtail.TNUsageMemo
	Catalog   *catalog.Catalog

	TxnMgr *txnbase.TxnManager

	LogtailMgr *logtail.Manager
	Wal        wal.Store

	CronJobs *tasks.CancelableJobs

	BGCheckpointRunner checkpoint.Runner
	BGFlusher          checkpoint.Flusher

	MergeScheduler *merge.MergeScheduler

	DiskCleaner *gc2.DiskCleaner

	Runtime *dbutils.Runtime

	ReplayCtl *replayCtl

	DBLocker io.Closer

	// subscribedTables is nil until there is a logtail server.
	subscribedTables atomic.Pointer[func() map[uint64]struct{}]

	Closed *atomic.Value
}

func (db *DB) GetTxnMode() DBTxnMode {
	return DBTxnMode(db.TxnMode.Load())
}

func (db *DB) IsReplayMode() bool {
	return db.GetTxnMode() == DBTxnMode_Replay
}

func (db *DB) IsWriteMode() bool {
	return db.GetTxnMode() == DBTxnMode_Write
}

func (db *DB) SwitchTxnMode(
	ctx context.Context,
	iarg int,
	sarg string,
) error {
	return db.Controller.SwitchTxnMode(ctx, iarg, sarg)
}

func (db *DB) GetUsageMemo() *logtail.TNUsageMemo {
	return db.usageMemo
}

func (db *DB) CollectCheckpointsInRange(
	ctx context.Context, start, end types.TS,
) (ckpLoc string, lastEnd types.TS, err error) {
	return db.BGCheckpointRunner.CollectCheckpointsInRange(ctx, start, end)
}

func (db *DB) FlushTable(
	ctx context.Context,
	tenantID uint32,
	dbId, tableId uint64,
	ts types.TS,
) (err error) {
	err = db.BGFlusher.FlushTable(ctx, dbId, tableId, ts)
	return
}

func (db *DB) ForceFlush(
	ctx context.Context, ts types.TS,
) (err error) {
	return db.BGFlusher.ForceFlush(
		ctx, ts,
	)
}

func (db *DB) ForceCheckpoint(
	ctx context.Context,
	ts types.TS,
) (err error) {
	var (
		t0        = time.Now()
		flushCost time.Duration
	)

	defer func() {
		logger := logutil.Info
		if err != nil {
			logger = logutil.Error
		}
		logger(
			"ICKP-Control-Force-End",
			zap.Error(err),
			zap.Duration("total-cost", time.Since(t0)),
			zap.String("ts", ts.ToString()),
			zap.Duration("flush-cost", flushCost),
		)
	}()

	err = db.BGFlusher.ForceFlush(ctx, ts)
	flushCost = time.Since(t0)
	if err != nil {
		return
	}

	err = db.BGCheckpointRunner.ForceICKP(ctx, &ts)
	return
}

func (db *DB) ForceGlobalCheckpoint(
	ctx context.Context,
	ts types.TS,
	historyRetention time.Duration,
) (err error) {
	var (
		t0                 = time.Now()
		requestedTS        = ts
		checkpointTS       = ts
		forceFlushDuration time.Duration
		freshICKPRetries   int
	)
	defer func() {
		logger := logutil.Info
		if err != nil {
			logger = logutil.Error
		}
		logger(
			"DB-Force-GCKP",
			zap.Duration("total-cost", time.Since(t0)),
			zap.Duration("force-flush-cost", forceFlushDuration),
			zap.Duration("history-retention", historyRetention),
			zap.String("requested-ts", requestedTS.ToString()),
			zap.String("checkpoint-ts", checkpointTS.ToString()),
			zap.Int("fresh-ickp-retries", freshICKPRetries),
			zap.Error(err),
		)
	}()

	for {
		flushStart := time.Now()
		err = db.BGFlusher.ForceFlush(ctx, checkpointTS)
		forceFlushDuration += time.Since(flushStart)
		if err != nil {
			return
		}

		err = db.BGCheckpointRunner.ForceGCKP(
			ctx, checkpointTS, historyRetention,
		)
		if !errors.Is(err, checkpoint.ErrGCKPNeedsFreshICKP) {
			return
		}
		if freshICKPRetries >= maxForceGCKPFreshICKPRetries {
			err = errors.Join(
				moerr.NewInternalErrorf(
					ctx,
					"force global checkpoint could not obtain a fresh incremental predecessor after %d retries",
					freshICKPRetries,
				),
				err,
			)
			return
		}

		freshICKPRetries++
		v2.TaskForceGCKPFreshICKPRetryCounter.Inc()
		if err = waitForceGCKPRetry(
			ctx,
			forceGCKPRetryDelay(freshICKPRetries),
		); err != nil {
			return
		}
		// Only the transaction manager owns the engine's HLC. Its Now value is a
		// real data boundary that the flusher can make durable; never synthesize
		// checkpoint progress with TS.Next here.
		checkpointTS = db.TxnMgr.Now()
	}
}

func (db *DB) ForceCheckpointForBackup(
	ctx context.Context,
	ts types.TS,
) (location string, err error) {
	t0 := time.Now()
	err = db.ForceCheckpoint(ctx, ts)
	t1 := time.Now()

	defer func() {
		logger := logutil.Info
		if err != nil {
			logger = logutil.Error
		}
		logger(
			"Force-Backup-CKP",
			zap.Duration("total-cost", time.Since(t0)),
			zap.Duration("force-ickp-cost", t1.Sub(t0)),
			zap.Duration("create-backup-cost", time.Since(t1)),
			zap.String("location", location),
			zap.Error(err),
		)
	}()

	if err != nil {
		return
	}

	// The file below is made from the open tables. All tables that changed after
	// this checkpoint must stay open, also if a later checkpoint has the changes.
	defer db.Catalog.KeepTables()()
	maxEntry := db.BGCheckpointRunner.MaxCheckpoint()
	if maxEntry == nil {
		err = moerr.NewInternalError(ctx, "force checkpoint completed without a finished checkpoint")
		return
	}
	maxEnd := maxEntry.GetEnd()
	// A global checkpoint ends at the first timestamp not summarized by it;
	// an incremental checkpoint includes its end. Keep the same successor
	// convention as runnerStore.GetCheckpointed, including when an automatic
	// GCKP replaces the forced ICKP before we select the backup boundary.
	start := maxEnd
	if !maxEntry.IsGlobal() {
		start = maxEnd.Next()
	}
	end := db.TxnMgr.Now()
	if err = db.BGFlusher.ForceFlush(ctx, end); err != nil {
		return
	}

	location, err = db.BGCheckpointRunner.CreateSpecialCheckpointFile(
		ctx, start, end,
	)

	return
}

func (db *DB) StartTxn(info []byte) (txnif.AsyncTxn, error) {
	return db.TxnMgr.StartTxn(info)
}

func (db *DB) CommitTxn(txn txnif.AsyncTxn) (err error) {
	return txn.Commit(context.Background())
}

func (db *DB) GetTxnByID(id []byte) (txn txnif.AsyncTxn, err error) {
	txn = db.TxnMgr.GetTxnByCtx(id)
	if txn == nil {
		err = moerr.NewTxnNotFoundNoCtx()
	}
	return
}

func (db *DB) GetOrCreateTxnWithMeta(
	info []byte,
	id []byte,
	ts types.TS,
) (txn txnif.AsyncTxn, err error) {
	return db.TxnMgr.GetOrCreateTxnWithMeta(info, id, ts)
}

func (db *DB) StartTxnWithStartTSAndSnapshotTS(
	info []byte,
	ts types.TS,
) (txn txnif.AsyncTxn, err error) {
	return db.TxnMgr.StartTxnWithStartTSAndSnapshotTS(info, ts, ts)
}

func (db *DB) RollbackTxn(txn txnif.AsyncTxn) error {
	return txn.Rollback(context.Background())
}

func (db *DB) ReplayWal(
	ctx context.Context,
	maxTs types.TS,
	lsn uint64,
	onDone func(), // onDone must be called after replay is done or failed
) (ctl *replayCtl, err error) {
	db.LogtailMgr.SetReplayHistoryFloor(watchReplayHistoryFloor(
		maxTs, lsn, db.BGCheckpointRunner.MaxCheckpoint(), db.BGCheckpointRunner.MaxIncrementalCheckpoint(),
	))
	db.LogtailMgr.UpdateMaxCommittedLSN(lsn)

	replayer := newWalReplayer(db, maxTs, lsn)
	var mode driver.ReplayMode
	if db.GetTxnMode() == DBTxnMode_Replay {
		mode = driver.ReplayMode_ReplayForever
	} else {
		mode = driver.ReplayMode_ReplayForWrite
	}
	if ctl, err = replayer.Schedule(ctx, mode, onDone); err != nil {
		if onDone != nil {
			onDone()
		}
	}
	return
}

func (db *DB) AddFaultPoint(
	ctx context.Context, name string, freq string,
	action string, iarg int64, sarg string, constant bool,
) error {
	return fault.AddFaultPoint(ctx, name, freq, action, iarg, sarg, constant)
}

func (db *DB) ResetTxnHeartbeat() {
	db.TxnMgr.ResetHeartbeat()
}

func (db *DB) StopTxnHeartbeat() {
	db.TxnMgr.StopHeartbeat()
}

func (db *DB) Close() error {
	if !db.Closed.CompareAndSwap(nil, ErrClosed) {
		panic(ErrClosed)
	}
	var err error
	db.Controller.Stop(func() error {
		if db.ReplayCtl != nil {
			// TODO: error handling
			db.ReplayCtl.Stop()
		}
		// First, because others can wait for a load, and a load uses the others.
		db.Catalog.StopLoading()
		db.MergeScheduler.Stop()
		db.CronJobs.Reset()
		db.BGFlusher.Stop()
		db.BGCheckpointRunner.Stop()
		db.Runtime.Scheduler.Stop()
		db.TxnMgr.Stop()
		db.LogtailMgr.Stop()
		db.Catalog.Close()
		db.DiskCleaner.Stop()
		err = errors.Join(err, db.Wal.Close())
		db.Runtime.TransferTable.Close()
		db.Runtime.TmpFS.Close(context.Background())
		db.Runtime.VectorPool.Small.Close()
		db.Runtime.VectorPool.Transient.Close()
		if db.DBLocker != nil {
			err = errors.Join(err, db.DBLocker.Close())
		}
		return err
	})
	return err
}
