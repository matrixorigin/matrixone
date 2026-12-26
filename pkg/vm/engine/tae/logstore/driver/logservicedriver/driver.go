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
	"sync/atomic"
	"time"

	"github.com/panjf2000/ants/v2"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/sm"
)

const (
	MaxReadBatchSize = mpool.MB * 64
)

type replayState struct {
	mode    driver.ReplayMode
	done    bool
	err     error
	waitCh  chan struct{}
	lastPSN uint64
}

func newReplayState(
	done bool,
	err error,
	mode driver.ReplayMode,
	waitCh chan struct{},
) *replayState {
	if waitCh == nil {
		waitCh = make(chan struct{}, 1)
	}
	return &replayState{
		mode:   mode,
		err:    err,
		done:   done,
		waitCh: waitCh,
	}
}

func (s *replayState) WaitC() <-chan struct{} {
	return s.waitCh
}

func (s *replayState) Err() error {
	return s.err
}

type LogServiceDriver struct {
	*sequenceNumberState

	replayState atomic.Pointer[replayState]

	config Config

	clientPool *clientPool
	committer  *groupCommitter

	commitLoop      sm.Queue
	commitWaitQueue chan any
	waitCommitLoop  *sm.Loop
	postCommitQueue chan any
	truncateQueue   sm.Queue

	ctx    context.Context
	cancel context.CancelFunc

	workers *ants.Pool
}

func NewLogServiceDriver(cfg *Config) *LogServiceDriver {
	start := time.Now()
	// the tasks submitted to LogServiceDriver.workers append entries to logservice,
	// and we hope the task will crash all the tn service if append failed.
	// so, set panic to pool.options.PanicHandler here, or it will only crash
	// the goroutine the append task belongs to.
	pool, _ := ants.NewPool(cfg.ClientMaxCount, ants.WithPanicHandler(func(v interface{}) {
		panic(v)
	}))

	d := &LogServiceDriver{
		clientPool:          newClientPool(cfg),
		committer:           getCommitter(),
		sequenceNumberState: newSequenceNumberState(),
		commitWaitQueue:     make(chan any, 10000),
		postCommitQueue:     make(chan any, 10000),
		workers:             pool,
	}

	d.config = *cfg
	d.ctx, d.cancel = context.WithCancel(context.Background())
	d.commitLoop = sm.NewSafeQueue(10000, 10000, d.onCommitIntents)
	d.commitLoop.Start()
	d.waitCommitLoop = sm.NewLoop(d.commitWaitQueue, nil, d.onWaitCommitted, 10000)
	d.waitCommitLoop.Start()
	d.truncateQueue = sm.NewSafeQueue(10000, 10000, d.onTruncateRequests)
	d.truncateQueue.Start()
	logutil.Info(
		"Wal-Driver-Start",
		zap.String("config", cfg.String()),
		zap.Duration("duration", time.Since(start)),
	)
	return d
}

func (d *LogServiceDriver) GetMaxClient() int {
	return d.config.ClientMaxCount
}

func (d *LogServiceDriver) Close() error {
	d.clientPool.Close()
	d.cancel()
	d.commitLoop.Stop()
	d.waitCommitLoop.Stop()
	d.truncateQueue.Stop()
	close(d.commitWaitQueue)
	close(d.postCommitQueue)
	d.workers.Release()
	return nil
}

func (d *LogServiceDriver) Replay(
	ctx context.Context,
	h driver.ApplyHandle,
	modeGetter func() driver.ReplayMode,
	replayOpt *driver.ReplayOption,
) (err error) {
	mode := modeGetter()

	oldState := d.replayState.Load()
	if oldState != nil && oldState.done {
		return moerr.NewInternalErrorNoCtx("replay already done")
	}

	replayState := newReplayState(false, nil, mode, nil)
	if !d.replayState.CompareAndSwap(oldState, replayState) {
		return moerr.NewInternalErrorNoCtx("concurrent replay")
	}

	onWaitMore := func() bool {
		mode = modeGetter()
		return mode == driver.ReplayMode_ReplayForever
	}

	var opts []ReplayOption
	opts = append(opts, WithReplayerOnTruncate(
		d.commitTruncateInfo,
	))
	opts = append(opts, WithReplayerNeedWriteSkip(
		func() bool {
			mode := modeGetter()
			return mode == driver.ReplayMode_ReplayForWrite
		},
	))
	opts = append(opts, WithReplayerWaitMore(onWaitMore))
	// driver is mangaging the psn to dsn mapping
	// here the replayer is responsible to provide the all the existing psn to dsn
	// info to the driver
	// a driver is a statemachine.
	// INITed -> REPLAYING -> REPLAYED
	// a driver can be readonly or readwrite
	// for readonly driver, it is always in the REPLAYING state
	// for readwrite driver, it can only serve the write request
	// after the REPLAYED state
	opts = append(opts, WithReplayerOnScheduled(
		func(psn uint64, e LogEntry) {
			d.recordSequenceNumbers(psn, e.DSNRange())
		},
	))
	opts = append(opts, WithReplayerOnReplayDone(
		func(replayErr error, dsnStats DSNStats) {
			if replayErr != nil {
				return
			}
			d.initState(&dsnStats)
		},
	))
	if replayOpt != nil {
		opts = append(opts, WithReplayerPollTruncateInterval(replayOpt.PollTruncateInterval))
	}

	replayer := newReplayer(
		h,
		d,
		MaxReadBatchSize,
		opts...,
	)

	err = replayer.Replay(ctx)
	doneState := newReplayState(true, err, mode, replayState.waitCh)
	doneState.lastPSN = replayer.waterMarks.lastReadPSN
	d.replayState.Store(doneState)
	close(doneState.waitCh)
	return
}

// CheckWriteTail runs only when promotion cannot rely on a fresh drain.
// LogService reads are inclusive and may contain lease and Raft records.
// A completed driver cannot safely replay a second time into a live catalog.
func (d *LogServiceDriver) CheckWriteTail(ctx context.Context) error {
	if !d.canWrite() {
		return ErrNeedReplayForWrite
	}
	covered := d.replayState.Load().lastPSN
	d.sequence.mu.RLock()
	if !d.sequence.psns.IsEmpty() {
		covered = max(covered, d.sequence.psns.Maximum())
	}
	d.sequence.mu.RUnlock()

	client, err := d.clientPool.Get()
	if err != nil {
		return err
	}
	defer client.Putback()
	ctx, cancel := context.WithTimeoutCause(ctx, DefaultOneTryTimeout, moerr.CauseReadFromLogService)
	defer cancel()
	truncated, err := client.wrapped.GetTruncatedLsn(ctx)
	if err != nil {
		return errutil.Wrap(moerr.AttachCause(ctx, err), "check WAL truncation before promotion")
	}
	if truncated > covered {
		return moerr.NewInternalErrorNoCtxf("WAL truncated through %d beyond local position %d, reopen the replica before promotion", truncated, covered)
	}
	for first := max(covered, truncated+1); ; {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		records, next, err := client.wrapped.Read(ctx, first, DefaultRecordSize)
		if err != nil {
			return errutil.Wrap(moerr.AttachCause(ctx, err), "check WAL tail before promotion")
		}
		// An untruncated anchor must still be present in an inclusive read.
		if first == covered && (len(records) == 0 || records[0].Lsn != covered) {
			return moerr.NewInternalErrorNoCtxf("WAL position %d is missing, reopen the replica before promotion", covered)
		}
		for _, record := range records {
			if record.Lsn > covered && record.Type == pb.UserRecord {
				return moerr.NewInternalErrorNoCtxf("WAL advanced to %d beyond local position %d, reopen the replica before promotion", record.Lsn, covered)
			}
		}
		if next < first {
			return moerr.NewInternalErrorNoCtxf("WAL cursor moved backwards from %d to %d before promotion", first, next)
		}
		if next == first {
			return context.Cause(ctx)
		}
		first = next
	}
}

func (d *LogServiceDriver) readFromBackend(
	ctx context.Context, firstPSN uint64, maxSize int,
) (
	nextPSN uint64,
	records []logservice.LogRecord,
	err error,
) {
	var (
		t0         = time.Now()
		retryTimes = 0
	)

	defer func() {
		if err == nil || retryTimes == 0 {
			return
		}
		logger := logutil.Info
		if err != nil {
			logger = logutil.Error
		}
		logger(
			"Wal-Read-Backend",
			zap.Uint64("from-psn", firstPSN),
			zap.Int("max-size", maxSize),
			zap.Int("num-records", len(records)),
			zap.Uint64("next-psn", nextPSN),
			zap.Duration("duration", time.Since(t0)),
			zap.Error(err),
		)
	}()

	var client *wrappedClient
	if client, err = d.clientPool.Get(); err != nil {
		return
	}
	defer client.Putback()

	for {
		ctx, cancel := context.WithTimeoutCause(
			ctx,
			DefaultOneTryTimeout,
			moerr.CauseReadFromLogService,
		)

		if records, nextPSN, err = client.wrapped.Read(
			ctx, firstPSN, uint64(maxSize),
		); err == nil {
			cancel()
			break
		}
		cancel()
		retryTimes++
		if time.Since(t0) > d.config.MaxTimeout {
			break
		}
		time.Sleep(d.config.RetryInterval(retryTimes))
	}

	return
}

func (d *LogServiceDriver) ReplayWaitC() <-chan struct{} {
	state := d.replayState.Load()
	if state == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return state.WaitC()
}

func (d *LogServiceDriver) GetReplayState() *replayState {
	return d.replayState.Load()
}

func (d *LogServiceDriver) GetCfg() *Config {
	return &d.config
}

func (d *LogServiceDriver) canWrite() bool {
	replayState := d.replayState.Load()
	return replayState != nil && replayState.done && replayState.err == nil && replayState.mode == driver.ReplayMode_ReplayForWrite
}
