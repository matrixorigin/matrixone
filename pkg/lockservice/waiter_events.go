// Copyright 2023 Matrix Origin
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

package lockservice

import (
	"context"
	"encoding/hex"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"go.uber.org/zap"
)

var (
	defaultLazyCheckDuration atomic.Value
	waitTooLong              = time.Minute
)

func init() {
	defaultLazyCheckDuration.Store(time.Second * 5)
}

type lockContext struct {
	ctx                context.Context
	txn                *activeTxn
	waitTxn            pb.WaitTxn
	rows               [][]byte
	opts               LockOptions
	offset             int
	lockedTS           timestamp.Timestamp
	result             pb.Result
	cb                 func(pb.Result, error)
	lockFunc           func(*lockContext, bool)
	w                  *waiter
	createAt           time.Time
	closed             bool
	rangeLastWaitKey   []byte
	lockWaitDeadline   time.Time
	lockWaitTimeoutErr error
	nextReady          *lockContext
}

func (l *localLockTable) newLockContext(
	ctx context.Context,
	txn *activeTxn,
	rows [][]byte,
	opts LockOptions,
	cb func(pb.Result, error),
	bind pb.LockTable) *lockContext {
	c := reuse.Alloc[lockContext](nil)
	c.ctx = ctx
	c.txn = txn
	c.rows = rows
	c.waitTxn = txn.toWaitTxn(l.bind.ServiceID, true)
	c.opts = opts
	c.cb = cb
	c.result = pb.Result{LockedOn: bind}
	c.createAt = time.Now()
	// Compute the deadline for both sync and async paths. Once an absolute
	// LockWaitDeadline crosses a service/RPC boundary it is authoritative; no
	// later hop may restart it from the rounded relative timeout.
	c.lockWaitDeadline, c.lockWaitTimeoutErr = getLockWaitDeadline(c.createAt, opts)
	return c
}

func (c lockContext) TypeName() string {
	return "lockservice.lockContext"
}

func (c *lockContext) done(err error) {
	c.cb(c.result, err)
	c.release()
}

func (c *lockContext) release() {
	reuse.Free(c, nil)
}

func (c *lockContext) doLock() {
	if c.lockFunc == nil {
		panic("missing lock")
	}
	c.lockFunc(c, true)
}

func (c *lockContext) getLockWaitTimeout() time.Duration {
	if c.lockWaitDeadline.IsZero() {
		return time.Duration(c.opts.LockWaitTimeout) * time.Second
	}
	return time.Until(c.lockWaitDeadline)
}

func (c *lockContext) getLockWaitTimeoutErr() error {
	if c.lockWaitTimeoutErr != nil {
		return c.lockWaitTimeoutErr
	}
	return ErrLockTimeout
}

func getLockWaitDeadline(createAt time.Time, opts LockOptions) (time.Time, error) {
	var (
		deadline time.Time
		err      error
	)
	if opts.LockWaitDeadline > 0 {
		deadline = time.Unix(0, opts.LockWaitDeadline)
		err = ErrLockTimeout
	} else if opts.LockWaitTimeout > 0 {
		deadline = createAt.Add(time.Duration(opts.LockWaitTimeout) * time.Second)
		err = ErrLockTimeout
	}
	if opts.remoteLockOwnerWaitTimeout > 0 {
		remoteDeadline := createAt.Add(opts.remoteLockOwnerWaitTimeout)
		if deadline.IsZero() || remoteDeadline.Before(deadline) {
			deadline = remoteDeadline
			err = ErrRemoteLockWaitTimeout
		}
	}
	return deadline, err
}

type event struct {
	c     *lockContext
	queue *waiterEvents
}

func (e event) notified() {
	if e.queue == nil {
		return
	}
	select {
	case e.queue.eventC <- e.c:
	default:
		// The notifier may hold a mutex needed by a worker.
		e.queue.pushReady(e.c)
	}
}

// waiterEvents is used to handle all notified waiters. And use a pool to retry the lock op,
// to avoid too many goroutine blocked.
type waiterEvents struct {
	logger   *log.MOLogger
	workers  int
	detector *detector
	eventC   chan *lockContext
	readyC   chan struct{}
	ready    struct {
		sync.Mutex
		head, tail *lockContext
	}
	checkOrphanC      chan checkOrphan
	txnHolder         activeTxnHolder
	remoteLockTimeout time.Duration
	unlock            func(ctx context.Context, txnID []byte, commitTS timestamp.Timestamp, mutations ...pb.ExtraMutation) error
	stopper           *stopper.Stopper
	orphanStopper     *stopper.Stopper

	// checkC wakes the handle loop to run check() at a waiter's
	// lockWaitTimeout boundary. checkPending coalesces concurrent timer
	// callbacks so at least one prompt check runs without queueing one
	// signal per waiter.
	checkC       chan struct{}
	checkPending atomic.Bool

	mu struct {
		sync.RWMutex
		blockedWaiters []*waiter
	}
}

func newWaiterEvents(
	workers int,
	detector *detector,
	txnHolder activeTxnHolder,
	remoteLockTimeout time.Duration,
	unlock func(ctx context.Context, txnID []byte, commitTS timestamp.Timestamp, mutations ...pb.ExtraMutation) error,
	logger *log.MOLogger,
) *waiterEvents {
	return &waiterEvents{
		logger:            logger,
		workers:           workers,
		detector:          detector,
		txnHolder:         txnHolder,
		remoteLockTimeout: remoteLockTimeout,
		unlock:            unlock,
		eventC:            make(chan *lockContext, 10000),
		readyC:            make(chan struct{}, 1),
		checkOrphanC:      make(chan checkOrphan, 64),
		checkC:            make(chan struct{}, 1),
		stopper:           stopper.NewStopper("waiter-events", stopper.WithLogger(logger.RawLogger())),
		orphanStopper:     stopper.NewStopper("waiter-orphans", stopper.WithLogger(logger.RawLogger())),
	}
}

func (mw *waiterEvents) start() {
	// Keep the former concurrency limit for orphan probes without letting a
	// slow probe or cleanup consume a worker that completes Lock callbacks.
	for i := 0; i < mw.workers; i++ {
		if err := mw.stopper.RunTask(mw.handle); err != nil {
			panic(err)
		}
		if err := mw.orphanStopper.RunTask(mw.handleOrphans); err != nil {
			panic(err)
		}
	}
}

func (mw *waiterEvents) close() {
	// Orphan cleanup may wait for an accepted Lock callback. Join cleanup
	// while both notification queues and their workers are still available.
	mw.orphanStopper.Stop()
	// Seal event admission before stopping workers. Every notification accepted
	// before this close remains in the channel or on the ready list. Workers
	// drain those contexts to their normal terminal callback instead of leaving
	// pooled lock contexts and response ownership stranded.
	close(mw.eventC)
	mw.stopper.Stop()
	// A zero-worker instance is useful in tests, and cancellation can win a
	// worker select after admission is sealed. The Close owner is the final
	// drain owner for either case.
	mw.drainEvents()
	// The notification workers have stopped producing advisory snapshots.
	for len(mw.checkOrphanC) > 0 {
		<-mw.checkOrphanC
	}
	mw.mu.Lock()
	for _, w := range mw.mu.blockedWaiters {
		w.close("waiterEvents close", mw.logger)
	}
	clear(mw.mu.blockedWaiters)
	mw.mu.blockedWaiters = nil
	mw.mu.Unlock()
}

func (mw *waiterEvents) add(c *lockContext) {
	if c.opts.async {
		c.w.event = event{
			queue: mw,
			c:     c,
		}
	}
	// The sync path enforces LockWaitTimeout via context.WithTimeoutCause in
	// doLock. waiterEvents owns timeout notifications only for async waits.
	c.w.lockWaitTimeout = 0
	if c.opts.async {
		// Propagate the remaining async wait budget to the waiter so the check
		// loop enforces one budget across re-queue cycles.
		c.w.lockWaitTimeout = c.getLockWaitTimeout()
		c.w.lockWaitTimeoutErr = c.getLockWaitTimeoutErr()
		c.w.lockWaitGranularity = c.opts.Granularity
		if c.w.lockWaitTimeout <= 0 && !c.lockWaitDeadline.IsZero() {
			c.w.lockWaitTimeout = time.Nanosecond
		}
	}
	c.w.startWait()
	mw.addToLazyCheckDeadlockC(c.w)

	// Schedule a precise timer for every positive timeout so async lock waits
	// do not overshoot the configured deadline by a lazy-check interval.
	c.w.stopLockWaitTimer()
	if c.w.lockWaitTimeout > 0 {
		d := c.w.lockWaitTimeout
		c.w.lockWaitTimer.Store(time.AfterFunc(d, mw.wakeCheck))
	}
}

func (mw *waiterEvents) addToLazyCheckDeadlockC(w *waiter) {
	w.ref("addToLazyCheckDeadlockC", mw.logger)
	mw.mu.Lock()
	defer mw.mu.Unlock()
	mw.mu.blockedWaiters = append(mw.mu.blockedWaiters, w)
}

// removeBlockedWaiter stops the background checker from retaining a waiter
// that the synchronous lock path is about to reuse.
func (mw *waiterEvents) removeBlockedWaiter(w *waiter) {
	mw.mu.Lock()
	defer mw.mu.Unlock()

	blocked := mw.mu.blockedWaiters[:0]
	for _, current := range mw.mu.blockedWaiters {
		if current == w {
			current.close("waiterEvents remove blocked waiter", mw.logger)
			continue
		}
		blocked = append(blocked, current)
	}
	clear(mw.mu.blockedWaiters[len(blocked):])
	mw.mu.blockedWaiters = blocked
}

func (mw *waiterEvents) wakeCheck() {
	if !mw.checkPending.CompareAndSwap(false, true) {
		return
	}
	select {
	case mw.checkC <- struct{}{}:
	default:
		// A wake-up is already queued; keep checkPending set so later timers
		// coalesce until the handle loop consumes the signal and runs check().
	}
}

// Keep the admitted context until a worker takes it. The waiter status
// transition admits a context once per wait.
func (mw *waiterEvents) pushReady(c *lockContext) {
	mw.ready.Lock()
	if mw.ready.tail == nil {
		mw.ready.head = c
	} else {
		mw.ready.tail.nextReady = c
	}
	mw.ready.tail = c
	mw.ready.Unlock()
	mw.wakeReady()
}

func (mw *waiterEvents) wakeReady() {
	select {
	case mw.readyC <- struct{}{}:
	default:
	}
}

func (mw *waiterEvents) popReady() *lockContext {
	mw.ready.Lock()
	c := mw.ready.head
	if c == nil {
		mw.ready.Unlock()
		return nil
	}
	mw.ready.head = c.nextReady
	c.nextReady = nil
	more := mw.ready.head != nil
	if !more {
		mw.ready.tail = nil
	}
	mw.ready.Unlock()
	if more {
		mw.wakeReady()
	}
	return c
}

func (mw *waiterEvents) handle(ctx context.Context) {
	timeout := defaultLazyCheckDuration.Load().(time.Duration)
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			// close seals eventC before canceling the worker context, so this
			// finite drain terminates. Keeping the normal loop fair is
			// important: a continuously non-empty event queue must not starve
			// timeout or deadlock checks.
			mw.drainEvents()
			return
		case c, ok := <-mw.eventC:
			if !ok {
				return
			}
			mw.handleEvent(c)
		case <-mw.readyC:
			if c := mw.popReady(); c != nil {
				mw.handleEvent(c)
			}
		case <-mw.checkC:
			mw.checkPending.Store(false)
			// Precise timer fired for at least one waiter's lockWaitTimeout.
			// Run check() immediately instead of waiting for the
			// next coarse lazy-check tick.
			mw.check(timeout)
		case <-timer.C:
			mw.check(timeout)
			timer.Reset(timeout)
		}
	}
}

// Keep orphan maintenance independent of the workers that complete Lock calls.
func (mw *waiterEvents) handleOrphans(ctx context.Context) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case v := <-mw.checkOrphanC:
			mw.checkOrphan(v)
		}
	}
}

func (mw *waiterEvents) handleEvent(c *lockContext) {
	txn := c.txn
	txn.Lock()
	c.doLock()
	txn.Unlock()
}

func (mw *waiterEvents) drainEvents() {
	for c := range mw.eventC {
		mw.handleEvent(c)
	}
	for c := mw.popReady(); c != nil; c = mw.popReady() {
		mw.handleEvent(c)
	}
}

func (mw *waiterEvents) check(timeout time.Duration) {
	mw.mu.Lock()
	if len(mw.mu.blockedWaiters) == 0 {
		mw.mu.Unlock()
		return
	}

	now := time.Now()
	var timedOut []*lockContext
	newBlockedWaiters := mw.mu.blockedWaiters[:0]
	for i, w := range mw.mu.blockedWaiters {
		// remove if not in blocking state
		if w.getStatus() != blocking {
			w.close("waiterEvents check", mw.logger)
			mw.mu.blockedWaiters[i] = nil
			continue
		}

		wait := now.Sub(w.waitAt.Load().(time.Time))
		mw.addToOrphanCheck(w, wait)

		// Enforce async lock wait timeout. The sync path enforces the
		// session-level timeout via context.WithTimeoutCause in doLock.
		if w.lockWaitTimeout > 0 && wait >= w.lockWaitTimeout {
			err := w.lockWaitTimeoutErr
			if err == nil {
				err = ErrLockTimeout
			}
			if moerr.IsMoErrCode(err, moerr.ErrRemoteLockWaitTimeout) {
				v2.TxnRemoteLockOwnerTimeoutCounter.WithLabelValues(
					w.lockWaitGranularity.String(),
					w.lockWaitMode.String(),
				).Inc()
				mw.logger.Warn("remote_lock_owner_timeout",
					zap.String("txn", hex.EncodeToString(w.txn.TxnID)),
					zap.String("created-on", w.txn.CreatedOn),
					zap.Duration("wait", wait),
					zap.Duration("timeout", w.lockWaitTimeout),
					zap.String("granularity", w.lockWaitGranularity.String()),
					zap.String("mode", w.lockWaitMode.String()))
			} else {
				mw.logger.Debug("lock wait timeout elapsed, notifying waiter",
					zap.String("txn", w.String()),
					zap.Duration("wait", wait),
					zap.Duration("timeout", w.lockWaitTimeout))
			}
			if w.notifyWithoutEvent(notifyValue{err: err}, mw.logger) && w.event.c != nil {
				timedOut = append(timedOut, w.event.c)
			}
			w.close("waiterEvents check timeout", mw.logger)
			mw.mu.blockedWaiters[i] = nil
			continue
		}

		if wait >= timeout {
			mw.addToDeadlockCheck(w)
		}
		newBlockedWaiters = append(newBlockedWaiters, w)
	}
	mw.mu.blockedWaiters = newBlockedWaiters
	mw.mu.Unlock()

	// Complete timed-out async waits outside mw.mu. doLock removes the waiter
	// from the checker and may acquire mw.mu again, and it also takes txn locks;
	// neither is safe while the checker mutex is held.
	for _, c := range timedOut {
		txn := c.txn
		txn.Lock()
		c.doLock()
		txn.Unlock()
	}
}

func (mw *waiterEvents) addToDeadlockCheck(w *waiter) error {
	for _, holder := range w.waitFor {
		if err := mw.detector.check(holder, w.txn); err != nil {
			return err
		}
	}
	return nil
}

func (mw *waiterEvents) checkOrphan(v checkOrphan) {
	if mw.txnHolder == nil {
		return
	}

	if v.logWaitTooLong {
		lockDetail := ""
		v.lt.mu.RLock()
		lock, ok := v.lt.mu.store.Get(v.key)
		if ok {
			lockDetail = lock.String()
		}
		mw.logger.Warn("wait too long",
			zap.Duration("wait", v.wait),
			zap.String("key", hex.EncodeToString(v.key)),
			zap.String("bind", v.lt.bind.DebugString()),
			zap.String("lock", lockDetail),
			zap.String("txn", hex.EncodeToString(v.txn.TxnID)))
		v.lt.mu.RUnlock()
	}

	holders := func() []pb.WaitTxn {
		var holders []pb.WaitTxn
		v.lt.mu.RLock()
		defer v.lt.mu.RUnlock()

		lock, ok := v.lt.mu.store.Get(v.key)
		if !ok {
			return nil
		}

		for _, v := range lock.holders.txns {
			holders = append(holders, v)
		}
		return holders
	}()
	if len(holders) == 0 {
		return
	}

	for _, h := range holders {
		if !mw.txnHolder.hasRemoteLockBind(h.CreatedOn, v.lt.bind, mw.remoteLockTimeout) {
			canUnlock, fenceTS := mw.txnHolder.canUnlockRemoteTxn(h)
			if !canUnlock {
				mw.logger.Warn("found stale remote lock without bind heartbeat, but txn may still commit",
					zap.String("bind", v.lt.bind.DebugString()),
					bytesArrayField("txns", [][]byte{h.TxnID}))
				continue
			}
			mw.logger.Warn("found stale remote lock without bind heartbeat",
				zap.String("bind", v.lt.bind.DebugString()),
				zap.String("fence-ts", fenceTS.DebugString()),
				bytesArrayField("txns", [][]byte{h.TxnID}))
			_ = mw.unlock(context.Background(), h.TxnID, fenceTS)
			continue
		}
		// When you have determined that a remote transaction is an orphaned transaction, you
		// can release the lock that the remote transaction has placed on the current cn.
		if !mw.txnHolder.isValidRemoteTxn(h) {
			canUnlock, fenceTS := mw.txnHolder.canUnlockRemoteTxn(h)
			if !canUnlock {
				mw.logger.Warn("remote txn is inactive but cannot be confirmed safe to unlock",
					zap.String("bind", v.lt.bind.DebugString()),
					bytesArrayField("txns", [][]byte{h.TxnID}))
				continue
			}
			mw.logger.Warn("found orphan remote txn, unlock with fence timestamp",
				zap.String("bind", v.lt.bind.DebugString()),
				zap.String("fence-ts", fenceTS.DebugString()),
				bytesArrayField("txns", [][]byte{h.TxnID}))
			_ = mw.unlock(context.Background(), h.TxnID, fenceTS)
		}
	}
}

func (mw *waiterEvents) addToOrphanCheck(
	w *waiter,
	wait time.Duration,
) {
	ck := *w.conflictKey.Load()
	logWaitTooLong := wait >= waitTooLong && w.waitTooLongLogged.CompareAndSwap(false, true)
	v := checkOrphan{
		wait:           wait,
		key:            ck,
		lt:             w.lt.Load(),
		txn:            w.txn,
		logWaitTooLong: logWaitTooLong,
	}

	select {
	case mw.checkOrphanC <- v:
	default:
		if logWaitTooLong {
			// The warning was not queued. Let a later check retry it.
			w.waitTooLongLogged.Store(false)
		}
	}
}

type checkOrphan struct {
	wait time.Duration
	key  []byte
	lt   *localLockTable
	txn  pb.WaitTxn
	// logWaitTooLong controls only the diagnostic; every event still performs
	// the orphan check regardless of this flag.
	logWaitTooLong bool
}
