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

// Batch new edges briefly so ordinary short lock handoffs need no graph walk.
const (
	deadlockCheckBatchDelay = 10 * time.Millisecond
	// Grants are a scheduling hint, never proof that the wait is acyclic.
	maxProgressDelay = 100 * time.Millisecond
	promptRetryDelay = 100 * time.Millisecond
)

type promptStage uint8

const (
	promptInactive promptStage = iota
	promptInitial
	promptInFlight
	promptRetry
	promptDone
)

type promptCheck struct {
	grants     *atomic.Uint64
	observed   uint64
	result     *atomic.Uint32
	retryAt    time.Duration
	stage      promptStage
	progressed bool
}

var (
	// Keep the monotonic grant window in one word per transaction.
	waitClockStart           = time.Now()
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
	idx                int
	lockedTS           timestamp.Timestamp
	result             pb.Result
	cb                 func(pb.Result, error)
	lockFunc           func(*lockContext, bool)
	w                  *waiter
	createAt           time.Time
	closed             bool
	hadSlowWait        bool
	rangeLastWaitKey   []byte
	lockWaitDeadline   time.Time
	lockWaitTimeoutErr error
	txnGeneration      uint64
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
	c.txnGeneration = txn.generation.Load()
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
	if e.queue != nil {
		e.queue.enqueue(e.c)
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

	// checkC wakes the handle loop to run check() at a waiter's
	// lockWaitTimeout boundary. checkPending coalesces concurrent timer
	// callbacks so at least one prompt check runs without queueing one
	// signal per waiter.
	checkC       chan struct{}
	checkPending atomic.Bool

	mu struct {
		sync.RWMutex
		blockedWaiters []*waiter
		promptTimer    *time.Timer
		orphanCursor   int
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
	}
}

func (mw *waiterEvents) start() {
	for i := 0; i < mw.workers; i++ {
		if err := mw.stopper.RunTask(mw.handle); err != nil {
			panic(err)
		}
	}
}

func (mw *waiterEvents) close() {
	// Seal event admission before stopping workers. Every notification accepted
	// before this close remains in the channel or the ready list; workers
	// drain those contexts to their normal terminal callback instead of leaving
	// pooled lock contexts and response ownership stranded.
	close(mw.eventC)
	mw.stopper.Stop()
	// A zero-worker instance is useful in tests, and cancellation can win a
	// worker select after admission is sealed. The Close owner is the final
	// drain owner for either case.
	mw.drainEvents()
	mw.mu.Lock()
	if mw.mu.promptTimer != nil {
		mw.mu.promptTimer.Stop()
		mw.mu.promptTimer = nil
	}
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

// A notification alone is not progress. Reuse a recent slow grant only
// once on the same service, regardless of whether admission succeeds.
func (c *lockContext) continuedWait(oldOffset int) bool {
	if c.result.HasConflict {
		return c.offset > oldOffset
	}
	until := c.txn.slowGrantUntil
	if until == 0 {
		return false
	}
	c.txn.slowGrantUntil = 0
	return time.Since(waitClockStart) < until
}

func (mw *waiterEvents) tryEarlyCheck(c *lockContext, continued bool) {
	if mw.detector == nil || c.w.holderOrigin == "" {
		return
	}
	var reverse *terminalWait
	if !continued || c.result.Waiters != 0 {
		reverse = mw.detector.takeTerminal(c.waitTxn, c.result.ConflictTxn, c.w.holderOrigin)
		if reverse == nil {
			return
		}
	}
	if c.ctx.Err() != nil || !mw.mu.TryLock() {
		return
	}
	defer mw.mu.Unlock()
	w := c.w
	if w.getStatus() != blocking || w.prompt.stage != promptInitial {
		return
	}
	until := w.waitAt.Load().(time.Time).Add(deadlockCheckBatchDelay)
	if t := c.lockWaitDeadline; !t.IsZero() && t.Before(until) {
		until = t
	}
	if t, ok := c.ctx.Deadline(); ok && t.Before(until) {
		until = t
	}
	var generation uint64
	if reverse != nil {
		generation = reverse.generation
		if reverse.until.Before(until) {
			until = reverse.until
		}
	}
	if time.Now().Before(until) && w.waitGeneration.Load() != 0 {
		mw.detector.tryEarlyCheck(w, until, generation)
	}
}

func (mw *waiterEvents) addToLazyCheckDeadlockC(w *waiter) {
	w.ref("addToLazyCheckDeadlockC", mw.logger)
	mw.mu.Lock()
	defer mw.mu.Unlock()
	mw.mu.blockedWaiters = append(mw.mu.blockedWaiters, w)
	if mw.detector != nil {
		w.prompt.stage = promptInitial
		if w.prompt.grants != nil {
			w.prompt.observed = w.prompt.grants.Load()
		}
		if mw.mu.promptTimer == nil {
			mw.mu.promptTimer = time.AfterFunc(deadlockCheckBatchDelay, mw.checkNewWaiters)
		}
	}
}

// Both removal paths preserve order, so new registrations form a suffix.
// Never retain a waiter outside the registry lock: it can be pooled or
// requeued on another row. The periodic sweep retries busy or failed checks.
func (mw *waiterEvents) checkNewWaiters() {
	mw.mu.Lock()
	defer mw.mu.Unlock()
	if mw.checkNewWaitersLocked(time.Now()) {
		mw.mu.promptTimer.Reset(deadlockCheckBatchDelay)
	} else {
		mw.mu.promptTimer = nil
	}
}

// Retire only a contiguous prefix. A stalled wait behind a progressing
// queue must still be checked promptly, even if registered later.
func (mw *waiterEvents) checkNewWaitersLocked(now time.Time) bool {
	waiters := mw.mu.blockedWaiters
	first := len(waiters)
	for first > 0 && waiters[first-1].prompt.stage != promptInactive {
		first--
	}
	pending, busy := false, false
	for _, w := range waiters[first:] {
		p := &w.prompt
		if w.getStatus() != blocking {
			p.stage = promptDone
		}
		if p.stage != promptDone {
			age := now.Sub(w.waitAt.Load().(time.Time))
			busy = mw.advancePrompt(w, age, busy)
		}
		if p.stage != promptDone {
			pending = true
		} else if !pending {
			p.stage = promptInactive
		}
	}
	return pending
}

// A grant can replace the original blocker without requeueing this waiter.
// Keep the regular reverse traversal for such waits. An obsolete hint must
// neither cancel that traversal nor be used to confirm a cycle.
func (w *waiter) promptHolder() string {
	p := &w.prompt
	if p.progressed || (p.grants != nil && p.grants.Load() != p.observed) {
		return ""
	}
	return w.holderOrigin
}

// Called under mw.mu. Stop submitting for this batch on backpressure.
func (mw *waiterEvents) advancePrompt(w *waiter, age time.Duration, busy bool) bool {
	p := &w.prompt
	switch p.stage {
	case promptInitial:
		if age < deadlockCheckBatchDelay {
			return busy
		}
		if p.grants != nil && age < maxProgressDelay {
			if n := p.grants.Load(); n != p.observed {
				p.observed = n
				p.progressed = true
				return busy
			}
		}
		if !busy {
			p.result = new(atomic.Uint32)
			busy = mw.addToDeadlockCheck(w, w.promptHolder(), p.result) == ErrDeadlockCheckBusy
		}
		if busy {
			p.stage, p.retryAt = promptRetry, age+promptRetryDelay
		} else {
			p.stage = promptInFlight
		}
	case promptInFlight:
		// Back off from completion: a slow RPC may itself outlast the delay.
		switch p.result.Load() {
		case checkComplete:
			p.stage = promptDone
		case checkRetry:
			p.stage, p.retryAt = promptRetry, age+promptRetryDelay
		}
	case promptRetry:
		if age >= p.retryAt {
			if !busy {
				busy = mw.addToDeadlockCheck(w, w.promptHolder(), nil) == ErrDeadlockCheckBusy
			}
			p.stage = promptDone // Further retries belong to the periodic sweep.
		}
	}
	return busy
}

// removeBlockedWaiter stops the background checker from retaining a waiter
// that the synchronous lock path is about to reuse.
func (mw *waiterEvents) removeBlockedWaiter(w *waiter) {
	mw.mu.Lock()
	defer mw.mu.Unlock()

	orphanCursor := mw.mu.orphanCursor
	removedBeforeCursor := 0
	blocked := mw.mu.blockedWaiters[:0]
	for i, current := range mw.mu.blockedWaiters {
		if current == w {
			if i < orphanCursor {
				removedBeforeCursor++
			}
			current.close("waiterEvents remove blocked waiter", mw.logger)
			continue
		}
		blocked = append(blocked, current)
	}
	clear(mw.mu.blockedWaiters[len(blocked):])
	mw.mu.blockedWaiters = blocked
	mw.mu.orphanCursor = adjustOrphanCursor(orphanCursor, removedBeforeCursor, len(blocked))
}

func adjustOrphanCursor(cursor, removedBeforeCursor, waiters int) int {
	if removedBeforeCursor > cursor {
		removedBeforeCursor = cursor
	}
	cursor -= removedBeforeCursor
	if cursor >= waiters {
		return 0
	}
	return cursor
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

// Notifications can run while a transaction or table mutex is held. When the
// channel is full, queue the already admitted context instead of waiting for a
// worker that may need that mutex. The waiter's status transition enqueues
// each context only once per wait.
func (mw *waiterEvents) enqueue(c *lockContext) {
	select {
	case mw.eventC <- c:
		return
	default:
	}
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
			// timeout, orphan, or deadlock checks.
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
		case v := <-mw.checkOrphanC:
			mw.checkOrphan(v)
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
	orphanCursor := mw.mu.orphanCursor
	removedBeforeCursor := 0
	newBlockedWaiters := mw.mu.blockedWaiters[:0]
	for i, w := range mw.mu.blockedWaiters {
		// remove if not in blocking state
		if w.getStatus() != blocking {
			if i < orphanCursor {
				removedBeforeCursor++
			}
			w.close("waiterEvents check", mw.logger)
			mw.mu.blockedWaiters[i] = nil
			continue
		}

		wait := now.Sub(w.waitAt.Load().(time.Time))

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
			if i < orphanCursor {
				removedBeforeCursor++
			}
			w.close("waiterEvents check timeout", mw.logger)
			mw.mu.blockedWaiters[i] = nil
			continue
		}

		if wait >= timeout {
			mw.addToDeadlockCheck(w, "", nil)
		}
		newBlockedWaiters = append(newBlockedWaiters, w)
	}
	mw.mu.blockedWaiters = newBlockedWaiters
	mw.mu.orphanCursor = adjustOrphanCursor(orphanCursor, removedBeforeCursor, len(newBlockedWaiters))
	// Resume at the first unsent waiter instead of repeatedly feeding
	// the same prefix to the workers when the channel is full.
	for range newBlockedWaiters {
		if mw.mu.orphanCursor >= len(newBlockedWaiters) {
			mw.mu.orphanCursor = 0
		}
		w := newBlockedWaiters[mw.mu.orphanCursor]
		if !mw.addToOrphanCheck(w, now.Sub(w.waitAt.Load().(time.Time))) {
			break
		}
		mw.mu.orphanCursor++
	}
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

func (mw *waiterEvents) addToDeadlockCheck(w *waiter, origin string, result *atomic.Uint32) error {
	for _, holder := range w.waitFor {
		if err := mw.detector.enqueue(holder, w.waitTxn(), w, origin, result); err != nil {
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
		fenceTS := mw.txnHolder.remoteOrphanFence(h, &v.lt.bind, mw.remoteLockTimeout)
		if fenceTS.IsEmpty() {
			continue
		}
		mw.logger.Warn("found orphan remote txn, unlock with fence timestamp",
			zap.String("bind", v.lt.bind.DebugString()),
			zap.String("fence-ts", fenceTS.DebugString()),
			bytesArrayField("txns", [][]byte{h.TxnID}))
		_ = mw.unlock(context.Background(), h.TxnID, fenceTS)
	}
}

func (mw *waiterEvents) addToOrphanCheck(
	w *waiter,
	wait time.Duration,
) bool {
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
		return true
	default:
		if logWaitTooLong {
			// The warning was not queued. Let a later check retry it.
			w.waitTooLongLogged.Store(false)
		}
		return false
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
