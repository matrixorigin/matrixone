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
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"go.uber.org/zap"
)

const (
	eventsWorkers = 4
)

// a localLockTable instance manages the locks on a table
type localLockTable struct {
	sourceEpoch uint64
	bind        pb.LockTable
	fsp         *fixedSlicePool
	clock       clock.Clock
	events      *waiterEvents
	txnHolder   activeTxnHolder
	logger      *log.MOLogger

	mu struct {
		sync.RWMutex
		closed           bool
		store            LockStorage
		tableCommittedAt timestamp.Timestamp
		ownerLocalWaits  map[ownerLocalTxnKey][]ownerLocalWaitEdge
	}

	options struct {
		beforeCloseFirstWaiter func(c *lockContext)
		beforeWait             func(c *lockContext) func()
		afterWait              func(c *lockContext) func()
	}
}

func newLocalLockTable(
	bind pb.LockTable,
	fsp *fixedSlicePool,
	events *waiterEvents,
	clock clock.Clock,
	txnHolder activeTxnHolder,
	logger *log.MOLogger,
) lockTable {
	epoch := bind.SourceEpoch
	bind.SourceEpoch = 0
	l := &localLockTable{
		sourceEpoch: epoch,
		bind:        bind,
		fsp:         fsp,
		clock:       clock,
		events:      events,
		txnHolder:   txnHolder,
		logger:      logger,
	}
	l.mu.store = newBtreeBasedStorage()
	l.mu.ownerLocalWaits = make(map[ownerLocalTxnKey][]ownerLocalWaitEdge)
	l.mu.tableCommittedAt, _ = clock.Now()
	return l
}

func (l *localLockTable) lock(
	ctx context.Context,
	txn *activeTxn,
	rows [][]byte,
	opts LockOptions,
	cb func(pb.Result, error)) {
	v2.TxnLocalLockTotalCounter.Inc()

	logLocalLock(l.logger, txn, l.bind.Table, rows, opts)
	c := l.newLockContext(ctx, txn, rows, opts, cb, l.bind)
	if opts.async {
		c.lockFunc = l.doLock
	}
	l.doLock(c, false)
}

func (l *localLockTable) doLock(
	c *lockContext,
	blocked bool) {
	var old *waiter
	var oldOffset int
	var err error
	table := l.bind.Table
	// Session-level SET lock_wait_timeout takes highest priority (passed via
	// pb.LockOptions). The budget only counts time actually spent waiting.
	leftTimeout := time.Duration(c.opts.LockWaitTimeout) * time.Second
	for {
		// blocked used for async callback, waiter is created, and added to wait list.
		// So only need wait notify.
		if !blocked {
			err = l.doAcquireLock(c)
			if err != nil {
				logLocalLockFailed(l.logger, c.txn, table, c.rows, c.opts, err)
				w := c.w
				if w == nil {
					w = old
				}
				l.detachFailedWaiter(c, w)
				c.done(err)
				return
			}
			if c.opts.proxyShared && c.result.SharedRow {
				c.txn.markProxyShared(l.bind)
			}
			// no waiter, all locks are added
			if c.w == nil {
				v2.TxnAcquireLockWaitDurationHistogram.Observe(time.Since(c.createAt).Seconds())
				if old != nil {
					old.disableNotify()
					old.close("doLock, no waiter, all locks are added in doLock", l.logger)
				}
				c.txn.clearBlocked(old, l.logger)
				logLocalLockAdded(l.logger, c.txn, l.bind.Table, c.rows, c.opts)
				if c.result.Timestamp.IsEmpty() {
					c.result.Timestamp = c.lockedTS
				}
				if c.hadSlowWait && c.ctx.Err() == nil && !c.txn.closing.Load() {
					c.txn.slowGrantUntil = time.Since(waitClockStart) + deadlockCheckBatchDelay
				}
				c.done(nil)
				return
			}

			if oldOffset != c.offset {
				if old != nil {
					old.disableNotify()
					old.close("doLock, lock next row", l.logger)
				}
				c.txn.clearBlocked(old, l.logger)
			}

			l.events.tryEarlyCheck(c, c.continuedWait(oldOffset))

			// we handle remote lock on current rpc io read goroutine, so we can not wait here, otherwise
			// the rpc will be blocked.
			if c.opts.async {
				return
			}
		}

		// txn is locked by service.lock or service_remote.lock. We must unlock here. And lock again after
		// wait result. Because during wait, deadlock detection may be triggered, and need call txn.fetchWhoWaitingMe,
		// or other concurrent txn method.
		oldOffset = c.offset
		oldTxnID := c.txn.txnID
		old = c.w
		c.txn.Unlock()

		if l.options.beforeWait != nil {
			l.options.beforeWait(c)()
		}

		waitCtx := c.ctx
		var cancel context.CancelFunc
		if !c.lockWaitDeadline.IsZero() {
			waitCtx, cancel = context.WithDeadlineCause(
				c.ctx,
				c.lockWaitDeadline,
				c.getLockWaitTimeoutErr())
		} else if leftTimeout > 0 {
			waitCtx, cancel = context.WithTimeoutCause(c.ctx, leftTimeout, ErrLockTimeout)
		}
		waitStart := time.Now()
		v := c.w.wait(waitCtx, l.logger)
		// Include async queue time, but exclude the optional RetryWait sleep.
		if v.err == nil && !c.hadSlowWait {
			c.hadSlowWait = time.Since(c.w.waitAt.Load().(time.Time)) >= deadlockCheckBatchDelay
		}
		l.events.removeBlockedWaiter(c.w)
		lockWaitTimeoutHit := cancel != nil &&
			errors.Is(v.err, context.DeadlineExceeded) &&
			context.Cause(waitCtx) == c.getLockWaitTimeoutErr()
		if cancel != nil {
			cancel()
		}

		if l.options.afterWait != nil {
			l.options.afterWait(c)()
		}

		// Update the remaining lock_wait_timeout budget using only wait time.
		if c.lockWaitDeadline.IsZero() && leftTimeout > 0 {
			waited := time.Since(waitStart)
			if waited < leftTimeout {
				leftTimeout -= waited
			} else {
				leftTimeout = 0
			}
			if lockWaitTimeoutHit {
				// lock_wait_timeout expired: return ErrLockTimeout directly
				// (not errors.Join) so upper layers can recognize it via
				// moerr.IsMoErrCode(err, moerr.ErrLockWaitTimeout).
				v.err = c.getLockWaitTimeoutErr()
			}
		} else if lockWaitTimeoutHit {
			v.err = c.getLockWaitTimeoutErr()
		}

		c.txn.Lock()

		logLocalLockWaitOnResult(l.logger, c.txn, table, c.rows[c.idx], c.opts, c.w, v)

		// txn closed between Unlock and get Lock again
		e := v.err
		if c.txn.closing.Load() || c.txnGeneration != c.txn.generation.Load() || !bytes.Equal(oldTxnID, c.txn.txnID) ||
			!bytes.Equal(c.w.txn.TxnID, oldTxnID) {
			e = ErrTxnNotFound
		}
		// A wake-up only permits another acquisition attempt. A late abort
		// cannot overwrite a consumed notification, but it prevents that retry.
		if e == nil && c.txn.deadlockFound {
			e = ErrDeadLockDetected
		}
		if e != nil {
			c.closed = true
			if e != ErrTxnNotFound {
				c.txn.closeBlockWaiters(l.logger)
			}

			l.detachFailedWaiter(c, c.w)
			c.done(e)
			return
		}

		if c.opts.RetryWait > 0 {
			time.Sleep(time.Duration(c.opts.RetryWait))
		}

		c.w.resetWait(l.logger)
		// Retry at the row or range that woke this waiter. idx is only a
		// legacy diagnostic field and remains zero for multi-row requests.
		// Re-entering from zero would consume the waiter's earlier rows and
		// clear c.w before reaching the original conflict, leaving an obsolete
		// queue entry behind when another reader joined in the meantime.
		c.offset = oldOffset
		c.result.Timestamp = v.ts
		c.result.HasConflict = true
		c.result.TableDefChanged = v.defChanged
		if !c.result.HasPrevCommit {
			c.result.HasPrevCommit = !v.ts.IsEmpty()
		}
		if c.opts.TableDefChanged {
			c.opts.TableDefChanged = v.defChanged
		}
		blocked = false
	}
}

// detachFailedWaiter releases every ownership edge created when a lock
// request entered the wait state. A terminal error must detach the waiter from
// the event checker, active transaction and lock queue before releasing the
// caller's reference; otherwise the queue can retain the only reference and
// trigger the reuse checker's missing-free panic when the lock table is
// collected.
//
// The caller holds c.txn's mutex. Container removal is idempotent, so the same
// path is safe before queue admission and after a concurrent notification.
func (l *localLockTable) detachFailedWaiter(c *lockContext, w *waiter) {
	if w == nil {
		return
	}

	w.disableNotify()
	l.events.removeBlockedWaiter(w)
	c.txn.clearBlocked(w, l.logger)

	var ck []byte
	if conflictKey := w.conflictKey.Load(); conflictKey != nil {
		ck = *conflictKey
	}
	if len(ck) > 0 {
		if c.opts.Granularity == pb.Granularity_Row &&
			l.options.beforeCloseFirstWaiter != nil {
			l.options.beforeCloseFirstWaiter(c)
		}

		l.mu.Lock()
		switch c.opts.Granularity {
		case pb.Granularity_Row:
			conflictWith, ok := l.mu.store.Get(ck)
			if ok {
				removed, empty := conflictWith.removeWaiter(w, l.logger)
				if removed && empty {
					l.deleteEmptyLockLocked(ck, conflictWith)
				}
				if removed && !empty {
					l.removeInactiveOwnerLocalWaitEdgesLocked(conflictWith)
				}
			}
			l.removeOwnerLocalWaitEdgeLocked(w)
		case pb.Granularity_Range:
			l.closeRangeWaiterLocked(c, w, true)
		}
		l.mu.Unlock()
	}

	w.close("doLock, detach failed waiter", l.logger)
	if c.w == w {
		c.w = nil
	}
}

type localUnlockMode uint8

const (
	normalLocalUnlock localUnlockMode = iota
	handoffLocalUnlock
	immediateLocalUnlock
	resolverLocalUnlock
)

func (l *localLockTable) unlock(
	txn *activeTxn,
	ls *cowSlice,
	commitTS timestamp.Timestamp,
	mutations ...pb.ExtraMutation) {
	_ = l.releaseLocks(txn, ls, commitTS, normalLocalUnlock, nil, mutations...)
}

func (l *localLockTable) releaseLocks(
	txn *activeTxn, ls *cowSlice, commitTS timestamp.Timestamp, mode localUnlockMode,
	incHandoffRef func(uint32, uint64), mutations ...pb.ExtraMutation,
) error {
	start := time.Now()
	defer func() {
		v2.TxnUnlockBtreeTotalDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	getMutation := func(key []byte) int {
		for i := range mutations {
			if bytes.Equal(mutations[i].Key, key) {
				return i
			}
		}
		return -1
	}

	logUnlockTableOnLocal(
		l.logger,
		txn,
		l.bind,
	)

	locks := ls.slice()
	defer locks.unref()

	switch mode {
	case normalLocalUnlock:
		l.mu.Lock()
	case handoffLocalUnlock:
		if !tryRemoteUnlockMutex(&l.mu.RWMutex) {
			return ErrLockTimeout
		}
	default:
		if !l.mu.TryLock() {
			return ErrLockTimeout
		}
	}
	v2.TxnUnlockBtreeGetLockDurationHistogram.Observe(time.Since(start).Seconds())

	var replacements map[string]*lockHandoffTarget
	if mode == handoffLocalUnlock && len(mutations) != 0 && !l.mu.closed {
		var err error
		replacements, err = l.findHandoffTargetsLocked(txn, locks, mutations)
		if err != nil {
			l.mu.Unlock()
			return err
		}
		if len(replacements) != 0 {
			// A new replacement may reuse a transaction whose mutex is
			// still held. Drop the table mutex before preparing the targets.
			l.mu.Unlock()
			// Credit drain references after dropping the table mutex and
			// before unlocking the replacement transactions.
			defer l.finishHandoffTargets(replacements, incHandoffRef)
			if err := l.lockHandoffTargets(txn, replacements); err != nil {
				return err
			}
			if !tryRemoteUnlockMutex(&l.mu.RWMutex) {
				return ErrLockTimeout
			}
		}
	}
	defer l.mu.Unlock()
	if l.mu.closed {
		return nil
	}
	if mode == immediateLocalUnlock {
		waiting := false
		locks.iter(func(key []byte) bool {
			lock, ok := l.mu.store.Get(key)
			waiting = ok && lock.waiters != nil && lock.waiters.size() != 0
			return !waiting
		})
		if waiting {
			return ErrLockTimeout
		}
	}

	if len(replacements) != 0 {
		// The set of direct holders can change while the table mutex is
		// dropped. Retry before staging if any row now needs a different
		// ledger update.
		current, err := l.findHandoffTargetsLocked(txn, locks, mutations)
		if err != nil {
			return err
		}
		if !maps.EqualFunc(replacements, current, func(a, b *lockHandoffTarget) bool {
			return slices.EqualFunc(a.rows, b.rows, bytes.Equal)
		}) {
			return ErrLockTimeout
		}
		if err := l.stageHandoffTargetsLocked(txn, replacements); err != nil {
			return err
		}
	}

	b, ok := txn.getHoldLocksLocked(l.bind.Group).tableBinds[l.bind.Table]
	if !ok {
		panic("BUG: missing bind")
	}

	var startKey []byte
	locks.iter(func(key []byte) bool {
		if lock, ok := l.mu.store.Get(key); ok {
			idx := getMutation(key)
			if idx != -1 && mutations[idx].Skip {
				return true
			}

			if lock.isLockRangeStart() {
				startKey = key
				return true
			}

			if !lock.holders.contains(txn.txnID) {
				// A remote proxy retries ReplaceTo after an RPC response is lost.
				// The first request may already have replaced the holder, so make
				// a stale handoff idempotent instead of treating it as a stale
				// ordinary unlock. A replacement can itself finish before the
				// original proxy holder retries, in which case the conditional
				// handoff is also a safe no-op.
				if idx != -1 {
					startKey = nil
					return true
				}
				// 1. txn1 hold key1 on bind version 0
				// 2. txn1 commit success
				// 3. dn restart
				// 4. txn2 hold key1 on bind version 1
				// 5. txn1 unlock.
				if b.Changed(l.bind) {
					startKey = nil
					return true
				}

				l.logger.Fatal("BUG: unlock a lock that is not held by the current txn",
					zap.Bool("row", lock.isLockRow()),
					zap.Int("keys-count", locks.totalLen()),
					zap.String("hold-bind", b.DebugString()),
					zap.String("bind", l.bind.DebugString()),
					waitTxnArrayField("holders", lock.holders.getTxnSlice()),
					txnField(txn))
			}
			if len(startKey) > 0 && !lock.isLockRangeEnd() {
				panic("BUG: missing range end key")
			}

			if idx != -1 && len(mutations[idx].ReplaceTo) > 0 {
				replaceTo := mutations[idx].ReplaceTo
				if !lock.holders.contains(replaceTo) {
					lock.holders.replace(txn.txnID,
						pb.WaitTxn{TxnID: replaceTo, CreatedOn: txn.remoteService})
					// cannot dead lock here, the replaceTo txn was created on the same cn.
					if mode != handoffLocalUnlock {
						replaceToTxn := l.txnHolder.getActiveTxn(replaceTo, true, txn.remoteService)
						replaceToTxn.Lock()
						_ = replaceToTxn.lockAdded(l.bind.Group, l.bind, [][]byte{key}, l.logger)
						replaceToTxn.Unlock()
					}
					return true
				}
				// The replacement already owns the row. Closing the source
				// can wake the replacement's pending promotion.
			}

			lockCanRemoved := lock.closeTxn(
				txn,
				notifyValue{ts: commitTS})
			l.removeInactiveOwnerLocalWaitEdgesLocked(lock)
			logLockUnlocked(l.logger, txn, key, lock)

			if lockCanRemoved {
				deleteStart := startKey
				if len(deleteStart) == 0 && lock.isLockRangeEnd() {
					if pairedKey, _, ok := l.findPairedRangeLock(key, lock); ok {
						deleteStart = pairedKey
					}
				}
				v2.TxnHoldLockDurationHistogram.Observe(time.Since(lock.createAt).Seconds())
				l.mu.store.Delete(key)
				if len(deleteStart) > 0 {
					l.mu.store.Delete(deleteStart)
				}
				lock.release()
			}
			startKey = nil
		} else {
			startKey = nil
		}
		return true
	})
	if l.mu.tableCommittedAt.Less(commitTS) {
		l.mu.tableCommittedAt = commitTS
	}
	return nil
}

type lockHandoffTarget struct {
	txn         *activeTxn
	created     bool
	rows        [][]byte
	staged      *cowSlice
	adoptRef    bool
	proxyShared bool
}

func (l *localLockTable) findHandoffTargetsLocked(
	source *activeTxn, locks *fixedSlice, mutations []pb.ExtraMutation,
) (map[string]*lockHandoffTarget, error) {
	var targets map[string]*lockHandoffTarget
	var stagedRows map[int]struct{}
	var err error
	locks.iter(func(row []byte) bool {
		for i, mutation := range mutations {
			if !bytes.Equal(mutation.Key, row) {
				continue
			}
			if _, seen := stagedRows[i]; seen || mutation.Skip || len(mutation.ReplaceTo) == 0 {
				return true
			}
			lock, ok := l.mu.store.Get(row)
			if !ok || !lock.holders.contains(source.txnID) {
				return true
			}
			if bytes.Equal(source.txnID, mutation.ReplaceTo) {
				err = ErrTxnNotFound
				return false
			}
			if lock.holders.contains(mutation.ReplaceTo) || lock.isLockRangeStart() {
				return true
			}
			if targets == nil {
				targets = make(map[string]*lockHandoffTarget)
				stagedRows = make(map[int]struct{})
			}
			key := string(mutation.ReplaceTo)
			if targets[key] == nil {
				targets[key] = &lockHandoffTarget{}
			}
			targets[key].rows = append(targets[key].rows, row)
			targets[key].proxyShared = targets[key].proxyShared || lock.isShared()
			stagedRows[i] = struct{}{}
			return true
		}
		return true
	})
	return targets, err
}

func (l *localLockTable) stageHandoffTargetsLocked(source *activeTxn, targets map[string]*lockHandoffTarget) error {
	for _, target := range targets {
		if target.txn.fenceReplacedLockTableLocked(l.bind, l, l.logger) {
			// Nothing was transferred. Keep the source's retry ownership
			// while the fenced replacement closes its earlier locks.
			return moerr.NewLockNeedUpgradeNoCtx()
		}
		keys := append([][]byte(nil), target.rows...)
		if group := target.txn.lockHolders[l.bind.Group]; group != nil {
			if current := group.tableKeys[l.bind.Table]; current != nil {
				if !group.tableBinds[l.bind.Table].Equal(l.bind) {
					return ErrLockTableBindChanged
				}
				slice := current.slice()
				slice.iter(func(key []byte) bool {
					keys = append(keys, key)
					return true
				})
				slice.unref()
			}
		}
		staged, err := newCowSlice(target.txn.fsp, keys)
		if err != nil {
			return err
		}
		target.staged = staged
	}
	if !l.txnHolder.publishHandoffTxns(targets) {
		return ErrLockTimeout
	}
	for _, target := range targets {
		group := target.txn.getHoldLocksLocked(l.bind.Group)
		if old := group.tableKeys[l.bind.Table]; old != nil {
			old.close()
		}
		group.tableKeys[l.bind.Table] = target.staged
		group.tableBinds[l.bind.Table] = l.bind
		bind := l.handoffBind(source, target.txn)
		target.adoptRef = target.txn.lockTableBindTouched(bind, l)
		if target.proxyShared && target.txn.remoteService != "" {
			target.txn.markProxyShared(bind)
		}
		group.markLocksConfirmed(l.bind.Table, target.rows)
		target.staged = nil
	}
	return nil
}

func (l *localLockTable) handoffBind(source, target *activeTxn) pb.LockTable {
	bind := l.bind
	if source.remoteService == "" || source.remoteService != target.remoteService {
		return bind
	}
	sourceGroup := source.lockHolders[l.bind.Group]
	if sourceGroup == nil {
		return bind
	}
	sourceIntent, ok := sourceGroup.tableBindIntents[l.bind.Table]
	if !ok {
		return bind
	}
	proof := sourceIntent.bind
	if proof.SourceEpoch == 0 || proof.AllocatorID != l.bind.AllocatorID ||
		proof.ServiceID != l.bind.ServiceID || proof.Group != l.bind.Group ||
		proof.Table != l.bind.Table || sourceIntent.table != l {
		return bind
	}
	bind.SourceEpoch = proof.SourceEpoch
	return bind
}

func (l *localLockTable) lockHandoffTargets(source *activeTxn, targets map[string]*lockHandoffTarget) error {
	order := make([]string, 0, len(targets))
	for key := range targets {
		order = append(order, key)
	}
	sort.Strings(order)
	for _, key := range order {
		target := targets[key]
		id := []byte(key)
		entry, created := l.txnHolder.prepareHandoffTxn(id, source.remoteService)
		replacement := entry.txn
		if replacement == nil {
			return moerr.NewLockNeedUpgradeNoCtx()
		}
		if !created && !replacement.TryLock() {
			return ErrLockTimeout
		}
		if replacement.generation.Load() != entry.generation || !bytes.Equal(replacement.txnID, id) {
			replacement.Unlock()
			return ErrLockTimeout
		}
		target.txn, target.created = replacement, created
	}
	return nil
}

func (l *localLockTable) finishHandoffTargets(
	targets map[string]*lockHandoffTarget, incRef func(uint32, uint64),
) {
	for _, target := range targets {
		if target.txn == nil {
			continue
		}
		if target.adoptRef && incRef != nil {
			incRef(l.bind.Group, l.bind.Table)
		}
		if target.staged != nil {
			target.staged.close()
		}
		if target.created {
			reuse.Free(target.txn, nil)
		}
		target.txn.Unlock()
	}
}

func (l *localLockTable) getLock(
	ctx context.Context,
	key []byte,
	txn pb.WaitTxn,
	fn func(Lock)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if l.mu.closed {
		return nil
	}
	lock, ok := l.mu.store.Get(key)
	if ok {
		fn(lock)
	}
	return nil
}

func (l *localLockTable) getLockHolder(ctx context.Context, key []byte) (pb.WaitTxn, bool, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return pb.WaitTxn{}, false, err
	}
	if l.mu.closed {
		return pb.WaitTxn{}, false, nil
	}
	lock, ok := l.mu.store.Get(key)
	if !ok {
		return pb.WaitTxn{}, false, nil
	}
	var holder pb.WaitTxn
	var found bool
	lock.IterHolders(func(v pb.WaitTxn) bool {
		holder = v
		found = true
		return false
	})
	return holder, found, nil
}

func (l *localLockTable) getBind() pb.LockTable {
	return l.bind
}

func (l *localLockTable) close(reason closeReason) {
	l.mu.Lock()
	if l.mu.closed {
		l.mu.Unlock()
		return
	}
	l.mu.closed = true

	// Detach the terminal snapshot while holding l.mu, then notify waiters
	// outside the lock. Async waiter notification can block on waiterEvents'
	// bounded admission queue, while its consumers may need l.mu to finish the
	// notified lock context. Holding l.mu across notification would therefore
	// create a close -> eventC -> worker -> l.mu wait cycle.
	store := l.mu.store
	l.mu.store = newBtreeBasedStorage()
	ownerLocalWaits := l.mu.ownerLocalWaits
	l.mu.ownerLocalWaits = make(map[ownerLocalTxnKey][]ownerLocalWaitEdge)
	l.mu.Unlock()

	store.Iter(func(key []byte, lock Lock) bool {
		if lock.isLockRow() || lock.isLockRangeEnd() {
			// if there are waiters in the current lock, just notify
			// the head, and the subsequent waiters will be notified
			// by the previous waiter.
			lock.close(notifyValue{err: ErrLockTableNotFound})
		}
		return true
	})
	clear(ownerLocalWaits)
	store.Clear()
	logLockTableClosed(l.logger, l.bind, false, reason)
}

func (l *localLockTable) doAcquireLock(c *lockContext) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.mu.closed {
		return moerr.NewInvalidStateNoCtx("local lock table closed")
	}
	if err := c.ctx.Err(); err != nil {
		return err
	}

	switch c.opts.Granularity {
	case pb.Granularity_Row:
		return l.acquireRowLockLocked(c)
	case pb.Granularity_Range:
		if c.opts.ExactRows {
			return moerr.NewLockNeedUpgradeNoCtx()
		}
		if len(c.rows) == 0 ||
			len(c.rows)%2 != 0 {
			panic("invalid range lock")
		}
		return l.acquireRangeLockLocked(c)
	default:
		panic(fmt.Sprintf("not support lock granularity %d", c.opts.Granularity))
	}
}

func (l *localLockTable) acquireRowLockLocked(c *lockContext) error {
	if c.opts.Policy == pb.WaitPolicy_FastFail && c.opts.ExactRows {
		if err := l.validateFastFailRowsLocked(c); err != nil {
			return err
		}
	}
	n := len(c.rows)
	for idx := c.offset; idx < n; idx++ {
		row := c.rows[idx]

		key, lock, ok := l.mu.store.Seek(row)
		if ok &&
			(bytes.Equal(key, row) ||
				lock.isLockRangeEnd()) {
			hold, newHolder, err := lock.tryHold(
				l.logger,
				c,
				func() error {
					recordKey := l.recordKeyForLockLocked(key, lock)
					return c.txn.addLocks(
						l.bind.Group,
						l.bind,
						[][]byte{recordKey}, nil,
						l.logger, true, c.opts.ExactRows,
					)
				},
			)
			if err != nil {
				if errors.Is(err, errEmptyLock) {
					// A failed waiter cleanup may leave an empty entry in the
					// ordered store. Remove it and retry this row against the
					// next entry instead of waiting on or panicking on stale state.
					l.deleteEmptyLockLocked(key, lock)
					idx--
					continue
				}
				return err
			}
			if hold {
				if c.w != nil {
					l.removeOwnerLocalWaitEdgeLocked(c.w)
					c.w = nil
				}
				// tryHold admits an upgrade only for the sole remaining reader.
				// Persist that change without charging a second grant. A read
				// by an exclusive holder must never downgrade the stored mode.
				if newHolder || c.opts.Mode == pb.LockMode_Exclusive {
					if updated, changed := lock.setMode(c.opts.Mode); changed {
						lock = updated
						l.mu.store.Add(key, updated)
						// Range lock is stored as two entries (start + end) with
						// independent Lock.value bytes. When we update the mode on
						// one end we must also update the paired entry so that
						// subsequent isLockModeAllowed checks on either key see the
						// correct mode.
						l.setModePairedRangeLock(key, updated, c.opts.Mode)
					}
				}
				if newHolder {
					c.result.NewLockAdd = true
				}
				c.result.SharedRow = n == 1 && c.opts.Mode == pb.LockMode_Shared &&
					lock.isShared() && lock.isLockRow() && bytes.Equal(key, row)
				continue
			}

			// need wait for prev txn closed"
			if c.w == nil {
				c.w = acquireWaiter(c.waitTxn, "acquireRowLockLocked", l.logger)
			}

			c.offset = idx
			return l.handleLockConflictLocked(c, key, lock)
		}
		err := l.addRowLockLocked(c, row)
		if err != nil {
			return err
		}

		c.result.SharedRow = n == 1 && c.opts.Mode == pb.LockMode_Shared
		// lock added, need create new waiter next time
		c.w = nil
	}

	c.offset = 0
	c.lockedTS = l.mu.tableCommittedAt
	return nil
}

// validateFastFailRowsLocked checks every row under l.mu before mutating the
// store or transaction ledger so a multi-row FastFail conflict leaves zero
// partial row grants, zero waiter allocations, and zero premature upgrades.
func (l *localLockTable) validateFastFailRowsLocked(c *lockContext) error {
	for idx := c.offset; idx < len(c.rows); idx++ {
		row := c.rows[idx]
		for {
			key, lock, ok := l.mu.store.Seek(row)
			if !ok || (!bytes.Equal(key, row) && !lock.isLockRangeEnd()) {
				break
			}
			if lock.isEmpty() {
				l.deleteEmptyLockLocked(key, lock)
				continue
			}
			if lock.holders.contains(c.txn.txnID) {
				if lock.isShared() && c.opts.Mode == pb.LockMode_Exclusive {
					if lock.holders.size() > 1 {
						return ErrLockConflict
					}
					if !lock.isLockRow() {
						return moerr.NewNotSupported(c.ctx, "NOWAIT cannot upgrade a covering shared range lock for a point row")
					}
				}
				break
			}
			if c.opts.ExactRows && !lock.isLockRow() {
				return ErrLockConflict
			}
			if !lock.canHold(c) {
				return ErrLockConflict
			}
			break
		}
	}
	return nil
}

func (l *localLockTable) acquireRangeLockLocked(c *lockContext) error {
	n := len(c.rows)
	for i := c.offset; i < n; i += 2 {
		start := c.rows[i]
		end := c.rows[i+1]
		if bytes.Compare(start, end) >= 0 {
			panic(fmt.Sprintf("lock error: start[%v] is greater than end[%v]",
				start, end))
		}

		logLocalLockRange(l.logger, c.txn, l.bind.Table, start, end, c.opts.Mode)
		conflict, conflictWith, err := l.addRangeLockLocked(c, start, end)
		if err != nil {
			return err
		}
		if len(conflict) > 0 {
			if c.opts.Policy == pb.WaitPolicy_FastFail {
				return ErrLockConflict
			}
			if c.w == nil {
				c.w = acquireWaiter(c.waitTxn, "acquireRangeLockLocked", l.logger)
			}

			c.offset = i
			return l.handleLockConflictLocked(c, conflict, conflictWith)
		}

		// lock added, need create new waiter next time
		c.w = nil
	}
	c.offset = 0
	c.lockedTS = l.mu.tableCommittedAt
	return nil
}

func (l *localLockTable) addRowLockLocked(
	c *lockContext,
	row []byte) error {
	lock := newRowLock(l.logger, c)

	// new lock added, use last committed ts to update keys last commit ts.
	lock.waiters.resetCommittedAt(l.mu.tableCommittedAt)

	// we must first add the lock to txn to ensure that the
	// lock can be read when the deadlock is detected.
	err := c.txn.addLocks(l.bind.Group, l.bind, [][]byte{row}, nil, l.logger, true, c.opts.ExactRows)
	if err != nil {
		return err
	}
	c.result.NewLockAdd = true
	l.mu.store.Add(row, lock)
	return nil
}

func (l *localLockTable) handleLockConflictLocked(
	c *lockContext,
	key []byte,
	conflictWith Lock,
) error {
	if c.opts.Policy == pb.WaitPolicy_FastFail {
		return ErrLockConflict
	}
	if !c.lockWaitDeadline.IsZero() && !time.Now().Before(c.lockWaitDeadline) {
		return c.getLockWaitTimeoutErr()
	}
	if l.detectOwnerLocalDeadlockLocked(c, conflictWith) {
		return ErrDeadLockDetected
	}

	if c.opts.Granularity == pb.Granularity_Range {
		l.closeRangeWaiterLocked(c, c.w, false)
	}

	// A generation distinguishes requeues by the same transaction, including
	// waits on different rows of the same holder. It is included in wait graph
	// snapshots so a later detector pass can revalidate this exact edge.
	c.w.waitGeneration.Store(nextWaitGeneration.Add(1))
	c.w.conflictKey.Store(&key)
	c.w.lt.Store(l)
	c.w.lockWaitMode = c.opts.Mode
	c.w.waitFor = c.w.waitFor[:0]
	c.w.holderOrigin = ""
	single := c.opts.Granularity == pb.Granularity_Row && c.opts.Mode == pb.LockMode_Exclusive &&
		conflictWith.isLockRow() && !conflictWith.isShared() && conflictWith.holders.size() == 1 && !c.opts.proxyShared
	for _, txn := range conflictWith.holders.txns {
		if !bytes.Equal(txn.TxnID, c.txn.txnID) {
			c.w.waitFor = append(c.w.waitFor, txn.TxnID)
			if single {
				c.w.holderOrigin = txn.CreatedOn
			}
		}
	}
	c.result.ConflictKey = key
	if len(c.w.waitFor) > 0 {
		c.result.ConflictTxn = c.w.waitFor[0]
	}
	c.result.Waiters = uint32(conflictWith.waiters.size())
	conflictWith.waiters.iter(func(w *waiter) bool {
		c.result.PrevWaiter = w.txn.TxnID
		return true
	})

	resource.ObserveLocalLockConflict(c.ctx, c.w.waitFor)
	conflictWith.addWaiter(l.logger, c.w)
	// Set waiter to blocking before adding to events.mu.blockedWaiters so
	// waiter_events.check() won't remove it (check removes only non-blocking).
	c.txn.setBlocked(c.w, l.logger)
	c.w.prompt = promptCheck{grants: conflictWith.holders.watchGrants()}
	l.addOwnerLocalWaitEdgeLocked(c, conflictWith)
	l.events.add(c)

	// find conflict, and wait prev txn completed, and a new
	// waiter added, we need to active deadlock check.
	logLocalLockWaitOn(l.logger, c.txn, l.bind.Table, c.w, key, conflictWith)

	c.rangeLastWaitKey = key
	return nil
}

func (l *localLockTable) closeRangeWaiterLocked(
	c *lockContext,
	w *waiter,
	allowMissing bool,
) {
	if len(c.rangeLastWaitKey) == 0 {
		return
	}

	v, ok := l.mu.store.Get(c.rangeLastWaitKey)
	if ok {
		removed, empty := v.removeWaiter(w, l.logger)
		if removed {
			l.removeOwnerLocalWaitEdgeLocked(w)
			l.removeInactiveOwnerLocalWaitEdgesLocked(v)
			if empty {
				l.deleteEmptyLockLocked(c.rangeLastWaitKey, v)
			}
			c.rangeLastWaitKey = nil
			return
		}
	}
	if allowMissing && !ok {
		// Range unlock notifies all waiters and removes both range entries.
		// A notified waiter that then fails final admission therefore has no
		// queue entry left to detach; only its txn/event references remain.
		l.removeOwnerLocalWaitEdgeLocked(w)
		c.rangeLastWaitKey = nil
		return
	}

	l.logger.Error("missing range last wait key when moving waiter to next conflict",
		zap.Uint64("table", l.bind.Table),
		zap.String("txn", c.txn.txnKey),
		zap.Binary("last-wait-key", c.rangeLastWaitKey),
		zap.Bool("last-wait-key-exists", ok))

	type emptyLock struct {
		key  []byte
		lock Lock
	}
	var emptyLocks []emptyLock
	l.mu.store.Iter(func(key []byte, lock Lock) bool {
		removed, empty := lock.removeWaiter(w, l.logger)
		if removed {
			l.removeOwnerLocalWaitEdgeLocked(w)
			l.removeInactiveOwnerLocalWaitEdgesLocked(lock)
		}
		if removed && empty {
			emptyLocks = append(emptyLocks, emptyLock{
				key:  append([]byte(nil), key...),
				lock: lock,
			})
		}
		return true
	})
	for _, empty := range emptyLocks {
		l.deleteEmptyLockLocked(empty.key, empty.lock)
	}
	c.rangeLastWaitKey = nil
}

// deleteEmptyLockLocked removes the store ownership of an empty lock and
// returns its pooled state exactly once. Range endpoints are two Lock values
// backed by the same holders and waiter queue, so both entries must disappear
// before the shared state can be released.
func (l *localLockTable) deleteEmptyLockLocked(key []byte, lock Lock) {
	// closeRangeWaiterLocked first collects Lock values and then processes them
	// after the scan.  A previous endpoint may already have removed this key
	// (and returned its holders/waiters to the pools), or a new lock may have
	// replaced it.  Re-read the store before touching any backing state so an
	// old snapshot can never inspect or release a pooled object owned elsewhere.
	current, ok := l.mu.store.Get(key)
	if !ok || current.value != lock.value ||
		current.createAt != lock.createAt ||
		!sameRangeLockState(current, lock) {
		return
	}
	lock = current

	if !lock.isEmpty() {
		return
	}
	if lock.isLockRow() ||
		(!lock.isLockRangeStart() && !lock.isLockRangeEnd()) {
		// The second form covers stale/legacy singleton entries without a
		// granularity bit. They have no paired store ownership.
		l.mu.store.Delete(key)
		lock.release()
		return
	}

	pairedKey, pairedLock, structuralPair := l.findStructuralRangePair(key, lock)
	if !structuralPair {
		// The endpoint is an orphan. A complete range that starts/ends between
		// this entry and the nearest opposite endpoint must not be adopted.
		l.logger.Error("missing paired empty range lock during waiter cleanup",
			zap.Uint64("table", l.bind.Table),
			zap.Binary("key", key))
		l.mu.store.Delete(key)
		l.releaseLockStatesIfUnreferencedLocked(lock)
		return
	}

	if sameRangeLockState(lock, pairedLock) {
		l.mu.store.Delete(key)
		l.mu.store.Delete(pairedKey)
		lock.release()
		return
	}

	// The first endpoint in the structural direction is the only endpoint
	// that can belong to this range. If its state was replaced while the
	// counterpart survived, restore the empty endpoint from that counterpart
	// instead of leaving a live range-end without a range-start. A later range
	// start/end or an enclosing earlier range would have made structuralPair
	// false above, so this cannot splice another complete range into the stale
	// one.
	l.logger.Error("rebuilding mismatched range endpoint during waiter cleanup",
		zap.Uint64("table", l.bind.Table),
		zap.Binary("key", key),
		zap.Binary("paired-key", pairedKey))
	if !pairedLock.isEmpty() {
		repaired := pairedLock
		repaired.value &^= flagLockRangeStart | flagLockRangeEnd
		if lock.isLockRangeStart() {
			repaired.value |= flagLockRangeStart
		} else {
			repaired.value |= flagLockRangeEnd
		}
		l.mu.store.Add(key, repaired)
		l.releaseLockStatesIfUnreferencedLocked(lock)
		return
	}

	// Both structurally paired endpoints are stale but no longer share state.
	// Remove and release both states, unless another store entry still refers
	// to one of their backing pools.
	l.mu.store.Delete(key)
	l.mu.store.Delete(pairedKey)
	l.releaseLockStatesIfUnreferencedLocked(lock, pairedLock)
}

// releaseLockStatesIfUnreferencedLocked returns abandoned lock states to their
// pools only when no other store entry still points at either backing object.
// A malformed range can share just one of holders/waiters with another entry;
// retaining that state is safer than returning a live pool object twice.
func (l *localLockTable) releaseLockStatesIfUnreferencedLocked(locks ...Lock) {
	for i, lock := range locks {
		if lock.holders == nil || lock.waiters == nil {
			continue
		}

		// Do not release the same state twice, and do not release a partially
		// shared state because one pool object may still be live elsewhere.
		shared := false
		for j := range locks[:i] {
			if locks[j].holders == lock.holders || locks[j].waiters == lock.waiters {
				shared = true
				break
			}
		}
		if shared {
			continue
		}

		referenced := false
		l.mu.store.Iter(func(_ []byte, other Lock) bool {
			if other.holders == lock.holders || other.waiters == lock.waiters {
				referenced = true
				return false
			}
			return true
		})
		if !referenced {
			lock.release()
		}
	}
}

func (l *localLockTable) addRangeLockLocked(
	c *lockContext,
	start, end []byte) ([]byte, Lock, error) {
	originalStart, originalEnd := start, end

	if c.opts.LockOptions.Mode == pb.LockMode_Shared {
		l1, ok1 := l.mu.store.Get(start)
		l2, ok2 := l.mu.store.Get(end)
		if ok1 && ok2 &&
			!l1.isEmpty() && !l2.isEmpty() &&
			l1.isShared() && l2.isShared() &&
			l1.isLockRangeStart() && l2.isLockRangeEnd() {
			addTxnLock := func() error {
				return c.txn.lockAdded(
					l.bind.Group,
					l.bind,
					[][]byte{start, end},
					l.logger,
				)
			}
			hold, newHolder, err := l1.tryHold(l.logger, c, addTxnLock)
			if err != nil {
				return nil, Lock{}, err
			}
			if !hold {
				panic("BUG: must get shared lock")
			}
			hold, _, err = l2.tryHold(l.logger, c, addTxnLock)
			if err != nil {
				return nil, Lock{}, err
			}
			if !hold {
				panic("BUG: must get shared lock")
			}
			if c.w != nil {
				c.w = nil
			}
			if newHolder {
				c.result.NewLockAdd = true
			}
			return nil, Lock{}, nil
		}
	}

	wq := newWaiterQueue()
	wq.init(l.logger)
	mc := newMergeContext(wq)
	defer mc.close()

	var err error
	var conflictWith Lock
	var conflictKey []byte
	var prevStartKey []byte
	rangeStartEncountered := false
	mergedExclusive := false
	// TODO: remove mem allocate.
	upperBounded := nextKey(end, nil)

	for {
		l.mu.store.Range(
			start,
			nil,
			func(key []byte, keyLock Lock) bool {
				// current txn is not holder, maybe conflict
				if !keyLock.holders.contains(c.txn.txnID) {
					if hasConflictWithLock(key, keyLock, end) {
						conflictWith = keyLock
						conflictKey = key
					}
					return false
				}

				// Disjoint row or range-start strictly beyond end cannot overlap [start, end].
				if !hasConflictWithLock(key, keyLock, end) {
					return false
				}

				if keyLock.holders.size() > 1 {
					err = ErrMergeRangeLockNotSupport
					return false
				}

				// merge current txn locks
				if keyLock.isLockRangeStart() {
					prevStartKey = key
					rangeStartEncountered = true
					return bytes.Compare(key, end) < 0
				}
				if rangeStartEncountered &&
					!keyLock.isLockRangeEnd() {
					panic("BUG, missing range end key")
				}

				var merged bool
				start, end, merged = l.mergeRangeLocked(
					start, end,
					prevStartKey,
					key, keyLock,
					mc,
				)
				if merged && !keyLock.isShared() {
					mergedExclusive = true
				}
				prevStartKey = nil
				rangeStartEncountered = false
				return bytes.Compare(key, end) < 0
			})
		if err != nil {
			mc.rollback()
			return nil, Lock{}, err
		}

		if len(conflictKey) > 0 {
			savedMode := c.opts.Mode
			effectiveMode := savedMode
			if mergedExclusive {
				effectiveMode = pb.LockMode_Exclusive
				c.opts.Mode = effectiveMode
			}
			hold, newHolder, holdErr := conflictWith.tryHold(
				l.logger,
				c,
				func() error {
					recordKey := l.recordKeyForLockLocked(conflictKey, conflictWith)
					return c.txn.lockAdded(
						l.bind.Group,
						l.bind,
						[][]byte{recordKey},
						l.logger,
					)
				},
			)
			c.opts.Mode = savedMode
			if holdErr != nil {
				if errors.Is(holdErr, errEmptyLock) {
					// A stale empty range endpoint is not a real conflict. Clean
					// it and restart the merge transaction before rescanning. The
					// first scan may already have moved waiters into mc.to and
					// recorded locks for removal; retaining that state would merge
					// the same waiter twice on the retry.
					mc.restart()
					l.deleteEmptyLockLocked(conflictKey, conflictWith)
					conflictWith = Lock{}
					conflictKey = nil
					start = originalStart
					end = originalEnd
					prevStartKey = nil
					rangeStartEncountered = false
					mergedExclusive = false
					continue
				}
				mc.rollback()
				return nil, Lock{}, holdErr
			}
			if hold {
				if c.w != nil {
					c.w = nil
				}

				// only new holder can added lock into txn.
				// newHolder is false means prev op of txn has already added lock into txn
				if newHolder {
					if updated, changed := conflictWith.setMode(effectiveMode); changed {
						l.mu.store.Add(conflictKey, updated)
						// Range lock is stored as two entries (start + end) with
						// independent Lock.value bytes. Update the paired entry
						// so both ends reflect the correct mode.
						l.setModePairedRangeLock(conflictKey, updated, effectiveMode)
					}
					c.result.NewLockAdd = true
				}
				conflictWith = Lock{}
				conflictKey = nil
				rangeStartEncountered = false
				continue
			}

			mc.rollback()
			return conflictKey, conflictWith, nil
		}

		if rangeStartEncountered {
			key, keyLock, ok := l.mu.store.Seek(upperBounded)
			if !ok {
				panic("BUG, missing range end key")
			}
			var merged bool
			start, end, merged = l.mergeRangeLocked(
				start, end,
				prevStartKey,
				key, keyLock,
				mc,
			)
			if merged && !keyLock.isShared() {
				mergedExclusive = true
			}
		}
		break
	}

	// Admit the replacement before publishing changes to the store or wait queues.
	err = c.txn.addLocks(
		l.bind.Group, l.bind, [][]byte{start, end}, mc.mergedLocks, l.logger, true, false,
	)
	if err != nil {
		mc.rollback()
		return nil, Lock{}, err
	}
	mc.commit(l.mu.store, l.logger)
	startLock, endLock := newRangeLock(l.logger, c)
	if mergedExclusive {
		startLock, _ = startLock.setMode(pb.LockMode_Exclusive)
		endLock, _ = endLock.setMode(pb.LockMode_Exclusive)
	}

	wq.resetCommittedAt(l.mu.tableCommittedAt)
	startLock.waiters = wq
	endLock.waiters = wq

	c.result.NewLockAdd = true

	l.mu.store.Add(start, startLock)
	l.mu.store.Add(end, endLock)

	if n := len(mc.mergedLocks); n > 0 {
		h := c.txn.getHoldLocksLocked(l.bind.Group)
		v, ok := h.tableKeys[l.bind.Table]
		if ok {
			l.logger.Info("range lock merged",
				zap.Uint64("table", l.bind.OriginTable),
				zap.String("txn", c.txn.txnKey),
				zap.Int("merged", n),
				zap.Int("current", v.mustGet().totalLen()),
			)
		}
	}

	return nil, Lock{}, nil
}

// recordKeyForLockLocked returns the releasable key to store in a transaction's
// lock ledger when joining an existing lock. Unlock skips range-start entries
// while awaiting the paired range-end, so a point-on-range or shared-range
// joiner must record the range-end key instead of the range-start key.
func (l *localLockTable) recordKeyForLockLocked(key []byte, lock Lock) []byte {
	if lock.isLockRangeStart() {
		if pairedKey, _, ok := l.findPairedRangeLock(key, lock); ok {
			return pairedKey
		}
	}
	return key
}

func (l *localLockTable) mergeRangeLocked(
	start, end []byte,
	prevStartKey []byte,
	seekKey []byte,
	seekLock Lock,
	mc *mergeContext,
) ([]byte, []byte, bool) {
	// range lock encountered a row lock
	if seekLock.isLockRow() {
		// 5 + [1, 4] => [1, 4] + [5]
		if bytes.Compare(seekKey, end) > 0 {
			return start, end, false
		}

		// [1~4] + [1, 4] => [1, 4]
		mc.mergeLocks([][]byte{seekKey})
		mc.mergeWaiter(seekLock.waiters)
		return start, end, true
	}

	if len(prevStartKey) == 0 {
		prevStartKey = l.mustGetRangeStart(seekKey)
	}

	oldStart, oldEnd := prevStartKey, seekKey

	// no overlap
	if bytes.Compare(oldStart, end) > 0 ||
		bytes.Compare(start, oldEnd) > 0 {
		return start, end, false
	}

	min, max := oldStart, oldEnd
	if bytes.Compare(min, start) > 0 {
		min = start
	}
	if bytes.Compare(max, end) < 0 {
		max = end
	}

	mc.mergeLocks([][]byte{oldStart, oldEnd})
	mc.mergeWaiter(seekLock.waiters)
	return min, max, true
}

func (l *localLockTable) mustGetRangeStart(endKey []byte) []byte {
	v, _, ok := l.mu.store.Prev(endKey)
	if !ok {
		panic("missing start key")
	}
	return v
}

// setModePairedRangeLock updates the mode of the paired range lock entry.
// A range lock is stored as two entries (range-start and range-end) with
// independent Lock.value bytes. When setMode updates one end, this helper
// finds and updates the other end so both entries have a consistent mode.
// It is a no-op for row locks.
// setModePairedRangeLock updates the paired range lock entry's mode to keep
// both ends consistent. For range-end it scans backward to find range-start;
// for range-start it scans forward to find range-end.
func (l *localLockTable) setModePairedRangeLock(key []byte, lock Lock, mode pb.LockMode) {
	if lock.isLockRow() {
		return
	}
	pairedKey, pairedLock, ok := l.findPairedRangeLock(key, lock)
	if !ok {
		return
	}
	if updated, changed := pairedLock.setMode(mode); changed {
		l.mu.store.Add(pairedKey, updated)
	}
}

// findPairedRangeLock locates the other end of a range lock pair. Between
// range-start and range-end there may be interleaved row locks from other
// transactions, so we scan past rows but stop at the first range endpoint.
// The first endpoint is important: scanning past another range can attach an
// orphan endpoint to an unrelated live range.
func (l *localLockTable) findPairedRangeLock(key []byte, lock Lock) ([]byte, Lock, bool) {
	pairedKey, pairedLock, ok := l.findStructuralRangePair(key, lock)
	if !ok || !sameRangeLockState(lock, pairedLock) {
		return nil, Lock{}, false
	}
	return pairedKey, pairedLock, true
}

// findStructuralRangePair returns the first range endpoint in the direction
// where this endpoint can be paired, while using backing identity to reject
// an endpoint already owned by another complete range. A same-direction
// endpoint means the first opposite endpoint belongs to a different range, so
// the pair is ambiguous and false is returned. Row locks may be interleaved
// and are ignored.
func (l *localLockTable) findStructuralRangePair(
	key []byte,
	lock Lock) ([]byte, Lock, bool) {
	if lock.isLockRangeEnd() {
		cur := key
		for {
			prevKey, prevLock, ok := l.mu.store.Prev(cur)
			if !ok {
				return nil, Lock{}, false
			}
			if prevLock.isLockRangeStart() {
				if l.hasFollowingRangePairLocked(key, prevLock) {
					return nil, Lock{}, false
				}
				return prevKey, prevLock, true
			}
			if prevLock.isLockRangeEnd() {
				return nil, Lock{}, false
			}
			cur = prevKey
		}
	}

	// A range-start inside a complete range is an orphan, not the start of a
	// pair with that range's end. Ignore interleaved rows and orphan range-ends;
	// stop at an end only after its matching predecessor start proves that it
	// closes a complete earlier range.
	cur := key
	for {
		prevKey, prevLock, ok := l.mu.store.Prev(cur)
		if !ok {
			break
		}
		if prevLock.isLockRangeStart() {
			return nil, Lock{}, false
		}
		if prevLock.isLockRangeEnd() {
			// Skip an orphan range-end. A matching predecessor start means
			// this is a complete earlier range and bounds the search; an
			// unmatched end must not hide the start of an enclosing range.
			if l.hasPrecedingRangePairLocked(prevKey, prevLock, nil) {
				break
			}
			cur = prevKey
			continue
		}
		cur = prevKey
	}

	var pairedKey []byte
	var pairedLock Lock
	var found bool
	l.mu.store.Range(
		nextKey(key, nil),
		nil,
		func(k []byte, v Lock) bool {
			if v.isLockRangeEnd() {
				// Do not use an enclosing range-end as this start's
				// counterpart. The current start is allowed to be the
				// candidate's own matching start; any earlier matching start
				// proves that the candidate end already belongs to another
				// range, possibly across orphan endpoints.
				if l.hasPrecedingRangePairLocked(k, v, key) {
					return false
				}
				pairedKey, pairedLock, found = k, v, true
				return false
			}
			if v.isLockRangeStart() {
				return false
			}
			return true
		},
	)
	return pairedKey, pairedLock, found
}

// hasPrecedingRangePairLocked reports whether an end already has a matching
// range-start before endKey. excludeStartKey is the endpoint currently being
// repaired; it may be the legitimate matching start for the candidate end.
// Row locks and orphan endpoints are ignored while looking for a matching
// backing state.
func (l *localLockTable) hasPrecedingRangePairLocked(
	endKey []byte,
	end Lock,
	excludeStartKey []byte,
) bool {
	paired := false
	l.mu.store.Range(
		nil,
		endKey,
		func(key []byte, lock Lock) bool {
			if lock.isLockRangeStart() &&
				!bytes.Equal(key, excludeStartKey) &&
				sameRangeLockState(lock, end) {
				paired = true
				return false
			}
			return true
		},
	)
	return paired
}

// hasFollowingRangePairLocked reports whether a predecessor range-start is
// already paired with a later range-end. Row locks and orphan endpoints may
// be interleaved. Match the backing state rather than stopping at another
// range-start: an orphan start can sit inside a live range, and a matching
// end after it still proves that the predecessor already has a complete pair.
func (l *localLockTable) hasFollowingRangePairLocked(
	key []byte,
	start Lock) bool {
	paired := false
	l.mu.store.Range(
		nextKey(key, nil),
		nil,
		func(_ []byte, lock Lock) bool {
			if lock.isLockRangeEnd() {
				if sameRangeLockState(start, lock) {
					paired = true
					return false
				}
				// A mismatched end can be another orphan. It does not
				// establish a pair, so continue looking for the predecessor's
				// matching end before the next range-start boundary.
			}
			return true
		},
	)
	return paired
}

func sameRangeLockState(left, right Lock) bool {
	return left.holders == right.holders && left.waiters == right.waiters
}

func nextKey(src, dst []byte) []byte {
	dst = append(dst, src...)
	dst = append(dst, 0)
	return dst
}

var (
	mergePool = sync.Pool{
		New: func() any {
			return &mergeContext{
				mergedLocks: make(map[string]struct{}, 8),
			}
		},
	}
)

type mergeContext struct {
	to            waiterQueue
	mergedWaiters []waiterQueue
	mergedLocks   map[string]struct{}
}

func newMergeContext(to waiterQueue) *mergeContext {
	c := mergePool.Get().(*mergeContext)
	c.to = to
	c.to.beginChange()
	return c
}

// restart discards a failed merge attempt and starts a fresh change on the
// same destination queue. A range scan can discover and merge several locks
// before it reaches a stale empty conflict; those speculative waiters and lock
// keys must not survive the retry.
func (c *mergeContext) restart() {
	c.to.rollbackChange()
	for k := range c.mergedLocks {
		delete(c.mergedLocks, k)
	}
	clear(c.mergedWaiters)
	c.mergedWaiters = c.mergedWaiters[:0]
	c.to.beginChange()
}

func (c *mergeContext) close() {
	for k := range c.mergedLocks {
		delete(c.mergedLocks, k)
	}
	c.to = nil
	clear(c.mergedWaiters)
	c.mergedWaiters = c.mergedWaiters[:0]
	mergePool.Put(c)
}

func (c *mergeContext) mergeWaiter(from waiterQueue) {
	from.moveTo(c.to)
	c.mergedWaiters = append(c.mergedWaiters, from)
}

func (c *mergeContext) mergeLocks(locks [][]byte) {
	for _, v := range locks {
		c.mergedLocks[util.UnsafeBytesToString(v)] = struct{}{}
	}
}

func (c *mergeContext) commit(
	s LockStorage,
	logger *log.MOLogger,
) {
	for k := range c.mergedLocks {
		s.Delete(util.UnsafeStringToBytes(k))
	}

	for _, q := range c.mergedWaiters {
		// release ref in merged waiters. The ref is moved to c.to.
		q.iter(func(w *waiter) bool {
			w.unref("mergeContext commit", logger)
			return true
		})
		q.reset()
	}
	c.to.commitChange()
}

func (c *mergeContext) rollback() {
	c.to.rollbackChange()
}

func hasConflictWithLock(
	key []byte,
	lock Lock,
	end []byte) bool {
	if lock.isLockRow() {
		// row lock, start <= key <= end
		return bytes.Compare(key, end) <= 0
	}
	if lock.isLockRangeStart() {
		// range start lock, [1, 4] + [2, any]
		return bytes.Compare(key, end) <= 0
	}
	// range end lock, always conflict
	return true
}
