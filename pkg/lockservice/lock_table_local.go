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
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"sort"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"go.uber.org/zap"
)

const (
	eventsWorkers = 4
)

var errCoarseningInvalidated = moerr.NewInternalErrorNoCtx("lock coarsening invalidated")

// a localLockTable instance manages the locks on a table
type localLockTable struct {
	idleSweeps

	bind      pb.LockTable
	clock     clock.Clock
	events    *waiterEvents
	txnHolder activeTxnHolder
	logger    *log.MOLogger

	mu struct {
		sync.RWMutex
		closed            bool
		store             LockStorage
		tableCommittedAt  timestamp.Timestamp
		tableDefChangedAt *timestamp.Timestamp
		ownerLocalWaits   map[ownerLocalTxnKey][]ownerLocalWaitEdge
	}

	options struct {
		beforeCloseFirstWaiter func(c *lockContext)
		beforeWait             func(c *lockContext) func()
		afterWait              func(c *lockContext) func()
		beforeHandoffCommit    func()
	}
}

func newLocalLockTable(
	bind pb.LockTable,
	events *waiterEvents,
	clock clock.Clock,
	txnHolder activeTxnHolder,
	logger *log.MOLogger,
) lockTable {
	l := &localLockTable{
		bind:      bind,
		clock:     clock,
		events:    events,
		txnHolder: txnHolder,
		logger:    logger,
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
			// Acquisition can consume the previous waiter and create another at
			// the same request position. Retire ownership by identity, including
			// when admission at the next conflict returns an error.
			if old != nil && old != c.w {
				old.disableNotify()
				old.close("doLock, previous waiter consumed", l.logger)
				old = nil
			}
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
			// no waiter, all locks are added
			if c.w == nil {
				v2.TxnAcquireLockWaitDurationHistogram.Observe(time.Since(c.createAt).Seconds())
				logLocalLockAdded(l.logger, c.txn, l.bind.Table, c.rows, c.opts)
				if c.result.Timestamp.IsEmpty() {
					c.result.Timestamp = c.lockedTS
				}
				c.done(nil)
				return
			}

			// The new dependency is now visible without the physical lock-table
			// mutex. Check it promptly; the periodic checker remains the fallback
			// when detector admission is busy or traversal is transiently blocked.
			_ = l.events.addToDeadlockCheck(c.w)

			// we handle remote lock on current rpc io read goroutine, so we can not wait here, otherwise
			// the rpc will be blocked.
			if c.opts.async {
				return
			}
		}

		// txn is locked by service.lock or service_remote.lock. We must unlock here. And lock again after
		// wait result. Because during wait, deadlock detection may be triggered, and need call txn.fetchWhoWaitingMe,
		// or other concurrent txn method.
		oldTxnID := c.txn.txnID
		oldTxnGeneration := c.txn.generation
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

		logLocalLockWaitOnResult(l.logger, c.txn, table, c.rows[c.offset], c.opts, c.w, v)

		// txn closed between Unlock and get Lock again
		e := v.err
		if oldTxnGeneration != c.txn.generation ||
			!bytes.Equal(c.w.txn.TxnID, oldTxnID) {
			e = ErrTxnNotFound
		} else if terminalErr := c.txn.terminalLockErrorLocked(oldTxnID); terminalErr != nil {
			e = terminalErr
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

		// The completed generation no longer owns a transaction wait. A retry
		// may register the same waiter again under this transaction mutex.
		c.txn.clearBlocked(c.w, l.logger)
		c.w.resetWait(l.logger)
		c.result.Timestamp = v.ts
		c.result.HasConflict = true
		c.result.TableDefChanged = v.defChanged
		if !c.result.HasPrevCommit {
			c.result.HasPrevCommit = !v.ts.IsEmpty()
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

	if key := w.conflictKey.Load(); key != nil {
		if c.opts.Granularity == pb.Granularity_Row &&
			l.options.beforeCloseFirstWaiter != nil {
			l.options.beforeCloseFirstWaiter(c)
		}

		l.mu.Lock()
		switch c.opts.Granularity {
		case pb.Granularity_Row:
			l.removeRowWaiterLocked(w, *key, nil)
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

// removeRowWaiterLocked locates the committed queue for a prior row admission.
// A range merge can replace the old key with a covering range. Its two endpoints
// share a queue, and releasing the range detaches all entries. Never unlink from
// keep: re-admission to that queue must preserve the original position.
func (l *localLockTable) removeRowWaiterLocked(w *waiter, previousKey []byte, keep waiterQueue) {
	key, lock, ok := l.mu.store.Seek(previousKey)
	if !ok || (!bytes.Equal(key, previousKey) && !lock.isLockRangeEnd()) || lock.waiters == keep {
		return
	}
	removed, empty := lock.removeWaiter(w, l.logger)
	if !removed {
		return
	}
	if empty {
		l.deleteEmptyLockLocked(key, lock)
	} else {
		l.removeInactiveOwnerLocalWaitEdgesLocked(lock)
	}
}

func (l *localLockTable) unlock(
	txn *activeTxn,
	ls *cowSlice,
	commitTS timestamp.Timestamp,
	mutations ...pb.ExtraMutation) {
	if len(mutations) == 0 {
		start := time.Now()
		defer func() {
			v2.TxnUnlockBtreeTotalDurationHistogram.Observe(time.Since(start).Seconds())
		}()
		l.unlockWithoutMutations(txn, ls, commitTS, start)
		return
	}
	_ = l.unlockWithContext(
		context.Background(),
		txn,
		ls,
		commitTS,
		mutations...,
	)
}

func (l *localLockTable) unlockWithoutMutations(
	txn *activeTxn,
	ls *cowSlice,
	commitTS timestamp.Timestamp,
	start time.Time,
) error {
	logUnlockTableOnLocal(l.logger, txn, l.bind)
	locks := ls.slice()
	defer locks.unref()
	b, ok := txn.getHoldLocksLocked(l.bind.Group).tableBinds[l.bind.Table]
	if !ok {
		panic("BUG: missing bind")
	}
	l.mu.Lock()
	v2.TxnUnlockBtreeGetLockDurationHistogram.Observe(time.Since(start).Seconds())
	defer l.mu.Unlock()
	if l.mu.closed {
		return nil
	}
	l.unlockLocksLocked(txn, locks, commitTS, b)
	return nil
}

func (l *localLockTable) unlockWithContext(
	ctx context.Context,
	txn *activeTxn,
	ls *cowSlice,
	commitTS timestamp.Timestamp,
	mutations ...pb.ExtraMutation,
) error {
	start := time.Now()
	defer func() {
		v2.TxnUnlockBtreeTotalDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	if err := ctx.Err(); err != nil {
		return err
	}
	if len(mutations) == 0 {
		l.unlockWithoutMutations(txn, ls, commitTS, start)
		return nil
	}

	logUnlockTableOnLocal(
		l.logger,
		txn,
		l.bind,
	)

	locks := ls.slice()
	defer locks.unref()
	b, ok := txn.getHoldLocksLocked(l.bind.Group).tableBinds[l.bind.Table]
	if !ok {
		panic("BUG: missing bind")
	}

	mutationByKey := make(map[string]int, len(mutations))
	for idx := range mutations {
		key := string(mutations[idx].Key)
		if _, ok := mutationByKey[key]; !ok {
			// Preserve first-mutation-wins for duplicate logical keys.
			mutationByKey[key] = idx
		}
	}

	// A proxy names logical rows, while this owner may have merged those rows
	// into one physical range. Resolve mutations to complete cleanup units;
	// several keys in one unit can nominate different replacement holders.
	type handoffUnit struct {
		keys [][]byte
		lock Lock
		skip bool
	}
	type handoffSpec struct {
		unit      *handoffUnit
		replaceTo []byte
		needsAdd  bool
	}
	var handoffs []handoffSpec
	units := make(map[string]*handoffUnit)
	destinations := make(map[*handoffUnit]map[string]struct{})
	var cleanupMutations map[string]bool
	getMutation := func(key []byte) (skip, conditional bool) {
		if skip, conditional = cleanupMutations[util.UnsafeBytesToString(key)]; conditional {
			return
		}
		if idx, ok := mutationByKey[util.UnsafeBytesToString(key)]; ok {
			return mutations[idx].Skip, true
		}
		return false, false
	}
	resolveUnit := func(key []byte) ([][]byte, Lock, error) {
		foundKey, lock, ok := l.mu.store.Seek(key)
		if !ok {
			return nil, Lock{}, nil
		}
		if lock.isLockRow() {
			if !bytes.Equal(foundKey, key) {
				return nil, Lock{}, nil
			}
			return [][]byte{foundKey}, lock, nil
		}
		if lock.isLockRangeStart() && !bytes.Equal(foundKey, key) {
			return nil, Lock{}, nil
		}
		pairedKey, _, paired := l.findPairedRangeLock(foundKey, lock)
		if !paired {
			return nil, Lock{}, moerr.NewInvalidStateNoCtx("missing paired range lock during proxy handoff")
		}
		if lock.isLockRangeStart() {
			return [][]byte{foundKey, pairedKey}, lock, nil
		}
		if bytes.Compare(key, pairedKey) < 0 {
			return nil, Lock{}, nil
		}
		return [][]byte{pairedKey, foundKey}, lock, nil
	}
	var sourceKeys map[string]struct{}
	l.mu.Lock()
	v2.TxnUnlockBtreeGetLockDurationHistogram.Observe(time.Since(start).Seconds())
	if l.mu.closed {
		l.mu.Unlock()
		return nil
	}
	for idx, mutation := range mutations {
		if mutationByKey[string(mutation.Key)] != idx {
			continue
		}
		// Ordinary proxy cleanup names exact rows and has no ownership to
		// transfer. Keep its conditional marker without grouping or cloning
		// keys. Logical rows inside a physical range still need normalization.
		if mutation.Skip || len(mutation.ReplaceTo) == 0 {
			if lock, ok := l.mu.store.Get(mutation.Key); ok && lock.isLockRow() {
				continue
			}
		}
		keys, lock, err := resolveUnit(mutation.Key)
		if err != nil {
			l.mu.Unlock()
			return err
		}
		if len(keys) == 0 {
			continue
		}
		if sourceKeys == nil {
			sourceKeys = make(map[string]struct{}, locks.len())
			locks.iter(func(key []byte) bool {
				sourceKeys[string(key)] = struct{}{}
				return true
			})
		}
		tracked := false
		for _, key := range keys {
			if _, ok := sourceKeys[util.UnsafeBytesToString(key)]; ok {
				tracked = true
				break
			}
		}
		if !tracked {
			continue
		}
		canonical := string(keys[len(keys)-1])
		unit := units[canonical]
		if unit == nil {
			unit = &handoffUnit{keys: make([][]byte, len(keys)), lock: lock, skip: true}
			for i, key := range keys {
				unit.keys[i] = bytes.Clone(key)
			}
			units[canonical] = unit
		}
		unit.skip = unit.skip && mutation.Skip
		if mutation.Skip || len(mutation.ReplaceTo) == 0 || !lock.holders.contains(txn.txnID) {
			continue
		}
		if destinations[unit] == nil {
			destinations[unit] = make(map[string]struct{})
		}
		destination := string(mutation.ReplaceTo)
		if _, duplicate := destinations[unit][destination]; duplicate {
			continue
		}
		destinations[unit][destination] = struct{}{}
		handoffs = append(handoffs, handoffSpec{
			unit:      unit,
			replaceTo: bytes.Clone(mutation.ReplaceTo),
			needsAdd:  !lock.holders.contains(mutation.ReplaceTo),
		})
	}
	for _, unit := range units {
		if cleanupMutations == nil {
			cleanupMutations = make(map[string]bool)
		}
		for _, key := range unit.keys {
			cleanupMutations[string(key)] = unit.skip
		}
	}
	if len(handoffs) == 0 {
		if err := ctx.Err(); err != nil {
			l.mu.Unlock()
			return err
		}
		l.unlockLocksWithMutationsLocked(txn, locks, commitTS, b, getMutation)
		l.mu.Unlock()
		return nil
	}
	l.mu.Unlock()

	type replacementUpdate struct {
		txn           *activeTxn
		generation    uint64
		keys          [][]byte
		existingUnits []*handoffUnit
		prepared      *preparedTxnLocks
		created       bool
	}
	var replacementsByID map[string]*replacementUpdate
	if len(handoffs) > 0 {
		replacementsByID = make(map[string]*replacementUpdate)
	}
	for idx := range handoffs {
		h := &handoffs[idx]
		if bytes.Equal(h.replaceTo, txn.txnID) {
			return moerr.NewInternalErrorNoCtx(
				"proxy handoff cannot replace a transaction with itself")
		}
		key := string(h.replaceTo)
		update := replacementsByID[key]
		if update == nil {
			update = &replacementUpdate{}
			replacementsByID[key] = update
		}
		// An existing replacement holder still needs its transaction mutex held
		// through physical publication. Otherwise it can finish after discovery
		// and the handoff can resurrect its holder without a live ledger.
		if h.needsAdd {
			update.keys = append(update.keys, h.unit.keys...)
		} else {
			update.existingUnits = append(update.existingUnits, h.unit)
		}
	}

	replacementIDs := make([]string, 0, len(replacementsByID))
	for txnID := range replacementsByID {
		replacementIDs = append(replacementIDs, txnID)
	}
	sort.Strings(replacementIDs)
	lockedReplacements := make([]*activeTxn, 0, len(replacementIDs))
	handoffCommitted := false
	defer func() {
		if !handoffCommitted {
			for _, txnID := range replacementIDs {
				update := replacementsByID[txnID]
				if update.created && l.txnHolder.deleteActiveTxnIf(
					[]byte(txnID), update.txn) {
					// Keep the pooled generation behind its still-held mutex. Any
					// Lock handler that fetched this pointer before deletion must
					// observe the reset identity after the deferred Unlock below.
					l.txnHolder.freeActiveTxn(update.txn)
				}
			}
		}
		for idx := len(lockedReplacements) - 1; idx >= 0; idx-- {
			lockedReplacements[idx].Unlock()
		}
	}()
	for _, txnID := range replacementIDs {
		update := replacementsByID[txnID]
		update.txn, update.created, update.generation =
			l.txnHolder.getActiveTxnWithCreated(
				[]byte(txnID),
				len(update.keys) > 0,
				txn.remoteService,
			)
		if update.txn == nil {
			return ErrTxnNotFound
		}
		if !update.created {
			update.txn.Lock()
		}
		lockedReplacements = append(lockedReplacements, update.txn)
		if update.txn.generation != update.generation ||
			!bytes.Equal(update.txn.txnID, []byte(txnID)) {
			return ErrTxnNotFound
		}
		current, currentGeneration := l.txnHolder.getActiveTxnWithGeneration(
			[]byte(txnID), false, "")
		if current != update.txn || currentGeneration != update.generation ||
			update.txn.deadlockFound {
			return ErrTxnNotFound
		}
		if update.txn.bindChanged {
			return ErrLockTableBindChanged
		}
		replacementHolder := update.txn.lockHolders[l.bind.Group]
		replacementTableOpen := replacementHolder != nil &&
			replacementHolder.tableKeys[l.bind.Table] != nil
		if update.txn.closing.Load() && !replacementTableOpen {
			// Closure admission excludes the replacement's table cleanup while this
			// handoff runs. A closing transaction may therefore accept another key
			// only if this table is still in its pending cleanup ledger; otherwise the
			// handoff would resurrect a holder with no future unlock route.
			return ErrTxnNotFound
		}
		if update.txn.remoteService != txn.remoteService {
			return moerr.NewInternalErrorNoCtx(
				"proxy handoff replacement belongs to a different origin service")
		}
		for _, unit := range update.existingUnits {
			complete := true
			for _, key := range unit.keys {
				if !txnLedgerContainsKeyLocked(update.txn, l.bind.Group, l.bind.Table, key) {
					complete = false
					break
				}
			}
			if !complete {
				// Replace endpoint fragments with one ordered pair; appending just
				// a missing start behind an existing end would break unlock order.
				update.keys = append(update.keys, unit.keys...)
			}
		}
		if len(update.keys) == 0 {
			continue
		}
		rewrittenKeys := make(map[string]struct{}, len(update.keys))
		for _, key := range update.keys {
			rewrittenKeys[string(key)] = struct{}{}
		}
		keep := func(key []byte) bool {
			_, rewritten := rewrittenKeys[util.UnsafeBytesToString(key)]
			return !rewritten
		}
		prepared, err := update.txn.prepareLockUpdate(
			l.bind.Group,
			l.bind,
			update.keys,
			// Proxy handoff is used only for compatible Shared holders. Keep
			// the conservative mode here so this table can never be coarsened
			// based on an incomplete owner-side view.
			pb.LockOptions{Mode: pb.LockMode_Shared, Sharding: l.bind.Sharding},
			keep,
			l.logger,
		)
		if err != nil {
			return err
		}
		update.prepared = prepared
		defer prepared.close()
	}

	if l.options.beforeHandoffCommit != nil {
		l.options.beforeHandoffCommit()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.mu.closed {
		return nil
	}
	for idx := range handoffs {
		h := &handoffs[idx]
		keys, lock, err := resolveUnit(h.unit.keys[0])
		unchanged := err == nil && len(keys) == len(h.unit.keys) && sameRangeLockState(lock, h.unit.lock)
		if unchanged {
			for i, key := range keys {
				unchanged = unchanged && bytes.Equal(key, h.unit.keys[i])
			}
		}
		if !unchanged || !lock.holders.contains(txn.txnID) {
			return moerr.NewInternalErrorNoCtx("proxy handoff source changed while bookkeeping was prepared")
		}
		if lock.holders.contains(h.replaceTo) == h.needsAdd {
			return moerr.NewInternalErrorNoCtx("proxy handoff replacement changed while bookkeeping was prepared")
		}
	}
	// Every operation from here to holder replacement is allocation-free and
	// cannot fail. Readers need either the transaction mutex or l.mu, so no
	// observer can see only one ownership surface committed.
	for _, txnID := range replacementIDs {
		if prepared := replacementsByID[txnID].prepared; prepared != nil {
			prepared.commit()
		}
	}
	for idx := range handoffs {
		h := &handoffs[idx]
		if h.needsAdd {
			h.unit.lock.holders.add(pb.WaitTxn{TxnID: h.replaceTo, CreatedOn: txn.remoteService})
		}
	}
	// All replacements now own complete cleanup records and physical holds.
	// The ordinary source pass removes its membership once per physical unit,
	// preserving holder-change notifications and the commit timestamp frontier.
	handoffCommitted = true
	l.unlockLocksWithMutationsLocked(txn, locks, commitTS, b, getMutation)
	return nil
}

// unlockLocksLocked is the mutation-free physical cleanup hot path. Keeping it
// separate avoids carrying handoff callbacks and mutation lookups through every
// ordinary transaction close. The caller holds l.mu.
func (l *localLockTable) unlockLocksLocked(
	txn *activeTxn,
	locks *fixedSlice,
	commitTS timestamp.Timestamp,
	b pb.LockTable,
) {
	var startKey []byte
	tableDefChanged := false
	locks.iter(func(key []byte) bool {
		if lock, ok := l.mu.store.Get(key); ok {
			if lock.isLockRangeStart() {
				startKey = key
				return true
			}

			if !lock.holders.contains(txn.txnID) {
				if b.Changed(l.bind) {
					return true
				}

				l.logger.Fatal("BUG: unlock a lock that is not held by the current txn",
					zap.Bool("row", lock.isLockRow()),
					zap.Int("keys-count", locks.len()),
					zap.String("hold-bind", b.DebugString()),
					zap.String("bind", l.bind.DebugString()),
					waitTxnArrayField("holders", lock.holders.getTxnSlice()),
					txnField(txn))
			}
			if len(startKey) > 0 && !lock.isLockRangeEnd() {
				panic("BUG: missing range end key")
			}

			if lock.isLockTableDefChanged() {
				tableDefChanged = true
			}
			if commitTS.IsEmpty() && lock.isLockTableDefChanged() {
				lock = l.setTableDefChangedLocked(key, lock, false)
			}

			lockCanRemoved := lock.closeTxn(
				txn,
				notifyValue{ts: commitTS})
			l.removeInactiveOwnerLocalWaitEdgesLocked(lock)
			logLockUnlocked(l.logger, txn, key, lock)

			if lockCanRemoved {
				v2.TxnHoldLockDurationHistogram.Observe(time.Since(lock.createAt).Seconds())
				l.mu.store.Delete(key)
				if len(startKey) > 0 {
					l.mu.store.Delete(startKey)
				}
				lock.release()
			}
			startKey = nil
		}
		return true
	})
	l.finishUnlockLocked(commitTS, tableDefChanged)
}

// unlockLocksWithMutationsLocked removes the source transaction's physical
// holders after conditional handoff bookkeeping has committed. The caller
// holds l.mu.
func (l *localLockTable) unlockLocksWithMutationsLocked(
	txn *activeTxn,
	locks *fixedSlice,
	commitTS timestamp.Timestamp,
	b pb.LockTable,
	getMutation func([]byte) (skip, conditional bool),
) {
	var startKey []byte
	tableDefChanged := false
	locks.iter(func(key []byte) bool {
		if lock, ok := l.mu.store.Get(key); ok {
			skip, conditional := getMutation(key)
			// A lost-response retry can find only replacement holders. Apply
			// the same conditional marker to both endpoints and skip the pair
			// without carrying its cursor into a following standalone row.
			if conditional && (skip || !lock.holders.contains(txn.txnID)) {
				if lock.isLockRangeEnd() {
					startKey = nil
				}
				return true
			}

			if lock.isLockRangeStart() {
				startKey = key
				return true
			}

			if !lock.holders.contains(txn.txnID) {
				// 1. txn1 hold key1 on bind version 0
				// 2. txn1 commit success
				// 3. dn restart
				// 4. txn2 hold key1 on bind version 1
				// 5. txn1 unlock.
				if b.Changed(l.bind) {
					return true
				}

				l.logger.Fatal("BUG: unlock a lock that is not held by the current txn",
					zap.Bool("row", lock.isLockRow()),
					zap.Int("keys-count", locks.len()),
					zap.String("hold-bind", b.DebugString()),
					zap.String("bind", l.bind.DebugString()),
					waitTxnArrayField("holders", lock.holders.getTxnSlice()),
					txnField(txn))
			}
			if len(startKey) > 0 && !lock.isLockRangeEnd() {
				panic("BUG: missing range end key")
			}

			if lock.isLockTableDefChanged() {
				tableDefChanged = true
			}
			if commitTS.IsEmpty() && lock.isLockTableDefChanged() {
				// Keep the lock object for its waiters, but end the aborted holder
				// generation before notifying them. This also makes cancellation of
				// the first waiter hand the correct (non-DDL) state to the next one.
				lock = l.setTableDefChangedLocked(key, lock, false)
			}

			lockCanRemoved := lock.closeTxn(
				txn,
				notifyValue{ts: commitTS})
			l.removeInactiveOwnerLocalWaitEdgesLocked(lock)
			logLockUnlocked(l.logger, txn, key, lock)

			if lockCanRemoved {
				v2.TxnHoldLockDurationHistogram.Observe(time.Since(lock.createAt).Seconds())
				l.mu.store.Delete(key)
				if len(startKey) > 0 {
					l.mu.store.Delete(startKey)
				}
				lock.release()
			}
			startKey = nil
		}
		return true
	})
	l.finishUnlockLocked(commitTS, tableDefChanged)
}

func (l *localLockTable) finishUnlockLocked(
	commitTS timestamp.Timestamp,
	tableDefChanged bool,
) {
	if l.mu.tableCommittedAt.Less(commitTS) {
		l.mu.tableCommittedAt = commitTS
	}
	if tableDefChanged && !commitTS.IsEmpty() &&
		(l.mu.tableDefChangedAt == nil || l.mu.tableDefChangedAt.Less(commitTS)) {
		// Treat the retained timestamp as immutable. Lock results can safely share
		// this pointer without a per-lock allocation; a later DDL installs a new
		// timestamp instead of mutating an in-flight result.
		changedAt := commitTS
		l.mu.tableDefChangedAt = &changedAt
	}
}

func txnLedgerContainsKeyLocked(
	txn *activeTxn,
	group uint32,
	table uint64,
	key []byte,
) bool {
	holder := txn.lockHolders[group]
	if holder == nil || holder.tableKeys[table] == nil {
		return false
	}
	keys := holder.tableKeys[table].slice()
	defer keys.unref()
	found := false
	keys.iter(func(current []byte) bool {
		found = bytes.Equal(current, key)
		return !found
	})
	return found
}

// setTableDefChangedLocked updates the stored definition bit and, for range
// locks, its paired endpoint. The returned value is the copy stored at key.
func (l *localLockTable) setTableDefChangedLocked(
	key []byte,
	lock Lock,
	value bool,
) Lock {
	updated, changed := lock.setTableDefChanged(value)
	if !changed {
		return lock
	}
	l.mu.store.Add(key, updated)
	if updated.isLockRow() {
		return updated
	}
	pairedKey, pairedLock, ok := l.findPairedRangeLock(key, updated)
	if ok {
		pairedLock, _ = pairedLock.setTableDefChanged(value)
		l.mu.store.Add(pairedKey, pairedLock)
	}
	return updated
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
	lock, ok := l.getLockByKeyLocked(key)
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
	lock, ok := l.getLockByKeyLocked(key)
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

// getLockByKeyLocked returns either an exact lock entry or the range covering
// key. Origin-side snapshots can intentionally retain an old physical key
// after an indeterminate coarsened RPC; every such key remains inside the
// possible replacement range and must still locate its live waiter queue.
func (l *localLockTable) getLockByKeyLocked(key []byte) (Lock, bool) {
	if lock, ok := l.mu.store.Get(key); ok {
		return lock, true
	}

	endKey, endLock, ok := l.mu.store.Seek(key)
	if !ok || !endLock.isLockRangeEnd() {
		return Lock{}, false
	}
	startKey, startLock, paired := l.findPairedRangeLock(endKey, endLock)
	if !paired ||
		startLock.holders != endLock.holders ||
		startLock.waiters != endLock.waiters ||
		bytes.Compare(startKey, key) > 0 {
		return Lock{}, false
	}
	return endLock, true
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

	// Detach the terminal snapshot under l.mu. Notify outside the mutex so
	// asynchronous waiters can re-enter the table to finish cleanup.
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
		// It was closed after the caller had found it, for example because it was
		// idle. No lock was added, so the caller can retry.
		return ErrLockTableNotFound
	}
	if err := c.ctx.Err(); err != nil {
		return err
	}

	if c.opts.ReuseOwnedRange && (!c.opts.KeepRows || c.opts.Mode != pb.LockMode_Shared) {
		return moerr.NewInvalidInputNoCtx("range reuse requires a shared exact-row request")
	}
	if c.opts.KeepRows {
		if c.opts.Granularity != pb.Granularity_Row || len(c.rows) == 0 {
			return moerr.NewInvalidInputNoCtx("exact-row admission requires nonempty rows")
		}
		if h := c.txn.lockHolders[l.bind.Group]; h != nil {
			if _, coarsened := h.coarsenedTables()[l.bind.Table]; coarsened && !c.opts.ReuseOwnedRange {
				return errExactRowsOwnedRange
			}
		}
	}

	for {
		var err error
		switch c.opts.Granularity {
		case pb.Granularity_Row:
			err = l.acquireRowLockLocked(c)
		case pb.Granularity_Range:
			if len(c.rows) == 0 || len(c.rows)%2 != 0 {
				panic("invalid range lock")
			}
			err = l.acquireRangeLockLocked(c)
		default:
			panic(fmt.Sprintf("not support lock granularity %d", c.opts.Granularity))
		}
		if !errors.Is(err, errCoarseningInvalidated) {
			return err
		}
		if len(c.opts.originalRows) == 0 {
			panic("BUG: invalidated coarsening is missing its original request")
		}
		// The range request may have slept on a key that is only inside the
		// coarsened gap. Retire that wait generation before changing the request
		// representation; a successful exact-row retry would otherwise leave the
		// ready waiter at the head of the old range queue forever. Keep the
		// caller's waiter reference in c.w so a conflicting row retry can reuse
		// it, but detach the remaining containers owned by the completed range
		// wait. doLock has already removed the event-checker reference before
		// reacquiring the transaction mutex.
		if c.w != nil {
			c.txn.clearBlocked(c.w, l.logger)
			l.closeRangeWaiterLocked(c, c.w, true)
		}
		// Another call for this transaction made the table non-coarsenable
		// while this request slept. Retry the caller's exact logical request
		// under the same table/transaction locks; the staged range merge has
		// already rolled back and no ownership was published.
		c.rows = c.opts.originalRows
		c.opts.LockOptions = c.opts.originalOptions
		c.opts.replaceTxnLocks = false
		c.opts.originalRows = nil
		c.opts.originalOptions = pb.LockOptions{}
		c.offset = 0
	}
}

func (l *localLockTable) acquireRowLockLocked(c *lockContext) error {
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
					keys := [][]byte{key}
					if !lock.isLockRow() {
						pairedKey, _, paired := l.findPairedRangeLock(key, lock)
						if !paired {
							return moerr.NewInvalidStateNoCtx("missing paired range lock during row admission")
						}
						// Unlock consumes an ordered physical range pair even when
						// the logical request only names one row inside that range.
						if lock.isLockRangeStart() {
							keys = [][]byte{key, pairedKey}
						} else {
							keys = [][]byte{pairedKey, key}
						}
					}
					return c.txn.lockAdded(
						l.bind.Group,
						l.bind,
						keys,
						c.opts.LockOptions,
						l.logger,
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
				if c.opts.KeepRows && !newHolder {
					// Re-entry skips lockAdded; mark only after real ownership is
					// confirmed, so a zero-grant failure leaves no policy behind.
					c.txn.markTableNonCoarsenableLocked(c.txn.getHoldLocksLocked(l.bind.Group), l.bind.Table, c.opts.LockOptions)
				}
				if c.w != nil {
					if prev := c.w.conflictKey.Load(); prev != nil {
						// addHolder already removes this transaction from the
						// destination queue. Re-entry does not call addHolder.
						if !newHolder {
							l.removeRowWaiterLocked(c.w, *prev, nil)
						} else if !bytes.Equal(*prev, key) {
							l.removeRowWaiterLocked(c.w, *prev, lock.waiters)
						}
					}
					l.removeOwnerLocalWaitEdgeLocked(c.w)
					c.w = nil
				}
				l.setHolderPropertiesLocked(key, lock, c, newHolder)
				// only new holder can add the lock into txn. newHolder=false
				// means a previous operation of this txn already added it.
				if newHolder {
					c.result.NewLockAdd = true
				}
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

		// A retry can succeed on a newly created row after a range disappeared.
		if c.w != nil {
			if prev := c.w.conflictKey.Load(); prev != nil {
				l.removeRowWaiterLocked(c.w, *prev, nil)
			}
			l.removeOwnerLocalWaitEdgeLocked(c.w)
		}
		c.w = nil
	}

	c.offset = 0
	c.lockedTS = l.mu.tableCommittedAt
	l.setTableDefChangedAtLocked(c)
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
	l.setTableDefChangedAtLocked(c)
	return nil
}

// setTableDefChangedAtLocked only sends the retained fence to callers whose
// compiled plan predates it. Callers without an older cross-transaction plan
// binding (including older senders during rolling upgrade) fall back to the
// transaction creation time. SnapShotTs itself retains its separate
// rolling-restart admission semantics.
func (l *localLockTable) setTableDefChangedAtLocked(c *lockContext) {
	changedAt := l.mu.tableDefChangedAt
	planSnapshotTS := c.opts.SnapShotTs
	if c.opts.PlanSnapshotTs != nil {
		planSnapshotTS = *c.opts.PlanSnapshotTs
	}
	if changedAt != nil && planSnapshotTS.Less(*changedAt) {
		c.result.TableDefChangedAt = changedAt
	}
}

func (l *localLockTable) addRowLockLocked(
	c *lockContext,
	row []byte) error {
	// Reserve bookkeeping before allocating and publishing the physical lock.
	err := c.txn.lockAdded(
		l.bind.Group,
		l.bind,
		[][]byte{row},
		c.opts.LockOptions,
		l.logger,
	)
	if err != nil {
		return err
	}
	lock := newRowLock(l.logger, c)
	lock.waiters.resetCommittedAt(l.mu.tableCommittedAt)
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

	alreadyQueued := false
	if c.opts.Granularity == pb.Granularity_Range {
		l.closeRangeWaiterLocked(c, c.w, false)
	} else if prev := c.w.conflictKey.Load(); prev != nil {
		if !bytes.Equal(*prev, key) {
			l.removeRowWaiterLocked(c.w, *prev, conflictWith.waiters)
		}
		l.removeOwnerLocalWaitEdgeLocked(c.w)
		conflictWith.waiters.iter(func(queued *waiter) bool {
			alreadyQueued = queued == c.w
			return !alreadyQueued
		})
	}

	c.w.conflictKey.Store(&key)
	c.w.lt.Store(l)
	// Queue admission checks the requested mode for opt-in writer fairness.
	// Set it before publication for both synchronous and asynchronous waits.
	c.w.lockWaitMode = c.opts.Mode
	clear(c.w.waitFor)
	c.w.waitFor = c.w.waitFor[:0]
	waitForSharedHolderChange :=
		conflictWith.isShared() &&
			conflictWith.holders.contains(c.txn.txnID) &&
			(c.opts.Granularity == pb.Granularity_Range ||
				c.opts.Mode == pb.LockMode_Exclusive)
	c.w.notifyOnSharedHolderChange = waitForSharedHolderChange
	for _, txn := range conflictWith.holders.txns {
		if bytes.Equal(txn.TxnID, c.txn.txnID) {
			continue
		}
		c.w.waitFor = append(c.w.waitFor, txn.TxnID)
	}

	resource.ObserveLocalLockConflict(c.ctx, c.w.waitFor)
	if !alreadyQueued {
		conflictWith.addWaiter(l.logger, c.w)
	}
	// Set waiter to blocking before adding to events.mu.blockedWaiters so
	// waiter_events.check() won't remove it (check removes only non-blocking).
	c.txn.setBlocked(c.w, l.logger)
	notifyWaiterEnqueuedForTest(l.bind.Table, c.w.txn.TxnID, c.w.waitFor)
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
	// start/end would have made structuralPair false above, so this cannot
	// splice an adjacent complete range into the stale one.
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

	l1, ok1 := l.mu.store.Get(start)
	l2, ok2 := l.mu.store.Get(end)
	exactRange := ok1 && ok2 &&
		!l1.isEmpty() && !l2.isEmpty() &&
		l1.isLockRangeStart() && l2.isLockRangeEnd() &&
		l1.holders == l2.holders && l1.waiters == l2.waiters
	currentHolder := exactRange && l1.holders.contains(c.txn.txnID)
	alreadyGranted := currentHolder &&
		((l1.GetLockMode() == pb.LockMode_Exclusive &&
			l2.GetLockMode() == pb.LockMode_Exclusive) ||
			c.opts.Mode == pb.LockMode_Shared)
	canPromoteExactRange := currentHolder &&
		l1.isShared() && l2.isShared() &&
		c.opts.Mode == pb.LockMode_Exclusive &&
		l1.holders.size() == 1
	if alreadyGranted || canPromoteExactRange {
		// The physical range already grants at least the requested mode to this
		// transaction, or this transaction is the last Shared holder and can
		// atomically promote both endpoints. Treat it like a re-entrant row lock:
		// rebuilding the same pair would report false ownership growth to a remote
		// origin and fill its bounded probe ledger with duplicate endpoints.
		if c.w != nil {
			l.removeOwnerLocalWaitEdgeLocked(c.w)
			c.w = nil
			c.rangeLastWaitKey = nil
		}
		// Re-entry does not add ownership, but it can promote transaction-owned
		// metadata such as the table-definition fence. Keep both physical range
		// endpoints in sync just as the row-lock re-entry path does.
		l.setHolderPropertiesLocked(start, l1, c, false)
		return nil, Lock{}, nil
	}
	if currentHolder &&
		l1.isShared() && l2.isShared() &&
		c.opts.Mode == pb.LockMode_Exclusive {
		// An exact Shared -> Exclusive promotion is not a range merge. Preserve
		// the existing pair and wait for the other Shared holders to leave; the
		// shared-holder-change notification will retry this branch and promote
		// both endpoints once this transaction is the sole holder.
		return start, l1, nil
	}

	if c.opts.LockOptions.Mode == pb.LockMode_Shared {
		if exactRange &&
			l1.isShared() && l2.isShared() &&
			l1.isLockRangeStart() && l2.isLockRangeEnd() {
			addTxnLock := func() error {
				return c.txn.lockAdded(
					l.bind.Group,
					l.bind,
					[][]byte{start, end},
					c.opts.LockOptions,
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
			l.setHolderPropertiesLocked(start, l1, c, newHolder)
			if newHolder {
				c.result.NewLockAdd = true
			}
			return nil, Lock{}, nil
		}
	}

	if conflictKey, conflictWith, err := l.preflightRangeMergeLocked(c, start, end); err != nil {
		return nil, Lock{}, err
	} else if len(conflictKey) > 0 {
		return conflictKey, conflictWith, nil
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
	consumedCurrentWaiter := false
	// TODO: remove mem allocate.
	upperBounded := nextKey(end, nil)

	for {
		l.mu.store.Range(
			start,
			nil,
			func(key []byte, keyLock Lock) bool {
				// A notified range waiter remains at the head of an empty queue
				// until it is admitted. If this range subsumes that row, consume
				// the queue position directly instead of first promoting it to a
				// row holder: that temporary bookkeeping can exceed the very
				// MaxFixedSliceSize limit that caused this coarsening.
				ownedByCurrentTxn := keyLock.holders.contains(c.txn.txnID)
				consumeCurrentWaiter := !ownedByCurrentTxn &&
					keyLock.holders.size() == 0 &&
					keyLock.waiters.first() == c.w

				// Current transaction is not holder, maybe conflict.
				if !ownedByCurrentTxn && !consumeCurrentWaiter {
					if hasConflictWithLock(key, keyLock, end) {
						conflictWith = keyLock
						conflictKey = key
					}
					return false
				}
				if consumeCurrentWaiter {
					consumedCurrentWaiter = true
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

				start, end = l.mergeRangeLocked(
					start, end,
					prevStartKey,
					key, keyLock,
					mc,
					c.w,
					consumeCurrentWaiter,
				)
				prevStartKey = nil
				rangeStartEncountered = false
				return bytes.Compare(key, end) < 0
			})
		if err != nil {
			mc.rollback()
			return nil, Lock{}, err
		}

		if len(conflictKey) > 0 {
			hold, newHolder, holdErr := conflictWith.tryHold(
				l.logger,
				c,
				func() error {
					return c.txn.lockAdded(
						l.bind.Group,
						l.bind,
						[][]byte{conflictKey},
						c.opts.LockOptions,
						l.logger,
					)
				},
			)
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
					continue
				}
				mc.rollback()
				return nil, Lock{}, holdErr
			}
			if hold {
				if c.w != nil {
					l.removeOwnerLocalWaitEdgeLocked(c.w)
					c.w = nil
				}

				l.setHolderPropertiesLocked(conflictKey, conflictWith, c, newHolder)
				// only new holder can add the lock into txn. newHolder=false
				// means a previous operation of this txn already added it.
				if newHolder {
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
			consumeEndWaiter := keyLock.holders.size() == 0 &&
				keyLock.waiters.first() == c.w
			consumedCurrentWaiter = consumedCurrentWaiter || consumeEndWaiter
			start, end = l.mergeRangeLocked(
				start, end,
				prevStartKey,
				key, keyLock,
				mc,
				c.w,
				consumeEndWaiter,
			)
		}
		break
	}

	if c.opts.replaceTxnLocks &&
		!c.txn.canCoarsenTableLocked(l.bind.Group, l.bind.Table) {
		// The request was planned while every retained lock was non-sharded
		// Exclusive, but the transaction mutex was released during a wait. Do
		// not let that stale plan absorb/strengthen a concurrently acquired
		// Shared or sharded lock; retry the original logical request instead.
		mc.rollback()
		return nil, Lock{}, errCoarseningInvalidated
	}

	keep := func(key []byte) bool {
		_, removed := mc.mergedLocks[util.UnsafeBytesToString(key)]
		return !removed
	}
	if c.opts.replaceTxnLocks {
		// A budget replacement represents every key in its final interval, but
		// must preserve same-transaction ownership acquired concurrently outside
		// that interval while this request was asleep.
		keep = func(key []byte) bool {
			return bytes.Compare(key, start) < 0 || bytes.Compare(key, end) > 0
		}
	}
	prepared, err := c.txn.prepareLockUpdate(
		l.bind.Group,
		l.bind,
		[][]byte{start, end},
		c.opts.LockOptions,
		keep,
		l.logger,
	)
	if err != nil {
		mc.rollback()
		return nil, Lock{}, err
	}
	firstBudgetCoarsening := false
	if c.opts.replaceTxnLocks {
		firstBudgetCoarsening = prepared.prepareMarkCoarsened()
	}
	defer prepared.close()

	startLock, endLock := newRangeLock(l.logger, c)
	wq.resetCommittedAt(l.mu.tableCommittedAt)
	startLock.waiters = wq
	endLock.waiters = wq

	// Both commits are now allocation-free and run while the transaction and
	// lock-table mutexes exclude observers. No failure can expose only one side
	// of the representation change.
	prepared.commit()
	mc.commit(l.mu.store, l.logger)
	if consumedCurrentWaiter {
		// The merge committed the source queue without moving this requester
		// onto its own replacement range. The outer lock loop still releases
		// its active and waiter-events references on the success path.
		l.removeOwnerLocalWaitEdgeLocked(c.w)
		c.w = nil
		c.rangeLastWaitKey = nil
	}
	c.result.NewLockAdd = true

	l.mu.store.Add(start, startLock)
	l.mu.store.Add(end, endLock)

	if n := len(mc.mergedLocks); n > 0 || firstBudgetCoarsening {
		h := c.txn.getHoldLocksLocked(l.bind.Group)
		v, ok := h.tableKeys[l.bind.Table]
		if ok {
			if firstBudgetCoarsening || (!c.opts.replaceTxnLocks && n > 0) {
				// Keep one production-visible signal for capacity diagnosis. Later
				// budget extensions are routine and stay at Debug to avoid bulk-DML
				// log amplification proportional to the number of execution batches.
				// Explicit user ranges retain their existing Info observability.
				l.logger.Info("range lock merged",
					zap.Uint64("table", l.bind.OriginTable),
					zap.String("txn", c.txn.txnKey),
					zap.Bool("budget-coarsening", c.opts.replaceTxnLocks),
					zap.Int("merged", n),
					zap.Int("current", v.mustGet().len()),
				)
			} else if l.logger.Enabled(zap.DebugLevel) {
				l.logger.Debug("range lock merged",
					zap.Uint64("table", l.bind.OriginTable),
					zap.String("txn", c.txn.txnKey),
					zap.Bool("budget-coarsening", c.opts.replaceTxnLocks),
					zap.Int("merged", n),
					zap.Int("current", v.mustGet().len()),
				)
			}
		}
	}

	return nil, Lock{}, nil
}

// setHolderPropertiesLocked applies properties owned by the new/current
// holder to the stored Lock value. Mode and definition intent are replaced on
// holder transfer; a re-entrant holder can only promote its own definition
// intent from false to true. Range endpoints carry independent value bytes, so
// both entries are updated together.
func (l *localLockTable) setHolderPropertiesLocked(
	key []byte,
	lock Lock,
	c *lockContext,
	newHolder bool,
) {
	updated := lock
	changed := false
	modePromotion :=
		!newHolder &&
			updated.isShared() &&
			c.opts.Mode == pb.LockMode_Exclusive &&
			updated.holders.contains(c.txn.txnID) &&
			updated.holders.size() == 1
	if newHolder || modePromotion {
		var modeChanged bool
		updated, modeChanged = updated.setMode(c.opts.Mode)
		changed = changed || modeChanged
	}
	if newHolder || c.opts.TableDefChanged {
		var definitionChanged bool
		updated, definitionChanged = updated.setTableDefChanged(c.opts.TableDefChanged)
		changed = changed || definitionChanged
	}
	if !changed {
		return
	}

	l.mu.store.Add(key, updated)
	if updated.isLockRow() {
		return
	}
	pairedKey, pairedLock, ok := l.findPairedRangeLock(key, updated)
	if !ok {
		return
	}
	if newHolder || modePromotion {
		pairedLock, _ = pairedLock.setMode(c.opts.Mode)
	}
	if newHolder || c.opts.TableDefChanged {
		pairedLock, _ = pairedLock.setTableDefChanged(c.opts.TableDefChanged)
	}
	l.mu.store.Add(pairedKey, pairedLock)
}

// preflightRangeMergeLocked validates a range merge
// without changing either lock-store ownership or transaction bookkeeping.
//
// A merge removes locks already held by the transaction in [start, end]. Its
// mode must therefore be at least as strong as every removed lock, and a Shared
// merge cannot absorb a compatible lock owned by another transaction. The
// latter is used as a non-mutating merge dependency: this transaction waits
// until the ownership shape is collapsible, then retries. This applies to both
// ordinary range requests and cumulative budget replacements.
func (l *localLockTable) preflightRangeMergeLocked(
	c *lockContext,
	start, end []byte,
) ([]byte, Lock, error) {
	// Exclusive is already the strongest mode, and tryHold cannot mutate a
	// foreign Shared/Exclusive lock for an Exclusive request. The existing
	// merge context can therefore roll back every tentative change without an
	// extra scan. Keep the preflight cost off the common write path.
	if c.opts.Mode == pb.LockMode_Exclusive {
		return nil, Lock{}, nil
	}

	mode := c.opts.Mode
	var conflictKey []byte
	var conflictWith Lock
	l.mu.store.Range(
		start,
		nil,
		func(key []byte, keyLock Lock) bool {
			cmp := bytes.Compare(key, end)
			if cmp > 0 {
				// Range(start, ...) may first encounter the end of a range
				// whose start precedes start. Inspect it only when that range
				// overlaps the merge interval; otherwise no later key can
				// overlap either.
				if !keyLock.isLockRangeEnd() ||
					bytes.Compare(l.mustGetRangeStart(key), end) > 0 {
					return false
				}
			}

			if keyLock.holders.contains(c.txn.txnID) {
				if keyLock.GetLockMode() == pb.LockMode_Exclusive {
					mode = pb.LockMode_Exclusive
				}
				if keyLock.holders.size() > 1 {
					conflictKey = key
					conflictWith = keyLock
					return false
				}
			} else if keyLock.isShared() && keyLock.holders.size() > 0 {
				conflictKey = key
				conflictWith = keyLock
				return false
			}

			return cmp < 0
		},
	)
	if len(conflictKey) > 0 {
		return conflictKey, conflictWith, nil
	}

	// Lock strength is monotonic within a transaction: a later Shared request
	// may widen an existing Exclusive lock, but must never downgrade it.
	c.opts.Mode = mode
	return nil, Lock{}, nil
}

func (l *localLockTable) mergeRangeLocked(
	start, end []byte,
	prevStartKey []byte,
	seekKey []byte,
	seekLock Lock,
	mc *mergeContext,
	currentWaiter *waiter,
	consumeCurrentWaiter bool,
) ([]byte, []byte) {
	// range lock encountered a row lock
	if seekLock.isLockRow() {
		// 5 + [1, 4] => [1, 4] + [5]
		if bytes.Compare(seekKey, end) > 0 {
			return start, end
		}

		// [1~4] + [1, 4] => [1, 4]
		mc.mergeLocks([][]byte{seekKey})
		mc.mergeWaiter(seekLock.waiters, currentWaiter, consumeCurrentWaiter)
		return start, end
	}

	if len(prevStartKey) == 0 {
		prevStartKey = l.mustGetRangeStart(seekKey)
	}

	oldStart, oldEnd := prevStartKey, seekKey

	// no overlap
	if bytes.Compare(oldStart, end) > 0 ||
		bytes.Compare(start, oldEnd) > 0 {
		return start, end
	}

	min, max := oldStart, oldEnd
	if bytes.Compare(min, start) > 0 {
		min = start
	}
	if bytes.Compare(max, end) < 0 {
		max = end
	}

	mc.mergeLocks([][]byte{oldStart, oldEnd})
	mc.mergeWaiter(seekLock.waiters, currentWaiter, consumeCurrentWaiter)
	return min, max
}

func (l *localLockTable) mustGetRangeStart(endKey []byte) []byte {
	v, _, ok := l.mu.store.Prev(endKey)
	if !ok {
		panic("missing start key")
	}
	return v
}

// setModePairedRangeLock updates the paired range lock entry's mode to keep
// both ends consistent. For range-end it scans backward to find range-start;
// for range-start it scans forward to find range-end. It is a no-op for rows.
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
// where this endpoint can be paired, without inspecting backing state. A
// same-direction endpoint means the first opposite endpoint belongs to a
// different range, so the pair is ambiguous and false is returned. Row locks
// may be interleaved and are ignored.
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
				return prevKey, prevLock, true
			}
			if prevLock.isLockRangeEnd() {
				return nil, Lock{}, false
			}
			cur = prevKey
		}
	}

	var pairedKey []byte
	var pairedLock Lock
	var found bool
	l.mu.store.Range(
		nextKey(key, nil),
		nil,
		func(k []byte, v Lock) bool {
			if v.isLockRangeEnd() {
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

func (c *mergeContext) mergeWaiter(
	from waiterQueue,
	currentWaiter *waiter,
	consumeCurrentWaiter bool,
) {
	from.iter(func(w *waiter) bool {
		if consumeCurrentWaiter && w == currentWaiter {
			return true
		}
		c.to.put(w)
		return true
	})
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
			w.close("mergeContext commit", logger)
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
