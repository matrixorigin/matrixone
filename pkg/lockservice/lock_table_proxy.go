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
	"slices"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

type localLockTableProxy struct {
	remote    lockTable
	serviceID string
	logger    *log.MOLogger

	mu struct {
		sync.RWMutex
		holders              map[string]*sharedOps // key: row
		currentHolder        map[string][]byte
		pendingRemoteHolders map[string][]byte // nil value means a pending last-holder unlock
	}
}

func newLockTableProxy(
	serviceID string,
	remote lockTable,
	logger *log.MOLogger,
) lockTable {
	lp := &localLockTableProxy{
		remote:    remote,
		serviceID: serviceID,
		logger:    logger,
	}
	lp.mu.holders = make(map[string]*sharedOps)
	lp.mu.currentHolder = make(map[string][]byte)
	lp.mu.pendingRemoteHolders = make(map[string][]byte)
	return lp
}

func (lp *localLockTableProxy) lock(
	ctx context.Context,
	txn *activeTxn,
	rows [][]byte,
	options LockOptions,
	cb func(pb.Result, error)) {
	// Restore goes directly to the owner from its first request, even when
	// an ordinary shared request precedes an exact point in the same transaction.
	// Otherwise a proxy Skip/ReplaceTo on unlock could strand a direct lock.
	bind := lp.getBind()
	h := txn.getHoldLocksLocked(bind.Group)
	ownerOnly, routed := h.proxyOwnerOnly[bind.Table]
	requiresOwner := options.ExactRows || options.BypassLocalProxy
	if requiresOwner && routed && !ownerOnly {
		cb(pb.Result{}, moerr.NewTxnNeedRetry(ctx))
		return
	}
	if !routed && (requiresOwner || options.Mode == pb.LockMode_Shared) {
		if h.proxyOwnerOnly == nil {
			h.proxyOwnerOnly = make(map[uint64]bool)
		}
		ownerOnly = requiresOwner
		h.proxyOwnerOnly[bind.Table] = ownerOnly
	}
	if ownerOnly || options.Mode != pb.LockMode_Shared {
		lp.remote.lock(ctx, txn, rows, options, cb)
		return
	}

	if len(rows) != 1 {
		panic("local lock table proxy can only support on single row")
	}

	lp.mu.Lock()
	if err := ctx.Err(); err != nil {
		lp.mu.Unlock()
		txn.dropUnusedProxyIntent(lp, false)
		cb(pb.Result{}, err)
		return
	}
	key := util.UnsafeBytesToString(rows[0])
	if pending, ok := lp.mu.pendingRemoteHolders[key]; ok && len(pending) == 0 {
		// The owner may already have applied the last-holder Unlock even
		// though its response was lost. Until the retry confirms that
		// transition, the stale local holder cannot safely represent a remote
		// shared lock. Route new sharers through the owner so they observe any
		// exclusive owner acquired in the meantime.
		lp.mu.Unlock()
		lp.remote.lock(ctx, txn, rows, options, cb)
		return
	}
	v, ok := lp.mu.holders[key]
	if !ok {
		v = &sharedOps{proxy: lp}
		lp.mu.holders[key] = v
	}

	first := v.isEmpty()
	w := v.add(
		lp.serviceID,
		txn,
		cb,
		lp.hasRemoteHolderLocked(key),
		lp.logger)
	if w != nil {
		defer w.close("localLockTableProxy lock", lp.logger)
	}
	lp.mu.Unlock()

	if first {
		options.shared = v
		lp.remote.lock(
			ctx,
			txn,
			rows,
			options,
			func(r pb.Result, e error) {
				lp.mu.Lock()
				defer lp.mu.Unlock()
				if e == nil {
					lp.mu.currentHolder[key] = v.txns[0].txnID
				} else {
					// A failed batch must never be reused by a later attempt.
					delete(lp.mu.holders, key)
				}
				v.done(r, e, lp.logger)
			})
		return
	}

	// The leader needs txn.Lock to publish its result, and a bind refresh
	// may need every follower's mutex. Pin this generation while waiting.
	if w != nil {
		txn.proxyWaits = append(txn.proxyWaits, v)
		txn.remoteInFlight++
		txn.Unlock()
		// The RPC uses the leader's budget. Only a blocked follower needs
		// its own deadline. A notification that won the race still owns the result.
		waitCtx, cancel := newLockWaitContext(ctx, options.LockOptions)
		value := w.wait(waitCtx, lp.logger)
		if value.err == context.DeadlineExceeded {
			value.err = lockWaitContextError(waitCtx, value.err)
		}
		if cancel != nil {
			cancel()
		}
		txn.Lock()
		txn.finishRemoteLock()
		idx := slices.Index(txn.proxyWaits, v)
		txn.proxyWaits = slices.Delete(txn.proxyWaits, idx, idx+1)
		// A canceled waiter learned nothing about the RPC. The leader and
		// any remaining waiters still own its outcome and rollback.
		intent := h.tableBindIntents[bind.Table]
		if !value.waitCanceled && intent.table == lp && intent.ownerChanged && !v.rejected.Load() {
			txn.markBindChangedLocked(lp.logger)
			if value.err == ErrLockTableBindChanged {
				value.err = moerr.NewLockTableBindChangedForFencedTxnNoCtx()
			}
		}
		if value.err != nil {
			txn.dropUnusedProxyIntent(lp, false)
			// A duplicate request can share the leader's transaction. A
			// canceled waiter must not remove that leader or a later attempt.
			lp.mu.Lock()
			if i := slices.Index(v.waiters, w); i >= 0 {
				v.removeAt(i)
			}
			lp.mu.Unlock()
			cb(pb.Result{}, value.err)
			return
		}
	}

	lp.mu.Lock()
	r := v.result
	lp.mu.Unlock()
	err := txn.lockAdded(bind.Group, bind, rows, lp.logger)
	if err != nil {
		// A concurrent unlock may already have handed this row to the
		// follower, even if the owner's reply was lost. A bare remote unlock
		// would then release the lock underneath surviving local sharers.
		lp.mu.Lock()
		representative := lp.isRemoteHolderLocked(key, txn.txnID) || lp.isPendingRemoteHolderLocked(key, txn.txnID)
		keep := v.rollbackRegistration(txn, representative)
		lp.mu.Unlock()
		if keep {
			// A single-row append can fail only on a full ledger. Preserve
			// the row for proxy unlock without accepting the failed request.
			h.tableKeys[bind.Table].appendSegments(rows)
		}
	}
	cb(r, err)
}

func (lp *localLockTableProxy) unlock(
	txn *activeTxn,
	ls *cowSlice,
	commitTS timestamp.Timestamp,
	mutations ...pb.ExtraMutation) {
	_ = lp.unlockWithContext(context.Background(), txn, ls, commitTS, mutations...)
}

func (lp *localLockTableProxy) unlockWithContext(
	ctx context.Context,
	txn *activeTxn,
	ls *cowSlice,
	commitTS timestamp.Timestamp,
	_ ...pb.ExtraMutation) error {
	return lp.releaseLocks(ctx, txn, ls, commitTS, false)
}

func (lp *localLockTableProxy) releaseLocks(
	ctx context.Context,
	txn *activeTxn,
	ls *cowSlice,
	commitTS timestamp.Timestamp,
	tryLock bool,
) error {
	if tryLock {
		if !lp.mu.TryLock() {
			return ErrLockTimeout
		}
	} else {
		lp.mu.Lock()
	}
	defer lp.mu.Unlock()

	rows := ls.slice()
	defer rows.unref()

	type holderUpdate struct {
		row                      string
		replaceWith              []byte
		keepRemoteHolder         bool
		clearPendingRemoteHolder bool
		nextPendingRemoteHolder  []byte
	}

	skipped := 0
	n := rows.totalLen()
	var remoteMutations []pb.ExtraMutation
	var updates []holderUpdate
	var newPending []string
	rows.iter(func(key []byte) bool {
		row := util.UnsafeBytesToString(key)
		if v, ok := lp.mu.holders[row]; ok {
			isHolder := lp.isRemoteHolderLocked(row, txn.txnID)
			replacement, found := v.lastExcept(txn)
			if !found {
				return true
			}

			// not the holder, no need to unlock
			if !isHolder {
				// A previous holder may have been replaced at the owner before its
				// response was lost. Only the replacement selected by that
				// unacknowledged handoff can be a remote holder too. Its ordinary
				// unlock must conditionally transfer that remote holder instead of
				// being skipped, otherwise the owner retains a finished txn until
				// orphan cleanup.
				if lp.isPendingRemoteHolderLocked(row, txn.txnID) {
					remoteMutations = append(remoteMutations, pb.ExtraMutation{
						Key:       key,
						ReplaceTo: replacement,
					})
					nextPending := replacement
					if bytes.Equal(nextPending, lp.mu.currentHolder[row]) {
						nextPending = nil
					}
					updates = append(updates, holderUpdate{
						row:                      row,
						replaceWith:              lp.mu.currentHolder[row],
						keepRemoteHolder:         true,
						clearPendingRemoteHolder: len(nextPending) == 0,
						nextPendingRemoteHolder:  nextPending,
					})
					return true
				}
				skipped++
				if n > 1 {
					remoteMutations = append(remoteMutations,
						pb.ExtraMutation{
							Key:  key,
							Skip: true,
						})
				}
				updates = append(updates, holderUpdate{
					row:              row,
					replaceWith:      lp.mu.currentHolder[row],
					keepRemoteHolder: true,
				})
				return true
			}

			// Do not publish the replacement locally until the owner has
			// acknowledged ReplaceTo. If the resolver context expires, the
			// source txn stays active and a retry can safely converge both sides.
			// Always send a mutation for the remote holder. Besides carrying a
			// replacement, an empty ReplaceTo is an explicit proxy-handoff
			// marker: if the response is lost after the owner released this last
			// holder, a retry must not fail when another transaction already owns
			// the row.
			remoteReplacement := replacement
			if pending, ok := lp.mu.pendingRemoteHolders[row]; ok {
				// A response-lost handoff has already selected its retry target,
				// including nil when releasing the last remote holder. Keep that
				// choice until the owner confirms the transition.
				remoteReplacement = pending
			} else {
				// A present nil value preserves an already-selected last-holder
				// release across retries, distinct from no pending handoff.
				lp.mu.pendingRemoteHolders[row] = remoteReplacement
				newPending = append(newPending, row)
			}
			remoteMutations = append(remoteMutations,
				pb.ExtraMutation{
					Key:       key,
					Skip:      false,
					ReplaceTo: remoteReplacement,
				})
			updates = append(updates, holderUpdate{
				row:                      row,
				replaceWith:              remoteReplacement,
				clearPendingRemoteHolder: true,
			})
		}
		return true
	})

	// all skipped
	var err error
	if unlocker, ok := lp.remote.(contextUnlocker); ok {
		if skipped != n {
			err = unlocker.unlockWithContext(ctx, txn, ls, commitTS, remoteMutations...)
		}
	} else if skipped != n {
		lp.remote.unlock(txn, ls, commitTS, remoteMutations...)
	}
	if err != nil {
		_, deferred := err.(resolverUnlockDeferred)
		if deferred || moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade) {
			// No handoff was sent, or the owner rejected it during staging.
			// Only undo
			// markers created by this attempt, since earlier sends may have
			// completed remotely even when their replies were lost.
			for _, row := range newPending {
				delete(lp.mu.pendingRemoteHolders, row)
			}
		}
		return err
	}

	for _, update := range updates {
		v := lp.mu.holders[update.row]
		if v == nil || !v.remove(txn) {
			continue
		}
		if update.keepRemoteHolder || len(update.replaceWith) > 0 {
			lp.mu.currentHolder[update.row] = update.replaceWith
		} else {
			delete(lp.mu.currentHolder, update.row)
		}
		if update.clearPendingRemoteHolder {
			delete(lp.mu.pendingRemoteHolders, update.row)
		} else if len(update.nextPendingRemoteHolder) > 0 {
			lp.mu.pendingRemoteHolders[update.row] = update.nextPendingRemoteHolder
		}
	}
	return nil
}

func (lp *localLockTableProxy) isRemoteHolderLocked(
	row string,
	txnID []byte) bool {
	v, ok := lp.mu.currentHolder[row]
	if !ok {
		return false
	}
	return bytes.Equal(txnID, v)
}

func (lp *localLockTableProxy) hasRemoteHolderLocked(row string) bool {
	_, ok := lp.mu.currentHolder[row]
	return ok
}

func (lp *localLockTableProxy) isPendingRemoteHolderLocked(
	row string,
	txnID []byte,
) bool {
	pending, ok := lp.mu.pendingRemoteHolders[row]
	return ok && len(pending) > 0 && bytes.Equal(pending, txnID)
}

func (lp *localLockTableProxy) getLock(
	ctx context.Context,
	key []byte,
	txn pb.WaitTxn,
	fn func(Lock)) error {
	return lp.remote.getLock(ctx, key, txn, fn)
}

func (lp *localLockTableProxy) getLockHolder(ctx context.Context, key []byte) (pb.WaitTxn, bool, error) {
	return lp.remote.getLockHolder(ctx, key)
}

func (lp *localLockTableProxy) getBind() pb.LockTable {
	return lp.remote.getBind()
}

func (lp *localLockTableProxy) close(reason closeReason) {
	lp.remote.close(reason)
}

type sharedOps struct {
	// Published before the leader refreshes the binding. Followers can check
	// admission without taking the leader's transaction mutex.
	rejected atomic.Bool
	proxy    *localLockTableProxy
	result   pb.Result
	txns     []*activeTxn
	waiters  []*waiter
	cbs      []func(pb.Result, error)
}

func (s *sharedOps) done(
	r pb.Result,
	err error,
	logger *log.MOLogger,
) {
	kept := 0
	for idx, cb := range s.cbs {
		retain := err == nil
		if idx == 0 && cb != nil {
			cb(r, err)
		} else if s.waiters[idx] != nil {
			waiterErr := err
			// A shared operation's leader may be fenced while other transactions
			// remain valid. The fence applies to every call by the leader's transaction.
			if moerr.IsLockTableBindChangedForFencedTxn(waiterErr) &&
				s.txns[idx] != s.txns[0] {
				waiterErr = ErrLockTableBindChanged
			}
			// Cancellation may win before the waiting goroutine can
			// reacquire its transaction mutex to unlink itself.
			if !s.waiters[idx].notify(notifyValue{err: waiterErr}, logger) {
				retain = false
			}
		}
		if retain {
			s.txns[kept] = s.txns[idx]
			kept++
		}
		s.cbs[idx] = nil
		s.waiters[idx] = nil
	}
	clear(s.txns[kept:])
	s.txns = s.txns[:kept]
	s.cbs = s.cbs[:kept]
	s.waiters = s.waiters[:kept]
	if err == nil {
		s.result = r
	}
}

func (s *sharedOps) isEmpty() bool {
	return len(s.txns) == 0
}

func (s *sharedOps) lastExcept(txn *activeTxn) ([]byte, bool) {
	found := false
	var replacement []byte
	for idx := len(s.txns) - 1; idx >= 0; idx-- {
		if s.txns[idx] == txn {
			found = true
			continue
		}
		if replacement == nil {
			replacement = s.txns[idx].txnID
		}
	}
	return replacement, found
}

func (s *sharedOps) add(
	serviceID string,
	txn *activeTxn,
	cb func(pb.Result, error),
	hasHolder bool,
	logger *log.MOLogger,
) *waiter {
	var w *waiter
	if !hasHolder && !s.isEmpty() {
		v := txn.toWaitTxn(serviceID, true)
		w = acquireWaiter(v, "share ops add", logger)
		w.setStatus(blocking)
		// The waiting goroutine owns its callback. sharedOps.done only publishes
		// the first remote result through the waiter, so completion and caller
		// cancellation have one waiter-status linearization point.
		cb = nil
	}
	if hasHolder {
		cb = nil
	}

	s.txns = append(s.txns, txn)
	s.cbs = append(s.cbs, cb)
	s.waiters = append(s.waiters, w)
	return w
}

func (s *sharedOps) remove(txn *activeTxn) bool {
	found := false
	newTxns := s.txns[:0]
	newCbs := s.cbs[:0]
	newWaiters := s.waiters[:0]
	for idx, v := range s.txns {
		if v != txn {
			if bytes.Equal(v.txnID, txn.txnID) {
				panic("fatal")
			}
			newTxns = append(newTxns, v)
			newWaiters = append(newWaiters, s.waiters[idx])
			newCbs = append(newCbs, s.cbs[idx])
		} else {
			found = true
		}
	}
	s.txns = newTxns
	s.waiters = newWaiters
	s.cbs = newCbs
	return found
}

// rollbackRegistration returns true if this is the representative's only
// registration and the transaction must record the row for handoff.
func (s *sharedOps) rollbackRegistration(txn *activeTxn, representative bool) bool {
	for i := len(s.txns) - 1; i >= 0; i-- {
		if s.txns[i] != txn {
			continue
		}
		if representative && !slices.Contains(s.txns[:i], txn) {
			return true
		}
		s.removeAt(i)
		break
	}
	return false
}

func (s *sharedOps) removeAt(i int) {
	s.txns = slices.Delete(s.txns, i, i+1)
	s.waiters = slices.Delete(s.waiters, i, i+1)
	s.cbs = slices.Delete(s.cbs, i, i+1)
}
