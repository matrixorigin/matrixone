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
	"sync"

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

var errProxyRetryAtOwner = moerr.NewInternalErrorNoCtx("retry shared lock at its owner")

type proxyRoute uint8

const (
	proxyRouteUnset proxyRoute = iota
	proxyRouteCached
	proxyRouteOwner
	// New requests go to the owner. Existing cached grants still need handoff.
	proxyRouteMixed
)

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
	bind := lp.getBind()
	h := txn.getHoldLocksLocked(bind.Group)
	previous := h.proxyRoutes[bind.Table]
	route := previous
	// Keep batches intact so the owner supplies one conflict and timestamp result.
	requiresOwner := options.ExactRows || options.BypassLocalProxy ||
		(options.Mode == pb.LockMode_Shared && (len(rows) != 1 || options.Granularity == pb.Granularity_Range))
	switch route {
	case proxyRouteUnset:
		if requiresOwner {
			route = proxyRouteOwner
		} else if options.Mode == pb.LockMode_Shared {
			route = proxyRouteCached
		}
	case proxyRouteCached, proxyRouteMixed:
		keys := h.tableKeys[bind.Table]
		switch {
		case options.ExactRows:
			// Restore must bypass the cache from its first request to
			// obtain an individual grant and use the exact-row wait policy.
			cb(pb.Result{}, moerr.NewNotSupported(ctx, "exact row locks after cached shared locks"))
			return
		case requiresOwner && options.Granularity == pb.Granularity_Range:
			// A range merge can consume a point needed for a proxy handoff.
			if !lp.detachCachedGrants(txn, keys) {
				cb(pb.Result{}, ErrMergeRangeLockNotSupport)
				return
			}
			route = proxyRouteOwner
		case options.Mode == pb.LockMode_Exclusive &&
			(requiresOwner || lp.hasCachedGrant(txn, rows, options.Granularity)):
			// An owner-routed point can resolve to a covering range. Before
			// promotion, stop representing proxy readers anywhere in that range.
			if !lp.detachCachedGrants(txn, keys) {
				err := moerr.NewNotSupported(ctx, "exclusive lock with an active proxy shared grant")
				if options.Policy == pb.WaitPolicy_FastFail {
					err = moerr.NewLockConflict(ctx)
				}
				cb(pb.Result{}, err)
				return
			}
			route = proxyRouteOwner
		case requiresOwner && route == proxyRouteCached:
			route = proxyRouteMixed
			if lp.detachCachedGrants(txn, keys) {
				route = proxyRouteOwner
			}
		}
	}
	if route != previous {
		if h.proxyRoutes == nil {
			h.proxyRoutes = make(map[uint64]proxyRoute)
		}
		// An owner batch can acquire some rows even if it returns an error.
		h.proxyRoutes[bind.Table] = route
	}
	if route != proxyRouteCached || options.Mode != pb.LockMode_Shared {
		lp.remote.lock(ctx, txn, rows, options, cb)
		return
	}

	lp.mu.Lock()
	if err := ctx.Err(); err != nil {
		lp.mu.Unlock()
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
		v = &sharedOps{
			rows: rows,
			bind: lp.getBind(),
		}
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
		lp.remote.lock(
			ctx,
			txn,
			rows,
			options,
			func(r pb.Result, e error) {
				lp.mu.Lock()
				defer lp.mu.Unlock()
				followerErr := e
				if e == nil && r.SharedRow {
					lp.mu.currentHolder[key] = txn.txnID
				} else {
					delete(lp.mu.holders, key)
					if e == nil || ctx.Err() != nil || errors.Is(e, context.Canceled) || errors.Is(e, context.DeadlineExceeded) {
						followerErr = errProxyRetryAtOwner
					}
				}
				v.done(r, e, followerErr, lp.logger)
			})
		return
	}

	// wait first done
	if w != nil {
		value := w.wait(ctx, lp.logger)
		if value.err != nil {
			lp.mu.Lock()
			v.remove(txn)
			lp.mu.Unlock()
			if value.err == errProxyRetryAtOwner {
				if err := ctx.Err(); err != nil {
					cb(pb.Result{}, err)
				} else {
					lp.remote.lock(ctx, txn, rows, options, cb)
				}
				return
			}
			cb(pb.Result{}, value.err)
			return
		}
	}

	lp.mu.Lock()
	r := v.result
	lp.mu.Unlock()
	err := txn.lockAdded(bind.Group, bind, rows, lp.logger)
	if err != nil {
		lp.mu.Lock()
		v.remove(txn)
		lp.mu.Unlock()
	}
	cb(r, err)
}

// detachCachedGrants switches sole representatives to direct ownership. The
// owner already holds these grants under txn's ID, so no unlock or RPC is needed.
// Validate the whole set before removing any cache entries.
func (lp *localLockTableProxy) detachCachedGrants(txn *activeTxn, keys *cowSlice) bool {
	if txn.remoteInFlight != 0 {
		return false
	}
	if keys == nil {
		return true
	}
	lp.mu.Lock()
	defer lp.mu.Unlock()

	rows := keys.slice()
	defer rows.unref()
	var detached []string
	canDetach := true
	rows.iter(func(row []byte) bool {
		key := util.UnsafeBytesToString(row)
		if v := lp.mu.holders[key]; v != nil {
			if replacement, held := v.lastExcept(txn); held {
				if _, pending := lp.mu.pendingRemoteHolders[key]; pending ||
					replacement != nil || !lp.isRemoteHolderLocked(key, txn.txnID) {
					canDetach = false
					return false
				}
				detached = append(detached, key)
			}
		}
		return true
	})
	if !canDetach {
		return false
	}
	for _, key := range detached {
		delete(lp.mu.holders, key)
		delete(lp.mu.currentHolder, key)
	}
	return true
}

func (lp *localLockTableProxy) hasCachedGrant(txn *activeTxn, rows [][]byte, granularity pb.Granularity) bool {
	lp.mu.RLock()
	defer lp.mu.RUnlock()
	if granularity == pb.Granularity_Range {
		for key, v := range lp.mu.holders {
			if _, held := v.lastExcept(txn); held {
				for i := 1; i < len(rows); i += 2 {
					if string(rows[i-1]) <= key && key <= string(rows[i]) {
						return true
					}
				}
			}
		}
		return false
	}
	for _, row := range rows {
		if v := lp.mu.holders[string(row)]; v != nil {
			if _, held := v.lastExcept(txn); held {
				return true
			}
		}
	}
	return false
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
	bind := lp.getBind()
	h := txn.lockHolders[bind.Group]
	mixed := h != nil && h.proxyRoutes[bind.Table] == proxyRouteMixed
	rows.iter(func(key []byte) bool {
		row := util.UnsafeBytesToString(key)
		if v, ok := lp.mu.holders[row]; ok {
			isHolder := lp.isRemoteHolderLocked(row, txn.txnID)
			replacement, found := v.lastExcept(txn)
			if !found {
				return true
			}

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
				// A mixed-route follower may also hold this row directly.
				// Let the owner's ledger release that grant while the cached
				// representative keeps protecting the remaining readers.
				if !mixed {
					skipped++
					if n > 1 {
						remoteMutations = append(remoteMutations, pb.ExtraMutation{
							Key:  key,
							Skip: true,
						})
					}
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
	bind    pb.LockTable
	result  pb.Result
	rows    [][]byte
	txns    []*activeTxn
	waiters []*waiter
	cbs     []func(pb.Result, error)
}

func (s *sharedOps) done(
	r pb.Result,
	err, followerErr error,
	logger *log.MOLogger,
) {
	if moerr.IsLockTableBindChangedForFencedTxn(followerErr) {
		// A fence applies to the leader's transaction.
		followerErr = ErrLockTableBindChanged
	}
	for idx, cb := range s.cbs {
		if idx == 0 && cb != nil {
			cb(r, err)
		} else if s.waiters[idx] != nil {
			s.waiters[idx].notify(notifyValue{err: followerErr}, logger)
		}
		s.cbs[idx] = nil
		s.waiters[idx] = nil
	}
	if followerErr != nil {
		s.txns = nil
		s.cbs = nil
		s.waiters = nil
	} else {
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
