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
		// Serialize releases through their owner acknowledgements. A pending
		// handoff target must not unlock before the source's RPC has finished.
		releaseBusy          bool
		releaseDone          chan struct{}         // allocated only on contention
		holders              map[string]*sharedOps // key: row
		currentHolder        map[string][]byte
		pendingRemoteHolders map[string][]byte // nil value means a pending last-holder unlock
		// handoffDone tracks only active owner RPCs. A lost response can leave
		// pendingRemoteHolders populated after the attempt has finished.
		handoffDone map[string]chan struct{}
		// cachedTxnEntries tracks every proxy registration, including entries
		// waiting for the leader RPC. The count is keyed by transaction ID so
		// route decisions do not scan unrelated rows or transactions.
		cachedTxnEntries map[string]int
		cachedEntries    int
		closed           bool
		retired          chan struct{} // lazily allocated by promotion waiters
		// directOwnerConfirmed is proxy-owned confirmation state. Every access
		// is protected by lp.mu, so detachment never reads another transaction's
		// lock ledger.
		directOwnerConfirmed map[string]map[*activeTxn]struct{}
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
	lp.mu.handoffDone = make(map[string]chan struct{})
	lp.mu.cachedTxnEntries = make(map[string]int)
	lp.mu.directOwnerConfirmed = make(map[string]map[*activeTxn]struct{})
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
		if requiresOwner || options.Mode == pb.LockMode_Exclusive {
			route = proxyRouteOwner
		} else if options.Mode == pb.LockMode_Shared {
			route = proxyRouteCached
		}
	case proxyRouteCached, proxyRouteMixed:
		switch {
		case options.ExactRows:
			// Restore must bypass the cache from its first request to
			// obtain an individual grant and use the exact-row wait policy.
			cb(pb.Result{}, moerr.NewNotSupported(ctx, "exact row locks after cached shared locks"))
			return
		case requiresOwner && options.Granularity == pb.Granularity_Range:
			// A range merge can consume a point needed for a proxy handoff.
			detached, err := lp.detachCachedGrants(ctx, txn, h, bind.Table, rows, options)
			if err != nil {
				cb(pb.Result{}, err)
				return
			}
			if !detached {
				cb(pb.Result{}, ErrMergeRangeLockNotSupport)
				return
			}
			// Keep unrelated cached points in a mixed route. They remain
			// eligible for handoff, while the requested range is owner-routed.
			route = proxyRouteOwner
			if lp.hasAnyCachedGrant(txn) {
				route = proxyRouteMixed
			}
		case options.Mode == pb.LockMode_Exclusive:
			// An owner-routed point can resolve to a covering range. Before
			// promotion, stop representing proxy readers on the requested rows.
			// Pin every exclusive request before releasing txn.Lock so a
			// concurrent shared request cannot publish a cached representative.
			if lp.hasCachedGrant(txn, rows, options.Granularity) {
				detached, err := lp.detachCachedGrants(ctx, txn, h, bind.Table, rows, options)
				if err != nil {
					cb(pb.Result{}, err)
					return
				}
				if !detached {
					err := moerr.NewNotSupported(ctx, "exclusive lock with an active proxy shared grant")
					if options.Policy == pb.WaitPolicy_FastFail {
						err = moerr.NewLockConflict(ctx)
					}
					cb(pb.Result{}, err)
					return
				}
			}
			route = proxyRouteOwner
			if lp.hasAnyCachedGrant(txn) {
				route = proxyRouteMixed
			}
		case requiresOwner:
			// Shared batches and owner-only point requests cannot be
			// represented by the single-row cache. Detach only their rows,
			// retaining an unrelated cache in mixed mode.
			if route == proxyRouteCached {
				route = proxyRouteMixed
				detached, err := lp.detachCachedGrants(ctx, txn, h, bind.Table, rows, options)
				if err != nil {
					cb(pb.Result{}, err)
					return
				}
				if detached && !lp.hasAnyCachedGrant(txn) {
					route = proxyRouteOwner
				}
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
		lp.lockRemote(ctx, txn, h, bind.Table, rows, options, cb)
		return
	}

	// A direct fallback can own the same row as a later cached cohort.
	// Never let a follower Skip mutation hide that owner's unlock. A
	// concurrent request may already have pinned the transaction to owner.
	markMixed := func() {
		if h.proxyRoutes[bind.Table] == proxyRouteCached {
			h.proxyRoutes[bind.Table] = proxyRouteMixed
		}
	}

	lp.mu.Lock()
	if err := ctx.Err(); err != nil {
		lp.mu.Unlock()
		txn.dropUnusedProxyIntent(lp, false)
		cb(pb.Result{}, err)
		return
	}
	if lp.mu.closed {
		lp.mu.Unlock()
		txn.dropUnusedProxyIntent(lp, false)
		cb(pb.Result{}, ErrLockTableBindChanged)
		return
	}
	key := util.UnsafeBytesToString(rows[0])
	v, ok := lp.mu.holders[key]
	_, pending := lp.mu.pendingRemoteHolders[key]
	if pending || (ok && (v.detachWaiters != 0 || v.ownerAttemptRepresentative() != nil)) {
		// A handoff has fixed its replacement, possibly the last-holder
		// release. Keep new readers at the owner until it is acknowledged
		// and any parked detachment has rechecked the cohort. A representative
		// that has attempted a direct grant must also stop admitting cache-only
		// readers. Its owner grant can precede the local confirmation callback.
		lp.mu.Unlock()
		markMixed()
		lp.lockRemote(ctx, txn, h, bind.Table, rows, options, cb)
		return
	}
	if !ok {
		v = &sharedOps{proxy: lp, key: key}
		lp.mu.holders[key] = v
	}

	first := v.isEmpty()
	w := v.add(
		lp.serviceID,
		txn,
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
				if e == nil && r.SharedRow {
					lp.mu.currentHolder[key] = txn.txnID
				} else {
					delete(lp.mu.holders, key)
					if e == nil {
						markMixed()
						if !lp.mu.closed {
							lp.recordDirectOwnerConfirmedLocked(txn, rows)
						}
					}
				}
				v.done(r, e, lp.logger)
				lp.mu.Unlock()

				// A forwarded callback can release and reacquire txn.Lock.
				// Notify followers before invoking the leader's callback.
				cb(r, e)
			})
		return
	}

	// The leader needs txn.Lock to publish its result, and a bind refresh
	// may need every follower's mutex. Pin this generation while waiting.
	if w != nil {
		txn.proxyWaits = append(txn.proxyWaits, v)
		txn.startRemoteLock(nil)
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
			if value.err == errProxyRetryAtOwner {
				switch {
				case ctx.Err() != nil:
					cb(pb.Result{}, ctx.Err())
				case txn.isFenced():
					cb(pb.Result{}, moerr.NewLockTableBindChangedForFencedTxnNoCtx())
				default:
					markMixed()
					txn.lockTableBindTouched(bind, lp)
					lp.lockRemote(ctx, txn, h, bind.Table, rows, options, cb)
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

// lockRemote forwards a lock request directly to the owner and records
// confirmed row grants so a mixed-route follower can later settle its redundant
// proxy registration while keeping its direct owner grant intact.
func (lp *localLockTableProxy) lockRemote(
	ctx context.Context,
	txn *activeTxn,
	h *tableLockHolder,
	table uint64,
	rows [][]byte,
	options LockOptions,
	cb func(pb.Result, error),
) {
	if options.Granularity != pb.Granularity_Row || h.proxyRoutes[table] != proxyRouteMixed {
		lp.remote.lock(ctx, txn, rows, options, cb)
		return
	}
	// Mark attempts before dispatch: an owner batch may grant some rows even
	// when another row makes the request fail. This metadata is only a
	// conservative handoff preference. Only a successful shared row request
	// confirms an independent owner grant for a cached cohort member.
	lp.mu.Lock()
	for _, row := range rows {
		if v := lp.mu.holders[util.UnsafeBytesToString(row)]; v != nil {
			v.markOwnerAttempt(txn)
		}
	}
	lp.mu.Unlock()
	lp.remote.lock(ctx, txn, rows, options, func(r pb.Result, e error) {
		if e == nil && options.Mode == pb.LockMode_Shared {
			lp.mu.Lock()
			if !lp.mu.closed {
				for _, row := range rows {
					if v := lp.mu.holders[util.UnsafeBytesToString(row)]; v != nil &&
						v.hasOwnerAttempt(txn) {
						lp.recordDirectOwnerConfirmedLocked(txn, [][]byte{row})
					}
				}
			}
			lp.mu.Unlock()
		}
		cb(r, e)
	})
}

// detachCachedGrants waits for active handoffs only when the caller already
// has a confirmed direct grant. An unacknowledged but idle handoff still pins
// its cohort until a release retry reconciles the owner's state.
func (lp *localLockTableProxy) detachCachedGrants(
	ctx context.Context,
	txn *activeTxn,
	h *tableLockHolder,
	table uint64,
	requested [][]byte,
	options LockOptions,
) (bool, error) {
	lp.mu.Lock()
	defer lp.mu.Unlock()

	var waitCtx context.Context
	for {
		if lp.mu.closed {
			return false, ErrLockTableBindChanged
		}
		detached, pending, cohorts := lp.tryDetachCachedGrantsLocked(txn, h.tableKeys[table], requested, options)
		if pending == nil {
			return detached, nil
		}
		if waitCtx == nil {
			var cancel context.CancelFunc
			waitCtx, cancel = newLockWaitContext(ctx, options.LockOptions)
			if cancel != nil {
				defer cancel()
			}
		}

		// Pin the transaction while allowing a bind refresh to fence it.
		// Re-read its ledger on each pass, since another request may change
		// the keys while this transaction mutex is released.
		if lp.mu.retired == nil {
			lp.mu.retired = make(chan struct{})
		}
		retired := lp.mu.retired
		stop := txn.pinHandoffWaitLocked()
		// The acknowledgement can remove the pending marker before this
		// waiter reacquires both mutexes. Reserve admission to the checked
		// cohorts until revalidation, including when several rows are involved.
		for _, cohort := range cohorts {
			cohort.detachWaiters++
		}
		lp.mu.Unlock()
		txn.Unlock()
		select {
		case <-pending:
		case <-retired:
		case <-stop:
		case <-waitCtx.Done():
		}
		txn.Lock()
		txn.finishHandoffWaitLocked()
		lp.mu.Lock()
		for _, cohort := range cohorts {
			cohort.detachWaiters--
		}
		if err := waitCtx.Err(); err != nil {
			return false, lockWaitContextError(waitCtx, err)
		}
		if txn.closing.Load() {
			return false, ErrTxnNotFound
		}
		if txn.isFenced() {
			return false, moerr.NewLockTableBindChangedForFencedTxnNoCtx()
		}
		if txn.deadlockFound {
			return false, ErrDeadLockDetected
		}
	}
}

// tryDetachCachedGrantsLocked switches sole representatives to direct
// ownership and settles redundant follower registrations. Validate the entire
// set before removing any cache entries or waiting on an active handoff.
// When waiting is required, return the checked cohorts to reserve their cache
// admission through the next revalidation.
func (lp *localLockTableProxy) tryDetachCachedGrantsLocked(
	txn *activeTxn,
	keys *cowSlice,
	requested [][]byte,
	options LockOptions,
) (bool, <-chan struct{}, []*sharedOps) {
	// FastFail and shared point bypasses retain their immediate refusal
	// when another request may still be publishing grants.
	if txn.remoteInFlight != 0 &&
		(options.Policy == pb.WaitPolicy_FastFail ||
			(options.Mode == pb.LockMode_Shared && options.Granularity != pb.Granularity_Range)) {
		return false, nil, nil
	}

	if keys == nil {
		// With no recorded grant, an outstanding request may still
		// publish the first cached entry. Preserve the original refusal.
		return txn.remoteInFlight == 0, nil, nil
	}

	rows := keys.slice()
	defer rows.unref()
	var detached []string
	var settled []string
	var waitFor <-chan struct{}
	var cohorts []*sharedOps
	canDetach := true
	rows.iter(func(row []byte) bool {
		key := util.UnsafeBytesToString(row)
		if !proxyKeyInRows(key, requested, options.Granularity) {
			return true
		}
		if v := lp.mu.holders[key]; v != nil {
			if replacement, held := v.lastExcept(txn); held {
				cohorts = append(cohorts, v)
				if _, pending := lp.mu.pendingRemoteHolders[key]; pending {
					if done := lp.mu.handoffDone[key]; done != nil &&
						options.Policy != pb.WaitPolicy_FastFail && lp.hasDirectOwnerConfirmedLocked(txn, key) {
						waitFor = done
						return true
					}
					canDetach = false
					return false
				}
				if replacement == nil && lp.isRemoteHolderLocked(key, txn.txnID) {
					detached = append(detached, key)
					return true
				}
				if replacement != nil && lp.isRemoteHolderLocked(key, txn.txnID) &&
					v.allDirectOwnerHolders(txn) {
					// The owner already holds every surviving reader directly.
					// Drop the entire cached cohort and let the owner's request wait
					// directly on those grants. No cache-only survivor may be
					// detached this way.
					detached = append(detached, key)
					return true
				}
				if replacement != nil && !lp.isRemoteHolderLocked(key, txn.txnID) &&
					lp.hasDirectOwnerConfirmedLocked(txn, key) {
					settled = append(settled, key)
					return true
				}
				canDetach = false
				return false
			}
		}
		return true
	})
	if !canDetach {
		return false, nil, nil
	}
	if waitFor != nil {
		return false, waitFor, cohorts
	}
	// A sibling may still publish grants. Wait before evicting any cached
	// entries, then revalidate the whole selection under both mutexes.
	if txn.remoteInFlight != 0 {
		return false, txn.remoteIdleLocked(), cohorts
	}
	for _, key := range detached {
		if v := lp.mu.holders[key]; v != nil {
			// A current holder proves the cache RPC has already notified all
			// waiters. Every registration being removed now has an owner grant.
			v.evict()
			delete(lp.mu.holders, key)
			delete(lp.mu.currentHolder, key)
		}
		for txn := range lp.mu.directOwnerConfirmed[key] {
			delete(lp.mu.directOwnerConfirmed[key], txn)
		}
		delete(lp.mu.directOwnerConfirmed, key)
	}
	for _, key := range settled {
		if v := lp.mu.holders[key]; v != nil {
			v.remove(txn)
		}
		lp.clearDirectOwnerConfirmedLocked(txn, key)
	}
	return true, nil, nil
}

func proxyKeyInRows(key string, requested [][]byte, granularity pb.Granularity) bool {
	if granularity == pb.Granularity_Range {
		for i := 1; i < len(requested); i += 2 {
			if string(requested[i-1]) <= key && key <= string(requested[i]) {
				return true
			}
		}
		return false
	}
	for _, row := range requested {
		if string(row) == key {
			return true
		}
	}
	return false
}

func (lp *localLockTableProxy) hasCachedGrant(txn *activeTxn, rows [][]byte, granularity pb.Granularity) bool {
	lp.mu.RLock()
	defer lp.mu.RUnlock()
	if lp.mu.cachedTxnEntries[string(txn.txnID)] == 0 {
		return false
	}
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

func (lp *localLockTableProxy) hasAnyCachedGrant(txn *activeTxn) bool {
	lp.mu.RLock()
	defer lp.mu.RUnlock()
	return lp.mu.cachedTxnEntries[string(txn.txnID)] > 0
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

// A normal closer must wait outside txn.Lock so a previously admitted
// Lock can observe closing and release bindChangeMu before an owner refresh.
type proxyReleaseBusy struct {
	done <-chan struct{}
}

func (proxyReleaseBusy) Error() string { return "proxy release in progress" }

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
	if lp.mu.releaseBusy {
		if tryLock {
			lp.mu.Unlock()
			return ErrLockTimeout
		}
		if lp.mu.releaseDone == nil {
			lp.mu.releaseDone = make(chan struct{})
		}
		done := lp.mu.releaseDone
		lp.mu.Unlock()
		return proxyReleaseBusy{done: done}
	}
	lp.mu.releaseBusy = true
	defer func() {
		lp.finishHandoffsLocked()
		lp.mu.releaseBusy = false
		lp.notifyReleaseWaitersLocked()
		lp.mu.Unlock()
	}()

	rows := ls.slice()
	defer rows.unref()

	type holderUpdate struct {
		row                      string
		cohort                   *sharedOps
		replaceWith              []byte
		keepRemoteHolder         bool
		clearPendingRemoteHolder bool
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
			replacement, found := lp.handoffReplacement(txn, v)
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
					// Restore the original representative, which is still
					// registered and cannot release while this RPC runs.
					// Choosing a third reader could race its ledger rollback
					// and introduce another uncertain owner on a lost reply.
					remoteMutations = append(remoteMutations, pb.ExtraMutation{
						Key:       key,
						ReplaceTo: lp.mu.currentHolder[row],
					})
					updates = append(updates, holderUpdate{
						row:                      row,
						cohort:                   v,
						replaceWith:              lp.mu.currentHolder[row],
						keepRemoteHolder:         true,
						clearPendingRemoteHolder: true,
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
					cohort:           v,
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
				cohort:                   v,
				replaceWith:              remoteReplacement,
				clearPendingRemoteHolder: true,
			})
		}
		return true
	})

	// The owner RPC can synchronously refresh the binding and close this
	// proxy. Pending handoffs pin their cohort and route new admissions
	// to the owner while lp.mu is dropped.
	var err error
	if skipped != n {
		if !lp.mu.closed {
			for _, update := range updates {
				if update.clearPendingRemoteHolder && lp.mu.handoffDone[update.row] == nil {
					lp.mu.handoffDone[update.row] = make(chan struct{})
				}
			}
		}
		lp.mu.Unlock()
		if unlocker, ok := lp.remote.(contextUnlocker); ok {
			err = unlocker.unlockWithContext(ctx, txn, ls, commitTS, remoteMutations...)
		} else {
			lp.remote.unlock(txn, ls, commitTS, remoteMutations...)
		}
		lp.mu.Lock()
	}

	// close retires the membership and confirmation indices, but keeps the
	// old cohorts for their transactions' original-route unlocks. Finish
	// those acknowledgements even if close ran during this RPC; removing a
	// registration from an already-retired index is idempotent.
	if err != nil {
		_, deferred := err.(resolverUnlockDeferred)
		if deferred || moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade) {
			// No handoff was sent, or the owner rejected it during staging.
			// Only undo markers created by this attempt, since earlier sends may have
			// completed remotely even when their replies were lost.
			for _, row := range newPending {
				delete(lp.mu.pendingRemoteHolders, row)
			}
		}
		return err
	}

	for _, update := range updates {
		v := lp.mu.holders[update.row]
		// An owner-routed follower release can race detachment of a cohort
		// with independent owner grants. Do not update a replacement cohort.
		if v != update.cohort || !v.remove(txn) {
			continue
		}
		if update.keepRemoteHolder || len(update.replaceWith) > 0 {
			lp.mu.currentHolder[update.row] = update.replaceWith
		} else {
			// A last-holder handoff is selected only for an empty remainder.
			// While it is pending, lock routes new readers to the owner, so
			// no cache registration can be stranded by deleting this holder.
			delete(lp.mu.currentHolder, update.row)
			delete(lp.mu.holders, update.row)
		}
		if update.clearPendingRemoteHolder {
			delete(lp.mu.pendingRemoteHolders, update.row)
		}
		// After acknowledgement, independent owner grants can protect the
		// entire remainder. Retire their redundant registrations while
		// preserving pending handoffs and parked detachment reservations.
		if _, pending := lp.mu.pendingRemoteHolders[update.row]; !pending && !lp.mu.closed && v.detachWaiters == 0 {
			if representative := v.ownerAttemptRepresentative(); representative != nil &&
				lp.hasDirectOwnerConfirmedLocked(representative, update.row) && v.allDirectOwnerHolders(representative) {
				v.evict()
				delete(lp.mu.holders, update.row)
				delete(lp.mu.currentHolder, update.row)
			}
		}
	}
	rows.iter(func(key []byte) bool {
		lp.clearDirectOwnerConfirmedLocked(txn, util.UnsafeBytesToString(key))
		return true
	})
	return nil
}

// The release gate serializes handoff RPCs, so all active notifications belong to
// the same release attempt. Close can retire them before that attempt returns.
func (lp *localLockTableProxy) finishHandoffsLocked() {
	for row, done := range lp.mu.handoffDone {
		close(done)
		delete(lp.mu.handoffDone, row)
	}
}

func (lp *localLockTableProxy) notifyReleaseWaitersLocked() {
	if lp.mu.releaseDone != nil {
		close(lp.mu.releaseDone)
		lp.mu.releaseDone = nil
	}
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
	lp.mu.Lock()
	// Keep holder state for transactions that still need to release the
	// original proxy, but retire the transaction membership index with the
	// table. No later route decision may observe stale cache entries.
	lp.mu.closed = true
	if lp.mu.retired != nil {
		close(lp.mu.retired)
		lp.mu.retired = nil
	}
	lp.finishHandoffsLocked()
	// Wake closers on retirement, but keep the gate owned by the active
	// release. A retry on this original route must still wait for its RPC.
	lp.notifyReleaseWaitersLocked()
	clear(lp.mu.cachedTxnEntries)
	lp.mu.cachedEntries = 0
	clear(lp.mu.directOwnerConfirmed)
	lp.mu.Unlock()
	lp.remote.close(reason)
}

var errSharedLockRetry = moerr.NewTxnNeedRetryNoCtx()

func (lp *localLockTableProxy) addCachedRegistrationLocked(txn *activeTxn) {
	txnID := string(txn.txnID)
	lp.mu.cachedTxnEntries[txnID]++
	lp.mu.cachedEntries++
}

func (lp *localLockTableProxy) removeCachedRegistrationLocked(txn *activeTxn) {
	txnID := string(txn.txnID)
	if count := lp.mu.cachedTxnEntries[txnID]; count > 0 {
		if count == 1 {
			delete(lp.mu.cachedTxnEntries, txnID)
		} else {
			lp.mu.cachedTxnEntries[txnID] = count - 1
		}
		lp.mu.cachedEntries--
	}
}

func (lp *localLockTableProxy) recordDirectOwnerConfirmedLocked(
	txn *activeTxn,
	rows [][]byte,
) {
	for _, row := range rows {
		key := util.UnsafeBytesToString(row)
		holders := lp.mu.directOwnerConfirmed[key]
		if holders == nil {
			holders = make(map[*activeTxn]struct{})
			lp.mu.directOwnerConfirmed[key] = holders
		}
		holders[txn] = struct{}{}
	}
}

func (lp *localLockTableProxy) hasDirectOwnerConfirmedLocked(
	txn *activeTxn,
	key string,
) bool {
	_, ok := lp.mu.directOwnerConfirmed[key][txn]
	return ok
}

func (lp *localLockTableProxy) clearDirectOwnerConfirmedLocked(
	txn *activeTxn,
	key string,
) {
	holders := lp.mu.directOwnerConfirmed[key]
	if holders == nil {
		return
	}
	delete(holders, txn)
	if len(holders) == 0 {
		delete(lp.mu.directOwnerConfirmed, key)
	}
}

type sharedOps struct {
	// Published before the leader refreshes the binding. Followers can check
	// admission without taking the leader's transaction mutex.
	rejected atomic.Bool
	proxy    *localLockTableProxy
	key      string
	result   pb.Result
	txns     []*activeTxn
	waiters  []*waiter
	// detachWaiters keeps cache admission closed while a detachment may recheck
	// this cohort after dropping lp.mu. Protected by lp.mu.
	detachWaiters int
	// ownerAttempts conservatively tracks direct-route attempts, including
	// failed or partially applied batches, for handoff target selection.
	ownerAttempts map[*activeTxn]struct{}
}

func (s *sharedOps) reject() {
	if s != nil {
		s.rejected.Store(true)
	}
}

func (s *sharedOps) done(r pb.Result, err error, logger *log.MOLogger) {
	cacheable := err == nil && r.SharedRow
	followerErr := err
	switch {
	case err == nil && !r.SharedRow:
		followerErr = errProxyRetryAtOwner
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		if s.rejected.Load() {
			followerErr = errSharedLockRetry
		} else {
			// Only the leader transaction may have a remote admission
			// to clean up. Distinct followers can make their own attempt.
			followerErr = errProxyRetryAtOwner
		}
	case (err == ErrLockTimeout || err == ErrTxnNotFound) && s.rejected.Load():
		followerErr = errSharedLockRetry
	case moerr.IsLockTableBindChangedForFencedTxn(err):
		followerErr = ErrLockTableBindChanged
	}
	leader := s.txns[0]
	kept := 0
	for idx, w := range s.waiters {
		retain := cacheable
		if w != nil {
			waiterErr := err
			if err == nil || s.txns[idx] != leader {
				waiterErr = followerErr
			}
			// Cancellation may win before the waiting goroutine can
			// reacquire its transaction mutex to unlink itself.
			if !w.notify(notifyValue{err: waiterErr}, logger) {
				retain = false
			}
		}
		if retain {
			s.txns[kept] = s.txns[idx]
			kept++
		} else if s.proxy != nil {
			s.proxy.removeCachedRegistrationLocked(s.txns[idx])
			s.proxy.clearDirectOwnerConfirmedLocked(s.txns[idx], s.key)
		}
		s.waiters[idx] = nil
	}
	clear(s.txns[kept:])
	s.txns = s.txns[:kept]
	s.waiters = s.waiters[:kept]
	s.pruneOwnerGrants()
	if cacheable {
		s.result = r
	}
}

func (s *sharedOps) isEmpty() bool {
	return len(s.txns) == 0
}

// handoffReplacement prefers a reader that has never attempted the direct
// owner route. Failed and partially applied attempts count too, so uncertain
// ownership cannot make a reader look like a clean representative. Keeping a
// clean reader as the representative preserves the cached cohort at the owner.
func (lp *localLockTableProxy) handoffReplacement(
	txn *activeTxn,
	ops *sharedOps,
) ([]byte, bool) {
	replacement, found := ops.lastExcept(txn)
	if !found || replacement == nil {
		return replacement, found
	}
	for idx := len(ops.txns) - 1; idx >= 0; idx-- {
		candidate := ops.txns[idx]
		if candidate == txn || ops.hasOwnerAttempt(candidate) {
			continue
		}
		return candidate.txnID, true
	}
	return replacement, found
}

func (s *sharedOps) markOwnerAttempt(txn *activeTxn) {
	if !slices.Contains(s.txns, txn) {
		return
	}
	if s.ownerAttempts == nil {
		s.ownerAttempts = make(map[*activeTxn]struct{})
	}
	s.ownerAttempts[txn] = struct{}{}
}

func (s *sharedOps) hasOwnerAttempt(txn *activeTxn) bool {
	_, ok := s.ownerAttempts[txn]
	return ok
}

func (s *sharedOps) pruneOwnerGrants() {
	for txn := range s.ownerAttempts {
		if !slices.Contains(s.txns, txn) {
			delete(s.ownerAttempts, txn)
		}
	}
}

// evict removes a completed cohort whose members all have independent owner
// grants. The caller holds lp.mu and discards both the cohort and representative.
func (s *sharedOps) evict() {
	for _, txn := range s.txns {
		s.proxy.removeCachedRegistrationLocked(txn)
		s.proxy.clearDirectOwnerConfirmedLocked(txn, s.key)
	}
	clear(s.txns)
	clear(s.waiters)
	s.txns = s.txns[:0]
	s.waiters = s.waiters[:0]
	clear(s.ownerAttempts)
}

// The caller holds lp.mu. Include unconfirmed owner attempts because a
// handoff may be acknowledged while the replacement's direct RPC is in flight.
func (s *sharedOps) ownerAttemptRepresentative() *activeTxn {
	for txn := range s.ownerAttempts {
		if s.proxy.isRemoteHolderLocked(s.key, txn.txnID) {
			return txn
		}
	}
	return nil
}

// The caller holds the proxy mutex. Never inspect another transaction's lock
// ledger while deciding whether a cached cohort can be retired.
func (s *sharedOps) allDirectOwnerHolders(representative *activeTxn) bool {
	for _, txn := range s.txns {
		if txn != representative && !s.proxy.hasDirectOwnerConfirmedLocked(txn, s.key) {
			return false
		}
	}
	return true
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
	hasHolder bool,
	logger *log.MOLogger,
) *waiter {
	var w *waiter
	if !hasHolder && !s.isEmpty() {
		v := txn.toWaitTxn(serviceID, true)
		w = acquireWaiter(v, "share ops add", logger)
		w.setStatus(blocking)
	}

	s.txns = append(s.txns, txn)
	s.waiters = append(s.waiters, w)
	if s.proxy != nil {
		s.proxy.addCachedRegistrationLocked(txn)
	}
	return w
}

func (s *sharedOps) remove(txn *activeTxn) bool {
	found := false
	newTxns := s.txns[:0]
	newWaiters := s.waiters[:0]
	for idx, v := range s.txns {
		if v != txn {
			if bytes.Equal(v.txnID, txn.txnID) {
				panic("fatal")
			}
			newTxns = append(newTxns, v)
			newWaiters = append(newWaiters, s.waiters[idx])
		} else {
			found = true
			if s.proxy != nil {
				s.proxy.removeCachedRegistrationLocked(txn)
				s.proxy.clearDirectOwnerConfirmedLocked(txn, s.key)
			}
		}
	}
	clear(s.txns[len(newTxns):])
	clear(s.waiters[len(newWaiters):])
	s.txns = newTxns
	s.waiters = newWaiters
	if found {
		s.pruneOwnerGrants()
	}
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
	if s.proxy != nil {
		s.proxy.removeCachedRegistrationLocked(s.txns[i])
		s.proxy.clearDirectOwnerConfirmedLocked(s.txns[i], s.key)
	}
	s.txns = slices.Delete(s.txns, i, i+1)
	s.waiters = slices.Delete(s.waiters, i, i+1)
	s.pruneOwnerGrants()
}
