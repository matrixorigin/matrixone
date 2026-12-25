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
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/panjf2000/ants/v2"
)

var (
	parallelUnlockTables = 2
)

type tableLockHolder struct {
	tableKeys   map[uint64]*cowSlice
	tableBinds  map[uint64]pb.LockTable
	proxyRoutes map[uint64]proxyRoute
	// uncertainLockKeys contains rows recorded only because a remote Lock
	// response failed. They remain in tableKeys for conservative cleanup, but
	// do not prove that this transaction holds the row for deadlock detection.
	uncertainLockKeys map[uint64]map[string]struct{}
	// tableBindIntents records bind versions touched before a lock attempt
	// finishes, so bind-change fencing also covers failed in-flight attempts.
	tableBindIntents map[uint64]lockTableIntent
}

type lockTableIntent struct {
	proxyShared  bool   // the owner holds one shared row for multiple source transactions
	attempts     uint32 // remote attempts not known to have been rejected
	ownerChanged bool   // settle pending requests before deciding whether to fence
	bind         pb.LockTable
	table        lockTable
}

func (i lockTableIntent) remoteTable() *remoteLockTable {
	table := i.table
	if proxy, ok := table.(*localLockTableProxy); ok {
		table = proxy.remote
	}
	remote, _ := table.(*remoteLockTable)
	return remote
}

// activeTxn one goroutine write, multi goroutine read
type activeTxn struct {
	*sync.RWMutex
	txnID          []byte
	txnKey         string
	fsp            *fixedSlicePool
	blockedWaiters []*waiter
	lockHolders    map[uint32]*tableLockHolder
	remoteService  string
	deadlockFound  bool
	bindFence      atomic.Pointer[txnBindFence]
	closing        atomic.Bool
	generation     atomic.Uint64
	// Wait generations are monotonic within a lock service instance.
	// Keep the lower bound through wakeups, until the transaction releases.
	firstWaitGeneration uint64

	// A follower sends no RPC, but a grant can make it the next remote
	// holder. Pin the original proxy until lockAdded takes over under txn.Lock.
	proxyWaits     []*sharedOps
	remoteInFlight int
	// Only a solitary, non-proxy Lock may identify a remote waiter.
	waitOwner      *remoteLockTable
	slowGrantUntil time.Duration
	remoteIdle     chan struct{}
	// Passive promotion waits pin the generation without changing its grants.
	handoffWaiters int
	handoffStop    chan struct{}
	remoteDrained  chan struct{}
	remoteCutoffs  map[*remoteLockTable]int64

	// test-only hook: called before lockAdded; return non-nil to abort
	beforeLockAdded func(txnID []byte, locks [][]byte) error
}

// A transaction without cold binding work needs no fence notification context.
// The sentinel records fences that occurred before any subscriber registered.
type txnBindFence struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
}

var fencedWithoutSubscriber = &txnBindFence{}

func newTxnBindFence() *txnBindFence {
	ctx, cancel := context.WithCancelCause(context.Background())
	return &txnBindFence{ctx: ctx, cancel: cancel}
}

func (txn *activeTxn) isFenced() bool {
	fence := txn.bindFence.Load()
	return fence != nil && (fence == fencedWithoutSubscriber ||
		(fence.ctx.Err() != nil && context.Cause(fence.ctx) == ErrLockTableBindChanged))
}

// Caller must keep the transaction generation pinned until registration returns.
func (txn *activeTxn) bindFenceContext() context.Context {
	fence := txn.bindFence.Load()
	if fence == nil {
		fence = newTxnBindFence()
		if !txn.bindFence.CompareAndSwap(nil, fence) {
			fence.cancel(ErrTxnNotFound)
			fence = txn.bindFence.Load()
		}
	}
	if fence == fencedWithoutSubscriber {
		return nil
	}
	return fence.ctx
}

func (txn *activeTxn) markFenced() {
	if txn.bindFence.CompareAndSwap(nil, fencedWithoutSubscriber) {
		return
	}
	if fence := txn.bindFence.Load(); fence != fencedWithoutSubscriber {
		fence.cancel(ErrLockTableBindChanged)
	}
}

type contextUnlocker interface {
	unlockWithContext(
		context.Context,
		*activeTxn,
		*cowSlice,
		timestamp.Timestamp,
		...pb.ExtraMutation,
	) error
}

func newActiveTxn(
	txnID []byte,
	txnKey string,
	fsp *fixedSlicePool,
	remoteService string) *activeTxn {
	txn := newActiveTxnLocked(txnID, txnKey, fsp, remoteService)
	txn.Unlock()
	return txn
}

func newActiveTxnLocked(
	txnID []byte, txnKey string, fsp *fixedSlicePool, remoteService string,
) *activeTxn {
	txn := reuse.Alloc[activeTxn](nil)
	txn.Lock()
	txn.txnID = txnID
	txn.txnKey = txnKey
	txn.fsp = fsp
	txn.remoteService = remoteService
	return txn
}

func (txn *activeTxn) TypeName() string {
	return "lockservice.activeTxn"
}

// replaceLockKeys builds the post-merge key set privately. A rejected range
// must leave both the old snapshot and its uncertainty markers intact.
func (h *tableLockHolder) replaceLockKeys(
	table uint64, removed map[string]struct{}, added [][]byte,
) error {
	old := h.tableKeys[table]
	next, _ := newCowSlice(old.fsp, nil)
	next.remoteExactRows = old.remoteExactRows
	s := old.slice()
	defer s.unref()
	s.iter(func(key []byte) bool {
		if _, remove := removed[util.UnsafeBytesToString(key)]; !remove {
			next.appendExact([][]byte{key})
		}
		return true
	})
	if len(added) > 0 {
		if err := next.append(added); err != nil {
			next.close()
			return err
		}
	}

	h.tableKeys[table] = next
	old.close()
	if uncertain := h.uncertainLockKeys[table]; len(uncertain) > 0 {
		for key := range removed {
			delete(uncertain, key)
		}
		if len(uncertain) == 0 {
			delete(h.uncertainLockKeys, table)
			if len(h.uncertainLockKeys) == 0 {
				h.uncertainLockKeys = nil
			}
		}
	}
	return nil
}

func (txn *activeTxn) lockAdded(
	group uint32,
	bind pb.LockTable,
	locks [][]byte,
	logger *log.MOLogger,
) error {
	return txn.addLocks(group, bind, locks, nil, logger, true, false)
}

// recordRemoteLocks records requests for wait-for lookups and unlock. The
// owner applies the ordinary lock limit to the keys it actually holds. Once
// exact requests use segments on this table, the caller may still remember
// points the owner merged into a range. Allow segments in that caller's
// bookkeeping too. A failed RPC still records its keys as uncertain.
func (txn *activeTxn) recordRemoteLocks(
	bind pb.LockTable,
	locks [][]byte,
	logger *log.MOLogger,
	confirmed, exact bool,
) error {
	h := txn.getHoldLocksLocked(bind.Group)
	keys := h.tableKeys[bind.Table]
	segmented := exact || (keys != nil && keys.remoteExactRows)
	if err := txn.addLocks(bind.Group, bind, locks, nil, logger, confirmed, segmented); err != nil {
		return err
	}
	if exact {
		h.tableKeys[bind.Table].remoteExactRows = true
	}
	return nil
}

func (txn *activeTxn) addLocks(
	group uint32,
	bind pb.LockTable,
	locks [][]byte,
	removed map[string]struct{},
	logger *log.MOLogger,
	confirmed, segmented bool,
) error {

	if txn.beforeLockAdded != nil {
		if err := txn.beforeLockAdded(txn.txnID, locks); err != nil {
			return err
		}
	}

	// only in the lockservice node where the transaction was
	// initiated will it be holds all locks. A remote transaction
	// will only holds locks on the current locktable.
	//
	// Let's consider the correctness of this and assume that transaction
	// t1 is successful in locking against row1, think about the following
	// cases:
	// 1. t1 receives the response and has saved row1, then
	//    everything is fine
	// 2. t1 does not receive a response from remote, deadlock
	//    detection may not be detected, but no problem, t1 will
	//    roll the transaction due to timeout.
	// 3. When t1 remote lock succeeds and saved the lock information
	//    between the deadlock detection module to query, it will miss
	//    the lock information. We use mutex to solve it.

	defer logTxnLockAdded(logger, txn, locks)
	h := txn.getHoldLocksLocked(group)
	v, ok := h.tableKeys[bind.Table]
	var existing map[string]struct{}
	if !confirmed && ok {
		requested := make(map[string]struct{}, len(locks))
		for _, key := range locks {
			requested[string(key)] = struct{}{}
		}
		existing = make(map[string]struct{}, len(requested))
		s := v.slice()
		s.iter(func(key []byte) bool {
			value := util.UnsafeBytesToString(key)
			if _, ok := requested[value]; ok {
				existing[string(key)] = struct{}{}
			}
			return true
		})
		s.unref()
	}

	pending := locks
	if ok && len(removed) > 0 {
		if err := h.replaceLockKeys(bind.Table, removed, locks); err != nil {
			return err
		}
		pending = nil
	} else if !ok {
		first := len(locks)
		if segmented {
			first = min(first, txn.fsp.maxSize())
		}
		var err error
		v, err = newCowSlice(txn.fsp, locks[:first])
		if err != nil {
			return err
		}
		h.tableKeys[bind.Table] = v
		h.tableBinds[bind.Table] = bind
		pending = locks[first:]
	}
	if len(pending) > 0 {
		if segmented {
			v.appendExact(pending)
		} else if err := v.append(pending); err != nil {
			return err
		}
	}

	if confirmed {
		h.markLocksConfirmed(bind.Table, locks)
	} else {
		h.markNewLocksUncertain(bind.Table, locks, existing)
	}
	return nil
}

func (h *tableLockHolder) markLocksConfirmed(table uint64, locks [][]byte) {
	uncertain := h.uncertainLockKeys[table]
	if len(uncertain) == 0 {
		return
	}
	for _, key := range locks {
		delete(uncertain, util.UnsafeBytesToString(key))
	}
	if len(uncertain) == 0 {
		delete(h.uncertainLockKeys, table)
		if len(h.uncertainLockKeys) == 0 {
			h.uncertainLockKeys = nil
		}
	}
}

func (h *tableLockHolder) markNewLocksUncertain(
	table uint64,
	locks [][]byte,
	existing map[string]struct{},
) {
	for _, key := range locks {
		if _, ok := existing[util.UnsafeBytesToString(key)]; ok {
			continue
		}
		if h.uncertainLockKeys == nil {
			h.uncertainLockKeys = make(map[uint64]map[string]struct{})
		}
		uncertain := h.uncertainLockKeys[table]
		if uncertain == nil {
			uncertain = make(map[string]struct{})
			h.uncertainLockKeys[table] = uncertain
		}
		uncertain[string(key)] = struct{}{}
	}
}

// A plain remote route owns no local ledger. It can be rebuilt for the same
// binding; local tables and shared proxies carry state tied to their instance.
func sameLockTableForTxn(a, b lockTable) bool {
	if a == b {
		return true
	}
	left, leftRemote := a.(*remoteLockTable)
	right, rightRemote := b.(*remoteLockTable)
	return leftRemote && rightRemote && left.bind.Equal(right.bind)
}

// fenceReplacedLockTableLocked keeps cleanup on the instance that received
// the transaction's existing locks, including when a bind is reused.
func (txn *activeTxn) fenceReplacedLockTableLocked(bind pb.LockTable, table lockTable, logger *log.MOLogger) bool {
	if h := txn.lockHolders[bind.Group]; h != nil {
		if intent, ok := h.tableBindIntents[bind.Table]; ok && intent.table != nil && !sameLockTableForTxn(intent.table, table) {
			txn.markBindChangedLocked(logger)
			return true
		}
	}
	return false
}

// markProxyShared is called while txn is locked, before another goroutine can
// authorize cleanup of the owner-side row.
func (txn *activeTxn) markProxyShared(bind pb.LockTable) {
	h := txn.lockHolders[bind.Group]
	intent := h.tableBindIntents[bind.Table]
	if intent.proxyShared {
		return
	}
	intent.proxyShared = true
	h.tableBindIntents[bind.Table] = intent
}

func (txn *activeTxn) representsReaders() bool {
	for _, h := range txn.lockHolders {
		for _, intent := range h.tableBindIntents {
			if intent.proxyShared {
				return true
			}
		}
	}
	return false
}

func (txn *activeTxn) proxySharedBinds() []pb.LockTable {
	var binds []pb.LockTable
	for _, h := range txn.lockHolders {
		for table, intent := range h.tableBindIntents {
			if !intent.proxyShared {
				continue
			}
			if bind, ok := h.tableBinds[table]; ok {
				binds = append(binds, bind)
			} else {
				binds = append(binds, intent.bind)
			}
		}
	}
	return binds
}

func (txn *activeTxn) lockTableBindTouched(bind pb.LockTable, table lockTable) bool {
	h := txn.getHoldLocksLocked(bind.Group)
	if _, ok := h.tableBindIntents[bind.Table]; ok {
		return false
	}
	h.tableBindIntents[bind.Table] = lockTableIntent{bind: bind, table: table}
	return true
}

// During refresh, ignore only followers whose own batch was explicitly
// rejected. Cancellation can also drop the last wait without a refresh.
func (txn *activeTxn) dropUnusedProxyIntent(lp *localLockTableProxy, refreshing bool) bool {
	b := lp.getBind()
	h := txn.lockHolders[b.Group]
	intent := h.tableBindIntents[b.Table]
	if intent.table != lp || intent.attempts != 0 {
		return false
	}
	if _, held := h.tableBinds[b.Table]; held {
		return false
	}
	if remote, ok := lp.remote.(*remoteLockTable); ok {
		if _, uncertain := txn.remoteCutoffs[remote]; uncertain {
			return false
		}
	}
	found := false
	for _, batch := range txn.proxyWaits {
		if batch.proxy == lp {
			found = true
			if !batch.rejected.Load() {
				return false
			}
		}
	}
	if refreshing && !found {
		return false
	}
	delete(h.tableBindIntents, b.Table)
	return true
}

// Count actual remote requests only. Several shared proxy callers can join
// one RPC. The transaction mutex protects this count and the binding evidence.
func (txn *activeTxn) beginRemoteAttempt(l *remoteLockTable) {
	h := txn.lockHolders[l.bind.Group]
	if h == nil {
		return
	}
	intent, ok := h.tableBindIntents[l.bind.Table]
	if !ok {
		return
	}
	intent.attempts++
	h.tableBindIntents[l.bind.Table] = intent
}

// rejectRemoteAttempt runs under txn.Lock. Let the last rejected attempt
// refresh the route: an earlier refresh could fence a sibling that has not
// reported whether its request was delivered. Held and uncertain locks must
// always participate in fencing and rollback.
func (txn *activeTxn) rejectRemoteAttempt(l *remoteLockTable) (deferRefresh bool) {
	h := txn.lockHolders[l.bind.Group]
	if h == nil {
		return false
	}
	table := l.bind.Table
	intent := h.tableBindIntents[table]
	// The service records the proxy, while its RPC runs on the wrapped
	// table. Keep the proxy itself for shared-holder accounting and unlock.
	if intent.remoteTable() != l || intent.attempts == 0 {
		return false
	}
	if _, ok := h.tableBinds[table]; ok {
		return false
	}
	if _, ok := txn.remoteCutoffs[l]; ok {
		return false
	}
	if proxy, ok := intent.table.(*localLockTableProxy); ok && len(txn.proxyWaits) > 0 {
		intent.attempts--
		h.tableBindIntents[table] = intent
		return !txn.dropUnusedProxyIntent(proxy, false)
	}
	if intent.attempts > 1 {
		intent.attempts--
		h.tableBindIntents[table] = intent
		return true
	}
	delete(h.tableBindIntents, table)
	return false
}

// iterLockTableBindsLocked visits every table touched by the transaction once.
// Acquired binds take precedence over intents because they are authoritative.
// The caller must hold txn's mutex.
func (txn *activeTxn) iterLockTableBindsLocked(
	fn func(group uint32, table uint64, bind pb.LockTable),
) {
	for group, h := range txn.lockHolders {
		for table, bind := range h.tableBinds {
			fn(group, table, bind)
		}
		for table, intent := range h.tableBindIntents {
			if _, ok := h.tableBinds[table]; !ok {
				fn(group, table, intent.bind)
			}
		}
	}
}

func (txn *activeTxn) lockTableBindsLocked() []pb.LockTable {
	binds := make([]pb.LockTable, 0, len(txn.lockHolders))
	txn.iterLockTableBindsLocked(func(_ uint32, _ uint64, bind pb.LockTable) {
		binds = append(binds, bind)
	})
	return binds
}

func (txn *activeTxn) close(
	txnID []byte,
	commitTS timestamp.Timestamp,
	lockTableFunc func(uint32, uint64) (lockTable, error),
	logger *log.MOLogger,
	mutations ...pb.ExtraMutation,
) error {
	return txn.closeWithContext(
		context.Background(),
		txnID,
		commitTS,
		lockTableFunc,
		logger,
		mutations...,
	)
}

func (txn *activeTxn) closeWithContext(
	ctx context.Context,
	txnID []byte,
	commitTS timestamp.Timestamp,
	lockTableFunc func(uint32, uint64) (lockTable, error),
	logger *log.MOLogger,
	mutations ...pb.ExtraMutation,
) error {
	return txn.closeWithContextInternal(
		ctx,
		txnID,
		commitTS,
		lockTableFunc,
		logger,
		true,
		normalCleanup,
		mutations...,
	)
}

func (txn *activeTxn) closeWithoutFreeWithContext(
	ctx context.Context,
	txnID []byte,
	commitTS timestamp.Timestamp,
	lockTableFunc func(uint32, uint64) (lockTable, error),
	logger *log.MOLogger,
	mutations ...pb.ExtraMutation,
) error {
	return txn.closeWithContextInternal(
		ctx,
		txnID,
		commitTS,
		lockTableFunc,
		logger,
		false,
		normalCleanup,
		mutations...,
	)
}

func (txn *activeTxn) closeWithContextInternal(
	ctx context.Context,
	txnID []byte,
	commitTS timestamp.Timestamp,
	lockTableFunc func(uint32, uint64) (lockTable, error),
	logger *log.MOLogger,
	release bool,
	mode txnCleanupMode,
	mutations ...pb.ExtraMutation,
) error {
	logTxnReadyToClose(logger, txn)

	// cancel all blocked waiters
	txn.cancelBlocks(logger)

	isRemoteTable := txn.remoteService != ""
	canSkipTable := func(isRemoteTable bool, l lockTable) bool {
		if isRemoteTable {
			if _, ok := l.(*remoteLockTable); ok {
				return true
			}
		}
		return false
	}

	n := len(txn.lockHolders)
	// Unknown-commit cleanup can be retried after a bounded remote RPC attempt
	// expires. Keep that path sequential and remove every table only after its
	// unlock succeeds, so a retry never replays a successful local unlock.
	// Normal transaction cleanup retains its existing parallel behavior.
	parallelUnlock := release && n > parallelUnlockTables && ctx.Done() == nil
	var wg sync.WaitGroup
	var firstErr error
	var errMu sync.Mutex
	v2.TxnUnlockTableTotalHistogram.Observe(float64(n))
	for group, h := range txn.lockHolders {
		for table, cs := range h.tableKeys {
			l := h.tableBindIntents[table].table
			var err error
			if l == nil {
				l, err = lockTableFunc(group, table)
			}
			if err != nil {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return ctxErr
				}
				// if a remote transaction, then the corresponding locktable should be local
				// and cannot return an error.
				//
				// or a local transaction holds a lock on remote lock table, but can not get the remote
				// LockTable, it is a bug.
				panic(err)
			}
			if l == nil || canSkipTable(isRemoteTable, l) {
				if !release {
					txn.removeClosedLockTable(group, table, cs)
				}
				continue
			}

			fn := func(table uint64, cs *cowSlice, l lockTable) func() {
				return func() {
					logTxnUnlockTable(
						logger,
						txn,
						table,
					)
					err := unlockTxnTable(ctx, l, txn, cs, commitTS, mode, mutations...)
					// The completion log reads cs before a successful detach releases it.
					logTxnUnlockTableCompleted(
						logger,
						txn,
						table,
						cs,
					)
					if err != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = err
						}
						errMu.Unlock()
					} else if !release {
						txn.removeClosedLockTable(group, table, cs)
					}
					if parallelUnlock {
						wg.Done()
					}
				}
			}

			if parallelUnlock {
				wg.Add(1)
				ants.Submit(fn(table, cs, l))
			} else {
				fn(table, cs, l)()
				if _, busy := firstErr.(proxyReleaseBusy); busy && !release {
					// Leave the contended table in the ledger and let the service
					// wait with closure admission held but txn.Lock released.
					return firstErr
				}
			}
		}
	}

	if parallelUnlock {
		wg.Wait()
	}

	// Row bookkeeping can fail, and a proxy may skip release for a local
	// sharer. Retire any remaining remote attempt via its original route.
	if firstErr == nil {
		for remote := range txn.remoteCutoffs {
			if err := remote.unlockWithContext(ctx, txn, nil, commitTS); err != nil {
				firstErr = err
				break
			}
		}
	}

	if release {
		reuse.Free(txn, nil)
	}
	return firstErr
}

func unlockTxnTable(
	ctx context.Context,
	table lockTable,
	txn *activeTxn,
	rows *cowSlice,
	commitTS timestamp.Timestamp,
	mode txnCleanupMode,
	mutations ...pb.ExtraMutation,
) error {
	if mode == localRollbackCleanup {
		if local, ok := table.(*localLockTable); ok {
			return local.releaseLocks(txn, rows, commitTS, immediateLocalUnlock, nil)
		}
		return ErrLockTimeout
	}
	if mode == resolverCleanup {
		switch table := table.(type) {
		case *localLockTable:
			return table.releaseLocks(txn, rows, commitTS, resolverLocalUnlock, nil, mutations...)
		case *localLockTableProxy:
			return table.releaseLocks(ctx, txn, rows, commitTS, true)
		}
	}
	if unlocker, ok := table.(contextUnlocker); ok {
		return unlocker.unlockWithContext(ctx, txn, rows, commitTS, mutations...)
	}
	table.unlock(txn, rows, commitTS, mutations...)
	return nil
}

// removeClosedLockTable forgets a successfully released table while an
// unknown-commit cleanup is still retryable. activeTxn is held by the caller.
func (txn *activeTxn) removeClosedLockTable(
	group uint32,
	table uint64,
	cs *cowSlice,
) {
	h, ok := txn.lockHolders[group]
	if !ok || h.tableKeys[table] != cs {
		return
	}
	delete(h.tableKeys, table)
	delete(h.tableBinds, table)
	delete(h.uncertainLockKeys, table)
	if len(h.uncertainLockKeys) == 0 {
		h.uncertainLockKeys = nil
	}
	// Keep the intent until the whole transaction closes. It owns the service
	// drain reference even after this table was successfully released during a
	// retryable, multi-table cleanup.
	cs.close()
	if len(h.tableKeys) == 0 && len(h.tableBinds) == 0 &&
		len(h.tableBindIntents) == 0 {
		delete(txn.lockHolders, group)
	}
}

// The caller holds txn.Lock. A closer that races a sent request keeps this
// generation registered and waits for the callback to finish recording it.
func (txn *activeTxn) joinRemoteLocksLocked(ctx context.Context) error {
	txn.beginClosingLocked()
	if !txn.hasPendingRemoteWork() {
		return nil
	}
	if txn.remoteDrained == nil {
		txn.remoteDrained = make(chan struct{})
	}
	idle := txn.remoteDrained
	txn.Unlock()
	var err error
	select {
	case <-idle:
	case <-ctx.Done():
		err = ctx.Err()
	}
	txn.Lock()
	return err
}

// All of these counters and channels are protected by txn.Lock.
func (txn *activeTxn) hasPendingRemoteWork() bool {
	return txn.remoteInFlight != 0 || txn.handoffWaiters != 0
}

func (txn *activeTxn) beginClosingLocked() {
	txn.closing.Store(true)
	txn.stopHandoffWaitsLocked()
}

func (txn *activeTxn) markDeadlockLocked() {
	txn.deadlockFound = true
	txn.stopHandoffWaitsLocked()
}

func (txn *activeTxn) stopHandoffWaitsLocked() {
	if txn.handoffStop != nil {
		close(txn.handoffStop)
		txn.handoffStop = nil
	}
}

func (txn *activeTxn) pinHandoffWaitLocked() <-chan struct{} {
	if txn.handoffStop == nil {
		txn.handoffStop = make(chan struct{})
	}
	txn.handoffWaiters++
	return txn.handoffStop
}

func (txn *activeTxn) finishHandoffWaitLocked() {
	txn.handoffWaiters--
	if txn.handoffWaiters == 0 {
		txn.handoffStop = nil
	}
	txn.notifyRemoteDrainedLocked()
}

// Only grant-producing work participates in this notification. A promotion
// waiting on it keeps its separate lifetime pin until it reacquires txn.Lock.
func (txn *activeTxn) remoteIdleLocked() <-chan struct{} {
	if txn.remoteIdle == nil {
		txn.remoteIdle = make(chan struct{})
	}
	return txn.remoteIdle
}

func (txn *activeTxn) notifyRemoteDrainedLocked() {
	if !txn.hasPendingRemoteWork() && txn.remoteDrained != nil {
		close(txn.remoteDrained)
		txn.remoteDrained = nil
	}
}

func (txn *activeTxn) retainRemoteCleanup(remote *remoteLockTable, cutoff int64) {
	if txn.remoteCutoffs == nil {
		txn.remoteCutoffs = make(map[*remoteLockTable]int64)
	}
	txn.remoteCutoffs[remote] = max(txn.remoteCutoffs[remote], cutoff)
}

func (txn *activeTxn) startRemoteLock(owner *remoteLockTable) {
	txn.remoteInFlight++
	if txn.remoteInFlight != 1 {
		// Never infer which request remains after concurrent calls finish.
		owner = nil
	}
	txn.waitOwner = owner
}

func (txn *activeTxn) finishRemoteLock() {
	txn.waitOwner = nil
	txn.remoteInFlight--
	if txn.remoteInFlight == 0 && txn.remoteIdle != nil {
		close(txn.remoteIdle)
		txn.remoteIdle = nil
	}
	txn.notifyRemoteDrainedLocked()
}

func (txn *activeTxn) reset() {
	for g, h := range txn.lockHolders {
		for table, cs := range h.tableKeys {
			cs.close()
			delete(h.tableKeys, table)
		}
		for table := range h.tableBinds {
			delete(h.tableBinds, table)
		}
		for table := range h.tableBindIntents {
			delete(h.tableBindIntents, table)
		}
		delete(txn.lockHolders, g)
	}

	txn.generation.Add(1)
	txn.firstWaitGeneration = 0
	txn.slowGrantUntil = 0
	txn.waitOwner = nil
	txn.txnID = nil
	txn.txnKey = ""
	txn.blockedWaiters = txn.blockedWaiters[:0]
	txn.remoteService = ""
	txn.deadlockFound = false
	if fence := txn.bindFence.Swap(nil); fence != nil && fence != fencedWithoutSubscriber {
		fence.cancel(ErrTxnNotFound)
	}
	txn.closing.Store(false)
	clear(txn.remoteCutoffs)
}

func (txn *activeTxn) abort(
	waitTxn pb.WaitTxn,
	err error,
	d *detector,
) {
	txn.Lock()
	defer txn.Unlock()

	// A confirmed abort can arrive after the wait has been removed. Do
	// not require a live waiter, but reject messages from a previous use
	// of the same ID before claiming suppression for the new transaction.
	if gen := waitTxn.WaitGeneration; gen != 0 && (txn.firstWaitGeneration == 0 || gen < txn.firstWaitGeneration) {
		return
	}
	if !bytes.Equal(txn.txnID, waitTxn.TxnID) || !d.claimAbort(txn.txnID) {
		return
	}
	logAbortDeadLock(d.logger, waitTxn, txn)
	txn.markDeadlockLocked()
	if len(txn.blockedWaiters) == 0 {
		return
	}
	for _, w := range txn.blockedWaiters {
		w.notify(notifyValue{err: err}, d.logger)
	}
}

func (txn *activeTxn) fenceByBindChanged(bind pb.LockTable, logger *log.MOLogger) bool {
	txn.Lock()
	defer txn.Unlock()
	return txn.fenceByBindChangedLocked(bind, logger)
}

func (txn *activeTxn) fenceByBindChangedLocked(bind pb.LockTable, logger *log.MOLogger) bool {
	h, ok := txn.lockHolders[bind.Group]
	if !ok {
		return false
	}
	actual, actualOK := h.tableBinds[bind.Table]
	intent, intentOK := h.tableBindIntents[bind.Table]
	if proxy, ok := intent.table.(*localLockTableProxy); ok && len(txn.proxyWaits) > 0 && intent.bind.Changed(bind) && txn.dropUnusedProxyIntent(proxy, true) {
		return false
	}
	if (!actualOK || !actual.Changed(bind)) &&
		(!intentOK || !intent.bind.Changed(bind)) {
		return false
	}

	// Only outstanding attempts can still prove that the old owner
	// rejected the lock. Keep the original route until they settle.
	if !actualOK && len(txn.remoteCutoffs) == 0 && hasNewLockOwner(intent.bind, bind) &&
		txn.onlyPendingRemoteLocks(intent) {
		intent.ownerChanged = true
		h.tableBindIntents[bind.Table] = intent
		return false
	}

	txn.markBindChangedLocked(logger)
	return true
}

// Each RPC reports its own outcome, while all followers of a shared request
// observe the same rejection. Passive promotion waits cannot prove rejection
// of a pending grant on this table.
func (txn *activeTxn) onlyPendingRemoteLocks(intent lockTableIntent) bool {
	if txn.handoffWaiters != 0 || txn.remoteInFlight == 0 || txn.remoteInFlight != int(intent.attempts)+len(txn.proxyWaits) || intent.remoteTable() == nil {
		return false
	}
	for _, batch := range txn.proxyWaits {
		if batch.proxy != intent.table {
			return false
		}
	}
	return true
}

func (txn *activeTxn) markBindChangedLocked(logger *log.MOLogger) {
	txn.markFenced()
	txn.stopHandoffWaitsLocked()
	if len(txn.blockedWaiters) > 0 {
		err := moerr.NewLockTableBindChangedForFencedTxnNoCtx()
		for _, w := range txn.blockedWaiters {
			w.notify(notifyValue{err: err}, logger)
		}
	}
}

func (txn *activeTxn) cancelBlocks(
	logger *log.MOLogger,
) {
	waiters := txn.blockedWaiters
	txn.blockedWaiters = txn.blockedWaiters[:0]
	for i, w := range waiters {
		waiters[i] = nil
		w.notify(notifyValue{err: ErrTxnNotFound}, logger)
		w.close("cancelBlocks", logger)
	}
}

func (txn *activeTxn) clearBlocked(w *waiter, logger *log.MOLogger) {
	newBlockedWaiters := txn.blockedWaiters[:0]
	for _, v := range txn.blockedWaiters {
		if v != w {
			newBlockedWaiters = append(newBlockedWaiters, v)
		} else {
			w.close("clearBlocked", logger)
		}
	}
	txn.blockedWaiters = newBlockedWaiters
}

func (txn *activeTxn) closeBlockWaiters(logger *log.MOLogger) {
	for _, w := range txn.blockedWaiters {
		w.close("closeBlockWaiters", logger)
	}
	txn.blockedWaiters = txn.blockedWaiters[:0]
}

func (txn *activeTxn) setBlocked(
	w *waiter,
	logger *log.MOLogger,
) {
	if w == nil {
		panic("invalid waiter")
	}
	if !w.casStatus(ready, blocking, logger) {
		panic(fmt.Sprintf("invalid waiter status %d, %s", w.getStatus(), w))
	}
	if txn.firstWaitGeneration == 0 {
		txn.firstWaitGeneration = w.waitGeneration.Load()
	}
	w.ref("activeTxn setBlocked", logger)
	txn.blockedWaiters = append(txn.blockedWaiters, w)
}

func (txn *activeTxn) isRemoteLocked() bool {
	return txn.remoteService != ""
}

func (txn *activeTxn) incLockTableRef(m map[uint32]map[uint64]uint64, serviceID string) {
	txn.RLock()
	defer txn.RUnlock()
	txn.iterLockTableBindsLocked(func(_ uint32, _ uint64, l pb.LockTable) {
		if serviceID == l.ServiceID {
			if _, ok := m[l.Group]; !ok {
				m[l.Group] = make(map[uint64]uint64, 1024)
			}
			m[l.Group][l.Table]++
		}
	})
}

// ============================================================================================================================
// the above methods are called in the Lock and Unlock processes, where txn holds the mutex at the beginning of the process.
// The following methods are called concurrently in processes that are concurrent with the Lock and Unlock processes.
// ============================================================================================================================

// A key snapshot can outlive its transaction. Only reset retires a
// generation. Closing, fencing and choosing a victim do not release locks.
var errWaitSnapshotRetired = moerr.NewInternalErrorNoCtx("wait graph snapshot retired")

func (txn *activeTxn) fetchWhoWaitingMe(
	ctx context.Context,
	serviceID string,
	txnID []byte,
	waiters func(pb.WaitTxn, string) bool,
	lockTableFunc func(context.Context, uint32, uint64) (lockTable, error)) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	txn.RLock()
	// txn already closed
	if !bytes.Equal(txn.txnID, txnID) {
		txn.RUnlock()
		return true, nil
	}
	// if this is a remote transaction, meaning that all the information is in the
	// remote, we need to execute the logic.
	if txn.isRemoteLocked() {
		txn.RUnlock()
		panic("can not fetch waiting txn on remote txn")
	}

	groups := make([]uint32, 0, len(txn.lockHolders))
	tables := make([]uint64, 0, len(txn.lockHolders))
	lockKeys := make([]*fixedSlice, 0, len(txn.lockHolders))
	uncertainLockKeys := make([]map[string]struct{}, 0, len(txn.lockHolders))
	for g, m := range txn.lockHolders {
		for table, cs := range m.tableKeys {
			tables = append(tables, table)
			lockKeys = append(lockKeys, cs.slice())
			groups = append(groups, g)
			var uncertainCopy map[string]struct{}
			if uncertain := m.uncertainLockKeys[table]; len(uncertain) > 0 {
				uncertainCopy = make(map[string]struct{}, len(uncertain))
				for key := range uncertain {
					uncertainCopy[key] = struct{}{}
				}
			}
			uncertainLockKeys = append(uncertainLockKeys, uncertainCopy)
		}
	}

	wt := txn.toWaitTxn(serviceID, true)
	generation := txn.generation.Load()
	txn.RUnlock()

	defer func() {
		for _, cs := range lockKeys {
			cs.unref()
		}
	}()

	for idx, table := range tables {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if txn.generation.Load() != generation {
			return false, errWaitSnapshotRetired
		}
		l, err := lockTableFunc(ctx, groups[idx], table)
		if err != nil {
			// if a remote transaction, then the corresponding locktable should be local
			// and cannot return an error.
			//
			// or a local transaction holds a lock on remote lock table, but can not get
			// the remote LockTable, it is a bug.
			return false, err
		}
		if l == nil {
			continue
		}

		locks := lockKeys[idx]
		hasDeadLock := false
		var fetchErr error
		waiterAddress := l.getBind().ServiceID
		locks.iter(func(lockKey []byte) bool {
			if err := ctx.Err(); err != nil {
				fetchErr = err
				return false
			}
			// Never take the transaction lock across a lookup. Recheck before
			// dispatch so even a remote scan stops after its in-flight key.
			if txn.generation.Load() != generation {
				fetchErr = errWaitSnapshotRetired
				return false
			}
			if _, ok := uncertainLockKeys[idx][util.UnsafeBytesToString(lockKey)]; ok {
				return true
			}
			if err := l.getLock(
				ctx,
				lockKey,
				wt,
				func(lock Lock) {
					lock.waiters.iter(func(w *waiter) bool {
						// Completed or already-notified waiters can remain in the
						// lock queue until the holder releases the lock. They no
						// longer represent wait-for edges and must not participate
						// in deadlock detection.
						// A promotion waits on the other holders of its row.
						if !w.isBlocking() || w.isTxn(txnID) {
							return true
						}
						hasDeadLock = !waiters(w.waitTxn(), waiterAddress)
						return !hasDeadLock
					})
				}); err != nil {
				fetchErr = err
				return false
			}
			return !hasDeadLock
		})
		if fetchErr != nil {
			return false, fetchErr
		}

		if err := ctx.Err(); err != nil {
			return false, err
		}
		if txn.generation.Load() != generation {
			return false, errWaitSnapshotRetired
		}
		if hasDeadLock {
			return false, nil
		}
	}
	return true, nil
}

func (txn *activeTxn) toWaitTxn(serviceID string, locked bool) pb.WaitTxn {
	if !locked {
		txn.RLock()
		defer txn.RUnlock()
	}

	v := txn.remoteService
	if v == "" {
		v = serviceID
	}
	return pb.WaitTxn{TxnID: txn.txnID, CreatedOn: v}
}

func (txn *activeTxn) getID() []byte {
	txn.RLock()
	defer txn.RUnlock()
	return txn.txnID
}

func (txn *activeTxn) getHoldLocksLocked(group uint32) *tableLockHolder {
	h, ok := txn.lockHolders[group]
	if ok {
		return h
	}
	h = &tableLockHolder{
		tableKeys:        make(map[uint64]*cowSlice),
		tableBinds:       make(map[uint64]pb.LockTable),
		tableBindIntents: make(map[uint64]lockTableIntent),
	}
	txn.lockHolders[group] = h
	return h
}
