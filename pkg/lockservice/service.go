// Copyright 2022 Matrix Origin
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
	"hash/crc64"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"github.com/matrixorigin/matrixone/pkg/util/list"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"go.uber.org/zap"
)

// WithWait setup wait func to wait some condition ready
func WithWait(wait func(context.Context) error) Option {
	return func(s *service) {
		s.option.wait = wait
	}
}

type service struct {
	txnClosureAdmissions  [txnClosureAdmissionShards]txnClosureAdmissionShard
	cfg                   Config
	serviceID             string
	tableGroups           *lockTableHolders
	activeTxnHolder       activeTxnHolder
	fsp                   *fixedSlicePool
	deadlockDetector      *detector
	events                *waiterEvents
	unknownCommitResolver *unknownCommitResolver
	recovery              recoveryGate
	rejoin                sourceRejoin
	clock                 clock.Clock
	stopper               *stopper.Stopper
	stopOnce              sync.Once
	closeErr              error
	lifecycle             struct {
		sync.RWMutex
		closing            bool
		ctx                context.Context
		cancel             context.CancelFunc
		operations         sync.WaitGroup
		resolverAdmissions sync.WaitGroup
	}
	// lockWaitCeilingWarned prevents a large explicit timeout from logging on
	// every lock operation. The metric still counts every clamped request.
	lockWaitCeilingWarned atomic.Bool
	bindChangeMu          sync.RWMutex
	fetchWhoWaitingListC  chan who
	logger                *log.MOLogger
	commitSequence        atomic.Uint64
	forwardBindResolvers  atomic.Int32

	allocatorVersionMu         sync.Mutex
	lastAllocatorState         atomic.Pointer[allocatorState] // immutable snapshot for requests
	supersededAllocatorIDs     map[string]struct{}
	supersededAllocatorIDOrder []string

	remote struct {
		client Client
		server Server
		keeper LockTableKeeper
	}

	mu struct {
		sync.RWMutex
		restartTime        timestamp.Timestamp
		status             pb.Status
		lockAdmissions     uint64
		preDrainAdmissions uint64
		txnClosures        uint64
		drainSnapshotReady bool
		groupTables        [][]pb.LockTable
		lockTableRef       map[uint32]map[uint64]uint64
		allocating         map[uint32]map[uint64]chan struct{}
	}

	option struct {
		wait                      func(context.Context) error
		beforeRemoteLockBindCheck func()
		serverOpts                []ServerOption
	}
}

const maxSupersededAllocatorIDs = 64

var _ CommitSequenceProvider = (*service)(nil)

// NextCommitSequence returns a non-zero sequence scoped to this lockservice
// incarnation. serviceID also includes the process creation time, so a restart
// gets a distinct source identity at TN.
func (s *service) NextCommitSequence() uint64 {
	sequence := s.commitSequence.Add(1)
	if sequence != 0 {
		return sequence
	}
	return s.commitSequence.Add(1)
}

// NewLockService create a lock service instance
func NewLockService(
	cfg Config,
	opts ...Option) LockService {
	cfg.Validate()
	s := &service{
		// If a cn with the same uuid is restarted within a short period of time, it will lead to
		// the possibility that the remote locks will not be released, because the heartbeat timeout
		// of a remote lockservice cannot be detected. To solve this problem we use uuid+create-time
		// as service id, then a cn reboot with the same uuid will also be considered as not a same
		// lockservice.
		serviceID: getServiceIdentifier(cfg.ServiceID, time.Now().UnixNano()),
		cfg:       cfg,
		fsp:       newFixedSlicePool(int(cfg.MaxFixedSliceSize)),
		stopper: stopper.NewStopper("lock-service",
			stopper.WithLogger(getLogger(cfg.ServiceID).RawLogger())),
		fetchWhoWaitingListC: make(chan who, 10240),
		logger:               getLogger(cfg.ServiceID),
	}
	s.lifecycle.ctx, s.lifecycle.cancel = context.WithCancel(context.Background())

	for _, opt := range opts {
		opt(s)
	}

	s.tableGroups = &lockTableHolders{service: s.serviceID, logger: s.logger, holders: map[uint32]*lockTableHolder{}}
	s.mu.allocating = make(map[uint32]map[uint64]chan struct{})
	s.mu.lockTableRef = make(map[uint32]map[uint64]uint64)
	s.deadlockDetector = newDeadlockDetector(
		s.logger,
		s.fetchTxnWaitingList,
		s.abortDeadlockTxn,
	)
	s.deadlockDetector.edgeService = s
	s.clock = runtime.ServiceRuntime(cfg.ServiceID).Clock()

	s.rejoin.latest.Store(&retirementSample{sent: time.Now()})
	s.initRemote()
	s.unknownCommitResolver = newUnknownCommitResolver(s)
	s.events = newWaiterEvents(eventsWorkers, s.deadlockDetector, s.activeTxnHolder, s.cfg.RemoteLockTimeout.Duration, s.unlockRemoteOrphan, s.logger)
	s.events.start()
	for i := 0; i < fetchWhoWaitingListTaskCount; i++ {
		_ = s.stopper.RunTask(s.handleFetchWhoWaitingMe)
	}
	logLockServiceStartSucc(s.logger, s.serviceID)
	return s
}

func (s *service) Lock(
	ctx context.Context,
	tableID uint64,
	rows [][]byte,
	txnID []byte,
	options pb.LockOptions) (pb.Result, error) {
	if err := ctx.Err(); err != nil {
		return pb.Result{}, err
	}
	options = s.applyLockWaitTimeoutCeiling(options)
	if lockWaitDeadlineExpired(options, time.Now()) {
		return pb.Result{}, ErrLockTimeout
	}

	admission, admitted := s.beginLockAdmission(txnID, options, tableID, rows, options.ForwardTo == "")
	if !admitted {
		if err := s.checkFencedTxn(txnID); err != nil {
			return pb.Result{}, err
		}
		return pb.Result{}, moerr.NewNewTxnInCNRollingRestart()
	}
	defer func() {
		if admission.sourceTxn.pendingBinds != 0 {
			s.activeTxnHolder.discardSourceBind(txnID, admission.sourceTxn.bindStamp)
		}
		s.endLockAdmission(admission)
	}()
	ctx, cancelServiceClose := contextWithServiceClose(ctx, admission.serviceCtx)
	defer cancelServiceClose()

	v2.TxnLockTotalCounter.Inc()
	options.Validate(rows)

	start := time.Now()
	defer func() {
		v2.TxnAcquireLockDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	if err := s.wait(ctx); err != nil {
		return pb.Result{}, err
	}
	if err := ctx.Err(); err != nil {
		return pb.Result{}, err
	}
	// Service admission/bind work may consume the remaining budget after the
	// entry check. Recheck before dispatch so a delayed hop cannot restart or
	// transmit an already exhausted absolute deadline.
	if lockWaitDeadlineExpired(options, time.Now()) {
		return pb.Result{}, ErrLockTimeout
	}

	// FIXME(fagongzi): too many mem alloc in trace
	ctx, span := trace.Debug(ctx, "lockservice.lock")
	defer span.End()

	if options.ForwardTo != "" {
		return s.forwardLock(ctx, tableID, rows, txnID, options)
	}

	bindCtx, cancel := newLockWaitContext(ctx, options)
	if cancel != nil {
		defer cancel()
	}
	l, err := s.getLockTableWithCreateContext(
		bindCtx,
		options.Group,
		tableID,
		rows,
		options.Sharding,
		txnID,
		false)
	if err != nil {
		return pb.Result{}, err
	}
	if err := bindCtx.Err(); err != nil {
		return pb.Result{}, lockWaitContextError(bindCtx, err)
	}
	// Binding can finish concurrently with the deadline. Recheck after it
	// returns so an uncontended local table cannot admit an expired request.
	if lockWaitDeadlineExpired(options, time.Now()) {
		return pb.Result{}, ErrLockTimeout
	}
	source := admission.sourceTxn
	if source.pendingBinds != 0 {
		source = s.activeTxnHolder.completeSourceBind(txnID, source.bindStamp)
		admission.sourceTxn.pendingBinds = 0
		if source.txn == nil {
			return pb.Result{}, ErrTxnNotFound
		}
	}
	txn := source.txn

	s.bindChangeMu.RLock()
	// All txn lock op must be serial. And avoid dead lock between doAcquireLock
	// and getLock. The doAcquireLock and getLock operations of the same transaction
	// will be concurrent (deadlock detection), which may lead to a deadlock in mutex.
	txn.Lock()
	if txn.closing.Load() || txn.generation.Load() != source.generation || !bytes.Equal(txn.txnID, txnID) {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		return pb.Result{}, ErrTxnNotFound
	}
	if txn.deadlockFound {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		return pb.Result{}, ErrDeadLockDetected
	}
	if txn.isFenced() {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		return pb.Result{}, moerr.NewLockTableBindChangedForFencedTxnNoCtx()
	}
	if err := ctx.Err(); err != nil {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		return pb.Result{}, err
	}

	// it needs to inc table bind ref when set restart cn
	bind := l.getBind()
	current := s.tableGroups.get(bind.Group, bind.Table)
	if !sameLockTableForTxn(current, l) {
		err := s.bindChangeError(txn, bind, current)
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		return pb.Result{}, err
	}
	if txn.fenceReplacedLockTableLocked(bind, l, s.logger) {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		return pb.Result{}, moerr.NewLockTableBindChangedForFencedTxnNoCtx()
	}

	if txn.lockTableBindTouched(bind, l) &&
		bind.ServiceID == s.serviceID &&
		!admission.consume(bind) {
		s.incRef(bind.Group, bind.Table)
	}
	s.bindChangeMu.RUnlock()
	defer txn.Unlock()

	var result pb.Result
	l.lock(
		ctx,
		txn,
		rows,
		LockOptions{LockOptions: options},
		func(r pb.Result, e error) {
			result = r
			err = e
		})
	isConflictOrReject := moerr.IsMoErrCode(err, moerr.ErrLockConflict) ||
		(options.ExactRows && moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	if err == nil || isConflictOrReject {
		if e := s.checkBindChangedBeforeLockSuccess(txn, txnID, l, isConflictOrReject); e != nil {
			result = pb.Result{}
			err = e
		}
	} else if err == ErrLockTableBindChanged && bind.ServiceID != s.serviceID {
		err = s.bindChangeError(txn, bind, s.tableGroups.get(bind.Group, bind.Table))
	}
	return result, err
}

// Allocator invalidation can bump the version without publishing a new owner.
func hasNewLockOwner(old, next pb.LockTable) bool {
	return next.Valid && next.ServiceID != "" && next.ServiceID != old.ServiceID
}

// A request that never started or was definitively rejected has no remaining
// intent. Held locks, uncertain delivery and sibling attempts retain theirs.
func (s *service) bindChangeError(txn *activeTxn, old pb.LockTable, current lockTable) error {
	if txn.isFenced() {
		return moerr.NewLockTableBindChangedForFencedTxnNoCtx()
	}
	if old.ServiceID == s.serviceID || current == nil || !hasNewLockOwner(old, current.getBind()) {
		return ErrLockTableBindChanged
	}
	if h := txn.lockHolders[old.Group]; h != nil {
		if _, pending := h.tableBindIntents[old.Table]; pending {
			return ErrLockTableBindChanged
		}
	}
	return ErrLockTableOwnerChanged
}

// applyLockWaitTimeoutCeiling bounds missing or oversized wait budgets and
// puts the effective absolute deadline in the returned options. Carrying that
// deadline keeps local-to-remote/forward hops on one budget. Lock receives
// options by value, so callers that retry by invoking Lock again must propagate
// their own deadline; this service-side safety net cannot update their copy.
func (s *service) applyLockWaitTimeoutCeiling(options pb.LockOptions) pb.LockOptions {
	ceiling := s.cfg.MaxLockWaitDuration.Duration
	if ceiling <= 0 {
		return options
	}
	// LockWaitTimeout is encoded as whole seconds. Round up so a positive
	// sub-second ceiling or remaining budget never becomes an unbounded zero.
	seconds := int64(ceiling / time.Second)
	if ceiling%time.Second != 0 {
		seconds++
	}
	if seconds <= 0 {
		seconds = 1
	}

	now := time.Now()
	requested := options.LockWaitTimeout
	effectiveSeconds := requested
	if effectiveSeconds <= 0 || effectiveSeconds > seconds {
		effectiveSeconds = seconds
	}
	effectiveDeadline := now.Add(time.Duration(effectiveSeconds) * time.Second)
	if options.LockWaitDeadline > 0 {
		callerDeadline := time.Unix(0, options.LockWaitDeadline)
		if callerDeadline.Before(effectiveDeadline) {
			effectiveDeadline = callerDeadline
			remaining := effectiveDeadline.Sub(now)
			if remaining <= 0 {
				// Keep an exhausted absolute budget exhausted. Consumers use the
				// deadline as the authority and service entry rejects it before a
				// waiter can enter the queue.
				effectiveSeconds = 0
			} else {
				effectiveSeconds = int64(remaining / time.Second)
				if remaining%time.Second != 0 {
					effectiveSeconds++
				}
			}
		}
	}
	options.LockWaitTimeout = effectiveSeconds
	options.LockWaitDeadline = effectiveDeadline.UnixNano()

	if requested > seconds {
		v2.TxnLockWaitTimeoutCeilingClampedCounter.Inc()
		if s.lockWaitCeilingWarned.CompareAndSwap(false, true) && s.logger != nil {
			s.logger.Warn("lock wait timeout exceeds lockservice safety ceiling; request was clamped",
				zap.Int64("requested-seconds", requested),
				zap.Duration("max-lock-wait-duration", ceiling),
				zap.Int64("effective-seconds", effectiveSeconds),
				zap.Time("effective-deadline", effectiveDeadline))
		}
	}
	return options
}

func lockWaitDeadlineExpired(options pb.LockOptions, now time.Time) bool {
	return options.LockWaitDeadline > 0 &&
		!now.Before(time.Unix(0, options.LockWaitDeadline))
}

// newLockWaitContext makes lock-table binding/allocation consume the same
// absolute budget as the subsequent lock wait. Unlike newLockRPCContext, it
// intentionally adds no transport slack: binding is part of the lock budget.
func newLockWaitContext(
	ctx context.Context,
	options pb.LockOptions,
) (context.Context, context.CancelFunc) {
	if options.LockWaitDeadline > 0 {
		return context.WithDeadlineCause(
			ctx,
			time.Unix(0, options.LockWaitDeadline),
			ErrLockTimeout)
	}
	if options.LockWaitTimeout > 0 {
		return context.WithTimeoutCause(
			ctx,
			time.Duration(options.LockWaitTimeout)*time.Second,
			ErrLockTimeout)
	}
	return ctx, nil
}

// lockWaitContextError preserves an earlier caller cancellation/deadline, but
// normalizes expiry of the lock budget to the public MySQL 1205 sentinel.
func lockWaitContextError(ctx context.Context, err error) error {
	if context.Cause(ctx) == ErrLockTimeout {
		return ErrLockTimeout
	}
	return err
}

func (s *service) Unlock(
	ctx context.Context,
	txnID []byte,
	commitTS timestamp.Timestamp,
	mutations ...pb.ExtraMutation) error {
	for {
		err := s.unlockTransaction(context.Background(), txnID, commitTS, normalCleanup, mutations...)
		if !moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade) {
			return err
		}
		// A replacement could not reserve its ledger. Retry outside the
		// transaction and proxy locks so another local holder can finish.
		time.Sleep(remoteRetryInitialBackoff)
	}
}

type txnCleanupMode uint8

const (
	normalCleanup txnCleanupMode = iota
	resolverCleanup
	localRollbackCleanup
	remoteOrphanCleanup
)

func (s *service) unlockRemoteOrphan(ctx context.Context, id []byte, ts timestamp.Timestamp, _ ...pb.ExtraMutation) error {
	waitTxn := pb.WaitTxn{TxnID: id}
	entry := s.activeTxnHolder.peekTxn(id)
	if entry.txn != nil {
		waitTxn.CreatedOn = entry.remoteService
		if holder, ok := s.activeTxnHolder.(*mapBasedTxnHolder); ok {
			if binds, protected := holder.proxySharedBinds(waitTxn); protected && len(binds) > 0 {
				for i := range binds {
					s.tryRetiredSource(waitTxn, binds[i])
				}
				return nil
			}
		}
	}
	return s.unlockTransaction(ctx, id, ts, remoteOrphanCleanup)
}

func (s *service) unlockTransaction(
	ctx context.Context, txnID []byte, commitTS timestamp.Timestamp, mode txnCleanupMode, mutations ...pb.ExtraMutation,
) error {
	return s.unlockTransactionWithContext(func(serviceCtx context.Context) (context.Context, context.CancelFunc) {
		return contextWithServiceClose(ctx, serviceCtx)
	}, txnID, commitTS, mode, mutations...)
}

func (s *service) unlockTransactionWithContext(
	newContext func(context.Context) (context.Context, context.CancelFunc),
	txnID []byte,
	commitTS timestamp.Timestamp,
	mode txnCleanupMode,
	mutations ...pb.ExtraMutation,
) error {
	serviceCtx, admitted := s.beginTxnClosure()
	if !admitted {
		return nil
	}
	defer s.endTxnClosure()

	ctx, cancel := newContext(serviceCtx)
	defer cancel()
	start := time.Now()
	defer func() {
		v2.TxnUnlockDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	if err := s.wait(ctx); err != nil {
		return err
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	closure, err := s.acquireTxnClosureAdmission(ctx, txnID, mutations)
	if err != nil {
		return err
	}
	defer closure.release()
	// Keep the holder discoverable while releasing its locks. An Unlock
	// retry must not acknowledge an empty holder before release finishes.
	entry := s.activeTxnHolder.lookupClosingTxn(txnID)
	txn := entry.txn
	if txn == nil {
		return nil
	}

	if mode != normalCleanup {
		if !txn.TryLock() {
			return ErrLockTimeout
		}
	} else {
		txn.Lock()
	}
	defer txn.Unlock()
	if entry.generation != txn.generation.Load() || !bytes.Equal(txn.txnID, txnID) {
		return nil
	}

	// A handoff can arrive during CannotCommit. A fence for the
	// representative cannot authorize release for the other readers.
	if mode == remoteOrphanCleanup {
		if txn.remoteService == "" || txn.hasPendingRemoteWork() || txn.representsReaders() {
			return ErrLockTimeout
		}
		mode = normalCleanup
	}
	if mode == localRollbackCleanup && !s.canCloseRollbackLocallyLocked(txn) {
		return ErrLockTimeout
	}
	defer logUnlockTxn(s.logger, txn)()
	if mode == resolverCleanup && txn.hasPendingRemoteWork() {
		txn.beginClosingLocked()
		return ErrLockTimeout
	}
	if err := txn.joinRemoteLocksLocked(ctx); err != nil {
		return err
	}
	if entry.generation != txn.generation.Load() || !bytes.Equal(txn.txnID, txnID) {
		return nil
	}
	binds := txn.lockTableBindsLocked()
	for {
		err := txn.closeWithContextInternal(ctx, txnID, commitTS, func(group uint32, table uint64) (lockTable, error) {
			return s.getLockTable(ctx, group, table)
		}, s.logger, false, mode, mutations...)
		busy, waiting := err.(proxyReleaseBusy)
		if !waiting {
			if err != nil {
				return err
			}
			break
		}
		// The source closure admission remains held and closing forbids new
		// grants. Let admitted Lock callers reject this generation and release
		// bindChangeMu before the busy proxy's owner refreshes its binding.
		txn.Unlock()
		select {
		case <-busy.done:
		case <-ctx.Done():
		}
		txn.Lock()
		if entry.generation != txn.generation.Load() || !bytes.Equal(txn.txnID, txnID) {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Re-read the remaining ledger, including the original proxy routes.
	}
	s.reduceCanMoveGroupTables(binds)
	s.deadlockDetector.txnClosed(txnID)
	s.activeTxnHolder.deleteActiveTxn(txnID)
	s.tryCompleteDrain()
	reuse.Free(txn, nil)
	return nil
}

// Allow short mutex holds to finish within one RPC, but yield the worker
// when cleanup contends beyond a small fraction of its send budget.
func tryRemoteUnlockMutex(mu *sync.RWMutex) bool {
	if mu.TryLock() {
		return true
	}
	deadline := time.Now().Add(time.Millisecond)
	for {
		time.Sleep(25 * time.Microsecond)
		if mu.TryLock() {
			return true
		}
		if !time.Now().Before(deadline) {
			return false
		}
	}
}

// unlockRemoteTable uses the same txn mutex as owner-wide Unlock. Proxy
// mutations and drain references belong to one table, even when an owner
// serves several tables for the same transaction.
func (s *service) unlockRemoteTable(ctx context.Context, bind pb.LockTable, req pb.UnlockRequest) error {
	return s.releaseRemoteTable(ctx, bind, req, nil)
}

// Both a remote table unlock and a retirement proof authorize a single
// binding. Keep the remaining grants and their drain references in the
// holder until each has its own release.
func (s *service) releaseRemoteTable(ctx context.Context, bind pb.LockTable, req pb.UnlockRequest, recovery *recoveryTarget) error {
	serviceCtx, admitted := s.beginTxnClosure()
	if !admitted {
		return ErrLockTableBindChanged
	}
	defer s.endTxnClosure()
	ctx, cancel := contextWithServiceClose(ctx, serviceCtx)
	defer cancel()
	if err := s.wait(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if cutoff := req.AdmissionDeadline; cutoff > 0 && !s.activeTxnHolder.retireRemoteAdmission(req.TxnID, cutoff) {
		return ErrLockTimeout
	}
	closure, err := s.acquireTxnClosureAdmission(ctx, req.TxnID, req.Mutations)
	if err != nil {
		return err
	}
	defer closure.release()
	txn := s.activeTxnHolder.getActiveTxn(req.TxnID, false, "")
	if txn == nil {
		return nil
	}
	// A timed-out sender can proceed to another transaction. Leave this
	// holder in place and let cleanup retry instead of pinning an RPC worker.
	if !tryRemoteUnlockMutex(txn.RWMutex) {
		return ErrLockTimeout
	}
	defer txn.Unlock()
	if !bytes.Equal(txn.txnID, req.TxnID) {
		return nil
	}
	// The TN round trip and closure admission can race holder reuse, a
	// delayed lock or a handoff. Recheck before changing any holder state.
	if recovery != nil && !recovery.matchesLocked(txn) {
		return nil
	}
	defer func() {
		if len(txn.lockHolders) == 0 {
			s.deadlockDetector.txnClosed(req.TxnID)
			s.activeTxnHolder.deleteActiveTxn(req.TxnID)
			s.tryCompleteDrain()
			reuse.Free(txn, nil)
		}
	}()
	txn.beginClosingLocked()
	h := txn.lockHolders[bind.Group]
	if h == nil {
		return nil
	}
	intent, ownsRef := h.tableBindIntents[bind.Table]
	recorded, holdsTable := h.tableBinds[bind.Table]
	if !holdsTable {
		recorded = intent.bind
	}
	if !holdsTable && !ownsRef {
		return nil
	}
	if !recorded.Equal(bind) {
		return ErrLockTableBindChanged
	}

	// Wake owner waiters before exposing a released table. Any competing
	// resumed handler must recheck its context and holder generation.
	txn.cancelBlocks(s.logger)
	if keys := h.tableKeys[bind.Table]; keys != nil {
		table := intent.table
		if table == nil {
			table = s.tableGroups.get(bind.Group, bind.Table)
			if table == nil || !table.getBind().Equal(bind) {
				return ErrLockTableBindChanged
			}
		}
		local, ok := table.(*localLockTable)
		if !ok {
			return ErrLockTableBindChanged
		}
		if err := local.releaseLocks(txn, keys, req.CommitTS, handoffLocalUnlock, s.incRef, req.Mutations...); err != nil {
			return err
		}
		txn.removeClosedLockTable(bind.Group, bind.Table, keys)
	}
	delete(h.tableBindIntents, bind.Table)
	if ownsRef {
		s.reduceCanMoveGroupTables([]pb.LockTable{bind})
	}
	if len(h.tableBindIntents) == 0 && len(h.tableKeys) == 0 {
		delete(txn.lockHolders, bind.Group)
	}
	return nil
}

func (s *service) UnlockWithContext(
	ctx context.Context,
	txnID []byte,
	commitTS timestamp.Timestamp,
	mutations ...pb.ExtraMutation) error {
	return s.unlockWithContext(ctx, txnID, commitTS, mutations...)
}

// unlockUnknownCommit is used only after Commit returned an unknown outcome.
// The allocator fence has already made a later Commit impossible, so shutdown
// may cancel a remote cleanup and leave orphan recovery to release its lock.
func (s *service) unlockUnknownCommit(
	ctx context.Context,
	txnID []byte,
	commitTS timestamp.Timestamp,
) error {
	return s.unlockTransaction(ctx, txnID, commitTS, resolverCleanup)
}

func (s *service) unlockWithContext(
	ctx context.Context,
	txnID []byte,
	commitTS timestamp.Timestamp,
	mutations ...pb.ExtraMutation,
) error {
	return s.unlockTransaction(ctx, txnID, commitTS, normalCleanup, mutations...)
}

func (s *service) IsOrphanTxn(
	ctx context.Context,
	txn []byte,
) (bool, error) {
	req := acquireRequest()
	req.Method = pb.Method_CheckOrphan
	req.CheckOrphan.ServiceID = s.serviceID
	req.CheckOrphan.Txn = txn

	resp, err := s.remote.client.Send(ctx, req)
	if err != nil {
		return false, err
	}
	defer releaseResponse(resp)

	return resp.CheckOrphan.Orphan, nil
}

func (s *service) Resume() error {
	ctx, cancel := context.WithTimeoutCause(
		context.Background(),
		defaultRPCTimeout,
		moerr.NewInfoNoCtx("lockservice.resume"),
	)
	defer cancel()

	req := acquireRequest()
	req.Method = pb.Method_ResumeInvalidCN
	req.ResumeInvalidCN.ServiceID = s.serviceID

	resp, err := s.remote.client.Send(ctx, req)
	if err != nil {
		return err
	}
	defer releaseResponse(resp)
	s.rejoin.invalidate()
	return err
}

func (s *service) reduceCanMoveGroupTables(binds []pb.LockTable) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.mu.lockTableRef) == 0 {
		return
	}

	for _, bind := range binds {
		if bind.ServiceID != s.serviceID {
			continue
		}
		s.releaseBindRefLocked(bind.Group, bind.Table, bind, s.mu.drainSnapshotReady)
	}
}

func (s *service) releaseBindRefLocked(
	group uint32,
	table uint64,
	bind pb.LockTable,
	addMovable bool,
) {
	if _, ok := s.mu.lockTableRef[group][table]; !ok {
		return
	}
	s.mu.lockTableRef[group][table]--
	if s.mu.lockTableRef[group][table] != 0 {
		return
	}
	delete(s.mu.lockTableRef[group], table)
	if addMovable {
		s.mu.groupTables = append(s.mu.groupTables, []pb.LockTable{bind})
	}
}

func (s *service) checkCanMoveGroupTables() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mu.status != pb.Status_ServiceLockEnable {
		return
	}

	oldStatus := s.mu.status
	s.mu.restartTime, _ = s.clock.Now()
	s.mu.status = pb.Status_ServiceLockWaiting
	s.mu.preDrainAdmissions = s.mu.lockAdmissions
	s.mu.drainSnapshotReady = false
	logStatusChange(s.logger, oldStatus, s.mu.status)
	s.prepareDrainSnapshotLocked()
}

func (s *service) prepareDrainSnapshotLocked() {
	if s.mu.status != pb.Status_ServiceLockWaiting ||
		s.mu.drainSnapshotReady ||
		s.mu.preDrainAdmissions != 0 {
		return
	}

	var res []pb.LockTable
	s.tableGroups.iter(func(_ uint64, v lockTable) bool {
		bind := v.getBind()
		if bind.ServiceID == s.serviceID {
			if _, ok := s.mu.lockTableRef[bind.Group][bind.Table]; !ok {
				res = append(res, bind)
			}
		}
		return true
	})
	if len(res) > 0 {
		s.mu.groupTables = append(s.mu.groupTables, res)
	}
	s.mu.drainSnapshotReady = true
}

func (s *service) incRef(group uint32, table uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.mu.lockTableRef[group]; !ok {
		s.mu.lockTableRef[group] = make(map[uint64]uint64)
	}
	s.mu.lockTableRef[group][table]++
}

func (s *service) canLockOnServiceStatusLocked(
	txnID []byte,
	opts pb.LockOptions,
	tableID uint64,
	rows [][]byte,
) bool {
	if s.mu.status == pb.Status_ServiceLockEnable {
		return true
	}
	if opts.Sharding == pb.Sharding_ByRow {
		tableID = ShardingByRow(rows[0])
	}
	if _, ok := s.mu.lockTableRef[opts.Group][tableID]; !ok {
		logCanLockOnService(s.logger, s.serviceID)
		return false
	}
	if s.activeTxnHolder.hasActiveTxn(txnID) {
		return true
	}
	if s.activeTxnHolder.empty() {
		return false
	}
	if opts.SnapShotTs.LessEq(s.mu.restartTime) {
		return true
	}
	return false
}

type lockAdmission struct {
	preDrain     bool
	reservedBind pb.LockTable
	reserved     bool
	serviceCtx   context.Context
	sourceTxn    activeTxnEntry
}

func (a *lockAdmission) consume(bind pb.LockTable) bool {
	if !a.reserved ||
		a.reservedBind.Group != bind.Group ||
		a.reservedBind.Table != bind.Table {
		return false
	}
	a.reserved = false
	return true
}

func (s *service) beginLockAdmission(
	txnID []byte,
	opts pb.LockOptions,
	tableID uint64,
	rows [][]byte,
	registerSourceTxn bool,
) (lockAdmission, bool) {
	serviceCtx, admitted := s.beginServiceOperation()
	if !admitted {
		return lockAdmission{}, false
	}

	s.mu.Lock()
	if !s.canLockOnServiceStatusLocked(txnID, opts, tableID, rows) {
		s.mu.Unlock()
		s.endServiceOperation()
		return lockAdmission{}, false
	}
	admission := lockAdmission{
		preDrain:   s.mu.status == pb.Status_ServiceLockEnable,
		serviceCtx: serviceCtx,
	}
	if !admission.preDrain {
		if opts.Sharding == pb.Sharding_ByRow {
			tableID = ShardingByRow(rows[0])
		}
		l := s.tableGroups.get(opts.Group, tableID)
		if l == nil {
			s.mu.Unlock()
			s.endServiceOperation()
			return lockAdmission{}, false
		}
		admission.reservedBind = l.getBind()
		admission.reserved = true
		s.mu.lockTableRef[opts.Group][tableID]++
	}
	// Publish the source generation before the admitted operation can wait
	// for a bind. A concurrent close can release an empty holder and fence
	// this Lock through the captured generation, even if GetBind is slow.
	if registerSourceTxn {
		admission.sourceTxn = s.activeTxnHolder.admitSourceTxn(txnID)
	}
	s.mu.lockAdmissions++
	s.mu.Unlock()
	return admission, true
}

func (s *service) endLockAdmission(admission lockAdmission) {
	s.mu.Lock()
	if s.mu.lockAdmissions == 0 {
		s.mu.Unlock()
		panic("lock admission underflow")
	}
	s.mu.lockAdmissions--
	if admission.preDrain && s.mu.status == pb.Status_ServiceLockWaiting {
		if s.mu.preDrainAdmissions == 0 {
			panic("pre-drain lock admission underflow")
		}
		s.mu.preDrainAdmissions--
	}
	if admission.reserved {
		bind := admission.reservedBind
		s.releaseBindRefLocked(
			bind.Group,
			bind.Table,
			bind,
			s.mu.drainSnapshotReady,
		)
	}
	s.prepareDrainSnapshotLocked()
	s.tryCompleteDrainLocked()
	s.mu.Unlock()
	s.endServiceOperation()
}

func (s *service) tryCompleteDrain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prepareDrainSnapshotLocked()
	s.tryCompleteDrainLocked()
}

func (s *service) tryCompleteDrainLocked() {
	if s.mu.status != pb.Status_ServiceLockWaiting ||
		!s.mu.drainSnapshotReady ||
		s.mu.lockAdmissions != 0 ||
		s.mu.txnClosures != 0 ||
		s.hasLockTableRefsLocked() ||
		!s.activeTxnHolder.empty() {
		return
	}
	logStatusChange(s.logger, s.mu.status, pb.Status_ServiceUnLockSucc)
	s.mu.status = pb.Status_ServiceUnLockSucc
}

func (s *service) hasLockTableRefsLocked() bool {
	for _, refs := range s.mu.lockTableRef {
		if len(refs) != 0 {
			return true
		}
	}
	return false
}

func (s *service) beginTxnClosure() (context.Context, bool) {
	serviceCtx, admitted := s.beginServiceOperation()
	if !admitted {
		return nil, false
	}
	s.mu.Lock()
	s.mu.txnClosures++
	s.mu.Unlock()
	return serviceCtx, true
}

func (s *service) endTxnClosure() {
	s.mu.Lock()
	if s.mu.txnClosures == 0 {
		s.mu.Unlock()
		panic("transaction closure underflow")
	}
	s.mu.txnClosures--
	s.tryCompleteDrainLocked()
	s.mu.Unlock()
	s.endServiceOperation()
}

func (s *service) beginServiceOperation() (context.Context, bool) {
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	if s.lifecycle.closing {
		return nil, false
	}
	s.lifecycle.operations.Add(1)
	return s.lifecycle.ctx, true
}

func (s *service) endServiceOperation() {
	s.lifecycle.operations.Done()
}

func (s *service) beginResolverAdmission() bool {
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	if s.lifecycle.closing {
		return false
	}
	s.lifecycle.resolverAdmissions.Add(1)
	return true
}

func (s *service) endResolverAdmission() {
	s.lifecycle.resolverAdmissions.Done()
}

func contextWithServiceClose(
	parent context.Context,
	serviceCtx context.Context,
) (context.Context, context.CancelFunc) {
	if serviceCtx == nil {
		return parent, func() {}
	}
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(serviceCtx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

func (s *service) validGroupTable(group uint32, tableID uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.mu.lockTableRef[group][tableID]
	return ok
}

func (s *service) GetServiceID() string {
	return s.serviceID
}

func (s *service) GetConfig() Config {
	return s.cfg
}

func (s *service) Close() error {
	var resolvedCallbacks []func()
	s.stopOnce.Do(func() {
		// Seal every public mutation and bind-publication path first. Add and
		// Wait are serialized by lifecycle: once closing is visible, no new
		// operation or resolver admission can join either wait group.
		s.lifecycle.Lock()
		s.lifecycle.closing = true
		if s.lifecycle.cancel != nil {
			s.lifecycle.cancel()
		}
		s.lifecycle.Unlock()

		// Stop producers before their consumers and dependencies. Inbound RPC
		// handlers, service background tasks, and keeper tasks can all use lock
		// tables, waiter state, the detector, and the RPC client.
		serverErr := s.remote.server.Close()
		s.lifecycle.resolverAdmissions.Wait()
		s.stopper.Stop()
		keeperErr := s.remote.keeper.Close()
		releaseQueuedWhoWaitingList(s.fetchWhoWaitingListC)
		s.tableGroups.removeWithFilter(func(_ uint64, _ lockTable) bool { return true }, closeReasonServiceClose)
		// Closing tables wakes admitted local lock waiters. Service cancellation
		// bounds remote lock/unlock and bind waits. Join them while detector,
		// event workers, txn ownership, and the RPC client are still alive.
		s.lifecycle.operations.Wait()
		// Deadlock checks can abort a txn and notify one of its async waiters.
		// Seal that producer before waiterEvents closes its admission channel;
		// the event workers remain alive while detector.Close joins in-flight
		// checks, then drain every notification accepted before the seal.
		s.deadlockDetector.close()
		s.events.close()
		s.activeTxnHolder.close()
		if s.unknownCommitResolver != nil {
			resolvedCallbacks = s.unknownCommitResolver.takeResolvedCallbacks()
		}
		clientErr := s.remote.client.Close()
		close(s.fetchWhoWaitingListC)
		s.closeErr = errors.Join(serverErr, keeperErr, clientErr)
	})
	// User callbacks are outside sync.Once and after complete component
	// teardown. A callback may safely re-enter Close without deadlocking on the
	// in-progress Once, and a blocked callback cannot strand other concurrent
	// Close callers inside component cleanup.
	for _, callback := range resolvedCallbacks {
		callback()
	}
	return s.closeErr
}

func releaseQueuedWhoWaitingList(values chan who) {
	for {
		select {
		case value, ok := <-values:
			if !ok {
				return
			}
			if value.cancel != nil {
				value.cancel()
			}
			if value.resp != nil {
				releaseResponse(value.resp)
			}
		default:
			return
		}
	}
}

func (s *service) setStatus(status pb.Status) {
	s.mu.Lock()
	defer s.mu.Unlock()
	logStatusChange(s.logger, s.mu.status, status)
	s.mu.status = status
}

func (s *service) getStatus() pb.Status {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mu.status
}

func (s *service) topGroupTables() []pb.LockTable {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.mu.groupTables) == 0 {
		return nil
	}
	g := s.mu.groupTables[0]
	return g
}

func (s *service) popGroupTables() []pb.LockTable {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.mu.groupTables) == 0 {
		return nil
	}
	g := s.mu.groupTables[0]
	s.mu.groupTables = s.mu.groupTables[1:]
	return g
}

func (s *service) isStatus(status pb.Status) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mu.status == status
}

func (s *service) fetchTxnWaitingList(ctx context.Context, txn pb.WaitTxn, waiters *waiters) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if txn.CreatedOn == s.serviceID {
		activeTxn := s.activeTxnHolder.getActiveTxn(txn.TxnID, false, "")
		// the active txn closed
		if activeTxn == nil {
			return true, nil
		}
		txnID := activeTxn.getID()
		if !bytes.Equal(txnID, txn.TxnID) {
			return true, nil
		}
		added, err := activeTxn.fetchWhoWaitingMe(
			ctx,
			s.serviceID,
			txnID,
			waiters.add,
			func(ctx context.Context, group uint32, table uint64) (lockTable, error) {
				return s.getLockTable(ctx, group, table)
			})
		if err == errWaitSnapshotRetired {
			waiters.discardCurrentFetch()
			return true, nil
		}
		return added, err
	}

	waitingList, err := s.getTxnWaitingListOnRemote(ctx, txn.TxnID, txn.CreatedOn)
	if err != nil {
		return false, err
	}
	for _, v := range waitingList {
		if !waiters.add(v, v.WaiterAddress) {
			return false, nil
		}
	}
	return true, nil
}

func (s *service) abortDeadlockTxn(wait pb.WaitTxn, err error) {
	if wait.WaiterAddress != "" && wait.WaiterAddress != s.serviceID {
		ok, err := s.abortRemoteDeadlockTxn(wait)
		if err != nil || !ok {
			logAbortRemoteDeadlockFailed(s.logger, wait, err)
		}
		return
	}

	activeTxn := s.activeTxnHolder.getActiveTxn(wait.TxnID, false, "")
	// the active txn closed
	if activeTxn == nil {
		return
	}
	activeTxn.abort(wait, err, s.deadlockDetector)
}

func (s *service) getLockTable(
	ctx context.Context,
	group uint32,
	tableID uint64) (lockTable, error) {
	return s.getLockTableWithContext(ctx, group, tableID, nil)
}

func (s *service) getLockTableWithContext(
	ctx context.Context,
	group uint32,
	tableID uint64,
	txnID []byte) (table lockTable, err error) {
	if v := s.tableGroups.get(group, tableID); v != nil {
		return v, nil
	}
	ctx, finish, err := s.bindLookupContext(ctx, txnID)
	if err != nil {
		return nil, err
	}
	defer func() {
		finish(&err)
		if err != nil {
			table = nil
		}
	}()
	return s.waitLockTableBindWithContext(
		ctx,
		group,
		tableID,
		false)
}

func (s *service) getAllocatingC(
	group uint32,
	tableID uint64,
	locked bool) chan struct{} {
	if !locked {
		s.mu.RLock()
		defer s.mu.RUnlock()
	}
	if m, ok := s.mu.allocating[group]; ok {
		return m[tableID]
	}
	return nil
}

func (s *service) waitLockTableBindWithContext(
	ctx context.Context,
	group uint32,
	tableID uint64,
	locked bool) (lockTable, error) {
	c := s.getAllocatingC(group, tableID, locked)
	if c != nil {
		select {
		case <-c:
		case <-ctx.Done():
			return nil, lockWaitContextError(ctx, ctx.Err())
		}
	}
	return s.tableGroups.get(group, tableID), nil
}

func (s *service) getLockTableWithCreate(
	ctx context.Context,
	group uint32,
	tableID uint64,
	rows [][]byte,
	sharding pb.Sharding) (lockTable, error) {
	return s.getLockTableWithCreateContext(
		ctx,
		group,
		tableID,
		rows,
		sharding,
		nil,
		false)
}

func (s *service) getLockTableWithCreateContext(
	ctx context.Context,
	group uint32,
	tableID uint64,
	rows [][]byte,
	sharding pb.Sharding,
	txnID []byte,
	limitForwardBind bool) (table lockTable, err error) {
	originTableID := tableID
	if sharding == pb.Sharding_ByRow {
		tableID = ShardingByRow(rows[0])
	}

	if v := s.tableGroups.get(group, tableID); v != nil {
		if err := ctx.Err(); err != nil {
			return nil, lockWaitContextError(ctx, err)
		}
		return v, nil
	}
	ctx, finish, err := s.bindLookupContext(ctx, txnID)
	if err != nil {
		return nil, err
	}
	defer func() {
		finish(&err)
		if err != nil {
			table = nil
		}
	}()

	if limitForwardBind {
		if err := s.acquireForwardBindSlot(ctx); err != nil {
			return nil, err
		}
		defer s.forwardBindResolvers.Add(-1)
	}

	var c chan struct{}
	fn := func() (lockTable, error) {
		s.mu.Lock()
		// A canceled allocator may leave no binding. Recheck ownership so
		// only one of its awakened followers starts the replacement lookup.
		for waitC := s.getAllocatingC(group, tableID, true); waitC != nil; waitC = s.getAllocatingC(group, tableID, true) {
			s.mu.Unlock()
			select {
			case <-waitC:
			case <-ctx.Done():
				return nil, lockWaitContextError(ctx, ctx.Err())
			}
			s.mu.Lock()
		}
		if err := ctx.Err(); err != nil {
			s.mu.Unlock()
			return nil, lockWaitContextError(ctx, err)
		}

		v := s.tableGroups.get(group, tableID)
		if v == nil {
			c = make(chan struct{})
			m, ok := s.mu.allocating[group]
			if !ok {
				m = make(map[uint64]chan struct{})
				s.mu.allocating[group] = m
			}
			m[tableID] = c
		}
		s.mu.Unlock()
		return v, nil
	}

	v, err := fn()
	if err != nil {
		return nil, err
	}
	if v != nil {
		return v, nil
	}

	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.mu.allocating[group], tableID)
		close(c)
	}()

	requestAllocator := s.allocatorStateSnapshot()
	bind, allocator, err := getLockTableBindWithContext(
		ctx,
		s.remote.client,
		group,
		tableID,
		originTableID,
		s.serviceID,
		sharding)
	if err != nil {
		return nil, lockWaitContextError(ctx, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, lockWaitContextError(ctx, err)
	}

	return s.publishLockTableBindFromAllocator(
		ctx,
		"get-bind",
		group,
		tableID,
		bind,
		allocator,
		requestAllocator)
}

// Subscribe only when waiting for an allocator binding. The context belongs to one holder
// generation and survives removal or reuse of the pooled activeTxn.
func (s *service) bindLookupContext(ctx context.Context, txnID []byte) (context.Context, func(*error), error) {
	if len(txnID) == 0 {
		return ctx, func(*error) {}, nil
	}
	fence, release := s.activeTxnHolder.subscribeBindFence(txnID)
	if err := bindFenceError(fence); err != nil {
		if release != nil {
			release()
		}
		return ctx, nil, err
	}

	waitCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(fence, cancel)
	return waitCtx, func(err *error) {
		stop()
		cancel()
		if release != nil {
			release()
		}
		// Check the fence itself. The callback can lag behind caller
		// cancellation or lose the race to set the wait context's cause.
		if fenceErr := bindFenceError(fence); fenceErr != nil {
			*err = fenceErr
		}
	}, nil
}

func bindFenceError(fence context.Context) error {
	if fence == nil {
		return moerr.NewLockTableBindChangedForFencedTxnNoCtx()
	}
	cause := context.Cause(fence)
	if cause == ErrLockTableBindChanged {
		return moerr.NewLockTableBindChangedForFencedTxnNoCtx()
	}
	return cause
}

// A cold binding may wait on another allocation or the allocator RPC. Do not
// enter that wait for a transaction that is already fenced.
func (s *service) checkFencedTxn(txnID []byte) error {
	if len(txnID) == 0 {
		return nil
	}
	if s.activeTxnHolder.isTxnFenced(txnID) {
		return moerr.NewLockTableBindChangedForFencedTxnNoCtx()
	}
	return nil
}

func (s *service) publishLockTableBindFromAllocator(
	ctx context.Context,
	source string,
	group uint32,
	tableID uint64,
	bind pb.LockTable,
	allocator allocatorState,
	requestAllocator allocatorState,
) (lockTable, error) {
	if !s.beginLockTablePublication() {
		return nil, ErrLockTableBindChanged
	}
	defer s.lifecycle.RUnlock()

	s.allocatorVersionMu.Lock()
	defer s.allocatorVersionMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, lockWaitContextError(ctx, err)
	}

	// Allocator-state observation and bind publication form one non-cancellable
	// state transition. Once it starts, finish it and return its actual result.
	if _, accepted := s.observeAllocatorStateLocked(
		source,
		allocator,
		requestAllocator,
		true,
		s.tableGroups); !accepted {
		return nil, ErrLockTableBindChanged
	}

	s.bindChangeMu.Lock()
	defer s.bindChangeMu.Unlock()

	if s.retiredBind(bind) {
		return nil, ErrLockTableBindChanged
	}
	current := s.tableGroups.get(group, tableID)
	if current != nil {
		if current.getBind().Changed(bind) {
			return nil, ErrLockTableBindChanged
		}
		return current, nil
	}
	return s.tableGroups.set(group, tableID, s.createLockTableByBind(bind)), nil
}

func (s *service) handleBindChanged(newBind pb.LockTable) {
	if !s.beginLockTablePublication() {
		return
	}
	defer s.lifecycle.RUnlock()

	s.bindChangeMu.Lock()
	defer s.bindChangeMu.Unlock()

	if s.retiredBind(newBind) {
		return
	}
	current := s.tableGroups.get(newBind.Group, newBind.Table)
	if current != nil && !current.getBind().Changed(newBind) {
		return
	}

	new := s.createLockTableByBind(newBind)
	s.tableGroups.set(newBind.Group, newBind.Table, new)
	s.fenceByBindChanged(newBind)
}

func (s *service) handleBindChangedFromAllocator(
	source string,
	oldBind pb.LockTable,
	newBind pb.LockTable,
	allocator allocatorState,
	requestAllocator allocatorState,
) error {
	// The allocator epoch can stay constant across multiple owner changes.
	// A delayed reply must not roll back the request's binding, even if its
	// cached table was evicted while the request was in flight.
	if oldBind.AllocatorID != "" && oldBind.AllocatorID == newBind.AllocatorID && newBind.Version < oldBind.Version {
		return ErrLockTableBindChanged
	}
	if !s.beginLockTablePublication() {
		return ErrLockTableBindChanged
	}
	defer s.lifecycle.RUnlock()

	s.allocatorVersionMu.Lock()
	defer s.allocatorVersionMu.Unlock()

	if _, accepted := s.observeAllocatorStateLocked(
		source,
		allocator,
		requestAllocator,
		true,
		s.tableGroups); !accepted {
		return ErrLockTableBindChanged
	}

	s.bindChangeMu.Lock()
	defer s.bindChangeMu.Unlock()

	if s.retiredBind(newBind) {
		return ErrLockTableBindChanged
	}
	current := s.tableGroups.get(newBind.Group, newBind.Table)
	if current != nil {
		currentBind := current.getBind()
		if !currentBind.Changed(newBind) {
			return nil
		}
		if currentBind.Changed(oldBind) {
			return ErrLockTableBindChanged
		}
	}

	new := s.createLockTableByBind(newBind)
	s.tableGroups.set(newBind.Group, newBind.Table, new)
	s.fenceByBindChanged(newBind)
	return nil
}

func (s *service) beginLockTablePublication() bool {
	s.lifecycle.RLock()
	if s.lifecycle.closing {
		s.lifecycle.RUnlock()
		return false
	}
	return true
}

func (s *service) fenceByBindChanged(bind pb.LockTable) {
	if s.activeTxnHolder == nil {
		return
	}
	s.activeTxnHolder.fenceByBindChanged(bind)
}

func (s *service) checkBindChangedBeforeLockSuccess(
	txn *activeTxn,
	txnID []byte,
	expected lockTable,
	checkDeadlock bool,
) error {
	// Let any pending bind-change fence complete before reporting lock success.
	// Keep the lock order consistent with Lock: bindChangeMu before txn.Lock.
	txn.Unlock()
	s.bindChangeMu.RLock()
	txn.Lock()
	defer s.bindChangeMu.RUnlock()

	if txn.closing.Load() || !bytes.Equal(txn.txnID, txnID) {
		return ErrTxnNotFound
	}
	if txn.isFenced() {
		return moerr.NewLockTableBindChangedForFencedTxnNoCtx()
	}
	bind := expected.getBind()
	if !sameLockTableForTxn(s.tableGroups.get(bind.Group, bind.Table), expected) {
		txn.markBindChangedLocked(s.logger)
		return ErrLockTableBindChanged
	}
	if checkDeadlock && txn.deadlockFound {
		return ErrDeadLockDetected
	}
	return nil
}

func (s *service) observeAllocatorVersion(source string, observedVersion uint64) int {
	return s.observeAllocatorStateWithHolders(source, allocatorState{version: observedVersion}, s.tableGroups)
}

func (s *service) observeAllocatorStateWithHolders(
	source string,
	observed allocatorState,
	holders *lockTableHolders,
) int {
	removed, _ := s.observeAllocatorStateWithHoldersFromSnapshot(source, observed, allocatorState{}, false, holders)
	return removed
}

func (s *service) observeAllocatorStateWithHoldersFromSnapshot(
	source string,
	observed allocatorState,
	requestAllocator allocatorState,
	hasRequestAllocator bool,
	holders *lockTableHolders,
) (int, bool) {
	s.allocatorVersionMu.Lock()
	defer s.allocatorVersionMu.Unlock()
	return s.observeAllocatorStateLocked(source, observed, requestAllocator, hasRequestAllocator, holders)
}

func (s *service) observeAllocatorStateLocked(
	source string,
	observed allocatorState,
	requestAllocator allocatorState,
	hasRequestAllocator bool,
	holders *lockTableHolders,
) (int, bool) {
	if observed.version == 0 && observed.id == "" {
		return 0, true
	}

	current := s.allocatorStateSnapshot()
	oldVersion, oldID := current.version, current.id
	allocatorChanged := observed.id != "" &&
		observed.id != oldID &&
		(oldID != "" || oldVersion != 0)
	if s.isAllocatorStateRejectedLocked(source, observed, requestAllocator, hasRequestAllocator, allocatorChanged, oldID, oldVersion) {
		return 0, false
	}
	if !allocatorChanged && oldVersion != 0 && observed.version < oldVersion {
		v2.GetLockServiceAllocatorEpochRegressionCounter(source).Inc()
		logAllocatorEpochRegression(s.logger, source, oldVersion, observed.version)
		return 0, false
	}
	if !allocatorChanged && observed.version == oldVersion {
		return 0, true
	}

	// Defensive path for minimal service instances used by keeper tests.
	// Normal lock services always pass a holder and can purge stale binds.
	if holders == nil {
		s.updateAllocatorStateLocked(observed)
		v2.LockServiceAllocatorEpochObservedGauge.Set(float64(observed.version))
		v2.GetLockServiceAllocatorEpochChangedCounter(source).Inc()
		logAllocatorEpochChanged(s.logger, source, oldVersion, observed.version, 0)
		return 0, true
	}

	s.bindChangeMu.Lock()
	removed := s.removeLockTablesWithFence(holders, func(bind pb.LockTable) bool {
		if allocatorChanged {
			if observed.id != "" && bind.AllocatorID != "" {
				return bind.AllocatorID != observed.id
			}
			return true
		}
		return bind.Version < observed.version
	}, observed)
	s.bindChangeMu.Unlock()

	s.updateAllocatorStateLocked(observed)
	v2.LockServiceAllocatorEpochObservedGauge.Set(float64(observed.version))
	v2.GetLockServiceAllocatorEpochChangedCounter(source).Inc()
	if removed > 0 {
		v2.GetLockServiceStaleBindPurgedCounter(source).Add(float64(removed))
	}
	logAllocatorEpochChanged(s.logger, source, oldVersion, observed.version, removed)
	return removed, true
}

func (s *service) updateAllocatorStateLocked(observed allocatorState) {
	current := s.allocatorStateSnapshot()
	if observed.id == "" {
		observed.id = current.id
	} else if current.id != "" && current.id != observed.id {
		s.addSupersededAllocatorIDLocked(current.id)
	}
	if observed.version == 0 {
		observed.version = current.version
	}
	if observed != current {
		s.lastAllocatorState.Store(&observed)
	}
}

func (s *service) addSupersededAllocatorIDLocked(id string) {
	if id == "" {
		return
	}
	if s.supersededAllocatorIDs == nil {
		s.supersededAllocatorIDs = make(map[string]struct{})
	}
	if _, ok := s.supersededAllocatorIDs[id]; ok {
		return
	}
	s.supersededAllocatorIDs[id] = struct{}{}
	s.supersededAllocatorIDOrder = append(s.supersededAllocatorIDOrder, id)
	if len(s.supersededAllocatorIDOrder) <= maxSupersededAllocatorIDs {
		return
	}
	evicted := s.supersededAllocatorIDOrder[0]
	copy(s.supersededAllocatorIDOrder, s.supersededAllocatorIDOrder[1:])
	s.supersededAllocatorIDOrder[len(s.supersededAllocatorIDOrder)-1] = ""
	s.supersededAllocatorIDOrder = s.supersededAllocatorIDOrder[:len(s.supersededAllocatorIDOrder)-1]
	delete(s.supersededAllocatorIDs, evicted)
}

func (s *service) allocatorStateSnapshot() allocatorState {
	if current := s.lastAllocatorState.Load(); current != nil {
		return *current
	}
	return allocatorState{}
}

func (s *service) isAllocatorStateRejectedLocked(
	source string,
	observed allocatorState,
	requestAllocator allocatorState,
	hasRequestAllocator bool,
	allocatorChanged bool,
	oldID string,
	oldVersion uint64,
) bool {
	if observed.id != "" {
		if _, ok := s.supersededAllocatorIDs[observed.id]; ok {
			v2.GetLockServiceAllocatorEpochRegressionCounter(source).Inc()
			logAllocatorEpochRegression(s.logger, source, oldVersion, observed.version)
			return true
		}
		if hasRequestAllocator &&
			(requestAllocator.id != oldID || requestAllocator.version != oldVersion) &&
			oldID != "" &&
			observed.id != oldID {
			v2.GetLockServiceAllocatorEpochRegressionCounter(source).Inc()
			logAllocatorEpochRegression(s.logger, source, oldVersion, observed.version)
			return true
		}
	}
	if !allocatorChanged && oldVersion != 0 && observed.version < oldVersion {
		v2.GetLockServiceAllocatorEpochRegressionCounter(source).Inc()
		logAllocatorEpochRegression(s.logger, source, oldVersion, observed.version)
		return true
	}
	return false
}

func (s *service) removeLockTablesWithFence(
	holders *lockTableHolders,
	filter func(pb.LockTable) bool,
	observed allocatorState,
) int {
	var removedBinds []pb.LockTable
	removed := holders.removeWithFilter(func(_ uint64, lt lockTable) bool {
		bind := lt.getBind()
		if !filter(bind) {
			return false
		}
		removedBinds = append(removedBinds, fenceBindForAllocatorState(bind, observed))
		return true
	}, closeReasonBindChanged)
	if len(removedBinds) > 0 && s.activeTxnHolder != nil {
		s.activeTxnHolder.fenceByBindChanges(removedBinds)
	}
	return removed
}

func fenceBindForAllocatorState(
	bind pb.LockTable,
	observed allocatorState,
) pb.LockTable {
	bind.AllocatorID = observed.id
	if observed.version > bind.Version {
		bind.Version = observed.version
	} else {
		bind.Version++
	}
	return bind
}

func (s *service) handleKeepBindFailed(
	serviceID string,
	holders *lockTableHolders,
	oldTableVersion uint64,
	allocator allocatorState,
	requestAllocator allocatorState,
) int {
	s.allocatorVersionMu.Lock()
	defer s.allocatorVersionMu.Unlock()

	current := s.allocatorStateSnapshot()
	if s.isAllocatorStateRejectedLocked(
		"keepalive-ok-false-epoch",
		allocator,
		requestAllocator,
		true,
		allocator.id != "" && allocator.id != current.id && current != (allocatorState{}),
		current.id,
		current.version) {
		return 0
	}

	if holders == nil {
		s.observeAllocatorStateLocked("keepalive-ok-false-epoch", allocator, requestAllocator, true, nil)
		return 0
	}

	// Keep the original OK=false snapshot guard: if another local purge already
	// changed holders.version, this service-level purge should skip this round.
	s.bindChangeMu.Lock()
	removed := s.removeLockTablesWithFence(holders, func(bind pb.LockTable) bool {
		if oldTableVersion != holders.getVersion() {
			return false
		}
		return bind.ServiceID == serviceID
	}, allocator)
	s.bindChangeMu.Unlock()
	if removed > 0 {
		v2.GetLockServiceStaleBindPurgedCounter("keepalive-ok-false-service").Add(float64(removed))
	}
	s.observeAllocatorStateLocked("keepalive-ok-false-epoch", allocator, requestAllocator, true, holders)
	return removed
}

func (s *service) createLockTableByBind(bind pb.LockTable) lockTable {
	defer logLockTableCreated(
		s.logger,
		s.serviceID,
		bind,
		bind.ServiceID != s.serviceID,
	)

	if bind.ServiceID == s.serviceID {
		return newLocalLockTable(
			bind,
			s.fsp,
			s.events,
			s.clock,
			s.activeTxnHolder,
			s.logger,
		)
	} else {
		remote := newRemoteLockTable(
			s.serviceID,
			s.cfg.RemoteLockTimeout.Duration,
			bind,
			s.remote.client,
			s.handleBindChanged,
			s.logger,
		)
		remote.allocatorStateProvider = s.allocatorStateSnapshot
		remote.allocatorBindChangedHandler = s.handleBindChangedFromAllocator
		if !s.cfg.EnableRemoteLocalProxy {
			return remote
		}
		return newLockTableProxy(s.serviceID, remote, s.logger)
	}
}

func (s *service) wait(ctx context.Context) error {
	if s.option.wait == nil {
		return nil
	}
	return s.option.wait(ctx)
}

type activeTxnHolder interface {
	close()
	empty() bool
	getAllTxnID() [][]byte
	incLockTableRef(m map[uint32]map[uint64]uint64, serviceID string)
	getActiveTxn(txnID []byte, create bool, remoteService string) *activeTxn
	admitSourceTxn(txnID []byte) activeTxnEntry
	discardSourceBind(txnID []byte, stamp uint64)
	completeSourceBind(txnID []byte, stamp uint64) activeTxnEntry
	lookupClosingTxn(txnID []byte) activeTxnEntry
	admitRemoteTxn(txnID []byte, remoteService string, cutoff int64) *activeTxn
	prepareHandoffTxn(txnID []byte, remoteService string) (activeTxnEntry, bool)
	publishHandoffTxns(targets map[string]*lockHandoffTarget) bool
	admitForwardedTxn(txnID []byte, live func([]byte) bool) *activeTxn
	retireRemoteAdmission(txnID []byte, cutoff int64) bool
	remoteAdmissionExpired(txnID []byte, cutoff int64) bool
	hasActiveTxn(txnID []byte) bool
	isTxnFenced(txnID []byte) bool
	subscribeBindFence(txnID []byte) (context.Context, func())
	deleteActiveTxn(txnID []byte) *activeTxn
	restoreActiveTxn(txn *activeTxn) bool
	fenceByBindChanged(bind pb.LockTable) int
	fenceByBindChanges(binds []pb.LockTable) int
	keepRemoteActiveTxn(remoteService string)
	keepRemoteLockBindActive(remoteService string, bind pb.LockTable)
	hasRemoteLockBind(remoteService string, bind pb.LockTable, maxKeepInterval time.Duration) bool
	getTimeoutRemoveTxn(
		timeoutServices map[string]struct{},
		timeoutTxns [][]byte,
		fenceTSByTxn map[string]timestamp.Timestamp,
		maxKeepInterval time.Duration) [][]byte
	peekTxn([]byte) activeTxnEntry
	isValidRemoteTxn(pb.WaitTxn) bool
	canUnlockRemoteTxn(pb.WaitTxn) (bool, timestamp.Timestamp)
	remoteOrphanFence(pb.WaitTxn, *pb.LockTable, time.Duration) timestamp.Timestamp
}

const activeTxnHolderShards = 16

type activeTxnEntry struct {
	// A nil txn with pending binds represents a source Lock that is still
	// resolving its table. The stamp survives promotion to a holder.
	pendingBinds  int
	bindStamp     uint64
	generation    uint64
	txn           *activeTxn
	pendingFence  *pendingBindFence
	remoteService string
}

// A cold lookup may start before the active holder exists. Keep its fence
// under the same shard lock so publication can adopt it without a gap.
type pendingBindFence struct {
	fence   *txnBindFence
	waiters int
}

type activeTxnShard struct {
	sync.RWMutex
	txns          map[string]activeTxnEntry
	nextBindStamp uint64
	// A backward wall clock change must not reopen a deadline already used
	// to acknowledge cleanup. This watermark is shared by all IDs in the shard.
	retiredAdmissionDeadline int64
	// Only ambiguous remote Lock completions need an early fence. The shard
	// mutex serializes installation with both admission and holder publication.
	retiredTxns map[string]int64
}

const maxFailedProbeSources = 64

// A hint suppresses liveness RPCs only. The allocator must still authorize
// each recovery independently. A full cache falls back to probing.
type failedTxnProbes struct {
	mu    sync.Mutex
	until map[string]time.Time
}

func (p *failedTxnProbes) recent(source string, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return now.Before(p.until[source])
}

func (p *failedTxnProbes) record(source string, now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.until == nil {
		p.until = make(map[string]time.Time)
	}
	if len(p.until) >= maxFailedProbeSources {
		for id, until := range p.until {
			if !now.Before(until) {
				delete(p.until, id)
			}
		}
		if len(p.until) >= maxFailedProbeSources {
			return
		}
	}
	p.until[source] = now.Add(250 * time.Millisecond)
}

type mapBasedTxnHolder struct {
	failedProbes failedTxnProbes
	serviceID    string
	logger       *log.MOLogger
	fsp          *fixedSlicePool
	// beforeFenceTxnLock is a test-only phase hook for holder/transaction lock
	// interleavings.
	beforeFenceTxnLock func(*activeTxn)
	onUnknown          func(pb.WaitTxn, pb.LockTable)
	// validTxn returns an authoritative liveness result only when err is nil.
	// Any error means the remote transaction state is unknown; transport
	// reachability is not evidence that the transaction is inactive.
	validTxn       func(txn pb.WaitTxn) (bool, error)
	valid          func(sid string) (bool, error)
	notify         func([]pb.OrphanTxn) (pb.CannotCommitResponse, error)
	activeTxnCount atomic.Int64
	activeTxns     [activeTxnHolderShards]activeTxnShard
	mu             struct {
		sync.RWMutex
		// remoteServices known remote service
		remoteServices map[string]*list.Element[remote]
		// remoteLockBinds records the last heartbeat seen for a specific remote service + bind.
		remoteLockBinds map[string]time.Time
		// head(oldest) -> tail (newest)
		dequeue list.Deque[remote]
	}
}

func newMapBasedTxnHandler(
	serviceID string,
	logger *log.MOLogger,
	fsp *fixedSlicePool,
	valid func(sid string) (bool, error),
	notify func([]pb.OrphanTxn) (pb.CannotCommitResponse, error),
	validTxn func(txn pb.WaitTxn) (bool, error),
) activeTxnHolder {
	h := &mapBasedTxnHolder{}
	h.logger = logger
	h.fsp = fsp
	h.valid = valid
	h.notify = notify
	h.validTxn = validTxn
	h.serviceID = serviceID
	for i := range h.activeTxns {
		h.activeTxns[i].txns = make(map[string]activeTxnEntry, 64)
	}
	h.mu.remoteServices = make(map[string]*list.Element[remote])
	h.mu.remoteLockBinds = make(map[string]time.Time)
	h.mu.dequeue = list.New[remote]()
	return h
}

func (h *mapBasedTxnHolder) getActiveTxnShard(txnKey string) *activeTxnShard {
	return &h.activeTxns[h.activeTxnShardIndex(txnKey)]
}

func (*mapBasedTxnHolder) activeTxnShardIndex(txnKey string) int {
	hash := uint32(2166136261)
	for i := 0; i < len(txnKey); i++ {
		hash ^= uint32(txnKey[i])
		hash *= 16777619
	}
	return int(hash % activeTxnHolderShards)
}

func (h *mapBasedTxnHolder) getActiveTxn(
	txnID []byte,
	create bool,
	remoteService string,
) *activeTxn {
	return h.findOrCreateTxn(txnID, create, remoteService, 0, nil).txn
}

func (h *mapBasedTxnHolder) admitSourceTxn(txnID []byte) activeTxnEntry {
	key := util.UnsafeBytesToString(txnID)
	shard := h.getActiveTxnShard(key)
	shard.RLock()
	entry := shard.txns[key]
	shard.RUnlock()
	if entry.txn != nil {
		return entry
	}
	shard.Lock()
	defer shard.Unlock()
	entry = shard.txns[key]
	if entry.txn != nil {
		return entry
	}
	if entry.bindStamp == 0 {
		shard.nextBindStamp++
		entry.bindStamp = shard.nextBindStamp
		key = string(txnID)
	}
	entry.pendingBinds++
	shard.txns[key] = entry
	return entry
}

func (h *mapBasedTxnHolder) completeSourceBind(txnID []byte, stamp uint64) activeTxnEntry {
	key := util.UnsafeBytesToString(txnID)
	shard := h.getActiveTxnShard(key)
	shard.Lock()
	defer shard.Unlock()
	entry := shard.txns[key]
	if entry.bindStamp != stamp {
		return activeTxnEntry{}
	}
	if entry.txn != nil {
		return entry
	}
	txn := newActiveTxn(txnID, key, h.fsp, "")
	return h.publishTxnLocked(shard, txn, stamp)
}

func (h *mapBasedTxnHolder) discardSourceBind(txnID []byte, stamp uint64) {
	key := util.UnsafeBytesToString(txnID)
	shard := h.getActiveTxnShard(key)
	shard.Lock()
	defer shard.Unlock()
	entry := shard.txns[key]
	if entry.bindStamp != stamp || entry.txn != nil || entry.pendingBinds == 0 {
		return
	}
	entry.pendingBinds--
	if entry.pendingBinds == 0 && entry.pendingFence == nil {
		delete(shard.txns, key)
	} else {
		shard.txns[key] = entry
	}
}

func (h *mapBasedTxnHolder) lookupClosingTxn(txnID []byte) activeTxnEntry {
	key := util.UnsafeBytesToString(txnID)
	shard := h.getActiveTxnShard(key)
	shard.RLock()
	entry := shard.txns[key]
	shard.RUnlock()
	if entry.pendingBinds == 0 && entry.pendingFence == nil {
		return entry
	}
	stamp := entry.bindStamp
	shard.Lock()
	defer shard.Unlock()
	entry = shard.txns[key]
	if entry.bindStamp != stamp {
		return activeTxnEntry{}
	}
	if entry.txn == nil {
		delete(shard.txns, key)
		entry.cancelPendingFence(ErrTxnNotFound)
		return activeTxnEntry{}
	}
	return entry
}

func (h *mapBasedTxnHolder) admitRemoteTxn(txnID []byte, remoteService string, cutoff int64) *activeTxn {
	return h.findOrCreateTxn(txnID, true, remoteService, cutoff, nil).txn
}

func (h *mapBasedTxnHolder) admitForwardedTxn(txnID []byte, live func([]byte) bool) *activeTxn {
	return h.findOrCreateTxn(txnID, true, "", 0, live).txn
}

func (h *mapBasedTxnHolder) prepareHandoffTxn(txnID []byte, remoteService string) (activeTxnEntry, bool) {
	key := util.UnsafeBytesToString(txnID)
	shard := h.getActiveTxnShard(key)
	shard.RLock()
	entry := shard.txns[key]
	shard.RUnlock()
	if entry.pendingBinds != 0 {
		return activeTxnEntry{}, false
	}
	if entry.txn != nil {
		return entry, false
	}
	txn := newActiveTxnLocked(txnID, string(txnID), h.fsp, remoteService)
	return activeTxnEntry{txn: txn, generation: txn.generation.Load()}, true
}

// Publish only after every target has reserved its rows. If a real Lock
// registered a replacement first, retry with its existing holder.
func (h *mapBasedTxnHolder) publishHandoffTxns(targets map[string]*lockHandoffTarget) bool {
	var shards [activeTxnHolderShards]bool
	for key, target := range targets {
		if target.created {
			shards[h.activeTxnShardIndex(key)] = true
		}
	}
	for i, needed := range shards {
		if needed {
			h.activeTxns[i].Lock()
			defer h.activeTxns[i].Unlock()
		}
	}
	for key, target := range targets {
		if target.created {
			entry := h.getActiveTxnShard(key).txns[key]
			if entry.txn != nil || entry.pendingBinds != 0 {
				return false
			}
		}
	}
	for key, target := range targets {
		if target.created {
			shard := h.getActiveTxnShard(key)
			h.publishTxnLocked(shard, target.txn, shard.txns[key].bindStamp)
			target.created = false
		}
	}
	return true
}

// Bound early retirements per shard. If all slots are live, cleanup retries
// until a slot expires or the original admission deadline passes.
const (
	maxRetiredTxnsPerShard = 256
	// The transaction client generates 16-byte IDs. Keep the deadline-only
	// fallback for longer IDs rather than retaining arbitrary RPC payloads.
	maxRetiredTxnIDBytes = 16
)

func (h *mapBasedTxnHolder) retireRemoteAdmission(txnID []byte, cutoff int64) bool {
	shard := h.getActiveTxnShard(util.UnsafeBytesToString(txnID))
	shard.Lock()
	defer shard.Unlock()
	now := time.Now().UnixNano()
	if cutoff <= now {
		shard.retiredAdmissionDeadline = max(shard.retiredAdmissionDeadline, cutoff)
		return true
	}
	previous := shard.retiredTxns[string(txnID)]
	if cutoff <= shard.retiredAdmissionDeadline || cutoff <= previous {
		return true
	}
	if len(txnID) > maxRetiredTxnIDBytes {
		return false
	}
	if previous == 0 && len(shard.retiredTxns) >= maxRetiredTxnsPerShard {
		for key, deadline := range shard.retiredTxns {
			if deadline <= now {
				// Keep rejecting expired requests even if the wall clock moves back.
				shard.retiredAdmissionDeadline = max(shard.retiredAdmissionDeadline, deadline)
				delete(shard.retiredTxns, key)
			}
		}
		if len(shard.retiredTxns) >= maxRetiredTxnsPerShard {
			return false
		}
	}
	if shard.retiredTxns == nil {
		shard.retiredTxns = make(map[string]int64)
	}
	shard.retiredTxns[string(txnID)] = cutoff
	return true
}

func (h *mapBasedTxnHolder) remoteAdmissionExpired(txnID []byte, cutoff int64) bool {
	if cutoff <= 0 {
		return false
	}
	key := util.UnsafeBytesToString(txnID)
	shard := h.getActiveTxnShard(key)
	shard.RLock()
	defer shard.RUnlock()
	return shard.admissionExpired(key, cutoff)
}

func (s *activeTxnShard) admissionExpired(key string, cutoff int64) bool {
	return cutoff > 0 && cutoff <= max(s.retiredAdmissionDeadline, time.Now().UnixNano(), s.retiredTxns[key])
}

func (h *mapBasedTxnHolder) findOrCreateTxn(
	txnID []byte, create bool, remoteService string, cutoff int64, live func([]byte) bool,
) activeTxnEntry {
	txnKey := util.UnsafeBytesToString(txnID)
	shard := h.getActiveTxnShard(txnKey)
	shard.RLock()
	if shard.admissionExpired(txnKey, cutoff) || (live != nil && !live(txnID)) {
		shard.RUnlock()
		return activeTxnEntry{}
	}
	entry := shard.txns[txnKey]
	shard.RUnlock()
	if entry.txn != nil {
		return entry
	}
	if !create {
		return activeTxnEntry{}
	}

	shard.Lock()
	defer shard.Unlock()
	if shard.admissionExpired(txnKey, cutoff) || (live != nil && !live(txnID)) {
		return activeTxnEntry{}
	}
	entry = shard.txns[txnKey]
	if entry.txn != nil {
		return entry
	}
	txn := newActiveTxn(txnID, txnKey, h.fsp, remoteService)
	return h.publishTxnLocked(shard, txn, entry.bindStamp)
}

func (h *mapBasedTxnHolder) publishTxnLocked(shard *activeTxnShard, txn *activeTxn, stamp uint64) activeTxnEntry {
	txnKey, remoteService := txn.txnKey, txn.remoteService
	if pending := shard.txns[txnKey].pendingFence; pending != nil {
		txn.bindFence.Store(pending.fence)
	}
	// Publish the transaction count before the map entry. This keeps empty()
	// conservative while a create is in flight: count == 0 always means that
	// every shard is empty, which is required by the service drain transition.
	h.activeTxnCount.Add(1)
	entry := activeTxnEntry{txn: txn, remoteService: remoteService, generation: txn.generation.Load(), bindStamp: stamp}
	shard.txns[txnKey] = entry
	if remoteService != "" {
		h.trackRemoteHolder(remoteService)
	}
	logTxnCreated(h.logger, txn)
	return entry
}

func (h *mapBasedTxnHolder) hasActiveTxn(txnID []byte) bool {
	txnKey := util.UnsafeBytesToString(txnID)
	shard := h.getActiveTxnShard(txnKey)
	shard.RLock()
	entry := shard.txns[txnKey]
	shard.RUnlock()
	return entry.txn != nil || entry.pendingBinds != 0
}

// The shard read lock keeps the pooled transaction in this generation while
// reading its fence. It never waits for the transaction's lock.
func (h *mapBasedTxnHolder) isTxnFenced(txnID []byte) bool {
	key := util.UnsafeBytesToString(txnID)
	shard := h.getActiveTxnShard(key)
	shard.RLock()
	defer shard.RUnlock()
	entry := shard.txns[key]
	return entry.txn != nil && entry.txn.isFenced()
}

func (e activeTxnEntry) cancelPendingFence(cause error) {
	if e.pendingFence != nil {
		e.pendingFence.fence.cancel(cause)
	}
}

func (h *mapBasedTxnHolder) subscribeBindFence(txnID []byte) (context.Context, func()) {
	key := util.UnsafeBytesToString(txnID)
	shard := h.getActiveTxnShard(key)
	shard.RLock()
	if entry := shard.txns[key]; entry.txn != nil {
		ctx := entry.txn.bindFenceContext()
		shard.RUnlock()
		return ctx, nil
	}
	shard.RUnlock()

	shard.Lock()
	defer shard.Unlock()
	entry := shard.txns[key]
	if entry.txn != nil {
		return entry.txn.bindFenceContext(), nil
	}
	key = string(txnID)
	pending := entry.pendingFence
	if pending == nil {
		pending = &pendingBindFence{fence: newTxnBindFence()}
		entry.pendingFence = pending
		if entry.bindStamp == 0 {
			shard.nextBindStamp++
			entry.bindStamp = shard.nextBindStamp
		}
		shard.txns[key] = entry
	}
	pending.waiters++
	return pending.fence.ctx, func() {
		shard.Lock()
		defer shard.Unlock()
		entry := shard.txns[key]
		if entry.pendingFence != pending {
			return
		}
		pending.waiters--
		if pending.waiters == 0 {
			entry.pendingFence = nil
			if entry.pendingBinds == 0 {
				delete(shard.txns, key)
			} else {
				shard.txns[key] = entry
			}
		}
	}
}

func (h *mapBasedTxnHolder) empty() bool {
	return h.activeTxnCount.Load() == 0
}

func (h *mapBasedTxnHolder) getAllTxnID() [][]byte {
	txns := make([][]byte, 0, h.activeTxnCount.Load())
	for i := range h.activeTxns {
		shard := &h.activeTxns[i]
		shard.RLock()
		for txnKey, entry := range shard.txns {
			if entry.txn != nil {
				txns = append(txns, []byte(txnKey))
			}
		}
		shard.RUnlock()
	}
	return txns
}

func (h *mapBasedTxnHolder) deleteActiveTxn(txnID []byte) *activeTxn {
	txnKey := util.UnsafeBytesToString(txnID)
	shard := h.getActiveTxnShard(txnKey)
	shard.Lock()
	entry, ok := shard.txns[txnKey]
	entry.cancelPendingFence(ErrTxnNotFound)
	if ok {
		delete(shard.txns, txnKey)
		if entry.txn != nil {
			h.activeTxnCount.Add(-1)
		}
	}
	shard.Unlock()
	return entry.txn
}

func (h *mapBasedTxnHolder) restoreActiveTxn(txn *activeTxn) bool {
	if txn == nil {
		return false
	}
	shard := h.getActiveTxnShard(txn.txnKey)
	shard.Lock()
	entry := shard.txns[txn.txnKey]
	if entry.txn != nil {
		shard.Unlock()
		return entry.txn == txn
	}
	cause := ErrTxnNotFound
	if txn.isFenced() {
		cause = ErrLockTableBindChanged
	}
	entry.cancelPendingFence(cause)
	h.activeTxnCount.Add(1)
	shard.txns[txn.txnKey] = activeTxnEntry{txn: txn, remoteService: txn.remoteService, generation: txn.generation.Load(), bindStamp: entry.bindStamp}
	if txn.remoteService != "" {
		h.trackRemoteHolder(txn.remoteService)
	}
	shard.Unlock()
	return true
}

type lockTableBindKey struct {
	group uint32
	table uint64
}

func (h *mapBasedTxnHolder) fenceByBindChanged(bind pb.LockTable) int {
	n := 0
	h.fenceActiveTxns(func(txn *activeTxn) {
		if txn.fenceByBindChangedLocked(bind, h.logger) {
			n++
		}
	})
	return n
}

// fenceByBindChanges snapshots each shard once, then checks each transaction's
// held binds against the removed routes. Removing a large route set used to
// rescan every active transaction once per route (O(routes*txns)); batching
// keeps the holder scan O(txns) and visits only binds held by each transaction.
func (h *mapBasedTxnHolder) fenceByBindChanges(binds []pb.LockTable) int {
	if len(binds) == 0 {
		return 0
	}
	if len(binds) == 1 {
		// Keep the common single-route path on direct transaction map lookups.
		return h.fenceByBindChanged(binds[0])
	}
	changes := make(map[lockTableBindKey][]pb.LockTable, len(binds))
	for _, bind := range binds {
		key := lockTableBindKey{group: bind.Group, table: bind.Table}
		changes[key] = append(changes[key], bind)
	}

	n := 0
	h.fenceActiveTxns(func(txn *activeTxn) {
		var matching []pb.LockTable
		txn.iterLockTableBindsLocked(func(group uint32, table uint64, _ pb.LockTable) {
			matching = append(matching, changes[lockTableBindKey{group: group, table: table}]...)
		})
		for _, bind := range matching {
			if txn.fenceByBindChangedLocked(bind, h.logger) {
				n++
			}
		}
	})
	return n
}

func (h *mapBasedTxnHolder) fenceActiveTxns(fence func(*activeTxn)) {
	for i := range h.activeTxns {
		shard := &h.activeTxns[i]
		shard.RLock()
		txnKeys := make([]string, 0, len(shard.txns))
		for txnKey := range shard.txns {
			txnKeys = append(txnKeys, txnKey)
		}
		shard.RUnlock()

		for _, txnKey := range txnKeys {
			for {
				shard.RLock()
				entry, ok := shard.txns[txnKey]
				if !ok || entry.txn == nil || entry.txn.closing.Load() {
					shard.RUnlock()
					break
				}
				if h.beforeFenceTxnLock != nil {
					h.beforeFenceTxnLock(entry.txn)
				}

				// Unknown-commit cleanup holds txn.Lock while releasing owner
				// locks, then removes the transaction from this shard. Never
				// wait for txn.Lock while retaining shard.RLock: doing so
				// reverses that order and deadlocks both cleanup paths. TryLock
				// keeps the pooled transaction alive under shard.RLock; on
				// contention, release the shard so cleanup can make progress.
				if !entry.txn.TryLock() {
					shard.RUnlock()
					time.Sleep(time.Millisecond)
					continue
				}
				fence(entry.txn)
				entry.txn.Unlock()
				shard.RUnlock()
				break
			}
		}
	}
}

// Publish under the shard lock. A timeout scan that already passed this
// shard must not prune the service after a concurrent admission or restore.
func (h *mapBasedTxnHolder) trackRemoteHolder(id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	e := h.mu.remoteServices[id]
	if e == nil {
		e = h.mu.dequeue.PushBack(remote{id: id, time: time.Now()})
		h.mu.remoteServices[id] = e
	} else if e.Value.prune {
		e.Value.prune = false
	}
}

func (h *mapBasedTxnHolder) keepRemoteActiveTxn(remoteService string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if e, ok := h.mu.remoteServices[remoteService]; ok {
		e.Value.time = time.Now()
		h.mu.dequeue.MoveToBack(e)
	}
}

func (h *mapBasedTxnHolder) keepRemoteLockBindActive(remoteService string, bind pb.LockTable) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.mu.remoteLockBinds[getRemoteLockBindKey(remoteService, bind)] = time.Now()
}

func (h *mapBasedTxnHolder) hasRemoteLockBind(remoteService string, bind pb.LockTable, maxKeepInterval time.Duration) bool {
	if remoteService == h.serviceID {
		return true
	}
	h.mu.RLock()
	lastSeen, ok := h.mu.remoteLockBinds[getRemoteLockBindKey(remoteService, bind)]
	h.mu.RUnlock()
	if !ok {
		return false
	}
	if maxKeepInterval <= 0 {
		return true
	}
	return time.Since(lastSeen) < maxKeepInterval
}

func (h *mapBasedTxnHolder) getTimeoutRemoveTxn(
	timeoutServices map[string]struct{},
	needRemoved [][]byte,
	fenceTSByTxn map[string]timestamp.Timestamp,
	maxKeepInterval time.Duration,
) [][]byte {
	needRemoved = needRemoved[:0]
	for k := range fenceTSByTxn {
		delete(fenceTSByTxn, k)
	}
	for k := range timeoutServices {
		delete(timeoutServices, k)
	}
	h.mu.Lock()
	now := time.Now()
	for key, lastSeen := range h.mu.remoteLockBinds {
		if now.Sub(lastSeen) >= maxKeepInterval {
			delete(h.mu.remoteLockBinds, key)
		}
	}
	h.mu.dequeue.Iter(0, func(r remote) bool {
		v := now.Sub(r.time)
		if v < maxKeepInterval {
			return false
		}
		timeoutServices[r.id] = struct{}{}
		return true
	})
	h.mu.Unlock()

	// The shards are the ledger of unfinished cleanup. The single timeout
	// worker may prune an empty source unless a publication races the scan.
	var candidates []pb.OrphanTxn
	index := make(map[string]int)
	for sid := range timeoutServices {
		if ok, err := h.valid(sid); ok && err == nil {
			continue
		}
		h.mu.Lock()
		if e := h.mu.remoteServices[sid]; e != nil && !e.Value.time.After(now) {
			e.Value.prune = true
			index[sid] = len(candidates)
			candidates = append(candidates, pb.OrphanTxn{Service: sid})
		}
		h.mu.Unlock()
	}
	if len(candidates) == 0 {
		return needRemoved
	}
	for i := range h.activeTxns {
		shard := &h.activeTxns[i]
		shard.RLock()
		for key, entry := range shard.txns {
			if idx, ok := index[entry.remoteService]; ok {
				c := &candidates[idx]
				c.Txn = append(c.Txn, []byte(key))
			}
		}
		shard.RUnlock()
	}

	// A fence, a queued proof or a failed release is not a completion.
	// Only an empty scan with no concurrent publication or heartbeat can
	// retire a source. Other holders remain eligible on the next sweep.
	active := candidates[:0]
	for _, c := range candidates {
		if len(c.Txn) != 0 {
			active = append(active, c)
			continue
		}
		h.mu.Lock()
		e := h.mu.remoteServices[c.Service]
		if e != nil && e.Value.prune && !e.Value.time.After(now) {
			h.mu.dequeue.Remove(e)
			delete(h.mu.remoteServices, c.Service)
		}
		h.mu.Unlock()
	}
	if len(active) == 0 {
		return needRemoved
	}

	// Commit admission can win the race with CannotCommit. Only the other
	// transactions may use this fence, and proxy grants still need TN proof.
	resp, err := h.notify(active)
	if err != nil || resp.FenceTS.IsEmpty() {
		return needRemoved
	}
	committing := make(map[string]struct{}, len(resp.CommittingTxn))
	for _, id := range resp.CommittingTxn {
		committing[string(id)] = struct{}{}
	}
	for _, candidate := range active {
		for _, id := range candidate.Txn {
			if _, busy := committing[string(id)]; !busy {
				needRemoved = append(needRemoved, id)
				fenceTSByTxn[util.UnsafeBytesToString(id)] = resp.FenceTS
			}
		}
	}
	return needRemoved
}

func (h *mapBasedTxnHolder) peekTxn(id []byte) activeTxnEntry {
	return h.findOrCreateTxn(id, false, "", 0, nil)
}

func (h *mapBasedTxnHolder) isValidRemoteTxn(txn pb.WaitTxn) bool {
	return h.remoteOrphanFence(txn, nil, 0).IsEmpty()
}

func (h *mapBasedTxnHolder) proxySharedBinds(txn pb.WaitTxn) ([]pb.LockTable, bool) {
	entry := h.peekTxn(txn.TxnID)
	if entry.txn == nil {
		return nil, false
	}
	if !entry.txn.TryLock() {
		return nil, true
	}
	defer entry.txn.Unlock()
	if entry.txn.generation.Load() != entry.generation || !bytes.Equal(entry.txn.txnID, txn.TxnID) ||
		entry.txn.remoteService != txn.CreatedOn || !entry.txn.representsReaders() {
		return nil, false
	}
	return entry.txn.proxySharedBinds(), true
}

// A nonempty return value always authorizes a transaction-wide unlock.
// When only one binding can be recovered, the recovery worker performs
// that release itself. Never pass a single-bind fence to Unlock.
func (h *mapBasedTxnHolder) remoteOrphanFence(txn pb.WaitTxn, bind *pb.LockTable, timeout time.Duration) timestamp.Timestamp {
	if txn.CreatedOn == h.serviceID {
		return timestamp.Timestamp{}
	}
	if bind == nil || h.hasRemoteLockBind(txn.CreatedOn, *bind, timeout) {
		if bind != nil && h.onUnknown != nil && h.failedProbes.recent(txn.CreatedOn, time.Now()) {
			h.onUnknown(txn, *bind)
			return timestamp.Timestamp{}
		}
		active, err := h.validTxn(txn)
		if err != nil {
			// A failed probe is not evidence of death. Only the allocator
			// can establish that this registration was retired.
			if bind != nil && h.onUnknown != nil {
				if morpc.IsConnectionError(err) {
					h.failedProbes.record(txn.CreatedOn, time.Now())
				}
				h.onUnknown(txn, *bind)
			}
			logValidTxnFailed(h.logger, txn, err)
			v2.TxnLockActiveTxnRecoveryCounter.WithLabelValues("indeterminate").Inc()
			return timestamp.Timestamp{}
		}
		if active {
			return timestamp.Timestamp{}
		}
	}
	// A proxy representative cannot prove that its other readers are gone.
	// Ask the retirement-aware per-bind path to recover the cohort. It can
	// release it only after TN proves that the source registration is retired
	// and every admitted commit for the binding has drained.
	if binds, protected := h.proxySharedBinds(txn); protected {
		if h.onUnknown != nil {
			if bind != nil {
				h.onUnknown(txn, *bind)
			} else {
				for i := range binds {
					h.onUnknown(txn, binds[i])
				}
			}
		}
		return timestamp.Timestamp{}
	}
	// A missing heartbeat or a confirmed transaction miss still needs a
	// fence. A commit on another bind may preclude a whole-holder release.
	if ok, ts := h.canUnlockRemoteTxn(txn); ok {
		return ts
	}
	if bind != nil && h.onUnknown != nil {
		h.onUnknown(txn, *bind)
	}
	return timestamp.Timestamp{}
}

func (h *mapBasedTxnHolder) canUnlockRemoteTxn(txn pb.WaitTxn) (bool, timestamp.Timestamp) {
	if txn.CreatedOn == h.serviceID {
		return false, timestamp.Timestamp{}
	}
	cannotCommit := []pb.OrphanTxn{
		{
			Service: txn.CreatedOn,
			Txn:     [][]byte{txn.TxnID},
		},
	}

	committing, err := h.notify(cannotCommit)
	if err != nil {
		// any error, we cannot determine that the txn is safe to unlock.
		return false, timestamp.Timestamp{}
	}
	// The target txn is safe to unlock only when TN confirms it is not
	// committing and returns an allocator fence that dominates future commits.
	return len(committing.CommittingTxn) == 0 && !committing.FenceTS.IsEmpty(), committing.FenceTS
}

func (h *mapBasedTxnHolder) close() {
	for i := range h.activeTxns {
		h.activeTxns[i].Lock()
	}
	for i := range h.activeTxns {
		for txnKey, entry := range h.activeTxns[i].txns {
			entry.cancelPendingFence(ErrTxnNotFound)
			if entry.txn != nil {
				reuse.Free(entry.txn, nil)
			}
			delete(h.activeTxns[i].txns, txnKey)
		}
	}
	h.activeTxnCount.Store(0)
	for i := len(h.activeTxns) - 1; i >= 0; i-- {
		h.activeTxns[i].Unlock()
	}
}

func (h *mapBasedTxnHolder) incLockTableRef(m map[uint32]map[uint64]uint64, serviceID string) {
	for i := range h.activeTxns {
		shard := &h.activeTxns[i]
		shard.RLock()
		for _, entry := range shard.txns {
			if entry.txn != nil {
				entry.txn.incLockTableRef(m, serviceID)
			}
		}
		shard.RUnlock()
	}
}

type remote struct {
	prune bool // only the timeout worker may set this, publication cancels it
	id    string
	time  time.Time
}

func getServiceIdentifier(id string, version int64) string {
	return fmt.Sprintf("%19d%s", version, id)
}

func getUUIDFromServiceIdentifier(id string) string {
	if len(id) <= 19 {
		return id
	}
	return id[19:]
}

func getRemoteLockBindKey(remoteService string, bind pb.LockTable) string {
	var b strings.Builder
	b.Grow(len(remoteService) + len(bind.ServiceID) + 64)
	b.WriteString(remoteService)
	b.WriteByte('/')
	b.WriteString(strconv.FormatUint(uint64(bind.Group), 10))
	b.WriteByte('/')
	b.WriteString(strconv.FormatUint(bind.Table, 10))
	b.WriteByte('/')
	b.WriteString(strconv.FormatUint(bind.OriginTable, 10))
	b.WriteByte('/')
	b.WriteString(strconv.FormatUint(uint64(bind.Sharding), 10))
	b.WriteByte('/')
	b.WriteString(bind.ServiceID)
	b.WriteByte('/')
	b.WriteString(strconv.FormatUint(bind.Version, 10))
	b.WriteByte('/')
	b.WriteString(bind.AllocatorID)
	return b.String()
}

func ShardingByRow(row []byte) uint64 {
	return crc64.Checksum(row, crc64.MakeTable(crc64.ECMA))
}

type lockTableHolders struct {
	sync.RWMutex
	service string
	logger  *log.MOLogger
	holders map[uint32]*lockTableHolder
	version atomic.Uint64
}

func (m *lockTableHolders) get(group uint32, id uint64) lockTable {
	return m.mustGetHolder(group).get(id)
}

func (m *lockTableHolders) set(group uint32, id uint64, new lockTable) lockTable {
	result := m.mustGetHolder(group).set(id, new)
	if result.changed {
		m.version.Add(1)
	}
	// Closing can synchronously publish into the bounded waiter-event queue.
	// The holder mutation and version publication must therefore complete
	// before lifecycle callbacks run and potentially re-enter table lookup.
	if result.toClose != nil {
		result.toClose.close(closeReasonBindChanged)
	}
	if result.replaced {
		logRemoteBindChanged(
			m.logger,
			m.service,
			result.oldBind,
			result.newBind,
		)
	}
	return result.current
}

func (m *lockTableHolders) mustGetHolder(group uint32) *lockTableHolder {
	m.RLock()
	h, ok := m.holders[group]
	m.RUnlock()
	if ok {
		return h
	}

	m.Lock()
	defer m.Unlock()
	if h, ok := m.holders[group]; ok {
		return h
	}
	h = &lockTableHolder{
		tables: map[uint64]lockTable{},
	}
	m.holders[group] = h
	m.version.Add(1)
	return h
}

func (m *lockTableHolders) iter(fn func(uint64, lockTable) bool) {
	m.RLock()
	defer m.RUnlock()
	for _, h := range m.holders {
		if !h.iter(fn) {
			return
		}
	}
}

func (m *lockTableHolders) removeWithFilter(
	filter func(uint64, lockTable) bool,
	reason closeReason,
) int {
	m.RLock()
	var removed []lockTable
	for _, h := range m.holders {
		removed = append(removed, h.detachWithFilter(filter)...)
	}
	m.RUnlock()

	if len(removed) > 0 {
		m.version.Add(1)
	}
	// No holder lock is retained across table.close. An event consumer may
	// need the same holder to finish the callback that frees event-queue
	// capacity.
	for _, table := range removed {
		table.close(reason)
	}
	return len(removed)
}

// getVersion returns the current version of the lockTableHolders
func (m *lockTableHolders) getVersion() uint64 {
	return m.version.Load()
}

type lockTableHolder struct {
	sync.RWMutex
	tables map[uint64]lockTable
	// A complete keeper scan observed only local binds. Readers can publish
	// this under RLock. Removal preserves it; insertion or replacement cannot.
	onlyLocal atomic.Bool
}

type lockTableHolderSetResult struct {
	current  lockTable
	toClose  lockTable
	oldBind  pb.LockTable
	newBind  pb.LockTable
	changed  bool
	replaced bool
}

func (m *lockTableHolder) get(id uint64) lockTable {
	m.RLock()
	defer m.RUnlock()
	return m.tables[id]
}

func (m *lockTableHolder) set(
	id uint64,
	new lockTable,
) lockTableHolderSetResult {
	m.Lock()
	old, ok := m.tables[id]

	if !ok {
		m.tables[id] = new
		m.onlyLocal.Store(false)
		m.Unlock()
		return lockTableHolderSetResult{
			current: new,
			changed: true,
		}
	}

	oldBind := old.getBind()
	newBind := new.getBind()
	if oldBind.Changed(newBind) {
		m.tables[id] = new
		m.onlyLocal.Store(false)
		m.Unlock()
		return lockTableHolderSetResult{
			current:  new,
			toClose:  old,
			oldBind:  oldBind,
			newBind:  newBind,
			changed:  true,
			replaced: true,
		}
	}
	m.Unlock()
	return lockTableHolderSetResult{
		current: old,
		toClose: new,
	}
}

func (m *lockTableHolder) iter(fn func(uint64, lockTable) bool) bool {
	m.RLock()
	defer m.RUnlock()
	for id, v := range m.tables {
		if !fn(id, v) {
			return false
		}
	}
	return true
}

func (m *lockTableHolder) detachWithFilter(
	filter func(uint64, lockTable) bool,
) []lockTable {
	m.Lock()
	var removed []lockTable
	for id, v := range m.tables {
		if filter(id, v) {
			delete(m.tables, id)
			removed = append(removed, v)
		}
	}
	m.Unlock()
	return removed
}
