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
	"io"
	"net"
	"os"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"go.uber.org/zap"
)

var (
	remoteRetryInitialBackoff = 100 * time.Millisecond
	remoteLockAdmissionWindow = defaultRPCTimeout
	remoteRetryMaxBackoff     = 5 * time.Second
	// Bound one remote wait-for lookup without limiting the number of lock keys
	// or transactions that a deadlock check can traverse.
	remoteLockSnapshotTimeout = 3*defaultRPCTimeout + remoteRetryMaxBackoff
)

const (
	// lockRpcSlack is the extra budget added to the RPC deadline beyond
	// the effective lock-wait deadline. The client-side RPC context must outlive
	// the owner-side wait timer long enough to carry ErrLockTimeout back.
	// Without this slack, the client deadline can fire before the owner returns
	// ErrLockTimeout, causing the client to see a retryable connectivity error
	// instead of a lock-timeout result.
	lockRpcSlack = 30 * time.Second
)

// newLockRPCContext bounds the transport by the effective lock deadline while
// preserving an earlier caller deadline. The slack applies only to RPC
// delivery: the owner-side waiter still enforces LockWaitDeadline exactly, and
// the extra time lets its ErrLockTimeout response reach the caller instead of
// being replaced by a retryable transport timeout.
func newLockRPCContext(ctx context.Context, opts pb.LockOptions) (context.Context, context.CancelFunc) {
	if opts.LockWaitDeadline > 0 {
		return context.WithDeadline(ctx, time.Unix(0, opts.LockWaitDeadline).Add(lockRpcSlack))
	}
	if d := time.Duration(opts.LockWaitTimeout) * time.Second; d > 0 {
		return context.WithTimeout(ctx, d+lockRpcSlack)
	}
	return ctx, nil
}

// remoteLockTable the lock corresponding to the Table is managed by a remote LockTable.
// And the remoteLockTable acts as a proxy for this LockTable locally.
type remoteLockTable struct {
	// Commit evidence belongs to the requester. Keep the cached owner binding
	// identical on all CNs, including mirrors and the owner itself.
	sourceEpoch                 uint64
	logger                      *log.MOLogger
	removeLockTimeout           time.Duration
	serviceID                   string
	bind                        pb.LockTable
	client                      Client
	bindChangedHandler          func(pb.LockTable)
	allocatorStateProvider      func() allocatorState
	allocatorBindChangedHandler func(string, pb.LockTable, pb.LockTable, allocatorState, allocatorState) error
}

func newRemoteLockTable(
	serviceID string,
	removeLockTimeout time.Duration,
	binding pb.LockTable,
	client Client,
	bindChangedHandler func(pb.LockTable),
	logger *log.MOLogger,
) *remoteLockTable {
	logger = logger.With(zap.String("binding", binding.DebugString()))
	epoch := binding.SourceEpoch
	binding.SourceEpoch = 0
	l := &remoteLockTable{
		sourceEpoch:        epoch,
		logger:             logger,
		removeLockTimeout:  removeLockTimeout,
		serviceID:          serviceID,
		client:             client,
		bind:               binding,
		bindChangedHandler: bindChangedHandler,
	}
	return l
}

func (l *remoteLockTable) lock(
	ctx context.Context,
	txn *activeTxn,
	rows [][]byte,
	opts LockOptions,
	cb func(pb.Result, error),
) {
	txn.beginRemoteAttempt(l)
	v2.TxnRemoteLockTotalCounter.Inc()

	// FIXME(fagongzi): too many mem alloc in trace
	ctx, span := trace.Debug(ctx, "lockservice.lock.remote")
	defer span.End()

	logRemoteLock(l.logger, txn, rows, opts, l.bind)

	req := acquireRequest()
	defer releaseRequest(req)

	req.LockTable = l.bind
	req.LockTable.SourceEpoch = l.sourceEpoch
	req.Method = pb.Method_Lock
	req.Lock.Options = opts.LockOptions
	req.Lock.ProxyShared = opts.shared != nil || opts.proxyShared
	req.Lock.TxnID = txn.txnID
	req.Lock.ServiceID = l.serviceID
	req.Lock.Rows = rows

	// Before the first send and between expired admissions no row can
	// have been granted to this batch. A published remote holder still
	// belongs to the leader and is protected by its cleanup record.
	reject := func(err error) {
		opts.shared.reject()
		txn.rejectRemoteAttempt(l)
		cb(pb.Result{}, err)
	}
	if err := ctx.Err(); err != nil {
		logRemoteLockFailed(l.logger, txn, rows, opts, l.bind, err)
		reject(err)
		return
	}
	if lockWaitDeadlineExpired(opts.LockOptions, time.Now()) {
		reject(ErrLockTimeout)
		return
	}
	if txn.closing.Load() {
		reject(ErrTxnNotFound)
		return
	}
	start := time.Now()
	cutoff := start.Add(remoteLockAdmissionWindow).UnixNano()
	if deadline := opts.LockWaitDeadline; deadline > 0 {
		cutoff = min(cutoff, deadline)
	}
	req.Lock.AdmissionDeadline = cutoff
	owner := l
	if req.Lock.ProxyShared {
		owner = nil
	}
	txn.startRemoteLock(owner)
	defer txn.finishRemoteLock()

	// Lock and its callback keep the transaction generation alive while the
	// RPC is in flight. Closing joins this operation before releasing locks.
	txn.Unlock()

	// Bound the RPC by the absolute lock deadline plus transport slack so the
	// lock-table owner has enough time to return ErrLockTimeout before the
	// client-side RPC deadline fires.
	// Service entry points also use this field for the safety ceiling. A zero
	// value is possible only for direct lock-table callers and tests, where the
	// caller context remains the fallback.
	rpcCtx, rpcCancel := newLockRPCContext(ctx, opts.LockOptions)
	defer func() {
		if rpcCancel != nil {
			rpcCancel()
		}
	}()
	var resp *pb.Response
	var err error
	var enqueued, rejected, ownerChanged bool
	retryDelay := 10 * time.Millisecond
	for {
		enqueued = true
		if c, ok := l.client.(*client); ok {
			resp, enqueued, err = c.send(rpcCtx, req)
		} else {
			resp, err = l.client.Send(rpcCtx, req)
		}
		txn.Lock()
		rejected = !enqueued || remoteLockRejectedBeforeAdmission(err) || (err == nil && resp.NewBind != nil)
		h := txn.lockHolders[l.bind.Group]
		ownerChanged = h != nil && h.tableBindIntents[l.bind.Table].ownerChanged
		if ownerChanged && (!rejected || moerr.IsFencedTxnLockRejected(err)) {
			// A grant or uncertain delivery on the old route still needs
			// the original rollback path. Never clear an owner fence.
			txn.markBindChangedLocked(l.logger)
		}
		if !moerr.IsMoErrCode(err, moerr.ErrRemoteLockAdmissionExpired) {
			break
		}

		// The owner did not grant rows in this attempt, but it may already
		// have published a holder. An earlier ambiguous request still keeps
		// its original positive cutoff.
		txn.retainRemoteCleanup(l, 0)
		if txn.isFenced() {
			reject(moerr.NewLockTableBindChangedForFencedTxnNoCtx())
			return
		}
		if txn.closing.Load() {
			reject(ErrTxnNotFound)
			return
		}
		waitDeadline := time.Unix(0, opts.LockWaitDeadline)
		if opts.LockWaitDeadline == 0 {
			budget := defaultRPCTimeout
			if opts.LockWaitTimeout > 0 {
				budget = time.Duration(opts.LockWaitTimeout) * time.Second
			}
			waitDeadline = start.Add(budget)
		}
		txn.Unlock()
		waitCtx, cancel := context.WithDeadlineCause(ctx, waitDeadline, ErrLockTimeout)
		err = waitRemoteRetryBackoffWithContext(waitCtx, retryDelay)
		if err == nil {
			err = waitCtx.Err()
		}
		err = lockWaitContextError(waitCtx, err)
		cancel()
		txn.Lock()
		if txn.isFenced() {
			reject(moerr.NewLockTableBindChangedForFencedTxnNoCtx())
			return
		}
		if txn.closing.Load() {
			reject(ErrTxnNotFound)
			return
		}
		if err != nil {
			reject(err)
			return
		}
		now := time.Now()
		if !now.Before(waitDeadline) {
			reject(ErrLockTimeout)
			return
		}
		cutoff = min(now.Add(remoteLockAdmissionWindow).UnixNano(), waitDeadline.UnixNano())
		req.Lock.AdmissionDeadline = cutoff
		retryDelay = nextRemoteRetryBackoff(retryDelay)
		txn.Unlock()
	}

	// A response from the owner completes this request even when earlier
	// rows in a multi-row Lock still need release. A transport error leaves
	// both delivery and completion uncertain.
	if rejected {
		// A pre-admission fence is terminal for the leader alone. Publish
		// the no-grant result to distinct followers before any bind refresh.
		opts.shared.reject()
	}
	if err != nil && !rejected {
		if remoteLockResponseCompleted(err) {
			cutoff = 0
		}
		txn.retainRemoteCleanup(l, cutoff)
		if !(opts.ExactRows && (moerr.IsMoErrCode(err, moerr.ErrLockConflict) || moerr.IsMoErrCode(err, moerr.ErrNotSupported))) {
			_ = txn.recordRemoteLocks(l.bind, rows, l.logger, false, opts.ExactRows)
		}
	}

	if txn.isFenced() || txn.closing.Load() {
		if err == nil {
			defer releaseResponse(resp)
			if resp.NewBind == nil {
				if err := txn.recordRemoteLocks(l.bind, rows, l.logger, false, opts.ExactRows); err != nil {
					txn.retainRemoteCleanup(l, 0)
				}
			}
		}
		if txn.isFenced() {
			cb(pb.Result{}, moerr.NewLockTableBindChangedForFencedTxnNoCtx())
		} else {
			cb(pb.Result{}, ErrTxnNotFound)
		}
		return
	}

	// Preserve the leader's intent on a terminal fence. Its own transaction
	// must still be fenced when the new binding is published.
	if rejected && !moerr.IsFencedTxnLockRejected(err) {
		pending := txn.rejectRemoteAttempt(l)
		// Retire the attempt even when the caller canceled during backend
		// selection. A route change must not replace the caller's error.
		if !enqueued && ctx.Err() != nil {
			cb(pb.Result{}, ctx.Err())
			return
		}
		if pending || ownerChanged {
			if err == nil {
				releaseResponse(resp)
			}
			if err == nil || ownerChanged {
				err = ErrLockTableBindChanged
			}
			cb(pb.Result{}, err)
			return
		}
	}

	if err == nil {
		defer releaseResponse(resp)
		if resp.NewBind != nil {
			txn.Unlock()
			// Keep the owner's rejection for rollback even when cancellation
			// interrupts the allocator refresh.
			l.maybeHandleBindChanged(ctx, resp)
			txn.Lock()
			if txn.closing.Load() || !bytes.Equal(req.Lock.TxnID, txn.txnID) {
				cb(pb.Result{}, ErrTxnNotFound)
				return
			}
			if txn.isFenced() {
				cb(pb.Result{}, moerr.NewLockTableBindChangedForFencedTxnNoCtx())
				return
			}
			logRemoteLockFailed(l.logger, txn, rows, opts, l.bind, ErrLockTableBindChanged)
			cb(pb.Result{}, ErrLockTableBindChanged)
			return
		}

		err = txn.recordRemoteLocks(l.bind, rows, l.logger, true, opts.ExactRows)
		if err != nil {
			txn.retainRemoteCleanup(l, 0)
		}
		logRemoteLockAdded(l.logger, txn, rows, opts, l.bind)
		result := resp.Lock.Result
		// The owner knows its table version. The requester owns the registration
		// used for this RPC, including when it coordinates a forwarded lock.
		result.LockedOn.SourceEpoch = l.sourceEpoch
		cb(result, err)
		return
	}

	logRemoteLockFailed(l.logger, txn, rows, opts, l.bind, err)
	if moerr.IsMoErrCode(err, moerr.ErrRemoteLockWaitTimeout) ||
		moerr.IsMoErrCode(err, moerr.ErrLockConflict) ||
		(opts.ExactRows && moerr.IsMoErrCode(err, moerr.ErrNotSupported)) {
		cb(pb.Result{}, err)
		return
	}
	// encounter any error, we need try to check bind is valid.
	// And use origin error to return, because once handlerError
	// swallows the error, the transaction will not be abort.
	originalErr := err
	txn.Unlock()
	e := l.handleErrorWithContext(ctx, err, true)
	txn.Lock()
	if txn.closing.Load() || !bytes.Equal(req.Lock.TxnID, txn.txnID) {
		cb(pb.Result{}, ErrTxnNotFound)
		return
	}
	if txn.isFenced() {
		cb(pb.Result{}, moerr.NewLockTableBindChangedForFencedTxnNoCtx())
		return
	}
	if moerr.IsMoErrCode(originalErr, moerr.ErrLockTableBindChanged) {
		// Keep the owner's binding error, including any terminal fence marker.
		cb(pb.Result{}, originalErr)
		return
	}
	if e != nil {
		err = e
	} else {
		// The allocator supplied a different binding. The request did not
		// acquire the lock, so the caller must retry on the new route.
		err = ErrLockTableBindChanged
	}
	cb(pb.Result{}, err)
}

func remoteLockRejectedBeforeAdmission(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrRetryForCNRollingRestart) ||
		moerr.IsFencedTxnLockRejected(err)
}

func remoteLockResponseCompleted(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) ||
		moerr.IsMoErrCode(err, moerr.ErrLockTableNotFound) ||
		moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade) ||
		moerr.IsMoErrCode(err, moerr.ErrDeadLockDetected) ||
		moerr.IsMoErrCode(err, moerr.ErrLockConflict) ||
		moerr.IsMoErrCode(err, moerr.ErrNotSupported) ||
		moerr.IsMoErrCode(err, moerr.ErrLockWaitTimeout) ||
		moerr.IsMoErrCode(err, moerr.ErrRemoteLockWaitTimeout)
}

func (l *remoteLockTable) unlock(
	txn *activeTxn,
	ls *cowSlice,
	commitTS timestamp.Timestamp,
	mutations ...pb.ExtraMutation) {
	_ = l.unlockWithContext(context.Background(), txn, ls, commitTS, mutations...)
}

func (l *remoteLockTable) unlockWithContext(
	ctx context.Context,
	txn *activeTxn,
	ls *cowSlice,
	commitTS timestamp.Timestamp,
	mutations ...pb.ExtraMutation) error {
	logUnlockTableOnRemote(
		l.logger,
		txn,
		l.bind,
	)
	resolver, _ := ctx.Value(resolverContextKey{}).(*unknownCommitResolver)
	unavailable := false
	if resolver != nil {
		if ctx.Err() != nil {
			return resolverUnlockDeferred{}
		}
		if !resolver.tryOwner(l.bind.ServiceID, txn.txnKey) {
			return resolverUnlockDeferred{owner: l.bind.ServiceID}
		}
		defer func() { resolver.finishOwner(l.bind.ServiceID, unavailable) }()
	}
	_, hasUncertainRoute := txn.remoteCutoffs[l]
	retryCount := 0
	backoff := remoteRetryInitialBackoff
	for {
		if err := ctx.Err(); err != nil {
			if resolver != nil {
				return resolverUnlockDeferred{}
			}
			return err
		}
		var err error
		if resolver == nil {
			err = l.doUnlock(ctx, txn, commitTS, mutations...)
		} else {
			// Reserve time to check authoritative ownership after a send
			// times out. A retired binding needs no owner acknowledgement.
			sendCtx, cancel := context.WithTimeout(ctx, resolverOwnerSendTimeout)
			err = l.doUnlock(sendCtx, txn, commitTS, mutations...)
			cancel()
		}
		if err == nil {
			if hasUncertainRoute {
				delete(txn.remoteCutoffs, l)
			}
			return nil
		}

		if moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade) {
			return err
		}
		if moerr.IsMoErrCode(err, moerr.ErrLockWaitTimeout) {
			if resolver != nil {
				return err
			}
			if err := waitRemoteRetryBackoffWithContext(ctx, backoff); err != nil {
				return err
			}
			backoff = nextRemoteRetryBackoff(backoff)
			continue
		}
		if resolver != nil {
			unavailable = retryRemoteLockError(err) ||
				moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect) ||
				moerr.IsMoErrCode(err, moerr.ErrBackendClosed)
		}
		retryCount++
		// Rate limit unlock error logs: log first 3, then every 100th
		if retryCount <= 3 || retryCount%100 == 0 {
			logUnlockTableOnRemoteFailedWithCount(
				l.logger,
				txn,
				l.bind,
				err,
				retryCount,
			)
		}
		// unlock cannot fail and must ensure that all locks have been
		// released.
		//
		// handleError returns nil meaning bind changed, then all locks
		// will be released. If handleError returns any error, it means
		// that the current bind is valid, retry unlock.
		err = l.handleErrorWithContext(ctx, err, false)
		if err == nil {
			if hasUncertainRoute {
				delete(txn.remoteCutoffs, l)
			}
			return nil
		}
		if resolver != nil {
			return err
		}
		if err := waitRemoteRetryBackoffWithContext(ctx, backoff); err != nil {
			return err
		}
		backoff = nextRemoteRetryBackoff(backoff)
	}
}

func (l *remoteLockTable) getLock(
	ctx context.Context,
	key []byte,
	txn pb.WaitTxn,
	fn func(Lock)) error {
	ctx, cancel := context.WithTimeout(ctx, remoteLockSnapshotTimeout)
	defer cancel()

	if err := ctx.Err(); err != nil {
		return err
	}
	backoff := remoteRetryInitialBackoff
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		lock, ok, err := l.doGetLock(ctx, key, txn)
		if err == nil {
			if ok {
				defer lock.close(notifyValue{})
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if ok {
				fn(lock)
			}
			return nil
		}

		// why use loop is similar to unlock
		if err = l.handleErrorWithContext(ctx, err, false); err == nil {
			// The bind-change handler replaces this table in service.tableGroups.
			// Let the caller reacquire it instead of treating the stale snapshot as
			// an empty waiting list.
			return ErrLockTableBindChanged
		}
		if err := waitRemoteRetryBackoffWithContext(ctx, backoff); err != nil {
			return err
		}
		backoff = nextRemoteRetryBackoff(backoff)
	}
}

func (l *remoteLockTable) getLockHolder(ctx context.Context, key []byte) (pb.WaitTxn, bool, error) {
	backoff := remoteRetryInitialBackoff
	for {
		if err := ctx.Err(); err != nil {
			return pb.WaitTxn{}, false, err
		}
		holder, ok, err := l.doGetLockHolder(ctx, key)
		if err == nil {
			return holder, ok, nil
		}
		if err := ctx.Err(); err != nil {
			return pb.WaitTxn{}, false, err
		}
		if err = l.handleErrorWithContext(ctx, err, false); err == nil {
			// The bind-change handler replaces the lock-table object in service.tableGroups.
			// This in-flight remote table still carries the stale bind, so let the service
			// reacquire the current table before retrying the holder lookup.
			return pb.WaitTxn{}, false, ErrLockTableBindChanged
		}
		if err := waitRemoteRetryBackoffWithContext(ctx, backoff); err != nil {
			return pb.WaitTxn{}, false, err
		}
		backoff = nextRemoteRetryBackoff(backoff)
	}
}

func waitRemoteRetryBackoffWithContext(ctx context.Context, backoff time.Duration) error {
	if backoff <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func nextRemoteRetryBackoff(backoff time.Duration) time.Duration {
	if backoff <= 0 {
		return remoteRetryInitialBackoff
	}
	backoff *= 2
	if backoff > remoteRetryMaxBackoff {
		return remoteRetryMaxBackoff
	}
	return backoff
}

func (l *remoteLockTable) doUnlock(
	parent context.Context,
	txn *activeTxn,
	commitTS timestamp.Timestamp,
	mutations ...pb.ExtraMutation) error {
	ctx, cancel := context.WithTimeoutCause(parent, defaultRPCTimeout, moerr.CauseDoUnlock)
	defer cancel()

	req := acquireRequest()
	defer releaseRequest(req)

	req.Method = pb.Method_Unlock
	req.LockTable = l.bind
	req.Unlock.TxnID = txn.txnID
	req.Unlock.CommitTS = commitTS
	req.Unlock.Mutations = mutations
	req.Unlock.AdmissionDeadline = txn.remoteCutoffs[l]
	req.Unlock.TableScoped = true

	resp, err := l.client.Send(ctx, req)
	if err == nil {
		defer releaseResponse(resp)
		return l.maybeHandleBindChanged(ctx, resp)
	}
	return moerr.AttachCause(ctx, err)
}

func (l *remoteLockTable) doGetLock(parent context.Context, key []byte, txn pb.WaitTxn) (Lock, bool, error) {
	ctx, cancel := context.WithTimeoutCause(parent, defaultRPCTimeout, moerr.CauseDoGetLock)
	defer cancel()

	req := acquireRequest()
	defer releaseRequest(req)

	req.Method = pb.Method_GetTxnLock
	req.LockTable = l.bind
	req.GetTxnLock.Row = key
	req.GetTxnLock.TxnID = txn.TxnID

	resp, err := l.client.Send(ctx, req)
	if err == nil {
		defer releaseResponse(resp)
		if err := l.maybeHandleBindChanged(ctx, resp); err != nil {
			return Lock{}, false, err
		}

		wq := newWaiterQueue()
		wq.init(l.logger)
		lock := Lock{
			holders: newHolders(),
			waiters: wq,
			value:   byte(resp.GetTxnLock.Value),
		}
		lock.holders.add(txn)
		for _, v := range resp.GetTxnLock.WaitingList {
			w := acquireWaiter(v, "doGetLock", l.logger)
			// WaitingList is filtered by the remote owner to active wait-for
			// edges. Keep that snapshot semantics separate from the normal
			// waiter status machine: remoteLockTable.getLock closes this
			// synthetic lock immediately after the callback.
			w.isRemoteSnapshot = true
			lock.addWaiter(l.logger, w)
			w.close("doGetLock", l.logger)
		}
		return lock, true, nil
	}
	return Lock{}, false, moerr.AttachCause(ctx, err)
}

func (l *remoteLockTable) doGetLockHolder(ctx context.Context, key []byte) (pb.WaitTxn, bool, error) {
	ctx, cancel := context.WithTimeoutCause(ctx, defaultRPCTimeout, moerr.CauseDoGetLock)
	defer cancel()

	req := acquireRequest()
	defer releaseRequest(req)

	req.Method = pb.Method_GetLockHolder
	req.LockTable = l.bind
	req.GetLockHolder.Row = key
	req.GetLockHolder.Sharding = l.bind.Sharding

	resp, err := l.client.Send(ctx, req)
	if err == nil {
		defer releaseResponse(resp)
		if err := l.maybeHandleBindChanged(ctx, resp); err != nil {
			return pb.WaitTxn{}, false, err
		}
		if len(resp.GetLockHolder.Holder.TxnID) == 0 {
			return pb.WaitTxn{}, false, nil
		}
		return resp.GetLockHolder.Holder, true, nil
	}
	return pb.WaitTxn{}, false, moerr.AttachCause(ctx, err)
}

func (l *remoteLockTable) getBind() pb.LockTable {
	return l.bind
}

func (l *remoteLockTable) close(reason closeReason) {
	logLockTableClosed(l.logger, l.bind, true, reason)
}

func (l *remoteLockTable) handleErrorWithContext(
	ctx context.Context,
	err error,
	mustHandleLockBindChangedErr bool,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if retryRemoteLockError(err) {
		err = moerr.NewBackendCannotConnectNoCtx(err.Error())
	}
	oldError := err
	// ErrLockTableBindChanged error must already handled. Skip
	if !mustHandleLockBindChangedErr && moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) {
		return nil
	}
	lookupCtx := ctx
	if deadline, ok := morpc.BackendWaitDeadline(ctx); ok {
		if !deadline.After(time.Now()) {
			return oldError
		}
		var cancel context.CancelFunc
		lookupCtx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}

	// any other errors, retry.
	// Note. Since the cn where the remote lock table is located may
	// be permanently gone, we need to go to the allocator to check if
	// the bind is valid.
	requestAllocator := allocatorState{}
	if l.allocatorStateProvider != nil {
		requestAllocator = l.allocatorStateProvider()
	}
	new, allocator, err := getLockTableBindWithContext(
		lookupCtx,
		l.client,
		l.bind.Group,
		l.bind.Table,
		l.bind.OriginTable,
		l.serviceID,
		l.bind.Sharding,
	)
	if err != nil {
		logGetRemoteBindFailed(l.logger, l.bind.Table, err)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return oldError
	}
	if new.Changed(l.bind) {
		if l.allocatorBindChangedHandler != nil {
			return l.allocatorBindChangedHandler(
				"remote-bind-refresh",
				l.bind,
				new,
				allocator,
				requestAllocator)
		}
		l.bindChangedHandler(new)
		return nil
	}
	return oldError
}

func retryRemoteLockError(err error) bool {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	if errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, os.ErrDeadlineExceeded) ||
		errors.Is(err, context.DeadlineExceeded) ||
		moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF) {
		return true
	}
	return false
}

func (l *remoteLockTable) maybeHandleBindChanged(
	ctx context.Context,
	resp *pb.Response,
) error {
	if resp.NewBind == nil {
		return nil
	}
	newBind := *resp.NewBind
	if l.allocatorBindChangedHandler != nil &&
		l.allocatorStateProvider != nil &&
		l.client != nil {
		// NewBind belongs to the owner response's point in time. The local
		// service may have observed a newer allocator while the RPC was in
		// flight, so only publish a bind refreshed from the current allocator.
		requestAllocator := l.allocatorStateProvider()
		refreshedBind, allocator, err := getLockTableBindWithContext(
			ctx,
			l.client,
			l.bind.Group,
			l.bind.Table,
			l.bind.OriginTable,
			l.serviceID,
			l.bind.Sharding,
		)
		if err != nil {
			logGetRemoteBindFailed(l.logger, l.bind.Table, err)
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return ErrLockTableBindChanged
		}
		if !refreshedBind.Changed(l.bind) {
			return ErrLockTableBindChanged
		}
		if err := l.allocatorBindChangedHandler(
			"remote-new-bind",
			l.bind,
			refreshedBind,
			allocator,
			requestAllocator); err != nil {
			return err
		}
		return ErrLockTableBindChanged
	}
	l.bindChangedHandler(newBind)
	return ErrLockTableBindChanged
}

func isRetryError(err error) bool {
	// A backend-create timeout and BackendClosed are observations about this
	// local transport generation. They can also be produced by a concurrent
	// targeted reset, so neither is proof that the discovered service is dead.
	if errors.Is(err, morpc.ErrBackendCreateTimeout) ||
		moerr.IsMoErrCode(err, moerr.ErrBackendClosed) {
		return true
	}
	if moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect) {
		return false
	}
	return true
}
