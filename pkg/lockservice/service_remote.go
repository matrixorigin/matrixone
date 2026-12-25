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
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// asyncLockAdmissionCompletion transfers cleanup ownership from an RPC handler
// to its asynchronous lock callback. A callback may run synchronously inside
// lockTable.lock or asynchronously after the handler returns, so the transfer
// and callback completion need one linearization point.
type asyncLockAdmissionCompletion struct {
	once sync.Once
	// state follows one of two paths:
	// handler-owned -> callback-completed, or
	// handler-owned -> callback-owned -> callback-completed.
	// Only the latter completion transition owns finalization.
	state                 atomic.Uint32
	finalizeLockAdmission func()
}

const (
	asyncLockHandlerOwned uint32 = iota
	asyncLockCallbackOwned
	asyncLockCallbackCompleted
)

func newAsyncLockAdmissionCompletion(
	finalizeLockAdmission func(),
) *asyncLockAdmissionCompletion {
	return &asyncLockAdmissionCompletion{
		finalizeLockAdmission: finalizeLockAdmission,
	}
}

func (c *asyncLockAdmissionCompletion) transferToCallbackIfPending() bool {
	return c.state.CompareAndSwap(
		asyncLockHandlerOwned,
		asyncLockCallbackOwned,
	)
}

func (c *asyncLockAdmissionCompletion) callbackDone() {
	// A synchronous callback wins handler-owned -> completed, leaving the
	// handler as finalization owner. An asynchronous callback observes the
	// ownership transfer and performs the only callback-owned finalization.
	if c.state.CompareAndSwap(
		asyncLockHandlerOwned,
		asyncLockCallbackCompleted,
	) {
		return
	}
	if c.state.CompareAndSwap(
		asyncLockCallbackOwned,
		asyncLockCallbackCompleted,
	) {
		c.finalize()
	}
}

func (c *asyncLockAdmissionCompletion) finalize() {
	c.once.Do(c.finalizeLockAdmission)
}

var methodVersions = map[pb.Method]int64{
	pb.Method_Lock:                   defines.MORPCVersion1,
	pb.Method_ForwardLock:            defines.MORPCVersion1,
	pb.Method_ResolveForwardBind:     defines.MORPCVersion1,
	pb.Method_Unlock:                 defines.MORPCVersion1,
	pb.Method_GetTxnLock:             defines.MORPCVersion1,
	pb.Method_GetLockHolder:          defines.MORPCVersion2,
	pb.Method_GetWaitingList:         defines.MORPCVersion1,
	pb.Method_GetWaitEdge:            defines.MORPCVersion2,
	pb.Method_KeepRemoteLock:         defines.MORPCVersion1,
	pb.Method_GetBind:                defines.MORPCVersion1,
	pb.Method_KeepLockTableBind:      defines.MORPCVersion1,
	pb.Method_ForwardUnlock:          defines.MORPCVersion1,
	pb.Method_SetRestartService:      defines.MORPCVersion2,
	pb.Method_CanRestartService:      defines.MORPCVersion2,
	pb.Method_RemainTxnInService:     defines.MORPCVersion2,
	pb.Method_ValidateService:        defines.MORPCVersion2,
	pb.Method_CannotCommit:           defines.MORPCVersion2,
	pb.Method_GetActiveTxn:           defines.MORPCVersion2,
	pb.Method_CheckActiveTxn:         defines.MORPCVersion2,
	pb.Method_CheckOrphan:            defines.MORPCVersion2,
	pb.Method_ResumeInvalidCN:        defines.MORPCVersion2,
	pb.Method_AbortRemoteDeadlockTxn: defines.MORPCVersion2,
}

func (s *service) initRemote() {
	rpcClient, err := NewClient(s.cfg.ServiceID, s.cfg.RPC)
	if err != nil {
		panic(err)
	}

	s.activeTxnHolder = newMapBasedTxnHandler(
		s.serviceID,
		s.logger,
		s.fsp,
		func(sid string) (bool, error) {
			ok, err := validateService(s.cfg.RemoteLockTimeout.Duration, sid, s.remote.client, s.logger)
			if err == nil {
				return ok, nil
			}

			// can retry error means we cannot determine whether the service
			// is valid or not.
			if isRetryError(err) {
				return true, nil
			}

			// we determine that the service is invalid, and all associated
			// transaction is marked as cannot commit on tn.
			return false, err
		},
		func(txn []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			ctx, cancel := context.WithTimeoutCause(context.Background(), defaultRPCTimeout, moerr.CauseInitRemote1)
			defer cancel()
			return s.notifyCannotCommit(ctx, txn)
		},
		func(txn pb.WaitTxn) (bool, error) {
			return checkRemoteActiveTxn(s.remote.client, txn)
		},
	)
	s.activeTxnHolder.(*mapBasedTxnHolder).onUnknown = s.tryRetiredSource

	rpcServer, err := NewServer(
		s.cfg.ServiceID,
		s.cfg.ListenAddress,
		s.cfg.RPC,
		s.option.serverOpts...,
	)
	if err != nil {
		panic(err)
	}

	s.remote.client = rpcClient
	s.remote.server = rpcServer
	s.remote.keeper = NewLockTableKeeper(
		s.serviceID,
		rpcClient,
		s.cfg.KeepBindDuration.Duration,
		s.cfg.KeepRemoteLockDuration.Duration,
		s.tableGroups,
		s)
	s.initRemoteHandler()
	if err := s.remote.server.Start(); err != nil {
		panic(err)
	}
	if err := s.stopper.RunTask(s.unlockTimeoutRemoteTxn); err != nil {
		panic(err)
	}
}

func (s *service) notifyCannotCommit(
	ctx context.Context,
	txns []pb.OrphanTxn,
) (pb.CannotCommitResponse, error) {
	req := acquireRequest()
	defer releaseRequest(req)

	req.Method = pb.Method_CannotCommit
	req.CannotCommit.OrphanTxnList = txns

	resp, err := s.remote.client.Send(ctx, req)
	if err != nil {
		return pb.CannotCommitResponse{}, moerr.AttachCause(ctx, err)
	}
	defer releaseResponse(resp)
	return resp.CannotCommit, nil
}

// checkRemoteActiveTxn treats a service-identity mismatch as a routing signal,
// not as proof that the transaction is inactive. A negative identity response
// becomes authoritative only after the old backend was successfully detached
// and the request was repeated through freshly resolved routing.
func checkRemoteActiveTxn(client Client, txn pb.WaitTxn) (bool, error) {
	ctx, cancel := context.WithTimeoutCause(
		context.Background(),
		defaultRPCTimeout,
		moerr.CauseInitRemote2,
	)
	defer cancel()

	for attempt := 0; attempt < 2; attempt++ {
		valid, active, err := sendRemoteActiveTxnCheck(ctx, client, txn)
		if err != nil {
			if attempt > 0 {
				v2.TxnLockActiveTxnRecoveryCounter.WithLabelValues("confirmation-failure").Inc()
			}
			return false, moerr.AttachCause(ctx, err)
		}
		if valid {
			if attempt > 0 {
				result := "confirmed-inactive"
				if active {
					result = "confirmed-active"
				}
				v2.TxnLockActiveTxnRecoveryCounter.WithLabelValues(result).Inc()
			}
			return active, nil
		}
		if attempt == 1 {
			// A lockservice identifier includes the process start version. After
			// authoritative discovery and a fresh connection, another identity
			// mismatch means that the old incarnation which owned this txn has
			// been replaced. This relies on the process manager terminating the
			// old listener before publishing its replacement.
			v2.TxnLockActiveTxnRecoveryCounter.WithLabelValues("incarnation-replaced").Inc()
			return false, nil
		}
		v2.TxnLockActiveTxnRecoveryCounter.WithLabelValues("confirmation-started").Inc()
		resetter, ok := client.(interface {
			ResetBackend(context.Context, string) error
		})
		if !ok {
			return false, moerr.NewInternalErrorNoCtx(
				"lockservice client does not support active-txn backend reset")
		}
		if err := resetter.ResetBackend(ctx, txn.CreatedOn); err != nil {
			// Preserve the original error for observability. The caller treats every
			// error as an indeterminate observation, independent of its transport
			// error code.
			return false, moerr.AttachCause(ctx, err)
		}
	}
	return false, nil
}

func sendRemoteActiveTxnCheck(
	ctx context.Context,
	client Client,
	txn pb.WaitTxn,
) (bool, bool, error) {
	req := acquireRequest()
	req.Method = pb.Method_CheckActiveTxn
	req.CheckActiveTxn.ServiceID = txn.CreatedOn
	req.CheckActiveTxn.Txn = txn.TxnID
	resp, err := client.Send(ctx, req)
	releaseRequest(req)
	if err == nil {
		valid, active := resp.CheckActiveTxn.Valid, resp.CheckActiveTxn.Active
		releaseResponse(resp)
		return valid, active, nil
	}
	if !moerr.IsMoErrCode(err, moerr.ErrNotSupported) {
		return false, false, err
	}

	// Older peers do not support CheckActiveTxn. GetActiveTxn has the same
	// service-identity bit, so it follows the same reset-and-confirm contract.
	req = acquireRequest()
	req.Method = pb.Method_GetActiveTxn
	req.GetActiveTxn.ServiceID = txn.CreatedOn
	resp, err = client.Send(ctx, req)
	releaseRequest(req)
	if err != nil {
		return false, false, err
	}
	valid := resp.GetActiveTxn.Valid
	active := false
	if valid {
		for _, txnID := range resp.GetActiveTxn.Txn {
			if bytes.Equal(txnID, txn.TxnID) {
				active = true
				break
			}
		}
	}
	releaseResponse(resp)
	return valid, active, nil
}

func (s *service) initRemoteHandler() {
	s.remote.server.RegisterMethodHandler(pb.Method_Lock,
		s.handleRemoteLock)
	s.remote.server.RegisterMethodHandler(pb.Method_ForwardLock,
		s.handleForwardLock)
	s.remote.server.RegisterMethodHandler(pb.Method_ResolveForwardBind, s.handleResolveForwardBind)
	s.remote.server.RegisterMethodHandler(pb.Method_Unlock,
		s.handleRemoteUnlock)
	s.remote.server.RegisterMethodHandler(pb.Method_GetTxnLock,
		s.handleRemoteGetLock)
	s.remote.server.RegisterMethodHandler(pb.Method_GetLockHolder,
		s.handleRemoteGetLockHolder)
	s.remote.server.RegisterMethodHandler(pb.Method_GetWaitEdge, s.handleGetWaitEdge)
	s.remote.server.RegisterMethodHandler(pb.Method_GetWaitingList,
		s.handleRemoteGetWaitingList)
	s.remote.server.RegisterMethodHandler(pb.Method_KeepRemoteLock,
		s.handleKeepRemoteLock)
	s.remote.server.RegisterMethodHandler(pb.Method_ValidateService,
		s.handleValidateService)
	s.remote.server.RegisterMethodHandler(pb.Method_GetActiveTxn,
		s.handleGetActiveTxn)
	s.remote.server.RegisterMethodHandler(pb.Method_CheckActiveTxn,
		s.handleCheckActiveTxn)
	s.remote.server.RegisterMethodHandler(pb.Method_AbortRemoteDeadlockTxn,
		s.handleAbortRemoteDeadlockTxn)
}

func (s *service) handleRemoteLock(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	req.Lock.Options = s.applyLockWaitTimeoutCeiling(req.Lock.Options)
	logFields := remoteLockResponseLogFields(req)
	if lockWaitDeadlineExpired(req.Lock.Options, time.Now()) {
		_ = writeResponseWithDeadline(s.logger, cancel, resp, ErrLockTimeout, cs, logFields)
		return
	}
	admission, admitted := s.beginLockAdmission(req.Lock.TxnID, req.Lock.Options, req.LockTable.Table, req.Lock.Rows, false)
	if !admitted {
		err := s.checkFencedTxn(req.Lock.TxnID)
		if err == nil {
			err = moerr.NewRetryForCNRollingRestart()
		}
		_ = writeResponseWithDeadline(s.logger, cancel, resp, err, cs, logFields)
		return
	}
	ctx, cancelServiceClose := contextWithServiceClose(ctx, admission.serviceCtx)
	completion := newAsyncLockAdmissionCompletion(func() {
		cancelServiceClose()
		s.endLockAdmission(admission)
	})
	handlerOwnsAdmission := true
	defer func() {
		if handlerOwnsAdmission {
			completion.finalize()
		}
	}()

	bindCtx, cancelBind := newLockWaitContext(ctx, req.Lock.Options)
	if cancelBind != nil {
		defer cancelBind()
	}
	l, err := s.getLocalLockTableWithContext(bindCtx, req, resp)
	if err != nil || l == nil {
		err = s.remoteLockBindError(req.Lock.TxnID, resp, err)
		_ = writeResponseWithDeadline(s.logger, cancel, resp, err, cs, logFields)
		return
	}
	if err := bindCtx.Err(); err != nil {
		_ = writeResponseWithDeadline(s.logger, cancel, resp, lockWaitContextError(bindCtx, err), cs, logFields)
		return
	}
	if lockWaitDeadlineExpired(req.Lock.Options, time.Now()) {
		_ = writeResponseWithDeadline(s.logger, cancel, resp, ErrLockTimeout, cs, logFields)
		return
	}

	if s.option.beforeRemoteLockBindCheck != nil {
		s.option.beforeRemoteLockBindCheck()
	}

	s.bindChangeMu.RLock()
	bind := l.getBind()
	current := s.tableGroups.get(bind.Group, bind.Table)
	if current == nil {
		s.bindChangeMu.RUnlock()
		err := s.remoteLockBindError(req.Lock.TxnID, resp, ErrLockTableNotFound)
		_ = writeResponseWithDeadline(s.logger, cancel, resp, err, cs, logFields)
		return
	}
	if !sameLockTableForTxn(current, l) {
		newBind := current.getBind()
		resp.NewBind = &newBind
		s.bindChangeMu.RUnlock()
		err := s.remoteLockBindError(req.Lock.TxnID, resp, nil)
		_ = writeResponseWithDeadline(s.logger, cancel, resp, err, cs, logFields)
		return
	}
	s.activeTxnHolder.keepRemoteActiveTxn(req.Lock.ServiceID)
	s.activeTxnHolder.keepRemoteLockBindActive(req.Lock.ServiceID, req.LockTable)

	txn := s.activeTxnHolder.admitRemoteTxn(req.Lock.TxnID, req.Lock.ServiceID, req.Lock.AdmissionDeadline)
	if txn == nil {
		s.bindChangeMu.RUnlock()
		_ = writeResponseWithDeadline(s.logger, cancel, resp, moerr.NewRemoteLockAdmissionExpired(ctx), cs, logFields)
		return
	}
	txn.Lock()
	if txn.closing.Load() || !bytes.Equal(txn.txnID, req.Lock.TxnID) {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		_ = writeResponseWithDeadline(s.logger, cancel, resp, ErrTxnNotFound, cs, logFields)
		return
	}
	if s.activeTxnHolder.remoteAdmissionExpired(req.Lock.TxnID, req.Lock.AdmissionDeadline) {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		_ = writeResponseWithDeadline(s.logger, cancel, resp, moerr.NewRemoteLockAdmissionExpired(ctx), cs, logFields)
		return
	}
	if txn.deadlockFound {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		_ = writeResponseWithDeadline(s.logger, cancel, resp, ErrDeadLockDetected, cs, logFields)
		return
	}
	if txn.isFenced() {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		_ = writeResponseWithDeadline(s.logger, cancel, resp, moerr.NewLockTableBindChangedForFencedTxnNoCtx(), cs, logFields)
		return
	}

	if txn.fenceReplacedLockTableLocked(bind, l, s.logger) {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		_ = writeResponseWithDeadline(s.logger, cancel, resp, moerr.NewFencedTxnLockRejectedNoCtx(), cs, logFields)
		return
	}
	// Preserve the acquisition proof separately from the canonical local bind.
	bind.SourceEpoch = req.LockTable.SourceEpoch
	proxyShared := req.Lock.ProxyShared
	exactRows := req.Lock.Options.ExactRows
	if txn.lockTableBindTouched(bind, l) &&
		bind.ServiceID == s.serviceID &&
		!admission.consume(bind) {
		s.incRef(bind.Group, bind.Table)
	}
	txnID := append([]byte(nil), req.Lock.TxnID...)
	s.bindChangeMu.RUnlock()
	defer txn.Unlock()

	l.lock(
		ctx,
		txn,
		req.Lock.Rows,
		LockOptions{
			LockOptions:                req.Lock.Options,
			proxyShared:                proxyShared,
			async:                      true,
			remoteLockOwnerWaitTimeout: s.cfg.RemoteLockOwnerWaitTimeout.Duration,
		},
		func(result pb.Result, err error) {
			defer completion.callbackDone()
			isConflictOrReject := moerr.IsMoErrCode(err, moerr.ErrLockConflict) ||
				(exactRows && moerr.IsMoErrCode(err, moerr.ErrNotSupported))
			if err == nil || isConflictOrReject {
				if e := s.checkBindChangedBeforeLockSuccess(txn, txnID, l, isConflictOrReject); e != nil {
					result = pb.Result{}
					err = e
				}
			}
			resp.Lock.Result = result
			_ = writeResponseWithDeadline(s.logger, cancel, resp, err, cs, logFields)
		})
	handlerOwnsAdmission = !completion.transferToCallbackIfPending()
}

// A stale binding must not hide a terminal fence. Only NewBind replies proved
// no acquisition to the caller before the fence was added, so preserve their
// no-cleanup semantics when replacing them with an error.
func (s *service) remoteLockBindError(txnID []byte, resp *pb.Response, err error) error {
	if resp.NewBind != nil {
		if len(txnID) != 0 && s.activeTxnHolder.isTxnFenced(txnID) {
			resp.NewBind = nil
			return moerr.NewFencedTxnLockRejectedNoCtx()
		}
	} else if err == ErrLockTableNotFound || err == ErrLockTableBindChanged {
		if fenceErr := s.checkFencedTxn(txnID); fenceErr != nil {
			return fenceErr
		}
	}
	return err
}

func (s *service) handleForwardLock(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	req.Lock.Options = s.applyLockWaitTimeoutCeiling(req.Lock.Options)
	logFields := remoteLockResponseLogFields(req)
	live := s.cfg.ForwardedLockAdmission
	if live != nil && req.Lock.Options.ForwardTo != s.serviceID {
		_ = writeResponseWithDeadline(s.logger, cancel, resp, ErrTxnNotFound, cs, logFields)
		return
	}
	if lockWaitDeadlineExpired(req.Lock.Options, time.Now()) {
		_ = writeResponseWithDeadline(s.logger, cancel, resp, ErrLockTimeout, cs, logFields)
		return
	}
	admission, admitted := s.beginLockAdmission(req.Lock.TxnID, req.Lock.Options, req.LockTable.Table, req.Lock.Rows, false)
	if !admitted {
		err := s.checkFencedTxn(req.Lock.TxnID)
		if err == nil {
			err = moerr.NewRetryForCNRollingRestart()
		}
		_ = writeResponseWithDeadline(s.logger, cancel, resp, err, cs, logFields)
		return
	}
	ctx, cancelServiceClose := contextWithServiceClose(ctx, admission.serviceCtx)
	// A delayed owner change can still need TN after the handler returns.
	bindCtx, cancelBind := newLockWaitContext(ctx, req.Lock.Options)
	completion := newAsyncLockAdmissionCompletion(func() {
		if cancelBind != nil {
			cancelBind()
		}
		cancelServiceClose()
		s.endLockAdmission(admission)
	})
	handlerOwnsAdmission := true
	defer func() {
		if handlerOwnsAdmission {
			completion.finalize()
		}
	}()

	originTable := req.LockTable.OriginTable
	if originTable == 0 {
		originTable = req.LockTable.Table
	}
	l := s.tableGroups.get(req.LockTable.Group, req.LockTable.Table)
	if l == nil {
		var err error
		l, err = s.getLockTableWithCreateContext(
			bindCtx,
			req.LockTable.Group,
			originTable,
			req.Lock.Rows,
			req.Lock.Options.Sharding,
			req.Lock.TxnID,
			true)
		if err == nil && l == nil {
			err = ErrLockTableNotFound
		}
		if err != nil {
			_ = writeResponseWithDeadline(s.logger, cancel, resp, err, cs, logFields)
			return
		}
	}
	if err := bindCtx.Err(); err != nil {
		_ = writeResponseWithDeadline(s.logger, cancel, resp, lockWaitContextError(bindCtx, err), cs, logFields)
		return
	}
	if lockWaitDeadlineExpired(req.Lock.Options, time.Now()) {
		_ = writeResponseWithDeadline(s.logger, cancel, resp, ErrLockTimeout, cs, logFields)
		return
	}

	if s.option.beforeRemoteLockBindCheck != nil {
		s.option.beforeRemoteLockBindCheck()
	}
	s.bindChangeMu.RLock()
	bind := l.getBind()
	current := s.tableGroups.get(bind.Group, bind.Table)
	if !sameLockTableForTxn(current, l) {
		s.bindChangeMu.RUnlock()
		var err error = ErrLockTableNotFound
		if s.activeTxnHolder.isTxnFenced(req.Lock.TxnID) {
			err = moerr.NewFencedTxnLockRejectedNoCtx()
		} else if current != nil {
			err = s.forwardOwnerChange(
				bindCtx, resp, req, current.getBind())
		}
		_ = writeResponseWithDeadline(s.logger, cancel, resp, err, cs, logFields)
		return
	}
	currentBind := current.getBind()
	if currentBind.Changed(req.LockTable) {
		s.bindChangeMu.RUnlock()
		err := s.refreshForwardBinding(bindCtx, resp, req, currentBind, originTable)
		_ = writeResponseWithDeadline(s.logger, cancel, resp, err, cs, logFields)
		return
	}
	s.activeTxnHolder.keepRemoteActiveTxn(req.Lock.ServiceID)
	s.activeTxnHolder.keepRemoteLockBindActive(req.Lock.ServiceID, req.LockTable)
	var txn *activeTxn
	if live == nil {
		txn = s.activeTxnHolder.getActiveTxn(req.Lock.TxnID, true, req.Lock.ServiceID)
	} else {
		txn = s.activeTxnHolder.admitForwardedTxn(req.Lock.TxnID, live)
	}
	if txn == nil {
		s.bindChangeMu.RUnlock()
		_ = writeResponseWithDeadline(s.logger, cancel, resp, ErrTxnNotFound, cs, logFields)
		return
	}
	txn.Lock()
	if txn.closing.Load() || !bytes.Equal(txn.txnID, req.Lock.TxnID) {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		_ = writeResponseWithDeadline(s.logger, cancel, resp, ErrTxnNotFound, cs, logFields)
		return
	}
	if txn.deadlockFound {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		_ = writeResponseWithDeadline(s.logger, cancel, resp, ErrDeadLockDetected, cs, logFields)
		return
	}
	if txn.isFenced() {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		_ = writeResponseWithDeadline(s.logger, cancel, resp, moerr.NewLockTableBindChangedForFencedTxnNoCtx(), cs, logFields)
		return
	}

	if txn.fenceReplacedLockTableLocked(bind, l, s.logger) {
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		_ = writeResponseWithDeadline(s.logger, cancel, resp, moerr.NewFencedTxnLockRejectedNoCtx(), cs, logFields)
		return
	}
	if txn.lockTableBindTouched(bind, l) &&
		bind.ServiceID == s.serviceID &&
		!admission.consume(bind) {
		s.incRef(bind.Group, bind.Table)
	}
	proxyShared := req.Lock.ProxyShared
	exactRows := req.Lock.Options.ExactRows
	txnID := append([]byte(nil), req.Lock.TxnID...)
	reqSnapshot := forwardLockRequestSnapshot{
		lockTable: req.LockTable,
		txnID:     txnID,
		serviceID: req.Lock.ServiceID,
	}
	s.bindChangeMu.RUnlock()
	defer txn.Unlock()

	l.lock(
		ctx,
		txn,
		req.Lock.Rows,
		LockOptions{
			LockOptions:                req.Lock.Options,
			proxyShared:                proxyShared,
			async:                      true,
			remoteLockOwnerWaitTimeout: s.cfg.RemoteLockOwnerWaitTimeout.Duration,
		},
		func(result pb.Result, err error) {
			defer completion.callbackDone()
			isConflictOrReject := moerr.IsMoErrCode(err, moerr.ErrLockConflict) ||
				(exactRows && moerr.IsMoErrCode(err, moerr.ErrNotSupported))
			if err == nil || isConflictOrReject {
				if e := s.checkBindChangedBeforeLockSuccess(txn, txnID, l, isConflictOrReject); e != nil {
					result = pb.Result{}
					err = e
				}
			} else if err == ErrLockTableBindChanged {
				current := s.tableGroups.get(bind.Group, bind.Table)
				err = s.bindChangeError(txn, bind, current)
				if err == ErrLockTableOwnerChanged {
					err = s.forwardOwnerChangeSnapshot(
						bindCtx, resp, reqSnapshot, current.getBind())
				}
			}
			resp.Lock.Result = result
			_ = writeResponseWithDeadline(s.logger, cancel, resp, err, cs, logFields)
		})
	handlerOwnsAdmission = !completion.transferToCallbackIfPending()
}

// forwardLockRequestSnapshot holds value-copied metadata extracted before an
// async forwarded lock callback so the closure retains zero references to the
// pooled *pb.Request after handleForwardLock returns.
type forwardLockRequestSnapshot struct {
	lockTable pb.LockTable
	txnID     []byte
	serviceID string
}

func (s *service) forwardOwnerChange(
	ctx context.Context, resp *pb.Response, req *pb.Request, next pb.LockTable,
) error {
	return s.forwardOwnerChangeSnapshot(ctx, resp, forwardLockRequestSnapshot{
		lockTable: req.LockTable,
		txnID:     req.Lock.TxnID,
		serviceID: req.Lock.ServiceID,
	}, next)
}

func (s *service) forwardOwnerChangeSnapshot(
	ctx context.Context, resp *pb.Response, snap forwardLockRequestSnapshot, next pb.LockTable,
) error {
	allocator := s.allocatorStateSnapshot()
	if !hasNewLockOwner(snap.lockTable, next) || next.AllocatorID != allocator.id || next.Version < allocator.version {
		return ErrLockTableBindChanged
	}
	if snap.lockTable.AllocatorID != allocator.id {
		if err := s.withForwardBindResolver(ctx, snap.txnID, func(ctx context.Context) error {
			return s.resolveMirrorEpochSnapshot(ctx, snap, &next, allocator)
		}); err != nil {
			return err
		}
	} else {
		next.SourceEpoch = snap.lockTable.SourceEpoch
	}
	return s.setForwardBinding(resp, next)
}

// The mirror also uses this route for direct locks. Its registration epoch
// survives owner changes, but belongs to exactly one allocator incarnation.
func (s *service) resolveMirrorEpoch(
	ctx context.Context, req *pb.Request, bind *pb.LockTable, allocator allocatorState,
) error {
	return s.resolveMirrorEpochSnapshot(ctx, forwardLockRequestSnapshot{
		lockTable: req.LockTable,
		txnID:     req.Lock.TxnID,
		serviceID: req.Lock.ServiceID,
	}, bind, allocator)
}

func (s *service) resolveMirrorEpochSnapshot(
	ctx context.Context, snap forwardLockRequestSnapshot, bind *pb.LockTable, allocator allocatorState,
) error {
	if snap.lockTable.AllocatorID == allocator.id {
		bind.SourceEpoch = snap.lockTable.SourceEpoch
		return nil
	}
	fresh, state, err := getLockTableBindWithContext(
		ctx, s.remote.client, bind.Group, bind.Table, bind.OriginTable, snap.serviceID, bind.Sharding)
	if err != nil || state.id != allocator.id || !sameRecoveryBind(fresh, *bind) || fresh.SourceEpoch == 0 {
		return ErrLockTableBindChanged
	}
	bind.SourceEpoch = fresh.SourceEpoch
	return nil
}

func (s *service) setForwardBinding(resp *pb.Response, bind pb.LockTable) error {
	// TN may have built the reply before a local rebind or eviction. Read
	// the live route at publication without taking bindChangeMu: an async
	// owner-change callback can already hold the transaction lock.
	current := s.tableGroups.get(bind.Group, bind.Table)
	allocator := s.allocatorStateSnapshot()
	if current == nil || !sameRecoveryBind(current.getBind(), bind) ||
		allocator.id != bind.AllocatorID || bind.Version < allocator.version {
		return ErrLockTableBindChanged
	}
	resp.NewBind = &bind
	resp.GetBind.AllocatorID = allocator.id
	resp.GetBind.AllocatorVersion = allocator.version
	return nil
}

func remoteLockResponseLogFields(req *pb.Request) func() []zap.Field {
	txnID := append([]byte(nil), req.Lock.TxnID...)
	lockTable := req.LockTable
	callerService := req.Lock.ServiceID
	rowCount := len(req.Lock.Rows)
	return func() []zap.Field {
		return []zap.Field{
			zap.String("txn", hex.EncodeToString(txnID)),
			zap.String("bind", lockTable.DebugString()),
			zap.String("caller-service", callerService),
			zap.Int("row-count", rowCount),
		}
	}
}

func (s *service) handleRemoteUnlock(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	if req.Unlock.TableScoped && req.LockTable.ServiceID != s.serviceID {
		writeResponse(s.logger, cancel, resp, ErrLockTableBindChanged, cs)
		return
	}
	var err error
	if req.Unlock.TableScoped {
		err = s.unlockRemoteTable(ctx, req.LockTable, req.Unlock)
	} else {
		err = s.unlockTransaction(context.Background(), req.Unlock.TxnID, req.Unlock.CommitTS, normalCleanup, req.Unlock.Mutations...)
	}
	writeResponse(s.logger, cancel, resp, err, cs)
}

func (s *service) handleValidateService(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	resp.ValidateService = pb.ValidateServiceResponse{
		OK: s.serviceID == req.ValidateService.ServiceID,
	}
	writeResponse(s.logger, cancel, resp, nil, cs)
}

func (s *service) handleGetActiveTxn(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	resp.GetActiveTxn.Valid = s.serviceID == req.GetActiveTxn.ServiceID
	if resp.GetActiveTxn.Valid && s.cfg.TxnIterFunc != nil {
		s.cfg.TxnIterFunc(func(txnID []byte) bool {
			resp.GetActiveTxn.Txn = append(resp.GetActiveTxn.Txn, txnID)
			return true
		})
	}
	writeResponse(s.logger, cancel, resp, nil, cs)
}

func (s *service) handleCheckActiveTxn(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	resp.CheckActiveTxn.Valid = s.serviceID == req.CheckActiveTxn.ServiceID
	if resp.CheckActiveTxn.Valid && s.unknownCommitResolver != nil {
		// TxnIterFunc tracks frontend transaction operators. An unknown Commit
		// can already have removed its operator while lockservice is still
		// retaining it to finish a remote proxy ReplaceTo. Only that resolver-
		// owned state must delay orphan cleanup. activeTxnHolder also contains
		// ordinary lockservice holders, whose liveness must remain governed by
		// TxnIterFunc.
		resp.CheckActiveTxn.Active = s.unknownCommitResolver.isPending(req.CheckActiveTxn.Txn)
	}
	if resp.CheckActiveTxn.Valid && !resp.CheckActiveTxn.Active && s.cfg.TxnIterFunc != nil {
		s.cfg.TxnIterFunc(func(txnID []byte) bool {
			resp.CheckActiveTxn.Active = bytes.Equal(req.CheckActiveTxn.Txn, txnID)
			return !resp.CheckActiveTxn.Active
		})
	}
	writeResponse(s.logger, cancel, resp, nil, cs)
}

func (s *service) handleRemoteGetLock(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	l, err := s.getLocalLockTable(ctx, req, resp)
	if err != nil ||
		l == nil {
		// means that the lockservice sending the lock request holds a stale lock
		// table binding.
		writeResponse(s.logger, cancel, resp, err, cs)
		return
	}

	err = l.getLock(
		ctx,
		req.GetTxnLock.Row,
		pb.WaitTxn{TxnID: req.GetTxnLock.TxnID},
		func(lock Lock) {
			resp.GetTxnLock.Value = int32(lock.value)
			values := make([]pb.WaitTxn, 0)
			lock.waiters.iter(func(w *waiter) bool {
				// The response is a wait-for graph snapshot. Only waiters that
				// are actively blocking represent an edge; notified and completed
				// waiters may still be present in the queue.
				if w.getStatus() != blocking {
					return true
				}
				values = append(values, w.waitTxn())
				return true
			})
			resp.GetTxnLock.WaitingList = values
		})
	writeResponse(s.logger, cancel, resp, err, cs)
}

func (s *service) handleRemoteGetLockHolder(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	l, err := s.getLocalLockTable(ctx, req, resp)
	if err != nil || l == nil {
		writeResponse(s.logger, cancel, resp, err, cs)
		return
	}

	bind := l.getBind()
	s.bindChangeMu.RLock()
	current := s.tableGroups.get(bind.Group, bind.Table)
	if current == nil {
		s.bindChangeMu.RUnlock()
		writeResponse(s.logger, cancel, resp, ErrLockTableNotFound, cs)
		return
	}
	if current.getBind().Changed(bind) {
		newBind := current.getBind()
		resp.NewBind = &newBind
		s.bindChangeMu.RUnlock()
		writeResponse(s.logger, cancel, resp, nil, cs)
		return
	}
	holder, found, err := current.getLockHolder(ctx, req.GetLockHolder.Row)
	s.bindChangeMu.RUnlock()
	if err == nil && found {
		resp.GetLockHolder.Holder = holder
	}
	writeResponse(s.logger, cancel, resp, err, cs)
}

func (s *service) handleRemoteGetWaitingList(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	txnID := bytes.Clone(req.GetWaitingList.Txn.TxnID)
	select {
	case s.fetchWhoWaitingListC <- who{ctx: ctx, cancel: cancel, cs: cs, resp: resp, txnID: txnID}:
		return
	default:
		writeResponse(s.logger, cancel, resp, ErrDeadLockDetected, cs)
	}
}

func (s *service) handleAbortRemoteDeadlockTxn(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	// Routing uses the CN UUID, but wait generations belong to the exact
	// service instance. Never forward an abort back to a restarted owner.
	wait := req.GetAbortRemoteDeadlockTxn().Txn
	resp.AbortRemoteDeadlockTxn.OK = wait.WaiterAddress == s.serviceID
	if resp.AbortRemoteDeadlockTxn.OK {
		s.abortDeadlockTxn(wait, ErrDeadLockDetected)
	}
	writeResponse(s.logger, cancel, resp, nil, cs)
}

func (s *service) handleKeepRemoteLock(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	l, err := s.getLocalLockTable(ctx, req, resp)
	if err != nil ||
		l == nil {
		writeResponse(s.logger, cancel, resp, err, cs)
		return
	}

	s.activeTxnHolder.keepRemoteActiveTxn(req.KeepRemoteLock.ServiceID)
	s.activeTxnHolder.keepRemoteLockBindActive(req.KeepRemoteLock.ServiceID, req.LockTable)
	writeResponse(s.logger, cancel, resp, nil, cs)
}

func (s *service) getLocalLockTable(
	ctx context.Context,
	req *pb.Request,
	resp *pb.Response) (lockTable, error) {
	return s.getLocalLockTableWithContext(ctx, req, resp)
}

func (s *service) getLocalLockTableWithContext(
	ctx context.Context,
	req *pb.Request,
	resp *pb.Response) (lockTable, error) {
	var txnID []byte
	if req.Method == pb.Method_Lock {
		txnID = req.Lock.TxnID
	}
	l, err := s.getLockTableWithContext(
		ctx,
		req.LockTable.Group,
		req.LockTable.Table,
		txnID)
	if err != nil {
		return nil, err
	}
	if l == nil {
		rows, sharding := lockTableLookupInputsFromRequest(req)
		l, err = s.getLockTableWithCreateContext(
			ctx,
			req.LockTable.Group,
			req.LockTable.Table,
			rows,
			sharding,
			txnID,
			false)
		if err != nil {
			// Preserve caller/lock-budget cancellation so the client receives
			// the correct terminal error. Other allocator failures keep the
			// historical stale-bind signal used by remote retry handling.
			if ctx.Err() != nil || err == ErrLockTimeout || err == ErrTxnNotFound || moerr.IsLockTableBindChangedForFencedTxn(err) {
				return nil, err
			}
			return nil, ErrLockTableNotFound
		}
		if l.getBind().Changed(req.LockTable) {
			return nil, ErrLockTableNotFound
		}
	}
	bind := l.getBind()
	if bind.Changed(req.LockTable) {
		resp.NewBind = &bind
		return nil, nil
	}

	if _, ok := l.(*remoteLockTable); ok {
		// Assuming that we have cn0, cn1, and table1, we consider the following timing:
		// 1. at time t0, cn0 obtains the t1 lock table, and the lock-table bind is t1-cn0-table1-version1.
		// 2. at time t1, cn0 down.
		// 3. at time t2, cn0 restarted, and (t2-t1) < cfg.KeepBindTimeout，so lock-table allocator will keep
		//    the bind t1-cn0-table1-version1 valid
		// 4. cn1 try to lock table1 and gets the binding t1-cn0-table1-version1 from allocator or local cache, then
		//    sends a lock request to cn0.
		// 5. cn0 receive the lock request, but the lock-table bind is t1-cn0-table1-version2, and cn0 cn0 will consider
		//    this lock-table bind to be a remote lock table, because the serviceID(t1-cn0) != serviceID(t2-cn0). This
		//    will make rpc handle blocked.
		uuid := getUUIDFromServiceIdentifier(s.serviceID)
		uuidRequest := getUUIDFromServiceIdentifier(bind.ServiceID)
		if strings.EqualFold(uuid, uuidRequest) {
			s.logger.Warn("stale bind found, handle remote lock on remote lock table instance",
				zap.String("bind", bind.DebugString()))
			// only remove old bind lock table
			s.tableGroups.removeWithFilter(
				func(table uint64, lt lockTable) bool {
					return lt.getBind().Equal(bind)
				}, closeReasonBindChanged)
			return nil, ErrLockTableBindChanged
		}

		s.logger.Fatal("get local lock table, but found remote lock table, ip reused between two cns.",
			zap.String("request", req.DebugString()),
			zap.String("serviceID", s.serviceID),
			zap.String("request-lock-table", req.LockTable.DebugString()),
			zap.String("current-bind", bind.DebugString()))
	}

	return l, nil
}

func lockTableLookupInputsFromRequest(req *pb.Request) ([][]byte, pb.Sharding) {
	switch req.Method {
	case pb.Method_GetLockHolder:
		return [][]byte{req.GetLockHolder.Row}, req.GetLockHolder.Sharding
	case pb.Method_GetTxnLock:
		return [][]byte{req.GetTxnLock.Row}, req.LockTable.Sharding
	default:
		return req.Lock.Rows, req.Lock.Options.Sharding
	}
}

func (s *service) getTxnWaitingListOnRemote(
	parent context.Context,
	txnID []byte,
	createdOn string) ([]pb.WaitTxn, error) {
	ctx, cancel := context.WithTimeoutCause(parent, defaultRPCTimeout, moerr.CauseGetTxnWaitingListOnRemote)
	defer cancel()

	req := acquireRequest()
	defer releaseRequest(req)

	req.Method = pb.Method_GetWaitingList
	req.GetWaitingList.Txn.TxnID = txnID
	req.GetWaitingList.Txn.CreatedOn = createdOn

	resp, err := s.remote.client.Send(ctx, req)
	if err != nil {
		return nil, moerr.AttachCause(ctx, err)
	}
	defer releaseResponse(resp)
	v := resp.GetWaitingList.WaitingList
	return v, nil
}

func (s *service) abortRemoteDeadlockTxn(
	txn pb.WaitTxn) (bool, error) {
	ctx, cancel := context.WithTimeoutCause(context.Background(), defaultRPCTimeout, moerr.CauseAbortRemoteDeadlockTxn)
	defer cancel()

	req := acquireRequest()
	defer releaseRequest(req)

	req.Method = pb.Method_AbortRemoteDeadlockTxn
	req.AbortRemoteDeadlockTxn.Txn = txn

	resp, err := s.remote.client.Send(ctx, req)
	if err != nil {
		return false, moerr.AttachCause(ctx, err)
	}
	defer releaseResponse(resp)
	v := resp.AbortRemoteDeadlockTxn.OK
	return v, nil
}

func (s *service) unlockTimeoutRemoteTxn(ctx context.Context) {
	wait := s.cfg.RemoteLockTimeout.Duration
	timer := time.NewTimer(wait)
	defer timer.Stop()

	timeout := defaultRemoteTxnTimeout
	txnTimer := time.NewTimer(timeout)
	defer txnTimer.Stop()

	var timeoutTxns [][]byte
	timeoutServices := make(map[string]struct{})
	fenceTSByTxn := make(map[string]timestamp.Timestamp)
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			timeoutTxns = s.activeTxnHolder.getTimeoutRemoveTxn(
				timeoutServices,
				timeoutTxns,
				fenceTSByTxn,
				s.cfg.RemoteLockTimeout.Duration)
			if len(timeoutTxns) > 0 {
				s.logger.Warn("found orphans txns",
					bytesArrayField("txns", timeoutTxns))
				for _, txnID := range timeoutTxns {
					fenceTS := fenceTSByTxn[util.UnsafeBytesToString(txnID)]
					if fenceTS.IsEmpty() {
						s.logger.Warn("skip orphan unlock without allocator fence",
							bytesArrayField("txn", [][]byte{txnID}))
						continue
					}
					s.logger.Warn("unlock orphan txn with fence timestamp",
						bytesArrayField("txn", [][]byte{txnID}),
						zap.String("fence-ts", fenceTS.DebugString()))
					_ = s.unlockRemoteOrphan(ctx, txnID, fenceTS)
				}
			}

			timer.Reset(wait)
		case <-txnTimer.C:
			s.checkTxnTimeout(ctx)
			txnTimer.Reset(timeout)
		}
	}
}

func (s *service) checkTxnTimeout(ctx context.Context) {
	if s.isStatus(pb.Status_ServiceLockEnable) {
		return
	}
	txns := s.activeTxnHolder.getAllTxnID()
	for _, t := range txns {
		entry := s.activeTxnHolder.peekTxn(t)
		if entry.txn == nil {
			continue
		}
		createOn := entry.remoteService
		if len(createOn) == 0 {
			if canUnlock, fenceTS := s.canUnlockLocalTxn(t); canUnlock {
				s.logger.Warn("found timeout txn",
					bytesArrayField("txn", [][]byte{t}),
					zap.String("fence-ts", fenceTS.DebugString()))
				_ = s.Unlock(ctx, t, fenceTS)
			}
			continue
		}

		waitTxn := pb.WaitTxn{TxnID: t, CreatedOn: createOn}
		// Drain closes the entire holder. Reconfirm admission after the
		// liveness check and use only the final allocator fence.
		if s.activeTxnHolder.isValidRemoteTxn(waitTxn) {
			continue
		}
		if ok, fenceTS := s.activeTxnHolder.canUnlockRemoteTxn(waitTxn); ok {
			s.logger.Warn("found timeout txn",
				bytesArrayField("txn", [][]byte{t}),
				zap.String("fence-ts", fenceTS.DebugString()))
			_ = s.unlockRemoteOrphan(ctx, t, fenceTS)
		}
	}
}

func (s *service) canUnlockLocalTxn(t []byte) (bool, timestamp.Timestamp) {
	if s.cfg.TxnIterFunc == nil {
		return false, timestamp.Timestamp{}
	}
	valid := false
	s.cfg.TxnIterFunc(func(txnID []byte) bool {
		if bytes.Equal(t, txnID) {
			valid = true
			return false
		}
		return true
	})
	if valid {
		return false, timestamp.Timestamp{}
	}

	cannotCommit := []pb.OrphanTxn{
		{
			Service: s.serviceID,
			Txn:     [][]byte{t},
		},
	}

	h, ok := s.activeTxnHolder.(*mapBasedTxnHolder)
	if !ok {
		return false, timestamp.Timestamp{}
	}
	committing, err := h.notify(cannotCommit)
	if err != nil {
		// any error, we cannot make txn as a invalid txn
		return false, timestamp.Timestamp{}
	}
	// The target txn is safe to unlock only when TN confirms it is not
	// committing and returns an allocator fence that dominates future commits.
	return len(committing.CommittingTxn) == 0 && !committing.FenceTS.IsEmpty(), committing.FenceTS
}

type allocatorState struct {
	id      string
	version uint64
}

func getLockTableBindWithContext(
	parent context.Context,
	c Client,
	group uint32,
	tableID uint64,
	originTableID uint64,
	serviceID string,
	sharding pb.Sharding) (pb.LockTable, allocatorState, error) {
	req := acquireRequest()
	defer releaseRequest(req)

	req.Method = pb.Method_GetBind
	req.GetBind.ServiceID = serviceID
	req.GetBind.WithSourceEpoch = true
	req.GetBind.Table = tableID
	req.GetBind.OriginTable = originTableID
	req.GetBind.Sharding = sharding
	req.GetBind.Group = group

	resp, err := sendBindLookupRequest(parent, c, req)
	if err != nil {
		return pb.LockTable{}, allocatorState{}, err
	}
	defer releaseResponse(resp)
	v := resp.GetBind.LockTable
	return v, allocatorState{
		id:      resp.GetBind.AllocatorID,
		version: resp.GetBind.AllocatorVersion,
	}, nil
}

// Both direct and forwarded binding lookups report their own RPC deadline
// separately from the caller's lock-wait deadline.
func sendBindLookupRequest(parent context.Context, c Client, req *pb.Request) (*pb.Response, error) {
	ctx, cancel := context.WithTimeoutCause(parent, defaultRPCTimeout, moerr.CauseGetLockTableBind)
	defer cancel()
	resp, err := c.Send(ctx, req)
	if err == nil {
		return resp, nil
	}
	if errors.Is(err, context.DeadlineExceeded) && context.Cause(ctx) == moerr.CauseGetLockTableBind {
		// Forwarded replies preserve moerr codes and flatten joined Go errors.
		return resp, moerr.CauseGetLockTableBind
	}
	return resp, moerr.AttachCause(ctx, err)
}

type who struct {
	ctx    context.Context
	cancel context.CancelFunc
	resp   *pb.Response
	cs     morpc.ClientSession
	txnID  []byte
}

func (s *service) handleFetchWhoWaitingMe(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case w := <-s.fetchWhoWaitingListC:
			txn := s.activeTxnHolder.getActiveTxn(
				w.txnID,
				false,
				"")
			if txn == nil {
				writeResponse(s.logger, w.cancel, w.resp, nil, w.cs)
				continue
			}
			fetchCtx, fetchCancel := context.WithCancel(w.ctx)
			stopServiceCancel := context.AfterFunc(ctx, fetchCancel)
			_, fetchErr := txn.fetchWhoWaitingMe(
				fetchCtx,
				s.serviceID,
				w.txnID,
				func(wt pb.WaitTxn, waiterAddress string) bool {
					wt.WaiterAddress = waiterAddress
					w.resp.GetWaitingList.WaitingList = append(w.resp.GetWaitingList.WaitingList, wt)
					return true
				},
				func(ctx context.Context, group uint32, table uint64) (lockTable, error) {
					return s.getLockTable(ctx, group, table)
				})
			stopServiceCancel()
			fetchCancel()
			if fetchErr == errWaitSnapshotRetired {
				w.resp.GetWaitingList.WaitingList = nil
				fetchErr = nil
			}
			writeResponse(s.logger, w.cancel, w.resp, fetchErr, w.cs)
		}
	}
}
