// Copyright 2021 Matrix Origin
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

package compile

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/util/debug/goroutine"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

// CnServerMessageHandler receive and deal the message from cn-client.
//
// The message should always *pipeline.Message here.
// there are 2 types of pipeline message now.
//
//  1. notify message :
//     a message to tell the dispatch pipeline where its remote receiver are.
//     and we use this connection's write-back method to send the data.
//     or
//     a message to stop the running pipeline.
//
//  2. scope message :
//     a message contains the encoded pipeline.
//     we decoded it and run it locally.
func CnServerMessageHandler(
	ctx context.Context,
	serverAddress string,
	message morpc.Message,
	cs morpc.ClientSession,
	storageEngine engine.Engine, fileService fileservice.FileService, lockService lockservice.LockService,
	queryClient qclient.QueryClient,
	HaKeeper logservice.CNHAKeeperClient, udfService udf.Service, txnClient client.TxnClient,
	autoIncreaseCM *defines.AutoIncrCacheManager,
	messageAcquirer func() morpc.Message) (err error) {

	startTime := time.Now()
	var lifecycle *pipelineStreamLifecycle
	defer func() {
		v2.PipelineServerDurationHistogram.Observe(time.Since(startTime).Seconds())

		if e := recover(); e != nil {
			if lifecycle != nil {
				lifecycle.remove()
				lifecycle.markCleaned()
			}
			err = moerr.ConvertPanicError(ctx, e)
			getLogger(lockService.GetConfig().ServiceID).Error("panic in CnServerMessageHandler",
				zap.String("error", err.Error()))
			err = errors.Join(err, cs.Close())
		}
	}()

	// check message is valid.
	msg, ok := message.(*pipeline.Message)
	if !ok {
		logutil.Errorf("cn server should receive *pipeline.Message, but get %v", message)
		panic("cn server receive a message with unexpected type")
	}
	if msg.DebugMsg != "" {
		logutil.Infof("%s, goRoutineId=%d", msg.GetDebugMsg(), goroutine.GetRoutineId())
	}
	colexecServer := colexec.GetServer(lockService.GetConfig().ServiceID)
	if colexecServer == nil {
		return moerr.NewInternalErrorf(ctx, "colexec server is not initialized for CN %s", lockService.GetConfig().ServiceID)
	}
	if msg.GetCmd() == pipeline.Method_PipelineStreamFinish {
		return handlePipelineStreamFinish(ctx, msg, cs, messageAcquirer)
	}
	if msg.GetCmd() == pipeline.Method_PipelineBatchAck {
		return handlePipelineBatchAck(msg, cs)
	}

	// prepare the receiver structure, just for easy using the `send` method.
	receiver, err := newMessageReceiverOnServer(ctx, serverAddress, msg,
		cs, messageAcquirer, storageEngine, fileService, lockService, queryClient, HaKeeper, udfService, txnClient, autoIncreaseCM, colexecServer)
	if err != nil {
		if sendErr := receiver.sendError(err); sendErr != nil {
			return errors.Join(err, sendErr)
		}
		return nil
	}
	defer receiver.releaseWarningBudget()
	if release := receiver.procBuildHelper.releaseSnapshot; release != nil {
		defer release()
	}

	finishNegotiated := false
	if receiver.supportsFinishAck() {
		lifecycle, err = registerPipelineStreamLifecycle(
			receiver.clientSession,
			receiver.messageId,
			newPipelineBatchFlow(
				msg.GetRequestedBatchCreditCount(),
				msg.GetRequestedBatchCreditBytes()))
		finishNegotiated = err == nil
		if err != nil {
			return err
		}
		receiver.streamLifecycle = lifecycle
		receiver.abortBatchFlowForPendingStop()
		receiver.acceptedTeardownMode = pipeline.StreamTeardownMode_FinishAck
	}

	// Register negotiated lifecycle ownership before execution. A locally
	// requested StopSending may make execution return an error, but its terminal
	// response and FIN still need the same cleanup barrier.
	handlerErr := handlePipelineMessage(&receiver)
	if handlerErr == nil && lifecycle != nil && lifecycle.batchFlow != nil {
		handlerErr = waitUntilPipelineBatchFlowDrained(
			receiver.messageCtx,
			receiver.connectionCtx,
			lifecycle.batchFlow,
			func(count int, bytes uint64) {
				logutil.Warn("pipeline batch drain delayed before terminal response",
					zap.Uint64("stream-id", receiver.messageId),
					zap.String("remote-address", receiver.clientSession.RemoteAddress()),
					zap.String("query-id", receiver.procBuildHelper.id),
					zap.String("statement-id", receiver.procBuildHelper.StmtId.String()),
					zap.Int("outstanding-batches", count),
					zap.Uint64("outstanding-bytes", bytes))
			})
	}
	responseSent := false
	if receiver.messageTyp != pipeline.Method_StopSending {
		// stop message only close a running pipeline, there is no need to reply the finished-message.
		if handlerErr != nil {
			err = receiver.sendError(handlerErr)
		} else {
			err = receiver.sendEndMessage()
		}
		responseSent = err == nil
	} else {
		err = handlerErr
	}

	// if this message is responsible for the execution of certain pipelines, they should be ended after message processing is completed.
	if receiver.messageTyp == pipeline.Method_PipelineMessage || receiver.messageTyp == pipeline.Method_PrepareDoneNotifyMessage {
		// keep listening until connection was closed
		// to prevent some strange handle order between 'stop sending message' and others.
		// todo: it is tcp connection now. should be very careful, we should listen to stream context next day.
		if responseSent && finishNegotiated {
			finishReceived := lifecycle.waitForFinish(receiver.messageCtx, receiver.connectionCtx)
			receiver.colexecServer.RemoveRelatedPipeline(receiver.clientSession, receiver.messageId)
			lifecycle.markCleaned()
			if !finishReceived {
				_ = receiver.clientSession.Close()
			}
			return nil
		}
		if lifecycle != nil {
			lifecycle.remove()
		}
		if handlerErr == nil && err == nil {
			receiver.waitUntilDisconnectedOrCancelled()
		}
		receiver.colexecServer.RemoveRelatedPipeline(receiver.clientSession, receiver.messageId)
	}
	return err
}

// waitUntilPipelineBatchFlowDrained preserves the ownership boundary between
// an internal receiver-driven StopSending and cancellation of the query or its
// connection.  StopSending aborts outstanding batch credits so this wait can
// finish, but it is a successful terminal path only while both external
// contexts remain active.
func waitUntilPipelineBatchFlowDrained(
	messageCtx context.Context,
	connectionCtx context.Context,
	flow *pipelineBatchFlow,
	onDelayed func(count int, bytes uint64),
) error {
	err := flow.waitUntilDrained(messageCtx, connectionCtx, onDelayed)
	if err == nil {
		return nil
	}
	if messageCtx != nil && messageCtx.Err() != nil {
		return moerr.AttachCause(messageCtx, messageCtx.Err())
	}
	if connectionCtx != nil && connectionCtx.Err() != nil {
		return moerr.NewStreamClosed(messageCtx)
	}
	if flow.wasStoppedByReceiver() && process.IsCancellation(err) {
		return nil
	}
	return err
}

// waitUntilDisconnectedOrCancelled blocks until either the client connection is
// closed or the message context is cancelled (e.g. the query was killed). It
// keeps listening so a remote dispatch can still stream data back, but no longer
// hangs forever on the TCP connection alone when the query is cancelled
// (issue #25025).
func (receiver *messageReceiverOnServer) waitUntilDisconnectedOrCancelled() {
	select {
	case <-receiver.connectionCtx.Done():
	case <-receiver.messageCtx.Done():
	}
}

// abortBatchFlowForPendingStop closes the registration race with StopSending.
// StopSending first publishes a colexec cancellation tombstone and then looks
// up the lifecycle; registration publishes the lifecycle and then checks that
// tombstone. Whichever message wins, one side observes the other side's state.
func (receiver *messageReceiverOnServer) abortBatchFlowForPendingStop() {
	if receiver.streamLifecycle == nil || receiver.colexecServer == nil {
		return
	}
	if receiver.colexecServer.HasPendingPipelineCancellation(
		receiver.clientSession, receiver.messageId,
	) {
		receiver.streamLifecycle.batchFlow.stop(
			moerr.NewQueryInterrupted(receiver.messageCtx),
		)
	}
}

func handlePipelineMessage(receiver *messageReceiverOnServer) (err error) {

	switch receiver.messageTyp {
	case pipeline.Method_PrepareDoneNotifyMessage:
		dispatchProc, dispatchNotifyCh, err := receiver.GetProcByUuid(receiver.messageUuid)
		if err != nil {
			return err
		}
		if dispatchProc == nil || dispatchNotifyCh == nil {
			err = moerr.NewInvalidStateNoCtxf(
				"remote dispatch receiver %s attached with incomplete registration",
				receiver.messageUuid.String(),
			)
			receiver.cancelConsumedDispatchRegistration(dispatchProc, err)
			return err
		}

		infoToDispatchOperator := &process.WrapCs{
			ReceiverDone: false,
			MsgId:        receiver.messageId,
			Uid:          receiver.messageUuid,
			Cs:           receiver.clientSession,
			Err:          make(chan error, 1),
		}
		if receiver.streamLifecycle != nil && receiver.streamLifecycle.batchFlow != nil {
			flow := receiver.streamLifecycle.batchFlow
			infoToDispatchOperator.BatchCredits, infoToDispatchOperator.ByteCredits = flow.accepted()
			infoToDispatchOperator.ReserveBatch = func(ctx context.Context, size uint64) (uint64, error) {
				seq, err := flow.reserve(ctx, receiver.connectionCtx, size)
				if err != nil && ctx.Err() == nil && infoToDispatchOperator.ReceiverStopped.Load() && flow.wasStoppedByReceiver() {
					return 0, process.ErrRemoteReceiverStopped
				}
				return seq, err
			}
			infoToDispatchOperator.RollbackBatch = flow.rollback
			infoToDispatchOperator.StopBatch = func() { flow.stop(moerr.NewQueryInterrupted(receiver.messageCtx)) }
		}
		receiver.colexecServer.RecordDispatchPipeline(receiver.clientSession, receiver.messageId, infoToDispatchOperator)

		connectionDone := contextDone(receiver.connectionCtx)
		registered := false
		for !registered {
			select {
			case dispatchNotifyCh <- infoToDispatchOperator:
				registered = true
			case <-connectionDone:
				if infoToDispatchOperator.ReceiverStopped.Load() {
					// The stopped receiver still has to reach the producer, even
					// if the client has already closed its connection.
					connectionDone = nil
					continue
				}
				err = moerr.NewStreamClosed(receiver.getMessageContext())
				dispatchProc.Cancel(err)
				return err
			case <-contextDone(receiver.messageCtx):
				err = remoteRegistrationContextError(receiver.messageCtx)
				dispatchProc.Cancel(err)
				return err
			case <-contextDone(dispatchProc.Ctx):
				return remoteRegistrationContextError(dispatchProc.Ctx)
			}
		}

		select {
		case <-contextDone(receiver.connectionCtx):
			if !infoToDispatchOperator.ReceiverStopped.Load() {
				err = moerr.NewStreamClosed(receiver.getMessageContext())
				dispatchProc.Cancel(err)
			}
		case <-contextDone(receiver.messageCtx):
			err = remoteRegistrationContextError(receiver.messageCtx)
			dispatchProc.Cancel(err)

		// there is no need to check the dispatchProc.Ctx.Done() here.
		// because we need to receive the error from dispatchProc.DispatchNotifyCh.
		case err = <-infoToDispatchOperator.Err:
			if err == nil && receiver.messageCtx != nil && receiver.messageCtx.Err() != nil {
				err = remoteRegistrationContextError(receiver.messageCtx)
				dispatchProc.Cancel(err)
			} else if err == nil && receiver.connectionCtx != nil && receiver.connectionCtx.Err() != nil &&
				!infoToDispatchOperator.ReceiverStopped.Load() {
				err = moerr.NewStreamClosed(receiver.getMessageContext())
				dispatchProc.Cancel(err)
			}
		}
		// A stop can arrive while dispatch is writing a batch. Wait for the
		// in-flight write before returning a terminal response, and preserve a
		// connection failure that won the race with that stop.
		if infoToDispatchOperator.ReceiverStopped.Load() {
			infoToDispatchOperator.Lock()
			failed := infoToDispatchOperator.ReceiverDone
			infoToDispatchOperator.Unlock()
			if err == nil && failed {
				err = moerr.NewStreamClosed(receiver.getMessageContext())
				dispatchProc.Cancel(err)
			}
		}
		return err

	case pipeline.Method_PipelineMessage:
		runCompile, errBuildCompile := receiver.newCompile()
		if errBuildCompile != nil {
			return errBuildCompile
		}
		var allocationAttempt *statementAllocationAttempt
		var allocationParticipant *remoteAllocationStatementParticipant
		var allocationGroupKey string
		var localAllocation resource.AllocationAccountTotals
		var localAllocationQuality resource.QualityFlags
		var runErr error
		sharedMessageBoard := runCompile.MessageBoard
		memoryPool := runCompile.proc.Mp()
		statementGroupEnabled := len(runCompile.remoteFragmentCounts) > 0
		participantFinished := false
		// This outer defer is the last-resort owner for a participant if the
		// normal terminal path itself panics. Keep the Compile alive until after
		// this guard runs: Release can make the pooled object reachable by a new
		// RPC while terminal cleanup still needs its stable attempt references.
		defer func() {
			recovered := recover()
			defer runCompile.Release()
			if allocationParticipant != nil && !participantFinished {
				if allocationAttempt != nil {
					runCompile.allocationAttempt = nil
				}
				allocationParticipant.stage(allocationAttempt, memoryPool)
				cause := err
				if recovered != nil {
					cause = joinAllocationLifecycleErrors(
						cause,
						moerr.ConvertPanicError(receiver.messageCtx, recovered),
					)
				}
				_, terminalErr := allocationParticipant.finish(cause)
				err = joinAllocationLifecycleErrors(err, terminalErr)
				participantFinished = true
			}
			if recovered != nil {
				panic(recovered)
			}
		}()
		defer func() {
			if recovered := recover(); recovered != nil {
				err = joinAllocationLifecycleErrors(
					err,
					moerr.ConvertPanicError(receiver.messageCtx, recovered),
				)
			}
			// Capture operator and descendant facts before cleanup. The MPool
			// snapshot intentionally follows Compile.clear so temporary execution
			// allocations are released before LiveBytesAtSeal is measured. The
			// descendant snapshot is already reduced under AnalyzeModule's mutex;
			// sender quiescence remains the lifecycle contract for this boundary.
			var localDelta resource.Delta
			var descendant remoteResourceSnapshot
			var expectedDirect uint64
			err = joinAllocationLifecycleErrors(err, allocationLifecycleCall(func() error {
				localDelta = collectScopeResourceDelta(
					runCompile.scopes,
					receiver.cnInformation.cnAddr,
				)
				descendant = runCompile.anal.remoteResourceSummary()
				expectedDirect = countExpectedRemoteScopes(
					runCompile.scopes,
					receiver.cnInformation.cnAddr,
				)
				return nil
			}))
			var terminal remoteAllocationStatementTerminal
			if warnings := runCompile.proc.GetWarningDiagnosticBatch(); warnings != nil {
				warnings.CloseForWrites()
				receiver.warningTotal, receiver.warningRecords, receiver.warningExpressions,
					receiver.warningBudget, receiver.warningCharge, _, receiver.warningGroupConcatCuts, receiver.warningConstraintCount, receiver.warningConstraintCutoff = warnings.TakeRemoteWithConstraints()
				runCompile.proc.SetWarningDiagnosticBatch(nil)
			}
			if allocationAttempt != nil {
				runCompile.allocationAttempt = nil
			}
			allocationParticipant.stage(allocationAttempt, memoryPool)
			err = joinAllocationLifecycleErrors(err, allocationLifecycleCall(func() error {
				if statementGroupEnabled {
					// The remote statement group, rather than any one fragment Compile,
					// owns the shared multi-CN board. Detach it before clear resets the
					// fragment-local Compile state. A fragment rejected before it joins a
					// group is terminal for the statement, so it closes its unowned board.
					if allocationParticipant == nil {
						sharedMessageBoard.CloseAndDrain()
					}
					runCompile.MessageBoard = message.NewMessageBoard()
					runCompile.proc.SetMessageBoard(runCompile.MessageBoard)
				}
				runCompile.clear()
				return nil
			}))
			terminal, terminalErr := allocationParticipant.finish(err)
			participantFinished = true
			err = joinAllocationLifecycleErrors(err, terminalErr)
			for _, snapshot := range terminal.allocation {
				localAllocationQuality |= localAllocation.AddGeneration(
					snapshot.Peak,
					snapshot.Used,
					snapshot.State == mpool.AllocationAccountTerminalValid,
				)
			}
			var localMemory resource.MemoryDomainSummary
			var localMemoryQuality resource.QualityFlags
			if !statementGroupEnabled {
				err = joinAllocationLifecycleErrors(err, allocationLifecycleCall(func() error {
					localMemory, localMemoryQuality = memoryPool.ResourceSnapshot()
					return nil
				}))
			}
			aggregate := composeRemoteResourceAggregate(
				localDelta,
				localMemory,
				localMemoryQuality,
				descendant,
				expectedDirect,
			)
			aggregate.Delta.Quality |= localAllocationQuality |
				resource.MergeAllocationAccountTotals(
					&aggregate.Allocation,
					localAllocation,
				)
			aggregate.Delta.Quality |= terminal.quality |
				resource.MergeMemoryTotals(&aggregate.Memory, terminal.memory)
			if allocationParticipant != nil {
				addRemoteAllocationGroupSignal(
					&aggregate,
					allocationGroupKey,
					terminal.complete,
				)
			}
			receiver.resourceDelta = aggregate.Delta
			receiver.resourceMemory = aggregate.Memory
			receiver.resourceAllocation = aggregate.Allocation
			receiver.resourceMissingFragments = aggregate.MissingFragmentCount
			receiver.resourceMissingMemoryDomains = aggregate.MissingMemoryDomainCount
			receiver.resourcePendingAllocationGroups = aggregate.PendingAllocationGroups
			receiver.resourceCompletedAllocationGroups = aggregate.CompletedAllocationGroups
		}()
		if statementGroupEnabled {
			expectedFragments, ok := runCompile.remoteFragmentCounts[runCompile.addr]
			if !ok || expectedFragments == 0 {
				return errors.Join(
					mpool.ErrAllocationAccountInvariant,
					moerr.NewInternalErrorNoCtx(
						"remote fragment topology has no local CN entry",
					),
				)
			}
			// Capture the function value for this execution generation. Both the
			// Compile and Process fields are reset after an early sibling returns;
			// looking up proc.Cancel later could cancel an unrelated generation.
			remoteCancel := runCompile.proc.Cancel
			allocationGroupKey = remoteAllocationStatementGroupKey(
				runCompile.remoteExecutionID,
				runCompile.addr,
			)
			allocationParticipant, runErr = acquireRemoteAllocationStatementParticipant(
				allocationGroupKey,
				runCompile.MessageBoard,
				expectedFragments,
				func(cause error) {
					if remoteCancel != nil {
						remoteCancel(cause)
					}
				},
			)
			if runErr != nil {
				return runErr
			}
		}

		// decode and running the pipeline.
		s, runErr := decodeScope(receiver.scopeData, runCompile.proc, true, runCompile.e)
		if runErr != nil {
			return runErr
		}
		restoreRemoteParallelConnectorEdges(s, runCompile.addr)
		if !receiver.needNotReply {
			s = appendWriteBackOperator(runCompile, s)
		}

		// For remote run, workspace needs to be created early before any code
		// that might access it (e.g., operator Prepare methods, InitPipelineContextToExecuteQuery).
		// Previously, workspace was only created in handleDbRelContext which is called
		// later in MergeRun, causing potential nil pointer panics.
		if runCompile.proc.GetTxnOperator() != nil && runCompile.proc.GetTxnOperator().GetWorkspace() == nil {
			if disttaeEngine, ok := runCompile.e.(*disttae.Engine); ok {
				ws := disttae.NewTxnWorkSpace(disttaeEngine, runCompile.proc)
				runCompile.proc.GetTxnOperator().AddWorkspace(ws)
				ws.BindTxnOp(runCompile.proc.GetTxnOperator())
			}
		}

		runCompile.scopes = []*Scope{s}
		if runErr = validateRemoteAllocationTopologyCapability(
			runCompile.scopes,
			runCompile.remoteFragmentCounts,
		); runErr != nil {
			return runErr
		}
		if statementGroupEnabled {
			runErr = runCompile.ensureAllocationAccountLifecycle(
				func(mpool.AllocationAccountTerminalSnapshot) {},
			)
			if runErr == nil {
				allocationAttempt, runErr = runCompile.beginAllocationAccountAttempt()
			}
		}
		if runErr != nil {
			return runErr
		}
		runCompile.InitPipelineContextToExecuteQuery()
		runCompile.proc.BeginRemoteGroupConcatAttempt()
		// The connection may close while a shared role loader is inside catalog
		// I/O. Pipeline cancellation alone does not cancel its query context.
		if cache := runCompile.currentRolesCache; cache != nil {
			stop := context.AfterFunc(receiver.connectionCtx, cache.Close)
			defer stop()
			// StopSending cancels the root pipeline, not the query context used
			// by the shared loader. Capture this generation, never the pooled
			// Compile, and leave individual child cancellation independent.
			stopRoot := context.AfterFunc(runCompile.proc.Ctx, cache.Close)
			defer stopRoot()
		}
		normalizeRemoteDispatchReceiverAddresses(s, runCompile.addr)

		registrations, runErr := registerRemoteDispatchReceivers(s)
		if runErr != nil {
			return runErr
		}
		defer registrations.cleanup()
		receiver.colexecServer.RecordBuiltPipeline(receiver.clientSession, receiver.messageId, runCompile.proc)

		// running pipeline.
		if runErr = TryMarkQueryRunning(runCompile, runCompile.proc.GetTxnOperator()); runErr != nil {
			return runErr
		}
		defer func() {
			MarkQueryDone(runCompile, runCompile.proc.GetTxnOperator())
		}()

		runErr = s.MergeRun(runCompile)
		// A local early stop can still have delivered a truncated batch.
		// Report the fact even on cancellation. Only the coordinator may
		// promote it, once destination validation and all drains have ended.
		receiver.groupConcatCut, receiver.groupConcatComplete = runCompile.proc.GroupConcatAttempt().Status()
		if runErr == nil {
			receiver.firstGeneratedInsertID = runCompile.proc.GetStatementFirstGeneratedID()
			receiver.writtenInsertIDs = runCompile.proc.GetWrittenInsertIDs()
			runCompile.GenPhyPlan(runCompile)
			receiver.phyPlan = runCompile.anal.GetPhyPlan()
		}
		return runErr

	case pipeline.Method_StopSending:
		receiver.colexecServer.CancelPipelineSending(receiver.clientSession, receiver.messageId)
		abortPipelineBatchFlow(
			receiver.clientSession,
			receiver.messageId,
			moerr.NewQueryInterrupted(receiver.messageCtx),
		)

	default:
		panic(fmt.Sprintf("unknown pipeline message type %d.", receiver.messageTyp))
	}
	return nil
}

type remoteDispatchReceiverRegistrations struct {
	once          sync.Once
	registrations []*dispatch.RemoteReceiverRegistration
}

func (r *remoteDispatchReceiverRegistrations) cleanup() {
	if r == nil {
		return
	}
	r.once.Do(func() {
		for i := len(r.registrations) - 1; i >= 0; i-- {
			r.registrations[i].Cleanup()
		}
	})
}

func (r *remoteDispatchReceiverRegistrations) rollback(err error) {
	if r == nil {
		return
	}
	for i := range r.registrations {
		registration := r.registrations[i]
		if registration != nil {
			registration.Cancel(err)
		}
	}
	r.cleanup()
}

func registerRemoteDispatchReceivers(s *Scope) (*remoteDispatchReceiverRegistrations, error) {
	return registerDispatchReceivers([]*Scope{s}, func(*Scope) dispatchReceiverRegistrationMode {
		return registerDispatchReceiverTree
	})
}

func registerLocalDispatchReceivers(scopes []*Scope, localAddr string) (*remoteDispatchReceiverRegistrations, error) {
	return registerDispatchReceivers(scopes, func(s *Scope) dispatchReceiverRegistrationMode {
		if s.Magic != Remote || s.ipAddrMatch(localAddr) {
			return registerDispatchReceiverTree
		}
		if validateRemoteRunAddress(s.NodeInfo.Addr, localAddr) != nil || s.holdAnyCannotRemoteOperator() != nil {
			return skipDispatchReceivers
		}
		if !checkPipelineStandaloneExecutableAtRemote(s) {
			return registerDispatchReceiverTree
		}
		if _, ok := s.RootOp.(*dispatch.Dispatch); ok {
			return registerDispatchReceiverRoot
		}
		// The tree runs on another CN, so its own operators must not be
		// registered here. Its descendants can still RemoteRun back to this CN;
		// visit them to publish those local return dispatches early.
		return traverseDispatchReceiverChildren
	})
}

type dispatchReceiverRegistrationMode uint8

const (
	skipDispatchReceivers dispatchReceiverRegistrationMode = iota
	registerDispatchReceiverRoot
	registerDispatchReceiverTree
	traverseDispatchReceiverChildren
)

func registerDispatchReceivers(
	scopes []*Scope,
	registrationMode func(*Scope) dispatchReceiverRegistrationMode,
) (*remoteDispatchReceiverRegistrations, error) {
	registrations := &remoteDispatchReceiverRegistrations{}
	visitedScopes := make(map[*Scope]struct{})
	visitedDispatches := make(map[*dispatch.Dispatch]struct{})

	var registerScope func(*Scope) error
	registerScope = func(s *Scope) error {
		if s == nil {
			return nil
		}
		if _, ok := visitedScopes[s]; ok {
			return nil
		}
		visitedScopes[s] = struct{}{}
		mode := registrationMode(s)
		if mode == skipDispatchReceivers {
			return nil
		}

		registerDispatch := func(d *dispatch.Dispatch) error {
			if d == nil || len(d.RemoteRegs) == 0 {
				return nil
			}
			if _, ok := visitedDispatches[d]; ok {
				return nil
			}
			visitedDispatches[d] = struct{}{}
			if s.Proc == nil {
				return moerr.NewInternalErrorNoCtx("cannot register remote receiver without its scope process")
			}
			registration, err := d.RegisterRemoteReceiversWithHandle(s.Proc)
			if err != nil {
				return err
			}
			if registration != nil {
				registrations.registrations = append(registrations.registrations, registration)
			}
			return nil
		}

		if mode == registerDispatchReceiverRoot {
			if err := registerDispatch(s.RootOp.(*dispatch.Dispatch)); err != nil {
				return err
			}
		} else if mode == registerDispatchReceiverTree && s.RootOp != nil {
			if err := vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
				d, ok := op.(*dispatch.Dispatch)
				if !ok {
					return nil
				}
				return registerDispatch(d)
			}); err != nil {
				return err
			}
		}
		for _, pre := range s.PreScopes {
			if err := registerScope(pre); err != nil {
				return err
			}
		}
		return nil
	}

	for _, s := range scopes {
		if err := registerScope(s); err != nil {
			cancelScopeProcesses(scopes, err)
			registrations.rollback(err)
			return nil, err
		}
	}
	return registrations, nil
}

func cancelScopeProcesses(scopes []*Scope, err error) {
	visited := make(map[*Scope]struct{})
	var cancelScope func(*Scope)
	cancelScope = func(s *Scope) {
		if s == nil {
			return
		}
		if _, ok := visited[s]; ok {
			return
		}
		visited[s] = struct{}{}
		if s.Proc != nil && s.Proc.Cancel != nil {
			s.Proc.Cancel(err)
		}
		for _, pre := range s.PreScopes {
			cancelScope(pre)
		}
	}
	for _, s := range scopes {
		cancelScope(s)
	}
}

const (
	maxMessageSizeToMoRpc = 64 * mpool.MB
)

// message receiver's cn information.
type cnInformation struct {
	cnAddr      string
	storeEngine engine.Engine
	fileService fileservice.FileService
	lockService lockservice.LockService
	queryClient qclient.QueryClient
	hakeeper    logservice.CNHAKeeperClient
	udfService  udf.Service
	aicm        *defines.AutoIncrCacheManager
}

// information to rebuild a process.
type processHelper struct {
	id              string
	lim             process.Limitation
	unixTime        int64
	accountId       uint32
	txnOperator     client.TxnOperator
	releaseSnapshot func()
	txnClient       client.TxnClient
	sessionInfo     process.SessionInfo
	//analysisNodeList []int32
	StmtId                 uuid.UUID
	statementRuntimeIgnore bool
	statementRuntimeDML    bool
	maxExecutionTimeActive bool
	collectWarnings        bool
	warningRetentionLimit  uint32
	warningExpressionCount uint32
	prepareParams          pipeline.PrepareParamInfo
	affectedRows           int64
	remoteFragmentCounts   map[string]uint32
	remoteExecutionID      uuid.UUID
}

// messageReceiverOnServer supported a series methods to write back results.
type messageReceiverOnServer struct {
	messageCtx    context.Context
	connectionCtx context.Context

	messageId   uint64
	messageTyp  pipeline.Method
	messageUuid uuid.UUID

	cnInformation cnInformation
	// information to build a process.
	procBuildHelper processHelper

	clientSession   morpc.ClientSession
	messageAcquirer func() morpc.Message
	maxMessageSize  int
	scopeData       []byte

	needNotReply bool
	// firstGeneratedInsertID is reported only on a successful terminal response.
	firstGeneratedInsertID uint64
	writtenInsertIDs       process.WrittenInsertIDs

	requestedTeardownMode pipeline.StreamTeardownMode
	acceptedTeardownMode  pipeline.StreamTeardownMode
	streamLifecycle       *pipelineStreamLifecycle

	colexecServer *colexec.Server

	// result.
	phyPlan                           *models.PhyPlan
	resourceDelta                     resource.Delta
	resourceMemory                    resource.MemoryTotals
	resourceAllocation                resource.AllocationAccountTotals
	resourceMissingFragments          uint64
	resourceMissingMemoryDomains      uint64
	resourcePendingAllocationGroups   []remoteAllocationGroupPending
	resourceCompletedAllocationGroups []string
	warningConstraintCutoff           *process.WarningDiagnostic
	warningConstraintCount            uint64
	warningGroupConcatCuts            uint64
	groupConcatCut                    uint64
	groupConcatComplete               bool
	warningTotal                      uint64
	warningRecords                    []process.WarningDiagnostic
	warningExpressions                []uint64
	warningBudget                     *process.WarningDiagnosticBudget
	warningCharge                     uint64
}

func newMessageReceiverOnServer(
	ctx context.Context,
	cnAddr string,
	m *pipeline.Message,
	cs morpc.ClientSession,
	messageAcquirer func() morpc.Message,
	storeEngine engine.Engine,
	fileService fileservice.FileService,
	lockService lockservice.LockService,
	queryClient qclient.QueryClient,
	hakeeper logservice.CNHAKeeperClient,
	udfService udf.Service,
	txnClient client.TxnClient,
	aicm *defines.AutoIncrCacheManager,
	colexecServer *colexec.Server) (messageReceiverOnServer, error) {
	connectionCtx := cs.SessionCtx()
	receiver := messageReceiverOnServer{
		messageCtx:            ctx,
		connectionCtx:         connectionCtx,
		messageId:             m.GetId(),
		messageTyp:            m.GetCmd(),
		clientSession:         cs,
		messageAcquirer:       messageAcquirer,
		maxMessageSize:        maxMessageSizeToMoRpc,
		needNotReply:          m.NeedNotReply,
		requestedTeardownMode: m.GetRequestedTeardownMode(),
		colexecServer:         colexecServer,
	}
	receiver.cnInformation = cnInformation{
		cnAddr:      cnAddr,
		storeEngine: storeEngine,
		fileService: fileService,
		lockService: lockService,
		queryClient: queryClient,
		hakeeper:    hakeeper,
		udfService:  udfService,
		aicm:        aicm,
	}

	switch m.GetCmd() {
	case pipeline.Method_PrepareDoneNotifyMessage:
		opUuid, err := uuid.FromBytes(m.GetUuid())
		if err != nil {
			return receiver, err
		}
		receiver.messageUuid = opUuid

	case pipeline.Method_PipelineMessage:
		var err error
		// The morpc message context carries query cancellation and deadlines,
		// while the session context observes an early client disconnect. Either
		// event must release a remote snapshot logtail wait.
		processCtx, cancelProcess := context.WithCancel(ctx)
		stopConnectionCancel := context.AfterFunc(connectionCtx, cancelProcess)
		func() {
			defer cancelProcess()
			defer stopConnectionCancel()
			receiver.procBuildHelper, err = generateProcessHelper(processCtx, m.GetProcInfoData(), txnClient)
		}()
		if err != nil {
			return receiver, err
		}
		receiver.scopeData = m.Data
	}

	return receiver, nil
}

func (receiver *messageReceiverOnServer) supportsFinishAck() bool {
	if receiver.requestedTeardownMode != pipeline.StreamTeardownMode_FinishAck {
		return false
	}
	return receiver.messageTyp == pipeline.Method_PipelineMessage ||
		receiver.messageTyp == pipeline.Method_PrepareDoneNotifyMessage
}

func (receiver *messageReceiverOnServer) acquireMessage() (*pipeline.Message, error) {
	message, ok := receiver.messageAcquirer().(*pipeline.Message)
	if !ok {
		return nil, moerr.NewInternalError(receiver.messageCtx, "get a message with wrong type.")
	}
	message.SetID(receiver.messageId)
	if receiver.streamLifecycle != nil {
		count, bytes := receiver.streamLifecycle.batchFlow.accepted()
		message.AcceptedBatchCreditCount = count
		message.AcceptedBatchCreditBytes = bytes
	}
	return message, nil
}

// newCompile make and return a new compile to run a pipeline.
func (receiver *messageReceiverOnServer) newCompile() (*Compile, error) {
	// A remote compile used to have an unlimited local pool. HashBuild could
	// therefore grow until the CN was killed even though the process limitation
	// was already present on the wire. Keep a finite physical backstop while the
	// finer-grained HashBuild admission layer decides whether to spill or fail.
	poolCap, err := resolveRemoteCompileMPoolCap(receiver.procBuildHelper.lim)
	if err != nil {
		return nil, err
	}
	mp, err := mpool.NewMPool("compile", poolCap, mpool.NoFixed)
	if err != nil {
		return nil, err
	}
	pHelper, cnInfo := receiver.procBuildHelper, receiver.cnInformation

	// required deadline.
	runningCtx := defines.AttachAccountId(receiver.messageCtx, pHelper.accountId)
	if pHelper.maxExecutionTimeActive {
		runningCtx = process.WithStatementTimeout(runningCtx, process.StatementTimeoutExecution)
	}
	proc := process.NewTopProcess(
		runningCtx,
		mp,
		pHelper.txnClient,
		pHelper.txnOperator,
		cnInfo.fileService,
		cnInfo.lockService,
		cnInfo.queryClient,
		cnInfo.hakeeper,
		cnInfo.udfService,
		cnInfo.aicm,
		nil)
	proc.Base.UnixTime = pHelper.unixTime
	proc.Base.Id = pHelper.id
	proc.Base.Lim = pHelper.lim
	proc.Base.SessionInfo = pHelper.sessionInfo
	proc.Base.SessionInfo.StorageEngine = cnInfo.storeEngine
	if pHelper.collectWarnings {
		budget := process.NewWarningDiagnosticBudgetWithConstraintLimit(remoteWarningBudget(pHelper.lim, pHelper.remoteFragmentCounts), remoteWarningBudget(pHelper.lim, nil))
		warnings := process.NewWarningDiagnosticBatch(int(pHelper.warningRetentionLimit), false, budget)
		warnings.SetExpressionCount(pHelper.warningExpressionCount)
		proc.SetWarningDiagnosticBatch(warnings)
	}
	if pHelper.prepareParams.Length > 0 {
		prepareParams, err := vector.NewVecWithDataCopy(
			types.T_text.ToType(),
			int(pHelper.prepareParams.Length),
			pHelper.prepareParams.Data,
			pHelper.prepareParams.Area,
			proc.Mp(),
		)
		if err != nil {
			proc.Free()
			mpool.DeleteMPool(mp)
			return nil, err
		}
		for i := range pHelper.prepareParams.Nulls {
			if pHelper.prepareParams.Nulls[i] {
				prepareParams.GetNulls().Add(uint64(i))
			}
		}
		proc.SetOwnedPrepareParamsWithIsBin(prepareParams, append([]bool(nil), pHelper.prepareParams.IsBin...))
	}
	// Carry ROW_COUNT() state so row_count() pushed down to this remote CN reads
	// the previous statement's affected rows instead of the default 0.
	proc.SetAffectedRows(pHelper.affectedRows)
	{
		txn := proc.GetTxnOperator().Txn()
		txnId := txn.GetID()
		stmtProfile := process.NewStmtProfile(uuid.UUID(txnId), pHelper.StmtId)
		stmtProfile.SetRemoteStatementProfile(pHelper.statementRuntimeDML, pHelper.statementRuntimeIgnore)
		proc.Base.StmtProfile = stmtProfile
	}

	c := allocateNewCompile(proc)
	c.execType = plan2.ExecTypeAP_MULTICN
	c.e = cnInfo.storeEngine
	messageBoardID := remoteMessageBoardID(
		c.proc.GetStmtProfile().GetStmtId(),
		pHelper.remoteExecutionID,
	)
	c.MessageBoard = c.MessageBoard.SetMultiCN(c.GetMessageCenter(), messageBoardID)
	c.proc.SetMessageBoard(c.MessageBoard)
	c.anal = newAnalyzeModule()
	c.addr = receiver.cnInformation.cnAddr
	c.remoteFragmentCounts = maps.Clone(pHelper.remoteFragmentCounts)
	c.remoteExecutionID = pHelper.remoteExecutionID

	// a method to send back.
	c.execType = plan2.ExecTypeAP_MULTICN
	c.fill = func(b *batch.Batch, counter *perfcounter.CounterSet) error {
		return receiver.sendBatch(b)
	}

	return c, nil
}

func resolveRemoteCompileMPoolCap(lim process.Limitation) (int64, error) {
	globalCap := uint64(0)
	if cap := mpool.GlobalCap(); cap > 0 && cap < mpool.PB {
		globalCap = uint64(cap)
	}
	fileCacheHint := uint64(0)
	if hint := fileservice.GlobalMemoryCacheSizeHint.Load(); hint > 0 {
		fileCacheHint = uint64(hint)
	}
	return resolveRemoteCompileMPoolCapFrom(lim, system.CgroupMemoryLimit(), system.MemoryTotal(), globalCap, fileCacheHint)
}

func resolveRemoteCompileMPoolCapFrom(lim process.Limitation, cgroupLimit, memoryTotal, globalCap, fileCacheHint uint64) (int64, error) {
	effective := uint64(0)
	for _, candidate := range []uint64{cgroupLimit, memoryTotal, globalCap} {
		if candidate == 0 || candidate == math.MaxUint64 {
			continue
		}
		if effective == 0 || candidate < effective {
			effective = candidate
		}
	}
	if effective == 0 {
		return 0, process.ErrHashBuildCeilingMissing
	}
	reserve := effective / 10
	if reserve < 256*mpool.MB {
		reserve = 256 * mpool.MB
	}
	if fileCacheHint > reserve {
		reserve = fileCacheHint
	}
	if reserve >= effective {
		return 0, moerr.NewInternalErrorNoCtx("remote compile memory ceiling is too small")
	}
	cap := effective - reserve
	if lim.Size > 0 && uint64(lim.Size) < cap {
		cap = uint64(lim.Size)
	}
	if cap > uint64(math.MaxInt64) {
		return 0, moerr.NewInternalErrorNoCtx("remote compile memory cap exceeds int64")
	}
	return int64(cap), nil
}

func (receiver *messageReceiverOnServer) sendError(
	errInfo error) error {
	message, err := receiver.acquireMessage()
	if err != nil {
		return err
	}
	message.SetID(receiver.messageId)
	message.SetSid(pipeline.Status_MessageEnd)
	message.SetMessageType(receiver.messageTyp)
	message.AcceptedTeardownMode = receiver.acceptedTeardownMode
	if errInfo != nil {
		message.SetMoError(receiver.messageCtx, errInfo)
	}
	if err = receiver.setTerminalAnalysis(message); err != nil {
		return err
	}
	return receiver.clientSession.Write(receiver.messageCtx, message)
}

func (receiver *messageReceiverOnServer) sendBatch(
	b *batch.Batch) error {
	// there's no need to send the nil batch.
	if b == nil {
		return nil
	}

	data, err := b.MarshalBinary()
	if err != nil {
		return err
	}

	var batchSequence uint64
	batchSent := false
	flow := (*pipelineBatchFlow)(nil)
	if receiver.streamLifecycle != nil {
		flow = receiver.streamLifecycle.batchFlow
	}
	if flow != nil {
		flow.sendMu.Lock()
		defer flow.sendMu.Unlock()
		batchSequence, err = flow.reserve(
			receiver.messageCtx,
			receiver.connectionCtx,
			uint64(len(data)))
		if err != nil {
			return err
		}
		defer func() {
			if !batchSent {
				flow.rollback(batchSequence)
			}
		}()
	}

	dataLen := len(data)
	if dataLen <= receiver.maxMessageSize {
		m, errA := receiver.acquireMessage()
		if errA != nil {
			return errA
		}
		m.SetMessageType(pipeline.Method_BatchMessage)
		m.SetData(data)
		m.SetSid(pipeline.Status_Last)
		m.BatchSequence = batchSequence
		err = receiver.clientSession.Write(receiver.messageCtx, m)
		batchSent = err == nil
		return err
	}
	// if data is too large, cut and send
	for start, end := 0, 0; start < dataLen; start = end {
		m, errA := receiver.acquireMessage()
		if errA != nil {
			return errA
		}
		end = start + receiver.maxMessageSize
		if end >= dataLen {
			end = dataLen
			m.SetSid(pipeline.Status_Last)
		} else {
			m.SetSid(pipeline.Status_WaitingNext)
		}
		m.SetMessageType(pipeline.Method_BatchMessage)
		m.SetData(data[start:end])
		m.BatchSequence = batchSequence

		if err = receiver.clientSession.Write(receiver.messageCtx, m); err != nil {
			return err
		}
	}
	batchSent = true
	return nil
}

func (receiver *messageReceiverOnServer) sendEndMessage() error {
	message, err := receiver.acquireMessage()
	if err != nil {
		return err
	}
	message.SetSid(pipeline.Status_MessageEnd)
	message.SetID(receiver.messageId)
	message.SetMessageType(receiver.messageTyp)
	message.AcceptedTeardownMode = receiver.acceptedTeardownMode

	if err = receiver.setTerminalAnalysis(message); err != nil {
		return err
	}

	return receiver.clientSession.Write(receiver.messageCtx, message)
}

func (receiver *messageReceiverOnServer) setTerminalAnalysis(message *pipeline.Message) error {
	envelope := remoteTerminalEnvelope{
		TerminalResourceVersion:   remoteTerminalResourceVersion,
		Delta:                     receiver.resourceDelta,
		Memory:                    receiver.resourceMemory,
		Allocation:                receiver.resourceAllocation,
		MissingFragmentCount:      receiver.resourceMissingFragments,
		MissingMemoryDomainCount:  receiver.resourceMissingMemoryDomains,
		PendingAllocationGroups:   receiver.resourcePendingAllocationGroups,
		CompletedAllocationGroups: receiver.resourceCompletedAllocationGroups,
		WarningGroupConcatCuts:    receiver.warningGroupConcatCuts,
		WarningConstraintCount:    receiver.warningConstraintCount,
		WarningConstraintCutoff:   receiver.warningConstraintCutoff,
		GroupConcatCut:            receiver.groupConcatCut,
		GroupConcatComplete:       receiver.groupConcatComplete,
		WarningTotal:              receiver.warningTotal,
		WarningRecords:            receiver.warningRecords,
		WarningExpressions:        receiver.warningExpressions,
	}
	if receiver.phyPlan != nil {
		envelope.PhyPlan = *receiver.phyPlan
	}
	if len(message.GetErr()) == 0 {
		envelope.FirstGeneratedInsertID = receiver.firstGeneratedInsertID
		if receiver.writtenInsertIDs != (process.WrittenInsertIDs{}) {
			envelope.WrittenInsertIDs = &receiver.writtenInsertIDs
		}
	}
	data, err := marshalRemoteTerminalWithWarnings(envelope, receiver.maxMessageSize-1024)
	if err != nil {
		return err
	}
	message.SetAnalysis(data)
	return nil
}

func generateProcessHelper(ctx context.Context, data []byte, cli client.TxnClient) (processHelper, error) {
	procInfo := &pipeline.ProcessInfo{}
	err := procInfo.Unmarshal(data)
	if err != nil {
		return processHelper{}, err
	}
	if procInfo.WarningRetentionLimit > uint32(^uint16(0)) {
		return processHelper{}, moerr.NewInvalidInputNoCtx("invalid remote warning retention limit")
	}

	result := processHelper{
		id:                     procInfo.Id,
		lim:                    process.ConvertToProcessLimitation(procInfo.Lim),
		unixTime:               procInfo.UnixTime,
		accountId:              procInfo.AccountId,
		txnClient:              cli,
		affectedRows:           procInfo.AffectedRows,
		statementRuntimeIgnore: procInfo.StatementRuntimeIgnore,
		statementRuntimeDML:    procInfo.StatementRuntimeDml,
		maxExecutionTimeActive: procInfo.MaxExecutionTimeActive,
		collectWarnings:        procInfo.CollectWarningDiagnostics,
		warningRetentionLimit:  procInfo.WarningRetentionLimit,
		warningExpressionCount: procInfo.WarningExpressionCount,
		remoteFragmentCounts:   maps.Clone(procInfo.RemoteFragmentCounts),
	}
	if len(procInfo.RemoteExecutionId) > 0 {
		result.remoteExecutionID, err = uuid.FromBytes(procInfo.RemoteExecutionId)
		if err != nil {
			return processHelper{}, err
		}
	}
	if (len(result.remoteFragmentCounts) == 0) != (result.remoteExecutionID == uuid.Nil) {
		return processHelper{}, moerr.NewInternalErrorNoCtx(
			"incomplete remote allocation lifecycle metadata",
		)
	}
	result.sessionInfo, err = process.ConvertToProcessSessionInfo(procInfo.SessionInfo)
	if err != nil {
		return processHelper{}, err
	}
	result.prepareParams = procInfo.PrepareParams
	if sessLogger := procInfo.SessionLogger; len(sessLogger.SessId) > 0 {
		copy(result.sessionInfo.SessionId[:], sessLogger.SessId)
		copy(result.StmtId[:], sessLogger.StmtId)
		result.sessionInfo.LogLevel = process.EnumLogLevel2ZapLogLevel(sessLogger.LogLevel)
		// txnId, ignore. more in txnOperator.
	}

	result.txnOperator, result.releaseSnapshot, err = cli.NewWithSnapshot(ctx, procInfo.Snapshot)
	if err != nil {
		return processHelper{}, err
	}
	return result, nil
}

func newRemoteDispatchNotRegisteredYetError(_ context.Context, uid uuid.UUID) error {
	// Registration lag is an expected, retryable protocol state. Keep the
	// typed wire error without reporting every receiver attempt as an ERROR.
	return moerr.NewRemoteDispatchNotRegistered(moerr.NoReportContext(), uid.String())
}

func isRemoteDispatchNotRegisteredYetError(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrRemoteDispatchNotRegistered)
}

func (receiver *messageReceiverOnServer) TryGetProcByUuid(uid uuid.UUID) (*process.Process, process.RemotePipelineInformationChannel, error) {
	dispatchProc, notifyChannel, state, waiter := receiver.colexecServer.AttachProcByUuidOrWait(uid)
	waiter.Close()
	switch state {
	case colexec.RemoteReceiverAttachedNow:
		return dispatchProc, notifyChannel, nil
	case colexec.RemoteReceiverAlreadyAttached:
		return nil, nil, moerr.NewInvalidStateNoCtxf(
			"remote dispatch receiver %s is already attached", uid.String())
	case colexec.RemoteReceiverAlreadyClosed:
		return nil, nil, moerr.NewInvalidStateNoCtxf(
			"remote dispatch receiver %s is already closed", uid.String())
	}
	// A PrepareDoneNotify stream is one retry attempt. Its connection can be
	// closed after a NotRegistered response, so it must not own or tombstone the
	// query-wide receiver UUID while registration is still pending.
	return nil, nil, newRemoteDispatchNotRegisteredYetError(receiver.getMessageContext(), uid)
}

func (receiver *messageReceiverOnServer) GetProcByUuid(uid uuid.UUID) (*process.Process, process.RemotePipelineInformationChannel, error) {
	connectionDone := contextDone(receiver.connectionCtx)
	messageDone := contextDone(receiver.messageCtx)
	start := time.Now()
	var publishedWaiter *colexec.RemoteReceiverWaiter
	releasePublishedWaiter := func() {
		if publishedWaiter != nil {
			publishedWaiter.Close()
			publishedWaiter = nil
		}
	}
	handleAttachState := func(
		dispatchProc *process.Process,
		notifyChannel process.RemotePipelineInformationChannel,
		state colexec.RemoteReceiverAttachState,
	) (
		*process.Process,
		process.RemotePipelineInformationChannel,
		bool,
		error,
	) {
		switch state {
		case colexec.RemoteReceiverAttachedNow:
			releasePublishedWaiter()
			select {
			case <-connectionDone:
				err := moerr.NewStreamClosed(receiver.getMessageContext())
				receiver.cancelConsumedDispatchRegistration(dispatchProc, err)
				v2.PipelineRemoteReceiverWaitConnectionClosedHistogram.Observe(time.Since(start).Seconds())
				return nil, nil, true, err
			case <-messageDone:
				err := remoteRegistrationContextError(receiver.getMessageContext())
				receiver.cancelConsumedDispatchRegistration(dispatchProc, err)
				v2.PipelineRemoteReceiverWaitMessageCanceledHistogram.Observe(time.Since(start).Seconds())
				return nil, nil, true, err
			default:
			}
			v2.PipelineRemoteReceiverWaitReadyHistogram.Observe(time.Since(start).Seconds())
			return dispatchProc, notifyChannel, true, nil
		case colexec.RemoteReceiverAlreadyAttached:
			releasePublishedWaiter()
			v2.PipelineRemoteReceiverWaitAlreadyAttachedHistogram.Observe(time.Since(start).Seconds())
			return nil, nil, true, moerr.NewInvalidStateNoCtxf(
				"remote dispatch receiver %s is already attached", uid.String())
		case colexec.RemoteReceiverAlreadyClosed:
			releasePublishedWaiter()
			v2.PipelineRemoteReceiverWaitAlreadyClosedHistogram.Observe(time.Since(start).Seconds())
			return nil, nil, true, moerr.NewInvalidStateNoCtxf(
				"remote dispatch receiver %s is already closed", uid.String())
		default:
			return nil, nil, false, nil
		}
	}
	for {
		select {
		case <-connectionDone:
			releasePublishedWaiter()
			v2.PipelineRemoteReceiverWaitConnectionClosedHistogram.Observe(time.Since(start).Seconds())
			return nil, nil, moerr.NewStreamClosed(receiver.getMessageContext())
		case <-messageDone:
			releasePublishedWaiter()
			v2.PipelineRemoteReceiverWaitMessageCanceledHistogram.Observe(time.Since(start).Seconds())
			return nil, nil, remoteRegistrationContextError(receiver.getMessageContext())
		default:
		}

		dispatchProc, notifyChannel, state, waiter := receiver.colexecServer.AttachProcByUuidOrWait(uid)
		if proc, ch, done, err := handleAttachState(dispatchProc, notifyChannel, state); done {
			waiter.Close()
			return proc, ch, err
		}
		if publishedWaiter != nil {
			waiter.Close()
			releasePublishedWaiter()
			return nil, nil, moerr.NewInvalidStateNoCtxf(
				"remote dispatch receiver %s disappeared after publication", uid.String())
		}

		select {
		case <-connectionDone:
			waiter.Close()
			v2.PipelineRemoteReceiverWaitConnectionClosedHistogram.Observe(time.Since(start).Seconds())
			return nil, nil, moerr.NewStreamClosed(receiver.getMessageContext())
		case <-messageDone:
			waiter.Close()
			v2.PipelineRemoteReceiverWaitMessageCanceledHistogram.Observe(time.Since(start).Seconds())
			return nil, nil, remoteRegistrationContextError(receiver.getMessageContext())
		case <-waiter.Done():
			publishedWaiter = waiter
		}
	}
}

func contextDone(ctx context.Context) <-chan struct{} {
	if ctx == nil {
		return nil
	}
	return ctx.Done()
}

func remoteRegistrationContextError(ctx context.Context) error {
	if ctx == nil {
		return context.Canceled
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return context.Canceled
}

func (receiver *messageReceiverOnServer) getMessageContext() context.Context {
	if receiver.messageCtx != nil {
		return receiver.messageCtx
	}
	return context.Background()
}

func (receiver *messageReceiverOnServer) cancelConsumedDispatchRegistration(
	dispatchProc *process.Process,
	err error,
) {
	if dispatchProc != nil && dispatchProc.Cancel != nil {
		dispatchProc.Cancel(err)
	}
}
