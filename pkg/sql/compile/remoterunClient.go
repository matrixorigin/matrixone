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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/cnservice/cnclient"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/value_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

// MaxRpcTime is a default timeout time to rpc context if user never set this deadline.
// this is just a number I casually wrote, the purpose of doing this is that any message sent through rpc need a clear deadline.
const MaxRpcTime = time.Hour * 24

var pipelineStreamFinishClientTimeout = 30 * time.Second

// remoteRun sends a scope to remote node for running.
// and keep receiving the back results.
//
// we assume that, result message is always *pipeline.Message, and there are 3 cases for that:
// first, Message with error information.
// second, Message with EndFlag and Analysis Information.
// third, Message with batch data.
func (s *Scope) remoteRun(c *Compile) (sender *messageSenderOnClient, err error) {
	// a defer for safety.
	defer func() {
		if e := recover(); e != nil {
			err = moerr.ConvertPanicError(s.Proc.Ctx, e)
			getLogger(s.Proc.GetService()).Error("panic in scope remoteRun",
				zap.String("sql", c.sql),
				zap.String("error", err.Error()))
		}
	}()
	s.ScopeAnalyzer.Stop()
	if g := c.publishedView; g != nil {
		if err = g.checkTxn(s.Proc.Ctx, s.Proc.GetTxnOperator()); err != nil {
			return nil, err
		}
		if err = s.checkPublishedFragment(s.Proc.Ctx, g.snapshot); err != nil {
			return nil, err
		}
	}

	// encode structures which need to send.
	var scopeEncodeData, processEncodeData []byte
	var withoutOutput, folded bool
	scopeEncodeData, withoutOutput, processEncodeData, folded, err = prepareRemoteRunSendingData(
		c.sql,
		s,
		c.proc,
		c.remoteFragmentCounts,
		c.remoteExecutionID,
		c.publishedView,
	)
	if err != nil {
		return nil, err
	}
	if folded {
		getLogger(s.Proc.GetService()).
			Debug("fold variable expressions before remote run",
				zap.String("local-address", c.addr),
				zap.String("remote-address", s.NodeInfo.Addr))
	}

	// generate a new sender to do send work.
	sender, err = newMessageSenderOnClient(
		s.Proc.Ctx,
		s.Proc.GetService(),
		s.NodeInfo.Addr,
		s.Proc.Mp(),
		c.anal,
	)
	if err != nil {
		c.proc.Errorf(s.Proc.Ctx, "Failed to newMessageSenderOnClient sql=%s, txnID=%s, err=%v",
			c.sql, c.proc.GetTxnOperator().Txn().DebugString(), err)

		return nil, err
	}
	sender.statementProc = s.Proc
	sender.warningBatch = s.Proc.GetWarningDiagnosticBatch()
	sender.groupConcat = s.Proc.GroupConcatAttempt()

	debugMsg := ""
	_, sub_sql, exist := fault.TriggerFault("inject_send_pipeline")
	if exist {
		if strings.Contains(c.sql, sub_sql) {
			debugMsg = fmt.Sprintf("inject_send_pipeline: client2server,compile = %p", c)
		}
	}
	if err = sender.sendPipeline(scopeEncodeData, processEncodeData, withoutOutput, maxMessageSizeToMoRpc, debugMsg); err != nil {
		return sender, err
	}

	err = receiveMessageFromCnServer(s, withoutOutput, sender)
	return sender, err
}

// checkPipelineStandaloneExecutableAtRemote is responsible for checking the standalone excitability of the pipeline
// once it was sent to other remote node.
//
// it returns true if the pipeline has only the root operator capable of sending data to other outer pipeline.
func checkPipelineStandaloneExecutableAtRemote(s *Scope) bool {
	offender := findPipelineExternalLocalReceiver(s)
	if offender == nil {
		return true
	}

	switch offender.OpType() {
	case vm.Dispatch:
		s.Proc.Infof(
			s.Proc.Ctx,
			"txn id : %s, the pipeline %p cannot execute remotely because its dispatch operator targets another local pipeline tree.",
			s.Proc.GetTxnOperator().Txn().ID, s)
	case vm.Connector:
		s.Proc.Infof(
			s.Proc.Ctx,
			"txn id : %s, the pipeline %p cannot execute remotely because its connector targets another local pipeline tree.",
			s.Proc.GetTxnOperator().Txn().ID, s)
	}
	return false
}

// findPipelineExternalLocalReceiver returns the first non-root output operator
// whose in-process receiver is not owned by the scope tree. The root output is
// intentionally excluded: RemoteRun retains it on the caller and forwards the
// remotely executed child tree back through that output.
func findPipelineExternalLocalReceiver(s *Scope) vm.Operator {
	if s == nil {
		return nil
	}

	var regs = make(map[*process.WaitRegister]struct{})
	var toScan []*Scope
	// record which mergeReceivers this scope tree holds.
	{
		toScan = append(toScan, s)
		for len(toScan) > 0 {
			node := toScan[len(toScan)-1]
			toScan = toScan[:len(toScan)-1]
			if node == nil {
				continue
			}

			if len(node.PreScopes) > 0 {
				toScan = append(toScan, node.PreScopes...)
			}

			if node.Proc != nil {
				for i := range node.Proc.Reg.MergeReceivers {
					regs[node.Proc.Reg.MergeReceivers[i]] = struct{}{}
				}
			}
		}
	}

	// check if there are target channels from other trees.
	{
		if len(s.PreScopes) > 0 {
			toScan = append(toScan, s.PreScopes...)
		}

		for len(toScan) > 0 {
			node := toScan[len(toScan)-1]
			toScan = toScan[:len(toScan)-1]
			if node == nil {
				continue
			}

			if len(node.PreScopes) > 0 {
				toScan = append(toScan, node.PreScopes...)
			}
			if node.RootOp == nil {
				continue
			}

			if node.RootOp.OpType() == vm.Dispatch {
				t := node.RootOp.(*dispatch.Dispatch)
				for i := range t.LocalRegs {
					if _, ok := regs[t.LocalRegs[i]]; !ok {
						return node.RootOp
					}
				}
				continue
			}
			if node.RootOp.OpType() == vm.Connector {
				t := node.RootOp.(*connector.Connector)
				if _, ok := regs[t.Reg]; !ok {
					return node.RootOp
				}
				continue
			}
		}
	}

	return nil
}

func prepareRemoteRunSendingData(
	sqlStr string,
	s *Scope,
	proc *process.Process,
	remoteFragmentCounts map[string]uint32,
	remoteExecutionID uuid.UUID,
	generation *publishedViewExecution,
) (scopeData []byte, withoutOutput bool, processData []byte, folded bool, err error) {
	encodedScope, withoutOutput := getScopeForRemoteRunEncoding(s)
	encodedScope = copyBlockFiltersForRemoteRun(encodedScope)
	encodedScope, folded, err = foldVarExprsInRemoteRunScope(encodedScope, proc)
	if err != nil {
		return nil, false, nil, false, err
	}

	// Encode the ScopeList which need to be sent.
	if scopeData, err = encodeScope(encodedScope); err != nil {
		return nil, false, nil, false, err
	}

	// Encode the Process related information.
	if processData, err = encodeProcessInfo(
		s.Proc,
		sqlStr,
		remoteFragmentCounts,
		remoteExecutionID,
		generation,
	); err != nil {
		return nil, false, nil, false, err
	}

	return scopeData, withoutOutput, processData, folded, nil
}

func receiveMessageFromCnServer(s *Scope, withoutOutput bool, sender *messageSenderOnClient) error {
	if !withoutOutput {
		// if the last operator was connector,
		// we can send data to the receiver channel to reduce spool's copy.
		if _, isConnector := s.RootOp.(*connector.Connector); isConnector {
			return receiveMessageFromCnServerIfConnector(s, sender)
		}

		// generate a new pipeline to send data in local.
		// value_scan -> dispatch -> next pipeline.
		if _, isDispatch := s.RootOp.(*dispatch.Dispatch); isDispatch {
			return receiveMessageFromCnServerIfDispatch(s, sender)
		}

		return moerr.NewInternalError(s.Proc.Ctx, fmt.Sprintf("remote run pipeline has an unexpected operator [id = %d] at last.", s.RootOp.OpType()))
	}

	// if the last operator is neither a connector nor a dispatch,
	// this indicates that it is a pipeline that does not require any local cooperation;
	// we simply need to wait for the remote execution to finish.
	return receiveMessageFromCnServerIfOnlyRun(s, sender)
}

func receiveMessageFromCnServerIfOnlyRun(s *Scope, sender *messageSenderOnClient) error {
	var bat *batch.Batch
	var end bool
	var err error

	mp := s.Proc.Mp()
	// Waiting the EndMessage or ErrorMessage.
	// In fact, for a pipeline that only needs to be executed remotely but without sending data back,
	// there should be no message sent back except for EndMessage or ErrorMessage.
	// However, I have used a loop here to ensure that the query can still be executed normally even if this situation occurs.
	for {
		bat, end, err = sender.receiveBatch()
		if err != nil || end || bat == nil {
			return err
		}
		bat.Clean(mp)
		if err = sender.acknowledgeRemoteBatch(); err != nil {
			return err
		}
	}
}

func receiveMessageFromCnServerIfConnector(s *Scope, sender *messageSenderOnClient) error {
	var bat *batch.Batch
	var end bool
	var err error

	connectorOperator := s.RootOp.(*connector.Connector)
	connectorAnalyze := process.NewAnalyzer(
		connectorOperator.GetIdx(), connectorOperator.IsFirst, connectorOperator.IsLast, "connector")

	mp := s.Proc.Mp()
	nextReg := s.RootOp.(*connector.Connector).Reg
	for {
		bat, end, err = sender.receiveBatch()
		if err != nil || end || bat == nil {
			return err
		}
		connectorAnalyze.Network(bat)

		var receiverDone bool
		if receiverDone, err = forwardRemoteBatchWithContext(sender, nextReg, bat, mp); err != nil {
			return err
		}
		// A stopped receiver intentionally discarded the decoded batch, but the
		// remote sender still owns its credit until this ACK is sent.
		if err = sender.acknowledgeRemoteBatch(); err != nil {
			return err
		}
		if receiverDone {
			return nil
		}
	}
}

func receiveMessageFromCnServerIfDispatch(s *Scope, sender *messageSenderOnClient) error {
	var bat *batch.Batch
	var end bool
	var err error

	arg := s.RootOp.(*dispatch.Dispatch)
	fakeValueScanOperator := value_scan.NewArgument()
	if err = fakeValueScanOperator.Prepare(s.Proc); err != nil {
		return err
	}
	dispatchRunner := buildRemoteDispatchReceiverRoot(arg, fakeValueScanOperator)
	dispatchRunner.AdoptCleanupState(arg)
	defer func() {
		arg.AdoptCleanupState(dispatchRunner)
		dispatchRunner.Release()
		fakeValueScanOperator.Free(s.Proc, err != nil, err)
		fakeValueScanOperator.Batchs = nil
		fakeValueScanOperator.Release()
	}()

	if err = dispatchRunner.Prepare(s.Proc); err != nil {
		return err
	}
	dispatchAnalyze := dispatchRunner.GetOperatorBase().OpAnalyzer

	mp := s.Proc.Mp()
	for {
		bat, end, err = sender.receiveBatch()
		if err != nil || end || bat == nil {
			return err
		}

		dispatchAnalyze.Network(bat)
		fakeValueScanOperator.Batchs = append(fakeValueScanOperator.Batchs, bat)

		result, errCall := vm.Exec(dispatchRunner, s.Proc)
		bat.Clean(mp)
		if errCall != nil {
			return errCall
		}
		// ExecStop can mean that every receiver has already stopped. Release the
		// decoded batch's remote credit before ending the receive loop.
		if err = sender.acknowledgeRemoteBatch(); err != nil {
			return err
		}
		if result.Status == vm.ExecStop {
			return nil
		}
	}
}

func getScopeForRemoteRunEncoding(s *Scope) (*Scope, bool) {
	withoutOutput := true
	if s.RootOp == nil {
		return s, withoutOutput
	}

	if lastOpType := s.RootOp.OpType(); lastOpType == vm.Connector || lastOpType == vm.Dispatch {
		withoutOutput = false
		copied := *s
		if s.RootOp.GetOperatorBase().NumChildren() == 0 {
			copied.RootOp = nil
		} else {
			copied.RootOp = s.RootOp.GetOperatorBase().GetChildren(0)
		}
		return &copied, withoutOutput
	}
	return s, withoutOutput
}

func buildRemoteDispatchReceiverRoot(arg *dispatch.Dispatch, child vm.Operator) *dispatch.Dispatch {
	copied := dispatch.NewArgument()
	copied.IsSink = arg.IsSink
	copied.RecSink = arg.RecSink
	copied.RecCTE = arg.RecCTE
	copied.ShuffleType = arg.ShuffleType
	copied.FuncId = arg.FuncId
	copied.LocalRegs = arg.LocalRegs
	copied.RemoteRegs = arg.RemoteRegs
	copied.ShuffleRegIdxLocal = arg.ShuffleRegIdxLocal
	copied.ShuffleRegIdxRemote = arg.ShuffleRegIdxRemote
	copied.OperatorBase.OperatorInfo = arg.OperatorBase.OperatorInfo
	copied.AppendChild(child)
	return copied
}

// messageSenderOnClient support a series of methods
// to do sending message and receiving its returns.
type messageSenderOnClient struct {
	// sender's context
	// and cancel function (it exists if this context was recreated by us).
	ctx                context.Context
	ctxCancel          context.CancelFunc
	useInternalTimeout bool

	mp *mpool.MPool

	// anal was used to merge remote-run's cost analysis information.
	anal          *AnalyzeModule
	statementProc *process.Process
	warningBatch  *process.WarningDiagnosticBatch
	groupConcat   *process.GroupConcatAttempt

	// message sender and its data receiver.
	streamSender morpc.Stream
	receiveCh    chan morpc.Message

	// Two Flags to help us know the sender status.
	//
	// safeToClose should be true, if
	// 1. there has received the EndMessage or ErrorMessage from receiver.
	// or
	// 2. we have never sent a message in succeed.
	safeToClose bool
	// receiveClosed records a terminal signal from the receive channel. It
	// poisons backend reuse, but does not release the locally owned morpc Stream;
	// close must still call Stream.Close.
	receiveClosed      bool
	reuseEligible      bool
	terminalNegotiated bool
	expectedEnd        pipeline.Method
	stateMu            sync.Mutex
	closeOnce          sync.Once
	requestFinishAck   bool
	pendingBatchAck    uint64
	// allowCleanupCancellation is set after successful local cleanup. Pipeline
	// and query contexts may be intentionally cancelled by that cleanup; FIN
	// then runs on its own bounded context. Cancellation before this transition
	// still poisons reuse.
	allowCleanupCancellation bool

	// gaugeDecOnce ensures PipelineMessageSenderGauge.Dec() is called at most once when close() runs.
	gaugeDecOnce sync.Once
	terminalMu   sync.Mutex
	terminalSeen bool
	drainErr     error // written once by close, after receiver cleanup
}

func newMessageSenderOnClient(
	ctx context.Context,
	sid string,
	toAddr string,
	mp *mpool.MPool,
	analyzeModule *AnalyzeModule,
) (*messageSenderOnClient, error) {
	streamCtx := ctx
	var streamCtxCancel context.CancelFunc
	useInternalTimeout := false
	if _, ok := ctx.Deadline(); !ok {
		streamCtx, streamCtxCancel = context.WithTimeoutCause(ctx, MaxRpcTime, moerr.CauseNewMessageSenderOnClient)
		useInternalTimeout = true
	}
	cleanupStreamCtx := func() {
		if streamCtxCancel != nil {
			streamCtxCancel()
		}
	}

	if moruntime.ServiceRuntime(sid) == nil {
		cleanupStreamCtx()
		return nil, moerr.NewInternalErrorNoCtx("service runtime is not initialized")
	}
	pipelineClient := cnclient.GetPipelineClient(sid)
	if pipelineClient == nil {
		cleanupStreamCtx()
		return nil, moerr.NewInternalErrorNoCtx("pipeline client is not initialized")
	}

	streamSender, err := pipelineClient.NewStream(streamCtx, toAddr)
	if err != nil {
		err = moerr.AttachCause(streamCtx, err)
		cleanupStreamCtx()
		return nil, err
	}
	if streamSender == nil {
		cleanupStreamCtx()
		return nil, moerr.NewInternalErrorNoCtx("pipeline stream is not initialized")
	}

	sender := &messageSenderOnClient{
		ctx:                streamCtx,
		ctxCancel:          streamCtxCancel,
		useInternalTimeout: useInternalTimeout,
		safeToClose:        true,
		receiveClosed:      false,
		mp:                 mp,
		anal:               analyzeModule,
		streamSender:       streamSender,
		requestFinishAck:   pipelineStreamReuseEnabled(sid),
	}

	if sender.receiveCh == nil {
		sender.receiveCh, err = sender.streamSender.Receive()
	}

	// Only Inc() when we return a valid sender that the caller will eventually close();
	// when Receive() fails, close the stream here because remoteRun returns nil and never calls close().
	if err != nil {
		err = moerr.AttachCause(streamCtx, err)
		cleanupStreamCtx()
		_ = streamSender.Close(true)
		return nil, err
	}
	v2.PipelineMessageSenderGauge.Inc()
	return sender, nil
}

// useScopeContext transfers data consumption to the receiver's pipeline after
// its registration has been sent using the query lifetime.
func (sender *messageSenderOnClient) useScopeContext(scopeCtx context.Context) {
	deadline, hasDeadline := sender.ctx.Deadline()
	scopeDeadline, scopeHasDeadline := scopeCtx.Deadline()
	if !hasDeadline || (scopeHasDeadline && !deadline.Before(scopeDeadline)) {
		sender.ctx = scopeCtx
		if scopeHasDeadline {
			sender.useInternalTimeout = false
		}
		return
	}
	var cancel context.CancelFunc
	if sender.useInternalTimeout {
		sender.ctx, cancel = context.WithDeadlineCause(scopeCtx, deadline, moerr.CauseNewMessageSenderOnClient)
	} else {
		sender.ctx, cancel = context.WithDeadlineCause(scopeCtx, deadline, context.DeadlineExceeded)
	}
	previousCancel := sender.ctxCancel
	sender.ctxCancel = func() {
		cancel()
		if previousCancel != nil {
			previousCancel()
		}
	}
}

func pipelineStreamReuseEnabled(serviceID string) bool {
	runtime := moruntime.ServiceRuntime(serviceID)
	if runtime == nil {
		return true
	}
	value, ok := runtime.GetGlobalVariables(moruntime.EnablePipelineStreamReuse)
	if !ok {
		return true
	}
	enabled, ok := value.(bool)
	return ok && enabled
}

func (sender *messageSenderOnClient) requestStreamProtocols(message *pipeline.Message) {
	if !sender.requestFinishAck {
		return
	}
	message.RequestedTeardownMode = pipeline.StreamTeardownMode_FinishAck
	message.RequestedBatchCreditCount = pipelineBatchCreditCount
	message.RequestedBatchCreditBytes = pipelineBatchCreditBytes
}

func (sender *messageSenderOnClient) sendPipeline(
	scopeData, procData []byte, noDataBack bool, eachMessageSizeLimitation int, debugMsg string) error {
	sdLen := len(scopeData)
	if sdLen <= eachMessageSizeLimitation {
		message := cnclient.AcquireMessage()
		message.SetDebugMsg(debugMsg)
		message.SetID(sender.streamSender.ID())
		message.SetMessageType(pipeline.Method_PipelineMessage)
		message.SetData(scopeData)
		message.SetProcData(procData)
		message.SetSid(pipeline.Status_Last)
		sender.requestStreamProtocols(message)
		message.NeedNotReply = noDataBack
		if err := sender.streamSender.Send(sender.ctx, message); err != nil {
			return err
		}
		sender.markStreamActive(pipeline.Method_PipelineMessage)
		return nil
	}

	start := 0
	for start < sdLen {
		end := start + eachMessageSizeLimitation

		message := cnclient.AcquireMessage()
		message.SetDebugMsg(debugMsg)
		message.SetID(sender.streamSender.ID())
		message.SetMessageType(pipeline.Method_PipelineMessage)
		if end >= sdLen {
			message.SetData(scopeData[start:sdLen])
			message.SetProcData(procData)
			message.SetSid(pipeline.Status_Last)
		} else {
			message.SetData(scopeData[start:end])
			message.SetSid(pipeline.Status_WaitingNext)
		}
		message.NeedNotReply = noDataBack
		sender.requestStreamProtocols(message)

		if err := sender.streamSender.Send(sender.ctx, message); err != nil {
			return err
		}
		start = end
	}
	sender.markStreamActive(pipeline.Method_PipelineMessage)
	return nil
}

func (sender *messageSenderOnClient) markStreamActive(method pipeline.Method) {
	sender.stateMu.Lock()
	defer sender.stateMu.Unlock()
	sender.safeToClose = false
	sender.receiveClosed = false
	sender.reuseEligible = false
	sender.terminalNegotiated = false
	sender.allowCleanupCancellation = false
	sender.expectedEnd = method
}

func (sender *messageSenderOnClient) markReceiveClosed() {
	sender.stateMu.Lock()
	defer sender.stateMu.Unlock()
	sender.safeToClose = true
	sender.receiveClosed = true
	sender.reuseEligible = false
	sender.terminalNegotiated = false
}

func (sender *messageSenderOnClient) markTerminal(message *pipeline.Message, successful bool) {
	sender.stateMu.Lock()
	defer sender.stateMu.Unlock()
	sender.safeToClose = true
	sender.terminalNegotiated = message.GetCmd() == sender.expectedEnd &&
		message.GetAcceptedTeardownMode() == pipeline.StreamTeardownMode_FinishAck
	sender.reuseEligible = sender.terminalNegotiated &&
		(successful || sender.allowCleanupCancellation)
}

func (sender *messageSenderOnClient) prepareForLocalCleanup() {
	sender.stateMu.Lock()
	defer sender.stateMu.Unlock()
	sender.allowCleanupCancellation = true
	if sender.terminalNegotiated {
		sender.reuseEligible = true
	}
}

func (sender *messageSenderOnClient) receiveMessage() (morpc.Message, error) {
	select {
	case <-sender.ctx.Done():
		return nil, nil

	case val, ok := <-sender.receiveCh:
		if !ok || val == nil {
			sender.markReceiveClosed()
			return nil, moerr.NewStreamClosed(sender.ctx)
		}
		return val, nil
	}
}

func (sender *messageSenderOnClient) receiveBatch() (bat *batch.Batch, over bool, err error) {
	var val morpc.Message
	var m *pipeline.Message
	var dataBuffer []byte
	var batchSequence uint64

	for {
		val, err = sender.receiveMessage()
		if err != nil {
			return nil, false, err
		}
		if val == nil {
			if ctxErr := sender.contextDoneError(); ctxErr != nil {
				return nil, false, ctxErr
			}
			return nil, true, nil
		}

		m = val.(*pipeline.Message)
		if sequence := m.GetBatchSequence(); sequence != 0 {
			if batchSequence != 0 && batchSequence != sequence {
				return nil, false, moerr.NewInvalidStateNoCtxf(
					"remote batch fragments changed sequence from %d to %d",
					batchSequence, sequence)
			}
			batchSequence = sequence
		}
		if m.IsEndMessage() || len(m.GetErr()) > 0 {
			err := sender.receiveTerminal(m, true)
			return nil, err == nil, err
		}

		if dataBuffer == nil {
			dataBuffer = m.Data
		} else {
			dataBuffer = append(dataBuffer, m.Data...)
		}

		if m.WaitingNextToMerge() {
			continue
		}

		bat, err = decodeBatch(sender.mp, dataBuffer)
		/* 		bat := batch.NewOffHeapEmpty()
		   		if err := bat.UnmarshalBinary(dataBuffer); err != nil {
		   			bat.Clean(sender.mp)
		   			return bat, false, err
		   		} */
		if err == nil {
			if sender.pendingBatchAck != 0 {
				bat.Clean(sender.mp)
				return nil, false, moerr.NewInvalidStateNoCtx(
					"remote batch ACK was not sent before receiving the next batch")
			}
			sender.pendingBatchAck = batchSequence
		}
		return bat, false, err
	}
}

func (sender *messageSenderOnClient) acknowledgeRemoteBatch() error {
	sequence := sender.pendingBatchAck
	if sequence == 0 {
		return nil
	}
	message := cnclient.AcquireMessage()
	message.SetID(sender.streamSender.ID())
	message.SetMessageType(pipeline.Method_PipelineBatchAck)
	message.SetSid(pipeline.Status_Last)
	message.BatchAckSequence = sequence
	if err := sender.streamSender.Send(sender.ctx, message); err != nil {
		return err
	}
	sender.pendingBatchAck = 0
	return nil
}

func (sender *messageSenderOnClient) contextDoneError() error {
	if sender.ctx == nil {
		return nil
	}
	err := sender.ctx.Err()
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) && sender.useInternalTimeout {
		return moerr.NewRPCTimeout(sender.ctx)
	}
	return moerr.NewQueryInterrupted(sender.ctx)
}

func forwardRemoteBatchWithContext(
	sender *messageSenderOnClient,
	nextReg *process.WaitRegister,
	bat *batch.Batch,
	mp *mpool.MPool,
) (receiverDone bool, err error) {
	if nextReg == nil || nextReg.Ch2 == nil {
		bat.Clean(mp)
		return true, moerr.NewInternalErrorNoCtx("remote batch forward target is nil")
	}

	ctx := context.TODO()
	if sender == nil || sender.ctx == nil {
		if nextReg.SendDataDirect(ctx, bat, mp) {
			return false, nil
		}
		bat.Clean(mp)
		return true, nil
	}

	if nextReg.SendDataDirect(sender.ctx, bat, mp) {
		return false, nil
	}
	bat.Clean(mp)
	if err := sender.contextDoneError(); err != nil {
		return true, err
	}
	return true, nil
}

// no matter how we stop the remote-run, we should get the final remote cost here.
func (sender *messageSenderOnClient) waitingTheStopResponse() {
	sender.stateMu.Lock()
	receiveClosed, safeToClose := sender.receiveClosed, sender.safeToClose
	sender.stateMu.Unlock()
	if receiveClosed || safeToClose {
		return
	}

	// cannot use sender.ctx here, because ctx maybe done.
	maxWaitingTime, cancel := context.WithTimeoutCause(context.TODO(), 30*time.Second, moerr.CauseWaitingTheStopResponse)
	defer cancel()

	// send a stop sending message to message-receiver.
	if err := sender.streamSender.Send(
		maxWaitingTime,
		generateStopSendingMessage(sender.streamSender.ID())); err != nil {
		return
	}

	// wait an EndMessage response.
	for {
		select {
		case val, ok := <-sender.receiveCh:
			if !ok || val == nil {
				sender.markReceiveClosed()
				return
			}

			message := val.(*pipeline.Message)

			if message.IsEndMessage() || len(message.GetErr()) > 0 {
				// The same terminal owns diagnostics on normal and early EOF.
				// A local stop may suppress cancellation, never a strict cut.
				if err := sender.receiveTerminal(message, false); sender.groupConcat != nil && !process.IsCancellation(err) {
					sender.drainErr = err
				}
				return
			}

		case <-maxWaitingTime.Done():
			return
		}
	}
}

func generatePipelineStreamFinishMessage(streamID uint64) *pipeline.Message {
	message := cnclient.AcquireMessage()
	message.SetMessageType(pipeline.Method_PipelineStreamFinish)
	message.SetSid(pipeline.Status_Last)
	message.SetID(streamID)
	message.RequestedTeardownMode = pipeline.StreamTeardownMode_FinishAck
	return message
}

func (sender *messageSenderOnClient) finishStreamForReuse() bool {
	var senderDone <-chan struct{}
	sender.stateMu.Lock()
	allowCleanupCancellation := sender.allowCleanupCancellation
	sender.stateMu.Unlock()
	cancelCtx := sender.ctx
	if allowCleanupCancellation {
		cancelCtx = nil
	}
	if cancelCtx != nil && cancelCtx.Err() != nil {
		return false
	}
	if cancelCtx != nil {
		senderDone = cancelCtx.Done()
	}
	finishCtx, cancel := context.WithTimeout(context.Background(), pipelineStreamFinishClientTimeout)
	defer cancel()
	streamID := sender.streamSender.ID()
	if err := sender.streamSender.Send(finishCtx, generatePipelineStreamFinishMessage(streamID)); err != nil {
		return false
	}
	select {
	case value, ok := <-sender.receiveCh:
		if !ok || value == nil {
			sender.markReceiveClosed()
			return false
		}
		message, ok := value.(*pipeline.Message)
		return ok && message.GetID() == streamID &&
			message.GetCmd() == pipeline.Method_PipelineStreamFinishAck &&
			message.GetSid() == pipeline.Status_MessageEnd && len(message.GetErr()) == 0 &&
			message.GetAcceptedTeardownMode() == pipeline.StreamTeardownMode_FinishAck
	case <-finishCtx.Done():
		return false
	case <-senderDone:
		return false
	}
}

func generateStopSendingMessage(streamID uint64) *pipeline.Message {
	message := cnclient.AcquireMessage()
	message.SetMessageType(pipeline.Method_StopSending)
	message.SetID(streamID)
	message.NeedNotReply = false
	return message
}

func (sender *messageSenderOnClient) dealRemoteAnalysis(p models.PhyPlan) {
	if sender.anal == nil {
		return
	}
	sender.anal.AppendRemotePhyPlan(p)
}

func (sender *messageSenderOnClient) receiveTerminal(m *pipeline.Message, allowPublishInsertID bool) error {
	remoteErr, _ := m.TryToGetMoErr()
	var analysisErr error
	if data := m.GetAnalyse(); len(data) != 0 {
		publishInsertID := allowPublishInsertID && m.IsEndMessage() && len(m.GetErr()) == 0
		analysisErr = sender.dealRemoteTerminal(data, publishInsertID)
	} else if sender.warningBatch != nil {
		analysisErr = moerr.NewInvalidStateNoCtx("remote terminal lacks warning diagnostics")
	}
	sender.markTerminal(m, remoteErr == nil && analysisErr == nil && m.IsEndMessage())
	if remoteErr != nil {
		// The previous worker implementation sent a terminal 1260. Defer
		// that promotion too, so a destination error still wins. Unknown
		// terminal formats cannot establish successful completion.
		if sender.groupConcat != nil && moerr.IsMoErrCode(remoteErr, moerr.ErrGroupConcatCut) {
			var row uint64
			if _, err := fmt.Sscanf(remoteErr.Error(), "Row %d was cut by GROUP_CONCAT()", &row); err == nil && row > 0 {
				sender.groupConcat.Report(row, true)
				return nil
			}
		}
		return remoteErr
	}
	return analysisErr
}

func (sender *messageSenderOnClient) dealRemoteTerminal(data []byte, publishInsertID bool) error {
	sender.terminalMu.Lock()
	defer sender.terminalMu.Unlock()
	if sender.terminalSeen {
		return nil
	}
	var envelope remoteTerminalEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		return err
	}
	if envelope.WarningConstraintCount > envelope.WarningTotal || envelope.WarningConstraintCutoff != nil && envelope.WarningConstraintCount == 0 || envelope.WarningConversionCutoff != 0 && envelope.WarningTotal == 0 || uint64(len(envelope.WarningRecords)) > envelope.WarningTotal || len(envelope.WarningRecords) > int(^uint16(0)) {
		return moerr.NewInvalidInputNoCtx("invalid remote warning count")
	}
	for _, record := range envelope.WarningRecords {
		if record.Level != "Warning" || len(record.Message) > process.WarningDiagnosticMaxMessageBytes {
			return moerr.NewInvalidInputNoCtx("invalid remote warning record")
		}
	}
	if envelope.WarningTotal != 0 || len(envelope.WarningExpressions) != 0 {
		if sender.warningBatch == nil {
			return moerr.NewInvalidStateNoCtx("unexpected remote warnings")
		}
		cutoff := envelope.WarningConstraintCutoff
		if envelope.WarningConversionCutoff != 0 {
			if cutoff == nil {
				cutoff = &process.WarningDiagnostic{}
			}
			cutoff.ConversionCutoff = envelope.WarningConversionCutoff
		}
		if !sender.warningBatch.AppendRemoteWarnings(envelope.WarningTotal, envelope.WarningRecords, envelope.WarningExpressions, envelope.WarningGroupConcatCuts, process.WarningConstraintSummary{Count: envelope.WarningConstraintCount, Cutoff: cutoff}) {
			return moerr.NewInvalidInputNoCtx("invalid remote expression warnings")
		}
	}
	if len(envelope.LocalScope) > 0 {
		sender.dealRemoteAnalysis(envelope.PhyPlan)
	}
	if sender.anal != nil && envelope.TerminalResourceVersion > 0 {
		sender.anal.appendRemoteResource(
			envelope.Delta,
			envelope.Memory,
			envelope.Allocation,
			envelope.MissingFragmentCount,
			envelope.MissingMemoryDomainCount,
			envelope.PendingAllocationGroups,
			envelope.CompletedAllocationGroups,
		)
	}
	if sender.groupConcat != nil {
		sender.groupConcat.Report(envelope.GroupConcatCut, envelope.GroupConcatComplete)
	}
	if publishInsertID && sender.statementProc != nil && envelope.WrittenInsertIDs != nil {
		sender.statementProc.PublishWrittenInsertIDs(*envelope.WrittenInsertIDs)
	}
	if publishInsertID && sender.statementProc != nil && envelope.FirstGeneratedInsertID != 0 {
		sender.statementProc.PublishStatementGeneratedIDs(incrservice.GeneratedIDs{First: envelope.FirstGeneratedInsertID})
	}
	sender.terminalSeen = true
	return nil
}

func (sender *messageSenderOnClient) close() {
	sender.closeOnce.Do(func() {
		// Ensure Gauge is decremented exactly once when this sender is torn down.
		defer sender.gaugeDecOnce.Do(func() { v2.PipelineMessageSenderGauge.Dec() })

		sender.waitingTheStopResponse()
		if sender.groupConcat != nil {
			sender.terminalMu.Lock()
			seen := sender.terminalSeen
			sender.terminalMu.Unlock()
			if !seen {
				sender.groupConcat.Report(0, false)
			}
		}
		sender.stateMu.Lock()
		receiveClosed, reuseEligible := sender.receiveClosed, sender.reuseEligible
		sender.stateMu.Unlock()
		if !receiveClosed && reuseEligible && sender.finishStreamForReuse() {
			v2.PipelineStreamTeardownCounter.WithLabelValues("client_reuse").Inc()
			if sender.ctxCancel != nil {
				sender.ctxCancel()
			}
			if err := sender.streamSender.Close(false); err != nil {
				_ = sender.streamSender.Close(true)
			}
			return
		}
		if reuseEligible {
			v2.PipelineStreamTeardownCounter.WithLabelValues("client_fin_failed_close").Inc()
		} else {
			v2.PipelineStreamTeardownCounter.WithLabelValues("client_legacy_or_poisoned_close").Inc()
		}
		if sender.ctxCancel != nil {
			sender.ctxCancel()
		}
		_ = sender.streamSender.Close(true)
	})
}
