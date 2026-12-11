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

package colexec

import (
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

func (srv *Server) RecordDispatchPipeline(
	session morpc.ClientSession, streamID uint64, dispatchReceiver *process.WrapCs) {

	key := generateRecordKey(session, streamID)

	logutil.Debug("RecordDispatchPipeline called",
		zap.Uint64("streamID", streamID),
		zap.String("receiverUid", dispatchReceiver.Uid.String()))

	srv.receivedRunningPipeline.Lock()
	defer srv.receivedRunningPipeline.Unlock()

	// A stream ID is unique within its session. A stop received before this
	// registration therefore belongs to this receiver, not a previous stream.
	if v, ok := srv.receivedRunningPipeline.fromRpcClientToRelatedPipeline[key]; ok && v.alreadyDone {
		dispatchReceiver.ReceiverStopped.Store(true)
	}

	value := runningPipelineInfo{
		alreadyDone:    false,
		isDispatch:     true,
		pipelineCancel: nil,
		receiver:       dispatchReceiver,
	}

	srv.receivedRunningPipeline.fromRpcClientToRelatedPipeline[key] = value
	srv.ensureSessionCleanupLocked(session)
	logutil.Debug("RecordDispatchPipeline registered successfully",
		zap.Uint64("streamID", streamID),
		zap.String("receiverUid", dispatchReceiver.Uid.String()))
}

func (srv *Server) RecordBuiltPipeline(
	session morpc.ClientSession, streamID uint64, proc *process.Process) {

	key := generateRecordKey(session, streamID)

	// The compile process context is the parent of every scope in this remote
	// pipeline tree. Cancel that tree on StopSending without canceling the query
	// context, whose lifetime is owned by the query/client cancellation path.
	pipelineCancel := proc.Cancel

	srv.receivedRunningPipeline.Lock()
	defer srv.receivedRunningPipeline.Unlock()

	// check if sender has sent a stop running message.
	if v, ok := srv.receivedRunningPipeline.fromRpcClientToRelatedPipeline[key]; ok && v.alreadyDone {
		if pipelineCancel != nil {
			pipelineCancel(nil)
		}
		return
	}

	value := runningPipelineInfo{
		alreadyDone:    false,
		isDispatch:     false,
		pipelineCancel: pipelineCancel,
		receiver:       nil,
	}
	srv.receivedRunningPipeline.fromRpcClientToRelatedPipeline[key] = value
	srv.ensureSessionCleanupLocked(session)
}

func (srv *Server) CancelPipelineSending(
	session morpc.ClientSession, streamID uint64) {

	key := generateRecordKey(session, streamID)

	logutil.Debug("CancelPipelineSending called",
		zap.Uint64("streamID", streamID))

	srv.receivedRunningPipeline.Lock()
	defer srv.receivedRunningPipeline.Unlock()

	if v, ok := srv.receivedRunningPipeline.fromRpcClientToRelatedPipeline[key]; ok {
		logutil.Debug("CancelPipelineSending found existing record",
			zap.Uint64("streamID", streamID),
			zap.Bool("alreadyDone", v.alreadyDone),
			zap.Bool("hasReceiver", v.receiver != nil),
			zap.Bool("isDispatch", v.isDispatch))

		if v.isDispatch {
			v.receiver.ReceiverStopped.Store(true)
		} else {
			// Only cancel non-dispatch pipelines (query execution pipelines)
			logutil.Debug("CancelPipelineSending canceling non-dispatch pipeline",
				zap.Uint64("streamID", streamID))
			v.cancelPipeline()
		}
		return
	}

	srv.receivedRunningPipeline.fromRpcClientToRelatedPipeline[key] = runningPipelineInfo{
		alreadyDone: true,
	}
	srv.ensureSessionCleanupLocked(session)
}

// HasPendingPipelineCancellation reports whether StopSending arrived before
// the pipeline record was published. The tombstone remains owned by the
// colexec registry so RecordBuiltPipeline and RecordDispatchPipeline preserve
// their existing, distinct cancellation semantics.
func (srv *Server) HasPendingPipelineCancellation(
	session morpc.ClientSession, streamID uint64,
) bool {
	key := generateRecordKey(session, streamID)
	srv.receivedRunningPipeline.Lock()
	defer srv.receivedRunningPipeline.Unlock()
	info, ok := srv.receivedRunningPipeline.fromRpcClientToRelatedPipeline[key]
	return ok && info.alreadyDone && info.receiver == nil && info.pipelineCancel == nil
}

func (srv *Server) RemoveRelatedPipeline(session morpc.ClientSession, streamID uint64) {
	key := generateRecordKey(session, streamID)
	srv.receivedRunningPipeline.Lock()
	defer srv.receivedRunningPipeline.Unlock()
	delete(srv.receivedRunningPipeline.fromRpcClientToRelatedPipeline, key)
}

func generateRecordKey(session morpc.ClientSession, streamID uint64) rpcClientItem {
	return rpcClientItem{tcp: session, id: streamID}
}

func (srv *Server) ensureSessionCleanupLocked(session morpc.ClientSession) {
	if session == nil || session.SessionCtx() == nil || session.SessionCtx().Done() == nil {
		return
	}
	if _, ok := srv.receivedRunningPipeline.sessionCleanupWaiters[session]; ok {
		return
	}
	srv.receivedRunningPipeline.sessionCleanupWaiters[session] = struct{}{}

	done := session.SessionCtx().Done()
	go func() {
		<-done
		srv.cleanupPipelinesForSession(session)
	}()
}

func (srv *Server) cleanupPipelinesForSession(session morpc.ClientSession) {
	srv.receivedRunningPipeline.Lock()
	var infos []runningPipelineInfo
	delete(srv.receivedRunningPipeline.sessionCleanupWaiters, session)
	for key := range srv.receivedRunningPipeline.fromRpcClientToRelatedPipeline {
		if key.tcp == session {
			infos = append(infos, srv.receivedRunningPipeline.fromRpcClientToRelatedPipeline[key])
			delete(srv.receivedRunningPipeline.fromRpcClientToRelatedPipeline, key)
		}
	}
	srv.receivedRunningPipeline.Unlock()

	for i := range infos {
		infos[i].cancelPipeline()
	}
}
