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

package dispatch

import (
	"bytes"
	"context"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/pSpool"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "dispatch"

func (dispatch *Dispatch) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": dispatch")
}

func (dispatch *Dispatch) Prepare(proc *process.Process) error {
	if dispatch.OpAnalyzer == nil {
		dispatch.OpAnalyzer = process.NewAnalyzer(dispatch.GetIdx(), dispatch.IsFirst, dispatch.IsLast, "dispatch")
	} else {
		dispatch.OpAnalyzer.Reset()
	}

	ctr := dispatch.ctr
	if ctr == nil {
		ctr = new(container)
	}
	dispatch.ctr = ctr
	ctr.localRegsCnt = len(dispatch.LocalRegs)
	ctr.remoteRegsCnt = len(dispatch.RemoteRegs)
	ctr.aliveRegCnt = ctr.localRegsCnt + ctr.remoteRegsCnt
	if dispatch.MaterializedSource != nil {
		if dispatch.FuncId != SendToAllLocalFunc || ctr.remoteRegsCnt != 0 {
			return moerr.NewInternalError(proc.Ctx, "materialized dispatch must be local send-to-all")
		}
		return nil
	}
	ctr.sp = pSpool.InitMyPipelineSpool(proc.Mp(), uint32(len(dispatch.LocalRegs)))
	if memory := proc.Base.ImportMemory; memory != nil {
		ctr.sp.SetCacheMemoryLimit(memory.UnitBytes)
	}
	proc.RegisterPipelineSpool(ctr.sp, dispatch.LocalRegs...)

	switch dispatch.FuncId {
	case SendToAllFunc:
		if ctr.remoteRegsCnt == 0 {
			return moerr.NewInternalError(proc.Ctx, "SendToAllFunc should include RemoteRegs")
		}
		if len(dispatch.LocalRegs) == 0 {
			ctr.sendFunc = sendToAllRemoteFunc
		} else {
			ctr.sendFunc = sendToAllFunc
		}
		return dispatch.prepareRemote(proc)

	case ShuffleToAllFunc:
		dispatch.ctr.sendFunc = shuffleToAllFunc
		if dispatch.ctr.remoteRegsCnt > 0 {
			if err := dispatch.prepareRemote(proc); err != nil {
				return err
			}
		} else {
			dispatch.prepareLocal()
		}
		dispatch.ctr.batchCnt = make([]int, ctr.aliveRegCnt)
		dispatch.ctr.rowCnt = make([]int, ctr.aliveRegCnt)

	case SendToAnyFunc:
		if ctr.remoteRegsCnt == 0 {
			return moerr.NewInternalError(proc.Ctx, "SendToAnyFunc should include RemoteRegs")
		}
		if len(dispatch.LocalRegs) == 0 {
			ctr.sendFunc = sendToAnyRemoteFunc
		} else {
			ctr.sendFunc = sendToAnyFunc
		}
		return dispatch.prepareRemote(proc)

	case SendToAllLocalFunc:
		if ctr.remoteRegsCnt != 0 {
			return moerr.NewInternalError(proc.Ctx, "SendToAllLocalFunc should not send to remote")
		}
		ctr.sendFunc = sendToAllLocalFunc
		dispatch.prepareLocal()

	case SendToAnyLocalFunc:
		if ctr.remoteRegsCnt != 0 {
			return moerr.NewInternalError(proc.Ctx, "SendToAnyLocalFunc should not send to remote")
		}
		dispatch.ctr.sendFunc = sendToAnyLocalFunc
		dispatch.prepareLocal()

	default:
		return moerr.NewInternalError(proc.Ctx, "wrong sendFunc id for dispatch")
	}

	return nil
}

func printShuffleResult(dispatch *Dispatch) {
	if dispatch.ctr.batchCnt != nil && dispatch.ctr.rowCnt != nil {
		maxNum := 0
		minNum := 100000000
		for i := range dispatch.ctr.batchCnt {
			if dispatch.ctr.batchCnt[i] > maxNum {
				maxNum = dispatch.ctr.batchCnt[i]
			}
			if dispatch.ctr.batchCnt[i] < minNum {
				minNum = dispatch.ctr.batchCnt[i]
			}
		}
		if maxNum > minNum*10 {
			logutil.Warnf("shuffle imbalance!  type %v,  dispatch result: batchcnt %v, rowcnt %v", dispatch.ShuffleType, dispatch.ctr.batchCnt, dispatch.ctr.rowCnt)
		}
	}
}

func (dispatch *Dispatch) Call(proc *process.Process) (vm.CallResult, error) {
	analyzer := dispatch.OpAnalyzer
	if colexec.WorkspaceHandoffEnabled(proc) && dispatch.ctr.isRemote {
		if err := dispatch.requireWorkspaceHandoffReceivers(proc); err != nil {
			return vm.CancelResult, err
		}
	}

	result, err := vm.ChildrenCall(dispatch.GetChildren(0), proc, analyzer)
	if err != nil {
		return result, err
	}

	whichToSend := result.Batch
	if whichToSend != nil && len(whichToSend.ExtraBuf) != 0 && dispatch.ctr.isRemote {
		_, present, parseErr := ioutil.ParseRemoteWorkspaceHandoffScope(whichToSend.ExtraBuf)
		if parseErr != nil {
			return vm.CancelResult, parseErr
		}
		if present {
			if err := dispatch.requireWorkspaceHandoffReceivers(proc); err != nil {
				return vm.CancelResult, err
			}
		}
	}
	if result.Batch == nil {
		// A remote dispatch must attach every receiver even when its child
		// produces no batches. Otherwise an early NotRegistered response can
		// outlive this pipeline: cleanup removes the registration before the
		// client's next retry, which then waits until query cancellation.
		if dispatch.ctr.isRemote && !dispatch.ctr.prepared {
			if _, err = dispatch.waitRemoteRegsReady(proc); err != nil {
				return result, err
			}
		}
		result.Status = vm.ExecStop
		printShuffleResult(dispatch)
		return result, nil
	}

	if whichToSend.Recursive == 1 {
		if !dispatch.ctr.hasData {
			result.Status = vm.ExecStop
			whichToSend.SetEnd()
		} else {
			dispatch.ctr.hasData = false
		}
	} else if whichToSend.IsEmpty() {
		return result, nil
	} else {
		dispatch.ctr.hasData = true
	}

	if dispatch.MaterializedSource != nil {
		err = dispatch.MaterializedSource.Append(proc.Ctx, whichToSend)
		analyzer.SetMemUsed(dispatch.MaterializedSource.CurrentBytes())
		return result, err
	}

	// sending.
	ok, err := dispatch.ctr.sendFunc(whichToSend, dispatch, proc)
	if ok {
		result.Status = vm.ExecStop
	}
	return result, err
}

func (dispatch *Dispatch) requireWorkspaceHandoffReceivers(proc *process.Process) error {
	if !dispatch.ctr.prepared {
		if _, err := dispatch.waitRemoteRegsReady(proc); err != nil {
			return err
		}
	}
	for _, receiver := range dispatch.ctr.remoteReceivers {
		if receiver.WorkspaceHandoffVersion != ioutil.RemoteWorkspaceHandoffVersion1 {
			return moerr.NewRetryForCNRollingRestart()
		}
	}
	return nil
}

func (dispatch *Dispatch) waitRemoteRegsReady(proc *process.Process) (bool, error) {
	cnt := len(dispatch.RemoteRegs)

	for cnt > 0 {
		select {
		case <-proc.Ctx.Done():
			dispatch.ctr.prepared = true
			return false, remoteRegistrationCancelCause(proc.Ctx)

		case csinfo, ok := <-dispatch.ctr.remoteInfo:
			if !ok || csinfo == nil {
				return false, moerr.NewInternalError(
					proc.Ctx,
					"remote receiver registration channel closed before all receivers attached",
				)
			}
			dispatch.ctr.remoteReceivers = append(dispatch.ctr.remoteReceivers, csinfo)
			cnt--
		}
	}
	dispatch.ctr.prepared = true
	return false, nil
}

func remoteRegistrationCancelCause(ctx context.Context) error {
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

// RemoteReceiverRegistration owns one early-published set of receiver UUIDs.
type RemoteReceiverRegistration struct {
	dispatch *Dispatch
	ctr      *container
	proc     *process.Process
	ch       process.RemotePipelineInformationChannel
	uuids    []uuid.UUID
	server   *colexec.Server
}

// Cancel stops the process that owns this registration.
func (r *RemoteReceiverRegistration) Cancel(err error) {
	if r != nil && r.proc != nil && r.proc.Cancel != nil {
		r.proc.Cancel(err)
	}
}

// Cleanup removes only the exact registration represented by this handle.
// It is safe after Dispatch.Reset because the handle retains the owner tuple.
func (r *RemoteReceiverRegistration) Cleanup() {
	if r == nil {
		return
	}
	r.server.RemoveUuidsOwned(r.uuids, r.ch)
	if r.dispatch.ctr == r.ctr && r.ctr.remoteProc == r.proc && r.ctr.remoteInfo == r.ch {
		r.ctr.remoteInfo = nil
		r.ctr.remoteProc = nil
		r.ctr.remoteReceivers = nil
		r.ctr.prepared = false
	}
}

// RegisterRemoteReceivers publishes remote receiver UUIDs before the dispatch
// operator reaches Prepare, so remote notify streams can attach early.
func (dispatch *Dispatch) RegisterRemoteReceivers(proc *process.Process) error {
	_, err := dispatch.RegisterRemoteReceiversWithHandle(proc)
	return err
}

// RegisterRemoteReceiversWithHandle publishes the receivers and returns their
// cleanup handle. A nil handle means an earlier traversal already registered
// this dispatch.
func (dispatch *Dispatch) RegisterRemoteReceiversWithHandle(proc *process.Process) (*RemoteReceiverRegistration, error) {
	if len(dispatch.RemoteRegs) == 0 {
		return nil, nil
	}
	if dispatch.ctr == nil {
		dispatch.ctr = new(container)
	}
	alreadyRegistered := dispatch.ctr.remoteInfo != nil
	if err := dispatch.prepareRemote(proc); err != nil {
		return nil, err
	}
	if alreadyRegistered {
		return nil, nil
	}
	uuids := make([]uuid.UUID, 0, len(dispatch.RemoteRegs))
	for i := range dispatch.RemoteRegs {
		uuids = append(uuids, dispatch.RemoteRegs[i].Uuid)
	}
	return &RemoteReceiverRegistration{
		dispatch: dispatch,
		ctr:      dispatch.ctr,
		proc:     proc,
		ch:       dispatch.ctr.remoteInfo,
		uuids:    uuids,
		server:   dispatch.ctr.server,
	}, nil
}

func (dispatch *Dispatch) prepareRemote(proc *process.Process) error {
	server := colexec.GetServer(proc.GetService())
	if server == nil {
		return moerr.NewInternalErrorf(proc.Ctx, "colexec server is not initialized for CN %s", proc.GetService())
	}
	dispatch.ctr.server = server
	if dispatch.ctr.remoteInfo != nil && dispatch.ctr.remoteProc != nil && dispatch.ctr.remoteProc != proc {
		return moerr.NewInternalErrorNoCtx("remote receiver registered with a different process")
	}
	dispatch.ctr.prepared = false
	dispatch.ctr.isRemote = true
	dispatch.ctr.remoteRegsCnt = len(dispatch.RemoteRegs)
	dispatch.ctr.remoteReceivers = make([]*process.WrapCs, 0, dispatch.ctr.remoteRegsCnt)
	dispatch.ctr.remoteToIdx = make(map[uuid.UUID]int)
	needRegister := dispatch.ctr.remoteInfo == nil
	if needRegister {
		dispatch.ctr.remoteInfo = make(chan *process.WrapCs)
		dispatch.ctr.remoteProc = proc
	}
	registered := make([]uuid.UUID, 0, len(dispatch.RemoteRegs))
	for i, rr := range dispatch.RemoteRegs {
		if dispatch.FuncId == ShuffleToAllFunc {
			dispatch.ctr.remoteToIdx[rr.Uuid] = dispatch.ShuffleRegIdxRemote[i]
		}
		if needRegister {
			if err := server.PutProcIntoUuidMap(rr.Uuid, proc, dispatch.ctr.remoteInfo); err != nil {
				if proc != nil && proc.Cancel != nil {
					proc.Cancel(err)
				}
				rollbackRemoteReceiverRegistrations(server, registered, dispatch.ctr.remoteInfo)
				dispatch.ctr.remoteInfo = nil
				dispatch.ctr.remoteProc = nil
				return err
			}
			registered = append(registered, rr.Uuid)
		}
	}
	return nil
}

func rollbackRemoteReceiverRegistrations(
	server *colexec.Server,
	registered []uuid.UUID,
	ch process.RemotePipelineInformationChannel,
) {
	server.RemoveUuidsOwned(registered, ch)
}

func (dispatch *Dispatch) prepareLocal() {
	dispatch.ctr.prepared = true
	dispatch.ctr.isRemote = false
	dispatch.ctr.remoteReceivers = nil
}
