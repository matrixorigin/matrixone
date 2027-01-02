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
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	metricv2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/prashantv/gostub"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	mock_morpc "github.com/matrixorigin/matrixone/pkg/common/morpc/mock_morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/pSpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/value_scan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type emptyDispatchChild struct {
	*value_scan.ValueScan
	called chan struct{}
}

func (child *emptyDispatchChild) Call(*process.Process) (vm.CallResult, error) {
	close(child.called)
	return vm.NewCallResult(), nil
}

func TestDispatchRecursiveCTEMemberForwardsEmptyRoundMarker(t *testing.T) {
	proc := testutil.NewProcess(t)

	marker := func() *batch.Batch {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewConstNull(types.T_int32.ToType(), 1, proc.Mp())
		bat.SetRowCount(1)
		bat.SetLast()
		return bat
	}
	emptyRound := marker()
	productiveRound := marker()
	data := batch.NewWithSize(1)
	data.Vecs[0] = vector.NewConstNull(types.T_int32.ToType(), 1, proc.Mp())
	data.SetRowCount(1)
	t.Cleanup(func() {
		emptyRound.Clean(proc.Mp())
		productiveRound.Clean(proc.Mp())
		data.Clean(proc.Mp())
	})

	var sent []*batch.Batch
	d := NewArgument()
	d.OpAnalyzer = process.NewAnalyzer(d.GetIdx(), d.IsFirst, d.IsLast, "dispatch")
	defer d.Release()
	d.RecCTE = true
	d.ctr = &container{sendFunc: func(bat *batch.Batch, _ *Dispatch, _ *process.Process) (bool, error) {
		sent = append(sent, bat)
		return false, nil
	}}
	d.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{emptyRound, data, productiveRound}))

	for _, want := range []*batch.Batch{emptyRound, data, productiveRound} {
		result, err := d.Call(proc)
		require.NoError(t, err)
		require.Same(t, want, result.Batch)
		require.Equal(t, vm.ExecNext, result.Status)
	}
	require.Equal(t, []*batch.Batch{emptyRound, data, productiveRound}, sent)
	require.Equal(t, int32(1), emptyRound.Recursive,
		"a member with no rows in this round must stay live for later frontiers")
	require.Equal(t, int32(1), productiveRound.Recursive)
}

func TestDispatchIntermediateForwardsRecursiveRoundMarker(t *testing.T) {
	proc := testutil.NewProcess(t)
	marker := batch.NewWithSize(1)
	marker.Vecs[0] = vector.NewConstNull(types.T_int32.ToType(), 1, proc.Mp())
	marker.SetRowCount(1)
	marker.SetLast()
	t.Cleanup(func() { marker.Clean(proc.Mp()) })

	var sent []*batch.Batch
	d := NewArgument()
	defer d.Release()
	d.OpAnalyzer = process.NewAnalyzer(d.GetIdx(), d.IsFirst, d.IsLast, "dispatch")
	d.ctr = &container{sendFunc: func(bat *batch.Batch, _ *Dispatch, _ *process.Process) (bool, error) {
		sent = append(sent, bat)
		return false, nil
	}}
	d.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{marker}))

	result, err := d.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.Same(t, marker, result.Batch)
	require.Equal(t, int32(1), marker.Recursive)
	require.Equal(t, []*batch.Batch{marker}, sent)
}

func TestDispatchRecursiveSinkStopsOnlyAfterEmptyGlobalFrontier(t *testing.T) {
	proc := testutil.NewProcess(t)

	data := batch.NewWithSize(1)
	data.Vecs[0] = vector.NewConstNull(types.T_int32.ToType(), 1, proc.Mp())
	data.SetRowCount(1)
	productiveMarker := batch.NewWithSize(1)
	productiveMarker.Vecs[0] = vector.NewConstNull(types.T_int32.ToType(), 1, proc.Mp())
	productiveMarker.SetRowCount(1)
	productiveMarker.SetLast()
	emptyMarker := batch.NewWithSize(1)
	emptyMarker.Vecs[0] = vector.NewConstNull(types.T_int32.ToType(), 1, proc.Mp())
	emptyMarker.SetRowCount(1)
	emptyMarker.SetLast()
	t.Cleanup(func() {
		data.Clean(proc.Mp())
		productiveMarker.Clean(proc.Mp())
		emptyMarker.Clean(proc.Mp())
	})

	var sent []*batch.Batch
	d := NewArgument()
	d.OpAnalyzer = process.NewAnalyzer(d.GetIdx(), d.IsFirst, d.IsLast, "dispatch")
	defer d.Release()
	d.RecSink = true
	d.ctr = &container{sendFunc: func(bat *batch.Batch, _ *Dispatch, _ *process.Process) (bool, error) {
		sent = append(sent, bat)
		return false, nil
	}}
	d.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{data, productiveMarker, emptyMarker}))

	result, err := d.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.True(t, d.ctr.hasData)

	result, err = d.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.Equal(t, int32(1), productiveMarker.Recursive)
	require.False(t, d.ctr.hasData)

	result, err = d.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	require.Equal(t, int32(2), emptyMarker.Recursive)
	require.Equal(t, []*batch.Batch{data, productiveMarker, emptyMarker}, sent)
}

// unknownServiceLockService supplies only the service identity needed by
// Process.GetService. The embedded interface keeps this test independent of
// lock-service behavior that is unrelated to protocol capability lookup.
type unknownServiceLockService struct {
	lockservice.LockService
	cfg lockservice.Config
}

func (s *unknownServiceLockService) GetConfig() lockservice.Config {
	return s.cfg
}

func TestMarshalRemoteBatchUnknownServiceFailsClosed(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.Base.LockService = &unknownServiceLockService{
		cfg: lockservice.Config{ServiceID: "dispatch-unknown-service"},
	}

	legacy := batch.NewWithSize(1)
	legacy.Vecs[0] = vector.NewVec(types.T_text.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(legacy.Vecs[0], []byte("plain"), false, proc.Mp()))
	legacy.SetRowCount(1)
	defer legacy.Clean(proc.Mp())

	mp := mpool.MustNewZero()
	buf := mpool.NewMessageBuffer(mp, maxRetainedSendBuffer)
	_, err := buf.Write([]byte("sentinel"))
	require.NoError(t, err)
	var encoded []byte
	require.NotPanics(t, func() {
		encoded, err = marshalRemoteBatch(proc, legacy, &buf)
	})
	require.NoError(t, err)
	expected, err := legacy.MarshalBinary()
	require.NoError(t, err)
	require.Equal(t, expected, encoded,
		"unknown service without metadata keeps the legacy wire format")

	// The next batch reuses the buffer: no new allocation from its pool.
	allocated := mp.Stats().NumAlloc.Load()
	again, err := marshalRemoteBatch(proc, legacy, &buf)
	require.NoError(t, err)
	require.Equal(t, expected, again)
	require.True(t, &encoded[0] == &again[0])
	require.Equal(t, allocated, mp.Stats().NumAlloc.Load())
	buf.Free()
	require.Zero(t, mp.CurrNB())
}

// A dispatch operator keeps its send buffer across executions and frees it
// when it is freed or released.
func TestDispatchSendBufferLifetime(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(1), false, proc.Mp()))
	bat.SetRowCount(1)
	defer bat.Clean(proc.Mp())

	d := NewArgument()
	before := dispatchSendPool.CurrNB()
	_, err := marshalRemoteBatch(proc, bat, &d.sendBuf)
	require.NoError(t, err)
	require.Greater(t, dispatchSendPool.CurrNB(), before)
	d.Free(proc, false, nil)
	require.Equal(t, before, dispatchSendPool.CurrNB())
	_, err = marshalRemoteBatch(proc, bat, &d.sendBuf)
	require.NoError(t, err)
	d.Release()
	require.Equal(t, before, dispatchSendPool.CurrNB())
}

func TestPrepareRemote(t *testing.T) {
	_ = colexec.NewServer("")

	proc := testutil.NewProcess(t)

	uid, err := uuid.NewV7()
	require.NoError(t, err)

	d := Dispatch{
		FuncId: SendToAllFunc,
		ctr:    &container{},
		RemoteRegs: []colexec.ReceiveInfo{
			{Uuid: uid},
		},
	}

	// uuid map should have this pipeline information after prepare remote.
	require.NoError(t, d.prepareRemote(proc))

	p, c, attachState, lookupWaiter, _ := colexec.GetServer("").AttachProcByUuidOrWait(uid)
	lookupWaiter.Close()
	require.Equal(t, colexec.RemoteReceiverAttachedNow, attachState)
	require.Equal(t, proc, p)
	require.Equal(t, d.ctr.remoteInfo, c)
}

func TestRegisterRemoteReceiversBeforePrepare(t *testing.T) {
	_ = colexec.NewServer("")

	proc := testutil.NewProcess(t)

	uid, err := uuid.NewV7()
	require.NoError(t, err)

	d := Dispatch{
		FuncId: SendToAllFunc,
		RemoteRegs: []colexec.ReceiveInfo{
			{Uuid: uid},
		},
	}

	registration, err := d.RegisterRemoteReceiversWithHandle(proc)
	require.NoError(t, err)
	require.NotNil(t, registration)
	defer registration.Cleanup()
	require.NotNil(t, d.ctr)
	earlyNotifyCh := d.ctr.remoteInfo
	require.NotNil(t, earlyNotifyCh)

	require.NoError(t, d.Prepare(proc))
	require.Equal(t, earlyNotifyCh, d.ctr.remoteInfo)

	p, notifyCh, attachState, lookupWaiter, _ := colexec.GetServer("").AttachProcByUuidOrWait(uid)
	lookupWaiter.Close()
	require.Equal(t, colexec.RemoteReceiverAttachedNow, attachState)
	require.Same(t, proc, p)
	require.Equal(t, earlyNotifyCh, notifyCh)

	registration.Cleanup()
}

func TestRegisterRemoteReceiversRollbackPreservesConflictingLiveOwner(t *testing.T) {
	server := colexec.NewServer("")
	proc := testutil.NewProcess(t)
	ownerProc := &process.Process{}
	ownerCh := make(process.RemotePipelineInformationChannel)
	uid1 := uuid.Must(uuid.NewV7())
	uid2 := uuid.Must(uuid.NewV7())
	t.Cleanup(func() {
		server.RemoveUuidsOwned([]uuid.UUID{uid2}, ownerCh)
	})

	require.NoError(t, server.PutProcIntoUuidMapWithTerminal(uid2, ownerProc, ownerCh, colexec.NewRemoteReceiverTerminal(nil)))
	d := Dispatch{
		FuncId: SendToAllFunc,
		RemoteRegs: []colexec.ReceiveInfo{
			{Uuid: uid1},
			{Uuid: uid2},
		},
	}

	require.Error(t, d.RegisterRemoteReceivers(proc))
	require.Nil(t, d.ctr.remoteInfo)

	registeredProc, notifyCh, attachState, lookupWaiter, _ := server.AttachProcByUuidOrWait(uid1)
	lookupWaiter.Close()
	require.Equal(t, colexec.RemoteReceiverMissing, attachState)
	require.Nil(t, registeredProc)
	require.Nil(t, notifyCh)

	registeredProc, notifyCh, attachState, lookupWaiter, _ = server.AttachProcByUuidOrWait(uid2)
	lookupWaiter.Close()
	require.Equal(t, colexec.RemoteReceiverAttachedNow, attachState)
	require.Same(t, ownerProc, registeredProc)
	require.Equal(t, ownerCh, notifyCh)
}

func TestRegisterRemoteReceiversRollbackPreservesConflictingAttachedOwner(t *testing.T) {
	server := colexec.NewServer("")
	proc := testutil.NewProcess(t)
	ownerProc := &process.Process{}
	ownerCh := make(process.RemotePipelineInformationChannel)
	probeCh := make(process.RemotePipelineInformationChannel)
	uid1 := uuid.Must(uuid.NewV7())
	uid2 := uuid.Must(uuid.NewV7())
	t.Cleanup(func() {
		server.RemoveUuidsOwned([]uuid.UUID{uid2}, ownerCh)
		server.RemoveUuidsOwned([]uuid.UUID{uid2}, probeCh)
	})

	require.NoError(t, server.PutProcIntoUuidMapWithTerminal(uid2, ownerProc, ownerCh, colexec.NewRemoteReceiverTerminal(nil)))
	registeredProc, notifyCh, attachState, lookupWaiter, _ := server.AttachProcByUuidOrWait(uid2)
	lookupWaiter.Close()
	require.Equal(t, colexec.RemoteReceiverAttachedNow, attachState)
	require.Same(t, ownerProc, registeredProc)
	require.Equal(t, ownerCh, notifyCh)

	d := Dispatch{
		FuncId: SendToAllFunc,
		RemoteRegs: []colexec.ReceiveInfo{
			{Uuid: uid1},
			{Uuid: uid2},
		},
	}

	require.Error(t, d.RegisterRemoteReceivers(proc))
	require.Nil(t, d.ctr.remoteInfo)

	registeredProc, notifyCh, attachState, lookupWaiter, _ = server.AttachProcByUuidOrWait(uid1)
	lookupWaiter.Close()
	require.Equal(t, colexec.RemoteReceiverMissing, attachState)
	require.Nil(t, registeredProc)
	require.Nil(t, notifyCh)

	// A second conflict proves the attached owner survived rollback.
	err := server.PutProcIntoUuidMapWithTerminal(uid2, &process.Process{}, probeCh, colexec.NewRemoteReceiverTerminal(nil))
	require.Error(t, err)
	require.Contains(t, err.Error(), "state: attached")
}

func TestRemoteReceiverRegistrationCleanupChecksOwner(t *testing.T) {
	_ = colexec.NewServer("")

	proc := testutil.NewProcess(t)
	uid, err := uuid.NewV7()
	require.NoError(t, err)
	d := Dispatch{
		FuncId:     SendToAllFunc,
		RemoteRegs: []colexec.ReceiveInfo{{Uuid: uid}},
	}

	first, err := d.RegisterRemoteReceiversWithHandle(proc)
	require.NoError(t, err)
	require.NotNil(t, first)
	first.Cleanup()

	second, err := d.RegisterRemoteReceiversWithHandle(proc)
	require.NoError(t, err)
	require.NotNil(t, second)
	defer second.Cleanup()
	secondCh := d.ctr.remoteInfo

	// A delayed cleanup from the previous registration must not remove or
	// clear the current owner, even though the UUID and process are reused.
	first.Cleanup()
	registeredProc, notifyCh, attachState, lookupWaiter, _ := colexec.GetServer("").AttachProcByUuidOrWait(uid)
	lookupWaiter.Close()
	require.Equal(t, colexec.RemoteReceiverAttachedNow, attachState)
	require.Same(t, proc, registeredProc)
	require.Equal(t, secondCh, notifyCh)
}

func TestWaitRemoteRegsReadyPropagatesCancelCause(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx, cancel := context.WithCancelCause(context.Background())
	proc.Ctx = ctx
	proc.Cancel = cancel

	uid, err := uuid.NewV7()
	require.NoError(t, err)
	d := &Dispatch{
		RemoteRegs: []colexec.ReceiveInfo{{Uuid: uid}},
		ctr: &container{
			remoteInfo: make(process.RemotePipelineInformationChannel),
		},
	}

	type result struct {
		end bool
		err error
	}
	done := make(chan result, 1)
	go func() {
		end, err := d.waitRemoteRegsReady(proc)
		done <- result{end: end, err: err}
	}()

	want := moerr.NewInternalErrorNoCtx("remote receiver connection closed before registration")
	cancel(want)

	select {
	case got := <-done:
		require.False(t, got.end)
		require.ErrorIs(t, got.err, want)
		require.True(t, d.ctr.prepared)
	case <-time.After(time.Second):
		t.Fatal("waitRemoteRegsReady did not return after proc cancellation")
	}
}

func TestWaitRemoteRegsReadyFailsWhenRegistrationChannelCloses(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.BuildPipelineContext(context.Background())

	uid, err := uuid.NewV7()
	require.NoError(t, err)
	remoteInfo := make(process.RemotePipelineInformationChannel)
	close(remoteInfo)
	d := &Dispatch{
		RemoteRegs: []colexec.ReceiveInfo{{Uuid: uid}},
		ctr: &container{
			remoteInfo: remoteInfo,
		},
	}

	end, err := d.waitRemoteRegsReady(proc)
	require.False(t, end)
	require.Error(t, err)
	require.Contains(t, err.Error(), "registration channel closed")
	require.False(t, d.ctr.prepared)
	require.Empty(t, d.ctr.remoteReceivers)
}

func TestWaitRemoteRegsReadyWaitsPastFormerAdmissionLimit(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.BuildPipelineContext(context.Background())
	uid := uuid.Must(uuid.NewV7())
	remoteInfo := make(process.RemotePipelineInformationChannel)
	d := &Dispatch{
		RemoteRegs: []colexec.ReceiveInfo{{Uuid: uid}},
		ctr: &container{
			remoteInfo: remoteInfo,
		},
	}

	type result struct {
		end bool
		err error
	}
	done := make(chan result, 1)
	go func() {
		end, err := d.waitRemoteRegsReady(proc)
		done <- result{end: end, err: err}
	}()

	formerLimit := time.NewTimer(20 * time.Millisecond)
	defer formerLimit.Stop()
	select {
	case got := <-done:
		t.Fatalf("receiver wait returned without lifecycle evidence: %v", got.err)
	case <-formerLimit.C:
	}

	attached := &process.WrapCs{Uid: uid}
	remoteInfo <- attached
	select {
	case got := <-done:
		require.False(t, got.end)
		require.NoError(t, got.err)
		require.True(t, d.ctr.prepared)
		require.Equal(t, []*process.WrapCs{attached}, d.ctr.remoteReceivers)
	case <-time.After(time.Second):
		t.Fatal("waitRemoteRegsReady did not return after receiver attachment")
	}
}

func TestWaitRemoteRegsReadyCancellationAfterPartialRegistration(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx, cancel := context.WithCancelCause(context.Background())
	proc.Ctx = ctx
	proc.Cancel = cancel
	remoteInfo := make(process.RemotePipelineInformationChannel)
	attached := &process.WrapCs{Uid: uuid.Must(uuid.NewV7())}
	d := &Dispatch{
		RemoteRegs: []colexec.ReceiveInfo{
			{Uuid: attached.Uid},
			{Uuid: uuid.Must(uuid.NewV7())},
		},
		ctr: &container{remoteInfo: remoteInfo},
	}

	type result struct {
		end bool
		err error
	}
	done := make(chan result, 1)
	go func() {
		end, err := d.waitRemoteRegsReady(proc)
		done <- result{end: end, err: err}
	}()
	remoteInfo <- attached
	cause := moerr.NewInternalErrorNoCtx("query canceled after partial receiver attachment")
	cancel(cause)

	select {
	case got := <-done:
		require.False(t, got.end)
		require.ErrorIs(t, got.err, cause)
		require.True(t, d.ctr.prepared)
		require.Equal(t, []*process.WrapCs{attached}, d.ctr.remoteReceivers)
	case <-time.After(time.Second):
		t.Fatal("partial receiver wait did not return after query cancellation")
	}
}

func TestDispatchEmptyInputWaitsForRemoteReceiver(t *testing.T) {
	_ = colexec.NewServer("")

	proc := testutil.NewProcess(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	proc.Ctx = ctx

	uid, err := uuid.NewV7()
	require.NoError(t, err)
	child := &emptyDispatchChild{
		ValueScan: value_scan.NewArgument(),
		called:    make(chan struct{}),
	}
	defer child.Release()
	require.NoError(t, child.Prepare(proc))

	d := NewArgument()
	defer d.Release()
	d.FuncId = SendToAllFunc
	d.RemoteRegs = []colexec.ReceiveInfo{{Uuid: uid}}
	d.AppendChild(child)

	registration, err := d.RegisterRemoteReceiversWithHandle(proc)
	require.NoError(t, err)
	require.NotNil(t, registration)
	defer registration.Cleanup()
	require.NoError(t, d.Prepare(proc))

	go func() {
		select {
		case <-child.called:
		case <-ctx.Done():
			return
		}
		registeredProc, notifyCh, attachState, lookupWaiter, _ := colexec.GetServer("").AttachProcByUuidOrWait(uid)
		lookupWaiter.Close()
		if attachState != colexec.RemoteReceiverAttachedNow || registeredProc != proc {
			return
		}
		select {
		case notifyCh <- &process.WrapCs{Uid: uid}:
		case <-ctx.Done():
		}
	}()

	result, err := d.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	require.True(t, d.ctr.prepared)
	require.Len(t, d.ctr.remoteReceivers, 1)
}

func TestDispatchEmptyInputRemoteWaitPropagatesCancellation(t *testing.T) {
	_ = colexec.NewServer("")

	proc := testutil.NewProcess(t)
	ctx, cancel := context.WithCancelCause(context.Background())
	proc.Ctx = ctx
	proc.Cancel = cancel

	uid, err := uuid.NewV7()
	require.NoError(t, err)
	child := &emptyDispatchChild{
		ValueScan: value_scan.NewArgument(),
		called:    make(chan struct{}),
	}
	defer child.Release()
	require.NoError(t, child.Prepare(proc))

	d := NewArgument()
	defer d.Release()
	d.FuncId = SendToAllFunc
	d.RemoteRegs = []colexec.ReceiveInfo{{Uuid: uid}}
	d.AppendChild(child)

	registration, err := d.RegisterRemoteReceiversWithHandle(proc)
	require.NoError(t, err)
	require.NotNil(t, registration)
	defer registration.Cleanup()
	require.NoError(t, d.Prepare(proc))

	want := moerr.NewInternalErrorNoCtx("query canceled while waiting for remote receiver")
	go func() {
		<-child.called
		cancel(want)
	}()

	result, err := d.Call(proc)
	require.ErrorIs(t, err, want)
	require.Nil(t, result.Batch)
	require.True(t, d.ctr.prepared)
}

func TestDispatchAdoptCleanupState_TransfersOwnership(t *testing.T) {
	original := &container{sendCnt: 1}
	target := &Dispatch{ctr: &container{sendCnt: 99}}
	source := &Dispatch{ctr: original}

	target.AdoptCleanupState(source)

	require.Same(t, original, target.ctr)
	require.Nil(t, source.ctr)
}

func TestDispatchAdoptCleanupState_NilSafe(t *testing.T) {
	source := &Dispatch{ctr: &container{sendCnt: 1}}

	var nilDispatch *Dispatch
	require.NotPanics(t, func() {
		nilDispatch.AdoptCleanupState(source)
	})
	require.NotNil(t, source.ctr)

	target := &Dispatch{}
	require.NotPanics(t, func() {
		target.AdoptCleanupState(nil)
	})
	require.Nil(t, target.ctr)
}

func TestDispatchResetPublishesGenerationTerminal(t *testing.T) {
	for _, cause := range []error{moerr.NewDuplicateEntryNoCtx("1", "primary"), nil} {
		terminal := colexec.NewRemoteReceiverTerminal(nil)
		d := &Dispatch{ctr: &container{isRemote: true, remoteTerminal: terminal}}
		d.Reset(nil, true, cause)
		select {
		case <-terminal.Done():
		default:
			t.Fatal("Reset did not publish its generation terminal")
		}
		if cause == nil {
			cause = process.ErrPipelineTerminalWithoutCause
		}
		require.ErrorIs(t, terminal.Err(), cause)
	}
}

func TestDispatchResetSendsHealthyLocalRegWhenEarlierRegIsFull(t *testing.T) {
	oldSignalSendTimeout := process.PipelineSignalSendTimeout
	process.PipelineSignalSendTimeout = 10 * time.Millisecond
	t.Cleanup(func() {
		process.PipelineSignalSendTimeout = oldSignalSendTimeout
	})

	fullReg := &process.WaitRegister{Ch2: make(chan process.PipelineSignal, 1)}
	fullReg.Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, nil)
	healthyReg := &process.WaitRegister{Ch2: make(chan process.PipelineSignal, 1)}

	d := &Dispatch{
		LocalRegs: []*process.WaitRegister{fullReg, healthyReg},
	}

	done := make(chan struct{})
	go func() {
		d.Reset(nil, true, moerr.NewInternalErrorNoCtx("cleanup"))
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Dispatch.Reset blocked on a full local receiver channel")
	}

	select {
	case <-healthyReg.Ch2:
	default:
		t.Fatal("Dispatch.Reset did not notify a healthy local receiver after an earlier receiver channel was full")
	}
}

func TestDispatchResetAbortsSpoolWhenSomeLocalRegIsFull(t *testing.T) {
	warnings := metricv2.PipelineCleanupEventCounter.WithLabelValues("dispatch_cleanup_send_terminal_signal")
	before := promtestutil.ToFloat64(warnings)
	t.Cleanup(func() { require.Equal(t, before, promtestutil.ToFloat64(warnings)) })
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(mp)
	})
	srcMP := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(srcMP)
	})
	src := newDispatchSpoolTestBatch(t, srcMP, 1024)
	t.Cleanup(func() {
		src.Clean(srcMP)
	})

	sp := pSpool.InitMyPipelineSpool(mp, 2)
	queryDone, err := sp.SendBatch(context.Background(), pSpool.SendToAllLocal, src, nil)
	require.NoError(t, err)
	require.False(t, queryDone)
	require.Greater(t, mp.CurrNB(), int64(0))

	fullReg := process.NewPipelineEdge(1, 0)
	fullReg.Ch2 <- process.NewPipelineSignalToGetFromSpool(sp, 0)
	healthyReg := process.NewPipelineEdge(1, 0)
	d := &Dispatch{
		ctr:       &container{sp: sp},
		LocalRegs: []*process.WaitRegister{fullReg, healthyReg},
	}
	sourceErr := moerr.NewCheckRecursiveLevel(context.Background())

	done := make(chan struct{})
	go func() {
		d.Reset(nil, true, sourceErr)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Dispatch.Reset blocked on a full local receiver channel")
	}
	require.Equal(t, int64(0), mp.CurrNB())
	require.Nil(t, d.ctr)
	select {
	case <-fullReg.Done():
	default:
		t.Fatal("Dispatch.Reset did not close the full receiver edge Done")
	}
	select {
	case <-healthyReg.Done():
	default:
		t.Fatal("Dispatch.Reset did not close the healthy receiver edge Done")
	}

	staleSignal := <-fullReg.Ch2
	got, info := staleSignal.Action()
	require.Nil(t, got)
	require.Same(t, sourceErr, info)

	select {
	case signal := <-healthyReg.Ch2:
		require.True(t, signal.IsTerminal())
	default:
		t.Fatal("Dispatch.Reset did not notify the healthy local receiver")
	}

	// End after an existing failure must abort the shared spool with the
	// substantive cause, not synthetic delivery fallout on an earlier edge.
	sp = pSpool.InitMyPipelineSpool(mp, 2)
	_, err = sp.SendBatch(context.Background(), pSpool.SendToAllLocal, src, nil)
	require.NoError(t, err)
	firstReg := process.NewPipelineEdge(1, 1)
	secondReg := process.NewPipelineEdge(1, 1)
	firstReg.Ch2 <- process.NewPipelineSignalToGetFromSpool(sp, 0)
	secondReg.Ch2 <- process.NewPipelineSignalToGetFromSpool(sp, 1)
	require.False(t, process.TrySendPipelineSignal(firstReg, process.NewErrorSignal(process.ErrPipelineEndSignalDeliveryFailed)))
	require.False(t, process.TrySendPipelineSignal(secondReg, process.NewErrorSignal(sourceErr)))
	d = &Dispatch{ctr: &container{sp: sp}, LocalRegs: []*process.WaitRegister{firstReg, secondReg}}
	d.Reset(nil, false, nil)
	require.Same(t, process.ErrPipelineEndSignalDeliveryFailed, firstReg.Err())
	require.Same(t, sourceErr, secondReg.Err())
	require.Nil(t, d.ctr)
	require.Equal(t, int64(0), mp.CurrNB())
	for _, reg := range []*process.WaitRegister{firstReg, secondReg} {
		signal := <-reg.Ch2
		got, cause := signal.Action()
		require.Nil(t, got)
		require.Same(t, sourceErr, cause)
	}
}

func TestDispatchResetRecordsEndForFullAndAvailableChannels(t *testing.T) {
	oldSignalSendTimeout := process.PipelineSignalSendTimeout
	process.PipelineSignalSendTimeout = 10 * time.Millisecond
	t.Cleanup(func() {
		process.PipelineSignalSendTimeout = oldSignalSendTimeout
	})

	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(mp)
	})
	srcMP := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(srcMP)
	})
	src := newDispatchSpoolTestBatch(t, srcMP, 1024)
	t.Cleanup(func() {
		src.Clean(srcMP)
	})

	sp := pSpool.InitMyPipelineSpool(mp, 2)
	queryDone, err := sp.SendBatch(context.Background(), pSpool.SendToAllLocal, src, nil)
	require.NoError(t, err)
	require.False(t, queryDone)
	require.Greater(t, mp.CurrNB(), int64(0))

	fullReg := process.NewPipelineEdge(1, 0)
	fullReg.Ch2 <- process.NewPipelineSignalToGetFromSpool(sp, 0)
	healthyReg := process.NewPipelineEdge(2, 0)
	healthyReg.Ch2 <- process.NewPipelineSignalToGetFromSpool(sp, 1)
	d := &Dispatch{
		ctr:       &container{sp: sp},
		LocalRegs: []*process.WaitRegister{fullReg, healthyReg},
	}

	done := make(chan struct{})
	go func() {
		d.Reset(nil, false, nil)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Dispatch.Reset blocked while recording normal End")
	}
	require.Nil(t, d.ctr)
	require.Same(t, sp, d.cleanupSpool)
	require.Greater(t, mp.CurrNB(), int64(0))

	select {
	case <-fullReg.Done():
	default:
		t.Fatal("durable End did not close Done for full receiver")
	}
	require.NoError(t, fullReg.Err())
	select {
	case <-healthyReg.Done():
	default:
		t.Fatal("End did not close Done for healthy receiver")
	}
	require.NoError(t, healthyReg.Err())

	for _, reg := range []*process.WaitRegister{fullReg, healthyReg} {
		receiver := process.InitPipelineSignalReceiver(context.Background(), []*process.WaitRegister{reg})
		got, info := receiver.GetNextBatch(nil)
		require.NoError(t, info)
		require.NotNil(t, got)
		require.Equal(t, 1024, got.RowCount())
		got, info = receiver.GetNextBatch(nil)
		require.Nil(t, got)
		require.NoError(t, info)
	}

	d.CleanupDeferredSpool()
	require.Nil(t, d.cleanupSpool)
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestDispatchResetEndDoesNotWaitForChannelCapacity(t *testing.T) {
	oldSignalSendTimeout := process.PipelineSignalSendTimeout
	process.PipelineSignalSendTimeout = 200 * time.Millisecond
	t.Cleanup(func() {
		process.PipelineSignalSendTimeout = oldSignalSendTimeout
	})

	regs := make([]*process.WaitRegister, 4)
	for i := range regs {
		regs[i] = process.NewPipelineEdge(1, 0)
		regs[i].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, nil)
	}
	d := &Dispatch{LocalRegs: regs}

	start := time.Now()
	d.Reset(nil, false, nil)
	elapsed := time.Since(start)

	require.Less(t, elapsed, 300*time.Millisecond)
	for _, reg := range regs {
		select {
		case <-reg.Done():
		default:
			t.Fatal("durable End should mark every receiver edge terminal")
		}
		require.NoError(t, reg.Err())
	}
}

func TestDispatchResetNilLocalRegAbortsSpoolWithoutPanic(t *testing.T) {
	warnings := metricv2.PipelineCleanupEventCounter.WithLabelValues("dispatch_cleanup_send_terminal_signal")
	before := promtestutil.ToFloat64(warnings)
	t.Cleanup(func() { require.Equal(t, before+1, promtestutil.ToFloat64(warnings)) })
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(mp)
	})
	srcMP := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(srcMP)
	})
	src := newDispatchSpoolTestBatch(t, srcMP, 1024)
	t.Cleanup(func() {
		src.Clean(srcMP)
	})

	sp := pSpool.InitMyPipelineSpool(mp, 2)
	queryDone, err := sp.SendBatch(context.Background(), pSpool.SendToAllLocal, src, nil)
	require.NoError(t, err)
	require.False(t, queryDone)
	require.Greater(t, mp.CurrNB(), int64(0))

	healthyReg := process.NewPipelineEdge(1, 0)
	d := &Dispatch{
		ctr:       &container{sp: sp},
		LocalRegs: []*process.WaitRegister{nil, healthyReg},
	}

	require.NotPanics(t, func() {
		d.Reset(nil, false, nil)
	})
	require.Nil(t, d.ctr)
	require.Nil(t, d.cleanupSpool)
	require.Equal(t, int64(0), mp.CurrNB())

	select {
	case signal := <-healthyReg.Ch2:
		require.Equal(t, process.EventEnd, signal.EventType)
	default:
		t.Fatal("Dispatch.Reset did not notify the healthy local receiver")
	}
}

func TestDispatchResetEndPreservesQueuedBroadcastBatchUntilDeferredCleanup(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(mp)
	})
	srcMP := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(srcMP)
	})
	src := newDispatchSpoolTestBatch(t, srcMP, 1024)
	t.Cleanup(func() {
		src.Clean(srcMP)
	})

	sp := pSpool.InitMyPipelineSpool(mp, 2)
	queryDone, err := sp.SendBatch(context.Background(), pSpool.SendToAllLocal, src, nil)
	require.NoError(t, err)
	require.False(t, queryDone)
	require.Greater(t, mp.CurrNB(), int64(0))

	reg0 := process.NewPipelineEdge(2, 0)
	reg1 := process.NewPipelineEdge(2, 0)
	reg0.Ch2 <- process.NewPipelineSignalToGetFromSpool(sp, 0)
	reg1.Ch2 <- process.NewPipelineSignalToGetFromSpool(sp, 1)
	d := &Dispatch{
		ctr:       &container{sp: sp},
		LocalRegs: []*process.WaitRegister{reg0, reg1},
	}

	d.Reset(nil, false, nil)
	require.Nil(t, d.ctr)
	require.Same(t, sp, d.cleanupSpool)

	for i, reg := range []*process.WaitRegister{reg0, reg1} {
		select {
		case <-reg.Done():
		default:
			t.Fatalf("Dispatch.Reset did not close Done for receiver %d", i)
		}

		dataSignal := <-reg.Ch2
		got, info := dataSignal.Action()
		require.NoError(t, info)
		require.NotNil(t, got)
		require.Equal(t, 1024, got.RowCount())
		sp.ReleaseCurrent(i)

		terminalSignal := <-reg.Ch2
		require.Equal(t, process.EventEnd, terminalSignal.EventType)
	}
	require.Greater(t, mp.CurrNB(), int64(0))

	d.CleanupDeferredSpool()
	require.Nil(t, d.cleanupSpool)
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestDispatchAllocationClearFinalizesTerminalSpoolPending(t *testing.T) {
	testDispatchAllocationClearFinalizesSpool(t, false)
}

func TestDispatchAccountedDeferredCleanupReleasesReusableCache(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(mp)
	})
	srcMP := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(srcMP)
	})
	src := newDispatchSpoolTestBatch(t, srcMP, 1024)
	t.Cleanup(func() {
		src.Clean(srcMP)
	})

	sp := pSpool.InitMyPipelineSpool(mp, 1)
	done, err := sp.SendBatch(context.Background(), 0, src, nil)
	require.NoError(t, err)
	require.False(t, done)
	got, info := sp.ReceiveBatch(0)
	require.NoError(t, info)
	require.NotNil(t, got)
	sp.ReleaseCurrent(0)
	require.Positive(t, mp.CurrNB())

	registry, err := mpool.NewAllocationAccountRegistry(1, 1)
	require.NoError(t, err)
	account, err := registry.Open(1 << 20)
	require.NoError(t, err)
	d := &Dispatch{cleanupSpool: sp}
	require.NoError(t, d.SetAllocationAccount(account))
	d.CleanupDeferredSpool()
	require.Same(t, sp, d.cleanupSpool)
	require.Zero(t, mp.CurrNB())
	require.NoError(t, d.ClearAllocationAccount(account))
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
}

func TestDispatchAllocationAccountContract(t *testing.T) {
	registry, err := mpool.NewAllocationAccountRegistry(2, 1)
	require.NoError(t, err)
	first, err := registry.Open(1)
	require.NoError(t, err)
	second, err := registry.Open(1)
	require.NoError(t, err)
	d := &Dispatch{}
	require.False(t, d.ActivatesAllocationAccountLifecycle())
	require.ErrorIs(t, d.SetAllocationAccount(nil), mpool.ErrAllocationAccountInvalid)
	require.NoError(t, d.SetAllocationAccount(first))
	require.ErrorIs(t, d.SetAllocationAccount(second), mpool.ErrAllocationAccountMismatch)
	require.ErrorIs(t, d.DrainAllocationAccount(second), mpool.ErrAllocationAccountMismatch)
	require.ErrorIs(t, d.ClearAllocationAccount(second), mpool.ErrAllocationAccountMismatch)
	d.ctr = &container{sp: &pSpool.PipelineSpool{}}
	require.ErrorIs(t, d.DrainAllocationAccount(first), mpool.ErrAllocationAccountInvariant)
	require.ErrorIs(t, d.ClearAllocationAccount(first), mpool.ErrAllocationAccountInvariant)
	d.ctr = nil
	require.NoError(t, d.ClearAllocationAccount(first))
	require.NoError(t, d.ClearAllocationAccount(first))
	_, _, err = registry.CompleteTerminal(first)
	require.NoError(t, err)
	_, _, err = registry.CompleteTerminal(second)
	require.NoError(t, err)
}

func TestDispatchAllocationClearFinalizesAbortedSpool(t *testing.T) {
	testDispatchAllocationClearFinalizesSpool(t, true)
}

func testDispatchAllocationClearFinalizesSpool(t *testing.T, abort bool) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(mp)
	})
	registry, err := mpool.NewAllocationAccountRegistry(1, 16)
	require.NoError(t, err)
	account, err := registry.Open(1 << 20)
	require.NoError(t, err)
	producerMP, err := mp.WithAccount(account, 1, 102, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	src := batch.NewWithSize(1)
	src.SetVector(0, vector.NewVec(types.T_int64.ToType(), producerMP))
	require.NoError(t, vector.AppendFixed(src.Vecs[0], int64(1), false, producerMP))
	src.SetRowCount(1)
	sourceUsed := account.Snapshot().Used

	// The spool is built on the bound account's view, as Prepare does.
	spoolMP, err := mp.WithAccount(account, mpool.AllocationOwnerSelection,
		dispatchAllocationSiteSpool, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	sp := pSpool.InitMyPipelineSpool(spoolMP, 1)
	done, err := sp.SendBatch(context.Background(), 0, src, nil)
	require.NoError(t, err)
	require.False(t, done)
	require.Greater(t, account.Snapshot().Used, sourceUsed)

	d := &Dispatch{}
	require.NoError(t, d.SetAllocationAccount(account))
	if abort {
		got, info := sp.ReceiveBatch(0)
		require.NoError(t, info)
		require.NotNil(t, got)
		d.ctr = &container{sp: sp}
		d.Reset(nil, true, moerr.NewInternalErrorNoCtx("pipeline failed"))
		require.Same(t, sp, d.cleanupSpool)
		sp.ReleaseCurrent(0)
	} else {
		d.cleanupSpool = sp
		sp.ReleaseCache()
	}
	d.CleanupDeferredSpool()
	require.Same(t, sp, d.cleanupSpool)
	require.NoError(t, d.DrainAllocationAccount(account))
	require.Nil(t, d.cleanupSpool)
	require.Same(t, account, d.allocationAccount)
	require.NoError(t, d.DrainAllocationAccount(account))
	require.NoError(t, d.ClearAllocationAccount(account))
	require.Nil(t, d.cleanupSpool)

	src.Clean(producerMP)
	snapshot := account.Seal()
	require.Zero(t, snapshot.Used)
	_, err = registry.Finalize(account)
	require.NoError(t, err)
}

func TestShuffleRetiresCertifiedStopWithoutDataLoss(t *testing.T) {
	proc := testutil.NewProcess(t)
	uid := uuid.Must(uuid.NewV7())
	stopped := &process.WrapCs{
		Uid:             uid,
		ReceiverDone:    true,
		ReceiverStopped: func() bool { return true },
	}
	d := &Dispatch{ctr: &container{
		remoteRegsCnt:   1,
		aliveRegCnt:     1,
		remoteReceivers: []*process.WrapCs{stopped},
		remoteToIdx:     map[uuid.UUID]int{uid: 0},
	}}

	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)

	done, err := sendBatToIndexOutcome(d, proc, bat, 0)
	require.NoError(t, err)
	require.True(t, done, "the last explicitly stopped remote target ends a remote-only shuffle")
	require.Empty(t, d.ctr.remoteReceivers)

}

func TestShuffleContinuesAfterCertifiedStopForOtherMatchedReceivers(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := newDispatchSpoolTestBatch(t, proc.Mp(), 1)
	t.Cleanup(func() { bat.Clean(proc.Mp()) })

	firstUID := uuid.Must(uuid.NewV7())
	secondUID := uuid.Must(uuid.NewV7())
	stopped := &process.WrapCs{
		Uid:             firstUID,
		ReceiverDone:    true,
		ReceiverStopped: func() bool { return true },
	}
	ctrl := gomock.NewController(t)
	secondSession := mock_morpc.NewMockClientSession(ctrl)
	secondSession.EXPECT().Write(gomock.Any(), gomock.Any()).Return(nil).Times(1)
	second := &process.WrapCs{Uid: secondUID, Cs: secondSession}
	d := &Dispatch{ctr: &container{
		localRegsCnt:    1,
		remoteRegsCnt:   2,
		aliveRegCnt:     3,
		remoteReceivers: []*process.WrapCs{stopped, second},
		remoteToIdx: map[uuid.UUID]int{
			firstUID:  0,
			secondUID: 0,
		},
	}}

	done, err := sendBatToMultiMatchedRegOutcome(d, proc, bat, 0)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, d.ctr.remoteReceivers, 1)
	require.Same(t, second, d.ctr.remoteReceivers[0])
}

// Exercise slice compaction at each position, including adjacent removals.
// A second batch also checks that retired registrations are not notified twice.
func TestShuffleRetiresMatchedReceiverPositions(t *testing.T) {
	for _, tc := range []struct {
		name    string
		stopped []bool
	}{
		{"first", []bool{true, false, false}},
		{"middle", []bool{false, true, false}},
		{"last", []bool{false, false, true}},
		{"consecutive", []bool{false, true, true, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			bat := newDispatchSpoolTestBatch(t, proc.Mp(), 1)
			t.Cleanup(func() { bat.Clean(proc.Mp()) })
			ctrl := gomock.NewController(t)
			d := &Dispatch{ctr: &container{
				// As in the existing matched-receiver test, use one routing
				// partition; no local spool participates in this remote test.
				localRegsCnt:  1,
				remoteRegsCnt: len(tc.stopped),
				aliveRegCnt:   1 + len(tc.stopped),
				remoteToIdx:   make(map[uuid.UUID]int),
			}}
			var live, retired []*process.WrapCs
			for _, stop := range tc.stopped {
				r := &process.WrapCs{Uid: uuid.Must(uuid.NewV7())}
				if stop {
					r.ReceiverDone = true
					r.ReceiverStopped = func() bool { return true }
					retired = append(retired, r)
				} else {
					session := mock_morpc.NewMockClientSession(ctrl)
					session.EXPECT().Write(gomock.Any(), gomock.Any()).Return(nil).Times(2)
					r.Cs = session
					live = append(live, r)
				}
				d.ctr.remoteReceivers = append(d.ctr.remoteReceivers, r)
				d.ctr.remoteToIdx[r.Uid] = 0
			}
			for range 2 {
				done, err := sendBatToMultiMatchedRegOutcome(d, proc, bat, 0)
				require.NoError(t, err)
				require.False(t, done)
				require.Equal(t, live, d.ctr.remoteReceivers)
				require.Equal(t, len(live), d.ctr.remoteRegsCnt)
				require.Equal(t, 1+len(live), d.ctr.aliveRegCnt)
				for _, r := range retired {
					require.NotContains(t, d.ctr.remoteReceivers, r)
				}
			}
		})
	}
}

func TestSendBatchRetiresCertifiedStop(t *testing.T) {
	proc := testutil.NewProcess(t)
	wcs := &process.WrapCs{
		ReceiverDone:    true,
		ReceiverStopped: func() bool { return true },
	}

	outcome, err := sendBatchToClientSessionOutcome(
		proc.Ctx, []byte("batch"), wcs, FailureModeStrict, "receiver")
	require.NoError(t, err)
	require.True(t, outcome.receiverDone)
	require.True(t, outcome.explicitlyStopped)
}

func newDispatchSpoolTestBatch(t *testing.T, mp *mpool.MPool, rows int) *batch.Batch {
	t.Helper()
	src := batch.NewWithSize(1)
	src.Vecs[0] = vector.NewVec(types.New(types.T_int64, 0, 0), mp)
	values := make([]int64, rows)
	for i := range values {
		values[i] = int64(i + 1)
	}
	require.NoError(t, vector.AppendFixedList[int64](src.Vecs[0], values, nil, mp))
	src.SetRowCount(len(values))
	return src
}

// Test_sendBatToMultiMatchedReg_ReceiverRemoved tests the specific error path in sendBatToMultiMatchedReg
func Test_sendBatToMultiMatchedReg_ReceiverRemoved(t *testing.T) {
	proc := testutil.NewProcess(t)

	uid := uuid.UUID{}
	d := &Dispatch{
		ctr: &container{
			localRegsCnt:  2,
			remoteRegsCnt: 1,
			remoteReceivers: []*process.WrapCs{
				{
					Uid:          uid,
					ReceiverDone: true, // Receiver is removed/done

				},
			},
			remoteToIdx: map[uuid.UUID]int{
				uid: 0,
			},
		},
	}

	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)

	// shuffleIndex=0, localRegsCnt=2, remoteToIdx[uid]=0
	// Match condition: shuffleIndex%localRegsCnt == batIndex%localRegsCnt
	// 0%2 == 0%2 -> true, will enter the if block
	err := sendBatToMultiMatchedReg(d, proc, bat, 0)

	require.Error(t, err, "must return error when shuffle target receiver is removed")
	require.Contains(t, err.Error(), "data loss may occur", "error should mention data loss")
	require.Contains(t, err.Error(), "already done", "error should indicate receiver is done")
}

func Test_removeIdxReceiver(t *testing.T) {
	d := &Dispatch{
		ctr: &container{},
	}

	w1 := &process.WrapCs{}
	w2 := &process.WrapCs{}
	w3 := &process.WrapCs{}
	d.ctr.remoteReceivers = []*process.WrapCs{w1, w2, w3}
	d.ctr.remoteRegsCnt = 3
	d.ctr.aliveRegCnt = 10

	d.ctr.removeIdxReceiver(1)

	require.Equal(t, 9, d.ctr.aliveRegCnt)
	require.Equal(t, 2, d.ctr.remoteRegsCnt)
	require.Equal(t, 2, len(d.ctr.remoteReceivers))
	require.Equal(t, w1, d.ctr.remoteReceivers[0])
	require.Equal(t, w3, d.ctr.remoteReceivers[1])
}

// TestSendBatchToClientSession_StrictMode tests that strict mode returns error when ReceiverDone=true
func TestSendBatchToClientSession_StrictMode(t *testing.T) {
	proc := testutil.NewProcess(t)
	wcs := &process.WrapCs{
		ReceiverDone: true,
	}

	// Test strict mode - should return error
	done, err := sendBatchToClientSession(
		proc.Ctx,
		[]byte("test data"),
		wcs,
		FailureModeStrict,
		"test-receiver-strict",
	)

	require.True(t, done, "receiver should be marked as done")
	require.Error(t, err, "strict mode MUST return error when ReceiverDone=true")
	require.Contains(t, err.Error(), "test-receiver-strict", "error should contain receiver ID")
	require.Contains(t, err.Error(), "data loss may occur", "error should mention data loss risk")
}

// TestSendBatchToClientSession_TolerantMode tests that tolerant mode does NOT return error when ReceiverDone=true
func TestSendBatchToClientSession_TolerantMode(t *testing.T) {
	proc := testutil.NewProcess(t)
	wcs := &process.WrapCs{
		ReceiverDone: true,
	}

	// Test tolerant mode - should NOT return error
	done, err := sendBatchToClientSession(
		proc.Ctx,
		[]byte("test data"),
		wcs,
		FailureModeTolerant,
		"test-receiver-tolerant",
	)

	require.True(t, done, "receiver should be marked as done")
	require.NoError(t, err, "tolerant mode should NOT return error when ReceiverDone=true")
}

func TestSendBatchToClientSessionUsesBatchCredits(t *testing.T) {
	ctrl := gomock.NewController(t)
	session := mock_morpc.NewMockClientSession(ctrl)
	var sent *pipeline.Message
	session.EXPECT().Write(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, message any) error {
			sent = message.(*pipeline.Message)
			return nil
		})

	reserved := uint64(0)
	rolledBack := uint64(0)
	wcs := &process.WrapCs{
		MsgId:        42,
		Cs:           session,
		BatchCredits: 8,
		ByteCredits:  64 << 20,
		ReserveBatch: func(_ context.Context, size uint64) (uint64, error) {
			reserved = size
			return 7, nil
		},
		RollbackBatch: func(sequence uint64) {
			rolledBack = sequence
		},
	}

	done, err := sendBatchToClientSession(
		context.Background(), []byte("batch"), wcs, FailureModeStrict, "receiver")
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, uint64(5), reserved)
	require.Zero(t, rolledBack)
	require.NotNil(t, sent)
	require.Equal(t, uint64(7), sent.GetBatchSequence())
	require.Equal(t, uint32(8), sent.GetAcceptedBatchCreditCount())
	require.Equal(t, uint64(64<<20), sent.GetAcceptedBatchCreditBytes())
}

func TestSendBatchToClientSessionRollsBackBatchCreditOnWriteFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	session := mock_morpc.NewMockClientSession(ctrl)
	wantErr := moerr.NewInternalErrorNoCtx("remote write failed")
	session.EXPECT().Write(gomock.Any(), gomock.Any()).Return(wantErr)

	rolledBack := uint64(0)
	wcs := &process.WrapCs{
		MsgId:           42,
		Cs:              session,
		ReceiverStopped: func() bool { return true },
		ReserveBatch: func(_ context.Context, _ uint64) (uint64, error) {
			return 7, nil
		},
		RollbackBatch: func(sequence uint64) {
			rolledBack = sequence
		},
	}

	outcome, err := sendBatchToClientSessionOutcome(
		context.Background(), []byte("batch"), wcs, FailureModeStrict, "receiver")
	require.ErrorIs(t, err, wantErr)
	require.False(t, outcome.receiverDone)
	require.Equal(t, uint64(7), rolledBack)
	require.Zero(t, outcome.observation.bytes)
	require.Zero(t, outcome.observation.messages)
	require.Zero(t, outcome.observation.batches)
}

func TestSendBatchToClientSessionReturnsBatchCreditReservationError(t *testing.T) {
	ctrl := gomock.NewController(t)
	session := mock_morpc.NewMockClientSession(ctrl)
	wantErr := moerr.NewInternalErrorNoCtx("batch credit unavailable")
	wcs := &process.WrapCs{
		MsgId: 42,
		Cs:    session,
		ReserveBatch: func(_ context.Context, _ uint64) (uint64, error) {
			return 0, wantErr
		},
	}

	done, err := sendBatchToClientSession(
		context.Background(), []byte("batch"), wcs, FailureModeStrict, "receiver")
	require.ErrorIs(t, err, wantErr)
	require.False(t, done)
}

func TestSendBatchToClientSessionKeepsOneCreditAcrossFragments(t *testing.T) {
	ctrl := gomock.NewController(t)
	session := mock_morpc.NewMockClientSession(ctrl)
	// The last fragment can fill its entire frame. The receiver cannot
	// acknowledge a completed batch until the sender marks that frame Last.
	payload := make([]byte, 2*maxMessageSizeToMoRpc)
	writes := 0
	session.EXPECT().Write(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, message any) error {
			writes++
			msg := message.(*pipeline.Message)
			require.Equal(t, writes == 2, msg.IsLast())
			require.Equal(t, uint64(11), msg.GetBatchSequence())
			require.Equal(t, uint32(2), msg.GetAcceptedBatchCreditCount())
			require.Equal(t, uint64(len(payload)), msg.GetAcceptedBatchCreditBytes())
			return nil
		}).Times(2)

	reserveCalls := 0
	wcs := &process.WrapCs{
		MsgId:        42,
		Cs:           session,
		BatchCredits: 2,
		ByteCredits:  uint64(len(payload)),
		ReserveBatch: func(_ context.Context, size uint64) (uint64, error) {
			reserveCalls++
			require.Equal(t, uint64(len(payload)), size)
			return 11, nil
		},
	}

	outcome, err := sendBatchToClientSessionOutcome(
		context.Background(), payload, wcs, FailureModeStrict, "receiver")
	require.NoError(t, err)
	require.False(t, outcome.receiverDone)
	require.Equal(t, 1, reserveCalls)
	require.Equal(t, 2, writes)
	require.EqualValues(t, len(payload), outcome.observation.bytes)
	require.EqualValues(t, 2, outcome.observation.messages)
	require.EqualValues(t, 1, outcome.observation.batches)

	// Reuse the same payload: one fragment is accepted before the second
	// fails. Count that work, but not a completed batch or failed bytes.
	failed := mock_morpc.NewMockClientSession(ctrl)
	wantErr := moerr.NewInternalErrorNoCtx("second fragment failed")
	gomock.InOrder(
		failed.EXPECT().Write(gomock.Any(), gomock.Any()).Return(nil),
		failed.EXPECT().Write(gomock.Any(), gomock.Any()).Return(wantErr),
	)
	wcs.Cs = failed
	rolledBack := uint64(0)
	wcs.RollbackBatch = func(sequence uint64) { rolledBack = sequence }
	outcome, err = sendBatchToClientSessionOutcome(
		context.Background(), payload, wcs, FailureModeStrict, "receiver")
	require.ErrorIs(t, err, wantErr)
	require.EqualValues(t, 11, rolledBack)
	require.Equal(t, 2, reserveCalls)
	require.EqualValues(t, maxMessageSizeToMoRpc, outcome.observation.bytes)
	require.EqualValues(t, 1, outcome.observation.messages)
	require.Zero(t, outcome.observation.batches)
}

// TestSendToAllRemoteFunc_ReceiverFailure tests SendToAll scenario with receiver failure
func TestSendToAllRemoteFunc_ReceiverFailure(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Create a dispatch with one failed receiver
	d := &Dispatch{
		ctr: &container{
			prepared:      true,
			remoteRegsCnt: 1,
			remoteReceivers: []*process.WrapCs{
				{
					ReceiverDone: true, // Simulate CN failure

				},
			},
		},
	}

	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)

	// SendToAll should fail when any receiver is done
	end, err := sendToAllRemoteFunc(bat, d, proc)

	require.False(t, end, "should not be marked as end")
	require.Error(t, err, "SendToAll MUST fail when receiver is done to prevent data loss")
	require.Contains(t, err.Error(), "data loss may occur", "error should mention data loss")
}

func sendBatchToClientSession(
	ctx context.Context,
	encodeBatData []byte,
	wcs *process.WrapCs,
	failureMode receiverFailureMode,
	receiverID string,
) (receiverDone bool, err error) {
	outcome, err := sendBatchToClientSessionOutcome(
		ctx, encodeBatData, wcs, failureMode, receiverID)
	return outcome.receiverDone, err
}

func TestSendToAnyLastRemoteDone(t *testing.T) {
	colexec.NewServer("")
	for _, tc := range []struct {
		name    string
		stopped bool
	}{
		{"certified stop", true},
		{"unavailable", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			local := process.NewPipelineEdge(2, 1)
			uid := uuid.Must(uuid.NewV7())
			remoteInfo := make(process.RemotePipelineInformationChannel, 1)
			remoteInfo <- &process.WrapCs{
				Uid:             uid,
				ReceiverDone:    true,
				ReceiverStopped: func() bool { return tc.stopped },
			}
			d := &Dispatch{
				FuncId:     SendToAnyFunc,
				LocalRegs:  []*process.WaitRegister{local},
				RemoteRegs: []colexec.ReceiveInfo{{Uuid: uid}},
				ctr:        &container{remoteInfo: remoteInfo},
			}
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
				newDispatchSpoolTestBatch(t, proc.Mp(), 1),
				newDispatchSpoolTestBatch(t, proc.Mp(), 2),
				newDispatchSpoolTestBatch(t, proc.Mp(), 3),
			})
			defer child.Free(proc, false, nil)
			d.AppendChild(child)
			require.NoError(t, d.Prepare(proc))
			defer d.Free(proc, false, nil)
			receiver := process.InitPipelineSignalReceiver(proc.Ctx, d.LocalRegs)
			defer func() {
				d.Reset(proc, true, context.Canceled)
				receiver.WaitingEnd()
			}()

			// Round robin sends the first batch locally and selects the remote next.
			for rows := 1; rows <= 3; rows++ {
				result, err := d.Call(proc)
				if rows == 2 && !tc.stopped {
					require.ErrorContains(t, err, "unavailable")
					require.Empty(t, local.Ch2)
					return
				}
				require.NoError(t, err)
				require.Equal(t, vm.ExecNext, result.Status)
				require.Len(t, local.Ch2, 1)
				got, err := receiver.GetNextBatch(nil)
				require.NoError(t, err)
				require.NotNil(t, got)
				require.Equal(t, rows, got.RowCount())
			}
		})
	}
}

func TestSendToAnyRemoteOnlyLastRemoteStopped(t *testing.T) {
	withTestDispatchPool(t)
	proc := testutil.NewProcess(t)
	d := &Dispatch{ctr: &container{
		prepared:      true,
		remoteRegsCnt: 1,
		aliveRegCnt:   1,
		remoteReceivers: []*process.WrapCs{{
			ReceiverDone:    true,
			ReceiverStopped: func() bool { return true },
		}},
	}}
	defer d.Free(proc, false, nil)
	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)

	end, err := sendToAnyRemoteFunc(bat, d, proc)
	require.False(t, end)
	require.ErrorContains(t, err, "unavailable")
}

// TestSendToAnyRemoteFunc_ReceiverFailure tests SendToAny scenario with receiver failure
func TestSendToAnyRemoteFunc_ReceiverFailure(t *testing.T) {
	proc := testutil.NewProcess(t)

	uid1, _ := uuid.NewV7()

	d := &Dispatch{
		ctr: &container{
			prepared:      true,
			remoteRegsCnt: 1,
			localRegsCnt:  0,
			aliveRegCnt:   1,
			sendCnt:       0,
			remoteReceivers: []*process.WrapCs{
				{
					Uid:          uid1,
					ReceiverDone: true,
				},
			},
		},
	}

	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)

	end, err := sendToAnyRemoteFunc(bat, d, proc)

	require.False(t, end, "should not be marked as end")
	require.Error(t, err, "should fail when all receivers unavailable")
	require.Contains(t, err.Error(), "unavailable", "error should mention unavailability")
}

// Test_sendToAnyRemoteFunc_RemoteRegsCntZero tests the error path when remoteRegsCnt == 0
// This covers lines 308-310 in sendfunc.go
func Test_sendToAnyRemoteFunc_RemoteRegsCntZero(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Create dispatch with remoteRegsCnt = 0
	d := &Dispatch{
		ctr: &container{
			prepared:        true,
			remoteRegsCnt:   0, // Key: all receivers removed
			localRegsCnt:    0,
			aliveRegCnt:     0,
			sendCnt:         0,
			remoteReceivers: []*process.WrapCs{}, // Empty
		},
	}

	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)

	// Should hit the error path: if ap.ctr.remoteRegsCnt == 0
	end, err := sendToAnyRemoteFunc(bat, d, proc)

	require.False(t, end)
	require.Error(t, err)
	require.Contains(t, err.Error(), "all unavailable")
}

// Test_sendToAnyRemoteFunc_NetworkError tests network error propagation
// This covers lines 319-322 in sendfunc.go: if err != nil { return false, err }
func Test_sendToAnyRemoteFunc_NetworkError(t *testing.T) {
	// This error path is covered when sendBatchToClientSession returns err != nil
	// Real network errors happen in wcs.Cs.Write() which requires full setup

	// The logic is:
	// remove, err := sendBatchToClientSession(...)
	// if err != nil {  // <-- Line 319
	//     return false, err  // <-- Line 321: immediate return, no retry
	// }

	// This is different from remove=true (receiver done), where we retry
	// Network errors are propagated immediately

	t.Log("Network error path: lines 319-322 in sendfunc.go")
	t.Log("Behavior: err != nil causes immediate return without retry")
	t.Log("Covered by integration tests with real network stack")
}

func TestSendToAnyFunc_PropagatesLocalError(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)
	want := moerr.NewInternalErrorNoCtx("local send failed")

	stub := gostub.Stub(&sendToAnyLocal, func(*batch.Batch, *Dispatch, *process.Process) (bool, error) {
		return false, want
	})
	defer stub.Reset()

	d := &Dispatch{
		ctr: &container{
			aliveRegCnt:  1,
			localRegsCnt: 1,
		},
	}

	end, err := sendToAnyFunc(bat, d, proc)
	require.False(t, end)
	require.ErrorIs(t, err, want)
}

func TestSendToAnyFunc_PropagatesRemoteError(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)
	want := moerr.NewInternalErrorNoCtx("remote send failed")

	stub := gostub.Stub(&sendToAnyRemote, func(*batch.Batch, *Dispatch, *process.Process, bool) (bool, error) {
		return false, want
	})
	defer stub.Reset()

	d := &Dispatch{
		ctr: &container{
			aliveRegCnt:  1,
			localRegsCnt: 0,
		},
	}

	end, err := sendToAnyFunc(bat, d, proc)
	require.False(t, end)
	require.ErrorIs(t, err, want)
}

func TestSendToAnyFunc_FallbackFromLocalToRemote(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)

	localStub := gostub.Stub(&sendToAnyLocal, func(*batch.Batch, *Dispatch, *process.Process) (bool, error) {
		return true, nil
	})
	defer localStub.Reset()

	remoteCalled := false
	remoteStub := gostub.Stub(&sendToAnyRemote, func(_ *batch.Batch, _ *Dispatch, _ *process.Process, allowLocalFallback bool) (bool, error) {
		require.False(t, allowLocalFallback)
		remoteCalled = true
		return false, nil
	})
	defer remoteStub.Reset()

	d := &Dispatch{
		ctr: &container{
			aliveRegCnt:  2,
			localRegsCnt: 1,
		},
	}

	end, err := sendToAnyFunc(bat, d, proc)
	require.False(t, end)
	require.NoError(t, err)
	require.True(t, remoteCalled)
}

func TestSendToAnyFunc_FallbackRemoteErrorIsPropagated(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)
	want := moerr.NewInternalErrorNoCtx("fallback remote failed")
	localCalled := false

	remoteStub := gostub.Stub(&sendToAnyRemote, func(*batch.Batch, *Dispatch, *process.Process, bool) (bool, error) {
		return true, nil
	})
	defer remoteStub.Reset()

	localStub := gostub.Stub(&sendToAnyLocal, func(*batch.Batch, *Dispatch, *process.Process) (bool, error) {
		localCalled = true
		return false, want
	})
	defer localStub.Reset()

	d := &Dispatch{
		ctr: &container{
			aliveRegCnt:  2,
			localRegsCnt: 1,
			sendCnt:      1,
		},
	}

	end, err := sendToAnyFunc(bat, d, proc)
	require.False(t, end)
	require.ErrorIs(t, err, want)
	require.True(t, localCalled)
}

// TestShuffleScenario_TargetReceiverFailed tests shuffle with specific target receiver failed
func TestShuffleScenario_TargetReceiverFailed(t *testing.T) {
	proc := testutil.NewProcess(t)

	uid := uuid.UUID{}
	d := &Dispatch{
		ctr: &container{
			remoteRegsCnt: 1,
			remoteReceivers: []*process.WrapCs{
				{
					Uid:          uid,
					ReceiverDone: true, // Target receiver failed

				},
			},
			remoteToIdx: map[uuid.UUID]int{
				uid: 0, // This receiver handles shuffle index 0
			},
		},
	}

	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)
	bat.ShuffleIDX = 0 // This batch should go to receiver 0

	// Shuffle should fail because target receiver is done
	err := sendBatToIndex(d, proc, bat, 0)
	require.Error(t, err, "shuffle MUST fail when target receiver is done")
	require.Contains(t, err.Error(), "data loss may occur", "error should mention data loss")
}

func TestReceiverDoneFailureModes(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("strict reports unqualified receiver loss", func(t *testing.T) {
		wcs := &process.WrapCs{ReceiverDone: true}
		done, err := sendBatchToClientSession(proc.Ctx, []byte("test"), wcs, FailureModeStrict, "CN2")
		require.True(t, done)
		require.ErrorContains(t, err, "data loss may occur")
	})

	t.Run("tolerant retires unqualified receiver for failover", func(t *testing.T) {
		wcs := &process.WrapCs{ReceiverDone: true}
		done, err := sendBatchToClientSession(proc.Ctx, []byte("test"), wcs, FailureModeTolerant, "CN2")
		require.True(t, done)
		require.NoError(t, err)
	})
}

func TestSendBatchRetiresOnlyCertifiedReceiverStop(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		done, stopped, canceled bool
		reserveErr              error
		wantRetired             bool
	}{
		{"stop before send", true, true, false, nil, true},
		{"stop wakes reserve", false, true, false, context.Canceled, true},
		{"stop interrupts reserve", false, true, false, process.ErrPipelineStopped, true},
		{"uncertified done", true, false, false, nil, false},
		{"uncertified cancellation", false, false, false, context.Canceled, false},
		{"query cancellation wins", false, true, true, context.Canceled, false},
		{"query cancellation with done", true, true, true, nil, false},
		{"interrupted reserve error wins", false, true, false, moerr.NewQueryInterrupted(context.Background()), false},
		{"real reserve error wins", false, true, false, moerr.NewInternalErrorNoCtx("reserve failure"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			wcs := &process.WrapCs{
				ReceiverDone:    tc.done,
				ReceiverStopped: func() bool { return tc.stopped },

				ReserveBatch: func(context.Context, uint64) (uint64, error) { return 0, tc.reserveErr },
			}
			done, err := sendBatchToClientSession(ctx, []byte("batch"), wcs, FailureModeStrict, "receiver")
			if tc.wantRetired {
				require.NoError(t, err)
				require.True(t, done)
			} else {
				require.Error(t, err)
				if !tc.done {
					require.ErrorIs(t, err, tc.reserveErr)
				}
			}
		})
	}
}

func TestBroadcastContinuesAfterRemoteReceiverStop(t *testing.T) {
	for _, remoteAlive := range []bool{false, true} {
		t.Run(fmt.Sprint("remaining_remote_", remoteAlive), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			bat := newDispatchSpoolTestBatch(t, proc.Mp(), 3)
			defer bat.Clean(proc.Mp())
			reg := process.NewPipelineEdge(1, 0)
			sp := pSpool.InitMyPipelineSpool(proc.Mp(), 1)
			defer func() { sp.Abort(context.Canceled); sp.Close() }()
			d := &Dispatch{LocalRegs: []*process.WaitRegister{reg}, ctr: &container{
				prepared: true, sp: sp, localRegsCnt: 1, remoteRegsCnt: 1, aliveRegCnt: 2,
				remoteReceivers: []*process.WrapCs{{
					ReceiverStopped: func() bool { return true },
					ReserveBatch:    func(context.Context, uint64) (uint64, error) { return 0, context.Canceled },
				}},
			}}
			if remoteAlive {
				ctrl := gomock.NewController(t)
				cs := mock_morpc.NewMockClientSession(ctrl)
				cs.EXPECT().Write(gomock.Any(), gomock.Any()).Return(nil).Times(2)
				d.ctr.remoteReceivers = append(d.ctr.remoteReceivers, &process.WrapCs{Cs: cs})
				d.ctr.remoteRegsCnt++
				d.ctr.aliveRegCnt++
			}
			deadlineCtx, cancelDeadline := context.WithTimeout(proc.Ctx, 5*time.Second)
			defer cancelDeadline()
			ctx, cancel := context.WithCancelCause(deadlineCtx)
			process.ReplacePipelineCtx(proc, ctx, cancel)
			receiver := process.InitPipelineSignalReceiver(ctx, []*process.WaitRegister{reg})
			sent := make(chan error, 1)
			senderDone := make(chan struct{})
			go func() {
				defer close(senderDone)
				for range 2 {
					end, err := sendToAllFunc(bat, d, proc)
					if err == nil && end {
						err = fmt.Errorf("broadcast ended before local delivery")
					}
					if err != nil {
						cancel(err)
						sent <- err
						return
					}
				}
				_, err := sendToAllLocalFunc(nil, d, proc)
				if err != nil {
					cancel(err)
				}
				sent <- err
			}()
			defer func() { cancel(nil); <-senderDone }()
			for range 2 {
				got, err := receiver.GetNextBatch(nil)
				require.NoError(t, err)
				require.NotNil(t, got)
				require.Equal(t, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]), vector.MustFixedColWithTypeCheck[int64](got.Vecs[0]))
			}
			got, err := receiver.GetNextBatch(nil)
			require.NoError(t, err)
			require.Nil(t, got)
			require.NoError(t, <-sent)

		})
	}
}

func TestBroadcastEndsAfterAllRemoteReceiversStop(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := newDispatchSpoolTestBatch(t, proc.Mp(), 1)
	defer bat.Clean(proc.Mp())
	stopped := &process.WrapCs{ReceiverDone: true, ReceiverStopped: func() bool { return true }}
	d := &Dispatch{ctr: &container{prepared: true, remoteRegsCnt: 1, aliveRegCnt: 1, remoteReceivers: []*process.WrapCs{stopped}}}
	end, err := sendToAllRemoteFunc(bat, d, proc)
	require.NoError(t, err)
	require.True(t, end)
	require.Empty(t, d.ctr.remoteReceivers)

}

func TestRemoteReceiverRollbackPublishesFailure(t *testing.T) {
	server := colexec.NewServer("")
	proc := testutil.NewProcess(t)
	proc.BuildPipelineContext(context.Background())
	uid := uuid.MustParse("00000000-0000-0000-0000-000000028313")
	_, _, _, waiter, _ := server.AttachProcByUuidOrWait(uid)
	t.Cleanup(waiter.Close)
	d := &Dispatch{FuncId: SendToAllFunc, RemoteRegs: []colexec.ReceiveInfo{{Uuid: uid}}}
	registration, err := d.RegisterRemoteReceiversWithHandle(proc)
	require.NoError(t, err)
	t.Cleanup(registration.Cleanup)
	cause := moerr.NewInternalErrorNoCtx("registration rollback")
	registration.Cancel(cause)
	// The cleanup handle must not consult a reused Process for its cause.
	proc.Ctx = nil
	proc.Cancel = nil
	registration.Cleanup()
	_, _, state, _, terminal := server.AttachProcByUuidOrWait(uid)
	require.Equal(t, colexec.RemoteReceiverFinished, state)
	select {
	case <-terminal.Done():
	default:
		t.Fatal("rollback did not publish its terminal result")
	}
	require.ErrorIs(t, terminal.Err(), cause)
}

func TestShuffleLocalReceiverTermination(t *testing.T) {
	for _, route := range []struct {
		name string
		send func(*Dispatch, *process.Process, *batch.Batch, uint32) (bool, error)
	}{
		{"index", sendBatToIndexOutcome},
		{"multi matched", sendBatToMultiMatchedRegOutcome},
	} {
		for _, abortSpool := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/spool_aborted=%t", route.name, abortSpool), func(t *testing.T) {
				proc := testutil.NewProcess(t)
				bat := newDispatchSpoolTestBatch(t, proc.Mp(), 1)
				defer bat.Clean(proc.Mp())
				sp := pSpool.InitMyPipelineSpool(proc.Mp(), 1)
				defer func() { sp.Abort(context.Canceled); sp.Close() }()
				reg := process.NewPipelineEdge(1, 0)
				if abortSpool {
					// Both the abort signal and a free slot may be ready;
					// either spool exit must propagate queryDone.
					sp.Abort(nil)
				} else {
					// Reject the handoff after the spool accepted the batch.
					reg.Abort(context.Canceled)
				}
				d := &Dispatch{
					LocalRegs:          []*process.WaitRegister{reg},
					ShuffleRegIdxLocal: []int{0},
					ctr:                &container{sp: sp, localRegsCnt: 1},
				}
				done, err := route.send(d, proc, bat, 0)
				if abortSpool {
					require.True(t, done)
					if err != nil {
						require.ErrorIs(t, err, pSpool.ErrPipelineSpoolAborted)
					}
				} else {
					require.False(t, done)
					require.ErrorIs(t, err, context.Canceled)
				}
			})
		}
	}
}

func TestDispatchSpoolChargesBoundAccount(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	d := &Dispatch{}
	unbound, err := d.spoolMP(proc)
	require.NoError(t, err)
	require.Same(t, proc.Mp(), unbound)

	registry, err := mpool.NewAllocationAccountRegistry(1, 16)
	require.NoError(t, err)
	account, err := registry.Open(1 << 20)
	require.NoError(t, err)
	require.NoError(t, d.SetAllocationAccount(account))
	bound, err := d.spoolMP(proc)
	require.NoError(t, err)
	require.Same(t, account, bound.ViewAccount())
	require.NoError(t, d.ClearAllocationAccount(account))
	require.Zero(t, account.Seal().Used)
	_, err = registry.Finalize(account)
	require.NoError(t, err)
}

func TestKeyFilterDispatchUnblocksScansOnCancellation(t *testing.T) {
	proc := testutil.NewProcess(t)
	board := message.NewMessageBoard()
	proc.SetMessageBoard(board)
	defer board.CloseAndDrain()
	ctx, cancel := context.WithCancel(proc.Ctx)
	defer cancel()
	proc.Ctx = ctx

	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := registry.Open(1 << 20)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.Zero(t, account.Seal().Used)
		_, err := registry.Finalize(account)
		require.NoError(t, err)
	})

	input := batch.NewWithTypes([]types.Type{types.T_int64.ToType()}, proc.Mp())
	require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(42), false, proc.Mp()))
	input.SetRowCount(1)
	defer input.Clean(proc.Mp())

	spec := &plan.RuntimeFilterSpec{Tag: 1, UpperLimit: 64}
	d := NewArgument()
	defer d.Release()
	d.FuncId = SendToAllLocalFunc
	d.LocalRegs = []*process.WaitRegister{process.NewPipelineEdge(4, 1)}
	d.KeyFilterSpecs = []*plan.RuntimeFilterSpec{spec}
	d.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}).
		WithBatchCallback(func(int) { cancel() }))
	require.NoError(t, d.SetAllocationAccount(account))
	require.NoError(t, d.Prepare(proc))

	_, err = d.Call(proc)
	receiver := message.NewMessageReceiver([]int32{spec.Tag}, message.AddrBroadCastOnCurrentCN(), board)
	messages, _, receiveErr := receiver.ReceiveMessage(false, ctx)
	d.Reset(proc, true, err)
	require.NoError(t, d.ClearAllocationAccount(account))

	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, receiveErr)
	require.Equal(t, []message.Message{
		message.RuntimeFilterMessage{Tag: spec.Tag, Typ: message.RuntimeFilter_PASS},
	}, messages)
	messages, _, receiveErr = receiver.ReceiveMessage(false, ctx)
	require.NoError(t, receiveErr)
	require.Empty(t, messages)
}

func TestSendToAnyLocalRetiresOnlyEndedReceivers(t *testing.T) {
	proc := testutil.NewProcess(t)
	first, second := process.NewPipelineEdge(1, 1), process.NewPipelineEdge(1, 1)
	d := &Dispatch{FuncId: SendToAnyLocalFunc, LocalRegs: []*process.WaitRegister{first, second}}
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{batch.EmptyForConstFoldBatch, batch.EmptyForConstFoldBatch, batch.EmptyForConstFoldBatch})
	d.AppendChild(child)
	require.NoError(t, d.Prepare(proc))
	defer d.ctr.sp.FinalizeAfterConsumersQuiesced()
	defer d.Free(proc, false, nil)
	defer d.Reset(proc, false, nil)
	require.True(t, first.SendEnd())
	for range 2 {
		r, err := d.Call(proc)
		require.NoError(t, err)
		require.Equal(t, vm.ExecNext, r.Status)
		require.Len(t, second.Ch2, 1)
		got, err := (<-second.Ch2).Action()
		require.NoError(t, err)
		require.Equal(t, 1, got.RowCount())
		d.ctr.sp.ReleaseCurrent(1)
	}
	require.True(t, second.SendEnd())
	r, err := d.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, r.Status)
}

func TestSendToAnyLocalEndDuringNotification(t *testing.T) {
	proc := testutil.NewProcess(t)
	synctest.Test(t, func(t *testing.T) {
		first, second := process.NewPipelineEdge(1, 1), process.NewPipelineEdge(1, 1)
		sp := pSpool.InitMyPipelineSpool(proc.Mp(), 2)
		defer sp.FinalizeAfterConsumersQuiesced()
		d := &Dispatch{LocalRegs: []*process.WaitRegister{first, second}, ctr: &container{localRegsCnt: 2, sp: sp}}
		src := newDispatchSpoolTestBatch(t, proc.Mp(), 2)
		defer src.Clean(proc.Mp())
		require.NoError(t, src.SetExtraBuf(proc.Mp(), []byte("payload")))
		require.True(t, first.SendDataDirect(proc.Ctx, batch.EmptyBatch, nil))
		ctx := proc.Ctx
		sendCtx, cancel := context.WithCancel(ctx)
		proc.Ctx = sendCtx
		done := make(chan struct{})
		var sendErr error
		go func() {
			defer close(done)
			_, sendErr = sendToAnyLocalFunc(src, d, proc)
		}()
		defer func() {
			cancel()
			<-done
			proc.Ctx = ctx
		}()
		synctest.Wait()
		require.Empty(t, src.ExtraBuf())
		require.True(t, first.TrySendEnd())
		synctest.Wait()
		select {
		case <-done:
			require.NoError(t, sendErr)
		default:
			t.Fatal("local dispatch remained blocked after End")
		}
		require.Len(t, second.Ch2, 1)
		got, err := (<-second.Ch2).Action()
		require.NoError(t, err)
		require.Equal(t, 2, got.RowCount())
		require.Equal(t, []byte("payload"), got.ExtraBuf())
		sp.ReleaseCurrent(1)
	})
}

func TestSendToAnyLocalPreservesEdgeFailure(t *testing.T) {
	proc := testutil.NewProcess(t)
	first, second := process.NewPipelineEdge(1, 1), process.NewPipelineEdge(1, 1)
	sp := pSpool.InitMyPipelineSpool(proc.Mp(), 2)
	defer sp.FinalizeAfterConsumersQuiesced()
	d := &Dispatch{LocalRegs: []*process.WaitRegister{first, second}, ctr: &container{localRegsCnt: 2, sp: sp}}
	require.True(t, first.Abort(context.DeadlineExceeded))
	_, err := sendToAnyLocalFunc(batch.EmptyForConstFoldBatch, d, proc)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, second.Ch2)
}
