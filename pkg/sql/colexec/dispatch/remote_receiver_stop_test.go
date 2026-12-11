// Copyright 2026 Matrix Origin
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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	mock_morpc "github.com/matrixorigin/matrixone/pkg/common/morpc/mock_morpc"
	"github.com/matrixorigin/matrixone/pkg/container/pSpool"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestBroadcastRemoteStopKeepsOtherReceivers(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := newDispatchSpoolTestBatch(t, proc.Mp(), 3)
	defer bat.Clean(proc.Mp())
	spool := pSpool.InitMyPipelineSpool(proc.Mp(), 1)
	defer spool.Abort(nil)
	local := process.NewPipelineEdge(2, 1)
	stopped := &process.WrapCs{Uid: uuid.New(), Err: make(chan error, 1)}
	stopped.Stop()
	ctrl := gomock.NewController(t)
	session := mock_morpc.NewMockClientSession(ctrl)
	session.EXPECT().Write(gomock.Any(), gomock.Any()).Return(nil).Times(2)
	live := &process.WrapCs{Uid: uuid.New(), Cs: session, Err: make(chan error, 1)}
	d := &Dispatch{
		LocalRegs: []*process.WaitRegister{local},
		ctr: &container{
			sp: spool, prepared: true, localRegsCnt: 1, remoteRegsCnt: 2, aliveRegCnt: 3,
			remoteReceivers: []*process.WrapCs{stopped, live},
		},
	}
	for range 2 {
		end, err := sendToAllFunc(bat, d, proc)
		require.NoError(t, err)
		require.False(t, end)
		signal := <-local.Ch2
		got, err := signal.Action()
		require.NoError(t, err)
		require.Equal(t, 3, got.RowCount())
		spool.ReleaseCurrent(0)
	}
	require.Equal(t, 1, d.ctr.remoteRegsCnt)
	require.Same(t, live, d.ctr.remoteReceivers[0])
	require.NoError(t, <-stopped.Err)
}

func TestRemoteStopIsDistinctFromFailure(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := newDispatchSpoolTestBatch(t, proc.Mp(), 1)
	defer bat.Clean(proc.Mp())
	newStopped := func() *process.WrapCs {
		w := &process.WrapCs{Uid: uuid.New(), Err: make(chan error, 1)}
		w.Stop()
		return w
	}
	t.Run("broadcast keeps local consumer after last remote stops", func(t *testing.T) {
		spool := pSpool.InitMyPipelineSpool(proc.Mp(), 1)
		defer spool.Abort(nil)
		local := process.NewPipelineEdge(1, 1)
		w := newStopped()
		d := &Dispatch{
			LocalRegs: []*process.WaitRegister{local},
			ctr:       &container{sp: spool, prepared: true, localRegsCnt: 1, remoteRegsCnt: 1, aliveRegCnt: 2, remoteReceivers: []*process.WrapCs{w}},
		}
		for range 2 {
			end, err := sendToAllFunc(bat, d, proc)
			require.NoError(t, err)
			require.False(t, end)
			signal := <-local.Ch2
			got, err := signal.Action()
			require.NoError(t, err)
			require.Equal(t, 1, got.RowCount())
			spool.ReleaseCurrent(0)
		}
	})
	t.Run("any falls back to local after last remote stops", func(t *testing.T) {
		spool := pSpool.InitMyPipelineSpool(proc.Mp(), 1)
		defer spool.Abort(nil)
		local := process.NewPipelineEdge(1, 1)
		w := newStopped()
		d := &Dispatch{
			LocalRegs: []*process.WaitRegister{local},
			ctr:       &container{sp: spool, prepared: true, localRegsCnt: 1, remoteRegsCnt: 1, aliveRegCnt: 2, sendCnt: 1, remoteReceivers: []*process.WrapCs{w}},
		}
		end, err := sendToAnyFunc(bat, d, proc)
		require.NoError(t, err)
		require.False(t, end)
		signal := <-local.Ch2
		got, err := signal.Action()
		require.NoError(t, err)
		require.Equal(t, 1, got.RowCount())
		spool.ReleaseCurrent(0)
	})
	t.Run("any finishes when all receivers stop", func(t *testing.T) {
		w := newStopped()
		d := &Dispatch{ctr: &container{prepared: true, remoteRegsCnt: 1, aliveRegCnt: 1, remoteReceivers: []*process.WrapCs{w}}}
		end, err := sendToAnyRemoteFunc(bat, d, proc)
		require.NoError(t, err)
		require.True(t, end)
	})
	t.Run("any does not hide a failed receiver", func(t *testing.T) {
		failed := &process.WrapCs{Uid: uuid.New(), ReceiverDone: true, Err: make(chan error, 1)}
		w := newStopped()
		d := &Dispatch{ctr: &container{prepared: true, remoteRegsCnt: 2, aliveRegCnt: 2, remoteReceivers: []*process.WrapCs{failed, w}}}
		end, err := sendToAnyRemoteFunc(bat, d, proc)
		require.Error(t, err)
		require.False(t, end)
	})
	t.Run("cancellation remains an error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := sendBatchToClientSession(ctx, []byte("batch"), newStopped(), FailureModeStrict, "stopped")
		require.ErrorIs(t, err, context.Canceled)
	})
	t.Run("connection failure before stop is not a normal stop", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		ctrl := gomock.NewController(t)
		session := mock_morpc.NewMockClientSession(ctrl)
		session.EXPECT().SessionCtx().Return(ctx).AnyTimes()
		w := &process.WrapCs{Cs: session, ReceiverDone: true, Err: make(chan error, 1)}
		w.Stop()
		require.False(t, w.ReceiverStopped.Load())
		remove, err := sendBatchToClientSession(context.Background(), []byte("batch"), w, FailureModeStrict, "stopped")
		require.True(t, remove)
		require.Error(t, err)
		require.NotErrorIs(t, err, process.ErrRemoteReceiverStopped)
	})
	t.Run("failed receiver takes precedence over a stop", func(t *testing.T) {
		w := newStopped()
		w.ReceiverDone = true
		_, err := sendBatchToClientSession(context.Background(), []byte("batch"), w, FailureModeStrict, "stopped")
		require.Error(t, err)
		require.NotErrorIs(t, err, process.ErrRemoteReceiverStopped)
	})
	t.Run("stopped credit wait is reported distinctly", func(t *testing.T) {
		w := newStopped()
		w.ReserveBatch = func(context.Context, uint64) (uint64, error) { return 0, process.ErrRemoteReceiverStopped }
		remove, err := sendBatchToClientSession(context.Background(), []byte("batch"), w, FailureModeStrict, "stopped")
		require.True(t, remove)
		require.ErrorIs(t, err, process.ErrRemoteReceiverStopped)
		require.NoError(t, <-w.Err)
	})
	t.Run("query cancellation racing a stopped credit wait remains visible", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		w := newStopped()
		w.ReserveBatch = func(context.Context, uint64) (uint64, error) {
			cancel()
			return 0, process.ErrRemoteReceiverStopped
		}
		remove, err := sendBatchToClientSession(ctx, []byte("batch"), w, FailureModeStrict, "stopped")
		require.False(t, remove)
		require.ErrorIs(t, err, context.Canceled)
	})
	t.Run("connection close after stop does not fail the stopped receiver", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctrl := gomock.NewController(t)
		session := mock_morpc.NewMockClientSession(ctrl)
		session.EXPECT().SessionCtx().Return(ctx).AnyTimes()
		w := &process.WrapCs{Cs: session, Err: make(chan error, 1)}
		w.Stop()
		w.ReserveBatch = func(context.Context, uint64) (uint64, error) {
			cancel()
			return 0, process.ErrRemoteReceiverStopped
		}
		remove, err := sendBatchToClientSession(context.Background(), []byte("batch"), w, FailureModeStrict, "stopped")
		require.True(t, remove)
		require.ErrorIs(t, err, process.ErrRemoteReceiverStopped)
	})
}

func TestShuffleStopRetainsOtherDestinations(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := newDispatchSpoolTestBatch(t, proc.Mp(), 1)
	defer bat.Clean(proc.Mp())
	stopped := &process.WrapCs{Uid: uuid.New(), Err: make(chan error, 1)}
	stopped.Stop()
	ctrl := gomock.NewController(t)
	session := mock_morpc.NewMockClientSession(ctrl)
	session.EXPECT().Write(gomock.Any(), gomock.Any()).Return(nil)
	live := &process.WrapCs{Uid: uuid.New(), Cs: session, Err: make(chan error, 1)}
	d := &Dispatch{ctr: &container{
		remoteRegsCnt: 2, aliveRegCnt: 2,
		remoteReceivers: []*process.WrapCs{stopped, live},
		remoteToIdx:     map[uuid.UUID]int{stopped.Uid: 0, live.Uid: 1},
	}}
	require.NoError(t, sendBatToIndex(d, proc, bat, 0))
	require.NoError(t, sendBatToIndex(d, proc, bat, 1))
	require.Equal(t, 1, d.ctr.remoteRegsCnt)
}

func TestShuffleStopsWhenAllRemoteDestinationsStop(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := newDispatchSpoolTestBatch(t, proc.Mp(), 1)
	defer bat.Clean(proc.Mp())
	w := &process.WrapCs{Uid: uuid.New(), Err: make(chan error, 1)}
	w.Stop()
	d := &Dispatch{ShuffleType: plan.ShuffleToRegIndex, ctr: &container{
		prepared: true, remoteRegsCnt: 1, aliveRegCnt: 1,
		remoteReceivers: []*process.WrapCs{w}, remoteToIdx: map[uuid.UUID]int{w.Uid: 0},
		batchCnt: make([]int, 1), rowCnt: make([]int, 1),
	}}
	end, err := shuffleToAllFunc(bat, d, proc)
	require.NoError(t, err)
	require.True(t, end)
}
