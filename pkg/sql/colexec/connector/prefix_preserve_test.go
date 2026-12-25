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

package connector

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/pSpool"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestConnectorPreserveQueuedPrefixOnError(t *testing.T) {
	t.Run("preserves FIFO prefix and releases on FinalizeDeferredSpool", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		mp := proc.Mp()
		b1 := newConnectorSpoolTestBatch(t, mp, 1)
		b2 := newConnectorSpoolTestBatch(t, mp, 2)
		defer b1.Clean(mp)
		defer b2.Clean(mp)

		sp := pSpool.InitMyPipelineSpool(mp, 1)
		reg := process.NewPipelineEdge(4, 0)
		_, err := sp.SendBatch(proc.Ctx, 0, b1, nil)
		require.NoError(t, err)
		require.True(t, reg.SendData(proc.Ctx, sp, 0))
		_, err = sp.SendBatch(proc.Ctx, 0, b2, nil)
		require.NoError(t, err)
		require.True(t, reg.SendData(proc.Ctx, sp, 0))

		conn := NewArgument().WithReg(reg)
		defer conn.Release()
		conn.PreserveQueuedPrefixOnError = true
		conn.ctr.sp = sp

		cause := moerr.NewCheckRecursiveLevel(proc.Ctx)
		conn.Reset(proc, true, cause)

		receiver := process.InitPipelineSignalReceiver(proc.Ctx, []*process.WaitRegister{reg})
		got1, err := receiver.GetNextBatch(nil)
		require.NoError(t, err)
		require.NotNil(t, got1)
		require.Equal(t, []int64{1}, vector.MustFixedColNoTypeCheck[int64](got1.Vecs[0]))

		conn.CleanupDeferredSpool()

		got2, err := receiver.GetNextBatch(nil)
		require.NoError(t, err)
		require.NotNil(t, got2)
		require.Equal(t, []int64{1, 2}, vector.MustFixedColNoTypeCheck[int64](got2.Vecs[0]))

		got3, err := receiver.GetNextBatch(nil)
		require.Nil(t, got3)
		require.Error(t, err)
		require.Equal(t, cause.Error(), err.Error())

		conn.FinalizeDeferredSpool()
		receiver.WaitingEnd()
		b1.Clean(mp)
		b2.Clean(mp)
		require.Equal(t, int64(0), mp.CurrNB())
	})

	t.Run("DrainAllocationAccount releases finalizeSpool with zero mpool leak", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		mp := proc.Mp()
		registry, err := mpool.NewAllocationAccountRegistry(1, 4_096)
		require.NoError(t, err)
		account, err := registry.Open(1 << 60)
		require.NoError(t, err)

		b1 := newConnectorSpoolTestBatch(t, mp, 1)
		sp := pSpool.InitMyPipelineSpool(mp, 1)
		reg := process.NewPipelineEdge(4, 0)
		_, err = sp.SendBatch(proc.Ctx, 0, b1, nil)
		require.NoError(t, err)
		require.True(t, reg.SendData(proc.Ctx, sp, 0))

		conn := NewArgument().WithReg(reg)
		defer conn.Release()
		conn.PreserveQueuedPrefixOnError = true
		require.NoError(t, conn.SetAllocationAccount(account))
		conn.ctr.sp = sp

		conn.Reset(proc, true, moerr.NewCheckRecursiveLevel(proc.Ctx))
		require.NotNil(t, conn.finalizeSpool)
		require.NoError(t, conn.DrainAllocationAccount(account))
		require.Nil(t, conn.finalizeSpool)
		require.Nil(t, conn.cleanupSpool)
		conn.FinalizeDeferredSpool()

		receiver := process.InitPipelineSignalReceiver(proc.Ctx, []*process.WaitRegister{reg})
		receiver.WaitingEnd()
		b1.Clean(mp)
		require.Equal(t, int64(0), mp.CurrNB())
		require.NoError(t, conn.ClearAllocationAccount(account))
	})

	t.Run("aborts queued prefix when query is globally failed", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		queryCtx, cancelQuery := context.WithCancel(proc.GetTopContext())
		proc.Base.GetContextBase().BuildQueryCtx(queryCtx)
		proc.BuildPipelineContext(queryCtx)
		mp := proc.Mp()
		b1 := newConnectorSpoolTestBatch(t, mp, 1)
		defer b1.Clean(mp)

		sp := pSpool.InitMyPipelineSpool(mp, 1)
		reg := process.NewPipelineEdge(4, 0)
		_, err := sp.SendBatch(proc.Ctx, 0, b1, nil)
		require.NoError(t, err)
		require.True(t, reg.SendData(proc.Ctx, sp, 0))

		conn := NewArgument().WithReg(reg)
		defer conn.Release()
		conn.PreserveQueuedPrefixOnError = true
		conn.ctr.sp = sp

		cancelQuery()
		cause := moerr.NewInternalErrorNoCtx("global failure")
		conn.Reset(proc, true, cause)

		receiver := process.InitPipelineSignalReceiver(context.Background(), []*process.WaitRegister{reg})
		got, err := receiver.GetNextBatch(nil)
		require.Nil(t, got)
		require.Same(t, cause, err)
		receiver.WaitingEnd()
		conn.FinalizeDeferredSpool()
	})
}
