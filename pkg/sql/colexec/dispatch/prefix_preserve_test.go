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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestDispatchPreserveQueuedPrefixOnError(t *testing.T) {
	t.Run("preserves FIFO prefix and releases on FinalizeDeferredSpool", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		mp := proc.Mp()
		b1 := newDispatchSpoolTestBatch(t, mp, 1)
		b2 := newDispatchSpoolTestBatch(t, mp, 2)
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{b1, b2})

		edge := process.NewPipelineEdge(4, 1)
		d := NewArgument()
		defer d.Release()
		d.FuncId = SendToAllLocalFunc
		d.LocalRegs = []*process.WaitRegister{edge}
		d.PreserveQueuedPrefixOnError = true
		d.AppendChild(child)
		require.NoError(t, d.Prepare(proc))

		baseNB := mp.CurrNB()
		res, err := vm.Exec(d, proc)
		require.NoError(t, err)
		require.Equal(t, vm.ExecNext, res.Status)

		res, err = vm.Exec(d, proc)
		require.NoError(t, err)
		require.Equal(t, vm.ExecNext, res.Status)
		require.Greater(t, mp.CurrNB(), baseNB)

		// Producer stops with an error (e.g. recursive depth exceeded) while
		// query itself has not failed globally.
		cause := moerr.NewCheckRecursiveLevel(proc.Ctx)
		d.Reset(proc, true, cause)

		receiver := process.InitPipelineSignalReceiver(proc.Ctx, []*process.WaitRegister{edge})
		got1, err := receiver.GetNextBatch(nil)
		require.NoError(t, err)
		require.NotNil(t, got1)
		require.Equal(t, []int64{1}, vector.MustFixedColNoTypeCheck[int64](got1.Vecs[0]))

		// Simulate consumer reading prefix batch 1, stopping early (leaving batch 2 unconsumed).
		d.CleanupDeferredSpool()
		// Batch 2 is still retained until all goroutines quiesce and FinalizeDeferredSpool runs.
		require.Greater(t, mp.CurrNB(), baseNB)

		// Verify batch 2 is still deliverable in FIFO order before finalization,
		// followed by the producer error.
		got2, err := receiver.GetNextBatch(nil)
		require.NoError(t, err)
		require.NotNil(t, got2)
		require.Equal(t, []int64{1, 2}, vector.MustFixedColNoTypeCheck[int64](got2.Vecs[0]))

		got3, err := receiver.GetNextBatch(nil)
		require.Nil(t, got3)
		require.Error(t, err)
		require.Equal(t, cause.Error(), err.Error())

		d.FinalizeDeferredSpool()
		receiver.WaitingEnd()
		child.Free(proc, false, nil)
		require.Equal(t, int64(0), mp.CurrNB())
	})

	t.Run("FinalizeDeferredSpool releases unconsumed prefix with zero mpool leak", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		mp := proc.Mp()
		b1 := newDispatchSpoolTestBatch(t, mp, 1)
		b2 := newDispatchSpoolTestBatch(t, mp, 2)
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{b1, b2})

		edge := process.NewPipelineEdge(4, 1)
		d := NewArgument()
		defer d.Release()
		d.FuncId = SendToAllLocalFunc
		d.LocalRegs = []*process.WaitRegister{edge}
		d.PreserveQueuedPrefixOnError = true
		d.AppendChild(child)
		require.NoError(t, d.Prepare(proc))

		_, err := vm.Exec(d, proc)
		require.NoError(t, err)
		_, err = vm.Exec(d, proc)
		require.NoError(t, err)

		d.Reset(proc, true, moerr.NewCheckRecursiveLevel(proc.Ctx))
		receiver := process.InitPipelineSignalReceiver(proc.Ctx, []*process.WaitRegister{edge})
		got1, err := receiver.GetNextBatch(nil)
		require.NoError(t, err)
		require.NotNil(t, got1)

		d.CleanupDeferredSpool()
		receiver.WaitingEnd()
		d.FinalizeDeferredSpool()
		child.Free(proc, false, nil)
		require.Equal(t, int64(0), mp.CurrNB())
	})

	t.Run("aborts queued prefix when query is globally failed", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		queryCtx, cancelQuery := context.WithCancel(proc.GetTopContext())
		proc.Base.GetContextBase().BuildQueryCtx(queryCtx)
		proc.BuildPipelineContext(queryCtx)
		mp := proc.Mp()
		b1 := newDispatchSpoolTestBatch(t, mp, 1)
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{b1})

		edge := process.NewPipelineEdge(4, 1)
		d := NewArgument()
		defer d.Release()
		d.FuncId = SendToAllLocalFunc
		d.LocalRegs = []*process.WaitRegister{edge}
		d.PreserveQueuedPrefixOnError = true
		d.AppendChild(child)
		require.NoError(t, d.Prepare(proc))

		baseNB := mp.CurrNB()
		_, err := vm.Exec(d, proc)
		require.NoError(t, err)
		require.Greater(t, mp.CurrNB(), baseNB)

		cancelQuery()
		cause := moerr.NewInternalErrorNoCtx("global failure")
		d.Reset(proc, true, cause)

		receiver := process.InitPipelineSignalReceiver(proc.Ctx, []*process.WaitRegister{edge})
		got, err := receiver.GetNextBatch(nil)
		require.Nil(t, got)
		require.Same(t, cause, err)
		receiver.WaitingEnd()
		d.FinalizeDeferredSpool()
		child.Free(proc, false, nil)
		require.Equal(t, int64(0), mp.CurrNB())
	})
}
