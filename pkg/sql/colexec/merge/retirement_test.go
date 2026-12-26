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

package merge

import (
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestMergeResetConsumerRetire(t *testing.T) {
	t.Run("triggers before waitEnd when SinkScan and not failed", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		edge := process.NewPipelineEdge(1, 1)
		proc.Reg.MergeReceivers = []*process.WaitRegister{edge}

		var retired atomic.Bool
		m := NewArgument().WithSinkScan(true)
		defer m.Release()
		m.ConsumerRetire = func() {
			retired.Store(true)
			edge.SendEnd()
		}
		require.NoError(t, m.Prepare(proc))

		m.Reset(proc, false, nil)
		require.True(t, retired.Load())
		m.Free(proc, false, nil)
	})

	t.Run("triggers even when pipelineFailed to prevent upstream deadlock", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		edge := process.NewPipelineEdge(1, 1)
		proc.Reg.MergeReceivers = []*process.WaitRegister{edge}

		var retired atomic.Int32
		m := NewArgument().WithSinkScan(true)
		defer m.Release()
		m.ConsumerRetire = func() {
			retired.Add(1)
			edge.SendEnd()
		}
		require.NoError(t, m.Prepare(proc))

		m.Reset(proc, true, moerr.NewInternalErrorNoCtx("boom"))
		require.Equal(t, int32(1), retired.Load())
		m.Free(proc, true, nil)
	})

	t.Run("does not trigger when not SinkScan", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		edge := process.NewPipelineEdge(1, 1)
		proc.Reg.MergeReceivers = []*process.WaitRegister{edge}

		var retired atomic.Bool
		m := NewArgument().WithSinkScan(false)
		defer m.Release()
		m.ConsumerRetire = func() {
			retired.Store(true)
		}
		require.NoError(t, m.Prepare(proc))

		edge.SendEnd()
		m.Reset(proc, false, nil)
		require.False(t, retired.Load())
		m.Free(proc, false, nil)
	})
}
