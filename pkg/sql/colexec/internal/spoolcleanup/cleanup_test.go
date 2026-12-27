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

package spoolcleanup

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/pSpool"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestLocalSpoolDelivery(t *testing.T) {
	end := process.NewEndSignal()
	failure := process.NewErrorSignal(process.ErrPipelineTerminalWithoutCause)
	abort := process.NewAbortSignal(process.ErrPipelineStopped)
	recursive := Policy{PreservePrefix: true}
	for _, tc := range []struct {
		name                string
		signals             []process.PipelineSignal
		keepEnd, keepPrefix bool
	}{
		{"no locals", nil, true, true},
		{"all ended", []process.PipelineSignal{end, end}, true, true},
		{"fatal first", []process.PipelineSignal{failure, end}, false, true},
		{"aborted last", []process.PipelineSignal{end, abort}, false, true},
		{"missing first", []process.PipelineSignal{{}, failure, end}, false, false},
		{"missing last", []process.PipelineSignal{failure, end, {}}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var d Delivery
			for _, s := range tc.signals {
				d.Record(s, s.IsTerminal())
			}
			require.Equal(t, tc.keepEnd, recursive.keepQueued(process.EventEnd, d, nil))
			require.Equal(t, tc.keepPrefix, recursive.keepQueued(process.EventError, d, nil))
			require.False(t, recursive.keepQueued(process.EventAbort, d, nil))
			require.False(t, Policy{Accounted: true}.keepQueued(process.EventError, d, nil))
		})
	}
}

// Publication to a shared edge may report End before the last sender
// publishes its error. Look again if the other deliveries failed and none
// recorded a specific cause during this sender's pass.
func TestLocalSpoolLateSibling(t *testing.T) {
	reg := process.NewPipelineEdge(1, 2)
	var d Delivery
	end := process.NewEndSignal()
	d.Record(reg.PublishTerminal(end))
	d.Record(process.PipelineSignal{}, false)
	cause := moerr.NewCheckRecursiveLevel(context.Background())
	reg.PublishTerminal(process.NewErrorSignal(cause))
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	sp := pSpool.InitMyPipelineSpool(mp, 1)
	require.Nil(t, Policy{}.Finish(sp, nil, end, d, reg, nil))
	got, err := sp.ReceiveBatch(0)
	require.Nil(t, got)
	require.ErrorIs(t, err, cause)
}
