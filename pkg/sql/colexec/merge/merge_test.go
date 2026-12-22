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
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestMergePreservesQueryTerminalOverLateEdgeFailure(t *testing.T) {
	for _, test := range []struct {
		name         string
		buildContext func(*process.Process) (context.Context, func())
		wantErr      error
	}{
		{
			name: "query cancellation",
			buildContext: func(proc *process.Process) (context.Context, func()) {
				queryCtx := proc.Base.GetContextBase().BuildQueryCtx(proc.GetTopContext())
				_, cancel := process.GetQueryCtxFromProc(proc)
				return queryCtx, cancel
			},
			wantErr: context.Canceled,
		},
		{
			name: "query deadline",
			buildContext: func(proc *process.Process) (context.Context, func()) {
				parentCtx, cancel := context.WithDeadline(proc.GetTopContext(), time.Now().Add(-time.Second))
				return proc.Base.GetContextBase().BuildQueryCtx(parentCtx), cancel
			},
			wantErr: context.DeadlineExceeded,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			queryCtx, cancelQuery := test.buildContext(proc)
			proc.BuildPipelineContext(queryCtx)
			t.Cleanup(func() {
				proc.Cancel(nil)
				cancelQuery()
			})

			edge := process.NewPipelineEdge(1, 1)
			proc.Reg.MergeReceivers = []*process.WaitRegister{edge}
			merge := NewArgument()
			t.Cleanup(merge.Release)
			if err := merge.Prepare(proc); err != nil {
				t.Fatalf("Prepare returned error: %v", err)
			}

			edge.Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, nil)
			cancelQuery()
			duplicateErr := moerr.NewDuplicateEntryNoCtx("6", "primary")
			if edge.SendError(duplicateErr) {
				t.Fatal("late error signal unexpectedly fit behind buffered data")
			}

			for attempt := 0; attempt < 2; attempt++ {
				result, err := merge.Call(proc)
				if err != nil {
					if !errors.Is(err, test.wantErr) {
						t.Fatalf("query terminal was replaced by late edge failure: got %v, want %v", err, test.wantErr)
					}
					return
				}
				if result.Batch == nil {
					t.Fatalf("merge stopped without query terminal on attempt %d", attempt)
				}
			}
			t.Fatal("merge returned buffered data without reporting the query terminal")
		})
	}
}

// A CTE reader that stopped early, such as below a LIMIT, must receive until
// the CTE's step ends, however long that takes; otherwise the step blocks for
// good. After a failure, for other readers and for a killed query, Reset gives
// up after the cleanup timeout as before.
func TestMergeResetWaitsForSinkEnd(t *testing.T) {
	oldTimeout, oldInterval := process.PipelineCleanupWaitTimeout, sinkEndCheckInterval
	process.PipelineCleanupWaitTimeout, sinkEndCheckInterval = 10*time.Millisecond, 10*time.Millisecond
	defer func() { process.PipelineCleanupWaitTimeout, sinkEndCheckInterval = oldTimeout, oldInterval }()

	for _, test := range []struct {
		name     string
		sinkScan bool
		failed   bool
		kill     bool
		waits    bool
	}{
		{name: "sink scan after a normal stop", sinkScan: true, waits: true},
		{name: "sink scan after a failure", sinkScan: true, failed: true},
		{name: "other reader", sinkScan: false},
		{name: "killed query", sinkScan: true, kill: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			queryCtx := proc.Base.GetContextBase().BuildQueryCtx(proc.GetTopContext())
			_, cancelQuery := process.GetQueryCtxFromProc(proc)
			proc.BuildPipelineContext(queryCtx)
			defer cancelQuery()
			edge := process.NewPipelineEdge(1, 0)
			proc.Reg.MergeReceivers = []*process.WaitRegister{edge}
			merge := NewArgument().WithSinkScan(test.sinkScan)
			defer merge.Release()
			require.NoError(t, merge.Prepare(proc))
			// Pipeline.Cleanup cancels the pipeline before Reset.
			proc.Cancel(process.ErrPipelineStopped)

			done := make(chan struct{})
			go func() {
				defer close(done)
				merge.Reset(proc, test.failed, nil)
			}()
			if test.kill {
				time.Sleep(50 * time.Millisecond)
				cancelQuery()
			}
			if !test.waits {
				select {
				case <-done:
				case <-time.After(20 * time.Second):
					t.Fatal("Reset did not give up")
				}
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			// The step sends for longer than the cleanup timeout and several
			// check intervals.
			for range 5 {
				time.Sleep(30 * time.Millisecond)
				require.True(t, edge.SendDataDirect(ctx, batch.NewWithSize(0), proc.Mp()))
			}
			select {
			case <-done:
				t.Fatal("Reset returned before the step ended")
			default:
			}
			edge.SendEnd()
			select {
			case <-done:
			case <-time.After(20 * time.Second):
				t.Fatal("Reset did not return after the step ended")
			}
			require.Empty(t, edge.Ch2)
		})
	}
}
