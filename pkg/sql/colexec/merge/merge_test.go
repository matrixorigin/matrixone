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

// A CTE reader that stopped early, such as below a LIMIT, must receive from a
// CTE step that keeps sending, however long that takes; otherwise the step
// blocks for good. Everything else gets main's wait, counted from the stop: a
// step that sends nothing, every input after a failure, every other reader, and
// a reader whose query was killed or failed in another pipeline.
func TestMergeResetWaitsForSinkEnd(t *testing.T) {
	oldTimeout, oldInterval := process.PipelineCleanupWaitTimeout, sinkEndCheckInterval
	defer func() { process.PipelineCleanupWaitTimeout, sinkEndCheckInterval = oldTimeout, oldInterval }()
	sinkEndCheckInterval = 10 * time.Millisecond

	for _, test := range []struct {
		name     string
		timeout  time.Duration
		sinkScan bool
		failed   bool
		sends    bool   // the step sends every 30 ms for 10 times the timeout
		event    string // "kill" the query or "fail" another pipeline after 50 ms
		waits    bool   // Reset receives until the step ends
	}{
		{name: "sink scan, step keeps sending", timeout: 600 * time.Millisecond, sinkScan: true, sends: true, waits: true},
		{name: "sink scan, silent step", timeout: 100 * time.Millisecond, sinkScan: true},
		{name: "sink scan after a failure", timeout: 100 * time.Millisecond, sinkScan: true, failed: true, sends: true},
		{name: "other reader", timeout: 100 * time.Millisecond, sends: true},
		{name: "killed query", timeout: 300 * time.Millisecond, sinkScan: true, sends: true, event: "kill"},
		{name: "another pipeline failed", timeout: 300 * time.Millisecond, sinkScan: true, sends: true, event: "fail"},
	} {
		t.Run(test.name, func(t *testing.T) {
			process.PipelineCleanupWaitTimeout = test.timeout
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

			start := time.Now()
			done := make(chan time.Duration, 1)
			go func() {
				merge.Reset(proc, test.failed, nil)
				done <- time.Since(start)
			}()
			switch test.event {
			case "kill":
				time.AfterFunc(50*time.Millisecond, cancelQuery)
			case "fail":
				time.AfterFunc(50*time.Millisecond, proc.Base.GetContextBase().MarkFailed)
			}

			if !test.sends {
				select {
				case took := <-done:
					require.GreaterOrEqual(t, took, test.timeout)
				case <-time.After(20 * time.Second):
					t.Fatal("Reset did not give up a silent step")
				}
				return
			}

			// Send for 10 times the timeout. A reader that waits receives it
			// all; one that gives up leaves the edge full and the send fails.
			send := func() bool {
				ctx, cancel := context.WithTimeout(context.Background(), 2*test.timeout)
				defer cancel()
				return edge.SendDataDirect(ctx, batch.NewWithSize(0), proc.Mp())
			}
			sent := true
			for range 10 * int(test.timeout/(30*time.Millisecond)) {
				time.Sleep(30 * time.Millisecond)
				if !send() {
					sent = false
					break
				}
			}
			if !test.waits {
				require.False(t, sent, "nobody should receive after Reset gave up")
				took := <-done
				// main's wait, counted from the stop
				require.GreaterOrEqual(t, took, test.timeout)
				require.Less(t, took, 5*test.timeout)
				return
			}
			require.True(t, sent)
			select {
			case <-done:
				t.Fatal("Reset returned while the step was still sending")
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
