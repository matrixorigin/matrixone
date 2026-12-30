// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type limitPipelineSource struct {
	*colexec.MockOperator
	data  *batch.Batch
	calls int
}

func (s *limitPipelineSource) Call(proc *process.Process) (vm.CallResult, error) {
	r := vm.NewCallResult()
	if proc.Ctx.Err() != nil {
		r.Status = vm.ExecStop
		return r, nil
	}
	s.calls++
	r.Batch = s.data
	return r, nil
}

type limitPipelineSink struct {
	*colexec.MockOperator
	edge        *process.WaitRegister
	onFull      func() error
	reachedFull bool
	values      []int64
}

func (s *limitPipelineSink) Call(proc *process.Process) (vm.CallResult, error) {
	// 4.2 checks edge capacity before pulling the next input. Observe the
	// stable full queue rather than waiting for a forbidden second pull.
	for len(s.edge.Ch2) < cap(s.edge.Ch2) {
		select {
		case <-proc.Ctx.Done():
			return vm.CancelResult, proc.Ctx.Err()
		default:
			runtime.Gosched()
		}
	}
	s.reachedFull = true
	if s.onFull != nil {
		return vm.CancelResult, s.onFull()
	}
	r, err := s.GetChildren(0).Call(proc)
	if err == nil && r.Batch != nil {
		s.values = append(s.values, vector.MustFixedColNoTypeCheck[int64](r.Batch.Vecs[0])[:r.Batch.RowCount()]...)
	}
	return r, err
}

func TestRealLimitStopsBackpressuredProducerAndRetiresAttempt(t *testing.T) {
	testBackpressuredPublishedView(t, 1, nil, false)
}

func TestPublishedViewStopsBackpressuredProducerOnFailure(t *testing.T) {
	t.Run("consumer error", func(t *testing.T) {
		testBackpressuredPublishedView(t, 1, errors.New("consumer expression failure"), false)
	})
	t.Run("query cancelled", func(t *testing.T) {
		testBackpressuredPublishedView(t, 1, context.Canceled, true)
	})
}

func TestPublishedViewReusedMergeStopsBackpressuredProducer(t *testing.T) {
	t.Run("reordered output with limit", func(t *testing.T) {
		testBackpressuredPublishedView(t, 2, nil, false)
	})
	t.Run("consumer error", func(t *testing.T) {
		testBackpressuredPublishedView(t, 3, errors.New("consumer expression failure"), false)
	})
	t.Run("query cancelled", func(t *testing.T) {
		testBackpressuredPublishedView(t, 3, context.Canceled, true)
	})
}

func testBackpressuredPublishedView(t *testing.T, depth int, wantErr error, cancelQuery bool) {
	t.Helper()
	proc := testutil.NewProcess(t)
	defer proc.Free()
	source := batch.NewWithSize(2)
	defer source.Clean(proc.Mp())
	source.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	require.NoError(t, vector.AppendFixedList(source.Vecs[0], []int64{11, 12}, nil, proc.Mp()))
	source.Vecs[1] = vector.NewVec(types.T_int64.ToType())
	require.NoError(t, vector.AppendFixedList(source.Vecs[1], []int64{21, 22}, nil, proc.Mp()))
	source.SetRowCount(2)
	baseline := proc.Mp().AllocatedBytes()
	producer := &limitPipelineSource{MockOperator: colexec.NewMockOperator(), data: source}
	// Compile the protected stream through the same SINK_SCAN branch as a
	// query. Replace only the source with a deterministic unbounded fixture.
	q, reqs := nestedPublishedViewPlan(depth)
	wire, err := plan2.ValidatePublishedViewStreams(proc.Ctx, q, reqs)
	require.NoError(t, err)
	c := &Compile{proc: proc, counterSet: new(perfcounter.CounterSet), publishedView: &publishedViewExecution{streams: wire}}
	c.initAnalyzeModule(q)
	defer c.anal.release()
	scopes, err := c.compilePlanScope(int32(depth), q.Steps[depth], q.Nodes)
	require.NoError(t, err)
	defer ReleaseScopes(scopes)
	require.Len(t, scopes, 1)
	parent := scopes[0]
	require.Len(t, parent.PreScopes, 1)
	producerScope := parent.PreScopes[0]
	require.Empty(t, producerScope.PreScopes)
	send := producerScope.RootOp.(*connector.Connector)
	send.GetChildren(0).Release()
	send.SetChild(producer, 0)
	edge := parent.Proc.Reg.MergeReceivers[0]
	one := limit.NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1))
	one.AppendChild(parent.RootOp)
	sink := &limitPipelineSink{MockOperator: colexec.NewMockOperator(), edge: edge}
	sink.AppendChild(one)
	parent.RootOp = sink
	c.scopes = scopes
	c.InitPipelineContextToExecuteQuery()
	query, cancel := process.GetQueryCtxFromProc(proc)
	defer cancel()
	defer proc.Cancel(nil)
	defer c.closePipelineSpoolsAfterReadersStopped()
	var queryErr, consumerErr, producerErr error
	if cancelQuery {
		sink.onFull = func() error {
			cancel()
			// Capture propagation before MergeRun tears down the pipelines.
			queryErr = query.Err()
			consumerErr = parent.Proc.Ctx.Err()
			producerErr = producerScope.Proc.Ctx.Err()
			return consumerErr
		}
	} else if wantErr != nil {
		sink.onFull = func() error { return wantErr }
	}
	done := make(chan error, 1)
	go func() { done <- parent.MergeRun(c) }()
	var runErr error
	select {
	case runErr = <-done:
	case <-time.After(2 * time.Second):
		parent.Proc.Cancel(context.Canceled)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("LIMIT graph did not join after fixture cancellation")
		}
		t.Fatal("stream required extra cancellation to join")
	}
	require.True(t, sink.reachedFull)
	require.GreaterOrEqual(t, producer.calls, 1)
	if wantErr == nil {
		require.NoError(t, runErr)
		want := int64(11)
		if depth%2 == 0 {
			want = 21
		}
		require.Equal(t, []int64{want}, sink.values)
		require.NoError(t, query.Err(), "successful LIMIT only stops the pipeline")
		require.NoError(t, edge.Err())
	} else {
		require.Empty(t, sink.values)
		if cancelQuery {
			require.ErrorIs(t, queryErr, context.Canceled, "the executing query was cancelled")
			require.ErrorIs(t, consumerErr, context.Canceled, "query cancellation reached the consumer")
			require.ErrorIs(t, producerErr, context.Canceled, "query cancellation reached the backpressured producer")
		}
		require.ErrorIs(t, runErr, wantErr)
	}
	c.closePipelineSpoolsAfterReadersStopped()
	require.Empty(t, edge.Ch2)
	require.Equal(t, baseline, proc.Mp().AllocatedBytes())
}
