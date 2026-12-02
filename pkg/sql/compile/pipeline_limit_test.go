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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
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
	testBackpressuredPublishedView(t, nil, false)
}

func TestPublishedViewStopsBackpressuredProducerOnFailure(t *testing.T) {
	t.Run("consumer error", func(t *testing.T) {
		testBackpressuredPublishedView(t, errors.New("consumer expression failure"), false)
	})
	t.Run("query cancelled", func(t *testing.T) {
		testBackpressuredPublishedView(t, context.Canceled, true)
	})
}

func testBackpressuredPublishedView(t *testing.T, wantErr error, cancelQuery bool) {
	t.Helper()
	proc := testutil.NewProcess(t)
	defer proc.Free()
	request, cancel := context.WithCancel(context.Background())
	defer cancel()
	query := proc.Base.GetContextBase().BuildQueryCtx(request)
	proc.BuildPipelineContext(query)
	defer proc.Cancel(nil)
	source := batch.NewWithSize(1)
	defer source.Clean(proc.Mp())
	source.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	require.NoError(t, vector.AppendFixedList(source.Vecs[0], []int64{11, 12}, nil, proc.Mp()))
	source.SetRowCount(2)
	baseline := proc.Mp().AllocatedBytes()
	producer := &limitPipelineSource{MockOperator: colexec.NewMockOperator(), data: source}
	// Compile the protected stream through the same SINK_SCAN branch as a
	// query. Replace only the source with a deterministic unbounded fixture.
	typ := plan.Type{Id: int32(types.T_int64)}
	slot := &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	q := &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{2, 3}, Nodes: []*plan.Node{
		{NodeType: plan.Node_VALUE_SCAN},
		{NodeType: plan.Node_PROJECT, Children: []int32{0}, ProjectList: []*plan.Expr{slot}},
		{NodeType: plan.Node_SINK, Children: []int32{1}, ProjectList: []*plan.Expr{slot}, ExtraOptions: plan2.PublishedViewStreamOption},
		{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}, ExtraOptions: plan2.PublishedViewStreamOption},
	}}
	wire, err := plan2.ValidatePublishedViewStreams(proc.Ctx, q, []plan2.PublishedViewBindingRequirement{
		{Parent: -1, Node: -1, Step: 0, Consumer: 3, Kind: catalog.SystemViewRel, Output: []plan.Type{typ}},
	})
	require.NoError(t, err)
	c := &Compile{proc: proc, counterSet: new(perfcounter.CounterSet), publishedView: &publishedViewExecution{streams: wire}}
	c.initAnalyzeModule(q)
	defer c.anal.release()
	scopes, err := c.compilePlanScope(1, 3, q.Nodes)
	require.NoError(t, err)
	defer ReleaseScopes(scopes)
	require.Len(t, scopes, 1)
	parent := scopes[0]
	require.Len(t, parent.PreScopes, 1)
	receive := parent.RootOp.(*merge.Merge)
	send := parent.PreScopes[0].RootOp.(*connector.Connector)
	send.GetChildren(0).Release()
	send.SetChild(producer, 0)
	edge := parent.Proc.Reg.MergeReceivers[0]
	one := limit.NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1))
	one.AppendChild(receive)
	sink := &limitPipelineSink{MockOperator: colexec.NewMockOperator(), edge: edge}
	if wantErr != nil {
		sink.onFull = func() error {
			if cancelQuery {
				cancel()
			}
			return wantErr
		}
	}
	sink.AppendChild(one)
	parent.RootOp = sink
	c.scopes = scopes
	c.InitPipelineContextToExecuteQuery()
	defer c.closePipelineSpoolsAfterReadersStopped()
	done := make(chan error, 1)
	go func() { done <- parent.MergeRun(c) }()
	select {
	case err := <-done:
		if wantErr == nil {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, wantErr)
		}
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
		require.Equal(t, []int64{11}, sink.values)
		require.NoError(t, query.Err(), "successful LIMIT only stops the pipeline")
		require.NoError(t, edge.Err())
	} else {
		require.Empty(t, sink.values)
		if cancelQuery {
			require.ErrorIs(t, query.Err(), context.Canceled)
		}
	}
	c.closePipelineSpoolsAfterReadersStopped()
	require.Empty(t, edge.Ch2)
	require.Equal(t, baseline, proc.Mp().AllocatedBytes())
}
