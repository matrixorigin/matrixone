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

package hashbuild

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	sqlutil "github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	Rows = 10 // default rows
)

func runtimeFilterPlanType(typ types.Type) *plan.Type {
	return &plan.Type{
		Id:    int32(typ.Oid),
		Width: typ.Width,
		Scale: typ.Scale,
	}
}

func rawRuntimeFilterSpec(tag, upperLimit int32, typ types.Type) *plan.RuntimeFilterSpec {
	return &plan.RuntimeFilterSpec{
		Tag:         tag,
		UpperLimit:  upperLimit,
		BuildExpr:   newExpr(0, typ),
		KeyEncoding: plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
		ProbeType:   runtimeFilterPlanType(typ),
	}
}

// add unit tests for cases
type buildTestCase struct {
	arg   *HashBuild
	marg  *merge.Merge
	types []types.Type
	proc  *process.Process
}

func makeTestCases(t *testing.T) []buildTestCase {
	return []buildTestCase{
		newTestCase(t, []types.Type{types.T_int8.ToType()},
			[]*plan.Expr{
				newExpr(0, types.T_int8.ToType()),
			}),
	}
}

func TestString(t *testing.T) {
	var buf bytes.Buffer
	arg := &HashBuild{}
	arg.String(&buf)
	require.Equal(t, "hash_build: hash build ", buf.String())
}

func TestBuild(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		err := tc.marg.Prepare(tc.proc)
		require.NoError(t, err)
		err = tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		tc.arg.SetChildren([]vm.Operator{tc.marg})
		tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(newBatch(tc.types, tc.proc, Rows), nil, tc.proc.Mp())
		tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, tc.proc.Mp())
		tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
		ok, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		require.Equal(t, true, ok.Status == vm.ExecStop)

		tc.arg.Reset(tc.proc, false, nil)
		tc.marg.Reset(tc.proc, false, nil)
		tc.proc.GetMessageBoard().Reset()

		err = tc.marg.Prepare(tc.proc)
		require.NoError(t, err)
		err = tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(newBatch(tc.types, tc.proc, Rows), nil, tc.proc.Mp())
		tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, tc.proc.Mp())
		tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())

		ok, err = vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		require.Equal(t, true, ok.Status == vm.ExecStop)

		tc.arg.Free(tc.proc, false, nil)
		tc.marg.Reset(tc.proc, false, nil)
		tc.proc.GetMessageBoard().Reset()
	}
}

func TestHashBuildRepeatedResetFinalizesRuntimeFilterOnce(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int32.ToType()},
		[]*plan.Expr{newExpr(0, types.T_int32.ToType())})
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{
		Tag: tc.arg.JoinMapTag + 6000,
	}
	buildErr := errors.New("build failed before Call")

	tc.arg.Reset(tc.proc, true, buildErr)
	tc.arg.Reset(tc.proc, true, buildErr)
	receiver := message.NewMessageReceiver(
		[]int32{tc.arg.RuntimeFilterSpec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard(),
	)
	runtimeFilters, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, runtimeFilters, 1,
		"Reset-owned finalization must be idempotent within one generation")
	runtimeFilter, ok := runtimeFilters[0].(message.RuntimeFilterMessage)
	require.True(t, ok)
	require.Equal(t, int32(message.RuntimeFilter_PASS), runtimeFilter.Typ)

	tc.arg.Free(tc.proc, true, buildErr)
	tc.proc.GetMessageBoard().Reset()
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestBroadcastBudgetFailurePublishesTerminalAndCleansBudget(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int32.ToType()}, []*plan.Expr{newExpr(0, types.T_int32.ToType())})
	tc.arg.NeedBatches = true
	tc.arg.SpillThreshold = 1
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: 110, UseMembershipFilter: true, Expr: tc.arg.Conditions[0]}
	budget := installTestProcessExecutionResourceBudget(t, tc.arg, tc.proc)
	account := tc.arg.ctr.hashmapBuilder.mapAllocationAccount
	require.NotNil(t, account)
	var buildErr error
	defer func() { tc.arg.Free(tc.proc, true, buildErr) }()
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))

	// Cross the soft spill threshold while the first batch still fits. The
	// single-consumer broadcast must stay resident until hard admission fails.
	first := newBatch(tc.types, tc.proc, 64)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(first, nil, tc.proc.Mp())

	// testutil's process limit is 1 MiB. The build input itself belongs to the
	// upstream operator; adopting a copy larger than that must fail before the
	// HashBuild starts an unbounded retained allocation.
	bat := newBatch(tc.types, tc.proc, 300_000)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(bat, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())

	// Merge owns both direct inputs. Drain the receiver even on a fatal assertion.
	defer func() {
		tc.arg.Reset(tc.proc, true, buildErr)
		tc.marg.Reset(tc.proc, true, buildErr)
		assert.Zero(t, account.Snapshot().Used)
		assert.Zero(t, budget.Used())
		assert.Zero(t, budget.SpillDiskUsed())
		assert.Zero(t, budget.SpillFDUsed())
	}()

	_, buildErr = vm.Exec(tc.arg, tc.proc)
	require.Zero(t, tc.arg.OpAnalyzer.GetOpStats().ExtraStats["HashBuildSpillStarts"])
	require.Nil(t, tc.arg.ctr.spillBundle)
	require.Error(t, buildErr)
	require.True(t, moerr.IsMoErrCode(buildErr, moerr.ErrOOM))
	require.Contains(t, buildErr.Error(), "hash build memory budget exceeded")
	require.Contains(t, buildErr.Error(), "requested=")
	require.Contains(t, buildErr.Error(), "processLimitationSize")
	require.NotErrorIs(t, buildErr, process.ErrExecutionResourceAdmission)

	ctx, cancel := context.WithTimeoutCause(tc.proc.Ctx, 5*time.Second, context.DeadlineExceeded)
	defer cancel()
	terminal, receiveErr := message.ReceiveJoinMapResult(
		tc.arg.JoinMapTag, false, 0, tc.proc.GetMessageBoard(), ctx)
	require.NoError(t, receiveErr)
	require.True(t, terminal.IsBuildError())
	require.Equal(t, buildErr.Error(), terminal.BuildError().AsMoErr().Error())
	receiver := message.NewMessageReceiver([]int32{110}, message.AddrBroadCastOnCurrentCN(), tc.proc.GetMessageBoard())
	msgs, _, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	filter := msgs[0].(message.RuntimeFilterMessage)
	require.EqualValues(t, message.RuntimeFilter_PASS, filter.Typ)
	require.NotNil(t, filter.BuildError)
	require.Equal(t, moerr.ErrOOM, filter.BuildError.ErrorCode())
	require.EqualError(t, filter.BuildError.AsError(), buildErr.Error())
}

func TestHashBuildPrepareConvertsTerminalBudgetAdmission(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.SetMessageBoard(message.NewMessageBoard())
	proc.Base.Lim.Size = 1024
	literal := plan.NewLiteralExpr(
		plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen},
		&plan.Literal{Value: &plan.Literal_Sval{Sval: strings.Repeat("x", 64<<10)}},
	)
	arg := &HashBuild{
		NeedHashMap: true,
		Conditions:  []*plan.Expr{literal},
		JoinMapTag:  1,
		OperatorBase: vm.OperatorBase{OperatorInfo: vm.OperatorInfo{
			Idx: 0,
		}},
	}
	installTestProcessExecutionResourceBudget(t, arg, proc)
	var prepareErr error
	t.Cleanup(func() {
		arg.Free(proc, true, prepareErr)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	prepareErr = arg.Prepare(proc)
	require.Error(t, prepareErr)
	require.True(t, moerr.IsMoErrCode(prepareErr, moerr.ErrOOM), prepareErr)
	require.Contains(t, prepareErr.Error(), "hash build memory budget exceeded")
	require.Contains(t, prepareErr.Error(), "processLimitationSize")
	require.NotErrorIs(t, prepareErr, process.ErrExecutionResourceAdmission)
	require.NotContains(t, prepareErr.Error(), process.ErrExecutionResourceAdmission.Error())

	budget, budgetErr := proc.GetExecutionResourceBudget()
	require.NoError(t, budgetErr)
	require.Zero(t, budget.Used())
}

func TestHashBuildWithoutMapStillBudgetsRetainedBatches(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int32.ToType()}, nil)
	installTestProcessExecutionResourceBudget(t, tc.arg, tc.proc)
	tc.arg.NeedHashMap = false
	tc.arg.NeedBatches = true
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))

	bat := newBatch(tc.types, tc.proc, 300_000)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(bat, nil, tc.proc.Mp())
	_, err := vm.Exec(tc.arg, tc.proc)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrOOM))
	require.Contains(t, err.Error(), "hash build memory budget exceeded")
	require.NotErrorIs(t, err, process.ErrExecutionResourceAdmission)
	tc.arg.Free(tc.proc, true, err)
	bat.Clean(tc.proc.Mp())
	budget, budgetErr := tc.proc.GetExecutionResourceBudget()
	require.NoError(t, budgetErr)
	require.Zero(t, budget.Used())
}

func TestShuffleWithoutMapRejectsMissingRuntimeFilter(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int32.ToType()}, nil)
	tc.arg.IsShuffle = true
	tc.arg.NeedHashMap = false
	require.Error(t, tc.arg.Prepare(tc.proc))
	tc.arg.Free(tc.proc, true, nil)
}

func BenchmarkBuild(b *testing.B) {
	tc := newTestCase(b, []types.Type{types.T_int8.ToType()},
		[]*plan.Expr{newExpr(0, types.T_int8.ToType())})
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	b.Cleanup(func() {
		tc.arg.Free(tc.proc, false, nil)
		tc.marg.Free(tc.proc, false, nil)
		require.Zero(b, tc.proc.Mp().CurrNB())
		require.Zero(b, tc.proc.Mp().OnHeapCurrNB())
	})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		func() {
			defer func() {
				tc.arg.Reset(tc.proc, false, nil)
				tc.marg.Reset(tc.proc, false, nil)
				tc.proc.GetMessageBoard().Reset()
				require.Zero(b, tc.proc.Mp().CurrNB())
				require.Zero(b, tc.proc.Mp().OnHeapCurrNB())
			}()
			require.NoError(b, tc.marg.Prepare(tc.proc))
			require.NoError(b, tc.arg.Prepare(tc.proc))
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(newBatch(tc.types, tc.proc, Rows), nil, tc.proc.Mp())
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, tc.proc.Mp())
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
			result, err := vm.Exec(tc.arg, tc.proc)
			require.NoError(b, err)
			require.Equal(b, vm.ExecStop, result.Status)
			require.Nil(b, result.Batch)
		}()
	}
}

func newExpr(pos int32, typ types.Type) *plan.Expr {
	return plan.NewColExpr(plan.Type{Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale}, 0, pos, "")
}

func newTestCase(t testing.TB, ts []types.Type, cs []*plan.Expr) buildTestCase {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := testutil.NewProcessWithMPool(t, "", mp)
	proc.SetMessageBoard(message.NewMessageBoard())
	proc.Reg.MergeReceivers = make([]*process.WaitRegister, 1)
	proc.Reg.MergeReceivers[0] = &process.WaitRegister{
		Ch2: make(chan process.PipelineSignal, 10),
	}
	arg := &HashBuild{
		JoinMapTag:    1,
		JoinMapRefCnt: 1,
		Conditions:    cs,
		NeedHashMap:   true,
	}
	installTestHashBuildAllocation(t, arg)
	return buildTestCase{
		types: ts,
		proc:  proc,
		arg:   arg,
		marg:  &merge.Merge{},
	}
}

func TestHashBuildPrepareDropsPriorGenerationSpillFileService(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	prior, err := proc.GetSpillFileService()
	require.NoError(t, err)

	arg := &HashBuild{NeedHashMap: false}
	installTestHashBuildAllocation(t, arg)
	arg.ctr.spillFS = prior
	require.NoError(t, arg.Prepare(proc))
	require.Nil(t, arg.ctr.spillFS, "a reused operator must not retain the prior Process service")

	current, err := arg.ctr.getSpillFS(proc)
	require.NoError(t, err)
	require.NotSame(t, prior, current, "the current generation must resolve its own borrowed wrapper")
	arg.Free(proc, false, nil)
	require.Nil(t, arg.ctr.spillFS)
}

// Create a batch with the requested types and no NULL values.
func newBatch(ts []types.Type, proc *process.Process, rows int64) *batch.Batch {
	return testutil.NewBatch(ts, false, int(rows), proc.Mp())
}

func TestHashBuildTypeName(t *testing.T) {
	arg := NewArgument()
	require.Equal(t, "hash_build", arg.TypeName())
	arg.Release()
}

func TestHashBuildOpType(t *testing.T) {
	arg := NewArgument()
	require.Equal(t, vm.HashBuild, arg.OpType())
	arg.Release()
}

func TestHashBuildReleaseAndReuse(t *testing.T) {
	arg := NewArgument()
	arg.JoinMapTag = 100
	arg.Release()

	arg2 := NewArgument()
	require.Equal(t, int32(0), arg2.JoinMapTag)
	arg2.Release()
}

func TestHashBuildWithRuntimeFilter(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.SetMessageBoard(message.NewMessageBoard())
	proc.Reg.MergeReceivers = make([]*process.WaitRegister, 1)
	proc.Reg.MergeReceivers[0] = &process.WaitRegister{
		Ch2: make(chan process.PipelineSignal, 10),
	}

	arg := &HashBuild{
		JoinMapTag:    1,
		JoinMapRefCnt: 1,
		Conditions: []*plan.Expr{
			newExpr(0, types.T_int32.ToType()),
		},
		NeedHashMap: true,
		RuntimeFilterSpec: &plan.RuntimeFilterSpec{
			Tag: 1,
		},
	}
	installTestHashBuildAllocation(t, arg)

	err := arg.Prepare(proc)
	require.NoError(t, err)

	bat := testutil.NewBatch([]types.Type{types.T_int32.ToType()}, false, 10, proc.Mp())
	proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(bat, nil, proc.Mp())
	proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, proc.Mp())
	proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, proc.Mp())

	marg := &merge.Merge{}
	err = marg.Prepare(proc)
	require.NoError(t, err)
	arg.SetChildren([]vm.Operator{marg})

	ok, err := vm.Exec(arg, proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, ok.Status)

	arg.Free(proc, false, nil)
	proc.Free()
}

func TestHashBuildFloatRuntimeFilterFallsBackToPass(t *testing.T) {
	buildType := types.T_float32.ToType()
	buildType.Width = 5
	buildType.Scale = 2

	tc := newTestCase(
		t, []types.Type{buildType},
		[]*plan.Expr{newExpr(0, buildType)},
	)
	defer func() {
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.GetMessageBoard().Reset()
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	}()
	spec := &plan.RuntimeFilterSpec{
		Tag:         101,
		UpperLimit:  100,
		BuildExpr:   newExpr(0, buildType),
		KeyEncoding: plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_FLOAT_ZERO_CLOSED_V1,
		ProbeType:   runtimeFilterPlanType(buildType),
	}
	tc.arg.RuntimeFilterSpec = spec
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))

	build := batch.NewWithSize(1)
	build.Vecs[0] = vector.NewVec(buildType, tc.proc.Mp())
	require.NoError(t, vector.AppendFixed(build.Vecs[0], float32(1.234), false, tc.proc.Mp()))
	require.NoError(t, vector.AppendFixed(build.Vecs[0], float32(1.23), false, tc.proc.Mp()))
	build.SetRowCount(2)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(build, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())

	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)

	receiver := message.NewMessageReceiver(
		[]int32{spec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard(),
	)
	msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, msgs, 1)
	runtimeFilter, ok := msgs[0].(message.RuntimeFilterMessage)
	require.True(t, ok)
	require.Equal(t, int32(message.RuntimeFilter_PASS), runtimeFilter.Typ)
	require.Zero(t, runtimeFilter.Card)
	require.Empty(t, runtimeFilter.Data)
	require.False(t, tc.arg.ctr.runtimeFilterIn)

	joinResult, err := message.ReceiveJoinMapResult(
		tc.arg.JoinMapTag,
		false,
		0,
		tc.proc.GetMessageBoard(),
		tc.proc.Ctx,
	)
	require.NoError(t, err)
	require.True(t, joinResult.IsSuccess())
	joinMap := joinResult.JoinMap()
	require.NotNil(t, joinMap)
	require.Equal(t, uint64(1), joinMap.GetGroupCount(),
		"SQL-equal build values must still form one resident hash key")
	require.False(t, joinMap.PushedRuntimeFilterIn())
	joinMap.Free()
	require.Nil(t, tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs)
}

func TestHashBuildOptionalRuntimeFilterCollectionFallsBackToJoinMap(
	t *testing.T,
) {
	typ := types.T_int32.ToType()
	tc := newTestCase(
		t, []types.Type{typ},
		[]*plan.Expr{newExpr(0, typ)},
	)
	tc.arg.RuntimeFilterSpec = rawRuntimeFilterSpec(
		tc.arg.JoinMapTag+500, 100, typ)
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	const capBytes = uint64(64 << 20)
	aggregate := process.MustNewExecutionResourceBudget(capBytes, capBytes)
	generation, err := aggregate.OpenGeneration(1)
	require.NoError(t, err)
	installTestExecutionResourceBudget(t, tc.arg, generation)
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))

	providerCalls := 0
	forcedCollectionReject := false
	aggregate.SetAggregateCapProvider(func() (uint64, error) {
		providerCalls++
		// For one retained non-shuffle batch, admission #1 owns the copied
		// build batch and #2 is build auxiliary memory including the optional
		// UniqueJoinKeys payload. Reject only #2; the retry without that
		// payload must still build and publish the required JoinMap.
		if providerCalls == 2 {
			forcedCollectionReject = true
			return generation.Used(), nil
		}
		return capBytes, nil
	})

	input := newBatch([]types.Type{typ}, tc.proc, Rows)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(input, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	require.True(t, forcedCollectionReject)

	extra := tc.arg.OpAnalyzer.GetOpStats().ExtraStats
	require.Equal(t, int64(1),
		extra["HashBuildRuntimeFilterCollectionFallbacks"])
	require.True(t, tc.arg.ctr.runtimeFilterDone)
	require.False(t, tc.arg.ctr.runtimeFilterIn)

	receiver := message.NewMessageReceiver(
		[]int32{tc.arg.RuntimeFilterSpec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard(),
	)
	messages, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, messages, 1)
	runtimeFilter, ok := messages[0].(message.RuntimeFilterMessage)
	require.True(t, ok)
	require.Equal(t, int32(message.RuntimeFilter_PASS), runtimeFilter.Typ)
	require.Zero(t, runtimeFilter.Card)
	require.Empty(t, runtimeFilter.Data)

	joinResult, err := message.ReceiveJoinMapResult(
		tc.arg.JoinMapTag,
		false,
		0,
		tc.proc.GetMessageBoard(),
		tc.proc.Ctx,
	)
	require.NoError(t, err)
	require.True(t, joinResult.IsSuccess())
	joinMap := joinResult.JoinMap()
	require.NotNil(t, joinMap)
	require.False(t, joinMap.IsSpilled())
	require.Equal(t, int64(Rows), joinMap.GetRowCount())
	require.Greater(t, joinMap.GetGroupCount(), uint64(0))
	require.False(t, joinMap.PushedRuntimeFilterIn())
	joinMap.Free()
	require.Zero(t, generation.Used())

	tc.arg.Reset(tc.proc, false, nil)
	tc.arg.Free(tc.proc, false, nil)
	tc.marg.Reset(tc.proc, false, nil)
	generation.Close()
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestHashBuildClosedMapBudgetDoesNotRecordCollectionFallback(
	t *testing.T,
) {
	typ := types.T_int32.ToType()
	tc := newTestCase(
		t, []types.Type{typ},
		[]*plan.Expr{newExpr(0, typ)},
	)
	tc.arg.RuntimeFilterSpec = rawRuntimeFilterSpec(
		tc.arg.JoinMapTag+501, 100, typ)
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	const capBytes = uint64(64 << 20)
	aggregate := process.MustNewExecutionResourceBudget(capBytes, capBytes)
	generation, err := aggregate.OpenGeneration(1)
	require.NoError(t, err)
	installTestExecutionResourceBudget(t, tc.arg, generation)
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))

	providerCalls := 0
	forcedClosed := false
	aggregate.SetAggregateCapProvider(func() (uint64, error) {
		providerCalls++
		// Retained copy and optional aux admission succeed. Fail the initial
		// mandatory map admission with a lifecycle error; it must not enter the
		// optional-key rebuild path or increment its fallback metric.
		if providerCalls == 3 {
			forcedClosed = true
			return 0, &process.ExecutionResourceError{
				Kind: process.ExecutionResourceErrorClosed,
			}
		}
		return capBytes, nil
	})

	input := newBatch([]types.Type{typ}, tc.proc, Rows)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(input, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
	_, buildErr := vm.Exec(tc.arg, tc.proc)
	require.Error(t, buildErr)
	require.True(t, forcedClosed)
	var budgetErr *process.ExecutionResourceError
	require.ErrorAs(t, buildErr, &budgetErr)
	require.Equal(t, process.ExecutionResourceErrorClosed, budgetErr.Kind)
	require.Zero(t, tc.arg.OpAnalyzer.GetOpStats().ExtraStats["HashBuildRuntimeFilterCollectionFallbacks"])
	fallback, _ := tc.arg.ctr.hashmapBuilder.runtimeFilterFallbackState()
	require.False(t, fallback)

	tc.arg.Reset(tc.proc, true, buildErr)
	tc.arg.Free(tc.proc, true, buildErr)
	tc.marg.Reset(tc.proc, true, buildErr)
	require.Zero(t, generation.Used())
	generation.Close()
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestHashBuildRuntimeFilterFallbackStatsTriggerDiagnostics(t *testing.T) {
	for _, stat := range []string{
		"HashBuildRuntimeFilterCollectionFallbacks",
		"HashBuildRuntimeFilterBudgetFallbacks",
		"HashBuildRuntimeFilterAllocationFallbacks",
	} {
		t.Run(stat, func(t *testing.T) {
			require.True(t, hasHashBuildDiagnosticStats(
				map[string]int64{stat: 1}))
		})
	}
	require.False(t, hasHashBuildDiagnosticStats(nil))
}

func TestHashmapBuilderUniqueGrowthFailureAbandonsOptionalKeysInPlace(
	t *testing.T,
) {
	typ := types.T_int32.ToType()
	tc := newTestCase(
		t, []types.Type{typ},
		[]*plan.Expr{newExpr(0, typ)},
	)
	const capBytes = uint64(64 << 20)
	aggregate := process.MustNewExecutionResourceBudget(capBytes, capBytes)
	generation, err := aggregate.OpenGeneration(1)
	require.NoError(t, err)
	installTestExecutionResourceBudget(t, tc.arg, generation)
	require.NoError(t, tc.arg.Prepare(tc.proc))

	const uniqueGrowthRows = hashmap.UnitLimit * 2
	input := newBatch(
		[]types.Type{typ}, tc.proc, uniqueGrowthRows)
	require.NoError(t,
		tc.arg.ctr.hashmapBuilder.copyBuildBatch(input, tc.proc))
	tc.arg.ctr.hashmapBuilder.InputBatchRowCount = uniqueGrowthRows
	input.Clean(tc.proc.Mp())

	providerCalls := 0
	rejectCall := 0
	forcedUniqueGrowthReject := false
	aggregate.SetAggregateCapProvider(func() (uint64, error) {
		providerCalls++
		if rejectCall > 0 && providerCalls == rejectCall {
			forcedUniqueGrowthReject = true
			return generation.Used(), nil
		}
		return capBytes, nil
	})

	// HashOnPK preallocates the complete mandatory map before row insertion.
	// Calibrate those deterministic admissions without optional keys, then
	// reject the next admission in the equivalent build: growth overlap for
	// the second UnitLimit-sized UniqueJoinKeys append.
	require.NoError(t, tc.arg.ctr.hashmapBuilder.BuildHashmap(
		true, false, false, tc.proc))
	mandatoryCalls := providerCalls
	require.Greater(t, mandatoryCalls, 0)
	tc.arg.ctr.hashmapBuilder.FreeHashMapOnly(tc.proc)
	providerCalls = 0
	rejectCall = mandatoryCalls + 1

	require.NoError(t, tc.arg.ctr.hashmapBuilder.BuildHashmap(
		true, false, true, tc.proc))
	require.True(t, forcedUniqueGrowthReject)
	fallback, rebuildSafe :=
		tc.arg.ctr.hashmapBuilder.runtimeFilterFallbackState()
	require.True(t, fallback)
	require.True(t, rebuildSafe)
	require.Nil(t, tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs)
	require.Greater(t,
		tc.arg.ctr.hashmapBuilder.GetGroupCount(), uint64(0))

	tc.arg.Free(tc.proc, false, nil)
	generation.Close()
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestHashmapBuilderRuntimeFilterLimitAbandonsOptionalKeysInPlace(
	t *testing.T,
) {
	for _, hashOnPK := range []bool{false, true} {
		for _, test := range []struct {
			name         string
			limit        int32
			rows         int
			wantFallback bool
		}{
			{
				name:  "at-limit",
				limit: int32(hashmap.UnitLimit),
				rows:  hashmap.UnitLimit,
			},
			{
				name:         "over-limit",
				limit:        int32(hashmap.UnitLimit + 1),
				rows:         hashmap.UnitLimit * 3,
				wantFallback: true,
			},
		} {
			t.Run(fmt.Sprintf("hash-on-pk=%t/%s", hashOnPK, test.name), func(t *testing.T) {
				typ := types.T_int32.ToType()
				tc := newTestCase(
					t, []types.Type{typ},
					[]*plan.Expr{newExpr(0, typ)},
				)
				require.NoError(t, tc.arg.Prepare(tc.proc))

				input := newBatch([]types.Type{typ}, tc.proc, int64(test.rows))
				require.NoError(t,
					tc.arg.ctr.hashmapBuilder.copyBuildBatch(input, tc.proc))
				tc.arg.ctr.hashmapBuilder.InputBatchRowCount = test.rows
				input.Clean(tc.proc.Mp())

				require.NoError(t,
					tc.arg.ctr.hashmapBuilder.buildHashmapWithRuntimeFilterLimit(
						hashOnPK, false, true, test.limit, tc.proc))
				fallback, rebuildSafe :=
					tc.arg.ctr.hashmapBuilder.runtimeFilterFallbackState()
				require.Equal(t, test.wantFallback, fallback)
				require.True(t, rebuildSafe)
				if test.wantFallback {
					require.Nil(t, tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs)
				} else {
					require.Len(t, tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs, 1)
					require.Equal(t, test.rows,
						tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs[0].Length())
				}
				require.Equal(t, uint64(test.rows),
					tc.arg.ctr.hashmapBuilder.GetGroupCount(),
					"the mandatory JoinMap must still contain every key")

				tc.arg.Free(tc.proc, false, nil)
				tc.proc.Free()
				require.Zero(t, tc.proc.Mp().CurrNB())
			})
		}
	}
}

func TestHashBuildRuntimeFilterLimitFailsOpenWithoutLosingJoinKeys(
	t *testing.T,
) {
	typ := types.T_int32.ToType()
	tc := newTestCase(
		t, []types.Type{typ},
		[]*plan.Expr{newExpr(0, typ)},
	)
	tc.arg.RuntimeFilterSpec = rawRuntimeFilterSpec(
		tc.arg.JoinMapTag+502, 5, typ)
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))

	input := newBatch([]types.Type{typ}, tc.proc, Rows)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(input, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())

	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	require.Equal(t, int64(1),
		tc.arg.OpAnalyzer.GetOpStats().ExtraStats["HashBuildRuntimeFilterCollectionFallbacks"])

	receiver := message.NewMessageReceiver(
		[]int32{tc.arg.RuntimeFilterSpec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard(),
	)
	messages, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, messages, 1)
	runtimeFilter, ok := messages[0].(message.RuntimeFilterMessage)
	require.True(t, ok)
	require.Equal(t, int32(message.RuntimeFilter_PASS), runtimeFilter.Typ)

	joinResult, err := message.ReceiveJoinMapResult(
		tc.arg.JoinMapTag,
		false,
		0,
		tc.proc.GetMessageBoard(),
		tc.proc.Ctx,
	)
	require.NoError(t, err)
	require.True(t, joinResult.IsSuccess())
	joinMap := joinResult.JoinMap()
	require.NotNil(t, joinMap)
	require.Equal(t, int64(Rows), joinMap.GetRowCount())
	require.Equal(t, uint64(Rows), joinMap.GetGroupCount())
	joinMap.Free()

	tc.arg.Reset(tc.proc, false, nil)
	tc.arg.Free(tc.proc, false, nil)
	tc.marg.Reset(tc.proc, false, nil)
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestHashBuildRuntimeFilterReuseSkipsNullGroups(t *testing.T) {
	type generation struct {
		name   string
		keys   []int32
		nulls  []uint64
		filter []int32
	}

	distinct := make([]int32, hashmap.UnitLimit)
	for i := range distinct {
		distinct[i] = int32(i + 1)
	}
	acrossUnits := make([]int32, hashmap.UnitLimit+2)
	for i := range acrossUnits {
		acrossUnits[i] = 2
	}
	acrossUnits[0], acrossUnits[hashmap.UnitLimit], acrossUnits[hashmap.UnitLimit+1] = -1, -1, 9

	first := generation{name: "first", keys: []int32{2, 9}, filter: []int32{2, 9}}
	leading := generation{name: "leading null", keys: []int32{2, 9}, nulls: []uint64{0}, filter: []int32{9}}
	for _, scenario := range []struct {
		name        string
		typ         types.Type
		generations []generation
	}{
		{"reuse", types.T_int32.ToType(), []generation{
			first, leading,
			{name: "repeat leading null", keys: leading.keys, nulls: leading.nulls, filter: leading.filter},
			{name: "restore", keys: first.keys, filter: first.filter},
		}},
		{"fresh leading null", types.T_int32.ToType(), []generation{leading}},
		{"all null and recover", types.T_int32.ToType(), []generation{
			first,
			{name: "all null", keys: []int32{2, 9}, nulls: []uint64{0, 1}},
			{name: "duplicate after null", keys: []int32{7, 7}, filter: []int32{7}},
		}},
		{"middle and trailing nulls", types.T_int32.ToType(), []generation{
			{name: "distinct", keys: []int32{2, 9, 5, 6}, filter: []int32{2, 9, 5, 6}},
			{name: "middle null", keys: []int32{2, 9, 5, 5}, nulls: []uint64{1}, filter: []int32{2, 5}},
			{name: "restore distinct", keys: []int32{2, 9, 5, 6}, filter: []int32{2, 9, 5, 6}},
			{name: "trailing null", keys: []int32{2, 5, 5, 6}, nulls: []uint64{3}, filter: []int32{2, 5}},
		}},
		{"varchar reuse", types.T_varchar.ToType(), []generation{first, leading}},
		{"unit boundary", types.T_int32.ToType(), []generation{
			{name: "distinct first unit", keys: distinct, filter: distinct},
			{name: "null in each unit", keys: acrossUnits, nulls: []uint64{0, hashmap.UnitLimit}, filter: []int32{2, 9}},
		}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			typ := scenario.typ
			tc := newTestCase(t, []types.Type{typ}, []*plan.Expr{newExpr(0, typ)})
			pool := tc.proc.Mp()
			t.Cleanup(func() {
				tc.arg.Free(tc.proc, false, nil)
				tc.proc.Free()
				require.Zero(t, pool.CurrNB())
			})
			tc.arg.NeedBatches = true
			tc.arg.NeedAllocateSels = true
			tc.arg.RuntimeFilterSpec = rawRuntimeFilterSpec(tc.arg.JoinMapTag+1, 2*hashmap.UnitLimit, typ)

			stringKeys := func(keys []int32) []string {
				result := make([]string, len(keys))
				for i, key := range keys {
					result[i] = fmt.Sprint(key)
				}
				return result
			}
			makeKeys := func(keys []int32, nulls []uint64) *vector.Vector {
				if typ.Oid == types.T_varchar {
					return testutil.MakeVarcharVector(stringKeys(keys), nulls, pool)
				}
				return testutil.MakeInt32Vector(keys, nulls, pool)
			}

			var cached hashmap.Iterator
			for _, run := range scenario.generations {
				t.Run(run.name, func(t *testing.T) {
					board := tc.proc.GetMessageBoard()
					board.BeforeRunonce()
					defer func() { tc.proc.SetMessageBoard(board.Reset()) }()
					input := batch.NewWithSize(1)
					input.Vecs[0] = makeKeys(run.keys, run.nulls)
					input.SetRowCount(len(run.keys))
					mock := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
					defer mock.Free(tc.proc, false, nil)
					tc.arg.SetChildren([]vm.Operator{mock})
					defer tc.arg.Reset(tc.proc, false, nil)
					require.NoError(t, tc.arg.Prepare(tc.proc))
					result, err := vm.Exec(tc.arg, tc.proc)
					require.NoError(t, err)
					require.Equal(t, vm.ExecStop, result.Status)

					builder := &tc.arg.ctr.hashmapBuilder
					iter := builder.cachedIntIterator
					if typ.Oid == types.T_varchar {
						iter = builder.cachedStrIterator
					}
					require.NotNil(t, iter)
					if cached != nil {
						require.Same(t, cached, iter)
					}
					cached = iter

					// Verify the actual hash table independently of the optional filter.
					receiver := message.NewMessageReceiver([]int32{tc.arg.JoinMapTag}, message.AddrBroadCastOnCurrentCN(), board)
					msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
					require.NoError(t, err)
					require.False(t, done)
					require.Len(t, msgs, 1)
					join := msgs[0].(message.JoinMapMsg).Result
					require.True(t, join.IsSuccess())
					joinMap := join.JoinMap()
					require.NotNil(t, joinMap)
					defer joinMap.Free()
					require.Equal(t, int64(len(run.keys)), joinMap.GetRowCount())
					require.Equal(t, uint64(len(run.filter)), joinMap.GetGroupCount())
					if len(run.filter) > 0 {
						key := run.filter[len(run.filter)-1]
						probe := makeKeys([]int32{key}, nil)
						defer probe.Free(pool)
						probeIterator := joinMap.NewIterator()
						defer hashmap.IteratorClearOwner(probeIterator)
						groups, weights, err := probeIterator.Find(0, 1, []*vector.Vector{probe})
						require.NoError(t, err)
						require.Equal(t, []int64{1}, weights)
						require.NotZero(t, groups[0])
						var rows []int32
						for i, value := range run.keys {
							if value == key && !input.Vecs[0].GetNulls().Contains(uint64(i)) {
								rows = append(rows, int32(i))
							}
						}
						if joinMap.HashOnUnique() {
							require.Equal(t, []int32{int32(groups[0] - 1)}, rows)
						} else {
							require.Equal(t, rows, joinMap.GetSels(groups[0]-1))
						}
					}

					receiver = message.NewMessageReceiver([]int32{tc.arg.RuntimeFilterSpec.Tag}, message.AddrBroadCastOnCurrentCN(), board)
					msgs, done, err = receiver.ReceiveMessage(false, tc.proc.Ctx)
					require.NoError(t, err)
					require.False(t, done)
					require.Len(t, msgs, 1)
					filter := msgs[0].(message.RuntimeFilterMessage)
					if len(run.filter) == 0 {
						require.Equal(t, int32(message.RuntimeFilter_DROP), filter.Typ)
						require.Zero(t, filter.Card)
						require.Empty(t, filter.Data)
						return
					}
					require.Equal(t, int32(message.RuntimeFilter_IN), filter.Typ)
					keys := vector.NewVec(types.T_any.ToType(), pool)
					defer keys.Free(pool)
					require.NoError(t, keys.UnmarshalBinary(filter.Data))
					assert.Equal(t, int32(len(run.filter)), filter.Card)
					if typ.Oid == types.T_varchar {
						assert.ElementsMatch(t, stringKeys(run.filter), vector.InefficientMustStrCol(keys))
					} else {
						assert.ElementsMatch(t, run.filter, vector.MustFixedColNoTypeCheck[int32](keys))
					}
				})
			}
		})
	}
}

func TestRuntimeFilterDeduplicatesFanoutBeforeApplyingLimit(t *testing.T) {
	for _, tc := range []struct {
		name     string
		limit    int32
		values   []int32
		nulls    []uint64
		wantType int32
		wantKeys []int32
		probe    []int32
	}{
		{name: "duplicates and null at limit", limit: 3, values: []int32{1, 1, 2, 2, 3, 3, 0}, nulls: []uint64{6}, wantType: message.RuntimeFilter_IN, wantKeys: []int32{1, 2, 3}},
		{name: "distinct values over limit", limit: 3, values: []int32{1, 1, 2, 2, 3, 3, 4, 0}, nulls: []uint64{7}, wantType: message.RuntimeFilter_PASS},
		{name: "one distinct key with fanout", limit: 1, values: []int32{7, 7, 7}, wantType: message.RuntimeFilter_IN, wantKeys: []int32{7}},
		{name: "two keys exceed one-key estimate", limit: 1, values: []int32{7, 7, 8}, wantType: message.RuntimeFilter_PASS, probe: []int32{7, 8}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typ := types.T_int32.ToType()
			fixture := newTestCase(t, []types.Type{typ}, []*plan.Expr{newExpr(0, typ)})
			endSent := false
			t.Cleanup(func() {
				if !endSent {
					fixture.proc.Reg.MergeReceivers[0].Ch2 <- process.NewEndSignal()
				}
				fixture.arg.Reset(fixture.proc, false, nil)
				fixture.arg.Free(fixture.proc, false, nil)
				fixture.marg.Reset(fixture.proc, false, nil)
				fixture.proc.GetMessageBoard().Reset()
				fixture.proc.Free()
				require.Zero(t, fixture.proc.Mp().CurrNB())
			})
			fixture.arg.RuntimeFilterSpec = rawRuntimeFilterSpec(fixture.arg.JoinMapTag+802, tc.limit, typ)
			fixture.arg.SetChildren([]vm.Operator{fixture.marg})
			require.NoError(t, fixture.marg.Prepare(fixture.proc))
			require.NoError(t, fixture.arg.Prepare(fixture.proc))
			input := batch.NewWithSize(1)
			defer func() {
				if input != nil {
					input.Clean(fixture.proc.Mp())
				}
			}()
			input.Vecs[0] = testutil.MakeInt32Vector(tc.values, tc.nulls, fixture.proc.Mp())
			input.SetRowCount(len(tc.values))
			fixture.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(input, nil, fixture.proc.Mp())
			input = nil // The merge receiver now owns the batch.
			fixture.proc.Reg.MergeReceivers[0].Ch2 <- process.NewEndSignal()
			endSent = true
			result, err := vm.Exec(fixture.arg, fixture.proc)
			require.NoError(t, err)
			require.Equal(t, vm.ExecStop, result.Status)
			receiver := message.NewMessageReceiver([]int32{fixture.arg.RuntimeFilterSpec.Tag}, message.AddrBroadCastOnCurrentCN(), fixture.proc.GetMessageBoard())
			msgs, done, err := receiver.ReceiveMessage(false, fixture.proc.Ctx)
			require.NoError(t, err)
			require.False(t, done)
			require.Len(t, msgs, 1)
			filter := msgs[0].(message.RuntimeFilterMessage)
			require.Equal(t, tc.wantType, filter.Typ)
			if tc.wantType == message.RuntimeFilter_IN {
				payload := vector.NewVec(types.T_any.ToType(), fixture.proc.Mp())
				defer payload.Free(fixture.proc.Mp())
				require.NoError(t, payload.UnmarshalBinary(filter.Data))
				require.Equal(t, int32(len(tc.wantKeys)), filter.Card)
				require.ElementsMatch(t, tc.wantKeys, vector.MustFixedColNoTypeCheck[int32](payload))
			}
			joinResult, err := message.ReceiveJoinMapResult(fixture.arg.JoinMapTag, false, 0, fixture.proc.GetMessageBoard(), fixture.proc.Ctx)
			require.NoError(t, err)
			require.True(t, joinResult.IsSuccess())
			joinMap := joinResult.JoinMap()
			require.NotNil(t, joinMap)
			defer joinMap.Free()
			require.Equal(t, int64(len(tc.values)), joinMap.GetRowCount())
			if len(tc.probe) != 0 {
				keys := testutil.MakeInt32Vector(tc.probe, nil, fixture.proc.Mp())
				defer keys.Free(fixture.proc.Mp())
				iterator := joinMap.NewIterator()
				defer hashmap.IteratorClearOwner(iterator)
				groups, zs, err := iterator.Find(0, len(tc.probe), []*vector.Vector{keys})
				require.NoError(t, err)
				require.Equal(t, []int64{1, 1}, zs)
				require.NotZero(t, groups[0])
				require.NotZero(t, groups[1])
				require.NotEqual(t, groups[0], groups[1])
			}
		})
	}
}

func TestDedupBatchRewriteRecollectsOptionalKeysWithoutUnsafeReplay(
	t *testing.T,
) {
	typ := types.T_int32.ToType()
	tc := newTestCase(
		t, []types.Type{typ},
		[]*plan.Expr{newExpr(0, typ)},
	)
	tc.arg.IsDedup = true
	tc.arg.DedupBuildKeepLast = true
	tc.arg.OnDuplicateAction = plan.Node_FAIL
	tc.arg.DelColIdx = -1
	tc.arg.DedupDeleteMarkerColIdx = -1
	require.NoError(t, tc.arg.Prepare(tc.proc))

	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector(
		[]int32{1, 1, 2}, nil, tc.proc.Mp())
	input.SetRowCount(3)
	require.NoError(t,
		tc.arg.ctr.hashmapBuilder.copyBuildBatch(input, tc.proc))
	tc.arg.ctr.hashmapBuilder.InputBatchRowCount = 3
	input.Clean(tc.proc.Mp())

	require.NoError(t, tc.arg.ctr.hashmapBuilder.BuildHashmap(
		false, false, true, tc.proc))
	fallback, rebuildSafe :=
		tc.arg.ctr.hashmapBuilder.runtimeFilterFallbackState()
	require.False(t, fallback,
		"canonical rebuild should preserve the runtime-filter optimization")
	require.False(t, rebuildSafe,
		"a failed build cannot replay across an in-place Dedup rewrite")
	require.Len(t, tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs, 1)
	require.Equal(t, 2,
		tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs[0].Length())
	require.Equal(t, 2,
		tc.arg.ctr.hashmapBuilder.InputBatchRowCount)
	require.Equal(t, uint64(2),
		tc.arg.ctr.hashmapBuilder.GetGroupCount())

	tc.arg.Free(tc.proc, false, nil)
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestDedupDeleteMarkerZeroValueIsAbsentWithoutKeepColumns(t *testing.T) {
	typ := types.T_int32.ToType()
	tc := newTestCase(
		t, []types.Type{typ},
		[]*plan.Expr{newExpr(0, typ)},
	)
	tc.arg.IsDedup = true
	tc.arg.OnDuplicateAction = plan.Node_IGNORE
	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.Equal(t, int32(-1), tc.arg.ctr.hashmapBuilder.dedupDeleteMarkerColIdx)
	tc.arg.Free(tc.proc, false, nil)
	tc.proc.Free()
}

func TestDedupDeleteOnlyRowsPreserveAuxBudgetThroughRuntimeFilter(
	t *testing.T,
) {
	typ := types.T_int32.ToType()
	tc := newTestCase(
		t, []types.Type{typ, typ, typ},
		[]*plan.Expr{newExpr(0, typ)},
	)
	tc.arg.IsDedup = true
	tc.arg.DedupBuildKeepLast = true
	tc.arg.OnDuplicateAction = plan.Node_FAIL
	tc.arg.DelColIdx = -1
	tc.arg.DedupDeleteMarkerColIdx = 2
	tc.arg.DedupDeleteKeepColIdxList = []int32{2}
	tc.arg.DedupColName = "id"
	tc.arg.DedupColTypes = []plan.Type{newExpr(0, typ).Typ}
	tc.arg.RuntimeFilterSpec = rawRuntimeFilterSpec(
		tc.arg.JoinMapTag+650, 100, typ)
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))
	budget, err := tc.proc.GetExecutionResourceBudget()
	require.NoError(t, err)

	input := makeIntKeyValueBatchWithMarker(
		tc.proc,
		[]int32{1, 1, 2},
		[]int32{10, 20, 30},
		[]int32{100, 0, 0},
		[]uint64{1, 2},
	)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(input, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())

	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)

	filterReceiver := message.NewMessageReceiver(
		[]int32{tc.arg.RuntimeFilterSpec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard(),
	)
	messages, done, err := filterReceiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, messages, 1)
	runtimeFilter := messages[0].(message.RuntimeFilterMessage)
	require.Equal(t, int32(message.RuntimeFilter_IN), runtimeFilter.Typ)

	joinResult, err := message.ReceiveJoinMapResult(
		tc.arg.JoinMapTag,
		false,
		0,
		tc.proc.GetMessageBoard(),
		tc.proc.Ctx,
	)
	require.NoError(t, err)
	require.True(t, joinResult.IsSuccess())
	joinMap := joinResult.JoinMap()
	require.NotNil(t, joinMap)
	require.Equal(t, int64(3), joinMap.GetRowCount())
	require.Equal(t, uint64(2), joinMap.GetGroupCount())
	require.True(t, joinMap.IsDeleted(2))

	runtimeFilter.Destroy()
	joinMap.Free()
	tc.arg.Reset(tc.proc, false, nil)
	tc.arg.Free(tc.proc, false, nil)
	tc.marg.Reset(tc.proc, false, nil)
	tc.proc.Free()
	require.Zero(t, budget.Used())
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestShuffleDedupAdmissionAfterRewriteDoesNotSpillPartialInput(
	t *testing.T,
) {
	typ := types.T_int32.ToType()
	tc := newTestCase(
		t, []types.Type{typ, typ, typ},
		[]*plan.Expr{newExpr(0, typ)},
	)
	tc.arg.IsShuffle = true
	tc.arg.ShuffleIdx = 0
	tc.arg.SpillThreshold = 1 << 30
	tc.arg.IsDedup = true
	tc.arg.DedupBuildKeepLast = true
	tc.arg.OnDuplicateAction = plan.Node_FAIL
	tc.arg.DelColIdx = -1
	tc.arg.DedupDeleteMarkerColIdx = 2
	tc.arg.DedupDeleteKeepColIdxList = []int32{2}
	tc.arg.DedupColName = "id"
	tc.arg.DedupColTypes = []plan.Type{newExpr(0, typ).Typ}
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{
		Tag: tc.arg.JoinMapTag + 700,
	}
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	const capBytes = uint64(64 << 20)
	aggregate := process.MustNewExecutionResourceBudget(capBytes, capBytes)
	generation, err := aggregate.OpenGeneration(1)
	require.NoError(t, err)
	installTestExecutionResourceBudget(t, tc.arg, generation)
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))
	// Ingress happens before BuildHashmap initializes this phase. Mark the
	// retained source safe so the provider rejects only after Dedup crosses
	// its explicit in-place rewrite boundary.
	tc.arg.ctr.hashmapBuilder.retainedBatchRecoverySafe = true
	forcedUnsafeReject := false
	aggregate.SetAggregateCapProvider(func() (uint64, error) {
		if !tc.arg.ctr.hashmapBuilder.retainedBatchRecoverySafe {
			forcedUnsafeReject = true
			return generation.Used(), nil
		}
		return capBytes, nil
	})

	input := makeIntKeyValueBatchWithMarker(
		tc.proc,
		[]int32{1, 1, 2},
		[]int32{10, 20, 30},
		[]int32{100, 0, 0},
		[]uint64{1, 2},
	)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(input, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())

	_, buildErr := vm.Exec(tc.arg, tc.proc)
	require.True(t, moerr.IsMoErrCode(buildErr, moerr.ErrOOM))
	require.Contains(t, buildErr.Error(), "hash build memory budget exceeded")
	require.Contains(t, buildErr.Error(), "requested=")
	require.Contains(t, buildErr.Error(), "processLimitationSize")
	require.NotErrorIs(t, buildErr, process.ErrExecutionResourceAdmission)
	require.True(t, forcedUnsafeReject)
	require.False(t,
		tc.arg.ctr.hashmapBuilder.retainedBatchRecoverySafe)
	require.Nil(t, tc.arg.ctr.spillBundle,
		"partially rewritten Dedup input must never become a spill payload")

	joinResult, err := message.ReceiveJoinMapResult(
		tc.arg.JoinMapTag,
		true,
		tc.arg.ShuffleIdx,
		tc.proc.GetMessageBoard(),
		tc.proc.Ctx,
	)
	require.NoError(t, err)
	require.True(t, joinResult.IsBuildError())
	receiver := message.NewMessageReceiver(
		[]int32{tc.arg.RuntimeFilterSpec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard(),
	)
	messages, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, messages, 1)
	require.Equal(t, int32(message.RuntimeFilter_PASS),
		messages[0].(message.RuntimeFilterMessage).Typ)

	tc.arg.Reset(tc.proc, true, buildErr)
	tc.arg.Free(tc.proc, true, buildErr)
	tc.marg.Reset(tc.proc, true, buildErr)
	generation.Close()
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestIVFPhysicalFloatJoinOptionalPruning(t *testing.T) {
	for _, oid := range []types.T{types.T_float32, types.T_float64} {
		for _, lateNaN := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/late_nan=%v", oid, lateNaN), func(t *testing.T) {
				typ := oid.ToType()
				tc := newTestCase(t, []types.Type{typ}, nil)
				defer func() {
					tc.arg.Free(tc.proc, false, nil)
					tc.proc.GetMessageBoard().Reset()
					tc.proc.Free()
					require.Zero(t, tc.proc.Mp().CurrNB())
				}()
				key, err := plan2.BindFuncExprImplByPlanExpr(tc.proc.Ctx, "serial", []*plan.Expr{newExpr(0, typ)})
				require.NoError(t, err)
				tc.arg.Conditions = []*plan.Expr{key}
				spec := &plan.RuntimeFilterSpec{Tag: 104, UpperLimit: 20000, BuildExpr: newExpr(0, typ),
					KeyEncoding: plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_FLOAT_ZERO_CLOSED_V1,
					ProbeType:   runtimeFilterPlanType(typ)}
				tc.arg.RuntimeFilterSpec = spec
				tc.arg.SetChildren([]vm.Operator{tc.marg})
				require.NoError(t, tc.marg.Prepare(tc.proc))
				require.NoError(t, tc.arg.Prepare(tc.proc))
				rows := 8
				if lateNaN {
					rows = keycodec.KeyChunkRows + 3
				}
				for start := 0; start < rows; {
					b := batch.NewWithSize(1)
					b.Vecs[0] = vector.NewVec(typ, tc.proc.Mp())
					n := min(rows-start, keycodec.KeyChunkRows)
					for i := range n {
						x := float64(start + i + 1)
						if lateNaN && start+i == rows-1 {
							x = math.NaN()
						}
						if oid == types.T_float32 {
							require.NoError(t, vector.AppendFixed(b.Vecs[0], float32(x), false, tc.proc.Mp()))
						} else {
							require.NoError(t, vector.AppendFixed(b.Vecs[0], x, false, tc.proc.Mp()))
						}
					}
					b.SetRowCount(n)
					tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(b, nil, tc.proc.Mp())
					start += n
				}
				tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
				_, err = vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
				rcv := message.NewMessageReceiver([]int32{spec.Tag}, message.AddrBroadCastOnCurrentCN(), tc.proc.GetMessageBoard())
				msgs, _, err := rcv.ReceiveMessage(false, tc.proc.Ctx)
				require.NoError(t, err)
				require.Len(t, msgs, 1)
				msg := msgs[0].(message.RuntimeFilterMessage)
				defer msg.Destroy()
				if lateNaN {
					require.EqualValues(t, message.RuntimeFilter_PASS, msg.Typ)
				} else {
					require.EqualValues(t, message.RuntimeFilter_IN, msg.Typ)
					var payload vector.Vector
					require.NoError(t, payload.UnmarshalBinary(msg.Data))
					require.Equal(t, oid, payload.GetType().Oid)
					require.Equal(t, rows, payload.Length())
					payload.Free(tc.proc.Mp())
				}
				jm, err := message.ReceiveJoinMapResult(tc.arg.JoinMapTag, false, 0, tc.proc.GetMessageBoard(), tc.proc.Ctx)
				require.NoError(t, err)
				require.True(t, jm.IsSuccess())
				require.EqualValues(t, rows, jm.JoinMap().GetGroupCount())
				jm.JoinMap().Free()
			})
		}
	}
}

func TestHashBuildFloatRuntimeFilterClosesSignedZero(t *testing.T) {
	tests := []struct {
		name         string
		typ          types.Type
		negativeZero bool
	}{
		{name: "FLOAT32/positive-representative", typ: types.T_float32.ToType()},
		{name: "FLOAT32/negative-representative", typ: types.T_float32.ToType(), negativeZero: true},
		{name: "FLOAT64/positive-representative", typ: types.T_float64.ToType()},
		{name: "FLOAT64/negative-representative", typ: types.T_float64.ToType(), negativeZero: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tc := newTestCase(
				t, []types.Type{test.typ},
				[]*plan.Expr{newExpr(0, test.typ)},
			)
			defer func() {
				tc.arg.Free(tc.proc, false, nil)
				tc.proc.GetMessageBoard().Reset()
				tc.proc.Free()
				require.Zero(t, tc.proc.Mp().CurrNB())
			}()
			spec := &plan.RuntimeFilterSpec{
				Tag:         104,
				UpperLimit:  100,
				BuildExpr:   newExpr(0, test.typ),
				KeyEncoding: plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_FLOAT_ZERO_CLOSED_V1,
				ProbeType:   runtimeFilterPlanType(test.typ),
			}
			tc.arg.RuntimeFilterSpec = spec
			tc.arg.SetChildren([]vm.Operator{tc.marg})
			require.NoError(t, tc.marg.Prepare(tc.proc))
			require.NoError(t, tc.arg.Prepare(tc.proc))

			build := batch.NewWithSize(1)
			build.Vecs[0] = vector.NewVec(test.typ, tc.proc.Mp())
			switch test.typ.Oid {
			case types.T_float32:
				zero := float32(0)
				if test.negativeZero {
					zero = math.Float32frombits(uint32(1) << 31)
				}
				require.NoError(t, vector.AppendFixed(build.Vecs[0], zero, false, tc.proc.Mp()))
				require.NoError(t, vector.AppendFixed(build.Vecs[0], float32(1.25), false, tc.proc.Mp()))
			case types.T_float64:
				zero := float64(0)
				if test.negativeZero {
					zero = math.Float64frombits(uint64(1) << 63)
				}
				require.NoError(t, vector.AppendFixed(build.Vecs[0], zero, false, tc.proc.Mp()))
				require.NoError(t, vector.AppendFixed(build.Vecs[0], float64(1.25), false, tc.proc.Mp()))
			}
			build.SetRowCount(2)
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(build, nil, tc.proc.Mp())
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, tc.proc.Mp())
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())

			result, err := vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			require.Equal(t, vm.ExecStop, result.Status)
			require.True(t, tc.arg.ctr.runtimeFilterIn)

			receiver := message.NewMessageReceiver(
				[]int32{spec.Tag},
				message.AddrBroadCastOnCurrentCN(),
				tc.proc.GetMessageBoard(),
			)
			msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
			require.NoError(t, err)
			require.False(t, done)
			require.Len(t, msgs, 1)
			runtimeFilter, ok := msgs[0].(message.RuntimeFilterMessage)
			require.True(t, ok)
			require.Equal(t, int32(message.RuntimeFilter_IN), runtimeFilter.Typ)
			require.Equal(t, int32(3), runtimeFilter.Card)

			payload := vector.NewVec(types.T_any.ToType(), tc.proc.Mp())
			require.NoError(t, payload.UnmarshalBinary(runtimeFilter.Data))
			require.Equal(t, test.typ.Oid, payload.GetType().Oid)
			require.Equal(t, 3, payload.Length())
			require.True(t, payload.GetSorted(),
				"signed-zero closure must remain ordered without compaction")
			var positiveZero, negativeZero bool
			switch test.typ.Oid {
			case types.T_float32:
				for _, value := range vector.MustFixedColNoTypeCheck[float32](payload) {
					if math.Float32bits(value) == 0 {
						positiveZero = true
					}
					if math.Float32bits(value) == uint32(1)<<31 {
						negativeZero = true
					}
				}
			case types.T_float64:
				for _, value := range vector.MustFixedColNoTypeCheck[float64](payload) {
					if math.Float64bits(value) == 0 {
						positiveZero = true
					}
					if math.Float64bits(value) == uint64(1)<<63 {
						negativeZero = true
					}
				}
			}
			require.True(t, positiveZero)
			require.True(t, negativeZero)
			payload.Free(tc.proc.Mp())
			runtimeFilter.Destroy()

			joinResult, err := message.ReceiveJoinMapResult(
				tc.arg.JoinMapTag,
				false,
				0,
				tc.proc.GetMessageBoard(),
				tc.proc.Ctx,
			)
			require.NoError(t, err)
			require.True(t, joinResult.IsSuccess())
			require.Equal(t, uint64(2), joinResult.JoinMap().GetGroupCount())
			joinResult.JoinMap().Free()
			require.Nil(t, tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs)
		})
	}
}

func TestHashBuildFloatRuntimeFilterAllocationFailureFallsBackToPass(t *testing.T) {
	mp, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	proc.SetMessageBoard(message.NewMessageBoard())

	typ := types.T_float32.ToType()
	spec := &plan.RuntimeFilterSpec{
		Tag:         105,
		UpperLimit:  1 << 20,
		BuildExpr:   newExpr(0, typ),
		KeyEncoding: plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_FLOAT_ZERO_CLOSED_V1,
		ProbeType:   runtimeFilterPlanType(typ),
	}
	arg := &HashBuild{
		Conditions:        []*plan.Expr{newExpr(0, typ)},
		RuntimeFilterSpec: spec,
	}
	arg.OpAnalyzer = process.NewAnalyzer(0, false, false, "hash build")
	budget := process.MustNewExecutionResourceBudget(64<<20, 64<<20)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	installTestExecutionResourceBudget(t, arg, generation)

	keyVec := vector.NewVec(typ, mp)
	require.NoError(t, keyVec.PreExtend(256, mp))
	keyVec.SetLength(keyVec.Capacity())
	arg.ctr.hashmapBuilder.InputBatchRowCount = keyVec.Length()
	arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{keyVec}
	arg.ctr.hashmapBuilder.uniqueKeys.first.mp = keyVec.MPool()

	var filler []byte
	defer func() {
		if filler != nil {
			mp.Free(filler)
		}
		arg.ctr.hashmapBuilder.Free(proc)
		require.Zero(t, generation.Used())
		generation.Close()
		proc.GetMessageBoard().Reset()
		proc.Free()
		require.Zero(t, mp.CurrNB())
	}()
	filler, err = mp.Alloc(int(mp.Cap()-mp.CurrNB()), true)
	require.NoError(t, err)
	require.Equal(t, mp.Cap(), mp.CurrNB())

	require.NoError(t, arg.handleRuntimeFilter(proc))
	require.True(t, arg.ctr.runtimeFilterDone)
	require.False(t, arg.ctr.runtimeFilterIn)
	require.Nil(t, arg.ctr.hashmapBuilder.uniqueKeys.first.vecs)
	require.Zero(t, generation.RejectCount())
	require.Zero(t, generation.Used())
	extra := arg.OpAnalyzer.GetOpStats().ExtraStats
	require.Equal(t, int64(1),
		extra["HashBuildRuntimeFilterAllocationFallbacks"])
	require.Zero(t, extra["HashBuildRuntimeFilterBudgetFallbacks"])

	receiver := message.NewMessageReceiver(
		[]int32{spec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		proc.GetMessageBoard(),
	)
	messages, done, err := receiver.ReceiveMessage(false, proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, messages, 1)
	runtimeFilter := messages[0].(message.RuntimeFilterMessage)
	require.Equal(t, int32(message.RuntimeFilter_PASS), runtimeFilter.Typ)
	require.Zero(t, runtimeFilter.Card)
	require.Empty(t, runtimeFilter.Data)
}

func TestExactRuntimeFilterEncodingContract(t *testing.T) {
	decimal2 := types.New(types.T_decimal64, 18, 2)
	decimal3 := types.New(types.T_decimal64, 18, 3)
	float32Scaled := types.New(types.T_float32, 5, 2)
	float64Type := types.T_float64.ToType()
	tests := []struct {
		name      string
		probeType *plan.Type
		buildType types.Type
		payload   types.Type
		encoding  plan.RuntimeFilterKeyEncoding
		want      keycodec.ExactRuntimeFilterEncoding
	}{
		{
			name:      "legacy default has no pair contract",
			buildType: decimal3,
			payload:   decimal3,
		},
		{
			name:      "stale probe scale differs from matching spec and payload",
			probeType: runtimeFilterPlanType(decimal2),
			buildType: decimal3,
			payload:   decimal3,
			encoding:  plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
		},
		{
			name:      "materialized payload drifts from declared build",
			probeType: runtimeFilterPlanType(decimal2),
			buildType: decimal2,
			payload:   decimal3,
			encoding:  plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
		},
		{
			name:      "valid explicit decimal raw",
			probeType: runtimeFilterPlanType(decimal3),
			buildType: decimal3,
			payload:   decimal3,
			encoding:  plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
			want:      keycodec.ExactRuntimeFilterRaw,
		},
		{
			name:      "decimal cannot overclaim float closure",
			probeType: runtimeFilterPlanType(decimal3),
			buildType: decimal3,
			payload:   decimal3,
			encoding:  plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_FLOAT_ZERO_CLOSED_V1,
		},
		{
			name:      "float cannot underclaim raw",
			probeType: runtimeFilterPlanType(float64Type),
			buildType: float64Type,
			payload:   float64Type,
			encoding:  plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
		},
		{
			name:      "scaled float32 remains unsupported",
			probeType: runtimeFilterPlanType(float32Scaled),
			buildType: float32Scaled,
			payload:   float32Scaled,
			encoding:  plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_FLOAT_ZERO_CLOSED_V1,
		},
		{
			name:      "valid explicit float closure",
			probeType: runtimeFilterPlanType(float64Type),
			buildType: float64Type,
			payload:   float64Type,
			encoding:  plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_FLOAT_ZERO_CLOSED_V1,
			want:      keycodec.ExactRuntimeFilterFloatZeroClosed,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			spec := &plan.RuntimeFilterSpec{
				BuildExpr:   newExpr(0, test.buildType),
				KeyEncoding: test.encoding,
				ProbeType:   test.probeType,
			}
			require.Equal(t, test.want,
				runtimefilter.ExactKeyEncoding(spec, test.payload))
		})
	}
}

func TestRuntimeFilterPayloadStateContract(t *testing.T) {
	tests := []struct {
		name         string
		membership   bool
		legacy       bool
		negativeSlot bool
		inputRows    int
		keyState     string
		want         int32
	}{
		{name: "exact/empty-input", keyState: "value", want: message.RuntimeFilter_DROP},
		{name: "exact/legacy-empty-input", legacy: true, keyState: "value", want: message.RuntimeFilter_PASS},
		{name: "exact/missing-slice", inputRows: 1, want: message.RuntimeFilter_PASS},
		{name: "exact/nil-key", inputRows: 1, keyState: "nil", want: message.RuntimeFilter_PASS},
		{name: "exact/negative-slot", negativeSlot: true, inputRows: 1, keyState: "value", want: message.RuntimeFilter_PASS},
		{name: "exact/legacy-empty-key", legacy: true, inputRows: 1, keyState: "empty", want: message.RuntimeFilter_PASS},
		{name: "exact/empty-key", inputRows: 1, keyState: "empty", want: message.RuntimeFilter_DROP},
		{name: "membership/empty-input", membership: true, keyState: "value", want: message.RuntimeFilter_DROP},
		{name: "membership/missing-slice", membership: true, inputRows: 1, want: message.RuntimeFilter_PASS},
		{name: "membership/nil-key", membership: true, inputRows: 1, keyState: "nil", want: message.RuntimeFilter_PASS},
		{name: "membership/empty-key", membership: true, inputRows: 1, keyState: "empty", want: message.RuntimeFilter_DROP},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tc := newTestCase(t, []types.Type{types.T_int32.ToType()},
				[]*plan.Expr{newExpr(0, types.T_int32.ToType())})
			if test.membership {
				// A non-integer key publishes the collected unique keys.
				tc.arg.Conditions = []*plan.Expr{newExpr(0, types.T_varchar.ToType())}
			}
			spec := &plan.RuntimeFilterSpec{
				Tag:                 102,
				Expr:                newExpr(0, types.T_int32.ToType()),
				UseMembershipFilter: test.membership,
			}
			if !test.membership && !test.legacy {
				spec.BuildExpr = spec.Expr
				spec.Expr = nil
				spec.KeyEncoding = plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1
				spec.ProbeType = runtimeFilterPlanType(types.T_int32.ToType())
				if test.negativeSlot {
					spec.BuildExpr.GetCol().ColPos = -1
				}
			}
			tc.arg.RuntimeFilterSpec = spec
			tc.arg.ctr.hashmapBuilder.InputBatchRowCount = test.inputRows
			switch test.keyState {
			case "nil":
				tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{nil}
			case "empty":
				tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{
					vector.NewVec(types.T_int32.ToType(), tc.proc.Mp()),
				}
				tc.arg.ctr.hashmapBuilder.uniqueKeys.first.mp = tc.proc.Mp()
			case "value":
				tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{
					testutil.MakeInt32Vector([]int32{1}, nil, tc.proc.Mp()),
				}
				tc.arg.ctr.hashmapBuilder.uniqueKeys.first.mp = tc.proc.Mp()
			}

			require.NotPanics(t, func() {
				require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
			})
			require.True(t, tc.arg.ctr.runtimeFilterDone)
			require.False(t, tc.arg.ctr.runtimeFilterIn)
			require.Nil(t, tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs)

			receiver := message.NewMessageReceiver(
				[]int32{spec.Tag},
				message.AddrBroadCastOnCurrentCN(),
				tc.proc.GetMessageBoard(),
			)
			msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
			require.NoError(t, err)
			require.False(t, done)
			require.Len(t, msgs, 1)
			runtimeFilter, ok := msgs[0].(message.RuntimeFilterMessage)
			require.True(t, ok)
			require.Equal(t, test.want, runtimeFilter.Typ)
			require.Zero(t, runtimeFilter.Card)
			require.Empty(t, runtimeFilter.Data)

			tc.proc.Free()
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
	}
}

func TestScalarRuntimeFilterUsesActualCardinality(t *testing.T) {
	tests := []struct {
		name      string
		values    []int32
		nulls     []uint64
		wantType  int32
		wantValue int32
	}{
		{name: "empty drops", wantType: message.RuntimeFilter_DROP},
		{name: "one value filters", values: []int32{7}, wantType: message.RuntimeFilter_IN, wantValue: 7},
		{name: "one null drops", values: []int32{0}, nulls: []uint64{0}, wantType: message.RuntimeFilter_DROP},
		{name: "multiple rows pass", values: []int32{7, 8}, wantType: message.RuntimeFilter_PASS},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tc := newTestCase(t, []types.Type{types.T_int32.ToType()}, nil)
			tc.arg.NeedHashMap = false
			tc.arg.NeedBatches = true
			tc.arg.RuntimeFilterSpec = rawRuntimeFilterSpec(
				tc.arg.JoinMapTag+7000, 1, types.T_int32.ToType())
			tc.arg.RuntimeFilterSpec.ScalarPredicate = true
			tc.arg.SetChildren([]vm.Operator{tc.marg})
			require.NoError(t, tc.marg.Prepare(tc.proc))
			require.NoError(t, tc.arg.Prepare(tc.proc))

			if len(test.values) > 0 {
				build := batch.NewWithSize(1)
				build.Vecs[0] = testutil.MakeInt32Vector(
					test.values, test.nulls, tc.proc.Mp())
				build.SetRowCount(len(test.values))
				tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(build, nil, tc.proc.Mp())
			}
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())

			result, err := vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			require.Equal(t, vm.ExecStop, result.Status)

			receiver := message.NewMessageReceiver(
				[]int32{tc.arg.RuntimeFilterSpec.Tag},
				message.AddrBroadCastOnCurrentCN(),
				tc.proc.GetMessageBoard())
			msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
			require.NoError(t, err)
			require.False(t, done)
			require.Len(t, msgs, 1)
			runtimeFilter := msgs[0].(message.RuntimeFilterMessage)
			require.Equal(t, test.wantType, runtimeFilter.Typ)
			if test.wantType == message.RuntimeFilter_IN {
				require.True(t, tc.arg.ctr.runtimeFilterIn)
				require.Equal(t, int32(1), runtimeFilter.Card)
				payload := vector.NewVec(types.T_any.ToType(), tc.proc.Mp())
				require.NoError(t, payload.UnmarshalBinary(runtimeFilter.Data))
				require.Equal(t, []int32{test.wantValue},
					vector.MustFixedColNoTypeCheck[int32](payload))
				payload.Free(tc.proc.Mp())
			} else {
				require.False(t, tc.arg.ctr.runtimeFilterIn)
			}

			tc.arg.Free(tc.proc, false, nil)
			tc.marg.Reset(tc.proc, false, nil)
			tc.proc.GetMessageBoard().Reset()
			tc.proc.Free()
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
	}
}

func TestScalarRuntimeFilterMalformedBuildShapeFailsOpen(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int32.ToType()}, nil)
	tc.arg.NeedHashMap = false
	tc.arg.NeedBatches = false
	tc.arg.RuntimeFilterSpec = rawRuntimeFilterSpec(
		tc.arg.JoinMapTag+7100, 1, types.T_int32.ToType())
	tc.arg.RuntimeFilterSpec.ScalarPredicate = true
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())

	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)

	receiver := message.NewMessageReceiver(
		[]int32{tc.arg.RuntimeFilterSpec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard())
	msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, msgs, 1)
	require.Equal(t, int32(message.RuntimeFilter_PASS),
		msgs[0].(message.RuntimeFilterMessage).Typ)

	tc.arg.Free(tc.proc, false, nil)
	tc.marg.Reset(tc.proc, false, nil)
	tc.proc.GetMessageBoard().Reset()
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestRuntimeFilterStaleProbeContractFailsOpen(t *testing.T) {
	payloadType := types.New(types.T_decimal64, 18, 3)
	probeType := types.New(types.T_decimal64, 18, 2)
	tc := newTestCase(t, []types.Type{payloadType},
		[]*plan.Expr{newExpr(0, payloadType)})
	spec := &plan.RuntimeFilterSpec{
		Tag:         103,
		UpperLimit:  100,
		BuildExpr:   newExpr(0, payloadType),
		ProbeType:   runtimeFilterPlanType(probeType),
		KeyEncoding: plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
	}
	tc.arg.RuntimeFilterSpec = spec
	tc.arg.ctr.hashmapBuilder.InputBatchRowCount = 1

	oracleBatch := batch.NewWithSize(2)
	oracleBatch.Vecs[0] = vector.NewVec(probeType, tc.proc.Mp())
	oracleBatch.Vecs[1] = vector.NewVec(payloadType, tc.proc.Mp())
	require.NoError(t, vector.AppendFixed(
		oracleBatch.Vecs[0], types.Decimal64(100), false, tc.proc.Mp()))
	require.NoError(t, vector.AppendFixed(
		oracleBatch.Vecs[1], types.Decimal64(1000), false, tc.proc.Mp()))
	oracleBatch.SetRowCount(1)
	equalExpr, err := plan2.BindFuncExprImplByPlanExpr(
		tc.proc.Ctx,
		"=",
		[]*plan.Expr{
			newExpr(0, probeType),
			newExpr(1, payloadType),
		},
	)
	require.NoError(t, err)
	equalResult, freeEqual, err := colexec.GetReadonlyResultFromExpression(
		tc.proc, equalExpr, []*batch.Batch{oracleBatch})
	require.NoError(t, err)
	require.True(t, vector.MustFixedColNoTypeCheck[bool](equalResult)[0],
		"DECIMAL scale2 1.00 and scale3 1.000 are SQL-equal")
	freeEqual()

	rawPayload, err := oracleBatch.Vecs[1].MarshalBinary()
	require.NoError(t, err)
	inExpr := sqlutil.MakeInExpr(tc.proc.Ctx, newExpr(0, probeType), 1, rawPayload, false)
	inResult, freeIn, err := colexec.GetReadonlyResultFromExpression(
		tc.proc, inExpr, []*batch.Batch{oracleBatch})
	require.NoError(t, err)
	require.False(t, vector.MustFixedColNoTypeCheck[bool](inResult)[0],
		"legacy raw IN compares 100 with 1000 and would lose the join row")
	freeIn()
	oracleBatch.Clean(tc.proc.Mp())

	// Model the real stale-plan shape: SQL compares probe 1.00 with build
	// 1.000, while both the build spec and materialized payload use scale 3.
	// A build-only self-pair check would accept raw value 1000 and could reject
	// the SQL-equal probe raw value 100.
	payload := vector.NewVec(payloadType, tc.proc.Mp())
	require.NoError(t, vector.AppendFixed(payload, types.Decimal64(1000), false, tc.proc.Mp()))
	tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{payload}
	tc.arg.ctr.hashmapBuilder.uniqueKeys.first.mp = payload.MPool()

	require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
	require.True(t, tc.arg.ctr.runtimeFilterDone)
	require.False(t, tc.arg.ctr.runtimeFilterIn)
	require.Nil(t, tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs)

	receiver := message.NewMessageReceiver(
		[]int32{spec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard(),
	)
	msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, msgs, 1)
	runtimeFilter, ok := msgs[0].(message.RuntimeFilterMessage)
	require.True(t, ok)
	require.Equal(t, int32(message.RuntimeFilter_PASS), runtimeFilter.Typ)
	require.Zero(t, runtimeFilter.Card)
	require.Empty(t, runtimeFilter.Data)

	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestRuntimeFilterExplicitDecimalContractProducesIn(t *testing.T) {
	decimalType := types.New(types.T_decimal64, 18, 3)
	tc := newTestCase(t, []types.Type{decimalType},
		[]*plan.Expr{newExpr(0, decimalType)})
	spec := rawRuntimeFilterSpec(105, 100, decimalType)
	tc.arg.RuntimeFilterSpec = spec
	tc.arg.ctr.hashmapBuilder.InputBatchRowCount = 1
	budget := process.MustNewExecutionResourceBudget(1<<20, 1<<20)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	installTestExecutionResourceBudget(t, tc.arg, generation)
	payload := vector.NewVec(decimalType, tc.proc.Mp())
	require.NoError(t, vector.AppendFixed(
		payload, types.Decimal64(1000), false, tc.proc.Mp()))
	tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{payload}
	tc.arg.ctr.hashmapBuilder.uniqueKeys.first.mp = payload.MPool()
	require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
	require.True(t, tc.arg.ctr.runtimeFilterDone)
	require.True(t, tc.arg.ctr.runtimeFilterIn)
	require.Nil(t, tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs)

	receiver := message.NewMessageReceiver(
		[]int32{spec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard(),
	)
	msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, msgs, 1)
	runtimeFilter, ok := msgs[0].(message.RuntimeFilterMessage)
	require.True(t, ok)
	require.Equal(t, int32(message.RuntimeFilter_IN), runtimeFilter.Typ)
	require.Equal(t, int32(1), runtimeFilter.Card)
	require.NotEmpty(t, runtimeFilter.Data)
	runtimeFilter.Destroy()
	require.Zero(t, generation.Used())
	generation.Close()

	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestDirectRuntimeFilterUsesDeclaredHashSlot(t *testing.T) {
	typ := types.T_int32.ToType()
	tc := newTestCase(
		t, []types.Type{typ, typ},
		[]*plan.Expr{newExpr(0, typ), newExpr(1, typ)},
	)
	spec := rawRuntimeFilterSpec(106, 100, typ)
	spec.BuildExpr = newExpr(1, typ)
	tc.arg.RuntimeFilterSpec = spec
	tc.arg.ctr.hashmapBuilder.InputBatchRowCount = 2
	budget := process.MustNewExecutionResourceBudget(1<<20, 1<<20)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	installTestExecutionResourceBudget(t, tc.arg, generation)
	tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{
		testutil.MakeInt32Vector([]int32{901, 902}, nil, tc.proc.Mp()),
		testutil.MakeInt32Vector([]int32{11, 12}, nil, tc.proc.Mp()),
	}
	tc.arg.ctr.hashmapBuilder.uniqueKeys.first.mp = tc.proc.Mp()
	require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
	receiver := message.NewMessageReceiver(
		[]int32{spec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard(),
	)
	msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, msgs, 1)
	runtimeFilter, ok := msgs[0].(message.RuntimeFilterMessage)
	require.True(t, ok)
	require.Equal(t, int32(message.RuntimeFilter_IN), runtimeFilter.Typ)

	payload := vector.NewVec(types.T_any.ToType(), tc.proc.Mp())
	require.NoError(t, payload.UnmarshalBinary(runtimeFilter.Data))
	require.True(t, payload.GetSorted(),
		"the runtime-filter producer must publish comparator-ordered metadata")
	require.Equal(t, []int32{11, 12},
		vector.MustFixedColNoTypeCheck[int32](payload))

	lo, hi := int32(100), int32(200)
	dataMeta := objectio.BuildMetaData(1, 1)
	meta := dataMeta.GetBlockMeta(0)
	zm := index.NewZM(types.T_int32, 0)
	index.UpdateZM(zm, types.EncodeInt32(&lo))
	index.UpdateZM(zm, types.EncodeInt32(&hi))
	meta.MustGetColumn(0).SetZoneMap(zm)
	inExpr := sqlutil.MakeInExpr(
		tc.proc.Ctx, newExpr(0, typ), runtimeFilter.Card, runtimeFilter.Data, false)
	auxIDCount := plan2.AssignAuxIdForExpr(inExpr, 0)
	require.False(t, colexec.EvaluateFilterByZoneMap(
		tc.proc.Ctx,
		tc.proc,
		inExpr,
		meta,
		map[int]int{0: 0},
		make([]objectio.ZoneMap, auxIDCount),
		make([]*vector.Vector, auxIDCount),
	), "the sorted runtime filter must still prune a disjoint block")
	payload.Free(tc.proc.Mp())
	runtimeFilter.Destroy()
	require.Zero(t, generation.Used())
	generation.Close()

	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func makeSerializedRuntimeFilterSpec(
	t *testing.T,
	proc *process.Process,
	tag, upperLimit int32,
	componentTypes []types.Type,
	full bool,
) *plan.RuntimeFilterSpec {
	t.Helper()
	args := make([]*plan.Expr, len(componentTypes))
	probeTypes := make([]plan.Type, len(componentTypes))
	for i, typ := range componentTypes {
		args[i] = newExpr(int32(i), typ)
		probeTypes[i] = *runtimeFilterPlanType(typ)
	}
	functionName := "serial"
	encoding :=
		plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_SERIAL_V1
	if full {
		functionName = "serial_full"
		encoding =
			plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_SERIAL_FULL_V1
	}
	expr, err := plan2.BindFuncExprImplByPlanExpr(
		proc.Ctx, functionName, args)
	require.NoError(t, err)
	return &plan.RuntimeFilterSpec{
		Tag:                    tag,
		UpperLimit:             upperLimit,
		BuildExpr:              expr,
		ProbeType:              runtimeFilterPlanType(types.T_varchar.ToType()),
		KeyEncoding:            encoding,
		KeyComponentProbeTypes: probeTypes,
		MatchPrefix:            full,
	}
}

func TestHashBuildSerializedRuntimeFilterCastAllocationFailureFallsBackToPass(t *testing.T) {
	mp, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	proc.SetMessageBoard(message.NewMessageBoard())

	sourceType := types.T_int64.ToType()
	probeType := types.T_int32.ToType()
	spec := makeSerializedRuntimeFilterSpec(
		t, proc, 106, 100, []types.Type{probeType}, false)
	spec.BuildExpr.GetF().Args[0] = makeSerializedRuntimeFilterCastExpr(
		t, proc, 0, sourceType, probeType)
	arg := &HashBuild{
		Conditions:        []*plan.Expr{newExpr(0, sourceType)},
		RuntimeFilterSpec: spec,
	}
	arg.OpAnalyzer = process.NewAnalyzer(0, false, false, "hash build")
	budget := process.MustNewExecutionResourceBudget(64<<20, 64<<20)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	installTestExecutionResourceBudget(t, arg, generation)
	arg.ctr.hashmapBuilder.InputBatchRowCount = 1
	arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{
		testutil.MakeInt64Vector([]int64{1}, nil, mp),
	}
	arg.ctr.hashmapBuilder.uniqueKeys.first.mp = mp

	service := proc.GetService()
	rt := moruntime.ServiceRuntime(service)
	original, hadOriginal := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion8)
	t.Cleanup(func() {
		if hadOriginal {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, original)
		} else {
			rt.SetGlobalVariables(
				moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})

	var filler []byte
	defer func() {
		if filler != nil {
			mp.Free(filler)
		}
		arg.ctr.hashmapBuilder.Free(proc)
		require.Zero(t, generation.Used())
		generation.Close()
		proc.GetMessageBoard().Reset()
		proc.Free()
		require.Zero(t, mp.CurrNB())
	}()
	filler, err = mp.Alloc(int(mp.Cap()-mp.CurrNB()), true)
	require.NoError(t, err)
	require.Equal(t, mp.Cap(), mp.CurrNB())

	require.NoError(t, arg.handleRuntimeFilter(proc))
	require.True(t, arg.ctr.runtimeFilterDone)
	require.False(t, arg.ctr.runtimeFilterIn)
	require.Nil(t, arg.ctr.hashmapBuilder.uniqueKeys.first.vecs)
	require.Zero(t, generation.RejectCount())
	require.Zero(t, generation.Used())
	require.NotZero(t, generation.Peak())
	extra := arg.OpAnalyzer.GetOpStats().ExtraStats
	require.Equal(t, int64(1),
		extra["HashBuildRuntimeFilterAllocationFallbacks"])
	require.Zero(t, extra["HashBuildRuntimeFilterBudgetFallbacks"])

	receiver := message.NewMessageReceiver(
		[]int32{spec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		proc.GetMessageBoard(),
	)
	messages, done, err := receiver.ReceiveMessage(false, proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, messages, 1)
	runtimeFilter := messages[0].(message.RuntimeFilterMessage)
	require.Equal(t, int32(message.RuntimeFilter_PASS), runtimeFilter.Typ)
	require.Zero(t, runtimeFilter.Card)
	require.Empty(t, runtimeFilter.Data)
}

func makeSerializedRuntimeFilterCastExpr(
	t *testing.T,
	proc *process.Process,
	slot int32,
	sourceType, targetType types.Type,
) *plan.Expr {
	t.Helper()
	expr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "cast", []*plan.Expr{
		newExpr(slot, sourceType),
		{
			Typ:  *runtimeFilterPlanType(targetType),
			Expr: &plan.Expr_T{T: &plan.TargetType{}},
		},
	})
	require.NoError(t, err)
	return expr
}

func TestSerializedRuntimeFilterNarrowingExecution(t *testing.T) {
	for _, test := range []struct {
		name       string
		wide       []int64
		direct     []int32
		expectedRF int32
	}{
		{
			name:       "mixed cast and direct components follow tuple order",
			wide:       []int64{1, 2},
			direct:     []int32{11, 12},
			expectedRF: message.RuntimeFilter_IN,
		},
		{
			name:       "out of range cast fails open",
			wide:       []int64{math.MaxInt32 + 1},
			direct:     []int32{11},
			expectedRF: message.RuntimeFilter_PASS,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			wideType := types.T_int64.ToType()
			narrowType := types.T_int32.ToType()
			conditions := []*plan.Expr{
				newExpr(0, wideType),
				newExpr(1, narrowType),
			}
			tc := newTestCase(
				t, []types.Type{wideType, narrowType},
				conditions,
			)
			spec := makeSerializedRuntimeFilterSpec(
				t, tc.proc, 206, 100,
				[]types.Type{narrowType, narrowType}, false)
			// The tuple contract follows probe/primary-key order: direct slot 1
			// first, then narrowed slot 0. This is intentionally different from
			// the physical HashBuild condition order.
			spec.BuildExpr.GetF().Args[0] = newExpr(1, narrowType)
			spec.BuildExpr.GetF().Args[1] = makeSerializedRuntimeFilterCastExpr(
				t, tc.proc, 0, wideType, narrowType)
			tc.arg.RuntimeFilterSpec = spec
			tc.arg.ctr.hashmapBuilder.InputBatchRowCount = len(test.wide)
			budget := process.MustNewExecutionResourceBudget(1<<20, 1<<20)
			generation, err := budget.OpenGeneration(1)
			require.NoError(t, err)
			installTestExecutionResourceBudget(t, tc.arg, generation)
			tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{
				testutil.MakeInt64Vector(test.wide, nil, tc.proc.Mp()),
				testutil.MakeInt32Vector(test.direct, nil, tc.proc.Mp()),
			}
			tc.arg.ctr.hashmapBuilder.uniqueKeys.first.mp = tc.proc.Mp()

			service := tc.proc.GetService()
			rt := moruntime.ServiceRuntime(service)
			original, hadOriginal := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion8)
			t.Cleanup(func() {
				if hadOriginal {
					rt.SetGlobalVariables(moruntime.MOProtocolVersion, original)
				} else {
					rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
				}
			})

			require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
			require.True(t, tc.arg.ctr.runtimeFilterDone)
			require.Nil(t, tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs)

			receiver := message.NewMessageReceiver(
				[]int32{spec.Tag},
				message.AddrBroadCastOnCurrentCN(),
				tc.proc.GetMessageBoard(),
			)
			msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
			require.NoError(t, err)
			require.False(t, done)
			require.Len(t, msgs, 1)
			runtimeFilter := msgs[0].(message.RuntimeFilterMessage)
			require.Equal(t, test.expectedRF, runtimeFilter.Typ)

			if test.expectedRF == message.RuntimeFilter_IN {
				require.Equal(t, int32(len(test.wide)), runtimeFilter.Card)
				payload := vector.NewVec(types.T_any.ToType(), tc.proc.Mp())
				require.NoError(t, payload.UnmarshalBinary(runtimeFilter.Data))
				require.Equal(t, len(test.wide), payload.Length())
				expected := make(map[string]struct{}, len(test.wide))
				packer := types.NewPacker()
				for i := range test.wide {
					packer.Reset()
					packer.EncodeInt32(test.direct[i])
					packer.EncodeInt32(int32(test.wide[i]))
					expected[string(packer.GetBuf())] = struct{}{}
				}
				packer.Close()
				for i := 0; i < payload.Length(); i++ {
					delete(expected, string(payload.GetBytesAt(i)))
				}
				require.Empty(t, expected)
				payload.Free(tc.proc.Mp())
			} else {
				require.Zero(t, runtimeFilter.Card)
				require.Empty(t, runtimeFilter.Data)
			}

			runtimeFilter.Destroy()
			require.Zero(t, generation.Used(), "payload, temporary cast vectors, and executors must release their account")
			generation.Close()
			tc.proc.Free()
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
	}
}

func TestSerializedRuntimeFilterUsesTightBudgetAndProducesIn(t *testing.T) {
	const rowCount = 1000
	componentType := types.T_int32.ToType()
	conditions := []*plan.Expr{
		newExpr(0, componentType),
		newExpr(1, componentType),
	}
	tc := newTestCase(
		t, []types.Type{componentType, componentType},
		conditions,
	)
	spec := makeSerializedRuntimeFilterSpec(
		t, tc.proc, 106, rowCount+1,
		[]types.Type{componentType, componentType}, true)
	tc.arg.RuntimeFilterSpec = spec
	tc.arg.ctr.hashmapBuilder.InputBatchRowCount = rowCount
	budget := process.MustNewExecutionResourceBudget(512<<10, 512<<10)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	installTestExecutionResourceBudget(t, tc.arg, generation)

	first := make([]int32, rowCount)
	second := make([]int32, rowCount)
	for i := range first {
		first[i] = int32(i)
		second[i] = int32(i * 2)
	}
	tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{
		testutil.MakeInt32Vector(first, nil, tc.proc.Mp()),
		testutil.MakeInt32Vector(second, nil, tc.proc.Mp()),
	}
	tc.arg.ctr.hashmapBuilder.uniqueKeys.first.mp = tc.proc.Mp()

	service := tc.proc.GetService()
	rt := moruntime.ServiceRuntime(service)
	original, hadOriginal := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	rt.SetGlobalVariables(
		moruntime.MOProtocolVersion, defines.MORPCVersion8)
	t.Cleanup(func() {
		if hadOriginal {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, original)
		} else {
			rt.SetGlobalVariables(
				moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})

	// The generic VARCHAR(max) estimator would request roughly 64 MiB for
	// these tiny tuples. The tuple-specific bound must fit comfortably here.
	require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
	require.True(t, tc.arg.ctr.runtimeFilterDone)
	require.True(t, tc.arg.ctr.runtimeFilterIn)
	require.Nil(t, tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs)
	require.Less(t, generation.Peak(), uint64(512<<10))

	receiver := message.NewMessageReceiver(
		[]int32{spec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard(),
	)
	msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, msgs, 1)
	runtimeFilter, ok := msgs[0].(message.RuntimeFilterMessage)
	require.True(t, ok)
	require.Equal(t, int32(message.RuntimeFilter_IN), runtimeFilter.Typ)
	require.Equal(t, int32(rowCount), runtimeFilter.Card)

	payload := vector.NewVec(types.T_any.ToType(), tc.proc.Mp())
	require.NoError(t, payload.UnmarshalBinary(runtimeFilter.Data))
	require.Equal(t, types.T_varchar, payload.GetType().Oid)
	require.True(t, payload.GetSorted(),
		"the serialized runtime-filter producer must publish sorted metadata")
	require.Equal(t, rowCount, payload.Length())

	expected := make(map[string]struct{}, 2)
	packer := types.NewPacker()
	for _, row := range []int{0, rowCount - 1} {
		packer.Reset()
		packer.EncodeInt32(first[row])
		packer.EncodeInt32(second[row])
		expected[string(packer.GetBuf())] = struct{}{}
	}
	packer.Close()
	for i := 0; i < payload.Length(); i++ {
		delete(expected, string(payload.GetBytesAt(i)))
	}
	require.Empty(t, expected)

	payload.Free(tc.proc.Mp())
	runtimeFilter.Destroy()
	require.Zero(t, generation.Used())
	generation.Close()
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestSerializedRuntimeFilterScratchUsesPhysicalAccount(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	componentType := types.T_varchar.ToType()
	spec := makeSerializedRuntimeFilterSpec(
		t, proc, 107, 2, []types.Type{componentType}, false)
	arg := &HashBuild{RuntimeFilterSpec: spec}
	budget := process.MustNewExecutionResourceBudget(450<<10, 450<<10)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	installTestExecutionResourceBudget(t, arg, generation)

	value := strings.Repeat("x", 300<<10)
	arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{
		testutil.MakeVarcharVector([]string{value}, nil, proc.Mp()),
	}
	arg.ctr.hashmapBuilder.uniqueKeys.first.mp = proc.Mp()
	arg.ctr.hashmapBuilder.InputBatchRowCount = 1

	data, release, rows, usable, err :=
		arg.materializeSerializedRuntimeFilter(
			proc,
			spec,
			[]types.Type{componentType},
			1,
		)
	require.ErrorIs(t, err, process.ErrExecutionResourceAdmission)
	require.Equal(t, runtimefilter.OptionalFallbackBudgetAdmission,
		runtimefilter.ClassifyOptionalFallback(err))
	require.Nil(t, data)
	require.Nil(t, release)
	require.Zero(t, rows)
	require.False(t, usable)
	require.Equal(t, uint64(1), generation.RejectCount())
	require.Zero(t, generation.Used())
	require.NotZero(t, generation.Peak())

	arg.ctr.hashmapBuilder.Free(proc)
	generation.Close()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestSerializedRuntimeFilterBoundsObserveCancellation(t *testing.T) {
	tc := newTestCase(t, nil, nil)
	vec := testutil.MakeInt32Vector([]int32{1}, nil, tc.proc.Mp())
	ctx, cancel := context.WithCancel(tc.proc.Ctx)
	tc.proc.Ctx = ctx
	cancel()

	_, _, err := serializedRuntimeFilterBounds(
		tc.proc, []*vector.Vector{vec}, []int{0}, 1, false)
	require.ErrorIs(t, err, context.Canceled)

	vec.Free(tc.proc.Mp())
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestSerializedRuntimeFilterActualComponentMismatchFailsOpen(t *testing.T) {
	declaredType := types.New(types.T_decimal64, 18, 2)
	actualType := types.New(types.T_decimal64, 18, 3)
	tc := newTestCase(
		t, []types.Type{declaredType},
		[]*plan.Expr{newExpr(0, declaredType)},
	)
	spec := makeSerializedRuntimeFilterSpec(
		t, tc.proc, 107, 100, []types.Type{declaredType}, false)
	tc.arg.RuntimeFilterSpec = spec
	tc.arg.ctr.hashmapBuilder.InputBatchRowCount = 1
	actual := vector.NewVec(actualType, tc.proc.Mp())
	require.NoError(t, vector.AppendFixed(
		actual, types.Decimal64(1000), false, tc.proc.Mp()))
	tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{actual}
	tc.arg.ctr.hashmapBuilder.uniqueKeys.first.mp = actual.MPool()

	service := tc.proc.GetService()
	rt := moruntime.ServiceRuntime(service)
	original, hadOriginal := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	rt.SetGlobalVariables(
		moruntime.MOProtocolVersion, defines.MORPCVersion8)
	t.Cleanup(func() {
		if hadOriginal {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, original)
		} else {
			rt.SetGlobalVariables(
				moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})

	require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
	receiver := message.NewMessageReceiver(
		[]int32{spec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard(),
	)
	msgs, _, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Equal(t, int32(message.RuntimeFilter_PASS),
		msgs[0].(message.RuntimeFilterMessage).Typ)

	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestSerializedRuntimeFilterMetadataMismatchFailsOpen(t *testing.T) {
	rt := moruntime.ServiceRuntime("")
	original, hadOriginal := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	rt.SetGlobalVariables(
		moruntime.MOProtocolVersion, defines.MORPCVersion8)
	t.Cleanup(func() {
		if hadOriginal {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, original)
		} else {
			rt.SetGlobalVariables(
				moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})

	for _, test := range []struct {
		name   string
		full   bool
		mutate func(*plan.RuntimeFilterSpec)
	}{
		{
			name: "function identity",
			mutate: func(spec *plan.RuntimeFilterSpec) {
				spec.BuildExpr.GetF().Func.Obj++
			},
		},
		{
			name: "serial cannot drive prefix consumer",
			mutate: func(spec *plan.RuntimeFilterSpec) {
				spec.MatchPrefix = true
			},
		},
		{
			name: "serial full requires prefix consumer",
			full: true,
			mutate: func(spec *plan.RuntimeFilterSpec) {
				spec.MatchPrefix = false
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			componentType := types.T_int32.ToType()
			tc := newTestCase(
				t, []types.Type{componentType},
				[]*plan.Expr{newExpr(0, componentType)},
			)
			spec := makeSerializedRuntimeFilterSpec(
				t, tc.proc, 108, 100,
				[]types.Type{componentType}, test.full)
			test.mutate(spec)
			tc.arg.RuntimeFilterSpec = spec
			tc.arg.ctr.hashmapBuilder.InputBatchRowCount = 1
			tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{
				testutil.MakeInt32Vector(
					[]int32{1}, nil, tc.proc.Mp()),
			}
			tc.arg.ctr.hashmapBuilder.uniqueKeys.first.mp = tc.proc.Mp()

			require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
			receiver := message.NewMessageReceiver(
				[]int32{spec.Tag},
				message.AddrBroadCastOnCurrentCN(),
				tc.proc.GetMessageBoard(),
			)
			msgs, _, err := receiver.ReceiveMessage(
				false, tc.proc.Ctx)
			require.NoError(t, err)
			require.Len(t, msgs, 1)
			require.Equal(t, int32(message.RuntimeFilter_PASS),
				msgs[0].(message.RuntimeFilterMessage).Typ)

			tc.proc.Free()
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
	}
}

func TestRuntimeFilterMarshalBudgetAdmissionFallsBackToPass(t *testing.T) {
	tests := []struct {
		name       string
		wide       bool
		membership bool
		mustApply  bool
		wantErr    bool
	}{
		{name: "in"},
		{name: "wide binary key in", wide: true},
		{name: "unique join keys", membership: true},
		{name: "required unique join keys", membership: true, mustApply: true, wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			typ := types.T_int32.ToType()
			if test.wide {
				typ = types.T_varchar.ToType()
			}
			tc := newTestCase(t, []types.Type{typ}, []*plan.Expr{newExpr(0, typ)})
			if test.membership {
				// A non-integer key publishes the collected unique keys.
				tc.arg.Conditions = []*plan.Expr{newExpr(0, types.T_varchar.ToType())}
			}
			var generation *process.ExecutionResourceGeneration
			t.Cleanup(func() {
				tc.arg.Free(tc.proc, false, nil)
				tc.proc.GetMessageBoard().Reset()
				if generation != nil {
					generation.Close()
				}
				tc.proc.Free()
				require.Zero(t, tc.proc.Mp().CurrNB())
			})
			spec := &plan.RuntimeFilterSpec{
				Tag:                 101,
				UpperLimit:          100,
				BuildExpr:           newExpr(0, typ),
				UseMembershipFilter: test.membership,
				MustApply:           test.mustApply,
				KeyEncoding:         plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
				ProbeType:           runtimeFilterPlanType(typ),
			}
			if test.membership {
				spec.BuildExpr = nil
			}
			tc.arg.RuntimeFilterSpec = spec
			tc.arg.OpAnalyzer = process.NewAnalyzer(0, false, false, "hash build")
			tc.arg.ctr.hashmapBuilder.InputBatchRowCount = 1
			budget := process.MustNewExecutionResourceBudget(1, 1)
			var err error
			generation, err = budget.OpenGeneration(1)
			require.NoError(t, err)
			installTestExecutionResourceBudget(t, tc.arg, generation)
			if test.wide {
				tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{
					testutil.MakeVarcharVector([]string{strings.Repeat("x", 8192)}, nil, tc.proc.Mp()),
				}
				tc.arg.ctr.hashmapBuilder.uniqueKeys.first.mp = tc.proc.Mp()
			} else {
				tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{
					testutil.MakeInt32Vector([]int32{1}, nil, tc.proc.Mp()),
				}
				tc.arg.ctr.hashmapBuilder.uniqueKeys.first.mp = tc.proc.Mp()
			}

			handleErr := tc.arg.handleRuntimeFilter(tc.proc)
			if test.wantErr {
				require.Error(t, handleErr)
			} else {
				require.NoError(t, handleErr)
			}
			require.True(t, tc.arg.ctr.runtimeFilterDone)
			require.False(t, tc.arg.ctr.runtimeFilterIn)
			require.Nil(t, tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs)
			require.Zero(t, generation.Used())
			require.Equal(t, uint64(1), generation.RejectCount())

			receiver := message.NewMessageReceiver(
				[]int32{spec.Tag}, message.AddrBroadCastOnCurrentCN(), tc.proc.GetMessageBoard())
			msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
			require.NoError(t, err)
			require.False(t, done)
			require.Len(t, msgs, 1)
			runtimeFilter, ok := msgs[0].(message.RuntimeFilterMessage)
			require.True(t, ok)
			require.Equal(t, int32(message.RuntimeFilter_PASS), runtimeFilter.Typ)
			require.Zero(t, runtimeFilter.Card)
			require.Empty(t, runtimeFilter.Data)

			extra := tc.arg.OpAnalyzer.GetOpStats().ExtraStats
			if test.mustApply {
				require.Zero(t, extra["HashBuildRuntimeFilterBudgetFallbacks"])
				require.Zero(t, extra["HashBuildRuntimeFilterAllocationFallbacks"])
			} else {
				require.Equal(t, int64(1), extra["HashBuildRuntimeFilterBudgetFallbacks"])
				require.Zero(t, extra["HashBuildRuntimeFilterAllocationFallbacks"])
				require.Greater(t, extra["HashBuildRuntimeFilterBudgetFallbackRequestedBytes"], int64(1))
				require.Zero(t, extra["HashBuildRuntimeFilterBudgetFallbackUsedBytes"])
				require.Equal(t, int64(1), extra["HashBuildRuntimeFilterBudgetFallbackCapBytes"])
			}

		})
	}
}

func TestRuntimeFilterMarshalUsesSinglePayloadBudget(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int32.ToType()},
		[]*plan.Expr{newExpr(0, types.T_int32.ToType())})
	vec := testutil.MakeInt32Vector([]int32{1, 2, 3, 4}, nil, tc.proc.Mp())
	budget := process.MustNewExecutionResourceBudget(1<<20, 1<<20)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	installTestExecutionResourceBudget(t, tc.arg, generation)

	data, release, err := tc.arg.ctr.hashmapBuilder.marshalRuntimeFilterVector(vec, tc.proc.Mp())
	require.NoError(t, err)
	require.NotEmpty(t, data)
	require.Equal(t, uint64(cap(data)), generation.Peak())
	require.Equal(t, uint64(cap(data)), generation.Used())
	require.NotNil(t, release)
	release()
	require.Zero(t, generation.Used())

	vec.Free(tc.proc.Mp())
	generation.Close()
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestRuntimeFilterMarshalSinglePayloadCoversVarlenaPeak(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_varchar.ToType()},
		[]*plan.Expr{newExpr(0, types.T_varchar.ToType())})
	values := make([]string, 128)
	for i := range values {
		values[i] = strings.Repeat("x", 1024+i)
	}
	vec := testutil.MakeVarcharVector(values, nil, tc.proc.Mp())
	budget := process.MustNewExecutionResourceBudget(1<<20, 1<<20)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	installTestExecutionResourceBudget(t, tc.arg, generation)

	data, release, err := tc.arg.ctr.hashmapBuilder.marshalRuntimeFilterVector(vec, tc.proc.Mp())
	require.NoError(t, err)
	require.NotEmpty(t, data)
	require.Equal(t, uint64(cap(data)), generation.Peak())
	require.Equal(t, uint64(cap(data)), generation.Used())
	release()
	require.Zero(t, generation.Used())

	vec.Free(tc.proc.Mp())
	generation.Close()
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestRuntimeFilterMarshalAccountedPayloadMessageLifecycle(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_varchar.ToType()},
		[]*plan.Expr{newExpr(0, types.T_varchar.ToType())})
	vec := testutil.MakeVarcharVector(
		[]string{strings.Repeat("x", 4<<10), strings.Repeat("y", 8<<10)},
		nil,
		tc.proc.Mp(),
	)

	const limit = uint64(1 << 20)
	budget := process.MustNewExecutionResourceBudget(limit, limit)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(1, 16)
	require.NoError(t, err)
	account, err := registry.OpenWithController(2*limit, generation)
	require.NoError(t, err)
	tc.arg.NeedHashMap = true
	replaceTestHashBuildAllocation(t, tc.arg, account)
	tc.arg.ctr.hashmapBuilder.setBudget(generation)

	data, release, err := tc.arg.ctr.hashmapBuilder.marshalRuntimeFilterVector(
		vec,
		tc.proc.Mp(),
	)
	require.NoError(t, err)
	require.NotEmpty(t, data)
	require.NotNil(t, release)
	snapshot := account.Snapshot()
	require.Positive(t, snapshot.Used)
	require.Equal(t, snapshot.Used, generation.Used())

	spec := &plan.RuntimeFilterSpec{Tag: 103}
	runtimeFilter := message.RuntimeFilterMessage{
		Tag:  spec.Tag,
		Typ:  message.RuntimeFilter_IN,
		Card: 2,
		Data: data,
	}
	runtimeFilter.SetMemoryRelease(release)
	message.SendRuntimeFilter(runtimeFilter, spec, tc.proc.GetMessageBoard())
	require.True(t, tc.proc.GetMessageBoard().CloseAndDrain())
	require.Zero(t, account.Snapshot().Used)
	require.Zero(t, generation.Used())
	vec.Free(tc.proc.Mp())

	require.NoError(t, tc.arg.ClearAllocationAccount(account))
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
	generation.Close()
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestRuntimeFilterMarshalAccountedOneByteShortFallsBackToPass(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int32.ToType()},
		[]*plan.Expr{newExpr(0, types.T_int32.ToType())})
	vec := testutil.MakeInt32Vector([]int32{1, 2, 3, 4}, nil, tc.proc.Mp())
	size, err := vec.MarshalBinarySize()
	require.NoError(t, err)
	capacity, ok := mpool.GrowCapacity(0, int64(size))
	require.True(t, ok)
	require.Positive(t, capacity)
	vec.Free(tc.proc.Mp())

	limit := uint64(capacity - 1)
	budget := process.MustNewExecutionResourceBudget(limit, limit)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(1, 16)
	require.NoError(t, err)
	account, err := registry.OpenWithController(2*limit, generation)
	require.NoError(t, err)
	tc.arg.NeedHashMap = true
	replaceTestHashBuildAllocation(t, tc.arg, account)
	tc.arg.ctr.hashmapBuilder.setBudget(generation)
	tc.arg.RuntimeFilterSpec = rawRuntimeFilterSpec(
		104, 100, types.T_int32.ToType())
	tc.arg.OpAnalyzer = process.NewAnalyzer(0, false, false, "hash build")
	tc.arg.ctr.hashmapBuilder.InputBatchRowCount = 4
	tc.arg.ctr.hashmapBuilder.uniqueKeys.first.vecs = []*vector.Vector{
		testutil.MakeInt32Vector([]int32{1, 2, 3, 4}, nil, tc.proc.Mp()),
	}
	tc.arg.ctr.hashmapBuilder.uniqueKeys.first.mp = tc.proc.Mp()

	require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
	require.Zero(t, account.Snapshot().Used)
	require.Zero(t, generation.Used())
	require.Equal(t, int64(1),
		tc.arg.OpAnalyzer.GetOpStats().ExtraStats["HashBuildRuntimeFilterBudgetFallbacks"])

	receiver := message.NewMessageReceiver(
		[]int32{tc.arg.RuntimeFilterSpec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard(),
	)
	msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, msgs, 1)
	runtimeFilter, ok := msgs[0].(message.RuntimeFilterMessage)
	require.True(t, ok)
	require.Equal(t, int32(message.RuntimeFilter_PASS), runtimeFilter.Typ)
	require.Empty(t, runtimeFilter.Data)

	require.True(t, tc.proc.GetMessageBoard().CloseAndDrain())
	require.NoError(t, tc.arg.ClearAllocationAccount(account))
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
	generation.Close()
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestSpilledBuildRuntimeFilterPassesInsteadOfDropping(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int32.ToType()},
		[]*plan.Expr{newExpr(0, types.T_int32.ToType())})
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{
		Tag:        106,
		UpperLimit: 100,
		Expr:       newExpr(0, types.T_int32.ToType()),
	}
	tc.arg.ctr.hashmapBuilder.InputBatchRowCount = 1
	tc.arg.ctr.spillBundle = &spillFileBundle{}

	require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
	receiver := message.NewMessageReceiver(
		[]int32{tc.arg.RuntimeFilterSpec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		tc.proc.GetMessageBoard(),
	)
	msgs, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, msgs, 1)
	runtimeFilter, ok := msgs[0].(message.RuntimeFilterMessage)
	require.True(t, ok)
	require.Equal(t, int32(message.RuntimeFilter_PASS), runtimeFilter.Typ)
	require.Empty(t, runtimeFilter.Data)

	tc.arg.Free(tc.proc, false, nil)
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestHashBuildMultipleTypes(t *testing.T) {
	tests := []struct {
		name string
		typ  types.Type
	}{
		{"int16", types.T_int16.ToType()},
		{"int32", types.T_int32.ToType()},
		{"int64", types.T_int64.ToType()},
		{"uint8", types.T_uint8.ToType()},
		{"varchar", types.T_varchar.ToType()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tc := newTestCase(t, []types.Type{tt.typ}, []*plan.Expr{newExpr(0, tt.typ)})
			err := tc.marg.Prepare(tc.proc)
			require.NoError(t, err)
			err = tc.arg.Prepare(tc.proc)
			require.NoError(t, err)
			tc.arg.SetChildren([]vm.Operator{tc.marg})
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(newBatch(tc.types, tc.proc, Rows), nil, tc.proc.Mp())
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, tc.proc.Mp())
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
			ok, err := vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			require.Equal(t, vm.ExecStop, ok.Status)
			tc.arg.Free(tc.proc, false, nil)
			tc.proc.Free()
		})
	}
}

func TestHashBuildNullable(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int32.ToType()}, []*plan.Expr{newExpr(0, types.T_int32.ToType())})
	bat := testutil.NewBatchWithNulls(tc.types, false, int(Rows), tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(bat, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	t.Cleanup(func() {
		tc.arg.Free(tc.proc, false, nil)
		tc.marg.Reset(tc.proc, false, nil)
		tc.marg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
		require.Zero(t, tc.proc.Mp().OnHeapCurrNB())
	})
	require.Equal(t, 10, bat.RowCount())
	require.Equal(t, 5, bat.Vecs[0].GetNulls().Count())
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))
	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	require.Nil(t, result.Batch)

	published, err := message.ReceiveJoinMapResult(tc.arg.JoinMapTag, false, 0, tc.proc.GetMessageBoard(), tc.proc.Ctx)
	require.NoError(t, err)
	require.True(t, published.IsSuccess())
	joinMap := published.JoinMap()
	require.NotNil(t, joinMap)
	t.Cleanup(joinMap.Free)
	require.Equal(t, int64(10), joinMap.GetRowCount())
	require.Equal(t, uint64(5), joinMap.GetGroupCount(), "NULL keys must not create hash groups")
}

func TestHashBuildEmptyBatch(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int32.ToType()}, []*plan.Expr{newExpr(0, types.T_int32.ToType())})
	err := tc.marg.Prepare(tc.proc)
	require.NoError(t, err)
	err = tc.arg.Prepare(tc.proc)
	require.NoError(t, err)
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
	ok, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, ok.Status)
	tc.arg.Free(tc.proc, false, nil)
	tc.proc.Free()
}

func TestHashBuildHashOnPK(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int32.ToType()}, []*plan.Expr{newExpr(0, types.T_int32.ToType())})
	tc.arg.HashOnPK = true
	err := tc.marg.Prepare(tc.proc)
	require.NoError(t, err)
	err = tc.arg.Prepare(tc.proc)
	require.NoError(t, err)
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(newBatch(tc.types, tc.proc, Rows), nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
	ok, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, ok.Status)
	tc.arg.Free(tc.proc, false, nil)
	tc.proc.Free()
}

// TestHashBuildRuntimeFilterWithNulls verifies that NULLs in the build side
// don't corrupt the runtime filter. Before the fix, InplaceSort reordered
// data but NOT the null bitmap, corrupting the serialized filter.
func TestHashBuildRuntimeFilterWithNulls(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.SetMessageBoard(message.NewMessageBoard())
	proc.Reg.MergeReceivers = make([]*process.WaitRegister, 1)
	proc.Reg.MergeReceivers[0] = &process.WaitRegister{
		Ch2: make(chan process.PipelineSignal, 10),
	}

	arg := &HashBuild{
		JoinMapTag:    1,
		JoinMapRefCnt: 1,
		Conditions: []*plan.Expr{
			newExpr(0, types.T_int32.ToType()),
		},
		NeedHashMap:       true,
		RuntimeFilterSpec: rawRuntimeFilterSpec(1, 10000, types.T_int32.ToType()),
	}
	installTestHashBuildAllocation(t, arg)

	err := arg.Prepare(proc)
	require.NoError(t, err)

	// Create a batch with NULLs at every even index.
	bat := testutil.NewBatchWithNulls(
		[]types.Type{types.T_int32.ToType()}, false, 10, proc.Mp(),
	)
	proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(bat, nil, proc.Mp())
	proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, proc.Mp())
	proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, proc.Mp())

	marg := &merge.Merge{}
	err = marg.Prepare(proc)
	require.NoError(t, err)
	arg.SetChildren([]vm.Operator{marg})

	ok, err := vm.Exec(arg, proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, ok.Status)

	arg.Free(proc, false, nil)
	proc.Free()
}

// TestHashBuildRuntimeFilterWithNullsHashOnPK tests the hashOnPK path
// where UniqueJoinKeys include NULLs from UnionBatch.
func TestHashBuildRuntimeFilterWithNullsHashOnPK(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.SetMessageBoard(message.NewMessageBoard())
	proc.Reg.MergeReceivers = make([]*process.WaitRegister, 1)
	proc.Reg.MergeReceivers[0] = &process.WaitRegister{
		Ch2: make(chan process.PipelineSignal, 10),
	}

	arg := &HashBuild{
		JoinMapTag:    1,
		JoinMapRefCnt: 1,
		HashOnPK:      true,
		Conditions: []*plan.Expr{
			newExpr(0, types.T_int32.ToType()),
		},
		NeedHashMap:       true,
		RuntimeFilterSpec: rawRuntimeFilterSpec(1, 10000, types.T_int32.ToType()),
	}
	installTestHashBuildAllocation(t, arg)

	err := arg.Prepare(proc)
	require.NoError(t, err)

	bat := testutil.NewBatchWithNulls(
		[]types.Type{types.T_int32.ToType()}, false, 10, proc.Mp(),
	)
	proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(bat, nil, proc.Mp())
	proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, proc.Mp())
	proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, proc.Mp())

	marg := &merge.Merge{}
	err = marg.Prepare(proc)
	require.NoError(t, err)
	arg.SetChildren([]vm.Operator{marg})

	ok, err := vm.Exec(arg, proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, ok.Status)

	arg.Free(proc, false, nil)
	proc.Free()
}

func TestBroadcastHashBuildParallelConsumersStayResident(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int32.ToType()}, []*plan.Expr{newExpr(0, types.T_int32.ToType())})
	tc.arg.IsShuffle = false
	tc.arg.JoinMapRefCnt = 2
	tc.arg.SpillThreshold = 1
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))

	build := batch.NewWithSize(1)
	build.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2, 3}, nil, tc.proc.Mp())
	build.SetRowCount(3)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(build, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())

	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)

	first, err := message.ReceiveJoinMapResult(
		tc.arg.JoinMapTag, false, 0, tc.proc.GetMessageBoard(), tc.proc.Ctx)
	require.NoError(t, err)
	second, err := message.ReceiveJoinMapResult(
		tc.arg.JoinMapTag, false, 0, tc.proc.GetMessageBoard(), tc.proc.Ctx)
	require.NoError(t, err)
	require.True(t, first.IsSuccess())
	require.True(t, second.IsSuccess())
	require.Same(t, first.JoinMap(), second.JoinMap())
	require.False(t, first.JoinMap().IsSpilled())
	require.Equal(t, int64(2), first.JoinMap().GetRefCount())
	require.Zero(t, tc.arg.OpAnalyzer.GetOpStats().ExtraStats["HashBuildSpillStarts"])

	first.JoinMap().Free()
	second.JoinMap().Free()
	tc.arg.Reset(tc.proc, false, nil)
	tc.arg.Free(tc.proc, false, nil)
	tc.marg.Reset(tc.proc, false, nil)
	tc.proc.Free()
}

func TestHashBuildRejectsSharedSpillPayload(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int32.ToType()}, []*plan.Expr{newExpr(0, types.T_int32.ToType())})
	tc.arg.IsShuffle = true
	tc.arg.ShuffleIdx = 0
	tc.arg.JoinMapRefCnt = 2
	tc.arg.SpillThreshold = 1
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: 2}
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))

	build := batch.NewWithSize(1)
	build.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2, 3}, nil, tc.proc.Mp())
	build.SetRowCount(3)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(build, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())

	_, buildErr := vm.Exec(tc.arg, tc.proc)
	require.ErrorContains(t, buildErr, "hash build spill requires exactly one consumer, got 2")

	first, err := message.ReceiveJoinMapResult(
		tc.arg.JoinMapTag, true, tc.arg.ShuffleIdx, tc.proc.GetMessageBoard(), tc.proc.Ctx)
	require.NoError(t, err)
	second, err := message.ReceiveJoinMapResult(
		tc.arg.JoinMapTag, true, tc.arg.ShuffleIdx, tc.proc.GetMessageBoard(), tc.proc.Ctx)
	require.NoError(t, err)
	require.True(t, first.IsBuildError())
	require.True(t, second.IsBuildError())
	require.Same(t, first.BuildError(), second.BuildError())

	tc.arg.Reset(tc.proc, true, buildErr)
	tc.marg.Reset(tc.proc, true, buildErr)
	budget, err := tc.proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	require.Zero(t, budget.Used())
	require.Zero(t, budget.SpillDiskUsed())
	require.Zero(t, budget.SpillFDUsed())
	tc.arg.Free(tc.proc, true, buildErr)
	tc.proc.Free()
}

func TestHashBuildRejectsNonPositiveJoinMapRefCountBeforeTransfer(t *testing.T) {
	for _, refCount := range []int32{0, -1} {
		t.Run(fmt.Sprintf("ref-%d", refCount), func(t *testing.T) {
			tc := newTestCase(
				t, []types.Type{types.T_int32.ToType()},
				[]*plan.Expr{newExpr(0, types.T_int32.ToType())},
			)
			tc.arg.JoinMapRefCnt = refCount
			tc.arg.SpillThreshold = math.MaxInt64
			tc.arg.SetChildren([]vm.Operator{tc.marg})
			require.NoError(t, tc.marg.Prepare(tc.proc))
			require.NoError(t, tc.arg.Prepare(tc.proc))
			account := tc.arg.ctr.hashmapBuilder.mapAllocationAccount

			build := batch.NewWithSize(1)
			build.Vecs[0] = testutil.MakeInt32Vector(
				[]int32{1, 2, 3}, nil, tc.proc.Mp(),
			)
			build.SetRowCount(3)
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(build, nil, tc.proc.Mp())
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())

			_, buildErr := vm.Exec(tc.arg, tc.proc)
			require.ErrorContains(t, buildErr, "invalid join map reference count")
			result, err := message.ReceiveJoinMapResult(
				tc.arg.JoinMapTag,
				false,
				0,
				tc.proc.GetMessageBoard(),
				tc.proc.Ctx,
			)
			require.NoError(t, err)
			require.True(t, result.IsBuildError())
			require.Nil(t, result.JoinMap())

			tc.arg.Reset(tc.proc, true, buildErr)
			tc.marg.Reset(tc.proc, true, buildErr)
			require.Zero(t, account.Snapshot().Used)
			tc.arg.Free(tc.proc, true, buildErr)
			tc.proc.Free()
		})
	}
}

func TestShuffleHashBuildAccountedSpillLifecycle(t *testing.T) {
	testAccountedSpillLifecycle(t, true)
}

func TestLocalDedupAccountedSpillLifecycle(t *testing.T) {
	testAccountedSpillLifecycle(t, false)
}

func testAccountedSpillLifecycle(t *testing.T, shuffle bool) {
	t.Helper()
	tc := newTestCase(
		t, []types.Type{types.T_int64.ToType()},
		[]*plan.Expr{newExpr(0, types.T_int64.ToType())},
	)
	tc.arg.IsShuffle = shuffle
	if !shuffle {
		tc.arg.LocalDedupSpill = true
		tc.arg.IsDedup = true
		tc.arg.NeedBatches = true
		tc.arg.DelColIdx = -1
		tc.arg.OnDuplicateAction = plan.Node_FAIL
	}
	tc.arg.ShuffleIdx = 0
	tc.arg.SpillThreshold = 1
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{
		Tag: tc.arg.JoinMapTag + 4_500,
	}
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	const limit = uint64(8 << 20)
	budget := process.MustNewExecutionResourceBudget(limit, limit)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(1, 256)
	require.NoError(t, err)
	account, err := registry.OpenWithController(limit, generation)
	require.NoError(t, err)
	replaceTestHashBuildAllocation(t, tc.arg, account)
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))
	tc.arg.ctr.hashmapBuilder.setBudget(generation)

	build := newBatch(tc.types, tc.proc, colexec.DefaultBatchSize)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(
		build,
		nil,
		tc.proc.Mp(),
	)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(
		nil,
		nil,
		tc.proc.Mp(),
	)
	_, err = vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Zero(t, generation.SpillFDUsed(),
		"queued initial-spill buckets must not retain file descriptors")
	result, err := message.ReceiveJoinMapResult(
		tc.arg.JoinMapTag,
		shuffle,
		tc.arg.ShuffleIdx,
		tc.proc.GetMessageBoard(),
		tc.proc.Ctx,
	)
	require.NoError(t, err)
	require.True(t, result.IsSuccess())
	jm := result.JoinMap()
	require.NotNil(t, jm)
	require.True(t, jm.IsSpilled())
	require.Equal(t, int64(colexec.DefaultBatchSize), jm.GetRowCount())
	payload, err := jm.TakeSpillBuildPayload()
	require.NoError(t, err)
	require.NoError(t, payload.Close())
	require.Zero(t, account.Snapshot().Used)
	require.Zero(t, generation.Used())
	require.Zero(t, generation.SpillDiskUsed())
	require.Zero(t, generation.SpillFDUsed())

	tc.arg.Reset(tc.proc, false, nil)
	tc.marg.Reset(tc.proc, false, nil)
	require.NoError(t, tc.arg.ClearAllocationAccount(account))
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
	tc.arg.Free(tc.proc, false, nil)
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

// TestHashBuildEndsReservationAfterLastInput leaves a partial tail that was
// reserved for a whole batch. The map must be published with the tail sized for
// its rows. A spill must return the headroom before it drains the batches.
func TestHashBuildEndsReservationAfterLastInput(t *testing.T) {
	const tailRows = 100
	for _, mode := range []string{"build", "direct", "spill"} {
		t.Run(mode, func(t *testing.T) {
			typ := types.T_int64.ToType()
			tc := newTestCase(t, []types.Type{typ}, []*plan.Expr{newExpr(0, typ)})
			tc.arg.NeedBatches = true
			tc.arg.DirectInput = mode == "direct"
			tc.arg.IsShuffle = !tc.arg.DirectInput
			tc.arg.ShuffleIdx = 0
			tc.arg.SpillThreshold = math.MaxInt64
			rows := []int{colexec.DefaultBatchSize, tailRows}
			if mode == "spill" {
				// A row count, crossed by the third input after the tail is
				// reserved.
				tc.arg.SpillThreshold = 2 * colexec.DefaultBatchSize
				rows = append(rows, colexec.DefaultBatchSize)
			}
			tc.arg.RuntimeFilterSpec = nil
			if tc.arg.IsShuffle {
				tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: tc.arg.JoinMapTag + 4_503}
			}
			inputs := make([]*batch.Batch, 0, len(rows))
			for _, n := range rows {
				inputs = append(inputs, newBatch(tc.types, tc.proc, int64(n)))
			}
			var account *mpool.AllocationAccount
			var registry *mpool.AllocationAccountRegistry
			var headroom []uint64 // charged without memory, before each input
			observe := func() {
				headroom = append(headroom, account.Snapshot().Used-registry.CommittedCapacity())
			}
			child := colexec.NewMockOperator().WithBatchs(inputs).
				WithBatchCallback(func(int) { observe() }).WithEndOfDataCallback(observe)
			tc.arg.SetChildren([]vm.Operator{child})

			const limit = uint64(8 << 20)
			budget := process.MustNewExecutionResourceBudget(limit, limit)
			generation, err := budget.OpenGeneration(1)
			require.NoError(t, err)
			registry, err = mpool.NewAllocationAccountRegistry(1, 256)
			require.NoError(t, err)
			account, err = registry.OpenWithController(limit, generation)
			require.NoError(t, err)
			replaceTestHashBuildAllocation(t, tc.arg, account)
			require.NoError(t, child.Prepare(tc.proc))
			require.NoError(t, tc.arg.Prepare(tc.proc))
			tc.arg.ctr.hashmapBuilder.setBudget(generation)

			_, err = vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			want := []uint64{0, 0, uint64(colexec.DefaultBatchSize * typ.TypeSize())}
			if mode == "spill" {
				want = append(want, 0)
			}
			require.Equal(t, want, headroom)
			result, err := message.ReceiveJoinMapResult(
				tc.arg.JoinMapTag, tc.arg.IsShuffle, tc.arg.ShuffleIdx, tc.proc.GetMessageBoard(), tc.proc.Ctx)
			require.NoError(t, err)
			require.True(t, result.IsSuccess())
			jm := result.JoinMap()
			require.Equal(t, mode == "spill", jm.IsSpilled())
			if mode == "spill" {
				payload, err := jm.TakeSpillBuildPayload()
				require.NoError(t, err)
				require.NoError(t, payload.Close())
			} else {
				batches := jm.GetBatches()
				require.Len(t, batches, 2)
				require.Equal(t, tailRows, batches[1].RowCount())
				require.Less(t, batches[1].Vecs[0].Capacity(), 2*tailRows)
				jm.Free()
			}
			require.Zero(t, account.Snapshot().Used)

			tc.arg.Reset(tc.proc, false, nil)
			require.NoError(t, tc.arg.ClearAllocationAccount(account))
			_, _, err = registry.CompleteTerminal(account)
			require.NoError(t, err)
			tc.arg.Free(tc.proc, false, nil)
			for _, in := range inputs {
				in.Clean(tc.proc.Mp())
			}
			tc.proc.Free()
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
	}
}

func TestShuffleHashBuildRetainsBroadcastConstNull(t *testing.T) {
	typ := types.T_varchar.ToType()
	tc := newTestCase(
		t, []types.Type{typ},
		[]*plan.Expr{newExpr(0, typ)},
	)
	tc.arg.IsShuffle = true
	tc.arg.ShuffleIdx = 0
	tc.arg.SpillThreshold = math.MaxInt64
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{
		Tag: tc.arg.JoinMapTag + 4_502,
	}
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))
	var (
		build   *batch.Batch
		joinMap *message.JoinMap
		execErr error
	)
	defer func() {
		if joinMap != nil {
			joinMap.Free()
		}
		if build != nil {
			build.Clean(tc.proc.Mp())
		}
		failed := execErr != nil
		tc.arg.Reset(tc.proc, failed, execErr)
		tc.marg.Reset(tc.proc, failed, execErr)
		tc.arg.Free(tc.proc, failed, execErr)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	}()

	constant, err := vector.NewConstBytes(
		typ, []byte(strings.Repeat("x", 64)), 1, tc.proc.Mp(),
	)
	require.NoError(t, err)
	constant.SetNull(0)
	build = batch.NewWithSize(1)
	build.Vecs[0] = constant
	build.SetRowCount(4)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(
		build, nil, tc.proc.Mp(),
	)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(
		nil, nil, tc.proc.Mp(),
	)

	_, execErr = vm.Exec(tc.arg, tc.proc)
	require.NoError(t, execErr)
	result, err := message.ReceiveJoinMapResult(
		tc.arg.JoinMapTag,
		true,
		tc.arg.ShuffleIdx,
		tc.proc.GetMessageBoard(),
		tc.proc.Ctx,
	)
	require.NoError(t, err)
	require.True(t, result.IsSuccess())
	joinMap = result.JoinMap()
	require.NotNil(t, joinMap)
	require.False(t, joinMap.IsSpilled())
	require.Equal(t, int64(4), joinMap.GetRowCount())
}

func TestShuffleHashBuildDirectSpillUsesActualAllocation(t *testing.T) {
	tc := newTestCase(
		t, []types.Type{types.T_int32.ToType(), types.T_int32.ToType()},
		nil,
	)
	tc.arg.Conditions = []*plan.Expr{makeIssue26454ConcatKey(t, tc.proc)}
	tc.arg.IsShuffle = true
	tc.arg.ShuffleIdx = 0
	tc.arg.SpillThreshold = 1
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{
		Tag: tc.arg.JoinMapTag + 4_501,
	}
	tc.arg.SetChildren([]vm.Operator{tc.marg})

	const (
		limit = uint64(8 << 20)
		rows  = 128
	)
	estimated, err := expressionRecoveryBytes(
		tc.proc,
		tc.arg.Conditions,
		rows,
		false,
	)
	require.NoError(t, err)
	require.Greater(t, estimated, limit,
		"fixture must exceed the conservative retained-recovery projection")

	budget := process.MustNewExecutionResourceBudget(limit, limit)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(1, 256)
	require.NoError(t, err)
	account, err := registry.OpenWithController(limit, generation)
	require.NoError(t, err)
	replaceTestHashBuildAllocation(t, tc.arg, account)
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))
	// Use the fixture's disk ledger too, independent of the host temporary filesystem.
	tc.arg.ctr.hashmapBuilder.setBudget(generation)

	build := newBatch(tc.types, tc.proc, rows)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(
		build,
		nil,
		tc.proc.Mp(),
	)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(
		nil,
		nil,
		tc.proc.Mp(),
	)
	_, err = vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Zero(t, generation.RejectCount(),
		"an unretained direct source must not hit the recovery projection gate")
	require.Less(t, generation.Peak(), limit)

	result, err := message.ReceiveJoinMapResult(
		tc.arg.JoinMapTag,
		true,
		tc.arg.ShuffleIdx,
		tc.proc.GetMessageBoard(),
		tc.proc.Ctx,
	)
	require.NoError(t, err)
	require.True(t, result.IsSuccess())
	jm := result.JoinMap()
	require.NotNil(t, jm)
	require.True(t, jm.IsSpilled())
	require.Equal(t, int64(rows), jm.GetRowCount())
	payload, err := jm.TakeSpillBuildPayload()
	require.NoError(t, err)
	require.NoError(t, payload.Close())
	require.Zero(t, account.Snapshot().Used)
	require.Zero(t, generation.Used())

	tc.arg.Reset(tc.proc, false, nil)
	tc.marg.Reset(tc.proc, false, nil)
	require.NoError(t, tc.arg.ClearAllocationAccount(account))
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
	tc.arg.Free(tc.proc, false, nil)
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestObserveExecutionResourceBudgetUsesGenerationSnapshot(t *testing.T) {
	budget := process.MustNewExecutionResourceBudget(1024, 1024)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(1, 4)
	require.NoError(t, err)
	account, err := registry.OpenWithController(2048, generation)
	require.NoError(t, err)
	mp := mpool.MustNewZero()
	allocation, err := mp.AllocAccounted(128, account, mpool.AllocationOwnerHashBuild, HashBuildAllocationSiteHashCell)
	require.NoError(t, err)
	_, err = mp.AllocAccounted(1024, account, mpool.AllocationOwnerHashBuild, HashBuildAllocationSiteHashCell)
	require.ErrorIs(t, err, process.ErrExecutionResourceAdmission)
	mp.Free(allocation)

	analyzer := process.NewAnalyzer(0, false, false, "hash build")
	observeExecutionResourceBudget(analyzer, generation.Snapshot())
	extra := analyzer.GetOpStats().ExtraStats
	require.Equal(t, int64(1024), extra["QueryHashBudgetCapBytes"])
	require.Equal(t, int64(128), extra["QueryHashBudgetPeakBytes"])
	require.Equal(t, int64(1), extra["QueryHashBudgetRejects"])
	require.Equal(t, int64(1), extra["QueryHashBudgetReserves"])

	// Sampling the same cumulative generation again must not double count.
	observeExecutionResourceBudget(analyzer, generation.Snapshot())
	require.Equal(t, int64(1), extra["QueryHashBudgetRejects"])
	generation.Close()
	account.Seal()
	_, err = registry.Finalize(account)
	require.NoError(t, err)
}

func TestHashBuildExpressionAllocationSiteLedger(t *testing.T) {
	require.Equal(t, uint8(98), uint8(executionResourceAllocationSiteExpressionData))
	require.Equal(t, uint8(99), uint8(executionResourceAllocationSiteExpressionArea))
}
