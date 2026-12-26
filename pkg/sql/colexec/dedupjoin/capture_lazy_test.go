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

package dedupjoin

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// newLazyCaptureFixture completes HashBuild and DedupJoin.build without
// probing. The capture and hash-build accounts are separate so capture
// allocation is measured independently of the build map and result batches.
func newLazyCaptureFixture(
	t *testing.T,
	proc *process.Process,
	probeBatches []*batch.Batch,
	captureLimit uint64,
) (*DedupJoin, *hashbuild.HashBuild, *mpool.AllocationAccount, *mpool.AllocationAccount) {
	t.Helper()
	typ := types.T_int32.ToType()
	conditions := [][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}}
	tag++
	joinMapTag := tag

	buildBat := makeInt32Batch(
		proc.Mp(),
		[][]int32{{10, 20, 30}, {0, 0, 0}},
		[][]uint64{nil, {0, 1, 2}},
	)
	dedupArg := &DedupJoin{
		LeftTypes:  []types.Type{typ, typ},
		RightTypes: []types.Type{typ, typ},
		Conditions: conditions,
		Result: []colexec.ResultPos{
			colexec.NewResultPos(1, 0),
			colexec.NewResultPos(1, 1),
		},
		OnDuplicateAction:               plan.Node_FAIL,
		OldColCapturePlaceholderIdxList: []int32{1},
		OldColCaptureProbeIdxList:       []int32{1},
		JoinMapTag:                      joinMapTag,
	}
	buildArg := &hashbuild.HashBuild{
		NeedHashMap:   true,
		NeedBatches:   true,
		Conditions:    conditions[1],
		IsDedup:       true,
		DelColIdx:     -1,
		JoinMapTag:    joinMapTag,
		JoinMapRefCnt: 1,
	}

	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	captureAccount, err := registry.Open(captureLimit)
	require.NoError(t, err)
	require.NoError(t, dedupArg.SetAllocationAccount(captureAccount))
	buildAccount := installTestAllocation(t, buildArg)

	freeTestChildren(buildArg)
	buildArg.Children = nil
	buildArg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{buildBat}))
	freeTestChildren(dedupArg)
	dedupArg.Children = nil
	dedupArg.AppendChild(colexec.NewMockOperator().WithBatchs(probeBatches))

	t.Cleanup(proc.Free)
	t.Cleanup(func() {
		dedupArg.Free(proc, false, nil)
		freeTestChildren(dedupArg)
		buildArg.Free(proc, false, nil)
		freeTestChildren(buildArg)
		require.Zero(t, captureAccount.Snapshot().Used)
		require.Zero(t, buildAccount.Snapshot().Used)
		require.Zero(t, proc.Mp().CurrNB())
	})

	require.NoError(t, buildArg.Prepare(proc))
	require.NoError(t, dedupArg.Prepare(proc))
	result, err := vm.Exec(buildArg, proc)
	require.NoError(t, err)
	require.Nil(t, result.Batch)
	require.NoError(t, dedupArg.build(dedupArg.OpAnalyzer, proc))
	dedupArg.ctr.state = Probe
	return dedupArg, buildArg, captureAccount, buildAccount
}

func requireNoCaptureStorage(t *testing.T, arg *DedupJoin, account *mpool.AllocationAccount) {
	t.Helper()
	require.Zero(t, account.Snapshot().Used, "capture storage must not be allocated before a conflict")
	require.Nil(t, arg.ctr.capturedVecs)
	require.Nil(t, arg.ctr.captured)
	require.Nil(t, arg.ctr.capturedMP)
	require.Equal(t, []int32{-1, 0}, arg.ctr.captureResultIdx,
		"no-hit finalize still needs the result-to-capture mapping")
}

func finishLazyCaptureFixture(
	t *testing.T,
	proc *process.Process,
	dedupArg *DedupJoin,
	buildArg *hashbuild.HashBuild,
	captureAccount *mpool.AllocationAccount,
	buildAccount *mpool.AllocationAccount,
) {
	t.Helper()
	dedupArg.Reset(proc, false, nil)
	buildArg.Reset(proc, false, nil)
	proc.GetMessageBoard().Reset()
	require.Zero(t, captureAccount.Snapshot().Used)
	require.Zero(t, buildAccount.Snapshot().Used)
	require.Nil(t, dedupArg.ctr.capturedVecs)
	require.Nil(t, dedupArg.ctr.captured)
	require.Nil(t, dedupArg.ctr.captureResultIdx)
}

func TestDedupJoinCaptureNoHitDefersStorage(t *testing.T) {
	proc, ctrl := newCaptureTestProc(t)
	defer ctrl.Finish()
	probeBat := makeInt32Batch(proc.Mp(), [][]int32{{99}, {999}}, nil)
	dedupArg, buildArg, captureAccount, buildAccount := newLazyCaptureFixture(
		t, proc, []*batch.Batch{probeBat}, 1<<20,
	)

	requireNoCaptureStorage(t, dedupArg, captureAccount)
	result, err := vm.Exec(dedupArg, proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Zero(t, result.Batch.RowCount())
	requireNoCaptureStorage(t, dedupArg, captureAccount)

	result, err = vm.Exec(dedupArg, proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, 3, result.Batch.RowCount())
	require.Equal(t, []int32{10, 20, 30}, vector.MustFixedColNoTypeCheck[int32](result.Batch.Vecs[0]))
	require.Len(t, vector.MustFixedColNoTypeCheck[int32](result.Batch.Vecs[1]), 3)
	for row := range 3 {
		require.True(t, result.Batch.Vecs[1].IsNull(uint64(row)), "row %d", row)
	}
	require.Nil(t, dedupArg.ctr.capturedVecs)
	require.Nil(t, dedupArg.ctr.captured)
	require.Nil(t, dedupArg.ctr.capturedMP)

	result, err = vm.Exec(dedupArg, proc)
	require.NoError(t, err)
	require.Nil(t, result.Batch)
	finishLazyCaptureFixture(t, proc, dedupArg, buildArg, captureAccount, buildAccount)
}

func TestDedupJoinCaptureFirstHitInitializesStorage(t *testing.T) {
	proc, ctrl := newCaptureTestProc(t)
	defer ctrl.Finish()
	missBat := makeInt32Batch(proc.Mp(), [][]int32{{99}, {999}}, nil)
	hitBat := makeInt32Batch(proc.Mp(), [][]int32{{20}, {777}}, nil)
	dedupArg, buildArg, captureAccount, buildAccount := newLazyCaptureFixture(
		t, proc, []*batch.Batch{missBat, hitBat}, 1<<20,
	)

	requireNoCaptureStorage(t, dedupArg, captureAccount)
	result, err := vm.Exec(dedupArg, proc)
	require.NoError(t, err)
	require.Zero(t, result.Batch.RowCount())
	requireNoCaptureStorage(t, dedupArg, captureAccount)

	result, err = vm.Exec(dedupArg, proc)
	require.NoError(t, err)
	require.Zero(t, result.Batch.RowCount())
	require.Positive(t, captureAccount.Snapshot().Used)
	require.Same(t, captureAccount, dedupArg.ctr.capturedMP.ViewAccount())
	require.Len(t, dedupArg.ctr.capturedVecs, 1)
	require.Equal(t, 3, dedupArg.ctr.capturedVecs[0].Length())
	require.True(t, dedupArg.ctr.captured.Contains(1))
	require.Equal(t, int32(777), vector.MustFixedColNoTypeCheck[int32](dedupArg.ctr.capturedVecs[0])[1])

	result, err = vm.Exec(dedupArg, proc)
	require.NoError(t, err)
	require.Equal(t, 3, result.Batch.RowCount())
	require.Equal(t, []int32{10, 20, 30}, vector.MustFixedColNoTypeCheck[int32](result.Batch.Vecs[0]))
	captured := vector.MustFixedColNoTypeCheck[int32](result.Batch.Vecs[1])
	require.True(t, result.Batch.Vecs[1].IsNull(0))
	require.False(t, result.Batch.Vecs[1].IsNull(1))
	require.Equal(t, int32(777), captured[1])
	require.True(t, result.Batch.Vecs[1].IsNull(2))

	result, err = vm.Exec(dedupArg, proc)
	require.NoError(t, err)
	require.Nil(t, result.Batch)
	finishLazyCaptureFixture(t, proc, dedupArg, buildArg, captureAccount, buildAccount)
}

func TestDedupJoinCaptureFirstHitAllocationErrorCleansUp(t *testing.T) {
	proc, ctrl := newCaptureTestProc(t)
	defer ctrl.Finish()
	hitBat := makeInt32Batch(proc.Mp(), [][]int32{{20}, {777}}, nil)
	dedupArg, buildArg, captureAccount, buildAccount := newLazyCaptureFixture(
		t, proc, []*batch.Batch{hitBat}, 1,
	)
	requireNoCaptureStorage(t, dedupArg, captureAccount)

	result := vm.NewCallResult()
	err := dedupArg.ctr.probe(hitBat, dedupArg, proc, dedupArg.OpAnalyzer, &result)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	dedupArg.Reset(proc, true, err)
	buildArg.Reset(proc, true, err)
	proc.GetMessageBoard().Reset()
	require.Zero(t, captureAccount.Snapshot().Used)
	require.Zero(t, buildAccount.Snapshot().Used)
	require.Nil(t, dedupArg.ctr.capturedVecs)
	require.Nil(t, dedupArg.ctr.captured)
	require.Nil(t, dedupArg.ctr.capturedMP)
	require.Nil(t, dedupArg.ctr.captureResultIdx)
}

func TestDedupJoinCaptureFirstHitAllocationErrorPublicCall(t *testing.T) {
	proc, ctrl := newCaptureTestProc(t)
	defer ctrl.Finish()
	hitBat := makeInt32Batch(proc.Mp(), [][]int32{{20}, {777}}, nil)
	dedupArg, buildArg, captureAccount, buildAccount := newLazyCaptureFixture(
		t, proc, []*batch.Batch{hitBat}, 1,
	)
	requireNoCaptureStorage(t, dedupArg, captureAccount)

	_, err := vm.Exec(dedupArg, proc)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrOOM), err)
	require.NotErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	require.Contains(t, err.Error(), "hash build memory budget exceeded")
	dedupArg.Reset(proc, true, err)
	buildArg.Reset(proc, true, err)
	proc.GetMessageBoard().Reset()
	require.Zero(t, captureAccount.Snapshot().Used)
	require.Zero(t, buildAccount.Snapshot().Used)
	require.Nil(t, dedupArg.ctr.capturedVecs)
	require.Nil(t, dedupArg.ctr.captured)
	require.Nil(t, dedupArg.ctr.capturedMP)
	require.Nil(t, dedupArg.ctr.captureResultIdx)
}

type failCaptureAllocationAfter struct {
	calls   int
	allowed int
}

func (c *failCaptureAllocationAfter) AcquireAllocationCapacity(uint64) error {
	c.calls++
	if c.calls > c.allowed {
		return mpool.ErrAllocationAccountCapacity
	}
	return nil
}

func (c *failCaptureAllocationAfter) ReleaseAllocationCapacity(uint64) {}

func TestDedupJoinCapturePartialAllocationErrorCleansUp(t *testing.T) {
	proc, ctrl := newCaptureTestProc(t)
	defer ctrl.Finish()
	t.Cleanup(proc.Free)
	baseline := proc.Mp().CurrNB()
	typ := types.T_int32.ToType()
	arg := &DedupJoin{
		LeftTypes:  []types.Type{typ, typ},
		RightTypes: []types.Type{typ, typ},
		Result: []colexec.ResultPos{
			colexec.NewResultPos(1, 0),
			colexec.NewResultPos(1, 1),
		},
		OldColCapturePlaceholderIdxList: []int32{0, 1},
		OldColCaptureProbeIdxList:       []int32{0, 1},
	}
	controller := &failCaptureAllocationAfter{allowed: 3}
	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := registry.OpenWithController(1<<20, controller)
	require.NoError(t, err)
	require.NoError(t, arg.SetAllocationAccount(account))
	arg.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, nil, proc.Mp())
	arg.ctr.mp.IncRef(1)
	arg.ctr.batchRowCount = 3
	t.Cleanup(func() {
		arg.Free(proc, true, err)
		require.Zero(t, account.Snapshot().Used)
		require.Equal(t, baseline, proc.Mp().CurrNB())
	})

	// Each NULL-filled fixed-width vector reserves its bitmap and data. Fail the
	// second vector's data allocation after the first vector is fully owned.
	err = arg.ctr.initCaptureBuffers(arg, proc)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	require.Equal(t, 4, controller.calls)
	require.Zero(t, account.Snapshot().Used, "partial initialization must release earlier vectors before returning")
	require.Nil(t, arg.ctr.capturedVecs)
	require.Nil(t, arg.ctr.captured)
	require.Nil(t, arg.ctr.capturedMP)
	require.Nil(t, arg.ctr.captureResultIdx)
}
