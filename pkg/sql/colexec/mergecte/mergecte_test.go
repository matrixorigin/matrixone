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

package mergecte

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/internal/testbatch"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type failAfterBatchesOperator struct {
	*colexec.MockOperator
	failAfter int
	calls     int
	err       error
}

func (op *failAfterBatchesOperator) Call(proc *process.Process) (vm.CallResult, error) {
	if op.calls == op.failAfter {
		return vm.CancelResult, op.err
	}
	op.calls++
	return op.MockOperator.Call(proc)
}

// add unit tests for cases
type mergeCTETestCase struct {
	arg  *MergeCTE
	proc *process.Process
}

func makeTestCases(t *testing.T) []mergeCTETestCase {
	return []mergeCTETestCase{
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			arg:  &MergeCTE{},
		},
	}
}

func TestString(t *testing.T) {
	var buf bytes.Buffer
	arg := &MergeCTE{}
	arg.String(&buf)
	require.Equal(t, "merge_cte: merge cte ", buf.String())
}

func TestPrepare(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
	}
}

func TestMergeCTEDistinctFiltersAcrossBatchesAndReset(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
	stopWorkersOnFailure(t, arg)
	analyzer := process.NewAnalyzer(0, false, false, "merge cte distinct test")

	first := makeMergeCTEDistinctBatch(
		t,
		proc,
		[]int64{1, 1, 2},
		[]string{"a", "a", ""},
		[]bool{false, false, true},
	)
	second := makeMergeCTEDistinctBatch(
		t,
		proc,
		[]int64{1, 2, 3},
		[]string{"a", "", "c"},
		[]bool{false, true, false},
	)

	// add returns the batches queued after bat.
	add := func(bat *batch.Batch) []*batch.Batch {
		added, err := arg.ctr.addBatch(proc, analyzer, bat)
		require.NoError(t, err)
		require.True(t, added)
		return arg.ctr.bats
	}
	require.NoError(t, arg.Prepare(proc))
	queued := add(first)
	require.Len(t, queued, 1)
	require.Equal(t, 2, queued[0].RowCount())
	require.Equal(t, []int64{1, 2}, vector.MustFixedColWithTypeCheck[int64](queued[0].Vecs[0]))
	require.False(t, queued[0].Vecs[1].GetNulls().Contains(0))
	require.True(t, queued[0].Vecs[1].GetNulls().Contains(1))

	// The new row joins the batch that waits to be sent.
	queued = add(second)
	require.Len(t, queued, 1)
	require.Equal(t, 3, queued[0].RowCount())
	require.Equal(t, []int64{1, 2, 3}, vector.MustFixedColWithTypeCheck[int64](queued[0].Vecs[0]))
	require.Equal(t, uint64(3), keyCount(&arg.ctr))
	added, err := arg.ctr.addBatch(proc, analyzer, first)
	require.NoError(t, err)
	require.False(t, added)
	require.Equal(t, 3, arg.ctr.bats[0].RowCount())

	arg.Reset(proc, false, nil)
	require.Nil(t, arg.ctr.keys)
	require.NoError(t, arg.Prepare(proc))
	queued = add(first)
	require.Len(t, queued, 1)
	require.Equal(t, 2, queued[0].RowCount())
	require.Equal(t, uint64(2), keyCount(&arg.ctr))

	first.Clean(proc.Mp())
	second.Clean(proc.Mp())
	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	arg.Release()
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func makeMergeCTEDistinctBatch(
	t *testing.T,
	proc *process.Process,
	intValues []int64,
	stringValues []string,
	stringNulls []bool,
) *batch.Batch {
	require.Len(t, stringValues, len(intValues))
	require.Len(t, stringNulls, len(intValues))

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	for i := range intValues {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], intValues[i], false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(
			bat.Vecs[1],
			[]byte(stringValues[i]),
			stringNulls[i],
			proc.Mp(),
		))
	}
	bat.SetRowCount(len(intValues))
	return bat
}

func TestMergeCTE(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		resetChildren(tc.arg, tc.proc.Mp())
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		_, err = vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)

		tc.arg.Reset(tc.proc, false, nil)

		resetChildren(tc.arg, tc.proc.Mp())
		err = tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		_, err = vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		tc.arg.Free(tc.proc, false, nil)
		colexec.FreeMockChildren(tc.arg)
		tc.proc.Free()
		require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
	}
}

func TestAuditMergeCTERecursiveErrorThenRetryDoesNotEmitStaleBatch(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &MergeCTE{NodeCnt: 1}
	cleaned := false
	t.Cleanup(func() {
		if cleaned {
			return
		}
		freeMergeCTEChildren(arg, proc, true)
		arg.Free(proc, true, nil)
		colexec.FreeMockChildren(arg)
		proc.Free()
	})

	firstErr := errors.New("recursive input failed")
	arg.AppendChild(colexec.NewMockOperator())
	arg.AppendChild(&failAfterBatchesOperator{
		MockOperator: colexec.NewMockOperator().WithBatchs([]*batch.Batch{
			testbatch.Mixed(proc.Mp()),
			testbatch.Mixed(proc.Mp()),
		}),
		failAfter: 2,
		err:       firstErr,
	})
	require.NoError(t, arg.Prepare(proc))

	result, err := vm.Exec(arg, proc)
	require.NoError(t, err)
	require.True(t, result.Batch.Last())

	_, err = vm.Exec(arg, proc)
	require.ErrorIs(t, err, firstErr)
	require.Len(t, arg.ctr.bats, 2)
	require.NotNil(t, arg.ctr.buf)

	arg.Reset(proc, true, firstErr)
	require.Nil(t, arg.ctr.bats)
	require.Nil(t, arg.ctr.buf)
	freeMergeCTEChildren(arg, proc, true)
	retryLast := testbatch.Mixed(proc.Mp())
	retryLast.SetLast()
	arg.AppendChild(colexec.NewMockOperator())
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{retryLast}))
	require.NoError(t, arg.Prepare(proc))

	result, err = vm.Exec(arg, proc)
	require.NoError(t, err)
	require.True(t, result.Batch.Last())

	result, err = vm.Exec(arg, proc)
	require.NoError(t, err)
	require.True(t, result.Batch.Last())
	require.Equal(t, retryLast.RowCount(), result.Batch.RowCount())

	freeMergeCTEChildren(arg, proc, false)
	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	proc.Free()
	cleaned = true
	require.Nil(t, arg.ctr.freeBats)
	require.Nil(t, arg.ctr.bats)
	require.Nil(t, arg.ctr.buf)
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestMergeCTEResetReusesChangedBatchLayout(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &MergeCTE{NodeCnt: 1}
	cleaned := false
	t.Cleanup(func() {
		if cleaned {
			return
		}
		freeMergeCTEChildren(arg, proc, true)
		arg.Free(proc, true, nil)
		colexec.FreeMockChildren(arg)
		proc.Free()
	})

	arg.AppendChild(colexec.NewMockOperator())
	arg.AppendChild(colexec.NewMockOperator())
	require.NoError(t, arg.Prepare(proc))
	result, err := vm.Exec(arg, proc)
	require.NoError(t, err)
	require.True(t, result.Batch.Last())

	arg.Reset(proc, false, nil)
	freeMergeCTEChildren(arg, proc, false)
	initial := testbatch.Mixed(proc.Mp())
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{initial}))
	arg.AppendChild(colexec.NewMockOperator())
	require.NoError(t, arg.Prepare(proc))

	result, err = vm.Exec(arg, proc)
	require.NoError(t, err)
	require.False(t, result.Batch.Last())
	require.Len(t, result.Batch.Vecs, len(initial.Vecs))
	require.Equal(t, initial.RowCount(), result.Batch.RowCount())

	result, err = vm.Exec(arg, proc)
	require.NoError(t, err)
	require.True(t, result.Batch.Last())

	arg.Reset(proc, false, nil)
	freeMergeCTEChildren(arg, proc, false)
	arg.AppendChild(colexec.NewMockOperator())
	arg.AppendChild(colexec.NewMockOperator())
	require.NoError(t, arg.Prepare(proc))

	result, err = vm.Exec(arg, proc)
	require.NoError(t, err)
	require.True(t, result.Batch.Last())
	require.Len(t, result.Batch.Vecs, 1)
	require.Equal(t, 1, result.Batch.RowCount())

	freeMergeCTEChildren(arg, proc, false)
	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	proc.Free()
	cleaned = true
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestMergeCTEResetClearsRecursiveFlagOnCompatibleBatch(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &MergeCTE{NodeCnt: 1}
	cleaned := false
	t.Cleanup(func() {
		if cleaned {
			return
		}
		freeMergeCTEChildren(arg, proc, true)
		arg.Free(proc, true, nil)
		colexec.FreeMockChildren(arg)
		proc.Free()
	})

	arg.AppendChild(colexec.NewMockOperator())
	arg.AppendChild(colexec.NewMockOperator())
	require.NoError(t, arg.Prepare(proc))
	result, err := vm.Exec(arg, proc)
	require.NoError(t, err)
	require.True(t, result.Batch.Last())

	arg.Reset(proc, false, nil)
	freeMergeCTEChildren(arg, proc, false)
	initial := batch.NewWithSize(1)
	initial.Vecs[0] = testutil.MakeVarcharVector([]string{"new generation"}, nil, proc.Mp())
	initial.SetRowCount(1)
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{initial}))
	arg.AppendChild(colexec.NewMockOperator())
	require.NoError(t, arg.Prepare(proc))

	result, err = vm.Exec(arg, proc)
	require.NoError(t, err)
	require.False(t, result.Batch.Last())
	require.Equal(t, len(initial.Vecs), len(result.Batch.Vecs))
	require.Equal(t, initial.RowCount(), result.Batch.RowCount())

	freeMergeCTEChildren(arg, proc, false)
	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	proc.Free()
	cleaned = true
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestMergeCTEMemoryQuotaInitialAndRecursivePhases(t *testing.T) {
	t.Run("initial", func(t *testing.T) {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		src := batch.NewWithSize(1)
		src.Vecs[0] = testutil.MakeVarcharVector([]string{strings.Repeat("x", 256)}, nil, proc.Mp())
		src.SetRowCount(1)
		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return int64(src.Size() - 1), nil })

		arg := &MergeCTE{NodeCnt: 1}
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{src}))
		arg.AppendChild(colexec.NewMockOperator())
		require.NoError(t, arg.Prepare(proc))
		result, err := arg.Call(proc)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCteMemoryQuotaExceeded))
		require.Equal(t, vm.ExecStop, result.Status)
		require.Empty(t, arg.ctr.freeBats)
		require.Zero(t, arg.ctr.memory.Retained())

		freeMergeCTEChildren(arg, proc, true)
		arg.Free(proc, true, err)
		colexec.FreeMockChildren(arg)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	t.Run("recursive", func(t *testing.T) {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		initial := batch.NewWithSize(1)
		initial.Vecs[0] = testutil.MakeVarcharVector([]string{"seed"}, nil, proc.Mp())
		initial.SetRowCount(1)
		large := batch.NewWithSize(1)
		large.Vecs[0] = testutil.MakeVarcharVector([]string{strings.Repeat("x", 4096)}, nil, proc.Mp())
		large.SetRowCount(1)
		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return int64(1024), nil })

		arg := &MergeCTE{NodeCnt: 1}
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{initial}))
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{large}))
		require.NoError(t, arg.Prepare(proc))
		_, err := arg.Call(proc)
		require.NoError(t, err)
		_, err = arg.Call(proc)
		require.NoError(t, err)
		result, err := arg.Call(proc)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCteMemoryQuotaExceeded))
		require.Equal(t, vm.ExecStop, result.Status)

		freeMergeCTEChildren(arg, proc, true)
		arg.Free(proc, true, err)
		colexec.FreeMockChildren(arg)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
}

func TestMergeCTEMarkerReleasesBackingAndNewStatementDropsOversizedCache(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	limit := int64(1 << 20)
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return limit, nil })
	arg := &MergeCTE{NodeCnt: 1}
	require.NoError(t, arg.Prepare(proc))

	src := batch.NewWithSize(1)
	src.Vecs[0] = testutil.MakeVarcharVector([]string{strings.Repeat("x", 4096)}, nil, proc.Mp())
	src.SetRowCount(1)
	cached, err := arg.ctr.cacheBatch(proc, arg.OpAnalyzer, src, nil)
	require.NoError(t, err)
	require.Positive(t, arg.ctr.memory.Retained())

	arg.ctr.i = 0
	marker, err := arg.ctr.cacheRecursiveBatch(proc)
	require.NoError(t, err)
	require.True(t, marker.Last())
	require.Zero(t, arg.ctr.memory.Retained())
	require.Nil(t, cached.Vecs)

	arg.ctr.i = 1
	_, err = arg.ctr.cacheBatch(proc, arg.OpAnalyzer, src, nil)
	require.NoError(t, err)
	retained := arg.ctr.memory.Retained()
	require.Positive(t, retained)
	oversized := arg.ctr.freeBats[1]

	arg.Reset(proc, false, nil)
	limit = 1
	proc.SetStmtProfile(&process.StmtProfile{})
	require.NoError(t, arg.Prepare(proc))
	require.Nil(t, oversized.Vecs)
	require.Empty(t, arg.ctr.freeBats)
	require.Zero(t, arg.ctr.memory.Retained())

	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	src.Clean(proc.Mp())
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMergeCTECopyAndReconcileFailuresAreAtomic(t *testing.T) {
	t.Run("copy failure", func(t *testing.T) {
		limited, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
		require.NoError(t, err)
		proc := testutil.NewProcessWithOwnedMPool(t, "", limited)
		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return int64(0), nil })
		arg := &MergeCTE{NodeCnt: 1}
		require.NoError(t, arg.Prepare(proc))

		sourcePool := mpool.MustNewZero()
		src := batch.NewWithSize(1)
		src.Vecs[0] = testutil.MakeVarcharVector([]string{strings.Repeat("x", 2<<20)}, nil, sourcePool)
		src.SetRowCount(1)
		_, err = arg.ctr.cacheBatch(proc, arg.OpAnalyzer, src, nil)
		require.Error(t, err)
		require.Empty(t, arg.ctr.freeBats)
		require.Zero(t, arg.ctr.memory.Retained())

		arg.Free(proc, true, err)
		colexec.FreeMockChildren(arg)
		proc.Free()
		src.Clean(sourcePool)
		require.Zero(t, proc.Mp().CurrNB())
		require.Zero(t, sourcePool.CurrNB())
	})

	t.Run("reconcile failure", func(t *testing.T) {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return int64(72), nil })
		arg := &MergeCTE{NodeCnt: 1}
		require.NoError(t, arg.Prepare(proc))

		initial := batch.NewWithSize(1)
		initial.Vecs[0] = testutil.MakeVarcharVector([]string{}, nil, proc.Mp())
		initial.SetRowCount(0)
		_, err := arg.ctr.cacheBatch(proc, arg.OpAnalyzer, initial, nil)
		require.NoError(t, err)
		arg.ctr.i = 0
		src := batch.NewWithSize(1)
		src.Vecs[0] = testutil.MakeVarcharVector([]string{"x", "y", "z"}, nil, proc.Mp())
		src.SetRowCount(3)
		require.Equal(t, 72, src.Size())
		_, err = arg.ctr.cacheBatch(proc, arg.OpAnalyzer, src, nil)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCteMemoryQuotaExceeded))
		require.Len(t, arg.ctr.freeBats, 1)
		require.Nil(t, arg.ctr.freeBats[0])
		require.Zero(t, arg.ctr.memory.Retained())

		arg.Free(proc, true, err)
		colexec.FreeMockChildren(arg)
		initial.Clean(proc.Mp())
		src.Clean(proc.Mp())
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
}

func TestMergeCTERecursionDepthCountsOnlyProductiveLevels(t *testing.T) {
	testCases := []struct {
		name          string
		maxDepth      int64
		recursiveBats []mergeCTEDepthBatchSpec
		wantRows      []int64
		wantErr       bool
	}{
		{
			name:          "zero depth allows anchor and empty probe",
			maxDepth:      0,
			recursiveBats: []mergeCTEDepthBatchSpec{{last: true}},
			wantRows:      []int64{1},
		},
		{
			name:     "zero depth rejects first recursive level",
			maxDepth: 0,
			recursiveBats: []mergeCTEDepthBatchSpec{
				{values: []int64{2}},
				{last: true},
			},
			wantRows: []int64{1},
			wantErr:  true,
		},
		{
			name:     "one recursive level is allowed",
			maxDepth: 1,
			recursiveBats: []mergeCTEDepthBatchSpec{
				{values: []int64{2}},
				{last: true},
				{last: true},
			},
			wantRows: []int64{1, 2},
		},
		{
			name:     "exact depth excludes empty convergence probe",
			maxDepth: 2,
			recursiveBats: []mergeCTEDepthBatchSpec{
				{values: []int64{2}},
				{last: true},
				{values: []int64{3}},
				{last: true},
				{last: true},
			},
			wantRows: []int64{1, 2, 3},
		},
		{
			name:     "depth plus one is rejected before publishing that level",
			maxDepth: 1,
			recursiveBats: []mergeCTEDepthBatchSpec{
				{values: []int64{2}},
				{last: true},
				{values: []int64{3}},
				{last: true},
			},
			wantRows: []int64{1, 2},
			wantErr:  true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			setMergeCTEDepth(proc, tc.maxDepth)
			arg := &MergeCTE{NodeCnt: 1}
			t.Cleanup(func() {
				freeMergeCTEChildren(arg, proc, true)
				arg.Free(proc, true, nil)
				colexec.FreeMockChildren(arg)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{
				makeMergeCTEDepthBatch(t, proc, []int64{1}, false),
			}))
			arg.AppendChild(colexec.NewMockOperator().WithBatchs(makeMergeCTEDepthBatches(t, proc, tc.recursiveBats)))

			require.NoError(t, arg.Prepare(proc))
			gotRows, err := runMergeCTEDepth(t, arg, proc)
			require.Equal(t, tc.wantRows, gotRows)
			if tc.wantErr {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrCheckRecursiveLevel))
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestMergeCTERecursionDepthAggregatesAllSenders(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	setMergeCTEDepth(proc, 2)
	arg := &MergeCTE{NodeCnt: 2}
	t.Cleanup(func() {
		freeMergeCTEChildren(arg, proc, true)
		arg.Free(proc, true, nil)
		colexec.FreeMockChildren(arg)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		makeMergeCTEDepthBatch(t, proc, []int64{1}, false),
	}))
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		// Round 1 has rows from sender 1; sender 2's marker closes the round.
		makeMergeCTEDepthBatch(t, proc, []int64{2}, false),
		makeMergeCTEDepthBatch(t, proc, []int64{999}, true),
		makeMergeCTEDepthBatch(t, proc, []int64{999}, true),
		// Round 2 starts with an empty sender, then gets rows from sender 2.
		makeMergeCTEDepthBatch(t, proc, []int64{999}, true),
		makeMergeCTEDepthBatch(t, proc, []int64{3}, false),
		makeMergeCTEDepthBatch(t, proc, []int64{999}, true),
		// Both senders close an empty convergence probe.
		makeMergeCTEDepthBatch(t, proc, []int64{999}, true),
		makeMergeCTEDepthBatch(t, proc, []int64{999}, true),
	}))

	require.NoError(t, arg.Prepare(proc))
	gotRows, err := runMergeCTEDepth(t, arg, proc)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 3}, gotRows)
}

func TestMergeCTERecursionDepthDoesNotCountDuplicateOnlyDistinctRound(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	setMergeCTEDepth(proc, 0)
	arg := &MergeCTE{NodeCnt: 1, Distinct: true}
	t.Cleanup(func() {
		freeMergeCTEChildren(arg, proc, true)
		arg.Free(proc, true, nil)
		colexec.FreeMockChildren(arg)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		makeMergeCTEDepthBatch(t, proc, []int64{1}, false),
	}))
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		makeMergeCTEDepthBatch(t, proc, []int64{1}, false),
		makeMergeCTEDepthBatch(t, proc, []int64{999}, true),
	}))

	require.NoError(t, arg.Prepare(proc))
	gotRows, err := runMergeCTEDepth(t, arg, proc)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, gotRows)
}

func TestMergeCTEResetClearsRecursiveDepthProgress(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	setMergeCTEDepth(proc, 0)
	arg := &MergeCTE{NodeCnt: 1}
	t.Cleanup(func() {
		freeMergeCTEChildren(arg, proc, true)
		arg.Free(proc, true, nil)
		colexec.FreeMockChildren(arg)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		makeMergeCTEDepthBatch(t, proc, []int64{1}, false),
	}))
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		makeMergeCTEDepthBatch(t, proc, []int64{2}, false),
		makeMergeCTEDepthBatch(t, proc, []int64{999}, true),
	}))
	require.NoError(t, arg.Prepare(proc))
	_, err := runMergeCTEDepth(t, arg, proc)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCheckRecursiveLevel))

	arg.Reset(proc, true, err)
	freeMergeCTEChildren(arg, proc, true)
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		makeMergeCTEDepthBatch(t, proc, []int64{1}, false),
	}))
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		makeMergeCTEDepthBatch(t, proc, []int64{999}, true),
	}))
	require.NoError(t, arg.Prepare(proc))
	gotRows, err := runMergeCTEDepth(t, arg, proc)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, gotRows)
}

type mergeCTEDepthBatchSpec struct {
	values []int64
	last   bool
}

func makeMergeCTEDepthBatches(t *testing.T, proc *process.Process, specs []mergeCTEDepthBatchSpec) []*batch.Batch {
	batches := make([]*batch.Batch, len(specs))
	for i, spec := range specs {
		batches[i] = makeMergeCTEDepthBatch(t, proc, spec.values, spec.last)
	}
	return batches
}

func makeMergeCTEDepthBatch(t *testing.T, proc *process.Process, values []int64, last bool) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	for _, value := range values {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], value, false, proc.Mp()))
	}
	bat.SetRowCount(len(values))
	if last {
		bat.SetLast()
	}
	return bat
}

func setMergeCTEDepth(proc *process.Process, maxDepth int64) {
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		switch name {
		case "cte_max_recursion_depth":
			return maxDepth, nil
		case process.CTEMemoryQuotaVariable:
			return int64(process.DefaultCTEMemoryQuotaBytes), nil
		default:
			return nil, nil
		}
	})
}

func runMergeCTEDepth(t *testing.T, arg *MergeCTE, proc *process.Process) ([]int64, error) {
	t.Helper()
	var rows []int64
	for step := 0; step < 100; step++ {
		result, err := vm.Exec(arg, proc)
		if err != nil {
			return rows, err
		}
		if result.Batch == nil {
			if result.Status == vm.ExecStop {
				return rows, nil
			}
			continue
		}
		if result.Batch.Last() || result.Batch.IsEmpty() {
			continue
		}
		rows = append(rows, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])...)
	}
	return rows, errors.New("recursive CTE test operator did not stop")
}

func freeMergeCTEChildren(arg *MergeCTE, proc *process.Process, pipelineFailed bool) {
	for _, child := range arg.Children {
		child.Free(proc, pipelineFailed, nil)
		colexec.FreeMockChildren(child)
	}
	arg.Children = nil
}

func resetChildren(arg *MergeCTE, m *mpool.MPool) {
	colexec.FreeMockChildren(arg)
	bat := testbatch.Mixed(m)
	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
	arg.Children = nil
	arg.AppendChild(op)
}

func TestMergeCTEAllocationFailureAndReuse(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	budget, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(3, 2048)
	require.NoError(t, err)
	op := NewArgument().WithNodeCnt(1).WithDistinct(true)
	defer op.Release()
	first := makeMergeCTEDistinctBatch(t, proc, []int64{1, 1, 2}, []string{"a", "a", "b"}, []bool{false, false, false})
	defer first.Clean(proc.Mp())
	second := makeMergeCTEDistinctBatch(t, proc, []int64{2, 3}, []string{"b", "c"}, []bool{false, false})
	defer second.Clean(proc.Mp())
	for _, limit := range []uint64{128, 1 << 24, 1 << 24} {
		func() {
			account, err := registry.OpenWithController(limit, budget)
			require.NoError(t, err)
			require.NoError(t, op.SetAllocationAccount(account))
			defer func() {
				op.Reset(proc, false, nil)
				op.Free(proc, false, nil)
				colexec.FreeMockChildren(op)
				require.NoError(t, op.ClearAllocationAccount(account))
				require.Zero(t, account.Snapshot().Used)
				require.Zero(t, budget.Used())
			}()
			require.NoError(t, op.Prepare(proc))
			_, err = op.ctr.addBatch(proc, op.OpAnalyzer, first)
			if limit == 128 {
				require.Error(t, err, "the hash table must not fit")
				return
			}
			require.NoError(t, err)
			require.Equal(t, []int64{1, 2}, vector.MustFixedColWithTypeCheck[int64](op.ctr.bats[0].Vecs[0]))
			// The first batch is sent, so the next rows need a batch of their own.
			op.ctr.bats = op.ctr.bats[1:]
			_, err = op.ctr.addBatch(proc, op.OpAnalyzer, second)
			require.NoError(t, err)
			require.Equal(t, []int64{3}, vector.MustFixedColWithTypeCheck[int64](op.ctr.bats[0].Vecs[0]))
			require.Equal(t, uint64(3), keyCount(&op.ctr))
			require.Positive(t, account.Snapshot().Used)
		}()
	}
}

// A step over a dense graph reaches mostly rows it has seen. The operator keeps
// and sends the new ones in full batches, whatever the batches they came in.
func TestMergeCTEDistinctPacksNewRows(t *testing.T) {
	const batches, rows, newRows = 300, 4096, 40
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
	stopWorkersOnFailure(t, arg)
	require.NoError(t, arg.Prepare(proc))
	values := func(from func(i int) int64) *batch.Batch {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
		for i := range rows {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], from(i), false, proc.Mp()))
		}
		bat.SetRowCount(rows)
		return bat
	}
	add := func(bat *batch.Batch) bool {
		added, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		bat.Clean(proc.Mp())
		return added
	}
	require.True(t, add(values(func(i int) int64 { return int64(i) })))
	// The first batch is sent before the steps start.
	sent := arg.ctr.bats[0]
	arg.ctr.bats = arg.ctr.bats[1:]
	for n := range batches {
		// Every hundredth row is new.
		require.True(t, add(values(func(i int) int64 {
			if i%100 == 0 && i/100 < newRows {
				return int64(rows + n*newRows + i/100)
			}
			return int64(i)
		})))
		require.False(t, add(values(func(i int) int64 { return int64(i) })))
	}
	require.Equal(t, rows, sent.RowCount())
	require.Len(t, arg.ctr.bats, 2)
	next := int64(rows)
	for _, bat := range arg.ctr.bats {
		require.LessOrEqual(t, bat.RowCount(), colexec.DefaultBatchSize)
		for _, v := range vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]) {
			require.Equal(t, next, v)
			next++
		}
	}
	require.EqualValues(t, rows+batches*newRows, next)
	// Memory for the rows, not for the batches they came in.
	require.Less(t, arg.ctr.memory.Retained(), uint64(4*8*(rows+batches*newRows)))

	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

// An anchor batch without new rows is skipped, and the rows that follow it are
// sent.
func TestMergeCTEDistinctSkipsDuplicateAnchorBatch(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	batches := []*batch.Batch{
		makeMergeCTEDistinctBatch(t, proc, []int64{1, 1}, []string{"a", "a"}, []bool{false, false}),
		makeMergeCTEDistinctBatch(t, proc, []int64{1}, []string{"a"}, []bool{false}),
		makeMergeCTEDistinctBatch(t, proc, []int64{1, 2}, []string{"a", "b"}, []bool{false, false}),
	}
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
	stopWorkersOnFailure(t, arg)
	arg.AppendChild(colexec.NewMockOperator().WithBatchs(batches))
	arg.AppendChild(colexec.NewMockOperator())
	require.NoError(t, arg.Prepare(proc))
	var got []int64
	for {
		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		require.NotNil(t, result.Batch)
		if result.Batch.Last() {
			break
		}
		require.NotZero(t, result.Batch.RowCount())
		got = append(got, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])...)
	}
	require.Equal(t, []int64{1, 2}, got)

	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

// keyCount returns the number of keys the operator has seen.
func keyCount(ctr *container) uint64 {
	var count uint64
	keys := ctr.keys
	if matrix, ok := keys.(*bitMatrix); ok {
		if matrix.packed == nil {
			return uint64(matrix.pairs)
		}
		keys = matrix.packed
	}
	switch keys := keys.(type) {
	case *intKeys:
		count = setKeys(keys.set)
		if keys.seenNull {
			count++
		}
	case *rowKeys:
		count = setKeys(keys.set)
	case *packedKeys:
		count = setKeys(keys.set)
		if keys.nulls != nil {
			count += keys.nulls.cardinality()
		}
	}
	return count
}

func setKeys[S state](set *stateSet[S]) uint64 {
	var count uint64
	for _, table := range set.tables {
		count += table.cardinality()
	}
	return count
}

// usePackedPairs gives a key of two integer columns packed keys, which it
// would otherwise get only once the bit matrix it starts as moves.
func usePackedPairs(tb testing.TB, arg *MergeCTE, proc *process.Process, oids []types.T) {
	if len(oids) != 2 || !isIntegerKey(oids[0]) || !isIntegerKey(oids[1]) {
		return
	}
	keys, err := newPackedKeys(proc, &arg.ctr)
	require.NoError(tb, err)
	arg.ctr.keys = keys
}

// stopWorkersOnFailure stops the workers of the operator's key set when the
// test fails, which may end it before the operator is freed.
func stopWorkersOnFailure(tb testing.TB, arg *MergeCTE) {
	tb.Cleanup(func() {
		if tb.Failed() && arg.ctr.keys != nil {
			arg.ctr.keys.free()
			arg.ctr.keys = nil
		}
	})
}
