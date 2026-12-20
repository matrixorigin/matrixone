// Copyright 2024 Matrix Origin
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

package process

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildPipelineContext(t *testing.T) {
	// Create a parent context
	parentCtx := context.Background()

	// Create a new process
	proc := &Process{
		Base: &BaseProcess{
			sqlContext: QueryBaseContext{
				outerContext: parentCtx,
			},
		},
	}

	require.Equal(t, parentCtx, proc.QueryContext())

	// Build pipeline context
	pipelineCtx := proc.BuildPipelineContext(parentCtx)

	// Check if the pipeline context is not nil
	assert.NotNil(t, pipelineCtx)

	// Check if the pipeline context is different from the parent context
	assert.NotEqual(t, parentCtx, pipelineCtx)

	// Check if the process context is set correctly
	assert.Equal(t, pipelineCtx, proc.Ctx)

	// Check if the cancel function is set
	assert.NotNil(t, proc.Cancel)

	// Cancel the context and check if it is canceled
	proc.Cancel(nil)
	assert.Error(t, proc.Ctx.Err())
	err, localStop := ResolvePipelineError(proc.Ctx.Err(), proc.Ctx, proc.QueryContext())
	require.True(t, localStop)
	require.NoError(t, err)
}

func TestResolvePipelineError(t *testing.T) {
	query, cancelQuery := context.WithCancelCause(t.Context())
	defer cancelQuery(nil)
	pipeline, stop := context.WithCancelCause(query)
	defer stop(nil)
	input := fmt.Errorf("read: %w", context.Canceled)
	resolve := func(err, want error, attributed bool) {
		t.Helper()
		got, ok := ResolvePipelineError(err, pipeline, query)
		require.Equal(t, attributed, ok)
		require.Equal(t, want, got)
	}

	// Before the pipeline stops a child can be canceled independently.
	resolve(input, input, false)
	sibling := moerr.NewBackendClosedNoCtx()
	stop(sibling)
	resolve(errors.Join(input, moerr.NewQueryInterrupted(query)), sibling, true)
	mixed := errors.Join(input, moerr.NewInvalidInputNoCtx("bad input"))
	resolve(mixed, mixed, false)
	independent := errors.Join(input, context.DeadlineExceeded)
	resolve(independent, independent, false)

	caller := moerr.NewQueryInterrupted(query)
	cancelQuery(caller)
	resolve(input, caller, true)
	resolve(mixed, mixed, false)
	resolve(independent, independent, false)

	// A query deadline wins over cancellation, but never a real child error.
	deadline, release := context.WithTimeoutCause(t.Context(), 0, moerr.CauseInternalExecutorExec)
	defer release()
	got, ok := ResolvePipelineError(input, pipeline, deadline)
	require.True(t, ok)
	require.ErrorIs(t, got, context.DeadlineExceeded)
	got, ok = ResolvePipelineError(mixed, pipeline, deadline)
	require.False(t, ok)
	require.Same(t, mixed, got)
}

func TestNewBatchFromSrcWithUntypedNull(t *testing.T) {
	proc := NewTopProcess(context.Background(), mpool.MustNewZero(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	src := batch.NewWithSize(1)
	src.Vecs[0] = vector.NewConstNull(types.T_any.ToType(), 1, proc.Mp())
	src.SetRowCount(1)
	defer src.Clean(proc.Mp())

	dst, err := proc.NewBatchFromSrc(src, 1)
	require.NoError(t, err)
	defer dst.Clean(proc.Mp())
	require.Equal(t, types.T_any, dst.Vecs[0].GetType().Oid)
	require.NoError(t, dst.Vecs[0].UnionBatch(src.Vecs[0], 0, 1, nil, proc.Mp()))
	require.Equal(t, 1, dst.Vecs[0].Length())
	require.True(t, dst.Vecs[0].IsNull(0))
}

func TestGetTaskService(t *testing.T) {
	// Create a parent context
	parentCtx := context.Background()

	// Create a new process
	proc := &Process{
		Base: &BaseProcess{
			sqlContext: QueryBaseContext{
				outerContext: parentCtx,
			},
		},
	}

	assert.Nil(t, proc.GetTaskService())
}

func TestAffectedRows(t *testing.T) {
	// nil pointer is safe: Get returns 0, Set is a no-op.
	procNil := &Process{Base: &BaseProcess{}}
	assert.Equal(t, int64(0), procNil.GetAffectedRows())
	procNil.SetAffectedRows(5)
	assert.Equal(t, int64(0), procNil.GetAffectedRows())

	// with backing storage: round-trips, including the -1 sentinel.
	proc := &Process{Base: &BaseProcess{AffectedRows: new(int64)}}
	assert.Equal(t, int64(0), proc.GetAffectedRows())

	proc.SetAffectedRows(42)
	assert.Equal(t, int64(42), proc.GetAffectedRows())

	proc.SetAffectedRows(-1)
	assert.Equal(t, int64(-1), proc.GetAffectedRows())

	proc.SetAffectedRows(0)
	assert.Equal(t, int64(0), proc.GetAffectedRows())
}

func TestFoundRows(t *testing.T) {
	var nilProc *Process
	nilProc.BeginFoundRowsStatement(true)
	nilProc.AddResultRows(1)
	nilProc.SetFoundRows(1)
	assert.Zero(t, nilProc.GetFoundRows())
	assert.Zero(t, nilProc.GetResultRows())
	assert.False(t, nilProc.FoundRowsRecorded())
	assert.False(t, nilProc.IsSqlCalcFoundRows())

	proc := &Process{Base: &BaseProcess{}}
	proc.SetFoundRows(7)
	proc.BeginFoundRowsStatement(true)
	assert.Equal(t, uint64(7), proc.GetFoundRows())
	assert.True(t, proc.IsSqlCalcFoundRows())
	assert.False(t, proc.FoundRowsRecorded())
	proc.AddResultRows(1)
	proc.AddResultRows(2)
	assert.Equal(t, uint64(3), proc.GetResultRows())

	proc.StageFoundRows(3)
	assert.Equal(t, uint64(7), proc.GetFoundRows())
	assert.Equal(t, uint64(3), proc.FoundRowsForResult(1))
	proc.SetFoundRows(proc.FoundRowsForResult(1))
	assert.True(t, proc.FoundRowsRecorded())

	// Statement setup preserves the previous value while clearing only the
	// statement-local publication flags.
	proc.BeginFoundRowsStatement(false)
	assert.Equal(t, uint64(3), proc.GetFoundRows())
	assert.Zero(t, proc.GetResultRows())
	assert.False(t, proc.IsSqlCalcFoundRows())
	assert.False(t, proc.FoundRowsRecorded())
}

func TestGetSpillFileService(t *testing.T) {
	localFS, err := fileservice.NewLocalFS(
		context.Background(),
		defines.LocalFileServiceName,
		t.TempDir(),
		fileservice.DisabledCacheConfig,
		nil,
	)
	assert.Nil(t, err)
	proc := &Process{
		Base: &BaseProcess{
			FileService: localFS,
		},
	}
	_, err = proc.GetSpillFileService()
	assert.Nil(t, err)
}

func TestGetSpillFileServiceError(t *testing.T) {
	fs, err := fileservice.NewMemoryFS(
		"foo",
		fileservice.DisabledCacheConfig,
		nil,
	)
	assert.Nil(t, err)
	proc := &Process{
		Base: &BaseProcess{
			FileService: fs,
		},
	}
	_, err = proc.GetSpillFileService()
	assert.NotNil(t, err)
}

func TestOwnedPrepareParamsLifecycle(t *testing.T) {
	proc := &Process{Base: &BaseProcess{mp: mpool.MustNewZero()}}
	newParams := func(value string) *vector.Vector {
		params := vector.NewVec(types.T_text.ToType())
		require.NoError(t, vector.AppendBytes(params, []byte(value), false, proc.Mp()))
		return params
	}

	plain := newParams("plain")
	proc.SetOwnedPrepareParamsWithMeta(
		plain,
		[]bool{false},
		[]vector.PrepareParamKind{vector.PrepareParamNone},
	)
	require.Nil(t, proc.Base.prepareParamsIsBin, "default metadata must keep the zero-allocation path")

	first := newParams("first")
	proc.SetOwnedPrepareParamsWithMeta(
		first,
		[]bool{true},
		[]vector.PrepareParamKind{vector.PrepareParamDecimal},
	)
	require.True(t, proc.GetPrepareParamIsBin(0))
	require.Equal(t, vector.PrepareParamDecimal, proc.GetPrepareParamKind(0))
	require.Zero(t, plain.Length(), "replacing owned default-metadata params must release them")
	proc.SetPrepareParamsWithIsBin(first, []bool{false})
	require.Equal(t, 1, first.Length(), "setting the same pointer must not release it")
	require.True(t, proc.Base.prepareParamsOwned, "setting the same pointer must preserve ownership")

	borrowed := newParams("borrowed")
	proc.SetPrepareParams(borrowed)
	require.Zero(t, first.Length())
	require.Nil(t, first.GetData())
	require.Equal(t, 1, borrowed.Length())
	require.False(t, proc.Base.prepareParamsOwned)
	require.Nil(t, proc.Base.prepareParamsIsBin)

	second := newParams("second")
	proc.SetOwnedPrepareParamsWithIsBin(second, []bool{true})
	proc.Free()
	require.Zero(t, second.Length())
	require.Nil(t, second.GetData())
	require.Nil(t, proc.GetPrepareParams())
	require.Nil(t, proc.Base.prepareParamsIsBin)
	require.False(t, proc.Base.prepareParamsOwned)
	require.Equal(t, 1, borrowed.Length(), "Process must not release borrowed params")
	borrowed.Free(proc.Mp())
}

func TestDetachAndRestorePrepareParams(t *testing.T) {
	proc := &Process{Base: &BaseProcess{mp: mpool.MustNewZero()}}
	params := vector.NewVec(types.T_text.ToType())
	require.NoError(t, vector.AppendBytes(params, []byte("binary"), false, proc.Mp()))
	proc.SetOwnedPrepareParamsWithIsBin(params, []bool{true})

	state := proc.DetachPrepareParams()
	require.Nil(t, proc.GetPrepareParams())
	require.False(t, proc.GetPrepareParamIsBin(0))
	require.Equal(t, 1, params.Length(), "detach must not release owned params")

	proc.Free()
	require.Equal(t, 1, params.Length(), "transient Process.Free must not release detached params")

	proc.RestorePrepareParams(state)
	require.Same(t, params, proc.GetPrepareParams())
	require.True(t, proc.GetPrepareParamIsBin(0))
	require.True(t, proc.Base.prepareParamsOwned)

	proc.Free()
	require.Zero(t, params.Length())
	require.Nil(t, params.GetData())
}
func TestSQLFileAccessContextIsAcquisitionScoped(t *testing.T) {
	root := t.Context()
	proc := NewTopProcess(root, mpool.MustNewZero(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	path := t.TempDir() + "/owned"
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"
	ctx := SQLFileAccessContext(proc.Ctx, proc)
	require.Same(t, root, proc.Ctx, "ordinary SQL context is not changed")
	fs, _, err := fileservice.GetForETL(ctx, nil, path)
	require.NoError(t, err)
	fs.Close(ctx)
	proc.Base.SessionInfo.Role = "public"
	restricted := SQLFileAccessContext(ctx, proc)
	_, _, err = fileservice.GetForETL(restricted, nil, path)
	require.ErrorContains(t, err, "only the sys account moadmin role")
	_, _, err = fileservice.GetForETL(proc.Ctx, nil, path)
	require.ErrorContains(t, err, "policy is required")
	canceled, cancel := context.WithCancel(root)
	cancel()
	require.ErrorIs(t, SQLFileAccessContext(canceled, proc).Err(), context.Canceled)
}

func TestBorrowPrepareParamsRetainsOuterOwnership(t *testing.T) {
	for _, owned := range []bool{true, false} {
		mp := mpool.MustNewZero()
		t.Cleanup(func() { mpool.DeleteMPool(mp) })
		proc := &Process{Base: &BaseProcess{mp: mp}}
		params := vector.NewVec(types.T_text.ToType())
		require.NoError(t, vector.AppendBytes(params, []byte("binary parameter longer than inline storage"), false, proc.Mp()))
		allocated := mp.CurrNB() + mp.OnHeapCurrNB()
		require.Positive(t, allocated)
		kinds := []vector.PrepareParamKind{vector.PrepareParamBinaryString}
		if owned {
			proc.SetOwnedPrepareParamsWithMeta(params, []bool{true}, kinds)
		} else {
			proc.SetPrepareParamsWithMeta(params, []bool{true}, kinds)
		}

		for i := 0; i < 2; i++ {
			restore := proc.BorrowPrepareParams()
			require.Same(t, params, proc.GetPrepareParams())
			require.False(t, proc.Base.prepareParamsOwned)
			proc.Free()
			require.Equal(t, allocated, mp.CurrNB()+mp.OnHeapCurrNB())
			restore()
			require.Same(t, params, proc.GetPrepareParams())
			require.Equal(t, owned, proc.Base.prepareParamsOwned)
			require.True(t, proc.GetPrepareParamIsBin(0))
			require.Equal(t, kinds[0], proc.GetPrepareParamKind(0))
		}
		proc.Free()
		if !owned {
			require.Equal(t, allocated, mp.CurrNB()+mp.OnHeapCurrNB())
			params.Free(proc.Mp())
		}
		require.Zero(t, mp.CurrNB()+mp.OnHeapCurrNB())
	}
}

func TestGetPrepareParamsAtWithoutBindings(t *testing.T) {
	proc := &Process{Base: &BaseProcess{}, Ctx: t.Context()}
	value, err := proc.GetPrepareParamsAt(0)
	require.ErrorContains(t, err, "index 0 not exists")
	require.Nil(t, value)
}
