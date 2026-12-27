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

type childProcessSession struct{}

func (*childProcessSession) GetTempTable(string, string) (string, bool) { return "", false }
func (*childProcessSession) AddTempTable(string, string, string)        {}
func (*childProcessSession) RemoveTempTable(string, string)             {}
func (*childProcessSession) RemoveTempTableByRealName(string)           {}
func (*childProcessSession) GetSqlModeNoAutoValueOnZero() (bool, bool)  { return false, false }

func TestChildProcessesInheritSession(t *testing.T) {
	parent := NewTopProcess(context.Background(), mpool.MustNewZero(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	parent.Session = &childProcessSession{}
	parent.WarningSink = &struct{ generation int }{1}

	child := parent.NewNoContextChildProc(0)
	channelChild := parent.NewNoContextChildProcWithChannel(1, []int32{1}, []int32{0})
	contextChild := parent.NewContextChildProc(0)

	require.Same(t, parent.Session, child.Session)
	require.Same(t, parent.Session, channelChild.Session)
	require.Same(t, parent.Session, contextChild.Session)
	require.Same(t, parent.WarningSink, child.GetWarningSink())
	require.Same(t, parent.WarningSink, channelChild.GetWarningSink())
	require.Same(t, parent.WarningSink, contextChild.GetWarningSink())
}

func TestNewTopProcessDefaultsWarningRetention(t *testing.T) {
	proc := NewTopProcess(context.Background(), mpool.MustNewZero(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	defer proc.Free()
	require.Equal(t, WarningDiagnosticDefaultRetentionLimit, proc.Base.SessionInfo.MaxErrorCount)
	require.True(t, proc.Base.SessionInfo.MaxErrorCountSet)
}

func TestNewTopProcessInheritsWarningRetentionLimitContext(t *testing.T) {
	ctx := ContextWithWarningRetentionLimit(context.Background(), 0)
	proc := NewTopProcess(ctx, mpool.MustNewZero(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	defer proc.Free()
	require.Zero(t, proc.Base.SessionInfo.MaxErrorCount)
	require.True(t, proc.Base.SessionInfo.MaxErrorCountSet)
}

func TestGroupConcatSourceRowProvenanceInheritedByChildren(t *testing.T) {
	parent := NewTopProcess(context.Background(), mpool.MustNewZero(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	defer parent.Free()

	parent.SetGroupConcatSourceRowProvenanceTrusted(false)
	child := parent.NewNoContextChildProc(0)
	require.False(t, parent.GroupConcatSourceRowProvenanceTrusted())
	require.False(t, child.GroupConcatSourceRowProvenanceTrusted())

	parent.SetGroupConcatSourceRowProvenanceTrusted(true)
	require.True(t, child.GroupConcatSourceRowProvenanceTrusted())
}

func TestGroupConcatSourceRowProvenanceIndependentProcessesAreUntrusted(t *testing.T) {
	producerA := NewTopProcess(context.Background(), mpool.MustNewZero(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	producerB := NewTopProcess(context.Background(), mpool.MustNewZero(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	defer producerA.Free()
	defer producerB.Free()

	producerA.SetGroupConcatSourceRowProvenanceTrusted(false)
	producerB.SetGroupConcatSourceRowProvenanceTrusted(false)
	require.False(t, producerA.GroupConcatSourceRowProvenanceTrusted())
	require.False(t, producerB.GroupConcatSourceRowProvenanceTrusted())
	require.Equal(t, uint64(0), producerA.NextGroupConcatInputRowBase(7, 1))
	require.Equal(t, uint64(0), producerB.NextGroupConcatInputRowBase(7, 1),
		"independent CN processes start their local row namespaces at the same ordinal")
}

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
}

func TestGetQueryCtxFromProcCapturesQueryGeneration(t *testing.T) {
	proc := &Process{
		Base: &BaseProcess{
			sqlContext: QueryBaseContext{outerContext: context.Background()},
		},
	}

	first := proc.Base.GetContextBase().BuildQueryCtx(context.Background())
	_, cancelFirst := GetQueryCtxFromProc(proc)
	second := proc.Base.GetContextBase().BuildQueryCtx(context.Background())
	_, cancelSecond := GetQueryCtxFromProc(proc)

	cancelFirst()
	require.Error(t, first.Err())
	require.NoError(t, second.Err())

	cancelSecond()
	require.Error(t, second.Err())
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

func TestStatementLastInsertIDSemantics(t *testing.T) {
	// Partially initialized processes are used by a few frontend unit tests;
	// the setters must remain no-ops until a BaseProcess is attached.
	nilBase := &Process{}
	nilBase.SetLastInsertID(7)
	nilBase.SetStatementLastInsertID(7)
	require.Zero(t, nilBase.SetStatementLastInsertIDIfEarlier(0))
	require.Equal(t, uint64(7), nilBase.SetStatementLastInsertIDIfEarlier(7))

	last := uint64(3)
	statement := uint64(0)
	proc := &Process{Base: &BaseProcess{
		LastInsertID:          &last,
		StatementLastInsertID: &statement,
	}}
	proc.SetLastInsertID(11)
	proc.SetStatementLastInsertID(5)
	require.Equal(t, uint64(11), proc.GetLastInsertID())
	require.Equal(t, uint64(5), proc.GetStatementLastInsertID())
	empty := &Process{Base: &BaseProcess{}}
	empty.SetLastInsertID(9)
	empty.SetStatementLastInsertID(9)
	require.Zero(t, empty.GetLastInsertID())
	require.Zero(t, empty.GetStatementLastInsertID())
	require.Equal(t, uint64(6), empty.SetStatementLastInsertIDIfEarlier(6))

	// The statement coordinator keeps the smallest generated key seen by
	// parallel materialization scopes and mirrors it to the session value.
	require.Equal(t, uint64(4), proc.SetStatementLastInsertIDIfEarlier(4))
	require.Equal(t, uint64(4), proc.GetStatementLastInsertID())
	require.Equal(t, uint64(4), proc.GetLastInsertID())
	require.Equal(t, uint64(4), proc.SetStatementLastInsertIDIfEarlier(9))
	require.Equal(t, uint64(4), proc.GetLastInsertID())
	require.Equal(t, uint64(2), proc.SetStatementLastInsertIDIfEarlier(2))
	require.Equal(t, uint64(2), proc.GetStatementLastInsertID())
	require.Equal(t, uint64(2), proc.GetLastInsertID())
	require.Equal(t, uint64(2), proc.SetStatementLastInsertIDIfEarlier(0))

	// A process with only the legacy session field still publishes the first
	// generated key without requiring the new statement field.
	legacy := uint64(0)
	legacyProc := &Process{Base: &BaseProcess{LastInsertID: &legacy}}
	require.Equal(t, uint64(8), legacyProc.SetStatementLastInsertIDIfEarlier(8))
	require.Equal(t, uint64(8), legacyProc.GetLastInsertID())
}

func TestODKUResultSummaryOrderingAndSessionSplit(t *testing.T) {
	last := uint64(500)
	statement := uint64(0)
	proc := &Process{Base: &BaseProcess{
		LastInsertID:          &last,
		StatementLastInsertID: &statement,
		ODKUResult:            &ODKUResultState{},
		ODKUInputOrdinal:      new(uint64),
	}}

	proc.RecordODKUAction(9, 42, true)
	proc.RecordODKUAction(3, 7, true)
	proc.RecordODKUAction(6, 0, false) // zero is a valid fallback value
	proc.RecordODKUGenerated(8, 101)
	proc.RecordODKUGenerated(2, 99)

	summary := proc.GetODKUResultSummary()
	require.True(t, summary.HasGenerated)
	require.Equal(t, uint64(2), summary.FirstGeneratedOrdinal)
	require.Equal(t, uint64(99), summary.FirstGeneratedID)
	require.True(t, summary.HasAction)
	require.Equal(t, uint64(9), summary.LastActionOrdinal)
	require.Equal(t, uint64(42), summary.LastActionID)
	require.True(t, summary.HasSuccessfulAction)
	require.Equal(t, uint64(9), summary.LastSuccessfulOrdinal)
	require.Equal(t, uint64(42), summary.LastSuccessfulID)
	id, generated := proc.GetODKUProtocolID()
	require.True(t, generated)
	require.Equal(t, uint64(99), id)
	require.Equal(t, uint64(500), proc.GetLastInsertID())

	proc.ResetODKUResult()
	proc.RecordODKUAction(1, 42, true)
	proc.RecordODKUAction(2, 77, false)
	proc.MergeODKUResultSummary(ODKUResultSummary{
		HasAction:             true,
		LastActionOrdinal:     4,
		LastActionID:          88,
		HasSuccessfulAction:   true,
		LastSuccessfulOrdinal: 3,
		LastSuccessfulID:      66,
		UnknownSetNumber:      9,
		UnknownEnumNumber:     4,
	})
	proc.MergeODKUResultSummary(ODKUResultSummary{UnknownSetNumber: 8, UnknownEnumNumber: 5})
	require.Equal(t, uint64(9), proc.GetODKUResultSummary().UnknownSetNumber)
	require.Equal(t, uint64(4), proc.GetODKUResultSummary().UnknownEnumNumber)
	id, generated = proc.GetODKUProtocolID()
	require.False(t, generated)
	require.Equal(t, uint64(88), id)
	require.Equal(t, uint64(4), proc.GetODKUResultSummary().LastActionOrdinal)
	require.Equal(t, uint64(3), proc.GetODKUResultSummary().LastSuccessfulOrdinal)
	require.Equal(t, uint64(500), proc.GetLastInsertID())

	proc.ResetODKUResult()
	proc.RecordODKUAction(0, 0, false)
	id, generated = proc.GetODKUProtocolID()
	require.False(t, generated)
	require.Zero(t, id)

	proc.ResetODKUResult()
	base0, err := proc.NextODKURemoteOrdinalBase()
	require.NoError(t, err)
	base1, err := proc.NextODKURemoteOrdinalBase()
	require.NoError(t, err)
	require.Zero(t, base0)
	require.Equal(t, odkuRemoteOrdinalBlockSize, base1)
	require.NoError(t, proc.SetODKUInputOrdinalBase(base1))
	ordinal, err := proc.NextODKUInputOrdinal(1)
	require.NoError(t, err)
	require.Equal(t, base1, ordinal)
	proc.ResetODKUResult()
	ordinal, err = proc.NextODKUInputOrdinal(1)
	require.NoError(t, err)
	require.Equal(t, base1, ordinal, "retry must retain the decoded range")
}

func TestODKUResultMethodsHandlePartialProcesses(t *testing.T) {
	var nilProc *Process
	nilProc.ResetODKUResult()
	nilProc.RecordODKUGenerated(0, 1)
	nilProc.RecordODKUAction(0, 1, true)
	nilProc.MergeODKUResultSummary(ODKUResultSummary{HasAction: true, LastActionID: 1})
	require.Zero(t, nilProc.GetODKUResultSummary())
	id, generated := nilProc.GetODKUProtocolID()
	require.Zero(t, id)
	require.False(t, generated)
	_, err := nilProc.NextODKUInputOrdinal(1)
	require.Error(t, err)
	_, err = nilProc.NextODKURemoteOrdinalBase()
	require.Error(t, err)
	require.Error(t, nilProc.SetODKUInputOrdinalBase(7))

	proc := &Process{Base: &BaseProcess{}}
	proc.ResetODKUResult()
	proc.RecordODKUGenerated(0, 1)
	proc.RecordODKUAction(0, 1, true)
	proc.MergeODKUResultSummary(ODKUResultSummary{HasAction: true, LastActionID: 1})
	require.Zero(t, proc.GetODKUResultSummary())
	_, err = proc.NextODKUInputOrdinal(0)
	require.Error(t, err)
	_, err = proc.NextODKUInputOrdinal(-1)
	require.Error(t, err)
	_, err = proc.NextODKURemoteOrdinalBase()
	require.Error(t, err)
	require.Error(t, proc.SetODKUInputOrdinalBase(7))
	_, err = proc.NextODKUInputOrdinal(0)
	require.Error(t, err)

	var nilSummary *ODKUResultSummary
	nilSummary.RecordGenerated(0, 1)
	nilSummary.RecordAction(0, 1, true)
	nilSummary.Merge(ODKUResultSummary{HasAction: true, LastActionID: 1})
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

	proc.SetFoundRows(3)
	assert.Equal(t, uint64(3), proc.GetFoundRows())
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
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	for _, tc := range []struct {
		name    string
		procCtx context.Context
	}{
		{name: "nil process context"},
		{name: "canceled process context", procCtx: canceledCtx},
	} {
		t.Run(tc.name, func(t *testing.T) {
			localFS, err := fileservice.NewLocalFS(
				context.Background(),
				defines.LocalFileServiceName,
				t.TempDir(),
				fileservice.DisabledCacheConfig,
				nil,
			)
			require.NoError(t, err)
			t.Cleanup(func() { localFS.Close(context.Background()) })
			proc := &Process{
				Ctx: tc.procCtx,
				Base: &BaseProcess{
					FileService: localFS,
				},
			}

			spillFS, err := proc.GetSpillFileService()
			require.NoError(t, err)
			file, err := spillFS.CreateAndRemoveFile(context.Background(), "probe")
			require.NoError(t, err)
			require.NoError(t, file.Close())
		})
	}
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
		params := vector.NewVec(types.T_text.ToType(), proc.Mp())
		require.NoError(t, vector.AppendBytes(params, []byte(value), false, proc.Mp()))
		return params
	}

	plain := newParams("plain")
	proc.SetOwnedPrepareParamsWithIsBin(plain, nil)
	require.Nil(t, proc.Base.prepareParamsIsBin, "default metadata must keep the zero-allocation path")

	first := newParams("first")
	proc.SetOwnedPrepareParamsWithIsBin(first, []bool{true})
	require.True(t, proc.GetPrepareParamIsBin(0))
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
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte("binary"), false, proc.Mp()))
	proc.SetOwnedPrepareParamsWithIsBin(params, []bool{true})

	state := proc.DetachPrepareParams()
	require.Nil(t, proc.GetPrepareParams())
	require.False(t, proc.GetPrepareParamIsBin(0))
	require.Equal(t, 1, params.Length(), "detach must not release owned params")

	proc.BorrowPrepareParams(state)
	require.Same(t, params, proc.GetPrepareParams())
	require.True(t, proc.GetPrepareParamIsBin(0))
	require.False(t, proc.Base.prepareParamsOwned)

	proc.Free()
	require.Equal(t, 1, params.Length(), "transient Process.Free must not release borrowed params")

	proc.RestorePrepareParams(state)
	require.Same(t, params, proc.GetPrepareParams())
	require.True(t, proc.GetPrepareParamIsBin(0))
	require.True(t, proc.Base.prepareParamsOwned)

	proc.Free()
	require.Zero(t, params.Length())
	require.Nil(t, params.GetData())
}

func TestGetPrepareParamsAtWithoutParams(t *testing.T) {
	proc := &Process{Base: &BaseProcess{mp: mpool.MustNewZero()}}
	value, err := proc.GetPrepareParamsAt(0)
	require.Error(t, err)
	require.Nil(t, value)
}

func TestODKUOrdinalReservationRejectsBeforeMutation(t *testing.T) {
	proc := &Process{Base: &BaseProcess{ODKUInputOrdinal: new(uint64), ODKUResult: &ODKUResultState{}}}
	require.NoError(t, proc.SetODKUInputOrdinalBase(odkuRemoteOrdinalBlockSize))
	start, err := proc.reserveODKUInputOrdinals(odkuRemoteOrdinalBlockSize)
	require.NoError(t, err)
	require.Equal(t, odkuRemoteOrdinalBlockSize, start)
	end := *proc.Base.ODKUInputOrdinal
	_, err = proc.NextODKUInputOrdinal(1)
	require.Error(t, err)
	require.Equal(t, end, *proc.Base.ODKUInputOrdinal)
	proc.ResetODKUResult()
	start, err = proc.NextODKUInputOrdinal(1)
	require.NoError(t, err)
	require.Equal(t, odkuRemoteOrdinalBlockSize, start)
	max := ^uint64(0)
	require.Error(t, proc.SetODKUInputOrdinalBase(max))
	require.Equal(t, start+1, *proc.Base.ODKUInputOrdinal)
	proc.Base.odkuInputOrdinalLimit = 0
	*proc.Base.ODKUInputOrdinal = max - 1
	_, err = proc.NextODKURemoteOrdinalBase()
	require.Error(t, err)
	require.Equal(t, max-1, *proc.Base.ODKUInputOrdinal)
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

func TestGetQueryContextErrorDeadlineAndFence(t *testing.T) {
	proc := NewTopProcess(context.Background(), mpool.MustNewZero(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	expired, stop := context.WithTimeoutCause(context.Background(), 0, moerr.CauseHandleRequest)
	defer stop()
	proc.ExecutionContextBase().queryContext = expired
	require.ErrorIs(t, proc.GetQueryContextError(), context.DeadlineExceeded)
	fenced, cancel := context.WithCancelCause(context.Background())
	proc.ExecutionContextBase().queryContext = fenced
	fence := moerr.NewCannotCommitOnInvalidCNNoCtx()
	cancel(fence)
	require.ErrorIs(t, proc.GetQueryContextError(), fence)
}
