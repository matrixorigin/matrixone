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

package iscp

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

type closeCountingChanges struct {
	engine.ChangesHandle
	closed int
}

func (c *closeCountingChanges) Close() error { c.closed++; return nil }

type iterationMVEngine struct{ *mvTestCatalog }

func (e iterationMVEngine) LatestLogtailAppliedTime() timestamp.Timestamp {
	return timestamp.Timestamp{PhysicalTime: 20}
}

func (e iterationMVEngine) New(context.Context, client.TxnOperator) error { return nil }

func (r *materializedViewTestRelation) CopyTableDef(ctx context.Context) *planpb.TableDef {
	return r.GetTableDef(ctx)
}

func TestSharedIterationSettlesInvalidMVWithoutOpeningItsSource(t *testing.T) {
	info := &ConsumerInfo{ConsumerType: int8(ConsumerType_MaterializedView), DBName: "db", TableName: "healthy_mv",
		RefreshSQL: "select service, count(*) requests from db.events group by service"}
	anchor := &planpb.TableDef{DbName: "db", Name: "events", DbId: 1, TblId: 11, TableType: "r"}
	healthySource := &planpb.TableDef{DbName: "db", Name: "extra", DbId: 1, TblId: 12, TableType: "r"}
	catalog := newMVTestCatalog(t, info, anchor, healthySource)
	stale := *info
	stale.TableName = "removed_mv"
	stale.SrcTables = append(append([]TableInfo(nil), info.SrcTables...), TableInfo{DBName: "db", DBID: 1, TableName: "gone", TableID: 13})
	specs := []*JobSpec{{ConsumerInfo: stale}, {ConsumerInfo: *info}}
	prev := []*JobStatus{{LSN: 1, Stage: JobStage_Running}, {LSN: 1, Stage: JobStage_Running}}
	stub := gostub.StubFunc(&GetJobSpecs, specs, prev, []types.TS{{}, {}}, nil)
	t.Cleanup(stub.Reset)
	var settled []string
	stub.Stub(&FlushJobStatusOnIterationState, func(_ context.Context, _ string, _ engine.Engine, _ client.TxnClient,
		_ uint32, _ uint64, names []string, _ []uint64, _ []uint64, _ []*JobStatus,
		_ *types.TS, state int8, _ []uint64) error {
		require.Equal(t, ISCPJobState_Error, state)
		settled = append(settled, names...)
		return nil
	})
	ctrl := gomock.NewController(t)
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(catalog.txn, nil)
	catalog.txn.(*mock_frontend.MockTxnOperator).EXPECT().Rollback(gomock.Any()).Return(nil)
	opened := &closeCountingChanges{}
	stop := errors.New("healthy source opened")
	stub.Stub(&CollectChanges, func(ctx context.Context, rel engine.Relation, _, _ types.TS, _ *mpool.MPool) (engine.ChangesHandle, error) {
		switch rel.GetTableID(ctx) {
		case 11:
			return opened, nil
		case 12:
			return nil, stop
		default:
			t.Fatalf("stale source was opened: %d", rel.GetTableID(ctx))
			return nil, nil
		}
	})
	iter := &IterationContext{tableID: 11, accountID: 0,
		sourceTables: []TableInfo{info.SrcTables[0], info.SrcTables[1], stale.SrcTables[2]},
		jobNames:     []string{"stale", "healthy"}, jobIDs: []uint64{1, 2}, lsn: []uint64{2, 2},
		stages: []int8{JobStage_Running, JobStage_Running}, fromTS: types.BuildTS(10, 0), toTS: types.BuildTS(20, 0)}
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()); mpool.DeleteMPool(mp) })
	require.ErrorIs(t, ExecuteIteration(t.Context(), "cn", iterationMVEngine{catalog}, txnClient, iter, mp), stop)
	require.Equal(t, []string{"stale"}, settled)
	require.Equal(t, []string{"healthy"}, iter.jobNames)
	require.Equal(t, info.SrcTables, iter.sourceTables)
	require.Equal(t, 1, opened.closed)
}

func TestExecuteIterationClosesEarlierSourcesOnOpenFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	first, second := mock_frontend.NewMockRelation(ctrl), mock_frontend.NewMockRelation(ctrl)
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	eng.EXPECT().LatestLogtailAppliedTime().Return(timestamp.Timestamp{PhysicalTime: 20})
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txn, nil)
	eng.EXPECT().New(gomock.Any(), txn).Return(nil)
	txn.EXPECT().Rollback(gomock.Any()).Return(nil)
	eng.EXPECT().Database(gomock.Any(), "db", txn).Return(db, nil).AnyTimes()
	db.EXPECT().Relation(gomock.Any(), "first", nil).Return(first, nil).AnyTimes()
	db.EXPECT().Relation(gomock.Any(), "second", nil).Return(second, nil)
	first.EXPECT().GetTableID(gomock.Any()).Return(uint64(11)).AnyTimes()
	second.EXPECT().GetTableID(gomock.Any()).Return(uint64(12))
	first.EXPECT().CopyTableDef(gomock.Any()).Return(&planpb.TableDef{TblId: 11}).AnyTimes()
	sources := []TableInfo{{DBName: "db", TableName: "first", TableID: 11}, {DBName: "db", TableName: "second", TableID: 12}}
	stub := gostub.StubFunc(&GetJobSpecs, []*JobSpec{{ConsumerInfo: ConsumerInfo{SrcTable: sources[0], SrcTables: sources}}}, []*JobStatus{{LSN: 1, Stage: JobStage_Running}}, []types.TS{{}}, nil)
	t.Cleanup(stub.Reset)
	opened := &closeCountingChanges{}
	failure := errors.New("second source open failed")
	stub.Stub(&CollectChanges, func(_ context.Context, rel engine.Relation, _, _ types.TS, _ *mpool.MPool) (engine.ChangesHandle, error) {
		if rel == first {
			return opened, nil
		}
		require.Same(t, second, rel)
		return nil, failure
	})
	iter := &IterationContext{tableID: 11, sourceTables: sources, jobNames: []string{"job"}, jobIDs: []uint64{1}, lsn: []uint64{1}, stages: []int8{JobStage_Running}, fromTS: types.BuildTS(10, 0), toTS: types.BuildTS(20, 0)}
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()); mpool.DeleteMPool(mp) })
	require.ErrorIs(t, ExecuteIteration(t.Context(), "cn", eng, txnClient, iter, mp), failure)
	require.Equal(t, 1, opened.closed, "partial acquisition must close each owned handle once")
}

func TestResolveSingleSourceInsertIndexesWithRetainedRowID(t *testing.T) {
	def := &planpb.TableDef{
		Cols:          []*planpb.ColDef{{Name: "id"}, {Name: "value"}, {Name: "__mo_cpkey"}, {Name: "__mo_commit_ts"}},
		Name2ColIndex: map[string]int32{"id": 0, "value": 1},
		Pkey:          &planpb.PrimaryKeyDef{Names: []string{"id"}},
	}

	tsIdx, pkIdx := resolveSingleSourceInsertIndexes(def, false)
	require.Equal(t, 3, tsIdx)
	require.Equal(t, 0, pkIdx)

	tsIdx, pkIdx = resolveSingleSourceInsertIndexes(def, true)
	require.Equal(t, 4, tsIdx)
	require.Equal(t, 1, pkIdx)
}

func TestResolveMVBatchIndexesUsesRetainedBatchLayout(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer mpool.DeleteMPool(mp)
	def := &planpb.TableDef{
		Pkey: &planpb.PrimaryKeyDef{Names: []string{"id"}},
	}
	bat := batch.NewWithSize(4)
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
	bat.Vecs[3] = vector.NewVec(types.T_TS.ToType(), mp)
	defer bat.Clean(mp)

	tsIdx, pkIdx := resolveMVBatchIndexes(bat, def, true, true)
	require.Equal(t, 3, tsIdx)
	require.Equal(t, 0, pkIdx)
}

func TestEnsureISCPInsertBatchAttrsRestoresPersistedObjectSchema(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer mpool.DeleteMPool(mp)

	def := &planpb.TableDef{Cols: []*planpb.ColDef{
		{Name: "event_id"},
		{Name: "bytes_sent"},
		{Name: objectio.DefaultCommitTS_Attr},
	}}
	bat := batch.NewWithSize(4)
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[3] = vector.NewVec(types.T_TS.ToType(), mp)
	var block types.Blockid
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.NewRowid(&block, 0), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(7), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[2], int64(99), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[3], types.BuildTS(10, 0), false, mp))
	bat.SetRowCount(1)

	attrs, err := iscpInsertBatchAttrs(bat, def, true)
	require.NoError(t, err)
	require.Equal(t, []string{
		catalog.Row_ID, "event_id", "bytes_sent", objectio.DefaultCommitTS_Attr,
	}, attrs)

	atomicBat := NewAtomicBatch(mp)
	atomicBat.Attrs = attrs
	packer := types.NewPacker()
	defer packer.Close()
	atomicBat.Append(packer, bat, 3, 0)
	rows, err := materializedViewRowsFromBatch(atomicBat, true)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, int64(7), rows[0].Values["event_id"])
	require.Equal(t, int64(99), rows[0].Values["bytes_sent"])
	atomicBat.Close()
	require.Zero(t, mp.CurrNB())
}

func TestEnsureISCPInsertBatchAttrsRejectsUnknownLayout(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer mpool.DeleteMPool(mp)
	def := &planpb.TableDef{Cols: []*planpb.ColDef{
		{Name: "event_id"},
		{Name: objectio.DefaultCommitTS_Attr},
	}}
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_TS.ToType(), mp)
	defer bat.Clean(mp)

	_, err := iscpInsertBatchAttrs(bat, def, true)
	require.ErrorContains(t, err, "schema mismatch")
}

func TestAtomicBatchRetainsRowsWithDistinctRowIDs(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer mpool.DeleteMPool(mp)
	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_TS.ToType(), mp)
	var block types.Blockid
	ts := types.BuildTS(1, 0)
	for i := 0; i < 3; i++ {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.NewRowid(&block, uint32(i)), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(i+1), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], ts, false, mp))
	}
	bat.SetRowCount(3)
	atomicBat := NewAtomicBatch(mp)
	packer := types.NewPacker()
	defer packer.Close()
	atomicBat.Append(packer, bat, 2, 0)
	require.Equal(t, 3, atomicBat.Rows.Len())
	atomicBat.Close()
	require.Zero(t, mp.CurrNB())
}

func TestMaterializedViewDeleteRowsRetainCommitTS(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer mpool.DeleteMPool(mp)
	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_TS.ToType(), mp)
	var block types.Blockid
	rowid := types.NewRowid(&block, 7)
	commitTS := types.BuildTS(20, 3)
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], rowid, false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(42), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[2], commitTS, false, mp))
	bat.SetRowCount(1)
	atomicBat := NewAtomicBatch(mp)
	atomicBat.Attrs = []string{catalog.Row_ID, objectio.TombstoneAttr_PK_Attr, objectio.DefaultCommitTS_Attr}
	defer atomicBat.Close()
	packer := types.NewPacker()
	defer packer.Close()
	atomicBat.Append(packer, bat, 2, 1)
	rows, err := materializedViewRowsFromBatch(atomicBat, false)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, rowid, rows[0].RowID)
	require.Equal(t, commitTS, rows[0].CommitTS)
	atomicBat.Close()
	require.Zero(t, mp.CurrNB())
}

type iscpLogBatch struct {
	jobNames   []string
	jobIDs     []uint64
	jobSpecs   []string
	jobStatuss []string
	// watermarks mirrors the durable mo_iscp_log.watermark column, the
	// consumption boundary collectChangesCtxForJobs reads. An omitted entry
	// defaults to the zero TS a freshly registered row carries.
	watermarks []string
}

func TestGetJobSpecsReadsAcrossBatchesAndMatchesJobsByKey(t *testing.T) {
	oldExecWithResult := ExecWithResult
	defer func() {
		ExecWithResult = oldExecWithResult
	}()

	result, mp := newISCPLogResult(t, []iscpLogBatch{
		{
			jobNames:   []string{"index_idx02"},
			jobIDs:     []uint64{2},
			jobSpecs:   []string{mustMarshalJobSpec(t, "idx02")},
			jobStatuss: []string{mustMarshalJobStatus(t, 22, JobStage_Running)},
		},
		{
			jobNames:   []string{"index_idx01"},
			jobIDs:     []uint64{3},
			jobSpecs:   []string{mustMarshalJobSpec(t, "idx01")},
			jobStatuss: []string{mustMarshalJobStatus(t, 33, JobStage_Init)},
		},
	})
	defer func() {
		require.Equal(t, int64(0), mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	ExecWithResult = func(context.Context, string, string, client.TxnOperator, ...executor.StatementOption) (executor.Result, error) {
		return result, nil
	}

	jobSpecs, prevStatuses, _, err := GetJobSpecs(
		context.Background(),
		"",
		nil,
		nil,
		nil,
		0,
		42,
		[]string{"index_idx01", "index_idx02"},
		[]uint64{101, 202},
		types.TS{},
		[]*JobStatus{{}, {}},
		[]uint64{3, 2},
	)
	require.NoError(t, err)
	require.Equal(t, "idx01", jobSpecs[0].IndexName)
	require.Equal(t, "idx02", jobSpecs[1].IndexName)
	require.Equal(t, uint64(33), prevStatuses[0].LSN)
	require.Equal(t, uint64(22), prevStatuses[1].LSN)
}

func TestGetJobSpecsEscapesJobNameLiteral(t *testing.T) {
	oldExecWithResult := ExecWithResult
	defer func() {
		ExecWithResult = oldExecWithResult
	}()

	jobName := `index_'idx\01`
	result, mp := newISCPLogResult(t, []iscpLogBatch{
		{
			jobNames:   []string{jobName},
			jobIDs:     []uint64{3},
			jobSpecs:   []string{mustMarshalJobSpec(t, "idx01")},
			jobStatuss: []string{mustMarshalJobStatus(t, 33, JobStage_Running)},
		},
	})
	defer func() {
		require.Equal(t, int64(0), mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	var capturedSQL string
	ExecWithResult = func(_ context.Context, sql string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		capturedSQL = sql
		return result, nil
	}

	jobSpecs, _, _, err := GetJobSpecs(
		context.Background(), "", nil, nil, nil, 0, 42,
		[]string{jobName}, []uint64{101}, types.TS{},
		[]*JobStatus{{}}, []uint64{3},
	)
	require.NoError(t, err)
	require.Equal(t, "idx01", jobSpecs[0].IndexName)
	require.Contains(t, capturedSQL, `job_name = 'index_''idx\\01'`)
}

func TestGetJobSpecsMissingJobFlushesPermanentErrorWithoutNilStatuses(t *testing.T) {
	oldExecWithResult := ExecWithResult
	oldFlushJobStatusOnIterationState := FlushJobStatusOnIterationState
	defer func() {
		ExecWithResult = oldExecWithResult
		FlushJobStatusOnIterationState = oldFlushJobStatusOnIterationState
	}()

	result, mp := newISCPLogResult(t, []iscpLogBatch{
		{
			jobNames:   []string{"index_idx02"},
			jobIDs:     []uint64{2},
			jobSpecs:   []string{mustMarshalJobSpec(t, "idx02")},
			jobStatuss: []string{mustMarshalJobStatus(t, 22, JobStage_Running)},
		},
	})
	defer func() {
		require.Equal(t, int64(0), mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	ExecWithResult = func(context.Context, string, string, client.TxnOperator, ...executor.StatementOption) (executor.Result, error) {
		return result, nil
	}

	var capturedStatuses []*JobStatus
	FlushJobStatusOnIterationState = func(
		_ context.Context,
		_ string,
		_ engine.Engine,
		_ client.TxnClient,
		_ uint32,
		_ uint64,
		_ []string,
		_ []uint64,
		_ []uint64,
		jobStatuses []*JobStatus,
		_ *types.TS,
		_ int8,
		_ []uint64,
	) error {
		capturedStatuses = jobStatuses
		return nil
	}

	_, _, _, err := GetJobSpecs(
		context.Background(),
		"",
		nil,
		nil,
		nil,
		0,
		42,
		[]string{"index_idx01", "index_idx02"},
		[]uint64{101, 202},
		types.TS{},
		make([]*JobStatus, 2),
		[]uint64{3, 2},
	)
	require.Error(t, err)
	require.True(t, isPermanentError(err))
	require.Len(t, capturedStatuses, 2)
	require.NotNil(t, capturedStatuses[0])
	require.NotNil(t, capturedStatuses[1])
	require.Equal(t, uint64(101), capturedStatuses[0].LSN)
	require.Equal(t, uint64(202), capturedStatuses[1].LSN)
}

func TestGetJobSpecsFlushesPermanentErrorForInvalidRows(t *testing.T) {
	oldExecWithResult := ExecWithResult
	oldFlushJobStatusOnIterationState := FlushJobStatusOnIterationState
	defer func() {
		ExecWithResult = oldExecWithResult
		FlushJobStatusOnIterationState = oldFlushJobStatusOnIterationState
	}()

	testCases := []struct {
		name    string
		batches []iscpLogBatch
	}{
		{
			name: "unexpected job",
			batches: []iscpLogBatch{
				{
					jobNames:   []string{"index_idx02"},
					jobIDs:     []uint64{2},
					jobSpecs:   []string{mustMarshalJobSpec(t, "idx02")},
					jobStatuss: []string{mustMarshalJobStatus(t, 22, JobStage_Running)},
				},
			},
		},
		{
			name: "duplicate job",
			batches: []iscpLogBatch{
				{
					jobNames:   []string{"index_idx01"},
					jobIDs:     []uint64{1},
					jobSpecs:   []string{mustMarshalJobSpec(t, "idx01")},
					jobStatuss: []string{mustMarshalJobStatus(t, 11, JobStage_Running)},
				},
				{
					jobNames:   []string{"index_idx01"},
					jobIDs:     []uint64{1},
					jobSpecs:   []string{mustMarshalJobSpec(t, "idx01")},
					jobStatuss: []string{mustMarshalJobStatus(t, 12, JobStage_Running)},
				},
			},
		},
		{
			name: "invalid job spec",
			batches: []iscpLogBatch{
				{
					jobNames:   []string{"index_idx01"},
					jobIDs:     []uint64{1},
					jobSpecs:   []string{`"invalid-job-spec"`},
					jobStatuss: []string{mustMarshalJobStatus(t, 11, JobStage_Running)},
				},
			},
		},
		{
			name: "invalid job status",
			batches: []iscpLogBatch{
				{
					jobNames:   []string{"index_idx01"},
					jobIDs:     []uint64{1},
					jobSpecs:   []string{mustMarshalJobSpec(t, "idx01")},
					jobStatuss: []string{`"invalid-job-status"`},
				},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result, mp := newISCPLogResult(t, tc.batches)
			defer func() {
				require.Equal(t, int64(0), mp.CurrNB())
				mpool.DeleteMPool(mp)
			}()

			ExecWithResult = func(context.Context, string, string, client.TxnOperator, ...executor.StatementOption) (executor.Result, error) {
				return result, nil
			}

			var capturedStatuses []*JobStatus
			FlushJobStatusOnIterationState = func(
				_ context.Context,
				_ string,
				_ engine.Engine,
				_ client.TxnClient,
				_ uint32,
				_ uint64,
				_ []string,
				_ []uint64,
				_ []uint64,
				jobStatuses []*JobStatus,
				_ *types.TS,
				_ int8,
				_ []uint64,
			) error {
				capturedStatuses = jobStatuses
				return nil
			}

			jobSpecs, prevStatuses, _, err := GetJobSpecs(
				context.Background(),
				"",
				nil,
				nil,
				nil,
				0,
				42,
				[]string{"index_idx01"},
				[]uint64{101},
				types.TS{},
				[]*JobStatus{nil},
				[]uint64{1},
			)
			require.Error(t, err)
			require.True(t, isPermanentError(err))
			require.Nil(t, jobSpecs)
			require.Nil(t, prevStatuses)
			require.Len(t, capturedStatuses, 1)
			require.NotNil(t, capturedStatuses[0])
			require.Equal(t, uint64(101), capturedStatuses[0].LSN)
		})
	}
}

func TestNormalizeJobStatusesResizesAndFillsNilEntries(t *testing.T) {
	statuses := normalizeJobStatuses(
		[]*JobStatus{{Stage: JobStage_Running}},
		[]uint64{10, 20},
	)

	require.Len(t, statuses, 2)
	require.Equal(t, JobStage_Running, statuses[0].Stage)
	require.Equal(t, uint64(10), statuses[0].LSN)
	require.NotNil(t, statuses[1])
	require.Equal(t, uint64(20), statuses[1].LSN)
}

func TestFlushFinalJobStatusUsesCurrentJobLSNAsPrevLSN(t *testing.T) {
	oldFlushJobStatusOnIterationState := FlushJobStatusOnIterationState
	defer func() {
		FlushJobStatusOnIterationState = oldFlushJobStatusOnIterationState
	}()

	iterCtx := &IterationContext{
		accountID: 7,
		tableID:   42,
		jobNames:  []string{"job_first", "job_second"},
		jobIDs:    []uint64{101, 202},
		lsn:       []uint64{11, 22},
	}
	status := &JobStatus{From: types.BuildTS(100, 0), To: types.BuildTS(200, 0)}
	status.SetError(moerr.NewInternalErrorNoCtx("sink failed"))

	var capturedJobNames []string
	var capturedJobIDs []uint64
	var capturedLSNs []uint64
	var capturedPrevLSN []uint64
	var capturedStatuses []*JobStatus
	var capturedState int8
	FlushJobStatusOnIterationState = func(
		_ context.Context,
		_ string,
		_ engine.Engine,
		_ client.TxnClient,
		_ uint32,
		_ uint64,
		jobNames []string,
		jobIDs []uint64,
		lsns []uint64,
		jobStatuses []*JobStatus,
		_ *types.TS,
		state int8,
		prevLSN []uint64,
	) error {
		capturedJobNames = append([]string(nil), jobNames...)
		capturedJobIDs = append([]uint64(nil), jobIDs...)
		capturedLSNs = append([]uint64(nil), lsns...)
		capturedPrevLSN = append([]uint64(nil), prevLSN...)
		capturedStatuses = append([]*JobStatus(nil), jobStatuses...)
		capturedState = state
		return nil
	}

	err := flushFinalJobStatusOnIterationState(
		context.Background(),
		"",
		nil,
		nil,
		iterCtx,
		1,
		status,
		nil,
		ISCPJobState_Error,
	)
	require.NoError(t, err)
	require.Equal(t, []string{"job_second"}, capturedJobNames)
	require.Equal(t, []uint64{202}, capturedJobIDs)
	require.Equal(t, []uint64{22}, capturedLSNs)
	require.Equal(t, []uint64{22}, capturedPrevLSN)
	require.Same(t, status, capturedStatuses[0])
	require.Equal(t, ISCPJobState_Error, capturedState)
}

func newISCPLogResult(t *testing.T, batches []iscpLogBatch) (executor.Result, *mpool.MPool) {
	t.Helper()

	mp := mpool.MustNewZero()
	memRes := executor.NewMemResult(
		[]types.Type{
			types.T_varchar.ToType(),
			types.T_uint64.ToType(),
			types.T_json.ToType(),
			types.T_json.ToType(),
			types.T_varchar.ToType(),
		},
		mp,
	)
	for _, batch := range batches {
		memRes.NewBatchWithRowCount(len(batch.jobNames))
		require.NoError(t, executor.AppendStringRows(memRes, 0, batch.jobNames))
		require.NoError(t, executor.AppendFixedRows(memRes, 1, batch.jobIDs))
		require.NoError(t, executor.AppendBytesRows(memRes, 2, encodeJSONRows(t, batch.jobSpecs)))
		require.NoError(t, executor.AppendBytesRows(memRes, 3, encodeJSONRows(t, batch.jobStatuss)))
		require.NoError(t, executor.AppendStringRows(memRes, 4, iscpLogWatermarks(batch)))
	}
	return memRes.GetResult(), mp
}

func iscpLogWatermarks(batch iscpLogBatch) []string {
	watermarks := make([]string, len(batch.jobNames))
	zero := types.TS{}.ToString()
	for i := range watermarks {
		watermarks[i] = zero
		if i < len(batch.watermarks) && batch.watermarks[i] != "" {
			watermarks[i] = batch.watermarks[i]
		}
	}
	return watermarks
}

func mustMarshalJobSpec(t *testing.T, indexName string) string {
	t.Helper()
	jobSpec, err := MarshalJobSpec(&JobSpec{
		ConsumerInfo: ConsumerInfo{
			IndexName: indexName,
		},
	})
	require.NoError(t, err)
	return jobSpec
}

func mustMarshalJobStatus(t *testing.T, lsn uint64, stage int8) string {
	t.Helper()
	jobStatus, err := json.Marshal(&JobStatus{
		LSN:   lsn,
		Stage: stage,
	})
	require.NoError(t, err)
	return string(jobStatus)
}

func TestAtomicInitCompletionStatusCarriesDurableEvidence(t *testing.T) {
	previous := &JobStatus{
		LSN:              7,
		Stage:            JobStage_Init,
		LifecycleVersion: atomicInitLifecycleVersion + 1,
		TaskID:           9,
		ErrorCode:        2,
		ErrorMsg:         "old error",
	}

	completed := atomicInitCompletionStatus(previous, 8)

	require.Equal(t, uint64(8), completed.LSN)
	require.Equal(t, int8(JobStage_Running), completed.Stage)
	require.Equal(t, atomicInitLifecycleVersion+1, completed.LifecycleVersion)
	require.Equal(t, uint64(9), completed.TaskID)
	require.Zero(t, completed.ErrorCode)
	require.Empty(t, completed.ErrorMsg)
	// Building the completion must not mutate the snapshot read from catalog.
	require.Equal(t, uint64(7), previous.LSN)
	require.Equal(t, int8(JobStage_Init), previous.Stage)

	legacy := atomicInitCompletionStatus(&JobStatus{}, 1)
	require.Equal(t, atomicInitLifecycleVersion, legacy.LifecycleVersion)
}

func encodeJSONRows(t *testing.T, rows []string) [][]byte {
	t.Helper()
	encodedRows := make([][]byte, len(rows))
	for i, row := range rows {
		byteJSON, err := types.ParseStringToByteJson(row)
		require.NoError(t, err)
		encodedRows[i], err = types.EncodeJson(byteJSON)
		require.NoError(t, err)
	}
	return encodedRows
}

func TestFlushStatusSucceedsOnOneAffectedRow(t *testing.T) {
	oldExecWithResult := ExecWithResult
	defer func() {
		ExecWithResult = oldExecWithResult
	}()

	ExecWithResult = func(_ context.Context, _ string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		return executor.Result{AffectedRows: 1}, nil
	}

	err := FlushStatus(
		context.Background(),
		"",
		nil,
		0,
		0,
		"test_job",
		1,
		&JobStatus{Stage: JobStage_Running},
		nil,
		ISCPJobState_Error,
		0,
	)
	require.NoError(t, err)
}

func TestFlushStatusErrorsOnZeroAffectedRows(t *testing.T) {
	oldExecWithResult := ExecWithResult
	defer func() {
		ExecWithResult = oldExecWithResult
	}()

	ExecWithResult = func(_ context.Context, _ string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		return executor.Result{AffectedRows: 0}, nil
	}

	err := FlushStatus(
		context.Background(),
		"",
		nil,
		0,
		0,
		"test_job",
		1,
		&JobStatus{Stage: JobStage_Running},
		nil,
		ISCPJobState_Error,
		0,
	)
	require.Error(t, err)
	require.ErrorIs(t, err, errISCPStatusCASLost)
	require.False(t, isPermanentError(err))
	require.Contains(t, err.Error(), "affected 0 rows")
}

// TestGetJobSpecsPermanentErrorFailsWhenFlushReturnsError verifies that when
// FlushPermanentErrorMessage fails (e.g. because the conditional UPDATE affects
// 0 rows), GetJobSpecs returns a non-permanent error so that ExecuteIteration
// does NOT swallow it as handled.
func TestGetJobSpecsPermanentErrorFailsWhenFlushReturnsError(t *testing.T) {
	oldExecWithResult := ExecWithResult
	oldFlushJobStatusOnIterationState := FlushJobStatusOnIterationState
	defer func() {
		ExecWithResult = oldExecWithResult
		FlushJobStatusOnIterationState = oldFlushJobStatusOnIterationState
	}()

	result, mp := newISCPLogResult(t, []iscpLogBatch{
		{
			jobNames:   []string{"index_idx02"},
			jobIDs:     []uint64{2},
			jobSpecs:   []string{mustMarshalJobSpec(t, "idx02")},
			jobStatuss: []string{mustMarshalJobStatus(t, 22, JobStage_Running)},
		},
	})
	defer func() {
		require.Equal(t, int64(0), mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	ExecWithResult = func(_ context.Context, _ string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		return result, nil
	}

	FlushJobStatusOnIterationState = func(
		_ context.Context,
		_ string,
		_ engine.Engine,
		_ client.TxnClient,
		_ uint32,
		_ uint64,
		_ []string,
		_ []uint64,
		_ []uint64,
		_ []*JobStatus,
		_ *types.TS,
		_ int8,
		_ []uint64,
	) error {
		return moerr.NewInternalErrorNoCtx("update affected 0 rows for job")
	}

	_, _, _, err := GetJobSpecs(
		context.Background(),
		"",
		nil,
		nil,
		nil,
		0,
		42,
		[]string{"index_idx01", "index_idx02"},
		[]uint64{101, 202},
		types.TS{},
		make([]*JobStatus, 2),
		[]uint64{3, 2},
	)
	require.Error(t, err)
	require.False(t, isPermanentError(err))
}

func TestSharedIterationClaimAfterRetirement(t *testing.T) {
	for _, kind := range []ConsumerType{ConsumerType_IndexSync, ConsumerType_CNConsumer} {
		for _, retired := range []int{0, 1} {
			for _, cleanupErr := range []error{nil, fmt.Errorf("rollback cleanup failed")} {
				t.Run(fmt.Sprintf("consumer=%d/retired=%d/cleanup=%t", kind, retired, cleanupErr != nil), func(t *testing.T) {
					testSharedIterationClaimAfterRetirement(t, kind, retired, cleanupErr)
				})
			}
		}
	}
}

func testSharedIterationClaimAfterRetirement(t *testing.T, kind ConsumerType, retired int, cleanupErr error) {
	ctx := t.Context()
	def := makeEvolvedCompositePKTableDef()
	def.Indexes = []*planpb.IndexDef{{IndexName: "idx", IndexAlgo: testDeadlockAlgo, TableExist: true}}
	spec := &JobSpec{
		ConsumerInfo: ConsumerInfo{ConsumerType: int8(kind), IndexName: "idx",
			SrcTable: TableInfo{DBName: "db", TableName: def.Name, TableID: def.TblId}},
		TriggerSpec: TriggerSpec{JobType: TriggerType_Default},
	}
	exec := newRuntimeTestExecutor()
	table := NewTableEntry(exec, 0, 1, def.TblId, "db", def.Name)
	exec.setTable(table)
	wm, to := types.BuildTS(100, 0), types.BuildTS(200, 0)
	for i, name := range []string{"a", "b"} {
		_, err := table.AddOrUpdateSinker(ctx, name, spec, &JobStatus{LSN: 5, Stage: JobStage_Running},
			uint64(i+1), wm, ISCPJobState_Completed, 0)
		require.NoError(t, err)
	}
	iters, _ := table.getCandidate()
	require.Len(t, iters, 1)
	iter := iters[0]
	require.Len(t, iter.jobNames, 2)
	iter.toTS = to
	require.NoError(t, table.markIterationPending(iter))
	// Pick by position after scheduling, independently of map iteration order.
	live := 1 - retired
	liveName, liveID := iter.jobNames[live], iter.jobIDs[live]

	ctrl := gomock.NewController(t)
	eng, txns := mock_frontend.NewMockEngine(ctrl), mock_frontend.NewMockTxnClient(ctrl)
	db, rel := mock_frontend.NewMockDatabase(ctrl), mock_frontend.NewMockRelation(ctrl)
	read, claim := &iscpTxnForTest{}, &iscpTxnForTest{rollbackErr: cleanupErr}
	eng.EXPECT().LatestLogtailAppliedTime().Return(timestamp.Timestamp{}).AnyTimes()
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	// No recovery transaction is available, even for a transient failure.
	for _, txn := range []*iscpTxnForTest{read, claim} {
		txns.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txn, nil)
	}
	// Resolve the anchor and then its change stream in the same read transaction.
	eng.EXPECT().Database(gomock.Any(), "db", read).Return(db, nil).Times(2)
	db.EXPECT().Relation(gomock.Any(), def.Name, nil).Return(rel, nil).Times(2)
	rel.EXPECT().CopyTableDef(gomock.Any()).Return(def).Times(3)
	rel.EXPECT().GetTableID(gomock.Any()).Return(def.TblId).Times(3)
	changes := &closeCountingChanges{}
	rel.EXPECT().CollectChanges(gomock.Any(), wm.Next(), to, false, nil).Return(changes, nil)
	sid := t.Name()
	rt := moruntime.DefaultRuntime()
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, executor.SQLExecutor(targetDDLExecutor{}))
	moruntime.SetupServiceBasedRuntime(sid, rt)
	t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(sid, rt) })

	oldSpecs, oldExec := GetJobSpecs, ExecWithResult
	t.Cleanup(func() { GetJobSpecs, ExecWithResult = oldSpecs, oldExec })
	GetJobSpecs = func(context.Context, string, client.TxnClient, engine.Engine, client.TxnOperator,
		uint32, uint64, []string, []uint64, types.TS, []*JobStatus, []uint64,
	) ([]*JobSpec, []*JobStatus, []types.TS, error) {
		prev := []*JobStatus{
			{LSN: 5, Stage: JobStage_Running, ErrorCode: 7},
			{LSN: 5, Stage: JobStage_Running, ErrorCode: 7},
		}
		return []*JobSpec{spec, spec}, prev, []types.TS{wm, wm}, nil
	}
	ExecWithResult = func(_ context.Context, sql, _ string, txn client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		require.Contains(t, sql, "drop_at IS NULL")
		require.Contains(t, sql, "JSON_EXTRACT(job_status, '$.LSN') = '5'")
		require.NotContains(t, sql, "watermark =")
		require.Same(t, claim, txn)
		require.Contains(t, sql, "SET job_state = 2,")
		if strings.Contains(sql, "job_name = '"+iter.jobNames[retired]+"'") {
			return executor.Result{}, nil
		}
		require.Contains(t, sql, "job_name = '"+liveName+"'")
		require.Contains(t, sql, fmt.Sprintf("job_id = %d ", liveID))
		return executor.Result{AffectedRows: 1}, nil
	}
	if cleanupErr != nil {
		err := retryISCPTaskIteration(ctx, func() error {
			return ExecuteIterationWithRuntime(ctx, exec, sid, eng, txns, iter, nil)
		})
		require.ErrorIs(t, err, errISCPStatusCASLost)
		require.ErrorIs(t, err, cleanupErr)
	} else {
		w := worker{ctx: ctx, exec: exec, cnUUID: sid, cnEngine: eng, cnTxnClient: txns}
		w.onItem(iter)
	}
	require.Equal(t, 1, changes.closed)
	require.True(t, claim.rolledBack)
	require.False(t, claim.committed)
	lsn, state, ok := table.getJobState(liveName)
	require.True(t, ok)
	require.Equal(t, uint64(5), lsn)
	require.Equal(t, ISCPJobState_Completed, state)

	// Replay retirement and the unchanged durable peer. The failed claim
	// never published LSN 6, so the next claim must still compare against 5.
	_, err := table.AddOrUpdateSinker(ctx, iter.jobNames[retired], spec, &JobStatus{LSN: 5, Stage: JobStage_Running},
		iter.jobIDs[retired], wm, ISCPJobState_Completed, 1)
	require.NoError(t, err)
	_, err = table.AddOrUpdateSinker(ctx, liveName, spec, &JobStatus{LSN: 5, Stage: JobStage_Running, ErrorCode: 7},
		liveID, wm, ISCPJobState_Completed, 0)
	require.NoError(t, err)
	next, _ := table.getCandidate()
	require.Len(t, next, 1)
	require.Equal(t, []string{liveName}, next[0].jobNames)
	require.Equal(t, []uint64{6}, next[0].lsn)
	require.Equal(t, wm.Next(), next[0].fromTS)
	require.NoError(t, table.markIterationPending(next[0]))

	// The live peer can claim the retry and publish its tail at that LSN.
	reclaim, output := &iscpTxnForTest{}, &iscpTxnForTest{}
	txns.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(reclaim, nil)
	ExecWithResult = func(_ context.Context, sql, _ string, txn client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		require.Contains(t, sql, "job_name = '"+liveName+"'")
		require.Contains(t, sql, fmt.Sprintf("job_id = %d ", liveID))
		if txn == reclaim {
			require.Contains(t, sql, "SET job_state = 2,")
			require.Contains(t, sql, "JSON_EXTRACT(job_status, '$.LSN') = '5'")
		} else {
			require.Same(t, output, txn)
			require.True(t, reclaim.committed)
			require.Contains(t, sql, "JSON_EXTRACT(job_status, '$.LSN') = '6'")
			require.Contains(t, sql, "drop_at IS NULL AND job_state = 2")
			require.Contains(t, sql, "watermark = '"+to.ToString()+"'")
		}
		return executor.Result{AffectedRows: 1}, nil
	}
	status := &JobStatus{Stage: JobStage_Running, From: next[0].fromTS, To: to}
	require.NoError(t, FlushJobStatusOnIterationState(ctx, sid, eng, txns, 0, def.TblId,
		next[0].jobNames, next[0].jobIDs, next[0].lsn, []*JobStatus{status}, nil, ISCPJobState_Running, []uint64{5}))
	r := NewDataRetriever(ctx, 0, def.TblId, liveName, liveID, status, next[0].lsn[0], ISCPDataType_Tail)
	defer r.Close()
	require.NoError(t, finishISCPTransaction(ctx, output, r.UpdateWatermark(ctx, sid, output)))
	require.True(t, output.committed)
}
