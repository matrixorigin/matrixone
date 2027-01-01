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

package iscp

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestISCPResolveInsertBatchColIndices(t *testing.T) {
	t.Run("single PK with trailing rowid", func(t *testing.T) {
		def := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "v", Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0, "v": 1, catalog.Row_ID: 2},
		}
		tsIdx, pkIdx, err := resolveInsertBatchColIndices(def)
		require.NoError(t, err)
		require.Equal(t, 2, tsIdx)
		require.Equal(t, 0, pkIdx)
	})

	t.Run("single PK fallback from Names when PkeyColName empty", func(t *testing.T) {
		def := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "v", Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"v": 0, "id": 1, catalog.Row_ID: 2},
		}
		tsIdx, pkIdx, err := resolveInsertBatchColIndices(def)
		require.NoError(t, err)
		require.Equal(t, 2, tsIdx)
		require.Equal(t, 1, pkIdx)
	})

	t.Run("standard trailing composite PK", func(t *testing.T) {
		def := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.CPrimaryKeyColName, Hidden: true, Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: catalog.CPrimaryKeyColName,
				Names:       []string{"a", "b"},
			},
			Name2ColIndex: map[string]int32{
				"a":                        0,
				"b":                        1,
				catalog.CPrimaryKeyColName: 2,
				catalog.Row_ID:             3,
			},
		}
		tsIdx, pkIdx, err := resolveInsertBatchColIndices(def)
		require.NoError(t, err)
		require.Equal(t, 3, tsIdx)
		require.Equal(t, 2, pkIdx)
	})

	t.Run("evolved composite PK with tail ADD COLUMN", func(t *testing.T) {
		def := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.CPrimaryKeyColName, Hidden: true, Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: "x", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: catalog.CPrimaryKeyColName,
				Names:       []string{"a", "b"},
			},
			Name2ColIndex: map[string]int32{
				"a":                        0,
				"b":                        1,
				catalog.CPrimaryKeyColName: 2,
				"x":                        3,
				catalog.Row_ID:             4,
			},
		}
		tsIdx, pkIdx, err := resolveInsertBatchColIndices(def)
		require.NoError(t, err)
		require.Equal(t, 4, tsIdx)
		require.Equal(t, 2, pkIdx)
	})

	t.Run("evolved composite PK fallback when PkeyColName empty", func(t *testing.T) {
		def := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.CPrimaryKeyColName, Hidden: true, Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: "x", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey: &plan.PrimaryKeyDef{Names: []string{"a", "b"}},
		}
		tsIdx, pkIdx, err := resolveInsertBatchColIndices(def)
		require.NoError(t, err)
		require.Equal(t, 4, tsIdx)
		require.Equal(t, 2, pkIdx)
	})

	t.Run("fake PK before tail ADD COLUMN", func(t *testing.T) {
		def := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "v", Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: catalog.FakePrimaryKeyColName, Hidden: true, Typ: plan.Type{Id: int32(types.T_uint64)}},
				{Name: "x", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: catalog.FakePrimaryKeyColName,
				Names:       []string{catalog.FakePrimaryKeyColName},
			},
			Name2ColIndex: map[string]int32{
				"v":                           0,
				catalog.FakePrimaryKeyColName: 1,
				"x":                           2,
				catalog.Row_ID:                3,
			},
		}
		tsIdx, pkIdx, err := resolveInsertBatchColIndices(def)
		require.NoError(t, err)
		require.Equal(t, 3, tsIdx)
		require.Equal(t, 1, pkIdx)
	})

	t.Run("non-trailing rowid shifts subsequent batch indices", func(t *testing.T) {
		def := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.CPrimaryKeyColName, Hidden: true, Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: "x", Typ: plan.Type{Id: int32(types.T_int32)}},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: catalog.CPrimaryKeyColName,
				Names:       []string{"a", "b"},
			},
			Name2ColIndex: map[string]int32{
				"a":                        0,
				catalog.Row_ID:             1,
				"b":                        2,
				catalog.CPrimaryKeyColName: 3,
				"x":                        4,
			},
		}
		tsIdx, pkIdx, err := resolveInsertBatchColIndices(def)
		require.NoError(t, err)
		require.Equal(t, 4, tsIdx)
		require.Equal(t, 2, pkIdx)
	})

	t.Run("fail closed on invalid metadata", func(t *testing.T) {
		cases := []struct {
			name string
			def  *plan.TableDef
		}{
			{name: "nil tableDef", def: nil},
			{name: "empty cols", def: &plan.TableDef{Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"}}},
			{name: "nil pkey", def: &plan.TableDef{Cols: []*plan.ColDef{{Name: "id"}}}},
			{name: "empty pkey", def: &plan.TableDef{Cols: []*plan.ColDef{{Name: "id"}}, Pkey: &plan.PrimaryKeyDef{}}},
			{name: "empty single pk name", def: &plan.TableDef{Cols: []*plan.ColDef{{Name: "id"}}, Pkey: &plan.PrimaryKeyDef{Names: []string{""}}}},
			{
				name: "missing composite pk col",
				def: &plan.TableDef{
					Cols: []*plan.ColDef{
						{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
						{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
						{Name: "x", Typ: plan.Type{Id: int32(types.T_int32)}},
						{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
					},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"a", "b"}},
				},
			},
			{
				name: "missing single pk col",
				def: &plan.TableDef{
					Cols: []*plan.ColDef{
						{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
						{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
					},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: "missing", Names: []string{"missing"}},
				},
			},
			{
				name: "rowid as pk col",
				def: &plan.TableDef{
					Cols: []*plan.ColDef{
						{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
						{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
					},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.Row_ID, Names: []string{catalog.Row_ID}},
				},
			},
			{
				name: "nil col entry",
				def: &plan.TableDef{
					Cols: []*plan.ColDef{{Name: "id"}, nil},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				},
			},
			{
				name: "duplicate pk col",
				def: &plan.TableDef{
					Cols: []*plan.ColDef{{Name: "id"}, {Name: "id"}},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				},
			},
			{
				name: "duplicate rowid col",
				def: &plan.TableDef{
					Cols: []*plan.ColDef{
						{Name: "id"},
						{Name: catalog.Row_ID, Typ: plan.Type{Id: int32(types.T_Rowid)}},
						{Name: catalog.Row_ID, Typ: plan.Type{Id: int32(types.T_Rowid)}},
					},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				},
			},
			{
				name: "mismatched Name2ColIndex",
				def: &plan.TableDef{
					Cols: []*plan.ColDef{
						{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
						{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
						{Name: catalog.CPrimaryKeyColName, Hidden: true, Typ: plan.Type{Id: int32(types.T_varchar)}},
						{Name: "x", Typ: plan.Type{Id: int32(types.T_int32)}},
						{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
					},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"a", "b"}},
					Name2ColIndex: map[string]int32{
						catalog.CPrimaryKeyColName: 3, // wrong: points to x
					},
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, _, err := resolveInsertBatchColIndices(tc.def)
				require.Error(t, err)
			})
		}
	})
}

func makeEvolvedCompositePKTableDef() *plan.TableDef {
	return &plan.TableDef{
		TblId: 42,
		Name:  "t_cpk",
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: catalog.CPrimaryKeyColName, Hidden: true, Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: "x", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
		},
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: catalog.CPrimaryKeyColName,
			Names:       []string{"a", "b"},
		},
		Name2ColIndex: map[string]int32{
			"a":                        0,
			"b":                        1,
			catalog.CPrimaryKeyColName: 2,
			"x":                        3,
			catalog.Row_ID:             4,
		},
	}
}

func makeEvolvedCompositePKInsertBatch(
	t *testing.T,
	mp *mpool.MPool,
	rows [][3]int32, // {a, b, x}
	ts types.TS,
) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(5)
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp) // __mo_cpkey_col
	bat.Vecs[3] = vector.NewVec(types.T_int32.ToType(), mp)   // x
	bat.Vecs[4] = vector.NewVec(types.T_TS.ToType(), mp)      // commit-ts

	packer := types.NewPacker()
	defer packer.Close()
	for _, r := range rows {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], r[0], false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], r[1], false, mp))
		packer.Reset()
		packer.EncodeInt32(r[0])
		packer.EncodeInt32(r[1])
		require.NoError(t, vector.AppendBytes(bat.Vecs[2], packer.GetBuf(), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[3], r[2], false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[4], ts, false, mp))
	}
	bat.SetRowCount(len(rows))
	return bat
}

type scriptedChangesHandle struct {
	steps []struct {
		insert *batch.Batch
		del    *batch.Batch
		hint   engine.ChangesHandle_Hint
	}
	idx int
}

func (h *scriptedChangesHandle) Next(context.Context, *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
	if h.idx >= len(h.steps) {
		return nil, nil, engine.ChangesHandle_Tail_done, nil
	}
	s := h.steps[h.idx]
	h.idx++
	return s.insert, s.del, s.hint, nil
}

func (h *scriptedChangesHandle) Close() error { return nil }

type recordingISCPConsumer struct {
	rows [][]any
	err  error
}

func (c *recordingISCPConsumer) Consume(ctx context.Context, r DataRetriever) error {
	for {
		data := r.Next()
		if data == nil {
			return nil
		}
		if data.err != nil {
			c.err = data.err
			data.Done()
			return data.err
		}
		if data.noMoreData {
			data.Done()
			return nil
		}
		if data.insertBatch != nil {
			iter := data.insertBatch.GetRowIterator()
			for iter.Next() {
				row := make([]any, 5)
				if err := iter.Row(ctx, row); err != nil {
					iter.Close()
					data.Done()
					return err
				}
				c.rows = append(c.rows, row)
			}
			iter.Close()
		}
		data.Done()
	}
}

func TestISCPExecuteIteration_EvolvedCompositePKTail(t *testing.T) {
	mp, err := mpool.NewMPool(t.Name(), 0, mpool.NoFixed)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.Zero(t, mp.CurrNB()+mp.OnHeapCurrNB())
		mpool.DeleteMPool(mp)
	})

	const (
		cnUUID      = "iscp-evolved-cpk-tail-cn"
		jobName     = "job_cpk_tail"
		jobID       = uint64(1)
		dbName      = "db1"
		targetTable = "test_table_42_job_cpk_tail"
	)
	tableDef := makeEvolvedCompositePKTableDef()
	from, commitTS, to := types.BuildTS(100, 0), types.BuildTS(150, 0), types.BuildTS(200, 0)
	iterCtx := NewIterationContext(catalog.System_Account, tableDef.TblId, []string{jobName}, []uint64{jobID}, []uint64{2}, from, to)
	jobSpec, err := MarshalJobSpec(&JobSpec{
		ConsumerInfo: ConsumerInfo{
			ConsumerType: int8(ConsumerType_CNConsumer),
			SrcTable:     TableInfo{DBName: dbName, TableName: tableDef.Name, TableID: tableDef.TblId},
		},
	})
	require.NoError(t, err)
	jobResult, jobMP := newISCPLogResult(t, []iscpLogBatch{{
		jobNames:   []string{jobName},
		jobIDs:     []uint64{jobID},
		jobSpecs:   []string{jobSpec},
		jobStatuss: []string{mustMarshalJobStatus(t, 1, JobStage_Running)},
		watermarks: []string{from.ToString()},
	}})
	t.Cleanup(func() {
		jobResult.Close()
		require.Zero(t, jobMP.CurrNB()+jobMP.OnHeapCurrNB())
		mpool.DeleteMPool(jobMP)
	})

	// The old PK index collapsed these rows because both commit TS and x match.
	tailBatch := makeEvolvedCompositePKInsertBatch(t, mp, [][3]int32{{1, 10, 999}, {2, 20, 999}}, commitTS)
	changes := &scriptedChangesHandle{
		steps: []struct {
			insert *batch.Batch
			del    *batch.Batch
			hint   engine.ChangesHandle_Hint
		}{
			{insert: tailBatch, hint: engine.ChangesHandle_Tail_done},
		},
	}
	t.Cleanup(func() {
		if changes.idx == 0 {
			tailBatch.Clean(mp)
		}
	})

	ctrl := gomock.NewController(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	targetDB := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	eng.EXPECT().LatestLogtailAppliedTime().Return(timestamp.Timestamp{}).AnyTimes()
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txn, nil).AnyTimes()
	eng.EXPECT().New(gomock.Any(), txn).Return(nil).AnyTimes()
	txn.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txn.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Database(gomock.Any(), dbName, txn).Return(db, nil).Times(2)
	db.EXPECT().Relation(gomock.Any(), tableDef.Name, nil).Return(rel, nil).Times(2)
	rel.EXPECT().CopyTableDef(gomock.Any()).Return(tableDef).Times(2)
	rel.EXPECT().GetTableID(gomock.Any()).Return(tableDef.TblId).Times(3)
	rel.EXPECT().CollectChanges(gomock.Any(), from, to, false, mp).Return(changes, nil)
	eng.EXPECT().Database(gomock.Any(), TargetDbName, txn).Return(targetDB, nil)
	targetDB.EXPECT().RelationExists(gomock.Any(), targetTable, nil).Return(true, nil)

	rt := moruntime.DefaultRuntime()
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, executor.SQLExecutor(targetDDLExecutor{
		exec: func(_ context.Context, sql string, _ executor.Options) (executor.Result, error) {
			return executor.Result{}, fmt.Errorf("unexpected non-transactional SQL: %s", sql)
		},
	}))
	moruntime.SetupServiceBasedRuntime(cnUUID, rt)
	t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(cnUUID, rt) })

	var insertSQL []string
	oldExec := ExecWithResult
	t.Cleanup(func() { ExecWithResult = oldExec })
	ExecWithResult = func(_ context.Context, sql, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		switch {
		case strings.HasPrefix(sql, "SELECT job_name, job_id, job_spec, job_status, watermark FROM mo_catalog.mo_iscp_log"):
			result := jobResult
			jobResult = executor.Result{}
			return result, nil
		case strings.HasPrefix(sql, "UPDATE mo_catalog.mo_iscp_log"):
			return executor.Result{AffectedRows: 1}, nil
		case strings.HasPrefix(sql, "Insert INTO "):
			insertSQL = append(insertSQL, sql)
			return executor.Result{AffectedRows: 2}, nil
		default:
			return executor.Result{}, fmt.Errorf("unexpected transactional SQL: %s", sql)
		}
	}

	require.NoError(t, ExecuteIterationWithRuntime(context.Background(), nil, cnUUID, eng, txnClient, iterCtx, mp))
	require.Equal(t, []string{
		"Insert INTO `test_intra_system_change_propagation`.`test_table_42_job_cpk_tail` VALUES (1,10,999),(2,20,999)",
	}, insertSQL)
}

func TestISCPInternalSQLConsumer_EvolvedCompositePKProjectsSnapshotColumn(t *testing.T) {
	mp, err := mpool.NewMPool(t.Name(), 0, mpool.NoFixed)
	require.NoError(t, err)
	defer func() {
		require.Zero(t, mp.CurrNB()+mp.OnHeapCurrNB())
		mpool.DeleteMPool(mp)
	}()

	const testUUID = "iscp-evolved-cpk-test-cn"
	var executedSQL []string
	execStub := targetDDLExecutor{
		exec: func(_ context.Context, sql string, _ executor.Options) (executor.Result, error) {
			executedSQL = append(executedSQL, sql)
			return executor.Result{}, nil
		},
	}
	rt := moruntime.DefaultRuntime()
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, executor.SQLExecutor(execStub))
	moruntime.SetupServiceBasedRuntime(testUUID, rt)
	t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(testUUID, rt) })

	tableDef := makeEvolvedCompositePKTableDef()
	c, err := NewInteralSqlConsumer(
		testUUID, nil, nil, tableDef,
		JobID{JobName: "job1", DBName: "db1", TableName: "t_cpk"},
		&ConsumerInfo{},
	)
	require.NoError(t, err)
	sqlConsumer := c.(*interalSqlConsumer)
	sqlConsumer.dataRetriever = &targetLookupRetriever{}
	require.Equal(t, []int{0, 1, 3}, sqlConsumer.insertColSrcIdx)

	insTSColIdx, insPKColIdx, err := resolveInsertBatchColIndices(tableDef)
	require.NoError(t, err)

	ts := types.BuildTS(200, 0)
	rows := [][3]int32{
		{1, 10, 999},
		{2, 20, 999},
	}

	// Snapshot path: must emit x=999 from bat.Vecs[3], not __mo_cpkey_col from bat.Vecs[2].
	snapBat := makeEvolvedCompositePKInsertBatch(t, mp, rows, ts)
	snapAtm := NewAtomicBatch(mp)
	packer := types.NewPacker()
	snapAtm.Append(packer, snapBat, insTSColIdx, insPKColIdx)
	packer.Close()
	defer snapAtm.Close()
	require.NoError(t, sqlConsumer.sinkSnapshot(context.Background(), snapAtm))
	require.Len(t, executedSQL, 1)
	require.Equal(t, "Replace INTO `test_intra_system_change_propagation`.`test_table_42_job1` VALUES (1,10,999),(2,20,999)", executedSQL[0])
}

func TestISCPRunConsumers_InvalidBatchIndicesFailClosedWithoutLeak(t *testing.T) {
	mp, err := mpool.NewMPool(t.Name(), 0, mpool.NoFixed)
	require.NoError(t, err)
	defer func() {
		require.Zero(t, mp.CurrNB()+mp.OnHeapCurrNB())
		mpool.DeleteMPool(mp)
	}()

	ts := types.BuildTS(300, 0)
	tailBat := makeEvolvedCompositePKInsertBatch(t, mp, [][3]int32{{1, 10, 999}}, ts)
	changes := &scriptedChangesHandle{
		steps: []struct {
			insert *batch.Batch
			del    *batch.Batch
			hint   engine.ChangesHandle_Hint
		}{
			{insert: tailBat, hint: engine.ChangesHandle_Tail_done},
		},
	}
	consumer := &recordingISCPConsumer{}
	iterCtx := testIterationContext("job_invalid_idx")
	statuses := []*JobStatus{{}}
	packer := types.NewPacker()
	runISCPTaskIterationConsumers(
		context.Background(),
		nil,
		iterCtx,
		[]iterationSourceChanges{{tableID: iterCtx.tableID, changes: changes}},
		[]Consumer{consumer},
		statuses,
		nil,
		ISCPDataType_Tail,
		packer,
		mp,
		4,
		99, // invalid PK index
		1,
		0,
		false,
		nil,
	)
	packer.Close()
	require.Error(t, consumer.err)
	require.Contains(t, consumer.err.Error(), "out of range")
}
