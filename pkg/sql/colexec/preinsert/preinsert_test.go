// Copyright 2022 Matrix Origin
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

package preinsert

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

var (
	i64typ     = plan.Type{Id: int32(types.T_int64)}
	i32typ     = plan.Type{Id: int32(types.T_int64), AutoIncr: true}
	varchartyp = plan.Type{Id: int32(types.T_varchar)}
)

func TestPreInsertNormal(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.TODO()
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(ctx).Return(nil).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()

	proc := testutil.NewProc(t)
	proc.Base.TxnClient = txnClient
	proc.Base.SessionInfo.StorageEngine = eng
	argument1 := PreInsert{
		ctr:        container{},
		SchemaName: "testDb",
		TableDef: &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "int64_column", Typ: i64typ},
				{Name: "scalar_int64", Typ: i64typ},
				{Name: "varchar_column", Typ: varchartyp},
				{Name: "scalar_varchar", Typ: varchartyp},
				{Name: "int64_column", Typ: i64typ},
			},
			Pkey: &plan.PrimaryKeyDef{},
		},
		Attrs:       []string{"int64_column", "scalar_int64", "varchar_column", "scalar_varchar", "int64_column"},
		IsOldUpdate: false,
		HasAutoCol:  false,
		OperatorBase: vm.OperatorBase{
			OperatorInfo: vm.OperatorInfo{
				Idx:     0,
				IsFirst: false,
				IsLast:  false,
			},
		},
	}
	resetChildren(&argument1, proc.Mp())
	err := argument1.Prepare(proc)
	require.NoError(t, err)
	_, err = vm.Exec(&argument1, proc)
	require.NoError(t, err)
	argument1.Reset(proc, false, nil)
	resetChildren(&argument1, proc.Mp())
	err = argument1.Prepare(proc)
	require.NoError(t, err)
	_, err = vm.Exec(&argument1, proc)
	require.NoError(t, err)
	argument1.Free(proc, false, nil)
	proc.Free()
	require.Equal(t, int64(0), proc.GetMPool().CurrNB())
}

func TestPreInsertExpandsConstVectorToBatchRowCount(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()

	arg := &PreInsert{
		ctr: container{
			canFreeVecIdx: make(map[int]bool),
		},
		TableDef: &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "id", Typ: i64typ},
				{Name: "payload", Typ: varchartyp},
			},
			Pkey: &plan.PrimaryKeyDef{},
		},
		Attrs: []string{"id", "payload"},
	}

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = testutil.MakeInt64Vector([]int64{1, 2}, nil, proc.Mp())
	constVec, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("{}"), 1, proc.Mp())
	require.NoError(t, err)
	bat.Vecs[1] = constVec
	bat.SetRowCount(2)

	require.NoError(t, arg.constructColBuf(proc, bat, true))
	require.Equal(t, 2, arg.ctr.buf.Vecs[1].Length())

	bat2 := batch.NewWithSize(2)
	bat2.Vecs[0] = testutil.MakeInt64Vector([]int64{3, 4, 5}, nil, proc.Mp())
	constVec2, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("[]"), 1, proc.Mp())
	require.NoError(t, err)
	bat2.Vecs[1] = constVec2
	bat2.SetRowCount(3)

	require.NoError(t, arg.constructColBuf(proc, bat2, false))
	require.Equal(t, 3, arg.ctr.buf.Vecs[1].Length())
	arg.Free(proc, false, nil)
}

func TestPreInsertNullCheck(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.TODO()
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(ctx).Return(nil).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()

	proc := testutil.NewProc(t)
	proc.Base.TxnClient = txnClient
	proc.Ctx = ctx
	proc.Base.SessionInfo.StorageEngine = eng
	name2ColIndex := make(map[string]int32, 1)
	name2ColIndex["int64_column_primary"] = 0
	argument2 := PreInsert{
		ctr:        container{},
		SchemaName: "testDb",
		Attrs:      []string{"int64_column_primary"},
		TableDef: &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "int64_column_primary", Primary: true, Typ: i32typ,
					Default: &plan.Default{
						NullAbility: false,
					},
				},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: "int64_column_primary",
			},
			Name2ColIndex: name2ColIndex,
		},
		OperatorBase: vm.OperatorBase{
			OperatorInfo: vm.OperatorInfo{
				Idx:     1,
				IsFirst: false,
				IsLast:  false,
			},
		},
	}

	resetChildren(&argument2, proc.Mp())
	err2 := argument2.Prepare(proc)
	require.NoError(t, err2)
	_, err2 = vm.Exec(&argument2, proc)
	require.Error(t, err2, "should return error when insert null into primary key column")
	argument2.Reset(proc, false, nil)
	resetChildren(&argument2, proc.Mp())
	err2 = argument2.Prepare(proc)
	require.NoError(t, err2)
	_, err2 = vm.Exec(&argument2, proc)
	require.Error(t, err2, "should return error when insert null into primary key column")
	argument2.Free(proc, false, nil)
	proc.Free()
	require.Equal(t, int64(0), proc.GetMPool().CurrNB())
}

func TestPreInsertHasAutoCol(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.TODO()
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(ctx).Return(nil).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()

	incrService := mock_frontend.NewMockAutoIncrementService(ctrl)
	incrService.EXPECT().InsertValues(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(incrservice.GeneratedIDs{First: 111111, Last: 111111}, nil).AnyTimes()

	proc := testutil.NewProc(t)
	proc.Base.TxnClient = txnClient
	proc.Base.IncrService = incrService
	proc.Base.SessionInfo.StorageEngine = eng
	argument1 := PreInsert{
		ctr:        container{},
		HasAutoCol: true,
		SchemaName: "testDb",
		TableDef: &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "int64_column", Typ: i64typ},
				{Name: "scalar_int64", Typ: i64typ},
				{Name: "varchar_column", Typ: varchartyp},
				{Name: "scalar_varchar", Typ: varchartyp},
				{Name: "int64_column", Typ: i64typ},
			},
			Pkey: &plan.PrimaryKeyDef{},
		},
		Attrs:       []string{"int64_column", "scalar_int64", "varchar_column", "scalar_varchar", "int64_column"},
		IsOldUpdate: false,
		OperatorBase: vm.OperatorBase{
			OperatorInfo: vm.OperatorInfo{
				Idx:     0,
				IsFirst: false,
				IsLast:  false,
			},
		},
	}

	resetChildren(&argument1, proc.Mp())
	err := argument1.Prepare(proc)
	require.NoError(t, err)
	_, err = vm.Exec(&argument1, proc)
	require.NoError(t, err)
	argument1.Reset(proc, false, nil)
	resetChildren(&argument1, proc.Mp())
	err = argument1.Prepare(proc)
	require.NoError(t, err)
	_, err = vm.Exec(&argument1, proc)
	require.NoError(t, err)
	argument1.Free(proc, false, nil)
	proc.Free()
	require.Equal(t, int64(0), proc.GetMPool().CurrNB())
}

func TestPreInsertPreparesAutoColumnsPerExecution(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()
	auto := plan.Type{AutoIncr: true}
	pre := &PreInsert{HasAutoCol: true, ColOffset: 2, PreservedAutoCols: []string{"kept"},
		TableDef: &plan.TableDef{Cols: []*plan.ColDef{{Name: "kept", Typ: auto}, {Name: "promoted", Typ: auto}}}}
	// Remote processes receive the initiating session's serialized SQL mode.
	proc.Base.SessionInfo.SqlMode = process.EmptySqlModeSentinel
	require.NoError(t, pre.Prepare(proc))
	require.Equal(t, []int32{3}, pre.ctr.zeroToNullCols)
	proc.Base.SessionInfo.SqlMode = "NO_AUTO_VALUE_ON_ZERO"
	require.NoError(t, pre.Prepare(proc))
	require.Empty(t, pre.ctr.zeroToNullCols)
	proc.Base.SessionInfo.SqlMode = process.EmptySqlModeSentinel
	pre.IsOldUpdate = true
	require.NoError(t, pre.Prepare(proc))
	require.Empty(t, pre.ctr.zeroToNullCols)
	pre.IsOldUpdate, pre.IsNewUpdate = false, true
	require.NoError(t, pre.Prepare(proc))
	require.Empty(t, pre.ctr.zeroToNullCols)
}

func TestPreInsertRejectsZeroTemporalInStrictNoZeroDateMode(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()

	tests := []struct {
		name string
		typ  types.T
	}{
		{name: "date", typ: types.T_date},
		{name: "datetime", typ: types.T_datetime},
		{name: "timestamp", typ: types.T_timestamp},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vec := vector.NewVec(tc.typ.ToType())
			switch tc.typ {
			case types.T_date:
				require.NoError(t, vector.AppendFixed(vec, types.ZeroDate, false, proc.Mp()))
			case types.T_datetime:
				require.NoError(t, vector.AppendFixed(vec, types.ZeroDatetime, false, proc.Mp()))
			case types.T_timestamp:
				require.NoError(t, vector.AppendFixed(vec, types.ZeroTimestamp, false, proc.Mp()))
			}
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vec
			bat.SetRowCount(1)
			pre := &PreInsert{
				RejectZeroTemporal: true,
				TableDef:           &plan.TableDef{Cols: []*plan.ColDef{{Name: "v", Typ: plan.Type{Id: int32(tc.typ)}}}},
				Attrs:              []string{"v"},
			}

			require.Error(t, checkZeroTemporalInStrictMode(pre, bat, proc))
			pre.RejectZeroTemporal = false
			require.NoError(t, checkZeroTemporalInStrictMode(pre, bat, proc))
			bat.Clean(proc.Mp())
		})
	}
}

func TestPreInsertCallRejectsZeroTemporalExpressionsInStrictNoZeroDateMode(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()

	for _, tc := range []struct {
		name string
		typ  types.T
	}{
		{name: "date", typ: types.T_date},
		{name: "datetime", typ: types.T_datetime},
		{name: "timestamp", typ: types.T_timestamp},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vec := newZeroTemporalConstVector(t, tc.typ, proc)
			input := batch.NewWithSize(1)
			input.Vecs[0] = vec
			input.SetRowCount(1)
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
			pre := &PreInsert{
				RejectZeroTemporal: true,
				TableDef:           &plan.TableDef{Cols: []*plan.ColDef{{Name: "v", Typ: plan.Type{Id: int32(tc.typ)}}}},
				Attrs:              []string{"v"},
			}
			pre.AppendChild(child)
			require.NoError(t, pre.Prepare(proc))

			_, err := pre.Call(proc)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTruncatedWrongValue))

			pre.Free(proc, false, err)
			child.Free(proc, false, nil)
		})
	}

	vec := newZeroTemporalConstVector(t, types.T_date, proc)
	input := batch.NewWithSize(1)
	input.Vecs[0] = vec
	input.SetRowCount(1)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	pre := &PreInsert{
		RejectZeroTemporal: false,
		TableDef:           &plan.TableDef{Cols: []*plan.ColDef{{Name: "v", Typ: plan.Type{Id: int32(types.T_date)}}}},
		Attrs:              []string{"v"},
	}
	pre.AppendChild(child)
	require.NoError(t, pre.Prepare(proc))
	_, err := pre.Call(proc)
	require.NoError(t, err)
	pre.Free(proc, false, nil)
	child.Free(proc, false, nil)
}

func TestPreInsertCallRejectsTimestampBelowMinimum(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()

	vec, err := vector.NewConstFixed(
		types.T_timestamp.ToType(),
		types.TimestampMinValue-1,
		1,
		proc.Mp(),
	)
	require.NoError(t, err)
	input := batch.NewWithSize(1)
	input.Vecs[0] = vec
	input.SetRowCount(1)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	pre := &PreInsert{
		RejectZeroTemporal: false,
		TableDef: &plan.TableDef{Cols: []*plan.ColDef{{
			Name: "v",
			Typ:  plan.Type{Id: int32(types.T_timestamp)},
		}}},
		Attrs: []string{"v"},
	}
	pre.AppendChild(child)
	require.NoError(t, pre.Prepare(proc))

	_, err = pre.Call(proc)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTruncatedWrongValueForField))

	pre.Free(proc, false, err)
	child.Free(proc, false, nil)
}

func newZeroTemporalConstVector(t *testing.T, typ types.T, proc *proc) *vector.Vector {
	t.Helper()
	switch typ {
	case types.T_date:
		vec, err := vector.NewConstFixed(typ.ToType(), types.ZeroDate, 1, proc.Mp())
		require.NoError(t, err)
		return vec
	case types.T_datetime:
		vec, err := vector.NewConstFixed(typ.ToType(), types.ZeroDatetime, 1, proc.Mp())
		require.NoError(t, err)
		return vec
	case types.T_timestamp:
		vec, err := vector.NewConstFixed(typ.ToType(), types.ZeroTimestamp, 1, proc.Mp())
		require.NoError(t, err)
		return vec
	default:
		require.FailNow(t, "unsupported temporal type", typ.String())
		return nil
	}
}

func TestShouldTreatZeroAsAutoIncrFallback(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()

	require.False(t, shouldTreatZeroAsAutoIncr(proc), "nil resolver should not treat 0 as auto incr")

	proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		return nil, errors.New("boom")
	})
	require.False(t, shouldTreatZeroAsAutoIncr(proc), "resolve error should not treat 0 as auto incr")

	proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		return 123, nil
	})
	require.False(t, shouldTreatZeroAsAutoIncr(proc), "non-string sql_mode should not treat 0 as auto incr")

	proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		return "STRICT_TRANS_TABLES", nil
	})
	require.True(t, shouldTreatZeroAsAutoIncr(proc))

	proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		return "STRICT_TRANS_TABLES,NO_AUTO_VALUE_ON_ZERO", nil
	})
	require.False(t, shouldTreatZeroAsAutoIncr(proc))
}

func TestPreInsertIsUpdate(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.TODO()
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(ctx).Return(nil).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()

	incrService := mock_frontend.NewMockAutoIncrementService(ctrl)
	incrService.EXPECT().InsertValues(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(incrservice.GeneratedIDs{First: 111111, Last: 111111}, nil).AnyTimes()

	proc := testutil.NewProc(t)
	proc.Base.TxnClient = txnClient
	proc.Base.IncrService = incrService
	proc.Base.SessionInfo.StorageEngine = eng
	argument1 := PreInsert{
		ctr:         container{},
		IsOldUpdate: true,
		SchemaName:  "testDb",
		TableDef: &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "int64_column", Typ: i64typ},
				{Name: "scalar_int64", Typ: i64typ},
				{Name: "varchar_column", Typ: varchartyp},
				{Name: "scalar_varchar", Typ: varchartyp},
				{Name: "int64_column", Typ: i64typ},
			},
			Pkey: &plan.PrimaryKeyDef{},
		},
		Attrs: []string{"int64_column", "scalar_int64", "varchar_column", "scalar_varchar", "int64_column"},
		OperatorBase: vm.OperatorBase{
			OperatorInfo: vm.OperatorInfo{
				Idx:     0,
				IsFirst: false,
				IsLast:  false,
			},
		},
	}

	resetChildren2(&argument1, proc.Mp())
	err := argument1.Prepare(proc)
	require.NoError(t, err)
	res, err := vm.Exec(&argument1, proc)
	vecsNum1 := len(res.Batch.Vecs)
	require.NoError(t, err)
	res, err = vm.Exec(&argument1, proc)
	vecsNum2 := len(res.Batch.Vecs)
	require.NoError(t, err)
	require.Equal(t, vecsNum1, vecsNum2)

	argument1.Reset(proc, false, nil)
	resetChildren2(&argument1, proc.Mp())
	err = argument1.Prepare(proc)
	require.NoError(t, err)
	res, err = vm.Exec(&argument1, proc)
	require.NoError(t, err)
	require.Equal(t, vecsNum1, len(res.Batch.Vecs))
	argument1.Free(proc, false, nil)
	proc.Free()
	require.Equal(t, int64(0), proc.GetMPool().CurrNB())
}

func TestPreInsertPrepareRefreshesAutoIncrementTableID(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.TODO()
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(ctx).Return(nil).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	eng.EXPECT().Database(gomock.Any(), "testDb", txnOperator).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), "idx_tbl", nil).Return(rel, nil)
	rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(200))

	proc := testutil.NewProc(t)
	proc.Ctx = ctx
	proc.Base.TxnClient = txnClient
	proc.Base.TxnOperator = txnOperator
	proc.Base.SessionInfo.StorageEngine = eng

	argument := PreInsert{
		HasAutoCol: true,
		SchemaName: "testDb",
		TableDef: &plan.TableDef{
			Name:  "idx_tbl",
			TblId: 100,
			Cols: []*plan.ColDef{
				{Name: catalog.FakePrimaryKeyColName, Typ: i32typ},
			},
			Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
		},
		Attrs: []string{catalog.FakePrimaryKeyColName},
		OperatorBase: vm.OperatorBase{
			OperatorInfo: vm.OperatorInfo{
				Idx: 0,
			},
		},
	}

	err := argument.Prepare(proc)
	require.NoError(t, err)
	require.Equal(t, uint64(200), argument.ctr.tblId)
}

func TestPreInsertPrepareSkipsTemporaryTableRefresh(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.TODO()
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(ctx).Return(nil).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

	eng := mock_frontend.NewMockEngine(ctrl)

	proc := testutil.NewProc(t)
	proc.Ctx = ctx
	proc.Base.TxnClient = txnClient
	proc.Base.TxnOperator = txnOperator
	proc.Base.SessionInfo.StorageEngine = eng

	argument := PreInsert{
		HasAutoCol: true,
		SchemaName: "testDb",
		TableDef: &plan.TableDef{
			Name:        "temp_idx_tbl",
			TblId:       100,
			IsTemporary: true,
			Cols: []*plan.ColDef{
				{Name: catalog.FakePrimaryKeyColName, Typ: i32typ},
			},
			Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
		},
		Attrs: []string{catalog.FakePrimaryKeyColName},
		OperatorBase: vm.OperatorBase{
			OperatorInfo: vm.OperatorInfo{
				Idx: 0,
			},
		},
	}

	err := argument.Prepare(proc)
	require.NoError(t, err)
	require.Equal(t, uint64(100), argument.ctr.tblId)
}

func TestGenAutoIncrColRefreshesStaleTableID(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.TODO()
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(ctx).Return(nil).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	eng.EXPECT().Database(gomock.Any(), "testDb", txnOperator).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), "idx_tbl", nil).Return(rel, nil)
	rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(200))

	incrService := mock_frontend.NewMockAutoIncrementService(ctrl)
	gomock.InOrder(
		incrService.EXPECT().InsertValues(gomock.Any(), uint64(100), uint32(5), txnOperator, gomock.Any(), 1, int64(1)).
			Return(incrservice.GeneratedIDs{}, moerr.NewNoSuchTableNoCtx("", "100")),
		incrService.EXPECT().InsertValues(gomock.Any(), uint64(200), uint32(5), txnOperator, gomock.Any(), 1, int64(1)).
			Return(incrservice.GeneratedIDs{First: 111111, Last: 111111}, nil),
	)

	proc := testutil.NewProc(t)
	proc.Ctx = ctx
	proc.Base.TxnClient = txnClient
	proc.Base.TxnOperator = txnOperator
	proc.Base.IncrService = incrService
	proc.Base.SessionInfo.StorageEngine = eng

	preInsert := &PreInsert{
		HasAutoCol: true,
		SchemaName: "testDb",
		TableDef: &plan.TableDef{
			Name:          "idx_tbl",
			TblId:         100,
			Version:       17,
			AutoIncrEpoch: 5,
			Cols: []*plan.ColDef{
				{Name: catalog.FakePrimaryKeyColName, Typ: i32typ},
			},
			Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
		},
		Attrs:             []string{catalog.FakePrimaryKeyColName},
		EstimatedRowCount: 1,
	}
	preInsert.ctr.tblId = preInsert.TableDef.TblId

	bat := batch.NewWithSize(1)
	bat.Vecs[0] = testutil.MakeInt64Vector([]int64{0}, nil, proc.Mp())
	bat.SetRowCount(1)

	err := genAutoIncrCol(bat, proc, preInsert)
	require.NoError(t, err)
	require.Equal(t, uint64(200), preInsert.ctr.tblId)
}

func TestGenAutoIncrColReturnsRetryWhenDefinitionStillChanged(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.TODO()
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(ctx).Return(nil).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	eng.EXPECT().Database(gomock.Any(), "testDb", txnOperator).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), "idx_tbl", nil).Return(rel, nil)
	rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(100))

	incrService := mock_frontend.NewMockAutoIncrementService(ctrl)
	incrService.EXPECT().InsertValues(gomock.Any(), uint64(100), gomock.Any(), txnOperator, gomock.Any(), 1, int64(1)).
		Return(incrservice.GeneratedIDs{}, moerr.NewNoSuchTableNoCtx("", "100"))

	proc := testutil.NewProc(t)
	proc.Ctx = ctx
	proc.Base.TxnClient = txnClient
	proc.Base.TxnOperator = txnOperator
	proc.Base.IncrService = incrService
	proc.Base.SessionInfo.StorageEngine = eng

	preInsert := &PreInsert{
		HasAutoCol: true,
		SchemaName: "testDb",
		TableDef: &plan.TableDef{
			Name:  "idx_tbl",
			TblId: 100,
			Cols: []*plan.ColDef{
				{Name: catalog.FakePrimaryKeyColName, Typ: i32typ},
			},
			Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
		},
		Attrs:             []string{catalog.FakePrimaryKeyColName},
		EstimatedRowCount: 1,
	}
	preInsert.ctr.tblId = preInsert.TableDef.TblId

	bat := batch.NewWithSize(1)
	bat.Vecs[0] = testutil.MakeInt64Vector([]int64{0}, nil, proc.Mp())
	bat.SetRowCount(1)

	err := genAutoIncrCol(bat, proc, preInsert)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
}

func TestGenAutoIncrColKeepsTemporaryTableBehavior(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.TODO()
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(ctx).Return(nil).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

	eng := mock_frontend.NewMockEngine(ctrl)
	incrService := mock_frontend.NewMockAutoIncrementService(ctrl)
	incrService.EXPECT().InsertValues(gomock.Any(), uint64(100), gomock.Any(), txnOperator, gomock.Any(), 1, int64(1)).
		Return(incrservice.GeneratedIDs{}, moerr.NewNoSuchTableNoCtx("", "100"))

	proc := testutil.NewProc(t)
	proc.Ctx = ctx
	proc.Base.TxnClient = txnClient
	proc.Base.TxnOperator = txnOperator
	proc.Base.IncrService = incrService
	proc.Base.SessionInfo.StorageEngine = eng

	preInsert := &PreInsert{
		HasAutoCol: true,
		SchemaName: "testDb",
		TableDef: &plan.TableDef{
			Name:        "temp_idx_tbl",
			TblId:       100,
			IsTemporary: true,
			Cols: []*plan.ColDef{
				{Name: catalog.FakePrimaryKeyColName, Typ: i32typ},
			},
			Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
		},
		Attrs:             []string{catalog.FakePrimaryKeyColName},
		EstimatedRowCount: 1,
	}
	preInsert.ctr.tblId = preInsert.TableDef.TblId

	bat := batch.NewWithSize(1)
	bat.Vecs[0] = testutil.MakeInt64Vector([]int64{0}, nil, proc.Mp())
	bat.SetRowCount(1)

	err := genAutoIncrCol(bat, proc, preInsert)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
}

func resetChildren(arg *PreInsert, m *mpool.MPool) {
	bat := colexec.MakeMockBatchsWithNullVec(m)
	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
	arg.Children = nil
	arg.AppendChild(op)
}

func resetChildren2(arg *PreInsert, m *mpool.MPool) {
	bat1 := colexec.MakeMockBatchs(m)
	bat2 := colexec.MakeMockBatchs(m)
	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat1, bat2})
	arg.Children = nil
	arg.AppendChild(op)
}

func TestGenAutoIncrColProbesFromOldestConsumedRange(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(fmt.Sprintf("conflict=%t", conflict), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			op := mock_frontend.NewMockTxnOperator(ctrl)
			workspace := mock_frontend.NewMockWorkspace(ctrl)
			op.EXPECT().GetWorkspace().Return(workspace)
			snapshot := timestamp.Timestamp{PhysicalTime: 50}
			op.EXPECT().SnapshotTS().Return(snapshot)
			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			eng.EXPECT().Database(gomock.Any(), "db", op).Return(db, nil)
			db.EXPECT().Relation(gomock.Any(), "t", nil).Return(rel, nil)
			incr := mock_frontend.NewMockAutoIncrementService(ctrl)
			proc := testutil.NewProc(t)
			proc.Base.TxnOperator = op
			proc.Base.IncrService = incr
			proc.Base.SessionInfo.StorageEngine = eng
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
			defer bat.Clean(proc.Mp())
			for i := 0; i < 2; i++ {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(0), true, proc.Mp()))
			}
			bat.SetRowCount(2)
			oldest := timestamp.Timestamp{PhysicalTime: 10}
			gomock.InOrder(
				incr.EXPECT().InsertValues(gomock.Any(), uint64(42), uint32(0), op, gomock.Any(), 2, int64(2)).
					DoAndReturn(func(_ context.Context, _ uint64, _ uint32, _ client.TxnOperator, cols []*vector.Vector, _ int, _ int64) (incrservice.GeneratedIDs, error) {
						// The batch uses the last ID of the old range and the first
						// of the new one; allocation has advanced before the probe.
						cols[0].CleanOnlyData()
						require.NoError(t, vector.AppendFixed(cols[0], int64(99), false, proc.Mp()))
						require.NoError(t, vector.AppendFixed(cols[0], int64(100), false, proc.Mp()))
						return incrservice.GeneratedIDs{First: 99, Last: 100, AllocationTimestamps: map[int]timestamp.Timestamp{0: oldest}}, nil
					}),
				rel.EXPECT().PrimaryKeysMayBeUpserted(gomock.Any(), types.TimestampToTS(oldest), types.TimestampToTS(snapshot), bat, int32(0)).
					DoAndReturn(func(_ context.Context, _, _ types.TS, got *batch.Batch, _ int32) (bool, error) {
						require.Equal(t, []int64{99, 100}, vector.MustFixedColWithTypeCheck[int64](got.Vecs[0]))
						return conflict, nil
					}),
			)
			pre := &PreInsert{
				SchemaName: "db", Attrs: []string{"id"}, EstimatedRowCount: 2,
				TableDef: &plan.TableDef{
					Name: "t", TblId: 42,
					Cols: []*plan.ColDef{{Name: "id", Typ: i32typ}},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				},
			}
			pre.ctr.tblId = 42
			err := genAutoIncrCol(bat, proc, pre)
			if conflict {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), err)
				require.Zero(t, proc.GetStatementFirstGeneratedID())
			} else {
				require.NoError(t, err)
				require.Equal(t, uint64(99), proc.GetStatementFirstGeneratedID())
				require.Equal(t, uint64(100), proc.GetStatementLastInsertID())
			}
		})
	}
}

// Count history probes in PreInsert. The SQL retry counter measures full
// statement replays, which occur outside this operator.
func TestGenAutoIncrColHistoryProbes(t *testing.T) {
	probeErr := moerr.NewFileNotFoundNoCtx("history")
	for _, tc := range []struct {
		name           string
		positiveProbes int
		wantProbes     int
		compositePK    bool
		otherAutoCol   bool
		cancel         bool
		probeErr       error
		wantRetry      bool
	}{
		{name: "clear", wantProbes: 1},
		{name: "gap", positiveProbes: 2, wantProbes: 3},
		{name: "255_positive", positiveProbes: 255, wantProbes: 256},
		{name: "256_positive", positiveProbes: 256, wantProbes: 256, wantRetry: true},
		{name: "257_positive", positiveProbes: 257, wantProbes: 256, wantRetry: true},
		{name: "composite_pk", positiveProbes: 2, wantProbes: 1, compositePK: true, wantRetry: true},
		{name: "other_auto_column", positiveProbes: 2, wantProbes: 1, otherAutoCol: true, wantRetry: true},
		{name: "canceled_after_positive", positiveProbes: 1, wantProbes: 1, cancel: true},
		{name: "canceled_at_limit", positiveProbes: 256, wantProbes: 256, cancel: true},
		{name: "history_error_after_positive", positiveProbes: 1, wantProbes: 2, probeErr: probeErr},
		{name: "history_retry_signal", positiveProbes: 1, wantProbes: 2, probeErr: moerr.NewTxnNeedRetry(context.Background())},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			op := mock_frontend.NewMockTxnOperator(ctrl)
			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			incr := mock_frontend.NewMockAutoIncrementService(ctrl)
			proc := testutil.NewProc(t)
			ctx, cancel := context.WithCancel(proc.Ctx)
			defer cancel()
			proc.Ctx = ctx
			proc.Base.TxnOperator = op
			proc.Base.IncrService = incr
			proc.Base.SessionInfo.StorageEngine = eng
			proc.SetLastInsertID(5)
			proc.ResetStatementInsertIDs()

			pre := &PreInsert{
				ColOffset: 1, SchemaName: "db", Attrs: []string{"id", "other"}, EstimatedRowCount: 1,
				TableDef: &plan.TableDef{
					Name: "t", TblId: 42, AutoIncrEpoch: 3,
					Cols: []*plan.ColDef{
						{Name: "id", Typ: i32typ},
						{Name: "other", Typ: plan.Type{AutoIncr: tc.otherAutoCol}},
					},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				},
			}
			if tc.compositePK {
				pre.TableDef.Pkey.PkeyColName = catalog.CPrimaryKeyColName
				pre.TableDef.Pkey.Names = append(pre.TableDef.Pkey.Names, "other")
			}
			pre.ctr.tblId = 42
			bat := batch.NewWithSize(3)
			bat.Vecs[0] = testutil.MakeInt64Vector([]int64{77}, nil, proc.Mp())
			bat.Vecs[1] = testutil.MakeInt64Vector([]int64{0}, []uint64{0}, proc.Mp())
			bat.Vecs[2] = testutil.MakeInt64Vector([]int64{88}, nil, proc.Mp())
			defer bat.Clean(proc.Mp())
			bat.SetRowCount(1)

			const firstID = int64(100)
			snapshot := timestamp.Timestamp{PhysicalTime: 50}
			workspace := mock_frontend.NewMockWorkspace(ctrl)
			op.EXPECT().GetWorkspace().Return(workspace).Times(tc.wantProbes)
			op.EXPECT().SnapshotTS().Return(snapshot).Times(tc.wantProbes)
			eng.EXPECT().Database(ctx, "db", op).Return(db, nil).Times(tc.wantProbes)
			db.EXPECT().Relation(ctx, "t", nil).Return(rel, nil).Times(tc.wantProbes)
			for i := 0; i < tc.wantProbes; i++ {
				candidate := firstID + int64(i)
				// After the first candidate the cache exposes a newer range.
				allocated := timestamp.Timestamp{PhysicalTime: int64(10 + min(i, 1))}
				gomock.InOrder(
					incr.EXPECT().InsertValues(ctx, uint64(42), uint32(3), op, bat.Vecs[1:], 1, int64(1)).
						DoAndReturn(func(_ context.Context, _ uint64, _ uint32, _ client.TxnOperator, cols []*vector.Vector, _ int, _ int64) (incrservice.GeneratedIDs, error) {
							require.True(t, cols[0].AllNull())
							vector.MustFixedColWithTypeCheck[int64](cols[0])[0] = candidate
							cols[0].SetNulls(nil)
							return incrservice.GeneratedIDs{First: uint64(candidate), Last: uint64(candidate), AllocationTimestamps: map[int]timestamp.Timestamp{0: allocated}}, nil
						}),
					rel.EXPECT().PrimaryKeysMayBeUpserted(ctx, types.TimestampToTS(allocated), types.TimestampToTS(snapshot), bat, int32(1)).
						DoAndReturn(func(_ context.Context, _, _ types.TS, got *batch.Batch, idx int32) (bool, error) {
							require.Equal(t, candidate, vector.MustFixedColWithTypeCheck[int64](got.GetVector(idx))[0])
							require.False(t, got.GetVector(idx).AllNull())
							if tc.cancel && i == tc.wantProbes-1 {
								cancel()
							}
							if i < tc.positiveProbes {
								return true, nil
							}
							return false, tc.probeErr
						}),
				)
			}
			err := genAutoIncrCol(bat, proc, pre)
			require.Equal(t, []int64{77}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]))
			require.Equal(t, []int64{88}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[2]))
			wantLastID := uint64(5)
			wantStatementID := uint64(0)
			switch {
			case tc.wantRetry:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "%v", err)
			case tc.cancel:
				require.ErrorIs(t, err, context.Canceled)
			case tc.probeErr != nil:
				require.ErrorIs(t, err, tc.probeErr)
			default:
				require.NoError(t, err)
				wantLastID = uint64(firstID + int64(tc.wantProbes-1))
				wantStatementID = wantLastID
			}
			require.Equal(t, wantLastID, proc.GetLastInsertID())
			require.Equal(t, wantStatementID, proc.GetStatementFirstGeneratedID())
			require.Equal(t, wantStatementID, proc.GetStatementLastInsertID())
		})
	}
}

// Retain the real logtail partition object timeline that triggers the
// composite-key persisted-history bailout. A reservation after the last flush
// excludes both the 64-object boundary and the 65-object retry case.
func TestGenAutoIncrColDemandHistory(t *testing.T) {
	for _, count := range []int{64, 65} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			op := mock_frontend.NewMockTxnOperator(ctrl)
			workspace := mock_frontend.NewMockWorkspace(ctrl)
			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			incr := mock_frontend.NewMockAutoIncrementService(ctrl)
			proc := testutil.NewProc(t)
			proc.Base.TxnOperator = op
			proc.Base.IncrService = incr
			proc.Base.SessionInfo.StorageEngine = eng
			state := logtailreplay.NewPartitionState("", false, 42, false)
			for i := 1; i <= count; i++ {
				var stats objectio.ObjectStats
				require.NoError(t, objectio.SetObjectStatsObjectName(&stats, objectio.MockObjectName()))
				require.NoError(t, objectio.SetObjectStatsSize(&stats, 1))
				require.NoError(t, state.HandleObjectEntry(proc.Ctx, nil, objectio.ObjectEntry{ObjectStats: stats, CreateTime: types.BuildTS(int64(i), 0)}, false))
			}
			_, created := state.GetChangedObjsBetween(types.TS{}, types.MaxTs())
			require.Len(t, created, count)
			_, flushed := state.PKExistInMemBetween(types.TS{}, types.MaxTs(), nil)
			require.True(t, flushed)

			pre := &PreInsert{
				SchemaName: "db", Attrs: []string{"id", "k"},
				TableDef: &plan.TableDef{
					Name: "t", TblId: 42,
					Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_uint16), AutoIncr: true}}, {Name: "k", Typ: i64typ}},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"id", "k"}},
				},
			}
			pre.ctr.tblId = 42
			bat := batch.NewWithSize(2)
			bat.Vecs[0] = vector.NewVec(types.T_uint16.ToType())
			bat.Vecs[1] = vector.NewVec(types.T_int64.ToType())
			defer bat.Clean(proc.Mp())
			snapshot := timestamp.Timestamp{PhysicalTime: 100}
			op.EXPECT().GetWorkspace().Return(workspace).Times(2)
			op.EXPECT().SnapshotTS().Return(snapshot).Times(2)
			eng.EXPECT().Database(proc.Ctx, "db", op).Return(db, nil).Times(2)
			db.EXPECT().Relation(proc.Ctx, "t", nil).Return(rel, nil).Times(2)
			for i := 0; i < 2; i++ {
				allocated := timestamp.Timestamp{PhysicalTime: int64(80 + i)}
				candidate := uint16(count + 1 + i)
				incr.EXPECT().InsertValues(proc.Ctx, uint64(42), uint32(0), op, bat.Vecs, 1, int64(0)).
					DoAndReturn(func(_ context.Context, _ uint64, _ uint32, _ client.TxnOperator, vecs []*vector.Vector, _ int, _ int64) (incrservice.GeneratedIDs, error) {
						vector.MustFixedColWithTypeCheck[uint16](vecs[0])[0] = candidate
						vecs[0].SetNulls(nil)
						return incrservice.GeneratedIDs{First: uint64(candidate), Last: uint64(candidate), AllocationTimestamps: map[int]timestamp.Timestamp{0: allocated}}, nil
					})
				rel.EXPECT().PrimaryKeysMayBeUpserted(proc.Ctx, types.TimestampToTS(allocated), types.TimestampToTS(snapshot), bat, int32(0)).
					DoAndReturn(func(_ context.Context, from, to types.TS, _ *batch.Batch, _ int32) (bool, error) {
						_, flushed := state.PKExistInMemBetween(from, to, nil)
						require.False(t, flushed)
						_, changes := state.GetChangedObjsBetween(from, types.MaxTs())
						require.Empty(t, changes)
						return false, nil
					})
				bat.Vecs[0].CleanOnlyData()
				bat.Vecs[1].CleanOnlyData()
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], uint16(0), true, proc.Mp()))
				require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(90001+i), false, proc.Mp()))
				bat.SetRowCount(1)
				require.NoError(t, genAutoIncrCol(bat, proc, pre))
				require.Equal(t, candidate, vector.MustFixedColWithTypeCheck[uint16](bat.Vecs[0])[0])
			}
		})
	}
}

func TestGenAutoIncrColWarmPeerRenameRebuildsCache(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, primaryKey := range []bool{false, true} {
			for _, aba := range []bool{false, true} {
				name := fmt.Sprintf("pk=%t/aba=%t", primaryKey, aba)
				t.Run(name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(
						defines.AttachAccountId(t.Context(), catalog.System_Account),
						10*time.Second,
					)
					defer cancel()

					store := incrservice.NewMemStore()
					// Keep the initial range warm without an in-flight refill at rename.
					cfg := incrservice.Config{CountPerAllocate: 3, LowCapacity: 1}
					cn1 := incrservice.NewIncrService("", store, cfg)
					defer cn1.Close()
					cn2 := incrservice.NewIncrService("", store, cfg)
					defer cn2.Close()

					const tableID = uint64(42)
					makeTableDef := func(colName string, epoch uint32) *plan.TableDef {
						def := &plan.TableDef{
							Name:          "t",
							TblId:         tableID,
							AutoIncrEpoch: epoch,
							Cols:          []*plan.ColDef{{ColId: 1, Name: colName, Typ: i32typ, Primary: primaryKey}},
						}
						if primaryKey {
							def.Pkey = &plan.PrimaryKeyDef{PkeyColName: colName, Cols: []uint64{1}, Names: []string{colName}}
						} else {
							def.Cols = append(def.Cols, &plan.ColDef{
								ColId:   2,
								Name:    catalog.FakePrimaryKeyColName,
								Typ:     plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
								Primary: true,
								Hidden:  true,
							})
							def.Pkey = &plan.PrimaryKeyDef{
								PkeyColName: catalog.FakePrimaryKeyColName,
								Cols:        []uint64{2},
								Names:       []string{catalog.FakePrimaryKeyColName},
							}
						}
						return def
					}
					initialDef := makeTableDef("id", 0)
					require.NoError(t, store.Create(
						ctx, tableID, incrservice.GetAutoColumnFromDef(initialDef), nil))

					runInsert := func(colName string, epoch uint32, wantID int64) {
						ctrl := gomock.NewController(t)
						defer ctrl.Finish()

						op := mock_frontend.NewMockTxnOperator(ctrl)
						op.EXPECT().Txn().Return(txn.TxnMeta{ID: []byte(fmt.Sprintf("txn-%s-%d", colName, wantID))}).AnyTimes()

						proc := testutil.NewProc(t)
						proc.Ctx = ctx
						proc.Base.TxnOperator = op
						proc.Base.IncrService = cn2

						tableDef := makeTableDef(colName, epoch)
						attrs := []string{colName}
						if !primaryKey {
							attrs = append(attrs, catalog.FakePrimaryKeyColName)
						}
						if primaryKey {
							workspace := mock_frontend.NewMockWorkspace(ctrl)
							op.EXPECT().GetWorkspace().Return(workspace)
							snapshot := timestamp.Timestamp{PhysicalTime: 500}
							op.EXPECT().SnapshotTS().Return(snapshot)
							eng := mock_frontend.NewMockEngine(ctrl)
							db := mock_frontend.NewMockDatabase(ctrl)
							rel := mock_frontend.NewMockRelation(ctrl)
							eng.EXPECT().Database(gomock.Any(), "db", op).Return(db, nil)
							db.EXPECT().Relation(gomock.Any(), "t", nil).Return(rel, nil)
							rel.EXPECT().PrimaryKeysMayBeUpserted(
								gomock.Any(), gomock.Any(), types.TimestampToTS(snapshot), gomock.Any(), int32(0),
							).Return(false, nil)
							proc.Base.SessionInfo.StorageEngine = eng
						}

						bat := batch.NewWithSize(len(attrs))
						defer bat.Clean(proc.Mp())
						bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
						require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(0), true, proc.Mp()))
						if !primaryKey {
							bat.Vecs[1] = vector.NewVec(types.T_uint64.ToType())
							require.NoError(t, vector.AppendFixed(bat.Vecs[1], uint64(0), true, proc.Mp()))
						}
						bat.SetRowCount(1)

						pre := &PreInsert{
							SchemaName:        "db",
							Attrs:             attrs,
							EstimatedRowCount: 1,
							TableDef:          tableDef,
						}
						pre.ctr.tblId = tableID

						require.NoError(t, genAutoIncrCol(bat, proc, pre))
						require.Equal(t, []int64{wantID}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]))
						if !primaryKey {
							require.Equal(t, []uint64{uint64(wantID)}, vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[1]))
						}
					}

					// Warm CN2 cache at epoch 7 with original column name "id".
					runInsert("id", 7, 1)

					// Peer CN1 renames the column and advances the catalog epoch without reloading CN2.
					epoch := uint32(8)
					rename := func(oldName, newName string) {
						op, err := tc.New(ctx, timestamp.Timestamp{})
						require.NoError(t, err)
						defer op.Rollback(ctx)
						require.NoError(t, incrservice.RenameColumn(
							incrservice.WithAutoIncrementEpoch(ctx, epoch, op),
							cn1, tableID, oldName, newName, 0, op,
						))
						require.NoError(t, op.Commit(ctx))
						epoch++
					}
					rename("id", "id2")
					target := "id2"
					if aba {
						rename("id2", "id")
						target = "id"
					}
					epoch--

					// The successor epoch must abandon IDs 2 and 3 in the warm range.
					// Consume the rebuilt range and refill through the production preinsert path.
					for id := int64(4); id <= 7; id++ {
						runInsert(target, epoch, id)
					}
				})
			}
		}
	})
}
