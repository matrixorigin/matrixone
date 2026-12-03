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

package cdc

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMysqlSinker2_ErrorHandling(t *testing.T) {
	t.Run("ErrorIsNilSafe", func(t *testing.T) {
		sinker := &mysqlSinker2{}

		// Should not panic
		err := sinker.Error()
		assert.Nil(t, err)
	})

	t.Run("SetAndGetError", func(t *testing.T) {
		sinker := &mysqlSinker2{}

		// Initially no error
		assert.Nil(t, sinker.Error())

		// Set error
		testErr := moerr.NewInternalErrorNoCtx("test error")
		sinker.SetError(testErr)

		// Get error
		err := sinker.Error()
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "test error")
	})

	t.Run("ClearError", func(t *testing.T) {
		sinker := &mysqlSinker2{}

		// Set error
		sinker.SetError(moerr.NewInternalErrorNoCtx("test error"))
		assert.NotNil(t, sinker.Error())

		// Clear error
		sinker.ClearError()
		assert.Nil(t, sinker.Error())
	})

	t.Run("SetNilError", func(t *testing.T) {
		sinker := &mysqlSinker2{}

		// Set nil error (should not panic)
		sinker.SetError(nil)
		assert.Nil(t, sinker.Error())
	})
}

func TestMysqlSinker2_TransactionLifecycle(t *testing.T) {
	ctx := context.Background()

	t.Run("BeginTransaction", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		executor := &Executor{conn: db}

		tableDef := &plan.TableDef{
			Name: "test",
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			},
			Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0},
		}

		builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false)
		require.NoError(t, err)

		sinker := NewMysqlSinker2(
			executor,
			1,
			"task-1",
			&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
			nil,
			builder,
			NewCdcActiveRoutine(),
		)

		// Initially IDLE
		assert.Equal(t, v2TxnStateIdle, sinker.GetTxnState())

		// Begin transaction
		mock.ExpectBegin()
		err = sinker.handleBegin(ctx)

		assert.NoError(t, err)
		assert.Equal(t, v2TxnStateActive, sinker.GetTxnState())
		assert.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("CommitTransaction", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		executor := &Executor{conn: db}

		tableDef := &plan.TableDef{
			Name: "test",
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			},
			Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0},
		}

		builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false)
		require.NoError(t, err)

		sinker := NewMysqlSinker2(
			executor,
			1,
			"task-1",
			&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
			nil,
			builder,
			NewCdcActiveRoutine(),
		)

		// Begin a real transaction first
		mock.ExpectBegin()
		err = sinker.handleBegin(ctx)
		require.NoError(t, err)
		assert.Equal(t, v2TxnStateActive, sinker.GetTxnState())

		// Commit transaction
		mock.ExpectCommit()
		err = sinker.handleCommit(ctx)

		assert.NoError(t, err)
		assert.Equal(t, v2TxnStateIdle, sinker.GetTxnState())
		assert.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("RollbackTransaction", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		executor := &Executor{conn: db}

		tableDef := &plan.TableDef{
			Name: "test",
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			},
			Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0},
		}

		builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false)
		require.NoError(t, err)

		sinker := NewMysqlSinker2(
			executor,
			1,
			"task-1",
			&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
			nil,
			builder,
			NewCdcActiveRoutine(),
		)

		// Begin new transaction
		mock.ExpectBegin()
		err = sinker.handleBegin(ctx)
		require.NoError(t, err)

		// Rollback
		mock.ExpectRollback()
		err = sinker.handleRollback(ctx)

		assert.NoError(t, err)
		assert.Equal(t, v2TxnStateIdle, sinker.GetTxnState())
		assert.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestMysqlSinker2_CommandProcessing(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	executor := &Executor{conn: db}

	tableDef := &plan.TableDef{
		Name: "users",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "name", Typ: plan.Type{Id: int32(types.T_varchar)}},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "name": 1},
	}

	builder, err := NewCDCStatementBuilder("test_db", "users", tableDef, 1024*1024, false)
	require.NoError(t, err)

	sinker := NewMysqlSinker2(
		executor,
		1,
		"task-1",
		&DbTableInfo{SourceDbName: "src", SourceTblName: "users", SinkDbName: "test_db", SinkTblName: "users"},
		nil,
		builder,
		NewCdcActiveRoutine(),
	)

	ctx := context.Background()

	t.Run("ProcessBeginCommand", func(t *testing.T) {
		cmd := NewBeginCommand()

		mock.ExpectBegin()

		sinker.processCommand(ctx, cmd)

		assert.Nil(t, sinker.Error())
		assert.Equal(t, v2TxnStateActive, sinker.GetTxnState())
		assert.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("ProcessDummyCommand", func(t *testing.T) {
		cmd := NewDummyCommand()

		// Dummy should not cause any side effects
		sinker.processCommand(ctx, cmd)

		assert.Nil(t, sinker.Error())
	})

	t.Run("SkipCommandsWhenErrorExists", func(t *testing.T) {
		// Set error
		sinker.SetError(moerr.NewInternalErrorNoCtx("previous error"))

		// Try to process a command
		cmd := NewDummyCommand()
		sinker.processCommand(ctx, cmd)

		// Error should still exist (command was skipped)
		assert.NotNil(t, sinker.Error())
		assert.Contains(t, sinker.Error().Error(), "previous error")

		// Clear error for next test
		sinker.ClearError()
	})

	t.Run("SkipBatchCommandWhenErrorExists_CleansUp", func(t *testing.T) {
		// Set error so processCommand skips
		sinker.SetError(moerr.NewInternalErrorNoCtx("test error"))

		// Create an InsertBatch command with real batch data
		bat := &batch.Batch{
			Vecs: []*vector.Vector{vector.NewVec(types.T_int32.ToType())},
		}
		bat.SetRowCount(1)
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)
		cmd := NewInsertBatchCommand(bat, nil, fromTs, toTs)

		// processCommand should skip AND call cmd.Close() to clean up batch
		sinker.processCommand(ctx, cmd)

		// Batch should have been cleaned (nil'd by Close)
		assert.Nil(t, cmd.InsertBatch)

		sinker.ClearError()
	})

	t.Run("InvalidBatchCommand_CleansUp", func(t *testing.T) {
		mp, err := mpool.NewMPool("invalid-command-cleanup", 0, mpool.NoFixed)
		require.NoError(t, err)
		defer mpool.DeleteMPool(mp)

		cmd := NewInsertBatchCommand(
			&batch.Batch{Vecs: []*vector.Vector{vector.NewVec(types.T_int32.ToType())}},
			mp,
			types.BuildTS(100, 0),
			types.BuildTS(200, 0),
		)
		require.NotNil(t, cmd.Mp)

		sinker.processCommand(ctx, cmd)

		require.Error(t, sinker.Error())
		assert.Contains(t, sinker.Error().Error(), "InsertBatch has no rows")
		assert.Nil(t, cmd.InsertBatch)
		assert.Nil(t, cmd.Mp)

		sinker.ClearError()
	})
}

func TestMysqlSinker2_Reset(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	executor := &Executor{conn: db}

	tableDef := &plan.TableDef{
		Name: "test",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0},
	}

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false)
	require.NoError(t, err)

	sinker := NewMysqlSinker2(
		executor,
		1,
		"task-1",
		&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
		nil,
		builder,
		NewCdcActiveRoutine(),
	)

	t.Run("ResetWithActiveTransaction", func(t *testing.T) {
		// Start transaction
		mock.ExpectBegin()
		err := sinker.handleBegin(context.Background())
		require.NoError(t, err)
		assert.Equal(t, v2TxnStateActive, sinker.GetTxnState())

		// Reset should rollback
		mock.ExpectRollback()
		sinker.Reset()

		assert.Equal(t, v2TxnStateIdle, sinker.GetTxnState())
		assert.Nil(t, sinker.Error())
		assert.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("ResetWithError", func(t *testing.T) {
		// Set error
		sinker.SetError(moerr.NewInternalErrorNoCtx("test error"))
		assert.NotNil(t, sinker.Error())

		// Reset should clear error
		sinker.Reset()

		assert.Nil(t, sinker.Error())
		assert.Equal(t, v2TxnStateIdle, sinker.GetTxnState())
	})

	t.Run("ResetWhenIdle", func(t *testing.T) {
		// Reset when already idle (should be idempotent)
		sinker.Reset()

		assert.Equal(t, v2TxnStateIdle, sinker.GetTxnState())
		assert.Nil(t, sinker.Error())
	})
}

func TestMysqlSinker2_SendMethods(t *testing.T) {
	db, _, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	executor := &Executor{conn: db}

	tableDef := &plan.TableDef{
		Name: "test",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0},
	}

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false)
	require.NoError(t, err)

	sinker := NewMysqlSinker2(
		executor,
		1,
		"task-1",
		&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
		nil,
		builder,
		NewCdcActiveRoutine(),
	)

	t.Run("SendCommandsToChannel", func(t *testing.T) {
		// Start a goroutine to receive commands
		received := make(chan CommandType, 4)
		go func() {
			for i := 0; i < 4; i++ {
				cmd := <-sinker.cmdCh
				received <- cmd.Type
			}
		}()

		// Send commands
		sinker.SendBegin()
		sinker.SendDummy()
		sinker.SendCommit()
		sinker.SendRollback()

		// Verify commands were sent
		assert.Equal(t, CmdBegin, <-received)
		assert.Equal(t, CmdDummy, <-received)
		assert.Equal(t, CmdCommit, <-received)
		assert.Equal(t, CmdRollback, <-received)
	})
}

func TestMysqlSinker2_SendAfterClose_NoPanic(t *testing.T) {
	db, _, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	executor := &Executor{conn: db}

	tableDef := &plan.TableDef{
		Name: "test",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0},
	}

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false)
	require.NoError(t, err)

	ar := NewCdcActiveRoutine()
	sinker := NewMysqlSinker2(
		executor,
		1,
		"task-1",
		&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
		nil,
		builder,
		ar,
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		sinker.Run(ctx, ar)
	}()

	require.NotPanics(t, func() {
		sinker.Close()
	})

	wg.Wait()

	require.NotPanics(t, func() {
		sinker.SendDummy()
	})
}

func TestMysqlSinker2_CloseWhileSendUnblocks(t *testing.T) {
	db, _, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	executor := &Executor{conn: db}

	tableDef := &plan.TableDef{
		Name: "test",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0},
	}

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false)
	require.NoError(t, err)

	ar := NewCdcActiveRoutine()
	sinker := NewMysqlSinker2(
		executor,
		1,
		"task-1",
		&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
		nil,
		builder,
		ar,
	)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		sinker.SendDummy()
	}()

	time.Sleep(10 * time.Millisecond)

	done := make(chan struct{})
	go func() {
		sinker.Close()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("Close blocked while sendCommand pending")
	}

	wg.Wait()
}

func TestMysqlSinker2_HandleInsertBatch(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	t.Run("SuccessfulInsert", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		executor := &Executor{
			conn:          db,
			retryTimes:    0, // No retry
			retryDuration: 1 * time.Second,
		}

		tableDef := &plan.TableDef{
			Name: "users",
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "name", Typ: plan.Type{Id: int32(types.T_varchar)}},
			},
			Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0, "name": 1},
		}

		builder, err := NewCDCStatementBuilder("test_db", "users", tableDef, 1024*1024, false)
		require.NoError(t, err)

		sinker := NewMysqlSinker2(
			executor,
			1,
			"task-1",
			&DbTableInfo{SourceDbName: "src", SourceTblName: "users"},
			nil,
			builder,
			NewCdcActiveRoutine(),
		)

		// Create batch
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())

		vector.AppendFixed(bat.Vecs[0], int32(1), false, mp)
		vector.AppendBytes(bat.Vecs[1], []byte("Alice"), false, mp)
		bat.SetRowCount(1)

		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)
		cmd := NewInsertBatchCommand(bat, mp, fromTs, toTs)

		// Expect SQL execution
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(1, 1))

		ctx := context.Background()
		err = sinker.handleInsertBatch(ctx, cmd)

		assert.NoError(t, err)
		assert.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("InsertFailure", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		executor := &Executor{
			conn:          db,
			retryTimes:    0, // No retry
			retryDuration: 1 * time.Second,
		}

		tableDef := &plan.TableDef{
			Name: "users",
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "name", Typ: plan.Type{Id: int32(types.T_varchar)}},
			},
			Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0, "name": 1},
		}

		builder, err := NewCDCStatementBuilder("test_db", "users", tableDef, 1024*1024, false)
		require.NoError(t, err)

		sinker := NewMysqlSinker2(
			executor,
			1,
			"task-1",
			&DbTableInfo{SourceDbName: "src", SourceTblName: "users"},
			nil,
			builder,
			NewCdcActiveRoutine(),
		)

		// Create batch
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())

		vector.AppendFixed(bat.Vecs[0], int32(2), false, mp)
		vector.AppendBytes(bat.Vecs[1], []byte("Bob"), false, mp)
		bat.SetRowCount(1)

		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)
		cmd := NewInsertBatchCommand(bat, mp, fromTs, toTs)

		// Expect SQL execution to fail
		mock.ExpectExec("fakeSql").WillReturnError(sqlmock.ErrCancelled)

		ctx := context.Background()
		err = sinker.handleInsertBatch(ctx, cmd)

		assert.Error(t, err)
	})
}

func TestMysqlSinker2_SendCommandCleanupOnClose(t *testing.T) {
	db, _, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	executor := &Executor{conn: db}

	tableDef := &plan.TableDef{
		Name: "test",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0},
	}

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false)
	require.NoError(t, err)

	t.Run("SendCommandAfterClose_CleansBatch", func(t *testing.T) {
		sinker := NewMysqlSinker2(
			executor, 1, "task-1",
			&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
			nil, builder, NewCdcActiveRoutine(),
		)
		// Close sinker first
		sinker.Close()

		// Create a batch command
		bat := &batch.Batch{
			Vecs: []*vector.Vector{vector.NewVec(types.T_int32.ToType())},
		}
		bat.SetRowCount(1)
		cmd := NewInsertBatchCommand(bat, nil, types.BuildTS(1, 0), types.BuildTS(2, 0))

		// sendCommand should detect closed and call cmd.Close()
		sinker.sendCommand(cmd)
		assert.Nil(t, cmd.InsertBatch, "batch should be cleaned on closed sinker")
	})

	t.Run("SendCommandWhileCloseCh_CleansBatch", func(t *testing.T) {
		sinker := NewMysqlSinker2(
			executor, 1, "task-2",
			&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
			nil, builder, NewCdcActiveRoutine(),
		)

		// Create a batch command
		insertBatch := NewAtomicBatch(nil)
		deleteBatch := NewAtomicBatch(nil)
		cmd := NewInsertDeleteBatchCommand(insertBatch, deleteBatch, types.BuildTS(1, 0), types.BuildTS(2, 0))

		// cmdCh is unbuffered — sendCommand will block on it.
		// Close sinker in another goroutine to unblock via closeCh.
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			sinker.sendCommand(cmd)
		}()

		time.Sleep(10 * time.Millisecond)
		sinker.Close()
		wg.Wait()

		// Batch should be cleaned via closeCh path
		assert.Nil(t, cmd.InsertAtmBatch, "insert batch should be cleaned on closeCh")
		assert.Nil(t, cmd.DeleteAtmBatch, "delete batch should be cleaned on closeCh")
	})
}

func TestMysqlSinker2_SinkEarlyReturnCleansData(t *testing.T) {
	mp, err := mpool.NewMPool("test_sink_cleanup", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	db, _, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	executor := &Executor{conn: db}

	tableDef := &plan.TableDef{
		Name: "test",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0},
	}

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false)
	require.NoError(t, err)

	t.Run("SinkOnClosedSinker_CleansSnapshotData", func(t *testing.T) {
		sinker := NewMysqlSinker2(
			executor, 1, "task-1",
			&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
			nil, builder, NewCdcActiveRoutine(),
		)
		sinker.Close()

		data := &DecoderOutput{
			outputTyp:     OutputTypeSnapshot,
			checkpointBat: &batch.Batch{Vecs: make([]*vector.Vector, 0)},
			mp:            mp,
			fromTs:        types.BuildTS(1, 0),
			toTs:          types.BuildTS(2, 0),
		}

		ctx := context.Background()
		sinker.Sink(ctx, data)

		// data.Close() should have cleaned up via defer
		assert.Nil(t, data.checkpointBat)
		assert.Nil(t, data.mp)
	})

	t.Run("SinkOnClosedSinker_CleansTailData", func(t *testing.T) {
		sinker := NewMysqlSinker2(
			executor, 1, "task-2",
			&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
			nil, builder, NewCdcActiveRoutine(),
		)
		sinker.Close()

		data := &DecoderOutput{
			outputTyp:      OutputTypeTail,
			insertAtmBatch: NewAtomicBatch(nil),
			deleteAtmBatch: NewAtomicBatch(nil),
			fromTs:         types.BuildTS(1, 0),
			toTs:           types.BuildTS(2, 0),
		}

		ctx := context.Background()
		sinker.Sink(ctx, data)

		assert.Nil(t, data.insertAtmBatch)
		assert.Nil(t, data.deleteAtmBatch)
	})

	t.Run("SinkWithSuccessfulOwnershipTransfer_NilsOutDataFields", func(t *testing.T) {
		// Create a watermark updater with a cached watermark
		wu := &CDCWatermarkUpdater{
			cacheUncommitted:    make(map[WatermarkKey]types.TS),
			cacheCommitting:     make(map[WatermarkKey]types.TS),
			cacheCommitted:      make(map[WatermarkKey]types.TS),
			errorMetadataCache:  make(map[WatermarkKey]*ErrorMetadata),
			commitFailureCount:  make(map[WatermarkKey]uint32),
			commitCircuitOpen:   make(map[WatermarkKey]time.Time),
			previousErrorLabels: make(map[string]bool),
		}
		key := WatermarkKey{AccountId: 1, TaskId: "task-3", DBName: "src", TableName: "test"}
		wu.cacheCommitted[key] = types.BuildTS(0, 0) // Set a zero watermark

		sinker := NewMysqlSinker2(
			executor, 1, "task-3",
			&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
			wu, builder, NewCdcActiveRoutine(),
		)

		data := &DecoderOutput{
			outputTyp:      OutputTypeTail,
			insertAtmBatch: NewAtomicBatch(nil),
			deleteAtmBatch: NewAtomicBatch(nil),
			fromTs:         types.BuildTS(1, 0),
			toTs:           types.BuildTS(2, 0),
		}

		// Start a goroutine to drain the command channel
		go func() {
			cmd := <-sinker.cmdCh
			cmd.Close()
		}()

		ctx := context.Background()
		sinker.Sink(ctx, data)

		// After ownership transfer, data fields should be nil'd
		assert.Nil(t, data.insertAtmBatch)
		assert.Nil(t, data.deleteAtmBatch)

		sinker.Close()
	})

	t.Run("SinkSnapshotOwnershipTransfer_NilsOutDataFields", func(t *testing.T) {
		wu := &CDCWatermarkUpdater{
			cacheUncommitted:    make(map[WatermarkKey]types.TS),
			cacheCommitting:     make(map[WatermarkKey]types.TS),
			cacheCommitted:      make(map[WatermarkKey]types.TS),
			errorMetadataCache:  make(map[WatermarkKey]*ErrorMetadata),
			commitFailureCount:  make(map[WatermarkKey]uint32),
			commitCircuitOpen:   make(map[WatermarkKey]time.Time),
			previousErrorLabels: make(map[string]bool),
		}
		key := WatermarkKey{AccountId: 1, TaskId: "task-snap", DBName: "src", TableName: "test"}
		wu.cacheCommitted[key] = types.BuildTS(0, 0)

		sinker := NewMysqlSinker2(
			executor, 1, "task-snap",
			&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
			wu, builder, NewCdcActiveRoutine(),
		)

		data := &DecoderOutput{
			outputTyp:     OutputTypeSnapshot,
			checkpointBat: &batch.Batch{Vecs: make([]*vector.Vector, 0)},
			mp:            mp,
			fromTs:        types.BuildTS(1, 0),
			toTs:          types.BuildTS(2, 0),
		}

		go func() {
			cmd := <-sinker.cmdCh
			cmd.Close()
		}()

		ctx := context.Background()
		sinker.Sink(ctx, data)

		// After snapshot ownership transfer, data fields should be nil'd
		assert.Nil(t, data.checkpointBat)
		assert.Nil(t, data.mp)

		sinker.Close()
	})
}

// TestCreateMysqlSinker2 verifies CreateMysqlSinker2 handles various scenarios
func TestCreateMysqlSinker2(t *testing.T) {
	tableDef := &plan.TableDef{
		Name:   "test_table",
		DbName: "test_db",
		Cols: []*plan.ColDef{
			{
				Name: "id",
				Typ:  plan.Type{Id: int32(types.T_int32)},
				Default: &plan.Default{
					NullAbility: true,
				},
			},
			{
				Name: "name",
				Typ:  plan.Type{Id: int32(types.T_varchar)},
				Default: &plan.Default{
					NullAbility: true,
				},
			},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "name": 1},
	}

	t.Run("RejectExplicitEnumBeforeSinkEffects", func(t *testing.T) {
		opened := false
		stub := gostub.Stub(&OpenDbConn, func(_ context.Context, _, _, _ string, _ int, _ string) (*sql.DB, error) {
			opened = true
			return nil, moerr.NewInternalErrorNoCtx("unexpected sink connection")
		})
		t.Cleanup(stub.Reset)

		for _, tc := range []struct {
			name      string
			sinkType  string
			collation uint32
		}{
			{"matrixone_binary", CDCSinkType_MO, types.EnumCollationUTF8Bin},
			{"mysql_general_ci", CDCSinkType_MySQL, types.EnumCollationGeneralCI},
		} {
			t.Run(tc.name, func(t *testing.T) {
				info := &DbTableInfo{SourceDbName: "src", SourceTblName: "paused", IdChanged: true}
				def := &plan.TableDef{Cols: []*plan.ColDef{{
					Name: "e",
					Typ:  plan.Type{Id: int32(types.T_enum), EnumCollation: tc.collation},
				}}}
				sinker, err := NewSinker(t.Context(), UriInfo{SinkTyp: tc.sinkType}, 1, "task-1", info,
					nil, def, 0, 0, NewCdcActiveRoutine(), 1024, CDCDefaultSendSqlTimeout)
				require.False(t, opened, "unsupported table opened a sink connection")
				require.Nil(t, sinker)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
				require.ErrorContains(t, err, "explicitly collated ENUM")
				require.False(t, IsPauseOrCancelError(err.Error()))
				require.True(t, info.IdChanged)
				retryable, classified := ClassifyRetryableError(err)
				require.True(t, classified)
				require.False(t, retryable)
			})
		}
	})

	t.Run("SuccessPath", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		stub := gostub.Stub(&OpenDbConn, func(_ context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
			return db, nil
		})
		defer stub.Reset()

		// Mock all SQL executions - ExecSQL uses "fakeSql" as placeholder
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))

		sinkUri := UriInfo{
			SinkTyp:  CDCSinkType_MySQL,
			User:     "test_user",
			Password: "test_pass",
			Ip:       "127.0.0.1",
			Port:     3306,
		}

		dbTblInfo := &DbTableInfo{
			SourceDbName:  "src_db",
			SourceTblName: "src_table",
			SinkDbName:    "sink_db",
			SinkTblName:   "sink_table",
			IdChanged:     false,
		}

		sinker, err := CreateMysqlSinker2(
			t.Context(),
			sinkUri,
			1,
			"task-1",
			dbTblInfo,
			nil,
			tableDef,
			0,
			1*time.Second,
			NewCdcActiveRoutine(),
			1024*1024,
			CDCDefaultSendSqlTimeout,
		)

		assert.NoError(t, err)
		assert.NotNil(t, sinker)
		assert.NoError(t, mock.ExpectationsWereMet())
		sinker.Close()
	})

	t.Run("SuccessPath_WithIdChanged", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		stub := gostub.Stub(&OpenDbConn, func(_ context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
			return db, nil
		})
		defer stub.Reset()

		// Mock all SQL executions including DROP TABLE
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))

		sinkUri := UriInfo{
			SinkTyp:  CDCSinkType_MySQL,
			User:     "test_user",
			Password: "test_pass",
			Ip:       "127.0.0.1",
			Port:     3306,
		}

		dbTblInfo := &DbTableInfo{
			SourceDbName:  "src_db",
			SourceTblName: "src_table",
			SinkDbName:    "sink_db",
			SinkTblName:   "sink_table",
			IdChanged:     true,
		}

		sinker, err := CreateMysqlSinker2(
			t.Context(),
			sinkUri,
			1,
			"task-1",
			dbTblInfo,
			nil,
			tableDef,
			0,
			1*time.Second,
			NewCdcActiveRoutine(),
			1024*1024,
			CDCDefaultSendSqlTimeout,
		)

		assert.NoError(t, err)
		assert.NotNil(t, sinker)
		assert.False(t, dbTblInfo.IdChanged, "IdChanged should be reset")
		assert.NoError(t, mock.ExpectationsWereMet())
		sinker.Close()
	})

	t.Run("NewExecutorFails", func(t *testing.T) {
		stub := gostub.Stub(&OpenDbConn, func(_ context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
			return nil, moerr.NewInternalErrorNoCtx("connection failed")
		})
		defer stub.Reset()

		sinkUri := UriInfo{
			SinkTyp:  CDCSinkType_MySQL,
			User:     "test_user",
			Password: "test_pass",
			Ip:       "127.0.0.1",
			Port:     3306,
		}

		dbTblInfo := &DbTableInfo{
			SinkDbName:  "sink_db",
			SinkTblName: "sink_table",
		}

		sinker, err := CreateMysqlSinker2(
			t.Context(),
			sinkUri,
			1,
			"task-1",
			dbTblInfo,
			nil,
			tableDef,
			0,
			1*time.Second,
			NewCdcActiveRoutine(),
			1024*1024,
			CDCDefaultSendSqlTimeout,
		)

		assert.Error(t, err)
		assert.Nil(t, sinker)
		assert.Contains(t, err.Error(), "connection failed")
	})

	t.Run("CreateDatabaseFails", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		stub := gostub.Stub(&OpenDbConn, func(_ context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
			return db, nil
		})
		defer stub.Reset()

		mock.ExpectExec("fakeSql").WillReturnError(moerr.NewInternalErrorNoCtx("create database failed"))

		sinkUri := UriInfo{
			SinkTyp:  CDCSinkType_MySQL,
			User:     "test_user",
			Password: "test_pass",
			Ip:       "127.0.0.1",
			Port:     3306,
		}

		dbTblInfo := &DbTableInfo{
			SinkDbName:  "sink_db",
			SinkTblName: "sink_table",
		}

		sinker, err := CreateMysqlSinker2(
			t.Context(),
			sinkUri,
			1,
			"task-1",
			dbTblInfo,
			nil,
			tableDef,
			0,
			1*time.Second,
			NewCdcActiveRoutine(),
			1024*1024,
			CDCDefaultSendSqlTimeout,
		)

		assert.Error(t, err)
		assert.Nil(t, sinker)
		assert.Contains(t, err.Error(), "create database failed")
		assert.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("UseDatabaseFails", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		stub := gostub.Stub(&OpenDbConn, func(_ context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
			return db, nil
		})
		defer stub.Reset()

		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnError(moerr.NewInternalErrorNoCtx("use database failed"))

		sinkUri := UriInfo{
			SinkTyp:  CDCSinkType_MySQL,
			User:     "test_user",
			Password: "test_pass",
			Ip:       "127.0.0.1",
			Port:     3306,
		}

		dbTblInfo := &DbTableInfo{
			SinkDbName:  "sink_db",
			SinkTblName: "sink_table",
		}

		sinker, err := CreateMysqlSinker2(
			t.Context(),
			sinkUri,
			1,
			"task-1",
			dbTblInfo,
			nil,
			tableDef,
			0,
			1*time.Second,
			NewCdcActiveRoutine(),
			1024*1024,
			CDCDefaultSendSqlTimeout,
		)

		assert.Error(t, err)
		assert.Nil(t, sinker)
		assert.Contains(t, err.Error(), "use database failed")
		assert.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("DropTableFails", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		stub := gostub.Stub(&OpenDbConn, func(_ context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
			return db, nil
		})
		defer stub.Reset()

		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnError(moerr.NewInternalErrorNoCtx("drop table failed"))

		sinkUri := UriInfo{
			SinkTyp:  CDCSinkType_MySQL,
			User:     "test_user",
			Password: "test_pass",
			Ip:       "127.0.0.1",
			Port:     3306,
		}

		dbTblInfo := &DbTableInfo{
			SinkDbName:  "sink_db",
			SinkTblName: "sink_table",
			IdChanged:   true,
		}

		sinker, err := CreateMysqlSinker2(
			t.Context(),
			sinkUri,
			1,
			"task-1",
			dbTblInfo,
			nil,
			tableDef,
			0,
			1*time.Second,
			NewCdcActiveRoutine(),
			1024*1024,
			CDCDefaultSendSqlTimeout,
		)

		assert.Error(t, err)
		assert.Nil(t, sinker)
		assert.Contains(t, err.Error(), "drop table failed")
		assert.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("CreateTableFails", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		stub := gostub.Stub(&OpenDbConn, func(_ context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
			return db, nil
		})
		defer stub.Reset()

		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnError(moerr.NewInternalErrorNoCtx("create table failed"))

		sinkUri := UriInfo{
			SinkTyp:  CDCSinkType_MySQL,
			User:     "test_user",
			Password: "test_pass",
			Ip:       "127.0.0.1",
			Port:     3306,
		}

		dbTblInfo := &DbTableInfo{
			SinkDbName:  "sink_db",
			SinkTblName: "sink_table",
		}

		sinker, err := CreateMysqlSinker2(
			t.Context(),
			sinkUri,
			1,
			"task-1",
			dbTblInfo,
			nil,
			tableDef,
			0,
			1*time.Second,
			NewCdcActiveRoutine(),
			1024*1024,
			CDCDefaultSendSqlTimeout,
		)

		assert.Error(t, err)
		assert.Nil(t, sinker)
		assert.Contains(t, err.Error(), "create table failed")
		assert.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("ClusterTableNotSupported", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		stub := gostub.Stub(&OpenDbConn, func(_ context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
			return db, nil
		})
		defer stub.Reset()

		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))

		clusterTableDef := &plan.TableDef{
			Name:      "cluster_table",
			DbName:    "test_db",
			TableType: catalog.SystemClusterRel,
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			},
			Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0},
		}

		sinkUri := UriInfo{
			SinkTyp:  CDCSinkType_MySQL,
			User:     "test_user",
			Password: "test_pass",
			Ip:       "127.0.0.1",
			Port:     3306,
		}

		dbTblInfo := &DbTableInfo{
			SinkDbName:  "sink_db",
			SinkTblName: "sink_table",
		}

		sinker, err := CreateMysqlSinker2(
			t.Context(),
			sinkUri,
			1,
			"task-1",
			dbTblInfo,
			nil,
			clusterTableDef,
			0,
			1*time.Second,
			NewCdcActiveRoutine(),
			1024*1024,
			CDCDefaultSendSqlTimeout,
		)

		assert.Error(t, err)
		assert.Nil(t, sinker)
		assert.Contains(t, err.Error(), "cluster table is not supported")
	})

	t.Run("ExternalTableNotSupported", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		stub := gostub.Stub(&OpenDbConn, func(_ context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
			return db, nil
		})
		defer stub.Reset()

		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))

		externalTableDef := &plan.TableDef{
			Name:      "external_table",
			DbName:    "test_db",
			TableType: catalog.SystemExternalRel,
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			},
			Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0},
		}

		sinkUri := UriInfo{
			SinkTyp:  CDCSinkType_MySQL,
			User:     "test_user",
			Password: "test_pass",
			Ip:       "127.0.0.1",
			Port:     3306,
		}

		dbTblInfo := &DbTableInfo{
			SinkDbName:  "sink_db",
			SinkTblName: "sink_table",
		}

		sinker, err := CreateMysqlSinker2(
			t.Context(),
			sinkUri,
			1,
			"task-1",
			dbTblInfo,
			nil,
			externalTableDef,
			0,
			1*time.Second,
			NewCdcActiveRoutine(),
			1024*1024,
			CDCDefaultSendSqlTimeout,
		)

		assert.Error(t, err)
		assert.Nil(t, sinker)
		assert.Contains(t, err.Error(), "external table is not supported")
	})

	t.Run("ConcurrentCreation", func(t *testing.T) {
		// Test concurrent creation with sequential execution to avoid stub conflicts
		// Each test creates its own mock and stub, but we run them sequentially
		// to avoid global stub conflicts in gostub
		const numTests = 5
		errors := make([]error, numTests)
		sinkers := make([]Sinker, numTests)

		for i := 0; i < numTests; i++ {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)

			stub := gostub.Stub(&OpenDbConn, func(_ context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
				return db, nil
			})
			defer stub.Reset()
			defer db.Close()

			mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
			mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
			mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))

			sinkUri := UriInfo{
				SinkTyp:  CDCSinkType_MySQL,
				User:     "test_user",
				Password: "test_pass",
				Ip:       "127.0.0.1",
				Port:     3306,
			}

			dbTblInfo := &DbTableInfo{
				SourceDbName:  fmt.Sprintf("src_db_%d", i),
				SourceTblName: fmt.Sprintf("src_table_%d", i),
				SinkDbName:    fmt.Sprintf("sink_db_%d", i),
				SinkTblName:   fmt.Sprintf("sink_table_%d", i),
			}

			sinker, err := CreateMysqlSinker2(
				t.Context(),
				sinkUri,
				uint64(i),
				fmt.Sprintf("task-%d", i),
				dbTblInfo,
				nil,
				tableDef,
				0,
				1*time.Second,
				NewCdcActiveRoutine(),
				1024*1024,
				CDCDefaultSendSqlTimeout,
			)

			errors[i] = err
			sinkers[i] = sinker

			if err == nil {
				assert.NoError(t, mock.ExpectationsWereMet())
			}
		}

		for i := 0; i < numTests; i++ {
			assert.NoError(t, errors[i], "test %d should succeed", i)
			if sinkers[i] != nil {
				sinkers[i].Close()
			}
		}
	})

	t.Run("NilTableDef", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		stub := gostub.Stub(&OpenDbConn, func(_ context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
			return db, nil
		})
		defer stub.Reset()

		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))

		sinkUri := UriInfo{
			SinkTyp:  CDCSinkType_MySQL,
			User:     "test_user",
			Password: "test_pass",
			Ip:       "127.0.0.1",
			Port:     3306,
		}

		dbTblInfo := &DbTableInfo{
			SinkDbName:  "sink_db",
			SinkTblName: "sink_table",
		}

		sinker, err := CreateMysqlSinker2(
			t.Context(),
			sinkUri,
			1,
			"task-1",
			dbTblInfo,
			nil,
			nil, // nil tableDef
			0,
			1*time.Second,
			NewCdcActiveRoutine(),
			1024*1024,
			CDCDefaultSendSqlTimeout,
		)

		// Should handle nil tableDef gracefully
		if err == nil {
			assert.NotNil(t, sinker)
			sinker.Close()
		}
	})
}
