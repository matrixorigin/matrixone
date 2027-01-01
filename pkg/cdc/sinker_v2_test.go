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
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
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

	t.Run("PreserveOwnerFenceClassification", func(t *testing.T) {
		sinker := &mysqlSinker2{}
		fence := NewOwnerFence(func(ctx context.Context) error {
			return moerr.NewInvalidTask(ctx, "old-owner", 1)
		})
		sinker.SetError(fence.Check(context.Background()))
		require.True(t, IsOwnerFenceLostError(sinker.Error()))
	})

	t.Run("PreserveTargetLockRetryClassification", func(t *testing.T) {
		sinker := &mysqlSinker2{}
		sinker.SetError(newRetryableTargetLockError(errors.New("target unavailable")))
		require.True(t, IsRetryableTargetLockError(sinker.Error()))
	})

	t.Run("PreserveConnectionRetryClassification", func(t *testing.T) {
		sinker := &mysqlSinker2{}
		sinker.SetError(newRetryableConnectionError(errors.New("target unavailable")))
		require.True(t, IsRetryableConnectionError(sinker.Error()))
	})
}

func TestWatermarkValidationUsesGenerationBeforeTimestamp(t *testing.T) {
	highOld := types.BuildTS(1000, 0)
	lowNew := types.BuildTS(100, 0)
	require.False(t, isWatermarkAheadOfOutput(highOld, 11, lowNew, 12),
		"retired generation timestamp must not reject a new full snapshot")
	require.True(t, isWatermarkAheadOfOutput(lowNew, 12, highOld, 11),
		"an obsolete pipeline must reject progress from a newer generation")
	require.True(t, isWatermarkAheadOfOutput(highOld, 12, lowNew, 12),
		"timestamp order remains monotonic within one generation")
}

func TestMysqlSinker2_TargetOwnershipCleanupSerializesWithCommand(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cleanup func(*mysqlSinker2) error
	}{
		{"release", func(s *mysqlSinker2) error { return s.releaseTargetOwnership() }},
		{"reset", func(s *mysqlSinker2) error { s.Reset(); return nil }},
		{"close", func(s *mysqlSinker2) error { s.Close(); return nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectQuery("SELECT GET_LOCK").
				WithArgs(sqlmock.AnyArg(), targetLockPollSeconds).
				WillReturnRows(sqlmock.NewRows([]string{"acquired"}).AddRow(1))
			mock.ExpectQuery("SELECT RELEASE_LOCK").
				WithArgs(sqlmock.AnyArg()).
				WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(1))
			mock.ExpectClose()

			entered, finishFence := make(chan struct{}), make(chan struct{})
			var finishOnce sync.Once
			releaseFence := func() { finishOnce.Do(func() { close(finishFence) }) }
			fence := NewOwnerFence(func(ctx context.Context) error {
				return moerr.NewInvalidTask(ctx, "old-owner", 1)
			})
			executor := &Executor{
				conn:               db,
				targetLockIdentity: "account/task/db/table",
				targetOwnerFence: func(ctx context.Context) error {
					close(entered)
					select {
					case <-finishFence:
						return fence.Check(ctx)
					case <-ctx.Done():
						return ctx.Err()
					}
				},
			}
			sinker := NewMysqlSinker2(executor, 0, "task", &DbTableInfo{}, nil, nil, nil)
			defer func() {
				releaseFence()
				sinker.Close()
			}()
			commandDone := make(chan struct{})
			go func() {
				sinker.processCommand(ctx, NewBeginCommand())
				close(commandDone)
			}()
			select {
			case <-entered:
			case <-commandDone:
				t.Fatal("BEGIN did not reach the target ownership fence")
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			// The fence runs after the pinned target session is published. That
			// session must remain exclusively owned until BEGIN has unwound.
			if sinker.executorMu.TryLock() {
				sinker.executorMu.Unlock()
				t.Fatal("command does not own the executor during the target fence")
			}
			cleanupStarted := make(chan struct{})
			cleanupDone := make(chan error, 1)
			go func() {
				close(cleanupStarted)
				cleanupDone <- tc.cleanup(sinker)
			}()
			<-cleanupStarted
			releaseFence()
			select {
			case <-commandDone:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case err = <-cleanupDone:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if tc.name != "reset" {
				require.True(t, IsOwnerFenceLostError(sinker.Error()))
			}
			require.Nil(t, executor.targetLockConn)
			require.False(t, executor.HasActiveTx())
			sinker.Close()
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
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

		builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false, omitGeneratedContractFor(tableDef))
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

		builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false, omitGeneratedContractFor(tableDef))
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

		builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false, omitGeneratedContractFor(tableDef))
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

	builder, err := NewCDCStatementBuilder("test_db", "users", tableDef, 1024*1024, false, omitGeneratedContractFor(tableDef))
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
			Vecs: []*vector.Vector{vector.NewVec(types.T_int32.ToType(), mpool.MustNewZero())},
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
		defer func() {
			require.Zero(t, mp.CurrNB()+mp.OnHeapCurrNB())
			mpool.DeleteMPool(mp)
		}()

		cmd := NewInsertBatchCommand(
			&batch.Batch{Vecs: []*vector.Vector{vector.NewVec(types.T_int32.ToType(), mp)}},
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

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false, omitGeneratedContractFor(tableDef))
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

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false, omitGeneratedContractFor(tableDef))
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

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false, omitGeneratedContractFor(tableDef))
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
	synctest.Test(t, testMysqlSinker2CloseWhileSend)
}

func testMysqlSinker2CloseWhileSend(t *testing.T) {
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

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false, omitGeneratedContractFor(tableDef))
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

	synctest.Wait()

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

func TestMysqlSinker2_PauseCheckpointsOnlySuccessfulCommit(t *testing.T) {
	from, to := types.BuildTS(100, 0), types.BuildTS(200, 0)
	for _, tc := range []struct {
		name      string
		commitErr error
		want      types.TS
	}{
		{"acknowledged", nil, to},
		{"lost commit response", errors.New("commit response lost"), from},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			// The sink takes over the database below; until then this
			// cleanup owns it, so a failed startup assertion cannot leak it.
			sinkOwnsDB := false
			defer func() {
				if !sinkOwnsDB {
					assert.NoError(t, db.Close())
				}
			}()
			updater := NewCDCWatermarkUpdater(t.Name(), &retryableMockExecutor{}, WithCronJobInterval(time.Hour))
			require.NoError(t, updater.Start(ctx))
			defer updater.Stop()
			ar := NewCdcActiveRoutine()
			sink := NewMysqlSinker2(&Executor{conn: db}, 1, "task", &DbTableInfo{}, updater, nil, ar)
			sinkOwnsDB = true
			go sink.Run(ctx, ar)
			defer func() {
				mock.ExpectClose()
				sink.Close()
				assert.NoError(t, mock.ExpectationsWereMet())
			}()
			tm := NewTransactionManager(sink, updater, 1, "task", "src", "ev")
			require.NoError(t, updater.UpdateWatermarkOnly(ctx, tm.watermarkKey, &from))
			mock.ExpectBegin()
			require.NoError(t, tm.BeginTransaction(ctx, from, to))
			updater.MarkTaskPaused("task")
			mock.ExpectCommit().WillReturnError(tc.commitErr)
			err = tm.CommitTransaction(ctx)
			if tc.commitErr != nil {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.NoError(t, updater.ForceFlush(ctx))
			watermark, err := updater.GetFromCache(ctx, tm.watermarkKey)
			require.NoError(t, err)
			require.Equal(t, tc.want, watermark)
		})
	}
}

func TestMysqlSinker2_ConsumerExitUnblocksAndRejectsCommands(t *testing.T) {
	tests := []struct {
		name   string
		signal func(context.CancelFunc, *ActiveRoutine)
	}{
		{
			name: "context cancellation",
			signal: func(cancel context.CancelFunc, _ *ActiveRoutine) {
				cancel()
			},
		},
		{
			name: "pause",
			signal: func(_ context.CancelFunc, ar *ActiveRoutine) {
				ar.ClosePause()
			},
		},
		{
			name: "cancel",
			signal: func(_ context.CancelFunc, ar *ActiveRoutine) {
				ar.CloseCancel()
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db, _, err := sqlmock.New()
			require.NoError(t, err)

			tableDef := &plan.TableDef{
				Name: "test",
				Cols: []*plan.ColDef{
					{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
				},
				Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
				Name2ColIndex: map[string]int32{"id": 0},
			}
			builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false, omitGeneratedContractFor(tableDef))
			require.NoError(t, err)

			ar := NewCdcActiveRoutine()
			sinker := NewMysqlSinker2(
				&Executor{conn: db}, 1, "task-1",
				&DbTableInfo{SourceDbName: "src", SourceTblName: "test"},
				nil, builder, ar,
			)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			go sinker.Run(ctx, ar)

			test.signal(cancel, ar)
			select {
			case <-sinker.consumerDone:
			case <-time.After(time.Second):
				t.Fatal("sinker consumer did not stop after lifecycle signal")
			}
			require.Error(t, sinker.Error(), "consumer exit must reject later commands")
			require.Error(t, sinker.commitAndWait(), "unaccepted COMMIT cannot acknowledge a checkpoint")
			sinker.ClearError() // Rollback clears the triggering error before sending.
			require.NoError(t, sinker.Error())

			var permitReleases atomic.Int32
			batchCommand := NewInsertBatchCommand(
				&batch.Batch{Vecs: []*vector.Vector{vector.NewVec(types.T_int32.ToType(), nil)}},
				nil,
				types.BuildTS(1, 0),
				types.BuildTS(2, 0),
			)
			batchCommand.InsertBatch.SetRowCount(1)
			batchCommand.snapshotPermit = &snapshotPermit{
				release: func(bool) { permitReleases.Add(1) },
			}
			commands := []*Command{
				NewBeginCommand(),
				batchCommand,
				NewCommitCommand(),
				NewDummyCommand(),
			}
			for _, cmd := range commands {
				sent := make(chan struct{})
				go func(cmd *Command) {
					sinker.sendCommand(cmd)
					close(sent)
				}(cmd)
				select {
				case <-sent:
				case <-time.After(time.Second):
					t.Fatalf("command %s remained blocked after consumer exit", cmd.String())
				}
				require.Error(t, sinker.Error(),
					"a command dropped after consumer exit must republish the terminal error")
			}
			require.Nil(t, batchCommand.InsertBatch)
			require.Nil(t, batchCommand.snapshotPermit)
			require.Equal(t, int32(1), permitReleases.Load())

			sinker.Close()
			require.NoError(t, db.Close())
		})
	}
}

func TestMysqlSinker2_HandleInsertBatch(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer func() {
		require.Zero(t, mp.CurrNB()+mp.OnHeapCurrNB())
		mpool.DeleteMPool(mp)
	}()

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

		builder, err := NewCDCStatementBuilder("test_db", "users", tableDef, 1024*1024, false, omitGeneratedContractFor(tableDef))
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
		t.Cleanup(func() { bat.Clean(mp) }) // Also covers fixture construction failure.
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)

		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(1), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte("Alice"), false, mp))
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

		builder, err := NewCDCStatementBuilder("test_db", "users", tableDef, 1024*1024, false, omitGeneratedContractFor(tableDef))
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
		t.Cleanup(func() { bat.Clean(mp) }) // Also covers fixture construction failure.
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)

		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(2), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte("Bob"), false, mp))
		bat.SetRowCount(1)

		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)
		cmd := NewInsertBatchCommand(bat, mp, fromTs, toTs)

		// Expect SQL execution to fail
		mock.ExpectExec("fakeSql").WillReturnError(sqlmock.ErrCancelled)

		ctx := context.Background()
		err = sinker.handleInsertBatch(ctx, cmd)

		assert.Error(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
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

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false, omitGeneratedContractFor(tableDef))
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
			Vecs: []*vector.Vector{vector.NewVec(types.T_int32.ToType(), mpool.MustNewZero())},
		}
		bat.SetRowCount(1)
		cmd := NewInsertBatchCommand(bat, nil, types.BuildTS(1, 0), types.BuildTS(2, 0))

		// sendCommand should detect closed and call cmd.Close()
		sinker.sendCommand(cmd)
		assert.Nil(t, cmd.InsertBatch, "batch should be cleaned on closed sinker")
	})

	t.Run("SendCommandWhileCloseCh_CleansBatch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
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

			synctest.Wait()
			sinker.Close()
			wg.Wait()

			// Batch should be cleaned via closeCh path
			assert.Nil(t, cmd.InsertAtmBatch, "insert batch should be cleaned on closeCh")
			assert.Nil(t, cmd.DeleteAtmBatch, "delete batch should be cleaned on closeCh")
		})
	})
}

func TestMysqlSinker2_SinkEarlyReturnCleansData(t *testing.T) {
	mp, err := mpool.NewMPool("test_sink_cleanup", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer func() {
		require.Zero(t, mp.CurrNB()+mp.OnHeapCurrNB())
		mpool.DeleteMPool(mp)
	}()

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

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false, omitGeneratedContractFor(tableDef))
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
		}

		sinker, err := CreateMysqlSinker2(
			context.Background(),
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

	t.Run("SuccessPath_QuotesRawIdentifiersAndPreservesUniqueIndex", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		stub := gostub.Stub(&OpenDbConn, func(_ context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
			return db, nil
		})
		defer stub.Reset()

		for range 3 {
			mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 0))
		}

		quotedDef := &plan.TableDef{
			Name:   "bmsql_source", // Enables the existing bounded SQL recorder seam.
			DbName: "source_db",
			Cols: []*plan.ColDef{
				{Name: "id`pk", Typ: plan.Type{Id: int32(types.T_int32)}, Default: &plan.Default{NullAbility: false}},
				{Name: "name`col", Typ: plan.Type{Id: int32(types.T_varchar)}, Default: &plan.Default{NullAbility: true}},
			},
			Pkey:          &plan.PrimaryKeyDef{Names: []string{"id`pk"}},
			Name2ColIndex: map[string]int32{"id`pk": 0, "name`col": 1},
			Indexes: []*plan.IndexDef{{
				IndexName: "uk`name",
				Parts:     []string{"name`col"},
				Unique:    true,
			}},
		}
		info := &DbTableInfo{SinkDbName: "sink`db", SinkTblName: "sink`table"}
		sink, err := CreateMysqlSinker2(
			context.Background(),
			UriInfo{SinkTyp: CDCSinkType_MySQL, User: "u", Password: "p", Ip: "127.0.0.1", Port: 3306},
			1, "task-1", info, nil, quotedDef, 0, time.Second, NewCdcActiveRoutine(), 1024*1024, CDCDefaultSendSqlTimeout,
		)
		require.NoError(t, err)
		sinker := sink.(*mysqlSinker2)
		defer sinker.Close()
		require.NoError(t, mock.ExpectationsWereMet())
		require.Len(t, sinker.executor.debugTxnRecorder.txnSQL, 3)
		require.Equal(t, "CREATE DATABASE IF NOT EXISTS `sink``db`", sinker.executor.debugTxnRecorder.txnSQL[0])
		require.Equal(t, "USE `sink``db`", sinker.executor.debugTxnRecorder.txnSQL[1])
		require.Contains(t, sinker.executor.debugTxnRecorder.txnSQL[2], "CREATE TABLE IF NOT EXISTS `sink``db`.`sink``table`")
		require.Contains(t, sinker.executor.debugTxnRecorder.txnSQL[2], "UNIQUE KEY `uk``name` (`name``col`)")
		require.Equal(t, "REPLACE INTO `sink``db`.`sink``table` (`id``pk`,`name``col`) VALUES ", string(sinker.builder.insertStem))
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
			context.Background(),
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
			context.Background(),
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
			context.Background(),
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
			context.Background(),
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
			context.Background(),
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
		require.NoError(t, mock.ExpectationsWereMet())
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
			context.Background(),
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
		require.NoError(t, mock.ExpectationsWereMet())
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
				context.Background(),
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
			context.Background(),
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

		require.Error(t, err)
		require.Nil(t, sinker)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

// TestTableChangeStream_PermanentErrorRetiresReaderBeforeAdmission proves,
// at the stream owner level, exactly what its harness can: after a PERMANENT
// sinker error (the same fatality class the same-ID drift generation fence
// exhibits), Run returns the terminal non-retryable error; Wait() joins the
// retired reader goroutine (the cleanup defers wg.Done, so Wait returning
// means the reader's one-shot cleanup executed); and that cleanup both
// persisted the error diagnosis (UpdateWatermarkErrMsg) and requested the
// cached-watermark removal (RemoveCachedWM) on the harness's STUB updater,
// releasing the retired reader's runningReaders ownership. The stub carries
// NO queue semantics (its RemoveCachedWM neither drains nor waits), so this
// witness deliberately claims NOTHING about drain ordering or ForceFlush:
// the queue barrier is proven separately by
// TestWatermarkUpdater_ForceFlushWaitsForEarlierGuardedProgressWrite, and
// the LIVE embed fixture observes the real runtime updater's own per-key
// retirement transition (GetFromCache resolving to ErrNoWatermarkFound once
// the terminal cleanup's RemoveCachedWM has drained and removed the entry)
// as its freeze-sampling barrier.
func TestTableChangeStream_PermanentErrorRetiresReaderBeforeAdmission(t *testing.T) {
	runningReaders := &sync.Map{}
	updater := newWatermarkUpdaterStub()
	h := newTableStreamHarness(
		t,
		withHarnessRunningReaders(runningReaders),
		withHarnessWatermarkUpdater(updater),
	)
	defer h.Close()
	zero := types.TS{}
	_, _ = updater.GetOrAddCommitted(context.Background(), h.Stream().watermarkKey, &zero)

	sinkerErr := moerr.NewInternalError(h.Context(), "permanent generation fence")
	h.Sinker().setError(sinkerErr)
	snapshot := createTestBatch(t, h.MP(), types.BuildTS(1, 0), []int32{1})
	h.SetCollectBatches([]changeBatch{
		{insert: snapshot, hint: engine.ChangesHandle_Snapshot},
		{insert: nil, hint: engine.ChangesHandle_Tail_done},
	})

	ar := h.NewActiveRoutine()
	runErr := h.RunStream(ar)

	// The permanent error is terminal and unambiguous:
	require.Error(t, runErr)
	require.Equal(t, sinkerErr, runErr)
	require.False(t, h.Stream().GetRetryable(),
		"the permanent generation fence must retire, not pause, this reader")

	// The reader-goroutine completion: Wait returns only after the reader
	// goroutine's cleanup fully finished (the cleanup defers wg.Done, so
	// this is the ACTUAL retirement completion, not the caller-side
	// bounded stop wait).
	h.Stream().Wait()

	// Cleanup execution, observed on the stub updater (no queue semantics:
	// this check records only THAT the cleanup persisted the diagnosis and
	// removed the cached entry, not any drain ordering): the durable error
	// diagnosis was written (UpdateWatermarkErrMsg), and the cached
	// watermark entry for this key is gone (RemoveCachedWM).
	updater.mu.Lock()
	errMsgCount := len(updater.errMsgs)
	keyStr := updater.keyString(h.Stream().watermarkKey)
	_, cachedEntry := updater.watermarks[keyStr]
	updater.mu.Unlock()
	require.NotZero(t, errMsgCount,
		"the retired reader must have persisted its durable error diagnosis before retirement")
	require.False(t, cachedEntry,
		"the retired reader's cached watermark entry must be removed by its completed cleanup")

	// The retired reader's ownership is released: the runningReaders key can
	// no longer resolve this stream instance (the registry cleanup ran
	// before Wait returned); the reader admission seal itself - and the
	// drained removal on the REAL updater - are the embed fixture's live
	// GetFromCache transition, not this stub.
	_, owned := runningReaders.Load(h.Stream().runningReaderKey)
	require.False(t, owned,
		"the retired reader must release its running-readers ownership before Wait returns")
}
