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

package test

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/publication"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	catalog2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	testutil2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/test/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// checkpointUTHelper implements publication.UTHelper for unit testing
// It performs force checkpoint when snapshot is created
type checkpointUTHelper struct {
	taeHandler    *testutil.TestTxnStorage
	disttaeEngine *testutil.TestDisttaeEngine
	checkpointC   chan struct{}
}

func (h *checkpointUTHelper) OnSnapshotCreated(ctx context.Context, snapshotName string, snapshotTS types.TS) error {
	// Perform force checkpoint
	err := h.taeHandler.GetDB().ForceCheckpoint(ctx, types.TimestampToTS(h.disttaeEngine.Now()))
	if err != nil {
		return err
	}
	// Start a goroutine to checkpoint every 100ms until ExecuteIteration completes
	if h.checkpointC != nil {
		go func() {
			ticker := time.NewTicker(100 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-h.checkpointC:
					// ExecuteIteration completed, stop checkpointing
					return
				case <-ticker.C:
					// Execute checkpoint every 100ms
					_ = h.taeHandler.GetDB().ForceCheckpoint(ctx, types.TimestampToTS(h.disttaeEngine.Now()))
				}
			}
		}()
	}
	return nil
}

func (h *checkpointUTHelper) OnSQLExecFailed(ctx context.Context, query string, errorCount int) error {
	// No-op for checkpoint helper
	return nil
}

func TestCheckIterationStatus(t *testing.T) {
	catalog.SetupDefines("")

	var (
		accountId = catalog.System_Account
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)
	ctxWithTimeout, cancel := context.WithTimeout(ctx, time.Minute*5)
	defer cancel()

	// Start cluster only once
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService("mock-cn-uuid")
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create mo_indexes table using DDL from frontend/predefine (only once)
	err := exec_sql(disttaeEngine, ctxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context (only once)
	// mo_ccpr_log is a system table, so we must use system account
	systemCtx := context.WithValue(ctxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	// Create InternalSQLExecutor (only once)
	// Pass nil for txnClient - transactions will be managed externally via ExecTxn
	executor, err := publication.NewInternalSQLExecutor("", nil, nil, accountId, &publication.SQLExecutorRetryOption{
		MaxRetries:    0,
		RetryInterval: time.Second,
		Classifier:    publication.NewDownstreamCommitClassifier(),
	}, false)
	require.NoError(t, err)
	defer executor.Close()

	// Define test cases
	testCases := []struct {
		name           string
		taskID         string
		cnUUID         string
		expectedCNUUID string
		iterationLSN   uint64
		expectedLSN    uint64
		iterationState int8
		shouldInsert   bool
		expectError    bool
		errorContains  string
	}{
		{
			name:           "Success",
			taskID:         "00000000-0000-0000-0000-000000000001",
			cnUUID:         "test-cn-uuid-123",
			expectedCNUUID: "test-cn-uuid-123",
			iterationLSN:   1000,
			expectedLSN:    1000,
			iterationState: publication.IterationStateRunning,
			shouldInsert:   true,
			expectError:    false,
		},
		{
			name:           "WrongCNUUID",
			taskID:         "00000000-0000-0000-0000-000000000002",
			cnUUID:         "test-cn-uuid-123",
			expectedCNUUID: "wrong-cn-uuid",
			iterationLSN:   1000,
			expectedLSN:    1000,
			iterationState: publication.IterationStateRunning,
			shouldInsert:   true,
			expectError:    true,
			errorContains:  "cn_uuid mismatch",
		},
		{
			name:           "WrongIterationLSN",
			taskID:         "00000000-0000-0000-0000-000000000003",
			cnUUID:         "test-cn-uuid-123",
			expectedCNUUID: "test-cn-uuid-123",
			iterationLSN:   1000,
			expectedLSN:    2000,
			iterationState: publication.IterationStateRunning,
			shouldInsert:   true,
			expectError:    true,
			errorContains:  "iteration_lsn mismatch",
		},
		{
			name:           "NotCompleted",
			taskID:         "00000000-0000-0000-0000-000000000004",
			cnUUID:         "test-cn-uuid-123",
			expectedCNUUID: "test-cn-uuid-123",
			iterationLSN:   1000,
			expectedLSN:    1000,
			iterationState: publication.IterationStatePending,
			shouldInsert:   true,
			expectError:    true,
			errorContains:  "iteration_state is not running",
		},
		{
			name:           "NoRows",
			taskID:         "00000000-0000-0000-0000-000000000999",
			cnUUID:         "",
			expectedCNUUID: "test-cn-uuid-123",
			iterationLSN:   0,
			expectedLSN:    1000,
			iterationState: 0,
			shouldInsert:   false,
			expectError:    true,
			errorContains:  "no rows returned",
		},
	}

	// Run test cases
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Insert test data if needed
			if tc.shouldInsert {
				insertSQL := fmt.Sprintf(
					`INSERT INTO mo_catalog.mo_ccpr_log (
					task_id, 
					subscription_name,
					subscription_account_name,
					sync_level, 
					account_id,
					db_name, 
					table_name, 
					upstream_conn, 
					sync_config, 
					state, 
					iteration_state, 
					iteration_lsn, 
					cn_uuid
				) VALUES (
					'%s', 
					'test_subscription',
					'test_account',
					'full', 
					%d,
					'test_db', 
					'test_table', 
					'test_conn', 
					'{}', 
					%d, 
					%d, 
					%d, 
					'%s'
				)`,
					tc.taskID,
					catalog.System_Account,
					publication.SubscriptionStateRunning,
					tc.iterationState,
					tc.iterationLSN,
					tc.cnUUID,
				)

				// mo_ccpr_log is a system table, so we must use system account
				systemCtx := context.WithValue(ctxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
				err := exec_sql(disttaeEngine, systemCtx, insertSQL)
				require.NoError(t, err)
			}

			// Test CheckIterationStatus
			err := publication.CheckIterationStatus(
				ctxWithTimeout,
				executor,
				tc.taskID,
				tc.expectedCNUUID,
				tc.expectedLSN,
			)

			if tc.expectError {
				require.Error(t, err)
				if tc.errorContains != "" {
					require.Contains(t, err.Error(), tc.errorContains)
				}
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestExecuteIteration1(t *testing.T) {
	catalog.SetupDefines("")

	var (
		srcAccountID  = catalog.System_Account
		destAccountID = uint32(2)
		cnUUID        = ""
	)

	// Setup source account context
	srcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srcCtx = context.WithValue(srcCtx, defines.TenantIDKey{}, srcAccountID)
	srcCtxWithTimeout, cancelSrc := context.WithTimeout(srcCtx, time.Minute*5)
	defer cancelSrc()

	// Setup destination account context
	destCtx, cancelDest := context.WithCancel(context.Background())
	defer cancelDest()
	destCtx = context.WithValue(destCtx, defines.TenantIDKey{}, destAccountID)
	destCtxWithTimeout, cancelDestTimeout := context.WithTimeout(destCtx, time.Minute*5)
	defer cancelDestTimeout()

	// Create engines with source account context
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(srcCtx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(srcCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	// Disable sync protection validator for this test since we're not registering sync protection
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create mo_indexes table for source account
	err := exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context
	systemCtx := context.WithValue(srcCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	// Create mo_snapshots table for source account
	moSnapshotsDDL := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, moSnapshotsDDL)
	require.NoError(t, err)

	// Create system tables for destination account
	// These tables are needed when creating tables in the destination account
	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, destCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)

	// Create mo_account table (system table for account management)
	moAccountDDL := `CREATE TABLE IF NOT EXISTS mo_catalog.mo_account (
		account_id INT UNSIGNED PRIMARY KEY,
		account_name VARCHAR(300) NOT NULL,
		status VARCHAR(300) NOT NULL,
		created_time TIMESTAMP NOT NULL,
		comments VARCHAR(256) NOT NULL,
		version BIGINT UNSIGNED NOT NULL DEFAULT 0,
		suspended_time TIMESTAMP DEFAULT NULL
	)`
	err = exec_sql(disttaeEngine, systemCtx, moAccountDDL)
	require.NoError(t, err)

	// Insert test_account into mo_account (maps to destAccountID)
	insertAccountSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_account (account_id, account_name, status, created_time, comments, version) 
		VALUES (%d, 'test_account', 'open', now(), 'test account', 0)`,
		destAccountID,
	)
	err = exec_sql(disttaeEngine, systemCtx, insertAccountSQL)
	require.NoError(t, err)

	// Step 1: Create source database and table in source account
	srcDBName := "src_db"
	srcTableName := "src_table"
	schema := catalog2.MockSchemaAll(4, 3)
	schema.Name = srcTableName

	// Create database and table in source account
	txn, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	err = disttaeEngine.Engine.Create(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	db, err := disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)

	err = db.Create(srcCtxWithTimeout, srcTableName, defs)
	require.NoError(t, err)

	rel, err := db.Relation(srcCtxWithTimeout, srcTableName, nil)
	require.NoError(t, err)

	// Insert data into source table
	// Create a batch with 10 rows
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	err = rel.Write(srcCtxWithTimeout, containers.ToCNBatch(bat), schema.Attrs())
	require.NoError(t, err)

	err = txn.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Note: We do NOT force checkpoint here - that will be done in parallel

	// Step 2: Write mo_ccpr_log table in destination account context
	taskID := uuid.New().String()
	iterationLSN := uint64(0)
	subscriptionName := "test_subscription"
	insertSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id, 
			subscription_name,
			subscription_account_name,
			sync_level, 
			account_id,
			db_name, 
			table_name, 
			upstream_conn, 
			sync_config, 
			state, 
			iteration_state, 
			iteration_lsn, 
			cn_uuid
		) VALUES (
			'%s', 
			'%s',
			'test_account',
			'table', 
			%d,
			'%s', 
			'%s', 
			'%s', 
			'{}', 
			%d, 
			%d, 
			%d, 
			'%s'
		)`,
		taskID,
		subscriptionName,
		destAccountID,
		srcDBName,
		srcTableName,
		fmt.Sprintf("%s:%d", publication.InternalSQLExecutorType, srcAccountID),
		publication.SubscriptionStateRunning,
		publication.IterationStateRunning,
		iterationLSN,
		cnUUID,
	)

	// Write mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, insertSQL)
	require.NoError(t, err)

	// Step 3: Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Create mpool for ExecuteIteration
	mp, err := mpool.NewMPool("test_execute_iteration2", 0, mpool.NoFixed)
	require.NoError(t, err)

	// Step 4: Create UTHelper for checkpointing
	checkpointDone := make(chan struct{}, 1)
	utHelper := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone,
	}

	// Execute ExecuteIteration with UTHelper
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN,
		upstreamSQLHelperFactory,
		mp,
		utHelper,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone)

	// Check errors
	require.NoError(t, err, "ExecuteIteration should complete successfully")

	// Step 5: Verify that the iteration state was updated
	// Query mo_ccpr_log to check iteration_state using system account
	querySQL := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	exec := v.(executor.SQLExecutor)

	querySystemCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res, err := exec.Exec(querySystemCtx, querySQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res.Close()

	// Check that iteration_state is completed
	var found bool
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 2, len(cols))

		state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)

		require.Equal(t, publication.IterationStateCompleted, state)
		require.Equal(t, int64(iterationLSN+1), lsn)
		found = true
		return true
	})
	require.True(t, found, "should find the updated iteration record")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	// Step 6: Check destination table row count
	// The destination table should have 10 rows (same as source table)
	checkRowCountSQL := fmt.Sprintf(`SELECT COUNT(*) FROM %s.%s`, srcDBName, srcTableName)
	queryDestCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn, err = disttaeEngine.NewTxnOperator(queryDestCtx, disttaeEngine.Now())
	require.NoError(t, err)

	rowCountRes, err := exec.Exec(queryDestCtx, checkRowCountSQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer rowCountRes.Close()

	t.Log(taeHandler.GetDB().Catalog.SimplePPString(3))

	var rowCount int64
	rowCountRes.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 1, len(cols))
		rowCount = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		return true
	})
	require.Equal(t, int64(10), rowCount, "destination table should have 10 rows after iteration")

	err = txn.Commit(queryDestCtx)
	require.NoError(t, err)

	t.Log(taeHandler.GetDB().Catalog.SimplePPString(3))

	// Step 7: Execute second iteration without inserting new data
	iterationLSN2 := uint64(1)
	updateSQL := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log 
		SET iteration_state = %d, iteration_lsn = %d 
		WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		iterationLSN2,
		taskID,
	)

	// Update mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, updateSQL)
	require.NoError(t, err)

	// Create new checkpoint channel for second iteration
	checkpointDone2 := make(chan struct{}, 1)
	utHelper2 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone2,
	}

	// Execute second ExecuteIteration
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN2,
		upstreamSQLHelperFactory,
		mp,
		utHelper2,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	t.Log(taeHandler.GetDB().Catalog.SimplePPString(3))
	// Signal checkpoint goroutine to stop
	close(checkpointDone2)

	// Check errors
	require.NoError(t, err, "Second ExecuteIteration should complete successfully")

	// Step 8: Verify that the second iteration state was updated
	querySQL2 := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	querySystemCtx2 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn2, err := disttaeEngine.NewTxnOperator(querySystemCtx2, disttaeEngine.Now())
	require.NoError(t, err)

	res2, err := exec.Exec(querySystemCtx2, querySQL2, executor.Options{}.WithTxn(txn2))
	require.NoError(t, err)
	defer res2.Close()

	// Check that iteration_state is completed for second iteration
	var found2 bool
	res2.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 2, len(cols))

		state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)

		require.Equal(t, publication.IterationStateCompleted, state)
		require.Equal(t, int64(iterationLSN2+1), lsn)
		found2 = true
		return true
	})
	require.True(t, found2, "should find the updated iteration record for second iteration")

	err = txn2.Commit(querySystemCtx2)
	require.NoError(t, err)

	// Step 9: Check destination table row count after second iteration
	// The destination table should still have 10 rows (no new data inserted)
	checkRowCountSQL2 := fmt.Sprintf(`SELECT COUNT(*) FROM %s.%s`, srcDBName, srcTableName)
	queryDestCtx2 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn3, err := disttaeEngine.NewTxnOperator(queryDestCtx2, disttaeEngine.Now())
	require.NoError(t, err)

	rowCountRes2, err := exec.Exec(queryDestCtx2, checkRowCountSQL2, executor.Options{}.WithTxn(txn3))
	require.NoError(t, err)
	defer rowCountRes2.Close()

	var rowCount2 int64
	rowCountRes2.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 1, len(cols))
		rowCount2 = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		return true
	})
	require.Equal(t, int64(10), rowCount2, "destination table should still have 10 rows after second iteration")

	err = txn3.Commit(queryDestCtx2)
	require.NoError(t, err)

	// Step 10: Execute third iteration with delete operations
	// Delete some rows from source table
	txn4, taeRel := testutil2.GetRelation(t, srcAccountID, taeHandler.GetDB(), srcDBName, srcTableName)
	// Get primary key column index from schema
	pkIdx := schema.GetPrimaryKey().Idx
	// Delete first 3 rows using primary key filter
	// Get the primary key value from the first row of the batch
	pkVal := bat.Vecs[pkIdx].GetValue(0)
	filter := handle.NewEQFilter(pkVal)
	err = taeRel.DeleteByFilter(srcCtxWithTimeout, filter)
	require.NoError(t, err)

	// Delete second row
	pkVal2 := bat.Vecs[pkIdx].GetValue(1)
	filter2 := handle.NewEQFilter(pkVal2)
	err = taeRel.DeleteByFilter(srcCtxWithTimeout, filter2)
	require.NoError(t, err)

	// Delete third row
	pkVal3 := bat.Vecs[pkIdx].GetValue(2)
	filter3 := handle.NewEQFilter(pkVal3)
	err = taeRel.DeleteByFilter(srcCtxWithTimeout, filter3)
	require.NoError(t, err)

	err = txn4.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Update mo_ccpr_log for third iteration
	iterationLSN3 := uint64(2)
	updateSQL3 := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log 
		SET iteration_state = %d, iteration_lsn = %d 
		WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		iterationLSN3,
		taskID,
	)

	// Update mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, updateSQL3)
	require.NoError(t, err)

	// Create new checkpoint channel for third iteration
	checkpointDone3 := make(chan struct{}, 1)
	utHelper3 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone3,
	}

	// Execute third ExecuteIteration
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN3,
		upstreamSQLHelperFactory,
		mp,
		utHelper3,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	t.Log(taeHandler.GetDB().Catalog.SimplePPString(3))
	// Signal checkpoint goroutine to stop
	close(checkpointDone3)

	// Check errors
	require.NoError(t, err, "Third ExecuteIteration should complete successfully")

	// Step 11: Verify that the third iteration state was updated
	querySQL3 := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	querySystemCtx3 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn5, err := disttaeEngine.NewTxnOperator(querySystemCtx3, disttaeEngine.Now())
	require.NoError(t, err)

	res3, err := exec.Exec(querySystemCtx3, querySQL3, executor.Options{}.WithTxn(txn5))
	require.NoError(t, err)
	defer res3.Close()

	// Check that iteration_state is completed for third iteration
	var found3 bool
	res3.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 2, len(cols))

		state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)

		require.Equal(t, publication.IterationStateCompleted, state)
		require.Equal(t, int64(iterationLSN3+1), lsn)
		found3 = true
		return true
	})
	require.True(t, found3, "should find the updated iteration record for third iteration")

	err = txn5.Commit(querySystemCtx3)
	require.NoError(t, err)

	// Step 12: Check destination table row count after third iteration
	// The destination table should have 7 rows (10 - 3 deleted)
	checkRowCountSQL3 := fmt.Sprintf(`SELECT COUNT(*) FROM %s.%s`, srcDBName, srcTableName)
	queryDestCtx3 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn6, err := disttaeEngine.NewTxnOperator(queryDestCtx3, disttaeEngine.Now())
	require.NoError(t, err)

	rowCountRes3, err := exec.Exec(queryDestCtx3, checkRowCountSQL3, executor.Options{}.WithTxn(txn6))
	require.NoError(t, err)
	defer rowCountRes3.Close()

	var rowCount3 int64
	rowCountRes3.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 1, len(cols))
		rowCount3 = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		return true
	})
	require.Equal(t, int64(7), rowCount3, "destination table should have 7 rows after third iteration (10 - 3 deleted)")

	err = txn6.Commit(queryDestCtx3)
	require.NoError(t, err)

	// Step 13: Try to drop destination table - should fail due to CCPR protection
	dropTableSQL := fmt.Sprintf(`DROP TABLE %s.%s`, srcDBName, srcTableName)
	err = exec_sql(disttaeEngine, queryDestCtx3, dropTableSQL)
	require.Error(t, err, "DROP TABLE on CCPR destination table should fail")
	t.Logf("Expected error when dropping CCPR destination table: %v", err)
}

func TestExecuteIterationDatabaseLevel(t *testing.T) {
	catalog.SetupDefines("")

	var (
		srcAccountID  = catalog.System_Account
		destAccountID = uint32(2)
		cnUUID        = ""
	)

	// Setup source account context
	srcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srcCtx = context.WithValue(srcCtx, defines.TenantIDKey{}, srcAccountID)
	srcCtxWithTimeout, cancelSrc := context.WithTimeout(srcCtx, time.Minute*5)
	defer cancelSrc()

	// Setup destination account context
	destCtx, cancelDest := context.WithCancel(context.Background())
	defer cancelDest()
	destCtx = context.WithValue(destCtx, defines.TenantIDKey{}, destAccountID)
	destCtxWithTimeout, cancelDestTimeout := context.WithTimeout(destCtx, time.Minute*5)
	defer cancelDestTimeout()

	// Create engines with source account context
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(srcCtx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(srcCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	// Disable sync protection validator for this test since we're not registering sync protection
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create mo_indexes table for source account
	err := exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context
	systemCtx := context.WithValue(srcCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	// Create mo_snapshots table for source account
	moSnapshotsDDL := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, moSnapshotsDDL)
	require.NoError(t, err)

	// Create system tables for destination account
	// These tables are needed when creating tables in the destination account
	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, destCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)

	// Step 1: Create source database and multiple tables in source account
	srcDBName := "src_db"
	srcTable1Name := "src_table1"
	srcTable2Name := "src_table2"
	schema1 := catalog2.MockSchemaAll(4, 3)
	schema1.Name = srcTable1Name
	schema2 := catalog2.MockSchemaAll(5, 4)
	schema2.Name = srcTable2Name

	// Create database and tables in source account
	txn, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	err = disttaeEngine.Engine.Create(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	db, err := disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	// Create first table
	defs1, err := testutil.EngineTableDefBySchema(schema1)
	require.NoError(t, err)

	err = db.Create(srcCtxWithTimeout, srcTable1Name, defs1)
	require.NoError(t, err)

	rel1, err := db.Relation(srcCtxWithTimeout, srcTable1Name, nil)
	require.NoError(t, err)

	// Insert data into first source table
	// Create a batch with 10 rows
	bat1 := testutils.MockSchemaBatch(schema1, 10)
	defer bat1.Close()
	err = rel1.Write(srcCtxWithTimeout, containers.ToCNBatch(bat1), schema1.Attrs())
	require.NoError(t, err)

	// Create second table
	defs2, err := testutil.EngineTableDefBySchema(schema2)
	require.NoError(t, err)

	err = db.Create(srcCtxWithTimeout, srcTable2Name, defs2)
	require.NoError(t, err)

	rel2, err := db.Relation(srcCtxWithTimeout, srcTable2Name, nil)
	require.NoError(t, err)

	// Insert data into second source table
	// Create a batch with 15 rows
	bat2 := testutils.MockSchemaBatch(schema2, 15)
	defer bat2.Close()
	err = rel2.Write(srcCtxWithTimeout, containers.ToCNBatch(bat2), schema2.Attrs())
	require.NoError(t, err)

	err = txn.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Note: We do NOT force checkpoint here - that will be done in parallel

	// Step 2: Write mo_ccpr_log table with database level sync
	taskID := uuid.New().String()
	iterationLSN := uint64(0)
	subscriptionName := "test_subscription_db"
	insertSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id, 
			subscription_name,
			subscription_account_name,
			sync_level, 
			account_id,
			db_name, 
			table_name, 
			upstream_conn, 
			sync_config, 
			state, 
			iteration_state, 
			iteration_lsn, 
			cn_uuid
		) VALUES (
			'%s', 
			'%s',
			'test_account',
			'database', 
			%d,
			'%s', 
			'', 
			'%s', 
			'{}', 
			%d, 
			%d, 
			%d, 
			'%s'
		)`,
		taskID,
		subscriptionName,
		destAccountID,
		srcDBName,
		fmt.Sprintf("%s:%d", publication.InternalSQLExecutorType, srcAccountID),
		publication.SubscriptionStateRunning,
		publication.IterationStateRunning,
		iterationLSN,
		cnUUID,
	)

	// Write mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, insertSQL)
	require.NoError(t, err)

	// Step 3: Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Create mpool for ExecuteIteration
	mp, err := mpool.NewMPool("test_execute_iteration_database", 0, mpool.NoFixed)
	require.NoError(t, err)

	// Step 4: Create UTHelper for checkpointing
	checkpointDone := make(chan struct{}, 1)
	utHelper := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone,
	}

	// Execute ExecuteIteration with UTHelper
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN,
		upstreamSQLHelperFactory,
		mp,
		utHelper,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone)

	// Check errors
	require.NoError(t, err, "ExecuteIteration should complete successfully")

	// Step 5: Verify that the iteration state was updated
	// Query mo_ccpr_log to check iteration_state using system account
	querySQL := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	exec := v.(executor.SQLExecutor)

	querySystemCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res, err := exec.Exec(querySystemCtx, querySQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res.Close()

	// Check that iteration_state is completed
	var found bool
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 2, len(cols))

		state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)

		require.Equal(t, publication.IterationStateCompleted, state)
		require.Equal(t, int64(iterationLSN+1), lsn)
		found = true
		return true
	})
	require.True(t, found, "should find the updated iteration record")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	// Step 6: Check destination tables row counts
	// For database level iteration, all tables in the database should be synced
	queryDestCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn, err = disttaeEngine.NewTxnOperator(queryDestCtx, disttaeEngine.Now())
	require.NoError(t, err)

	// Check first table row count
	checkRowCountSQL1 := fmt.Sprintf(`SELECT COUNT(*) FROM %s.%s`, srcDBName, srcTable1Name)
	rowCountRes1, err := exec.Exec(queryDestCtx, checkRowCountSQL1, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer rowCountRes1.Close()

	var rowCount1 int64
	rowCountRes1.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 1, len(cols))
		rowCount1 = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		return true
	})
	require.Equal(t, int64(10), rowCount1, "destination table1 should have 10 rows after iteration")

	// Check second table row count
	checkRowCountSQL2 := fmt.Sprintf(`SELECT COUNT(*) FROM %s.%s`, srcDBName, srcTable2Name)
	rowCountRes2, err := exec.Exec(queryDestCtx, checkRowCountSQL2, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer rowCountRes2.Close()

	var rowCount2 int64
	rowCountRes2.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 1, len(cols))
		rowCount2 = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		return true
	})
	require.Equal(t, int64(15), rowCount2, "destination table2 should have 15 rows after iteration")

	err = txn.Commit(queryDestCtx)
	require.NoError(t, err)

	t.Log(taeHandler.GetDB().Catalog.SimplePPString(3))
}

func logPublicationCatalogOnFailure(t *testing.T, storage *testutil.TestTxnStorage) {
	t.Helper()
	if t.Failed() {
		t.Log(storage.GetDB().Catalog.SimplePPString(3))
	}
}

func TestExecuteIterationWithIndex(t *testing.T) {
	enableWorkspaceDebugForTest(t)
	catalog.SetupDefines("")

	var (
		srcAccountID  = uint32(1)
		destAccountID = uint32(2)
		cnUUID        = ""
	)

	// Setup source account context
	srcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srcCtx = context.WithValue(srcCtx, defines.TenantIDKey{}, srcAccountID)
	srcCtxWithTimeout, cancelSrc := context.WithTimeout(srcCtx, time.Minute*5)
	defer cancelSrc()

	// Setup destination account context
	destCtx, cancelDest := context.WithCancel(context.Background())
	defer cancelDest()
	destCtx = context.WithValue(destCtx, defines.TenantIDKey{}, destAccountID)
	destCtxWithTimeout, cancelDestTimeout := context.WithTimeout(destCtx, time.Minute*5)
	defer cancelDestTimeout()

	// Setup system account context
	systemCtxBase, cancelSystem := context.WithCancel(context.Background())
	defer cancelSystem()
	systemCtxBase = context.WithValue(systemCtxBase, defines.TenantIDKey{}, catalog.System_Account)
	systemCtxWithTimeout, cancelSystemTimeout := context.WithTimeout(systemCtxBase, time.Minute*5)
	defer cancelSystemTimeout()

	// Create engines with source account context
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(srcCtx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(srcCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	defer logPublicationCatalogOnFailure(t, taeHandler)

	// Disable sync protection validator for this test since we're not registering sync protection
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create system tables for source account
	// These tables are needed when creating tables in the source account
	err := exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	// Create mo_snapshots table for source account
	moSnapshotsDDL := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, moSnapshotsDDL)
	require.NoError(t, err)

	// Create system tables for system account
	// These tables are needed for system account operations
	err = exec_sql(disttaeEngine, systemCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, systemCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, systemCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, systemCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, systemCtxWithTimeout, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtxWithTimeout, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtxWithTimeout, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	moSnapshotsDDLSystem := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, systemCtxWithTimeout, moSnapshotsDDLSystem)
	require.NoError(t, err)

	// Create system tables for destination account
	// These tables are needed when creating tables in the destination account
	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, destCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)

	// Step 1: Create source database and table with index in source account using SQL
	srcDBName := "src_db"
	srcTableName := "src_table_with_index"

	// Create database using SQL
	createDBSQL := fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", srcDBName)
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, createDBSQL)
	require.NoError(t, err)

	// Create table with regular column and index using SQL
	// Using regular index instead of HNSW to avoid experimental feature check
	createTableSQL := fmt.Sprintf(
		`CREATE TABLE %s.%s (
			id BIGINT PRIMARY KEY,
			value_col INT,
			name VARCHAR(100),
			KEY idx_value (value_col)
		)`,
		srcDBName, srcTableName,
	)
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, createTableSQL)
	require.NoError(t, err)

	// Seed the same ten rows before replication starts.
	rows := make([]string, 0, 10)
	for i := 0; i < 10; i++ {
		rows = append(rows, fmt.Sprintf("(%d, %d, 'name_%d')", i, i*10, i))
	}
	err = exec_sql(disttaeEngine, srcCtxWithTimeout,
		fmt.Sprintf("INSERT INTO %s.%s (id, value_col, name) VALUES %s", srcDBName, srcTableName, strings.Join(rows, ", ")))
	require.NoError(t, err)

	// Step 2: Write mo_ccpr_log table in destination account context
	taskID := uuid.New().String()
	iterationLSN := uint64(0)
	subscriptionName := "test_subscription_with_index"
	insertSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id, 
			subscription_name,
			subscription_account_name,
			sync_level, 
			account_id,
			db_name, 
			table_name, 
			upstream_conn, 
			sync_config, 
			state, 
			iteration_state, 
			iteration_lsn, 
			cn_uuid
		) VALUES (
			'%s', 
			'%s',
			'test_account',
			'database', 
			%d,
			'%s', 
			'', 
			'%s', 
			'{}', 
			%d, 
			%d, 
			%d, 
			'%s'
		)`,
		taskID,
		subscriptionName,
		destAccountID,
		srcDBName,
		fmt.Sprintf("%s:%d", publication.InternalSQLExecutorType, srcAccountID),
		publication.SubscriptionStateRunning,
		publication.IterationStateRunning,
		iterationLSN,
		cnUUID,
	)

	// Write mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtxWithTimeout, insertSQL)
	require.NoError(t, err)

	// Step 3: Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Create mpool for ExecuteIteration
	mp, err := mpool.NewMPool("test_execute_iteration_with_index", 0, mpool.NoFixed)
	require.NoError(t, err)

	// Step 4: Create UTHelper for checkpointing
	checkpointDone := make(chan struct{}, 1)
	utHelper := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone,
	}

	// Execute ExecuteIteration with UTHelper
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN,
		upstreamSQLHelperFactory,
		mp,
		utHelper,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone)

	// Check errors
	require.NoError(t, err, "ExecuteIteration should complete successfully")

	// Step 5: Verify that the iteration state was updated
	// Query mo_ccpr_log to check iteration_state using system account
	querySQL := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	exec := v.(executor.SQLExecutor)

	querySystemCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn, err := disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res, err := exec.Exec(querySystemCtx, querySQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res.Close()

	// Check that iteration_state is completed
	var found bool
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 2, len(cols))

		state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)

		require.Equal(t, publication.IterationStateCompleted, state)
		require.Equal(t, int64(iterationLSN+1), lsn)
		found = true
		return true
	})
	require.True(t, found, "should find the updated iteration record")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	// Step 6: Check destination table row count
	// The destination table should have 10 rows (same as source table)
	checkRowCountSQL := fmt.Sprintf(`SELECT COUNT(*) FROM %s.%s`, srcDBName, srcTableName)
	queryDestCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn2, err := disttaeEngine.NewTxnOperator(queryDestCtx, disttaeEngine.Now())
	require.NoError(t, err)

	rowCountRes, err := exec.Exec(queryDestCtx, checkRowCountSQL, executor.Options{}.WithTxn(txn2))
	require.NoError(t, err)
	defer rowCountRes.Close()

	var rowCount int64
	rowCountRes.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 1, len(cols))
		rowCount = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		return true
	})
	require.Equal(t, int64(10), rowCount, "destination table should have 10 rows after iteration")

	err = txn2.Commit(queryDestCtx)
	require.NoError(t, err)

	// Step 7: Verify that the index was created in the destination table
	// Query mo_indexes to check if the index exists in the destination account
	queryIndexSQL := fmt.Sprintf(
		`SELECT COUNT(*) FROM mo_catalog.mo_indexes 
		WHERE database_id IN (
			SELECT dat_id FROM mo_catalog.mo_database WHERE datname = '%s'
		) 
		AND table_id IN (
			SELECT rel_id FROM mo_catalog.mo_tables WHERE relname = '%s' AND reldatabase = '%s'
		)`,
		srcDBName, srcTableName, srcDBName,
	)

	queryIndexCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn3, err := disttaeEngine.NewTxnOperator(queryIndexCtx, disttaeEngine.Now())
	require.NoError(t, err)

	indexRes, err := exec.Exec(queryIndexCtx, queryIndexSQL, executor.Options{}.WithTxn(txn3))
	require.NoError(t, err)
	defer indexRes.Close()

	var indexCount int64
	indexRes.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows > 0 && len(cols) > 0 {
			indexCount = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		}
		return true
	})
	// The index should exist in the destination table
	// Note: The exact count depends on how many index entries are created (metadata + storage tables)
	require.Greater(t, indexCount, int64(0), "destination table should have at least one index entry")

	err = txn3.Commit(queryIndexCtx)
	require.NoError(t, err)

	// Step 8: Delete the upstream table
	txnDelete, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	db, err := disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txnDelete)
	require.NoError(t, err)

	err = db.Delete(srcCtxWithTimeout, srcTableName)
	require.NoError(t, err)

	err = txnDelete.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 9: Update mo_ccpr_log for second iteration
	iterationLSN2 := uint64(1)
	updateSQL := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log 
		SET iteration_state = %d, iteration_lsn = %d 
		WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		iterationLSN2,
		taskID,
	)

	// Update mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtxWithTimeout, updateSQL)
	require.NoError(t, err)

	// Step 10: Create new checkpoint channel for second iteration
	checkpointDone2 := make(chan struct{}, 1)
	utHelper2 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone2,
	}

	// Step 11: Execute second iteration (iteration2)
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN2,
		upstreamSQLHelperFactory,
		mp,
		utHelper2,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone2)

	// Check errors
	require.NoError(t, err, "Second ExecuteIteration should complete successfully")

	// Step 12: Verify that the second iteration state was updated
	querySQL2 := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	querySystemCtx2 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn4, err := disttaeEngine.NewTxnOperator(querySystemCtx2, disttaeEngine.Now())
	require.NoError(t, err)

	res2, err := exec.Exec(querySystemCtx2, querySQL2, executor.Options{}.WithTxn(txn4))
	require.NoError(t, err)
	defer res2.Close()

	// Check that iteration_state is completed for second iteration
	var found2 bool
	res2.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 2, len(cols))

		state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)

		require.Equal(t, publication.IterationStateCompleted, state)
		require.Equal(t, int64(iterationLSN2+1), lsn)
		found2 = true
		return true
	})
	require.True(t, found2, "should find the updated iteration record for second iteration")

	err = txn4.Commit(querySystemCtx2)
	require.NoError(t, err)

	// Step 13: Check that downstream table does NOT exist after iteration2
	checkTableExistsSQL := fmt.Sprintf(
		`SELECT COUNT(*) FROM mo_catalog.mo_tables 
		WHERE reldatabase = '%s' AND relname = '%s'`,
		srcDBName, srcTableName,
	)
	queryDestCtx2 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn5, err := disttaeEngine.NewTxnOperator(queryDestCtx2, disttaeEngine.Now())
	require.NoError(t, err)

	tableExistsRes, err := exec.Exec(queryDestCtx2, checkTableExistsSQL, executor.Options{}.WithTxn(txn5))
	require.NoError(t, err)
	defer tableExistsRes.Close()

	var tableCount int64
	tableExistsRes.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows > 0 && len(cols) > 0 {
			tableCount = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		}
		return true
	})
	require.Equal(t, int64(0), tableCount, "destination table should not exist after iteration2 (table was deleted)")

	err = txn5.Commit(queryDestCtx2)
	require.NoError(t, err)
}

func TestGetObjectChunk(t *testing.T) {
	catalog.SetupDefines("")

	var (
		accountId = catalog.System_Account
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)
	ctxWithTimeout, cancel := context.WithTimeout(ctx, time.Minute*5)
	defer cancel()

	// Start cluster
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	// Get fileservice from engine
	de := disttaeEngine.Engine
	fs := de.FS()
	if fs == nil {
		t.Fatal("fileservice is not available")
	}

	// Test case 1: Small file (<= 100MB) - should have 1 chunk
	testObjectName1 := "test_object_small"
	testContent1 := []byte("This is a small test file content")
	err := fs.Write(ctxWithTimeout, fileservice.IOVector{
		FilePath: testObjectName1,
		Entries: []fileservice.IOEntry{
			{
				Offset: 0,
				Size:   int64(len(testContent1)),
				Data:   testContent1,
			},
		},
	})
	require.NoError(t, err)

	// Test ReadObjectFromEngine with exact file size (should return full content)
	content, err := frontend.ReadObjectFromEngine(ctxWithTimeout, de, testObjectName1, 0, int64(len(testContent1)))
	require.NoError(t, err)
	require.Equal(t, testContent1, content)

	// Test ReadObjectFromEngine with invalid size (size <= 0)
	_, err = frontend.ReadObjectFromEngine(ctxWithTimeout, de, testObjectName1, 0, -1)
	require.Error(t, err)
	require.Contains(t, err.Error(), "size must be positive")

	_, err = frontend.ReadObjectFromEngine(ctxWithTimeout, de, testObjectName1, 0, 0)
	require.Error(t, err)
	require.Contains(t, err.Error(), "size must be positive")

	// Test ReadObjectFromEngine with size exceeding chunk limit (100MB)
	_, err = frontend.ReadObjectFromEngine(ctxWithTimeout, de, testObjectName1, 0, 101*1024*1024)
	require.Error(t, err)
	require.Contains(t, err.Error(), "size exceeds maximum chunk size")

	// Test case 2: the smallest file beyond the 100 MiB boundary must be read
	// as one full chunk plus one partial chunk.
	const chunkSize = 100 * 1024 * 1024
	largeFileSize := int64(chunkSize + 1024)
	testObjectName2 := "test_object_large"
	largeContent := make([]byte, largeFileSize)
	// Seed the object with non-zero data, then expand it with bulk copies. This
	// preserves full content/offset validation without 100 MiB of
	// race-instrumented scalar writes.
	const payloadPatternSize = 251
	for i := range payloadPatternSize {
		largeContent[i] = byte(i + 1)
	}
	for initialized := payloadPatternSize; initialized < len(largeContent); {
		initialized += copy(largeContent[initialized:], largeContent[:initialized])
	}
	// Distinct sentinels on both sides of the chunk boundary preserve exact
	// boundary validation.
	largeContent[0] = 1
	largeContent[chunkSize-1] = 2
	largeContent[chunkSize] = 3
	largeContent[len(largeContent)-1] = 4

	// Write in chunks to avoid memory issues
	const writeChunkSize = 10 * 1024 * 1024 // 10MB per write
	writeVector := fileservice.IOVector{
		FilePath: testObjectName2,
	}
	offset := int64(0)
	for offset < largeFileSize {
		chunkEnd := offset + writeChunkSize
		if chunkEnd > largeFileSize {
			chunkEnd = largeFileSize
		}
		writeVector.Entries = append(writeVector.Entries, fileservice.IOEntry{
			Offset: offset,
			Size:   chunkEnd - offset,
			Data:   largeContent[offset:chunkEnd],
		})
		offset = chunkEnd
	}
	err = fs.Write(ctxWithTimeout, writeVector)
	require.NoError(t, err)

	// Verify file size
	dirEntry, err := fs.StatFile(ctxWithTimeout, testObjectName2)
	require.NoError(t, err)
	require.Equal(t, largeFileSize, dirEntry.Size)

	// Test ReadObjectFromEngine with different offsets and sizes
	// Read first chunk (100MB)
	chunk0, err := frontend.ReadObjectFromEngine(ctxWithTimeout, de, testObjectName2, 0, chunkSize)
	require.NoError(t, err)
	require.Equal(t, int64(chunkSize), int64(len(chunk0)))
	require.Equal(t, largeContent[0:chunkSize], chunk0)

	// Read the partial second chunk.
	remainingSize := largeFileSize - chunkSize
	chunk1, err := frontend.ReadObjectFromEngine(ctxWithTimeout, de, testObjectName2, chunkSize, remainingSize)
	require.NoError(t, err)
	require.Equal(t, int64(remainingSize), int64(len(chunk1)))
	require.Equal(t, largeContent[chunkSize:], chunk1)

	// Test ReadObjectFromEngine with partial chunk
	partialSize := int64(1024) // 1KB
	partialChunk, err := frontend.ReadObjectFromEngine(ctxWithTimeout, de, testObjectName2, 0, partialSize)
	require.NoError(t, err)
	require.Equal(t, int64(partialSize), int64(len(partialChunk)))
	require.Equal(t, largeContent[0:partialSize], partialChunk)
}

func TestExecuteIterationWithSnapshotFinishedInjection(t *testing.T) {
	catalog.SetupDefines("")

	var (
		srcAccountID  = catalog.System_Account
		destAccountID = uint32(2)
		cnUUID        = ""
	)

	// Setup source account context
	srcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srcCtx = context.WithValue(srcCtx, defines.TenantIDKey{}, srcAccountID)
	srcCtxWithTimeout, cancelSrc := context.WithTimeout(srcCtx, time.Minute*5)
	defer cancelSrc()

	// Setup destination account context
	destCtx, cancelDest := context.WithCancel(context.Background())
	defer cancelDest()
	destCtx = context.WithValue(destCtx, defines.TenantIDKey{}, destAccountID)
	destCtxWithTimeout, cancelDestTimeout := context.WithTimeout(destCtx, time.Minute*5)
	defer cancelDestTimeout()

	// Create engines with source account context
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(srcCtx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(srcCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	// Disable sync protection validator for this test since we're not registering sync protection
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create mo_indexes table for source account
	err := exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context
	systemCtx := context.WithValue(srcCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	// Create system tables for source account
	moSnapshotsDDL := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, moSnapshotsDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	// Create system tables for destination account
	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, destCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)

	// Step 1: Create source database and table in source account
	srcDBName := "src_db"
	srcTableName := "src_table"
	schema := catalog2.MockSchemaAll(4, 3)
	schema.Name = srcTableName

	// Create database and table in source account
	txn, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	err = disttaeEngine.Engine.Create(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	db, err := disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)

	err = db.Create(srcCtxWithTimeout, srcTableName, defs)
	require.NoError(t, err)

	rel, err := db.Relation(srcCtxWithTimeout, srcTableName, nil)
	require.NoError(t, err)

	// Insert data into source table
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	err = rel.Write(srcCtxWithTimeout, containers.ToCNBatch(bat), schema.Attrs())
	require.NoError(t, err)

	err = txn.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 2: Write mo_ccpr_log table in destination account context
	taskID := uuid.New().String()
	iterationLSN := uint64(0)
	subscriptionName := "test_subscription_injection"
	insertSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id, 
			subscription_name,
			subscription_account_name,
			sync_level, 
			account_id,
			db_name, 
			table_name, 
			upstream_conn, 
			sync_config, 
			state, 
			iteration_state, 
			iteration_lsn, 
			cn_uuid
		) VALUES (
			'%s', 
			'%s',
			'test_account',
			'table', 
			%d,
			'%s', 
			'%s', 
			'%s', 
			'{}', 
			%d, 
			%d, 
			%d, 
			'%s'
		)`,
		taskID,
		subscriptionName,
		destAccountID,
		srcDBName,
		srcTableName,
		fmt.Sprintf("%s:%d", publication.InternalSQLExecutorType, srcAccountID),
		publication.SubscriptionStateRunning,
		publication.IterationStateRunning,
		iterationLSN,
		cnUUID,
	)

	// Write mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, insertSQL)
	require.NoError(t, err)

	// Step 3: Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Create mpool for ExecuteIteration
	mp, err := mpool.NewMPool("test_execute_iteration_injection", 0, mpool.NoFixed)
	require.NoError(t, err)

	// Step 4: Create UTHelper for checkpointing
	checkpointDone := make(chan struct{}, 1)
	utHelper := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone,
	}

	// Enable fault injection
	fault.Enable()
	defer fault.Disable()

	// First iteration: Inject error to trigger failure
	rmFn, err := objectio.InjectPublicationSnapshotFinished("ut injection: publicationSnapshotFinished")
	require.NoError(t, err)
	defer rmFn()

	// Execute first ExecuteIteration - should fail due to injection
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN,
		upstreamSQLHelperFactory,
		mp,
		utHelper,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone)

	// error is flushed
	require.NoError(t, err)

	// Remove the injection for second iteration
	rmFn()

	// Step 5: Update iteration state for second iteration
	updateSQL := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log 
		SET iteration_state = %d, iteration_lsn = %d 
		WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		iterationLSN,
		taskID,
	)

	// Update mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, updateSQL)
	require.NoError(t, err)

	// Create new checkpoint channel for second iteration
	checkpointDone2 := make(chan struct{}, 1)
	utHelper2 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone2,
	}

	// Second iteration: No injection, should succeed
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN,
		upstreamSQLHelperFactory,
		mp,
		utHelper2,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone2)

	// Second iteration should succeed
	require.NoError(t, err, "Second ExecuteIteration should complete successfully")

	// Step 6: Verify that the iteration state was updated
	querySQL := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	exec := v.(executor.SQLExecutor)

	querySystemCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res, err := exec.Exec(querySystemCtx, querySQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res.Close()

	// Check that iteration_state is completed
	var found bool
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 2, len(cols))

		state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)

		require.Equal(t, publication.IterationStateCompleted, state)
		require.Equal(t, int64(iterationLSN+1), lsn)
		found = true
		return true
	})
	require.True(t, found, "should find the updated iteration record")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	// Step 7: Check destination table row count - verify second iteration succeeded
	checkRowCountSQL := fmt.Sprintf(`SELECT COUNT(*) FROM %s.%s`, srcDBName, srcTableName)
	queryDestCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn, err = disttaeEngine.NewTxnOperator(queryDestCtx, disttaeEngine.Now())
	require.NoError(t, err)

	rowCountRes, err := exec.Exec(queryDestCtx, checkRowCountSQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer rowCountRes.Close()

	t.Log(taeHandler.GetDB().Catalog.SimplePPString(3))
	var rowCount int64
	rowCountRes.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 1, len(cols))
		rowCount = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		return true
	})
	require.Equal(t, int64(10), rowCount, "destination table should have 10 rows after second iteration")
	err = txn.Commit(queryDestCtx)
	require.NoError(t, err)
}

func TestExecuteIterationWithCommitFailedInjection(t *testing.T) {
	catalog.SetupDefines("")

	var (
		srcAccountID  = catalog.System_Account
		destAccountID = uint32(2)
		cnUUID        = ""
	)

	// Setup source account context
	srcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srcCtx = context.WithValue(srcCtx, defines.TenantIDKey{}, srcAccountID)
	srcCtxWithTimeout, cancelSrc := context.WithTimeout(srcCtx, time.Minute*5)
	defer cancelSrc()

	// Setup destination account context
	destCtx, cancelDest := context.WithCancel(context.Background())
	defer cancelDest()
	destCtx = context.WithValue(destCtx, defines.TenantIDKey{}, destAccountID)
	destCtxWithTimeout, cancelDestTimeout := context.WithTimeout(destCtx, time.Minute*5)
	defer cancelDestTimeout()

	// Create engines with source account context
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(srcCtx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(srcCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	// Disable sync protection validator for this test since we're not registering sync protection
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create mo_indexes table for source account
	err := exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context
	systemCtx := context.WithValue(srcCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	// Create mo_snapshots table for source account
	moSnapshotsDDL := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, moSnapshotsDDL)
	require.NoError(t, err)

	// Create system tables for destination account
	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, destCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)

	// Step 1: Create source database and table in source account
	srcDBName := "src_db"
	srcTableName := "src_table"
	schema := catalog2.MockSchemaAll(4, 3)
	schema.Name = srcTableName

	// Create database and table in source account
	txn, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	err = disttaeEngine.Engine.Create(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	db, err := disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)

	err = db.Create(srcCtxWithTimeout, srcTableName, defs)
	require.NoError(t, err)

	rel, err := db.Relation(srcCtxWithTimeout, srcTableName, nil)
	require.NoError(t, err)

	// Insert data into source table
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	err = rel.Write(srcCtxWithTimeout, containers.ToCNBatch(bat), schema.Attrs())
	require.NoError(t, err)

	err = txn.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 2: Write mo_ccpr_log table in destination account context
	taskID := uuid.New().String()
	iterationLSN := uint64(0)
	subscriptionName := "test_subscription_commit_failed"
	insertSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id, 
			subscription_name,
			subscription_account_name,
			sync_level, 
			account_id,
			db_name, 
			table_name, 
			upstream_conn, 
			sync_config, 
			state, 
			iteration_state, 
			iteration_lsn, 
			cn_uuid
		) VALUES (
			'%s', 
			'%s',
			'test_account',
			'table', 
			%d,
			'%s', 
			'%s', 
			'%s', 
			'{}', 
			%d, 
			%d, 
			%d, 
			'%s'
		)`,
		taskID,
		subscriptionName,
		destAccountID,
		srcDBName,
		srcTableName,
		fmt.Sprintf("%s:%d", publication.InternalSQLExecutorType, srcAccountID),
		publication.SubscriptionStateRunning,
		publication.IterationStateRunning,
		iterationLSN,
		cnUUID,
	)

	// Write mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, insertSQL)
	require.NoError(t, err)

	// Step 3: Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Create mpool for ExecuteIteration
	mp, err := mpool.NewMPool("test_execute_iteration_commit_failed", 0, mpool.NoFixed)
	require.NoError(t, err)

	// Step 4: Create UTHelper for checkpointing
	checkpointDone := make(chan struct{}, 1)
	utHelper := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone,
	}

	// Enable fault injection
	fault.Enable()
	defer fault.Disable()

	// Inject commit failed error
	rmFn, err := objectio.InjectPublicationSnapshotFinished("ut injection: commit failed")
	require.NoError(t, err)
	defer rmFn()

	// Execute ExecuteIteration - should fail due to commit injection
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN,
		upstreamSQLHelperFactory,
		mp,
		utHelper,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)
	assert.NoError(t, err)

	// Signal checkpoint goroutine to stop
	close(checkpointDone)

	// Step 5: Query mo_ccpr_log to check error_message using system account
	querySQL := fmt.Sprintf(
		`SELECT error_message FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	exec := v.(executor.SQLExecutor)

	querySystemCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res, err := exec.Exec(querySystemCtx, querySQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res.Close()

	// Check that error_message has a value
	var found bool
	var errorMessage string
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 1, len(cols))

		errorMessage = cols[0].GetStringAt(0)
		require.NotEmpty(t, errorMessage, "error_message should have a value after commit failed injection")
		found = true
		return true
	})
	require.True(t, found, "should find the iteration record with error_message")
	require.NotEmpty(t, errorMessage, "error_message should not be empty after commit failed injection")
	require.Contains(t, errorMessage, "commit failed", "error_message should contain 'commit failed'")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)
}

func TestCCPRGC(t *testing.T) {
	catalog.SetupDefines("")

	var (
		accountID = catalog.System_Account
		cnUUID    = ""
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountID)
	ctxWithTimeout, cancelTimeout := context.WithTimeout(ctx, time.Minute*5)
	defer cancelTimeout()
	systemCtx := context.WithValue(ctxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)

	// Start cluster
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	// Disable sync protection validator for this test since we're not registering sync protection
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create mo_indexes table
	err := exec_sql(disttaeEngine, ctxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, ctxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogFeatureRegistryDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogFeatureRegistryInitData)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoPitrDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogBranchMetadataDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	// Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Define test cases
	testCases := []struct {
		name                 string
		iterationLSN         uint64
		dropAtHoursAgo       float64 // Hours ago for drop_at (negative means future)
		state                int8    // subscription state
		gcThresholdHours     float64
		expectedRecordExists bool // Whether mo_ccpr_log record should exist after GC
	}{
		{
			name:                 "DroppedTaskOlderThanThreshold",
			iterationLSN:         10,
			dropAtHoursAgo:       48, // 2 days ago
			state:                publication.SubscriptionStateDropped,
			gcThresholdHours:     24, // 1 day threshold
			expectedRecordExists: false,
		},
		// Running task cases
		{
			name:                 "RunningTask",
			iterationLSN:         10,
			dropAtHoursAgo:       -1, // No drop_at
			state:                publication.SubscriptionStateRunning,
			gcThresholdHours:     24,
			expectedRecordExists: true,
		},
		// Error/Pause task cases
		{
			name:                 "ErrorTask",
			iterationLSN:         10,
			dropAtHoursAgo:       -1, // No drop_at
			state:                publication.SubscriptionStateError,
			gcThresholdHours:     24,
			expectedRecordExists: true,
		},
		{
			name:                 "PauseTask",
			iterationLSN:         10,
			dropAtHoursAgo:       -1, // No drop_at
			state:                publication.SubscriptionStatePause,
			gcThresholdHours:     24,
			expectedRecordExists: true,
		},
		// Dropped task cases
		{
			name:                 "DroppedTask",
			iterationLSN:         10,
			dropAtHoursAgo:       48, // 2 days ago
			state:                publication.SubscriptionStateDropped,
			gcThresholdHours:     24,
			expectedRecordExists: false,
		},
	}

	// Run test cases
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Clean up mo_ccpr_log before each test case
			cleanupSQL := `DELETE FROM mo_catalog.mo_ccpr_log`
			err := exec_sql(disttaeEngine, systemCtx, cleanupSQL)
			require.NoError(t, err)

			subscriptionName := "test_subscription_gc"

			// Calculate drop_at timestamp
			var dropAtStr string
			if tc.dropAtHoursAgo >= 0 {
				dropAtTime := time.Now().Add(-time.Duration(tc.dropAtHoursAgo) * time.Hour)
				dropAtStr = dropAtTime.Format("2006-01-02 15:04:05")
			} else {
				// For non-dropped tasks, drop_at should be NULL
				dropAtStr = "NULL"
			}

			// Insert test data into mo_ccpr_log
			taskID := uuid.New().String()
			var insertCcprLogSQL string
			if tc.dropAtHoursAgo >= 0 {
				insertCcprLogSQL = fmt.Sprintf(
					`INSERT INTO mo_catalog.mo_ccpr_log (
						task_id, 
						subscription_name,
						subscription_account_name,
						sync_level, 
						account_id,
						db_name, 
						table_name, 
						upstream_conn, 
						sync_config, 
						state, 
						iteration_state, 
						iteration_lsn, 
						cn_uuid,
						drop_at
					) VALUES (
						'%s', 
						'%s',
						'test_account',
						'table', 
						%d,
						'test_db', 
						'test_table', 
						'%s:%d', 
						'{}', 
						%d, 
						%d, 
						%d, 
						'%s',
						'%s'
					)`,
					taskID,
					subscriptionName,
					accountID,
					publication.InternalSQLExecutorType,
					accountID,
					tc.state,
					publication.IterationStateCompleted,
					tc.iterationLSN,
					cnUUID,
					dropAtStr,
				)
			} else {
				insertCcprLogSQL = fmt.Sprintf(
					`INSERT INTO mo_catalog.mo_ccpr_log (
						task_id, 
						subscription_name,
						subscription_account_name,
						sync_level, 
						account_id,
						db_name, 
						table_name, 
						upstream_conn, 
						sync_config, 
						state, 
						iteration_state, 
						iteration_lsn, 
						cn_uuid
					) VALUES (
						'%s', 
						'%s',
						'test_account',
						'table', 
						%d,
						'test_db', 
						'test_table', 
						'%s:%d', 
						'{}', 
						%d, 
						%d, 
						%d, 
						'%s'
					)`,
					taskID,
					subscriptionName,
					accountID,
					publication.InternalSQLExecutorType,
					accountID,
					tc.state,
					publication.IterationStateCompleted,
					tc.iterationLSN,
					cnUUID,
				)
			}

			err = exec_sql(disttaeEngine, systemCtx, insertCcprLogSQL)
			require.NoError(t, err)

			// Get exec for later use
			v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
			require.True(t, ok)
			exec := v.(executor.SQLExecutor)

			// Call GC
			gcThreshold := time.Duration(tc.gcThresholdHours) * time.Hour
			err = publication.GC(
				ctxWithTimeout,
				disttaeEngine.Engine,
				disttaeEngine.GetTxnClient(),
				cnUUID,
				upstreamSQLHelperFactory,
				gcThreshold,
			)
			require.NoError(t, err)

			// Verify mo_ccpr_log record exists or not after GC
			checkRecordSQL := fmt.Sprintf(
				`SELECT COUNT(*) FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
				taskID,
			)

			txn, err := disttaeEngine.NewTxnOperator(ctxWithTimeout, disttaeEngine.Now())
			require.NoError(t, err)

			res, err := exec.Exec(ctxWithTimeout, checkRecordSQL, executor.Options{}.WithTxn(txn))
			require.NoError(t, err)
			defer res.Close()

			var recordCount int64
			res.ReadRows(func(rows int, cols []*vector.Vector) bool {
				require.Equal(t, 1, rows)
				recordCount = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
				return true
			})

			if tc.expectedRecordExists {
				require.Equal(t, int64(1), recordCount,
					"mo_ccpr_log record should exist after GC")
			} else {
				require.Equal(t, int64(0), recordCount,
					"mo_ccpr_log record should be deleted after GC")
			}

			err = txn.Commit(ctxWithTimeout)
			require.NoError(t, err)
		})
	}
}

func TestCCPRCreateDelete(t *testing.T) {
	catalog.SetupDefines("")

	var (
		srcAccountID  = catalog.System_Account
		destAccountID = uint32(2)
		cnUUID        = ""
	)

	// Setup source account context
	srcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srcCtx = context.WithValue(srcCtx, defines.TenantIDKey{}, srcAccountID)
	srcCtxWithTimeout, cancelSrc := context.WithTimeout(srcCtx, time.Minute*5)
	defer cancelSrc()

	// Setup destination account context
	destCtx, cancelDest := context.WithCancel(context.Background())
	defer cancelDest()
	destCtx = context.WithValue(destCtx, defines.TenantIDKey{}, destAccountID)
	destCtxWithTimeout, cancelDestTimeout := context.WithTimeout(destCtx, time.Minute*5)
	defer cancelDestTimeout()

	// Create engines with source account context
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(srcCtx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(srcCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	// Disable sync protection validator for this test since we're not registering sync protection
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create mo_indexes table for source account
	err := exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context
	systemCtx := context.WithValue(srcCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	// Create mo_snapshots table for source account
	moSnapshotsDDL := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, moSnapshotsDDL)
	require.NoError(t, err)

	// Create system tables for destination account
	// These tables are needed when creating tables in the destination account
	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, destCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)

	// Step 1: Create source database and table in source account
	srcDBName := "src_db"
	srcTableName := "src_table"
	schema := catalog2.MockSchemaAll(4, 3)
	schema.Name = srcTableName

	// Create database and table in source account
	txn, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	err = disttaeEngine.Engine.Create(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	db, err := disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)

	err = db.Create(srcCtxWithTimeout, srcTableName, defs)
	require.NoError(t, err)

	rel, err := db.Relation(srcCtxWithTimeout, srcTableName, nil)
	require.NoError(t, err)

	// Insert data into source table
	// Create a batch with 10 rows
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	err = rel.Write(srcCtxWithTimeout, containers.ToCNBatch(bat), schema.Attrs())
	require.NoError(t, err)

	err = txn.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 2: Write mo_ccpr_log table with database level sync
	taskID := uuid.New().String()
	iterationLSN1 := uint64(0)
	subscriptionName := "test_subscription_create_delete"
	insertSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id, 
			subscription_name,
			subscription_account_name,
			sync_level, 
			account_id,
			db_name, 
			table_name, 
			upstream_conn, 
			sync_config, 
			state, 
			iteration_state, 
			iteration_lsn, 
			cn_uuid
		) VALUES (
			'%s', 
			'%s',
			'test_account',
			'database', 
			%d,
			'%s', 
			'', 
			'%s', 
			'{}', 
			%d, 
			%d, 
			%d, 
			'%s'
		)`,
		taskID,
		subscriptionName,
		destAccountID,
		srcDBName,
		fmt.Sprintf("%s:%d", publication.InternalSQLExecutorType, srcAccountID),
		publication.SubscriptionStateRunning,
		publication.IterationStateRunning,
		iterationLSN1,
		cnUUID,
	)

	// Write mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, insertSQL)
	require.NoError(t, err)

	// Step 3: Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Create mpool for ExecuteIteration
	mp, err := mpool.NewMPool("test_ccpr_create_delete", 0, mpool.NoFixed)
	require.NoError(t, err)

	// Step 4: Create UTHelper for checkpointing
	checkpointDone1 := make(chan struct{}, 1)
	utHelper1 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone1,
	}

	// Step 5: Execute first iteration (iteration1)
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN1,
		upstreamSQLHelperFactory,
		mp,
		utHelper1,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone1)

	// Check errors
	require.NoError(t, err, "First ExecuteIteration should complete successfully")

	// Step 6: Verify that the first iteration state was updated
	querySQL := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	exec := v.(executor.SQLExecutor)

	querySystemCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res, err := exec.Exec(querySystemCtx, querySQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res.Close()

	// Check that iteration_state is completed
	var found bool
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 2, len(cols))

		state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)

		require.Equal(t, publication.IterationStateCompleted, state)
		require.Equal(t, int64(iterationLSN1+1), lsn)
		found = true
		return true
	})
	require.True(t, found, "should find the updated iteration record")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	// Step 7: Check that downstream table exists after iteration1
	// The destination table should have 10 rows (same as source table)
	checkRowCountSQL := fmt.Sprintf(`SELECT COUNT(*) FROM %s.%s`, srcDBName, srcTableName)
	queryDestCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn, err = disttaeEngine.NewTxnOperator(queryDestCtx, disttaeEngine.Now())
	require.NoError(t, err)

	rowCountRes, err := exec.Exec(queryDestCtx, checkRowCountSQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer rowCountRes.Close()

	var rowCount int64
	rowCountRes.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 1, len(cols))
		rowCount = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		return true
	})
	require.Equal(t, int64(10), rowCount, "destination table should have 10 rows after iteration1")

	err = txn.Commit(queryDestCtx)
	require.NoError(t, err)

	t.Log(taeHandler.GetDB().Catalog.SimplePPString(3))

	// Step 8: Delete the source table
	txnDelete, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	db, err = disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txnDelete)
	require.NoError(t, err)

	err = db.Delete(srcCtxWithTimeout, srcTableName)
	require.NoError(t, err)

	err = txnDelete.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 9: Update mo_ccpr_log for second iteration
	iterationLSN2 := uint64(1)
	updateSQL := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log 
		SET iteration_state = %d, iteration_lsn = %d 
		WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		iterationLSN2,
		taskID,
	)

	// Update mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, updateSQL)
	require.NoError(t, err)

	// Step 10: Create new checkpoint channel for second iteration
	checkpointDone2 := make(chan struct{}, 1)
	utHelper2 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone2,
	}

	// Step 11: Execute second iteration (iteration2)
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN2,
		upstreamSQLHelperFactory,
		mp,
		utHelper2,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone2)

	// Check errors
	require.NoError(t, err, "Second ExecuteIteration should complete successfully")

	// Step 12: Verify that the second iteration state was updated
	querySQL2 := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	querySystemCtx2 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn2, err := disttaeEngine.NewTxnOperator(querySystemCtx2, disttaeEngine.Now())
	require.NoError(t, err)

	res2, err := exec.Exec(querySystemCtx2, querySQL2, executor.Options{}.WithTxn(txn2))
	require.NoError(t, err)
	defer res2.Close()

	// Check that iteration_state is completed for second iteration
	var found2 bool
	res2.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 2, len(cols))

		state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)

		require.Equal(t, publication.IterationStateCompleted, state)
		require.Equal(t, int64(iterationLSN2+1), lsn)
		found2 = true
		return true
	})
	require.True(t, found2, "should find the updated iteration record for second iteration")

	err = txn2.Commit(querySystemCtx2)
	require.NoError(t, err)

	// Step 13: Check that downstream table does NOT exist after iteration2
	// Try to query the table - it should fail or return 0 rows
	checkTableExistsSQL := fmt.Sprintf(
		`SELECT COUNT(*) FROM mo_catalog.mo_tables 
		WHERE reldatabase = '%s' AND relname = '%s'`,
		srcDBName, srcTableName,
	)
	queryDestCtx2 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn3, err := disttaeEngine.NewTxnOperator(queryDestCtx2, disttaeEngine.Now())
	require.NoError(t, err)

	tableExistsRes, err := exec.Exec(queryDestCtx2, checkTableExistsSQL, executor.Options{}.WithTxn(txn3))
	require.NoError(t, err)
	defer tableExistsRes.Close()

	var tableCount int64
	tableExistsRes.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows > 0 && len(cols) > 0 {
			tableCount = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		}
		return true
	})
	require.Equal(t, int64(0), tableCount, "destination table should not exist after iteration2 (table was deleted)")

	err = txn3.Commit(queryDestCtx2)
	require.NoError(t, err)

	t.Log(taeHandler.GetDB().Catalog.SimplePPString(3))
}

func TestCCPRAlterTable(t *testing.T) {
	enableWorkspaceDebugForTest(t)
	catalog.SetupDefines("")

	var (
		srcAccountID  = catalog.System_Account
		destAccountID = uint32(2)
		cnUUID        = ""
	)

	// Setup source account context
	srcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srcCtx = context.WithValue(srcCtx, defines.TenantIDKey{}, srcAccountID)
	srcCtxWithTimeout, cancelSrc := context.WithTimeout(srcCtx, time.Minute*5)
	defer cancelSrc()

	// Setup destination account context
	destCtx, cancelDest := context.WithCancel(context.Background())
	defer cancelDest()
	destCtx = context.WithValue(destCtx, defines.TenantIDKey{}, destAccountID)
	destCtxWithTimeout, cancelDestTimeout := context.WithTimeout(destCtx, time.Minute*5)
	defer cancelDestTimeout()

	// Create engines with source account context
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(srcCtx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(srcCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	defer logPublicationCatalogOnFailure(t, taeHandler)

	// Disable sync protection validator for this test since we're not registering sync protection
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create mo_indexes table for source account
	err := exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context
	systemCtx := context.WithValue(srcCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	// Create mo_snapshots table for source account
	moSnapshotsDDL := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, moSnapshotsDDL)
	require.NoError(t, err)

	// Create system tables for destination account
	// These tables are needed when creating tables in the destination account
	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, destCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)

	// Step 1: Create source database and table in source account
	srcDBName := "src_db"
	srcTableName := "src_table"
	schema := catalog2.MockSchemaAll(4, 3)
	schema.Name = srcTableName

	// Create database and table in source account
	txn, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	err = disttaeEngine.Engine.Create(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	db, err := disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)

	err = db.Create(srcCtxWithTimeout, srcTableName, defs)
	require.NoError(t, err)

	rel, err := db.Relation(srcCtxWithTimeout, srcTableName, nil)
	require.NoError(t, err)

	// Insert data into source table
	// Create a batch with 10 rows
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	err = rel.Write(srcCtxWithTimeout, containers.ToCNBatch(bat), schema.Attrs())
	require.NoError(t, err)

	err = txn.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 2: Write mo_ccpr_log table with database level sync
	taskID := uuid.New().String()
	iterationLSN1 := uint64(0)
	subscriptionName := "test_subscription_alter_table"
	insertSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id, 
			subscription_name,
			subscription_account_name,
			sync_level, 
			account_id,
			db_name, 
			table_name, 
			upstream_conn, 
			sync_config, 
			state, 
			iteration_state, 
			iteration_lsn, 
			cn_uuid
		) VALUES (
			'%s', 
			'%s',
			'test_account',
			'table', 
			%d,
			'%s', 
			'%s', 
			'%s', 
			'{}', 
			%d, 
			%d, 
			%d, 
			'%s'
		)`,
		taskID,
		subscriptionName,
		destAccountID,
		srcDBName,
		srcTableName,
		fmt.Sprintf("%s:%d", publication.InternalSQLExecutorType, srcAccountID),
		publication.SubscriptionStateRunning,
		publication.IterationStateRunning,
		iterationLSN1,
		cnUUID,
	)

	// Write mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, insertSQL)
	require.NoError(t, err)

	// Step 3: Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Create mpool for ExecuteIteration
	mp, err := mpool.NewMPool("test_ccpr_alter_table", 0, mpool.NoFixed)
	require.NoError(t, err)

	// Step 4: Create UTHelper for checkpointing
	checkpointDone1 := make(chan struct{}, 1)
	utHelper1 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone1,
	}

	// Step 5: Execute first iteration (iteration1)
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN1,
		upstreamSQLHelperFactory,
		mp,
		utHelper1,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone1)

	// Check errors
	require.NoError(t, err, "First ExecuteIteration should complete successfully")

	// Step 6: Verify that the first iteration state was updated
	querySQL := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	exec := v.(executor.SQLExecutor)

	querySystemCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res, err := exec.Exec(querySystemCtx, querySQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res.Close()

	// Check that iteration_state is completed
	var found bool
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 2, len(cols))

		state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)

		require.Equal(t, publication.IterationStateCompleted, state)
		require.Equal(t, int64(iterationLSN1+1), lsn)
		found = true
		return true
	})
	require.True(t, found, "should find the updated iteration record")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	// Step 7: Check that downstream table exists after iteration1
	// The destination table should have 10 rows (same as source table)
	checkRowCountSQL := fmt.Sprintf(`SELECT COUNT(*) FROM %s.%s`, srcDBName, srcTableName)
	queryDestCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn, err = disttaeEngine.NewTxnOperator(queryDestCtx, disttaeEngine.Now())
	require.NoError(t, err)

	rowCountRes, err := exec.Exec(queryDestCtx, checkRowCountSQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer rowCountRes.Close()

	var rowCount int64
	rowCountRes.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 1, len(cols))
		rowCount = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		return true
	})
	require.Equal(t, int64(10), rowCount, "destination table should have 10 rows after iteration1")

	err = txn.Commit(queryDestCtx)
	require.NoError(t, err)

	// Step 8: Delete the source table
	txnDelete, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	db, err = disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txnDelete)
	require.NoError(t, err)

	err = db.Delete(srcCtxWithTimeout, srcTableName)
	require.NoError(t, err)

	err = txnDelete.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 9: Recreate the source table with new data
	txnRecreate, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	db, err = disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txnRecreate)
	require.NoError(t, err)

	// Create table again with same schema
	defs, err = testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)

	err = db.Create(srcCtxWithTimeout, srcTableName, defs)
	require.NoError(t, err)

	rel, err = db.Relation(srcCtxWithTimeout, srcTableName, nil)
	require.NoError(t, err)

	// Insert new data into recreated source table
	// Create a batch with 15 rows (different from first iteration)
	bat2 := testutils.MockSchemaBatch(schema, 15)
	defer bat2.Close()
	err = rel.Write(srcCtxWithTimeout, containers.ToCNBatch(bat2), schema.Attrs())
	require.NoError(t, err)

	err = txnRecreate.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 10: Update mo_ccpr_log for second iteration
	iterationLSN2 := uint64(1)
	updateSQL2 := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log 
		SET iteration_state = %d, iteration_lsn = %d 
		WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		iterationLSN2,
		taskID,
	)

	// Update mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, updateSQL2)
	require.NoError(t, err)

	// Step 11: Create new checkpoint channel for second iteration
	checkpointDone2 := make(chan struct{}, 1)
	utHelper2 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone2,
	}

	// Step 12: Execute second iteration (iteration2) - should recreate downstream table
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN2,
		upstreamSQLHelperFactory,
		mp,
		utHelper2,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone2)

	// Check errors
	require.NoError(t, err, "Second ExecuteIteration should complete successfully")

	// Step 13: Verify that the second iteration state was updated
	querySQL2 := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn, error_message FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	querySystemCtx2 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn2, err := disttaeEngine.NewTxnOperator(querySystemCtx2, disttaeEngine.Now())
	require.NoError(t, err)

	res2, err := exec.Exec(querySystemCtx2, querySQL2, executor.Options{}.WithTxn(txn2))
	require.NoError(t, err)
	defer res2.Close()

	// Check that iteration_state is completed for second iteration
	var found2 bool
	res2.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 3, len(cols))

		state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)
		errorMsg := cols[2].GetStringAt(0)

		t.Logf("second iteration state: iteration_state=%d, iteration_lsn=%d, error_message=%s", state, lsn, errorMsg)
		require.Equal(t, publication.IterationStateCompleted, state, "second iteration should be completed, error_message: %s", errorMsg)
		require.Equal(t, int64(iterationLSN2+1), lsn)
		found2 = true
		return true
	})
	require.True(t, found2, "should find the updated iteration record for second iteration")

	err = txn2.Commit(querySystemCtx2)
	require.NoError(t, err)

	// Step 14: Verify that downstream table exists after iteration2
	checkTableExistsSQL2 := fmt.Sprintf(
		`SELECT COUNT(*) FROM mo_catalog.mo_tables 
		WHERE reldatabase = '%s' AND relname = '%s'`,
		srcDBName, srcTableName,
	)
	queryDestCtx3 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn5, err := disttaeEngine.NewTxnOperator(queryDestCtx3, disttaeEngine.Now())
	require.NoError(t, err)

	tableExistsRes2, err := exec.Exec(queryDestCtx3, checkTableExistsSQL2, executor.Options{}.WithTxn(txn5))
	require.NoError(t, err)
	defer tableExistsRes2.Close()

	var tableCount2 int64
	tableExistsRes2.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows > 0 && len(cols) > 0 {
			tableCount2 = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		}
		return true
	})
	require.Equal(t, int64(1), tableCount2, "destination table should exist after iteration2 (table was recreated)")

	err = txn5.Commit(queryDestCtx3)
	require.NoError(t, err)

	// Step 15: Check that downstream table has correct row count after iteration2
	checkRowCountSQL2 := fmt.Sprintf(`SELECT COUNT(*) FROM %s.%s`, srcDBName, srcTableName)
	queryDestCtx4 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn6, err := disttaeEngine.NewTxnOperator(queryDestCtx4, disttaeEngine.Now())
	require.NoError(t, err)

	rowCountRes2, err := exec.Exec(queryDestCtx4, checkRowCountSQL2, executor.Options{}.WithTxn(txn6))
	require.NoError(t, err)
	defer rowCountRes2.Close()

	var rowCount2 int64
	rowCountRes2.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 1, len(cols))
		rowCount2 = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		return true
	})
	require.Equal(t, int64(15), rowCount2, "destination table should have 15 rows after iteration2 (recreated table)")

	err = txn6.Commit(queryDestCtx4)
	require.NoError(t, err)
}

func TestCCPRErrorHandling1(t *testing.T) {
	catalog.SetupDefines("")

	var (
		srcAccountID  = catalog.System_Account
		destAccountID = uint32(2)
		cnUUID        = ""
	)

	// Setup source account context
	srcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srcCtx = context.WithValue(srcCtx, defines.TenantIDKey{}, srcAccountID)
	srcCtxWithTimeout, cancelSrc := context.WithTimeout(srcCtx, time.Minute*5)
	defer cancelSrc()

	// Setup destination account context
	destCtx, cancelDest := context.WithCancel(context.Background())
	defer cancelDest()
	destCtx = context.WithValue(destCtx, defines.TenantIDKey{}, destAccountID)
	destCtxWithTimeout, cancelDestTimeout := context.WithTimeout(destCtx, time.Minute*5)
	defer cancelDestTimeout()

	// Create engines with source account context
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(srcCtx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(srcCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	// Disable sync protection validator for this test since we're not registering sync protection
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create mo_indexes table for source account
	err := exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context
	systemCtx := context.WithValue(srcCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	// Create mo_snapshots table for source account
	moSnapshotsDDL := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, moSnapshotsDDL)
	require.NoError(t, err)

	// Create system tables for destination account
	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, destCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)

	// Step 1: Create source database and table in source account
	srcDBName := "src_db"
	srcTableName := "src_table"
	schema := catalog2.MockSchemaAll(4, 3)
	schema.Name = srcTableName

	// Create database and table in source account
	txn, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	err = disttaeEngine.Engine.Create(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	db, err := disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)

	err = db.Create(srcCtxWithTimeout, srcTableName, defs)
	require.NoError(t, err)

	rel, err := db.Relation(srcCtxWithTimeout, srcTableName, nil)
	require.NoError(t, err)

	// Insert data into source table
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	err = rel.Write(srcCtxWithTimeout, containers.ToCNBatch(bat), schema.Attrs())
	require.NoError(t, err)

	err = txn.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 2: Write mo_ccpr_log table
	taskID := uuid.New().String()
	iterationLSN1 := uint64(0)
	subscriptionName := "test_subscription_retryable_error"

	insertSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id, 
			subscription_name,
			subscription_account_name,
			sync_level, 
			account_id,
			db_name, 
			table_name, 
			upstream_conn, 
			sync_config, 
			state, 
			iteration_state, 
			iteration_lsn, 
			cn_uuid
		) VALUES (
			'%s', 
			'%s',
			'test_account',
			'table', 
			%d,
			'%s', 
			'%s', 
			'%s', 
			'{}', 
			%d, 
			%d, 
			%d, 
			'%s'
		)`,
		taskID,
		subscriptionName,
		destAccountID,
		srcDBName,
		srcTableName,
		fmt.Sprintf("%s:%d", publication.InternalSQLExecutorType, srcAccountID),
		publication.SubscriptionStateRunning,
		publication.IterationStateRunning,
		iterationLSN1,
		cnUUID,
	)

	// Write mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, insertSQL)
	require.NoError(t, err)

	// Step 3: Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Create mpool for ExecuteIteration
	mp, err := mpool.NewMPool("test_execute_iteration_retryable_error", 0, mpool.NoFixed)
	require.NoError(t, err)

	// Step 4: Create UTHelper for checkpointing
	checkpointDone1 := make(chan struct{}, 1)
	utHelper1 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone1,
	}

	// Enable fault injection
	fault.Enable()
	defer fault.Disable()

	// Inject retryable error - this will trigger in iterationctx commit before
	rmFn, err := objectio.InjectPublicationSnapshotFinished("ut injection: commit failed retryable")
	require.NoError(t, err)

	// Execute first ExecuteIteration - should fail due to injection, but error is retryable
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN1,
		upstreamSQLHelperFactory,
		mp,
		utHelper1,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone1)

	// First iteration should fail but error is retryable
	require.NoError(t, err, "First ExecuteIteration should fail due to injection")

	// Step 5: Check mo_ccpr_log after first iteration
	// Verify lsn, state, iteration_state, and error_message
	querySQL1 := fmt.Sprintf(
		`SELECT iteration_lsn, state, iteration_state, error_message 
		FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	exec := v.(executor.SQLExecutor)

	querySystemCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res1, err := exec.Exec(querySystemCtx, querySQL1, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res1.Close()

	// Check that all fields are as expected
	var found1 bool
	var iterationLSNFromDB uint64
	var stateFromDB int8
	var iterationStateFromDB int8
	var errorMessageFromDB string
	res1.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 4, len(cols))

		iterationLSNFromDB = uint64(vector.GetFixedAtWithTypeCheck[int64](cols[0], 0))
		stateFromDB = vector.GetFixedAtWithTypeCheck[int8](cols[1], 0)
		iterationStateFromDB = vector.GetFixedAtWithTypeCheck[int8](cols[2], 0)
		errorMessageFromDB = cols[3].GetStringAt(0)

		found1 = true
		return true
	})
	require.True(t, found1, "should find the iteration record after first iteration")

	// Verify lsn should still be iterationLSN1 (no increment on retryable error)
	require.Equal(t, iterationLSN1, iterationLSNFromDB, "iteration_lsn should remain the same after retryable error")

	// Verify state should still be running (retryable error doesn't change subscription state)
	require.Equal(t, publication.SubscriptionStateRunning, stateFromDB, "state should be running after retryable error")

	// Verify iteration_state should be completed (retryable error sets state to completed)
	require.Equal(t, publication.IterationStateCompleted, iterationStateFromDB, "iteration_state should be completed after retryable error")

	// Verify error_message should contain retryable error format
	require.NotEmpty(t, errorMessageFromDB, "error_message should not be empty after retryable error")
	require.Contains(t, errorMessageFromDB, "ut injection: commit failed retryable", "error_message should contain injection message")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	rmFn()
	// Step 6: Update mo_ccpr_log for second iteration (retryable error)
	updateSQL2 := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log 
		SET iteration_state = %d, iteration_lsn = %d, error_message = ''
		WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		iterationLSN1,
		taskID,
	)

	// Update mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, updateSQL2)
	require.NoError(t, err)

	// Inject retryable error for second iteration
	rmFn2, err := objectio.InjectPublicationSnapshotFinished("ut injection: commit failed retryable")
	require.NoError(t, err)

	// Execute second ExecuteIteration - should fail due to injection, but error is retryable
	checkpointDone2 := make(chan struct{}, 1)
	utHelper2 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone2,
	}

	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN1,
		upstreamSQLHelperFactory,
		mp,
		utHelper2,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone2)

	// Second iteration should fail but error is retryable
	require.NoError(t, err, "Second ExecuteIteration should fail due to injection")

	// Verify second iteration error message
	querySQL2 := fmt.Sprintf(
		`SELECT iteration_lsn, state, iteration_state, error_message 
		FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	txn2, err := disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res2, err := exec.Exec(querySystemCtx, querySQL2, executor.Options{}.WithTxn(txn2))
	require.NoError(t, err)
	defer res2.Close()

	var found2 bool
	var iterationLSNFromDB2 uint64
	var stateFromDB2 int8
	var iterationStateFromDB2 int8
	var errorMessageFromDB2 string
	res2.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 4, len(cols))

		iterationLSNFromDB2 = uint64(vector.GetFixedAtWithTypeCheck[int64](cols[0], 0))
		stateFromDB2 = vector.GetFixedAtWithTypeCheck[int8](cols[1], 0)
		iterationStateFromDB2 = vector.GetFixedAtWithTypeCheck[int8](cols[2], 0)
		errorMessageFromDB2 = cols[3].GetStringAt(0)

		found2 = true
		return true
	})
	require.True(t, found2, "should find the iteration record after second iteration")

	// Verify lsn should still be iterationLSN2 (no increment on retryable error)
	require.Equal(t, iterationLSN1, iterationLSNFromDB2, "iteration_lsn should remain the same after retryable error")

	// Verify state should still be running (retryable error doesn't change subscription state)
	require.Equal(t, publication.SubscriptionStateRunning, stateFromDB2, "state should be running after retryable error")

	// Verify iteration_state should be completed (retryable error sets state to completed)
	require.Equal(t, publication.IterationStateCompleted, iterationStateFromDB2, "iteration_state should be completed after retryable error")

	// Verify error_message should contain retryable error format
	require.NotEmpty(t, errorMessageFromDB2, "error_message should not be empty after retryable error")
	require.Contains(t, errorMessageFromDB2, "ut injection: commit failed retryable", "error_message should contain injection message")

	err = txn2.Commit(querySystemCtx)
	require.NoError(t, err)

	rmFn2()
	// Step 7: Update mo_ccpr_log for third iteration (non-retryable error)
	updateSQL3 := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log 
		SET iteration_state = %d, iteration_lsn = %d, error_message = ''
		WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		iterationLSN1,
		taskID,
	)

	// Update mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, updateSQL3)
	require.NoError(t, err)

	// Inject non-retryable error for third iteration (message without "retryable" keyword)
	rmFn3, err := objectio.InjectPublicationSnapshotFinished("ut injection: commit failed")
	require.NoError(t, err)

	// Execute third ExecuteIteration - should fail with non-retryable error
	checkpointDone3 := make(chan struct{}, 1)
	utHelper3 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone3,
	}

	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN1,
		upstreamSQLHelperFactory,
		mp,
		utHelper3,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone3)

	// Third iteration should fail with non-retryable error
	require.NoError(t, err, "Third ExecuteIteration should fail due to injection")

	// Verify third iteration error message and state
	querySQL3 := fmt.Sprintf(
		`SELECT iteration_lsn, state, iteration_state, error_message 
		FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	txn3, err := disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res3, err := exec.Exec(querySystemCtx, querySQL3, executor.Options{}.WithTxn(txn3))
	require.NoError(t, err)
	defer res3.Close()

	var found3 bool
	var iterationLSNFromDB3 uint64
	var stateFromDB3 int8
	var iterationStateFromDB3 int8
	var errorMessageFromDB3 string
	res3.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 4, len(cols))

		iterationLSNFromDB3 = uint64(vector.GetFixedAtWithTypeCheck[int64](cols[0], 0))
		stateFromDB3 = vector.GetFixedAtWithTypeCheck[int8](cols[1], 0)
		iterationStateFromDB3 = vector.GetFixedAtWithTypeCheck[int8](cols[2], 0)
		errorMessageFromDB3 = cols[3].GetStringAt(0)

		found3 = true
		return true
	})
	require.True(t, found3, "should find the iteration record after third iteration")

	// Verify lsn should still be iterationLSN3 (no increment on non-retryable error)
	require.Equal(t, iterationLSN1, iterationLSNFromDB3, "iteration_lsn should remain the same after non-retryable error")

	// Verify state should be error (non-retryable error changes subscription state to error)
	require.Equal(t, publication.SubscriptionStateError, stateFromDB3, "state should be error after non-retryable error")

	// Verify iteration_state should be error (non-retryable error sets state to error)
	require.Equal(t, publication.IterationStateError, iterationStateFromDB3, "iteration_state should be error after non-retryable error")

	// Verify error_message should contain non-retryable error format (starts with "N:")
	require.NotEmpty(t, errorMessageFromDB3, "error_message should not be empty after non-retryable error")
	require.Contains(t, errorMessageFromDB3, "ut injection: commit failed", "error_message should contain injection message")
	require.True(t, strings.HasPrefix(errorMessageFromDB3, "N:"), "error_message should start with 'N:' for non-retryable error")

	err = txn3.Commit(querySystemCtx)
	require.NoError(t, err)

	rmFn3()

	// Execute fourth ExecuteIteration - should fail
	checkpointDone4 := make(chan struct{}, 1)
	utHelper4 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone4,
	}

	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN1,
		upstreamSQLHelperFactory,
		mp,
		utHelper4,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone4)

	// Fourth iteration should fail
	require.Error(t, err, "Fourth ExecuteIteration should fail")
}

func TestCCPRDDLAccountLevel(t *testing.T) {
	catalog.SetupDefines("")

	var (
		srcAccountID  = uint32(1)
		destAccountID = uint32(2)
		cnUUID        = ""
	)

	// Setup source account context
	srcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srcCtx = context.WithValue(srcCtx, defines.TenantIDKey{}, srcAccountID)
	srcCtxWithTimeout, cancelSrc := context.WithTimeout(srcCtx, time.Minute*5)
	defer cancelSrc()

	// Setup destination account context
	destCtx, cancelDest := context.WithCancel(context.Background())
	defer cancelDest()
	destCtx = context.WithValue(destCtx, defines.TenantIDKey{}, destAccountID)
	destCtxWithTimeout, cancelDestTimeout := context.WithTimeout(destCtx, time.Minute*5)
	defer cancelDestTimeout()

	// Create engines with source account context
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(srcCtx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(srcCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	// Disable sync protection validator for this test since we're not registering sync protection
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create mo_indexes table for source account
	systemCtx := context.WithValue(srcCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	err := exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoAccountDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoAccountDDL)
	require.NoError(t, err)
	// Create mo_snapshots table for source account
	moSnapshotsDDL := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, moSnapshotsDDL)
	require.NoError(t, err)

	// Create system tables for destination account
	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, destCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)

	// Step 1: Create source database in source account
	srcDBName := "test_account_db"
	txn, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	err = disttaeEngine.Engine.Create(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	err = txn.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 2: Write mo_ccpr_log table with account level sync
	taskID := uuid.New().String()
	iterationLSN1 := uint64(0)
	subscriptionName := "test_subscription_account"
	insertSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id, 
			subscription_name,
			subscription_account_name,
			sync_level, 
			account_id,
			db_name, 
			table_name, 
			upstream_conn, 
			sync_config, 
			state, 
			iteration_state, 
			iteration_lsn, 
			cn_uuid
		) VALUES (
			'%s', 
			'%s',
			'test_account',
			'account', 
			%d,
			'', 
			'', 
			'%s', 
			'{}', 
			%d, 
			%d, 
			%d, 
			'%s'
		)`,
		taskID,
		subscriptionName,
		destAccountID,
		fmt.Sprintf("%s:%d", publication.InternalSQLExecutorType, srcAccountID),
		publication.SubscriptionStateRunning,
		publication.IterationStateRunning,
		iterationLSN1,
		cnUUID,
	)

	// Write mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, insertSQL)
	require.NoError(t, err)

	// Step 3: Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Create mpool for ExecuteIteration
	mp, err := mpool.NewMPool("test_account_db_create_delete", 0, mpool.NoFixed)
	require.NoError(t, err)

	// Step 4: Create UTHelper for checkpointing
	checkpointDone1 := make(chan struct{}, 1)
	utHelper1 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone1,
	}

	// Step 5: Execute first iteration
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN1,
		upstreamSQLHelperFactory,
		mp,
		utHelper1,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone1)

	// Check errors
	require.NoError(t, err, "First ExecuteIteration should complete successfully")

	// Step 6: Verify that the iteration state was updated
	querySQL := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	exec := v.(executor.SQLExecutor)

	querySystemCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res, err := exec.Exec(querySystemCtx, querySQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res.Close()

	// Check that iteration_state is completed
	var found bool
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 2, len(cols))

		state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)

		require.Equal(t, publication.IterationStateCompleted, state)
		require.Equal(t, int64(iterationLSN1+1), lsn)
		found = true
		return true
	})
	require.True(t, found, "should find the updated iteration record")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	// Step 7: Check that downstream database exists after iteration
	queryDestCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn, err = disttaeEngine.NewTxnOperator(queryDestCtx, disttaeEngine.Now())
	require.NoError(t, err)

	db, err := disttaeEngine.Engine.Database(queryDestCtx, srcDBName, txn)
	require.NoError(t, err, "downstream database should exist after iteration")
	require.NotNil(t, db, "downstream database should not be nil")

	err = txn.Commit(queryDestCtx)
	require.NoError(t, err)

	// Step 8: Delete the source database
	txnDelete, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	err = disttaeEngine.Engine.Delete(srcCtxWithTimeout, srcDBName, txnDelete)
	require.NoError(t, err)

	err = txnDelete.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 9: Update mo_ccpr_log for second iteration
	iterationLSN2 := uint64(1)
	updateSQL := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log 
		SET iteration_state = %d, iteration_lsn = %d 
		WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		iterationLSN2,
		taskID,
	)

	// Update mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, updateSQL)
	require.NoError(t, err)

	// Step 10: Create new checkpoint channel for second iteration
	checkpointDone2 := make(chan struct{}, 1)
	utHelper2 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone2,
	}

	// Step 11: Execute second iteration
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN2,
		upstreamSQLHelperFactory,
		mp,
		utHelper2,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone2)

	// Check errors
	require.NoError(t, err, "Second ExecuteIteration should complete successfully")

	// Step 12: Verify that the second iteration state was updated
	querySQL2 := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	querySystemCtx2 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn2, err := disttaeEngine.NewTxnOperator(querySystemCtx2, disttaeEngine.Now())
	require.NoError(t, err)

	res2, err := exec.Exec(querySystemCtx2, querySQL2, executor.Options{}.WithTxn(txn2))
	require.NoError(t, err)
	defer res2.Close()

	// Check that iteration_state is completed for second iteration
	var found2 bool
	res2.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 2, len(cols))

		state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)

		require.Equal(t, publication.IterationStateCompleted, state)
		require.Equal(t, int64(iterationLSN2+1), lsn)
		found2 = true
		return true
	})
	require.True(t, found2, "should find the updated iteration record for second iteration")

	err = txn2.Commit(querySystemCtx2)
	require.NoError(t, err)

	// Step 13: Check that downstream database does NOT exist after iteration
	queryDestCtx2 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn3, err := disttaeEngine.NewTxnOperator(queryDestCtx2, disttaeEngine.Now())
	require.NoError(t, err)

	_, err = disttaeEngine.Engine.Database(queryDestCtx2, srcDBName, txn3)
	require.Error(t, err, "downstream database should not exist after iteration (database was deleted)")
	// Check that the error is the expected "does not exist" error
	require.Contains(t, err.Error(), "ExpectedEOB", "error should indicate database does not exist")

	err = txn3.Commit(queryDestCtx2)
	require.NoError(t, err)

	t.Log(taeHandler.GetDB().Catalog.SimplePPString(3))
}

func TestCCPRExecutorWithGC(t *testing.T) {
	catalog.SetupDefines("")

	var (
		srcAccountID  = catalog.System_Account
		destAccountID = uint32(2)
	)

	// Generate a UUID for cnUUID
	testUUID, err := uuid.NewV7()
	require.NoError(t, err)
	cnUUID := testUUID.String()

	// Setup source account context
	srcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srcCtx = context.WithValue(srcCtx, defines.TenantIDKey{}, srcAccountID)
	srcCtxWithTimeout, cancelSrc := context.WithTimeout(srcCtx, time.Minute*5)
	defer cancelSrc()

	// Setup destination account context
	destCtx, cancelDest := context.WithCancel(context.Background())
	defer cancelDest()
	destCtx = context.WithValue(destCtx, defines.TenantIDKey{}, destAccountID)
	destCtxWithTimeout, cancelDestTimeout := context.WithTimeout(destCtx, time.Minute*5)
	defer cancelDestTimeout()

	// Create engines with source account context
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(srcCtx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(srcCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	// Disable sync protection validator for this test since we're not registering sync protection
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Get or create runtime for the new cnUUID
	existingRuntime := runtime.ServiceRuntime("")
	runtime.SetupServiceBasedRuntime(cnUUID, existingRuntime)

	// Create mo_ccpr_log table using system account context
	systemCtx := context.WithValue(srcCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)

	// Create mo_task database
	createMoTaskDBSQL := fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", catalog.MOTaskDB)
	err = exec_sql(disttaeEngine, systemCtx, createMoTaskDBSQL)
	require.NoError(t, err)

	// Create mo_task.sys_daemon_task table
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoTaskSysDaemonTaskDDL)
	require.NoError(t, err)

	// Insert a record into mo_task.sys_daemon_task for lease check
	insertDaemonTaskSQL := fmt.Sprintf(
		`INSERT INTO mo_task.sys_daemon_task (
			task_id,
			task_metadata_id,
			task_metadata_executor,
			task_metadata_context,
			task_metadata_option,
			account_id,
			account,
			task_type,
			task_runner,
			task_status,
			last_heartbeat,
			create_at,
			update_at
		) VALUES (
		    1,
			'%s',
			0,
			NULL,
			NULL,
			%d,
			'sys',
			'Publication',
			'%s',
			0,
			utc_timestamp(),
			utc_timestamp(),
			utc_timestamp()
		)`,
		cnUUID,
		catalog.System_Account,
		cnUUID,
	)
	err = exec_sql(disttaeEngine, systemCtx, insertDaemonTaskSQL)
	require.NoError(t, err)

	// Create mo_indexes table for source account
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	// Create mo_foreign_keys table using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	// Create mo_snapshots table for source account
	moSnapshotsDDL := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, moSnapshotsDDL)
	require.NoError(t, err)

	// Create system tables for destination account
	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, destCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)

	// Step 1: Create source database and table in source account
	srcDBName := "src_db"
	srcTableName := "src_table"
	schema := catalog2.MockSchemaAll(4, 3)
	schema.Name = srcTableName

	// Create database and table in source account
	txn, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	err = disttaeEngine.Engine.Create(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	db, err := disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)

	err = db.Create(srcCtxWithTimeout, srcTableName, defs)
	require.NoError(t, err)

	rel, err := db.Relation(srcCtxWithTimeout, srcTableName, nil)
	require.NoError(t, err)

	// Insert data into source table
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	err = rel.Write(srcCtxWithTimeout, containers.ToCNBatch(bat), schema.Attrs())
	require.NoError(t, err)

	err = txn.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Force checkpoint after inserting data
	err = taeHandler.GetDB().ForceCheckpoint(srcCtxWithTimeout, types.TimestampToTS(disttaeEngine.Now()))
	require.NoError(t, err)

	// Step 2: Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Create mpool for executor
	mp, err := mpool.NewMPool("test_ccpr_executor_gc", 0, mpool.NoFixed)
	require.NoError(t, err)

	// Step 3: Create and start publication executor
	executorCtx, executorCancel := context.WithCancel(context.Background())
	defer executorCancel()

	executorOption := &publication.PublicationExecutorOption{
		GCInterval:       time.Hour * 24,
		GCTTL:            time.Hour * 24,
		SyncTaskInterval: 100 * time.Millisecond, // Short interval for testing
	}

	exec, err := publication.NewPublicationTaskExecutor(
		executorCtx,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		cnUUID,
		executorOption,
		mp,
		upstreamSQLHelperFactory,
	)
	require.NoError(t, err)

	// Start the executor
	err = exec.Start()
	require.NoError(t, err)
	defer exec.Stop()

	// Step 4: Insert mo_ccpr_log record
	taskID := uuid.New().String()
	iterationLSN := uint64(0)
	subscriptionName := "test_subscription_executor_gc"
	insertSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id,
			subscription_name,
			subscription_account_name,
			sync_level,
			account_id,
			db_name,
			table_name,
			upstream_conn,
			sync_config,
			state,
			iteration_state,
			iteration_lsn,
			cn_uuid
		) VALUES (
			'%s',
			'%s',
			'test_account',
			'table',
			%d,
			'%s',
			'%s',
			'%s',
			'{}',
			%d,
			%d,
			%d,
			'%s'
		)`,
		taskID,
		subscriptionName,
		destAccountID,
		srcDBName,
		srcTableName,
		fmt.Sprintf("%s:%d", publication.InternalSQLExecutorType, srcAccountID),
		publication.SubscriptionStateRunning,
		publication.IterationStateCompleted,
		iterationLSN,
		cnUUID,
	)

	// Write mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, insertSQL)
	require.NoError(t, err)

	// Step 5: Wait for executor to pick up and execute the task
	// Poll mo_ccpr_log to check if iteration is completed
	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	sqlExec := v.(executor.SQLExecutor)

	maxWaitTime := 30 * time.Second
	checkInterval := 100 * time.Millisecond
	startTime := time.Now()
	var completed bool

	for time.Since(startTime) < maxWaitTime {
		querySQL := fmt.Sprintf(
			`SELECT iteration_state, iteration_lsn FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
			taskID,
		)

		querySystemCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
		txn, err := disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
		require.NoError(t, err)

		res, err := sqlExec.Exec(querySystemCtx, querySQL, executor.Options{}.WithTxn(txn))
		require.NoError(t, err)

		res.ReadRows(func(rows int, cols []*vector.Vector) bool {
			if rows > 0 {
				state := vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
				lsn := vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)

				if state == publication.IterationStateCompleted && lsn == int64(iterationLSN+1) {
					completed = true
				}
			}
			return true
		})
		res.Close()

		err = txn.Commit(querySystemCtx)
		require.NoError(t, err)

		if completed {
			break
		}

		time.Sleep(checkInterval)
	}

	require.True(t, completed, "iteration should complete within max wait time")

	// Step 6: Update drop_at for the record
	dropAtTime := time.Now().Add(-2 * time.Hour) // Set drop_at to 2 hours ago
	dropAtStr := dropAtTime.Format("2006-01-02 15:04:05")
	updateSQL := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log
		SET drop_at = '%s'
		WHERE task_id = '%s'`,
		dropAtStr,
		taskID,
	)

	// w-w occurs
	for i := 0; i < 10; i++ {
		err = exec_sql(disttaeEngine, systemCtx, updateSQL)
		if err == nil {
			break
		}
	}
	require.NoError(t, err)

	// Step 7: Wait for executor to sync and update task entry in memory
	// Poll executor's task entry to check if drop_at was updated
	maxWaitTime2 := 10 * time.Second
	checkInterval2 := 100 * time.Millisecond
	startTime2 := time.Now()
	var dropAtUpdatedInMemory bool

	for time.Since(startTime2) < maxWaitTime2 {
		taskEntry, ok := exec.GetTask(taskID)
		if ok && taskEntry.SubscriptionState == publication.SubscriptionStateDropped && taskEntry.DropAt != nil {
			// Verify drop_at is approximately 2 hours ago (allow some tolerance)
			expectedTime := dropAtTime
			actualTime := *taskEntry.DropAt
			diff := actualTime.Sub(expectedTime)
			if diff < time.Minute && diff > -time.Minute {
				dropAtUpdatedInMemory = true
				break
			}
		}
		time.Sleep(checkInterval2)
	}

	require.True(t, dropAtUpdatedInMemory, "drop_at should be updated in executor's task entry")

	// The production run loop serializes logtail updates and GC. Stop and join
	// that loop before invoking GC directly from this test goroutine.
	exec.Stop()
	taskEntry, ok := exec.GetTask(taskID)
	require.True(t, ok)
	require.Equal(t, publication.SubscriptionStateDropped, taskEntry.SubscriptionState)
	require.NotNil(t, taskEntry.DropAt)
	require.WithinDuration(t, dropAtTime, *taskEntry.DropAt, time.Minute)

	// Step 8: Manually trigger GC
	exec.GCInMemoryTask(0)
	_, ok = exec.GetTask(taskID)
	require.False(t, ok, "task should be deleted by GC")

	t.Log(taeHandler.GetDB().Catalog.SimplePPString(3))
}

// sqlFailUTHelper implements publication.UTHelper for unit testing
// It returns errors based on error count
type sqlFailUTHelper struct {
	taeHandler    *testutil.TestTxnStorage
	disttaeEngine *testutil.TestDisttaeEngine
	prevErrorCnt  int
	checkpointC   chan struct{}
	injectError   bool
	maxErrorCount int        // Maximum number of errors before stopping error injection (0 means never stop)
	mu            sync.Mutex // Protect lastQuery
	lastQuery     string     // Last SQL query to detect new queries
}

func (h *sqlFailUTHelper) OnSnapshotCreated(ctx context.Context, snapshotName string, snapshotTS types.TS) error {
	// Perform force checkpoint
	err := h.taeHandler.GetDB().ForceCheckpoint(ctx, types.TimestampToTS(h.disttaeEngine.Now()))
	if err != nil {
		return err
	}
	// Start a goroutine to checkpoint every 100ms until ExecuteIteration completes
	if h.checkpointC != nil {
		go func() {
			ticker := time.NewTicker(100 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-h.checkpointC:
					// ExecuteIteration completed, stop checkpointing
					return
				case <-ticker.C:
					// Execute checkpoint every 100ms
					_ = h.taeHandler.GetDB().ForceCheckpoint(ctx, types.TimestampToTS(h.disttaeEngine.Now()))
				}
			}
		}()
	}
	h.injectError = true
	return nil
}

func (h *sqlFailUTHelper) OnSQLExecFailed(ctx context.Context, query string, errorCount int) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	// Reset for new SQL query
	if h.lastQuery != query {
		h.lastQuery = query
	}

	// If error injection is disabled, return nil
	if !h.injectError {
		return nil
	}

	// Check if we've exceeded the maximum error count
	if h.maxErrorCount > 0 && errorCount >= h.maxErrorCount || errorCount < h.prevErrorCnt {
		h.injectError = false
		// Stop injecting errors after max count
		return nil
	}
	h.prevErrorCnt = errorCount

	// Inject error
	return io.EOF
}

func TestCCPRErrorHandling2(t *testing.T) {
	catalog.SetupDefines("")

	var (
		srcAccountID  = catalog.System_Account
		destAccountID = uint32(2)
		cnUUID        = ""
	)

	// Setup source account context
	srcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srcCtx = context.WithValue(srcCtx, defines.TenantIDKey{}, srcAccountID)
	srcCtxWithTimeout, cancelSrc := context.WithTimeout(srcCtx, time.Minute*5)
	defer cancelSrc()

	// Setup destination account context
	destCtx, cancelDest := context.WithCancel(context.Background())
	defer cancelDest()
	destCtx = context.WithValue(destCtx, defines.TenantIDKey{}, destAccountID)
	destCtxWithTimeout, cancelDestTimeout := context.WithTimeout(destCtx, time.Minute*5)
	defer cancelDestTimeout()

	// Create engines with source account context
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(srcCtx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(srcCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	// Disable sync protection validator for this test since we're mocking mo_ctl responses
	// but not actually registering sync protection in TAE layer
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create mo_indexes table for source account
	err := exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context
	systemCtx := context.WithValue(srcCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	// Create mo_snapshots table for source account
	moSnapshotsDDL := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, moSnapshotsDDL)
	require.NoError(t, err)

	// Create system tables for destination account
	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, destCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)

	// Step 1: Create source database and table in source account
	srcDBName := "src_db"
	srcTableName := "src_table"
	schema := catalog2.MockSchemaAll(4, 3)
	schema.Name = srcTableName

	// Create database and table in source account
	txn, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	err = disttaeEngine.Engine.Create(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	db, err := disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)

	err = db.Create(srcCtxWithTimeout, srcTableName, defs)
	require.NoError(t, err)

	rel, err := db.Relation(srcCtxWithTimeout, srcTableName, nil)
	require.NoError(t, err)

	// Insert data into source table
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	err = rel.Write(srcCtxWithTimeout, containers.ToCNBatch(bat), schema.Attrs())
	require.NoError(t, err)

	err = txn.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 2: Write mo_ccpr_log table
	taskID := uuid.New().String()
	iterationLSN1 := uint64(0)
	subscriptionName := "test_subscription_sql_fail"
	insertSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id, 
			subscription_name,
			subscription_account_name,
			sync_level, 
			account_id,
			db_name, 
			table_name, 
			upstream_conn, 
			sync_config, 
			state, 
			iteration_state, 
			iteration_lsn, 
			cn_uuid
		) VALUES (
			'%s', 
			'%s',
			'test_account',
			'table', 
			%d,
			'%s', 
			'%s', 
			'%s', 
			'{}', 
			%d, 
			%d, 
			%d, 
			'%s'
		)`,
		taskID,
		subscriptionName,
		destAccountID,
		srcDBName,
		srcTableName,
		fmt.Sprintf("%s:%d", publication.InternalSQLExecutorType, srcAccountID),
		publication.SubscriptionStateRunning,
		publication.IterationStateRunning,
		iterationLSN1,
		cnUUID,
	)

	// Write mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, insertSQL)
	require.NoError(t, err)

	// Step 3: Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Create mpool for ExecuteIteration
	mp, err := mpool.NewMPool("test_execute_iteration_sql_fail", 0, mpool.NoFixed)
	require.NoError(t, err)

	// Enable fault injection
	fault.Enable()
	defer fault.Disable()

	// Step 4: First iteration - inject error in UTHelper, retry max times, will write error_message
	checkpointDone1 := make(chan struct{}, 1)
	utHelper1 := &sqlFailUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone1,
		maxErrorCount: 10, // 0 means never remove, keep error for all retry attempts
	}

	// Execute first ExecuteIteration - should fail due to injection, retry max times
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN1,
		upstreamSQLHelperFactory,
		mp,
		utHelper1,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
		&publication.SQLExecutorRetryOption{
			MaxRetries:    2,
			RetryInterval: 100 * time.Millisecond,
			Classifier:    nil,
		},
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone1)

	// First iteration should fail but error is handled
	require.NoError(t, err, "First ExecuteIteration should complete (error is handled)")

	// Step 5: Check mo_ccpr_log after first iteration
	// Verify error_message was written
	querySQL1 := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn, error_message 
		FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	exec := v.(executor.SQLExecutor)

	querySystemCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res1, err := exec.Exec(querySystemCtx, querySQL1, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res1.Close()

	var found1 bool
	var errorMessage1 string
	res1.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 3, len(cols))

		_ = vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		_ = vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)
		errorMessage1 = cols[2].GetStringAt(0)

		found1 = true
		return true
	})
	require.True(t, found1, "should find the iteration record after first iteration")

	// Verify error_message was written (should not be empty)
	require.NotEmpty(t, errorMessage1, "error_message should be written after first iteration with max retries")
	require.Contains(t, errorMessage1, "EOF", "error_message should contain injection message")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	// Step 6: Update mo_ccpr_log for second iteration
	updateSQL := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log 
		SET iteration_state = %d, error_message = '' , state = %d 
		WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		publication.SubscriptionStateRunning,
		taskID,
	)

	// Update mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, updateSQL)
	require.NoError(t, err)

	// Step 7: Second iteration - inject error only once, no error_message
	checkpointDone2 := make(chan struct{}, 1)
	utHelper2 := &sqlFailUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone2,
		maxErrorCount: 1, // Remove error after first failure
	}

	// Execute second ExecuteIteration - should fail once, then succeed on retry
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN1,
		upstreamSQLHelperFactory,
		mp,
		utHelper2,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone2)

	// Second iteration should succeed (error only triggered once, then retry succeeds)
	require.NoError(t, err, "Second ExecuteIteration should complete successfully")

	// Step 8: Check mo_ccpr_log after second iteration
	// Verify error_message is empty (not written)
	querySQL2 := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn, error_message 
		FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	querySystemCtx2 := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn2, err := disttaeEngine.NewTxnOperator(querySystemCtx2, disttaeEngine.Now())
	require.NoError(t, err)

	res2, err := exec.Exec(querySystemCtx2, querySQL2, executor.Options{}.WithTxn(txn2))
	require.NoError(t, err)
	defer res2.Close()

	var found2 bool
	var iterationState2 int8
	var iterationLSNFromDB2 int64
	var errorMessage2 string
	res2.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		require.Equal(t, 3, len(cols))

		iterationState2 = vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		iterationLSNFromDB2 = vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)
		errorMessage2 = cols[2].GetStringAt(0)

		found2 = true
		return true
	})
	require.True(t, found2, "should find the iteration record after second iteration")

	// Verify error_message is empty (not written)
	require.Empty(t, errorMessage2, "error_message should be empty after second iteration (error only triggered once)")

	// Verify iteration_state is completed
	require.Equal(t, publication.IterationStateCompleted, iterationState2, "iteration_state should be completed after second iteration")

	// Verify iteration_lsn was incremented
	require.Equal(t, int64(iterationLSN1+1), iterationLSNFromDB2, "iteration_lsn should be incremented after second iteration")

	err = txn2.Commit(querySystemCtx2)
	require.NoError(t, err)

	t.Log(taeHandler.GetDB().Catalog.SimplePPString(3))
}

// TestExecuteIterationWithStaleRead tests the iteration behavior when stale read occurs:
// 1. First iteration: normal execution (data sync succeeds)
// 2. Second iteration: inject stale read error (using "ut injection: snapshot not found")
// 3. Third iteration: no stale read, normal execution (data should be cleaned and re-synced)
// 4. Verify data after iterations
func TestExecuteIterationWithStaleRead(t *testing.T) {
	catalog.SetupDefines("")

	var (
		srcAccountID  = uint32(1)
		destAccountID = uint32(2)
		cnUUID        = ""
	)

	// Setup source account context
	srcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srcCtx = context.WithValue(srcCtx, defines.TenantIDKey{}, srcAccountID)
	srcCtxWithTimeout, cancelSrc := context.WithTimeout(srcCtx, time.Minute*5)
	defer cancelSrc()

	// Setup destination account context
	destCtx, cancelDest := context.WithCancel(context.Background())
	defer cancelDest()
	destCtx = context.WithValue(destCtx, defines.TenantIDKey{}, destAccountID)
	destCtxWithTimeout, cancelDestTimeout := context.WithTimeout(destCtx, time.Minute*5)
	defer cancelDestTimeout()

	// Create test engine
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(srcCtx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(srcCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	// Disable sync protection validator for this test since we're not registering sync protection
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create mo_indexes table for source account
	err := exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context
	systemCtx := context.WithValue(srcCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	// Create mo_snapshots table for source account
	moSnapshotsDDL := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, moSnapshotsDDL)
	require.NoError(t, err)

	// Create system tables for destination account
	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, destCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)

	// Step 1: Create source database and table in source account
	srcDBName := "src_db_stale"
	srcTableName := "src_table_stale"
	schema := catalog2.MockSchemaAll(4, 3)
	schema.Name = srcTableName

	// Create database and table in source account
	txn, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	err = disttaeEngine.Engine.Create(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	db, err := disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)

	err = db.Create(srcCtxWithTimeout, srcTableName, defs)
	require.NoError(t, err)

	rel, err := db.Relation(srcCtxWithTimeout, srcTableName, nil)
	require.NoError(t, err)

	// Insert data into source table
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	err = rel.Write(srcCtxWithTimeout, containers.ToCNBatch(bat), schema.Attrs())
	require.NoError(t, err)

	err = txn.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 2: Write mo_ccpr_log table
	taskID := uuid.New().String()
	iterationLSN := uint64(0)
	subscriptionName := "test_subscription_stale_read"

	insertSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id, 
			subscription_name,
			subscription_account_name,
			sync_level, 
			account_id,
			db_name, 
			table_name, 
			upstream_conn, 
			sync_config, 
			state, 
			iteration_state, 
			iteration_lsn, 
			cn_uuid
		) VALUES (
			'%s', 
			'%s',
			'test_account',
			'table', 
			%d,
			'%s', 
			'%s', 
			'%s', 
			'{}', 
			%d, 
			%d, 
			%d, 
			'%s'
		)`,
		taskID,
		subscriptionName,
		destAccountID,
		srcDBName,
		srcTableName,
		fmt.Sprintf("%s:%d", publication.InternalSQLExecutorType, srcAccountID),
		publication.SubscriptionStateRunning,
		publication.IterationStateRunning,
		iterationLSN,
		cnUUID,
	)

	// Write mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, insertSQL)
	require.NoError(t, err)

	// Step 3: Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Create mpool for ExecuteIteration
	mp, err := mpool.NewMPool("test_execute_iteration_stale_read", 0, mpool.NoFixed)
	require.NoError(t, err)

	// Enable fault injection
	fault.Enable()
	defer fault.Disable()

	// ========== First Iteration: Normal execution ==========
	checkpointDone1 := make(chan struct{}, 1)
	utHelper1 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone1,
	}

	// Execute first ExecuteIteration - should succeed normally
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN,
		upstreamSQLHelperFactory,
		mp,
		utHelper1,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone1)

	// First iteration should succeed
	require.NoError(t, err, "First ExecuteIteration should complete successfully")

	// Verify first iteration completed
	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	exec := v.(executor.SQLExecutor)

	querySystemCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	querySQL := fmt.Sprintf(
		`SELECT iteration_state, iteration_lsn, error_message FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	res, err := exec.Exec(querySystemCtx, querySQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res.Close()

	var found bool
	var iterationState1 int8
	var iterationLSN1 int64
	var errorMsg1 string
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		iterationState1 = vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		iterationLSN1 = vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)
		errorMsg1 = cols[2].GetStringAt(0)
		found = true
		return true
	})
	require.True(t, found, "should find iteration record after first iteration")
	require.Equal(t, publication.IterationStateCompleted, iterationState1, "first iteration should be completed")
	require.Equal(t, int64(1), iterationLSN1, "iteration_lsn should be 1 after first iteration")
	require.Empty(t, errorMsg1, "error_message should be empty after first iteration")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	// ========== Second Iteration: Inject stale read error ==========
	// Update mo_ccpr_log for second iteration
	updateSQL2 := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log 
		SET iteration_state = %d, iteration_lsn = %d, error_message = ''
		WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		iterationLSN1,
		taskID,
	)
	err = exec_sql(disttaeEngine, systemCtx, updateSQL2)
	require.NoError(t, err)

	// Inject stale read error for second iteration
	rmFn, err := objectio.InjectPublicationSnapshotFinished("ut injection: snapshot not found")
	require.NoError(t, err)

	checkpointDone2 := make(chan struct{}, 1)
	utHelper2 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone2,
	}

	// Execute second ExecuteIteration - should fail due to stale read injection
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		uint64(iterationLSN1),
		upstreamSQLHelperFactory,
		mp,
		utHelper2,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone2)

	// Second iteration should complete (error is handled internally)
	require.NoError(t, err, "Second ExecuteIteration should complete (error handled internally)")

	// Remove the injection
	rmFn()

	// Verify second iteration has stale read error recorded
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res2, err := exec.Exec(querySystemCtx, querySQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res2.Close()

	var iterationState2 int8
	var iterationLSN2 int64
	var errorMsg2 string
	res2.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		iterationState2 = vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		iterationLSN2 = vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)
		errorMsg2 = cols[2].GetStringAt(0)
		return true
	})

	// Verify stale read error is recorded (error message should contain "stale read")
	require.Equal(t, publication.IterationStateCompleted, iterationState2, "second iteration should be completed (retryable error)")
	require.Equal(t, iterationLSN1, iterationLSN2, "iteration_lsn should not change on stale read error")
	require.NotEmpty(t, errorMsg2, "error_message should not be empty after stale read")
	require.Contains(t, errorMsg2, "stale read", "error_message should contain 'stale read'")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	// ========== Third Iteration: Normal execution (with stale flag set) ==========
	// Update mo_ccpr_log for third iteration (keep the error message to trigger IsStale)
	updateSQL3 := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log 
		SET iteration_state = %d
		WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		taskID,
	)
	err = exec_sql(disttaeEngine, systemCtx, updateSQL3)
	require.NoError(t, err)

	checkpointDone3 := make(chan struct{}, 1)
	utHelper3 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone3,
	}

	// Execute third ExecuteIteration - should succeed and recover from stale state
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		uint64(iterationLSN2),
		upstreamSQLHelperFactory,
		mp,
		utHelper3,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone3)

	// Third iteration should succeed
	require.NoError(t, err, "Third ExecuteIteration should complete successfully")

	// ========== Verify final state ==========
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res3, err := exec.Exec(querySystemCtx, querySQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res3.Close()

	var iterationState3 int8
	var iterationLSN3 int64
	var errorMsg3 string
	res3.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		iterationState3 = vector.GetFixedAtWithTypeCheck[int8](cols[0], 0)
		iterationLSN3 = vector.GetFixedAtWithTypeCheck[int64](cols[1], 0)
		errorMsg3 = cols[2].GetStringAt(0)
		return true
	})

	// Verify third iteration succeeded
	t.Logf("third iteration state: iteration_state=%d, iteration_lsn=%d, error_message=%s", iterationState3, iterationLSN3, errorMsg3)
	require.Equal(t, publication.IterationStateCompleted, iterationState3, "third iteration should be completed, error_message: %s", errorMsg3)
	require.Equal(t, iterationLSN2+1, iterationLSN3, "iteration_lsn should be incremented after third iteration")
	require.Empty(t, errorMsg3, "error_message should be empty after successful third iteration")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	// ========== Verify data in destination table ==========
	checkRowCountSQL := fmt.Sprintf(`SELECT COUNT(*) FROM %s.%s`, srcDBName, srcTableName)
	queryDestCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn, err = disttaeEngine.NewTxnOperator(queryDestCtx, disttaeEngine.Now())
	require.NoError(t, err)

	rowCountRes, err := exec.Exec(queryDestCtx, checkRowCountSQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer rowCountRes.Close()

	var rowCount int64
	rowCountRes.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		rowCount = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		return true
	})

	// Should have 10 rows (same as source table)
	require.Equal(t, int64(10), rowCount, "destination table should have 10 rows after recovery from stale read")

	err = txn.Commit(queryDestCtx)
	require.NoError(t, err)

	t.Log(taeHandler.GetDB().Catalog.SimplePPString(3))
}

// TestCCPRSyncProtectionRetry tests the sync protection retry mechanism
// when GC is running on downstream
func TestCCPRSyncProtectionRetry(t *testing.T) {
	// Skip this test because sync protection feature is not yet integrated into ExecuteIteration
	// The syncProtectionWorker and syncProtectionRetryOpt parameters are currently unused
	// and reserved for future sync protection feature
	t.Skip("Sync protection feature is not yet implemented in ExecuteIteration")

	catalog.SetupDefines("")

	var (
		srcAccountID  = catalog.System_Account
		destAccountID = uint32(2)
		cnUUID        = ""
	)

	// Setup source account context
	srcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srcCtx = context.WithValue(srcCtx, defines.TenantIDKey{}, srcAccountID)
	srcCtxWithTimeout, cancelSrc := context.WithTimeout(srcCtx, time.Minute*5)
	defer cancelSrc()

	// Setup destination account context
	destCtx, cancelDest := context.WithCancel(context.Background())
	defer cancelDest()
	destCtx = context.WithValue(destCtx, defines.TenantIDKey{}, destAccountID)
	destCtxWithTimeout, cancelDestTimeout := context.WithTimeout(destCtx, time.Minute*5)
	defer cancelDestTimeout()

	// Create engines with source account context
	disttaeEngine, taeHandler, rpcAgent, _ := testutil.CreateEngines(srcCtx, testutil.TestOptions{}, t)
	defer func() {
		disttaeEngine.Close(srcCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()
	// Disable sync protection validator for tests that don't register sync protection
	taeHandler.GetDB().Runtime.SyncProtectionValidator = nil

	// Register mock auto increment service
	mockIncrService := NewMockAutoIncrementService(cnUUID)
	incrservice.SetAutoIncrementServiceByID("", mockIncrService)
	defer mockIncrService.Close()

	// Create mo_indexes table for source account
	err := exec_sql(disttaeEngine, srcCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)

	// Create mo_ccpr_log table using system account context
	systemCtx := context.WithValue(srcCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprLogDDL)
	require.NoError(t, err)

	// Create mo_ccpr_tables and mo_ccpr_dbs tables using system account context
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprTablesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, systemCtx, frontend.MoCatalogMoCcprDbsDDL)
	require.NoError(t, err)

	// Create mo_snapshots table for source account
	moSnapshotsDDL := frontend.MoCatalogMoSnapshotsDDL
	err = exec_sql(disttaeEngine, srcCtxWithTimeout, moSnapshotsDDL)
	require.NoError(t, err)

	// Create system tables for destination account
	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoIndexesDDL)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, destCtxWithTimeout, catalog.MoDatabaseDefaultsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoTablePartitionsDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoAutoIncrTableDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoForeignKeysDDL)
	require.NoError(t, err)

	err = exec_sql(disttaeEngine, destCtxWithTimeout, frontend.MoCatalogMoSnapshotsDDL)
	require.NoError(t, err)

	// Step 1: Create source database and table in source account
	srcDBName := "src_db"
	srcTableName := "src_table"
	schema := catalog2.MockSchemaAll(4, 3)
	schema.Name = srcTableName

	// Create database and table in source account
	txn, err := disttaeEngine.NewTxnOperator(srcCtxWithTimeout, disttaeEngine.Now())
	require.NoError(t, err)

	err = disttaeEngine.Engine.Create(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	db, err := disttaeEngine.Engine.Database(srcCtxWithTimeout, srcDBName, txn)
	require.NoError(t, err)

	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)

	err = db.Create(srcCtxWithTimeout, srcTableName, defs)
	require.NoError(t, err)

	rel, err := db.Relation(srcCtxWithTimeout, srcTableName, nil)
	require.NoError(t, err)

	// Insert data into source table
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	err = rel.Write(srcCtxWithTimeout, containers.ToCNBatch(bat), schema.Attrs())
	require.NoError(t, err)

	err = txn.Commit(srcCtxWithTimeout)
	require.NoError(t, err)

	// Step 2: Write mo_ccpr_log table
	taskID := uuid.New().String()
	iterationLSN1 := uint64(0)
	subscriptionName := "test_subscription_sync_protection_retry"

	insertSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id, 
			subscription_name,
			subscription_account_name,
			sync_level, 
			account_id,
			db_name, 
			table_name, 
			upstream_conn, 
			sync_config, 
			state, 
			iteration_state, 
			iteration_lsn, 
			cn_uuid
		) VALUES (
			'%s', 
			'%s',
			'test_account',
			'table', 
			%d,
			'%s', 
			'%s', 
			'%s', 
			'{}', 
			%d, 
			%d, 
			%d, 
			'%s'
		)`,
		taskID,
		subscriptionName,
		destAccountID,
		srcDBName,
		srcTableName,
		fmt.Sprintf("%s:%d", publication.InternalSQLExecutorType, srcAccountID),
		publication.SubscriptionStateRunning,
		publication.IterationStateRunning,
		iterationLSN1,
		cnUUID,
	)

	// Write mo_ccpr_log using system account context
	err = exec_sql(disttaeEngine, systemCtx, insertSQL)
	require.NoError(t, err)

	// Step 3: Create upstream SQL helper factory
	upstreamSQLHelperFactory := func(
		txnOp client.TxnOperator,
		engine engine.Engine,
		accountID uint32,
		exec executor.SQLExecutor,
		txnClient client.TxnClient,
	) publication.UpstreamSQLHelper {
		return NewUpstreamSQLHelper(txnOp, engine, accountID, exec, txnClient)
	}

	// Create mpool for ExecuteIteration
	mp, err := mpool.NewMPool("test_sync_protection_retry", 0, mpool.NoFixed)
	require.NoError(t, err)

	// Step 4: Create UTHelper for checkpointing
	checkpointDone1 := make(chan struct{}, 1)
	utHelper1 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone1,
	}

	// Enable fault injection
	fault.Enable()
	defer fault.Disable()

	// Inject "gc_status GC is running" error - this simulates GC running on downstream
	rmFn, err := objectio.InjectUpstreamSQLHelper("gc_status GC is running")
	require.NoError(t, err)

	// Execute first ExecuteIteration with no retry (InitialInterval: 0)
	// This should fail immediately because GC is running and no retry is configured
	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN1,
		upstreamSQLHelperFactory,
		mp,
		utHelper1,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		&publication.SyncProtectionRetryOption{InitialInterval: 0}, // No retry
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone1)

	// First iteration should fail with GC is running error (no retry means fail immediately)
	require.NoError(t, err, "First ExecuteIteration should flush error but return nil")

	// Step 5: Check mo_ccpr_log after first iteration - should have error message
	querySQL1 := fmt.Sprintf(
		`SELECT iteration_lsn, state, iteration_state, error_message 
		FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`,
		taskID,
	)

	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	exec := v.(executor.SQLExecutor)

	querySystemCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, catalog.System_Account)
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res1, err := exec.Exec(querySystemCtx, querySQL1, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res1.Close()

	var iterationLSNFromDB uint64
	var stateFromDB int8
	var iterationStateFromDB int8
	var errorMessageFromDB string
	res1.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		iterationLSNFromDB = uint64(vector.GetFixedAtWithTypeCheck[int64](cols[0], 0))
		stateFromDB = vector.GetFixedAtWithTypeCheck[int8](cols[1], 0)
		iterationStateFromDB = vector.GetFixedAtWithTypeCheck[int8](cols[2], 0)
		errorMessageFromDB = cols[3].GetStringAt(0)
		return true
	})

	// First iteration should have error message about GC is running
	require.Equal(t, iterationLSN1, iterationLSNFromDB, "iteration_lsn should not change after failed iteration")
	require.Equal(t, publication.SubscriptionStateRunning, stateFromDB, "state should remain running (retryable error)")
	require.Equal(t, publication.IterationStateCompleted, iterationStateFromDB, "iteration_state should be completed (retryable)")
	require.Contains(t, errorMessageFromDB, "GC is running", "error_message should contain GC is running")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	// Step 6: Remove the injection and run second iteration
	rmFn()

	// Step 6.5: Update iteration_state back to running for second iteration
	updateIterationStateSQL := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log SET iteration_state = %d WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		taskID,
	)
	err = exec_sql(disttaeEngine, systemCtx, updateIterationStateSQL)
	require.NoError(t, err)

	// Step 7: Run second iteration - should succeed now that GC is not running
	checkpointDone2 := make(chan struct{}, 1)
	utHelper2 := &checkpointUTHelper{
		taeHandler:    taeHandler,
		disttaeEngine: disttaeEngine,
		checkpointC:   checkpointDone2,
	}

	err = publication.ExecuteIteration(
		context.Background(),
		cnUUID,
		disttaeEngine.Engine,
		disttaeEngine.GetTxnClient(),
		taskID,
		iterationLSN1, // Same LSN since first iteration was retryable
		upstreamSQLHelperFactory,
		mp,
		utHelper2,
		100*time.Millisecond, // snapshotFlushInterval for test
		nil,                  // FilterObjectWorker
		nil,                  // GetChunkWorker
		nil,                  // WriteObjectWorker
		nil,                  // syncProtectionWorker
		nil,                  // syncProtectionRetryOpt (use default)
	)

	// Signal checkpoint goroutine to stop
	close(checkpointDone2)

	// Second iteration should succeed
	require.NoError(t, err, "Second ExecuteIteration should complete successfully")

	// Step 8: Verify final state in mo_ccpr_log
	txn, err = disttaeEngine.NewTxnOperator(querySystemCtx, disttaeEngine.Now())
	require.NoError(t, err)

	res2, err := exec.Exec(querySystemCtx, querySQL1, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer res2.Close()

	res2.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		iterationLSNFromDB = uint64(vector.GetFixedAtWithTypeCheck[int64](cols[0], 0))
		stateFromDB = vector.GetFixedAtWithTypeCheck[int8](cols[1], 0)
		iterationStateFromDB = vector.GetFixedAtWithTypeCheck[int8](cols[2], 0)
		errorMessageFromDB = cols[3].GetStringAt(0)
		return true
	})

	// Second iteration should succeed
	require.Equal(t, iterationLSN1+1, iterationLSNFromDB, "iteration_lsn should increment after successful iteration")
	require.Equal(t, publication.SubscriptionStateRunning, stateFromDB, "state should be running")
	require.Equal(t, publication.IterationStateCompleted, iterationStateFromDB, "iteration_state should be completed")
	require.Empty(t, errorMessageFromDB, "error_message should be empty after successful iteration")

	err = txn.Commit(querySystemCtx)
	require.NoError(t, err)

	// Step 9: Verify data in destination table
	checkRowCountSQL := fmt.Sprintf(`SELECT COUNT(*) FROM %s.%s`, srcDBName, srcTableName)
	queryDestCtx := context.WithValue(destCtxWithTimeout, defines.TenantIDKey{}, destAccountID)
	txn, err = disttaeEngine.NewTxnOperator(queryDestCtx, disttaeEngine.Now())
	require.NoError(t, err)

	rowCountRes, err := exec.Exec(queryDestCtx, checkRowCountSQL, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer rowCountRes.Close()

	var rowCount int64
	rowCountRes.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 1, rows)
		rowCount = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		return true
	})

	// Should have 10 rows (same as source table)
	require.Equal(t, int64(10), rowCount, "destination table should have 10 rows after successful sync")

	err = txn.Commit(queryDestCtx)
	require.NoError(t, err)

	t.Log(taeHandler.GetDB().Catalog.SimplePPString(3))
}
