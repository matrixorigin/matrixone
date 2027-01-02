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
	"github.com/matrixorigin/matrixone/pkg/publication"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	catalog2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/test/testutil"
	"github.com/stretchr/testify/require"
)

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
	err = rel.Write(srcCtxWithTimeout, bat.AsBatch(), schema.Attrs())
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
