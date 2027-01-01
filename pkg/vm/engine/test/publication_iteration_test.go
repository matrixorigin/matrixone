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
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/publication"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	catalog2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	testutil2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/test/testutil"
	"github.com/stretchr/testify/require"
)

// Each test owns its engines. Iterations within a test share the source,
// destination and subscription, including persisted state after a failure.
type publicationFixture struct {
	t             *testing.T
	engine        *testutil.TestDisttaeEngine
	tae           *testutil.TestTxnStorage
	src, dst, sys context.Context
	account       uint32
	taskID        string
	mp            *mpool.MPool
}

const publicationDestination = uint32(2)

func newPublicationFixture(t *testing.T, source uint32) *publicationFixture {
	t.Helper()
	catalog.SetupDefines("")
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	sourceCtx := context.WithValue(ctx, defines.TenantIDKey{}, source)
	e, tae, agent, _ := testutil.CreateEngines(sourceCtx, testutil.TestOptions{}, t)
	t.Cleanup(func() {
		e.Close(sourceCtx)
		tae.Close(true)
		agent.Close()
	})
	// The test engine has no TN sync protection service.
	tae.GetDB().Runtime.SyncProtectionValidator = nil
	incr := NewMockAutoIncrementService("")
	rt := runtime.ServiceRuntime("")
	previous, present := rt.GetGlobalVariables(runtime.AutoIncrementService)
	incrservice.SetAutoIncrementServiceByID("", incr)
	t.Cleanup(func() {
		if rt.CompareAndDeleteGlobalVariables(runtime.AutoIncrementService, incr) && present {
			rt.SetGlobalVariables(runtime.AutoIncrementService, previous)
		}
		incr.Close()
	})
	mp, err := mpool.NewMPool(t.Name(), 0, mpool.NoFixed)
	require.NoError(t, err)
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	timeoutCtx, stop := context.WithTimeout(ctx, 5*time.Minute)
	t.Cleanup(stop)
	tenant := func(id uint32) context.Context {
		return context.WithValue(timeoutCtx, defines.TenantIDKey{}, id)
	}
	return &publicationFixture{t: t, engine: e, tae: tae, src: tenant(source), dst: tenant(publicationDestination),
		sys: tenant(catalog.System_Account), account: source, taskID: uuid.NewString(), mp: mp}
}

func (f *publicationFixture) exec(ctx context.Context, statements ...string) {
	f.t.Helper()
	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(f.t, ok)
	for _, stmt := range statements {
		result, err := v.(executor.SQLExecutor).Exec(ctx, stmt, executor.Options{})
		require.NoError(f.t, err, "%s", stmt)
		result.Close()
	}
}

func (f *publicationFixture) createLogTables() {
	f.t.Helper()
	f.exec(f.sys, frontend.MoCatalogMoCcprLogDDL, frontend.MoCatalogMoCcprTablesDDL, frontend.MoCatalogMoCcprDbsDDL)
}

func (f *publicationFixture) createTableCatalog(ctx context.Context) {
	f.t.Helper()
	f.exec(ctx, frontend.MoCatalogMoIndexesDDL, frontend.MoCatalogMoTablePartitionsDDL,
		frontend.MoCatalogMoAutoIncrTableDDL, frontend.MoCatalogMoForeignKeysDDL, frontend.MoCatalogMoSnapshotsDDL)
}

func (f *publicationFixture) createCatalogs() {
	f.t.Helper()
	f.exec(f.src, frontend.MoCatalogMoIndexesDDL)
	if f.account != catalog.System_Account {
		f.exec(f.sys, frontend.MoCatalogMoIndexesDDL)
	}
	f.createLogTables()
	f.exec(f.src, frontend.MoCatalogMoSnapshotsDDL)
	f.createTableCatalog(f.dst)
}

// Seed the same ten rows before exercising replication, DDL or retries.
func (f *publicationFixture) seedTable(dbName, tableName string) (*catalog2.Schema, *containers.Batch) {
	t, ctx := f.t, f.src
	t.Helper()
	schema := catalog2.MockSchemaAll(4, 3)
	schema.Name = tableName
	txn, err := f.engine.NewTxnOperator(ctx, f.engine.Now())
	require.NoError(t, err)
	defer func() {
		if txn.Status() == pbtxn.TxnStatus_Active {
			_ = txn.Rollback(ctx)
		}
	}()
	require.NoError(t, f.engine.Engine.Create(ctx, dbName, txn))
	db, err := f.engine.Engine.Database(ctx, dbName, txn)
	require.NoError(t, err)
	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)
	require.NoError(t, db.Create(ctx, tableName, defs))
	rel, err := db.Relation(ctx, tableName, nil)
	require.NoError(t, err)
	bat := catalog2.MockBatch(schema, 10)
	t.Cleanup(bat.Close)
	require.NoError(t, rel.Write(ctx, containers.ToCNBatch(bat)))
	require.NoError(t, txn.Commit(ctx))
	return schema, bat
}

func (f *publicationFixture) dropSourceTable(dbName, tableName string) {
	t := f.t
	t.Helper()
	txn, err := f.engine.NewTxnOperator(f.src, f.engine.Now())
	require.NoError(t, err)
	defer func() {
		if txn.Status() == pbtxn.TxnStatus_Active {
			_ = txn.Rollback(f.src)
		}
	}()
	db, err := f.engine.Engine.Database(f.src, dbName, txn)
	require.NoError(t, err)
	require.NoError(t, db.Delete(f.src, tableName))
	require.NoError(t, txn.Commit(f.src))
}

func (f *publicationFixture) subscribe(name, level, db, table string) {
	f.t.Helper()
	f.exec(f.sys, fmt.Sprintf(`INSERT INTO mo_catalog.mo_ccpr_log
		(task_id, subscription_name, subscription_account_name, sync_level, account_id,
		 db_name, table_name, upstream_conn, sync_config, state, iteration_state, iteration_lsn, cn_uuid)
		VALUES ('%s', '%s', 'test_account', '%s', %d, '%s', '%s', '%s:%d', '{}', %d, %d, 0, '')`,
		f.taskID, name, level, publicationDestination, db, table, publication.InternalSQLExecutorType, f.account,
		publication.SubscriptionStateRunning, publication.IterationStateRunning))
}

func testUpstreamSQLHelper(txn client.TxnOperator, eng engine.Engine, id uint32, exec executor.SQLExecutor, tc client.TxnClient) publication.UpstreamSQLHelper {
	return NewUpstreamSQLHelper(txn, eng, id, exec, tc)
}

type checkpointUTHelper struct {
	f    *publicationFixture
	done chan struct{}
	wg   sync.WaitGroup
}

func (h *checkpointUTHelper) OnSnapshotCreated(ctx context.Context, _ string, _ types.TS) error {
	checkpoint := func() error { return h.f.tae.GetDB().ForceCheckpoint(ctx, types.TimestampToTS(h.f.engine.Now())) }
	if err := checkpoint(); err != nil {
		return err
	}
	h.wg.Go(func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-h.done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = checkpoint()
			}
		}
	})
	return nil
}

func (*checkpointUTHelper) OnSQLExecFailed(context.Context, string, int) error { return nil }

func (f *publicationFixture) iterate(lsn uint64) error {
	return f.run(lsn, nil, nil)
}

func (f *publicationFixture) run(lsn uint64, failures *sqlFailUTHelper, protection *publication.SyncProtectionRetryOption, retry ...*publication.SQLExecutorRetryOption) error {
	h := &checkpointUTHelper{f: f, done: make(chan struct{})}
	defer func() {
		close(h.done)
		h.wg.Wait()
	}()
	var hook publication.UTHelper = h
	if failures != nil {
		failures.checkpointUTHelper = h
		hook = failures
	}
	return publication.ExecuteIteration(context.Background(), "", f.engine.Engine, f.engine.GetTxnClient(),
		f.taskID, lsn, testUpstreamSQLHelper, f.mp, hook, 100*time.Millisecond, nil, nil, nil, nil, protection, retry...)
}

type iterationRecord struct {
	lsn              int64
	state, iteration int8
	message          string
}

func (f *publicationFixture) queryOne(ctx context.Context, sql string, width int, read func([]*vector.Vector)) {
	t := f.t
	t.Helper()
	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	txn, err := f.engine.NewTxnOperator(ctx, f.engine.Now())
	require.NoError(t, err)
	defer func() {
		if txn.Status() == pbtxn.TxnStatus_Active {
			_ = txn.Rollback(ctx)
		}
	}()
	result, err := v.(executor.SQLExecutor).Exec(ctx, sql, executor.Options{}.WithTxn(txn))
	require.NoError(t, err)
	defer result.Close()
	seen := false
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.False(t, seen, "multiple batches for %s", sql)
		require.Equal(t, 1, rows, "%s", sql)
		require.Len(t, cols, width)
		read(cols)
		seen = true
		return true
	})
	require.True(t, seen, "no result for %s", sql)
	require.NoError(t, txn.Commit(ctx))
}

func (f *publicationFixture) record() iterationRecord {
	f.t.Helper()
	var r iterationRecord
	f.queryOne(f.sys, fmt.Sprintf(`SELECT iteration_lsn, state, iteration_state, error_message
		FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`, f.taskID), 4, func(cols []*vector.Vector) {
		r.lsn = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		r.state = vector.GetFixedAtWithTypeCheck[int8](cols[1], 0)
		r.iteration = vector.GetFixedAtWithTypeCheck[int8](cols[2], 0)
		r.message = strings.Clone(cols[3].GetStringAt(0))
	})
	return r
}

func (f *publicationFixture) requireCompleted(lsn uint64) iterationRecord {
	f.t.Helper()
	r := f.record()
	require.Equal(f.t, publication.IterationStateCompleted, r.iteration, "%s", r.message)
	require.Equal(f.t, int64(lsn+1), r.lsn)
	require.Empty(f.t, r.message)
	return r
}

func (f *publicationFixture) startIteration(lsn uint64) {
	f.t.Helper()
	f.exec(f.sys, fmt.Sprintf(`UPDATE mo_catalog.mo_ccpr_log
		SET iteration_state = %d, iteration_lsn = %d WHERE task_id = '%s'`,
		publication.IterationStateRunning, lsn, f.taskID))
}

func (f *publicationFixture) destinationCount(sql string) int64 {
	f.t.Helper()
	var count int64
	f.queryOne(f.dst, sql, 1, func(cols []*vector.Vector) {
		count = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
	})
	return count
}

func (f *publicationFixture) requireRows(db, table string, want int64) {
	f.t.Helper()
	require.Equal(f.t, want, f.destinationCount(fmt.Sprintf("SELECT COUNT(*) FROM %s.%s", db, table)), "%s.%s", db, table)
}

func (f *publicationFixture) requireTableCount(db, table string, want int64) {
	f.t.Helper()
	require.Equal(f.t, want, f.destinationCount(fmt.Sprintf(`SELECT COUNT(*) FROM mo_catalog.mo_tables
		WHERE reldatabase = '%s' AND relname = '%s'`, db, table)), "%s.%s", db, table)
}

func (f *publicationFixture) injectSnapshotFailure(lsn uint64, msg string) {
	f.t.Helper()
	remove, err := objectio.InjectPublicationSnapshotFinished(msg)
	require.NoError(f.t, err)
	defer remove()
	require.NoError(f.t, f.iterate(lsn))
}

func TestExecuteIteration1(t *testing.T) {
	enableWorkspaceDebugWithoutConsoleForTest(t)
	f := newPublicationFixture(t, catalog.System_Account)
	f.createCatalogs()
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
	f.exec(f.sys, moAccountDDL)

	// Insert test_account into mo_account (maps to publicationDestination)
	insertAccountSQL := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_account (account_id, account_name, status, created_time, comments, version)
		VALUES (%d, 'test_account', 'open', now(), 'test account', 0)`,
		publicationDestination,
	)
	f.exec(f.sys, insertAccountSQL)

	srcDBName := "src_db"
	srcTableName := "src_table"
	schema, bat := f.seedTable(srcDBName, srcTableName)
	iterationLSN := uint64(0)
	f.subscribe("test_subscription", "table", srcDBName, srcTableName)

	require.NoError(t, f.iterate(iterationLSN))
	f.requireCompleted(iterationLSN)
	f.requireRows(srcDBName, srcTableName, 10)

	// Execute second iteration without inserting new data
	iterationLSN2 := uint64(1)
	f.startIteration(iterationLSN2)
	require.NoError(t, f.iterate(iterationLSN2))
	f.requireCompleted(iterationLSN2)
	f.requireRows(srcDBName, srcTableName, 10)

	// Delete some rows from source table
	txn4, taeRel := testutil2.GetRelation(t, f.account, f.tae.GetDB(), srcDBName, srcTableName)
	for row := range 3 {
		pk := bat.Vecs[schema.GetPrimaryKey().Idx].Get(row)
		require.NoError(t, taeRel.DeleteByFilter(f.src, handle.NewEQFilter(pk)))
	}

	require.NoError(t, txn4.Commit(f.src))

	iterationLSN3 := uint64(2)
	f.startIteration(iterationLSN3)
	require.NoError(t, f.iterate(iterationLSN3))
	f.requireCompleted(iterationLSN3)
	f.requireRows(srcDBName, srcTableName, 7)

	// Try to drop destination table - should fail due to CCPR protection
	dropTableSQL := fmt.Sprintf(`DROP TABLE %s.%s`, srcDBName, srcTableName)
	err := exec_sql(f.engine, f.dst, dropTableSQL)
	require.Error(t, err, "DROP TABLE on CCPR destination table should fail")
}

func TestExecuteIterationDatabaseLevel(t *testing.T) {
	enableWorkspaceDebugWithoutConsoleForTest(t)
	f := newPublicationFixture(t, catalog.System_Account)
	f.createCatalogs()
	srcDBName := "src_db"
	srcTable1Name := "src_table1"
	srcTable2Name := "src_table2"
	schema1 := catalog2.MockSchemaAll(4, 3)
	schema1.Name = srcTable1Name
	schema2 := catalog2.MockSchemaAll(5, 4)
	schema2.Name = srcTable2Name

	// Create database and tables in source account
	txn, err := f.engine.NewTxnOperator(f.src, f.engine.Now())
	require.NoError(t, err)

	err = f.engine.Engine.Create(f.src, srcDBName, txn)
	require.NoError(t, err)

	db, err := f.engine.Engine.Database(f.src, srcDBName, txn)
	require.NoError(t, err)

	// Create first table
	defs1, err := testutil.EngineTableDefBySchema(schema1)
	require.NoError(t, err)

	err = db.Create(f.src, srcTable1Name, defs1)
	require.NoError(t, err)

	rel1, err := db.Relation(f.src, srcTable1Name, nil)
	require.NoError(t, err)

	// Insert data into first source table
	// Create a batch with 10 rows
	bat1 := catalog2.MockBatch(schema1, 10)
	defer bat1.Close()
	err = rel1.Write(f.src, containers.ToCNBatch(bat1))
	require.NoError(t, err)

	// Create second table
	defs2, err := testutil.EngineTableDefBySchema(schema2)
	require.NoError(t, err)

	err = db.Create(f.src, srcTable2Name, defs2)
	require.NoError(t, err)

	rel2, err := db.Relation(f.src, srcTable2Name, nil)
	require.NoError(t, err)

	// Insert data into second source table
	// Create a batch with 15 rows
	bat2 := catalog2.MockBatch(schema2, 15)
	defer bat2.Close()
	err = rel2.Write(f.src, containers.ToCNBatch(bat2))
	require.NoError(t, err)

	err = txn.Commit(f.src)
	require.NoError(t, err)

	iterationLSN := uint64(0)
	f.subscribe("test_subscription_db", "database", srcDBName, "")

	require.NoError(t, f.iterate(iterationLSN))
	f.requireCompleted(iterationLSN)
	f.requireRows(srcDBName, srcTable1Name, 10)
	f.requireRows(srcDBName, srcTable2Name, 15)
}

func TestExecuteIterationWithIndex(t *testing.T) {
	enableWorkspaceDebugWithoutConsoleForTest(t)
	f := newPublicationFixture(t, 1)
	f.createTableCatalog(f.src)
	f.createTableCatalog(f.sys)
	f.createLogTables()
	f.createTableCatalog(f.dst)
	srcDBName := "src_db"
	srcTableName := "src_table_with_index"

	createDBSQL := fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", srcDBName)
	f.exec(f.src, createDBSQL)

	// Create table with regular column and index using SQL
	createTableSQL := fmt.Sprintf(
		`CREATE TABLE %s.%s (
			id BIGINT PRIMARY KEY,
			value_col INT,
			name VARCHAR(100),
			KEY idx_value (value_col)
		)`,
		srcDBName, srcTableName,
	)
	f.exec(f.src, createTableSQL)

	// Insert data into source table using SQL
	// Insert 10 rows with consistent column definitions
	for i := 0; i < 10; i++ {
		insertSQL := fmt.Sprintf(
			`INSERT INTO %s.%s (id, value_col, name) VALUES (%d, %d, 'name_%d')`,
			srcDBName, srcTableName, i, i*10, i,
		)
		f.exec(f.src, insertSQL)
	}

	iterationLSN := uint64(0)
	f.subscribe("test_subscription_with_index", "database", srcDBName, "")

	require.NoError(t, f.iterate(iterationLSN))
	f.requireCompleted(iterationLSN)
	f.requireRows(srcDBName, srcTableName, 10)

	// Verify that the index was created in the destination table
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

	require.Greater(t, f.destinationCount(queryIndexSQL), int64(0))

	// Delete the upstream table
	f.dropSourceTable(srcDBName, srcTableName)

	iterationLSN2 := uint64(1)
	f.startIteration(iterationLSN2)
	require.NoError(t, f.iterate(iterationLSN2))
	f.requireCompleted(iterationLSN2)

	f.requireTableCount(srcDBName, srcTableName, 0)
}

func TestExecuteIterationWithSnapshotFinishedInjection(t *testing.T) {
	enableWorkspaceDebugWithoutConsoleForTest(t)
	f := newPublicationFixture(t, catalog.System_Account)
	f.exec(f.src, frontend.MoCatalogMoIndexesDDL)
	f.createLogTables()
	f.exec(f.src, frontend.MoCatalogMoSnapshotsDDL, frontend.MoCatalogMoTablePartitionsDDL, frontend.MoCatalogMoAutoIncrTableDDL, frontend.MoCatalogMoForeignKeysDDL)
	f.createTableCatalog(f.dst)
	srcDBName := "src_db"
	srcTableName := "src_table"
	f.seedTable(srcDBName, srcTableName)
	iterationLSN := uint64(0)
	f.subscribe("test_subscription_injection", "table", srcDBName, srcTableName)

	fault.Enable()
	defer fault.Disable()

	const msg = "ut injection: publicationSnapshotFinished"
	f.injectSnapshotFailure(iterationLSN, msg)
	r := f.record()
	require.Contains(t, r.message, msg)
	require.Equal(t, int64(iterationLSN), r.lsn)

	f.startIteration(iterationLSN)
	require.NoError(t, f.iterate(iterationLSN))
	f.requireCompleted(iterationLSN)
	f.requireRows(srcDBName, srcTableName, 10)
}

func TestExecuteIterationWithCommitFailedInjection(t *testing.T) {
	f := newPublicationFixture(t, catalog.System_Account)
	f.createCatalogs()
	srcDBName := "src_db"
	srcTableName := "src_table"
	f.seedTable(srcDBName, srcTableName)
	iterationLSN := uint64(0)
	f.subscribe("test_subscription_commit_failed", "table", srcDBName, srcTableName)

	fault.Enable()
	defer fault.Disable()

	f.injectSnapshotFailure(iterationLSN, "ut injection: commit failed")
	r := f.record()
	require.Contains(t, r.message, "commit failed")
	require.Equal(t, publication.SubscriptionStateError, r.state)
	require.Equal(t, publication.IterationStateError, r.iteration)
	require.Equal(t, int64(iterationLSN), r.lsn)
}

func TestCCPRCreateDelete(t *testing.T) {
	enableWorkspaceDebugWithoutConsoleForTest(t)
	f := newPublicationFixture(t, catalog.System_Account)
	f.createCatalogs()
	srcDBName := "src_db"
	srcTableName := "src_table"
	f.seedTable(srcDBName, srcTableName)
	iterationLSN1 := uint64(0)
	f.subscribe("test_subscription_create_delete", "database", srcDBName, "")

	require.NoError(t, f.iterate(iterationLSN1))
	f.requireCompleted(iterationLSN1)
	f.requireRows(srcDBName, srcTableName, 10)

	f.dropSourceTable(srcDBName, srcTableName)

	iterationLSN2 := uint64(1)
	f.startIteration(iterationLSN2)
	require.NoError(t, f.iterate(iterationLSN2))
	f.requireCompleted(iterationLSN2)

	f.requireTableCount(srcDBName, srcTableName, 0)
}

func TestCCPRAlterTable(t *testing.T) {
	enableWorkspaceDebugWithoutConsoleForTest(t)
	f := newPublicationFixture(t, catalog.System_Account)
	f.createCatalogs()
	srcDBName := "src_db"
	srcTableName := "src_table"
	schema, _ := f.seedTable(srcDBName, srcTableName)
	iterationLSN1 := uint64(0)
	f.subscribe("test_subscription_alter_table", "table", srcDBName, srcTableName)

	require.NoError(t, f.iterate(iterationLSN1))
	f.requireCompleted(iterationLSN1)
	f.requireRows(srcDBName, srcTableName, 10)

	f.dropSourceTable(srcDBName, srcTableName)

	// Recreate the source table with new data
	txnRecreate, err := f.engine.NewTxnOperator(f.src, f.engine.Now())
	require.NoError(t, err)

	db, err := f.engine.Engine.Database(f.src, srcDBName, txnRecreate)
	require.NoError(t, err)

	// Create table again with same schema
	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)

	err = db.Create(f.src, srcTableName, defs)
	require.NoError(t, err)

	rel, err := db.Relation(f.src, srcTableName, nil)
	require.NoError(t, err)

	// Insert new data into recreated source table
	// Create a batch with 15 rows (different from first iteration)
	bat2 := catalog2.MockBatch(schema, 15)
	defer bat2.Close()
	err = rel.Write(f.src, containers.ToCNBatch(bat2))
	require.NoError(t, err)

	err = txnRecreate.Commit(f.src)
	require.NoError(t, err)

	iterationLSN2 := uint64(1)
	f.startIteration(iterationLSN2)
	require.NoError(t, f.iterate(iterationLSN2))
	f.requireCompleted(iterationLSN2)

	// Verify that downstream table exists after iteration2
	f.requireTableCount(srcDBName, srcTableName, 1)

	f.requireRows(srcDBName, srcTableName, 15)
}

func TestCCPRErrorHandling1(t *testing.T) {
	f := newPublicationFixture(t, catalog.System_Account)
	f.createCatalogs()
	srcDBName := "src_db"
	srcTableName := "src_table"
	f.seedTable(srcDBName, srcTableName)
	iterationLSN1 := uint64(0)
	f.subscribe("test_subscription_retryable_error", "table", srcDBName, srcTableName)

	fault.Enable()
	defer fault.Disable()

	// A retryable commit failure may recur without advancing the LSN.
	const retryable = "ut injection: commit failed retryable"
	const fatal = "ut injection: commit failed"
	for attempt, msg := range []string{retryable, retryable, fatal} {
		if attempt > 0 {
			f.exec(f.sys, fmt.Sprintf(`UPDATE mo_catalog.mo_ccpr_log SET iteration_state = %d, iteration_lsn = %d, error_message = '' WHERE task_id = '%s'`, publication.IterationStateRunning, iterationLSN1, f.taskID))
		}
		f.injectSnapshotFailure(iterationLSN1, msg)
		r := f.record()
		require.Equal(t, int64(iterationLSN1), r.lsn)
		require.Contains(t, r.message, msg)
		if msg == fatal {
			require.Equal(t, publication.SubscriptionStateError, r.state)
			require.Equal(t, publication.IterationStateError, r.iteration)
			require.True(t, strings.HasPrefix(r.message, "N:"), "%s", r.message)
		} else {
			require.Equal(t, publication.SubscriptionStateRunning, r.state)
			require.Equal(t, publication.IterationStateCompleted, r.iteration)
		}
	}
	require.Error(t, f.iterate(iterationLSN1))
}

func TestCCPRDDLAccountLevel(t *testing.T) {
	enableWorkspaceDebugWithoutConsoleForTest(t)
	f := newPublicationFixture(t, 1)
	f.exec(f.sys, frontend.MoCatalogMoIndexesDDL)
	f.createLogTables()
	f.exec(f.sys, frontend.MoCatalogMoAccountDDL)
	f.exec(f.src, frontend.MoCatalogMoIndexesDDL, frontend.MoCatalogMoAccountDDL, frontend.MoCatalogMoSnapshotsDDL)
	f.createTableCatalog(f.dst)
	srcDBName := "test_account_db"
	txn, err := f.engine.NewTxnOperator(f.src, f.engine.Now())
	require.NoError(t, err)

	err = f.engine.Engine.Create(f.src, srcDBName, txn)
	require.NoError(t, err)

	err = txn.Commit(f.src)
	require.NoError(t, err)

	iterationLSN1 := uint64(0)
	f.subscribe("test_subscription_account", "account", "", "")

	require.NoError(t, f.iterate(iterationLSN1))
	f.requireCompleted(iterationLSN1)

	// Check that downstream database exists after iteration
	queryDestCtx := f.dst
	txn, err = f.engine.NewTxnOperator(queryDestCtx, f.engine.Now())
	require.NoError(t, err)

	db, err := f.engine.Engine.Database(queryDestCtx, srcDBName, txn)
	require.NoError(t, err, "downstream database should exist after iteration")
	require.NotNil(t, db, "downstream database should not be nil")

	err = txn.Commit(queryDestCtx)
	require.NoError(t, err)

	// Delete the source database
	txnDelete, err := f.engine.NewTxnOperator(f.src, f.engine.Now())
	require.NoError(t, err)

	err = f.engine.Engine.Delete(f.src, srcDBName, txnDelete)
	require.NoError(t, err)

	err = txnDelete.Commit(f.src)
	require.NoError(t, err)

	iterationLSN2 := uint64(1)
	f.startIteration(iterationLSN2)
	require.NoError(t, f.iterate(iterationLSN2))
	f.requireCompleted(iterationLSN2)

	// Check that downstream database does NOT exist after iteration
	queryDestCtx2 := f.dst
	txn3, err := f.engine.NewTxnOperator(queryDestCtx2, f.engine.Now())
	require.NoError(t, err)

	_, err = f.engine.Engine.Database(queryDestCtx2, srcDBName, txn3)
	require.Error(t, err, "downstream database should not exist after iteration (database was deleted)")
	// Check that the error is the expected "does not exist" error
	require.Contains(t, err.Error(), "ExpectedEOB", "error should indicate database does not exist")

	err = txn3.Commit(queryDestCtx2)
	require.NoError(t, err)
}

type sqlFailUTHelper struct {
	*checkpointUTHelper
	prevErrorCnt  int
	injectError   bool
	maxErrorCount int
	mu            sync.Mutex
}

func (h *sqlFailUTHelper) OnSnapshotCreated(ctx context.Context, name string, ts types.TS) error {
	if err := h.checkpointUTHelper.OnSnapshotCreated(ctx, name, ts); err != nil {
		return err
	}
	h.mu.Lock()
	h.injectError = true
	h.mu.Unlock()
	return nil
}

func (h *sqlFailUTHelper) OnSQLExecFailed(ctx context.Context, query string, errorCount int) error {
	h.mu.Lock()
	defer h.mu.Unlock()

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
	enableWorkspaceDebugWithoutConsoleForTest(t)
	f := newPublicationFixture(t, catalog.System_Account)
	f.createCatalogs()
	srcDBName := "src_db"
	srcTableName := "src_table"
	f.seedTable(srcDBName, srcTableName)
	iterationLSN1 := uint64(0)
	f.subscribe("test_subscription_sql_fail", "table", srcDBName, srcTableName)

	fault.Enable()
	defer fault.Disable()

	err := f.run(iterationLSN1, &sqlFailUTHelper{maxErrorCount: 10}, nil,
		&publication.SQLExecutorRetryOption{MaxRetries: 2, RetryInterval: 100 * time.Millisecond})

	// First iteration should fail but error is handled
	require.NoError(t, err, "First ExecuteIteration should complete (error is handled)")

	require.Contains(t, f.record().message, "EOF")

	updateSQL := fmt.Sprintf(
		`UPDATE mo_catalog.mo_ccpr_log
		SET iteration_state = %d, error_message = '' , state = %d
		WHERE task_id = '%s'`,
		publication.IterationStateRunning,
		publication.SubscriptionStateRunning,
		f.taskID,
	)

	f.exec(f.sys, updateSQL)

	err = f.run(iterationLSN1, &sqlFailUTHelper{maxErrorCount: 1}, nil)

	// Second iteration should succeed (error only triggered once, then retry succeeds)
	require.NoError(t, err, "Second ExecuteIteration should complete successfully")

	f.requireCompleted(iterationLSN1)
}

// TestExecuteIterationWithStaleRead tests the iteration behavior when stale read occurs:
// 1. First iteration: normal execution (data sync succeeds)
// 2. Second iteration: inject stale read error (using "ut injection: snapshot not found")
// 3. Third iteration: no stale read, normal execution (data should be cleaned and re-synced)
// 4. Verify data after iterations
func TestExecuteIterationWithStaleRead(t *testing.T) {
	enableWorkspaceDebugWithoutConsoleForTest(t)
	f := newPublicationFixture(t, 1)
	f.createCatalogs()
	srcDBName := "src_db_stale"
	srcTableName := "src_table_stale"
	f.seedTable(srcDBName, srcTableName)
	iterationLSN := uint64(0)
	f.subscribe("test_subscription_stale_read", "table", srcDBName, srcTableName)

	fault.Enable()
	defer fault.Disable()

	require.NoError(t, f.iterate(iterationLSN))
	f.requireCompleted(iterationLSN)
	next := iterationLSN + 1
	f.exec(f.sys, fmt.Sprintf(`UPDATE mo_catalog.mo_ccpr_log SET iteration_state = %d, iteration_lsn = %d, error_message = '' WHERE task_id = '%s'`, publication.IterationStateRunning, next, f.taskID))
	f.injectSnapshotFailure(next, "ut injection: snapshot not found")
	r := f.record()
	require.Equal(t, publication.IterationStateCompleted, r.iteration)
	require.Equal(t, int64(next), r.lsn)
	require.Contains(t, r.message, "stale read")

	// Preserve the recorded stale read so the next pass takes the recovery path.
	f.exec(f.sys, fmt.Sprintf("UPDATE mo_catalog.mo_ccpr_log SET iteration_state = %d WHERE task_id = '%s'", publication.IterationStateRunning, f.taskID))
	require.NoError(t, f.iterate(next))
	f.requireCompleted(next)
	f.requireRows(srcDBName, srcTableName, 10)
}

// TestCCPRSyncProtectionRetry tests the sync protection retry mechanism
// when GC is running on downstream
func TestCCPRSyncProtectionRetry(t *testing.T) {
	f := newPublicationFixture(t, catalog.System_Account)
	f.createCatalogs()
	srcDBName := "src_db"
	srcTableName := "src_table"
	f.seedTable(srcDBName, srcTableName)
	iterationLSN1 := uint64(0)
	f.subscribe("test_subscription_sync_protection_retry", "table", srcDBName, srcTableName)

	// Fail only the downstream registration. Restore the real implementation
	// before retrying the same LSN.
	func() {
		register := publication.RegisterSyncProtectionOnDownstreamFn
		defer func() { publication.RegisterSyncProtectionOnDownstreamFn = register }()
		publication.RegisterSyncProtectionOnDownstreamFn = func(context.Context, publication.SQLExecutor, map[objectio.ObjectId]*publication.ObjectWithTableInfo, *mpool.MPool, string) (string, int64, bool, error) {
			return "", 0, true, fmt.Errorf("GC is running")
		}
		require.NoError(t, f.run(iterationLSN1, nil, &publication.SyncProtectionRetryOption{}))
	}()
	r := f.record()
	require.Equal(t, int64(iterationLSN1), r.lsn)
	require.Equal(t, publication.SubscriptionStateRunning, r.state)
	require.Equal(t, publication.IterationStateCompleted, r.iteration)
	require.Contains(t, r.message, "GC is running")
	f.exec(f.sys, fmt.Sprintf("UPDATE mo_catalog.mo_ccpr_log SET iteration_state = %d WHERE task_id = '%s'", publication.IterationStateRunning, f.taskID))
	require.NoError(t, f.iterate(iterationLSN1))
	completed := f.requireCompleted(iterationLSN1)
	require.Equal(t, publication.SubscriptionStateRunning, completed.state)
	f.requireRows(srcDBName, srcTableName, 10)
}
