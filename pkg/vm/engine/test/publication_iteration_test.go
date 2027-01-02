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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/publication"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	catalog2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	testutil2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/test/testutil"
	"github.com/stretchr/testify/require"
)

// Each test owns its engines. Iterations within a test share the source,
// destination and subscription, including persisted state after a failure.
type publicationFixture struct {
	t             *testing.T
	engine        *testutil.TestDisttaeEngine
	sql           executor.SQLExecutor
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
	e, tae, agent, engineMP := testutil.CreateEngines(sourceCtx, testutil.TestOptions{}, t)
	t.Cleanup(func() { mpool.DeleteMPool(engineMP) })
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(tae.GetDB().Catalog.SimplePPString(3))
		}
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
	v, ok := rt.GetGlobalVariables(runtime.InternalSQLExecutor)
	require.True(t, ok)
	return &publicationFixture{
		t: t, engine: e, tae: tae, mp: mp, sql: v.(executor.SQLExecutor),
		src: tenant(source), dst: tenant(publicationDestination), sys: tenant(catalog.System_Account),
		account: source, taskID: uuid.NewString(),
	}
}

func (f *publicationFixture) exec(ctx context.Context, statements ...string) {
	f.t.Helper()
	for _, stmt := range statements {
		result, err := f.sql.Exec(ctx, stmt, executor.Options{})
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
	f.exec(ctx, frontend.MoCatalogMoIndexesDDL, catalog.MoDatabaseDefaultsDDL, frontend.MoCatalogMoTablePartitionsDDL,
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

func (f *publicationFixture) rollback(ctx context.Context, rollback func(context.Context) error) {
	f.t.Helper()
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := rollback(cleanup); err != nil && !moerr.IsMoErrCode(err, moerr.ErrTxnClosed) {
		f.t.Errorf("rollback iteration transaction: %v", err)
	}
}

func (f *publicationFixture) withTxn(ctx context.Context, fn func(client.TxnOperator)) {
	t := f.t
	t.Helper()
	txn, err := f.engine.NewTxnOperator(ctx, f.engine.Now())
	require.NoError(t, err)
	committed := false
	defer func() {
		if !committed {
			f.rollback(ctx, txn.Rollback)
		}
	}()

	fn(txn)
	require.NoError(t, txn.Commit(ctx))
	committed = true
}

func (f *publicationFixture) createSourceTable(db engine.Database, schema *catalog2.Schema, rows int) *batch.BatchWithDeletes {
	t := f.t
	t.Helper()
	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)
	require.NoError(t, db.Create(f.src, schema.Name, defs))
	rel, err := db.Relation(f.src, schema.Name, nil)
	require.NoError(t, err)
	bat := testutils.MockSchemaBatch(schema, rows)
	t.Cleanup(bat.Close)
	require.NoError(t, rel.Write(f.src, bat.AsBatch(), schema.Attrs()))
	return bat
}

// Seed the same ten rows before exercising replication, DDL or retries.
func (f *publicationFixture) seedTable(dbName, tableName string) (*catalog2.Schema, *batch.BatchWithDeletes) {
	f.t.Helper()
	schema := catalog2.MockSchemaAll(4, 3)
	schema.Name = tableName
	var bat *batch.BatchWithDeletes
	f.withTxn(f.src, func(txn client.TxnOperator) {
		require.NoError(f.t, f.engine.Engine.Create(f.src, dbName, txn))
		db, err := f.engine.Engine.Database(f.src, dbName, txn)
		require.NoError(f.t, err)
		bat = f.createSourceTable(db, schema, 10)
	})
	return schema, bat
}

func (f *publicationFixture) dropSourceTable(dbName, tableName string) {
	f.t.Helper()
	f.withTxn(f.src, func(txn client.TxnOperator) {
		db, err := f.engine.Engine.Database(f.src, dbName, txn)
		require.NoError(f.t, err)
		require.NoError(f.t, db.Delete(f.src, tableName))
	})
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
	f  *publicationFixture
	wg sync.WaitGroup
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
	f.t.Helper()
	// ExecuteIteration rejects deadlines. Forward the fixture timeout as cancellation.
	ctx, cancel := context.WithCancel(context.Background())
	stop := context.AfterFunc(f.sys, cancel)
	h := &checkpointUTHelper{f: f}
	defer func() {
		stop()
		cancel()
		h.wg.Wait()
		if err := f.sys.Err(); err != nil {
			f.t.Errorf("iteration %d exceeded the fixture deadline: %v", lsn, err)
		}
	}()
	var hook publication.UTHelper = h
	if failures != nil {
		failures.checkpointUTHelper = h
		hook = failures
	}
	return publication.ExecuteIteration(ctx, "", f.engine.Engine, f.engine.GetTxnClient(),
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
	f.withTxn(ctx, func(txn client.TxnOperator) {
		result, err := f.sql.Exec(ctx, sql, executor.Options{}.WithTxn(txn))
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
	})
}

func (f *publicationFixture) record() iterationRecord {
	f.t.Helper()
	var r iterationRecord
	f.queryOne(f.sys, fmt.Sprintf(`SELECT iteration_lsn, state, iteration_state, error_message
		FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s'`, f.taskID), 4, func(cols []*vector.Vector) {
		r.lsn = vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
		r.state = vector.GetFixedAtWithTypeCheck[int8](cols[1], 0)
		r.iteration = vector.GetFixedAtWithTypeCheck[int8](cols[2], 0)
		r.message = cols[3].GetStringAt(0)
	})
	return r
}

func (f *publicationFixture) requireCompleted(lsn uint64) {
	f.t.Helper()
	r := f.record()
	require.Equal(f.t, publication.SubscriptionStateRunning, r.state, "%s", r.message)
	require.Equal(f.t, publication.IterationStateCompleted, r.iteration, "%s", r.message)
	require.Equal(f.t, int64(lsn+1), r.lsn)
	require.Empty(f.t, r.message)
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
	txn, taeRel := testutil2.GetRelation(t, f.account, f.tae.GetDB(), srcDBName, srcTableName)
	committed := false
	defer func() {
		if !committed {
			f.rollback(f.src, txn.Rollback)
		}
	}()
	for row := range 3 {
		pk := bat.Vecs[schema.GetPrimaryKey().Idx].GetValue(row)
		require.NoError(t, taeRel.DeleteByFilter(f.src, handle.NewEQFilter(pk)))
	}
	require.NoError(t, txn.Commit(f.src))
	committed = true

	iterationLSN3 := uint64(2)
	f.startIteration(iterationLSN3)
	require.NoError(t, f.iterate(iterationLSN3))
	f.requireCompleted(iterationLSN3)
	f.requireRows(srcDBName, srcTableName, 7)

	// Try to drop destination table - should fail due to CCPR protection
	dropTableSQL := fmt.Sprintf(`DROP TABLE %s.%s`, srcDBName, srcTableName)
	result, err := f.sql.Exec(f.dst, dropTableSQL, executor.Options{})
	if err == nil {
		result.Close()
	}
	require.Error(t, err, "DROP TABLE on CCPR destination table should fail")
}

func TestExecuteIterationDatabaseLevel(t *testing.T) {
	f := newPublicationFixture(t, catalog.System_Account)
	f.createCatalogs()
	srcDBName := "src_db"
	srcTable1Name := "src_table1"
	srcTable2Name := "src_table2"
	schema1 := catalog2.MockSchemaAll(4, 3)
	schema1.Name = srcTable1Name
	schema2 := catalog2.MockSchemaAll(5, 4)
	schema2.Name = srcTable2Name

	f.withTxn(f.src, func(txn client.TxnOperator) {
		require.NoError(t, f.engine.Engine.Create(f.src, srcDBName, txn))
		db, err := f.engine.Engine.Database(f.src, srcDBName, txn)
		require.NoError(t, err)
		f.createSourceTable(db, schema1, 10)
		f.createSourceTable(db, schema2, 15)
	})

	iterationLSN := uint64(0)
	f.subscribe("test_subscription_db", "database", srcDBName, "")

	require.NoError(t, f.iterate(iterationLSN))
	f.requireCompleted(iterationLSN)
	f.requireRows(srcDBName, srcTable1Name, 10)
	f.requireRows(srcDBName, srcTable2Name, 15)
}

func TestExecuteIterationWithIndex(t *testing.T) {
	enableWorkspaceDebugForTest(t)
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

	rows := make([]string, 0, 10)
	for i := range 10 {
		rows = append(rows, fmt.Sprintf("(%d, %d, 'name_%d')", i, i*10, i))
	}
	f.exec(f.src, fmt.Sprintf("INSERT INTO %s.%s (id, value_col, name) VALUES %s", srcDBName, srcTableName, strings.Join(rows, ", ")))

	iterationLSN := uint64(0)
	f.subscribe("test_subscription_with_index", "database", srcDBName, "")

	require.NoError(t, f.iterate(iterationLSN))
	f.requireCompleted(iterationLSN)
	f.requireRows(srcDBName, srcTableName, 10)

	// Verify that the index was created in the destination table
	queryIndexSQL := fmt.Sprintf(
		`SELECT COUNT(*) FROM mo_catalog.mo_indexes
		WHERE name = 'idx_value' AND database_id IN (
			SELECT dat_id FROM mo_catalog.mo_database WHERE datname = '%s'
		)
		AND table_id IN (
			SELECT rel_id FROM mo_catalog.mo_tables WHERE relname = '%s' AND reldatabase = '%s'
		)`,
		srcDBName, srcTableName, srcDBName,
	)

	require.Positive(t, f.destinationCount(queryIndexSQL), "secondary index idx_value")

	// Delete the upstream table
	f.dropSourceTable(srcDBName, srcTableName)

	iterationLSN2 := uint64(1)
	f.startIteration(iterationLSN2)
	require.NoError(t, f.iterate(iterationLSN2))
	f.requireCompleted(iterationLSN2)

	f.requireTableCount(srcDBName, srcTableName, 0)
}

func TestExecuteIterationWithSnapshotFinishedInjection(t *testing.T) {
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
	enableWorkspaceDebugForTest(t)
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

	// Recreate the table with the same schema and a different row count.
	f.withTxn(f.src, func(txn client.TxnOperator) {
		db, err := f.engine.Engine.Database(f.src, srcDBName, txn)
		require.NoError(t, err)
		f.createSourceTable(db, schema, 15)
	})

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
	f := newPublicationFixture(t, 1)
	f.exec(f.sys, frontend.MoCatalogMoIndexesDDL)
	f.createLogTables()
	f.exec(f.sys, frontend.MoCatalogMoAccountDDL)
	f.exec(f.src, frontend.MoCatalogMoIndexesDDL, frontend.MoCatalogMoAccountDDL, frontend.MoCatalogMoSnapshotsDDL)
	f.createTableCatalog(f.dst)
	srcDBName := "test_account_db"
	f.withTxn(f.src, func(txn client.TxnOperator) {
		require.NoError(t, f.engine.Engine.Create(f.src, srcDBName, txn))
	})

	iterationLSN1 := uint64(0)
	f.subscribe("test_subscription_account", "account", "", "")

	require.NoError(t, f.iterate(iterationLSN1))
	f.requireCompleted(iterationLSN1)

	f.withTxn(f.dst, func(txn client.TxnOperator) {
		db, err := f.engine.Engine.Database(f.dst, srcDBName, txn)
		require.NoError(t, err, "downstream database should exist after iteration")
		require.NotNil(t, db)
	})

	f.withTxn(f.src, func(txn client.TxnOperator) {
		require.NoError(t, f.engine.Engine.Delete(f.src, srcDBName, txn))
	})

	iterationLSN2 := uint64(1)
	f.startIteration(iterationLSN2)
	require.NoError(t, f.iterate(iterationLSN2))
	f.requireCompleted(iterationLSN2)

	f.withTxn(f.dst, func(txn client.TxnOperator) {
		_, err := f.engine.Engine.Database(f.dst, srcDBName, txn)
		require.ErrorContains(t, err, "ExpectedEOB", "downstream database should have been deleted")
	})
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

func (h *sqlFailUTHelper) OnSQLExecFailed(_ context.Context, _ string, errorCount int) error {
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

	failed := f.record()
	require.Equal(t, int64(iterationLSN1), failed.lsn)
	require.Contains(t, failed.message, "EOF")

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
	f.requireRows(srcDBName, srcTableName, 10)
}

// TestExecuteIterationWithStaleRead tests the iteration behavior when stale read occurs:
// 1. First iteration: normal execution (data sync succeeds)
// 2. Second iteration: inject stale read error (using "ut injection: snapshot not found")
// 3. Third iteration: no stale read, normal execution (data should be cleaned and re-synced)
// 4. Verify data after iterations
func TestExecuteIterationWithStaleRead(t *testing.T) {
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
		calls := 0
		register := publication.RegisterSyncProtectionOnDownstreamFn
		defer func() { publication.RegisterSyncProtectionOnDownstreamFn = register }()
		publication.RegisterSyncProtectionOnDownstreamFn = func(context.Context, publication.SQLExecutor, map[objectio.ObjectId]*publication.ObjectWithTableInfo, *mpool.MPool, string) (string, int64, bool, error) {
			calls++
			return "", 0, true, fmt.Errorf("GC is running")
		}
		require.NoError(t, f.run(iterationLSN1, nil, &publication.SyncProtectionRetryOption{}))
		require.Equal(t, 1, calls, "registration should fail without an internal retry")
	}()
	r := f.record()
	require.Equal(t, int64(iterationLSN1), r.lsn)
	require.Equal(t, publication.SubscriptionStateRunning, r.state)
	require.Equal(t, publication.IterationStateCompleted, r.iteration)
	require.Contains(t, r.message, "GC is running")
	f.exec(f.sys, fmt.Sprintf("UPDATE mo_catalog.mo_ccpr_log SET iteration_state = %d WHERE task_id = '%s'", publication.IterationStateRunning, f.taskID))
	require.NoError(t, f.iterate(iterationLSN1))
	f.requireCompleted(iterationLSN1)
	f.requireRows(srcDBName, srcTableName, 10)
}
