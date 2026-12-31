// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	"github.com/stretchr/testify/require"
)

// Route the unmodified updater statements to private tables with the same
// schema; do not alter the shared cluster's CDC catalog.
type privateCDCWatermarkExecutor struct {
	ie.InternalExecutor
	schema string
}

func (e *privateCDCWatermarkExecutor) rewrite(query string) string {
	query = strings.ReplaceAll(query, "`mo_catalog`.`mo_cdc_watermark`", e.schema+".watermark")
	return strings.ReplaceAll(query, "`mo_catalog`.`mo_cdc_task`", e.schema+".task")
}

func (e *privateCDCWatermarkExecutor) Exec(ctx context.Context, query string, opts ie.SessionOverrideOptions) error {
	return e.InternalExecutor.Exec(ctx, e.rewrite(query), opts)
}

func (e *privateCDCWatermarkExecutor) Query(ctx context.Context, query string, opts ie.SessionOverrideOptions) ie.InternalExecResult {
	return e.InternalExecutor.Query(ctx, e.rewrite(query), opts)
}

func TestCDCErrorOnlyWatermarkInitialization(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openIcebergRootTestDB(t, cluster)
		defer db.Close()
		schema := fmt.Sprintf("cdc_error_only_%d", time.Now().UnixNano())
		_, err = db.ExecContext(ctx, "create database "+schema)
		require.NoError(t, err)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_, cleanupErr := db.ExecContext(cleanupCtx, "drop database "+schema)
			require.NoError(t, cleanupErr)
		}()
		for _, statement := range []string{
			"create table " + schema + ".task (account_id bigint unsigned, task_id uuid, reserved2 text, primary key(account_id,task_id))",
			"create table " + schema + ".watermark (account_id bigint unsigned, task_id uuid, db_name varchar(256), table_name varchar(256), watermark varchar(128), err_msg varchar(256), primary key(account_id,task_id,db_name,table_name))",
		} {
			_, err = db.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		taskID := uuid.NewString()
		_, err = db.ExecContext(ctx, "insert into "+schema+".task values (0, ?, '')", taskID)
		require.NoError(t, err)

		exec := &privateCDCWatermarkExecutor{InternalExecutor: frontend.NewInternalExecutor(cn.ServiceID()), schema: schema}
		updater := cdc.NewCDCWatermarkUpdater(t.Name(), exec, cdc.WithCronJobInterval(time.Hour))
		updater.Start()
		defer updater.Stop()
		key := cdc.WatermarkKey{AccountId: 0, TaskId: taskID, DBName: "source_db", TableName: "source_table"}
		require.NoError(t, updater.UpdateWatermarkErrMsg(ctx, &key, "temporary failure", &cdc.ErrorContext{IsRetryable: true}))
		selectRow := "select watermark, err_msg from " + schema + ".watermark where account_id=0 and task_id=? and db_name='source_db' and table_name='source_table'"
		var stored sql.NullString
		var message string
		require.NoError(t, db.QueryRowContext(ctx, selectRow, taskID).Scan(&stored, &message))
		require.False(t, stored.Valid)
		require.Contains(t, message, "temporary failure")

		initial := types.BuildTS(123, 4)
		got, err := updater.GetOrAddCommitted(ctx, &key, &initial)
		require.NoError(t, err)
		require.Equal(t, initial, got)
		require.NoError(t, db.QueryRowContext(ctx, selectRow, taskID).Scan(&stored, &message))
		require.True(t, stored.Valid)
		require.Equal(t, initial.ToString(), stored.String)
		require.Contains(t, message, "temporary failure")
		require.NoError(t, updater.RemoveCachedWM(ctx, &key))
		newCandidate := types.BuildTS(999, 0)
		got, err = updater.GetOrAddCommitted(ctx, &key, &newCandidate)
		require.NoError(t, err)
		require.Equal(t, initial, got, "a later candidate must not replace the persisted checkpoint")

		// A fresh CN has no local progress. Clearing diagnostics and moving
		// ownership must retain the original snapshot, even after a lost ACK.
		pending := key
		pending.TableName = "pending"
		zero := types.TS{}
		_, err = updater.GetOrAddCommitted(ctx, &pending, &zero)
		require.NoError(t, err)
		bound, err := updater.BeginSnapshot(ctx, &pending, 42, initial)
		require.NoError(t, err)
		require.Equal(t, initial, bound)
		require.NoError(t, updater.UpdateWatermarkErrMsg(ctx, &pending, "interrupted", &cdc.ErrorContext{IsRetryable: true}))
		require.NoError(t, exec.Exec(defines.AttachAccountId(ctx, catalog.System_Account), cdc.CDCSQLBuilder.ClearTaskTableErrorsSQL(0, taskID), ie.SessionOverrideOptions{}))
		// Simulate the successor's lease publication after the first write.
		next := pending
		next.ExecutionID = uuid.NewString()
		_, err = db.ExecContext(ctx, "update "+schema+".task set reserved2=? where task_id=?", next.ExecutionID, taskID)
		require.NoError(t, err)
		fresh := cdc.NewCDCWatermarkUpdater(t.Name()+"-new", exec, cdc.WithCronJobInterval(time.Hour))
		fresh.Start()
		defer fresh.Stop()
		visible, err := fresh.GetOrAddCommitted(ctx, &next, &zero)
		require.NoError(t, err)
		require.True(t, visible.IsEmpty())
		_, err = fresh.BeginSnapshot(ctx, &next, 43, newCandidate)
		require.Error(t, err, "a replacement table cannot inherit the old snapshot")
		pinned, err := fresh.BeginSnapshot(ctx, &next, 42, newCandidate)
		require.NoError(t, err)
		require.Equal(t, initial, pinned)
		require.NoError(t, fresh.UpdateWatermarkOnly(ctx, &next, &newCandidate))
		require.NoError(t, fresh.ForceFlushTask(ctx, taskID))
		require.NoError(t, updater.UpdateWatermarkOnly(ctx, &pending, &initial))
		require.NoError(t, updater.ForceFlushTask(ctx, taskID))
		_, err = updater.GetFromCache(ctx, &pending)
		require.ErrorIs(t, err, cdc.ErrNoWatermarkFound)
		require.NoError(t, updater.UpdateWatermarkErrMsg(ctx, &pending, "late error", &cdc.ErrorContext{}))
		require.NoError(t, db.QueryRowContext(ctx, "select watermark, err_msg from "+schema+".watermark where task_id=? and table_name='pending'", taskID).Scan(&stored, &message))
		require.Equal(t, newCandidate.ToString(), stored.String)
		require.Empty(t, message)
		_, err = updater.BeginSnapshot(ctx, &pending, 42, newCandidate)
		require.ErrorIs(t, err, cdc.ErrNoWatermarkFound)

	})
}

func TestCDCWatermarkDropDoesNotRestoreProgress(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openIcebergRootTestDB(t, cluster)
		defer db.Close()
		schema := fmt.Sprintf("cdc_progress_drop_%d", time.Now().UnixNano())
		_, err = db.ExecContext(ctx, "create database "+schema)
		require.NoError(t, err)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_, cleanupErr := db.ExecContext(cleanupCtx, "drop database "+schema)
			require.NoError(t, cleanupErr)
		}()
		for _, statement := range []string{
			"create table " + schema + ".task (account_id bigint unsigned, task_id uuid, reserved2 text, primary key(account_id,task_id))",
			"create table " + schema + ".watermark (account_id bigint unsigned, task_id uuid, db_name varchar(256), table_name varchar(256), watermark varchar(128), err_msg varchar(256), primary key(account_id,task_id,db_name,table_name))",
		} {
			_, err = db.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		liveID, droppedID := uuid.NewString(), uuid.NewString()
		_, err = db.ExecContext(ctx, "insert into "+schema+".task values (0, ?, ''), (0, ?, '')", liveID, droppedID)
		require.NoError(t, err)
		exec := &privateCDCWatermarkExecutor{InternalExecutor: frontend.NewInternalExecutor(cn.ServiceID()), schema: schema}
		other := &privateCDCWatermarkExecutor{InternalExecutor: frontend.NewInternalExecutor(cn.ServiceID()), schema: schema}
		updater := cdc.NewCDCWatermarkUpdater(t.Name(), exec, cdc.WithCronJobInterval(time.Hour), cdc.WithBarrierExecutor(other))
		updater.Start()
		defer updater.Stop()
		live := cdc.WatermarkKey{AccountId: 0, TaskId: liveID, DBName: "db", TableName: "table"}
		dropped := cdc.WatermarkKey{AccountId: 0, TaskId: droppedID, DBName: "db", TableName: "table"}
		initial, progress := types.BuildTS(123, 4), types.BuildTS(456, 7)
		for _, key := range []*cdc.WatermarkKey{&live, &dropped} {
			got, getErr := updater.GetOrAddCommitted(ctx, key, &initial)
			require.NoError(t, getErr)
			require.Equal(t, initial, got)
			require.NoError(t, updater.UpdateWatermarkOnly(ctx, key, &progress))
		}

		// Hold the other task's DROP open. A live task barrier must persist
		// its own progress without acquiring the lock held by this transaction.
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		_, err = tx.ExecContext(ctx, "delete from "+schema+".task where account_id=0 and task_id=?", droppedID)
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, "delete from "+schema+".watermark where account_id=0 and task_id=?", droppedID)
		require.NoError(t, err)
		var tableID string
		require.NoError(t, db.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='task'", schema).Scan(&tableID))
		blocked := make(chan error, 1)
		go func() { blocked <- updater.ForceFlushTask(ctx, droppedID) }()
		require.Eventually(t, func() bool {
			var waiting int
			return db.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_locks where table_id=? and lock_wait<>''", tableID).Scan(&waiting) == nil && waiting > 0
		}, 10*time.Second, 20*time.Millisecond)
		require.NoError(t, updater.ForceFlushTask(ctx, liveID))
		select {
		case err := <-blocked:
			t.Fatalf("unrelated barrier waited for DROP: %v", err)
		default:
		}
		var visible string
		require.NoError(t, db.QueryRowContext(ctx, "select watermark from "+schema+".watermark where task_id=?", liveID).Scan(&visible))
		require.Equal(t, progress.ToString(), visible)
		require.Zero(t, updater.GetCommitFailureCount(&dropped))

		// Keep the mixed global flush after DROP as a separate assertion.
		progress = types.BuildTS(789, 9)
		require.NoError(t, updater.UpdateWatermarkOnly(ctx, &live, &progress))
		require.NoError(t, tx.Commit())
		require.NoError(t, <-blocked)
		require.NoError(t, updater.UpdateWatermarkOnly(ctx, &dropped, &progress))
		require.NoError(t, updater.ForceFlush(ctx))
		var watermark string
		require.NoError(t, db.QueryRowContext(ctx, "select watermark from "+schema+".watermark where task_id=?", liveID).Scan(&watermark))
		require.Equal(t, progress.ToString(), watermark)
		var count int
		require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+schema+".watermark where task_id=?", droppedID).Scan(&count))
		require.Zero(t, count, "late progress must not recreate a deleted task's watermark")
		_, err = updater.GetFromCache(ctx, &dropped)
		require.ErrorIs(t, err, cdc.ErrNoWatermarkFound)
		newTable := dropped
		newTable.TableName = "late_table"
		_, err = updater.GetOrAddCommitted(ctx, &newTable, &initial)
		require.ErrorIs(t, err, cdc.ErrNoWatermarkFound)
		require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+schema+".watermark where task_id=?", droppedID).Scan(&count))
		require.Zero(t, count, "late initialization must not recreate a deleted task's watermark")
	})
}

type watermarkPageEvent struct {
	rows uint64
	err  error
}

type watermarkPageExecutor struct {
	ie.InternalExecutor
	pages chan watermarkPageEvent
}

func (e *watermarkPageExecutor) Query(ctx context.Context, query string, opts ie.SessionOverrideOptions) ie.InternalExecResult {
	result := e.InternalExecutor.Query(ctx, query, opts)
	if strings.Contains(query, "INNER JOIN `mo_catalog`.`mo_cdc_task`") && strings.Contains(query, "ORDER BY w.account_id") {
		event := watermarkPageEvent{rows: result.RowCount(), err: result.Error()}
		select {
		case e.pages <- event:
		default:
		}
	}
	return result
}

func TestCDCWatermarkMetricScanPaginatesOnMO(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openIcebergRootTestDB(t, cluster)
		defer db.Close()
		schema := fmt.Sprintf("cdc_metric_pages_%d", time.Now().UnixNano())
		_, err = db.ExecContext(ctx, "create database "+schema)
		require.NoError(t, err)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_, cleanupErr := db.ExecContext(cleanupCtx, "drop database "+schema)
			require.NoError(t, cleanupErr)
		}()
		for _, statement := range []string{
			"create table " + schema + ".task (account_id bigint unsigned, task_id uuid, reserved2 text, primary key(account_id,task_id))",
			"create table " + schema + ".watermark (account_id bigint unsigned, task_id uuid, db_name varchar(256), table_name varchar(256), watermark varchar(128), err_msg varchar(256), primary key(account_id,task_id,db_name,table_name))",
		} {
			_, err = db.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		taskID := uuid.NewString()
		_, err = db.ExecContext(ctx, "insert into "+schema+".task values (0, ?, '')", taskID)
		require.NoError(t, err)
		rows := make([]string, 101)
		for i := range rows {
			rows[i] = fmt.Sprintf("(0,'%s','db','t_%03d','123-1','')", taskID, i)
		}
		_, err = db.ExecContext(ctx, "insert into "+schema+".watermark values "+strings.Join(rows, ","))
		require.NoError(t, err)
		private := &privateCDCWatermarkExecutor{InternalExecutor: frontend.NewInternalExecutor(cn.ServiceID()), schema: schema}
		recorder := &watermarkPageExecutor{InternalExecutor: private, pages: make(chan watermarkPageEvent, 8)}
		updater := cdc.NewCDCWatermarkUpdater(t.Name(), recorder,
			cdc.WithCronJobInterval(50*time.Millisecond), cdc.WithExportStatsInterval(time.Nanosecond))
		updater.Start()
		defer updater.Stop()
		for _, want := range []uint64{100, 1} {
			select {
			case page := <-recorder.pages:
				require.NoError(t, page.err)
				require.Equal(t, want, page.rows)
			case <-ctx.Done():
				t.Fatal("timed out waiting for the watermark metric page")
			}
		}
	})
}
