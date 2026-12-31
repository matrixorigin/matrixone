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
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/stretchr/testify/require"
)

// Verify the production INSERT ... SELECT's task lock with real transactions.
// Private test tables keep this independent of other CDC jobs in the cluster.
func TestCDCWatermarkErrorWriteSerializesWithDrop(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		db := openIcebergRootTestDB(t, cluster)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()

		schema := fmt.Sprintf("cdc_error_lock_%d", time.Now().UnixNano())
		_, err := db.ExecContext(ctx, "create database "+schema)
		require.NoError(t, err)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_, cleanupErr := db.ExecContext(cleanupCtx, "drop database "+schema)
			require.NoError(t, cleanupErr)
		}()
		for _, stmt := range []string{
			"create table " + schema + ".task (account_id bigint unsigned, task_id varchar(40), reserved2 text, primary key(account_id,task_id))",
			"create table " + schema + ".watermark (account_id bigint unsigned, task_id varchar(40), db_name varchar(40), table_name varchar(40), err_msg text, primary key(account_id,task_id,db_name,table_name))",
			"insert into " + schema + ".task values (0,'task','')",
		} {
			_, err = db.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}

		query := cdc.CDCSQLBuilder.UpsertLiveWatermarkErrorsSQL("ROW(0,'task','db','tbl','error','')")
		query = strings.ReplaceAll(query, "`mo_catalog`.`mo_cdc_watermark`", schema+".watermark")
		query = strings.ReplaceAll(query, "`mo_catalog`.`mo_cdc_task`", schema+".task")
		writer, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer writer.Rollback()
		_, err = writer.ExecContext(ctx, query)
		require.NoError(t, err)

		var taskTableID string
		require.NoError(t, db.QueryRowContext(ctx,
			"select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='task'", schema).Scan(&taskTableID))
		drop, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer drop.Rollback()
		done := make(chan struct{})
		var deleteErr error
		go func() {
			defer close(done)
			_, deleteErr = drop.ExecContext(ctx, "delete from "+schema+".task where account_id=0 and task_id='task'")
		}()
		defer func() {
			cancel()
			<-done
		}()

		// Only these two transactions touch the private task table. Observe the
		// DELETE in its lock queue, not just a goroutine that hasn't returned.
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			var waiting int
			require.NoError(t, db.QueryRowContext(ctx,
				"select count(*) from mo_catalog.mo_locks where table_id=? and lock_wait<>''", taskTableID).Scan(&waiting))
			if waiting > 0 {
				break
			}
			select {
			case <-done:
				t.Fatalf("task DELETE returned before waiting on the writer: %v", deleteErr)
			case <-ctx.Done():
				t.Fatalf("task DELETE never entered the lock queue: %v", ctx.Err())
			case <-tick.C:
			}
		}
		require.NoError(t, writer.Commit())
		<-done
		require.NoError(t, deleteErr)
		var message string
		require.NoError(t, drop.QueryRowContext(ctx, "select err_msg from "+schema+".watermark").Scan(&message))
		require.Equal(t, "error", message)
		_, err = drop.ExecContext(ctx, "delete from "+schema+".watermark where account_id=0 and task_id='task'")
		require.NoError(t, err)
		require.NoError(t, drop.Commit())

		// A late writer after DROP sees no task and must not create a new row.
		_, err = db.ExecContext(ctx, query)
		require.NoError(t, err)
		var count int
		for _, table := range []string{"task", "watermark"} {
			require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+schema+"."+table).Scan(&count))
			require.Zero(t, count, table)
		}
	})
}
