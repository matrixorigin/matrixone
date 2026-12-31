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
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A replaced source table has no tombstones for rows delivered from its
// predecessor. CDC must rebuild an equivalent target, whatever DDL text the
// replacement stored and whether or not the task was running at the time.
func TestCDCSourceTableReplacementOnMO(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
		defer cancel()

		suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
		task, pitr := "cdc_replace_"+suffix, "cdc_replace_pitr_"+suffix
		src, dst := "cdc_replace_src_"+suffix, "cdc_replace_dst_"+suffix
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			assert.NoError(t, dropCDCTestTask(cleanup, db, task))
			for _, stmt := range []string{
				"DROP PITR IF EXISTS " + pitr,
				"DROP DATABASE IF EXISTS " + src,
				"DROP DATABASE IF EXISTS " + dst,
			} {
				_, err := db.ExecContext(cleanup, stmt)
				assert.NoError(t, err, stmt)
			}
		}()
		exec := func(tb testing.TB, stmt string) {
			tb.Helper()
			_, err := db.ExecContext(ctx, stmt)
			require.NoError(tb, err, stmt)
		}
		dump := func(tb testing.TB, database, table string) []string {
			tb.Helper()
			rows, err := db.QueryContext(ctx, fmt.Sprintf("SELECT * FROM %s.%s ORDER BY id", database, table))
			require.NoError(tb, err)
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(tb, err)
			var got []string
			for rows.Next() {
				values := make([]sql.NullString, len(cols))
				dest := make([]any, len(cols))
				for i := range values {
					dest[i] = &values[i]
				}
				require.NoError(tb, rows.Scan(dest...))
				fields := make([]string, len(values))
				for i, v := range values {
					fields[i] = "NULL"
					if v.Valid {
						fields[i] = v.String
					}
				}
				got = append(got, strings.Join(fields, "|"))
			}
			require.NoError(tb, rows.Err())
			return got
		}
		tableID := func(tb testing.TB, table string) uint64 {
			tb.Helper()
			var id uint64
			require.NoError(tb, db.QueryRowContext(ctx,
				"SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname=?", src, table).Scan(&id))
			return id
		}

		// Keep the original DDL text: TRUNCATE stores a normalized rendering.
		exec(t, "CREATE DATABASE "+src)
		exec(t, "CREATE TABLE "+src+".plain (id int primary key, v varchar(100))")
		exec(t, "CREATE TABLE "+src+".rich (id INT AUTO_INCREMENT PRIMARY KEY, "+
			"name VARCHAR(32) COLLATE utf8mb4_general_ci NOT NULL DEFAULT 'n', kind ENUM('a','b') DEFAULT 'a', "+
			"amount DECIMAL(10,2) DEFAULT 0, note TEXT, KEY idx_kind (kind)) COMMENT='cdc replacement'")
		exec(t, "CREATE TABLE "+src+".alt (id int primary key, v varchar(100))")
		exec(t, "CREATE TABLE "+src+".unrelated (id int primary key, v varchar(100))")
		exec(t, "INSERT INTO "+src+".plain VALUES (1,'a'),(2,'b'),(3,NULL),(4,'four')")
		exec(t, "INSERT INTO "+src+".rich (name, kind, amount, note) VALUES ('x','b',2.5,'before'),('y','a',3,NULL)")
		exec(t, "INSERT INTO "+src+".alt VALUES (1,'old')")
		exec(t, "INSERT INTO "+src+".unrelated VALUES (1,'keep')")
		exec(t, "CREATE PITR "+pitr+" FOR DATABASE "+src+" RANGE 2 'h'")
		uri := fmt.Sprintf("mysql://sys#dump:111@127.0.0.1:%d", port)
		exec(t, fmt.Sprintf("CREATE CDC %s '%s' 'matrixone' '%s' '%s.plain:%s.plain,%s.rich:%s.rich,%s.alt:%s.alt,%s.unrelated:%s.unrelated' {'Level'='table','InitSnapshotSplitTxn'='true'}",
			task, uri, uri, src, dst, src, dst, src, dst, src, dst))
		var taskID string
		require.NoError(t, db.QueryRowContext(ctx, "SELECT task_id FROM mo_catalog.mo_cdc_task WHERE task_name=?", task).Scan(&taskID))

		latest := func() types.TS {
			return types.TimestampToTS(cn.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS())
		}
		// Every table must reach the target with no task or table error.
		caughtUp := func(tb testing.TB, state string, target types.TS) {
			tb.Helper()
			require.EventuallyWithT(tb, func(c *assert.CollectT) {
				rows, err := db.QueryContext(ctx, `SELECT t.state, t.err_msg, w.table_name, w.watermark, w.err_msg
					FROM mo_catalog.mo_cdc_task t JOIN mo_catalog.mo_cdc_watermark w
					ON w.account_id=t.account_id AND w.task_id=t.task_id WHERE t.task_id=?`, taskID)
				if !assert.NoError(c, err) {
					return
				}
				defer rows.Close()
				seen := 0
				for rows.Next() {
					var current, taskErr, table, wm, tableErr sql.NullString
					if !assert.NoError(c, rows.Scan(&current, &taskErr, &table, &wm, &tableErr)) {
						return
					}
					seen++
					assert.Equal(c, state, current.String)
					assert.Empty(c, taskErr.String)
					assert.Empty(c, tableErr.String, table.String)
					checkpoint, parseErr := cdc.CommittedWatermark(ctx, wm.String)
					assert.NoError(c, parseErr, table.String)
					assert.True(c, checkpoint.GE(&target), "%s watermark %s behind %s", table.String, wm.String, target.ToString())
				}
				assert.NoError(c, rows.Err())
				assert.Equal(c, 4, seen)
			}, 2*time.Minute, 200*time.Millisecond)
		}
		mirrored := func(tb testing.TB, tables ...string) {
			tb.Helper()
			for _, table := range tables {
				require.Equal(tb, dump(tb, src, table), dump(tb, dst, table), table)
			}
		}
		replace := func(tb testing.TB, stmt, table string) {
			tb.Helper()
			before := tableID(tb, table)
			exec(tb, stmt)
			require.NotEqual(tb, before, tableID(tb, table), "%s must replace the physical table", stmt)
		}

		caughtUp(t, "running", latest())
		mirrored(t, "plain", "rich", "alt", "unrelated")

		t.Run("first optimized delete keeps the original DDL text", func(t *testing.T) {
			replace(t, "DELETE FROM "+src+".plain", "plain")
			exec(t, "INSERT INTO "+src+".plain VALUES (123,'after')")
			replace(t, "TRUNCATE TABLE "+src+".rich", "rich")
			exec(t, "INSERT INTO "+src+".rich (name, kind, amount, note) VALUES ('z','b',1.5,'after')")
			caughtUp(t, "running", latest())
			mirrored(t, "plain", "rich")
			require.Equal(t, []string{"123|after"}, dump(t, dst, "plain"))
		})

		t.Run("repeated delete reinserts a deleted key", func(t *testing.T) {
			replace(t, "DELETE FROM "+src+".plain", "plain")
			exec(t, "INSERT INTO "+src+".plain VALUES (1,'again')")
			caughtUp(t, "running", latest())
			mirrored(t, "plain")
		})

		t.Run("non-truncate delete controls converge", func(t *testing.T) {
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()
			before := tableID(t, "plain")
			_, err = conn.ExecContext(ctx, "SET SESSION delete_opt_to_truncate=off")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "DELETE FROM "+src+".plain")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "INSERT INTO "+src+".plain VALUES (2,'opt_off')")
			require.NoError(t, err)
			require.Equal(t, before, tableID(t, "plain"))
			caughtUp(t, "running", latest())
			mirrored(t, "plain")

			_, err = conn.ExecContext(ctx, "SET SESSION delete_opt_to_truncate=on")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "DELETE FROM "+src+".plain WHERE TRUE")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "INSERT INTO "+src+".plain VALUES (3,'where_true')")
			require.NoError(t, err)
			require.Equal(t, before, tableID(t, "plain"))
			caughtUp(t, "running", latest())
			mirrored(t, "plain")
		})

		t.Run("replacement while paused", func(t *testing.T) {
			exec(t, "PAUSE CDC TASK "+task)
			caughtUp(t, "paused", types.TS{})
			replace(t, "DELETE FROM "+src+".plain", "plain")
			exec(t, "INSERT INTO "+src+".plain VALUES (7,'paused')")
			exec(t, "RESUME CDC TASK "+task)
			caughtUp(t, "running", latest())
			mirrored(t, "plain")
		})

		// Unrelated replacements (DROP+CREATE with a new logical ID) and
		// schema changes must leave the target intact rather than drop it.
		t.Run("unrelated replacement and schema change keep the target", func(t *testing.T) {
			beforeAlt := tableID(t, "alt")
			exec(t, "DROP TABLE "+src+".alt")
			exec(t, "CREATE TABLE "+src+".alt (id int primary key, v varchar(100), w int)")
			require.NotEqual(t, beforeAlt, tableID(t, "alt"))

			beforeUnrelated := tableID(t, "unrelated")
			exec(t, "DROP TABLE "+src+".unrelated")
			exec(t, "CREATE TABLE "+src+".unrelated (id int primary key, v varchar(100))")
			require.NotEqual(t, beforeUnrelated, tableID(t, "unrelated"))

			caughtUp(t, "running", latest())
			require.Equal(t, []string{"1|old"}, dump(t, dst, "alt"))
			require.Equal(t, []string{"1|keep"}, dump(t, dst, "unrelated"))
		})
	})
}
