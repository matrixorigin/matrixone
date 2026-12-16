// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package isolated

import (
	"database/sql"
	"fmt"
	"regexp"
	"strings"
	"testing"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func testPointIndexSelectionAfterAnalyze(t *testing.T, cn embed.ServiceOperator) {
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := t.Context()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	exec := func(stmt string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	exec("create database top1_scattered")
	exec("use top1_scattered")
	exec(`create table runs (
		id bigint primary key, workspace_id int not null, workflow_id int not null,
		task_id int not null, created_at bigint not null, body varchar(256) not null,
		index ix_flow (workspace_id, workflow_id), index ix_task (task_id))`)
	exec(`insert into runs
		select result,
		       case when mod(result * 79, 150000) < 110469 then 1 else result end,
		       case when mod(result * 79, 150000) < 110469 then 1 else result end,
		       case when mod(result * 79, 150000) < 15665 then 7 else mod(result * 79, 150000) + 10 end,
		       mod(result * 173, 200003), repeat('x', 200)
		from generate_series(1, 150000) g`)
	exec("analyze table runs")

	query := func(hint string, key int) string {
		return fmt.Sprintf("select * from runs%s where workspace_id = 1 and workflow_id = 1 and task_id = %d order by created_at, id limit 1", hint, key)
	}
	for _, hint := range []string{"", " ignore index (ix_flow)"} {
		// The first EXPLAIN ANALYZE follows ANALYZE TABLE directly. Running a
		// SELECT or the narrow-index control first could warm the key columns.
		plan, err := testutils.QueryText(ctx, conn, "explain analyze "+query(hint, 100010))
		require.NoError(t, err)
		require.Contains(t, plan, "Sort Key: runs.created_at INTERNAL, runs.id INTERNAL")
		require.Contains(t, plan, "Limit: 1")
		for _, scan := range []string{"Table Scan on top1_scattered.runs", "Index Table Scan on runs.ix_task"} {
			requireScanInputRows(t, plan, scan, 1)
		}
	}
	// The same indexes must reverse order when the composite key is rare and
	// task_id is hot. A single index-wide average cannot make both choices.
	reversed, err := testutils.QueryText(ctx, conn, "explain analyze select * from runs where workspace_id=1500 and workflow_id=1500 and task_id=7 order by created_at,id limit 1")
	require.NoError(t, err)
	require.Contains(t, reversed, "Index Table Scan on runs.ix_flow")
	for _, tc := range []struct{ task, id int }{{100010, 100000}, {7, 26590}} {
		for _, hint := range []string{"", " ignore index (ix_flow)"} {
			var id, workspace, workflow, task, created int
			var body string
			err := conn.QueryRowContext(ctx, query(hint, tc.task)).Scan(&id, &workspace, &workflow, &task, &created, &body)
			require.NoError(t, err)
			require.Equal(t, []int{tc.id, 1, 1, tc.task, tc.id * 173 % 200003}, []int{id, workspace, workflow, task, created})
			require.Equal(t, strings.Repeat("x", 200), body)
		}
	}
}

// Both b and d have 100 distinct values, but only d is determined by a.
// Above the cache sampling budget, a fresh reader must still distinguish
// 30, 300, 3,000 and 12,000 candidate rows using the statistics collected by ANALYZE.
func testAnalyzedIndexCorrelation(t *testing.T, cn embed.ServiceOperator) {
	ctx := t.Context()
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	writer, err := db.Conn(ctx)
	require.NoError(t, err)
	defer writer.Close()
	for _, q := range []string{
		"create database point_correlation",
		"create table point_correlation.t (id bigint primary key,a int not null,b int not null,d smallint not null,c bigint not null,payload bigint not null,index ix_ab(a,b),index ix_ad(a,d),index ix_c(c))",
		"insert into point_correlation.t select result,(result-1)%100,floor((result-1)/100)%100,(result-1)%100,if((result-1)%25=0,9999,(result-1)%1000),result*7 from generate_series(1,300000)g",
	} {
		_, err = writer.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}
	reader, err := db.Conn(ctx)
	require.NoError(t, err)
	defer reader.Close()
	_, err = reader.ExecContext(ctx, "set save_query_result=on")
	require.NoError(t, err)
	// Inspect the tables the ordinary SELECT actually used on this connection.
	// EXPLAIN builds a separate plan and cannot exercise the session SQL cache.
	const first = "a=1 and d=1 and c=101"
	tablesUsed := func(hint string, firstID int) string {
		t.Helper()
		q := "/* save_result */ select id from point_correlation.t " + hint + " where " + first + " order by payload,id limit 1"
		var id int
		require.NoError(t, reader.QueryRowContext(ctx, q).Scan(&id))
		require.Equal(t, firstID, id)
		var tables string
		require.NoError(t, reader.QueryRowContext(ctx, "select tables from meta_scan(last_query_id()) as m").Scan(&tables))
		return tables
	}
	native := tablesUsed("force index (ix_ad)", 102)
	narrow := tablesUsed("force index (ix_c)", 102)
	require.NotEqual(t, native, narrow)
	require.Equal(t, native, tablesUsed("", 102))
	// Whole-table ANALYZE returns the MySQL-compatible 4-column status result
	// set (Table / Op / Msg_type / Msg_text) while still running the full
	// prefix-correlation measurement used by the plan checks below.
	statusRows, err := writer.QueryContext(ctx, "analyze table point_correlation.t")
	require.NoError(t, err)
	defer statusRows.Close()
	statusCols, err := statusRows.Columns()
	require.NoError(t, err)
	require.Equal(t, []string{"Table", "Op", "Msg_type", "Msg_text"}, statusCols)
	require.True(t, statusRows.Next())
	var tbl, op, msgType, msgText string
	require.NoError(t, statusRows.Scan(&tbl, &op, &msgType, &msgText))
	require.Equal(t, "point_correlation.t", tbl)
	require.Equal(t, "analyze", op)
	require.Equal(t, "status", msgType)
	require.Equal(t, "OK", msgText)
	require.False(t, statusRows.Next())
	require.NoError(t, statusRows.Err())

	// Explicit-column ANALYZE returns the original 6-column NDV result set.
	ndvRows, err := writer.QueryContext(ctx, "analyze table point_correlation.t(id, a, b, d, c, payload)")
	require.NoError(t, err)
	defer ndvRows.Close()
	ndvCols, err := ndvRows.Columns()
	require.NoError(t, err)
	require.Len(t, ndvCols, 6)
	require.True(t, ndvRows.Next())
	var ndv [6]uint64
	require.NoError(t, ndvRows.Scan(&ndv[0], &ndv[1], &ndv[2], &ndv[3], &ndv[4], &ndv[5]))
	require.InDelta(t, 100, ndv[1], 5)
	require.InDelta(t, ndv[1], ndv[3], 1)
	require.False(t, ndvRows.Next())
	require.NoError(t, ndvRows.Err())
	require.Equal(t, narrow, tablesUsed("", 102), "another connection analyzed this cached SELECT")
	checkPlan := func(conn *sql.Conn, pred, idx string, scanned, matches int) {
		t.Helper()
		q := " from point_correlation.t where " + pred
		got, err := testutils.QueryText(ctx, conn, "explain analyze select *"+q+" order by payload,id limit 1")
		require.NoError(t, err)
		requireScanInputRows(t, got, "Index Table Scan on t."+idx, scanned)
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*)"+q).Scan(&count))
		require.Equal(t, matches, count)
	}
	exec := func(sql string) {
		t.Helper()
		_, err := writer.ExecContext(ctx, sql)
		require.NoError(t, err)
	}
	const second = "a=11 and d=11 and c=111"
	checkPlan(reader, "a=1 and b=1 and c=101", "ix_ab", 30, 30)
	checkPlan(reader, first, "ix_c", 300, 300)
	checkPlan(reader, "a=0 and d=0 and c=9999", "ix_ad", 3000, 3000)

	// The writer sees its own new distribution. A concurrent reader still
	// sees the committed one, including after the writer rolls back.
	const update = "update point_correlation.t set c=101 where a<10 and c<>101"
	exec("create table point_correlation.other (id int primary key)")
	exec("begin")
	exec("insert into point_correlation.other values (1)")
	checkPlan(writer, first, "ix_c", 300, 300)
	exec(update)
	checkPlan(writer, first, "ix_ad", 3000, 3000)
	checkPlan(reader, first, "ix_c", 300, 300)
	exec("rollback")
	checkPlan(writer, first, "ix_c", 300, 300)

	exec(update)
	require.Equal(t, native, tablesUsed("", 2), "the measured distribution expired")
	checkPlan(reader, first, "ix_ad", 3000, 3000)

	// The approximate table count can lag an append. A full ANALYZE still
	// measures the new population, and already connected readers can use it.
	exec("insert into point_correlation.t select 300000+result,99,99,99,101,result from generate_series(1,12000)g")
	exec("analyze table point_correlation.t")
	checkPlan(reader, first, "ix_ad", 3000, 3000)
	checkPlan(reader, second, "ix_c", 300, 300)
	exec("update point_correlation.t set c=(id-1)%1000 where a<10")
	exec("delete from point_correlation.t where id>300000")
	exec("analyze table point_correlation.t")
	require.Equal(t, narrow, tablesUsed("", 102), "the same cached SQL follows the restored distribution")

	// Only the inner view changes. The base table, analyzed indexes and SQL
	// seen by the long-lived reader are identical across all executions.
	exec("use point_correlation")
	defineView := func(ddl string, marker int) {
		t.Helper()
		exec(fmt.Sprintf("%s view inner_view as select t.*, %d as marker from t", ddl, marker))
	}
	defineView("create", 1)
	exec("create view outer_view as select * from inner_view")
	const readView = "select marker from point_correlation.outer_view where " + first + " order by payload,id limit 1"
	checkMarker := func(want int) {
		t.Helper()
		var got int
		require.NoError(t, reader.QueryRowContext(ctx, readView).Scan(&got))
		require.Equal(t, want, got)
	}
	checkMarker(1)
	defineView("alter", 2)
	checkMarker(2)
	exec("drop view inner_view")
	var got int
	require.Error(t, reader.QueryRowContext(ctx, readView).Scan(&got))
	defineView("create", 3)
	checkMarker(3)
}

func requireScanInputRows(t *testing.T, explained, scan string, rows int) {
	t.Helper()
	pattern := fmt.Sprintf(`%s[^\n]*\n\s*Analyze:[^\n]*\binputRows=%d\b`, regexp.QuoteMeta(scan), rows)
	require.Regexp(t, pattern, explained)
}
