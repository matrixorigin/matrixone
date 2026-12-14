// Copyright 2026 Matrix Origin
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

package sqlintegration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecimalSortKeyLiteralScale(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		runDecimalSortKeyLiteralScale(t, cluster)
	})
}

func runDecimalSortKeyLiteralScale(t *testing.T, cluster embed.Cluster) {
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 180*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	defer cleanupSQLIntegration(t, cn, "drop database if exists decimal_sort_key_scale")
	for _, q := range []string{
		"create database decimal_sort_key_scale",
		"use decimal_sort_key_scale",
		"create table t(p decimal(20,4) primary key,id int)",
		"insert into t values(-1,1),(0,2),(0.0001,3),(0.5,4),(0.9999,5),(1,6),(1.0001,7),(2,8)",
		"create table plain(p decimal(20,4),id int)",
		"insert into plain select * from t",
		"create table d15(p decimal(15,4) primary key,id int)",
		"insert into d15 select * from t",
		"create table d50(p decimal(50,4) primary key,id int)",
		"insert into d50 select * from t",
		"create table c(a int,b decimal(20,4),id int,primary key(a,b))",
		"insert into c select 1,p,id from t",
		"create table cb(p decimal(20,4),id int) cluster by p",
		"insert into cb select * from t",
	} {
		_, err = conn.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}
	type check struct {
		name, query string
		want        []int
	}
	checks := []check{
		{"p_lt_1", "select id from t where p<1 order by id", []int{1, 2, 3, 4, 5}},
		{"p_lt_1_scaled", "select id from t where p<1.0000 order by id", []int{1, 2, 3, 4, 5}},
		{"p_lt_1_cast", "select id from t where p<cast(1 as decimal(38,0)) order by id", []int{1, 2, 3, 4, 5}},
		{"p_le_1", "select id from t where p<=1 order by id", []int{1, 2, 3, 4, 5, 6}},
		{"p_between", "select id from t where p between 0 and 1 order by id", []int{2, 3, 4, 5, 6}},
		{"p_eq_1", "select id from t where p=1 order by id", []int{6}},
		{"p_gt_1", "select id from t where p>1 order by id", []int{7, 8}},
		{"p_lt_null", "select id from t where p<null order by id", []int{}},
		{"p_in_single", "select id from t where p in (1) order by id", []int{6}},
		{"p_in_mixed_scale", "select id from t where p in (0.5,1.00000) order by id", []int{4, 6}},
		{"or_mixed_scale", "select id from t where p=0 or p=1.0001 order by id", []int{2, 7}},
		{"or_lossy_scale", "select id from t where p=0 or p<0.50005 order by id", []int{1, 2, 3, 4}},
		{"in_lossy_scale", "select id from t where p in (0.5,0.50005) order by id", []int{4}},
		{"in_with_null", "select id from t where p in (0.5,null) order by id", []int{4}},
		{"in_only_null", "select id from t where p in (null) order by id", []int{}},
		{"negative_lower", "select id from t where p between -1 and 0.5 order by id", []int{1, 2, 3, 4}},
		{"exact_high_scale", "select id from t where p<0.00010 order by id", []int{1, 2}},
		{"lossy_high_scale_lt", "select id from t where p<0.50005 order by id", []int{1, 2, 3, 4}},
		{"lossy_high_scale_gt", "select id from t where p>0.50005 order by id", []int{5, 6, 7, 8}},
		{"lossy_between", "select id from t where p between 0.00005 and 0.50000 order by id", []int{3, 4}},
		{"plain_p_lt_1", "select id from plain where p<1 order by id", []int{1, 2, 3, 4, 5}},
		{"d15_p_lt_1", "select id from d15 where p<1 order by id", []int{1, 2, 3, 4, 5}},
		{"d50_p_lt_1", "select id from d50 where p<1 order by id", []int{1, 2, 3, 4, 5}},
		{"composite_pk", "select id from c where a=1 and b<1 order by id", []int{1, 2, 3, 4, 5}},
		{"cluster_by", "select id from cb where p<1 order by id", []int{1, 2, 3, 4, 5}},
	}
	readIDs := func(rows *sql.Rows) []int {
		t.Helper()
		defer rows.Close()
		got := []int{}
		for rows.Next() {
			var id int
			require.NoError(t, rows.Scan(&id))
			got = append(got, id)
		}
		require.NoError(t, rows.Err())
		return got
	}
	ids := func(query string) []int {
		t.Helper()
		rows, err := conn.QueryContext(ctx, query)
		require.NoError(t, err, query)
		defer rows.Close()
		got := readIDs(rows)
		require.NoError(t, rows.Err())
		return got
	}
	run := func(stage string) {
		t.Helper()
		for _, c := range checks {
			got := ids(c.query)
			t.Logf("stage=%s name=%s got=%v want=%v", stage, c.name, got, c.want)
			assert.Equal(t, c.want, got, c.name)
		}
		rows, err := conn.QueryContext(ctx, "select id,p<1 from t order by id")
		require.NoError(t, err)
		defer rows.Close()
		var projection []int
		for rows.Next() {
			var id, matched int
			require.NoError(t, rows.Scan(&id, &matched))
			projection = append(projection, matched)
		}
		require.NoError(t, rows.Err())
		assert.Equal(t, []int{1, 1, 1, 1, 1, 0, 0, 0}, projection)
	}
	run("before_flush")
	for _, table := range []string{"t", "d15", "d50", "c", "cb"} {
		var response string
		require.NoError(t, conn.QueryRowContext(ctx, "select mo_ctl('dn','flush','decimal_sort_key_scale."+table+"')").Scan(&response))
		require.NotEmpty(t, response)
	}
	run("after_flush")

	var overflowID int
	err = conn.QueryRowContext(ctx, "select id from t where p<99999999999999999999999999999999999999 order by id").Scan(&overflowID)
	require.Error(t, err)
	require.Contains(t, err.Error(), "20301")

	stmt, err := conn.PrepareContext(ctx, "select id from t where p<? order by id")
	require.NoError(t, err)
	defer stmt.Close()
	for _, tc := range []struct {
		bound any
		want  []int
	}{
		{int64(1), []int{1, 2, 3, 4, 5}},
		{1.0000, []int{1, 2, 3, 4, 5}},
		{0.50005, []int{1, 2, 3, 4}},
		{0.00010, []int{1, 2}},
	} {
		rows, err := stmt.QueryContext(ctx, tc.bound)
		require.NoError(t, err)
		defer rows.Close()
		assert.Equal(t, tc.want, readIDs(rows), "prepared bound %v", tc.bound)
		require.NoError(t, rows.Err())
	}

	inStmt, err := conn.PrepareContext(ctx, "select id from t where p in (?,?) order by id")
	require.NoError(t, err)
	defer inStmt.Close()
	inRows, err := inStmt.QueryContext(ctx, 0.5, 0.50005)
	require.NoError(t, err)
	defer inRows.Close()
	assert.Equal(t, []int{4}, readIDs(inRows), "prepared in lossy")
	require.NoError(t, inRows.Err())

	nullRows, err := inStmt.QueryContext(ctx, 0.5, nil)
	require.NoError(t, err)
	defer nullRows.Close()
	assert.Equal(t, []int{4}, readIDs(nullRows), "prepared in null")
	require.NoError(t, nullRows.Err())

	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "insert into t values(0.25,9)")
	require.NoError(t, err)
	rows, err := tx.QueryContext(ctx, "select id from t where p<1 order by id")
	require.NoError(t, err)
	defer rows.Close()
	assert.Equal(t, []int{1, 2, 3, 4, 5, 9}, readIDs(rows), "workspace rows")
	require.NoError(t, rows.Err())
	require.NoError(t, tx.Rollback())
	assert.Equal(t, []int{1, 2, 3, 4, 5}, ids("select id from t where p<1 order by id"), "rollback")
}
