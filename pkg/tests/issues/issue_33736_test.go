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

package issues

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestIssue33736ConstantFalseFilterSkipsInput(t *testing.T) {
	runAuthenticatedClusterTest(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()

		count := func(query string) int {
			var n int
			require.NoError(t, db.QueryRowContext(ctx, query).Scan(&n))
			return n
		}
		require.Zero(t, count("select count(*) from generate_series(1,16384) g where 1=0"))
		require.Zero(t, count("select count(*) from generate_series(1,16384) g where null"))
		require.Zero(t, count("select count(x) from (values row(1), row(2), row(3)) v(x) where 1=0"))
		require.Zero(t, count("select count(x) from (values row(1), row(2), row(3)) v(x) where null"))
		require.Zero(t, count("select count(*) from generate_series(1,0,1) g"))
		require.Equal(t, 4, count("select count(*) from generate_series(1,4) g where 1=1"))
		require.Equal(t, 2, count("select count(*) from generate_series(1,4) g where 1=0 or g.result>2"))

		rows, err := db.QueryContext(ctx, "select g.result from generate_series(1,16384) g where 1=0")
		require.NoError(t, err)
		defer func() { require.NoError(t, rows.Close()) }()
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		var sum sql.NullInt64
		require.NoError(t, db.QueryRowContext(ctx,
			"select sum(g.result) from generate_series(1,16384) g where 1=0").Scan(&sum))
		require.False(t, sum.Valid)

		stmt, err := db.PrepareContext(ctx, "select count(*) from generate_series(1,16384) g where 1=0")
		require.NoError(t, err)
		defer stmt.Close()
		for range 2 {
			var n int
			require.NoError(t, stmt.QueryRowContext(ctx).Scan(&n))
			require.Zero(t, n)
		}

		for _, predicate := range []string{"1=0", "null"} {
			physical, err := testutils.QueryTextResult(ctx, db,
				"explain phyplan analyze select count(*) from generate_series(1,16384) g where "+predicate)
			require.NoError(t, err)
			require.Contains(t, physical.Text, "tablefunction CallNum:0", physical.Text)
		}
		physical, err := testutils.QueryTextResult(ctx, db,
			"explain phyplan analyze select count(x) from (values row(1), row(2), row(3)) v(x) where 1=0")
		require.NoError(t, err)
		require.Contains(t, physical.Text, "valuescan CallNum:0", physical.Text)
	})
}

func TestIssue33736LiteralFalseRecursiveMemberPreservesProgress(t *testing.T) {
	runAuthenticatedClusterTest(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		db.SetMaxOpenConns(1)
		defer db.Close()

		query := func(falsePredicate string) string {
			return fmt.Sprintf(`WITH RECURSIVE r(n) AS (
  SELECT 0
  UNION ALL
  SELECT n + 1 FROM r WHERE %s
  UNION ALL
  SELECT n + 1 FROM r WHERE n < 3
)
SELECT n FROM r ORDER BY n`, falsePredicate)
		}
		logical, err := testutils.QueryTextResult(ctx, db, "EXPLAIN "+query("1=0"))
		require.NoError(t, err)
		require.Contains(t, logical.Text, "Filter Cond: false", logical.Text)

		queryRows := func(sqlText string) []int {
			rows, err := db.QueryContext(ctx, sqlText)
			require.NoError(t, err)
			defer rows.Close()
			var got []int
			for rows.Next() {
				var n int
				require.NoError(t, rows.Scan(&n))
				got = append(got, n)
			}
			require.NoError(t, rows.Err())
			return got
		}
		want := []int{0, 1, 2, 3}
		require.Equal(t, want, queryRows(query("n < 0")))
		for _, predicate := range []string{"1=0", "null"} {
			require.Equal(t, want, queryRows(query(predicate)), predicate)
		}
	})
}

func TestIssue33736FalseFilterPreservesTableFunctionArgumentEffects(t *testing.T) {
	runAuthenticatedClusterTest(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		db.SetMaxOpenConns(1)
		defer db.Close()

		_, err = db.ExecContext(ctx, "drop database if exists argument_effects")
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, "create database argument_effects")
		require.NoError(t, err)
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err := db.ExecContext(cleanupCtx, "drop database if exists argument_effects")
			require.NoError(t, err)
		}()
		_, err = db.ExecContext(ctx, "use argument_effects")
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, "create sequence argument_plan_seq start with 1")
		require.NoError(t, err)
		logical, err := testutils.QueryTextResult(ctx, db, `EXPLAIN SELECT COUNT(*) FROM UNNEST(CAST(CONCAT('[', CAST(NEXTVAL('argument_plan_seq') AS VARCHAR), ']') AS JSON)) n WHERE 1=0`)
		require.NoError(t, err)
		require.Contains(t, logical.Text, "Filter Cond: false", logical.Text)

		for _, tc := range []struct {
			name      string
			sequence  string
			predicate string
		}{
			{name: "nonliteral control", sequence: "argument_control_seq", predicate: "n.path is null"},
			{name: "literal false", sequence: "argument_false_seq", predicate: "1=0"},
			{name: "literal null", sequence: "argument_null_seq", predicate: "null"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err = db.ExecContext(ctx, "create sequence "+tc.sequence+" start with 1")
				require.NoError(t, err)
				query := fmt.Sprintf(`SELECT COUNT(*) FROM UNNEST(CAST(CONCAT('[', CAST(NEXTVAL('%s') AS VARCHAR), ']') AS JSON)) n WHERE %s`, tc.sequence, tc.predicate)
				var count int
				require.NoError(t, db.QueryRowContext(ctx, query).Scan(&count))
				require.Zero(t, count)
				var current string
				require.NoError(t, db.QueryRowContext(ctx, "select currval('"+tc.sequence+"')").Scan(&current))
				require.Equal(t, "1", current, "table-function argument must evaluate exactly once")
			})
		}
	})
}

func TestIssue33736FalseFilterPreservesGenerateSeriesDiagnostics(t *testing.T) {
	runAuthenticatedClusterTest(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		db.SetMaxOpenConns(1)
		defer db.Close()

		tests := []struct {
			name  string
			query string
		}{
			{
				name:  "datetime interval overflow",
				query: `SELECT COUNT(*) FROM generate_series('2020-01-01 00:00:00', '2021-01-01 00:00:00', '288230376151711744 second') g WHERE 1=0`,
			},
			{
				name:  "datetime zero step under null filter",
				query: `SELECT COUNT(*) FROM generate_series('2020-01-01 00:00:00', '2021-01-01 00:00:00', '0 second') g WHERE null`,
			},
			{
				name:  "numeric zero step",
				query: `SELECT COUNT(*) FROM generate_series(1, 3, 0) g WHERE 1=0`,
			},
			{
				name:  "null start",
				query: `SELECT COUNT(*) FROM generate_series(null, 3) g WHERE 1=0`,
			},
			{
				name:  "null end",
				query: `SELECT COUNT(*) FROM generate_series(1, null) g WHERE 1=0`,
			},
			{
				name:  "null step",
				query: `SELECT COUNT(*) FROM generate_series(1, 3, null) g WHERE 1=0`,
			},
			{
				name:  "invalid string step",
				query: `SELECT COUNT(*) FROM generate_series(1, 3, 'bad step') g WHERE 1=0`,
			},
		}
		logical, err := testutils.QueryTextResult(ctx, db, "EXPLAIN "+tests[0].query)
		require.NoError(t, err)
		require.Contains(t, logical.Text, "Filter Cond: false", logical.Text)
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				var count int
				require.Error(t, db.QueryRowContext(ctx, tc.query).Scan(&count))
			})
		}
	})
}
