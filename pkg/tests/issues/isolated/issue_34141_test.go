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
	"strings"
	"testing"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

const timestampAdd34141CTE = `
WITH events AS (
  SELECT 9007199254740992 AS ref, CAST('2024-03-01 07:59:58.000000' AS DATETIME(6)) AS at_local, 480 AS offset_min
  UNION ALL SELECT 9007199254740993, CAST('2024-02-29 18:59:58.000000' AS DATETIME(6)), -300
  UNION ALL SELECT 9007199254740994, CAST('2024-03-01 05:44:58.000000' AS DATETIME(6)), 345
  UNION ALL SELECT 9007199254740995, CAST('2024-02-29 18:59:58.250001' AS DATETIME(6)), -300
  UNION ALL SELECT 9007199254740996, CAST('2024-02-29 23:59:58.250001' AS DATETIME(6)), 0
  UNION ALL SELECT 9007199254740997, CAST('2024-03-01 05:45:00.000008' AS DATETIME(6)), 345
  UNION ALL SELECT 9007199254740998, CAST('2024-03-01 08:00:00.250009' AS DATETIME(6)), 480
), normalized AS (
  SELECT ref, TIMESTAMPADD(MINUTE, -offset_min, at_local) AS utc FROM events
)
`

func TestIssue34141TimestampAddPrecision(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithDataPath(t.TempDir()), embed.WithCNCount(1))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()
	ctx := t.Context()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	t.Run("original_query", func(t *testing.T) {
		rows, err := conn.QueryContext(ctx, timestampAdd34141CTE+`SELECT ref, DATE_FORMAT(utc, '%Y-%m-%d %H:%i:%s.%f') AS normalized_utc,
       utc >= '2024-02-29 23:59:58.250001'
         AND utc < '2024-03-01 00:00:00.250009' AS plain_in_window,
       utc >= CAST('2024-02-29 23:59:58.250001' AS DATETIME(6))
         AND utc < CAST('2024-03-01 00:00:00.250009' AS DATETIME(6)) AS typed_in_window,
       utc >= '2024-02-29 23:59:58.250001' AS plain_ge_lower,
       utc < '2024-03-01 00:00:00.250009' AS plain_lt_upper
FROM normalized ORDER BY ref;`)
		require.NoError(t, err)
		defer rows.Close()

		var actual [][6]string
		for rows.Next() {
			var row [6]string
			require.NoError(t, rows.Scan(&row[0], &row[1], &row[2], &row[3], &row[4], &row[5]))
			actual = append(actual, row)
		}
		require.NoError(t, rows.Err())
		t.Logf("ref, normalized UTC, plain window, typed window, plain >= lower, plain < upper: %v", actual)
		require.Equal(t, [][6]string{
			{"9007199254740992", "2024-02-29 23:59:58.000000", "0", "0", "0", "1"},
			{"9007199254740993", "2024-02-29 23:59:58.000000", "0", "0", "0", "1"},
			{"9007199254740994", "2024-02-29 23:59:58.000000", "0", "0", "0", "1"},
			{"9007199254740995", "2024-02-29 23:59:58.250001", "1", "1", "1", "1"},
			{"9007199254740996", "2024-02-29 23:59:58.250001", "1", "1", "1", "1"},
			{"9007199254740997", "2024-03-01 00:00:00.000008", "1", "1", "1", "1"},
			{"9007199254740998", "2024-03-01 00:00:00.250009", "0", "0", "1", "0"},
		}, actual)
	})

	const window = " WHERE utc >= '2024-02-29 23:59:58.250001' AND utc < '2024-03-01 00:00:00.250009' ORDER BY ref"
	for _, tc := range []struct{ name, source string }{
		{"cte_where", "normalized"},
		{"derived_table_order_by_limit", "(SELECT ref, utc FROM normalized ORDER BY ref LIMIT 7) AS limited"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ids, err := testutils.QueryText(ctx, conn, timestampAdd34141CTE+"SELECT ref FROM "+tc.source+window)
			require.NoError(t, err)
			require.Equal(t, "9007199254740995\n9007199254740996\n9007199254740997", ids)
		})
	}

	t.Run("metadata", func(t *testing.T) {
		exec := func(statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		exec("CREATE DATABASE timestampadd_34141")
		exec("USE timestampadd_34141")
		exec("SET time_zone = '+00:00'")
		exec("CREATE TABLE source (dt DATETIME(6), ts TIMESTAMP(6))")
		exec("INSERT INTO source VALUES ('2024-02-29 23:58:58.250001', '2024-02-29 23:58:58.250001')")

		const selectUTC = "SELECT TIMESTAMPADD(MINUTE, 1, dt) AS utc, TIMESTAMPADD(MINUTE, 1, ts) AS ts_utc FROM source"
		exec("CREATE VIEW normalized_view AS " + selectUTC)
		// CTAS reparses its generated INSERT. Selecting through the view keeps
		// the TIMESTAMPADD unit keyword in the stored view definition.
		exec("CREATE TABLE normalized_table AS SELECT utc, ts_utc FROM normalized_view")
		t.Run("column_types", func(t *testing.T) {
			rows, err := conn.QueryContext(ctx, `
SELECT atttyp FROM mo_catalog.mo_columns
WHERE att_database = 'timestampadd_34141' AND att_relname IN ('normalized_table', 'normalized_view')
  AND attname IN ('utc', 'ts_utc')
ORDER BY att_relname, attnum`)
			require.NoError(t, err)
			defer rows.Close()

			for _, oid := range []types.T{types.T_datetime, types.T_timestamp, types.T_datetime, types.T_timestamp} {
				require.True(t, rows.Next())
				var raw []byte
				require.NoError(t, rows.Scan(&raw))
				var typ types.Type
				require.NoError(t, typ.Unmarshal(raw))
				require.Equal(t, oid, typ.Oid)
				require.Equal(t, int32(6), typ.Scale)
				require.Equal(t, int32(6), typ.Width)
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})

		var tableName, ddl string
		require.NoError(t, conn.QueryRowContext(ctx, "SHOW CREATE TABLE normalized_table").Scan(&tableName, &ddl))
		require.Equal(t, "normalized_table", tableName)
		require.Contains(t, ddl, "`utc` datetime(6)")
		require.Contains(t, ddl, "`ts_utc` timestamp(6)")
		const createPrefix = "CREATE TABLE `normalized_table`"
		definition, ok := strings.CutPrefix(ddl, createPrefix)
		require.True(t, ok, "expected CREATE TABLE for normalized_table")
		exec("CREATE TABLE `replayed_table`" + definition)
		exec("INSERT INTO replayed_table SELECT utc, ts_utc FROM normalized_table")

		for _, table := range []string{"normalized_view", "normalized_table", "replayed_table"} {
			var datetime, timestamp string
			var matches bool
			err := conn.QueryRowContext(ctx, `SELECT utc, ts_utc,
    ts_utc >= '2024-02-29 23:59:58.250001' AND ts_utc < '2024-02-29 23:59:58.250002'
    FROM `+table).Scan(&datetime, &timestamp, &matches)
			require.NoError(t, err, table)
			require.Equal(t, "2024-02-29 23:59:58.250001", datetime, table)
			require.Equal(t, datetime, timestamp, table)
			require.True(t, matches, table)
		}
	})
}
