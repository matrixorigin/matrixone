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

package sqlintegration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestCatalogMetadataFunctions(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		runCatalogMetadataFunctions(t, cluster)
	})
}

func runCatalogMetadataFunctions(t *testing.T, cluster embed.Cluster) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/metadata_functions", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	admin, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer func() { require.NoError(t, admin.Close()) }()
	require.NoError(t, testutils.WaitSystemBootstrap(ctx, admin))
	defer cleanupSQLIntegration(t, cn, "drop database if exists decimal_extrema", "drop database if exists metadata_functions")
	execSQLRequire(t, ctx, admin, "create database metadata_functions")

	const width = 256
	columns := make([]string, width)
	for i := range columns {
		columns[i] = fmt.Sprintf("col%d int default %d", i, i)
	}
	execSQLRequire(t, ctx, db, "create table wide ("+strings.Join(columns, ",")+")")
	const extremaQuery = "select mo_table_col_min(att_database, att_relname, upper(attname)), " +
		"mo_table_col_max(att_database, att_relname, attname) from mo_catalog.mo_columns " +
		"where att_database='metadata_functions' and att_relname='wide' " +
		"and attname like 'col%' order by attnum"
	checkExtrema := func(empty bool) {
		t.Helper()
		rows, err := db.QueryContext(ctx, extremaQuery)
		require.NoError(t, err)
		defer rows.Close()
		var i int
		for rows.Next() {
			var lo, hi sql.NullInt64
			require.NoError(t, rows.Scan(&lo, &hi))
			if empty {
				require.False(t, lo.Valid)
				require.False(t, hi.Valid)
			} else {
				require.Equal(t, sql.NullInt64{Int64: int64(i), Valid: true}, lo)
				require.Equal(t, sql.NullInt64{Int64: int64(i + width), Valid: true}, hi)
			}
			i++
		}
		require.NoError(t, rows.Err())
		require.Equal(t, width, i)
	}
	checkExtrema(true)
	values := make([]string, width)
	for i := range values {
		values[i] = fmt.Sprint(i + width)
	}
	execSQLRequire(t, ctx, db, "insert into wide (col0) values (0)")
	execSQLRequire(t, ctx, db, "insert into wide values ("+strings.Join(values, ",")+")")
	execSQLRequire(t, ctx, db, "select mo_ctl('dn','flush','metadata_functions.wide')")
	checkExtrema(false)
	var absent sql.NullString
	require.NoError(t, db.QueryRowContext(ctx, "select mo_table_col_max('metadata_functions','wide','absent')").Scan(&absent))
	require.False(t, absent.Valid)

	execSQLRequire(t, ctx, db, "create sequence seq start with 42")
	var value string
	require.ErrorContains(t, db.QueryRowContext(ctx, "select nextval('wide')").Scan(&value), "Table input is not a sequence")
	const count = 8192
	rows, err := db.QueryContext(ctx, "select nextval('seq') from generate_series(1,8192) g")
	require.NoError(t, err)
	defer rows.Close()
	var i int
	for rows.Next() {
		var got int
		require.NoError(t, rows.Scan(&got))
		require.Equal(t, 42+i, got)
		i++
	}
	require.NoError(t, rows.Err())
	require.Equal(t, count, i)

	// Regression for issue #33205 on the same fixture: mo_table_col_min/max
	// must render DECIMAL extrema with the chosen column's declared scale.
	execSQLRequire(t, ctx, admin, "create database decimal_extrema")
	const extent = "(a int, d64 decimal(10,3), b int, d128 decimal(19,4), c int, dzero decimal(6,0))"
	execSQLRequire(t, ctx, db, "create table decimal_extrema.extrema "+extent)
	execSQLRequire(t, ctx, db, "create table decimal_extrema.never_inserted "+extent)
	// Two flushes leave two persisted objects so the metadata functions read
	// persisted zonemap ranges instead of a single in-memory block.
	execSQLRequire(t, ctx, db, "insert into decimal_extrema.extrema values (1, -12.500, 10, -0.5000, 100, -5)")
	execSQLRequire(t, ctx, db, "select mo_ctl('dn','flush','decimal_extrema.extrema')")
	execSQLRequire(t, ctx, db, "insert into decimal_extrema.extrema values (2, 7.250, 20, 7.2500, 200, 42)")
	execSQLRequire(t, ctx, db, "insert into decimal_extrema.extrema values (3, 12345.678, 30, 99999999999999.9999, 300, 999999)")
	execSQLRequire(t, ctx, db, "select mo_ctl('dn','flush','decimal_extrema.extrema')")
	decimalExtrema := []struct {
		column   string
		min, max string
	}{
		{"d64", "-12.500", "12345.678"},            // Decimal64, negative min with trailing zeros
		{"d128", "-0.5000", "99999999999999.9999"}, // Decimal128, scale 4 extrema on both sides
		{"a", "1", "3"},                            // int anchors around decimal positions
		{"b", "10", "30"},
		{"c", "100", "300"},
		{"dzero", "-5", "999999"}, // scale-zero DECIMAL control
	}
	for _, w := range decimalExtrema {
		t.Run("decimal extrema "+w.column, func(t *testing.T) {
			// "where a > 0" matches every row, so the ordinary aggregate oracle
			// covers exactly the rows whose extrema must match the metadata.
			var aggLo, aggHi sql.NullString
			require.NoError(t, db.QueryRowContext(ctx,
				"select min("+w.column+"), max("+w.column+") from decimal_extrema.extrema where a > 0").Scan(&aggLo, &aggHi))
			require.True(t, aggLo.Valid, "aggregate min for %s", w.column)
			require.True(t, aggHi.Valid, "aggregate max for %s", w.column)
			require.Equal(t, w.min, aggLo.String, "aggregate min for %s", w.column)
			require.Equal(t, w.max, aggHi.String, "aggregate max for %s", w.column)

			var lo, hi sql.NullString
			require.NoError(t, db.QueryRowContext(ctx,
				"select mo_table_col_min('decimal_extrema','extrema','"+w.column+"'), "+
					"mo_table_col_max('decimal_extrema','extrema','"+w.column+"')").
				Scan(&lo, &hi))
			require.True(t, lo.Valid, "mo_table_col_min for %s", w.column)
			require.True(t, hi.Valid, "mo_table_col_max for %s", w.column)
			require.Equal(t, w.min, lo.String, "mo_table_col_min for %s", w.column)
			require.Equal(t, w.max, hi.String, "mo_table_col_max for %s", w.column)
		})
	}
	t.Run("decimal extrema never_inserted is null", func(t *testing.T) {
		var lo, hi sql.NullString
		require.NoError(t, db.QueryRowContext(ctx,
			"select mo_table_col_min('decimal_extrema','never_inserted','d128'), "+
				"mo_table_col_max('decimal_extrema','never_inserted','d128')").Scan(&lo, &hi))
		require.False(t, lo.Valid)
		require.False(t, hi.Valid)
	})
	t.Run("decimal extrema absent_column is null", func(t *testing.T) {
		var missing sql.NullString
		require.NoError(t, db.QueryRowContext(ctx,
			"select mo_table_col_max('decimal_extrema','extrema','absent')").Scan(&missing))
		require.False(t, missing.Valid)
	})
}
