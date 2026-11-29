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
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"

	"github.com/stretchr/testify/require"
)

// Wire contracts for a Year order key in a bounded numeric RANGE frame
// (#33171): the selected key column answers YEAR result metadata while the
// offset executes in the signed integral domain, and the authored ascending
// example returns the equal-peer group and the NULL key group. An INTERVAL
// bound on the same key is rejected during binding for SELECT and EXPLAIN
// alike (#33396); a DATE key keeps its interval frame behavior.
func TestYearNumericRangeWireContracts(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(1)
		defer cleanupSQLIntegration(t, cn, "drop database if exists year_range_wire")
		for _, q := range []string{
			"create database year_range_wire",
			"use year_range_wire",
			"create table y(id int primary key, k year, v int)",
			"insert into y values (1,2020,10),(2,2021,20),(3,2021,30),(4,2022,40),(5,2024,50),(6,NULL,60)",
			"create table dt(id int primary key, d date, v int)",
			"insert into dt values (1,'2020-01-01',10),(2,'2021-01-01',20),(3,'2021-06-30',30),(4,'2023-01-01',40),(5,NULL,50)",
		} {
			execSQLRequire(t, ctx, db, q)
		}

		t.Run("year numeric range rows keep year wire metadata", func(t *testing.T) {
			rows, err := db.QueryContext(ctx,
				"select id, k, sum(v) over(order by k range between 1 preceding and current row) s from y order by id")
			require.NoError(t, err)
			defer rows.Close()
			cols, err := rows.ColumnTypes()
			require.NoError(t, err)
			require.Len(t, cols, 3)
			require.Equal(t, "INT", cols[0].DatabaseTypeName(), cols[0].Name())
			require.Equal(t, "YEAR", cols[1].DatabaseTypeName(), cols[1].Name())
			// SUM over an exact-value integer reports DECIMAL, as in MySQL.
			require.Equal(t, "DECIMAL", cols[2].DatabaseTypeName(), cols[2].Name())
			n := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
			want := [][]sql.NullInt64{
				{n(1), n(2020), n(10)},
				{n(2), n(2021), n(60)},
				{n(3), n(2021), n(60)},
				{n(4), n(2022), n(90)},
				{n(5), n(2024), n(50)},
				{n(6), {}, n(60)},
			}
			for i, expected := range want {
				require.True(t, rows.Next(), "row %d", i)
				got := make([]sql.NullInt64, len(cols))
				dest := make([]any, len(cols))
				for j := range dest {
					dest[j] = &got[j]
				}
				require.NoError(t, rows.Scan(dest...))
				require.Equal(t, expected, got)
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})

		rejected := func(t *testing.T, q string) {
			t.Helper()
			_, err := db.ExecContext(ctx, q)
			require.Error(t, err, q)
			var sqlErr *mysql.MySQLError
			require.True(t, errors.As(err, &sqlErr), "%v (%s)", err, q)
			require.EqualValues(t, 1064, sqlErr.Number, q)
			require.Equal(t, "42000", string(sqlErr.SQLState[:]), q)
			require.ErrorContains(t, err,
				"Window '<unnamed window>' with RANGE frame has ORDER BY expression of numeric type, INTERVAL bound value not allowed", q)
		}
		t.Run("year interval bound rejected on select", func(t *testing.T) {
			rejected(t, "select id, sum(v) over(order by k range between interval 1 year preceding and current row) from y order by id")
		})
		t.Run("year interval bound rejected on explain", func(t *testing.T) {
			rejected(t, "explain select id, sum(v) over(order by k range between interval 1 year preceding and current row) from y")
		})

		t.Run("date interval bound positive control", func(t *testing.T) {
			rows, err := db.QueryContext(ctx,
				"select id, d, sum(v) over(order by d range between interval 1 year preceding and current row) s from dt order by id")
			require.NoError(t, err)
			defer rows.Close()
			cols, err := rows.ColumnTypes()
			require.NoError(t, err)
			require.Len(t, cols, 3)
			require.Equal(t, "INT", cols[0].DatabaseTypeName(), cols[0].Name())
			require.Equal(t, "DATE", cols[1].DatabaseTypeName(), cols[1].Name())
			// SUM over an exact-value integer reports DECIMAL, as in MySQL.
			require.Equal(t, "DECIMAL", cols[2].DatabaseTypeName(), cols[2].Name())
			str := func(v string) sql.NullString { return sql.NullString{String: v, Valid: true} }
			want := [][]sql.NullString{
				{str("1"), str("2020-01-01"), str("10")},
				{str("2"), str("2021-01-01"), str("30")},
				{str("3"), str("2021-06-30"), str("50")},
				{str("4"), str("2023-01-01"), str("40")},
				{str("5"), {}, str("50")},
			}
			for i, expected := range want {
				require.True(t, rows.Next(), "row %d", i)
				got := make([]sql.NullString, len(cols))
				dest := make([]any, len(cols))
				for j := range dest {
					dest[j] = &got[j]
				}
				require.NoError(t, rows.Scan(dest...))
				require.Equal(t, expected, got)
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})
	})
}
