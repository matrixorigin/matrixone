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
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

// TestConditionalStringDomain checks text/binary string semantics of
// conditional expressions against results recorded on MySQL 8.4:
//   - a binary literal branch is COERCIBLE and loses to a text column;
//   - COALESCE(txt, bin) is binary-typed, but character-aware functions see
//     the text value of rows taken from txt, also through a merged derived
//     table or scalar subquery, and not through a materialized one.
func TestConditionalStringDomain(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		cn := testutils.RequireCN(t, c, 0)
		db := testutils.OpenCN(t, cn)
		defer db.Close()
		db.SetMaxOpenConns(1)

		conn := testutils.RequireConn(t, ctx, db)
		defer conn.Close()

		dbName := testutils.GetDatabaseName(t)
		_, err := conn.ExecContext(ctx, fmt.Sprintf("create database `%s`", dbName))
		require.NoError(t, err)
		defer func() {
			testutils.RequireExec(t, ctx, conn, fmt.Sprintf("drop database if exists `%s`", dbName))
		}()
		for _, stmt := range []string{
			fmt.Sprintf("use `%s`", dbName),
			"create table sd(id int, txt varchar(16), bin varbinary(16))",
			"insert into sd values (1, '你a', null), (2, null, X'e4bda061'), (3, '你a', X'e4bda061')",
		} {
			testutils.RequireExec(t, ctx, conn, stmt)
		}

		for _, tc := range []struct{ sql, want string }{
			{"select id, char_length(if(txt is not null, txt, _binary '')), charset(if(txt is not null, txt, _binary '')) from sd order by id", "1,2,utf8mb4;2,0,utf8mb4;3,2,utf8mb4"},
			{"select id, hex(reverse(coalesce(txt, _binary ''))), charset(coalesce(txt, X'ff')) from sd order by id", "1,61E4BDA0,utf8mb4;2,,utf8mb4;3,61E4BDA0,utf8mb4"},
			{"select id, char_length(if(txt is not null, txt, bin)), charset(if(id > 0, bin, 'abc')) from sd order by id", "1,4,binary;2,4,binary;3,4,binary"},
			{"select id, char_length(coalesce(txt, bin)), charset(coalesce(txt, bin)), hex(left(coalesce(txt, bin), 1)) from sd order by id", "1,2,binary,E4BDA0;2,4,binary,E4;3,2,binary,E4BDA0"},
			{"select id, hex(reverse(coalesce(txt, bin))), char_length(upper(coalesce(txt, bin))), char_length(lpad(coalesce(txt, bin), 3, 'z')) from sd order by id", "1,61E4BDA0,2,5;2,61A0BDE4,4,3;3,61E4BDA0,2,5"},
			{"select id, char_length(nullif(coalesce(txt, bin), '')), char_length(coalesce(reverse(coalesce(txt, bin)), '')) from sd order by id", "1,2,2;2,4,4;3,2,2"},
			{"select id, locate('a', coalesce(txt, bin)), coalesce(txt, bin) like '__', hex(coalesce(txt, bin)) from sd order by id", "1,4,0,E4BDA061;2,4,0,E4BDA061;3,4,0,E4BDA061"},
			{"select id, char_length(x), hex(left(x, 1)) from (select id, coalesce(txt, bin) x from sd) d order by id", "1,2,E4BDA0;2,4,E4;3,2,E4BDA0"},
			{"select id, char_length(x) from (select id, coalesce(txt, bin) x from sd limit 3) d order by id", "1,4;2,4;3,4"},
			{"select char_length((select coalesce(txt, bin) from sd where id = 1 limit 1))", "2"},
		} {
			require.Equal(t, tc.want, queryRowsAsText(t, ctx, conn, tc.sql), tc.sql)
		}

		t.Run("text byte capacity", func(t *testing.T) {
			testutils.RequireExec(t, ctx, conn, "create table labels(id int, t tinytext, v varchar(255), s text, m mediumtext)")
			testutils.RequireExec(t, ctx, conn, `insert into labels values
				(1, null, concat(repeat('中',85),'A'), null, repeat('x',65536)),
				(2, null, repeat('中',85), 'short', null)`)
			testutils.RequireExec(t, ctx, conn, "delete from labels where coalesce(t,v) = repeat('中',85)")
			requireNoWarnings(t, ctx, conn)
			require.Equal(t, "1", queryRowsAsText(t, ctx, conn, "select id from labels"))
			testutils.RequireExec(t, ctx, conn, `create table chosen as
				select ifnull(t,v) as label, case when s is null then m else s end as payload from labels`)
			require.Equal(t, "256,A,65536", queryRowsAsText(t, ctx, conn, "select length(label), right(label,1), length(payload) from chosen"))
		})

		t.Run("year and text retain selected values", func(t *testing.T) {
			testutils.RequireExec(t, ctx, conn, "create table years_src(id int, y year, s varchar(1), note mediumtext)")
			testutils.RequireExec(t, ctx, conn, `insert into years_src values
				(1, 2025, null, null), (2, null, 'x', repeat('z', 66560)), (3, 0, null, null)`)
			testutils.RequireExec(t, ctx, conn, `create table years_copy as
				select id, coalesce(y,s) as a, if(y is null,s,y) as b,
				       case when y is null then s else y end as c, ifnull(y,note) as d
				from years_src`)
			requireNoWarnings(t, ctx, conn)
			require.Equal(t, "2025,2025,2025,4;x,x,x,66560;0000,0000,0000,4", queryRowsAsText(t, ctx, conn,
				"select a,b,c,length(d) from years_copy order by id"))
		})

		t.Run("temporal text fallbacks", func(t *testing.T) {
			testutils.RequireExec(t, ctx, conn, "create table dates(id int, d date, dt datetime, tm time, s mediumtext)")
			testutils.RequireExec(t, ctx, conn, "insert into dates values (1, null, null, null, repeat('x', 66560)), (2, '2024-05-01', '2024-05-01 10:00:00', '10:00:00', null)")
			rows, err := conn.QueryContext(ctx, `select ifnull(d, 'N/A'), ifnull(dt, ''), ifnull(tm, 'none'),
				if(d is null, 'N/A', d), case when d is not null then d else 'N/A' end
				from dates order by id`)
			require.NoError(t, err)
			defer rows.Close()
			cols, err := rows.ColumnTypes()
			require.NoError(t, err)
			require.Len(t, cols, 5)
			for _, col := range cols {
				require.Equal(t, "VARCHAR", col.DatabaseTypeName(), col.Name())
			}
			// Scan into strings so a NULL cannot pass as an empty fallback.
			for _, want := range [][5]string{
				{"N/A", "", "none", "N/A", "N/A"},
				{"2024-05-01", "2024-05-01 10:00:00", "10:00:00", "2024-05-01", "2024-05-01"},
			} {
				require.True(t, rows.Next())
				var got [5]string
				require.NoError(t, rows.Scan(&got[0], &got[1], &got[2], &got[3], &got[4]))
				require.Equal(t, want, got)
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
			requireNoWarnings(t, ctx, conn)
			require.Equal(t, "1", queryRowsAsText(t, ctx, conn, "select count(*) from dates where ifnull(d, '') = ''"))
			requireNoWarnings(t, ctx, conn)
			testutils.RequireExec(t, ctx, conn, `create table copied as
				select ifnull(d,s) as val, if(tm is null,s,tm) as picked, coalesce(dt,s) as fallback
				from dates where id=1`)
			require.Equal(t, "66560,66560,66560", queryRowsAsText(t, ctx, conn, "select length(val), length(picked), length(fallback) from copied"))

			testutils.RequireExec(t, ctx, conn, "insert into dates(id) values (3)")
			testutils.RequireExec(t, ctx, conn, "delete from dates where coalesce(d,s) is null")
			requireNoWarnings(t, ctx, conn)
			require.Equal(t, "1;2", queryRowsAsText(t, ctx, conn, "select id from dates order by id"))
		})
	})
}

// queryRowsAsText renders a result as comma-separated fields and
// semicolon-separated rows; NULL renders as an empty field.
func queryRowsAsText(t *testing.T, ctx context.Context, conn *sql.Conn, query string) string {
	rows, err := conn.QueryContext(ctx, query)
	require.NoError(t, err, query)
	defer rows.Close()
	columns, err := rows.Columns()
	require.NoError(t, err)
	values := make([]sql.RawBytes, len(columns))
	targets := make([]any, len(values))
	for i := range values {
		targets[i] = &values[i]
	}
	var got []string
	for rows.Next() {
		require.NoError(t, rows.Scan(targets...))
		fields := make([]string, len(values))
		for i, value := range values {
			fields[i] = string(value)
		}
		got = append(got, strings.Join(fields, ","))
	}
	require.NoError(t, rows.Err())
	return strings.Join(got, ";")
}
