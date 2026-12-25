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

package isolated

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	pblock "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/tools/checkpointtool"
	metricv2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBinaryEnumAssignment32814(t *testing.T) {
	path := t.TempDir()
	// This test uses the public MySQL TCP protocol and does not need a
	// second listener. A preexisting non-socket path suppresses that listener.
	noUnix := filepath.Join(path, "skip-unix-listener")
	require.NoError(t, os.WriteFile(noUnix, nil, 0600))
	cluster, err := embed.NewCluster(embed.WithTesting(), embed.WithDataPath(path), embed.WithCNCount(1), embed.WithPreStart(func(s embed.ServiceOperator) {
		if s.ServiceType() == metadata.ServiceType_CN {
			s.Adjust(func(cfg *embed.ServiceConfig) { cfg.CN.Frontend.UnixSocketAddress = noUnix })
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { assert.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	require.NoError(t, cluster.Start())
	c, err := cluster.GetCNService(0)
	require.NoError(t, err)
	baseDSN := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?writeTimeout=25s", c.GetServiceConfig().CN.Frontend.Port)
	// The subtests share a session, not a cumulative SQL deadline. Each
	// exchange has driver read/write timeouts and login and route discovery
	// have their own deadlines. Expiring the session mid-suite would close
	// the connection for every subsequent subtest.
	ctx := t.Context()
	var conn *sql.Conn
	var db *sql.DB
	connect := func(t *testing.T) {
		t.Helper()
		var err error
		db, err = sql.Open("mysql", baseDSN+"&multiStatements=true&readTimeout=25s")
		require.NoError(t, err)
		loginCtx, cancelLogin := context.WithTimeout(ctx, 30*time.Second)
		defer cancelLogin()
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			conn, err = db.Conn(loginCtx)
			if err == nil {
				break
			}
			select {
			case <-loginCtx.Done():
				require.NoError(t, err, "connect to CN (%v)", loginCtx.Err())
			case <-ticker.C:
			}
		}
		// A restarted CN may initially see a shard reported by the previous TN
		// generation, or one that HAKeeper has already assigned for replacement.
		readyCtx, cancelReady := context.WithTimeout(ctx, 30*time.Second)
		defer cancelReady()
		require.NoError(t, embed.WaitTestTNRoute(readyCtx, c))
	}
	closeConnect := func() {
		if conn != nil {
			assert.NoError(t, conn.Close())
			conn = nil
		}
		if db != nil {
			assert.NoError(t, db.Close())
			db = nil
		}
	}
	t.Cleanup(closeConnect)
	connect(t)
	exec := func(t *testing.T, q string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}
	warnings := func(t *testing.T) []string {
		t.Helper()
		rows, err := conn.QueryContext(ctx, "show warnings")
		require.NoError(t, err)
		defer rows.Close()
		var result []string
		for rows.Next() {
			var level, message string
			var code int
			require.NoError(t, rows.Scan(&level, &code, &message))
			result = append(result, fmt.Sprintf("%s %d %s", level, code, message))
		}
		require.NoError(t, rows.Err())
		return result
	}
	type witness struct {
		id       int
		label    string
		hex      string
		position int
	}
	read := func(t *testing.T, table string) []witness {
		t.Helper()
		rs, err := conn.QueryContext(ctx, "select id,cast(e as char),hex(cast(e as char)),e+0 from "+table+" order by id")
		require.NoError(t, err, table)
		defer rs.Close()
		var out []witness
		for rs.Next() {
			var w witness
			require.NoError(t, rs.Scan(&w.id, &w.label, &w.hex, &w.position))
			out = append(out, w)
		}
		require.NoError(t, rs.Err())
		return out
	}
	exec(t, "create database enum_validation_32824")
	exec(t, "use enum_validation_32824")
	opt := " character set utf8mb4 collate utf8mb4_bin"
	src := "enum('A','a')" + opt
	dst := "enum('a','A')" + opt
	mk := func(t *testing.T, table, spec string) {
		t.Helper()
		exec(t, "create table "+table+"(id int primary key,e "+spec+")")
	}
	seeds := []witness{{1, "A", "41", 1}, {2, "a", "61", 2}}
	want := []witness{{1, "A", "41", 2}, {2, "a", "61", 1}}
	mk(t, "seed", src)
	exec(t, "insert into seed values(1,1),(2,2)")
	require.Equal(t, seeds, read(t, "seed"), "numeric input seeds both stored ordinals independently of text lookup")
	t.Run("year assignment", func(t *testing.T) {
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		t.Cleanup(func() { exec(t, "set sql_mode='STRICT_TRANS_TABLES'") })
		exec(t, "create table year_assignment(id int primary key,y year null)")

		t.Run("strict and adjusted writes", func(t *testing.T) {
			for _, expr := range []string{"cast(2156 as signed)", "cast(2156 as unsigned)", "concat('21','56')"} {
				_, err := conn.ExecContext(ctx, "insert into year_assignment values(1,cast(2 as signed)),(2,"+expr+")")
				require.Error(t, err, expr)
				var count int
				require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from year_assignment").Scan(&count))
				require.Zero(t, count, "a failed batch must not commit its valid sibling")
			}
			exec(t, "insert into year_assignment values(1,cast(2 as unsigned)),(2,null)")
			_, err := conn.ExecContext(ctx, "update year_assignment set y=cast(2156 as signed) where id=1")
			require.Error(t, err)
			exec(t, "insert ignore into year_assignment values(3,cast(2156 as unsigned))")
			require.Contains(t, warnings(t), "Warning 1264 Invalid YEAR value \"2156\"")
			exec(t, "insert ignore into year_assignment values(16,2156)")
			require.Contains(t, warnings(t), "Warning 1264 Invalid YEAR value \"2156\"")
			for id, expr := range []string{
				"cast(cast(2156 as signed) as year)",
				"cast(cast(2156 as decimal(8,1)) as year)",
			} {
				exec(t, fmt.Sprintf("insert ignore into year_assignment values(%d,%s)", 18+id, expr))
				var got sql.NullString
				require.NoError(t, conn.QueryRowContext(ctx, "select cast(y as char) from year_assignment where id=?", 18+id).Scan(&got))
				require.False(t, got.Valid, "an explicit CAST is evaluated independently of INSERT IGNORE")
			}
			exec(t, "insert into year_assignment values(17,2.5)")
			exec(t, "set sql_mode=''")
			exec(t, "insert into year_assignment values(4,concat('bad',''))")
			require.Contains(t, warnings(t), "Warning 1366 Invalid YEAR value \"bad\"")
			exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
			var zero, valid string
			var nullable sql.NullString
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(y as char) from year_assignment where id=1").Scan(&valid))
			require.Equal(t, "2002", valid)
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(y as char) from year_assignment where id=2").Scan(&nullable))
			require.False(t, nullable.Valid)
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(y as char) from year_assignment where id=3").Scan(&zero))
			require.Equal(t, "0000", zero)
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(y as char) from year_assignment where id=17").Scan(&valid))
			require.Equal(t, "2003", valid)
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(cast(2156 as signed) as year)").Scan(&nullable))
			require.False(t, nullable.Valid, "a query CAST retains its independent semantics")
		})
		t.Run("defaults", func(t *testing.T) {
			exec(t, "create table year_default(id int primary key,y year default 2)")
			exec(t, "insert into year_default(id) values(1)")
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(y as char) from year_default").Scan(&got))
			require.Equal(t, "2002", got)
			exec(t, "create table year_default_decimal(id int primary key,y year default 2.5)")
			exec(t, "insert into year_default_decimal(id) values(1)")
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(y as char) from year_default_decimal").Scan(&got))
			require.Equal(t, "2003", got)
			_, err := conn.ExecContext(ctx, "create table year_default_invalid(y year default 2156)")
			require.Error(t, err)
		})
		t.Run("prepared input category", func(t *testing.T) {
			stmt, err := conn.PrepareContext(ctx, "insert into year_assignment values(?,?)")
			require.NoError(t, err)
			defer stmt.Close()
			for _, tc := range []struct {
				id    int
				value any
				want  sql.NullString
			}{
				{10, int64(0), sql.NullString{String: "0000", Valid: true}},
				{11, "0", sql.NullString{String: "2000", Valid: true}},
				{12, int64(2), sql.NullString{String: "2002", Valid: true}},
				{13, nil, sql.NullString{}},
				{15, float64(2.5), sql.NullString{String: "2003", Valid: true}},
			} {
				_, err := stmt.ExecContext(ctx, tc.id, tc.value)
				require.NoError(t, err, "parameter %#v", tc.value)
				var got sql.NullString
				require.NoError(t, conn.QueryRowContext(ctx, "select cast(y as char) from year_assignment where id=?", tc.id).Scan(&got))
				require.Equal(t, tc.want, got, "parameter %#v", tc.value)
			}
			_, err = stmt.ExecContext(ctx, 14, int64(2156))
			require.Error(t, err)
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from year_assignment where id=14").Scan(&count))
			require.Zero(t, count)
			update, err := conn.PrepareContext(ctx, "update year_assignment set y=? where id=10")
			require.NoError(t, err)
			defer update.Close()
			_, err = update.ExecContext(ctx, "0")
			require.NoError(t, err)
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(y as char) from year_assignment where id=10").Scan(&got))
			require.Equal(t, "2000", got)
			_, err = update.ExecContext(ctx, int64(0))
			require.NoError(t, err)
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(y as char) from year_assignment where id=10").Scan(&got))
			require.Equal(t, "0000", got)
		})
		t.Run("numeric conversion is consistent across paths", func(t *testing.T) {
			exec(t, "create table year_numeric_paths(id int primary key,d double,n decimal(10,1),i bigint,y year)")
			exec(t, "insert into year_numeric_paths(id,d,n) values(1,-0.1,-0.1),(2,2.5,2.5),(3,69.9,69.9),(4,-0.5,-0.5),(5,2155.5,2155.5)")

			stmt, err := conn.PrepareContext(ctx, "select cast(? as year)")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, stmt.Close()) })
			exec(t, "prepare year_numeric_cast from 'select cast(? as year)'")
			t.Cleanup(func() {
				_, err := conn.ExecContext(ctx, "deallocate prepare year_numeric_cast")
				require.NoError(t, err)
			})
			for _, tc := range []struct {
				id      int
				value   float64
				decimal string
				integer int64
				want    sql.NullInt64
			}{
				{1, -0.1, "-0.1", 0, sql.NullInt64{Int64: 0, Valid: true}},
				{2, 2.5, "2.5", 3, sql.NullInt64{Int64: 2003, Valid: true}},
				{3, 69.9, "69.9", 70, sql.NullInt64{Int64: 1970, Valid: true}},
				{4, -0.5, "-0.5", 0, sql.NullInt64{}},
				{5, 2155.5, "2155.5", 0, sql.NullInt64{}},
			} {
				t.Run(tc.decimal, func(t *testing.T) {
					var double, decimal, prepared sql.NullInt64
					err := conn.QueryRowContext(ctx, "select cast(d as year),cast(n as year) from year_numeric_paths where id=?", tc.id).Scan(&double, &decimal)
					require.NoError(t, err)
					require.Equal(t, tc.want, double)
					require.Equal(t, tc.want, decimal)
					require.NoError(t, stmt.QueryRowContext(ctx, tc.value).Scan(&prepared))
					require.Equal(t, tc.want, prepared, "binary DOUBLE parameter")
					exec(t, "set @year_numeric_arg=cast("+tc.decimal+" as decimal(10,1))")
					require.NoError(t, conn.QueryRowContext(ctx, "execute year_numeric_cast using @year_numeric_arg").Scan(&prepared))
					require.Equal(t, tc.want, prepared, "prepared DECIMAL parameter")
					if !tc.want.Valid {
						_, err = conn.ExecContext(ctx, "update year_numeric_paths set y=d where id=?", tc.id)
						require.Error(t, err)
						_, err = conn.ExecContext(ctx, "update year_numeric_paths set y=n where id=?", tc.id)
						require.Error(t, err)
						var stored sql.NullInt64
						require.NoError(t, conn.QueryRowContext(ctx, "select y from year_numeric_paths where id=?", tc.id).Scan(&stored))
						require.False(t, stored.Valid)
						return
					}
					exec(t, fmt.Sprintf("update year_numeric_paths set i=d where id=%d", tc.id))
					var integer int64
					require.NoError(t, conn.QueryRowContext(ctx, "select i from year_numeric_paths where id=?", tc.id).Scan(&integer))
					require.Equal(t, tc.integer, integer, "integer column assignment")
					for _, column := range []string{"d", "n"} {
						exec(t, fmt.Sprintf("update year_numeric_paths set y=%s where id=%d", column, tc.id))
						var stored sql.NullInt64
						require.NoError(t, conn.QueryRowContext(ctx, "select y from year_numeric_paths where id=?", tc.id).Scan(&stored))
						require.Equal(t, tc.want, stored, column)
					}
				})
			}
			exec(t, "update ignore year_numeric_paths set y=d where id=4")
			require.Contains(t, warnings(t), "Warning 1264 Invalid YEAR value \"-0.5\"")
			var adjusted sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, "select y from year_numeric_paths where id=4").Scan(&adjusted))
			require.Equal(t, sql.NullInt64{Int64: 0, Valid: true}, adjusted)
		})
		t.Run("string whitespace is consistent across paths", func(t *testing.T) {
			exec(t, "create table year_string_paths(s varchar(16), y year)")
			exec(t, "insert into year_string_paths(s) values(' 2024 '),(' 0 ')")
			exec(t, "update year_string_paths set y=s")
			stmt, err := conn.PrepareContext(ctx, "select cast(cast(? as year) as char)")
			require.NoError(t, err)
			defer stmt.Close()
			for _, tc := range []struct{ input, want string }{{" 2024 ", "2024"}, {" 0 ", "2000"}} {
				var cast, stored, prepared string
				require.NoError(t, conn.QueryRowContext(ctx, "select cast(cast(s as year) as char), cast(y as char) from year_string_paths where s=?", tc.input).Scan(&cast, &stored))
				require.NoError(t, stmt.QueryRowContext(ctx, tc.input).Scan(&prepared))
				require.Equal(t, tc.want, cast)
				require.Equal(t, tc.want, stored)
				require.Equal(t, tc.want, prepared)
			}
		})
		t.Run("special type numeric source", func(t *testing.T) {
			exec(t, "create table year_source(id int primary key,e enum('x','3'),s set('x','3'),ye year,ys year)")
			exec(t, "insert into year_source(id,e,s) values(1,'3','3')")
			exec(t, "update year_source set ye=e,ys=s where id=1")
			var ye, ys string
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(ye as char),cast(ys as char) from year_source where id=1").Scan(&ye, &ys))
			require.Equal(t, []string{"2002", "2002"}, []string{ye, ys})
			exec(t, "create table year_selected(id int primary key,ye year,ys year)")
			exec(t, "insert into year_selected select id,e,s from year_source")
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(ye as char),cast(ys as char) from year_selected where id=1").Scan(&ye, &ys))
			require.Equal(t, []string{"2002", "2002"}, []string{ye, ys})
			exec(t, "insert into year_source(id,e,s) values(1,'x','x') on duplicate key update ye=e,ys=s")
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(ye as char),cast(ys as char) from year_source where id=1").Scan(&ye, &ys))
			require.Equal(t, []string{"2002", "2002"}, []string{ye, ys})
			exec(t, "create table year_grouped_mixed(i int,y year,s varchar(10))")
			exec(t, "insert into year_grouped_mixed select e,e,e from (select e from year_source group by e) q")
			var i int
			var label string
			require.NoError(t, conn.QueryRowContext(ctx, "select i,cast(y as char),s from year_grouped_mixed").Scan(&i, &ye, &label))
			require.Equal(t, 2, i)
			require.Equal(t, []string{"2002", "3"}, []string{ye, label})
		})
		t.Run("projection boundaries", func(t *testing.T) {
			exec(t, "create table year_projection(y year)")
			for _, tc := range []struct {
				name, query string
				want        []string
			}{
				{"direct", "select e from year_source", []string{"2002"}},
				{"derived enum", "select e from (select e from year_source) q", []string{"2002"}},
				{"derived set", "select s from (select s from year_source) q", []string{"2002"}},
				{"group", "select e from year_source group by e", []string{"2002"}},
				{"group position", "select e from year_source group by 1", []string{"2002"}},
				{"group set", "select s from year_source group by s", []string{"2002"}},
				{"string expression", "select concat(e,'') from year_source", []string{"2003"}},
				{"scalar enum", "select (select e from year_source limit 1)", []string{"2002"}},
				{"scalar distinct set", "select (select distinct s from year_source)", []string{"2002"}},
				{"scalar text", "select (select cast(e as char) from year_source)", []string{"2003"}},
				{"union", "select e from (select e from year_source union all select e from year_source) q", []string{"2003", "2003"}},
				{"mixed union", "select e from (select e from year_source union all select '3') q", []string{"2003", "2003"}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					exec(t, "delete from year_projection")
					exec(t, "insert into year_projection "+tc.query)
					rows, err := conn.QueryContext(ctx, "select cast(y as char) from year_projection order by y")
					require.NoError(t, err)
					defer rows.Close()
					var got []string
					for rows.Next() {
						var y string
						require.NoError(t, rows.Scan(&y))
						got = append(got, y)
					}
					require.NoError(t, rows.Err())
					require.Equal(t, tc.want, got)
				})
			}
		})
		t.Run("group preserves distinct empty enum ordinals", func(t *testing.T) {
			exec(t, "create table year_empty_source(e enum('','3'))")
			exec(t, "insert ignore into year_empty_source values(0),(1),(2),(null)")
			exec(t, "create table year_empty_target(y year)")
			exec(t, "insert into year_empty_target select e from year_empty_source group by e")
			rows, err := conn.QueryContext(ctx, "select cast(y as char) from year_empty_target order by y")
			require.NoError(t, err)
			defer rows.Close()
			var got []sql.NullString
			for rows.Next() {
				var y sql.NullString
				require.NoError(t, rows.Scan(&y))
				got = append(got, y)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []sql.NullString{{}, {String: "0000", Valid: true}, {String: "2001", Valid: true}, {String: "2002", Valid: true}}, got)
		})
		t.Run("group canonicalizes ambiguous set display", func(t *testing.T) {
			exec(t, "create table year_empty_set_source(s set('','x'))")
			exec(t, "insert into year_empty_set_source values(1),(0),(2),(null)")
			exec(t, "create table year_empty_set_target(y year)")
			exec(t, "insert into year_empty_set_target select s from year_empty_set_source group by s")
			rows, err := conn.QueryContext(ctx, "select cast(y as char) from year_empty_set_target order by y")
			require.NoError(t, err)
			defer rows.Close()
			var got []sql.NullString
			for rows.Next() {
				var y sql.NullString
				require.NoError(t, rows.Scan(&y))
				got = append(got, y)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []sql.NullString{{}, {String: "0000", Valid: true}, {String: "2002", Valid: true}}, got)
		})
	})
	t.Run("SET column collation", func(t *testing.T) {
		t.Run("binary member identity", func(t *testing.T) {
			exec(t, "create table set_binary_30771(id int primary key,s set('a','A') collate utf8mb4_bin,key ix(s))")
			exec(t, "insert into set_binary_30771 values(1,'a'),(2,'A'),(3,'a,A')")
			stmt, err := conn.PrepareContext(ctx, "insert into set_binary_30771 values (?, ?)")
			require.NoError(t, err)
			defer stmt.Close()
			_, err = stmt.ExecContext(ctx, 4, "A")
			require.NoError(t, err)
			rows, err := conn.QueryContext(ctx, "select id,cast(s as unsigned) from set_binary_30771 order by id")
			require.NoError(t, err)
			defer rows.Close()
			var got [][2]int
			for rows.Next() {
				var row [2]int
				require.NoError(t, rows.Scan(&row[0], &row[1]))
				got = append(got, row)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, [][2]int{{1, 1}, {2, 2}, {3, 3}, {4, 2}}, got)
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_binary_30771 force index(ix) where s='A'").Scan(&count))
			require.Equal(t, 2, count)
			_, err = conn.ExecContext(ctx, "insert into set_binary_30771 values(5,'á')")
			require.Error(t, err)
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_binary_30771").Scan(&count))
			require.Equal(t, 4, count)
		})
		t.Run("case insensitive expressions", func(t *testing.T) {
			exec(t, "create table set_ci_31364(s set('a','b') collate utf8mb4_general_ci,key ix(s))")
			exec(t, "insert into set_ci_31364 values('A,B')")
			var equal, like, concat, bitmap int
			require.NoError(t, conn.QueryRowContext(ctx, "select s='A,B',s like 'A%',concat(s,'')='A,B',s+0 from set_ci_31364").Scan(&equal, &like, &concat, &bitmap))
			require.Equal(t, []int{1, 1, 1, 3}, []int{equal, like, concat, bitmap})
			for _, query := range []string{
				"select count(*) from set_ci_31364 ignore index(ix) where s='B,A'",
				"select count(*) from set_ci_31364 force index(ix) where s='B,A'",
			} {
				require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&equal), query)
				require.Zero(t, equal, query)
			}
			exec(t, "create table set_ci_upper(s set('A','B') collate utf8mb4_general_ci)")
			exec(t, "insert into set_ci_upper values('A,B')")
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from (select s from set_ci_31364 union select s from set_ci_upper) u").Scan(&equal))
			require.Equal(t, 1, equal)
			_, err := conn.ExecContext(ctx, "create table set_ci_duplicate(s set('a','á') collate utf8mb4_general_ci)")
			require.Error(t, err)
			exec(t, "alter table set_ci_31364 modify s set('a','b') collate utf8mb4_bin")
			require.NoError(t, conn.QueryRowContext(ctx, "select s='A,B',s+0 from set_ci_31364").Scan(&equal, &bitmap))
			require.Equal(t, []int{0, 3}, []int{equal, bitmap})
			_, err = conn.ExecContext(ctx, "insert into set_ci_31364 values('A')")
			require.Error(t, err)
			exec(t, "create table set_table_ci(s set('x','y')) collate=utf8mb4_general_ci")
			exec(t, "insert into set_table_ci values('X')")
			require.NoError(t, conn.QueryRowContext(ctx, "select s='X',s+0 from set_table_ci").Scan(&equal, &bitmap))
			require.Equal(t, []int{1, 1}, []int{equal, bitmap})
			exec(t, "create table set_column_bin(s set('x','X') collate utf8mb4_bin) collate=utf8mb4_general_ci")
			exec(t, "insert into set_column_bin values('X')")
			require.NoError(t, conn.QueryRowContext(ctx, "select s+0 from set_column_bin").Scan(&bitmap))
			require.Equal(t, 2, bitmap)
			for _, tc := range []struct{ table, collation string }{
				{"set_table_ci", "utf8mb4_general_ci"},
				{"set_column_bin", "utf8mb4_bin"},
			} {
				var charset, collation string
				err := conn.QueryRowContext(ctx, "select character_set_name,collation_name from information_schema.columns where table_schema=database() and table_name=? and column_name='s'", tc.table).Scan(&charset, &collation)
				require.NoError(t, err)
				require.Equal(t, []string{"utf8mb4", tc.collation}, []string{charset, collation})
			}
		})
		t.Run("physical archive preserves SET domain", func(t *testing.T) {
			exec(t, "create stage set_archive url = 'file://"+t.TempDir()+"/'")
			exec(t, "create table set_archive_source(id int primary key,s set('a','b') collate utf8mb4_bin)")
			exec(t, "create table set_archive_target like set_archive_source")
			exec(t, "create table set_archive_mismatch(id int primary key,s set('A','B') collate utf8mb4_bin)")
			exec(t, "insert into set_archive_source values(1,'a')")
			exec(t, "select mo_ctl('dn','flush','enum_validation_32824.set_archive_source')")
			exec(t, "dump table set_archive_source to 'stage://set_archive/data'")
			_, err := conn.ExecContext(ctx, "load table set_archive_mismatch from 'stage://set_archive/data'")
			require.ErrorContains(t, err, "schema does not match")
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_archive_mismatch").Scan(&count))
			require.Zero(t, count)
			exec(t, "load table set_archive_target from 'stage://set_archive/data'")
			var value string
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as char) from set_archive_target").Scan(&value))
			require.Equal(t, "a", value)
		})
		t.Run("collated assignments and loading", func(t *testing.T) {
			exec(t, "create table set_collated_mapping(id int primary key, src set('a','A') collate utf8mb4_bin, dst set('A','a') collate utf8mb4_bin, ci set('a','b') collate utf8mb4_general_ci, bad set('A','b') collate utf8mb4_bin)")
			exec(t, "insert into set_collated_mapping values(1,1,0,0,0),(2,2,0,0,0),(3,3,0,0,0)")
			exec(t, "update set_collated_mapping set dst=src,ci=src")
			var got [][3]int
			func() {
				rows, err := conn.QueryContext(ctx, "select id,cast(dst as unsigned),cast(ci as unsigned) from set_collated_mapping order by id")
				require.NoError(t, err)
				defer rows.Close()
				for rows.Next() {
					var row [3]int
					require.NoError(t, rows.Scan(&row[0], &row[1], &row[2]))
					got = append(got, row)
				}
				require.NoError(t, rows.Err())
			}()
			require.Equal(t, [][3]int{{1, 2, 1}, {2, 1, 1}, {3, 3, 1}}, got)
			_, err := conn.ExecContext(ctx, "update set_collated_mapping set bad=src")
			require.Error(t, err)
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_collated_mapping where cast(bad as unsigned)<>0").Scan(&count))
			require.Zero(t, count, "a failed mapping must roll back the statement")

			exec(t, "create table set_collated_load(s set('a','A') collate utf8mb4_bin)")
			exec(t, "load data inline format='csv', data='a\nA\n' into table set_collated_load")
			require.NoError(t, conn.QueryRowContext(ctx, "select sum(cast(s as unsigned)) from set_collated_load").Scan(&count))
			require.Equal(t, 3, count)
		})
		t.Run("single empty member", func(t *testing.T) {
			exec(t, "create table set_single_empty(id int primary key,s set('') collate utf8mb4_bin,key ix(s))")
			exec(t, "insert into set_single_empty values(1,0),(2,1),(3,null),(4,'')")
			rows, err := conn.QueryContext(ctx, "select id,cast(s as unsigned) from set_single_empty order by id")
			require.NoError(t, err)
			defer rows.Close()
			type bitmapRow struct {
				id    int
				value sql.NullInt64
			}
			var got []bitmapRow
			for rows.Next() {
				var row bitmapRow
				require.NoError(t, rows.Scan(&row.id, &row.value))
				got = append(got, row)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []bitmapRow{
				{1, sql.NullInt64{Int64: 0, Valid: true}},
				{2, sql.NullInt64{Int64: 1, Valid: true}},
				{3, sql.NullInt64{}},
				{4, sql.NullInt64{Int64: 0, Valid: true}},
			}, got)
			var count int
			for _, query := range []string{
				"select count(*) from set_single_empty where s=''",
				"select count(*) from set_single_empty force index(ix) where s=''",
			} {
				require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&count), query)
				require.Equal(t, 3, count, query)
			}
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_single_empty where s=1").Scan(&count))
			require.Equal(t, 1, count)
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_single_empty where id=2").Scan(&count))
			require.Equal(t, 1, count)
			result, err := conn.ExecContext(ctx, "delete from set_single_empty where id=2")
			require.NoError(t, err)
			affected, err := result.RowsAffected()
			require.NoError(t, err)
			require.EqualValues(t, 1, affected)
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_single_empty where id=2").Scan(&count))
			require.Zero(t, count, "deleted row should not remain in the base table")
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_single_empty ignore index(ix) where s=1").Scan(&count))
			require.Zero(t, count, "numeric comparison should observe the deleted bitmap")
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_single_empty force index(ix) where s=1").Scan(&count))
			require.Zero(t, count, "index and table scans must agree after DELETE")
			var name, ddl string
			require.NoError(t, conn.QueryRowContext(ctx, "show create table set_single_empty").Scan(&name, &ddl))
			require.Contains(t, strings.ToLower(ddl), "set('')")
			exec(t, "create table set_single_like like set_single_empty")
			exec(t, "insert into set_single_like values(1,1)")
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned) from set_single_like").Scan(&count))
			require.Equal(t, 1, count)

			exec(t, "create table set_single_default(id int primary key,s set('') collate utf8mb4_bin default (1), z set('') default '')")
			exec(t, "insert into set_single_default(id) values(1)")
			var one, zero int
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned),cast(z as unsigned) from set_single_default where id=1").Scan(&one, &zero))
			require.Equal(t, []int{1, 0}, []int{one, zero})
			require.NoError(t, conn.QueryRowContext(ctx, "show create table set_single_default").Scan(&name, &ddl))
			exec(t, strings.Replace(ddl, "`set_single_default`", "`set_single_replay`", 1))
			exec(t, "insert into set_single_replay(id) values(1)")
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned),cast(z as unsigned) from set_single_replay where id=1").Scan(&one, &zero))
			require.Equal(t, []int{1, 0}, []int{one, zero}, "SHOW CREATE must preserve both default bitmaps")
			exec(t, "alter table set_single_default modify s set('') collate utf8mb4_bin default (1)")
			exec(t, "insert into set_single_default(id) values(2)")
			require.NoError(t, conn.QueryRowContext(ctx, "select sum(cast(s as unsigned)) from set_single_default").Scan(&one))
			require.Equal(t, 2, one)
		})
		t.Run("single empty delete without secondary index", func(t *testing.T) {
			exec(t, "create table set_single_no_index(id int primary key,s set('') collate utf8mb4_bin)")
			exec(t, "insert into set_single_no_index values(1,1)")
			result, err := conn.ExecContext(ctx, "delete from set_single_no_index where id=1")
			require.NoError(t, err)
			affected, err := result.RowsAffected()
			require.NoError(t, err)
			require.EqualValues(t, 1, affected)
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_single_no_index").Scan(&count))
			require.Zero(t, count)
		})
	})
	t.Run("prepared comparison retains parameter type", func(t *testing.T) {
		for _, query := range []string{
			"select count(*) from seed where e=?",
			"select count(*) from (select e from seed) q where e=?",
		} {
			t.Run(query, func(t *testing.T) {
				stmt, err := conn.PrepareContext(ctx, query)
				require.NoError(t, err)
				defer stmt.Close()
				for _, tc := range []struct {
					value any
					want  int
				}{{int64(1), 1}, {"1", 0}, {"A", 1}, {"a", 1}, {int64(2), 1}, {nil, 0}} {
					var count int
					require.NoError(t, stmt.QueryRowContext(ctx, tc.value).Scan(&count), query)
					require.Equal(t, tc.want, count, "%s parameter %#v", query, tc.value)
				}
			})
		}
	})
	t.Run("grouped numeric conversion", func(t *testing.T) {
		rows, err := conn.QueryContext(ctx, "select e+0 from seed group by e order by 1")
		require.NoError(t, err)
		defer rows.Close()
		var positions []int
		for rows.Next() {
			var position int
			require.NoError(t, rows.Scan(&position))
			positions = append(positions, position)
		}
		require.NoError(t, rows.Err())
		require.Equal(t, []int{1, 2}, positions)
	})
	t.Run("authored padding", func(t *testing.T) {
		exec(t, "create table padded (id int primary key,e enum('a','A ')) collate=utf8mb4_bin partition by key(id) partitions 2")
		exec(t, "insert into padded select id,e from seed")
		require.Equal(t, want, read(t, "padded"), "partition children must use the normalized target domain")

		exec(t, "create table padded_alter (id int primary key)")
		exec(t, "insert into padded_alter values (1)")
		exec(t, "alter table padded_alter algorithm=copy, add column e enum('B','A ')"+opt+" default 'A'")
		require.Equal(t, []witness{{1, "A", "41", 2}}, read(t, "padded_alter"))
		exec(t, "alter table padded_alter algorithm=copy, modify column e enum('A ','B')"+opt)
		require.Equal(t, []witness{{1, "A", "41", 1}}, read(t, "padded_alter"))
		_, err := conn.ExecContext(ctx, "alter table padded_alter algorithm=copy, modify column e enum('A','a ') collate utf8mb4_general_ci")
		require.ErrorContains(t, err, "duplicated value")
		require.Equal(t, []witness{{1, "A", "41", 1}}, read(t, "padded_alter"))
	})
	t.Run("duplicate set diagnostics", func(t *testing.T) {
		defer exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "create table set_alter(id int primary key)")
		exec(t, "insert into set_alter values (1)")
		const create = "create table set_dup(id int primary key, e set('a','A ','b') collate utf8mb4_general_ci default 'A')"
		const alter = "alter table set_alter add column e set('a','a','2') default 2"
		const diagnostic = " 1291 Column 'e' has duplicated value 'a' in SET"
		for _, ddl := range []string{create, alter} {
			_, err := conn.ExecContext(ctx, ddl)
			var sqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &sqlErr)
			require.EqualValues(t, 1291, sqlErr.Number)
			require.Equal(t, "HY000", string(sqlErr.SQLState[:]))
			require.Equal(t, []string{"Error" + diagnostic}, warnings(t))
		}
		_, err := conn.ExecContext(ctx, "create table set_bad(e set('a','a') default 'missing')")
		require.Error(t, err)
		require.Equal(t, []string{"Error 1067 Invalid default value for 'e'"}, warnings(t))
		stmt, err := conn.PrepareContext(ctx, "create table set_prepared(e set('a','a'))")
		require.NoError(t, err)
		defer stmt.Close()
		exec(t, "set sql_mode=''")
		for _, ddl := range []string{create, alter} {
			exec(t, ddl)
			require.Equal(t, []string{"Note" + diagnostic}, warnings(t))
		}
		_, err = stmt.ExecContext(ctx)
		require.NoError(t, err)
		require.Equal(t, []string{"Note" + diagnostic}, warnings(t))
		exec(t, "insert into set_dup(id) values(1)")
		exec(t, "insert into set_dup values(2,2),(3,3),(4,'b')")
		require.Equal(t, []witness{{1, "a", "61", 1}, {2, "A", "41", 2}, {3, "a,A", "612C41", 3}, {4, "b", "62", 4}}, read(t, "set_dup"))
		require.Equal(t, []witness{{1, "a", "61", 2}}, read(t, "set_alter"))
	})
	t.Run("duplicate enum diagnostics", func(t *testing.T) {
		defer exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		assertDuplicate := func(err error) {
			t.Helper()
			var sqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &sqlErr)
			require.EqualValues(t, 1291, sqlErr.Number)
			require.Equal(t, "HY000", string(sqlErr.SQLState[:]))
		}

		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		_, err := conn.ExecContext(ctx, "create table dup_strict(e enum('a','A ') collate utf8mb4_general_ci)")
		assertDuplicate(err)
		require.Equal(t, []string{"Error 1291 Column 'e' has duplicated value 'a' in ENUM"}, warnings(t))

		exec(t, "set sql_mode=''")
		exec(t, "create table dup_permitted(e enum('a','A ','á','a') collate utf8mb4_general_ci)")
		require.Equal(t, []string{
			"Note 1291 Column 'e' has duplicated value 'a' in ENUM",
			"Note 1291 Column 'e' has duplicated value 'A' in ENUM",
			"Note 1291 Column 'e' has duplicated value 'á' in ENUM",
		}, warnings(t))
		func() {
			rows, err := conn.QueryContext(ctx, "show errors")
			require.NoError(t, err)
			defer rows.Close()
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		}()
		exec(t, "insert into dup_permitted values (1),(2),(3),(4)")
		var ordinals []int
		func() {
			rows, err := conn.QueryContext(ctx, "select e+0 from dup_permitted order by e+0")
			require.NoError(t, err)
			defer rows.Close()
			for rows.Next() {
				var ordinal int
				require.NoError(t, rows.Scan(&ordinal))
				ordinals = append(ordinals, ordinal)
			}
			require.NoError(t, rows.Err())
		}()
		require.Equal(t, []int{1, 2, 3, 4}, ordinals)

		exec(t, "set max_error_count=1")
		exec(t, "create table dup_limit(e enum('x','x','x'))")
		require.Equal(t, []string{"Note 1291 Column 'e' has duplicated value 'x' in ENUM"}, warnings(t))
		exec(t, "set sql_notes=0")
		exec(t, "create table dup_silent(e enum('x','x'))")
		require.Empty(t, warnings(t))
		exec(t, "set sql_notes=1, max_error_count=1024")
		exec(t, "create table dup_ctas (e enum('a','a'), z enum('b','b')) select 'a' as e, 1 as i")
		require.Equal(t, []string{
			"Note 1291 Column 'e' has duplicated value 'a' in ENUM",
			"Note 1291 Column 'z' has duplicated value 'b' in ENUM",
			"Note 1291 Column 'e' has duplicated value 'a' in ENUM",
		}, warnings(t))
		exec(t, "create table dup_ctas_source_x (x int)")
		exec(t, "create table dup_ctas_no_overlap (e enum('a','a')) select * from dup_ctas_source_x")
		require.Len(t, warnings(t), 1)
		exec(t, "create table dup_ctas_source_ex (e varchar(4), x int)")
		exec(t, "create table dup_ctas_overlap (e enum('a','a')) select * from dup_ctas_source_ex")
		require.Len(t, warnings(t), 2)
		ctasPrepared, err := conn.PrepareContext(ctx, "create table dup_ctas_prepared (e enum('x','x')) select 'x' as e")
		require.NoError(t, err)
		defer ctasPrepared.Close()
		_, err = ctasPrepared.ExecContext(ctx)
		require.NoError(t, err)
		require.Len(t, warnings(t), 2)
		_, err = conn.ExecContext(ctx, "create table dup_ctas_fail (id int primary key, e enum('x','x')) select 1 as id, 'x' as e union all select 1, 'x'")
		require.Error(t, err)
		failureWarnings := warnings(t)
		require.Len(t, failureWarnings, 3)
		require.Equal(t, "Note 1291 Column 'e' has duplicated value 'x' in ENUM", failureWarnings[0])
		require.Equal(t, failureWarnings[0], failureWarnings[1])
		require.Contains(t, failureWarnings[2], "Error 1062 ")

		prepared, err := conn.PrepareContext(ctx, "create table if not exists dup_prepared(e enum('x','x','x'))")
		require.NoError(t, err)
		defer prepared.Close()
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		_, err = prepared.ExecContext(ctx)
		assertDuplicate(err)
		exec(t, "set sql_mode=''")
		_, err = prepared.ExecContext(ctx)
		require.NoError(t, err)
		require.Len(t, warnings(t), 2)
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		_, err = prepared.ExecContext(ctx)
		require.NoError(t, err)
		require.Equal(t, []string{"Note 1050 Table 'dup_prepared' already exists"}, warnings(t))
		_, err = conn.ExecContext(ctx, "alter table dup_permitted add index idx_e(e)")
		assertDuplicate(err)
		_, err = conn.ExecContext(ctx, "create index idx_e on dup_permitted(e)")
		assertDuplicate(err)
		exec(t, "set sql_mode=''")
		exec(t, "create index idx_e on dup_permitted(e)")
		require.Len(t, warnings(t), 3)
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		_, err = conn.ExecContext(ctx, "drop index idx_e on dup_permitted")
		assertDuplicate(err)
		exec(t, "set sql_mode=''")
		exec(t, "drop index idx_e on dup_permitted")
		require.Len(t, warnings(t), 3)
		exec(t, "create table dup_partition (id int, e enum('x','x')) partition by range(id) (partition p0 values less than (10), partition p1 values less than (20))")
		exec(t, "insert into dup_partition values (1,1),(11,2)")
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		_, err = conn.ExecContext(ctx, "alter table dup_partition add partition (partition p2 values less than (30))")
		assertDuplicate(err)
		_, err = conn.ExecContext(ctx, "alter table dup_partition drop partition p1")
		assertDuplicate(err)
		var sum int
		require.NoError(t, conn.QueryRowContext(ctx, "select sum(id) from dup_partition").Scan(&sum))
		require.Equal(t, 12, sum)
		exec(t, "alter table dup_partition truncate partition p0")
		require.NoError(t, conn.QueryRowContext(ctx, "select sum(id) from dup_partition").Scan(&sum))
		require.Equal(t, 11, sum)
		exec(t, "set sql_mode=''")
		exec(t, "alter table dup_partition add partition (partition p2 values less than (30))")
		require.Len(t, warnings(t), 1)
		exec(t, "alter table dup_partition drop partition p2")
		require.Len(t, warnings(t), 1)
	})
	t.Run("duplicate enum and invalid default diagnostics", func(t *testing.T) {
		defer exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		for _, tc := range []struct {
			name, mode, columns string
			code                uint16
			want                []string
		}{
			{"strict preceding", "STRICT_TRANS_TABLES", "a enum('x','x'), b enum('y') default 'missing'", 1291,
				[]string{"Error 1291 Column 'a' has duplicated value 'x' in ENUM"}},
			{"nonstrict preceding", "", "a enum('x','x'), b enum('y') default 'missing'", 1067,
				[]string{"Note 1291 Column 'a' has duplicated value 'x' in ENUM", "Error 1067 Invalid default value for 'b'"}},
			{"nonstrict following", "", "b enum('y') default 'missing', a enum('x','x')", 1067,
				[]string{"Error 1067 Invalid default value for 'b'"}},
			{"same column", "", "e enum('x','x') default 'missing'", 1067,
				[]string{"Error 1067 Invalid default value for 'e'"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exec(t, "set sql_mode='"+tc.mode+"'")
				ddl := "create table if not exists enum_diag_missing (" + tc.columns + ")"
				_, err := conn.ExecContext(ctx, ddl)
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, tc.code, mysqlErr.Number)
				require.Equal(t, tc.want, warnings(t))

				plainDDL := strings.Replace(ddl, " if not exists", "", 1)
				_, err = conn.ExecContext(ctx, plainDDL)
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, tc.code, mysqlErr.Number)
				require.Equal(t, tc.want, warnings(t))

				prepared, err := conn.PrepareContext(ctx, plainDDL)
				require.NoError(t, err)
				defer prepared.Close()
				_, err = prepared.ExecContext(ctx)
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, tc.code, mysqlErr.Number)
				require.Equal(t, tc.want, warnings(t))
			})
		}
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from information_schema.tables where table_schema='enum_validation_32824' and table_name='enum_diag_missing'").Scan(&count))
		require.Zero(t, count)
		exec(t, "create table enum_diag_existing (id int)")
		exec(t, "create table if not exists enum_diag_existing (a enum('x','x'), b enum('y') default 'missing')")
		require.Equal(t, []string{"Note 1050 Table 'enum_diag_existing' already exists"}, warnings(t))
		exec(t, "set sql_mode=''")
		_, err := conn.ExecContext(ctx, "create table enum_diag_ctas (a enum('x','x'), b enum('y') default 'missing') select 'y' as b, 'x' as a")
		var mysqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1067, mysqlErr.Number)
		require.Equal(t, []string{"Note 1291 Column 'a' has duplicated value 'x' in ENUM", "Error 1067 Invalid default value for 'b'"}, warnings(t))
		_, err = conn.ExecContext(ctx, "create table enum_diag_null (a enum('x','x'), b enum('y') not null default null)")
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1067, mysqlErr.Number)
		require.Equal(t, []string{"Error 1067 Invalid default value for 'b'"}, warnings(t))
	})
	t.Run("set literal default validation", func(t *testing.T) {
		defer exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		invalidDefault := func(statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.EqualValues(t, 1067, mysqlErr.Number)
		}
		for _, mode := range []string{"STRICT_TRANS_TABLES", ""} {
			exec(t, "set sql_mode='"+mode+"'")
			invalidDefault("create table set_invalid_default(s set('a','b') default 'missing')")
			invalidDefault("create table set_invalid_default(s set('a','b') default 1)")
			invalidDefault("create table set_invalid_default(s set('a','b') default '1')")
		}
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "create table set_defaults(id int primary key, a set('x','1') default 1, b set('x','1') default '1', c set('a','b') default 'b,a', d set('x','1.9') default 1.9, e set('','1') default 1)")
		exec(t, "insert into set_defaults(id) values(1)")
		var a, b, c, d, e uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(a as unsigned),cast(b as unsigned),cast(c as unsigned),cast(d as unsigned),cast(e as unsigned) from set_defaults where id=1").Scan(&a, &b, &c, &d, &e))
		require.Equal(t, []uint64{1, 2, 3, 1, 1}, []uint64{a, b, c, d, e})
		exec(t, "create table set_default_ctas_consistency(a set('x','1.9') default 1.9, b set('x','1.9') default '1.9', c set('','1') default 1) select 1 as id")
		exec(t, "insert into set_default_ctas_consistency(id) values(2)")
		for _, id := range []int{1, 2} {
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(a as unsigned),cast(b as unsigned),cast(c as unsigned) from set_default_ctas_consistency where id=?", id).Scan(&a, &b, &c))
			require.Equal(t, []uint64{1, 2, 1}, []uint64{a, b, c}, "row %d", id)
		}
		exec(t, "create table if not exists set_defaults(s set('a','b') default 'missing')")
		require.Equal(t, []string{"Note 1050 Table 'set_defaults' already exists"}, warnings(t))
		invalidDefault("alter table set_defaults alter column c set default 'missing'")
		invalidDefault("alter table set_defaults add column bad set('a','b') default 'missing'")
		invalidDefault("alter table set_defaults modify column c set('a','b') default 'missing'")
		exec(t, "insert into set_defaults(id) values(2)")
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(c as unsigned) from set_defaults where id=2").Scan(&c))
		require.EqualValues(t, 3, c)
		exec(t, "create table set_defaults_copy like set_defaults")
		exec(t, "alter table set_defaults_copy algorithm=copy, add column note int")
		exec(t, "insert into set_defaults_copy(id) values(3)")
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(a as unsigned),cast(b as unsigned),cast(d as unsigned),cast(e as unsigned) from set_defaults_copy where id=3").Scan(&a, &b, &d, &e))
		require.Equal(t, []uint64{1, 2, 1, 1}, []uint64{a, b, d, e})
		members64 := func(first string) string {
			members := []string{"'" + first + "'"}
			for i := 1; i < 64; i++ {
				members = append(members, fmt.Sprintf("'member%d'", i))
			}
			return "set(" + strings.Join(members, ",") + ")"
		}
		exec(t, "create table set_default_64(id int primary key, hi "+members64("9223372036854775808")+" default 9223372036854775808, all_bits "+members64("-1")+" default -1, dec_bits "+members64("9223372036854775808.0")+" default 9223372036854775808.0)")
		exec(t, "insert into set_default_64(id) values(1)")
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(hi as unsigned),cast(all_bits as unsigned),cast(dec_bits as unsigned) from set_default_64").Scan(&a, &b, &c))
		require.Equal(t, []uint64{uint64(1) << 63, ^uint64(0), uint64(1)<<63 - 1}, []uint64{a, b, c})
		exec(t, "create table set_default_64_copy like set_default_64")
		exec(t, "insert into set_default_64_copy(id) values(1)")
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(hi as unsigned),cast(all_bits as unsigned),cast(dec_bits as unsigned) from set_default_64_copy").Scan(&a, &b, &c))
		require.Equal(t, []uint64{uint64(1) << 63, ^uint64(0), uint64(1)<<63 - 1}, []uint64{a, b, c})
		exec(t, "set sql_mode='NO_BACKSLASH_ESCAPES'")
		exec(t, "create table set_default_quoted(id int primary key, s set('O''Brien','1') default 1)")
		exec(t, "create table set_default_quoted_copy like set_default_quoted")
		exec(t, "insert into set_default_quoted_copy(id) values(1)")
		var label string
		require.NoError(t, conn.QueryRowContext(ctx, "select s,cast(s as unsigned) from set_default_quoted_copy").Scan(&label, &a))
		require.Equal(t, "O'Brien", label)
		require.EqualValues(t, 1, a)
		exec(t, `create table set_default_backslash(id int primary key, s set('a\b','1') default 1)`)
		exec(t, `create table set_default_ctas_escaped(s set('a\b','1') default 1, q set('O''Brien','1') default 1) select 1 as id`)
		exec(t, "insert into set_default_ctas_escaped(id) values(2)")
		for _, id := range []int{1, 2} {
			var quoted string
			require.NoError(t, conn.QueryRowContext(ctx, "select hex(s),q from set_default_ctas_escaped where id=?", id).Scan(&label, &quoted))
			require.Equal(t, "615C62", label)
			require.Equal(t, "O'Brien", quoted)
		}
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "create table set_default_backslash_copy like set_default_backslash")
		exec(t, "insert into set_default_backslash_copy(id) values(1)")
		require.NoError(t, conn.QueryRowContext(ctx, "select hex(s),cast(s as unsigned) from set_default_backslash_copy").Scan(&label, &a))
		require.Equal(t, "615C62", label)
		require.EqualValues(t, 1, a)
		stmt, err := conn.PrepareContext(ctx, "create table set_prepared_default(s set('a','b') default 'missing')")
		require.NoError(t, err)
		defer stmt.Close()
		_, err = stmt.ExecContext(ctx)
		var mysqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1067, mysqlErr.Number)
		exec(t, "set sql_mode=''")
		invalidDefault("create table set_default_ctas(a enum('x','x'), b set('a','b') default 'missing') select 'a' as b, 'x' as a")
		require.Equal(t, []string{"Note 1291 Column 'a' has duplicated value 'x' in ENUM", "Error 1067 Invalid default value for 'b'"}, warnings(t))
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "create table set_expression_default(s set('a','b') default ('missing'))")
		_, err = conn.ExecContext(ctx, "insert into set_expression_default values()")
		require.Error(t, err)
	})
	t.Run("duplicate enum numeric default", func(t *testing.T) {
		defer exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "set sql_mode=''")
		exec(t, "create table dup_default (e enum('a','a','2') default 2)")
		require.Len(t, warnings(t), 1)
		exec(t, "insert into dup_default values ()")
		var ordinal int
		require.NoError(t, conn.QueryRowContext(ctx, "select e+0 from dup_default").Scan(&ordinal))
		require.Equal(t, 2, ordinal)

		exec(t, "create table dup_default_like like dup_default")
		require.Len(t, warnings(t), 1)
		exec(t, "alter table dup_default_like algorithm=copy, add column n int")
		require.Len(t, warnings(t), 1)
		exec(t, "insert into dup_default_like(e) values (default)")
		require.NoError(t, conn.QueryRowContext(ctx, "select e+0 from dup_default_like").Scan(&ordinal))
		require.Equal(t, 2, ordinal)

		exec(t, "create table dup_default_ctas (e enum('a','a','2') default 2) select 1 as id")
		require.Len(t, warnings(t), 1)
		exec(t, "insert into dup_default_ctas(id) values (2)")
		rows, err := conn.QueryContext(ctx, "select e+0 from dup_default_ctas order by id")
		require.NoError(t, err)
		defer rows.Close()
		for range 2 {
			require.True(t, rows.Next())
			require.NoError(t, rows.Scan(&ordinal))
			require.Equal(t, 2, ordinal)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
	})
	t.Run("procedure enum diagnostics", func(t *testing.T) {
		defer exec(t, "set sql_mode='STRICT_TRANS_TABLES', sql_notes=1, max_error_count=1024")
		assertError := func(err error, code uint16) {
			t.Helper()
			var sqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &sqlErr)
			require.Equal(t, code, sqlErr.Number)
		}
		tableExists := func(name string) bool {
			t.Helper()
			var n int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from information_schema.tables where table_schema='enum_validation_32824' and table_name=?", name).Scan(&n))
			return n != 0
		}
		note := "Note 1291 Column 'e' has duplicated value 'x' in ENUM"

		// The mode saved at CREATE PROCEDURE, not the caller's current mode,
		// governs body statements. The caller's mode must be restored.
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "create procedure p_dup_strict() 'begin create table p_strict (e enum(''x'',''x'')); end'")
		exec(t, "set sql_mode=''")
		_, err := conn.ExecContext(ctx, "call p_dup_strict()")
		assertError(err, 1291)
		require.Equal(t, []string{"Error 1291 Column 'e' has duplicated value 'x' in ENUM"}, warnings(t))
		require.False(t, tableExists("p_strict"))
		var mode string
		require.NoError(t, conn.QueryRowContext(ctx, "select @@sql_mode").Scan(&mode))
		require.Empty(t, mode)

		exec(t, "create procedure p_dup_non() 'begin set @proc_mode = @@sql_mode; create table p_non (e enum(''x'',''x'')); end'")
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "call p_dup_non()")
		require.Equal(t, []string{note}, warnings(t))
		require.True(t, tableExists("p_non"))
		require.NoError(t, conn.QueryRowContext(ctx, "select @proc_mode").Scan(&mode))
		require.Empty(t, mode)
		require.NoError(t, conn.QueryRowContext(ctx, "select @@sql_mode").Scan(&mode))
		require.Equal(t, "STRICT_TRANS_TABLES", mode)
		exec(t, "create procedure p_arg(in incoming varchar(200), out got varchar(200)) 'begin set got = incoming; end'")
		exec(t, "set sql_mode=''")
		exec(t, "set @arg_mode='sentinel'")
		exec(t, "call p_arg(concat(@@sql_mode,''), @arg_mode)")
		require.NoError(t, conn.QueryRowContext(ctx, "select @arg_mode").Scan(&mode))
		require.Empty(t, mode, "arguments use the caller's mode")
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "create procedure p_if_exists() 'begin create table if not exists p_non (e enum(''x'',''x'')); end'")
		exec(t, "call p_if_exists()")
		require.Equal(t, []string{"Note 1050 Table 'p_non' already exists"}, warnings(t))

		// Nested routines use their own saved mode and preserve only the last
		// executed statement's conditions at the outer CALL boundary.
		exec(t, "create procedure p_inner_strict() 'begin create table p_inner_bad(e enum(''x'',''x'')); end'")
		exec(t, "set sql_mode=''")
		exec(t, "create procedure p_outer_non() 'begin call p_inner_strict(); end'")
		_, err = conn.ExecContext(ctx, "call p_outer_non()")
		assertError(err, 1291)
		require.False(t, tableExists("p_inner_bad"))
		exec(t, "create procedure p_inner_non() 'begin create table p_inner_ok(e enum(''x'',''x'')); end'")
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "create procedure p_outer_strict() 'begin call p_inner_non(); end'")
		exec(t, "call p_outer_strict()")
		require.Equal(t, []string{note}, warnings(t))
		require.True(t, tableExists("p_inner_ok"))
		exec(t, "set sql_mode=''")
		exec(t, "create procedure p_restore_inner() 'begin create table p_restore_child(e enum(''x'',''x'')); end'")
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "create procedure p_restore_outer() 'begin call p_restore_inner(); create table p_restore_bad(e enum(''x'',''x'')); end'")
		_, err = conn.ExecContext(ctx, "call p_restore_outer()")
		assertError(err, 1291)
		require.False(t, tableExists("p_restore_bad"))

		exec(t, "set sql_mode=''")
		exec(t, "create procedure p_last_note() 'begin create table p_first(e enum(''a'',''a'')); create table p_last(e enum(''x'',''x'')); end'")
		exec(t, "call p_last_note()")
		require.Equal(t, []string{note}, warnings(t))
		exec(t, "create procedure p_result_note() 'begin select 42; create table p_result(e enum(''x'',''x'')); end'")
		exec(t, "call p_result_note()")
		require.Equal(t, []string{note}, warnings(t))
		exec(t, "create procedure p_clear_note() 'begin create table p_clear(e enum(''x'',''x'')); select 1; end'")
		exec(t, "call p_clear_note()")
		require.Empty(t, warnings(t))
		exec(t, "create procedure p_clear_cond() 'begin create table p_cond(e enum(''x'',''x'')); if 0=1 then set @proc_mode=1; end if; end'")
		exec(t, "call p_clear_cond()")
		require.Empty(t, warnings(t))
		exec(t, "create procedure p_clear_set() 'begin create table p_set(e enum(''x'',''x'')); set @proc_mode=1; end'")
		exec(t, "call p_clear_set()")
		require.Empty(t, warnings(t))
		exec(t, "create procedure p_later_error() 'begin create table p_error(e enum(''x'',''x'')); create table p_error(e int); end'")
		_, err = conn.ExecContext(ctx, "call p_later_error()")
		assertError(err, 1050)
		require.Equal(t, []string{"Error 1050 table p_error already exists"}, warnings(t))

		exec(t, "create procedure p_limit() 'begin create table p_limited(e enum(''x'',''x'',''x'')); end'")
		exec(t, "set max_error_count=1")
		exec(t, "call p_limit()")
		require.Equal(t, []string{note}, warnings(t))
		exec(t, "set sql_notes=0, max_error_count=1024")
		exec(t, "create procedure p_silent() 'begin create table p_silent_table(e enum(''x'',''x'')); end'")
		exec(t, "call p_silent()")
		require.Empty(t, warnings(t))
		exec(t, "set sql_notes=1")
		exec(t, "create table p_auto(id bigint primary key auto_increment)")
		exec(t, "set sql_mode='NO_AUTO_VALUE_ON_ZERO'")
		exec(t, "create procedure p_auto_mode() 'begin insert into p_auto values (0); end'")
		exec(t, "set sql_mode=''")
		exec(t, "call p_auto_mode()")
		var autoID int
		require.NoError(t, conn.QueryRowContext(ctx, "select id from p_auto").Scan(&autoID))
		require.Zero(t, autoID)

		// Starlark's public mo.sql executes the same user-origin DDL path.
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "create procedure p_star_strict(out code int) language 'starlark' $$\nrs, err = mo.sql(\"create table p_star_bad(e enum('x','x'))\")\nout_code = mo.errno()\n$$")
		exec(t, "set sql_mode=''")
		exec(t, "set @star_code=0")
		exec(t, "call p_star_strict(@star_code)")
		var code int
		require.NoError(t, conn.QueryRowContext(ctx, "select @star_code").Scan(&code))
		require.Equal(t, 1291, code)
		require.False(t, tableExists("p_star_bad"))
		exec(t, "create procedure p_star_non() language 'starlark' $$\nrs, err = mo.sql(\"create table p_star_ok(e enum('x','x'))\")\n$$")
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "call p_star_non()")
		require.Equal(t, []string{note}, warnings(t))
		require.True(t, tableExists("p_star_ok"))
		exec(t, "set sql_mode=''")
		exec(t, "create procedure p_star_clear() language 'starlark' $$\nrs, err = mo.sql(\"create table p_star_clear_t(e enum('x','x'))\")\nrs, err = mo.sql(\"select 1\")\n$$")
		exec(t, "call p_star_clear()")
		require.Empty(t, warnings(t))
	})
	t.Run("procedure prepared statement mode", func(t *testing.T) {
		defer exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		scalar := func(query string) string {
			t.Helper()
			var value string
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&value), query)
			return value
		}
		assertWindowError := func(err error) {
			t.Helper()
			var sqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &sqlErr)
			require.EqualValues(t, 3593, sqlErr.Number)
		}

		exec(t, "create table p_prepare_mode(k int)")
		exec(t, "insert into p_prepare_mode values (7)")
		exec(t, "create table `odd table` (`odd col` int)")
		exec(t, "insert into `odd table` values (9)")
		exec(t, "set sql_mode='ANSI_QUOTES'")
		exec(t, "create procedure p_prepare_ansi() 'begin prepare p_s_ansi from @p_sql; execute p_s_ansi; end'")
		exec(t, "create procedure p_prepare_quoted() 'begin prepare p_s_quoted from ''create table \"p_quoted_mode\"(k int)''; execute p_s_quoted; end'")
		exec(t, `create procedure p_format_ansi() 'begin if ''x'' = ''x'' then select ''hello'', "odd col", hex(_binary X''FF5C27'') from "odd table"; end if; end'`)
		exec(t, `create procedure p_prepare_inline() 'begin prepare p_s_inline from select ''inline'', "odd col" from "odd table"; end'`)
		exec(t, "create procedure p_create_view() 'begin create view p_string_view as select ''constant'' as c; end'")
		exec(t, "set sql_mode=''")
		var greeting, binaryHex string
		var oddValue int
		require.NoError(t, conn.QueryRowContext(ctx, "call p_format_ansi()").Scan(&greeting, &oddValue, &binaryHex))
		require.Equal(t, "hello", greeting)
		require.Equal(t, 9, oddValue)
		require.Equal(t, "FF5C27", binaryHex)
		exec(t, "call p_prepare_inline()")
		var inline string
		require.NoError(t, conn.QueryRowContext(ctx, "execute p_s_inline").Scan(&inline, &oddValue))
		require.Equal(t, "inline", inline)
		require.Equal(t, 9, oddValue)
		exec(t, "call p_create_view()")
		require.Equal(t, "constant", scalar("select c from p_string_view"))
		exec(t, `set @p_sql='select "k" from p_prepare_mode'`)
		require.Equal(t, "7", scalar("call p_prepare_ansi()"))
		require.Equal(t, "7", scalar("execute p_s_ansi"))
		exec(t, "call p_prepare_quoted()")
		require.Equal(t, "1", scalar("select count(*) from information_schema.tables where table_schema='enum_validation_32824' and table_name='p_quoted_mode'"))

		exec(t, "create procedure p_prepare_plain() 'begin prepare p_s_plain from @p_sql; execute p_s_plain; end'")
		exec(t, "set sql_mode='ANSI_QUOTES'")
		require.Equal(t, "k", scalar("call p_prepare_plain()"))
		require.Equal(t, "k", scalar("execute p_s_plain"))
		exec(t, `create procedure p_prepare_outer() 'begin call p_prepare_plain(); create table "p_nested_mode" (k int); end'`)
		exec(t, "create procedure p_star_mode(out code int) language 'starlark' $$\nrs, err = mo.sql('create table \"p_star_mode_table\"(k int)')\nout_code = mo.errno()\n$$")
		exec(t, "set sql_mode=''")
		require.Equal(t, "k", scalar("call p_prepare_outer()"))
		require.Equal(t, "1", scalar("select count(*) from information_schema.tables where table_schema='enum_validation_32824' and table_name='p_nested_mode'"))
		exec(t, "set @star_code=-1")
		exec(t, "call p_star_mode(@star_code)")
		require.Equal(t, "0", scalar("select @star_code"))
		require.Equal(t, "1", scalar("select count(*) from information_schema.tables where table_schema='enum_validation_32824' and table_name='p_star_mode_table'"))

		exec(t, "set sql_mode='NO_BACKSLASH_ESCAPES'")
		exec(t, "create procedure p_prepare_slash() 'begin prepare p_s_slash from @p_sql; execute p_s_slash; end'")
		exec(t, `set @p_sql='select ''a\'' as v'`)
		exec(t, "set sql_mode=''")
		require.Equal(t, `a\`, scalar("call p_prepare_slash()"))
		require.Equal(t, `a\`, scalar("execute p_s_slash"))

		// A plan prepared in native mode must be revalidated when executed in
		// ordinary mode, including after the procedure owning the mode returns.
		exec(t, "create table p_prepare_update(k int)")
		exec(t, "insert into p_prepare_update values (7),(3)")
		exec(t, "create table p_runtime_mode(s varchar(20))")
		exec(t, "insert into p_runtime_mode values ('1e2foo')")
		exec(t, "set @p_update='update p_prepare_update set k=row_number() over (order by k)'")
		exec(t, "set sql_mode='MATRIXONE_NATIVE'")
		exec(t, "create procedure p_prepare_native() 'begin prepare p_s_native from @p_update; end'")
		exec(t, "create procedure p_cast_native() 'begin select cast(s as double) from p_runtime_mode; end'")
		exec(t, "set sql_mode=''")
		var castValue float64
		require.Error(t, conn.QueryRowContext(ctx, "call p_cast_native()").Scan(&castValue))
		exec(t, "create procedure p_cast_plain() 'begin select cast(s as double) from p_runtime_mode; end'")
		exec(t, "call p_prepare_native()")
		_, err := conn.ExecContext(ctx, "execute p_s_native")
		assertWindowError(err)
		require.Equal(t, "10", scalar("select sum(k) from p_prepare_update"))
		exec(t, "set sql_mode='MATRIXONE_NATIVE'")
		require.NoError(t, conn.QueryRowContext(ctx, "call p_cast_plain()").Scan(&castValue))
		require.Equal(t, float64(100), castValue)
		exec(t, "execute p_s_native")
		require.Equal(t, "3", scalar("select sum(k) from p_prepare_update"))

		// In the other direction, a caller-owned handle must honor the mode of
		// the procedure executing it and survive a failed revalidation.
		exec(t, "set sql_mode=''")
		exec(t, "create procedure p_execute_plain() 'begin execute p_s_outside; end'")
		exec(t, "set sql_mode='MATRIXONE_NATIVE'")
		exec(t, "prepare p_s_outside from @p_update")
		_, err = conn.ExecContext(ctx, "call p_execute_plain()")
		assertWindowError(err)
		exec(t, "execute p_s_outside")
	})
	t.Run("prepared view lexical mode", func(t *testing.T) {
		defer exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "create table pv_source(k int)")
		exec(t, "insert into pv_source values (7)")
		exec(t, "set sql_mode='ANSI_QUOTES,MATRIXONE_NATIVE'")
		exec(t, "create procedure pv_execute_native() 'begin execute pv_plain_stmt; end'")
		exec(t, "create procedure pv_prepare_native() 'begin prepare pv_ansi_stmt from @pv_sql; end'")
		exec(t, "set sql_mode='ANSI_QUOTES'")
		exec(t, "create procedure pv_execute_same_native() 'begin execute pv_control_stmt; end'")
		exec(t, "set sql_mode=''")
		checkView := func(name, value, dataType string) {
			t.Helper()
			var got, typ string
			require.NoError(t, conn.QueryRowContext(ctx, "select c from "+name).Scan(&got))
			require.Equal(t, value, got)
			require.NoError(t, conn.QueryRowContext(ctx, "select data_type from information_schema.columns where table_schema='enum_validation_32824' and table_name=? and column_name='c'", name).Scan(&typ))
			require.Equal(t, strings.ToLower(dataType), strings.ToLower(typ))
		}

		// The caller's plain SQL contains a string literal. A routine with ANSI
		// and native mode forces a replan but must not turn it into a column.
		exec(t, `prepare pv_plain_stmt from 'create view pv_plain as select "k" as c from pv_source'`)
		exec(t, "call pv_execute_native()")
		checkView("pv_plain", "k", "varchar")

		// Changing only the routine's lexical mode does not itself force a replan.
		exec(t, `prepare pv_control_stmt from 'create view pv_control as select "k" as c from pv_source'`)
		exec(t, "call pv_execute_same_native()")
		checkView("pv_control", "k", "varchar")

		// Conversely, SQL parsed in the routine uses the quoted identifier even
		// after EXECUTE returns to the caller's plain, non-native mode.
		exec(t, `set @pv_sql='create view pv_ansi as select "k" as c from pv_source'`)
		exec(t, "call pv_prepare_native()")
		exec(t, "execute pv_ansi_stmt")
		checkView("pv_ansi", "7", "int")

		// A schema invalidation also rebuilds from the retained AST; its stored
		// source mode must agree with the resulting column metadata.
		exec(t, `set @pv_sql='create view pv_schema as select "k" as c from pv_source'`)
		exec(t, "call pv_prepare_native()")
		exec(t, "alter table pv_source add column z int")
		exec(t, "execute pv_ansi_stmt")
		checkView("pv_schema", "7", "int")
	})
	t.Run("prepared view definition retry", func(t *testing.T) {
		defer exec(t, "use enum_validation_32824")
		defer exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "create database pv_retry_a")
		exec(t, "create database pv_retry_b")
		exec(t, "use pv_retry_a")
		exec(t, "create table t(k int)")
		exec(t, "insert into t values (7)")
		exec(t, "set sql_mode='ANSI_QUOTES'")
		exec(t, `prepare pv_retry_stmt from 'create view v as select "k" as c from t'`)
		exec(t, "use pv_retry_b")
		exec(t, "set sql_mode=''")

		var connectionID uint32
		require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&connectionID))
		provider, ok := c.RawService().(interface {
			SessionMgr() *queryservice.SessionManager
		})
		require.True(t, ok)
		manager := provider.SessionMgr()
		require.NotNil(t, manager)
		testing := moruntime.MustGetTestingContext(c.ServiceID())
		previous := testing.GetAdjustLockResultFunc()
		defer testing.SetAdjustLockResultFunc(previous)
		var injected atomic.Bool
		testing.SetAdjustLockResultFunc(func(txnID []byte, tableID uint64, result *pblock.Result) {
			previous(txnID, tableID, result)
			if tableID != catalog.MO_DATABASE_ID || injected.Load() {
				return
			}
			for _, entry := range manager.GetAllSessions() {
				ses, ok := entry.(*frontend.Session)
				if !ok || ses.GetConnectionID() != connectionID {
					continue
				}
				txn := ses.GetTxnHandler().GetTxn()
				if txn == nil || !bytes.Equal(txn.Txn().ID, txnID) || !injected.CompareAndSwap(false, true) {
					return
				}
				// Force one definition-change retry for this statement's catalog
				// lock, without affecting concurrent background transactions.
				result.HasConflict, result.HasPrevCommit, result.TableDefChanged = true, true, true
				result.Timestamp = txn.SnapshotTS()
				return
			}
		})
		retriesBefore := testutil.ToFloat64(metricv2.TxnStatementRetryCounter)
		exec(t, "execute pv_retry_stmt")
		require.True(t, injected.Load(), "the prepared statement must reach the injected catalog lock")
		require.GreaterOrEqual(t, testutil.ToFloat64(metricv2.TxnStatementRetryCounter), retriesBefore+1)

		var value, dataType, currentDB string
		require.NoError(t, conn.QueryRowContext(ctx, "select c from pv_retry_a.v").Scan(&value))
		require.Equal(t, "7", value)
		require.NoError(t, conn.QueryRowContext(ctx, "select data_type from information_schema.columns where table_schema='pv_retry_a' and table_name='v' and column_name='c'").Scan(&dataType))
		require.Equal(t, "int", strings.ToLower(dataType))
		require.NoError(t, conn.QueryRowContext(ctx, "select database()").Scan(&currentDB))
		require.Equal(t, "pv_retry_b", currentDB)
		var misplaced int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from information_schema.views where table_schema='pv_retry_b' and table_name='v'").Scan(&misplaced))
		require.Zero(t, misplaced)
	})
	t.Run("column metadata", func(t *testing.T) {
		exec(t, "create table meta (b enum('A','a')"+opt+
			", g enum('A','Other') collate utf8mb4_general_ci, e enum('A','Other'), s varchar(5)"+opt+")")
		want := map[string]string{"b": "utf8mb4_bin", "g": "utf8mb4_general_ci", "e": "utf8mb4_bin", "s": "utf8mb4_bin"}
		rows, err := conn.QueryContext(ctx, "show full columns from meta")
		require.NoError(t, err)
		defer rows.Close()
		got := make(map[string]string)
		for rows.Next() {
			var name string
			var collation sql.NullString
			var discard sql.RawBytes
			require.NoError(t, rows.Scan(&name, &discard, &collation, &discard, &discard, &discard, &discard, &discard, &discard))
			got[name] = collation.String
		}
		require.NoError(t, rows.Err())
		require.Equal(t, want, got)

		rows, err = conn.QueryContext(ctx, "select column_name, character_set_name, collation_name from information_schema.columns where table_schema = database() and table_name = 'meta' and column_name in ('b','g','e','s')")
		require.NoError(t, err)
		defer rows.Close()
		got = make(map[string]string)
		for rows.Next() {
			var name string
			var charset, collation sql.NullString
			require.NoError(t, rows.Scan(&name, &charset, &collation))
			if want[name] == "" {
				require.False(t, charset.Valid)
				require.False(t, collation.Valid)
			} else {
				require.Equal(t, "utf8mb4", charset.String)
			}
			got[name] = collation.String
		}
		require.NoError(t, rows.Err())
		require.Equal(t, want, got)
	})
	t.Run("dump and load effective ENUM domain", func(t *testing.T) {
		exec(t, "create stage enum_stage url = 'file://"+t.TempDir()+"/'")
		mk(t, "enum_dump", "enum('2','1','')")
		mk(t, "enum_load", "enum('2','1','')"+opt)
		mk(t, "enum_bad_order", "enum('1','2','')"+opt)
		mk(t, "enum_bad_collation", "enum('2','1','') collate utf8mb4_general_ci")
		exec(t, "insert into enum_dump values (1,'2'),(2,'1'),(3,'')")
		exec(t, "insert ignore into enum_dump values (4,'missing')")
		exec(t, "select mo_ctl('dn','flush','enum_validation_32824.enum_dump')")
		exec(t, "dump table enum_dump to 'stage://enum_stage/typed'")
		exec(t, "load table enum_load from 'stage://enum_stage/typed'")
		require.Equal(t, read(t, "enum_dump"), read(t, "enum_load"))
		for _, table := range []string{"enum_bad_order", "enum_bad_collation"} {
			_, err := conn.ExecContext(ctx, "load table "+table+" from 'stage://enum_stage/typed'")
			require.ErrorContains(t, err, "schema does not match")
			require.Empty(t, read(t, table), "a rejected load must not write data")
		}
	})
	t.Run("literal", func(t *testing.T) {
		mk(t, "literal_dst", dst)
		exec(t, "insert into literal_dst values(1,'A'),(2,'a')")
		assert.Equal(t, want, read(t, "literal_dst"))
	})
	t.Run("prepared", func(t *testing.T) {
		mk(t, "prepared_dst", dst)
		stmt, err := conn.PrepareContext(ctx, "insert into prepared_dst values(?,?)")
		require.NoError(t, err)
		defer stmt.Close()
		for _, w := range want {
			_, err = stmt.ExecContext(ctx, w.id, w.label)
			require.NoError(t, err)
		}
		assert.Equal(t, want, read(t, "prepared_dst"))
	})
	t.Run("insert select", func(t *testing.T) {
		mk(t, "select_dst", dst)
		exec(t, "insert into select_dst select id,e from seed")
		assert.Equal(t, want, read(t, "select_dst"))
	})
	t.Run("insert select distinct", func(t *testing.T) {
		mk(t, "distinct_dst", dst)
		exec(t, "insert into distinct_dst select distinct id,e from seed")
		assert.Equal(t, want, read(t, "distinct_dst"))
	})
	t.Run("update", func(t *testing.T) {
		mk(t, "update_dst", dst)
		exec(t, "insert into update_dst values(1,1),(2,2)")
		exec(t, "update update_dst set e='A' where id=1")
		exec(t, "update update_dst set e='a' where id=2")
		assert.Equal(t, want, read(t, "update_dst"))
	})
	t.Run("update defaults", func(t *testing.T) {
		exec(t, "create table update_defaults (id int primary key, e enum('a','b','c') not null default 'c', n enum('a,b','c') null, key(e))")
		exec(t, "insert into update_defaults values (1,'a','a,b'),(2,'b','c')")
		exec(t, "update update_defaults set e=default,n=default where id=1")
		stmt, err := conn.PrepareContext(ctx, "update update_defaults set e=default,n=default where id=?")
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, stmt.Close()) })
		_, err = stmt.ExecContext(ctx, 2)
		require.NoError(t, err)
		rows, err := conn.QueryContext(ctx, "select id,cast(e as char),e+0,n is null from update_defaults order by id")
		require.NoError(t, err)
		defer rows.Close()
		for id := 1; id <= 2; id++ {
			require.True(t, rows.Next())
			var gotID, ordinal, isNull int
			var label string
			require.NoError(t, rows.Scan(&gotID, &label, &ordinal, &isNull))
			require.Equal(t, id, gotID)
			require.Equal(t, "c", label)
			require.Equal(t, 3, ordinal)
			require.Equal(t, 1, isNull)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		exec(t, "create table implicit_enum_default (id int primary key, e enum('','b') not null)")
		exec(t, "insert into implicit_enum_default(id) values(1)")
		exec(t, "insert into implicit_enum_default values(2,'b')")
		exec(t, "update implicit_enum_default set e=default where id=2")
		rows, err = conn.QueryContext(ctx, "select id,cast(e as char),e+0 from implicit_enum_default order by id")
		require.NoError(t, err)
		defer rows.Close()
		for id := 1; id <= 2; id++ {
			require.True(t, rows.Next())
			var gotID, ordinal int
			var label string
			require.NoError(t, rows.Scan(&gotID, &label, &ordinal))
			require.Equal(t, id, gotID)
			require.Equal(t, "", label)
			require.Equal(t, 1, ordinal)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
	})
	t.Run("persisted enum expressions", func(t *testing.T) {
		exec(t, "create table enum_persisted_expr (id int primary key, e enum('a','b'), label varchar(8) generated always as (cast(e as char)) stored, direct_label varchar(8) generated always as (e) virtual, suffix varchar(8) generated always as (concat(e,'!')) stored, ordinal int generated always as (e+0) stored, constraint e_check check(e='b'), key(label))")
		exec(t, "insert into enum_persisted_expr(id,e) values(1,'b')")
		var label, directLabel, suffix string
		var ordinal int
		require.NoError(t, conn.QueryRowContext(ctx, "select label,direct_label,suffix,ordinal from enum_persisted_expr where id=1").Scan(&label, &directLabel, &suffix, &ordinal))
		require.Equal(t, "b", label)
		require.Equal(t, "b", directLabel)
		require.Equal(t, "b!", suffix)
		require.Equal(t, 2, ordinal)
		for _, stmt := range []string{
			"insert into enum_persisted_expr(id,e) values(2,'a')",
			"update enum_persisted_expr set e='a' where id=1",
			"insert into enum_persisted_expr(id,e) values(1,'a') on duplicate key update e=values(e)",
		} {
			_, err := conn.ExecContext(ctx, stmt)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr, stmt)
			require.EqualValues(t, 3819, mysqlErr.Number, stmt)
		}
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from enum_persisted_expr").Scan(&count))
		require.Equal(t, 1, count)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from enum_persisted_expr force index(label) where label='b'").Scan(&count))
		require.Equal(t, 1, count)

		exec(t, "create table enum_check_labels (id int primary key, e enum('a','b'), constraint c check(e='2'))")
		_, err := conn.ExecContext(ctx, "insert into enum_check_labels values(1,'b')")
		var mysqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 3819, mysqlErr.Number)
		exec(t, "insert into enum_check_labels values(2,null)")
		exec(t, "create table enum_check_pair (id int, e1 enum('a','b'), e2 enum('b','a'), check(e1=e2))")
		exec(t, "insert into enum_check_pair values(1,'a','a')")
		_, err = conn.ExecContext(ctx, "insert into enum_check_pair values(2,'a','b')")
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 3819, mysqlErr.Number)
	})
	t.Run("persisted nested enum expression contexts", func(t *testing.T) {
		exec(t, "create table enum_nested_expr (id int primary key, e enum('11','22','33'), combined int generated always as (cast(concat(e,'0') as unsigned)) stored, nested_cast int generated always as (cast(cast(e as char) as unsigned)) stored, len_value int generated always as (length(e)+0) stored, if_value int generated always as (cast(if(e,1,0) as unsigned)) stored, mixed_len int generated always as (e+length(e)) stored, constraint c check(cast(concat(e,'0') as unsigned) in (110,220)))")
		exec(t, "insert into enum_nested_expr(id,e) values(1,'11'),(2,'22')")
		for _, tc := range []struct {
			id   int
			want []int
		}{
			{1, []int{110, 11, 2, 1, 3}},
			{2, []int{220, 22, 2, 1, 4}},
		} {
			var combined, nestedCast, length, ifValue, mixedLen int
			require.NoError(t, conn.QueryRowContext(ctx, "select combined,nested_cast,len_value,if_value,mixed_len from enum_nested_expr where id=?", tc.id).Scan(&combined, &nestedCast, &length, &ifValue, &mixedLen))
			require.Equal(t, tc.want, []int{combined, nestedCast, length, ifValue, mixedLen})
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(concat(e,'0') as unsigned),cast(cast(e as char) as unsigned),length(e)+0,cast(if(e,1,0) as unsigned),e+length(e) from enum_nested_expr where id=?", tc.id).Scan(&combined, &nestedCast, &length, &ifValue, &mixedLen))
			require.Equal(t, tc.want, []int{combined, nestedCast, length, ifValue, mixedLen})
		}
		_, err := conn.ExecContext(ctx, "update enum_nested_expr set e='33' where id=1")
		var mysqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 3819, mysqlErr.Number)
	})
	t.Run("nested SET control", func(t *testing.T) {
		exec(t, "create table enum_set_control (id int primary key, e enum('11','22'), s set('11','22'))")
		exec(t, "insert into enum_set_control values(1,'11','11')")
		var nestedCast, length, concat, mixed int
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(cast(s as char) as unsigned),length(s)+0,cast(concat(s,'0') as unsigned),cast(concat(e,s,'0') as unsigned) from enum_set_control where id=1").Scan(&nestedCast, &length, &concat, &mixed))
		require.Equal(t, []int{11, 2, 110, 11110}, []int{nestedCast, length, concat, mixed})
		stmt, err := conn.PrepareContext(ctx, "select cast(concat(s,?) as unsigned),s+length(s) from enum_set_control where id=1")
		require.NoError(t, err)
		defer stmt.Close()
		for _, tc := range []struct {
			suffix string
			want   int
		}{{"0", 110}, {"1", 111}} {
			var result, sum int
			require.NoError(t, stmt.QueryRowContext(ctx, tc.suffix).Scan(&result, &sum))
			require.Equal(t, []int{tc.want, 3}, []int{result, sum})
		}
	})
	t.Run("persisted enum numeric contexts", func(t *testing.T) {
		exec(t, "create table enum_numeric_expr (id int primary key, e enum('0','b'), n int, direct_value int generated always as (e) stored, explicit_value int generated always as (cast(e as unsigned)) stored, constraint c check(e=n))")
		exec(t, "insert into enum_numeric_expr(id,e,n) values(1,'b',2)")
		var direct, explicit int
		require.NoError(t, conn.QueryRowContext(ctx, "select direct_value,explicit_value from enum_numeric_expr where id=1").Scan(&direct, &explicit))
		require.Equal(t, 2, direct)
		require.Equal(t, 2, explicit)
		exec(t, "create table enum_truth_expr (id int, e enum('0','b'), constraint c check(e))")
		exec(t, "insert into enum_truth_expr values(1,'0')")
		exec(t, "insert into enum_truth_expr values(2,null)")
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from enum_truth_expr").Scan(&count))
		require.Equal(t, 2, count)
	})
	t.Run("persisted enum boolean operands", func(t *testing.T) {
		exec(t, "create table enum_boolean_expr (id int primary key, e enum('0','b'), neg bool generated always as (not e) stored, truth bool generated always as (e is true) stored, choose int generated always as (case when e then 1 else 0 end) stored, logic bool generated always as (e or 0) stored, branch int generated always as (cast(if(e,1,0) as unsigned)) stored)")
		exec(t, "insert into enum_boolean_expr(id,e) values(1,'0'),(2,'b'),(3,null)")
		for _, tc := range []struct {
			id                 int
			neg, truth, choose sql.NullInt64
			logic              sql.NullInt64
		}{
			{1, sql.NullInt64{Int64: 0, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}},
			{2, sql.NullInt64{Int64: 0, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}},
			{3, sql.NullInt64{}, sql.NullInt64{Int64: 0, Valid: true}, sql.NullInt64{Int64: 0, Valid: true}, sql.NullInt64{}},
		} {
			var neg, truth, choose, logic, branch sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, "select neg,truth,choose,logic,branch from enum_boolean_expr where id=?", tc.id).Scan(&neg, &truth, &choose, &logic, &branch))
			require.Equal(t, []sql.NullInt64{tc.neg, tc.truth, tc.choose, tc.logic, tc.choose}, []sql.NullInt64{neg, truth, choose, logic, branch}, "id=%d", tc.id)
			require.NoError(t, conn.QueryRowContext(ctx, "select not e,e is true,case when e then 1 else 0 end,e or 0,cast(if(e,1,0) as unsigned) from enum_boolean_expr where id=?", tc.id).Scan(&neg, &truth, &choose, &logic, &branch))
			require.Equal(t, []sql.NullInt64{tc.neg, tc.truth, tc.choose, tc.logic, tc.choose}, []sql.NullInt64{neg, truth, choose, logic, branch}, "query id=%d", tc.id)
		}
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from enum_boolean_expr where e").Scan(&count))
		require.Equal(t, 2, count)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from (select e from enum_boolean_expr) derived where e").Scan(&count))
		require.Equal(t, 2, count)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from (select e from enum_boolean_expr group by e having e) grouped").Scan(&count))
		require.Equal(t, 2, count)

		exec(t, "create table enum_boolean_empty (id int primary key, e enum('','b'))")
		exec(t, "insert into enum_boolean_empty values(1,''),(2,'b'),(3,null)")
		exec(t, "insert ignore into enum_boolean_empty values(4,'invalid')")
		var zero int
		require.NoError(t, conn.QueryRowContext(ctx, "select e+0 from enum_boolean_empty where id=4").Scan(&zero))
		require.Zero(t, zero)
		for _, query := range []string{
			"select count(*) from enum_boolean_empty where e",
			"select count(*) from (select e from enum_boolean_empty) derived where e",
			"select count(*) from (select e from enum_boolean_empty group by e having e) grouped",
		} {
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&count), query)
			require.Equal(t, 2, count, query)
		}

		exec(t, "create table enum_boolean_cast (e enum('0'))")
		exec(t, "insert into enum_boolean_cast values('0')")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from (select cast(e as char) e from enum_boolean_cast) derived where e").Scan(&count))
		require.Zero(t, count)

		exec(t, "create table enum_boolean_union (e enum('0','1'))")
		exec(t, "insert into enum_boolean_union values('0'),('1')")
		require.NoError(t, conn.QueryRowContext(ctx, "select sum(case when not e then 1 else 0 end) from (select e from enum_boolean_union union all select e from enum_boolean_union) derived").Scan(&count))
		require.Equal(t, 2, count)
	})
	t.Run("enum literal defaults", func(t *testing.T) {
		for _, ddl := range []string{
			"create table invalid_default (e enum('a','b') default 'missing')",
			"create table invalid_default (e enum('a','b') default '1')",
			"create table invalid_default (e enum('a','b') default '65537')",
			"create table invalid_default (e enum('a','b') default 3)",
			"create table invalid_default (e enum('a','b') default 0)",
			"create table invalid_default (e enum('a','b') default -1)",
			"create table invalid_default (e enum('a','b') default 65537)",
			"create table invalid_default (e enum('a','b') default 18446744073709551615)",
			"create table invalid_default (e enum('3','b') default 3)",
			"create table invalid_default (e enum('a','b') not null default null)",
		} {
			_, err := conn.ExecContext(ctx, ddl)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.EqualValues(t, 1067, mysqlErr.Number, ddl)
		}
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from information_schema.tables where table_schema='enum_validation_32824' and table_name='invalid_default'").Scan(&count))
		require.Zero(t, count)
		exec(t, "create table enum_defaults (id int primary key, a enum('other','1') default '1', b enum('other','1') default 1)")
		exec(t, "insert into enum_defaults(id) values(1)")
		var a, b int
		require.NoError(t, conn.QueryRowContext(ctx, "select a+0,b+0 from enum_defaults where id=1").Scan(&a, &b))
		require.Equal(t, 2, a)
		require.Equal(t, 1, b)
		// Released 4.2.9 accepts unparenthesized expressions; they are not
		// literal defaults and must keep their existing assignment semantics.
		exec(t, "create table enum_unparenthesized_defaults (a enum('T','E','X') default 1+1, b enum('T','E','X') default abs(-2), c enum('T','E','X') default cast('2' as signed), d enum('T','E','X') default +'2')")
		exec(t, "insert into enum_unparenthesized_defaults values ()")
		var c, d int
		require.NoError(t, conn.QueryRowContext(ctx, "select a+0,b+0,c+0,d+0 from enum_unparenthesized_defaults").Scan(&a, &b, &c, &d))
		require.Equal(t, []int{2, 2, 2, 2}, []int{a, b, c, d})
		exec(t, "create table enum_unparenthesized_copy like enum_unparenthesized_defaults")
		exec(t, "alter table enum_unparenthesized_copy algorithm=copy, add column note int")
		exec(t, "insert into enum_unparenthesized_copy(a,b,c,d) values (default,default,default,default)")
		require.NoError(t, conn.QueryRowContext(ctx, "select a+0,b+0,c+0,d+0 from enum_unparenthesized_copy").Scan(&a, &b, &c, &d))
		require.Equal(t, []int{2, 2, 2, 2}, []int{a, b, c, d})
		exec(t, "create table enum_unparenthesized_ctas (e enum('T','E','X') default 1+1) select 1 as id")
		exec(t, "insert into enum_unparenthesized_ctas(id) values(2)")
		for _, id := range []int{1, 2} {
			require.NoError(t, conn.QueryRowContext(ctx, "select e+0 from enum_unparenthesized_ctas where id=?", id).Scan(&a))
			require.Equal(t, 2, a)
		}
		_, err := conn.ExecContext(ctx, "create table invalid_default (e enum('T','E','X') default +0x01)")
		var mysqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 20203, mysqlErr.Number)
		for _, tc := range []struct {
			suffix string
			mode   string
		}{{"strict", "STRICT_TRANS_TABLES"}, {"nonstrict", ""}} {
			exec(t, "set sql_mode='"+tc.mode+"'")
			table := "enum_bare_defaults_" + tc.suffix
			exec(t, "create table "+table+" (id int primary key, a enum('T','E') default 1, b enum('T','E') default 2)")
			exec(t, "insert into "+table+"(id) values(1)")
			var labelA, labelB string
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(a as char),a+0,cast(b as char),b+0 from "+table+" where id=1").Scan(&labelA, &a, &labelB, &b))
			require.Equal(t, []any{"T", 1, "E", 2}, []any{labelA, a, labelB, b})
		}
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "create table enum_bare_defaults_copy like enum_bare_defaults_strict")
		exec(t, "insert into enum_bare_defaults_copy(id) values(1)")
		require.NoError(t, conn.QueryRowContext(ctx, "select a+0,b+0 from enum_bare_defaults_copy where id=1").Scan(&a, &b))
		require.Equal(t, []int{1, 2}, []int{a, b})
		exec(t, "alter table enum_bare_defaults_strict algorithm=copy, add column note int")
		exec(t, "alter table enum_bare_defaults_strict alter a set default 2")
		exec(t, "insert into enum_bare_defaults_strict(id) values(2)")
		require.NoError(t, conn.QueryRowContext(ctx, "select a+0,b+0 from enum_bare_defaults_strict where id=2").Scan(&a, &b))
		require.Equal(t, []int{2, 2}, []int{a, b})
		exec(t, "create table enum_bare_ctas (a enum('T','E') default 1, b enum('T','E') default 2) select 1 as id")
		exec(t, "insert into enum_bare_ctas(id) values(2)")
		for _, id := range []int{1, 2} {
			require.NoError(t, conn.QueryRowContext(ctx, "select a+0,b+0 from enum_bare_ctas where id=?", id).Scan(&a, &b))
			require.Equal(t, []int{1, 2}, []int{a, b})
		}
		exec(t, "create table enum_defaults_copy like enum_defaults")
		exec(t, "insert into enum_defaults_copy(id) values(1)")
		require.NoError(t, conn.QueryRowContext(ctx, "select a+0,b+0 from enum_defaults_copy where id=1").Scan(&a, &b))
		require.Equal(t, 2, a)
		require.Equal(t, 1, b)
		exec(t, "create table enum_empty_default (id int, e enum('','a') default '')")
		exec(t, "insert into enum_empty_default(id) values(1)")
		require.NoError(t, conn.QueryRowContext(ctx, "select e+0 from enum_empty_default").Scan(&a))
		require.Equal(t, 1, a)
		_, err = conn.ExecContext(ctx, "alter table enum_defaults alter column a set default 'missing'")
		require.True(t, errors.As(err, &mysqlErr))
		require.EqualValues(t, 1067, mysqlErr.Number)
		for _, ddl := range []string{
			"alter table enum_defaults add column bad enum('a','b') default 'missing'",
			"alter table enum_defaults modify column a enum('other','1') default 'missing'",
		} {
			_, err = conn.ExecContext(ctx, ddl)
			require.ErrorAs(t, err, &mysqlErr)
			require.EqualValues(t, 1067, mysqlErr.Number, ddl)
		}
		exec(t, "insert into enum_defaults(id) values(2)")
		require.NoError(t, conn.QueryRowContext(ctx, "select a+0 from enum_defaults where id=2").Scan(&a))
		require.Equal(t, 2, a)
		exec(t, "create table enum_expr_default (id int, e enum('a','b') default ('missing'))")
		_, err = conn.ExecContext(ctx, "insert into enum_expr_default(id) values(1)")
		require.Error(t, err)
		exec(t, "create table enum_ordinal_expression (id int, e enum('T','E') default (1))")
		exec(t, "insert into enum_ordinal_expression(id) values(1)")
		exec(t, "alter table enum_ordinal_expression alter e set default (2)")
		exec(t, "insert into enum_ordinal_expression(id) values(2)")
		for _, tc := range []struct {
			id, ordinal int
			label       string
		}{{1, 1, "T"}, {2, 2, "E"}} {
			var label string
			var ordinal int
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(e as char),e+0 from enum_ordinal_expression where id=?", tc.id).Scan(&label, &ordinal))
			require.Equal(t, tc.label, label)
			require.Equal(t, tc.ordinal, ordinal)
		}
		exec(t, "create table enum_not_null_default (id int primary key, e enum('a','b') not null default 'b')")
		for _, value := range []string{"null", "(null)", "'1'"} {
			_, err = conn.ExecContext(ctx, "alter table enum_not_null_default alter column e set default "+value)
			require.ErrorAs(t, err, &mysqlErr)
			require.EqualValues(t, 1067, mysqlErr.Number, value)
		}
		exec(t, "insert into enum_not_null_default(id) values(1)")
		require.NoError(t, conn.QueryRowContext(ctx, "select e+0 from enum_not_null_default where id=1").Scan(&a))
		require.Equal(t, 2, a)
		exec(t, "alter table enum_defaults alter column a set default null")
		exec(t, "insert into enum_defaults(id) values(3)")
		var nullable sql.NullInt64
		require.NoError(t, conn.QueryRowContext(ctx, "select a+0 from enum_defaults where id=3").Scan(&nullable))
		require.False(t, nullable.Valid)
		exec(t, "create table enum_numeric_label (e enum('65537','b') default '65537')")
		exec(t, "insert into enum_numeric_label values ()")
		require.NoError(t, conn.QueryRowContext(ctx, "select e+0 from enum_numeric_label").Scan(&a))
		require.Equal(t, 1, a)
		exec(t, "create table enum_numeric_defaults (id int primary key, i enum('x','1') default 01, d enum('x','1.5') default 1.5, f enum('x','1') default 1e0, b enum('1','x') default true)")
		exec(t, "insert into enum_numeric_defaults(id) values(1)")
		var decimalDefault, floatDefault, boolDefault int
		require.NoError(t, conn.QueryRowContext(ctx, "select i+0,d+0,f+0,b+0 from enum_numeric_defaults where id=1").Scan(&a, &decimalDefault, &floatDefault, &boolDefault))
		require.Equal(t, []int{1, 1, 1, 1}, []int{a, decimalDefault, floatDefault, boolDefault})
		exec(t, "create table enum_numeric_defaults_copy like enum_numeric_defaults")
		exec(t, "insert into enum_numeric_defaults_copy(id) values(1)")
		require.NoError(t, conn.QueryRowContext(ctx, "select i+0,d+0,f+0,b+0 from enum_numeric_defaults_copy where id=1").Scan(&a, &decimalDefault, &floatDefault, &boolDefault))
		require.Equal(t, []int{1, 1, 1, 1}, []int{a, decimalDefault, floatDefault, boolDefault})
		exec(t, "alter table enum_numeric_defaults algorithm=copy, add column note int")
		exec(t, "insert into enum_numeric_defaults(id) values(2)")
		require.NoError(t, conn.QueryRowContext(ctx, "select i+0,d+0,f+0,b+0 from enum_numeric_defaults where id=2").Scan(&a, &decimalDefault, &floatDefault, &boolDefault))
		require.Equal(t, []int{1, 1, 1, 1}, []int{a, decimalDefault, floatDefault, boolDefault})
		exec(t, "create table enum_rounded_defaults (a enum('one','two','1.9999999999999999') default 1.9999999999999999, b enum('one','0.99999999999999999') default 0.99999999999999999)")
		exec(t, "insert into enum_rounded_defaults values ()")
		require.NoError(t, conn.QueryRowContext(ctx, "select a+0,b+0 from enum_rounded_defaults").Scan(&a, &b))
		require.Equal(t, []int{2, 1}, []int{a, b})
		wideDecimal := "1." + strings.Repeat("9", 38)
		maxDecimal := "1." + strings.Repeat("9", 72)
		exec(t, fmt.Sprintf("create table enum_wide_decimal (a enum('one','two','%s') default %s, b enum('one','two','%s') default %s9, c enum('one','1.5000') default +0001.5000)", wideDecimal, wideDecimal, maxDecimal, maxDecimal))
		exec(t, "insert into enum_wide_decimal values ()")
		require.NoError(t, conn.QueryRowContext(ctx, "select a+0,b+0,c+0 from enum_wide_decimal").Scan(&a, &b, &c))
		require.Equal(t, []int{2, 2, 1}, []int{a, b, c})
		_, err = conn.ExecContext(ctx, fmt.Sprintf("create table invalid_default (e enum('one','two','%s9') default %s9)", maxDecimal, maxDecimal))
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1067, mysqlErr.Number)
		exec(t, "create table enum_ctas_default (e enum('one','two','1.5') default 1.5, f enum('one','1') default 1e0, b enum('one','1') default true) select 1 as id")
		exec(t, "insert into enum_ctas_default(id) values(2)")
		for _, id := range []int{1, 2} {
			require.NoError(t, conn.QueryRowContext(ctx, "select e+0,f+0,b+0 from enum_ctas_default where id=?", id).Scan(&a, &b, &c))
			require.Equal(t, []int{1, 1, 1}, []int{a, b, c})
		}
		exec(t, `create table enum_ctas_escaped (e enum('a\\%','1') default 1) select 1 as id`)
		var escaped string
		require.NoError(t, conn.QueryRowContext(ctx, "select hex(cast(e as char)) from enum_ctas_escaped").Scan(&escaped))
		require.Equal(t, "615C25", escaped)
		exec(t, `create table enum_numeric_escaped (id int, e enum('a\\%','1') default 1)`)
		exec(t, "create table enum_numeric_escaped_copy like enum_numeric_escaped")
		exec(t, "insert into enum_numeric_escaped(id) values(1)")
		exec(t, "insert into enum_numeric_escaped_copy(id) values(1)")
		var source, copied string
		require.NoError(t, conn.QueryRowContext(ctx, "select hex(cast(e as char)) from enum_numeric_escaped").Scan(&source))
		require.NoError(t, conn.QueryRowContext(ctx, "select hex(cast(e as char)) from enum_numeric_escaped_copy").Scan(&copied))
		require.Equal(t, "615C25", source)
		require.Equal(t, source, copied)
		require.NoError(t, conn.QueryRowContext(ctx, "select column_default from information_schema.columns where table_schema='enum_validation_32824' and table_name='enum_numeric_escaped' and column_name='e'").Scan(&source))
		require.NoError(t, conn.QueryRowContext(ctx, "select column_default from information_schema.columns where table_schema='enum_validation_32824' and table_name='enum_numeric_escaped_copy' and column_name='e'").Scan(&copied))
		require.Equal(t, source, copied)
		exec(t, "create table enum_null_expression (e enum('a','b') not null default (null))")
		_, err = conn.ExecContext(ctx, "insert into enum_null_expression values ()")
		require.Error(t, err)
		exec(t, "create table integer_null_default (n int not null default 7)")
		for _, value := range []string{"null", "(null)"} {
			_, err = conn.ExecContext(ctx, "alter table integer_null_default alter column n set default "+value)
			require.ErrorAs(t, err, &mysqlErr)
			require.EqualValues(t, 1067, mysqlErr.Number, value)
		}
		exec(t, "insert into integer_null_default values ()")
		require.NoError(t, conn.QueryRowContext(ctx, "select n from integer_null_default").Scan(&a))
		require.Equal(t, 7, a)
	})
	t.Run("create if not exists with enum default", func(t *testing.T) {
		exec(t, "create table enum_ifne (id int)")
		const ddl = "create table if not exists enum_ifne (id int, e enum('a','b') default 'missing', index by_e(e))"
		exec(t, ddl)
		exec(t, "create table if not exists enum_ifne (e enum('a','b') default 'missing') select 1 as id")
		// Other existing DDL validation remains unchanged.
		_, err := conn.ExecContext(ctx, "create table if not exists enum_ifne (v varchar(1) default 'xyz')")
		var mysqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1067, mysqlErr.Number)

		// An invalid literal must reach the existence gate even when the old
		// ENUM binder cannot represent it (including values beyond float64).
		exec(t, "insert into enum_ifne values(77)")
		for _, literal := range []string{"18446744073709551616", strings.Repeat("9", 66), strings.Repeat("9", 310)} {
			for _, suffix := range []string{"", " select 1 as id"} {
				definition := fmt.Sprintf(" (e enum('a','b') not null default %s)%s", literal, suffix)
				exec(t, "create table if not exists enum_ifne"+definition)
				var id int
				require.NoError(t, conn.QueryRowContext(ctx, "select id from enum_ifne").Scan(&id))
				require.Equal(t, 77, id)
				_, err = conn.ExecContext(ctx, "create table if not exists enum_ifne_missing"+definition)
				require.ErrorAs(t, err, &mysqlErr)
				require.EqualValues(t, 1067, mysqlErr.Number, definition)
			}
		}
		_, err = conn.ExecContext(ctx, "create table if not exists enum_ifne (e enum('a','b') not null default null)")
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1067, mysqlErr.Number)
		const sameNameCTAS = " (e enum('a','b') default 18446744073709551616) select 1 as e"
		exec(t, "create table if not exists enum_ifne"+sameNameCTAS)
		_, err = conn.ExecContext(ctx, "create table if not exists enum_ifne_missing"+sameNameCTAS)
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1067, mysqlErr.Number)
		_, err = conn.ExecContext(ctx, "create table if not exists enum_ifne (e enum('a','b') default 18446744073709551616) select * from enum_missing_source")
		require.ErrorContains(t, err, "enum_missing_source")
		var missingCount int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from information_schema.tables where table_schema='enum_validation_32824' and table_name='enum_ifne_missing'").Scan(&missingCount))
		require.Zero(t, missingCount)

		oversized, err := conn.PrepareContext(ctx, "create table if not exists enum_ifne_big_prepared (e enum('a','b') not null default 18446744073709551616) select 1 as id")
		require.NoError(t, err)
		defer oversized.Close()
		exec(t, "create table enum_ifne_big_prepared (id int)")
		_, err = oversized.ExecContext(ctx)
		require.NoError(t, err)
		exec(t, "drop table enum_ifne_big_prepared")
		_, err = oversized.ExecContext(ctx)
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1067, mysqlErr.Number)
		exec(t, "create table enum_ifne_big_prepared (id int)")
		_, err = oversized.ExecContext(ctx)
		require.NoError(t, err)

		stmt, err := conn.PrepareContext(ctx, ddl)
		require.NoError(t, err)
		defer stmt.Close()
		_, err = stmt.ExecContext(ctx)
		require.NoError(t, err)
		exec(t, "drop table enum_ifne")
		_, err = stmt.ExecContext(ctx)
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1067, mysqlErr.Number)
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from information_schema.tables where table_schema='enum_validation_32824' and table_name='enum_ifne'").Scan(&count))
		require.Zero(t, count, "a failed prepared CREATE must not create its table or index")
		exec(t, "create table enum_ifne (id int)")
		_, err = stmt.ExecContext(ctx)
		require.NoError(t, err)

		plain, err := conn.PrepareContext(ctx, "create table enum_prepared_invalid (e enum('a','b') default 'missing')")
		require.NoError(t, err)
		defer plain.Close()
		_, err = plain.ExecContext(ctx)
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1067, mysqlErr.Number)
		ordinal, err := conn.PrepareContext(ctx, "create table enum_prepared_ordinal (e enum('T','E') default 2)")
		require.NoError(t, err)
		defer ordinal.Close()
		_, err = ordinal.ExecContext(ctx)
		require.NoError(t, err)
		exec(t, "insert into enum_prepared_ordinal values ()")
		var ordinalValue int
		require.NoError(t, conn.QueryRowContext(ctx, "select e+0 from enum_prepared_ordinal").Scan(&ordinalValue))
		require.Equal(t, 2, ordinalValue)

		exec(t, "create temporary table enum_ifne_temp (id int)")
		exec(t, "create temporary table if not exists enum_ifne_temp (e enum('a','b') default 'missing')")
		exec(t, "drop temporary table enum_ifne_temp")
		_, err = conn.ExecContext(ctx, "create temporary table if not exists enum_ifne_temp (e enum('a','b') default 'missing')")
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1067, mysqlErr.Number)
	})
	t.Run("parallel nextval uses one sequence state", func(t *testing.T) {
		exec(t, "create table seq_parallel_a (i int)")
		exec(t, "create table seq_parallel_b (i int)")
		exec(t, "insert into seq_parallel_a values (1),(2)")
		exec(t, "insert into seq_parallel_b values (1),(2)")
		exec(t, "create sequence seq_parallel start with 1")
		rows, err := conn.QueryContext(ctx, "select k from (select cast(nextval('seq_parallel') as unsigned) k from seq_parallel_a union all select cast(nextval('seq_parallel') as unsigned) from seq_parallel_b) d order by k")
		require.NoError(t, err)
		defer rows.Close()
		var values []int
		for rows.Next() {
			var value int
			require.NoError(t, rows.Scan(&value))
			values = append(values, value)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		require.Equal(t, []int{1, 2, 3, 4}, values)

		var current, last int
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(currval('seq_parallel') as unsigned), cast(lastval() as unsigned)").Scan(&current, &last))
		require.Equal(t, []int{4, 4}, []int{current, last})
		_, err = conn.ExecContext(ctx, "select nextval('seq_parallel_missing')")
		require.Error(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(nextval('seq_parallel') as unsigned)").Scan(&current))
		require.Equal(t, 5, current)
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(setval('seq_parallel', '20') as unsigned)").Scan(&current))
		require.Equal(t, 20, current)
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(currval('seq_parallel') as unsigned), cast(lastval() as unsigned)").Scan(&current, &last))
		require.Equal(t, []int{20, 20}, []int{current, last})

		exec(t, "create sequence seq_parallel_mixed start with 1")
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(nextval('seq_parallel_mixed') as unsigned)").Scan(&current))
		require.Equal(t, 1, current)
		mixedRows, err := conn.QueryContext(ctx, "select k from (select cast(nextval('seq_parallel_mixed') as unsigned) k from seq_parallel_a where i=1 union all select cast(setval('seq_parallel_mixed', '100') as unsigned) from seq_parallel_b where i=1) d order by k")
		require.NoError(t, err)
		defer mixedRows.Close()
		var mixed []int
		for mixedRows.Next() {
			var value int
			require.NoError(t, mixedRows.Scan(&value))
			mixed = append(mixed, value)
		}
		require.NoError(t, mixedRows.Err())
		require.NoError(t, mixedRows.Close())
		require.Len(t, mixed, 2)
		require.Contains(t, [][2]int{{2, 100}, {100, 101}}, [2]int{mixed[0], mixed[1]})
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(currval('seq_parallel_mixed') as unsigned), cast(lastval() as unsigned)").Scan(&current, &last))
		require.Equal(t, []int{mixed[1], mixed[1]}, []int{current, last})

		second, err := db.Conn(ctx)
		require.NoError(t, err)
		defer second.Close()
		_, err = second.ExecContext(ctx, "use enum_validation_32824")
		require.NoError(t, err)
		_, err = second.ExecContext(ctx, "select currval('seq_parallel')")
		require.Error(t, err)
		require.NoError(t, second.QueryRowContext(ctx, "select cast(nextval('seq_parallel') as unsigned)").Scan(&current))
		require.Equal(t, 21, current)
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(currval('seq_parallel') as unsigned)").Scan(&current))
		require.Equal(t, 20, current)
		exec(t, "set @seq_value = nextval('seq_parallel')")
		var variable int
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(@seq_value as unsigned), cast(currval('seq_parallel') as unsigned), cast(lastval() as unsigned)").Scan(&variable, &current, &last))
		require.Equal(t, []int{22, 22, 22}, []int{variable, current, last})
	})
	t.Run("set filters respect output boundaries", func(t *testing.T) {
		exec(t, "create table set_filter_enum (e enum('x','y'))")
		exec(t, "insert into set_filter_enum values ('x'),('y')")
		var count, left, right int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from (select e from set_filter_enum union all select e from set_filter_enum) d where e='x'").Scan(&count))
		require.Equal(t, 2, count)

		for _, table := range []string{"set_filter_a", "set_filter_b", "set_filter_c"} {
			exec(t, "create table "+table+" (i int)")
			exec(t, "insert into "+table+" values (1),(2)")
		}
		exec(t, "create sequence set_filter_seq_a start with 1")
		exec(t, "create sequence set_filter_seq_c start with 1")
		rows, err := conn.QueryContext(ctx, "select k from (select cast(nextval('set_filter_seq_a') as unsigned) k from set_filter_a union all select cast(nextval('set_filter_seq_c') as unsigned) from set_filter_c) d where k<=2 order by k")
		require.NoError(t, err)
		defer rows.Close()
		var sequence []int
		for rows.Next() {
			var k int
			require.NoError(t, rows.Scan(&k))
			sequence = append(sequence, k)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		require.Equal(t, []int{1, 1, 2, 2}, sequence)
		for _, name := range []string{"set_filter_seq_a", "set_filter_seq_c"} {
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(currval('"+name+"') as unsigned)").Scan(&count))
			require.Equal(t, 2, count, "each input must evaluate its projection exactly once")
		}
		require.NoError(t, conn.QueryRowContext(ctx, "select sum(k),count(u) from (select i k,uuid() u from set_filter_a union all select i,uuid() from set_filter_c) d where k=2").Scan(&left, &right))
		require.Equal(t, []int{4, 2}, []int{left, right})
		for _, query := range []string{
			"select sum(k),count(u) from (select i k,'plain' u from set_filter_a union all select i,uuid() from set_filter_c) d where k=2",
			"select sum(k),count(u) from (select i k,uuid() u from set_filter_a union all select i,'plain' from set_filter_c) d where k=2",
		} {
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&left, &right))
			require.Equal(t, []int{4, 2}, []int{left, right}, query)
		}
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from ((select i+10 k from set_filter_a order by i limit 1) union all (select i+10 from set_filter_c order by i limit 1)) d where k=12").Scan(&count))
		require.Zero(t, count)
		require.NoError(t, conn.QueryRowContext(ctx, "select sum(v) from ((select i k,i+10 v from set_filter_a) union all (select i,i+20 from set_filter_c order by i limit 1)) d where k=1").Scan(&left))
		require.Equal(t, 32, left)
		require.NoError(t, conn.QueryRowContext(ctx, "select sum(a),sum(b) from (select i a,10-i b from set_filter_a union all select 10-i,i from set_filter_c) d where b=2").Scan(&left, &right))
		require.Equal(t, []int{8, 2}, []int{left, right})
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(k) from ((select i+10 k from set_filter_a union all select i+20 from set_filter_b) union all select i+30 from set_filter_c) d where k in (12,21,32)").Scan(&count, &left))
		require.Equal(t, []int{3, 65}, []int{count, left})
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from (select i k from set_filter_a union all select i from set_filter_c) d where k in (k,2)").Scan(&count))
		require.Equal(t, 4, count)
		for _, query := range []struct {
			sql  string
			want int
		}{
			{"select k from (select i k from set_filter_a except select i+1 from set_filter_c) d where k<2", 1},
			{"select k from (select i k from set_filter_a intersect all select i from set_filter_c) d where k>1", 2},
		} {
			require.NoError(t, conn.QueryRowContext(ctx, query.sql).Scan(&left))
			require.Equal(t, query.want, left, query.sql)
		}
	})
	t.Run("released random generated schema", func(t *testing.T) {
		exec(t, "create table random_schema (id int primary key, n bigint, s varchar(2) generated always as (hex(random_bytes(n))) stored, v varchar(2) generated always as (hex(random_bytes(n))) virtual, constraint c check(length(random_bytes(n))=n), key by_s(s))")
		exec(t, "insert into random_schema(id,n) values (1,1),(2,1)")
		var n, stored, virtual int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(length(s)),sum(length(v)) from random_schema").Scan(&n, &stored, &virtual))
		require.Equal(t, []int{2, 4, 4}, []int{n, stored, virtual})
		var before, after string
		require.NoError(t, conn.QueryRowContext(ctx, "select s from random_schema where id=1").Scan(&before))
		exec(t, "alter table random_schema algorithm=copy, add column extra int default 1")
		require.NoError(t, conn.QueryRowContext(ctx, "select s from random_schema where id=1").Scan(&after))
		require.Equal(t, before, after, "ALTER COPY preserves the stored value")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from random_schema force index(by_s) where s=? and id=1", before).Scan(&n))
		require.Equal(t, 1, n, "the rebuilt index must reference the stored value")
		exec(t, "create table random_schema_copy like random_schema")
		exec(t, "insert into random_schema_copy(id,n) values (1,1)")
		require.NoError(t, conn.QueryRowContext(ctx, "select length(s)+length(v) from random_schema_copy").Scan(&n))
		require.Equal(t, 4, n)
		var name, ddl string
		require.NoError(t, conn.QueryRowContext(ctx, "show create table random_schema").Scan(&name, &ddl))
		exec(t, strings.Replace(ddl, "CREATE TABLE `random_schema`", "CREATE TABLE `random_schema_replay`", 1))
		exec(t, "insert into random_schema_replay(id,n) values (1,1)")
		require.NoError(t, conn.QueryRowContext(ctx, "select length(s)+length(v) from random_schema_replay").Scan(&n))
		require.Equal(t, 4, n)
		_, err := conn.ExecContext(ctx, "create table random_schema_bad (n int, v varchar(36) generated always as (uuid()) virtual)")
		require.Error(t, err, "other volatile functions remain rejected in schema")
	})
	t.Run("duplicate key assignments", func(t *testing.T) {
		exec(t, "create table dup(id int primary key,e "+dst+" default 'a', incoming "+src+")")
		exec(t, "insert into dup values(1,1,1),(2,2,2)")
		exec(t, "insert into dup values(1,1,1) on duplicate key update e='A'")
		require.Equal(t, []witness{{1, "A", "41", 2}, {2, "A", "41", 2}}, read(t, "dup"))

		// A prepared RHS is text. VALUES(incoming) and an existing incoming
		// column carry the opposite member order from the destination.
		stmt, err := conn.PrepareContext(ctx, "insert into dup values(1,1,1) on duplicate key update e=?")
		require.NoError(t, err)
		defer stmt.Close()
		_, err = stmt.ExecContext(ctx, "a")
		require.NoError(t, err)
		original := []witness{{1, "a", "61", 1}, {2, "A", "41", 2}}
		require.Equal(t, original, read(t, "dup"))
		exec(t, "insert into dup values(1,1,1),(2,2,2) on duplicate key update e=values(incoming)")
		require.Equal(t, want, read(t, "dup"))
		exec(t, "insert into dup values(1,1,1) on duplicate key update e=if(id=1,incoming,incoming)")
		require.Equal(t, want, read(t, "dup"))
		exec(t, "insert into dup values(1,1,2),(2,2,1) on duplicate key update incoming=values(incoming), e=incoming")
		require.Equal(t, original, read(t, "dup"))

		_, err = conn.ExecContext(ctx, "insert into dup values(3,1,1),(1,1,1) on duplicate key update e='missing'")
		require.Error(t, err)
		require.Equal(t, original, read(t, "dup"), "an invalid conflict update rolls back the full statement")
		exec(t, "insert into dup values(2,1,1) on duplicate key update e=default")
		require.Equal(t, []witness{{1, "a", "61", 1}, {2, "a", "61", 1}}, read(t, "dup"))
	})
	t.Run("error ordinal, empty label and null", func(t *testing.T) {
		mk(t, "boundary_src", "enum('A','','2')"+opt)
		exec(t, "create table boundary_dst(id int primary key,e enum('2','A','')"+opt+",index by_e(e))")
		exec(t, "insert into boundary_src values(1,'A'),(2,''),(3,'2'),(4,null)")
		exec(t, "insert ignore into boundary_src values(5,'missing')")
		exec(t, "insert into boundary_dst select id,e from boundary_src")
		require.Equal(t, []witness{{1, "A", "41", 2}, {2, "", "", 3}, {3, "2", "32", 1}, {5, "", "", 0}},
			read(t, "boundary_dst where e is not null"))
		var isNull bool
		require.NoError(t, conn.QueryRowContext(ctx, "select e is null from boundary_dst where id=4").Scan(&isNull))
		require.True(t, isNull)
	})
	t.Run("zero ordinal donor in one transaction", func(t *testing.T) {
		exec(t, "create table donor_target(id int primary key,e enum('','2','x'),other enum('q',''))")
		tx, err := conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, "create temporary table if not exists enum_zero_donor (id int primary key,v enum('sentinel') not null);"+
			"insert ignore into enum_zero_donor values (1,0);"+
			"replace into donor_target select 1,v,v from enum_zero_donor;"+
			"drop temporary table enum_zero_donor")
		if err != nil {
			_ = tx.Rollback()
		}
		require.NoError(t, err)
		require.NoError(t, tx.Commit())
		var a, b int
		require.NoError(t, conn.QueryRowContext(ctx, "select e+0,other+0 from donor_target where id=1").Scan(&a, &b))
		require.Equal(t, []int{0, 0}, []int{a, b})
		tx, err = conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, "create temporary table if not exists enum_zero_donor (id int primary key,v enum('sentinel') not null);"+
			"insert ignore into enum_zero_donor values (1,0);"+
			"replace into donor_target select 2,v,v from enum_zero_donor;"+
			"drop temporary table enum_zero_donor")
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from donor_target where id=2").Scan(&a))
		require.Zero(t, a, "temporary donor DDL must not commit the surrounding transaction")

		// The sink's real target can itself have the default donor name. A
		// stale alternate donor must be replaced without shadowing that target.
		mk(t, "__mo_cdc_enum_zero", "enum('','2')")
		exec(t, "create temporary table __mo_cdc_enum_zero_1(stale int)")
		tx, err = conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, "drop temporary table if exists enum_validation_32824.__mo_cdc_enum_zero_1;"+
			"create temporary table enum_validation_32824.__mo_cdc_enum_zero_1(id int primary key,v enum('sentinel') not null);"+
			"insert ignore into enum_validation_32824.__mo_cdc_enum_zero_1 values(1,0);"+
			"replace into enum_validation_32824.__mo_cdc_enum_zero select 1,v from enum_validation_32824.__mo_cdc_enum_zero_1;"+
			"drop temporary table enum_validation_32824.__mo_cdc_enum_zero_1")
		require.NoError(t, err)
		require.NoError(t, tx.Commit())
		require.NoError(t, conn.QueryRowContext(ctx, "select e+0 from __mo_cdc_enum_zero where id=1").Scan(&a))
		require.Zero(t, a)
	})
	t.Run("CDC checks real target domain", func(t *testing.T) {
		mk(t, "cdc_match", "enum('2','','A')")
		mk(t, "cdc_mismatch", "enum('A','','2')")
		def := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}, Default: &plan.Default{}},
				{Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "3#1:20:1:A", EnumEncoding: 1, EnumCollation: types.EnumCollationUTF8Bin}, Default: &plan.Default{NullAbility: true}},
			},
			Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0, "e": 1},
		}
		uri := cdc.UriInfo{SinkTyp: cdc.CDCSinkType_MO, User: "dump", Password: "111", Ip: "127.0.0.1", Port: int(c.GetServiceConfig().CN.Frontend.Port)}
		open := func(table string) (cdc.Sinker, error) {
			return cdc.NewSinker(ctx, uri, 0, "enum-test", &cdc.DbTableInfo{SinkDbName: "enum_validation_32824", SinkTblName: table}, nil, def, 0, 0, cdc.NewCdcActiveRoutine(), 4096, "10s")
		}
		sink, err := open("cdc_match")
		require.NoError(t, err)
		sink.Close()
		sink, err = open("cdc_mismatch")
		require.Nil(t, sink)
		require.ErrorContains(t, err, "different ordered members")
	})
	t.Run("bulk csv", func(t *testing.T) {
		mk(t, "bulk_dst", dst)
		exec(t, "load data inline format='csv', data='1,A\n2,a\n' into table bulk_dst fields terminated by ','")
		assert.Equal(t, want, read(t, "bulk_dst"))

		mk(t, "bulk_numeric", "enum('0x2','b','c','d','e','f','g','h','i','j')"+opt)
		numeric := []witness{{1, "j", "6A", 10}, {2, "0x2", "307832", 1}}
		exec(t, "insert into bulk_numeric values(1,'010 '),(2,'0x2 ')")
		require.Equal(t, numeric, read(t, "bulk_numeric"))
		exec(t, "truncate table bulk_numeric")
		exec(t, "load data inline format='csv', data='1,010 \n2,0x2 \n' into table bulk_numeric fields terminated by ','")
		require.Equal(t, numeric, read(t, "bulk_numeric"))

		_, err := conn.ExecContext(ctx, "load data inline format='csv', data='3,10\n4,11 \n' into table bulk_numeric fields terminated by ','")
		require.Error(t, err)
		require.Equal(t, numeric, read(t, "bulk_numeric"), "an invalid ordinal rolls back the whole load")
	})
	t.Run("restore CSV ordinals", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "ordinals.csv"), []byte("1,1\n2,2\n3,0\n4,3\n5,\\N\n"), 0600))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "invalid.csv"), []byte("6,1\n7,4\n"), 0600))
		exec(t, "create stage enum_import url = 'file://"+dir+"/'")
		mk(t, "csv_ordinal", "enum('2','','A')")
		source := "load data infile {'filepath'='stage://enum_import/ordinals.csv','enum_as_ordinal'='true'} into table csv_ordinal fields terminated by ','"
		exec(t, source)
		require.Equal(t, []witness{{1, "2", "32", 1}, {2, "", "", 2}, {3, "", "", 0}, {4, "A", "41", 3}}, read(t, "csv_ordinal where e is not null"))
		var isNull bool
		require.NoError(t, conn.QueryRowContext(ctx, "select e is null from csv_ordinal where id=5").Scan(&isNull))
		require.True(t, isNull)
		_, err := conn.ExecContext(ctx, "load data infile {'filepath'='stage://enum_import/invalid.csv','enum_as_ordinal'='true'} into table csv_ordinal fields terminated by ','")
		require.Error(t, err)
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from csv_ordinal where id >= 6").Scan(&count))
		require.Zero(t, count, "invalid ordinals must roll back the entire load")
	})
	t.Run("restore SET CSV bitmaps", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "sets.csv"), []byte("1,1,0,1,18446744073709551615\n2,2,1,2,0\n3,3,1,0,5\n4,\\N,\\N,\\N,\\N\n"), 0600))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "invalid.csv"), []byte("5,1,0,1,1\n6,16,1,1,2\n"), 0600))
		exec(t, "create stage set_import url = 'file://"+dir+"/'")
		definition := "(id int primary key, s set('2','1','a','A') collate utf8mb4_bin, empty_set set('') collate utf8mb4_bin, e enum('2','1') collate utf8mb4_bin, n bigint unsigned)"
		for _, parallel := range []string{"false", "true"} {
			table := "csv_set_" + parallel
			exec(t, "create table "+table+definition)
			source := "load data infile {'filepath'='stage://set_import/sets.csv','set_as_bitmap'='true','enum_as_ordinal'='true'} into table " + table + " fields terminated by ',' parallel '" + parallel + "'"
			exec(t, source)
			type row struct {
				id                   int
				label, number        sql.NullString
				bits, empty, ordinal sql.NullInt64
			}
			var got []row
			func() {
				rows, err := conn.QueryContext(ctx, "select id,s,s+0,empty_set+0,e+0,n from "+table+" order by id")
				require.NoError(t, err)
				defer rows.Close()
				for rows.Next() {
					var r row
					require.NoError(t, rows.Scan(&r.id, &r.label, &r.bits, &r.empty, &r.ordinal, &r.number))
					got = append(got, r)
				}
				require.NoError(t, rows.Err())
			}()
			require.Equal(t, []row{
				{1, sql.NullString{String: "2", Valid: true}, sql.NullString{String: "18446744073709551615", Valid: true}, sql.NullInt64{Int64: 1, Valid: true}, sql.NullInt64{Int64: 0, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}},
				{2, sql.NullString{String: "1", Valid: true}, sql.NullString{String: "0", Valid: true}, sql.NullInt64{Int64: 2, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}, sql.NullInt64{Int64: 2, Valid: true}},
				{3, sql.NullString{String: "2,1", Valid: true}, sql.NullString{String: "5", Valid: true}, sql.NullInt64{Int64: 3, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}, sql.NullInt64{Int64: 0, Valid: true}},
				{id: 4},
			}, got)
			_, err := conn.ExecContext(ctx, "load data infile {'filepath'='stage://set_import/invalid.csv','set_as_bitmap'='true','enum_as_ordinal'='true'} into table "+table+" fields terminated by ',' parallel '"+parallel+"'")
			require.Error(t, err)
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from "+table+" where id >= 5").Scan(&count))
			require.Zero(t, count, "invalid bitmap must roll back the load")
		}
		exec(t, "create table csv_set_labels"+definition)
		exec(t, "load data infile {'filepath'='stage://set_import/sets.csv','enum_as_ordinal'='true'} into table csv_set_labels fields terminated by ','")
		var labelBits int
		require.NoError(t, conn.QueryRowContext(ctx, "select s+0 from csv_set_labels where id=1").Scan(&labelBits))
		require.Equal(t, 2, labelBits, "ordinary LOAD DATA continues to resolve numeric SET labels")

		var tableID uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='csv_set_false'").Scan(&tableID))
		exec(t, "select mo_ctl('dn','flush','enum_validation_32824.csv_set_false')")
		// A checkpoint flushes the whole TN and can outlast the shared
		// connection's 25s read timeout. Give this operation its own deadline.
		checkpointDB, err := sql.Open("mysql", baseDSN)
		require.NoError(t, err)
		defer func() { assert.NoError(t, checkpointDB.Close()) }()
		checkpointCtx, cancelCheckpoint := context.WithTimeout(t.Context(), 4*time.Minute)
		_, err = checkpointDB.ExecContext(checkpointCtx, "select mo_ctl('dn','checkpoint','')")
		cancelCheckpoint()
		require.NoError(t, err)
		reader, err := checkpointtool.Open(ctx, filepath.Join(path, "s3"), checkpointtool.WithKind(objectio.OfflineKindS3))
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, reader.Close()) })
		snapshot := reader.Info().LatestTS
		require.False(t, snapshot.IsEmpty())
		data, err := reader.PrepareTableDumpData(ctx, tableID, snapshot)
		require.NoError(t, err)
		ddl := checkpointtool.RenderCreateTableDDLFromSchema(data.Schema)
		require.NotEmpty(t, ddl)
		var csv bytes.Buffer
		require.NoError(t, reader.DumpPreparedTableCSV(ctx, &csv, data, snapshot,
			checkpointtool.WithCSVMetaComments(false), checkpointtool.WithCSVHeader(false)))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "checkpoint.csv"), csv.Bytes(), 0600))
		exec(t, "rename table csv_set_false to csv_set_original")
		exec(t, ddl)
		exec(t, "load data infile {'filepath'='stage://set_import/checkpoint.csv','set_as_bitmap'='true','enum_as_ordinal'='true'} into table csv_set_false fields terminated by ',' parallel 'true'")
		var count, differences int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from csv_set_false").Scan(&count))
		require.Equal(t, 4, count)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from csv_set_original a left join csv_set_false b on a.id=b.id "+
			"where b.id is null or not (a.s+0 <=> b.s+0) or not (a.empty_set+0 <=> b.empty_set+0) or not (a.e+0 <=> b.e+0) or not (a.n <=> b.n)").Scan(&differences))
		require.Zero(t, differences, "checkpoint CSV restore must preserve stored values")
	})
	t.Run("LOCAL CSV preserves SET labels", func(t *testing.T) {
		exec(t, "create table set_local_csv(id int primary key,s set('a','A') collate utf8mb4_bin,n bigint unsigned)")
		file := filepath.Join(t.TempDir(), "set-local.csv")
		require.NoError(t, os.WriteFile(file, []byte("1,A,invalid\n2,a,42\n3,\\N,\\N\n4,,0\n"), 0600))
		mysql.RegisterLocalFile(file)
		defer mysql.DeregisterLocalFile(file)
		local, err := db.Conn(ctx)
		require.NoError(t, err)
		defer local.Close()
		_, err = local.ExecContext(ctx, "set session sql_mode=''")
		require.NoError(t, err)
		_, err = local.ExecContext(ctx, "load data local infile '"+file+"' into table enum_validation_32824.set_local_csv fields terminated by ','")
		require.NoError(t, err)
		rows, err := conn.QueryContext(ctx, "select id,cast(s as unsigned),n from set_local_csv order by id")
		require.NoError(t, err)
		defer rows.Close()
		type result struct {
			id   int
			s, n sql.NullInt64
		}
		var got []result
		for rows.Next() {
			var row result
			require.NoError(t, rows.Scan(&row.id, &row.s, &row.n))
			got = append(got, row)
		}
		require.NoError(t, rows.Err())
		require.Equal(t, []result{
			{1, sql.NullInt64{Int64: 2, Valid: true}, sql.NullInt64{Int64: 0, Valid: true}},
			{2, sql.NullInt64{Int64: 1, Valid: true}, sql.NullInt64{Int64: 42, Valid: true}},
			{3, sql.NullInt64{}, sql.NullInt64{}},
			{4, sql.NullInt64{Int64: 0, Valid: true}, sql.NullInt64{Int64: 0, Valid: true}},
		}, got)
	})
	t.Run("external ENUM with explicit collation", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "values.csv"), []byte("1,A\n2,a\n"), 0600))
		exec(t, "create stage enum_external url = 'file://"+dir+"/'")
		exec(t, "create external table external_enum(id int,e enum('A','a') character set utf8mb4 collate utf8mb4_bin) "+
			"infile {'filepath'='stage://enum_external/values.csv','format'='csv'} fields terminated by ','")
		require.Equal(t, seeds, read(t, "external_enum"))
	})
	t.Run("large parallel CSV ordinals", func(t *testing.T) {
		if os.Getenv("MO_ENUM_LARGE_LOAD") != "1" {
			t.Skip("set MO_ENUM_LARGE_LOAD=1 to exercise a >128 MiB parallel CSV load")
		}
		const rows = 16450
		dir := t.TempDir()
		f, err := os.Create(filepath.Join(dir, "large.csv"))
		require.NoError(t, err)
		out := bufio.NewWriterSize(f, 1<<20)
		payload := strings.Repeat("x", 8192)
		var ordinalSum int64
		for id := 1; id <= rows; id++ {
			ordinal := id % 4
			ordinalSum += int64(ordinal)
			_, err = fmt.Fprintf(out, "%d,%d,%s\n", id, ordinal, payload)
			require.NoError(t, err)
		}
		require.NoError(t, out.Flush())
		require.NoError(t, f.Close())
		stat, err := os.Stat(filepath.Join(dir, "large.csv"))
		require.NoError(t, err)
		require.Greater(t, stat.Size(), int64(128<<20))
		exec(t, "create stage enum_large url = 'file://"+dir+"/'")
		exec(t, "create table csv_ordinal_large(id int primary key,e enum('2','','A'),payload varchar(8192))")
		exec(t, "load data infile {'filepath'='stage://enum_large/large.csv','enum_as_ordinal'='true'} into table csv_ordinal_large fields terminated by ',' parallel 'true'")
		var count, sum int64
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(e+0) from csv_ordinal_large").Scan(&count, &sum))
		require.Equal(t, int64(rows), count)
		require.Equal(t, ordinalSum, sum)
		f, err = os.OpenFile(filepath.Join(dir, "large.csv"), os.O_APPEND|os.O_WRONLY, 0)
		require.NoError(t, err)
		_, err = fmt.Fprintf(f, "%d,4,bad\n", rows+1)
		require.NoError(t, err)
		require.NoError(t, f.Close())
		exec(t, "create table csv_ordinal_large_bad(id int primary key,e enum('2','','A'),payload varchar(8192))")
		_, err = conn.ExecContext(ctx, "load data infile {'filepath'='stage://enum_large/large.csv','enum_as_ordinal'='true'} into table csv_ordinal_large_bad fields terminated by ',' parallel 'true'")
		require.Error(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from csv_ordinal_large_bad").Scan(&count))
		require.Zero(t, count, "a malformed ordinal must roll back parallel load")
	})
	t.Run("comma and empty member", func(t *testing.T) {
		mk(t, "seed_delimited", "enum('A','a','','comma,value')"+opt)
		mk(t, "dst_delimited", "enum('','comma,value','a','A')"+opt)
		exec(t, "insert into seed_delimited values(1,1),(2,2),(3,3),(4,4)")
		exec(t, "insert into dst_delimited select id,e from seed_delimited")
		assert.Equal(t, []witness{{1, "A", "41", 4}, {2, "a", "61", 3}, {3, "", "", 1}, {4, "comma,value", "636F6D6D612C76616C7565", 2}}, read(t, "dst_delimited"))
	})
	t.Run("partial target domain", func(t *testing.T) {
		mk(t, "partial_src", "enum('A','unused')"+opt)
		mk(t, "partial_dst", "enum('a','A')"+opt)
		exec(t, "insert into partial_src values(1,'A'),(2,'unused')")
		exec(t, "insert ignore into partial_src values(3,'invalid')")
		exec(t, "insert into partial_dst select id,e from partial_src where id<>2")
		kept := []witness{{1, "A", "41", 2}, {3, "", "", 0}}
		require.Equal(t, kept, read(t, "partial_dst"))

		_, err := conn.ExecContext(ctx, "insert into partial_dst select id+10,e from partial_src")
		require.ErrorContains(t, err, "unused")
		require.Equal(t, kept, read(t, "partial_dst"))
		exec(t, "insert ignore into partial_dst select id,e from partial_src where id=2")
		require.Equal(t, []witness{{1, "A", "41", 2}, {2, "", "", 0}, {3, "", "", 0}}, read(t, "partial_dst"))
	})
	t.Run("previous assignment overloads", func(t *testing.T) {
		var legacy, framed, binary int
		err := conn.QueryRowContext(ctx, "select cast_value_to_index('A,a','a')+0, "+
			"cast_value_to_index('2#1:A1:a','a',1)+0, cast_value_to_index('A,a','a',0,2)+0").Scan(&legacy, &framed, &binary)
		require.NoError(t, err)
		require.Equal(t, []int{1, 1, 2}, []int{legacy, framed, binary})
	})
	t.Run("enum projected assignment honors the result type", func(t *testing.T) {
		exec(t, "create table enum_numeric_source(id int primary key,e enum('x','3'))")
		exec(t, "insert into enum_numeric_source values(1,'3'),(2,null)")
		exec(t, "create table enum_numeric_target(f float,d double,n decimal(10,2),i bigint,b bit(8),s varchar(20))")
		for _, tc := range []struct {
			name, expression, source string
			want, wantBit            int64
		}{
			{"direct", "e", "enum_numeric_source where id=1", 2, 2},
			{"derived", "e", "(select e from enum_numeric_source where id=1) q", 2, 2},
			{"distinct", "e", "(select distinct e from enum_numeric_source where id=1) q", 2, 2},
			{"grouped", "e", "enum_numeric_source where id=1 group by e", 2, 2},
			{"grouped position", "e", "enum_numeric_source where id=1 group by 1", 2, 2},
			{"grouped derived", "e", "(select e from enum_numeric_source where id=1 group by e) q", 2, 2},
			{"grouped position derived", "e", "(select e from enum_numeric_source where id=1 group by 1) q", 2, 2},
			{"grouped nested derived", "e", "(select e from (select e from enum_numeric_source where id=1 group by e) q1) q2", 2, 2},
			{"text expression", "concat(e,'')", "enum_numeric_source where id=1", 3, 51},
			{"two typed union branches", "e", "(select e from enum_numeric_source where id=1 union all select e from enum_numeric_source where id=1) q", 3, 51},
			{"enum union null", "e", "(select e from enum_numeric_source where id=1 union all select null) q where e is not null", 2, 2},
			{"typed intersect", "e", "(select e from enum_numeric_source where id=1 intersect select e from enum_numeric_source where id=1) q", 3, 51},
			{"except null", "e", "(select e from enum_numeric_source where id=1 except select null) q", 2, 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exec(t, "truncate table enum_numeric_target")
				project := strings.Repeat(tc.expression+",", 5) + "e"
				exec(t, "insert into enum_numeric_target select "+project+" from "+tc.source)
				var count, sumI, sumB int64
				var sumF, sumD, sumN float64
				var labels int
				require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(f),sum(d),sum(n),sum(i),sum(cast(b as unsigned)),sum(case when s='3' then 1 else 0 end) from enum_numeric_target").Scan(&count, &sumF, &sumD, &sumN, &sumI, &sumB, &labels))
				require.Positive(t, count)
				require.Equal(t, []float64{float64(tc.want * count), float64(tc.want * count), float64(tc.want * count)}, []float64{sumF, sumD, sumN})
				require.Equal(t, tc.want*count, sumI)
				require.Equal(t, tc.wantBit*count, sumB)
				require.EqualValues(t, count, labels)
			})
		}
		exec(t, "truncate table enum_numeric_target")
		exec(t, "insert into enum_numeric_target select e,e,e,e,e,e from enum_numeric_source")
		var nulls int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from enum_numeric_target where f is null and d is null and n is null and i is null and b is null and s is null").Scan(&nulls))
		require.Equal(t, 1, nulls)
		exec(t, "create table enum_grouped_empty(e enum('','3'))")
		exec(t, "insert ignore into enum_grouped_empty values(0),(1),(2),(null)")
		exec(t, "create table enum_grouped_target(i bigint)")
		exec(t, "insert into enum_grouped_target select e from enum_grouped_empty group by e")
		var count, sum int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(i),sum(case when i is null then 1 else 0 end) from enum_grouped_target").Scan(&count, &sum, &nulls))
		require.Equal(t, []int{4, 3, 1}, []int{count, sum, nulls})
		exec(t, "create table enum_grouped_mixed(i bigint,d double,s varchar(20))")
		exec(t, "insert into enum_grouped_mixed select e,e,e from (select e from enum_grouped_empty group by e) q")
		var numericSum float64
		var emptyLabels int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(i),sum(d),sum(case when i is null then 1 else 0 end),sum(case when s='' then 1 else 0 end) from enum_grouped_mixed").Scan(&count, &sum, &numericSum, &nulls, &emptyLabels))
		require.Equal(t, []int{4, 3, 1, 2}, []int{count, sum, nulls, emptyLabels})
		require.Equal(t, float64(3), numericSum)
		exec(t, "create table enum_grouped_remap(i int,d double,e enum('3','x'),s varchar(20))")
		exec(t, "insert into enum_grouped_remap select e,e,e,e from (select e from enum_numeric_source where id=1 group by e) q")
		var i, position int
		var d float64
		var label, text string
		require.NoError(t, conn.QueryRowContext(ctx, "select i,d,e+0,cast(e as char),s from enum_grouped_remap").Scan(&i, &d, &position, &label, &text))
		require.Equal(t, []int{2, 1}, []int{i, position})
		require.Equal(t, float64(2), d)
		require.Equal(t, []string{"3", "3"}, []string{label, text})
		exec(t, "create table enum_grouped_overflow(b bit(1),d double)")
		_, err := conn.ExecContext(ctx, "insert into enum_grouped_overflow select e,e from (select e from enum_numeric_source where id=1 group by e) q")
		require.Error(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from enum_grouped_overflow").Scan(&count))
		require.Zero(t, count)
		exec(t, "create table enum_overflow_source(id int,e enum('x','3'))")
		exec(t, "insert into enum_overflow_source values(1,'x'),(2,'3')")
		exec(t, "create table enum_overflow_target(b bit(1))")
		_, err = conn.ExecContext(ctx, "insert into enum_overflow_target select e from enum_overflow_source order by id")
		require.Error(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from enum_overflow_target").Scan(&count))
		require.Zero(t, count, "a failed assignment must not retain an earlier row")
	})
	t.Run("alter enum to numeric preserves ordinals and rollback", func(t *testing.T) {
		var sqlMode string
		require.NoError(t, conn.QueryRowContext(ctx, "select @@session.sql_mode").Scan(&sqlMode))
		exec(t, "set session sql_mode='STRICT_TRANS_TABLES'")
		defer func() {
			_, err := conn.ExecContext(ctx, "set session sql_mode='"+strings.ReplaceAll(sqlMode, "'", "''")+"'")
			assert.NoError(t, err)
		}()
		exec(t, "create table alter_enum_numeric(id int primary key,e enum('a','b'))")
		exec(t, "insert into alter_enum_numeric values(1,'a'),(2,'b'),(3,null)")
		exec(t, "alter table alter_enum_numeric modify e int")
		var one, two, nulls int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from alter_enum_numeric where id=1 and e=1").Scan(&one))
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from alter_enum_numeric where id=2 and e=2").Scan(&two))
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from alter_enum_numeric where id=3 and e is null").Scan(&nulls))
		require.Equal(t, []int{1, 1, 1}, []int{one, two, nulls})

		members := make([]string, 128)
		for i := range members {
			members[i] = fmt.Sprintf("'v%03d'", i)
		}
		exec(t, "create table alter_enum_overflow(id int primary key,e enum("+strings.Join(members, ",")+"))")
		exec(t, "insert into alter_enum_overflow values(1,1),(2,128)")
		_, err := conn.ExecContext(ctx, "alter table alter_enum_overflow modify e tinyint")
		require.Error(t, err)
		require.Equal(t, []witness{{1, "v000", "76303030", 1}, {2, "v127", "76313237", 128}}, read(t, "alter_enum_overflow"), "failed ALTER must retain the original schema and values")
	})
	t.Run("enum empty member projected assignment", func(t *testing.T) {
		exec(t, "create table enum_empty_source(id int primary key,e enum('','x','3'))")
		exec(t, "insert ignore into enum_empty_source values(1,0),(2,1),(3,3),(4,null)")
		exec(t, "create table enum_empty_target(id int primary key,n bigint)")
		for _, source := range []string{
			"select id,e from enum_empty_source",
			"select id,e from (select id,e from enum_empty_source) q",
		} {
			exec(t, "truncate table enum_empty_target")
			exec(t, "insert into enum_empty_target "+source)
			var zeros, ones, threes, nulls int
			require.NoError(t, conn.QueryRowContext(ctx, "select sum(case when n=0 then 1 else 0 end),sum(case when n=1 then 1 else 0 end),sum(case when n=3 then 1 else 0 end),sum(case when n is null then 1 else 0 end) from enum_empty_target").Scan(&zeros, &ones, &threes, &nulls))
			require.Equal(t, []int{1, 1, 1, 1}, []int{zeros, ones, threes, nulls}, source)
		}
		exec(t, "create table enum_empty_distinct(n bigint)")
		exec(t, "insert into enum_empty_distinct select e from (select distinct e from enum_empty_source) q")
		var count, zeros, ones, threes, nulls int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when n=0 then 1 else 0 end),sum(case when n=1 then 1 else 0 end),sum(case when n=3 then 1 else 0 end),sum(case when n is null then 1 else 0 end) from enum_empty_distinct").Scan(&count, &zeros, &ones, &threes, &nulls))
		require.Equal(t, []int{4, 1, 1, 1, 1}, []int{count, zeros, ones, threes, nulls})
		exec(t, "truncate table enum_empty_distinct")
		const unionQuery = "select e from enum_empty_source union select null"
		var selectedCount int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from ("+unionQuery+") q").Scan(&selectedCount))
		exec(t, "insert into enum_empty_distinct select e from ("+unionQuery+") q")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from enum_empty_distinct").Scan(&count))
		require.Equal(t, selectedCount, count, "assignment must not alter UNION equality")
	})
	t.Run("boolean user variables retain ordinal semantics", func(t *testing.T) {
		exec(t, "create table boolean_enum(id int primary key,e enum('1','x'))")
		exec(t, "set @boolean_true=true,@boolean_false=false")
		var yes, no int
		require.NoError(t, conn.QueryRowContext(ctx, "select @boolean_true,@boolean_false").Scan(&yes, &no))
		require.Equal(t, []int{1, 0}, []int{yes, no})
		exec(t, "insert ignore into boolean_enum values (1,@boolean_true),(2,@boolean_false)")
		require.Equal(t, []witness{{1, "1", "31", 1}, {2, "", "", 0}}, read(t, "boolean_enum"))
	})
	for _, kind := range []string{"set", "enum"} {
		t.Run(kind+" assignment to numeric and string columns", func(t *testing.T) {
			table := kind + "_numeric_assignment"
			exec(t, "create table "+table+"(id int primary key, s "+kind+"('x','3'), f float, d double, n decimal(10,2), i bigint, b bit(8), tm time, v varchar(20))")
			exec(t, "insert into "+table+"(id,s) values(1,'3')")
			exec(t, "insert into "+table+"(id,s) values(1,'x') on duplicate key update f=s,d=s,n=s,i=s,b=s,tm=s,v=s")
			var f, d, n float64
			var i, b int64
			var tm, v string
			require.NoError(t, conn.QueryRowContext(ctx, "select f,d,n,i,cast(b as unsigned),cast(tm as char),v from "+table+" where id=1").Scan(&f, &d, &n, &i, &b, &tm, &v))
			require.Equal(t, []float64{2, 2, 2}, []float64{f, d, n})
			require.EqualValues(t, 2, i)
			require.EqualValues(t, 2, b)
			require.Equal(t, "00:00:03", tm)
			require.Equal(t, "3", v)
			exec(t, "insert into "+table+"(id,s) values(1,'x') on duplicate key update d=concat(s,'')")
			require.NoError(t, conn.QueryRowContext(ctx, "select d from "+table+" where id=1").Scan(&d))
			require.EqualValues(t, 3, d, "an explicit string expression uses its text value")

			yearTable := kind + "_year_assignment"
			exec(t, "create table "+yearTable+"(id int primary key,s "+kind+"('x','2020'),y year)")
			exec(t, "insert into "+yearTable+"(id,s) values(1,'2020')")
			exec(t, "insert into "+yearTable+"(id,s) values(1,'x') on duplicate key update y=concat(s,'')")
			var year int
			require.NoError(t, conn.QueryRowContext(ctx, "select y from "+yearTable+" where id=1").Scan(&year))
			require.Equal(t, 2020, year, "string expressions must use the member label when assigning YEAR")
			stmt, err := conn.PrepareContext(ctx, "select y from "+yearTable+" where id=?")
			require.NoError(t, err)
			defer stmt.Close()
			require.NoError(t, stmt.QueryRowContext(ctx, 1).Scan(&year))
			require.Equal(t, 2020, year)
		})
	}
	t.Run("set projection to numeric and string columns", func(t *testing.T) {
		exec(t, "create table set_projection_source(s set('x','3'))")
		exec(t, "insert into set_projection_source values('3')")
		exec(t, "create table set_numeric_projection(f float,d double,n decimal(10,2),i bigint,b bit(8),tm time,v varchar(20))")
		exec(t, "insert into set_numeric_projection select s,s,s,s,s,s,s from set_projection_source")
		var f, d, n float64
		var i, b int64
		var tm, v string
		require.NoError(t, conn.QueryRowContext(ctx, "select f,d,n,i,cast(b as unsigned),cast(tm as char),v from set_numeric_projection").Scan(&f, &d, &n, &i, &b, &tm, &v))
		require.Equal(t, []float64{2, 2, 2}, []float64{f, d, n})
		require.EqualValues(t, 2, i)
		require.EqualValues(t, 2, b)
		require.Equal(t, "00:00:03", tm)
		require.Equal(t, "3", v)
		exec(t, "create table set_union_projection(d double,i bigint,v varchar(20))")
		exec(t, "create table set_projection_other(s set('3','x'))")
		exec(t, "insert into set_projection_other values('3')")
		for _, tc := range []struct {
			name, query        string
			value, rows, nulls int
		}{
			{"derived", "select s from (select s from set_projection_source) q", 2, 1, 0},
			{"union all", "select s from set_projection_source union all select s from set_projection_source", 3, 2, 0},
			{"different domains", "select s from set_projection_source union all select s from set_projection_other", 3, 2, 0},
			{"union", "select s from set_projection_source union select s from set_projection_source", 3, 1, 0},
			{"intersect", "select s from set_projection_source intersect select s from set_projection_source", 3, 1, 0},
			{"minus", "select s from set_projection_source minus select s from set_projection_source where false", 3, 1, 0},
			{"untyped null", "select s from set_projection_source union all select null", 2, 2, 1},
			{"untyped null first", "select null as s union all select s from set_projection_source", 2, 2, 1},
			{"typed null", "select s from set_projection_source union all select cast(null as char)", 3, 2, 1},
			{"text", "select s from set_projection_source union all select cast('3' as char)", 3, 2, 0},
			{"explicit cast", "select cast(s as char) as s from set_projection_source", 3, 1, 0},
			{"distinct explicit cast", "select distinct cast(s as char) as s from set_projection_source", 3, 1, 0},
			{"distinct of union", "select distinct s from (select s from set_projection_source union all select s from set_projection_source) q", 3, 1, 0},
			{"nested", "select s from (select s from set_projection_source union all select s from set_projection_source) q union all select null", 3, 3, 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var selected float64
				var cast uint64
				require.NoError(t, conn.QueryRowContext(ctx, "select s+0,cast(s as unsigned) from ("+tc.query+") q where s is not null limit 1").Scan(&selected, &cast))
				require.EqualValues(t, tc.value, selected)
				require.EqualValues(t, tc.value, cast)
				exec(t, "truncate table set_union_projection")
				exec(t, "insert into set_union_projection select s,s,s from ("+tc.query+") q")
				var rows, matches, nulls int
				require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when d=? and i=? and v='3' then 1 else 0 end),sum(case when d is null and i is null and v is null then 1 else 0 end) from set_union_projection", tc.value, tc.value).Scan(&rows, &matches, &nulls))
				require.Equal(t, []int{tc.rows, tc.rows - tc.nulls, tc.nulls}, []int{rows, matches, nulls})
			})
		}
		exec(t, "create table set_mixed_union(a double,b double)")
		exec(t, "insert into set_mixed_union select a,b from (select s as a,s as b from set_projection_source union all select s,null from set_projection_source) q")
		var mixed, mixedNull int
		require.NoError(t, conn.QueryRowContext(ctx, "select sum(case when a=3 and b=2 then 1 else 0 end),sum(case when a=3 and b is null then 1 else 0 end) from set_mixed_union").Scan(&mixed, &mixedNull))
		require.Equal(t, []int{1, 1}, []int{mixed, mixedNull})

		exec(t, "create table set_invalid_union_source(s set('x','3'))")
		exec(t, "insert into set_invalid_union_source values('3'),('x')")
		exec(t, "create table set_invalid_union_target(n bigint)")
		exec(t, "insert into set_invalid_union_target values(99)")
		_, err := conn.ExecContext(ctx, "insert into set_invalid_union_target select s from (select s from set_invalid_union_source union all select s from set_invalid_union_source) q")
		require.ErrorContains(t, err, "invalid argument cast", "an invalid string must not be treated as a SET bitmap")
		var remaining int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_invalid_union_target where n=99").Scan(&remaining))
		require.Equal(t, 1, remaining)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_invalid_union_target").Scan(&remaining))
		require.Equal(t, 1, remaining, "the failed statement must not insert partial results")

		exec(t, "create table set_nullable_projection(d double)")
		exec(t, "insert into set_nullable_projection select s from (select s from set_projection_source union all select null) q")
		var count, nulls int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(d),sum(case when d is null then 1 else 0 end) from set_nullable_projection").Scan(&count, &d, &nulls))
		require.Equal(t, 2, count)
		require.EqualValues(t, 2, d)
		require.Equal(t, 1, nulls)
		exec(t, "create table set_distinct_projection(d double)")
		exec(t, "insert into set_distinct_projection select s from (select distinct s from set_projection_source) q")
		require.NoError(t, conn.QueryRowContext(ctx, "select d from set_distinct_projection").Scan(&d))
		require.EqualValues(t, 2, d)
		exec(t, "create table set_empty_projection_source(s set('','x'))")
		exec(t, "insert into set_empty_projection_source values(0),(1),(2),(null)")
		var distinctEmpty uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned) from (select distinct s from set_empty_projection_source where cast(s as char)='') q").Scan(&distinctEmpty))
		require.Zero(t, distinctEmpty, "DISTINCT compares display values before recovering the bitmap")
		var orderedBitmap uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned) from (select s from set_empty_projection_source where cast(s as unsigned)=2 order by cast(s as char) limit 1) q").Scan(&orderedBitmap))
		require.EqualValues(t, 2, orderedBitmap, "ordering must preserve the projected SET domain")
		exec(t, "create table set_empty_projection(d bigint)")
		exec(t, "insert into set_empty_projection select s from (select s from set_empty_projection_source union all select null) q")
		var ones, twos, zeroes int
		require.NoError(t, conn.QueryRowContext(ctx, "select sum(case when d=0 then 1 else 0 end),sum(case when d=1 then 1 else 0 end),sum(case when d=2 then 1 else 0 end),sum(case when d is null then 1 else 0 end) from set_empty_projection").Scan(&zeroes, &ones, &twos, &nulls))
		require.Equal(t, []int{1, 1, 1, 2}, []int{zeroes, ones, twos, nulls})
		exec(t, "truncate table set_empty_projection")
		exec(t, "insert into set_empty_projection select s from (select distinct s from set_empty_projection_source) q")
		require.NoError(t, conn.QueryRowContext(ctx, "select sum(case when d=0 then 1 else 0 end),sum(case when d=2 then 1 else 0 end),sum(case when d is null then 1 else 0 end) from set_empty_projection").Scan(&zeroes, &twos, &nulls))
		require.Equal(t, []int{1, 1, 1}, []int{zeroes, twos, nulls})
		exec(t, "truncate table set_empty_projection")
		exec(t, "insert into set_empty_projection select s from (select distinct s from set_empty_projection_source union all select null) q")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when d=0 then 1 else 0 end),sum(case when d=2 then 1 else 0 end),sum(case when d is null then 1 else 0 end) from set_empty_projection").Scan(&count, &zeroes, &twos, &nulls))
		require.Equal(t, []int{4, 1, 1, 2}, []int{count, zeroes, twos, nulls})
		exec(t, "truncate table set_empty_projection")
		var selectedCount int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from (select s from set_empty_projection_source union select null) q").Scan(&selectedCount))
		exec(t, "insert into set_empty_projection select s from (select s from set_empty_projection_source union select null) q")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when d=0 then 1 else 0 end),sum(case when d=2 then 1 else 0 end),sum(case when d is null then 1 else 0 end) from set_empty_projection").Scan(&count, &zeroes, &twos, &nulls))
		require.Equal(t, 3, selectedCount)
		require.Equal(t, []int{selectedCount, 1, 1, 1}, []int{count, zeroes, twos, nulls}, "assignment must not change UNION equality")
		exec(t, "create table set_empty_copy_result(s set('','x'))")
		exec(t, "insert into set_empty_copy_result select s from (select s from set_empty_projection_source union select null) q")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when cast(s as unsigned)=0 then 1 else 0 end),sum(case when cast(s as unsigned)=2 then 1 else 0 end),sum(case when s is null then 1 else 0 end) from set_empty_copy_result").Scan(&count, &zeroes, &twos, &nulls))
		require.Equal(t, []int{selectedCount, 1, 1, 1}, []int{count, zeroes, twos, nulls})
		for _, tc := range []struct {
			name, query string
			want        int
		}{
			{"minus", "select s from set_empty_projection_source minus select null", 2},
			{"intersect", "select s from set_empty_projection_source intersect select null", 1},
			{"nested", "select s from (select s from set_empty_projection_source union select null) q union all select null", 4},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exec(t, "truncate table set_empty_projection")
				require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from ("+tc.query+") q").Scan(&selectedCount))
				exec(t, "insert into set_empty_projection select s from ("+tc.query+") q")
				require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_empty_projection").Scan(&count))
				require.Equal(t, tc.want, selectedCount)
				require.Equal(t, selectedCount, count)
			})
		}
		const nestedEquality = "select s from set_empty_projection_source union all select s from set_empty_projection_source intersect select s from set_empty_projection_source"
		exec(t, "create table set_nested_equality(s varchar(20))")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from ("+nestedEquality+") q").Scan(&selectedCount))
		exec(t, "insert into set_nested_equality select s from ("+nestedEquality+") q")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_nested_equality").Scan(&count))
		require.Equal(t, selectedCount, count, "a nested equality operation must see the original keys")
		exec(t, "create table set_nested_source(a set('','x'),b set('','y'))")
		exec(t, "insert into set_nested_source values(0,1),(1,0),(2,2),(null,null)")
		exec(t, "create table set_nested_target(a varchar(20),b varchar(20))")
		const nestedColumns = "select a,b from set_nested_source union all select a,b from set_nested_source intersect select a,b from set_nested_source"
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from ("+nestedColumns+") q").Scan(&selectedCount))
		exec(t, "insert into set_nested_target select a,b from ("+nestedColumns+") q")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_nested_target").Scan(&count))
		require.Equal(t, selectedCount, count, "multiple projected bitmaps must share the same equality boundary")
	})
	t.Run("grouped SET projection to numeric and string columns", func(t *testing.T) {
		exec(t, "create table set_grouped_source(s set('x','3'))")
		exec(t, "insert into set_grouped_source values('3'),('3'),(null)")
		exec(t, "create table set_grouped_target(n double,v varchar(20))")
		for _, group := range []string{"s", "1"} {
			exec(t, "truncate table set_grouped_target")
			exec(t, "insert into set_grouped_target select s,concat(s,'') from set_grouped_source group by "+group)
			var count, matches, nulls int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when n=2 and v='3' then 1 else 0 end),sum(case when n is null and v is null then 1 else 0 end) from set_grouped_target").Scan(&count, &matches, &nulls))
			require.Equal(t, []int{2, 1, 1}, []int{count, matches, nulls}, group)
		}
		exec(t, "create table set_grouped_copy(s set('x','3'))")
		exec(t, "insert into set_grouped_copy select s from set_grouped_source group by s")
		var copied, copiedValue, copiedNull int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when cast(s as unsigned)=2 then 1 else 0 end),sum(case when s is null then 1 else 0 end) from set_grouped_copy").Scan(&copied, &copiedValue, &copiedNull))
		require.Equal(t, []int{2, 1, 1}, []int{copied, copiedValue, copiedNull})
		exec(t, "create table set_grouped_remap(s set('3','x'))")
		exec(t, "insert into set_grouped_remap select s from set_grouped_source group by s")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when cast(s as unsigned)=1 then 1 else 0 end),sum(case when s is null then 1 else 0 end) from set_grouped_remap").Scan(&copied, &copiedValue, &copiedNull))
		require.Equal(t, []int{2, 1, 1}, []int{copied, copiedValue, copiedNull})
		exec(t, "create table set_grouped_empty(s set('','x'))")
		exec(t, "insert into set_grouped_empty values(0),(1),(2),(null)")
		for _, group := range []string{"s", "1"} {
			exec(t, "truncate table set_grouped_target")
			exec(t, "insert into set_grouped_target(n) select s from set_grouped_empty group by "+group)
			var count, zeroes, twos, nulls int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when n=0 then 1 else 0 end),sum(case when n=2 then 1 else 0 end),sum(case when n is null then 1 else 0 end) from set_grouped_target").Scan(&count, &zeroes, &twos, &nulls))
			require.Equal(t, []int{3, 1, 1, 1}, []int{count, zeroes, twos, nulls}, group)
		}
		exec(t, "create table set_grouped_empty_copy(s set('','x'))")
		exec(t, "insert into set_grouped_empty_copy select s from set_grouped_empty group by s")
		var count, zeroes, twos, nulls int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when cast(s as unsigned)=0 then 1 else 0 end),sum(case when cast(s as unsigned)=2 then 1 else 0 end),sum(case when s is null then 1 else 0 end) from set_grouped_empty_copy").Scan(&count, &zeroes, &twos, &nulls))
		require.Equal(t, []int{3, 1, 1, 1}, []int{count, zeroes, twos, nulls})
		exec(t, "truncate table set_grouped_empty_copy")
		exec(t, "insert into set_grouped_empty_copy select s from (select s from set_grouped_empty group by s) q")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when cast(s as unsigned)=0 then 1 else 0 end),sum(case when cast(s as unsigned)=2 then 1 else 0 end),sum(case when s is null then 1 else 0 end) from set_grouped_empty_copy").Scan(&count, &zeroes, &twos, &nulls))
		require.Equal(t, []int{3, 1, 1, 1}, []int{count, zeroes, twos, nulls})
	})
	t.Run("grouped SET through set operations", func(t *testing.T) {
		exec(t, "create table set_group_union_source(s set('x','3'))")
		exec(t, "insert into set_group_union_source values('3'),('3'),(null)")
		exec(t, "create table set_group_union_target(n double)")
		for _, tc := range []struct {
			name, query                string
			count, bitmap, text, nulls int
		}{
			{"union all null", "select s from (select s from set_group_union_source group by s union all select null) q", 3, 1, 0, 2},
			{"null first", "select s from (select null as s union all select s from set_group_union_source group by s) q", 3, 1, 0, 2},
			{"nested null", "select s from (select s from (select s from set_group_union_source group by s union all select null) q union all select null) r", 4, 1, 0, 3},
			{"union distinct null", "select s from (select s from set_group_union_source group by s union select null) q", 2, 1, 0, 1},
			{"two SET inputs", "select s from (select s from set_group_union_source group by s union all select s from set_group_union_source group by s) q", 4, 0, 2, 2},
			{"grouped and ungrouped SET", "select s from (select s from set_group_union_source group by s union all select s from set_group_union_source) q", 5, 0, 3, 2},
			{"typed null", "select s from (select s from set_group_union_source group by s union all select cast(null as char)) q", 3, 0, 1, 2},
			{"rollup", "select s from set_group_union_source group by s with rollup", 3, 1, 0, 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exec(t, "truncate table set_group_union_target")
				exec(t, "insert into set_group_union_target "+tc.query)
				var count, bitmap, text, nulls int
				require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when n=2 then 1 else 0 end),sum(case when n=3 then 1 else 0 end),sum(case when n is null then 1 else 0 end) from set_group_union_target").Scan(&count, &bitmap, &text, &nulls))
				require.Equal(t, []int{tc.count, tc.bitmap, tc.text, tc.nulls}, []int{count, bitmap, text, nulls})
			})
		}
		exec(t, "create table set_group_union_reordered(s set('3','x'), y year)")
		exec(t, "insert into set_group_union_reordered select s,s from (select s from set_group_union_source group by s union all select null) q")
		var count, mapped, year, nulls int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when cast(s as unsigned)=1 then 1 else 0 end),sum(case when y=2002 then 1 else 0 end),sum(case when s is null and y is null then 1 else 0 end) from set_group_union_reordered").Scan(&count, &mapped, &year, &nulls))
		require.Equal(t, []int{3, 1, 1, 2}, []int{count, mapped, year, nulls})

		exec(t, "create table set_group_union_empty(s set('','x'))")
		exec(t, "insert into set_group_union_empty values(0),(1),(2),(null)")
		exec(t, "truncate table set_group_union_target")
		exec(t, "insert into set_group_union_target select s from (select s from set_group_union_empty group by s union all select null) q")
		var zero, two int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(case when n=0 then 1 else 0 end),sum(case when n=2 then 1 else 0 end),sum(case when n is null then 1 else 0 end) from set_group_union_target").Scan(&count, &zero, &two, &nulls))
		require.Equal(t, []int{4, 1, 1, 2}, []int{count, zero, two, nulls})
	})
	t.Run("set numeric assignments", func(t *testing.T) {
		exec(t, "create table set_numeric_inputs(id int primary key,s set('a','b','c'))")
		exec(t, "insert into set_numeric_inputs values(1,1.9),(2,2.9)")
		exec(t, "insert into set_numeric_inputs select 3,2.9")
		exec(t, "insert into set_numeric_inputs values(1,'a') on duplicate key update s=5.9")
		exec(t, "update set_numeric_inputs set s=3.9 where id=2")
		exec(t, "create table set_numeric_source(id int,n double)")
		exec(t, "insert into set_numeric_source values(4,6.9)")
		exec(t, "insert into set_numeric_inputs select id,n from set_numeric_source")
		_, err := conn.ExecContext(ctx, "update set_numeric_inputs set s=-1.9 where id=4")
		require.Error(t, err)
		exec(t, "insert ignore into set_numeric_inputs values(5,-1.9)")
		rows, err := conn.QueryContext(ctx, "select id,cast(s as unsigned) from set_numeric_inputs order by id")
		require.NoError(t, err)
		defer rows.Close()
		var values [][2]int
		for rows.Next() {
			var pair [2]int
			require.NoError(t, rows.Scan(&pair[0], &pair[1]))
			values = append(values, pair)
		}
		require.NoError(t, rows.Err())
		require.Equal(t, [][2]int{{1, 5}, {2, 3}, {3, 2}, {4, 6}, {5, 7}}, values)
	})
	t.Run("set assignment uses its member domain", func(t *testing.T) {
		exec(t, "create table set_assignment(id int primary key, s set('a','b','c'), s2 set('c','b','a'), key ix_s(s))")
		exec(t, "insert into set_assignment values(1,'a','c')")
		check := func(want string, bits int64) {
			t.Helper()
			var value sql.NullString
			var gotBits sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, "select s,cast(s as unsigned) from set_assignment where id=1").Scan(&value, &gotBits))
			require.Equal(t, sql.NullString{String: want, Valid: true}, value)
			require.Equal(t, sql.NullInt64{Int64: bits, Valid: true}, gotBits)
		}
		exec(t, "insert into set_assignment values(1,'a','c') on duplicate key update s='b,c'")
		check("b,c", 6)
		exec(t, "insert into set_assignment values(1,'a','c') on duplicate key update s=s2")
		check("c", 4)
		exec(t, "insert into set_assignment values(1,'a','c') on duplicate key update s=if(id=1,s2,s2)")
		check("c", 4)
		exec(t, "insert into set_assignment values(1,'a','c') on duplicate key update s=concat(s2,'')")
		check("c", 4)
		exec(t, "insert into set_assignment values(1,'a','c') on duplicate key update s=s2+1")
		check("b", 2)
		exec(t, "insert into set_assignment values(1,'a','c') on duplicate key update s=values(s2)")
		check("c", 4)
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_assignment force index(ix_s) where s='c'").Scan(&count))
		require.Equal(t, 1, count)

		stmt, err := conn.PrepareContext(ctx, "insert into set_assignment values(1,'a','c') on duplicate key update s=?")
		require.NoError(t, err)
		defer stmt.Close()
		_, err = stmt.ExecContext(ctx, "a,c")
		require.NoError(t, err)
		check("a,c", 5)
		_, err = stmt.ExecContext(ctx, int64(2))
		require.NoError(t, err)
		check("b", 2)
		_, err = stmt.ExecContext(ctx, "missing")
		require.Error(t, err)
		check("b", 2)
		_, err = stmt.ExecContext(ctx, nil)
		require.NoError(t, err)
		var isNull bool
		require.NoError(t, conn.QueryRowContext(ctx, "select s is null from set_assignment where id=1").Scan(&isNull))
		require.True(t, isNull)

		insertStmt, err := conn.PrepareContext(ctx, "insert into set_assignment(id,s) values(?,?)")
		require.NoError(t, err)
		defer insertStmt.Close()
		_, err = insertStmt.ExecContext(ctx, 2, 1.9)
		require.NoError(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned) from set_assignment where id=2").Scan(&count))
		require.Equal(t, 1, count)
		_, err = insertStmt.ExecContext(ctx, 3, "a,c")
		require.NoError(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned) from set_assignment where id=3").Scan(&count))
		require.Equal(t, 5, count)
		_, err = insertStmt.ExecContext(ctx, 4, -1.9)
		require.Error(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_assignment where id=4").Scan(&count))
		require.Zero(t, count)
		selectStmt, err := conn.PrepareContext(ctx, "insert into set_assignment(id,s) select ?,?")
		require.NoError(t, err)
		defer selectStmt.Close()
		_, err = selectStmt.ExecContext(ctx, 5, 1.9)
		require.NoError(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned) from set_assignment where id=5").Scan(&count))
		require.Equal(t, 1, count)
		_, err = selectStmt.ExecContext(ctx, 6, "a,c")
		require.NoError(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned) from set_assignment where id=6").Scan(&count))
		require.Equal(t, 5, count)
		_, err = selectStmt.ExecContext(ctx, 7, -1.9)
		require.Error(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_assignment where id=7").Scan(&count))
		require.Zero(t, count)
		derivedStmt, err := conn.PrepareContext(ctx, "insert into set_assignment(id,s) select id,s from (select ? as id, ? as s) q")
		require.NoError(t, err)
		defer derivedStmt.Close()
		_, err = derivedStmt.ExecContext(ctx, 8, 1.9)
		require.NoError(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned) from set_assignment where id=8").Scan(&count))
		require.Equal(t, 1, count)
		_, err = derivedStmt.ExecContext(ctx, 9, "a,c")
		require.NoError(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned) from set_assignment where id=9").Scan(&count))
		require.Equal(t, 5, count)
		emptyStmt, err := conn.PrepareContext(ctx, "insert into set_assignment(id,s) select ?,? where false")
		require.NoError(t, err)
		defer emptyStmt.Close()
		_, err = emptyStmt.ExecContext(ctx, 10, "missing")
		require.NoError(t, err, "an assignment must not fail if the SELECT produces no rows")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_assignment where id=10").Scan(&count))
		require.Zero(t, count)
		exec(t, "create table set_param_expression(id int primary key,s set('a','1.9'))")
		for id, expression := range []string{"concat(?, '')", "cast(? as char)"} {
			func() {
				stmt, err := conn.PrepareContext(ctx, "insert into set_param_expression select ?,"+expression)
				require.NoError(t, err)
				defer stmt.Close()
				_, err = stmt.ExecContext(ctx, id+1, 1.9)
				require.NoError(t, err)
			}()
		}
		rows, err := conn.QueryContext(ctx, "select cast(s as unsigned) from set_param_expression order by id")
		require.NoError(t, err)
		defer rows.Close()
		seen := 0
		for rows.Next() {
			require.NoError(t, rows.Scan(&count))
			require.Equal(t, 2, count, "explicit text expressions use the label")
			seen++
		}
		require.NoError(t, rows.Err())
		require.Equal(t, 2, seen)
		updateStmt, err := conn.PrepareContext(ctx, "update set_assignment set s=? where id=2")
		require.NoError(t, err)
		defer updateStmt.Close()
		_, err = updateStmt.ExecContext(ctx, 5.9)
		require.NoError(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned) from set_assignment where id=2").Scan(&count))
		require.Equal(t, 5, count)
		_, err = updateStmt.ExecContext(ctx, -1.9)
		require.Error(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned) from set_assignment where id=2").Scan(&count))
		require.Equal(t, 5, count)
	})
	t.Run("prepared special assignment preserves projected nulls", func(t *testing.T) {
		exec(t, "create table special_outer_source(id int primary key)")
		exec(t, "insert into special_outer_source values(1),(2)")
		exec(t, "create table special_outer_target(id int primary key,s set('a','1.9'),e enum('a','1.9'))")
		for _, query := range []struct {
			name, sql   string
			numericWant int64
		}{
			{"outer join", "insert into special_outer_target select l.id,r.v,r.v from special_outer_source l left join (select ? as v) r on l.id=1", 1},
			{"union null", "insert into special_outer_target select id,v,v from (select 1 as id,? as v union all select 2,null) q", 1},
			{"union typed null", "insert into special_outer_target select id,v,v from (select 1 as id,? as v union all select 2,cast(null as char)) q", 2},
		} {
			t.Run(query.name, func(t *testing.T) {
				stmt, err := conn.PrepareContext(ctx, query.sql)
				require.NoError(t, err)
				defer stmt.Close()
				prepared := stmt
				for _, tc := range []struct {
					name  string
					value any
					want  sql.NullInt64
				}{
					{"numeric", 1.9, sql.NullInt64{Int64: query.numericWant, Valid: true}},
					{"text", "1.9", sql.NullInt64{Int64: 2, Valid: true}},
					{"null", nil, sql.NullInt64{}},
				} {
					t.Run(tc.name, func(t *testing.T) {
						exec(t, "truncate table special_outer_target")
						_, err := prepared.ExecContext(ctx, tc.value)
						require.NoError(t, err)
						var s, e sql.NullInt64
						require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned),e+0 from special_outer_target where id=1").Scan(&s, &e))
						require.Equal(t, []sql.NullInt64{tc.want, tc.want}, []sql.NullInt64{s, e})
						require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned),e+0 from special_outer_target where id=2").Scan(&s, &e))
						require.Equal(t, []sql.NullInt64{{}, {}}, []sql.NullInt64{s, e})
					})
				}
			})
		}
		exec(t, "truncate table special_outer_target")
		stmt, err := conn.PrepareContext(ctx, "insert into special_outer_target select 1,cast(? as char),cast(? as char)")
		require.NoError(t, err)
		defer stmt.Close()
		_, err = stmt.ExecContext(ctx, 1.9, 1.9)
		require.NoError(t, err)
		var s, e int64
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(s as unsigned),e+0 from special_outer_target where id=1").Scan(&s, &e))
		require.Equal(t, []int64{2, 2}, []int64{s, e}, "an explicit string cast retains string semantics")
	})
	t.Run("set empty member assignment", func(t *testing.T) {
		exec(t, "create table set_empty_assignment(id int primary key, a set('','x'), same_set set('','x'), reordered_set set('x',''))")
		exec(t, "insert into set_empty_assignment values(1,1,0,2)")
		exec(t, "insert into set_empty_assignment values(1,1,0,2) on duplicate key update same_set=a,reordered_set=a")
		var same, reordered int64
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(same_set as unsigned),cast(reordered_set as unsigned) from set_empty_assignment").Scan(&same, &reordered))
		require.Equal(t, []int64{1, 2}, []int64{same, reordered})
		exec(t, "update set_empty_assignment set a=3 where id=1")
		exec(t, "update set_empty_assignment set same_set=a,reordered_set=a where id=1")
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(same_set as unsigned),cast(reordered_set as unsigned) from set_empty_assignment").Scan(&same, &reordered))
		require.Equal(t, []int64{3, 3}, []int64{same, reordered})
		exec(t, "insert into set_empty_assignment values(2,1,0,0)")
		exec(t, "create table set_empty_copy(id int primary key,a set('','x'),b set('x',''))")
		exec(t, "insert into set_empty_copy select id,a,a from set_empty_assignment")
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(a as unsigned),cast(b as unsigned) from set_empty_copy where id=2").Scan(&same, &reordered))
		require.Equal(t, []int64{1, 2}, []int64{same, reordered})
		exec(t, "insert into set_empty_copy select id+2,a,a from (select id,a from set_empty_assignment where id=2) q")
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(a as unsigned),cast(b as unsigned) from set_empty_copy where id=4").Scan(&same, &reordered))
		require.Equal(t, []int64{1, 2}, []int64{same, reordered})
		exec(t, "insert into set_empty_copy select 5,concat(a,''),concat(a,'') from set_empty_assignment where id=2")
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(a as unsigned),cast(b as unsigned) from set_empty_copy where id=5").Scan(&same, &reordered))
		require.Equal(t, []int64{0, 0}, []int64{same, reordered})
	})
	t.Run("set numeric member assignment", func(t *testing.T) {
		exec(t, "create table set_numeric_member(id int primary key,dst set('a','b','c'),src set('5','a'))")
		exec(t, "insert into set_numeric_member values(1,'b','5,a')")
		_, err := conn.ExecContext(ctx, "insert into set_numeric_member values(1,'a','a') on duplicate key update dst=src")
		require.Error(t, err, "an unmatched member named 5 is not a numeric bitmap")
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(dst as unsigned) from set_numeric_member where id=1").Scan(&count))
		require.Equal(t, 2, count)
		exec(t, "create table set_numeric_copy(dst set('a','b','c'))")
		exec(t, "insert ignore into set_numeric_copy select src from set_numeric_member")
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(dst as unsigned) from set_numeric_copy").Scan(&count))
		require.Equal(t, 1, count)
	})
	t.Run("set assignment failure rolls back index", func(t *testing.T) {
		exec(t, "create table set_invalid_domain(id int primary key, dst set('a','b'), src set('a','missing'), key ix_dst(dst))")
		exec(t, "insert into set_invalid_domain values(1,'b','a'),(2,'b','missing')")
		_, err := conn.ExecContext(ctx, "insert into set_invalid_domain values(1,'a','a'),(2,'a','a') on duplicate key update dst=src")
		require.Error(t, err)
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from set_invalid_domain force index(ix_dst) where dst='b'").Scan(&count))
		require.Equal(t, 2, count, "the failing assignment must roll back both rows and their index entries")
	})
	conversionCases := []struct {
		name, domain, expr, label string
		ordinal                   int
	}{
		{"same", "enum('3','a','b')", "cast_value_to_index('3,a,b',concat('b',''))", "b", 3},
		{"reordered", "enum('b','a','3')", "cast_value_to_index('3,a,b',concat('b',''))", "b", 1},
		{"framed", "enum('2','a,b')", "cast_value_to_index('2#1:23:a,b',concat('a,','b'),1)", "a,b", 2},
		{"binary", "enum('a','A') collate utf8mb4_bin", "cast_value_to_index('A,a','a',0,2)", "a", 1},
	}
	t.Run("conversion result through write projections", func(t *testing.T) {
		for _, tc := range conversionCases {
			for _, path := range []string{"ctas", "direct", "derived"} {
				t.Run(tc.name+"/"+path, func(t *testing.T) {
					table := "projection_" + tc.name + "_" + path
					switch path {
					case "ctas":
						exec(t, "create table "+table+"(id int primary key,e "+tc.domain+" default ("+tc.expr+")) as select 1 as id")
						exec(t, "insert into "+table+"(id) values(2)")
					case "direct":
						mk(t, table, tc.domain)
						exec(t, "insert into "+table+" select 1,"+tc.expr)
					case "derived":
						mk(t, table, tc.domain)
						exec(t, "insert into "+table+" select 1,value from (select "+tc.expr+" as value) q")
					}
					want := witness{1, tc.label, fmt.Sprintf("%X", tc.label), tc.ordinal}
					rows := []witness{want}
					if path == "ctas" {
						want.id = 2
						rows = append(rows, want)
					}
					require.Equal(t, rows, read(t, table))
				})
			}
		}
		t.Run("explicit string conversion", func(t *testing.T) {
			var scalar string
			require.NoError(t, conn.QueryRowContext(ctx, "select cast_value_to_index('3,a,b',concat('b',''))").Scan(&scalar))
			require.Equal(t, "3", scalar)
			mk(t, "projection_as_text", "enum('3','a','b')")
			exec(t, "insert into projection_as_text select 1,cast(cast_value_to_index('3,a,b',concat('b','')) as char)")
			require.Equal(t, []witness{{1, "3", "33", 1}}, read(t, "projection_as_text"))
		})
		t.Run("replace and update", func(t *testing.T) {
			mk(t, "projection_replace", "enum('b','a','3')")
			exec(t, "replace into projection_replace select 1,cast_value_to_index('3,a,b',concat('b',''))")
			require.Equal(t, []witness{{1, "b", "62", 1}}, read(t, "projection_replace"))
			exec(t, "update projection_replace set e='3' where id=1")
			exec(t, "update projection_replace set e=cast_value_to_index('3,a,b',concat('b','')) where id=1")
			require.Equal(t, []witness{{1, "b", "62", 1}}, read(t, "projection_replace"))
		})
		t.Run("source values remain row dependent", func(t *testing.T) {
			exec(t, "create table projection_source(id int primary key,v varchar(8))")
			exec(t, "insert into projection_source values (1,'b'),(2,'a'),(3,null)")
			mk(t, "projection_variable", "enum('3','a','b')")
			exec(t, "insert into projection_variable select id,cast_value_to_index('3,a,b',v) from projection_source")
			require.Equal(t, []witness{{1, "b", "62", 3}, {2, "a", "61", 2}}, read(t, "projection_variable where e is not null"))
			var isNull bool
			require.NoError(t, conn.QueryRowContext(ctx, "select e is null from projection_variable where id=3").Scan(&isNull))
			require.True(t, isNull)
		})
		t.Run("null and not-null target", func(t *testing.T) {
			expr := "cast_value_to_index('3,a,b',cast(null as char))"
			mk(t, "projection_nullable", "enum('3','a','b')")
			exec(t, "insert into projection_nullable select 1,"+expr)
			var null bool
			require.NoError(t, conn.QueryRowContext(ctx, "select e is null from projection_nullable").Scan(&null))
			require.True(t, null)
			mk(t, "projection_required", "enum('3','a','b') not null")
			_, err := conn.ExecContext(ctx, "insert into projection_required select 1,"+expr)
			require.Error(t, err)
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from projection_required").Scan(&count))
			require.Zero(t, count)
		})
		t.Run("outer join preserves null extension", func(t *testing.T) {
			selectSQL := "select l.id,r.e from (select 1 as id union all select 2 as id) l " +
				"left join (select 1 as id,cast_value_to_index('3,a,b',concat('b','')) as e) r on l.id=r.id"
			mk(t, "projection_outer", "enum('3','a','b')")
			exec(t, "insert into projection_outer "+selectSQL)
			var matched, nulls int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from projection_outer where id=1 and e='b' and e+0=3").Scan(&matched))
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from projection_outer where id=2 and e is null").Scan(&nulls))
			require.Equal(t, []int{1, 1}, []int{matched, nulls})
			mk(t, "projection_outer_required", "enum('3','a','b') not null")
			_, err := conn.ExecContext(ctx, "insert into projection_outer_required "+selectSQL)
			require.Error(t, err)
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from projection_outer_required").Scan(&matched))
			require.Zero(t, matched)
		})
		t.Run("invalid source emits one warning", func(t *testing.T) {
			mk(t, "projection_invalid", "enum('b','a','3')")
			exec(t, "insert ignore into projection_invalid select 1,cast_value_to_index('3,a,b',concat('invalid',''))")
			require.Len(t, warnings(t), 1)
			require.Equal(t, []witness{{1, "", "", 0}}, read(t, "projection_invalid"))
		})
	})
	t.Run("conversion result retains its assignment domain", func(t *testing.T) {
		for _, tc := range conversionCases {
			t.Run(tc.name, func(t *testing.T) {
				exec(t, "create table converted_"+tc.name+"(id int primary key,e "+tc.domain+" default ("+tc.expr+"))")
				exec(t, "insert into converted_"+tc.name+"(id) values(1)")
				var label string
				var ordinal int
				require.NoError(t, conn.QueryRowContext(ctx, "select cast(e as char),e+0 from converted_"+tc.name).Scan(&label, &ordinal))
				require.Equal(t, tc.label, label)
				require.Equal(t, tc.ordinal, ordinal)
			})
		}
		for _, tc := range conversionCases {
			copy := "converted_" + tc.name + "_copy"
			want := []witness{{1, tc.label, fmt.Sprintf("%X", tc.label), tc.ordinal}}
			exec(t, "create table "+copy+" like converted_"+tc.name)
			exec(t, "alter table "+copy+" algorithm=copy, add column extra int")
			exec(t, "insert into "+copy+"(id) values(1)")
			require.Equal(t, want, read(t, copy))
			exec(t, "truncate table "+copy)
			exec(t, "insert into "+copy+"(id) values(1)")
			require.Equal(t, want, read(t, copy))
		}

		exec(t, "create table converted_invalid(id int primary key,e enum('b','a','3') default (cast_value_to_index('3,a,b',concat('invalid',''))))")
		exec(t, "insert ignore into converted_invalid(id) values(1)")
		require.Len(t, warnings(t), 1, "one evaluated invalid conversion produces one warning")
		require.Equal(t, []witness{{1, "", "", 0}}, read(t, "converted_invalid"))
	})
	t.Run("case insensitive lookup unchanged", func(t *testing.T) {
		mk(t, "ci_dst", "enum('a','Other') character set utf8mb4 collate utf8mb4_general_ci")
		exec(t, "insert into ci_dst values(1,'A'),(2,'oThEr')")
		assert.Equal(t, []witness{{1, "a", "61", 1}, {2, "Other", "4F74686572", 2}}, read(t, "ci_dst"))
	})
	t.Run("table default and new default", func(t *testing.T) {
		exec(t, "create table inherited_bin(id int primary key,e enum('a','A')) collate=utf8mb4_bin")
		exec(t, "insert into inherited_bin values(1,'A'),(2,'a')")
		assert.Equal(t, want, read(t, "inherited_bin"))
		mk(t, "default_enum", "enum('A','a')")
		exec(t, "insert into default_enum values(1,'A'),(2,'a')")
		assert.Equal(t, seeds, read(t, "default_enum"))

		// The table initially has no ENUM: its default must be persisted as
		// table metadata, rather than inferred from an existing ENUM column.
		exec(t, "create table inherited_ci(id int primary key) collate=utf8mb4_general_ci")
		exec(t, "alter table inherited_ci add column e enum('Alpha','Other')")
		exec(t, "insert into inherited_ci values(1,'alpha')")
		require.Equal(t, []witness{{1, "Alpha", "416C706861", 1}}, read(t, "inherited_ci"))
		exec(t, "create table inherited_ci_like like inherited_ci")
		exec(t, "alter table inherited_ci_like add column extra enum('Alpha','Other')")
		exec(t, "insert into inherited_ci_like values(1,'alpha','other')")
		var ordinal int
		require.NoError(t, conn.QueryRowContext(ctx, "select extra+0 from inherited_ci_like where id=1").Scan(&ordinal))
		require.Equal(t, 2, ordinal)
	})
	t.Run("configured server default", func(t *testing.T) {
		var original string
		require.NoError(t, conn.QueryRowContext(ctx, "select @@global.collation_server").Scan(&original))
		require.Equal(t, "utf8mb4_bin", original)
		exec(t, "set global collation_server = 'utf8mb4_general_ci'")
		defer func() {
			_, err := conn.ExecContext(ctx, "set global collation_server = 'utf8mb4_bin'")
			assert.NoError(t, err)
		}()
		mk(t, "server_default_ci", "enum('Alpha','Other')")
		exec(t, "insert into server_default_ci values(1,'alpha')")
		require.Equal(t, []witness{{1, "Alpha", "416C706861", 1}}, read(t, "server_default_ci"))
		exec(t, "create table charset_default(id int primary key, e enum('A','a') character set utf8mb4) collate=utf8mb4_general_ci")
		exec(t, "insert into charset_default values(1,'A'),(2,'a')")
		require.Equal(t, seeds, read(t, "charset_default"))
		exec(t, "create table table_charset_default(id int primary key, e enum('A','a')) default charset=utf8mb4")
		exec(t, "insert into table_charset_default values(1,'A'),(2,'a')")
		require.Equal(t, seeds, read(t, "table_charset_default"))
		exec(t, "create table table_utf8_default(id int primary key) default charset=utf8")
		exec(t, "create table table_utf8_like like table_utf8_default")
		for _, table := range []string{"table_utf8_default", "table_utf8_like"} {
			exec(t, "alter table "+table+" add column e enum('A','a')")
			exec(t, "insert into "+table+" values(1,'A'),(2,'a')")
			require.Equal(t, seeds, read(t, table))
		}
		exec(t, "create table column_utf8_default(id int primary key, e enum('A','a') character set utf8) collate=utf8mb4_general_ci")
		exec(t, "insert into column_utf8_default values(1,'A'),(2,'a')")
		require.Equal(t, seeds, read(t, "column_utf8_default"))
	})
	t.Run("empty server default", func(t *testing.T) {
		exec(t, "set global collation_server = ''")
		defer func() {
			_, err := conn.ExecContext(ctx, "set global collation_server = 'utf8mb4_bin'")
			assert.NoError(t, err)
		}()
		exec(t, "create table empty_server_default(id int primary key)")
		exec(t, "alter table empty_server_default add column e enum('A','a')")
		exec(t, "insert into empty_server_default values(1,'A'),(2,'a')")
		require.Equal(t, seeds, read(t, "empty_server_default"))
	})
	t.Run("checkpoint DDL keeps table default", func(t *testing.T) {
		exec(t, "create table checkpoint_default(id int primary key) collate=utf8mb4_general_ci")
		var extra []byte
		require.NoError(t, conn.QueryRowContext(ctx, "select extra_info from mo_catalog.mo_tables where reldatabase='enum_validation_32824' and relname='checkpoint_default'").Scan(&extra))
		ddl := checkpointtool.RenderCreateTableDDLFromSchema(&checkpointtool.TableSchema{
			TableName: "checkpoint_restored", ExtraInfo: string(extra),
			Columns: []checkpointtool.TableColumn{{Name: "id", SQLType: "INT", Position: 1}},
		})
		require.Contains(t, ddl, "COLLATE utf8mb4_general_ci")
		exec(t, ddl)
		exec(t, "alter table checkpoint_restored add e enum('Alpha','Other')")
		exec(t, "insert into checkpoint_restored values(1,'alpha')")
		require.Equal(t, []witness{{1, "Alpha", "416C706861", 1}}, read(t, "checkpoint_restored"))
	})
	t.Run("alter copy", func(t *testing.T) {
		mk(t, "alter_dst", src)
		exec(t, "insert into alter_dst select id,e from seed")
		exec(t, "alter table alter_dst algorithm=copy,add column ext int default 1")
		assert.Equal(t, seeds, read(t, "alter_dst"), "unrelated ALTER COPY must preserve exact ordinals")
		exec(t, "alter table alter_dst algorithm=copy,modify column e "+dst)
		assert.Equal(t, want, read(t, "alter_dst"), "changed domain maps by binary label, not source ordinal")
	})
	t.Run("alter modify validates the effective collation", func(t *testing.T) {
		for _, typ := range []string{"set", "enum"} {
			t.Run(typ, func(t *testing.T) {
				table := "modify_binary_" + typ
				domain := typ + "('a','A') collate utf8mb4_bin"
				exec(t, "create table "+table+"(id int primary key, v "+domain+")")
				exec(t, "insert into "+table+" values (1,'a'),(2,'A')")
				exec(t, "alter table "+table+" modify column v "+domain+" comment 'updated'")
				var first, second string
				require.NoError(t, conn.QueryRowContext(ctx, "select group_concat(cast(v as char) order by id), group_concat(cast(v as unsigned) order by id) from "+table).Scan(&first, &second))
				require.Equal(t, "a,A", first)
				require.Equal(t, "1,2", second)
				_, err := conn.ExecContext(ctx, "alter table "+table+" modify column v "+typ+"('a','A') collate utf8mb4_general_ci")
				require.Error(t, err, "case-insensitive duplicate members must still be rejected")
				require.NoError(t, conn.QueryRowContext(ctx, "select group_concat(cast(v as char) order by id) from "+table).Scan(&first))
				require.Equal(t, "a,A", first, "failed ALTER must leave data unchanged")
				exec(t, "create table "+table+"_text(id int primary key, v varchar(8))")
				exec(t, "insert into "+table+"_text values (1,'a'),(2,'A')")
				exec(t, "alter table "+table+"_text modify column v "+domain)
				require.NoError(t, conn.QueryRowContext(ctx, "select group_concat(cast(v as char) order by id) from "+table+"_text").Scan(&first))
				require.Equal(t, "a,A", first)
			})
		}
	})
	t.Run("restart and catalog reopen", func(t *testing.T) {
		mk(t, "before_restart", dst)
		exec(t, "insert into before_restart select id,e from seed")
		require.Equal(t, want, read(t, "before_restart"))
		exec(t, "create table reopen_ci(id int primary key) collate=utf8mb4_general_ci")
		exec(t, "alter table reopen_ci add column e enum('Alpha','Other')")

		variants := func(name string) []string { return []string{name, name + "_replayed", name + "_copy"} }
		unsupported := []struct{ name, options, fragment, wantErr string }{
			{"unsupported_collation", "collate=utf8mb4_0900_ai_ci", "COLLATE `utf8mb4_0900_ai_ci`", "ENUM/SET collation utf8mb4_0900_ai_ci"},
			{"unsupported_charset", "default charset=latin1", "CHARACTER SET `latin1`", "ENUM/SET CHARACTER SET latin1"},
		}
		for _, tc := range unsupported {
			exec(t, "create table "+tc.name+"(id int primary key) "+tc.options)
			var name, ddl string
			require.NoError(t, conn.QueryRowContext(ctx, "show create table "+tc.name).Scan(&name, &ddl))
			require.Contains(t, ddl, tc.fragment)
			exec(t, strings.Replace(ddl, "CREATE TABLE `"+tc.name+"`", "CREATE TABLE `"+tc.name+"_replayed`", 1))
			exec(t, "create table "+tc.name+"_copy like "+tc.name)
			for _, table := range variants(tc.name) {
				_, err := conn.ExecContext(ctx, "alter table "+table+" add e enum('a')")
				require.ErrorContains(t, err, tc.wantErr, table+" must reject an unsupported inherited ENUM default")
				exec(t, "alter table "+table+" add e enum('A','a') collate utf8mb4_bin")
			}
		}

		closeConnect()
		start := time.Now()
		require.NoError(t, cluster.Close(), "close embedded cluster")
		t.Logf("closed embedded cluster in %s", time.Since(start))
		start = time.Now()
		require.NoError(t, cluster.Start(), "restart embedded cluster")
		t.Logf("restarted embedded cluster in %s", time.Since(start))
		connect(t)
		exec(t, "use enum_validation_32824")
		for _, tc := range unsupported {
			for _, table := range variants(tc.name) {
				_, err := conn.ExecContext(ctx, "alter table "+table+" add another enum('a')")
				require.ErrorContains(t, err, tc.wantErr, table+" must retain its unsupported default after restart")
			}
		}
		exec(t, "alter table reopen_ci add column after_restart enum('Alpha','Other')")
		exec(t, "insert into reopen_ci(id,e,after_restart) values(2,'alpha','other')")
		var ordinal int
		require.NoError(t, conn.QueryRowContext(ctx, "select after_restart+0 from reopen_ci where id=2").Scan(&ordinal))
		require.Equal(t, 2, ordinal, "ALTER after reopen must use the stored table default")
		assert.Equal(t, seeds, read(t, "seed"), "source label/type catalog reopens")
		mk(t, "reopen_dst", dst)
		exec(t, "insert into reopen_dst select id,e from seed")
		assert.Equal(t, want, read(t, "reopen_dst"), "reopened source labels remap into a new binary destination")
		// The preexisting destination's persisted metadata must also guide write lookup.
		exec(t, "insert into before_restart values(3,'A'),(4,'a')")
		assert.Equal(t, []witness{{1, "A", "41", 2}, {2, "a", "61", 1}, {3, "A", "41", 2}, {4, "a", "61", 1}}, read(t, "before_restart"))
	})
}
