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
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func runMinusAllFilterFixture(t testing.TB, fn func(*sql.DB, context.Context)) {
	t.Helper()
	runSQLIntegration(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?interpolateParams=false", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer func() { require.NoError(t, db.Close()) }()
		db.SetMaxOpenConns(1)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		_, err = db.ExecContext(ctx, "create database minus_all_filter")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database minus_all_filter")
		_, err = db.ExecContext(ctx, "use minus_all_filter")
		require.NoError(t, err)
		fn(db, ctx)
	})
}

func minusAllFilterQueries(t testing.TB, db *sql.DB, ctx context.Context, n int) (target, control string) {
	t.Helper()
	left, right := fmt.Sprintf("l_%d", n), fmt.Sprintf("r_%d", n)
	for _, table := range []string{left, right} {
		_, err := db.ExecContext(ctx, "create table "+table+" (k int not null, c char(32) not null)")
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, fmt.Sprintf("insert into %s select g.result,g.result from generate_series(1,%d) g", table, n))
		require.NoError(t, err)
	}
	pred := fmt.Sprintf("k<=%d", n/2)
	return fmt.Sprintf("select k,c from (select k,c from %s minus all select k,c from %s) q where %s", left, right, pred),
		fmt.Sprintf("select k,c from (select k,c from %s where %s minus all select k,c from %s where %s) q", left, pred, right, pred)
}

type minusAllFilterRow struct {
	k sql.NullInt64
	c sql.NullString
}

func readMinusAllFilterResult(t testing.TB, rows *sql.Rows) (map[minusAllFilterRow]int, []string) {
	t.Helper()
	defer rows.Close()
	cols, err := rows.ColumnTypes()
	require.NoError(t, err)
	require.Len(t, cols, 2)
	metadata := make([]string, 0, len(cols))
	for _, col := range cols {
		nullable, hasNullable := col.Nullable()
		length, hasLength := col.Length()
		metadata = append(metadata, fmt.Sprintf("%s/%s/%t/%t/%d/%t", col.Name(), col.DatabaseTypeName(), nullable, hasNullable, length, hasLength))
	}
	bag := make(map[minusAllFilterRow]int)
	for rows.Next() {
		var row minusAllFilterRow
		require.NoError(t, rows.Scan(&row.k, &row.c))
		bag[row]++
	}
	require.NoError(t, rows.Err())
	return bag, metadata
}

func TestIssue34217MinusAllIntegerFilter(t *testing.T) {
	runMinusAllFilterFixture(t, func(db *sql.DB, ctx context.Context) {
		runIssue34217MinusAllIntegerFilter(t, db, ctx)
	})
}

func runIssue34217MinusAllIntegerFilter(t *testing.T, db *sql.DB, ctx context.Context) {
	query := func(t *testing.T, statement string) (map[minusAllFilterRow]int, []string) {
		t.Helper()
		rows, err := db.QueryContext(ctx, statement)
		require.NoError(t, err)
		return readMinusAllFilterResult(t, rows)
	}
	for _, n := range []int{8192, 16384} {
		target, control := minusAllFilterQueries(t, db, ctx, n)
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			wantBag, wantColumns := query(t, control)
			gotBag, gotColumns := query(t, target)
			require.Empty(t, wantBag)
			require.Equal(t, wantBag, gotBag)
			require.Equal(t, wantColumns, gotColumns)

			for _, statement := range []string{control, target} {
				physical, err := testutils.QueryText(ctx, db, "explain phyplan analyze "+statement)
				require.NoError(t, err)
				physical = strings.ToLower(physical)
				// The two Merge operators feed the single subtraction owner
				// directly. TableScan input rows are not the set input count.
				require.Regexp(t, fmt.Sprintf(`── minus all\b[^\n]*\binrows:%d\b`, n), physical)
				arms := regexp.MustCompile(`── merge\b[^\n]*\boutrows:(\d+)`).FindAllStringSubmatch(physical, -1)
				require.Len(t, arms, 2, physical)
				for _, arm := range arms {
					require.Equal(t, strconv.Itoa(n/2), arm[1], physical)
				}
			}
		})
	}

	exec := func(statement string) {
		t.Helper()
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	exec("create table l(k int, c char(32))")
	exec("create table r(k int, c char(32))")
	exec("insert into l values (1,'a'),(1,'a'),(1,'a'),(2,null),(2,null),(null,'n'),(null,'n'),(3,'b')")
	exec("insert into r values (1,'a'),(2,null),(null,'n')")
	set := "select k,c from (select k,c from l minus all select k,c from r) q"
	control := "select k,c from (select k,c from l where k<=2 minus all select k,c from r where k<=2) q"
	want := map[minusAllFilterRow]int{
		{k: sql.NullInt64{Int64: 1, Valid: true}, c: sql.NullString{String: "a", Valid: true}}: 2,
		{k: sql.NullInt64{Int64: 2, Valid: true}}:                                              1,
	}
	bag, columns := query(t, control)
	require.Equal(t, want, bag)
	bag, actualColumns := query(t, set+" where k<=2")
	require.Equal(t, want, bag)
	require.Equal(t, columns, actualColumns)

	stmt, err := db.PrepareContext(ctx, set+" where k<=?")
	require.NoError(t, err)
	defer stmt.Close()
	for _, bound := range []struct {
		argument any
		literal  string
	}{{int64(2), "2"}, {nil, "null"}, {"1", "1"}, {int64(2), "2"}} {
		wantBag, _ := query(t, set+" where k<="+bound.literal)
		rows, err := stmt.QueryContext(ctx, bound.argument)
		require.NoError(t, err)
		gotBag, gotColumns := readMinusAllFilterResult(t, rows)
		require.Equal(t, wantBag, gotBag)
		require.Equal(t, columns, gotColumns)
	}

	exec("create table chars(v char(8))")
	exec("create table strings(v varchar(8))")
	exec("insert into chars values ('a')")
	exec("insert into strings values ('a '),('a ')")
	hexQuery := "select count(*) from (select v from strings minus all select v from chars) d where hex(v)='6120'"
	var count int
	require.NoError(t, db.QueryRowContext(ctx, hexQuery).Scan(&count))
	require.Equal(t, 1, count)

	exec("create table wide(k bigint, c char(32))")
	exec("insert into wide select k,c from r")
	for _, predicate := range []string{
		hexQuery,
		set + " where k+1<=3",
		set + " where k<=2 and length(c)<2",
		"select k,c from (select k,c from l minus all select k,c from wide) q where k<=2",
		"select k,c from (select k,c from (select k,c from l limit 4) x minus all select k,c from r) q where k<=2",
	} {
		// Each negative must keep its filter on the output side of the set
		// boundary. Computation on a key or an arm may have diagnostics.
		physical, err := testutils.QueryText(ctx, db, "explain phyplan analyze "+predicate)
		require.NoError(t, err, predicate)
		physical = strings.ToLower(physical)
		filter := strings.Index(physical, "── filter")
		minus := strings.Index(physical, "── minus all")
		require.True(t, filter >= 0 && filter < minus, predicate+"\n"+physical)
	}

	// A warning from an arm still belongs to the statement even when its
	// row fails the outer predicate. Early filtering would erase it.
	exec("set session sql_mode=''")
	exec("create table warning_left(k int, c char(32), v varchar(32))")
	exec("create table warning_right(k int, c char(32), v varchar(32))")
	exec("insert into warning_left values (1,'a','42'),(3,'b','malformed')")
	exec("insert into warning_right values (3,'b','0')")
	warningQuery := "select count(*) from (select k,c,cast(v as signed) v from warning_left minus all select k,c,cast(v as signed) v from warning_right) q where k<=2"
	require.NoError(t, db.QueryRowContext(ctx, warningQuery).Scan(&count))
	require.Equal(t, 1, count)
	var level, message string
	var code int
	require.NoError(t, db.QueryRowContext(ctx, "show warnings").Scan(&level, &code, &message))
	require.Equal(t, "Warning", level)
	require.Equal(t, 1292, code)
	require.Contains(t, message, "'malformed'")
}

func TestIssue34217MinusAllPreservesProjectionErrors(t *testing.T) {
	runMinusAllFilterFixture(t, func(db *sql.DB, ctx context.Context) {
		runIssue34217MinusAllPreservesProjectionErrors(t, db, ctx)
	})
}

func runIssue34217MinusAllPreservesProjectionErrors(t *testing.T, db *sql.DB, ctx context.Context) {
	for _, statement := range []string{
		"create table projection_left(k int, c char(32), v int)",
		"create table projection_right(k int, c char(32), v int)",
		"insert into projection_left values (1,'a',10),(3,'b',1000)",
		"insert into projection_right values (2,'c',20),(4,'d',1001)",
	} {
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	for _, tc := range []struct {
		name, left, right, value string
	}{
		{"double_left", "cast(v as double(4,1))", "cast(20 as double(4,1))", "1000"},
		{"float_right", "cast(10 as float(4,1))", "cast(v as float(4,1))", "1001"},
		{"nested_right", "cast(10 as double)", "cast(cast(v as double(4,1)) as double)", "1001"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			statement := fmt.Sprintf("select k,c,x from (select k,c,%s as x from projection_left minus all select k,c,%s as x from projection_right) q where k<=2", tc.left, tc.right)
			var k int
			var c string
			var x float64
			err := db.QueryRowContext(ctx, statement).Scan(&k, &c, &x)
			var sqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &sqlErr)
			require.Equal(t, moerr.ER_DATA_OUT_OF_RANGE, sqlErr.Number)
			require.Contains(t, sqlErr.Message, "data type float, value '"+tc.value+"'")
		})
	}
}

func BenchmarkMinusAllIntegerFilter(b *testing.B) {
	runMinusAllFilterFixture(b, func(db *sql.DB, ctx context.Context) {
		runMinusAllIntegerFilter(b, db, ctx)
	})
}

func runMinusAllIntegerFilter(b *testing.B, db *sql.DB, ctx context.Context) {
	for _, n := range []int{8192, 16384} {
		target, _ := minusAllFilterQueries(b, db, ctx, n)
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			run := func() {
				rows, err := db.QueryContext(ctx, target)
				if err != nil {
					b.Fatal(err)
				}
				defer func() {
					if err := rows.Close(); err != nil {
						b.Fatal(err)
					}
				}()
				if rows.Next() {
					b.Fatal("unexpected nonempty MINUS ALL result")
				}
				if err := rows.Err(); err != nil {
					b.Fatal(err)
				}
			}
			for range 5 {
				run()
			}
			b.ResetTimer()
			for range b.N {
				run()
			}
		})
	}
}
