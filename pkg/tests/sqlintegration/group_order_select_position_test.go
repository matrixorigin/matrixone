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

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestGroupOrderSelectPositionSQL(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		_, err = db.ExecContext(ctx, "create database issue_34733_34734_34736")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists issue_34733_34734_34736")
		for _, statement := range []string{
			"create table issue_34733_34734_34736.c(a int, b int)",
			"insert into issue_34733_34734_34736.c values (1,10),(1,10),(2,10),(2,10)",
			"create table issue_34733_34734_34736.t(a int)",
			"insert into issue_34733_34734_34736.t values (1),(2)",
		} {
			_, err = db.ExecContext(ctx, statement)
			require.NoError(t, err)
		}

		connect := func(t *testing.T, permissive bool) *sql.Conn {
			t.Helper()
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })
			_, err = conn.ExecContext(ctx, "use issue_34733_34734_34736")
			require.NoError(t, err)
			if permissive {
				_, err = conn.ExecContext(ctx, "set session sql_mode=trim(both ',' from replace(concat(',',@@session.sql_mode,','),',ONLY_FULL_GROUP_BY,',','))")
				require.NoError(t, err)
			}
			return conn
		}
		query := func(t *testing.T, conn *sql.Conn, statement string) [][]string {
			t.Helper()
			qctx, qcancel := context.WithTimeout(ctx, 20*time.Second)
			defer qcancel()
			rows, err := conn.QueryContext(qctx, statement)
			require.NoError(t, err)
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(t, err)
			var got [][]string
			for rows.Next() {
				values := make([]sql.RawBytes, len(cols))
				dest := make([]any, len(cols))
				for i := range values {
					dest[i] = &values[i]
				}
				require.NoError(t, rows.Scan(dest...))
				row := make([]string, len(cols))
				for i, value := range values {
					if value == nil {
						row[i] = "NULL"
					} else {
						row[i] = string(value)
					}
				}
				got = append(got, row)
			}
			require.NoError(t, rows.Err())
			return got
		}
		requireOrdinalError := func(t *testing.T, conn *sql.Conn, statement string) {
			t.Helper()
			var value any
			err := conn.QueryRowContext(ctx, statement).Scan(&value)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.EqualValues(t, 1149, mysqlErr.Number)
			require.Contains(t, mysqlErr.Message, "ORDER BY position 2 is not in select list")
		}

		t.Run("34733 permissive unary plus", func(t *testing.T) {
			require.Equal(t, [][]string{{"1"}, {"2"}}, query(t, connect(t, true),
				"select a from c group by +1 order by a"))
		})
		t.Run("34733 prepared unary plus", func(t *testing.T) {
			conn := connect(t, true)
			_, err := conn.ExecContext(ctx, "prepare p from 'select a from c group by +1 order by a'")
			require.NoError(t, err)
			defer conn.ExecContext(context.Background(), "deallocate prepare p")
			require.Equal(t, [][]string{{"1"}, {"2"}}, query(t, conn, "execute p"))
		})
		t.Run("34733 strict unary plus", func(t *testing.T) {
			require.Equal(t, [][]string{{"1"}, {"2"}}, query(t, connect(t, false),
				"select a from c group by +1 order by a"))
		})
		t.Run("34733 ordinal and constant controls", func(t *testing.T) {
			conn := connect(t, true)
			for _, tc := range []struct {
				group string
				want  [][]string
			}{
				{group: "1", want: [][]string{{"1"}, {"2"}}},
				{group: "(1)", want: [][]string{{"1"}, {"2"}}},
				{group: "1+0", want: [][]string{{"1"}}},
				{group: "null", want: [][]string{{"1"}}},
				{group: "1.0", want: [][]string{{"1"}}},
				{group: "-1", want: [][]string{{"1"}}},
			} {
				require.Equal(t, tc.want, query(t, conn,
					"select a from c group by "+tc.group+" order by a"), tc.group)
			}
		})

		t.Run("34733 rollup hidden order slot", func(t *testing.T) {
			conn := connect(t, false)
			for _, ordinal := range []string{"2", "+2", "(+2)"} {
				var value any
				err := conn.QueryRowContext(ctx,
					"select count(*) from c group by "+ordinal+" with rollup order by b+1").Scan(&value)
				require.ErrorContains(t, err, "GROUP BY position 2 is not in select list", ordinal)
			}
			require.Equal(t, [][]string{{"1", "2"}, {"2", "2"}, {"NULL", "4"}}, query(t, conn,
				"select a,count(*) from c group by +1 with rollup order by sum(b)+1,1"))
		})
		t.Run("34733 rollup window unary plus", func(t *testing.T) {
			conn := connect(t, false)
			const prefix = "select row_number() over (order by a) as rn,a as x,count(*) from c group by x,"
			const suffix = " with rollup order by x,rn"
			want := query(t, conn, prefix+"a"+suffix)
			// x and a are independent grouping items, so ROLLUP also emits
			// one subtotal per x in addition to the detail and grand-total rows.
			require.Len(t, want, 5)
			for _, ordinal := range []string{"2", "+2", "(+2)"} {
				require.Equal(t, want, query(t, conn, prefix+ordinal+suffix), ordinal)
			}
		})

		t.Run("34734 permissive duplicate alias", func(t *testing.T) {
			require.Equal(t, [][]string{{"1", "10", "2"}, {"2", "10", "2"}}, query(t, connect(t, true),
				"select a+0 as k,b+0 as k,count(*) as cnt from c group by k order by 1"))
		})
		t.Run("34734 prepared duplicate alias", func(t *testing.T) {
			conn := connect(t, true)
			_, err := conn.ExecContext(ctx, "prepare p from 'select a+0 as k,b+0 as k,count(*) as cnt from c group by k order by 1'")
			require.NoError(t, err)
			defer conn.ExecContext(context.Background(), "deallocate prepare p")
			require.Equal(t, [][]string{{"1", "10", "2"}, {"2", "10", "2"}}, query(t, conn, "execute p"))
		})
		t.Run("34734 parenthesized duplicate alias", func(t *testing.T) {
			require.Equal(t, [][]string{{"1", "10", "2"}, {"2", "10", "2"}}, query(t, connect(t, true),
				"select a+0 as k,b+0 as k,count(*) as cnt from c group by (k) order by 1"))
		})
		t.Run("34734 prepared parenthesized duplicate alias", func(t *testing.T) {
			conn := connect(t, true)
			_, err := conn.ExecContext(ctx, "prepare p from 'select a+0 as k,b+0 as k,count(*) as cnt from c group by (k) order by 1'")
			require.NoError(t, err)
			defer conn.ExecContext(context.Background(), "deallocate prepare p")
			require.Equal(t, [][]string{{"1", "10", "2"}, {"2", "10", "2"}}, query(t, conn, "execute p"))
		})
		t.Run("34734 parenthesized constant alias", func(t *testing.T) {
			conn := connect(t, true)
			require.Equal(t, [][]string{{"99", "4"}}, query(t, conn,
				"select +99 as k,count(*) from c group by k"))
			require.Equal(t, [][]string{{"99", "4"}}, query(t, conn,
				"select +99 as k,count(*) from c group by (k)"))
		})
		t.Run("34734 prepared parenthesized constant alias", func(t *testing.T) {
			conn := connect(t, true)
			_, err := conn.ExecContext(ctx, "prepare p from 'select +99 as k,count(*) from c group by (k)'")
			require.NoError(t, err)
			defer conn.ExecContext(context.Background(), "deallocate prepare p")
			require.Equal(t, [][]string{{"99", "4"}}, query(t, conn, "execute p"))
		})
		t.Run("34734 explicit and positional controls", func(t *testing.T) {
			conn := connect(t, true)
			for _, tc := range []struct {
				group string
				want  [][]string
			}{
				{group: "a+0", want: [][]string{{"1", "10", "2"}, {"2", "10", "2"}}},
				{group: "1", want: [][]string{{"1", "10", "2"}, {"2", "10", "2"}}},
				{group: "b+0", want: [][]string{{"1", "10", "4"}}},
				{group: "2", want: [][]string{{"1", "10", "4"}}},
			} {
				require.Equal(t, tc.want, query(t, conn,
					"select a+0 as k,b+0 as k,count(*) as cnt from c group by "+tc.group+" order by 1"), tc.group)
			}
		})
		t.Run("34734 precedence constant and strict controls", func(t *testing.T) {
			conn := connect(t, true)
			require.Equal(t, [][]string{{"1", "4"}}, query(t, conn,
				"select a+0 as b,count(*) from c group by b order by 1"))
			require.Equal(t, [][]string{{"1", "4"}}, query(t, conn,
				"select a+0 as b,count(*) from c group by (b) order by 1"))
			require.Equal(t, [][]string{{"1", "4"}}, query(t, conn,
				"select 1 as k,count(*) from c group by k"))
			require.Equal(t, [][]string{{"1", "10", "10", "4"}}, query(t, conn,
				"select a+0 as k,b+0 as k,b as k,count(*) from c group by k"))
			require.Equal(t, [][]string{{"1", "99", "4"}}, query(t, conn,
				"select a as k,+99 as k,count(*) from c group by k"))
			require.Equal(t, [][]string{{"1", "99", "4"}}, query(t, conn,
				"select a as k,+99 as k,count(*) from c group by (k)"))
			var first, second, third any
			err := connect(t, false).QueryRowContext(ctx,
				"select a+0 as k,b+0 as k,count(*) from c group by k").Scan(&first, &second, &third)
			require.ErrorContains(t, err, "GROUP BY")
		})

		t.Run("34736 hidden slot", func(t *testing.T) {
			requireOrdinalError(t, connect(t, false), "select a from t order by a+1 asc,2 desc")
		})
		t.Run("34736 qualified hidden slot", func(t *testing.T) {
			requireOrdinalError(t, connect(t, false), "select a from t order by t.a+1 asc,2 desc")
		})
		t.Run("union all ordinals exclude hidden sort keys", func(t *testing.T) {
			conn := connect(t, false)
			const stmt = "select 1 as a union all select 2 order by a*0,"
			requireOrdinalError(t, conn, stmt+"2 desc")
			require.Equal(t, [][]string{{"2"}, {"1"}}, query(t, conn, stmt+"1 desc"))
		})
		t.Run("34736 ordinal controls", func(t *testing.T) {
			conn := connect(t, false)
			requireOrdinalError(t, conn, "select a from t order by 2,a+1")
			var value any
			err := conn.QueryRowContext(ctx, "select a from t order by a+1,3").Scan(&value)
			require.ErrorContains(t, err, "ORDER BY position 3 is not in select list")
			requireOrdinalError(t, conn, "select distinct a from t order by a,2")
			require.Equal(t, [][]string{{"1", "2"}, {"2", "3"}}, query(t, conn,
				"select a,a+1 as _sort from t order by a+1 asc,2 desc"))
			require.Equal(t, [][]string{{"2", "2"}, {"1", "1"}}, query(t, conn,
				"select a,a as a2 from t order by a*0,2 desc"))
		})
	})
}
