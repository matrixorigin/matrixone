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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestPrefixInRowDependentScalarSQL(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
		defer cancel()
		_, err = db.ExecContext(ctx, "create database prefix_row_scalar")
		require.NoError(t, err)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			_, err := db.ExecContext(cleanupCtx, "drop database prefix_row_scalar")
			if err != nil {
				t.Errorf("drop prefix_row_scalar: %v", err)
			}
		}()
		for _, statement := range []string{
			"create table prefix_row_scalar.t(id int primary key, k varchar(64), p varchar(64))",
			"insert into prefix_row_scalar.t values (1,'abc','a'),(2,'abc',NULL),(3,'az','z'),(4,'zz','z')",
			"create table prefix_row_scalar.persisted(id int primary key, k varchar(64), p varchar(64))",
			"insert into prefix_row_scalar.persisted values (1,'a0','c'),(2,'bingo','b'),(3,'z0','x')",
			"select mo_ctl('dn','flush','prefix_row_scalar.persisted')",
		} {
			_, err := db.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		t.Run("prepared_lists", func(t *testing.T) {
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()

			trueValue := sql.NullBool{Bool: true, Valid: true}
			falseValue := sql.NullBool{Valid: true}
			for _, tc := range []struct {
				name, candidate string
				wantZ, wantNull []sql.NullBool
			}{
				{"row", "p", []sql.NullBool{trueValue, {}, falseValue, trueValue}, []sql.NullBool{trueValue, {}, {}, trueValue}},
				{"constant", "''z''", []sql.NullBool{falseValue, falseValue, falseValue, trueValue}, []sql.NullBool{{}, {}, {}, trueValue}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					query := fmt.Sprintf("select id,prefix_in(k,(%s,?)),prefix_in(k,(?,%s)) from prefix_row_scalar.t order by id", tc.candidate, tc.candidate)
					_, err := conn.ExecContext(ctx, "prepare prefix_row_stmt from '"+query+"'")
					require.NoError(t, err)
					defer func() {
						cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
						defer cancel()
						_, err := conn.ExecContext(cleanupCtx, "deallocate prepare prefix_row_stmt")
						if err != nil {
							t.Errorf("deallocate prepared statement: %v", err)
						}
					}()
					for _, binding := range []struct {
						value string
						want  []sql.NullBool
					}{
						{"'z'", tc.wantZ},
						{"'a'", []sql.NullBool{trueValue, trueValue, trueValue, trueValue}},
						{"NULL", tc.wantNull},
						{"'z'", tc.wantZ},
					} {
						_, err := conn.ExecContext(ctx, "set @prefix_param = "+binding.value)
						require.NoError(t, err)
						func() {
							rows, err := conn.QueryContext(ctx, "execute prefix_row_stmt using @prefix_param,@prefix_param")
							require.NoError(t, err)
							defer rows.Close()
							var gotForward, gotReverse []sql.NullBool
							for rows.Next() {
								var id int
								var forward, reverse sql.NullBool
								require.NoError(t, rows.Scan(&id, &forward, &reverse))
								gotForward = append(gotForward, forward)
								gotReverse = append(gotReverse, reverse)
							}
							require.NoError(t, rows.Err())
							require.Equal(t, binding.want, gotForward, binding.value)
							require.Equal(t, binding.want, gotReverse, binding.value)
						}()
					}
				})
			}
		})
		t.Run("row_string_storage_types", func(t *testing.T) {
			for _, statement := range []string{
				"create table prefix_row_scalar.typed(id int primary key,k varchar(64),p_text text,p_char char(8),p_blob blob,p_binary binary(2),p_short varchar(4),k_short varchar(4))",
				"insert into prefix_row_scalar.typed values (1,'abc','a','a','a',unhex('6100'),'a','abc'),(2,unhex('006162'),NULL,NULL,unhex('0061'),unhex('0061'),NULL,unhex('006162'))",
			} {
				_, err := db.ExecContext(ctx, statement)
				require.NoError(t, err, statement)
			}
			rows, err := db.QueryContext(ctx, "select id,prefix_in(k,(p_text,'never')),prefix_in(k,(p_char,'never')),prefix_in(k,(p_blob,'never')),prefix_in(k,(p_binary,'never')),prefix_in(k,(p_short,'never')),prefix_in(k_short,(p_short,'never')) from prefix_row_scalar.typed order by id")
			require.NoError(t, err)
			defer rows.Close()
			var got [][]sql.NullBool
			for rows.Next() {
				var id int
				var text, char, blob, binary, short, shortLHS sql.NullBool
				require.NoError(t, rows.Scan(&id, &text, &char, &blob, &binary, &short, &shortLHS))
				got = append(got, []sql.NullBool{text, char, blob, binary, short, shortLHS})
			}
			require.NoError(t, rows.Err())
			trueValue := sql.NullBool{Bool: true, Valid: true}
			falseValue := sql.NullBool{Valid: true}
			require.Equal(t, [][]sql.NullBool{
				{trueValue, trueValue, trueValue, falseValue, trueValue, trueValue},
				{{}, {}, trueValue, trueValue, {}, {}},
			}, got)

			// COM_STMT binds binary values through a different path than SQL
			// PREPARE. In particular an empty value is distinct from NULL.
			stmt, err := db.PrepareContext(ctx, "select prefix_in(k,(?,'never')),prefix_in(k,(p_text,?)) from prefix_row_scalar.typed where id=2")
			require.NoError(t, err)
			defer stmt.Close()
			for _, tc := range []struct {
				value      any
				fixed, row sql.NullBool
			}{
				{[]byte{0, 'a'}, trueValue, trueValue},
				{[]byte{0xff}, falseValue, sql.NullBool{}},
				{nil, sql.NullBool{}, sql.NullBool{}},
				{[]byte{}, trueValue, trueValue},
			} {
				var fixed, row sql.NullBool
				require.NoError(t, stmt.QueryRowContext(ctx, tc.value, tc.value).Scan(&fixed, &row))
				require.Equal(t, tc.fixed, fixed, "%v", tc.value)
				require.Equal(t, tc.row, row, "%v", tc.value)
			}
		})
		t.Run("prepared_persisted_filter", func(t *testing.T) {
			stmt, err := db.PrepareContext(ctx, "select id from prefix_row_scalar.persisted where prefix_in(k,(?,'b')) is null order by id")
			require.NoError(t, err)
			defer stmt.Close()
			for _, tc := range []struct {
				value any
				want  []int
			}{
				{nil, []int{1, 3}},
				{"a", []int{}},
				{nil, []int{1, 3}},
			} {
				func() {
					rows, err := stmt.QueryContext(ctx, tc.value)
					require.NoError(t, err)
					defer rows.Close()
					ids := make([]int, 0)
					for rows.Next() {
						var id int
						require.NoError(t, rows.Scan(&id))
						ids = append(ids, id)
					}
					require.NoError(t, rows.Err())
					require.Equal(t, tc.want, ids, "%v", tc.value)
				}()
			}
		})
		t.Run("prepared_index_candidates", func(t *testing.T) {
			_, err := db.ExecContext(ctx, "create table prefix_row_scalar.idx(id int primary key, v varchar(32), key iv(v))")
			require.NoError(t, err)
			_, err = db.ExecContext(ctx, "insert into prefix_row_scalar.idx values (1,'a'),(2,'b'),(3,'c')")
			require.NoError(t, err)
			stmt, err := db.PrepareContext(ctx, "select id from prefix_row_scalar.idx where v in (?,?) order by id")
			require.NoError(t, err)
			defer stmt.Close()
			for _, tc := range []struct {
				a, b any
				want []int
			}{
				{a: "a", b: "c", want: []int{1, 3}},
				{a: nil, b: "b", want: []int{2}},
				{a: "c", b: "a", want: []int{1, 3}},
			} {
				func() {
					rows, err := stmt.QueryContext(ctx, tc.a, tc.b)
					require.NoError(t, err)
					defer rows.Close()
					var ids []int
					for rows.Next() {
						var id int
						require.NoError(t, rows.Scan(&id))
						ids = append(ids, id)
					}
					require.NoError(t, rows.Err())
					require.Equal(t, tc.want, ids)
				}()
			}
		})
		t.Run("constant_null_candidates", func(t *testing.T) {
			for _, tc := range []struct {
				expr string
				want sql.NullBool
			}{
				{expr: "prefix_in('abc',(NULL,'a'))", want: sql.NullBool{Bool: true, Valid: true}},
				{expr: "prefix_in('abc',('a',NULL))", want: sql.NullBool{Bool: true, Valid: true}},
				{expr: "prefix_in('abc',(NULL,'z'))"},
				{expr: "prefix_in('abc',('z',NULL))"},
				{expr: "not prefix_in('abc',('z',NULL))"},
				{expr: "prefix_in('abc',(NULL,NULL))"},
				{expr: "prefix_in('abc',(NULL,''))", want: sql.NullBool{Bool: true, Valid: true}},
				{expr: "prefix_in(NULL,('a',NULL))"},
				{expr: "prefix_in(cast(char(0) as varchar),(NULL,char(0)))", want: sql.NullBool{Bool: true, Valid: true}},
				{expr: "prefix_in('abc',(1,'z'))", want: sql.NullBool{Valid: true}},
				{expr: "prefix_in('123',(1,'z'))", want: sql.NullBool{Bool: true, Valid: true}},
			} {
				var got sql.NullBool
				require.NoError(t, db.QueryRowContext(ctx, "select "+tc.expr).Scan(&got), tc.expr)
				require.Equal(t, tc.want, got, tc.expr)
			}
		})
		t.Run("row_list_numeric_literals", func(t *testing.T) {
			for _, tc := range []struct {
				expr string
				want sql.NullBool
			}{
				{expr: "prefix_in('123',(p,1))", want: sql.NullBool{Bool: true, Valid: true}},
				{expr: "prefix_in('123',(1,p))", want: sql.NullBool{Bool: true, Valid: true}},
				{expr: "prefix_in('abc',(p,1))", want: sql.NullBool{Valid: true}},
				{expr: "prefix_in('-123',(p,-1))", want: sql.NullBool{Bool: true, Valid: true}},
				{expr: "prefix_in('123',(p,abs(-1)))", want: sql.NullBool{Bool: true, Valid: true}},
				{expr: "prefix_in('abc',(p,cast(NULL as signed)))"},
				{expr: "prefix_in('abc',(p,1,NULL))"},
			} {
				var got sql.NullBool
				require.NoError(t, db.QueryRowContext(ctx, "select "+tc.expr+" from prefix_row_scalar.t where id=3").Scan(&got), tc.expr)
				require.Equal(t, tc.want, got, tc.expr)
			}
		})
		rows, err := db.QueryContext(ctx, "select id,prefix_in(k,p),k like concat(p,'%') from prefix_row_scalar.t order by id")
		require.NoError(t, err)
		defer rows.Close()
		got := make(map[int]sql.NullBool)
		like := make(map[int]sql.NullBool)
		for rows.Next() {
			var id int
			var value, reference sql.NullBool
			require.NoError(t, rows.Scan(&id, &value, &reference))
			got[id] = value
			like[id] = reference
		}
		require.NoError(t, rows.Err())
		want := map[int]sql.NullBool{
			1: {Bool: true, Valid: true},
			2: {},
			3: {Bool: false, Valid: true},
			4: {Bool: true, Valid: true},
		}
		t.Logf("prefix_in(k,p): %#v", got)
		t.Logf("k LIKE concat(p,'%%'): %#v", like)
		require.Equal(t, want, like, "independent per-row LIKE oracle")
		require.Equal(t, want, got, "prefix_in must use the current row's scalar RHS")

		listRows, err := db.QueryContext(ctx, "select id,prefix_in(k,(p,'never')),prefix_in(k,('never',p)) from prefix_row_scalar.t order by id")
		require.NoError(t, err)
		defer listRows.Close()
		gotForward := make(map[int]sql.NullBool)
		gotReversed := make(map[int]sql.NullBool)
		for listRows.Next() {
			var id int
			var forward, reversed sql.NullBool
			require.NoError(t, listRows.Scan(&id, &forward, &reversed))
			gotForward[id] = forward
			gotReversed[id] = reversed
		}
		require.NoError(t, listRows.Err())
		require.Equal(t, want, gotForward, "row-dependent list must not reuse the first row")
		require.Equal(t, want, gotReversed, "list order must not change row-dependent semantics")

		queryIDs := func(query string) []int {
			t.Helper()
			rows, err := db.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			ids := make([]int, 0)
			for rows.Next() {
				var id int
				require.NoError(t, rows.Scan(&id))
				ids = append(ids, id)
			}
			require.NoError(t, rows.Err())
			return ids
		}
		for _, tc := range []struct {
			name  string
			query string
			want  []int
		}{
			// Both pairs of column extrema do not match, but the middle row does.
			{name: "persisted_scalar", query: "select id from prefix_row_scalar.persisted where prefix_in(k,p) order by id", want: []int{2}},
			{name: "persisted_list", query: "select id from prefix_row_scalar.persisted where prefix_in(k,(p,'never')) order by id", want: []int{2}},
			{name: "persisted_list_not", query: "select id from prefix_row_scalar.persisted where not prefix_in(k,(p,'never')) order by id", want: []int{1, 3}},
			{name: "persisted_row_list_is_null", query: "select id from prefix_row_scalar.persisted where prefix_in(k,(p,NULL)) is null order by id", want: []int{1, 3}},
			{name: "persisted_like_oracle", query: "select id from prefix_row_scalar.persisted where k like concat(p,'%') order by id", want: []int{2}},
			{name: "persisted_nullable_list", query: "select id from prefix_row_scalar.persisted where prefix_in(k,('b',NULL)) order by id", want: []int{2}},
			{name: "persisted_nullable_list_is_null", query: "select id from prefix_row_scalar.persisted where prefix_in(k,('b',NULL)) is null order by id", want: []int{1, 3}},
			{name: "persisted_nullable_list_not", query: "select id from prefix_row_scalar.persisted where not prefix_in(k,('b',NULL)) order by id", want: []int{}},
			{name: "where", query: "select id from prefix_row_scalar.t where prefix_in(k,p) order by id", want: []int{1, 4}},
			{name: "where_not", query: "select id from prefix_row_scalar.t where not prefix_in(k,p) order by id", want: []int{3}},
			{name: "is_null", query: "select id from prefix_row_scalar.t where prefix_in(k,p) is null order by id", want: []int{2}},
			{name: "correlated_rebind", query: "select a.id from prefix_row_scalar.t a where exists (select 1 from prefix_row_scalar.t b where b.id=a.id and prefix_in(a.k,b.p)) order by a.id", want: []int{1, 4}},
			{name: "row_list_where", query: "select id from prefix_row_scalar.t where prefix_in(k,(p,'never')) order by id", want: []int{1, 4}},
			{name: "row_list_where_not", query: "select id from prefix_row_scalar.t where not prefix_in(k,(p,'never')) order by id", want: []int{3}},
			{name: "row_list_is_null", query: "select id from prefix_row_scalar.t where prefix_in(k,(p,'never')) is null order by id", want: []int{2}},
			{name: "row_list_correlated_rebind", query: "select a.id from prefix_row_scalar.t a where exists (select 1 from prefix_row_scalar.t b where b.id=a.id and prefix_in(a.k,(b.p,'never'))) order by a.id", want: []int{1, 4}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				require.Equal(t, tc.want, queryIDs(tc.query))
			})
		}
	})
}
