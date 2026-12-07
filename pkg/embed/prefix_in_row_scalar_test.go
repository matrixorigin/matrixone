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
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
		defer cancel()
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			_, err := db.ExecContext(cleanupCtx, "drop database if exists prefix_row_scalar")
			if err != nil {
				t.Errorf("drop prefix_row_scalar: %v", err)
			}
		}()
		for _, statement := range []string{
			"create database prefix_row_scalar",
			"create table prefix_row_scalar.t(id int primary key, k varchar(64), p varchar(64))",
			"insert into prefix_row_scalar.t values (1,'abc','a'),(2,'abc',NULL),(3,'az','z'),(4,'zz','z')",
			"create table prefix_row_scalar.persisted(id int primary key, k varchar(64), p varchar(64))",
			"insert into prefix_row_scalar.persisted values (1,'a0','c'),(2,'bingo','b'),(3,'z0','x')",
			"select mo_ctl('dn','flush','prefix_row_scalar.persisted')",
			"create table prefix_row_scalar.mixed(id int primary key, k varchar(64), p text, b varbinary(64))",
			"insert into prefix_row_scalar.mixed values (1,'abc','z','a'),(2,'abc',NULL,'z'),(3,'abc','z','z')",
		} {
			_, err := db.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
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

		// Prepared parameters are TEXT-typed at bind time. Exercise rebinding,
		// including NULL, alongside a row-dependent candidate.
		for _, expr := range []string{"prefix_in(k,(p,?))", "prefix_in(k,(?,p))"} {
			stmt, err := db.PrepareContext(ctx, "select id,"+expr+" from prefix_row_scalar.t order by id")
			require.NoError(t, err, expr)
			defer stmt.Close()
			for _, tc := range []struct {
				param any
				want  map[int]sql.NullBool
			}{
				{param: "never", want: want},
				{param: nil, want: map[int]sql.NullBool{1: {Bool: true, Valid: true}, 2: {}, 3: {}, 4: {Bool: true, Valid: true}}},
				{param: "a", want: map[int]sql.NullBool{1: {Bool: true, Valid: true}, 2: {Bool: true, Valid: true}, 3: {Bool: true, Valid: true}, 4: {Bool: true, Valid: true}}},
			} {
				rows, err := stmt.QueryContext(ctx, tc.param)
				require.NoError(t, err, expr)
				defer rows.Close()
				got := make(map[int]sql.NullBool)
				for rows.Next() {
					var id int
					var value sql.NullBool
					require.NoError(t, rows.Scan(&id, &value))
					got[id] = value
				}
				require.NoError(t, rows.Err())
				require.Equal(t, tc.want, got, "expression %s, parameter %v", expr, tc.param)
			}
		}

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
			{name: "mixed_string_types", query: "select id from prefix_row_scalar.mixed where prefix_in(k,(p,b)) order by id", want: []int{1}},
			{name: "persisted_scalar", query: "select id from prefix_row_scalar.persisted where prefix_in(k,p) order by id", want: []int{2}},
			{name: "persisted_list", query: "select id from prefix_row_scalar.persisted where prefix_in(k,(p,'never')) order by id", want: []int{2}},
			{name: "persisted_like_oracle", query: "select id from prefix_row_scalar.persisted where k like concat(p,'%') order by id", want: []int{2}},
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
