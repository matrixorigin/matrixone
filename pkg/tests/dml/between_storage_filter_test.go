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

package dml

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestBetweenColumnBoundDoesNotPruneQualifyingRows(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		db, schema := openBranchTestDatabase(t, cluster)
		db.SetMaxOpenConns(1)
		table := fmt.Sprintf("%s.r", schema)
		exec := func(query string) {
			t.Helper()
			execSQLDB(t, ctx, db, query)
		}

		exec("create table " + table + " (lo varchar(8) collate utf8mb4_general_ci)")
		exec("insert into " + table + " values ('a')")
		exec("select mo_ctl('dn','flush','" + table + "')")
		for _, hint := range []string{"blockFilter=2", "blockFilter=1"} {
			exec("set optimizer_hints='" + hint + "'")
			var count int
			err := db.QueryRowContext(ctx, "select count(*) from "+table+" where 'b' between lo and cast('z' as binary(1))").Scan(&count)
			require.NoError(t, err)
			require.Equal(t, 1, count, hint)
		}

		// The ordinary column-subject range remains eligible for storage pruning.
		exec("set optimizer_hints='blockFilter=1'")
		var count int
		err := db.QueryRowContext(ctx, "select count(*) from "+table+" where lo between 'a' and 'z'").Scan(&count)
		require.NoError(t, err)
		require.Equal(t, 1, count)

		// A Unicode key can be either bound without being the range subject.
		weighted := schema + ".weighted"
		exec("create table " + weighted + " (k varchar(8) collate utf8mb4_unicode_ci primary key, mark int default 0, unique key uk(k))")
		exec("insert into " + weighted + " (k) values ('a'),('b'),('y')")
		exec("select mo_ctl('dn','flush','" + weighted + "')")
		const lower = "'b' between k and cast('z' as binary(1))"
		const upper = "'b' between cast('a' as binary(1)) and k"
		keys := "select k from " + weighted + " where "
		require.Equal(t, [][]string{{"a"}, {"b"}}, queryStringRows(t, ctx, db, keys+lower+" order by k"))
		require.Equal(t, [][]string{{"b"}, {"y"}}, queryStringRows(t, ctx, db, keys+upper+" order by k"))
		exec("update " + weighted + " set mark=1 where " + lower)
		require.Equal(t, [][]string{{"a", "1"}, {"b", "1"}, {"y", "0"}},
			queryStringRows(t, ctx, db, "select k,mark from "+weighted+" order by k"))
	})
}
