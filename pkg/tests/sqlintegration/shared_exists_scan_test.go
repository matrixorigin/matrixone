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

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestSharedExistsScan(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		require.NoError(t, testutils.WaitSystemBootstrap(ctx, db))
		defer cleanupSQLIntegration(t, cn, "drop database if exists shared_exists_scan")
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		exec("create database shared_exists_scan")
		exec("use shared_exists_scan")
		exec("create table f(k bigint, l int, v int, x int, y int, primary key(k,l))")
		// Five rows per key. The first two agree, the third has a different
		// value and UNKNOWN predicate, the fourth a NULL value. Some groups
		// straddle 8192-row blocks, including the first nonzero winning key.
		// Flush disjoint ranges. A parallel load in one statement may create
		// overlapping objects, for which only the ordinary plan is valid.
		const chunk = 81920
		for i := range 8 {
			exec(fmt.Sprintf(`insert into f select result div 5, result%%5,
    case result%%5 when 2 then -1 when 3 then null else 7 end,
    case when result%%5=2 then null when result%%5<2 and (result div 5)%%1638=0 then 1 else 0 end,0
    from generate_series(%d,%d) g`, i*chunk, (i+1)*chunk-1))
			exec("select mo_ctl('dn','flush','shared_exists_scan.f')")
		}
		exec("analyze table f(k,l,v,x,y)")
		const q = `select a.k,a.v from f a where a.x>a.y
    and exists (select 1 from f b where b.k=a.k and b.v<>a.v)
    and not exists (select 1 from f b where b.k=a.k and b.v<>a.v and b.x>b.y)`
		explain := func(sql string) string {
			t.Helper()
			rows, err := conn.QueryContext(ctx, sql)
			require.NoError(t, err)
			defer rows.Close()
			var result strings.Builder
			for rows.Next() {
				var line string
				require.NoError(t, rows.Scan(&line))
				result.WriteString(line)
			}
			require.NoError(t, rows.Err())
			return result.String()
		}
		firstKey := 0
		check := func(rows *sql.Rows, err error) {
			t.Helper()
			require.NoError(t, err)
			defer rows.Close()
			var got [][2]int
			for rows.Next() {
				var kv [2]int
				require.NoError(t, rows.Scan(&kv[0], &kv[1]))
				got = append(got, kv)
			}
			require.NoError(t, rows.Err())
			var want [][2]int
			for k := firstKey; k < 131072; k += 1638 {
				want = append(want, [2]int{k, 7}, [2]int{k, 7})
			}
			require.Equal(t, want, got)
		}
		require.Contains(t, explain("explain verbose "+q), "Shared witness")
		const physical = "explain phyplan analyze " + q
		for _, dop := range []int{1, 10} {
			exec(fmt.Sprintf("set max_dop=%d", dop))
			require.Contains(t, explain(physical), "WitnessInputRows")
			require.Contains(t, explain("explain analyze "+q), "inputRows=655360")
			check(conn.QueryContext(ctx, q+" order by 1,2"))
			exec("set optimizer_hints='sharedWitness=1'")
			require.NotContains(t, explain(physical), "WitnessInputRows")
			check(conn.QueryContext(ctx, q+" order by 1,2"))
			exec("set optimizer_hints=''")
		}
		stmt, err := conn.PrepareContext(ctx, q+" order by 1,2")
		require.NoError(t, err)
		defer stmt.Close()
		check(stmt.QueryContext(ctx))
		check(stmt.QueryContext(ctx))
		exec("begin")
		exec("insert into f values (0,5,8,1,0)")
		require.NotContains(t, explain(physical), "WitnessInputRows")
		firstKey = 1638
		check(stmt.QueryContext(ctx))
		exec("rollback")
		firstKey = 0
		check(stmt.QueryContext(ctx))
	})
}
