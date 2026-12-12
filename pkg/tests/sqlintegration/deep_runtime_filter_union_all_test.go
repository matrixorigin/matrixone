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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

// In every branch of a nested UNION ALL, the join with picked filters the
// creator scan below the join with person. Each scan must output only the rows
// its own branch picked, and the result must equal both the expected rows and
// the result computed without runtime filters.
func TestDeepRuntimeFilterRunsUnderUnionAll(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		// The hints are session variables: keep one connection.
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const (
			schema   = "deep_runtime_filter_union_all"
			messages = 20000
			persons  = 1000
		)
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		for _, statement := range []string{
			"drop database if exists " + schema,
			"create database " + schema,
			"use " + schema,
			"create table creator(mid bigint primary key, pid bigint not null)",
			"create table person(id bigint primary key)",
			"create table picked(branch int, mid bigint, primary key(branch, mid))",
			fmt.Sprintf("insert into creator select result, result %% %d + 1 from generate_series(1,%d) g", persons, messages),
			fmt.Sprintf("insert into person select result from generate_series(1,%d) g", persons),
			// Branches 1 and 2 share message 5000, which UNION ALL returns
			// twice. Message 99999 has no creator. Branch 3 picks nothing.
			"insert into picked values (1,7),(1,5000),(1,19999),(2,5000),(2,12345),(2,99999)",
			"select mo_ctl('dn','flush','" + schema + ".creator')",
			"select mo_ctl('dn','flush','" + schema + ".person')",
			"select mo_ctl('dn','flush','" + schema + ".picked')",
		} {
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}

		branch := func(n int) string {
			return fmt.Sprintf("select k.branch as b, r.mid as m, p.id as i from creator r join person p on p.id=r.pid "+
				"join picked k on k.mid=r.mid where k.branch=%d", n)
		}
		query := "select b, m, i from (" + branch(1) + " union all (" + branch(2) + " union all " + branch(3) +
			")) u order by b, m"
		// run returns the result rows and the rows each creator scan output.
		// joinOrdering=1 keeps the written order, with person joined first.
		// execType=2 runs these small tables as an AP query on one CN, the
		// only kind of query that may keep a deep filter.
		run := func(hints string) (result []string, scanned []int) {
			_, err := conn.ExecContext(ctx, "set session optimizer_hints='"+hints+"'")
			require.NoError(t, err)
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err)
			defer func() { require.NoError(t, rows.Close()) }()
			for rows.Next() {
				var b, m, i int64
				require.NoError(t, rows.Scan(&b, &m, &i))
				result = append(result, fmt.Sprintf("%d %d %d", b, m, i))
			}
			require.NoError(t, rows.Err())
			plan, err := testutils.QueryTextResult(ctx, conn, "explain analyze "+query)
			require.NoError(t, err)
			for _, m := range regexp.MustCompile(`Table Scan on \S+\.creator\s[^>]*?outputRows=(\d+)`).FindAllStringSubmatch(plan.Text, -1) {
				n, err := strconv.Atoi(m[1])
				require.NoError(t, err)
				scanned = append(scanned, n)
			}
			require.Len(t, scanned, 3, plan.Text)
			return result, scanned
		}

		want := []string{"1 7 8", "1 5000 1", "1 19999 1000", "2 5000 1", "2 12345 346"}
		const hints = "joinOrdering=1,execType=2"
		control, scanned := run(hints + ",runtimeFilter=1")
		require.Equal(t, want, control)
		require.Equal(t, messages, scanned[0], "the control must read all of creator")
		require.Equal(t, messages, scanned[1], "the control must read all of creator")

		filtered, scanned := run(hints)
		require.Equal(t, want, filtered)
		require.Equal(t, []int{3, 2, 0}, scanned, "each scan must output only what its branch picked")
	})
}
