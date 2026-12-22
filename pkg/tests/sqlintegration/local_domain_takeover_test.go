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

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

// One scan column can be filtered by its join's build keys or by the keys of
// another scan (the shared domain). The scan prefers the join's filter and
// keeps the shared one as its fallback. Here the join's filter passes 95% of
// the fact rows, so the scan stops applying it, and the shared filter, whose
// keys are not a superset of the join's, takes over and rejects about half.
// The rows it rejects must be rows the joins drop anyway: the result has to
// equal the one computed without any runtime filter.
func TestLocalDomainSharedFilterTakesOver(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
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
			schema   = "local_domain_takeover"
			factRows = 400000
		)
		_, err = conn.ExecContext(ctx, "drop database if exists "+schema)
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		for _, statement := range []string{
			"create database " + schema,
			"use " + schema,
			"create table fact(id bigint primary key, k bigint not null, v int not null)",
			"create table build(k bigint primary key, w int not null)",
			"create table shared(k bigint primary key, tag int not null)",
			// 95% of the fact rows use keys 1..19; the others use 2,000 keys
			// that neither filter holds, scattered so that every flushed object
			// holds most of them. The plan under test needs the planner's
			// estimate of the column's key count between 400 (below, the shared
			// filter is not worth running) and about 8,900 (above, the planner
			// sends the join's 20 keys as an exact IN filter instead). The
			// estimate depends on how the rows are flushed into objects; with
			// scattered keys it stays between one object's count and three times
			// that.
			fmt.Sprintf("insert into fact select result, case when result%%20=0 then (result div 20 * 7919) %% 2000 + 100 "+
				"else result%%20 end, result%%7 from generate_series(1,%d) g", factRows),
			// The join's build holds keys 0..19: it passes every frequent key.
			"insert into build select result-1, result from generate_series(1,20) g",
			// The shared source keeps keys 10..49: it rejects keys 1..9.
			"insert into shared select result-1, case when result-1 >= 10 and result-1 < 50 then 1 else 0 end " +
				"from generate_series(1,80) g",
			"select mo_ctl('dn','flush','" + schema + ".fact')",
			"select mo_ctl('dn','flush','" + schema + ".build')",
			"select mo_ctl('dn','flush','" + schema + ".shared')",
			// Size the shared Bloom filter for the 40 matching keys. A stale
			// one-row estimate fits only one block, whose false positives
			// can legitimately push the domain past the 10% pass limit.
			"analyze table shared(k,tag) fullscan",
		} {
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}

		const query = "select fact.k, count(*), sum(fact.v) from fact join build on fact.k=build.k " +
			"join shared on fact.k=shared.k where shared.tag=1 group by fact.k order by fact.k"
		result := func(hints string) []string {
			_, err := conn.ExecContext(ctx, "set session optimizer_hints='"+hints+"'")
			require.NoError(t, err)
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err)
			defer func() { require.NoError(t, rows.Close()) }()
			var out []string
			for rows.Next() {
				var k, count, sum int64
				require.NoError(t, rows.Scan(&k, &count, &sum))
				out = append(out, fmt.Sprintf("%d %d %d", k, count, sum))
			}
			require.NoError(t, rows.Err())
			return out
		}
		// The control runs the same joins with every runtime filter off.
		control := result("joinOrdering=1,runtimeFilter=1")
		require.Len(t, control, 10)
		for i, row := range control {
			require.True(t, strings.HasPrefix(row, fmt.Sprintf("%d %d ", 10+i, factRows/20)), row)
		}

		// joinOrdering=1 keeps the written order, so the fact table joins the
		// build table first and the shared table is not part of that build.
		const hints = "joinOrdering=1"
		require.Equal(t, control, result(hints))

		// The counters of one scan add up over its filters and workers.
		counter := func(plan, name string) (total int64) {
			for _, m := range regexp.MustCompile(name+`[:=](\d+)`).FindAllStringSubmatch(plan, -1) {
				n, err := strconv.ParseInt(m[1], 10, 64)
				require.NoError(t, err)
				total += n
			}
			return total
		}
		plan, err := testutils.QueryTextResult(ctx, conn, "explain phyplan analyze "+query)
		require.NoError(t, err)
		tested := counter(plan.Text, "RuntimeDomainTestedRows")
		bypassed := counter(plan.Text, "RuntimeDomainBypassedRows")
		rejected := counter(plan.Text, "RuntimeDomainRejectedRows")
		require.Positive(t, bypassed, "the join's filter must stop being applied\n%s", plan.Text)
		// The join's filter tests or bypasses each fact row once; anything
		// beyond that was tested by the shared filter.
		require.Greater(t, tested+bypassed, int64(factRows), "the shared filter must take over\n%s", plan.Text)
		// The join's filter alone rejects at most the 5% of infrequent keys.
		require.Greater(t, rejected, int64(factRows/10), "the shared filter must reject rows\n%s", plan.Text)
	})
}
