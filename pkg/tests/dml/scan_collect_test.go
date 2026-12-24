// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

var scanCollectedBatches = regexp.MustCompile(`ScanCollectedBatches:[1-9]`)

// A selective scan below a join collects the few rows of each block if the result
// cannot depend on the batches. MAX does not allow it, so with it the same query gives the
// expected rows.
func TestScanCollectsForExactAggregates(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		peer, err := c.GetCNService(1)
		require.NoError(t, err)
		cluster := clusterservice.GetMOCluster(cn.ServiceID())
		inventory, ok := cluster.(cnWorkStateInventory)
		require.True(t, ok)
		refresher, ok := cluster.(clusterservice.AuthoritativeRefresher)
		require.True(t, ok)
		readiness, err := waitForCNReadiness(ctx, cnWorkStatePollInterval, inventory, refresher, cn.ServiceID(), peer.ServiceID())
		require.NoError(t, err)

		db := openRetestSQLDB(t, c)
		defer db.Close()
		name := strings.ToLower(testutils.GetDatabaseName(t))
		defer cleanupTestDatabases(t, db, name)
		execSQLDB(t, ctx, db, "create database "+name)
		execSQLDB(t, ctx, db, "use "+name)
		execSQLDB(t, ctx, db, "create table f(id bigint primary key, k int, v int, n decimal(12,2), c varchar(10), p varchar(20), big int, d decimal(38,2), x double, s varchar(40), txt text)")
		execSQLDB(t, ctx, db, "create table dim(k int primary key, name varchar(20))")
		// 64 blocks; c = 'c7' keeps about 8 rows of each.
		const rows, parts = 524288, 4
		for i := range parts {
			execSQLDB(t, ctx, db, fmt.Sprintf("insert into f select result, result %% 1000, result %% 1009, result, concat('c', result %% 1009), if(result %% 2 = 0, 'a', 'b'), if(result %% 1009 = 7, 1000000, 0), "+
				"if(result %% 2 = 0, 1, -1) * cast('99999999999999999999999999999999999.25' as decimal(38,2)), result / 8, concat('row ', result), 'text' "+
				"from generate_series(%d, %d) g", i*rows/parts, (i+1)*rows/parts-1))
			execSQLDB(t, ctx, db, fmt.Sprintf("select mo_ctl('dn','flush','%s.f')", name))
		}
		execSQLDB(t, ctx, db, "insert into dim select result, concat('name ', result % 10) from generate_series(0, 999) g")
		execSQLDB(t, ctx, db, "analyze table f(id, k, v)")
		execSQLDB(t, ctx, db, "analyze table dim(k)")

		check := func(name, sel, rest string, wantCollect bool) (plan string) {
			t.Helper()
			got, err := havingTestRows(ctx, db, "select "+sel+" from "+rest)
			require.NoError(t, err, name)
			want, err := havingTestRows(ctx, db, "select "+sel+", max(f.v) from "+rest)
			require.NoError(t, err, name)
			for i, row := range want {
				want[i] = row[:strings.LastIndex(row, " {")] + "]"
			}
			require.Equal(t, want, got, name)
			lines, err := havingTestRows(ctx, db, "explain phyplan analyze select "+sel+" from "+rest)
			require.NoError(t, err, name)
			plan = strings.Join(lines, "\n")
			require.Equal(t, wantCollect, scanCollectedBatches.MatchString(plan), "%s\n%s", name, plan)
			return plan
		}

		// The filter makes dim the smaller side, so that f is not read into the hash table.
		const joined = "f, dim where f.k = dim.k and dim.name = 'name 3' and "
		const join = "f, dim where f.k = dim.k and f.c = 'c7' and (dim.name = 'name 3' and f.n >= 5000 or dim.name = 'name 4' and f.n <= 400000)"
		// Only a join does so much for each batch that collecting pays.
		check("no join", "count(*)", "f where c = 'c7'", false)
		check("count", "count(*)", joined+"c = 'c7'", true)
		check("sum of decimals", "sum(d), count(s)", joined+"c = 'c7'", true)
		check("join with a filter above", "sum(f.d), count(*)", join, true)
		check("no row", "sum(d), count(*)", joined+"c = 'c7' and s = 'none'", false)
		check("sum of floats", "sum(x), count(*)", joined+"c = 'c7'", false)
		// prefix_eq takes the prefix from the first row of the batch.
		check("first row decides", "count(if(prefix_eq(p, p), 1, null))", joined+"c = 'c7'", false)
		check("first row decides in the filter", "count(*)", joined+"c = 'c7' and (prefix_eq(p, p) or v < 0)", false)
		check("large strings", "count(length(space(big)))", joined+"c = 'c7'", false)
		check("large strings in the filter", "count(*)", joined+"c = 'c7' and length(space(big)) >= 0", false)
		check("other filter", "count(*)", joined+"v = 7", false)
		check("text", "count(txt), sum(d)", joined+"c = 'c7'", false)

		execSQLDB(t, ctx, db, "begin")
		execSQLDB(t, ctx, db, "insert into f select id + 1000000, k, v, n, c, p, big, d, x, s, txt from f where v = 7 and id < 100000")
		execSQLDB(t, ctx, db, "delete from f where v = 7 and id > 400000 and id < 900000")
		check("own changes", "sum(d), count(*)", joined+"c = 'c7'", true)
		execSQLDB(t, ctx, db, "rollback")

		force := plan2.GetForceScanOnMultiCN()
		defer plan2.SetForceScanOnMultiCN(force)
		plan2.SetForceScanOnMultiCN(true)
		require.Contains(t, check("two CNs", "sum(d), count(*)", joined+"c = 'c7'", true), readiness.peerAddr)
		require.Contains(t, check("join on two CNs", "sum(f.d), count(*)", join, true), readiness.peerAddr)
	})
}
