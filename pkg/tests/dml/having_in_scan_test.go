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
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

var havingDroppedRows = regexp.MustCompile(`ScanHavingDroppedRows:(\d+)`)

// A scan in key order may drop groups that fail HAVING. Grouping by k + 0 never
// does that, so it gives the expected rows.
func TestHavingInKeyOrderedScan(t *testing.T) {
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
		execSQLDB(t, ctx, db, "create table t(k bigint, l int, v int, big decimal(65,0), primary key(k,l))")
		// Each cycle has groups of sizes 1..7 and six more of size 4. This
		// keeps the mean at four rows per key. COUNT(*) > 6 rejects 45/52
		// rows and SUM(v) > 180 rejects about 84%, leaving room above the
		// scan's 75% cutoff for sampling and incomplete boundary groups.
		// Key 60000 has six rows, so its SUM(big) still overflows.
		const rows, parts = 1048576, 8
		for i := range parts {
			execSQLDB(t, ctx, db, fmt.Sprintf("insert into t select result div 7, result %% 7, result %% 50, "+
				"if(result div 7 = 60000, 99999999999999999999999999999999999999999999999999999999999999999, 1) "+
				"from generate_series(%d, %d) g "+
				"where result %% 7 <= if((result div 7) %% 13 < 7, (result div 7) %% 13, 3)", i*rows/parts, (i+1)*rows/parts-1))
			execSQLDB(t, ctx, db, fmt.Sprintf("select mo_ctl('dn','flush','%s.t')", name))
		}

		check := func(name, sel, where, having string, wantDrop bool) (plan string) {
			t.Helper()
			query := func(key string) string {
				return fmt.Sprintf("select %s kk, %s from t %s group by %s having %s order by kk", key, sel, where, key, having)
			}
			got, err := havingTestRows(ctx, db, query("k"))
			require.NoError(t, err, name)
			want, err := havingTestRows(ctx, db, query("k + 0"))
			require.NoError(t, err, name)
			require.Equal(t, want, got, name)
			lines, err := havingTestRows(ctx, db, "explain phyplan analyze "+query("k"))
			require.NoError(t, err)
			plan = strings.Join(lines, "\n")
			dropped := 0
			for _, m := range havingDroppedRows.FindAllStringSubmatch(plan, -1) {
				n, err := strconv.Atoi(m[1])
				require.NoError(t, err)
				dropped += n
			}
			require.Equal(t, wantDrop, dropped > 0, "%s: dropped %d", name, dropped)
			return plan
		}

		check("sum", "sum(v)", "", "sum(v) > 180", true)
		check("more conditions", "min(v), count(*)", "", "count(*) > 6 and max(v) - min(v) > 45 and not sum(v) < 7", true)
		check("arithmetic first", "min(v)", "", "max(v) - min(v) > 45 and count(*) > 6", false)
		check("filter in the scan", "count(*)", "where v > 30", "count(*) < 2", true)
		check("all groups pass", "sum(v)", "", "count(*) > 0", false)
		// This filter runs in an operator above the scan.
		check("filter after the scan", "count(*)", "where is_free_lock(concat('having', l + 0)) = 1 and v > 30", "count(*) < 3", false)

		// HAVING rejects the key whose sum is out of range; the error stays.
		_, err = havingTestRows(ctx, db, "select k, sum(big) from t group by k having count(*) > 7")
		require.ErrorContains(t, err, "beyond the range")
		// The filter computes a later condition only for the groups that pass
		// the first one, with and without the scan's help.
		check("error behind the first condition", "count(*)", "", "count(*) > 6 and 9223372036854775807 + min(l) > 5", true)
		for _, key := range []string{"k", "k + 0"} {
			_, err := havingTestRows(ctx, db, "select "+key+" kk, count(*) from t group by "+key+
				" having count(*) > 6 and 9223372036854775807 + max(l) > 5 order by kk")
			require.ErrorContains(t, err, "out of range", key)
		}

		// With statistics, a local shuffle sits between the scan and the
		// aggregation, unless one thread does all the work. Statistics can also
		// arrive without ANALYZE, so the thread count is set.
		execSQLDB(t, ctx, db, "analyze table t(k, l, v)")
		execSQLDB(t, ctx, db, "set max_dop = 1")
		require.NotContains(t, check("one thread", "count(*)", "", "count(*) > 6", true), "shuffle")
		execSQLDB(t, ctx, db, "set max_dop = 0")
		require.Contains(t, check("local shuffle", "count(*)", "", "count(*) > 6", true), "shuffle")
		check("local shuffle, all groups fail", "count(*)", "", "count(*) > 7", true)

		execSQLDB(t, ctx, db, "begin")
		execSQLDB(t, ctx, db, "insert into t select k, 9, 1, 1 from t where l = 0")
		check("own inserts", "sum(v), count(*)", "", "count(*) > 7", false)
		execSQLDB(t, ctx, db, "rollback")
		execSQLDB(t, ctx, db, "begin")
		execSQLDB(t, ctx, db, "delete from t where l = 3")
		check("own deletes", "sum(v), count(*)", "", "count(*) < 3", false)
		execSQLDB(t, ctx, db, "rollback")

		// The same on two CNs: only the scans of the coordinator can drop groups.
		force := plan2.GetForceScanOnMultiCN()
		defer plan2.SetForceScanOnMultiCN(force)
		plan2.SetForceScanOnMultiCN(true)
		placed, err := havingTestRows(ctx, db, "explain phyplan analyze select k, sum(v) from t group by k having sum(v) > 180")
		require.NoError(t, err)
		require.Contains(t, strings.Join(placed, "\n"), readiness.peerAddr, "the scan must run on both CNs")
		for _, having := range []string{"sum(v) > 180", "count(*) < 3"} {
			got, err := havingTestRows(ctx, db, "select k kk, sum(v) from t group by k having "+having+" order by kk")
			require.NoError(t, err)
			want, err := havingTestRows(ctx, db, "select k + 0 kk, sum(v) from t group by k + 0 having "+having+" order by kk")
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
		plan2.SetForceScanOnMultiCN(force)

		// A row in memory continues a key that is complete in its block.
		execSQLDB(t, ctx, db, "insert into t values (70000, 9, 1000, 1)")
		check("rows in memory", "sum(v)", "", "sum(v) > 900", false)
		// Once flushed, it only keeps the object around its key from the step.
		execSQLDB(t, ctx, db, fmt.Sprintf("select mo_ctl('dn','flush','%s.t')", name))
		check("one row in an own object", "sum(v)", "", "sum(v) > 900", true)

		// Another session adds rows to half of the keys and flushes them between
		// two reads of a transaction. The second read sees them (read committed)
		// in an object that overlaps all others, so every group stays open; a
		// read of the snapshot does not see them.
		snapshot := name + "_sp"
		execSQLDB(t, ctx, db, "create snapshot "+snapshot+" for account")
		defer func() {
			_, err := db.ExecContext(context.Background(), "drop snapshot if exists "+snapshot)
			require.NoError(t, err)
		}()
		other := openRetestSQLDB(t, c)
		defer other.Close()
		execSQLDB(t, ctx, db, "begin")
		check("before the other session", "sum(v), count(*)", "", "count(*) > 6", true)
		execSQLDB(t, ctx, other, fmt.Sprintf("insert into %s.t select k, 8, 1000, 1 from %s.t where l = 0 and k %% 2 = 0", name, name))
		_, err = havingTestRows(ctx, other, fmt.Sprintf("select mo_ctl('dn','flush','%s.t')", name))
		require.NoError(t, err)
		check("after the other session", "sum(v), count(*)", "", "count(*) > 6", false)
		execSQLDB(t, ctx, db, "rollback")
		check("snapshot", "sum(v), count(*)", "{snapshot = '"+snapshot+"'}", "count(*) > 6", true)
	})
}

func havingTestRows(ctx context.Context, db *sql.DB, query string) ([]string, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out []string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err = rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		out = append(out, fmt.Sprint(vals))
	}
	return out, rows.Err()
}
