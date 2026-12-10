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

package shufflescan

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"regexp"
	"strconv"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/stretchr/testify/require"
)

func TestMultiCNExactStringRangeScan(t *testing.T) {
	// Both CNs must be eligible scan workers. The AP override is scoped to
	// this private test process, and SI pins all reader comparisons to one snapshot.
	dataDir := t.TempDir()
	t.Logf("cluster config and data: %s", dataDir)
	cluster, err := embed.StartTestCluster(embed.WithDataPath(dataDir), embed.WithCNCount(2),
		embed.WithPreStart(func(s embed.ServiceOperator) {
			if s.ServiceType() == metadata.ServiceType_CN {
				s.Adjust(func(cfg *embed.ServiceConfig) {
					cfg.CN.Txn.Isolation = txn.TxnIsolation_SI.String()
					cfg.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", cfg.CN.Frontend.Port)
				})
			}
		}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ingress, err := cluster.GetCNService(0)
	require.NoError(t, err)
	peer, err := cluster.GetCNService(1)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", ingress.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	exec := func(q string, args ...any) {
		t.Helper()
		_, err := conn.ExecContext(ctx, q, args...)
		require.NoError(t, err, q)
	}
	const schema = "string_range_scan"
	const table = schema + ".t"
	exec("create database " + schema)
	defer func() {
		cleanup, done := context.WithTimeout(context.Background(), 15*time.Second)
		defer done()
		_, err := db.ExecContext(cleanup, "drop database "+schema)
		require.NoError(t, err)
	}()
	exec("create table " + table + "(k varchar(14) primary key, id int not null)")
	var mergeStatus string
	require.NoError(t, conn.QueryRowContext(ctx, "select mo_ctl('dn','inspect',?)", "merge switch off -t "+table).Scan(&mergeStatus))
	require.Contains(t, mergeStatus, "merge disabled for table")

	// 100,004 distinct rows cross the real histogram collection threshold
	// with four separately flushed, non-overlapping object ranges. The first
	// range is an outlier, so equal-width and quantile cuts split differently.
	groups := []struct{ low, high, rows int }{
		{0x01000012, 0x01000fed, 5000},
		{0x41000034, 0x41000fcb, 10000},
		{0x41010056, 0x41010fa9, 60000},
		{0x41020078, 0x41020f98, 25004},
	}
	service := ingress.RawService().(cnservice.Service)
	offset := 0
	for _, g := range groups {
		exec(fmt.Sprintf("insert into %s select concat(lpad(lower(hex(%d+mod(result,%d))),8,'0'),'-',lpad(result,5,'0')),result+%d from generate_series(0,%d) g",
			table, g.low, g.high-g.low+1, offset, g.rows-1))
		exec("select mo_ctl('dn','flush',?)", table)
		frontier, _ := service.GetClock().Now()
		testutils.WaitLogtailApplied(t, frontier, ingress)
		testutils.WaitLogtailApplied(t, frontier, peer)
		offset += g.rows
	}
	var objects, rows int
	require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(rows_cnt) from metadata_scan(?, 'k') g", table).Scan(&objects, &rows))
	require.Equal(t, len(groups), objects)
	require.Equal(t, offset, rows)

	exec("select table_cnt from table_stats(?, 'refresh', 'full') g", table)
	key := statsinfo.StatsInfoKey{DbName: schema, TableName: "t"}
	require.NoError(t, conn.QueryRowContext(ctx, "select reldatabase_id,rel_id from mo_catalog.mo_tables where reldatabase=? and relname='t'", schema).
		Scan(&key.DatabaseID, &key.TableID))
	stats := service.GetEngine().(*disttae.Engine).GetGlobalStats().Get(ctx, key, false)
	require.NotNil(t, stats)
	histogram := stats.ShuffleRangeMap["k"]
	require.NotNil(t, histogram)
	require.Empty(t, histogram.Result, "the rounded histogram must collapse")
	require.Len(t, histogram.StringResult, statsinfo.DefaultEvalSize-1)
	var boundaryBytes [8]byte
	binary.BigEndian.PutUint64(boundaryBytes[:], histogram.StringResult[len(histogram.StringResult)/2-1])
	boundary, err := strconv.ParseInt(string(boundaryBytes[:]), 16, 32)
	require.NoError(t, err)
	t.Logf("table rows=%g, histogram rows=%d, uniform=%g, boundary=%s", stats.TableCnt, histogram.Sz, histogram.Uniform, boundaryBytes)
	require.Greater(t, boundary, int64(groups[2].low))
	require.Less(t, boundary, int64(groups[2].high))

	inventory := clusterservice.GetMOCluster(ingress.ServiceID())
	refresher, ok := inventory.(clusterservice.AuthoritativeRefresher)
	require.True(t, ok)
	require.NoError(t, refresher.Refresh(ctx))
	// Physical EXPLAIN is disallowed inside a transaction. Use a separate
	// autocommit session while the immutable fixture stays at the same version.
	probe, err := db.Conn(ctx)
	require.NoError(t, err)
	defer probe.Close()
	for _, session := range []*sql.Conn{conn, probe} {
		for _, q := range []string{"set session query_max_workers=2", "set session max_dop=1", "set session enable_explain_scheduling=1"} {
			_, err := session.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
	}
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()

	type row struct {
		key string
		id  int
	}
	// Include every row at and immediately around the sampled cut, plus a
	// marker from each object. Construct expected identities from the inserts.
	predicate := fmt.Sprintf("left(k,8) between '%08x' and '%08x' or id in (0,5000,15000,75000)", boundary-1, boundary+1)
	var want []row
	offset = 0
	for _, g := range groups {
		for i := range g.rows {
			prefix := g.low + i%(g.high-g.low+1)
			if i == 0 || int64(prefix) >= boundary-1 && int64(prefix) <= boundary+1 {
				want = append(want, row{fmt.Sprintf("%08x-%05d", prefix, i), offset + i})
			}
		}
		offset += g.rows
	}
	require.Greater(t, len(want), len(groups))
	readRows := func(keyAlias string) []row {
		t.Helper()
		result, err := tx.QueryContext(ctx, "select k as "+keyAlias+",id from "+table+" where "+predicate+" order by id")
		require.NoError(t, err)
		defer result.Close()
		var got []row
		for result.Next() {
			var r row
			require.NoError(t, result.Scan(&r.key, &r.id))
			got = append(got, r)
		}
		require.NoError(t, result.Err())
		return got
	}
	control := readRows("control_key")
	require.Equal(t, want, control)

	previousForce := plan.GetForceScanOnMultiCN()
	plan.SetForceScanOnMultiCN(true)
	defer plan.SetForceScanOnMultiCN(previousForce)
	operatorRows := regexp.MustCompile(`\b(tablescan|output) CallNum:[^\n]*? OutRows:(\d+)`)
	scanRows := func() []int {
		t.Helper()
		physical, err := testutils.QueryText(ctx, probe, "explain phyplan analyze select k,id from "+table)
		require.NoError(t, err)
		require.Contains(t, physical, "reason=multi-cn-scan local-only=false")
		require.Contains(t, physical, peer.ServiceID())
		// This release prints counters for the coordinator's scan and merged
		// output. With one local scan and one remote scan, their difference
		// is the actual number of rows contributed by the peer.
		matches := operatorRows.FindAllStringSubmatch(physical, -1)
		require.Len(t, matches, 2, "%s", physical)
		require.Equal(t, "output", matches[0][1])
		require.Equal(t, "tablescan", matches[1][1])
		total, err := strconv.Atoi(matches[0][2])
		require.NoError(t, err)
		local, err := strconv.Atoi(matches[1][2])
		require.NoError(t, err)
		require.Equal(t, rows, total)
		t.Logf("executed scan rows: coordinator=%d peer=%d", local, total-local)
		return []int{local, total - local}
	}
	require.ElementsMatch(t, []int{15000, 85004}, scanRows())
	require.Equal(t, control, readRows("exact_key"))

	// Replacing the legacy result invalidates the exact histogram. The same
	// snapshot must now use equal-width routing and still return the same rows.
	plan.SetForceScanOnMultiCN(false)
	_, err = probe.ExecContext(ctx, "select table_cnt from table_stats(?, 'patch', ?) g", table, `{"shuffle_range_map":{"k":{"result":[]}}}`)
	require.NoError(t, err)
	plan.SetForceScanOnMultiCN(true)
	require.ElementsMatch(t, []int{5000, 95004}, scanRows())
	require.Equal(t, control, readRows("fallback_key"))
}
