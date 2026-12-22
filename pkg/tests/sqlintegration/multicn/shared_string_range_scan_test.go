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

package multicn

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/stretchr/testify/require"
)

func TestStringRangeScanTwoCN(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()

		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		scalar := func(statement string, args ...any) string {
			t.Helper()
			var result string
			require.NoError(t, conn.QueryRowContext(ctx, statement, args...).Scan(&result), statement)
			return result
		}

		const schema = "exact_string_range_scan"
		const table = schema + ".keys_by_prefix"
		exec("create database " + schema)
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			_, err := conn.ExecContext(cleanup, "drop database "+schema)
			require.NoError(t, err)
		}()
		exec("create table " + table + "(k varchar(12) primary key, id int not null)")
		require.Contains(t, scalar("select mo_ctl('dn','inspect',?)", "merge switch off -t "+table), "merge disabled for table")

		prefixes := [...]string{"01000000", "41000000", "41000002", "41000004"}
		const rowsPerObject = 2
		total := len(prefixes) * rowsPerObject
		for i, prefix := range prefixes {
			exec(fmt.Sprintf("insert into %s values ('%sa',%d),('%sb',%d)", table, prefix, 2*i+1, prefix, 2*i+2))
			scalar("select mo_ctl('dn','flush',?)", table)
		}
		key := statsinfo.StatsInfoKey{DbName: schema, TableName: "keys_by_prefix"}
		require.NoError(t, conn.QueryRowContext(ctx,
			"select reldatabase_id,rel_id from mo_catalog.mo_tables where reldatabase=? and relname=?",
			key.DbName, key.TableName).Scan(&key.DatabaseID, &key.TableID))

		// Seed only the statistics. The existing quantile unit test covers
		// collection, so the SQL test need not exceed its 100,000-row guard.
		// Four samples are enough for two CNs, with a cut at 41000000.
		exact := make([]uint64, len(prefixes))
		for i, prefix := range prefixes {
			exact[i] = binary.BigEndian.Uint64([]byte(prefix))
		}
		require.Equal(t, float64(exact[1]), float64(exact[2]), "the dense prefixes collide as floats")
		sample := plan.NewStatsInfo()
		sample.TableName = key.TableName
		sample.TableCnt = plan.ShuffleThreshHoldOfNDV
		sample.NdvMap["k"] = plan.ShuffleThreshHoldOfNDV
		sample.MinValMap["k"], sample.MaxValMap["k"] = float64(exact[0]), float64(exact[len(exact)-1])
		sample.ShuffleRangeMap["k"] = &statsinfo.ShuffleRange{IsStrType: true, StringResult: exact}
		eng := cn.RawService().(cnservice.Service).GetEngine().(*disttae.Engine)
		tableDef, err := eng.GetLatestCatalogCache().ReadPlanTableDefByID(ctx, key.AccId, key.DatabaseID, key.TableID)
		require.NoError(t, err)
		require.NotNil(t, tableDef)
		published, err := eng.PublishAnalyzedStats(defines.AttachAccountId(ctx, key.AccId), key, tableDef.Version, sample)
		require.NoError(t, err)
		require.EqualValues(t, len(prefixes), published.AccurateObjectNumber, "each prefix must have a persisted object")
		require.Equal(t, exact, published.ShuffleRangeMap["k"].StringResult)

		inventory := clusterservice.GetMOCluster(cn.ServiceID())
		refresher := inventory.(clusterservice.AuthoritativeRefresher)
		var addresses []string
		require.Eventually(t, func() bool {
			if refresher.Refresh(ctx) != nil {
				return false
			}
			addresses = nil
			inventory.GetCNService(clusterservice.NewSelector(), func(service metadata.CNService) bool {
				addresses = append(addresses, service.PipelineServiceAddress)
				return true
			})
			return len(addresses) == 2 && addresses[0] != "" && addresses[1] != "" && addresses[0] != addresses[1]
		}, 15*time.Second, 100*time.Millisecond)

		// Keep the fixture small while using the normal distributed scan path.
		oldForce := plan.GetForceScanOnMultiCN()
		plan.SetForceScanOnMultiCN(true)
		defer plan.SetForceScanOnMultiCN(oldForce)

		var connectionID uint32
		require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&connectionID))
		sessions := cn.RawService().(interface {
			SessionMgr() *queryservice.SessionManager
		}).SessionMgr()
		var session *frontend.Session
		for _, candidate := range sessions.GetAllSessions() {
			if s, ok := candidate.(*frontend.Session); ok && s.GetConnectionID() == connectionID {
				session = s
				break
			}
		}
		require.NotNil(t, session)
		// Seeding the engine directly leaves observations from setup SQL in
		// the frontend cache. Let the next SQL compile read the seeded stats.
		session.GetStatsCache().Delete(key.TableID)

		// Both executions read the same transaction snapshot. The patch below
		// changes planner metadata, and no data is written between the scans.
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		require.NoError(t, err)
		defer tx.Rollback()

		const query = "select id from " + table + " order by id"
		checkRows := func() {
			t.Helper()
			rows, err := tx.QueryContext(ctx, query)
			require.NoError(t, err)
			defer rows.Close()
			i := 0
			for rows.Next() {
				var id int
				require.NoError(t, rows.Scan(&id))
				i++
				require.Equal(t, i, id, "missing or duplicate persisted row ID")
			}
			require.NoError(t, rows.Err())
			require.Equal(t, total, i)
		}
		scanOperator := regexp.MustCompile(`tablescan[^\n]*OutRows:(\d+)`)
		checkScanSplit := func(want []int) {
			t.Helper()
			physical, err := testutils.QueryTextResult(ctx, tx, "explain phyplan analyze "+query)
			require.NoError(t, err)
			for _, address := range addresses {
				require.Contains(t, physical.Text, "Magic: Remote, addr:"+address+",")
			}
			// The text plan includes execution counters for the coordinator's
			// scan lanes. The peer is the only other scan source at this snapshot.
			require.Equal(t, 2, strings.Count(physical.Text, "Magic: Remote,"))
			localRows := 0
			for _, match := range scanOperator.FindAllStringSubmatch(physical.Text, -1) {
				n, err := strconv.Atoi(match[1])
				require.NoError(t, err)
				localRows += n
			}
			got := []int{localRows, total - localRows}
			t.Logf("scan rows per CN: %v", got)
			require.ElementsMatch(t, want, got, physical.Text)
			checkRows()
		}
		checkScanSplit([]int{2 * rowsPerObject, 2 * rowsPerObject})
		observed := session.GetStatsCache().Get(key.TableID)
		require.Equal(t, exact, observed.GetStats().GetShuffleRangeMap()["k"].GetStringResult())
		snapshot := session.GetTxnHandler().GetTxn().SnapshotTS()
		var patchedRows int
		require.NoError(t, tx.QueryRowContext(ctx, "select table_cnt from table_stats(?, 'patch', ?) s", table,
			`{"shuffle_range_map":{"k":{"result":[]}}}`).Scan(&patchedRows))
		require.EqualValues(t, sample.TableCnt, patchedRows)
		require.Empty(t, eng.GetGlobalStats().Get(ctx, key, false).ShuffleRangeMap["k"].StringResult)
		// Invalidate this session's short-lived planner cache so the fallback
		// can be replanned immediately in the same SQL transaction.
		session.GetStatsCache().Delete(key.TableID)
		checkScanSplit([]int{rowsPerObject, 3 * rowsPerObject})
		require.Equal(t, snapshot, session.GetTxnHandler().GetTxn().SnapshotTS())
	})
}
