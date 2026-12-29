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

package multicn

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/buffer"
	"go.uber.org/zap/zapcore"
)

func TestRuntimeFilterMaterializedBuildMultiCN(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		inventory := clusterservice.GetMOCluster(cn.ServiceID())
		refresher, ok := inventory.(clusterservice.AuthoritativeRefresher)
		require.True(t, ok)
		var peer string
		require.Eventually(t, func() bool {
			if refresher.Refresh(ctx) != nil {
				return false
			}
			count := 0
			inventory.GetCNService(clusterservice.NewSelector(), func(service metadata.CNService) bool {
				count++
				if service.ServiceID != cn.ServiceID() {
					peer = service.PipelineServiceAddress
				}
				return true
			})
			return count == 2 && peer != ""
		}, 30*time.Second, 100*time.Millisecond)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		const schema = "runtime_filter_materialized_build"
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			_, err := db.ExecContext(cleanupCtx, "drop database if exists "+schema)
			require.NoError(t, err)
		}()
		for _, statement := range []string{
			"create database " + schema, "use " + schema,
			"create table fact(k int primary key)",
			"insert into fact select result from generate_series(1,16384) g",
			"create table dim(k int)",
			"insert into dim values (1),(2),(2),(3),(20000),(null)",
			"select mo_ctl('dn','flush','" + schema + ".fact')",
			"select mo_ctl('dn','flush','" + schema + ".dim')",
			"set session optimizer_hints='disableRightJoin=1'",
			"set max_dop=2",
		} {
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		oldForce := plan.GetForceScanOnMultiCN()
		defer plan.SetForceScanOnMultiCN(oldForce)
		plan.SetForceScanOnMultiCN(true)
		// The reused CTE is materialized on the coordinator. Its join's
		// optional runtime filter must not block the remote fact scan.
		const query = `with keys_cte as (select k from dim group by k)
select count(*) from fact join keys_cte c on fact.k=c.k
union all select count(*) from keys_cte order by 1`
		logical, err := testutils.QueryText(ctx, conn, "explain "+query)
		require.NoError(t, err)
		require.Contains(t, strings.ToLower(logical), "sink scan", logical)
		require.Contains(t, strings.ToLower(logical), "runtime filter probe: fact.k", logical)
		runCtx, runCancel := context.WithTimeout(ctx, 20*time.Second)
		defer runCancel()
		result, err := testutils.QueryText(runCtx, conn, query)
		require.NoError(t, err)
		require.Equal(t, "3\n5", result)
		physical, err := testutils.QueryText(runCtx, conn, "explain phyplan analyze "+query)
		require.NoError(t, err)
		require.Contains(t, physical, peer, "must retain remote scan work")

		t.Run("complete deep filter on both CNs", func(t *testing.T) {
			// Reuse the same two-block fact fixture and cluster. The independent
			// lower join keeps the target scan below the filter's owning join.
			for _, statement := range []string{
				"create table bridge(k int primary key, v int)",
				"insert into bridge select result, result*2 from generate_series(1,16384) g",
				"create table deep_keys(k int)",
				"insert into deep_keys values (1),(8193),(8193),(16384),(20000),(null)",
				"select mo_ctl('dn','flush','" + schema + ".bridge')",
				"select mo_ctl('dn','flush','" + schema + ".deep_keys')",
				"set session optimizer_hints='joinOrdering=1,disableRightJoin=1'",
			} {
				_, err := conn.ExecContext(ctx, statement)
				require.NoError(t, err, statement)
			}
			const deep = `select concat(f.k, ':', b.v) from fact f join bridge b on f.k=b.k
join deep_keys d on f.k=d.k order by f.k,b.v`
			logical, err := testutils.QueryText(ctx, conn, "explain "+deep)
			require.NoError(t, err)
			require.Contains(t, strings.ToLower(logical), "runtime filter probe: f.k", logical)
			want := "1:2\n8193:16386\n8193:16386\n16384:32768"
			result, err := testutils.QueryText(ctx, conn, deep)
			require.NoError(t, err)
			require.Equal(t, want, result)
			analyzed, err := testutils.QueryText(ctx, conn, "explain analyze "+deep)
			require.NoError(t, err)
			require.Regexp(t, `(?m)Table Scan on `+schema+`\.fact\s*\n\s*Analyze: [^\n]*outputRows=3 `, analyzed)
			physical, err := testutils.QueryText(ctx, conn, "explain phyplan analyze "+deep)
			require.NoError(t, err)
			require.Contains(t, physical, peer)

			t.Run("cancel before remote publisher starts", func(t *testing.T) {
				var connID uint32
				require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&connID))
				admin, err := db.Conn(ctx)
				require.NoError(t, err)
				defer admin.Close()
				queryCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
				defer cancel()
				if fault.Enable() {
					defer fault.Disable()
				}
				const barrier = "inject_send_pipeline"
				// Existing remote-receipt diagnostics match the SQL before
				// entering the server. Do not stop unrelated task SQL RPCs.
				require.NoError(t, fault.AddFaultPoint(ctx, barrier, ":::", "echo", 0, "join deep_keys d", false))
				defer func() {
					_, err := fault.RemoveFaultPoint(context.Background(), barrier)
					require.NoError(t, err)
				}()
				started, release := make(chan struct{}), make(chan struct{})
				var startOnce, releaseOnce sync.Once
				previous := logutil.GetReportZapFunc()
				logutil.SetLogReporter(&logutil.TraceReporter{ReportZap: func(enc zapcore.Encoder, entry zapcore.Entry, fields []zapcore.Field) (*buffer.Buffer, error) {
					if strings.HasPrefix(entry.Message, "inject_send_pipeline: client2server") {
						startOnce.Do(func() { close(started) })
						select {
						case <-release:
						case <-queryCtx.Done():
						}
					}
					return previous(enc, entry, fields)
				}})
				defer logutil.SetLogReporter(&logutil.TraceReporter{ReportZap: previous})
				done := make(chan error, 1)
				exited := make(chan struct{})
				go func() {
					defer close(exited)
					_, err := testutils.QueryText(queryCtx, conn, deep)
					done <- err
				}()
				defer func() {
					cancel()
					releaseOnce.Do(func() { close(release) })
					select {
					case <-exited:
					case <-time.After(10 * time.Second):
						t.Error("canceled deep-filter query did not exit")
					}
				}()
				select {
				case <-started:
				case <-queryCtx.Done():
					t.Fatal("remote publisher startup was not observed", queryCtx.Err())
				}
				_, err = admin.ExecContext(queryCtx, fmt.Sprintf("kill query %d", connID))
				require.NoError(t, err)
				releaseOnce.Do(func() { close(release) })
				select {
				case err := <-done:
					var killed *mysql.MySQLError
					require.ErrorAs(t, err, &killed)
					require.Equal(t, uint16(1317), killed.Number)
				case <-queryCtx.Done():
					t.Fatal(queryCtx.Err())
				}
				_, err = fault.RemoveFaultPoint(ctx, barrier)
				require.NoError(t, err)
				var reused uint32
				require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&reused))
				require.Equal(t, connID, reused)
				result, err := testutils.QueryText(ctx, conn, deep)
				require.NoError(t, err)
				require.Equal(t, want, result)
			})
		})

		t.Run("complete join domain in each fragment", func(t *testing.T) {
			// More distinct build keys than the existing ordinary non-PK IN
			// limit, but a selective domain. Analyze both actual key columns.
			for _, statement := range []string{
				"create table domain_fact(id int primary key, k int)",
				"insert into domain_fact select result, result from generate_series(1,65536) g",
				"create table domain_keys(k int primary key)",
				"insert into domain_keys select result*2 from generate_series(1,12000) g",
				"select mo_ctl('dn','flush','" + schema + ".domain_fact')",
				"select mo_ctl('dn','flush','" + schema + ".domain_keys')",
			} {
				_, err := conn.ExecContext(ctx, statement)
				require.NoError(t, err, statement)
			}
			const query = `select count(*), sum(f.id) from domain_fact f join domain_keys d on f.k=d.k`
			// Object ownership is independent of the SQL ingress. Execute on
			// both coordinators, so the single immutable fact object exercises
			// both the local and the decoded remote probe without random object
			// placement or extra data. EXPLAIN ANALYZE merges remote counters;
			// the physical deployment contains only local operator counters.
			var localFiltered, remoteFiltered bool
			for i := range 2 {
				func() {
					service, err := cluster.GetCNService(i)
					require.NoError(t, err)
					inventory := clusterservice.GetMOCluster(service.ServiceID())
					refresh, ok := inventory.(clusterservice.AuthoritativeRefresher)
					require.True(t, ok)
					require.NoError(t, refresh.Refresh(ctx))
					workers := 0
					inventory.GetCNService(clusterservice.NewSelector(), func(metadata.CNService) bool { workers++; return true })
					require.Equal(t, 2, workers)
					db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/%s", service.GetServiceConfig().CN.Frontend.Port, schema))
					require.NoError(t, err)
					defer db.Close()
					conn, err := db.Conn(ctx)
					require.NoError(t, err)
					defer conn.Close()
					for _, statement := range []string{"set max_dop=2", "set session optimizer_hints='joinOrdering=1,disableRightJoin=1'",
						"analyze table domain_fact(k) fullscan", "analyze table domain_keys(k) fullscan"} {
						_, err := conn.ExecContext(ctx, statement)
						require.NoError(t, err, statement)
					}
					var count, sum int64
					require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&count, &sum))
					require.EqualValues(t, 12000, count)
					require.EqualValues(t, 12000*12001, sum)
					analyzed, err := testutils.QueryText(ctx, conn, "explain analyze "+query)
					require.NoError(t, err)
					matches := regexp.MustCompile(`(?m)Table Scan on ` + schema + `\.domain_fact\s*\n\s*Analyze: [^\n]*outputRows=(\d+) `).FindStringSubmatch(analyzed)
					require.Len(t, matches, 2, analyzed)
					rows, err := strconv.Atoi(matches[1])
					require.NoError(t, err)
					require.GreaterOrEqual(t, rows, 12000, analyzed)
					require.Less(t, rows, 65536, analyzed)
					physical, err := testutils.QueryText(ctx, conn, "explain phyplan analyze "+query)
					require.NoError(t, err)
					localRejected := 0
					for _, m := range regexp.MustCompile(`RuntimeDomainRejectedRows:(\d+)`).FindAllStringSubmatch(physical, -1) {
						n, err := strconv.Atoi(m[1])
						require.NoError(t, err)
						localRejected += n
					}
					localFiltered = localFiltered || localRejected > 0
					if 65536-rows > localRejected {
						require.Contains(t, physical, "cross-cn receiver info:")
						remoteFiltered = true
					}
					t.Logf("coordinator=%d, scan output=%d, local rejected=%d", i, rows, localRejected)
				}()
			}
			require.True(t, localFiltered, "local fragment must apply domain")
			require.True(t, remoteFiltered, "remote fragment must apply domain")
		})
	})
}
