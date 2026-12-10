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
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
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
	})
}
