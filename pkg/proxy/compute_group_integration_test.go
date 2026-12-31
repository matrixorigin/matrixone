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

package proxy_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/proxy"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

// TestComputeGroupCluster follows the group from the CN config to the CNs that
// run a query. CN 0 has no group, and CNs 1 and 2 are group g of acc1. CN 3
// joins later as the first CN of group new of acc1.
//
// It needs a private cluster: the group is startup config that dedicates a CN to
// one account, so a shared fixture cannot have it. Three CNs are the minimum to
// see a multi-CN query and a transfer stay in a group while another CN could
// take them.
func TestComputeGroupCluster(t *testing.T) {
	accounts := []string{"", "acc1", "acc1", "acc1"}
	groups := []string{"", "G", "G", "new"}
	const initial = 3
	next := 0
	cluster, err := embed.StartTestCluster(embed.WithCNCount(initial), embed.WithPreStart(func(op embed.ServiceOperator) {
		if op.ServiceType() != metadata.ServiceType_CN {
			return
		}
		op.Adjust(func(cfg *embed.ServiceConfig) {
			cfg.CN.Frontend.ProxyEnabled = true
			cfg.CN.Frontend.SkipCheckUser = false
			cfg.CN.ComputeGroup, cfg.CN.ComputeGroupAccount = groups[next], accounts[next]
			next++
		})
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	sqlAddr := make([]string, len(accounts))
	pipelineAddr := make([]string, len(accounts))
	for i, account := range accounts[:initial] {
		cn, err := cluster.GetCNService(i)
		require.NoError(t, err)
		require.Equal(t, account, cn.GetServiceConfig().CN.ComputeGroupAccount)
		sqlAddr[i] = fmt.Sprintf("127.0.0.1:%d", cn.GetServiceConfig().CN.Frontend.Port)
		inventory := clusterservice.GetMOCluster(cn.ServiceID())
		require.Eventually(t, func() bool {
			inventory.ForceRefresh(true)
			seen := map[string]int{}
			inventory.GetCNService(clusterservice.NewSelector(), func(s metadata.CNService) bool {
				seen[clusterservice.ComputeGroupOf(s).String()]++
				if s.ServiceID == cn.ServiceID() {
					pipelineAddr[i] = s.PipelineServiceAddress
				}
				return true
			})
			return seen["/"] == 1 && seen["acc1/g"] == 2
		}, 30*time.Second, 100*time.Millisecond)
	}

	login := func(user, address string, params ...string) (*sql.Conn, error) {
		db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(%s)/?%s", user, address, strings.Join(params, "&")))
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		conn, err := db.Conn(ctx)
		if err == nil {
			t.Cleanup(func() { _ = conn.Close() })
		}
		return conn, err
	}
	exec := func(conn *sql.Conn, stmts ...string) {
		t.Helper()
		for _, stmt := range stmts {
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
	}
	// workers returns the CNs in the physical plan of a multi-CN query.
	workers := func(conn *sql.Conn) (got []int) {
		t.Helper()
		// A plain count(*) can come from metadata, without a scan.
		const query = "select sum(b) from compute_group.t where b > 0"
		var sum int
		require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&sum))
		require.Equal(t, 55, sum)
		res, err := conn.QueryContext(ctx, "explain phyplan analyze "+query)
		require.NoError(t, err)
		defer res.Close()
		var text strings.Builder
		for res.Next() {
			var line string
			require.NoError(t, res.Scan(&line))
			text.WriteString(line + "\n")
		}
		require.NoError(t, res.Err())
		for i, addr := range pipelineAddr {
			if addr != "" && strings.Contains(text.String(), "addr:"+addr) {
				got = append(got, i)
			}
		}
		require.NotEmpty(t, got, text.String())
		return got
	}

	admin, err := login("dump", sqlAddr[0])
	require.NoError(t, err)
	exec(admin,
		"create account acc1 admin_name 'admin' identified by '111'",
		"create account acc2 admin_name 'admin' identified by '111'")
	const load = "insert into compute_group.t select result, result from generate_series(%d, %d) g"
	loader, err := login("acc1#admin", sqlAddr[1])
	require.NoError(t, err)
	exec(loader, "create database compute_group", "create table compute_group.t(a int primary key, b int)")
	var accountID uint32
	require.NoError(t, admin.QueryRowContext(ctx,
		"select account_id from mo_catalog.mo_account where account_name = 'acc1'").Scan(&accountID))
	// The flush makes one object for each insert, so that the scan can be split.
	for i := range 2 {
		exec(loader, fmt.Sprintf(load, i*5+1, (i+1)*5))
		exec(admin, fmt.Sprintf("select mo_ctl('dn','flush','compute_group.t.%d')", accountID))
	}

	oldForce := plan.GetForceScanOnMultiCN()
	plan.SetForceScanOnMultiCN(true)
	t.Cleanup(func() { plan.SetForceScanOnMultiCN(oldForce) })

	// Direct connections.
	require.ElementsMatch(t, []int{1, 2}, workers(loader))
	plain, err := login("acc1#admin", sqlAddr[0])
	require.NoError(t, err)
	require.Equal(t, []int{0}, workers(plain))
	for _, user := range []string{"acc2#admin", "dump"} {
		_, err = login(user, sqlAddr[1])
		require.ErrorContains(t, err, "does not serve account")
	}
	_, err = login("acc1#admin?compute_group=other", sqlAddr[1])
	require.ErrorContains(t, err, "not in compute group 'other'")

	// Connections through the proxy.
	cn0, err := cluster.GetCNService(0)
	require.NoError(t, err)
	pc := proxy.Config{UUID: "compute-group-proxy", ListenAddress: "127.0.0.1:0", RebalanceDisabled: true}
	pc.HAKeeper.ClientConfig = cn0.GetServiceConfig().HAKeeperClient
	runtime.SetupServiceBasedRuntime(pc.UUID, runtime.DefaultRuntime())
	server, err := proxy.NewServer(ctx, pc, proxy.WithRuntime(runtime.ServiceRuntime(pc.UUID)))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, server.Close()) })
	require.NoError(t, server.Start())
	proxyAddr := proxy.MigrationTestAddress(server)

	grouped, err := login("acc1#admin?compute_group=g", proxyAddr)
	require.NoError(t, err)
	require.ElementsMatch(t, []int{1, 2}, workers(grouped))
	byAttribute, err := login("acc1#admin", proxyAddr, "connectionAttributes=compute_group:g")
	require.NoError(t, err)
	require.ElementsMatch(t, []int{1, 2}, workers(byAttribute))
	for range 4 {
		ungrouped, err := login("acc1#admin", proxyAddr)
		require.NoError(t, err)
		require.Equal(t, []int{0}, workers(ungrouped))
	}
	_, err = login("acc1#admin?compute_group=other", proxyAddr)
	require.ErrorContains(t, err, "compute group 'other' does not exist or is not available to account 'acc1'")
	_, err = login("acc2#admin?compute_group=g", proxyAddr)
	require.ErrorContains(t, err, "compute group 'g' does not exist or is not available to account 'acc2'")

	// A moved connection stays in its group.
	var connID uint32
	require.NoError(t, grouped.QueryRowContext(ctx, "select connection_id()").Scan(&connID))
	before, after, err := proxy.MigrationTestTransfer(ctx, server, connID)
	require.NoError(t, err)
	require.NotEqual(t, before, after)
	require.ElementsMatch(t, []int{1, 2}, workers(grouped))

	// The first CN of a group creates the group.
	const missing = "compute group 'new' does not exist"
	_, err = login("acc1#admin?compute_group=new", proxyAddr)
	require.ErrorContains(t, err, missing)
	plan.SetForceScanOnMultiCN(false) // it also changes the startup SQL of the CN
	require.NoError(t, cluster.StartNewCNService(1))
	plan.SetForceScanOnMultiCN(true)
	joined, err := cluster.GetCNService(3)
	require.NoError(t, err)
	clusterservice.GetMOCluster(joined.ServiceID()).GetCNService(
		clusterservice.NewServiceIDSelector(joined.ServiceID()), func(s metadata.CNService) bool {
			pipelineAddr[3] = s.PipelineServiceAddress
			return false
		})
	require.NotEmpty(t, pipelineAddr[3])
	var first *sql.Conn
	require.Eventually(t, func() bool {
		first, err = login("acc1#admin?compute_group=new", proxyAddr)
		return err == nil
	}, 30*time.Second, 100*time.Millisecond)
	require.Equal(t, []int{3}, workers(first))
	require.ElementsMatch(t, []int{1, 2}, workers(grouped))

	// The only CN of a group can leave. The group exists until the CN expires,
	// so clients see that it is unavailable, not that it does not exist.
	require.NoError(t, first.Close())
	exec(admin, fmt.Sprintf("select mo_ctl('cn','workstate','%s:%d')", joined.ServiceID(), metadata.WorkState_Draining))
	require.NoError(t, joined.Close())
	// Three seconds include a refresh of the proxy.
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		_, err = login("acc1#admin?compute_group=new", proxyAddr)
		require.Error(t, err)
		require.NotContains(t, err.Error(), missing)
	}
	require.ElementsMatch(t, []int{1, 2}, workers(grouped))
}
