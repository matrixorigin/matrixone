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

package embed_test

import (
	"context"
	"crypto/x509"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/morpc/testcert"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/require"
)

// TestClusterWithMutualTLS runs a cluster whose nodes trust no address, so every
// connection between them must use TLS. CN 0 has no compute group, and CNs 1 and 2
// are in the shared group g.
//
// It needs a private cluster, because the setting is startup config of all nodes.
// Three CNs are needed for a lock conflict between groups and for a query that
// runs on two CNs of a group.
func TestClusterWithMutualTLS(t *testing.T) {
	require.NoError(t, embed.CloseBaseClusterTests())
	require.NoError(t, embed.CloseSingleCNBaseClusterTests())
	// This test runs last in a long process. The clusters before it leave memory
	// that the Go runtime still holds, and a CN does not start on a small runner
	// if less than 1 GiB is free.
	debug.FreeOSMemory()
	ca := testcert.NewCA(t)
	security := func(name string, options ...func(*x509.Certificate)) morpc.SecurityConfig {
		cert, key := ca.Issue(t, name, options...)
		return morpc.SecurityConfig{CAFile: ca.File, CertFile: cert, KeyFile: key}
	}
	inGroup := func(c *x509.Certificate) {
		c.URIs = []*url.URL{{Scheme: "matrixone", Host: "compute-group", Path: "/g"}}
	}
	cns := 0
	cluster, err := embed.StartTestCluster(embed.WithCNCount(3), embed.WithPreStart(func(op embed.ServiceOperator) {
		op.Adjust(func(cfg *embed.ServiceConfig) {
			switch op.ServiceType() {
			case metadata.ServiceType_LOG:
				cfg.LogService.Security = security("log.matrixone.internal")
			case metadata.ServiceType_TN:
				tn := cfg.TN_please_use_getTNServiceConfig
				if tn == nil {
					tn = cfg.TNCompatible
				}
				tn.Security = security("tn.matrixone.internal")
			case metadata.ServiceType_CN:
				if cns == 0 {
					cfg.CN.Security = security("cn.matrixone.internal")
				} else {
					cfg.CN.ComputeGroup = "g"
					cfg.CN.Security = security("cn.matrixone.internal", inGroup)
				}
				cns++
			}
		})
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	var conns [2]*sql.Conn
	for i := range conns {
		cn, err := cluster.GetCNService(i)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conns[i], err = db.Conn(ctx)
		require.NoError(t, err)
		defer conns[i].Close()
	}
	exec := func(conn *sql.Conn, stmts ...string) {
		t.Helper()
		for _, stmt := range stmts {
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
	}
	exec(conns[0], "create database secure", "create table secure.t (a int primary key, b int)",
		"insert into secure.t values (1, 0)")
	// Both CNs change the same row, so they wait for each other's lock. They are in
	// different groups.
	done := make(chan error, len(conns))
	for _, conn := range conns {
		go func() {
			var err error
			for range 10 {
				if _, err = conn.ExecContext(ctx, "update secure.t set b = b + 1 where a = 1"); err != nil {
					break
				}
			}
			done <- err
		}()
	}
	for range conns {
		require.NoError(t, <-done)
	}
	// A CN can read before it gets the last commit of the other CN.
	exec(conns[0], "select mo_ctl('cn', 'SYNCCOMMIT', '')")
	for _, conn := range conns {
		var b int
		require.NoError(t, conn.QueryRowContext(ctx, "select b from secure.t").Scan(&b))
		require.Equal(t, 20, b)
	}
	exec(conns[1], "select mo_ctl('dn','flush','secure.t')")

	// A query of the group runs on both of its CNs. Each flush makes one object, so
	// that the scan can be split.
	exec(conns[0], "create table secure.big (a int primary key, b int)")
	for i := range 2 {
		exec(conns[0], fmt.Sprintf("insert into secure.big select result, result from generate_series(%d, %d) g", i*5+1, i*5+5),
			"select mo_ctl('dn','flush','secure.big')")
	}
	exec(conns[0], "select mo_ctl('cn', 'SYNCCOMMIT', '')")
	nodes := map[string]metadata.CNService{}
	inventory := clusterservice.GetMOCluster(mustCN(t, cluster, 1).ServiceID())
	require.Eventually(t, func() bool {
		inventory.ForceRefresh(true)
		inventory.GetCNService(clusterservice.NewSelector(), func(s metadata.CNService) bool {
			nodes[s.ServiceID] = s
			return true
		})
		return len(nodes) == 3
	}, 30*time.Second, 100*time.Millisecond)
	oldForce := plan.GetForceScanOnMultiCN()
	plan.SetForceScanOnMultiCN(true)
	defer plan.SetForceScanOnMultiCN(oldForce)
	const query = "select sum(b) from secure.big where b > 0"
	var sum int
	require.NoError(t, conns[1].QueryRowContext(ctx, query).Scan(&sum))
	require.Equal(t, 55, sum)
	rows, err := conns[1].QueryContext(ctx, "explain phyplan analyze "+query)
	require.NoError(t, err)
	defer rows.Close()
	var text strings.Builder
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		text.WriteString(line + "\n")
	}
	require.NoError(t, rows.Err())
	for i := range 3 {
		address := nodes[mustCN(t, cluster, i).ServiceID()].PipelineServiceAddress
		require.NotEmpty(t, address)
		require.Equal(t, i != 0, strings.Contains(text.String(), "addr:"+address), "CN %d in\n%s", i, text.String())
	}

	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	cn0 := cn.GetServiceConfig()
	// A proxy finds HAKeeper through a discovery address.
	client := cn0.HAKeeperClient
	client.DiscoveryAddress, client.ServiceAddresses = client.ServiceAddresses[0], nil
	proxy, err := morpc.NewProxySecurity(security("proxy.matrixone.internal"))
	require.NoError(t, err)
	client.BackendOptions = proxy.ForLog().BackendOptions()
	hakeeper, err := logservice.NewProxyHAKeeperClient(ctx, cn.ServiceID(), client)
	require.NoError(t, err)
	defer func() { require.NoError(t, hakeeper.Close()) }()
	details, err := hakeeper.GetClusterDetails(ctx)
	require.NoError(t, err)
	require.Len(t, details.CNStores, 3)
	// The answer of the log service shows that it accepted the connection.
	_, err = logservice.InjectFault(ctx, cn.ServiceID(), hakeeper.(logservice.CNHAKeeperClient),
		client.DiscoveryAddress, fault.StatusFault, "")
	require.ErrorContains(t, err, "logservice fault injection is")
	// HAKeeper refuses a CN whose certificate is not for its group.
	outsider, err := morpc.NewCNSecurity(security("cn.matrixone.internal"), func(string) bool { return false })
	require.NoError(t, err)
	client.BackendOptions = outsider.ForLog().BackendOptions()
	intruder, err := logservice.NewCNHAKeeperClient(ctx, cn.ServiceID(), client)
	require.NoError(t, err)
	defer func() { require.NoError(t, intruder.Close()) }()
	_, err = intruder.SendCNHeartbeat(ctx, logpb.CNStoreHeartbeat{UUID: "intruder", ComputeGroup: "g"})
	require.ErrorContains(t, err, "the certificate is for no compute group, not for matrixone://compute-group/g")
	details, err = hakeeper.GetClusterDetails(ctx)
	require.NoError(t, err)
	require.Len(t, details.CNStores, 3)

	client.BackendOptions = nil
	_, err = logservice.NewProxyHAKeeperClient(ctx, cn.ServiceID(), client)
	require.Error(t, err)

	// All nodes close plain connections.
	tns := clusterservice.GetMOCluster(cn.ServiceID()).GetAllTNServices()
	require.Len(t, tns, 1)
	node := nodes[cn.ServiceID()]
	for _, address := range []string{
		cn0.HAKeeperClient.ServiceAddresses[0], tns[0].TxnServiceAddress, tns[0].LogTailServiceAddress, tns[0].LockServiceAddress,
		node.PipelineServiceAddress, node.LockServiceAddress, node.QueryAddress,
	} {
		conn, err := net.Dial("tcp4", address)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.Write([]byte{0, 0, 0, 1, 0})
		require.NoError(t, err)
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		_, err = conn.Read(make([]byte, 1))
		require.Error(t, err, address)
		var timeout net.Error
		if err != io.EOF {
			require.False(t, errors.As(err, &timeout) && timeout.Timeout(), address)
		}
	}
}

func mustCN(t *testing.T, cluster embed.Cluster, index int) embed.ServiceOperator {
	t.Helper()
	cn, err := cluster.GetCNService(index)
	require.NoError(t, err)
	return cn
}
