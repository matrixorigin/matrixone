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
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime/debug"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/morpc/testcert"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

// TestClusterWithMutualTLS runs a cluster whose TN trusts no address, so every
// connection between the CNs and the TN must use TLS, in both directions.
//
// It needs a private cluster, because the setting is startup config of all nodes.
// Two CNs are needed for a lock conflict that the TN resolves.
func TestClusterWithMutualTLS(t *testing.T) {
	require.NoError(t, embed.CloseBaseClusterTests())
	require.NoError(t, embed.CloseSingleCNBaseClusterTests())
	// This test runs last in a long process. The clusters before it leave memory
	// that the Go runtime still holds, and a CN does not start on a small runner
	// if less than 1 GiB is free.
	debug.FreeOSMemory()
	ca := testcert.NewCA(t)
	security := func(name string) morpc.SecurityConfig {
		cert, key := ca.Issue(t, name)
		return morpc.SecurityConfig{CAFile: ca.File, CertFile: cert, KeyFile: key}
	}
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2), embed.WithPreStart(func(op embed.ServiceOperator) {
		op.Adjust(func(cfg *embed.ServiceConfig) {
			switch op.ServiceType() {
			case metadata.ServiceType_TN:
				tn := cfg.TN_please_use_getTNServiceConfig
				if tn == nil {
					tn = cfg.TNCompatible
				}
				tn.Security = security("tn.matrixone.internal")
			case metadata.ServiceType_CN:
				cfg.CN.Security = security("cn.matrixone.internal")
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
	// Both CNs change the same row, so they wait for each other's lock.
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

	// The TN closes a plain connection on each of its ports.
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	tns := clusterservice.GetMOCluster(cn.ServiceID()).GetAllTNServices()
	require.Len(t, tns, 1)
	for _, address := range []string{tns[0].TxnServiceAddress, tns[0].LogTailServiceAddress, tns[0].LockServiceAddress} {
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
