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

package proxy_test

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	mruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/proxy"
)

func freeIssue34806ProxyPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	return port
}

func openIssue34806DSN(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestProxyCacheSamePasswordUsersUseCurrentIdentity(t *testing.T) {
	cluster, err := embed.StartTestCluster(
		embed.WithCNCount(1),
		embed.WithPreStart(func(svc embed.ServiceOperator) {
			if svc.ServiceType() != metadata.ServiceType_CN {
				return
			}
			svc.Adjust(func(c *embed.ServiceConfig) {
				c.CN.Frontend.ProxyEnabled = true
				c.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", c.CN.Frontend.Port)
			})
		}),
	)
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)

	// Cluster bootstrap is not bounded by the SQL exercise's timeout. Start
	// the latter only when the cluster is ready, including under CI coverage.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	cnCfg := cn.GetServiceConfig()

	admin := openIssue34806DSN(t, fmt.Sprintf(
		"sys#root#moadmin:111@tcp(127.0.0.1:%d)/", cnCfg.CN.Frontend.Port))
	for _, stmt := range []string{
		"drop database if exists issue34806_proxy_cache",
		"create database issue34806_proxy_cache",
		"create table issue34806_proxy_cache.t (id int primary key)",
		"insert into issue34806_proxy_cache.t values (1)",
		"drop user if exists issue34806_alice",
		"drop user if exists issue34806_bob",
		"drop role if exists issue34806_reader",
		"drop role if exists issue34806_none",
		"create role issue34806_reader",
		"grant connect on account * to issue34806_reader",
		"grant select on table issue34806_proxy_cache.t to issue34806_reader",
		"create user issue34806_alice identified by '111' default role issue34806_reader",
		"grant issue34806_reader to issue34806_alice",
		"create role issue34806_none",
		"grant connect on account * to issue34806_none",
		"create user issue34806_bob identified by '111' default role issue34806_none",
		"grant issue34806_none to issue34806_bob",
	} {
		_, err := admin.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}

	proxyPort := freeIssue34806ProxyPort(t)
	proxyUUID := fmt.Sprintf("issue34806-proxy-%d", proxyPort)
	rt := mruntime.NewRuntime(metadata.ServiceType_PROXY, proxyUUID, logutil.GetGlobalLogger())
	mruntime.SetupServiceBasedRuntime(proxyUUID, rt)
	cfg := proxy.Config{
		UUID:             proxyUUID,
		ListenAddress:    fmt.Sprintf("127.0.0.1:%d", proxyPort),
		ConnCacheEnabled: true,
	}
	cfg.HAKeeper.ClientConfig = cnCfg.HAKeeperClient
	s, err := proxy.NewServer(ctx, cfg, proxy.WithRuntime(rt))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.NoError(t, s.Start())

	connectProxy := func(user string) *sql.DB {
		t.Helper()
		dsn := fmt.Sprintf("sys#%s:111@tcp(127.0.0.1:%d)/issue34806_proxy_cache",
			user, proxyPort)
		deadline := time.Now().Add(30 * time.Second)
		var lastErr error
		for time.Now().Before(deadline) {
			db, err := sql.Open("mysql", dsn)
			if err == nil {
				pingCtx, pingCancel := context.WithTimeout(ctx, 2*time.Second)
				lastErr = db.PingContext(pingCtx)
				pingCancel()
				if lastErr == nil {
					t.Cleanup(func() { _ = db.Close() })
					return db
				}
				_ = db.Close()
			} else {
				lastErr = err
			}
			time.Sleep(200 * time.Millisecond)
		}
		require.NoError(t, lastErr)
		return nil
	}
	waitCacheCount := func(want int) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if s.ConnCacheCountForTest() == want {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		require.Equal(t, want, s.ConnCacheCountForTest())
	}

	alice := connectProxy("issue34806_alice")
	var aliceUser string
	require.NoError(t, alice.QueryRowContext(ctx, "select current_user()").Scan(&aliceUser))
	require.Contains(t, strings.ToLower(aliceUser), "issue34806_alice")
	var count int
	require.NoError(t, alice.QueryRowContext(ctx, "select count(*) from t").Scan(&count))
	require.Equal(t, 1, count)
	// Return the authenticated backend to the proxy connection cache.
	require.NoError(t, alice.Close())
	waitCacheCount(1)

	bob := connectProxy("issue34806_bob")
	var bobUser string
	require.NoError(t, bob.QueryRowContext(ctx, "select current_user()").Scan(&bobUser))
	require.Contains(t, strings.ToLower(bobUser), "issue34806_bob")
	require.NotEqual(t, strings.ToLower(aliceUser), strings.ToLower(bobUser))
	require.Equal(t, 1, s.ConnCacheCountForTest(),
		"Bob must not consume Alice's cached backend")
	require.Error(t, bob.QueryRowContext(ctx, "select count(*) from t").Scan(&count),
		"the second user must not inherit the cached user's table privilege")
	require.NoError(t, bob.Close())
	waitCacheCount(2)

	aliceAgain := connectProxy("issue34806_alice")
	var aliceAgainUser string
	require.NoError(t, aliceAgain.QueryRowContext(ctx, "select current_user()").Scan(&aliceAgainUser))
	require.Contains(t, strings.ToLower(aliceAgainUser), "issue34806_alice")
	require.NoError(t, aliceAgain.QueryRowContext(ctx, "select count(*) from t").Scan(&count))
	require.Equal(t, 1, s.ConnCacheCountForTest(),
		"Alice's reconnect must pop her cached backend")
	require.NoError(t, aliceAgain.Close())
	require.NoError(t, bob.Close())
	time.Sleep(300 * time.Millisecond)
}
