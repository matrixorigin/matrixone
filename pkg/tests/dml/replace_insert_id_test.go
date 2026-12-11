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

package dml

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

// Reuse the shared two-CN fixture; two persisted rows force the real remote
// consumer without introducing a large workload or an additional cluster.
func TestReplaceInsertIDWithRemoteSource(t *testing.T) {
	var fixtureInvalidationErr error
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		peer, err := c.GetCNService(1)
		require.NoError(t, err)
		clusterInventory := clusterservice.GetMOCluster(cn.ServiceID())
		inventory, ok := clusterInventory.(cnWorkStateInventory)
		require.True(t, ok, "CN inventory must support caller-bounded work-state updates")
		refresher, ok := clusterInventory.(clusterservice.AuthoritativeRefresher)
		require.True(t, ok, "CN inventory must support authoritative refresh")
		readinessCtx, cancelReadiness := context.WithTimeout(ctx, 30*time.Second)
		defer cancelReadiness()
		readiness, readinessErr := waitForCNReadiness(
			readinessCtx, cnWorkStatePollInterval, inventory, refresher, cn.ServiceID(), peer.ServiceID())
		cancelReadiness()
		require.NoError(t, readinessErr,
			"last refresh error=%v, admission-ready CNs=%v, normally discoverable CNs=%v",
			readiness.lastRefreshErr, readiness.admissionReady, readiness.normallyDiscoverable)
		db := openRetestSQLDB(t, c)
		defer db.Close()
		name := strings.ToLower(testutils.GetDatabaseName(t))
		defer func() {
			if fixtureInvalidationErr == nil {
				cleanupTestDatabases(t, db, name)
			}
		}()
		execSQLDB(t, ctx, db, "create database "+name)
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		readID := func(stmt string) int64 {
			t.Helper()
			var value int64
			require.NoError(t, conn.QueryRowContext(ctx, stmt).Scan(&value), stmt)
			return value
		}
		exec("use " + name)
		exec("create table src(id int)")
		exec("insert into src values (1), (2)")
		exec("select mo_ctl('dn','flush','" + name + ".src')")
		exec("create table target(id bigint auto_increment primary key, payload int, constraint positive_payload check(payload>0)) auto_increment=700")
		exec("insert into target values (NULL, 700), (2, 2)")
		require.Equal(t, int64(700), readID("select last_insert_id()"))

		runQueries := func() {
			oldForce := plan.GetForceScanOnMultiCN()
			plan.SetForceScanOnMultiCN(true)
			defer plan.SetForceScanOnMultiCN(oldForce)

			const query = "replace into target(id,payload) select id,id from src order by id desc"
			result, err := conn.ExecContext(ctx, query)
			require.NoError(t, err)
			affected, err := result.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(3), affected)
			id, err := result.LastInsertId()
			require.NoError(t, err)
			require.Equal(t, int64(1), id)
			require.Equal(t, int64(700), readID("select last_insert_id()"))

			physical, err := testutils.QueryTextResult(ctx, conn, "explain phyplan verbose "+query)
			require.NoError(t, err)
			require.Regexp(t, `(?m)Scope .*addr:`+regexp.QuoteMeta(readiness.peerAddr)+
				`[^\n]*\n\s+DataSource: `+regexp.QuoteMeta(name+".src")+`\[`, physical.Text)
			require.True(t, hasRemoteReplaceProbe(physical.Text, readiness.peerAddr, name+".target"),
				"target scan, DEDUP and HashBuild must share the remote probe tree:\n%s", physical.Text)

			mixed, err := conn.ExecContext(ctx, "replace into target(id,payload) select case when id=2 then NULL else 1 end,id from src order by src.id desc")
			require.NoError(t, err)
			affected, err = mixed.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(3), affected)
			generated, err := mixed.LastInsertId()
			require.NoError(t, err)
			require.Greater(t, generated, int64(700))
			require.Equal(t, generated, readID("select id from target where id not in (1,2,700)"))
			require.Equal(t, generated, readID("select last_insert_id()"))
			require.Equal(t, int64(3), readID("select count(*) from target where id in (1,2,700)"))

			_, err = conn.ExecContext(ctx, "replace into target(id,payload) select id,-id from src order by src.id desc")
			require.ErrorContains(t, err, "Check constraint 'positive_payload' is violated")
			empty, err := conn.ExecContext(ctx, "replace into target(id,payload) select id,id from src where id>10 order by id desc")
			require.NoError(t, err)
			affected, err = empty.RowsAffected()
			require.NoError(t, err)
			require.Zero(t, affected)
			id, err = empty.LastInsertId()
			require.NoError(t, err)
			require.Zero(t, id)
			require.Equal(t, generated, readID("select last_insert_id()"))
			require.Equal(t, int64(4), readID("select count(*) from target"))
		}

		stateErr := withCNDraining(ctx, inventory, refresher, cn.ServiceID(),
			[]string{cn.ServiceID(), peer.ServiceID()},
			func(err error) { fixtureInvalidationErr = err }, runQueries)
		require.NoError(t, stateErr)
	})
}

// Inspect the probe's own pipeline, then its direct child scopes. Scans and
// HashBuilds elsewhere in the EXPLAIN output do not establish co-location.
func hasRemoteReplaceProbe(physical, peer, target string) bool {
	remoteScope := func(line string) bool {
		return strings.HasPrefix(line, "Scope ") &&
			strings.Contains(line, "(Magic: Remote, addr:"+peer+",")
	}
	lines := strings.Split(physical, "\n")
	for i, line := range lines {
		header := strings.TrimLeft(line, " \t")
		if !remoteScope(header) {
			continue
		}
		probeIndent := len(line) - len(header)
		inProbe, inRemoteChild := true, false
		hasTarget, hasDedup := false, false
		for _, line := range lines[i+1:] {
			text := strings.TrimLeft(line, " \t")
			if text == "" {
				continue
			}
			indent := len(line) - len(text)
			if indent <= probeIndent {
				break
			}
			switch {
			case strings.HasPrefix(text, "PreScopes:"):
				inProbe = false
			case strings.HasPrefix(text, "Scope "):
				inProbe = false
				inRemoteChild = indent == probeIndent+4 && remoteScope(text)
			case inProbe:
				hasTarget = hasTarget || strings.HasPrefix(text, "DataSource: "+target+"[")
				hasDedup = hasDedup || strings.Contains(text, "── dedup join")
			case inRemoteChild && strings.Contains(text, "── hash build"):
				if hasTarget && hasDedup {
					return true
				}
			}
		}
	}
	return false
}
