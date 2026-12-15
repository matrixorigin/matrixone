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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBoundedPickRestoreLevels(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cluster, err := startBasicCluster(ctx, WithCNCount(1), WithDataPath(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	server := fmt.Sprintf("tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
	system, err := sql.Open("mysql", "dump:111@"+server)
	require.NoError(t, err)
	defer system.Close()

	run := func(t *testing.T, db *sql.DB, statements ...string) {
		t.Helper()
		for _, stmt := range statements {
			_, err := db.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
	}
	scopes := []struct {
		name, snapshotScope, restoreSnapshot, pitrScope, restorePitr string
	}{
		{"table", "table pick_scope dst", "restore table pick_scope.dst", "table pick_scope dst", "restore database pick_scope table dst"},
		{"database", "database pick_scope", "restore database pick_scope", "database pick_scope", "restore database pick_scope"},
		{"sys_account", "account sys", "restore account sys", "account", "restore"},
		{"cluster", "cluster", "restore cluster", "cluster", "restore cluster"},
	}
	checkPick := func(t *testing.T, db *sql.DB) {
		t.Helper()
		run(t, db,
			"create snapshot pick_scope_lo for database pick_scope",
			"update pick_scope.src set v=52 where k=2", "insert into pick_scope.src values(3,80)",
			"create snapshot pick_scope_hi for database pick_scope")
		const pick = "data branch pick pick_scope.src into pick_scope.dst between snapshot pick_scope_lo and pick_scope_hi"
		const query = "select group_concat(concat_ws(':',k,v) order by k) from pick_scope.dst"
		for _, mode := range []string{"", " when conflict fail", " when conflict skip"} {
			_, err := db.ExecContext(ctx, pick+mode)
			require.ErrorContains(t, err, "branch history unavailable after restore")
			var rows string
			require.NoError(t, db.QueryRowContext(ctx, query).Scan(&rows))
			require.Equal(t, "1:10", rows)
		}
		run(t, db, pick+" when conflict accept")
		var rows string
		require.NoError(t, db.QueryRowContext(ctx, query).Scan(&rows))
		require.Equal(t, "1:10,2:52,3:80", rows)
		run(t, db, "drop snapshot pick_scope_lo", "drop snapshot pick_scope_hi")
	}
	fixture := func(t *testing.T, db *sql.DB) {
		t.Helper()
		run(t, db, "create database pick_scope")
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		for _, stmt := range []string{
			"begin", "create table pick_scope.root(k int primary key,v int)", "insert into pick_scope.root values(1,10),(2,20)",
			"data branch create table pick_scope.src from pick_scope.root", "data branch create table pick_scope.dst from pick_scope.root",
			"delete from pick_scope.dst where k=2", "commit",
		} {
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
	}

	for _, tc := range scopes {
		for _, method := range []string{"snapshot", "pitr"} {
			t.Run(tc.name+"/"+method, func(t *testing.T) {
				run(t, system, "drop snapshot if exists pick_scope_lo", "drop snapshot if exists pick_scope_hi",
					"drop snapshot if exists pick_scope_state", "drop pitr if exists pick_scope_policy", "drop database if exists pick_scope")
				fixture(t, system)
				if method == "snapshot" {
					run(t, system, "create snapshot pick_scope_state for "+tc.snapshotScope,
						"update pick_scope.dst set v=99 where k=1", tc.restoreSnapshot+" {snapshot=pick_scope_state}",
						"drop snapshot pick_scope_state")
				} else {
					run(t, system, "create pitr pick_scope_policy for "+tc.pitrScope+" range 1 'h'")
					at := time.Now().Format("2006-01-02 15:04:05.999999999")
					run(t, system, "update pick_scope.dst set v=99 where k=1",
						tc.restorePitr+" from pitr pick_scope_policy '"+at+"'", "drop pitr pick_scope_policy")
				}
				checkPick(t, system)
				run(t, system, "drop database pick_scope")
			})
		}
	}

	t.Run("cross_account", func(t *testing.T) {
		run(t, system,
			"create account pick_scope_source admin_name='admin' identified by '111'",
			"create account pick_scope_target admin_name='admin' identified by '111'")
		source, err := sql.Open("mysql", "pick_scope_source#admin#accountadmin:111@"+server)
		require.NoError(t, err)
		defer source.Close()
		target, err := sql.Open("mysql", "pick_scope_target#admin#accountadmin:111@"+server)
		require.NoError(t, err)
		defer target.Close()
		fixture(t, source)
		run(t, system, "create snapshot pick_scope_state for cluster",
			"restore account pick_scope_source {snapshot=pick_scope_state} to account pick_scope_target",
			"drop snapshot pick_scope_state")
		checkPick(t, target)
		run(t, system, "create pitr pick_scope_policy for cluster range 1 'h'")
		at := time.Now().Format("2006-01-02 15:04:05.999999999")
		run(t, system, "restore account pick_scope_target from pitr pick_scope_policy '"+at+"' pick_scope_source",
			"drop pitr pick_scope_policy")
		checkPick(t, target)
		run(t, system, "drop account pick_scope_target", "drop account pick_scope_source")
	})
}
