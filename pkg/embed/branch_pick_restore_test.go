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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBoundedPickRestoreProtection(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		ctx := t.Context()
		run := func(statements ...string) {
			t.Helper()
			for _, statement := range statements {
				_, err := db.ExecContext(ctx, statement)
				require.NoError(t, err, statement)
			}
		}
		checkRows := func(table, want string) {
			t.Helper()
			var rows string
			require.NoError(t, db.QueryRowContext(ctx,
				"select coalesce(group_concat(concat_ws(':',k,v) order by k),'') from "+table).Scan(&rows))
			require.Equal(t, want, rows)
		}
		run("create database pick_independent",
			"create table pick_independent.old_fail(k int primary key,v int)",
			"create table pick_independent.old_skip(k int primary key,v int)",
			"create database pick_restored",
			"begin",
			"create table pick_restored.root(k int primary key,v int)",
			"insert into pick_restored.root values(1,10),(2,20)",
			"data branch create table pick_restored.src from pick_restored.root",
			"data branch create table pick_restored.dst from pick_restored.root",
			"delete from pick_restored.dst where k=2",
			"commit",
			"data branch create table pick_independent.linked from pick_restored.root",
			"delete from pick_independent.linked where k=2",
			"create snapshot pick_restore_state for database pick_restored",
			"drop database pick_restored",
			"restore database pick_restored {snapshot=pick_restore_state}",
			"create table pick_restored.ordinary_clone clone pick_restored.src",
			"alter table pick_restored.src modify column v int, algorithm=copy",
			"create table pick_restored.fresh_fail(k int primary key,v int)",
			"create table pick_restored.fresh_skip(k int primary key,v int)",
			"alter table pick_restored.src modify column v int, algorithm=copy",
			"create snapshot pick_restore_lo for account sys",
			"update pick_restored.src set v=52 where k=2",
			"insert into pick_restored.src values(3,80)",
			"create snapshot pick_restore_hi for account sys")
		const pick = "data branch pick pick_restored.src into pick_restored."
		const window = " between snapshot pick_restore_lo and pick_restore_hi"
		for _, mode := range []string{"", " when conflict fail", " when conflict skip"} {
			_, err := db.ExecContext(ctx, pick+"dst"+window+mode)
			checkRows("pick_restored.dst", "1:10")
			require.ErrorContains(t, err, "branch history unavailable after restore")
		}
		for _, tc := range []struct{ table, mode string }{
			{"old_fail", ""},
			{"old_skip", " when conflict skip"},
		} {
			table := "pick_independent." + tc.table
			run("data branch pick pick_restored.src into " + table + window + tc.mode)
			checkRows(table, "2:52,3:80")
		}
		_, err = db.ExecContext(ctx, "data branch pick pick_restored.src into pick_independent.linked"+window+" when conflict skip")
		require.ErrorContains(t, err, "branch history unavailable after restore")
		checkRows("pick_independent.linked", "1:10")
		run(pick + "ordinary_clone" + window + " when conflict skip")
		checkRows("pick_restored.ordinary_clone", "1:10,2:20,3:80")
		run(pick+"fresh_fail"+window, pick+"fresh_skip"+window+" when conflict skip")
		checkRows("pick_restored.fresh_fail", "2:52,3:80")
		checkRows("pick_restored.fresh_skip", "2:52,3:80")
		run(pick + "dst" + window + " when conflict accept")
		checkRows("pick_restored.dst", "1:10,2:52,3:80")
		run("drop snapshot pick_restore_hi", "drop snapshot pick_restore_lo",
			"drop snapshot pick_restore_state", "drop database pick_restored", "drop database pick_independent")
	})
}
