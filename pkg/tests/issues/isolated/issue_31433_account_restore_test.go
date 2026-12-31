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

package isolated

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestIssue31433RestoreAccountIdentity(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(1))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	open := func(user string) *sql.DB {
		t.Helper()
		db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/", user, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	sys := open("dump")
	require.NoError(t, waitSystemBootstrap(ctx, sys))
	exec := func(db *sql.DB, query string) { t.Helper(); execSQLRequire(t, ctx, db, query) }
	read := func(db *sql.DB, query string) int64 {
		t.Helper()
		var value int64
		require.NoError(t, db.QueryRowContext(ctx, query).Scan(&value))
		return value
	}
	const create = "create account a31433 admin_name 'admin' identified by '111'"
	const id = "select account_id from mo_catalog.mo_account where account_name = 'a31433'"
	exec(sys, create)
	oldID := read(sys, id)
	old := open("a31433#admin#accountadmin")
	exec(old, "create database d31433")
	exec(old, "create table d31433.t as select 1 as n")
	require.NoError(t, old.Close())
	exec(sys, "create snapshot s31433 for account a31433")
	exec(sys, "create pitr p31433 for account a31433 range 2 'h'")
	point := time.Now().Truncate(time.Microsecond)

	// Standalone DROP ACCOUNT succeeds while sys holds account-level recovery
	// objects, keeps the sys snapshot, and marks the sys PITR inactive.
	exec(sys, "drop account a31433")
	require.Zero(t, read(sys, "select count(*) from mo_catalog.mo_account where account_name='a31433'"))
	require.Equal(t, oldID, read(sys, "select obj_id from mo_catalog.mo_snapshots where sname='s31433'"))
	require.Equal(t, oldID, read(sys, "select obj_id from mo_catalog.mo_pitr where pitr_name='p31433'"))
	require.Zero(t, read(sys, "select pitr_status from mo_catalog.mo_pitr where pitr_name='p31433'"))

	restorePitr := func(ts time.Time) string {
		return fmt.Sprintf("restore account a31433 from pitr p31433 '%s'", ts.UTC().Format("2006-01-02 15:04:05.000000 -07:00"))
	}

	// Restoring into an absent target recreates the dropped account via snapshot
	// and via the now-inactive account-level PITR within its retention window.
	exec(sys, "restore account a31433{snapshot='s31433'}")
	restoredID := read(sys, id)
	require.NotEqual(t, oldID, restoredID)
	restored := open("a31433#admin#accountadmin")
	require.EqualValues(t, 1, read(restored, "select n from d31433.t"))
	require.NoError(t, restored.Close())

	exec(sys, "drop account a31433")
	require.Zero(t, read(sys, "select count(*) from mo_catalog.mo_account where account_name='a31433'"))
	exec(sys, restorePitr(point))
	pitrRestoredID := read(sys, id)
	require.NotEqual(t, oldID, pitrRestoredID)
	require.NotEqual(t, restoredID, pitrRestoredID)
	pitrRestored := open("a31433#admin#accountadmin")
	require.EqualValues(t, 1, read(pitrRestored, "select n from d31433.t"))
	require.NoError(t, pitrRestored.Close())

	// Dropping and recreating with the same name allocates a new identity.
	exec(sys, "drop account a31433")
	require.Zero(t, read(sys, "select count(*) from mo_catalog.mo_account where account_name='a31433'"))
	exec(sys, create)
	newID := read(sys, id)
	require.NotEqual(t, oldID, newID)
	require.NotEqual(t, restoredID, newID)
	require.NotEqual(t, pitrRestoredID, newID)
	current := open("a31433#admin#accountadmin")
	exec(current, "create database d31433")
	exec(current, "create table d31433.t as select 2 as n")
	for _, query := range []string{
		"restore account a31433{snapshot='s31433'}",
		"restore account a31433{snapshot='s31433'} to account a31433",
		restorePitr(point),
		// Resolving by name at a later timestamp alone would find the new tenant.
		restorePitr(time.Now()),
	} {
		_, err := sys.ExecContext(ctx, query)
		require.ErrorContains(t, err, "account identity changed", query)
		require.Equal(t, newID, read(sys, id))
		require.EqualValues(t, 2, read(current, "select n from d31433.t"))
	}
	// The retained sys snapshot must not consume the replacement tenant's quota.
	exec(sys, `select mo_feature_registry_upsert('snapshot', 'Snapshot feature', '{"allowed_scope":["account","database","table"]}', true)`)
	exec(sys, fmt.Sprintf("select mo_feature_limit_upsert(%d, 'snapshot', 'account', 1)", newID))
	exec(current, "create snapshot fresh31433 for account")
	require.EqualValues(t, 1, read(current, "select count(*) from mo_catalog.mo_snapshots where sname='fresh31433'"))
	_, err = current.ExecContext(ctx, "create snapshot extra31433 for account")
	require.ErrorContains(t, err, "has reached the limit of 1")
	exec(current, "drop snapshot fresh31433")
	require.NoError(t, current.Close())
	// Old objects must not prevent deleting a different incarnation.
	exec(sys, "drop account a31433")
	exec(sys, "drop pitr p31433")
	exec(sys, "drop snapshot s31433")
}
