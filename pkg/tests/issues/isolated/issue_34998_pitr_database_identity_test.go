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
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/embed"
)

func TestIssue34998CreatePitrDatabaseIdentity(t *testing.T) {
	const (
		accountA       = "acc34998a"
		accountB       = "acc34998b"
		sharedA        = "pitr34998_shared_a"
		sharedB        = "pitr34998_shared_b"
		tenantOnly     = "pitr34998_tenant_only"
		pitrSysA       = "pitr34998_sys_a"
		pitrSysB       = "pitr34998_sys_b"
		pitrTenantA    = "pitr34998_acc_a"
		pitrMissingSys = "pitr34998_missing_sys"
	)

	cluster, err := embed.StartTestCluster(embed.WithCNCount(1))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	open := func(user string) *sql.DB {
		db, openErr := sql.Open("mysql", fmt.Sprintf(
			"%s:111@tcp(127.0.0.1:%d)/", user, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, openErr)
		db.SetMaxOpenConns(1)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	sys := open("dump")
	require.NoError(t, waitSystemBootstrap(ctx, sys))

	var (
		tenantA         *sql.DB
		tenantB         *sql.DB
		cleanupOnce     sync.Once
		cleanupErr      error
		cleanupReported bool
	)
	cleanup := func() {
		cleanupOnce.Do(func() {
			statements := []struct {
				db  *sql.DB
				sql string
			}{
				{sys, "drop pitr if exists " + pitrSysA},
				{sys, "drop pitr if exists " + pitrSysB},
				{sys, "drop pitr if exists " + pitrMissingSys},
				{tenantA, "drop pitr if exists " + pitrTenantA},
				{tenantA, "drop database if exists " + sharedA},
				{tenantA, "drop database if exists " + sharedB},
				{tenantB, "drop database if exists " + sharedA},
				{tenantB, "drop database if exists " + sharedB},
				{tenantB, "drop database if exists " + tenantOnly},
				{sys, "drop database if exists " + sharedA},
				{sys, "drop database if exists " + sharedB},
				{sys, "drop account if exists " + accountA},
				{sys, "drop account if exists " + accountB},
			}
			for _, statement := range statements {
				if statement.db == nil {
					continue
				}
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Minute)
				_, execErr := statement.db.ExecContext(cleanupCtx, statement.sql)
				cleanupCancel()
				if execErr != nil {
					cleanupErr = errors.Join(cleanupErr, fmt.Errorf("%s: %w", statement.sql, execErr))
				}
			}
		})
		if cleanupErr != nil && !cleanupReported {
			cleanupReported = true
			require.NoError(t, cleanupErr)
		}
	}
	defer cleanup()

	execSQLRequire(t, ctx, sys, "create account "+accountA+" admin_name 'admin' identified by '111'")
	execSQLRequire(t, ctx, sys, "create account "+accountB+" admin_name 'admin' identified by '111'")
	tenantA = open(accountA + "#admin#accountadmin")
	tenantB = open(accountB + "#admin#accountadmin")

	// Sys owns the first database before either tenant creates the same name.
	execSQLRequire(t, ctx, sys, "create database "+sharedA)
	execSQLRequire(t, ctx, tenantA, "create database "+sharedA)
	execSQLRequire(t, ctx, tenantB, "create database "+sharedA)

	// Sys owns the last database only after both tenants create the same name.
	execSQLRequire(t, ctx, tenantA, "create database "+sharedB)
	execSQLRequire(t, ctx, tenantB, "create database "+sharedB)
	execSQLRequire(t, ctx, sys, "create database "+sharedB)
	execSQLRequire(t, ctx, tenantB, "create database "+tenantOnly)

	execSQLRequire(t, ctx, sys, "create pitr "+pitrSysA+" for database "+sharedA+" range 1 'h'")
	execSQLRequire(t, ctx, sys, "create pitr "+pitrSysB+" for database "+sharedB+" range 1 'h'")
	execSQLRequire(t, ctx, tenantA, "create pitr "+pitrTenantA+" for database "+sharedA+" range 1 'h'")

	assertIdentity := func(pitrName, wantAccount, wantDatabase string) {
		rows, queryErr := sys.QueryContext(ctx, `select p.account_name, p.database_name, p.obj_id, d.dat_id
			from mo_catalog.mo_pitr p
			join mo_catalog.mo_database d
			  on d.account_id = p.account_id and d.datname = p.database_name
			where p.pitr_name = ?`, pitrName)
		require.NoError(t, queryErr)
		defer rows.Close()
		matches := 0
		for rows.Next() {
			var accountName, databaseName string
			var objectID, databaseID uint64
			require.NoError(t, rows.Scan(&accountName, &databaseName, &objectID, &databaseID))
			require.Equal(t, wantAccount, accountName)
			require.Equal(t, wantDatabase, databaseName)
			require.Equal(t, databaseID, objectID, "stored PITR identity must match the owner's catalog row")
			matches++
		}
		require.NoError(t, rows.Err())
		require.Equal(t, 1, matches)
		t.Logf("verified %s: account=%s database=%s obj_id=dat_id", pitrName, wantAccount, wantDatabase)
	}
	assertIdentity(pitrSysA, "sys", sharedA)
	assertIdentity(pitrSysB, "sys", sharedB)
	assertIdentity(pitrTenantA, accountA, sharedA)

	_, err = sys.ExecContext(ctx, "create pitr "+pitrMissingSys+" for database "+tenantOnly+" range 1 'h'")
	require.ErrorContains(t, err, "database "+tenantOnly+" does not exist")
	var count int
	require.NoError(t, sys.QueryRowContext(ctx,
		"select count(*) from mo_catalog.mo_pitr where pitr_name = ?", pitrMissingSys).Scan(&count))
	require.Zero(t, count, "a failed lookup must not persist PITR metadata")
	t.Logf("verified sys cannot create PITR for tenant-only database %s and stored no metadata", tenantOnly)

	cleanup()
	for _, query := range []string{
		"select count(*) from mo_catalog.mo_pitr where pitr_name like 'pitr34998_%'",
		"select count(*) from mo_catalog.mo_database where datname like 'pitr34998_%'",
		"select count(*) from mo_catalog.mo_account where account_name like 'acc34998%'",
	} {
		require.NoError(t, sys.QueryRowContext(ctx, query).Scan(&count), query)
		require.Zero(t, count, query)
	}
	t.Log("verified cleanup removed all issue 34998 PITRs, databases, and accounts")
}
