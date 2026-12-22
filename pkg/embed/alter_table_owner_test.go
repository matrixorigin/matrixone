// Copyright 2021-2024 Matrix Origin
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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

func TestAlterPreservesTableOwner(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		type tableIDs struct{ physical, logical uint64 }
		identity := func(name string, wantOwner uint32) tableIDs {
			t.Helper()
			var id tableIDs
			var owner uint32
			err := conn.QueryRowContext(ctx, `select rel_id, rel_logical_id, owner from mo_catalog.mo_tables
				where account_id=0 and reldatabase='test_alter_owner' and relname=?`, name).Scan(&id.physical, &id.logical, &owner)
			require.NoError(t, err)
			require.NotZero(t, id.logical, name)
			require.Equal(t, wantOwner, owner, name)
			return id
		}
		replaced := func(before, after tableIDs) {
			t.Helper()
			require.NotEqual(t, before.physical, after.physical)
			require.Equal(t, before.logical, after.logical)
		}
		rollback := func(stmt string) {
			t.Helper()
			tx, err := conn.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer tx.Rollback()
			_, err = tx.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
			require.NoError(t, tx.Rollback())
		}
		cleanup := func(stmt string) {
			t.Helper()
			cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer stop()
			_, err := db.ExecContext(cleanupCtx, stmt)
			require.NoError(t, err, stmt)
		}
		// Restore can supply a catalog owner independently of the administrative execution identity.
		const storedOwner uint32 = 37
		withOwnerHint := func(stmt string) {
			t.Helper()
			ddlCtx := defines.AttachDDLOwnerRoleId(defines.AttachAccountId(ctx, 0), storedOwner)
			res, err := cn.RawService().(cnservice.Service).GetSQLExecutor().Exec(ddlCtx, stmt,
				executor.Options{}.WithDatabase("test_alter_owner").WithWaitCommittedLogApplied())
			require.NoError(t, err, stmt)
			res.Close()
		}

		exec("create database test_alter_owner")
		defer cleanup("drop database if exists test_alter_owner")
		exec("use test_alter_owner")
		withOwnerHint("create table original (a int)")
		id := identity("original", storedOwner)
		exec("alter table original rename to renamed")
		require.Equal(t, id, identity("renamed", storedOwner))
		exec("alter table renamed algorithm=copy, add column b int")
		replaced(id, identity("renamed", storedOwner))
		for _, stmt := range []string{
			"alter table renamed rename column a to value_col",
			"alter table renamed modify column value_col bigint",
			"alter table renamed add index idx_value (value_col)",
		} {
			exec(stmt)
			identity("renamed", storedOwner)
		}

		id = identity("renamed", storedOwner)
		rollback("alter table renamed algorithm=copy, add column discarded int")
		require.Equal(t, id, identity("renamed", storedOwner))

		// Zero is a real owner, including when a surrounding DDL supplies a different hint.
		exec("create table admin_owned (a int)")
		id = identity("admin_owned", 0)
		withOwnerHint("alter table admin_owned rename to still_admin_owned")
		require.Equal(t, id, identity("still_admin_owned", 0))

		// TRUNCATE recreates the table directly from its SHOW CREATE output.
		id = identity("renamed", storedOwner)
		exec("insert into renamed (value_col) values (23)")
		exec("truncate table renamed")
		truncated := identity("renamed", storedOwner)
		replaced(id, truncated)
		var index tableIDs
		err = conn.QueryRowContext(ctx, `select t.rel_id, t.rel_logical_id from mo_catalog.mo_tables t
			join mo_catalog.mo_indexes i on i.index_table_name=t.relname
			where i.table_id=? and i.name='idx_value' and t.account_id=0 and t.reldatabase='test_alter_owner'`,
			truncated.physical).Scan(&index.physical, &index.logical)
		require.NoError(t, err)
		require.Equal(t, index.physical, index.logical)
		require.NotEqual(t, truncated.logical, index.logical)
		var rows int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from renamed").Scan(&rows))
		require.Zero(t, rows)

		withOwnerHint("create table items (id int primary key) partition by hash(id) partitions 2")
		exec("insert into items values (7)")
		exec("create role test_alter_owner_reader")
		defer cleanup("drop role if exists test_alter_owner_reader")
		exec("grant select on table test_alter_owner.items to test_alter_owner_reader")
		checkPartitions := func(parent tableIDs, count int) {
			t.Helper()
			var children, distinctIDs, ownIDs int
			err := conn.QueryRowContext(ctx, `select count(*), count(distinct t.rel_logical_id),
				count(case when t.rel_id=t.rel_logical_id then 1 end)
				from mo_catalog.mo_partition_tables p join mo_catalog.mo_tables t on t.rel_id=p.partition_id
				where p.primary_table_id=? and t.account_id=0 and t.reldatabase='test_alter_owner'`, parent.physical).
				Scan(&children, &distinctIDs, &ownIDs)
			require.NoError(t, err)
			require.Equal(t, count, children)
			require.Equal(t, count, distinctIDs)
			require.Equal(t, count, ownIDs)
			var rows, value int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*), min(id) from items").Scan(&rows, &value))
			require.Equal(t, 1, rows)
			require.Equal(t, 7, value)
		}
		checkGrant := func(logicalID uint64, want int) {
			t.Helper()
			var grants int
			err := conn.QueryRowContext(ctx, `select count(*) from mo_catalog.mo_role_privs
				where role_name='test_alter_owner_reader' and obj_type='table' and obj_id=?`, logicalID).Scan(&grants)
			require.NoError(t, err)
			require.Equal(t, want, grants)
		}
		parent := identity("items", storedOwner)
		checkPartitions(parent, 2)
		checkGrant(parent.logical, 1)
		const redefine = "alter table items partition by hash(id) partitions 3"
		rollback(redefine)
		require.Equal(t, parent, identity("items", storedOwner))
		checkPartitions(parent, 2)
		checkGrant(parent.logical, 1)
		exec(redefine)
		next := identity("items", storedOwner)
		replaced(parent, next)
		checkPartitions(next, 3)
		checkGrant(next.logical, 1)
		exec("drop table items")
		checkGrant(next.logical, 0)
	})
}

func TestAlterPreservesTableOwnerPrivileges(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		system := recoverySQLClient(t, cn)
		defer system.Close()
		exec := func(db *sql.DB, stmt string) {
			t.Helper()
			_, err := db.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}

		const account = "alter_owner_privileges"
		exec(system, "create account "+account+" admin_name 'admin' identified by '111'")
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer stop()
			_, err := system.ExecContext(cleanupCtx, "drop account "+account)
			require.NoError(t, err)
		}()

		admin := recoverySQLClientWithUser(t, cn, account+"#admin")
		defer admin.Close()
		for _, stmt := range []string{
			"create database owner_acl",
			"create role table_owner, table_reader",
			"grant connect on account * to table_owner, table_reader",
			"grant create table on database owner_acl to table_owner",
			"create user owner_user identified by '111' default role table_owner",
			"create user reader_user identified by '111' default role table_reader",
		} {
			exec(admin, stmt)
		}

		owner := recoverySQLClientWithUser(t, cn, account+"#owner_user#table_owner")
		defer owner.Close()
		reader := recoverySQLClientWithUser(t, cn, account+"#reader_user#table_reader")
		defer reader.Close()

		exec(owner, "create table owner_acl.items (id int primary key, payload int)")
		exec(admin, "insert into owner_acl.items values (7, 8)")
		exec(admin, "grant select on table owner_acl.items to table_reader")

		checkPrivileges := func(stage string) {
			t.Helper()
			// The owner has no explicit DROP privilege. Roll back the authorized
			// DROP so the next ALTER sees the same table and grants.
			tx, err := owner.BeginTx(ctx, nil)
			require.NoError(t, err, stage)
			defer tx.Rollback()
			_, err = tx.ExecContext(ctx, "drop table owner_acl.items")
			require.NoError(t, err, stage)
			require.NoError(t, tx.Rollback(), stage)

			var id int
			require.NoError(t, reader.QueryRowContext(ctx, "select id from owner_acl.items").Scan(&id), stage)
			require.Equal(t, 7, id, stage)
			_, err = reader.ExecContext(ctx, "drop table owner_acl.items")
			require.ErrorContains(t, err, "do not have privilege", stage)
		}
		checkPrivileges("before ALTER")

		for _, stmt := range []string{
			"alter table owner_acl.items algorithm=inplace, add index idx_payload (payload)",
			"alter table owner_acl.items algorithm=copy, add column extra int",
		} {
			exec(admin, stmt)
			checkPrivileges(stmt)
		}
	})
}
