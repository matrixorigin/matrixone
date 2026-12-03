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
	RunBaseClusterTests(t, func(cluster Cluster) {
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
		tableID := func(name string, wantOwner uint32) uint64 {
			t.Helper()
			var id uint64
			var owner uint32
			err := conn.QueryRowContext(ctx, "select rel_id, owner from mo_catalog.mo_tables where account_id=0 and reldatabase='test_alter_owner' and relname=?", name).Scan(&id, &owner)
			require.NoError(t, err)
			require.Equal(t, wantOwner, owner, name)
			return id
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
		defer exec("drop database test_alter_owner")
		exec("use test_alter_owner")
		withOwnerHint("create table original (a int)")
		id := tableID("original", storedOwner)
		exec("alter table original rename to renamed")
		require.Equal(t, id, tableID("renamed", storedOwner))
		exec("alter table renamed algorithm=copy, add column b int")
		require.NotEqual(t, id, tableID("renamed", storedOwner))
		for _, stmt := range []string{
			"alter table renamed rename column a to value_col",
			"alter table renamed modify column value_col bigint",
			"alter table renamed add index idx_value (value_col)",
		} {
			exec(stmt)
			tableID("renamed", storedOwner)
		}

		id = tableID("renamed", storedOwner)
		tx, err := conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		_, err = tx.ExecContext(ctx, "alter table renamed algorithm=copy, add column discarded int")
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
		require.Equal(t, id, tableID("renamed", storedOwner))

		// Zero is a real owner, including when a surrounding DDL supplies a different hint.
		exec("create table admin_owned (a int)")
		id = tableID("admin_owned", 0)
		withOwnerHint("alter table admin_owned rename to still_admin_owned")
		require.Equal(t, id, tableID("still_admin_owned", 0))
	})
}
