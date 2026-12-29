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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestRestoredDatabaseBranchLineage(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx := t.Context()
		db := openRetestSQLDB(t, c)
		defer db.Close()
		defer cleanupTestDatabases(t, db, "b33954_copy", "b33954_src")

		defer execSQLDB(t, ctx, db, "drop snapshot if exists b33954_snap")
		execSQLDB(t, ctx, db, "create database b33954_src")
		execSQLDB(t, ctx, db, "create table b33954_src.t(id int primary key)")
		execSQLDB(t, ctx, db, "insert into b33954_src.t values(1)")
		execSQLDB(t, ctx, db, "create table b33954_src.rebuilt(id int primary key)")
		execSQLDB(t, ctx, db, "insert into b33954_src.rebuilt values(2)")
		execSQLDB(t, ctx, db, "data branch create database b33954_copy from b33954_src")
		execSQLDB(t, ctx, db, "truncate table b33954_copy.rebuilt")
		execSQLDB(t, ctx, db, "insert into b33954_copy.rebuilt values(3)")
		execSQLDB(t, ctx, db, "create snapshot b33954_snap for database b33954_copy")
		execSQLDB(t, ctx, db, "data branch delete database b33954_copy")
		execSQLDB(t, ctx, db, "restore database b33954_copy{snapshot='b33954_snap'}")
		require.Equal(t, [][]string{{"1"}}, queryStringRows(t, ctx, db, "select id from b33954_copy.t"))
		const child = "(select rel_id from mo_catalog.mo_tables where reldatabase='b33954_copy' and relname='t')"
		const parent = "(select rel_id from mo_catalog.mo_tables where reldatabase='b33954_src' and relname='t')"
		lineage := queryStringRows(t, ctx, db, "select count(*) from mo_catalog.mo_branch_metadata where table_id="+child+" and p_table_id="+parent+" and level='database' and table_deleted=false")
		protection := queryStringRows(t, ctx, db, "select count(*) from mo_catalog.mo_snapshots where kind='branch' and sname=concat('__mo_branch_',"+child+") and obj_id="+parent)
		t.Logf("lineage=%v protection=%v", lineage, protection)
		require.Equal(t, [][]string{{"1"}}, lineage)
		require.Equal(t, [][]string{{"1"}}, protection)
		require.Equal(t, [][]string{{"3"}}, queryStringRows(t, ctx, db, "select id from b33954_copy.rebuilt"))
		require.Equal(t, [][]string{{"1"}}, queryStringRows(t, ctx, db, "select count(*) from mo_catalog.mo_branch_metadata where table_id=(select rel_id from mo_catalog.mo_tables where reldatabase='b33954_copy' and relname='rebuilt') and level='truncate:database' and table_deleted=false"))
		// TRUNCATE introduces a new physical child. Its ordinary branch
		// ancestor still owns the protection for the original source.
		const ancestorProtection = "select count(*) from mo_catalog.mo_snapshots where kind='branch' and obj_id=(select rel_id from mo_catalog.mo_tables where reldatabase='b33954_src' and relname='rebuilt')"
		require.Equal(t, [][]string{{"1"}}, queryStringRows(t, ctx, db, ancestorProtection))
		execSQLDB(t, ctx, db, "data branch delete database b33954_copy")
		require.Equal(t, [][]string{{"0"}}, queryStringRows(t, ctx, db, ancestorProtection))
		execSQLDB(t, ctx, db, "drop database b33954_src")
	})
}
