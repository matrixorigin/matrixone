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
)

// Exercise frontend alias resolution, nested COPY SQL and physical catalog
// cleanup through independent MySQL connections to the same CN.
func TestTemporaryTableAlter(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxIdleConns(0)
		owner, err := db.Conn(ctx)
		require.NoError(t, err)
		defer owner.Close()
		other, err := db.Conn(ctx)
		require.NoError(t, err)
		defer other.Close()

		exec := func(t *testing.T, conn *sql.Conn, statements ...string) {
			t.Helper()
			for _, statement := range statements {
				_, err := conn.ExecContext(ctx, statement)
				require.NoError(t, err, "%s", statement)
			}
		}
		value := func(t *testing.T, conn *sql.Conn, query string, want int) {
			t.Helper()
			var got int
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&got), "%s", query)
			require.Equal(t, want, got, "%s", query)
		}
		reject := func(t *testing.T, conn *sql.Conn, statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			require.Error(t, err, "%s", statement)
		}
		exec(t, other, "create database temp_alter_wire", "use temp_alter_wire",
			"create table shadowed (id int primary key, permanent_value int)",
			"insert into shadowed values (1, 99)",
			"create table renamed (id int primary key, permanent_value int)",
			"insert into renamed values (2, 98)")
		defer func() {
			// Explicitly release the owner before dropping the backing database.
			_ = owner.Close()
			exec(t, other, "drop database temp_alter_wire")
		}()
		exec(t, owner, "use temp_alter_wire")

		t.Run("columns_and_indexes", func(t *testing.T) {
			exec(t, owner, "create temporary table shadowed (id int primary key, v int)",
				"insert into shadowed values (1, 10),(2, 20)")
			defer func() { _, _ = owner.ExecContext(ctx, "drop temporary table if exists shadowed") }()
			exec(t, owner, "alter table shadowed add column extra int default 7")
			value(t, owner, "select sum(extra) from shadowed", 14)
			exec(t, owner, "alter table shadowed modify column v bigint",
				"alter table shadowed change column v payload bigint",
				"alter table shadowed rename column payload to data_value",
				"alter table shadowed drop column extra",
				"alter table shadowed add index idx_data(data_value)",
				"alter table shadowed add unique key idx_unique(data_value)")
			value(t, owner, "select id from shadowed where data_value=20", 2)
			reject(t, owner, "insert into shadowed values (3, 20)")
			exec(t, owner, "alter table shadowed drop index idx_unique",
				"alter table shadowed drop index idx_data",
				"insert into shadowed values (3, 20)")
			value(t, owner, "select count(*) from shadowed where data_value=20", 2)
			value(t, other, "select permanent_value from shadowed", 99)
			reject(t, other, "select data_value from shadowed")
			exec(t, other, "create temporary table shadowed (id int)",
				"insert into shadowed values (42)")
			value(t, other, "select id from shadowed", 42)
			value(t, owner, "select sum(id) from shadowed", 6)
			exec(t, other, "drop temporary table shadowed")
			value(t, other, "select permanent_value from shadowed", 99)
		})
		t.Run("rename_index_metadata", func(t *testing.T) {
			renameOwner, err := db.Conn(ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, renameOwner.Close()) }()
			// Retire the permanent FK fixture before disconnect cleanup of
			// its shadow. The existing DROP path checks the inbound FK even
			// for the temporary alias.
			defer func() {
				exec(t, other, "drop table if exists rename_child", "drop table if exists indexed_shadow",
					"drop table if exists rename_parent")
			}()
			exec(t, renameOwner, "use temp_alter_wire")
			exec(t, other, "create table rename_parent (id int primary key)",
				"insert into rename_parent values (10)",
				"create table indexed_shadow (id int primary key, v int, key idx_v(v), constraint fk_shadow foreign key(v) references rename_parent(id))",
				"insert into indexed_shadow values (1, 10)",
				"create table rename_child (id int primary key, shadow_id int, constraint fk_child foreign key(shadow_id) references indexed_shadow(id))",
				"insert into rename_child values (1, 1)")

			indexColumns := func(conn *sql.Conn, query string) map[string][]string {
				t.Helper()
				rows, err := conn.QueryContext(ctx, query)
				require.NoError(t, err)
				defer rows.Close()
				columns, err := rows.Columns()
				require.NoError(t, err)
				require.GreaterOrEqual(t, len(columns), 5)
				require.Equal(t, "Key_name", columns[2])
				require.Equal(t, "Column_name", columns[4])
				values := make([]sql.NullString, len(columns))
				dest := make([]any, len(columns))
				for i := range dest {
					dest[i] = &values[i]
				}
				result := make(map[string][]string)
				for rows.Next() {
					require.NoError(t, rows.Scan(dest...))
					require.True(t, values[2].Valid && values[4].Valid)
					result[values[2].String] = append(result[values[2].String], values[4].String)
				}
				require.NoError(t, rows.Err())
				return result
			}
			createDDL := func(table string) string {
				t.Helper()
				var name, ddl string
				require.NoError(t, other.QueryRowContext(ctx, "show create table "+table).Scan(&name, &ddl))
				require.Equal(t, table, name)
				return ddl
			}
			permanentIndexes := indexColumns(other, "show index from indexed_shadow")
			permanentDDL := createDDL("indexed_shadow")
			childDDL := createDDL("rename_child")
			exec(t, renameOwner, "create temporary table indexed_shadow (id int primary key, v int, key idx_v(v))",
				"insert into indexed_shadow values (2, 20)")
			require.Equal(t, map[string][]string{"PRIMARY": {"id"}, "idx_v": {"v"}},
				indexColumns(renameOwner, "show index from indexed_shadow"))
			exec(t, renameOwner, "alter table indexed_shadow rename column v to v2")
			require.Equal(t, map[string][]string{"PRIMARY": {"id"}, "idx_v": {"v2"}},
				indexColumns(renameOwner, "show index from indexed_shadow"))
			exec(t, renameOwner, "alter table indexed_shadow rename column id to id2")
			require.Equal(t, map[string][]string{"PRIMARY": {"id2"}, "idx_v": {"v2"}},
				indexColumns(renameOwner, "show index from indexed_shadow"))
			value(t, renameOwner, "select id2 from indexed_shadow where v2=20", 2)

			require.Equal(t, permanentIndexes, indexColumns(other, "show index from indexed_shadow"))
			require.Equal(t, permanentDDL, createDDL("indexed_shadow"))
			require.Equal(t, childDDL, createDDL("rename_child"))
			value(t, other, "select v from indexed_shadow where id=1", 10)
			value(t, other, "select count(*) from mo_catalog.mo_foreign_keys where db_name='temp_alter_wire' "+
				"and ((table_name='indexed_shadow' and constraint_name='fk_shadow' and column_name='v' "+
				"and refer_table_name='rename_parent' and refer_column_name='id') "+
				"or (table_name='rename_child' and constraint_name='fk_child' and column_name='shadow_id' "+
				"and refer_table_name='indexed_shadow' and refer_column_name='id'))", 2)
			reject(t, other, "insert into indexed_shadow values (3, 999)")
			reject(t, other, "insert into rename_child values (3, 999)")
			exec(t, renameOwner, "create temporary table pk_only (id int primary key)",
				"alter table pk_only rename column id to id2")
			require.Equal(t, map[string][]string{"PRIMARY": {"id2"}}, indexColumns(renameOwner, "show index from pk_only"))
			exec(t, renameOwner, "drop temporary table pk_only")
		})
		t.Run("rename_and_transaction", func(t *testing.T) {
			exec(t, owner, "create temporary table shadowed (id int primary key, v int)",
				"insert into shadowed values (4, 40)")
			defer func() {
				_, _ = owner.ExecContext(ctx, "rollback")
				_, _ = owner.ExecContext(ctx, "drop temporary table if exists shadowed")
				_, _ = owner.ExecContext(ctx, "drop temporary table if exists renamed")
			}()
			exec(t, owner, "begin", "alter table shadowed add column extra int default 5")
			value(t, owner, "select extra from shadowed", 5)
			exec(t, owner, "rollback")
			reject(t, owner, "select extra from shadowed")
			value(t, owner, "select v from shadowed", 40)
			exec(t, owner, "begin", "alter table shadowed add column extra int default 6", "commit")
			value(t, owner, "select extra from shadowed", 6)
			exec(t, owner, "begin", "alter table shadowed rename to renamed")
			value(t, owner, "select v from renamed", 40)
			value(t, owner, "select permanent_value from shadowed", 99)
			exec(t, owner, "rollback")
			value(t, owner, "select v from shadowed", 40)
			value(t, owner, "select permanent_value from renamed", 98)
			exec(t, owner, "begin", "alter table shadowed rename to renamed", "commit")
			value(t, owner, "select extra from renamed", 6)
			exec(t, owner, "begin", "alter table renamed rename to interim",
				"alter table interim add column copied int default 8, rename to final_temp")
			value(t, owner, "select copied from final_temp", 8)
			exec(t, owner, "rollback")
			value(t, owner, "select extra from renamed", 6)
			reject(t, owner, "select * from interim")
			reject(t, owner, "select * from final_temp")
			value(t, other, "select permanent_value from renamed", 98)
			exec(t, owner, "drop temporary table renamed")
			value(t, owner, "select permanent_value from renamed", 98)
		})
		t.Run("allocator_checks_and_failed_copy", func(t *testing.T) {
			exec(t, owner, "create temporary table alloc_temp (id int primary key auto_increment, v int, constraint ck_v check(v > 0), key idx_v(v))",
				"insert into alloc_temp(v) values (10),(20)",
				"alter table alloc_temp add column extra int default 7")
			defer func() { _, _ = owner.ExecContext(ctx, "drop temporary table if exists alloc_temp") }()
			value(t, owner, "select extra from alloc_temp where v=20", 7)
			exec(t, owner, "alter table alloc_temp auto_increment=100", "insert into alloc_temp(v) values (30)")
			value(t, owner, "select id from alloc_temp where v=30", 100)
			reject(t, owner, "insert into alloc_temp(v) values (-1)")
			exec(t, owner, "alter table alloc_temp alter check ck_v not enforced", "insert into alloc_temp(v) values (-1)")
			reject(t, owner, "alter table alloc_temp alter check ck_v enforced")
			exec(t, owner, "delete from alloc_temp where v=-1", "alter table alloc_temp alter check ck_v enforced")
			reject(t, owner, "insert into alloc_temp(v) values (-1)")
			exec(t, owner, "insert into alloc_temp(v) values (300)")
			reject(t, owner, "alter table alloc_temp modify column v tinyint")
			value(t, owner, "select count(*) from alloc_temp where v = 300", 1)
			reject(t, owner, "rename table alloc_temp to should_not_exist")
			exec(t, owner, "create temporary table occupied (id int)")
			reject(t, owner, "alter table alloc_temp rename to occupied")
			exec(t, owner, "drop temporary table occupied")
			value(t, owner, "select count(*) from alloc_temp", 4)
			exec(t, owner, "create temporary table width_temp (s varchar(5))", "insert into width_temp values ('abc')",
				"alter table width_temp modify column s varchar(100)", "insert into width_temp values ('abcdefghij')",
				"alter table width_temp modify column s varchar(120), algorithm=copy")
			value(t, owner, "select sum(length(s)) from width_temp", 13)
			exec(t, owner, "drop temporary table width_temp")
			exec(t, owner, "create temporary table invalid_temp (col1 datetime, col2 blob)",
				"insert into invalid_temp values ('1997-01-13 00:00:00', '342ewfyuehcdeiuopwu4jo3lekwdfhiu48woi3jrdnefrbwui34f')")
			_, err := owner.ExecContext(ctx, "alter table invalid_temp modify col1 float")
			require.ErrorContains(t, err, "currently unsupport change from original type DATETIME to FLOAT")
			_, err = owner.ExecContext(ctx, "alter table invalid_temp modify col2 int")
			require.ErrorContains(t, err, "cast to int, bad value")
			_, err = owner.ExecContext(ctx, "alter table invalid_temp add constraint primary key(col2)")
			require.ErrorContains(t, err, "blob type in primary key")
			exec(t, owner, "drop temporary table invalid_temp")
		})
		t.Run("primary_key_copy_and_cleanup", func(t *testing.T) {
			exec(t, owner, "create temporary table pk_temp (id int not null, v int)",
				"insert into pk_temp values (1, 10),(2, 20)",
				"alter table pk_temp add primary key(id)",
				"alter table pk_temp add index idx_v(v)",
				"alter table pk_temp add column extra int default 9, rename to cleanup_temp")
			value(t, owner, "select sum(extra) from cleanup_temp", 18)
			value(t, owner, "select id from cleanup_temp where v=20", 2)
			reject(t, owner, "insert into cleanup_temp values (1, 30, 9)")
			exec(t, owner, "alter table cleanup_temp drop primary key", "insert into cleanup_temp values (1, 30, 9)")
			value(t, owner, "select count(*) from cleanup_temp where id=1", 2)
			reject(t, other, "select * from cleanup_temp")
			require.NoError(t, owner.Close())
			require.Eventually(t, func() bool {
				var count int
				err := other.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_tables where reldatabase='temp_alter_wire'").Scan(&count)
				return err == nil && count == 2
			}, 15*time.Second, 100*time.Millisecond, "disconnect must remove all temporary roots and indexes")
		})
	})
}
