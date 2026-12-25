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
		t.Run("cross_schema_rename", func(t *testing.T) {
			exec(t, other, "create database temp_alter_other",
				"create table temp_alter_wire.cross_perm (id int primary key, permanent_value int)",
				"insert into temp_alter_wire.cross_perm values (1, 777)")
			defer func() {
				for _, tbl := range []string{
					"temp_alter_wire.cross_temp",
					"temp_alter_wire.cross_perm",
					"temp_alter_wire.cross_copy_temp",
					"temp_alter_wire.cross_ok",
					"temp_alter_wire.u_same",
					"temp_alter_wire.u_qual",
					"temp_alter_wire.u_folded",
					"temp_alter_wire.u_copy_qual",
				} {
					_, _ = owner.ExecContext(ctx, "drop temporary table if exists "+tbl)
				}
				_, _ = owner.ExecContext(ctx, "use temp_alter_wire")
				exec(t, other, "drop table if exists temp_alter_wire.cross_perm",
					"drop database if exists temp_alter_other")
			}()

			t.Run("standalone_cross_schema_rejected", func(t *testing.T) {
				exec(t, owner, "use temp_alter_wire",
					"create temporary table temp_alter_wire.cross_temp (id int primary key, v int)",
					"insert into temp_alter_wire.cross_temp values (1, 10),(2, 20)")
				defer func() {
					_, _ = owner.ExecContext(ctx, "drop temporary table if exists temp_alter_wire.cross_temp")
					_, _ = owner.ExecContext(ctx, "drop temporary table if exists temp_alter_wire.cross_perm")
					_, _ = owner.ExecContext(ctx, "use temp_alter_wire")
				}()
				reject(t, owner, "alter table temp_alter_wire.cross_temp rename to temp_alter_other.cross_perm")
				reject(t, owner, "alter table temp_alter_wire.cross_temp rename as temp_alter_other.cross_perm")
				reject(t, owner, "alter table temp_alter_wire.cross_temp rename to temp_alter_other.cross_temp")
				reject(t, owner, "alter table temp_alter_wire.cross_temp rename to temp_alter_other.cross_perm, algorithm=inplace")
				reject(t, owner, "alter table temp_alter_wire.cross_temp rename to temp_alter_other.cross_perm, algorithm=copy")
				exec(t, owner, "use temp_alter_other")
				reject(t, owner, "alter table temp_alter_wire.cross_temp rename to temp_alter_other.cross_perm")
				value(t, owner, "select sum(v) from temp_alter_wire.cross_temp", 30)
				value(t, owner, "select permanent_value from temp_alter_wire.cross_perm", 777)
				value(t, other, "select permanent_value from temp_alter_wire.cross_perm", 777)
				reject(t, owner, "select * from temp_alter_other.cross_perm")
				reject(t, owner, "select * from temp_alter_other.cross_temp")
			})

			t.Run("copy_cross_schema_rejected", func(t *testing.T) {
				exec(t, owner, "use temp_alter_wire",
					"create temporary table temp_alter_wire.cross_copy_temp (id int primary key, v int)",
					"insert into temp_alter_wire.cross_copy_temp values (1, 15),(2, 25)")
				defer func() {
					_, _ = owner.ExecContext(ctx, "drop temporary table if exists temp_alter_wire.cross_copy_temp")
					_, _ = owner.ExecContext(ctx, "drop temporary table if exists temp_alter_wire.cross_perm")
				}()
				reject(t, owner, "alter table temp_alter_wire.cross_copy_temp add column extra int default 9, rename to temp_alter_other.cross_perm")
				reject(t, owner, "alter table temp_alter_wire.cross_copy_temp add column extra int default 9, rename to temp_alter_other.cross_copy_temp")
				reject(t, owner, "select extra from temp_alter_wire.cross_copy_temp")
				value(t, owner, "select sum(v) from temp_alter_wire.cross_copy_temp", 40)
				value(t, owner, "select permanent_value from temp_alter_wire.cross_perm", 777)
				reject(t, owner, "select * from temp_alter_other.cross_perm")
			})

			t.Run("unqualified_and_same_schema_succeed", func(t *testing.T) {
				exec(t, owner, "use temp_alter_other",
					"create temporary table temp_alter_wire.cross_ok (id int primary key, v int)",
					"insert into temp_alter_wire.cross_ok values (1, 11),(2, 22)")
				defer func() {
					for _, tbl := range []string{
						"temp_alter_wire.cross_ok",
						"temp_alter_wire.u_same",
						"temp_alter_wire.u_qual",
						"temp_alter_wire.u_folded",
						"temp_alter_wire.u_copy_qual",
					} {
						_, _ = owner.ExecContext(ctx, "drop temporary table if exists "+tbl)
					}
					_, _ = owner.ExecContext(ctx, "use temp_alter_wire")
				}()
				exec(t, owner, "alter table temp_alter_wire.cross_ok rename to u_same")
				value(t, owner, "select sum(v) from temp_alter_wire.u_same", 33)
				reject(t, owner, "select * from temp_alter_wire.cross_ok")
				reject(t, owner, "select * from temp_alter_other.u_same")

				exec(t, owner, "alter table temp_alter_wire.u_same rename to temp_alter_wire.u_qual")
				value(t, owner, "select sum(v) from temp_alter_wire.u_qual", 33)
				reject(t, owner, "select * from temp_alter_wire.u_same")

				exec(t, owner, "alter table temp_alter_wire.u_qual rename to TEMP_ALTER_WIRE.u_folded")
				value(t, owner, "select sum(v) from temp_alter_wire.u_folded", 33)
				reject(t, owner, "select * from temp_alter_wire.u_qual")

				exec(t, owner, "alter table temp_alter_wire.u_folded add column extra int default 5, rename to temp_alter_wire.u_copy_qual")
				value(t, owner, "select sum(extra) from temp_alter_wire.u_copy_qual", 10)
				value(t, owner, "select sum(v) from temp_alter_wire.u_copy_qual", 33)
				reject(t, owner, "select * from temp_alter_wire.u_folded")
				reject(t, owner, "select * from temp_alter_other.u_copy_qual")
			})
		})
		t.Run("mode2_distinct_case_databases", func(t *testing.T) {
			var origLower int
			require.NoError(t, other.QueryRowContext(ctx, "select @@global.lower_case_table_names").Scan(&origLower))
			var mode2Owner, mode2Other *sql.Conn
			defer func() {
				if mode2Owner != nil {
					_ = mode2Owner.Close()
				}
				if mode2Other != nil {
					_ = mode2Other.Close()
				}
				_, _ = other.ExecContext(ctx, "set global lower_case_table_names = 0")
				if cleanupConn, err := db.Conn(ctx); err == nil {
					for _, stmt := range []string{
						"drop database if exists r4_case",
						"drop database if exists R4_CASE",
						"drop database if exists r4_single",
					} {
						_, _ = cleanupConn.ExecContext(ctx, stmt)
					}
					_ = cleanupConn.Close()
				}
				exec(t, other, fmt.Sprintf("set global lower_case_table_names = %d", origLower))
			}()

			exec(t, other, "set global lower_case_table_names = 0")
			mode0Conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer func() { _ = mode0Conn.Close() }()
			value(t, mode0Conn, "select @@lower_case_table_names", 0)
			exec(t, mode0Conn,
				"create database r4_case",
				"create database R4_CASE",
				"create database r4_single",
				"create table r4_case.u (id int primary key, permanent_value int)",
				"insert into r4_case.u values (1, 777)")
			require.NoError(t, mode0Conn.Close())

			var lowerID, upperID uint64
			require.NoError(t, other.QueryRowContext(ctx,
				"select dat_id from mo_catalog.mo_database where datname = 'r4_case'").Scan(&lowerID))
			require.NoError(t, other.QueryRowContext(ctx,
				"select dat_id from mo_catalog.mo_database where datname = 'R4_CASE'").Scan(&upperID))
			require.NotZero(t, lowerID)
			require.NotZero(t, upperID)
			require.NotEqual(t, lowerID, upperID)

			exec(t, other, "set global lower_case_table_names = 2")
			mode2Owner, err = db.Conn(ctx)
			require.NoError(t, err)
			mode2Other, err = db.Conn(ctx)
			require.NoError(t, err)
			value(t, mode2Owner, "select @@lower_case_table_names", 2)
			value(t, mode2Other, "select @@lower_case_table_names", 2)

			t.Run("standalone_rejected", func(t *testing.T) {
				exec(t, mode2Owner,
					"create temporary table r4_case.t (id int primary key, v int)",
					"insert into r4_case.t values (1, 11),(2, 22)")
				defer func() {
					_, _ = mode2Owner.ExecContext(ctx, "drop temporary table if exists r4_case.t")
					_, _ = mode2Owner.ExecContext(ctx, "drop temporary table if exists r4_case.u")
				}()
				reject(t, mode2Owner, "alter table r4_case.t rename to R4_CASE.u")
				reject(t, mode2Owner, "alter table r4_case.t rename to R4_CASE.t")
				value(t, mode2Owner, "select sum(v) from r4_case.t", 33)
				value(t, mode2Owner, "select permanent_value from r4_case.u", 777)
				value(t, mode2Other, "select permanent_value from r4_case.u", 777)
				reject(t, mode2Owner, "select * from R4_CASE.u")
			})

			t.Run("copy_rejected", func(t *testing.T) {
				exec(t, mode2Owner,
					"create temporary table r4_case.t_copy (id int primary key, v int)",
					"insert into r4_case.t_copy values (1, 13),(2, 27)")
				defer func() {
					_, _ = mode2Owner.ExecContext(ctx, "drop temporary table if exists r4_case.t_copy")
					_, _ = mode2Owner.ExecContext(ctx, "drop temporary table if exists r4_case.u")
				}()
				reject(t, mode2Owner, "alter table r4_case.t_copy add column extra int default 5, rename to R4_CASE.u")
				reject(t, mode2Owner, "select extra from r4_case.t_copy")
				value(t, mode2Owner, "select sum(v) from r4_case.t_copy", 40)
				value(t, mode2Owner, "select permanent_value from r4_case.u", 777)
				value(t, mode2Other, "select permanent_value from r4_case.u", 777)
				reject(t, mode2Owner, "select * from R4_CASE.u")
			})

			t.Run("single_db_folded_spelling_succeeds", func(t *testing.T) {
				exec(t, mode2Owner,
					"create temporary table r4_single.t_ok (id int primary key, v int)",
					"insert into r4_single.t_ok values (1, 14),(2, 26)")
				defer func() {
					for _, tbl := range []string{
						"r4_single.t_ok",
						"r4_single.u_folded",
						"r4_single.u_copy_folded",
					} {
						_, _ = mode2Owner.ExecContext(ctx, "drop temporary table if exists "+tbl)
					}
				}()
				exec(t, mode2Owner, "alter table r4_single.t_ok rename to R4_SINGLE.u_folded")
				value(t, mode2Owner, "select sum(v) from r4_single.u_folded", 40)
				reject(t, mode2Owner, "select * from r4_single.t_ok")

				exec(t, mode2Owner, "alter table r4_single.u_folded add column extra int default 3, rename to R4_SINGLE.u_copy_folded")
				value(t, mode2Owner, "select sum(extra) from r4_single.u_copy_folded", 6)
				value(t, mode2Owner, "select sum(v) from r4_single.u_copy_folded", 40)
				reject(t, mode2Owner, "select * from r4_single.u_folded")
			})
		})
		t.Run("mode2_prepared_distinct_case_databases", func(t *testing.T) {
			var origLower int
			require.NoError(t, other.QueryRowContext(ctx, "select @@global.lower_case_table_names").Scan(&origLower))
			var mode0Admin, mode2Owner *sql.Conn
			defer func() {
				if mode2Owner != nil {
					_ = mode2Owner.Close()
				}
				if mode0Admin != nil {
					_ = mode0Admin.Close()
				}
				_, _ = other.ExecContext(ctx, "set global lower_case_table_names = 0")
				if cleanupConn, err := db.Conn(ctx); err == nil {
					for _, stmt := range []string{
						"drop database if exists r5_prep",
						"drop database if exists R5_PREP",
						"drop database if exists r5_prep_copy",
						"drop database if exists R5_PREP_COPY",
						"drop database if exists r5_prep_single",
					} {
						_, _ = cleanupConn.ExecContext(ctx, stmt)
					}
					_ = cleanupConn.Close()
				}
				exec(t, other, fmt.Sprintf("set global lower_case_table_names = %d", origLower))
			}()

			exec(t, other, "set global lower_case_table_names = 0")
			var err error
			mode0Admin, err = db.Conn(ctx)
			require.NoError(t, err)
			value(t, mode0Admin, "select @@lower_case_table_names", 0)
			exec(t, mode0Admin,
				"create database r5_prep",
				"create table r5_prep.u (id int primary key, permanent_value int)",
				"insert into r5_prep.u values (1, 777)",
				"create database r5_prep_copy",
				"create table r5_prep_copy.u (id int primary key, permanent_value int)",
				"insert into r5_prep_copy.u values (1, 777)",
				"create database r5_prep_single")

			exec(t, other, "set global lower_case_table_names = 2")
			mode2Owner, err = db.Conn(ctx)
			require.NoError(t, err)
			value(t, mode2Owner, "select @@lower_case_table_names", 2)

			t.Run("standalone_execute_rejected_after_create_db", func(t *testing.T) {
				exec(t, mode2Owner,
					"create temporary table r5_prep.t (id int primary key, v int)",
					"insert into r5_prep.t values (1, 11),(2, 22)")
				defer func() {
					_, _ = mode2Owner.ExecContext(ctx, "deallocate prepare p_r5_standalone")
					_, _ = mode2Owner.ExecContext(ctx, "drop temporary table if exists r5_prep.t")
					_, _ = mode2Owner.ExecContext(ctx, "drop temporary table if exists r5_prep.u")
				}()
				exec(t, mode2Owner, "prepare p_r5_standalone from 'alter table r5_prep.t rename to R5_PREP.u'")
				exec(t, mode0Admin, "create database R5_PREP")

				var lowerID, upperID uint64
				require.NoError(t, mode2Owner.QueryRowContext(ctx,
					"select dat_id from mo_catalog.mo_database where datname = 'r5_prep'").Scan(&lowerID))
				require.NoError(t, mode2Owner.QueryRowContext(ctx,
					"select dat_id from mo_catalog.mo_database where datname = 'R5_PREP'").Scan(&upperID))
				require.NotZero(t, lowerID)
				require.NotZero(t, upperID)
				require.NotEqual(t, lowerID, upperID)

				_, err := mode2Owner.ExecContext(ctx, "execute p_r5_standalone")
				require.ErrorContains(t, err, "not yet implemented")
				value(t, mode2Owner, "select sum(v) from r5_prep.t", 33)
				value(t, mode2Owner, "select permanent_value from r5_prep.u", 777)
				value(t, mode0Admin, "select permanent_value from r5_prep.u", 777)
				reject(t, mode2Owner, "select * from R5_PREP.u")
			})

			t.Run("copy_execute_rejected_after_create_db", func(t *testing.T) {
				exec(t, mode2Owner,
					"create temporary table r5_prep_copy.t (id int primary key, v int)",
					"insert into r5_prep_copy.t values (1, 11),(2, 22)")
				defer func() {
					_, _ = mode2Owner.ExecContext(ctx, "deallocate prepare p_r5_copy")
					_, _ = mode2Owner.ExecContext(ctx, "drop temporary table if exists r5_prep_copy.t")
					_, _ = mode2Owner.ExecContext(ctx, "drop temporary table if exists r5_prep_copy.u")
				}()
				exec(t, mode2Owner, "prepare p_r5_copy from 'alter table r5_prep_copy.t add column extra int default 5, rename to R5_PREP_COPY.u'")
				exec(t, mode0Admin, "create database R5_PREP_COPY")

				var lowerID, upperID uint64
				require.NoError(t, mode2Owner.QueryRowContext(ctx,
					"select dat_id from mo_catalog.mo_database where datname = 'r5_prep_copy'").Scan(&lowerID))
				require.NoError(t, mode2Owner.QueryRowContext(ctx,
					"select dat_id from mo_catalog.mo_database where datname = 'R5_PREP_COPY'").Scan(&upperID))
				require.NotZero(t, lowerID)
				require.NotZero(t, upperID)
				require.NotEqual(t, lowerID, upperID)

				_, err := mode2Owner.ExecContext(ctx, "execute p_r5_copy")
				require.ErrorContains(t, err, "not yet implemented")
				reject(t, mode2Owner, "select extra from r5_prep_copy.t")
				value(t, mode2Owner, "select sum(v) from r5_prep_copy.t", 33)
				value(t, mode2Owner, "select permanent_value from r5_prep_copy.u", 777)
				value(t, mode0Admin, "select permanent_value from r5_prep_copy.u", 777)
				reject(t, mode2Owner, "select * from R5_PREP_COPY.u")
			})

			t.Run("unchanged_catalog_execute_succeeds", func(t *testing.T) {
				exec(t, mode2Owner,
					"create temporary table r5_prep_single.t (id int primary key, v int)",
					"insert into r5_prep_single.t values (1, 12),(2, 21)")
				defer func() {
					_, _ = mode2Owner.ExecContext(ctx, "deallocate prepare p_r5_ok")
					_, _ = mode2Owner.ExecContext(ctx, "deallocate prepare p_r5_ok_copy")
					for _, tbl := range []string{
						"r5_prep_single.t",
						"r5_prep_single.u_folded",
						"r5_prep_single.u_copy",
					} {
						_, _ = mode2Owner.ExecContext(ctx, "drop temporary table if exists "+tbl)
					}
				}()
				exec(t, mode2Owner,
					"prepare p_r5_ok from 'alter table r5_prep_single.t rename to R5_PREP_SINGLE.u_folded'",
					"execute p_r5_ok")
				value(t, mode2Owner, "select sum(v) from r5_prep_single.u_folded", 33)
				reject(t, mode2Owner, "select * from r5_prep_single.t")

				exec(t, mode2Owner,
					"prepare p_r5_ok_copy from 'alter table r5_prep_single.u_folded add column extra int default 4, rename to R5_PREP_SINGLE.u_copy'",
					"execute p_r5_ok_copy")
				value(t, mode2Owner, "select sum(extra) from r5_prep_single.u_copy", 8)
				value(t, mode2Owner, "select sum(v) from r5_prep_single.u_copy", 33)
				reject(t, mode2Owner, "select * from r5_prep_single.u_folded")
			})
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
