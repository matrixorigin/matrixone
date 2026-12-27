// Copyright 2026 Matrix Origin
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
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestRenameIndexWire(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		c, err := db.Conn(ctx)
		require.NoError(t, err)
		defer c.Close()
		other, err := db.Conn(ctx)
		require.NoError(t, err)
		defer other.Close()
		exec := func(t *testing.T, q string) {
			t.Helper()
			_, e := c.ExecContext(ctx, q)
			require.NoError(t, e, q)
		}
		scalar := func(t *testing.T, q string) string {
			t.Helper()
			return string(querySingleBytes(t, ctx, c, q))
		}
		ddl := func(t *testing.T, table string) string {
			t.Helper()
			var name, create string
			require.NoError(t, c.QueryRowContext(ctx, "show create table "+table).Scan(&name, &create))
			return create
		}
		exec(t, "create database rename_idx_test")
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			_, e := db.ExecContext(cleanup, "drop database rename_idx_test")
			require.NoError(t, e)
		}()
		exec(t, "use rename_idx_test")
		_, err = other.ExecContext(ctx, "use rename_idx_test")
		require.NoError(t, err)
		const id = "(select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='items')"
		const meta = " from mo_catalog.mo_indexes where table_id=" + id + " and name="
		t.Run("metadata", func(t *testing.T) {
			exec(t, "create table items(id int primary key, label varchar(24), n int, unique key uq(n), key ix(label(5),n))")
			exec(t, "insert into items values (1,'alpha',10)")
			before := scalar(t, "select min(index_table_name)"+meta+"'ix'")
			require.NotEmpty(t, before)
			exec(t, "alter table rename_idx_test.items rename key ix to mid_ix, rename index mid_ix to renamed, rename key uq to un, algorithm=inplace, lock=none")
			require.Equal(t, before, scalar(t, "select min(index_table_name)"+meta+"'renamed'"))
			require.Equal(t, "0", scalar(t, "select count(*)"+meta+"'ix'"))
			assertSubPartMetadata(t, ctx, c, "items", "renamed", "label", 5)
			require.Contains(t, ddl(t, "items"), "`renamed`")
			require.NotContains(t, ddl(t, "items"), "`ix`")
			require.Equal(t, "1", scalar(t, "select count(*) from information_schema.table_constraints where table_schema=database() and table_name='items' and constraint_name='un'"))
			require.Equal(t, "0", scalar(t, "select count(*) from information_schema.key_column_usage where table_schema=database() and table_name='items' and constraint_name='uq'"))
			exec(t, "insert into items values(2,'beta',20)")
			exec(t, "update items set n=21 where id=2")
			_, err := c.ExecContext(ctx, "insert into items values(3,'duplicate',21)")
			require.Error(t, err)
			for _, hint := range []string{"force", "use", "ignore"} {
				q := "select id from items " + hint + " index (renamed) where label='beta' and n=21"
				require.Equal(t, []int{2}, queryIntList(t, ctx, other, q))
				_, e := c.ExecContext(ctx, "select id from items "+hint+" index (ix) where n=21")
				requireMySQLCode(t, e, 1176, hint)
			}
			exec(t, "alter table items alter index renamed invisible")
			require.Equal(t, "0", scalar(t, "select max(is_visible)"+meta+"'renamed'"))
			exec(t, "alter table items add column extra int, rename key renamed to copied, algorithm=copy")
			require.Equal(t, "0", scalar(t, "select max(is_visible)"+meta+"'copied'"))
			exec(t, "alter table items alter index copied visible")
			assertSubPartMetadata(t, ctx, c, "items", "copied", "label", 5)
			exec(t, "create table replica like items")
			exec(t, "create table cloned clone items")
			for _, tbl := range []string{"replica", "cloned"} {
				require.Contains(t, ddl(t, tbl), "`copied`")
				exec(t, "drop index copied on "+tbl)
			}
			exec(t, "delete from items where n=21")
			require.Equal(t, "1", scalar(t, "select count(*) from items"))
		})
		t.Run("errors and ordering", func(t *testing.T) {
			exec(t, "create table edges(id int primary key, a int, b int, key ix(a), key iy(b))")
			for _, tc := range []struct {
				clause string
				code   uint16
			}{
				{"rename index nope to next_ix", 1176},
				{"rename index ix to IY", 1061},
				{"rename key primary to new_ix", 1064},
				{"rename key ix to primary", 1064},
				{"rename key `PRIMARY` to new_ix", 1280},
				{"rename key ix to `PRIMARY`", 1280},
				{"rename key ix to gone, rename key gone to iy", 1061},
			} {
				_, e := c.ExecContext(ctx, "alter table edges "+tc.clause)
				requireMySQLCode(t, e, tc.code, tc.clause)
				require.Contains(t, ddl(t, "edges"), "`ix`")
			}
			exec(t, "alter table edges rename index ix to ix, rename key ix to IX")
			require.Contains(t, ddl(t, "edges"), "`IX`")
			exec(t, "alter table edges rename index ix to `a'b``c`, add index ix(a,b), rename key ix to combo, rename key iy to discarded, drop index discarded")
			require.Contains(t, ddl(t, "edges"), "`a'b``c`")
			require.NotContains(t, ddl(t, "edges"), "discarded")
			exec(t, "drop index `a'b``c` on edges")
			exec(t, "alter table edges rename key combo to done, alter index done invisible")
			exec(t, "drop index done on edges")
		})
		t.Run("transaction and prepared plans", func(t *testing.T) {
			exec(t, "create table tx(id int primary key, a int, key orig(a))")
			exec(t, "insert into tx values(1,4)")
			exec(t, "begin")
			defer func() { _, _ = c.ExecContext(ctx, "rollback") }()
			exec(t, "alter table tx rename key orig to pending_idx")
			require.Contains(t, ddl(t, "tx"), "`pending_idx`")
			exec(t, "rollback")
			require.Contains(t, ddl(t, "tx"), "`orig`")
			q := "select id from tx force index(orig) where a=4"
			require.Equal(t, []int{1}, queryIntList(t, ctx, other, q))
			_, err := other.ExecContext(ctx, "prepare hinted from '"+q+"'")
			require.NoError(t, err)
			require.Equal(t, []int{1}, queryIntList(t, ctx, other, "execute hinted"))
			exec(t, "prepare rename_stmt from 'alter table tx rename key orig to changed'")
			exec(t, "execute rename_stmt")
			exec(t, "deallocate prepare rename_stmt")
			require.Contains(t, ddl(t, "tx"), "`changed`")
			_, e := other.ExecContext(ctx, q)
			requireMySQLCode(t, e, 1176, q)
			_, e = other.ExecContext(ctx, "execute hinted")
			requireMySQLCode(t, e, 1176, "execute hinted")
			require.Equal(t, []int{1}, queryIntList(t, ctx, other, "select id from tx force index(changed) where a=4"))
		})
		t.Run("foreign key", func(t *testing.T) {
			exec(t, "create table parent(id int primary key, k int, unique key pu(k))")
			exec(t, "create table child(id int primary key, k int, key ci(k), constraint fk foreign key(k) references parent(k))")
			exec(t, "alter table child rename index ci to ci2")
			exec(t, "alter table parent rename key pu to pu2")
			exec(t, "insert into parent values(1,42)")
			exec(t, "insert into child values(1,42)")
			_, e := c.ExecContext(ctx, "insert into child values(2,99)")
			require.Error(t, e)
			require.Contains(t, ddl(t, "child"), "`fk`")
		})
		t.Run("master", func(t *testing.T) {
			exec(t, "create table tags(id int primary key, tag varchar(20))")
			exec(t, "create index labels using master on tags(tag)")
			exec(t, "alter table tags rename index labels to new_labels")
			exec(t, "insert into tags values (1,'alpha')")
			require.Equal(t, "1", scalar(t, "select id from tags where tag='alpha'"))
			exec(t, "drop index new_labels on tags")
		})
		for _, algo := range []string{"fulltext", "fulltext2", "ivfflat", "hnsw"} {
			t.Run(algo, func(t *testing.T) {
				table := "docs_" + algo
				isText := algo == "fulltext" || algo == "fulltext2"
				exec(t, "create table "+table+"(id bigint primary key, body text, v vecf32(3) not null)")
				exec(t, "insert into "+table+" values (1,'alpha beta','[1,2,3]'),(2,'gamma delta','[4,5,6]'),(3,'beta delta','[7,8,9]')")
				if isText {
					exec(t, "set experimental_"+algo+"_index=1")
					exec(t, "create "+algo+" index prev_ix on "+table+"(body)")
				} else {
					options := " op_type 'vector_l2_ops'"
					if algo == "ivfflat" {
						exec(t, "set experimental_ivf_index=1")
						options = " lists=1" + options
					} else {
						exec(t, "set experimental_hnsw_index=1")
						options += " force_sync"
					}
					exec(t, "create index prev_ix using "+algo+" on "+table+"(v)"+options)
				}
				const cat = "select group_concat(distinct index_table_name order by index_table_name) from mo_catalog.mo_indexes where table_id in (select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='"
				lookup := cat + table + "') and name="
				backing := scalar(t, lookup+"'prev_ix'")
				require.NotEmpty(t, backing)
				exec(t, "alter table "+table+" rename index prev_ix to new_ix")
				require.Equal(t, backing, scalar(t, lookup+"'new_ix'"))
				require.Contains(t, ddl(t, table), "`new_ix`")
				tableID := "(select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='" + table + "')"
				if algo == "fulltext2" || algo == "hnsw" {
					log := " from mo_catalog.mo_iscp_log where account_id=0 and table_id=" + tableID + " and drop_at is null"
					require.Equal(t, "0", scalar(t, "select count(*)"+log+" and job_name='index_prev_ix'"))
					require.Equal(t, "new_ix", scalar(t, "select json_extract_string(job_spec,'$.IndexName')"+log+" and job_name='index_new_ix'"))
				}
				if algo == "ivfflat" || algo == "fulltext2" {
					cron := " from mo_catalog.mo_index_update where account_id=0 and table_id=" + tableID
					require.Equal(t, "new_ix", scalar(t, "select index_name"+cron))
				}
				exec(t, "insert into "+table+" values(4,'omega','[10,11,12]')")
				if algo != "fulltext" {
					exec(t, "alter table "+table+" alter reindex new_ix "+algo+" force_sync")
				}
				q := "select id from " + table + " order by l2_distance(v,'[1,2,3]') limit 1"
				if isText {
					q = "select id from " + table + " where match(body) against('alpha')"
				}
				require.Equal(t, []int{1}, queryIntList(t, ctx, c, q))
				if isText {
					q = "select id from " + table + " where match(body) against('omega')"
				} else {
					q = "select id from " + table + " order by l2_distance(v,'[10,11,12]') limit 1"
				}
				require.Equal(t, []int{4}, queryIntList(t, ctx, c, q))
				exec(t, "drop index new_ix on "+table)
			})
		}
	})
}

func TestRenameIndexConstraintLifecycleWire(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		s := renameIndexSession{ctx: ctx, conn: conn}
		ddl := func(t *testing.T, table string) string {
			t.Helper()
			var name, create string
			require.NoError(t, conn.QueryRowContext(ctx, "show create table "+table).Scan(&name, &create))
			return create
		}
		readConstraints := func(t *testing.T, table string) (*plan.PrimaryKeyDef, []*plan.ForeignKeyDef, []uint64, []*plan.IndexDef) {
			t.Helper()
			data := querySingleBytes(t, ctx, conn, "select `constraint` from mo_catalog.mo_tables where rel_id="+renameTableID(table))
			var def engine.ConstraintDef
			require.NoError(t, def.UnmarshalBinary(data))
			var (
				pk       *plan.PrimaryKeyDef
				fkeys    []*plan.ForeignKeyDef
				refChild []uint64
				indexes  []*plan.IndexDef
			)
			for _, ct := range def.Cts {
				switch typed := ct.(type) {
				case *engine.PrimaryKeyDef:
					pk = typed.Pkey
				case *engine.ForeignKeyDef:
					fkeys = typed.Fkeys
				case *engine.RefChildTableDef:
					refChild = typed.Tables
				case *engine.IndexDef:
					indexes = typed.Indexes
				}
			}
			return pk, fkeys, refChild, indexes
		}

		s.exec(t, "create database rename_idx_constraints")
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			_, e := db.ExecContext(cleanup, "drop database rename_idx_constraints")
			require.NoError(t, e)
		}()
		s.exec(t, "use rename_idx_constraints")
		s.exec(t, "create table parent(id int primary key, k int, unique key pu(k), key p_extra(k))")
		s.exec(t, "insert into parent values (1, 42)")

		for _, tc := range []struct {
			name     string
			dropStmt func(table, idx string) string
		}{
			{
				name: "standalone drop index",
				dropStmt: func(table, idx string) string {
					return "drop index " + idx + " on " + table
				},
			},
			{
				name: "alter table drop index",
				dropStmt: func(table, idx string) string {
					return "alter table " + table + " drop index " + idx
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := "child_standalone"
				if tc.name != "standalone drop index" {
					table = "child_alter"
				}
				s.exec(t, "create table "+table+"("+
					"id int primary key, "+
					"k int, "+
					"u int, "+
					"v int, "+
					"unique key uq(u), "+
					"key ci(k), "+
					"key ci_chk(v), "+
					"key ci_distinct(k), "+
					"constraint fk_ref foreign key(k) references parent(k), "+
					"constraint chk_pos check (v > 0))")
				defer s.exec(t, "drop table "+table)
				s.exec(t, "insert into "+table+" values (1, 42, 100, 10)")

				childIDStr := s.value(t, "select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='"+table+"'")
				childID, err := strconv.ParseUint(childIDStr, 10, 64)
				require.NoError(t, err)

				_, beforeFKs, _, _ := readConstraints(t, table)
				require.Len(t, beforeFKs, 1)
				require.Equal(t, "fk_ref", beforeFKs[0].Name)

				// Rename indexes to collide with FK and CHECK names plus a distinct name.
				s.exec(t, "alter table "+table+" rename index ci to fk_ref, rename key ci_chk to chk_pos, rename index ci_distinct to ci_renamed")
				_, afterRenameFKs, _, afterRenameIdxs := readConstraints(t, table)
				require.Equal(t, beforeFKs, afterRenameFKs)
				require.Len(t, afterRenameIdxs, 4)

				// Drop all three renamed indexes using the public DDL form under test,
				// including case-insensitive resolution on the FK-colliding name.
				s.exec(t, tc.dropStmt(table, "FK_REF"))
				s.exec(t, tc.dropStmt(table, "chk_pos"))
				if tc.name == "alter table drop index" {
					s.exec(t, "alter table "+table+" drop key ci_renamed")
				} else {
					s.exec(t, tc.dropStmt(table, "ci_renamed"))
				}

				// Verify catalog ConstraintDef on child and parent: only target indexes dropped;
				// PK, FK, parent RefChildTableDef, and surviving UNIQUE index remain intact.
				pk, afterDropFKs, _, afterDropIdxs := readConstraints(t, table)
				require.NotNil(t, pk)
				require.Equal(t, []string{"id"}, pk.Names)
				require.Equal(t, beforeFKs, afterDropFKs)
				require.Len(t, afterDropIdxs, 1)
				require.Equal(t, "uq", afterDropIdxs[0].IndexName)

				_, _, parentRefChildren, _ := readConstraints(t, "parent")
				require.True(t, slices.Contains(parentRefChildren, childID), "parent lost child FK reference: %v", parentRefChildren)

				// Verify mo_indexes, mo_foreign_keys, and SHOW CREATE TABLE.
				require.Equal(t, "0", s.value(t, "select count(*) from mo_catalog.mo_indexes where table_id="+renameTableID(table)+" and name in ('fk_ref','chk_pos','ci_renamed')"))
				require.Equal(t, "1", s.value(t, "select count(*) from mo_catalog.mo_indexes where table_id="+renameTableID(table)+" and name='uq'"))
				require.Equal(t, "1", s.value(t, "select count(*) from mo_catalog.mo_foreign_keys where db_name=database() and table_name='"+table+"' and constraint_name='fk_ref'"))
				createSQL := ddl(t, table)
				require.Contains(t, createSQL, "PRIMARY KEY (`id`)")
				require.Contains(t, createSQL, "UNIQUE KEY `uq`")
				require.Contains(t, createSQL, "CONSTRAINT `fk_ref` FOREIGN KEY")
				require.Contains(t, createSQL, "CONSTRAINT `chk_pos` CHECK (`v` > 0)")
				require.NotContains(t, createSQL, "KEY `fk_ref`")
				require.NotContains(t, createSQL, "KEY `chk_pos`")
				require.NotContains(t, createSQL, "KEY `ci_renamed`")

				// Verify subsequent DML still enforces FK, CHECK, PK, and surviving UNIQUE constraints.
				s.exec(t, "insert into "+table+" values (2, 42, 200, 20)")
				_, err = conn.ExecContext(ctx, "insert into "+table+" values (3, 99, 300, 30)")
				require.Error(t, err, "foreign key must remain enforced")
				_, err = conn.ExecContext(ctx, "delete from parent where k=42")
				require.Error(t, err, "parent delete must remain blocked by child foreign key")
				_, err = conn.ExecContext(ctx, "insert into "+table+" values (4, 42, 400, 0)")
				require.Error(t, err, "check constraint must remain enforced on insert")
				_, err = conn.ExecContext(ctx, "update "+table+" set v=0 where id=1")
				require.Error(t, err, "check constraint must remain enforced on update")
				_, err = conn.ExecContext(ctx, "insert into "+table+" values (1, 42, 500, 50)")
				require.Error(t, err, "primary key must remain enforced")
				_, err = conn.ExecContext(ctx, "insert into "+table+" values (5, 42, 100, 50)")
				require.Error(t, err, "surviving unique index must remain enforced")

				// Once only the FK constraint remains with name fk_ref, dropping index fk_ref must fail
				// (or no-op under IF EXISTS) without disturbing the FK constraint.
				_, err = conn.ExecContext(ctx, tc.dropStmt(table, "fk_ref"))
				require.Error(t, err)
				s.exec(t, "drop index if exists fk_ref on "+table)
				_, finalFKs, _, _ := readConstraints(t, table)
				require.Equal(t, beforeFKs, finalFKs)
			})
		}

		t.Run("lower expression index copy drop", func(t *testing.T) {
			s.exec(t, "create table child_lower("+
				"id int primary key, "+
				"k int, "+
				"v int, "+
				"label varchar(24), "+
				"key lx ((lower(label))), "+
				"key ly ((lower(label))), "+
				"constraint fk_low foreign key(k) references parent(k), "+
				"constraint chk_low check (v > 0))")
			defer s.exec(t, "drop table child_lower")
			s.exec(t, "insert into child_lower values (1, 42, 10, 'Alpha')")
			s.exec(t, "alter table child_lower rename index lx to fk_low, rename key ly to chk_low")
			s.exec(t, "drop index fk_low on child_lower")
			s.exec(t, "alter table child_lower drop index chk_low")

			_, fks, _, idxs := readConstraints(t, "child_lower")
			require.Len(t, fks, 1)
			require.Equal(t, "fk_low", fks[0].Name)
			require.Empty(t, idxs)
			createSQL := ddl(t, "child_lower")
			require.Contains(t, createSQL, "CONSTRAINT `fk_low` FOREIGN KEY")
			require.Contains(t, createSQL, "CONSTRAINT `chk_low` CHECK (`v` > 0)")
			s.exec(t, "insert into child_lower values (2, 42, 20, 'Beta')")
			_, err := conn.ExecContext(ctx, "insert into child_lower values (3, 99, 30, 'BadFK')")
			require.Error(t, err)
			_, err = conn.ExecContext(ctx, "insert into child_lower values (4, 42, -1, 'BadChk')")
			require.Error(t, err)
		})

		t.Run("parent refchild preserved across index rename and drop", func(t *testing.T) {
			s.exec(t, "create table child_keep(id int primary key, k int, constraint fk_keep foreign key(k) references parent(k))")
			defer s.exec(t, "drop table child_keep")
			s.exec(t, "insert into child_keep values (1, 42)")

			s.exec(t, "alter table parent rename key pu to pu_renamed, rename index p_extra to fk_keep")
			s.exec(t, "drop index fk_keep on parent")

			_, _, refs, idxs := readConstraints(t, "parent")
			require.NotEmpty(t, refs)
			require.Len(t, idxs, 1)
			require.Equal(t, "pu_renamed", idxs[0].IndexName)
			_, err := conn.ExecContext(ctx, "delete from parent where k=42")
			require.Error(t, err, "parent RefChildTableDef must remain enforced")
		})
	})
}
