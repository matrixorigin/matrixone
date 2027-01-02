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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/stretchr/testify/require"
)

func TestAlterCopyAddConstraintsWire(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		const timeout = 3 * time.Minute
		setup, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s&readTimeout=45s&writeTimeout=45s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(setup)
		require.NoError(t, err)
		defer conn.Close()
		s := renameIndexSession{setup, conn}
		s.exec(t, "create database copy_add_constraints")
		defer func() {
			ctx, stop := context.WithTimeout(t.Context(), timeout)
			defer stop()
			mustExecAll(t, ctx, conn, "drop database copy_add_constraints")
			require.Equal(t, []int{0}, queryIntList(t, ctx, conn, "select count(*) from mo_catalog.mo_tables where reldatabase='copy_add_constraints'"))
			require.Equal(t, []int{0}, queryIntList(t, ctx, conn, "select count(*) from mo_catalog.mo_foreign_keys where db_name='copy_add_constraints' or refer_db_name='copy_add_constraints'"))
		}()
		s.exec(t, "use copy_add_constraints")
		s.exec(t, "create table c_other(id int primary key)")
		s.exec(t, "insert into c_other values(5),(6)")
		run := func(name string, check func(*testing.T, context.Context, renameIndexSession)) {
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				check(t, ctx, renameIndexSession{ctx, conn})
			})
		}
		run("SQL-D01", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create table c_target(id int primary key,a int,b int,c varchar(10),d int)")
			s.exec(t, "insert into c_target values(1,10,20,'old',30)")
			s.exec(t, "ALTER TABLE c_target MODIFY b BIGINT FIRST, ADD x INT DEFAULT 5 AFTER a, CHANGE c cc VARCHAR(40) AFTER x, DROP COLUMN d, ADD INDEX ix(x), ADD CONSTRAINT c_fk FOREIGN KEY(x) REFERENCES c_other(id)")
			require.Equal(t, [][]string{{"b"}, {"id"}, {"a"}, {"x"}, {"cc"}}, queryAllRowsStrings(t, ctx, conn, "select column_name from information_schema.columns where table_schema=database() and table_name='c_target' order by ordinal_position"))
			require.Equal(t, [][]string{{"1", "20", "10", "5", "old"}}, queryAllRowsStrings(t, ctx, conn, "select id,b,a,x,cc from c_target force index(ix) where x=5"))
			_, err := conn.ExecContext(ctx, "insert into c_target(id,x) values(2,99)")
			requireMySQLCode(t, err, 1452, "new FK rejects missing parent")
			s.exec(t, "insert into c_target(id,x) values(2,6)")
			s.exec(t, "update c_target set x=5 where id=2")
			s.exec(t, "delete from c_target where id=1")
			require.Equal(t, []int{2}, queryIntList(t, ctx, conn, "select id from c_target force index(ix) where x=5"))
		})
		run("composite locator", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create table cp(a int,b int,u int,v int,p int,primary key(a,b),unique key ux(u),key ix(v),constraint old_fk foreign key(p) references c_other(id))")
			s.exec(t, "insert into cp values(1,1,101,201,5),(2,2,102,202,6)")
			s.exec(t, "prepare lookup_cp from 'select a from cp force index(ux) where u=?'")
			defer s.exec(t, "deallocate prepare lookup_cp")
			s.exec(t, "set @u=101")
			require.Equal(t, []int{1}, queryIntList(t, ctx, conn, "execute lookup_cp using @u"))
			s.exec(t, "alter table cp modify a bigint, add index nx(extra,b), add column extra int default 5, add constraint new_fk foreign key(extra) references c_other(id)")
			require.Equal(t, []int{1}, queryIntList(t, ctx, conn, "execute lookup_cp using @u"))
			s.exec(t, "insert into cp values(3,3,103,203,5,5)")
			s.exec(t, "update cp set u=104,v=204 where a=1")
			s.exec(t, "delete from cp where a=2")
			require.Equal(t, []int{1, 3}, queryIntList(t, ctx, conn, "select a from cp force index(nx) where extra=5 order by a"))
			require.Equal(t, []int{1, 3}, queryIntList(t, ctx, conn, "select a from cp force index(ux) where u in (104,103) order by a"))
			require.Equal(t, []int{1, 3}, queryIntList(t, ctx, conn, "select a from cp force index(ix) where v in (204,203) order by a"))
			_, err := conn.ExecContext(ctx, "update cp set p=99 where a=1")
			requireMySQLCode(t, err, 1452, "old FK")
			_, err = conn.ExecContext(ctx, "update cp set extra=99 where a=1")
			requireMySQLCode(t, err, 1452, "new FK")
		})
		run("self with new unique", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create table self_unique(id int primary key, parent_code int, ref_code int)")
			s.exec(t, "insert into self_unique values(1,10,null),(2,20,10)")
			s.exec(t, "alter table self_unique add constraint fk_self foreign key(ref_code) references self_unique(parent_code), add unique key uq_parent(parent_code), add column note int")
			s.exec(t, "insert into self_unique(id,parent_code,ref_code) values(3,30,20)")
			_, err := conn.ExecContext(ctx, "insert into self_unique(id,parent_code,ref_code) values(4,40,99)")
			requireMySQLCode(t, err, 1452, "self reference to newly added UNIQUE")
			_, err = conn.ExecContext(ctx, "delete from self_unique where id=1")
			requireMySQLCode(t, err, 1451, "self parent protection")
		})
		run("external composite quoted and action rules", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create table `p``arent`(`a``key` int,b int,primary key(`a``key`,b))")
			s.exec(t, "insert into `p``arent` values(5,6)")
			s.exec(t, "create table `c``hild`(id int primary key)")
			s.exec(t, "insert into `c``hild` values(1)")
			s.exec(t, "alter table `c``hild` add constraint `f``k` foreign key(`x``1`,y) references `p``arent`(`a``key`,b) on delete no action on update restrict, add column `x``1` int default 5, add column y int default 6")
			require.Equal(t, [][]string{{"5", "6"}}, queryAllRowsStrings(t, ctx, conn, "select `x``1`,y from `c``hild`"))
			require.Equal(t, [][]string{{"NO_ACTION", "RESTRICT"}, {"NO_ACTION", "RESTRICT"}}, queryAllRowsStrings(t, ctx, conn, "select on_delete,on_update from mo_catalog.mo_foreign_keys where db_name=database() and table_name='c`hild' order by column_name"))
			require.Equal(t, [][]string{{"", ""}}, queryAllRowsStrings(t, ctx, conn, "select on_delete,on_update from mo_catalog.mo_foreign_keys where db_name=database() and table_name='c_target'"))
			_, err := conn.ExecContext(ctx, "delete from `p``arent` where `a``key`=5")
			requireMySQLCode(t, err, 1451, "new parent back reference")
		})

		run("prefix and generated", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create table gp(id int primary key, b binary(8), v int, g int as (v+1) stored, key g_old(g))")
			s.exec(t, "insert into gp(id,b,v) values(1,'abcd',8),(2,'xyzz',9)")
			s.exec(t, "alter table gp add unique index bx(b(2)), add column extra int, rename index g_old to gx")
			require.Equal(t, []int{1}, queryIntList(t, ctx, conn, "select id from gp force index(gx) where g=9"))
			assertSubPartMetadata(t, ctx, conn, "gp", "bx", "b", 2)
			_, err := conn.ExecContext(ctx, "insert into gp(id,b,v) values(3,'abxy',11)")
			requireMySQLCode(t, err, 1062, "binary prefix unique")
		})
		run("Unicode unique and duplicate rollback", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create table uc(id int primary key, name varchar(30) collate utf8mb4_unicode_ci)")
			s.exec(t, "insert into uc values(1,'Alice'),(2,'Bob')")
			s.exec(t, "alter table uc add column extra int, add unique index uc_name(name)")
			_, err := conn.ExecContext(ctx, "insert into uc(id,name) values(3,'alice')")
			requireMySQLCode(t, err, 1062, "Unicode CI key")
			s.exec(t, "create table dup(id int primary key,v int)")
			s.exec(t, "insert into dup values(1,1),(2,1)")
			before := queryAllRowsStrings(t, ctx, conn, "show create table dup")
			_, err = conn.ExecContext(ctx, "alter table dup add column x int, add unique key uq(v)")
			requireMySQLCode(t, err, 1062, "duplicate preexisting rows")
			require.Equal(t, before, queryAllRowsStrings(t, ctx, conn, "show create table dup"))
			require.Equal(t, []int{1, 2}, queryIntList(t, ctx, conn, "select id from dup order by id"))
		})

		run("plugin", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "set experimental_fulltext_index=1")
			defer s.exec(t, "set experimental_fulltext_index=0")
			s.exec(t, "create table docs(id bigint primary key, body text)")
			s.exec(t, "insert into docs values(1,'alpha beta'),(2,'beta gamma')")
			s.exec(t, "alter table docs add column note int, add fulltext index ft_body(body)")
			require.Equal(t, []int{1}, queryIntList(t, ctx, conn, "select id from docs where match(body) against('alpha') order by id"))
		})

		run("ivfflat rebuilt once", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "set experimental_ivf_index=1")
			defer s.exec(t, "set experimental_ivf_index=0")
			s.exec(t, "create table ivf_docs(id bigint primary key, embedding vecf32(3))")
			s.exec(t, "insert into ivf_docs values(1,'[1,0,0]'),(2,'[0,1,0]'),(3,'[0,0,1]')")
			s.exec(t, "alter table ivf_docs add column note int, add index iv using ivfflat(embedding) lists=1 op_type 'vector_l2_ops'")
			entries := s.value(t, "select index_table_name from mo_catalog.mo_indexes where table_id="+renameTableID("ivf_docs")+" and name='iv' and algo_table_type='entries' limit 1")
			require.Equal(t, []int{3}, queryIntList(t, ctx, conn, "select count(*) from "+sqlquote.Ident(entries)))
			require.Equal(t, []int{1}, queryIntList(t, ctx, conn, "select id from ivf_docs order by l2_distance(embedding,'[1,0,0]') limit 1"))
		})

		run("rollback", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create table broken(id int primary key, p int, key old_ix(p), constraint preserved_fk foreign key(p) references c_other(id))")
			s.exec(t, "insert into broken values(1,5)")
			before := queryAllRowsStrings(t, ctx, conn, "show create table broken")
			_, err := conn.ExecContext(ctx, "alter table broken add column x int default 99, add index new_ix(x), add constraint bad_fk foreign key(x) references c_other(id)")
			requireMySQLCode(t, err, 1452, "invalid existing rows")
			require.Equal(t, before, queryAllRowsStrings(t, ctx, conn, "show create table broken"))
			require.Equal(t, []int{1}, queryIntList(t, ctx, conn, "select id from broken force index(old_ix) where p=5"))
			require.Equal(t, []int{0}, queryIntList(t, ctx, conn, "select count(*) from mo_catalog.mo_foreign_keys where db_name=database() and constraint_name='bad_fk'"))
			_, err = conn.ExecContext(ctx, "update broken set p=99 where id=1")
			requireMySQLCode(t, err, 1452, "original FK after rejected COPY")
		})
		run("foreign key orders", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			for i, clause := range []string{"add column x int default 5, add constraint fk foreign key(x) references c_other(id)", "add constraint fk foreign key(x) references c_other(id), add column x int default 5"} {
				tbl := fmt.Sprintf("fk_order_%d", i)
				s.exec(t, "create table "+tbl+"(id int primary key)")
				s.exec(t, "insert into "+tbl+" values(1)")
				s.exec(t, "alter table "+tbl+" algorithm=copy, "+clause)
				require.Equal(t, []int{5}, queryIntList(t, ctx, conn, "select x from "+tbl))
			}
		})
		run("self composite quoted", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create table `self``ref`(a int,b int,primary key(a,b))")
			s.exec(t, "insert into `self``ref` values(5,6)")
			s.exec(t, "alter table `self``ref` add constraint `f``k` foreign key(`x``1`,y) references `self``ref`(a,b) on delete no action on update restrict, add column `x``1` int default 5, add column y int default 6")
			require.Equal(t, [][]string{{"5", "6"}}, queryAllRowsStrings(t, ctx, conn, "select `x``1`,y from `self``ref`"))
			_, err := conn.ExecContext(ctx, "insert into `self``ref` values(7,8,99,6)")
			requireMySQLCode(t, err, 1452, "self FK")
		})
		run("R2 drop primary", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			for i, clause := range []string{"drop primary key, add index ix(v)", "drop column id, add index ix(v)", "drop primary key, add unique index ix(v)"} {
				t.Run(clause, func(t *testing.T) {
					table := fmt.Sprintf("drop_pk_%d", i)
					s.exec(t, "create table "+table+"(id int primary key,v int)")
					s.exec(t, "insert into "+table+" values(1,10),(2,20)")
					s.exec(t, "alter table "+table+" algorithm=copy, "+clause)
					require.Equal(t, []int{10}, queryIntList(t, ctx, conn, "select v from "+table+" force index(ix) where v=10"))
				})
			}
		})
		run("R2 visibility", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			for i, partition := range []string{"", " partition by hash(id) partitions 2"} {
				table := fmt.Sprintf("visible_%d", i)
				s.exec(t, "create table "+table+"(id int primary key,v int,key old_v(v))"+partition)
				s.exec(t, "insert into "+table+" values(1,10)")
				s.exec(t, "alter table "+table+" algorithm=copy, add index ix(v) invisible, add unique index ux(id,v) invisible")
				require.Equal(t, []int{0}, queryIntList(t, ctx, conn, "select max(is_visible) from mo_catalog.mo_indexes where table_id="+renameTableID(table)+" and name in ('ix','ux')"))
				require.Contains(t, queryAllRowsStrings(t, ctx, conn, "show create table "+table)[0][1], "INVISIBLE")
			}
			s.exec(t, "create table invisible_ft(id int primary key,body text)")
			s.exec(t, "alter table invisible_ft algorithm=copy, add fulltext index ft(body) invisible")
			require.Equal(t, []int{0}, queryIntList(t, ctx, conn, "select max(is_visible) from mo_catalog.mo_indexes where table_id="+renameTableID("invisible_ft")+" and name='ft'"))
		})
		run("R2 add rename order", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create table ix_order(id int primary key,v int)")
			s.exec(t, "alter table ix_order add column x int, add index ix(x), rename index ix to `Ix2``name`")
			require.Contains(t, queryAllRowsStrings(t, ctx, conn, "show create table ix_order")[0][1], "`Ix2``name`")
			s.exec(t, "alter table ix_order algorithm=copy, add index ix(v), rename index ix to ix3")
			s.exec(t, "alter table ix_order algorithm=copy, rename index ix3 to ix_old, add index ix3(v)")
			require.Equal(t, []int{3}, queryIntList(t, ctx, conn, "select count(distinct name) from mo_catalog.mo_indexes where table_id="+renameTableID("ix_order")+" and name in ('Ix2`name','ix3','ix_old')"))
		})
		run("R2 duplicate add rename", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create table ix_dup(id int primary key,v int,key ix(v))")
			before := queryAllRowsStrings(t, ctx, conn, "show create table ix_dup")
			_, err := conn.ExecContext(ctx, "alter table ix_dup add column x int, add index ix(x), rename index ix to ix_old")
			requireMySQLCode(t, err, 1061, "duplicate index before rename")
			require.Equal(t, before, queryAllRowsStrings(t, ctx, conn, "show create table ix_dup"))
		})
		run("R2 duplicate before lower drop", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create table ix_lower(id int primary key,s varchar(20),key low_s ((lower(s))))")
			before := queryAllRowsStrings(t, ctx, conn, "show create table ix_lower")
			_, err := conn.ExecContext(ctx, "alter table ix_lower add index low_s(s), drop index low_s")
			requireMySQLCode(t, err, 1061, "duplicate index before LOWER drop")
			require.Equal(t, before, queryAllRowsStrings(t, ctx, conn, "show create table ix_lower"))
			s.exec(t, "alter table ix_lower drop index low_s, drop column s, add index low_s(id)")
		})

		run("R3 inline unique names", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			for i, tc := range []struct {
				name, ddl, clauses       string
				ordinary, unique, column string
				parts                    []string
			}{
				{"add", "y int", "add index(x,y), add column x int unique", "x", "x_2", "x", []string{"x", "y"}},
				{"reverse", "y int", "add column x int unique key, add index(x,y)", "x_2", "x", "x", []string{"x", "y"}},
				{"change", "z int,y int", "add index(x,y), change column z x int unique", "x", "x_2", "x", []string{"x", "y"}},
				{"modify", "x int,y int", "add index(x,y), modify column x int unique", "x", "x_2", "x", []string{"x", "y"}},
				{"explicit", "x int", "add index ix(x), add column ix int unique", "ix", "ix_2", "ix", []string{"x"}},
				{"rename inline", "y int", "add column x int unique, rename index x to x_renamed, add index(x,y)", "x", "x_renamed", "x", []string{"x", "y"}},
				{"rename pending", "y int", "add index(x,y), rename index x to moved, add column x int unique", "moved", "x", "x", []string{"x", "y"}},
				{"rename suffix", "y int", "add index(x,y), add column x int unique, rename index x_2 to moved", "x", "moved", "x", []string{"x", "y"}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					table := fmt.Sprintf("inline_names_%d", i)
					s.exec(t, "create table "+table+"(id int primary key,"+tc.ddl+")")
					s.exec(t, "alter table "+table+" algorithm=copy, "+tc.clauses)
					indexes := s.indexes(t, table)
					require.Len(t, indexes, 2)
					byName := make(map[string]bool)
					for _, idx := range indexes {
						byName[idx.IndexName] = idx.Unique
						if idx.Unique {
							require.Equal(t, []string{tc.column}, idx.Parts)
						} else {
							require.Equal(t, append(tc.parts, catalog.CreateAlias("id")), idx.Parts)
						}
					}
					require.Equal(t, map[string]bool{tc.ordinary: false, tc.unique: true}, byName)
					s.exec(t, "insert into "+table+"(id,"+tc.column+") values(1,10)")
					_, err := conn.ExecContext(ctx, "insert into "+table+"(id,"+tc.column+") values(2,10)")
					requireMySQLCode(t, err, 1062, "inline unique")
					s.exec(t, "alter table "+table+" rename index "+tc.unique+" to renamed_unique")
					s.exec(t, "insert into "+table+"(id,"+tc.column+") values(2,20)")
					require.Equal(t, []int{2}, queryIntList(t, ctx, conn, "select id from "+table+" force index(renamed_unique) where "+tc.column+"=20"))
					if tc.parts[0] != tc.column {
						s.exec(t, "update "+table+" set "+tc.parts[0]+"=20 where id=2")
					}
					require.Equal(t, []int{2}, queryIntList(t, ctx, conn, "select id from "+table+" force index("+tc.ordinary+") where "+tc.parts[0]+"=20"))
				})
			}
			t.Run("explicit duplicate", func(t *testing.T) {
				s.exec(t, "create table inline_dup(id int primary key,x int,y int)")
				before := queryAllRowsStrings(t, ctx, conn, "show create table inline_dup")
				_, err := conn.ExecContext(ctx, "alter table inline_dup algorithm=copy, add index ix(x), add index ix(y)")
				requireMySQLCode(t, err, 1061, "duplicate explicit names")
				require.Equal(t, before, queryAllRowsStrings(t, ctx, conn, "show create table inline_dup"))
			})
		})
		run("R2 cross database foreign keys", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create database copy_add_constraints_target")
			defer s.exec(t, "drop database copy_add_constraints_target")
			s.exec(t, "create table copy_add_constraints_target.parent(id int primary key)")
			s.exec(t, "insert into copy_add_constraints_target.parent values(5)")
			s.exec(t, "create table copy_add_constraints_target.child(id int primary key)")
			s.exec(t, "insert into copy_add_constraints_target.child values(1)")
			s.exec(t, "alter table copy_add_constraints_target.child add column x int default 5, add constraint fk foreign key(x) references copy_add_constraints_target.parent(id)")
			require.Equal(t, []int{5}, queryIntList(t, ctx, conn, "select x from copy_add_constraints_target.child"))
			_, err := conn.ExecContext(ctx, "insert into copy_add_constraints_target.child values(2,99)")
			requireMySQLCode(t, err, 1452, "cross db FK")
		})
		run("R2 cross database self reference", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create database copy_add_constraints_self")
			defer s.exec(t, "drop database copy_add_constraints_self")
			s.exec(t, "create table copy_add_constraints_self.child(id int primary key)")
			s.exec(t, "insert into copy_add_constraints_self.child values(5)")
			s.exec(t, "alter table copy_add_constraints_self.child add column x int default 5, add constraint fk foreign key(x) references copy_add_constraints_self.child(id)")
			require.Equal(t, []int{5}, queryIntList(t, ctx, conn, "select x from copy_add_constraints_self.child"))
			_, err := conn.ExecContext(ctx, "insert into copy_add_constraints_self.child values(2,99)")
			requireMySQLCode(t, err, 1452, "cross db self FK")
		})
		run("R4 index spelling", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create table index_spelling(id int primary key,v int)")
			s.exec(t, "alter table index_spelling algorithm=copy, add index MiXeD(v), add index rename_me(v), rename index rename_me to Renamed")
			require.ElementsMatch(t, [][]string{{"mixed"}, {"Renamed"}}, queryAllRowsStrings(t, ctx, conn, "select distinct name from mo_catalog.mo_indexes where table_id="+renameTableID("index_spelling")+" and lower(name) in ('mixed','renamed')"))
		})
		run("R4 target schema foreign keys", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			const target = "copy_add_constraints_r4"
			s.exec(t, "create database "+target)
			defer s.exec(t, "drop database "+target)
			s.exec(t, "create table "+target+".parent(id int primary key)")
			s.exec(t, "insert into "+target+".parent values(10)")
			for _, tc := range []struct {
				name, reference, parentDB, parentTable, rename string
				parentValue, invalidValue                      int
			}{
				{"implicit", "parent(id)", target, "parent", "", 10, 20},
				{"implicit_decoy", "parent(id)", target, "parent", "", 10, 20},
				{"implicit_compatible_decoy", "parent(id)", target, "parent", "", 10, 20},
				{"explicit", "copy_add_constraints.parent(id)", "copy_add_constraints", "parent", "", 20, 10},
				{"implicit_self", "child_implicit_self(id)", target, "child_implicit_self", "", 1, 20},
				{"explicit_self", target + ".child_explicit_self(id)", target, "child_explicit_self", "", 1, 20},
				{"self_rename", "child_self_rename(id)", target, "renamed_child", ", rename to renamed_child", 1, 20},
			} {
				t.Run(tc.name, func(t *testing.T) {
					if tc.name == "implicit_decoy" {
						s.exec(t, "create table parent(id varchar(20) primary key)")
						defer s.exec(t, "drop table parent")
						s.exec(t, "insert into parent values('20')")
					}
					if tc.name == "explicit" || tc.name == "implicit_compatible_decoy" {
						s.exec(t, "create table parent(id int primary key)")
						defer s.exec(t, "drop table parent")
						s.exec(t, "insert into parent values(20)")
					}
					child := "child_" + tc.name
					s.exec(t, "create table "+target+"."+child+"(id int primary key,pid int,v int)")
					defer func() { s.exec(t, "drop table if exists "+target+"."+child) }()
					s.exec(t, "insert into "+target+"."+child+" values(1,null,1)")
					s.exec(t, "alter table "+target+"."+child+" modify v bigint, add constraint fk_"+tc.name+" foreign key(pid) references "+tc.reference+tc.rename)
					if tc.rename != "" {
						child = "renamed_child"
					}
					require.Equal(t, [][]string{{target, tc.parentDB, tc.parentTable}}, queryAllRowsStrings(t, ctx, conn, "select db_name,refer_db_name,refer_table_name from mo_catalog.mo_foreign_keys where db_name='"+target+"' and table_name='"+child+"'"))
					s.exec(t, fmt.Sprintf("insert into %s.%s values(2,%d,2)", target, child, tc.parentValue))
					_, err := conn.ExecContext(ctx, fmt.Sprintf("insert into %s.%s values(3,%d,3)", target, child, tc.invalidValue))
					requireMySQLCode(t, err, 1452, "bound FK rejects missing parent")
					_, err = conn.ExecContext(ctx, fmt.Sprintf("delete from %s.%s where id=%d", tc.parentDB, tc.parentTable, tc.parentValue))
					requireMySQLCode(t, err, 1451, "bound parent protects child")
				})
			}
			require.Equal(t, []int{0}, queryIntList(t, ctx, conn, "select count(*) from mo_catalog.mo_foreign_keys where db_name='"+target+"'"))
		})
		run("R2 experimental gate", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "set experimental_hnsw_index=0")
			s.exec(t, "create table gated(id bigint primary key,v vecf32(3),v2 vecf32(3))")
			s.exec(t, "insert into gated values(1,'[1,2,3]','[3,2,1]')")
			before := queryAllRowsStrings(t, ctx, conn, "show create table gated")
			const add = "alter table gated algorithm=copy, add index ix using hnsw(v) op_type 'vector_l2_ops'"
			_, err := conn.ExecContext(ctx, add)
			require.ErrorContains(t, err, "experimental_hnsw_index is not enabled")
			require.Equal(t, before, queryAllRowsStrings(t, ctx, conn, "show create table gated"))
			s.exec(t, "set experimental_hnsw_index=1")
			defer s.exec(t, "set experimental_hnsw_index=0")
			s.exec(t, add)
			s.exec(t, "set experimental_hnsw_index=0")
			s.exec(t, "alter table gated add column note int")
			before = queryAllRowsStrings(t, ctx, conn, "show create table gated")
			_, err = conn.ExecContext(ctx, "alter table gated algorithm=copy, rename index ix to old_ix, add index ix using hnsw(v2) op_type 'vector_l2_ops'")
			require.ErrorContains(t, err, "experimental_hnsw_index is not enabled")
			require.Equal(t, before, queryAllRowsStrings(t, ctx, conn, "show create table gated"))
			s.exec(t, "alter table gated algorithm=copy, rename index ix to retained_ix")
			require.Contains(t, queryAllRowsStrings(t, ctx, conn, "show create table gated")[0][1], "retained_ix")
		})
		run("R2 FK validation", func(t *testing.T, ctx context.Context, s renameIndexSession) {
			s.exec(t, "create table fk_rename(id int primary key)")
			s.exec(t, "alter table fk_rename algorithm=copy, rename to fk_renamed, add column x int default 5, add constraint fk foreign key(x) references c_other(id)")
			_, err := conn.ExecContext(ctx, "insert into fk_renamed values(1,99)")
			requireMySQLCode(t, err, 1452, "rename and FK")
			s.exec(t, "set foreign_key_checks=0")
			defer s.exec(t, "set foreign_key_checks=1")
			_, err = conn.ExecContext(ctx, "alter table fk_renamed algorithm=copy, add column y int, add constraint missing_fk foreign key(y) references missing_parent(id)")
			require.Error(t, err)
			s.exec(t, "create temporary table fk_temp(id int primary key)")
			defer s.exec(t, "drop table fk_temp")
			_, err = conn.ExecContext(ctx, "alter table fk_temp algorithm=copy, add column x int, add constraint fk foreign key(x) references c_other(id)")
			require.Error(t, err)
		})
		ctx, stop := context.WithTimeout(t.Context(), timeout)
		defer stop()
		require.Equal(t, []int{0}, queryIntList(t, ctx, conn, "select count(*) from mo_catalog.mo_tables where reldatabase=database() and relname like '%copy_%'"))
		require.Equal(t, []int{0}, queryIntList(t, ctx, conn, "select count(*) from mo_catalog.mo_foreign_keys where db_name=database() and table_name like '%copy_%'"))

	})
}
