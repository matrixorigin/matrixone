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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRenameIndexLowerWire(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		s := renameIndexSession{ctx, conn}
		s.exec(t, "create database rename_lower")
		defer s.exec(t, "drop database rename_lower")
		s.exec(t, "use rename_lower")
		t.Run("prefix", func(t *testing.T) {
			s.exec(t, "create table pref(id int primary key, s varchar(24), a varchar(24), unique key uq(s,a(2)), key lx ((lower(a))))")
			s.exec(t, "insert into pref values (1,'x','ab1')")
			s.exec(t, "alter table pref rename index uq to ux, rename column a to `ſ`, drop column s, algorithm=copy")
			const insert = "insert into pref(id,`ſ`) values(2,'ab2')"
			_, err := conn.ExecContext(ctx, insert)
			requireMySQLCode(t, err, 1062, insert)
			assertSubPartMetadata(t, ctx, conn, "pref", "ux", "ſ", 2)
			require.Equal(t, []int{1}, queryIntList(t, ctx, conn, "select id from pref force index(lx) where lower(`ſ`)='ab1'"))
		})
		t.Run("snapshot", func(t *testing.T) {
			s.exec(t, "create table snap_cols(id int primary key, s int, v int, key ix(s))")
			s.exec(t, "insert into snap_cols values(1,2,3)")
			s.exec(t, "create snapshot rename_cols_snap for database rename_lower")
			defer s.exec(t, "drop snapshot rename_cols_snap")
			_, err := conn.ExecContext(ctx, "alter table snap_cols rename index ix to iy, drop column v, add column `ſ` int default 13, algorithm=copy")
			require.ErrorContains(t, err, "data-branch lineage cannot drop and add column 'ſ'")
			require.Equal(t, []int{3}, queryIntList(t, ctx, conn, "select v from snap_cols force index(ix) where s=2"))
			s.exec(t, "alter table snap_cols rename index ix to iy, add column `ſ` int default 13, algorithm=copy")
			require.Equal(t, []int{13}, queryIntList(t, ctx, conn, "select `ſ` from snap_cols force index(iy) where s=2"))
		})
		t.Run("column identity", s.lowerColumnIdentity)
		const schema = "(id int primary key, label varchar(24), k int, key s ((lower(label))))"
		t.Run("chain", func(t *testing.T) {
			s.exec(t, "create table chain_keys"+schema)
			s.exec(t, "insert into chain_keys values (1,'ALICE',2)")
			s.exec(t, "alter table chain_keys rename key S to TempKey, drop index tempkey")
			s.exec(t, "alter table chain_keys drop column label")
			require.Equal(t, []int{2}, queryIntList(t, ctx, conn, "select k from chain_keys"))
		})
		t.Run("hint selects the renamed expression", func(t *testing.T) {
			s.exec(t, "create table choices(id int primary key,label varchar(24),key first_key ((lower(label))),key second_key ((lower(label))))")
			s.exec(t, "insert into choices values (1,'ALICE')")
			s.exec(t, "alter table choices rename index second_key to Chosen")
			q := "select id from choices force index (chosen) where lower(label)='alice'"
			require.Contains(t, fmt.Sprint(queryAllRowsStrings(t, ctx, conn, "explain "+q)), "choices.Chosen")
			require.Equal(t, []int{1}, queryIntList(t, ctx, conn, q))
		})
		t.Run("distinct siblings", func(t *testing.T) {
			s.exec(t, "create table siblings"+schema)
			s.exec(t, "alter table siblings add unique key `ſ`(k)")
			before := s.indexes(t, "siblings")
			require.Len(t, before, 2)
			s.exec(t, "drop index `ſ` on siblings")
			require.Equal(t, before[:1], s.indexes(t, "siblings"))
			s.exec(t, "insert into siblings values (1,'A',1),(2,'B',1)")
			s.exec(t, "alter table siblings rename index s to `ſ`")
			_, err := conn.ExecContext(ctx, "alter table siblings drop index s")
			require.Error(t, err)
			s.exec(t, "drop index `ſ` on siblings")
			s.exec(t, "alter table siblings drop column label")
		})
		for _, mode := range []string{"inplace", "copy"} {
			t.Run(mode, func(t *testing.T) {
				table := "idx_" + mode
				s.exec(t, "create table "+table+schema)
				s.exec(t, "insert into "+table+" values (1,'ALICE',2)")
				before := s.indexes(t, table)[0]
				clause := "rename index S to LookupKey, rename column label to `new title`"
				if mode == "copy" {
					clause = "rename column label to `new title`, rename key s to LookupKey"
				}
				s.exec(t, "alter table "+table+" "+clause+", algorithm="+mode)
				idx := s.indexes(t, table)[0]
				require.Equal(t, "LookupKey", idx.IndexName)
				if mode == "inplace" {
					require.Equal(t, before.IndexTableName, idx.IndexTableName)
					require.Equal(t, before.Parts, idx.Parts)
				}
				require.Equal(t, idx.IndexTableName, s.value(t, "select index_table_name from mo_catalog.mo_indexes where table_id="+renameTableID(table)+" and name='LookupKey' and ordinal_position=1"))
				rows := queryAllRowsStrings(t, ctx, conn, "show index from "+table+" where Key_name='LookupKey'")
				require.Len(t, rows, 1)
				require.Equal(t, "LookupKey", rows[0][2])
				var name, ddl string
				require.NoError(t, conn.QueryRowContext(ctx, "show create table "+table).Scan(&name, &ddl))
				require.Contains(t, ddl, "`LookupKey`")
				require.Contains(t, strings.ToLower(ddl), "lower(`new title`)")
				require.NotContains(t, ddl, "__mo_lower_idx_")
				s.exec(t, "insert into "+table+" values (2,'BOB',3)")
				s.exec(t, "update "+table+" set `new title`='Bob' where id=1")
				for _, hint := range []string{"force", "use", "ignore"} {
					q := "select id from " + table + " " + hint + " index (lookupkey) where lower(`new title`)='bob' order by id"
					require.Equal(t, []int{1, 2}, queryIntList(t, ctx, conn, q))
					_, err := conn.ExecContext(ctx, "select id from "+table+" "+hint+" index (s) where id=1")
					requireMySQLCode(t, err, 1176, hint)
				}
				s.exec(t, "delete from "+table+" where id=1")
				require.Equal(t, []int{2}, queryIntList(t, ctx, conn, "select id from "+table+" force index (LookupKey) where lower(`new title`)='bob'"))
				s.exec(t, "drop index LOOKUPKEY on "+table)
				s.exec(t, "alter table "+table+" drop column `new title`")
			})
		}
	})
}

func (s renameIndexSession) lowerColumnIdentity(t *testing.T) {
	for _, mode := range []string{"inplace", "copy"} {
		for i, cols := range []string{"s varchar(24),`ſ` varchar(24)", "`ſ` varchar(24),s varchar(24)"} {
			for _, tc := range []struct{ old, ascii, long string }{
				{"ſ", "s", "title"}, {"s", "other_col", "ſ"},
			} {
				table := fmt.Sprintf("src_%s_%d_%s", mode, i, tc.ascii)
				t.Run(table, func(t *testing.T) {
					s.exec(t, "create table "+table+"(id int primary key,"+cols+",key ix ((lower(`ſ`))))")
					s.exec(t, "insert into "+table+"(id,s,`ſ`) values(1,'ALICE','BOB'),(2,'BOB','ALICE')")
					newName := tc.long
					if tc.old == "s" {
						newName = tc.ascii
					}
					s.exec(t, "alter table "+table+" rename index ix to iy, rename column `"+tc.old+"` to "+newName+", algorithm="+mode)
					var name, ddl string
					require.NoError(t, s.conn.QueryRowContext(s.ctx, "show create table "+table).Scan(&name, &ddl))
					require.Contains(t, strings.ReplaceAll(strings.ToLower(ddl), "`", ""), "lower("+tc.long+")")
					replay := table + "_replay"
					s.exec(t, strings.Replace(ddl, "`"+table+"`", "`"+replay+"`", 1))
					s.exec(t, "insert into "+replay+" select * from "+table)
					for _, target := range []string{table, replay} {
						require.Equal(t, [][]string{{"ALICE", "BOB"}, {"BOB", "ALICE"}}, queryAllRowsStrings(t, s.ctx, s.conn, "select `"+tc.ascii+"`,`"+tc.long+"` from "+target+" order by id"))
						for _, hint := range []string{"force", "ignore"} {
							q := "select id from " + target + " " + hint + " index (iy) where lower(`" + tc.long + "`)='bob'"
							require.Equal(t, []int{1}, queryIntList(t, s.ctx, s.conn, q), q)
						}
					}
				})
			}
		}
	}
}
