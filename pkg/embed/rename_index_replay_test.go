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
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type renameIndexSession struct {
	ctx  context.Context
	conn *sql.Conn
}

func (s renameIndexSession) exec(t *testing.T, q string) {
	t.Helper()
	_, err := s.conn.ExecContext(s.ctx, q)
	require.NoError(t, err, q)
}

func (s renameIndexSession) value(t *testing.T, q string) string {
	t.Helper()
	return string(querySingleBytes(t, s.ctx, s.conn, q))
}

func renameTableID(table string) string {
	return "(select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname=" + sqlquote.String(table) + ")"
}

func (s renameIndexSession) indexes(t *testing.T, table string) []*plan.IndexDef {
	t.Helper()
	data := querySingleBytes(t, s.ctx, s.conn, "select `constraint` from mo_catalog.mo_tables where rel_id="+renameTableID(table))
	var def engine.ConstraintDef
	require.NoError(t, def.UnmarshalBinary(data))
	for _, c := range def.Cts {
		if idx, ok := c.(*engine.IndexDef); ok {
			return idx.Indexes
		}
	}
	t.Fatalf("missing index constraints for %s", table)
	return nil
}

func TestRenameIndexReplayWire(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
		defer cancel()
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		s := renameIndexSession{ctx, conn}
		s.exec(t, "create database idx_replay")
		defer func() {
			clean, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			_, e := db.ExecContext(clean, "drop database idx_replay")
			require.NoError(t, e)
		}()
		s.exec(t, "use idx_replay")
		t.Run("renamed fulltext include", func(t *testing.T) {
			s.exec(t, "set experimental_fulltext2_index=1")
			defer s.exec(t, "set experimental_fulltext2_index=0")
			s.exec(t, "create table inc_t(id bigint primary key, body varchar(8), tag int) collate utf8mb4_bin")
			s.exec(t, "alter table inc_t modify body varchar(16), rename column tag to label, add fulltext2 ft(body) include(label)")
			var name, ddl string
			require.NoError(t, conn.QueryRowContext(ctx, "show create table inc_t").Scan(&name, &ddl))
			require.Contains(t, ddl, "FULLTEXT2 `ft`(`body`) INCLUDE (`label`)")
		})
		t.Run("renamed primary key locator", func(t *testing.T) {
			s.exec(t, "create table locator_t(k int, id int primary key)")
			s.exec(t, "insert into locator_t values (7, 11)")
			s.exec(t, "alter table locator_t rename column id to new_id, add index ix(k)")
			indexes := s.indexes(t, "locator_t")
			require.Len(t, indexes, 1)
			require.Equal(t, []string{"k", catalog.CreateAlias("new_id")}, indexes[0].Parts)
			s.exec(t, "insert into locator_t values (7, 12)")
			require.Equal(t, "23", s.value(t, "select sum(new_id) from locator_t where k=7"))
		})
		t.Run("distinct keys", func(t *testing.T) {
			s.exec(t, "create table siblings(id int primary key, a int, b int, unique key s(a))")
			s.exec(t, "alter table siblings add index `ſ`(b)")
			before := s.indexes(t, "siblings")
			require.Len(t, before, 2)
			s.exec(t, "drop index `ſ` on siblings")
			_, e := conn.ExecContext(ctx, "insert into siblings values(1,7,1),(2,7,2)")
			requireMySQLCode(t, e, 1062, "s must still enforce uniqueness")
			require.Equal(t, before[:1], s.indexes(t, "siblings"))
		})
		t.Run("distinct keys reverse", func(t *testing.T) {
			s.exec(t, "create table reverse_keys(id int primary key, a int, b int, key `ſ`(b))")
			s.exec(t, "create unique index s on reverse_keys(a)")
			s.exec(t, "alter table reverse_keys rename index S to KeepMe, alter index keepme invisible")
			s.exec(t, "create table like_keys like reverse_keys")
			require.Equal(t, "KeepMe", s.value(t, "select distinct name from mo_catalog.mo_indexes where table_id="+renameTableID("like_keys")+" and is_visible=0"))
			s.exec(t, "alter table reverse_keys drop index `ſ`")
			require.Equal(t, "KeepMe", s.indexes(t, "reverse_keys")[0].IndexName)
		})
		for i, clause := range []string{
			"rename key a to x, rename column c to z",
			"rename column c to z, rename index a to x, rename index b to a",
			"rename index a to x, add index a(e(3)), rename column c to z",
		} {
			table := fmt.Sprintf("prefix_%d", i)
			t.Run(table, func(t *testing.T) {
				s.exec(t, "create table "+table+"(id int primary key,c varchar(30),d varchar(30),e varchar(30), key a(c(5)),key b(d(2)))")
				alter := "alter table " + table + " " + clause + ", algorithm=inplace"
				s.exec(t, "begin")
				defer func() { _, _ = conn.ExecContext(ctx, "rollback") }()
				s.exec(t, alter)
				s.exec(t, "rollback")
				assertSubPartMetadata(t, ctx, conn, table, "a", "c", 5)
				s.exec(t, alter)
				check := func(n, col string, width int64) {
					t.Helper()
					assertSubPartMetadata(t, ctx, conn, table, n, col, width)
					params := s.value(t, "select distinct algo_params from mo_catalog.mo_indexes where table_id="+renameTableID(table)+" and name="+sqlquote.String(n))
					require.Equal(t, map[string]int{col: int(width)}, catalog.IndexPrefixLengthsFromParams(params))
				}
				if i == 1 {
					check("a", "d", 2)
				}
				if i == 2 {
					check("a", "e", 3)
				}
				check("x", "z", 5)
				var n, ddl string
				require.NoError(t, conn.QueryRowContext(ctx, "show create table "+table).Scan(&n, &ddl))
				require.Contains(t, ddl, "`z`(5)")
				s.exec(t, "create table "+table+"_like like "+table)
				assertSubPartMetadata(t, ctx, conn, table+"_like", "x", "z", 5)
			})
		}
		for _, algo := range []string{"fulltext", "fulltext2"} {
			t.Run(algo, func(t *testing.T) {
				table := "options_" + algo
				s.exec(t, "set experimental_"+algo+"_index=1")
				s.exec(t, "create table "+table+"(id bigint primary key,body text,k int,key a(k))")
				s.exec(t, "create "+algo+" index ft on "+table+"(body) with parser ngram")
				original := map[string]*plan.IndexDef{}
				for _, idx := range s.indexes(t, table) {
					if idx.IndexName == "ft" {
						require.Equal(t, "ngram", idx.Option.GetParserName())
						require.Equal(t, int32(3), idx.Option.GetNgramTokenSize())
						original[idx.IndexTableName] = idx
					}
				}
				require.NotEmpty(t, original)
				for _, clause := range []string{"alter index a invisible", "rename index a to b", "rename key ft to FtRenamed"} {
					s.exec(t, "alter table "+table+" "+clause)
					members := s.indexes(t, table)
					require.Len(t, members, len(original)+1)
					for _, idx := range members {
						if old := original[idx.IndexTableName]; old != nil {
							if clause == "rename key ft to FtRenamed" {
								old.IndexName = "FtRenamed"
							}
							require.Equal(t, old, idx)
						}
					}
				}
			})
		}
		t.Run("new copy index", func(t *testing.T) {
			s.exec(t, "create table inline_uq(id int primary key)")
			s.exec(t, "alter table inline_uq add column k int unique, rename index k to MiXeD")
			require.Equal(t, "MiXeD", s.indexes(t, "inline_uq")[0].IndexName)
			require.Equal(t, "MiXeD", s.value(t, "select distinct name from mo_catalog.mo_indexes where table_id="+renameTableID("inline_uq")+" and column_name='k'"))
		})
		for _, kind := range []string{"copy", "like", "clone", "master"} {
			t.Run("partition_"+kind, func(t *testing.T) {
				table := "part_" + kind
				s.exec(t, "create table "+table+"(id int primary key,tag varchar(20)) partition by hash(id) partitions 2")
				s.exec(t, "insert into "+table+" values(1,'x'),(2,'x'),(3,'y')")
				if kind == "master" {
					s.exec(t, "alter table "+table+" add index mi using master(tag)")
				} else {
					s.exec(t, "alter table "+table+" add index mi(tag)")
				}
				if kind == "copy" {
					s.exec(t, "alter table "+table+" alter index mi invisible")
				}
				q := "alter table " + table + " rename index mi to MiXeD"
				if kind == "copy" || kind == "master" {
					s.exec(t, q+",add column extra int,algorithm=copy")
				} else {
					s.exec(t, q)
					s.exec(t, "create table "+table+"_dst "+kind+" "+table)
					table += "_dst"
					if kind == "like" {
						s.exec(t, "insert into "+table+" values(1,'x'),(2,'x'),(3,'y')")
					}
				}
				id := renameTableID(table)
				rows, err := conn.QueryContext(ctx, "select partition_table_name from mo_catalog.mo_partition_tables where primary_table_id="+id)
				require.NoError(t, err)
				defer rows.Close()
				names := []string{table}
				for rows.Next() {
					var name string
					require.NoError(t, rows.Scan(&name))
					names = append(names, name)
				}
				require.NoError(t, rows.Err())
				require.Len(t, names, 3)
				for _, name := range names {
					idx := s.indexes(t, name)[0]
					require.Equal(t, "MiXeD", idx.IndexName, name)
					if kind == "copy" {
						require.False(t, idx.Visible, name)
						require.Equal(t, "0", s.value(t, "select max(is_visible) from mo_catalog.mo_indexes where table_id="+renameTableID(name)+" and name='MiXeD'"), name)
					}
					require.Equal(t, "MiXeD", s.value(t, "select distinct name from mo_catalog.mo_indexes where table_id="+renameTableID(name)+" and column_name='tag'"), name)
				}
				require.Equal(t, []int{1, 2}, queryIntList(t, ctx, conn, "select id from "+table+" where tag='x' order by id"))
				if kind == "copy" {
					s.exec(t, "alter table "+table+" alter index mixed visible")
				}
				for _, hint := range []string{"force", "ignore"} {
					require.Equal(t, []int{1, 2}, queryIntList(t, ctx, conn, "select id from "+table+" "+hint+" index(mixed) where tag='x' order by id"))
				}
			})
		}
		t.Run("reindex clause order", func(t *testing.T) {
			s.exec(t, "set experimental_ivf_index=1")
			s.exec(t, "create table multi(id bigint primary key,x vecf32(3) not null,y vecf32(3) not null)")
			s.exec(t, "create index a using ivfflat on multi(x) lists=1 op_type 'vector_l2_ops'")
			s.exec(t, "create index b using ivfflat on multi(y) lists=1 op_type 'vector_l2_ops'")
			before := s.indexes(t, "multi")
			prefix := "alter table multi alter reindex a ivfflat lists=2, rename index a to c, rename index b to a, alter reindex a ivfflat "
			s.exec(t, prefix+"lists=4")
			after := s.indexes(t, "multi")
			require.Len(t, after, len(before))
			for i, idx := range after {
				require.Equal(t, before[i].IndexTableName, idx.IndexTableName)
				params, e := catalog.IndexParamsStringToMap(idx.IndexAlgoParams)
				require.NoError(t, e)
				require.Equal(t, map[string]string{"c": "2", "a": "4"}[idx.IndexName], params[catalog.IndexAlgoParamLists])
				oldVars, e := catalog.IndexParamsSessionVars(before[i].IndexAlgoParams)
				require.NoError(t, e)
				vars, e := catalog.IndexParamsSessionVars(idx.IndexAlgoParams)
				require.NoError(t, e)
				require.Equal(t, oldVars, vars)
				require.JSONEq(t, idx.IndexAlgoParams, s.value(t, "select distinct algo_params from mo_catalog.mo_indexes where table_id="+renameTableID("multi")+" and index_table_name="+sqlquote.String(idx.IndexTableName)))
			}
			_, e := conn.ExecContext(ctx, "alter table multi alter reindex a ivfflat lists=3, alter reindex a ivfflat m=32")
			require.Error(t, e)
			require.Equal(t, after, s.indexes(t, "multi"))
		})
		t.Run("identifier limit", func(t *testing.T) {
			s.exec(t, "create table lim(id int primary key,k int,key a(k))")
			name := sqlquote.Ident(strings.Repeat("界", 65))
			_, e := conn.ExecContext(ctx, "alter table lim rename key a to "+name+",rename index "+name+" to b,algorithm=copy")
			requireMySQLCode(t, e, 1059, "intermediate index name")
			require.Equal(t, "a", s.indexes(t, "lim")[0].IndexName)
		})
		for _, algo := range []string{"hnsw", "ivfflat"} {
			t.Run("restore_"+algo, func(t *testing.T) { s.restore(t, cluster, cn.RawService().(cnservice.Service), algo) })
		}
	})
}

func (s renameIndexSession) restore(t *testing.T, cluster Cluster, writer cnservice.Service, algo string) {
	src := "src_" + algo
	dst := "dst_" + algo
	opts := " op_type 'vector_l2_ops' force_sync"
	if algo == "ivfflat" {
		s.exec(t, "set experimental_ivf_index=1")
		opts = " lists=1 op_type 'vector_l2_ops' async force_sync"
	} else {
		s.exec(t, "set experimental_hnsw_index=1")
	}
	s.exec(t, "create table "+src+"(id bigint primary key,v vecf32(3) not null)")
	s.exec(t, "insert into "+src+" values(1,'[1,2,3]'),(2,'[4,5,6]')")
	s.exec(t, "create index prev_ix using "+algo+" on "+src+"(v)"+opts)
	log := " from mo_catalog.mo_iscp_log where account_id=0 and table_id=" + renameTableID(dst) + " and drop_at is null"
	type checkpoint struct {
		SQL      string
		Progress string
	}
	read := func(index string) checkpoint {
		t.Helper()
		var raw, progress string
		require.NoError(t, s.conn.QueryRowContext(s.ctx, "select job_spec,concat(watermark,cast(job_status as varchar))"+log+" and job_name="+sqlquote.String("index_"+index)).Scan(&raw, &progress))
		var spec struct{ IndexName, InitSQL string }
		require.NoError(t, json.Unmarshal([]byte(raw), &spec))
		require.Equal(t, index, spec.IndexName)
		data, e := base64.StdEncoding.DecodeString(spec.InitSQL)
		require.NoError(t, e)
		return checkpoint{string(data), progress}
	}
	// Hold discovery through clone, aborted rename and committed handoff.
	// The runtime stays available to fence previous generations.
	func() {
		if fault.Enable() {
			defer fault.Disable()
		}
		remove, e := objectio.InjectCDCExecutor("applyISCPLog")
		require.NoError(t, e)
		defer func() { removed, e := remove(); require.NoError(t, e); require.True(t, removed) }()
		s.exec(t, "create table "+dst+" clone "+src)
		old := read("prev_ix")
		require.Contains(t, old.SQL, "ALTER REINDEX `prev_ix`")
		q := "alter table " + dst + " rename index prev_ix to `mid``ix`,rename key `mid``ix` to later_ix"
		s.exec(t, "begin")
		defer func() { _, _ = s.conn.ExecContext(s.ctx, "rollback") }()
		s.exec(t, q)
		s.exec(t, "rollback")
		require.Equal(t, old, read("prev_ix"))
		s.exec(t, q)
		require.Equal(t, "1", s.value(t, "select count(*)"+log))
		now := read("later_ix")
		require.Equal(t, old.Progress, now.Progress)
		require.Equal(t, "ALTER TABLE `idx_replay`.`"+dst+"` ALTER REINDEX `later_ix` "+algo+" FORCE_SYNC", now.SQL)
		s.exec(t, "alter table "+dst+" add index prev_ix(id)")
	}()
	s.exec(t, "insert into "+dst+" values(3,'[9,10,11]')")
	waitFulltext2CDC(t, cluster, fulltext2CDCTarget(writer), s.conn, dst, "later_ix")
	require.Equal(t, []int{3}, queryIntList(t, s.ctx, s.conn, "select id from "+dst+" order by l2_distance(v,'[9,10,11]') limit 1"))
}
