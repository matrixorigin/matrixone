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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCloneDatabaseForeignKeySourceInventory(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		// Give setup and each SQL scenario an independent deadline.
		newContext := func(t *testing.T) context.Context {
			ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
			t.Cleanup(cancel)
			return ctx
		}
		setupCtx := newContext(t)
		conn, err := db.Conn(setupCtx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(ctx context.Context, t *testing.T, statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		count := func(ctx context.Context, t *testing.T, query string, expected int) {
			t.Helper()
			var actual int
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&actual), query)
			require.Equal(t, expected, actual, query)
		}
		const source = "clone_fk_inventory_source"
		const target = "clone_fk_inventory_target"
		const snapshot = "clone_fk_inventory_snapshot"
		const external = "clone_fk_inventory_external"
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
			defer cleanupCancel()
			for _, statement := range []string{"rollback", "drop snapshot if exists " + snapshot, "drop database if exists " + external, "drop database if exists " + target, "drop database if exists " + source} {
				_, err := conn.ExecContext(cleanupCtx, statement)
				assert.NoError(t, err, statement)
			}
		}()
		exec(setupCtx, t, "create database "+source)
		exec(setupCtx, t, "create table "+source+".parent (id int auto_increment primary key, key idx_visibility(id)) auto_increment=10")
		exec(setupCtx, t, "create table "+source+".child (id int primary key, parent_id int, key idx_visibility(parent_id), foreign key (parent_id) references "+source+".parent(id))")
		exec(setupCtx, t, "insert into "+source+".parent values (1),(2)")
		exec(setupCtx, t, "insert into "+source+".child values (10,1)")
		exec(setupCtx, t, "create table "+source+".native_index (id int primary key, score int, key ix_score(score))")
		exec(setupCtx, t, "insert into "+source+".native_index values (1,7)")
		// Independent native tables exercise concurrent CREATE catalog pairs
		// and index buffers in the same atomic database-clone transaction.
		for _, name := range []string{"native_peer_a", "native_peer_b", "native_peer_c"} {
			exec(setupCtx, t, "create table "+source+"."+name+" (id int primary key, marker varchar(50), key ix_marker(marker))")
			exec(setupCtx, t, "insert into "+source+"."+name+" values (1, '"+name+"')")
		}
		exec(setupCtx, t, "create snapshot "+snapshot+" for database "+source)
		exec(setupCtx, t, "insert into "+source+".parent values (99)")
		exec(setupCtx, t, "insert into "+source+".child values (20,2)")
		insertAutoID := func(ctx context.Context, t *testing.T, want int64) {
			t.Helper()
			result, err := conn.ExecContext(ctx, "insert into "+target+".parent values (null)")
			require.NoError(t, err)
			id, err := result.LastInsertId()
			require.NoError(t, err)
			require.Equal(t, want, id)
		}

		// 4.2 clones the durable allocated watermark. It may be ahead of the
		// source cache's next value, so compare the exact persisted contract.
		allocatorNext := func(ctx context.Context, t *testing.T, database, hint string, lowerBound int64) int64 {
			t.Helper()
			var offset int64
			query := "select i.offset from mo_catalog.mo_increment_columns" + hint + " i join mo_catalog.mo_tables" + hint + " t on i.table_id=t.rel_id where t.reldatabase=? and t.relname='parent' and i.col_name='id'"
			require.NoError(t, conn.QueryRowContext(ctx, query, database).Scan(&offset))
			return max(lowerBound, offset+1)
		}

		t.Run("concurrent source foreign key keeps one snapshot", func(t *testing.T) {
			for _, branch := range []bool{false, true} {
				t.Run(fmt.Sprintf("branch=%t", branch), func(t *testing.T) {
					ctx := newContext(t)
					const source = "clone_schema_source"
					const before = "clone_schema_before"
					const raced = "clone_schema_raced"
					const fresh = "clone_schema_fresh"
					create := func(target string) string {
						if branch {
							return "data branch create database " + target + " from " + source
						}
						return "create database " + target + " clone " + source
					}
					defer func() {
						cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
						defer cancel()
						for _, name := range []string{before, raced, fresh, source} {
							statement := "drop database if exists " + name
							if branch && name != source {
								var exists int
								if !assert.NoError(t, conn.QueryRowContext(cleanupCtx, "select count(*) from mo_catalog.mo_database where datname=?", name).Scan(&exists)) || exists == 0 {
									continue
								}
								statement = "data branch delete database " + name
							}
							_, err := conn.ExecContext(cleanupCtx, statement)
							assert.NoError(t, err, name)
						}
					}()
					// A single clone worker makes the catalog's name order deterministic:
					// the child must run before its newly introduced parent dependency.
					previous := runtime.GOMAXPROCS(1)
					defer runtime.GOMAXPROCS(previous)
					exec(ctx, t, "create database "+source)
					for _, table := range []string{"a_child", "z_parent"} {
						exec(ctx, t, "create table "+source+"."+table+" (id int primary key, parent_id int)")
						exec(ctx, t, "insert into "+source+"."+table+" values (1,1)")
					}
					exec(ctx, t, create(before))
					count(ctx, t, "select count(*) from "+before+".a_child where id=1 and parent_id=1", 1)
					peer, err := db.Conn(ctx)
					require.NoError(t, err)
					defer peer.Close()
					var cloneErr error
					func() {
						ready, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
						var observed atomic.Bool
						var release sync.Once
						restore := frontend.SetCloneDatabaseSourceReadHookForTest(func(database string) {
							if database != source || !observed.CompareAndSwap(false, true) {
								return
							}
							close(ready)
							select {
							case <-resume:
							case <-ctx.Done():
							}
						})
						defer restore()
						go func() {
							defer close(done)
							_, cloneErr = conn.ExecContext(ctx, create(raced))
						}()
						defer func() {
							release.Do(func() { close(resume) })
							<-done
						}()
						select {
						case <-ready:
						case <-done:
							t.Fatalf("clone ended before reading source inventory: %v", cloneErr)
						case <-ctx.Done():
							t.Fatal(ctx.Err())
						}
						_, err := peer.ExecContext(ctx, "alter table "+source+".a_child add constraint fk_parent foreign key (parent_id) references "+source+".z_parent(id)")
						require.NoError(t, err)
						release.Do(func() { close(resume) })
						<-done
					}()
					if branch {
						// DATA BRANCH's existing source-row admission rejects a schema
						// changed since inventory rather than publishing stale lineage.
						var sqlErr *mysql.MySQLError
						require.ErrorAs(t, cloneErr, &sqlErr)
						require.Equal(t, moerr.ErrTxnNeedRetry, sqlErr.Number)
						count(ctx, t, "select count(*) from mo_catalog.mo_database where datname='"+raced+"'", 0)
					} else if assert.NoError(t, cloneErr) {
						count(ctx, t, "select count(*) from "+raced+".a_child where id=1 and parent_id=1", 1)
						count(ctx, t, "select count(*) from "+raced+".z_parent where id=1", 1)
						count(ctx, t, "select count(*) from mo_catalog.mo_foreign_keys where db_name='"+raced+"'", 0)
					}
					exec(ctx, t, create(fresh))
					count(ctx, t, "select count(*) from "+fresh+".a_child where id=1 and parent_id=1", 1)
					count(ctx, t, "select count(*) from mo_catalog.mo_foreign_keys where db_name='"+fresh+"' and table_name='a_child' and refer_db_name='"+fresh+"' and refer_table_name='z_parent'", 1)
				})
			}
		})

		t.Run("hidden allocator keeps user auto increment independent", func(t *testing.T) {
			ctx := newContext(t)
			defer func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				for _, statement := range []string{"drop database if exists " + target, "drop table if exists " + source + ".allocator_tail"} {
					_, err := conn.ExecContext(cleanupCtx, statement)
					assert.NoError(t, err, statement)
				}
			}()
			exec(ctx, t, "create table "+source+".allocator_tail (user_id smallint auto_increment, marker int)")
			// Explicit user values stay small while the hidden row-ID allocator
			// advances past SMALLINT's range. A later copy must not mix them.
			for start := 1; start <= 40000; start += 10000 {
				exec(ctx, t, fmt.Sprintf("insert into %s.allocator_tail select 1, result from generate_series(%d,%d) g", source, start, start+9999))
			}
			var sourceUserOffset uint64
			require.NoError(t, conn.QueryRowContext(ctx, "select offset from mo_catalog.mo_increment_columns where table_id=(select rel_id from mo_catalog.mo_tables where reldatabase='"+source+"' and relname='allocator_tail') and col_name='user_id'").Scan(&sourceUserOffset))
			require.LessOrEqual(t, sourceUserOffset, uint64(32767), "the source user allocator must still have SMALLINT capacity")
			exec(ctx, t, "create database "+target+" clone "+source)
			var extraBytes []byte
			require.NoError(t, conn.QueryRowContext(ctx, "select extra_info from mo_catalog.mo_tables where reldatabase='"+target+"' and relname='allocator_tail'").Scan(&extraBytes))
			var extra api.SchemaExtra
			require.NoError(t, extra.Unmarshal(extraBytes))
			// The durable source offset includes unused reserved IDs. A clone may
			// retain a smaller consumed watermark, but never the hidden allocator.
			require.GreaterOrEqual(t, extra.AutoIncrOffset, uint64(1))
			require.LessOrEqual(t, extra.AutoIncrOffset, sourceUserOffset, "table-level AUTO_INCREMENT must stay within the user allocator")
			exec(ctx, t, "alter table "+target+".allocator_tail modify column marker bigint")
			result, err := conn.ExecContext(ctx, "insert into "+target+".allocator_tail (marker) values (40001)")
			require.NoError(t, err)
			id, err := result.LastInsertId()
			require.NoError(t, err)
			require.Greater(t, id, int64(1))
			require.LessOrEqual(t, id, int64(32767))
			count(ctx, t, "select count(*) from "+target+".allocator_tail where marker=40001 and user_id="+fmt.Sprint(id), 1)
		})

		for _, historical := range []bool{false, true} {
			t.Run(fmt.Sprintf("historical=%t", historical), func(t *testing.T) {
				ctx := newContext(t)
				cloneSQL := "create database " + target + " clone " + source
				expected := 2
				expectedParents := 3
				nextID := int64(100)
				if historical {
					cloneSQL += " {snapshot='" + snapshot + "'}"
					expected = 1
					expectedParents = 2
					nextID = 10
				}
				sourceHint := ""
				if historical {
					var physical int64
					require.NoError(t, conn.QueryRowContext(ctx, "select ts from mo_catalog.mo_snapshots where sname='"+snapshot+"'").Scan(&physical))
					sourceHint = fmt.Sprintf(" {MO_TS=%d}", physical)
				}
				nextID = allocatorNext(ctx, t, source, sourceHint, nextID)
				exec(ctx, t, cloneSQL)
				t.Cleanup(func() {
					cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
					defer cancel()
					_, cleanupErr := conn.ExecContext(cleanupCtx, "drop database if exists "+target)
					assert.NoError(t, cleanupErr)
				})

				indexMetadata := func(database, hint string) []string {
					query := "select concat_ws('|', t.relname,i.name,i.type,coalesce(i.algo,''),coalesce(i.algo_params,''),cast(i.is_visible as varchar),cast(i.hidden as varchar),i.comment,i.column_name,cast(i.ordinal_position as varchar),coalesce(i.options,'')) " +
						"from mo_catalog.mo_indexes" + hint + " i join mo_catalog.mo_tables" + hint +
						" t on i.table_id=t.rel_id where t.reldatabase='" + database + "' order by t.relname,i.name,i.ordinal_position"
					rows, err := conn.QueryContext(ctx, query)
					require.NoError(t, err)
					defer rows.Close()
					var metadata []string
					for rows.Next() {
						var value string
						require.NoError(t, rows.Scan(&value))
						metadata = append(metadata, value)
					}
					require.NoError(t, rows.Err())
					return metadata
				}
				require.Equal(t, indexMetadata(source, sourceHint), indexMetadata(target, ""))
				var table, ddl string
				require.NoError(t, conn.QueryRowContext(ctx, "show create table "+target+".native_index").Scan(&table, &ddl))
				require.Contains(t, ddl, "ix_score")
				count(ctx, t, "select count(*) from "+target+".native_index where score=7", 1)
				for _, name := range []string{"native_peer_a", "native_peer_b", "native_peer_c"} {
					count(ctx, t, "select count(*) from "+target+"."+name+" where id=1 and marker='"+name+"'", 1)
				}
				count(ctx, t, "select count(*) from "+target+".parent", expectedParents)
				count(ctx, t, "select count(*) from "+target+".child", expected)
				insertAutoID(ctx, t, nextID)
				for _, name := range []string{"parent", "child"} {
					var table, ddl string
					err := conn.QueryRowContext(ctx, "show create table "+target+"."+name).Scan(&table, &ddl)
					require.NoError(t, err)
					require.Equal(t, name, table)
				}
				count(ctx, t, "select count(*) from mo_catalog.mo_foreign_keys where db_name = '"+target+"' and table_name = 'child' and refer_db_name = '"+target+"' and refer_table_name = 'parent'", 1)
				_, err := conn.ExecContext(ctx, "insert into "+target+".child values (30,999)")
				require.Error(t, err)
				exec(ctx, t, "insert into "+target+".parent values (3)")
				exec(ctx, t, "insert into "+target+".child values (30,3)")
				count(ctx, t, "select count(*) from "+target+".child", expected+1)
				count(ctx, t, "select count(*) from "+source+".child", 2)
				if !historical {
					exec(ctx, t, "delete from "+target+".parent where id >= 99")
					copiedNext := allocatorNext(ctx, t, target, "", 4)
					exec(ctx, t, "create table "+target+".copied_parent clone "+target+".parent")
					res, err := conn.ExecContext(ctx, "insert into "+target+".copied_parent values (null)")
					require.NoError(t, err)
					id, err := res.LastInsertId()
					require.NoError(t, err)
					require.EqualValues(t, copiedNext, id)
				}
				exec(ctx, t, "drop database "+target)
			})
		}
		for _, branch := range []bool{false, true} {
			t.Run(fmt.Sprintf("target binds a preexisting forward reference branch=%t", branch), func(t *testing.T) {
				ctx := newContext(t)
				cloneSQL := "create database " + target + " clone " + source
				if branch {
					cloneSQL = "data branch create database " + target + " from " + source
				}
				exec(ctx, t, "create table "+source+".plain (id int primary key)")
				exec(ctx, t, "insert into "+source+".plain values (1)")
				exec(ctx, t, "create database "+external)
				exec(ctx, t, "set foreign_key_checks = 0")
				exec(ctx, t, "create table "+external+".child (id int primary key, parent_id int, "+
					"constraint fk_external_plain foreign key (parent_id) references "+target+".plain(id))")
				exec(ctx, t, "set foreign_key_checks = 1")

				exec(ctx, t, cloneSQL)
				exec(ctx, t, "insert into "+external+".child values (1,1)")
				_, err := conn.ExecContext(ctx, "insert into "+external+".child values (2,999)")
				require.ErrorContains(t, err, "foreign key constraint fails")
				_, err = conn.ExecContext(ctx, "delete from "+target+".plain where id=1")
				require.ErrorContains(t, err, "foreign key constraint fails")
				exec(ctx, t, "drop database "+external)
				exec(ctx, t, "drop database "+target)
				exec(ctx, t, "drop table "+source+".plain")
			})
		}
		t.Run("shared objects and the mutable tail keep the source snapshot", func(t *testing.T) {
			ctx := newContext(t)
			exec(ctx, t, "insert into "+source+".native_index values (2,8),(3,9)")
			exec(ctx, t, "select mo_ctl('dn','flush','"+source+".native_index')")
			exec(ctx, t, "delete from "+source+".native_index where id=3")
			exec(ctx, t, "update "+source+".native_index set score=80 where id=2")
			exec(ctx, t, "insert into "+source+".native_index values (4,40),(5,50)")
			exec(ctx, t, "delete from "+source+".native_index where id=5")

			exec(ctx, t, "create database "+target+" clone "+source)
			for _, database := range []string{target, source} {
				count(ctx, t, "select count(*) from "+database+".native_index", 3)
				count(ctx, t, "select count(*) from "+database+".native_index where (id,score) in ((1,7),(2,80),(4,40))", 3)
				count(ctx, t, "select count(*) from "+database+".native_index where score in (8,9,50)", 0)
			}
			count(ctx, t, "select count(*) from "+target+".native_index force index (ix_score) where score=80", 1)
			count(ctx, t, "select count(*) from "+target+".native_index force index (ix_score) where score=9", 0)
			exec(ctx, t, "delete from "+target+".native_index where id=4")
			count(ctx, t, "select count(*) from "+source+".native_index where id=4 and score=40", 1)
			exec(ctx, t, "drop database "+target)
		})

		for _, branch := range []bool{false, true} {
			t.Run(fmt.Sprintf("a failed independent table aborts all workers branch=%t", branch), func(t *testing.T) {
				ctx := newContext(t)
				cloneSQL := "create database " + target + " clone " + source
				if branch {
					cloneSQL = "data branch create database " + target + " from " + source
				}
				exec(ctx, t, "select enable_fault_injection()")
				exec(ctx, t, "select add_fault_point('fj/cn/clone_fails',':::','echo',40,'"+target+".native_peer_b')")
				defer func() {
					_, _ = conn.ExecContext(context.Background(), "select remove_fault_point('fj/cn/clone_fails')")
				}()
				_, err := conn.ExecContext(ctx, cloneSQL)
				require.ErrorContains(t, err, "injected table clone error")
				exec(ctx, t, "select remove_fault_point('fj/cn/clone_fails')")
				// Rollback must keep the source's shared immutable objects.
				count(ctx, t, "select count(*) from "+source+".native_index where (id,score) in ((1,7),(2,80),(4,40))", 3)
				count(ctx, t, "select count(*) from mo_catalog.mo_database where datname='"+target+"'", 0)
				exec(ctx, t, cloneSQL)
				for _, name := range []string{"native_peer_a", "native_peer_b", "native_peer_c"} {
					count(ctx, t, "select count(*) from "+target+"."+name+" where id=1 and marker='"+name+"'", 1)
				}
				exec(ctx, t, "drop database "+target)
			})
		}
		t.Run("cross database foreign keys and nested views preserve dependency scope", func(t *testing.T) {
			ctx := newContext(t)
			t.Cleanup(func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				for _, statement := range []string{
					"drop database if exists " + target,
					"drop view if exists " + source + ".v_nested",
					"drop view if exists " + source + ".v_external",
					"drop view if exists " + source + ".v_qualified",
					"drop view if exists " + source + ".v_local",
					"drop table if exists " + source + ".outgoing",
					"drop database if exists " + external,
				} {
					_, err := conn.ExecContext(cleanupCtx, statement)
					assert.NoError(t, err, statement)
				}
			})
			exec(ctx, t, "create database "+external)
			exec(ctx, t, "create table "+external+".parent (id int primary key, label varchar(40))")
			exec(ctx, t, "insert into "+external+".parent values (1,'external original')")
			exec(ctx, t, "create table "+external+".incoming (id int primary key, parent_id int, foreign key (parent_id) references "+source+".native_peer_a(id))")
			exec(ctx, t, "insert into "+external+".incoming values (1,1)")
			exec(ctx, t, "create table "+source+".outgoing (id int primary key, local_id int, external_id int, "+
				"constraint fk_local foreign key (local_id) references "+source+".parent(id), "+
				"constraint fk_external foreign key (external_id) references "+external+".parent(id))")
			exec(ctx, t, "insert into "+source+".outgoing values (1,1,1)")
			exec(ctx, t, "use "+source)
			exec(ctx, t, "create view "+source+".v_local as select id from parent")
			exec(ctx, t, "create view "+source+".v_qualified as select id from "+source+".v_local")
			exec(ctx, t, "create view "+external+".v_parent as select id,label from "+external+".parent")
			exec(ctx, t, "create view "+source+".v_external as select id,label from "+external+".v_parent")
			exec(ctx, t, "create view "+source+".v_nested as select l.id,e.label from "+source+".v_qualified l join "+source+".v_external e on l.id=e.id")

			exec(ctx, t, "use "+external)
			exec(ctx, t, "create database "+target+" clone "+source)
			count(ctx, t, "select count(*) from parent where id=1 and label='external original'", 1)
			count(ctx, t, "select count(*) from "+target+".v_nested where id=1 and label='external original'", 1)
			count(ctx, t, "select count(*) from mo_catalog.mo_foreign_keys where db_name='"+target+"' and table_name='outgoing' and constraint_name='fk_local' and refer_db_name='"+target+"' and refer_table_name='parent'", 1)
			count(ctx, t, "select count(*) from mo_catalog.mo_foreign_keys where db_name='"+target+"' and table_name='outgoing' and constraint_name='fk_external' and refer_db_name='"+external+"' and refer_table_name='parent'", 1)
			exec(ctx, t, "insert into "+target+".parent values (500)")
			exec(ctx, t, "insert into "+target+".outgoing values (2,500,1)")
			count(ctx, t, "select count(*) from "+target+".v_qualified where id=500", 1)
			count(ctx, t, "select count(*) from "+source+".v_qualified where id=500", 0)
			for _, statement := range []string{
				"insert into " + source + ".outgoing values (2,500,1)",
				"insert into " + target + ".outgoing values (3,999,1)",
				"insert into " + target + ".outgoing values (3,500,999)",
				"delete from " + target + ".parent where id=500",
				"delete from " + source + ".native_peer_a where id=1",
				"delete from " + external + ".parent where id=1",
			} {
				_, err := conn.ExecContext(ctx, statement)
				require.ErrorContains(t, err, "foreign key constraint fails", statement)
			}
			// An incoming FK outside the cloned database still belongs to its
			// original parent; the cloned parent must not inherit that reverse link.
			exec(ctx, t, "delete from "+target+".native_peer_a where id=1")
			count(ctx, t, "select count(*) from "+source+".native_peer_a where id=1 and marker='native_peer_a'", 1)
			exec(ctx, t, "update "+external+".parent set label='external updated' where id=1")
			count(ctx, t, "select count(*) from "+target+".v_nested where id=1 and label='external updated'", 1)
			exec(ctx, t, "drop database "+target)
			exec(ctx, t, "drop view "+external+".v_parent")
			_, err := conn.ExecContext(ctx, "create database "+target+" clone "+source)
			require.ErrorContains(t, err, "v_parent")
			count(ctx, t, "select count(*) from parent where id=1 and label='external updated'", 1)
			count(ctx, t, "select count(*) from mo_catalog.mo_database where datname='"+target+"'", 0)
		})

		if !t.Run("explicit transaction rolls back catalog inventory", func(t *testing.T) {
			ctx := newContext(t)
			exec(ctx, t, "begin")
			exec(ctx, t, "create database "+target+" clone "+source)
			count(ctx, t, "select count(*) from "+target+".child", 2)
			insertAutoID(ctx, t, allocatorNext(ctx, t, source, "", 100))
			var databaseID uint64
			require.NoError(t, conn.QueryRowContext(ctx,
				"select dat_id from mo_catalog.mo_database where datname = '"+target+"'").Scan(&databaseID))
			indexMetadata := fmt.Sprintf("select count(*) from mo_catalog.mo_indexes where database_id = %d and name = 'ix_score' and column_name = 'score'", databaseID)
			count(ctx, t, indexMetadata, 1)
			exec(ctx, t, "rollback")
			count(ctx, t, indexMetadata, 0)
			count(ctx, t, "select count(*) from mo_catalog.mo_database where datname = '"+target+"'", 0)
			count(ctx, t, "select count(*) from mo_catalog.mo_foreign_keys where db_name = '"+target+"'", 0)
		}) {
			// The enclosing cleanup rolls back before closing the shared connection.
			return
		}

		t.Run("system catalog copies remain cloneable", func(t *testing.T) {
			ctx := newContext(t)
			const first, second = "clone_inventory_catalog_first", "clone_inventory_catalog_second"
			t.Cleanup(func() {
				for _, database := range []string{second, first} {
					cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
					_, err := db.ExecContext(cleanupCtx, "drop database if exists "+database)
					cancel()
					assert.NoError(t, err, database)
				}
			})
			// These statements use fully qualified names and need no session state.
			// Keep their deadlines away from the connection shared by the other cases.
			_, err := db.ExecContext(ctx, "create database "+first+" clone mo_catalog")
			require.NoError(t, err)
			_, err = db.ExecContext(ctx, "create database "+second+" clone "+first)
			require.NoError(t, err)
			var rows int
			require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+second+".mo_database where datname=?", source).Scan(&rows))
			require.Equal(t, 1, rows)
		})

		t.Run("restored views retain their database resolution", func(t *testing.T) {
			ctx := newContext(t)
			const database, snapshot = "clone_inventory_restore_views", "clone_inventory_restore_views_snapshot"
			defer func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				for _, statement := range []string{"drop snapshot if exists " + snapshot, "drop database if exists " + database} {
					_, err := conn.ExecContext(cleanupCtx, statement)
					assert.NoError(t, err, statement)
				}
			}()
			exec(ctx, t, "create database "+database)
			exec(ctx, t, "use "+database)
			exec(ctx, t, "create table t(id int primary key)")
			exec(ctx, t, "insert into t values (7)")
			exec(ctx, t, "create view v as select id from t")
			exec(ctx, t, "create snapshot "+snapshot+" for database "+database)
			exec(ctx, t, "drop database "+database)
			restoreSQL := "restore database " + database + "{snapshot='" + snapshot + "'}"
			exec(ctx, t, restoreSQL)
			count(ctx, t, "select count(*) from "+database+".v where id=7", 1)

			var noDB *mysql.MySQLError
			err := conn.QueryRowContext(ctx, "select count(*) from v where id=7").Scan(new(int))
			require.ErrorAs(t, err, &noDB)
			require.Equal(t, moerr.ER_NO_DB_ERROR, noDB.Number)

			exec(ctx, t, "use mo_catalog")
			exec(ctx, t, restoreSQL)
			count(ctx, t, "select count(*) from mo_database where datname='"+database+"'", 1)

			exec(ctx, t, "use "+database)
			count(ctx, t, "select count(*) from v where id=7", 1)
			exec(ctx, t, "drop view v")
			exec(ctx, t, "drop table t")
		})

		t.Run("subscribed views retain the source account", func(t *testing.T) {
			ctx := newContext(t)
			const database, account, publication = "clone_inventory_view_source", "clone_inventory_view_account", "clone_inventory_view_publication"
			defer func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				for _, statement := range []string{"drop account if exists " + account, "drop publication if exists " + publication, "drop database if exists " + database} {
					_, err := conn.ExecContext(cleanupCtx, statement)
					assert.NoError(t, err)
				}
			}()
			exec(ctx, t, "create database "+database)
			exec(ctx, t, "create table "+database+".t(id int primary key)")
			exec(ctx, t, "insert into "+database+".t values (7)")
			exec(ctx, t, "create view "+database+".v as select * from "+database+".t")
			exec(ctx, t, "create account "+account+" admin_name rootv identified by '111'")
			exec(ctx, t, "create publication "+publication+" database "+database+" account "+account)
			subscriber, err := sql.Open("mysql", fmt.Sprintf("%s#rootv:111@tcp(127.0.0.1:%d)/", account, cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			defer subscriber.Close()
			for _, statement := range []string{"create database subscribed from sys publication " + publication, "create database copied clone subscribed"} {
				_, err := subscriber.ExecContext(ctx, statement)
				require.NoError(t, err, statement)
			}
			var id int
			require.NoError(t, subscriber.QueryRowContext(ctx, "select id from copied.v").Scan(&id))
			require.Equal(t, 7, id)
		})
	})
}
