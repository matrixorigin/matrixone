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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type cloneInventorySession struct {
	t      *testing.T
	ctx    context.Context
	cancel context.CancelFunc
	conn   *sql.Conn
}

func (s cloneInventorySession) close() {
	defer s.cancel()
	s.conn.Close()
}

func (s cloneInventorySession) exec(statement string) sql.Result {
	s.t.Helper()
	result, err := s.conn.ExecContext(s.ctx, statement)
	require.NoError(s.t, err, statement)
	return result
}

func (s cloneInventorySession) count(query string, expected int) {
	s.t.Helper()
	var actual int
	require.NoError(s.t, s.conn.QueryRowContext(s.ctx, query).Scan(&actual), query)
	require.Equal(s.t, expected, actual, query)
}

func TestCloneDatabaseForeignKeySourceInventory(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()

		// Keep session state (USE, foreign_key_checks and transactions) local
		// to each scenario, even if its last statement times out.
		db.SetMaxIdleConns(0)
		cleanup := func(t *testing.T, statements ...string) {
			t.Helper()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			conn, err := db.Conn(ctx)
			if !assert.NoError(t, err) {
				return
			}
			defer conn.Close()
			for _, stmt := range statements {
				_, err := conn.ExecContext(ctx, stmt)
				assert.NoError(t, err, stmt)
			}
		}

		const source = "clone_fk_inventory_source"
		const target = "clone_fk_inventory_target"
		const snapshot = "clone_fk_inventory_snapshot"
		const external = "clone_fk_inventory_external"

		// These cases drop the clone on success. If a statement times out
		// after committing, remove it before the next case reuses the name.
		cleanupOnFailure := func(t *testing.T, statements ...string) {
			t.Cleanup(func() {
				if t.Failed() {
					cleanup(t, append(statements, "drop database if exists "+target)...)
				}
			})
		}
		openSession := func(t *testing.T) cloneInventorySession {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			conn, err := db.Conn(ctx)
			if err != nil {
				cancel()
				t.Fatal(err)
			}
			return cloneInventorySession{t: t, ctx: ctx, cancel: cancel, conn: conn}
		}

		defer cleanup(t, "drop snapshot if exists "+snapshot, "drop database if exists "+external,
			"drop database if exists "+target, "drop database if exists "+source)
		func() {
			s := openSession(t)
			defer s.close()
			s.exec("create database " + source)
			s.exec("create table " + source + ".parent (id int auto_increment primary key, key idx_visibility(id) invisible) auto_increment=10")
			s.exec("create table " + source + ".child (id int primary key, parent_id int, key idx_visibility(parent_id), foreign key (parent_id) references " + source + ".parent(id))")
			s.exec("insert into " + source + ".parent values (1),(2)")
			s.exec("insert into " + source + ".child values (10,1)")
			s.exec("create table " + source + ".native_index (id int primary key, score int, key ix_score(score) invisible)")
			s.exec("insert into " + source + ".native_index values (1,7)")
			s.exec("create table " + source + ".mixed_case (`ID` int primary key, `MiXeD` varchar(30))")
			s.exec("insert into " + source + ".mixed_case values (1,'preserve case')")
			// Independent native tables exercise concurrent CREATE catalog pairs
			// and index buffers in the same atomic database-clone transaction.
			for _, name := range []string{"native_peer_a", "native_peer_b", "native_peer_c"} {
				s.exec("create table " + source + "." + name + " (id int primary key, marker varchar(50), key ix_marker(marker) invisible)")
				s.exec("insert into " + source + "." + name + " values (1, '" + name + "')")
			}
			s.exec("create snapshot " + snapshot + " for database " + source)
			s.exec("alter table " + source + ".parent alter index idx_visibility visible")
			s.exec("insert into " + source + ".parent values (99)")
			s.exec("insert into " + source + ".child values (20,2)")
		}()
		insertAutoID := func(s cloneInventorySession, want int64) {
			t := s.t
			t.Helper()
			result := s.exec("insert into " + target + ".parent values (null)")
			id, err := result.LastInsertId()
			require.NoError(t, err)
			require.Equal(t, want, id)
		}

		t.Run("owner panic rolls back and permits retry", func(t *testing.T) {
			for _, entry := range []struct{ name, sql string }{
				{"plain clone", "create database " + target + " clone " + source},
				{"data branch", "data branch create database " + target + " from " + source},
			} {
				t.Run(entry.name, func(t *testing.T) {
					s := openSession(t)
					defer s.close()
					defer cleanup(t, "drop database if exists "+target)
					var fired atomic.Bool
					var cloneErr error
					func() {
						restore := frontend.SetLifecycleAdmissionLockEventHookForTest(func(label string, acquired bool) {
							if !acquired && strings.HasPrefix(label, "mo_tables#") && strings.HasSuffix(label, "#Exclusive") && fired.CompareAndSwap(false, true) {
								panic("injected clone owner panic")
							}
						})
						defer restore()
						_, cloneErr = s.conn.ExecContext(s.ctx, entry.sql)
					}()
					require.True(t, fired.Load(), "the private clone must reach target-table admission")
					require.ErrorContains(t, cloneErr, "injected clone owner panic")
					s.count("select count(*) from mo_catalog.mo_database where datname='"+target+"'", 0)
					s.exec(entry.sql)
					s.count("select count(*) from "+target+".native_index where id=1 and score=7", 1)
				})
			}
		})

		t.Run("owner panic cancels source prefetch before rollback", func(t *testing.T) {
			for _, entry := range []struct{ name, sql string }{
				{"plain clone", "create database " + target + " clone " + source},
				{"data branch", "data branch create database " + target + " from " + source},
			} {
				t.Run(entry.name, func(t *testing.T) {
					s := openSession(t)
					defer s.close()
					defer cleanup(t, "drop database if exists "+target)
					var cloneErr error
					func() {
						reading, release := make(chan struct{}), make(chan struct{})
						var unblock sync.Once
						defer unblock.Do(func() { close(release) })
						var canceled atomic.Bool
						restore := frontend.SetCloneDatabaseSourceLoadHookForTest(func(loadCtx context.Context, database string, worker bool) {
							if database != source {
								return
							}
							if worker {
								close(reading)
								select {
								case <-loadCtx.Done():
									canceled.Store(true)
								case <-release:
								}
								return
							}
							select {
							case <-reading:
								panic("injected owner panic during source prefetch")
							case <-release:
							case <-s.ctx.Done():
							}
						})
						defer restore()
						done := make(chan error, 1)
						go func() {
							_, err := s.conn.ExecContext(s.ctx, entry.sql)
							done <- err
						}()
						// This deadline only releases a broken join so the test can
						// report the missing cancellation and clean up its transaction.
						guard := time.NewTimer(10 * time.Second)
						defer guard.Stop()
						select {
						case cloneErr = <-done:
						case <-guard.C:
							unblock.Do(func() { close(release) })
							cloneErr = <-done
						}
						require.True(t, canceled.Load(), "owner panic must cancel the read before joining it")
					}()
					require.ErrorContains(t, cloneErr, "injected owner panic during source prefetch")
					s.count("select count(*) from mo_catalog.mo_database where datname='"+target+"'", 0)
					// A same-name retry checks that the old worker retains neither
					// the transaction nor the target-name locks.
					s.exec(entry.sql)
					s.count("select count(*) from "+target+".native_index where id=1 and score=7", 1)
				})
			}
		})

		t.Run("hidden allocator keeps user auto increment independent", func(t *testing.T) {
			s := openSession(t)
			defer s.close()
			defer cleanup(t, "drop database if exists "+target, "drop table if exists "+source+".allocator_tail")
			s.exec("create table " + source + ".allocator_tail (user_id smallint auto_increment, marker int)")
			// Explicit user values stay small while the hidden row-ID allocator
			// advances past SMALLINT's range. A later copy must not mix them.
			for start := 1; start <= 40000; start += 10000 {
				s.exec(fmt.Sprintf("insert into %s.allocator_tail select 1, result from generate_series(%d,%d) g", source, start, start+9999))
			}
			var sourceUserOffset uint64
			require.NoError(t, s.conn.QueryRowContext(s.ctx, "select offset from mo_catalog.mo_increment_columns where table_id=(select rel_id from mo_catalog.mo_tables where reldatabase='"+source+"' and relname='allocator_tail') and col_name='user_id'").Scan(&sourceUserOffset))
			require.LessOrEqual(t, sourceUserOffset, uint64(32767), "the source user allocator must still have SMALLINT capacity")
			s.exec("create database " + target + " clone " + source)
			var extraBytes []byte
			require.NoError(t, s.conn.QueryRowContext(s.ctx, "select extra_info from mo_catalog.mo_tables where reldatabase='"+target+"' and relname='allocator_tail'").Scan(&extraBytes))
			var extra api.SchemaExtra
			require.NoError(t, extra.Unmarshal(extraBytes))
			// The durable source offset includes unused reserved IDs. A clone may
			// retain a smaller consumed watermark, but never the hidden allocator.
			require.GreaterOrEqual(t, extra.AutoIncrOffset, uint64(1))
			require.LessOrEqual(t, extra.AutoIncrOffset, sourceUserOffset, "table-level AUTO_INCREMENT must stay within the user allocator")
			s.exec("alter table " + target + ".allocator_tail modify column marker bigint")
			result := s.exec("insert into " + target + ".allocator_tail (marker) values (40001)")
			id, err := result.LastInsertId()
			require.NoError(t, err)
			require.Greater(t, id, int64(1))
			require.LessOrEqual(t, id, int64(32767))
			s.count("select count(*) from "+target+".allocator_tail where marker=40001 and user_id="+fmt.Sprint(id), 1)
		})

		for _, historical := range []bool{false, true} {
			t.Run(fmt.Sprintf("historical=%t", historical), func(t *testing.T) {
				s := openSession(t)
				defer s.close()
				cleanupOnFailure(t)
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
				s.exec(cloneSQL)
				// Compare catalog values written by the clone with the same
				// source generation, including invisible keys and column aliases.
				sourceHint := ""
				if historical {
					var physical int64
					require.NoError(t, s.conn.QueryRowContext(s.ctx, "select ts from mo_catalog.mo_snapshots where sname='"+snapshot+"'").Scan(&physical))
					sourceHint = fmt.Sprintf(" {MO_TS=%d}", physical)
				}
				indexMetadata := func(database, hint string) []string {
					query := "select concat_ws('|', t.relname,i.name,i.type,coalesce(i.algo,''),coalesce(i.algo_params,''),cast(i.is_visible as varchar),cast(i.hidden as varchar),i.comment,i.column_name,cast(i.ordinal_position as varchar),coalesce(i.options,'')) " +
						"from mo_catalog.mo_indexes" + hint + " i join mo_catalog.mo_tables" + hint +
						" t on i.table_id=t.rel_id where t.reldatabase='" + database + "' order by t.relname,i.name,i.ordinal_position"
					rows, err := s.conn.QueryContext(s.ctx, query)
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
				require.NoError(t, s.conn.QueryRowContext(s.ctx, "show create table "+target+".native_index").Scan(&table, &ddl))
				require.Contains(t, ddl, "INVISIBLE")
				s.count("select count(*) from "+target+".native_index where score=7", 1)
				s.count("select count(*) from "+target+".mixed_case where `ID`=1 and `MiXeD`='preserve case'", 1)
				require.NoError(t, s.conn.QueryRowContext(s.ctx, "show create table "+target+".mixed_case").Scan(&table, &ddl))
				require.Contains(t, ddl, "`MiXeD`")
				for _, name := range []string{"native_peer_a", "native_peer_b", "native_peer_c"} {
					s.count("select count(*) from "+target+"."+name+" where id=1 and marker='"+name+"'", 1)
				}
				s.count("select count(*) from "+target+".parent", expectedParents)
				s.count("select count(*) from "+target+".child", expected)
				insertAutoID(s, nextID)
				for _, name := range []string{"parent", "child"} {
					var table, ddl string
					err := s.conn.QueryRowContext(s.ctx, "show create table "+target+"."+name).Scan(&table, &ddl)
					require.NoError(t, err)
					require.Equal(t, name, table)
					if historical && name == "parent" {
						require.Contains(t, ddl, "INVISIBLE")
					} else {
						require.NotContains(t, ddl, "INVISIBLE")
					}
				}
				s.count("select count(*) from mo_catalog.mo_foreign_keys where db_name = '"+target+"' and table_name = 'child' and refer_db_name = '"+target+"' and refer_table_name = 'parent'", 1)
				_, err := s.conn.ExecContext(s.ctx, "insert into "+target+".child values (30,999)")
				require.Error(t, err)
				s.exec("insert into " + target + ".parent values (3)")
				s.exec("insert into " + target + ".child values (30,3)")
				s.count("select count(*) from "+target+".child", expected+1)
				s.count("select count(*) from "+source+".child", 2)
				if !historical {
					s.exec("delete from " + target + ".parent where id >= 99")
					s.exec("create table " + target + ".copied_parent clone " + target + ".parent")
					res := s.exec("insert into " + target + ".copied_parent values (null)")
					id, err := res.LastInsertId()
					require.NoError(t, err)
					require.EqualValues(t, 100, id)
				}
				s.exec("drop database " + target)
			})
		}
		t.Run("target binds a preexisting forward reference", func(t *testing.T) {
			s := openSession(t)
			defer s.close()
			cleanupOnFailure(t, "drop database if exists "+external)
			s.exec("create table " + source + ".plain (id int primary key)")
			s.exec("insert into " + source + ".plain values (1)")
			for _, cloneSQL := range []string{
				"create database " + target + " clone " + source,
				"data branch create database " + target + " from " + source,
			} {
				s.exec("create database " + external)
				s.exec("set foreign_key_checks = 0")
				s.exec("create table " + external + ".child (id int primary key, parent_id int, " +
					"constraint fk_external_plain foreign key (parent_id) references " + target + ".plain(id))")
				s.exec("set foreign_key_checks = 1")

				s.exec(cloneSQL)
				s.exec("insert into " + external + ".child values (1,1)")
				_, err := s.conn.ExecContext(s.ctx, "insert into "+external+".child values (2,999)")
				require.ErrorContains(t, err, "foreign key constraint fails")
				_, err = s.conn.ExecContext(s.ctx, "delete from "+target+".plain where id=1")
				require.ErrorContains(t, err, "foreign key constraint fails")
				s.exec("drop database " + external)
				s.exec("drop database " + target)
			}
		})

		// Both the snapshot and worker rollback checks need this source state.
		func() {
			s := openSession(t)
			defer s.close()
			s.exec("insert into " + source + ".native_index values (2,8),(3,9)")
			s.exec("select mo_ctl('dn','flush','" + source + ".native_index')")
			s.exec("delete from " + source + ".native_index where id=3")
			s.exec("update " + source + ".native_index set score=80 where id=2")
			s.exec("insert into " + source + ".native_index values (4,40),(5,50)")
			s.exec("delete from " + source + ".native_index where id=5")
		}()
		t.Run("shared objects and the mutable tail keep the source snapshot", func(t *testing.T) {
			s := openSession(t)
			defer s.close()
			cleanupOnFailure(t)
			s.exec("create database " + target + " clone " + source)
			for _, database := range []string{target, source} {
				s.count("select count(*) from "+database+".native_index", 3)
				s.count("select count(*) from "+database+".native_index where (id,score) in ((1,7),(2,80),(4,40))", 3)
				s.count("select count(*) from "+database+".native_index where score in (8,9,50)", 0)
			}
			s.exec("alter table " + target + ".native_index alter index ix_score visible")
			s.count("select count(*) from "+target+".native_index force index (ix_score) where score=80", 1)
			s.count("select count(*) from "+target+".native_index force index (ix_score) where score=9", 0)
			s.exec("delete from " + target + ".native_index where id=4")
			s.count("select count(*) from "+source+".native_index where id=4 and score=40", 1)
			s.exec("drop database " + target)
		})

		t.Run("a failed independent table aborts all workers", func(t *testing.T) {
			s := openSession(t)
			defer s.close()
			cleanupOnFailure(t)
			s.exec("select enable_fault_injection()")
			func() {
				defer cleanup(t, "select remove_fault_point('fj/cn/clone_fails')")
				s.exec("select add_fault_point('fj/cn/clone_fails',':::','echo',40,'" + target + ".native_peer_b')")
				_, err := s.conn.ExecContext(s.ctx, "create database "+target+" clone "+source)
				require.ErrorContains(t, err, "injected table clone error")
			}()
			// Rollback must keep the source's shared immutable objects.
			s.count("select count(*) from "+source+".native_index where (id,score) in ((1,7),(2,80),(4,40))", 3)
			s.count("select count(*) from mo_catalog.mo_database where datname='"+target+"'", 0)
			s.exec("create database " + target + " clone " + source)
			for _, name := range []string{"native_peer_a", "native_peer_b", "native_peer_c"} {
				s.count("select count(*) from "+target+"."+name+" where id=1 and marker='"+name+"'", 1)
			}
			s.exec("drop database " + target)
		})

		t.Run("an orphan rolls back the entire database clone", func(t *testing.T) {
			s := openSession(t)
			defer s.close()
			cleanupOnFailure(t, "delete from "+source+".child where id=40")
			s.exec("set foreign_key_checks = 0")
			s.exec("insert into " + source + ".child values (40,999)")
			s.exec("set foreign_key_checks = 1")
			_, err := s.conn.ExecContext(s.ctx, "create database "+target+" clone "+source)
			require.ErrorContains(t, err, "would leave orphan row(s)")
			s.count("select count(*) from mo_catalog.mo_database where datname = '"+target+"'", 0)
			s.count("select count(*) from mo_catalog.mo_foreign_keys where db_name = '"+target+"'", 0)
			s.exec("delete from " + source + ".child where id=40")
			s.exec("create database " + target + " clone " + source)
			s.count("select count(*) from "+target+".child", 2)
			s.exec("drop database " + target)
		})

		t.Run("cross database foreign keys and nested views preserve dependency scope", func(t *testing.T) {
			s := openSession(t)
			defer s.close()
			defer cleanup(t,
				"drop database if exists "+target,
				"drop view if exists "+source+".v_nested",
				"drop view if exists "+source+".v_external",
				"drop view if exists "+source+".v_qualified",
				"drop view if exists "+source+".v_local",
				"drop table if exists "+source+".outgoing",
				"drop database if exists "+external,
			)
			s.exec("create database " + external)
			s.exec("create table " + external + ".parent (id int primary key, label varchar(40))")
			s.exec("insert into " + external + ".parent values (1,'external original')")
			s.exec("create table " + external + ".incoming (id int primary key, parent_id int, foreign key (parent_id) references " + source + ".native_peer_a(id))")
			s.exec("insert into " + external + ".incoming values (1,1)")
			s.exec("create table " + source + ".outgoing (id int primary key, local_id int, external_id int, " +
				"constraint fk_local foreign key (local_id) references " + source + ".parent(id), " +
				"constraint fk_external foreign key (external_id) references " + external + ".parent(id))")
			s.exec("insert into " + source + ".outgoing values (1,1,1)")
			s.exec("use " + source)
			s.exec("create view " + source + ".v_local as select id from parent")
			s.exec("create view " + source + ".v_qualified as select id from " + source + ".v_local")
			s.exec("create view " + external + ".v_parent as select id,label from " + external + ".parent")
			s.exec("create view " + source + ".v_external as select id,label from " + external + ".v_parent")
			s.exec("create view " + source + ".v_nested as select l.id,e.label from " + source + ".v_qualified l join " + source + ".v_external e on l.id=e.id")

			s.exec("create database " + target + " clone " + source)
			s.count("select count(*) from "+target+".v_nested where id=1 and label='external original'", 1)
			s.count("select count(*) from mo_catalog.mo_foreign_keys where db_name='"+target+"' and table_name='outgoing' and constraint_name='fk_local' and refer_db_name='"+target+"' and refer_table_name='parent'", 1)
			s.count("select count(*) from mo_catalog.mo_foreign_keys where db_name='"+target+"' and table_name='outgoing' and constraint_name='fk_external' and refer_db_name='"+external+"' and refer_table_name='parent'", 1)
			s.exec("insert into " + target + ".parent values (500)")
			s.exec("insert into " + target + ".outgoing values (2,500,1)")
			s.count("select count(*) from "+target+".v_qualified where id=500", 1)
			s.count("select count(*) from "+source+".v_qualified where id=500", 0)
			for _, statement := range []string{
				"insert into " + source + ".outgoing values (2,500,1)",
				"insert into " + target + ".outgoing values (3,999,1)",
				"insert into " + target + ".outgoing values (3,500,999)",
				"delete from " + target + ".parent where id=500",
				"delete from " + source + ".native_peer_a where id=1",
				"delete from " + external + ".parent where id=1",
			} {
				_, err := s.conn.ExecContext(s.ctx, statement)
				require.ErrorContains(t, err, "foreign key constraint fails", statement)
			}
			// An incoming FK outside the cloned database still belongs to its
			// original parent; the cloned parent must not inherit that reverse link.
			s.exec("delete from " + target + ".native_peer_a where id=1")
			s.count("select count(*) from "+source+".native_peer_a where id=1 and marker='native_peer_a'", 1)
			s.exec("update " + external + ".parent set label='external updated' where id=1")
			s.count("select count(*) from "+target+".v_nested where id=1 and label='external updated'", 1)
		})

		s := openSession(t)
		defer s.close()
		s.exec("begin")
		s.exec("create database " + target + " clone " + source)
		s.count("select count(*) from "+target+".child", 2)
		insertAutoID(s, 100)
		var databaseID uint64
		require.NoError(t, s.conn.QueryRowContext(s.ctx,
			"select dat_id from mo_catalog.mo_database where datname = '"+target+"'").Scan(&databaseID))
		indexMetadata := fmt.Sprintf("select count(*) from mo_catalog.mo_indexes where database_id = %d and name = 'ix_score' and column_name = 'score'", databaseID)
		s.count(indexMetadata, 1)
		s.exec("rollback")
		s.count(indexMetadata, 0)
		s.count("select count(*) from mo_catalog.mo_database where datname = '"+target+"'", 0)
		s.count("select count(*) from mo_catalog.mo_foreign_keys where db_name = '"+target+"'", 0)
	})
}
