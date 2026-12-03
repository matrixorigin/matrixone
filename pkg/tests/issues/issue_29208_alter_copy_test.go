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

package issues

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestIssue29208IndependentCopyAlters(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)
		db0 := openIssue29715DB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		defer db0.Close()
		db1 := openIssue29715DB(t, cn1.GetServiceConfig().CN.Frontend.Port)
		defer db1.Close()

		const database = "issue_29208_copy"
		execSQLRequire(t, ctx, db0, "create database "+database)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_, err := db0.ExecContext(cleanupCtx, "drop database if exists "+database)
			if err != nil {
				t.Errorf("drop test database: %v", err)
			}
		}()
		for _, query := range []string{
			"create table issue_29208_copy.holder (id int primary key, v int)",
			"create table issue_29208_copy.seed (id int primary key, v int)",
			"insert into issue_29208_copy.seed values (1, 7)",
			"data branch create table issue_29208_copy.branch_a from issue_29208_copy.seed",
			"data branch create table issue_29208_copy.branch_b from issue_29208_copy.seed",
		} {
			execSQLRequire(t, ctx, db0, query)
		}
		syncAuthenticatedClusterCommit(t, ctx, cluster)

		holder, err := db0.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer holder.Rollback()
		_, err = holder.ExecContext(ctx, "alter table issue_29208_copy.holder modify column v bigint, algorithm=copy")
		require.NoError(t, err)

		rt := moruntime.ServiceRuntime(cn1.ServiceID())
		original, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
		require.True(t, ok)
		copies := make(chan string, 2)
		rt.SetGlobalVariables(moruntime.InternalSQLExecutor, &issue29208CopyObserver{
			SQLExecutor: original.(executor.SQLExecutor), database: database,
			tables: []string{"branch_a", "branch_b"},
			afterCopy: func(ctx context.Context, table string, _ []byte) {
				select {
				case copies <- table:
				case <-ctx.Done():
				}
			},
		})
		defer rt.SetGlobalVariables(moruntime.InternalSQLExecutor, original)

		queryCtx, stopQueries := context.WithCancel(ctx)
		var queries sync.WaitGroup
		defer func() {
			stopQueries()
			_ = holder.Rollback()
			queries.Wait()
		}()
		tables := []string{"branch_a", "branch_b"}
		done := make(chan error, len(tables))
		for _, table := range tables {
			queries.Go(func() {
				_, err := db1.ExecContext(queryCtx, "alter table "+database+"."+table+" modify column v bigint, algorithm=copy")
				done <- err
			})
		}

		phaseCtx, stopPhase := context.WithTimeout(ctx, 10*time.Second)
		defer stopPhase()
		var copied []string
		for range tables {
			select {
			case table := <-copies:
				copied = append(copied, table)
			case err := <-done:
				t.Fatalf("ALTER finished before the publication gate was released: %v", err)
			case <-phaseCtx.Done():
				t.Fatalf("independent ALTERs did not finish copying behind the held publication gate: %v", copied)
			}
		}
		require.ElementsMatch(t, tables, copied)
		require.NoError(t, holder.Commit())
		for range tables {
			require.NoError(t, <-done)
		}
		select {
		case table := <-copies:
			t.Fatalf("ALTER replayed the physical copy of %s after publication contention", table)
		default:
		}

		for _, table := range tables {
			var value int64
			require.NoError(t, db1.QueryRowContext(ctx, "select v from "+database+"."+table+" where id=1").Scan(&value))
			require.EqualValues(t, 7, value)
			_, err := db1.ExecContext(ctx, "insert into "+database+"."+table+" values (2, 3000000000)")
			require.NoError(t, err, "replacement must have the requested BIGINT column")
		}
	})
}

func TestIssue29208CopyPublication(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)
		db0 := openIssue29715DB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		defer db0.Close()
		db1 := openIssue29715DB(t, cn1.GetServiceConfig().CN.Frontend.Port)
		defer db1.Close()
		const database = "issue_29208_publish"
		execSQLRequire(t, ctx, db0, "create database "+database)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_, err := db0.ExecContext(cleanupCtx, "drop database if exists "+database)
			if err != nil {
				t.Errorf("drop test database: %v", err)
			}
		}()
		rt := moruntime.ServiceRuntime(cn1.ServiceID())
		original, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
		require.True(t, ok)

		for _, name := range []string{"publish_late_snapshot", "cancel_before_publication", "reject_late_fk"} {
			t.Run(name, func(t *testing.T) {
				table := database + "." + name
				execSQLRequire(t, ctx, db0, "create table "+table+" (id int primary key, v int)")
				execSQLRequire(t, ctx, db0, "insert into "+table+" values (1, 7)")
				syncAuthenticatedClusterCommit(t, ctx, cluster)
				var sourceID uint64
				require.NoError(t, db0.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase=? and relname=?", database, name).Scan(&sourceID))

				copied, release := make(chan []byte, 1), make(chan struct{})
				var signalCopy sync.Once
				rt.SetGlobalVariables(moruntime.InternalSQLExecutor, &issue29208CopyObserver{
					SQLExecutor: original.(executor.SQLExecutor), database: database, tables: []string{name},
					afterCopy: func(ctx context.Context, _ string, txnID []byte) {
						signalCopy.Do(func() { copied <- txnID })
						select {
						case <-release:
						case <-ctx.Done():
						}
					},
				})
				defer rt.SetGlobalVariables(moruntime.InternalSQLExecutor, original)
				alterConn, err := db1.Conn(ctx)
				require.NoError(t, err)
				defer alterConn.Close()
				var connectionID uint32
				require.NoError(t, alterConn.QueryRowContext(ctx, "select connection_id()").Scan(&connectionID))
				alterCtx, stopAlter := context.WithCancel(ctx)
				defer stopAlter()
				done := make(chan error, 1)
				go func() {
					_, err := alterConn.ExecContext(alterCtx, "alter table "+table+" modify column v bigint, algorithm=copy")
					done <- err
				}()
				var unlockCopy sync.Once
				resume := func() { unlockCopy.Do(func() { close(release) }) }
				finished := false
				defer func() {
					stopAlter()
					resume()
					if !finished {
						<-done
					}
				}()
				var copyTxnID []byte
				select {
				case copyTxnID = <-copied:
				case err := <-done:
					finished = true
					t.Fatalf("ALTER finished before the copy barrier: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}

				assertSourceKept := func() {
					t.Helper()
					var liveID uint64
					require.NoError(t, db0.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase=? and relname=?", database, name).Scan(&liveID))
					require.Equal(t, sourceID, liveID)
					var leaked string
					require.ErrorIs(t, db0.QueryRowContext(ctx, "select relname from mo_catalog.mo_tables where reldatabase=? and startswith(relname, ?)", database, name+"_copy_").Scan(&leaked), sql.ErrNoRows)
				}
				switch name {
				case "cancel_before_publication":
					execSQLRequire(t, ctx, db1, fmt.Sprintf("kill query %d", connectionID))
					err := <-done
					finished = true
					require.ErrorContains(t, err, "context canceled")
					// A successful write proves rollback released the source locks.
					execSQLRequire(t, ctx, db0, "update "+table+" set v=8 where id=1")
					assertSourceKept()
					return
				case "reject_late_fk":
					child := database + ".late_fk_child"
					execSQLRequire(t, ctx, db0, "create table "+child+" (id int primary key, pid int, foreign key(pid) references "+table+"(id))")
					resume()
					err := <-done
					finished = true
					var conflict *mysql.MySQLError
					require.ErrorAs(t, err, &conflict)
					require.Equal(t, moerr.ErrTxnWriteConflict, conflict.Number)
					assertSourceKept()
					execSQLRequire(t, ctx, db0, "insert into "+child+" values(1,1)")
					_, err = db0.ExecContext(ctx, "delete from "+table+" where id=1")
					require.Error(t, err, "the new foreign key must still protect the source")
					execSQLRequire(t, ctx, db0, "drop table "+child)
					return
				}

				const snapshot = "issue_29208_late_snapshot"
				execSQLRequire(t, ctx, db0, "create snapshot "+snapshot+" for table "+database+" "+name)
				defer execSQLMaybe(t, ctx, db0, "drop snapshot "+snapshot)
				writerDone := make(chan error, 1)
				go func() {
					_, err := db0.ExecContext(ctx, "update "+table+" set v=8 where id=1")
					writerDone <- err
				}()
				var writerFinished bool
				defer func() {
					resume()
					if !writerFinished {
						<-writerDone
					}
				}()
				copyLocks := lockservice.GetLockServiceByServiceID(cn1.ServiceID())
				require.NotNil(t, copyLocks)
				require.Eventually(t, func() bool {
					found, waiting, err := copyLocks.GetWaitingList(ctx, copyTxnID)
					return err == nil && found && len(waiting) > 0
				}, 10*time.Second, 10*time.Millisecond, "a writer must wait on the source generation while COPY is preparing")
				resume()
				err = <-done
				finished = true
				require.NoError(t, err)
				err = <-writerDone
				writerFinished = true
				require.NoError(t, err)
				syncAuthenticatedClusterCommit(t, ctx, cluster)
				var value int
				require.NoError(t, db0.QueryRowContext(ctx, "select v from "+table+" where id=1").Scan(&value))
				require.Equal(t, 8, value)
				require.NoError(t, db0.QueryRowContext(ctx, "select v from "+table+"{snapshot='"+snapshot+"'} where id=1").Scan(&value))
				require.Equal(t, 7, value)
				var parentID uint64
				require.NoError(t, db0.QueryRowContext(ctx, `select p_table_id from mo_catalog.mo_branch_metadata where table_id=(
					select rel_id from mo_catalog.mo_tables where reldatabase=? and relname=?) and level='alter'`, database, name).Scan(&parentID))
				require.Equal(t, sourceID, parentID, "the late owner must protect the copied source generation")
			})
		}
	})
}

type issue29208CopyObserver struct {
	executor.SQLExecutor
	database  string
	tables    []string
	afterCopy func(context.Context, string, []byte)
}

func (s *issue29208CopyObserver) Exec(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
	res, err := s.SQLExecutor.Exec(ctx, sql, opts)
	normalized := strings.ToLower(sql)
	if err == nil && strings.HasPrefix(normalized, "insert into ") {
		for _, table := range s.tables {
			if strings.Contains(normalized, "from `"+s.database+"`.`"+table+"`") {
				s.afterCopy(ctx, table, opts.Txn().Txn().ID)
				break
			}
		}
	}
	return res, err
}
