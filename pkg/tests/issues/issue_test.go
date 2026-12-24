// Copyright 2021 - 2024 Matrix Origin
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

package issues

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/deletion"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/tnservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIssue23861FulltextSnapshotRestore(t *testing.T) {
	embed.RunBaseClusterTests(t,
		func(c embed.Cluster) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*240)
			defer cancel()

			cn, err := c.GetCNService(0)
			require.NoError(t, err)

			port := cn.GetServiceConfig().CN.Frontend.Port
			dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", port)
			sqlDB, err := sql.Open("mysql", dsn)
			require.NoError(t, err)
			defer sqlDB.Close()
			sqlDB.SetMaxOpenConns(4)
			execSQLRequire(t, ctx, sqlDB, "set role moadmin")

			dbName := strings.ToLower(testutils.GetDatabaseName(t))
			tableName := "ft_test"
			snapshotName1 := fmt.Sprintf("snap_23861_a_%d", time.Now().UnixNano())
			snapshotName2 := fmt.Sprintf("snap_23861_b_%d", time.Now().UnixNano())

			defer func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cleanupCancel()
				for _, statement := range []string{
					"drop snapshot if exists " + snapshotName1,
					"drop snapshot if exists " + snapshotName2,
					fmt.Sprintf("drop database if exists `%s`", dbName),
				} {
					_, err := sqlDB.ExecContext(cleanupCtx, statement)
					assert.NoError(t, err, statement)
				}
			}()

			execSQLRequire(t, ctx, sqlDB, fmt.Sprintf("drop database if exists `%s`", dbName))
			execSQLRequire(t, ctx, sqlDB, fmt.Sprintf("create database `%s`", dbName))
			execSQLRequire(t, ctx, sqlDB, fmt.Sprintf(
				"create table `%s`.`%s` (id int primary key, content text, fulltext index ft_content (content) with parser ngram)",
				dbName,
				tableName,
			))
			execSQLRequire(t, ctx, sqlDB, fmt.Sprintf("insert into `%s`.`%s` values (1, 'hello')", dbName, tableName))
			execSQLRequire(t, ctx, sqlDB, fmt.Sprintf("create snapshot %s for account sys", snapshotName1))
			execSQLRequire(t, ctx, sqlDB, fmt.Sprintf("delete from `%s`.`%s`", dbName, tableName))
			execSQLRequire(t, ctx, sqlDB, fmt.Sprintf("insert into `%s`.`%s` values (2, 'world')", dbName, tableName))
			execSQLRequire(t, ctx, sqlDB, fmt.Sprintf("create snapshot %s for account sys", snapshotName2))

			conn1, err := sqlDB.Conn(ctx)
			require.NoError(t, err)
			defer conn1.Close()

			conn2, err := sqlDB.Conn(ctx)
			require.NoError(t, err)
			defer conn2.Close()

			restoreSQL1 := fmt.Sprintf(
				"delete from `%s`.`%s`; insert into `%s`.`%s` select * from `%s`.`%s` {SNAPSHOT='%s'};",
				dbName,
				tableName,
				dbName,
				tableName,
				dbName,
				tableName,
				snapshotName1,
			)
			restoreSQL2 := fmt.Sprintf(
				"delete from `%s`.`%s`; insert into `%s`.`%s` select * from `%s`.`%s` {SNAPSHOT='%s'};",
				dbName,
				tableName,
				dbName,
				tableName,
				dbName,
				tableName,
				snapshotName2,
			)

			for round := 0; round < 20; round++ {
				runConcurrentRestoreRound(t, ctx, restoreSQL1, restoreSQL2, conn1, conn2, round)
			}

			execSQLRequire(t, ctx, sqlDB, fmt.Sprintf("delete from `%s`.`%s`", dbName, tableName))
			execSQLRequire(t, ctx, sqlDB, fmt.Sprintf("insert into `%s`.`%s` values (3, 'world-again')", dbName, tableName))

			rows, err := sqlDB.QueryContext(ctx, fmt.Sprintf("select id, content from `%s`.`%s` order by id", dbName, tableName))
			require.NoError(t, err)
			defer rows.Close()

			type row struct {
				id      int
				content string
			}
			var got []row
			for rows.Next() {
				var r row
				require.NoError(t, rows.Scan(&r.id, &r.content))
				got = append(got, r)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []row{
				{id: 3, content: "world-again"},
			}, got)
		},
	)
}

func runConcurrentRestoreRound(
	t *testing.T,
	ctx context.Context,
	restoreSQL1 string,
	restoreSQL2 string,
	conn1 *sql.Conn,
	conn2 *sql.Conn,
	round int,
) {
	t.Helper()

	start := make(chan struct{})
	errC := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)

	run := func(conn *sql.Conn, restoreSQL string) {
		defer wg.Done()
		<-start
		_, err := conn.ExecContext(ctx, restoreSQL)
		errC <- err
	}

	go run(conn1, restoreSQL1)
	go run(conn2, restoreSQL2)
	close(start)
	wg.Wait()
	close(errC)

	for err := range errC {
		require.NoErrorf(t, err, "concurrent fulltext snapshot restore failed at round %d", round)
	}
}

func execSQLRequire(t *testing.T, ctx context.Context, db *sql.DB, statement string) {
	t.Helper()
	_, err := db.ExecContext(ctx, statement)
	require.NoErrorf(t, err, "exec failed: %s", statement)
}

func execSQLMaybe(t *testing.T, ctx context.Context, db *sql.DB, statement string) {
	t.Helper()
	_, _ = db.ExecContext(ctx, statement)
}

func TestWWConflict(t *testing.T) {
	embed.RunBaseClusterTests(t,
		func(c embed.Cluster) {
			cn1, err := c.GetCNService(0)
			require.NoError(t, err)

			cn2, err := c.GetCNService(1)
			require.NoError(t, err)

			db := testutils.GetDatabaseName(t)
			defer cleanDatabase(t, context.Background(), cn1.RawService().(cnservice.Service), db)
			table := "t"

			testutils.CreateTableAndWaitCNApplied(
				t,
				db,
				table,
				"create table "+table+" (id int primary key, v int)",
				cn1,
				cn2,
			)

			committedAt := testutils.ExecSQL(
				t,
				db,
				cn1,
				"insert into "+table+" values (1, 1)",
			)

			// The timeout guards only the concurrent transaction workflow. Starting
			// it before shared-cluster fixture setup can consume the whole deadline
			// under race/CI load and leave the channel choreography waiting forever.
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			// workflow:
			// cn1: txn1 update t
			// cn1: txn1 lock mo_tables, and found changed in lock op
			// cn1: retry lock mo_tables
			// cn1: lock t
			// cn2: start txn2 update t
			// cn2: commit
			// cn1: lock t completed
			// cn1: txn1 commit
			// no ww conflict error

			var wg sync.WaitGroup
			wg.Add(2)

			txn2StartedC := make(chan struct{})
			txn2CommittedC := make(chan struct{})

			// txn1 workflow
			go func() {
				defer wg.Done()

				var retried atomic.Bool
				var txn2Triggered atomic.Bool
				exec1 := testutils.GetSQLExecutor(cn1)
				err := exec1.ExecTxn(
					ctx,
					func(txn executor.TxnExecutor) error {
						defer func() {
							runtime.MustGetTestingContext(cn1.ServiceID()).SetAdjustLockResultFunc(nil)
							runtime.MustGetTestingContext(cn1.ServiceID()).SetBeforeLockFunc(nil)
						}()

						tx1 := txn.Txn().Txn().ID

						runtime.MustGetTestingContext(cn1.ServiceID()).SetBeforeLockFunc(
							func(txnID []byte, tableID uint64) {
								if !bytes.Equal(txnID, tx1) {
									return
								}

								if tableID == catalog.MO_TABLES_ID || txn2Triggered.Load() {
									return
								}

								txn2Triggered.Store(true)

								// start txn2 update
								close(txn2StartedC)

								// wait txn2 update committed
								select {
								case <-txn2CommittedC:
								case <-ctx.Done():
								}
							},
						)

						runtime.MustGetTestingContext(cn1.ServiceID()).SetAdjustLockResultFunc(
							func(
								txnID []byte,
								tableID uint64,
								result *lock.Result,
							) {
								if !bytes.Equal(txnID, tx1) {
									return
								}

								if tableID != catalog.MO_TABLES_ID {
									return
								}

								if !retried.Load() {
									retried.Store(true)
									if !result.HasConflict && !result.HasPrevCommit {
										result.HasConflict = true
										result.HasPrevCommit = true
										result.Timestamp = txn.Txn().SnapshotTS().Next()
									}
								}
							},
						)

						// update t set v = 2 where id = 1
						res, err := txn.Exec(
							"update "+table+" set v = 1 where id = 1",
							executor.StatementOption{},
						)
						if err != nil {
							return err
						}
						res.Close()

						return nil
					},
					executor.Options{}.
						WithDatabase(db).
						WithMinCommittedTS(committedAt),
				)
				require.NoError(t, err)
			}()

			// txn2 workflow
			go func() {
				defer func() {
					close(txn2CommittedC)
					wg.Done()
				}()

				select {
				case <-txn2StartedC:
				case <-ctx.Done():
					return
				}
				exec := testutils.GetSQLExecutor(cn2)

				res, err := exec.Exec(
					ctx,
					"update "+table+" set v = 2 where id = 1",
					executor.Options{}.
						WithDatabase(db).
						WithMinCommittedTS(committedAt),
				)
				require.NoError(t, err)
				res.Close()
			}()

			wg.Wait()
		},
	)
}

func cleanDatabase(
	t *testing.T,
	ctx context.Context,
	cn cnservice.Service, dbName string,
) {
	exec := cn.GetSQLExecutor()
	require.NotNil(t, exec)

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	result, err := exec.Exec(ctx, fmt.Sprintf("drop database if exists `%s`", dbName), executor.Options{})
	defer result.Close()
	require.NoError(t, err)
}

// #18754: a cluster-by object is sorted by a, not by its hidden primary key.
func TestBinarySearchBlkDataOnUnSortedFakePKCol(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		sqlExecutor := testutils.GetSQLExecutor(cn)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(0))
		const dbName = "testdb"
		defer cleanDatabase(t, ctx, cn.RawService().(cnservice.Service), dbName)
		exec := func(statement string, opts executor.Options) {
			result, err := sqlExecutor.Exec(ctx, statement, opts)
			defer result.Close()
			require.NoError(t, err)
		}
		exec("create database "+dbName, executor.Options{})
		opts := executor.Options{}.WithDatabase(dbName).WithWaitCommittedLogApplied()
		exec("create table hhh(a int) cluster by(a)", opts)
		exec("insert into hhh values (30),(10),(20)", opts)
		exec("select mo_ctl('dn','flush','testdb.hhh')", opts)
		result, err := sqlExecutor.Exec(ctx, "select a, __mo_fake_pk_col from hhh order by a", opts)
		defer result.Close()
		require.NoError(t, err)
		var values []int32
		var keys []uint64
		result.ReadRows(func(_ int, cols []*vector.Vector) bool {
			values = append(values, executor.GetFixedRows[int32](cols[0])...)
			keys = append(keys, executor.GetFixedRows[uint64](cols[1])...)
			return true
		})
		require.Equal(t, []int32{10, 20, 30}, values)
		require.Len(t, keys, 3)
		require.Greater(t, keys[0], keys[2])
		require.Greater(t, keys[1], keys[2])
		require.Positive(t, keys[2])

		eng := cn.RawService().(cnservice.Service).GetEngine().(*disttae.Engine)
		require.NoError(t, sqlExecutor.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
			op := txn.Txn()
			db, err := eng.Database(ctx, dbName, op)
			if err != nil {
				return err
			}
			proc := op.GetWorkspace().(*disttae.Transaction).GetProc()
			rel, err := db.Relation(ctx, "hhh", proc)
			if err != nil {
				return err
			}
			from, to := types.TS{}, types.TimestampToTS(op.SnapshotTS())
			state := eng.GetOrCreateLatestPart(ctx, 0, rel.GetDBID(ctx), rel.GetTableID(ctx)).Snapshot()
			require.True(t, state.CanServe(to))
			packer := types.NewPacker()
			defer packer.Close()
			for _, tc := range []struct {
				name string
				key  uint64
				want bool
			}{
				// Binary search on [keys[0], keys[1], keys[2]] misses this
				// smallest key at the end of the cluster-by sorted object.
				{"persisted match", keys[2], true},
				{"absent key", keys[2] - 1, false},
			} {
				bat := batch.NewWithSize(1)
				vec := vector.NewVec(types.T_uint64.ToType(), proc.Mp())
				bat.SetVector(0, vec)
				defer bat.Clean(proc.GetMPool())
				require.NoError(t, vector.AppendFixed(vec, tc.key, false, proc.GetMPool()))
				exists, flushed := state.PKExistInMemBetween(from, to, readutil.EncodePrimaryKeyVector(vec, packer))
				require.False(t, exists, tc.name)
				require.True(t, flushed, tc.name)
				changed, err := rel.PrimaryKeysMayBeModified(ctx, from, to, bat, 0, -1)
				require.NoError(t, err, tc.name)
				require.Equal(t, tc.want, changed, tc.name)
			}
			return nil
		}, executor.Options{}))
	})
}

func TestCNFlushS3Deletes(t *testing.T) {
	embed.RunBaseClusterTests(t,
		func(c embed.Cluster) {
			cn, err := c.GetCNService(0)
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(context.Background(), time.Minute*5)
			defer cancel()

			ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(0))

			exec := cn.RawService().(cnservice.Service).GetSQLExecutor()
			require.NotNil(t, exec)
			rowCount := 512 * 1024
			if testing.Short() {
				// A rowid plus its primary key still crosses the 1 MiB flush
				// threshold at this size, without making PR CI process 512K rows.
				rowCount = 64 * 1024
			}

			{
				_, err := exec.Exec(ctx, "create database a;", executor.Options{})
				require.NoError(t, err)

				defer func() {
					cleanDatabase(t, ctx, cn.RawService().(cnservice.Service), "a")
				}()

				_, err = exec.Exec(ctx, "create table t1 (a int primary key, b varchar(256));",
					executor.Options{}.WithDatabase("a"))
				require.NoError(t, err)

				_, err = exec.Exec(ctx, fmt.Sprintf("insert into t1 select *,'yep' from generate_series(1,%d)g;", rowCount),
					executor.Options{}.WithDatabase("a"))
				require.NoError(t, err)

				resp, err := exec.Exec(ctx, "select count(1) from t1;",
					executor.Options{}.WithDatabase("a"))
				defer resp.Close()
				require.NoError(t, err)

				resp.ReadRows(func(rows int, cols []*vector.Vector) bool {
					cnt := vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
					require.Equal(t, int64(rowCount), cnt)
					return true
				})
			}

			deletion.SetCNFlushDeletesThreshold(1)
			defer deletion.SetCNFlushDeletesThreshold(5)

			{
				_, err := exec.Exec(ctx, "delete from t1 where a > 1;", executor.Options{}.WithDatabase("a"))
				require.NoError(t, err)

				resp, err := exec.Exec(ctx, "select count(1) from t1;", executor.Options{}.WithDatabase("a"))
				defer resp.Close()
				require.NoError(t, err)

				resp.ReadRows(func(rows int, cols []*vector.Vector) bool {
					cnt := vector.GetFixedAtWithTypeCheck[int64](cols[0], 0)
					require.Equal(t, int64(1), cnt)
					return true
				})

				resp, err = exec.Exec(ctx, "select * from t1 where a = 1;", executor.Options{}.WithDatabase("a"))
				defer resp.Close()
				require.NoError(t, err)

				require.Equal(t, int(1), len(resp.Batches))
				require.Equal(t, int(1), resp.Batches[0].RowCount())
				resp.ReadRows(func(rows int, cols []*vector.Vector) bool {
					aVals := executor.GetFixedRows[int32](cols[0])
					bdata, barea := vector.MustVarlenaRawData(cols[1])
					bVal := bdata[0].GetString(barea)

					require.Equal(t, int(1), len(aVals))
					require.Equal(t, int32(1), aVals[0])
					require.Equal(t, "yep", bVal)

					return true
				})
			}
		})
}

//#16493
/*
// create table t (id int auto_increment primary key, id2 int);
// 				CN1 										CN2
// insert into t(id2) values (1), (2)
// 											insert into t(id) values (3)
// insert into t(id2) values (1), (2)

There is no lock competition, but there is data modification
*/
func TestDedupForAutoPk(t *testing.T) {
	embed.RunBaseClusterTests(t,
		func(c embed.Cluster) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*30)
			defer cancel()

			cn1, err := c.GetCNService(0)
			require.NoError(t, err)

			cn2, err := c.GetCNService(1)
			require.NoError(t, err)

			db := testutils.GetDatabaseName(t)
			defer cleanDatabase(t, ctx, cn1.RawService().(cnservice.Service), db)
			table := "t"

			testutils.CreateTableAndWaitCNApplied(
				t,
				db,
				table,
				"create table "+table+" (id int auto_increment primary key, id2 int)",
				cn1,
				cn2,
			)

			committedAt := testutils.ExecSQL(
				t,
				db,
				cn1,
				"insert into "+table+"(id2) values (1), (2)",
			)

			exec2 := testutils.GetSQLExecutor(cn2)
			err = exec2.ExecTxn(
				ctx,
				func(txn executor.TxnExecutor) error {
					res, err := txn.Exec(
						"insert into "+table+"(id) values (3)",
						executor.StatementOption{},
					)
					require.NoError(t, err)
					res.Close()
					return nil
				},
				executor.Options{}.
					WithDatabase(db).
					WithMinCommittedTS(committedAt),
			)
			require.NoError(t, err)

			exec1 := testutils.GetSQLExecutor(cn1)
			err = exec1.ExecTxn(
				ctx,
				func(txn executor.TxnExecutor) error {
					res, err := txn.Exec(
						"insert into "+table+"(id2) values (1), (2)",
						executor.StatementOption{},
					)
					require.NoError(t, err)
					res.Close()
					return nil
				},
				executor.Options{}.
					WithDatabase(db).
					WithWaitCommittedLogApplied(),
			)
			require.NoError(t, err)

			// check the result
			exec := testutils.GetSQLExecutor(cn1)
			res, err := exec.Exec(
				ctx,
				"select count(*), count(distinct id), count(case when id2=1 then 1 end), "+
					"count(case when id2=2 then 1 end), count(case when id=3 and id2 is null then 1 end) from t;",
				executor.Options{}.
					WithDatabase(db).
					WithWaitCommittedLogApplied(),
			)
			defer res.Close()
			require.NoError(t, err)
			require.Len(t, res.Batches, 1)
			require.Equal(t, 1, res.Batches[0].RowCount())
			for column, want := range []int64{5, 5, 2, 2, 1} {
				require.Equal(t, want, vector.GetFixedAtWithTypeCheck[int64](res.Batches[0].Vecs[column], 0))
			}
		})
}

func TestLockNeedUpgrade(t *testing.T) {
	embed.RunBaseClusterTests(t,
		func(c embed.Cluster) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*30)
			defer cancel()

			cn1, err := c.GetCNService(0)
			require.NoError(t, err)

			cn2, err := c.GetCNService(1)
			require.NoError(t, err)

			db := testutils.GetDatabaseName(t)
			table := "t"

			testutils.CreateTableAndWaitCNApplied(
				t,
				db,
				table,
				"create table "+table+" (id int primary key, id2 int)",
				cn1,
				cn2,
			)

			exec1 := testutils.GetSQLExecutor(cn1)
			getTableID := func() uint64 {
				var tableID uint64
				err := exec1.ExecTxn(
					ctx,
					func(txn executor.TxnExecutor) error {
						tableID = testutils.GetTableID(t, db, table, txn)
						return nil
					},
					executor.Options{}.
						WithDatabase("mo_catalog").
						WithWaitCommittedLogApplied(),
				)
				require.NoError(t, err)
				require.NotZero(t, tableID)
				return tableID
			}

			lockOwner := lockservice.GetLockServiceByServiceID(cn1.ServiceID())
			lockBudget := int(lockOwner.GetConfig().MaxLockRowCount)
			require.Greater(t, lockBudget, 0)
			fixtureRows := lockBudget + 2
			committedAt := testutils.ExecSQL(
				t,
				db,
				cn1,
				"truncate table "+table+";",
				fmt.Sprintf("insert into %s select result, result from generate_series(1,%d) g;", table, fixtureRows),
			)
			tableID := getTableID()

			// case 1
			// Test coarsening at the local lock-table owner.
			err = exec1.ExecTxn(
				ctx,
				func(txn executor.TxnExecutor) error {
					res, err := txn.Exec(
						"delete from "+table+" where id > 1",
						executor.StatementOption{},
					)
					require.NoError(t, err)
					res.Close()
					requireIssueLockCoarsened(t, lockOwner, tableID)
					return nil
				},
				executor.Options{}.
					WithDatabase(db).
					WithMinCommittedTS(committedAt),
			)
			require.NoError(t, err)
			res, err := exec1.Exec(ctx, "select count(*) from "+table,
				executor.Options{}.WithDatabase(db).WithWaitCommittedLogApplied())
			require.NoError(t, err)
			require.Equal(t, 1, testutils.ReadCount(res))
			res.Close()

			committedAt = testutils.ExecSQL(
				t,
				db,
				cn1,
				"truncate table "+table+";",
				fmt.Sprintf("insert into %s select result, result from generate_series(1,%d) g;", table, fixtureRows),
			)
			tableID = getTableID()

			// case 2
			// Test the same coarsening through a remote lock-table proxy.
			exec2 := testutils.GetSQLExecutor(cn2)
			err = exec2.ExecTxn(
				ctx,
				func(txn executor.TxnExecutor) error {
					res, err := txn.Exec(
						"delete from "+table+" where id > 1",
						executor.StatementOption{},
					)
					require.NoError(t, err)
					res.Close()
					requireIssueLockCoarsened(t, lockOwner, tableID)
					return nil
				},
				executor.Options{}.
					WithDatabase(db).
					WithMinCommittedTS(committedAt),
			)
			require.NoError(t, err)
			res, err = exec2.Exec(ctx, "select count(*) from "+table,
				executor.Options{}.WithDatabase(db).WithWaitCommittedLogApplied())
			require.NoError(t, err)
			require.Equal(t, 1, testutils.ReadCount(res))
			res.Close()
		},
	)
}

func requireIssueLockCoarsened(
	t *testing.T,
	lockService lockservice.LockService,
	tableID uint64,
) {
	t.Helper()
	rangeLocks := 0
	lockService.IterLocks(func(lockedTableID uint64, keys [][]byte, _ lockservice.Lock) bool {
		if lockedTableID == tableID && len(keys) == 2 {
			rangeLocks++
		}
		return true
	})
	require.Greater(t, rangeLocks, 0,
		"the over-budget DELETE must replace row locks with a range lock")
}

func TestIssue19551(t *testing.T) {
	embed.RunBaseClusterTests(t,
		func(c embed.Cluster) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*1000)
			defer cancel()

			var allocator lockservice.LockTableAllocator
			c.ForeachServices(
				func(s embed.ServiceOperator) bool {
					if s.ServiceType() != metadata.ServiceType_TN {
						return true
					}

					tn := s.RawService().(tnservice.Service)
					allocator = tn.GetLockTableAllocator()
					return false
				},
			)

			cn1, err := c.GetCNService(0)
			require.NoError(t, err)
			lockSID := lockservice.GetLockServiceByServiceID(cn1.ServiceID()).GetServiceID()

			db := testutils.GetDatabaseName(t)
			table := "t"

			testutils.CreateTableAndWaitCNApplied(
				t,
				db,
				table,
				"create table "+table+" (id int primary key, v int)",
				cn1,
			)

			// workflow:
			// start txn1, txn2 on cn1
			// txn1, txn2 both do insert before CN is marked invalid
			// mark cn1 invalid
			// txn1 commits first, gets ErrCannotCommitOnInvalidCN, triggers markAllActiveTxnAborted
			// wait abort active txn completed (service resume)
			// txn2 is canceled by the local fence and returns the original
			// ErrCannotCommitOnInvalidCN cause.
			// start txn3 and commit will success
			//
			// Note: txn1 may also get ErrTxnClosed if a background task (e.g. mo_table_stats)
			// commits while CN is invalid and triggers markAllActiveTxnAborted before txn1.

			var wg sync.WaitGroup
			wg.Add(2)

			txn1StartedC := make(chan struct{})
			txn2StartedC := make(chan struct{})
			txn1InsertedC := make(chan struct{})
			txn2InsertedC := make(chan struct{})
			invalidMarkedC := make(chan struct{})
			txn1CommittedC := make(chan struct{})

			// txn1
			exec := testutils.GetSQLExecutor(cn1)
			go func() {
				defer wg.Done()
				defer close(txn1CommittedC)

				err := exec.ExecTxn(
					ctx,
					func(txn executor.TxnExecutor) error {
						close(txn1StartedC)

						res, err := txn.Exec(
							"insert into "+table+" values (1, 1)",
							executor.StatementOption{},
						)
						if err != nil {
							return err
						}
						res.Close()

						close(txn1InsertedC)
						// wait until CN is marked invalid, then return to trigger commit
						<-invalidMarkedC
						return nil
					},
					executor.Options{}.WithDatabase(db),
				)
				require.Error(t, err)
				// txn1 gets ErrCannotCommitOnInvalidCN when its commit reaches TN validation.
				// However, if a background task (e.g. mo_table_stats) commits while CN is invalid
				// before txn1, it triggers markAllActiveTxnAborted first, marking txn1 as aborted,
				// in which case txn1 gets ErrTxnClosed instead.
				require.Truef(
					t,
					moerr.IsMoErrCode(err, moerr.ErrCannotCommitOnInvalidCN) ||
						moerr.IsMoErrCode(err, moerr.ErrTxnClosed),
					fmt.Sprintf("got: %v", err))
			}()

			go func() {
				defer wg.Done()

				err := exec.ExecTxn(
					ctx,
					func(txn executor.TxnExecutor) error {
						close(txn2StartedC)

						res, err := txn.Exec(
							"insert into "+table+" values (2, 2)",
							executor.StatementOption{},
						)
						if err != nil {
							return err
						}
						res.Close()

						close(txn2InsertedC)
						// wait txn1 committed first, which triggers markAllActiveTxnAborted
						<-txn1CommittedC

						// wait service resume, which means markAllActiveTxnAborted + Resume completed
						for allocator.HasInvalidService(lockSID) {
							select {
							case <-ctx.Done():
								return ctx.Err()
							case <-time.After(time.Millisecond * 100):
							}
						}
						return nil
					},
					executor.Options{}.WithDatabase(db),
				)
				require.Error(t, err)
				require.Truef(
					t,
					moerr.IsMoErrCode(err, moerr.ErrCannotCommitOnInvalidCN),
					fmt.Sprintf("got: %v", err))

			}()

			<-txn1StartedC
			<-txn2StartedC
			// wait both txns to finish insert before marking CN invalid,
			// so that commit happens immediately after invalidMarkedC is closed,
			// minimizing the window for background tasks to interfere.
			<-txn1InsertedC
			<-txn2InsertedC

			// mark cn1 invalid
			allocator.AddInvalidService(lockSID)
			require.True(t, allocator.HasInvalidService(lockSID))
			close(invalidMarkedC)
			wg.Wait()

			// service is resume, txn3 can commit ok
			err = exec.ExecTxn(
				ctx,
				func(txn executor.TxnExecutor) error {
					res, err := txn.Exec(
						"insert into "+table+" values (3, 3)",
						executor.StatementOption{},
					)
					if err != nil {
						return err
					}
					res.Close()

					return nil
				},
				executor.Options{}.WithDatabase(db),
			)
			require.NoError(t, err)
		},
	)
}

func TestIssue35405LockserviceFencingIsolation(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		var allocator lockservice.LockTableAllocator
		c.ForeachServices(func(s embed.ServiceOperator) bool {
			if s.ServiceType() == metadata.ServiceType_TN {
				allocator = s.RawService().(tnservice.Service).GetLockTableAllocator()
				return false
			}
			return true
		})
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		lockSID := lockservice.GetLockServiceByServiceID(cn.ServiceID()).GetServiceID()
		db := testutils.GetDatabaseName(t)
		testutils.CreateTableAndWaitCNApplied(t, db, "t35405",
			"create table t35405 (id int primary key, v int)", cn)
		exec := testutils.GetSQLExecutor(cn)

		orphan := []byte("issue35405-orphan")
		allocator.AddCannotCommit([]lock.OrphanTxn{{Service: lockSID, Txn: [][]byte{orphan}}})
		_, err = allocator.Valid(lockSID, orphan, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))

		longResult := make(chan error, 1)
		go func() {
			longResult <- exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
				// Stage an uncommitted write and row lock before blocking so we can
				// verify workspace and lock cleanup after fence interruption.
				res, err := txn.Exec("insert into t35405 values (0, 0)", executor.StatementOption{})
				if err != nil {
					return err
				}
				res.Close()
				res, err = txn.Exec("select sleep(30)", executor.StatementOption{})
				res.Close()
				return err
			}, executor.Options{}.WithDatabase(db))
		}()
		// This embedded cluster runs in process. Observe the blocking function
		// itself so a rejection at SQL admission cannot satisfy the test.
		require.Eventually(t, func() bool {
			var stacks bytes.Buffer
			if err := pprof.Lookup("goroutine").WriteTo(&stacks, 2); err != nil {
				return false
			}
			return bytes.Contains(stacks.Bytes(), []byte("/pkg/sql/plan/function.sleepSeconds("))
		}, 15*time.Second, 100*time.Millisecond, "sleep did not enter execution")

		allocator.AddInvalidService(lockSID)
		require.True(t, allocator.HasInvalidService(lockSID))
		fencedAt := time.Now()
		triggerErr := exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
			res, err := txn.Exec("insert into t35405 values (1, 1)", executor.StatementOption{})
			res.Close()
			return err
		}, executor.Options{}.WithDatabase(db))
		var triggerCodeErr *moerr.Error
		require.ErrorAs(t, triggerErr, &triggerCodeErr, "trigger txn returned %v", triggerErr)
		require.Equal(t, moerr.ErrCannotCommitOnInvalidCN, triggerCodeErr.ErrorCode())

		const maxInterruptDelay = 10 * time.Second
		var longErr error
		select {
		case longErr = <-longResult:
		case <-time.After(maxInterruptDelay):
			t.Fatalf("long SQL was not interrupted within %v after invalid-CN fence", maxInterruptDelay)
		}
		require.Less(t, time.Since(fencedAt), maxInterruptDelay,
			"long SQL must be interrupted well before sleep(30) completes")
		var longCodeErr *moerr.Error
		require.ErrorAs(t, longErr, &longCodeErr, "long SQL returned %v", longErr)
		require.Equal(t, moerr.ErrCannotCommitOnInvalidCN, longCodeErr.ErrorCode())

		// Post-Resume admission must succeed, and re-inserting key 0 proves the
		// interrupted long txn rolled back its workspace and released its row lock.
		err = exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
			res, err := txn.Exec("insert into t35405 values (0, 20), (2, 2)", executor.StatementOption{})
			if err != nil {
				return err
			}
			res.Close()
			return nil
		}, executor.Options{}.WithDatabase(db))
		require.NoError(t, err)
		require.False(t, allocator.HasInvalidService(lockSID))

		err = exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
			res, err := txn.Exec("select count(*) from t35405 where id in (0, 2)", executor.StatementOption{})
			if err != nil {
				return err
			}
			defer res.Close()
			require.Equal(t, 2, testutils.ReadCount(res))
			return nil
		}, executor.Options{}.WithDatabase(db))
		require.NoError(t, err)

		err = exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
			res, err := txn.Exec("select count(*) from t35405 where id = 1", executor.StatementOption{})
			if err != nil {
				return err
			}
			defer res.Close()
			require.Equal(t, 0, testutils.ReadCount(res))
			return nil
		}, executor.Options{}.WithDatabase(db))
		require.NoError(t, err)
	})
}

// #15087
func TestLikePatternPlus(t *testing.T) {
	embed.RunBaseClusterTests(t,
		func(c embed.Cluster) {
			cn, err := c.GetCNService(0)
			require.NoError(t, err)

			exec := testutils.GetSQLExecutor(cn)
			require.NotNil(t, exec)

			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(0))

			cases := []struct {
				sql      string
				expected bool
			}{
				{sql: "select '__++' like '__++%';", expected: true},
				{sql: "select '__++__' like '__\\\\+';", expected: false},
				{sql: "select '__++__' like '__+';", expected: false},
			}

			for _, c := range cases {
				res, err := exec.Exec(ctx, c.sql, executor.Options{})
				require.NoError(t, err, c.sql)

				var got bool
				res.ReadRows(
					func(rows int, cols []*vector.Vector) bool {
						got = executor.GetFixedRows[bool](cols[0])[0]
						return true
					},
				)
				res.Close()

				require.Equal(t, c.expected, got, c.sql)
			}
		},
	)
}

func TestFaultInjection(t *testing.T) {
	embed.RunBaseClusterTests(t,
		func(c embed.Cluster) {
			cn, err := c.GetCNService(0)
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(context.Background(), time.Minute*5)
			defer cancel()

			ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(0))

			exec := cn.RawService().(cnservice.Service).GetSQLExecutor()
			require.NotNil(t, exec)

			{
				_, err := exec.Exec(
					ctx,
					"select fault_inject('all.','enable_fault_injection','');",
					executor.Options{})
				require.NoError(t, err)
			}
		})
}
