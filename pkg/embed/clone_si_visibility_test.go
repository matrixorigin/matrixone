// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Configure SI before startup: the release session variable is a compatibility
// value and cannot change the actual engine isolation. Never mutate defaults
// underneath the shared RC fixture or its background task connections.
func TestCloneKeepsCallerSISnapshotAcrossCNs(t *testing.T) {
	// The SI configuration needs a private cluster. Release idle canonical
	// fixtures through their owners before acquiring complete-cluster admission.
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	cluster, err := StartTestCluster(WithCNCount(2), WithPreStart(func(service ServiceOperator) {
		if service.ServiceType() == metadata.ServiceType_CN {
			service.Adjust(func(config *ServiceConfig) {
				config.CN.Txn.Isolation = txn.TxnIsolation_SI.String()
				config.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", config.CN.Frontend.Port)
			})
		}
	}))
	if cluster != nil {
		defer func() { assert.NoError(t, cluster.Close()) }()
	}
	require.NoError(t, err)
	var services [2]cnservice.Service
	var dbs [2]*sql.DB
	for i := range dbs {
		service, err := cluster.GetCNService(i)
		require.NoError(t, err)
		services[i] = service.RawService().(cnservice.Service)
		dbs[i], err = sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", service.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer dbs[i].Close()
	}
	for _, surface := range []string{"table", "database"} {
		t.Run("autocommit/"+surface, func(t *testing.T) {
			testCloneAutocommitSISnapshot(t, services, dbs, surface)
		})
		for _, mode := range []string{"begin", "autocommit_disabled"} {
			for _, rollback := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/rollback=%t", surface, mode, rollback), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
					defer cancel()
					writer, err := dbs[0].Conn(ctx)
					require.NoError(t, err)
					defer writer.Close()
					other, err := dbs[1].Conn(ctx)
					require.NoError(t, err)
					defer other.Close()
					exec := func(conn *sql.Conn, statement string) {
						t.Helper()
						_, err := conn.ExecContext(ctx, statement)
						require.NoError(t, err, statement)
					}
					check := func(conn *sql.Conn, table string, want [][2]int) {
						t.Helper()
						rows, err := conn.QueryContext(ctx, "select id,v from "+table+" order by id")
						require.NoError(t, err)
						defer rows.Close()
						var got [][2]int
						for rows.Next() {
							var row [2]int
							require.NoError(t, rows.Scan(&row[0], &row[1]))
							got = append(got, row)
						}
						require.NoError(t, rows.Err())
						require.Equal(t, want, got, table)
					}
					const sourceDB, targetDB = "clone_si_source", "clone_si_target"
					source, target := sourceDB+".src", targetDB+".copy_t"
					if surface == "database" {
						target = targetDB + ".src"
					}
					defer func() {
						cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
						defer stop()
						for _, statement := range []string{"rollback", "set autocommit=1", "drop database if exists " + targetDB, "drop database if exists " + sourceDB} {
							_, err := writer.ExecContext(cleanup, statement)
							assert.NoError(t, err, statement)
						}
					}()
					exec(writer, "set session transaction_isolation='REPEATABLE-READ'")
					exec(writer, "create database "+sourceDB)
					exec(writer, "create table "+source+"(id int primary key,v int)")
					exec(writer, "insert into "+source+" values(1,100)")
					if surface == "table" {
						exec(writer, "create database "+targetDB)
					}
					if mode == "begin" {
						exec(writer, "begin")
					} else {
						exec(writer, "set autocommit=0")
					}
					check(writer, source, [][2]int{{1, 100}})
					exec(writer, "update "+source+" set v=111 where id=1")
					exec(other, "insert into "+source+" values(2,200)")
					externalCommit := services[1].GetTxnClient().GetLatestCommitTS()
					_, err = services[0].GetTxnClient().WaitLogTailAppliedAt(ctx, externalCommit)
					require.NoError(t, err)
					// This is the independent SI control: the external row has been
					// applied on CN0, but this transaction must still exclude it.
					check(writer, source, [][2]int{{1, 111}})
					if surface == "table" {
						exec(writer, "create table "+target+" clone "+source)
					} else {
						exec(writer, "create database "+targetDB+" clone "+sourceDB)
					}
					check(writer, target, [][2]int{{1, 111}})
					check(writer, source, [][2]int{{1, 111}})
					if rollback {
						exec(writer, "rollback")
					} else {
						exec(writer, "commit")
					}
					exec(writer, "set autocommit=1")
					visible := services[0].GetTxnClient().GetLatestCommitTS()
					if visible.Less(externalCommit) {
						visible = externalCommit
					}
					for i, service := range services {
						_, err = service.GetTxnClient().WaitLogTailAppliedAt(ctx, visible)
						require.NoError(t, err)
						conn, err := dbs[i].Conn(ctx)
						require.NoError(t, err)
						func() {
							defer conn.Close()
							if rollback {
								check(conn, source, [][2]int{{1, 100}, {2, 200}})
								query := "select datname from mo_catalog.mo_database where datname='" + targetDB + "'"
								// A table clone's database predates BEGIN; inspect its table.
								if surface == "table" {
									query = "select relname from mo_catalog.mo_tables where reldatabase='" + targetDB + "' and relname='copy_t'"
								}
								rows, err := conn.QueryContext(ctx, query)
								require.NoError(t, err)
								defer rows.Close()
								require.False(t, rows.Next(), "rolled-back clone must be absent")
								require.NoError(t, rows.Err())
							} else {
								check(conn, source, [][2]int{{1, 111}, {2, 200}})
								check(conn, target, [][2]int{{1, 111}})
							}
						}()
					}
				})
			}
		}
	}
}

// Freeze the source view before the private clone transaction opens, then
// commit a competing row. This uses the real SQL autocommit path and the same
// two-CN SI fixture as the caller-owned transaction controls above.
func testCloneAutocommitSISnapshot(t *testing.T, services [2]cnservice.Service, dbs [2]*sql.DB, surface string) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	const sourceDB, targetDB = "clone_si_auto_source", "clone_si_auto_target"
	exec := func(db *sql.DB, statement string) {
		t.Helper()
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		for _, database := range []string{targetDB, sourceDB} {
			_, err := dbs[0].ExecContext(cleanup, "drop database if exists "+database)
			assert.NoError(t, err)
		}
	}()
	exec(dbs[0], "create database "+sourceDB)
	exec(dbs[0], "create table "+sourceDB+".src(id int primary key)")
	exec(dbs[0], "insert into "+sourceDB+".src values(1)")
	statement := "create database " + targetDB + " clone " + sourceDB
	target := targetDB + ".src"
	if surface == "table" {
		exec(dbs[0], "create database "+targetDB)
		statement = "create table " + targetDB + ".copy_t clone " + sourceDB + ".src"
		target = targetDB + ".copy_t"
	}
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	var owned bool
	var isolation txn.TxnIsolation
	restore := frontend.SetCloneSourceSnapshotHookForTest(func(ses *frontend.Session) {
		op := ses.GetTxnHandler().GetTxn()
		owned = ses.GetTxnHandler().InMultiStmtTransactionMode()
		isolation = op.Txn().Isolation
		op.SetSnapshotTS(op.SnapshotTS().Next())
		close(entered)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	})
	defer restore()
	done := make(chan error, 1)
	joined := false
	go func() {
		_, err := dbs[0].ExecContext(ctx, statement)
		done <- err
	}()
	defer func() {
		release()
		if joined {
			return
		}
		select {
		case <-done:
		case <-ctx.Done():
		}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("autocommit clone did not reach source selection")
	}
	require.False(t, owned)
	require.Equal(t, txn.TxnIsolation_SI, isolation)
	if surface == "database" {
		exec(dbs[1], "create table "+sourceDB+".late(id int primary key)")
	}
	exec(dbs[1], "insert into "+sourceDB+".src values(2)")
	later := services[1].GetTxnClient().GetLatestCommitTS()
	_, err := services[0].GetTxnClient().WaitLogTailAppliedAt(ctx, later)
	require.NoError(t, err)
	release()
	select {
	case err = <-done:
		joined = true
		require.NoError(t, err, statement)
	case <-ctx.Done():
		t.Fatal("autocommit clone did not finish")
	}
	restore()
	if surface == "database" {
		var lateTables int
		require.NoError(t, dbs[0].QueryRowContext(ctx, "select count(*) from mo_catalog.mo_tables where reldatabase='"+targetDB+"' and relname='late'").Scan(&lateTables))
		require.Zero(t, lateTables, "clone inventory must exclude schema published beyond the caller's SI view")
	}
	var ids string
	require.NoError(t, dbs[0].QueryRowContext(ctx, "select group_concat(id order by id) from "+target).Scan(&ids))
	require.Equal(t, "1", ids, "clone must exclude commits beyond the caller's SI view")
	require.NoError(t, dbs[0].QueryRowContext(ctx, "select group_concat(id order by id) from "+sourceDB+".src").Scan(&ids))
	require.Equal(t, "1,2", ids, "the competing commit must remain visible outside the frozen clone")
}
