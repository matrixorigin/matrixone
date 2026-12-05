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

package isolated

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/stretchr/testify/require"
)

func TestQueryPublicationPessimisticSI(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(1), embed.WithPreStart(func(s embed.ServiceOperator) {
		if s.ServiceType() == metadata.ServiceType_CN {
			s.Adjust(func(cfg *embed.ServiceConfig) {
				cfg.CN.Txn.Mode = txn.TxnMode_Pessimistic.String()
				cfg.CN.Txn.Isolation = txn.TxnIsolation_SI.String()
				cfg.CN.Frontend.SkipCheckUser = false
			})
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	owner, cnID := openAccountLockSQL(t, cluster, 0)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	cfg := cn.GetServiceConfig().CN
	require.Equal(t, txn.TxnMode_Pessimistic, txn.GetTxnMode(cfg.Txn.Mode))
	require.Equal(t, txn.TxnIsolation_SI, txn.GetTxnIsolation(cfg.Txn.Isolation))

	type sqlExecutor interface {
		ExecContext(context.Context, string, ...any) (sql.Result, error)
	}
	exec := func(t *testing.T, ctx context.Context, db sqlExecutor, statements ...string) {
		t.Helper()
		for _, stmt := range statements {
			_, err := db.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
	}
	type sqlQueryer interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}
	number := func(t *testing.T, ctx context.Context, db sqlQueryer, query string, args ...any) int {
		t.Helper()
		var n int
		require.NoError(t, db.QueryRowContext(ctx, query, args...).Scan(&n), query)
		return n
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	writer, err := owner.Conn(ctx)
	require.NoError(t, err)
	defer writer.Close()
	exec(t, ctx, writer, "create database si_pub",
		"create table si_pub.a(id int primary key)",
		"create table si_pub.b(id int primary key)",
		"insert into si_pub.a values (1)",
		"insert into si_pub.b values (2)")
	// Separate SI sessions can start from the CN's latest applied logtail.
	waitAccountLockCommit(t, cluster, 0, 0)

	t.Run("unrelated_source_ddl", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		ddlA, err := owner.Conn(ctx)
		require.NoError(t, err)
		defer ddlA.Close()
		ddlAConnection := number(t, ctx, ddlA, "select connection_id()")
		ddlB, err := owner.Conn(ctx)
		require.NoError(t, err)
		defer ddlB.Close()
		gateConn, err := owner.Conn(ctx)
		require.NoError(t, err)
		defer gateConn.Close()
		gateConnection := number(t, ctx, gateConn, "select connection_id()")
		gate, err := gateConn.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer gate.Rollback()
		require.Equal(t, 1, number(t, ctx, gate, "select id from si_pub.a where id=1 for update"))
		var gateTxnID string
		require.NoError(t, owner.QueryRowContext(ctx, "select txn_id from mo_catalog.mo_sessions where node_id=? and conn_id=?", cnID, gateConnection).Scan(&gateTxnID))
		require.NotEmpty(t, gateTxnID)

		finished := make(chan error, 1)
		var worker sync.WaitGroup
		worker.Go(func() {
			_, err := ddlA.ExecContext(ctx, "truncate table si_pub.a")
			finished <- err
		})
		defer func() {
			cancel()
			worker.Wait()
		}()

		waitCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		tick := time.NewTicker(30 * time.Millisecond)
		defer tick.Stop()
		// TRUNCATE may first wait on a catalog lock for table a. Observe the
		// actual wait edge from the DDL session to the transaction guarding a.
		const waiters = `select count(*) from mo_catalog.mo_locks l
			join mo_catalog.mo_sessions s on s.txn_id=l.lock_wait
			where s.node_id=? and s.conn_id=? and l.txn_id=? and l.lock_wait<>''`
		for number(t, waitCtx, owner, waiters, cnID, ddlAConnection, gateTxnID) == 0 {
			select {
			case err := <-finished:
				t.Fatalf("TRUNCATE a returned before waiting on table a: %v", err)
			case <-waitCtx.Done():
				t.Fatalf("TRUNCATE a never waited on the transaction guarding table a: %v", waitCtx.Err())
			case <-tick.C:
			}
		}

		ddlCtx, stopDDL := context.WithTimeout(ctx, 5*time.Second)
		defer stopDDL()
		exec(t, ddlCtx, ddlB, "truncate table si_pub.b")
		require.Positive(t, number(t, ctx, owner, waiters, cnID, ddlAConnection, gateTxnID), "TRUNCATE a must still be waiting")
		require.NoError(t, gate.Rollback())
		select {
		case err := <-finished:
			require.NoError(t, err, "TRUNCATE a must finish once unblocked")
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		waitAccountLockCommit(t, cluster, 0, 0)
		require.Zero(t, number(t, ctx, owner, "select count(*) from si_pub.a"))
		require.Zero(t, number(t, ctx, owner, "select count(*) from si_pub.b"))
	})

	t.Run("published_source_remap", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		exec(t, ctx, writer, "create account si_reader admin_name 'admin' identified by '111'",
			"create table si_pub.source(unused int, id int primary key)",
			"insert into si_pub.source values (0,7)",
			"create publication si_result database si_pub query (select id from source) account si_reader")
		waitAccountLockCommit(t, cluster, 0, 0)
		subscriber, err := sql.Open("mysql", fmt.Sprintf("si_reader#admin:111@tcp(127.0.0.1:%d)/", cfg.Frontend.Port))
		require.NoError(t, err)
		defer subscriber.Close()
		reader, err := subscriber.Conn(ctx)
		require.NoError(t, err)
		defer reader.Close()
		exec(t, ctx, reader, "create database si_sub from sys publication si_result",
			"prepare read_result from 'select id from si_sub.si_result'")

		const sqlRead = "select id from si_sub.si_result"
		const sqlMetadata = "select count(*) from information_schema.columns where table_schema='si_sub' and table_name='si_result' and column_name='id'"
		for _, tc := range []struct {
			name          string
			change        []string
			before, after int
		}{
			{"truncate", []string{"truncate table si_pub.source", "insert into si_pub.source values (0,11)"}, 7, 11},
			{"alter_copy", []string{"alter table si_pub.source drop column unused, algorithm=copy", "update si_pub.source set id=23 where id=11"}, 11, 23},
		} {
			t.Run(tc.name, func(t *testing.T) {
				readTxn, err := reader.BeginTx(ctx, nil)
				require.NoError(t, err)
				defer readTxn.Rollback()
				require.Equal(t, tc.before, number(t, ctx, readTxn, sqlRead))
				require.Equal(t, 1, number(t, ctx, readTxn, sqlMetadata))
				exec(t, ctx, writer, tc.change...)
				// Apply the remap before checking both the old and new SI snapshots.
				waitAccountLockCommit(t, cluster, 0, 0)
				require.Equal(t, tc.before, number(t, ctx, readTxn, sqlRead))
				require.Equal(t, 1, number(t, ctx, readTxn, sqlMetadata))
				require.Equal(t, tc.before, number(t, ctx, readTxn, "execute read_result"))
				require.NoError(t, readTxn.Commit())
				require.Equal(t, tc.after, number(t, ctx, reader, sqlRead))
			})
		}
		exec(t, ctx, reader, "deallocate prepare read_result")
	})
}
