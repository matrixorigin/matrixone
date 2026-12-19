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
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

// Return a retryable failure after population has committed SETVAL
// and an independent connection has consumed the next value.
type populationRetryExecutor struct {
	executor.SQLExecutor
	other        *sql.Conn
	target       string
	changeSource bool
	calls        atomic.Int32
}

func (e *populationRetryExecutor) Exec(ctx context.Context, query string, opts executor.Options) (executor.Result, error) {
	result, err := e.SQLExecutor.Exec(ctx, query, opts)
	sqlText := strings.ToLower(strings.TrimSpace(query))
	if err != nil || !strings.HasPrefix(sqlText, "insert") || !strings.Contains(sqlText, e.target) {
		return result, err
	}
	if e.calls.Add(1) != 1 {
		return result, err
	}
	var n int
	if err := e.other.QueryRowContext(ctx, "select nextval('sa')").Scan(&n); err != nil {
		result.Close()
		return executor.Result{}, err
	}
	if n != 61 {
		result.Close()
		return executor.Result{}, fmt.Errorf("expected concurrent NEXTVAL 61, got %d", n)
	}
	if e.changeSource {
		if _, err := e.other.ExecContext(ctx, "update seq_copy_src set id=2 where id=1"); err != nil {
			result.Close()
			return executor.Result{}, err
		}
		return result, nil
	}
	result.Close()
	return executor.Result{}, moerr.NewTxnNeedRetryNoCtx()
}

func sequenceConn(t *testing.T, ctx context.Context, cluster Cluster, index int) *sql.Conn {
	t.Helper()
	cn, err := cluster.GetCNService(index)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestAlterCopyTransactionLocalSequence(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		for _, tc := range []struct {
			name, expr string
			want       int
		}{
			{"setval", "setval('sa','10')", 10},
			{"nextval", "nextval('sa')", 32},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				conn := sequenceConn(t, ctx, cluster, 0)
				exec := func(query string) {
					t.Helper()
					_, err := conn.ExecContext(ctx, query)
					require.NoError(t, err, query)
				}
				check := func(query string, want int) {
					t.Helper()
					var n int
					require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&n), query)
					require.Equal(t, want, n, query)
				}
				db := "seq_copy_local_" + tc.name
				exec("create database " + db)
				defer exec("drop database " + db)
				exec("use " + db)
				exec("create table src(id int primary key)")
				exec("insert into src values(1)")
				exec("create sequence sa as int start 30")
				// ALTER must start the transaction. The new generation and its
				// issued floor of 31 are local until COMMIT.
				exec("set autocommit=0")
				defer exec("set autocommit=1")
				defer exec("rollback")
				exec("alter sequence sa maxvalue 10000")
				check("select nextval('sa')", 30)
				check("select nextval('sa')", 31)
				exec("alter table src add column v bigint default " + tc.expr + ", modify column id bigint")
				check("select v from src", tc.want)
				exec("commit")
				check("select last_seq_num from sa", tc.want)
				check("select nextval('sa')", tc.want+1)
			})
		}
	})
}

func TestAlterCopyDefaultWaitsForSequenceReplacement(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		a, b := sequenceConn(t, ctx, cluster, 0), sequenceConn(t, ctx, cluster, 1)
		exec := func(conn *sql.Conn, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		exec(a, "create database seq_copy_fence")
		defer exec(a, "drop database seq_copy_fence")
		exec(a, "use seq_copy_fence")
		exec(a, "set lock_wait_timeout=1")
		exec(a, "create sequence sa as int start 3")
		exec(a, "create table src(id int primary key)")
		exec(a, "insert into src values(1)")
		var n int
		require.NoError(t, a.QueryRowContext(ctx, "select nextval('sa')").Scan(&n))
		require.Equal(t, 3, n)
		exec(b, "use seq_copy_fence")
		exec(b, "set autocommit=0")
		defer exec(b, "rollback")
		exec(b, "alter sequence sa maxvalue 5000")

		// The replica is private, but its default allocates from a public row.
		const copySQL = "alter table src add column v bigint default nextval('sa'), modify column id bigint"
		_, err := a.ExecContext(ctx, copySQL)
		require.ErrorContains(t, err, "1205")
		exec(b, "commit")
		exec(a, copySQL)
		require.NoError(t, a.QueryRowContext(ctx, "select v from src").Scan(&n))
		require.Equal(t, 4, n)
		require.NoError(t, b.QueryRowContext(ctx, "select nextval('sa')").Scan(&n))
		require.Equal(t, 5, n)
	})
}

func TestCTASDoesNotReplayCommittedSetval(t *testing.T) {
	testPopulationSetval(t, "ctas_seq_dst", false)
}

func TestAlterCopyDoesNotReplayCommittedSetval(t *testing.T) {
	t.Run("retry", func(t *testing.T) { testPopulationSetval(t, "seq_copy_src", false) })
	t.Run("source change", func(t *testing.T) { testPopulationSetval(t, "seq_copy_src", true) })
}

func testPopulationSetval(t *testing.T, target string, changeSource bool) {
	t.Helper()
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		a, err := db.Conn(ctx)
		require.NoError(t, err)
		defer a.Close()
		b, err := db.Conn(ctx)
		require.NoError(t, err)
		defer b.Close()
		exec := func(conn *sql.Conn, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		exec(a, "create database ctas_seq_retry")
		defer exec(a, "drop database ctas_seq_retry")
		exec(a, "use ctas_seq_retry")
		exec(b, "use ctas_seq_retry")
		exec(a, "create sequence sa as int start 3")
		var n int
		require.NoError(t, a.QueryRowContext(ctx, "select nextval('sa')").Scan(&n))
		require.Equal(t, 3, n)
		query := "create table ctas_seq_dst as select setval('sa','60') as v"
		if target == "seq_copy_src" {
			exec(a, "create table seq_copy_src(id int primary key)")
			exec(a, "insert into seq_copy_src values(1)")
			query = "alter table seq_copy_src add column v bigint default setval('sa','60'), modify column id bigint"
		}
		rt := moruntime.ServiceRuntime(cn.ServiceID())
		original, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
		require.True(t, ok)
		probe := &populationRetryExecutor{SQLExecutor: original.(executor.SQLExecutor), other: b, target: target, changeSource: changeSource}
		rt.SetGlobalVariables(moruntime.InternalSQLExecutor, probe)
		defer rt.SetGlobalVariables(moruntime.InternalSQLExecutor, original)
		_, err = a.ExecContext(ctx, query)
		require.EqualValues(t, 1, probe.calls.Load(), "population err=%v", err)
		require.NoError(t, b.QueryRowContext(ctx, "select nextval('sa')").Scan(&n))
		require.Equal(t, 62, n, "population attempts=%d, err=%v", probe.calls.Load(), err)
		require.ErrorContains(t, err, "committed SETVAL")
		if target == "seq_copy_src" {
			var id int
			require.NoError(t, b.QueryRowContext(ctx, "select id from seq_copy_src").Scan(&id))
			if changeSource {
				require.Equal(t, 2, id)
			} else {
				require.Equal(t, 1, id)
			}
			exec(a, "alter table seq_copy_src add column v bigint, modify column id bigint")
		}
	})
}
