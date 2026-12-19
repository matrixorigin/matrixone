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
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestIssue34818NextvalSingleDeadlockVictim(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		name := "`" + testutils.GetDatabaseName(t) + "`"
		_, err = db.ExecContext(ctx, "create database "+name)
		require.NoError(t, err)
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			_, err := db.ExecContext(cleanup, "drop database "+name)
			require.NoError(t, err)
		}()

		var conns [2]*sql.Conn
		for i := range conns {
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer func() {
				// Close returns a pinned connection to the pool. Release any
				// transaction left open by a failed assertion before DROP.
				cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				_, _ = conn.ExecContext(cleanup, "rollback")
				_ = conn.Close()
			}()
			conns[i] = conn
			mustExec(t, ctx, conn, "use "+name)
		}
		mustExec(t, ctx, conns[0], "create sequence d1 start 1")
		mustExec(t, ctx, conns[0], "create sequence d2 start 1")
		mustExec(t, ctx, conns[0], "create table input(k int primary key, a_order varchar(8), b_order varchar(8))")
		mustExec(t, ctx, conns[0], `insert into input
			select result, if(mod(result,2)=1,'d2','d1'), if(mod(result,2)=1,'d1','d2')
			from generate_series(1,40) g`)

		// Both transactions already own one sequence before either can request
		// the other. The server must abort one and let the other finish.
		for i, conn := range conns {
			mustExec(t, ctx, conn, "begin")
			var first int
			require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf("select nextval('d%d')", i+1)).Scan(&first))
			require.Equal(t, 1, first)
		}
		queries := [2]string{"select count(nextval(a_order)) from input", "select count(nextval(b_order)) from input"}
		type result struct {
			count int
			err   error
		}
		var results [2]result
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i, conn := range conns {
			wg.Go(func() {
				<-start
				results[i].err = conn.QueryRowContext(ctx, queries[i]).Scan(&results[i].count)
			})
		}
		close(start)
		wg.Wait()
		for _, conn := range conns {
			mustExec(t, ctx, conn, "rollback")
		}
		victim := 0
		if results[0].err == nil {
			victim = 1
		}
		var deadlock *mysql.MySQLError
		require.ErrorAs(t, results[victim].err, &deadlock)
		require.EqualValues(t, moerr.ErrDeadLockDetected, deadlock.Number)
		require.NoError(t, results[1-victim].err)
		require.Equal(t, 40, results[1-victim].count)

		// Neither transaction may leak its allocations. Reuse both connections.
		survivor := conns[1-victim]
		mustExec(t, ctx, survivor, "begin")
		var x, y int
		require.NoError(t, survivor.QueryRowContext(ctx, "select nextval('d1'), nextval('d2')").Scan(&x, &y))
		require.Equal(t, [2]int{1, 1}, [2]int{x, y})
		mustExec(t, ctx, survivor, "rollback")
		var count int
		require.NoError(t, conns[victim].QueryRowContext(ctx, queries[victim]).Scan(&count))
		require.Equal(t, 40, count)
	})
}
