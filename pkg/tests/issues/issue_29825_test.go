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

package issues

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIssue29825AutoIncrementExhaustionAcrossCNs(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		var conns [2]*sql.Conn
		var services [2]cnservice.Service
		for i := range conns {
			cn, err := c.GetCNService(i)
			require.NoError(t, err)
			services[i] = cn.RawService().(cnservice.Service)
			db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			defer db.Close()
			conns[i], err = db.Conn(ctx)
			require.NoError(t, err)
			defer conns[i].Close()
		}
		exec := func(cn int, statement string) {
			t.Helper()
			_, err := conns[cn].ExecContext(ctx, statement)
			require.NoErrorf(t, err, "CN%d: %s", cn, statement)
		}
		waitCrossCN := func(writer, reader int) {
			t.Helper()
			frontier := services[writer].GetTxnClient().GetLatestCommitTS()
			require.False(t, frontier.IsEmpty())
			waitCtx, stop := context.WithTimeout(ctx, 10*time.Second)
			defer stop()
			snapshotTS, err := services[reader].GetTxnClient().WaitLogTailAppliedAt(waitCtx, frontier)
			require.NoError(t, err)
			require.True(t, frontier.Less(snapshotTS))
		}
		database := "`" + testutils.GetDatabaseName(t) + "`"
		exec(0, "create database "+database)
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			_, err := conns[0].ExecContext(cleanup, "drop database "+database)
			assert.NoError(t, err)
		}()

		for _, size := range []int{1, 8} {
			name := fmt.Sprintf("%s.ai_%d", database, size)
			start := uint64(math.MaxUint64)
			if size > 1 {
				start -= uint64(size)
			}
			exec(0, fmt.Sprintf("create table %s(id bigint unsigned auto_increment primary key, v int) auto_increment=%d auto_id_cache=%d", name, start, size))
			waitCrossCN(0, 1)
			exec(1, "insert into "+name+"(v) values (0)")
			waitCrossCN(1, 0)
			if size > 1 {
				// After four inserts CN0 prefetches because its eight-value
				// reservation is half empty. CN1 already owns the last ID.
				exec(0, "insert into "+name+"(v) values (1),(2),(3),(4)")
				exec(0, "insert into "+name+"(v) values (5),(6),(7),(8)")
			}
			for _, cn := range []int{0, 1, 0, 1} {
				_, err := conns[cn].ExecContext(ctx, "insert into "+name+"(v) values (99)")
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1690), mysqlErr.Number)
				require.Equal(t, "22003", string(mysqlErr.SQLState[:]))
				require.Contains(t, mysqlErr.Message, "bigint unsigned")
			}
			var count uint64
			require.NoError(t, conns[0].QueryRowContext(ctx, "select count(*) from "+name).Scan(&count))
			require.Equal(t, uint64(math.MaxUint64)-start+1, count)
			for id := start; ; id++ {
				var value int
				require.NoError(t, conns[0].QueryRowContext(ctx, fmt.Sprintf("select v from %s where id=%d", name, id)).Scan(&value))
				if id == math.MaxUint64 {
					require.Zero(t, value)
					break
				}
				require.Equal(t, int(id-start)+1, value)
			}
		}
	})
}
