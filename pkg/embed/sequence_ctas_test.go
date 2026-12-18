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

// Return a retryable failure after the CTAS population has committed SETVAL
// and an independent connection has consumed the next value.
type ctasRetryExecutor struct {
	executor.SQLExecutor
	other *sql.Conn
	calls atomic.Int32
}

func (e *ctasRetryExecutor) Exec(ctx context.Context, query string, opts executor.Options) (executor.Result, error) {
	result, err := e.SQLExecutor.Exec(ctx, query, opts)
	sqlText := strings.ToLower(strings.TrimSpace(query))
	if err != nil || !strings.HasPrefix(sqlText, "insert") || !strings.Contains(sqlText, "ctas_seq_dst") {
		return result, err
	}
	if e.calls.Add(1) != 1 {
		return result, err
	}
	result.Close()
	var n int
	if err := e.other.QueryRowContext(ctx, "select nextval('sa')").Scan(&n); err != nil {
		return executor.Result{}, err
	}
	if n != 61 {
		return executor.Result{}, fmt.Errorf("expected concurrent NEXTVAL 61, got %d", n)
	}
	return executor.Result{}, moerr.NewTxnNeedRetryNoCtx()
}

func TestCTASDoesNotReplayCommittedSetval(t *testing.T) {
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
		rt := moruntime.ServiceRuntime(cn.ServiceID())
		original, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
		require.True(t, ok)
		probe := &ctasRetryExecutor{SQLExecutor: original.(executor.SQLExecutor), other: b}
		rt.SetGlobalVariables(moruntime.InternalSQLExecutor, probe)
		defer rt.SetGlobalVariables(moruntime.InternalSQLExecutor, original)
		_, err = a.ExecContext(ctx, "create table ctas_seq_dst as select setval('sa','60') as v")
		require.NoError(t, b.QueryRowContext(ctx, "select nextval('sa')").Scan(&n))
		require.Equal(t, 62, n, "CTAS attempts=%d, err=%v", probe.calls.Load(), err)
		require.ErrorContains(t, err, "cannot retry statement after committed SETVAL")
		require.EqualValues(t, 1, probe.calls.Load())
	})
}
