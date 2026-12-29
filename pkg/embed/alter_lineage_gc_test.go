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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

// Observe the transaction outcome before the scheduled task handles contention.
type lineageGCTestExecutor struct {
	executor.SQLExecutor
	txnErr error
}

func (e *lineageGCTestExecutor) ExecTxn(ctx context.Context, fn func(executor.TxnExecutor) error, opts executor.Options) error {
	e.txnErr = e.SQLExecutor.ExecTxn(ctx, fn, opts)
	return e.txnErr
}

func TestAlterLineageGCLockScope(t *testing.T) {
	cluster, err := StartTestCluster(WithCNCount(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, cluster.Close()) }()
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	system, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer system.Close()

	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	for _, stmt := range []string{
		"create database gc_scope",
		"create table gc_scope.root (id int primary key)",
		"data branch create table gc_scope.live from gc_scope.root",
	} {
		_, err := system.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}

	// A live CLONE tree alone is no longer a GC candidate. Add a
	// retired orphan to exercise the locked recheck and actual reclaim.
	exec := &lineageGCTestExecutor{SQLExecutor: cn.RawService().(cnservice.Service).GetSQLExecutor()}
	res, err := exec.Exec(ctx, "insert into mo_catalog.mo_branch_metadata values (987654321,1,987654320,0,'alter',true)",
		executor.Options{}.WithAccountID(0).WithWaitCommittedLogApplied())
	res.Close()
	require.NoError(t, err)

	// Hold the foreground lock until GC has returned. A waiting GC cannot
	// make progress here, just as it cannot while restore needs its locks.
	tx, err := system.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	var id uint64
	require.NoError(t, tx.QueryRowContext(ctx,
		"select table_id from mo_catalog.mo_branch_metadata where table_id=987654321 for update").Scan(&id))

	gc := compile.DataBranchLineageGCExecutor(exec)
	gcCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	require.NoError(t, gc(gcCtx, nil))
	var lockErr *moerr.Error
	require.ErrorAs(t, exec.txnErr, &lockErr)
	require.Equal(t, moerr.ErrLockConflict, lockErr.ErrorCode())
	require.NoError(t, tx.Commit())

	// A lock on the live branch must not prevent collecting the orphan.
	other, err := system.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer other.Rollback()
	require.NoError(t, other.QueryRowContext(ctx,
		"select table_id from mo_catalog.mo_branch_metadata where level='table' limit 1 for update").Scan(&id))
	require.NoError(t, gc(gcCtx, nil))
	require.NoError(t, exec.txnErr)
	require.NoError(t, other.Commit())
	var remaining int
	require.NoError(t, system.QueryRowContext(ctx,
		"select count(*) from mo_catalog.mo_branch_metadata where table_id=987654321").Scan(&remaining))
	require.Zero(t, remaining)
}
