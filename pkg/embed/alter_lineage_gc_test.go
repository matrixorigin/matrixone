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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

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

	// Two independent expired histories fit in one batch.
	exec := cn.RawService().(cnservice.Service).GetSQLExecutor()
	res, err := exec.Exec(ctx, "insert into mo_catalog.mo_branch_metadata values "+
		"(987654321,1,987654320,0,'alter',true),(987654323,1,987654322,0,'alter',true)",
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
	// The locked history survives. Its unlocked neighbor must be gone
	// before the foreground transaction commits.
	var remaining int
	require.NoError(t, system.QueryRowContext(ctx,
		"select count(*) from mo_catalog.mo_branch_metadata where table_id=987654323").Scan(&remaining))
	require.Zero(t, remaining)
	require.NoError(t, system.QueryRowContext(ctx,
		"select count(*) from mo_catalog.mo_branch_metadata where table_id=987654321").Scan(&remaining))
	require.Equal(t, 1, remaining)
	require.NoError(t, tx.Commit())

	// A lock on the live branch must not prevent collecting the orphan.
	other, err := system.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer other.Rollback()
	require.NoError(t, other.QueryRowContext(ctx,
		"select table_id from mo_catalog.mo_branch_metadata where level='table' limit 1 for update").Scan(&id))
	require.NoError(t, gc(gcCtx, nil))
	require.NoError(t, other.Commit())
	require.NoError(t, system.QueryRowContext(ctx,
		"select count(*) from mo_catalog.mo_branch_metadata where table_id=987654321").Scan(&remaining))
	require.Zero(t, remaining)
}

type lineageGCReadCounter struct {
	executor.SQLExecutor
	reads int
}

type lineageGCCountingTxn struct {
	executor.TxnExecutor
	counter *lineageGCReadCounter
}

func (e *lineageGCReadCounter) ExecTxn(ctx context.Context, fn func(executor.TxnExecutor) error, opts executor.Options) error {
	return e.SQLExecutor.ExecTxn(ctx, func(tx executor.TxnExecutor) error {
		return fn(&lineageGCCountingTxn{TxnExecutor: tx, counter: e})
	}, opts)
}

func (tx *lineageGCCountingTxn) Exec(sql string, opt executor.StatementOption) (executor.Result, error) {
	if opt.AccountID() != 0 && sql == databranchutils.HistoricalSnapshotSourceSQL() {
		tx.counter.reads++
	}
	return tx.TxnExecutor.Exec(sql, opt)
}

func TestAlterLineageGCTenantReads(t *testing.T) {
	cluster, err := StartTestCluster(WithCNCount(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, cluster.Close()) }()
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	port := cn.GetServiceConfig().CN.Frontend.Port
	sys, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
	require.NoError(t, err)
	defer sys.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	// Round-robin IDs would put all four tenants in each of four batches.
	const tenants, pairs = 4, 1024
	for i := range tenants {
		_, err := sys.ExecContext(ctx, fmt.Sprintf("create account gc%d admin_name 'admin' identified by '111'", i))
		require.NoError(t, err)
	}
	counter := &lineageGCReadCounter{SQLExecutor: cn.RawService().(cnservice.Service).GetSQLExecutor()}
	for _, protected := range []bool{false, true} {
		if protected {
			for i := range tenants {
				db, err := sql.Open("mysql", fmt.Sprintf("gc%d#admin#accountadmin:111@tcp(127.0.0.1:%d)/", i, port))
				require.NoError(t, err)
				_, err = db.ExecContext(ctx, fmt.Sprintf("create snapshot gc_snap_%d for account", i))
				db.Close()
				require.NoError(t, err)
			}
		}
		var metadata, snapshots []string
		ts := time.Now().UnixNano()
		for i := range pairs {
			id := 2000000000 + 2*i
			metadata = append(metadata, fmt.Sprintf("(%d,%d,%d,0,'alter',false)", id, ts, id-1))
			snapshots = append(snapshots, fmt.Sprintf(
				"('00000000-0000-4000-8000-%012d','__mo_branch_%d',%d,'table','gc%d','db','t%d',%d,'branch')",
				id, id, ts, i%tenants, i, id-1))
		}
		for _, stmt := range []string{
			"insert into mo_catalog.mo_branch_metadata values " + strings.Join(metadata, ","),
			"insert into mo_catalog.mo_snapshots(snapshot_id,sname,ts,level,account_name,database_name,table_name,obj_id,kind) values " +
				strings.Join(snapshots, ","),
		} {
			res, err := counter.Exec(ctx, stmt, executor.Options{}.WithAccountID(0).WithWaitCommittedLogApplied())
			res.Close()
			require.NoError(t, err)
		}
		counter.reads = 0
		require.NoError(t, compile.DataBranchLineageGCExecutor(counter)(ctx, nil))
		var remaining int
		require.NoError(t, sys.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_branch_metadata").Scan(&remaining))
		if protected {
			require.Equal(t, tenants, counter.reads)
			require.Equal(t, pairs, remaining)
		} else {
			require.Equal(t, 2*tenants, counter.reads) // discovery and locked recheck
			require.Zero(t, remaining)
		}
	}
}
