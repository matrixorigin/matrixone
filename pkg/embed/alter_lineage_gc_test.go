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
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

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
	// Keep the scheduled GC from reclaiming the fixtures between discovery
	// and the locked recheck performed by the counting executor.
	cluster, err := StartTestCluster(WithCNCount(1), WithPreStart(func(svc ServiceOperator) {
		if svc.ServiceType() == metadata.ServiceType_CN {
			svc.Adjust(func(cfg *ServiceConfig) {
				cfg.CN.TaskRunner.FetchInterval.Duration = time.Hour
			})
		}
	}))
	require.NoError(t, err)
	defer func() { require.NoError(t, cluster.Close()) }()
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	port := cn.GetServiceConfig().CN.Frontend.Port
	sys, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
	require.NoError(t, err)
	defer sys.Close()

	// Tenant DDL can dominate the runtime under -race. Bound each statement
	// separately so setup cannot consume a GC pass's deadline.
	execDDL := func(db *sql.DB, stmt string) error {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		_, err := db.ExecContext(ctx, stmt)
		return err
	}

	// Round-robin IDs would put all four tenants in each of four batches.
	const tenants, pairs = 4, 1024
	for i := range tenants {
		err := execDDL(sys, fmt.Sprintf("create account gc%d admin_name 'admin' identified by '111'", i))
		require.NoError(t, err, "create account gc%d", i)
	}

	checkGC := func(wantReads, wantRemaining int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		counter := &lineageGCReadCounter{SQLExecutor: cn.RawService().(cnservice.Service).GetSQLExecutor()}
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
		require.NoError(t, compile.DataBranchLineageGCExecutor(counter)(ctx, nil))
		var remaining int
		require.NoError(t, sys.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_branch_metadata").Scan(&remaining))
		require.Equal(t, wantReads, counter.reads)
		require.Equal(t, wantRemaining, remaining)
	}

	checkGC(2*tenants, 0) // Discovery and locked recheck.
	for i := range tenants {
		db, err := sql.Open("mysql", fmt.Sprintf("gc%d#admin#accountadmin:111@tcp(127.0.0.1:%d)/", i, port))
		require.NoError(t, err)
		err = execDDL(db, fmt.Sprintf("create snapshot gc_snap_%d for account", i))
		db.Close()
		require.NoError(t, err, "create snapshot for gc%d", i)
	}
	checkGC(tenants, pairs) // Discovery finds every pair protected.
}
