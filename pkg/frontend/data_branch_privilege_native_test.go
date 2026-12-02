//go:build integration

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

package frontend_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNativeDataBranchSourceAuthorization(t *testing.T) {
	nativeBranchShortTempDir(t)
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		writer, err := cluster.GetCNService(0)
		require.NoError(t, err)
		reader, err := cluster.GetCNService(1)
		require.NoError(t, err)
		t.Run("no optimizer data statistics", func(t *testing.T) {
			testDataBranchSourceAuthorizationDoesNotLoadStats(t, writer, reader)
		})
		t.Run("public source privileges", func(t *testing.T) {
			testDataBranchCreateDatabaseSourcePrivileges(t, reader)
		})
	})
}

func testDataBranchSourceAuthorizationDoesNotLoadStats(t *testing.T, writer, reader embed.ServiceOperator) {
	previousFaultState := fault.Status()
	t.Cleanup(func() {
		if previousFaultState {
			fault.Enable()
		} else {
			fault.Disable()
		}
	})
	svc := reader.RawService().(cnservice.Service)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", writer.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()
	const source = "branch_read_admission_source"
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, err := db.ExecContext(cleanup, "drop database if exists "+source)
		assert.NoError(t, err)
	}()
	for _, query := range []string{
		"create database " + source,
		"create table " + source + ".items (id int primary key, marker varchar(20), key ix_marker(marker))",
		"insert into " + source + ".items values (1,'visible')",
		"select mo_ctl('dn','flush','" + source + ".items')",
		"create view " + source + ".item_view as select id, marker from " + source + ".items",
		"create view " + source + ".summary_view as select i.marker, count(*) as matches from " + source + ".items i join " + source + ".items j on i.id=j.id group by i.marker",
		"create view " + source + ".execution_probe as select id from " + source + ".items where cast(enable_fault_injection() as signed)=0",
	} {
		_, err := db.ExecContext(ctx, query)
		require.NoError(t, err, query)
	}
	for _, generation := range []string{"first admission", "fresh session"} {
		t.Run(generation, func(t *testing.T) {
			fault.Disable()
			info := statistic.NewStatsInfo()
			request := statistic.ContextWithStatsInfo(ctx, info)
			began := time.Now()
			err := withNativeBranchStatement(request, reader, svc, source, nil,
				func(compiler *frontend.TxnCompilerContext, _ client.TxnOperator, _ *process.Process) error {
					return frontend.AuthorizeNativeDataBranchSourceForTest(request, compiler, source)
				})
			require.NoError(t, err)
			require.False(t, fault.Status(), "source authorization must not execute a stored view predicate")
			measured := atomic.LoadInt64(&info.PlanStage.BuildPlanStatsDuration)
			t.Logf("source admission=%s optimizer stats=%s", time.Since(began), time.Duration(measured))
			require.Zero(t, measured,
				"DATA BRANCH source authorization must not load optimizer data statistics")
		})
	}
}

func testDataBranchCreateDatabaseSourcePrivileges(t *testing.T, cn embed.ServiceOperator) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	open := func(user string) *sql.DB {
		t.Helper()
		db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/", user, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		return db
	}
	system := open("dump")
	defer system.Close()
	_, err := system.ExecContext(ctx, "create account branch_admission admin_name 'admin' identified by '111'")
	require.NoError(t, err)
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, err := system.ExecContext(cleanup, "drop account branch_admission")
		assert.NoError(t, err)
	}()
	admin := open("branch_admission#admin")
	defer admin.Close()
	exec := func(query string) {
		t.Helper()
		_, err := admin.ExecContext(ctx, query)
		require.NoError(t, err, query)
	}
	for _, query := range []string{
		"create database src",
		"create table src.items (id int primary key, marker varchar(20), key ix_marker(marker))",
		"insert into src.items values (1,'snapshot')",
		"create view src.item_view as select id, marker from src.items",
		"create snapshot admission_snapshot for database src",
		"insert into src.items values (2,'current')",
		"create role reader",
		"grant create database on account * to reader",
		"create user branch_user identified by '111' default role reader",
	} {
		exec(query)
	}
	user := open("branch_admission#branch_user#reader")
	defer user.Close()
	assertDenied := func(t *testing.T, target string) {
		t.Helper()
		_, err := user.ExecContext(ctx, "data branch create database "+target+" from src")
		require.ErrorContains(t, err, "do not have privilege")
		var exists bool
		require.NoError(t, admin.QueryRowContext(ctx,
			"select exists(select 1 from mo_catalog.mo_database where datname = ?)", target).Scan(&exists))
		require.False(t, exists, "denial must not leave a target database")
	}
	t.Run("missing table SELECT", func(t *testing.T) {
		assertDenied(t, "denied_table")
	})
	exec("grant select on table src.items to reader")
	t.Run("missing view SELECT", func(t *testing.T) {
		assertDenied(t, "denied_view")
	})
	exec("grant select on view src.item_view to reader")
	for _, test := range []struct {
		target, source string
		want           int
	}{
		{"current_branch", "src", 2},
		{"snapshot_branch", "src{snapshot='admission_snapshot'}", 1},
	} {
		t.Run(test.target, func(t *testing.T) {
			began := time.Now()
			_, err := user.ExecContext(ctx, "data branch create database "+test.target+" from "+test.source)
			require.NoError(t, err)
			t.Logf("DATA BRANCH CREATE DATABASE completed in %s", time.Since(began))
			var rows int
			require.NoError(t, admin.QueryRowContext(ctx, "select count(*) from "+test.target+".items").Scan(&rows))
			require.Equal(t, test.want, rows)
			// Cloning copies data and view definitions, not source-table grants.
			// Admit the restored view's definer to its new backing table.
			exec("grant select on table " + test.target + ".items to reader")
			exec("grant select on view " + test.target + ".item_view to reader")
			var marker string
			require.NoError(t, admin.QueryRowContext(ctx, "select marker from "+test.target+".item_view where id=1").Scan(&marker))
			require.Equal(t, "snapshot", marker)
			require.NoError(t, admin.QueryRowContext(ctx, "select count(*) from "+test.target+".item_view").Scan(&rows))
			require.Equal(t, test.want, rows)
		})
	}
	exec("revoke select on table src.items from reader")
	t.Run("revoked source SELECT", func(t *testing.T) {
		assertDenied(t, "denied_revoked")
	})
}

func BenchmarkDataBranchSourceAuthorizationManyTables(b *testing.B) {
	nativeBranchShortTempDir(b)
	embed.RunBaseClusterTests(b, func(cluster embed.Cluster) {
		writer, err := cluster.GetCNService(0)
		require.NoError(b, err)
		reader, err := cluster.GetCNService(1)
		require.NoError(b, err)
		svc := reader.RawService().(cnservice.Service)
		ctx, cancel := context.WithTimeout(b.Context(), 10*time.Minute)
		defer cancel()
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", writer.GetServiceConfig().CN.Frontend.Port))
		require.NoError(b, err)
		defer db.Close()
		const source = "branch_authorization_benchmark"
		_, err = db.ExecContext(ctx, "create database "+source)
		require.NoError(b, err)
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			_, err := db.ExecContext(cleanup, "drop database "+source)
			assert.NoError(b, err)
		}()
		for table := range 1000 {
			_, err := db.ExecContext(ctx, fmt.Sprintf("create table %s.t%d (id int primary key, v varchar(32))", source, table))
			require.NoError(b, err)
			_, err = db.ExecContext(ctx, fmt.Sprintf("insert into %s.t%d values (1,'source')", source, table))
			require.NoError(b, err)
		}
		b.ResetTimer()
		for iteration := range b.N {
			info := statistic.NewStatsInfo()
			request := statistic.ContextWithStatsInfo(ctx, info)
			began := time.Now()
			err := withNativeBranchStatement(request, reader, svc, source, nil,
				func(compiler *frontend.TxnCompilerContext, _ client.TxnOperator, _ *process.Process) error {
					return frontend.AuthorizeNativeDataBranchSourceForTest(request, compiler, source)
				})
			elapsed := time.Since(began)
			b.StopTimer()
			require.NoError(b, err)
			require.Zero(b, atomic.LoadInt64(&info.PlanStage.BuildPlanStatsDuration))
			b.Logf("1000-table DATA BRANCH source admission iteration=%d completed in %s", iteration+1, elapsed)
			b.StartTimer()
		}
		b.StopTimer()
	})
}

func nativeBranchShortTempDir(t testing.TB) {
	t.Helper()
	// 沿用本地集群 fixture 的短相对路径，避免 macOS Unix socket 路径超限。
	cwd, err := os.Getwd()
	require.NoError(t, err)
	tmp, err := filepath.Rel(cwd, os.TempDir())
	require.NoError(t, err)
	t.Setenv("TMPDIR", tmp)
}

func withNativeBranchStatement(ctx context.Context, cn embed.ServiceOperator,
	svc cnservice.Service, database string, tenant *frontend.TenantInfo,
	run func(*frontend.TxnCompilerContext, client.TxnOperator, *process.Process) error,
) (err error) {
	if tenant == nil {
		tenant = frontend.GetBackgroundTenant()
	}
	ctx = defines.AttachAccount(ctx, tenant.TenantID, tenant.UserID, tenant.DefaultRoleID)
	op, err := svc.GetTxnClient().New(ctx, timestamp.Timestamp{})
	if err != nil {
		return err
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		err = errors.Join(err, op.Rollback(cleanupCtx))
	}()
	storage := svc.GetEngine().(*disttae.Engine)
	if err = storage.New(ctx, op); err != nil {
		return err
	}
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	proc := process.NewTopProcess(ctx, mp, svc.GetTxnClient(), op, nil,
		lockservice.GetLockServiceByServiceID(cn.ServiceID()), nil, nil, nil, nil, nil)
	defer proc.Free()
	proc.Base.SessionInfo.TimeZone = time.Local
	proc.Base.Lim.Size = 64 << 20
	proc.SetStmtProfile(process.NewStmtProfile(uuid.New(), uuid.New()))
	defer proc.SetStmtProfile(nil)
	return frontend.WithNativeBranchCompilerForTest(ctx, cn.ServiceID(), storage,
		op, proc, database, tenant, func(compiler *frontend.TxnCompilerContext) error {
			return run(compiler, op, proc)
		})
}

func TestMain(m *testing.M) {
	code := m.Run()
	if err := embed.CloseBaseClusterTests(); err != nil {
		fmt.Fprintln(os.Stderr, "close branch authorization fixture:", err)
		code = 1
	}
	os.Exit(code)
}
