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

package isolated

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

// This test owns and restarts the whole cluster without the shared SQL fixture.
func TestInstantAddPreservesCloneAfterRestart(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithTestAdmissionContext(t.Context()), embed.WithCNCount(1), embed.WithPreStart(func(service embed.ServiceOperator) {
		if service.ServiceType() == metadata.ServiceType_CN {
			service.Adjust(func(cfg *embed.ServiceConfig) { cfg.CN.Frontend.SkipCheckUser = false })
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	open := func() *sql.DB {
		t.Helper()
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		require.NoError(t, waitSystemBootstrap(ctx, db))
		return db
	}
	db := open()
	exec := func(stmt string) {
		t.Helper()
		_, err := db.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	exec("set global enable_instant_add_column=1")
	exec("create database restart_instant_add")
	// Emulate the high-water mark left by dropping columns without rebuilding.
	rt := moruntime.ServiceRuntime(cn.ServiceID())
	internal, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	require.True(t, ok)
	result, err := internal.(executor.SQLExecutor).Exec(ctx, "create table restart_instant_add.src(a int primary key)",
		executor.Options{}.WithAccountID(0).WithAdjustTableExtraFunc(func(extra *api.SchemaExtra) error {
			extra.NextColSeqnum = 3
			return nil
		}))
	require.NoError(t, err)
	result.Close()
	exec("select mo_ctl('dn','inspect','merge switch off -t restart_instant_add.src')")
	exec("insert into restart_instant_add.src values (1)")
	exec("select mo_ctl('dn','flush','restart_instant_add.src')")
	exec("alter table restart_instant_add.src add b int, algorithm=instant")
	exec("create snapshot restart_instant_snap for table restart_instant_add src")
	exec("insert into restart_instant_add.src values (3,40)")
	exec("create table restart_instant_add.child clone restart_instant_add.src {snapshot='restart_instant_snap'}")
	exec("set global enable_instant_add_column=0")
	exec("select mo_ctl('dn','flush','restart_instant_add.src')")
	require.NoError(t, db.Close())
	require.NoError(t, cluster.Stop())
	require.NoError(t, cluster.Start())
	db = open()
	var enabled int
	require.NoError(t, db.QueryRowContext(ctx, "select @@global.enable_instant_add_column").Scan(&enabled))
	require.Zero(t, enabled)
	var total, nonNull int
	require.NoError(t, db.QueryRowContext(ctx, "select count(*),count(b) from restart_instant_add.child").Scan(&total, &nonNull))
	require.Equal(t, 1, total)
	require.Zero(t, nonNull)

	const objectQuery = "select count(distinct object_name),min(object_name),max(object_name) from metadata_scan('restart_instant_add.src','a') m"
	var first, last string
	require.NoError(t, db.QueryRowContext(ctx, objectQuery).Scan(&total, &first, &last))
	require.Equal(t, 2, total)
	exec(fmt.Sprintf("select mo_ctl('dn','inspect','merge trigger -t restart_instant_add.src --kind objects --objects %s,%s')", first, last))
	require.Eventually(t, func() bool {
		var count int
		var merged, end string
		err := db.QueryRowContext(ctx, objectQuery).Scan(&count, &merged, &end)
		return err == nil && count == 1 && merged != first && merged != last
	}, 45*time.Second, 100*time.Millisecond, "merge must install a new live object")
	require.NoError(t, db.QueryRowContext(ctx, "select count(*),count(b) from restart_instant_add.src").Scan(&total, &nonNull))
	require.Equal(t, 2, total)
	require.Equal(t, 1, nonNull)
	var historical sql.NullInt64
	require.NoError(t, db.QueryRowContext(ctx, "select b from restart_instant_add.src where a=1").Scan(&historical))
	require.False(t, historical.Valid)
	require.NoError(t, db.QueryRowContext(ctx, "select count(*),count(b) from restart_instant_add.child").Scan(&total, &nonNull))
	require.Equal(t, 1, total)
	require.Zero(t, nonNull)

	exec("set global enable_instant_add_column=1")
	exec("alter table restart_instant_add.child add c int, algorithm=instant")
	var seq uint32
	require.NoError(t, db.QueryRowContext(ctx,
		"select attr_seqnum from mo_catalog.mo_columns where att_database='restart_instant_add' and att_relname='child' and attname='c'").Scan(&seq))
	require.Equal(t, uint32(4), seq)
	exec("insert into restart_instant_add.child values (2,20,30)")
	require.NoError(t, db.QueryRowContext(ctx, "select count(*),count(c) from restart_instant_add.child").Scan(&total, &nonNull))
	require.Equal(t, 2, total)
	require.Equal(t, 1, nonNull)
	require.NoError(t, db.QueryRowContext(ctx, "select count(*) from restart_instant_add.src").Scan(&total))
	require.Equal(t, 2, total)
	var b int
	require.NoError(t, db.QueryRowContext(ctx, "select b from restart_instant_add.src where a=3").Scan(&b))
	require.Equal(t, 40, b)
}
