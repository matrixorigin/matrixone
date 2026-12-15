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
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

func TestDatabaseRoutineSnapshotAcrossCatalogGC(t *testing.T) {
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	dataPath := t.TempDir()
	c, err := NewCluster(WithTesting(), WithTestAdmissionContext(t.Context()), WithCNCount(1), func(c *cluster) {
		c.options.dataPath = dataPath
	}, WithPreStart(func(svc ServiceOperator) {
		adjustBasicClusterService(svc)
		if svc.ServiceType() == metadata.ServiceType_TN {
			svc.Adjust(func(cfg *ServiceConfig) {
				tn := cfg.TN_please_use_getTNServiceConfig
				if tn == nil {
					tn = cfg.TNCompatible
				}
				tn.GCCfg.CatalogGCInterval.Duration = time.Second
				tn.GCCfg.ScanGCInterval.Duration = 2 * time.Second
				tn.GCCfg.GCTTL.Duration = time.Millisecond
				tn.GCCfg.GCInMemoryTTL.Duration = time.Millisecond
				tn.Ckp.IncrementalInterval.Duration = 2 * time.Second
			})
		}
	}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	require.NoError(t, c.Start())
	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	admin := recoverySQLClient(t, cn)
	defer admin.Close()
	sysExec, sysQuery := branchClearSQL(t, admin)
	sysExec("create account routine_gc admin_name 'admin' identified by '111'")
	sysExec("create database routine_gc_probe")
	tenant := recoverySQLClientWithUser(t, cn, "routine_gc#admin")
	defer tenant.Close()
	exec, query := branchClearSQL(t, tenant)
	exec("create database routines collate utf8mb4_bin")
	exec("create table routines.t(id int primary key)")
	exec("insert into routines.t values (1)")
	exec("create procedure routines.p() 'begin select id from routines.t; end'")
	exec("create function routines.f() returns int language sql as 'select id from routines.t limit 1'")

	account := sysQuery("select account_id from mo_catalog.mo_account where account_name = 'routine_gc'", 1)[0][0]
	tableObjects := func(table, column string) [][]string {
		return query(fmt.Sprintf("select object_name from metadata_scan('mo_catalog.%s','%s') m", table, column), 1)
	}
	tables := []struct{ name, column string }{
		{"mo_stored_procedure", "proc_id"},
		{"mo_user_defined_function", "function_id"},
		{"mo_function_revisions", "function_id"},
		{"mo_database_defaults", "database_id"},
	}
	flush := func(table string) {
		sysExec(fmt.Sprintf("select mo_ctl('dn','flush','mo_catalog.%s.%s')", table, account))
	}
	var objects []string
	for _, table := range tables {
		flush(table.name)
		rows := tableObjects(table.name, table.column)
		require.NotEmpty(t, rows, table.name)
		for _, row := range rows {
			objects = append(objects, row[0])
		}
	}
	exec("create snapshot routines_past for database routines")
	exec("drop procedure routines.p")
	exec("drop function routines.f()")
	exec("create procedure routines.p_after() 'begin select 99; end'")
	exec("create function routines.f_after() returns int language sql as 'select 99'")
	exec("alter database routines collate utf8mb4_general_ci")
	exec("update routines.t set id = 2")

	// Retire the snapshot's files through compaction. Keep only the
	// DATABASE snapshot active so an account snapshot cannot mask bad GC.
	for _, table := range tables {
		flush(table.name)
		ids := query("select reldatabase_id, rel_id from mo_catalog.mo_tables where reldatabase = 'mo_catalog' and relname = '"+table.name+"' and account_id = "+account, 2)
		require.Len(t, ids, 1, table.name)
		sysExec(fmt.Sprintf("select mo_ctl('dn','inspect','merge trigger -t %s.%s --kind l0 --l0-oneshot')", ids[0][0], ids[0][1]))
	}
	require.Eventually(t, func() bool {
		for _, table := range tables {
			for _, row := range tableObjects(table.name, table.column) {
				if slices.Contains(objects, row[0]) {
					return false
				}
			}
		}
		return true
	}, 45*time.Second, 200*time.Millisecond, "catalog compaction must retire the original objects")
	require.Equal(t, [][]string{{"2"}}, query("select id from routines.t", 1))
	gcCtx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	assertDiskGCReclaimsProbe(t, gcCtx, admin, c, branchRestartScenario{
		database: "routine_gc_probe", reclaimProbeTable: "before_snapshot_drop",
	})
	sharedRoot := filepath.Join(dataPath, "s3")
	for _, object := range objects {
		require.FileExists(t, filepath.Join(sharedRoot, object))
	}

	exec("restore database routines{snapshot='routines_past'}")
	require.Equal(t, [][]string{{"1"}}, query("select id from routines.t", 1))
	require.Equal(t, [][]string{{"1"}}, query("call routines.p()", 1))
	conn, err := tenant.Conn(t.Context())
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(t.Context(), "use routines")
	require.NoError(t, err)
	var restored int
	require.NoError(t, conn.QueryRowContext(t.Context(), "select f()").Scan(&restored))
	require.Equal(t, 1, restored)
	var collation string
	require.NoError(t, conn.QueryRowContext(t.Context(), "select @@collation_database").Scan(&collation))
	require.Equal(t, "utf8mb4_bin", collation)

	exec("drop snapshot routines_past")
	releaseCtx, cancelRelease := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelRelease()
	assertDiskGCReclaimsProbe(t, releaseCtx, admin, c, branchRestartScenario{
		database: "routine_gc_probe", reclaimProbeTable: "after_snapshot_drop",
	}, objects...)
}
