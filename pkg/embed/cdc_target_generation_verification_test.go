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
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	productionmysql "github.com/matrixorigin/mysql"
	"github.com/stretchr/testify/require"
)

// Each suite owns one cluster. Passive checks run first; the active CDC
// scenario runs last so fixture reuse never relies on asynchronous DROP CDC.
func TestCDCTargetGenerationContractsOnMO(t *testing.T) {
	runCDCGenerationContracts(t, 1, "TestCDCTargetGenerationVerificationOnMO", testCDCTargetGenerationVerificationOnMO,
		"TestCDCGenerationReplacementOnMO", testCDCGenerationReplacementOnMO)
}

func TestCDCSourceGenerationGuardAcrossCN(t *testing.T) {
	runCDCGenerationContract(t, 2, func(cluster Cluster) {
		if !t.Run("TestCDCTenantCatalogGuardBlocksOtherCNDrop", func(t *testing.T) { testCDCTenantCatalogGuardBlocksOtherCNDrop(t, cluster) }) {
			return
		}
		if !t.Run("TestCDCControlConcurrentClaims", func(t *testing.T) { testCDCControlConcurrentClaims(t, cluster) }) {
			return
		}
		t.Run("TestCDCFirstAckHoldsSourceGenerationAcrossCN", func(t *testing.T) { testCDCFirstAckHoldsSourceGenerationAcrossCN(t, cluster) })
	})
}

func runCDCGenerationContracts(t *testing.T, cnCount int, passiveName string, passive func(*testing.T, Cluster), activeName string, active func(*testing.T, Cluster)) {
	t.Helper()
	runCDCGenerationContract(t, cnCount, func(cluster Cluster) {
		if !t.Run(passiveName, func(t *testing.T) { passive(t, cluster) }) {
			return
		}
		t.Run(activeName, func(t *testing.T) { active(t, cluster) })
	})
}

func runCDCGenerationContract(t *testing.T, cnCount int, fn func(Cluster)) {
	t.Helper()
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	state := &singleCNClusterState
	if cnCount == 2 {
		state = &basicClusterState
	}
	// Register first so SharedTestCluster's failure cleanup runs before this
	// final close/reset. Its existing owner retains incomplete cleanup.
	t.Cleanup(func() {
		require.NoError(t, state.CloseIfActive())
	})
	state.Run(t, func() (Cluster, error) {
		return startBasicCluster(cnCount, basicClusterSetupTracer(t, cnCount))
	}, func(cluster Cluster) {
		for i := 0; i < cnCount; i++ {
			cn, err := cluster.GetCNService(i)
			require.NoError(t, err)
			require.Equal(t, time.Second, cn.GetServiceConfig().CN.TaskRunner.FetchInterval.Duration)
		}
		fn(cluster)
	})
}

// runCDCSharedSingleCNContract runs a CDC check that creates no CDC task and
// changes no configuration on the shared single-CN fixture. That fixture is
// started by the same startBasicCluster(1) a dedicated contract cluster uses;
// the precondition below is the one runCDCGenerationContract asserts.
func runCDCSharedSingleCNContract(t *testing.T, fn func(Cluster)) {
	t.Helper()
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		require.Equal(t, time.Second, cn.GetServiceConfig().CN.TaskRunner.FetchInterval.Duration)
		fn(cluster)
	})
}

func TestCDCGenerationContractFetchConfiguration(t *testing.T) {
	for _, kind := range []metadata.ServiceType{metadata.ServiceType_CN, metadata.ServiceType_TN} {
		t.Run(kind.String(), func(t *testing.T) {
			service := &operator{serviceType: kind}
			service.cfg.CN.TaskRunner.FetchInterval.Duration = 17 * time.Second
			service.cfg.CN.TaskRunner.FetchTimeout.Duration = 13 * time.Second
			service.cfg.CN.TaskRunner.HeartbeatInterval.Duration = 5 * time.Second
			service.cfg.CN.TaskRunner.HeartbeatTimeout.Duration = 30 * time.Second
			service.cfg.CN.TaskRunner.Parallelism = 2
			service.cfg.CN.TaskRunner.MaxWaitTasks = 50
			service.cfg.CN.ISCP.SyncTaskInterval.Duration = 17 * time.Millisecond
			service.cfg.CN.ISCP.IndexFlushWatermarkInterval.Duration = 23 * time.Millisecond
			expected := service.cfg.CN.TaskRunner
			expectedISCP := service.cfg.CN.ISCP
			if kind == metadata.ServiceType_CN {
				expected.FetchInterval.Duration = time.Second
			}
			adjustTestingClusterTiming(service)
			require.Equal(t, expected, service.GetServiceConfig().CN.TaskRunner)
			require.Equal(t, expectedISCP, service.GetServiceConfig().CN.ISCP)
		})
	}
}

func testCDCTargetGenerationVerificationOnMO(t *testing.T, cluster Cluster) {
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	port := cn.GetServiceConfig().CN.Frontend.Port
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
	require.NoError(t, err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS cdc_generation_verify")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "CREATE DATABASE cdc_generation_verify")
	require.NoError(t, err)
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		if _, cleanupErr := conn.ExecContext(cleanupCtx, "DROP DATABASE IF EXISTS cdc_generation_verify"); cleanupErr != nil {
			t.Errorf("drop CDC target verification database: %v", cleanupErr)
		}
	}()
	_, err = conn.ExecContext(ctx, "CREATE TABLE cdc_generation_verify.good (id INT PRIMARY KEY, v VARCHAR(20) COLLATE utf8mb4_bin, UNIQUE KEY uk_v(v))")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "CREATE TABLE cdc_generation_verify.bad (id INT PRIMARY KEY, v VARCHAR(20) COLLATE utf8mb4_general_ci, UNIQUE KEY uk_v(v))")
	require.NoError(t, err)

	source := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "v", Typ: plan.Type{Id: int32(types.T_varchar), Width: 20, Charset: uint32(types.CharsetUTF8MB4Bin)}},
		},
		Pkey:    &plan.PrimaryKeyDef{Names: []string{"id"}},
		Indexes: []*plan.IndexDef{{IndexName: "uk_v", Parts: []string{"v"}, Unique: true}},
	}
	sink := cdc.UriInfo{SinkTyp: cdc.CDCSinkType_MO, User: "dump", Password: "111", Ip: "127.0.0.1", Port: int(port)}
	fence := cdc.NewOwnerFenceForGeneration(time.UnixMicro(1), func(context.Context) error { return nil })
	good := &cdc.DbTableInfo{SinkDbName: "cdc_generation_verify", SinkTblName: "good", SourceTblId: 42}
	require.NoError(t, cdc.VerifyOwnedTarget(ctx, sink, 0, "verify", good, source, fence, cdc.CDCDefaultSendSqlTimeout))
	bad := &cdc.DbTableInfo{SinkDbName: "cdc_generation_verify", SinkTblName: "bad", SourceTblId: 42}
	require.ErrorContains(t, cdc.VerifyOwnedTarget(ctx, sink, 0, "verify", bad, source, fence, cdc.CDCDefaultSendSqlTimeout), "collation differs")
	for _, tc := range []struct {
		name, ddl string
		typ       plan.Type
		wantError bool
	}{
		{"year_type", "YEAR", plan.Type{Id: int32(types.T_year), Width: 4}, false},
		{"float_width_only", "FLOAT(5)", plan.Type{Id: int32(types.T_float32), Width: 5, Scale: -1}, false},
		{"double_width_only", "DOUBLE(6)", plan.Type{Id: int32(types.T_float64), Width: 6, Scale: -1}, false},
		{"float_scale", "FLOAT(5,2)", plan.Type{Id: int32(types.T_float32), Width: 5, Scale: 2}, false},
		{"double_scale", "DOUBLE(6,5)", plan.Type{Id: int32(types.T_float64), Width: 6, Scale: 5}, false},
		{"wrong_float_scale", "FLOAT(5,3)", plan.Type{Id: int32(types.T_float32), Width: 5, Scale: 2}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, createErr := conn.ExecContext(ctx, fmt.Sprintf(
				"CREATE TABLE cdc_generation_verify.%s (id INT PRIMARY KEY, v %s)", tc.name, tc.ddl))
			require.NoError(t, createErr)
			typedSource := &plan.TableDef{Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "v", Typ: tc.typ},
			}, Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}}
			info := &cdc.DbTableInfo{SinkDbName: "cdc_generation_verify", SinkTblName: tc.name, SourceTblId: 42}
			verifyErr := cdc.VerifyOwnedTarget(ctx, sink, 0, "verify", info,
				typedSource, fence, cdc.CDCDefaultSendSqlTimeout)
			if tc.wantError {
				require.ErrorContains(t, verifyErr, "column 2 differs")
			} else {
				require.NoError(t, verifyErr)
			}
		})
	}
}

func testCDCTenantCatalogGuardBlocksOtherCNDrop(t *testing.T, cluster Cluster) {
	ports := make([]int, 2)
	for i := range ports {
		cn, err := cluster.GetCNService(i)
		require.NoError(t, err)
		ports[i] = int(cn.GetServiceConfig().CN.Frontend.Port)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	root, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", ports[0]))
	require.NoError(t, err)
	defer root.Close()
	require.NoError(t, execSQL(ctx, root, "CREATE ACCOUNT cdc_guard_probe ADMIN_NAME 'admin' IDENTIFIED BY '111'"))
	defer func() {
		// Account removal performs many catalog operations. Give it its own
		// budget matching setup, including headroom for race-runner WAL stalls.
		// Keep failures visible and verify removal before reusing the fixture.
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cleanupCancel()
		started := time.Now()
		_, cleanupErr := root.ExecContext(cleanupCtx, "DROP ACCOUNT IF EXISTS cdc_guard_probe")
		t.Logf("CDC catalog guard account cleanup: elapsed=%s error=%v", time.Since(started), cleanupErr)
		if cleanupErr != nil {
			t.Errorf("drop CDC catalog guard account: %v", cleanupErr)
			return
		}
		var remaining int
		require.NoError(t, root.QueryRowContext(cleanupCtx,
			"SELECT COUNT(*) FROM mo_catalog.mo_account WHERE account_name = 'cdc_guard_probe'").Scan(&remaining))
		require.Zero(t, remaining, "CDC catalog guard account must be removed before fixture reuse")
	}()
	connect := func(port int) *sql.DB {
		db, openErr := sql.Open("mysql", fmt.Sprintf("cdc_guard_probe#admin:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, openErr)
		return db
	}
	first, second := connect(ports[0]), connect(ports[1])
	defer first.Close()
	defer second.Close()
	require.NoError(t, execSQL(ctx, first, "CREATE DATABASE cdc_guard_db"))
	require.NoError(t, execSQL(ctx, first, "CREATE TABLE cdc_guard_db.t (id INT PRIMARY KEY)"))
	require.NoError(t, execSQL(ctx, first, "CREATE DATABASE cdc_guard_other"))
	require.NoError(t, execSQL(ctx, first, "CREATE ROLE cdc_guard_writer"))
	require.NoError(t, execSQL(ctx, first, "CREATE USER cdc_guard_writer_user IDENTIFIED BY '111' DEFAULT ROLE cdc_guard_writer"))
	require.NoError(t, execSQL(ctx, first, "GRANT CONNECT ON ACCOUNT * TO cdc_guard_writer"))
	require.NoError(t, execSQL(ctx, first, "GRANT INSERT ON TABLE cdc_guard_db.t TO cdc_guard_writer"))
	require.NoError(t, execSQL(ctx, first, "GRANT cdc_guard_writer TO cdc_guard_writer_user"))
	writer, err := sql.Open("mysql", fmt.Sprintf("cdc_guard_probe#cdc_guard_writer_user#cdc_guard_writer:111@tcp(127.0.0.1:%d)/", ports[0]))
	require.NoError(t, err)
	defer writer.Close()
	writerTx, err := writer.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = writerTx.ExecContext(ctx, "CALL mo_cdc_target_guard_capability()")
	require.NoError(t, err)
	var writerID uint64
	require.NoError(t, writerTx.QueryRowContext(ctx, "CALL mo_cdc_target_identity('cdc_guard_db', 't')").Scan(&writerID))
	require.NotZero(t, writerID)
	require.NoError(t, writerTx.Rollback())
	require.NoError(t, execSQL(ctx, first, "CREATE ROLE cdc_guard_other_role"))
	require.NoError(t, execSQL(ctx, first, "CREATE USER cdc_guard_other_user IDENTIFIED BY '111' DEFAULT ROLE cdc_guard_other_role"))
	require.NoError(t, execSQL(ctx, first, "GRANT CONNECT ON ACCOUNT * TO cdc_guard_other_role"))
	require.NoError(t, execSQL(ctx, first, "GRANT CREATE VIEW ON DATABASE cdc_guard_other TO cdc_guard_other_role"))
	require.NoError(t, execSQL(ctx, first, "GRANT cdc_guard_other_role TO cdc_guard_other_user"))
	other, err := sql.Open("mysql", fmt.Sprintf("cdc_guard_probe#cdc_guard_other_user#cdc_guard_other_role:111@tcp(127.0.0.1:%d)/", ports[0]))
	require.NoError(t, err)
	defer other.Close()
	otherTx, err := other.BeginTx(ctx, nil)
	require.NoError(t, err)
	var otherID uint64
	err = otherTx.QueryRowContext(ctx, "CALL mo_cdc_target_identity('cdc_guard_db', 't')").Scan(&otherID)
	require.ErrorContains(t, err, "do not have privilege")
	require.NoError(t, otherTx.Rollback())
	var autocommitID uint64
	err = first.QueryRowContext(ctx, "CALL mo_cdc_target_identity('cdc_guard_db', 't')").Scan(&autocommitID)
	require.ErrorContains(t, err, "requires an explicit transaction")
	_, err = first.ExecContext(ctx, "CALL mo_cdc_target_guard_capability()")
	require.ErrorContains(t, err, "requires an explicit transaction")
	tx, err := first.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	var tableID uint64
	err = tx.QueryRowContext(ctx, "CALL mo_cdc_target_identity('cdc_guard_db', 't')").Scan(&tableID)
	require.NoError(t, err)
	require.NotZero(t, tableID)
	ddlConn, err := second.Conn(ctx)
	require.NoError(t, err)
	defer ddlConn.Close()
	_, err = ddlConn.ExecContext(ctx, "SET lock_wait_timeout = 1")
	require.NoError(t, err)
	dropDone := make(chan error, 1)
	go func() { _, dropErr := ddlConn.ExecContext(ctx, "DROP TABLE cdc_guard_db.t"); dropDone <- dropErr }()
	select {
	case dropErr := <-dropDone:
		var sqlErr *mysql.MySQLError
		require.ErrorAs(t, dropErr, &sqlErr)
		require.Equal(t, uint16(1205), sqlErr.Number)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, tx.Rollback())
	_, err = ddlConn.ExecContext(ctx, "DROP TABLE cdc_guard_db.t")
	require.NoError(t, err)
}

// TestCDCGenerationSignatureCallAuthority pins the least-privilege gate of the
// guarded generation-signature call: it requires exactly the per-table
// INSERT privilege over the protected target schema that the identity guard
// requires, inside an explicit transaction of the owning tenant, and never
// falls through to generic CALL database privileges.
// TestCDCLegacyWireSignalAndRoleEvidence verifies on a real frontend the
// exact wire signal the legacy fallback keys on, and the older scoped
// catalog channel at the ACTUAL least-privilege CDC sink role (CONNECT +
// target INSERT only). (1) Calling a routine the guarded dispatcher does
// not know surfaces the doInterpretCall empty stored-procedure lookup as
// the raw MySQL ER_CANT_FIND_UDF "function ... doesn't exist" - the same
// code path a pre-signature frontend takes for
// mo_cdc_target_generation_signature, which the pinned pre-signature main
// lacks by source inspection. (2) The bound mo_columns.attr_has_generated
// channel must be readable at the writer role and report the definitive
// ordinary state for an all-ordinary target; any denial is recorded as the
// exact legacy-route permission blocker for root.
func TestCDCLegacyWireSignalAndRoleEvidence(t *testing.T) {
	// Probes its own account only and creates no CDC task.
	runCDCSharedSingleCNContract(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := int(cn.GetServiceConfig().CN.Frontend.Port)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		root, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer root.Close()
		require.NoError(t, execSQL(ctx, root, "CREATE ACCOUNT cdc_legacy_probe ADMIN_NAME 'admin' IDENTIFIED BY '111'"))
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cleanupCancel()
			_, cleanupErr := root.ExecContext(cleanupCtx, "DROP ACCOUNT IF EXISTS cdc_legacy_probe")
			if cleanupErr != nil {
				t.Errorf("drop CDC legacy probe account: %v", cleanupErr)
				return
			}
			var remaining int
			require.NoError(t, root.QueryRowContext(cleanupCtx,
				"SELECT COUNT(*) FROM mo_catalog.mo_account WHERE account_name = 'cdc_legacy_probe'").Scan(&remaining))
			require.Zero(t, remaining, "CDC legacy probe account must be removed before fixture reuse")
		}()
		admin, err := sql.Open("mysql", fmt.Sprintf("cdc_legacy_probe#admin:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer admin.Close()
		require.NoError(t, execSQL(ctx, admin, "CREATE DATABASE cdc_legacy_db"))
		require.NoError(t, execSQL(ctx, admin, "CREATE TABLE cdc_legacy_db.t (id INT PRIMARY KEY, note VARCHAR(32))"))
		require.NoError(t, execSQL(ctx, admin, "CREATE ROLE cdc_legacy_writer"))
		require.NoError(t, execSQL(ctx, admin, "CREATE USER cdc_legacy_writer_user IDENTIFIED BY '111' DEFAULT ROLE cdc_legacy_writer"))
		require.NoError(t, execSQL(ctx, admin, "GRANT CONNECT ON ACCOUNT * TO cdc_legacy_writer"))
		require.NoError(t, execSQL(ctx, admin, "GRANT INSERT ON TABLE cdc_legacy_db.t TO cdc_legacy_writer"))
		require.NoError(t, execSQL(ctx, admin, "GRANT cdc_legacy_writer TO cdc_legacy_writer_user"))
		writer, err := sql.Open("mysql", fmt.Sprintf("cdc_legacy_probe#cdc_legacy_writer_user#cdc_legacy_writer:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer writer.Close()

		// (1a) The raw empty-lookup wire signal at an authorized caller:
		// the doInterpretCall empty stored-procedure lookup surfaces as
		// MySQL ER_CANT_FIND_UDF "function ... doesn't exist" - the same
		// code path a pre-signature frontend takes for
		// mo_cdc_target_generation_signature, which the pinned
		// pre-signature main lacks by source inspection. The account admin
		// selects the probe database first, mirroring the sink's own USE.
		require.NoError(t, execSQL(ctx, admin, "USE cdc_legacy_db"))
		adminTx, err := admin.BeginTx(ctx, nil)
		require.NoError(t, err)
		err = func() error {
			probeRows, queryErr := adminTx.QueryContext(ctx, "CALL mo_cdc_target_generation_signature_probe_missing('cdc_legacy_db', 't')")
			if probeRows != nil {
				defer func() { _ = probeRows.Close() }()
				for probeRows.Next() {
				}
				_ = probeRows.Err()
			}
			return queryErr
		}()
		require.Error(t, err, "the empty stored-procedure lookup must fail")
		var wire *mysql.MySQLError
		if !errors.As(err, &wire) {
			t.Fatalf("raw legacy wire signal must be a MySQL protocol error, got %T: %v", err, err)
		}
		require.EqualValues(t, moerr.ER_CANT_FIND_UDF, wire.Number,
			"raw numbered legacy wire signal: %d %q", wire.Number, wire.Message)
		require.Contains(t, wire.Message, "doesn't exist", "raw legacy wire message: %q", wire.Message)
		t.Logf("RAW_LEGACY_WIRE_SIGNAL_ADMIN: code=%d message=%q", wire.Number, wire.Message)
		require.NoError(t, adminTx.Rollback())

		// (1b) At the ACTUAL least-privilege sink role the same unknown CALL
		// is stopped by the execute-privilege gate before the lookup runs.
		// This is the recorded role boundary: the missing-routine wire
		// signal is not observable at the CDC sink role, so an older target
		// is indistinguishable from a genuine denial there and the legacy
		// fallback fails closed instead of guessing.
		probeTx, err := writer.BeginTx(ctx, nil)
		require.NoError(t, err)
		err = func() error {
			probeRows, queryErr := probeTx.QueryContext(ctx, "CALL mo_cdc_target_generation_signature_probe_missing('cdc_legacy_db', 't')")
			if probeRows != nil {
				defer func() { _ = probeRows.Close() }()
				for probeRows.Next() {
				}
				_ = probeRows.Err()
			}
			return queryErr
		}()
		require.Error(t, err, "the unknown CALL must not succeed at the sink role")
		t.Logf("LEGACY_WIRE_SIGNAL_AT_SINK_ROLE: %v", err)
		require.ErrorContains(t, err, "privilege",
			"the sink-role observation must stay the recorded privilege boundary, not a lookup signal")
		require.NoError(t, probeTx.Rollback())

		// (2) The older scoped catalog channel at the actual sink role. The
		// live guarded identity read binds the physical table first, then
		// the bound attr_has_generated read reports the definitive state.
		scopeTx, err := writer.BeginTx(ctx, nil)
		require.NoError(t, err)
		var tableID uint64
		require.NoError(t, scopeTx.QueryRowContext(ctx,
			"CALL mo_cdc_target_identity('cdc_legacy_db', 't')").Scan(&tableID))
		require.NotZero(t, tableID, "the live guarded identity must report the physical table ID at the sink role")
		rows, err := scopeTx.QueryContext(ctx,
			"SELECT attname, attr_has_generated FROM mo_catalog.mo_columns WHERE att_database = 'cdc_legacy_db' AND att_relname = 't' AND att_relname_id = ? AND att_is_hidden = false ORDER BY attnum",
			tableID)
		if err != nil {
			// The observed live boundary: the least-privilege sink role cannot
			// read the bound catalog channel at all, so the legacy route can
			// never positively prove ordinary at this role contract. This is
			// the recorded product/permission blocker for root: enabling it
			// would require a new privilege (SELECT on the bound
			// mo_catalog.mo_columns projection) or a server feature outside
			// this PR. The expectation stays exact and fails closed.
			require.ErrorContains(t, err, "privilege",
				"the channel denial at the sink role is the recorded boundary")
			t.Logf("LEGACY_ROLE_BLOCKER: the least-privilege sink role cannot read the bound catalog channel (attr_has_generated) for its own target: %v; the legacy fallback fails closed for lack of a privilege outside the current CDC role contract", err)
			require.NoError(t, scopeTx.Rollback())
			return
		}
		defer func() { _ = rows.Close() }()
		count := 0
		for rows.Next() {
			var name string
			var hasGenerated sql.NullInt64
			require.NoError(t, rows.Scan(&name, &hasGenerated))
			t.Logf("LEGACY_ROLE_ROW: name=%q attr_has_generated=%v", name, hasGenerated)
			require.True(t, hasGenerated.Valid, "the definitive generation state must not be NULL")
			require.Zero(t, hasGenerated.Int64, "the ordinary fixture columns must report the definitive ordinary state")
			count++
		}
		require.NoError(t, rows.Err())
		require.Equal(t, 2, count, "both visible columns must report through the bound channel")
		t.Logf("LEGACY_ROLE_EVIDENCE: identity=%d rows=%d definitive-ordinary at CONNECT+INSERT role", tableID, count)
		require.NoError(t, scopeTx.Rollback())
	})
}

func TestCDCGenerationSignatureCallAuthority(t *testing.T) {
	// Probes its own account only and creates no CDC task.
	runCDCSharedSingleCNContract(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := int(cn.GetServiceConfig().CN.Frontend.Port)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		root, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer root.Close()
		require.NoError(t, execSQL(ctx, root, "CREATE ACCOUNT cdc_auth_probe ADMIN_NAME 'admin' IDENTIFIED BY '111'"))
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cleanupCancel()
			_, cleanupErr := root.ExecContext(cleanupCtx, "DROP ACCOUNT IF EXISTS cdc_auth_probe")
			if cleanupErr != nil {
				t.Errorf("drop CDC authority probe account: %v", cleanupErr)
				return
			}
			var remaining int
			require.NoError(t, root.QueryRowContext(cleanupCtx,
				"SELECT COUNT(*) FROM mo_catalog.mo_account WHERE account_name = 'cdc_auth_probe'").Scan(&remaining))
			require.Zero(t, remaining, "CDC authority probe account must be removed before fixture reuse")
		}()
		admin, err := sql.Open("mysql", fmt.Sprintf("cdc_auth_probe#admin:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer admin.Close()
		require.NoError(t, execSQL(ctx, admin, "CREATE DATABASE cdc_auth_db"))
		require.NoError(t, execSQL(ctx, admin, "CREATE TABLE cdc_auth_db.t (id INT PRIMARY KEY, note VARCHAR(32), abmo_alias_note VARCHAR(32), UNIQUE KEY uk_note(note), UNIQUE KEY uk_alias_note(abmo_alias_note))"))
		require.NoError(t, execSQL(ctx, admin, "CREATE TABLE cdc_auth_db.other (id INT PRIMARY KEY)"))
		require.NoError(t, execSQL(ctx, admin, "CREATE ROLE cdc_auth_writer"))
		require.NoError(t, execSQL(ctx, admin, "CREATE USER cdc_auth_writer_user IDENTIFIED BY '111' DEFAULT ROLE cdc_auth_writer"))
		require.NoError(t, execSQL(ctx, admin, "GRANT CONNECT ON ACCOUNT * TO cdc_auth_writer"))
		require.NoError(t, execSQL(ctx, admin, "GRANT INSERT ON TABLE cdc_auth_db.t TO cdc_auth_writer"))
		require.NoError(t, execSQL(ctx, admin, "GRANT cdc_auth_writer TO cdc_auth_writer_user"))
		writer, err := sql.Open("mysql", fmt.Sprintf("cdc_auth_probe#cdc_auth_writer_user#cdc_auth_writer:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer writer.Close()

		// 1) Least privilege allow: CONNECT + target INSERT only, inside an
		// explicit transaction, reads the guarded signature and nothing else.
		writerTx, err := writer.BeginTx(ctx, nil)
		require.NoError(t, err)
		rows, err := writerTx.QueryContext(ctx, "CALL mo_cdc_target_generation_signature('cdc_auth_db', 't')")
		require.NoError(t, err)
		defer func() { _ = rows.Close() }()
		count := 0
		for rows.Next() {
			var ordinal, notNull, digest int64
			var name, class string
			require.NoError(t, rows.Scan(&ordinal, &name, &class, &notNull, &digest))
			require.Equal(t, int64(count), ordinal, "visible ordinals must be contiguous")
			// Both fixture columns are ordinary writable slots; an INSERT-only
			// role must never receive any bound expression data here.
			require.Equal(t, "O", class)
			count++
		}
		require.NoError(t, rows.Err())
		require.Equal(t, 3, count, "all visible columns must report")
		require.NoError(t, rows.Close())
		// The same guarded DML transaction must also be able to read the
		// admitted key contract at the actual INSERT-only sink role.
		keyRows, err := writerTx.QueryContext(ctx, "SHOW INDEX FROM cdc_auth_db.t")
		require.NoError(t, err)
		defer func() { _ = keyRows.Close() }()
		headers, err := keyRows.Columns()
		require.NoError(t, err)
		fields := make(map[string]int, len(headers))
		values := make([]sql.NullString, len(headers))
		dest := make([]any, len(values))
		for i, h := range headers {
			fields[strings.ToLower(h)] = i
			dest[i] = &values[i]
		}
		for _, field := range []string{"key_name", "non_unique", "seq_in_index", "column_name", "sub_part"} {
			_, ok := fields[field]
			require.True(t, ok, "SHOW INDEX must report %s", field)
		}
		keys := make(map[string]string)
		for keyRows.Next() {
			require.NoError(t, keyRows.Scan(dest...))
			require.Equal(t, sql.NullString{String: "0", Valid: true}, values[fields["non_unique"]])
			require.Equal(t, sql.NullString{String: "1", Valid: true}, values[fields["seq_in_index"]])
			require.False(t, values[fields["sub_part"]].Valid)
			name, column := values[fields["key_name"]], values[fields["column_name"]]
			require.True(t, name.Valid)
			require.True(t, column.Valid)
			_, duplicate := keys[name.String]
			require.False(t, duplicate)
			keys[name.String] = column.String
		}
		require.NoError(t, keyRows.Err())
		require.NoError(t, keyRows.Close())
		require.Equal(t, map[string]string{"PRIMARY": "id", "uk_note": "note", "uk_alias_note": "abmo_alias_note"}, keys)
		require.NoError(t, writerTx.Rollback())

		// 2) Autocommit without an explicit transaction is denied, while the
		// same role in the same session is allowed under a transaction.
		_, err = writer.ExecContext(ctx, "CALL mo_cdc_target_generation_signature('cdc_auth_db', 't')")
		require.Error(t, err, "autocommit must not reach the guarded metadata")

		// 3) A table without the INSERT grant is denied for this role.
		denyTx, err := writer.BeginTx(ctx, nil)
		require.NoError(t, err)
		var denyScratch int64
		err = denyTx.QueryRowContext(ctx, "CALL mo_cdc_target_generation_signature('cdc_auth_db', 'other')").Scan(&denyScratch)
		require.Error(t, err)
		require.Contains(t, err.Error(), "do not have privilege")
		require.NoError(t, denyTx.Rollback())

		// 4) An independent role in the same account without the target
		// INSERT grant is denied even for the granted-schema table.
		require.NoError(t, execSQL(ctx, admin, "CREATE ROLE cdc_auth_other_role"))
		require.NoError(t, execSQL(ctx, admin, "CREATE USER cdc_auth_other_user IDENTIFIED BY '111' DEFAULT ROLE cdc_auth_other_role"))
		require.NoError(t, execSQL(ctx, admin, "GRANT CONNECT ON ACCOUNT * TO cdc_auth_other_role"))
		require.NoError(t, execSQL(ctx, admin, "GRANT CREATE VIEW ON DATABASE cdc_auth_db TO cdc_auth_other_role"))
		require.NoError(t, execSQL(ctx, admin, "GRANT cdc_auth_other_role TO cdc_auth_other_user"))
		other, err := sql.Open("mysql", fmt.Sprintf("cdc_auth_probe#cdc_auth_other_user#cdc_auth_other_role:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer other.Close()
		otherTx, err := other.BeginTx(ctx, nil)
		require.NoError(t, err)
		var otherScratch int64
		err = otherTx.QueryRowContext(ctx, "CALL mo_cdc_target_generation_signature('cdc_auth_db', 't')").Scan(&otherScratch)
		require.Error(t, err)
		require.Contains(t, err.Error(), "do not have privilege")
		require.NoError(t, otherTx.Rollback())

		// 5) A foreign account cannot address the protected schema at all:
		// the sys-tenant connection has no such relation.
		sysTx, err := root.BeginTx(ctx, nil)
		require.NoError(t, err)
		var sysScratch int64
		err = sysTx.QueryRowContext(ctx, "CALL mo_cdc_target_generation_signature('cdc_auth_db', 't')").Scan(&sysScratch)
		require.Error(t, err)
		require.NoError(t, sysTx.Rollback())
	})
}

func execSQL(ctx context.Context, db *sql.DB, query string) error {
	_, err := db.ExecContext(ctx, query)
	return err
}

func TestCDCEndTsWildcardLateTableOnMO(t *testing.T) {
	runCDCGenerationContract(t, 1, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		// Earlier CDC suites may have bound the process-local detector to a
		// cluster that has closed. Rebind before admitting this task.
		cdc.ResetTableDetectorForTest(cn.ServiceID(), time.Second)
		defer cdc.GetTableDetector(cn.ServiceID()).Close()
		port := cn.GetServiceConfig().CN.Frontend.Port
		root, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer root.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		_, err = root.ExecContext(ctx, "CREATE ACCOUNT cdc_end_probe ADMIN_NAME 'admin' IDENTIFIED BY '111'")
		require.NoError(t, err)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			if _, cleanupErr := root.ExecContext(cleanupCtx, "DROP ACCOUNT IF EXISTS cdc_end_probe"); cleanupErr != nil {
				t.Errorf("drop CDC EndTs account: %v", cleanupErr)
			}
		}()
		account, err := sql.Open("mysql", fmt.Sprintf("cdc_end_probe#admin:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer account.Close()
		_, err = account.ExecContext(ctx, "CREATE DATABASE cdc_end_src")
		require.NoError(t, err)
		_, err = account.ExecContext(ctx, "CREATE TABLE cdc_end_src.early (id INT PRIMARY KEY)")
		require.NoError(t, err)
		_, err = account.ExecContext(ctx, "INSERT INTO cdc_end_src.early VALUES (1)")
		require.NoError(t, err)
		_, err = account.ExecContext(ctx, "CREATE PITR cdc_end_pitr FOR DATABASE cdc_end_src RANGE 2 'h'")
		require.NoError(t, err)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			if _, cleanupErr := account.ExecContext(cleanupCtx, "DROP PITR cdc_end_pitr"); cleanupErr != nil {
				t.Errorf("drop CDC EndTs PITR: %v", cleanupErr)
			}
		}()

		entered, release := make(chan struct{}), make(chan struct{})
		var once, released sync.Once
		releaseAdmission := func() { released.Do(func() { close(release) }) }
		restore := frontend.SetCDCTestAdmissionHookForTest(func() {
			once.Do(func() {
				close(entered)
				<-release
			})
		})
		defer restore()
		defer releaseAdmission()
		endTime := time.Now().UTC().Add(10 * time.Second).Truncate(time.Second)
		uri := fmt.Sprintf("mysql://cdc_end_probe#admin:111@127.0.0.1:%d", port)
		_, err = account.ExecContext(ctx, fmt.Sprintf(
			"CREATE CDC cdc_end_task '%s' 'matrixone' '%s' 'cdc_end_src:cdc_end_dst' {'Level'='database','EndTs'='%s'}",
			uri, uri, endTime.Format("2006-01-02T15:04:05Z")))
		require.NoError(t, err)
		defer func() {
			releaseAdmission()
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			if _, cleanupErr := account.ExecContext(cleanupCtx, "DROP CDC TASK cdc_end_task"); cleanupErr != nil {
				t.Errorf("drop CDC EndTs task: %v", cleanupErr)
			}
		}()
		select {
		case <-entered:
		case <-time.After(30 * time.Second):
			t.Fatal("CDC initial table admission did not start")
		}
		if wait := time.Until(endTime.Add(250 * time.Millisecond)); wait > 0 {
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		_, err = account.ExecContext(ctx, "CREATE TABLE cdc_end_src.late (id INT PRIMARY KEY)")
		require.NoError(t, err)
		releaseAdmission()
		require.Eventually(t, func() bool {
			var id int
			return account.QueryRowContext(ctx, "SELECT id FROM cdc_end_dst.early").Scan(&id) == nil && id == 1
		}, 90*time.Second, 250*time.Millisecond)
		require.Eventually(t, func() bool {
			var diagnostic string
			err := root.QueryRowContext(ctx,
				"SELECT w.err_msg FROM mo_catalog.mo_cdc_watermark AS w "+
					"JOIN mo_catalog.mo_cdc_task AS t ON t.account_id = w.account_id AND t.task_id = w.task_id "+
					"WHERE t.task_name = 'cdc_end_task' AND w.db_name = 'cdc_end_src' AND w.table_name = 'late'").Scan(&diagnostic)
			return err == nil && strings.Contains(diagnostic, "was absent at EndTs")
		}, 90*time.Second, 250*time.Millisecond)
		var targetCount, epochCount int
		require.NoError(t, account.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM mo_catalog.mo_tables WHERE reldatabase = 'cdc_end_dst' AND relname = 'late'").Scan(&targetCount))
		require.Zero(t, targetCount)
		require.NoError(t, root.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM mo_catalog.mo_cdc_snapshot AS s "+
				"JOIN mo_catalog.mo_cdc_task AS t ON t.account_id = s.account_id AND t.task_id = s.task_id "+
				"WHERE t.task_name = 'cdc_end_task' AND s.db_name = 'cdc_end_src' AND s.table_name = 'late'").Scan(&epochCount))
		require.Zero(t, epochCount)
	})
}

func testCDCGenerationReplacementOnMO(t *testing.T, cluster Cluster) {
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	// The detector and watermark updater are process-local in production, but
	// this package recreates embedded clusters between tests. Rebind both to
	// the live CN before the task is admitted.
	cdc.ResetTableDetectorForTest(cn.ServiceID(), time.Second)
	defer cdc.GetTableDetector(cn.ServiceID()).Close()
	port := cn.GetServiceConfig().CN.Frontend.Port
	root, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
	require.NoError(t, err)
	defer root.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	_, err = root.ExecContext(ctx, "DROP ACCOUNT IF EXISTS cdc_generation_probe")
	require.NoError(t, err)
	_, err = root.ExecContext(ctx, "CREATE ACCOUNT IF NOT EXISTS cdc_generation_probe ADMIN_NAME 'admin' IDENTIFIED BY '111'")
	require.NoError(t, err)
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		if _, cleanupErr := root.ExecContext(cleanupCtx, "DROP ACCOUNT IF EXISTS cdc_generation_probe"); cleanupErr != nil {
			t.Errorf("drop CDC test account: %v", cleanupErr)
		}
	}()
	account, err := sql.Open("mysql", fmt.Sprintf("cdc_generation_probe#admin:111@tcp(127.0.0.1:%d)/", port))
	require.NoError(t, err)
	defer account.Close()
	_, err = account.ExecContext(ctx, "CREATE DATABASE cdc_generation_src")
	require.NoError(t, err)
	createdPitr, createdTask := false, false
	defer func() {
		if createdTask {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			if _, cleanupErr := account.ExecContext(cleanupCtx, "DROP CDC TASK cdc_generation_task"); cleanupErr != nil {
				t.Errorf("drop CDC test task: %v", cleanupErr)
			}
			cleanupCancel()
		}
		if createdPitr {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			if _, cleanupErr := account.ExecContext(cleanupCtx, "DROP PITR cdc_generation_pitr"); cleanupErr != nil {
				t.Errorf("drop CDC test PITR: %v", cleanupErr)
			}
			cleanupCancel()
		}
	}()
	_, err = account.ExecContext(ctx, "CREATE TABLE cdc_generation_src.t (id INT PRIMARY KEY, v INT)")
	require.NoError(t, err)
	_, err = account.ExecContext(ctx, "INSERT INTO cdc_generation_src.t VALUES (1,10),(2,20)")
	require.NoError(t, err)
	_, err = account.ExecContext(ctx, "CREATE PITR cdc_generation_pitr FOR DATABASE cdc_generation_src RANGE 2 'h'")
	require.NoError(t, err)
	createdPitr = true
	uri := fmt.Sprintf("mysql://cdc_generation_probe#admin:111@127.0.0.1:%d", port)
	// A mysql URI must recognize an MO target before the MySQL InnoDB probe.
	// The first two tasks create absent targets; the final task below starts
	// with an existing target table.
	_, err = account.ExecContext(ctx, fmt.Sprintf("CREATE CDC cdc_generation_task '%s' 'mysql' '%s' 'cdc_generation_src:cdc_generation_dst' {'Level'='database'}", uri, uri))
	require.NoError(t, err)
	createdTask = true
	readRows := func(target string) []int {
		rows, readErr := account.QueryContext(ctx, "SELECT id FROM "+target+".t ORDER BY id")
		if readErr != nil {
			return nil
		}
		defer rows.Close()
		var ids []int
		for rows.Next() {
			var id int
			if rows.Scan(&id) != nil {
				return nil
			}
			ids = append(ids, id)
		}
		if rows.Err() != nil {
			return nil
		}
		return ids
	}
	readProgress := func() (uint64, string, error) {
		var generation uint64
		var watermark string
		err := root.QueryRowContext(ctx,
			"SELECT w.source_table_id, w.watermark FROM mo_catalog.mo_cdc_watermark AS w "+
				"JOIN mo_catalog.mo_cdc_task AS t ON t.account_id = w.account_id AND t.task_id = w.task_id "+
				"WHERE t.task_name = 'cdc_generation_task' AND w.db_name = 'cdc_generation_src' "+
				"AND w.table_name = 't'").Scan(&generation, &watermark)
		return generation, watermark, err
	}
	require.Eventually(t, func() bool { return reflect.DeepEqual(readRows("cdc_generation_dst"), []int{1, 2}) }, 90*time.Second, 250*time.Millisecond)
	var oldGeneration uint64
	require.Eventually(t, func() bool {
		generation, watermark, readErr := readProgress()
		oldGeneration = generation
		return readErr == nil && generation > 0 && watermark != "" && watermark != "0-0"
	}, 30*time.Second, 250*time.Millisecond)
	_, err = account.ExecContext(ctx, "PAUSE CDC TASK cdc_generation_task")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var state string
		return root.QueryRowContext(ctx,
			"SELECT state FROM mo_catalog.mo_cdc_task WHERE task_name = 'cdc_generation_task'").Scan(&state) == nil &&
			state == cdc.CDCState_Paused
	}, 30*time.Second, 250*time.Millisecond)
	var targetIdentity string
	var pending sql.NullInt64
	require.NoError(t, root.QueryRowContext(ctx,
		"SELECT w.target_identity, w.pending_source_table_id FROM mo_catalog.mo_cdc_watermark AS w "+
			"JOIN mo_catalog.mo_cdc_task AS t ON t.account_id = w.account_id AND t.task_id = w.task_id "+
			"WHERE t.task_name = 'cdc_generation_task' AND w.db_name = 'cdc_generation_src' AND w.table_name = 't'").Scan(&targetIdentity, &pending))
	require.True(t, strings.HasPrefix(targetIdentity, "mo:"))
	require.False(t, pending.Valid)
	var oldEpochs int
	require.NoError(t, root.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM mo_catalog.mo_cdc_snapshot AS s "+
			"JOIN mo_catalog.mo_cdc_task AS t ON t.account_id = s.account_id AND t.task_id = s.task_id "+
			"WHERE t.task_name = 'cdc_generation_task' AND s.db_name = 'cdc_generation_src' AND s.table_name = 't'").Scan(&oldEpochs))
	_, err = account.ExecContext(ctx, "DROP TABLE cdc_generation_src.t")
	require.NoError(t, err)
	_, err = account.ExecContext(ctx, "CREATE TABLE cdc_generation_src.t (id INT PRIMARY KEY, v INT)")
	require.NoError(t, err)
	_, err = account.ExecContext(ctx, "INSERT INTO cdc_generation_src.t VALUES (3,30),(4,40)")
	require.NoError(t, err)
	_, err = account.ExecContext(ctx, "RESUME CDC TASK cdc_generation_task")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var state string
		return root.QueryRowContext(ctx,
			"SELECT state FROM mo_catalog.mo_cdc_task WHERE task_name = 'cdc_generation_task'").Scan(&state) == nil &&
			state == cdc.CDCState_Failed
	}, 90*time.Second, 250*time.Millisecond)
	var taskError string
	require.NoError(t, root.QueryRowContext(ctx,
		"SELECT err_msg FROM mo_catalog.mo_cdc_task WHERE task_name = 'cdc_generation_task'").Scan(&taskError))
	require.Contains(t, taskError, "permanent table error")
	var tableError string
	require.NoError(t, root.QueryRowContext(ctx,
		"SELECT w.err_msg FROM mo_catalog.mo_cdc_watermark AS w "+
			"JOIN mo_catalog.mo_cdc_task AS t ON t.account_id = w.account_id AND t.task_id = w.task_id "+
			"WHERE t.task_name = 'cdc_generation_task' AND w.db_name = 'cdc_generation_src' AND w.table_name = 't'").Scan(&tableError))
	require.Contains(t, tableError, "explicit target rebuild")
	require.Equal(t, []int{1, 2}, readRows("cdc_generation_dst"))
	generation, _, readErr := readProgress()
	require.NoError(t, readErr)
	require.Equal(t, oldGeneration, generation)
	var currentIdentity string
	var currentPending sql.NullInt64
	require.NoError(t, root.QueryRowContext(ctx,
		"SELECT w.target_identity, w.pending_source_table_id FROM mo_catalog.mo_cdc_watermark AS w "+
			"JOIN mo_catalog.mo_cdc_task AS t ON t.account_id = w.account_id AND t.task_id = w.task_id "+
			"WHERE t.task_name = 'cdc_generation_task' AND w.db_name = 'cdc_generation_src' AND w.table_name = 't'").Scan(&currentIdentity, &currentPending))
	require.Equal(t, targetIdentity, currentIdentity)
	require.False(t, currentPending.Valid)
	var newEpochs int
	require.NoError(t, root.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM mo_catalog.mo_cdc_snapshot AS s "+
			"JOIN mo_catalog.mo_cdc_task AS t ON t.account_id = s.account_id AND t.task_id = s.task_id "+
			"WHERE t.task_name = 'cdc_generation_task' AND s.db_name = 'cdc_generation_src' AND s.table_name = 't'").Scan(&newEpochs))
	require.Equal(t, oldEpochs, newEpochs)

	// A replacement with the same schema must not inherit acknowledged progress.
	_, err = account.ExecContext(ctx, fmt.Sprintf("CREATE CDC cdc_generation_target_task '%s' 'mysql' '%s' 'cdc_generation_src:cdc_generation_dst2' {'Level'='database'}", uri, uri))
	require.NoError(t, err)
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		if _, cleanupErr := account.ExecContext(cleanupCtx, "DROP CDC TASK cdc_generation_target_task"); cleanupErr != nil {
			t.Errorf("drop target replacement CDC task: %v", cleanupErr)
		}
	}()
	require.Eventually(t, func() bool { return reflect.DeepEqual(readRows("cdc_generation_dst2"), []int{3, 4}) }, 90*time.Second, 250*time.Millisecond)
	_, err = account.ExecContext(ctx, "PAUSE CDC TASK cdc_generation_target_task")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var state string
		return root.QueryRowContext(ctx,
			"SELECT state FROM mo_catalog.mo_cdc_task WHERE task_name = 'cdc_generation_target_task'").Scan(&state) == nil &&
			state == cdc.CDCState_Paused
	}, 30*time.Second, 250*time.Millisecond)
	var replacementIdentity string
	require.NoError(t, root.QueryRowContext(ctx,
		"SELECT w.target_identity FROM mo_catalog.mo_cdc_watermark AS w "+
			"JOIN mo_catalog.mo_cdc_task AS t ON t.account_id = w.account_id AND t.task_id = w.task_id "+
			"WHERE t.task_name = 'cdc_generation_target_task' AND w.db_name = 'cdc_generation_src' AND w.table_name = 't'").Scan(&replacementIdentity))
	require.True(t, strings.HasPrefix(replacementIdentity, "mo:"))
	_, err = account.ExecContext(ctx, "DROP TABLE cdc_generation_dst2.t")
	require.NoError(t, err)
	_, err = account.ExecContext(ctx, "CREATE TABLE cdc_generation_dst2.t (id INT PRIMARY KEY, v INT)")
	require.NoError(t, err)
	_, err = account.ExecContext(ctx, "INSERT INTO cdc_generation_dst2.t VALUES (3,30)")
	require.NoError(t, err)
	_, err = account.ExecContext(ctx, "INSERT INTO cdc_generation_src.t VALUES (5,50)")
	require.NoError(t, err)
	_, err = account.ExecContext(ctx, "RESUME CDC TASK cdc_generation_target_task")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var state string
		return root.QueryRowContext(ctx,
			"SELECT state FROM mo_catalog.mo_cdc_task WHERE task_name = 'cdc_generation_target_task'").Scan(&state) == nil &&
			state == cdc.CDCState_Failed
	}, 90*time.Second, 250*time.Millisecond)
	require.Equal(t, []int{3}, readRows("cdc_generation_dst2"))
	var replacementError, persistedIdentity string
	require.NoError(t, root.QueryRowContext(ctx,
		"SELECT w.err_msg, w.target_identity FROM mo_catalog.mo_cdc_watermark AS w "+
			"JOIN mo_catalog.mo_cdc_task AS t ON t.account_id = w.account_id AND t.task_id = w.task_id "+
			"WHERE t.task_name = 'cdc_generation_target_task' AND w.db_name = 'cdc_generation_src' AND w.table_name = 't'").Scan(&replacementError, &persistedIdentity))
	require.Contains(t, replacementError, "was replaced; explicit rebuild")
	require.Equal(t, replacementIdentity, persistedIdentity)

	// Full snapshots intentionally reject an existing target. NoFull admits
	// one and proves the mysql URI also works for incremental replication.
	_, err = account.ExecContext(ctx, "CREATE DATABASE cdc_generation_dst3")
	require.NoError(t, err)
	_, err = account.ExecContext(ctx, "CREATE TABLE cdc_generation_dst3.t (id INT PRIMARY KEY, v INT)")
	require.NoError(t, err)
	_, err = account.ExecContext(ctx, "INSERT INTO cdc_generation_dst3.t VALUES (3,30),(4,40)")
	require.NoError(t, err)
	_, err = account.ExecContext(ctx, fmt.Sprintf("CREATE CDC cdc_generation_existing_task '%s' 'mysql' '%s' 'cdc_generation_src:cdc_generation_dst3' {'Level'='database','NoFull'='true'}", uri, uri))
	require.NoError(t, err)
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		if _, cleanupErr := account.ExecContext(cleanupCtx, "DROP CDC TASK cdc_generation_existing_task"); cleanupErr != nil {
			t.Errorf("drop existing-target CDC task: %v", cleanupErr)
		}
	}()
	_, err = account.ExecContext(ctx, "INSERT INTO cdc_generation_src.t VALUES (6,60)")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return reflect.DeepEqual(readRows("cdc_generation_dst3"), []int{3, 4, 6}) }, 90*time.Second, 250*time.Millisecond)
	var existingIdentity, existingError string
	require.NoError(t, root.QueryRowContext(ctx,
		"SELECT w.target_identity, w.err_msg FROM mo_catalog.mo_cdc_watermark AS w "+
			"JOIN mo_catalog.mo_cdc_task AS t ON t.account_id = w.account_id AND t.task_id = w.task_id "+
			"WHERE t.task_name = 'cdc_generation_existing_task' AND w.db_name = 'cdc_generation_src' AND w.table_name = 't'").Scan(&existingIdentity, &existingError))
	require.True(t, strings.HasPrefix(existingIdentity, "mo:"))
	require.Empty(t, existingError)
}

func testCDCFirstAckHoldsSourceGenerationAcrossCN(t *testing.T, cluster Cluster) {
	ports := make([]int, 2)
	for i := range ports {
		cn, err := cluster.GetCNService(i)
		require.NoError(t, err)
		ports[i] = int(cn.GetServiceConfig().CN.Frontend.Port)
	}
	cn0, err := cluster.GetCNService(0)
	require.NoError(t, err)
	cdc.ResetTableDetectorForTest(cn0.ServiceID(), time.Second)
	defer cdc.GetTableDetector(cn0.ServiceID()).Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	root, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", ports[0]))
	require.NoError(t, err)
	defer root.Close()
	require.NoError(t, execSQL(ctx, root, "CREATE ACCOUNT cdc_ack_guard ADMIN_NAME 'admin' IDENTIFIED BY '111'"))
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		_, _ = root.ExecContext(cleanupCtx, "DROP ACCOUNT IF EXISTS cdc_ack_guard")
	}()
	connect := func(port int) *sql.DB {
		db, openErr := sql.Open("mysql", fmt.Sprintf("cdc_ack_guard#admin:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, openErr)
		return db
	}
	first, second := connect(ports[0]), connect(ports[1])
	defer first.Close()
	defer second.Close()
	require.NoError(t, execSQL(ctx, first, "CREATE DATABASE cdc_ack_src"))
	require.NoError(t, execSQL(ctx, first, "CREATE TABLE cdc_ack_src.t (id INT PRIMARY KEY)"))
	require.NoError(t, execSQL(ctx, first, "INSERT INTO cdc_ack_src.t VALUES (1)"))
	require.NoError(t, execSQL(ctx, first, "CREATE PITR cdc_ack_pitr FOR DATABASE cdc_ack_src RANGE 2 'h'"))
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		_, _ = first.ExecContext(cleanupCtx, "DROP CDC TASK cdc_ack_task")
		_, _ = first.ExecContext(cleanupCtx, "DROP PITR cdc_ack_pitr")
	}()
	entered, release := make(chan struct{}), make(chan struct{})
	var once, released sync.Once
	releaseAck := func() { released.Do(func() { close(release) }) }
	restore := frontend.SetCDCSourceGuardHookForTest(func() {
		once.Do(func() {
			close(entered)
			<-release
		})
	})
	defer restore()
	defer releaseAck()
	uri := fmt.Sprintf("mysql://cdc_ack_guard#admin:111@127.0.0.1:%d", ports[0])
	_, err = first.ExecContext(ctx, fmt.Sprintf(
		"CREATE CDC cdc_ack_task '%s' 'matrixone' '%s' 'cdc_ack_src:cdc_ack_dst' {'Level'='database'}", uri, uri))
	require.NoError(t, err)
	select {
	case <-entered:
	case <-time.After(60 * time.Second):
		t.Fatal("first target ACK did not reach the source guard")
	}
	ddlConn, err := second.Conn(ctx)
	require.NoError(t, err)
	defer ddlConn.Close()
	_, err = ddlConn.ExecContext(ctx, "SET lock_wait_timeout = 1")
	require.NoError(t, err)
	_, err = ddlConn.ExecContext(ctx, "DROP TABLE cdc_ack_src.t")
	var sqlErr *mysql.MySQLError
	require.ErrorAs(t, err, &sqlErr)
	require.Equal(t, uint16(1205), sqlErr.Number)
	releaseAck()
	require.Eventually(t, func() bool {
		var id int
		return first.QueryRowContext(ctx, "SELECT id FROM cdc_ack_dst.t").Scan(&id) == nil && id == 1
	}, 90*time.Second, 250*time.Millisecond)
	var generation uint64
	var identity string
	var pending sql.NullInt64
	require.NoError(t, root.QueryRowContext(ctx,
		"SELECT w.source_table_id, w.target_identity, w.pending_source_table_id "+
			"FROM mo_catalog.mo_cdc_watermark AS w JOIN mo_catalog.mo_cdc_task AS t "+
			"ON t.account_id = w.account_id AND t.task_id = w.task_id "+
			"WHERE t.task_name = 'cdc_ack_task' AND w.db_name = 'cdc_ack_src' AND w.table_name = 't'").Scan(&generation, &identity, &pending))
	require.NotZero(t, generation)
	require.True(t, strings.HasPrefix(identity, "mo:"))
	require.False(t, pending.Valid)
}

func TestCDCTargetGuardRejectsOptimisticModeBeforeTargetCreate(t *testing.T) {
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	cluster, err := NewCluster(WithTesting(), WithCNCount(2), WithPreStart(func(svc ServiceOperator) {
		if svc.ServiceType() == metadata.ServiceType_CN {
			svc.Adjust(func(cfg *ServiceConfig) {
				cfg.CN.Txn.Mode = txn.TxnMode_Optimistic.String()
				cfg.CN.Txn.Isolation = txn.TxnIsolation_SI.String()
			})
		}
	}))
	require.NoError(t, err)
	defer cluster.Close()
	require.NoError(t, cluster.Start())
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	port := cn.GetServiceConfig().CN.Frontend.Port
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
	require.NoError(t, err)
	defer db.Close()
	_, err = db.ExecContext(ctx, "CREATE DATABASE cdc_optimistic_probe")
	require.NoError(t, err)
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		_, _ = db.ExecContext(cleanupCtx, "DROP DATABASE IF EXISTS cdc_optimistic_probe")
	}()
	probeTx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = probeTx.ExecContext(ctx, "CALL mo_cdc_target_guard_capability()")
	require.ErrorContains(t, err, "requires a pessimistic read committed transaction")
	require.NoError(t, probeTx.Rollback())
	var tableCount int
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM mo_catalog.mo_tables WHERE reldatabase = 'cdc_optimistic_probe' AND relname = 't'").Scan(&tableCount))
	require.Zero(t, tableCount)
	_, err = db.ExecContext(ctx, "CREATE TABLE cdc_optimistic_probe.t (id INT PRIMARY KEY, v INT)")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "ALTER TABLE cdc_optimistic_probe.t ADD COLUMN extra INT")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "TRUNCATE TABLE cdc_optimistic_probe.t")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "RENAME TABLE cdc_optimistic_probe.t TO cdc_optimistic_probe.renamed")
	require.ErrorContains(t, err, "table rename is not supported outside pessimistic read-committed transactions")
	activeTx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = activeTx.ExecContext(ctx, "CREATE TABLE cdc_optimistic_probe.rejected (id INT PRIMARY KEY)")
	require.ErrorContains(t, err, "require an existing pessimistic RC transaction")
	require.NoError(t, activeTx.Rollback())
	_, err = db.ExecContext(ctx, "DROP TABLE cdc_optimistic_probe.t")
	require.NoError(t, err)
}

// cdcFaultConnector keeps the production driver and real target session. Faults
// occur at SQL execution, after a successful connection/ping, and are scoped to
// this test's target SQL. Forward optional interfaces so ReuseQueryBuf and the
// driver's cancellation/session semantics remain intact.
type cdcFaultConnector struct {
	driver.Connector
	sqlFault    func(context.Context, driver.Conn, string, []driver.NamedValue) error
	beforeBegin func(context.Context) error
}

func (c *cdcFaultConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &cdcFaultConn{Conn: conn, owner: c}, nil
}

type cdcFaultConn struct {
	driver.Conn
	owner *cdcFaultConnector
}

func (c *cdcFaultConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := c.owner.beforeBegin(ctx); err != nil {
		return nil, err
	}
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}
func (c *cdcFaultConn) PrepareContext(ctx context.Context, q string) (driver.Stmt, error) {
	return c.Conn.(driver.ConnPrepareContext).PrepareContext(ctx, q)
}
func (c *cdcFaultConn) Ping(ctx context.Context) error { return c.Conn.(driver.Pinger).Ping(ctx) }
func (c *cdcFaultConn) ResetSession(ctx context.Context) error {
	return c.Conn.(driver.SessionResetter).ResetSession(ctx)
}
func (c *cdcFaultConn) IsValid() bool { return c.Conn.(driver.Validator).IsValid() }
func (c *cdcFaultConn) CheckNamedValue(v *driver.NamedValue) error {
	return c.Conn.(driver.NamedValueChecker).CheckNamedValue(v)
}
func (c *cdcFaultConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	actual := q
	for _, arg := range args {
		if arg.Name == productionmysql.ReuseQueryBuf {
			actual = string(arg.Value.([]byte)[5:])
		}
	}
	if err := c.owner.sqlFault(ctx, c.Conn, actual, args); err != nil {
		return nil, err
	}
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, q, args)
}
func (c *cdcFaultConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if err := c.owner.sqlFault(ctx, c.Conn, q, args); err != nil {
		return nil, err
	}
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, q, args)
}

func TestCDCTargetSetupTransientDiagnosticOnMO(t *testing.T) {
	originalOpen := cdc.OpenDbConn
	restoreCollect := func() {}
	releaseRecovery := func() {}
	// Register before Run so its failure-quarantine cleanup closes the cluster
	// before restoring globals used by CDC workers.
	t.Cleanup(func() {
		releaseRecovery()
		closeErr := CloseSingleCNBaseClusterTests()
		cdc.OpenDbConn = originalOpen
		restoreCollect()
		require.NoError(t, closeErr)
	})
	runCDCGenerationContract(t, 1, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cdc.ResetTableDetectorForTest(cn.ServiceID(), time.Second)
		defer cdc.GetTableDetector(cn.ServiceID()).Close()
		port := cn.GetServiceConfig().CN.Frontend.Port
		root, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer root.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		_, err = root.ExecContext(ctx, "CREATE ACCOUNT cdc_retry_probe ADMIN_NAME 'admin' IDENTIFIED BY '111'")
		require.NoError(t, err)
		cleanupSQL := func(db *sql.DB, q string) {
			cleanupTimeout := 30 * time.Second
			if strings.HasPrefix(q, "DROP ACCOUNT") {
				// Account teardown drops its catalog and databases one by one.
				// Under parallel embedded tests it can outlast a single SQL cleanup.
				cleanupTimeout = 2 * time.Minute
			}
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), cleanupTimeout)
			defer cleanupCancel()
			if _, cleanupErr := db.ExecContext(cleanupCtx, q); cleanupErr != nil {
				t.Errorf("cleanup %s: %v", q, cleanupErr)
			}
		}
		defer cleanupSQL(root, "DROP ACCOUNT IF EXISTS cdc_retry_probe")
		account, err := sql.Open("mysql", fmt.Sprintf("cdc_retry_probe#admin:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer account.Close()
		for _, q := range []string{"CREATE DATABASE cdc_retry_src", "CREATE TABLE cdc_retry_src.t (id INT PRIMARY KEY)", "INSERT INTO cdc_retry_src.t VALUES (1)", "CREATE PITR cdc_retry_pitr FOR DATABASE cdc_retry_src RANGE 2 'h'"} {
			_, err = account.ExecContext(ctx, q)
			require.NoError(t, err)
		}
		defer cleanupSQL(account, "DROP PITR cdc_retry_pitr")
		catalogSQL := "SELECT w.err_msg, w.watermark FROM mo_catalog.mo_cdc_watermark AS w JOIN mo_catalog.mo_cdc_task AS t ON t.account_id=w.account_id AND t.task_id=w.task_id WHERE t.task_name=? AND w.db_name='cdc_retry_src' AND w.table_name='t'"
		readProgress := func(task string) (string, string, error) {
			var diagnostic, watermark string
			err := root.QueryRowContext(ctx, catalogSQL, task).Scan(&diagnostic, &watermark)
			return diagnostic, watermark, err
		}
		readRows := func() (rows []int, err error) {
			rs, err := account.QueryContext(ctx, "SELECT id FROM cdc_retry_dst.t ORDER BY id")
			if err != nil {
				return nil, err
			}
			defer rs.Close()
			for rs.Next() {
				var id int
				if err = rs.Scan(&id); err != nil {
					return nil, err
				}
				rows = append(rows, id)
			}
			return rows, rs.Err()
		}
		var mu sync.Mutex
		setupCode := uint16(2013)
		injectDML := false
		aborted := false
		checkpoint := ""
		var injectionErr error
		var collectedFrom, collectedTo, failedFrom, failedTo types.TS
		var replayFrom []types.TS
		faulted, recovery, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var recoveryOnce, releaseOnce sync.Once
		releaseRecovery = func() { releaseOnce.Do(func() { close(release) }) }
		defer releaseRecovery()
		// This phase has one task/table reader. Its collection hook runs before
		// target execution, so the failing INSERT belongs to the latest range.
		restoreCollect = cdc.SetCDCCollectBoundaryHookForTest(func(from, to types.TS) {
			mu.Lock()
			defer mu.Unlock()
			collectedFrom, collectedTo = from, to
			if aborted && len(replayFrom) == 0 {
				replayFrom = append(replayFrom, from)
			}
		})
		fault := func(callCtx context.Context, conn driver.Conn, q string, args []driver.NamedValue) error {
			mu.Lock()
			if strings.HasPrefix(q, "SELECT COUNT(*) FROM information_schema.tables") && len(args) > 0 {
				db, _ := args[0].Value.(string)
				if db == "cdc_retry_bad" {
					mu.Unlock()
					return &productionmysql.MySQLError{Number: 1064, Message: "controlled target SQL syntax"}
				}
				if db == "cdc_retry_dst" && setupCode != 0 {
					code := setupCode
					mu.Unlock()
					return &productionmysql.MySQLError{Number: code, Message: "controlled target SQL loss"}
				}
			}
			shouldAbort := injectDML && !aborted && strings.Contains(q, "INSERT INTO `cdc_retry_dst`.`t`") && strings.Contains(q, "VALUES (2)")
			if !shouldAbort {
				mu.Unlock()
				return nil
			}
			failedFrom, failedTo = collectedFrom, collectedTo
			aborted = true
			mu.Unlock()
			_, wm, readErr := readProgress("cdc_retry_task")
			_, rollbackErr := conn.(driver.ExecerContext).ExecContext(callCtx, "ROLLBACK", nil)
			mu.Lock()
			checkpoint = wm
			injectionErr = errors.Join(readErr, rollbackErr)
			mu.Unlock()
			close(faulted)
			return &productionmysql.MySQLError{Number: 1213, Message: "controlled whole transaction rollback"}
		}
		beforeBegin := func(callCtx context.Context) error {
			mu.Lock()
			block := aborted
			mu.Unlock()
			if !block {
				return nil
			}
			recoveryOnce.Do(func() { close(recovery) })
			select {
			case <-release:
				return nil
			case <-callCtx.Done():
				return callCtx.Err()
			}
		}
		cdc.OpenDbConn = func(callCtx context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
			cfg := productionmysql.NewConfig()
			cfg.User = user
			cfg.Passwd = password
			cfg.Net = "tcp"
			cfg.Addr = net.JoinHostPort(ip, strconv.Itoa(port))
			cfg.MultiStatements = true
			duration, parseErr := time.ParseDuration(timeout)
			if parseErr != nil {
				return nil, parseErr
			}
			cfg.Timeout = duration
			cfg.ReadTimeout = duration
			cfg.WriteTimeout = duration
			connector, openErr := productionmysql.NewConnector(cfg)
			if openErr != nil {
				return nil, openErr
			}
			db := sql.OpenDB(&cdcFaultConnector{Connector: connector, sqlFault: fault, beforeBegin: beforeBegin})
			db.SetMaxOpenConns(1)
			db.SetMaxIdleConns(1)
			if pingErr := db.PingContext(callCtx); pingErr != nil {
				_ = db.Close()
				return nil, pingErr
			}
			return db, nil
		}
		uri := fmt.Sprintf("mysql://cdc_retry_probe#admin:111@127.0.0.1:%d", port)
		create := func(task, target string) {
			_, createErr := account.ExecContext(ctx, fmt.Sprintf("CREATE CDC %s '%s' 'matrixone' '%s' 'cdc_retry_src:%s' {'Level'='database'}", task, uri, uri, target))
			require.NoError(t, createErr)
		}
		create("cdc_retry_task", "cdc_retry_dst")
		defer func() { releaseRecovery(); cleanupSQL(account, "DROP CDC TASK cdc_retry_task") }()
		if !t.Run("transient setup SQL and recovery", func(t *testing.T) {
			require.Eventually(t, func() bool {
				diagnostic, _, readErr := readProgress("cdc_retry_task")
				return readErr == nil && strings.HasPrefix(diagnostic, "R:") && strings.Contains(diagnostic, "controlled target SQL loss")
			}, 60*time.Second, 100*time.Millisecond)
			mu.Lock()
			setupCode = 0
			mu.Unlock()
			require.Eventually(t, func() bool { rows, readErr := readRows(); return readErr == nil && reflect.DeepEqual(rows, []int{1}) }, 60*time.Second, 100*time.Millisecond)
			require.Eventually(t, func() bool {
				_, wm, readErr := readProgress("cdc_retry_task")
				return readErr == nil && wm != "" && wm != "0-0"
			}, 30*time.Second, 100*time.Millisecond)
		}) {
			return
		}
		if !t.Run("whole transaction rollback retains checkpoint and replays", func(t *testing.T) {
			mu.Lock()
			injectDML = true
			mu.Unlock()
			_, updateErr := account.ExecContext(ctx, "UPDATE cdc_retry_src.t SET id=2 WHERE id=1")
			require.NoError(t, updateErr)
			require.Eventually(t, func() bool {
				select {
				case <-faulted:
					return true
				default:
					return false
				}
			}, 30*time.Second, 100*time.Millisecond)
			// A missing recovery signal is not the only failure oracle: the old code
			// commits B in autocommit, leaving {1,2} and advancing the checkpoint.
			require.Eventually(t, func() bool {
				select {
				case <-recovery:
					return true
				default:
				}
				rows, readErr := readRows()
				return readErr == nil && reflect.DeepEqual(rows, []int{1, 2})
			}, 30*time.Second, 100*time.Millisecond)
			mu.Lock()
			wm, probeErr := checkpoint, injectionErr
			from, to := failedFrom, failedTo
			observed := append([]types.TS(nil), replayFrom...)
			mu.Unlock()
			require.NoError(t, probeErr)
			require.NotEmpty(t, wm)
			require.False(t, from.IsEmpty(), "failed range must have been collected")
			require.True(t, from.LT(&to), "failed range must be nonempty")
			require.NotEmpty(t, observed, "recovery must recollect before beginning its target transaction")
			require.Equal(t, from, observed[0], "first recovery must recollect the failed range")
			rows, readErr := readRows()
			require.NoError(t, readErr)
			require.Equal(t, []int{1}, rows)
			_, current, readErr := readProgress("cdc_retry_task")
			require.NoError(t, readErr)
			require.NotEmpty(t, current)
			// Earlier successful rounds may still flush while recovery is blocked.
			// Durable progress can reach the failed range's start, but not enter it.
			atFault, whileBlocked := types.StringToTS(wm), types.StringToTS(current)
			require.True(t, atFault.LE(&whileBlocked), "durable progress must not regress")
			require.True(t, whileBlocked.LE(&from), "failed attempt must not advance durable progress")
			releaseRecovery()
			require.Eventually(t, func() bool { rows, readErr := readRows(); return readErr == nil && reflect.DeepEqual(rows, []int{2}) }, 60*time.Second, 100*time.Millisecond)
			require.Eventually(t, func() bool {
				_, current, readErr := readProgress("cdc_retry_task")
				if readErr != nil || current == "" {
					return false
				}
				progress := types.StringToTS(current)
				return progress.GE(&to)
			}, 30*time.Second, 100*time.Millisecond)
		}) {
			return
		}
		t.Run("permanent setup SQL", func(t *testing.T) {
			create("cdc_retry_bad_task", "cdc_retry_bad")
			defer cleanupSQL(account, "DROP CDC TASK cdc_retry_bad_task")
			require.Eventually(t, func() bool {
				diagnostic, _, readErr := readProgress("cdc_retry_bad_task")
				return readErr == nil && strings.HasPrefix(diagnostic, "N:") && strings.Contains(diagnostic, "controlled target SQL syntax")
			}, 60*time.Second, 100*time.Millisecond)
		})
	})
}
