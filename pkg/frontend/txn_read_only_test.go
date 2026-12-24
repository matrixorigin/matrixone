// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"bytes"
	"context"
	"encoding/gob"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadOnlyTransactionState(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 80)
	th := ses.GetTxnHandler()
	mode := func(active, readOnly bool) {
		t.Helper()
		gotActive, gotReadOnly := th.readOnlyMode()
		require.Equal(t, active, gotActive)
		require.Equal(t, readOnly, gotReadOnly)
		require.Equal(t, readOnly, th.GetServerStatus()&SERVER_STATUS_IN_TRANS_READONLY != 0)
	}
	rejected := func(sql string, number uint16, state string) {
		t.Helper()
		_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(sql))
		var sqlErr *moerr.Error
		require.ErrorAs(t, err, &sqlErr, sql)
		require.Equal(t, number, sqlErr.MySQLCode(), sql)
		require.Equal(t, state, sqlErr.SqlState(), sql)
	}

	scalarSQL(t, ses, wire, "set autocommit=0")
	scalarSQL(t, ses, wire, "set transaction read only")
	scalarSQL(t, ses, wire, "select 1 + (select 2)")
	scalarSQL(t, ses, wire, "do 1, concat('a','b')")
	mode(false, false)
	scalarSQL(t, ses, wire, "begin")
	mode(true, true)
	rejected("set transaction read write", 1568, "25001")
	rejected("select nextval('s')", 1792, "25006")
	rejected("set @x = setval('s', 100, false)", 1792, "25006")
	scalarSQL(t, ses, wire, "set @x = 1")
	scalarSQL(t, ses, wire, "commit and chain")
	mode(true, true)
	scalarSQL(t, ses, wire, "rollback and chain")
	mode(true, true)
	scalarSQL(t, ses, wire, "rollback")
	mode(false, false)
	scalarSQL(t, ses, wire, "begin")
	mode(true, false)
	scalarSQL(t, ses, wire, "rollback")

	scalarSQL(t, ses, wire, "set session transaction read only")
	requireScalarText(t, scalarSQL(t, ses, wire, "select @@tx_read_only"), "1")
	scalarSQL(t, ses, wire, "rollback")
	scalarSQL(t, ses, wire, "start transaction read write")
	mode(true, false)
	scalarSQL(t, ses, wire, "commit and chain")
	mode(true, false)
	scalarSQL(t, ses, wire, "rollback")
	scalarSQL(t, ses, wire, "set @@tx_read_only=0")
	scalarSQL(t, ses, wire, "begin")
	mode(true, false)
	scalarSQL(t, ses, wire, "rollback")
	scalarSQL(t, ses, wire, "begin")
	mode(true, true)
	scalarSQL(t, ses, wire, "set session tx_read_only='OFF'")
	mode(true, true)
	scalarSQL(t, ses, wire, "rollback")
	scalarSQL(t, ses, wire, "begin")
	mode(true, false)
	scalarSQL(t, ses, wire, "rollback")
}

func TestReadOnlyTransactionMigration(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 81)
	dst, dstWire := newScalarSQLTestSession(t, 83)
	migrateTo := func(payload []byte) {
		t.Helper()
		ses.SetTenantInfo(getDefaultAccount())
		roleState := migrationRoleState(ses)
		ses.SetTenantInfo(nil)
		dst.SetTenantInfo(getDefaultAccount())
		defer dst.SetTenantInfo(nil)
		require.NoError(t, Migrate(t.Context(), dst, &query.MigrateConnToRequest{
			ConnID:          83,
			RoleState:       roleState,
			UserDefinedVars: payload,
		}))
	}

	// Pending one-shot access mode blocks migration.
	scalarSQL(t, ses, wire, "set transaction read only")
	_, err := exportMigrationSnapshot(ses, true)
	require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
	scalarSQL(t, ses, wire, "begin")
	scalarSQL(t, ses, wire, "rollback")

	// READ ONLY session default requires snapshot support and restores on a READ WRITE destination.
	scalarSQL(t, ses, wire, "set session transaction read only")
	_, err = exportMigrationSnapshot(ses, false)
	require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
	payload, err := exportMigrationSnapshot(ses, true)
	require.NoError(t, err)
	var snapshot migrationSnapshot
	require.NoError(t, gob.NewDecoder(bytes.NewReader(payload)).Decode(&snapshot))
	require.Equal(t, tree.ACCESS_MODE_READ_ONLY, snapshot.AccessMode)
	migrateTo(payload)
	requireScalarText(t, scalarSQL(t, dst, dstWire, "select @@transaction_read_only"), "1")
	requireScalarText(t, scalarSQL(t, dst, dstWire, "select @@tx_read_only"), "1")
	scalarSQL(t, dst, dstWire, "begin")
	active, readOnly := dst.GetTxnHandler().readOnlyMode()
	require.True(t, active)
	require.True(t, readOnly)
	scalarSQL(t, dst, dstWire, "rollback")

	// READ WRITE session default restores cleanly on a destination currently set to READ ONLY.
	scalarSQL(t, ses, wire, "set session transaction read write")
	payload, err = exportMigrationSnapshot(ses, true)
	require.NoError(t, err)
	snapshot = migrationSnapshot{}
	require.NoError(t, gob.NewDecoder(bytes.NewReader(payload)).Decode(&snapshot))
	require.Equal(t, tree.ACCESS_MODE_READ_WRITE, snapshot.AccessMode)
	migrateTo(payload)
	requireScalarText(t, scalarSQL(t, dst, dstWire, "select @@transaction_read_only"), "0")
	requireScalarText(t, scalarSQL(t, dst, dstWire, "select @@tx_read_only"), "0")
	scalarSQL(t, dst, dstWire, "begin")
	active, readOnly = dst.GetTxnHandler().readOnlyMode()
	require.True(t, active)
	require.False(t, readOnly)
	scalarSQL(t, dst, dstWire, "rollback")

	// Pending one-shot isolation blocks migration through the same gate.
	scalarSQL(t, ses, wire, "set transaction isolation level repeatable read")
	_, err = exportMigrationSnapshot(ses, true)
	require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
	scalarSQL(t, ses, wire, "begin")
	scalarSQL(t, ses, wire, "rollback")

	// An explicit session level survives a transfer to a different default.
	scalarSQL(t, ses, wire, "set session transaction isolation level read committed")
	scalarSQL(t, dst, dstWire, "set session transaction isolation level repeatable read")
	_, err = exportMigrationSnapshot(ses, false)
	require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
	isolationPayload, err := exportMigrationSnapshot(ses, true)
	require.NoError(t, err)
	migrateTo(isolationPayload)
	requireScalarText(t, scalarSQL(t, dst, dstWire, "select @@tx_isolation"), "READ-COMMITTED")
	require.True(t, dst.isolationExplicit.Load())
}

type failChainedTxnEngine struct {
	engine.Engine
}

func (failChainedTxnEngine) New(ctx context.Context, _ client.TxnOperator) error {
	return moerr.NewInternalError(ctx, "cannot initialize chained transaction")
}

func TestReadOnlyTransactionChainStartFailure(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 82)
	th := ses.GetTxnHandler()
	storage := th.GetStorage()
	for _, statement := range []string{"commit and chain", "rollback and chain"} {
		scalarSQL(t, ses, wire, "start transaction read only")
		th.mu.Lock()
		th.storage = failChainedTxnEngine{Engine: storage}
		th.mu.Unlock()
		_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(statement))
		th.mu.Lock()
		th.storage = storage
		th.mu.Unlock()
		require.ErrorContains(t, err, "cannot initialize chained transaction")
		require.False(t, th.InActiveTxn())
	}
}

func TestExplicitSessionIsolation(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 80)
	require.False(t, ses.isolationExplicit.Load())
	for _, tc := range []struct{ sql, want string }{
		{"set session transaction isolation level repeatable read", "REPEATABLE-READ"},
		{"set session transaction isolation level read committed", "READ-COMMITTED"},
		{"set session transaction isolation level repeatable read, isolation level serializable", "READ-COMMITTED"},
		{"set session tx_isolation='REPEATABLE-READ'", "REPEATABLE-READ"},
	} {
		scalarSQL(t, ses, wire, tc.sql)
		require.True(t, ses.isolationExplicit.Load())
		for _, name := range []string{"tx_isolation", "transaction_isolation"} {
			got, err := ses.GetSessionSysVar(name)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		}
	}
}

func TestSetTransactionIsolationAliasScope(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 84)
	th := ses.GetTxnHandler()
	for _, alias := range []string{"transaction_isolation", "tx_isolation"} {
		t.Run(alias, func(t *testing.T) {
			scalarSQL(t, ses, wire, "set session transaction isolation level read committed")
			scalarSQL(t, ses, wire, "set @@"+alias+"='REPEATABLE-READ'")
			requireScalarText(t, scalarSQL(t, ses, wire, "select @@session.transaction_isolation"), "READ-COMMITTED")
			require.True(t, th.hasPendingCharacteristics())
			_, err := exportMigrationSnapshot(ses, true)
			require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
			scalarSQL(t, ses, wire, "begin")
			defer scalarSQL(t, ses, wire, "rollback")
			_, err = scalarSQLRequest(t, ses, wire, COM_QUERY, []byte("set @@"+alias+"='READ-COMMITTED'"))
			var sqlErr *moerr.Error
			require.ErrorAs(t, err, &sqlErr)
			require.Equal(t, uint16(1568), sqlErr.MySQLCode())
			require.Equal(t, "25001", sqlErr.SqlState())
			require.True(t, th.InActiveTxn())
			require.False(t, th.hasPendingCharacteristics())
			scalarSQL(t, ses, wire, "rollback")

			stmt, err := mysql.ParseOne(t.Context(), "set @@"+alias+"='REPEATABLE-READ', session transaction_read_only=0", 1)
			require.NoError(t, err)
			defer stmt.Free()
			assignments, err := migrationSetAssignments(stmt.(*tree.SetVar))
			require.NoError(t, err)
			require.Len(t, assignments, 1)
			require.Equal(t, "transaction_read_only", assignments[0].Name)
		})
	}
}

func TestSetTransactionIsolationImplicitMigration(t *testing.T) {
	src, srcWire := newScalarSQLTestSession(t, 85)
	dst, _ := newScalarSQLTestSession(t, 86)
	require.False(t, src.isolationExplicit.Load())
	requireScalarText(t, scalarSQL(t, src, srcWire, "select @@transaction_isolation"), "REPEATABLE-READ")
	src.SetTenantInfo(getDefaultAccount())
	role := migrationRoleState(src)
	src.SetTenantInfo(nil)

	for _, level := range []string{"REPEATABLE-READ", "READ-COMMITTED"} {
		t.Run(level, func(t *testing.T) {
			// Model a destination freshly authenticated with an explicit GLOBAL override.
			account := dst.GetGlobalSysVars().Clone()
			account.Set("transaction_isolation", level)
			require.NoError(t, dst.initializeLoginVariables(t.Context(), account, account.Clone()))
			require.True(t, dst.isolationExplicit.Load())
			payload, err := exportMigrationSnapshot(src, true)
			require.NoError(t, err)
			dst.SetTenantInfo(getDefaultAccount())
			defer dst.SetTenantInfo(nil)
			require.NoError(t, Migrate(t.Context(), dst, &query.MigrateConnToRequest{
				ConnID: 86, RoleState: role, UserDefinedVars: payload,
			}))
			require.False(t, dst.isolationExplicit.Load())
			for _, alias := range []string{"transaction_isolation", "tx_isolation"} {
				value, err := dst.GetSessionSysVar(alias)
				require.NoError(t, err)
				require.Equal(t, "REPEATABLE-READ", value)
			}
			value, err := dst.GetGlobalSysVar("transaction_isolation")
			require.NoError(t, err)
			require.Equal(t, level, value)
		})
	}
}

func TestSetTransactionGlobalEmptyCharacteristicsRequiresRole(t *testing.T) {
	ses, _ := newScalarSQLTestSession(t, 87)
	tenant := getDefaultAccount()
	tenant.SetDefaultRole("public")
	ses.SetTenantInfo(tenant)
	defer ses.SetTenantInfo(nil)
	stmt, err := mysql.ParseOne(t.Context(),
		"set global transaction isolation level read committed, isolation level serializable", 1)
	require.NoError(t, err)
	defer stmt.Free()
	err = setTransactionCharacteristics(ses, &ExecCtx{reqCtx: t.Context(), ses: ses}, stmt.(*tree.SetTransaction))
	require.ErrorContains(t, err, "do not have privilege")
}

func TestSetTransactionIsolationAliasOrdering(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 88)
	th := ses.GetTxnHandler()
	// A later session assignment supersedes the earlier next override.
	scalarSQL(t, ses, wire, "set @@tx_isolation='READ-COMMITTED', session transaction_isolation='REPEATABLE-READ'")
	require.False(t, th.hasPendingCharacteristics())

	// DEFAULT for next scope reads the staged session setting, not the global one.
	scalarSQL(t, ses, wire, "set session transaction_isolation='READ-COMMITTED', @@tx_isolation=default")
	th.mu.Lock()
	level := th.nextTxnIsolation
	th.mu.Unlock()
	require.Equal(t, tree.ISOLATION_LEVEL_READ_COMMITTED, level)
	scalarSQL(t, ses, wire, "set @@tx_isolation='REPEATABLE-READ', @@tx_read_only=1")

	// A later invalid assignment cannot publish a partial replacement.
	_, err := scalarSQLRequest(t, ses, wire, COM_QUERY,
		[]byte("set @@transaction_isolation='READ-COMMITTED', @@tx_read_only=9"))
	require.Error(t, err)
	th.mu.Lock()
	level, mode := th.nextTxnIsolation, th.nextAccessMode
	th.mu.Unlock()
	require.Equal(t, tree.ISOLATION_LEVEL_REPEATABLE_READ, level)
	require.Equal(t, tree.ACCESS_MODE_READ_ONLY, mode)
	requireScalarText(t, scalarSQL(t, ses, wire, "select @@session.transaction_isolation"), "READ-COMMITTED")
	scalarSQL(t, ses, wire, "begin")
	defer scalarSQL(t, ses, wire, "rollback")
	require.False(t, th.hasPendingCharacteristics())
	_, readOnly := th.readOnlyMode()
	require.True(t, readOnly)
}

func TestSetTransactionUnsupportedMixedCharacteristics(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 89)
	th := ses.GetTxnHandler()

	ctrl := gomock.NewController(t)
	bh := mock_frontend.NewMockBackgroundExec(ctrl)
	bgPersistCalls := 0
	bh.EXPECT().ClearExecResultSet().AnyTimes()
	bh.EXPECT().GetExecResultSet().Return(nil).AnyTimes()
	bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, stmt string) error {
		if strings.Contains(stmt, "mo_mysql_compatibility_mode") {
			bgPersistCalls++
		}
		return nil
	}).AnyTimes()
	bh.EXPECT().Close().AnyTimes()
	stub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer stub.Reset()

	assertNotSupported := func(t *testing.T, sql string, err error, wantLevel string) {
		t.Helper()
		if assert.Error(t, err, sql) {
			assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%s: got %v", sql, err)
			assert.ErrorContains(t, err, wantLevel, sql)
		}
	}
	assertPending := func(t *testing.T, wantIso tree.IsolationLevelType, wantMode tree.AccessModeType) {
		t.Helper()
		th.mu.Lock()
		gotIso, gotMode := th.nextTxnIsolation, th.nextAccessMode
		th.mu.Unlock()
		assert.Equal(t, wantIso, gotIso)
		assert.Equal(t, wantMode, gotMode)
	}

	scalarSQL(t, ses, wire, "set session transaction isolation level read committed, read write")
	globalIsoBefore, err := ses.GetGlobalSysVar("transaction_isolation")
	require.NoError(t, err)
	globalROBefore, err := ses.GetGlobalSysVar("transaction_read_only")
	require.NoError(t, err)

	t.Run("one-shot rejects unsupported mixed lists without changing pending state", func(t *testing.T) {
		for _, tc := range []struct{ sql, want string }{
			{"set transaction isolation level serializable", "isolation level serializable"},
			{"set transaction isolation level read uncommitted", "isolation level read uncommitted"},
			{"set transaction isolation level serializable, read only", "isolation level serializable"},
			{"set transaction read only, isolation level read uncommitted", "isolation level read uncommitted"},
			{"set transaction read write, read only, isolation level serializable", "isolation level serializable"},
		} {
			_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(tc.sql))
			assertNotSupported(t, tc.sql, err, tc.want)
			assertPending(t, tree.ISOLATION_LEVEL_NONE, tree.ACCESS_MODE_NONE)
			assert.False(t, th.hasPendingCharacteristics(), tc.sql)
		}
		// Unknown isolation enum is also rejected before publishing access mode.
		err := setTransactionCharacteristics(ses, &ExecCtx{reqCtx: t.Context(), ses: ses}, &tree.SetTransaction{
			CharacterList: []*tree.TransactionCharacteristic{
				{IsLevel: true, Isolation: tree.IsolationLevelType(99)},
				{IsLevel: false, Access: tree.ACCESS_MODE_READ_ONLY},
			},
		})
		assertNotSupported(t, "unknown isolation enum", err, "isolation level unknown")
		assertPending(t, tree.ISOLATION_LEVEL_NONE, tree.ACCESS_MODE_NONE)

		scalarSQL(t, ses, wire, "start transaction")
		active, readOnly := th.readOnlyMode()
		assert.True(t, active)
		assert.False(t, readOnly)
		scalarSQL(t, ses, wire, "rollback")

		// Pre-existing pending characteristics stay intact after rejection.
		scalarSQL(t, ses, wire, "set transaction isolation level repeatable read, read write")
		assertPending(t, tree.ISOLATION_LEVEL_REPEATABLE_READ, tree.ACCESS_MODE_READ_WRITE)
		for _, tc := range []struct{ sql, want string }{
			{"set transaction isolation level serializable, read only", "isolation level serializable"},
			{"set transaction read only, isolation level read uncommitted", "isolation level read uncommitted"},
		} {
			_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(tc.sql))
			assertNotSupported(t, tc.sql, err, tc.want)
			assertPending(t, tree.ISOLATION_LEVEL_REPEATABLE_READ, tree.ACCESS_MODE_READ_WRITE)
		}
		scalarSQL(t, ses, wire, "start transaction")
		active, readOnly = th.readOnlyMode()
		assert.True(t, active)
		assert.False(t, readOnly)
		scalarSQL(t, ses, wire, "rollback")
	})

	t.Run("session rejects unsupported mixed lists without mutating session defaults", func(t *testing.T) {
		defer scalarSQL(t, ses, wire, "set session transaction isolation level read committed, read write")
		freshSes, freshWire := newScalarSQLTestSession(t, 90)
		require.False(t, freshSes.isolationExplicit.Load())
		for _, tc := range []struct{ sql, want string }{
			{"set session transaction isolation level serializable, read only", "isolation level serializable"},
			{"set session transaction read only, isolation level read uncommitted", "isolation level read uncommitted"},
		} {
			_, err := scalarSQLRequest(t, freshSes, freshWire, COM_QUERY, []byte(tc.sql))
			assertNotSupported(t, tc.sql, err, tc.want)
			assert.False(t, freshSes.isolationExplicit.Load(), tc.sql)
			gotIso, err := freshSes.GetSessionSysVar("transaction_isolation")
			require.NoError(t, err)
			assert.Equal(t, "REPEATABLE-READ", gotIso, tc.sql)
			gotRO, err := freshSes.GetSessionSysVar("transaction_read_only")
			require.NoError(t, err)
			assert.Equal(t, int64(0), gotRO, tc.sql)
		}

		for _, tc := range []struct{ sql, want string }{
			{"set session transaction isolation level serializable, read only", "isolation level serializable"},
			{"set session transaction read only, isolation level read uncommitted", "isolation level read uncommitted"},
		} {
			_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(tc.sql))
			assertNotSupported(t, tc.sql, err, tc.want)
			for _, name := range []string{"transaction_isolation", "tx_isolation"} {
				gotIso, err := ses.GetSessionSysVar(name)
				require.NoError(t, err)
				assert.Equal(t, "READ-COMMITTED", gotIso, tc.sql)
			}
			for _, name := range []string{"transaction_read_only", "tx_read_only"} {
				gotRO, err := ses.GetSessionSysVar(name)
				require.NoError(t, err)
				assert.Equal(t, int64(0), gotRO, tc.sql)
			}
		}
		scalarSQL(t, ses, wire, "start transaction")
		active, readOnly := th.readOnlyMode()
		assert.True(t, active)
		assert.False(t, readOnly)
		scalarSQL(t, ses, wire, "rollback")
	})

	t.Run("global rejects unsupported mixed lists without persisting or mutating globals", func(t *testing.T) {
		ses.SetTenantInfo(getDefaultAccount())
		defer ses.SetTenantInfo(nil)
		defer scalarSQL(t, ses, wire, "set global transaction read write")
		bgPersistCalls = 0
		for _, tc := range []struct{ sql, want string }{
			{"set global transaction isolation level serializable, read only", "isolation level serializable"},
			{"set global transaction read only, isolation level read uncommitted", "isolation level read uncommitted"},
		} {
			_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(tc.sql))
			assertNotSupported(t, tc.sql, err, tc.want)
			assert.Zero(t, bgPersistCalls, tc.sql)
			gotIso, err := ses.GetGlobalSysVar("transaction_isolation")
			require.NoError(t, err)
			assert.Equal(t, globalIsoBefore, gotIso, tc.sql)
			gotRO, err := ses.GetGlobalSysVar("transaction_read_only")
			require.NoError(t, err)
			assert.Equal(t, globalROBefore, gotRO, tc.sql)
		}
	})

	t.Run("valid mixed controls apply both characteristics", func(t *testing.T) {
		for _, sql := range []string{
			"set transaction isolation level repeatable read, read only",
			"set transaction read only, isolation level repeatable read",
		} {
			scalarSQL(t, ses, wire, sql)
			assertPending(t, tree.ISOLATION_LEVEL_REPEATABLE_READ, tree.ACCESS_MODE_READ_ONLY)
			scalarSQL(t, ses, wire, "start transaction")
			active, readOnly := th.readOnlyMode()
			require.True(t, active)
			require.True(t, readOnly)
			scalarSQL(t, ses, wire, "rollback")
			require.False(t, th.hasPendingCharacteristics())
		}
	})

	t.Run("legacy duplicate-isolation lists stay compatible", func(t *testing.T) {
		ses.SetTenantInfo(getDefaultAccount())
		defer ses.SetTenantInfo(nil)
		bgPersistCalls = 0
		scalarSQL(t, ses, wire,
			"set global transaction isolation level read committed, read write, isolation level serializable, read only")
		require.Positive(t, bgPersistCalls)
		gotIso, err := ses.GetGlobalSysVar("transaction_isolation")
		require.NoError(t, err)
		require.Equal(t, globalIsoBefore, gotIso)
		gotRO, err := ses.GetGlobalSysVar("transaction_read_only")
		require.NoError(t, err)
		require.Equal(t, int64(1), gotRO)
		scalarSQL(t, ses, wire, "set global transaction read write")
		gotRO, err = ses.GetGlobalSysVar("transaction_read_only")
		require.NoError(t, err)
		require.Equal(t, int64(0), gotRO)
	})
}
