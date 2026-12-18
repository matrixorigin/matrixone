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

package frontend

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	txnclient "github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func newScalarSQLTestSession(t *testing.T, connID uint32) (*Session, *testConn) {
	t.Helper()
	ctrl := gomock.NewController(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
	eng.EXPECT().Nodes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()

	ws := mock_frontend.NewMockWorkspace(ctrl)
	ws.EXPECT().StartStatement().AnyTimes()
	ws.EXPECT().EndStatement().AnyTimes()
	ws.EXPECT().IncrStatementID(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	ws.EXPECT().IncrSQLCount().AnyTimes()
	ws.EXPECT().GetSQLCount().AnyTimes()
	ws.EXPECT().GetHaveDDL().Return(false).AnyTimes()
	ws.EXPECT().Readonly().Return(true).AnyTimes()
	ws.EXPECT().RollbackLastStatement(gomock.Any()).Return(nil).AnyTimes()
	ws.EXPECT().WriteOffset().Return(uint64(0)).AnyTimes()
	ws.EXPECT().GetSnapshotWriteOffset().Return(0).AnyTimes()
	ws.EXPECT().UpdateSnapshotWriteOffset().AnyTimes()
	ws.EXPECT().Adjust(gomock.Any()).Return(nil).AnyTimes()
	op := mock_frontend.NewMockTxnOperator(ctrl)
	op.EXPECT().GetWorkspace().Return(ws).AnyTimes()
	op.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
	op.EXPECT().TxnRef().Return(&txn.TxnMeta{}).AnyTimes()
	op.EXPECT().CheckLockTableBinds(gomock.Any()).Return(nil).AnyTimes()
	op.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
	op.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
	op.EXPECT().ExitRunSqlWithToken(gomock.Any()).AnyTimes()
	op.EXPECT().GetWaitActiveCost().Return(time.Duration(0)).AnyTimes()
	op.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
	op.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	op.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	op.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(op, nil).AnyTimes()

	const service = ""
	sv := &config.FrontendParameters{}
	sv.SetDefaultValues()
	pu := config.NewParameterUnit(sv, eng, txnClient, nil)
	setPu(service, pu)
	setSessionAlloc(service, NewLeakCheckAllocator())
	catalog.SetupDefines(service)
	testutil.SetupAutoIncrService(service)

	wire := &testConn{}
	conn, err := NewIOSession(wire, pu, service)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	proto := NewMysqlClientProtocol(service, connID, conn, 1024, sv)
	proto.SetCapability(CLIENT_PROTOCOL_41)
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	ses := NewSession(ctx, service, proto, nil)
	// Prepared execution reads the process's disttae catalog cache. The
	// transaction handler still uses the mocked engine for storage operations.
	pu.StorageEngine = &disttae.Engine{}
	t.Cleanup(ses.Close)
	proto.ses = ses
	initTestSessionSysVars(ses)
	ses.ruleCache = map[string]string{}
	seedRewriteRuleCacheProofForTest(ses)
	return ses, wire
}

func scalarSQLRequest(t *testing.T, ses *Session, wire *testConn, cmd CommandType, data []byte) ([][]byte, error) {
	t.Helper()
	wire.data = nil
	ec := &ExecCtx{reqCtx: defines.AttachAccountId(t.Context(), sysAccountID), ses: ses}
	defer ec.Close()
	resp, err := ExecRequest(ses, ec, &Request{cmd: cmd, data: data})
	if err != nil {
		return nil, err
	}
	if resp != nil && resp.category == ErrorResponse {
		return nil, resp.GetData().(error)
	}
	var packets [][]byte
	for buf := wire.data; len(buf) > 0; {
		require.GreaterOrEqual(t, len(buf), 4)
		n := int(buf[0]) | int(buf[1])<<8 | int(buf[2])<<16
		require.GreaterOrEqual(t, len(buf), 4+n)
		packets = append(packets, buf[4:4+n])
		buf = buf[4+n:]
	}
	return packets, nil
}

func scalarSQL(t *testing.T, ses *Session, wire *testConn, sql string) [][]byte {
	t.Helper()
	packets, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(sql))
	require.NoError(t, err, sql)
	return packets
}

func requireScalarText(t *testing.T, packets [][]byte, want string) {
	t.Helper()
	require.Len(t, packets, 5, "a one-column result contains one text row")
	require.Equal(t, append([]byte{byte(len(want))}, want...), packets[3])
}

func TestPreparedDoKeepsBothProtocolBindings(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 41)
	const sql = "do @a := ?, @b := ?"
	scalarSQL(t, ses, wire, "prepare d from '"+sql+"'")
	scalarSQL(t, ses, wire, "set @p = 11, @q = 22")
	scalarSQL(t, ses, wire, "execute d using @p, @q")
	require.Nil(t, ses.GetProc().GetPrepareParams())
	requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 11 and @b = 22"), "1")

	prepare, err := scalarSQLRequest(t, ses, wire, COM_STMT_PREPARE, []byte(sql))
	require.NoError(t, err)
	require.NotEmpty(t, prepare)
	require.GreaterOrEqual(t, len(prepare[0]), 5)
	stmtID := binary.LittleEndian.Uint32(prepare[0][1:5])
	payload := binary.LittleEndian.AppendUint32(nil, stmtID)
	payload = append(payload, 0, 1, 0, 0, 0, 0, 1) // flags, iteration count, null bitmap, new types
	payload = append(payload, byte(defines.MYSQL_TYPE_LONG), 0, byte(defines.MYSQL_TYPE_LONG), 0)
	payload = binary.LittleEndian.AppendUint32(payload, 33)
	payload = binary.LittleEndian.AppendUint32(payload, 44)
	_, err = scalarSQLRequest(t, ses, wire, COM_STMT_EXECUTE, payload)
	require.NoError(t, err)
	require.Nil(t, ses.GetProc().GetPrepareParams())
	requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 33 and @b = 44"), "1")
}

func TestDoRestoresAutocommitInOKPacket(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 43)
	scalarSQL(t, ses, wire, "set autocommit=0")
	optionBits := ses.GetTxnHandler().GetOptionBits()
	packets := scalarSQL(t, ses, wire, "do 1")
	require.Len(t, packets, 1)
	require.GreaterOrEqual(t, len(packets[0]), 7)
	require.Equal(t, []byte{0, 0, 0}, packets[0][:3], "OK header, affected rows and last insert ID")
	status := binary.LittleEndian.Uint16(packets[0][3:5])
	require.Zero(t, status&SERVER_STATUS_AUTOCOMMIT)
	require.Equal(t, optionBits, ses.GetTxnHandler().GetOptionBits())
}

func TestPreparedDoMigrationDatabase(t *testing.T) {
	for _, protocol := range []string{"sql", "binary"} {
		t.Run(protocol, func(t *testing.T) {
			ses, wire := newScalarSQLTestSession(t, 46)
			rt := &Routine{mc: newMigrateController()}
			rt.setSession(ses)
			ses.SetDatabaseName("a")
			const sql = "do @x := database()"
			name := "d"
			if protocol == "sql" {
				scalarSQL(t, ses, wire, "prepare d from '"+sql+"'")
			} else {
				packets, err := scalarSQLRequest(t, ses, wire, COM_STMT_PREPARE, []byte(sql))
				require.NoError(t, err)
				require.NotEmpty(t, packets)
				require.GreaterOrEqual(t, len(packets[0]), 5)
				name = GetPrepareStmtName(binary.LittleEndian.Uint32(packets[0][1:5]))
			}
			ses.SetTenantInfo(&TenantInfo{Tenant: GetDefaultTenant(), DefaultRole: moAdminRoleName})
			prepared, err := ses.GetPrepareStmt(t.Context(), name)
			require.NoError(t, err)
			require.Equal(t, "a", prepared.defaultDatabase)
			// No catalog is attached to the scalar fixture. Export from an
			// idle compiler so database defaults use the session fallback.
			ses.GetTxnCompileCtx().SetExecCtx(nil)
			snapshot := &query.MigrateConnFromResponse{}
			require.NoError(t, rt.migrateConnectionFrom(snapshot))
			require.Len(t, snapshot.PrepareStmts, 1)

			reject := func() {
				t.Helper()
				resp := &query.MigrateConnFromResponse{}
				require.ErrorIs(t, rt.migrateConnectionFrom(resp), moerr.GetOkExpectedNotSafeToStartTransfer())
				require.Empty(t, resp.PrepareStmts)
			}
			ses.SetDatabaseName("b")
			reject()
			ses.SetDatabaseName("a")
			prepared.remapDb = map[string]string{"a": "c"}
			reject()
			require.True(t, ses.RemovePrepareStmt(name))
			require.NoError(t, rt.migrateConnectionFrom(&query.MigrateConnFromResponse{}))
		})
	}
}

func TestDoRestoresSQLSelectLimit(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 47)
	ses.GetResponser().MysqlRrWr().(*MysqlProtocolImpl).SetCapability(CLIENT_PROTOCOL_41 | CLIENT_MULTI_STATEMENTS | CLIENT_MULTI_RESULTS)
	scalarSQL(t, ses, wire, "set sql_select_limit = 1")
	scalarSQL(t, ses, wire, "prepare d from 'do 1'")
	const rows = "select 1 union all select 2 order by 1"
	requireScalarText(t, scalarSQL(t, ses, wire, rows), "1")
	packets := scalarSQL(t, ses, wire, "execute d; "+rows)
	require.NotEmpty(t, packets)
	requireScalarText(t, packets[1:], "1")
	const bad = "do @bad := st_point(1,2)"
	scalarSQL(t, ses, wire, "prepare bad from '"+bad+"'")
	for _, sql := range []string{bad, "execute bad"} {
		_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(sql))
		require.ErrorContains(t, err, "variable type")
		require.True(t, ses.GetProc().Base.SessionInfo.ApplySQLSelectLimit, sql)
	}
}

func scalarProcedureExec(t *testing.T, ctx context.Context, ses *Session) *backExec {
	t.Helper()
	back := ses.GetBackgroundExec(ctx).(*backExec)
	t.Cleanup(back.Close)
	// Use the same mocked storage as the client transaction handler.
	back.backSes.txnHandler.storage = ses.GetTxnHandler().GetStorage()
	return back
}

func TestProcedureExecuteReleasesBorrowers(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 48)
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	scalarSQL(t, ses, wire, "set @x=7")
	back := scalarProcedureExec(t, ctx, ses)
	require.NoError(t, back.Exec(ctx, "prepare pd from 'do @y := ?'"))
	prepared, err := ses.GetPrepareStmt(ctx, "pd")
	require.NoError(t, err)
	for range 5 {
		var proc *process.Process
		err = back.execWithProcessHook(ctx, "execute pd using @x", func(_ context.Context, p *process.Process) error {
			proc = p
			return nil
		})
		require.NoError(t, err)
		require.NotNil(t, proc)
		require.NotNil(t, prepared.userParams.vec, "the statement still owns its reusable buffer")
		require.Nil(t, proc.GetPrepareParams())
		require.Nil(t, proc.GetTypedPrepareParams())
		require.Empty(t, prepared.userParams.borrowers)
	}
	requireScalarText(t, scalarSQL(t, ses, wire, "select @y"), "7")
	require.NoError(t, back.Exec(ctx, "prepare bad from 'do @y := ?, @bad := st_point(1,2)'"))
	bad, err := ses.GetPrepareStmt(ctx, "bad")
	require.NoError(t, err)
	require.ErrorContains(t, back.Exec(ctx, "execute bad using @x"), "variable type")
	require.Empty(t, bad.userParams.borrowers)
}

func TestDoProcedureUserVariableScope(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 50)
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	scopes := []map[string]any{{"x": int64(2), "unset": int64(9)}}
	ctx = context.WithValue(ctx, defines.VarScopeKey{}, &scopes)
	ctx = context.WithValue(ctx, defines.InSp{}, true)
	scalarSQL(t, ses, wire, "set @x=7")
	back := scalarProcedureExec(t, ctx, ses)
	require.NoError(t, back.Exec(ctx, "do @direct := @x, @local := x, @absent := @unset"))
	require.NoError(t, back.Exec(ctx, "prepare pd from 'do @bound := ?, @mixed := @x + x'"))
	require.NoError(t, back.Exec(ctx, "execute pd using @x"))
	requireScalarText(t, scalarSQL(t, ses, wire, "select @direct = 7 and @local = 2 and @absent is null and @bound = 2 and @mixed = 9"), "1")
}

func TestDoProcedureSessionVariables(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 51)
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	ses.gSysVars.Set("time_zone", "+03:00")
	scopes := []map[string]any{{"time_zone": int64(2)}}
	ctx = context.WithValue(ctx, defines.VarScopeKey{}, &scopes)
	ctx = context.WithValue(ctx, defines.InSp{}, true)
	back := scalarProcedureExec(t, ctx, ses)

	for _, zone := range []string{"+02:00", "-03:00"} {
		scalarSQL(t, ses, wire, "set session time_zone = '"+zone+"', sql_mode = 'NO_ENGINE_SUBSTITUTION'")
		require.NoError(t, back.Exec(ctx, "do @g := @@global.time_zone, @s := @@session.time_zone, @mode := @@sql_mode, @local_tz := time_zone"))
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@g, '/', @s, '/', @mode, '/', @local_tz)"), "+03:00/"+zone+"/NO_ENGINE_SUBSTITUTION/2")
	}
}

func TestDoProcedureLastInsertID(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 54)
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	ctx = context.WithValue(ctx, defines.InSp{}, true)
	back := scalarProcedureExec(t, ctx, ses)

	ses.SetLastInsertID(47)
	require.NoError(t, back.Exec(ctx, "DO @id := LAST_INSERT_ID()"))
	requireScalarText(t, scalarSQL(t, ses, wire, "SELECT @id"), "47")
	require.Equal(t, uint64(47), ses.GetLastInsertID())

	ses.SetLastInsertID(49)
	require.NoError(t, back.Exec(ctx, "DO @id := LAST_INSERT_ID()"))
	requireScalarText(t, scalarSQL(t, ses, wire, "SELECT @id"), "49")
	// The registered function accepts zero arguments.
	require.Error(t, back.Exec(ctx, "DO @id := LAST_INSERT_ID(51)"))
	require.Equal(t, uint64(49), ses.GetLastInsertID())
}

func TestTransactionReadOnlyLegacyExport(t *testing.T) {
	const combinedModeSQL = `SET @d='C:\', SESSION "transaction_read_only"=DEFAULT, @c='#fff'`
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	tenant := &TenantInfo{Tenant: GetDefaultTenant(), DefaultRole: moAdminRoleName}

	for _, tc := range []struct {
		name, sql string
		binary    bool
	}{
		{name: "combined quote modes", sql: combinedModeSQL},
		{name: "session transaction", sql: "SET SESSION TRANSACTION READ ONLY"},
		{name: "binary prepared SET", sql: "SET SESSION transaction_read_only=1", binary: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, sourceWire := newScalarSQLTestSession(t, 55)
			source.SetTenantInfo(tenant)
			setProtocolVersionForTest(t, source.GetService(), defines.MORPCVersion21)
			source.gSysVars.Set(transactionReadOnlySystemVariable, int64(0))
			scalarSQL(t, source, sourceWire, "SET SESSION transaction_read_only=0")
			rt := &Routine{mc: newMigrateController()}
			rt.setSession(source)
			require.NoError(t, rt.migrateConnectionFromWithContext(ctx, &query.MigrateConnFromResponse{}))

			if tc.sql == combinedModeSQL {
				source.gSysVars.Set(transactionReadOnlySystemVariable, int64(1))
				scalarSQL(t, source, sourceWire, "SET SESSION sql_mode='ANSI_QUOTES,NO_BACKSLASH_ESCAPES'")
			}
			if tc.binary {
				packets, err := scalarSQLRequest(t, source, sourceWire, COM_STMT_PREPARE, []byte(tc.sql))
				require.NoError(t, err)
				require.NotEmpty(t, packets)
				require.GreaterOrEqual(t, len(packets[0]), 5)
				stmtID := binary.LittleEndian.Uint32(packets[0][1:5])
				id := binary.LittleEndian.AppendUint32(nil, stmtID)
				_, err = scalarSQLRequest(t, source, sourceWire, COM_STMT_EXECUTE, append(id, 0, 1, 0, 0, 0))
				require.NoError(t, err)
				_, err = scalarSQLRequest(t, source, sourceWire, COM_STMT_CLOSE, id)
				require.NoError(t, err)
				_, err = source.GetPrepareStmt(ctx, GetPrepareStmtName(stmtID))
				require.Error(t, err)
			} else {
				scalarSQL(t, source, sourceWire, tc.sql)
			}
			source.gSysVars.Set(transactionReadOnlySystemVariable, int64(0))
			requireScalarText(t, scalarSQL(t, source, sourceWire, "SELECT @@session.transaction_read_only"), "1")
			source.GetTxnCompileCtx().SetExecCtx(nil)

			var out query.MigrateConnFromResponse
			require.ErrorIs(t, rt.migrateConnectionFromWithContext(ctx, &out), moerr.GetOkExpectedNotSafeToStartTransfer())

			setProtocolVersionForTest(t, source.GetService(), defines.MORPCVersion22)
			out = query.MigrateConnFromResponse{}
			require.NoError(t, rt.migrateConnectionFromWithContext(ctx, &out))
			require.True(t, out.UserDefinedVarsExported)
			require.True(t, out.SystemVariablesExported)
			require.False(t, out.SystemVariablesReplayable)
			require.Empty(t, out.PrepareStmts)

			target, _ := newScalarSQLTestSession(t, 56)
			target.SetTenantInfo(tenant)
			target.gSysVars = source.gSysVars
			target.sesSysVars = target.gSysVars.Clone()
			value, err := target.GetSessionSysVar(transactionReadOnlySystemVariable)
			require.NoError(t, err)
			require.Equal(t, int64(0), value)
			require.NoError(t, Migrate(ctx, target, &query.MigrateConnToRequest{
				Principal:               out.Principal,
				LastInsertIDExported:    true,
				UserDefinedVars:         out.UserDefinedVars,
				UserDefinedVarsExported: true,
				SystemVariables:         out.SystemVariables,
				SystemVariablesExported: true,
			}))
			value, err = target.GetSessionSysVar(transactionReadOnlySystemVariable)
			require.NoError(t, err)
			require.Equal(t, int64(1), value)
		})
	}
}

func TestTransactionReadOnlyMigrationRequiresSnapshot(t *testing.T) {
	const defaultSQL = "set session transaction_read_only = default"
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	tenant := &TenantInfo{Tenant: GetDefaultTenant(), DefaultRole: moAdminRoleName}

	source, sourceWire := newScalarSQLTestSession(t, 52)
	source.SetTenantInfo(tenant)
	setProtocolVersionForTest(t, source.GetService(), defines.MORPCLatestVersion)
	source.gSysVars.Set(transactionReadOnlySystemVariable, int64(1))
	scalarSQL(t, source, sourceWire, defaultSQL)
	scalarSQL(t, source, sourceWire, "set @migration_marker = 7")
	requireScalarText(t, scalarSQL(t, source, sourceWire, "select @@session.transaction_read_only"), "1")
	source.GetTxnCompileCtx().SetExecCtx(nil)

	// The target inherits the intervening global write.
	source.gSysVars.Set(transactionReadOnlySystemVariable, int64(0))
	rt := &Routine{mc: newMigrateController()}
	rt.setSession(source)
	var out query.MigrateConnFromResponse
	require.NoError(t, rt.migrateConnectionFromWithContext(ctx, &out))
	require.True(t, out.SystemVariablesExported)
	require.False(t, out.SystemVariablesReplayable)
	require.Len(t, out.UserDefinedVars, 1)

	target, _ := newScalarSQLTestSession(t, 53)
	target.SetTenantInfo(tenant)
	target.gSysVars = source.gSysVars
	target.sesSysVars = target.gSysVars.Clone()
	req := &query.MigrateConnToRequest{Principal: out.Principal, LastInsertIDExported: true}
	for _, exported := range []bool{false, true} {
		req.UserDefinedVarsExported = exported
		if exported {
			req.UserDefinedVars = out.UserDefinedVars
		}
		for _, stmt := range []string{defaultSQL, "set local tx_read_only = 0 + 1"} {
			req.SetVarStmts = []string{stmt}
			require.ErrorIs(t, Migrate(ctx, target, req), moerr.GetOkExpectedNotSafeToStartTransfer(), stmt)
			value, err := target.GetSessionSysVar(transactionReadOnlySystemVariable)
			require.NoError(t, err)
			require.Equal(t, int64(0), value)
		}
	}
	req.SetVarStmts = []string{"set session transaction_read_only = 0"}
	require.NoError(t, Migrate(ctx, target, req))

	req.SetVarStmts = []string{defaultSQL}
	req.SystemVariablesExported = true
	req.SystemVariables = out.SystemVariables
	require.NoError(t, Migrate(ctx, target, req))
	global, err := target.GetGlobalSysVar(transactionReadOnlySystemVariable)
	require.NoError(t, err)
	require.Equal(t, int64(0), global)
	session, err := target.GetSessionSysVar(transactionReadOnlySystemVariable)
	require.NoError(t, err)
	require.Equal(t, int64(1), session)
}

func TestMigrationPreservesInheritedTransactionReadOnly(t *testing.T) {
	for _, tc := range []struct {
		name     string
		from, to int64
	}{
		{"read_only_to_writable", 1, 0},
		{"writable_to_read_only", 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), sysAccountID)
			tenant := &TenantInfo{Tenant: GetDefaultTenant(), DefaultRole: moAdminRoleName}
			source, _ := newScalarSQLTestSession(t, 57)
			source.SetTenantInfo(tenant)
			seedRewriteRuleCacheProofForTest(source)
			source.gSysVars.Set(transactionReadOnlySystemVariable, tc.from)
			require.NoError(t, source.initSystemVariablesFromGlobal(ctx, source.gSysVars))
			source.gSysVars.Set(transactionReadOnlySystemVariable, tc.to)

			rt := &Routine{mc: newMigrateController()}
			rt.setSession(source)
			setProtocolVersionForTest(t, source.GetService(), defines.MORPCVersion21)
			require.ErrorIs(t, rt.migrateConnectionFromWithContext(ctx, &query.MigrateConnFromResponse{}),
				moerr.GetOkExpectedNotSafeToStartTransfer())

			setProtocolVersionForTest(t, source.GetService(), defines.MORPCVersion22)
			var out query.MigrateConnFromResponse
			require.NoError(t, rt.migrateConnectionFromWithContext(ctx, &out))
			require.False(t, out.SystemVariablesReplayable)
			target, _ := newScalarSQLTestSession(t, 58)
			target.SetTenantInfo(tenant)
			require.NoError(t, target.initSystemVariablesFromGlobal(ctx, source.gSysVars))
			value, err := target.GetSessionSysVar(transactionReadOnlySystemVariable)
			require.NoError(t, err)
			require.Equal(t, tc.to, value)
			restoreMigrationTestSnapshot(t, ctx, target, &out)
			value, err = target.GetSessionSysVar(transactionReadOnlySystemVariable)
			require.NoError(t, err)
			require.Equal(t, tc.from, value)
			readOnly, err := sessionTransactionReadOnly(&ExecCtx{ses: target})
			require.NoError(t, err)
			require.Equal(t, tc.from == 1, readOnly)
		})
	}
}

func TestMigrationPreservesInheritedTransactionIsolation(t *testing.T) {
	for _, tc := range []struct {
		from, to   string
		want, next txn.TxnIsolation
	}{
		{"REPEATABLE-READ", "READ-COMMITTED", txn.TxnIsolation_SI, txn.TxnIsolation_RC},
		{"READ-COMMITTED", "REPEATABLE-READ", txn.TxnIsolation_RC, txn.TxnIsolation_SI},
	} {
		t.Run(tc.from+"_to_"+tc.to, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), sysAccountID)
			tenant := &TenantInfo{Tenant: GetDefaultTenant(), DefaultRole: moAdminRoleName}
			stubGlobalSysVarPersistence(t,
				sysVarSet{transactionIsolationSystemVariable, tc.from},
				sysVarSet{transactionIsolationSystemVariableAlias, tc.from},
				sysVarSet{transactionIsolationSystemVariable, tc.to},
				sysVarSet{transactionIsolationSystemVariableAlias, tc.to},
			)
			admin, adminWire := newScalarSQLTestSession(t, 57)
			admin.SetTenantInfo(tenant)
			scalarSQL(t, admin, adminWire, "SET GLOBAL transaction_isolation='"+tc.from+"'")
			source, wire := newScalarSQLTestSession(t, 58)
			source.SetTenantInfo(tenant)
			require.NoError(t, source.initSystemVariablesFromGlobal(ctx, admin.gSysVars))
			scalarSQL(t, source, wire, "SET SESSION transaction_read_only=0")
			scalarSQL(t, admin, adminWire, "SET GLOBAL transaction_isolation='"+tc.to+"'")
			requireScalarText(t, scalarSQL(t, source, wire, "SELECT @@session.transaction_isolation"), tc.from)

			rt := &Routine{mc: newMigrateController()}
			rt.setSession(source)
			setProtocolVersionForTest(t, source.GetService(), defines.MORPCVersion21)
			require.ErrorIs(t, rt.migrateConnectionFromWithContext(ctx, &query.MigrateConnFromResponse{}),
				moerr.GetOkExpectedNotSafeToStartTransfer())

			setProtocolVersionForTest(t, source.GetService(), defines.MORPCVersion22)
			var out query.MigrateConnFromResponse
			require.NoError(t, rt.migrateConnectionFromWithContext(ctx, &out))
			require.False(t, out.SystemVariablesReplayable)
			target, targetWire := newScalarSQLTestSession(t, 59)
			target.SetTenantInfo(tenant)
			require.NoError(t, target.initSystemVariablesFromGlobal(ctx, admin.gSysVars))
			checkSQL := func(want string) {
				target.ruleCache = map[string]string{}
				seedRewriteRuleCacheProofForTest(target)
				requireScalarText(t, scalarSQL(t, target, targetWire, "SELECT @@session.transaction_isolation"), want)
			}
			checkTxn := func(want txn.TxnIsolation) {
				// Use the real transaction client so the assertion observes the
				// isolation passed to New, rather than just the session setting.
				service := target.GetService()
				defer moruntime.SetupServiceBasedRuntime(service, moruntime.ServiceRuntime(service))
				txnclient.RunTxnTests(func(client txnclient.TxnClient, _ rpc.TxnSender) {
					pu := getPu(service)
					old := pu.TxnClient
					pu.TxnClient = client
					defer func() { pu.TxnClient = old }()
					handler := target.GetTxnHandler()
					handler.mu.Lock()
					err := handler.createTxnOpUnsafe(&ExecCtx{reqCtx: ctx, ses: target})
					op := handler.txnOp
					handler.txnOp = nil
					handler.mu.Unlock()
					require.NoError(t, err)
					require.NotNil(t, op)
					defer func() { require.NoError(t, op.Rollback(ctx)) }()
					require.Equal(t, want, op.Txn().Isolation)
				})
			}
			checkSQL(tc.to)
			checkTxn(tc.next)
			restoreMigrationTestSnapshot(t, ctx, target, &out)
			checkSQL(tc.from)
			checkTxn(tc.want)
		})
	}
}

func TestMigrationGlobalSetRequiresTypedState(t *testing.T) {
	for _, tc := range []struct {
		name, statement string
		readOnly        string
	}{
		{"standalone", "SET GLOBAL connect_timeout=30", "1"},
		{"mixed", "SET SESSION transaction_read_only=0, GLOBAL connect_timeout=30", "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), sysAccountID)
			tenant := &TenantInfo{Tenant: GetDefaultTenant(), DefaultRole: moAdminRoleName}
			bh := stubGlobalSysVarPersistence(t, sysVarSet{"connect_timeout", int64(30)}, sysVarSet{"connect_timeout", int64(60)})
			source, wire := newScalarSQLTestSession(t, 60)
			source.SetTenantInfo(tenant)
			scalarSQL(t, source, wire, "SET SESSION transaction_read_only=1")
			scalarSQL(t, source, wire, tc.statement)
			rt := &Routine{mc: newMigrateController()}
			rt.setSession(source)
			setProtocolVersionForTest(t, source.GetService(), defines.MORPCVersion21)
			require.ErrorIs(t, rt.migrateConnectionFromWithContext(ctx, &query.MigrateConnFromResponse{}),
				moerr.GetOkExpectedNotSafeToStartTransfer())

			admin, adminWire := newScalarSQLTestSession(t, 61)
			admin.SetTenantInfo(tenant)
			admin.gSysVars = source.gSysVars
			scalarSQL(t, admin, adminWire, "SET GLOBAL connect_timeout=60")
			setProtocolVersionForTest(t, source.GetService(), defines.MORPCVersion22)
			var out query.MigrateConnFromResponse
			require.NoError(t, rt.migrateConnectionFromWithContext(ctx, &out))
			require.False(t, out.SystemVariablesReplayable)
			target, targetWire := newScalarSQLTestSession(t, 62)
			target.SetTenantInfo(tenant)
			target.gSysVars = admin.gSysVars
			scalarSQL(t, target, targetWire, "SET SESSION transaction_read_only=1")
			persisted := len(bh.executedSQLs)
			checkTarget := func(readOnly string) {
				target.ruleCache = map[string]string{}
				seedRewriteRuleCacheProofForTest(target)
				requireScalarText(t, scalarSQL(t, target, targetWire, "SELECT @@session.transaction_read_only"), readOnly)
				requireScalarText(t, scalarSQL(t, target, targetWire, "SELECT @@global.connect_timeout"), "60")
			}
			for _, typedUserVars := range []bool{false, true} {
				require.ErrorIs(t, Migrate(ctx, target, &query.MigrateConnToRequest{
					Principal: out.Principal, LastInsertIDExported: true,
					UserDefinedVarsExported: typedUserVars,
					SetVarStmts:             []string{tc.statement},
				}), moerr.GetOkExpectedNotSafeToStartTransfer())
				checkTarget("1")
			}
			restoreMigrationTestSnapshot(t, ctx, target, &out)
			checkTarget(tc.readOnly)
			require.Len(t, bh.executedSQLs, persisted, "target must never execute catalog writes")
		})
	}
}

func restoreMigrationTestSnapshot(t *testing.T, ctx context.Context, target *Session, snapshot *query.MigrateConnFromResponse) {
	t.Helper()
	require.True(t, snapshot.UserDefinedVarsExported)
	require.True(t, snapshot.SystemVariablesExported)
	require.NoError(t, Migrate(ctx, target, &query.MigrateConnToRequest{
		Principal: snapshot.Principal, LastInsertIDExported: true,
		UserDefinedVarsExported: true, UserDefinedVars: snapshot.UserDefinedVars,
		SystemVariablesExported: true, SystemVariables: snapshot.SystemVariables,
		UserDefinedVarsReplayable: snapshot.UserDefinedVarsReplayable,
		SystemVariablesReplayable: snapshot.SystemVariablesReplayable,
	}))
}

func TestMigrationSetRequiresEvaluatedState(t *testing.T) {
	for _, tc := range []struct {
		name, statement, observable, want string
		globalsBefore, globalsAfter       map[string]any
	}{
		{
			name:       "global_read_in_mixed_assignment",
			statement:  "SET @saved=@@global.transaction_read_only, SESSION transaction_read_only=0",
			observable: "SELECT CONCAT(@saved, ',', @@session.transaction_read_only)", want: "1,0",
			globalsBefore: map[string]any{transactionReadOnlySystemVariable: int64(1)},
			globalsAfter:  map[string]any{transactionReadOnlySystemVariable: int64(0)},
		},
		{
			name:       "isolation_default",
			statement:  "SET SESSION transaction_isolation=DEFAULT",
			observable: "SELECT @@session.transaction_isolation", want: "READ-COMMITTED",
			globalsBefore: map[string]any{transactionIsolationSystemVariable: "READ-COMMITTED"},
			globalsAfter:  map[string]any{transactionIsolationSystemVariable: "REPEATABLE-READ"},
		},
		{
			name:          "names_default_in_mixed_assignment",
			statement:     "SET @marker=17, NAMES DEFAULT",
			observable:    "SELECT CONCAT(@marker, ',', @@session.character_set_client, ',', @@session.collation_connection)",
			want:          "17,utf8mb4,utf8mb4_general_ci",
			globalsBefore: map[string]any{"character_set_server": "utf8mb4", "collation_server": "utf8mb4_general_ci"},
			globalsAfter:  map[string]any{"character_set_server": "utf8mb4", "collation_server": "utf8mb4_0900_ai_ci"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), sysAccountID)
			tenant := &TenantInfo{Tenant: GetDefaultTenant(), DefaultRole: moAdminRoleName}
			source, sourceWire := newScalarSQLTestSession(t, 59)
			source.SetTenantInfo(tenant)
			seedRewriteRuleCacheProofForTest(source)
			scalarSQL(t, source, sourceWire, "SET SESSION transaction_read_only=0")
			for name, value := range tc.globalsBefore {
				source.gSysVars.Set(name, value)
			}
			scalarSQL(t, source, sourceWire, tc.statement)
			requireScalarText(t, scalarSQL(t, source, sourceWire, tc.observable), tc.want)
			for name, value := range tc.globalsAfter {
				source.gSysVars.Set(name, value)
			}
			rt := &Routine{mc: newMigrateController()}
			rt.setSession(source)
			setProtocolVersionForTest(t, source.GetService(), defines.MORPCVersion21)
			require.ErrorIs(t, rt.migrateConnectionFromWithContext(ctx, &query.MigrateConnFromResponse{}),
				moerr.GetOkExpectedNotSafeToStartTransfer())
			setProtocolVersionForTest(t, source.GetService(), defines.MORPCVersion22)
			var out query.MigrateConnFromResponse
			require.NoError(t, rt.migrateConnectionFromWithContext(ctx, &out))

			target, targetWire := newScalarSQLTestSession(t, 60)
			target.SetTenantInfo(tenant)
			require.NoError(t, target.initSystemVariablesFromGlobal(ctx, source.gSysVars))
			require.ErrorIs(t, Migrate(ctx, target, &query.MigrateConnToRequest{
				Principal: out.Principal, LastInsertIDExported: true,
				SetVarStmts: []string{tc.statement},
			}), moerr.GetOkExpectedNotSafeToStartTransfer())
			restoreMigrationTestSnapshot(t, ctx, target, &out)
			target.ruleCache = map[string]string{}
			seedRewriteRuleCacheProofForTest(target)
			requireScalarText(t, scalarSQL(t, target, targetWire, tc.observable), tc.want)
		})
	}
}

func TestMigrationPreservesNextTransactionIsolationLifetime(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pending bool
	}{{"pending", true}, {"consumed", false}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), sysAccountID)
			tenant := &TenantInfo{Tenant: GetDefaultTenant(), DefaultRole: moAdminRoleName}
			source, wire := newScalarSQLTestSession(t, 61)
			source.SetTenantInfo(tenant)
			seedRewriteRuleCacheProofForTest(source)
			scalarSQL(t, source, wire, "SET SESSION transaction_read_only=0")
			scalarSQL(t, source, wire, "SET SESSION transaction_isolation='REPEATABLE-READ'")
			scalarSQL(t, source, wire, "SET @@transaction_isolation='READ-COMMITTED'")
			if !tc.pending {
				scalarSQL(t, source, wire, "START TRANSACTION")
				scalarSQL(t, source, wire, "COMMIT")
			}
			isolation, pending := source.GetTxnHandler().nextTxnIsolationSnapshot()
			require.Equal(t, tc.pending, pending)

			rt := &Routine{mc: newMigrateController()}
			rt.setSession(source)
			setProtocolVersionForTest(t, source.GetService(), defines.MORPCVersion21)
			require.ErrorIs(t, rt.migrateConnectionFromWithContext(ctx, &query.MigrateConnFromResponse{}),
				moerr.GetOkExpectedNotSafeToStartTransfer())
			setProtocolVersionForTest(t, source.GetService(), defines.MORPCVersion22)
			var out query.MigrateConnFromResponse
			require.NoError(t, rt.migrateConnectionFromWithContext(ctx, &out))
			require.False(t, out.SystemVariablesReplayable)
			target, targetWire := newScalarSQLTestSession(t, 62)
			target.SetTenantInfo(tenant)
			restoreMigrationTestSnapshot(t, ctx, target, &out)
			restored, pending := target.GetTxnHandler().nextTxnIsolationSnapshot()
			require.Equal(t, tc.pending, pending)
			if pending {
				require.Equal(t, txn.TxnIsolation_RC, isolation)
				require.Equal(t, isolation, restored)
			}
			target.ruleCache = map[string]string{}
			seedRewriteRuleCacheProofForTest(target)
			scalarSQL(t, target, targetWire, "START TRANSACTION")
			scalarSQL(t, target, targetWire, "COMMIT")
			_, pending = target.GetTxnHandler().nextTxnIsolationSnapshot()
			require.False(t, pending)
		})
	}
}

func TestDoUsesLiveConnectionID(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 44)
	require.False(t, ses.hasUnreplayableMigrationUserVars())
	require.Len(t, scalarSQL(t, ses, wire, "do @id := connection_id()"), 1)
	require.True(t, ses.hasUnreplayableMigrationUserVars())
	requireScalarText(t, scalarSQL(t, ses, wire, "select @id"), "44")
	requireScalarText(t, scalarSQL(t, ses, wire, "select @id = connection_id()"), "1")
}

func TestDoDiscardsGeometryAndReleasesAssignmentBatches(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 45)
	require.Len(t, scalarSQL(t, ses, wire, "do st_point(1,2), repeat('z', 32768)"), 1)
	require.Empty(t, ses.GetResultBatches())
	require.Len(t, scalarSQL(t, ses, wire, "do @s := repeat('q', 32768)"), 1)
	require.Empty(t, ses.GetResultBatches())
	requireScalarText(t, scalarSQL(t, ses, wire, "select length(@s)"), "32768")

	_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte("do @bad := st_point(1,2)"))
	require.ErrorContains(t, err, "variable type")
	require.Empty(t, ses.GetResultBatches(), "assignment conversion errors must release captured batches")
}

func TestTextDoRejectsUnboundParameters(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 49)
	scalarSQL(t, ses, wire, "set @x = 7")
	for _, sql := range []string{"do ?", "do @x := ?", "do @x := 8, coalesce(?, 1)"} {
		t.Run(sql, func(t *testing.T) {
			_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(sql))
			var sqlErr *moerr.Error
			require.ErrorAs(t, err, &sqlErr)
			require.Equal(t, moerr.ER_PARSE_ERROR, sqlErr.MySQLCode())
		})
	}
	scalarSQL(t, ses, wire, "do '?'")
	requireScalarText(t, scalarSQL(t, ses, wire, "select @x"), "7")
}

func TestBorrowedDoRejectsUnboundParametersBeforeAssignments(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 49)
	scalarSQL(t, ses, wire, "SET @x=7")
	ctx := &ExecCtx{reqCtx: t.Context(), ses: ses}
	defer ctx.Close()
	for _, expression := range []string{"coalesce(?, 1)", "(select coalesce(?, 1))"} {
		stmts, err := parseStoredProcedureBody(t.Context(), ses,
			"begin do @x := 8, "+expression+"; do @x := '?'; end", "")
		require.NoError(t, err)
		t.Cleanup(func() { freeStatements(stmts) })
		body := stmts[0].(*tree.CompoundStmt)
		stmt := body.Stmts[0].(*tree.Do)
		var sqlErr *moerr.Error
		require.ErrorAs(t, executeDo(ses, ctx, stmt), &sqlErr)
		require.Equal(t, moerr.ER_PARSE_ERROR, sqlErr.MySQLCode())
		requireScalarText(t, scalarSQL(t, ses, wire, "SELECT @x"), "7")
		require.False(t, doHasParameterMarkers(body.Stmts[1].(*tree.Do)))
	}
}

func TestDerivedAutocommitRestoresBothMasks(t *testing.T) {
	th := &TxnHandler{optionBits: OPTION_NOT_AUTOCOMMIT | OPTION_BEGIN, serverStatus: uint32(SERVER_STATUS_IN_TRANS)}
	options, status := th.optionBits, th.serverStatus
	func() {
		defer th.withDerivedAutocommit()()
		require.Equal(t, uint32(OPTION_AUTOCOMMIT), th.GetOptionBits())
		require.NotZero(t, th.GetServerStatus()&SERVER_STATUS_AUTOCOMMIT)
		th.SetServerStatus(SERVER_MORE_RESULTS_EXISTS)
	}()
	require.Equal(t, options, th.optionBits)
	require.Equal(t, status, th.serverStatus)
}

func TestPreparedDoMigrationSQLMode(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(map[bool]string{false: "same", true: "changed"}[changed], func(t *testing.T) {
			ses, wire := newScalarSQLTestSession(t, 48)
			rt := &Routine{mc: newMigrateController()}
			rt.setSession(ses)
			scalarSQL(t, ses, wire, "set sql_mode=''")
			packets, err := scalarSQLRequest(t, ses, wire, COM_STMT_PREPARE, []byte(`do @x := 'a\nb'`))
			require.NoError(t, err)
			require.NotEmpty(t, packets)
			require.GreaterOrEqual(t, len(packets[0]), 5)
			id := binary.LittleEndian.Uint32(packets[0][1:5])
			payload := append(binary.LittleEndian.AppendUint32(nil, id), 0, 1, 0, 0, 0)
			check := func() {
				t.Helper()
				_, err := scalarSQLRequest(t, ses, wire, COM_STMT_EXECUTE, payload)
				require.NoError(t, err)
				requireScalarText(t, scalarSQL(t, ses, wire, "select hex(@x)"), "610A62")
			}
			check()
			scalarSQL(t, ses, wire, "set @x=null")
			if changed {
				scalarSQL(t, ses, wire, "set sql_mode='NO_BACKSLASH_ESCAPES'")
			}
			ses.SetTenantInfo(&TenantInfo{Tenant: GetDefaultTenant(), DefaultRole: moAdminRoleName})
			ses.GetTxnCompileCtx().SetExecCtx(nil)
			snapshot := &query.MigrateConnFromResponse{}
			err = rt.migrateConnectionFrom(snapshot)
			if changed {
				require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
				require.Empty(t, snapshot.PrepareStmts)
			} else {
				require.NoError(t, err)
				require.Len(t, snapshot.PrepareStmts, 1)
				st := snapshot.PrepareStmts[0]
				require.True(t, ses.RemovePrepareStmt(st.Name))
				require.NoError(t, newPrepareStmtMigration(st.Name, st.SQL, st.ParamTypes).Migrate(defines.AttachAccountId(t.Context(), sysAccountID), ses))
			}
			check()
		})
	}
}

func TestPreparedDoMigrationInheritedMode(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	initSession := func(s *Session, mode string) {
		s.gSysVars.mp["sql_mode"] = mode
		s.sesSysVars = s.gSysVars.Clone()
		s.SetTenantInfo(&TenantInfo{Tenant: GetDefaultTenant(), DefaultRole: moAdminRoleName})
	}
	source, wire := newScalarSQLTestSession(t, 49)
	initSession(source, "")
	rt := &Routine{mc: newMigrateController()}
	rt.setSession(source)
	packets, err := scalarSQLRequest(t, source, wire, COM_STMT_PREPARE, []byte(`do @x := 'a\nb'`))
	require.NoError(t, err)
	require.NotEmpty(t, packets)
	require.GreaterOrEqual(t, len(packets[0]), 5)
	id := binary.LittleEndian.Uint32(packets[0][1:5])
	source.GetTxnCompileCtx().SetExecCtx(nil)
	t.Run("legacy source", func(t *testing.T) {
		setProtocolVersionForTest(t, source.GetService(), defines.MORPCVersion21)
		require.ErrorIs(t, rt.migrateConnectionFrom(&query.MigrateConnFromResponse{}), moerr.GetOkExpectedNotSafeToStartTransfer())
	})
	legacy := &query.MigrateConnFromResponse{}
	require.ErrorIs(t, rt.migrateConnectionFromActionWithCapabilities(ctx, query.MigrateConnFromAction_MigrateConnFromExport, true, true, legacy, false), moerr.GetOkExpectedNotSafeToStartTransfer())
	require.Empty(t, legacy.PrepareStmts)
	out := &query.MigrateConnFromResponse{}
	require.NoError(t, rt.migrateConnectionFrom(out))
	require.True(t, out.SystemVariablesExported)
	require.Len(t, out.PrepareStmts, 1)
	require.Equal(t, int64(defines.MORPCVersion22), out.PrepareStmts[0].RequiredProtocolVersion)

	// Restoring the privilege-cache controls invalidates the target's
	// rewrite cache. Supply the empty catalog read required by PREPARE.
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[getSqlForInheritedRoleIDsForRuleCache(0)] = newMrsForInheritedRoleIdOfRoleId(nil)
	bh.sql2result[getSqlForRoleRulesOfRoleIDs([]int64{0})] = newMrsForRewriteRules(nil)
	stub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer stub.Reset()
	target, targetWire := newScalarSQLTestSession(t, 50)
	initSession(target, "NO_BACKSLASH_ESCAPES")
	require.NotEqual(t, sessionSQLModeForParser(source), sessionSQLModeForParser(target))
	require.NoError(t, Migrate(ctx, target, &query.MigrateConnToRequest{
		Principal: out.Principal, LastInsertIDExported: true,
		SystemVariablesExported: true, SystemVariables: out.SystemVariables, PrepareStmts: out.PrepareStmts,
	}))
	payload := append(binary.LittleEndian.AppendUint32(nil, id), 0, 1, 0, 0, 0)
	_, err = scalarSQLRequest(t, target, targetWire, COM_STMT_EXECUTE, payload)
	require.NoError(t, err)
	requireScalarText(t, scalarSQL(t, target, targetWire, "select hex(@x)"), "610A62")

	for _, test := range []struct {
		name       string
		autocommit bool
		withHandle bool
	}{
		{name: "autocommit off with handle", withHandle: true},
		{name: "autocommit off without handle"},
		{name: "autocommit on with handle", autocommit: true, withHandle: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			source, wire := newScalarSQLTestSession(t, 51)
			initSession(source, "")
			if test.withHandle {
				_, err := scalarSQLRequest(t, source, wire, COM_STMT_PREPARE, []byte("DO 1"))
				require.NoError(t, err)
			}
			wantValue, wantStatus := int8(1), uint16(SERVER_STATUS_AUTOCOMMIT)
			if !test.autocommit {
				scalarSQL(t, source, wire, "SET SESSION autocommit=0")
				wantValue, wantStatus = 0, 0
			}
			source.GetTxnCompileCtx().SetExecCtx(nil)
			sourceHandler := source.GetTxnHandler()
			require.False(t, sourceHandler.InActiveTxn())
			require.Equal(t, wantStatus, sourceHandler.GetServerStatus()&SERVER_STATUS_AUTOCOMMIT)
			require.NoError(t, sourceHandler.setNextTxnIsolation(ctx, txn.TxnIsolation_RC, false))
			source.markMigrationSystemVarReplayable(migrationNextTxnIsolationKey, false)
			routine := &Routine{mc: newMigrateController()}
			routine.setSession(source)
			var snapshot query.MigrateConnFromResponse
			require.NoError(t, routine.migrateConnectionFrom(&snapshot))
			require.True(t, snapshot.SystemVariablesExported)
			require.True(t, snapshot.UserDefinedVarsExported)
			if test.withHandle {
				require.Len(t, snapshot.PrepareStmts, 1)
			} else {
				require.Empty(t, snapshot.PrepareStmts)
			}

			target, targetWire := newScalarSQLTestSession(t, 52)
			initSession(target, "")
			require.NoError(t, Migrate(ctx, target, &query.MigrateConnToRequest{
				DB: snapshot.DB, Principal: snapshot.Principal, LastInsertIDExported: true,
				SystemVariablesExported: true, SystemVariables: snapshot.SystemVariables,
				SystemVariablesReplayable: snapshot.SystemVariablesReplayable,
				UserDefinedVarsExported:   true, UserDefinedVars: snapshot.UserDefinedVars,
				UserDefinedVarsReplayable: snapshot.UserDefinedVarsReplayable,
				PrepareStmts:              snapshot.PrepareStmts,
			}))
			value, err := target.GetSessionSysVar("autocommit")
			require.NoError(t, err)
			require.Equal(t, wantValue, value)
			handler := target.GetTxnHandler()
			require.False(t, handler.InActiveTxn())
			require.False(t, handler.InMultiStmtTransactionMode())
			require.Equal(t, wantStatus, handler.GetServerStatus()&SERVER_STATUS_AUTOCOMMIT)
			isolation, pending := handler.nextTxnIsolationSnapshot()
			require.True(t, pending)
			require.Equal(t, txn.TxnIsolation_RC, isolation)

			ec := &ExecCtx{reqCtx: ctx, ses: target}
			defer ec.Close()
			resp, err := ExecRequest(target, ec, &Request{cmd: COM_PING, data: []byte{}})
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.Equal(t, OkResponse, resp.category)
			require.Equal(t, wantStatus, resp.GetStatus()&SERVER_STATUS_AUTOCOMMIT)

			if !test.autocommit {
				requireScalarText(t, scalarSQL(t, target, targetWire, "SELECT 1"), "1")
				require.True(t, handler.InActiveTxn())
				require.True(t, handler.InMultiStmtTransactionMode())
				_, pending := handler.nextTxnIsolationSnapshot()
				require.False(t, pending)
				scalarSQL(t, target, targetWire, "ROLLBACK")
			}
		})
	}
}

func TestProcedureStoredSQLModeMigrationGate(t *testing.T) {
	ctx := context.Background()
	initSession := func(s *Session, mode string) {
		s.gSysVars.mp["sql_mode"] = mode
		s.sesSysVars = s.gSysVars.Clone()
		s.SetTenantInfo(&TenantInfo{Tenant: GetDefaultTenant(), DefaultRole: moAdminRoleName})
	}
	t.Run("ordinary non-DO handle exports with zero required version", func(t *testing.T) {
		source, wire := newScalarSQLTestSession(t, 53)
		initSession(source, "ANSI_QUOTES")
		_, err := scalarSQLRequest(t, source, wire, COM_STMT_PREPARE, []byte("SELECT 1"))
		require.NoError(t, err)
		source.GetTxnCompileCtx().SetExecCtx(nil)
		stmts, notReplayable := source.getPrepareStmtsForMigration()
		require.False(t, notReplayable)
		require.Len(t, stmts, 1)
		require.False(t, stmts[0].storedSQLMode)
		rt := &Routine{mc: newMigrateController()}
		rt.setSession(source)
		out := &query.MigrateConnFromResponse{}
		require.NoError(t, rt.migrateConnectionFromWithContext(ctx, out))
		require.Len(t, out.PrepareStmts, 1)
		require.Zero(t, out.PrepareStmts[0].RequiredProtocolVersion)
	})
	t.Run("storedSQLMode handle stays on source even when mode matches", func(t *testing.T) {
		for _, sql := range []string{"SELECT 1", "DO 1"} {
			t.Run(sql, func(t *testing.T) {
				source, wire := newScalarSQLTestSession(t, 54)
				initSession(source, "ANSI_QUOTES")
				_, err := scalarSQLRequest(t, source, wire, COM_STMT_PREPARE, []byte(sql))
				require.NoError(t, err)
				source.GetTxnCompileCtx().SetExecCtx(nil)
				stmts, notReplayable := source.getPrepareStmtsForMigration()
				require.False(t, notReplayable)
				require.Len(t, stmts, 1)
				stmts[0].storedSQLMode = true
				stmts[0].schedulingSQLMode = sessionSQLModeForParser(source)
				rt := &Routine{mc: newMigrateController()}
				rt.setSession(source)
				require.ErrorIs(t, rt.migrateConnectionFromWithContext(ctx, &query.MigrateConnFromResponse{}),
					moerr.GetOkExpectedNotSafeToStartTransfer())
			})
		}
	})
	t.Run("prepareStringUsesStoredSQLMode distinguishes DO and stored-mode DO parse errors from non-DO", func(t *testing.T) {
		require.True(t, prepareStringUsesStoredSQLMode(ctx, &tree.PrepareString{Sql: `do @v := 'x\'`}, 1, "NO_BACKSLASH_ESCAPES", ""))
		require.True(t, prepareStringUsesStoredSQLMode(ctx, &tree.PrepareString{Sql: `do @v := (select "a-1" from t)`}, 1, "ANSI_QUOTES", ""))
		// Reverse-mode DO parse errors and multi-statement splits must stay on stored mode so caller rules cannot accept them.
		require.True(t, prepareStringUsesStoredSQLMode(ctx, &tree.PrepareString{Sql: `do @v := 'x\'`}, 1, "", "NO_BACKSLASH_ESCAPES"))
		require.True(t, prepareStringUsesStoredSQLMode(ctx, &tree.PrepareString{Sql: `do @v := 'x\''`}, 1, "NO_BACKSLASH_ESCAPES", ""))
		require.True(t, prepareStringUsesStoredSQLMode(ctx, &tree.PrepareString{Sql: `do @v := 'x\'; do 1 -- '`}, 1, "NO_BACKSLASH_ESCAPES", ""))
		// Ordinary non-DO statements keep caller-mode behavior in both directions.
		require.False(t, prepareStringUsesStoredSQLMode(ctx, &tree.PrepareString{Sql: `select id from t order by id`}, 1, "", ""))
		require.False(t, prepareStringUsesStoredSQLMode(ctx, &tree.PrepareString{Sql: `select "a-1" from t`}, 1, "ANSI_QUOTES", ""))
		require.False(t, prepareStringUsesStoredSQLMode(ctx, &tree.PrepareString{Sql: `select 'x\'`}, 1, "", "NO_BACKSLASH_ESCAPES"))
		require.False(t, prepareStringUsesStoredSQLMode(ctx, &tree.PrepareString{Sql: `select 'x\'; do 1 -- '`}, 1, "NO_BACKSLASH_ESCAPES", ""))
	})
}
