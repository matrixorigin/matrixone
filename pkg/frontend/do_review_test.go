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
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/frontend/test/mock_lock"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
)

func newScalarSQLTestSession(t *testing.T, connID uint32) (*Session, *testConn) {
	t.Helper()
	return newScalarSQLTestSessionWithCommit(t, connID, func(context.Context) error { return nil })
}

func newScalarSQLTestSessionWithCommit(t *testing.T, connID uint32, commit func(context.Context) error) (*Session, *testConn) {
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
	op.EXPECT().NextSequence().Return(uint64(0)).AnyTimes()
	op.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
	op.EXPECT().ExitRunSqlWithToken(gomock.Any()).AnyTimes()
	op.EXPECT().GetWaitActiveCost().Return(time.Duration(0)).AnyTimes()
	op.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
	op.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	op.EXPECT().Commit(gomock.Any()).DoAndReturn(commit).AnyTimes()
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

func TestMultiAssignmentSetUsesPreviousValues(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 40)
	set := func(sql string) { scalarSQL(t, ses, wire, sql) }
	check := func(sql string) { requireScalarText(t, scalarSQL(t, ses, wire, "select "+sql), "1") }

	set("set @a = 1, @b = @a + 1")
	check("@a = 1 and @b is null")
	set("set @a = 3, @b = @a + 1, @c = @b + 1")
	check("@a = 3 and @b = 2 and @c is null")
	set("set @a = @b, @b = @a, @c = @a + @b")
	check("@a = 2 and @b = 3 and @c = 5")

	set("set session lock_wait_timeout = 17")
	set("set @a = 6, session lock_wait_timeout = 20, @b = @@lock_wait_timeout, @c = @a")
	check("@a = 6 and @b = 17 and @c = 2 and @@lock_wait_timeout = 20")
	set("set session lock_wait_timeout = 40, session lock_wait_timeout = @@lock_wait_timeout + 1")
	check("@@lock_wait_timeout = 21")

	for _, sql := range []string{
		"set @a = 99, session lock_wait_timeout = null",
		"set @a = 99, session lock_wait_timeout = 24, session time_zone = '+9999:00'",
		"set session lock_wait_timeout = 24, @a = 99, @b = cast('invalid_json' as json)",
	} {
		_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(sql))
		require.Error(t, err, sql)
		check("@a = 6 and @b = 17 and @@lock_wait_timeout = 21")
	}

	set("set @a = 19, @b = @a + 1")
	check("@a = 19 and @b = 7")
	set("set @a = 6")
	set("prepare s from 'set @a = ?, @b = @a + 1'")
	set("set @input = 19")
	set("execute s using @input")
	check("@a = 19 and @b = 20")

	prepare, err := scalarSQLRequest(t, ses, wire, COM_STMT_PREPARE, []byte("set @a = ?, @b = @a + 1"))
	require.NoError(t, err)
	require.NotEmpty(t, prepare)
	require.GreaterOrEqual(t, len(prepare[0]), 5)
	id := binary.LittleEndian.Uint32(prepare[0][1:])
	payload := binary.LittleEndian.AppendUint32(nil, id)
	payload = append(payload, 0, 1, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_LONG), 0)
	payload = binary.LittleEndian.AppendUint32(payload, 25)
	_, err = scalarSQLRequest(t, ses, wire, COM_STMT_EXECUTE, payload)
	require.NoError(t, err)
	check("@a = 25 and @b = 26")
}

func TestPreparedSetValidatesBeforePublishing(t *testing.T) {
	for _, protocol := range []string{"text", "binary"} {
		t.Run(protocol, func(t *testing.T) {
			ses, wire := newScalarSQLTestSession(t, 44)
			scalarSQL(t, ses, wire, "set @p = 19, @a = 6, @b = 2, session lock_wait_timeout = 17")
			execute := func(sql string) error {
				t.Helper()
				if protocol == "text" {
					scalarSQL(t, ses, wire, "prepare p from '"+sql+"'")
					_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte("execute p using @p"))
					return err
				}
				prepare, err := scalarSQLRequest(t, ses, wire, COM_STMT_PREPARE, []byte(sql))
				require.NoError(t, err)
				require.NotEmpty(t, prepare)
				require.GreaterOrEqual(t, len(prepare[0]), 5)
				id := binary.LittleEndian.Uint32(prepare[0][1:])
				payload := binary.LittleEndian.AppendUint32(nil, id)
				payload = append(payload, 0, 1, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_LONG), 0)
				payload = binary.LittleEndian.AppendUint32(payload, 19)
				_, err = scalarSQLRequest(t, ses, wire, COM_STMT_EXECUTE, payload)
				return err
			}

			require.Error(t, execute("set @a = ?, session lock_wait_timeout = null"))
			require.Error(t, execute("set session lock_wait_timeout = 18, @a = ?, session lock_wait_timeout = null"))
			requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 6 and @b = 2 and @@lock_wait_timeout = 17"), "1")

			require.NoError(t, execute("set @a = ?, @b = @a, session lock_wait_timeout = @b, @c = @@lock_wait_timeout"))
			requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 19 and @b = 19 and @c = 19 and @@lock_wait_timeout = 19"), "1")
		})
	}
}

func TestPreparedSetAutocommitFailureKeepsSessionValues(t *testing.T) {
	for _, sql := range []string{
		"execute p using @p",
		"set session lock_wait_timeout = 18, @a = @p, session autocommit = 1",
	} {
		t.Run(sql, func(t *testing.T) {
			var commitErr error
			failures := 0
			ses, wire := newScalarSQLTestSessionWithCommit(t, 58, func(context.Context) error {
				if commitErr != nil {
					failures++
				}
				return commitErr
			})
			scalarSQL(t, ses, wire, "set @a = 6, @p = 19, session lock_wait_timeout = 17")
			scalarSQL(t, ses, wire, "prepare p from 'set session lock_wait_timeout = 18, @a = ?, session autocommit = 1'")
			scalarSQL(t, ses, wire, "set autocommit = 0")
			requireScalarText(t, scalarSQL(t, ses, wire, "select 1"), "1")
			require.True(t, ses.GetTxnHandler().InActiveTxn())
			injected := moerr.NewTxnWriteConflict(t.Context(), "implicit commit")
			commitErr = injected
			_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(sql))
			commitErr = nil
			require.ErrorIs(t, err, injected)
			require.Equal(t, 1, failures)
			requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 6 and @@lock_wait_timeout = 17 and @@autocommit = 0"), "1")
			scalarSQL(t, ses, wire, sql)
			requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 19 and @@lock_wait_timeout = 18 and @@autocommit = 1"), "1")
		})
	}
}

func TestPreparedSetReadsStagedSystemValues(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 59)
	scalarSQL(t, ses, wire, "set session time_zone = '+01:00'")
	scalarSQL(t, ses, wire, `prepare tz from "set session time_zone = 'utc', @b = @@time_zone"`)
	scalarSQL(t, ses, wire, "execute tz")
	requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@b, '/', @@time_zone)"), "UTC/UTC")
	require.Same(t, time.UTC, ses.GetTimeZone())

	ses.SetTenantInfo(getDefaultAccount())
	// The scalar fixture has no privilege catalog. SET GLOBAL still checks
	// the session's administrator role and runs through catalog persistence.
	params := getPu(ses.GetService()).SV
	originalSkip := params.SkipCheckPrivilege
	params.SkipCheckPrivilege = true
	t.Cleanup(func() { params.SkipCheckPrivilege = originalSkip })
	ses.gSysVars.Set("lock_wait_timeout", int64(17))
	bh := stubGlobalSysVarPersistence(t, sysVarSet{"lock_wait_timeout", int64(19)})
	stubEmptyRoleRuleRows(bh, ses.GetTenantInfo())
	readGlobal := getSqlForGetSystemVariablesWithAccount(sysAccountID)
	bh.sql2result[readGlobal] = newMrsForGlobalSystemVariables([][]interface{}{{"lock_wait_timeout", "17"}})
	scalarSQL(t, ses, wire, `prepare g from "set global lock_wait_timeout = 19, session lock_wait_timeout = default, @g = @@global.lock_wait_timeout"`)
	scalarSQL(t, ses, wire, "execute g")
	require.NotContains(t, bh.executedSQLs, readGlobal)
	requireScalarText(t, scalarSQL(t, ses, wire, "select @@session.lock_wait_timeout = 19 and @@global.lock_wait_timeout = 19 and @g = 19"), "1")
}

func TestPreparedDoKeepsBothProtocolBindings(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 41)
	const sql = "do @a := ?, @b := ?"
	scalarSQL(t, ses, wire, "prepare d from '"+sql+"'")
	scalarSQL(t, ses, wire, "set @p = 11, @q = 22")
	scalarSQL(t, ses, wire, "execute d using @p, @q")
	require.Equal(t, "execute d using @p, @q", ses.GetSql())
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

func TestPreparedAESUsesExecutionMode(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 42)
	scalarSQL(t, ses, wire, "set block_encryption_mode = 'aes-128-ecb'")
	scalarSQL(t, ses, wire, `prepare encrypt_ecb from "select hex(aes_encrypt('x','k'))"`)
	scalarSQL(t, ses, wire, "set block_encryption_mode = 'aes-256-cbc'")
	scalarSQL(t, ses, wire, `prepare decrypt_cbc from "select aes_decrypt(unhex('C7C594CA6690A3FD6861111945A9C1F5'),'k')"`)
	for _, name := range []string{"encrypt_ecb", "decrypt_cbc"} {
		_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte("execute "+name))
		var sqlErr *moerr.Error
		require.ErrorAs(t, err, &sqlErr)
		require.Equal(t, moerr.ER_WRONG_PARAMCOUNT_TO_NATIVE_FCT, sqlErr.MySQLCode())
	}
	scalarSQL(t, ses, wire, "set block_encryption_mode = 'aes-128-ecb'")
	requireScalarText(t, scalarSQL(t, ses, wire, "execute encrypt_ecb"), "C7C594CA6690A3FD6861111945A9C1F5")
	requireScalarText(t, scalarSQL(t, ses, wire, "execute decrypt_cbc"), "x")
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

func TestAutocommitDefaultCommitConflict(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 58)
	require.NoError(t, execTestSetVar(t, ses, "set autocommit=0"))
	th := ses.GetTxnHandler()
	op := newTestTxnOp()
	op.meta.Status = txn.TxnStatus_Active
	op.commitErr = moerr.NewTxnWriteConflict(t.Context(), "implicit commit")
	th.txnCtx = defines.AttachAccountId(t.Context(), sysAccountID)
	th.txnOp = op
	require.ErrorIs(t, execTestSetVar(t, ses, "set autocommit=default"), op.commitErr)
	require.Equal(t, 1, op.commitCalls)
	require.False(t, th.InActiveTxn())
	require.True(t, th.OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT))
	require.False(t, th.OptionBitsIsSet(OPTION_AUTOCOMMIT))
	require.Zero(t, th.GetServerStatus()&SERVER_STATUS_AUTOCOMMIT)
	require.Equal(t, int8(0), ses.GetSessionSysVars().Get("autocommit"))

	// A fresh statement must still open a multi-statement transaction.
	requireScalarText(t, scalarSQL(t, ses, wire, "select 1"), "1")
	require.True(t, th.InActiveTxn())
	scalarSQL(t, ses, wire, "set autocommit=default")
	require.False(t, th.InActiveTxn())
	require.NotZero(t, th.GetServerStatus()&SERVER_STATUS_AUTOCOMMIT)
	require.Equal(t, int8(1), ses.GetSessionSysVars().Get("autocommit"))
}

func TestDoUsesLiveConnectionID(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 44)
	require.Len(t, scalarSQL(t, ses, wire, "do @id := connection_id()"), 1)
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

func TestSetNamesRejectsMismatchAtomicallyAndResetsDefault(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 46)
	const charsets = "select concat(@@character_set_client,'/',@@character_set_connection,'/',@@character_set_results,'/',@@collation_connection)"
	scalarSQL(t, ses, wire, "set names latin1 collate latin1_bin")
	requireScalarText(t, scalarSQL(t, ses, wire, charsets), "latin1/latin1/latin1/latin1_bin")
	vars := ses.GetSessionSysVars()
	generation := vars.getMutationGeneration()
	_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte("set names utf8mb4 collate latin1_swedish_ci"))
	var sqlErr *moerr.Error
	require.ErrorAs(t, err, &sqlErr)
	require.Equal(t, moerr.ER_COLLATION_CHARSET_MISMATCH, sqlErr.MySQLCode())
	require.Equal(t, generation, vars.getMutationGeneration(), "rejection must make no writes")
	requireScalarText(t, scalarSQL(t, ses, wire, charsets), "latin1/latin1/latin1/latin1_bin")

	scalarSQL(t, ses, wire, "set names utf8mb4 collate utf8mb4_bin")
	require.Equal(t, generation+1, vars.getMutationGeneration())
	requireScalarText(t, scalarSQL(t, ses, wire, charsets), "utf8mb4/utf8mb4/utf8mb4/utf8mb4_bin")
	scalarSQL(t, ses, wire, "set names utf8mb4")
	require.Equal(t, generation+2, vars.getMutationGeneration())
	requireScalarText(t, scalarSQL(t, ses, wire, charsets), "utf8mb4/utf8mb4/utf8mb4/utf8mb4_0900_ai_ci")
	scalarSQL(t, ses, wire, "set @names = 'user value'")
	requireScalarText(t, scalarSQL(t, ses, wire, "select @names"), "user value")
}

func TestMigrationPreservesReadMinimumWithoutUserVariables(t *testing.T) {
	source, _ := newScalarSQLTestSession(t, 45)
	source.SetTenantInfo(getDefaultAccount())
	dst, _ := newScalarSQLTestSession(t, 46)
	dst.SetTenantInfo(getDefaultAccount())
	rt := &Routine{mc: newMigrateController()}
	rt.setSession(source)
	ts := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 7}
	source.updateLastCommitTS(ts)
	exported := &query.MigrateConnFromResponse{}
	require.ErrorIs(t, rt.migrateConnectionFromWithContext(t.Context(), &query.MigrateConnFromRequest{}, exported), moerr.GetOkExpectedNotSafeToStartTransfer())
	require.NoError(t, rt.migrateConnectionFromWithContext(t.Context(), &query.MigrateConnFromRequest{UserDefinedVarsSupported: true}, exported))
	req := &query.MigrateConnToRequest{ConnID: 46, RoleState: exported.RoleState, UserDefinedVars: exported.UserDefinedVars}
	require.NoError(t, Migrate(t.Context(), dst, req))
	require.Equal(t, ts, dst.getLastCommitTS())
	dst.updateLastCommitTS(ts.Next())
	require.NoError(t, Migrate(t.Context(), dst, req))
	require.Equal(t, ts.Next(), dst.getLastCommitTS())

	// A mixed-version transfer must not silently discard the minimum.
	var legacy bytes.Buffer
	var vars map[string]*UserDefinedVar
	require.Error(t, gob.NewDecoder(bytes.NewReader(req.UserDefinedVars)).Decode(&vars))
	require.NoError(t, gob.NewEncoder(&legacy).Encode(map[string]*UserDefinedVar{}))
	req.UserDefinedVars = legacy.Bytes()
	require.ErrorIs(t, Migrate(t.Context(), dst, req), moerr.GetOkExpectedNotSafeToStartTransfer())
}

func TestDoUserVariablesSurviveConnectionMigration(t *testing.T) {
	source, wire := newScalarSQLTestSession(t, 47)
	scalarSQL(t, source, wire, "do @x := 7, @source_id := connection_id(), @bin := x'ff00', @n := cast(null as decimal(10,2))")
	source.SetTenantInfo(getDefaultAccount())
	sourceRoutine := &Routine{mc: newMigrateController()}
	sourceRoutine.setSession(source)
	exported := &query.MigrateConnFromResponse{}
	manager := &RoutineManager{ctx: t.Context(), routinesByConnID: map[uint32]*Routine{47: sourceRoutine}}
	exportReq := &query.MigrateConnFromRequest{ConnID: 47}
	require.ErrorIs(t, manager.MigrateConnectionFrom(exportReq, exported), moerr.GetOkExpectedNotSafeToStartTransfer())
	require.Empty(t, exported.UserDefinedVars)
	exportReq.UserDefinedVarsSupported = true
	require.NoError(t, manager.MigrateConnectionFrom(exportReq, exported))

	dst, dstWire := newScalarSQLTestSession(t, 48)
	dst.SetTenantInfo(getDefaultAccount())
	dstRoutine := &Routine{mc: newMigrateController()}
	dstRoutine.setSession(dst)
	req := &query.MigrateConnToRequest{ConnID: 48, RoleState: exported.RoleState, UserDefinedVars: exported.UserDefinedVars}
	packet, err := req.Marshal()
	require.NoError(t, err)
	decoded := &query.MigrateConnToRequest{}
	require.NoError(t, decoded.Unmarshal(packet))
	require.NoError(t, dstRoutine.migrateConnectionTo(t.Context(), decoded))
	dst.SetTenantInfo(nil)

	requireScalarText(t, scalarSQL(t, dst, dstWire, "select @x"), "7")
	requireScalarText(t, scalarSQL(t, dst, dstWire, "select @source_id <> connection_id()"), "1")
	requireScalarText(t, scalarSQL(t, dst, dstWire, "select hex(@bin)"), "FF00")
	for _, name := range []string{"x", "source_id", "bin", "n"} {
		want, err := source.GetUserDefinedVar(name)
		require.NoError(t, err)
		got, err := dst.GetUserDefinedVar(name)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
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

func TestSetNamesRejectsClientIneligibleCharsets(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 50)
	scalarSQL(t, ses, wire, "set names latin1 collate latin1_bin")
	vars := ses.GetSessionSysVars()
	generation := vars.getMutationGeneration()
	for _, charset := range []string{"ucs2", "utf16", "utf16le", "utf32"} {
		t.Run(charset, func(t *testing.T) {
			_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte("set names "+charset))
			var sqlErr *moerr.Error
			require.ErrorAs(t, err, &sqlErr)
			require.Equal(t, moerr.ER_WRONG_VALUE_FOR_VAR, sqlErr.MySQLCode())
			require.Equal(t, "42000", sqlErr.SqlState())
			require.Equal(t, generation, vars.getMutationGeneration())
			const query = "select concat(@@character_set_client,'/',@@character_set_connection,'/',@@character_set_results,'/',@@collation_connection)"
			requireScalarText(t, scalarSQL(t, ses, wire, query), "latin1/latin1/latin1/latin1_bin")
		})
	}
}

func TestMigrationReplaysSafeSystemVariableSet(t *testing.T) {
	stubSeededRoleRuleCache(t)
	source, wire := newScalarSQLTestSession(t, 51)
	locks := mock_lock.NewMockLockService(gomock.NewController(t))
	locks.EXPECT().GetConfig().Return(lockservice.Config{}).AnyTimes()
	locks.EXPECT().GetServiceID().Return("migration-set-test").AnyTimes()
	locks.EXPECT().Lock(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(lockpb.Result{}, nil).Times(1)
	locks.EXPECT().Unlock(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).Times(1)
	source.proc.Base.LockService = locks
	t.Cleanup(func() { function.DiscardMigratedUserLevelLocks(source.proc) })

	const journal = "set @x = get_lock('migration-set-test', 0), @prior = @x, session block_encryption_mode = cast('aes-128-cbc' as char)"
	const computed = "SET SESSION time_zone = CONCAT('+00', ':00')"
	scalarSQL(t, source, wire, journal)
	scalarSQL(t, source, wire, computed)
	requireScalarText(t, scalarSQL(t, source, wire, "select release_lock('migration-set-test')"), "1")
	require.Empty(t, function.UserLevelLocksForMigration(source.proc))
	want, err := source.GetUserDefinedVar("x")
	require.NoError(t, err)
	require.EqualValues(t, 1, want.Value)
	source.SetTenantInfo(getDefaultAccount())
	routine := &Routine{mc: newMigrateController()}
	routine.setSession(source)
	exported := &query.MigrateConnFromResponse{}
	require.NoError(t, routine.migrateConnectionFromWithContext(t.Context(), &query.MigrateConnFromRequest{UserDefinedVarsSupported: true}, exported))

	dst, _ := newScalarSQLTestSession(t, 52)
	dst.SetTenantInfo(getDefaultAccount())
	dst.ruleCache = &roleRuleCache{}
	dst.proc.Base.LockService = locks
	require.NoError(t, Migrate(t.Context(), dst, &query.MigrateConnToRequest{
		ConnID: 52, RoleState: exported.RoleState, UserDefinedVars: exported.UserDefinedVars,
		SetVarStmts: []string{computed, journal},
	}))
	got, err := dst.GetUserDefinedVar("x")
	require.NoError(t, err)
	require.Equal(t, want, got)
	prior, err := dst.GetUserDefinedVar("prior")
	require.NoError(t, err)
	require.Nil(t, prior.Value)
	require.Empty(t, function.UserLevelLocksForMigration(dst.proc))
	zone, err := dst.GetSessionSysVar("time_zone")
	require.NoError(t, err)
	require.Equal(t, "+00:00", zone)
	mode, err := dst.GetSessionSysVar("block_encryption_mode")
	require.NoError(t, err)
	require.Equal(t, "aes-128-cbc", mode)

	for _, value := range []string{
		"coalesce(@x, '+00:00')",
		"concat((select '+00'), ':00')",
		"concat(get_lock('migration-set-test', 0), ':00')",
		"cast(nextval('migration_set_test') as char)",
		"setval('migration_set_test', 1)",
		"sleep(0)",
		"rand()",
	} {
		require.ErrorIs(t, Migrate(t.Context(), dst, &query.MigrateConnToRequest{
			ConnID: 52, RoleState: exported.RoleState, UserDefinedVars: exported.UserDefinedVars,
			SetVarStmts: []string{"set session time_zone = " + value},
		}), moerr.GetOkExpectedNotSafeToStartTransfer(), value)
	}
}

func TestMigrationRefusesUnresolvedSessionDefault(t *testing.T) {
	stubSeededRoleRuleCache(t)
	src, wire := newScalarSQLTestSession(t, 55)
	src.gSysVars.Set("lock_wait_timeout", int64(33))
	const reset = "set session innodb_lock_wait_timeout = default"
	scalarSQL(t, src, wire, reset)
	src.gSysVars.Set("lock_wait_timeout", int64(60))
	src.SetTenantInfo(getDefaultAccount())

	dst, _ := newScalarSQLTestSession(t, 56)
	dst.SetTenantInfo(getDefaultAccount())
	dst.ruleCache = &roleRuleCache{}
	dst.gSysVars.Set("lock_wait_timeout", int64(60))
	for _, sql := range []string{
		reset,
		"set session lock_wait_timeout = default",
		"set names default",
		"set session lock_wait_timeout = 5, session innodb_lock_wait_timeout = default",
	} {
		err := Migrate(t.Context(), dst, &query.MigrateConnToRequest{
			ConnID: 56, RoleState: migrationRoleState(src), SetVarStmts: []string{sql},
		})
		require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer(), sql)
	}
	value, err := src.GetSessionSysVar("lock_wait_timeout")
	require.NoError(t, err)
	require.Equal(t, int64(33), value)
	value, err = dst.GetSessionSysVar("lock_wait_timeout")
	require.NoError(t, err)
	require.Equal(t, defaultLockWaitTimeoutSeconds, value)
}

func TestMigrationPinsMultiStatementDefault(t *testing.T) {
	for _, packet := range []string{
		"set lock_wait_timeout=default; do 1",
		"do 1; set @@session.innodb_lock_wait_timeout=default",
		"set sql_mode=''; set lock_wait_timeout=default; do 1",
	} {
		t.Run(packet, func(t *testing.T) {
			src, wire := newScalarSQLTestSession(t, 59)
			src.gSysVars.Set("lock_wait_timeout", int64(33))
			rt := &Routine{mc: newMigrateController()}
			rt.setSession(src)
			export := func() error {
				src.SetTenantInfo(getDefaultAccount())
				defer src.SetTenantInfo(nil)
				return rt.migrateConnectionFromWithContext(t.Context(), &query.MigrateConnFromRequest{UserDefinedVarsSupported: true}, &query.MigrateConnFromResponse{})
			}
			scalarSQL(t, src, wire, "set lock_wait_timeout=5")
			scalarSQL(t, src, wire, "do 'default'; do 1")
			require.NoError(t, export())
			scalarSQL(t, src, wire, packet)
			src.gSysVars.Set("lock_wait_timeout", int64(60))
			require.ErrorIs(t, export(), moerr.GetOkExpectedNotSafeToStartTransfer())
			requireScalarText(t, scalarSQL(t, src, wire, "select @@lock_wait_timeout"), "33")
		})
	}
}

func TestMigrationRefusesSetNamesCollateDefault(t *testing.T) {
	stubSeededRoleRuleCache(t)
	src, wire := newScalarSQLTestSession(t, 60)
	const reset = "set names utf8mb4 collate default"
	scalarSQL(t, src, wire, "set names latin1")
	scalarSQL(t, src, wire, reset)
	requireScalarText(t, scalarSQL(t, src, wire, "select @@collation_connection"), "utf8mb4_0900_ai_ci")
	src.SetTenantInfo(getDefaultAccount())

	dst, _ := newScalarSQLTestSession(t, 61)
	dst.SetTenantInfo(getDefaultAccount())
	dst.ruleCache = &roleRuleCache{}
	dst.GetSessionSysVars().Set("default_collation_for_utf8mb4", "utf8mb4_general_ci")
	before := dst.GetSessionSysVars().Get("collation_connection")
	req := &query.MigrateConnToRequest{ConnID: 61, RoleState: migrationRoleState(src), SetVarStmts: []string{reset}}
	require.ErrorIs(t, Migrate(t.Context(), dst, req), moerr.GetOkExpectedNotSafeToStartTransfer())
	require.Equal(t, before, dst.GetSessionSysVars().Get("collation_connection"))
	req.SetVarStmts = []string{"set names utf8mb4 collate utf8mb4_bin"}
	require.NoError(t, Migrate(t.Context(), dst, req))
	require.Equal(t, "utf8mb4_bin", dst.GetSessionSysVars().Get("collation_connection"))
}

func TestPreparedDoUsesPrepareDatabase(t *testing.T) {
	for _, tc := range []struct {
		database string
		remap    map[string]string
	}{
		{"a", nil},
		{"c", map[string]string{"a": "c"}},
	} {
		t.Run(tc.database, func(t *testing.T) {
			ses, _ := newScalarSQLTestSession(t, 50)
			ses.SetDatabaseName("b")
			ses.SetSql("execute d")
			ctx := defines.AttachAccountId(t.Context(), sysAccountID)
			stmt, err := mysql.ParseOne(ctx, "do @x := (select max(id) from t)", 1)
			require.NoError(t, err)
			defer stmt.Free()
			// Stop at catalog lookup to observe name resolution and error cleanup.
			eng := ses.GetTxnHandler().GetStorage().(*engine.EntireEngine).Engine.(*mock_frontend.MockEngine)
			eng.EXPECT().Database(gomock.Any(), tc.database, gomock.Any()).Return(nil, moerr.NewNoDB(ctx)).MinTimes(1)
			pu := getPu(ses.GetService())
			old := pu.StorageEngine
			pu.StorageEngine = eng
			defer func() { pu.StorageEngine = old }()
			ec := &ExecCtx{reqCtx: ctx, ses: ses, cw: &TxnComputationWrapper{ifIsExeccute: true},
				remapDb:     map[string]string{"other": "caller"},
				prepareStmt: &PrepareStmt{defaultDatabase: "a", remapDb: tc.remap}}
			defer ec.Close()
			err = executeDo(ses, ec, stmt.(*tree.Do))
			require.Error(t, err)
			require.Equal(t, "execute d", ses.GetSql())
			require.Equal(t, map[string]string{"other": "caller"}, ec.remapDb)
			require.Equal(t, "b", ses.GetTxnCompileCtx().DefaultDatabase())
			require.Equal(t, "b", ses.GetDatabaseName())
			require.Same(t, ec, ses.GetTxnCompileCtx().execCtx)
		})
	}
}

func TestMixedSetValidatesBeforeAutocommitOrGlobalPersistence(t *testing.T) {
	for _, stmt := range []struct {
		sql, failure string
	}{
		{"set session autocommit=1, global protected_databases=''", "active transaction"},
		{"set global lock_wait_timeout=19, session autocommit=1", "active transaction"},
		{"set session autocommit=1, global time_zone='+25:00'", "+25:00"},
		{"set session autocommit=1, global clear_privilege_cache=1", errorSystemVariableIsSession()},
	} {
		for _, prep := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/prepared=%t", stmt.sql, prep), func(t *testing.T) {
				attempts := 0
				var commitFailure error
				ses, wire := newScalarSQLTestSessionWithCommit(t, 61, func(context.Context) error {
					if commitFailure != nil {
						attempts++
					}
					return commitFailure
				})
				ses.SetTenantInfo(getDefaultAccount())
				params := getPu(ses.GetService()).SV
				params.SkipCheckPrivilege = true
				bh := stubGlobalSysVarPersistence(t, sysVarSet{"lock_wait_timeout", int64(19)})
				stubEmptyRoleRuleRows(bh, ses.GetTenantInfo())
				ses.gSysVars.Set("lock_wait_timeout", int64(17))
				ses.gSysVars.Set("protected_databases", "protected_example")
				ses.gSysVars.Set("time_zone", "UTC")

				sql := stmt.sql
				if prep {
					scalarSQL(t, ses, wire, "prepare mixed from "+quoteSQLStringLiteral(sql))
					sql = "execute mixed"
				}
				scalarSQL(t, ses, wire, "set autocommit=0")
				requireScalarText(t, scalarSQL(t, ses, wire, "select 1"), "1")
				require.True(t, ses.GetTxnHandler().InActiveTxn())

				commitFailure = moerr.NewTxnWriteConflict(t.Context(), "implicit commit")
				_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(sql))
				commitFailure = nil
				require.ErrorContains(t, err, stmt.failure)
				require.Zero(t, attempts)
				require.NotContains(t, bh.executedSQLs, getSqlForGetSysVarWithAccount(sysAccountID, "lock_wait_timeout"))
				require.Equal(t, int64(17), ses.gSysVars.Get("lock_wait_timeout"))
				require.Equal(t, "protected_example", ses.gSysVars.Get("protected_databases"))
				require.Equal(t, "UTC", ses.gSysVars.Get("time_zone"))
				requireScalarText(t, scalarSQL(t, ses, wire, "select @@autocommit"), "0")
				scalarSQL(t, ses, wire, "rollback")
			})
		}
	}
}

func TestSetGlobalDefaultsAndCanonicalTimeZone(t *testing.T) {
	for _, prepared := range []bool{false, true} {
		t.Run(fmt.Sprintf("prepared=%t", prepared), func(t *testing.T) {
			ses, wire := newScalarSQLTestSession(t, 62)
			ses.SetTenantInfo(getDefaultAccount())
			getPu(ses.GetService()).SV.SkipCheckPrivilege = true
			bh := stubGlobalSysVarPersistence(t,
				sysVarSet{"time_zone", "UTC"}, sysVarSet{"lock_wait_timeout", int64(19)})
			stubEmptyRoleRuleRows(bh, ses.GetTenantInfo())
			ses.gSysVars.Set("time_zone", "+01:00")
			ses.gSysVars.Set("lock_wait_timeout", int64(17))
			run := func(sql string) {
				t.Helper()
				if prepared {
					scalarSQL(t, ses, wire, "prepare staged from "+quoteSQLStringLiteral(sql))
					sql = "execute staged"
				}
				scalarSQL(t, ses, wire, sql)
			}
			run("set global lock_wait_timeout=19, session lock_wait_timeout=default")
			requireScalarText(t, scalarSQL(t, ses, wire, "select @@session.lock_wait_timeout"), "19")
			run("set global time_zone='utc', session time_zone=default, @g=@@global.time_zone")
			require.Same(t, time.UTC, ses.GetTimeZone())
			want := "UTC/UTC/+01:00"
			if prepared {
				want = "UTC/UTC/UTC"
			}
			requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@@global.time_zone,'/',@@session.time_zone,'/',@g)"), want)
		})
	}
}

func TestSetSQLModeANSIBitZeroRoundTrip(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 63)
	scalarSQL(t, ses, wire, "set session sql_mode='ANSI'")
	requireScalarText(t, scalarSQL(t, ses, wire, "select @@sql_mode"), "ANSI")
	const modes = "ANSI,NO_UNSIGNED_SUBTRACTION"
	scalarSQL(t, ses, wire, "prepare modes from "+quoteSQLStringLiteral("set session sql_mode='"+modes+"', @m=@@sql_mode"))
	scalarSQL(t, ses, wire, "execute modes")
	requireScalarText(t, scalarSQL(t, ses, wire, "select @m"), modes)
	require.True(t, ses.sqlModeHasNoUnsignedSubtraction())
	ses.gSysVars.Set("sql_mode", modes)
	scalarSQL(t, ses, wire, "set session sql_mode=default")
	requireScalarText(t, scalarSQL(t, ses, wire, "select @@sql_mode"), modes)
}

func TestSelectOptionsRejectedBeforeWritesOrPrepare(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 64)
	for _, stmt := range []struct{ sql, failure string }{
		{"insert into d select * from (select sql_calc_found_rows 1 as n) as subq", "SQL_CALC_FOUND_ROWS"},
		{"insert into d select (select sql_calc_found_rows 1)", "SQL_CALC_FOUND_ROWS"},
		{"insert into d select 1 union all select sql_calc_found_rows 2", "SQL_CALC_FOUND_ROWS"},
		{"insert into d select all distinct 3", "ALL and DISTINCT"},
		// DISTINCTROW is reserved but has no lexer token on this branch.
		{"insert into d select all distinctrow 3", "syntax error at"},
	} {
		for _, sql := range []string{stmt.sql, "prepare bad from " + quoteSQLStringLiteral(stmt.sql)} {
			_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(sql))
			require.ErrorContains(t, err, stmt.failure, sql)
		}
	}
}
