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
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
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

func runStagedSet(t *testing.T, ses *Session, wire *testConn, protocol, sql string) error {
	t.Helper()
	switch protocol {
	case "sql_prepare":
		scalarSQL(t, ses, wire, "prepare staged from "+sqlquote.String(sql))
		sql = "execute staged"
	case "binary_prepare":
		prepared, err := scalarSQLRequest(t, ses, wire, COM_STMT_PREPARE, []byte(sql))
		require.NoError(t, err)
		require.NotEmpty(t, prepared)
		require.GreaterOrEqual(t, len(prepared[0]), 5)
		payload := append(bytes.Clone(prepared[0][1:5]), 0, 1, 0, 0, 0)
		_, err = scalarSQLRequest(t, ses, wire, COM_STMT_EXECUTE, payload)
		return err
	}
	_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(sql))
	return err
}

func TestDirectTextSetReadsPriorUserVariables(t *testing.T) {
	t.Run("issue 34587 fresh connection and pagination", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 39)
		// Exact #34587 SQL reproduction on one fresh connection.
		scalarSQL(t, ses, wire, "set @a=1,@b=@a+1")
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@a, '/', coalesce(cast(@b as char), 'NULL'))"), "1/NULL")
		scalarSQL(t, ses, wire, "set @a=3,@b=@a+1")
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@a, '/', coalesce(cast(@b as char), 'NULL'))"), "3/2")

		// Exact #34587 PDO pagination reproduction on the same fresh connection.
		scalarSQL(t, ses, wire, "set @page=2,@size=2,@rn=(@page-1)*@size")
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@page, '/', @size, '/', coalesce(cast(@rn as char), 'NULL'))"), "2/2/NULL")
		scalarSQL(t, ses, wire, "set @page=3,@rn=(@page-1)*@size")
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@page, '/', @size, '/', coalesce(cast(@rn as char), 'NULL'))"), "3/2/2")

		// Duplicate user-variable targets also read the pre-statement value.
		scalarSQL(t, ses, wire, "set @dup = 1, @dup = @dup + 1")
		requireScalarText(t, scalarSQL(t, ses, wire, "select coalesce(cast(@dup as char), 'NULL')"), "NULL")
		scalarSQL(t, ses, wire, "set @dup = 5")
		scalarSQL(t, ses, wire, "set @dup = 10, @dup = @dup + 1")
		requireScalarText(t, scalarSQL(t, ses, wire, "select cast(@dup as char)"), "6")
	})

	t.Run("value type isolation staged sysvar and deferred failure", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 40)
		scalarSQL(t, ses, wire, "set @a = 'old', @b = 2, session lock_wait_timeout = 17")
		// User-variable RHS sees the prior value and string type of @a (and prior @b),
		// while system-variable RHS still sees earlier staged system assignments.
		require.NoError(t, runStagedSet(t, ses, wire, "text",
			"set @a = 1, @c = concat(@A, '-prior'), @b = 99, session lock_wait_timeout = 18, session lock_wait_timeout = cast(@@lock_wait_timeout as signed) + cast(@b as signed)"))
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@a, '/', @b, '/', @c, '/', @@lock_wait_timeout)"), "1/99/old-prior/20")

		// Numeric-to-string type change in direct text SET also keeps prior numeric type for later RHS.
		require.NoError(t, runStagedSet(t, ses, wire, "text", "set @a = 'not-a-number', @b = @a + 5"))
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@a, '/', @b)"), "not-a-number/6")
		require.NoError(t, runStagedSet(t, ses, wire, "text", "set @a = 1, @b = 99"))

		// Late validation failure publishes neither user nor system variables.
		require.Error(t, runStagedSet(t, ses, wire, "text",
			"set @a = 77, session lock_wait_timeout = 25, @b = cast('invalid_json' as json)"))
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@a, '/', @b, '/', @c, '/', @@lock_wait_timeout)"), "1/99/old-prior/20")
	})
}

func TestStagedSetReadsEarlierAssignments(t *testing.T) {
	for _, protocol := range []string{"sql_prepare", "binary_prepare"} {
		t.Run(protocol, func(t *testing.T) {
			ses, wire := newScalarSQLTestSession(t, 40)
			// Prepared multi-assignment SET preserves left-to-right user-variable visibility (#26685).
			require.NoError(t, runStagedSet(t, ses, wire, protocol, "set @p1=1,@p2=@p1+1"))
			requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@p1, '/', @p2)"), "1/2")
			require.NoError(t, runStagedSet(t, ses, wire, protocol, "set @p1=3,@p2=@p1+1"))
			requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@p1, '/', @p2)"), "3/4")

			scalarSQL(t, ses, wire, "set @a = 5, session lock_wait_timeout = 17")
			// Read the newly staged values in order, including a duplicate
			// target and the case-insensitive spelling of a user variable.
			require.NoError(t, runStagedSet(t, ses, wire, protocol,
				"set @a = 1, @b = @A, session lock_wait_timeout = 18, session lock_wait_timeout = cast(@@lock_wait_timeout as signed) + cast(@b as signed)"))
			requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 1 and @b = 1 and @@lock_wait_timeout = 19"), "1")
			require.Error(t, runStagedSet(t, ses, wire, protocol,
				"set @a = 99, session lock_wait_timeout = 20, @b = cast('invalid_json' as json)"))
			requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 1 and @b = 1 and @@lock_wait_timeout = 19"), "1")
		})
	}
}

func TestPreparedSetReadsStagedParameterValue(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 47)
	const sql = "set @a = ?, @b = @a + ?"
	scalarSQL(t, ses, wire, "set @a = 'old', @p = 19, @q = 2")
	scalarSQL(t, ses, wire, "prepare staged from "+sqlquote.String(sql))
	scalarSQL(t, ses, wire, "execute staged using @p, @q")
	requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 19 and @b = 21"), "1")

	prepared, err := scalarSQLRequest(t, ses, wire, COM_STMT_PREPARE, []byte(sql))
	require.NoError(t, err)
	require.NotEmpty(t, prepared)
	require.GreaterOrEqual(t, len(prepared[0]), 5)
	payload := append(bytes.Clone(prepared[0][1:5]), 0, 1, 0, 0, 0, 0, 1)
	payload = append(payload, byte(defines.MYSQL_TYPE_LONG), 0, byte(defines.MYSQL_TYPE_LONG), 0)
	payload = binary.LittleEndian.AppendUint32(payload, 25)
	payload = binary.LittleEndian.AppendUint32(payload, 3)
	_, err = scalarSQLRequest(t, ses, wire, COM_STMT_EXECUTE, payload)
	require.NoError(t, err)
	requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 25 and @b = 28"), "1")
}

func TestStagedSetPacketLimit(t *testing.T) {
	for _, protocol := range []string{"text", "sql_prepare", "binary_prepare"} {
		t.Run(protocol, func(t *testing.T) {
			ses, wire := newScalarSQLTestSession(t, 44)
			conn := ses.GetResponser().(*MysqlResp).mysqlRrWr.(*MysqlProtocolImpl).tcpConn
			scalarSQL(t, ses, wire, "set session max_allowed_packet = 8192")
			require.Error(t, runStagedSet(t, ses, wire, protocol, "set session max_allowed_packet = 4096, time_zone = '+20:00'"))
			require.Equal(t, int64(8192), conn.allowedPacketSize.Load())
			requireScalarText(t, scalarSQL(t, ses, wire, "select @@session.max_allowed_packet"), "8192")
			require.NoError(t, runStagedSet(t, ses, wire, protocol, "set session max_allowed_packet = 4096, time_zone = '+02:00'"))
			require.Equal(t, int64(4096), conn.allowedPacketSize.Load())
			requireScalarText(t, scalarSQL(t, ses, wire, "select @@session.max_allowed_packet"), "4096")
		})
	}
}

func TestStagedSetTimeZone(t *testing.T) {
	for _, protocol := range []string{"text", "sql_prepare", "binary_prepare"} {
		t.Run(protocol, func(t *testing.T) {
			ses, wire := newScalarSQLTestSession(t, 44)
			scalarSQL(t, ses, wire, "set session time_zone = '+00:00', @h = 'old', @ts = 'old-ts', @ts_epoch = 'old-epoch'")
			const sql = "set session time_zone = '+02:00', @h = from_unixtime(3600, '%H'), @ts = cast('2020-01-01 01:00:00' as timestamp), @ts_epoch = cast(from_unixtime(3600) as timestamp)"
			require.Error(t, runStagedSet(t, ses, wire, protocol, sql+", @invalid = cast('invalid_json' as json)"))
			_, offset := time.Unix(3600, 0).In(ses.GetTimeZone()).Zone()
			require.Zero(t, offset)
			_, offset = time.Unix(3600, 0).In(ses.GetProc().Base.SessionInfo.TimeZone).Zone()
			require.Zero(t, offset)
			requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@h, '/', @ts, '/', @ts_epoch, '/', @@time_zone, '/', from_unixtime(3600, '%H'))"), "old/old-ts/old-epoch/+00:00/01")

			require.NoError(t, runStagedSet(t, ses, wire, protocol, sql))
			requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@h, '/', @ts, '/', @ts_epoch, '/', @@time_zone, '/', from_unixtime(3600, '%H'))"), "03/2020-01-01 01:00:00/1970-01-01 03:00:00/+02:00/03")
		})
	}

	t.Run("extracts fixed TIMESTAMP instant in staged time zone", func(t *testing.T) {
		ses, _ := newScalarSQLTestSession(t, 44)
		ses.SetTimeZone(time.UTC)
		vec := vector.NewVec(types.T_timestamp.ToType())
		defer vec.Free(ses.GetMemPool())
		require.NoError(t, vector.AppendFixed(vec, types.UnixToTimestamp(3600), false, ses.GetMemPool()))

		ec := &ExecCtx{reqCtx: t.Context(), ses: ses}
		val, err := getValueFromVector(t.Context(), vec, effectiveSetTimeZone(ec, ses))
		require.NoError(t, err)
		require.Equal(t, "1970-01-01 01:00:00", val)

		ec.setVariables = &setVariableOverlay{timeZone: time.FixedZone("+02:00", 2*3600)}
		val, err = getValueFromVector(t.Context(), vec, effectiveSetTimeZone(ec, ses))
		require.NoError(t, err)
		require.Equal(t, "1970-01-01 03:00:00", val)
	})
}

func TestStagedSetSQLMode(t *testing.T) {
	for _, protocol := range []string{"text", "sql_prepare", "binary_prepare"} {
		t.Run(protocol, func(t *testing.T) {
			ses, wire := newScalarSQLTestSession(t, 45)
			scalarSQL(t, ses, wire, "set session sql_mode = '', @one = 1")
			const sql = "set session sql_mode = 'ANSI,NO_UNSIGNED_SUBTRACTION', @n = cast(@one as unsigned) - 2"
			require.Error(t, runStagedSet(t, ses, wire, protocol, sql+", @invalid = cast('invalid_json' as json)"))
			require.Empty(t, sessionSQLMode(ses))
			require.NoError(t, runStagedSet(t, ses, wire, protocol, sql))
			requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@n, '/', @@sql_mode)"), "-1/ANSI,NO_UNSIGNED_SUBTRACTION")
		})
	}
}

func TestStagedSetAutocommitAndGlobal(t *testing.T) {
	for _, protocol := range []string{"text", "sql_prepare", "binary_prepare"} {
		t.Run(protocol, func(t *testing.T) {
			commits := 0
			var commitErr error
			ses, wire := newScalarSQLTestSessionWithCommit(t, 46, func(context.Context) error {
				commits++
				return commitErr
			})
			ses.SetTenantInfo(getDefaultAccount())
			params := getPu(ses.GetService()).SV
			previousSkip := params.SkipCheckPrivilege
			params.SkipCheckPrivilege = true
			t.Cleanup(func() { params.SkipCheckPrivilege = previousSkip })
			bh := stubGlobalSysVarPersistence(t, sysVarSet{"lock_wait_timeout", int64(19)})
			stubEmptyRoleRuleRows(bh, ses.GetTenantInfo())
			ses.gSysVars.Set("lock_wait_timeout", int64(17))
			const sql = "set session autocommit = 1, global lock_wait_timeout = 19"
			catalogWrite := getSqlForInsertSysVarWithAccount(sysAccountID, sysAccountName, "lock_wait_timeout", "19")
			checkAutocommit := func(want int8) {
				t.Helper()
				val, err := ses.GetSessionSysVar("autocommit")
				require.NoError(t, err)
				require.Equal(t, want, val)
			}
			openTxn := func() {
				t.Helper()
				scalarSQL(t, ses, wire, "set autocommit = 0")
				requireScalarText(t, scalarSQL(t, ses, wire, "select 1"), "1")
				require.True(t, ses.GetTxnHandler().InActiveTxn())
			}
			openTxn()
			before := commits
			require.Error(t, runStagedSet(t, ses, wire, protocol, sql+", session time_zone = '+25:00'"))
			require.Equal(t, before, commits)
			require.True(t, ses.GetTxnHandler().InActiveTxn())
			require.NotContains(t, bh.executedSQLs, catalogWrite)
			require.Equal(t, int64(17), ses.gSysVars.Get("lock_wait_timeout"))
			checkAutocommit(0)

			injected := moerr.NewTxnWriteConflict(t.Context(), "implicit commit")
			commitErr = injected
			err := runStagedSet(t, ses, wire, protocol, sql)
			commitErr = nil
			require.ErrorIs(t, err, injected)
			require.Equal(t, before+1, commits)
			require.Equal(t, int64(17), ses.gSysVars.Get("lock_wait_timeout"))
			require.GreaterOrEqual(t, len(bh.executedSQLs), 2)
			require.Equal(t, []string{catalogWrite, "rollback;"}, bh.executedSQLs[len(bh.executedSQLs)-2:])
			checkAutocommit(0)

			openTxn()
			before = commits
			require.NoError(t, runStagedSet(t, ses, wire, protocol, sql))
			require.Equal(t, before+1, commits)
			require.False(t, ses.GetTxnHandler().InActiveTxn())
			require.GreaterOrEqual(t, len(bh.executedSQLs), 2)
			require.Equal(t, []string{catalogWrite, "commit;"}, bh.executedSQLs[len(bh.executedSQLs)-2:])
			checkAutocommit(1)
			require.Equal(t, int64(19), ses.gSysVars.Get("lock_wait_timeout"))
		})
	}
}

func TestStagedSetMixedScopeRuntimeFilterOrder(t *testing.T) {
	for _, varName := range []string{"runtime_filter_limit_in", "runtime_filter_limit_bloom_filter"} {
		for _, protocol := range []string{"text", "sql_prepare", "binary_prepare"} {
			t.Run(varName+"/"+protocol, func(t *testing.T) {
				var commitErr error
				ses, wire := newScalarSQLTestSessionWithCommit(t, 48, func(context.Context) error {
					return commitErr
				})
				ses.SetTenantInfo(getDefaultAccount())
				params := getPu(ses.GetService()).SV
				previousSkip := params.SkipCheckPrivilege
				params.SkipCheckPrivilege = true
				t.Cleanup(func() { params.SkipCheckPrivilege = previousSkip })

				bh := stubGlobalSysVarPersistence(t,
					sysVarSet{varName, int64(222)},
					sysVarSet{varName, int64(444)},
					sysVarSet{varName, int64(888)},
				)
				stubEmptyRoleRuleRows(bh, ses.GetTenantInfo())

				rt := runtime.ServiceRuntime(ses.GetService())
				preserveRuntimeFilterLimit(t, rt, varName)
				rt.SetGlobalVariables(varName, int64(50))
				ses.gSysVars.Set(varName, int64(50))
				require.NoError(t, runStagedSet(t, ses, wire, "text", "set session "+varName+" = 50"))

				checkState := func(wantRuntime, wantSession, wantGlobal int64) {
					t.Helper()
					gotRuntime, ok := rt.GetGlobalVariables(varName)
					require.True(t, ok)
					require.Equal(t, wantRuntime, gotRuntime)
					gotSession, err := ses.GetSessionSysVar(varName)
					require.NoError(t, err)
					require.Equal(t, wantSession, gotSession)
					require.Equal(t, wantGlobal, ses.gSysVars.Get(varName))
				}

				// SESSION before GLOBAL: GLOBAL wins the shared runtime key.
				require.NoError(t, runStagedSet(t, ses, wire, protocol,
					"set session "+varName+" = 111, global "+varName+" = 222"))
				checkState(222, 111, 222)

				// GLOBAL before SESSION: SESSION wins the shared runtime key.
				require.NoError(t, runStagedSet(t, ses, wire, protocol,
					"set global "+varName+" = 444, session "+varName+" = 333"))
				checkState(333, 333, 444)

				// Late validation failure leaves runtime, session, global, and catalog untouched.
				catalogWrite666 := getSqlForInsertSysVarWithAccount(sysAccountID, sysAccountName, varName, "666")
				require.Error(t, runStagedSet(t, ses, wire, protocol,
					"set session "+varName+" = 555, global "+varName+" = 666, session time_zone = '+25:00'"))
				checkState(333, 333, 444)
				require.NotContains(t, bh.executedSQLs, catalogWrite666)

				// Persistence failure leaves runtime, session, and global untouched.
				scalarSQL(t, ses, wire, "set autocommit = 0")
				requireScalarText(t, scalarSQL(t, ses, wire, "select 1"), "1")
				require.True(t, ses.GetTxnHandler().InActiveTxn())
				injected := moerr.NewTxnWriteConflict(t.Context(), "implicit commit")
				commitErr = injected
				err := runStagedSet(t, ses, wire, protocol,
					"set session autocommit = 1, session "+varName+" = 777, global "+varName+" = 888")
				commitErr = nil
				require.ErrorIs(t, err, injected)
				checkState(333, 333, 444)
			})
		}
	}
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

func TestCharResultCharset(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 51)
	for _, tc := range []struct {
		expr, value, charset string
		collation            uint16
	}{
		{"char(255)", "\xff", "binary", 63},
		{"char(65 using BINARY)", "A", "binary", 63},
		{"char(255 using BINARY)", "\xff", "binary", 63},
		{"convert('A' using BINARY)", "A", "binary", 63},
		{"char(65 using utf8mb4)", "A", "utf8mb4", 33},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			packets := scalarSQL(t, ses, wire, "select "+tc.expr)
			requireScalarText(t, packets, tc.value)
			def := parsePrepareColumnDefinition(t, packets[1])
			require.Equal(t, tc.collation, def.charset)
			requireScalarText(t, scalarSQL(t, ses, wire, "select charset("+tc.expr+")"), tc.charset)
		})
	}
}

func TestDoUserVariablesSurviveConnectionMigration(t *testing.T) {
	source, wire := newScalarSQLTestSession(t, 47)
	scalarSQL(t, source, wire, "set @set_date = cast('2026-12-17' as date)")
	scalarSQL(t, source, wire, "select cast('2026-12-17' as date), char(255) into @d, @raw")
	scalarSQL(t, source, wire, "select cast('2026' as year), cast('[1]' as json), cast('12:34:56.123' as time(3)) into @y, @j, @tm")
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
	requireScalarText(t, scalarSQL(t, dst, dstWire, "select @d"), "2026-12-17")
	requireScalarText(t, scalarSQL(t, dst, dstWire, "select hex(@raw)"), "FF")
	requireScalarText(t, scalarSQL(t, dst, dstWire, "select @y"), "2026")
	requireScalarText(t, scalarSQL(t, dst, dstWire, "select @j"), "[1]")
	requireScalarText(t, scalarSQL(t, dst, dstWire, "select @tm"), "12:34:56.123")
	date, err := dst.GetUserDefinedVar("d")
	require.NoError(t, err)
	control, err := dst.GetUserDefinedVar("set_date")
	require.NoError(t, err)
	require.Equal(t, control.Value, date.Value)
	require.Equal(t, control.Type, date.Type)
	for _, name := range []string{"x", "source_id", "bin", "n", "d", "raw"} {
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

	const journal = "set @x = get_lock('migration-set-test', 0), session block_encryption_mode = cast('aes-128-cbc' as char)"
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
			src.GetResponser().SetU32(CAPABILITY, CLIENT_PROTOCOL_41|CLIENT_MULTI_STATEMENTS)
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

func TestFoundRowsProxyMigration(t *testing.T) {
	stubSeededRoleRuleCache(t)
	for _, tc := range []struct {
		sql, want string
		count     uint64
	}{
		{"select sql_calc_found_rows 1 union all select 2 union all select 3 limit 1", "3", 3},
		{"select 1 union all select 2 union all select 3 limit 2", "2", 2},
		{"select 1 limit 0", "0", 0},
	} {
		t.Run(tc.want, func(t *testing.T) {
			source, wire := newScalarSQLTestSession(t, 61)
			source.ruleCache = &roleRuleCache{}
			scalarSQL(t, source, wire, "prepare p from 'select found_rows()'")
			scalarSQL(t, source, wire, tc.sql)
			require.Equal(t, tc.count, source.GetLastFoundRows())
			for _, id := range []uint32{62, 63} {
				source.SetTenantInfo(getDefaultAccount())
				source.ruleCache = &roleRuleCache{}
				if tc.count != 0 {
					_, err := exportMigrationSnapshot(source, false)
					require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
				}
				rt := &Routine{mc: newMigrateController()}
				rt.setSession(source)
				exported := &query.MigrateConnFromResponse{}
				require.NoError(t, rt.migrateConnectionFromWithContext(t.Context(), &query.MigrateConnFromRequest{UserDefinedVarsSupported: true}, exported))
				require.Len(t, exported.PrepareStmts, 1)
				req := &query.MigrateConnToRequest{ConnID: id, RoleState: exported.RoleState, UserDefinedVars: exported.UserDefinedVars, PrepareStmts: exported.PrepareStmts}
				data, err := req.Marshal()
				require.NoError(t, err)
				decoded := &query.MigrateConnToRequest{}
				require.NoError(t, decoded.Unmarshal(data))
				source, wire = newScalarSQLTestSession(t, id)
				require.Zero(t, source.GetLastFoundRows())
				source.SetTenantInfo(getDefaultAccount())
				source.ruleCache = &roleRuleCache{}
				setFoundRows(source, source.GetProc(), 99)
				require.NoError(t, Migrate(t.Context(), source, decoded))
				require.Equal(t, tc.count, source.GetLastFoundRows())
				require.Equal(t, tc.count, source.GetProc().GetFoundRows())
			}
			source.SetTenantInfo(nil)
			requireScalarText(t, scalarSQL(t, source, wire, "execute p"), tc.want)
		})
	}
}

func TestShowFieldsProxyMigration(t *testing.T) {
	stubSeededRoleRuleCache(t)
	const name = "Com_show_fields"
	check := func(ses *Session, wire *testConn, want string) {
		t.Helper()
		packets := scalarSQL(t, ses, wire, "show session status like 'Com_show_fields'")
		require.Len(t, packets, 6, "a two-column status result contains one text row")
		row := append([]byte{byte(len(name))}, name...)
		row = append(row, byte(len(want)))
		row = append(row, want...)
		require.Equal(t, row, packets[4])
	}

	source, sourceWire := newScalarSQLTestSession(t, 64)
	// The old protocol can migrate zero but refuses a counter it cannot carry.
	payload, err := exportMigrationSnapshot(source, false)
	require.NoError(t, err)
	require.Empty(t, payload)
	// Seed the source status independently of the table-catalog path.
	source.showFields.Store(2)
	_, err = exportMigrationSnapshot(source, false)
	require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
	check(source, sourceWire, "2")
	source.SetTenantInfo(getDefaultAccount())
	source.ruleCache = &roleRuleCache{}

	rt := &Routine{mc: newMigrateController()}
	rt.setSession(source)
	exported := &query.MigrateConnFromResponse{}
	require.NoError(t, rt.migrateConnectionFromWithContext(t.Context(), &query.MigrateConnFromRequest{UserDefinedVarsSupported: true}, exported))
	req := &query.MigrateConnToRequest{ConnID: 65, RoleState: exported.RoleState, UserDefinedVars: exported.UserDefinedVars}
	data, err := req.Marshal()
	require.NoError(t, err)
	var decoded query.MigrateConnToRequest
	require.NoError(t, decoded.Unmarshal(data))

	destination, destinationWire := newScalarSQLTestSession(t, 65)
	check(destination, destinationWire, "0")
	destination.SetTenantInfo(getDefaultAccount())
	destination.ruleCache = &roleRuleCache{}
	require.NoError(t, Migrate(t.Context(), destination, &decoded))
	destination.SetTenantInfo(nil)
	check(destination, destinationWire, "2")

	fresh, freshWire := newScalarSQLTestSession(t, 66)
	check(fresh, freshWire, "0")
}

func TestFoundRowsBinaryPreparedMetadata(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 64)
	// The fixed part follows six short length-encoded strings.
	check := func(column []byte) {
		t.Helper()
		for range 6 {
			require.NotEmpty(t, column)
			n := int(column[0]) + 1
			require.GreaterOrEqual(t, len(column), n)
			column = column[n:]
		}
		require.GreaterOrEqual(t, len(column), 13)
		require.Equal(t, byte(12), column[0])
		require.Equal(t, byte(defines.MYSQL_TYPE_LONGLONG), column[7])
		require.NotZero(t, uint32(binary.LittleEndian.Uint16(column[8:]))&defines.UNSIGNED_FLAG)
	}
	prepared, err := scalarSQLRequest(t, ses, wire, COM_STMT_PREPARE, []byte("select sql_calc_found_rows found_rows() limit ? offset ?"))
	require.NoError(t, err)
	require.Len(t, prepared, 6)
	check(prepared[4])
	id := binary.LittleEndian.Uint32(prepared[0][1:5])
	for _, tc := range []struct {
		limit, offset uint32
		seed          uint64
	}{{1, 0, 3}, {0, 0, 6}, {1, 1, 5}, {1, 0, 8}} {
		ses.SetLastFoundRows(tc.seed)
		payload := binary.LittleEndian.AppendUint32(nil, id)
		payload = append(payload, 0, 1, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_LONG), 0, byte(defines.MYSQL_TYPE_LONG), 0)
		payload = binary.LittleEndian.AppendUint32(payload, tc.limit)
		payload = binary.LittleEndian.AppendUint32(payload, tc.offset)
		packets, err := scalarSQLRequest(t, ses, wire, COM_STMT_EXECUTE, payload)
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(packets), 4)
		check(packets[1])
		if tc.limit == 1 && tc.offset == 0 {
			require.Len(t, packets, 5)
			require.Len(t, packets[3], 10)
			require.Equal(t, tc.seed, binary.LittleEndian.Uint64(packets[3][2:]))
		} else {
			require.Len(t, packets, 4)
		}
		require.Equal(t, uint64(1), ses.GetLastFoundRows())
	}
}

func TestFoundRowsRequestBoundaries(t *testing.T) {
	for _, tc := range []struct{ sql, want string }{
		{"perform select sql_calc_found_rows 1 union all select 2 union all select 3 limit 1", "2"},
		{"show variables like 'autocommit'", "1"},
		{"show variables like 'no_such_27304'", "0"},
		{"do found_rows()", "2"},
		{"set @n = found_rows()", "2"},
		{"show warnings", "2"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			ses, wire := newScalarSQLTestSession(t, 65)
			ses.GetResponser().MysqlRrWr().(*MysqlProtocolImpl).SetCapability(CLIENT_PROTOCOL_41 | CLIENT_MULTI_STATEMENTS | CLIENT_MULTI_RESULTS)
			const seed = "select 1 union all select 2"
			const read = "select found_rows()"
			scalarSQL(t, ses, wire, seed)
			scalarSQL(t, ses, wire, tc.sql)
			requireScalarText(t, scalarSQL(t, ses, wire, read), tc.want)
			packets := scalarSQL(t, ses, wire, seed+"; "+tc.sql+"; "+read)
			require.GreaterOrEqual(t, len(packets), 5)
			requireScalarText(t, packets[len(packets)-5:], tc.want)
		})
	}
}

func TestSetUserVariableBareColumn37004(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 37004)
	scalarSQL(t, ses, wire, "set @a=9")
	for _, sql := range []string{"set @b=badcol", "set @a=5,@b=badcol", "set @b=`badcol`"} {
		_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(sql))
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadFieldError), "%s: %v", sql, err)
		requireScalarText(t, scalarSQL(t, ses, wire, "select @a=9 and @b is null"), "1")
	}
	scalarSQL(t, ses, wire, "set @a=5,@b='badcol'")
	requireScalarText(t, scalarSQL(t, ses, wire, "select @a=5 and @b='badcol'"), "1")
	scalarSQL(t, ses, wire, "set character_set_results=utf8mb4")
	requireScalarText(t, scalarSQL(t, ses, wire, "select @@character_set_results"), "utf8mb4")
}
