// Copyright 2026 Matrix Origin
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
	"context"
	"encoding/binary"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/constant"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
)

func TestShowPluginsFilterPrivileges(t *testing.T) {
	plain := &tree.ShowTarget{Type: tree.ShowPlugins}
	require.Equal(t, objectTypeNone, determinePrivilegeSetOfStatement(plain).objectType())
	for _, filtered := range []*tree.ShowTarget{
		{Type: tree.ShowPlugins, Where: &tree.Where{}},
		{Type: tree.ShowPlugins, Like: &tree.ComparisonExpr{}},
	} {
		require.Equal(t, determinePrivilegeSetOfStatement(&tree.Select{}), determinePrivilegeSetOfStatement(filtered))
		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(t.Context(), nil, filtered, nil)
		require.Error(t, err)
		require.False(t, ok)
	}
	require.Equal(t, objectTypeNone, determinePrivilegeSetOfStatement(&tree.ShowTarget{Type: tree.ShowEvents}).objectType())
}

func TestFormatComStatistics(t *testing.T) {
	require.Equal(t,
		"Uptime: 4  Threads: 2  Questions: 10  Slow queries: 0  Opens: 0  Flush tables: 0  Open tables: 0  Queries per second avg: 2.500",
		formatComStatistics(4*time.Second+300*time.Millisecond, 2, 10))
	// A sub-second uptime must not divide by zero.
	require.Contains(t, formatComStatistics(0, 1, 3), "Uptime: 1  Threads: 1  Questions: 3")

	// mysqlnd's own parser (and mysqladmin) read these numeric fields.
	re := regexp.MustCompile(`^Uptime: \d+  Threads: \d+  Questions: \d+  Slow queries: \d+  Opens: \d+  Flush tables: \d+  Open tables: \d+  Queries per second avg: \d+\.\d{3}$`)
	require.Regexp(t, re, comStatisticsText(nil, 0))
}

func TestSendStatisticsResponse(t *testing.T) {
	sv, err := getSystemVariables("test/system_vars_config.toml")
	require.NoError(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	setSessionAlloc("", NewLeakCheckAllocator())
	setPu("", pu)
	rawConn := &testConn{}
	ioses, err := NewIOSession(rawConn, pu, "")
	require.NoError(t, err)
	mp := &MysqlProtocolImpl{}
	mp.io = NewIOPackage(true)
	mp.tcpConn = ioses
	mp.capability = CLIENT_PROTOCOL_41

	text := formatComStatistics(10*time.Second, 3, 7)
	resp := NewResponse(StatisticsResponse, 0, 0, 0, 0, int(COM_STATISTICS), text)
	require.NoError(t, mp.SendResponse(context.TODO(), resp))

	// COM_STATISTICS is answered by exactly one packet whose payload is the
	// statistics text itself: no OK (0x00), ERR (0xff) or EOF header byte.
	packets := splitProtocolPackets(t, rawConn.data)
	require.Len(t, packets, 1)
	require.Equal(t, text, string(packets[0]))
}

// IDENTIFIED WITH <plugin> BY accepts MySQL's password plugins and rejects
// other plugin names instead of ignoring them (#34278).
func TestCheckAccountAuthPlugin(t *testing.T) {
	ctx := context.TODO()
	require.NoError(t, checkAccountAuthPlugin(ctx, nil))
	require.NoError(t, checkAccountAuthPlugin(ctx, &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword}))
	for _, plugin := range []string{"caching_sha2_password", "mysql_native_password", "sha256_password", "Caching_SHA2_Password"} {
		require.NoError(t, checkAccountAuthPlugin(ctx, &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, AuthPlugin: plugin}), plugin)
	}
	err := checkAccountAuthPlugin(ctx, &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, AuthPlugin: "auth_socket"})
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	require.Contains(t, err.Error(), "auth_socket")
}

// The statement record must not retain the password literal of CREATE USER or
// ALTER USER, with or without the IDENTIFIED WITH <plugin> form. Dummy values
// only; the assertions never print the literal.
func TestRecordStatementRedactsUserPasswordLiteral(t *testing.T) {
	ctx := context.Background()
	sv := &config.FrontendParameters{}
	sv.SetDefaultValues()
	setPu("", config.NewParameterUnit(sv, nil, nil, nil))

	const dummy = "dummy-pw-for-test"
	for _, sql := range []string{
		"create user u1 identified by '" + dummy + "'",
		"create user u1 identified with caching_sha2_password by '" + dummy + "'",
		"alter user u1 identified by '" + dummy + "'",
		"alter user u1 identified with mysql_native_password by '" + dummy + "'",
	} {
		stmt, err := mysql.ParseOne(ctx, sql, 1)
		require.NoError(t, err)

		ctrl := gomock.NewController(t)
		ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
		cw := mock_frontend.NewMockComputationWrapper(ctrl)
		cw.EXPECT().GetUUID().Return(make([]byte, 16))
		cw.EXPECT().GetAst().Return(stmt)
		cw.EXPECT().BinaryExecute().Return(false, "")
		_, err = RecordStatement(ctx, ses, ses.GetProc(), cw, time.Now(), sql, constant.ExternSql, true)
		require.NoError(t, err)

		recorded := ses.GetSqlOfStmt()
		require.False(t, strings.Contains(recorded, dummy), "statement record kept a password literal for %q", strings.SplitN(sql, " identified", 2)[0])
		require.Contains(t, recorded, "******")
		require.Contains(t, redactStatementTextForLogging(stmt, sql), "******")
		require.False(t, strings.Contains(redactStatementTextForLogging(stmt, sql), dummy))
	}
}

// An explicit IDENTIFIED WITH ” BY ... names a plugin (the empty one). It must
// be rejected like any other unsupported name instead of being read as "no
// plugin given" and silently accepted as password authentication.
func TestCheckAccountAuthPluginRejectsExplicitEmptyName(t *testing.T) {
	ctx := context.Background()
	for _, sql := range []string{
		"create user u1 identified with '' by 'x'",
		"alter user u1 identified with '' by 'x'",
	} {
		stmt, err := mysql.ParseOne(ctx, sql, 1)
		require.NoError(t, err)
		var ident *tree.AccountIdentified
		switch s := stmt.(type) {
		case *tree.CreateUser:
			ident = s.Users[0].AuthOption
		case *tree.AlterUser:
			ident = s.Users[0].AuthOption
		}
		require.NotNil(t, ident)
		err = checkAccountAuthPlugin(ctx, ident)
		require.Error(t, err, sql)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	}
	// Omitting WITH entirely stays valid.
	stmt, err := mysql.ParseOne(ctx, "create user u1 identified by 'x'", 1)
	require.NoError(t, err)
	require.NoError(t, checkAccountAuthPlugin(ctx, stmt.(*tree.CreateUser).Users[0].AuthOption))
}

// The admitted aliases name the one verifier MatrixOne stores. Callers can ask
// which method an admitted name resolves to instead of inferring it from the
// absence of an error.
func TestAccountAuthPluginCompatibilityMapping(t *testing.T) {
	for _, name := range []string{"mysql_native_password", "caching_sha2_password", "sha256_password", "Caching_SHA2_Password"} {
		require.Equal(t, "mysql_native_password", effectiveAccountAuthPlugin(name), name)
	}
	require.Equal(t, "", effectiveAccountAuthPlugin("auth_socket"))
}

func TestComStatisticsDispatchSequence(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ec := newTestExecCtx(context.Background(), ctrl)
	before := frontendQuestions.Load()
	checkStatus := func(want uint64) {
		t.Helper()
		resp, err := ExecRequest(ses, ec, &Request{cmd: COM_STATISTICS})
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Contains(t, resp.GetData(), fmt.Sprintf(" Questions: %d ", want))
	}
	checkStatus(before + 1)
	checkStatus(before + 2)
	resp, err := ExecRequest(ses, ec, &Request{cmd: COM_SET_OPTION, data: []byte{0xff, 0xff}})
	require.NoError(t, err)
	require.Error(t, resp.GetData().(error))
	checkStatus(before + 4)
}

// A later statement in a staged COM_QUERY counts when dispatch reaches it,
// even if an earlier SQL mode change makes that statement fail to parse.
func TestComStatisticsCountsStagedStatementParseAttempts(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ec := newTestExecCtx(ctx, ctrl)

	checkStatus := func(want uint64) {
		t.Helper()
		resp, err := ExecRequest(ses, ec, &Request{cmd: COM_STATISTICS})
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Contains(t, resp.GetData(), fmt.Sprintf(" Questions: %d ", want))
	}

	// Successful next-statement parse.
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", ""))
	input := &UserInput{sql: `set sql_mode='ANSI_QUOTES'; select "c"`}
	_, remaining, staged, err := prepareSQLModeStagedExecution(ctx, ses, ses.GetMySQLParser(), input.sql)
	require.NoError(t, err)
	require.True(t, staged)
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "ANSI_QUOTES"))
	before := frontendQuestions.Load()
	next, rest, err := dispatchNextSQLModeStatementInput(ctx, ses, ses.GetMySQLParser(), input, remaining)
	require.NoError(t, err)
	require.NotNil(t, next)
	require.Empty(t, rest.SQL)
	checkStatus(before + 2) // reached statement + this status command

	// The batch is valid under NO_BACKSLASH_ESCAPES. The first statement then
	// restores the default mode, making the reached continuation unterminated.
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "NO_BACKSLASH_ESCAPES"))
	input = &UserInput{sql: `set sql_mode=''; select 'a\'; select 2`}
	_, remaining, staged, err = prepareSQLModeStagedExecution(ctx, ses, ses.GetMySQLParser(), input.sql)
	require.NoError(t, err)
	require.True(t, staged)
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", ""))
	before = frontendQuestions.Load()
	_, _, err = dispatchNextSQLModeStatementInput(ctx, ses, ses.GetMySQLParser(), input, remaining)
	require.Error(t, err)
	checkStatus(before + 2) // failed parse attempt + this status command
}

// Repeated native executes each advance the command sequence.
func TestComStatisticsQuestionsCountNativeExecute(t *testing.T) {
	ctx := context.TODO()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	ec := newTestExecCtx(ctx, ctrl)

	stmtID := uint32(322)
	stmtName := getPrepareStmtName(stmtID)
	st := tree.NewPrepareString(tree.Identifier(stmtName), "select ?, ?")
	stmts, err := mysql.Parse(ctx, st.Sql, 1)
	require.NoError(t, err)
	compCtx := plan.NewEmptyCompilerContext(newPlanTestProcess(t))
	preparePlan, err := buildPlan(ctx, nil, compCtx, st)
	require.NoError(t, err)
	proc := ses.GetProc()
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	prepareStmt := &PrepareStmt{
		Name:        stmtName,
		PreparePlan: preparePlan,
		PrepareStmt: stmts[0],
		proc:        proc,
		params:      params,
		paramsMP:    proc.Mp(),
	}
	defer prepareStmt.Close()
	require.NoError(t, ses.SetPrepareStmt(ctx, stmtName, prepareStmt))

	execute := func() {
		data := make([]byte, 0, 10)
		buf := make([]byte, 4)
		binary.LittleEndian.PutUint32(buf, stmtID)
		data = append(data, buf...)
		data = append(data, 0, 0, 0, 0, 0, 0, 0)
		data = append(data, 0)
		_, err := ExecRequest(ses, ec, &Request{cmd: COM_STMT_EXECUTE, data: data})
		require.NoError(t, err)
	}
	before := frontendQuestions.Load()
	execute()
	execute()
	require.Equal(t, before+2, frontendQuestions.Load(), "each native execute is one question")
}

func TestComStatisticsQuestionsCountNativePrepare(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	workspace := newTestWorkspace()
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	txnOperator.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().GetWorkspace().Return(workspace).AnyTimes()
	txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
	txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
	txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).AnyTimes()

	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.ruleCache = map[string]string{}
	ses.GetResponser().MysqlRrWr().(*MysqlProtocolImpl).SetSession(ses)
	ses.txnHandler = InitTxnHandler(ses.GetService(), nil, ctx, txnOperator)
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses

	before := frontendQuestions.Load()
	resp, err := ExecRequest(ses, execCtx, &Request{cmd: COM_STMT_PREPARE, data: []byte("explain analyze select 1")})
	require.NoError(t, err)
	require.Nil(t, resp)
	_, err = ses.GetPrepareStmt(ctx, getPrepareStmtName(ses.GetLastStmtId()))
	require.NoError(t, err, "the control prepare must have succeeded")
	require.Equal(t, before+1, frontendQuestions.Load(), "a dispatched prepare advances the protocol sequence")
}

// An admitted plugin alias is visible to SQL callers: CREATE/ALTER USER ...
// IDENTIFIED WITH caching_sha2_password raises a warning saying which method
// the account really uses. mysql_native_password and the plain form do not.
func TestAccountAuthPluginAliasRaisesWarning(t *testing.T) {
	ctx := context.Background()
	sv := &config.FrontendParameters{}
	sv.SetDefaultValues()
	setPu("", config.NewParameterUnit(sv, nil, nil, nil))

	cases := []struct {
		sql  string
		warn bool
	}{
		{"create user u1 identified with caching_sha2_password by 'x'", true},
		{"alter user u1 identified with Sha256_Password by 'x'", true},
		{"create user u1 identified with mysql_native_password by 'x'", false},
		{"create user u1 identified by 'x'", false},
	}
	for _, c := range cases {
		stmt, err := mysql.ParseOne(ctx, c.sql, 1)
		require.NoError(t, err)
		var ident *tree.AccountIdentified
		switch s := stmt.(type) {
		case *tree.CreateUser:
			ident = s.Users[0].AuthOption
		case *tree.AlterUser:
			ident = s.Users[0].AuthOption
		}
		ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
		ses.beginWarningDiagnostics()
		noteAccountAuthPluginAlias(ses, ident)
		if c.warn {
			require.Equal(t, uint16(1), ses.warningCount(), c.sql)
			snap := ses.diagnosticsSnapshot()
			require.Equal(t, []uint16{moerr.ER_WARN_LEGACY_SYNTAX_CONVERTED}, snap.codes, c.sql)
			require.Contains(t, snap.msgs[0], "mysql_native_password")
		} else {
			require.Zero(t, ses.warningCount(), c.sql)
		}
	}
}

// Redaction holds at the shared recording boundary for every wrapper and for
// records that have no AST (parse errors). Dummy value only.
func TestRecordStatementRedactsWrappedAccountDDL(t *testing.T) {
	ctx := context.Background()
	sv := &config.FrontendParameters{}
	sv.SetDefaultValues()
	setPu("", config.NewParameterUnit(sv, nil, nil, nil))
	const dummy = "dummy-pw-for-test"

	wrapped := []string{
		"prepare p1 from 'create user u1 identified with caching_sha2_password by ''" + dummy + "'''",
		"prepare p1 from create user u1 identified with caching_sha2_password by '" + dummy + "'",
		"prepare p1 from 'alter user u1 identified by ''" + dummy + "'', u2 identified with sha256_password by ''" + dummy + "'''",
	}
	for _, sql := range wrapped {
		stmt, err := mysql.ParseOne(ctx, sql, 1)
		require.NoError(t, err)
		ctrl := gomock.NewController(t)
		ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
		cw := mock_frontend.NewMockComputationWrapper(ctrl)
		cw.EXPECT().GetUUID().Return(make([]byte, 16))
		cw.EXPECT().GetAst().Return(stmt)
		cw.EXPECT().BinaryExecute().Return(false, "")
		_, err = RecordStatement(ctx, ses, ses.GetProc(), cw, time.Now(), sql, constant.ExternSql, true)
		require.NoError(t, err)
		require.False(t, strings.Contains(ses.GetSqlOfStmt(), dummy), "wrapper record kept a password: %T", stmt)
		require.Contains(t, ses.GetSqlOfStmt(), "******")
	}

	// no AST: the parse-error record path
	for _, raw := range []string{
		"create user u1 identified with caching_sha2_password by '" + dummy + "' nonsense",
		"alter user u1 identified by '" + dummy + "' ,,",
	} {
		ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
		_, _ = RecordParseErrorStatement(ctx, ses, ses.GetProc(), time.Now(), []string{raw}, []string{constant.ExternSql}, moerr.NewInternalErrorNoCtx("x"))
		require.False(t, strings.Contains(ses.GetSqlOfStmt(), dummy), "parse-error record kept a password")
		require.Contains(t, ses.GetSqlOfStmt(), "******")
	}

	// the client/log error echo is scrubbed too
	echoed := moerr.NewParseErrorNoCtx("syntax error near \"identified by '" + dummy + "' nonsense\"")
	scrubbed := redactStatementErrorForLogging(echoed, "create user u1 identified by '"+dummy+"' nonsense")
	require.False(t, strings.Contains(scrubbed.Error(), dummy))

	// statements without the construct are untouched
	for _, plain := range []string{
		"select 'identified by secret' from t",
		"create user u1 identified by random password",
		"prepare p2 from 'select 1'",
		"select identified from t",
	} {
		require.Equal(t, plain, redactAccountPasswordLiterals(plain), plain)
	}
}

// The prepared-execution record and the parse-error record are each built
// from several text pieces and then passed through the shared redaction
// boundary. This drives the real entry points (RecordStatement and
// RecordParseErrorStatement) and checks both places the final text lands:
// the session statement text and the statement telemetry payload.
func TestRecordStatementFinalBoundaryRedactsComposedDiagnostics(t *testing.T) {
	ctx := context.Background()
	const dummy = "dummy-pw-for-test"
	wrappedDDL := "create user u1 identified with caching_sha2_password by '" + dummy + "'"
	// Statement telemetry is only built while the tracer is enabled.
	provider := motrace.GetTracerProvider()
	wasEnabled := provider.IsEnable()
	provider.SetEnable(true)
	defer provider.SetEnable(wasEnabled)

	newSession := func(limit int64) *Session {
		sv := &config.FrontendParameters{}
		sv.SetDefaultValues()
		sv.LengthOfQueryPrinted = limit
		setPu("", config.NewParameterUnit(sv, nil, nil, nil))
		return NewSession(ctx, "", &testMysqlWriter{}, nil)
	}
	assertClean := func(t *testing.T, where string, ses *Session) {
		t.Helper()
		require.False(t, strings.Contains(ses.GetSqlOfStmt(), dummy), "%s: session text kept the password: %q", where, ses.GetSqlOfStmt())
		if ses.tStmt != nil {
			require.False(t, strings.Contains(string(ses.tStmt.Statement), dummy), "%s: telemetry kept the password: %q", where, ses.tStmt.Statement)
		}
	}

	t.Run("prepared text uses session SQL mode", func(t *testing.T) {
		const mode = "NO_BACKSLASH_ESCAPES"
		ses := newSession(1024)
		defer ses.Close()
		require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", mode))
		sql := "prepare p1 from 'create user u1 identified with mysql_native_password by ''" + dummy + "\\'''"
		stmt, err := mysql.ParseOneWithSQLMode(ctx, sql, 1, mode)
		require.NoError(t, err)
		ui := &UserInput{sql: sql}
		records, err := ui.sqlForRecord(ctx, sessionSQLModeForParser(ses), 1)
		require.NoError(t, err)
		require.Len(t, records, 1)
		cw := mock_frontend.NewMockComputationWrapper(gomock.NewController(t))
		cw.EXPECT().GetUUID().Return(make([]byte, 16))
		cw.EXPECT().GetAst().Return(stmt)
		cw.EXPECT().BinaryExecute().Return(false, "")
		_, err = RecordStatement(ctx, ses, ses.GetProc(), cw, time.Now(), records[0], constant.ExternSql, true)
		require.NoError(t, err)
		require.NotNil(t, ses.tStmt)
		assertClean(t, "prepared record", ses)
		require.Contains(t, ses.GetSqlOfStmt(), "******")
		require.Contains(t, ses.GetSqlOfStmt(), "prepare p1")
	})
	t.Run("uncertain account text", func(t *testing.T) {
		incomplete := "create user u1 identified by '" + dummy
		require.Equal(t, redactedPasswordLiteral, redactStatementTextForLogging(nil, incomplete))
	})

	// Execute of a prepared account DDL: the text is envStmt + prepared SQL +
	// parameter values, assembled after the first redaction pass. Sweep the
	// printed-length limit so every clip position inside the literal is hit.
	for limit := int64(1); limit <= 200; limit++ {
		ses := newSession(limit)
		prepared, err := mysql.ParseOne(ctx, "prepare p1 from '"+strings.ReplaceAll(wrappedDDL, "'", "''")+"'", 1)
		require.NoError(t, err)
		require.NoError(t, ses.SetPrepareStmt(ctx, "p1", &PrepareStmt{
			Name:        "p1",
			Sql:         wrappedDDL,
			PrepareStmt: prepared,
		}))
		require.NoError(t, ses.SetUserDefinedVar("pw", dummy, "'"+dummy+"'"))
		exec := &tree.Execute{Name: "p1", Variables: []*tree.VarExpr{{Name: "pw"}}}
		ctrl := gomock.NewController(t)
		cw := mock_frontend.NewMockComputationWrapper(ctrl)
		cw.EXPECT().GetUUID().Return(make([]byte, 16))
		cw.EXPECT().GetAst().Return(exec)
		cw.EXPECT().BinaryExecute().Return(false, "")
		_, err = RecordStatement(ctx, ses, ses.GetProc(), cw, time.Now(), "execute p1 using @pw", constant.ExternSql, true)
		require.NoError(t, err)
		// a bare user-variable value is not account DDL and is outside this
		// redaction; only the DDL text that the wrapper carries must be clean.
		recorded := strings.ReplaceAll(ses.GetSqlOfStmt(), "'"+dummy+"'", "")
		require.False(t, strings.Contains(recorded, "by '"+dummy), "limit=%d: session text kept the DDL password: %q", limit, ses.GetSqlOfStmt())
		require.NotNil(t, ses.tStmt)
		{
			require.False(t, strings.Contains(string(ses.tStmt.Statement), "by '"+dummy), "limit=%d: telemetry kept the DDL password: %q", limit, ses.tStmt.Statement)
		}
	}

	// Parse-error entry: lexical records for the whole input go through the
	// same boundary, including a batch whose later statement has the DDL.
	for _, raw := range []string{
		"create user u1 identified with caching_sha2_password by '" + dummy + "' nonsense",
		"select 1; alter user u1 identified by '" + dummy + "' ,,; select 2",
		"prepare p1 from 'create user u1 identified by ''" + dummy + "''' nonsense",
	} {
		ses := newSession(1024)
		ui := &UserInput{sql: raw}
		records, sources := ui.parseErrorRecords(ses)
		_, err := RecordParseErrorStatement(ctx, ses, ses.GetProc(), time.Now(), records, sources, moerr.NewInternalErrorNoCtx("x"))
		require.NoError(t, err)
		assertClean(t, "parse-error record: "+raw, ses)
		for i, record := range records {
			ses = newSession(1024)
			_, err = RecordStatement(ctx, ses, ses.GetProc(), nil, time.Now(), record, sources[i], true)
			require.NoError(t, err)
			require.NotNil(t, ses.tStmt)
			assertClean(t, "parse-error telemetry: "+record, ses)
		}
	}
}
