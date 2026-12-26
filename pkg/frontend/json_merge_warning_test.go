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
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
)

type frontendJSONMergeWarningSink struct {
	codes []uint16
	msgs  []string
}

func (s *frontendJSONMergeWarningSink) AppendWarningDiagnostic(code uint16, msg string) {
	s.codes = append(s.codes, code)
	s.msgs = append(s.msgs, msg)
}

func TestContainsJSONMergeCall(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		want bool
	}{
		{name: "direct", sql: "select json_merge('[1]', '[2]')", want: true},
		{name: "uppercase", sql: "SELECT JSON_MERGE('[1]', '[2]')", want: true},
		{name: "space before paren", sql: "select json_merge ('[1]', '[2]')", want: true},
		{name: "preceding block comment", sql: "select /*c*/json_merge('[1]', '[2]')", want: true},
		{name: "case and whitespace with block comment gap", sql: "select JSON_MERGE\n /* gap */ ( '[1]', '[2]' )", want: true},
		{name: "line comment gap", sql: "select json_merge -- gap\n ('[1]', '[2]')", want: true},
		{name: "hash comment gap", sql: "select json_merge # gap\n ('[1]', '[2]')", want: true},
		{name: "escaped and doubled quotes before call", sql: `select 'a\'', 'b''c', json_merge('[1]', '[2]')`, want: true},
		{name: "escaped backslash before closing quote", sql: `select 'a\\', json_merge('[1]', '[2]')`, want: true},
		{name: "versioned executable comment", sql: "select /*!80000 json_merge(a, b) */ from t", want: true},
		{name: "unversioned executable comment", sql: "select /*! json_merge(a, b) */ from t", want: true},
		{name: "paren inside executable comment", sql: "select json_merge /*!80000 (a, b) */ from t", want: true},
		{name: "quoted literal", sql: `select 'json_merge("x")'`, want: false},
		{name: "double quoted literal", sql: `select "json_merge('[1]','[2]')"`, want: false},
		{name: "dollar quoted literal", sql: `select $$json_merge('[1]','[2]')$$`, want: false},
		{name: "unterminated quote", sql: `select 'json_merge("[1]")`, want: false},
		{name: "quoted identifier", sql: "select `json_merge`", want: false},
		{name: "quoted identifier with paren", sql: "select `json_merge`(a, b) from t", want: false},
		{name: "block comment", sql: "select /* json_merge('[1]','[2]') */ 1", want: false},
		{name: "unterminated block comment", sql: "select /* json_merge('[1]','[2]')", want: false},
		{name: "line comment with newline", sql: "select 1 -- json_merge('[1]','[2]')\n", want: false},
		{name: "line comment at eof", sql: "select 1 -- json_merge('[1]','[2]')", want: false},
		{name: "hash comment at eof", sql: "select 1 # json_merge('[1]','[2]')", want: false},
		{name: "identifier without paren", sql: "select json_merge from t", want: false},
		{name: "identifier at eof with gap", sql: "select json_merge   ", want: false},
		{name: "longer identifier patch", sql: "select json_merge_patch('[1]', '[2]')", want: false},
		{name: "longer identifier preserve", sql: "select json_merge_preserve('[1]', '[2]')", want: false},
		{name: "short sql without token", sql: "select 1", want: false},
		{name: "lex error before call", sql: "select [json_merge(a, b)", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, containsJSONMergeCall(tc.sql))
		})
	}
}

func TestBuildPlanWithPrepareModeReusesJSONMergeWarningLifecycle(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL,
		`select json_merge('{"a":1}', '{"b":2}')`, 1)
	require.NoError(t, err)
	defer stmt.Free()

	sink := new(frontendJSONMergeWarningSink)
	compilerCtx := plan.NewEmptyCompilerContext()
	compilerCtx.SetContext(plan.WithJSONMergeWarningContext(
		ctx, sink, plan.JSONMergeWarningUser))

	_, err = buildPlanWithPrepareMode(ctx, nil, compilerCtx, stmt, false)
	require.NoError(t, err)
	_, err = buildPlanForCompileRetry(ctx, nil, compilerCtx, stmt, false, nil)
	require.NoError(t, err)

	require.Equal(t, []uint16{moerr.ER_WARN_DEPRECATED_SYNTAX}, sink.codes)
	require.Equal(t, []string{plan.JSONMergeDeprecatedWarning}, sink.msgs)
}

func TestJSONMergeWarningProductionEntrySurvivesCompileRetry(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL,
		"select json_merge('[1]', '[2]')", 1)
	require.NoError(t, err)
	defer stmt.Free()

	input := &UserInput{sql: "select json_merge('[1]', '[2]')"}
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	execCtx.proc = ses.GetProc()
	execCtx.input = input
	execCtx.stmt = stmt
	ses.GetTxnCompileCtx().SetExecCtx(execCtx)

	// Enter through the same statement boundary used by doComQuery instead of
	// manually installing a warning origin in the compiler context.
	resetDiagnosticsForStatement(ses, execCtx, input, stmt)
	_, err = buildPlanWithPrepareMode(ctx, ses, ses.GetTxnCompileCtx(), stmt, false)
	require.NoError(t, err)
	_, err = buildPlanForCompileRetry(ctx, ses, ses.GetTxnCompileCtx(), stmt, false, nil)
	require.NoError(t, err)

	info := ses.diagnosticsSnapshot()
	require.Len(t, info.records, 1)
	require.Equal(t, "Warning", info.records[0].Level)
	require.Equal(t, moerr.ER_WARN_DEPRECATED_SYNTAX, info.records[0].Code)
	require.Equal(t, plan.JSONMergeDeprecatedWarning, info.records[0].Message)
	require.Equal(t, uint64(1), info.total)
	require.Equal(t, uint16(1), ses.statementWarningCount())

	// A prepared EXECUTE compile retry must stay silent even on a fresh AST.
	ses.resetDiagnostics()
	freshStmt, err := parsers.ParseOne(ctx, dialect.MYSQL,
		"select json_merge('[1]', '[2]')", 1)
	require.NoError(t, err)
	defer freshStmt.Free()
	_, err = buildPlanForCompileRetry(ctx, ses, ses.GetTxnCompileCtx(), freshStmt, false, &PrepareStmt{Name: "p"})
	require.NoError(t, err)
	require.Empty(t, ses.diagnosticsSnapshot().records)
	require.Equal(t, uint16(0), ses.statementWarningCount())
}

func TestBeginJSONMergeWarningStatementRecognizesAllPrepareAndExecuteForms(t *testing.T) {
	// Nil guards must be safe.
	beginJSONMergeWarningStatement(nil, &ExecCtx{}, &UserInput{}, nil)
	beginJSONMergeWarningStatement(&Session{}, nil, &UserInput{}, nil)

	for _, tc := range []struct {
		name       string
		stmt       tree.Statement
		input      *UserInput
		wantSet    bool
		wantOrigin plan.JSONMergeWarningOrigin
	}{
		{name: "prepare stmt", stmt: &tree.PrepareStmt{}, input: &UserInput{}, wantSet: true, wantOrigin: plan.JSONMergeWarningUser},
		{name: "prepare string", stmt: &tree.PrepareString{}, input: &UserInput{}, wantSet: true, wantOrigin: plan.JSONMergeWarningUser},
		{name: "prepare var", stmt: &tree.PrepareVar{}, input: &UserInput{}, wantSet: true, wantOrigin: plan.JSONMergeWarningUser},
		{name: "text execute", stmt: &tree.Execute{}, input: &UserInput{sql: "execute p"}, wantSet: true, wantOrigin: plan.JSONMergeWarningInternalReprepare},
		{name: "binary execute", stmt: &tree.Select{}, input: &UserInput{sql: "execute __mo_stmt_id_1", isBinaryProtExecute: true}, wantSet: true, wantOrigin: plan.JSONMergeWarningInternalReprepare},
		{name: "ordinary non-json-merge", stmt: &tree.Select{}, input: &UserInput{sql: "select 1"}, wantSet: true, wantOrigin: plan.JSONMergeWarningUser},
		{name: "stored procedure call", stmt: &tree.CallStmt{}, input: &UserInput{sql: "call jm_p()"}, wantSet: true, wantOrigin: plan.JSONMergeWarningUser},
	} {
		t.Run(tc.name, func(t *testing.T) {
			execCtx := &ExecCtx{}
			beginJSONMergeWarningStatement(&Session{}, execCtx, tc.input, tc.stmt)
			origin, ok := plan.JSONMergeWarningOriginFromContext(execCtx.reqCtx)
			require.Equal(t, tc.wantSet, ok)
			if tc.wantSet {
				require.Equal(t, tc.wantOrigin, origin)
			}
		})
	}
}

func TestRebuildPreparePlanSuppressesJSONMergeWarningAndRestoresContext(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select json_merge('[1]', '[2]')", 1)
	require.NoError(t, err)
	defer stmt.Free()

	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	execCtx.proc = ses.GetProc()
	origCtx := plan.WithJSONMergeWarningContext(ctx, ses, plan.JSONMergeWarningUser)
	execCtx.reqCtx = origCtx
	ses.GetTxnCompileCtx().SetExecCtx(execCtx)

	prepared := &PrepareStmt{
		Name:        "jm_ps",
		Sql:         "select json_merge('[1]', '[2]')",
		PrepareStmt: stmt,
	}

	// Normal rebuild suppresses warnings and restores the prior user context.
	_, err = rebuildPreparePlan(execCtx, ses, prepared, func(
		reqCtx context.Context,
		s FeSession,
		compiler plan.CompilerContext,
		st tree.Statement,
	) (*plan.Plan, error) {
		origin, ok := plan.JSONMergeWarningOriginFromContext(compiler.GetContext())
		require.True(t, ok)
		require.Equal(t, plan.JSONMergeWarningInternalReprepare, origin)
		return buildPlan(reqCtx, s, compiler, st)
	})
	require.NoError(t, err)
	require.Empty(t, ses.diagnosticsSnapshot().records)
	restoredOrigin, ok := plan.JSONMergeWarningOriginFromContext(ses.GetTxnCompileCtx().GetContext())
	require.True(t, ok)
	require.Equal(t, plan.JSONMergeWarningUser, restoredOrigin)

	// Failed rebuild must also restore the prior context without leaking suppression.
	wantErr := errors.New("rebuild failed")
	_, err = rebuildPreparePlan(execCtx, ses, prepared, func(
		_ context.Context,
		_ FeSession,
		compiler plan.CompilerContext,
		_ tree.Statement,
	) (*plan.Plan, error) {
		origin, ok := plan.JSONMergeWarningOriginFromContext(compiler.GetContext())
		require.True(t, ok)
		require.Equal(t, plan.JSONMergeWarningInternalReprepare, origin)
		return nil, wantErr
	})
	require.ErrorIs(t, err, wantErr)
	restoredOrigin, ok = plan.JSONMergeWarningOriginFromContext(ses.GetTxnCompileCtx().GetContext())
	require.True(t, ok)
	require.Equal(t, plan.JSONMergeWarningUser, restoredOrigin)
}

func TestSessionAppendWarningDiagnosticHandlesNilErrInfo(t *testing.T) {
	ses := &Session{}
	ses.AppendWarningDiagnostic(moerr.ER_WARN_DEPRECATED_SYNTAX, plan.JSONMergeDeprecatedWarning)
	require.Equal(t, uint16(0), ses.statementWarningCount())
}

func TestCachedPlanForInputRespectsSQLModeAndExecutableComments(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	for _, tc := range []struct {
		name         string
		sessionMode  string
		inputMode    string
		useInputMode bool
		sql          string
		wantCacheHit bool
	}{
		{
			name:         "executable_comment_bypasses_cache",
			sql:          "SELECT /*!80000 JSON_MERGE(a, b) */ FROM t",
			wantCacheHit: false,
		},
		{
			name:         "no_backslash_escapes_session_mode_bypasses_cache",
			sessionMode:  "NO_BACKSLASH_ESCAPES",
			sql:          `SELECT 'x\' AS prefix, JSON_MERGE(a, b) FROM t`,
			wantCacheHit: false,
		},
		{
			name:         "no_backslash_escapes_input_mode_bypasses_cache",
			inputMode:    "NO_BACKSLASH_ESCAPES",
			useInputMode: true,
			sql:          `SELECT 'x\' AS prefix, JSON_MERGE(a, b) FROM t`,
			wantCacheHit: false,
		},
		{
			name:         "default_mode_backslash_escaped_quote_keeps_cache",
			sql:          `SELECT 'x\' AS prefix, JSON_MERGE(a, b) ' FROM t`,
			wantCacheHit: true,
		},
		{
			name:         "ansi_quotes_quoted_name_keeps_cache",
			sessionMode:  "ANSI_QUOTES",
			sql:          `SELECT "json_merge"(a, b) FROM t`,
			wantCacheHit: true,
		},
		{
			name:         "no_backslash_escapes_double_quote_bypasses_cache",
			sessionMode:  "NO_BACKSLASH_ESCAPES",
			sql:          `SELECT "x\" AS prefix, JSON_MERGE(a, b) FROM t`,
			wantCacheHit: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
			if tc.sessionMode != "" {
				require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", tc.sessionMode))
			}
			input := &UserInput{
				sql:              tc.sql,
				useParserSQLMode: tc.useInputMode,
				parserSQLMode:    tc.inputMode,
			}
			input.genHash()
			ses.cacheTestPlan(input.getHash(), []tree.Statement{&tree.Select{}}, []*plan.Plan{{}})
			require.True(t, ses.planCache.isCached(input.getHash()))

			got := cachedPlanForInput(ses, input)
			if tc.wantCacheHit {
				require.NotNil(t, got)
				require.True(t, ses.planCache.isCached(input.getHash()))
			} else {
				require.Nil(t, got)
				require.False(t, ses.planCache.isCached(input.getHash()))
			}
		})
	}
}

func TestSendPrepareResponseEmitsSessionWarningCount(t *testing.T) {
	ctx := context.Background()
	setSessionAlloc("", NewLeakCheckAllocator())
	sv, err := getSystemVariables("test/system_vars_config.toml")
	require.NoError(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)

	for _, tc := range []struct {
		name      string
		sql       string
		wantCount uint16
	}{
		{
			name:      "single_json_merge_warning",
			sql:       "select json_merge(?, ?)",
			wantCount: 1,
		},
		{
			name:      "two_json_merge_warnings",
			sql:       "select json_merge(?, ?), JSON_MERGE('[1]', ?)",
			wantCount: 2,
		},
		{
			name:      "json_merge_preserve_zero_warnings",
			sql:       "select json_merge_preserve(?, ?)",
			wantCount: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := &prepareResponseCaptureConn{}
			ioses, err := NewIOSession(conn, pu, "")
			require.NoError(t, err)
			proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
			proto.capability &^= CLIENT_DEPRECATE_EOF
			ses := &Session{
				feSessionImpl: feSessionImpl{
					txnHandler: &TxnHandler{},
				},
				errInfo: &errInfo{},
			}
			proto.SetSession(ses)

			st := tree.NewPrepareString(tree.Identifier(getPrepareStmtName(1)), tc.sql)
			stmts, err := mysql.Parse(ctx, st.Sql, 1)
			require.NoError(t, err)
			defer func() {
				for _, s := range stmts {
					s.Free()
				}
			}()

			compCtx := plan.NewEmptyCompilerContext()
			compCtx.SetContext(plan.WithJSONMergeWarningContext(ctx, ses, plan.JSONMergeWarningUser))
			preparePlan, err := buildPlan(ctx, nil, compCtx, st)
			require.NoError(t, err)

			prepareStmt := &PrepareStmt{
				Name:        preparePlan.GetDcl().GetPrepare().GetName(),
				PreparePlan: preparePlan,
				PrepareStmt: stmts[0],
			}
			require.Equal(t, tc.wantCount, ses.statementWarningCount())
			require.NoError(t, proto.SendPrepareResponse(ctx, prepareStmt))

			packets := splitProtocolPackets(t, conn.writes)
			require.NotEmpty(t, packets)
			require.Len(t, packets[0], 12)
			require.Equal(t, byte(0), packets[0][0])
			require.Equal(t, tc.wantCount, binary.LittleEndian.Uint16(packets[0][10:12]))
		})
	}
}

func TestResetDiagnosticsForStatementIsolatesMultiStatementAndBackSessionWarnings(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	execCtx.proc = ses.GetProc()
	ses.GetTxnCompileCtx().SetExecCtx(execCtx)

	// Statement 1: EXECUTE suppresses JSON_MERGE warnings.
	resetDiagnosticsForStatement(ses, execCtx, &UserInput{sql: "execute p"}, &tree.Execute{})
	origin, ok := plan.JSONMergeWarningOriginFromContext(execCtx.reqCtx)
	require.True(t, ok)
	require.Equal(t, plan.JSONMergeWarningInternalReprepare, origin)

	// Statement 2: CALL in the same reused ExecCtx must NOT inherit EXECUTE's suppression.
	resetDiagnosticsForStatement(ses, execCtx, &UserInput{sql: "call jm_p()"}, &tree.CallStmt{})
	origin, ok = plan.JSONMergeWarningOriginFromContext(execCtx.reqCtx)
	require.True(t, ok)
	require.Equal(t, plan.JSONMergeWarningUser, origin)

	// Statement 3: Ordinary SELECT 1 also gets a fresh User warning context.
	resetDiagnosticsForStatement(ses, execCtx, &UserInput{sql: "select 1"}, &tree.Select{})
	origin, ok = plan.JSONMergeWarningOriginFromContext(execCtx.reqCtx)
	require.True(t, ok)
	require.Equal(t, plan.JSONMergeWarningUser, origin)

	// Statement 4: Derived statement preserves enclosing User context and diagnostics.
	ses.AppendWarningDiagnostic(moerr.ER_WARN_DEPRECATED_SYNTAX, plan.JSONMergeDeprecatedWarning)
	ses.ReplaceDerivedStmt(true)
	resetDiagnosticsForStatement(ses, execCtx, &UserInput{sql: "select 1"}, &tree.Select{})
	ses.ReplaceDerivedStmt(false)
	origin, ok = plan.JSONMergeWarningOriginFromContext(execCtx.reqCtx)
	require.True(t, ok)
	require.Equal(t, plan.JSONMergeWarningUser, origin)
	require.Equal(t, uint16(1), ses.statementWarningCount())

	// Statement 5: Internal statement preserves client diagnostics while suppressing new JSON_MERGE warnings.
	resetDiagnosticsForStatement(ses, execCtx, &UserInput{sql: "select json_merge('[1]','[2]')", isInternalInput: true}, &tree.Select{})
	origin, ok = plan.JSONMergeWarningOriginFromContext(execCtx.reqCtx)
	require.True(t, ok)
	require.Equal(t, plan.JSONMergeWarningInternalReprepare, origin)
	require.Equal(t, uint16(1), ses.statementWarningCount())

	// backSession forwards warnings ONLY when executing inside an active procedure scope.
	backSes := &backSession{}
	sink, implementsSink := any(backSes).(plan.JSONMergeWarningSink)
	require.True(t, implementsSink, "backSession must implement JSONMergeWarningSink for stored procedures")

	ses.resetDiagnostics()
	sink.AppendWarningDiagnostic(moerr.ER_WARN_DEPRECATED_SYNTAX, plan.JSONMergeDeprecatedWarning)
	require.Zero(t, ses.statementWarningCount())

	backSes.procedure = &procedureExecutionScope{diagnostics: ses}
	sink.AppendWarningDiagnostic(moerr.ER_WARN_DEPRECATED_SYNTAX, plan.JSONMergeDeprecatedWarning)
	require.Equal(t, uint16(1), ses.statementWarningCount())
	require.Equal(t, moerr.ER_WARN_DEPRECATED_SYNTAX, ses.diagnosticsSnapshot().records[0].Code)
}
