// Copyright 2022 Matrix Origin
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

package frontend

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/prashantv/gostub"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/constant"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/geo"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	plan0 "github.com/matrixorigin/matrixone/pkg/pb/plan"
	pbstats "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/explain"
	planfunction "github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/stage/stageutil"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	txnclient "github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func init() {
	motrace.Init(context.Background(), motrace.EnableTracer(false))
	motrace.DisableLogErrorReport(true)
}

func mockRecordStatement(ctx context.Context) (context.Context, *gostub.Stubs) {
	stubs := gostub.Stub(&RecordStatement, func(context.Context, *Session, *process.Process, ComputationWrapper, time.Time, string, string, bool) (context.Context, error) {
		return ctx, nil
	})
	return ctx, stubs
}

func TestSessionTimestampToUnixNano(t *testing.T) {
	maximum := float64(math.MaxInt64) / 1e9
	for _, tc := range []struct {
		name    string
		seconds float64
		want    int64
	}{
		{"whole", 1704067200, 1704067200000000000},
		{"one_microsecond", 1704067200.000001, 1704067200000001000},
		{"fraction_123456", 1704067200.123456, 1704067200123456000},
		{"fraction_125000", 1704067200.125, 1704067200125000000},
		{"fraction_250000", 1704067200.25, 1704067200250000000},
		{"fraction_375000", 1704067200.375, 1704067200375000000},
		{"fraction_500000", 1704067200.5, 1704067200500000000},
		{"fraction_625000", 1704067200.625, 1704067200625000000},
		{"fraction_750000", 1704067200.75, 1704067200750000000},
		{"fraction_875000", 1704067200.875, 1704067200875000000},
		{"fraction_999999", 1704067200.999999, 1704067200999999000},
		{"zero", 0, 0},
		{"smallest_positive", math.SmallestNonzeroFloat64, 0},
		{"below_half_microsecond", math.Nextafter(0.0000005, 0), 0},
		{"half_microsecond_even_down", 0.0000005, 0},
		{"above_half_microsecond", math.Nextafter(0.0000005, 1), 1000},
		{"half_microsecond_even_up", 0.0000015, 2000},
		{"binary_half_even_down", 1.0078125, 1007812000},
		{"binary_half_even_up", 1.0234375, 1023438000},
		{"below_whole_second", math.Nextafter(1, 0), 999999000},
		{"fraction_does_not_carry", 1.9999999, 1999999000},
		{"maximum_whole", 9223372036, 9223372036000000000},
		{"below_maximum", math.Nextafter(maximum, 0), 9223372036854774000},
		{"maximum", maximum, 9223372036854775000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := sessionTimestampToUnixNano(tc.seconds)
			require.Equal(t, tc.want, got)
			require.Zero(t, got%int64(time.Microsecond))
			require.GreaterOrEqual(t, got, int64(0))
		})
	}
}

func TestSessionTimestampConversionDomain(t *testing.T) {
	variable := gSysVarsDefs["timestamp"]
	maximum := float64(math.MaxInt64) / 1e9
	for _, value := range []float64{0, math.SmallestNonzeroFloat64, maximum} {
		converted, err := variable.Type.Convert(value)
		require.NoError(t, err)
		require.Equal(t, value, converted)
	}
	for _, value := range []float64{-1, math.NaN(), math.Inf(-1), math.Inf(1), math.Nextafter(maximum, math.Inf(1))} {
		_, err := variable.Type.Convert(value)
		require.Error(t, err)
	}
}

func TestDoComQueryParseErrorReplacesPreviousDiagnostics(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	ses.appendErrorDiagnostic(1000, "stale diagnostic marker")
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses

	err := doComQuery(ses, execCtx, &UserInput{sql: "select from"})
	require.Error(t, err)
	// sendErrPacket records the final client-facing error after doComQuery
	// returns. Mirror that protocol step here so this test exercises the same
	// diagnostics lifecycle without opening a network connection.
	ses.appendErrorDiagnostic(1064, err.Error())

	info := ses.diagnosticsSnapshot()
	require.Equal(t, 1, info.length())
	require.Equal(t, []uint16{1064}, info.codes)
	require.NotContains(t, info.msgs, "stale diagnostic marker")
	t.Run("restore outer statement after parse error", func(t *testing.T) {
		previous := ses.GetStmtInfo()
		t.Cleanup(func() { ses.SetTStmt(previous) })
		outer := &motrace.StatementInfo{Statement: []byte("outer statement")}
		ses.SetTStmt(outer)
		ses.appendErrorDiagnostic(1000, "stale diagnostic marker")
		execCtx := newTestExecCtx(ctx, ctrl)
		execCtx.ses = ses
		err := doComQuery(ses, execCtx, &UserInput{sql: "select from"})
		require.Error(t, err)
		require.Same(t, outer, ses.GetStmtInfo(), "a nested request must return the outer statement to its owner")
		ses.appendErrorDiagnostic(1064, err.Error())
		info := ses.diagnosticsSnapshot()
		require.Equal(t, 1, info.length())
		require.Equal(t, []uint16{1064}, info.codes)
		require.NotContains(t, info.msgs, "stale diagnostic marker")
	})
}

func TestDoComQueryParseErrorRedactsMongoDBSelector(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses

	sql := `select * from mongo_events where __mo_query = '{"filter":{"password":"super-secret-value"}}`
	err := doComQuery(ses, execCtx, &UserInput{sql: sql})
	require.Error(t, err)
	assertMongoDBSelectorIsRedacted(t, ses.GetSqlOfStmt())
	assertMongoDBSelectorIsAbsent(t, err.Error())
	redactedErr := redactStatementErrorForLogging(err, sql).Error()
	require.Contains(t, redactedErr, "<redacted MongoDB __mo_query statement>")
	assertMongoDBSelectorIsAbsent(t, redactedErr)
}

func TestDoComQueryPrepareMultiReplacesPreviousDiagnostics(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	ses.SetCmd(COM_STMT_PREPARE)
	ses.appendErrorDiagnostic(1000, "stale diagnostic marker")
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses

	err := doComQuery(ses, execCtx, &UserInput{sql: "prepare __mo_stmt_1 from select 1; select 2"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "prepare multi statements")
	ses.appendErrorDiagnostic(1235, err.Error())

	info := ses.diagnosticsSnapshot()
	require.Equal(t, 1, info.length())
	require.Equal(t, []uint16{1235}, info.codes)
	require.NotContains(t, info.msgs, "stale diagnostic marker")
}

func TestDoComQueryRejectsMultiStatementWrappers(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	ctrl := gomock.NewController(t)
	ses, execCtx := newAnalyzeHandlerTestSession(t, ctrl)
	defer ses.Close()
	ses.SetCmd(COM_QUERY)
	ses.GetResponser().MysqlRrWr().SetU32(CAPABILITY, CLIENT_MULTI_RESULTS)
	execCtx.reqCtx = ctx

	first := mock_frontend.NewMockComputationWrapper(ctrl)
	second := mock_frontend.NewMockComputationWrapper(ctrl)
	first.EXPECT().Free()
	second.EXPECT().Free()
	stubs := gostub.Stub(&GetComputationWrapper, func(
		*ExecCtx, string, string, engine.Engine, *process.Process, *Session,
	) ([]ComputationWrapper, error) {
		return []ComputationWrapper{first, second}, nil
	})
	t.Cleanup(stubs.Reset)

	// A wrapper may be produced after SQL rewrite. Check the wrapper boundary
	// independently of the early decision about staged input.
	err := doComQuery(ses, execCtx, &UserInput{sql: "select 1"})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrParseError), "%v", err)
}

func TestDoComQueryStopsAfterStatementError(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ctrl := gomock.NewController(t)
	ses, execCtx := newAnalyzeHandlerTestSession(t, ctrl)
	defer ses.Close()

	// Keep this test focused on the statement loop.  Skipping authentication
	// avoids coupling the regression to privilege/catalog setup.
	ses.SetTenantInfo(nil)
	ses.SetCmd(COM_QUERY)
	ctx, recordStubs := mockRecordStatement(ctx)
	defer recordStubs.Reset()
	execCtx.reqCtx = ctx

	const query = "select 1; select 2"
	stmts, err := parsers.Parse(ctx, dialect.MYSQL, query, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 2)

	firstErr := moerr.NewInternalError(ctx, "first statement failed")
	first := mock_frontend.NewMockComputationWrapper(ctrl)
	first.EXPECT().GetAst().Return(stmts[0]).AnyTimes()
	first.EXPECT().Plan().Return(nil).AnyTimes()
	first.EXPECT().Compile(gomock.Any(), gomock.Any()).Return(nil, firstErr)
	first.EXPECT().Free().Times(1)

	// If doComQuery incorrectly continues after the error, this wrapper would
	// be asked for its AST or plan.  Only Free is expected because all parsed
	// wrappers are released by the request cleanup defer.
	second := mock_frontend.NewMockComputationWrapper(ctrl)
	second.EXPECT().Free().Times(1)

	wrapperStubs := gostub.Stub(&GetComputationWrapper, func(
		*ExecCtx, string, string, engine.Engine, *process.Process, *Session,
	) ([]ComputationWrapper, error) {
		return []ComputationWrapper{first, second}, nil
	})
	defer wrapperStubs.Reset()

	err = doComQuery(ses, execCtx, &UserInput{sql: query})
	require.ErrorContains(t, err, "first statement failed")
}

func TestDoComQueryRecordsSanitizedSchedulingFragments(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ctrl := gomock.NewController(t)
	ses, execCtx := newAnalyzeHandlerTestSession(t, ctrl)
	defer ses.Close()
	ses.SetTenantInfo(nil)
	ses.SetCmd(COM_QUERY)
	execCtx.reqCtx = ctx

	stop := errors.New("stop after recording")
	var recorded string
	stubs := gostub.Stub(&RecordStatement, func(ctx context.Context, _ *Session, _ *process.Process,
		_ ComputationWrapper, _ time.Time, sql, _ string, _ bool) (context.Context, error) {
		recorded = sql
		return ctx, stop
	})
	defer stubs.Reset()

	input := &UserInput{sql: "/* cloud_user */ create user test_record identified by 'dummy'"}
	err := doComQuery(ses, execCtx, input)
	require.ErrorIs(t, err, stop)
	require.Equal(t, "create user test_record identified by '******'", recorded)
	require.Nil(t, input.recordFragments)
}

func TestDoComQueryStageCatalogErrorOverridesStaleCache(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ctrl := gomock.NewController(t)
	ses, _ := newAnalyzeHandlerTestSession(t, ctrl)
	defer ses.Close()
	ses.SetTenantInfo(nil)
	ses.SetCmd(COM_QUERY)
	ctx, recordStubs := mockRecordStatement(ctx)
	defer recordStubs.Reset()

	const query = "select 1"
	stmts, err := parsers.Parse(ctx, dialect.MYSQL, query, 1)
	require.NoError(t, err)
	stageURL := &url.URL{Scheme: "file", Path: "/stale"}
	catalogErr := moerr.NewBadConfigf(ctx, "stage statement_stage is disabled")
	lookups := 0
	catalogExec := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		require.Contains(t, sql, "stage_name = 'statement_stage'")
		lookups++
		return executor.Result{}, catalogErr
	})
	rt := runtime.ServiceRuntime(ses.GetService())
	oldExec, hadOldExec := rt.GetGlobalVariables(runtime.InternalSQLExecutor)
	rt.SetGlobalVariables(runtime.InternalSQLExecutor, catalogExec)
	defer func() {
		if hadOldExec {
			rt.SetGlobalVariables(runtime.InternalSQLExecutor, oldExec)
		} else {
			rt.CompareAndDeleteGlobalVariables(runtime.InternalSQLExecutor, catalogExec)
		}
	}()

	cw := mock_frontend.NewMockComputationWrapper(ctrl)
	cw.EXPECT().GetAst().Return(stmts[0]).AnyTimes()
	cw.EXPECT().Plan().Return(nil).AnyTimes()
	cw.EXPECT().Compile(gomock.Any(), gomock.Any()).DoAndReturn(func(*ExecCtx, func(*batch.Batch, *perfcounter.CounterSet) error) (interface{}, error) {
		_, err := stageutil.UrlToStageDef("stage://statement_stage/file.txt", ses.GetProc())
		return nil, err
	}).Times(2)
	cw.EXPECT().Free().Times(2)
	wrapperStubs := gostub.Stub(&GetComputationWrapper, func(
		*ExecCtx, string, string, engine.Engine, *process.Process, *Session,
	) ([]ComputationWrapper, error) {
		return []ComputationWrapper{cw}, nil
	})
	defer wrapperStubs.Reset()

	// A stale entry must not bypass the catalog, including after the previous
	// statement failed. Use the real resolver rather than checking map contents.
	txnOp := ses.txnHandler.txnOp
	for range 2 {
		// Restore the fixture's transaction for the next autocommit request.
		ses.txnHandler.txnOp = txnOp
		ses.txnHandler.txnCtx = ctx
		ses.GetProc().GetStageCache().Set("statement_stage", stage.StageDef{
			Name: "statement_stage", Url: stageURL, Status: "enabled",
		})
		execCtx := newTestExecCtx(ctx, ctrl)
		execCtx.ses = ses
		err = doComQuery(ses, execCtx, &UserInput{sql: query})
		require.ErrorIs(t, err, catalogErr)
	}
	require.Equal(t, 2, lookups)
}

func TestFrontendStatementBoundaryBeforeDispatch(t *testing.T) {
	for _, tc := range []struct {
		name       string
		outer      tree.Statement
		effective  tree.Statement
		binary     bool
		derived    bool
		failIncr   bool
		panicIncr  bool
		wantUpdate bool
	}{
		{"direct", &tree.DataBranchMerge{}, &tree.DataBranchMerge{}, false, false, false, false, true},
		{"text_execute", &tree.Execute{}, &tree.DataBranchMerge{}, false, false, false, false, true},
		{"binary_execute", &tree.PrepareStmt{}, &tree.DataBranchMerge{}, true, false, false, false, true},
		{"engine", &tree.Select{}, &tree.Select{}, false, false, false, false, false},
		{"derived", &tree.DataBranchMerge{}, &tree.DataBranchMerge{}, false, true, false, false, false},
		{"increment_error", &tree.DataBranchMerge{}, &tree.DataBranchMerge{}, false, false, true, false, false},
		{"increment_panic", &tree.DataBranchMerge{}, &tree.DataBranchMerge{}, false, false, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newTestSession(t, ctrl)
			defer ses.Close()
			ses.ReplaceDerivedStmt(tc.derived)
			ctx := statistic.ContextWithStatsInfo(t.Context(), statistic.NewStatsInfo())
			op := mock_frontend.NewMockTxnOperator(ctrl)
			workspace := mock_frontend.NewMockWorkspace(ctrl)
			op.EXPECT().GetWorkspace().Return(workspace).AnyTimes()
			op.EXPECT().Status().Return(txn.TxnStatus_Active)
			var events []string
			cause := errors.New("boundary increment failed")
			if !tc.derived {
				workspace.EXPECT().IncrStatementID(gomock.Any(), false).DoAndReturn(func(context.Context, bool) error {
					events = append(events, "increment")
					if tc.panicIncr {
						panic(cause)
					}
					if tc.failIncr {
						return cause
					}
					return nil
				})
			}
			if tc.wantUpdate {
				workspace.EXPECT().UpdateSnapshotWriteOffset().Do(func() { events = append(events, "boundary") })
			}
			cw := mock_frontend.NewMockComputationWrapper(ctrl)
			stop := errors.New("reached dispatch")
			if !tc.derived && !tc.failIncr && !tc.panicIncr {
				if tc.binary {
					cw.EXPECT().Compile(gomock.Any(), gomock.Any()).DoAndReturn(func(any, func(*batch.Batch, *perfcounter.CounterSet) error) (interface{}, error) {
						events = append(events, "dispatch")
						return nil, stop
					})
				} else {
					cw.EXPECT().Plan().DoAndReturn(func() *plan0.Plan {
						events = append(events, "dispatch")
						panic(stop)
					})
				}
			}
			execCtx := &ExecCtx{reqCtx: ctx, ses: ses, proc: ses.GetProc(), stmt: tc.outer,
				effectiveTxnStatement: tc.effective, input: &UserInput{isBinaryProtExecute: tc.binary}, cw: cw}
			if tc.derived {
				require.NoError(t, executeStmtWithIncrStmt(ses, nil, execCtx, op))
				require.Empty(t, events)
			} else if tc.failIncr || tc.panicIncr {
				require.ErrorContains(t, executeStmtWithIncrStmt(ses, nil, execCtx, op), cause.Error())
				require.Equal(t, []string{"increment"}, events)
			} else {
				if tc.binary {
					require.ErrorIs(t, executeStmtWithIncrStmt(ses, nil, execCtx, op), stop)
				} else {
					require.PanicsWithValue(t, stop, func() { _ = executeStmtWithIncrStmt(ses, nil, execCtx, op) })
				}
				want := []string{"increment", "dispatch"}
				if tc.wantUpdate {
					want = []string{"increment", "boundary", "dispatch"}
				}
				require.Equal(t, want, events)
			}
		})
	}
}

func TestDerivedExecutionRestoresBorrowedStatementOwnership(t *testing.T) {
	for _, alreadyBorrowed := range []bool{false, true} {
		for _, panics := range []bool{false, true} {
			t.Run(fmt.Sprintf("borrowed=%v/panic=%v", alreadyBorrowed, panics), func(t *testing.T) {
				ctx := defines.AttachAccountId(t.Context(), sysAccountID)
				ctrl := gomock.NewController(t)
				ses := newTestSession(t, ctrl)
				defer ses.Close()
				ses.ReplaceDerivedStmt(true)
				proc := ses.GetProc()
				proc.SetIncrStatementDisabled(alreadyBorrowed)
				cause := moerr.NewTxnNeedRetryNoCtx()
				cw := mock_frontend.NewMockComputationWrapper(ctrl)
				cw.EXPECT().Plan().Return(nil).AnyTimes()
				cw.EXPECT().Compile(gomock.Any(), gomock.Any()).DoAndReturn(func(any, func(*batch.Batch, *perfcounter.CounterSet) error) (interface{}, error) {
					require.True(t, proc.IncrStatementDisabled(), "dispatch must preserve the caller's statement")
					if panics {
						panic(cause)
					}
					return nil, cause
				})
				execCtx := &ExecCtx{reqCtx: ctx, proc: proc, ses: ses, input: &UserInput{}, cw: cw, stmt: &tree.Select{}}
				if panics {
					require.PanicsWithValue(t, cause, func() { _ = executeStmtWithTxn(ses, nil, execCtx) })
				} else {
					require.ErrorIs(t, executeStmtWithTxn(ses, nil, execCtx), cause)
				}
				require.Equal(t, alreadyBorrowed, proc.IncrStatementDisabled(), "restore ownership for the next statement")
			})
		}
	}
}

func TestExecuteStmtDoesNotCreateLoadLocalPipeBeforeCompileSucceeds(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	compileErr := moerr.NewInternalError(ctx, "placement rejected")
	cw := mock_frontend.NewMockComputationWrapper(ctrl)
	cw.EXPECT().Compile(gomock.Any(), gomock.Any()).Return(nil, compileErr)
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	execCtx.proc = ses.GetProc()
	execCtx.input = &UserInput{}
	execCtx.cw = cw
	execCtx.stmt = &tree.Load{Local: true}

	err := executeStmt(ses, execCtx)
	require.ErrorIs(t, err, compileErr)
	require.Nil(t, execCtx.proc.Base.LoadLocalReader)
	require.Nil(t, execCtx.loadLocalWriter)
}

func TestResetDiagnosticsForStatementLifecycle(t *testing.T) {
	ses := &Session{errInfo: &errInfo{maxCnt: MoDefaultErrorCount}}
	execCtx := &ExecCtx{}
	input := &UserInput{}

	ses.appendErrorDiagnostic(1000, "previous error")
	resetDiagnosticsForStatement(ses, execCtx, input, &tree.ShowWarnings{})
	require.Equal(t, 1, ses.diagnosticsSnapshot().length())
	resetDiagnosticsForStatement(ses, execCtx, input, &tree.ShowErrors{})
	require.Equal(t, 1, ses.diagnosticsSnapshot().length())

	resetDiagnosticsForStatement(ses, execCtx, input, &tree.Select{})
	require.Zero(t, ses.diagnosticsSnapshot().length())

	ses.appendErrorDiagnostic(1001, "internal error")
	input.isInternalInput = true
	resetDiagnosticsForStatement(ses, execCtx, input, &tree.ShowWarnings{})
	require.Equal(t, 1, ses.diagnosticsSnapshot().length())
	resetDiagnosticsForStatement(ses, execCtx, input, &tree.Select{})
	require.Equal(t, 1, ses.diagnosticsSnapshot().length())
	input.isInternalInput = false

	execCtx.inMigration = true
	resetDiagnosticsForStatement(ses, execCtx, input, &tree.Select{})
	require.Equal(t, 1, ses.diagnosticsSnapshot().length())
	execCtx.inMigration = false

	ses.ReplaceDerivedStmt(true)
	resetDiagnosticsForStatement(ses, execCtx, input, &tree.Select{})
	require.Equal(t, 1, ses.diagnosticsSnapshot().length())
	ses.ReplaceDerivedStmt(false)

	snapshot := ses.diagnosticsSnapshot()
	snapshot.codes[0] = 2000
	require.Equal(t, uint16(1001), ses.diagnosticsSnapshot().codes[0])
}

func TestSQLDeallocateStartsNewDiagnostics(t *testing.T) {
	ses := &Session{errInfo: &errInfo{maxCnt: MoDefaultErrorCount}}
	execCtx := &ExecCtx{}
	input := &UserInput{}
	ses.appendWarningDiagnostic(1259, "ZLIB: Input data corrupted")
	ses.appendErrorDiagnostic(1000, "previous error")
	ses.AppendWarningCount(3) // Totals may exceed the retained diagnostic records.

	ses.SetCmd(COM_QUERY)
	resetDiagnosticsForStatement(ses, execCtx, input, &tree.Deallocate{})
	require.Zero(t, ses.diagnosticsSnapshot().length())
	warnings, errors := ses.diagnosticsCounts()
	require.Zero(t, warnings)
	require.Zero(t, errors)
}

func TestShowDiagnosticCountPublishesUnsignedMetadata(t *testing.T) {
	// Issue #31498's producer contract, asserted where default CI can see it:
	// SHOW COUNT(*) WARNINGS/ERRORS must publish an unsigned LONGLONG column
	// holding a uint64 count. A reverted SetSigned(false) or an int64 count
	// would silently regress the wire behavior that result saving trips over;
	// the converter-focused tests cannot see that, so the producer is pinned
	// here without the batch-protocol external fixture.
	newSes := func() *Session {
		return &Session{
			feSessionImpl: feSessionImpl{mrs: &MysqlResultSet{}},
			errInfo:       &errInfo{maxCnt: MoDefaultErrorCount},
		}
	}
	execCtx := &ExecCtx{reqCtx: context.Background(), stmt: &tree.ShowWarnings{}}

	warnings := newSes()
	warnings.appendWarningDiagnostic(1329, "No data")
	require.NoError(t, doShowDiagnosticCount(warnings, execCtx, false))
	mrs := warnings.GetMysqlResultSet()
	require.Equal(t, uint64(1), mrs.GetRowCount())
	require.Len(t, mrs.Columns, 1)
	column := mrs.Columns[0]
	require.Equal(t, "@@session.warning_count", column.Name())
	require.Equal(t, defines.MYSQL_TYPE_LONGLONG, column.ColumnType())
	require.False(t, column.IsSigned())
	require.Equal(t, uint64(1), mrs.Data[0][0])

	errorsCount := newSes()
	require.NoError(t, doShowDiagnosticCount(errorsCount, execCtx, true))
	mrs = errorsCount.GetMysqlResultSet()
	require.Equal(t, uint64(1), mrs.GetRowCount())
	require.Len(t, mrs.Columns, 1)
	column = mrs.Columns[0]
	require.Equal(t, "@@session.error_count", column.Name())
	require.Equal(t, defines.MYSQL_TYPE_LONGLONG, column.ColumnType())
	require.False(t, column.IsSigned())
	require.Equal(t, uint64(0), mrs.Data[0][0])
}

func TestShowErrorsFiltersWarningDiagnostics(t *testing.T) {
	ses := &Session{
		feSessionImpl: feSessionImpl{mrs: &MysqlResultSet{}},
		errInfo:       &errInfo{maxCnt: MoDefaultErrorCount},
	}
	ses.appendErrorDiagnostic(1064, "syntax error")
	ses.appendWarningDiagnostic(1329, "No data")

	execCtx := &ExecCtx{reqCtx: context.Background(), stmt: &tree.ShowErrors{}}
	require.NoError(t, doShowErrors(ses, execCtx))
	require.Equal(t, uint64(1), ses.GetMysqlResultSet().GetRowCount())
	level, err := ses.GetMysqlResultSet().GetString(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, "Error", level)
	code, err := ses.GetMysqlResultSet().GetString(context.Background(), 0, 1)
	require.NoError(t, err)
	require.Equal(t, "1064", code)

	ses.SetMysqlResultSet(&MysqlResultSet{})
	execCtx.stmt = &tree.ShowWarnings{}
	require.NoError(t, doShowErrors(ses, execCtx))
	require.Equal(t, uint64(2), ses.GetMysqlResultSet().GetRowCount())
	level, err = ses.GetMysqlResultSet().GetString(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, "Error", level)
}

func TestShowDiagnosticCountsUseIndependentTotals(t *testing.T) {
	ses := &Session{
		feSessionImpl: feSessionImpl{mrs: &MysqlResultSet{}},
		errInfo:       &errInfo{maxCnt: 1},
	}
	ses.appendWarningDiagnostic(1292, "warning")
	ses.appendErrorDiagnostic(1064, "error")
	ses.appendErrorDiagnostic(1065, "newest error")

	warningCount, errorCount := ses.diagnosticsCounts()
	require.Equal(t, uint64(3), warningCount)
	require.Equal(t, uint64(2), errorCount)
	require.Len(t, ses.diagnosticsSnapshot().codes, 1)

	for _, test := range []struct {
		name       string
		stmt       tree.Statement
		columnName string
		want       uint64
	}{
		{
			name:       "warnings",
			stmt:       &tree.ShowWarnings{Count: true},
			columnName: "@@session.warning_count",
			want:       3,
		},
		{
			name:       "errors",
			stmt:       &tree.ShowErrors{Count: true},
			columnName: "@@session.error_count",
			want:       2,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ses.SetMysqlResultSet(&MysqlResultSet{})
			execCtx := &ExecCtx{reqCtx: context.Background(), stmt: test.stmt}
			require.NoError(t, doShowErrors(ses, execCtx))
			mrs := ses.GetMysqlResultSet()
			require.Equal(t, uint64(1), mrs.GetColumnCount())
			require.Equal(t, test.columnName, mrs.Columns[0].Name())
			column, ok := mrs.Columns[0].(*MysqlColumn)
			require.True(t, ok)
			require.Equal(t, defines.MYSQL_TYPE_LONGLONG, column.ColumnType())
			require.False(t, column.IsSigned())
			require.Equal(t, uint64(1), mrs.GetRowCount())
			got, err := mrs.GetUint64(context.Background(), 0, 0)
			require.NoError(t, err)
			require.Equal(t, test.want, got)
		})
	}
}

func TestShowDiagnosticsLimitFiltersBeforePagination(t *testing.T) {
	ses := &Session{
		feSessionImpl: feSessionImpl{mrs: &MysqlResultSet{}},
		errInfo:       &errInfo{maxCnt: MoDefaultErrorCount},
	}
	ses.appendErrorDiagnostic(1001, "old error")
	ses.appendWarningDiagnostic(1002, "warning")
	ses.appendErrorDiagnostic(1003, "new error")

	limit := func(offset, count int64) *tree.Limit {
		return &tree.Limit{
			Offset: tree.NewNumVal(offset, fmt.Sprintf("%d", offset), false, tree.P_int64),
			Count:  tree.NewNumVal(count, fmt.Sprintf("%d", count), false, tree.P_int64),
		}
	}

	showDiagnostics := func(stmt tree.Statement, wantCode string) {
		ses.SetMysqlResultSet(&MysqlResultSet{})
		execCtx := &ExecCtx{reqCtx: context.Background(), stmt: stmt}
		require.NoError(t, doShowErrors(ses, execCtx))
		require.Equal(t, uint64(1), ses.GetMysqlResultSet().GetRowCount())
		code, err := ses.GetMysqlResultSet().GetString(context.Background(), 0, 1)
		require.NoError(t, err)
		require.Equal(t, wantCode, code)
	}

	showDiagnostics(&tree.ShowErrors{Limit: limit(1, 1)}, "1003")
	showDiagnostics(&tree.ShowWarnings{Limit: limit(1, 1)}, "1002")

	ses.SetMysqlResultSet(&MysqlResultSet{})
	invalid := &ExecCtx{
		reqCtx: context.Background(),
		stmt: &tree.ShowWarnings{Limit: &tree.Limit{
			Count: tree.NewUnaryExpr(
				tree.UNARY_MINUS,
				tree.NewNumVal[int64](1, "1", false, tree.P_int64),
			),
		}},
	}
	require.Error(t, doShowErrors(ses, invalid))
	require.Empty(t, ses.GetMysqlResultSet().Data)
}

func TestDiagnosticCountVariableExpressionsParse(t *testing.T) {
	for _, sql := range []string{
		"select @@warning_count",
		"select (@@warning_count) as w, @@error_count",
		"select @@warning_count + 1",
		"select @@warning_count from dual",
		"select @@warning_count limit 1",
	} {
		stmt, err := mysql.ParseOne(context.Background(), sql, 1)
		require.NoError(t, err, sql)
		stmt.Free()
	}

	for _, sql := range []string{
		"select @warning_count",
		"select @@global.warning_count",
	} {
		stmt, err := mysql.ParseOne(context.Background(), sql, 1)
		require.NoError(t, err, sql)
		selectStmt, ok := stmt.(*tree.Select)
		require.True(t, ok, sql)
		selectStmt.Free()
	}
}

func TestDiagnosticCountVariableUsesStatementSnapshot(t *testing.T) {
	ses := &Session{errInfo: &errInfo{maxCnt: MoDefaultErrorCount}}
	ses.appendWarningDiagnostic(1292, "previous warning")
	ses.appendErrorDiagnostic(1064, "previous error")

	execCtx := &ExecCtx{reqCtx: context.Background(), ses: ses}
	tcc := &TxnCompilerContext{}
	tcc.SetExecCtx(execCtx)
	execCtx.captureDiagnosticCountsSnapshot(ses)
	resetDiagnosticsForStatement(ses, execCtx, &UserInput{}, &tree.Select{})
	ses.appendWarningDiagnostic(1365, "new warning")

	warningCount, err := tcc.ResolveVariable(warningCountSystemVariable, true, false)
	require.NoError(t, err)
	require.Equal(t, uint64(2), warningCount)
	errorCount, err := tcc.ResolveVariable(errorCountSystemVariable, true, false)
	require.NoError(t, err)
	require.Equal(t, uint64(1), errorCount)

	execCtx.clearDiagnosticCountsSnapshot()
	warningCount, err = tcc.ResolveVariable(warningCountSystemVariable, true, false)
	require.NoError(t, err)
	require.Equal(t, uint64(1), warningCount)
	errorCount, err = tcc.ResolveVariable(errorCountSystemVariable, true, false)
	require.NoError(t, err)
	require.Zero(t, errorCount)
}

func TestSetNewResponseIncludesWarningDiagnostics(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.appendWarningDiagnostic(1329, "No data")

	resp := ses.SetNewResponse(OkResponse, 0, int(COM_QUERY), "", true)
	require.Equal(t, uint16(1), resp.warnings)
}

func TestAppendWarningBatchBoundsRecordsAndPreservesTotal(t *testing.T) {
	ses := &Session{errInfo: &errInfo{maxCnt: 3}}
	ses.AppendWarningBatch(
		100,
		[]uint16{1, 2, 3, 4},
		[]string{"one", "two", "three", "four"},
	)

	info := ses.diagnosticsSnapshot()
	require.Len(t, info.codes, 3)
	require.Equal(t, []uint16{1, 2, 3}, info.codes)
	require.Equal(t, uint16(100), info.warningCount())
}

func TestMaxErrorCountSessionCapacityAndZero(t *testing.T) {
	ses := &Session{
		feSessionImpl: feSessionImpl{
			sesSysVars: &SystemVariables{mp: make(map[string]interface{})},
		},
		errInfo: &errInfo{maxCnt: MoDefaultErrorCount},
	}
	ctx := context.Background()
	require.Equal(t, MoDefaultErrorCount, ses.GetWarningRetentionLimit())
	require.NoError(t, ses.SetSessionSysVar(ctx, "max_error_count", int64(3)))
	// SET changes the configured session value immediately, while the active
	// capacity remains fixed until the next top-level statement boundary.
	require.Equal(t, MoDefaultErrorCount, ses.GetWarningRetentionLimit())
	ses.beginWarningDiagnostics()
	require.Equal(t, 3, ses.GetWarningRetentionLimit())
	ses.appendErrorDiagnostic(1064, "error")
	ses.appendWarningDiagnostic(1329, "warning")
	ses.appendWarningDiagnostic(1000, "note")
	ses.appendWarningDiagnostic(1001, "discarded")
	info := ses.diagnosticsSnapshot()
	require.Equal(t, []uint16{1064, 1329, 1000}, info.codes)
	require.Equal(t, uint64(3), info.totalWarnings)

	require.NoError(t, ses.SetSessionSysVar(ctx, "max_error_count", int64(0)))
	require.Equal(t, 3, ses.GetWarningRetentionLimit())
	ses.beginWarningDiagnostics()
	require.Equal(t, 0, ses.GetWarningRetentionLimit())
	ses.appendErrorDiagnostic(1064, "not retained")
	ses.appendWarningDiagnostic(1329, "not retained")
	info = ses.diagnosticsSnapshot()
	require.Empty(t, info.codes)
	require.Equal(t, uint64(1), info.totalWarnings)
	require.Error(t, ses.SetSessionSysVar(ctx, "max_error_count", int64(-1)))
	require.Error(t, ses.SetSessionSysVar(ctx, "max_error_count", int64(65536)))
}

func TestErrInfoMaxErrorCountLongWarningsUsesStatementBudget(t *testing.T) {
	budget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	info := &errInfo{
		maxCnt:        int(^uint16(0)),
		warningBudget: budget,
	}
	longMessage := strings.Repeat("x", process.WarningDiagnosticMaxMessageBytes*2)
	for i := 0; i < int(^uint16(0)); i++ {
		info.pushWithLevel(1292, longMessage, "Warning")
	}

	require.Equal(t, uint64(^uint16(0)), info.totalWarnings)
	require.NotEmpty(t, info.msgs)
	require.Less(t, len(info.msgs), int(^uint16(0)))
	require.LessOrEqual(t, info.warningBytes, process.WarningDiagnosticMaxBytes)
	require.LessOrEqual(t, info.warningChargeBytes, uint64(process.WarningDiagnosticMaxBytes))
	require.LessOrEqual(t, budget.Used(), uint64(process.WarningDiagnosticMaxBytes))

	info.reset()
	require.Zero(t, budget.Used(), "session reset must release the retained warning payload")
}

func TestErrInfoSealsByteBudgetAfterRejectedPrefixWarning(t *testing.T) {
	budget := process.NewWarningDiagnosticBudget(
		process.WarningDiagnosticRecordOverhead + uint64(len("later")))
	info := &errInfo{maxCnt: 2, warningBudget: budget}

	info.pushWithLevel(1000, "first diagnostic is too long", "Warning")
	info.pushWithLevel(1001, "later", "Warning")

	require.Equal(t, uint64(2), info.totalWarnings)
	require.Empty(t, info.codes)
	require.Empty(t, info.msgs)
	require.Zero(t, budget.Used())

	info.reset()
}

func TestSessionWarningBatchTransferDoesNotDoubleCharge(t *testing.T) {
	budget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	info := &errInfo{maxCnt: int(^uint16(0)), warningBudget: budget}
	ses := &Session{errInfo: info}
	message := "retained warning"
	charge := process.WarningDiagnosticRecordBytes(message)
	require.True(t, budget.Reserve(charge))

	require.True(t, ses.AppendWarningBatchOwned(
		1, []uint16{1292}, []string{message}, budget, charge))
	require.Equal(t, charge, budget.Used())
	require.Equal(t, uint64(1), info.totalWarnings)
	require.Equal(t, []string{message}, info.msgs)

	ses.resetDiagnostics()
	require.Zero(t, budget.Used())
}

func TestSetMaxErrorCountDefersActiveCapacityUntilStatementBoundary(t *testing.T) {
	ctx := context.Background()
	ses := &Session{
		feSessionImpl: feSessionImpl{
			sesSysVars: &SystemVariables{mp: make(map[string]interface{})},
		},
		errInfo: &errInfo{maxCnt: 10},
	}
	ses.appendWarningDiagnostic(1329, "warning from SET statement")

	require.NoError(t, ses.SetSessionSysVar(ctx, "max_error_count", int64(0)))
	require.Equal(t, 10, ses.GetWarningRetentionLimit())
	info := ses.diagnosticsSnapshot()
	require.Equal(t, []uint16{1329}, info.codes)
	require.Equal(t, []string{"warning from SET statement"}, info.msgs)

	// The following SHOW WARNINGS is diagnostic and therefore must not reset or
	// re-trim the records produced by the SET statement. A later non-diagnostic
	// statement applies the newly configured zero capacity.
	execCtx := &ExecCtx{}
	input := &UserInput{}
	resetDiagnosticsForStatement(ses, execCtx, input, &tree.ShowWarnings{})
	require.Equal(t, 1, ses.diagnosticsSnapshot().length())
	resetDiagnosticsForStatement(ses, execCtx, input, &tree.Select{})
	require.Zero(t, ses.GetWarningRetentionLimit())
	require.Empty(t, ses.diagnosticsSnapshot().codes)
}

func TestStatementWarningRetentionSnapshotSurvivesSetAssignmentOrder(t *testing.T) {
	for _, tc := range []struct {
		name            string
		setBeforeNested bool
	}{
		{name: "max_error_count_first", setBeforeNested: true},
		{name: "user_assignment_first", setBeforeNested: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			ses := &Session{
				feSessionImpl: feSessionImpl{
					sesSysVars: &SystemVariables{mp: make(map[string]interface{})},
				},
				errInfo: &errInfo{maxCnt: 10},
			}
			require.NoError(t, ses.SetSessionSysVar(ctx, "max_error_count", int64(10)))

			proc := &process.Process{Base: &process.BaseProcess{}}
			execCtx := &ExecCtx{reqCtx: ctx, proc: proc}
			input := &UserInput{}
			resetDiagnosticsForStatement(ses, execCtx, input, &tree.SetVar{})
			limit, ok := process.WarningRetentionLimitFromContext(execCtx.reqCtx)
			require.True(t, ok)
			require.Equal(t, 10, limit)

			if tc.setBeforeNested {
				require.NoError(t, ses.SetSessionSysVar(ctx, "max_error_count", int64(0)))
			}

			// This models the internal SELECT used to evaluate a later SET RHS.
			// It must keep the statement snapshot even after the session variable
			// has changed.
			refreshStatementScopedSessionInfo(ses, proc)
			require.Equal(t, 10, proc.Base.SessionInfo.MaxErrorCount)
			require.True(t, proc.Base.SessionInfo.MaxErrorCountSet)

			backSes := &backSession{feSessionImpl: feSessionImpl{upstream: ses}}
			backProc := &process.Process{Base: &process.BaseProcess{}}
			backProc.ReplaceTopCtx(execCtx.reqCtx)
			refreshBackgroundStatementScopedSessionInfo(backSes, input, backProc)
			require.Equal(t, 10, backProc.Base.SessionInfo.MaxErrorCount)
			require.True(t, backProc.Base.SessionInfo.MaxErrorCountSet)

			if !tc.setBeforeNested {
				require.NoError(t, ses.SetSessionSysVar(ctx, "max_error_count", int64(0)))
			}

			// The next top-level statement applies the new value and replaces the
			// context snapshot; it must not inherit the previous generation.
			next := &ExecCtx{reqCtx: execCtx.reqCtx, proc: proc}
			resetDiagnosticsForStatement(ses, next, input, &tree.Select{})
			refreshStatementScopedSessionInfo(ses, proc)
			require.Zero(t, proc.Base.SessionInfo.MaxErrorCount)
			limit, ok = process.WarningRetentionLimitFromContext(next.reqCtx)
			require.True(t, ok)
			require.Zero(t, limit)
		})
	}
}

func TestStatementWarningRetentionSnapshotReachesNestedSetRHS(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{name: "max_error_count_first", sql: "set max_error_count = 0, @w = sec_to_time(4000000)"},
		{name: "user_assignment_first", sql: "set @w = sec_to_time(4000000), max_error_count = 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
			ctrl := gomock.NewController(t)
			ses := newTestSession(t, ctrl)
			defer ses.Close()
			require.NoError(t, ses.SetSessionSysVar(ctx, "max_error_count", int64(10)))

			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			setStmt := stmt.(*tree.SetVar)
			execCtx := &ExecCtx{reqCtx: ctx, proc: ses.proc, ses: ses}
			ses.GetTxnCompileCtx().SetExecCtx(execCtx)
			resetDiagnosticsForStatement(ses, execCtx, &UserInput{sql: tc.sql}, setStmt)

			var observed int
			nestedErr := errors.New("stop nested RHS after snapshot inspection")
			dummy := testutil.NewProc(t)
			stub := gostub.Stub(&GetComputationWrapper, func(
				nestedCtx *ExecCtx,
				db string,
				user string,
				eng engine.Engine,
				proc *process.Process,
				nestedSes *Session,
			) ([]ComputationWrapper, error) {
				observed = proc.Base.SessionInfo.MaxErrorCount
				// executeStmtInSameSession frees the process stored in the temporary
				// context after doComQuery returns. Keep the session process alive.
				nestedCtx.proc = dummy
				return nil, nestedErr
			})
			defer stub.Reset()

			err = doSetVar(ses, execCtx, setStmt, tc.sql, false)
			require.ErrorContains(t, err, nestedErr.Error())
			require.Equal(t, 10, observed)
		})
	}
}

func TestMaxErrorCountSessionCapacityPrefixes(t *testing.T) {
	ctx := context.Background()
	for _, limit := range []int{0, 1, 10, 64, 128, 1024, 65535} {
		t.Run(fmt.Sprintf("limit_%d", limit), func(t *testing.T) {
			ses := &Session{
				feSessionImpl: feSessionImpl{
					sesSysVars: &SystemVariables{mp: make(map[string]interface{})},
				},
				errInfo: &errInfo{maxCnt: MoDefaultErrorCount},
			}
			require.NoError(t, ses.SetSessionSysVar(ctx, "max_error_count", int64(limit)))
			ses.beginWarningDiagnostics()
			for i := 0; i < 100; i++ {
				ses.appendWarningDiagnostic(uint16(2000+i), fmt.Sprintf("warning-%d", i))
			}
			info := ses.diagnosticsSnapshot()
			want := limit
			if want > 100 {
				want = 100
			}
			require.Len(t, info.codes, want)
			require.Equal(t, uint64(100), info.totalWarnings)
			for i := 0; i < want; i++ {
				require.Equal(t, uint16(2000+i), info.codes[i])
			}
		})
	}
}

func TestShowWarningsPreservesGenerationOrder(t *testing.T) {
	ses := &Session{
		feSessionImpl: feSessionImpl{mrs: &MysqlResultSet{}},
		errInfo:       &errInfo{maxCnt: 10},
	}
	ses.appendWarningDiagnostic(1329, "first")
	ses.appendWarningDiagnostic(1000, "second")
	execCtx := &ExecCtx{reqCtx: context.Background(), stmt: &tree.ShowWarnings{}}
	require.NoError(t, doShowErrors(ses, execCtx))
	require.Equal(t, uint64(2), ses.GetMysqlResultSet().GetRowCount())
	first, err := ses.GetMysqlResultSet().GetString(context.Background(), 0, 2)
	require.NoError(t, err)
	second, err := ses.GetMysqlResultSet().GetString(context.Background(), 1, 2)
	require.NoError(t, err)
	require.Equal(t, "first", first)
	require.Equal(t, "second", second)
}

func TestAppendWarningCountSaturatesAndBoundsMessageBytes(t *testing.T) {
	ses := &Session{errInfo: &errInfo{maxCnt: MoDefaultErrorCount}}
	ses.AppendWarningCount(^uint64(0))
	ses.AppendWarningCount(1)
	ses.AppendWarningDiagnostic(1, strings.Repeat("x", process.WarningDiagnosticMaxMessageBytes*2))

	info := ses.diagnosticsSnapshot()
	require.Equal(t, ^uint64(0), info.totalWarnings)
	require.Len(t, info.msgs, 1)
	require.LessOrEqual(t, len(info.msgs[0]), process.WarningDiagnosticMaxMessageBytes)
}

func TestAppendWarningBatchDoesNotRetainMoreRecordsThanTotal(t *testing.T) {
	ses := &Session{errInfo: &errInfo{maxCnt: MoDefaultErrorCount}}
	ses.AppendWarningBatch(1, []uint16{1292, 1292}, []string{"first", "second"})
	info := ses.diagnosticsSnapshot()
	require.Equal(t, uint64(1), info.totalWarnings)
	require.Len(t, info.msgs, 1)
}

func TestSessionWarningRetentionLimitAcceptsBoundedNumericValues(t *testing.T) {
	max := int64(^uint16(0))
	tests := []struct {
		name  string
		value interface{}
		want  int
		ok    bool
	}{
		{name: "int64", value: max, want: int(max), ok: true},
		{name: "int", value: int(max), want: int(max), ok: true},
		{name: "uint64", value: uint64(max), want: int(max), ok: true},
		{name: "uint32", value: uint32(max), want: int(max), ok: true},
		{name: "int32", value: int32(max), want: int(max), ok: true},
		{name: "negative", value: int64(-1)},
		{name: "too large", value: uint64(max + 1)},
		{name: "wrong type", value: "1024"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, ok := sessionWarningRetentionLimit(test.value)
			require.Equal(t, test.ok, ok)
			if test.ok {
				require.Equal(t, test.want, got)
			} else {
				require.Zero(t, got)
			}
		})
	}
}

func TestErrInfoWarningBudgetRebindsRetainedPrefix(t *testing.T) {
	oldBudget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	info := &errInfo{maxCnt: 4, warningBudget: oldBudget}
	info.pushWithLevel(1, "error", "Error")
	info.pushWithLevel(2, "warning", "Warning")
	info.pushWithLevel(3, "note", "Note")
	require.Equal(t,
		process.WarningDiagnosticRecordBytes("warning")+
			process.WarningDiagnosticRecordBytes("note"),
		oldBudget.Used())

	warningCharge := process.WarningDiagnosticRecordBytes("warning")
	smallBudget := process.NewWarningDiagnosticBudget(warningCharge)
	info.setWarningBudget(smallBudget)
	require.Zero(t, oldBudget.Used())
	require.Equal(t, []uint16{1, 2}, info.codes)
	require.True(t, info.warningRetentionSealed)
	require.Equal(t, warningCharge, smallBudget.Used())

	info.setWarningBudget(smallBudget)
	info.setWarningBudget(nil)
	require.NotSame(t, smallBudget, info.warningBudget)
	require.Equal(t, warningCharge, info.warningBudget.Used())
	require.False(t, info.warningRetentionSealed)

	info.reset()
	require.Zero(t, info.warningBudget.Used())
}

func TestErrInfoSetMaxCntReleasesWarningCharges(t *testing.T) {
	warning := "warning"
	note := "note"
	budget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	warningCharge := process.WarningDiagnosticRecordBytes(warning)
	noteCharge := process.WarningDiagnosticRecordBytes(note)
	require.True(t, budget.Reserve(warningCharge+noteCharge))
	info := &errInfo{
		codes:              make([]uint16, 3, 8),
		msgs:               []string{warning, "error", note},
		levels:             []string{"Warning", "Error", "Note"},
		maxCnt:             3,
		warningBytes:       len(warning) + len(note),
		warningChargeBytes: warningCharge + noteCharge,
		warningBudget:      budget,
	}
	info.codes[0], info.codes[1], info.codes[2] = 1, 2, 3

	info.setMaxCnt(1)
	require.Equal(t, []uint16{1}, info.codes)
	require.Equal(t, []string{warning}, info.msgs)
	require.LessOrEqual(t, cap(info.codes), 2)
	require.Equal(t, warningCharge, budget.Used())
	require.Equal(t, warningCharge, info.warningChargeAt(0))
	require.Zero(t, info.warningChargeAt(-1))
	require.Zero(t, info.warningChargeAt(len(info.msgs)))
	require.Zero(t, info.warningChargeAt(99))

	info.setMaxCnt(-1)
	require.Empty(t, info.codes)
	require.Zero(t, budget.Used())

	var nilInfo *errInfo
	require.Nil(t, nilInfo.ensureWarningBudget())
	nilInfo.setMaxCnt(int(^uint16(0)) + 1)
}

func TestErrInfoWarningBatchOwnershipBounds(t *testing.T) {
	info := &errInfo{maxCnt: 4}
	info.appendWarningBatch(2, []uint16{1, 2}, []string{"one"})
	require.Equal(t, uint64(2), info.totalWarnings)
	require.Equal(t, []string{"one"}, info.msgs)

	message := "remote warning"
	source := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	charge := process.WarningDiagnosticRecordBytes(message)
	require.True(t, source.Reserve(charge))
	destination := &Session{errInfo: &errInfo{maxCnt: 1}}
	require.False(t, process.AppendWarningBatchToSinkOwned(
		destination, 2, []uint16{3, 4}, []string{message}, source, charge))
	require.Zero(t, source.Used())
	require.Equal(t, []string{message}, destination.errInfo.msgs)
	destination.resetDiagnostics()

	first := "first"
	second := "second"
	firstCharge := process.WarningDiagnosticRecordBytes(first)
	secondCharge := process.WarningDiagnosticRecordBytes(second)
	extraCharge := uint64(7)
	budget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	require.True(t, budget.Reserve(firstCharge+secondCharge+extraCharge))
	direct := &errInfo{maxCnt: 1, warningBudget: budget}
	require.True(t, direct.appendWarningBatchOwned(
		1, []uint16{5}, []string{first, second}, budget,
		firstCharge+secondCharge+extraCharge))
	require.Equal(t, []string{first}, direct.msgs)
	require.Equal(t, firstCharge, budget.Used())
	direct.reset()
	require.Zero(t, budget.Used())

	var nilInfo *errInfo
	require.False(t, nilInfo.appendWarningBatchOwned(1, []uint16{1}, []string{"x"}, nil, 0))
}

func TestErrInfoWarningBatchOwnershipRejectsUnderchargedSource(t *testing.T) {
	messages := []string{"first warning", "later warning"}
	firstCharge := process.WarningDiagnosticRecordBytes(messages[0])
	accounted := firstCharge + process.WarningDiagnosticRecordBytes(messages[1])
	sourceCharge := accounted - 1
	otherCharge := uint64(7)
	budget := process.NewWarningDiagnosticBudget(otherCharge + sourceCharge)
	require.True(t, budget.Reserve(otherCharge))
	require.True(t, budget.Reserve(sourceCharge))

	destination := &Session{errInfo: &errInfo{
		maxCnt:        1,
		warningBudget: budget,
	}}
	require.True(t, process.AppendWarningBatchToSinkOwned(
		destination, 2, []uint16{1292, 1292}, messages, budget, sourceCharge))
	require.Equal(t, messages[:1], destination.errInfo.msgs)
	require.Equal(t, uint64(2), destination.errInfo.totalWarnings)
	require.Equal(t, otherCharge+firstCharge, budget.Used())

	destination.resetDiagnostics()
	require.Equal(t, otherCharge, budget.Used())
	budget.Release(otherCharge)
	require.Zero(t, budget.Used())
}

func TestBeginWarningDiagnosticsNarrowsProcessBudget(t *testing.T) {
	ses := &Session{
		feSessionImpl: feSessionImpl{
			sesSysVars: &SystemVariables{mp: make(map[string]interface{})},
		},
		errInfo: &errInfo{maxCnt: MoDefaultErrorCount},
		proc: &process.Process{Base: &process.BaseProcess{
			Lim: process.Limitation{Size: 128},
		}},
	}
	require.Equal(t, MoDefaultErrorCount, ses.beginWarningDiagnostics())
	require.Equal(t, uint64(128), ses.GetWarningDiagnosticBudget().Limit())
	ses.resetDiagnostics()
}

func TestHandleSetTransaction(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	tests := []struct {
		sql  string
		want string
	}{
		{
			sql:  "set session transaction isolation level read committed",
			want: "READ-COMMITTED",
		},
		{
			sql:  "set session transaction isolation level repeatable read",
			want: "REPEATABLE-READ",
		},
	}

	for _, test := range tests {
		t.Run(test.want, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx, test.sql, 1)
			require.NoError(t, err)

			_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
			require.NoError(t, err)

			got, err := ses.GetSessionSysVar("transaction_isolation")
			require.NoError(t, err)
			require.Equal(t, test.want, got)
		})
	}

	for _, test := range []struct {
		sql      string
		readOnly int64
	}{
		{sql: "set session transaction read only", readOnly: 1},
		{sql: "set session transaction read write", readOnly: 0},
	} {
		t.Run(test.sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx, test.sql, 1)
			require.NoError(t, err)

			_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
			require.NoError(t, err)
			for _, name := range []string{"transaction_read_only", "tx_read_only"} {
				got, getErr := ses.GetSessionSysVar(name)
				require.NoError(t, getErr)
				require.Equal(t, test.readOnly, got)
			}
		})
	}

	for _, sql := range []string{
		"set transaction read only",
		"set global transaction read write",
	} {
		t.Run(sql+" remains unsupported", func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx, sql, 1)
			require.NoError(t, err)

			_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
			require.ErrorContains(t, err, "transaction access mode")
		})
	}

	t.Run("access mode and isolation update together", func(t *testing.T) {
		stmt, err := mysql.ParseOne(ctx,
			"set session transaction isolation level read committed, read only", 1)
		require.NoError(t, err)

		_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
		require.NoError(t, err)

		got, getErr := ses.GetSessionSysVar("transaction_isolation")
		require.NoError(t, getErr)
		require.Equal(t, "READ-COMMITTED", got)
		readOnly, getErr := ses.GetSessionSysVar("transaction_read_only")
		require.NoError(t, getErr)
		require.Equal(t, int64(1), readOnly)
		require.NoError(t, ses.SetSessionSysVar(ctx, "transaction_isolation", "REPEATABLE-READ"))
	})

	t.Run("unsupported isolation does not update access mode", func(t *testing.T) {
		for _, test := range []struct {
			sql             string
			initialReadOnly int64
		}{
			{
				sql:             "set session transaction isolation level read uncommitted, read only",
				initialReadOnly: 0,
			},
			{
				sql:             "set session transaction read only, isolation level read uncommitted",
				initialReadOnly: 0,
			},
			{
				sql:             "set session transaction isolation level serializable, read write",
				initialReadOnly: 1,
			},
			{
				sql:             "set session transaction read write, isolation level serializable",
				initialReadOnly: 1,
			},
		} {
			t.Run(test.sql, func(t *testing.T) {
				for _, name := range []string{"transaction_read_only", "tx_read_only"} {
					require.NoError(t, ses.SetSessionSysVar(ctx, name, test.initialReadOnly))
				}

				stmt, err := mysql.ParseOne(ctx, test.sql, 1)
				require.NoError(t, err)

				_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
				require.ErrorContains(t, err, "is not supported")
				for _, name := range []string{"transaction_read_only", "tx_read_only"} {
					got, getErr := ses.GetSessionSysVar(name)
					require.NoError(t, getErr)
					require.Equal(t, test.initialReadOnly, got)
				}
				got, getErr := ses.GetSessionSysVar("transaction_isolation")
				require.NoError(t, getErr)
				require.Equal(t, "REPEATABLE-READ", got)
			})
		}
	})

	for _, test := range []struct {
		name string
		sql  string
		err  string
	}{
		{
			name: "duplicate isolation level",
			sql:  "set session transaction isolation level read committed, isolation level read committed",
			err:  "transaction isolation level specified more than once",
		},
		{
			name: "conflicting isolation levels",
			sql:  "set session transaction isolation level read committed, isolation level repeatable read",
			err:  "transaction isolation level specified more than once",
		},
		{
			name: "duplicate access mode",
			sql:  "set session transaction read only, read only",
			err:  "transaction access mode specified more than once",
		},
		{
			name: "conflicting access modes",
			sql:  "set session transaction read only, read write",
			err:  "transaction access mode specified more than once",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx, test.sql, 1)
			require.NoError(t, err)

			_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
			require.ErrorContains(t, err, test.err)

			got, getErr := ses.GetSessionSysVar("transaction_isolation")
			require.NoError(t, getErr)
			require.Equal(t, "REPEATABLE-READ", got)
		})
	}

	for _, sql := range []string{
		"set session transaction isolation level read uncommitted",
		"set session transaction isolation level serializable",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx, sql, 1)
			require.NoError(t, err)

			_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
			require.ErrorContains(t, err, "is not supported")

			got, getErr := ses.GetSessionSysVar("transaction_isolation")
			require.NoError(t, getErr)
			require.Equal(t, "REPEATABLE-READ", got)
		})
	}

	t.Run("invalid isolation level", func(t *testing.T) {
		stmt := &tree.SetTransaction{
			CharacterList: []*tree.TransactionCharacteristic{
				{IsLevel: true, Isolation: tree.IsolationLevelType(999)},
			},
		}

		_, err := execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
		require.ErrorContains(t, err, "unsupported transaction isolation level 999")
	})

	t.Run("invalid and empty characteristics", func(t *testing.T) {
		for _, stmt := range []*tree.SetTransaction{
			{},
			{CharacterList: []*tree.TransactionCharacteristic{nil}},
			{CharacterList: []*tree.TransactionCharacteristic{{Access: tree.ACCESS_MODE_NONE}}},
		} {
			_, err := execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
		}
	})

	t.Run("next transaction isolation is rejected in active transaction", func(t *testing.T) {
		activeSes := newTestSession(t, ctrl)
		defer activeSes.Close()

		handler := activeSes.GetTxnHandler()
		handler.mu.Lock()
		handler.txnOp = newTestTxnOp()
		handler.mu.Unlock()
		defer func() {
			handler.mu.Lock()
			handler.txnOp = nil
			handler.mu.Unlock()
		}()

		stmt, err := mysql.ParseOne(ctx, "set transaction isolation level read committed", 1)
		require.NoError(t, err)

		_, err = execInFrontend(activeSes, &ExecCtx{reqCtx: ctx, stmt: stmt})
		require.ErrorContains(t, err, "Transaction characteristics can't be changed while a transaction is in progress")
		moErr, ok := err.(*moerr.Error)
		require.True(t, ok)
		require.Equal(t, uint16(moerr.ER_CANT_CHANGE_TX_CHARACTERISTICS), moErr.MySQLCode())
		require.Equal(t, "25001", moErr.SqlState())

		handler.mu.Lock()
		hasNextIsolation := handler.hasNextTxnIsolation
		handler.mu.Unlock()
		require.False(t, hasNextIsolation)
	})

	t.Run("statement-owned transaction is not mistaken for an existing transaction", func(t *testing.T) {
		statementSes := newTestSession(t, ctrl)
		defer statementSes.Close()

		handler := statementSes.GetTxnHandler()
		handler.mu.Lock()
		handler.txnOp = newTestTxnOp()
		handler.mu.Unlock()
		defer func() {
			handler.mu.Lock()
			handler.txnOp = nil
			handler.mu.Unlock()
		}()

		stmt, err := mysql.ParseOne(ctx, "set transaction isolation level read committed", 1)
		require.NoError(t, err)

		_, err = execInFrontend(statementSes, &ExecCtx{
			reqCtx: ctx,
			stmt:   stmt,
			txnOpt: FeTxnOption{
				activeTxnAtStartKnown: true,
				activeTxnAtStart:      false,
			},
		})
		require.NoError(t, err)

		handler.mu.Lock()
		hasNextIsolation := handler.hasNextTxnIsolation
		nextIsolation := handler.nextTxnIsolation
		handler.mu.Unlock()
		require.True(t, hasNextIsolation)
		require.Equal(t, txn.TxnIsolation_RC, nextIsolation)
	})
}

func TestSetTransactionDoesNotFinishExistingTransaction(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)

	run := func(t *testing.T, setSQL string, wantErr string) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t, ctrl)
		defer ses.Close()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()

		op := newTestTxnOp()
		op.meta = txn.TxnMeta{
			ID:     []byte{1, 2, 3, 4},
			Status: txn.TxnStatus_Active,
		}
		handler := ses.GetTxnHandler()
		handler.mu.Lock()
		handler.storage = eng
		handler.txnOp = op
		handler.optionBits = OPTION_AUTOCOMMIT | OPTION_BEGIN
		handler.serverStatus = uint32(SERVER_STATUS_AUTOCOMMIT | SERVER_STATUS_IN_TRANS)
		handler.mu.Unlock()

		execute := func(sql string) error {
			t.Helper()
			stmt, err := mysql.ParseOne(ctx, sql, 1)
			require.NoError(t, err)
			if handler.InActiveTxn() {
				if err = canExecuteStatementInUncommittedTransaction(ctx, ses, stmt); err != nil {
					return err
				}
			}
			proc := ses.GetProc()
			execCtx := &ExecCtx{
				reqCtx:    ctx,
				stmt:      stmt,
				ses:       ses,
				proc:      proc,
				input:     &UserInput{sql: sql},
				sqlOfStmt: sql,
			}
			execCtx.cw = InitTxnComputationWrapper(ses, stmt, proc)
			return executeStmtWithWorkspace(ses, nil, execCtx)
		}

		err := execute(setSQL)
		if wantErr == "" {
			require.NoError(t, err)
			if strings.Contains(setSQL, "@probe") {
				probe, getErr := ses.GetUserDefinedVar("probe")
				require.NoError(t, getErr)
				require.EqualValues(t, 1, probe.Value)
			}
		} else {
			require.ErrorContains(t, err, wantErr)
			if strings.Contains(wantErr, "Transaction characteristics can't be changed") {
				moErr, ok := err.(*moerr.Error)
				require.True(t, ok)
				require.Equal(t, uint16(moerr.ER_CANT_CHANGE_TX_CHARACTERISTICS), moErr.MySQLCode())
				require.Equal(t, "25001", moErr.SqlState())
			}
		}
		require.True(t, handler.InActiveTxn())
		require.Same(t, op, handler.GetTxn())
		require.Zero(t, op.commitCalls)
		require.Zero(t, op.rollbackCalls)

		// The explicit transaction still owns the previous work and can be
		// rolled back by the client after either the successful SESSION SET or
		// the rejected next-transaction SET.
		require.NoError(t, execute("rollback"))
		require.False(t, handler.InActiveTxn())
		require.Zero(t, op.commitCalls)
		require.Equal(t, 1, op.rollbackCalls)
	}

	t.Run("session scope preserves prior work", func(t *testing.T) {
		run(t, "set session transaction isolation level read committed", "")
	})
	t.Run("session system variable scope preserves prior work", func(t *testing.T) {
		run(t, "set session transaction_isolation = 'READ-COMMITTED'", "")
	})
	t.Run("session read-only system variable scope preserves prior work", func(t *testing.T) {
		run(t, "set session transaction_read_only = 1", "")
	})
	t.Run("rejected next scope preserves prior work", func(t *testing.T) {
		run(t,
			"set transaction isolation level read committed",
			"Transaction characteristics can't be changed while a transaction is in progress",
		)
	})
	t.Run("bare system variable syntax is next scope", func(t *testing.T) {
		run(t,
			"set @@transaction_isolation = 'READ-COMMITTED'",
			"Transaction characteristics can't be changed while a transaction is in progress",
		)
	})
	t.Run("rejected mixed next scope preserves prior work", func(t *testing.T) {
		run(t,
			"set @@transaction_isolation = 'READ-COMMITTED', @probe = 1",
			"Transaction characteristics can't be changed while a transaction is in progress",
		)
	})
	t.Run("mixed session scope preserves prior work", func(t *testing.T) {
		run(t,
			"set session transaction_isolation = 'READ-COMMITTED', @probe = 1",
			"",
		)
	})
	t.Run("session access mode preserves prior work", func(t *testing.T) {
		run(t,
			"set session transaction read only",
			"",
		)
	})
	t.Run("next access mode remains unsupported", func(t *testing.T) {
		run(t,
			"set transaction read only",
			"transaction access mode READ ONLY is only supported for SESSION scope",
		)
	})

	t.Run("statement-owned transaction is still finished", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t, ctrl)
		defer ses.Close()
		require.NoError(t, ses.SetSessionSysVar(ctx, "autocommit", int64(0)))

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil)
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()
		ses.GetTxnHandler().storage = eng

		op := newTestTxnOp()
		op.meta = txn.TxnMeta{
			ID:     []byte{1, 2, 3, 4},
			Status: txn.TxnStatus_Active,
		}
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(op, nil)
		originalTxnClient := getPu("").TxnClient
		defer func() { getPu("").TxnClient = originalTxnClient }()
		getPu("").TxnClient = txnClient

		sql := "set session transaction isolation level read committed"
		stmt, err := mysql.ParseOne(ctx, sql, 1)
		require.NoError(t, err)
		proc := ses.GetProc()
		execCtx := &ExecCtx{
			reqCtx:    ctx,
			stmt:      stmt,
			ses:       ses,
			proc:      proc,
			input:     &UserInput{sql: sql},
			sqlOfStmt: sql,
		}
		execCtx.cw = InitTxnComputationWrapper(ses, stmt, proc)

		require.NoError(t, executeStmtWithWorkspace(ses, nil, execCtx))
		require.False(t, ses.GetTxnHandler().InActiveTxn())
		require.Equal(t, 1, op.commitCalls)
		require.Zero(t, op.rollbackCalls)
	})
}

func TestTransactionIsolationAliasUsesCanonicalState(t *testing.T) {
	vars := &SystemVariables{mp: map[string]interface{}{
		transactionIsolationSystemVariableAlias: "READ-COMMITTED",
	}}
	require.Equal(t, "READ-COMMITTED", vars.Get(transactionIsolationSystemVariable))
	require.Equal(t, "READ-COMMITTED", vars.Get(transactionIsolationSystemVariableAlias))

	vars.Set(transactionIsolationSystemVariableAlias, "REPEATABLE-READ")
	require.Equal(t, "REPEATABLE-READ", vars.Get(transactionIsolationSystemVariable))
	require.Equal(t, "REPEATABLE-READ", vars.Get(transactionIsolationSystemVariableAlias))
	vars.mu.Lock()
	canonicalValue := vars.mp[transactionIsolationSystemVariable]
	aliasValue := vars.mp[transactionIsolationSystemVariableAlias]
	vars.mu.Unlock()
	require.Equal(t, "REPEATABLE-READ", canonicalValue)
	require.Equal(t, "REPEATABLE-READ", aliasValue)
}

func TestGenericTransactionReadOnlyAssignments(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	execSet := func(sql string) error {
		t.Helper()
		stmt, err := mysql.ParseOne(ctx, sql, 1)
		require.NoError(t, err)
		_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
		return err
	}
	assertReadOnly := func(want int64) {
		t.Helper()
		for _, name := range []string{
			transactionReadOnlySystemVariable,
			transactionReadOnlySystemVariableAlias,
		} {
			got, err := ses.GetSessionSysVar(name)
			require.NoError(t, err)
			require.Equal(t, want, got, name)
		}
	}

	// Both SQL spellings are one canonical session state, including direct
	// generic SET assignments rather than only SET TRANSACTION syntax.
	require.NoError(t, execSet("set session transaction_read_only = 1"))
	assertReadOnly(1)
	require.NoError(t, execSet("set session tx_read_only = 0"))
	assertReadOnly(0)

	for _, test := range []struct {
		sql      string
		readOnly int64
	}{
		{sql: "set session transaction_read_only = true", readOnly: 1},
		{sql: "set session transaction_read_only = false", readOnly: 0},
		{sql: "set session tx_read_only = true", readOnly: 1},
		{sql: "set session tx_read_only = false", readOnly: 0},
	} {
		t.Run(test.sql, func(t *testing.T) {
			require.NoError(t, execSet(test.sql))
			assertReadOnly(test.readOnly)
		})
	}

	// SESSION DEFAULT inherits the account-global value. The static default is
	// only used by GLOBAL DEFAULT.
	ses.gSysVars.Set(transactionReadOnlySystemVariable, int64(1))
	for _, sql := range []string{
		"set session transaction_read_only = default",
		"set session tx_read_only = default",
	} {
		require.NoError(t, execSet(sql))
		assertReadOnly(1)
	}
	// DEFAULT follows the global value, while an explicit FALSE remains zero.
	require.NoError(t, execSet("set session transaction_read_only = false"))
	assertReadOnly(0)
	require.NoError(t, execSet("set session tx_read_only = false"))
	assertReadOnly(0)
	require.NoError(t, execSet("set session transaction_read_only = true"))
	assertReadOnly(1)

	// An unqualified @@ read-only assignment is NEXT scope and must not be
	// silently treated as a SESSION assignment.
	for _, sql := range []string{
		"set @@transaction_read_only = 0",
		"set @@tx_read_only = 0",
	} {
		err := execSet(sql)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
		require.ErrorContains(t, err, "transaction access mode")
		assertReadOnly(1)
	}

	// Literal transaction assignments are prevalidated as a bounded atomic
	// prefix, so an unsupported isolation level cannot leave read-only changed.
	require.NoError(t, ses.SetSessionSysVar(ctx, transactionReadOnlySystemVariable, int64(0)))
	require.NoError(t, ses.SetSessionSysVar(ctx, transactionIsolationSystemVariable, "REPEATABLE-READ"))
	require.NoError(t,
		execSet("set session transaction_read_only = true, transaction_isolation = 'READ-COMMITTED'"))
	assertReadOnly(1)
	gotIsolation, err := ses.GetSessionSysVar(transactionIsolationSystemVariable)
	require.NoError(t, err)
	require.Equal(t, "READ-COMMITTED", gotIsolation)
	require.NoError(t, ses.SetSessionSysVar(ctx, transactionReadOnlySystemVariable, int64(0)))
	require.NoError(t, ses.SetSessionSysVar(ctx, transactionIsolationSystemVariable, "REPEATABLE-READ"))
	assertReadOnly(0)
	err = execSet("set session transaction_read_only = 1, transaction_isolation = 'READ-UNCOMMITTED'")
	require.ErrorContains(t, err, "is not supported")
	assertReadOnly(0)
	gotIsolation, err = ses.GetSessionSysVar(transactionIsolationSystemVariable)
	require.NoError(t, err)
	require.Equal(t, "REPEATABLE-READ", gotIsolation)

	// The reverse clause order is a supported mixed assignment as well.
	require.NoError(t,
		execSet("set session transaction_read_only = 1, transaction_isolation = 'READ-COMMITTED'"))
	assertReadOnly(1)
	gotIsolation, err = ses.GetSessionSysVar(transactionIsolationSystemVariable)
	require.NoError(t, err)
	require.Equal(t, "READ-COMMITTED", gotIsolation)
}

func TestGenericTransactionAssignmentsRejectActiveNextIsolationBeforeMutation(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)

	for _, test := range []struct {
		name string
		sql  string
	}{
		{
			name: "read-only before isolation",
			sql:  "set session transaction_read_only = 1, @@transaction_isolation = 'READ-COMMITTED'",
		},
		{
			name: "isolation before read-only",
			sql:  "set @@transaction_isolation = 'READ-COMMITTED', session transaction_read_only = 1",
		},
		{
			name: "read-only before default isolation",
			sql:  "set session transaction_read_only = 1, @@transaction_isolation = default",
		},
		{
			name: "default isolation before read-only",
			sql:  "set @@transaction_isolation = default, session transaction_read_only = 1",
		},
		{
			name: "unrelated static assignment between transaction assignments",
			sql:  "set session transaction_read_only = 1, session sql_mode = 'ANSI_QUOTES', @@transaction_isolation = 'READ-COMMITTED'",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newTestSession(t, ctrl)
			defer ses.Close()

			require.NoError(t, ses.SetSessionSysVar(
				ctx, transactionReadOnlySystemVariable, int64(0)))
			require.NoError(t, ses.SetSessionSysVar(
				ctx, transactionIsolationSystemVariable, "REPEATABLE-READ"))
			require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "ONLY_FULL_GROUP_BY"))

			handler := ses.GetTxnHandler()
			op := newTestTxnOp()
			handler.mu.Lock()
			handler.txnOp = op
			handler.mu.Unlock()
			defer func() {
				handler.mu.Lock()
				handler.txnOp = nil
				handler.mu.Unlock()
			}()

			stmt, err := mysql.ParseOne(ctx, test.sql, 1)
			require.NoError(t, err)
			_, err = execInFrontend(ses, &ExecCtx{
				reqCtx: ctx,
				stmt:   stmt,
				txnOpt: FeTxnOption{
					activeTxnAtStartKnown: true,
					activeTxnAtStart:      true,
				},
			})
			require.ErrorContains(t, err,
				"Transaction characteristics can't be changed while a transaction is in progress")
			moErr, ok := err.(*moerr.Error)
			require.True(t, ok)
			require.Equal(t, uint16(moerr.ER_CANT_CHANGE_TX_CHARACTERISTICS), moErr.MySQLCode())
			require.Equal(t, "25001", moErr.SqlState())

			for _, name := range []string{
				transactionReadOnlySystemVariable,
				transactionReadOnlySystemVariableAlias,
			} {
				got, getErr := ses.GetSessionSysVar(name)
				require.NoError(t, getErr)
				require.Equal(t, int64(0), got, name)
			}
			gotIsolation, getErr := ses.GetSessionSysVar(transactionIsolationSystemVariable)
			require.NoError(t, getErr)
			require.Equal(t, "REPEATABLE-READ", gotIsolation)
			gotSQLMode, getErr := ses.GetSessionSysVar("sql_mode")
			require.NoError(t, getErr)
			require.Equal(t, "ONLY_FULL_GROUP_BY", gotSQLMode)
			require.True(t, handler.InActiveTxn())
			require.Same(t, op, handler.GetTxn())
			_, hasNextIsolation := handler.nextTxnIsolationSnapshot()
			require.False(t, hasNextIsolation)
		})
	}
}

func TestGenericTransactionPreflightStopsAtDynamicAssignment(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	require.NoError(t, ses.SetSessionSysVar(
		ctx, transactionReadOnlySystemVariable, int64(0)))
	require.NoError(t, ses.SetSessionSysVar(
		ctx, transactionIsolationSystemVariable, "REPEATABLE-READ"))
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "ONLY_FULL_GROUP_BY"))
	require.NoError(t, ses.SetUserDefinedVar(
		"mode", "ANSI_QUOTES", "set @mode = 'ANSI_QUOTES'"))

	handler := ses.GetTxnHandler()
	op := newTestTxnOp()
	handler.mu.Lock()
	handler.txnOp = op
	handler.mu.Unlock()
	defer func() {
		handler.mu.Lock()
		handler.txnOp = nil
		handler.mu.Unlock()
	}()

	stmt, err := mysql.ParseOne(ctx,
		"set session transaction_read_only = 1, session sql_mode = @mode, @@transaction_isolation = 'READ-COMMITTED'", 1)
	require.NoError(t, err)
	_, err = execInFrontend(ses, &ExecCtx{
		reqCtx: ctx,
		stmt:   stmt,
		txnOpt: FeTxnOption{
			activeTxnAtStartKnown: true,
			activeTxnAtStart:      true,
		},
	})
	require.ErrorContains(t, err,
		"Transaction characteristics can't be changed while a transaction is in progress")

	// A dynamic assignment ends static preflight, so the earlier assignments
	// retain their normal left-to-right application semantics.
	for _, name := range []string{
		transactionReadOnlySystemVariable,
		transactionReadOnlySystemVariableAlias,
	} {
		got, getErr := ses.GetSessionSysVar(name)
		require.NoError(t, getErr)
		require.Equal(t, int64(1), got, name)
	}
	gotSQLMode, err := ses.GetSessionSysVar("sql_mode")
	require.NoError(t, err)
	require.Equal(t, "ANSI_QUOTES", gotSQLMode)
	gotIsolation, err := ses.GetSessionSysVar(transactionIsolationSystemVariable)
	require.NoError(t, err)
	require.Equal(t, "REPEATABLE-READ", gotIsolation)
	_, hasNextIsolation := handler.nextTxnIsolationSnapshot()
	require.False(t, hasNextIsolation)
}

func TestGenericTransactionGlobalAssignmentsRejectNonAdminBeforeMutation(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)

	for _, test := range []struct {
		name string
		sql  string
	}{
		{
			name: "read-only before global isolation",
			sql:  "set session transaction_read_only = 1, global transaction_isolation = 'READ-COMMITTED'",
		},
		{
			name: "global isolation before read-only",
			sql:  "set global transaction_isolation = 'READ-COMMITTED', session transaction_read_only = 1",
		},
		{
			name: "read-only before global default isolation",
			sql:  "set session transaction_read_only = 1, global transaction_isolation = default",
		},
		{
			name: "global default isolation before read-only",
			sql:  "set global transaction_isolation = default, session transaction_read_only = 1",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newTestSession(t, ctrl)
			defer ses.Close()
			ses.SetTenantInfo(&TenantInfo{
				Tenant:        sysAccountName,
				User:          rootName,
				DefaultRole:   publicRoleName,
				TenantID:      sysAccountID,
				UserID:        rootID,
				DefaultRoleID: publicRoleID,
			})

			require.NoError(t, ses.SetSessionSysVar(
				ctx, transactionReadOnlySystemVariable, int64(0)))
			require.NoError(t, ses.SetSessionSysVar(
				ctx, transactionIsolationSystemVariable, "REPEATABLE-READ"))
			initialSessionIsolation, err := ses.GetSessionSysVar(transactionIsolationSystemVariable)
			require.NoError(t, err)
			initialGlobalIsolation, err := ses.GetGlobalSysVar(transactionIsolationSystemVariable)
			require.NoError(t, err)
			initialGlobalIsolationAlias, err := ses.GetGlobalSysVar(transactionIsolationSystemVariableAlias)
			require.NoError(t, err)

			handler := ses.GetTxnHandler()
			op := newTestTxnOp()
			handler.mu.Lock()
			handler.txnOp = op
			handler.mu.Unlock()
			defer func() {
				handler.mu.Lock()
				handler.txnOp = nil
				handler.mu.Unlock()
			}()

			stmt, err := mysql.ParseOne(ctx, test.sql, 1)
			require.NoError(t, err)
			_, err = execInFrontend(ses, &ExecCtx{
				reqCtx: ctx,
				stmt:   stmt,
				txnOpt: FeTxnOption{
					activeTxnAtStartKnown: true,
					activeTxnAtStart:      true,
				},
			})
			require.ErrorContains(t, err, "do not have privilege to execute the statement")

			for _, name := range []string{
				transactionReadOnlySystemVariable,
				transactionReadOnlySystemVariableAlias,
			} {
				got, getErr := ses.GetSessionSysVar(name)
				require.NoError(t, getErr)
				require.Equal(t, int64(0), got, name)
			}
			got, err := ses.GetSessionSysVar(transactionIsolationSystemVariable)
			require.NoError(t, err)
			require.Equal(t, initialSessionIsolation, got)
			got, err = ses.GetGlobalSysVar(transactionIsolationSystemVariable)
			require.NoError(t, err)
			require.Equal(t, initialGlobalIsolation, got)
			got, err = ses.GetGlobalSysVar(transactionIsolationSystemVariableAlias)
			require.NoError(t, err)
			require.Equal(t, initialGlobalIsolationAlias, got)
			require.True(t, handler.InActiveTxn())
			require.Same(t, op, handler.GetTxn())
			require.Zero(t, op.commitCalls)
			require.Zero(t, op.rollbackCalls)
		})
	}
}

func TestGlobalSystemVariablesLoadReadOnlyAlias(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	rows := [][]interface{}{
		{transactionReadOnlySystemVariableAlias, "0"},
		{transactionReadOnlySystemVariable, "1"},
	}
	stub := gostub.Stub(&ExeSqlInBgSes, func(
		context.Context,
		BackgroundExec,
		string,
	) ([]ExecResult, error) {
		return []ExecResult{newMrsForGlobalSystemVariables(rows)}, nil
	})
	defer stub.Reset()

	vars, err := ses.getGlobalSysVars(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, int64(1), vars[transactionReadOnlySystemVariable])
	require.Equal(t, int64(1), vars[transactionReadOnlySystemVariableAlias])

	rows = [][]interface{}{{transactionReadOnlySystemVariableAlias, "1"}}
	vars, err = ses.getGlobalSysVars(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, int64(1), vars[transactionReadOnlySystemVariable])
	require.Equal(t, int64(1), vars[transactionReadOnlySystemVariableAlias])
}

func TestSetTransactionIsolationAppliedToTxnMeta(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	txnclient.RunTxnTests(func(realTxnClient txnclient.TxnClient, _ rpc.TxnSender) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t, ctrl)
		defer ses.Close()
		originalTxnClient := getPu("").TxnClient
		defer func() { getPu("").TxnClient = originalTxnClient }()
		getPu("").TxnClient = realTxnClient

		execSet := func(sql string) {
			t.Helper()
			stmt, err := mysql.ParseOne(ctx, sql, 1)
			require.NoError(t, err)
			_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
			require.NoError(t, err)
		}
		createTxnForStmt := func(stmt tree.Statement) txn.TxnIsolation {
			t.Helper()
			handler := ses.txnHandler
			handler.mu.Lock()
			err := handler.createTxnOpUnsafe(&ExecCtx{reqCtx: ctx, ses: ses, stmt: stmt})
			op := handler.txnOp
			handler.txnOp = nil
			handler.mu.Unlock()
			require.NoError(t, err)
			require.NotNil(t, op)
			isolation := op.Txn().Isolation
			require.NoError(t, op.Rollback(ctx))
			return isolation
		}
		createTxn := func() txn.TxnIsolation {
			return createTxnForStmt(&tree.Select{})
		}

		// A new session seeds its real transaction default from the cloned
		// compatibility sysvar.
		require.Equal(t, txn.TxnIsolation_SI, createTxn())

		execSet("set session transaction isolation level repeatable read")
		require.Equal(t, txn.TxnIsolation_SI, createTxn())
		require.Equal(t, txn.TxnIsolation_SI, createTxn())

		// SESSION DEFAULT follows the account/service global value, not the
		// static enum declaration default.
		ses.gSysVars.Set("transaction_isolation", "READ-COMMITTED")
		execSet("set transaction_isolation = default")
		got, err := ses.GetSessionSysVar("transaction_isolation")
		require.NoError(t, err)
		require.Equal(t, "READ-COMMITTED", got)
		require.Equal(t, txn.TxnIsolation_RC, createTxn())

		// An unqualified @@transaction_isolation is NEXT, while the session
		// sysvar remains unchanged after its one-shot override is consumed.
		execSet("set @@transaction_isolation = 'REPEATABLE-READ'")
		got, err = ses.GetSessionSysVar("transaction_isolation")
		require.NoError(t, err)
		require.Equal(t, "READ-COMMITTED", got)
		require.Equal(t, txn.TxnIsolation_SI, createTxn())
		require.Equal(t, txn.TxnIsolation_RC, createTxn())

		execSet("set transaction isolation level repeatable read")
		got, err = ses.GetSessionSysVar("transaction_isolation")
		require.NoError(t, err)
		require.Equal(t, "READ-COMMITTED", got)
		// SET GLOBAL TRANSACTION may own a frontend temporary transaction,
		// but that implementation detail must not consume the pending NEXT.
		require.Equal(t, txn.TxnIsolation_RC, createTxnForStmt(&tree.SetTransaction{
			Scope: tree.TransactionScopeGlobal,
		}))
		handler := ses.txnHandler
		handler.mu.Lock()
		pendingAfterGlobal := handler.hasNextTxnIsolation
		handler.mu.Unlock()
		require.True(t, pendingAfterGlobal)

		failedTxnClient := mock_frontend.NewMockTxnClient(ctrl)
		failedTxnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, moerr.NewInternalErrorNoCtx("injected create failure"))
		getPu("").TxnClient = failedTxnClient
		handler = ses.txnHandler
		handler.mu.Lock()
		err = handler.createTxnOpUnsafe(&ExecCtx{reqCtx: ctx, ses: ses})
		retained := handler.hasNextTxnIsolation
		handler.mu.Unlock()
		require.Error(t, err)
		require.True(t, retained)

		getPu("").TxnClient = realTxnClient
		require.Equal(t, txn.TxnIsolation_SI, createTxn())
		require.Equal(t, txn.TxnIsolation_RC, createTxn())

		for _, testCase := range []struct {
			name       string
			sessionSQL string
		}{
			{
				name:       "SET SESSION TRANSACTION",
				sessionSQL: "set session transaction isolation level repeatable read",
			},
			{
				name:       "bare system variable",
				sessionSQL: "set transaction_isolation = 'REPEATABLE-READ'",
			},
			{
				name:       "explicit SESSION system variable",
				sessionSQL: "set @@session.transaction_isolation = 'REPEATABLE-READ'",
			},
		} {
			t.Run(testCase.name+" clears pending NEXT", func(t *testing.T) {
				execSet("set transaction isolation level read committed")
				handler.mu.Lock()
				require.True(t, handler.hasNextTxnIsolation)
				handler.mu.Unlock()

				execSet(testCase.sessionSQL)
				got, err := ses.GetSessionSysVar("transaction_isolation")
				require.NoError(t, err)
				require.Equal(t, "REPEATABLE-READ", got)

				handler.mu.Lock()
				isolation, overridden, consumeNext := handler.txnIsolationUnsafe(true)
				handler.mu.Unlock()
				require.False(t, consumeNext)
				require.True(t, overridden)
				require.Equal(t, txn.TxnIsolation_SI, isolation)
				require.Equal(t, txn.TxnIsolation_SI, createTxn())
				require.Equal(t, txn.TxnIsolation_SI, createTxn())
			})
		}
	})
}

func TestConsumedNextTransactionAssignmentBecomesReplayable(t *testing.T) {
	txnclient.RunTxnTests(func(realTxnClient txnclient.TxnClient, _ rpc.TxnSender) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t, ctrl)
		defer ses.Close()
		originalTxnClient := getPu("").TxnClient
		defer func() { getPu("").TxnClient = originalTxnClient }()
		getPu("").TxnClient = realTxnClient

		ctx := defines.AttachAccountId(context.Background(), sysAccountID)
		sql := "set transaction isolation level read committed"
		stmt, err := mysql.ParseOne(ctx, sql, 1)
		require.NoError(t, err)
		execCtx := newTestExecCtx(ctx, ctrl)
		execCtx.ses = ses
		execCtx.singleStatementQuery = true
		execCtx.sqlOfStmt = sql
		require.NoError(t, handleSetTransaction(ses, execCtx, stmt.(*tree.SetTransaction)))
		require.True(t, ses.hasUnreplayableMigrationSystemVars())

		handler := ses.GetTxnHandler()
		handler.mu.Lock()
		err = handler.createTxnOpUnsafe(&ExecCtx{reqCtx: ctx, ses: ses, stmt: &tree.Select{}})
		op := handler.txnOp
		handler.txnOp = nil
		handler.mu.Unlock()
		require.NoError(t, err)
		require.NotNil(t, op)
		require.NoError(t, op.Rollback(ctx))
		require.False(t, ses.hasUnreplayableMigrationSystemVars())
	})
}

func TestPrepareDoesNotConsumeNextTransactionIsolation(t *testing.T) {
	txnclient.RunTxnTests(func(realTxnClient txnclient.TxnClient, _ rpc.TxnSender) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t, ctrl)
		defer ses.Close()
		originalTxnClient := getPu("").TxnClient
		defer func() { getPu("").TxnClient = originalTxnClient }()
		getPu("").TxnClient = realTxnClient

		ctx := defines.AttachAccountId(context.Background(), sysAccountID)
		execSQL := func(sql string) {
			t.Helper()
			stmt, err := mysql.ParseOne(ctx, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
			require.NoError(t, err)
		}
		execSQL("set session transaction isolation level read committed")

		prepare, err := mysql.ParseOne(ctx, "prepare s from select ?", 1)
		require.NoError(t, err)
		require.IsType(t, &tree.PrepareStmt{}, prepare)

		prepareCases := []struct {
			name string
			stmt tree.Statement
		}{
			{name: "statement", stmt: prepare},
			{name: "string", stmt: tree.NewPrepareString("s_string", "select ?")},
			{name: "variable", stmt: tree.NewPrepareVar("s_variable", tree.NewVarExpr("sql", false, false, nil))},
		}
		for _, testCase := range prepareCases {
			t.Run(testCase.name, func(t *testing.T) {
				defer testCase.stmt.Free()
				execSQL("set transaction isolation level repeatable read")

				handler := ses.GetTxnHandler()
				handler.mu.Lock()
				err = handler.createTxnOpUnsafe(&ExecCtx{
					reqCtx: ctx, ses: ses, stmt: testCase.stmt,
					txnOpt: FeTxnOption{autoCommit: true},
				})
				op := handler.txnOp
				handler.txnOp = nil
				handler.mu.Unlock()
				require.NoError(t, err)
				require.NotNil(t, op)
				require.Equal(t, txn.TxnIsolation_RC, op.Txn().Isolation)
				require.NoError(t, op.Rollback(ctx))

				nextIsolation, hasNextIsolation := handler.nextTxnIsolationSnapshot()
				require.True(t, hasNextIsolation)
				require.Equal(t, txn.TxnIsolation_SI, nextIsolation)

				handler.mu.Lock()
				err = handler.createTxnOpUnsafe(&ExecCtx{reqCtx: ctx, ses: ses, stmt: &tree.Select{}})
				applicationOp := handler.txnOp
				handler.txnOp = nil
				handler.mu.Unlock()
				require.NoError(t, err)
				require.NotNil(t, applicationOp)
				require.Equal(t, txn.TxnIsolation_SI, applicationOp.Txn().Isolation)
				require.NoError(t, applicationOp.Rollback(ctx))
				_, hasNextIsolation = handler.nextTxnIsolationSnapshot()
				require.False(t, hasNextIsolation)
			})
		}
	})
}

func TestForcedObjectLifecycleTxnConsumesNextIsolation(t *testing.T) {
	txnclient.RunTxnTests(func(realTxnClient txnclient.TxnClient, _ rpc.TxnSender) {
		ctrl := gomock.NewController(t)
		ctx := defines.AttachAccountId(context.Background(), sysAccountID)
		ses := newTestSession(t, ctrl)
		defer ses.Close()
		originalTxnClient := getPu("").TxnClient
		defer func() { getPu("").TxnClient = originalTxnClient }()
		getPu("").TxnClient = realTxnClient

		handler := ses.GetTxnHandler()
		require.NoError(t, handler.setNextTxnIsolation(ctx, txn.TxnIsolation_SI, false))
		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
			stmt:   &tree.DropTable{},
			txnOpt: FeTxnOption{
				autoCommit:                      true,
				forcePessimisticObjectLifecycle: true,
			},
		}

		handler.mu.Lock()
		err := handler.createTxnOpUnsafe(execCtx)
		op := handler.txnOp
		handler.txnOp = nil
		handler.mu.Unlock()
		require.NoError(t, err)
		require.NotNil(t, op)
		require.Equal(t, txn.TxnMode_Pessimistic, op.Txn().Mode)
		require.Equal(t, txn.TxnIsolation_RC, op.Txn().Isolation)
		require.NoError(t, op.Rollback(ctx))
		_, hasNextIsolation := handler.nextTxnIsolationSnapshot()
		require.False(t, hasNextIsolation)
	})
}

func TestForcedLifecycleModePreservesNextIsolation(t *testing.T) {
	txnclient.RunTxnTests(func(realTxnClient txnclient.TxnClient, _ rpc.TxnSender) {
		ctrl := gomock.NewController(t)
		ctx := defines.AttachAccountId(context.Background(), sysAccountID)
		ses := newTestSession(t, ctrl)
		defer ses.Close()
		originalTxnClient := getPu("").TxnClient
		defer func() { getPu("").TxnClient = originalTxnClient }()
		getPu("").TxnClient = realTxnClient

		handler := ses.GetTxnHandler()
		require.NoError(t, handler.setNextTxnIsolation(ctx, txn.TxnIsolation_SI, false))
		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
			stmt:   &tree.AlterTable{},
			txnOpt: FeTxnOption{
				autoCommit:                    true,
				forcePessimisticLifecycleMode: true,
			},
		}

		handler.mu.Lock()
		err := handler.createTxnOpUnsafe(execCtx)
		op := handler.txnOp
		handler.txnOp = nil
		handler.mu.Unlock()
		require.NoError(t, err)
		require.NotNil(t, op)
		require.Equal(t, txn.TxnMode_Pessimistic, op.Txn().Mode)
		require.Equal(t, txn.TxnIsolation_SI, op.Txn().Isolation)
		require.NoError(t, op.Rollback(ctx))
		_, hasNextIsolation := handler.nextTxnIsolationSnapshot()
		require.False(t, hasNextIsolation)
	})
}

func TestExecCtxStatementGenerationPreparedDatabase(t *testing.T) {
	preparedStmt := &PrepareStmt{
		Name:            "binary_drop",
		defaultDatabase: "prepare_db",
		PrepareStmt:     &tree.DropTable{},
	}
	binaryInput := newBinaryExecuteUserInput("drop table t", preparedStmt, false)
	require.Equal(t, "prepare_db", binaryInput.preparedDefaultDatabase)
	require.Same(t, preparedStmt.PrepareStmt, binaryInput.stmt)

	execCtx := &ExecCtx{}
	execCtx.beginStatementGeneration(binaryInput)
	require.Equal(t, "prepare_db", execCtx.effectiveTxnDefaultDatabase)

	// The following direct statement must not inherit PREPARE-time bindings.
	execCtx.effectiveTxnStatement = &tree.TruncateTable{}
	execCtx.implicitCommitBefore = true
	execCtx.beginStatementGeneration(&UserInput{})
	require.Empty(t, execCtx.effectiveTxnDefaultDatabase)
	require.Nil(t, execCtx.effectiveTxnStatement)
	require.False(t, execCtx.implicitCommitBefore)
}

func TestEffectiveStatementForTxn(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := context.Background()
	ses := newSes(nil, ctrl)
	ses.SetDatabaseName("execute_db")
	ses.AddTempTable("execute_db", "t", "__mo_temp_t")
	require.NoError(t, ses.SetPrepareStmt(ctx, "drop_stmt", &PrepareStmt{
		Name:            "drop_stmt",
		defaultDatabase: "prepare_db",
		PrepareStmt: &tree.DropTable{Names: tree.TableNames{
			tree.NewTableName(tree.Identifier("t"), tree.ObjectNamePrefix{}, nil),
		}},
	}))

	effective, defaultDatabase, err := effectiveStatementForTxn(ctx, ses, &tree.Execute{Name: "drop_stmt"})
	require.NoError(t, err)
	require.IsType(t, &tree.DropTable{}, effective)
	require.Equal(t, "prepare_db", defaultDatabase)
	require.True(t, requiresPessimisticObjectLifecycleTxn(ses, effective, defaultDatabase))

	selectStmt := &tree.Select{}
	effective, defaultDatabase, err = effectiveStatementForTxn(ctx, ses, selectStmt)
	require.NoError(t, err)
	require.Same(t, selectStmt, effective)
	require.Empty(t, defaultDatabase)

	_, _, err = effectiveStatementForTxn(ctx, ses, &tree.Execute{Name: "missing"})
	require.Error(t, err)

	require.NoError(t, ses.SetPrepareStmt(ctx, "cycle", &PrepareStmt{
		Name:        "cycle",
		PrepareStmt: &tree.Execute{Name: "cycle"},
	}))
	_, _, err = effectiveStatementForTxn(ctx, ses, &tree.Execute{Name: "cycle"})
	require.ErrorContains(t, err, "cyclic prepared EXECUTE reference")
}

func TestHandleDropAccountUsesLifecycleOwnerTxn(t *testing.T) {
	beginErr := errors.New("begin failed")
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"success", nil},
		{"begin failure", beginErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, ses, bh, _ := newAccountDropTest(t)
			bh.sql2err["begin;"] = tc.err
			oldNewBackgroundExec := NewBackgroundExec
			t.Cleanup(func() { NewBackgroundExec = oldNewBackgroundExec })
			forcedPessimisticRC := false
			NewBackgroundExec = func(_ context.Context, _ FeSession, opts ...*BackgroundExecOption) BackgroundExec {
				for _, opt := range opts {
					forcedPessimisticRC = forcedPessimisticRC || opt != nil && opt.forcePessimisticRC
				}
				return bh
			}

			err := handleDropAccount(ses, &ExecCtx{reqCtx: ctx}, &tree.DropAccount{Name: boxExprStr("acc")}, ses.GetProc())
			require.ErrorIs(t, err, tc.err)
			require.True(t, forcedPessimisticRC)
			terminals := make(map[string]int)
			for _, statement := range bh.executedSQLs {
				terminals[statement]++
			}
			require.Equal(t, 1, terminals["begin;"])
			require.Zero(t, terminals["rollback;"])
			if tc.err == nil {
				require.Equal(t, 1, terminals["commit;"])
			} else {
				require.Zero(t, terminals["commit;"])
			}
		})
	}
}

func TestHandleCreateAccountUsesLifecycleOwnerTxn(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := context.Background()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	bh := &backgroundExecTest{}
	bh.init()
	beginErr := errors.New("begin failed")
	bh.sql2err["begin;"] = beginErr
	oldNewBackgroundExec := NewBackgroundExec
	defer func() { NewBackgroundExec = oldNewBackgroundExec }()
	forcedPessimisticRC := false
	NewBackgroundExec = func(_ context.Context, _ FeSession, opts ...*BackgroundExecOption) BackgroundExec {
		for _, opt := range opts {
			forcedPessimisticRC = forcedPessimisticRC || opt != nil && opt.forcePessimisticRC
		}
		return bh
	}

	err := handleCreateAccount(ses, &ExecCtx{reqCtx: ctx}, &tree.CreateAccount{
		Name: boxExprStr("tenant"),
		AuthOption: tree.AccountAuthOption{
			AdminName: boxExprStr("admin"),
			IdentifiedType: tree.AccountIdentified{
				Typ: tree.AccountIdentifiedByPassword,
				Str: boxExprStr("111"),
			},
		},
	}, ses.GetProc())
	require.ErrorIs(t, err, beginErr)
	require.True(t, forcedPessimisticRC)
}

func TestLifecycleAdmissionFailurePreservesPreviousStatement(t *testing.T) {
	persistent := tree.NewTableName(tree.Identifier("t"), tree.ObjectNamePrefix{}, nil)
	for _, testCase := range []struct {
		name string
		stmt tree.Statement
	}{
		{name: "drop table", stmt: &tree.DropTable{Names: tree.TableNames{persistent}}},
		{name: "alter view", stmt: &tree.AlterView{}},
		{name: "data branch delete table", stmt: &tree.DataBranchDeleteTable{}},
		{name: "data branch delete database", stmt: &tree.DataBranchDeleteDatabase{}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ctx := defines.AttachAccountId(context.Background(), sysAccountID)
			ses := newTestSession(t, ctrl)
			defer ses.Close()

			op := newTestTxnOp()
			op.meta = txn.TxnMeta{
				ID: []byte{1}, Status: txn.TxnStatus_Active,
				Mode: txn.TxnMode_Optimistic, Isolation: txn.TxnIsolation_SI,
			}
			// Model one previously completed statement. An erroneous finalizer call
			// would remove this entry through RollbackLastStatement.
			op.wp.stack = []uint64{0}
			op.wp.stmtId = 1
			handler := ses.GetTxnHandler()
			handler.mu.Lock()
			handler.txnOp = op
			handler.txnCtx = ctx
			handler.optionBits = OPTION_BEGIN
			handler.serverStatus = uint32(SERVER_STATUS_IN_TRANS)
			handler.mu.Unlock()

			execCtx := &ExecCtx{
				reqCtx: ctx,
				stmt:   testCase.stmt,
				ses:    ses,
				proc:   ses.GetProc(),
				input:  &UserInput{sql: testCase.name},
			}
			err := executeStmtWithWorkspace(ses, nil, execCtx)
			require.ErrorContains(t, err, "require an existing pessimistic RC transaction")
			require.Equal(t, []uint64{0}, op.wp.stack)
			require.Equal(t, uint64(1), op.wp.stmtId)
			require.Zero(t, op.rollbackCalls)
			require.Same(t, op, handler.GetTxn())
		})
	}
}

func TestPreparedDropAdmissionUsesPrepareDatabase(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.SetDatabaseName("execute_db")
	ses.AddTempTable("execute_db", "t", "__mo_temp_t")
	target := tree.NewTableName(tree.Identifier("t"), tree.ObjectNamePrefix{}, nil)
	require.NoError(t, ses.SetPrepareStmt(ctx, "p", &PrepareStmt{
		Name: "p", defaultDatabase: "prepare_db",
		PrepareStmt: &tree.DropTable{Names: tree.TableNames{target}},
	}))
	op := newTestTxnOp()
	op.meta = txn.TxnMeta{
		ID: []byte{1}, Status: txn.TxnStatus_Active,
		Mode: txn.TxnMode_Optimistic, Isolation: txn.TxnIsolation_SI,
	}
	handler := ses.GetTxnHandler()
	handler.mu.Lock()
	handler.txnOp = op
	handler.txnCtx = ctx
	handler.optionBits = OPTION_BEGIN
	handler.serverStatus = uint32(SERVER_STATUS_IN_TRANS)
	handler.mu.Unlock()
	execCtx := &ExecCtx{
		reqCtx: ctx, stmt: &tree.Execute{Name: "p"}, ses: ses, proc: ses.GetProc(),
		input: &UserInput{sql: "execute p"},
	}

	err := executeStmtWithWorkspace(ses, nil, execCtx)
	require.ErrorContains(t, err, "require an existing pessimistic RC transaction")
	require.Equal(t, "prepare_db", execCtx.effectiveTxnDefaultDatabase)
	require.Same(t, op, handler.GetTxn())
}

func TestPrepareConsumesNextTransactionIsolationWhenAutocommitOff(t *testing.T) {
	txnclient.RunTxnTests(func(realTxnClient txnclient.TxnClient, _ rpc.TxnSender) {
		ctx := defines.AttachAccountId(context.Background(), sysAccountID)
		for _, testCase := range []struct {
			name string
			stmt tree.Statement
		}{
			{name: "statement", stmt: tree.NewPrepareStmt("s", &tree.Select{})},
			{name: "string", stmt: tree.NewPrepareString("s_string", "select ?")},
			{name: "variable", stmt: tree.NewPrepareVar("s_variable", tree.NewVarExpr("sql", false, false, nil))},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				ses := newTestSession(t, ctrl)
				defer ses.Close()
				originalTxnClient := getPu("").TxnClient
				defer func() { getPu("").TxnClient = originalTxnClient }()
				getPu("").TxnClient = realTxnClient

				handler := ses.GetTxnHandler()
				handler.setSessionTxnIsolation(txn.TxnIsolation_RC)
				require.NoError(t, handler.setNextTxnIsolation(ctx, txn.TxnIsolation_SI, false))
				execCtx := &ExecCtx{
					reqCtx: ctx,
					ses:    ses,
					stmt:   testCase.stmt,
					txnOpt: FeTxnOption{
						autoCommit:            false,
						activeTxnAtStartKnown: true,
						activeTxnAtStart:      false,
					},
				}
				t.Cleanup(testCase.stmt.Free)

				handler.mu.Lock()
				handler.optionBits = OPTION_NOT_AUTOCOMMIT
				handler.serverStatus = uint32(SERVER_STATUS_IN_TRANS)
				err := handler.createTxnOpUnsafe(execCtx)
				handler.mu.Unlock()
				require.NoError(t, err)
				require.NoError(t, handler.Commit(execCtx))
				require.True(t, handler.InActiveTxn())
				require.Equal(t, txn.TxnIsolation_SI, handler.GetTxn().Txn().Isolation)
				_, hasNextIsolation := handler.nextTxnIsolationSnapshot()
				require.False(t, hasNextIsolation)

				handler.mu.Lock()
				op := handler.txnOp
				handler.txnOp = nil
				handler.mu.Unlock()
				require.NoError(t, op.Rollback(ctx))
				require.False(t, handler.InActiveTxn())
			})
		}
	})
}

func TestHandleSetGlobalTransaction(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result["begin;"] = nil
	bh.sql2result["commit;"] = nil
	bh.sql2result["rollback;"] = nil
	bh.sql2result[getSqlForGetSysVarWithAccount(sysAccountID, "transaction_isolation")] =
		newMrsForSystemVariableNameOfAccount(nil)
	bh.sql2result[getSqlForInsertSysVarWithAccount(
		sysAccountID, sysAccountName, "transaction_isolation", "READ-COMMITTED",
	)] = nil
	bh.sql2result[getSqlForGetSysVarWithAccount(sysAccountID, "tx_isolation")] =
		newMrsForSystemVariableNameOfAccount(nil)
	bh.sql2result[getSqlForInsertSysVarWithAccount(
		sysAccountID, sysAccountName, "tx_isolation", "READ-COMMITTED",
	)] = nil
	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	stmt, err := mysql.ParseOne(ctx, "set global transaction isolation level read committed", 1)
	require.NoError(t, err)

	_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
	require.NoError(t, err)
	require.Contains(t, bh.executedSQLs,
		getSqlForGetSysVarWithAccount(sysAccountID, "transaction_isolation"))
	require.Contains(t, bh.executedSQLs,
		getSqlForInsertSysVarWithAccount(
			sysAccountID, sysAccountName, "transaction_isolation", "READ-COMMITTED"))
	require.Contains(t, bh.executedSQLs,
		getSqlForGetSysVarWithAccount(sysAccountID, "tx_isolation"))
	require.Contains(t, bh.executedSQLs,
		getSqlForInsertSysVarWithAccount(
			sysAccountID, sysAccountName, "tx_isolation", "READ-COMMITTED"))

	bh.sql2result[getSqlForGetSysVarWithAccount(sysAccountID, transactionReadOnlySystemVariable)] =
		newMrsForSystemVariableNameOfAccount(nil)
	bh.sql2result[getSqlForInsertSysVarWithAccount(
		sysAccountID, sysAccountName, transactionReadOnlySystemVariable, "1")] = nil
	bh.sql2result[getSqlForGetSysVarWithAccount(sysAccountID, transactionReadOnlySystemVariableAlias)] =
		newMrsForSystemVariableNameOfAccount(nil)
	bh.sql2result[getSqlForInsertSysVarWithAccount(
		sysAccountID, sysAccountName, transactionReadOnlySystemVariableAlias, "1")] = nil

	readOnlyStmt, err := mysql.ParseOne(ctx,
		"set global transaction_read_only = 1", 1)
	require.NoError(t, err)
	_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: readOnlyStmt})
	require.NoError(t, err)
	require.Contains(t, bh.executedSQLs,
		getSqlForInsertSysVarWithAccount(
			sysAccountID, sysAccountName, transactionReadOnlySystemVariable, "1"))
	require.Contains(t, bh.executedSQLs,
		getSqlForInsertSysVarWithAccount(
			sysAccountID, sysAccountName, transactionReadOnlySystemVariableAlias, "1"))
	readOnlyValue, err := ses.GetGlobalSysVar(transactionReadOnlySystemVariable)
	require.NoError(t, err)
	require.Equal(t, int64(1), readOnlyValue)
	readOnlyValue, err = ses.GetGlobalSysVar(transactionReadOnlySystemVariableAlias)
	require.NoError(t, err)
	require.Equal(t, int64(1), readOnlyValue)

	got, err := ses.GetGlobalSysVar("transaction_isolation")
	require.NoError(t, err)
	require.Equal(t, "READ-COMMITTED", got)
	got, err = ses.GetGlobalSysVar("tx_isolation")
	require.NoError(t, err)
	require.Equal(t, "READ-COMMITTED", got)
	err = ses.SetGlobalSysVar(ctx, "transaction_isolation", "SERIALIZABLE")
	require.ErrorContains(t, err, "is not supported")
	got, err = ses.GetGlobalSysVar("transaction_isolation")
	require.NoError(t, err)
	require.Equal(t, "READ-COMMITTED", got)

	ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, DefaultRole: publicRoleName})
	_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, stmt: stmt})
	require.ErrorContains(t, err, "do not have privilege to execute the statement")
}

func TestGlobalTransactionIsolationSeedsNewSessionTxnMeta(t *testing.T) {
	ctx := context.Background()
	txnclient.RunTxnTests(func(realTxnClient txnclient.TxnClient, _ rpc.TxnSender) {
		ctrl := gomock.NewController(t)
		owner := newTestSession(t, ctrl)
		defer owner.Close()

		originalTxnClient := getPu("").TxnClient
		defer func() { getPu("").TxnClient = originalTxnClient }()
		getPu("").TxnClient = realTxnClient

		rt := runtime.ServiceRuntime(owner.GetService())
		originalIsolation, hadOriginalIsolation := rt.GetGlobalVariables(runtime.TxnIsolation)
		defer func() {
			if hadOriginalIsolation {
				rt.SetGlobalVariables(runtime.TxnIsolation, originalIsolation)
			} else {
				// Runtime globals have no delete operation. Restore the default used
				// by the frontend test service instead of leaking RC to later tests.
				rt.SetGlobalVariables(runtime.TxnIsolation, txn.TxnIsolation_SI)
			}
		}()
		rt.SetGlobalVariables(runtime.TxnIsolation, txn.TxnIsolation_RC)

		GSysVarsMgr.Lock()
		originalGlobalVars, hadOriginalGlobalVars := GSysVarsMgr.accountsGlobalSysVarsMap[sysAccountID]
		GSysVarsMgr.Unlock()
		defer func() {
			GSysVarsMgr.Lock()
			if hadOriginalGlobalVars {
				GSysVarsMgr.accountsGlobalSysVarsMap[sysAccountID] = originalGlobalVars
			} else {
				delete(GSysVarsMgr.accountsGlobalSysVarsMap, sysAccountID)
			}
			GSysVarsMgr.Unlock()
		}()

		func() {
			catalogStub := gostub.Stub(&ExeSqlInBgSes, func(
				context.Context,
				BackgroundExec,
				string,
			) ([]ExecResult, error) {
				return []ExecResult{newMrsForGlobalSystemVariables(nil)}, nil
			})
			defer catalogStub.Reset()

			defaultSession := NewSession(ctx, "", &testMysqlWriter{}, nil)
			defer defaultSession.Close()
			defaultSession.SetTenantInfo(&TenantInfo{
				Tenant:        sysAccountName,
				User:          rootName,
				DefaultRole:   moAdminRoleName,
				TenantID:      sysAccountID,
				UserID:        rootID,
				DefaultRoleID: moAdminRoleID,
			})
			require.NoError(t, defaultSession.InitSystemVariables(ctx, nil))

			got, err := defaultSession.GetSessionSysVar("transaction_isolation")
			require.NoError(t, err)
			require.Equal(t, "READ-COMMITTED", got)

			defaultHandler := defaultSession.GetTxnHandler()
			defaultHandler.mu.Lock()
			err = defaultHandler.createTxnOpUnsafe(&ExecCtx{reqCtx: ctx, ses: defaultSession})
			defaultOp := defaultHandler.txnOp
			defaultHandler.txnOp = nil
			defaultHandler.mu.Unlock()
			require.NoError(t, err)
			require.NotNil(t, defaultOp)
			require.Equal(t, txn.TxnIsolation_RC, defaultOp.Txn().Isolation)
			require.NoError(t, defaultOp.Rollback(ctx))
		}()

		isolatedGlobalVars := owner.gSysVars.Clone()
		isolatedGlobalVars.Set("transaction_isolation", "READ-COMMITTED")
		owner.gSysVars = isolatedGlobalVars
		GSysVarsMgr.Put(sysAccountID, isolatedGlobalVars)

		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil
		bh.sql2result[getSqlForGetSysVarWithAccount(sysAccountID, "transaction_isolation")] =
			newMrsForSystemVariableNameOfAccount(nil)
		bh.sql2result[getSqlForInsertSysVarWithAccount(
			sysAccountID, sysAccountName, "transaction_isolation", "REPEATABLE-READ",
		)] = nil
		bh.sql2result[getSqlForGetSysVarWithAccount(sysAccountID, "tx_isolation")] =
			newMrsForSystemVariableNameOfAccount(nil)
		bh.sql2result[getSqlForInsertSysVarWithAccount(
			sysAccountID, sysAccountName, "tx_isolation", "REPEATABLE-READ",
		)] = nil
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		// The legacy alias is accepted at the SQL compatibility boundary, but
		// persistence and the shared in-memory state use the canonical name.
		require.NoError(t, owner.SetGlobalSysVar(ctx, "tx_isolation", "REPEATABLE-READ"))

		got, err := owner.GetGlobalSysVar("transaction_isolation")
		require.NoError(t, err)
		require.Equal(t, "REPEATABLE-READ", got)
		got, err = owner.GetGlobalSysVar("tx_isolation")
		require.NoError(t, err)
		require.Equal(t, "REPEATABLE-READ", got)

		catalogStub := gostub.Stub(&ExeSqlInBgSes, func(
			context.Context,
			BackgroundExec,
			string,
		) ([]ExecResult, error) {
			return []ExecResult{newMrsForGlobalSystemVariables([][]interface{}{
				{"transaction_isolation", "REPEATABLE-READ"},
			})}, nil
		})
		defer catalogStub.Reset()

		newSession := NewSession(ctx, "", &testMysqlWriter{}, nil)
		defer newSession.Close()
		newSession.SetTenantInfo(&TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		})
		require.NoError(t, newSession.InitSystemVariables(ctx, nil))

		got, err = newSession.GetSessionSysVar("transaction_isolation")
		require.NoError(t, err)
		require.Equal(t, "REPEATABLE-READ", got)
		got, err = newSession.GetSessionSysVar("tx_isolation")
		require.NoError(t, err)
		require.Equal(t, "REPEATABLE-READ", got)

		handler := newSession.GetTxnHandler()
		handler.mu.Lock()
		err = handler.createTxnOpUnsafe(&ExecCtx{reqCtx: ctx, ses: newSession})
		op := handler.txnOp
		handler.txnOp = nil
		handler.mu.Unlock()
		require.NoError(t, err)
		require.NotNil(t, op)
		require.Equal(t, txn.TxnIsolation_SI, op.Txn().Isolation)
		require.NoError(t, op.Rollback(ctx))
	})
}

func TestLegacyTransactionIsolationCatalogValueKeepsSessionAvailable(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	txnclient.RunTxnTests(func(realTxnClient txnclient.TxnClient, _ rpc.TxnSender) {
		originalTxnClient := getPu("").TxnClient
		defer func() { getPu("").TxnClient = originalTxnClient }()
		getPu("").TxnClient = realTxnClient

		rt := runtime.ServiceRuntime("")
		originalIsolation, hadOriginalIsolation := rt.GetGlobalVariables(runtime.TxnIsolation)
		defer func() {
			if hadOriginalIsolation {
				rt.SetGlobalVariables(runtime.TxnIsolation, originalIsolation)
			} else {
				rt.SetGlobalVariables(runtime.TxnIsolation, txn.TxnIsolation_SI)
			}
		}()
		rt.SetGlobalVariables(runtime.TxnIsolation, txn.TxnIsolation_RC)

		GSysVarsMgr.Lock()
		originalGlobalVars, hadOriginalGlobalVars := GSysVarsMgr.accountsGlobalSysVarsMap[sysAccountID]
		GSysVarsMgr.Unlock()
		defer func() {
			GSysVarsMgr.Lock()
			if hadOriginalGlobalVars {
				GSysVarsMgr.accountsGlobalSysVarsMap[sysAccountID] = originalGlobalVars
			} else {
				delete(GSysVarsMgr.accountsGlobalSysVarsMap, sysAccountID)
			}
			GSysVarsMgr.Unlock()
		}()

		var legacyCatalogValue string
		catalogStub := gostub.Stub(&ExeSqlInBgSes, func(
			context.Context,
			BackgroundExec,
			string,
		) ([]ExecResult, error) {
			return []ExecResult{newMrsForGlobalSystemVariables([][]interface{}{
				{transactionIsolationSystemVariableAlias, legacyCatalogValue},
			})}, nil
		})
		defer catalogStub.Reset()

		for _, legacyValue := range []string{"READ-UNCOMMITTED", "SERIALIZABLE"} {
			t.Run(legacyValue, func(t *testing.T) {
				legacyCatalogValue = legacyValue
				legacyGlobalVars := &SystemVariables{mp: map[string]interface{}{
					transactionIsolationSystemVariableAlias: legacyValue,
				}}
				GSysVarsMgr.Put(sysAccountID, legacyGlobalVars)

				ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
				defer ses.Close()
				ses.SetTenantInfo(&TenantInfo{
					Tenant:        sysAccountName,
					User:          rootName,
					DefaultRole:   moAdminRoleName,
					TenantID:      sysAccountID,
					UserID:        rootID,
					DefaultRoleID: moAdminRoleID,
				})
				require.NoError(t, ses.InitSystemVariables(ctx, nil))

				got, err := ses.GetSessionSysVar("transaction_isolation")
				require.NoError(t, err)
				require.Equal(t, "READ-COMMITTED", got)
				got, err = ses.GetGlobalSysVar("tx_isolation")
				require.NoError(t, err)
				require.Equal(t, "READ-COMMITTED", got)

				handler := ses.GetTxnHandler()
				handler.mu.Lock()
				err = handler.createTxnOpUnsafe(&ExecCtx{
					reqCtx: ctx,
					ses:    ses,
					stmt:   &tree.Select{},
				})
				op := handler.txnOp
				handler.txnOp = nil
				handler.mu.Unlock()
				require.NoError(t, err)
				require.NotNil(t, op)
				require.Equal(t, txn.TxnIsolation_RC, op.Txn().Isolation)
				require.NoError(t, op.Rollback(ctx))

				// Compatibility is read-only: unsupported values remain rejected
				// for new writes after the legacy session has initialized.
				require.Error(t, ses.SetSessionSysVar(
					ctx, "transaction_isolation", legacyValue))
			})
		}
	})
}

func TestRecordStatementResetsDivByZeroErrorMode(t *testing.T) {
	ctx := context.Background()
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	proc := ses.GetProc()
	require.NotNil(t, proc)

	atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, 0)
	cw := InitTxnComputationWrapper(ses, &tree.Insert{}, proc)
	statementCtx, err := RecordStatement(ctx, ses, proc, cw, time.Now(), "insert into t values (1, 10 / 0)", constant.ExternSql, true)
	require.NoError(t, err)
	require.Nil(t, resource.RootFromContext(statementCtx))
	// A statement skipped because tracing is disabled must not leave an epoch
	// active in the session MPool.
	epoch := proc.Mp().StartResourcePeakEpoch()
	require.NotNil(t, epoch)
	_, ended := proc.Mp().EndResourcePeakEpoch(epoch)
	require.True(t, ended)

	require.Equal(t, int32(-1), atomic.LoadInt32(&proc.Base.DivByZeroErrorMode))
	require.Equal(t, "Insert", ses.GetStmtType())
	require.Equal(t, tree.QueryTypeDML, ses.GetQueryType())
}

func TestRecordStatementRedactsMongoDBPreparedExpansion(t *testing.T) {
	ctx := context.Background()
	sv := &config.FrontendParameters{}
	sv.SetDefaultValues()
	setPu("", config.NewParameterUnit(sv, nil, nil, nil))

	for _, test := range []struct {
		name   string
		binary bool
	}{
		{name: "execute using"},
		{name: "binary execute", binary: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
			proc := ses.GetProc()
			const preparedName = "mongo_query"
			require.NoError(t, ses.SetPrepareStmt(ctx, preparedName, &PrepareStmt{
				Name: preparedName,
				Sql:  `select * from mongo_events where __mo_query = '{"pipeline":[{"$match":{"api_key":"super-secret-value"}}]}'`,
			}))

			cw := mock_frontend.NewMockComputationWrapper(ctrl)
			cw.EXPECT().GetUUID().Return(make([]byte, 16))
			cw.EXPECT().GetAst().Return(&tree.Execute{Name: preparedName})
			cw.EXPECT().BinaryExecute().Return(test.binary, preparedName)
			_, err := RecordStatement(ctx, ses, proc, cw, time.Now(), "execute mongo_query", constant.ExternSql, true)
			require.NoError(t, err)
			assertMongoDBSelectorIsRedacted(t, ses.GetSqlOfStmt())
		})
	}
}

func assertMongoDBSelectorIsRedacted(t *testing.T, text string) {
	t.Helper()
	require.Equal(t, "<redacted MongoDB __mo_query statement>", text)
	assertMongoDBSelectorIsAbsent(t, text)
}

func assertMongoDBSelectorIsAbsent(t *testing.T, text string) {
	t.Helper()
	require.NotContains(t, text, "api_key")
	require.NotContains(t, text, "password")
	require.NotContains(t, text, "super-secret-value")
}

func TestRecordStatementSkippedInternalEmptyDoesNotOpenMemoryEpoch(t *testing.T) {
	ctx := context.Background()
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	provider := motrace.GetTracerProvider()
	wasEnabled := provider.IsEnable()
	provider.SetEnable(true)
	defer provider.SetEnable(wasEnabled)

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	proc := ses.GetProc()
	statementCtx, err := RecordStatement(
		ctx, ses, proc, nil, time.Now(), "", constant.InternalSql, true,
	)
	require.NoError(t, err)
	require.Nil(t, resource.RootFromContext(statementCtx))
	epoch := proc.Mp().StartResourcePeakEpoch()
	require.NotNil(t, epoch)
	_, ended := proc.Mp().EndResourcePeakEpoch(epoch)
	require.True(t, ended)
}

func TestRecordDerivedStatementSharesParentResourceLifecycle(t *testing.T) {
	ctx := context.Background()
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	provider := motrace.GetTracerProvider()
	wasEnabled := provider.IsEnable()
	provider.SetEnable(true)
	defer provider.SetEnable(wasEnabled)

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	proc := ses.GetProc()
	root := resource.NewRoot(resource.ConnExternal)
	parentCtx := resource.ContextWithRoot(ctx, root)
	derivedStats := statistic.NewStatsInfo()
	parentCtx = statistic.ContextWithStatsInfo(parentCtx, derivedStats)
	outer := motrace.NewStatementInfo()
	outer.SetResourceRoot(root)
	ses.SetTStmt(outer)
	savedOuter := ses.GetStmtInfo()
	ses.SetTStmt(nil) // doComQuery saves the outer StatementInfo while nested.
	ses.ReplaceDerivedStmt(true)
	cw := InitTxnComputationWrapper(ses, &tree.Select{}, proc)

	derivedCtx, err := RecordStatement(
		parentCtx, ses, proc, cw, time.Now(), "select 1", constant.ExternSql, true,
	)
	require.NoError(t, err)
	require.Same(t, root, resource.RootFromContext(derivedCtx))
	require.Same(t, derivedStats, statistic.StatsInfoFromContext(derivedCtx))
	require.Nil(t, ses.GetStmtInfo())
	ses.SetTStmt(savedOuter)
	require.Same(t, outer, ses.GetStmtInfo())
	require.True(t, root.MergeExecution(resource.ExecutionSummary{
		Usage: resource.Usage{ExclusiveActiveNS: 1},
	}))
}

func TestRecordStatementSetsIgnoreForInsertIgnore(t *testing.T) {
	ctx := context.Background()
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	proc := ses.GetProc()
	require.NotNil(t, proc)

	insertIgnore := &tree.Insert{Ignore: true}
	cw := InitTxnComputationWrapper(ses, insertIgnore, proc)
	_, err := RecordStatement(ctx, ses, proc, cw, time.Now(), "insert ignore into t values (1, 10 / 0)", constant.ExternSql, true)
	require.NoError(t, err)
	require.True(t, ses.GetStmtProfile().GetStatementIgnore())

	insert := &tree.Insert{}
	cw = InitTxnComputationWrapper(ses, insert, proc)
	_, err = RecordStatement(ctx, ses, proc, cw, time.Now(), "insert into t values (1, 10 / 0)", constant.ExternSql, true)
	require.NoError(t, err)
	require.False(t, ses.GetStmtProfile().GetStatementIgnore())

	loadIgnoreLines := &tree.Load{
		DuplicateHandling: &tree.DuplicateKeyError{},
		Param: &tree.ExternParam{ExParamConst: tree.ExParamConst{
			Tail: &tree.TailParameter{IgnoredLines: 1},
		}},
	}
	require.False(t, tree.IsIgnoreStatement(loadIgnoreLines))

	parsed, err := mysql.Parse(ctx, "load data local infile 'data.csv' ignore into table t fields terminated by ','", 1)
	require.NoError(t, err)
	require.Len(t, parsed, 1)
	require.True(t, tree.IsIgnoreStatement(parsed[0]))

	parsed, err = mysql.Parse(ctx, "load data local infile 'data.csv' into table t fields terminated by ',' ignore 1 lines", 1)
	require.NoError(t, err)
	require.Len(t, parsed, 1)
	require.False(t, tree.IsIgnoreStatement(parsed[0]), "LOCAL and header counts must not enable global IGNORE")
	parsed, err = mysql.Parse(ctx, "load data infile 'data.csv' into table t fields terminated by ',' ignore 1 lines", 1)
	require.NoError(t, err)
	require.Len(t, parsed, 1)
	require.False(t, tree.IsIgnoreStatement(parsed[0]), "a non-LOCAL header count must not enable IGNORE")
}

func TestRecordStatementSetsIgnoreForUpdateIgnore(t *testing.T) {
	ctx := context.Background()
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	proc := ses.GetProc()
	require.NotNil(t, proc)

	updateIgnore := &tree.Update{Ignore: true}
	cw := InitTxnComputationWrapper(ses, updateIgnore, proc)
	_, err := RecordStatement(ctx, ses, proc, cw, time.Now(), "update ignore t set a = 0", constant.ExternSql, true)
	require.NoError(t, err)
	require.True(t, ses.GetStmtProfile().GetStatementIgnore())
}

func TestRecordStatementSetsIgnoreForLoadDataIgnore(t *testing.T) {
	ctx := context.Background()
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	proc := ses.GetProc()
	require.NotNil(t, proc)

	loadIgnore := &tree.Load{DuplicateHandling: &tree.DuplicateKeyIgnore{}}
	cw := InitTxnComputationWrapper(ses, loadIgnore, proc)
	_, err := RecordStatement(ctx, ses, proc, cw, time.Now(), "load data infile 'data.csv' ignore into table t", constant.ExternSql, true)
	require.NoError(t, err)
	require.True(t, ses.GetStmtProfile().GetStatementIgnore())

	load := &tree.Load{DuplicateHandling: &tree.DuplicateKeyError{}}
	cw = InitTxnComputationWrapper(ses, load, proc)
	_, err = RecordStatement(ctx, ses, proc, cw, time.Now(), "load data infile 'data.csv' into table t", constant.ExternSql, true)
	require.NoError(t, err)
	require.False(t, ses.GetStmtProfile().GetStatementIgnore())
	for _, tc := range []struct {
		stmt *tree.Load
		want bool
	}{
		{&tree.Load{Local: true, DuplicateHandling: &tree.DuplicateKeyIgnore{}}, true},
		{&tree.Load{Local: true, DuplicateHandling: &tree.DuplicateKeyError{}}, false},
		{&tree.Load{Local: true, DuplicateHandling: &tree.DuplicateKeyReplace{}}, false},
		{&tree.Load{DuplicateHandling: &tree.DuplicateKeyError{}}, false},
	} {
		cw = InitTxnComputationWrapper(ses, tc.stmt, proc)
		_, err = RecordStatement(ctx, ses, proc, cw, time.Now(), "load data infile 'data.csv' into table t", constant.ExternSql, true)
		require.NoError(t, err)
		require.Equal(t, tc.want, ses.GetStmtProfile().GetStatementIgnore())
		refreshProcessStmtProfileForPreparedStmt(proc, tc.stmt)
		require.Equal(t, tc.want, proc.GetStmtProfile().GetStatementIgnore(), "prepared inner LOAD uses the same policy and resets it")
	}
}

func TestRefreshProcessStmtProfileForPreparedStmtUsesInnerInsert(t *testing.T) {
	ctx := context.Background()
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	proc := ses.GetProc()
	require.NotNil(t, proc)

	cw := InitTxnComputationWrapper(ses, &tree.Execute{}, proc)
	_, err := RecordStatement(ctx, ses, proc, cw, time.Now(), "execute stmt1", constant.ExternSql, true)
	require.NoError(t, err)
	require.Equal(t, "Execute", ses.GetStmtType())
	require.Equal(t, tree.QueryTypeOth, ses.GetQueryType())

	atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, 0)
	insertIgnore := &tree.Insert{Ignore: true}
	refreshProcessStmtProfileForPreparedStmt(proc, insertIgnore)

	stmtType, queryType, ignore := proc.GetStmtProfile().GetStatementRuntimeProfile()
	require.Equal(t, "Insert", stmtType)
	require.Equal(t, tree.QueryTypeDML, queryType)
	require.True(t, ignore)

	refreshProcessStmtProfileForPreparedStmt(proc, &tree.Update{Ignore: true})
	stmtType, queryType, ignore = proc.GetStmtProfile().GetStatementRuntimeProfile()
	require.Equal(t, "Update", stmtType)
	require.Equal(t, tree.QueryTypeDML, queryType)
	require.True(t, ignore)

	refreshProcessStmtProfileForPreparedStmt(proc, &tree.Insert{})
	_, _, ignore = proc.GetStmtProfile().GetStatementRuntimeProfile()
	require.False(t, ignore)

	refreshProcessStmtProfileForPreparedStmt(proc, nil)
	// nil statement should be a no-op; previous runtime profile remains.
	_, _, ignore = proc.GetStmtProfile().GetStatementRuntimeProfile()
	require.False(t, ignore)
}

func TestTxnComputationWrapperCompileRefreshesProfileForBinaryExecute(t *testing.T) {
	ctx := context.Background()
	ctx = statistic.ContextWithStatsInfo(ctx, statistic.NewStatsInfo())
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	proc := ses.GetProc()
	require.NotNil(t, proc)
	proc.Base.SessionInfo.StorageEngine = &disttae.Engine{}

	stmtName := getPrepareStmtName(1)
	prepareString := tree.NewPrepareString(tree.Identifier(stmtName), "select 1")
	stmts, err := mysql.Parse(ctx, prepareString.Sql, 1)
	require.NoError(t, err)
	preparePlan, err := buildPlan(ctx, nil, plan.NewEmptyCompilerContext(newPlanTestProcess(t)), prepareString)
	require.NoError(t, err)

	prepareStmt := &PrepareStmt{
		Name:                stmtName,
		Sql:                 prepareString.Sql,
		PreparePlan:         preparePlan,
		PrepareStmt:         stmts[0],
		compiles:            preparedCompiles{first: compile.NewCompile("", "", prepareString.Sql, "", "", nil, proc, stmts[0], false, nil, time.Now())},
		getFromSendLongData: make(map[int]struct{}),
	}
	defer prepareStmt.Close()
	require.NoError(t, ses.SetPrepareStmt(ctx, stmtName, prepareStmt))

	cw := InitTxnComputationWrapper(ses, stmts[0], proc)
	cw.plan = preparePlan.GetDcl().GetPrepare().Plan
	execCtx := &ExecCtx{
		reqCtx: ctx,
		input: &UserInput{
			stmtName:            stmtName,
			isBinaryProtExecute: true,
		},
	}

	atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, 0)
	ret, err := cw.Compile(execCtx, nil)
	require.NoError(t, err)
	require.NotNil(t, ret)
	stmtType, queryType, ignore := proc.GetStmtProfile().GetStatementRuntimeProfile()
	require.Equal(t, "Select", stmtType)
	require.Equal(t, tree.QueryTypeDQL, queryType)
	require.False(t, ignore)
}

func Test_mce(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
	convey.Convey("boot mce succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx, rsStubs := mockRecordStatement(ctx)
		defer rsStubs.Reset()

		srStub := gostub.Stub(&parsers.HandleSqlForRecord, func(sql string) []string {
			return []string{sql}
		})
		defer srStub.Reset()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), txnOperator).Do(
			func(stmtCtx context.Context, _ string, _ txnclient.TxnOperator) {
				accountID, err := defines.GetAccountId(stmtCtx)
				require.NoError(t, err)
				require.Equal(t, uint32(sysAccountID), accountID)
				require.NotNil(t, stmtCtx.Done())
				require.NoError(t, stmtCtx.Err())
			}).Return(nil, nil).MinTimes(1)

		txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().GetWorkspace().Return(newTestWorkspace()).AnyTimes()
		txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()

		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

		tConn := &testConn{}
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, eng, txnClient, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		setSessionAlloc("", NewLeakCheckAllocator())
		ioses, err := NewIOSession(tConn, pu, "")
		convey.So(err, convey.ShouldBeNil)
		use_t := mock_frontend.NewMockComputationWrapper(ctrl)
		use_t.EXPECT().GetUUID().Return(make([]byte, 16)).AnyTimes()
		use_t.EXPECT().Clear().AnyTimes()
		stmts, err := parsers.Parse(ctx, dialect.MYSQL, "use T", 1)
		if err != nil {
			t.Error(err)
		}
		use_t.EXPECT().GetAst().Return(stmts[0]).AnyTimes()
		use_t.EXPECT().RecordExecPlan(ctx, nil).Return(nil).AnyTimes()
		use_t.EXPECT().Plan().Return(&plan.Plan{}).AnyTimes()
		use_t.EXPECT().Free().AnyTimes()

		runner := mock_frontend.NewMockComputationRunner(ctrl)
		runner.EXPECT().Run(gomock.Any()).Return(nil, nil).AnyTimes()

		create_1 := mock_frontend.NewMockComputationWrapper(ctrl)
		stmts, err = parsers.Parse(ctx, dialect.MYSQL, "create table A(a varchar(100),b int,c float)", 1)
		if err != nil {
			t.Error(err)
		}
		create_1.EXPECT().GetAst().Return(stmts[0]).AnyTimes()
		create_1.EXPECT().GetUUID().Return(make([]byte, 16)).AnyTimes()
		create_1.EXPECT().Compile(gomock.Any(), gomock.Any()).Return(runner, nil).AnyTimes()
		create_1.EXPECT().Run(gomock.Any()).Return(nil, nil).AnyTimes()
		create_1.EXPECT().GetLoadTag().Return(false).AnyTimes()
		create_1.EXPECT().RecordExecPlan(ctx, nil).Return(nil).AnyTimes()
		create_1.EXPECT().Clear().AnyTimes()
		create_1.EXPECT().Free().AnyTimes()
		create_1.EXPECT().Plan().Return(&plan.Plan{}).AnyTimes()

		select_1 := mock_frontend.NewMockComputationWrapper(ctrl)
		stmts, err = parsers.Parse(ctx, dialect.MYSQL, "select a,b,c from A", 1)
		if err != nil {
			t.Error(err)
		}
		select_1.EXPECT().GetAst().Return(stmts[0]).AnyTimes()
		select_1.EXPECT().GetUUID().Return(make([]byte, 16)).AnyTimes()
		select_1.EXPECT().Compile(gomock.Any(), gomock.Any()).Return(runner, nil).AnyTimes()
		select_1.EXPECT().Run(gomock.Any()).Return(nil, nil).AnyTimes()
		select_1.EXPECT().GetLoadTag().Return(false).AnyTimes()
		select_1.EXPECT().RecordExecPlan(ctx, nil).Return(nil).AnyTimes()
		select_1.EXPECT().Clear().AnyTimes()
		select_1.EXPECT().Free().AnyTimes()
		select_1.EXPECT().Plan().Return(&plan.Plan{}).AnyTimes()

		cola := &MysqlColumn{}
		cola.SetName("a")
		cola.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
		colb := &MysqlColumn{}
		colb.SetName("b")
		colb.SetColumnType(defines.MYSQL_TYPE_LONG)
		colc := &MysqlColumn{}
		colc.SetName("c")
		colc.SetColumnType(defines.MYSQL_TYPE_FLOAT)
		cols := []interface{}{
			cola,
			colb,
			colc,
		}
		select_1.EXPECT().GetColumns(gomock.Any()).Return(cols, nil).AnyTimes()

		cws := []ComputationWrapper{
			//use_t,
			create_1,
			select_1,
		}

		var self_handle_sql = []string{
			"SELECT DATABASE()",
			"SELECT @@max_allowed_packet",
			"SELECT @@version_comment",
			"SELECT @@tx_isolation",
			"set @@tx_isolation=`READ-COMMITTED`",
			//TODO:fix it after parser is ready
			//"set a = b",
			//"drop database T",
		}

		sql1Col := &MysqlColumn{}
		sql1Col.SetName("DATABASE()")
		sql1Col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

		sql2Col := &MysqlColumn{}
		sql2Col.SetName("@@max_allowed_packet")
		sql2Col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

		sql3Col := &MysqlColumn{}
		sql3Col.SetName("@@version_comment")
		sql3Col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

		sql4Col := &MysqlColumn{}
		sql4Col.SetName("@@tx_isolation")
		sql4Col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

		var self_handle_sql_columns = [][]interface{}{
			{
				sql1Col,
			},
			{
				sql2Col,
			},
			{
				sql3Col,
			},
			{
				sql4Col,
			},
			{},
			{},
		}

		for i := 0; i < len(self_handle_sql); i++ {
			select_2 := mock_frontend.NewMockComputationWrapper(ctrl)
			stmts, err = parsers.Parse(ctx, dialect.MYSQL, self_handle_sql[i], 1)
			convey.So(err, convey.ShouldBeNil)
			select_2.EXPECT().GetAst().Return(stmts[0]).AnyTimes()
			select_2.EXPECT().GetUUID().Return(make([]byte, 16)).AnyTimes()
			select_2.EXPECT().Compile(gomock.Any(), gomock.Any()).Return(runner, nil).AnyTimes()
			select_2.EXPECT().Run(gomock.Any()).Return(nil, nil).AnyTimes()
			select_2.EXPECT().GetLoadTag().Return(false).AnyTimes()
			select_2.EXPECT().GetColumns(gomock.Any()).Return(self_handle_sql_columns[i], nil).AnyTimes()
			select_2.EXPECT().RecordExecPlan(ctx, nil).Return(nil).AnyTimes()
			select_2.EXPECT().RecordCompoundStmt(ctx, statistic.StatsArray{}).Return(nil).AnyTimes()
			select_2.EXPECT().Clear().AnyTimes()
			select_2.EXPECT().Free().AnyTimes()
			select_2.EXPECT().Plan().Return(&plan.Plan{}).AnyTimes()
			cws = append(cws, select_2)
		}

		stubs := gostub.Stub(&GetComputationWrapper, func(
			execCtx *ExecCtx,
			db string,
			user string,
			eng engine.Engine,
			proc *process.Process,
			ses *Session,
		) ([]ComputationWrapper, error) {
			if strings.HasPrefix(strings.ToLower(execCtx.input.getSql()), "use ") {
				return []ComputationWrapper{use_t}, nil
			}
			// Execution now stages one original raw statement at a time.
			fixtureSQL := append([]string{"create table A(a varchar(100),b int,c float)", "select a,b,c from A"}, self_handle_sql...)
			normalize := func(s string) string { return strings.Trim(strings.ToLower(s), "; \t\r\n") }
			for i, sql := range fixtureSQL {
				if normalize(execCtx.input.getSql()) == normalize(sql) {
					return []ComputationWrapper{cws[i]}, nil
				}
			}
			return nil, fmt.Errorf("unexpected fixture statement: %s", execCtx.input.getSql())
		})
		defer stubs.Reset()

		pu, err = getParameterUnit("test/system_vars_config.toml", eng, txnClient)
		convey.So(err, convey.ShouldBeNil)
		setPu("", pu)
		pu.SV.SkipCheckPrivilege = true

		proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)
		ses := NewSession(ctx, "", proto, nil)
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		})
		ses.ruleCache = map[string]string{}
		seedRewriteRuleCacheProofForTest(ses)
		proto.SetSession(ses)

		sysVarStubs := gostub.StubFunc(&ExeSqlInBgSes, nil, nil)
		defer sysVarStubs.Reset()
		_ = ses.InitSystemVariables(ctx, nil)

		ctx = context.WithValue(ctx, config.ParameterUnitKey, pu)

		// A mock autoincrcache manager.
		query := "create table A(a varchar(100),b int,c float);select a,b,c from A;" +
			strings.Join(self_handle_sql, ";")
		req := &Request{
			cmd:  COM_QUERY,
			data: []byte(query),
		}

		ec := newTestExecCtx(ctx, ctrl)

		resp, err := ExecRequest(ses, ec, req)
		convey.So(err, convey.ShouldBeNil)
		convey.So(resp, convey.ShouldBeNil)

		req = &Request{
			cmd:  COM_INIT_DB,
			data: []byte("test anywhere"),
		}

		_, err = ExecRequest(ses, ec, req)
		convey.So(err, convey.ShouldBeNil)

		req = &Request{
			cmd:  COM_PING,
			data: []byte("test anywhere"),
		}

		resp, err = ExecRequest(ses, ec, req)
		convey.So(err, convey.ShouldBeNil)
		convey.So(resp.category, convey.ShouldEqual, OkResponse)

		req = &Request{
			cmd:  COM_QUIT,
			data: []byte("test anywhere"),
		}

		resp, err = ExecRequest(ses, ec, req)
		convey.So(err, convey.ShouldBeError)
		convey.So(resp, convey.ShouldBeNil)

	})
}

func Test_mce_selfhandle(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	convey.Convey("handleChangeDB", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()
		cnt := 0
		mockDbMeta := mock_frontend.NewMockDatabase(ctrl)
		mockDbMeta.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx2 context.Context, db string, dump interface{}) (engine.Database, error) {
				cnt++
				if cnt == 1 {
					return mockDbMeta, nil
				}
				return nil, moerr.NewInternalError(ctx2, "fake error")
			},
		).AnyTimes()

		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		txnOperator.EXPECT().Commit(ctx).Return(nil).AnyTimes()
		txnOperator.EXPECT().Rollback(ctx).Return(nil).AnyTimes()
		txnOperator.EXPECT().GetWorkspace().Return(newTestWorkspace()).AnyTimes()
		txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()

		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, eng, txnClient, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.So(err, convey.ShouldBeNil)
		pu, err = getParameterUnit("test/system_vars_config.toml", eng, txnClient)
		if err != nil {
			t.Error(err)
		}
		setPu("", pu)

		proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)

		ses := NewSession(ctx, "", proto, nil)
		ec := newTestExecCtx(ctx, ctrl)

		err = handleChangeDB(ses, ec, "T")
		convey.So(err, convey.ShouldBeNil)
		convey.So(ses.GetDatabaseName(), convey.ShouldEqual, "T")

		err = handleChangeDB(ses, ec, "T")
		convey.So(err, convey.ShouldBeError)
	})

	convey.Convey("handleSelectDatabase/handleMaxAllowedPacket/handleVersionComment/handleCmdFieldList/handleSetVar", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx, rsStubs := mockRecordStatement(ctx)
		defer rsStubs.Reset()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Database(ctx, gomock.Any(), nil).Return(nil, nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second * 10}).AnyTimes()

		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().GetWorkspace().Return(newTestWorkspace()).AnyTimes()
		txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()

		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, eng, txnClient, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.So(err, convey.ShouldBeNil)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)

		ses := NewSession(ctx, "", proto, nil)
		ses.mrs = &MysqlResultSet{}
		proto.SetSession(ses)

		ses.mrs = &MysqlResultSet{}
		queryData := []byte("A")
		queryData = append(queryData, 0)
		query := string(queryData)
		cflStmt, err := parseCmdFieldList(ctx, makeCmdFieldListSql(query))
		convey.So(err, convey.ShouldBeNil)
		ec := newTestExecCtx(ctx, ctrl)

		err = handleCmdFieldList(ses, ec, cflStmt)
		convey.So(err, convey.ShouldBeError)

		ses.SetMysqlResultSet(&MysqlResultSet{})
		ses.SetDatabaseName("T")

		ses.SetTenantInfo(&TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		})
		sysVarStubs := gostub.StubFunc(&ExeSqlInBgSes, nil, nil)
		defer sysVarStubs.Reset()
		_ = ses.InitSystemVariables(ctx, nil)

		err = handleCmdFieldList(ses, ec, cflStmt)
		convey.So(err, convey.ShouldBeNil)

		err = handleCmdFieldList(ses, ec, cflStmt)
		convey.So(err, convey.ShouldBeNil)

		set := "set @@tx_isolation=`READ-COMMITTED`"
		setVar, err := parsers.ParseOne(ctx, dialect.MYSQL, set, 1)
		convey.So(err, convey.ShouldBeNil)

		err = handleSetVar(ses, ec, setVar.(*tree.SetVar), "")
		convey.So(err, convey.ShouldBeNil)

		req := &Request{
			cmd:  COM_FIELD_LIST,
			data: []byte{'A', 0},
		}

		resp, err := ExecRequest(ses, ec, req)
		convey.So(err, convey.ShouldBeNil)
		convey.So(resp, convey.ShouldBeNil)
		setRowCount(ses, ses.GetProc(), 7)

		resp, err = ExecRequest(ses, ec, req)
		convey.So(err, convey.ShouldBeNil)
		convey.So(resp, convey.ShouldBeNil)
		convey.So(ses.GetLastAffectedRows(), convey.ShouldEqual, int64(-1))
		convey.So(ses.GetProc().GetAffectedRows(), convey.ShouldEqual, int64(-1))
	})
}

func Test_getDataFromPipeline(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("getDataFromPipeline", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		mp := mpool.MustNewZeroNoFixed()
		defer mpool.DeleteMPool(mp)

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Database(ctx, gomock.Any(), nil).Return(nil, nil).AnyTimes()
		txnClient := mock_frontend.NewMockTxnClient(ctrl)

		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, eng, txnClient, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.So(err, convey.ShouldBeNil)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)

		ses := NewSession(ctx, "", proto, nil)
		ses.mrs = &MysqlResultSet{}
		proto.ses = ses

		genBatch := func() *batch.Batch {
			return allocTestBatch(
				mp,
				[]string{
					"a", "b", "c", "d", "e", "f",
					"g", "h", "i", "j", "k", "l",
					"m", "n",
				},
				[]types.Type{
					types.T_int8.ToType(),
					types.T_uint8.ToType(),
					types.T_int16.ToType(),
					types.T_uint16.ToType(),
					types.T_int32.ToType(),
					types.T_uint32.ToType(),
					types.T_int64.ToType(),
					types.T_uint64.ToType(),
					types.T_float32.ToType(),
					types.T_float64.ToType(),
					types.T_char.ToType(),
					types.T_varchar.ToType(),
					types.T_date.ToType(),
					types.T_time.ToType(),
					types.T_datetime.ToType(),
					types.T_json.ToType(),
				},
				3)
		}

		batchCase1 := genBatch()
		defer batchCase1.Clean(mp)
		ec := newTestExecCtx(ctx, ctrl)
		ec.ses = ses

		err = getDataFromPipeline(ses, ec, batchCase1, nil)
		convey.So(err, convey.ShouldBeNil)

		batchCase2 := func() *batch.Batch {
			bat := genBatch()
			for i := 0; i < len(bat.Vecs); i++ {
				for j := 0; j < bat.Vecs[0].Length(); j++ {
					bat.Vecs[i].GetNulls().Add(uint64(j))
				}
			}
			return bat
		}()
		defer batchCase2.Clean(mp)

		err = getDataFromPipeline(ses, ec, batchCase2, nil)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("getDataFromPipeline fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		mp := mpool.MustNewZeroNoFixed()
		defer mpool.DeleteMPool(mp)

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		txnClient := mock_frontend.NewMockTxnClient(ctrl)

		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, eng, txnClient, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.So(err, convey.ShouldBeNil)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)

		ses := NewSession(ctx, "", proto, nil)
		ses.mrs = &MysqlResultSet{}
		proto.ses = ses
		ec := newTestExecCtx(ctx, ctrl)
		ec.ses = ses

		convey.So(getDataFromPipeline(ses, ec, nil, nil), convey.ShouldBeNil)

		genBatch := func() *batch.Batch {
			return allocTestBatch(
				mp,
				[]string{
					"a", "b", "c", "d", "e", "f",
					"g", "h", "i", "j", "k", "l",
					"m", "n",
				},
				[]types.Type{
					types.T_int8.ToType(),
					types.T_uint8.ToType(),
					types.T_int16.ToType(),
					types.T_uint16.ToType(),
					types.T_int32.ToType(),
					types.T_uint32.ToType(),
					types.T_int64.ToType(),
					types.T_uint64.ToType(),
					types.T_float32.ToType(),
					types.T_float64.ToType(),
					types.T_char.ToType(),
					types.T_varchar.ToType(),
					types.T_date.ToType(),
					types.T_time.ToType(),
					types.T_datetime.ToType(),
					types.T_json.ToType(),
				},
				3)
		}
		batchCase2 := func() *batch.Batch {
			bat := genBatch()

			for i := 0; i < len(bat.Vecs); i++ {
				for j := 0; j < 1; j++ {
					bat.Vecs[i].GetNulls().Add(uint64(j))
				}
			}
			return bat
		}()
		defer batchCase2.Clean(mp)

		err = getDataFromPipeline(ses, ec, batchCase2, nil)
		convey.So(err, convey.ShouldBeNil)

		batchCase2.Vecs = append(batchCase2.Vecs, vector.NewVec(types.T_any.ToType(), mp))
		err = getDataFromPipeline(ses, ec, batchCase2, nil)
		convey.So(err, convey.ShouldNotBeNil)

	})
}

func Test_typeconvert(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("convertEngineTypeToMysqlType", t, func() {
		input := []types.T{
			types.T_int8,
			types.T_uint8,
			types.T_int16,
			types.T_uint16,
			types.T_int32,
			types.T_uint32,
			types.T_int64,
			types.T_uint64,
			types.T_float32,
			types.T_float64,
			types.T_char,
			types.T_varchar,
			types.T_uuid,
			types.T_date,
			types.T_time,
			types.T_datetime,
			types.T_json,
			types.T_geometry,
			types.T_array_float32,
			types.T_array_float64,
			types.T_bit,
		}

		type kase struct {
			tp     defines.MysqlType
			signed bool
		}
		output := []kase{
			{tp: defines.MYSQL_TYPE_TINY, signed: true},
			{tp: defines.MYSQL_TYPE_TINY},
			{tp: defines.MYSQL_TYPE_SHORT, signed: true},
			{tp: defines.MYSQL_TYPE_SHORT},
			{tp: defines.MYSQL_TYPE_LONG, signed: true},
			{tp: defines.MYSQL_TYPE_LONG},
			{tp: defines.MYSQL_TYPE_LONGLONG, signed: true},
			{tp: defines.MYSQL_TYPE_LONGLONG},
			{tp: defines.MYSQL_TYPE_FLOAT, signed: true},
			{tp: defines.MYSQL_TYPE_DOUBLE, signed: true},
			{tp: defines.MYSQL_TYPE_STRING, signed: true},
			{tp: defines.MYSQL_TYPE_VAR_STRING, signed: true},
			{tp: defines.MYSQL_TYPE_VAR_STRING, signed: true},
			{tp: defines.MYSQL_TYPE_DATE, signed: true},
			{tp: defines.MYSQL_TYPE_TIME, signed: true},
			{tp: defines.MYSQL_TYPE_DATETIME, signed: true},
			{tp: defines.MYSQL_TYPE_JSON, signed: true},
			{tp: defines.MYSQL_TYPE_GEOMETRY, signed: true},
			{tp: defines.MYSQL_TYPE_VARCHAR, signed: true},
			{tp: defines.MYSQL_TYPE_VARCHAR, signed: true},
			{tp: defines.MYSQL_TYPE_BIT},
		}

		convey.So(len(input), convey.ShouldEqual, len(output))

		for i := 0; i < len(input); i++ {
			col := &MysqlColumn{}
			err := convertEngineTypeToMysqlType(ctx, input[i], col)
			convey.So(err, convey.ShouldBeNil)
			convey.So(col.columnType, convey.ShouldEqual, output[i].tp)
			convey.So(col.IsSigned() && output[i].signed ||
				!col.IsSigned() && !output[i].signed, convey.ShouldBeTrue)
		}
	})
}

func allocTestBatch(mp *mpool.MPool, attrName []string, tt []types.Type, batchSize int) *batch.Batch {
	batchData := batch.NewWithSize(len(attrName))

	//alloc space for vector
	for i := 0; i < len(attrName); i++ {
		vec := vector.NewVec(tt[i], mp)
		if err := vec.PreExtend(batchSize, mp); err != nil {
			panic(err)
		}
		vec.SetLength(batchSize)
		batchData.Vecs[i] = vec
	}

	batchData.SetRowCount(batchSize)
	return batchData
}

func Test_mysqlerror(t *testing.T) {
	convey.Convey("mysql error", t, func() {
		err := moerr.NewBadDB(context.TODO(), "T")
		convey.So(err.MySQLCode(), convey.ShouldEqual, moerr.ER_BAD_DB_ERROR)
	})
}

func Test_handleShowVariables(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), 0)
	convey.Convey("handleShowVariables succ", t, func() {
		setSessionAlloc("", NewLeakCheckAllocator())
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), nil).Return(nil, nil).AnyTimes()

		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()

		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, eng, txnClient, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.So(err, convey.ShouldBeNil)
		pu.StorageEngine = eng
		pu.TxnClient = txnClient
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)

		ses := NewSession(ctx, "", proto, nil)
		tenant := &TenantInfo{
			Tenant:   "sys",
			TenantID: 0,
			User:     DefaultTenantMoAdmin,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}
		ses.SetDatabaseName("t")

		sysVarStubs := gostub.StubFunc(&ExeSqlInBgSes, nil, nil)
		defer sysVarStubs.Reset()
		_ = ses.InitSystemVariables(ctx, nil)

		proto.SetSession(ses)
		ec := newTestExecCtx(ctx, ctrl)

		shv := &tree.ShowVariables{Global: false}
		convey.So(handleShowVariables(ses, ec, shv), convey.ShouldBeNil)

		// Ensure global shows global value even if session differs.
		ses.sesSysVars.Set("interactive_timeout", int64(30100))
		ses.gSysVars.Set("interactive_timeout", int64(86400))
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "show global variables like 'interactive_timeout'", 1)
		convey.So(err, convey.ShouldBeNil)
		showVars, ok := stmt.(*tree.ShowVariables)
		convey.So(ok, convey.ShouldBeTrue)
		ses.SetMysqlResultSet(&MysqlResultSet{})
		convey.So(handleShowVariables(ses, ec, showVars), convey.ShouldBeNil)
		mrs := ses.GetMysqlResultSet()
		found := false
		for _, row := range mrs.Data {
			if len(row) >= 2 && row[0] == "interactive_timeout" {
				convey.So(row[1], convey.ShouldEqual, int64(86400))
				found = true
				break
			}
		}
		convey.So(found, convey.ShouldBeTrue)
	})
}

func TestShowGlobalVariablesRefreshesGlobalSysVarCache(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newSes(nil, ctrl)
	ses.SetMysqlResultSet(&MysqlResultSet{})
	ses.gSysVars.Set("long_query_time", float64(10))
	require.NoError(t, ses.SetSessionSysVar(ctx, "interactive_timeout", int64(30100)))
	require.NoError(t, ses.SetSessionSysVar(ctx, "enable_remap_hint", "on"))
	require.True(t, ses.rewriteEnabled.Load())

	bh := &backgroundExecTest{}
	bh.init()
	sql := getSqlForGetSystemVariablesWithAccount(sysAccountID)
	bh.sql2result[sql] = newMrsForGlobalSystemVariables([][]interface{}{
		{"long_query_time", "1.1"},
	})

	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "show global variables like 'long_query_time'", 1)
	require.NoError(t, err)
	showVars, ok := stmt.(*tree.ShowVariables)
	require.True(t, ok)

	ec := newTestExecCtx(ctx, ctrl)
	require.NoError(t, doShowVariables(ses, ec, showVars))

	mrs := ses.GetMysqlResultSet()
	require.Equal(t, uint64(1), mrs.GetRowCount())
	row, err := mrs.GetRow(ctx, 0)
	require.NoError(t, err)
	require.Equal(t, "long_query_time", row[0])
	require.Equal(t, float64(1.1), row[1])
	require.Contains(t, bh.executedSQLs, sql)

	sessionTimeout, err := ses.GetSessionSysVar("interactive_timeout")
	require.NoError(t, err)
	require.Equal(t, int64(30100), sessionTimeout)
	enableRemapHint, err := ses.GetSessionSysVar("enable_remap_hint")
	require.NoError(t, err)
	require.Equal(t, int8(1), enableRemapHint)
	require.True(t, ses.rewriteEnabled.Load())
}

func TestShowGlobalVariablesReturnsRefreshError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newSes(nil, ctrl)
	ses.SetMysqlResultSet(&MysqlResultSet{})

	bh := &backgroundExecTest{}
	bh.init()
	sql := getSqlForGetSystemVariablesWithAccount(sysAccountID)
	bh.sql2err[sql] = moerr.NewInternalErrorNoCtx("refresh global sysvars failed")

	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "show global variables like 'long_query_time'", 1)
	require.NoError(t, err)
	showVars, ok := stmt.(*tree.ShowVariables)
	require.True(t, ok)

	err = doShowVariables(ses, newTestExecCtx(ctx, ctrl), showVars)
	require.Error(t, err)
	require.Contains(t, err.Error(), "refresh global sysvars failed")
	require.Contains(t, bh.executedSQLs, sql)
}

func newMrsForGlobalSystemVariables(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("variable_name")
	col1.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col1)

	col2 := &MysqlColumn{}
	col2.SetName("variable_value")
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col2)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func Test_GetColumns(t *testing.T) {
	convey.Convey("GetColumns succ", t, func() {
		//cw := &ComputationWrapperImpl{exec: &compile.Exec{}}
		//mysqlCols, err := cw.GetColumns()
		//convey.So(mysqlCols, convey.ShouldBeEmpty)
		//convey.So(err, convey.ShouldBeNil)
	})
}

func Test_GetComputationWrapper(t *testing.T) {
	convey.Convey("GetComputationWrapper succ", t, func() {
		db, sql, user := "T", "SHOW TABLES", "root"
		var eng engine.Engine
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())

		sysVars := make(map[string]interface{})
		for name, sysVar := range gSysVarsDefs {
			sysVars[name] = sysVar.Default
		}
		ses := &Session{planCache: newPlanCache(1),
			feSessionImpl: feSessionImpl{
				gSysVars: &SystemVariables{mp: sysVars},
			},
		}
		ctrl := gomock.NewController(t)
		ec := newTestExecCtx(context.Background(), ctrl)
		ec.ses = ses
		ec.input = &UserInput{sql: sql}

		cw, err := GetComputationWrapper(ec, db, user, eng, proc, ses)
		convey.So(cw, convey.ShouldNotBeEmpty)
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestGetComputationWrapperBypassesCacheForSetExpression(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	sysVars := make(map[string]interface{})
	for name, sysVar := range gSysVarsDefs {
		sysVars[name] = sysVar.Default
	}
	ses := &Session{
		planCache: newPlanCache(1),
		feSessionImpl: feSessionImpl{
			gSysVars: &SystemVariables{mp: sysVars},
		},
	}
	cachedStmt := &tree.Select{}
	inputStmt := &tree.Select{}
	input := &UserInput{
		stmt:            inputStmt,
		isInternalInput: true,
		isSetExpression: true,
	}
	input.genHash()
	ses.cachePlan(input.getHash(), []tree.Statement{cachedStmt}, []*plan0.Plan{{}})

	ctrl := gomock.NewController(t)
	execCtx := newTestExecCtx(context.Background(), ctrl)
	execCtx.ses = ses
	execCtx.input = input

	cws, err := GetComputationWrapper(execCtx, "", "root", nil, proc, ses)
	require.NoError(t, err)
	require.Len(t, cws, 1)
	require.Same(t, inputStmt, cws[0].GetAst())
	require.Nil(t, cws[0].Plan())
	require.True(t, ses.isCached(input.getHash()), "bypass must not disturb unrelated cache state")
}

func TestGetComputationWrapperKeepsSchedulingSQLPerStatement(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	execCtx.input = &UserInput{sql: "select /*+ SET_VAR(query_max_workers=1) */ 1;; " +
		"select /*+ SET_VAR(query_pool_strict=on) */ 2"}

	cws, err := GetComputationWrapper(execCtx, "", "root", nil, proc, ses)
	require.NoError(t, err)
	require.Len(t, cws, 2)
	defer func() {
		for _, cw := range cws {
			cw.Free()
		}
	}()

	first := cws[0].(interface{ SchedulingSQL() string }).SchedulingSQL()
	second := cws[1].(interface{ SchedulingSQL() string }).SchedulingSQL()
	require.Contains(t, first, "query_max_workers=1")
	require.NotContains(t, first, "query_pool_strict")
	require.Contains(t, second, "query_pool_strict=on")
	require.NotContains(t, second, "query_max_workers")
	require.Equal(t, []string{constant.ExternSql, constant.ExternSql}, execCtx.input.sqlSourceType)
	execCtx.input.isInternalInput = true
	internalWrappers, err := GetComputationWrapper(execCtx, "", "root", nil, proc, ses)
	require.NoError(t, err)
	for _, cw := range internalWrappers {
		cw.Free()
	}
	require.Equal(t, []string{constant.InternalSql, constant.InternalSql}, execCtx.input.sqlSourceType)
}

func TestGetComputationWrapperKeepsExecutableCommentStatementWhole(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	for _, tt := range []struct{ sql, record string }{
		{"/*!40101 use mysql_ddl_test_db_3; */", "/*!40101 use mysql_ddl_test_db_3;*/"},
		{"/*! SELECT t.begin, t.rank FROM t; */", "/*! SELECT t.begin, t.rank FROM t;*/"},
		{"/*! SELECT t.`begin`, t.rank FROM t; */", "/*! SELECT t.`begin`, t.rank FROM t;*/"},
		{"SELECT t./*! begin, t.rank FROM t; */", "SELECT t./*! begin, t.rank FROM t;*/"},
	} {
		t.Run(tt.sql, func(t *testing.T) {
			execCtx := newTestExecCtx(ctx, ctrl)
			execCtx.ses = ses
			execCtx.input = &UserInput{sql: tt.sql}

			cws, err := GetComputationWrapper(execCtx, "", "root", nil, proc, ses)
			require.NoError(t, err)
			defer func() {
				for _, cw := range cws {
					cw.Free()
				}
			}()
			require.Len(t, cws, 1)
			require.Equal(t, tt.sql, cws[0].(interface{ SchedulingSQL() string }).SchedulingSQL())
			require.Equal(t, []string{constant.ExternSql}, execCtx.input.sqlSourceType)
			records, err := sqlForRecordByStatement(ctx, tt.sql)
			require.NoError(t, err)
			require.Equal(t, []string{tt.record}, records)
		})
	}
	for _, cached := range []bool{false, true} {
		t.Run(fmt.Sprintf("multiple statements cached=%t", cached), func(t *testing.T) {
			ses := newTestSession(t, gomock.NewController(t))
			defer ses.Close()
			input := &UserInput{sql: "/*!50000 select 1; /* save_result */ select 2 */; select 3"}
			input.genHash()
			if cached {
				ses.planCache = newPlanCache(1)
				stmts, err := parsers.Parse(ctx, dialect.MYSQL, input.sql, 1)
				require.NoError(t, err)
				ses.planCache.cache(input.getHash(), stmts, []*plan.Plan{{}, {}, {}})
				t.Cleanup(ses.planCache.clean)
			}
			execCtx := newTestExecCtx(ctx, gomock.NewController(t))
			execCtx.ses, execCtx.input = ses, input
			cws, err := GetComputationWrapper(execCtx, "", "root", nil, proc, ses)
			require.NoError(t, err)
			defer func() {
				for _, cw := range cws {
					cw.Free()
				}
			}()
			require.Len(t, cws, 3)
			require.Equal(t, []string{constant.ExternSql, constant.CloudUserSql, constant.ExternSql}, input.sqlSourceType)
			records, err := sqlForRecordByStatement(ctx, input.sql)
			require.NoError(t, err)
			require.Len(t, records, len(cws))
			actualRecords, err := input.sqlForRecord(ctx, sessionSQLModeForParser(ses), len(cws))
			require.NoError(t, err)
			require.Equal(t, records, actualRecords)
			for i, cw := range cws {
				text := cw.(interface{ SchedulingSQL() string }).SchedulingSQL()
				stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, text, 1)
				require.NoError(t, err, text)
				stmt.Free()
				stmt, err = parsers.ParseOne(ctx, dialect.MYSQL, records[i], 1)
				require.NoError(t, err, records[i])
				stmt.Free()
			}
		})
	}
}

func TestGetComputationWrapperKeepsRemapPerStatement(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	require.NoError(t, ses.SetSessionSysVar(ctx, "enable_remap_hint", int64(1)))
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())

	tests := []struct {
		name string
		sql  string
		want []map[string]string
	}{
		{
			name: "later statement only",
			sql:  `select 1; /*+ {"remapdb":{"src":"second_db"}} */ analyze table src.t(id)`,
			want: []map[string]string{nil, {"src": "second_db"}},
		},
		{
			name: "distinct consecutive overrides",
			sql: `/*+ {"remapdb":{"src":"first_db"}} */ select * from src.t; ` +
				`/*+ {"remapdb":{"src":"second_db"}} */ analyze table src.t(id)`,
			want: []map[string]string{{"src": "first_db"}, {"src": "second_db"}},
		},
		{
			name: "session policy restored after inline override",
			sql: `/*+ {"remapdb":{"src":"session_db"}} */ select * from src.t; ` +
				`/*+ {"remapdb":{"src":"inline_db"}} */ analyze table src.t(id); ` +
				`/*+ {"remapdb":{"src":"session_db"}} */ select * from src.t`,
			want: []map[string]string{{"src": "session_db"}, {"src": "inline_db"}, {"src": "session_db"}},
		},
	}

	type remapCarrier interface {
		GetRemapDb() map[string]string
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			execCtx := newTestExecCtx(ctx, ctrl)
			execCtx.ses = ses
			execCtx.input = &UserInput{sql: tt.sql}
			cws, err := GetComputationWrapper(execCtx, "src", "root", nil, proc, ses)
			require.NoError(t, err)
			require.Len(t, cws, len(tt.want))
			defer func() {
				for _, cw := range cws {
					cw.Free()
				}
			}()
			for i, cw := range cws {
				carrier, ok := cw.(remapCarrier)
				require.True(t, ok, "wrapper %d does not carry statement remap", i)
				require.Equal(t, tt.want[i], carrier.GetRemapDb(), "wrapper %d", i)
				if dst := tt.want[i]["src"]; dst != "" {
					formatted := tree.String(cw.GetAst(), dialect.MYSQL)
					require.Contains(t, formatted, dst+".t", "wrapper %d AST", i)
					require.NotContains(t, formatted, "src.t", "wrapper %d AST", i)
				}
			}
		})
	}
}

func TestGetComputationWrapperUsesRequestRewriteSnapshot(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.rewriteEnabled.Store(false)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())

	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	execCtx.input = &UserInput{
		sql: `/*+ {"rewrites":{"src.t":["select * from src.t where keep = 1"]},` +
			`"remapdb":{"src":"dst"}} */ select * from src.t`,
		rewritePolicy:             &rewritePolicySnapshot{enabled: true},
		rewritePolicyMaterialized: true,
	}
	cws, err := GetComputationWrapper(execCtx, "src", "root", nil, proc, ses)
	require.NoError(t, err)
	require.Len(t, cws, 1)
	defer cws[0].Free()

	carrier, ok := cws[0].(interface{ GetRemapDb() map[string]string })
	require.True(t, ok)
	require.Equal(t, map[string]string{"src": "dst"}, carrier.GetRemapDb())
	require.Contains(t, tree.String(cws[0].GetAst(), dialect.MYSQL), "dst.t")
	selectStmt, ok := cws[0].GetAst().(*tree.Select)
	require.True(t, ok)
	require.NotNil(t, selectStmt.RewriteOption)
	// Remap rewrites the outer table to dst.t, so the rewrite key must follow
	// or the planner misses the role rule (issue #29161).
	require.Len(t, selectStmt.RewriteOption.Rewrites["dst.t"], 1)
	require.NotContains(t, selectStmt.RewriteOption.Rewrites, "src.t")
}

func TestExecRequestStmtPreparePreservesMandatoryRewritePolicy(t *testing.T) {
	const inlineSQL = `/*+ {"rewrites":{"db.t":"select * from db.t where inline_visible = 1"}} */ ` +
		"select * from db.t"
	roleRules := map[string]string{"db.t": "select * from db.t where role_visible = 1"}
	sessionRules := `{"rewrites":{"db.t":"select * from db.t where session_visible = 1"}}`
	tests := []struct {
		name              string
		sessionEnabled    bool
		roleRules         map[string]string
		sessionRules      string
		sql               string
		wantPredicates    []string
		wantPolicyEnabled bool
	}{
		{
			name:              "mandatory only with switch off",
			sessionEnabled:    false,
			roleRules:         roleRules,
			sql:               "select * from db.t",
			wantPredicates:    []string{"role_visible = 1"},
			wantPolicyEnabled: true,
		},
		{
			name:              "role session and inline with switch on",
			sessionEnabled:    true,
			roleRules:         roleRules,
			sessionRules:      sessionRules,
			sql:               inlineSQL,
			wantPredicates:    []string{"role_visible = 1", "session_visible = 1", "inline_visible = 1"},
			wantPolicyEnabled: true,
		},
		{
			name:              "role session and inline with switch off",
			sessionEnabled:    false,
			roleRules:         roleRules,
			sessionRules:      sessionRules,
			sql:               inlineSQL,
			wantPredicates:    []string{"role_visible = 1"},
			wantPolicyEnabled: true,
		},
		{
			name:              "no role with switch off",
			sessionEnabled:    false,
			roleRules:         map[string]string{},
			sessionRules:      sessionRules,
			sql:               inlineSQL,
			wantPredicates:    nil,
			wantPolicyEnabled: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(context.Background(), sysAccountID)
			ctrl := gomock.NewController(t)
			ses := newTestSession(t, ctrl)
			defer ses.Close()
			ses.txnHandler = &TxnHandler{}
			ses.rewriteEnabled.Store(tt.sessionEnabled)
			ses.ruleCache = maps.Clone(tt.roleRules)
			if tt.sessionRules != "" {
				require.NoError(t, ses.SetSessionSysVar(ctx, "remap_rewrites", tt.sessionRules))
			}

			var observedInput *UserInput
			var observedRewriteSQL []string
			originalGetComputationWrapper := GetComputationWrapper
			stubs := gostub.Stub(&GetComputationWrapper, func(execCtx *ExecCtx, _ string, _ string,
				eng engine.Engine, proc *process.Process, session *Session) ([]ComputationWrapper, error) {
				observedInput = execCtx.input
				cws, err := originalGetComputationWrapper(execCtx, "db", "root", eng, proc, session)
				if err != nil {
					return nil, err
				}
				defer func() {
					for _, cw := range cws {
						cw.Free()
					}
				}()
				require.Len(t, cws, 1)
				prepare, ok := cws[0].GetAst().(*tree.PrepareStmt)
				require.True(t, ok, "native prepare must reach the binary prepare consumer")
				selectStmt, ok := prepare.Stmt.(*tree.Select)
				require.True(t, ok, "native prepare must preserve a typed SELECT")
				if selectStmt.RewriteOption != nil {
					for _, rewrite := range selectStmt.RewriteOption.Rewrites["db.t"] {
						require.NotNil(t, rewrite)
						rewrittenSelect, ok := rewrite.Stmt.(*tree.Select)
						require.True(t, ok, "each rewrite layer must remain a typed SELECT")
						observedRewriteSQL = append(observedRewriteSQL, tree.String(rewrittenSelect, dialect.MYSQL))
					}
				}
				return nil, errors.New("stop after checking native prepare AST")
			})
			defer stubs.Reset()

			execCtx := newTestExecCtx(ctx, ctrl)
			execCtx.ses = ses
			resp, err := ExecRequest(ses, execCtx, &Request{
				cmd:  COM_STMT_PREPARE,
				data: []byte(tt.sql + " /* cloud_nonuser */"),
			})
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.Equal(t, ErrorResponse, resp.category)
			require.NotNil(t, observedInput)
			require.Equal(t, []string{constant.CloudNoUserSql}, observedInput.sqlSourceType)
			require.NotNil(t, observedInput.rewritePolicy)
			require.True(t, observedInput.rewritePolicyMaterialized)
			require.Equal(t, tt.wantPolicyEnabled, observedInput.rewritePolicy.enabled)
			require.Equal(t, tt.sessionEnabled, observedInput.rewritePolicy.sessionEnabled)
			require.Equal(t, tt.roleRules, observedInput.rewritePolicy.roleRules)
			require.Len(t, observedRewriteSQL, len(tt.wantPredicates),
				"materialized rewrite layers must reach the native prepare AST exactly once")
			for i, predicate := range tt.wantPredicates {
				require.Contains(t, observedRewriteSQL[i], predicate, "rewrite layer %d", i)
			}
		})
	}
}

func TestExecRequestStmtPrepareFailsClosedOnInvalidMandatoryRuleWhenDisabled(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.txnHandler = &TxnHandler{}
	ses.rewriteEnabled.Store(false)
	ses.ruleCache = map[string]string{
		"db.t": "select * from db.t where",
	}

	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	resp, err := ExecRequest(ses, execCtx, &Request{
		cmd:  COM_STMT_PREPARE,
		data: []byte("select * from db.t"),
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, ErrorResponse, resp.category)
	prepared, getErr := ses.GetPrepareStmt(ctx, getPrepareStmtName(ses.GetLastStmtId()))
	require.Error(t, getErr, "a rejected mandatory rewrite must not publish a prepared statement")
	require.Nil(t, prepared)
}

func TestGetComputationWrapperRestoresStatementRemapOnPlanCacheHit(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.planCache = newPlanCache(1)
	require.NoError(t, ses.SetSessionSysVar(ctx, "enable_remap_hint", int64(1)))
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	sql := `/*+ {"remapdb":{"src":"first_db"}} */ select * from src.t; ` +
		`/*+ {"remapdb":{"src":"second_db"}} */ /* cloud_nonuser */ select * from src.t`
	input := &UserInput{sql: sql}
	input.genHash()
	stmts, err := parsers.Parse(ctx, dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	ses.planCache.cache(input.getHash(), stmts, []*plan.Plan{{}, {}})
	t.Cleanup(ses.planCache.clean)

	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	execCtx.input = input
	cws, err := GetComputationWrapper(execCtx, "src", "root", nil, proc, ses)
	require.NoError(t, err)
	require.Len(t, cws, 2)
	require.Equal(t, []string{constant.ExternSql, constant.CloudNoUserSql}, input.sqlSourceType)
	type remapCarrier interface {
		GetRemapDb() map[string]string
	}
	for i, want := range []string{"first_db", "second_db"} {
		carrier, ok := cws[i].(remapCarrier)
		require.True(t, ok)
		require.Equal(t, want, carrier.GetRemapDb()["src"], "wrapper %d", i)
	}
	input.isInternalInput = true
	internalWrappers, err := GetComputationWrapper(execCtx, "src", "root", nil, proc, ses)
	require.NoError(t, err)
	for _, cw := range internalWrappers {
		cw.Free()
	}
	require.Equal(t, []string{constant.InternalSql, constant.InternalSql}, input.sqlSourceType)
}

func TestRebuildStaleCachedStatementsTransfersOwnership(t *testing.T) {
	for _, testCase := range []struct {
		name             string
		cachedSQL        string
		rebuildSQL       string
		wantRebuildError bool
	}{
		{name: "single statement", cachedSQL: "select 1"},
		{name: "multiple statements", cachedSQL: "select 1; select 2"},
		{
			name:             "reparse error",
			cachedSQL:        "select 1",
			rebuildSQL:       "select from",
			wantRebuildError: true,
		},
		{
			name:             "statement count mismatch",
			cachedSQL:        "select 1",
			rebuildSQL:       "select 1; select 2",
			wantRebuildError: true,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := context.Background()
			ctrl := gomock.NewController(t)
			ses := newTestSession(t, ctrl)
			ses.planCache = newPlanCache(2)
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			input := &UserInput{sql: testCase.cachedSQL}
			input.genHash()

			parsed, err := parsers.Parse(ctx, dialect.MYSQL, testCase.cachedSQL, 1)
			require.NoError(t, err)
			cachedStmts := make([]tree.Statement, len(parsed))
			cachedPlans := make([]*plan.Plan, len(parsed))
			tracked := make([]*trackedStatement, len(parsed))
			for i := range parsed {
				parsed[i].Free()
				tracked[i] = &trackedStatement{}
				cachedStmts[i] = tracked[i]
				cachedPlans[i] = &plan.Plan{}
			}
			ses.cachePlan(input.getHash(), cachedStmts, cachedPlans)
			t.Cleanup(ses.planCache.clean)

			execCtx := newTestExecCtx(ctx, ctrl)
			execCtx.ses = ses
			execCtx.input = input
			cws, err := GetComputationWrapper(execCtx, "", "root", nil, proc, ses)
			require.NoError(t, err)
			require.Len(t, cws, len(tracked))
			t.Cleanup(func() {
				for _, cw := range cws {
					cw.Free()
				}
			})
			execCtx.cws = cws
			cacheBorrowed := make([]bool, len(cws))

			for i, cw := range cws {
				wrapper := cw.(*TxnComputationWrapper)
				require.Same(t, tracked[i], wrapper.GetAst())
				cacheBorrowed[i] = wrapper.stmtBorrowed
			}

			if testCase.rebuildSQL != "" {
				// Preserve the cache key while varying only the stale-reparse
				// outcome. This directly exercises cleanup after eviction.
				input.sql = testCase.rebuildSQL
			}
			rebuildErr := rebuildStaleCachedStatements(ses, execCtx)
			if testCase.wantRebuildError {
				require.Error(t, rebuildErr)
			} else {
				require.NoError(t, rebuildErr)
			}
			require.False(t, ses.isCached(input.getHash()))
			for i, cw := range cws {
				wrapper := cw.(*TxnComputationWrapper)
				require.Zero(t, tracked[i].freed, "active request still borrows stale statement %d", i)
				require.True(t, cacheBorrowed[i], "cache must own statement %d", i)
				if testCase.wantRebuildError {
					require.True(t, wrapper.stmtBorrowed)
					require.Same(t, tracked[i], wrapper.GetAst())
				} else {
					require.False(t, wrapper.stmtBorrowed)
					require.NotSame(t, tracked[i], wrapper.GetAst())
				}
				wrapper.Free()
				require.Zero(t, tracked[i].freed, "wrapper must not free stale statement %d", i)
			}
			// The next request, after every borrower has finished, retires the entry.
			require.Nil(t, ses.getCachedPlan(input.getHash()))
			for i, ast := range tracked {
				require.Equal(t, 1, ast.freed, "stale statement %d released once", i)
			}
		})
	}
}

func TestRebuildStaleCachedStatementsRemapsModeTwoQualifiedColumns(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.sesSysVars.Set("lower_case_table_names", int64(2))

	const sql = "insert into SrcMix.T(SrcMix.T.id, SrcMix.T.v) values (1, 10)"
	wrapper := &TxnComputationWrapper{}
	wrapper.SetRemapDb(map[string]string{"SrcMix": "DstMix"})
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	execCtx.input = &UserInput{sql: sql}
	execCtx.cws = []ComputationWrapper{wrapper}
	execCtx.rewriteEnabled = true

	require.NoError(t, rebuildStaleCachedStatements(ses, execCtx))
	insert := wrapper.GetAst().(*tree.Insert)
	require.Equal(t, tree.Identifier("DstMix"), insert.TargetDatabaseName)
	require.Equal(t, "DstMix", insert.ColumnNames[0].DbNameOrigin())
	require.Equal(t, "dstmix", insert.ColumnNames[0].DbName())
}

func TestGetComputationWrapperRestoresCachedPlanGenerationSnapshot(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.planCache = newPlanCache(1)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	input := &UserInput{sql: "select 1"}
	input.genHash()
	stmt := &trackedStatement{}
	cachedPlan := &plan0.Plan{}
	planTS := timestamp.Timestamp{PhysicalTime: 123, LogicalTime: 4}
	ses.cachePlanWithSnapshots(
		input.getHash(),
		[]tree.Statement{stmt},
		[]*plan0.Plan{cachedPlan},
		[]timestamp.Timestamp{planTS},
	)

	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	execCtx.input = input
	cws, err := GetComputationWrapper(execCtx, "", "root", nil, proc, ses)
	require.NoError(t, err)
	require.Len(t, cws, 1)
	tcw := cws[0].(*TxnComputationWrapper)
	require.Same(t, cachedPlan, tcw.Plan())
	require.True(t, tcw.stmtBorrowed)
	require.Equal(t, input.getHash(), tcw.cachedPlanSQL)
	require.Same(t, cachedPlan, tcw.cachedPlanGeneration)
	require.True(t, tcw.planGenerationReused)
	gotTS, ok := tcw.PlanSnapshotTS()
	require.True(t, ok)
	require.Equal(t, planTS, gotTS)

	tcw.Free()
	require.Zero(t, stmt.freed)
	ses.cleanCache()
	require.Equal(t, 1, stmt.freed)
}

func TestCachedPlanReuseWaitsForPlanSnapshotProtocol(t *testing.T) {
	rt := runtime.ServiceRuntime("")
	defer rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
	ses := &Session{planCache: newPlanCache(1)}
	input := &UserInput{sql: "select 1"}
	input.genHash()
	ses.cachePlanWithSnapshots(
		input.getHash(),
		[]tree.Statement{&trackedStatement{}},
		[]*plan0.Plan{{}},
		[]timestamp.Timestamp{{PhysicalTime: 10}},
		defines.MORPCVersion31,
	)

	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion31)
	require.Nil(t, cachedPlanForInput(ses, input))
	require.False(t, ses.isCached(input.getHash()))
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion32)
	// The cache entry was built under the previous protocol and is evicted
	// rather than becoming reusable when the cluster gate advances.
	require.Nil(t, cachedPlanForInput(ses, input))
	require.False(t, ses.isCached(input.getHash()))
}

func TestPrepareStringStatementAppliesRemapPolicy(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.rewriteEnabled.Store(true)
	ses.ruleCache = make(map[string]string)
	require.NoError(t, ses.SetSessionSysVar(ctx, "remap_rewrites",
		`{"remapdb":{"src":"session_db"}}`))
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	execCtx.rewriteEnabled = true

	tests := []struct {
		name      string
		sql       string
		want      string
		qualified bool
	}{
		{
			name:      "session policy",
			sql:       "select * from src.t",
			want:      "session_db",
			qualified: true,
		},
		{
			name:      "inline policy overrides session",
			sql:       `/*+ {"remapdb":{"src":"inline_db"}} */ select * from src.t`,
			want:      "inline_db",
			qualified: true,
		},
		{
			name: "unqualified table stays unqualified",
			sql:  "select * from t",
			want: "session_db",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			outerSQL, err := rewriteSQL(ctx, ses,
				`prepare test_stmt from 'select 1'`)
			require.NoError(t, err)
			execCtx.sqlOfStmt = outerSQL
			rewritten, stmt, remap, err := prepareStringStatement(execCtx, ses, tt.sql)
			require.NoError(t, err)
			require.NotNil(t, stmt)
			defer stmt.Free()
			require.NotEmpty(t, rewritten)
			require.Equal(t, tt.want, remap["src"])
			formatted := tree.String(stmt, dialect.MYSQL)
			if tt.qualified {
				require.Contains(t, formatted, tt.want+".t")
				require.NotContains(t, formatted, "src.t")
			} else {
				require.Equal(t, "select * from t", formatted)
			}
		})
	}

	t.Run("alter rename remaps qualified source and destination", func(t *testing.T) {
		outerSQL, err := rewriteSQL(ctx, ses,
			`prepare rename_stmt from 'alter table src.t rename to src.t2'`)
		require.NoError(t, err)
		execCtx.sqlOfStmt = outerSQL
		_, stmt, remap, err := prepareStringStatement(execCtx, ses,
			"alter table src.t rename to src.t2")
		require.NoError(t, err)
		defer stmt.Free()
		require.Equal(t, "session_db", remap["src"])
		formatted := tree.String(stmt, dialect.MYSQL)
		require.Contains(t, formatted, "session_db.t")
		require.Contains(t, formatted, "session_db.t2")
		require.NotContains(t, formatted, "src.t")
	})

	t.Run("inner inline works without outer policy", func(t *testing.T) {
		execCtx.sqlOfStmt = `prepare inline_only from 'select 1'`
		_, stmt, remap, err := prepareStringStatement(execCtx, ses,
			`/*+ {"remapdb":{"src":"inline_only_db"}} */ select * from src.t`)
		require.NoError(t, err)
		defer stmt.Free()
		require.Equal(t, "inline_only_db", remap["src"])
		require.Contains(t, tree.String(stmt, dialect.MYSQL), "inline_only_db.t")
	})

	t.Run("uses materialized outer snapshot after session changes", func(t *testing.T) {
		outerSQL, err := rewriteSQL(ctx, ses,
			`prepare snap from 'select * from src.t'`)
		require.NoError(t, err)
		require.NoError(t, ses.SetSessionSysVar(ctx, "remap_rewrites",
			`{"remapdb":{"src":"new_db"}}`))
		execCtx.sqlOfStmt = outerSQL

		_, stmt, remap, err := prepareStringStatement(execCtx, ses, "select * from src.t")
		require.NoError(t, err)
		defer stmt.Free()
		require.Equal(t, "session_db", remap["src"])
		require.Contains(t, tree.String(stmt, dialect.MYSQL), "session_db.t")
	})
}

func TestPrepareStringStatementCombinesSQLModeAndRemapPolicy(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.rewriteEnabled.Store(true)
	ses.ruleCache = make(map[string]string)
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "ANSI_QUOTES"))
	require.NoError(t, ses.SetSessionSysVar(ctx, "remap_rewrites",
		`{"remapdb":{"src":"session_db"}}`))

	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	execCtx.rewriteEnabled = true
	outerSQL, err := rewriteSQL(ctx, ses, `prepare test_stmt from 'select 1'`)
	require.NoError(t, err)
	execCtx.sqlOfStmt = outerSQL

	_, stmt, remap, err := prepareStringStatement(execCtx, ses,
		`select "c" from src.t`)
	require.NoError(t, err)
	require.NotNil(t, stmt)
	defer stmt.Free()
	require.Equal(t, "session_db", remap["src"])

	selectStmt, ok := stmt.(*tree.Select)
	require.True(t, ok)
	selectClause, ok := selectStmt.Select.(*tree.SelectClause)
	require.True(t, ok)
	require.Len(t, selectClause.Exprs, 1)
	name, ok := selectClause.Exprs[0].Expr.(*tree.UnresolvedName)
	require.True(t, ok, "ANSI_QUOTES must parse a double-quoted token as an identifier")
	require.Equal(t, "c", name.ColName())
	require.Contains(t, tree.String(stmt, dialect.MYSQL), "session_db.t")
}

func TestGetComputationWrapperRestoresPreparedStatementRemap(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	stmt := &tree.Select{}
	prepareString := tree.NewPrepareString("stmt1", "select 1")
	preparePlan, err := buildPlan(ctx, nil, plan.NewEmptyCompilerContext(newPlanTestProcess(t)), prepareString)
	require.NoError(t, err)
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	execCtx.input = &UserInput{
		sql:         "execute stmt1",
		stmt:        stmt,
		preparePlan: preparePlan,
		remapDb:     map[string]string{"src": "prepared_db"},
	}

	cws, err := GetComputationWrapper(execCtx, "src", "root", nil, proc, ses)
	require.NoError(t, err)
	require.Len(t, cws, 1)
	carrier, ok := cws[0].(interface{ GetRemapDb() map[string]string })
	require.True(t, ok)
	require.Equal(t, "prepared_db", carrier.GetRemapDb()["src"])
	cws[0].Free()
}

func TestInstallStatementRemapClearsPreviousPolicy(t *testing.T) {
	execCtx := &ExecCtx{remapDb: map[string]string{"src": "stale_db"}}
	first := &TxnComputationWrapper{}
	first.SetRemapDb(map[string]string{"src": "first_db"})
	second := &TxnComputationWrapper{}
	second.SetRemapDb(map[string]string{"src": "second_db"})
	withoutRemap := &TxnComputationWrapper{}

	installStatementRemap(execCtx, first)
	require.Equal(t, "first_db", execCtx.remapDb["src"])
	installStatementRemap(execCtx, second)
	require.Equal(t, "second_db", execCtx.remapDb["src"])
	installStatementRemap(execCtx, withoutRemap)
	require.Nil(t, execCtx.remapDb)
}

func Test_GetComputationWrapper_ShowVariablesGlobal(t *testing.T) {
	convey.Convey("GetComputationWrapper show global variables", t, func() {
		sql := "show global variables like 'interactive_timeout'"
		var eng engine.Engine
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())

		sysVars := make(map[string]interface{})
		for name, sysVar := range gSysVarsDefs {
			sysVars[name] = sysVar.Default
		}
		ses := &Session{planCache: newPlanCache(1),
			feSessionImpl: feSessionImpl{
				gSysVars: &SystemVariables{mp: sysVars},
			},
		}
		ctrl := gomock.NewController(t)
		ec := newTestExecCtx(context.Background(), ctrl)
		ec.ses = ses
		ec.input = &UserInput{sql: sql}

		cws, err := GetComputationWrapper(ec, "", "", eng, proc, ses)
		convey.So(err, convey.ShouldBeNil)
		convey.So(len(cws) > 0, convey.ShouldBeTrue)
		stmt := cws[0].GetAst()
		sv, ok := stmt.(*tree.ShowVariables)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(sv.Global, convey.ShouldBeTrue)
	})
}

// Test_GetComputationWrapper_InternalCmds tests the internal command parsing in GetComputationWrapper
func Test_GetComputationWrapper_InternalCmds(t *testing.T) {
	ctx := context.Background()

	convey.Convey("GetComputationWrapper internal commands", t, func() {
		db, user := "T", "root"
		var eng engine.Engine
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())

		sysVars := make(map[string]interface{})
		for name, sysVar := range gSysVarsDefs {
			sysVars[name] = sysVar.Default
		}
		ses := &Session{
			feSessionImpl: feSessionImpl{
				gSysVars: &SystemVariables{mp: sysVars},
			},
		}
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		// Test internal_get_snapshot_ts command
		convey.Convey("internal_get_snapshot_ts command", func() {
			sql := makeGetSnapshotTsSql("snap1", "account1", "pub1")
			ec := newTestExecCtx(ctx, ctrl)
			ec.ses = ses
			ec.input = &UserInput{sql: sql}

			cw, err := GetComputationWrapper(ec, db, user, eng, proc, ses)
			convey.So(err, convey.ShouldBeNil)
			convey.So(cw, convey.ShouldNotBeEmpty)
			convey.So(len(cw), convey.ShouldEqual, 1)
			_, ok := cw[0].GetAst().(*InternalCmdGetSnapshotTs)
			convey.So(ok, convey.ShouldBeTrue)
		})

		// Test internal_get_databases command
		convey.Convey("internal_get_databases command", func() {
			sql := makeGetDatabasesSql("snap1", "account1", "pub1", "account", "db1", "tbl1")
			ec := newTestExecCtx(ctx, ctrl)
			ec.ses = ses
			ec.input = &UserInput{sql: sql}

			cw, err := GetComputationWrapper(ec, db, user, eng, proc, ses)
			convey.So(err, convey.ShouldBeNil)
			convey.So(cw, convey.ShouldNotBeEmpty)
			convey.So(len(cw), convey.ShouldEqual, 1)
			_, ok := cw[0].GetAst().(*InternalCmdGetDatabases)
			convey.So(ok, convey.ShouldBeTrue)
		})

		// Test internal_get_mo_indexes command
		convey.Convey("internal_get_mo_indexes command", func() {
			sql := makeGetMoIndexesSql(123, "account1", "pub1", "snap1")
			ec := newTestExecCtx(ctx, ctrl)
			ec.ses = ses
			ec.input = &UserInput{sql: sql}

			cw, err := GetComputationWrapper(ec, db, user, eng, proc, ses)
			convey.So(err, convey.ShouldBeNil)
			convey.So(cw, convey.ShouldNotBeEmpty)
			convey.So(len(cw), convey.ShouldEqual, 1)
			_, ok := cw[0].GetAst().(*InternalCmdGetMoIndexes)
			convey.So(ok, convey.ShouldBeTrue)
		})

		// Test internal_get_ddl command
		convey.Convey("internal_get_ddl command", func() {
			sql := makeGetDdlSql("snap1", "account1", "pub1", "table", "db1", "tbl1")
			ec := newTestExecCtx(ctx, ctrl)
			ec.ses = ses
			ec.input = &UserInput{sql: sql}

			cw, err := GetComputationWrapper(ec, db, user, eng, proc, ses)
			convey.So(err, convey.ShouldBeNil)
			convey.So(cw, convey.ShouldNotBeEmpty)
			convey.So(len(cw), convey.ShouldEqual, 1)
			_, ok := cw[0].GetAst().(*InternalCmdGetDdl)
			convey.So(ok, convey.ShouldBeTrue)
		})

		// Test internal_get_object command
		convey.Convey("internal_get_object command", func() {
			sql := makeGetObjectSql("account1", "pub1", "object1", 0)
			ec := newTestExecCtx(ctx, ctrl)
			ec.ses = ses
			ec.input = &UserInput{sql: sql}

			cw, err := GetComputationWrapper(ec, db, user, eng, proc, ses)
			convey.So(err, convey.ShouldBeNil)
			convey.So(cw, convey.ShouldNotBeEmpty)
			convey.So(len(cw), convey.ShouldEqual, 1)
			_, ok := cw[0].GetAst().(*InternalCmdGetObject)
			convey.So(ok, convey.ShouldBeTrue)
		})

		// Test internal_object_list command
		convey.Convey("internal_object_list command", func() {
			sql := makeObjectListSql("snap1", "snap0", "account1", "pub1")
			ec := newTestExecCtx(ctx, ctrl)
			ec.ses = ses
			ec.input = &UserInput{sql: sql}

			cw, err := GetComputationWrapper(ec, db, user, eng, proc, ses)
			convey.So(err, convey.ShouldBeNil)
			convey.So(cw, convey.ShouldNotBeEmpty)
			convey.So(len(cw), convey.ShouldEqual, 1)
			_, ok := cw[0].GetAst().(*InternalCmdObjectList)
			convey.So(ok, convey.ShouldBeTrue)
		})

		// Test internal_check_snapshot_flushed command
		convey.Convey("internal_check_snapshot_flushed command", func() {
			sql := makeCheckSnapshotFlushedSql("snap1", "account1", "pub1")
			ec := newTestExecCtx(ctx, ctrl)
			ec.ses = ses
			ec.input = &UserInput{sql: sql}

			cw, err := GetComputationWrapper(ec, db, user, eng, proc, ses)
			convey.So(err, convey.ShouldBeNil)
			convey.So(cw, convey.ShouldNotBeEmpty)
			convey.So(len(cw), convey.ShouldEqual, 1)
			_, ok := cw[0].GetAst().(*InternalCmdCheckSnapshotFlushed)
			convey.So(ok, convey.ShouldBeTrue)
		})
	})
}

func runTestHandle(funName string, t *testing.T, handleFun func(ses *Session) error) {
	ctx := context.TODO()
	convey.Convey(fmt.Sprintf("%s succ", funName), t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Database(ctx, gomock.Any(), nil).Return(nil, nil).AnyTimes()
		txnClient := mock_frontend.NewMockTxnClient(ctrl)

		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, eng, txnClient, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		setSessionAlloc("", NewLeakCheckAllocator())
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.So(err, convey.ShouldBeNil)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)
		ses := NewSession(ctx, "", proto, nil)
		ses.respr = &MysqlResp{mysqlRrWr: proto}
		ses.mrs = &MysqlResultSet{}
		// This fixture has no role catalog. Model its known empty role policy
		// while still exercising capture at the PREPARE producer boundary.
		ses.ruleCache = make(map[string]string)
		ses.txnCompileCtx.execCtx = &ExecCtx{reqCtx: ctx, proc: testutil.NewProc(t), ses: ses}

		convey.So(handleFun(ses), convey.ShouldBeNil)
	})
}

// SQL PREPARE whose inner text is malformed must surface ER_PARSE_ERROR
// (1064/42000), matching direct execution of the same SQL, not 1105 (#30434).
func Test_HandlePrepareStringSyntaxErrorCode(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	// 'SELECT FROM' is valid PREPARE outer syntax; the quoted inner text is
	// malformed, so the parse of the inner statement must fail.
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "prepare bad_stmt from 'SELECT FROM'", 1)
	require.NoError(t, err)
	defer stmt.Free()
	prepareString, ok := stmt.(*tree.PrepareString)
	require.True(t, ok)

	ec := newTestExecCtx(ctx, gomock.NewController(t))
	runTestHandle("handlePrepareString", t, func(ses *Session) error {
		defer ses.Close()
		ec.resper = ses.respr
		_, handleErr := handlePrepareString(ses, ec, prepareString)
		require.Error(t, handleErr)
		require.True(t, moerr.IsMoErrCode(handleErr, moerr.ErrParseError),
			"expected 1064/42000 for inner syntax error, got: %v", handleErr)
		return nil
	})
}

func Test_HandlePrepareStmt(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	for _, tc := range []struct {
		name, sql, outer string
		want             bool
	}{
		{"sibling does not taint", "prepare stmt1 from select 1, 2", constant.ExternSql, false},
		{"outer nonuser", "prepare stmt1 from select 1", constant.CloudNoUserSql, true},
		{"decoded body nonuser", "prepare stmt1 from '/* cloud_nonuser */ select 1'", constant.ExternSql, true},
		{"escaped decoded tag", `prepare stmt1 from '/* cloud_non\user */ select 1'`, constant.ExternSql, true},
		{"literal is data", "prepare stmt1 from select '/* cloud_nonuser */'", constant.ExternSql, false},
		{"outer protects string", "prepare stmt1 from 'select 1'", constant.CloudNoUserSql, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			ec := newTestExecCtx(ctx, gomock.NewController(t))
			ec.input = &UserInput{sqlSourceType: []string{constant.CloudNoUserSql, constant.ExternSql}}
			runTestHandle("handlePrepareStmt", t, func(ses *Session) error {
				defer ses.Close()
				ses.SetSqlSourceType(tc.outer)
				ec.resper = ses.respr
				var prepared *PrepareStmt
				var err error
				switch st := stmt.(type) {
				case *tree.PrepareStmt:
					prepared, err = handlePrepareStmt(ses, ec, st, tc.sql)
				case *tree.PrepareString:
					prepared, err = handlePrepareString(ses, ec, st)
				}
				if err == nil {
					require.Equal(t, tc.want, prepared.IsCloudNonuser)
				}
				return err
			})
		})
	}
}

func TestFailedPrepareReplacementRemovesPreviousStatement(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)

	testCases := []struct {
		name      string
		stmt      tree.Statement
		sqlOfStmt string
	}{
		{
			name:      "statement",
			stmt:      tree.NewPrepareStmt("stmt1", &tree.Select{}),
			sqlOfStmt: "select 1",
		},
		{
			name: "string",
			stmt: tree.NewPrepareString("stmt1", "select from"),
		},
		{
			name: "variable",
			stmt: tree.NewPrepareVar(
				"stmt1",
				tree.NewVarExpr("missing_prepare_sql", false, false, nil),
			),
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			previous := &PrepareStmt{ParamTypes: []byte{1}}
			require.NoError(t, ses.SetPrepareStmt(ctx, "stmt1", previous))
			execCtx := &ExecCtx{
				reqCtx:    ctx,
				ses:       ses,
				stmt:      testCase.stmt,
				sqlOfStmt: testCase.sqlOfStmt,
			}
			removePrepareStmtForReplacement(ses, testCase.stmt)
			_, err := execInFrontend(ses, execCtx)
			require.Error(t, err)
			require.Nil(t, previous.ParamTypes)

			_, err = ses.GetPrepareStmt(ctx, "stmt1")
			require.Error(t, err)
		})
	}
}

func TestPrepareReplacementRemovesPreviousStatementBeforeTxnCheck(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)

	testCases := []struct {
		name        string
		stmt        tree.Statement
		txnCheckErr bool
	}{
		{
			name: "statement",
			stmt: tree.NewPrepareStmt(
				"StMt1",
				&tree.Select{},
			),
		},
		{
			name:        "string",
			stmt:        tree.NewPrepareString("StMt1", "select from"),
			txnCheckErr: true,
		},
		{
			name: "variable",
			stmt: tree.NewPrepareVar(
				"StMt1",
				tree.NewVarExpr("missing_prepare_sql", false, false, nil),
			),
			txnCheckErr: true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			previous := &PrepareStmt{ParamTypes: []byte{1}}
			require.NoError(t, ses.SetPrepareStmt(ctx, "stmt1", previous))

			removePrepareStmtForReplacement(ses, testCase.stmt)
			err := canExecuteStatementInUncommittedTransaction(ctx, ses, testCase.stmt)
			if testCase.txnCheckErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Nil(t, previous.ParamTypes)
			_, err = ses.GetPrepareStmt(ctx, "stmt1")
			require.Error(t, err)
		})
	}
}

func TestGetPrepareStmtName(t *testing.T) {
	require.Equal(t, "__mo_stmt_id_42", GetPrepareStmtName(42))
}

func TestHandlePrepareStmtNameContainingFrom(t *testing.T) {
	setSessionAlloc("", NewLeakCheckAllocator())
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	const sql = "prepare fromx from select 1"
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
	require.NoError(t, err)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	execCtx := newTestExecCtx(ctx, ctrl)

	runTestHandle("handlePrepareStmt name containing from", t, func(ses *Session) error {
		execCtx.resper = ses.respr
		prepared, err := handlePrepareStmt(ses, execCtx, stmt.(*tree.PrepareStmt), sql)
		if err != nil {
			return err
		}
		require.Equal(t, "select 1", prepared.Sql)
		return nil
	})
}

func TestHandlePrepareStmtExecutableCommentDelimiter(t *testing.T) {
	setSessionAlloc("", NewLeakCheckAllocator())
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	const inner = "SELECT t.begin, t.rank FROM (SELECT 7 AS `begin`, 9 AS `rank`) t"
	for _, tc := range []struct{ sql, want string }{
		{"prepare fromx /*! from */ select 1", "select 1"},
		{"/*! PREPARE fromx FROM " + inner + " */", inner},
		{"PREPARE fromx /*! FROM " + inner + " */", inner},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			execCtx := newTestExecCtx(ctx, gomock.NewController(t))
			runTestHandle("handlePrepareStmt executable comment delimiter", t, func(ses *Session) error {
				defer ses.Close()
				execCtx.resper = ses.respr
				prepared, err := handlePrepareStmt(ses, execCtx, stmt.(*tree.PrepareStmt), tc.sql)
				if err != nil {
					return err
				}
				require.Equal(t, tc.want, prepared.Sql)
				stored, err := ses.GetPrepareStmt(ctx, "fromx")
				require.NoError(t, err)
				require.Same(t, prepared, stored)
				return nil
			})
		})
	}
}

func TestHandlePrepareStmtQuotedCommentTerminator(t *testing.T) {
	setSessionAlloc("", NewLeakCheckAllocator())
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	const sql = "prepare fromx /*! from select 'x*/y' */"
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
	require.NoError(t, err)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	execCtx := newTestExecCtx(ctx, ctrl)

	runTestHandle("handlePrepareStmt quoted comment terminator", t, func(ses *Session) error {
		execCtx.resper = ses.respr
		prepared, err := handlePrepareStmt(ses, execCtx, stmt.(*tree.PrepareStmt), sql)
		if err != nil {
			return err
		}
		require.Equal(t, "select 'x*/y'", prepared.Sql)
		return nil
	})
}

func TestExtractPrepareStmtSQL(t *testing.T) {
	testCases := []struct {
		name    string
		sql     string
		sqlMode string
		want    string
	}{
		{
			name: "name contains delimiter text",
			sql:  "prepare fromx from select 1",
			want: "select 1",
		},
		{
			name: "quoted delimiter name",
			sql:  "prepare `from` from\n\tselect 2",
			want: "select 2",
		},
		{
			name:    "ansi quoted delimiter name",
			sql:     `prepare "from" from select 3`,
			sqlMode: "ANSI_QUOTES",
			want:    "select 3",
		},
		{
			name: "preserve inner comment",
			sql:  "prepare from_name /* before delimiter */ from /* inner */ select 4",
			want: "/* inner */ select 4",
		},
		{
			name: "leading comment",
			sql:  "/* rewrite hint */ prepare fromx from select 5",
			want: "select 5",
		},
		{
			name: "executable comment delimiter",
			sql:  "prepare fromx /*! from */ select 1",
			want: "select 1",
		},
		{
			name: "statement inside executable comment",
			sql:  "prepare fromx /*! from select 2 */",
			want: "select 2",
		},
		{
			name: "quoted comment terminator",
			sql:  "prepare fromx /*! from select 'x*/y' */",
			want: "select 'x*/y'",
		},
		{
			name: "preserve comment after executable delimiter",
			sql:  "prepare fromx /*! from */ /* inner */ select 3",
			want: "/* inner */ select 3",
		},
		{
			name: "qualified BEGIN in complete executable PREPARE",
			sql:  "/*! PREPARE p FROM SELECT t.begin, t.rank FROM t */",
			want: "SELECT t.begin, t.rank FROM t",
		},
		{
			name: "qualified BEGIN after executable delimiter",
			sql:  "PREPARE p /*! FROM SELECT t.begin, t.rank FROM t */",
			want: "SELECT t.begin, t.rank FROM t",
		},
		{
			name: "ordinary PREPARE control",
			sql:  "PREPARE p FROM SELECT t.begin, t.rank FROM t",
			want: "SELECT t.begin, t.rank FROM t",
		},
		{
			name: "quoted BEGIN control",
			sql:  "/*! PREPARE p FROM SELECT t.`begin`, t.rank FROM t */",
			want: "SELECT t.`begin`, t.rank FROM t",
		},
		{
			name: "qualification across whitespace and comment",
			sql:  "/*! PREPARE p FROM SELECT t. /* component */ begin, t.rank FROM t */",
			want: "SELECT t. /* component */ begin, t.rank FROM t",
		},
		{
			name: "wrapper closes mid-query",
			sql:  "PREPARE p /*! FROM SELECT t.begin, */ t.rank FROM t",
			want: "SELECT t.begin, t.rank FROM t",
		},
		{
			name:    "ansi quoted BEGIN",
			sql:     `/*! PREPARE p FROM SELECT t."begin", t.rank FROM t */`,
			sqlMode: "ANSI_QUOTES",
			want:    `SELECT t."begin", t.rank FROM t`,
		},
		{
			name:    "NO_BACKSLASH_ESCAPES quoted terminator",
			sql:     `/*! PREPARE p FROM SELECT t.begin, 'x\*/y' FROM t */`,
			sqlMode: "NO_BACKSLASH_ESCAPES",
			want:    `SELECT t.begin, 'x\*/y' FROM t`,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := extractPrepareStmtSQL(context.Background(), testCase.sql, testCase.sqlMode)
			require.NoError(t, err)
			require.Equal(t, testCase.want, got)
		})
	}
}

func TestExtractPrepareStmtSQLRejectsInvalidInput(t *testing.T) {
	for _, sql := range []string{
		"select 1",
		"prepare",
		"prepare stmt select 1",
		"prepare stmt /*! from select 1",
		"/*! PREPARE p FROM SELECT t.begin, 'unterminated */",
		"/*! PREPARE p FROM SELECT begin, t.rank FROM t */",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := extractPrepareStmtSQL(context.Background(), sql, "")
			require.Error(t, err)
		})
	}
}

func TestHandlePrepareStmtStoresRemapPolicy(t *testing.T) {
	setSessionAlloc("", NewLeakCheckAllocator())
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	parsed, err := parsers.ParseOne(ctx, dialect.MYSQL, "prepare stmt1 from select 1", 1)
	require.NoError(t, err)
	ctrl := gomock.NewController(t)
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.input = &UserInput{rewritePolicy: &rewritePolicySnapshot{captured: true}}
	execCtx.remapDb = map[string]string{"src": "prepared_db"}

	runTestHandle("handlePrepareStmt stores remap", t, func(ses *Session) error {
		execCtx.resper = ses.respr
		prepared, err := handlePrepareStmt(ses, execCtx, parsed.(*tree.PrepareStmt), tree.String(parsed, dialect.MYSQL))
		if err != nil {
			return err
		}
		require.Equal(t, "prepared_db", prepared.remapDb["src"])
		return nil
	})
}

func Test_HandlePrepareStringUsesSessionSQLMode(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	setSessionAlloc("", NewLeakCheckAllocator())
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ec := newTestExecCtx(ctx, ctrl)

	runTestHandle("handlePrepareStringUsesSessionSQLMode", t, func(ses *Session) error {
		require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "PIPES_AS_CONCAT"))
		ec.resper = ses.respr
		preStmt, err := handlePrepareString(ses, ec, tree.NewPrepareString("stmt_sql_mode", "select 'a'||'b'"))
		if err != nil {
			return err
		}
		defer preStmt.Close()
		requirePreparedSelectConcat(t, preStmt)
		return nil
	})
}

func Test_HandlePrepareStringSupportsPipesAsConcatLikePattern(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	setSessionAlloc("", NewLeakCheckAllocator())
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ec := newTestExecCtx(ctx, ctrl)

	runTestHandle("handlePrepareStringSupportsPipesAsConcatLikePattern", t, func(ses *Session) error {
		require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "PIPES_AS_CONCAT"))
		ec.resper = ses.respr
		prepareString := tree.NewPrepareString("stmt_like_concat", `select 'Jack' like '%'||?||'%'`)
		defer prepareString.Free()
		preStmt, err := handlePrepareString(
			ses,
			ec,
			prepareString,
		)
		if err != nil {
			return err
		}
		defer preStmt.Close()

		selectStmt, ok := preStmt.PrepareStmt.(*tree.Select)
		require.True(t, ok)
		selectClause, ok := selectStmt.Select.(*tree.SelectClause)
		require.True(t, ok)
		require.Len(t, selectClause.Exprs, 1)
		likeExpr, ok := selectClause.Exprs[0].Expr.(*tree.ComparisonExpr)
		require.True(t, ok)
		require.Equal(t, tree.LIKE, likeExpr.Op)
		outerConcat, ok := likeExpr.Right.(*tree.FuncExpr)
		require.True(t, ok)
		name, ok := outerConcat.Func.FunctionReference.(*tree.UnresolvedName)
		require.True(t, ok)
		require.Equal(t, "concat", name.ColName())
		return nil
	})
}

func Test_HandlePrepareVarUsesSessionSQLMode(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	setSessionAlloc("", NewLeakCheckAllocator())
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ec := newTestExecCtx(ctx, ctrl)

	runTestHandle("handlePrepareVarUsesSessionSQLMode", t, func(ses *Session) error {
		require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "PIPES_AS_CONCAT"))
		require.NoError(t, ses.SetUserDefinedVar("stmt_var_sql", "select 'a'||'b'", "set @stmt_var_sql = 'select ''a''||''b'''"))
		ec.resper = ses.respr
		preStmt, err := handlePrepareVar(ses, ec, tree.NewPrepareVar("stmt_sql_mode_var", tree.NewVarExpr("stmt_var_sql", false, false, nil)))
		if err != nil {
			return err
		}
		defer preStmt.Close()
		requirePreparedSelectConcat(t, preStmt)
		return nil
	})
}

func TestHandlePrepareVarWithNonStringValue(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	setSessionAlloc("", NewLeakCheckAllocator())
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ec := newTestExecCtx(ctx, ctrl)

	runTestHandle("handlePrepareVarWithNonStringValue", t, func(ses *Session) error {
		ec.resper = ses.respr
		for _, testCase := range []struct {
			name  string
			value any
		}{
			{name: "integer_zero", value: int64(0)},
			{name: "integer_one", value: int64(1)},
			{name: "integer_min", value: int64(math.MinInt64)},
			{name: "integer_max", value: int64(math.MaxInt64)},
			{name: "unsigned_integer_max", value: uint64(math.MaxUint64)},
			{name: "float", value: float64(1.5)},
			{name: "boolean", value: true},
			{name: "array", value: []float32{1}},
			{name: "null", value: nil},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				var prepared *PrepareStmt
				var err error
				stmt := tree.NewPrepareVar(
					tree.Identifier("stmt_"+testCase.name),
					tree.NewVarExpr(testCase.name, false, false, nil),
				)
				defer stmt.Free()
				require.NoError(t, ses.SetUserDefinedVar(testCase.name, testCase.value, ""))
				require.NotPanics(t, func() {
					prepared, err = handlePrepareVar(ses, ec, stmt)
				})
				require.Nil(t, prepared)
				require.Error(t, err)
				require.Contains(t, err.Error(), "syntax error")
				require.NotContains(t, err.Error(), "panic")
				_, err = ses.GetPrepareStmt(ctx, "stmt_"+testCase.name)
				require.Error(t, err)
			})
		}

		require.NoError(t, ses.SetUserDefinedVar("valid_after_error", "select 1", ""))
		stmt := tree.NewPrepareVar(
			"stmt_valid_after_error",
			tree.NewVarExpr("valid_after_error", false, false, nil),
		)
		defer stmt.Free()
		prepared, err := handlePrepareVar(ses, ec, stmt)
		require.NoError(t, err)
		defer prepared.Close()
		return nil
	})
}

func requirePreparedSelectConcat(t *testing.T, preStmt *PrepareStmt) {
	t.Helper()
	selectStmt, ok := preStmt.PrepareStmt.(*tree.Select)
	require.True(t, ok)
	selectClause, ok := selectStmt.Select.(*tree.SelectClause)
	require.True(t, ok)
	require.Len(t, selectClause.Exprs, 1)
	fn, ok := selectClause.Exprs[0].Expr.(*tree.FuncExpr)
	require.True(t, ok)
	name, ok := fn.Func.FunctionReference.(*tree.UnresolvedName)
	require.True(t, ok)
	require.Equal(t, "concat", name.ColName())
}

func TestPrepareSQLModeStagedExecution(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", ""))

	tests := []struct {
		name      string
		sql       string
		staged    bool
		wantError bool
		first     string
	}{
		{
			name:   "executable comment mode transition",
			sql:    `/*!50000 set sql_mode='ANSI_QUOTES'; select "c" */`,
			staged: true,
			first:  `/*!50000 set sql_mode='ANSI_QUOTES'; */`,
		},
		{
			name:   "executable comment transition before mode-sensitive parse error",
			sql:    `/*!50000 set sql_mode='NO_BACKSLASH_ESCAPES'; select 'a\'; select 2 */`,
			staged: true,
			first:  `/*!50000 set sql_mode='NO_BACKSLASH_ESCAPES'; */`,
		},
		{
			name:   "ordinary prefix before executable comment mode set",
			sql:    `select 1; /*! set sql_mode='ANSI_QUOTES'; select "c" */`,
			staged: true,
			first:  `select 1;`,
		},
		{
			name:   "mode set final inside executable comment",
			sql:    `/*! select 1; set sql_mode='ANSI_QUOTES'; */`,
			staged: false,
		},
		{
			name:   "expression value",
			sql:    `set sql_mode=concat('ANSI_','QUOTES'); select "c"`,
			staged: true,
			first:  `set sql_mode=concat('ANSI_','QUOTES');`,
		},
		{
			name:   "user variable value",
			sql:    `set @mode='ANSI_QUOTES'; set sql_mode=@mode; select "c"`,
			staged: true,
			first:  `set @mode='ANSI_QUOTES';`,
		},
		{
			name:   "failing expression precedes mode-sensitive syntax error",
			sql:    `set sql_mode=unknown_function(); select 'a\'; select 1`,
			staged: true,
			first:  `set sql_mode=unknown_function();`,
		},
		{
			name:   "compound statement",
			sql:    `set sql_mode='ANSI_QUOTES'; begin select 1; end; select "c"`,
			staged: true,
			first:  `set sql_mode='ANSI_QUOTES';`,
		},
		{
			name:   "mode set is final statement",
			sql:    `select 1; set sql_mode='ANSI_QUOTES'`,
			staged: false,
		},
		{
			name:   "global mode does not affect session parser",
			sql:    `set global sql_mode='ANSI_QUOTES'; select "c"`,
			staged: false,
		},
		{
			name:      "unrelated parse error",
			sql:       `select from`,
			wantError: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			first, _, staged, err := prepareSQLModeStagedExecution(ctx, ses, ses.GetMySQLParser(), test.sql)
			if test.wantError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.staged, staged)
			require.Equal(t, test.first, first)
		})
	}
}

func TestNextSQLModeStatementUsesCurrentSessionMode(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", ""))

	input := &UserInput{sql: `set sql_mode=concat('ANSI_','QUOTES'); select "c"`}
	first, remaining, staged, err := prepareSQLModeStagedExecution(ctx, ses, ses.GetMySQLParser(), input.sql)
	require.NoError(t, err)
	require.True(t, staged)
	require.NotEmpty(t, first)

	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "ANSI_QUOTES"))
	nextInput, rest, err := nextSQLModeStatementInput(ctx, ses, ses.GetMySQLParser(), input, remaining)
	require.NoError(t, err)
	require.Empty(t, rest.SQL)

	execCtx := &ExecCtx{reqCtx: ctx, ses: ses, input: nextInput}
	stmts, err := parseSql(execCtx, ses.GetMySQLParser())
	require.NoError(t, err)
	defer freeStatements(stmts)
	require.Len(t, stmts, 1)
	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	name, ok := selectClause.Exprs[0].Expr.(*tree.UnresolvedName)
	require.True(t, ok)
	require.Equal(t, "c", name.ColName())
}

func TestRefreshStatementScopedSessionInfo(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	proc := &process.Process{Base: &process.BaseProcess{}}
	ses.SetTenantInfo(killTestIdentity("sys", 0, "root", 0, "moadmin"))
	refreshStatementScopedSessionInfo(ses, proc)
	require.Equal(t, "sys", proc.Base.SessionInfo.Account)
	require.Same(t, ses.GetTimeZone(), proc.Base.SessionInfo.TimeZone)
	require.Equal(t, "root", proc.Base.SessionInfo.User)
	require.Equal(t, "moadmin", proc.Base.SessionInfo.Role)
	// Statements within one request reuse proc, including prepared EXECUTE.
	ses.tenant.SetDefaultRole("public")
	refreshStatementScopedSessionInfo(ses, proc)
	require.Equal(t, "public", proc.Base.SessionInfo.Role)
	ses.tenant.SetDefaultRole("moadmin")
	refreshStatementScopedSessionInfo(ses, proc)
	require.Equal(t, "moadmin", proc.Base.SessionInfo.Role)
	ses.SetTenantInfo(nil)
	refreshStatementScopedSessionInfo(ses, proc)
	require.Empty(t, proc.Base.SessionInfo.Account)
	require.Empty(t, proc.Base.SessionInfo.User)
	require.Empty(t, proc.Base.SessionInfo.Role)

	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "ANSI_QUOTES"))
	updatedTimeZone := time.FixedZone("UTC+8", 8*60*60)
	ses.timeZone = updatedTimeZone
	refreshStatementScopedSessionInfo(ses, proc)
	require.False(t, proc.Base.SessionInfo.MatrixOneNativeMode)
	require.Same(t, updatedTimeZone, proc.Base.SessionInfo.TimeZone)
	require.Equal(t, uint64(1), proc.Base.SessionInfo.AutoIncrementIncrement)
	require.Equal(t, uint64(1), proc.Base.SessionInfo.AutoIncrementOffset)

	require.NoError(t, ses.SetSessionSysVar(ctx, "auto_increment_increment", int64(7)))
	require.NoError(t, ses.SetSessionSysVar(ctx, "auto_increment_offset", int64(4)))
	refreshStatementScopedSessionInfo(ses, proc)
	require.Equal(t, uint64(7), proc.Base.SessionInfo.AutoIncrementIncrement)
	require.Equal(t, uint64(4), proc.Base.SessionInfo.AutoIncrementOffset)

	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "ANSI_QUOTES,MATRIXONE_NATIVE"))
	refreshStatementScopedSessionInfo(ses, proc)
	require.True(t, proc.Base.SessionInfo.MatrixOneNativeMode)
}

func TestPreparedSQLModeScope(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	const callerMode = "MATRIXONE_NATIVE,NO_AUTO_VALUE_ON_ZERO"
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", callerMode))
	proc := ses.GetProc()
	top := context.WithValue(ctx, defines.InSp{}, false)
	proc.ReplaceTopCtx(top)
	refreshStatementScopedSessionInfo(ses, proc)
	execCtx := &ExecCtx{reqCtx: ctx, ses: ses, proc: proc}
	compiler := ses.GetTxnCompileCtx()
	compiler.SetExecCtx(execCtx)

	for _, mode := range []string{"", "TIME_TRUNCATE_FRACTIONAL"} {
		func() {
			defer execCtx.bindPreparedSQLMode(mode)()
			// Nested client SQL rebuilds the entire SessionInfo.
			proc.Base.SessionInfo = process.SessionInfo{}
			refreshStatementScopedSessionInfo(ses, proc)
			require.Equal(t, mode, proc.GetSessionInfo().SqlMode)
			require.False(t, proc.GetSessionInfo().MatrixOneNativeMode)
			resolved, err := compiler.ResolveVariable("sql_mode", true, false)
			require.NoError(t, err)
			require.Equal(t, mode, resolved)
			noAuto, ok := ses.GetSqlModeNoAutoValueOnZero()
			require.True(t, ok)
			require.False(t, noAuto)

			// The retry builder also sees the same binding when its input
			// context predates the scoped request.
			wantErr := moerr.NewInternalErrorNoCtx("retry plan error")
			rebuild := withPreparedRetrySQLMode(ses, mode, func(retryCtx context.Context) (*plan0.Plan, error) {
				require.Equal(t, mode, preparedBindingSQLMode(retryCtx, ses))
				require.Equal(t, mode, proc.GetSessionInfo().SqlMode)
				return nil, wantErr
			})
			_, err = rebuild(ctx)
			require.ErrorIs(t, err, wantErr)
		}()
		require.Same(t, ctx, execCtx.reqCtx)
		require.Same(t, top, proc.GetTopContext())
		require.Equal(t, callerMode, proc.GetSessionInfo().SqlMode)
		require.True(t, proc.GetSessionInfo().MatrixOneNativeMode)
		mode, err := compiler.ResolveVariable("sql_mode", true, false)
		require.NoError(t, err)
		require.Equal(t, callerMode, mode)
		noAuto, ok := ses.GetSqlModeNoAutoValueOnZero()
		require.True(t, ok)
		require.True(t, noAuto)
	}
}

func TestDispatchStoredSQLMode(t *testing.T) {
	doStmt := &tree.Do{}
	selStmt := &tree.Select{}

	mode, ok := dispatchStoredSQLMode(
		&ExecCtx{input: &UserInput{procedureStatement: true, useParserSQLMode: true, parserSQLMode: "TIME_TRUNCATE_FRACTIONAL"}},
		doStmt,
		nil,
	)
	require.True(t, ok)
	require.Equal(t, "TIME_TRUNCATE_FRACTIONAL", mode)

	mode, ok = dispatchStoredSQLMode(
		&ExecCtx{input: &UserInput{procedureStatement: true, useParserSQLMode: true, parserSQLMode: ""}},
		doStmt,
		nil,
	)
	require.True(t, ok)
	require.Equal(t, "", mode)

	_, ok = dispatchStoredSQLMode(
		&ExecCtx{input: &UserInput{procedureStatement: false, useParserSQLMode: true, parserSQLMode: "TIME_TRUNCATE_FRACTIONAL"}},
		doStmt,
		nil,
	)
	require.False(t, ok)

	_, ok = dispatchStoredSQLMode(
		&ExecCtx{input: &UserInput{procedureStatement: true, useParserSQLMode: true, parserSQLMode: "TIME_TRUNCATE_FRACTIONAL"}},
		selStmt,
		nil,
	)
	require.False(t, ok)

	mode, ok = dispatchStoredSQLMode(
		&ExecCtx{input: &UserInput{procedureStatement: true, useParserSQLMode: true, parserSQLMode: ""}},
		&tree.Execute{},
		&PrepareStmt{storedSQLMode: true, schedulingSQLMode: "ANSI_QUOTES"},
	)
	require.True(t, ok)
	require.Equal(t, "ANSI_QUOTES", mode)
}

func TestBackgroundSessionInheritsUpstreamSQLMode(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "PIPES_AS_CONCAT,MATRIXONE_NATIVE"))

	backSes := &backSession{}
	backSes.upstream = ses
	proc := &process.Process{Base: &process.BaseProcess{}}

	mode, err := backSes.GetSessionSysVar("sql_mode")
	require.NoError(t, err)
	require.Equal(t, "", mode)

	refreshBackgroundStatementScopedSessionInfo(backSes, &UserInput{}, proc)
	require.True(t, proc.Base.SessionInfo.MatrixOneNativeMode)
}

func TestBackgroundExplicitSQLModeOverridesUpstream(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "MATRIXONE_NATIVE"))

	backSes := &backSession{}
	backSes.upstream = ses
	proc := &process.Process{Base: &process.BaseProcess{}}

	refreshBackgroundStatementScopedSessionInfo(backSes, &UserInput{
		useParserSQLMode: true,
		parserSQLMode:    "ANSI_QUOTES",
	}, proc)
	require.False(t, proc.Base.SessionInfo.MatrixOneNativeMode)

	refreshBackgroundStatementScopedSessionInfo(backSes, &UserInput{
		useParserSQLMode: true,
		parserSQLMode:    "ANSI_QUOTES,MATRIXONE_NATIVE",
	}, proc)
	require.True(t, proc.Base.SessionInfo.MatrixOneNativeMode)

	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", ""))
	refreshBackgroundStatementScopedSessionInfo(backSes, &UserInput{}, proc)
	require.False(t, proc.Base.SessionInfo.MatrixOneNativeMode)
}

func TestNestedBackgroundSessionInheritsEffectiveSQLMode(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)

	tests := []struct {
		name         string
		sessionMode  string
		explicitMode *string
		wantNative   bool
	}{
		{name: "upstream_native", sessionMode: "MATRIXONE_NATIVE", wantNative: true},
		{name: "explicit_native", sessionMode: "", explicitMode: ptrTo("MATRIXONE_NATIVE"), wantNative: true},
		{name: "explicit_default", sessionMode: "MATRIXONE_NATIVE", explicitMode: ptrTo(""), wantNative: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", tc.sessionMode))

			parent := (&backSession{}).initFeSes(ses, nil, "", nil)
			parent.upstream = ses
			defer parent.Close()

			input := &UserInput{}
			if tc.explicitMode != nil {
				input.useParserSQLMode = true
				input.parserSQLMode = *tc.explicitMode
			}
			parentProc := &process.Process{Base: &process.BaseProcess{}}
			refreshBackgroundStatementScopedSessionInfo(parent, input, parentProc)
			require.Equal(t, tc.wantNative, parentProc.Base.SessionInfo.MatrixOneNativeMode)

			child := (&backSession{}).initFeSes(parent, nil, "", nil)
			defer child.Close()
			childProc := &process.Process{Base: &process.BaseProcess{}}
			refreshBackgroundStatementScopedSessionInfo(child, &UserInput{}, childProc)
			require.Equal(t, tc.wantNative, childProc.Base.SessionInfo.MatrixOneNativeMode)

			nextMode := "MATRIXONE_NATIVE"
			nextNative := true
			if tc.wantNative {
				nextMode = ""
				nextNative = false
			}
			refreshBackgroundStatementScopedSessionInfo(parent, &UserInput{
				useParserSQLMode: true,
				parserSQLMode:    nextMode,
			}, parentProc)
			refreshBackgroundStatementScopedSessionInfo(child, &UserInput{}, childProc)
			require.Equal(t, nextNative, childProc.Base.SessionInfo.MatrixOneNativeMode)
		})
	}
}

func TestSQLModeStagingDefersRewriteWithRequestSnapshot(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	defer ses.Close()
	ses.SetTenantInfo(&TenantInfo{Tenant: "sys", User: "dump"})
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", ""))
	require.NoError(t, ses.SetSessionSysVar(ctx, "remap_rewrites", `{"remapdb":{"src":"dst"}}`))
	ses.rewriteEnabled.Store(true)
	ses.ruleCache = map[string]string{}
	seedRewriteRuleCacheProofForTest(ses)

	policy, err := captureRewritePolicy(ctx, ses)
	require.NoError(t, err)
	input := &UserInput{
		sql:           `set sql_mode='NO_BACKSLASH_ESCAPES'; /* save_result */ select 'a\'; /* cloud_nonuser */ select * from src.t`,
		rewritePolicy: policy,
	}
	bindSource := func(input *UserInput) {
		ec := newTestExecCtx(ctx, gomock.NewController(t))
		ec.ses, ec.input = ses, input
		cws, err := GetComputationWrapper(ec, "", "dump", nil, ses.GetProc(), ses)
		require.NoError(t, err)
		for _, cw := range cws {
			cw.Free()
		}
	}
	first, remaining, staged, err := prepareSQLModeStagedExecution(ctx, ses, ses.GetMySQLParser(), input.sql)
	require.NoError(t, err)
	require.True(t, staged)
	firstInput, err := rewriteSQLStatementInput(ctx, ses, newSQLStatementInput(input, first))
	require.NoError(t, err)
	bindSource(firstInput)
	require.Equal(t, constant.ExternSql, firstInput.getSqlSourceType(0))

	// Simulate earlier staged statements changing both the SQL mode and rewrite
	// state. Parsing follows the new mode; materialization follows the request
	// snapshot.
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "NO_BACKSLASH_ESCAPES"))
	ses.rewriteEnabled.Store(false)
	require.NoError(t, ses.SetSessionSysVar(ctx, "remap_rewrites", ""))

	second, remaining, err := nextSQLModeStatementInput(ctx, ses, ses.GetMySQLParser(), input, remaining)
	require.NoError(t, err)
	second, err = rewriteSQLStatementInput(ctx, ses, second)
	require.NoError(t, err)
	assertMaterializedRemap(t, ctx, second.sql, map[string]string{"src": "dst"})
	bindSource(second)
	require.Equal(t, constant.CloudUserSql, second.getSqlSourceType(0))

	third, remaining, err := nextSQLModeStatementInput(ctx, ses, ses.GetMySQLParser(), input, remaining)
	require.NoError(t, err)
	require.Empty(t, remaining)
	third, err = rewriteSQLStatementInput(ctx, ses, third)
	require.NoError(t, err)
	assertMaterializedRemap(t, ctx, third.sql, map[string]string{"src": "dst"})
	bindSource(third)
	require.Equal(t, constant.CloudNoUserSql, third.getSqlSourceType(0))
	require.Nil(t, input.sqlSourceType, "the unexecuted remainder must not be classified under the old mode")
}

func assertMaterializedRemap(t *testing.T, ctx context.Context, sql string, want map[string]string) {
	t.Helper()
	content, ok := leadingHintContent(sql)
	require.True(t, ok, "missing materialized hint in %q", sql)
	_, remapDb, err := parsers.DecodeRewriteHint(ctx, content)
	require.NoError(t, err)
	require.Equal(t, want, remapDb)
}

func Test_HandleDeallocate(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	setSessionAlloc("", NewLeakCheckAllocator())
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "deallocate Prepare stmt1", 1)
	if err != nil {
		t.Errorf("parser sql error %v", err)
	}
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ec := newTestExecCtx(ctx, ctrl)

	runTestHandle("handleDeallocate", t, func(ses *Session) error {
		stmt := stmt.(*tree.Deallocate)
		require.NoError(t, ses.SetPrepareStmt(ctx, "stmt1", &PrepareStmt{Name: "stmt1"}))
		require.NoError(t, handleDeallocate(ses, ec, stmt))

		err := handleDeallocate(ses, ec, stmt)
		require.Error(t, err)
		moErr, ok := err.(*moerr.Error)
		require.True(t, ok)
		require.Equal(t, moerr.ErrUnknownStmtHandler, moErr.ErrorCode())
		require.Equal(t, moerr.ER_UNKNOWN_STMT_HANDLER, moErr.MySQLCode())
		require.Equal(t, moerr.MySQLDefaultSqlState, moErr.SqlState())
		require.Equal(t,
			"Unknown prepared statement handler (stmt1) given to DEALLOCATE PREPARE",
			moErr.Error(),
		)
		return nil
	})
}

func Test_doResetClearsPreparedBinaryState(t *testing.T) {
	ctx := context.TODO()
	ses := &Session{
		prepareStmts: make(map[string]*PrepareStmt),
	}
	proc := testutil.NewProc(t)
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte("long-data"), false, proc.Mp()))
	params.GetNulls().Set(0)

	stmtName := "stmt1"
	prepareStmt := &PrepareStmt{
		Name:                stmtName,
		proc:                proc,
		params:              params,
		paramsMP:            proc.Mp(),
		getFromSendLongData: map[int]struct{}{0: {}},
	}
	defer prepareStmt.Close()
	ses.prepareStmts[stmtName] = prepareStmt

	require.NoError(t, doReset(ctx, ses, tree.NewReset(tree.Identifier(stmtName))))
	require.Nil(t, prepareStmt.params, "an explicit reset returns the parameter storage")
	require.Empty(t, prepareStmt.getFromSendLongData)
}

func Test_ExecRequestPrepareCommandMissingStmt(t *testing.T) {
	ctx := context.TODO()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	for _, tc := range []struct {
		name string
		cmd  CommandType
		want int64
	}{
		{name: "close", cmd: COM_STMT_CLOSE, want: 7},
		{name: "reset", cmd: COM_STMT_RESET, want: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses := newTestSession(t, ctrl)
			ec := newTestExecCtx(ctx, ctrl)
			stmtID := uint32(123)
			data := make([]byte, 4)
			binary.LittleEndian.PutUint32(data, stmtID)
			setRowCount(ses, ses.GetProc(), 7)
			if tc.cmd == COM_STMT_CLOSE {
				ses.appendErrorDiagnostic(1000, "previous diagnostic")
			}
			beforeDiagnostics := ses.diagnosticsSnapshot()

			resp, err := ExecRequest(ses, ec, &Request{cmd: tc.cmd, data: data})
			require.NoError(t, err)
			if tc.cmd == COM_STMT_CLOSE {
				require.Nil(t, resp)
			} else {
				require.NotNil(t, resp)
				require.Equal(t, ErrorResponse, resp.category)
				require.Equal(t, int(tc.cmd), resp.cmd)
				require.Error(t, resp.GetData().(error))
			}
			require.Equal(t, tc.want, ses.GetLastAffectedRows())
			require.Equal(t, tc.want, ses.GetProc().GetAffectedRows())
			if tc.cmd == COM_STMT_CLOSE {
				require.Equal(t, beforeDiagnostics, ses.diagnosticsSnapshot())
			}
		})
	}
}

func TestExecRequestStmtClosePreservesActiveTransaction(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	t.Cleanup(ses.Close)
	ec := newTestExecCtx(ctx, ctrl)
	ec.ses = ses
	require.NoError(t, ses.SetSessionSysVar(ctx, "mo_rollback_txn_on_error", int64(1)))
	ses.txnHandler.SetOptionBits(OPTION_BEGIN)
	ses.txnHandler.SetServerStatus(SERVER_STATUS_IN_TRANS)

	// A CLOSE must only release the handle, even if SQL planning would fail.
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().GetWorkspace().Return(newTestWorkspace()).AnyTimes()
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	txnOp.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	txnOp.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
	txnOp.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
	txnOp.EXPECT().ExitRunSqlWithToken(gomock.Any()).AnyTimes()
	txnOp.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
	ses.txnHandler.txnOp = txnOp
	ses.txnHandler.txnCtx = ctx
	storage := mock_frontend.NewMockEngine(ctrl)
	storage.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
	ses.txnHandler.storage = storage
	stmtID := uint32(123)
	stmtName := getPrepareStmtName(stmtID)
	stmt := &PrepareStmt{
		Name: stmtName,
		cursor: &preparedStmtCursor{
			owner: ses,
			bytes: 1,
		},
	}
	ses.preparedCursorBytes.Store(1)
	stmt.invalidateRewritePolicy()
	require.NoError(t, ses.SetPrepareStmt(ctx, stmtName, stmt))
	setRowCount(ses, ses.GetProc(), 7)
	ses.appendWarningDiagnostic(1259, "previous warning")
	ses.appendErrorDiagnostic(1000, "previous error")
	ses.AppendWarningCount(3)
	diagnostics := ses.diagnosticsSnapshot()

	oldBuild := buildPlanWithAuthorization
	t.Cleanup(func() { buildPlanWithAuthorization = oldBuild })
	deallocateCalled := false
	buildPlanWithAuthorization = func(reqCtx context.Context, session FeSession, compiler plan.CompilerContext, statement tree.Statement, input *plan.PlanningInput, _ *tree.Select) (*plan.Plan, error) {
		if _, ok := statement.(*tree.Deallocate); ok {
			deallocateCalled = true
			return nil, errors.New("injected deallocate planning failure")
		}
		return oldBuild(reqCtx, session, compiler, statement, input, nil)
	}

	data := make([]byte, 4)
	binary.LittleEndian.PutUint32(data, stmtID)
	resp, err := ExecRequest(ses, ec, &Request{cmd: COM_STMT_CLOSE, data: data})
	require.NoError(t, err)
	require.Nil(t, resp)
	require.Same(t, txnOp, ses.GetTxnHandler().GetTxn(), "CLOSE must preserve the active transaction")
	require.NotZero(t, ses.GetTxnHandler().GetServerStatus()&SERVER_STATUS_IN_TRANS)
	require.False(t, deallocateCalled)
	_, err = ses.getPrepareStmtAllowInvalidated(ctx, stmtName)
	require.Error(t, err, "CLOSE must remove an invalidated handle")
	require.Nil(t, stmt.cursor)
	require.Zero(t, ses.preparedCursorBytes.Load())
	require.Equal(t, diagnostics, ses.diagnosticsSnapshot())
	require.Equal(t, int64(7), ses.GetLastAffectedRows())
	require.Equal(t, int64(7), ses.GetProc().GetAffectedRows())
}

func Test_ExecRequestStmtExecuteErrorClearsPreparedBinaryState(t *testing.T) {
	ctx := context.TODO()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	ec := newTestExecCtx(ctx, ctrl)
	ses.appendErrorDiagnostic(1000, "stale diagnostic marker")
	stmtID := uint32(321)
	stmtName := getPrepareStmtName(stmtID)
	st := tree.NewPrepareString(tree.Identifier(stmtName), "select ?, ?")
	stmts, err := mysql.Parse(ctx, st.Sql, 1)
	require.NoError(t, err)
	compCtx := plan.NewEmptyCompilerContext(newPlanTestProcess(t))
	preparePlan, err := buildPlan(ctx, nil, compCtx, st)
	require.NoError(t, err)

	proc := ses.GetProc()
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte("leftover"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(params, []byte("leftover"), false, proc.Mp()))
	params.GetNulls().Set(1)

	prepareStmt := &PrepareStmt{
		Name:                stmtName,
		PreparePlan:         preparePlan,
		PrepareStmt:         stmts[0],
		proc:                proc,
		params:              params,
		paramsMP:            proc.Mp(),
		getFromSendLongData: map[int]struct{}{0: {}},
	}
	defer prepareStmt.Close()
	require.NoError(t, ses.SetPrepareStmt(ctx, stmtName, prepareStmt))

	data := make([]byte, 0, 10)
	buf := make([]byte, 4)
	binary.LittleEndian.PutUint32(buf, stmtID)
	data = append(data, buf...)
	data = append(data, 0)          // flag
	data = append(data, 0, 0, 0, 0) // iteration-count
	data = append(data, 0)          // null bitmap
	data = append(data, 0)          // use existing ParamTypes, which are empty

	resp, err := ExecRequest(ses, ec, &Request{cmd: COM_STMT_EXECUTE, data: data})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, ErrorResponse, resp.category)
	// The statement keeps its parameter storage for the next execution, but
	// no values, and no process still reads it.
	require.Same(t, params, prepareStmt.params)
	require.Zero(t, prepareStmt.params.Length())
	require.Nil(t, proc.GetPrepareParams())
	require.Empty(t, prepareStmt.getFromSendLongData)
	require.Zero(t, ses.diagnosticsSnapshot().length())
}

func TestExecuteStmtFetchAdvancesAndClosesCursor(t *testing.T) {
	writer := &testMysqlWriter{writeEOFOrOKFunc: func(uint16, uint16) error { return nil }}
	ses := &Session{
		feSessionImpl: feSessionImpl{
			respr:      NewMysqlResp(writer),
			txnHandler: &TxnHandler{},
		},
		prepareStmts: make(map[string]*PrepareStmt),
	}
	stmt := &PrepareStmt{
		Name: getPrepareStmtName(271),
		cursor: &preparedStmtCursor{result: &MysqlResultSet{
			Data: [][]interface{}{{int64(1)}, {int64(2)}, {int64(3)}},
		}, owner: ses, bytes: 1, maxBytes: 1, maxRows: 3},
	}
	ses.preparedCursorLimit.Store(1)
	ses.preparedCursorBytes.Store(1)
	ses.prepareStmts[strings.ToLower(stmt.Name)] = stmt

	data := make([]byte, 8)
	binary.LittleEndian.PutUint32(data[0:4], 271)
	binary.LittleEndian.PutUint32(data[4:8], 2)
	resp, err := executeStmtFetch(context.Background(), ses, data)
	require.NoError(t, err)
	require.Nil(t, resp)
	require.NotNil(t, stmt.cursor)
	require.Equal(t, uint64(2), stmt.cursor.offset)

	resp, err = executeStmtFetch(context.Background(), ses, data)
	require.NoError(t, err)
	require.Nil(t, resp)
	require.Nil(t, stmt.cursor)
	require.Zero(t, ses.preparedCursorBytes.Load())
}

func TestExecuteStmtFetchRejectsInvalidatedPreparedStatement(t *testing.T) {
	writer := &testMysqlWriter{writeEOFOrOKFunc: func(uint16, uint16) error { return nil }}
	ses := &Session{
		feSessionImpl: feSessionImpl{
			respr:      NewMysqlResp(writer),
			txnHandler: &TxnHandler{},
		},
		prepareStmts: make(map[string]*PrepareStmt),
	}
	stmt := &PrepareStmt{
		Name: getPrepareStmtName(274),
		cursor: &preparedStmtCursor{
			result: &MysqlResultSet{Data: [][]interface{}{{int64(1)}}},
			owner:  ses,
			bytes:  1,
		},
	}
	ses.preparedCursorBytes.Store(1)
	ses.prepareStmts[strings.ToLower(stmt.Name)] = stmt
	stmt.invalidateRewritePolicy()

	data := make([]byte, 8)
	binary.LittleEndian.PutUint32(data[0:4], 274)
	binary.LittleEndian.PutUint32(data[4:8], 1)
	resp, err := executeStmtFetch(context.Background(), ses, data)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, ErrorResponse, resp.category)
	require.True(t, moerr.IsMoErrCode(resp.GetData().(error), moerr.ErrNeedReprepare))
	require.Nil(t, stmt.cursor)
	require.Zero(t, ses.preparedCursorBytes.Load())
}

func TestResetInvalidatedCleansCursor(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	stmtID := uint32(276)
	stmt := &PrepareStmt{
		Name:                getPrepareStmtName(stmtID),
		getFromSendLongData: map[int]struct{}{0: {}},
		cursor: &preparedStmtCursor{
			owner:  ses,
			result: &MysqlResultSet{Data: [][]interface{}{{int64(1)}}},
			bytes:  1,
		},
	}
	ses.preparedCursorBytes.Store(1)
	stmt.invalidateRewritePolicy()
	require.NoError(t, ses.SetPrepareStmt(ctx, stmt.Name, stmt))

	require.NoError(t, doReset(ctx, ses, tree.NewReset(tree.Identifier(stmt.Name))))
	require.True(t, stmt.rewritePolicyInvalidated.Load())
	require.Nil(t, stmt.cursor)
	require.Zero(t, ses.preparedCursorBytes.Load())
	require.Empty(t, stmt.getFromSendLongData)

	_, err := ses.GetPrepareStmt(ctx, stmt.Name)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNeedReprepare))
}

func TestParseStmtExecuteRejectsInvalidatedPreparedStatement(t *testing.T) {
	stmtID := uint32(275)
	stmt := &PrepareStmt{Name: getPrepareStmtName(stmtID)}
	ses := &Session{prepareStmts: map[string]*PrepareStmt{strings.ToLower(stmt.Name): stmt}}
	stmt.invalidateRewritePolicy()

	data := make([]byte, 4)
	binary.LittleEndian.PutUint32(data, stmtID)
	_, got, err := parseStmtExecute(context.Background(), ses, data)
	require.Error(t, err)
	require.Same(t, stmt, got)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNeedReprepare))
}

func TestExecuteStmtFetchEmptyCursorClosesOnFirstFetch(t *testing.T) {
	var status uint16
	writer := &testMysqlWriter{writeEOFOrOKFunc: func(_, got uint16) error {
		status = got
		return nil
	}}
	ses := &Session{
		feSessionImpl: feSessionImpl{
			respr:      NewMysqlResp(writer),
			txnHandler: &TxnHandler{},
		},
		prepareStmts: make(map[string]*PrepareStmt),
	}
	stmt := &PrepareStmt{
		Name:   getPrepareStmtName(272),
		cursor: &preparedStmtCursor{result: &MysqlResultSet{}},
	}
	ses.prepareStmts[strings.ToLower(stmt.Name)] = stmt

	data := make([]byte, 8)
	binary.LittleEndian.PutUint32(data[0:4], 272)
	binary.LittleEndian.PutUint32(data[4:8], 32)
	resp, err := executeStmtFetch(context.Background(), ses, data)
	require.NoError(t, err)
	require.Nil(t, resp)
	require.Nil(t, stmt.cursor)
	require.Zero(t, status&SERVER_STATUS_CURSOR_EXISTS)
	require.NotZero(t, status&SERVER_STATUS_LAST_ROW_SENT)
}

func TestExecuteStmtFetchBitColumn(t *testing.T) {
	sv, err := getSystemVariables("test/system_vars_config.toml")
	require.NoError(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)
	setSessionAlloc("", NewLeakCheckAllocator())

	conn := &testConn{}
	ioses, err := NewIOSession(conn, pu, "")
	require.NoError(t, err)
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
	t.Cleanup(proto.Close)
	ses := NewSession(context.Background(), "", proto, nil)
	proto.ses = ses
	ses.SetCmd(COM_STMT_FETCH)
	ses.prepareStmts = make(map[string]*PrepareStmt)

	column := &MysqlColumn{}
	column.SetName("b")
	column.SetColumnType(defines.MYSQL_TYPE_BIT)
	column.SetLength(8)
	stmt := &PrepareStmt{
		Name: getPrepareStmtName(273),
		cursor: &preparedStmtCursor{result: &MysqlResultSet{
			Columns: []Column{column},
			Data:    [][]any{{uint64(0xab)}},
		}},
	}
	ses.prepareStmts[strings.ToLower(stmt.Name)] = stmt

	data := make([]byte, 8)
	binary.LittleEndian.PutUint32(data[0:4], 273)
	binary.LittleEndian.PutUint32(data[4:8], 1)
	resp, err := executeStmtFetch(context.Background(), ses, data)
	require.NoError(t, err)
	require.Nil(t, resp)
	require.Nil(t, stmt.cursor)
	packets := splitProtocolPackets(t, conn.data)
	require.Len(t, packets, 2)
	// COM_STMT_FETCH uses a binary row: OK header, one-byte null bitmap,
	// then the length-encoded BIT payload.  The value must be emitted as the
	// requested one-byte big-endian representation, not as an unsupported
	// generic uint64 value.
	require.Equal(t, []byte{defines.OKHeader, 0, 1, 0xab}, packets[0])
	require.Equal(t, byte(defines.EOFHeader), packets[1][0])
}

func TestNewPreparedStmtCursorUsesSessionBudget(t *testing.T) {
	noSession := newPreparedStmtCursor(nil)
	require.Equal(t, preparedCursorDefaultMaxBytes, noSession.maxBytes)
	require.Equal(t, preparedCursorMaxRows, noSession.maxRows)

	ses := &Session{}
	ses.preparedCursorLimit.Store(8 * preparedCursorBytesPerMegabyte)
	withSession := newPreparedStmtCursor(ses)
	require.Equal(t, uint64(8*preparedCursorBytesPerMegabyte), withSession.maxBytes)
	require.Same(t, ses, withSession.owner)
}

func TestPreparedCursorLimitFollowsDynamicSessionValue(t *testing.T) {
	ses := &Session{
		feSessionImpl: feSessionImpl{
			sesSysVars: &SystemVariables{mp: map[string]interface{}{
				QueryResultMaxsize: uint64(8),
			}},
		},
	}

	first := newPreparedStmtCursor(ses)
	require.Equal(t, uint64(8*preparedCursorBytesPerMegabyte), first.maxBytes)

	// Closing a cursor must not freeze the session budget. A subsequent
	// cursor observes both decreases and increases to the dynamic variable.
	ses.sesSysVars.Set(QueryResultMaxsize, uint64(1))
	first.close()
	second := newPreparedStmtCursor(ses)
	require.Equal(t, uint64(preparedCursorBytesPerMegabyte), second.maxBytes)

	// Lowering the limit while another cursor owns bytes rejects additional
	// retention; raising it permits the next batch without losing accounting.
	ses.preparedCursorBytes.Store(2 * preparedCursorBytesPerMegabyte)
	require.False(t, ses.tryReservePreparedCursorBytes(preparedCursorBytesPerMegabyte, second.maxBytes))
	ses.sesSysVars.Set(QueryResultMaxsize, uint64(4))
	require.True(t, ses.tryReservePreparedCursorBytes(preparedCursorBytesPerMegabyte, second.maxBytes))
	ses.releasePreparedCursorBytes(3 * preparedCursorBytesPerMegabyte)
	second.close()
	require.Zero(t, ses.preparedCursorBytes.Load())
	third := newPreparedStmtCursor(ses)
	require.Equal(t, uint64(4*preparedCursorBytesPerMegabyte), third.maxBytes)
	third.close()
}

func TestPreparedCursorLimitHonorsExplicitZero(t *testing.T) {
	ses := &Session{
		feSessionImpl: feSessionImpl{
			sesSysVars: &SystemVariables{mp: map[string]interface{}{
				QueryResultMaxsize: uint64(0),
			}},
		},
	}
	cursor := newPreparedStmtCursor(ses)
	require.True(t, cursor.maxBytesSet)
	require.Zero(t, cursor.maxBytes)

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := allocTestBatch(mp, []string{"v"}, []types.Type{types.T_int64.ToType()}, 1)
	defer bat.Clean(mp)
	stmt := &PrepareStmt{cursor: cursor}
	err := capturePreparedCursorBatch(ses, &ExecCtx{
		reqCtx:      context.Background(),
		prepareStmt: stmt,
	}, bat)
	require.ErrorContains(t, err, "memory limit")
	require.Zero(t, ses.preparedCursorBytes.Load())
	stmt.closeCursor()
}

func TestPreparedCursorReuseAfterOversizeRejection(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(1)
	defer bat.Clean(mp)

	newStatement := func() *PrepareStmt {
		return &PrepareStmt{cursor: &preparedStmtCursor{
			result:      &MysqlResultSet{Columns: []Column{&MysqlColumn{}}},
			maxBytes:    preparedCursorBytesPerMegabyte,
			maxBytesSet: true,
			maxRows:     preparedCursorMaxRows,
		}}
	}
	ses := &Session{}
	stmt := newStatement()
	defer stmt.closeCursor()
	ctx := &ExecCtx{reqCtx: context.Background(), prepareStmt: stmt}

	large := []byte(strings.Repeat("x", 2*int(preparedCursorBytesPerMegabyte)))
	require.NoError(t, vector.AppendBytes(vec, large, false, mp))
	err := capturePreparedCursorBatch(ses, ctx, bat)
	require.ErrorContains(t, err, "prepared cursor result exceeds")
	require.Empty(t, stmt.cursor.result.Data)
	require.Zero(t, ses.preparedCursorBytes.Load())

	// Expression reset retains the old allocation for reuse, but the cursor
	// retains only values extracted from the current batch, not that capacity.
	retained := bat.Allocated()
	require.Greater(t, retained, int(preparedCursorBytesPerMegabyte))
	vec.CleanOnlyData()
	require.Equal(t, retained, bat.Allocated())
	require.NoError(t, vector.AppendBytes(vec, []byte("1"), false, mp))
	bat.SetRowCount(1)

	smallEstimate, err := estimatePreparedCursorBatchBytes(bat)
	require.NoError(t, err)
	require.NoError(t, capturePreparedCursorBatch(ses, ctx, bat))
	require.Less(t, smallEstimate, uint64(preparedCursorBytesPerMegabyte))
	require.Equal(t, smallEstimate, stmt.cursor.bytes)
	require.Equal(t, smallEstimate, ses.preparedCursorBytes.Load())

	other := newStatement()
	defer other.closeCursor()
	otherCtx := &ExecCtx{reqCtx: context.Background(), prepareStmt: other}
	require.NoError(t, capturePreparedCursorBatch(ses, otherCtx, bat))
	require.Equal(t, stmt.cursor.bytes+other.cursor.bytes, ses.preparedCursorBytes.Load())

	// fillResultSet clones variable-width values. Mutating the reusable source
	// after capture must not change either retained result.
	vec.GetBytesAt(0)[0] = 'x'
	require.Equal(t, []byte("1"), stmt.cursor.result.Data[0][0])
	require.Equal(t, []byte("1"), other.cursor.result.Data[0][0])

	otherBytes := other.cursor.bytes
	stmt.cursor.resetAttempt()
	require.Zero(t, stmt.cursor.bytes)
	require.Zero(t, stmt.cursor.result.GetRowCount())
	require.Equal(t, otherBytes, ses.preparedCursorBytes.Load())
	stmt.closeCursor()
	require.Equal(t, otherBytes, ses.preparedCursorBytes.Load(), "close after reset must not release twice")
	other.closeCursor()
	require.Zero(t, ses.preparedCursorBytes.Load())
}

func TestEstimatePreparedCursorBatchBytesChargesConstByteCopies(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	payload := []byte(strings.Repeat("x", 600000))
	vec, err := vector.NewConstBytes(types.T_varchar.ToType(), payload, 2, mp)
	require.NoError(t, err)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(2)
	defer bat.Clean(mp)

	ses := &Session{}
	stmt := &PrepareStmt{cursor: &preparedStmtCursor{
		result:      &MysqlResultSet{Columns: []Column{&MysqlColumn{}}},
		maxBytes:    preparedCursorBytesPerMegabyte,
		maxBytesSet: true,
		maxRows:     preparedCursorMaxRows,
	}}
	defer stmt.closeCursor()
	ctx := &ExecCtx{reqCtx: context.Background(), prepareStmt: stmt}

	// safeRefSlice=false clones the same constant payload once per logical row.
	// Charging its single physical area once would admit more than 1 MB of rows.
	err = capturePreparedCursorBatch(ses, ctx, bat)
	require.ErrorContains(t, err, "prepared cursor result exceeds")
	require.Empty(t, stmt.cursor.result.Data)
	require.Zero(t, ses.preparedCursorBytes.Load())

	estimated, err := estimatePreparedCursorBatchBytes(bat)
	require.NoError(t, err)
	require.GreaterOrEqual(t, estimated, uint64(2*len(payload)))
}

func TestPreparedCursorConstJSONCopiesStayWithinBudget(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	value, err := types.ParseStringToByteJson("\"" + strings.Repeat("x", 600000) + "\"")
	require.NoError(t, err)
	encoded, err := value.Marshal()
	require.NoError(t, err)
	require.Equal(t, bytejson.TpCodeString, encoded[0])
	require.Len(t, value.GetString(), 600000)
	require.NoError(t, bytejson.ValidateStoredJSONDocument(types.DecodeJson(encoded)))

	vec, err := vector.NewConstBytes(types.T_json.ToType(), encoded, 2, mp)
	require.NoError(t, err)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(2)
	defer bat.Clean(mp)

	ses := &Session{}
	stmt := &PrepareStmt{cursor: &preparedStmtCursor{
		result:      &MysqlResultSet{Columns: []Column{&MysqlColumn{}}},
		maxBytes:    preparedCursorBytesPerMegabyte,
		maxBytesSet: true,
		maxRows:     preparedCursorMaxRows,
	}}
	defer stmt.closeCursor()
	ctx := &ExecCtx{reqCtx: context.Background(), prepareStmt: stmt}

	// DecodeJson retains the cloned input buffer. Two logical rows therefore
	// retain two encoded payloads although the constant vector stores only one.
	err = capturePreparedCursorBatch(ses, ctx, bat)
	require.ErrorContains(t, err, "prepared cursor result exceeds")
	require.Empty(t, stmt.cursor.result.Data)
	require.Zero(t, ses.preparedCursorBytes.Load())

	extra, err := estimatePreparedCursorMaterializedBytes(bat)
	require.NoError(t, err)
	require.Equal(t, uint64(len(encoded)), extra)
	estimated, err := estimatePreparedCursorBatchBytes(bat)
	require.NoError(t, err)
	require.GreaterOrEqual(t, estimated, uint64(2*len(encoded)))

	stmt.cursor.maxBytes = estimated
	require.NoError(t, capturePreparedCursorBatch(ses, ctx, bat))
	require.Len(t, stmt.cursor.result.Data, 2)
	first := stmt.cursor.result.Data[0][0].(bytejson.ByteJson)
	second := stmt.cursor.result.Data[1][0].(bytejson.ByteJson)
	firstEncoded, err := first.Marshal()
	require.NoError(t, err)
	secondEncoded, err := second.Marshal()
	require.NoError(t, err)
	require.Equal(t, encoded, firstEncoded)
	require.Equal(t, encoded, secondEncoded)
	first.Data[len(first.Data)-1] = 'y'
	require.NotEqual(t, first.Data[len(first.Data)-1], second.Data[len(second.Data)-1],
		"constant JSON rows must not share their retained clone")
	stmt.closeCursor()
	require.Zero(t, ses.preparedCursorBytes.Load())
}

func TestPreparedCursorDictByteCopiesStayWithinBudget(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	encode := func(rows, nullEvery int, values ...[]byte) (*vector.Vector, *vector.Vector) {
		src := vector.NewVec(types.T_varchar.ToType(), mp)
		for row := 0; row < rows; row++ {
			isNull := nullEvery > 0 && row%nullEvery == 0
			require.NoError(t, vector.AppendBytes(src, values[row%len(values)], isNull, mp))
		}
		dict := vector.NewVec(types.T_varchar.ToType(), mp)
		ok, err := vector.EncodeDict(dict, src, mp)
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, dict.IsDict())
		require.Equal(t, len(values), dict.DictLen())
		require.Len(t, dict.DictCodes(), rows)
		require.Equal(t, rows+len(dict.GetArea()), dict.Size())
		return src, dict
	}
	newStatement := func() *PrepareStmt {
		return &PrepareStmt{cursor: &preparedStmtCursor{
			result:      &MysqlResultSet{Columns: []Column{&MysqlColumn{}}},
			maxBytes:    preparedCursorBytesPerMegabyte,
			maxBytesSet: true,
			maxRows:     preparedCursorMaxRows,
		}}
	}

	payload := []byte(strings.Repeat("x", 30000))
	t.Run("oversize_rejected_before_retention", func(t *testing.T) {
		const rows = 51
		src, dict := encode(rows, 0, payload)
		defer src.Free(mp)
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = dict
		bat.SetRowCount(rows)
		defer bat.Clean(mp)
		ses := &Session{}
		stmt := newStatement()
		defer stmt.closeCursor()
		ctx := &ExecCtx{reqCtx: context.Background(), prepareStmt: stmt}

		err := capturePreparedCursorBatch(ses, ctx, bat)
		require.ErrorContains(t, err, "prepared cursor result exceeds")
		require.Empty(t, stmt.cursor.result.Data)
		require.Zero(t, ses.preparedCursorBytes.Load())
		extra, err := estimatePreparedCursorMaterializedBytes(bat)
		require.NoError(t, err)
		require.Equal(t, uint64((rows-1)*len(payload)), extra)
	})

	t.Run("dictionary_nulls_below_limit", func(t *testing.T) {
		const rows = 51
		src, dict := encode(rows, 2, payload)
		defer src.Free(mp)
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = dict
		bat.SetRowCount(rows)
		defer bat.Clean(mp)
		ses := &Session{}
		stmt := newStatement()
		defer stmt.closeCursor()
		ctx := &ExecCtx{reqCtx: context.Background(), prepareStmt: stmt}

		require.NoError(t, capturePreparedCursorBatch(ses, ctx, bat))
		require.Len(t, stmt.cursor.result.Data, rows)
		for row := 0; row < rows; row++ {
			if row%2 == 0 {
				require.Nil(t, stmt.cursor.result.Data[row][0])
			} else {
				require.Equal(t, payload, stmt.cursor.result.Data[row][0])
			}
		}
		// Twenty-five non-NULL rows need twenty-four copies beyond the one
		// dictionary entry already represented by Size.
		extra, err := estimatePreparedCursorMaterializedBytes(bat)
		require.NoError(t, err)
		require.Equal(t, uint64(24*len(payload)), extra)
		stmt.closeCursor()
		require.Zero(t, ses.preparedCursorBytes.Load())
	})

	t.Run("multiple_entries_not_double_charged", func(t *testing.T) {
		const rows = 102
		first := []byte(strings.Repeat("a", 1000))
		second := []byte(strings.Repeat("b", 1000))
		src, dict := encode(rows, 0, first, second)
		defer src.Free(mp)
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = dict
		bat.SetRowCount(rows)
		defer bat.Clean(mp)
		ses := &Session{}
		stmt := newStatement()
		defer stmt.closeCursor()
		ctx := &ExecCtx{reqCtx: context.Background(), prepareStmt: stmt}

		require.NoError(t, capturePreparedCursorBatch(ses, ctx, bat))
		extra, err := estimatePreparedCursorMaterializedBytes(bat)
		require.NoError(t, err)
		// Only the second and later uses of either code are additional to Size.
		require.Equal(t, uint64((rows-2)*1000), extra)
		rowBytes := uint64(len(bat.Vecs))*32 + 64
		require.Equal(t, uint64(bat.Size())+uint64(rows)*rowBytes+extra, stmt.cursor.bytes)
		stmt.closeCursor()
		require.Zero(t, ses.preparedCursorBytes.Load())
	})
}

func TestPreparedCursorMaterializedCopyControls(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	newStatement := func() *PrepareStmt {
		return &PrepareStmt{cursor: &preparedStmtCursor{
			result:      &MysqlResultSet{Columns: []Column{&MysqlColumn{}}},
			maxBytes:    preparedCursorBytesPerMegabyte,
			maxBytesSet: true,
			maxRows:     preparedCursorMaxRows,
		}}
	}

	t.Run("const_null_has_no_copies", func(t *testing.T) {
		vec := vector.NewConstNull(types.T_json.ToType(), 2, mp)
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vec
		bat.SetRowCount(2)
		defer bat.Clean(mp)
		ses := &Session{}
		stmt := newStatement()
		defer stmt.closeCursor()
		ctx := &ExecCtx{reqCtx: context.Background(), prepareStmt: stmt}
		require.NoError(t, capturePreparedCursorBatch(ses, ctx, bat))
		require.Len(t, stmt.cursor.result.Data, 2)
		require.Nil(t, stmt.cursor.result.Data[0][0])
		require.Nil(t, stmt.cursor.result.Data[1][0])
		extra, err := estimatePreparedCursorMaterializedBytes(bat)
		require.NoError(t, err)
		require.Zero(t, extra)
	})

	t.Run("ordinary_flat_json_unchanged", func(t *testing.T) {
		value, err := types.ParseStringToByteJson("\"" + strings.Repeat("x", 600000) + "\"")
		require.NoError(t, err)
		encoded, err := value.Marshal()
		require.NoError(t, err)
		vec := vector.NewVec(types.T_json.ToType(), mp)
		require.NoError(t, vector.AppendBytes(vec, encoded, false, mp))
		require.NoError(t, vector.AppendBytes(vec, encoded, false, mp))
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vec
		bat.SetRowCount(2)
		defer bat.Clean(mp)
		ses := &Session{}
		stmt := newStatement()
		defer stmt.closeCursor()
		ctx := &ExecCtx{reqCtx: context.Background(), prepareStmt: stmt}

		extra, err := estimatePreparedCursorMaterializedBytes(bat)
		require.NoError(t, err)
		require.Zero(t, extra)
		rowBytes := uint64(len(bat.Vecs))*32 + 64
		estimated, err := estimatePreparedCursorBatchBytes(bat)
		require.NoError(t, err)
		require.Equal(t, uint64(bat.Size())+2*rowBytes, estimated)
		err = capturePreparedCursorBatch(ses, ctx, bat)
		require.ErrorContains(t, err, "prepared cursor result exceeds")
		require.Empty(t, stmt.cursor.result.Data)
		require.Zero(t, ses.preparedCursorBytes.Load())
	})

	t.Run("constant_json_copy_overflow", func(t *testing.T) {
		value, err := types.ParseStringToByteJson("\"x\"")
		require.NoError(t, err)
		encoded, err := value.Marshal()
		require.NoError(t, err)
		require.Len(t, encoded, 3)
		vec, err := vector.NewConstBytes(types.T_json.ToType(), encoded, math.MaxInt, mp)
		require.NoError(t, err)
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vec
		bat.SetRowCount(math.MaxInt)
		defer bat.Clean(mp)
		_, err = estimatePreparedCursorMaterializedBytes(bat)
		require.ErrorContains(t, err, "overflow")
		_, err = estimatePreparedCursorBatchBytes(bat)
		require.ErrorContains(t, err, "overflow")
	})
}

func TestEstimatePreparedCursorBatchBytesIncludesArrayDisplay(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	vec := vector.NewVec(types.T_array_uint8.ToType(), mp)
	values := make([]uint8, types.MaxArrayDimension)
	for i := range values {
		values[i] = 255
	}
	require.NoError(t, vector.AppendArray(vec, values, false, mp))
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(1)
	defer bat.Clean(mp)

	estimated, err := estimatePreparedCursorBatchBytes(bat)
	require.NoError(t, err)
	displayBytes := uint64(len(types.ArrayToString(values)))
	require.GreaterOrEqual(t, estimated, displayBytes)
}

func TestEstimatePreparedCursorMaterializedBytesArrayAndDecimalFamilies(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	arrayCases := []struct {
		name string
		make func(*vector.Vector) error
	}{
		{name: "float32", make: func(vec *vector.Vector) error {
			return vector.AppendArray(vec, []float32{1.25, 2.5}, false, mp)
		}},
		{name: "float64", make: func(vec *vector.Vector) error {
			return vector.AppendArray(vec, []float64{1.25, 2.5}, false, mp)
		}},
		{name: "bf16", make: func(vec *vector.Vector) error {
			return vector.AppendArray(vec, []types.BF16{1, 2}, false, mp)
		}},
		{name: "float16", make: func(vec *vector.Vector) error {
			return vector.AppendArray(vec, []types.Float16{1, 2}, false, mp)
		}},
		{name: "int8", make: func(vec *vector.Vector) error {
			return vector.AppendArray(vec, []int8{1, 2}, false, mp)
		}},
	}
	for _, tc := range arrayCases {
		t.Run(tc.name, func(t *testing.T) {
			var oid types.T
			switch tc.name {
			case "float32":
				oid = types.T_array_float32
			case "float64":
				oid = types.T_array_float64
			case "bf16":
				oid = types.T_array_bf16
			case "float16":
				oid = types.T_array_float16
			case "int8":
				oid = types.T_array_int8
			}
			vec := vector.NewVec(oid.ToType(), mp)
			require.NoError(t, tc.make(vec))
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vec
			bat.SetRowCount(1)
			defer bat.Clean(mp)
			estimated, err := estimatePreparedCursorMaterializedBytes(bat)
			require.NoError(t, err)
			require.Positive(t, estimated)
		})
	}

	for _, tc := range []struct {
		name string
		typ  types.Type
		text string
	}{
		{name: "decimal64", typ: types.New(types.T_decimal64, 18, 2), text: "12.34"},
		{name: "decimal128", typ: types.New(types.T_decimal128, 38, 4), text: "1234.5678"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vec := vector.NewVec(tc.typ, mp)
			switch tc.typ.Oid {
			case types.T_decimal64:
				value, err := types.ParseDecimal64(tc.text, tc.typ.Width, tc.typ.Scale)
				require.NoError(t, err)
				require.NoError(t, vector.AppendFixed(vec, value, false, mp))
			case types.T_decimal128:
				value, err := types.ParseDecimal128(tc.text, tc.typ.Width, tc.typ.Scale)
				require.NoError(t, err)
				require.NoError(t, vector.AppendFixed(vec, value, false, mp))
			}
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vec
			bat.SetRowCount(1)
			defer bat.Clean(mp)
			estimated, err := estimatePreparedCursorMaterializedBytes(bat)
			require.NoError(t, err)
			require.GreaterOrEqual(t, estimated, uint64(len(tc.text)+32))
		})
	}

}

func TestPreparedCursorDecimal256MaterializationBoundAndRollback(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	typ := types.New(types.T_decimal256, 65, 0)
	value, err := types.ParseDecimal256(strings.Repeat("9", 65), typ.Width, typ.Scale)
	require.NoError(t, err)
	vec := vector.NewVec(typ, mp)
	require.NoError(t, vector.AppendFixed(vec, value, false, mp))
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(1)
	defer bat.Clean(mp)

	display := value.Format(typ.Scale)
	estimated, err := estimatePreparedCursorBatchBytes(bat)
	require.NoError(t, err)
	require.GreaterOrEqual(t, estimated, uint64(len(display))+32)

	ses := &Session{}
	stmt := &PrepareStmt{cursor: &preparedStmtCursor{
		result:   &MysqlResultSet{Columns: []Column{&MysqlColumn{}}},
		maxBytes: estimated - 1,
		maxRows:  1,
	}}
	ctx := &ExecCtx{reqCtx: context.Background(), prepareStmt: stmt}
	err = capturePreparedCursorBatch(ses, ctx, bat)
	require.ErrorContains(t, err, "memory limit")
	require.Empty(t, stmt.cursor.result.Data)
	require.Zero(t, ses.preparedCursorBytes.Load())

	stmt.cursor.maxBytes = estimated
	require.NoError(t, capturePreparedCursorBatch(ses, ctx, bat))
	require.Equal(t, display, stmt.cursor.result.Data[0][0])
	stmt.closeCursor()
	require.Zero(t, ses.preparedCursorBytes.Load())
}

func TestPreparedCursorGeometryMaterializationBoundAndRollback(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	points := make([]geo.Coord, 5000)
	for i := range points {
		points[i] = geo.Coord{X: float64(i) + 0.123456, Y: float64(i%97) + 0.654321}
	}
	line := geo.LineString{Points: points}
	line32, err := geo.WriteWKBFloat32(line)
	require.NoError(t, err)

	for _, tc := range []struct {
		name    string
		typ     types.T
		payload []byte
	}{
		{name: "geometry", typ: types.T_geometry, payload: geo.WriteWKB(line)},
		{name: "geometry32", typ: types.T_geometry32, payload: line32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vec := vector.NewVec(tc.typ.ToType(), mp)
			require.NoError(t, vector.AppendBytes(vec, tc.payload, false, mp))
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vec
			bat.SetRowCount(1)
			defer bat.Clean(mp)

			wantText, err := planfunction.GeometryPayloadToText(tc.payload)
			require.NoError(t, err)
			estimated, err := estimatePreparedCursorBatchBytes(bat)
			require.NoError(t, err)
			// The WKT allocation is retained in cursor.result.Data. The
			// reservation must include it in addition to the compact WKB.
			require.GreaterOrEqual(t, estimated, uint64(len(wantText))+32)

			ses := &Session{}
			stmt := &PrepareStmt{cursor: &preparedStmtCursor{
				result:   &MysqlResultSet{Columns: []Column{&MysqlColumn{}}},
				maxBytes: estimated - 1,
				maxRows:  1,
			}}
			ctx := &ExecCtx{reqCtx: context.Background(), prepareStmt: stmt}
			err = capturePreparedCursorBatch(ses, ctx, bat)
			require.ErrorContains(t, err, "memory limit")
			require.Empty(t, stmt.cursor.result.Data)
			require.Zero(t, ses.preparedCursorBytes.Load())

			stmt.cursor.maxBytes = estimated
			require.NoError(t, capturePreparedCursorBatch(ses, ctx, bat))
			require.Equal(t, []byte(wantText), stmt.cursor.result.Data[0][0])
			stmt.closeCursor()
			require.Zero(t, ses.preparedCursorBytes.Load())
		})
	}
}

func TestPreparedCursorHelpersRejectInvalidStateAndReleaseSafely(t *testing.T) {
	require.NoError(t, func() error {
		_, err := estimatePreparedCursorBatchBytes(nil)
		return err
	}())
	require.True(t, (&Session{}).tryReservePreparedCursorBytes(0, 0))
	fallbackSession := &Session{}
	require.True(t, fallbackSession.tryReservePreparedCursorBytes(1, 2))
	fallbackSession.releasePreparedCursorBytes(1)
	var nilSession *Session
	require.True(t, nilSession.tryReservePreparedCursorBytes(1, 1))
	nilSession.releasePreparedCursorBytes(1)

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := allocTestBatch(mp, []string{"v"}, []types.Type{types.T_int64.ToType()}, 1)
	defer bat.Clean(mp)
	require.NoError(t, capturePreparedCursorBatch(&Session{}, &ExecCtx{reqCtx: context.Background()}, nil))
	require.Error(t, capturePreparedCursorBatch(&Session{}, nil, bat))
	require.Error(t, capturePreparedCursorBatch(&Session{}, &ExecCtx{reqCtx: context.Background()}, bat))

	ses := &Session{}
	stmt := &PrepareStmt{cursor: &preparedStmtCursor{
		result:   &MysqlResultSet{Columns: []Column{&MysqlColumn{}}},
		maxBytes: preparedCursorDefaultMaxBytes,
		maxRows:  preparedCursorMaxRows,
	}}
	ctx := &ExecCtx{reqCtx: context.Background(), prepareStmt: stmt}
	require.NoError(t, capturePreparedCursorBatch(ses, ctx, bat))
	require.Same(t, ses, stmt.cursor.owner)
	stmt.closeCursor()

	ses.preparedCursorBytes.Store(3)
	ses.releasePreparedCursorBytes(5)
	require.Zero(t, ses.preparedCursorBytes.Load())
	ses.releasePreparedCursorBytes(1)
}

func TestCapturePreparedCursorBatchEnforcesRowAndCursorLimits(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := allocTestBatch(mp, []string{"v"}, []types.Type{types.T_int64.ToType()}, 2)
	defer bat.Clean(mp)

	rowLimited := &PrepareStmt{cursor: &preparedStmtCursor{
		result:   &MysqlResultSet{Columns: []Column{&MysqlColumn{}}, Data: [][]interface{}{{int64(1)}}},
		maxRows:  1,
		maxBytes: preparedCursorDefaultMaxBytes,
	}}
	err := capturePreparedCursorBatch(&Session{}, &ExecCtx{reqCtx: context.Background(), prepareStmt: rowLimited}, bat)
	require.ErrorContains(t, err, "row limit")

	sized := &PrepareStmt{cursor: &preparedStmtCursor{
		result:   &MysqlResultSet{Columns: []Column{&MysqlColumn{}}},
		maxRows:  preparedCursorMaxRows,
		maxBytes: 1,
	}}
	err = capturePreparedCursorBatch(&Session{}, &ExecCtx{reqCtx: context.Background(), prepareStmt: sized}, bat)
	require.ErrorContains(t, err, "memory limit")
}

func TestCapturePreparedCursorBatchBoundsAndReleasesSessionBudget(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := allocTestBatch(mp, []string{"v"}, []types.Type{types.T_int64.ToType()}, 4096)
	defer bat.Clean(mp)

	estimated, err := estimatePreparedCursorBatchBytes(bat)
	require.NoError(t, err)
	ses := &Session{}
	stmt := &PrepareStmt{cursor: &preparedStmtCursor{
		result:   &MysqlResultSet{Columns: []Column{&MysqlColumn{}}},
		maxBytes: estimated,
		maxRows:  4096,
	}}
	ctx := &ExecCtx{reqCtx: context.Background(), prepareStmt: stmt}

	require.NoError(t, capturePreparedCursorBatch(ses, ctx, bat))
	require.Equal(t, uint64(4096), stmt.cursor.result.GetRowCount())
	require.Equal(t, estimated, ses.preparedCursorBytes.Load())

	// The next batch is rejected before another row is copied into the
	// retained result, and the cursor still owns exactly the first batch.
	err = capturePreparedCursorBatch(ses, ctx, bat)
	require.ErrorContains(t, err, "prepared cursor result exceeds the")
	require.Equal(t, uint64(4096), stmt.cursor.result.GetRowCount())

	stmt.closeCursor()
	require.Zero(t, ses.preparedCursorBytes.Load())
}

func TestCapturePreparedCursorBatchErrorReleasesSessionBudget(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := allocTestBatch(mp, []string{"unsupported"}, []types.Type{types.T_any.ToType()}, 1)
	defer bat.Clean(mp)

	ses := &Session{}
	stmt := &PrepareStmt{cursor: &preparedStmtCursor{
		result:   &MysqlResultSet{Columns: []Column{&MysqlColumn{}}},
		maxBytes: preparedCursorDefaultMaxBytes,
		maxRows:  preparedCursorMaxRows,
	}}
	ctx := &ExecCtx{reqCtx: context.Background(), prepareStmt: stmt}

	err := capturePreparedCursorBatch(ses, ctx, bat)
	require.Error(t, err)
	require.Empty(t, stmt.cursor.result.Data)
	require.Zero(t, ses.preparedCursorBytes.Load())
	stmt.closeCursor()
}

// Retry-discard oracle (#30359 review N1): a cursor EXECUTE retains its
// rows without publishing them, so a failed generation's captured prefix,
// byte reservation and staged saved-result blocks survive the statement
// retry unless the armed hook releases them. The cursor's frozen column
// metadata is statement-lifetime state: production installs it exactly once
// per EXECUTE before the pipeline starts (result_row_stmt.go
// setPreparedCursorColumns) and the compiler's internal retry never repeats
// the installation, so the discard must preserve it while releasing the
// attempt's rows and reservation. After the discard the retried generation
// re-captures into the kept cursor shell and decodes exactly its own rows,
// and an empty retried generation keeps the metadata the EXECUTE response
// guard requires. The hook arms only for cursor executes, and the
// front-end helper tolerates empty state.
func TestRetryDiscardOutputReleasesFailedCursorGeneration(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	failed := allocTestBatch(mp, []string{"v"}, []types.Type{types.T_int64.ToType()}, 2)
	defer failed.Clean(mp)
	retried := allocTestBatch(mp, []string{"v"}, []types.Type{types.T_int64.ToType()}, 3)
	defer retried.Clean(mp)
	setInt64 := func(bat *batch.Batch, vals ...int64) {
		col := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
		for i, v := range vals {
			col[i] = v
		}
	}
	setInt64(failed, 7, 8)
	setInt64(retried, 11, 12, 13)

	ses := &Session{}
	ses.proc = testutil.NewProc(t)
	stmt := &PrepareStmt{cursor: &preparedStmtCursor{}}
	saver := &preparedCursorResultStager{}
	execCtx := &ExecCtx{
		reqCtx:            context.Background(),
		ses:               ses,
		prepareStmt:       stmt,
		input:             &UserInput{isCursorExecute: true},
		cursorResultSaver: saver,
	}

	// GetOutputCallback arms the retry discard exactly for cursor executes.
	_ = ses.GetOutputCallback(execCtx)
	hook := ses.proc.Base.SessionInfo.RetryDiscardOutput
	require.NotNil(t, hook, "a cursor EXECUTE must arm the retry discard hook")
	// A non-cursor statement never arms it (the per-statement SessionInfo
	// rebuild clears any previous arming; emulate the reset here).
	ses.proc.Base.SessionInfo.RetryDiscardOutput = nil
	_ = ses.GetOutputCallback(&ExecCtx{
		reqCtx: context.Background(), ses: ses,
		prepareStmt: stmt,
		input:       &UserInput{},
	})
	require.Nil(t, ses.proc.Base.SessionInfo.RetryDiscardOutput,
		"non-cursor statements leave the discard hook unarmed")
	callback := ses.GetOutputCallback(execCtx)

	// The single per-EXECUTE metadata install of production
	// (setPreparedCursorColumns); the capture decodes rows against it and
	// the retry below never repeats the install.
	(&MysqlResp{}).setPreparedCursorColumns(execCtx, []any{&MysqlColumn{}})

	// The failed generation captures its prefix and stages saved results.
	require.NoError(t, callback(failed, nil))
	require.Equal(t, uint64(2), stmt.cursor.result.GetRowCount())
	require.NotZero(t, stmt.cursor.bytes)
	require.Equal(t, stmt.cursor.bytes, ses.preparedCursorBytes.Load())
	require.Equal(t, 1, saver.nonNilBatches)

	// Transition-time discard: the attempt's rows, its session byte
	// reservation and the staged result blocks are released, while the
	// frozen metadata, retention limits and owner of the
	// statement-lifetime cursor shell survive for the retried generation.
	require.NoError(t, ses.proc.Base.SessionInfo.RetryDiscardOutput())
	require.NotNil(t, stmt.cursor.result,
		"internal retries never re-install cursor metadata, so the shell must survive")
	require.Len(t, stmt.cursor.result.Columns, 1)
	require.Zero(t, stmt.cursor.result.GetRowCount())
	require.Zero(t, stmt.cursor.offset)
	require.Zero(t, stmt.cursor.bytes)
	require.Zero(t, ses.preparedCursorBytes.Load(),
		"the failed generation's byte reservation returns to the session budget")
	require.Equal(t, 1, saver.aborted)
	require.Nil(t, execCtx.cursorResultSaver)
	require.Same(t, ses, stmt.cursor.owner)
	require.True(t, stmt.cursor.maxBytesSet)

	// The retried generation re-captures with NO second metadata install:
	// the retained set is exactly the retried result decoded against the
	// preserved frozen columns — no stale prefix, no rows lost.
	require.NoError(t, callback(retried, nil))
	require.Equal(t, uint64(3), stmt.cursor.result.GetRowCount())
	require.Equal(t, [][]interface{}{{int64(11)}, {int64(12)}, {int64(13)}},
		stmt.cursor.result.Data)
	require.Equal(t, stmt.cursor.bytes, ses.preparedCursorBytes.Load())
	stmt.closeCursor()
	require.Zero(t, ses.preparedCursorBytes.Load())

	// An empty retried generation appends no batches: the preserved frozen
	// metadata still satisfies the EXECUTE response guard
	// (respStreamResultRow errors 'prepared cursor result metadata is
	// missing' when the result or its columns are gone), so the wire
	// terminator can be emitted and COM_STMT_FETCH owns LAST_ROW_SENT.
	empty := &PrepareStmt{cursor: &preparedStmtCursor{}}
	emptyCtx := &ExecCtx{
		reqCtx: context.Background(), ses: ses,
		prepareStmt: empty,
		input:       &UserInput{isCursorExecute: true},
	}
	ses.proc.Base.SessionInfo.RetryDiscardOutput = nil
	emptyCallback := ses.GetOutputCallback(emptyCtx)
	require.NotNil(t, ses.proc.Base.SessionInfo.RetryDiscardOutput)
	(&MysqlResp{}).setPreparedCursorColumns(emptyCtx, []any{&MysqlColumn{}})
	require.NoError(t, emptyCallback(failed, nil))
	require.NoError(t, ses.proc.Base.SessionInfo.RetryDiscardOutput())
	require.NotNil(t, empty.cursor.result)
	require.Len(t, empty.cursor.result.Columns, 1,
		"an empty retried generation keeps the columns the EXECUTE response guard needs")
	require.Zero(t, empty.cursor.result.GetRowCount())
	empty.closeCursor()
	require.Zero(t, ses.preparedCursorBytes.Load())

	// The helper is safe on empty contexts and empty exec contexts.
	require.NotPanics(t, func() { discardPreparedCursorRetryOutput(nil) })
	require.NotPanics(t, func() { discardPreparedCursorRetryOutput(&ExecCtx{}) })
}

// cursorFetchWriter records exactly what executeStmtFetch writes to the
// wire: each delivered row and every EOF/OK status.
type cursorFetchWriter struct {
	testMysqlWriter
	fetched  [][]interface{}
	statuses []uint16
}

func (w *cursorFetchWriter) WriteResultSetRow(mrs *MysqlResultSet, cnt uint64) error {
	for i := uint64(0); i < cnt; i++ {
		row := make([]interface{}, len(mrs.Data[i]))
		copy(row, mrs.Data[i])
		w.fetched = append(w.fetched, row)
	}
	return nil
}

func (w *cursorFetchWriter) WriteEOFOrOK(_, status uint16) error {
	w.statuses = append(w.statuses, status)
	return nil
}

// Retry-discard oracle continued (#30359 review N1): drive a cursor EXECUTE
// through a failed generation, the retry transition's discard and the
// retried generation's captures, then serve COM_STMT_FETCH through the
// production executeStmtFetch. The delivered rows are exactly the retried
// generation's rows — the failed generation's prefix is neither replayed
// nor duplicated — and the preserved frozen metadata keeps decoding and the
// wire statuses correct without any re-installation.
func TestRetryDiscardOutputPreservesMetadataAcrossRetryFetch(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	failed := allocTestBatch(mp, []string{"v"}, []types.Type{types.T_int64.ToType()}, 2)
	defer failed.Clean(mp)
	retried := allocTestBatch(mp, []string{"v"}, []types.Type{types.T_int64.ToType()}, 3)
	defer retried.Clean(mp)
	failedCol := vector.MustFixedColNoTypeCheck[int64](failed.Vecs[0])
	failedCol[0], failedCol[1] = 7, 8
	retriedCol := vector.MustFixedColNoTypeCheck[int64](retried.Vecs[0])
	retriedCol[0], retriedCol[1], retriedCol[2] = 11, 12, 13
	want := [][]interface{}{{int64(11)}, {int64(12)}, {int64(13)}, {int64(11)}, {int64(12)}, {int64(13)}}

	writer := &cursorFetchWriter{}
	ctx := context.Background()
	ses := &Session{
		feSessionImpl: feSessionImpl{
			respr:      NewMysqlResp(writer),
			txnHandler: &TxnHandler{},
		},
		prepareStmts: make(map[string]*PrepareStmt),
	}
	ses.proc = testutil.NewProc(t)
	stmt := &PrepareStmt{
		Name:   getPrepareStmtName(453),
		cursor: &preparedStmtCursor{},
	}
	ses.prepareStmts[strings.ToLower(stmt.Name)] = stmt
	execCtx := &ExecCtx{
		reqCtx:      ctx,
		ses:         ses,
		prepareStmt: stmt,
		input:       &UserInput{isCursorExecute: true},
	}

	callback := ses.GetOutputCallback(execCtx)
	hook := ses.proc.Base.SessionInfo.RetryDiscardOutput
	require.NotNil(t, hook)
	// The one per-EXECUTE metadata install; nothing below re-installs it.
	(&MysqlResp{}).setPreparedCursorColumns(execCtx, []any{&MysqlColumn{}})

	// The failed generation retains two rows, then the retry transition
	// discards the attempt while keeping the frozen metadata.
	require.NoError(t, callback(failed, nil))
	require.NoError(t, hook())
	require.NotNil(t, stmt.cursor.result)
	require.Len(t, stmt.cursor.result.Columns, 1)
	require.Zero(t, stmt.cursor.result.GetRowCount())

	// The retried generation (two batches) re-captures into the kept shell.
	require.NoError(t, callback(retried, nil))
	require.NoError(t, callback(retried, nil))
	require.Equal(t, want, stmt.cursor.result.Data)

	fetch := func(rows uint32) {
		data := make([]byte, 8)
		binary.LittleEndian.PutUint32(data[0:4], 453)
		binary.LittleEndian.PutUint32(data[4:8], rows)
		resp, err := executeStmtFetch(ctx, ses, data)
		require.NoError(t, err)
		require.Nil(t, resp)
	}

	// First page: exactly the retried generation's first four rows; the
	// cursor stays open with CURSOR_EXISTS.
	fetch(4)
	require.Equal(t, want[:4], writer.fetched)
	require.NotNil(t, stmt.cursor)
	require.Equal(t, uint64(4), stmt.cursor.offset)
	require.Len(t, writer.statuses, 1)
	require.NotZero(t, writer.statuses[0]&uint16(SERVER_STATUS_CURSOR_EXISTS))
	require.Zero(t, writer.statuses[0]&uint16(SERVER_STATUS_LAST_ROW_SENT))

	// Final page: the retried generation's remaining two rows, then the
	// fetch terminates the cursor with LAST_ROW_SENT and returns the byte
	// reservation to the session budget.
	fetch(4)
	require.Equal(t, want, writer.fetched)
	require.Len(t, writer.statuses, 2)
	require.NotZero(t, writer.statuses[1]&uint16(SERVER_STATUS_LAST_ROW_SENT))
	require.Nil(t, stmt.cursor)
	require.Zero(t, ses.preparedCursorBytes.Load())
}

func TestPreparedCursorSessionBudgetCoversMultipleCursors(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := allocTestBatch(mp, []string{"v"}, []types.Type{types.T_int64.ToType()}, 4)
	defer bat.Clean(mp)
	estimated, err := estimatePreparedCursorBatchBytes(bat)
	require.NoError(t, err)

	ses := &Session{}
	first := &PrepareStmt{cursor: &preparedStmtCursor{
		result: &MysqlResultSet{Columns: []Column{&MysqlColumn{}}}, maxBytes: estimated, maxRows: 4,
	}}
	second := &PrepareStmt{cursor: &preparedStmtCursor{
		result: &MysqlResultSet{Columns: []Column{&MysqlColumn{}}}, maxBytes: estimated, maxRows: 4,
	}}
	firstCtx := &ExecCtx{reqCtx: context.Background(), prepareStmt: first}
	secondCtx := &ExecCtx{reqCtx: context.Background(), prepareStmt: second}

	require.NoError(t, capturePreparedCursorBatch(ses, firstCtx, bat))
	err = capturePreparedCursorBatch(ses, secondCtx, bat)
	require.ErrorContains(t, err, "prepared cursor session result exceeds")
	require.Equal(t, estimated, ses.preparedCursorBytes.Load())

	first.closeCursor()
	require.Zero(t, ses.preparedCursorBytes.Load())
	require.NoError(t, capturePreparedCursorBatch(ses, secondCtx, bat))
	second.closeCursor()
	require.Zero(t, ses.preparedCursorBytes.Load())
}

func Test_CMD_FIELD_LIST(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), catalog.System_Account)
	convey.Convey("cmd field list", t, func() {

		sid := ""
		runtime.RunTest(
			sid,
			func(rt runtime.Runtime) {
				queryData := []byte("A")
				queryData = append(queryData, 0)
				query := string(queryData)
				cmdFieldListQuery := makeCmdFieldListSql(query)
				convey.So(isCmdFieldListSql(cmdFieldListQuery), convey.ShouldBeTrue)
				stmt, err := parseCmdFieldList(ctx, cmdFieldListQuery)
				convey.So(err, convey.ShouldBeNil)
				convey.So(stmt, convey.ShouldNotBeNil)
				s := stmt.String()
				convey.So(isCmdFieldListSql(s), convey.ShouldBeTrue)

				ctrl := gomock.NewController(t)
				defer ctrl.Finish()

				ctx, rsStubs := mockRecordStatement(ctx)
				defer rsStubs.Reset()

				eng := mock_frontend.NewMockEngine(ctrl)
				eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
				db := mock_frontend.NewMockDatabase(ctrl)
				db.EXPECT().Relations(ctx).Return([]string{"t"}, nil).AnyTimes()

				table := mock_frontend.NewMockRelation(ctrl)
				db.EXPECT().Relation(ctx, "t", nil).Return(table, nil).AnyTimes()
				defs := []engine.TableDef{
					&engine.AttributeDef{Attr: engine.Attribute{Name: "a", Type: types.T_char.ToType()}},
					&engine.AttributeDef{Attr: engine.Attribute{Name: "b", Type: types.T_int32.ToType()}},
				}

				table.EXPECT().TableDefs(ctx).Return(defs, nil).AnyTimes()
				eng.EXPECT().Database(ctx, gomock.Any(), nil).Return(db, nil).AnyTimes()
				eng.EXPECT().Hints().Return(engine.Hints{
					CommitOrRollbackTimeout: time.Second,
				}).AnyTimes()

				txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
				txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
				txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
				txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
				txnOperator.EXPECT().GetWorkspace().Return(newTestWorkspace()).AnyTimes()
				txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
				txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
				txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
				txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()

				txnClient := mock_frontend.NewMockTxnClient(ctrl)
				txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

				sv, err := getSystemVariables("test/system_vars_config.toml")
				if err != nil {
					t.Error(err)
				}
				pu := config.NewParameterUnit(sv, eng, txnClient, nil)
				pu.SV.SkipCheckUser = true
				setPu("", pu)
				ioses, err := NewIOSession(&testConn{}, pu, "")
				convey.So(err, convey.ShouldBeNil)
				pu.StorageEngine = eng
				pu.TxnClient = txnClient
				proto := NewMysqlClientProtocol(sid, 0, ioses, 1024, pu.SV)

				ses := NewSession(ctx, sid, proto, nil)
				proto.SetSession(ses)

				ses.mrs = &MysqlResultSet{}
				ses.SetDatabaseName("t")
				ses.seqLastValue = new(string)

				ec := newTestExecCtx(ctx, ctrl)

				err = doComQuery(ses, ec, &UserInput{sql: cmdFieldListQuery})
				convey.So(err, convey.ShouldBeNil)
			},
		)
	})
}

func Test_statement_type(t *testing.T) {
	convey.Convey("statement", t, func() {
		type kase struct {
			stmt tree.Statement
		}
		kases := []kase{
			{&tree.CreateTable{}},
			{&tree.CreateTable{IsAsSelect: true}},
			{&tree.RenameTable{}},
			{&tree.PrepareStmt{Stmt: &tree.RenameTable{}}},
			{&tree.PrepareString{Sql: "rename table old_name to new_name"}},
			{&tree.Insert{}},
			{&tree.BeginTransaction{}},
			{&tree.ShowTables{}},
			{&tree.LockTableStmt{}},
			{&tree.UnLockTableStmt{}},
			{&tree.Use{}},
			{&tree.AnalyzeStmt{}},
			{&tree.CheckTableStmt{}},
			{&tree.ShowProfileStmt{}},
		}
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		ses := newTestSession(t, ctrl)
		for _, k := range kases {
			ret, _ := statementCanBeExecutedInUncommittedTransaction(context.TODO(), ses, k.stmt)
			convey.So(ret, convey.ShouldBeTrue)
		}

		convey.So(IsDDL(&tree.CreateTable{}), convey.ShouldBeTrue)
		convey.So(IsDDL(&tree.AlterSequence{}), convey.ShouldBeTrue)
		err := canExecuteStatementInUncommittedTransaction(context.Background(), ses, &tree.AlterSequence{})
		convey.So(moerr.IsMoErrCode(err, moerr.ErrNotSupported), convey.ShouldBeTrue)
		convey.So(isImplicitCommitStatement(&tree.TruncateTable{}), convey.ShouldBeTrue)
		convey.So(isImplicitCommitStatement(&tree.RenameTable{}), convey.ShouldBeTrue)
		convey.So(isImplicitCommitStatement(&tree.PrepareStmt{Stmt: &tree.RenameTable{}}), convey.ShouldBeFalse)
		convey.So(isImplicitCommitStatement(&tree.AlterTable{}), convey.ShouldBeFalse)
		convey.So(needToFinishTransactionAtStatementEnd(&ExecCtx{
			ses: &backSession{}, stmt: &tree.RenameTable{},
		}), convey.ShouldBeFalse)
		convey.So(needToFinishTransactionAtStatementEnd(&ExecCtx{
			stmt: &tree.RenameTable{}, txnOpt: FeTxnOption{implicitCommitBefore: true},
		}), convey.ShouldBeTrue)
		convey.So(isImplicitCommitStatement(&tree.CreateTable{}), convey.ShouldBeFalse)
		convey.So(IsDropStatement(&tree.DropTable{}), convey.ShouldBeTrue)
		convey.So(IsAdministrativeStatement(&tree.CreateAccount{}), convey.ShouldBeTrue)
		convey.So(IsParameterModificationStatement(&tree.SetVar{}), convey.ShouldBeTrue)
		convey.So(IsParameterModificationStatement(&tree.SetTransaction{}), convey.ShouldBeFalse)
		convey.So(NeedToBeCommittedInActiveTransaction(&tree.SetVar{}), convey.ShouldBeFalse)
		convey.So(NeedToBeCommittedInActiveTransaction(&tree.SetTransaction{}), convey.ShouldBeFalse)
		convey.So(needToFinishTransactionAtStatementEnd(&ExecCtx{
			ses:  &backSession{},
			stmt: &tree.CreateSequence{},
		}), convey.ShouldBeFalse)
		convey.So(needToFinishTransactionAtStatementEnd(&ExecCtx{
			ses:  &backSession{},
			stmt: &tree.DropSequence{},
		}), convey.ShouldBeFalse)
		convey.So(needToFinishTransactionAtStatementEnd(&ExecCtx{
			stmt: &tree.SetVar{},
			txnOpt: FeTxnOption{
				activeTxnAtStartKnown: true,
				activeTxnAtStart:      false,
			},
		}), convey.ShouldBeTrue)
		convey.So(needToFinishTransactionAtStatementEnd(&ExecCtx{
			stmt: &tree.SetVar{},
			txnOpt: FeTxnOption{
				activeTxnAtStartKnown: true,
				activeTxnAtStart:      true,
			},
		}), convey.ShouldBeFalse)
		convey.So(needToFinishTransactionAtStatementEnd(&ExecCtx{
			stmt: &tree.SetTransaction{},
			txnOpt: FeTxnOption{
				activeTxnAtStartKnown: true,
				activeTxnAtStart:      false,
			},
		}), convey.ShouldBeTrue)
		convey.So(needToFinishTransactionAtStatementEnd(&ExecCtx{
			stmt: &tree.SetTransaction{},
			txnOpt: FeTxnOption{
				activeTxnAtStartKnown: true,
				activeTxnAtStart:      true,
			},
		}), convey.ShouldBeFalse)
		convey.So(needToFinishTransactionAtStatementEnd(&ExecCtx{
			stmt: &tree.TruncateTable{},
			txnOpt: FeTxnOption{
				implicitCommitBefore: true,
			},
		}), convey.ShouldBeTrue)
		txnOpt := FeTxnOption{implicitCommitBefore: true}
		txnOpt.Close()
		convey.So(txnOpt.implicitCommitBefore, convey.ShouldBeFalse)
		mixedSet := &tree.SetVar{Assignments: []*tree.VarAssignmentExpr{
			{
				System:   true,
				Name:     transactionIsolationSystemVariable,
				TxnScope: tree.TransactionScopeSession,
			},
			{Name: "probe"},
		}}
		convey.So(statementContainsTransactionCharacteristic(mixedSet), convey.ShouldBeTrue)
		convey.So(needToFinishTransactionAtStatementEnd(&ExecCtx{
			stmt: mixedSet,
			txnOpt: FeTxnOption{
				activeTxnAtStartKnown: true,
				activeTxnAtStart:      true,
			},
		}), convey.ShouldBeFalse)
		convey.So(NeedToBeCommittedInActiveTransaction(&tree.LockTableStmt{}), convey.ShouldBeTrue)
		convey.So(NeedToBeCommittedInActiveTransaction(&tree.UnLockTableStmt{}), convey.ShouldBeFalse)
		convey.So(NeedToBeCommittedInActiveTransaction(&tree.DropTable{}), convey.ShouldBeFalse)
		convey.So(NeedToBeCommittedInActiveTransaction(&tree.CreateAccount{}), convey.ShouldBeTrue)
		convey.So(NeedToBeCommittedInActiveTransaction(nil), convey.ShouldBeFalse)
	})
}

func TestAlterTableRenameAdmissionRollsBackNewTxn(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	require.NoError(t, ses.SetSessionSysVar(ctx, "autocommit", int64(0)))
	require.NoError(t, ses.SetSessionSysVar(ctx, "mo_rollback_txn_on_error", int64(0)))
	ses.SetDatabaseName("mo_catalog")

	op := newTestTxnOp()
	op.meta = txn.TxnMeta{ID: []byte{1, 2, 3, 4}, Status: txn.TxnStatus_Active}
	client := mock_frontend.NewMockTxnClient(ctrl)
	client.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(op, nil)
	pu := getPu(ses.GetService())
	previous := pu.TxnClient
	defer func() { pu.TxnClient = previous }()
	pu.TxnClient = client
	storage := mock_frontend.NewMockEngine(ctrl)
	storage.EXPECT().New(gomock.Any(), op).Return(nil)
	storage.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
	handler := ses.GetTxnHandler()
	handler.storage = storage
	handler.initAutocommit(false)
	require.False(t, handler.InActiveTxn())

	sql := "alter table rn rename to rn2"
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	execCtx := &ExecCtx{
		reqCtx: ctx, stmt: stmt, ses: ses, proc: ses.GetProc(),
		input: &UserInput{sql: sql}, sqlOfStmt: sql,
	}
	ses.GetTxnCompileCtx().SetExecCtx(execCtx)
	execCtx.txnOpt.activeTxnAtStartKnown = true
	require.NoError(t, handler.Create(execCtx))
	require.True(t, handler.InActiveTxn())
	err = finishTxnFunc(ses, compile.ErrSequenceRenameInTxn, execCtx)
	require.ErrorIs(t, err, compile.ErrSequenceRenameInTxn)
	require.Equal(t, 1, op.rollbackCalls)
	require.False(t, handler.InActiveTxn())
	require.Nil(t, handler.GetTxn())
}

func TestLockTablesSessionState(t *testing.T) {
	ses := &Session{}

	lockCtx := &ExecCtx{
		reqCtx: context.Background(),
		stmt:   &tree.LockTableStmt{},
	}
	_, err := execInFrontend(ses, lockCtx)
	require.NoError(t, err)
	require.True(t, ses.hasLockedTables.Load())
	require.False(t, lockCtx.txnOpt.byCommit)

	unlockCtx := &ExecCtx{
		reqCtx: context.Background(),
		stmt:   &tree.UnLockTableStmt{},
	}
	_, err = execInFrontend(ses, unlockCtx)
	require.NoError(t, err)
	require.True(t, unlockCtx.txnOpt.byCommit)
	require.False(t, ses.hasLockedTables.Load())

	unlockAgainCtx := &ExecCtx{
		reqCtx: context.Background(),
		stmt:   &tree.UnLockTableStmt{},
	}
	_, err = execInFrontend(ses, unlockAgainCtx)
	require.NoError(t, err)
	require.False(t, unlockAgainCtx.txnOpt.byCommit)
	require.False(t, ses.hasLockedTables.Load())
}

func TestCanExecuteDataBranchMergePickInUncommittedTransaction(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	for _, txnCase := range []struct {
		name       string
		optionBits uint32
	}{
		{name: "explicit begin", optionBits: OPTION_BEGIN},
		{name: "autocommit off", optionBits: OPTION_NOT_AUTOCOMMIT},
	} {
		for _, stmtCase := range []struct {
			name    string
			stmt    tree.Statement
			allowed bool
		}{
			{name: "merge", stmt: &tree.DataBranchMerge{}, allowed: txnCase.optionBits == OPTION_BEGIN},
			{name: "pick", stmt: &tree.DataBranchPick{}, allowed: false},
		} {
			t.Run(txnCase.name+"/"+stmtCase.name, func(t *testing.T) {
				ses := newTestSession(t, ctrl)
				ses.GetTxnHandler().SetOptionBits(txnCase.optionBits)
				can, err := statementCanBeExecutedInUncommittedTransaction(context.TODO(), ses, stmtCase.stmt)
				require.NoError(t, err)
				require.Equal(t, stmtCase.allowed, can)
				if stmtCase.allowed {
					require.NoError(t, canExecuteStatementInUncommittedTransaction(context.TODO(), ses, stmtCase.stmt))
					return
				}
				err = canExecuteStatementInUncommittedTransaction(context.TODO(), ses, stmtCase.stmt)
				require.Error(t, err)
				require.Contains(t, err.Error(), dataBranchMergePickTxnErrorInfo())
			})
		}
	}
}

func TestPrepareDataBranchCanExecuteInUncommittedTransaction(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	ses.GetTxnHandler().SetOptionBits(OPTION_NOT_AUTOCOMMIT)

	for _, stmt := range []tree.Statement{
		tree.NewPrepareStmt("merge", &tree.DataBranchMerge{}),
		tree.NewPrepareStmt("pick", &tree.DataBranchPick{}),
		tree.NewPrepareString("merge_sql", "data branch merge src into dst when conflict accept"),
		tree.NewPrepareString("pick_sql", "data branch pick src into dst keys(?) when conflict accept"),
	} {
		allowed, err := statementCanBeExecutedInUncommittedTransaction(context.Background(), ses, stmt)
		require.NoError(t, err)
		require.True(t, allowed)
	}
}

func TestDataBranchMergePickTransactionFallback(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	for _, txnCase := range []struct {
		name            string
		optionBits      uint32
		byBegin         bool
		mergeNotAllowed bool
		pickNotAllowed  bool
	}{
		{
			name:           "ordinary autocommit",
			pickNotAllowed: false,
		},
		{
			name:           "explicit begin",
			optionBits:     OPTION_BEGIN,
			byBegin:        true,
			pickNotAllowed: true,
		},
		{
			name:            "autocommit off before active txn",
			optionBits:      OPTION_NOT_AUTOCOMMIT,
			mergeNotAllowed: true,
			pickNotAllowed:  true,
		},
		{
			name:           "explicit begin with autocommit off",
			optionBits:     OPTION_BEGIN | OPTION_NOT_AUTOCOMMIT,
			byBegin:        true,
			pickNotAllowed: true,
		},
	} {
		t.Run(txnCase.name, func(t *testing.T) {
			ses := newTestSession(t, ctrl)
			ses.GetTxnHandler().SetOptionBits(txnCase.optionBits)
			txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
			txnOperator.EXPECT().TxnOptions().Return(txn.TxnOptions{ByBegin: txnCase.byBegin}).AnyTimes()
			ses.proc.Base.TxnOperator = txnOperator
			require.Equal(t, txnCase.mergeNotAllowed, dataBranchMergeTxnNotAllowed(ses))
			require.Equal(t, txnCase.pickNotAllowed, dataBranchPickTxnNotAllowed(ses))
		})
	}
}

func TestUnsupportedFrontendParserStatements(t *testing.T) {
	ctx := context.Background()
	ses := &Session{}

	run := func(stmt tree.Statement) error {
		execCtx := &ExecCtx{
			reqCtx: ctx,
			stmt:   stmt,
			ses:    ses,
		}
		defer execCtx.Close()
		_, err := execInFrontend(ses, execCtx)
		return err
	}

	for _, stmt := range []tree.Statement{&tree.CreateExtension{}, &tree.LoadExtension{}} {
		t.Run(stmt.GetStatementType(), func(t *testing.T) {
			err := run(stmt)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
			require.ErrorContains(t, err, "extension statements are not supported in MatrixOne")
		})
	}

	err := run(&tree.CheckTableStmt{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "CHECK TABLE is not supported in MatrixOne")

	err = run(&tree.ShowProfileStmt{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "SHOW PROFILE is not supported in MatrixOne")

	err = run(&tree.AnalyzeStmt{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "ANALYZE TABLE requires at least one table")
}

func TestHandleAnalyzeStmtRestoresOuterExecCtxOnError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	outerExecCtx := &ExecCtx{
		reqCtx: context.Background(),
		ses:    ses,
	}
	staleExecCtx := &ExecCtx{reqCtx: context.Background()}
	ses.GetTxnCompileCtx().SetExecCtx(staleExecCtx)

	err := handleAnalyzeStmt(ses, outerExecCtx, &tree.AnalyzeStmt{})
	require.Error(t, err)
	require.Same(t, outerExecCtx, ses.GetTxnCompileCtx().execCtx)
}

func TestHandleAnalyzeStmtAlwaysUsesStatisticsCollector(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses, execCtx := newAnalyzeHandlerTestSession(t, ctrl)
	execCtx.txnOpt.activeTxnAtStartKnown = true
	execCtx.txnOpt.activeTxnAtStart = true
	stmt := &tree.AnalyzeStmt{Entries: []*tree.AnalyzeTableEntry{{
		Table: tree.NewTableName("events", tree.ObjectNamePrefix{}, nil),
	}}}

	err := handleAnalyzeStmt(ses, execCtx, stmt)
	require.Error(t, err)
	require.Contains(t, err.Error(), "ANALYZE TABLE cannot run inside an active user transaction")
}

type analyzedStatsPublisherFunc func(
	context.Context,
	pbstats.StatsInfoKey,
	uint32,
	*pbstats.StatsInfo,
) (*pbstats.StatsInfo, error)

func (f analyzedStatsPublisherFunc) PublishAnalyzedStats(
	ctx context.Context, key pbstats.StatsInfoKey, tableDefVersion uint32, stats *pbstats.StatsInfo,
) (*pbstats.StatsInfo, error) {
	return f(ctx, key, tableDefVersion, stats)
}

func TestAnalyzeTableOwnsPersistentStats(t *testing.T) {
	for _, test := range []struct {
		name     string
		tableDef *plan0.TableDef
		want     bool
	}{
		{name: "missing definition"},
		{name: "ordinary", tableDef: &plan0.TableDef{TableType: catalog.SystemOrdinaryRel}, want: true},
		{name: "legacy physical kind", tableDef: &plan0.TableDef{}, want: true},
		{name: "index", tableDef: &plan0.TableDef{TableType: catalog.SystemIndexRel}, want: true},
		{name: "materialized", tableDef: &plan0.TableDef{TableType: catalog.SystemMaterializedRel}, want: true},
		{name: "cluster", tableDef: &plan0.TableDef{TableType: catalog.SystemClusterRel}, want: true},
		{name: "partition", tableDef: &plan0.TableDef{TableType: catalog.SystemPartitionRel}, want: true},
		{name: "view kind", tableDef: &plan0.TableDef{TableType: catalog.SystemViewRel}},
		{name: "view definition", tableDef: &plan0.TableDef{
			TableType: catalog.SystemOrdinaryRel,
			ViewSql:   &plan0.ViewDef{View: "select 1"},
		}},
		{name: "external", tableDef: &plan0.TableDef{TableType: catalog.SystemExternalRel}},
		{name: "sequence", tableDef: &plan0.TableDef{TableType: catalog.SystemSequenceRel}},
		{name: "removed source", tableDef: &plan0.TableDef{TableType: catalog.SystemSourceRel}},
		{name: "temporary session table", tableDef: &plan0.TableDef{
			TableType:   catalog.SystemOrdinaryRel,
			IsTemporary: true,
		}},
		{name: "legacy temporary kind", tableDef: &plan0.TableDef{TableType: catalog.SystemTemporaryTable}},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, analyzeTableOwnsPersistentStats(test.tableDef))
		})
	}
}

func TestAnalyzeStatsPublicationRequiresStatementOwnedTransaction(t *testing.T) {
	for _, test := range []struct {
		name    string
		execCtx *ExecCtx
		want    bool
	}{
		{name: "missing execution context"},
		{name: "unknown transaction owner", execCtx: &ExecCtx{}},
		{name: "statement-owned transaction", execCtx: &ExecCtx{txnOpt: FeTxnOption{
			activeTxnAtStartKnown: true,
		}}, want: true},
		{name: "pre-existing user transaction", execCtx: &ExecCtx{txnOpt: FeTxnOption{
			activeTxnAtStartKnown: true,
			activeTxnAtStart:      true,
		}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, analyzeStatsPublicationAllowed(test.execCtx))
		})
	}
}

func isolateOptimizerStatsTest(t *testing.T, sessions ...*Session) {
	t.Helper()
	service := "optimizer-stats-" + t.Name()
	InitServerLevelVars(service)
	previous := make([]string, len(sessions))
	for i, ses := range sessions {
		previous[i] = ses.GetService()
		ses.feSessionImpl.service = service
	}
	t.Cleanup(func() {
		for i, ses := range sessions {
			ses.feSessionImpl.service = previous[i]
		}
		serverVarsMap.Delete(service)
	})
}

func optimizerStatsTestPlan(tableIDs ...uint64) *plan0.Plan {
	nodes := make([]*plan0.Node, 0, len(tableIDs))
	for _, tableID := range tableIDs {
		nodes = append(nodes, &plan0.Node{TableDef: &plan0.TableDef{TblId: tableID}})
	}
	return &plan0.Plan{Plan: &plan0.Plan_Query{Query: &plan0.Query{Nodes: nodes}}}
}

func optimizerStatsVersionsForTest(
	ses *Session,
	tableIDs ...uint64,
) map[optimizerStatsTableKey]uint64 {
	keys := make([]optimizerStatsTableKey, 0, len(tableIDs))
	for _, tableID := range tableIDs {
		keys = append(keys, ses.optimizerStatsKey(tableID))
	}
	return optimizerStatsVersionsForKeysTest(ses, keys...)

}

func optimizerStatsVersionsForKeysTest(
	ses *Session,
	keys ...optimizerStatsTableKey,
) map[optimizerStatsTableKey]uint64 {
	versions := make(map[optimizerStatsTableKey]uint64, len(keys))
	for _, key := range keys {
		versions[key] = currentOptimizerStatsVersion(ses.GetService(), key)
	}
	return versions
}

func cacheOptimizerPlanForTest(ses *Session, sql string, tableIDs ...uint64) {
	keys := make([]optimizerStatsTableKey, 0, len(tableIDs))
	for _, tableID := range tableIDs {
		keys = append(keys, ses.optimizerStatsKey(tableID))
	}
	cacheOptimizerPlanForKeysTest(ses, sql, keys...)
}

func cacheOptimizerPlanForKeysTest(ses *Session, sql string, keys ...optimizerStatsTableKey) {
	tableIDs := make([]uint64, 0, len(keys))
	for _, key := range keys {
		tableIDs = append(tableIDs, key.tableID)
	}
	ses.cachePlanWithStatsVersions(
		sql,
		[]tree.Statement{&tree.Select{}},
		[]*plan0.Plan{optimizerStatsTestPlan(tableIDs...)},
		optimizerStatsVersionsForKeysTest(ses, keys...),
	)
}

func cacheOptimizerStatsForTest(t *testing.T, ses *Session, tableID uint64, stats *pbstats.StatsInfo) uint64 {
	return cacheOptimizerStatsForKeyTest(t, ses, ses.optimizerStatsKey(tableID), stats)
}

func cacheOptimizerStatsForKeyTest(
	t *testing.T,
	ses *Session,
	key optimizerStatsTableKey,
	stats *pbstats.StatsInfo,
) uint64 {
	t.Helper()
	version := currentOptimizerStatsVersion(ses.GetService(), key)
	require.True(t, ses.cacheStatsIfCurrent(key, version, stats))
	return version
}

func TestCompilerContextRecordsTheStatsVersionActuallyRead(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses, execCtx := newAnalyzeHandlerTestSession(t, ctrl)
	isolateOptimizerStatsTest(t, ses)
	ses.SetAccountId(7)

	const tableID = uint64(42)
	wrapper := InitTxnComputationWrapper(ses, &tree.Select{}, execCtx.proc)
	tcc := ses.GetTxnCompileCtx()
	tcc.SetExecCtx(execCtx)
	tcc.tcw = wrapper

	key := tcc.optimizerStatsKey(&plan0.ObjectRef{
		Obj:        int64(tableID),
		SchemaName: catalog.MO_SYSTEM,
		ObjName:    catalog.MO_STATEMENT,
	}, nil)
	require.Equal(t, optimizerStatsTableKey{
		accountID: catalog.System_Account,
		tableID:   tableID,
	}, key)
	_, firstVersion := ses.getStatsCacheWithVersion(key)
	require.NotContains(t, ses.statsCacheVersions, tableID,
		"a failed or uncached stats read must not grow session version metadata")
	var prepared planStatsDependencies
	stop := tcc.beginPreparedStats(&prepared)
	_, _, recordedVersion := tcc.getStatsCacheVersion(key)
	require.Equal(t, firstVersion, recordedVersion)
	require.Equal(t, firstVersion, wrapper.statsDeps.versions[key])

	advanceOptimizerStatsVersion(ses.GetService(), key)
	_, _, currentVersion := tcc.getStatsCacheVersion(key)
	require.NotEqual(t, firstVersion, currentVersion)
	stop()
	require.Equal(t, firstVersion, wrapper.statsDeps.versions[key],
		"a plan that read both sides of publication must retain its stale dependency and be rejected")
	require.Equal(t, map[optimizerStatsTableKey]uint64{key: firstVersion}, prepared.versions)
	require.False(t, optimizerStatsVersionsCurrent(ses.GetService(), prepared.versions))
	other := optimizerStatsTableKey{tableID: tableID + 1}
	tcc.getStatsCacheVersion(other)
	require.Contains(t, wrapper.statsDeps.versions, other)
	require.NotContains(t, prepared.versions, other, "later reads must not mutate the prepared generation")
}

func TestSessionStatsCacheDoesNotAliasSameTableIDAcrossAccounts(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses, _ := newAnalyzeHandlerTestSession(t, ctrl)
	isolateOptimizerStatsTest(t, ses)

	const tableID = uint64(42)
	tenantKey := optimizerStatsTableKey{accountID: 7, tableID: tableID}
	systemKey := optimizerStatsTableKey{accountID: catalog.System_Account, tableID: tableID}
	tenantStats := plan.NewStatsInfo()
	tenantStats.TableCnt = 7
	systemStats := plan.NewStatsInfo()
	systemStats.TableCnt = 70

	tenantVersion := currentOptimizerStatsVersion(ses.GetService(), tenantKey)
	require.True(t, ses.cacheStatsIfCurrent(tenantKey, tenantVersion, tenantStats))
	cache, _ := ses.getStatsCacheWithVersion(tenantKey)
	wrapper := cache.Get(tableID)
	require.Same(t, tenantStats, wrapper.GetStats())

	cache, systemVersion := ses.getStatsCacheWithVersion(systemKey)
	wrapper = cache.Get(tableID)
	require.False(t, wrapper.Exists(),
		"the physical owner is part of the cache identity")
	require.True(t, ses.cacheStatsIfCurrent(systemKey, systemVersion, systemStats))
	wrapper = cache.Get(tableID)
	require.Same(t, systemStats, wrapper.GetStats())

	cache, _ = ses.getStatsCacheWithVersion(tenantKey)
	wrapper = cache.Get(tableID)
	require.False(t, wrapper.Exists(),
		"switching back must not expose statistics from the system account")
}

func TestOptimizerStatsVersionsCompactWithoutRevalidatingOldEntries(t *testing.T) {
	vars := &ServerLevelVariables{
		optimizerStatsVersions: make(map[optimizerStatsTableKey]uint64),
	}
	first := optimizerStatsTableKey{accountID: 1, tableID: 10}
	second := optimizerStatsTableKey{accountID: 1, tableID: 20}
	third := optimizerStatsTableKey{accountID: 1, tableID: 30}

	firstVersion := advanceOptimizerStatsVersionLocked(vars, first, 2)
	secondVersion := advanceOptimizerStatsVersionLocked(vars, second, 2)
	require.Equal(t, uint64(1), firstVersion)
	require.Equal(t, uint64(2), secondVersion)

	thirdVersion := advanceOptimizerStatsVersionLocked(vars, third, 2)
	require.Equal(t, uint64(4), thirdVersion)
	require.Len(t, vars.optimizerStatsVersions, 1)
	require.Equal(t, uint64(3), currentOptimizerStatsVersionLocked(vars, first))
	require.Equal(t, uint64(3), currentOptimizerStatsVersionLocked(vars, second))
	require.NotEqual(t, firstVersion, currentOptimizerStatsVersionLocked(vars, first))
	require.NotEqual(t, secondVersion, currentOptimizerStatsVersionLocked(vars, second))
}

func TestPublishCollectedAnalyzeStatsDefinesCacheBoundary(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses, execCtx := newAnalyzeHandlerTestSession(t, ctrl)
	otherSes, _ := newAnalyzeHandlerTestSession(t, ctrl)
	otherTenantSes, _ := newAnalyzeHandlerTestSession(t, ctrl)
	crossAccountSes, _ := newAnalyzeHandlerTestSession(t, ctrl)
	isolateOptimizerStatsTest(t, ses, otherSes, otherTenantSes, crossAccountSes)
	otherTenantSes.SetAccountId(7)
	crossAccountSes.SetAccountId(7)

	const (
		tableID      = uint64(42)
		otherTableID = uint64(84)
	)
	key := pbstats.StatsInfoKey{
		AccId:      catalog.System_Account,
		DatabaseID: 7,
		TableID:    tableID,
		DbName:     "db",
		TableName:  "events",
	}
	oldStats := plan.NewStatsInfo()
	oldStats.NdvMap["url"] = 1
	otherStats := plan.NewStatsInfo()
	otherStats.NdvMap["id"] = 84
	oldVersion := cacheOptimizerStatsForTest(t, otherSes, tableID, oldStats)
	cacheOptimizerStatsForTest(t, otherSes, otherTableID, otherStats)
	cacheOptimizerStatsForTest(t, ses, tableID, oldStats)
	cacheOptimizerStatsForTest(t, otherTenantSes, tableID, oldStats)
	physicalKey := optimizerStatsTableKey{accountID: catalog.System_Account, tableID: tableID}
	crossAccountOldVersion := cacheOptimizerStatsForKeyTest(t, crossAccountSes, physicalKey, oldStats)

	dependentPlan := optimizerStatsTestPlan(tableID)
	compileVersions := optimizerStatsVersionsForTest(otherSes, tableID)
	cacheOptimizerPlanForTest(otherSes, "select url from events", tableID)
	cacheOptimizerPlanForTest(otherSes, "select id from other_table", otherTableID)
	cacheOptimizerPlanForTest(otherTenantSes, "select url from tenant_events", tableID)
	cacheOptimizerPlanForKeysTest(crossAccountSes, "select url from system.statement_info", physicalKey)

	freshStats := plan.NewStatsInfo()
	freshStats.AccurateObjectNumber = 8
	freshStats.NdvMap["url"] = 1_000_000
	tableDefVersion := uint32(7)
	var gotKey pbstats.StatsInfoKey
	var gotTableDefVersion uint32
	publisher := analyzedStatsPublisherFunc(func(
		_ context.Context, key pbstats.StatsInfoKey, version uint32, stats *pbstats.StatsInfo,
	) (*pbstats.StatsInfo, error) {
		gotKey = key
		gotTableDefVersion = version
		require.Same(t, freshStats, stats)
		return freshStats, nil
	})

	require.NoError(t, publishCollectedAnalyzeStats(
		ses, execCtx.reqCtx, key, tableDefVersion, freshStats, publisher))
	require.Equal(t, key, gotKey)
	require.Equal(t, tableDefVersion, gotTableDefVersion)
	cache, _ := ses.getStatsCacheForTableDefVersion(physicalKey, &tableDefVersion)
	wrapper := cache.Get(tableID)
	require.Same(t, freshStats, wrapper.GetStats())
	otherSes.cachePlanWithStatsVersions("compiled before analyze completed",
		[]tree.Statement{&tree.Select{}}, []*plan0.Plan{dependentPlan}, compileVersions)
	require.Nil(t, otherSes.getCachedPlan("compiled before analyze completed"),
		"a plan compiled across the publication boundary must not enter the cache")
	require.Nil(t, otherSes.getCachedPlan("select url from events"))
	require.NotNil(t, otherSes.getCachedPlan("select id from other_table"),
		"an unrelated table publication must not flush the session plan cache")
	require.NotNil(t, otherTenantSes.getCachedPlan("select url from tenant_events"),
		"the same table ID in another account must keep its plan")
	require.Nil(t, crossAccountSes.getCachedPlan("select url from system.statement_info"),
		"a tenant plan must validate the system account generation that owns its statistics")
	require.False(t, otherSes.cacheStatsIfCurrent(otherSes.optimizerStatsKey(tableID), oldVersion, oldStats),
		"a stats read started before publication must not repopulate the table entry")
	require.False(t, crossAccountSes.cacheStatsIfCurrent(physicalKey, crossAccountOldVersion, oldStats),
		"a cross-account stats read must not repopulate the old physical generation")
	otherCache, currentVersion := otherSes.getStatsCacheForTableDefVersion(
		otherSes.optimizerStatsKey(tableID), &tableDefVersion)
	otherWrapper := otherCache.Get(tableID)
	require.False(t, otherWrapper.Exists())
	otherTableWrapper := otherCache.Get(otherTableID)
	require.Same(t, otherStats, otherTableWrapper.GetStats(),
		"invalidating one table must retain unrelated statistics")
	require.True(t, otherSes.cacheStatsForTableDefVersionIfCurrent(
		otherSes.optimizerStatsKey(tableID), currentVersion, &tableDefVersion, freshStats))
	currentWrapper := otherCache.Get(tableID)
	require.Same(t, freshStats, currentWrapper.GetStats())
}

func TestPublishCollectedAnalyzeStatsDoesNotExposeFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses, execCtx := newAnalyzeHandlerTestSession(t, ctrl)
	isolateOptimizerStatsTest(t, ses)

	const tableID = uint64(42)
	key := pbstats.StatsInfoKey{TableID: tableID, DbName: "db", TableName: "events"}
	oldStats := plan.NewStatsInfo()
	cacheOptimizerStatsForTest(t, ses, tableID, oldStats)
	cacheOptimizerPlanForTest(ses, "select url from events", tableID)
	wantErr := moerr.NewInternalError(execCtx.reqCtx, "publication failed")
	publisher := analyzedStatsPublisherFunc(func(
		context.Context, pbstats.StatsInfoKey, uint32, *pbstats.StatsInfo,
	) (*pbstats.StatsInfo, error) {
		return nil, wantErr
	})

	err := publishCollectedAnalyzeStats(ses, execCtx.reqCtx, key, 7, plan.NewStatsInfo(), publisher)
	require.ErrorIs(t, err, wantErr)
	cache, _ := ses.getStatsCacheWithVersion(ses.optimizerStatsKey(tableID))
	wrapper := cache.Get(tableID)
	require.Same(t, oldStats, wrapper.GetStats())
	require.NotNil(t, ses.getCachedPlan("select url from events"))

	freshStats := plan.NewStatsInfo()
	require.NoError(t, publishCollectedAnalyzeStats(
		ses, execCtx.reqCtx, key, 7, freshStats,
		analyzedStatsPublisherFunc(func(
			context.Context, pbstats.StatsInfoKey, uint32, *pbstats.StatsInfo,
		) (*pbstats.StatsInfo, error) {
			return freshStats, nil
		})), "a failed publication must leave the cache replaceable")
}

func TestPublishCollectedAnalyzeStatsRejectsMissingResult(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses, execCtx := newAnalyzeHandlerTestSession(t, ctrl)
	isolateOptimizerStatsTest(t, ses)

	const tableID = uint64(42)
	key := pbstats.StatsInfoKey{TableID: tableID, DbName: "db", TableName: "events"}
	oldStats := plan.NewStatsInfo()
	cacheOptimizerStatsForTest(t, ses, tableID, oldStats)
	cacheOptimizerPlanForTest(ses, "select url from events", tableID)
	version := currentOptimizerStatsVersion(ses.GetService(), ses.optimizerStatsKey(tableID))
	clock := currentOptimizerStatsClock(ses.GetService())
	publisher := analyzedStatsPublisherFunc(func(
		context.Context, pbstats.StatsInfoKey, uint32, *pbstats.StatsInfo,
	) (*pbstats.StatsInfo, error) {
		return nil, nil
	})

	err := publishCollectedAnalyzeStats(ses, execCtx.reqCtx, key, 7, plan.NewStatsInfo(), publisher)
	require.Error(t, err)
	require.Equal(t, version,
		currentOptimizerStatsVersion(ses.GetService(), ses.optimizerStatsKey(tableID)))
	require.Equal(t, clock, currentOptimizerStatsClock(ses.GetService()))
	cache, _ := ses.getStatsCacheWithVersion(ses.optimizerStatsKey(tableID))
	wrapper := cache.Get(tableID)
	require.Same(t, oldStats, wrapper.GetStats())
	require.NotNil(t, ses.getCachedPlan("select url from events"))
}

func TestAcquireOptimizerStatsPublisherSerializesAndCancels(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	firstSes, firstExecCtx := newAnalyzeHandlerTestSession(t, ctrl)
	secondSes, secondExecCtx := newAnalyzeHandlerTestSession(t, ctrl)
	isolateOptimizerStatsTest(t, firstSes, secondSes)

	key := pbstats.StatsInfoKey{
		AccId: catalog.System_Account, TableID: 42, DbName: "db", TableName: "events",
	}
	tableKey := optimizerStatsTableKey{accountID: key.AccId, tableID: key.TableID}
	releaseFirst, err := acquireOptimizerStatsPublisher(
		firstExecCtx.reqCtx, firstSes.GetService(), tableKey)
	require.NoError(t, err)
	var releaseFirstOnce sync.Once
	releaseFirstSafely := func() { releaseFirstOnce.Do(releaseFirst) }
	t.Cleanup(releaseFirstSafely)

	// A publication for a different table must not queue behind this table.
	otherKey := key
	otherKey.TableID = 43
	otherKey.TableName = "other_events"
	releaseOther, err := acquireOptimizerStatsPublisher(
		secondExecCtx.reqCtx,
		secondSes.GetService(),
		optimizerStatsTableKey{accountID: otherKey.AccId, tableID: otherKey.TableID},
	)
	require.NoError(t, err)
	releaseOther()

	secondCtx, cancel := context.WithCancel(secondExecCtx.reqCtx)
	cancel()
	_, err = acquireOptimizerStatsPublisher(secondCtx, secondSes.GetService(), tableKey)
	require.ErrorIs(t, err, context.Canceled)
	releaseFirstSafely()
	releaseAfter, err := acquireOptimizerStatsPublisher(
		secondExecCtx.reqCtx, secondSes.GetService(), tableKey)
	require.NoError(t, err)
	releaseAfter()
}

func TestSetExecCtxClearsPreviousStatementViews(t *testing.T) {
	tcc := &TxnCompilerContext{}
	tcc.SetViews([]string{"db#stale_view"})

	tcc.SetExecCtx(&ExecCtx{reqCtx: context.Background()})

	require.Empty(t, tcc.GetViews())
}

func TestCreatePrepareStmtRestoresCurrentExecCtx(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	staleExecCtx := &ExecCtx{reqCtx: context.Background()}
	currentExecCtx := &ExecCtx{reqCtx: context.Background(), ses: ses, proc: testutil.NewProc(t),
		input: &UserInput{rewritePolicy: &rewritePolicySnapshot{captured: true}}}
	ses.GetTxnCompileCtx().SetExecCtx(staleExecCtx)

	oldBuildPlanWithAuthorization := buildPlanWithAuthorization
	defer func() {
		buildPlanWithAuthorization = oldBuildPlanWithAuthorization
	}()
	checked := false
	buildPlanWithAuthorization = func(
		ctx context.Context,
		_ FeSession,
		compilerCtx plan.CompilerContext,
		_ tree.Statement, _ *plan.PlanningInput, _ *tree.Select,
	) (*plan.Plan, error) {
		checked = true
		require.Same(t, currentExecCtx, compilerCtx.(*TxnCompilerContext).execCtx)
		return nil, moerr.NewInternalError(ctx, "stop after context check")
	}

	_, err := createPrepareStmtInSession(currentExecCtx, ses, ses, "select 1",
		tree.NewPrepareStmt("s", &tree.Select{}), &tree.Select{})
	require.Error(t, err)
	require.True(t, checked)
}

func TestPreparedOwnerPolicyBeforePlanning(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	oldBuild := buildPlanWithAuthorization
	defer func() { buildPlanWithAuthorization = oldBuild }()
	stop := moerr.NewInternalError(ctx, "stop at planning boundary")
	for _, producer := range []string{"typed", "string", "variable"} {
		t.Run(producer, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newTestSession(t, ctrl)
			ses.ruleCache = map[string]string{"owner.t": "select id from owner.t where tenant = 1"}
			ses.rewritePolicyGeneration = 7
			input := &UserInput{sql: "procedure body"}
			execCtx := &ExecCtx{reqCtx: ctx, ses: ses, input: input, remapDb: map[string]string{"saved": "db"}}
			planned := false
			buildPlanWithAuthorization = func(_ context.Context, _ FeSession, _ plan.CompilerContext, stmt tree.Statement, _ *plan.PlanningInput, _ *tree.Select) (*plan.Plan, error) {
				planned = true
				policy := execCtx.input.rewritePolicy
				require.True(t, policy.captured)
				require.Equal(t, uint64(7), policy.generation)
				require.False(t, policy.sessionEnabled)
				selected := stmt.(*tree.PrepareStmt).Stmt.(*tree.Select)
				require.NotNil(t, selected.RewriteOption)
				layers := selected.RewriteOption.Rewrites["owner.t"]
				require.Len(t, layers, 1)
				require.Contains(t, tree.String(layers[0].Stmt, dialect.MYSQL), "where tenant = 1")
				return nil, stop
			}
			var err error
			switch producer {
			case "typed":
				outer, parseErr := parsers.ParseOne(ctx, dialect.MYSQL, "prepare p from select id from owner.t", 1)
				require.NoError(t, parseErr)
				defer outer.Free()
				_, err = doPrepareStmtInSession(execCtx, ses, ses, outer.(*tree.PrepareStmt), "prepare p from select id from owner.t", nil)
			case "string":
				_, err = doPrepareStringInSession(ses, ses, execCtx, &tree.PrepareString{Name: "p", Sql: "select id from owner.t"})
			case "variable":
				require.NoError(t, ses.SetUserDefinedVar("sql", "select id from owner.t", ""))
				_, err = doPrepareVarInSession(ses, ses, execCtx, &tree.PrepareVar{Name: "p", Var: "sql"})
			}
			require.ErrorIs(t, err, stop)
			require.True(t, planned)
			require.Empty(t, ses.prepareStmts)
			require.Same(t, input, execCtx.input)
			require.Nil(t, input.rewritePolicy)
			require.False(t, execCtx.rewriteEnabled)
			require.Equal(t, map[string]string{"saved": "db"}, execCtx.remapDb)
		})
	}

	t.Run("captured request keeps frozen policy", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t, ctrl)
		ses.ruleCache = map[string]string{"owner.t": "select id from owner.t where tenant = 2"}
		policy := &rewritePolicySnapshot{captured: true, enabled: true, generation: 3}
		input := &UserInput{rewritePolicy: policy}
		execCtx := &ExecCtx{reqCtx: ctx, input: input, rewriteEnabled: true,
			sqlOfStmt: `/*+ {"rewrites":{"owner.t":"select id from owner.t where tenant = 1"}} */ prepare p from 'select id from owner.t'`}
		buildPlanWithAuthorization = func(_ context.Context, _ FeSession, _ plan.CompilerContext, stmt tree.Statement, _ *plan.PlanningInput, _ *tree.Select) (*plan.Plan, error) {
			require.Same(t, input, execCtx.input)
			require.Same(t, policy, execCtx.input.rewritePolicy)
			layers := stmt.(*tree.PrepareStmt).Stmt.(*tree.Select).RewriteOption.Rewrites["owner.t"]
			require.Len(t, layers, 1, "do not add the current role as a second policy layer")
			require.Contains(t, tree.String(layers[0].Stmt, dialect.MYSQL), "where tenant = 1")
			return nil, stop
		}
		_, err := doPrepareStringInSession(ses, ses, execCtx, &tree.PrepareString{Name: "p", Sql: "select id from owner.t"})
		require.ErrorIs(t, err, stop)
	})

	t.Run("capture failure prevents planning and registration", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t, ctrl)
		bh := &backgroundExecTest{}
		bh.init()
		failure := moerr.NewInternalError(ctx, "role catalog unavailable")
		bh.sql2err[getSqlForInheritedRoleIDsForRuleCache(0)] = failure
		stub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer stub.Reset()
		buildPlanWithAuthorization = func(context.Context, FeSession, plan.CompilerContext, tree.Statement, *plan.PlanningInput, *tree.Select) (*plan.Plan, error) {
			t.Fatal("planning must not run after capture fails")
			return nil, nil
		}
		execCtx := &ExecCtx{reqCtx: ctx}
		_, err := doPrepareStringInSession(ses, ses, execCtx, &tree.PrepareString{Name: "p", Sql: "select 1"})
		require.ErrorIs(t, err, failure)
		require.Empty(t, ses.prepareStmts)
		require.Nil(t, execCtx.input)
	})

	t.Run("unproven materialized input is rejected", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t, ctrl)
		execCtx := &ExecCtx{reqCtx: ctx, input: &UserInput{rewritePolicyMaterialized: true}}
		_, err := doPrepareStringInSession(ses, ses, execCtx, &tree.PrepareString{Name: "p", Sql: "select 1"})
		require.ErrorContains(t, err, "without a captured owner policy")
		require.Empty(t, ses.prepareStmts)
	})

	t.Run("common constructor requires proof", func(t *testing.T) {
		_, err := createPrepareStmtInSession(&ExecCtx{reqCtx: ctx}, nil, nil, "", nil, nil)
		require.ErrorContains(t, err, "requires a captured owner policy before planning")
	})
}

type preparedViewCompilerContext struct {
	plan.CompilerContext
}

func (c *preparedViewCompilerContext) GetSubscriptionMeta(string, *plan.Snapshot) (*plan0.SubscriptionMeta, error) {
	return nil, nil
}

func (c *preparedViewCompilerContext) DatabaseExists(string, *plan.Snapshot) bool {
	return false
}

func requirePreparedViewRootSQL(t *testing.T, prepared *PrepareStmt, wantRootSQL string) {
	t.Helper()
	preparePlan := prepared.PreparePlan.GetDcl().GetPrepare().GetPlan()
	require.NotNil(t, preparePlan)
	tableDef := preparePlan.GetDdl().GetCreateView().GetTableDef()
	require.NotNil(t, tableDef)

	var viewData plan.ViewData
	require.NoError(t, json.Unmarshal([]byte(tableDef.GetViewSql().GetView()), &viewData))
	wantViewSQL := strings.TrimSpace(wantRootSQL)
	if hintEnd := strings.Index(wantViewSQL, "*/"); strings.HasPrefix(wantViewSQL, "/*+") && hintEnd >= 0 {
		wantViewSQL = strings.TrimSpace(wantViewSQL[hintEnd+2:])
	}
	require.Equal(t, wantViewSQL, strings.TrimSpace(viewData.Stmt))

	var createSQL string
	for _, def := range tableDef.GetDefs() {
		for _, property := range def.GetProperties().GetProperties() {
			if property.GetKey() == catalog.SystemRelAttr_CreateSQL {
				createSQL = property.GetValue()
			}
		}
	}
	require.Equal(t, wantRootSQL, createSQL)
}

func TestPreparedCreateViewUsesInnerRootSQL(t *testing.T) {
	setSessionAlloc("", NewLeakCheckAllocator())
	oldBuildPlanWithAuthorization := buildPlanWithAuthorization
	defer func() {
		buildPlanWithAuthorization = oldBuildPlanWithAuthorization
	}()
	buildPlanWithAuthorization = func(
		_ context.Context,
		_ FeSession,
		compilerCtx plan.CompilerContext,
		stmt tree.Statement, _ *plan.PlanningInput, _ *tree.Select,
	) (*plan.Plan, error) {
		return plan.BuildPlan(&preparedViewCompilerContext{CompilerContext: compilerCtx}, stmt, false, nil)
	}

	for _, tt := range []struct {
		name     string
		outerSQL string
		innerSQL string
	}{
		{
			name:     "create view",
			outerSQL: "prepare create_view_stmt from create view v as select 1",
			innerSQL: "create view v as select 1",
		},
		{
			name:     "create or replace view",
			outerSQL: "prepare replace_view_stmt from create or replace view v as select 2",
			innerSQL: "create or replace view v as select 2",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, tt.outerSQL, 1)
			require.NoError(t, err)
			defer stmt.Free()

			runTestHandle("prepared "+tt.name+" root SQL", t, func(ses *Session) error {
				execCtx := newTestExecCtx(ctx, gomock.NewController(t))
				execCtx.ses = ses
				execCtx.proc = ses.proc
				execCtx.resper = ses.respr
				ses.SetSql(tt.outerSQL)

				prepared, err := handlePrepareStmt(ses, execCtx, stmt.(*tree.PrepareStmt), tt.outerSQL)
				if err != nil {
					return err
				}
				defer prepared.Close()
				requirePreparedViewRootSQL(t, prepared, tt.innerSQL)
				require.Equal(t, tt.outerSQL, ses.GetSql())
				return nil
			})
		})
	}
}

func TestPrepareStringCreateViewUsesRewrittenInnerRootSQL(t *testing.T) {
	setSessionAlloc("", NewLeakCheckAllocator())
	oldBuildPlanWithAuthorization := buildPlanWithAuthorization
	defer func() {
		buildPlanWithAuthorization = oldBuildPlanWithAuthorization
	}()
	buildPlanWithAuthorization = func(
		_ context.Context,
		_ FeSession,
		compilerCtx plan.CompilerContext,
		stmt tree.Statement, _ *plan.PlanningInput, _ *tree.Select,
	) (*plan.Plan, error) {
		return plan.BuildPlan(&preparedViewCompilerContext{CompilerContext: compilerCtx}, stmt, false, nil)
	}

	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	const outerSQL = `/*+ {"remapdb":{"src":"dst"}} */ prepare inline_view from 'create view v as select 1'`
	const innerSQL = "create view v as select 1"
	want, err := rewriteSQLFromMaterializedPolicy(ctx, outerSQL, innerSQL)
	require.NoError(t, err)

	runTestHandle("prepare string create view root SQL", t, func(ses *Session) error {
		execCtx := newTestExecCtx(ctx, gomock.NewController(t))
		execCtx.ses = ses
		execCtx.proc = ses.proc
		execCtx.resper = ses.respr
		execCtx.rewriteEnabled = true
		execCtx.sqlOfStmt = outerSQL
		execCtx.input = &UserInput{rewritePolicy: &rewritePolicySnapshot{captured: true, enabled: true, sessionEnabled: true}}
		ses.SetSql(outerSQL)
		stmt := tree.NewPrepareString("inline_view", innerSQL)
		defer stmt.Free()

		prepared, err := handlePrepareString(ses, execCtx, stmt)
		if err != nil {
			return err
		}
		defer prepared.Close()
		require.Equal(t, want, prepared.Sql)
		requirePreparedViewRootSQL(t, prepared, want)
		require.Equal(t, outerSQL, ses.GetSql())
		return nil
	})
}

func TestResolveAnalyzeDatabaseUsesRemappedDefault(t *testing.T) {
	tcc := &TxnCompilerContext{
		dbName: "dbxxx",
		execCtx: &ExecCtx{
			remapDb: map[string]string{"dbxxx": "dbyyy"},
		},
	}
	unqualified := tree.NewTableName("t", tree.ObjectNamePrefix{}, nil)
	require.Equal(t, "dbyyy", resolveAnalyzeDatabase(tcc, unqualified))
	qualified := tree.NewTableName("t", tree.ObjectNamePrefix{
		SchemaName: "explicit", ExplicitSchema: true,
	}, nil)
	require.Equal(t, "explicit", resolveAnalyzeDatabase(tcc, qualified))
}

type countingMysqlWriter struct {
	*testMysqlWriter
	responses []*Response
	strProps  map[PropertyID]string
	u32Props  map[PropertyID]uint32
	u8Props   map[PropertyID]uint8
	boolProps map[PropertyID]bool
}

func (w *countingMysqlWriter) GetStr(id PropertyID) string    { return w.strProps[id] }
func (w *countingMysqlWriter) GetU32(id PropertyID) uint32    { return w.u32Props[id] }
func (w *countingMysqlWriter) GetU8(id PropertyID) uint8      { return w.u8Props[id] }
func (w *countingMysqlWriter) GetBool(id PropertyID) bool     { return w.boolProps[id] }
func (w *countingMysqlWriter) SetStr(id PropertyID, v string) { w.strProps[id] = v }
func (w *countingMysqlWriter) SetU32(id PropertyID, v uint32) { w.u32Props[id] = v }
func (w *countingMysqlWriter) SetU8(id PropertyID, v uint8)   { w.u8Props[id] = v }
func (w *countingMysqlWriter) SetBool(id PropertyID, v bool)  { w.boolProps[id] = v }
func (w *countingMysqlWriter) GetCapability() uint32          { return w.u32Props[CAPABILITY] }
func (w *countingMysqlWriter) ConnectionID() uint32           { return w.u32Props[CONNID] }
func (w *countingMysqlWriter) Peer() string                   { return w.strProps[PEER] }
func (w *countingMysqlWriter) GetSequenceId() uint8           { return w.u8Props[SEQUENCEID] }
func (w *countingMysqlWriter) IsEstablished() bool            { return w.boolProps[ESTABLISHED] }
func (w *countingMysqlWriter) IsTlsEstablished() bool         { return w.boolProps[TLS_ESTABLISHED] }

func (w *countingMysqlWriter) WriteResponse(_ context.Context, resp *Response) error {
	w.responses = append(w.responses, resp)
	return nil
}

func TestExecuteAnalyzeDerivedQueryRestoresResponderOnError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	writer := &countingMysqlWriter{testMysqlWriter: &testMysqlWriter{}}
	live := NewMysqlResp(writer)
	ses.ReplaceResponser(live)
	outerExecCtx := &ExecCtx{reqCtx: context.Background(), ses: ses}

	_, err := executeAnalyzeDerivedQuery(ses, outerExecCtx, "select from")
	require.Error(t, err)
	require.Same(t, live, ses.GetResponser())
	require.Same(t, outerExecCtx, ses.GetTxnCompileCtx().execCtx)
	require.Zero(t, writer.responses)
}

func TestExecuteAnalyzeDerivedQueryRestoresResponderOnSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	writer := &countingMysqlWriter{testMysqlWriter: &testMysqlWriter{}}
	live := NewMysqlResp(writer)
	ses.ReplaceResponser(live)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	outerExecCtx := &ExecCtx{reqCtx: ctx, ses: ses}
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	txnOperator.EXPECT().GetWorkspace().Return(newTestWorkspace()).AnyTimes()
	txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
	txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(0), nil).AnyTimes()
	txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).AnyTimes()

	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
	ses.txnHandler.storage = eng
	ses.txnHandler.txnOp = txnOperator
	ses.txnHandler.txnCtx = outerExecCtx.reqCtx

	result, err := executeAnalyzeDerivedQuery(ses, outerExecCtx, "select 1")
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, uint64(1), result.GetColumnCount())
	require.Equal(t, uint64(1), result.GetRowCount())
	value, err := result.GetValue(ctx, 0, 0)
	require.NoError(t, err)
	require.EqualValues(t, 1, value)
	require.Same(t, live, ses.GetResponser())
	require.Same(t, outerExecCtx, ses.GetTxnCompileCtx().execCtx)
	require.Zero(t, writer.responses)
}

func TestExecuteAnalyzeDerivedQueryPreservesResponderProperties(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	writer := &countingMysqlWriter{
		testMysqlWriter: &testMysqlWriter{},
		strProps:        map[PropertyID]string{USERNAME: "caller", DBNAME: "db", PEER: "192.0.2.1:6001", AuthString: "auth"},
		u32Props:        map[PropertyID]uint32{CONNID: 24659, CAPABILITY: CLIENT_MULTI_RESULTS},
		u8Props:         map[PropertyID]uint8{SEQUENCEID: 7},
		boolProps:       map[PropertyID]bool{ESTABLISHED: true, TLS_ESTABLISHED: true},
	}
	live := NewMysqlResp(writer)
	ses.ReplaceResponser(live)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	outerExecCtx := &ExecCtx{reqCtx: ctx, ses: ses}
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	txnOperator.EXPECT().GetWorkspace().Return(newTestWorkspace()).AnyTimes()
	txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
	txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).DoAndReturn(func(context.CancelFunc, string) (uint64, error) {
		derived := ses.GetResponser()
		require.Equal(t, uint32(24659), derived.GetU32(CONNID))
		require.Equal(t, "192.0.2.1:6001", derived.GetStr(PEER))
		require.Equal(t, "auth", derived.GetStr(AuthString))
		require.Equal(t, uint32(CLIENT_MULTI_RESULTS), derived.GetU32(CAPABILITY))
		require.Equal(t, live.GetU8(SEQUENCEID), derived.GetU8(SEQUENCEID))
		require.Equal(t, live.GetBool(ESTABLISHED), derived.GetBool(ESTABLISHED))
		require.Equal(t, live.GetBool(TLS_ESTABLISHED), derived.GetBool(TLS_ESTABLISHED))
		proto := derived.MysqlRrWr()
		require.Equal(t, uint32(24659), proto.GetU32(CONNID))
		require.Equal(t, "192.0.2.1:6001", proto.GetStr(PEER))
		require.Equal(t, uint32(CLIENT_MULTI_RESULTS), proto.GetU32(CAPABILITY))
		protocolState := proto.(interface {
			ConnectionID() uint32
			Peer() string
			GetCapability() uint32
			GetSequenceId() uint8
			IsEstablished() bool
			IsTlsEstablished() bool
		})
		require.Equal(t, uint32(24659), protocolState.ConnectionID())
		require.Equal(t, "192.0.2.1:6001", protocolState.Peer())
		require.Equal(t, uint32(CLIENT_MULTI_RESULTS), protocolState.GetCapability())
		require.Equal(t, uint8(7), protocolState.GetSequenceId())
		require.True(t, protocolState.IsEstablished())
		require.True(t, protocolState.IsTlsEstablished())
		derived.SetStr(DBNAME, "derived")
		derived.SetU32(CONNID, 1)
		derived.SetU8(SEQUENCEID, 1)
		derived.SetBool(ESTABLISHED, false)
		return 0, nil
	}).AnyTimes()
	txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).AnyTimes()

	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
	ses.txnHandler.storage = eng
	ses.txnHandler.txnOp = txnOperator
	ses.txnHandler.txnCtx = outerExecCtx.reqCtx

	_, err := executeAnalyzeDerivedQuery(ses, outerExecCtx, "select 1")
	require.NoError(t, err)
	require.Equal(t, uint64(24659), ses.proc.Base.SessionInfo.ConnectionID)
	require.Same(t, live, ses.GetResponser())
	require.Equal(t, "db", writer.strProps[DBNAME])
	require.Equal(t, uint32(24659), writer.u32Props[CONNID])
	require.Equal(t, uint8(7), writer.u8Props[SEQUENCEID])
	require.True(t, writer.boolProps[ESTABLISHED])
	require.Zero(t, writer.responses)
}

func TestAnalyzeStmtUsesSituationResponse(t *testing.T) {
	kind := (&tree.AnalyzeStmt{}).StmtKind()
	require.Equal(t, tree.OUTPUT_UNDEFINED, kind.OutputType())
	require.Equal(t, tree.RESP_BY_SITUATION, kind.RespType())
	require.Equal(t, tree.EXEC_IN_FRONTEND, kind.ExecLocation())
}

func TestAnalyzeSituationResponseSendsAllResults(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	writer := &countingMysqlWriter{testMysqlWriter: &testMysqlWriter{}}
	resper := NewMysqlResp(writer)
	first := makeAnalyzeCountResult("approx_count_distinct(a)", 2)
	second := makeAnalyzeCountResult("approx_count_distinct(x)", 4)
	execCtx := &ExecCtx{
		reqCtx:     context.Background(),
		ses:        ses,
		isLastStmt: true,
		results:    []ExecResult{first, second},
	}
	require.NoError(t, resper.respBySituation(ses, execCtx))
	require.Len(t, writer.responses, 2)
	require.Equal(t, int(COM_QUERY), writer.responses[0].cmd)
	require.Equal(t, int(COM_QUERY), writer.responses[1].cmd)
	require.NotZero(t, writer.responses[0].GetStatus()&SERVER_MORE_RESULTS_EXISTS)
	require.Zero(t, writer.responses[1].GetStatus()&SERVER_MORE_RESULTS_EXISTS)
	require.Same(t, first, writer.responses[0].GetData().(*MysqlExecutionResult).Mrs())
	require.Same(t, second, writer.responses[1].GetData().(*MysqlExecutionResult).Mrs())
	require.Nil(t, execCtx.results)
}

func TestAnalyzeSituationResponseUsesBinaryRowsForStmtExecute(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	writer := &countingMysqlWriter{testMysqlWriter: &testMysqlWriter{}}
	resper := NewMysqlResp(writer)
	execCtx := &ExecCtx{
		reqCtx:     context.Background(),
		ses:        ses,
		isLastStmt: true,
		input:      &UserInput{isBinaryProtExecute: true},
		results: []ExecResult{
			makeAnalyzeCountResult("approx_count_distinct(a)", 2),
			makeAnalyzeCountResult("approx_count_distinct(x)", 4),
		},
	}

	require.NoError(t, resper.respBySituation(ses, execCtx))
	require.Len(t, writer.responses, 2)
	require.Equal(t, int(COM_STMT_EXECUTE), writer.responses[0].cmd)
	require.Equal(t, int(COM_STMT_EXECUTE), writer.responses[1].cmd)
	require.NotZero(t, writer.responses[0].GetStatus()&SERVER_MORE_RESULTS_EXISTS)
	require.Zero(t, writer.responses[1].GetStatus()&SERVER_MORE_RESULTS_EXISTS)
}

func TestCallSituationResponseSendsFinalAffectedRows(t *testing.T) {
	for _, tc := range []struct {
		name             string
		isLastStmt       bool
		wantFinalMoreBit bool
	}{
		{name: "last statement", isLastStmt: true},
		{name: "followed by another statement", wantFinalMoreBit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			ses := newTestSession(t, ctrl)
			writer := &countingMysqlWriter{testMysqlWriter: &testMysqlWriter{}}
			resper := NewMysqlResp(writer)
			execCtx := &ExecCtx{
				reqCtx:     context.Background(),
				ses:        ses,
				stmt:       &tree.CallStmt{},
				isLastStmt: tc.isLastStmt,
				results: []ExecResult{
					makeAnalyzeCountResult("first", 1),
					makeAnalyzeCountResult("second", 2),
				},
				runResult: &util.RunResult{AffectRows: 7},
			}

			require.NoError(t, resper.respBySituation(ses, execCtx))
			require.Len(t, writer.responses, 3)
			require.Equal(t, ResultResponse, writer.responses[0].category)
			require.Equal(t, ResultResponse, writer.responses[1].category)
			require.NotZero(t, writer.responses[0].GetStatus()&SERVER_MORE_RESULTS_EXISTS)
			require.NotZero(t, writer.responses[1].GetStatus()&SERVER_MORE_RESULTS_EXISTS)
			require.Equal(t, OkResponse, writer.responses[2].category)
			require.Equal(t, uint64(7), writer.responses[2].affectedRows)
			if tc.wantFinalMoreBit {
				require.NotZero(t, writer.responses[2].GetStatus()&SERVER_MORE_RESULTS_EXISTS)
			} else {
				require.Zero(t, writer.responses[2].GetStatus()&SERVER_MORE_RESULTS_EXISTS)
			}
		})
	}
}

func TestAnalyzeSituationResponsePreservesOuterMoreResults(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	writer := &countingMysqlWriter{testMysqlWriter: &testMysqlWriter{}}
	resper := NewMysqlResp(writer)
	execCtx := &ExecCtx{
		reqCtx:     context.Background(),
		ses:        ses,
		isLastStmt: false,
		results: []ExecResult{
			makeAnalyzeCountResult("approx_count_distinct(a)", 2),
			makeAnalyzeCountResult("approx_count_distinct(x)", 4),
		},
	}

	require.NoError(t, resper.respBySituation(ses, execCtx))
	require.Len(t, writer.responses, 2)
	require.NotZero(t, writer.responses[0].GetStatus()&SERVER_MORE_RESULTS_EXISTS)
	require.NotZero(t, writer.responses[1].GetStatus()&SERVER_MORE_RESULTS_EXISTS)
}

func TestSituationResponsePropagatesAffectedRows(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	writer := &countingMysqlWriter{testMysqlWriter: &testMysqlWriter{}}
	resper := NewMysqlResp(writer)
	execCtx := &ExecCtx{
		reqCtx:     context.Background(),
		ses:        ses,
		isLastStmt: true,
		runResult:  &util.RunResult{AffectRows: 7},
	}

	require.NoError(t, resper.respBySituation(ses, execCtx))
	require.Len(t, writer.responses, 1)
	require.Equal(t, uint64(7), writer.responses[0].affectedRows)
}

func TestNormalizeProcedureAffectedRows(t *testing.T) {
	require.Equal(t, uint64(0), normalizeProcedureAffectedRows(-1))
	require.Equal(t, uint64(7), normalizeProcedureAffectedRows(7))
}

func TestProcedureCallerAffectedRows(t *testing.T) {
	require.Equal(t, int64(0), procedureCallerAffectedRows(&ExecCtx{}))
	proc := &process.Process{Base: &process.BaseProcess{AffectedRows: new(int64)}}
	proc.SetAffectedRows(7)
	require.Equal(t, int64(7), procedureCallerAffectedRows(&ExecCtx{proc: proc}))
}

func newAnalyzeHandlerTestSession(t *testing.T, ctrl *gomock.Controller) (*Session, *ExecCtx) {
	t.Helper()
	ses := newTestSession(t, ctrl)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	execCtx := &ExecCtx{reqCtx: ctx, ses: ses}
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	txnOperator.EXPECT().GetWorkspace().Return(newTestWorkspace()).AnyTimes()
	txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
	txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	txnOperator.EXPECT().EnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(0)).AnyTimes()
	txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).AnyTimes()

	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
	ses.txnHandler.storage = eng
	ses.txnHandler.txnOp = txnOperator
	ses.txnHandler.txnCtx = ctx
	return ses, execCtx
}

func makeAnalyzeCountResult(name string, value uint64) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	col := &MysqlColumn{}
	col.SetName(name)
	col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	mrs.AddColumn(col)
	mrs.AddRow([]any{value})
	return mrs
}

func Test_convert_type(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("type conversion", t, func() {
		convertEngineTypeToMysqlType(ctx, types.T_any, &MysqlColumn{})
		convertEngineTypeToMysqlType(ctx, types.T_bool, &MysqlColumn{})
		convertEngineTypeToMysqlType(ctx, types.T_timestamp, &MysqlColumn{})
		convertEngineTypeToMysqlType(ctx, types.T_decimal64, &MysqlColumn{})
		convertEngineTypeToMysqlType(ctx, types.T_decimal128, &MysqlColumn{})
		convertEngineTypeToMysqlType(ctx, types.T_blob, &MysqlColumn{})
		convertEngineTypeToMysqlType(ctx, types.T_text, &MysqlColumn{})
	})
}
func TestSerializePlanToJson(t *testing.T) {
	sqls := []string{
		"SELECT N_NAME, N_REGIONKEY FROM NATION WHERE N_REGIONKEY > 0 AND N_NAME LIKE '%AA' ORDER BY N_NAME DESC, N_REGIONKEY LIMIT 10, 20",
		"SELECT N_NAME, N_REGIONKEY a FROM NATION WHERE N_REGIONKEY > 0 ORDER BY a DESC",                                                                                  //test alias
		"SELECT N_NAME, count(distinct N_REGIONKEY) FROM NATION group by N_NAME",                                                                                          //test distinct agg function
		"SELECT N_NAME, MAX(N_REGIONKEY) FROM NATION GROUP BY N_NAME HAVING MAX(N_REGIONKEY) > 10",                                                                        //test agg
		"SELECT N_REGIONKEY + 2 as a, N_REGIONKEY/2, N_REGIONKEY* N_NATIONKEY, N_REGIONKEY % N_NATIONKEY, N_REGIONKEY - N_NATIONKEY FROM NATION WHERE -N_NATIONKEY < -20", //test more expr
		"SELECT N_REGIONKEY FROM NATION where N_REGIONKEY >= N_NATIONKEY or (N_NAME like '%ddd' and N_REGIONKEY >0.5)",                                                    //test more expr
		"SELECT N_NAME,N_REGIONKEY FROM NATION join REGION on NATION.N_REGIONKEY = REGION.R_REGIONKEY",
		"SELECT N_NAME, N_REGIONKEY FROM NATION join REGION on NATION.N_REGIONKEY = REGION.R_REGIONKEY WHERE NATION.N_REGIONKEY > 0",
		"SELECT N_NAME, NATION2.R_REGIONKEY FROM NATION2 join REGION using(R_REGIONKEY) WHERE NATION2.R_REGIONKEY > 0",
		"select n_name from nation intersect all select n_name from nation2",
		"select col1 from (select c_custkey, count(C_NATIONKEY) ff from CUSTOMER group by c_custkey ) a(col1, col2) where col2 > 0 order by col1",
		"select c_custkey from (select c_custkey, count(C_NATIONKEY) ff from CUSTOMER group by c_custkey ) a join NATION b on a.c_custkey = b.N_REGIONKEY where b.N_NATIONKEY > 10",
	}

	for _, sql := range sqls {
		t.Run(sql, func(t *testing.T) {
			mock := plan.NewMockOptimizer(false, newPlanTestProcess(t))
			plan, err := buildSingleSql(mock, t, sql)
			if err != nil {
				t.Fatalf("%+v", err)
			}
			uid, _ := uuid.NewV7()
			stm := &motrace.StatementInfo{StatementID: uid, Statement: []byte(sql), RequestAt: time.Now()}
			h := NewMarshalPlanHandler(mock.CurrentContext().GetContext(), stm, plan, nil)
			json := h.Marshal(mock.CurrentContext().GetContext())
			_, stats := h.Stats(mock.CurrentContext().GetContext(), nil)
			require.Equal(t, int64(0), stats.RowsRead)
			require.Equal(t, int64(0), stats.BytesScan)
			t.Logf("SQL plan to json : %s\n", string(json))

		})
	}
}

func TestPreparedSetExpressionPlanModeIsExplicit(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select ? + 1 from dual", 1)
	require.NoError(t, err)

	_, err = buildPlanWithPrepareMode(ctx, nil, plan.NewEmptyCompilerContext(newPlanTestProcess(t)), stmt, false, nil, nil)
	require.ErrorContains(t, err, "only prepare statement can use ? expr")

	preparedPlan, err := buildPlanWithPrepareMode(ctx, nil, plan.NewEmptyCompilerContext(newPlanTestProcess(t)), stmt, true, nil, nil)
	require.NoError(t, err)
	require.True(t, preparedPlan.GetIsPrepare())
	require.Equal(t, []int32{0}, queryParamPositions(preparedPlan.GetQuery()))
}

func TestBuildPlanWithPrepareModeAllowsMissingCompilerProcess(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select 1", 1)
	require.NoError(t, err)

	compCtx := plan.NewEmptyCompilerContext(nil)
	compCtx.SetContext(nil)
	_, err = buildPlanWithPrepareMode(ctx, nil, compCtx, stmt, false, nil, nil)
	require.NoError(t, err)
	require.Same(t, ctx, compCtx.GetContext())
}

func TestPreparedSetExpressionPlanKeepsGlobalParserOrdinal(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select ?, ? from dual", 1)
	require.NoError(t, err)
	selectStmt := stmt.(*tree.Select)
	clause := selectStmt.Select.(*tree.SelectClause)
	secondParam := clause.Exprs[1].Expr.(*tree.ParamExpr)
	require.Equal(t, 2, secondParam.Offset)
	clause.Exprs = clause.Exprs[1:]

	preparedPlan, err := buildPlanWithPrepareMode(ctx, nil, plan.NewEmptyCompilerContext(newPlanTestProcess(t)), stmt, true, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []int32{1}, queryParamPositions(preparedPlan.GetQuery()))
	require.Equal(t, 2, secondParam.Offset, "planning must not mutate the retained SET AST")
}

func TestPreparedSetExpressionPlanNormalizesAggregateAndWindowParams(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	for _, tc := range []struct {
		sql  string
		want []int32
	}{
		{
			sql:  "select sum(cast(? as signed)) from dual",
			want: []int32{0},
		},
		{
			sql:  "select max(1) from dual group by cast(? as signed)",
			want: []int32{0},
		},
		{
			sql: "select sum(cast(? as signed)) over (" +
				"partition by cast(? as signed) order by cast(? as signed)) from dual",
			want: []int32{0, 1, 2},
		},
	} {
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, tc.sql, 1)
		require.NoError(t, err)
		preparedPlan, err := buildPlanWithPrepareMode(ctx, nil, plan.NewEmptyCompilerContext(newPlanTestProcess(t)), stmt, true, nil, nil)
		require.NoError(t, err)
		require.ElementsMatch(t, tc.want, queryParamPositions(preparedPlan.GetQuery()))
	}
}

func TestPreparedSetExpressionRetryKeepsGlobalParserOrdinal(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select ?, ? from dual", 1)
	require.NoError(t, err)
	selectStmt := stmt.(*tree.Select)
	clause := selectStmt.Select.(*tree.SelectClause)
	secondParam := clause.Exprs[1].Expr.(*tree.ParamExpr)
	clause.Exprs = clause.Exprs[1:]

	retryPlan, err := buildPlanForCompileRetry(
		ctx, nil, plan.NewEmptyCompilerContext(newPlanTestProcess(t)), stmt, true, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []int32{1}, queryParamPositions(retryPlan.GetQuery()))
	require.Equal(t, 2, secondParam.Offset)
}

func TestPreparedQueryRetryKeepsPrunedParserOrdinal(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ses.SetSql("execute p")
	for _, sql := range []string{
		"select b from (select ? a, ? b) d",
		"with d as (select ? a, ? b) select b from d",
	} {
		func() {
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			retryPlan, err := buildPlanForCompileRetry(ctx, ses, plan.NewEmptyCompilerContext(newPlanTestProcess(t)), stmt, false, nil, nil)
			require.NoError(t, err)
			require.Equal(t, []int32{1}, queryParamPositions(retryPlan.GetQuery()))
		}()
	}
}

func TestBuildPlanForCompileRetryReappliesPreparedRuntimeSpecialization(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select coalesce(?, ?) from dual", 1)
	require.NoError(t, err)

	retry := newPreparedExecutionRetry([]any{
		plan.ParamValue{
			Value:               "9007199254740992.0000000001tail",
			IsBinaryProtocol:    true,
			EnableNumericPrefix: true,
		},
		plan.ParamValue{
			Value:            "9007199254740992.0000000000",
			IsBinaryProtocol: true,
			RuntimeType:      types.New(types.T_decimal128, 38, 10), HasRuntimeType: true,
			EnableNumericPrefix: true,
		},
	})
	retryPlan, err := buildPlanForCompileRetry(
		ctx, nil, plan.NewEmptyCompilerContext(newPlanTestProcess(t)), stmt, true, retry, nil)
	require.NoError(t, err)
	require.Empty(t, queryParamPositions(retryPlan.GetQuery()),
		"definition-change retry returned the prepare-time parameterized plan: %s", retryPlan.String())

	root := retryPlan.GetQuery().Nodes[retryPlan.GetQuery().Steps[len(retryPlan.GetQuery().Steps)-1]]
	require.Len(t, root.ProjectList, 1)
	commonValue := root.ProjectList[0]
	require.Equal(t, "coalesce", commonValue.GetF().GetFunc().GetObjName(), commonValue.String())
	require.True(t, types.T(commonValue.Typ.Id).IsDecimal(), commonValue.String())
	requiresV26, err := plan0.RequiresMORPCVersion30NumericPrefix(commonValue)
	require.NoError(t, err)
	require.True(t, requiresV26, commonValue.String())
}

func TestBuildPlanForCompileRetryReprovesPreparedJoin(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ses.SetSql("execute p")
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL,
		"select count(*) from select_test.bind_select a join select_test.bind_select b on a.a=b.a and a.a=hour(time(?)) where a.a=?", 1)
	require.NoError(t, err)
	defer stmt.Free()
	compilerCtx := plan.NewMockCompilerContext(true, newPlanTestProcess(t))
	compilerCtx.SetContext(ctx)
	proc := compilerCtx.GetProcess()
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	defer func() { proc.SetPrepareParams(nil); params.Free(proc.Mp()) }()
	require.NoError(t, vector.AppendBytes(params, []byte("01:00:00"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(params, []byte("1"), false, proc.Mp()))
	proc.SetPrepareParams(params)
	scanFilters := func(query *plan0.Query) int {
		count := 0
		for _, node := range query.Nodes {
			if node.NodeType == plan0.Node_TABLE_SCAN {
				count += len(node.FilterList)
			}
		}
		return count
	}
	retry := newPreparedExecutionRetry([]any{
		plan.ParamValue{Value: "01:00:00"}, plan.ParamValue{Value: int64(1)},
	})
	retry.bindings = []plan.PreparedSourceBinding{
		{Position: 0, Type: types.T_text.ToType()},
		{Position: 1, Type: types.T_int64.ToType()},
	}
	safe, err := buildPlanForCompileRetry(ctx, ses, compilerCtx, stmt, false, retry, nil)
	require.NoError(t, err)
	require.NotNil(t, safe.GetQuery())
	require.Positive(t, scanFilters(safe.GetQuery()), "safe values must restore selective scans")

	require.NoError(t, vector.SetStringAt(params, 0, "900:00:00", proc.Mp()))
	retry.paramVals[0] = plan.ParamValue{Value: "900:00:00"}
	unsafe, err := buildPlanForCompileRetry(ctx, ses, compilerCtx, stmt, false, retry, nil)
	require.NoError(t, err)
	require.NotNil(t, unsafe.GetQuery())
	require.Zero(t, scanFilters(unsafe.GetQuery()), "warning-producing values keep the JOIN boundary")

	require.NoError(t, vector.SetStringAt(params, 0, "01:00:00", proc.Mp()))
	retry.paramVals[0] = plan.ParamValue{Value: "01:00:00"}
	again, err := buildPlanForCompileRetry(ctx, ses, compilerCtx, stmt, false, retry, nil)
	require.NoError(t, err)
	require.Positive(t, scanFilters(again.GetQuery()), "the earlier unsafe retry must not retain its barrier")

	previousCtx := compilerCtx.GetContext()
	invalid, err := parsers.ParseOne(ctx, dialect.MYSQL, "select missing_column", 1)
	require.NoError(t, err)
	defer invalid.Free()
	_, err = buildPreparedBoundQuery(ctx, ses, compilerCtx, invalid, nil, nil)
	require.Error(t, err)
	require.Same(t, previousCtx, compilerCtx.GetContext())
}

func TestBuildPlanForPreparedExpressionRetryPreservesBinaryRuntimeType(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select ? from dual", 1)
	require.NoError(t, err)

	retryPlan, err := buildPlanForCompileRetry(
		ctx, nil, plan.NewEmptyCompilerContext(newPlanTestProcess(t)), stmt, true,
		newPreparedExecutionRetry([]any{plan.ParamValue{
			Value:            "42",
			IsBinaryProtocol: true,
			RuntimeType:      types.T_int64.ToType(),
			HasRuntimeType:   true,
		}}), nil)
	require.NoError(t, err)
	require.Empty(t, queryParamPositions(retryPlan.GetQuery()), retryPlan.String())
	root := retryPlan.GetQuery().Nodes[retryPlan.GetQuery().Steps[len(retryPlan.GetQuery().Steps)-1]]
	require.Len(t, root.ProjectList, 1)
	require.Equal(t, int32(types.T_int64), root.ProjectList[0].Typ.Id, root.ProjectList[0].String())
	require.Equal(t, int64(42), root.ProjectList[0].GetLit().GetI64Val())
}

func queryParamPositions(query *plan0.Query) []int32 {
	var positions []int32
	var visitExpr func(*plan0.Expr)
	visitExpr = func(expr *plan0.Expr) {
		if expr == nil {
			return
		}
		if param := expr.GetP(); param != nil {
			positions = append(positions, param.Pos)
		}
		if fn := expr.GetF(); fn != nil {
			for _, arg := range fn.Args {
				visitExpr(arg)
			}
		}
		if list := expr.GetList(); list != nil {
			for _, item := range list.List {
				visitExpr(item)
			}
		}
		if window := expr.GetW(); window != nil {
			visitExpr(window.WindowFunc)
			for _, item := range window.PartitionBy {
				visitExpr(item)
			}
			for _, order := range window.OrderBy {
				visitExpr(order.Expr)
			}
			if frame := window.Frame; frame != nil {
				if frame.Start != nil {
					visitExpr(frame.Start.Val)
				}
				if frame.End != nil {
					visitExpr(frame.End.Val)
				}
			}
		}
	}
	for _, node := range query.GetNodes() {
		for _, expr := range node.GetProjectList() {
			visitExpr(expr)
		}
		for _, expr := range node.GetFilterList() {
			visitExpr(expr)
		}
		for _, expr := range node.GetGroupBy() {
			visitExpr(expr)
		}
		for _, expr := range node.GetAggList() {
			visitExpr(expr)
		}
		for _, expr := range node.GetWinSpecList() {
			visitExpr(expr)
		}
	}
	return positions
}

func TestPreparedSetExpressionDispatchIsExplicit(t *testing.T) {
	direct := &ExecCtx{cw: &TxnComputationWrapper{}}
	prepared := &ExecCtx{cw: &TxnComputationWrapper{ifIsExeccute: true}}

	require.False(t, preparedSetExpression(direct))
	require.True(t, preparedSetExpression(prepared))
	require.False(t, preparedSetExpression(&ExecCtx{}))
}

func TestMarshalPlanHandlerSanitizesNonFinitePlanStats(t *testing.T) {
	uid, err := uuid.NewV7()
	require.NoError(t, err)
	stmt := &motrace.StatementInfo{
		StatementID: uid,
		Statement:   []byte("select 1"),
		RequestAt:   time.Now().Add(-motrace.GetLongQueryTime() - time.Second),
	}
	logicPlan := &plan0.Plan{
		Plan: &plan0.Plan_Query{
			Query: &plan0.Query{
				Nodes: []*plan0.Node{
					{
						NodeId:   0,
						NodeType: plan0.Node_VALUE_SCAN,
						Stats: &plan0.Stats{
							Cost: math.Inf(1),
						},
					},
				},
				Steps: []int32{0},
			},
		},
	}

	h := NewMarshalPlanHandler(context.Background(), stmt, logicPlan, nil)
	jsonBytes := h.Marshal(context.Background())

	require.NotContains(t, string(jsonBytes), "serialize plan to json error")
}

func TestJsonPlanHandlerSnapshotsPhyPlanBeforePreparedReset(t *testing.T) {
	uid, err := uuid.NewV7()
	require.NoError(t, err)
	stmt := &motrace.StatementInfo{
		StatementID: uid,
		Statement:   []byte("select 1"),
		RequestAt:   time.Now().Add(-motrace.GetLongQueryTime() - time.Second),
	}
	logicPlan := &plan0.Plan{Plan: &plan0.Plan_Query{Query: &plan0.Query{
		Nodes: []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_VALUE_SCAN}},
		Steps: []int32{0},
	}}}
	stats := &process.OperatorStats{
		CallNum:         7,
		OperatorMetrics: map[process.MetricType]int64{process.OpScanTime: 11},
	}
	phyPlan := &models.PhyPlan{LocalScope: []models.PhyScope{{
		RootOperator: &models.PhyOperator{OpName: "value scan", OpStats: stats},
	}}}
	handler := NewJsonPlanHandler(context.Background(), stmt, nil, logicPlan, phyPlan)
	defer handler.Free()

	stats.Reset()
	stats.CallNum = 101
	stats.OperatorMetrics = map[process.MetricType]int64{process.OpScanTime: 103}

	var payload struct {
		PhyPlan struct {
			LocalScope []struct {
				RootOperator struct {
					OpStats struct {
						CallNum         int              `json:"CallCount"`
						OperatorMetrics map[string]int64 `json:"OperatorMetrics"`
					} `json:"OpStats"`
				} `json:"RootOperator"`
			} `json:"scope"`
		}
	}
	jsonBytes := handler.Marshal(context.Background())
	require.NoError(t, json.Unmarshal(jsonBytes, &payload))
	require.Len(t, payload.PhyPlan.LocalScope, 1)
	require.Equal(t, 7, payload.PhyPlan.LocalScope[0].RootOperator.OpStats.CallNum)
	require.Equal(t, int64(11), payload.PhyPlan.LocalScope[0].RootOperator.OpStats.OperatorMetrics["0"])
}

func TestMarshalPlanHandlerSanitizesSnapshotWithoutMutatingSource(t *testing.T) {
	uid, err := uuid.NewV7()
	require.NoError(t, err)
	stmt := &motrace.StatementInfo{
		StatementID: uid,
		Statement:   []byte("select 1"),
		RequestAt:   time.Now().Add(-motrace.GetLongQueryTime() - time.Second),
	}
	logicPlan := &plan0.Plan{Plan: &plan0.Plan_Query{Query: &plan0.Query{
		Nodes: []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_VALUE_SCAN}},
		Steps: []int32{0},
	}}}
	backgroundQuery := &plan0.Query{Nodes: []*plan0.Node{{
		NodeId:   0,
		NodeType: plan0.Node_VALUE_SCAN,
		Stats:    &plan0.Stats{Cost: math.Inf(1)},
	}}, Steps: []int32{0}}
	phyPlan := &models.PhyPlan{LocalScope: []models.PhyScope{{
		RootOperator: &models.PhyOperator{OpName: "value scan", OpStats: &process.OperatorStats{
			BackgroundQueries: []*plan0.Query{backgroundQuery},
		}},
	}}}
	handler := NewJsonPlanHandler(context.Background(), stmt, nil, logicPlan, phyPlan)
	defer handler.Free()

	jsonBytes := handler.Marshal(context.Background())

	require.NotContains(t, string(jsonBytes), "serialize plan to json error")
	require.True(t, math.IsInf(backgroundQuery.Nodes[0].Stats.Cost, 1))
}

func TestJsonPlanHandlerSnapshotSurvivesSourceReuse(t *testing.T) {
	uid, err := uuid.NewV7()
	require.NoError(t, err)
	stmt := &motrace.StatementInfo{
		StatementID: uid,
		Statement:   []byte("select 1"),
		RequestAt:   time.Now().Add(-motrace.GetLongQueryTime() - time.Second),
	}
	logicPlan := &plan0.Plan{Plan: &plan0.Plan_Query{Query: &plan0.Query{
		Nodes: []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_VALUE_SCAN}},
		Steps: []int32{0},
	}}}
	stats := &process.OperatorStats{
		CallNum:         7,
		OperatorMetrics: map[process.MetricType]int64{process.OpScanTime: 11},
		ExtraStats:      map[string]int64{"SpillBytes": 13},
	}
	phyPlan := &models.PhyPlan{LocalScope: []models.PhyScope{{
		RootOperator: &models.PhyOperator{OpName: "value scan", OpStats: stats},
	}}}
	handler := NewJsonPlanHandler(context.Background(), stmt, nil, logicPlan, phyPlan)
	defer handler.Free()

	startReuse := make(chan struct{})
	stopReuse := make(chan struct{})
	firstReuse := make(chan struct{})
	reuseDone := make(chan struct{})
	go func() {
		defer close(reuseDone)
		<-startReuse
		stats.Reset()
		stats.CallNum = 101
		stats.OperatorMetrics = map[process.MetricType]int64{process.OpScanTime: 103}
		stats.ExtraStats = map[string]int64{"SpillBytes": 107}
		close(firstReuse)
		for {
			select {
			case <-stopReuse:
				return
			default:
				stats.Reset()
				stats.CallNum = 101
				stats.OperatorMetrics = map[process.MetricType]int64{process.OpScanTime: 103}
				stats.ExtraStats = map[string]int64{"SpillBytes": 107}
			}
		}
	}()
	close(startReuse)
	<-firstReuse
	jsonBytes := handler.Marshal(context.Background())
	close(stopReuse)
	<-reuseDone

	var payload struct {
		PhyPlan struct {
			LocalScope []struct {
				RootOperator struct {
					OpStats struct {
						CallNum         int              `json:"CallCount"`
						OperatorMetrics map[string]int64 `json:"OperatorMetrics"`
						ExtraStats      map[string]int64 `json:"ExtraStats"`
					} `json:"OpStats"`
				} `json:"RootOperator"`
			} `json:"scope"`
		}
	}
	require.NoError(t, json.Unmarshal(jsonBytes, &payload))
	require.Equal(t, 7, payload.PhyPlan.LocalScope[0].RootOperator.OpStats.CallNum)
	require.Equal(t, int64(11), payload.PhyPlan.LocalScope[0].RootOperator.OpStats.OperatorMetrics["0"])
	require.Equal(t, int64(13), payload.PhyPlan.LocalScope[0].RootOperator.OpStats.ExtraStats["SpillBytes"])
}

func TestJsonPlanHandlerRefreshesTerminalResourceSummary(t *testing.T) {
	uid, err := uuid.NewV7()
	require.NoError(t, err)
	stmt := &motrace.StatementInfo{
		StatementID: uid,
		Statement:   []byte("select 1"),
		RequestAt:   time.Now().Add(-motrace.GetLongQueryTime() - time.Second),
	}
	logicPlan := &plan0.Plan{Plan: &plan0.Plan_Query{Query: &plan0.Query{
		Nodes: []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_VALUE_SCAN}},
		Steps: []int32{0},
	}}}
	h := NewJsonPlanHandler(context.Background(), stmt, nil, logicPlan, nil)
	defer h.Free()
	require.Nil(t, h.jsonBytes)
	require.Nil(t, h.buffer)
	summary := resource.StatementResourceSummary{
		StatementWallNS: 99,
		AttemptCount:    2,
		Usage: resource.Usage{
			ExclusiveActiveNS: 42,
			ClientEgressBytes: 17,
		},
	}
	h.SetResourceSummary(summary)
	require.Nil(t, h.jsonBytes)
	require.Nil(t, h.buffer)
	var payload struct {
		PhyPlan struct {
			Resource *resource.StatementResourceSummary `json:"resource"`
		}
	}
	first := h.Marshal(context.Background())
	firstBuffer := h.buffer
	require.NotNil(t, firstBuffer)
	require.NoError(t, json.Unmarshal(first, &payload))
	require.Equal(t, &summary, payload.PhyPlan.Resource)
	second := h.Marshal(context.Background())
	require.Equal(t, first, second)
	require.Same(t, firstBuffer, h.buffer)
	require.Nil(t, h.marshalHandler.stmt)
	require.Nil(t, h.marshalHandler.query)

	unmarshaled := NewJsonPlanHandler(context.Background(), stmt, nil, logicPlan, nil)
	require.Nil(t, unmarshaled.jsonBytes)
	require.Nil(t, unmarshaled.buffer)
	unmarshaled.Free()
	require.Nil(t, unmarshaled.buffer)
	require.Nil(t, unmarshaled.marshalHandler)
	require.Nil(t, unmarshaled.Marshal(context.Background()))
	unmarshaled.SetResourceSummary(summary)
	var absent *jsonPlanHandler
	absent.SetResourceSummary(summary)
}

func TestSchedulingTracePlanHandlerMarshalsLazilyOnce(t *testing.T) {
	recorder := new(schedule.TraceRecorder)
	attempt := recorder.StartAttempt()
	recorder.RecordFailure(attempt, "candidate-discovery", schedule.Worker{})
	h := newSchedulingTracePlanHandler(context.Background(), recorder.Snapshot(), -1)
	defer h.Free()
	require.Nil(t, h.jsonBytes)
	require.Nil(t, h.buffer)

	first := h.Marshal(context.Background())
	firstBuffer := h.buffer
	require.NotEmpty(t, first)
	require.NotNil(t, firstBuffer)
	require.Equal(t, first, h.Marshal(context.Background()))
	require.Same(t, firstBuffer, h.buffer)
}

func TestJsonPlanHandlerKeepsStaticPlanPlaceholders(t *testing.T) {
	uid, err := uuid.NewV7()
	require.NoError(t, err)
	stmt := &motrace.StatementInfo{
		StatementID: uid,
		Statement:   []byte("select 1"),
		RequestAt:   time.Now(),
	}
	shortPlan := &plan0.Plan{Plan: &plan0.Plan_Query{Query: &plan0.Query{
		Nodes: []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_VALUE_SCAN}},
		Steps: []int32{0},
	}}}
	shortHandler := NewJsonPlanHandler(
		context.Background(), stmt, nil, shortPlan, nil, WithWaitActiveCost(time.Hour))
	defer shortHandler.Free()
	require.Nil(t, shortHandler.marshalHandler.marshalPlan)
	require.Equal(t, sqlQueryIgnoreExecPlan, shortHandler.Marshal(context.Background()))
	require.Nil(t, shortHandler.buffer)

	noPlanHandler := NewJsonPlanHandler(context.Background(), stmt, nil, nil, nil)
	defer noPlanHandler.Free()
	require.Equal(t, sqlQueryNoRecordExecPlan, noPlanHandler.Marshal(context.Background()))
	require.Nil(t, noPlanHandler.buffer)
}

func TestMarshalPlanHandlerPersistsDistributedSchedulingTraceWithoutFullPlan(t *testing.T) {
	recorder := new(schedule.TraceRecorder)
	attempt := recorder.StartAttempt()
	recorder.RecordQuery(attempt, schedule.QueryDecision{
		ExecKind:  schedule.QueryExecAPMultiCN,
		CurrentCN: schedule.Worker{ID: "local"},
		Workers: schedule.Workers{
			{ID: "cn-a", Addr: "cn-a:6001", Mcpu: 4},
			{ID: "cn-b", Addr: "cn-b:6001", Mcpu: 8},
		},
		CandidateResolution: schedule.CandidateResolution{
			DiscoverySource: schedule.CandidateSourceEngineNodes,
			PoolResolution:  schedule.PoolResolutionLegacyEngineNodes,
			DiscoveredCount: 2,
		},
		ResolvedCandidateCount: 2,
		Reason:                 schedule.ReasonMultiCN,
		CurrentCNPolicy:        schedule.CurrentCNAllowed,
		Satisfied:              true,
	})
	traceSnapshot := recorder.Snapshot()
	h := &marshalPlanHandler{
		query: &plan0.Query{},
		marshalPlanConfig: marshalPlanConfig{
			schedulingTrace: &traceSnapshot,
		},
	}
	defer h.Free()

	jsonBytes := h.Marshal(context.Background())
	var payload struct {
		Scheduling schedule.Trace `json:"scheduling"`
	}
	require.NoError(t, json.Unmarshal(jsonBytes, &payload))
	require.Equal(t, 1, payload.Scheduling.AttemptCount)
	require.Equal(t, 2, payload.Scheduling.Attempts[0].Query.SelectedCount)
	require.True(t, payload.Scheduling.Attempts[0].Query.Selected[0].Routable)
	require.True(t, payload.Scheduling.Attempts[0].Query.Selected[1].Routable)
	require.NotContains(t, string(jsonBytes), "cn-a:6001")
	require.NotContains(t, string(jsonBytes), "cn-b:6001")
	require.NotContains(t, string(jsonBytes), "\"addr\"")
	require.NotContains(t, string(jsonBytes), "\"steps\"")
}

func TestAppendSchedulingExplainRendersPreviewAndHandlesNil(t *testing.T) {
	recorder := new(schedule.TraceRecorder)
	recorder.SetMode(schedule.TraceModePreview)
	attempt := recorder.StartAttempt()
	recorder.RecordFailure(attempt, "candidate-discovery", schedule.Worker{})
	buffer := explain.NewExplainDataBuffer()

	appendSchedulingExplain(buffer, recorder.Snapshot())
	require.Contains(t, strings.Join(buffer.Lines, "\n"), "Scheduling (preview):")
	require.Contains(t, strings.Join(buffer.Lines, "\n"), "candidate-discovery")

	appendSchedulingExplain(nil, recorder.Snapshot())
	before := len(buffer.Lines)
	appendSchedulingExplain(buffer, schedule.Trace{})
	require.Equal(t, before, len(buffer.Lines))
}

func TestExplainSchedulingEnabledUsesSessionOptIn(t *testing.T) {
	require.False(t, explainSchedulingEnabled(nil))

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	require.False(t, explainSchedulingEnabled(ses))

	require.NoError(t, ses.SetSessionSysVar(context.Background(), enableExplainScheduling, int64(1)))
	require.True(t, explainSchedulingEnabled(ses))
	require.NoError(t, ses.SetSessionSysVar(context.Background(), enableExplainScheduling, int64(0)))
	require.False(t, explainSchedulingEnabled(ses))
}

func TestQuerySchedulingIntentUsesSessionAndSetVarCapableVariables(t *testing.T) {
	require.Equal(t, schedule.SchedulingIntent{
		PoolFallback:      schedule.PoolFallbackLegacyCompatible,
		EmptyWorkerPolicy: schedule.EmptyWorkerLocalFallback,
		CurrentCNPolicy:   schedule.CurrentCNAllowed,
		WorkerSet:         schedule.WorkerSetPolicy{Mode: schedule.WorkerSetAll},
	}, querySchedulingIntent(nil))

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	require.NoError(t, ses.SetSessionSysVar(context.Background(), queryMaxWorkers, int64(3)))
	require.NoError(t, ses.SetSessionSysVar(context.Background(), queryPoolStrict, int64(1)))

	intent := querySchedulingIntent(ses)
	require.True(t, intent.Explicit)
	require.Equal(t, schedule.PoolFallbackStrict, intent.PoolFallback)
	require.Equal(t, schedule.EmptyWorkerFail, intent.EmptyWorkerPolicy)
	require.Equal(t, schedule.WorkerSetMax, intent.WorkerSet.Mode)
	require.Equal(t, 3, intent.WorkerSet.MaxWorkers)
	require.True(t, gSysVarsDefs[queryMaxWorkers].SetVarHintApplies)
	require.True(t, gSysVarsDefs[queryPoolStrict].SetVarHintApplies)
	maxWorkersType := gSysVarsDefs[queryMaxWorkers].Type.(SystemVariableIntType)
	require.Equal(t, int64(2147483647), maxWorkersType.maximum)
}

func TestQuerySchedulingIntentAppliesStatementSetVarOverrides(t *testing.T) {
	intent := querySchedulingIntentForStatement(nil,
		"select /*+ SET_VAR(query_max_workers=2) SET_VAR(query_pool_strict='ON') */ 1")
	require.True(t, intent.Explicit)
	require.Equal(t, schedule.WorkerSetMax, intent.WorkerSet.Mode)
	require.Equal(t, 2, intent.WorkerSet.MaxWorkers)
	require.Equal(t, schedule.PoolFallbackStrict, intent.PoolFallback)
	require.Equal(t, schedule.EmptyWorkerFail, intent.EmptyWorkerPolicy)

	// Optimizer hints use first-wins semantics for duplicate variables.
	intent = querySchedulingIntentForStatement(nil,
		"select /*+ SET_VAR(query_max_workers=1) SET_VAR(query_max_workers=2) */ 1")
	require.Equal(t, 1, intent.WorkerSet.MaxWorkers)

	// Hint-looking text outside optimizer-hint comments must not affect intent.
	intent = querySchedulingIntentForStatement(nil,
		"select '/*+ SET_VAR(query_max_workers=3) */' /* SET_VAR(query_pool_strict=on) */")
	require.False(t, intent.Explicit)
	require.Equal(t, schedule.WorkerSetAll, intent.WorkerSet.Mode)

	// SET_VAR-looking text nested in another hint or its quoted arguments is
	// not a top-level optimizer hint and must not become scheduling policy.
	intent = querySchedulingIntentForStatement(nil,
		"select /*+ QB_NAME('SET_VAR(query_max_workers=3)') OTHER(SET_VAR(query_pool_strict=on)) */ 1")
	require.False(t, intent.Explicit)
	require.Equal(t, schedule.WorkerSetAll, intent.WorkerSet.Mode)
}

func TestQuerySchedulingIntentScannerRespectsNoBackslashEscapes(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	require.NoError(t, ses.SetSessionSysVar(context.Background(), "sql_mode", "NO_BACKSLASH_ESCAPES"))

	// With NO_BACKSLASH_ESCAPES, the quote after the backslash closes the
	// string, so the following optimizer comment is in SQL lexical space.
	intent := querySchedulingIntentForStatement(ses,
		`select 'value\' /*+ SET_VAR(query_max_workers=3) */`)
	require.True(t, intent.Explicit)
	require.Equal(t, schedule.WorkerSetMax, intent.WorkerSet.Mode)
	require.Equal(t, 3, intent.WorkerSet.MaxWorkers)
}

func TestQuerySchedulingIntentRejectsInvalidStatementSetVar(t *testing.T) {
	for _, sql := range []string{
		"select /*+ SET_VAR(query_max_workers=-1) */ 1",
		"select /*+ SET_VAR(query_max_workers=2147483648) */ 1",
		"select /*+ SET_VAR(query_pool_strict=maybe) */ 1",
		"select /*+ SET_VAR(query_max_workers) */ 1",
	} {
		intent := querySchedulingIntentForStatement(nil, sql)
		require.True(t, intent.Explicit, sql)
		require.False(t, intent.PoolFallback.Valid(), sql)
	}
}

func TestWithSchedulingTraceTakesIndependentOwnership(t *testing.T) {
	recorder := new(schedule.TraceRecorder)
	attempt := recorder.StartAttempt()
	recorder.RecordFailure(attempt, "candidate-discovery", schedule.Worker{})
	trace := recorder.Snapshot()
	config := marshalPlanConfig{}

	WithSchedulingTrace(trace)(&config)
	trace.Attempts[0].Failures[0].Category = "changed"

	require.NotNil(t, config.schedulingTrace)
	require.Equal(t, "candidate-discovery", config.schedulingTrace.Attempts[0].Failures[0].Category)
}

type successfulSchedulingPreviewEngine struct {
	engine.Engine
}

func (*successfulSchedulingPreviewEngine) DiscoverQueryCandidates(context.Context) (engine.QueryCandidates, error) {
	return engine.QueryCandidates{{
		Service: metadata.CNService{
			ServiceID:              "preview-cn",
			PipelineServiceAddress: "preview-cn:6001",
		},
		Mcpu: 1,
	}}, nil
}

func (*successfulSchedulingPreviewEngine) ResolveQueryCandidatePool(
	_ context.Context,
	_ engine.QueryCandidates,
	_ engine.QueryCandidatePoolRequest,
) (engine.ResolvedQueryPool, error) {
	return engine.ResolvedQueryPool{
		Nodes:             engine.Nodes{{Id: "preview-cn", Addr: "preview-cn:6001", Mcpu: 1}},
		RequestedIdentity: "preview",
		Identity:          "preview",
		Resolution:        engine.QueryPoolResolutionAllCompatible,
	}, nil
}

type strictNoSelectorSchedulingPreviewEngine struct {
	*disttae.Engine
	candidates engine.QueryCandidates
}

func (e *strictNoSelectorSchedulingPreviewEngine) DiscoverQueryCandidates(
	ctx context.Context,
) (engine.QueryCandidates, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return e.candidates, nil
}

func TestDirectSessionStrictPoolWithoutLabelSelectorFailsClosed(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	ses.SetTenantInfo(&TenantInfo{Tenant: "tenant-a", User: "user-a"})
	ses.txnHandler.storage = &strictNoSelectorSchedulingPreviewEngine{
		Engine: new(disttae.Engine),
		candidates: engine.QueryCandidates{
			{Service: metadata.CNService{
				ServiceID: "tenant-a", PipelineServiceAddress: "tenant-a:6001",
				Labels: map[string]metadata.LabelList{
					"account": {Labels: []string{"tenant-a"}},
				},
				WorkState: metadata.WorkState_Working,
			}, Mcpu: 4},
			{Service: metadata.CNService{
				ServiceID: "tenant-b", PipelineServiceAddress: "tenant-b:6001",
				Labels: map[string]metadata.LabelList{
					"account": {Labels: []string{"tenant-b"}},
				},
				WorkState: metadata.WorkState_Working,
			}, Mcpu: 4},
		},
	}
	require.Empty(t, ses.getCNLabels())
	require.NoError(t, ses.SetSessionSysVar(context.Background(), queryPoolStrict, int64(1)))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	trace := previewQuerySchedulingInContext(
		ctx,
		ses,
		&plan0.Query{Nodes: []*plan0.Node{{NodeType: plan0.Node_TABLE_SCAN}}},
		false,
		"",
		nil,
	)

	require.Len(t, trace.Attempts, 1)
	require.NotNil(t, trace.Attempts[0].Query)
	require.Equal(t, schedule.ReasonNoCandidateCN, trace.Attempts[0].Query.Reason)
	require.False(t, trace.Attempts[0].Query.Satisfied)
	require.Equal(t, "strict", trace.Attempts[0].Query.PoolFallbackPolicy)
	require.Equal(t, string(engine.QueryPoolResolutionNoMatch), trace.Attempts[0].Query.ResolvedPoolResolution)
	require.Equal(t, "strict-missing-label-selector", trace.Attempts[0].Query.PoolFallbackReason)
	require.Equal(t, 2, trace.Attempts[0].Query.DiscoveredCount)
	require.Zero(t, trace.Attempts[0].Query.ResolvedCount)
}

func TestWriteExplainResultRejectsUnresolvedIndexHint(t *testing.T) {
	query := &plan0.Query{UnresolvedIndexHints: []*plan0.UnresolvedIndexHint{{
		Table: &plan0.ObjectRef{ObjName: "t"}, IndexName: "idx_missing",
	}}}
	// No session is needed: validation must finish before result publication.
	err := writeExplainResult(context.Background(), nil, nil,
		&plan0.Plan{Plan: &plan0.Plan_Query{Query: query}}, nil, "", nil)
	var moErr *moerr.Error
	require.ErrorAs(t, err, &moErr)
	require.Equal(t, moerr.ER_KEY_DOES_NOT_EXIST, moErr.MySQLCode())
}

func TestWriteExplainResultSetsValidTextMetadata(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ctx := context.Background()
	query := &plan0.Query{
		StmtType: plan0.Query_DELETE,
		Nodes:    []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_VALUE_SCAN}},
		Steps:    []int32{0},
	}

	err := writeExplainResult(
		ctx,
		ses,
		tree.NewExplainStmt(&tree.Delete{}, "text"),
		&plan0.Plan{Plan: &plan0.Plan_Query{Query: query}},
		explain.NewExplainDefaultOptions(),
		"",
		nil,
	)
	require.NoError(t, err)

	column, err := ses.GetMysqlResultSet().GetColumn(ctx, 0)
	require.NoError(t, err)
	mysqlColumn := column.(*MysqlColumn)
	require.Equal(t, defines.MYSQL_TYPE_VAR_STRING, mysqlColumn.ColumnType())
	require.Equal(t, uint16(charsetVarchar), mysqlColumn.Charset())
	require.Equal(t, uint32(math.MaxUint32), mysqlColumn.Length())
}

func TestWriteExplainResultSetsStableJSONMetadata(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ctx := context.Background()
	query := &plan0.Query{
		StmtType: plan0.Query_SELECT,
		Nodes:    []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_VALUE_SCAN}},
		Steps:    []int32{0},
	}
	stmt := tree.NewExplainStmt(&tree.Select{}, "json")
	stmt.Options = []tree.OptionElem{{Name: tree.FormatOption, Value: "json"}}

	err := writeExplainResult(
		ctx,
		ses,
		stmt,
		&plan0.Plan{Plan: &plan0.Plan_Query{Query: query}},
		&explain.ExplainOptions{Format: explain.EXPLAIN_FORMAT_JSON},
		"",
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(1), ses.GetMysqlResultSet().GetRowCount())
	column, err := ses.GetMysqlResultSet().GetColumn(ctx, 0)
	require.NoError(t, err)
	mysqlColumn := column.(*MysqlColumn)
	require.Equal(t, "EXPLAIN", mysqlColumn.Name())
	require.Equal(t, defines.MYSQL_TYPE_VAR_STRING, mysqlColumn.ColumnType())
	require.Equal(t, uint16(charsetVarchar), mysqlColumn.Charset())
	require.Equal(t, uint32(math.MaxUint32), mysqlColumn.Length())
}

func TestDoExplainStmtIncludesSchedulingPreviewWithoutFailingDiscovery(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	ses.txnHandler.storage = &successfulSchedulingPreviewEngine{}
	oldBuildPlanWithAuthorization := buildPlanWithAuthorization
	defer func() {
		buildPlanWithAuthorization = oldBuildPlanWithAuthorization
	}()
	buildPlanWithAuthorization = func(
		context.Context,
		FeSession,
		plan.CompilerContext,
		tree.Statement, *plan.PlanningInput, *tree.Select,
	) (*plan.Plan, error) {
		return &plan.Plan{
			Plan: &plan0.Plan_Query{
				Query: &plan0.Query{
					Nodes: []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_VALUE_SCAN}},
					Steps: []int32{0},
				},
			},
		}, nil
	}

	require.NoError(t, ses.SetSessionSysVar(context.Background(), enableExplainScheduling, int64(1)))
	stmt := tree.NewExplainStmt(&tree.Select{}, "text")
	err := doExplainStmt(
		context.Background(),
		ses,
		stmt,
		"explain select /*+ SET_VAR(query_max_workers=1) */ 1",
	)
	require.NoError(t, err)

	var output strings.Builder
	for i := uint64(0); i < ses.GetMysqlResultSet().GetRowCount(); i++ {
		row, rowErr := ses.GetMysqlResultSet().GetRow(context.Background(), i)
		require.NoError(t, rowErr)
		require.Len(t, row, 1)
		output.WriteString(row[0].(string))
		output.WriteByte('\n')
	}
	require.Contains(t, output.String(), "Scheduling (preview):")
	require.Contains(t, output.String(), "Intent: explicit=true")
	require.Contains(t, output.String(), "worker-set=max-workers max-workers=1")
}

func TestDoExplainExecuteUsesPreparedSchedulingSQL(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	ses.txnHandler.storage = &successfulSchedulingPreviewEngine{}
	oldBuildPlanWithAuthorization := buildPlanWithAuthorization
	defer func() {
		buildPlanWithAuthorization = oldBuildPlanWithAuthorization
	}()
	buildPlanWithAuthorization = func(
		context.Context,
		FeSession,
		plan.CompilerContext,
		tree.Statement, *plan.PlanningInput, *tree.Select,
	) (*plan.Plan, error) {
		return &plan.Plan{
			Plan: &plan0.Plan_Query{
				Query: &plan0.Query{
					Nodes: []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_VALUE_SCAN}},
					Steps: []int32{0},
				},
			},
		}, nil
	}

	ctx := context.Background()
	require.NoError(t, ses.SetSessionSysVar(ctx, enableExplainScheduling, int64(1)))
	require.NoError(t, ses.SetPrepareStmt(ctx, "sched", &PrepareStmt{
		Name:              "sched",
		Sql:               `select 'value\' /*+ SET_VAR(query_max_workers=2) */`,
		schedulingSQLMode: "NO_BACKSLASH_ESCAPES",
	}))
	err := doExplainStmt(
		ctx,
		ses,
		tree.NewExplainStmt(tree.NewExecute(tree.Identifier("sched")), "text"),
		"explain /*+ SET_VAR(query_max_workers=1) */ execute sched",
	)
	require.NoError(t, err)

	var output strings.Builder
	for i := uint64(0); i < ses.GetMysqlResultSet().GetRowCount(); i++ {
		row, rowErr := ses.GetMysqlResultSet().GetRow(ctx, i)
		require.NoError(t, rowErr)
		output.WriteString(row[0].(string))
		output.WriteByte('\n')
	}
	require.Contains(t, output.String(), "worker-set=max-workers max-workers=2")
	require.NotContains(t, output.String(), "worker-set=max-workers max-workers=1")
}

func TestDoExplainStmtKeepsSchedulingPreviewOptIn(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	oldBuildPlanWithAuthorization := buildPlanWithAuthorization
	defer func() {
		buildPlanWithAuthorization = oldBuildPlanWithAuthorization
	}()
	buildPlanWithAuthorization = func(
		context.Context,
		FeSession,
		plan.CompilerContext,
		tree.Statement, *plan.PlanningInput, *tree.Select,
	) (*plan.Plan, error) {
		return &plan.Plan{
			Plan: &plan0.Plan_Query{
				Query: &plan0.Query{
					Nodes: []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_VALUE_SCAN}},
					Steps: []int32{0},
				},
			},
		}, nil
	}

	err := doExplainStmt(
		context.Background(),
		ses,
		tree.NewExplainStmt(&tree.Select{}, "text"),
	)
	require.NoError(t, err)

	var output strings.Builder
	for i := uint64(0); i < ses.GetMysqlResultSet().GetRowCount(); i++ {
		row, rowErr := ses.GetMysqlResultSet().GetRow(context.Background(), i)
		require.NoError(t, rowErr)
		require.Len(t, row, 1)
		output.WriteString(row[0].(string))
		output.WriteByte('\n')
	}
	require.NotContains(t, output.String(), "Scheduling (")
}

func TestDoExplainStmtDoesNotSwallowRequestCancellation(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	oldBuildPlanWithAuthorization := buildPlanWithAuthorization
	defer func() {
		buildPlanWithAuthorization = oldBuildPlanWithAuthorization
	}()
	buildPlanWithAuthorization = func(
		context.Context,
		FeSession,
		plan.CompilerContext,
		tree.Statement, *plan.PlanningInput, *tree.Select,
	) (*plan.Plan, error) {
		return &plan.Plan{
			Plan: &plan0.Plan_Query{
				Query: &plan0.Query{
					Nodes: []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_VALUE_SCAN}},
					Steps: []int32{0},
				},
			},
		}, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := doExplainStmt(ctx, ses, tree.NewExplainStmt(&tree.Select{}, "text"))
	require.ErrorIs(t, err, context.Canceled)
}

type blockingSchedulingPreviewEngine struct {
	engine.Engine
}

func (*blockingSchedulingPreviewEngine) DiscoverQueryCandidates(
	ctx context.Context,
) (engine.QueryCandidates, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (*blockingSchedulingPreviewEngine) ResolveQueryCandidatePool(
	context.Context,
	engine.QueryCandidates,
	engine.QueryCandidatePoolRequest,
) (engine.ResolvedQueryPool, error) {
	return engine.ResolvedQueryPool{}, moerr.NewInternalErrorNoCtx("pool resolution should not run")
}

func TestSchedulingPreviewHasIndependentTimeout(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	ses.txnHandler.storage = &blockingSchedulingPreviewEngine{}

	started := time.Now()
	trace := previewQueryScheduling(
		context.Background(),
		ses,
		&plan0.Query{Nodes: []*plan0.Node{{NodeType: plan0.Node_TABLE_SCAN}}},
		false,
		ses.GetSql(),
		nil,
	)

	require.Less(t, time.Since(started), time.Second)
	require.Equal(t, schedule.TraceModePreview, trace.Mode)
	require.Equal(t, "candidate-discovery", trace.Attempts[0].Failures[0].Category)
}

type blockingPoolResolutionPreviewEngine struct {
	engine.Engine
	entered  chan struct{}
	canceled chan error
	release  chan struct{}
}

func (*blockingPoolResolutionPreviewEngine) DiscoverQueryCandidates(
	context.Context,
) (engine.QueryCandidates, error) {
	return nil, nil
}

func (e *blockingPoolResolutionPreviewEngine) ResolveQueryCandidatePool(
	ctx context.Context,
	_ engine.QueryCandidates,
	_ engine.QueryCandidatePoolRequest,
) (engine.ResolvedQueryPool, error) {
	close(e.entered)
	select {
	case <-ctx.Done():
		err := ctx.Err()
		e.canceled <- err
		return engine.ResolvedQueryPool{}, err
	case <-e.release:
		return engine.ResolvedQueryPool{}, moerr.NewInternalErrorNoCtx("test cleanup released pool resolution")
	}
}

func TestSchedulingPreviewCancellationDuringPoolResolution(t *testing.T) {
	ctrl := gomock.NewController(t)
	t.Cleanup(ctrl.Finish)
	ses := newTestSession(t, ctrl)
	t.Cleanup(ses.Close)
	e := &blockingPoolResolutionPreviewEngine{
		entered:  make(chan struct{}),
		canceled: make(chan error, 1),
		release:  make(chan struct{}),
	}
	ses.txnHandler.storage = e
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan schedule.Trace, 1)
	done := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		close(e.release)
		<-done
	})
	go func() {
		defer close(done)
		result <- previewQuerySchedulingInContext(
			ctx,
			ses,
			&plan0.Query{Nodes: []*plan0.Node{{NodeType: plan0.Node_TABLE_SCAN}}},
			false,
			ses.GetSql(),
			nil,
		)
	}()

	select {
	case <-e.entered:
	case trace := <-result:
		t.Fatalf("preview returned before pool resolution: %+v", trace)
	case <-time.After(10 * time.Second):
		t.Fatal("preview did not enter pool resolution")
	}
	cancel()
	var trace schedule.Trace
	select {
	case trace = <-result:
	case <-time.After(10 * time.Second):
		t.Fatal("preview did not finish after cancellation")
	}

	select {
	case err := <-e.canceled:
		require.ErrorIs(t, err, context.Canceled)
	default:
		t.Fatal("pool resolution did not observe cancellation")
	}
	require.Equal(t, schedule.TraceModePreview, trace.Mode)
	require.Len(t, trace.Attempts, 1)
	require.Len(t, trace.Attempts[0].Failures, 1)
	require.Equal(t, "pool-resolution", trace.Attempts[0].Failures[0].Category)
}

type blockingLegacySchedulingPreviewEngine struct {
	engine.Engine
	called  chan struct{}
	release chan struct{}
}

func (e *blockingLegacySchedulingPreviewEngine) Nodes(
	bool,
	string,
	string,
	map[string]string,
) (engine.Nodes, error) {
	close(e.called)
	<-e.release
	return nil, nil
}

func TestSchedulingPreviewDoesNotCallBlockingLegacyEngine(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	legacy := &blockingLegacySchedulingPreviewEngine{
		called:  make(chan struct{}),
		release: make(chan struct{}),
	}
	ses.txnHandler.storage = legacy

	done := make(chan schedule.Trace, 1)
	go func() {
		done <- previewQueryScheduling(
			context.Background(),
			ses,
			&plan0.Query{Nodes: []*plan0.Node{{NodeType: plan0.Node_TABLE_SCAN}}},
			false,
			ses.GetSql(),
			nil,
		)
	}()

	var trace schedule.Trace
	select {
	case trace = <-done:
		close(legacy.release)
	case <-time.After(time.Second):
		close(legacy.release)
		<-done
		t.Fatal("scheduling preview called blocking legacy Engine.Nodes")
	}
	select {
	case <-legacy.called:
		t.Fatal("scheduling preview must not call legacy Engine.Nodes")
	default:
	}
	require.Equal(t, schedule.TraceModePreview, trace.Mode)
	require.Equal(t, "candidate-provider", trace.Attempts[0].Failures[0].Category)
}

func TestSchedulingTraceFromComputationWrapperReturnsIndependentSnapshot(t *testing.T) {
	cw := &TxnComputationWrapper{}
	attempt := cw.schedulingTrace.StartAttempt()
	cw.schedulingTrace.RecordFailure(attempt, "failure", schedule.Worker{})

	trace := schedulingTraceFromComputationWrapper(cw)
	require.Equal(t, "failure", trace.Attempts[0].Failures[0].Category)
	trace.Attempts[0].Failures[0].Category = "changed"
	require.Equal(t, "failure", cw.SchedulingTrace().Attempts[0].Failures[0].Category)
}

func TestSchedulingTraceForExplainUsesSessionOptIn(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	cw := &TxnComputationWrapper{}
	attempt := cw.schedulingTrace.StartAttempt()
	cw.schedulingTrace.RecordFailure(attempt, "failure", schedule.Worker{})

	require.True(t, schedulingTraceForExplain(ses, cw).Empty())
	require.NoError(t, ses.SetSessionSysVar(context.Background(), enableExplainScheduling, int64(1)))
	require.Equal(t, "failure", schedulingTraceForExplain(ses, cw).Attempts[0].Failures[0].Category)
}

func TestBuildMoExplainPhyPlanAppendsActualSchedulingTrace(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	recorder := new(schedule.TraceRecorder)
	attempt := recorder.StartAttempt()
	recorder.RecordFailure(attempt, "runtime-ineligible-selected-worker", schedule.Worker{ID: "cn"})
	var rows []string
	fill := func(_ FeSession, _ *ExecCtx, bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat == nil {
			return nil
		}
		for i := 0; i < bat.RowCount(); i++ {
			rows = append(rows, bat.Vecs[0].GetStringAt(i))
		}
		return nil
	}

	err := buildMoExplainPhyPlan(
		&ExecCtx{reqCtx: context.Background()},
		"QUERY PLAN",
		bufio.NewReader(strings.NewReader("Physical plan")),
		ses,
		fill,
		recorder.Snapshot(),
	)
	require.NoError(t, err)
	require.Equal(t, "Physical plan", rows[0])
	output := strings.Join(rows, "\n")
	require.Contains(t, output, "Scheduling (execution):")
	require.Contains(t, output, "runtime-ineligible-selected-worker")
}

func TestMarshalPlanHandlerDoesNotAmplifyShortLocalSchedulingTrace(t *testing.T) {
	recorder := new(schedule.TraceRecorder)
	attempt := recorder.StartAttempt()
	recorder.RecordQuery(attempt, schedule.QueryDecision{
		ExecKind:  schedule.QueryExecTP,
		CurrentCN: schedule.Worker{ID: "local"},
		Workers:   schedule.Workers{{ID: "local"}},
		Reason:    schedule.ReasonLocalExecType,
		CandidateResolution: schedule.CandidateResolution{
			DiscoverySource: schedule.CandidateSourceNotRequired,
			PoolResolution:  schedule.PoolResolutionNotRequired,
		},
		CurrentCNPolicy: schedule.CurrentCNAllowed,
		Satisfied:       true,
	})
	traceSnapshot := recorder.Snapshot()
	h := &marshalPlanHandler{
		query: &plan0.Query{},
		marshalPlanConfig: marshalPlanConfig{
			schedulingTrace: &traceSnapshot,
		},
	}
	defer h.Free()

	require.Equal(t, sqlQueryIgnoreExecPlan, h.Marshal(context.Background()))
}

func TestMarshalPlanHandlerRequestsSchedulingSnapshotOnlyWhenNeeded(t *testing.T) {
	recorder := new(schedule.TraceRecorder)
	attempt := recorder.StartAttempt()
	recorder.RecordQuery(attempt, schedule.QueryDecision{
		ExecKind:        schedule.QueryExecTP,
		CurrentCN:       schedule.Worker{ID: "local"},
		Workers:         schedule.Workers{{ID: "local"}},
		Reason:          schedule.ReasonLocalExecType,
		CurrentCNPolicy: schedule.CurrentCNAllowed,
		Satisfied:       true,
	})
	logicPlan := &plan0.Plan{
		Plan: &plan0.Plan_Query{Query: &plan0.Query{
			Nodes: []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_VALUE_SCAN}},
			Steps: []int32{0},
		}},
	}

	shortStmt := &motrace.StatementInfo{RequestAt: time.Now()}
	shortHandler := NewMarshalPlanHandler(
		context.Background(), shortStmt, logicPlan, nil,
		WithWaitActiveCost(time.Hour),
		withSchedulingTraceRecorder(recorder),
	)
	defer shortHandler.Free()
	require.Nil(t, shortHandler.schedulingTrace)
	require.False(t, shortHandler.persistSchedulingTrace)
	require.Equal(t, sqlQueryIgnoreExecPlan, shortHandler.Marshal(context.Background()))

	longStmt := &motrace.StatementInfo{RequestAt: time.Now().Add(-motrace.GetLongQueryTime() - time.Second)}
	longHandler := NewMarshalPlanHandler(
		context.Background(), longStmt, logicPlan, nil,
		withSchedulingTraceRecorder(recorder),
	)
	defer longHandler.Free()
	require.NotNil(t, longHandler.schedulingTrace)
	require.False(t, longHandler.persistSchedulingTrace)
	require.Equal(t, schedule.QueryExecTP.String(), longHandler.schedulingTrace.Attempts[0].Query.ExecKind)
}

func TestMarshalPlanHandlerRequestsStandaloneTraceWithoutQueryPlan(t *testing.T) {
	recorder := new(schedule.TraceRecorder)
	attempt := recorder.StartAttempt()
	recorder.RecordFailure(attempt, "candidate-discovery", schedule.Worker{})
	stmt := &motrace.StatementInfo{RequestAt: time.Now()}

	h := NewMarshalPlanHandler(
		context.Background(), stmt, nil, nil,
		withSchedulingTraceRecorder(recorder),
	)
	defer h.Free()
	require.True(t, h.persistSchedulingTrace)
	require.NotNil(t, h.schedulingTrace)
	var payload struct {
		Scheduling schedule.Trace `json:"scheduling"`
	}
	require.NoError(t, json.Unmarshal(h.Marshal(context.Background()), &payload))
	require.Equal(t, "candidate-discovery", payload.Scheduling.Attempts[0].Failures[0].Category)
}

func TestMarshalPlanHandlerIncludesLocalSchedulingTraceWithFullPlan(t *testing.T) {
	recorder := new(schedule.TraceRecorder)
	attempt := recorder.StartAttempt()
	recorder.RecordQuery(attempt, schedule.QueryDecision{
		ExecKind:  schedule.QueryExecTP,
		CurrentCN: schedule.Worker{ID: "local"},
		Workers:   schedule.Workers{{ID: "local"}},
		Reason:    schedule.ReasonLocalExecType,
		CandidateResolution: schedule.CandidateResolution{
			DiscoverySource: schedule.CandidateSourceNotRequired,
			PoolResolution:  schedule.PoolResolutionNotRequired,
		},
		CurrentCNPolicy: schedule.CurrentCNAllowed,
		Satisfied:       true,
	})
	stmt := &motrace.StatementInfo{
		Statement: []byte("select 1"),
		RequestAt: time.Now().Add(-motrace.GetLongQueryTime() - time.Second),
	}
	logicPlan := &plan0.Plan{
		Plan: &plan0.Plan_Query{
			Query: &plan0.Query{
				Nodes: []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_VALUE_SCAN}},
				Steps: []int32{0},
			},
		},
	}
	h := NewMarshalPlanHandler(
		context.Background(),
		stmt,
		logicPlan,
		nil,
		WithSchedulingTrace(recorder.Snapshot()),
	)
	defer h.Free()

	jsonBytes := h.Marshal(context.Background())
	var payload struct {
		Scheduling schedule.Trace `json:"scheduling"`
		Steps      []any          `json:"steps"`
	}
	require.NoError(t, json.Unmarshal(jsonBytes, &payload))
	require.Equal(t, 1, payload.Scheduling.AttemptCount)
	require.NotNil(t, payload.Steps)
}

func TestMarshalPlanHandlerPersistsFailureTraceWithoutQueryPlan(t *testing.T) {
	recorder := new(schedule.TraceRecorder)
	attempt := recorder.StartAttempt()
	recorder.RecordFailure(attempt, "candidate-discovery", schedule.Worker{})
	stmt := &motrace.StatementInfo{RequestAt: time.Now()}
	h := NewMarshalPlanHandler(
		context.Background(),
		stmt,
		nil,
		nil,
		WithSchedulingTrace(recorder.Snapshot()),
	)
	defer h.Free()

	jsonBytes := h.Marshal(context.Background())
	var payload struct {
		Scheduling schedule.Trace `json:"scheduling"`
	}
	require.NoError(t, json.Unmarshal(jsonBytes, &payload))
	require.Equal(t, "candidate-discovery", payload.Scheduling.Attempts[0].Failures[0].Category)
}

func buildSingleSql(opt plan.Optimizer, t *testing.T, sql string) (*plan.Plan, error) {
	stmts, err := mysql.Parse(opt.CurrentContext().GetContext(), sql, 1)
	if err != nil {
		t.Fatalf("%+v", err)
	}
	// this sql always return one stmt
	ctx := opt.CurrentContext()
	return plan.BuildPlan(ctx, stmts[0], false, nil)
}

func Test_getSqlType(t *testing.T) {
	t.Run("statement_boundaries", func(t *testing.T) {
		ses := newTestSession(t, gomock.NewController(t))
		defer ses.Close()
		for _, tc := range []struct {
			sql  string
			want []string
		}{
			{"select 1; /* save_result */ select 2", []string{constant.ExternSql, constant.CloudUserSql}},
			{"SELECT t.begin, t.rank FROM t; /* save_result */ SELECT 2", []string{constant.ExternSql, constant.CloudUserSql}},
			{"SELECT t.begin, t.rank FROM t; /* cloud_nonuser */ SELECT 2", []string{constant.ExternSql, constant.CloudNoUserSql}},
			{"SELECT t.`begin`, t.rank FROM t; /* save_result */ SELECT 2", []string{constant.ExternSql, constant.CloudUserSql}},
			{"SELECT t. /* first */ /* second */ begin, t.rank FROM t; /* save_result */ SELECT 2", []string{constant.ExternSql, constant.CloudUserSql}},
			{"SELECT t./*! begin */, t.rank FROM t; /* cloud_nonuser */ SELECT 2", []string{constant.ExternSql, constant.CloudNoUserSql}},
			{"/*! SELECT t.begin, t.rank FROM t; */ /* save_result */ SELECT 2", []string{constant.ExternSql, constant.CloudUserSql}},
			{"/*\tcloud_user\n*/ select 1; /*\nsave_result\t*/ select 2; /*\tcloud_nonuser\n*/ select 3", []string{constant.CloudUserSql, constant.CloudUserSql, constant.CloudNoUserSql}},
			{"/* SAVE_RESULT */ select 'cloud_nonuser'; /* ordinary */ select 2", []string{constant.ExternSql, constant.ExternSql}},
			{"/* benign */; select 1; ; select 2", []string{constant.ExternSql, constant.ExternSql}},
			{"/* benign */ /* save_result */ select 1; /* cloud_nonuser */ select 2", []string{constant.CloudUserSql, constant.CloudNoUserSql}},
			{"select '/* save_result */', `cloud_nonuser`; select 2 /* cloud_user */", []string{constant.ExternSql, constant.CloudUserSql}},
			{"-- /* save_result */\nselect 1; select /* save_result */ 2", []string{constant.ExternSql, constant.CloudUserSql}},
			{"/* cloud_nonuser */ /* save_result */ select 1; /* save_result */ /* cloud_nonuser */ select 2", []string{constant.CloudNoUserSql, constant.CloudNoUserSql}},
			{"/* save_result */; ; select 1; /* cloud_user */", []string{constant.ExternSql}},
			{"/* select 1 */; select 1; /* save_result */ select 1", []string{constant.ExternSql, constant.CloudUserSql}},
			{"/* save_result */;", []string{constant.ExternSql}},
			{"begin select 1; /* save_result */ select 2; end; select 3", []string{constant.CloudUserSql, constant.ExternSql}},
			{"/*+ save_result */ select 1; /* SAVE_RESULT */ select 2", []string{constant.ExternSql, constant.ExternSql}},
			{"/*! select 1; select 'x/* save_result */' */; /* save_result */ select 3", []string{constant.ExternSql, constant.ExternSql, constant.CloudUserSql}},
			{"/*! select 1; /* save_result */ select 2 */", []string{constant.ExternSql, constant.CloudUserSql}},
			{"/* cloud_nonuser */ /*! select 1; select 2 */", []string{constant.CloudNoUserSql, constant.ExternSql}},
			{"prepare s from '/* cloud_nonuser */ select 1'; select 2", []string{constant.ExternSql, constant.ExternSql}},
			{wrapNativePrepareSQL("s", "/* cloud_nonuser */ select 1"), []string{constant.CloudNoUserSql}},
		} {
			t.Run(tc.sql, func(t *testing.T) {
				fragments, sources, _, err := schedulingSQLByStatementWithSQLMode(context.Background(), tc.sql, "", false, nil)
				require.NoError(t, err)
				require.Len(t, fragments, len(tc.want))
				require.Equal(t, tc.want, sources)
			})
		}
		const specialUser = "source-classification-special-user"
		SetSpecialUser(specialUser, nil)
		t.Cleanup(func() {
			specialUsers.Lock()
			delete(specialUsers.users, specialUser)
			specialUsers.Unlock()
		})
		for _, tc := range []struct {
			name     string
			tenant   *TenantInfo
			internal bool
			sql      string
		}{
			{name: "internal input", tenant: &TenantInfo{User: "dump"}, internal: true},
			{name: "absent tenant"},
			{name: "internal account", tenant: &TenantInfo{Tenant: "sys", User: "internal"}},
			{name: "special user", tenant: &TenantInfo{Tenant: "sys", TenantID: sysAccountID, UserID: ^uint32(0), User: specialUser}},
			{name: "field list", tenant: &TenantInfo{User: "dump"}, sql: cmdFieldListSql},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ses.SetTenantInfo(tc.tenant)
				input := &UserInput{sql: tc.sql, isInternalInput: tc.internal}
				require.True(t, input.isInternalSQLSource(ses))
				_, sources, _, err := schedulingSQLByStatementWithSQLMode(context.Background(), "/* save_result */ select 1; /* cloud_nonuser */ select 2", "", input.isInternalSQLSource(ses), nil)
				require.NoError(t, err)
				require.Equal(t, []string{constant.InternalSql, constant.InternalSql}, sources)
				input.genSqlSourceType(ses)
				require.Equal(t, []string{constant.InternalSql}, input.sqlSourceType)
				input.setSqlSourceTypes(ses, []string{constant.CloudUserSql, constant.ExternSql})
				require.Equal(t, []string{constant.InternalSql, constant.InternalSql}, input.sqlSourceType)
			})
		}
	})
	t.Run("qualified statement source markers", func(t *testing.T) {
		for _, tc := range []struct {
			sql, mode string
			want      string
		}{
			{"SELECT t.begin, t.rank FROM t /* save_result */", "", constant.CloudUserSql},
			{"SELECT t.begin, t.rank FROM t /* cloud_nonuser */", "", constant.CloudNoUserSql},
			{"SELECT t. /* first */ -- second\n begin, t.rank FROM t /* save_result */", "", constant.CloudUserSql},
			{"SELECT t.begin, '/* save_result */' FROM t", "", constant.ExternSql},
			{`SELECT t.begin, 'x\' FROM t /* save_result */`, "NO_BACKSLASH_ESCAPES", constant.CloudUserSql},
			{`SELECT t."begin", t.rank FROM t /* save_result */`, "ANSI_QUOTES", constant.CloudUserSql},
			{"SELECT t.begin, 'unterminated /* save_result */", "", constant.ExternSql},
			{"SELECT t.😀 FROM t /* save_result */", "", constant.ExternSql},
		} {
			t.Run(tc.sql+tc.mode, func(t *testing.T) {
				require.Equal(t, tc.want, statementSQLSource(tc.sql, tc.mode))
			})
		}
	})
	t.Run("fragment validation survives fast paths", func(t *testing.T) {
		for _, internal := range []bool{false, true} {
			_, err := sqlSourcesByFragment(context.Background(), "select 1", "", []mysql.SQLFragment{{SQL: "select 2", Start: 0, End: len("select 1")}}, internal)
			require.ErrorContains(t, err, "SQL fragment is not in its input")
			for _, span := range []mysql.SQLFragment{{Start: -1}, {Start: 2, End: 1}, {End: 99}} {
				_, err := sqlSourcesByFragment(context.Background(), "select 1", "", []mysql.SQLFragment{span}, internal)
				require.ErrorContains(t, err, "SQL fragment is not in its input")
			}
			_, sources, _, err := schedulingSQLByStatementWithSQLMode(context.Background(), "/* benign */;", "", internal, nil)
			require.NoError(t, err)
			want := constant.ExternSql
			if internal {
				want = constant.InternalSql
			}
			require.Equal(t, []string{want}, sources)
		}
	})
	convey.Convey("call genSqlSourceType func", t, func() {
		sql := "use db"
		ses := newTestSession(t, gomock.NewController(t))
		defer ses.Close()
		ses.SetTenantInfo(nil)
		ui := &UserInput{sql: sql}
		ui.genSqlSourceType(ses)
		convey.So(ui.getSqlSourceTypes()[0], convey.ShouldEqual, constant.InternalSql)

		user := "special_user"
		tenant := &TenantInfo{
			Tenant: "sys", TenantID: sysAccountID, UserID: ^uint32(0), User: user,
		}
		ses.SetTenantInfo(tenant)
		SetSpecialUser(user, nil)
		ui = &UserInput{sql: sql}
		ui.genSqlSourceType(ses)
		convey.So(ui.getSqlSourceTypes()[0], convey.ShouldEqual, constant.InternalSql)

		tenant.User = "dump"
		ui = &UserInput{sql: sql}
		ui.genSqlSourceType(ses)
		convey.So(ui.getSqlSourceTypes()[0], convey.ShouldEqual, constant.ExternSql)

		sql = "/* cloud_user */ use db"
		ui = &UserInput{sql: sql}
		ui.genSqlSourceType(ses)
		convey.So(ui.getSqlSourceTypes()[0], convey.ShouldEqual, constant.CloudUserSql)

		sql = "/* cloud_nonuser */ use db"
		ui = &UserInput{sql: sql}
		ui.genSqlSourceType(ses)
		convey.So(ui.getSqlSourceTypes()[0], convey.ShouldEqual, constant.CloudNoUserSql)

		sql = "/* json */ use db"
		ui = &UserInput{sql: sql}
		ui.genSqlSourceType(ses)
		convey.So(ui.getSqlSourceTypes()[0], convey.ShouldEqual, constant.ExternSql)
	})
}

func TestProcessLoadLocal(t *testing.T) {
	convey.Convey("call processLoadLocal func", t, func() {
		param := &tree.ExternParam{
			ExParamConst: tree.ExParamConst{
				Filepath: "test.csv",
			},
		}
		proc := testutil.NewProc(t)
		var writer *io.PipeWriter
		proc.Base.LoadLocalReader, writer = io.Pipe()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		tConn := &testConn{}
		pkts := []*Packet{{Length: 5, Payload: []byte("hello"), SequenceID: 1},
			{Length: 5, Payload: []byte("world"), SequenceID: 2},
			{Length: 0, Payload: []byte(""), SequenceID: 3}}
		writeExceptResult(tConn, pkts)
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		ioses, err := NewIOSessionWithOptions(tConn, pu, "", WithIOSessionAllocator(NewLeakCheckAllocator()))
		convey.So(err, convey.ShouldBeNil)
		proto := &testMysqlWriter{
			ioses: ioses,
		}

		ses := &Session{
			feSessionImpl: feSessionImpl{
				respr: NewMysqlResp(proto),
			},
		}
		buffer := make([]byte, 4096)
		go func(buf []byte) {
			tmp := buf
			for {
				n, err := proc.Base.LoadLocalReader.Read(tmp)
				if err != nil {
					break
				}
				tmp = tmp[n:]
			}
		}(buffer)
		ec := newTestExecCtx(context.Background(), ctrl)
		err = processLoadLocal(ec.reqCtx, ses, ec, param, writer)
		convey.So(err, convey.ShouldBeNil)
		convey.So(buffer[:10], convey.ShouldResemble, []byte("helloworld"))
		convey.So(buffer[10:], convey.ShouldResemble, make([]byte, 4096-10))
	})
}

type trackedLoadLocalMysqlWriter struct {
	*testMysqlWriter
	started        chan struct{}
	cleanupEntered chan struct{}
	releaseCleanup chan struct{}
	completed      atomic.Bool
}

func (w *trackedLoadLocalMysqlWriter) WriteLocalInfileRequest(filename string) error {
	select {
	case w.started <- struct{}{}:
	default:
	}
	return w.testMysqlWriter.WriteLocalInfileRequest(filename)
}

func (w *trackedLoadLocalMysqlWriter) FreeLoadLocal() {
	if w.cleanupEntered != nil {
		select {
		case w.cleanupEntered <- struct{}{}:
		default:
		}
		<-w.releaseCleanup
	}
	w.testMysqlWriter.FreeLoadLocal()
	w.completed.Store(true)
}

func TestExecuteStatusStmtOwnsLoadLocalPipeForAcceptedExecution(t *testing.T) {
	for _, test := range []struct {
		name        string
		runnerErr   error
		runnerPanic any
		payload     []byte
	}{
		{name: "success", payload: []byte("helloworld")},
		{name: "runner failure", runnerErr: moerr.NewInternalErrorNoCtx("runner failed")},
		{name: "runner panic", runnerPanic: "runner panicked"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			reqCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			proc := testutil.NewProc(t)
			tConn := &testConn{}
			packets := []*Packet{
				{Length: 5, Payload: []byte("hello"), SequenceID: 1},
				{Length: 5, Payload: []byte("world"), SequenceID: 2},
				{Length: 0, Payload: nil, SequenceID: 3},
			}
			writeExceptResult(tConn, packets)
			sv, err := getSystemVariables("test/system_vars_config.toml")
			require.NoError(t, err)
			pu := config.NewParameterUnit(sv, nil, nil, nil)
			pu.SV.SkipCheckUser = true
			setPu("", pu)
			setSessionAlloc("", NewLeakCheckAllocator())
			ioses, err := NewIOSessionWithOptions(tConn, pu, "", WithIOSessionAllocator(NewLeakCheckAllocator()))
			require.NoError(t, err)
			mysqlWriter := &trackedLoadLocalMysqlWriter{
				testMysqlWriter: &testMysqlWriter{ioses: ioses},
				started:         make(chan struct{}, 1),
			}
			if test.runnerPanic != nil {
				mysqlWriter.cleanupEntered = make(chan struct{}, 1)
				mysqlWriter.releaseCleanup = make(chan struct{})
			}
			ses := &Session{feSessionImpl: feSessionImpl{
				respr: NewMysqlResp(mysqlWriter),
			}}

			var payload []byte
			runner := mock_frontend.NewMockComputationRunner(ctrl)
			runner.EXPECT().Run(uint64(0)).DoAndReturn(func(uint64) (*util.RunResult, error) {
				select {
				case <-mysqlWriter.started:
				case <-reqCtx.Done():
					return nil, reqCtx.Err()
				}
				reader := proc.GetLoadLocalReader()
				require.NotNil(t, reader)
				if test.runnerPanic != nil {
					panic(test.runnerPanic)
				}
				if test.runnerErr != nil {
					return nil, test.runnerErr
				}
				payload, err = io.ReadAll(reader)
				return &util.RunResult{}, err
			})
			execCtx := newTestExecCtx(reqCtx, ctrl)
			execCtx.proc = proc
			execCtx.runner = runner
			execCtx.stmt = &tree.Load{
				Local: true,
				Param: &tree.ExternParam{ExParamConst: tree.ExParamConst{Filepath: "test.csv"}},
			}

			if test.runnerPanic != nil {
				panicResult := make(chan any, 1)
				go func() {
					defer func() {
						panicResult <- recover()
					}()
					_ = executeStatusStmt(ses, execCtx)
				}()
				select {
				case <-mysqlWriter.cleanupEntered:
				case <-time.After(5 * time.Second):
					cancel()
					close(mysqlWriter.releaseCleanup)
					t.Fatal("upload owner did not reach cleanup")
				}
				var panicValue any
				returnedBeforeCleanup := false
				select {
				case panicValue = <-panicResult:
					returnedBeforeCleanup = true
				case <-time.After(100 * time.Millisecond):
				}
				close(mysqlWriter.releaseCleanup)
				if !returnedBeforeCleanup {
					select {
					case panicValue = <-panicResult:
					case <-time.After(5 * time.Second):
						cancel()
						t.Fatal("statement did not return after upload cleanup")
					}
				}
				require.False(t, returnedBeforeCleanup,
					"statement returned while upload owner was still cleaning up")
				require.Equal(t, test.runnerPanic, panicValue)
			} else {
				err = executeStatusStmt(ses, execCtx)
				require.ErrorIs(t, err, test.runnerErr)
			}
			require.Equal(t, test.payload, payload)
			require.True(t, mysqlWriter.completed.Load(), "upload owner must terminate before statement return")
			require.Nil(t, proc.GetLoadLocalReader())
			require.Nil(t, execCtx.loadLocalWriter)
		})
	}
}

func TestProcessLoadLocalCheckLockTableBindsErrorBeforeRead(t *testing.T) {
	convey.Convey("processLoadLocal returns lock table bind check error before first read", t, func() {
		param := &tree.ExternParam{
			ExParamConst: tree.ExParamConst{
				Filepath: "test.csv",
			},
		}
		proc := testutil.NewProc(t)
		var writer *io.PipeWriter
		proc.Base.LoadLocalReader, writer = io.Pipe()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		tConn := &testConn{}
		writeExceptResult(tConn, []*Packet{{Length: 5, Payload: []byte("hello"), SequenceID: 1}})
		sv, err := getSystemVariables("test/system_vars_config.toml")
		convey.So(err, convey.ShouldBeNil)
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		ioses, err := NewIOSessionWithOptions(tConn, pu, "", WithIOSessionAllocator(NewLeakCheckAllocator()))
		convey.So(err, convey.ShouldBeNil)
		ses := &Session{
			feSessionImpl: feSessionImpl{
				respr: NewMysqlResp(&testMysqlWriter{ioses: ioses}),
			},
		}
		ctx := context.Background()
		ec := newTestExecCtx(ctx, ctrl)
		op := newTestTxnOp()
		expected := moerr.NewLockTableBindChangedNoCtx()
		op.checkLockTableBinds = func(context.Context) error {
			return expected
		}
		proc.Base.TxnOperator = op
		proc.Ctx = ctx
		ec.proc = proc

		err = processLoadLocal(ec.reqCtx, ses, ec, param, writer)
		convey.So(err, convey.ShouldEqual, expected)
		convey.So(op.checkLockTableChecks, convey.ShouldEqual, 1)
	})
}

func TestProcessLoadLocalCheckLockTableBindsErrorInLoop(t *testing.T) {
	convey.Convey("processLoadLocal returns lock table bind check error after one packet", t, func() {
		param := &tree.ExternParam{
			ExParamConst: tree.ExParamConst{
				Filepath: "test.csv",
			},
		}
		proc := testutil.NewProc(t)
		var writer *io.PipeWriter
		proc.Base.LoadLocalReader, writer = io.Pipe()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		tConn := &testConn{}
		pkts := []*Packet{{Length: 5, Payload: []byte("hello"), SequenceID: 1},
			{Length: 5, Payload: []byte("world"), SequenceID: 2},
			{Length: 0, Payload: []byte(""), SequenceID: 3}}
		writeExceptResult(tConn, pkts)
		sv, err := getSystemVariables("test/system_vars_config.toml")
		convey.So(err, convey.ShouldBeNil)
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		ioses, err := NewIOSessionWithOptions(tConn, pu, "", WithIOSessionAllocator(NewLeakCheckAllocator()))
		convey.So(err, convey.ShouldBeNil)
		ses := &Session{
			feSessionImpl: feSessionImpl{
				respr: NewMysqlResp(&testMysqlWriter{ioses: ioses}),
			},
		}
		buffer := make([]byte, 4096)
		go func(buf []byte) {
			tmp := buf
			for {
				n, err := proc.Base.LoadLocalReader.Read(tmp)
				if err != nil {
					break
				}
				tmp = tmp[n:]
			}
		}(buffer)
		ctx := context.Background()
		ec := newTestExecCtx(ctx, ctrl)
		op := newTestTxnOp()
		expected := moerr.NewLockTableBindChangedNoCtx()
		op.checkLockTableBinds = func(context.Context) error {
			if op.checkLockTableChecks == 2 {
				return expected
			}
			return nil
		}
		proc.Base.TxnOperator = op
		proc.Ctx = ctx
		ec.proc = proc

		err = processLoadLocal(ec.reqCtx, ses, ec, param, writer)
		convey.So(err, convey.ShouldEqual, expected)
		convey.So(op.checkLockTableChecks, convey.ShouldEqual, 2)
		convey.So(buffer[:5], convey.ShouldResemble, []byte("hello"))
	})
}

// networkTimeoutError implements net.Error interface for testing network timeout
type networkTimeoutError struct {
	msg string
}

func (e *networkTimeoutError) Error() string   { return e.msg }
func (e *networkTimeoutError) Timeout() bool   { return true }
func (e *networkTimeoutError) Temporary() bool { return true }

// timeoutTestConn is a test connection that returns timeout error on read
type timeoutTestConn struct {
	testConn
	returnTimeout bool
}

func (tc *timeoutTestConn) Read(b []byte) (n int, err error) {
	if tc.returnTimeout {
		return 0, &networkTimeoutError{msg: "read timeout"}
	}
	return tc.testConn.Read(b)
}

func TestProcessLoadLocal_NetworkTimeout(t *testing.T) {
	convey.Convey("processLoadLocal handles network timeout", t, func() {
		param := &tree.ExternParam{
			ExParamConst: tree.ExParamConst{
				Filepath: "test.csv",
			},
		}
		proc := testutil.NewProc(t)
		var writer *io.PipeWriter
		proc.Base.LoadLocalReader, writer = io.Pipe()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		// Create a timeout connection that will return timeout error
		tConn := &timeoutTestConn{returnTimeout: true}

		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSessionWithOptions(tConn, pu, "", WithIOSessionAllocator(NewLeakCheckAllocator()))
		convey.So(err, convey.ShouldBeNil)
		proto := &testMysqlWriter{
			ioses: ioses,
		}

		ses := &Session{
			feSessionImpl: feSessionImpl{
				respr: NewMysqlResp(proto),
			},
		}

		// Read in background to avoid pipe block
		go func() {
			buf := make([]byte, 4096)
			for {
				_, err := proc.Base.LoadLocalReader.Read(buf)
				if err != nil {
					break
				}
			}
		}()

		ec := newTestExecCtx(context.Background(), ctrl)
		err = processLoadLocal(ec.reqCtx, ses, ec, param, writer)

		// Should return error containing "network read timeout"
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "network read timeout")
	})
}

func Test_StatementClassify(t *testing.T) {
	type arg struct {
		stmt tree.Statement
		want bool
	}

	args := []arg{
		{&tree.EmptyStmt{}, true},
		{&tree.ShowCreateTable{}, true},
		{&tree.ShowCreateView{}, true},
		{&tree.ShowCreateDatabase{}, true},
		{&tree.ShowColumns{}, true},
		{&tree.ShowDatabases{}, true},
		{&tree.ShowTarget{}, true},
		{&tree.ShowTableStatus{}, true},
		{&tree.ShowGrants{}, true},
		{&tree.ShowTables{}, true},
		{&tree.ShowProcessList{}, true},
		{&tree.ShowErrors{}, true},
		{&tree.ShowWarnings{}, true},
		{&tree.ShowCollation{}, true},
		{&tree.ShowVariables{}, true},
		{&tree.ShowStatus{}, true},
		{&tree.ShowIndex{}, true},
		{&tree.ShowFunctionOrProcedureStatus{}, true},
		{&tree.ShowNodeList{}, true},
		{&tree.ShowLocks{}, true},
		{&tree.ShowTableNumber{}, true},
		{&tree.ShowColumnNumber{}, true},
		{&tree.ShowTableValues{}, true},
		{&tree.ShowAccounts{}, true},
		{&tree.ShowAccountUpgrade{}, true},
		{&tree.ShowPublications{}, true},
		{&tree.ShowCreatePublications{}, true},
		{&tree.ShowBackendServers{}, true},
		{&tree.ExplainPhyPlan{}, true},
		{&tree.AnalyzeStmt{}, true},
		{&tree.CheckTableStmt{}, true},
		{&tree.ShowProfileStmt{}, true},
		{&tree.CreateExtension{}, true},
		{&tree.LoadExtension{}, true},
	}
	ses := &Session{
		feSessionImpl: feSessionImpl{},
	}
	for _, a := range args {
		ret, err := statementCanBeExecutedInUncommittedTransaction(context.TODO(), ses, a.stmt)
		assert.Nil(t, err)
		assert.Equal(t, a.want, ret, "%T", a.stmt)
	}
}

func TestDataBranchDiffAndMergeAllowExplicitTransaction(t *testing.T) {
	ses := &Session{
		feSessionImpl: feSessionImpl{
			txnHandler: &TxnHandler{optionBits: OPTION_BEGIN},
		},
	}

	for _, stmt := range []tree.Statement{
		&tree.DataBranchDiff{},
		&tree.DataBranchMerge{},
	} {
		allowed, err := statementCanBeExecutedInUncommittedTransaction(context.Background(), ses, stmt)
		require.NoError(t, err)
		require.True(t, allowed)
	}
}

func TestMysqlCmdExecutor_HandleShowBackendServers(t *testing.T) {
	sid := ""
	runtime.RunTest(
		sid,
		func(rt runtime.Runtime) {
			ctx := context.TODO()
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			eng.EXPECT().Database(ctx, gomock.Any(), nil).Return(nil, nil).AnyTimes()
			txnClient := mock_frontend.NewMockTxnClient(ctrl)

			sv, err := getSystemVariables("test/system_vars_config.toml")
			if err != nil {
				t.Error(err)
			}
			pu := config.NewParameterUnit(sv, eng, txnClient, nil)
			pu.SV.SkipCheckUser = true
			setPu("", pu)
			ioses, err := NewIOSession(&testConn{}, pu, "")
			if err != nil {
				t.Error(err)
			}
			proto := NewMysqlClientProtocol(sid, 0, ioses, 1024, pu.SV)

			ses := NewSession(ctx, sid, proto, nil)
			proto.SetSession(ses)
			//ses.proto = proto

			convey.Convey("no labels", t, func() {
				ses.mrs = &MysqlResultSet{}
				cluster := clusterservice.NewMOCluster(
					sid,
					nil,
					0,
					clusterservice.WithDisableRefresh(),
					clusterservice.WithServices(
						[]metadata.CNService{
							{
								ServiceID:  "s1",
								SQLAddress: "addr1",
								WorkState:  metadata.WorkState_Working,
							},
							{
								ServiceID:  "s2",
								SQLAddress: "addr2",
								WorkState:  metadata.WorkState_Working,
							},
						},
						nil,
					),
				)
				runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.ClusterService, cluster)
				defer cluster.Close()
				ses.SetTenantInfo(&TenantInfo{Tenant: "t1"})
				proto.connectAttrs = map[string]string{}
				ec := newTestExecCtx(ctx, ctrl)

				err = handleShowBackendServers(ses, ec)
				require.NoError(t, err)
				rs := ses.GetMysqlResultSet()
				require.Equal(t, uint64(4), rs.GetColumnCount())
				require.Equal(t, uint64(2), rs.GetRowCount())
			})

			convey.Convey("filter label", t, func() {
				ses.mrs = &MysqlResultSet{}
				cluster := clusterservice.NewMOCluster(
					sid,
					nil,
					0,
					clusterservice.WithDisableRefresh(),
					clusterservice.WithServices(
						[]metadata.CNService{
							{
								ServiceID:  "s1",
								SQLAddress: "addr1",
								Labels: map[string]metadata.LabelList{
									"account": {Labels: []string{"t1"}},
								},
								WorkState: metadata.WorkState_Working,
							},
							{
								ServiceID:  "s2",
								SQLAddress: "addr2",
								Labels: map[string]metadata.LabelList{
									"account": {Labels: []string{"t2"}},
								},
								WorkState: metadata.WorkState_Working,
							},
							{
								ServiceID:  "s3",
								SQLAddress: "addr3",
								WorkState:  metadata.WorkState_Working,
							},
						},
						nil,
					),
				)
				runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.ClusterService, cluster)
				ses.SetTenantInfo(&TenantInfo{Tenant: "t1"})
				proto.connectAttrs = map[string]string{}
				ec := newTestExecCtx(ctx, ctrl)

				err = handleShowBackendServers(ses, ec)
				require.NoError(t, err)
				rs := ses.GetMysqlResultSet()
				require.Equal(t, uint64(4), rs.GetColumnCount())
				require.Equal(t, uint64(1), rs.GetRowCount())

				row, err := rs.GetRow(ctx, 0)
				require.NoError(t, err)
				require.Equal(t, "s1", row[0])
				require.Equal(t, "addr1", row[1])
			})

			convey.Convey("filter label sys account", t, func() {
				ses.mrs = &MysqlResultSet{}
				cluster := clusterservice.NewMOCluster(
					sid,
					nil,
					0,
					clusterservice.WithDisableRefresh(),
					clusterservice.WithServices(
						[]metadata.CNService{
							{
								ServiceID:  "s1",
								SQLAddress: "addr1",
								Labels: map[string]metadata.LabelList{
									"account": {Labels: []string{"t1"}},
								},
								WorkState: metadata.WorkState_Working,
							},
							{
								ServiceID:  "s2",
								SQLAddress: "addr2",
								Labels: map[string]metadata.LabelList{
									"account": {Labels: []string{"t2"}},
								},
								WorkState: metadata.WorkState_Working,
							},
							{
								ServiceID:  "s3",
								SQLAddress: "addr3",
								WorkState:  metadata.WorkState_Working,
							},
						},
						nil,
					),
				)
				runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.ClusterService, cluster)
				ses.SetTenantInfo(&TenantInfo{Tenant: "sys", User: "dump"})
				proto.connectAttrs = map[string]string{}
				ec := newTestExecCtx(ctx, ctrl)

				err = handleShowBackendServers(ses, ec)
				require.NoError(t, err)
				rs := ses.GetMysqlResultSet()
				require.Equal(t, uint64(4), rs.GetColumnCount())
				require.Equal(t, uint64(3), rs.GetRowCount())
			})
		},
	)

}

func enableParseErrorTracer(t *testing.T) {
	t.Helper()
	provider := motrace.GetTracerProvider()
	wasEnabled := provider.IsEnable()
	t.Cleanup(func() { provider.SetEnable(wasEnabled) })
	provider.SetEnable(true)
}

func Test_RecordParseErrorStatement(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	for _, tc := range []struct {
		sql  string
		want []string
	}{
		{"/* save_result */ select 1; select from", []string{constant.CloudUserSql, constant.ExternSql}},
		{"SELECT t.begin, t.rank FROM t; /* save_result */ SELECT FROM", []string{constant.ExternSql, constant.CloudUserSql}},
		{"SELECT t. /* first */ begin, t.rank FROM t; /* cloud_nonuser */ SELECT FROM", []string{constant.ExternSql, constant.CloudNoUserSql}},
		{"SELECT t.begin, 'unterminated; /* save_result */ SELECT 2", []string{constant.ExternSql}},
		{"select 1; /* cloud_nonuser */ select '", []string{constant.ExternSql, constant.CloudNoUserSql}},
		{"select '\\'; /* cloud_nonuser */ select 1", []string{constant.ExternSql}},
	} {
		input := &UserInput{sql: tc.sql}
		records, sources := input.parseErrorRecords(ses)
		require.Len(t, records, len(tc.want))
		require.Equal(t, tc.want, sources)
		require.Nil(t, input.sqlSourceType)
	}

	proc := &process.Process{
		Base: &process.BaseProcess{},
		Ctx:  context.TODO(),
	}

	enableParseErrorTracer(t)
	_, err := RecordParseErrorStatement(context.TODO(), ses, proc, time.Now(), nil, nil, moerr.NewInternalErrorNoCtx("test"))
	assert.Nil(t, err)

	_, err = RecordParseErrorStatement(context.TODO(), ses, proc, time.Now(), []string{"abc", "def"}, []string{constant.ExternSql, constant.ExternSql}, moerr.NewInternalErrorNoCtx("test"))
	assert.Nil(t, err)
	assert.Nil(t, ses.GetStmtInfo())
	_, err = RecordParseErrorStatement(context.TODO(), ses, proc, time.Now(), []string{"abc", "def"}, []string{constant.CloudNoUserSql}, moerr.NewInternalErrorNoCtx("test"))
	require.NoError(t, err)
	require.Equal(t, constant.ExternSql, ses.GetSqlSourceType(), "missing source must not inherit the preceding record")

	ses.beginResponseAccounting()
	_, err = RecordParseErrorStatement(context.TODO(), ses, proc, time.Now(), []string{"abc"}, []string{constant.ExternSql}, moerr.NewInternalErrorNoCtx("test"))
	assert.Nil(t, err)
	assert.NotNil(t, ses.GetStmtInfo())
	ses.finishResponseAccounting(context.TODO(), moerr.NewInternalErrorNoCtx("test"), true)
	assert.Nil(t, ses.GetStmtInfo())

}

func TestRecordParseErrorStatementRestoresTracer(t *testing.T) {
	provider := motrace.GetTracerProvider()
	wasEnabled := provider.IsEnable()
	t.Cleanup(func() { provider.SetEnable(wasEnabled) })
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("initial=%t", enabled), func(t *testing.T) {
			provider.SetEnable(enabled)
			require.True(t, t.Run("enable tracer", func(t *testing.T) {
				enableParseErrorTracer(t)
				require.Same(t, provider, motrace.GetTracerProvider())
				require.True(t, provider.IsEnable())
			}))
			require.Same(t, provider, motrace.GetTracerProvider())
			require.Equal(t, enabled, provider.IsEnable())
		})
	}
}

func Test_getExplainOption(t *testing.T) {
	ctx := context.TODO()
	var option *explain.ExplainOptions
	var err error

	// verbose
	option, err = getExplainOption(ctx, []tree.OptionElem{{Name: "verbose", Value: "true"}})
	require.Nil(t, err)
	require.Equal(t, option.Verbose, true)

	option, err = getExplainOption(ctx, []tree.OptionElem{{Name: "verbose", Value: "NULL"}})
	require.Nil(t, err)
	require.Equal(t, option.Verbose, true)

	option, err = getExplainOption(ctx, []tree.OptionElem{{Name: "verbose", Value: "false"}})
	require.Nil(t, err)
	require.Equal(t, option.Verbose, false)

	_, err = getExplainOption(ctx, []tree.OptionElem{{Name: "verbose", Value: "???"}})
	require.NotNil(t, err)

	// analyze
	option, err = getExplainOption(ctx, []tree.OptionElem{{Name: "analyze", Value: "true"}})
	require.Nil(t, err)
	require.Equal(t, option.Analyze, true)

	option, err = getExplainOption(ctx, []tree.OptionElem{{Name: "analyze", Value: "NULL"}})
	require.Nil(t, err)
	require.Equal(t, option.Analyze, true)

	option, err = getExplainOption(ctx, []tree.OptionElem{{Name: "analyze", Value: "false"}})
	require.Nil(t, err)
	require.Equal(t, option.Analyze, false)

	_, err = getExplainOption(ctx, []tree.OptionElem{{Name: "analyze", Value: "???"}})
	require.NotNil(t, err)

	// format
	option, err = getExplainOption(ctx, []tree.OptionElem{{Name: "format", Value: "text"}})
	require.Nil(t, err)
	require.Equal(t, option.Format, explain.EXPLAIN_FORMAT_TEXT)

	option, err = getExplainOption(ctx, []tree.OptionElem{{Name: "format", Value: "json"}})
	require.Nil(t, err)
	require.Equal(t, option.Format, explain.EXPLAIN_FORMAT_JSON)

	_, err = getExplainOption(ctx, []tree.OptionElem{
		{Name: "format", Value: "json"},
		{Name: "analyze", Value: "true"},
	})
	require.NotNil(t, err)
	_, err = getExplainOption(ctx, []tree.OptionElem{
		{Name: "format", Value: "json"},
		{Name: "phyplan", Value: "true"},
	})
	require.NotNil(t, err)
	_, err = getExplainOption(ctx, []tree.OptionElem{
		{Name: "format", Value: "json"},
		{Name: "check", Value: `["Table Scan"]`},
	})
	require.NotNil(t, err)
	_, err = getExplainOption(ctx, []tree.OptionElem{
		{Name: "format", Value: "json"},
		{Name: "check", Value: `[]`},
	})
	require.NotNil(t, err)

	_, err = getExplainOption(ctx, []tree.OptionElem{
		{Name: "format", Value: "json"},
		{Name: "format", Value: "text"},
	})
	require.NotNil(t, err)

	_, err = getExplainOption(ctx, []tree.OptionElem{{Name: "format", Value: "dot"}})
	require.NotNil(t, err)

	_, err = getExplainOption(ctx, []tree.OptionElem{{Name: "format", Value: "???"}})
	require.NotNil(t, err)
	_, err = getExplainOption(ctx, []tree.OptionElem{{Name: "format", Value: "traditional"}})
	require.NotNil(t, err)

	// other
	_, err = getExplainOption(ctx, []tree.OptionElem{{Name: "???", Value: "???"}})
	require.NotNil(t, err)
}

func Test_ExecRequest(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("boot mce succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx, rsStubs := mockRecordStatement(ctx)
		defer rsStubs.Reset()

		srStub := gostub.Stub(&parsers.HandleSqlForRecord, func(sql string) []string {
			return make([]string, 7)
		})
		defer srStub.Reset()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		eng.EXPECT().Database(ctx, gomock.Any(), txnOperator).Return(nil, nil).AnyTimes()

		txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()

		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

		use_t := mock_frontend.NewMockComputationWrapper(ctrl)
		use_t.EXPECT().GetUUID().Return(make([]byte, 16)).AnyTimes()
		stmts, err := parsers.Parse(ctx, dialect.MYSQL, "use T", 1)
		if err != nil {
			t.Error(err)
		}
		use_t.EXPECT().GetAst().Return(stmts[0]).AnyTimes()
		use_t.EXPECT().RecordExecPlan(ctx, nil).Return(nil).AnyTimes()
		use_t.EXPECT().Clear().AnyTimes()

		runner := mock_frontend.NewMockComputationRunner(ctrl)
		runner.EXPECT().Run(gomock.Any()).Return(nil, nil).AnyTimes()

		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, eng, txnClient, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.So(err, convey.ShouldBeNil)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)

		ses := NewSession(ctx, "", proto, nil)
		proto.SetSession(ses)
		ses.txnHandler = &TxnHandler{
			storage: &engine.EntireEngine{Engine: pu.StorageEngine},
		}

		ctx = context.WithValue(ctx, config.ParameterUnitKey, pu)

		// A mock autoincrcache manager.
		req := &Request{
			cmd:  COM_SET_OPTION,
			data: []byte("123"),
		}
		ec := newTestExecCtx(ctx, ctrl)

		_, err = ExecRequest(ses, ec, req)
		convey.So(err, convey.ShouldBeNil)

		req = &Request{
			cmd:  COM_SET_OPTION,
			data: []byte("1"),
		}
		_, err = ExecRequest(ses, ec, req)
		convey.So(err, convey.ShouldBeNil)
	})
}

// Benchmark_RecordStatement_IsTrue
// goos: darwin
// goarch: arm64
// pkg: github.com/matrixorigin/matrixone/pkg/frontend
// Benchmark_RecordStatement_IsTrue/SystemVariableBoolType_check_intVal
// Benchmark_RecordStatement_IsTrue/SystemVariableBoolType_check_intVal-10         	569427550	         2.130 ns/op
// Benchmark_RecordStatement_IsTrue/SystemVariableBoolType_check_boolVal
// Benchmark_RecordStatement_IsTrue/SystemVariableBoolType_check_boolVal-10        	579195536	         2.064 ns/op
// Benchmark_RecordStatement_IsTrue/atomic.Bool
// Benchmark_RecordStatement_IsTrue/atomic.Bool-10                                 	1000000000	         0.5303 ns/op
// Benchmark_RecordStatement_IsTrue/raw_bool
// Benchmark_RecordStatement_IsTrue/raw_bool-10                                    	1000000000	         0.3175 ns/op
// Benchmark_RecordStatement_IsTrue/check_time
// Benchmark_RecordStatement_IsTrue/check_time-10                                  	571145943	         2.049 ns/op
func Benchmark_RecordStatement_IsTrue(b *testing.B) {

	var intVal int64 = 0
	var boolVal = false
	var boolSync atomic.Bool
	var cnt = 0
	var boolVar = InitSystemVariableBoolType("_")

	b.Run("SystemVariableBoolType check intVal", func(b *testing.B) {
		cnt := 0
		for i := 0; i < b.N; i++ {
			if boolVar.IsTrue(intVal) {
				cnt++
			}
		}
	})

	b.Run("SystemVariableBoolType check boolVal", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if boolVar.IsTrue(boolVal) {
				cnt++
			}
		}
	})

	b.Run("atomic.Bool", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if boolSync.Load() {
				cnt++
			}
		}
	})

	b.Run("raw bool", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if boolVal {
				cnt++
			}
		}
	})

	endTime := time.Now().Add(time.Minute)
	now := time.Now()
	b.Run("check time", func(b *testing.B) {
		cnt := 0
		for i := 0; i < b.N; i++ {
			if now.After(endTime) {
				cnt++
			}
		}
	})
}

func TestExecRequestRewriteFailureMarksRowCountFailed(t *testing.T) {
	for _, cmd := range []CommandType{COM_QUERY, COM_STMT_PREPARE} {
		t.Run(cmd.String(), func(t *testing.T) {
			ctx := context.Background()
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			ses := newTestSession(t, ctrl)
			ses.txnHandler = &TxnHandler{}
			ses.rewriteEnabled.Store(true)
			ses.ruleCache = map[string]string{}
			setRowCount(ses, ses.GetProc(), 7)
			ses.appendErrorDiagnostic(1000, "stale diagnostic marker")

			ec := newTestExecCtx(ctx, ctrl)
			req := &Request{
				cmd:  cmd,
				data: []byte(`/*+ {"rewrites":{"db.t":123}} */ select * from db.t`),
			}
			resp, err := ExecRequest(ses, ec, req)
			require.NoError(t, err)
			require.NotNil(t, resp)
			assert.Equal(t, ErrorResponse, resp.category)
			assert.Equal(t, int64(-1), ses.GetLastAffectedRows())
			assert.Equal(t, int64(-1), ses.GetProc().GetAffectedRows())
			assert.Zero(t, ses.diagnosticsSnapshot().length())
		})
	}
}

func TestJSONTablePrepareWarningUsesClientDiagnostics(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ses.beginWarningDiagnostics()
	const sql = "select jt.n from json_table('[1]', '$[*]' columns(n int path '$' null on error null on empty)) jt"

	execCtx := &ExecCtx{reqCtx: context.Background(), input: &UserInput{}, ses: &backSession{}}
	_, stmt, _, err := parsePreparedStatement(execCtx, ses, sql)
	require.NoError(t, err)
	stmt.Free()
	require.Zero(t, ses.warningCount())

	execCtx.ses = ses
	_, stmt, _, err = parsePreparedStatement(execCtx, ses, sql)
	require.NoError(t, err)
	stmt.Free()
	require.Equal(t, uint16(1), ses.warningCount())
	require.Equal(t, []uint16{moerr.ER_WARN_DEPRECATED_SYNTAX}, ses.diagnosticsSnapshot().codes)
}

func TestExecRequestStmtPrepareAcceptsExplainAndSetVariable(t *testing.T) {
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
	require.True(t, ses.txnHandler.InActiveTxn())
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses

	const reversedJSONTable = "select jt.n from json_table('[1]', '$[*]' columns(n int path '$' null on error null on empty)) jt"
	resp, err := ExecRequest(ses, execCtx, &Request{cmd: COM_STMT_PREPARE, data: []byte(reversedJSONTable)})
	require.NoError(t, err)
	require.Nil(t, resp)
	require.Equal(t, uint16(1), ses.warningCount())
	require.Equal(t, []uint16{moerr.ER_WARN_DEPRECATED_SYNTAX}, ses.diagnosticsSnapshot().codes)

	resp, err = ExecRequest(ses, execCtx, &Request{
		cmd:  COM_STMT_PREPARE,
		data: []byte("explain analyze select 1"),
	})
	require.NoError(t, err)
	require.Nil(t, resp)
	require.Zero(t, ses.warningCount())
	stmtName := getPrepareStmtName(ses.GetLastStmtId())
	prepared, err := ses.GetPrepareStmt(ctx, stmtName)
	require.NoError(t, err)
	require.IsType(t, &tree.ExplainAnalyze{}, prepared.PrepareStmt)

	resp, err = ExecRequest(ses, execCtx, &Request{
		cmd:  COM_STMT_PREPARE,
		data: []byte("explain phyplan select 1"),
	})
	require.NoError(t, err)
	require.Nil(t, resp)
	stmtName = getPrepareStmtName(ses.GetLastStmtId())
	prepared, err = ses.GetPrepareStmt(ctx, stmtName)
	require.NoError(t, err)
	require.IsType(t, &tree.ExplainPhyPlan{}, prepared.PrepareStmt)

	resp, err = ExecRequest(ses, execCtx, &Request{
		cmd:  COM_STMT_PREPARE,
		data: []byte("set @binary_value = ?"),
	})
	require.NoError(t, err)
	require.Nil(t, resp)

	stmtName = getPrepareStmtName(ses.GetLastStmtId())
	prepared, err = ses.GetPrepareStmt(ctx, stmtName)
	require.NoError(t, err)
	require.IsType(t, &tree.SetVar{}, prepared.PrepareStmt)
	require.Len(t, prepared.PreparePlan.GetDcl().GetPrepare().GetParamTypes(), 1)

	resp, err = ExecRequest(ses, execCtx, &Request{
		cmd:  COM_STMT_PREPARE,
		data: []byte("set @first = ?, @second = ?"),
	})
	require.NoError(t, err)
	require.Nil(t, resp)

	stmtName = getPrepareStmtName(ses.GetLastStmtId())
	prepared, err = ses.GetPrepareStmt(ctx, stmtName)
	require.NoError(t, err)
	setVar, ok := prepared.PrepareStmt.(*tree.SetVar)
	require.True(t, ok)
	require.Len(t, setVar.Assignments, 2)
	require.Len(t, prepared.PreparePlan.GetDcl().GetPrepare().GetParamTypes(), 2)

	for _, tt := range []struct {
		name       string
		sql        string
		want       any
		paramCount int
	}{
		{
			name: "data branch create table",
			sql:  "data branch create table branch from base",
			want: &tree.DataBranchCreateTable{},
		},
		{
			name: "data branch create database",
			sql:  "data branch create database branch_db from base_db",
			want: &tree.DataBranchCreateDatabase{},
		},
		{
			name: "data branch diff",
			sql:  "data branch diff branch against base output count",
			want: &tree.DataBranchDiff{},
		},
		{
			name: "data branch merge",
			sql:  "data branch merge branch into base when conflict accept",
			want: &tree.DataBranchMerge{},
		},
		{
			name:       "data branch pick parameter",
			sql:        "data branch pick branch into base keys(?) when conflict accept",
			want:       &tree.DataBranchPick{},
			paramCount: 1,
		},
		{
			name:       "data branch pick composite parameters",
			sql:        "data branch pick branch into base keys((?, ?)) when conflict accept",
			want:       &tree.DataBranchPick{},
			paramCount: 2,
		},
		{
			name:       "data branch pick composite mixed literal parameter",
			sql:        "data branch pick branch into base keys((1, ?)) when conflict accept",
			want:       &tree.DataBranchPick{},
			paramCount: 1,
		},
		{
			name:       "data branch pick multiple composite parameters",
			sql:        "data branch pick branch into base keys((?, ?), (?, ?)) when conflict accept",
			want:       &tree.DataBranchPick{},
			paramCount: 4,
		},
		{
			name: "data branch delete table",
			sql:  "data branch delete table branch",
			want: &tree.DataBranchDeleteTable{},
		},
		{
			name: "data branch delete database",
			sql:  "data branch delete database branch_db",
			want: &tree.DataBranchDeleteDatabase{},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := ExecRequest(ses, execCtx, &Request{
				cmd:  COM_STMT_PREPARE,
				data: []byte(tt.sql),
			})
			require.NoError(t, err)
			require.Nil(t, resp)

			stmtName := getPrepareStmtName(ses.GetLastStmtId())
			prepared, err := ses.GetPrepareStmt(ctx, stmtName)
			require.NoError(t, err)
			require.IsType(t, tt.want, prepared.PrepareStmt)
			require.Len(t, prepared.PreparePlan.GetDcl().GetPrepare().GetParamTypes(), tt.paramCount)
		})
	}

	ses.rewriteEnabled.Store(true)
	ses.ruleCache = map[string]string{"review27190.t": "delete from review27190.t"}
	resp, err = ExecRequest(ses, execCtx, &Request{
		cmd:  COM_STMT_PREPARE,
		data: []byte("set @native_invalid = ?"),
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, ErrorResponse, resp.category)

	ses.ruleCache = map[string]string{"review27190.t": "select 1"}
	resp, err = ExecRequest(ses, execCtx, &Request{
		cmd:  COM_STMT_PREPARE,
		data: []byte("select 1"),
	})
	require.NoError(t, err)
	require.Nil(t, resp)
	stmtName = getPrepareStmtName(ses.GetLastStmtId())
	prepared, err = ses.GetPrepareStmt(ctx, stmtName)
	require.NoError(t, err)
	selected, ok := prepared.PrepareStmt.(*tree.Select)
	require.True(t, ok)
	require.NotNil(t, selected.RewriteOption)
	require.Len(t, selected.RewriteOption.Rewrites["review27190.t"], 1)

	ses.rewriteEnabled.Store(false)
	const sidecarSQL = "/*+ SIDECAR */ select 1"
	resp, err = ExecRequest(ses, execCtx, &Request{
		cmd:  COM_STMT_PREPARE,
		data: []byte(sidecarSQL),
	})
	require.NoError(t, err)
	require.Nil(t, resp)
	stmtName = getPrepareStmtName(ses.GetLastStmtId())
	prepared, err = ses.GetPrepareStmt(ctx, stmtName)
	require.NoError(t, err)
	require.Equal(t, sidecarSQL, strings.TrimSpace(prepared.Sql))

	ses.rewriteEnabled.Store(true)
	ses.ruleCache = map[string]string{}
	resp, err = ExecRequest(ses, execCtx, &Request{
		cmd:  COM_STMT_PREPARE,
		data: []byte(`/*+ {"rewrites": } */ select 1`),
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, ErrorResponse, resp.category)

	ses.rewriteEnabled.Store(true)
	ses.ruleCache = map[string]string{"review27190.t": "select 1"}
	resp, err = ExecRequest(ses, execCtx, &Request{
		cmd:  COM_STMT_PREPARE,
		data: []byte(`/*+ {"rewrites": } */ select 1`),
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, ErrorResponse, resp.category)

	ses.rewriteEnabled.Store(false)
	const nonPolicyJSON = `/*+ {"optimizer":"keep"} */ select 1`
	resp, err = ExecRequest(ses, execCtx, &Request{cmd: COM_STMT_PREPARE, data: []byte(nonPolicyJSON)})
	require.NoError(t, err)
	require.Nil(t, resp)
	stmtName = getPrepareStmtName(ses.GetLastStmtId())
	prepared, err = ses.GetPrepareStmt(ctx, stmtName)
	require.NoError(t, err)
	require.Equal(t, nonPolicyJSON, strings.TrimSpace(prepared.Sql))

	t.Run("planning failure", func(t *testing.T) {
		original := buildPlanWithAuthorization
		t.Cleanup(func() { buildPlanWithAuthorization = original })
		internalErr := moerr.NewInternalError(ctx, "injected prepare planning failure")
		buildPlanWithAuthorization = func(_ context.Context, _ FeSession, _ plan.CompilerContext,
			stmt tree.Statement, _ *plan.PlanningInput, _ *tree.Select) (*plan.Plan, error) {
			require.IsType(t, &tree.Select{}, stmt.(*tree.PrepareStmt).Stmt)
			return nil, internalErr
		}

		handleCount := len(ses.prepareStmts)
		resp, err := ExecRequest(ses, execCtx, &Request{cmd: COM_STMT_PREPARE, data: []byte("select ?")})
		require.NoError(t, err)
		require.Equal(t, ErrorResponse, resp.category)
		require.ErrorIs(t, resp.GetData().(error), internalErr)
		require.Len(t, ses.prepareStmts, handleCount)
	})
}

func TestExecRequestStmtPrepareReleasesCompileOnFailure(t *testing.T) {
	for _, stage := range []string{"response", "commit", "sql commit"} {
		t.Run(stage, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), sysAccountID)
			ctrl := gomock.NewController(t)
			ses := newTestSession(t, ctrl)
			t.Cleanup(ses.Close)
			ses.ruleCache = map[string]string{}
			ses.GetResponser().MysqlRrWr().(*MysqlProtocolImpl).SetSession(ses)

			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
			txnOp.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
			txnOp.EXPECT().GetWorkspace().Return(newTestWorkspace()).AnyTimes()
			txnOp.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
			txnOp.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
			txnOp.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
			txnOp.EXPECT().ExitRunSqlWithToken(gomock.Any()).AnyTimes()

			storage := mock_frontend.NewMockEngine(ctrl)
			ses.txnHandler = InitTxnHandler(ses.GetService(), storage, ctx, txnOp)
			execCtx := newTestExecCtx(ctx, ctrl)
			execCtx.ses = ses

			// Keep an unrelated statement in the map to detect over-broad cleanup.
			const existingName = "existing"
			existing := &PrepareStmt{Name: existingName}
			require.NoError(t, ses.SetPrepareStmt(ctx, existingName, existing))
			injectedErr := errors.New("injected prepare " + stage + " failure")
			var registered *PrepareStmt
			var hadRegisteredCompile bool
			// Observe the handle at the point of failure, before cleanup
			// gets the opportunity to undo registration.
			captureRegistered := func(stmt *PrepareStmt) error {
				registered = stmt
				hadRegisteredCompile = stmt != nil && ses.prepareStmts[stmt.Name] == stmt && stmt.compiles.first != nil
				return injectedErr
			}
			original := ses.respr
			t.Cleanup(func() { ses.respr = original })
			writer := &failingPrepareResponseWriter{MysqlRrWr: original.MysqlRrWr(), fail: captureRegistered}
			ses.respr = NewMysqlResp(writer)
			if stage == "commit" || stage == "sql commit" {
				ses.txnHandler.shareTxn = false
				storage.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Minute})
				txnOp.EXPECT().Commit(gomock.Any()).DoAndReturn(func(context.Context) error {
					return captureRegistered(execCtx.prepareStmt)
				})
			}

			var req *Request
			var expectedName string
			if stage == "sql commit" {
				req = &Request{cmd: COM_QUERY, data: []byte("prepare p from 'select 1'")}
				expectedName = "p"
			} else {
				req = &Request{cmd: COM_STMT_PREPARE, data: []byte("select 1")}
			}
			resp, err := ExecRequest(ses, execCtx, req)
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.Equal(t, ErrorResponse, resp.category)
			require.ErrorContains(t, resp.GetData().(error), injectedErr.Error())
			require.Equal(t, stage == "response", writer.called)
			require.True(t, hadRegisteredCompile, "failure must follow registration of a compiled handle")
			if expectedName == "" {
				expectedName = getPrepareStmtName(ses.GetLastStmtId())
			}
			require.Equal(t, expectedName, registered.Name)
			require.NotContains(t, ses.prepareStmts, expectedName)
			require.Same(t, existing, ses.prepareStmts[existingName])
			require.Nil(t, registered.compiles.first, "Close must release the compiled statement")
			require.Nil(t, execCtx.prepareStmt)
		})
	}
}

type failingPrepareResponseWriter struct {
	MysqlRrWr
	fail   func(*PrepareStmt) error
	called bool
}

func (w *failingPrepareResponseWriter) WritePrepareResponse(_ context.Context, stmt *PrepareStmt) error {
	w.called = true
	return w.fail(stmt)
}

func TestExecRequestStmtPrepareRejectsNonPrepareableAndEmptyPayloads(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.ruleCache = map[string]string{}
	ses.GetResponser().MysqlRrWr().(*MysqlProtocolImpl).SetSession(ses)
	ses.txnHandler = &TxnHandler{}
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses

	enableParseErrorTracer(t)
	tests := []struct {
		name      string
		payload   string
		code      uint16
		state     string
		stmtType  string
		moErrCode uint16
	}{
		{"show warnings", "show warnings", 1295, "HY000", "", 0},
		{"show errors", "show errors", 1295, "HY000", "", 0},
		{"diagnostic count", "show count(*) warnings", 1295, "HY000", "", 0},
		{"diagnostic limit", "show errors limit 1", 1295, "HY000", "", 0},
		{"frontend show", "show accounts", 1295, "HY000", "", 0},
		{"unplanned engine show", "show table_size from t", 1295, "HY000", "", 0},
		{"frontend ddl", "create role prepare_probe", 1295, "HY000", "", 0},
		{"flush privileges", "flush privileges", 1295, "HY000", "", 0},
		{"use", "use prepare_probe", 1295, "HY000", "", 0},
		{"nested prepare", "prepare p from 'select 1'", 1295, "HY000", "", 0},
		{"execute", "execute p", 1295, "HY000", "", 0},
		{"deallocate", "deallocate prepare p", 1295, "HY000", "", 0},
		{"begin", "start transaction", 1295, "HY000", "", 0},
		{"commit", "commit", 1295, "HY000", "", 0},
		{"rollback", "rollback", 1295, "HY000", "", 0},
		{"lock tables", "lock tables t read", 1295, "HY000", "", 0},
		{"unlock tables", "unlock tables", 1295, "HY000", "", 0},
		{"load extension", "load some_ext", moerr.ErrNotSupported, "HY000", "", moerr.ErrNotSupported},
		{"bad select", "select from", 1064, "42000", "", 0},
		{"bad diagnostic", "show warnings limit", 1064, "42000", "", 0},
		{"bad utility", "flush privileges xyz", 1064, "42000", "", 0},
		{"compound block", "begin select 1; end", 1064, "42000", "", 0},
		{"load data infile", "load data infile '/unused.csv' into table t", 1064, "42000", "", 0},
		{"malformed load extension", "load some_ext extra", 1064, "42000", "", 0},
		{"values", "values row(1)", 1064, "42000", "", 0},
		{"empty", "", 1064, "42000", "", 0},
		{"whitespace", " \t\r\n", 1064, "42000", "", 0},
		{"line comment", "-- comment", 1064, "42000", "", 0},
		{"block comment", "/* comment */", 1064, "42000", "", 0},
		{"literal wrapper source", "'select 1'", 1064, "42000", "", 0},
		{"variable wrapper source", "@sql", 1064, "42000", "", 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Seed a preceding SELECT's sent-row count to verify failed
			// binary prepare never leaks prior rows into statement_info.
			ses.sentRows.Store(9)
			ses.beginResponseAccounting()
			t.Cleanup(func() { ses.finishResponseAccounting(execCtx.reqCtx, nil, false) })
			resp, err := ExecRequest(ses, execCtx, &Request{
				cmd:  COM_STMT_PREPARE,
				data: []byte(tc.payload),
			})
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.Equal(t, ErrorResponse, resp.GetCategory())
			moErr, ok := resp.GetData().(*moerr.Error)
			require.True(t, ok)
			require.Equal(t, int(COM_STMT_PREPARE), resp.cmd)
			if tc.moErrCode != 0 {
				require.Equal(t, tc.moErrCode, moErr.ErrorCode())
			} else {
				require.Equal(t, tc.code, moErr.MySQLCode())
			}
			require.Equal(t, tc.state, moErr.SqlState())
			stmt := ses.GetStmtInfo()
			require.NotNil(t, stmt)
			ses.finishResponseAccounting(execCtx.reqCtx, moErr, true)
			var recorded *moerr.Error
			require.ErrorAs(t, stmt.Error, &recorded)
			require.Equal(t, moErr.ErrorCode(), recorded.ErrorCode())
			require.Equal(t, int64(0), stmt.ResultCount)
			if tc.stmtType != "" {
				require.Equal(t, tc.stmtType, stmt.StatementType)
			}
			if tc.moErrCode == 0 {
				require.Equal(t, tc.code, recorded.MySQLCode())
			}
			require.Empty(t, ses.prepareStmts)
		})
	}

	t.Run("create extension keeps prepare accounting", func(t *testing.T) {
		extCtrl := gomock.NewController(t)
		extSes := newTestSession(t, extCtrl)
		t.Cleanup(extSes.Close)
		extSes.ruleCache = map[string]string{}
		extSes.GetResponser().MysqlRrWr().(*MysqlProtocolImpl).SetSession(extSes)
		txnOp := mock_frontend.NewMockTxnOperator(extCtrl)
		txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		txnOp.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
		txnOp.EXPECT().GetWorkspace().Return(newTestWorkspace()).AnyTimes()
		txnOp.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
		txnOp.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOp.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOp.EXPECT().ExitRunSqlWithToken(gomock.Any()).AnyTimes()
		storage := mock_frontend.NewMockEngine(extCtrl)
		extSes.txnHandler = InitTxnHandler(extSes.GetService(), storage, ctx, txnOp)
		extExecCtx := newTestExecCtx(ctx, extCtrl)
		extExecCtx.ses = extSes

		extSes.sentRows.Store(9)
		extSes.beginResponseAccounting()
		t.Cleanup(func() { extSes.finishResponseAccounting(extExecCtx.reqCtx, nil, false) })
		resp, err := ExecRequest(extSes, extExecCtx, &Request{
			cmd:  COM_STMT_PREPARE,
			data: []byte("create extension pg as myext file '/missing.so'"),
		})
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Equal(t, ErrorResponse, resp.GetCategory())
		moErr, ok := resp.GetData().(*moerr.Error)
		require.True(t, ok)
		require.Equal(t, uint16(moerr.ErrNotSupported), moErr.ErrorCode())
		require.Equal(t, "HY000", moErr.SqlState())
		stmt := extSes.GetStmtInfo()
		require.NotNil(t, stmt)
		extSes.finishResponseAccounting(extExecCtx.reqCtx, moErr, true)
		var recorded *moerr.Error
		require.ErrorAs(t, stmt.Error, &recorded)
		require.Equal(t, uint16(moerr.ErrNotSupported), recorded.ErrorCode())
		require.Equal(t, int64(0), stmt.ResultCount)
		require.Equal(t, "Prepare", stmt.StatementType)
		require.Empty(t, extSes.prepareStmts)
	})
}

func TestExecRequestProtocolCommandRowCount(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	ses.txnHandler = &TxnHandler{}
	ec := newTestExecCtx(ctx, ctrl)
	require.Equal(t, int64(-1), ses.GetLastAffectedRows())
	require.Equal(t, int64(-1), ses.GetProc().GetAffectedRows())

	setRowCount(ses, ses.GetProc(), 7)
	resp, err := ExecRequest(ses, ec, &Request{cmd: COM_PING})
	require.NoError(t, err)
	require.Equal(t, OkResponse, resp.category)
	require.Equal(t, int64(0), ses.GetLastAffectedRows())
	require.Equal(t, int64(0), ses.GetProc().GetAffectedRows())

	setRowCount(ses, ses.GetProc(), 7)
	resp, err = ExecRequest(ses, ec, &Request{cmd: COM_SET_OPTION, data: []byte{0, 0}})
	require.NoError(t, err)
	require.Equal(t, OkResponse, resp.category)
	require.Equal(t, int64(-1), ses.GetLastAffectedRows())
	require.Equal(t, int64(-1), ses.GetProc().GetAffectedRows())

	for _, data := range [][]byte{{0}, {2, 0}} {
		setRowCount(ses, ses.GetProc(), 7)
		resp, err = ExecRequest(ses, ec, &Request{cmd: COM_SET_OPTION, data: data})
		require.NoError(t, err)
		require.Equal(t, ErrorResponse, resp.category)
		require.Equal(t, int64(-1), ses.GetLastAffectedRows())
		require.Equal(t, int64(-1), ses.GetProc().GetAffectedRows())
	}

	setRowCount(ses, ses.GetProc(), 7)
	resp, err = ExecRequest(ses, ec, &Request{cmd: CommandType(0xff)})
	require.NoError(t, err)
	require.Equal(t, ErrorResponse, resp.category)
	require.Equal(t, int64(-1), ses.GetLastAffectedRows())
	require.Equal(t, int64(-1), ses.GetProc().GetAffectedRows())

	setRowCount(ses, ses.GetProc(), 7)
	resp, err = ExecRequest(ses, ec, &Request{cmd: COM_STMT_CLOSE, data: []byte{1, 2, 3}})
	require.NoError(t, err)
	require.Equal(t, ErrorResponse, resp.category)
	require.Equal(t, int64(7), ses.GetLastAffectedRows())
	require.Equal(t, int64(7), ses.GetProc().GetAffectedRows())
}

func TestExecRequestSetOptionResponseHonorsDeprecateEOF(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.txnHandler = &TxnHandler{}
	ec := newTestExecCtx(context.Background(), ctrl)
	proto := ses.GetResponser().MysqlRrWr().(*MysqlProtocolImpl)
	rawConn := proto.tcpConn.RawConn().(*testConn)

	tests := []struct {
		name       string
		capability uint32
		option     uint16
		header     byte
		category   int
	}{
		{
			name:       "legacy EOF terminator option on",
			capability: DefaultCapability &^ CLIENT_DEPRECATE_EOF,
			option:     0,
			header:     defines.EOFHeader,
			category:   EoFResponse,
		},
		{
			name:       "legacy EOF terminator option off",
			capability: DefaultCapability &^ CLIENT_DEPRECATE_EOF,
			option:     1,
			header:     defines.EOFHeader,
			category:   EoFResponse,
		},
		{
			name:       "deprecate EOF OK terminator option on",
			capability: DefaultCapability,
			option:     0,
			header:     defines.OKHeader,
			category:   OkResponse,
		},
		{
			name:       "deprecate EOF OK terminator option off",
			capability: DefaultCapability,
			option:     1,
			header:     defines.OKHeader,
			category:   OkResponse,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			initial := tt.capability
			if tt.option == 0 {
				initial &^= CLIENT_MULTI_STATEMENTS
			}
			proto.SetCapability(initial)
			proto.SetSequenceID(0)
			rawConn.data = nil

			resp, err := ExecRequest(ses, ec, &Request{
				cmd:  COM_SET_OPTION,
				data: []byte{byte(tt.option), byte(tt.option >> 8)},
			})
			require.NoError(t, err)
			require.Equal(t, tt.category, resp.GetCategory())
			want := initial &^ CLIENT_MULTI_STATEMENTS
			if tt.option == 0 {
				want |= CLIENT_MULTI_STATEMENTS
			}
			require.Equal(t, want, proto.GetCapability())
			require.NoError(t, proto.SendResponse(context.Background(), resp))

			packets := splitProtocolPackets(t, rawConn.data)
			require.Len(t, packets, 1)
			require.NotEmpty(t, packets[0])
			require.Equal(t, tt.header, packets[0][0])
		})
	}
}

func TestExecRequestStmtSendLongDataRowCount(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	execCtx := newTestExecCtx(ctx, ctrl)
	stmtID := uint32(1)
	stmtName := getPrepareStmtName(stmtID)
	st := tree.NewPrepareString(tree.Identifier(stmtName), "select ?")
	stmts, err := mysql.Parse(ctx, st.Sql, 1)
	require.NoError(t, err)
	preparePlan, err := buildPlan(ctx, nil, plan.NewEmptyCompilerContext(newPlanTestProcess(t)), st)
	require.NoError(t, err)
	prepareStmt := &PrepareStmt{
		Name:                stmtName,
		PreparePlan:         preparePlan,
		PrepareStmt:         stmts[0],
		getFromSendLongData: make(map[int]struct{}),
	}
	defer prepareStmt.Close()
	require.NoError(t, ses.SetPrepareStmt(ctx, stmtName, prepareStmt))

	setRowCount(ses, ses.GetProc(), 7)
	payload := make([]byte, 6, 15)
	binary.LittleEndian.PutUint32(payload, stmtID)
	binary.LittleEndian.PutUint16(payload[4:], 0)
	payload = append(payload, "long data"...)
	resp, err := ExecRequest(ses, execCtx, &Request{cmd: COM_STMT_SEND_LONG_DATA, data: payload})
	require.NoError(t, err)
	require.Nil(t, resp)
	require.Equal(t, int64(7), ses.GetLastAffectedRows())
	require.Equal(t, int64(7), ses.GetProc().GetAffectedRows())

	for _, tc := range []struct {
		name string
		data []byte
	}{
		{name: "malformed packet", data: []byte{1, 2, 3}},
		{name: "unknown statement", data: []byte{2, 0, 0, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setRowCount(ses, ses.GetProc(), 7)
			resp, err := ExecRequest(ses, execCtx, &Request{cmd: COM_STMT_SEND_LONG_DATA, data: tc.data})
			require.NoError(t, err)
			require.Nil(t, resp)
			require.Equal(t, int64(7), ses.GetLastAffectedRows())
			require.Equal(t, int64(7), ses.GetProc().GetAffectedRows())
		})
	}

	invalidatedID := uint32(3)
	invalidated := &PrepareStmt{
		Name:                getPrepareStmtName(invalidatedID),
		getFromSendLongData: make(map[int]struct{}),
	}
	invalidated.invalidateRewritePolicy()
	require.NoError(t, ses.SetPrepareStmt(ctx, invalidated.Name, invalidated))

	setRowCount(ses, ses.GetProc(), 7)
	invalidatedPayload := make([]byte, 6, 25)
	binary.LittleEndian.PutUint32(invalidatedPayload, invalidatedID)
	binary.LittleEndian.PutUint16(invalidatedPayload[4:], 0)
	invalidatedPayload = append(invalidatedPayload, "discarded long data"...)
	resp, err = ExecRequest(ses, execCtx, &Request{
		cmd:  COM_STMT_SEND_LONG_DATA,
		data: invalidatedPayload,
	})
	require.NoError(t, err)
	require.Nil(t, resp, "invalidated long-data commands have no response packet")
	require.Equal(t, int64(7), ses.GetLastAffectedRows())
	require.Equal(t, int64(7), ses.GetProc().GetAffectedRows())
	require.Empty(t, invalidated.getFromSendLongData)

	executePayload := make([]byte, 4)
	binary.LittleEndian.PutUint32(executePayload, invalidatedID)
	resp, err = ExecRequest(ses, execCtx, &Request{cmd: COM_STMT_EXECUTE, data: executePayload})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, ErrorResponse, resp.category)
	require.True(t, moerr.IsMoErrCode(resp.GetData().(error), moerr.ErrNeedReprepare))
}

func TestExecRequestStmtSendLongDataDefersFailureUntilExecute(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	ses.sesSysVars = &SystemVariables{
		mp: map[string]interface{}{"max_allowed_packet": int64(1024)},
	}
	proto, _, _ := newBinaryPrepareProtocolTestCase(t, "select ?")
	proto.SetSession(ses)
	ses.respr = NewMysqlResp(proto)
	execCtx := newTestExecCtx(ctx, ctrl)
	stmtID := uint32(29187)
	stmtName := getPrepareStmtName(stmtID)
	st := tree.NewPrepareString(tree.Identifier(stmtName), "select ?")
	stmts, err := mysql.Parse(ctx, st.Sql, 1)
	require.NoError(t, err)
	preparePlan, err := buildPlan(ctx, nil, plan.NewEmptyCompilerContext(newPlanTestProcess(t)), st)
	require.NoError(t, err)
	stmt := &PrepareStmt{
		Name: stmtName, PreparePlan: preparePlan, PrepareStmt: stmts[0],
	}
	defer stmt.Close()
	require.NoError(t, ses.SetPrepareStmt(ctx, stmtName, stmt))

	data := make([]byte, 6, 606)
	binary.LittleEndian.PutUint32(data, stmtID)
	data = append(data, bytes.Repeat([]byte{'x'}, 600)...)
	for i := 0; i < 3; i++ {
		resp, err := ExecRequest(ses, execCtx,
			&Request{cmd: COM_STMT_SEND_LONG_DATA, data: data})
		require.NoError(t, err)
		require.Nil(t, resp, "SEND_LONG_DATA must never send an unsolicited response")
	}
	require.ErrorContains(t, stmt.longDataErr, "max_allowed_packet")
	require.Empty(t, stmt.longDataBuffers)
	require.True(t, stmt.hasPendingLongData(), "a deferred error must block migration")

	execute := make([]byte, 4, 13)
	binary.LittleEndian.PutUint32(execute, stmtID)
	execute = append(execute, buildNullExecutePacket(defines.MYSQL_TYPE_VAR_STRING)...)
	resp, err := ExecRequest(ses, execCtx,
		&Request{cmd: COM_STMT_EXECUTE, data: execute})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, ErrorResponse, resp.category)
	require.ErrorContains(t, resp.GetData().(error), "max_allowed_packet")
	require.True(t, stmt.hasPendingLongData())

	stmt.resetBinaryParamState()
	require.False(t, stmt.hasPendingLongData())
	require.Nil(t, stmt.longDataErr)

	invalidIndex := make([]byte, 6)
	binary.LittleEndian.PutUint32(invalidIndex, stmtID)
	binary.LittleEndian.PutUint16(invalidIndex[4:], 1)
	resp, err = ExecRequest(ses, execCtx,
		&Request{cmd: COM_STMT_SEND_LONG_DATA, data: invalidIndex})
	require.NoError(t, err)
	require.Nil(t, resp)
	require.ErrorContains(t, stmt.longDataErr, "param index out of range")
	resp, err = ExecRequest(ses, execCtx,
		&Request{cmd: COM_STMT_EXECUTE, data: execute})
	require.NoError(t, err)
	require.Equal(t, ErrorResponse, resp.category)
	stmt.resetBinaryParamState()
	require.False(t, stmt.hasPendingLongData())
}

func Test_unsupportedCommand(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	execCtx := &ExecCtx{
		ses: ses,
	}
	req := &Request{
		cmd: COM_SLEEP,
	}

	resp, err := ExecRequest(ses, execCtx, req)
	assert.Nil(t, err)
	assert.NotNil(t, resp)
	respErr := resp.GetData().(*moerr.Error)
	assert.Equal(t, "internal error: unsupported command. 0x0", respErr.Error())
}

func Test_ExecRequestStmtExecuteErrorClearsPreparedParamState(t *testing.T) {
	ctx := context.TODO()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	execCtx := &ExecCtx{
		ses:    ses,
		reqCtx: ctx,
	}

	st := tree.NewPrepareString(tree.Identifier(getPrepareStmtName(1)), "select ?")
	stmts, err := mysql.Parse(ctx, st.Sql, 1)
	require.NoError(t, err)

	compCtx := plan.NewEmptyCompilerContext(newPlanTestProcess(t))
	preparePlan, err := buildPlan(ctx, nil, compCtx, st)
	require.NoError(t, err)

	prepareStmt := &PrepareStmt{
		Name:                preparePlan.GetDcl().GetPrepare().GetName(),
		PreparePlan:         preparePlan,
		PrepareStmt:         stmts[0],
		getFromSendLongData: make(map[int]struct{}),
	}
	require.NoError(t, ses.SetPrepareStmt(ctx, prepareStmt.Name, prepareStmt))

	payload := make([]byte, 4, 16)
	binary.LittleEndian.PutUint32(payload, 1)
	payload = append(payload, 0)          // flag
	payload = append(payload, 0, 0, 0, 0) // iteration-count
	payload = append(payload, 0)          // null bitmap
	payload = append(payload, 1)          // new param bound flag
	payload = append(payload, uint8(defines.MYSQL_TYPE_VAR_STRING), 0)
	payload = append(payload, 5, 'a', 'b') // truncated lenenc string

	resp, err := ExecRequest(ses, execCtx, &Request{cmd: COM_STMT_EXECUTE, data: payload})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.True(t, prepareStmt.params == nil || prepareStmt.params.Length() == 0,
		"a failed execute leaves no parameter values")
	require.NotSame(t, prepareStmt.params, ses.GetProc().GetPrepareParams())
	require.Empty(t, prepareStmt.getFromSendLongData)
}

func Test_panic(t *testing.T) {
	fault.EnableDomain(fault.DomainFrontend)
	defer fault.DisableDomain(fault.DomainFrontend)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	runPanic := func(panicChoice int64) {
		fault.AddFaultPointInDomain(context.Background(), fault.DomainFrontend, "exec_request_panic", ":::", "panic", panicChoice, "has panic", false)
		defer fault.RemoveFaultPointFromDomain(context.Background(), fault.DomainFrontend, "exec_request_panic")

		ses := newTestSession(t, ctrl)
		execCtx := &ExecCtx{
			ses: ses,
		}
		req := &Request{
			cmd:  COM_SET_OPTION,
			data: []byte("123"),
		}

		_, err := ExecRequest(ses, execCtx, req)
		assert.NotNil(t, err)
	}

	runPanic(fault.PanicUseMoErr)
	runPanic(fault.PanicUseNonMoErr)
}

func TestExecRequestRecoverWithNilTxnHandler(t *testing.T) {
	fault.EnableDomain(fault.DomainFrontend)
	defer fault.DisableDomain(fault.DomainFrontend)
	fault.AddFaultPointInDomain(
		context.Background(),
		fault.DomainFrontend,
		"exec_request_panic",
		":::",
		"panic",
		fault.PanicUseNonMoErr,
		"has panic",
		false,
	)
	defer fault.RemoveFaultPointFromDomain(context.Background(), fault.DomainFrontend, "exec_request_panic")

	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	t.Cleanup(ses.Close)
	ses.mu.Lock()
	ses.txnHandler = nil
	ses.mu.Unlock()

	resp, err := ExecRequest(ses, &ExecCtx{reqCtx: context.Background(), ses: ses}, &Request{cmd: COM_PING})
	require.Error(t, err)
	require.NotNil(t, resp)
	require.Equal(t, ErrorResponse, resp.GetCategory())
	require.Zero(t, resp.GetStatus())
}

func Test_run_panic(t *testing.T) {
	fault.EnableDomain(fault.DomainFrontend)
	defer fault.DisableDomain(fault.DomainFrontend)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	runPanic := func(panicChoice int64) {
		fault.AddFaultPointInDomain(context.Background(), fault.DomainFrontend, "executeStmtWithWorkspace_panic", ":::", "panic", panicChoice, "has panic", false)
		defer fault.RemoveFaultPointFromDomain(context.Background(), fault.DomainFrontend, "executeStmtWithWorkspace_panic")

		ses := newTestSession(t, ctrl)
		execCtx := &ExecCtx{
			ses: ses,
		}

		err := executeStmtWithWorkspace(ses, nil, execCtx)
		assert.NotNil(t, err)
	}

	runPanic(fault.PanicUseMoErr)
	runPanic(fault.PanicUseNonMoErr)
}

func Test_handleShowTableStatus(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), 1)
	newShowTableStatusFixture := func(
		reqCtx context.Context,
		ctrl *gomock.Controller,
		tableType, tableName string,
		roleID uint32,
		tenant *TenantInfo,
		dbName string,
	) (*Session, *ExecCtx, *tree.ShowTableStatus) {
		relation := mock_frontend.NewMockRelation(ctrl)
		tableDef := &plan.TableDef{TableType: tableType}
		if tableName == "a'b" {
			tableDef.Indexes = []*plan.IndexDef{{IndexTableName: catalog.SecondaryIndexTableNamePrefix + "quoted"}}
		}
		relation.EXPECT().GetTableDef(gomock.Any()).Return(tableDef).AnyTimes()

		database := mock_frontend.NewMockDatabase(ctrl)
		database.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
		database.EXPECT().Relation(gomock.Any(), gomock.Any(), nil).Return(relation, nil).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), nil).Return(database, nil).AnyTimes()

		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()

		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, eng, txnClient, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		setSessionAlloc("", NewLeakCheckAllocator())
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.So(err, convey.ShouldBeNil)
		pu.StorageEngine = eng
		pu.TxnClient = txnClient
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)

		ses := NewSession(reqCtx, "", proto, nil)
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}
		ses.SetDatabaseName(dbName)
		ses.data = [][]interface{}{{
			[]byte(tableName), nil, nil, nil, nil, nil, nil, nil, nil,
			nil, nil, nil, nil, nil, nil, nil, nil, roleID, nil,
		}}
		proto.SetSession(ses)
		return ses, newTestExecCtx(reqCtx, ctrl), &tree.ShowTableStatus{DbName: dbName}
	}

	convey.Convey("handleShowTableStatus escapes quoted table names", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses, ec, shv := newShowTableStatusFixture(
			ctx, ctrl, catalog.SystemOrdinaryRel, "a'b", uint32(moAdminRoleID),
			&TenantInfo{Tenant: "acc_quote", TenantID: 1, User: "admin", DefaultRole: accountAdminRoleName, DefaultRoleID: moAdminRoleID},
			"quoted_db",
		)
		statsRet := mock_frontend.NewMockExecResult(ctrl)
		statsRet.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		statsRet.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return("a'b", nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(1)).Return(int64(2), nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(2)).Return(int64(128), nil).AnyTimes()
		indexRet := mock_frontend.NewMockExecResult(ctrl)
		indexRet.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		indexRet.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return(catalog.SecondaryIndexTableNamePrefix+"quoted", nil).AnyTimes()
		indexRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(1)).Return(int64(64), nil).AnyTimes()

		var statsSQL, indexSQL string
		execStub := gostub.Stub(&ExeSqlInBgSes, func(reqCtx context.Context, bh BackgroundExec, sql string) ([]ExecResult, error) {
			probe := &process.Process{Ctx: reqCtx, Base: &process.BaseProcess{}}
			switch {
			case strings.Contains(sql, "mo_table_rows(db, tbl)"):
				// The separate ordinary-table query does not inherit the index capability.
				require.Error(t, process.CheckIndexRelationAccess(probe, catalog.IndexTableNamePrefix, "", 0))
				statsSQL = sql
				return []ExecResult{statsRet}, nil
			case strings.Contains(sql, "mo_table_size(db, tbl)"):
				require.NoError(t, process.CheckIndexRelationAccess(probe, catalog.IndexTableNamePrefix, "", 0))
				indexSQL = sql
				return []ExecResult{indexRet}, nil
			default:
				return nil, moerr.NewInternalErrorf(reqCtx, "unexpected sql in test: %s", sql)
			}
		})
		defer execStub.Reset()

		require.NoError(t, handleShowTableStatus(ses, ec, shv))
		require.Contains(t, statsSQL, "row('quoted_db', 'a''b')")
		require.Contains(t, indexSQL, "row('quoted_db', '"+catalog.SecondaryIndexTableNamePrefix+"quoted')")
	})

	convey.Convey("handleShowTableStatus succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		relation := mock_frontend.NewMockRelation(ctrl)
		relation.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{TableType: catalog.SystemViewRel}).AnyTimes()

		database := mock_frontend.NewMockDatabase(ctrl)
		database.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
		database.EXPECT().Relation(gomock.Any(), gomock.Any(), nil).Return(relation, nil).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), nil).Return(database, nil).AnyTimes()

		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()

		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, eng, txnClient, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		setSessionAlloc("", NewLeakCheckAllocator())
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.So(err, convey.ShouldBeNil)
		pu.StorageEngine = eng
		pu.TxnClient = txnClient
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)

		ses := NewSession(ctx, "", proto, nil)
		tenant := &TenantInfo{
			Tenant:   "sys",
			TenantID: 0,
			User:     DefaultTenantMoAdmin,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}
		ses.SetDatabaseName("t")
		ses.data = [][]interface{}{{[]byte("t"), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, uint32(0), nil}}

		proto.SetSession(ses)

		ec := newTestExecCtx(ctx, ctrl)
		shv := &tree.ShowTableStatus{}
		convey.So(handleShowTableStatus(ses, ec, shv), convey.ShouldBeNil)

		ec = newTestExecCtx(context.Background(), ctrl)
		convey.So(handleShowTableStatus(ses, ec, shv), convey.ShouldNotBeNil)
	})

	convey.Convey("handleShowTableStatus statement_info fallback rows", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		relation := mock_frontend.NewMockRelation(ctrl)
		relation.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{
			TableType: catalog.SystemOrdinaryRel,
		}).AnyTimes()

		database := mock_frontend.NewMockDatabase(ctrl)
		database.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
		database.EXPECT().Relation(gomock.Any(), gomock.Any(), nil).Return(relation, nil).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), nil).Return(database, nil).AnyTimes()

		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()

		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, eng, txnClient, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		setSessionAlloc("", NewLeakCheckAllocator())
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.So(err, convey.ShouldBeNil)
		pu.StorageEngine = eng
		pu.TxnClient = txnClient
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)

		ses := NewSession(ctx, "", proto, nil)
		tenant := &TenantInfo{
			Tenant:        "acc_fallback",
			TenantID:      1,
			User:          "admin",
			DefaultRole:   accountAdminRoleName,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}
		ses.SetDatabaseName(catalog.MO_SYSTEM)
		ses.data = [][]interface{}{{
			[]byte(catalog.MO_STATEMENT), nil, nil, nil, nil, nil, nil, nil, nil,
			nil, nil, nil, nil, nil, nil, nil, nil, uint32(moAdminRoleID), nil,
		}}

		statsRet := mock_frontend.NewMockExecResult(ctrl)
		statsRet.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		statsRet.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return(catalog.MO_STATEMENT, nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(1)).Return(int64(0), nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(2)).Return(int64(128), nil).AnyTimes()

		countRet := mock_frontend.NewMockExecResult(ctrl)
		countRet.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		countRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(7), nil).AnyTimes()

		calls := 0
		execStub := gostub.Stub(&ExeSqlInBgSes, func(reqCtx context.Context, bh BackgroundExec, sql string) ([]ExecResult, error) {
			calls++
			switch {
			case strings.Contains(sql, "mo_table_rows(db, tbl)"):
				return []ExecResult{statsRet}, nil
			case strings.Contains(sql, "select count(*) from `system`.`statement_info`"):
				return []ExecResult{countRet}, nil
			default:
				return nil, moerr.NewInternalErrorf(reqCtx, "unexpected sql in test: %s", sql)
			}
		})
		defer execStub.Reset()

		proto.SetSession(ses)
		ec := newTestExecCtx(ctx, ctrl)
		shv := &tree.ShowTableStatus{DbName: catalog.MO_SYSTEM}
		convey.So(handleShowTableStatus(ses, ec, shv), convey.ShouldBeNil)
		convey.So(calls, convey.ShouldEqual, 2)
		convey.So(ses.data[0][3], convey.ShouldEqual, int64(7))
		convey.So(ses.data[0][4], convey.ShouldEqual, int64(0))
		convey.So(ses.data[0][5], convey.ShouldEqual, int64(128))
	})

	convey.Convey("handleShowTableStatus statement_info with rows should skip fallback", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses, ec, shv := newShowTableStatusFixture(
			ctx, ctrl,
			catalog.SystemOrdinaryRel, catalog.MO_STATEMENT,
			uint32(moAdminRoleID),
			&TenantInfo{
				Tenant:        "acc_fallback",
				TenantID:      1,
				User:          "admin",
				DefaultRole:   accountAdminRoleName,
				DefaultRoleID: moAdminRoleID,
			},
			catalog.MO_SYSTEM,
		)

		statsRet := mock_frontend.NewMockExecResult(ctrl)
		statsRet.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		statsRet.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return(catalog.MO_STATEMENT, nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(1)).Return(int64(3), nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(2)).Return(int64(90), nil).AnyTimes()

		countCalls := 0
		execStub := gostub.Stub(&ExeSqlInBgSes, func(reqCtx context.Context, bh BackgroundExec, sql string) ([]ExecResult, error) {
			switch {
			case strings.Contains(sql, "mo_table_rows(db, tbl)"):
				return []ExecResult{statsRet}, nil
			case strings.Contains(sql, "select count(*) from `system`.`statement_info`"):
				countCalls++
				return nil, moerr.NewInternalErrorf(reqCtx, "count query should not be called, sql: %s", sql)
			default:
				return nil, moerr.NewInternalErrorf(reqCtx, "unexpected sql in test: %s", sql)
			}
		})
		defer execStub.Reset()

		convey.So(handleShowTableStatus(ses, ec, shv), convey.ShouldBeNil)
		convey.So(countCalls, convey.ShouldEqual, 0)
		convey.So(ses.data[0][3], convey.ShouldEqual, int64(3))
		convey.So(ses.data[0][4], convey.ShouldEqual, int64(30))
		convey.So(ses.data[0][5], convey.ShouldEqual, int64(90))
	})

	convey.Convey("handleShowTableStatus non-special table should not fallback", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses, ec, shv := newShowTableStatusFixture(
			ctx, ctrl,
			catalog.SystemOrdinaryRel, "not_special",
			uint32(moAdminRoleID),
			&TenantInfo{
				Tenant:        "acc_fallback",
				TenantID:      1,
				User:          "admin",
				DefaultRole:   accountAdminRoleName,
				DefaultRoleID: moAdminRoleID,
			},
			catalog.MO_SYSTEM,
		)

		statsRet := mock_frontend.NewMockExecResult(ctrl)
		statsRet.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		statsRet.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return("not_special", nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(1)).Return(int64(5), nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(2)).Return(int64(100), nil).AnyTimes()

		countCalls := 0
		execStub := gostub.Stub(&ExeSqlInBgSes, func(reqCtx context.Context, bh BackgroundExec, sql string) ([]ExecResult, error) {
			switch {
			case strings.Contains(sql, "mo_table_rows(db, tbl)"):
				return []ExecResult{statsRet}, nil
			case strings.Contains(sql, "select count(*)"):
				countCalls++
				return nil, moerr.NewInternalErrorf(reqCtx, "count query should not be called, sql: %s", sql)
			default:
				return nil, moerr.NewInternalErrorf(reqCtx, "unexpected sql in test: %s", sql)
			}
		})
		defer execStub.Reset()

		convey.So(handleShowTableStatus(ses, ec, shv), convey.ShouldBeNil)
		convey.So(countCalls, convey.ShouldEqual, 0)
		convey.So(ses.data[0][3], convey.ShouldEqual, int64(5))
		convey.So(ses.data[0][4], convey.ShouldEqual, int64(20))
		convey.So(ses.data[0][5], convey.ShouldEqual, int64(100))
	})

	convey.Convey("handleShowTableStatus statement_info fallback empty result should keep mo_table_rows", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses, ec, shv := newShowTableStatusFixture(
			ctx, ctrl,
			catalog.SystemOrdinaryRel, catalog.MO_STATEMENT,
			uint32(moAdminRoleID),
			&TenantInfo{
				Tenant:        "acc_fallback",
				TenantID:      1,
				User:          "admin",
				DefaultRole:   accountAdminRoleName,
				DefaultRoleID: moAdminRoleID,
			},
			catalog.MO_SYSTEM,
		)

		statsRet := mock_frontend.NewMockExecResult(ctrl)
		statsRet.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		statsRet.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return(catalog.MO_STATEMENT, nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(1)).Return(int64(0), nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(2)).Return(int64(90), nil).AnyTimes()

		countRet := mock_frontend.NewMockExecResult(ctrl)
		countRet.EXPECT().GetRowCount().Return(uint64(0)).AnyTimes()

		calls := 0
		execStub := gostub.Stub(&ExeSqlInBgSes, func(reqCtx context.Context, bh BackgroundExec, sql string) ([]ExecResult, error) {
			calls++
			switch {
			case strings.Contains(sql, "mo_table_rows(db, tbl)"):
				return []ExecResult{statsRet}, nil
			case strings.Contains(sql, "select count(*) from `system`.`statement_info`"):
				return []ExecResult{countRet}, nil
			default:
				return nil, moerr.NewInternalErrorf(reqCtx, "unexpected sql in test: %s", sql)
			}
		})
		defer execStub.Reset()

		convey.So(handleShowTableStatus(ses, ec, shv), convey.ShouldBeNil)
		convey.So(calls, convey.ShouldEqual, 2)
		convey.So(ses.data[0][3], convey.ShouldEqual, int64(0))
		convey.So(ses.data[0][4], convey.ShouldEqual, int64(0))
		convey.So(ses.data[0][5], convey.ShouldEqual, int64(90))
	})

	convey.Convey("handleShowTableStatus statement_info fallback count query error", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses, ec, shv := newShowTableStatusFixture(
			ctx, ctrl,
			catalog.SystemOrdinaryRel, catalog.MO_STATEMENT,
			uint32(moAdminRoleID),
			&TenantInfo{
				Tenant:        "acc_fallback",
				TenantID:      1,
				User:          "admin",
				DefaultRole:   accountAdminRoleName,
				DefaultRoleID: moAdminRoleID,
			},
			catalog.MO_SYSTEM,
		)

		statsRet := mock_frontend.NewMockExecResult(ctrl)
		statsRet.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		statsRet.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return(catalog.MO_STATEMENT, nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(1)).Return(int64(0), nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(2)).Return(int64(90), nil).AnyTimes()

		execStub := gostub.Stub(&ExeSqlInBgSes, func(reqCtx context.Context, bh BackgroundExec, sql string) ([]ExecResult, error) {
			switch {
			case strings.Contains(sql, "mo_table_rows(db, tbl)"):
				return []ExecResult{statsRet}, nil
			case strings.Contains(sql, "select count(*) from `system`.`statement_info`"):
				return nil, moerr.NewInternalErrorf(reqCtx, "mock count query error")
			default:
				return nil, moerr.NewInternalErrorf(reqCtx, "unexpected sql in test: %s", sql)
			}
		})
		defer execStub.Reset()

		convey.So(handleShowTableStatus(ses, ec, shv), convey.ShouldNotBeNil)
	})

	convey.Convey("handleShowTableStatus statement_info fallback count decode error", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses, ec, shv := newShowTableStatusFixture(
			ctx, ctrl,
			catalog.SystemOrdinaryRel, catalog.MO_STATEMENT,
			uint32(moAdminRoleID),
			&TenantInfo{
				Tenant:        "acc_fallback",
				TenantID:      1,
				User:          "admin",
				DefaultRole:   accountAdminRoleName,
				DefaultRoleID: moAdminRoleID,
			},
			catalog.MO_SYSTEM,
		)

		statsRet := mock_frontend.NewMockExecResult(ctrl)
		statsRet.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		statsRet.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return(catalog.MO_STATEMENT, nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(1)).Return(int64(0), nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(2)).Return(int64(90), nil).AnyTimes()

		countRet := mock_frontend.NewMockExecResult(ctrl)
		countRet.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		countRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(0)).Return(int64(0), moerr.NewInternalErrorNoCtx("mock decode error")).AnyTimes()

		execStub := gostub.Stub(&ExeSqlInBgSes, func(reqCtx context.Context, bh BackgroundExec, sql string) ([]ExecResult, error) {
			switch {
			case strings.Contains(sql, "mo_table_rows(db, tbl)"):
				return []ExecResult{statsRet}, nil
			case strings.Contains(sql, "select count(*) from `system`.`statement_info`"):
				return []ExecResult{countRet}, nil
			default:
				return nil, moerr.NewInternalErrorf(reqCtx, "unexpected sql in test: %s", sql)
			}
		})
		defer execStub.Reset()

		convey.So(handleShowTableStatus(ses, ec, shv), convey.ShouldNotBeNil)
	})

	convey.Convey("handleShowTableStatus sys account should skip special rows fallback", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		sysCtx := defines.AttachAccountId(context.TODO(), sysAccountID)
		ses, ec, shv := newShowTableStatusFixture(
			sysCtx, ctrl,
			catalog.SystemOrdinaryRel, catalog.MO_DATABASE,
			uint32(moAdminRoleID),
			&TenantInfo{
				Tenant:   "sys",
				TenantID: 0,
				User:     DefaultTenantMoAdmin,
			},
			catalog.MO_SYSTEM,
		)

		statsRet := mock_frontend.NewMockExecResult(ctrl)
		statsRet.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		statsRet.EXPECT().GetString(gomock.Any(), uint64(0), uint64(0)).Return(catalog.MO_DATABASE, nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(1)).Return(int64(11), nil).AnyTimes()
		statsRet.EXPECT().GetInt64(gomock.Any(), uint64(0), uint64(2)).Return(int64(121), nil).AnyTimes()

		countCalls := 0
		execStub := gostub.Stub(&ExeSqlInBgSes, func(reqCtx context.Context, bh BackgroundExec, sql string) ([]ExecResult, error) {
			switch {
			case strings.Contains(sql, "mo_table_rows(db, tbl)"):
				return []ExecResult{statsRet}, nil
			case strings.Contains(sql, "select count(*)"):
				countCalls++
				return nil, moerr.NewInternalErrorf(reqCtx, "count query should not be called, sql: %s", sql)
			default:
				return nil, moerr.NewInternalErrorf(reqCtx, "unexpected sql in test: %s", sql)
			}
		})
		defer execStub.Reset()

		convey.So(handleShowTableStatus(ses, ec, shv), convey.ShouldBeNil)
		convey.So(countCalls, convey.ShouldEqual, 0)
		convey.So(ses.data[0][3], convey.ShouldEqual, int64(11))
		convey.So(ses.data[0][4], convey.ShouldEqual, int64(11))
		convey.So(ses.data[0][5], convey.ShouldEqual, int64(121))
	})
}

func Test_checkModify(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	resolveFn := func(schemaName, tableName string, snapshot *plan.Snapshot, borrowOutput *plan.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
		if schemaName == "err_db" {
			return nil, nil, &moerr.Error{}
		}
		return nil, nil, nil
	}
	tests := []struct {
		node          *plan.Node
		expected_flag bool
		expected_err  bool
	}{
		{
			node:          &plan.Node{},
			expected_flag: false,
			expected_err:  false,
		},
		{
			node: &plan.Node{
				TableDef: &plan.TableDef{},
				ObjRef: &plan.ObjectRef{
					SchemaName: "err_db",
				},
			},
			expected_flag: true,
			expected_err:  true,
		},
		{
			node: &plan.Node{
				TableDef: &plan.TableDef{
					Name:    "test",
					TblId:   1,
					Version: 1,
				},
				ObjRef: &plan.ObjectRef{
					SchemaName: "test_db",
				},
			},
			expected_flag: true,
			expected_err:  false,
		},
		{
			node: &plan.Node{
				InsertCtx: &plan0.InsertCtx{},
			},
			expected_flag: true,
			expected_err:  false,
		},
		{
			node: &plan.Node{
				DeleteCtx: &plan0.DeleteCtx{},
			},
			expected_flag: true,
			expected_err:  false,
		},
		{
			node: &plan.Node{
				PreInsertCtx: &plan0.PreInsertCtx{},
			},
			expected_flag: true,
			expected_err:  false,
		},
	}

	flag, _ := checkModify(nil, resolveFn)
	assert.Equal(t, true, flag)

	for _, test := range tests {
		flag, err := checkModify(&plan.Plan{
			Plan: &plan.Plan_Query{
				Query: &plan.Query{
					Nodes: []*plan.Node{
						test.node,
					},
				},
			},
		}, resolveFn)
		assert.Equal(t, test.expected_flag, flag)
		if !test.expected_err {
			assert.Nil(t, err)
		}
	}
}

func TestCheckModifyRebindsViewMetadataUdf(t *testing.T) {
	queryPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{ViewMetadataDependsOnUdf: true}}}
	changed, err := checkModify(queryPlan, func(string, string, *plan.Snapshot, *plan.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
		t.Fatal("UDF-backed SHOW must rebind without relying on a table schema change")
		return nil, nil, nil
	})
	require.NoError(t, err)
	require.True(t, changed)
}

func TestCheckModifyValidatesCatalogDependencies(t *testing.T) {
	snapshot := &plan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: 42, LogicalTime: 7},
	}
	dependency := &plan.ObjectRef{
		SchemaName: "test_db",
		ObjName:    "test_view",
		Server:     3,
		Obj:        20,
		Snapshot:   snapshot,
	}
	queryPlan := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{CatalogDependencies: []*plan.ObjectRef{dependency}},
		},
	}

	for _, testCase := range []struct {
		name            string
		resolved        *plan.TableDef
		expectedChanged bool
	}{
		{
			name:            "unchanged",
			resolved:        &plan.TableDef{Version: 3, TblId: 20},
			expectedChanged: false,
		},
		{
			name:            "missing",
			expectedChanged: true,
		},
		{
			name:            "version changed",
			resolved:        &plan.TableDef{Version: 4, TblId: 20},
			expectedChanged: true,
		},
		{
			name:            "identity changed",
			resolved:        &plan.TableDef{Version: 3, TblId: 21},
			expectedChanged: true,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			changed, err := checkModify(queryPlan, func(
				databaseName string,
				tableName string,
				gotSnapshot *plan.Snapshot, borrowOutput *plan.TableResolution,
			) (*plan.ObjectRef, *plan.TableDef, error) {
				require.Equal(t, "test_db", databaseName)
				require.Equal(t, "test_view", tableName)
				require.Same(t, snapshot, gotSnapshot)
				return nil, testCase.resolved, nil
			})
			require.NoError(t, err)
			require.Equal(t, testCase.expectedChanged, changed)
		})
	}

	t.Run("subscription uses logical database", func(t *testing.T) {
		subscriptionDependency := &plan.ObjectRef{
			SchemaName:       "publisher_physical_db",
			SubscriptionName: "subscriber_alias",
			ObjName:          "scanless_view",
			Server:           3,
			Obj:              20,
		}
		subscriptionPlan := &plan.Plan{
			Plan: &plan.Plan_Query{
				Query: &plan.Query{CatalogDependencies: []*plan.ObjectRef{subscriptionDependency}},
			},
		}

		changed, err := checkModify(subscriptionPlan, func(
			databaseName string,
			tableName string,
			gotSnapshot *plan.Snapshot, borrowOutput *plan.TableResolution,
		) (*plan.ObjectRef, *plan.TableDef, error) {
			require.Equal(t, "subscriber_alias", databaseName)
			require.Equal(t, "scanless_view", tableName)
			require.Nil(t, gotSnapshot)
			return nil, &plan.TableDef{Version: 3, TblId: 20}, nil
		})
		require.NoError(t, err)
		require.False(t, changed)
	})
}

// testMysqlWriterWithError is a test mysql writer that can return error from ParseSendLongData
type testMysqlWriterWithError struct {
	*testMysqlWriter
	returnError error
}

func (fp *testMysqlWriterWithError) ParseSendLongData(ctx context.Context, proc *process.Process, stmt *PrepareStmt, data []byte, pos int) error {
	if fp.returnError != nil {
		return fp.returnError
	}
	return nil
}

func Test_parseStmtSendLongData(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("parseStmtSendLongData", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		// A packet without a statement id cannot be associated with a deferred error.
		convey.Convey("data length less than 4 bytes", func() {
			ses := newTestSession(t, ctrl)
			data := []byte{1, 2, 3} // only 3 bytes
			err := parseStmtSendLongData(ctx, ses, data)
			convey.So(err, convey.ShouldBeNil)
		})

		// An unknown statement id is silently discarded by this response-free command.
		convey.Convey("GetPrepareStmt returns error", func() {
			ses := newTestSession(t, ctrl)
			stmtID := uint32(123)
			data := make([]byte, 4, 19)
			binary.LittleEndian.PutUint32(data, stmtID)
			// Add some additional data
			data = append(data, []byte("additional data")...)

			err := parseStmtSendLongData(ctx, ses, data)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test case 3: Normal flow with IsCloudNonuser = false
		convey.Convey("normal flow with IsCloudNonuser false", func() {
			ses := newTestSession(t, ctrl)
			stmtID := uint32(456)
			stmtName := getPrepareStmtName(stmtID)

			// Create a prepare statement
			preStmt := &PrepareStmt{
				Name:           stmtName,
				Sql:            "SELECT ? FROM t",
				IsCloudNonuser: false,
			}
			ses.mu.Lock()
			if ses.prepareStmts == nil {
				ses.prepareStmts = make(map[string]*PrepareStmt)
			}
			ses.prepareStmts[stmtName] = preStmt
			ses.mu.Unlock()

			// Create test mysql writer
			sv, err := getSystemVariables("test/system_vars_config.toml")
			convey.So(err, convey.ShouldBeNil)
			pu := config.NewParameterUnit(sv, nil, nil, nil)
			ioses, err := NewIOSession(&testConn{}, pu, "")
			convey.So(err, convey.ShouldBeNil)
			testWriter := &testMysqlWriter{ioses: ioses}
			ses.respr = NewMysqlResp(testWriter)

			// Create data with stmtID
			data := make([]byte, 4, 21)
			binary.LittleEndian.PutUint32(data, stmtID)
			data = append(data, []byte("long data content")...)

			err = parseStmtSendLongData(ctx, ses, data)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test case 4: Normal flow with IsCloudNonuser = true
		convey.Convey("normal flow with IsCloudNonuser true", func() {
			ses := newTestSession(t, ctrl)
			stmtID := uint32(789)
			stmtName := getPrepareStmtName(stmtID)

			// Create a prepare statement with IsCloudNonuser = true
			preStmt := &PrepareStmt{
				Name:           stmtName,
				Sql:            "SELECT ? FROM t",
				IsCloudNonuser: true,
			}
			ses.mu.Lock()
			if ses.prepareStmts == nil {
				ses.prepareStmts = make(map[string]*PrepareStmt)
			}
			ses.prepareStmts[stmtName] = preStmt
			ses.mu.Unlock()

			// Create test mysql writer
			sv, err := getSystemVariables("test/system_vars_config.toml")
			convey.So(err, convey.ShouldBeNil)
			pu := config.NewParameterUnit(sv, nil, nil, nil)
			ioses, err := NewIOSession(&testConn{}, pu, "")
			convey.So(err, convey.ShouldBeNil)
			testWriter := &testMysqlWriter{ioses: ioses}
			ses.respr = NewMysqlResp(testWriter)

			// Create data with stmtID
			data := make([]byte, 4, 21)
			binary.LittleEndian.PutUint32(data, stmtID)
			data = append(data, []byte("long data content")...)

			err = parseStmtSendLongData(ctx, ses, data)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test case 5: ParseSendLongData returns error
		convey.Convey("ParseSendLongData returns error", func() {
			ses := newTestSession(t, ctrl)
			stmtID := uint32(999)
			stmtName := getPrepareStmtName(stmtID)

			// Create a prepare statement
			preStmt := &PrepareStmt{
				Name:           stmtName,
				Sql:            "SELECT ? FROM t",
				IsCloudNonuser: false,
			}
			ses.mu.Lock()
			if ses.prepareStmts == nil {
				ses.prepareStmts = make(map[string]*PrepareStmt)
			}
			ses.prepareStmts[stmtName] = preStmt
			ses.mu.Unlock()

			// Create test mysql writer that returns error
			expectedErr := moerr.NewInternalError(ctx, "parse send long data error")
			sv, err := getSystemVariables("test/system_vars_config.toml")
			convey.So(err, convey.ShouldBeNil)
			pu := config.NewParameterUnit(sv, nil, nil, nil)
			ioses, err := NewIOSession(&testConn{}, pu, "")
			convey.So(err, convey.ShouldBeNil)
			baseWriter := &testMysqlWriter{ioses: ioses}
			testWriter := &testMysqlWriterWithError{
				testMysqlWriter: baseWriter,
				returnError:     expectedErr,
			}
			ses.respr = NewMysqlResp(testWriter)

			// Create data with stmtID
			data := make([]byte, 4, 21)
			binary.LittleEndian.PutUint32(data, stmtID)
			data = append(data, []byte("long data content")...)

			err = parseStmtSendLongData(ctx, ses, data)
			convey.So(err, convey.ShouldBeNil)
			convey.So(preStmt.longDataErr, convey.ShouldEqual, expectedErr)
		})

		// Test case 6: Empty data after stmtID (only 4 bytes)
		convey.Convey("empty data after stmtID", func() {
			ses := newTestSession(t, ctrl)
			stmtID := uint32(111)
			stmtName := getPrepareStmtName(stmtID)

			// Create a prepare statement
			preStmt := &PrepareStmt{
				Name:           stmtName,
				Sql:            "SELECT ? FROM t",
				IsCloudNonuser: false,
			}
			ses.mu.Lock()
			if ses.prepareStmts == nil {
				ses.prepareStmts = make(map[string]*PrepareStmt)
			}
			ses.prepareStmts[stmtName] = preStmt
			ses.mu.Unlock()

			// Create test mysql writer
			sv, err := getSystemVariables("test/system_vars_config.toml")
			convey.So(err, convey.ShouldBeNil)
			pu := config.NewParameterUnit(sv, nil, nil, nil)
			ioses, err := NewIOSession(&testConn{}, pu, "")
			convey.So(err, convey.ShouldBeNil)
			testWriter := &testMysqlWriter{ioses: ioses}
			ses.respr = NewMysqlResp(testWriter)

			// Create data with only stmtID (4 bytes)
			data := make([]byte, 4)
			binary.LittleEndian.PutUint32(data, stmtID)

			err = parseStmtSendLongData(ctx, ses, data)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test case 7: Large stmtID
		convey.Convey("large stmtID", func() {
			ses := newTestSession(t, ctrl)
			stmtID := uint32(0xFFFFFFFF) // max uint32
			stmtName := getPrepareStmtName(stmtID)

			// Create a prepare statement
			preStmt := &PrepareStmt{
				Name:           stmtName,
				Sql:            "SELECT ? FROM t",
				IsCloudNonuser: false,
			}
			ses.mu.Lock()
			if ses.prepareStmts == nil {
				ses.prepareStmts = make(map[string]*PrepareStmt)
			}
			ses.prepareStmts[stmtName] = preStmt
			ses.mu.Unlock()

			// Create test mysql writer
			sv, err := getSystemVariables("test/system_vars_config.toml")
			convey.So(err, convey.ShouldBeNil)
			pu := config.NewParameterUnit(sv, nil, nil, nil)
			ioses, err := NewIOSession(&testConn{}, pu, "")
			convey.So(err, convey.ShouldBeNil)
			testWriter := &testMysqlWriter{ioses: ioses}
			ses.respr = NewMysqlResp(testWriter)

			// Create data with stmtID
			data := make([]byte, 4, 13)
			binary.LittleEndian.PutUint32(data, stmtID)
			data = append(data, []byte("test data")...)

			err = parseStmtSendLongData(ctx, ses, data)
			convey.So(err, convey.ShouldBeNil)
		})
	})
}

func TestRecordSessionDDL(t *testing.T) {
	ses := &Session{}
	record := func(stmt tree.Statement, queryPlan *plan0.Plan, err error) {
		recordSessionDDL(ses, &ExecCtx{
			stmt: stmt,
			cw:   &TxnComputationWrapper{plan: queryPlan},
		}, err)
	}

	record(&tree.Select{}, nil, nil)
	require.Equal(t, uint64(0), ses.getDDLVersion())

	record(&tree.AlterTable{}, &plan0.Plan{
		Plan: &plan0.Plan_Ddl{Ddl: &plan0.DataDefinition{DdlType: plan0.DataDefinition_ALTER_TABLE}},
	}, assert.AnError)
	require.Equal(t, uint64(0), ses.getDDLVersion())

	record(&tree.CreateTable{}, &plan0.Plan{
		Plan: &plan0.Plan_Ddl{Ddl: &plan0.DataDefinition{DdlType: plan0.DataDefinition_CREATE_TABLE}},
	}, nil)
	require.Equal(t, uint64(1), ses.getDDLVersion())

	record(&tree.AlterSequence{}, &plan0.Plan{
		Plan: &plan0.Plan_Ddl{Ddl: &plan0.DataDefinition{DdlType: plan0.DataDefinition_ALTER_SEQUENCE}},
	}, nil)
	require.Equal(t, uint64(2), ses.getDDLVersion())

	record(&tree.RestoreSnapShot{}, nil, nil)
	require.Equal(t, uint64(3), ses.getDDLVersion())

	record(&tree.RestorePitr{}, nil, nil)
	require.Equal(t, uint64(4), ses.getDDLVersion())

	record(&tree.CloneTable{}, nil, nil)
	require.Equal(t, uint64(5), ses.getDDLVersion())

	record(&tree.DataBranchDiff{}, nil, nil)
	require.Equal(t, uint64(5), ses.getDDLVersion())
}

func TestRecordSessionDDLPropagatesToUpstreamSession(t *testing.T) {
	ses := &Session{}
	backSes := &backSession{}
	backSes.upstream = ses

	recordSessionDDL(backSes, &ExecCtx{
		stmt: &tree.CreateTable{},
		cw: &TxnComputationWrapper{plan: &plan0.Plan{
			Plan: &plan0.Plan_Ddl{Ddl: &plan0.DataDefinition{
				DdlType: plan0.DataDefinition_CREATE_TABLE,
			}},
		}},
	}, nil)

	require.Equal(t, uint64(1), ses.getDDLVersion())
}

func TestDiscardedBackgroundTxnDDLPropagatesToUpstreamSession(t *testing.T) {
	ses := &Session{}
	backSes := &backSession{}
	backSes.upstream = ses

	advanceDDLVersionAfterDiscardedTxnDDL(backSes, true)

	require.Equal(t, uint64(1), ses.getDDLVersion())
}

func TestPlanChangesCatalog(t *testing.T) {
	require.True(t, planChangesCatalog(&plan0.Plan{
		Plan: &plan0.Plan_Ddl{Ddl: &plan0.DataDefinition{DdlType: plan0.DataDefinition_CREATE_TABLE}},
	}))
	require.False(t, planChangesCatalog(&plan0.Plan{
		Plan: &plan0.Plan_Ddl{Ddl: &plan0.DataDefinition{DdlType: plan0.DataDefinition_SHOW_TABLES}},
	}))
	require.False(t, planChangesCatalog(nil))
}

func TestFreshPreparedCloneStatement(t *testing.T) {
	clone := &tree.CloneTable{}
	clone.SrcTable.ObjectName = "src"
	clone.CreateTable.Table.ObjectName = "dst"

	cloneSQL := preparedCloneSQL(clone, "prepare_db")
	require.NotEmpty(t, cloneSQL)
	prepareStmt := &PrepareStmt{
		PrepareStmt: clone,
		cloneSQL:    cloneSQL,
	}

	first, owned, err := freshPreparedCloneStatement(context.Background(), prepareStmt)
	require.NoError(t, err)
	require.True(t, owned)
	defer first.Free()
	firstClone := first.(*tree.CloneTable)
	require.Equal(t, tree.Identifier("prepare_db"), firstClone.SrcTable.SchemaName)
	require.Equal(t, tree.Identifier("src"), firstClone.SrcTable.ObjectName)
	require.Equal(t, tree.Identifier("prepare_db"), firstClone.CreateTable.Table.SchemaName)
	require.Equal(t, tree.Identifier("dst"), firstClone.CreateTable.Table.ObjectName)

	firstClone.SrcTable.SchemaName = "execute_db"
	firstClone.CreateTable.Table.SchemaName = "execute_db"
	second, owned, err := freshPreparedCloneStatement(context.Background(), prepareStmt)
	require.NoError(t, err)
	require.True(t, owned)
	defer second.Free()
	require.NotSame(t, first, second)
	secondClone := second.(*tree.CloneTable)
	require.Equal(t, tree.Identifier("prepare_db"), secondClone.SrcTable.SchemaName)
	require.Equal(t, tree.Identifier("prepare_db"), secondClone.CreateTable.Table.SchemaName)

	require.Empty(t, preparedCloneSQL(&tree.Select{}, "prepare_db"))
}

func TestPreparedCloneSQLUsesRemappedDefaultDatabase(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	execCtx := newTestExecCtx(ctx, ctrl)
	execCtx.ses = ses
	execCtx.remapDb = map[string]string{"source_db": "remapped_db"}
	ses.GetTxnCompileCtx().SetExecCtx(execCtx)
	ses.GetTxnCompileCtx().SetDatabase("source_db")

	clone := &tree.CloneTable{}
	clone.SrcTable.ObjectName = "src"
	clone.CreateTable.Table.ObjectName = "dst"
	cloneSQL := preparedCloneSQL(clone, ses.GetTxnCompileCtx().DefaultDatabase())

	stmts, err := mysql.Parse(ctx, cloneSQL, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	defer stmts[0].Free()

	parsed := stmts[0].(*tree.CloneTable)
	require.Equal(t, tree.Identifier("remapped_db"), parsed.SrcTable.SchemaName)
	require.Equal(t, tree.Identifier("remapped_db"), parsed.CreateTable.Table.SchemaName)
	require.True(t, parsed.SrcTable.ExplicitSchema)
	require.True(t, parsed.CreateTable.Table.ExplicitSchema)
	require.Equal(t, "source_db", ses.GetTxnCompileCtx().GetDatabase())
}

func TestPreparedGroupConcatFloorCapturedWithoutPhysicalCompile(t *testing.T) {
	setSessionAlloc("", NewLeakCheckAllocator())
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	const sql = "prepare gc_floor from select /*+ SET_VAR(query_max_workers=1) */ group_concat('abcdef')"
	parsed, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer parsed.Free()
	ctrl := gomock.NewController(t)
	execCtx := newTestExecCtx(ctx, ctrl)
	runTestHandle("prepared GROUP_CONCAT floor without physical compile", t, func(ses *Session) error {
		execCtx.resper = ses.respr
		require.NoError(t, ses.SetSessionSysVar(ctx, "group_concat_max_len", int64(1024)))
		prepared, err := handlePrepareStmt(ses, execCtx, parsed.(*tree.PrepareStmt), sql)
		if err != nil {
			return err
		}
		require.Nil(t, prepared.compiles.first, "explicit placement must exercise uncached prepare")
		require.Equal(t, uint64(1024), prepared.groupConcatMaxLenFloor)
		require.NoError(t, ses.SetSessionSysVar(ctx, "group_concat_max_len", int64(5)))
		require.Equal(t, uint64(1024), prepared.groupConcatMaxLenFloor, "the logical prepared owner retains its original floor")
		return nil
	})
}

func TestWriteExplainJSONMalformedLiteralHasNoResult(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	query := &plan0.Query{
		StmtType: plan0.Query_SELECT,
		Nodes: []*plan0.Node{{NodeId: 0, NodeType: plan0.Node_PROJECT,
			ProjectList: []*plan0.Expr{{Expr: &plan0.Expr_Vec{Vec: &plan0.LiteralVec{Data: []byte{1, 2, 3}}}}}}},
		Steps: []int32{0},
	}
	stmt := tree.NewExplainStmt(&tree.Select{}, "json")
	stmt.Options = []tree.OptionElem{{Name: tree.FormatOption, Value: "json"}}
	err := writeExplainResult(context.Background(), ses, stmt,
		&plan0.Plan{Plan: &plan0.Plan_Query{Query: query}},
		&explain.ExplainOptions{Format: explain.EXPLAIN_FORMAT_JSON}, "", nil)
	require.Error(t, err)
	require.Equal(t, uint64(0), ses.GetMysqlResultSet().GetRowCount())
	require.Equal(t, uint64(0), ses.GetMysqlResultSet().GetColumnCount())
}

func TestOrdinaryCacheStatsAdmissionUsesGenerationBaseline(t *testing.T) {
	for _, tc := range []struct {
		name, sql     string
		rows          float64
		rebuild       bool
		expiredDomain bool
	}{
		{"minor point growth", "select n_name from nation where n_nationkey=1", 129, false, false},
		{"material point growth", "select n_name from nation where n_nationkey=1", 256, true, false},
		{"expired key domain", "select n_name from nation", 128, true, true},
		{"stable range", "select n_name from nation where n_nationkey>=1", 128, false, false},
		{"minor range growth", "select n_name from nation where n_nationkey>=1", 129, false, false},
		{"material range growth", "select n_name from nation where n_nationkey>=1", 256, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := plan.NewMockCompilerContext(false, newPlanTestProcess(t))
			ctx := &preparedStatsTestCompiler{preparedTestCompiler: &preparedTestCompiler{CompilerContext: base, proc: base.GetProcess()}, stats: &pbstats.StatsInfo{TableCnt: 128}}
			ses, prepared, initialCW, ec := newPreparedExecuteEnvForSQLWithCompilerContext(t, 229, tc.sql, ctx)
			defer prepared.Close()
			defer initialCW.Free()
			ses.SetDatabaseName("tpch")
			ses.GetTxnCompileCtx().SetDatabase("tpch")
			defer ses.GetTxnCompileCtx().Close()
			_, table, err := base.Resolve("tpch", "nation", nil, nil)
			require.NoError(t, err)
			installStatsAdmissionStorage(t, ses, table, func() *pbstats.StatsInfo { return ctx.stats })
			stmts, err := mysql.Parse(ec.reqCtx, tc.sql, 1)
			require.NoError(t, err)
			cached, err := plan.BuildPlan(ctx, stmts[0], false, nil)
			require.NoError(t, err)
			// Supply a real captured stats count, rather than relying on the TPCH
			// mock's default estimate, and keep the schema/snapshot checks active.
			for _, node := range cached.GetQuery().Nodes {
				if node.NodeType == plan0.Node_TABLE_SCAN {
					node.Stats.TableCnt = 128
				}
			}
			input := &UserInput{sql: tc.sql}
			input.genHash()
			if tc.expiredDomain {
				// The mock workspace cannot confirm an old analyzed snapshot.
				compiler := ses.GetTxnCompileCtx()
				compiler.tcw = initialCW
				compiler.RecordJoinDomain(plan.JoinDomainDependency{})
				ses.cachePlanWithSnapshotsAndStatsVersions(input.getHash(), stmts, []*plan0.Plan{cached},
					[]timestamp.Timestamp{{}}, []planStatsDependencies{initialCW.statsDeps})
			} else {
				ses.cachePlan(input.getHash(), stmts, []*plan0.Plan{cached})
			}
			defer ses.cleanCache()
			ec.input = input
			cws, err := GetComputationWrapper(ec, "tpch", "root", nil, ses.GetProc(), ses)
			require.NoError(t, err)
			require.Len(t, cws, 1)
			cw := cws[0].(*TxnComputationWrapper)
			defer cw.Free()
			require.Same(t, cached, cw.Plan())
			require.True(t, cw.planGenerationReused)
			ec.cw, ec.cws, ec.stmt = cw, cws, cw.GetAst()
			ctx.stats.TableCnt = tc.rows
			// Validate the real admission phase before Compile. The storage mock
			// cannot execute a pipeline, and metadata is published only during Run.
			require.NoError(t, checkCachedStatementPlan(ses, ec))
			compiled, err := cw.Compile(ec, ses.GetOutputCallback(ec))
			require.NoError(t, err)
			defer compiled.(*compile.Compile).Release()
			if tc.rebuild {
				require.NotSame(t, cached, cw.Plan())
				require.False(t, cw.planGenerationReused)
				require.False(t, ses.isCached(input.getHash()))
			} else {
				require.Same(t, cached, cw.Plan())
				require.True(t, cw.planGenerationReused)
				require.True(t, ses.isCached(input.getHash()))
			}
		})
	}
}

func TestRecordStatementUTF8(t *testing.T) {
	ctx := context.Background()
	oldPu := getPuIfPresent("")
	sv := &config.FrontendParameters{}
	sv.SetDefaultValues()
	setPu("", config.NewParameterUnit(sv, nil, nil, nil))
	defer setPu("", oldPu)
	provider := motrace.GetTracerProvider()
	enabled := provider.IsEnable()
	provider.SetEnable(true)
	defer provider.SetEnable(enabled)
	// Keep the real producer and row serializer; only asynchronous delivery is stubbed.
	sink := gostub.Stub(&motrace.ReportStatement, func(context.Context, *motrace.StatementInfo) error { return nil })
	defer sink.Reset()
	for _, tc := range []struct {
		name, text, want string
		params           []string
		nullIndex        int
		limit            int
	}{
		{"Chinese", strings.Repeat("你", 400), strings.Repeat("你", 341) + "...", nil, -1, 1024},
		{"emoji", "a" + strings.Repeat("😀", 300), "a" + strings.Repeat("😀", 255) + "...", nil, -1, 1024},
		{"ASCII", strings.Repeat("x", 1100), strings.Repeat("x", 1024) + "...", nil, -1, 1024},
		{"malformed comment", "SELECT 1 /* \xff */", "SELECT 1 /* ? */", nil, -1, 1024},
		{"malformed line comment", "SELECT 1 -- \xff\n", "SELECT 1 -- ?\n", nil, -1, 1024},
		{"malformed literal", "SELECT 'a\xffb'", "SELECT 'a?b'", nil, -1, 1024},
		{"partial rune comment", "SELECT 1 /* \xe4\xbd */", "SELECT 1 /* ?? */", nil, -1, 1024},
		{"binary parameter", "select ?", "x'fffe'", []string{"\xff\xfe"}, -1, 1024},
		{"mixed parameters", "select ?, ?, ?, ?", "你😀 ; NULL ;  ; 42", []string{"你😀", "", "", "42"}, 1, 1024},
		{"long Unicode parameter", "select ?", strings.Repeat("你😀", 300), []string{strings.Repeat("你😀", 300)}, -1, 1024},
		{"long binary parameter", "select ?", "x'" + strings.Repeat("ff", 2048) + "'", []string{strings.Repeat("\xff", 2048)}, -1, 1024},
		{"exact empty parameter", "select ?", "", []string{""}, -1, len("execute utf8_query // select ? ; ")},
		{"one byte overflow", "select ?", "a", []string{"a"}, -1, len("execute utf8_query // select ? ; ")},
		{"limit before parameters", strings.Repeat("x", 1100), "x'fffe'", []string{"\xff\xfe"}, -1, 1024},
		{"hex opening cut", "select ?", "x'fffe'", []string{"\xff\xfe"}, -1, len("execute utf8_query // select ? ; x")},
		{"hex odd digit cut", "select ?", "x'fffe'", []string{"\xff\xfe"}, -1, len("execute utf8_query // select ? ; x'f")},
		{"unlimited parameter", "select ?", "你😀", []string{"你😀"}, -1, -1},
		{"zero parameter budget", "select ?", "x'fffe'", []string{"\xff\xfe"}, -1, 0},
		{"negative parameter budget", "select ?", "x'fffe'", []string{"\xff\xfe"}, -1, -2},
	} {
		sv.LengthOfQueryPrinted = int64(tc.limit)
		for _, path := range []string{"environment", "ordinary AST", "prepared"} {
			if tc.params != nil && path != "prepared" {
				continue
			}
			t.Run(tc.name+"/"+path, func(t *testing.T) {
				ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
				defer ses.Close()
				env := tc.text
				var cw ComputationWrapper
				want := tc.want
				if path != "environment" {
					ctrl := gomock.NewController(t)
					mock := mock_frontend.NewMockComputationWrapper(ctrl)
					mock.EXPECT().GetUUID().Return(make([]byte, 16))
					if path == "prepared" {
						const name = "utf8_query"
						prepared := &PrepareStmt{Name: name, Sql: tc.text}
						if tc.params != nil {
							proc := testutil.NewProc(t)
							prepared.proc = proc
							prepared.params = vector.NewVec(types.T_text.ToType(), proc.Mp())
							prepared.paramsMP = proc.Mp()
							defer prepared.Close()
							for i, value := range tc.params {
								require.NoError(t, vector.AppendBytes(prepared.params, []byte(value), i == tc.nullIndex, proc.Mp()))
							}
						}
						require.NoError(t, ses.SetPrepareStmt(ctx, name, prepared))
						mock.EXPECT().GetAst().Return(&tree.Select{})
						mock.EXPECT().BinaryExecute().Return(true, name)
						env = "execute utf8_query"
						preparedText := tc.text
						if !utf8.ValidString(tc.text) {
							preparedText = tc.want
						}
						expanded := env + " // " + strings.TrimSpace(preparedText) + " ; "
						if tc.params != nil {
							expanded += tc.want
						}
						cut := 0
						for offset, r := range expanded {
							if end := offset + utf8.RuneLen(r); end <= tc.limit {
								cut = end
							} else {
								break
							}
						}
						want = expanded
						if tc.limit == 0 || tc.limit < -1 {
							want = ""
						}
						if tc.limit > 0 && len(expanded) > tc.limit {
							want = expanded[:cut] + "..."
						}
					} else {
						mock.EXPECT().GetAst().Return(&tree.Select{})
						mock.EXPECT().BinaryExecute().Return(false, "")
					}
					cw = mock
				}
				statementCtx, err := RecordStatement(ctx, ses, nil, cw, time.Now(), env, constant.ExternSql, true)
				require.NoError(t, err)
				stmt := ses.tStmt
				require.NotNil(t, stmt)
				row := motrace.SingleStatementTable.GetRow(ctx)
				defer func() {
					stmt.EndStatement(statementCtx, nil, 1, 0, 0)
					stmt.FillRow(ctx, row)
					row.Free()
					stmt.Free()
					ses.SetTStmt(nil)
				}()
				require.Equal(t, want, ses.GetSqlOfStmt())
				require.Equal(t, want, string(stmt.Statement))
				require.True(t, utf8.Valid(stmt.Statement))
				if tc.params != nil {
					prepared, err := ses.GetPrepareStmt(ctx, "utf8_query")
					require.NoError(t, err)
					for i, value := range tc.params {
						require.Equal(t, value, prepared.params.GetStringAt(i))
						require.Equal(t, i == tc.nullIndex, prepared.params.GetNulls().Contains(uint64(i)))
					}
				}
				stmt.EndStatement(statementCtx, nil, 1, 0, 0)
				stmt.FillRow(ctx, row)
				for i, col := range motrace.SingleStatementTable.Columns {
					if col.Name == "statement" {
						require.Equal(t, want, row.ToStrings()[i])
					}
				}
			})
		}
	}
	for _, tc := range []struct{ name, raw, want string }{
		{"malformed", "SELECT FROM /* \xff */", "SELECT FROM /* ? */"},
		{"long Chinese cut", "SELECT FROM /* " + strings.Repeat("你", 400) + " */", "SELECT FROM /* " + strings.Repeat("你", (1024-len("SELECT FROM /* "))/3) + "..."},
		{"long Chinese aligned", "SELECT FROM /*aa" + strings.Repeat("你", 400) + " */", "SELECT FROM /*aa" + strings.Repeat("你", (1024-len("SELECT FROM /*aa"))/3) + "..."},
	} {
		t.Run("parse error/"+tc.name, func(t *testing.T) {
			sv.LengthOfQueryPrinted = 1024
			ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
			defer ses.Close()
			raw := tc.raw
			_, parseErr := parsers.Parse(ctx, dialect.MYSQL, raw, 1)
			require.Error(t, parseErr)
			require.True(t, utf8.ValidString(parseErr.Error()))
			recordErr := moerr.NewParseError(ctx, parseErr.Error())
			ses.beginResponseAccounting()
			statementCtx, err := RecordParseErrorStatement(ctx, ses, nil, time.Now(), []string{raw}, nil, parseErr)
			require.NoError(t, err)
			stmt := ses.tStmt
			require.NotNil(t, stmt)
			row := motrace.SingleStatementTable.GetRow(ctx)
			defer func() {
				ses.finishResponseAccounting(statementCtx, parseErr, true)
				stmt.FillRow(ctx, row)
				row.Free()
				stmt.Free()
				ses.SetTStmt(nil)
			}()
			ses.finishResponseAccounting(statementCtx, parseErr, true)
			require.Equal(t, motrace.StatementStatusFailed, stmt.Status)
			require.Equal(t, tc.want, ses.GetSqlOfStmt())
			require.Equal(t, tc.want, string(stmt.Statement))
			stmt.FillRow(ctx, row)
			for i, col := range motrace.SingleStatementTable.Columns {
				switch col.Name {
				case "statement":
					require.Equal(t, tc.want, row.ToStrings()[i])
				case "error":
					require.Equal(t, recordErr.Error(), row.ToStrings()[i])
					require.True(t, utf8.ValidString(row.ToStrings()[i]))
				case "status":
					require.Equal(t, "Failed", row.ToStrings()[i])
				case "err_code":
					require.Equal(t, fmt.Sprintf("%d", moerr.ErrParseError), row.ToStrings()[i])
				}
			}
		})
	}
}

func TestPreparedCTASCompileRetryPreservesNamesAndParameters(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ses.SetSql("execute ctas_retry")
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "create table tpch.ctas_retry as select a + ? as value, a + 1 from select_test.bind_select", 1)
	require.NoError(t, err)
	defer stmt.Free()
	compiler := plan.NewMockCompilerContext(true, newPlanTestProcess(t))
	compiler.SetContext(ctx)
	proc := compiler.GetProcess()
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	defer func() { proc.SetPrepareParams(nil); params.Free(proc.Mp()) }()
	require.NoError(t, vector.AppendBytes(params, []byte("2"), false, proc.Mp()))
	proc.SetPrepareParams(params)
	originalSource := tree.String(stmt.(*tree.CreateTable).AsSource, dialect.MYSQL)
	for _, value := range []int64{2, 7, 2} {
		require.NoError(t, vector.SetStringAt(params, 0, fmt.Sprint(value), proc.Mp()))
		retry := newPreparedExecutionRetry([]any{plan.ParamValue{Value: value}})
		got, err := buildPlanForCompileRetry(ctx, ses, compiler, stmt, false, retry, nil)
		require.NoError(t, err)
		require.Empty(t, queryParamPositions(got.GetDdl().Query))
		cols := got.GetDdl().GetCreateTable().TableDef.Cols
		require.Equal(t, "value", cols[0].Name)
		require.Equal(t, "a + 1", cols[1].Name)
		require.Equal(t, originalSource, tree.String(stmt.(*tree.CreateTable).AsSource, dialect.MYSQL))
		// Specialization retains each supplied value, rather than freezing the first retry.
		require.Contains(t, got.GetDdl().Query.String(), fmt.Sprintf("sval:%q", fmt.Sprint(value)))
	}
}

func TestTemporalCacheCancelledAfterDependencyCheckKeepsGeneration(t *testing.T) {
	base := plan.NewMockCompilerContext(false, newPlanTestProcess(t))
	ctx := &preparedStatsTestCompiler{preparedTestCompiler: &preparedTestCompiler{CompilerContext: base, proc: base.GetProcess()}, stats: &pbstats.StatsInfo{TableCnt: 128}}
	const sql = "select n_name from nation where n_nationkey=1"
	ses, prepared, initialCW, ec := newPreparedExecuteEnvForSQLWithCompilerContext(t, 31619, sql, ctx)
	defer prepared.Close()
	defer initialCW.Free()
	ses.SetDatabaseName("tpch")
	ses.GetTxnCompileCtx().SetDatabase("tpch")
	defer ses.GetTxnCompileCtx().Close()
	_, table, err := base.Resolve("tpch", "nation", nil, nil)
	require.NoError(t, err)
	runCtx, cancel := context.WithCancelCause(ec.reqCtx)
	defer cancel(nil)
	cause := fmt.Errorf("stop after dependency validation")
	observations := 0
	installStatsAdmissionStorage(t, ses, table, func() *pbstats.StatsInfo {
		observations++
		cancel(cause)
		return ctx.stats
	})
	stmts, err := mysql.Parse(ec.reqCtx, sql, 1)
	require.NoError(t, err)
	cached, err := plan.BuildPlan(ctx, stmts[0], false, nil)
	require.NoError(t, err)
	for _, node := range cached.GetQuery().Nodes {
		if node.NodeType == plan0.Node_TABLE_SCAN {
			node.Stats.TableCnt = 128
		}
	}
	input := &UserInput{sql: sql}
	input.genHash()
	ses.cachePlan(input.getHash(), stmts, []*plan0.Plan{cached})
	defer ses.cleanCache()
	ec.input = input
	cws, err := GetComputationWrapper(ec, "tpch", "root", nil, ses.GetProc(), ses)
	require.NoError(t, err)
	require.Len(t, cws, 1)
	cw := cws[0].(*TxnComputationWrapper)
	defer cw.Free()
	ec.cw, ec.cws, ec.stmt, ec.reqCtx = cw, cws, cw.GetAst(), runCtx
	ec.proc = cw.proc
	ses.GetTxnCompileCtx().SetExecCtx(ec)
	originalAST := cw.GetAst()
	err = checkCachedStatementPlan(ses, ec)
	require.Same(t, cause, err)
	require.Positive(t, observations, "ordinary stats admission is reached after dependency validation")
	require.True(t, ses.isCached(input.getHash()), "stale rebuilding starts by removing this entry, before parsing")
	require.Same(t, cached, cw.Plan())
	require.Same(t, originalAST, cw.GetAst())
}

// A prepared SHOW VARIABLES keeps its ? markers in the stored AST. EXECUTE
// installs that execution's parameter source bindings on the statement
// wrapper, and the ordinary frontend predicate evaluator resolves the marker
// shapes it supports -- comparisons, BETWEEN ranges, LIKE ESCAPE -- with the
// current execution's values. Rebinding a stored statement resolves new
// rows, a miss or SQL NULL selects no rows, ordinary statements keep the
// binder's marker gate, markers beyond the installed bindings fail on the
// explicit bound slot count, and the stored AST still carries its original
// markers afterward.
func TestShowVariablesWherePreparedMarker(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newSes(nil, ctrl)
	ec := newTestExecCtx(ctx, ctrl)
	ec.proc = ses.proc

	parse := func(sql string) *tree.ShowVariables {
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		showVars, ok := stmt.(*tree.ShowVariables)
		require.True(t, ok)
		require.NotNil(t, showVars.Where)
		return showVars
	}

	// textParam is what SQL EXECUTE ... USING installs for a user variable:
	// a text-transported value carrying its session source type.
	textParam := func(v any) plan.ParamValue {
		return plan.ParamValue{Value: v, HasSourceType: true, SourceType: types.T_text.ToType()}
	}

	// show executes one prepared statement through the per-execution state
	// the EXECUTE machinery installs for a queryless frontend SHOW: the
	// process parameter vector, the source bindings with their explicit slot
	// count, and the typed per-slot parameters the expression executor
	// consumes.
	show := func(ps *PrepareStmt, cw *TxnComputationWrapper, vars *tree.ShowVariables, values ...plan.ParamValue) error {
		vec := vector.NewVec(types.T_text.ToType(), ses.proc.Mp())
		for _, pv := range values {
			isNull := pv.Value == nil
			payload := []byte("")
			if !isNull {
				switch v := pv.Value.(type) {
				case string:
					payload = []byte(v)
				case []byte:
					payload = v
				default:
					t.Fatalf("unsupported value %T", pv.Value)
				}
			}
			require.NoError(t, vector.AppendBytes(vec, payload, isNull, ses.proc.Mp()))
		}
		ses.proc.SetPrepareParams(vec)
		raw := make([]any, len(values))
		for i := range values {
			raw[i] = values[i]
		}
		bindings, err := preparedExecutionBindingsInto(ctx, &ps.bindings, raw, nil, nil)
		if err != nil {
			return err
		}
		if err := installTypedPrepareParams(ses.proc, bindings, &ps.typedParams); err != nil {
			return err
		}
		cw.paramVals = raw
		ses.SetMysqlResultSet(&MysqlResultSet{})
		return doShowVariables(ses, ec, vars)
	}

	rows := func() [][]any {
		return ses.GetMysqlResultSet().Data
	}

	// One prepared handle owns one wrapper and one PrepareStmt, exactly as
	// EXECUTE installs it; every execution re-installs the current values.
	ps := &PrepareStmt{}
	cw := &TxnComputationWrapper{preparedStmt: ps}
	ec.cw = cw

	varsCmp := parse("show variables where Variable_name = ?")
	require.NoError(t, show(ps, cw, varsCmp, textParam("autocommit")))
	first := rows()
	require.Len(t, first, 1)
	require.Equal(t, "autocommit", first[0][0])

	// Rebinding the same stored statement resolves the new value: no stale
	// filter from the previous execution.
	require.NoError(t, show(ps, cw, varsCmp, textParam("max_allowed_packet")))
	second := rows()
	require.Len(t, second, 1)
	require.Equal(t, "max_allowed_packet", second[0][0])

	require.NoError(t, show(ps, cw, varsCmp, textParam("no_such_variable_zz9")))
	require.Empty(t, rows())

	// SQL NULL follows the existing SHOW predicate contract and selects no rows.
	require.NoError(t, show(ps, cw, varsCmp, textParam(nil)))
	require.Empty(t, rows())

	// An ordinary statement has no EXECUTE installation: the binder's marker
	// gate rejects ? exactly as before the prepared improvements.
	ec.cw = nil
	ses.proc.SetPrepareParams(nil)
	ses.SetMysqlResultSet(&MysqlResultSet{})
	err := doShowVariables(ses, ec, varsCmp)
	require.Error(t, err)
	require.ErrorContains(t, err, "only prepare statement can use ? expr")

	// A BETWEEN range keeps both markers in the stored AST and binds both.
	psRange := &PrepareStmt{}
	cwRange := &TxnComputationWrapper{preparedStmt: psRange}
	ec.cw = cwRange
	varsRange := parse("show variables where Variable_name between ? and ?")
	require.NoError(t, show(psRange, cwRange, varsRange, textParam("autocommit"), textParam("autocommit")))
	betweenRows := rows()
	require.Len(t, betweenRows, 1)
	require.Equal(t, "autocommit", betweenRows[0][0])

	// A parametrized ESCAPE now follows the engine's execute-time constant
	// specialization: the bound value reaches the like runtime as the same
	// constant the plan-level fill materializes, so a valid escape returns
	// the row exactly like the literal form, a different rebind changes the
	// pattern match on the same stored AST and handle, and a genuinely
	// invalid multi-character escape still fails the engine's existing
	// escape validation before a later valid rebind succeeds again.
	psEsc := &PrepareStmt{}
	cwEsc := &TxnComputationWrapper{preparedStmt: psEsc}
	ec.cw = cwEsc
	varsEsc := parse("show variables where Variable_name like 'auto!commit' escape ?")
	require.NoError(t, show(psEsc, cwEsc, varsEsc, textParam("!")))
	escRows := rows()
	require.Len(t, escRows, 1)
	require.Equal(t, "autocommit", escRows[0][0])

	// Another escape bound on the same handle unescapes nothing: no row.
	require.NoError(t, show(psEsc, cwEsc, varsEsc, textParam("/")))
	require.Empty(t, rows())

	err = show(psEsc, cwEsc, varsEsc, textParam("##"))
	require.Error(t, err)
	require.ErrorContains(t, err, "Incorrect arguments to ESCAPE")

	require.NoError(t, show(psEsc, cwEsc, varsEsc, textParam("!")))
	require.Len(t, rows(), 1)

	// A strongly typed non-ESCAPE operand keeps its typed ParamRef execution:
	// only the constant-required ESCAPE operand is specialized, so the chosen
	// ABS overload still reads the bound scalar type and the row matches the
	// direct literal control. The SQL EXECUTE carrier transmits the value as
	// text while the variable's SourceType owns the type, exactly as the
	// runtime diagnostic that exposed the all-position rewrite.
	psAbs := &PrepareStmt{}
	cwAbs := &TxnComputationWrapper{preparedStmt: psAbs}
	ec.cw = cwAbs
	varsAbs := parse("show variables where Variable_name = 'autocommit' and abs(?) = 7")
	typedNeg := plan.ParamValue{
		Value: "-7", HasSourceType: true, SourceType: types.T_int64.ToType(),
	}
	require.NoError(t, show(psAbs, cwAbs, varsAbs, typedNeg))
	absRows := rows()
	require.Len(t, absRows, 1)
	require.Equal(t, "autocommit", absRows[0][0])

	// Markers nested inside the ESCAPE operand keep their bound scalar type:
	// the operand folds to the same constant the direct literal form produces,
	// so the chosen ABS overload still reads an integer and the witness row
	// matches, on the same stored AST and handle as the simple escape case.
	psEscNeg := &PrepareStmt{}
	cwEscNeg := &TxnComputationWrapper{preparedStmt: psEscNeg}
	ec.cw = cwEscNeg
	varsEscNeg := parse("show variables where Variable_name like 'max!_allowed!_packet' escape substring('!/', abs(?), 1)")
	typedNegEsc := plan.ParamValue{
		Value: "-1", HasSourceType: true, SourceType: types.T_int64.ToType(),
	}
	require.NoError(t, show(psEscNeg, cwEscNeg, varsEscNeg, typedNegEsc))
	negEscRows := rows()
	require.Len(t, negEscRows, 1)
	require.Equal(t, "max_allowed_packet", negEscRows[0][0])

	// The same evaluator binds the direct literal escape and returns the row.
	ec.cw = nil
	ses.proc.SetPrepareParams(nil)
	ses.SetMysqlResultSet(&MysqlResultSet{})
	require.NoError(t, doShowVariables(ses, ec, parse("show variables where Variable_name like 'autocommit' escape '!'")))
	literalRows := rows()
	require.Len(t, literalRows, 1)
	require.Equal(t, "autocommit", literalRows[0][0])

	// Markers beyond the installed bindings fail on the explicit bound slot
	// count instead of reading a foreign slot.
	psShort := &PrepareStmt{}
	cwShort := &TxnComputationWrapper{preparedStmt: psShort}
	ec.cw = cwShort
	err = show(psShort, cwShort, varsRange, textParam("autocommit"))
	require.Error(t, err)
	require.ErrorContains(t, err, "prepared parameter ordinal 2 has no source binding")
	ec.cw = nil

	// The stored ASTs were never rewritten: their markers survive execution.
	cmp, ok := varsCmp.Where.Expr.(*tree.ComparisonExpr)
	require.True(t, ok)
	_, isMarker := cmp.Right.(*tree.ParamExpr)
	require.True(t, isMarker)
	_, isRange := varsRange.Where.Expr.(*tree.RangeCond)
	require.True(t, isRange)
	escComparison, ok := varsEsc.Where.Expr.(*tree.ComparisonExpr)
	require.True(t, ok)
	_, escMarker := escComparison.Escape.(*tree.ParamExpr)
	require.True(t, escMarker)
}

func TestShowLikeEscapedWildcards(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newSes(nil, ctrl)
	ec := newTestExecCtx(ctx, ctrl)
	ec.proc = ses.proc
	originalMode, err := ses.GetSessionSysVar("sql_mode")
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", originalMode))
	})

	rows := func(sql string) [][]interface{} {
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
		require.NoError(t, err, sql)
		ses.SetMysqlResultSet(&MysqlResultSet{})
		switch st := stmt.(type) {
		case *tree.ShowVariables:
			require.NoError(t, doShowVariables(ses, ec, st), sql)
		case *tree.ShowCollation:
			require.NoError(t, handleShowCollation(ses, ec, st), sql)
		default:
			t.Fatalf("%s: unexpected statement %T", sql, stmt)
		}
		return ses.GetMysqlResultSet().Data
	}

	cases := []struct {
		sql, name                    string
		wantDefault, wantNoBackslash []string
	}{
		{`show variables like 'max\_allowed\_packet'`, "session escaped underscore", []string{"max_allowed_packet"}, []string{}},
		{`show variables like 'max_allowed_packet'`, "session ordinary exact", []string{"max_allowed_packet"}, []string{"max_allowed_packet"}},
		{`show collation like 'utf8mb4\_bin'`, "collation escaped underscore", []string{"utf8mb4_bin"}, []string{}},
		{`show collation like '%4\_bin'`, "prior-percent backtracking", []string{"utf8mb4_bin"}, []string{}},
		{`show collation like 'utf8mb4\%'`, "escaped percent nonmatch", []string{}, []string{}},
		{`show collation like 'utf8mb4\_bix'`, "escaped underscore nonmatch", []string{}, []string{}},
		{`show collation like 'utf8mb4%'`, "ordinary percent", []string{"utf8mb4_0900_ai_ci", "utf8mb4_bin", "utf8mb4_general_ci", "utf8mb4_unicode_ci"}, []string{"utf8mb4_0900_ai_ci", "utf8mb4_bin", "utf8mb4_general_ci", "utf8mb4_unicode_ci"}},
		{`show collation`, "no LIKE", []string{"binary", "utf8_bin", "utf8_general_ci", "utf8_unicode_ci", "utf8mb4_0900_ai_ci", "utf8mb4_bin", "utf8mb4_general_ci", "utf8mb4_unicode_ci"}, []string{"binary", "utf8_bin", "utf8_general_ci", "utf8_unicode_ci", "utf8mb4_0900_ai_ci", "utf8mb4_bin", "utf8mb4_general_ci", "utf8mb4_unicode_ci"}},
	}
	for _, mode := range []string{"", "NO_BACKSLASH_ESCAPES", ""} {
		require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", mode))
		for _, tc := range cases {
			gotRows := rows(tc.sql)
			gotNames := make([]string, 0, len(gotRows))
			for _, row := range gotRows {
				gotNames = append(gotNames, row[0].(string))
			}
			want := tc.wantDefault
			if mode == "NO_BACKSLASH_ESCAPES" {
				want = tc.wantNoBackslash
			}
			require.Equal(t, want, gotNames, "%s in mode %q", tc.name, mode)
		}
	}
}

// The WHERE condition of SHOW VARIABLES and SHOW COLLATION is a SQL
// predicate: an untyped NULL or a false number selects no rows, a true
// number selects every row, as in a query's WHERE.
func TestShowWhereConditionIsPredicate(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newSes(nil, ctrl)
	ec := newTestExecCtx(ctx, ctrl)
	ec.proc = ses.proc

	rows := func(sql string) uint64 {
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
		require.NoError(t, err, sql)
		ses.SetMysqlResultSet(&MysqlResultSet{})
		switch st := stmt.(type) {
		case *tree.ShowVariables:
			require.NoError(t, doShowVariables(ses, ec, st), sql)
		case *tree.ShowCollation:
			require.NoError(t, handleShowCollation(ses, ec, st), sql)
		default:
			t.Fatalf("%s: unexpected statement %T", sql, stmt)
		}
		return ses.GetMysqlResultSet().GetRowCount()
	}
	for _, show := range []string{"show variables", "show collation"} {
		all := rows(show)
		require.Positive(t, all, show)
		for _, cond := range []string{"null", "0", "0.0", "null and 1"} {
			require.Zero(t, rows(show+" where "+cond), "%s where %s", show, cond)
		}
		for _, cond := range []string{"1", "2.5", "true", "null or 1"} {
			require.Equal(t, all, rows(show+" where "+cond), "%s where %s", show, cond)
		}
	}
	require.Equal(t, uint64(1), rows("show variables where variable_name = 'interactive_timeout'"))
	require.Equal(t, uint64(1), rows("show collation where collation = 'utf8mb4_bin'"))
}

func TestUseAccountKeepsLogin(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &internalProtocol{}, nil)
	defer ses.Close()
	login := &TenantInfo{Tenant: sysAccountName, User: dumpName, UserID: dumpID, DefaultRole: moAdminRoleName}
	ses.SetTenantInfo(login)
	proc := &process.Process{Base: &process.BaseProcess{}}
	ses.executionAccount.Store(&executionAccount{id: 42, name: "ua"})
	refreshStatementScopedSessionInfo(ses, proc)
	require.Equal(t, uint32(42), ses.executionAccountID(sysAccountID))
	require.Equal(t, "ua", ses.GetTenantName())
	require.Equal(t, "ua", proc.Base.SessionInfo.Account)
	require.Same(t, login, ses.GetTenantInfo())
	require.Equal(t, sysAccountName, ses.GetTenantInfo().GetTenant())
	require.Equal(t, dumpName, proc.Base.SessionInfo.User)
	ses.executionAccount.Store(nil)
	refreshStatementScopedSessionInfo(ses, proc)
	require.Equal(t, sysAccountName, proc.Base.SessionInfo.Account)
	require.Zero(t, ses.GetAccountId())
}

func TestUseAccountClientOnly(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	setPu("", pu)
	ses := NewSession(ctx, "", &internalProtocol{}, nil)
	defer ses.Close()
	ses.SetCmd(COM_QUERY)
	ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, User: rootName, UserID: rootID})
	exec := &ExecCtx{reqCtx: ctx, clientSQLRequest: true, input: &UserInput{}}
	require.Error(t, handleUseAccount(ses, exec, sysAccountName))
	ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, User: dumpName, UserID: dumpID})
	require.NoError(t, handleUseAccount(ses, exec, sysAccountName))
	exec.clientSQLRequest = false
	require.Error(t, handleUseAccount(ses, exec, sysAccountName))
	exec.clientSQLRequest = true
	ses.SetCmd(COM_STMT_EXECUTE)
	require.Error(t, handleUseAccount(ses, exec, sysAccountName))
	ses.SetCmd(COM_QUERY)
	pu.SV.SkipCheckUser = true
	defer func() { pu.SV.SkipCheckUser = false }()
	require.Error(t, handleUseAccount(ses, exec, sysAccountName))
}
