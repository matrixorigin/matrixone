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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	plan0 "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func sessionWithSQLMode(mode any) *Session {
	return &Session{feSessionImpl: feSessionImpl{
		sesSysVars: &SystemVariables{mp: map[string]interface{}{"sql_mode": mode}},
	}}
}

// boundUnsignedMinusResult reports the result type that the binder picks for
// BIGINT UNSIGNED - BIGINT UNSIGNED under ctx. NO_UNSIGNED_SUBTRACTION
// switches it to the signed domain.
func boundUnsignedMinusResult(t *testing.T, ctx context.Context) types.T {
	t.Helper()
	u64 := types.T_uint64.ToType()
	r, err := function.GetFunctionByName(ctx, "-", []types.Type{u64, u64})
	require.NoError(t, err)
	return r.GetReturnType().Oid
}

func TestSessionSQLModeHasNoUnsignedSubtraction(t *testing.T) {
	var nilSession *Session
	require.False(t, nilSession.sqlModeHasNoUnsignedSubtraction())

	for _, tc := range []struct {
		name string
		mode any
		want bool
	}{
		{name: "mode without token", mode: "STRICT_TRANS_TABLES,ONLY_FULL_GROUP_BY", want: false},
		{name: "mode with token", mode: "STRICT_TRANS_TABLES,NO_UNSIGNED_SUBTRACTION", want: true},
		{name: "token is case and space insensitive", mode: "strict_trans_tables, no_unsigned_subtraction ", want: true},
		{name: "token prefix is not the mode", mode: "NO_UNSIGNED_SUBTRACTION_X", want: false},
		{name: "non-string value", mode: int64(1), want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, sessionWithSQLMode(tc.mode).sqlModeHasNoUnsignedSubtraction())
		})
	}
}

func TestSessionSQLModeHasNoUnsignedSubtractionUsesRegisteredDefault(t *testing.T) {
	// Without session variables the registered sql_mode default applies, and
	// MySQL's default does not include NO_UNSIGNED_SUBTRACTION.
	require.False(t, (&Session{}).sqlModeHasNoUnsignedSubtraction())
}

func TestSessionSQLModeHasNoBackslashEscapes(t *testing.T) {
	var nilSession *Session
	require.False(t, nilSession.sqlModeHasNoBackslashEscapes())
	require.False(t, (&Session{}).sqlModeHasNoBackslashEscapes())
	require.False(t, sessionWithSQLMode("STRICT_TRANS_TABLES").sqlModeHasNoBackslashEscapes())
	require.True(t, sessionWithSQLMode("STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES").sqlModeHasNoBackslashEscapes())
	require.False(t, sessionWithSQLMode(int64(1)).sqlModeHasNoBackslashEscapes())
}

func TestSessionUpdateSqlModeCachesCleansPlanCacheOnlyWhenBindingModeChanges(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		oldNative             bool
		oldNoUnsigned         bool
		oldOnlyFullGroupBy    bool
		oldNoBackslashEscapes bool
		val                   any
		wantCleaned           bool
	}{
		{name: "non-string value keeps cache", oldNative: false, oldNoUnsigned: true, val: int64(1), wantCleaned: false},
		{name: "enable NO_UNSIGNED_SUBTRACTION", oldNoUnsigned: false, val: "STRICT_TRANS_TABLES,NO_UNSIGNED_SUBTRACTION", wantCleaned: true},
		{name: "disable NO_UNSIGNED_SUBTRACTION", oldNoUnsigned: true, val: "STRICT_TRANS_TABLES", wantCleaned: true},
		{name: "NO_UNSIGNED_SUBTRACTION kept", oldNoUnsigned: true, val: "NO_UNSIGNED_SUBTRACTION,STRICT_TRANS_TABLES", wantCleaned: false},
		{name: "enable ONLY_FULL_GROUP_BY", oldOnlyFullGroupBy: false, val: "STRICT_TRANS_TABLES,ONLY_FULL_GROUP_BY", wantCleaned: true},
		{name: "disable ONLY_FULL_GROUP_BY", oldOnlyFullGroupBy: true, val: "STRICT_TRANS_TABLES", wantCleaned: true},
		{name: "ONLY_FULL_GROUP_BY kept", oldOnlyFullGroupBy: true, val: "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES", wantCleaned: false},
		{name: "enable NO_BACKSLASH_ESCAPES", oldNoBackslashEscapes: false, val: "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES", wantCleaned: true},
		{name: "disable NO_BACKSLASH_ESCAPES", oldNoBackslashEscapes: true, val: "STRICT_TRANS_TABLES", wantCleaned: true},
		{name: "NO_BACKSLASH_ESCAPES kept", oldNoBackslashEscapes: true, val: "NO_BACKSLASH_ESCAPES,STRICT_TRANS_TABLES", wantCleaned: false},
		{name: "neither mode set", val: "STRICT_TRANS_TABLES", wantCleaned: false},
		{name: "enable MATRIXONE_NATIVE", oldNative: false, val: "MATRIXONE_NATIVE", wantCleaned: true},
		{name: "disable MATRIXONE_NATIVE", oldNative: true, val: "STRICT_TRANS_TABLES", wantCleaned: true},
		{name: "both kept", oldNative: true, oldNoUnsigned: true, val: "MATRIXONE_NATIVE,NO_UNSIGNED_SUBTRACTION", wantCleaned: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses := &Session{planCache: newPlanCache(3)}
			ses.planCache.cache(&cachedPlan{sql: "cached-sql"})
			require.True(t, ses.planCache.isCached("cached-sql"))

			ses.updateSqlModeCachesWithEscape(tc.oldNative, tc.oldNoUnsigned, tc.oldOnlyFullGroupBy, tc.oldNoBackslashEscapes, tc.val)
			require.Equal(t, !tc.wantCleaned, ses.planCache.isCached("cached-sql"))
		})
	}
}

func TestWithSessionNoUnsignedSubtractionBindsSessionMode(t *testing.T) {
	base := context.Background()
	require.Equal(t, types.T_uint64, boundUnsignedMinusResult(t, base))

	// A nil session leaves the caller's binding policy untouched.
	enabled := function.WithNoUnsignedSubtraction(base, true)
	require.Equal(t, enabled, withSessionNoUnsignedSubtraction(enabled, nil))

	on := withSessionNoUnsignedSubtraction(base, sessionWithSQLMode("STRICT_TRANS_TABLES,NO_UNSIGNED_SUBTRACTION"))
	require.Equal(t, types.T_int64, boundUnsignedMinusResult(t, on))

	// The session mode also clears a stale enabled policy on the incoming ctx.
	off := withSessionNoUnsignedSubtraction(enabled, sessionWithSQLMode("STRICT_TRANS_TABLES"))
	require.Equal(t, types.T_uint64, boundUnsignedMinusResult(t, off))
}

func TestWithSessionNoUnsignedSubtractionPrefersProcedureMode(t *testing.T) {
	base := context.Background()

	back := &backSession{procedure: &procedureExecutionScope{sqlMode: "NO_UNSIGNED_SUBTRACTION"}}
	require.Equal(t, types.T_int64, boundUnsignedMinusResult(t, withSessionNoUnsignedSubtraction(base, back)))

	// An explicitly empty routine mode disables the policy even if the
	// incoming context had it enabled.
	back.procedure.sqlMode = ""
	enabled := function.WithNoUnsignedSubtraction(base, true)
	require.Equal(t, types.T_uint64, boundUnsignedMinusResult(t, withSessionNoUnsignedSubtraction(enabled, back)))
}

func TestRespStreamResultRowExplainAnalyzePropagatesParamFillError(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().GetWorkspace().Return(nil)
	ses.proc.Base.TxnOperator = txnOp

	// FillValuesOfParamsInPlan rejects a DCL plan; the error must surface
	// before any explain text is produced.
	cw := mock_frontend.NewMockComputationWrapper(ctrl)
	cw.EXPECT().Plan().Return(&plan0.Plan{Plan: &plan0.Plan_Dcl{Dcl: &plan0.DataControl{}}})
	cw.EXPECT().ParamVals().Return([]any{int64(1)}).Times(2)
	execCtx := &ExecCtx{reqCtx: ctx, ses: ses, stmt: &tree.ExplainAnalyze{}, cw: cw}

	resper := &MysqlResp{}
	err := resper.respStreamResultRow(ses, execCtx)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "got %v", err)
	require.ErrorContains(t, err, "cannot prepare TCL and DCL statement")
}
