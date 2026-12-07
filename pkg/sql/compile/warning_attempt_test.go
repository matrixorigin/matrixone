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

package compile

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	planfunction "github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestJSONValueWarningsFollowSelectedRowsAndAttemptOutcome(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rows      []uint64
		commit    bool
		published uint64
	}{
		{"no selected rows", []uint64{}, true, 0},
		{"selected rows", []uint64{0, 2}, true, 2},
		{"all rows", nil, true, 3},
		{"discarded attempt", nil, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t, testutil.WithFileService(nil))
			t.Cleanup(proc.Free)
			proc.SetStmtProfile(&process.StmtProfile{})
			proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
			proc.SetBaseProcessRunningStatus(true)
			session := &remoteWarningSession{}
			proc.Session = session

			text := func(value string) *plan.Expr {
				return &plan.Expr{Typ: types.T_varchar.ToType().PlanType(), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: value}}}}
			}
			number := plan2.MakePlan2Int64ConstExprWithType
			target := &plan.Expr{Typ: types.T_int64.ToType().PlanType(), Expr: &plan.Expr_T{T: &plan.TargetType{}}}
			const rows = 3
			docType := types.T_varchar.ToType()
			document := &plan.Expr{Typ: docType.PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}
			expr := &plan.Expr{Typ: target.Typ, Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: planfunction.EncodeOverloadID(planfunction.JSON_VALUE, 2), ObjName: "json_value"},
				Args: []*plan.Expr{document, text("$"), target, number(1), number(0), number(3), number(7)},
			}}}
			bad := []byte("bad")
			values := testutil.MakeVarlenaVector([][]byte{bad, bad, bad}, nil, docType, proc.Mp())
			t.Cleanup(func() { values.Free(proc.Mp()) })
			input := batch.NewWithSize(1)
			input.Vecs[0] = values
			input.SetRowCount(rows)
			eval, err := colexec.NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			t.Cleanup(eval.Free)
			var selected *bitmap.Bitmap
			if tc.rows != nil {
				selected = new(bitmap.Bitmap)
				t.Cleanup(selected.Free)
				require.NoError(t, selected.InitWithSize(rows, proc.Mp()))
				for _, row := range tc.rows {
					selected.Add(row)
				}
			}

			attempt := newWarningAttempt(proc, false)
			defer func() {
				if attempt != nil {
					attempt.finish(false, session)
				}
			}()
			result, err := eval.Eval(proc, []*batch.Batch{input}, selected)
			require.NoError(t, err)
			require.Equal(t, rows, result.Length())
			for row := uint64(0); row < rows; row++ {
				if selected == nil || selected.Contains(row) {
					require.False(t, result.IsNull(row))
					require.Equal(t, int64(7), vector.GetFixedAtWithTypeCheck[int64](result, int(row)))
				} else {
					require.True(t, result.IsNull(row))
				}
			}
			require.Zero(t, session.totalWarnings, "an in-flight attempt must not publish to the session")
			attempt.finish(tc.commit, session)
			attempt = nil
			require.Equal(t, tc.published, session.totalWarnings)
			for _, warning := range session.warnings {
				require.Equal(t, moerr.ER_INVALID_JSON_TEXT_IN_PARAM, warning.code)
			}
			require.Nil(t, proc.WarningSink)
		})
	}
}

func TestWarningAttemptPreservesNoteLevelsAndRetry(t *testing.T) {
	proc := testutil.NewProcess(t)
	sink := &remoteWarningCollector{}
	proc.Session = sink
	first := newWarningAttempt(proc, false)
	first.collector.AppendNoteDiagnostic(1291, "discarded retry")
	first.sealFailure(true)
	first.finish(false, nil)
	total, records := sink.SnapshotWarnings()
	require.Zero(t, total)
	require.Empty(t, records)

	second := newWarningAttempt(proc, false)
	second.collector.AppendWarningDiagnostic(1265, "warning")
	second.collector.AppendNoteDiagnostic(1291, "note")
	second.collector.AppendWarningDiagnostic(1266, "next warning")
	second.finish(true, sink)
	total, records = sink.SnapshotWarnings()
	require.Equal(t, uint64(3), total)
	require.Equal(t, []remoteWarningDiagnostic{
		{Code: 1265, Message: "warning"},
		{Code: 1291, Message: "note", Level: "Note"},
		{Code: 1266, Message: "next warning"},
	}, records)
	failed := newWarningAttempt(proc, false)
	failed.collector.AppendNoteDiagnostic(1291, "before error")
	failed.sealFailure(false)
	failed.collector.AppendNoteDiagnostic(1291, "late callback")
	failed.finish(false, sink)
	total, records = sink.SnapshotWarnings()
	require.Equal(t, uint64(4), total)
	require.Equal(t, remoteWarningDiagnostic{Code: 1291, Message: "before error", Level: "Note"}, records[3])
	sink.closeWarnings(false)
}

func TestInternalSQLWarningAttemptOutcomes(t *testing.T) {
	for _, outcome := range []string{"success", "parent failure", "child failure", "retry"} {
		t.Run(outcome, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			session := &remoteWarningSession{}
			proc.Session = session
			ctx := attachInternalExecutorSession(defines.AttachAccountId(context.Background(), catalog.System_Account), session)
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
				switch name {
				case "group_concat_max_len":
					return int64(5), nil
				case "lower_case_table_names":
					return int64(1), nil
				case plan2.SQLSelectLimitVariable:
					return ^uint64(0), nil
				default:
					return "STRICT_TRANS_TABLES", nil
				}
			})
			ctrl := gomock.NewController(t)
			proc.Base.TxnClient, proc.Base.TxnOperator = newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
			internal := &sqlExecutor{addr: proc.GetService(), eng: newStubEngine(), mp: proc.Mp(), txnClient: proc.Base.TxnClient}
			rt := moruntime.ServiceRuntime(proc.GetService())
			previous, existed := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, internal)
			t.Cleanup(func() {
				if existed {
					rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previous)
				} else {
					rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, internal)
				}
			})
			parent := newWarningAttempt(proc, false)
			defer func() { parent.finish(false, session) }()
			c := &Compile{proc: proc}
			sql := "select group_concat(s order by s separator '') from (select 'abc' s union all select 'def') t"
			if outcome == "child failure" {
				parent.collector.AppendWarningDiagnostic(1260, "parent")
				sql = "select cast('not-an-integer' as bigint)"
			}
			res, err := c.runSqlWithResultAndOptions(sql, NoAccountId, executor.StatementOption{}.WithDisableLog())
			if outcome == "child failure" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Len(t, res.Batches, 1)
				require.Equal(t, "abcde", string(res.Batches[0].Vecs[0].GetBytesAt(0)))
				res.Close()
			}
			require.Zero(t, session.totalWarnings, "internal SQL must not publish directly to Session")
			if outcome == "retry" {
				parent.finish(false, session)
				parent = newWarningAttempt(proc, false)
				res, err = c.runSqlWithResultAndOptions(sql, NoAccountId, executor.StatementOption{}.WithDisableLog())
				require.NoError(t, err)
				res.Close()
			}
			parent.finish(outcome != "parent failure", session)
			want := uint64(1)
			if outcome == "parent failure" {
				want = 0
			}
			require.Equal(t, want, session.totalWarnings)
			require.Same(t, session, proc.Session)
			require.Nil(t, proc.WarningSink)
		})
	}
}

func TestGroupConcatWarningAttemptOutcomes(t *testing.T) {
	for _, outcome := range []string{"success", "retry", "failure", "panic", "strict retry without sink", "incomplete remote reporting"} {
		t.Run(outcome, func(t *testing.T) {
			ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
			proc := testutil.NewProcess(t)
			session := &remoteWarningSession{}
			session.AppendWarningDiagnostic(1, "before execution")
			proc.Session = session
			if outcome == "strict retry without sink" {
				proc.Session = nil
			}
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
				if name == "group_concat_max_len" {
					if outcome == "incomplete remote reporting" {
						return int64(100), nil
					}
					return int64(5), nil
				}
				if name == plan2.SQLSelectLimitVariable {
					return ^uint64(0), nil
				}
				return "STRICT_TRANS_TABLES", nil
			})
			compilerCtx := plan2.NewEmptyCompilerContext(newPlanTestProcess(t))
			compilerCtx.SetContext(ctx)
			sql := "select group_concat(s order by s separator '') from (select 'abc' s union all select 'def') t"
			stmts, err := mysql.Parse(ctx, sql, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
			require.NoError(t, err)
			pn := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}
			ctrl := gomock.NewController(t)
			proc.Base.TxnClient, proc.Base.TxnOperator = newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)
			evaluations := 0
			var senders []*messageSenderOnClient
			latePayload, err := json.Marshal(remoteTerminalEnvelope{WarningCount: 1, WarningDiagnostics: []remoteWarningDiagnostic{{Code: 1260, Message: "late terminal RPC"}}})
			require.NoError(t, err)
			c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
			defer c.Release()
			require.NoError(t, c.Compile(ctx, pn, func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
				if bat == nil {
					return nil
				}
				evaluations++
				wantValue := "abcde"
				if outcome == "incomplete remote reporting" {
					wantValue = "abcdef"
				}
				require.Equal(t, wantValue, string(bat.Vecs[0].GetBytesAt(0)))
				require.Equal(t, uint64(1), session.totalWarnings, "attempt diagnostics must not be published yet")
				if len(senders) > 0 {
					require.NoError(t, senders[0].dealRemoteTerminal(latePayload), "old generation callback during the new attempt")
				}
				senders = append(senders, &messageSenderOnClient{warningSink: proc.GetWarningSink().(warningDiagnosticSink)})
				switch outcome {
				case "incomplete remote reporting":
					old := remoteTerminalEnvelope{WarningCount: 65}
					for i := 0; i < remoteWarningRetentionLimit; i++ {
						old.WarningDiagnostics = append(old.WarningDiagnostics, remoteWarningDiagnostic{Code: 1, Message: "earlier warning"})
					}
					payload, err := json.Marshal(old)
					require.NoError(t, err)
					require.NoError(t, senders[len(senders)-1].dealRemoteTerminal(payload))
				case "retry", "strict retry without sink":
					if evaluations == 1 {
						return moerr.NewTxnNeedRetryNoCtx()
					}
				case "failure":
					return moerr.NewInternalErrorNoCtx("downstream failed after aggregate finalization")
				case "panic":
					panic("downstream panic after aggregate finalization")
				}
				return nil
			}))
			// Use the real Run/retry lifecycle with a SELECT producer and
			// strict-write policy; BVT separately verifies actual write rollback.
			if outcome == "strict retry without sink" || outcome == "incomplete remote reporting" {
				c.stmt = &tree.Insert{}
			}
			if outcome == "panic" {
				// Pipeline panic recovery may convert the panic to an execution error.
				func() { defer func() { _ = recover() }(); _, err = c.Run(0); require.Error(t, err) }()
			} else {
				_, err = c.Run(0)
				if outcome == "failure" || outcome == "strict retry without sink" || outcome == "incomplete remote reporting" {
					require.Error(t, err)
					if outcome == "incomplete remote reporting" {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
					}
					if outcome == "strict retry without sink" {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrGroupConcatCut))
					}
				} else {
					require.NoError(t, err)
				}
			}
			want := uint64(1)
			if outcome == "success" || outcome == "retry" {
				want++
			}
			require.Equal(t, want, session.totalWarnings)
			require.NotEmpty(t, senders)
			require.NoError(t, senders[len(senders)-1].dealRemoteTerminal(latePayload))
			require.Equal(t, want, session.totalWarnings)
			require.Nil(t, proc.WarningSink)
			if outcome == "retry" || outcome == "strict retry without sink" {
				require.Equal(t, 2, evaluations)
				require.Equal(t, 1, c.retryTimes)
			}
		})
	}
}

func TestWarningAttemptNestedAndBounded(t *testing.T) {
	proc := testutil.NewProcess(t)
	session := &remoteWarningSession{}
	proc.Session = session
	parent := newWarningAttempt(proc, false)
	childProc := proc.NewNoContextChildProc(0)
	child := newWarningAttempt(childProc, false)
	child.collector.AppendWarningBatch(1000, []uint16{1260}, []string{"child"})
	child.finish(true, parent.collector)
	require.Zero(t, session.totalWarnings)
	require.Same(t, parent.collector, childProc.GetWarningSink())
	parent.finish(false, session)
	require.Zero(t, session.totalWarnings)
	childProc.GetWarningSink().(warningDiagnosticSink).AppendWarningDiagnostic(1260, "late child")
	require.Zero(t, session.totalWarnings)

	attempt := newWarningAttempt(proc, false)
	for i := 0; i < process.WarningDiagnosticDefaultRetentionLimit+10; i++ {
		attempt.collector.AppendWarningDiagnostic(1260, "bounded")
	}
	attempt.finish(true, session)
	require.Equal(t, uint64(process.WarningDiagnosticDefaultRetentionLimit+10), session.totalWarnings)
	require.Len(t, session.warnings, process.WarningDiagnosticDefaultRetentionLimit)
	attempt.finish(true, session)
	require.Equal(t, uint64(process.WarningDiagnosticDefaultRetentionLimit+10), session.totalWarnings, "one-shot publish")
}

func TestWarningAttemptCapturesStatementRetentionSnapshot(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.MaxErrorCount = 2
	proc.Base.SessionInfo.MaxErrorCountSet = true
	session := &remoteWarningSession{}
	proc.Session = session
	attempt := newWarningAttempt(proc, false)
	require.NotNil(t, attempt)
	attempt.collector.AppendWarningBatch(3,
		[]uint16{1, 2, 3}, []string{"first", "second", "third"})
	attempt.finish(true, session)
	require.Equal(t, uint64(3), session.totalWarnings)
	require.Len(t, session.warnings, 2)
	require.Equal(t, uint16(1), session.warnings[0].code)
	require.Equal(t, uint16(2), session.warnings[1].code)
}

func TestStringAssignmentWarningAttemptDiscard(t *testing.T) {
	proc := testutil.NewProcess(t)
	session := &remoteWarningSession{}
	proc.Session = session
	attempt := newWarningAttempt(proc, false)
	require.NotNil(t, attempt)

	source := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer source.Free(proc.Mp())
	require.NoError(t, vector.AppendBytes(source, []byte("abcd"), false, proc.Mp()))
	target := types.New(types.T_varchar, 3, 0)
	destination := vector.NewVec(target, proc.Mp())
	defer destination.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(target, proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(1))

	require.NoError(t, planfunction.NewAssignIgnoreCast(
		[]*vector.Vector{source, destination}, result, proc, 1))
	total, warnings := attempt.collector.SnapshotWarnings()
	require.Equal(t, uint64(1), total)
	require.Len(t, warnings, 1)
	require.Zero(t, session.totalWarnings, "attempt diagnostics must not publish early")

	attempt.sealFailure(true)
	attempt.restore()
	require.Zero(t, session.totalWarnings, "discarded attempt diagnostics must not leak")
	require.Nil(t, proc.WarningSink)
}

func TestWarningAttemptTransfersAndDiscardsStatementBudgetOwnership(t *testing.T) {
	proc := testutil.NewProcess(t)
	budget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	session := &remoteWarningCollector{
		maxRetained:    int(^uint16(0)),
		maxRetainedSet: true,
		warningBudget:  budget,
	}
	proc.Session = session
	longMessage := strings.Repeat("x", process.WarningDiagnosticMaxMessageBytes*2)

	attempt := newWarningAttempt(proc, false)
	attempt.collector.AppendWarningDiagnostic(1260, longMessage)
	charged := budget.Used()
	require.Positive(t, charged)
	attempt.finish(true, session)
	require.Equal(t, charged, budget.Used(), "same-budget transfer must not double-charge the retained string")
	total, retained := session.SnapshotWarnings()
	require.Equal(t, uint64(1), total)
	require.Len(t, retained, 1)

	failed := newWarningAttempt(proc, false)
	failed.collector.AppendWarningDiagnostic(1260, "failed attempt")
	require.Greater(t, budget.Used(), charged)
	failed.finish(false, session)
	require.Equal(t, charged, budget.Used(), "failed attempt must release its private charge")

	session.closeWarnings(false)
	require.Zero(t, budget.Used(), "reset/close must release the session-owned retained payload")
}

func TestWarningAttemptNarrowsRemoteCollectorBudgetToProcessLimit(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Base.Lim.Size = 1024
	session := &remoteWarningCollector{}
	proc.Session = session

	attempt := newWarningAttempt(proc, false)
	require.NotNil(t, attempt)
	require.Equal(t, uint64(1024), session.GetWarningDiagnosticBudget().Limit())
	require.Same(t, session.warningBudget, attempt.collector.warningBudget)

	attempt.collector.AppendWarningDiagnostic(1260, strings.Repeat("x", 2000))
	attempt.collector.AppendWarningDiagnostic(1261, "later short warning")
	_, retained := attempt.collector.SnapshotWarnings()
	require.Empty(t, retained, "a rejected remote prefix must seal later short diagnostics")

	attempt.finish(false, session)
	require.Zero(t, session.warningBudget.Used())
}

func TestPreparedGroupConcatFloorFreshAndRetryCompile(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc := testutil.NewProcess(t)
	sessionMaxLen := int64(5)
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == "group_concat_max_len" {
			return sessionMaxLen, nil
		}
		if name == plan2.SQLSelectLimitVariable {
			return ^uint64(0), nil
		}
		return "STRICT_TRANS_TABLES", nil
	})
	compilerCtx := plan2.NewEmptyCompilerContext(newPlanTestProcess(t))
	compilerCtx.SetContext(ctx)
	sql := "select group_concat(s order by s separator '') from (select 'abc' s union all select 'def') t"
	stmts, err := mysql.Parse(ctx, sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
	require.NoError(t, err)
	pn := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}
	ctrl := gomock.NewController(t)
	proc.Base.TxnClient, proc.Base.TxnOperator = newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	for _, tc := range []struct {
		floor   uint64
		current int64
		want    string
	}{
		{1024, 5, "abcdef"}, {5, 1024, "abcdef"}, {5, 4, "abcde"}, {0, 4, "abcd"},
	} {
		sessionMaxLen = tc.current
		c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
		c.SetGroupConcatMaxLenFloor(tc.floor)
		calls := 0
		require.NoError(t, c.Compile(ctx, plan2.DeepCopyPlan(pn), func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
			if bat != nil {
				calls++
				require.Equal(t, tc.want, string(bat.Vecs[0].GetBytesAt(0)))
			}
			return nil
		}))
		// Both fresh AP-style compilation and the two retry rebuild paths must
		// retain the same statement-owned floor, independently of physical config.
		for _, rebuild := range []bool{false, true} {
			c.SetBuildPlanFunc(func(context.Context) (*plan.Plan, error) { return plan2.DeepCopyPlan(pn), nil })
			retry, err := c.buildRetryCompile(rebuild, false, nil)
			require.NoError(t, err)
			require.Equal(t, tc.floor, retry.groupConcatMaxLenFloor)
			_, err = retry.Run(0)
			require.NoError(t, err)
			retry.Release()
		}
		require.Equal(t, 2, calls)
		c.clear()
		require.Zero(t, c.groupConcatMaxLenFloor)
		doCompileRelease(c)
	}
}

func TestWarningAttemptConcurrentSeal(t *testing.T) {
	collector := &remoteWarningCollector{}
	var writers sync.WaitGroup
	ready := make(chan struct{})
	for range 2 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			<-ready
			for range 100 {
				collector.AppendWarningDiagnostic(1260, "concurrent")
			}
		}()
	}
	close(ready)
	collector.closeWarnings(false)
	writers.Wait()
	total, records := collector.SnapshotWarnings()
	require.Zero(t, total)
	require.Empty(t, records)
	// No Session means no diagnostics work or traversal on background queries.
	proc := testutil.NewProcess(t)
	proc.Session = nil
	require.Zero(t, testing.AllocsPerRun(100, func() { require.Nil(t, newWarningAttempt(proc, false)) }))
}

func TestStrictWriteGroupConcatPromotionPolicy(t *testing.T) {
	for _, test := range []struct {
		name    string
		sql     string
		mode    string
		enabled bool
	}{
		{name: "select", sql: "select 1", mode: "STRICT_TRANS_TABLES"},
		{name: "insert select", sql: "insert into dst select 1", mode: "STRICT_TRANS_TABLES", enabled: true},
		{name: "insert ignore", sql: "insert ignore into dst select 1", mode: "STRICT_TRANS_TABLES"},
		{name: "insert ignore on duplicate", sql: "insert ignore into dst select 1 on duplicate key update a = values(a)", mode: "STRICT_TRANS_TABLES"},
		{name: "update", sql: "update dst set a = 1", mode: "STRICT_ALL_TABLES", enabled: true},
		{name: "update ignore", sql: "update ignore dst set a = 1", mode: "STRICT_TRANS_TABLES"},
		{name: "replace", sql: "replace into dst select 1", mode: "STRICT_TRANS_TABLES", enabled: true},
		{name: "on duplicate", sql: "insert into dst select 1 on duplicate key update a = values(a)", mode: "STRICT_TRANS_TABLES", enabled: true},
		{name: "ctas", sql: "create table dst as select 1", mode: "STRICT_TRANS_TABLES", enabled: true},
		{name: "ordinary create", sql: "create table dst(a int)", mode: "STRICT_TRANS_TABLES"},
		{name: "non-strict write", sql: "insert into dst select 1", mode: ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			statements, err := mysql.Parse(ctx, test.sql, 1)
			require.NoError(t, err)
			require.Len(t, statements, 1)
			defer statements[0].Free()

			proc := testutil.NewProcess(t)
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
				if name == "sql_mode" {
					return test.mode, nil
				}
				return nil, nil
			})
			compile := &Compile{proc: proc, stmt: statements[0]}
			enabled, err := compile.strictWriteGroupConcatPromotionEnabled()
			require.NoError(t, err)
			require.Equal(t, test.enabled, enabled)
		})
	}
}

func TestGroupConcatCutMarkerSurvivesDiagnosticRetentionAndRemoteEnvelope(t *testing.T) {
	collector := &remoteWarningCollector{maxRetained: 1}
	collector.AppendWarningDiagnostic(1, "retained first")
	collector.AppendWarningDiagnostic(
		moerr.ER_CUT_VALUE_GROUP_CONCAT, "Row 7 was cut by GROUP_CONCAT()")
	require.Len(t, collector.warnings, 1)
	cut, message := collector.groupConcatCutDiagnostic()
	require.True(t, cut)
	require.Equal(t, "Row 7 was cut by GROUP_CONCAT()", message)

	remoteCollector := &remoteWarningCollector{}
	sender := &messageSenderOnClient{warningSink: remoteCollector}
	payload, err := json.Marshal(remoteTerminalEnvelope{
		GroupConcatCut:        true,
		GroupConcatCutMessage: "Row 9 was cut by GROUP_CONCAT()",
	})
	require.NoError(t, err)
	require.NoError(t, sender.dealRemoteTerminal(payload))
	cut, message = remoteCollector.groupConcatCutDiagnostic()
	require.True(t, cut)
	require.Equal(t, "Row 9 was cut by GROUP_CONCAT()", message)
}

func TestStrictWriteGroupConcatCutReturnsMySQLError1260(t *testing.T) {
	proc := testutil.NewProcess(t)
	attempt := newWarningAttempt(proc, true)
	attempt.collector.AppendWarningDiagnostic(
		moerr.ER_CUT_VALUE_GROUP_CONCAT, "Row 2 was cut by GROUP_CONCAT()")
	compile := &Compile{proc: proc}
	err := compile.strictWriteGroupConcatCutError(attempt, true)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrGroupConcatCut))
	require.Equal(t, moerr.ER_CUT_VALUE_GROUP_CONCAT, err.(*moerr.Error).MySQLCode())

	attempt.finish(false, nil)
	cut, _ := attempt.groupConcatCutDiagnostic()
	require.False(t, cut, "failed statement must discard the attempt marker")
}

func TestGroupConcatMarkerSurvivesNestedDiagnosticLimit(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.Session = nil
	proc.Base.SessionInfo.MaxErrorCount = remoteWarningRetentionLimit
	proc.Base.SessionInfo.MaxErrorCountSet = true
	parent := newWarningAttempt(proc, true)
	childProc := proc.NewNoContextChildProc(0)
	child := newWarningAttempt(childProc, false)
	for i := 0; i < remoteWarningRetentionLimit; i++ {
		child.collector.AppendWarningDiagnostic(1, "earlier warning")
	}
	child.collector.AppendWarningDiagnostic(moerr.ER_CUT_VALUE_GROUP_CONCAT, "cut beyond retained diagnostics")
	child.finish(true, parent.collector)
	cut, message := parent.groupConcatCutDiagnostic()
	require.True(t, cut)
	require.Equal(t, "cut beyond retained diagnostics", message)
	total, retained := parent.collector.SnapshotWarnings()
	require.Equal(t, uint64(remoteWarningRetentionLimit+1), total)
	require.Len(t, retained, remoteWarningRetentionLimit)
	child.finish(true, parent.collector)
	totalAgain, _ := parent.collector.SnapshotWarnings()
	require.Equal(t, total, totalAgain)
	parent.finish(false, nil)
	cut, _ = parent.groupConcatCutDiagnostic()
	require.False(t, cut)
	require.Nil(t, proc.WarningSink)
}
