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
	"fmt"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestFrontendExpressionContextScope(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	expr, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "like", []*plan2.Expr{plan2.MakePlan2StringConstExprWithType("MatrixOne"), plan2.MakePlan2StringConstExprWithType("Matrix%")})
	require.NoError(t, err)
	const savedID = "00000000-0000-0000-0000-000000000001"
	idExpr, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "if", []*plan.Expr{expr, plan2.MakePlan2StringConstExprWithType(savedID), plan2.MakePlan2StringConstExprWithType(savedID)})
	require.NoError(t, err)
	idExpr, err = plan2.BindFuncExprImplByPlanExpr(context.Background(), "cast", []*plan.Expr{idExpr, {Typ: plan.Type{Id: int32(types.T_uuid)}, Expr: &plan.Expr_T{T: &plan.TargetType{}}}})
	require.NoError(t, err)
	metadataPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{Nodes: []*plan.Node{{NodeType: plan.Node_FUNCTION_SCAN, TableDef: &plan.TableDef{TblFunc: &plan.TableFunction{Name: "meta_scan"}}, TblFuncExprList: []*plan.Expr{idExpr}}}}}}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, "set @scope_probe = 'MatrixOne' like 'Matrix%'", 1)
	require.NoError(t, err)
	defer stmt.Free()
	for _, stale := range []bool{false, true} {
		for _, state := range []string{"live", "canceled", "deadline"} {
			t.Run(fmt.Sprintf("stale=%v/%s", stale, state), func(t *testing.T) {
				previous, cancelPrevious := context.WithCancel(context.Background())
				defer cancelPrevious()
				ses.proc.ReplaceTopCtx(previous)
				ses.proc.ResetQueryContext()
				if stale {
					cancelPrevious()
				}
				queryCtx := ses.proc.Base.GetContextBase().BuildQueryCtx(previous)
				ses.proc.Ctx = queryCtx
				prior := ses.proc.Ctx
				_, queryCancel := process.GetQueryCtxFromProc(ses.proc)
				defer queryCancel()
				ses.proc.NextGroupConcatInputRowBase(73, 7)
				current := defines.AttachAccountId(context.Background(), 0)
				var cancel context.CancelFunc
				if state == "deadline" {
					current, cancel = context.WithDeadline(current, time.Unix(1, 0))
				} else {
					current, cancel = context.WithCancel(current)
					if state == "canceled" {
						cancel()
					}
				}
				defer cancel()
				ec := &ExecCtx{reqCtx: current, ses: ses, proc: ses.proc}
				ses.txnCompileCtx.execCtx = ec
				// These are the real prepared-SET and stored-procedure runtime consumers.
				value, _, err := getPreparedPlanExprValueWithMeta(expr, ses, ec, nil, nil)
				if current.Err() != nil {
					require.ErrorIs(t, err, current.Err())
				} else {
					require.NoError(t, err)
					require.Equal(t, true, value)
				}
				value, err = GetSimpleExprValue(current, stmt.(*tree.SetVar).Assignments[0].Value, ses)
				if current.Err() != nil {
					require.ErrorIs(t, err, current.Err())
				} else {
					require.NoError(t, err)
					require.Equal(t, true, value)
				}
				ids, err := isResultQuery(current, ses.proc, metadataPlan)
				if current.Err() != nil {
					require.ErrorIs(t, err, current.Err())
				} else {
					require.NoError(t, err)
					require.Equal(t, []string{savedID}, ids)
				}
				require.Same(t, prior, ses.proc.Ctx)
				require.Same(t, previous, ses.proc.GetTopContext())
				after, _ := process.GetQueryCtxFromProc(ses.proc)
				require.Same(t, queryCtx, after)
				require.Equal(t, previous.Err(), queryCtx.Err())
				require.Equal(t, uint64(7), ses.proc.NextGroupConcatInputRowBase(73, 0))

			})
		}
	}
	t.Run("restore on construction error and panic", func(t *testing.T) {
		prior := ses.proc.Ctx
		ec := &ExecCtx{reqCtx: context.Background(), ses: ses, proc: ses.proc}
		_, _, err := getPreparedPlanExprValueWithMeta(&plan2.Expr{Typ: plan2.Type{Id: int32(types.T_bool)}}, ses, ec, nil, nil)
		require.Error(t, err)
		require.Same(t, prior, ses.proc.Ctx)
		require.Panics(t, func() {
			restore := bindFrontendExpressionContext(ses.proc, context.Background())
			defer restore()
			panic("scoped evaluator panic")
		})
		require.Same(t, prior, ses.proc.Ctx)
	})
	t.Run("current cancellation propagates and live reuse succeeds", func(t *testing.T) {
		prior := ses.proc.Ctx
		current, cancel := context.WithCancel(context.Background())
		defer cancel()
		func() {
			restore := bindFrontendExpressionContext(ses.proc, current)
			defer restore()
			cancel()
			require.ErrorIs(t, ses.proc.Ctx.Err(), context.Canceled)
		}()
		require.Same(t, prior, ses.proc.Ctx)
		value, _, err := getPreparedPlanExprValueWithMeta(expr, ses, &ExecCtx{reqCtx: context.Background(), ses: ses, proc: ses.proc}, nil, nil)
		require.NoError(t, err)
		require.Equal(t, true, value)
		require.Same(t, prior, ses.proc.Ctx)
	})
}

// A prepared SET evaluates its bound expression directly, so its
// binary-literal flag comes from that expression: a bare binary literal,
// binary prepared parameter or binary user variable, never a function result.
func TestPreparedSetExprValueIsBin(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ec := &ExecCtx{reqCtx: context.Background(), ses: ses, proc: ses.proc}
	ses.txnCompileCtx.execCtx = ec
	hex := func(v string, isBin bool) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_Sval{Sval: v}, IsBin: isBin}}}
	}
	concat, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "concat", []*plan2.Expr{hex("A", true)})
	require.NoError(t, err)
	binVar := &plan.Expr{Typ: plan.Type{Id: int32(types.T_text)}, Expr: &plan.Expr_V{V: &plan.VarRef{Name: "bin_src"}}}
	prior := ses.proc.GetResolveVariableIsBinFunc()
	ses.proc.SetResolveVariableIsBinFunc(func(name string, _, _ bool) (bool, error) { return name == "bin_src", nil })
	defer ses.proc.SetResolveVariableIsBinFunc(prior)
	priorValue := ses.proc.GetResolveVariableFunc()
	ses.proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return "A", nil })
	defer ses.proc.SetResolveVariableFunc(priorValue)
	for _, tc := range []struct {
		name string
		expr *plan.Expr
		want bool
	}{
		{"hex literal", hex("A", true), true},
		{"text literal", hex("A", false), false},
		{"function of hex literal", concat, false},
		{"binary user variable", binVar, true},
	} {
		isBin := !tc.want
		_, _, err := getPreparedPlanExprValueWithMeta(tc.expr, ses, ec, nil, &isBin)
		require.NoError(t, err, tc.name)
		require.Equal(t, tc.want, isBin, tc.name)
	}
}

func TestFrontendPlanningUsesCurrentRequestContext(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	proc := ses.proc
	previous, cancelPrevious := context.WithCancel(t.Context())
	defer cancelPrevious()
	proc.ReplaceTopCtx(previous)
	queryCtx := proc.Base.GetContextBase().BuildQueryCtx(previous)
	_, queryCancel := process.GetQueryCtxFromProc(proc)
	defer queryCancel()
	prior := proc.BuildPipelineContext(queryCtx)
	defer proc.Cancel(nil)
	cancelPrevious()
	proc.NextGroupConcatInputRowBase(73, 7)

	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		`select json_extract('{"age":35}', '$.age') between 30 and 39`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	compiler := ses.GetTxnCompileCtx()
	for _, test := range []struct {
		name     string
		canceled bool
	}{
		{name: "live request"},
		{name: "canceled request", canceled: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			current, cancel := context.WithCancel(defines.AttachAccountId(t.Context(), 0))
			defer cancel()
			if test.canceled {
				cancel()
			}
			proc.ReplaceTopCtx(current)
			compiler.SetExecCtx(&ExecCtx{reqCtx: current, ses: ses, proc: proc})
			var bound *plan.Expr
			_, err := buildPlanWithStats(current, nil, compiler, func() (*plan.Plan, error) {
				builder := plan2.NewQueryBuilder(plan.Query_SELECT, compiler, false, false)
				bindCtx := plan2.NewBindContext(builder, nil)
				binder := plan2.NewProjectionBinder(builder, bindCtx, plan2.NewHavingBinder(builder, bindCtx))
				var bindErr error
				bound, bindErr = binder.BindExpr(expr, 0, false)
				return nil, bindErr
			})
			require.Same(t, current, compiler.GetContext(), "planning must restore the current request context")
			value, simpleErr := GetSimpleExprValue(current, expr, ses)
			if test.canceled {
				require.ErrorIs(t, err, context.Canceled)
				require.ErrorIs(t, simpleErr, context.Canceled)
			} else {
				require.NoError(t, err)
				require.NotNil(t, bound.GetLit())
				require.True(t, bound.GetLit().GetBval())
				require.NoError(t, simpleErr)
				require.Equal(t, true, value)
			}
			require.Same(t, prior, proc.Ctx)
			require.Same(t, current, proc.GetTopContext())
			after, _ := process.GetQueryCtxFromProc(proc)
			require.Same(t, queryCtx, after)
			require.Equal(t, uint64(7), proc.NextGroupConcatInputRowBase(73, 0))
		})
	}
}

func TestCloneSnapshotBindingUsesCurrentRequestContext(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	proc := ses.proc
	previous, cancelPrevious := context.WithCancel(t.Context())
	defer cancelPrevious()
	proc.Ctx = previous
	cancelPrevious()
	current, cancelCurrent := context.WithCancel(defines.AttachAccountId(t.Context(), 0))
	defer cancelCurrent()
	proc.ReplaceTopCtx(current)
	ses.GetTxnCompileCtx().SetExecCtx(&ExecCtx{reqCtx: current, ses: ses, proc: proc})

	stmt, err := parsers.ParseOne(current, dialect.MYSQL, `create table dst clone src {mo_ts =
		9223372036854775806 + cast((json_extract('{"age":35}', '$.age') between 30 and 39) as signed)}`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	snapshot, err := resolveSnapshot(ses, stmt.(*tree.CloneTable).SrcTable.AtTsExpr)
	require.Same(t, previous, proc.Ctx)
	require.NoError(t, err)
	require.NotNil(t, snapshot)
	require.Equal(t, int64(9223372036854775807), snapshot.TS.GetPhysicalTime())

	cancelCurrent()
	snapshot, err = resolveSnapshot(ses, stmt.(*tree.CloneTable).SrcTable.AtTsExpr)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, snapshot)
	require.Same(t, previous, proc.Ctx)
	require.Same(t, current, proc.GetTopContext())
}

// Nested metadata planning must retire its counters before the caller continues.
func TestBuildPlanWithStatsRestoresNestedPlanningScope(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	callerCounters := new(perfcounter.CounterSet)
	original := perfcounter.AttachBuildPlanMarkKey(defines.AttachAccountId(t.Context(), 2), callerCounters)
	compiler := ses.GetTxnCompileCtx()
	compiler.SetExecCtx(&ExecCtx{reqCtx: original, ses: ses, proc: ses.proc})
	for _, tc := range []struct {
		name    string
		cause   error
		rewrite bool
	}{{name: "success"}, {name: "nested failure", cause: fmt.Errorf("nested planning failed")},
		{name: "catalog rewrite", rewrite: true}, {name: "failed catalog rewrite", rewrite: true, cause: fmt.Errorf("rewrite failed")}} {
		t.Run(tc.name, func(t *testing.T) {
			compiler.SetContext(original)
			_, err := buildPlanWithStats(original, nil, compiler, func() (*plan.Plan, error) {
				outerContext := compiler.GetContext()
				outerCounters := outerContext.Value(perfcounter.BuildPlanMarkKey{}).(*perfcounter.CounterSet)
				require.NotSame(t, callerCounters, outerCounters)
				_, nestedErr := buildPlanWithStats(outerContext, nil, compiler, func() (*plan.Plan, error) {
					nestedCounters := compiler.GetContext().Value(perfcounter.BuildPlanMarkKey{}).(*perfcounter.CounterSet)
					require.NotSame(t, outerCounters, nestedCounters)
					nestedCounters.FileService.S3.Get.Add(3)
					if tc.rewrite {
						compiler.SetContext(defines.AttachAccountId(compiler.GetContext(), 0))
					}
					return nil, tc.cause
				})
				require.ErrorIs(t, nestedErr, tc.cause)
				if tc.rewrite {
					account, accountErr := defines.GetAccountId(compiler.GetContext())
					require.NoError(t, accountErr)
					require.Equal(t, uint32(0), account)
					require.Same(t, outerCounters, compiler.GetContext().Value(perfcounter.BuildPlanMarkKey{}))
				} else {
					require.Same(t, outerContext, compiler.GetContext())
				}
				compiler.GetContext().Value(perfcounter.BuildPlanMarkKey{}).(*perfcounter.CounterSet).FileService.S3.Head.Add(2)
				require.Equal(t, int64(2), outerCounters.FileService.S3.Head.Load())
				require.Zero(t, callerCounters.FileService.S3.Head.Load())
				return nil, nestedErr
			})
			require.ErrorIs(t, err, tc.cause)
			if tc.rewrite {
				account, accountErr := defines.GetAccountId(compiler.GetContext())
				require.NoError(t, accountErr)
				require.Equal(t, uint32(0), account)
			} else {
				require.Same(t, original, compiler.GetContext())
			}
			require.Same(t, callerCounters, compiler.GetContext().Value(perfcounter.BuildPlanMarkKey{}))
		})
	}
}
