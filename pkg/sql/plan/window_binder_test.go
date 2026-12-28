// Copyright 2022 Matrix Origin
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

package plan

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type stubWindowBinder struct {
	bindExprFunc                     func(tree.Expr, int32, bool) (*planpb.Expr, error)
	bindFuncExprFunc                 func(string, []tree.Expr, int32) (*planpb.Expr, error)
	bindPreparedWindowFrameBoundFunc func(tree.Expr, *planpb.Type) (*planpb.Expr, error)
	makeFrameValueFunc               func(tree.Expr, *planpb.Type) (*planpb.Expr, error)
}

func (b *stubWindowBinder) BindExpr(expr tree.Expr, depth int32, isRoot bool) (*planpb.Expr, error) {
	return b.bindExprFunc(expr, depth, isRoot)
}

func (b *stubWindowBinder) bindFuncExprImplByAstExpr(name string, args []tree.Expr, depth int32) (*planpb.Expr, error) {
	return b.bindFuncExprFunc(name, args, depth)
}

func (b *stubWindowBinder) bindPreparedNumericFuncExpr(name string, args []tree.Expr, depth int32, _ bool) (*planpb.Expr, error) {
	return b.bindFuncExprImplByAstExpr(name, args, depth)
}

func (b *stubWindowBinder) bindWindowFrameBound(expr tree.Expr, typ *planpb.Type, _ rangeRounding) (*planpb.Expr, error) {
	if isWindowFrameParam(expr) || isDirectPreparedWindowIntervalBound(expr) {
		return b.bindPreparedWindowFrameBoundFunc(expr, typ)
	}
	return b.makeFrameValueFunc(expr, typ)
}

func (b *stubWindowBinder) mysqlSpecialOrderKey(expr *planpb.Expr, typ *planpb.Type) (*planpb.Expr, error) {
	return makeMySQLSpecialOrderKey(b.GetContext(), expr, typ)
}

func (b *stubWindowBinder) isUdaCall(string) (bool, error) { return false, nil }

func (b *stubWindowBinder) bindUdaCall(name string, _ *tree.FuncExpr, _ int32) (*planpb.Expr, error) {
	return nil, moerr.NewInternalErrorNoCtxf("%s is not an aggregate", name)
}

func (b *stubWindowBinder) GetContext() context.Context {
	return context.Background()
}

// GetProcess reports no process: the stub contexts used by these unit tests
// carry the literal-only fallback of the indicator period validation.
func (b *stubWindowBinder) GetProcess() *process.Process {
	return nil
}

func testNumVal(v int64) tree.Expr {
	return tree.NewNumVal(v, strconv.FormatInt(v, 10), false, tree.P_int64)
}

func testWindowFuncExpr(name string, funcType tree.FuncType, ws *tree.WindowSpec, args ...tree.Expr) *tree.FuncExpr {
	return &tree.FuncExpr{
		Func:       tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName(name)),
		Type:       funcType,
		Exprs:      args,
		WindowSpec: ws,
	}
}

func testLagWindowExpr() *tree.FuncExpr {
	return testWindowFuncExpr(
		"lag",
		tree.FUNC_TYPE_DEFAULT,
		&tree.WindowSpec{
			PartitionBy: tree.Exprs{testNumVal(1)},
			OrderBy: tree.OrderBy{
				tree.NewOrder(testNumVal(1), tree.Descending, tree.NullsLast, false),
			},
		},
		testNumVal(1),
	)
}

func testRangeWindowExpr() *tree.FuncExpr {
	return testWindowFuncExpr(
		"sum",
		tree.FUNC_TYPE_DEFAULT,
		&tree.WindowSpec{
			OrderBy: tree.OrderBy{
				tree.NewOrder(testNumVal(1), tree.Ascending, tree.DefaultNullsPosition, false),
			},
			HasFrame: true,
			Frame: &tree.FrameClause{
				Type:   tree.Range,
				HasEnd: true,
				Start: &tree.FrameBound{
					Type: tree.Preceding,
					Expr: testNumVal(1),
				},
				End: &tree.FrameBound{
					Type: tree.Following,
					Expr: testNumVal(2),
				},
			},
		},
		testNumVal(1),
	)
}

func testRowsWindowSpec() *tree.WindowSpec {
	return &tree.WindowSpec{
		HasFrame: true,
		Frame: &tree.FrameClause{
			Type: tree.Rows,
			Start: &tree.FrameBound{
				Type:      tree.Preceding,
				UnBounded: true,
			},
			End: &tree.FrameBound{
				Type: tree.CurrentRow,
			},
		},
	}
}

func testRowNumberWindowExpr() *tree.FuncExpr {
	return testWindowFuncExpr(
		"row_number",
		tree.FUNC_TYPE_DEFAULT,
		&tree.WindowSpec{
			OrderBy: tree.OrderBy{
				tree.NewOrder(testNumVal(1), tree.Ascending, tree.DefaultNullsPosition, false),
			},
		},
	)
}

func testScalarFuncExpr(name string, args ...tree.Expr) *tree.FuncExpr {
	return &tree.FuncExpr{
		Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName(name)),
		Type:  tree.FUNC_TYPE_DEFAULT,
		Exprs: args,
	}
}

func testWindowValidationBinder() *stubWindowBinder {
	return &stubWindowBinder{
		bindExprFunc: func(tree.Expr, int32, bool) (*planpb.Expr, error) {
			return makePlan2Int64ConstExprWithType(1), nil
		},
		bindFuncExprFunc: func(string, []tree.Expr, int32) (*planpb.Expr, error) {
			return makePlan2Int64ConstExprWithType(1), nil
		},
		makeFrameValueFunc: func(tree.Expr, *planpb.Type) (*planpb.Expr, error) {
			return makePlan2Int64ConstExprWithType(1), nil
		},
	}
}

const preparedWindowFrameSQL = "select sum(n_nationkey) over (order by n_nationkey rows between ? preceding and ? following) from nation"

func TestPreparedWindowFrameMarkers(t *testing.T) {
	optimizer := newTestOptimizer(t)
	stmts, err := parsers.Parse(optimizer.CurrentContext().GetContext(), dialect.MYSQL, preparedWindowFrameSQL, 1)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
	require.NoError(t, err)
	window := firstWindowSpec(t, queryPlan)
	requirePreparedRowsFrameParam(t, window.Frame.Start.Val, 1)
	requirePreparedRowsFrameParam(t, window.Frame.End.Val, 2)
}

func TestBuildPlanRejectsNegativeTemporalWindowBounds(t *testing.T) {
	ctx := newTestCompiler(t, true)
	units := []string{"microsecond", "second", "minute", "hour", "day", "month", "year"}
	for _, unit := range units {
		t.Run(unit, func(t *testing.T) {
			sql := "select sum(a) over (order by cast('2024-01-01' as timestamp) range between interval -1 " + unit + " preceding and current row) from select_test.bind_select"
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			_, err = BuildPlan(ctx, stmt, false, nil)
			require.ErrorContains(t, err, "frame start or end is negative")
		})
	}
}

func TestWindowFrameOrderingDiagnostics(t *testing.T) {
	const orderError = "SQL parser error: Window '<unnamed window>': frame start cannot be after frame end."
	const valueError = "SQL parser error: Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type"
	tests := []struct {
		name    string
		frame   string
		orderBy string
		wantErr string
	}{
		{name: "rows following preceding", frame: "rows between 1 following and 1 preceding", wantErr: orderError},
		{name: "rows following current", frame: "rows between 1 following and current row", wantErr: orderError},
		{name: "range current preceding", frame: "range between current row and 1 preceding", wantErr: orderError},
		{name: "ordering before unbounded end", frame: "range between current row and unbounded preceding", wantErr: orderError},
		{name: "unbounded start priority", frame: "rows between unbounded following and 1 preceding", wantErr: "SQL parser error: Window '<unnamed window>': frame start cannot be UNBOUNDED FOLLOWING."},
		{name: "unbounded end", frame: "rows between unbounded preceding and unbounded preceding", wantErr: "SQL parser error: Window '<unnamed window>': frame end cannot be UNBOUNDED PRECEDING."},
		// Keep the ordering domain valid so this case reaches value validation.
		{name: "negative interval", frame: "range between interval -1 day preceding and current row", orderBy: "cast('2026-01-01' as datetime)", wantErr: valueError},
		{name: "rows fractional start", frame: "rows 3.14 preceding", wantErr: valueError},
		{name: "rows fractional end", frame: "rows between current row and 3.4 following", wantErr: valueError},
		{name: "valid rows", frame: "rows between 1 preceding and current row"},
		{name: "valid zero rows", frame: "rows 0 preceding"},
		{name: "valid range", frame: "range between current row and 1 following"},
		{name: "same direction preceding", frame: "rows between 2 preceding and 3 preceding"},
		{name: "same direction following", frame: "rows between 3 following and 2 following"},
	}
	ctx := newTestCompiler(t, true)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			orderBy := tc.orderBy
			if orderBy == "" {
				orderBy = "x"
			}
			sql := "select sum(x) over (order by " + orderBy + " " + tc.frame + ") from (select 1 x) t"
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = BuildPlan(ctx, stmt, false, nil)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.wantErr)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, moerr.ER_PARSE_ERROR, moErr.MySQLCode())
			require.Equal(t, "42000", moErr.SqlState())
		})
	}
}

func TestWindowJSONConstantFoldUsesRequestContext(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	previous, cancelPrevious := context.WithCancel(t.Context())
	cancelPrevious()
	proc.Ctx = previous
	compiler := NewMockCompilerContext(true, proc)

	const sizeExpr = `json_length(json_extract('{"n":[1]}', '$.n'))`
	for _, tc := range []namedSQL{
		{"nth_value", "select nth_value(v, " + sizeExpr + ") over (order by v) from (select 7 as v) as input"},
		{"ema", "select ema(v, " + sizeExpr + ") over (order by v) from (select 7 as v) as input"},
		{"range frame", "select count(*) over (order by d range between interval " + sizeExpr +
			" day preceding and current row) from (select cast('2024-01-01' as date) as d) as input"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current, cancel := context.WithCancel(t.Context())
			defer cancel()
			compiler.SetContext(current)
			build := func() (*Plan, error) {
				t.Helper()
				stmt := mustParseStmt(t, t.Context(), tc.sql)
				defer stmt.Free()
				return BuildPlan(compiler, stmt, false, nil)
			}
			bound, err := build()
			require.NoError(t, err)
			require.NotNil(t, bound.GetQuery())
			require.Same(t, previous, proc.Ctx)

			cancel()
			_, err = build()
			require.ErrorIs(t, err, context.Canceled)
			require.Same(t, previous, proc.Ctx)

			expired, cancelExpired := context.WithDeadline(t.Context(), time.Time{})
			defer cancelExpired()
			compiler.SetContext(expired)
			_, err = build()
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Same(t, previous, proc.Ctx)
		})
	}
}

func TestNthValueRequiresConstantPositiveOffset(t *testing.T) {
	ctx := newTestCompiler(t, true)
	tests := []struct {
		name    string
		sql     string
		wantErr bool
	}{
		{
			name: "constant positive expression",
			sql:  "select nth_value(a, 1 + 1) over (order by a) from select_test.bind_select",
		},
		{
			name: "positive user variable",
			sql:  "select nth_value(a, @n) over (order by a) from select_test.bind_select",
		},
		{
			name:    "null offset",
			sql:     "select nth_value(a, null) over (order by a) from select_test.bind_select",
			wantErr: true,
		},
		{
			name:    "fractional offset",
			sql:     "select nth_value(a, 2.5) over (order by a) from select_test.bind_select",
			wantErr: true,
		},
		{
			name: "warning-free speculative constant",
			sql:  "select nth_value(a, bit_count('3 ')) over (order by a) from select_test.bind_select",
		},
		{
			name: "warning-free scalar constant",
			sql:  "select nth_value(1, bit_count('3 ')) over (order by 1)",
		},
		{
			name:    "warningful constant stays executable",
			sql:     "select nth_value(a, bit_count('3x')) over (order by a) from select_test.bind_select",
			wantErr: true,
		},
		{
			name:    "zero offset",
			sql:     "select nth_value(a, 0) over (order by a) from select_test.bind_select",
			wantErr: true,
		},
		{
			name:    "column offset",
			sql:     "select nth_value(a, a - 1) over (order by a) from select_test.bind_select",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)

			_, err = BuildPlan(ctx, stmt, false, nil)
			if !tc.wantErr {
				require.NoError(t, err)
				return
			}

			require.Error(t, err)
			require.Equal(t, "Incorrect arguments to nth_value", err.Error())
			moErr, ok := err.(*moerr.Error)
			require.True(t, ok)
			require.Equal(t, moerr.ER_WRONG_ARGUMENTS, moErr.MySQLCode())
			require.Equal(t, moerr.MySQLDefaultSqlState, moErr.SqlState())
		})
	}
}

func TestLagLeadRejectInvalidConstantOffset(t *testing.T) {
	ctx := newTestCompiler(t, true)
	for _, name := range []string{"lag", "lead"} {
		for _, offset := range []string{
			"-1",
			"0 - 1",
			"-1.5",
			"cast(-1 as decimal)",
			"null",
			"cast(null as signed)",
		} {
			t.Run(name+"/"+offset, func(t *testing.T) {
				sql := "select " + name + "(a, " + offset + ") over (order by a) from select_test.bind_select"
				stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
				require.NoError(t, err)

				_, err = BuildPlan(ctx, stmt, false, nil)
				require.EqualError(t, err, "Incorrect arguments to "+name)
				moErr, ok := err.(*moerr.Error)
				require.True(t, ok)
				require.Equal(t, moerr.ER_WRONG_ARGUMENTS, moErr.MySQLCode())
			})
		}

		for _, offset := range []string{"0", "1", "9223372036854775807"} {
			t.Run(name+"/valid/"+offset, func(t *testing.T) {
				sql := "select " + name + "(a, " + offset + ") over (order by a) from select_test.bind_select"
				stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
				require.NoError(t, err)

				mustBuildPlan(t, ctx, stmt)
			})
		}
	}
}

func TestPreparedNthValueAcceptsPositionalOffset(t *testing.T) {
	ctx := newTestCompiler(t, true)
	stmt := mustParseStmt(t, context.Background(), "select nth_value(a, ?) over (order by a) from select_test.bind_select")

	queryPlan, err := BuildPlan(ctx, stmt, true, nil)
	require.NoError(t, err)

	offset := firstWindowSpec(t, queryPlan).WindowFunc.GetF().Args[1]
	require.Equal(t, int32(types.T_text), offset.Typ.Id)
	require.Equal(t, int32(1), offset.GetP().Pos)

	require.NoError(t, NormalizePrepareParamRefs(context.Background(), queryPlan))
	filled, err := FillValuesOfParamsInPlan(context.Background(), queryPlan, []any{int64(2)})
	require.NoError(t, err)
	filledOffset := firstWindowSpec(t, filled).WindowFunc.GetF().Args[1]
	require.Equal(t, int32(types.T_text), filledOffset.Typ.Id)
	require.Equal(t, "2", filledOffset.GetLit().GetSval())

	for _, test := range []struct {
		name  string
		value any
	}{
		{name: "zero", value: int64(0)},
		{name: "negative", value: int64(-1)},
		{name: "float", value: float64(2.5)},
		{name: "SQL string", value: "2"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := FillValuesOfParamsInPlan(context.Background(), queryPlan, []any{test.value})
			require.Error(t, err)
			require.Equal(t, moerr.ER_WRONG_ARGUMENTS, err.(*moerr.Error).MySQLCode())
		})
	}

	nullFilled, err := FillValuesOfParamsInPlan(context.Background(), queryPlan, []any{nil})
	require.NoError(t, err)
	require.True(t, firstWindowSpec(t, nullFilled).WindowFunc.GetF().Args[1].GetLit().GetIsnull())

	binaryStringFilled, err := FillValuesOfParamsInPlan(context.Background(), queryPlan, []any{
		ParamValue{Value: "2", IsBinaryProtocol: true},
	})
	require.NoError(t, err)
	binaryStringOffset := firstWindowSpec(t, binaryStringFilled).WindowFunc.GetF().Args[1]
	require.Equal(t, int32(types.T_int64), binaryStringOffset.Typ.Id)
	require.Equal(t, int64(2), binaryStringOffset.GetLit().GetI64Val())

	binaryFilled, err := FillValuesOfParamsInPlan(context.Background(), queryPlan, []any{comStmtIntParam(2)})
	require.NoError(t, err)
	// A COM_STMT integer offset is a native integer, materialized as an integer literal.
	offsetLit := firstWindowSpec(t, binaryFilled).WindowFunc.GetF().Args[1].GetLit()
	require.NotNil(t, offsetLit)
	require.Equal(t, int64(2), offsetLit.GetI64Val(), offsetLit.String())

	logicPlan := mustPlanSQL(t, "prepare nth_param from 'select nth_value(a, ?) over (order by a) from select_test.bind_select'")
	prepare := logicPlan.GetDcl().GetPrepare()
	require.NotNil(t, prepare)
	require.Equal(t, []int32{int32(types.T_any)}, prepare.ParamTypes)
	preparedOffset := firstWindowSpec(t, prepare.Plan).WindowFunc.GetF().Args[1]
	require.Equal(t, int32(types.T_text), preparedOffset.Typ.Id)
	require.NotNil(t, preparedOffset.GetP())
}

func requirePreparedRangeFloor(t *testing.T, expr *planpb.Expr, pos int32) {
	t.Helper()
	require.Equal(t, int32(types.T_int64), expr.Typ.Id)
	require.Equal(t, "cast", expr.GetF().GetFunc().GetObjName())
	floor := expr.GetF().Args[0]
	require.Equal(t, "floor", floor.GetF().GetFunc().GetObjName())
	actual, ok := firstPlanParamPosition(floor)
	require.True(t, ok)
	require.Equal(t, pos, actual)
}

func TestPreparedWindowRangeFrameMarkers(t *testing.T) {
	optimizer := newTestOptimizer(t)
	stmts, err := parsers.Parse(
		optimizer.CurrentContext().GetContext(),
		dialect.MYSQL,
		"select sum(n_nationkey) over (order by n_nationkey range ? preceding) from nation",
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
	require.NoError(t, err)
	window := firstWindowSpec(t, queryPlan)
	requirePreparedRangeFloor(t, window.Frame.Start.Val, 1)
	require.Equal(t, planpb.FrameBound_CURRENT_ROW, window.Frame.End.Type)
	require.Nil(t, window.Frame.End.Val)
}

func TestPreparedWindowRangeFrameMarkersInBothBounds(t *testing.T) {
	optimizer := newTestOptimizer(t)
	stmts, err := parsers.Parse(
		optimizer.CurrentContext().GetContext(),
		dialect.MYSQL,
		"select sum(n_nationkey) over (order by n_nationkey range between ? preceding and ? following) from nation",
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
	require.NoError(t, err)
	window := firstWindowSpec(t, queryPlan)
	requirePreparedRangeFloor(t, window.Frame.Start.Val, 1)
	requirePreparedRangeFloor(t, window.Frame.End.Val, 2)
}

func TestPreparedWindowRangeFrameMarkerRequiresNumericOrder(t *testing.T) {
	optimizer := newTestOptimizer(t)
	stmts, err := parsers.Parse(
		optimizer.CurrentContext().GetContext(),
		dialect.MYSQL,
		"select sum(n_nationkey) over (order by cast('2026-01-01' as date) range ? preceding) from nation",
		1,
	)
	require.NoError(t, err)

	_, err = BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
	require.ErrorContains(t, err, "parameterized RANGE frame requires a numeric ORDER BY expression")
}

func TestPreparedWindowIntervalFrameMarkers(t *testing.T) {
	ctx := context.Background()
	prepared := mustPlanSQL(t, "prepare frame_interval from select sum(n_nationkey) over (order by cast('2026-01-01' as datetime) range between interval ? second preceding and interval ? day following) from nation")
	prepare := prepared.GetDcl().GetPrepare()
	require.Len(t, prepare.ParamTypes, 2)
	original := prepare.Plan.String()
	for _, tc := range []struct {
		value  string
		typ    types.Type
		binary bool
	}{
		{"1", types.T_int64.ToType(), false},
		{"1.5", types.New(types.T_decimal64, 2, 1), false},
		{"0.000001", types.T_text.ToType(), true},
		{"2", types.T_int64.ToType(), true},
	} {
		param := ParamValue{Value: tc.value, SourceType: tc.typ, HasSourceType: true, RuntimeType: tc.typ, HasRuntimeType: true, IsBinaryProtocol: tc.binary, RetainParamRef: true}
		filled, _, err := FillValuesOfParamsInPlanWithSpecialization(ctx, prepare.Plan, []any{param, param})
		require.NoError(t, err)
		window := firstWindowSpec(t, filled)
		for i, bound := range []*planpb.FrameBound{window.Frame.Start, window.Frame.End} {
			list := bound.Val.GetList().List
			require.Equal(t, int32(tc.typ.Oid), list[0].Typ.Id)
			require.Equal(t, []string{"second", "day"}[i], strings.ToLower(list[1].GetLit().GetSval()))
		}
		require.NoError(t, RestorePreparedRuntimeParamRefs(ctx, filled))
		for _, bound := range []*planpb.FrameBound{window.Frame.Start, window.Frame.End} {
			require.True(t, preparedExprContainsParam(bound.Val))
		}
		require.Equal(t, original, prepare.Plan.String())
	}
}

func TestWindowIntervalFrameRequiresTemporalRange(t *testing.T) {
	for _, tc := range []struct{ frame, order, errorText string }{
		{"rows", "cast('2026-01-01' as datetime)", "INTERVAL can only be used with RANGE"},
		{"range", "n_nationkey", "requires a temporal ORDER BY"},
	} {
		for _, value := range []string{"?", "1", "-1"} {
			optimizer := newTestOptimizer(t)
			stmts, err := parsers.Parse(optimizer.CurrentContext().GetContext(), dialect.MYSQL,
				"select sum(n_nationkey) over (order by "+tc.order+" "+tc.frame+" interval "+value+" day preceding) from nation", 1)
			require.NoError(t, err)
			_, err = BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
			require.ErrorContains(t, err, tc.errorText)
		}
	}
}

// A Year order key with a numeric RANGE offset must bind in one exact domain
// shared by the key and the offset (#33171): rule.GetConstantValue has no
// T_year literal, so folding the offset in the YEAR domain drops it and the
// executor reports a missing window frame bound parameter. DECIMAL(38,10)
// keeps integer YEAR values and fractional offsets uncoerced: the signed
// domain rounded 0.75 PRECEDING up to 1 (PR 33446 review 6102317432).
func TestYearKeyNumericRangeFrameBindsIntegerDistance(t *testing.T) {
	for _, tc := range []struct {
		frame    string
		desc     bool
		expected int64
	}{
		{"range between 1 preceding and current row", false, 1},
		{"range between 0.75 preceding and current row", false, 0},
		{"range between 0.999999999999 preceding and current row", false, 0},
		{"range between 0.99999999999999999999 preceding and current row", false, 0},
		{"range between unbounded preceding and 1.00000000000000000001 preceding", false, 2},
		{"range between current row and 1 following", false, 1},
		{"range between current row and 0.75 following", false, 0},
		{"range between unbounded preceding and 1.000000000001 preceding", false, 2},
		{"range between 0.999999999999 following and unbounded following", false, 1},
		{"range between 0.75 preceding and current row", true, 0},
		{"range between unbounded preceding and 0.75 preceding", true, 1},
	} {
		name := tc.frame
		if tc.desc {
			name += " desc"
		}
		t.Run(name, func(t *testing.T) {
			orderBy := "cast(2020 as year)"
			if tc.desc {
				orderBy += " desc"
			}
			sql := "select sum(x) over (order by " + orderBy + " " + tc.frame + ") from (select 1 x) t"
			optimizer := newTestOptimizer(t)
			stmts, err := parsers.Parse(optimizer.CurrentContext().GetContext(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
			require.NoError(t, err)
			window := firstWindowSpec(t, queryPlan)
			require.Equal(t, int32(types.T_int64), window.OrderBy[0].Expr.Typ.Id,
				"YEAR numeric RANGE must install the signed effective order key")
			bound := window.Frame.Start
			if bound == nil || bound.Val == nil {
				bound = window.Frame.End
			}
			require.NotNil(t, bound)
			require.NotNil(t, bound.Val)
			require.Equal(t, int32(types.T_int64), bound.Val.Typ.Id)
			lit := bound.Val.GetLit()
			require.NotNil(t, lit, "numeric offset must fold to a literal")
			i64, ok := lit.Value.(*planpb.Literal_I64Val)
			require.True(t, ok, "numeric offset must fold in the signed domain")
			require.Equal(t, tc.expected, i64.I64Val,
				"the offset must reduce to the integral distance of its frame membership")
		})
	}
}

// MySQL 8 rejects an INTERVAL bound on a Year order key during semantic
// checking, for EXPLAIN and SELECT alike, with ER 3589 (#33396). Either
// bounded side with an INTERVAL shape must be rejected at binding time --
// including a mixed numeric/interval frame -- instead of passing planning and
// failing in the executor with an internal unsupported-type error.
func TestYearKeyIntervalRangeFrameRejectedAtBinding(t *testing.T) {
	const rejection = "SQL parser error: Window '<unnamed window>' with RANGE frame has ORDER BY expression of numeric type, INTERVAL bound value not allowed"
	for _, frame := range []string{
		"range between interval 1 year preceding and current row",
		"range between current row and interval 1 year following",
		"range between interval 1 year preceding and interval 2 year following",
		"range between 1 preceding and interval 1 year following",
	} {
		t.Run(frame, func(t *testing.T) {
			sql := "select sum(x) over (order by cast(2020 as year) " + frame + ") from (select 1 x) t"
			optimizer := newTestOptimizer(t)
			stmts, err := parsers.Parse(optimizer.CurrentContext().GetContext(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			_, err = BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
			require.EqualError(t, err, rejection)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, moerr.ER_PARSE_ERROR, moErr.MySQLCode())
			require.Equal(t, "42000", moErr.SqlState())
		})
	}
}

func TestPreparedWindowNestedIntervalFrameMarkersAreUnsupported(t *testing.T) {
	for _, frameType := range []string{"rows", "range"} {
		t.Run(frameType, func(t *testing.T) {
			optimizer := newTestOptimizer(t)
			stmts, err := parsers.Parse(
				optimizer.CurrentContext().GetContext(),
				dialect.MYSQL,
				"select sum(n_nationkey) over (order by n_nationkey "+frameType+" between interval (? + 1) day preceding and current row) from nation",
				1,
			)
			require.NoError(t, err)

			_, err = BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
			require.ErrorContains(t, err, "prepared parameter markers in interval window frames")
		})
	}
}

func TestHasWindowFrameParamTraversesExpressionForms(t *testing.T) {
	param := func() tree.Expr { return tree.NewParamExpr(1) }
	literal := func() tree.Expr { return testNumVal(1) }
	tests := []struct {
		name string
		expr tree.Expr
	}{
		{
			name: "binary",
			expr: tree.NewBinaryExpr(tree.PLUS, param(), literal()),
		},
		{
			name: "comparison",
			expr: tree.NewComparisonExpr(tree.EQUAL, literal(), param()),
		},
		{
			name: "boolean",
			expr: tree.NewAndExpr(literal(), tree.NewNotExpr(param())),
		},
		{
			name: "case",
			expr: tree.NewCaseExpr(nil, []*tree.When{tree.NewWhen(literal(), param())}, literal()),
		},
		{
			name: "value of a call",
			expr: tree.NewValueOfIndex(&tree.FuncExpr{Func: tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("f")), Exprs: tree.Exprs{param()}}, 1),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.True(t, hasWindowFrameParam(tc.expr))
		})
	}
}

func TestHasWindowFrameParamRejectsExpressionFormsWithoutParameters(t *testing.T) {
	literal := func() tree.Expr { return testNumVal(1) }
	tests := []struct {
		name string
		expr tree.Expr
	}{
		{name: "literal", expr: literal()},
		{name: "binary", expr: tree.NewBinaryExpr(tree.PLUS, literal(), literal())},
		{name: "unary", expr: &tree.UnaryExpr{Expr: literal()}},
		{name: "comparison", expr: tree.NewComparisonExpr(tree.EQUAL, literal(), literal())},
		{name: "boolean", expr: tree.NewAndExpr(literal(), tree.NewNotExpr(literal()))},
		{name: "xor", expr: &tree.XorExpr{Left: literal(), Right: literal()}},
		{name: "or", expr: &tree.OrExpr{Left: literal(), Right: literal()}},
		{name: "is-null", expr: &tree.IsNullExpr{Expr: literal()}},
		{name: "paren", expr: &tree.ParenExpr{Expr: literal()}},
		{name: "tuple", expr: &tree.Tuple{Exprs: tree.Exprs{literal(), literal()}}},
		{name: "interval", expr: &tree.IntervalExpr{Expr: literal()}},
		{name: "default", expr: &tree.DefaultVal{Expr: literal()}},
		{name: "variable", expr: &tree.VarExpr{Expr: literal()}},
		{name: "case", expr: tree.NewCaseExpr(nil, []*tree.When{tree.NewWhen(literal(), literal())}, literal())},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.False(t, hasWindowFrameParam(tc.expr))
		})
	}

	require.False(t, isPreparedWindowIntervalBound(testScalarFuncExpr("interval", literal())))
}

func firstWindowSpec(t *testing.T, queryPlan *planpb.Plan) *planpb.WindowSpec {
	t.Helper()
	for _, node := range queryPlan.GetQuery().Nodes {
		for _, window := range node.WinSpecList {
			if window.GetW() != nil {
				return window.GetW()
			}
		}
	}
	require.Fail(t, "expected window spec in query plan")
	return nil
}

func allWindowSpecs(queryPlan *planpb.Plan) []*planpb.WindowSpec {
	var result []*planpb.WindowSpec
	for _, node := range queryPlan.GetQuery().Nodes {
		for _, window := range node.WinSpecList {
			if spec := window.GetW(); spec != nil {
				result = append(result, spec)
			}
		}
	}
	return result
}

func queryHasReachableTable(query *planpb.Query, table string) bool {
	visited := make(map[int32]struct{})
	var visit func(int32) bool
	visit = func(nodeID int32) bool {
		if _, ok := visited[nodeID]; ok || nodeID < 0 || int(nodeID) >= len(query.Nodes) {
			return false
		}
		visited[nodeID] = struct{}{}
		node := query.Nodes[nodeID]
		if node == nil {
			return false
		}
		if node.NodeType == planpb.Node_TABLE_SCAN && node.GetObjRef().GetObjName() == table {
			return true
		}
		for _, child := range node.Children {
			if visit(child) {
				return true
			}
		}
		return false
	}
	for _, step := range query.Steps {
		if visit(step) {
			return true
		}
	}
	return false
}

func buildNamedWindowPlan(t *testing.T, sql string) (*planpb.Plan, error) {
	t.Helper()
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	if err != nil {
		return nil, err
	}
	return BuildPlan(newTestCompiler(t, true), stmt, false, nil)
}

func TestNamedWindowSpecHelpers(t *testing.T) {
	ctx := context.Background()

	require.Nil(t, cloneWindowSpec(nil))
	original := &tree.WindowSpec{
		OrderBy: tree.OrderBy{
			nil,
			tree.NewOrder(testNumVal(1), tree.Ascending, tree.DefaultNullsPosition, false),
		},
		Frame: &tree.FrameClause{
			Start: &tree.FrameBound{Expr: testNumVal(2)},
			End:   &tree.FrameBound{Expr: testNumVal(3)},
		},
	}
	cloned := cloneWindowSpec(original)
	require.NotSame(t, original, cloned)
	require.Nil(t, cloned.OrderBy[0])
	require.NotSame(t, original.OrderBy[1], cloned.OrderBy[1])
	require.NotSame(t, original.Frame, cloned.Frame)
	require.NotSame(t, original.Frame.Start, cloned.Frame.Start)
	require.NotSame(t, original.Frame.End, cloned.Frame.End)

	ensureDefaultWindowFrame(nil)
	defaultFrame := &tree.WindowSpec{}
	ensureDefaultWindowFrame(defaultFrame)
	require.Equal(t, tree.Range, defaultFrame.Frame.Type)
	require.True(t, defaultFrame.Frame.Start.UnBounded)
	require.Equal(t, tree.Following, defaultFrame.Frame.End.Type)
	require.True(t, defaultFrame.Frame.End.UnBounded)
	existingFrame := defaultFrame.Frame
	ensureDefaultWindowFrame(defaultFrame)
	require.Same(t, existingFrame, defaultFrame.Frame)

	base := &tree.WindowSpec{
		PartitionBy: tree.Exprs{testNumVal(1)},
		Frame:       existingFrame,
	}
	local := &tree.WindowSpec{RefName: tree.NewCStr("base", 1)}
	inherited, err := inheritWindowSpec(ctx, base, local, "derived", "base")
	require.NoError(t, err)
	require.Len(t, inherited.PartitionBy, 1)
	require.False(t, inherited.HasFrame)
	require.Nil(t, inherited.Frame)
	require.Nil(t, inherited.RefName)

	_, err = resolveNamedWindowDefinitions(ctx, tree.WindowDefinitions{nil})
	require.ErrorContains(t, err, "Invalid named window definition")
	_, err = resolveNamedWindowDefinitions(ctx, tree.WindowDefinitions{{
		Name: tree.NewCStr("derived", 1),
		Spec: &tree.WindowSpec{RefName: tree.NewCStr("missing", 1)},
	}})
	require.ErrorContains(t, err, "Window name 'missing' is not defined")

	resolved, err := resolveWindowSpecReference(ctx, nil, nil)
	require.NoError(t, err)
	require.Nil(t, resolved)
	_, err = resolveWindowSpecReference(ctx, local, nil)
	require.ErrorContains(t, err, "Window name 'base' is not defined")

	named := map[string]*tree.WindowSpec{"base": base}
	referenced, err := resolveWindowSpecReference(ctx, &tree.WindowSpec{
		RefName:        tree.NewCStr("base", 1),
		ReferencedOnly: true,
	}, named)
	require.NoError(t, err)
	require.Nil(t, referenced.RefName)
	require.False(t, referenced.ReferencedOnly)
	require.Len(t, referenced.PartitionBy, 1)

	plainClause := &tree.SelectClause{}
	expanded, orderBy, err := expandNamedWindowReferences(ctx, plainClause, nil)
	require.NoError(t, err)
	require.Same(t, plainClause, expanded)
	require.Nil(t, orderBy)
}

func TestExpandNamedWindowReferencesAcrossClauses(t *testing.T) {
	windowRef := func(name string) *tree.FuncExpr {
		return testWindowFuncExpr(
			"sum",
			tree.FUNC_TYPE_DEFAULT,
			&tree.WindowSpec{
				RefName:        tree.NewCStr(name, 1),
				ReferencedOnly: true,
			},
			testNumVal(1),
		)
	}
	definitions := tree.WindowDefinitions{{
		Name: tree.NewCStr("base", 1),
		Spec: &tree.WindowSpec{PartitionBy: tree.Exprs{testNumVal(1)}},
	}}
	clause := &tree.SelectClause{
		Exprs:   tree.SelectExprs{{Expr: windowRef("base")}},
		Where:   &tree.Where{Expr: windowRef("base")},
		GroupBy: &tree.GroupByClause{GroupByExprsList: []tree.Exprs{{windowRef("base")}}},
		Having:  &tree.Where{Expr: windowRef("base")},
		Windows: definitions,
	}
	inputOrderBy := tree.OrderBy{
		nil,
		tree.NewOrder(windowRef("base"), tree.Ascending, tree.DefaultNullsPosition, false),
	}

	expanded, orderBy, err := expandNamedWindowReferences(context.Background(), clause, inputOrderBy)
	require.NoError(t, err)
	require.NotSame(t, clause, expanded)
	require.Nil(t, expanded.Exprs[0].Expr.(*tree.FuncExpr).WindowSpec.RefName)
	require.Nil(t, expanded.Where.Expr.(*tree.FuncExpr).WindowSpec.RefName)
	require.Nil(t, expanded.GroupBy.GroupByExprsList[0][0].(*tree.FuncExpr).WindowSpec.RefName)
	require.Nil(t, expanded.Having.Expr.(*tree.FuncExpr).WindowSpec.RefName)
	require.Nil(t, orderBy[0])
	require.Nil(t, orderBy[1].Expr.(*tree.FuncExpr).WindowSpec.RefName)
	require.NotSame(t, inputOrderBy[1], orderBy[1])

	badClause := &tree.SelectClause{
		Exprs:   tree.SelectExprs{{Expr: windowRef("missing")}},
		Windows: definitions,
	}
	expanded, orderBy, err = expandNamedWindowReferences(context.Background(), badClause, nil)
	require.ErrorContains(t, err, "Window name 'missing' is not defined")
	require.Nil(t, expanded)
	require.Nil(t, orderBy)
}

func TestBuildPlanNamedWindows(t *testing.T) {
	t.Run("reuse", func(t *testing.T) {
		queryPlan, err := buildNamedWindowPlan(t, `
			select sum(n_nationkey) over win, rank() over win
			from nation
			window win as (partition by n_regionkey order by n_nationkey)`)
		require.NoError(t, err)
		windows := allWindowSpecs(queryPlan)
		require.Len(t, windows, 2)
		for _, window := range windows {
			require.Len(t, window.PartitionBy, 1)
			require.Len(t, window.OrderBy, 1)
			require.Equal(t, planpb.FrameClause_RANGE, window.Frame.Type)
			require.Equal(t, planpb.FrameBound_CURRENT_ROW, window.Frame.End.Type)
		}
	})

	t.Run("forward inheritance", func(t *testing.T) {
		queryPlan, err := buildNamedWindowPlan(t, `
			select sum(n_nationkey) over ordered_win
			from nation
			window ordered_win as (base_win order by n_nationkey rows unbounded preceding),
			       base_win as (partition by n_regionkey)`)
		require.NoError(t, err)
		window := firstWindowSpec(t, queryPlan)
		require.Len(t, window.PartitionBy, 1)
		require.Len(t, window.OrderBy, 1)
		require.Equal(t, planpb.FrameClause_ROWS, window.Frame.Type)
		require.Equal(t, planpb.FrameBound_CURRENT_ROW, window.Frame.End.Type)
	})

	t.Run("bounded rows frame", func(t *testing.T) {
		queryPlan, err := buildNamedWindowPlan(t, `
			select sum(n_nationkey) over framed
			from nation
			window framed as (partition by n_regionkey order by n_nationkey
			                  rows between 1 preceding and current row)`)
		require.NoError(t, err)
		window := firstWindowSpec(t, queryPlan)
		require.Equal(t, planpb.FrameClause_ROWS, window.Frame.Type)
		require.NotNil(t, window.Frame.Start.Val)
		require.Equal(t, planpb.FrameBound_CURRENT_ROW, window.Frame.End.Type)
	})

	t.Run("consumer specific range validation", func(t *testing.T) {
		_, inlineErr := buildNamedWindowPlan(t, `
			select rank() over (order by n_name range 1 preceding)
			from nation`)
		_, namedErr := buildNamedWindowPlan(t, `
			select rank() over win
			from nation
			window win as (order by n_name range 1 preceding)`)
		require.NoError(t, inlineErr)
		require.NoError(t, namedErr)
	})

	t.Run("cte subquery validation is isolated", func(t *testing.T) {
		_, err := buildNamedWindowPlan(t, `
			with c as (select n_nationkey from nation)
			select n_nationkey
			from c
			window win as (order by (select max(n_nationkey) from c))`)
		require.NoError(t, err)
	})
}

func TestBuildPlanDefaultValueWindowFrames(t *testing.T) {
	tests := []struct {
		name         string
		sql          string
		frameType    planpb.FrameClause_FrameType
		endType      planpb.FrameBound_BoundType
		endUnbounded bool
	}{
		{
			name:      "first value uses ordered default frame",
			sql:       "select first_value(n_nationkey) over (order by n_regionkey) from nation",
			frameType: planpb.FrameClause_RANGE,
			endType:   planpb.FrameBound_CURRENT_ROW,
		},
		{
			name:      "last value uses ordered default frame",
			sql:       "select last_value(n_nationkey) over (order by n_regionkey) from nation",
			frameType: planpb.FrameClause_RANGE,
			endType:   planpb.FrameBound_CURRENT_ROW,
		},
		{
			name:      "nth value uses ordered default frame",
			sql:       "select nth_value(n_nationkey, 2) over (order by n_regionkey) from nation",
			frameType: planpb.FrameClause_RANGE,
			endType:   planpb.FrameBound_CURRENT_ROW,
		},
		{
			name:         "lag remains frame independent",
			sql:          "select lag(n_nationkey) over (order by n_regionkey) from nation",
			frameType:    planpb.FrameClause_ROWS,
			endType:      planpb.FrameBound_FOLLOWING,
			endUnbounded: true,
		},
		{
			name:         "lead remains frame independent",
			sql:          "select lead(n_nationkey) over (order by n_regionkey) from nation",
			frameType:    planpb.FrameClause_ROWS,
			endType:      planpb.FrameBound_FOLLOWING,
			endUnbounded: true,
		},
		{
			name: "explicit full frame is preserved",
			sql: `select last_value(n_nationkey) over (
				order by n_regionkey rows between unbounded preceding and unbounded following
			) from nation`,
			frameType:    planpb.FrameClause_ROWS,
			endType:      planpb.FrameBound_FOLLOWING,
			endUnbounded: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			queryPlan, err := buildNamedWindowPlan(t, tc.sql)
			require.NoError(t, err)
			window := firstWindowSpec(t, queryPlan)
			require.Equal(t, tc.frameType, window.Frame.Type)
			require.Equal(t, planpb.FrameBound_PRECEDING, window.Frame.Start.Type)
			require.True(t, window.Frame.Start.UnBounded)
			require.Equal(t, tc.endType, window.Frame.End.Type)
			require.Equal(t, tc.endUnbounded, window.Frame.End.UnBounded)
		})
	}
}

func TestPreparedNamedWindowParameterMetadata(t *testing.T) {
	tests := []namedSQL{
		{"used", "select sum(n_nationkey) over w from nation window w as (order by n_nationkey rows ? preceding)"},
		{"unused", "select 1 from nation window w as (order by n_nationkey rows ? preceding)"},
		{"reused by multiple functions",
			"select sum(n_nationkey) over w, avg(n_nationkey) over w from nation window w as (order by n_nationkey rows ? preceding)"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			logicPlan := mustPlanSQL(t, "prepare named_window_param from '"+test.sql+"'")
			prepare := logicPlan.GetDcl().GetPrepare()
			require.Equal(t, []int32{int32(types.T_any)}, prepare.ParamTypes)
			require.Len(t, prepare.Plan.GetQuery().Params, 1)
			require.Equal(t, int32(0), prepare.Plan.GetQuery().Params[0].GetP().Pos)
		})
	}

	t.Run("nested definitions are globally deduplicated", func(t *testing.T) {
		logicPlan := mustPlanSQL(t, `prepare nested_named_window_param from '
				select 1 from nation
				window outer_w as (order by (
					select 1 from nation
					window inner_w as (order by n_nationkey rows ? preceding)
				))'`)
		prepare := logicPlan.GetDcl().GetPrepare()
		require.Equal(t, []int32{int32(types.T_any)}, prepare.ParamTypes)
		require.Len(t, prepare.Plan.GetQuery().Params, 1)
	})
}

func TestNamedWindowValidationRetainsDependencies(t *testing.T) {
	const sql = "select 1 from nation window unused_w as (order by (select r_name from region limit 1))"

	t.Run("ordinary plan", func(t *testing.T) {
		queryPlan, err := buildNamedWindowPlan(t, sql)
		require.NoError(t, err)
		dependencies := queryPlan.GetQuery().GetCatalogDependencies()
		require.Len(t, dependencies, 2)
		require.ElementsMatch(t, []string{"nation", "region"}, []string{dependencies[0].ObjName, dependencies[1].ObjName})
		require.False(t, queryHasReachableTable(queryPlan.GetQuery(), "region"))
	})

	t.Run("used window control", func(t *testing.T) {
		queryPlan, err := buildNamedWindowPlan(t,
			"select sum(n_nationkey) over unused_w from nation window unused_w as (order by (select r_name from region limit 1))")
		require.NoError(t, err)
		dependencies := queryPlan.GetQuery().GetCatalogDependencies()
		require.Len(t, dependencies, 2)
		require.ElementsMatch(t, []string{"nation", "region"}, []string{dependencies[0].ObjName, dependencies[1].ObjName})
	})

	t.Run("folded correlated scalar", func(t *testing.T) {
		queryPlan, err := buildNamedWindowPlan(t,
			"select n.n_nationkey from nation n window unused_w as (order by null + (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0))")
		require.NoError(t, err)
		query := queryPlan.GetQuery()
		require.False(t, queryHasReachableTable(query, "region"))
		var retained bool
		for _, node := range query.Nodes {
			retained = retained || IsValidationPrivilegeCarrier(node) && node.GetObjRef().GetObjName() == "region"
		}
		require.True(t, retained, "the folded window source must still be authorized")
		var dependency bool
		for _, ref := range query.CatalogDependencies {
			dependency = dependency || ref.ObjName == "region"
		}
		require.True(t, dependency, "the source must remain a catalog dependency")
	})

	t.Run("prepare schema invalidation", func(t *testing.T) {
		logicPlan := mustPlanSQL(t, "prepare unused_named_window_dependency from '"+sql+"'")
		prepare := logicPlan.GetDcl().GetPrepare()
		require.Len(t, prepare.GetSchemas(), 2)
		refs := map[string]bool{}
		for _, schema := range prepare.GetSchemas() {
			refs[schema.GetObjName()] = true
		}
		require.Equal(t, map[string]bool{"nation": true, "region": true}, refs)
	})
}

func TestDependentPlanRetainsNamedWindowValidationPrivilegeCarriers(t *testing.T) {
	queryPlan, err := buildNamedWindowPlan(t, `
		SELECT n.n_nationkey,
		       (SELECT n.n_regionkey FROM region r
		         WHERE r.r_regionkey > n.n_regionkey LIMIT 0)
		  FROM nation n
		 WINDOW unused_w AS (ORDER BY (SELECT c.c_custkey FROM customer c LIMIT 1))`)
	require.NoError(t, err)
	query := queryPlan.GetQuery()
	require.NotNil(t, query.GetCorrelation(), "the correlated LIMIT 0 query uses the dependent-plan path")
	require.False(t, queryHasReachableTable(query, "customer"), "the unused window source must remain non-executable")
	var retained bool
	for _, node := range query.GetNodes() {
		if node.GetNodeType() == planpb.Node_TABLE_SCAN && node.GetObjRef().GetObjName() == "customer" {
			retained = true
			break
		}
	}
	require.True(t, retained, "authorization must see the validation-only source carrier")
}

func TestOptimizerRetainsNamedWindowValidationPrivilegeCarriers(t *testing.T) {
	tests := []struct {
		name      string
		sql       string
		dependent bool
	}{
		{
			name: "ordinary plan",
			sql:  "SELECT n.n_nationkey FROM nation n WINDOW unused_w AS (ORDER BY (SELECT c.c_custkey FROM customer c LIMIT 1))",
		},
		{
			name: "dependent plan",
			sql: `SELECT n.n_nationkey,
			       (SELECT n.n_regionkey FROM region r
			         WHERE r.r_regionkey > n.n_regionkey LIMIT 0)
			  FROM nation n
			 WINDOW unused_w AS (ORDER BY (SELECT c.c_custkey FROM customer c LIMIT 1))`,
			dependent: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmt := mustParseStmt(t, context.Background(), test.sql)
			ctx := newTestCompiler(t, true)
			query, err := NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
			require.NoError(t, err)
			if test.dependent {
				require.NotNil(t, query.GetCorrelation())
			} else {
				require.Nil(t, query.GetCorrelation())
			}
			require.False(t, queryHasReachableTable(query, "customer"), "validation-only source must not execute")
			var carrier *planpb.Node
			for _, node := range query.GetNodes() {
				if node.GetNodeType() == planpb.Node_TABLE_SCAN && node.GetObjRef().GetObjName() == "customer" {
					carrier = node
					break
				}
			}
			require.NotNil(t, carrier, "optimizer must retain the authorization carrier")
			require.Equal(t, validationPrivilegeCarrierExtraOptions, carrier.GetExtraOptions())
		})
	}
}

func TestWindowValidationPrivilegeCarriersAreCompactAndDeduplicated(t *testing.T) {
	owner := newSelectBuilder(t)
	validation := newSelectBuilder(t)
	wideTable := &planpb.TableDef{
		TableType: "ordinary", Name: "region", TblId: 42, Version: 7, DbName: "tpch", DbId: 3,
		Cols: make([]*planpb.ColDef, 1024),
	}
	ordinary := &planpb.Node{
		NodeType: planpb.Node_TABLE_SCAN,
		ObjRef:   &planpb.ObjectRef{SchemaName: "tpch", ObjName: "region", Obj: 1},
		TableDef: wideTable,
	}
	validation.qry.Nodes = append(validation.qry.Nodes, ordinary)
	for i := 0; i < maxWindowsPerQueryBlock-1; i++ {
		validation.qry.Nodes = append(validation.qry.Nodes, ordinary)
	}
	validation.qry.Nodes = append(validation.qry.Nodes,
		&planpb.Node{
			NodeType: planpb.Node_EXTERNAL_SCAN,
			ObjRef:   &planpb.ObjectRef{SchemaName: "mongodb", ObjName: "events", Obj: 2},
			TableDef: wideTable,
			ExternScan: &planpb.ExternScan{
				Type: int32(planpb.ExternType_MONGODB_TB),
			},
		},
		&planpb.Node{
			NodeType: planpb.Node_FUNCTION_SCAN,
			ObjRef:   &planpb.ObjectRef{SchemaName: "tpch", ObjName: "nation", Obj: 3},
			TableDef: &planpb.TableDef{TableType: "func_table", TblFunc: &planpb.TableFunction{Name: "table_changes"}, Cols: wideTable.Cols},
		},
		&planpb.Node{
			NodeType: planpb.Node_EXTERNAL_SCAN,
			ObjRef:   &planpb.ObjectRef{SchemaName: "external", ObjName: "ignored", Obj: 4},
			ExternScan: &planpb.ExternScan{
				Type: int32(planpb.ExternType_EXTERNAL_TB),
			},
		},
	)

	mergeValidationPrivilegeCarriers(owner, validation)
	require.Len(t, owner.validationPrivilegeCarriers, 3)

	carriers := make(map[string]*planpb.Node)
	for _, carrier := range owner.validationPrivilegeCarriers {
		carriers[carrier.GetObjRef().GetObjName()] = carrier
		require.Empty(t, carrier.GetTableDef().GetCols())
	}
	require.Equal(t, planpb.Node_TABLE_SCAN, carriers["region"].GetNodeType())
	require.Equal(t, uint32(7), carriers["region"].GetTableDef().GetVersion())
	require.Equal(t, int32(planpb.ExternType_MONGODB_TB), carriers["events"].GetExternScan().GetType())
	require.Equal(t, planpb.Node_FUNCTION_SCAN, carriers["nation"].GetNodeType())
	require.Equal(t, "table_changes", carriers["nation"].GetTableDef().GetTblFunc().GetName())

	// A different view path is a distinct authorization context, even for the
	// same relation and snapshot.
	validation.qry.Nodes = []*planpb.Node{{
		NodeType: planpb.Node_TABLE_SCAN,
		ObjRef:   ordinary.ObjRef,
		TableDef: wideTable,
		ViewPath: []*planpb.ViewStep{{DatabaseName: "tpch", ViewName: "region_view", Snapshot: &planpb.Snapshot{Tenant: &planpb.SnapshotTenant{}}}},
	}}
	mergeValidationPrivilegeCarriers(owner, validation)
	require.Len(t, owner.validationPrivilegeCarriers, 4)
	// An inner snapshot difference cannot disappear when compacting carriers.
	validation.qry.Nodes[0].ViewPath[0].Snapshot.TS = &timestamp.Timestamp{PhysicalTime: 42, LogicalTime: 7}
	mergeValidationPrivilegeCarriers(owner, validation)
	require.Len(t, owner.validationPrivilegeCarriers, 5)
	validation.qry.Nodes[0].ViewPath[0].Snapshot.TS.LogicalTime = 8
	require.Equal(t, uint32(7), owner.validationPrivilegeCarriers[4].ViewPath[0].Snapshot.TS.LogicalTime)

}

func TestWindowValidationPrivilegeCarrierExternalSelectScans(t *testing.T) {
	for _, externType := range []planpb.ExternType{
		planpb.ExternType_EXTERNAL_TB,
		planpb.ExternType_MONGODB_TB,
		planpb.ExternType_DATASTREAM_TB,
		planpb.ExternType_FOREIGN_TB,
		planpb.ExternType_ICEBERG_TB,
		planpb.ExternType_KAFKA_TB,
	} {
		t.Run(externType.String(), func(t *testing.T) {
			carrier := validationPrivilegeCarrier(&planpb.Node{
				NodeType: planpb.Node_EXTERNAL_SCAN,
				ObjRef:   &planpb.ObjectRef{SchemaName: "external_db", ObjName: "events"},
				TableDef: &planpb.TableDef{
					TableType: catalog.SystemExternalRel,
					Cols:      make([]*planpb.ColDef, 4),
				},
				ExternScan: &planpb.ExternScan{Type: int32(externType)},
			})
			require.NotNil(t, carrier)
			require.Equal(t, int32(externType), carrier.GetExternScan().GetType())
			require.Equal(t, catalog.SystemExternalRel, carrier.GetTableDef().GetTableType())
			require.Empty(t, carrier.GetTableDef().GetCols())
		})
	}

	for _, externType := range []planpb.ExternType{
		planpb.ExternType_LOAD,
		planpb.ExternType_RESULT_SCAN,
	} {
		t.Run("exclude "+externType.String(), func(t *testing.T) {
			carrier := validationPrivilegeCarrier(&planpb.Node{
				NodeType:   planpb.Node_EXTERNAL_SCAN,
				ObjRef:     &planpb.ObjectRef{SchemaName: "external_db", ObjName: "events"},
				TableDef:   &planpb.TableDef{TableType: catalog.SystemExternalRel},
				ExternScan: &planpb.ExternScan{Type: int32(externType)},
			})
			require.Nil(t, carrier)
		})
	}
}

func namedWindowsSQL(prefix string, count int) string {
	var sql strings.Builder
	for i := 0; i < count; i++ {
		if i > 0 {
			sql.WriteString(", ")
		}
		sql.WriteString(prefix)
		sql.WriteString(strconv.Itoa(i))
		sql.WriteString(" as ()")
	}
	return sql.String()
}

func TestNamedWindowLimitPerQueryBlock(t *testing.T) {
	t.Run("127 named windows", func(t *testing.T) {
		_, err := buildNamedWindowPlan(t, "select 1 from nation window "+namedWindowsSQL("w", 127))
		require.NoError(t, err)
	})

	t.Run("128 named windows", func(t *testing.T) {
		_, err := buildNamedWindowPlan(t, "select 1 from nation window "+namedWindowsSQL("w", 128))
		require.Error(t, err)
		moErr, ok := err.(*moerr.Error)
		require.True(t, ok)
		require.Equal(t, moerr.ER_TOO_MANY_WINDOWS, moErr.MySQLCode())
		require.ErrorContains(t, err, "Too many windows in SELECT: 128. Maximum allowed is 127")
	})

	t.Run("named plus implicit", func(t *testing.T) {
		_, err := buildNamedWindowPlan(t,
			"select row_number() over (), rank() over () from nation window "+namedWindowsSQL("w", 125))
		require.NoError(t, err)
		_, err = buildNamedWindowPlan(t,
			"select row_number() over () from nation window "+namedWindowsSQL("w", 126))
		require.NoError(t, err)

		_, err = buildNamedWindowPlan(t,
			"select row_number() over (), rank() over () from nation window "+namedWindowsSQL("w", 126))
		require.ErrorContains(t, err, "Too many windows in SELECT: 128. Maximum allowed is 127")
	})

	t.Run("named references reuse but parenthesized references are implicit", func(t *testing.T) {
		_, err := buildNamedWindowPlan(t,
			"select row_number() over w0 from nation window "+namedWindowsSQL("w", 127))
		require.NoError(t, err)

		_, err = buildNamedWindowPlan(t,
			"select row_number() over (w0) from nation window "+namedWindowsSQL("w", 127))
		require.ErrorContains(t, err, "Too many windows in SELECT: 128. Maximum allowed is 127")
	})

	t.Run("nested selects have independent limits", func(t *testing.T) {
		sql := "select (select 1 from nation window " + namedWindowsSQL("inner_w", 127) +
			") from nation window " + namedWindowsSQL("outer_w", 127)
		_, err := buildNamedWindowPlan(t, sql)
		require.NoError(t, err)
	})
}

func TestSnapshotWindowValidationCTEState(t *testing.T) {
	builder := newSelectBuilder(t)
	ctx := NewBindContext(builder, nil)
	declarationCtx := NewBindContext(builder, nil)
	declarationCtx.views = []string{"original_view"}
	ref := &CTERef{
		isRecursive:    true,
		declarationCtx: declarationCtx,
		occurrences:    []cteOccurrence{{rootID: 7, rootTag: 8}},
	}
	ctx.cteByName = map[string]*CTERef{"c": ref}

	restore := snapshotWindowValidationCTEState(ctx)
	ref.isRecursive = false
	ref.occurrences = append(ref.occurrences, cteOccurrence{rootID: 70, rootTag: 80})
	ref.hasNestedRef = true
	ref.hasNestedUse = true
	declarationCtx.views = append(declarationCtx.views, "validation_view")
	restore()

	require.True(t, ref.isRecursive)
	require.Equal(t, []cteOccurrence{{rootID: 7, rootTag: 8}}, ref.occurrences)
	require.False(t, ref.hasNestedRef)
	require.False(t, ref.hasNestedUse)
	require.Equal(t, []string{"original_view"}, declarationCtx.views)
}

func TestBuildPlanRejectsInvalidNamedWindows(t *testing.T) {
	tests := []struct {
		name      string
		sql       string
		wantErr   string
		mysqlCode uint16
		sqlState  string
	}{
		{
			name:      "unknown",
			sql:       "select sum(n_nationkey) over missing from nation",
			wantErr:   "Window name 'missing' is not defined",
			mysqlCode: moerr.ER_WINDOW_NO_SUCH_WINDOW,
		},
		{
			name:      "duplicate",
			sql:       "select 1 from nation window w as (), w as ()",
			wantErr:   "Window 'w' is defined twice",
			mysqlCode: moerr.ER_WINDOW_DUPLICATE_NAME,
		},
		{
			name:      "cycle",
			sql:       "select 1 from nation window w1 as (w2), w2 as (w1)",
			wantErr:   "circularity",
			mysqlCode: moerr.ER_WINDOW_CIRCULARITY_IN_WINDOW_GRAPH,
		},
		{
			name:      "inherited partition",
			sql:       "select 1 from nation window w1 as (), w2 as (w1 partition by n_regionkey)",
			wantErr:   "cannot define partitioning",
			mysqlCode: moerr.ER_WINDOW_NO_CHILD_PARTITIONING,
		},
		{
			name:      "inherited order",
			sql:       "select 1 from nation window w1 as (order by n_regionkey), w2 as (w1 order by n_nationkey)",
			wantErr:   "Window 'w2' cannot inherit 'w1' since both contain an ORDER BY clause.",
			mysqlCode: moerr.ER_WINDOW_NO_REDEFINE_ORDER_BY,
		},
		{
			name:      "inline inherited order",
			sql:       "select sum(n_nationkey) over (w1 order by n_regionkey) from nation window w1 as (order by n_name)",
			wantErr:   "Window '<unnamed window>' cannot inherit 'w1' since both contain an ORDER BY clause.",
			mysqlCode: moerr.ER_WINDOW_NO_REDEFINE_ORDER_BY,
		},
		{
			name:      "inherited frame",
			sql:       "select 1 from nation window w1 as (rows unbounded preceding), w2 as (w1)",
			wantErr:   "has a frame definition",
			mysqlCode: moerr.ER_WINDOW_NO_INHERIT_FRAME,
		},
		{
			name:    "unused unknown column",
			sql:     "select 1 from nation window w as (partition by no_such_column)",
			wantErr: "no_such_column",
		},
		{
			name:    "unused nested window",
			sql:     "select 1 from nation window w as (partition by row_number() over ())",
			wantErr: "cannot use the window function",
		},
		{
			name:      "unused inverted frame",
			sql:       "select 1 from nation window w as (rows between 1 following and 1 preceding)",
			wantErr:   "frame start cannot be after frame end.",
			mysqlCode: moerr.ER_PARSE_ERROR,
			sqlState:  "42000",
		},
		{
			name:    "unused illegal frame",
			sql:     "select 1 from nation window w as (rows between unbounded following and current row)",
			wantErr: "frame start cannot be UNBOUNDED FOLLOWING",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := buildNamedWindowPlan(t, test.sql)
			require.ErrorContains(t, err, test.wantErr)
			if test.mysqlCode != 0 {
				moErr := err.(*moerr.Error)
				require.Equal(t, test.mysqlCode, moErr.MySQLCode())
				sqlState := test.sqlState
				if sqlState == "" {
					sqlState = moerr.MySQLDefaultSqlState
				}
				require.Equal(t, sqlState, moErr.SqlState())
			}
		})
	}
}

func TestResolveNamedWindowDefinitionsReportsFirstDefinitionError(t *testing.T) {
	ctx := context.Background()
	definitions := tree.WindowDefinitions{
		{
			Name: tree.NewCStr("first", 1),
			Spec: &tree.WindowSpec{RefName: tree.NewCStr("MissingFirst", 1)},
		},
		{
			Name: tree.NewCStr("second", 1),
			Spec: &tree.WindowSpec{RefName: tree.NewCStr("missing_second", 1)},
		},
	}

	for range 1000 {
		_, err := resolveNamedWindowDefinitions(ctx, definitions)
		require.ErrorContains(t, err, "Window name 'MissingFirst' is not defined")
		moErr := err.(*moerr.Error)
		require.Equal(t, moerr.ER_WINDOW_NO_SUCH_WINDOW, moErr.MySQLCode())
		require.Equal(t, moerr.MySQLDefaultSqlState, moErr.SqlState())
	}
}

func requirePreparedRowsFrameParam(t *testing.T, expr *planpb.Expr, pos int32) {
	requirePreparedWindowFrameParam(t, expr, types.T_uint64, pos)
}

func requirePreparedWindowFrameParam(t *testing.T, expr *planpb.Expr, typ types.T, pos int32) {
	t.Helper()
	require.Equal(t, int32(typ), expr.Typ.Id)
	cast := expr.GetF()
	require.NotNil(t, cast)
	require.Equal(t, "cast", cast.Func.ObjName)
	require.NotEmpty(t, cast.Args)
	param := cast.Args[0].GetP()
	require.NotNil(t, param)
	require.Equal(t, pos, param.Pos)
}

func TestProjectionAndHavingBinderBindExprOnWindowAlias(t *testing.T) {
	builder := newSelectBuilder(t)
	bindCtx := NewBindContext(builder, nil)
	bindCtx.windowTag = builder.GenNewBindTag()

	windowExpr := testLagWindowExpr()
	astStr := tree.String(windowExpr, dialect.MYSQL)
	bindCtx.windowByAst[astStr] = 0
	bindCtx.windows = []*planpb.Expr{{Typ: planpb.Type{Id: int32(types.T_int64)}}}

	havingBinder := NewHavingBinder(builder, bindCtx)
	havingExpr, err := havingBinder.BindExpr(windowExpr, 0, true)
	require.NoError(t, err)
	require.Equal(t, bindCtx.windowTag, havingExpr.GetCol().RelPos)
	require.Equal(t, int32(0), havingExpr.GetCol().ColPos)

	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	projExpr, err := projectionBinder.BindExpr(windowExpr, 0, true)
	require.NoError(t, err)
	require.Equal(t, bindCtx.windowTag, projExpr.GetCol().RelPos)
	require.Equal(t, int32(0), projExpr.GetCol().ColPos)
}

func TestProjectionBinderBindWinFuncCachesWindowExpr(t *testing.T) {
	builder := newSelectBuilder(t)
	bindCtx := NewBindContext(builder, nil)
	bindCtx.windowTag = builder.GenNewBindTag()

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)

	firstExpr, err := projectionBinder.BindWinFunc("lag", testLagWindowExpr(), 0, true)
	require.NoError(t, err)
	require.Len(t, bindCtx.windows, 1)
	require.Equal(t, bindCtx.windowTag, firstExpr.GetCol().RelPos)
	require.Equal(t, int32(0), firstExpr.GetCol().ColPos)

	windowSpec := bindCtx.windows[0].GetW()
	require.Equal(t, "lag", windowSpec.Name)
	require.Len(t, windowSpec.PartitionBy, 1)
	require.Len(t, windowSpec.OrderBy, 1)
	require.Equal(t, planpb.FrameClause_ROWS, windowSpec.Frame.Type)
	require.True(t, windowSpec.Frame.Start.UnBounded)
	require.True(t, windowSpec.Frame.End.UnBounded)
	require.Equal(t, planpb.OrderBySpec_DESC|planpb.OrderBySpec_NULLS_LAST|planpb.OrderBySpec_INTERNAL, windowSpec.OrderBy[0].Flag)

	secondExpr, err := projectionBinder.BindWinFunc("lag", testLagWindowExpr(), 0, true)
	require.NoError(t, err)
	require.Len(t, bindCtx.windows, 1)
	require.Equal(t, firstExpr.GetCol().RelPos, secondExpr.GetCol().RelPos)
	require.Equal(t, firstExpr.GetCol().ColPos, secondExpr.GetCol().ColPos)
}

func TestProjectionBinderRejectsNestedWindowFuncFromSQL(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx(t)
	bindCtx.windowTag = builder.GenNewBindTag()

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)

	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		"select sum(row_number() over (order by a)) over () from select_test.bind_select",
		1,
	)
	require.NoError(t, err)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)

	_, err = projectionBinder.BindExpr(selectClause.Exprs[0].Expr, 0, true)
	require.ErrorContains(t, err, "You cannot use the window function 'row_number' in this context")
}

func TestBuildPlanWindowDependencyValidation(t *testing.T) {
	ctx := newTestCompiler(t, true)

	tests := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "alias in argument",
			sql:     "select row_number() over () as rn, sum(rn) over () from select_test.bind_select",
			wantErr: "window function result in another window function",
		},
		{
			name:    "alias in partition by",
			sql:     "select row_number() over () as rn, sum(a) over (partition by rn) from select_test.bind_select",
			wantErr: "window function result in another window function",
		},
		{
			name:    "alias in window order by",
			sql:     "select row_number() over () as rn, sum(a) over (order by rn) from select_test.bind_select",
			wantErr: "window function result in another window function",
		},
		{
			name:    "nested window in function-local order by",
			sql:     "select group_concat(a order by row_number() over ()) over () from select_test.bind_select",
			wantErr: "You cannot use the window function 'row_number' in this context",
		},
		{
			name:    "function-local order by is explicit unsupported behavior",
			sql:     "select group_concat(a order by a) over () from select_test.bind_select",
			wantErr: "function-local ORDER BY in window function",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			_, err = BuildPlan(ctx, stmts[0], false, nil)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}

	positiveSQL := []string{
		"select row_number() over (order by a), sum(a) over () from select_test.bind_select",
		"select sum(sum(a)) over () from select_test.bind_select group by b",
		"select sum((select row_number() over ())) over () from select_test.bind_select",
	}
	for _, sql := range positiveSQL {
		stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		_, err = BuildPlan(ctx, stmts[0], false, nil)
		require.NoError(t, err, sql)
	}
}

func TestHavingBinderBindWinFuncCoversFrameAndGuard(t *testing.T) {
	t.Run("inside aggregate rejects window func", func(t *testing.T) {
		builder := newSelectBuilder(t)
		bindCtx := NewBindContext(builder, nil)
		bindCtx.windowTag = builder.GenNewBindTag()

		havingBinder := NewHavingBinder(builder, bindCtx)
		havingBinder.insideAgg = true

		_, err := havingBinder.BindWinFunc("lag", testLagWindowExpr(), 0, true)
		require.Error(t, err)
	})

	t.Run("range frame binds frame constants", func(t *testing.T) {
		builder := newSelectBuilder(t)
		bindCtx := NewBindContext(builder, nil)
		bindCtx.windowTag = builder.GenNewBindTag()

		havingBinder := NewHavingBinder(builder, bindCtx)
		expr, err := havingBinder.BindWinFunc("sum", testRangeWindowExpr(), 0, true)
		require.NoError(t, err)
		require.Equal(t, bindCtx.windowTag, expr.GetCol().RelPos)
		require.Len(t, bindCtx.windows, 1)

		windowSpec := bindCtx.windows[0].GetW()
		require.Equal(t, planpb.FrameClause_RANGE, windowSpec.Frame.Type)
		require.NotNil(t, windowSpec.Frame.Start.Val)
		require.NotNil(t, windowSpec.Frame.End.Val)
	})
}

func TestBindWindowFuncExprValidationAndHelpers(t *testing.T) {
	t.Run("find nested window function across expression shapes", func(t *testing.T) {
		nested := testRowNumberWindowExpr()
		tests := []struct {
			name string
			expr tree.Expr
		}{
			{name: "binary", expr: &tree.BinaryExpr{Left: testNumVal(1), Right: nested}},
			{name: "unary", expr: &tree.UnaryExpr{Expr: nested}},
			{name: "comparison", expr: tree.NewComparisonExpr(tree.EQUAL, testNumVal(1), nested)},
			{name: "and", expr: &tree.AndExpr{Left: testNumVal(1), Right: nested}},
			{name: "xor", expr: &tree.XorExpr{Left: testNumVal(1), Right: nested}},
			{name: "or", expr: &tree.OrExpr{Left: testNumVal(1), Right: nested}},
			{name: "not", expr: &tree.NotExpr{Expr: nested}},
			{name: "is null", expr: &tree.IsNullExpr{Expr: nested}},
			{name: "is not null", expr: &tree.IsNotNullExpr{Expr: nested}},
			{name: "is unknown", expr: &tree.IsUnknownExpr{Expr: nested}},
			{name: "is not unknown", expr: &tree.IsNotUnknownExpr{Expr: nested}},
			{name: "is true", expr: &tree.IsTrueExpr{Expr: nested}},
			{name: "is not true", expr: &tree.IsNotTrueExpr{Expr: nested}},
			{name: "is false", expr: &tree.IsFalseExpr{Expr: nested}},
			{name: "is not false", expr: &tree.IsNotFalseExpr{Expr: nested}},
			{name: "paren", expr: &tree.ParenExpr{Expr: nested}},
			{name: "cast", expr: &tree.CastExpr{Expr: nested}},
			{name: "bit cast", expr: &tree.BitCastExpr{Expr: nested}},
			{name: "tuple", expr: &tree.Tuple{Exprs: tree.Exprs{testNumVal(1), nested}}},
			{name: "range", expr: tree.NewRangeCond(false, testNumVal(1), testNumVal(2), nested)},
			{name: "case expr", expr: &tree.CaseExpr{Expr: nested}},
			{name: "case when", expr: &tree.CaseExpr{Whens: []*tree.When{{Cond: testNumVal(1), Val: nested}}}},
			{name: "case else", expr: &tree.CaseExpr{Whens: []*tree.When{nil}, Else: nested}},
			{name: "interval", expr: &tree.IntervalExpr{Expr: nested}},
			{name: "default", expr: tree.NewDefaultVal(nested)},
			{name: "serial extract", expr: &tree.SerialExtractExpr{SerialExpr: testNumVal(1), IndexExpr: nested}},
			{
				name: "function order by",
				expr: &tree.FuncExpr{
					Func:    tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("group_concat")),
					Type:    tree.FUNC_TYPE_DEFAULT,
					Exprs:   tree.Exprs{testNumVal(1)},
					OrderBy: tree.OrderBy{nil, tree.NewOrder(nested, tree.Ascending, tree.DefaultNullsPosition, false)},
				},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				name, ok := findNestedWindowFuncName(tc.expr)
				require.True(t, ok)
				require.Equal(t, "row_number", name)
			})
		}

		name, ok := findNestedWindowFuncName(nil)
		require.False(t, ok)
		require.Empty(t, name)

		name, ok = findNestedWindowFuncName(testNumVal(1))
		require.False(t, ok)
		require.Empty(t, name)

		name, ok = findNestedWindowFuncName(&tree.Subquery{})
		require.False(t, ok)
		require.Empty(t, name)

		name, ok = findNestedWindowFuncNameInOrderBy(tree.OrderBy{nil})
		require.False(t, ok)
		require.Empty(t, name)
	})

	t.Run("nested window function argument is rejected", func(t *testing.T) {
		ctx := &BindContext{windowTag: 9, windowByAst: make(map[string]int32)}

		_, err := bindWindowFuncExpr(
			testWindowValidationBinder(),
			ctx,
			"sum",
			testWindowFuncExpr("sum", tree.FUNC_TYPE_DEFAULT, testRowsWindowSpec(), testRowNumberWindowExpr()),
			0,
			true,
		)
		require.ErrorContains(t, err, "You cannot use the window function 'row_number' in this context")
	})

	t.Run("nested window function inside scalar argument is rejected", func(t *testing.T) {
		ctx := &BindContext{windowTag: 9, windowByAst: make(map[string]int32)}

		_, err := bindWindowFuncExpr(
			testWindowValidationBinder(),
			ctx,
			"sum",
			testWindowFuncExpr("sum", tree.FUNC_TYPE_DEFAULT, testRowsWindowSpec(), testScalarFuncExpr("abs", testRowNumberWindowExpr())),
			0,
			true,
		)
		require.ErrorContains(t, err, "You cannot use the window function 'row_number' in this context")
	})

	t.Run("nested window function in window spec is rejected", func(t *testing.T) {
		tests := []struct {
			name string
			ws   *tree.WindowSpec
		}{
			{
				name: "partition by",
				ws: func() *tree.WindowSpec {
					ws := testRowsWindowSpec()
					ws.PartitionBy = tree.Exprs{testRowNumberWindowExpr()}
					return ws
				}(),
			},
			{
				name: "order by",
				ws: func() *tree.WindowSpec {
					ws := testRowsWindowSpec()
					ws.OrderBy = tree.OrderBy{tree.NewOrder(testRowNumberWindowExpr(), tree.Ascending, tree.DefaultNullsPosition, false)}
					return ws
				}(),
			},
			{
				name: "frame start",
				ws: func() *tree.WindowSpec {
					ws := testRowsWindowSpec()
					ws.Frame.Start.Expr = testRowNumberWindowExpr()
					ws.Frame.Start.UnBounded = false
					return ws
				}(),
			},
			{
				name: "frame end",
				ws: func() *tree.WindowSpec {
					ws := testRowsWindowSpec()
					ws.Frame.HasEnd = true
					ws.Frame.End = &tree.FrameBound{
						Type: tree.Following,
						Expr: testRowNumberWindowExpr(),
					}
					return ws
				}(),
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				ctx := &BindContext{windowTag: 9, windowByAst: make(map[string]int32)}
				_, err := bindWindowFuncExpr(
					testWindowValidationBinder(),
					ctx,
					"sum",
					testWindowFuncExpr("sum", tree.FUNC_TYPE_DEFAULT, tc.ws, testNumVal(1)),
					0,
					true,
				)
				require.ErrorContains(t, err, "You cannot use the window function 'row_number' in this context")
			})
		}
	})

	t.Run("bound window result in frame is rejected", func(t *testing.T) {
		binder := testWindowValidationBinder()
		binder.makeFrameValueFunc = func(tree.Expr, *planpb.Type) (*planpb.Expr, error) {
			return GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 9, 0), nil
		}
		ctx := &BindContext{windowTag: 9, windowByAst: make(map[string]int32)}
		ws := testRowsWindowSpec()
		ws.Frame.Start.Expr = testNumVal(1)
		ws.Frame.Start.UnBounded = false

		_, err := bindWindowFuncExpr(
			binder,
			ctx,
			"sum",
			testWindowFuncExpr("sum", tree.FUNC_TYPE_DEFAULT, ws, testNumVal(1)),
			0,
			true,
		)
		require.ErrorContains(t, err, "window function result in another window function")
	})

	t.Run("multi-argument DISTINCT COUNT window is rejected", func(t *testing.T) {
		binder := &stubWindowBinder{
			bindExprFunc: func(tree.Expr, int32, bool) (*planpb.Expr, error) {
				return makePlan2Int64ConstExprWithType(1), nil
			},
			bindFuncExprFunc: func(string, []tree.Expr, int32) (*planpb.Expr, error) {
				return makePlan2Int64ConstExprWithType(1), nil
			},
			makeFrameValueFunc: func(tree.Expr, *planpb.Type) (*planpb.Expr, error) {
				return makePlan2Int64ConstExprWithType(1), nil
			},
		}
		ctx := &BindContext{windowTag: 9, windowByAst: make(map[string]int32)}

		_, err := bindWindowFuncExpr(
			binder,
			ctx,
			"count",
			testWindowFuncExpr(
				"count",
				tree.FUNC_TYPE_DISTINCT,
				&tree.WindowSpec{
					OrderBy:  tree.OrderBy{tree.NewOrder(testNumVal(1), tree.Ascending, tree.DefaultNullsPosition, false)},
					HasFrame: true,
					Frame: &tree.FrameClause{
						Type: tree.Rows,
						Start: &tree.FrameBound{
							Type: tree.Preceding,
						},
						End: &tree.FrameBound{
							Type: tree.CurrentRow,
						},
					},
				},
				testNumVal(1), testNumVal(2),
			),
			0,
			true,
		)
		require.ErrorContains(t, err, "DISTINCT in window function")
	})

	t.Run("groups frame is rejected", func(t *testing.T) {
		binder := &stubWindowBinder{
			bindExprFunc: func(tree.Expr, int32, bool) (*planpb.Expr, error) {
				return makePlan2Int64ConstExprWithType(1), nil
			},
			bindFuncExprFunc: func(string, []tree.Expr, int32) (*planpb.Expr, error) {
				return makePlan2Int64ConstExprWithType(1), nil
			},
			makeFrameValueFunc: func(tree.Expr, *planpb.Type) (*planpb.Expr, error) {
				return makePlan2Int64ConstExprWithType(1), nil
			},
		}
		ctx := &BindContext{windowTag: 9, windowByAst: make(map[string]int32)}

		_, err := bindWindowFuncExpr(
			binder,
			ctx,
			"sum",
			testWindowFuncExpr(
				"sum",
				tree.FUNC_TYPE_DEFAULT,
				&tree.WindowSpec{
					OrderBy:  tree.OrderBy{tree.NewOrder(testNumVal(1), tree.Ascending, tree.DefaultNullsPosition, false)},
					HasFrame: true,
					Frame: &tree.FrameClause{
						Type: tree.Groups,
						Start: &tree.FrameBound{
							Type: tree.Preceding,
						},
						End: &tree.FrameBound{
							Type: tree.CurrentRow,
						},
					},
				},
				testNumVal(1),
			),
			0,
			true,
		)
		require.Error(t, err)
	})

	t.Run("range frame rejects non-numeric order by", func(t *testing.T) {
		binder := &stubWindowBinder{
			bindExprFunc: func(tree.Expr, int32, bool) (*planpb.Expr, error) {
				return makePlan2StringConstExprWithType("x"), nil
			},
			bindFuncExprFunc: func(string, []tree.Expr, int32) (*planpb.Expr, error) {
				return makePlan2Int64ConstExprWithType(1), nil
			},
			makeFrameValueFunc: func(tree.Expr, *planpb.Type) (*planpb.Expr, error) {
				return makePlan2Int64ConstExprWithType(1), nil
			},
		}
		ctx := &BindContext{windowTag: 9, windowByAst: make(map[string]int32)}

		_, err := bindWindowFuncExpr(binder, ctx, "sum", testRangeWindowExpr(), 0, true)
		require.Error(t, err)
	})

	t.Run("range frame without offsets accepts non-numeric order by", func(t *testing.T) {
		binder := &stubWindowBinder{
			bindExprFunc: func(tree.Expr, int32, bool) (*planpb.Expr, error) {
				return makePlan2StringConstExprWithType("x"), nil
			},
			bindFuncExprFunc: func(string, []tree.Expr, int32) (*planpb.Expr, error) {
				return makePlan2Int64ConstExprWithType(1), nil
			},
			makeFrameValueFunc: func(tree.Expr, *planpb.Type) (*planpb.Expr, error) {
				return makePlan2Int64ConstExprWithType(1), nil
			},
		}
		ctx := &BindContext{windowTag: 9, windowByAst: make(map[string]int32)}
		ws := testRangeWindowExpr().WindowSpec
		ws.Frame.Start.Expr = nil
		ws.Frame.Start.UnBounded = true
		ws.Frame.End = &tree.FrameBound{Type: tree.CurrentRow}

		expr, err := bindWindowFuncExpr(
			binder,
			ctx,
			"sum",
			testWindowFuncExpr("sum", tree.FUNC_TYPE_DEFAULT, ws, testNumVal(1)),
			0,
			true,
		)
		require.NoError(t, err)
		require.NotNil(t, expr)
		require.Len(t, ctx.windows, 1)
		require.Equal(t, planpb.FrameClause_RANGE, ctx.windows[0].GetW().Frame.Type)
	})

	t.Run("buildWindowColRefExpr keeps tag and column", func(t *testing.T) {
		expr := buildWindowColRefExpr(&BindContext{windowTag: 17}, planpb.Type{Id: int32(types.T_int64)}, 3)
		require.Equal(t, int32(17), expr.GetCol().RelPos)
		require.Equal(t, int32(3), expr.GetCol().ColPos)
	})
}

func TestWindowFrameConstValueHelpers(t *testing.T) {
	proc := testutil.NewProc(t)
	t.Run("decimal256 singleton retains value and provenance", func(t *testing.T) {
		source := makePlan2Int64ConstExprWithType(11)
		source.GetLit().DecimalLiteralRequiresV82 = true
		got, err := makeWindowFrameConstValue(
			func(tree.Expr, int32, bool) (*Expr, error) { return source, nil },
			proc, t.Context(), testNumVal(11),
			&planpb.Type{Id: int32(types.T_decimal256), Width: 65, Scale: 2},
		)
		require.NoError(t, err)
		require.NotNil(t, got.GetVec())
		require.Equal(t, int32(1), got.GetVec().Len)
		var decoded vector.Vector
		require.NoError(t, decoded.UnmarshalBinary(got.GetVec().Data))
		require.Equal(t, types.Decimal256FromInt64(1100), vector.GetFixedAtNoTypeCheck[types.Decimal256](&decoded, 0))
		wire, err := got.Marshal()
		require.NoError(t, err)
		var restored planpb.Expr
		require.NoError(t, restored.Unmarshal(wire))
		for _, copy := range []*planpb.Expr{got, DeepCopyExpr(got), &restored} {
			required, err := RequiredPersistedExpressionProtocolVersion(copy)
			require.NoError(t, err)
			require.Equal(t, int64(defines.MORPCVersion89), required)
		}
	})

	t.Run("typ nil returns bound expr directly", func(t *testing.T) {
		expected := makePlan2Int64ConstExprWithType(7)
		got, err := makeWindowFrameConstValue(
			func(tree.Expr, int32, bool) (*Expr, error) {
				return expected, nil
			},
			proc,
			context.Background(),
			testNumVal(7),
			nil,
		)
		require.NoError(t, err)
		require.Same(t, expected, got)
	})

	t.Run("typed expr is constant folded", func(t *testing.T) {
		got, err := makeWindowFrameConstValue(
			func(tree.Expr, int32, bool) (*Expr, error) {
				return makePlan2Int64ConstExprWithType(11), nil
			},
			proc,
			context.Background(),
			testNumVal(11),
			&planpb.Type{Id: int32(types.T_int64)},
		)
		require.NoError(t, err)
		require.Equal(t, int64(11), got.GetLit().Value.(*planpb.Literal_I64Val).I64Val)
	})

	t.Run("numeric range bounds preserve decimal protocol provenance", func(t *testing.T) {
		rt := moruntime.ServiceRuntime(proc.GetService())
		oldFloor, hadFloor := rt.GetGlobalVariables(moruntime.PersistedExpressionProtocolFloor)
		t.Cleanup(func() {
			if hadFloor {
				rt.SetGlobalVariables(moruntime.PersistedExpressionProtocolFloor, oldFloor)
			} else if current, ok := rt.GetGlobalVariables(moruntime.PersistedExpressionProtocolFloor); ok {
				rt.CompareAndDeleteGlobalVariables(moruntime.PersistedExpressionProtocolFloor, current)
			}
		})

		for _, bound := range []string{"start", "end"} {
			t.Run(bound, func(t *testing.T) {
				source := makePlan2Int64ConstExprWithType(11)
				source.GetLit().DecimalLiteralRequiresV82 = true
				got, err := makeWindowFrameConstValue(
					func(tree.Expr, int32, bool) (*Expr, error) { return source, nil },
					proc,
					context.Background(),
					testNumVal(11),
					&planpb.Type{Id: int32(types.T_int64)},
				)
				require.NoError(t, err)
				require.True(t, got.GetLit().DecimalLiteralRequiresV82)

				required, err := RequiredPersistedExpressionProtocolVersion(got)
				require.NoError(t, err)
				require.Equal(t, int64(defines.MORPCVersion89), required)

				rt.SetGlobalVariables(moruntime.PersistedExpressionProtocolFloor, int64(defines.MORPCVersion88))
				require.ErrorContains(t, RequirePersistedExpressionProtocol(proc.Ctx, proc, got), "protocol version 89")
				rt.SetGlobalVariables(moruntime.PersistedExpressionProtocolFloor, int64(defines.MORPCVersion89))
				require.NoError(t, RequirePersistedExpressionProtocol(proc.Ctx, proc, got))
			})
		}

		unmarked, err := makeWindowFrameConstValue(
			func(tree.Expr, int32, bool) (*Expr, error) {
				return makePlan2Int64ConstExprWithType(11), nil
			},
			proc,
			context.Background(),
			testNumVal(11),
			&planpb.Type{Id: int32(types.T_int64)},
		)
		require.NoError(t, err)
		require.False(t, unmarked.GetLit().DecimalLiteralRequiresV82)
		required, err := RequiredPersistedExpressionProtocolVersion(unmarked)
		require.NoError(t, err)
		require.Zero(t, required)
	})

	t.Run("interval expr is normalized through helper", func(t *testing.T) {
		got, err := makeWindowFrameConstValue(
			func(tree.Expr, int32, bool) (*Expr, error) {
				return &Expr{
					Typ: planpb.Type{Id: int32(types.T_interval)},
					Expr: &planpb.Expr_List{
						List: &planpb.ExprList{
							List: []*planpb.Expr{
								makePlan2StringConstExprWithType("2"),
								makePlan2StringConstExprWithType("day"),
							},
						},
					},
				}, nil
			},
			proc,
			context.Background(),
			testNumVal(1),
			nil,
		)
		require.NoError(t, err)
		require.Equal(t, int64(2), got.GetList().List[0].GetLit().Value.(*planpb.Literal_I64Val).I64Val)
	})

	t.Run("reset interval handles numeric value", func(t *testing.T) {
		expr := &Expr{
			Typ: planpb.Type{Id: int32(types.T_interval)},
			Expr: &planpb.Expr_List{
				List: &planpb.ExprList{
					List: []*planpb.Expr{
						makePlan2Int64ConstExprWithType(3),
						makePlan2StringConstExprWithType("day"),
					},
				},
			},
		}
		got, err := resetWindowIntervalExpr(context.Background(), proc, expr)
		require.NoError(t, err)
		require.Equal(t, int64(3), got.GetList().List[0].GetLit().Value.(*planpb.Literal_I64Val).I64Val)
	})
}

func TestResetWindowIntervalExprRejectsNegativeValues(t *testing.T) {
	proc := testutil.NewProc(t)
	testCases := []struct {
		name  string
		value *planpb.Expr
		unit  string
	}{
		{name: "integer", value: makeInt64Const(-1), unit: "DAY"},
		{name: "string", value: makeVarcharConst("-1"), unit: "MONTH"},
		{name: "float rounds to zero", value: makeFloat64Const(-0.0000001), unit: "SECOND"},
		{name: "decimal", value: makeDecimal64Const(-0.5, 1), unit: "HOUR"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			expr := makeIntervalExpr(tc.value, tc.unit)
			got, err := resetWindowIntervalExpr(context.Background(), proc, expr)
			require.Nil(t, got)
			require.ErrorContains(t, err, "frame start or end is negative")
		})
	}
}

func TestBinderMakeFrameConstValueWrappers(t *testing.T) {
	builder := newSelectBuilder(t)
	bindCtx := NewBindContext(builder, nil)

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)

	projExpr, err := projectionBinder.bindWindowFrameBound(testNumVal(5), &planpb.Type{Id: int32(types.T_int64)}, rangeUnchanged)
	require.NoError(t, err)
	require.Equal(t, int64(5), projExpr.GetLit().Value.(*planpb.Literal_I64Val).I64Val)

	havingExpr, err := havingBinder.bindWindowFrameBound(testNumVal(6), &planpb.Type{Id: int32(types.T_int64)}, rangeUnchanged)
	require.NoError(t, err)
	require.Equal(t, int64(6), havingExpr.GetLit().Value.(*planpb.Literal_I64Val).I64Val)
}

func TestContainsTagCoversWindowSubAndCorrBranches(t *testing.T) {
	windowExpr := &planpb.Expr{
		Expr: &planpb.Expr_W{
			W: &planpb.WindowSpec{
				WindowFunc: GetColExpr(planpb.Type{}, 1, 0),
				PartitionBy: []*planpb.Expr{
					{
						Expr: &planpb.Expr_List{
							List: &planpb.ExprList{
								List: []*planpb.Expr{
									GetColExpr(planpb.Type{}, 2, 0),
								},
							},
						},
					},
				},
				OrderBy: []*planpb.OrderBySpec{
					{
						Expr: &planpb.Expr{
							Expr: &planpb.Expr_Corr{
								Corr: &planpb.CorrColRef{RelPos: 3},
							},
						},
					},
				},
			},
		},
	}

	require.False(t, containsTag(nil, 1))
	require.True(t, containsTag(windowExpr, 1))
	require.True(t, containsTag(windowExpr, 2))
	require.True(t, containsTag(windowExpr, 3))
	require.False(t, containsTag(&planpb.Expr{Expr: &planpb.Expr_Sub{}}, 1))
	require.True(t, containsTag(&planpb.Expr{
		Expr: &planpb.Expr_Sub{
			Sub: &planpb.SubqueryRef{
				Child: GetColExpr(planpb.Type{}, 4, 0),
			},
		},
	}, 4))
	require.False(t, containsTag(makePlan2Int64ConstExprWithType(1), 5))
}

func TestWindowScalarInputsAreLowered(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		noJoin    bool
	}{
		{"null key", "select row_number() over(partition by n_regionkey order by (select null)) from nation", true},
		{"nested key", "select row_number() over(order by coalesce((select 1),0)) from nation", true},
		{"partition key", "select row_number() over(partition by (select n_regionkey) order by n_nationkey) from nation", true},
		{"function argument", "select sum((select n_nationkey)) over(partition by n_regionkey) from nation", true},
		{"table key", "select row_number() over(order by (select max(n_nationkey) from nation)) from nation", false},
		{"grouped input", "select n_regionkey,sum(n_nationkey),sum(sum(n_nationkey)) over(order by (select max(n_nationkey) from nation)) from nation group by n_regionkey", false},
		{"named window", "select row_number() over w from nation window w as (partition by n_regionkey order by (select 1))", true},
		{"stacked windows", "select row_number() over(order by (select 1)),sum((select n_nationkey)) over(partition by n_regionkey) from nation", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := newTestOptimizer(t)
			stmts, err := parsers.Parse(opt.CurrentContext().GetContext(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			p := mustBuildPlan(t, opt.CurrentContext(), stmts[0])
			windows := allWindowSpecs(p)
			require.NotEmpty(t, windows)
			for _, w := range windows {
				require.False(t, hasSubquery(w.WindowFunc), "window argument")
				for _, key := range w.PartitionBy {
					require.False(t, hasSubquery(key), "window partition key")
				}
				for _, key := range w.OrderBy {
					require.False(t, hasSubquery(key.Expr), "window order key")
				}
			}
			if tc.noJoin {
				for _, node := range p.GetQuery().Nodes {
					require.NotEqual(t, planpb.Node_JOIN, node.NodeType,
						"no-FROM scalars must reuse their expressions without runtime joins")
				}
			}
		})
	}
}

func TestScalarInputsRejectMultipleColumns(t *testing.T) {
	for _, sql := range []string{
		"select (select 1,2)",
		"select (select n_nationkey,n_regionkey from nation limit 1)",
		"select row_number() over(order by (select 1,2)) from nation",
		"select row_number() over(partition by (select 1,2)) from nation",
		"select row_number() over(order by (select n_nationkey,n_regionkey from nation limit 1)) from nation",
	} {
		ctx := newTestCompiler(t, true)
		stmts, err := parsers.Parse(ctx.GetContext(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		_, err = BuildPlan(ctx, stmts[0], false, nil)
		require.ErrorContains(t, err, "subquery should return 1 column")
	}
	// Multi-column row comparisons and EXISTS do not consume a scalar value.
	for _, sql := range []string{
		"select (1,2)=(select 1,2)",
		"select (1,2)=(select n_nationkey,n_regionkey from nation limit 1)",
		"select exists(select n_nationkey,n_regionkey from nation)",
	} {
		ctx := newTestCompiler(t, true)
		stmts, err := parsers.Parse(ctx.GetContext(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		_, err = BuildPlan(ctx, stmts[0], false, nil)
		require.NoError(t, err, sql)
	}
}

func TestNtileRequiresRowIndependentBuckets(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sql     string
		invalid bool
	}{
		{"column", "select ntile(n_nationkey) over (order by n_nationkey) from nation", true},
		{"expression", "select ntile(n_nationkey + 1) over (order by n_nationkey) from nation", true},
		{"partitioned", "select ntile(n_nationkey) over (partition by n_regionkey order by n_nationkey) from nation", true},
		{"empty input", "select ntile(n_nationkey) over (order by n_nationkey) from nation where false", true},
		{"volatile", "select ntile(cast(rand() * 3 + 1 as signed)) over (order by n_nationkey) from nation", true},
		{"subquery", "select ntile((select max(n_regionkey) from nation)) over (order by n_nationkey) from nation", true},
		{"literal", "select ntile(2) over (order by n_nationkey) from nation", false},
		{"constant expression", "select ntile(1 + 1) over (order by n_nationkey) from nation", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newTestOptimizer(t)
			_, err := runOneStmt(mock, t, tc.sql)
			if tc.invalid {
				require.EqualError(t, err, "Incorrect arguments to ntile")
				require.Equal(t, moerr.ER_WRONG_ARGUMENTS, err.(*moerr.Error).MySQLCode())
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestQuantileExactWeightedDistinctWindowBinding proves the one DISTINCT
// window aggregate: quantileExactWeighted windows bind successfully and
// record the DISTINCT modifier in the bound plan function's obj bits (the
// same encoding constructWindow reads), while every other DISTINCT window
// aggregate (here sum, covered also by the validation subtests above)
// stays NYI.
func TestScalarDistinctWindowBinding(t *testing.T) {
	for _, tc := range []struct {
		call string
		id   int32
		typ  types.T
	}{
		{"count(distinct n_name)", function.COUNT, types.T_int64},
		{"count(distinct '*')", function.COUNT, types.T_int64},
		{"sum(distinct cast(n_nationkey as double))", function.SUM, types.T_float64},
		{"avg(distinct cast(n_nationkey as double))", function.AVG, types.T_float64},
	} {
		t.Run(tc.call, func(t *testing.T) {
			query, err := buildNamedWindowPlan(t, "select "+tc.call+` over w from nation
				window w as (order by n_nationkey rows between 2 preceding and 1 following)`)
			require.NoError(t, err)
			w := firstWindowSpec(t, query)
			require.Equal(t, int32(tc.typ), w.WindowFunc.Typ.Id)
			f := w.WindowFunc.GetF()
			require.Len(t, f.Args, 1)
			require.NotZero(t, uint64(f.Func.Obj)&function.Distinct)
			id, _ := function.DecodeOverloadID(int64(uint64(f.Func.Obj) & function.DistinctMask))
			require.Equal(t, tc.id, id)
		})
	}

	for _, call := range []string{
		"min(distinct n_nationkey)",
		"count(distinct n_nationkey, n_regionkey)",
		"count(distinct (n_nationkey, n_regionkey))",
		"count(distinct (select n_nationkey, n_regionkey from nation limit 1))",
	} {
		t.Run(call, func(t *testing.T) {
			_, err := buildNamedWindowPlan(t, "select "+call+" over () from nation")
			require.ErrorContains(t, err, "DISTINCT in window function")
		})
	}
}

func TestQuantileExactWeightedDistinctWindowBinding(t *testing.T) {
	const quantileObj = int64(1234)
	quantileWindowFunc := func() *planpb.Expr {
		return &planpb.Expr{
			Typ: planpb.Type{Id: int32(types.T_float64)},
			Expr: &planpb.Expr_F{F: &planpb.Function{
				Func: &planpb.ObjectRef{Obj: quantileObj},
			}},
		}
	}
	binder := &stubWindowBinder{
		bindExprFunc: func(tree.Expr, int32, bool) (*planpb.Expr, error) {
			return makePlan2Int64ConstExprWithType(1), nil
		},
		bindFuncExprFunc: func(string, []tree.Expr, int32) (*planpb.Expr, error) {
			return quantileWindowFunc(), nil
		},
		makeFrameValueFunc: func(tree.Expr, *planpb.Type) (*planpb.Expr, error) {
			return makePlan2Int64ConstExprWithType(1), nil
		},
	}
	bindQuantileWindow := func(funcType tree.FuncType) (*BindContext, *planpb.Expr, error) {
		ctx := &BindContext{windowTag: 9, windowByAst: make(map[string]int32)}
		_, err := bindWindowFuncExpr(
			binder, ctx, "quantileExactWeighted",
			testWindowFuncExpr(
				"quantileExactWeighted",
				funcType,
				&tree.WindowSpec{
					OrderBy:  tree.OrderBy{tree.NewOrder(testNumVal(1), tree.Ascending, tree.DefaultNullsPosition, false)},
					HasFrame: true,
					Frame: &tree.FrameClause{
						Type:  tree.Rows,
						Start: &tree.FrameBound{Type: tree.Preceding},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
				testNumVal(1), testNumVal(2), testNumVal(3),
			),
			0,
			true,
		)
		return ctx, nil, err
	}

	ctx, _, err := bindQuantileWindow(tree.FUNC_TYPE_DISTINCT)
	require.NoError(t, err)
	require.Len(t, ctx.windows, 1)
	windowFunc := ctx.windows[0].Expr.(*planpb.Expr_W).W.WindowFunc.Expr.(*planpb.Expr_F)
	require.EqualValues(t, uint64(quantileObj)|uint64(function.Distinct),
		uint64(windowFunc.F.Func.Obj),
		"the DISTINCT window binding must carry the distinct bit into the plan function")
	require.EqualValues(t, quantileObj,
		uint64(windowFunc.F.Func.Obj)&uint64(function.DistinctMask),
		"the aggregate id below the flag bits must be preserved")

	plainCtx, _, err := bindQuantileWindow(tree.FUNC_TYPE_DEFAULT)
	require.NoError(t, err)
	plainFunc := plainCtx.windows[0].Expr.(*planpb.Expr_W).W.WindowFunc.Expr.(*planpb.Expr_F)
	require.EqualValues(t, quantileObj, uint64(plainFunc.F.Func.Obj),
		"a plain window binding must stay unflagged")
}

func TestRangeFrameBoundTypeWidening(t *testing.T) {
	for _, tc := range []struct {
		name      string
		orderType types.T
		boundType types.T
	}{
		{name: "tinyint", orderType: types.T_int8, boundType: types.T_int64},
		{name: "smallint", orderType: types.T_int16, boundType: types.T_int64},
		{name: "int", orderType: types.T_int32, boundType: types.T_int64},
		{name: "bigint", orderType: types.T_int64, boundType: types.T_int64},
		{name: "bit", orderType: types.T_bit, boundType: types.T_uint64},
		{name: "uint", orderType: types.T_uint32, boundType: types.T_uint32},
		{name: "decimal", orderType: types.T_decimal64, boundType: types.T_decimal64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := rangeFrameBoundType(tc.orderType.ToType().PlanType())
			require.Equal(t, int32(tc.boundType), got.Id)
		})
	}
}

func TestWindowRangeDistanceFoldsAtKeyScale(t *testing.T) {
	for _, tc := range []struct {
		frame              string
		wantStart, wantEnd int64
	}{
		{"range between 0.999 preceding and 0.001 preceding", 99, 1},
		{"desc range between 0.999 preceding and 0.001 preceding", 99, 1},
		{"range between 0.00000000000000000001 following and 1.009 following", 1, 100},
		{"desc range between 0.00000000000000000001 following and 1.009 following", 1, 100},
		{"range between 1.00000000000000000001 preceding and 0.01000000000000000001 preceding", 100, 2},
		{"range between 0.01 preceding and 1 following", 1, 100},
		{"range between 1e-66 preceding and 1e-67 preceding", 0, 1},
		{"desc range between 1e-76 following and 1e-67 following", 1, 0},
	} {
		t.Run(tc.frame, func(t *testing.T) {
			optimizer := newTestOptimizer(t)
			sql := "select count(*) over (order by cast(n_nationkey as decimal(6,2)) " + tc.frame + ") from nation"
			stmts, err := parsers.Parse(optimizer.CurrentContext().GetContext(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			query, err := BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
			require.NoError(t, err)
			spec := firstWindowSpec(t, query)
			coefficient := func(bound *planpb.FrameBound) int64 {
				t.Helper()
				require.Equal(t, int32(types.T_decimal64), bound.Val.Typ.Id)
				require.Equal(t, int32(2), bound.Val.Typ.Scale)
				value := bound.Val.GetLit().GetDecimal64Val()
				require.NotNil(t, value)
				return value.A
			}
			require.Equal(t, tc.wantStart, coefficient(spec.Frame.Start))
			require.Equal(t, tc.wantEnd, coefficient(spec.Frame.End))
		})
	}
}

func TestWindowRangeScientificDistanceAtKeyScale(t *testing.T) {
	for _, tc := range []struct {
		frame, start, end string
	}{
		{"range between 12.125e0 preceding and 11.875e0 preceding", "12.125", "11.875"},
		{"desc range between 11.875e0 following and 12.125e0 following", "11.875", "12.125"},
		{"range between 12.124999999999998e0 preceding and 11.875000000000002e0 preceding", "12.124999999999998", "11.875000000000002"},
		{"range between 1.234567890123456e-6 following and 2.345678901234567e-6 following", "0.00000123456789012346", "0.00000234567890123456"},
	} {
		t.Run(tc.frame, func(t *testing.T) {
			opt := newTestOptimizer(t)
			sql := "select count(*) over (order by cast(n_nationkey as decimal(22,20)) " + tc.frame + ") from nation"
			stmt, err := parsers.ParseOne(opt.CurrentContext().GetContext(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			q, err := BuildPlan(opt.CurrentContext(), stmt, true, nil)
			require.NoError(t, err)
			frame := firstWindowSpec(t, q).Frame
			check := func(bound *planpb.FrameBound, want string) {
				t.Helper()
				require.Equal(t, int32(20), bound.Val.Typ.Scale)
				d := bound.Val.GetLit().GetDecimal128Val()
				require.NotNil(t, d)
				expected, err := types.ParseDecimal128(want, 22, 20)
				require.NoError(t, err)
				require.Equal(t, expected, types.Decimal128{B0_63: uint64(d.A), B64_127: uint64(d.B)})
			}
			check(frame.Start, tc.start)
			check(frame.End, tc.end)
		})
	}
}

func TestWindowRangeUnsignedDistanceWidth(t *testing.T) {
	for _, tc := range []struct {
		key types.T
		max int64
	}{
		{types.T_uint8, 255},
		{types.T_uint16, 65535},
		{types.T_uint32, 4294967295},
	} {
		t.Run(tc.key.String(), func(t *testing.T) {
			frame := &tree.FrameClause{Type: tree.Range,
				Start: &tree.FrameBound{Type: tree.Preceding, Expr: testNumVal(tc.max)},
				End:   &tree.FrameBound{Type: tree.Following, Expr: testNumVal(1)}}
			require.Equal(t, tc.key, rangeOrderType(tc.key, frame))
			frame.End.Expr = testNumVal(tc.max + 1)
			require.Equal(t, types.T_uint64, rangeOrderType(tc.key, frame))
			frame.End.Expr = testNumVal(1)
			frame.Start.Expr = &tree.ParamExpr{}
			require.Equal(t, types.T_uint64, rangeOrderType(tc.key, frame))
		})
	}
}

func TestPreparedWindowRangeValidatesBothDistances(t *testing.T) {
	stmt, err := runOneStmt(newTestOptimizer(t), t,
		"prepare bounds from 'select count(*) over (order by cast(n_nationkey as decimal(6,2)) desc range between ? preceding and ? preceding) from nation'")
	require.NoError(t, err)
	query := stmt.GetDcl().GetPrepare().GetPlan()
	spec := firstWindowSpec(t, query)
	require.Equal(t, int32(2), spec.Frame.Start.Val.Typ.Scale)
	require.Equal(t, int32(2), spec.Frame.End.Val.Typ.Scale)
	check := func(start, end any) error {
		return ValidatePreparedWindowParams(context.Background(), query, []any{start, end})
	}
	require.NoError(t, check(1, 0.001))
	require.ErrorContains(t, check(-0.001, 0), "finite non-negative")
	require.ErrorContains(t, check(1, -0.001), "finite non-negative")
	require.ErrorContains(t, check(1, "-1e-77"), "finite non-negative")
	require.NoError(t, check("-0e-100", 0))
	require.ErrorContains(t, check(1, nil), "cannot be NULL")
	require.NoError(t, check(1.001, 0))
}

func TestPreparedWindowRangeConversion(t *testing.T) {
	mock := newTestOptimizer(t)
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select count(*) over (order by cast(n_nationkey as decimal(6,2)) range ? preceding) from nation", 1)
	require.NoError(t, err)
	defer stmt.Free()
	for _, tc := range []struct {
		source types.T
		value  any
	}{
		{types.T_text, "0.00999999999999999999"},
		{types.T_text, "0.01"},
		{types.T_int64, "1"},
		{types.T_float64, 0.29},
		{types.T_float64, 0.2899999999999999},
	} {
		spelling := preparedNumericValueSpelling(tc.value)
		t.Run(spelling, func(t *testing.T) {
			proc := mock.ctxt.GetProcess()
			params := vector.NewVec(types.T_text.ToType(), proc.Mp())
			defer func() { proc.SetPrepareParams(nil); params.Free(proc.Mp()) }()
			require.NoError(t, vector.AppendBytes(params, []byte(spelling), false, proc.Mp()))
			proc.SetPrepareParams(params)
			bound, err := BuildPreparedExecutionPlan(&mock.ctxt, stmt,
				[]PreparedSourceBinding{{Position: 0, Type: tc.source.ToType()}},
				[]any{ParamValue{Value: tc.value, IsBinaryProtocol: true}})
			require.NoError(t, err)
			if tc.source.IsFloat() {
				require.Len(t, bound.RangeProofs, 1)
				bindings := []PreparedSourceBinding{{Position: 0, Type: tc.source.ToType()}}
				for _, next := range []any{0.375, 1.5, 0.2899999999999999} {
					require.True(t, MatchPreparedRangeProofs(bound.RangeProofs, bindings, []any{next}))
				}
				for _, next := range []any{1e-20, -0.01, nil, "0.29"} {
					require.False(t, MatchPreparedRangeProofs(bound.RangeProofs, bindings, []any{next}))
				}
				bindings[0].Type = types.T_float32.ToType()
				require.False(t, MatchPreparedRangeProofs(bound.RangeProofs, bindings, []any{0.29}))
			}
			require.False(t, bound.ValueDependent)
			if tc.source.IsMySQLString() {
				require.Len(t, bound.RangeProofs, 1)
			}
			value := firstWindowSpec(t, bound.Plan).Frame.Start.Val
			require.True(t, function.ContainsParameter(value))
			require.Equal(t, int32(2), value.Typ.Scale)
		})
	}
}

func TestPreparedWindowRangeFloatDomainReuse(t *testing.T) {
	bindings := []PreparedSourceBinding{{Position: 0, Type: types.T_float64.ToType()}}
	for _, tc := range []struct {
		scale                  int32
		first, same, different float64
	}{
		{20, 12.125, 11.875, 1e-21},
		{20, 1e-21, 9e-21, 12.125},
		{20, 1e-21, 9e-21, 1e-22},
		{2, 1e-67, 9e-67, 1e-66},
		// As DECIMAL(65,2), the shortest spelling of this DOUBLE ends
		// in 020. A detour through Decimal128 would instead end in 016.
		{2, 100000000000000016, 1e17, 0.29},
		{2, 0.29, 0.375, 100000000000000016},
	} {
		ctx := withPreparedSourceBindings(context.Background(), bindings, []any{tc.first})
		state := preparedBindingState(ctx)
		state.selectStatement = true
		e := &planpb.Expr{
			Typ:  bindings[0].Type.PlanType(),
			Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}},
		}
		conversion, ok := rangeFloor.bindPreparedRange(ctx, e, tc.scale)
		require.True(t, ok)
		if tc.first >= 1<<53 {
			require.Equal(t, types.Type{}, conversion.domain)
		}
		require.False(t, state.valueDependent)
		require.Len(t, state.rangeProofs, 1)
		match := func(value any) bool {
			return MatchPreparedRangeProofs(state.rangeProofs, bindings,
				[]any{ParamValue{IsBinaryProtocol: true, Value: value}})
		}
		require.True(t, match(tc.same))
		require.False(t, match(tc.different))
		require.False(t, match(1e-100))
		require.False(t, match(nil))
	}
}

func TestPreparedWindowRangeTextReuse(t *testing.T) {
	bindings := []PreparedSourceBinding{{Position: 0, Type: types.T_text.ToType()}}
	below := "0.00" + strings.Repeat("9", 80)
	above := "0.01" + strings.Repeat("0", 80) + "1"
	for _, tc := range []struct {
		first, same, different string
	}{
		{"0.01", "1.009", "1e-67"},
		{"1e-67", "9e-67", "1e-77"},
		{below, "1.00" + strings.Repeat("9", 80), above},
		{above, "1e-77", below},
	} {
		for _, round := range []rangeRounding{rangeFloor, rangeCeil} {
			ctx := withPreparedSourceBindings(context.Background(), bindings, []any{tc.first})
			state := preparedBindingState(ctx)
			state.selectStatement = true
			e := &planpb.Expr{Typ: bindings[0].Type.PlanType(), Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}}}
			_, ok := round.bindPreparedRange(ctx, e, 2)
			require.True(t, ok)
			require.False(t, state.valueDependent)
			require.Len(t, state.rangeProofs, 1)
			match := func(value any) bool {
				return MatchPreparedRangeProofs(state.rangeProofs, bindings, []any{ParamValue{Value: value, IsBinaryProtocol: true}})
			}
			require.True(t, match([]byte(tc.same)), tc.first)
			for _, v := range []any{tc.different, nil, "invalid", "-1e-77", "-0.1", 0.01} {
				require.False(t, match(v), "%s -> %v", tc.first, v)
			}
		}
	}
}
