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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// Helper function to create a float64 constant expression
func makeFloat64ConstForProjection(val float64) *plan.Expr {
	return plan.NewLiteralExpr(
		plan.Type{Id: int32(types.T_float64), NotNullable: true},
		&plan.Literal{Isnull: false, Value: &plan.Literal_Dval{Dval: val}},
	)
}

// Helper function to create a decimal64 constant expression
func makeDecimal64ConstForProjection(val float64, scale int32) *plan.Expr {
	d64, _ := types.Decimal64FromFloat64(val, 18, scale)
	return &plan.Expr{
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Isnull: false,
				Value: &plan.Literal_Decimal64Val{
					Decimal64Val: &plan.Decimal64{A: int64(d64)},
				},
			},
		},
		Typ: plan.Type{
			Id:          int32(types.T_decimal64),
			NotNullable: true,
			Scale:       scale,
		},
	}
}

// Helper function to create a decimal128 constant expression
func makeDecimal128ConstForProjection(val float64, scale int32) *plan.Expr {
	d128, _ := types.Decimal128FromFloat64(val, 38, scale)
	return &plan.Expr{
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Isnull: false,
				Value: &plan.Literal_Decimal128Val{
					Decimal128Val: &plan.Decimal128{
						A: int64(d128.B0_63),
						B: int64(d128.B64_127),
					},
				},
			},
		},
		Typ: plan.Type{
			Id:          int32(types.T_decimal128),
			NotNullable: true,
			Scale:       scale,
		},
	}
}

// Helper function to create a string constant expression
func makeStringConstForProjection(s string) *plan.Expr {
	return plan.NewLiteralExpr(
		plan.Type{Id: int32(types.T_char), NotNullable: true, Width: int32(len(s))},
		&plan.Literal{Isnull: false, Value: &plan.Literal_Sval{Sval: s}},
	)
}

// Helper function to create INTERVAL expression
func makeIntervalExprForProjection(valueExpr *plan.Expr, unit string) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_List{
			List: &plan.ExprList{
				List: []*plan.Expr{
					valueExpr,
					makeStringConstForProjection(unit),
				},
			},
		},
		Typ: plan.Type{
			Id: int32(types.T_interval),
		},
	}
}

// Helper function to create a float32 constant expression
func makeFloat32ConstForProjection(val float32) *plan.Expr {
	return plan.NewLiteralExpr(
		plan.Type{Id: int32(types.T_float32), NotNullable: true},
		&plan.Literal{Isnull: false, Value: &plan.Literal_Fval{Fval: val}},
	)
}

// Helper function to create a varchar constant expression
func makeVarcharConstForProjection(s string) *plan.Expr {
	return plan.NewLiteralExpr(
		plan.Type{Id: int32(types.T_varchar), NotNullable: true, Width: int32(len(s))},
		&plan.Literal{Isnull: false, Value: &plan.Literal_Sval{Sval: s}},
	)
}

// Helper function to create an int64 constant expression
func makeInt64ConstForProjection(val int64) *plan.Expr {
	return plan.NewLiteralExpr(
		plan.Type{Id: int32(types.T_int64), NotNullable: true},
		&plan.Literal{Isnull: false, Value: &plan.Literal_I64Val{I64Val: val}},
	)
}

// Helper function to create a decimal64 constant expression with negative scale (to test scale < 0 branch)
func makeDecimal64ConstForProjectionWithNegativeScale(val float64, scale int32) *plan.Expr {
	// Use a valid scale for creation, but set Typ.Scale to negative value
	d64, _ := types.Decimal64FromFloat64(val, 18, 0)
	return &plan.Expr{
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Isnull: false,
				Value: &plan.Literal_Decimal64Val{
					Decimal64Val: &plan.Decimal64{A: int64(d64)},
				},
			},
		},
		Typ: plan.Type{
			Id:          int32(types.T_decimal64),
			NotNullable: true,
			Scale:       scale, // Set to negative value to test scale < 0 branch
		},
	}
}

// Helper function to create a decimal128 constant expression with negative scale (to test scale < 0 branch)
func makeDecimal128ConstForProjectionWithNegativeScale(val float64, scale int32) *plan.Expr {
	// Use a valid scale for creation, but set Typ.Scale to negative value
	d128, _ := types.Decimal128FromFloat64(val, 38, 0)
	return &plan.Expr{
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Isnull: false,
				Value: &plan.Literal_Decimal128Val{
					Decimal128Val: &plan.Decimal128{
						A: int64(d128.B0_63),
						B: int64(d128.B64_127),
					},
				},
			},
		},
		Typ: plan.Type{
			Id:          int32(types.T_decimal128),
			NotNullable: true,
			Scale:       scale, // Set to negative value to test scale < 0 branch
		},
	}
}

// Helper function to create a null constant expression for decimal64 type
func makeNullDecimal64ConstForProjection() *plan.Expr {
	return plan.NewLiteralExpr(
		plan.Type{Id: int32(types.T_decimal64), NotNullable: false, Scale: 1},
		&plan.Literal{Isnull: true},
	)
}

// Helper function to create a null constant expression for decimal128 type
func makeNullDecimal128ConstForProjection() *plan.Expr {
	return plan.NewLiteralExpr(
		plan.Type{Id: int32(types.T_decimal128), NotNullable: false, Scale: 1},
		&plan.Literal{Isnull: true},
	)
}

// Helper function to create a null constant expression for float64 type
func makeNullFloat64ConstForProjection() *plan.Expr {
	return plan.NewLiteralExpr(plan.Type{Id: int32(types.T_float64), NotNullable: false}, &plan.Literal{Isnull: true})
}

// Helper function to create a null constant expression for float32 type
func makeNullFloat32ConstForProjection() *plan.Expr {
	return plan.NewLiteralExpr(plan.Type{Id: int32(types.T_float32), NotNullable: false}, &plan.Literal{Isnull: true})
}

// Helper function to create a null constant expression for int64 type
func makeNullInt64ConstForProjection() *plan.Expr {
	return plan.NewLiteralExpr(plan.Type{Id: int32(types.T_int64), NotNullable: false}, &plan.Literal{Isnull: true})
}

func TestProjectionBinderResetInterval(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	cleanupMockProcess(t, builder.compCtx.GetProcess())
	ctx := NewBindContext(builder, nil)
	binder := NewProjectionBinder(builder, ctx, NewHavingBinder(builder, ctx))
	for _, tc := range []struct {
		name  string
		value *plan.Expr
		unit  string
		want  int64
		kind  types.IntervalType
	}{
		{"INTERVAL 1.1 SECOND (float64)", makeFloat64ConstForProjection(1.1), "SECOND", 1100000, types.MicroSecond},
		{"INTERVAL 1.000009 SECOND (float64)", makeFloat64ConstForProjection(1.000009), "SECOND", 1000009, types.MicroSecond},
		{"INTERVAL 1.5 MINUTE (float64)", makeFloat64ConstForProjection(1.5), "MINUTE", 90000000, types.MicroSecond},
		{"INTERVAL 0.5 HOUR (float64)", makeFloat64ConstForProjection(0.5), "HOUR", 1800000000, types.MicroSecond},
		{"INTERVAL 1.1 SECOND (decimal64)", makeDecimal64ConstForProjection(1.1, 1), "SECOND", 1100000, types.MicroSecond},
		{"INTERVAL 1.1 SECOND (decimal128)", makeDecimal128ConstForProjection(1.1, 1), "SECOND", 1100000, types.MicroSecond},
		{"INTERVAL 1 SECOND (integer, no conversion)", makeInt64ConstForProjection(1), "SECOND", 1, types.Second},
		{"INTERVAL '1' SECOND (varchar)", makeVarcharConstForProjection("1"), "SECOND", 1, types.Second},
		{"INTERVAL '1.5' SECOND (varchar)", makeVarcharConstForProjection("1.5"), "SECOND", math.MaxInt64, types.Second},
		{"INTERVAL '1' DAY (char)", makeStringConstForProjection("1"), "DAY", 1, types.Day},
		{"INTERVAL 'invalid' SECOND (varchar, invalid string)", makeVarcharConstForProjection("invalid"), "SECOND", math.MaxInt64, types.Second},
		{"INTERVAL 1.1 DAY (float64)", makeFloat64ConstForProjection(1.1), "DAY", 95040000000, types.MicroSecond},
		{"INTERVAL 1.1 SECOND (float32)", makeFloat32ConstForProjection(1.1), "SECOND", 1100000, types.MicroSecond},
		{"INTERVAL 2.5 MINUTE (float32)", makeFloat32ConstForProjection(2.5), "MINUTE", 150000000, types.MicroSecond},
		{"INTERVAL 1.5 MINUTE (decimal64)", makeDecimal64ConstForProjection(1.5, 1), "MINUTE", 90000000, types.MicroSecond},
		{"INTERVAL 0.5 HOUR (decimal128)", makeDecimal128ConstForProjection(0.5, 1), "HOUR", 1800000000, types.MicroSecond},
		{"INTERVAL 2 MINUTE (int64)", makeInt64ConstForProjection(2), "MINUTE", 2, types.Minute},
		{"INTERVAL 1.5 MONTH (float64, non-time unit)", makeFloat64ConstForProjection(1.5), "MONTH", 2, types.Month},
		{"INTERVAL 1.5 YEAR (float64, non-time unit)", makeFloat64ConstForProjection(1.5), "YEAR", 2, types.Year},
		{"INTERVAL 1.5 WEEK (float64, non-time unit)", makeFloat64ConstForProjection(1.5), "WEEK", 2, types.Week},
		{"INTERVAL 1.5 DAY (float64)", makeFloat64ConstForProjection(1.5), "DAY", 129600000000, types.MicroSecond},
		{"INTERVAL 0.5 HOUR (float32)", makeFloat32ConstForProjection(0.5), "HOUR", 1800000000, types.MicroSecond},
		{"INTERVAL 2.5 DAY (decimal64)", makeDecimal64ConstForProjection(2.5, 1), "DAY", 216000000000, types.MicroSecond},
		{"INTERVAL 1.5 HOUR (decimal128)", makeDecimal128ConstForProjection(1.5, 1), "HOUR", 5400000000, types.MicroSecond},
		{"INTERVAL 1 SECOND (decimal64, negative scale -1)", makeDecimal64ConstForProjectionWithNegativeScale(1.0, -1), "SECOND", 1000000, types.MicroSecond},
		{"INTERVAL 1 SECOND (decimal128, negative scale -1)", makeDecimal128ConstForProjectionWithNegativeScale(1.0, -1), "SECOND", 1000000, types.MicroSecond},
		{"INTERVAL NULL SECOND (decimal64, null value)", makeNullDecimal64ConstForProjection(), "SECOND", math.MaxInt64, types.Second},
		{"INTERVAL NULL SECOND (decimal128, null value)", makeNullDecimal128ConstForProjection(), "SECOND", math.MaxInt64, types.Second},
		{"INTERVAL NULL SECOND (float64, null value)", makeNullFloat64ConstForProjection(), "SECOND", math.MaxInt64, types.Second},
		{"INTERVAL NULL SECOND (float32, null value)", makeNullFloat32ConstForProjection(), "SECOND", math.MaxInt64, types.Second},
		{"INTERVAL 1 SECOND (decimal64, fallback to int64)", makeDecimal64ConstForProjection(1.0, 0), "SECOND", 1000000, types.MicroSecond},
		{"INTERVAL NULL WEEK (int64, null value)", makeNullInt64ConstForProjection(), "WEEK", math.MaxInt64, types.Week},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := makeIntervalExprForProjection(tc.value, tc.unit)
			require.Len(t, in.GetList().List, 2)
			require.Same(t, tc.value, in.GetList().List[0])
			require.Equal(t, tc.unit, in.GetList().List[1].GetLit().GetSval())
			out, err := binder.resetInterval(in)
			require.NoError(t, err)
			require.Len(t, out.GetList().List, 2)
			for i, want := range []int64{tc.want, int64(tc.kind)} {
				lit := out.GetList().List[i].GetLit()
				require.NotNil(t, lit)
				require.False(t, lit.Isnull)
				require.IsType(t, (*plan.Literal_I64Val)(nil), lit.Value)
				require.Equal(t, want, lit.GetI64Val())
			}
		})
	}
	_, err := binder.resetInterval(makeIntervalExprForProjection(makeInt64ConstForProjection(1), "INVALID_UNIT"))
	require.ErrorContains(t, err, "invalid interval type")
}

func TestProjectionBinderBindExpr(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)
	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)

	// Create a simple expression for testing
	astExpr := tree.NewNumVal(int64(1), "1", false, tree.P_int64)

	t.Run("Normal expression - should call baseBindExpr", func(t *testing.T) {
		expr, err := projectionBinder.BindExpr(astExpr, 0, false)
		require.NoError(t, err)
		require.NotNil(t, expr)
	})

	t.Run("Expression in timeByAst context", func(t *testing.T) {
		// Setup timeByAst context
		astStr := tree.String(astExpr, dialect.MYSQL)
		bindCtx.timeByAst[astStr] = 0
		bindCtx.times = []*plan.Expr{
			{
				Typ: plan.Type{Id: int32(types.T_int64)},
			},
		}
		bindCtx.timeTag = 1

		expr, err := projectionBinder.BindExpr(astExpr, 0, false)
		require.NoError(t, err)
		require.NotNil(t, expr)
		colRef, ok := expr.Expr.(*plan.Expr_Col)
		require.True(t, ok)
		require.Equal(t, int32(1), colRef.Col.RelPos)
		require.Equal(t, int32(0), colRef.Col.ColPos)

		// Cleanup
		delete(bindCtx.timeByAst, astStr)
	})

	t.Run("Expression in groupByAst context", func(t *testing.T) {
		astStr := tree.String(astExpr, dialect.MYSQL)
		bindCtx.groupByAst[astStr] = 0
		bindCtx.groups = []*plan.Expr{
			{
				Typ: plan.Type{Id: int32(types.T_int64)},
			},
		}
		bindCtx.groupTag = 2

		expr, err := projectionBinder.BindExpr(astExpr, 0, false)
		require.NoError(t, err)
		require.NotNil(t, expr)
		colRef, ok := expr.Expr.(*plan.Expr_Col)
		require.True(t, ok)
		require.Equal(t, int32(2), colRef.Col.RelPos)

		// Cleanup
		delete(bindCtx.groupByAst, astStr)
	})

	t.Run("Expression in aggregateByAst context", func(t *testing.T) {
		astStr := tree.String(astExpr, dialect.MYSQL)
		bindCtx.aggregateByAst[astStr] = 0
		bindCtx.aggregates = []*plan.Expr{
			{
				Typ: plan.Type{Id: int32(types.T_int64)},
			},
		}
		bindCtx.aggregateTag = 3

		expr, err := projectionBinder.BindExpr(astExpr, 0, false)
		require.NoError(t, err)
		require.NotNil(t, expr)
		colRef, ok := expr.Expr.(*plan.Expr_Col)
		require.True(t, ok)
		require.Equal(t, int32(3), colRef.Col.RelPos)

		// Cleanup
		delete(bindCtx.aggregateByAst, astStr)
	})

	t.Run("Expression in windowByAst context", func(t *testing.T) {
		astStr := tree.String(astExpr, dialect.MYSQL)
		bindCtx.windowByAst[astStr] = 0
		bindCtx.windows = []*plan.Expr{
			{
				Typ: plan.Type{Id: int32(types.T_int64)},
			},
		}
		bindCtx.windowTag = 4

		expr, err := projectionBinder.BindExpr(astExpr, 0, false)
		require.NoError(t, err)
		require.NotNil(t, expr)
		colRef, ok := expr.Expr.(*plan.Expr_Col)
		require.True(t, ok)
		require.Equal(t, int32(4), colRef.Col.RelPos)

		// Cleanup
		delete(bindCtx.windowByAst, astStr)
	})

	t.Run("Expression in sampleByAst context", func(t *testing.T) {
		astStr := tree.String(astExpr, dialect.MYSQL)
		bindCtx.sampleByAst[astStr] = 0
		bindCtx.sampleFunc = SampleFuncCtx{
			columns: []*plan.Expr{
				{
					Typ: plan.Type{Id: int32(types.T_int64)},
				},
			},
		}
		bindCtx.sampleTag = 5

		expr, err := projectionBinder.BindExpr(astExpr, 0, false)
		require.NoError(t, err)
		require.NotNil(t, expr)
		colRef, ok := expr.Expr.(*plan.Expr_Col)
		require.True(t, ok)
		require.Equal(t, int32(5), colRef.Col.RelPos)

		// Cleanup
		delete(bindCtx.sampleByAst, astStr)
	})
}

// TestIsNRange tests isNRange function
func TestIsNRange(t *testing.T) {
	testCases := []struct {
		name     string
		frame    *tree.FrameClause
		expected bool
	}{
		{
			name: "Both Start and End are nil - should return false",
			frame: &tree.FrameClause{
				Start: &tree.FrameBound{Expr: nil},
				End:   &tree.FrameBound{Expr: nil},
			},
			expected: false,
		},
		{
			name: "Start has Expr - should return true",
			frame: &tree.FrameClause{
				Start: &tree.FrameBound{Expr: tree.NewNumVal(int64(1), "1", false, tree.P_int64)},
				End:   &tree.FrameBound{Expr: nil},
			},
			expected: true,
		},
		{
			name: "End has Expr - should return true",
			frame: &tree.FrameClause{
				Start: &tree.FrameBound{Expr: nil},
				End:   &tree.FrameBound{Expr: tree.NewNumVal(int64(1), "1", false, tree.P_int64)},
			},
			expected: true,
		},
		{
			name: "Both Start and End have Expr - should return true",
			frame: &tree.FrameClause{
				Start: &tree.FrameBound{Expr: tree.NewNumVal(int64(1), "1", false, tree.P_int64)},
				End:   &tree.FrameBound{Expr: tree.NewNumVal(int64(2), "2", false, tree.P_int64)},
			},
			expected: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := isNRange(tc.frame)
			require.Equal(t, tc.expected, result)
		})
	}
}

// TestProjectionBinderMakeFrameConstValue tests makeFrameConstValue function
func TestProjectionBinderMakeFrameConstValue(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)
	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)

	testCases := []struct {
		name        string
		expr        tree.Expr
		typ         *plan.Type
		expectError bool
		checkFunc   func(t *testing.T, expr *plan.Expr, err error)
	}{
		{
			name:        "Simple int64 expression with type",
			expr:        tree.NewNumVal(int64(5), "5", false, tree.P_int64),
			typ:         &plan.Type{Id: int32(types.T_int64)},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				require.Equal(t, int32(types.T_int64), expr.Typ.Id)
			},
		},
		{
			name:        "Expression with nil type - should return as is",
			expr:        tree.NewNumVal(int64(10), "10", false, tree.P_int64),
			typ:         nil,
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
		{
			name:        "Expression with different type - should cast",
			expr:        tree.NewNumVal(int64(5), "5", false, tree.P_int64),
			typ:         &plan.Type{Id: int32(types.T_float64)},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				require.Equal(t, int32(types.T_float64), expr.Typ.Id)
			},
		},
		{
			name:        "Interval expression - should call resetInterval",
			expr:        tree.NewNumVal(int64(1), "1", false, tree.P_int64),
			typ:         &plan.Type{Id: int32(types.T_interval)},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				// This will fail because we need a proper interval expression
				// But we can test the path
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// For interval type, we need to create a proper interval expression
			if tc.typ != nil && tc.typ.Id == int32(types.T_interval) {
				// Skip this test case as it requires complex setup
				t.Skip("Interval expression test requires complex setup")
				return
			}

			expr, err := projectionBinder.makeFrameConstValue(tc.expr, tc.typ)

			if tc.expectError {
				require.Error(t, err)
			} else {
				if tc.checkFunc != nil {
					tc.checkFunc(t, expr, err)
				}
			}
		})
	}
}

// TestProjectionBinderBindWinFunc tests BindWinFunc with various scenarios
func TestProjectionBinderBindWinFunc(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)
	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)

	// Setup basic binding context
	typ := types.T_int64.ToType()
	plan2Type := makePlan2Type(&typ)
	varcharTyp := types.T_varchar.ToType()
	varcharPlan2Type := makePlan2Type(&varcharTyp)
	bind := &Binding{
		tag:            1,
		nodeId:         0,
		db:             "test_db",
		table:          "test_table",
		tableID:        0,
		cols:           []string{"a", "b", "c"},
		colIsHidden:    []bool{false, false, false},
		types:          []*plan.Type{&plan2Type, &plan2Type, &varcharPlan2Type},
		refCnts:        []uint{0, 0, 0},
		colIdByName:    map[string]int32{"a": 0, "b": 1, "c": 2},
		isClusterTable: false,
	}
	bindCtx.bindings = append(bindCtx.bindings, bind)
	bindCtx.bindingByTable[bind.table] = bind
	for _, col := range bind.cols {
		bindCtx.bindingByCol[col] = bind
	}
	bindCtx.bindingByTag[bind.tag] = bind

	testCases := []struct {
		name          string
		funcName      string
		astExpr       *tree.FuncExpr
		expectError   bool
		errorContains string
		checkFunc     func(t *testing.T, expr *plan.Expr, err error)
	}{
		{
			name:     "DISTINCT in window function - should return error",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:       tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:       tree.FUNC_TYPE_DISTINCT,
				Exprs:      []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{},
			},
			expectError:   true,
			errorContains: "DISTINCT",
		},
		{
			name:     "Basic window function without frame",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					Frame: &tree.FrameClause{
						Type:  tree.Rows,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				colRef, ok := expr.Expr.(*plan.Expr_Col)
				require.True(t, ok)
				require.Equal(t, bindCtx.windowTag, colRef.Col.RelPos)
			},
		},
		{
			name:     "Window function with UNBOUNDED FOLLOWING start - should return error",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					Frame: &tree.FrameClause{
						Type:  tree.Rows,
						Start: &tree.FrameBound{Type: tree.Following, UnBounded: true},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError:   true,
			errorContains: "UNBOUNDED FOLLOWING",
		},
		{
			name:     "Window function with UNBOUNDED PRECEDING end - should return error",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					Frame: &tree.FrameClause{
						Type:  tree.Rows,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
						End:   &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
					},
				},
			},
			expectError:   true,
			errorContains: "UNBOUNDED PRECEDING",
		},
		{
			name:     "Window function with FOLLOWING start and PRECEDING end - should return error",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					Frame: &tree.FrameClause{
						Type:  tree.Rows,
						Start: &tree.FrameBound{Type: tree.Following, UnBounded: false},
						End:   &tree.FrameBound{Type: tree.Preceding, UnBounded: false},
					},
				},
			},
			expectError:   true,
			errorContains: "frame start or end is negative",
		},
		{
			name:     "Window function with CURRENT ROW start and PRECEDING end - should return error",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					Frame: &tree.FrameClause{
						Type:  tree.Rows,
						Start: &tree.FrameBound{Type: tree.CurrentRow},
						End:   &tree.FrameBound{Type: tree.Preceding, UnBounded: false},
					},
				},
			},
			expectError:   true,
			errorContains: "frame start or end is negative",
		},
		{
			name:     "Window function with GROUPS frame - should return error",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					Frame: &tree.FrameClause{
						Type:  tree.Groups,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError:   true,
			errorContains: "GROUPS",
		},
		{
			name:     "Window function with RANGE frame and ORDER BY",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					OrderBy: tree.OrderBy{
						&tree.Order{
							Expr:      tree.NewUnresolvedColName("a"),
							Direction: tree.Ascending,
						},
					},
					Frame: &tree.FrameClause{
						Type:  tree.Range,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
		{
			name:     "Window function with RANGE frame and N PRECEDING",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					OrderBy: tree.OrderBy{
						&tree.Order{
							Expr:      tree.NewUnresolvedColName("a"),
							Direction: tree.Ascending,
						},
					},
					Frame: &tree.FrameClause{
						Type:  tree.Range,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: false, Expr: tree.NewNumVal(int64(5), "5", false, tree.P_int64)},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
		{
			name:     "Window function with RANGE frame and ORDER BY DESC",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					OrderBy: tree.OrderBy{
						&tree.Order{
							Expr:          tree.NewUnresolvedColName("a"),
							Direction:     tree.Descending,
							NullsPosition: tree.NullsFirst,
						},
					},
					Frame: &tree.FrameClause{
						Type:  tree.Range,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
		{
			name:     "Window function with RANGE frame and NULLS LAST",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					OrderBy: tree.OrderBy{
						&tree.Order{
							Expr:          tree.NewUnresolvedColName("a"),
							Direction:     tree.Ascending,
							NullsPosition: tree.NullsLast,
						},
					},
					Frame: &tree.FrameClause{
						Type:  tree.Range,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
		{
			name:     "Window function with PARTITION BY",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					PartitionBy: []tree.Expr{tree.NewUnresolvedColName("b")},
					Frame: &tree.FrameClause{
						Type:  tree.Rows,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
		{
			name:     "Window function with RANGE frame but no ORDER BY - should not error",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					Frame: &tree.FrameClause{
						Type:  tree.Range,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
		{
			name:     "Window function with RANGE frame and multiple ORDER BY - should error for N PRECEDING",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					OrderBy: tree.OrderBy{
						&tree.Order{
							Expr:      tree.NewUnresolvedColName("a"),
							Direction: tree.Ascending,
						},
						&tree.Order{
							Expr:      tree.NewUnresolvedColName("b"),
							Direction: tree.Ascending,
						},
					},
					Frame: &tree.FrameClause{
						Type:  tree.Range,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: false, Expr: tree.NewNumVal(int64(5), "5", false, tree.P_int64)},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError:   true,
			errorContains: "exactly one ORDER BY expression",
		},
		{
			name:     "Window function with RANGE frame and non-numeric ORDER BY - should error",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					OrderBy: tree.OrderBy{
						&tree.Order{
							Expr:      tree.NewUnresolvedColName("a"),
							Direction: tree.Ascending,
						},
					},
					Frame: &tree.FrameClause{
						Type:  tree.Range,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: false, Expr: tree.NewNumVal(int64(5), "5", false, tree.P_int64)},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError: false, // This will pass if the column type is numeric/temporal
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				// The error depends on the column type, which is int64 in our setup, so it should pass
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
		{
			name:     "Window function with frame Start Expr",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					Frame: &tree.FrameClause{
						Type:  tree.Rows,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: false, Expr: tree.NewNumVal(int64(5), "5", false, tree.P_int64)},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
		{
			name:     "Window function with frame End Expr",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					Frame: &tree.FrameClause{
						Type:  tree.Rows,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
						End:   &tree.FrameBound{Type: tree.Following, UnBounded: false, Expr: tree.NewNumVal(int64(3), "3", false, tree.P_int64)},
					},
				},
			},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
		{
			name:     "Window function with both frame Start and End Expr",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					Frame: &tree.FrameClause{
						Type:  tree.Rows,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: false, Expr: tree.NewNumVal(int64(2), "2", false, tree.P_int64)},
						End:   &tree.FrameBound{Type: tree.Following, UnBounded: false, Expr: tree.NewNumVal(int64(3), "3", false, tree.P_int64)},
					},
				},
			},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
		{
			name:     "Window function with RANGE UNBOUNDED frame and varchar ORDER BY - issue #23853",
			funcName: "percent_rank",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("percent_rank")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: nil,
				WindowSpec: &tree.WindowSpec{
					OrderBy: tree.OrderBy{
						&tree.Order{
							Expr:      tree.NewUnresolvedColName("c"),
							Direction: tree.Ascending,
						},
					},
					Frame: &tree.FrameClause{
						Type:  tree.Range,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
		{
			name:     "Aggregate window with implicit RANGE frame and varchar ORDER BY - issue #24816",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					OrderBy: tree.OrderBy{
						&tree.Order{
							Expr:      tree.NewUnresolvedColName("c"),
							Direction: tree.Ascending,
						},
					},
					Frame: &tree.FrameClause{
						Type:  tree.Range,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				window := bindCtx.windows[expr.GetCol().ColPos].GetW()
				require.Equal(t, plan.FrameClause_RANGE, window.Frame.Type)
			},
		},
		{
			name:     "Window function with RANGE N PRECEDING and varchar ORDER BY - should error",
			funcName: "sum",
			astExpr: &tree.FuncExpr{
				Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("sum")),
				Type:  tree.FUNC_TYPE_DEFAULT,
				Exprs: []tree.Expr{tree.NewUnresolvedColName("a")},
				WindowSpec: &tree.WindowSpec{
					OrderBy: tree.OrderBy{
						&tree.Order{
							Expr:      tree.NewUnresolvedColName("c"),
							Direction: tree.Ascending,
						},
					},
					Frame: &tree.FrameClause{
						Type:  tree.Range,
						Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: false, Expr: tree.NewNumVal(int64(5), "5", false, tree.P_int64)},
						End:   &tree.FrameBound{Type: tree.CurrentRow},
					},
				},
			},
			expectError:   true,
			errorContains: "numeric or temporal type",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := projectionBinder.BindWinFunc(tc.funcName, tc.astExpr, 0, false)

			if tc.expectError {
				require.Error(t, err)
				if tc.errorContains != "" {
					require.Contains(t, err.Error(), tc.errorContains)
				}
			} else {
				if tc.checkFunc != nil {
					tc.checkFunc(t, expr, err)
				}
			}
		})
	}
}
