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

package plan

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

// An ENUM operand of /, DIV and ~ is its member number. DIV is unsigned next to
// an unsigned operand, and refuses an operand that it would divide as DOUBLE.
func TestEnumDivisionAndTildeReadTheNumber(t *testing.T) {
	enum := planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
	others := map[string]planpb.Type{
		"enum":    enum,
		"tinyint": {Id: int32(types.T_int8)}, "int": {Id: int32(types.T_int32)}, "bigint": {Id: int32(types.T_int64)},
		"utinyint": {Id: int32(types.T_uint8)}, "uint": {Id: int32(types.T_uint32)}, "ubigint": {Id: int32(types.T_uint64)},
		"decimal64":  {Id: int32(types.T_decimal64), Width: 10, Scale: 2},
		"decimal128": {Id: int32(types.T_decimal128), Width: 30, Scale: 4},
		"decimal256": {Id: int32(types.T_decimal256), Width: 60, Scale: 4},
		"float":      {Id: int32(types.T_float32)}, "double": {Id: int32(types.T_float64)},
		"varchar": {Id: int32(types.T_varchar), Width: 20}, "text": {Id: int32(types.T_text)},
		"bit": {Id: int32(types.T_bit), Width: 8}, "bool": {Id: int32(types.T_bool)}, "year": {Id: int32(types.T_year)},
		"date": {Id: int32(types.T_date)}, "time": {Id: int32(types.T_time), Scale: 2},
		"datetime": {Id: int32(types.T_datetime), Scale: 6}, "timestamp": {Id: int32(types.T_timestamp), Scale: 6},
		"json": {Id: int32(types.T_json)},
	}
	bind := func(t *testing.T, other planpb.Type, expr string) (*planpb.Expr, error) {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		cols := mock.ctxt.tables["nation"].Cols
		cols[1].Typ, cols[3].Typ = enum, other
		pl, err := runOneExprStmt(mock, t, "select "+expr+" from nation")
		if err != nil {
			return nil, err
		}
		return pl.GetQuery().Nodes[1].ProjectList[0], nil
	}
	want := map[string]types.T{
		"n_name / n_comment": types.T_float64, "n_comment / n_name": types.T_float64,
		"n_name div n_comment": types.T_int64, "n_comment div n_name": types.T_int64,
	}
	unsigned := []string{"utinyint", "uint", "ubigint", "bit"}
	inexact := []string{"float", "double", "varchar", "text", "json"}
	for name, other := range others {
		for expr, oid := range want {
			isDiv := strings.Contains(expr, "div")
			if isDiv && slices.Contains(unsigned, name) {
				oid = types.T_uint64
			}
			t.Run(name+"/"+expr, func(t *testing.T) {
				got, err := bind(t, other, expr)
				if isDiv && slices.Contains(inexact, name) {
					require.ErrorContains(t, err, "invalid argument operator div")
					return
				}
				require.NoError(t, err)
				require.Equal(t, oid, types.T(got.Typ.Id))
				require.False(t, containsEnumOrSetDisplayValue(got))
			})
		}
	}
	for expr, oid := range map[string]types.T{
		"~n_name": types.T_uint64, "n_name / 2": types.T_float64, "2 / n_name": types.T_float64,
		"n_name / 2.5": types.T_float64, "n_name / '2'": types.T_float64, "n_name / (n_name + 1)": types.T_float64,
		"n_name div 2": types.T_int64, "2 div n_name": types.T_int64, "n_name div 2.5": types.T_int64,
		"n_name div null": types.T_int64,
	} {
		got, err := bind(t, enum, expr)
		require.NoError(t, err, expr)
		require.Equal(t, oid, types.T(got.Typ.Id), expr)
		require.False(t, containsEnumOrSetDisplayValue(got), expr)
	}
	for _, expr := range []string{"n_name div '0.07'", "'0.07' div n_name", "n_name div 0.07e0"} {
		_, err := bind(t, enum, expr)
		require.ErrorContains(t, err, "invalid argument operator div", expr)
	}
}

// A prepared DIV next to an ENUM uses the types of a DIV next to a BIGINT, so
// that a DECIMAL parameter stays exact. A value that DIV would divide as DOUBLE
// is refused.
func TestPreparedEnumDivUsesBigintTypes(t *testing.T) {
	fill := func(t *testing.T, column planpb.Type, expr string, param ParamValue) (*Plan, error) {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		mock.ctxt.tables["nation"].Cols[1].Typ = column
		prepared, err := runOneStmt(mock, t, "prepare p from 'select "+expr+" from nation'")
		require.NoError(t, err)
		filled, _, err := FillValuesOfParamsInPlanWithSpecialization(
			context.Background(), prepared.GetDcl().GetPrepare().Plan, []any{param})
		return filled, err
	}
	argTypes := func(t *testing.T, column planpb.Type, expr string, param ParamValue) []types.T {
		filled, err := fill(t, column, expr, param)
		require.NoError(t, err)
		div := findPlanFunctionExpr(filled, "div")
		require.NotNil(t, div)
		args := div.GetF().Args
		return []types.T{types.T(args[0].Typ.Id), types.T(args[1].Typ.Id), types.T(div.Typ.Id)}
	}
	enum := planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
	bigint := planpb.Type{Id: int32(types.T_int64)}
	for name, param := range map[string]ParamValue{
		"decimal":  {Value: "0.07", SourceType: decimalParamType("0.07"), HasSourceType: true},
		"integer":  sqlIntParam(3),
		"unsigned": {Value: "18446744073709551615", SourceType: types.T_uint64.ToType(), HasSourceType: true},
		"double":   {Value: "0.5", SourceType: types.T_float64.ToType(), HasSourceType: true},
		"string":   {Value: "2", SourceType: types.T_varchar.ToType(), HasSourceType: true},
	} {
		for _, expr := range []string{"n_name div ?", "? div n_name", "(n_name div ?) + 1", "1 - (? div (n_name))"} {
			t.Run(name+"/"+expr, func(t *testing.T) {
				if name == "double" || name == "string" {
					_, err := fill(t, enum, expr, param)
					require.ErrorContains(t, err, "invalid argument operator div")
					return
				}
				if name == "unsigned" {
					require.Equal(t, []types.T{types.T_decimal256, types.T_decimal256, types.T_uint64},
						argTypes(t, enum, expr, param))
					return
				}
				want := argTypes(t, bigint, expr, param)
				require.Equal(t, want, argTypes(t, enum, expr, param))
				if name == "decimal" {
					require.True(t, want[0].IsDecimal() && want[1].IsDecimal())
				}
			})
		}
	}
}

// EXECUTE binds the statement again with the types and values of its parameters.
func TestExecuteEnumDivIsExactOrRefused(t *testing.T) {
	text, double, unsigned := types.T_varchar.ToType(), types.T_float64.ToType(), types.T_uint64.ToType()
	for _, tc := range []struct {
		name  string
		typ   types.Type
		value any
		want  types.T // result type, or T_any for the binding error
	}{
		{"decimal string", text, "0.07", types.T_int64}, {"whole string", text, "7", types.T_int64},
		{"negative string", text, "-7", types.T_int64}, {"null string", text, nil, types.T_int64},
		{"prefix string", text, "2x", types.T_any}, {"empty string", text, "", types.T_any},
		{"double", double, "0.07", types.T_any}, {"unsigned", unsigned, "18446744073709551615", types.T_uint64},
	} {
		for _, expr := range []string{"n_name div ?", "? div n_name"} {
			t.Run(tc.name+"/"+expr, func(t *testing.T) {
				mock := NewMockOptimizer(false, newPlanTestProcess(t))
				mock.ctxt.tables["nation"].Cols[1].Typ = planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
				stmts, err := mysql.Parse(context.Background(), "select "+expr+" from nation", 1)
				require.NoError(t, err)
				bound, err := BuildPreparedExecutionPlan(&mock.ctxt, stmts[0], []PreparedSourceBinding{{Type: tc.typ}},
					[]any{ParamValue{Value: tc.value, SourceType: tc.typ, HasSourceType: true}})
				if tc.want == types.T_any {
					require.ErrorContains(t, err, "invalid argument operator div")
					return
				}
				require.NoError(t, err)
				div := findPlanFunctionExpr(bound.Plan, "div")
				require.NotNil(t, div)
				require.Equal(t, tc.want, types.T(div.Typ.Id))
				for _, arg := range div.GetF().Args {
					require.True(t, types.T(arg.Typ.Id).IsDecimal())
				}
			})
		}
	}
}

// DIV of two ENUM columns is a BIGINT for the expression around it.
func TestDivOfTwoEnumsKeepsNumericContext(t *testing.T) {
	enum := planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
	bigint := planpb.Type{Id: int32(types.T_int64)}
	bind := func(t *testing.T, column planpb.Type, expr string) *planpb.Expr {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		mock.ctxt.tables["nation"].Cols[1].Typ, mock.ctxt.tables["nation"].Cols[3].Typ = column, column
		stmts, err := mysql.Parse(context.Background(), "select "+expr+" from nation", 1)
		require.NoError(t, err)
		text := types.T_varchar.ToType()
		bound, err := BuildPreparedExecutionPlan(&mock.ctxt, stmts[0], []PreparedSourceBinding{{Type: text}},
			[]any{ParamValue{Value: "0.07", SourceType: text, HasSourceType: true}})
		require.NoError(t, err)
		return bound.Plan.GetQuery().Nodes[1].ProjectList[0]
	}
	for _, expr := range []string{"n_name div n_comment div ?", "n_name div n_comment + ?", "(n_name div n_comment) * ?"} {
		want, got := bind(t, bigint, expr), bind(t, enum, expr)
		require.Equal(t, want.Typ.Id, got.Typ.Id, expr)
		for i, arg := range want.GetF().Args {
			require.Equal(t, arg.Typ.Id, got.GetF().Args[i].Typ.Id, expr)
			require.True(t, types.T(arg.Typ.Id).IsDecimal(), expr)
		}
	}
}

// A prepared plan keeps the type that a user variable has at PREPARE, and a
// later value could be rounded to it.
func TestPreparedEnumDivRefusesUserVariable(t *testing.T) {
	for _, expr := range []string{"n_name div @a", "@a div n_name", "n_name div (@a + 1)", "? + (n_name div @a)"} {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		mock.ctxt.tables["nation"].Cols[1].Typ = planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
		_, err := runOneStmt(mock, t, "prepare p from 'select "+expr+" from nation'")
		require.ErrorContains(t, err, "invalid argument operator div", expr)
	}
}

func TestEnumTildeInRowOrderComparison(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	mock.ctxt.tables["nation"].Cols[1].Typ = planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
	for _, expr := range []string{"~n_name", "n_name div 2", "n_name / 2"} {
		_, err := runOneStmt(mock, t, "select * from nation where (n_name, n_regionkey, "+expr+
			") < (select r_name, r_regionkey, 1 from region limit 1)")
		require.NoError(t, err, expr)
	}
}

// The type of a DIV operand in a scalar subquery comes from the subquery's
// column, also when the outer query has an ENUM column with the same name.
func TestEnumDivInSubqueryUsesItsOwnColumn(t *testing.T) {
	bind := func(t *testing.T, outer, inner planpb.Type) *planpb.Expr {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		mock.ctxt.tables["nation"].Cols[1].Typ = outer
		mock.ctxt.tables["nation2"].Cols[1].Typ = inner
		prepared, err := runOneStmt(mock, t,
			"prepare p from 'select ? + (select n_name div 2 from nation2 limit 1) from nation'")
		require.NoError(t, err)
		filled, _, err := FillValuesOfParamsInPlanWithSpecialization(
			context.Background(), prepared.GetDcl().GetPrepare().Plan, []any{sqlIntParam(3)})
		require.NoError(t, err)
		plus := findPlanFunctionExpr(filled, "+")
		require.NotNil(t, plus)
		return plus
	}
	enum := planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}
	bigint := planpb.Type{Id: int32(types.T_int64)}
	double := planpb.Type{Id: int32(types.T_float64)}
	require.Equal(t, bind(t, bigint, double).Typ.Id, bind(t, enum, double).Typ.Id)
	require.Equal(t, bind(t, double, bigint).Typ.Id, bind(t, double, enum).Typ.Id)
	require.NotEqual(t, bind(t, bigint, double).Typ.Id, bind(t, double, bigint).Typ.Id)
}
