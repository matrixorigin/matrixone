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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/stretchr/testify/require"
)

func TestDecimalRoundingReturnMetadata(t *testing.T) {
	decimalArg := func(typ types.Type) *planpb.Expr {
		return &planpb.Expr{
			Typ:  makePlan2Type(&typ),
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}},
		}
	}
	ptrTo := func(value int64) *int64 { return &value }
	digitsArg := func(value int64) *planpb.Expr {
		return makePlan2Int64ConstExprWithType(value)
	}

	for _, test := range []struct {
		name     string
		function string
		input    types.Type
		digits   *int64
		want     types.Type
	}{
		{name: "round decimal64", function: "round", input: types.New(types.T_decimal64, 10, 4), digits: ptrTo(int64(2)), want: types.New(types.T_decimal64, 9, 2)},
		{name: "round decimal128", function: "round", input: types.New(types.T_decimal128, 38, 10), digits: ptrTo(int64(5)), want: types.New(types.T_decimal128, 34, 5)},
		{name: "round decimal256", function: "round", input: types.New(types.T_decimal256, 50, 10), digits: ptrTo(int64(5)), want: types.New(types.T_decimal256, 46, 5)},
		{name: "round keeps input when digits exceeds scale", function: "round", input: types.New(types.T_decimal64, 10, 4), digits: ptrTo(int64(8)), want: types.New(types.T_decimal64, 10, 4)},
		{name: "round negative digits reserves carry", function: "round", input: types.New(types.T_decimal128, 30, 0), digits: ptrTo(-30), want: types.New(types.T_decimal128, 31, 0)},
		{name: "round decimal64 negative digits reserves carry", function: "round", input: types.New(types.T_decimal64, 15, 0), digits: ptrTo(-15), want: types.New(types.T_decimal64, 16, 0)},
		{name: "round decimal256 negative digits reserves carry", function: "round", input: types.New(types.T_decimal256, 60, 0), digits: ptrTo(-60), want: types.New(types.T_decimal256, 61, 0)},
		{name: "round negative digits retains fractional envelope", function: "round", input: types.New(types.T_decimal64, 10, 4), digits: ptrTo(-2), want: types.New(types.T_decimal64, 10, 0)},
		{name: "truncate negative digits", function: "truncate", input: types.New(types.T_decimal128, 30, 0), digits: ptrTo(-30), want: types.New(types.T_decimal128, 30, 0)},
		{name: "truncate all fractional", function: "truncate", input: types.New(types.T_decimal64, 3, 3), digits: ptrTo(0), want: types.New(types.T_decimal64, 1, 0)},
		{name: "round decimal19 carry", function: "round", input: types.New(types.T_decimal128, 19, 1), digits: ptrTo(0), want: types.New(types.T_decimal128, 19, 0)},
		{name: "ceil coarse position", function: "ceil", input: types.New(types.T_decimal64, 9, 0), digits: ptrTo(-15), want: types.New(types.T_decimal64, 16, 0)},
		{name: "floor coarse position", function: "floor", input: types.New(types.T_decimal128, 30, 0), digits: ptrTo(-35), want: types.New(types.T_decimal128, 36, 0)},
		{name: "ceil extreme negative digits", function: "ceil", input: types.New(types.T_decimal128, 30, 0), digits: ptrTo(math.MinInt64), want: types.New(types.T_decimal128, 38, 0)},
		{name: "round extreme positive digits", function: "round", input: types.New(types.T_decimal64, 10, 4), digits: ptrTo(math.MaxInt64), want: types.New(types.T_decimal64, 10, 4)},
		{name: "round float", function: "round", input: types.T_float64.ToType(), digits: ptrTo(0), want: types.T_float64.ToType()},
		{name: "truncate decimal64", function: "truncate", input: types.New(types.T_decimal64, 10, 4), digits: ptrTo(int64(2)), want: types.New(types.T_decimal64, 8, 2)},
		{name: "truncate to integer", function: "truncate", input: types.New(types.T_decimal64, 10, 4), digits: ptrTo(int64(0)), want: types.New(types.T_decimal64, 6, 0)},
		{name: "truncate decimal128", function: "truncate", input: types.New(types.T_decimal128, 38, 10), digits: ptrTo(int64(5)), want: types.New(types.T_decimal128, 33, 5)},
		{name: "truncate decimal256", function: "truncate", input: types.New(types.T_decimal256, 50, 10), digits: ptrTo(int64(5)), want: types.New(types.T_decimal256, 45, 5)},
		{name: "ceil decimal64", function: "ceil", input: types.New(types.T_decimal64, 10, 4), want: types.New(types.T_decimal64, 7, 0)},
		{name: "floor decimal64", function: "floor", input: types.New(types.T_decimal64, 10, 4), want: types.New(types.T_decimal64, 7, 0)},
		{name: "ceil decimal19 stays decimal", function: "ceil", input: types.New(types.T_decimal128, 19, 0), want: types.New(types.T_decimal128, 19, 0)},
		{name: "floor decimal19 stays decimal", function: "floor", input: types.New(types.T_decimal128, 19, 0), want: types.New(types.T_decimal128, 19, 0)},
		{name: "ceil with digits", function: "ceil", input: types.New(types.T_decimal64, 10, 4), digits: ptrTo(int64(2)), want: types.New(types.T_decimal64, 9, 2)},
		{name: "ceiling with digits", function: "ceiling", input: types.New(types.T_decimal64, 10, 4), digits: ptrTo(int64(2)), want: types.New(types.T_decimal64, 9, 2)},
		{name: "floor with digits", function: "floor", input: types.New(types.T_decimal64, 10, 4), digits: ptrTo(int64(2)), want: types.New(types.T_decimal64, 9, 2)},
		{name: "ceil keeps input when digits exceeds scale", function: "ceil", input: types.New(types.T_decimal64, 10, 4), digits: ptrTo(int64(8)), want: types.New(types.T_decimal64, 10, 4)},
		{name: "ceil decimal256", function: "ceil", input: types.New(types.T_decimal256, 50, 10), want: types.New(types.T_decimal256, 41, 0)},
		{name: "floor decimal256", function: "floor", input: types.New(types.T_decimal256, 50, 10), want: types.New(types.T_decimal256, 41, 0)},
		{name: "ceil decimal64 max precision with negative digits", function: "ceil", input: types.New(types.T_decimal64, 18, 0), digits: ptrTo(int64(-1)), want: types.New(types.T_decimal64, 18, 0)},
		{name: "ceiling decimal128 max precision with negative digits", function: "ceiling", input: types.New(types.T_decimal128, 38, 0), digits: ptrTo(int64(-1)), want: types.New(types.T_decimal128, 38, 0)},
		{name: "floor decimal256 max precision with negative digits", function: "floor", input: types.New(types.T_decimal256, 65, 0), digits: ptrTo(int64(-1)), want: types.New(types.T_decimal256, 65, 0)},
		{name: "ceil decimal256 reserves carry within family", function: "ceil", input: types.New(types.T_decimal256, 50, 0), digits: ptrTo(int64(-1)), want: types.New(types.T_decimal256, 51, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			args := []*planpb.Expr{decimalArg(test.input)}
			if test.digits != nil {
				args = append(args, digitsArg(*test.digits))
			}
			got, err := BindFuncExprImplByPlanExpr(context.Background(), test.function, args)
			require.NoError(t, err)
			require.Equal(t, makePlan2Type(&test.want), got.Typ)
		})
	}
}

func TestCTASDecimalRoundingMetadataAtMaxPrecision(t *testing.T) {
	for _, function := range []string{"ceil", "ceiling", "floor", "round", "truncate"} {
		t.Run(function, func(t *testing.T) {
			stmt, err := parsers.ParseOne(
				t.Context(), dialect.MYSQL,
				"create table rounded as select "+function+"(cast(1 as decimal(65,0)), -1) as x",
				1,
			)
			require.NoError(t, err)
			defer stmt.Free()

			logicPlan, err := BuildPlan(NewMockCompilerContext(false), stmt, false)
			require.NoError(t, err)
			cols := logicPlan.GetDdl().GetCreateTable().GetTableDef().GetCols()
			require.NotEmpty(t, cols)
			resultType := cols[0].Typ
			require.Equal(t, int32(types.T_decimal256), resultType.Id)
			require.Equal(t, int32(65), resultType.Width)
			require.Zero(t, resultType.Scale)

			// The CTAS result type must be expressible as a regular table schema so
			// dump/restore and SHOW CREATE TABLE can round-trip it.
			roundTripSQL := "create table rounded_copy (x " +
				makeTypeByPlan2Type(resultType).DescString() + ")"
			roundTripStmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, roundTripSQL, 1)
			require.NoError(t, err)
			defer roundTripStmt.Free()
			_, err = BuildPlan(NewMockCompilerContext(false), roundTripStmt, false)
			require.NoError(t, err)
		})
	}
}

func TestDecimalRoundingUnknownDigitsMetadata(t *testing.T) {
	input := types.New(types.T_decimal128, 30, 2)
	digitType := types.T_int64.ToType()
	for _, tc := range []struct {
		name  string
		width int32
	}{
		{"round", 31}, {"truncate", 30}, {"ceil", 38}, {"ceiling", 38}, {"floor", 38},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, digits := range []*planpb.Expr{
				{Typ: makePlan2Type(&digitType), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 1}}},
				{Typ: makePlan2Type(&digitType), Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}}},
				{Typ: makePlan2Type(&digitType), Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Isnull: true}}},
			} {
				got, err := BindFuncExprImplByPlanExpr(t.Context(), tc.name, []*planpb.Expr{
					{Typ: makePlan2Type(&input), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}}, digits,
				})
				require.NoError(t, err)
				width := tc.width
				if digits.GetLit() != nil {
					width = input.Width
				}
				require.Equal(t, width, got.Typ.Width)
				require.Equal(t, input.Scale, got.Typ.Scale)
				require.Equal(t, int32(input.Oid), got.Typ.Id)
			}
		})
	}
}

func TestDecimalRoundingUnspecifiedWidthMetadata(t *testing.T) {
	uintType := types.T_uint64.ToType()
	intType := types.T_int64.ToType()
	for _, name := range []string{"round", "truncate", "ceil", "ceiling", "floor"} {
		t.Run(name, func(t *testing.T) {
			for _, tc := range []struct {
				name   string
				digits func() *planpb.Expr
			}{
				{"default", func() *planpb.Expr { return nil }},
				{"negative", func() *planpb.Expr { return makePlan2Int64ConstExprWithType(-1) }},
				{"zero", func() *planpb.Expr { return makePlan2Int64ConstExprWithType(0) }},
				{"positive", func() *planpb.Expr { return makePlan2Int64ConstExprWithType(2) }},
				{"parameter", func() *planpb.Expr {
					return &planpb.Expr{Typ: makePlan2Type(&intType), Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}}}
				}},
				{"column", func() *planpb.Expr {
					return &planpb.Expr{Typ: makePlan2Type(&intType), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 1}}}
				}},
				{"null", func() *planpb.Expr {
					return &planpb.Expr{Typ: makePlan2Type(&intType), Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Isnull: true}}}
				}},
				{"string", func() *planpb.Expr { return makePlan2StringConstExprWithType("-1") }},
			} {
				t.Run(tc.name, func(t *testing.T) {
					// Unary minus of BIGINT UNSIGNED synthesizes a Decimal128
					// whose width is unspecified, rather than a one-digit domain.
					input, err := BindFuncExprImplByPlanExpr(t.Context(), "unary_minus", []*planpb.Expr{{
						Typ: makePlan2Type(&uintType), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}},
					}})
					require.NoError(t, err)
					require.Equal(t, int32(types.T_decimal128), input.Typ.Id)
					require.Zero(t, input.Typ.Width)
					args := []*planpb.Expr{input}
					if digits := tc.digits(); digits != nil {
						args = append(args, digits)
					}
					got, err := BindFuncExprImplByPlanExpr(t.Context(), name, args)
					require.NoError(t, err)
					require.Equal(t, int32(types.T_decimal128), got.Typ.Id)
					require.Equal(t, int32(38), got.Typ.Width)
					require.Zero(t, got.Typ.Scale)
				})
			}
		})
	}

	// Negative widths also denote unspecified precision. Exercise the
	// reduced-scale path with a nonzero input scale and no representable carry
	// beyond the decimal family bound.
	for _, tc := range []struct {
		name         string
		digits       int64
		width, scale int32
	}{
		{"round", 2, 37, 2},
		{"truncate", 2, 36, 2},
		{"ceil", 2, 37, 2},
		{"floor", -1, 35, 0},
		{"round", -1, 38, 0},
		{"truncate", -1, 38, 0},
		{"truncate", 6, 38, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := types.New(types.T_decimal128, -1, 4)
			got, err := BindFuncExprImplByPlanExpr(t.Context(), tc.name, []*planpb.Expr{
				{Typ: makePlan2Type(&input), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}},
				makePlan2Int64ConstExprWithType(tc.digits),
			})
			require.NoError(t, err)
			require.Equal(t, int32(types.T_decimal128), got.Typ.Id)
			require.Equal(t, tc.width, got.Typ.Width)
			require.Equal(t, tc.scale, got.Typ.Scale)
		})
	}
}

func TestDecimalRoundingCoercedDigitsMetadata(t *testing.T) {
	for _, tc := range []struct {
		name, function string
		input, want    types.Type
		digits         *planpb.Expr
	}{
		{"string", "ceil", types.New(types.T_decimal64, 9, 0), types.New(types.T_decimal64, 18, 0), makePlan2StringConstExprWithType("-15")},
		{"bool", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 4, 2), makePlan2BoolConstExprWithType(false)},
		{"int32", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 4, 2), makePlan2Int32ConstExprWithType(0)},
		{"truncate", "truncate", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 3, 2), makePlan2StringConstExprWithType("0")},
		{"floor", "floor", types.New(types.T_decimal128, 30, 2), types.New(types.T_decimal128, 38, 2), makePlan2Int32ConstExprWithType(-1)},
		{"ceiling", "ceiling", types.New(types.T_decimal128, 30, 2), types.New(types.T_decimal128, 38, 2), makePlan2StringConstExprWithType("-1")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := BindFuncExprImplByPlanExpr(t.Context(), tc.function, []*planpb.Expr{
				{Typ: makePlan2Type(&tc.input), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}}, tc.digits,
			})
			require.NoError(t, err)
			require.Equal(t, makePlan2Type(&tc.want), got.Typ)
		})
	}
}
