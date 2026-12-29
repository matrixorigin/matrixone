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

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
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
				family := input.Oid
				if digits.GetP() != nil && (tc.name == "ceil" || tc.name == "ceiling" || tc.name == "floor") {
					family, width = types.T_decimal256, 40
				}
				require.Equal(t, width, got.Typ.Width)
				require.Equal(t, input.Scale, got.Typ.Scale)
				require.Equal(t, int32(family), got.Typ.Id)
				require.Equal(t, int32(input.Oid), got.GetF().Args[0].Typ.Id)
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
	dec64Lit := func(val int64, width, scale int32) *planpb.Expr {
		return &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_decimal64), Width: width, Scale: scale, NotNullable: true},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Decimal64Val{Decimal64Val: &planpb.Decimal64{A: val}}}},
		}
	}
	dec128Lit := func(lo, hi int64, width, scale int32) *planpb.Expr {
		return &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_decimal128), Width: width, Scale: scale, NotNullable: true},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Decimal128Val{Decimal128Val: &planpb.Decimal128{A: lo, B: hi}}}},
		}
	}
	enumLit := func(val uint32) *planpb.Expr {
		return &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_enum), NotNullable: true},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_EnumVal{EnumVal: val}}},
		}
	}
	unsetInt64Lit := func() *planpb.Expr {
		intType := types.T_int64.ToType()
		return &planpb.Expr{
			Typ:  makePlan2Type(&intType),
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{}},
		}
	}

	for _, tc := range []struct {
		name, function string
		input, want    types.Type
		digits         *planpb.Expr
	}{
		{"bool_false_round_38_2", "round", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 37, 0), makePlan2BoolConstExprWithType(false)},
		{"bool_true_round_38_2", "round", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 38, 1), makePlan2BoolConstExprWithType(true)},
		{"bool_false_round_37_2", "round", types.New(types.T_decimal128, 37, 2), types.New(types.T_decimal128, 36, 0), makePlan2BoolConstExprWithType(false)},
		{"bool_false_round_18_2", "round", types.New(types.T_decimal64, 18, 2), types.New(types.T_decimal64, 17, 0), makePlan2BoolConstExprWithType(false)},
		{"bool_true_round_18_2", "round", types.New(types.T_decimal64, 18, 2), types.New(types.T_decimal64, 18, 1), makePlan2BoolConstExprWithType(true)},
		{"bool_false_round_65_2", "round", types.New(types.T_decimal256, 65, 2), types.New(types.T_decimal256, 64, 0), makePlan2BoolConstExprWithType(false)},
		{"bool_false_truncate_38_2", "truncate", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 36, 0), makePlan2BoolConstExprWithType(false)},
		{"bool_true_truncate_38_2", "truncate", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 37, 1), makePlan2BoolConstExprWithType(true)},
		{"bool_false_ceil_38_2", "ceil", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 37, 0), makePlan2BoolConstExprWithType(false)},
		{"bool_false_ceiling_38_2", "ceiling", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 37, 0), makePlan2BoolConstExprWithType(false)},
		{"bool_false_floor_38_2", "floor", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 37, 0), makePlan2BoolConstExprWithType(false)},
		{"bool_false_round_3_2", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 2, 0), makePlan2BoolConstExprWithType(false)},
		{"bool_true_round_3_2", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 3, 1), makePlan2BoolConstExprWithType(true)},
		{"int8", "round", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 37, 0), makePlan2Int8ConstExprWithType(0)},
		{"int16", "round", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 38, 1), makePlan2Int16ConstExprWithType(1)},
		{"int32", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 2, 0), makePlan2Int32ConstExprWithType(0)},
		{"int32_negative_floor", "floor", types.New(types.T_decimal128, 30, 2), types.New(types.T_decimal128, 29, 0), makePlan2Int32ConstExprWithType(-1)},
		{"uint8", "round", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 37, 0), makePlan2Uint8ConstExprWithType(0)},
		{"uint16", "round", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 38, 1), makePlan2Uint16ConstExprWithType(1)},
		{"uint32", "truncate", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 36, 0), makePlan2Uint32ConstExprWithType(0)},
		{"uint64_valid", "round", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 37, 0), makePlan2Uint64ConstExprWithType(0)},
		{"uint64_overflow_fallback", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 4, 2), makePlan2Uint64ConstExprWithType(math.MaxInt64 + 1)},
		{"float32", "round", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 37, 0), makePlan2Float32ConstExprWithType(0)},
		{"float64", "round", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 38, 1), makePlan2Float64ConstExprWithType(0.6)},
		{"float64_nan_fallback", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 4, 2), makePlan2Float64ConstExprWithType(math.NaN())},
		{"float64_overflow_fallback", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 4, 2), makePlan2Float64ConstExprWithType(1e20)},
		{"decimal64", "round", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 37, 0), dec64Lit(0, 2, 1)},
		{"decimal64_scale_error_fallback", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 4, 2), dec64Lit(1, 18, -20)},
		{"decimal128", "round", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 38, 1), dec128Lit(10, 0, 20, 1)},
		{"decimal128_scale_error_fallback", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 4, 2), dec128Lit(1, 0, 38, -40)},
		{"decimal128_overflow_fallback", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 4, 2), dec128Lit(0, 1, 38, 0)},
		{"string_ceil", "ceil", types.New(types.T_decimal64, 9, 0), types.New(types.T_decimal64, 16, 0), makePlan2StringConstExprWithType("-15")},
		{"string_truncate", "truncate", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 1, 0), makePlan2StringConstExprWithType("0")},
		{"string_ceiling_negative", "ceiling", types.New(types.T_decimal128, 30, 2), types.New(types.T_decimal128, 29, 0), makePlan2StringConstExprWithType("-1")},
		{"string_invalid_fallback", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 4, 2), makePlan2StringConstExprWithType("abc")},
		{"bin_string_valid", "round", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 37, 0), makePlan2StringConstExprWithType("\x00", true)},
		{"bin_string_empty_fallback", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 4, 2), makePlan2StringConstExprWithType("", true)},
		{"bin_string_too_long_fallback", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 4, 2), makePlan2StringConstExprWithType("\x01\x02\x03\x04\x05\x06\x07\x08\x09", true)},
		{"bin_string_overflow_fallback", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 4, 2), makePlan2StringConstExprWithType("\x80\x00\x00\x00\x00\x00\x00\x00", true)},
		{"enum_valid", "round", types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal128, 38, 1), enumLit(1)},
		{"unset_literal_fallback", "round", types.New(types.T_decimal64, 3, 2), types.New(types.T_decimal64, 4, 2), unsetInt64Lit()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := BindFuncExprImplByPlanExpr(t.Context(), tc.function, []*planpb.Expr{
				{Typ: makePlan2Type(&tc.input), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}}, tc.digits,
			})
			require.NoError(t, err)
			require.Equal(t, makePlan2Type(&tc.want), got.Typ)
		})
	}

	t.Run("chained_truncate_round_bool", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			input  types.Type
			digits bool
			want   types.Type
		}{
			{"decimal38_2_false", types.New(types.T_decimal128, 38, 2), false, types.New(types.T_decimal128, 37, 0)},
			{"decimal38_2_true", types.New(types.T_decimal128, 38, 2), true, types.New(types.T_decimal128, 37, 0)},
			{"decimal18_2_false", types.New(types.T_decimal64, 18, 2), false, types.New(types.T_decimal64, 17, 0)},
			{"decimal18_2_true", types.New(types.T_decimal64, 18, 2), true, types.New(types.T_decimal64, 17, 0)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rounded, err := BindFuncExprImplByPlanExpr(t.Context(), "round", []*planpb.Expr{
					{Typ: makePlan2Type(&tc.input), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}},
					makePlan2BoolConstExprWithType(tc.digits),
				})
				require.NoError(t, err)
				truncated, err := BindFuncExprImplByPlanExpr(t.Context(), "truncate", []*planpb.Expr{
					rounded,
					makePlan2Int64ConstExprWithType(0),
				})
				require.NoError(t, err)
				require.Equal(t, makePlan2Type(&tc.want), truncated.Typ)
			})
		}
	})
}

func TestDecimalRoundingConstantExpressionAndSQLMetadata(t *testing.T) {
	buildSelectType := func(t *testing.T, ctx context.Context, sql string, isPrepare bool) planpb.Type {
		t.Helper()
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		mockCtx := NewMockCompilerContext(false)
		mockCtx.SetContext(ctx)
		logicPlan, err := BuildPlan(mockCtx, stmt, isPrepare)
		require.NoError(t, err)
		nodes := logicPlan.GetQuery().GetNodes()
		require.NotEmpty(t, nodes)
		root := nodes[len(nodes)-1]
		require.NotEmpty(t, root.ProjectList)
		return root.ProjectList[0].Typ
	}

	const max38Carry = "cast(999999999999999999999999999999999999.99 as decimal(38,2))"
	const max38NoCarry = "cast(999999999999999999999999999999999999.49 as decimal(38,2))"
	const dec37Carry = "cast(99999999999999999999999999999999999.99 as decimal(37,2))"

	for _, tc := range []struct {
		name      string
		sql       string
		isPrepare bool
		oid       types.T
		width     int32
		scale     int32
	}{
		{"round_38_2_false", "select round(" + max38Carry + ", false)", false, types.T_decimal128, 37, 0},
		{"round_38_2_true", "select round(" + max38Carry + ", true)", false, types.T_decimal128, 38, 1},
		{"truncate_round_38_2_false", "select truncate(round(" + max38Carry + ", false), 0)", false, types.T_decimal128, 37, 0},
		{"truncate_round_38_2_true", "select truncate(round(" + max38Carry + ", true), 0)", false, types.T_decimal128, 37, 0},
		{"round_38_2_not_true", "select round(" + max38Carry + ", not true)", false, types.T_decimal128, 37, 0},
		{"round_38_2_not_true_prepared", "select round(" + max38Carry + ", not true)", true, types.T_decimal128, 37, 0},
		{"round_38_2_not_false", "select round(" + max38Carry + ", not false)", false, types.T_decimal128, 38, 1},
		{"truncate_round_38_2_not_true", "select truncate(round(" + max38Carry + ", not true), 0)", false, types.T_decimal128, 37, 0},
		{"round_38_2_eq_false", "select round(" + max38Carry + ", 1 = 2)", false, types.T_decimal128, 37, 0},
		{"round_38_2_cast_false_int", "select round(" + max38Carry + ", cast(false as int))", false, types.T_decimal128, 37, 0},
		{"round_38_2_cast_null_bool", "select round(" + max38Carry + ", cast(null as bool))", false, types.T_decimal128, 38, 2},
		{"round_38_2_cast_u64_signed", "select round(" + max38Carry + ", cast(18446744073709551614 as signed))", false, types.T_decimal128, 38, 0},
		{"round_38_2_failing_fold_fallback", "select round(cast(1.23 as decimal(3,2)), cast('abc' as decimal(3,0)))", false, types.T_decimal64, 4, 2},
		{"floor_16_15_param", "select floor(cast(-1.25 as decimal(16,15)), ?)", true, types.T_decimal128, 33, 15},
		{"ceil_38_30_param", "select ceil(cast(1.25 as decimal(38,30)), cast(? as signed))", true, types.T_decimal256, 68, 30},
		{"ceiling_16_0_param", "select ceiling(cast(1 as decimal(16,0)), ?)", true, types.T_decimal64, 18, 0},
		{"floor_16_15_literal", "select floor(cast(-1.25 as decimal(16,15)), -3)", true, types.T_decimal64, 4, 0},
		{"round_3_2_param_nonconst", "select round(cast(9.99 as decimal(3,2)), ?)", true, types.T_decimal64, 4, 2},
		{"round_3_2_case_const_false", "select round(cast(9.99 as decimal(3,2)), case when true then false else true end)", false, types.T_decimal64, 2, 0},
		{"round_3_2_case_nonconst_param", "select round(cast(9.99 as decimal(3,2)), case when ? = 1 then false else true end)", true, types.T_decimal64, 4, 2},
		{"round_3_2_case_then_nonconst_param", "select round(cast(9.99 as decimal(3,2)), case when true then cast(? as signed) else 0 end)", true, types.T_decimal64, 4, 2},
		{"round_3_2_case_else_nonconst_param", "select round(cast(9.99 as decimal(3,2)), case when false then 0 else cast(? as signed) end)", true, types.T_decimal64, 4, 2},
		{"round_38_2_case_false", "select round(" + max38Carry + ", case when true then false else true end)", false, types.T_decimal128, 37, 0},
		{"round_38_2_case_multi_when_dead", "select round(" + max38Carry + ", case when true then false when 1 = 1 then 1 / 0 else true end)", false, types.T_decimal128, 37, 0},
		{"truncate_round_38_2_case_false", "select truncate(round(" + max38Carry + ", case when true then false else true end), 0)", false, types.T_decimal128, 37, 0},
		{"round_38_2_case_dead_divzero", "select round(" + max38Carry + ", case when true then false else 1 / 0 end)", false, types.T_decimal128, 37, 0},
		{"round_38_2_case_else_dead_divzero", "select round(" + max38Carry + ", case when false then 1 / 0 else false end)", false, types.T_decimal128, 37, 0},
		{"round_38_2_case_no_else_null", "select round(" + max38Carry + ", case when false then 1 end)", false, types.T_decimal128, 38, 2},
		{"round_38_2_case_then_null", "select round(" + max38Carry + ", case when true then null else false end)", false, types.T_decimal128, 38, 2},
		{"round_38_2_if_true_dead_divzero", "select round(" + max38Carry + ", if(true, false, 1 / 0))", false, types.T_decimal128, 37, 0},
		{"round_38_2_if_int_cond_dead_divzero", "select round(" + max38Carry + ", if(1, false, 1 / 0))", false, types.T_decimal128, 37, 0},
		{"round_38_2_if_false_dead_divzero", "select round(" + max38Carry + ", if(false, 1 / 0, false))", false, types.T_decimal128, 37, 0},
		{"round_38_2_if_null_cond", "select round(" + max38Carry + ", if(null, 1 / 0, false))", false, types.T_decimal128, 37, 0},
		{"round_3_2_if_nonconst_param", "select round(cast(9.99 as decimal(3,2)), if(?, false, true))", true, types.T_decimal64, 4, 2},
		{"round_3_2_if_branch_nonconst_param", "select round(cast(9.99 as decimal(3,2)), if(true, cast(? as signed), 0))", true, types.T_decimal64, 4, 2},
		{"round_3_2_if_invalid_cond_fallback", "select round(cast(9.99 as decimal(3,2)), if('0xzz', false, true))", false, types.T_decimal64, 4, 2},
		{"round_38_2_coalesce_dead_divzero", "select round(" + max38Carry + ", coalesce(null, false, 1 / 0))", false, types.T_decimal128, 37, 0},
		{"round_38_2_coalesce_all_null", "select round(" + max38Carry + ", coalesce(null, cast(null as bool)))", false, types.T_decimal128, 38, 2},
		{"round_3_2_coalesce_nonconst_param", "select round(cast(9.99 as decimal(3,2)), coalesce(null, ?, false))", true, types.T_decimal64, 4, 2},
		{"round_38_2_ifnull_false", "select round(" + max38Carry + ", ifnull(null, false))", false, types.T_decimal128, 37, 0},
		{"round_38_2_nullif_zero", "select round(" + max38Carry + ", nullif(0, 1))", false, types.T_decimal128, 37, 0},
		{"round_38_2_in_list_const", "select round(" + max38Carry + ", 1 in (2, 3))", false, types.T_decimal128, 37, 0},
		{"round_3_2_in_list_param", "select round(cast(9.99 as decimal(3,2)), 1 in (2, ?))", true, types.T_decimal64, 4, 2},
		{"round_3_2_volatile_rand", "select round(cast(9.99 as decimal(3,2)), rand())", false, types.T_decimal64, 4, 2},
		{"round_3_2_divzero_fallback", "select round(cast(9.99 as decimal(3,2)), 1 / 0)", false, types.T_decimal64, 4, 2},
		{"round_3_2_not_param_fallback", "select round(cast(9.99 as decimal(3,2)), not ?)", true, types.T_decimal64, 4, 2},
		{"round_3_2_prepared_temporal_cast_not_frozen", "select round(cast(9.99 as decimal(3,2)), cast('2026-01-01' as date) is null)", true, types.T_decimal64, 4, 2},
		{"round_3_2_prepared_nontemporal_cast_const", "select round(cast(9.99 as decimal(3,2)), cast('0' as signed) + 0)", true, types.T_decimal64, 2, 0},
		{"round_3_2_nonprepared_temporal_cast_const", "select round(cast(9.99 as decimal(3,2)), cast('2026-01-01' as date) is null)", false, types.T_decimal64, 2, 0},
		{"round_3_2_if_coalesce_hex30_2", "select round(cast(1.23 as decimal(3,2)), if(coalesce(x'30', x'31'), 0, 2))", false, types.T_decimal64, 3, 2},
		{"round_3_2_if_coalesce_hex30_1", "select round(cast(1.23 as decimal(3,2)), if(coalesce(x'30', x'31'), 0, 1))", false, types.T_decimal64, 3, 1},
		{"round_3_2_if_case_hex30_2", "select round(cast(1.23 as decimal(3,2)), if(case when true then x'30' else x'31' end, 0, 2))", false, types.T_decimal64, 3, 2},
		{"round_3_2_if_nested_if_hex30_2", "select round(cast(1.23 as decimal(3,2)), if(if(true, x'30', x'31'), 0, 2))", false, types.T_decimal64, 3, 2},
		{"round_3_2_if_direct_hex30_0", "select round(cast(1.23 as decimal(3,2)), if(x'30', 0, 2))", false, types.T_decimal64, 2, 0},
		{"round_38_2_coalesce_hex30_0", "select round(" + max38Carry + ", coalesce(x'30', x'31'))", false, types.T_decimal128, 37, 0},
		{"round_38_2_direct_hex00_0", "select round(" + max38Carry + ", x'00')", false, types.T_decimal128, 37, 0},
		{"round_38_2_cast_coalesce_dec256_0", "select round(" + max38Carry + ", cast(coalesce(cast(0 as decimal(65,0)), cast(1 as decimal(65,0))) as signed))", false, types.T_decimal128, 37, 0},
		{"truncate_round_38_2_cast_coalesce_dec256_0", "select truncate(round(" + max38Carry + ", cast(coalesce(cast(0 as decimal(65,0)), cast(1 as decimal(65,0))) as signed)), 0)", false, types.T_decimal128, 37, 0},
		{"round_38_2_cast_dec256_0", "select round(" + max38Carry + ", cast(cast(0 as decimal(65,0)) as signed))", false, types.T_decimal128, 37, 0},
		{"round_38_2_cast_dec256_1", "select round(" + max38Carry + ", cast(cast(1 as decimal(65,0)) as signed))", false, types.T_decimal128, 38, 1},
		{"round_38_2_implicit_dec256_0", "select round(" + max38Carry + ", cast(0 as decimal(65,0)))", false, types.T_decimal128, 37, 0},
		{"round_38_2_case_dec256_dead_bad", "select round(" + max38Carry + ", cast(case when true then cast(0 as decimal(65,0)) else cast('bad' as decimal(65,0)) end as signed))", false, types.T_decimal128, 37, 0},
		{"round_38_2_coalesce_null_dec256_dead_bad", "select round(" + max38Carry + ", cast(coalesce(cast(null as decimal(65,0)), cast(0 as decimal(65,0)), cast('bad' as decimal(65,0))) as signed))", false, types.T_decimal128, 37, 0},
		{"round_38_2_if_dec256_cond_0", "select round(" + max38Carry + ", if(cast(0 as decimal(65,0)), 1, 0))", false, types.T_decimal128, 37, 0},
		{"round_38_2_if_dec256_cond_1_dead_bad", "select round(" + max38Carry + ", cast(if(cast(1 as decimal(65,0)), cast(0 as decimal(65,0)), cast('bad' as decimal(65,0))) as signed))", false, types.T_decimal128, 37, 0},
		{"round_38_2_nocarry_false", "select round(" + max38NoCarry + ", false)", false, types.T_decimal128, 37, 0},
		{"round_37_2_false", "select round(" + dec37Carry + ", false)", false, types.T_decimal128, 36, 0},
		{"round_18_2_literal_false", "select round(9999999999999999.99, false)", false, types.T_decimal128, 17, 0},
		{"truncate_round_18_2_literal_false", "select truncate(round(9999999999999999.99, false), 0)", false, types.T_decimal128, 17, 0},
		{"round_16_2_literal_false", "select round(99999999999999.99, false)", false, types.T_decimal64, 15, 0},
		{"truncate_round_16_2_literal_false", "select truncate(round(99999999999999.99, false), 0)", false, types.T_decimal64, 15, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := buildSelectType(t, t.Context(), tc.sql, tc.isPrepare)
			require.Equal(t, int32(tc.oid), got.Id)
			require.Equal(t, tc.width, got.Width)
			require.Equal(t, tc.scale, got.Scale)
		})
	}

	t.Run("authorization_view_skips_expr_fold_but_resolves_literal", func(t *testing.T) {
		authCtx := defines.WithAuthorizationViewBinding(t.Context())
		litTyp := buildSelectType(t, authCtx, "select round("+max38Carry+", false)", false)
		require.Equal(t, int32(37), litTyp.Width)
		require.Zero(t, litTyp.Scale)

		exprTyp := buildSelectType(t, authCtx, "select round("+max38Carry+", not true)", false)
		require.Equal(t, int32(38), exprTyp.Width)
		require.Equal(t, int32(2), exprTyp.Scale)
	})

	t.Run("nonconst_bool_column_retains_conservative_metadata", func(t *testing.T) {
		input := types.New(types.T_decimal128, 38, 2)
		boolType := types.T_bool.ToType()
		got, err := BindFuncExprImplByPlanExpr(t.Context(), "round", []*planpb.Expr{
			{Typ: makePlan2Type(&input), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}},
			{Typ: makePlan2Type(&boolType), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 1}}},
		})
		require.NoError(t, err)
		require.Equal(t, int32(38), got.Typ.Width)
		require.Equal(t, int32(2), got.Typ.Scale)
	})

	t.Run("ctas_max_precision_bool_round_trip", func(t *testing.T) {
		stmt, err := parsers.ParseOne(
			t.Context(), dialect.MYSQL,
			"create table rounded_bool as select round("+max38Carry+", false) as r_false, round("+max38Carry+", true) as r_true, truncate(round("+max38Carry+", false), 0) as tr_false",
			1,
		)
		require.NoError(t, err)
		defer stmt.Free()

		logicPlan, err := BuildPlan(NewMockCompilerContext(false), stmt, false)
		require.NoError(t, err)
		cols := logicPlan.GetDdl().GetCreateTable().GetTableDef().GetCols()
		require.GreaterOrEqual(t, len(cols), 3)
		require.Equal(t, "r_false", cols[0].Name)
		require.Equal(t, int32(37), cols[0].Typ.Width)
		require.Zero(t, cols[0].Typ.Scale)
		require.Equal(t, "r_true", cols[1].Name)
		require.Equal(t, int32(38), cols[1].Typ.Width)
		require.Equal(t, int32(1), cols[1].Typ.Scale)
		require.Equal(t, "tr_false", cols[2].Name)
		require.Equal(t, int32(37), cols[2].Typ.Width)
		require.Zero(t, cols[2].Typ.Scale)
	})

	t.Run("binary_string_cast_edges", func(t *testing.T) {
		proc := NewMockCompilerContext(false).GetProcess()
		int64Typ := types.T_int64.ToType()
		castBin := func(raw string) (*planpb.Expr, error) {
			expr, err := appendCastBeforeExpr(t.Context(), makePlan2StringConstExprWithType(raw, true), makePlan2Type(&int64Typ))
			require.NoError(t, err)
			return ConstantFold(batch.EmptyForConstFoldBatch, expr, proc, false, true)
		}
		folded, err := castBin("\x01")
		require.NoError(t, err)
		require.Equal(t, int64(1), folded.GetLit().GetI64Val())

		_, err = castBin("")
		require.Error(t, err)

		_, err = castBin("\x80\x00\x00\x00\x00\x00\x00\x00")
		require.Error(t, err)
	})

	t.Run("nil_process_and_even_case_builder_guards", func(t *testing.T) {
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "select round("+max38Carry+", not true)", 1)
		require.NoError(t, err)
		defer stmt.Free()
		nilProcCtx := NewMockCompilerContext(false)
		nilProcCtx.GetProcessFunc = func() *process.Process { return nil }
		logicPlan, err := BuildPlan(nilProcCtx, stmt, false)
		require.NoError(t, err)
		nodes := logicPlan.GetQuery().GetNodes()
		got := nodes[len(nodes)-1].ProjectList[0].Typ
		require.Equal(t, int32(38), got.Width)
		require.Equal(t, int32(2), got.Scale)

		builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(false), false, true)
		input := types.New(types.T_decimal128, 38, 2)
		evenCase, err := BindFuncExprImplByPlanExpr(t.Context(), "case", []*planpb.Expr{
			makePlan2BoolConstExprWithType(false),
			makePlan2Int64ConstExprWithType(0),
		})
		require.NoError(t, err)
		res, err := bindFuncExprImplByPlanExpr(t.Context(), "round", []*planpb.Expr{
			{Typ: makePlan2Type(&input), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}},
			evenCase,
		}, builder)
		require.NoError(t, err)
		require.Equal(t, int32(38), res.Typ.Width)
		require.Equal(t, int32(2), res.Typ.Scale)
	})

	t.Run("internal_wide_decimal256_precision_preserved", func(t *testing.T) {
		param := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_int64)},
			Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}},
		}
		for _, tc := range []struct {
			name        string
			fn          string
			input       types.Type
			digits      *planpb.Expr
			wantW, want int32
		}{
			{"truncate_76_38_param", "truncate", types.New(types.T_decimal256, 76, 38), param, 76, 38},
			{"round_76_38_param", "round", types.New(types.T_decimal256, 76, 38), param, 76, 38},
			{"ceil_sql_45_5_param", "ceil", types.New(types.T_decimal256, 45, 5), param, 70, 5},
			{"floor_sql_65_12_param", "floor", types.New(types.T_decimal256, 65, 12), param, 76, 12},
			{"ceil_76_38_param", "ceil", types.New(types.T_decimal256, 76, 38), param, 76, 38},
			{"truncate_76_38_const_30", "truncate", types.New(types.T_decimal256, 76, 38), makePlan2Int64ConstExprWithType(30), 68, 30},
			{"round_70_35_param", "round", types.New(types.T_decimal256, 70, 35), param, 71, 35},
			{"round_sql_65_2_param_capped", "round", types.New(types.T_decimal256, 65, 2), param, 65, 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got, err := BindFuncExprImplByPlanExpr(t.Context(), tc.fn, []*planpb.Expr{
					{Typ: makePlan2Type(&tc.input), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}},
					tc.digits,
				})
				require.NoError(t, err)
				require.Equal(t, int32(types.T_decimal256), got.Typ.Id)
				require.Equal(t, tc.wantW, got.Typ.Width)
				require.Equal(t, tc.want, got.Typ.Scale)
			})
		}
	})
}
