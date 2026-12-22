// Copyright 2026 Matrix Origin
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

package function

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// referenceDecimalFloat is the pre-optimization conversion: binary32 range
// admission first, then a binary64 parse whose result is narrowed by the caller.
func referenceDecimalFloat(text string, bitSize int) (float64, error) {
	result, err := strconv.ParseFloat(text, bitSize)
	if err != nil {
		return result, err
	}
	if bitSize == 32 {
		result, err = strconv.ParseFloat(text, 64)
	}
	return result, err
}

func TestDecimalToFloatReferenceEquivalence(t *testing.T) {
	for _, tc := range []struct {
		name         string
		source       types.T
		width, scale int32
		texts        []string
	}{
		{"decimal64_scale0_signed_bounds", types.T_decimal64, 18, 0, []string{"999999999999999999", "-999999999999999999", "0"}},
		{"decimal64_scale18", types.T_decimal64, 18, 18, []string{"0.000000000000000001", "-0.000000000000000001", "0.123456789012345678", "-0.123456789012345678"}},
		{"decimal64_ordinary", types.T_decimal64, 18, 6, []string{"12345.678901", "-12345.678901"}},
		{"decimal128_scale0_signed_bounds", types.T_decimal128, 38, 0, []string{"99999999999999999999999999999999999999", "-99999999999999999999999999999999999999", "0"}},
		{"decimal128_scale38", types.T_decimal128, 38, 38, []string{"0.00000000000000000000000000000000000001", "-0.00000000000000000000000000000000000001", "0.99999999999999999999999999999999999999", "-0.99999999999999999999999999999999999999"}},
		{"decimal128_ordinary", types.T_decimal128, 38, 6, []string{"12345.678901", "-12345.678901"}},
	} {
		for _, target := range []types.T{types.T_float32, types.T_float64} {
			t.Run(fmt.Sprintf("%s/%s", tc.name, target), func(t *testing.T) {
				proc := testutil.NewProcess(t)
				sourceType := types.New(tc.source, tc.width, tc.scale)
				targetType := target.ToType()
				nulls := make([]bool, len(tc.texts)+1)
				nulls[len(nulls)-1] = true
				bitSize := 32
				if target == types.T_float64 {
					bitSize = 64
				}

				var values any
				var wanted any
				var emptyTarget any
				switch tc.source {
				case types.T_decimal64:
					input := make([]types.Decimal64, 0, len(nulls))
					if tc.scale == 18 {
						// Pin exact coefficients independently of the decimal text parser.
						input = append(input, 1, types.Decimal64(1).Minus(),
							123456789012345678, types.Decimal64(123456789012345678).Minus())
					} else {
						for _, text := range tc.texts {
							value, err := types.ParseDecimal64(text, tc.width, tc.scale)
							require.NoError(t, err)
							input = append(input, value)
						}
					}
					input = append(input, 0)
					values = input
				case types.T_decimal128:
					input := make([]types.Decimal128, 0, len(nulls))
					for _, text := range tc.texts {
						value, err := types.ParseDecimal128(text, tc.width, tc.scale)
						require.NoError(t, err)
						input = append(input, value)
					}
					input = append(input, types.Decimal128{})
					values = input
				}

				if target == types.T_float32 {
					expected := make([]float32, 0, len(nulls))
					for _, text := range tc.texts {
						value, err := referenceDecimalFloat(text, bitSize)
						require.NoError(t, err)
						expected = append(expected, float32(value))
					}
					expected = append(expected, 0)
					wanted = expected
					emptyTarget = []float32{}
				} else {
					expected := make([]float64, 0, len(nulls))
					for _, text := range tc.texts {
						value, err := referenceDecimalFloat(text, bitSize)
						require.NoError(t, err)
						expected = append(expected, value)
					}
					expected = append(expected, 0)
					wanted = expected
					emptyTarget = []float64{}
				}

				caseTest := NewFunctionTestCase(proc, []FunctionTestInput{
					NewFunctionTestInput(sourceType, values, nulls),
					NewFunctionTestInput(targetType, emptyTarget, nil),
				}, NewFunctionTestResult(targetType, false, wanted, nulls), NewCast)
				defer caseTest.Free()
				got, err := caseTest.DebugRun()
				require.NoError(t, err)
				require.Equal(t, len(nulls), got.Length())
				for row, isNull := range nulls {
					require.Equal(t, isNull, got.IsNull(uint64(row)))
					if isNull {
						continue
					}
					if target == types.T_float32 {
						expected := wanted.([]float32)[row]
						actual := vector.GetFixedAtWithTypeCheck[float32](got, row)
						require.Equal(t, math.Float32bits(expected), math.Float32bits(actual), "row %d", row)
					} else {
						expected := wanted.([]float64)[row]
						actual := vector.GetFixedAtWithTypeCheck[float64](got, row)
						require.Equal(t, math.Float64bits(expected), math.Float64bits(actual), "row %d", row)
					}
				}
			})
		}
	}
}

func TestParseDecimalFloatRangeAdmission(t *testing.T) {
	const (
		maxFloat32       = "340282346638528859811704183484516925440"
		belowOverflow    = "340282356779733661637539395458142568447"
		overflowMidpoint = "340282356779733661637539395458142568448"
		aboveOverflow    = "340282356779733661637539395458142568449"
	)
	for _, tc := range []struct {
		name    string
		text    string
		wantErr bool
	}{
		{"positive_max", maxFloat32, false},
		{"negative_max", "-" + maxFloat32, false},
		{"positive_below_overflow", belowOverflow, false},
		{"negative_below_overflow", "-" + belowOverflow, false},
		{"positive_overflow_midpoint", overflowMidpoint, true},
		{"negative_overflow_midpoint", "-" + overflowMidpoint, true},
		{"positive_above_overflow", aboveOverflow, true},
		{"negative_above_overflow", "-" + aboveOverflow, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseDecimalFloat(tc.text, 32)
			want, referenceErr := referenceDecimalFloat(tc.text, 32)
			require.Equal(t, tc.wantErr, err != nil)
			require.Equal(t, referenceErr != nil, err != nil)
			if err == nil {
				require.Equal(t, math.Float64bits(want), math.Float64bits(got))
			}

			got64, err := parseDecimalFloat(tc.text, 64)
			want64, referenceErr := referenceDecimalFloat(tc.text, 64)
			require.NoError(t, referenceErr)
			require.NoError(t, err)
			require.Equal(t, math.Float64bits(want64), math.Float64bits(got64))
		})
	}
}

func TestDecimal128ToFloatPreservesDoubleRounding(t *testing.T) {
	const text = "1.000000059604644775390635"
	direct32, err := strconv.ParseFloat(text, 32)
	require.NoError(t, err)
	parsed64, err := strconv.ParseFloat(text, 64)
	require.NoError(t, err)
	require.Equal(t, uint32(0x3f800001), math.Float32bits(float32(direct32)))
	require.Equal(t, uint32(0x3f800000), math.Float32bits(float32(parsed64)))

	proc := testutil.NewProcess(t)
	sourceType := types.New(types.T_decimal128, 38, 30)
	positive, err := types.ParseDecimal128(text, 38, 30)
	require.NoError(t, err)
	negative, err := types.ParseDecimal128("-"+text, 38, 30)
	require.NoError(t, err)
	caseTest := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(sourceType, []types.Decimal128{positive, negative}, nil),
		NewFunctionTestInput(types.T_float32.ToType(), []float32{}, nil),
	}, NewFunctionTestResult(types.T_float32.ToType(), false,
		[]float32{math.Float32frombits(0x3f800000), math.Float32frombits(0xbf800000)}, nil), NewCast)
	ok, info := caseTest.RunAndFree()
	require.True(t, ok, info)
}

func TestDecimalToScaledFloatPreservesNullAndErrorAppendSemantics(t *testing.T) {
	for _, source := range []types.T{types.T_decimal64, types.T_decimal128} {
		t.Run(source.String(), func(t *testing.T) {
			ctx := context.Background()
			mp := mpool.MustNewZero()
			width := int32(18)
			if source == types.T_decimal128 {
				width = 38
			}
			sourceType := types.New(source, width, 3)
			sourceVector := vector.NewVec(sourceType, mp)
			defer sourceVector.Free(mp)
			nulls := []bool{false, true, false, false}

			switch source {
			case types.T_decimal64:
				values := make([]types.Decimal64, 0, len(nulls))
				for _, text := range []string{"1.234", "0", "-1.236", "999.995"} {
					value, err := types.ParseDecimal64(text, width, 3)
					require.NoError(t, err)
					values = append(values, value)
				}
				require.NoError(t, vector.AppendFixedList(sourceVector, values, nulls, mp))
			case types.T_decimal128:
				values := make([]types.Decimal128, 0, len(nulls))
				for _, text := range []string{"1.234", "0", "-1.236", "999.995"} {
					value, err := types.ParseDecimal128(text, width, 3)
					require.NoError(t, err)
					values = append(values, value)
				}
				require.NoError(t, vector.AppendFixedList(sourceVector, values, nulls, mp))
			}

			result := vector.NewFunctionResultWrapper(types.T_float32.ToType(), mp).(*vector.FunctionResult[float32])
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(len(nulls)))
			result.GetResultVector().SetType(types.Type{Oid: types.T_float32, Width: 5, Scale: 2})

			var err error
			if source == types.T_decimal64 {
				err = decimalToFloat(ctx, vector.GenerateFunctionFixedTypeParameter[types.Decimal64](sourceVector), result, len(nulls), 32)
			} else {
				err = decimalToFloat(ctx, vector.GenerateFunctionFixedTypeParameter[types.Decimal128](sourceVector), result, len(nulls), 32)
			}
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange))
			require.ErrorContains(t, err, "999.995")

			got := result.GetResultVector()
			require.Equal(t, 3, result.ResultLength(), "the rejected row must not be appended")
			for row, expected := range []float32{1.23, 0, -1.24} {
				require.Equal(t, expected, vector.GetFixedAtWithTypeCheck[float32](got, row))
			}
			require.False(t, got.IsNull(0))
			require.True(t, got.IsNull(1))
			require.False(t, got.IsNull(2))
		})
	}
}

// BenchmarkDecimalToFloatVectors times the real DECIMAL64/128 cast dispatch.
// Independent old-behavior verification is outside the timed region.
func BenchmarkDecimalToFloatVectors(b *testing.B) {
	const rows = 8192
	const positive = "12345.678901"
	const negative = "-12345.678901"
	for _, source := range []types.T{types.T_decimal64, types.T_decimal128} {
		for _, target := range []types.T{types.T_float32, types.T_float64} {
			b.Run(fmt.Sprintf("%s_to_%s", source, target), func(b *testing.B) {
				proc := testutil.NewProcess(b)
				mp := proc.Mp()
				width := int32(18)
				if source == types.T_decimal128 {
					width = 38
				}
				sourceType := types.New(source, width, 6)
				targetType := target.ToType()
				from := vector.NewVec(sourceType, mp)
				defer from.Free(mp)

				switch source {
				case types.T_decimal64:
					values := make([]types.Decimal64, 2)
					for i, text := range []string{positive, negative} {
						value, err := types.ParseDecimal64(text, width, 6)
						require.NoError(b, err)
						values[i] = value
					}
					for row := 0; row < rows; row++ {
						require.NoError(b, vector.AppendFixed(from, values[row%2], false, mp))
					}
				case types.T_decimal128:
					values := make([]types.Decimal128, 2)
					for i, text := range []string{positive, negative} {
						value, err := types.ParseDecimal128(text, width, 6)
						require.NoError(b, err)
						values[i] = value
					}
					for row := 0; row < rows; row++ {
						require.NoError(b, vector.AppendFixed(from, values[row%2], false, mp))
					}
				}

				to := vector.NewConstNull(targetType, rows, mp)
				defer to.Free(mp)
				result := vector.NewFunctionResultWrapper(targetType, mp)
				defer result.Free()
				parameters := []*vector.Vector{from, to}
				run := func() error {
					if err := result.PreExtendAndReset(rows); err != nil {
						return err
					}
					return NewCast(parameters, result, proc, rows)
				}
				require.NoError(b, run())
				bitSize := 32
				if target == types.T_float64 {
					bitSize = 64
				}
				verify := func() {
					got := result.GetResultVector()
					require.Equal(b, rows, got.Length())
					for row := 0; row < rows; row++ {
						text := positive
						if row%2 != 0 {
							text = negative
						}
						value, err := referenceDecimalFloat(text, bitSize)
						require.NoError(b, err)
						require.False(b, got.IsNull(uint64(row)))
						if target == types.T_float32 {
							require.Equal(b, float32(value), vector.GetFixedAtWithTypeCheck[float32](got, row))
						} else {
							require.Equal(b, value, vector.GetFixedAtWithTypeCheck[float64](got, row))
						}
					}
				}
				verify()
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := run(); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
				verify()
			})
		}
	}
}
