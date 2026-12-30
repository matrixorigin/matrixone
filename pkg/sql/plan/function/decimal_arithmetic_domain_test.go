// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func TestArithmeticDecimalCastsRetainIntegerDomain(t *testing.T) {
	for _, integer := range []types.Type{types.T_int32.ToType(), types.T_int64.ToType(), types.T_uint64.ToType(), types.New(types.T_bit, 64, 0)} {
		for _, temporal := range []types.T{types.T_time, types.T_datetime, types.T_timestamp, types.T_decimal64} {
			for _, scale := range []int32{0, 6} {
				for _, op := range []string{"+", "-", "*", "%", "/", "div"} {
					for _, reverse := range []bool{false, true} {
						t.Run(fmt.Sprintf("%s/%s/%s/scale%d/reverse%v", integer.Oid, temporal, op, scale, reverse), func(t *testing.T) {
							inputs := []types.Type{integer, types.New(temporal, 0, scale)}
							idx := 0
							if reverse {
								inputs[0], inputs[1] = inputs[1], inputs[0]
								idx = 1
							}
							resolved, err := GetFunctionByName(t.Context(), op, inputs)
							if integer.Oid == types.T_bit && (op == "div" || (op == "/" && !temporal.IsDecimal())) {
								// Keep rejecting temporal / BIT, BIT / temporal and the DIV pairs.
								require.Error(t, err)
								return
							}
							require.NoError(t, err)
							targets, cast := resolved.ShouldDoImplicitTypeCast()
							if cast && targets[idx].Oid.IsDecimal() && targets[idx].Width > 0 {
								need := integerIntegralWidth(decimalComparisonSource(integer).Oid)
								require.GreaterOrEqual(t, targets[idx].Width-targets[idx].Scale, need)
							}
							if op == "+" || op == "-" || op == "*" || op == "%" {
								_, left, right := fixedTypeCastRule1(inputs[0], inputs[1])
								if cast && targets[0].Oid.IsDecimal() && targets[1].Oid.IsDecimal() {
									require.Equal(t, left.Scale, targets[0].Scale, "widening must not change operand scales")
									require.Equal(t, right.Scale, targets[1].Scale)
								}
							}
						})
					}
				}
			}
		}
	}
}

func TestIntegerDivDomainWideningPreservesLegacyOriginSignature(t *testing.T) {
	inputs := []types.Type{types.T_time.ToTypeWithScale(6), types.T_int64.ToType()}
	current := mustResolveFunction(t, t.Context(), "div", inputs)
	currentTargets, cast := current.ShouldDoImplicitTypeCast()
	require.True(t, cast)
	require.Equal(t, types.New(types.T_decimal128, 19, 0), currentTargets[1])

	legacy := mustResolveFunction(t, WithLegacyDecimalIntegerDiv(t.Context()), "div", inputs)
	legacyTargets, cast := legacy.ShouldDoImplicitTypeCast()
	require.True(t, cast)
	require.Equal(t, types.T_decimal64.ToType(), legacyTargets[1])
	require.Equal(t, current.GetReturnType(), legacy.GetReturnType())
}

func TestBitDecimalDivision(t *testing.T) {
	bit8 := types.New(types.T_bit, 8, 0)
	bit33 := types.New(types.T_bit, 33, 0)
	bit64 := types.New(types.T_bit, 64, 0)
	small := types.New(types.T_decimal64, 10, 2)
	large := types.New(types.T_decimal128, 30, 3)
	wide := types.New(types.T_decimal256, 50, 10)
	for _, tc := range []struct {
		name        string
		left, right types.Type
		increment   int32
		storage     types.T
		want        types.Type
	}{
		{"one bit", types.New(types.T_bit, 1, 0), small, 4, types.T_decimal64, types.New(types.T_decimal128, 7, 4)},
		{"bit dividend", bit8, small, 4, types.T_decimal64, types.New(types.T_decimal128, 14, 4)},
		{"bit divisor", small, bit8, 4, types.T_decimal64, types.New(types.T_decimal128, 14, 6)},
		{"decimal128", bit8, large, 4, types.T_decimal128, types.New(types.T_decimal128, 15, 4)},
		{"precision boundary", types.New(types.T_bit, 32, 0), small, 4, types.T_decimal128, types.New(types.T_decimal128, 38, 4)},
		{"precision promotes operands", bit33, small, 4, types.T_decimal256, types.New(types.T_decimal256, 39, 4)},
		{"wide bit divisor", small, bit33, 4, types.T_decimal128, types.New(types.T_decimal128, 14, 6)},
		{"decimal256", wide, bit8, 4, types.T_decimal256, types.New(types.T_decimal256, 54, 14)},
		{"full width", bit64, small, 4, types.T_decimal256, types.New(types.T_decimal256, 65, 4)},
		{"zero increment", bit33, small, 0, types.T_decimal128, types.New(types.T_decimal128, 35, 0)},
		{"maximum increment", small, bit8, 30, types.T_decimal256, types.New(types.T_decimal256, 40, 30)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var l, r, out types.Type
			var ok bool
			if tc.increment == DefaultDivPrecisionIncrement {
				l, r, out, ok = ResolveNumericBinaryTypes("/", tc.left, tc.right, nil)
			} else {
				ctx = WithDivPrecisionIncrement(ctx, tc.increment)
				l, r, out, ok = ResolveNumericBinaryTypesWithContext(ctx, "/", tc.left, tc.right, nil)
			}
			require.True(t, ok)
			wantCasts := []types.Type{
				types.New(tc.storage, tc.left.Width, tc.left.Scale),
				types.New(tc.storage, tc.right.Width, tc.right.Scale),
			}
			require.Equal(t, wantCasts, []types.Type{l, r})
			require.Equal(t, tc.want, out)

			args := []types.Type{tc.left, tc.right}
			bound := mustResolveFunction(t, ctx, "/", args)
			require.Equal(t, tc.want, bound.GetReturnType())
			targets, cast := bound.ShouldDoImplicitTypeCast()
			require.True(t, cast)
			require.Equal(t, wantCasts, targets)
			_, ok = GetFunctionByNameWithoutError("div", args)
			require.False(t, ok, "DIV needs its own unsigned result and truncation rules")
		})
	}
}
