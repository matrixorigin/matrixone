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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestMixedFloatDivisionBinding(t *testing.T) {
	f, d := types.T_float32.ToType(), types.T_float64.ToType()
	bit := types.New(types.T_bit, 64, 0)
	for _, pair := range [][]types.Type{{f, d}, {d, f}, {f, bit}, {bit, f}, {d, bit}, {bit, d}} {
		for _, op := range []string{"/", "div"} {
			t.Run(pair[0].Oid.String()+op+pair[1].Oid.String(), func(t *testing.T) {
				// DIV cannot use the DOUBLE fallback: truncation can lose a unit.
				if op == "div" && (pair[0] == bit || pair[1] == bit) {
					_, ok := GetFunctionByNameWithoutError(op, pair)
					require.False(t, ok)
					_, _, _, ok = ResolveNumericBinaryTypes(op, pair[0], pair[1], nil)
					require.False(t, ok)
					return
				}
				wantArgs, wantResult := pair, types.T_int64
				if op == "/" {
					wantArgs, wantResult = []types.Type{d, d}, types.T_float64
				}
				resolved := mustResolveFunction(t, t.Context(), op, pair)
				speculative, ok := GetFunctionByNameWithoutError(op, pair)
				require.True(t, ok)
				for _, got := range []FuncGetResult{resolved, speculative} {
					targets, cast := got.ShouldDoImplicitTypeCast()
					require.Equal(t, op == "/", cast)
					if cast {
						require.Equal(t, wantArgs, targets)
					}
					require.Equal(t, wantResult, got.GetReturnType().Oid)
				}
				l, r, out, ok := ResolveNumericBinaryTypes(op, pair[0], pair[1], nil)
				require.True(t, ok)
				require.Equal(t, wantArgs, []types.Type{l, r})
				require.Equal(t, wantResult, out.Oid)
			})
		}
	}
}

func TestBitDivisionKeepsFixedScaleFloatsOutOfDoubleCast(t *testing.T) {
	bit := types.New(types.T_bit, 8, 0)
	for _, oid := range []types.T{types.T_float32, types.T_float64} {
		fixed := types.New(oid, 9, 2)
		for _, args := range [][]types.Type{{bit, fixed}, {fixed, bit}} {
			_, ok := GetFunctionByNameWithoutError("/", args)
			require.False(t, ok, "%v", args)
			_, _, _, ok = ResolveNumericBinaryTypes("/", args[0], args[1], nil)
			require.False(t, ok, "%v", args)
		}
	}
}

func TestLowPrecisionDivWithDouble(t *testing.T) {
	for _, oid := range lowPrecFloatOids {
		d, f := types.T_float64.ToType(), types.T_float32.ToType()
		for _, args := range [][]types.Type{{oid.ToType(), d}, {d, oid.ToType()}} {
			div := mustResolveFunction(t, t.Context(), "div", args)
			targets, cast := div.ShouldDoImplicitTypeCast()
			require.True(t, cast)
			if args[0].Oid == oid {
				require.Equal(t, []types.Type{f, d}, targets)
			} else {
				require.Equal(t, []types.Type{d, f}, targets)
			}
			slash := mustResolveFunction(t, t.Context(), "/", args)
			targets, cast = slash.ShouldDoImplicitTypeCast()
			require.True(t, cast)
			require.Equal(t, []types.Type{d, d}, targets)
		}
	}
}

func TestMixedFloatIntegerDivision(t *testing.T) {
	f, d := types.T_float32.ToType(), types.T_float64.ToType()
	proc := testutil.NewProcess(t)
	// Truncating a binary quotient can miss an integer in either direction.
	// The stored FLOAT 0.07, unlike DOUBLE 0.07, is just above 0.07.
	for _, tc := range []struct {
		name        string
		left, right FunctionTestInput
		want        []int64
		nulls       []bool
		overflow    bool
	}{
		{"float by double",
			NewFunctionTestInput(f, []float32{7, -7, 1, 16777216, 1.5, 0, 7, 9}, make([]bool, 8)),
			NewFunctionTestInput(d, []float64{0.07, 0.07, 0.09090909090909091, 16777217, 3, 3, 0, 0}, []bool{false, false, false, false, false, false, false, true}),
			[]int64{100, -100, 10, 0, 0, 0, 0, 0}, []bool{false, false, false, false, false, false, true, true}, false},
		{"double by constant float",
			NewFunctionTestInput(d, []float64{7, -7, 1}, []bool{false, false, true}),
			NewFunctionTestConstInput(f, []float32{0.07}, []bool{false}),
			[]int64{99, -99, 0}, []bool{false, false, true}, false},
		{"constant float by double",
			NewFunctionTestConstInput(f, []float32{7, 7, 7, 7, 7}, make([]bool, 5)),
			NewFunctionTestInput(d, []float64{2, -2, 0.07, 0, 1e300}, make([]bool, 5)),
			[]int64{3, -3, 100, 0, 0}, []bool{false, false, false, true, false}, false},
		// The exact quotient has magnitude 2^63 plus a fraction. Only
		// its negative truncation is representable as a signed BIGINT.
		{"signed lower bound",
			NewFunctionTestInput(f, []float32{-53}, nil),
			NewFunctionTestInput(d, []float64{5.7462715141731735e-18}, nil),
			[]int64{math.MinInt64}, nil, false},
		{"signed overflow",
			NewFunctionTestInput(f, []float32{53}, nil),
			NewFunctionTestInput(d, []float64{5.7462715141731735e-18}, nil),
			[]int64{0}, nil, true},
		{"unsigned magnitude overflow",
			NewFunctionTestInput(d, []float64{2e19}, nil),
			NewFunctionTestInput(f, []float32{1}, nil),
			[]int64{0}, nil, true},
		{"scaled numerator overflow",
			NewFunctionTestInput(d, []float64{math.MaxFloat64}, []bool{false}),
			NewFunctionTestInput(f, []float32{1}, []bool{false}),
			[]int64{0}, []bool{false}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Check admission before invoking the typed kernel.
			resolved, err := GetFunctionByName(t.Context(), "div", []types.Type{tc.left.typ, tc.right.typ})
			require.NoError(t, err)
			_, cast := resolved.ShouldDoImplicitTypeCast()
			require.False(t, cast)
			result := NewFunctionTestResult(types.T_int64.ToType(), tc.overflow, tc.want, tc.nulls)
			fc := NewFunctionTestCase(proc, []FunctionTestInput{tc.left, tc.right}, result, integerDivFn)
			defer fc.Free()
			require.Equal(t, len(tc.want), fc.fnLength)
			if tc.overflow {
				_, err = fc.DebugRun()
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "expected BIGINT overflow, got %v", err)
				return
			}
			ok, info := fc.Run()
			require.True(t, ok, info)
		})
	}
}
