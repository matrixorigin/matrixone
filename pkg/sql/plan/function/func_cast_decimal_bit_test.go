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

package function

import (
	"fmt"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func decimalBitInput(src types.Type, raw []int64, nulls []bool) FunctionTestInput {
	switch src.Oid {
	case types.T_decimal64:
		values := make([]types.Decimal64, len(raw))
		for i, n := range raw {
			values[i] = types.Decimal64(n)
		}
		return NewFunctionTestInput(src, values, nulls)
	case types.T_decimal128:
		values := make([]types.Decimal128, len(raw))
		for i, n := range raw {
			values[i] = types.Decimal128FromInt64(n)
		}
		return NewFunctionTestInput(src, values, nulls)
	default:
		values := make([]types.Decimal256, len(raw))
		for i, n := range raw {
			values[i] = types.Decimal256FromInt64(n)
		}
		return NewFunctionTestInput(src, values, nulls)
	}
}

func TestDecimalBitCast(t *testing.T) {
	proc := newMemoryFunctionTestProcess(t)
	t.Cleanup(func() {
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
		require.Zero(t, proc.Mp().OnHeapCurrNB())
	})
	proc.SetStmtProfile(&process.StmtProfile{})
	for _, oid := range []types.T{types.T_decimal64, types.T_decimal128, types.T_decimal256} {
		for _, width := range []int32{1, 8, 64} {
			t.Run(fmt.Sprintf("%s/bit%d", oid.OidString(), width), func(t *testing.T) {
				src, dst := oid.ToType(), types.New(types.T_bit, width, 0)
				src.Scale = 2
				high := int64(1234567890123456)
				if width < 64 {
					high = 1<<width - 1
				}
				// A NULL masks an out-of-range value. The first real failure is -0.01.
				raw := []int64{high*100 + 99, -123, 99, -1, -199, 25699}
				nulls := []bool{false, true, false, false, false, false}
				proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", false)
				fc := NewFunctionTestCase(proc, []FunctionTestInput{
					decimalBitInput(src, raw, nulls),
					NewFunctionTestInput(dst, []uint64{}, nil),
				}, NewFunctionTestResult(dst, false, []uint64{uint64(high), 0, 0, 0, 0, uint64(min(high, 256))}, nulls), NewCast)
				defer fc.Free()
				before, err := fc.parameters[0].MarshalBinary()
				require.NoError(t, err)
				out, err := fc.DebugRun()
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange))
				require.Contains(t, err.Error(), fmt.Sprintf("bit(%d), value '-0'", width))
				require.Equal(t, 3, vector.MustFunctionResult[uint64](fc.result).ResultLength())
				require.Equal(t, uint64(high), vector.GetFixedAtNoTypeCheck[uint64](out, 0))
				require.True(t, out.IsNull(1))
				require.Zero(t, vector.GetFixedAtNoTypeCheck[uint64](out, 2))
				proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
				fc.fn = NewAssignIgnoreCast
				ok, info := fc.Run()
				require.True(t, ok, info)
				after, err := fc.parameters[0].MarshalBinary()
				require.NoError(t, err)
				require.Equal(t, before, after)
			})
		}
	}
}

func TestDecimalBitWideBoundary(t *testing.T) {
	proc := newMemoryFunctionTestProcess(t)
	defer proc.Free()
	proc.SetStmtProfile(&process.StmtProfile{})
	dst := types.New(types.T_bit, 64, 0)
	for _, tc := range []struct {
		oid          types.T
		width, scale int32
	}{
		{types.T_decimal128, 38, 18},
		{types.T_decimal256, 65, 30},
	} {
		t.Run(tc.oid.OidString(), func(t *testing.T) {
			src := types.New(tc.oid, tc.width, tc.scale)
			input := vector.NewVec(src, proc.Mp())
			defer input.Free(proc.Mp())
			for _, s := range []string{"18446744073709551615.99", "18446744073709551616.01", "-0.1"} {
				if tc.oid == types.T_decimal128 {
					x, err := types.ParseDecimal128(s, tc.width, tc.scale)
					require.NoError(t, err)
					require.NoError(t, vector.AppendFixed(input, x, false, proc.Mp()))
				} else {
					x, err := types.ParseDecimal256(s, tc.width, tc.scale)
					require.NoError(t, err)
					require.NoError(t, vector.AppendFixed(input, x, false, proc.Mp()))
				}
			}
			proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", false)
			_, err := runCast(t, proc, input, dst, NewCast)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange))
			require.Contains(t, err.Error(), "bit(64), value '18446744073709551616'")
			proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
			got, err := runCast(t, proc, input, dst, NewAssignIgnoreCast)
			require.NoError(t, err)
			defer got.Free(proc.Mp())
			require.Equal(t, []uint64{math.MaxUint64, math.MaxUint64, 0}, vector.MustFixedColWithTypeCheck[uint64](got))
		})
	}
}

func TestDecimalBitConstantAndEmpty(t *testing.T) {
	proc := newMemoryFunctionTestProcess(t)
	defer proc.Free()
	dst := types.New(types.T_bit, 8, 0)
	for _, typ := range []types.Type{types.New(types.T_decimal64, 18, 2), types.New(types.T_decimal128, 38, 2), types.New(types.T_decimal256, 65, 2)} {
		t.Run(typ.Oid.OidString(), func(t *testing.T) {
			empty := vector.NewVec(typ, proc.Mp())
			defer empty.Free(proc.Mp())
			null := vector.NewConstNull(typ, 7, proc.Mp())
			defer null.Free(proc.Mp())
			var c *vector.Vector
			var err error
			// typeswitch:partial only the three physical DECIMAL inputs occur here
			switch typ.Oid {
			case types.T_decimal64:
				c, err = vector.NewConstFixed(typ, types.Decimal64(1799), 7, proc.Mp())
			case types.T_decimal128:
				c, err = vector.NewConstFixed(typ, types.Decimal128FromInt64(1799), 7, proc.Mp())
			case types.T_decimal256:
				c, err = vector.NewConstFixed(typ, types.Decimal256FromInt64(1799), 7, proc.Mp())
			}
			require.NoError(t, err)
			defer c.Free(proc.Mp())
			for _, input := range []*vector.Vector{empty, null, c} {
				out, err := runCast(t, proc, input, dst, NewCast)
				require.NoError(t, err)
				defer out.Free(proc.Mp())
				require.Equal(t, dst, *out.GetType())
				require.Equal(t, input.Length(), out.Length())
				for i := 0; i < out.Length(); i++ {
					require.Equal(t, input == null, out.IsNull(uint64(i)))
					if input == c {
						require.Equal(t, uint64(17), vector.GetFixedAtNoTypeCheck[uint64](out, i))
					}
				}
			}
		})
	}
}

func decimalBitBatch(tb testing.TB, oid types.T, n int) *FunctionTestCase {
	tb.Helper()
	proc := newMemoryFunctionTestProcess(tb)
	tb.Cleanup(proc.Free)
	src, dst := oid.ToType(), types.New(types.T_bit, 64, 0)
	src.Scale = 3
	raw := make([]int64, n)
	want := make([]uint64, n)
	for i := range want {
		want[i] = uint64(i) + 1000
		raw[i] = int64(want[i]*1000 + 999)
	}
	fc := NewFunctionTestCase(proc, []FunctionTestInput{decimalBitInput(src, raw, nil), NewFunctionTestInput(dst, []uint64{}, nil)}, NewFunctionTestResult(dst, false, want, nil), NewCast)
	tb.Cleanup(fc.Free)
	return &fc
}

func TestDecimalBitBatchAllocations(t *testing.T) {
	for _, oid := range []types.T{types.T_decimal64, types.T_decimal128, types.T_decimal256} {
		t.Run(oid.OidString(), func(t *testing.T) {
			fc := decimalBitBatch(t, oid, 4096)
			ok, info := fc.Run()
			require.True(t, ok, info)
			var err error
			allocs := testing.AllocsPerRun(5, func() { _, err = fc.DebugRun() })
			require.NoError(t, err)
			// The dispatcher creates a vector wrapper. No per-row text allocation.
			require.LessOrEqual(t, allocs, 1.0)
		})
	}
}

func BenchmarkDecimalBitBatch(b *testing.B) {
	for _, oid := range []types.T{types.T_decimal64, types.T_decimal128, types.T_decimal256} {
		for _, n := range []int{1, 4096} {
			b.Run(fmt.Sprintf("%s/%d", oid.OidString(), n), func(b *testing.B) {
				decimalBitBatch(b, oid, n).Benchmark(b)
			})
		}
	}
}
