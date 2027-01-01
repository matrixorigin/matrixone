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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestSubstringASCIIFastPath(t *testing.T) {
	for _, input := range []string{"", "a\x00bc", strings.Repeat("abcdef", 8), "a你好b", "abc\xffz"} {
		for _, bounds := range [][2]int64{{1, 2}, {-3, 2}, {0, 2}, {2, -1}, {100, 2}} {
			for _, withLength := range []bool{false, true} {
				// Preserve the former rune-based text semantics, including
				// replacement of invalid UTF-8, independently of the fast path.
				runes := []rune(input)
				left, right := substringBounds(len(runes), bounds[0], bounds[1], withLength)
				got := substringByDomain([]byte(input), bounds[0], bounds[1], withLength, false)
				require.Equal(t, string(runes[left:right]), string(got))
			}
		}
	}
	input := []byte(strings.Repeat("abcdef", 8))
	var output []byte
	allocs := testing.AllocsPerRun(100, func() {
		output = substringByDomain(input, 1, 10, true, false)
	})
	require.Equal(t, "abcdefabcd", string(output))
	require.Zero(t, allocs, "ASCII substring must not materialize temporary runes or strings")
}

// TestSubstringPrefixAndConstantBounds compares every bound pair, constant and
// per row, with the rune-based definition.
func TestSubstringPrefixAndConstantBounds(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	values := []string{"", "a", "ab", "abc", "ab你c", "你ab", "ab\xff", "\xffab", "ab\xe4\xbd", "13-345-678-9012", strings.Repeat("abcdef", 8), strings.Repeat("ab", 20) + "é"}
	n := len(values)
	input := vector.NewVec(types.T_varchar.ToType(), mp)
	defer input.Free(mp)
	for _, v := range values {
		require.NoError(t, vector.AppendBytes(input, []byte(v), false, mp))
	}
	require.NoError(t, vector.AppendBytes(input, nil, true, mp))
	bounds := []int64{math.MinInt64, -3, -1, 0, 1, 2, 3, 4, 15, 16, 41, 42, math.MaxInt64}
	for _, start := range bounds {
		for _, length := range bounds {
			for _, constant := range []bool{true, false} {
				func() {
					var args [2]*vector.Vector
					for i, bound := range []int64{start, length} {
						var err error
						if constant {
							args[i], err = vector.NewConstFixed(types.T_int64.ToType(), bound, n+1, mp)
							require.NoError(t, err)
							defer args[i].Free(mp)
						} else {
							args[i] = vector.NewVec(types.T_int64.ToType(), mp)
							defer args[i].Free(mp)
							require.NoError(t, vector.AppendMultiFixed(args[i], bound, false, n+1, mp))
						}
					}
					result := vector.NewFunctionResultWrapper(types.T_varchar.ToType(), mp)
					defer result.Free()
					require.NoError(t, result.PreExtendAndReset(n+1))
					require.NoError(t, SubStringWith3Args([]*vector.Vector{input, args[0], args[1]}, result, proc, n+1))
					got := result.GetResultVector()
					require.Equal(t, n+1, got.Length())
					require.True(t, got.IsNull(uint64(n)))
					for i, v := range values {
						runes := []rune(v)
						left, right := substringBounds(len(runes), start, length, true)
						require.Equal(t, string(runes[left:right]), string(got.GetBytesAt(i)), "%q %d %d", v, start, length)
					}
				}()
			}
		}
	}
	// A NULL constant bound makes every row NULL.
	null := vector.NewConstNull(types.T_int64.ToType(), n, mp)
	defer null.Free(mp)
	two, err := vector.NewConstFixed(types.T_int64.ToType(), int64(2), n, mp)
	require.NoError(t, err)
	defer two.Free(mp)
	result := vector.NewFunctionResultWrapper(types.T_varchar.ToType(), mp)
	defer result.Free()
	for _, args := range [][]*vector.Vector{{input, null, two}, {input, two, null}} {
		require.NoError(t, result.PreExtendAndReset(n))
		require.NoError(t, SubStringWith3Args(args, result, proc, n))
		require.Equal(t, n, result.GetResultVector().GetNulls().Count())
	}
}

func BenchmarkSubstringASCII(b *testing.B) {
	input := []byte(strings.Repeat("abcdef", 8))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		substringByDomain(input, 1, 10, true, false)
	}
}

func TestSubstringExactBinaryStaticDomain(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	for _, oid := range []types.T{types.T_binary, types.T_varbinary} {
		for _, arity := range []int{2, 3} {
			t.Run(fmt.Sprintf("%s/%d", oid, arity), func(t *testing.T) {
				input := testutil.MakeVarlenaVector([][]byte{[]byte("你好"), []byte("你好"), nil}, nil, oid.ToType(), mp)
				defer input.Free(mp)
				input.GetNulls().Add(2)
				two := makeBinaryStringInt64Input(t, proc, []int64{2, 2, 2})
				defer two.Free(mp)
				left := mustResolveFunction(t, proc.Ctx, "left", []types.Type{*input.GetType(), *two.GetType()})
				source, err := RunFunctionDirectly(proc, left.GetEncodedOverloadID(), []*vector.Vector{input, two}, 3)
				require.NoError(t, err)
				defer source.Free(mp)
				require.Equal(t, types.T_varbinary, source.GetType().Oid)
				// LEFT normalizes BINARY to VARBINARY; exercise the exact BINARY
				// registrations separately using the original typed vector.
				if oid == types.T_binary {
					source = input
				}
				if oid == types.T_binary {
					require.Equal(t, []byte("你好"), source.GetBytesAt(0))
				} else {
					require.Equal(t, []byte("你好")[:2], source.GetBytesAt(0), "LEFT on a binary string counts bytes")
				}
				inputs := []*vector.Vector{source, two}
				if arity == 3 {
					one := makeBinaryStringInt64Input(t, proc, []int64{1, 1, 1})
					defer one.Free(mp)
					inputs = append(inputs, one)
				}
				inputTypes := make([]types.Type, len(inputs))
				for i, input := range inputs {
					inputTypes[i] = *input.GetType()
				}
				resolved := mustResolveFunction(t, proc.Ctx, "substring", inputTypes)
				_, cast := resolved.ShouldDoImplicitTypeCast()
				require.False(t, cast)
				output, err := RunFunctionDirectly(proc, resolved.GetEncodedOverloadID(), inputs, 3)
				require.NoError(t, err)
				defer output.Free(mp)
				require.Equal(t, types.T_varbinary, output.GetType().Oid)
				_, overloadIndex := DecodeOverloadID(resolved.GetEncodedOverloadID())
				wantOverload := int32(7 + 2*(arity-2))
				if oid == types.T_varbinary {
					wantOverload++
				}
				require.Equal(t, wantOverload, overloadIndex)
				wantBinary := []byte{0xbd}
				if oid == types.T_binary && arity == 2 {
					wantBinary = []byte{0xbd, 0xa0, 0xe5, 0xa5, 0xbd}
				}
				require.Equal(t, wantBinary, output.GetBytesAt(0))
				require.Equal(t, wantBinary, output.GetBytesAt(1))
				require.True(t, output.IsNull(2))
			})
		}
	}
}
