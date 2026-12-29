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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestOperatorStrInRetainsOwnedKeys(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, typ := range []types.Type{types.T_varchar.ToType(), types.New(types.T_char, 64, 0)} {
		t.Run(typ.Oid.String(), func(t *testing.T) {
			tuple := vector.NewVec(typ, proc.Mp())
			defer tuple.Free(proc.Mp())
			value := []byte("membership key longer than inline vector storage   ")
			require.NoError(t, vector.AppendBytes(tuple, value, false, proc.Mp()))
			op := newOpOperatorStrIn()
			op.init(nil, tuple)
			probe := append([]byte(nil), tuple.GetBytesAt(0)...)
			// Reusing the list vector must not alter a retained map key.
			tuple.GetBytesAt(0)[0] = 'X'
			require.True(t, op.containsKey(probe))
			require.False(t, op.containsKey(tuple.GetBytesAt(0)))
		})
	}
}

func TestOperatorStrInBinaryProbeAllocations(t *testing.T) {
	key := "membership key longer than the compiler's short-string buffer"
	op := &opOperatorStrIn{typ: types.T_varchar.ToType(), mp: map[string]bool{key: true}}
	probe := []byte(key)
	require.Zero(t, testing.AllocsPerRun(1000, func() {
		if !op.containsKey(probe) {
			t.Fatal("known key was not found")
		}
	}))
}

func BenchmarkOperatorStrInBinaryProbe(b *testing.B) {
	key := "membership key longer than the compiler's short-string buffer"
	op := &opOperatorStrIn{typ: types.T_varchar.ToType(), mp: map[string]bool{key: true}}
	probe := []byte(key)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !op.containsKey(probe) {
			b.Fatal("known key was not found")
		}
	}
}

func TestOperatorInNullableListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkFunction(t, proc, newOpOperatorStrIn().operatorIn,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false}, []bool{false, true, true}),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"keep", "key", ""}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"keep", ""}, []bool{false, true}),
	)
}

func TestOperatorNotInNullableListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkFunction(t, proc, newOpOperatorStrIn().operatorNotIn,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false}, []bool{false, true, true}),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"keep", "key", ""}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"keep", ""}, []bool{false, true}),
	)
}

func TestOperatorCharInUsesPadSpaceKeys(t *testing.T) {
	proc := testutil.NewProcess(t)
	charType := types.New(types.T_char, 8, 0)

	for _, test := range []struct {
		name string
		fn   executeLogicOfOverload
		want []bool
	}{
		{name: "in", fn: newOpOperatorStrIn().operatorIn, want: []bool{true, false}},
		{name: "not in", fn: newOpOperatorStrIn().operatorNotIn, want: []bool{false, true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			checkFunction(t, proc, test.fn,
				NewFunctionTestResult(types.T_bool.ToType(), false, test.want, nil),
				NewFunctionTestInput(charType, []string{"MO      ", "NO      "}, nil),
				NewFunctionTestInput(charType, []string{"MO"}, nil),
			)
		})
	}
}

func TestOperatorUnicodeInUsesCollationKeys(t *testing.T) {
	proc := testutil.NewProcess(t)
	unicodeType := types.NewWithCharset(types.T_varchar, 64, 0, types.CharsetUTF8MB4UnicodeCI)

	for _, test := range []struct {
		name string
		fn   executeLogicOfOverload
		want []bool
	}{
		{name: "in", fn: newOpOperatorStrIn().operatorIn, want: []bool{true, true, false}},
		{name: "not in", fn: newOpOperatorStrIn().operatorNotIn, want: []bool{false, false, true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			checkFunction(t, proc, test.fn,
				NewFunctionTestResult(types.T_bool.ToType(), false, test.want, nil),
				NewFunctionTestInput(unicodeType, []string{"A", "ß", "b"}, nil),
				NewFunctionTestInput(unicodeType, []string{"a", "ss"}, nil),
			)
		})
	}
}

func TestOperatorUnicodeInUsesLeftComparisonDomain(t *testing.T) {
	proc := testutil.NewProcess(t)
	leftType := types.NewWithCharset(types.T_varchar, 64, 0, types.CharsetUTF8MB4UnicodeCI)
	// Prepared/literal list vectors can carry the transport charset even when
	// the left column owns a native Unicode collation.
	listType := types.T_varchar.ToType()
	checkFunction(t, proc, newOpOperatorStrIn().operatorIn,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true, false}, nil),
		NewFunctionTestInput(leftType, []string{"A", "ß", "b"}, nil),
		NewFunctionTestInput(listType, []string{"a", "ss"}, nil),
	)
}

func TestOperatorCharBetweenUsesPadSpaceOrdering(t *testing.T) {
	proc := testutil.NewProcess(t)
	charType := types.New(types.T_char, 8, 0)
	checkFunction(t, proc, betweenImpl,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false}, nil),
		NewFunctionTestInput(charType, []string{"MO      ", "NZ      "}, nil),
		NewFunctionTestInput(charType, []string{"MO", "MO"}, nil),
		NewFunctionTestInput(charType, []string{"MO", "MZ"}, nil),
	)
}

func TestOperatorIntegerInConstListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkFunction(t, proc, newOpOperatorIntegerIn[int32]().operatorIn,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_int32.ToType(), []int32{1, 2, 0}, []bool{false, false, true}),
		NewFunctionTestConstInput(types.T_int32.ToType(), []int32{1}, nil),
	)
}

func TestOperatorIntegerInConstNullListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkFunction(t, proc, newOpOperatorIntegerIn[int32]().operatorIn,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false}, []bool{true, true}),
		NewFunctionTestInput(types.T_int32.ToType(), []int32{1, 2}, nil),
		NewFunctionTestConstInput(types.T_int32.ToType(), []int32{0}, []bool{true}),
	)
}

func TestOperatorBitInAndNotInUseUnsignedThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)
	bitType := types.New(types.T_bit, 64, 0)
	highBit := uint64(1) << 63
	maxBit := ^uint64(0)
	left := []uint64{0, 1, highBit, maxBit, 42, 0}
	leftNulls := []bool{false, false, false, false, false, true}

	for _, test := range []struct {
		name      string
		right     []uint64
		rightNull []bool
		inValues  []bool
		inNulls   []bool
		notValues []bool
		notNulls  []bool
	}{
		{
			name:      "non-null list",
			right:     []uint64{1, highBit, maxBit, maxBit},
			inValues:  []bool{false, true, true, true, false, false},
			inNulls:   []bool{false, false, false, false, false, true},
			notValues: []bool{true, false, false, false, true, false},
			notNulls:  []bool{false, false, false, false, false, true},
		},
		{
			name:      "nullable list",
			right:     []uint64{1, highBit, maxBit, 0},
			rightNull: []bool{false, false, false, true},
			inValues:  []bool{false, true, true, true, false, false},
			inNulls:   []bool{true, false, false, false, true, true},
			notValues: []bool{false, false, false, false, false, false},
			notNulls:  []bool{true, false, false, false, true, true},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			inputs := []FunctionTestInput{
				NewFunctionTestInput(bitType, left, leftNulls),
				NewFunctionTestInput(bitType, test.right, test.rightNull),
			}
			inCase := NewFunctionTestCase(
				proc,
				inputs,
				NewFunctionTestResult(types.T_bool.ToType(), false, test.inValues, test.inNulls),
				newOpOperatorFixedIn[uint64]().operatorIn,
			)
			defer inCase.Free()
			ok, errInfo := inCase.Run()
			require.True(t, ok, errInfo)

			for _, registered := range []struct {
				name   string
				values []bool
				nulls  []bool
			}{
				{name: InFunctionName, values: test.inValues, nulls: test.inNulls},
				{name: "not_in", values: test.notValues, nulls: test.notNulls},
			} {
				func() {
					resolved := mustResolveFunction(t, proc.Ctx,
						registered.name,
						[]types.Type{bitType, bitType})
					_, shouldCast := resolved.ShouldDoImplicitTypeCast()
					require.False(t, shouldCast, registered.name)

					out, err := RunFunctionDirectly(
						proc,
						resolved.GetEncodedOverloadID(),
						inCase.parameters,
						len(left),
					)
					require.NoError(t, err, registered.name)
					require.NotNil(t, out, registered.name)
					defer out.Free(proc.Mp())
					require.Equal(t, registered.values, vector.MustFixedColWithTypeCheck[bool](out), registered.name)
					for row, wantNull := range registered.nulls {
						require.Equal(t, wantNull, out.GetNulls().Contains(uint64(row)), registered.name)
					}
				}()
			}

			notInCase := NewFunctionTestCase(
				proc,
				inputs,
				NewFunctionTestResult(types.T_bool.ToType(), false, test.notValues, test.notNulls),
				newOpOperatorFixedIn[uint64]().operatorNotIn,
			)
			ok, errInfo = notInCase.RunAndFree()
			require.True(t, ok, errInfo)
		})
	}

	checkFunction(t, proc, newOpOperatorFixedIn[uint64]().operatorIn,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false}, []bool{true, true, true}),
		NewFunctionTestInput(bitType, []uint64{0, 1, maxBit}, nil),
		NewFunctionTestConstInput(bitType, []uint64{0}, []bool{true}),
	)
}

func TestOperatorEnumInUsesOrdinalEquality(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkFunction(t, proc, newOpOperatorFixedIn[types.Enum]().operatorIn,
		NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, true, false}, []bool{false, false, false, true}),
		NewFunctionTestInput(types.T_enum.ToType(), []types.Enum{1, 2, 3, 0}, []bool{false, false, false, true}),
		NewFunctionTestInput(types.T_enum.ToType(), []types.Enum{1, 3}, nil),
	)
}

func TestDecimalMembershipBatches(t *testing.T) {
	checkDecimalMembership(t, types.T_decimal64, types.Decimal64(1), types.Decimal64(1<<63|1))
	checkDecimalMembership(t, types.T_decimal128, types.Decimal128{B0_63: 1}, types.Decimal128{B0_63: 1, B64_127: 1})
	checkDecimalMembership(t, types.T_decimal256, types.Decimal256{B0_63: 1}, types.Decimal256{B0_63: 1, B192_255: 1})
}

func checkDecimalMembership[T types.Decimal](t *testing.T, oid types.T, hit, miss T) {
	t.Helper()
	proc := testutil.NewProcess(t)
	typ := oid.ToType()
	var zero T
	members := []T{hit, hit, zero}
	probes := []T{hit, miss, zero, miss}
	for _, name := range []string{"in", "not_in"} {
		t.Run(oid.String()+"/"+name, func(t *testing.T) {
			resolved := mustResolveFunction(t, proc.Ctx, name, []types.Type{typ, typ})
			ov, err := GetFunctionById(proc.Ctx, resolved.GetEncodedOverloadID())
			require.NoError(t, err)
			eval := ov.testEval(t)
			present := name == "in"
			checkFunction(t, proc, eval,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{present, !present, present, !present}, nil),
				NewFunctionTestInput(typ, probes, nil), NewFunctionTestInput(typ, members, nil))

			// A subsequent batch reuses the set after the first list vector was
			// released. A shortened probe can have NULL bits beyond its last row.
			input := vector.NewVec(typ, proc.Mp())
			defer input.Free(proc.Mp())
			for i, v := range probes {
				require.NoError(t, vector.AppendFixed(input, v, i >= 2, proc.Mp()))
			}
			out := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
			defer out.Free()
			for _, rows := range []int{3, 2, 1, 0} {
				input.SetLength(rows)
				require.NoError(t, out.PreExtendAndReset(rows))
				require.NoError(t, eval([]*vector.Vector{input, nil}, out, proc, rows))
				result := out.GetResultVector()
				require.Equal(t, max(0, rows-2), result.GetNulls().Count())
				for j := 0; j < rows; j++ {
					if j == 2 {
						require.True(t, result.IsNull(2))
						continue
					}
					require.Equal(t, (j == 0) == present, vector.GetFixedAtWithTypeCheck[bool](result, j))
				}
			}
		})
	}
}

func TestOperatorFixedNotInNullableListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkFunction(t, proc, newOpOperatorFixedIn[int32]().operatorNotIn,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false}, []bool{false, true, true}),
		NewFunctionTestInput(types.T_int32.ToType(), []int32{1, 2, 0}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_int32.ToType(), []int32{1, 0}, []bool{false, true}),
	)
}

func TestOperatorStrInConstListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkFunction(t, proc, newOpOperatorStrIn().operatorIn,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"keep", "key", ""}, []bool{false, false, true}),
		NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"keep"}, nil),
	)
}

func TestOperatorStrInConstNullListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkFunction(t, proc, newOpOperatorStrIn().operatorIn,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false}, []bool{true, true}),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"keep", "key"}, nil),
		NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
	)
}
