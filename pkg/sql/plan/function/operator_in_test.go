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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestOperatorVectorInSignedZero(t *testing.T) {
	proc := testutil.NewProcess(t)
	negZero := math.Copysign(0, -1)
	for _, tc := range []struct {
		oid                       types.T
		positive, negative, other []byte
	}{
		{
			types.T_array_float32,
			types.ArrayToBytes([]float32{1, 0}),
			types.ArrayToBytes([]float32{1, float32(negZero)}),
			types.ArrayToBytes([]float32{1, 2}),
		},
		{
			types.T_array_float64,
			types.ArrayToBytes([]float64{0, 1}),
			types.ArrayToBytes([]float64{negZero, 1}),
			types.ArrayToBytes([]float64{2, 1}),
		},
	} {
		t.Run(tc.oid.String(), func(t *testing.T) {
			typ := types.New(tc.oid, 2, 0)
			tuple := vector.NewVec(typ, proc.Mp())
			defer tuple.Free(proc.Mp())
			require.NoError(t, vector.AppendBytes(tuple, tc.negative, false, proc.Mp()))
			op := newOpOperatorStrIn()
			op.init(nil, tuple)
			require.True(t, op.containsKey(tc.positive))
			require.False(t, op.containsKey(tc.other))
			require.True(t, op.containsKey(tc.negative))
			require.Equal(t, tc.negative, tuple.GetBytesAt(0))
			require.NotEqual(t, tc.positive, tc.negative)
		})
	}
}

func TestOperatorVectorInShortAndHashed(t *testing.T) {
	proc := testutil.NewProcess(t)
	typ := types.New(types.T_array_float32, 2, 0)
	negative := types.ArrayToBytes([]float32{1, math.Float32frombits(1 << 31)})
	positive := types.ArrayToBytes([]float32{1, 0})
	nan := types.ArrayToBytes([]float32{1, float32(math.NaN())})
	other := types.ArrayToBytes([]float32{2, 1})
	op := newOpOperatorStrIn()
	for _, tc := range []struct {
		values                         [][]byte
		matchZero, matchOther, hasNull bool
	}{
		{[][]byte{nan, negative}, true, false, false},
		{[][]byte{other, negative, nan, nil}, true, true, true},
		{[][]byte{other, nil}, false, true, true},
	} {
		list := vector.NewVec(typ, proc.Mp())
		defer list.Free(proc.Mp())
		for _, v := range tc.values {
			require.NoError(t, vector.AppendBytes(list, v, v == nil, proc.Mp()))
		}
		op.init(nil, list)
		// The probe must be independent of both list storage and earlier bindings.
		for i, v := range tc.values {
			if v != nil {
				clear(list.GetBytesAt(i))
			}
		}
		require.Equal(t, tc.hasNull, op.hasNull)
		require.Equal(t, tc.matchZero, op.containsKey(positive))
		require.Equal(t, tc.matchZero, op.containsKey(negative))
		require.Equal(t, tc.matchOther, op.containsKey(other))
		require.False(t, op.containsKey(nan))
		require.False(t, op.containsKey(other[:3]))
	}
}

func TestOperatorVectorInNaN(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		oid        types.T
		nan, other []byte
	}{
		{
			types.T_array_float32,
			types.ArrayToBytes([]float32{1, math.Float32frombits(0x7fc00001)}),
			types.ArrayToBytes([]float32{1, math.Float32frombits(0x7fc00002)}),
		},
		{
			types.T_array_float64,
			types.ArrayToBytes([]float64{1, math.NaN()}),
			types.ArrayToBytes([]float64{1, math.Float64frombits(0x7ff8000000000002)}),
		},
		{
			types.T_array_float16,
			types.ArrayToBytes([]types.Float16{0, 0x7e01}),
			types.ArrayToBytes([]types.Float16{0, 0x7e02}),
		},
		{
			types.T_array_bf16,
			types.ArrayToBytes([]types.BF16{0, 0x7fc1}),
			types.ArrayToBytes([]types.BF16{0, 0x7fc2}),
		},
	} {
		t.Run(tc.oid.String(), func(t *testing.T) {
			typ := types.New(tc.oid, 2, 0)
			tuple, err := vector.NewConstBytes(typ, tc.nan, 1, proc.Mp())
			require.NoError(t, err)
			defer tuple.Free(proc.Mp())
			op := newOpOperatorStrIn()
			op.init(nil, tuple)
			require.False(t, op.hasNull)
			require.False(t, op.containsKey(tc.nan))
			require.False(t, op.containsKey(tc.other))

			list := vector.NewVec(typ, proc.Mp())
			defer list.Free(proc.Mp())
			require.NoError(t, vector.AppendBytes(list, tc.nan, false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(list, nil, true, proc.Mp()))
			op.init(nil, list)
			require.True(t, op.hasNull)
			require.False(t, op.containsKey(tc.nan))
			require.False(t, op.containsKey(tc.other))
		})
	}
}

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
	insert, contains := bindInKeys(types.T_varchar.ToType(), types.T_varchar, 1)
	insert([]byte(key))
	probe := []byte(key)
	require.Zero(t, testing.AllocsPerRun(1000, func() {
		if !contains(probe) {
			t.Fatal("known key was not found")
		}
	}))
}

func BenchmarkOperatorStrInBinaryProbe(b *testing.B) {
	key := "membership key longer than the compiler's short-string buffer"
	insert, contains := bindInKeys(types.T_varchar.ToType(), types.T_varchar, 1)
	insert([]byte(key))
	probe := []byte(key)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !contains(probe) {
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
