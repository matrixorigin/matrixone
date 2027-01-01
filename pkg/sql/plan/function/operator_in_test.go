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
	"math/rand"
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

// A short list must answer as the map does, for every probe the two paths can
// see and after the list vector is gone.
func TestShortStringMembership(t *testing.T) {
	varchar, char := types.T_varchar.ToType(), types.New(types.T_char, 64, 0)
	text, binary := types.T_text.ToType(), types.T_varbinary.ToType()
	vecf32 := types.New(types.T_array_float32, 1, 0)
	unicode := types.NewWithCharset(types.T_varchar, 64, 0, types.CharsetUTF8MB4UnicodeCI)
	long := []string{"12345678", "ab      ", "ab                 ", "ab" + fmt.Sprintf("%40s", ""), fmt.Sprintf("%40s", "ab"), "1234567" + fmt.Sprintf("%30s", "")}
	short := []string{"", "a", "ab", "abc", "ab\x00", "\x00", "\x00\x00", "1234567", "123456", " ", " ab", "ab ", "é", "\xff\xff\xff\xff\xff\xff\xff", "A"}
	probes := append(append([]string{}, long...), short...)
	for _, c := range []struct {
		name        string
		probe, list types.Type
		members     []string
		nullMember  bool
		fast        bool
	}{
		{"varchar", varchar, varchar, short[:8], false, true},
		{"varchar rest", varchar, varchar, short[7:], false, true},
		{"empty string", varchar, varchar, []string{""}, false, true},
		{"text", text, text, []string{"ab", "1234567", "ab"}, false, true},
		{"varbinary", binary, binary, []string{"\x00", "ab\x00"}, false, true},
		{"char", char, char, []string{"ab", "", "1234567"}, false, true},
		{"char probe", char, varchar, []string{"ab   ", " ab", "1234567 "}, false, true},
		{"char list", varchar, char, []string{"ab", " ", "\x00"}, false, true},
		{"long member", varchar, varchar, []string{"ab", "12345678"}, false, false},
		{"nine members", varchar, varchar, short[:9], false, false},
		{"null member", varchar, varchar, []string{"ab", "abc"}, true, false},
		{"vector", vecf32, vecf32, []string{"ab\x00\x00", "abc\x00"}, false, false},
		{"unicode probe", unicode, varchar, []string{"a", "ab"}, false, false},
		{"unicode list", varchar, unicode, []string{"a", "ab"}, false, false},
	} {
		for _, negate := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/%t", c.name, negate), func(t *testing.T) {
				proc := testutil.NewProcess(t)
				list, probe := vector.NewVec(c.list, proc.Mp()), vector.NewVec(c.probe, proc.Mp())
				defer list.Free(proc.Mp())
				defer probe.Free(proc.Mp())
				for _, v := range c.members {
					require.NoError(t, vector.AppendBytes(list, []byte(v), false, proc.Mp()))
				}
				if c.nullMember {
					require.NoError(t, vector.AppendBytes(list, nil, true, proc.Mp()))
				}
				const rows = 200
				for i := range rows {
					require.NoError(t, vector.AppendBytes(probe, []byte(probes[i%len(probes)]), false, proc.Mp()))
				}
				values, _ := vector.MustVarlenaRawData(probe)
				for i := 5; i < rows; i += 9 {
					// The descriptor of a NULL row may point anywhere.
					probe.GetNulls().Add(uint64(i))
					values[i].SetOffsetLen(1<<30, 1<<20)
				}
				op, byMap := newOpOperatorStrIn(), newOpOperatorStrIn()
				op.init(probe, list)
				byMap.init(probe, list)
				byMap.short = false
				for i := range list.Length() {
					// The operators own their keys.
					clear(list.GetBytesAt(i))
				}
				got := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
				defer got.Free()
				want := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
				defer want.Free()
				for _, n := range []int{rows, 100, 64, 63, 1, 0, 128} {
					// NULL bits past a shortened length stay in the probe.
					probe.SetLength(n)
					require.NoError(t, got.PreExtendAndReset(n))
					require.NoError(t, want.PreExtendAndReset(n))
					args := []*vector.Vector{probe, nil}
					eval, reference := op.operatorIn, byMap.operatorIn
					if negate {
						eval, reference = op.operatorNotIn, byMap.operatorNotIn
					}
					require.NoError(t, eval(args, got, proc, n))
					require.NoError(t, reference(args, want, proc, n))
					require.Equal(t, want.GetResultVector().GetNulls().Count(), got.GetResultVector().GetNulls().Count())
					for i := range n {
						require.Equal(t, want.GetResultVector().IsNull(uint64(i)), got.GetResultVector().IsNull(uint64(i)))
						if !want.GetResultVector().IsNull(uint64(i)) {
							require.Equal(t, vector.GetFixedAtWithTypeCheck[bool](want.GetResultVector(), i),
								vector.GetFixedAtWithTypeCheck[bool](got.GetResultVector(), i), "rows %d row %d %q", n, i, probes[i%len(probes)])
						}
					}
				}
				require.Equal(t, c.fast, op.set != nil)
			})
		}
	}
}

// Constant and dictionary probes, small batches and a long list of few
// distinct values stay on the map.
func TestShortStringMembershipKeepsMap(t *testing.T) {
	proc := testutil.NewProcess(t)
	typ := types.T_varchar.ToType()
	list := vector.NewVec(typ, proc.Mp())
	defer list.Free(proc.Mp())
	for i := range 1000 {
		require.NoError(t, vector.AppendBytes(list, []byte{'a' + byte(i%2)}, false, proc.Mp()))
	}
	op := newOpOperatorStrIn()
	op.init(nil, list)
	require.False(t, op.short)
	list.SetLength(8)
	op.init(nil, list)
	require.True(t, op.short)

	constant, err := vector.NewConstBytes(typ, []byte("a"), 100, proc.Mp())
	require.NoError(t, err)
	defer constant.Free(proc.Mp())
	require.False(t, op.useShortSet(constant))
	flat, dict := vector.NewVec(typ, proc.Mp()), vector.NewVec(typ, proc.Mp())
	defer flat.Free(proc.Mp())
	defer dict.Free(proc.Mp())
	for i := range 1000 {
		require.NoError(t, vector.AppendBytes(flat, []byte{'a' + byte(i%4)}, false, proc.Mp()))
	}
	encoded, err := vector.EncodeDict(dict, flat, proc.Mp())
	require.NoError(t, err)
	require.True(t, encoded)
	require.False(t, op.useShortSet(dict))
	out := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer out.Free()
	for _, rows := range []int{minShortStringRows - 1, minShortStringRows} {
		require.Nil(t, op.set)
		require.NoError(t, out.PreExtendAndReset(rows))
		require.NoError(t, op.operatorIn([]*vector.Vector{flat, nil}, out, proc, rows))
	}
	require.NotNil(t, op.set)
}

// Every list of short members should find its multiplier, whatever its keys
// have in common.
func TestShortStringSetFindsSlots(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	for i := range 20000 {
		members := make(map[string]bool)
		size := 1 + i%maxShortStringLen
		for len(members) < maxShortStringIn {
			member := make([]byte, size)
			for j := range member {
				member[j] = 'x'
			}
			// Members differ in one or two bytes only.
			member[rnd.Intn(size)] = byte(rnd.Intn(256))
			member[rnd.Intn(size)] = byte('0' + rnd.Intn(10))
			members[string(member)] = true
		}
		set := newShortStringSet(members)
		require.NotNil(t, set, "%q", members)
	}
}

func TestOperatorStrInBinaryProbeAllocations(t *testing.T) {
	key := "membership key longer than the compiler's short-string buffer"
	insert, contains, _ := bindInKeys(types.T_varchar.ToType(), false, 1)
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
	insert, contains, _ := bindInKeys(types.T_varchar.ToType(), false, 1)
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
