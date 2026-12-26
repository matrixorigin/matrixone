// Copyright 2021 Matrix Origin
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

package fill

import (
	"bytes"
	"errors"
	"math/big"
	"math/rand"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/internal/testbatch"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// add unit tests for cases
type fillTestCase struct {
	arg  *Fill
	proc *process.Process
}

func makeTestCases(t *testing.T) []fillTestCase {
	cases := make([]fillTestCase, 0, 5)
	for _, mode := range []plan.Node_FillType{
		plan.Node_VALUE, plan.Node_PREV, plan.Node_NONE, plan.Node_NEXT, plan.Node_LINEAR,
	} {
		cases = append(cases, fillTestCase{
			proc: testutil.NewProcess(t),
			arg: &Fill{
				FillType: mode,
				FillVal: []*plan.Expr{{
					Expr: &plan.Expr_Lit{Lit: &plan.Literal{
						Value: &plan.Literal_I64Val{I64Val: 1},
					}},
					Typ: plan.Type{Id: int32(types.T_int64)},
				}},
			},
		})
	}
	return cases
}

func TestString(t *testing.T) {
	var buf bytes.Buffer
	arg := &Fill{}
	arg.String(&buf)
	require.Equal(t, "fill: fill", buf.String())
}

func TestPrepare(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		t.Cleanup(func() {
			tc.arg.Free(tc.proc, false, nil)
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
	}
}

func TestFill(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		t.Cleanup(func() {
			tc.arg.Free(tc.proc, false, nil)
			require.Zero(t, tc.proc.Mp().CurrNB())
			require.Zero(t, tc.proc.Mp().OnHeapCurrNB())
		})
		tc.arg.ctr.bats = make([]*batch.Batch, 10)
		for range 2 {
			func() {
				child := resetChildren(tc.arg, tc.proc.Mp())
				defer child.Free(tc.proc, false, nil)
				defer tc.arg.Reset(tc.proc, false, nil)
				require.NoError(t, tc.arg.Prepare(tc.proc))
				_, err := vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
			}()
		}
	}
}

func TestProcessLinearDecimal128(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	typ := types.New(types.T_decimal128, 38, 0)
	vec := vector.NewVec(typ, proc.Mp())
	defer vec.Free(proc.Mp())

	left := types.Decimal128FromInt64(100)
	right := types.Decimal128FromInt64(300)
	require.NoError(t, vector.AppendFixed(vec, left, false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(vec, types.Decimal128{}, true, proc.Mp()))
	require.NoError(t, vector.AppendFixed(vec, right, false, proc.Mp()))

	bat := batch.NewWithSize(1)
	bat.SetVector(0, vec)
	bat.SetRowCount(3)

	arg := &Fill{ColLen: 1, FillType: plan.Node_LINEAR}
	ctr := &arg.ctr
	ctr.bats = []*batch.Batch{bat}
	ctr.linRun = make([][]fillCoord, 1)
	ctr.linPre = []fillCoord{{seq: -1, row: -1}}

	require.NoError(t, ctr.consumeLinear(arg, bat, 0, proc))
	require.False(t, vec.IsNull(1))
	require.Equal(t, types.Decimal128FromInt64(200), vector.GetFixedAtNoTypeCheck[types.Decimal128](vec, 1))
}

func TestLinearExactValueUsesEveryPositionAndAvoidsEndpointOverflow(t *testing.T) {
	tests := []struct {
		name        string
		left, right types.Decimal128
		step, total uint64
		want        types.Decimal128
	}{
		{
			name: "increasing first third", left: types.Decimal128FromInt64(100),
			right: types.Decimal128FromInt64(130), step: 1, total: 3,
			want: types.Decimal128FromInt64(110),
		},
		{
			name: "decreasing first third", left: types.Decimal128FromInt64(130),
			right: types.Decimal128FromInt64(100), step: 1, total: 3,
			want: types.Decimal128FromInt64(120),
		},
		{
			name: "negative half rounds away from zero", left: types.Decimal128FromInt64(-3),
			right: types.Decimal128FromInt64(2), step: 1, total: 2,
			want: types.Decimal128FromInt64(-1),
		},
		{
			name: "opposite decimal128 limits", left: types.Decimal128{B64_127: uint64(1) << 63},
			right: types.Decimal128{B0_63: ^uint64(0), B64_127: ^uint64(0) >> 1},
			step:  1, total: 2, want: types.Decimal128FromInt64(-1),
		},
		{
			name: "equal decimal128 maxima", left: types.Decimal128{B0_63: ^uint64(0), B64_127: ^uint64(0) >> 1},
			right: types.Decimal128{B0_63: ^uint64(0), B64_127: ^uint64(0) >> 1},
			step:  1, total: 3,
			want: types.Decimal128{B0_63: ^uint64(0), B64_127: ^uint64(0) >> 1},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := linearExactValue(test.left, test.right, test.step, test.total)
			require.NoError(t, err)
			require.Equal(t, test.want, got)
		})
	}
}

func TestLinearExactValue256UsesLogicalDecimalRange(t *testing.T) {
	maximum, err := types.ParseDecimal256(strings.Repeat("9", 65), 65, 0)
	require.NoError(t, err)

	got, err := linearExactValue256(maximum, maximum, 500_000, 1_000_001)
	require.NoError(t, err)
	require.Equal(t, maximum, got)
	// The final convex value is representable even when either weighted term
	// needs more than 256 bits. A long non-GAPFILL input can reach this state.
	total := ^uint64(0)
	got, err = linearExactValue256(maximum, maximum, total/2, total)
	require.NoError(t, err)
	require.Equal(t, maximum, got)

	got, err = linearExactValue256(
		types.Decimal256FromInt64(-3), types.Decimal256FromInt64(2), 1, 2)
	require.NoError(t, err)
	require.Equal(t, types.Decimal256FromInt64(-1), got)

	_, err = linearExactValue256(types.Decimal256{}, types.Decimal256{}, 0, 2)
	require.ErrorContains(t, err, "invalid exact linear interpolation position")
}

func TestLinearExactValue256MatchesBigIntegerOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(27061))
	for i := 0; i < 1_000; i++ {
		left := randomSignedDecimal256(rng)
		right := randomSignedDecimal256(rng)
		total := rng.Uint64()
		if total < 2 {
			total = 2
		}
		step := rng.Uint64()%(total-1) + 1

		got, err := linearExactValue256(left, right, step, total)
		require.NoError(t, err)

		leftWeight := new(big.Int).SetUint64(total - step)
		rightWeight := new(big.Int).SetUint64(step)
		numerator := new(big.Int).Mul(decimal256BigIntForTest(left), leftWeight)
		numerator.Add(numerator,
			new(big.Int).Mul(decimal256BigIntForTest(right), rightWeight))
		want := divideBigIntHalfAwayForTest(numerator, total)
		require.Zero(t, decimal256BigIntForTest(got).Cmp(want),
			"case %d: step=%d total=%d", i, step, total)
	}
}

func randomSignedDecimal256(rng *rand.Rand) types.Decimal256 {
	value := types.Decimal256{
		B0_63: rng.Uint64(), B64_127: rng.Uint64(),
		B128_191: rng.Uint64(), B192_255: rng.Uint64() & (^uint64(0) >> 1),
	}
	if rng.Intn(2) != 0 {
		value = value.Minus()
	}
	return value
}

func decimal256BigIntForTest(value types.Decimal256) *big.Int {
	negative := value.Sign()
	if negative {
		value = value.Minus()
	}
	result := new(big.Int).SetUint64(value.B192_255)
	for _, limb := range [...]uint64{value.B128_191, value.B64_127, value.B0_63} {
		result.Lsh(result, 64)
		result.Or(result, new(big.Int).SetUint64(limb))
	}
	if negative {
		result.Neg(result)
	}
	return result
}

func divideBigIntHalfAwayForTest(numerator *big.Int, denominator uint64) *big.Int {
	negative := numerator.Sign() < 0
	magnitude := new(big.Int).Abs(new(big.Int).Set(numerator))
	den := new(big.Int).SetUint64(denominator)
	quotient, remainder := new(big.Int), new(big.Int)
	quotient.QuoRem(magnitude, den, remainder)
	if remainder.Lsh(remainder, 1).Cmp(den) >= 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	if negative {
		quotient.Neg(quotient)
	}
	return quotient
}

func TestSetLinearInterpolatedValueNumericRepresentations(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	t.Run("int64", func(t *testing.T) {
		left := testutil.MakeInt64Vector([]int64{-30}, nil, proc.Mp())
		right := testutil.MakeInt64Vector([]int64{30}, nil, proc.Mp())
		dst := testutil.MakeInt64Vector([]int64{0}, []uint64{0}, proc.Mp())
		defer left.Free(proc.Mp())
		defer right.Free(proc.Mp())
		defer dst.Free(proc.Mp())

		require.NoError(t, setLinearInterpolatedValue(dst, 0, left, 0, right, 0, 1, 3))
		require.False(t, dst.IsNull(0))
		require.Equal(t, int64(-10), vector.GetFixedAtNoTypeCheck[int64](dst, 0))
	})

	t.Run("float64 opposite limits", func(t *testing.T) {
		left := vector.NewVec(types.T_float64.ToType(), proc.Mp())
		right := vector.NewVec(types.T_float64.ToType(), proc.Mp())
		dst := vector.NewVec(types.T_float64.ToType(), proc.Mp())
		defer left.Free(proc.Mp())
		defer right.Free(proc.Mp())
		defer dst.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(left, -1.7e308, false, proc.Mp()))
		require.NoError(t, vector.AppendFixed(right, 1.7e308, false, proc.Mp()))
		require.NoError(t, vector.AppendFixed(dst, float64(0), true, proc.Mp()))

		require.NoError(t, setLinearInterpolatedValue(dst, 0, left, 0, right, 0, 1, 2))
		require.False(t, dst.IsNull(0))
		require.Zero(t, vector.GetFixedAtNoTypeCheck[float64](dst, 0))
	})

	t.Run("decimal256", func(t *testing.T) {
		typ := types.New(types.T_decimal256, 65, 0)
		left := vector.NewVec(typ, proc.Mp())
		right := vector.NewVec(typ, proc.Mp())
		dst := vector.NewVec(typ, proc.Mp())
		defer left.Free(proc.Mp())
		defer right.Free(proc.Mp())
		defer dst.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(left, types.Decimal256FromInt64(100), false, proc.Mp()))
		require.NoError(t, vector.AppendFixed(right, types.Decimal256FromInt64(130), false, proc.Mp()))
		require.NoError(t, vector.AppendFixed(dst, types.Decimal256{}, true, proc.Mp()))

		require.NoError(t, setLinearInterpolatedValue(dst, 0, left, 0, right, 0, 1, 3))
		require.False(t, dst.IsNull(0))
		require.Equal(t, types.Decimal256FromInt64(110),
			vector.GetFixedAtNoTypeCheck[types.Decimal256](dst, 0))
	})
}

func TestSetLinearInterpolatedValueNumericTypeClosure(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	assertLinearFixedValue(t, proc, types.T_bit.ToType(), uint64(0), uint64(30), uint64(10))
	assertLinearFixedValue(t, proc, types.T_int8.ToType(), int8(-30), int8(30), int8(-10))
	assertLinearFixedValue(t, proc, types.T_int16.ToType(), int16(-30), int16(30), int16(-10))
	assertLinearFixedValue(t, proc, types.T_int32.ToType(), int32(-30), int32(30), int32(-10))
	assertLinearFixedValue(t, proc, types.T_int64.ToType(), int64(-30), int64(30), int64(-10))
	assertLinearFixedValue(t, proc, types.T_uint8.ToType(), uint8(0), uint8(30), uint8(10))
	assertLinearFixedValue(t, proc, types.T_uint16.ToType(), uint16(0), uint16(30), uint16(10))
	assertLinearFixedValue(t, proc, types.T_uint32.ToType(), uint32(0), uint32(30), uint32(10))
	assertLinearFixedValue(t, proc, types.T_uint64.ToType(), uint64(0), uint64(30), uint64(10))
	assertLinearFixedValue(t, proc, types.T_float32.ToType(), float32(0), float32(30), float32(10))
	assertLinearFixedValue(t, proc, types.T_float64.ToType(), float64(0), float64(30), float64(10))
	assertLinearFixedValue(t, proc, types.New(types.T_decimal64, 18, 0),
		types.Decimal64(30).Minus(), types.Decimal64(30), types.Decimal64(10).Minus())
	assertLinearFixedValue(t, proc, types.New(types.T_decimal128, 38, 0),
		types.Decimal128FromInt64(-30), types.Decimal128FromInt64(30), types.Decimal128FromInt64(-10))
	assertLinearFixedValue(t, proc, types.New(types.T_decimal256, 65, 0),
		types.Decimal256FromInt64(-30), types.Decimal256FromInt64(30), types.Decimal256FromInt64(-10))
}

func assertLinearFixedValue[T types.FixedSizeT](
	t *testing.T,
	proc *process.Process,
	typ types.Type,
	leftValue, rightValue, expected T,
) {
	t.Helper()
	left := vector.NewVec(typ, proc.Mp())
	right := vector.NewVec(typ, proc.Mp())
	dst := vector.NewVec(typ, proc.Mp())
	defer left.Free(proc.Mp())
	defer right.Free(proc.Mp())
	defer dst.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(left, leftValue, false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(right, rightValue, false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(dst, expected, true, proc.Mp()))

	require.NoError(t, setLinearInterpolatedValue(dst, 0, left, 0, right, 0, 1, 3))
	require.False(t, dst.IsNull(0))
	require.Equal(t, expected, vector.GetFixedAtNoTypeCheck[T](dst, 0))
}

func TestSetLinearInterpolatedValueRejectsInvalidState(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	left := testutil.MakeInt64Vector([]int64{0}, nil, proc.Mp())
	right := testutil.MakeInt64Vector([]int64{30}, nil, proc.Mp())
	dst := testutil.MakeInt64Vector([]int64{0}, []uint64{0}, proc.Mp())
	defer left.Free(proc.Mp())
	defer right.Free(proc.Mp())
	defer dst.Free(proc.Mp())

	require.ErrorContains(t,
		setLinearInterpolatedValue(dst, 0, left, 0, right, 0, 0, 3),
		"invalid linear interpolation position")
	require.ErrorContains(t,
		setLinearInterpolatedValue(dst, 0, left, 0, right, 0, 3, 3),
		"invalid linear interpolation position")

	right32 := testutil.MakeInt32Vector([]int32{30}, nil, proc.Mp())
	defer right32.Free(proc.Mp())
	require.ErrorContains(t,
		setLinearInterpolatedValue(dst, 0, left, 0, right32, 0, 1, 3),
		"linear interpolation type mismatch")

	boolType := types.T_bool.ToType()
	boolLeft := vector.NewVec(boolType, proc.Mp())
	boolRight := vector.NewVec(boolType, proc.Mp())
	boolDst := vector.NewVec(boolType, proc.Mp())
	defer boolLeft.Free(proc.Mp())
	defer boolRight.Free(proc.Mp())
	defer boolDst.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(boolLeft, false, false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(boolRight, true, false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(boolDst, false, true, proc.Mp()))
	require.ErrorContains(t,
		setLinearInterpolatedValue(boolDst, 0, boolLeft, 0, boolRight, 0, 1, 3),
		"linear interpolation does not support result type")
}

func BenchmarkSetLinearInterpolatedValueInt64(b *testing.B) {
	proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
	defer proc.Free()
	left := testutil.MakeInt64Vector([]int64{-1_000_000}, nil, proc.Mp())
	right := testutil.MakeInt64Vector([]int64{1_000_000}, nil, proc.Mp())
	dst := testutil.MakeInt64Vector([]int64{0}, nil, proc.Mp())
	defer left.Free(proc.Mp())
	defer right.Free(proc.Mp())
	defer dst.Free(proc.Mp())

	for i := 0; i < b.N; i++ {
		step := uint64(i%999_999 + 1)
		if err := setLinearInterpolatedValue(dst, 0, left, 0, right, 0, step, 1_000_000); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSetLinearInterpolatedValueDecimal256(b *testing.B) {
	proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
	defer proc.Free()
	typ := types.New(types.T_decimal256, 65, 0)
	left := vector.NewVec(typ, proc.Mp())
	right := vector.NewVec(typ, proc.Mp())
	dst := vector.NewVec(typ, proc.Mp())
	defer left.Free(proc.Mp())
	defer right.Free(proc.Mp())
	defer dst.Free(proc.Mp())
	if err := vector.AppendFixed(left, types.Decimal256FromInt64(-1_000_000), false, proc.Mp()); err != nil {
		b.Fatal(err)
	}
	if err := vector.AppendFixed(right, types.Decimal256FromInt64(1_000_000), false, proc.Mp()); err != nil {
		b.Fatal(err)
	}
	if err := vector.AppendFixed(dst, types.Decimal256{}, false, proc.Mp()); err != nil {
		b.Fatal(err)
	}

	for i := 0; i < b.N; i++ {
		step := uint64(i%999_999 + 1)
		if err := setLinearInterpolatedValue(dst, 0, left, 0, right, 0, step, 1_000_000); err != nil {
			b.Fatal(err)
		}
	}
}

func resetChildren(arg *Fill, m *mpool.MPool) *colexec.MockOperator {
	bat1 := testbatch.WithNulls(m, 1)
	bat := testbatch.WithNulls(m, 0, 1)
	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat1, bat, bat})
	arg.Children = nil
	arg.AppendChild(op)
	return op
}

func Test_appendValue(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	// bool
	{
		v1 := vector.NewVec(types.T_bool.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_bool.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, true, false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, true, vector.MustFixedColWithTypeCheck[bool](v1)[0])
	}

	// bit
	{
		v1 := vector.NewVec(types.T_bit.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_bit.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, uint64(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, uint64(1), vector.MustFixedColWithTypeCheck[uint64](v1)[0])
	}

	// int8
	{
		v1 := vector.NewVec(types.T_int8.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_int8.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, int8(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, int8(1), vector.MustFixedColWithTypeCheck[int8](v1)[0])
	}

	// int16
	{
		v1 := vector.NewVec(types.T_int16.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_int16.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, int16(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, int16(1), vector.MustFixedColWithTypeCheck[int16](v1)[0])
	}

	// int32
	{
		v1 := vector.NewVec(types.T_int32.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_int32.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, int32(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, int32(1), vector.MustFixedColWithTypeCheck[int32](v1)[0])
	}

	// int64
	{
		v1 := vector.NewVec(types.T_int64.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_int64.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, int64(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, int64(1), vector.MustFixedColWithTypeCheck[int64](v1)[0])
	}

	// uint8
	{
		v1 := vector.NewVec(types.T_uint8.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_uint8.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, uint8(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, uint8(1), vector.MustFixedColWithTypeCheck[uint8](v1)[0])
	}

	// uint16
	{
		v1 := vector.NewVec(types.T_uint16.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_uint16.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, uint16(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, uint16(1), vector.MustFixedColWithTypeCheck[uint16](v1)[0])
	}

	// uint32
	{
		v1 := vector.NewVec(types.T_uint32.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_uint32.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, uint32(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, uint32(1), vector.MustFixedColWithTypeCheck[uint32](v1)[0])
	}

	// uint64
	{
		v1 := vector.NewVec(types.T_uint64.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_uint64.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, uint64(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, uint64(1), vector.MustFixedColWithTypeCheck[uint64](v1)[0])
	}

	// float32
	{
		v1 := vector.NewVec(types.T_float32.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_float32.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, float32(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, float32(1), vector.MustFixedColWithTypeCheck[float32](v1)[0])
	}

	// float64
	{
		v1 := vector.NewVec(types.T_float64.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_float64.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, float64(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, float64(1), vector.MustFixedColWithTypeCheck[float64](v1)[0])
	}

	// date
	{
		v1 := vector.NewVec(types.T_date.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_date.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, types.Date(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, types.Date(1), vector.MustFixedColWithTypeCheck[types.Date](v1)[0])
	}

	// datetime
	{
		v1 := vector.NewVec(types.T_datetime.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_datetime.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, types.Datetime(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, types.Datetime(1), vector.MustFixedColWithTypeCheck[types.Datetime](v1)[0])
	}

	// time
	{
		v1 := vector.NewVec(types.T_time.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_time.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, types.Time(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, types.Time(1), vector.MustFixedColWithTypeCheck[types.Time](v1)[0])
	}

	// timestamp
	{
		v1 := vector.NewVec(types.T_timestamp.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_timestamp.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, types.Timestamp(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, types.Timestamp(1), vector.MustFixedColWithTypeCheck[types.Timestamp](v1)[0])
	}

	// enum
	{
		v1 := vector.NewVec(types.T_enum.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_enum.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, types.Enum(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, types.Enum(1), vector.MustFixedColWithTypeCheck[types.Enum](v1)[0])
	}

	// decimal64
	{
		v1 := vector.NewVec(types.T_decimal64.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_decimal64.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, types.Decimal64(1), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, types.Decimal64(1), vector.MustFixedColWithTypeCheck[types.Decimal64](v1)[0])
	}

	// decimal128
	{
		v1 := vector.NewVec(types.T_decimal128.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_decimal128.ToType(), proc.Mp())
		dec128 := types.Decimal128{B0_63: 1, B64_127: 0}
		err := vector.AppendFixed(v2, dec128, false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, dec128, vector.MustFixedColWithTypeCheck[types.Decimal128](v1)[0])
	}

	// uuid
	{
		v1 := vector.NewVec(types.T_uuid.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_uuid.ToType(), proc.Mp())
		uuid := types.Uuid{}
		uuid[0] = 1
		err := vector.AppendFixed(v2, uuid, false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, uuid, vector.MustFixedColWithTypeCheck[types.Uuid](v1)[0])
	}

	// TS
	{
		v1 := vector.NewVec(types.T_TS.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_TS.ToType(), proc.Mp())
		ts := types.TS{}
		ts[0] = 1
		err := vector.AppendFixed(v2, ts, false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, ts, vector.MustFixedColWithTypeCheck[types.TS](v1)[0])
	}

	// Rowid
	{
		v1 := vector.NewVec(types.T_Rowid.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_Rowid.ToType(), proc.Mp())
		rowid := types.Rowid{}
		rowid[0] = 1
		err := vector.AppendFixed(v2, rowid, false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, rowid, vector.MustFixedColWithTypeCheck[types.Rowid](v1)[0])
	}

	// char
	{
		v1 := vector.NewVec(types.T_char.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_char.ToType(), proc.Mp())
		err := vector.AppendBytes(v2, []byte("1"), false, proc.Mp())
		require.NoError(t, err)
		err = appendValue(v1, v2, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, []byte("1"), v1.GetBytesAt(0))
	}
}

func Test_setValue(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())

	// bool
	{
		v1 := vector.NewVec(types.T_bool.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_bool.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, true, false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, false, false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, true, vector.MustFixedColWithTypeCheck[bool](v1)[0])
	}

	// bit
	{
		v1 := vector.NewVec(types.T_bit.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_bit.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, uint64(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, uint64(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, uint64(1), vector.MustFixedColWithTypeCheck[uint64](v1)[0])
	}

	// int8
	{
		v1 := vector.NewVec(types.T_int8.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_int8.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, int8(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, int8(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, int8(1), vector.MustFixedColWithTypeCheck[int8](v1)[0])
	}

	// int16
	{
		v1 := vector.NewVec(types.T_int16.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_int16.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, int16(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, int16(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, int16(1), vector.MustFixedColWithTypeCheck[int16](v1)[0])
	}

	// int32
	{
		v1 := vector.NewVec(types.T_int32.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_int32.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, int32(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, int32(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, int32(1), vector.MustFixedColWithTypeCheck[int32](v1)[0])
	}

	// int64
	{
		v1 := vector.NewVec(types.T_int64.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_int64.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, int64(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, int64(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, int64(1), vector.MustFixedColWithTypeCheck[int64](v1)[0])
	}

	// uint8
	{
		v1 := vector.NewVec(types.T_uint8.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_uint8.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, uint8(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, uint8(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, uint8(1), vector.MustFixedColWithTypeCheck[uint8](v1)[0])
	}

	// uint16
	{
		v1 := vector.NewVec(types.T_uint16.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_uint16.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, uint16(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, uint16(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, uint16(1), vector.MustFixedColWithTypeCheck[uint16](v1)[0])
	}

	// uint32
	{
		v1 := vector.NewVec(types.T_uint32.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_uint32.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, uint32(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, uint32(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, uint32(1), vector.MustFixedColWithTypeCheck[uint32](v1)[0])
	}

	// uint64
	{
		v1 := vector.NewVec(types.T_uint64.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_uint64.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, uint64(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, uint64(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, uint64(1), vector.MustFixedColWithTypeCheck[uint64](v1)[0])
	}

	// float32
	{
		v1 := vector.NewVec(types.T_float32.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_float32.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, float32(1.0), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, float32(0.0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, float32(1.0), vector.MustFixedColWithTypeCheck[float32](v1)[0])
	}

	// float64
	{
		v1 := vector.NewVec(types.T_float64.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_float64.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, float64(1.0), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, float64(0.0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, float64(1.0), vector.MustFixedColWithTypeCheck[float64](v1)[0])
	}

	// date
	{
		v1 := vector.NewVec(types.T_date.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_date.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, types.Date(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, types.Date(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, types.Date(1), vector.MustFixedColWithTypeCheck[types.Date](v1)[0])
	}

	// datetime
	{
		v1 := vector.NewVec(types.T_datetime.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_datetime.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, types.Datetime(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, types.Datetime(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, types.Datetime(1), vector.MustFixedColWithTypeCheck[types.Datetime](v1)[0])
	}

	// time
	{
		v1 := vector.NewVec(types.T_time.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_time.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, types.Time(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, types.Time(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, types.Time(1), vector.MustFixedColWithTypeCheck[types.Time](v1)[0])
	}

	// timestamp
	{
		v1 := vector.NewVec(types.T_timestamp.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_timestamp.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, types.Timestamp(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, types.Timestamp(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, types.Timestamp(1), vector.MustFixedColWithTypeCheck[types.Timestamp](v1)[0])
	}

	// enum
	{
		v1 := vector.NewVec(types.T_enum.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_enum.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, types.Enum(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, types.Enum(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, types.Enum(1), vector.MustFixedColWithTypeCheck[types.Enum](v1)[0])
	}

	// decimal64
	{
		v1 := vector.NewVec(types.T_decimal64.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_decimal64.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, types.Decimal64(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, types.Decimal64(0), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, types.Decimal64(1), vector.MustFixedColWithTypeCheck[types.Decimal64](v1)[0])
	}

	// decimal128
	{
		v1 := vector.NewVec(types.T_decimal128.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_decimal128.ToType(), proc.Mp())
		dec128 := types.Decimal128{B0_63: 1, B64_127: 0}
		err := vector.AppendFixed(v2, dec128, false, proc.Mp())
		require.NoError(t, err)
		dec128Zero := types.Decimal128{B0_63: 0, B64_127: 0}
		err = vector.AppendFixed(v1, dec128Zero, false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, dec128, vector.MustFixedColWithTypeCheck[types.Decimal128](v1)[0])
	}

	// decimal128 target with int64 fill value
	{
		targetType := types.T_decimal128.ToTypeWithScale(2)
		v1 := vector.NewVec(targetType, proc.Mp())
		v2 := vector.NewVec(types.T_int64.ToType(), proc.Mp())
		err := vector.AppendFixed(v2, int64(1), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, types.Decimal128{}, true, proc.Mp()) // Pre-allocate null target slot
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		expected, err := types.Decimal128FromInt64(1).Scale(2)
		require.NoError(t, err)
		require.False(t, v1.IsNull(0))
		require.Equal(t, expected, vector.MustFixedColWithTypeCheck[types.Decimal128](v1)[0])
	}

	// decimal128 target with different-scale decimal128 fill value
	{
		targetType := types.T_decimal128.ToTypeWithScale(4)
		sourceType := types.T_decimal128.ToTypeWithScale(2)
		v1 := vector.NewVec(targetType, proc.Mp())
		v2 := vector.NewVec(sourceType, proc.Mp())
		source, err := types.ParseDecimal128("1.23", sourceType.Width, sourceType.Scale)
		require.NoError(t, err)
		err = vector.AppendFixed(v2, source, false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendFixed(v1, types.Decimal128{}, true, proc.Mp()) // Pre-allocate null target slot
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		expected, err := types.ParseDecimal128("1.2300", targetType.Width, targetType.Scale)
		require.NoError(t, err)
		require.False(t, v1.IsNull(0))
		require.Equal(t, expected, vector.MustFixedColWithTypeCheck[types.Decimal128](v1)[0])
	}

	// uuid
	{
		v1 := vector.NewVec(types.T_uuid.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_uuid.ToType(), proc.Mp())
		uuid := types.Uuid{}
		uuid[0] = 1
		err := vector.AppendFixed(v2, uuid, false, proc.Mp())
		require.NoError(t, err)
		uuidZero := types.Uuid{}
		err = vector.AppendFixed(v1, uuidZero, false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, uuid, vector.MustFixedColWithTypeCheck[types.Uuid](v1)[0])
	}

	// TS
	{
		v1 := vector.NewVec(types.T_TS.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_TS.ToType(), proc.Mp())
		ts := types.TS{}
		ts[0] = 1
		err := vector.AppendFixed(v2, ts, false, proc.Mp())
		require.NoError(t, err)
		tsZero := types.TS{}
		err = vector.AppendFixed(v1, tsZero, false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, ts, vector.MustFixedColWithTypeCheck[types.TS](v1)[0])
	}

	// Rowid
	{
		v1 := vector.NewVec(types.T_Rowid.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_Rowid.ToType(), proc.Mp())
		rowid := types.Rowid{}
		rowid[0] = 1
		err := vector.AppendFixed(v2, rowid, false, proc.Mp())
		require.NoError(t, err)
		rowidZero := types.Rowid{}
		err = vector.AppendFixed(v1, rowidZero, false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, rowid, vector.MustFixedColWithTypeCheck[types.Rowid](v1)[0])
	}

	// char
	{
		v1 := vector.NewVec(types.T_char.ToType(), proc.Mp())
		v2 := vector.NewVec(types.T_char.ToType(), proc.Mp())
		err := vector.AppendBytes(v2, []byte("1"), false, proc.Mp())
		require.NoError(t, err)
		err = vector.AppendBytes(v1, []byte("0"), false, proc.Mp()) // Pre-allocate space
		require.NoError(t, err)
		err = setValue(v1, v2, 0, 0, proc.Mp())
		require.NoError(t, err)
		require.Equal(t, []byte("1"), v1.GetBytesAt(0))
	}
}

func TestSetDecimal128ValueCastsSourceTypes(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	targetType := types.T_decimal128.ToTypeWithScale(2)

	run := func(t *testing.T, src *vector.Vector, want string) {
		t.Helper()
		defer src.Free(proc.Mp())

		dst := vector.NewVec(targetType, proc.Mp())
		defer dst.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(dst, types.Decimal128{}, true, proc.Mp()))

		require.NoError(t, setValue(dst, src, 0, 0, proc.Mp()))
		require.False(t, dst.IsNull(0))

		wantDecimal, err := types.ParseDecimal128(want, targetType.Width, targetType.Scale)
		require.NoError(t, err)
		require.Equal(t, wantDecimal, vector.GetFixedAtNoTypeCheck[types.Decimal128](dst, 0))
	}

	t.Run("int8", func(t *testing.T) {
		src := vector.NewVec(types.T_int8.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed(src, int8(-12), false, proc.Mp()))
		run(t, src, "-12.00")
	})
	t.Run("int16", func(t *testing.T) {
		src := vector.NewVec(types.T_int16.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed(src, int16(-123), false, proc.Mp()))
		run(t, src, "-123.00")
	})
	t.Run("int32", func(t *testing.T) {
		src := vector.NewVec(types.T_int32.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed(src, int32(-1234), false, proc.Mp()))
		run(t, src, "-1234.00")
	})
	t.Run("int64", func(t *testing.T) {
		src := vector.NewVec(types.T_int64.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed(src, int64(-12345), false, proc.Mp()))
		run(t, src, "-12345.00")
	})
	t.Run("uint8", func(t *testing.T) {
		src := vector.NewVec(types.T_uint8.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed(src, uint8(12), false, proc.Mp()))
		run(t, src, "12.00")
	})
	t.Run("uint16", func(t *testing.T) {
		src := vector.NewVec(types.T_uint16.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed(src, uint16(123), false, proc.Mp()))
		run(t, src, "123.00")
	})
	t.Run("uint32", func(t *testing.T) {
		src := vector.NewVec(types.T_uint32.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed(src, uint32(1234), false, proc.Mp()))
		run(t, src, "1234.00")
	})
	t.Run("uint64", func(t *testing.T) {
		src := vector.NewVec(types.T_uint64.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed(src, uint64(18446744073709551615), false, proc.Mp()))
		run(t, src, "18446744073709551615.00")
	})
	t.Run("float32", func(t *testing.T) {
		src := vector.NewVec(types.T_float32.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed(src, float32(12.25), false, proc.Mp()))
		run(t, src, "12.25")
	})
	t.Run("float64", func(t *testing.T) {
		src := vector.NewVec(types.T_float64.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed(src, float64(123.45), false, proc.Mp()))
		run(t, src, "123.45")
	})
	t.Run("decimal64", func(t *testing.T) {
		srcType := types.T_decimal64.ToTypeWithScale(1)
		src := vector.NewVec(srcType, proc.Mp())
		require.NoError(t, vector.AppendFixed(src, types.Decimal64(123), false, proc.Mp()))
		run(t, src, "12.30")
	})
	t.Run("decimal128_different_scale", func(t *testing.T) {
		srcType := types.T_decimal128.ToTypeWithScale(4)
		src := vector.NewVec(srcType, proc.Mp())
		value, err := types.ParseDecimal128("12.3400", srcType.Width, srcType.Scale)
		require.NoError(t, err)
		require.NoError(t, vector.AppendFixed(src, value, false, proc.Mp()))
		run(t, src, "12.34")
	})
}

func TestSetDecimal128ValueRejectsUnsupportedSourceType(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	dst := vector.NewVec(types.T_decimal128.ToTypeWithScale(2), proc.Mp())
	defer dst.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(dst, types.Decimal128{}, true, proc.Mp()))

	src := vector.NewVec(types.T_bool.ToType(), proc.Mp())
	defer src.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(src, true, false, proc.Mp()))

	err := setValue(dst, src, 0, 0, proc.Mp())
	require.Error(t, err)
	require.Contains(t, err.Error(), "cannot set decimal128 fill value")
}

func TestOpType(t *testing.T) {
	require.Equal(t, vm.Fill, (&Fill{}).OpType())
}

func TestResetColRefRecursesIntoFunctionArgs(t *testing.T) {
	expr := &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Args: []*plan.Expr{
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{RelPos: 3, ColPos: 4},
						},
					},
					{
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Args: []*plan.Expr{
									{
										Expr: &plan.Expr_Col{
											Col: &plan.ColRef{RelPos: 5, ColPos: 6},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	resetColRef(expr, 0)

	outerCol := expr.GetF().Args[0].GetCol()
	require.Equal(t, int32(-1), outerCol.RelPos)
	require.Equal(t, int32(0), outerCol.ColPos)

	// The second operand reads the right endpoint even through a wrapper
	// function such as an implicit cast (#31661).
	innerCol := expr.GetF().Args[1].GetF().Args[0].GetCol()
	require.Equal(t, int32(-1), innerCol.RelPos)
	require.Equal(t, int32(1), innerCol.ColPos)
}

func TestProcessValueNoNullPassesThroughInput(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	input := batch.NewWithSize(2)
	input.SetVector(0, testutil.MakeInt64Vector([]int64{1, 2}, nil, proc.Mp()))
	input.SetVector(1, testutil.MakeInt64Vector([]int64{3, 4}, nil, proc.Mp()))
	input.SetRowCount(2)
	defer input.Clean(proc.Mp())

	fillValue := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(fillValue, int64(9), false, proc.Mp()))
	defer fillValue.Free(proc.Mp())

	arg := &Fill{ColLen: 1}
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
	arg.ctr.valVecs = []*vector.Vector{fillValue}
	defer arg.Free(proc, false, nil)

	result, err := processValue(&arg.ctr, arg, proc, process.NewAnalyzer(0, false, false, "fill"))
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.Same(t, input, result.Batch)
	require.Nil(t, arg.ctr.buf)
}

func TestProcessValueNoNullConstantVector(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	constVec, err := vector.NewConstFixed(types.T_int64.ToType(), int64(7), 3, proc.Mp())
	require.NoError(t, err)
	input := batch.NewWithSize(1)
	input.SetVector(0, constVec)
	input.SetRowCount(3)
	defer input.Clean(proc.Mp())

	fillValue := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(fillValue, int64(9), false, proc.Mp()))
	defer fillValue.Free(proc.Mp())

	arg := &Fill{ColLen: 1}
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
	arg.ctr.valVecs = []*vector.Vector{fillValue}
	defer arg.Free(proc, false, nil)

	result, err := processValue(&arg.ctr, arg, proc, process.NewAnalyzer(0, false, false, "fill"))
	require.NoError(t, err)
	require.Same(t, input, result.Batch)
	require.Nil(t, arg.ctr.buf)
	require.True(t, result.Batch.Vecs[0].IsConst())
	require.Equal(t, 3, result.Batch.RowCount())
	require.False(t, result.Batch.Vecs[0].HasNull())
}

func TestProcessValueBatchTransitionsPreserveOwnership(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	newBatch := func(values []int64, nulls []uint64) *batch.Batch {
		input := batch.NewWithSize(2)
		input.SetVector(0, testutil.MakeInt64Vector(values, nulls, proc.Mp()))
		input.SetVector(1, testutil.MakeInt64Vector([]int64{10, 20}, nil, proc.Mp()))
		input.SetRowCount(2)
		return input
	}
	inputs := []*batch.Batch{
		newBatch([]int64{1, 2}, nil),
		newBatch([]int64{0, 4}, []uint64{0}),
		newBatch([]int64{5, 6}, nil),
		newBatch([]int64{7, 0}, []uint64{1}),
		newBatch([]int64{8, 9}, nil),
	}
	expected := [][]int64{{1, 2}, {9, 4}, {5, 6}, {7, 9}, {8, 9}}
	nullRows := []int{-1, 0, -1, 1, -1}
	child := colexec.NewMockOperator().WithBatchs(inputs)
	defer child.Free(proc, false, nil)

	fillValue := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(fillValue, int64(9), false, proc.Mp()))
	defer fillValue.Free(proc.Mp())

	arg := &Fill{ColLen: 1}
	arg.AppendChild(child)
	arg.ctr.valVecs = []*vector.Vector{fillValue}
	defer arg.Free(proc, false, nil)

	var retainedBuf *batch.Batch
	for i, input := range inputs {
		result, err := processValue(&arg.ctr, arg, proc, process.NewAnalyzer(0, false, false, "fill"))
		require.NoError(t, err)
		require.Equal(t, vm.ExecNext, result.Status)
		require.Equal(t, expected[i], vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0]))
		require.Equal(t, []int64{10, 20}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1]))
		if nullRows[i] < 0 {
			require.Same(t, input, result.Batch)
			continue
		}

		require.NotSame(t, input, result.Batch)
		require.True(t, input.Vecs[0].IsNull(uint64(nullRows[i])))
		require.Same(t, arg.ctr.buf, result.Batch)
		if retainedBuf == nil {
			retainedBuf = result.Batch
		} else {
			require.Same(t, retainedBuf, result.Batch)
		}
	}
}

func TestProcessValueNoNullResetAndReuse(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	fillValue := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(fillValue, int64(9), false, proc.Mp()))
	defer fillValue.Free(proc.Mp())

	arg := &Fill{ColLen: 1}
	arg.ctr.valVecs = []*vector.Vector{fillValue}
	defer arg.Free(proc, false, nil)

	for iteration := 0; iteration < 2; iteration++ {
		func() {
			input := batch.NewWithSize(1)
			input.SetVector(0, testutil.MakeInt64Vector([]int64{int64(iteration + 1), 3}, nil, proc.Mp()))
			input.SetRowCount(2)
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
			defer child.Free(proc, false, nil)
			arg.Children = nil
			arg.AppendChild(child)

			result, err := processValue(&arg.ctr, arg, proc, process.NewAnalyzer(0, false, false, "fill"))
			require.NoError(t, err)
			require.Same(t, input, result.Batch)
			require.Nil(t, arg.ctr.buf)
			arg.Reset(proc, false, nil)
			require.Equal(t, []int64{int64(iteration + 1), 3}, vector.MustFixedColWithTypeCheck[int64](input.Vecs[0]))
			require.Nil(t, arg.ctr.buf)
		}()
	}
}

type fillCallResultChild struct {
	colexec.MockOperator
	result vm.CallResult
	err    error
}

func (c *fillCallResultChild) Call(*process.Process) (vm.CallResult, error) {
	return c.result, c.err
}

func TestProcessValueYieldAndChildErrorDoNotCopy(t *testing.T) {
	for _, test := range []struct {
		name      string
		status    vm.ExecStatus
		withError bool
	}{
		{name: "yield", status: vm.ExecYield},
		{name: "error", status: vm.ExecNext, withError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			defer proc.Free()

			input := batch.NewWithSize(1)
			input.SetVector(0, testutil.MakeInt64Vector([]int64{1, 2}, nil, proc.Mp()))
			input.SetRowCount(2)
			defer input.Clean(proc.Mp())

			child := &fillCallResultChild{
				MockOperator: *colexec.NewMockOperator(),
				result:       vm.CallResult{Status: test.status, Batch: input},
			}
			if test.withError {
				child.err = errors.New(test.name)
			}
			arg := &Fill{ColLen: 1}
			arg.AppendChild(child)
			defer arg.Free(proc, false, nil)

			result, err := processValue(&arg.ctr, arg, proc, process.NewAnalyzer(0, false, false, "fill"))
			if test.withError {
				require.ErrorIs(t, err, child.err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, test.status, result.Status)
			require.Same(t, input, result.Batch)
			require.Nil(t, arg.ctr.buf)
		})
	}
}

func TestProcessValueFillsNullsWithConstantVector(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	input := batch.NewWithSize(1)
	input.SetVector(0, testutil.MakeInt64Vector([]int64{0, 2}, []uint64{0}, proc.Mp()))
	input.SetRowCount(2)
	defer input.Clean(proc.Mp())

	fillValue := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(fillValue, int64(9), false, proc.Mp()))

	arg := &Fill{ColLen: 1}
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
	arg.ctr.valVecs = []*vector.Vector{fillValue}
	defer arg.Free(proc, false, nil)

	result, err := processValue(&arg.ctr, arg, proc, process.NewAnalyzer(0, false, false, "fill"))
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.NotNil(t, result.Batch)

	values := vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])
	require.Equal(t, []int64{9, 2}, values)
	require.False(t, result.Batch.Vecs[0].IsNull(0))
}

func TestProcessValueFillsDecimal128NullsWithIntegerConstant(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	typ := types.T_decimal128.ToTypeWithScale(0)
	decimalVec := vector.NewVec(typ, proc.Mp())
	require.NoError(t, vector.AppendFixed(decimalVec, types.Decimal128{}, true, proc.Mp()))
	require.NoError(t, vector.AppendFixed(decimalVec, types.Decimal128FromInt64(-2109048), false, proc.Mp()))

	input := batch.NewWithSize(1)
	input.SetVector(0, decimalVec)
	input.SetRowCount(2)
	defer input.Clean(proc.Mp())

	fillValue := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(fillValue, int64(100), false, proc.Mp()))

	arg := &Fill{ColLen: 1}
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
	arg.ctr.valVecs = []*vector.Vector{fillValue}
	defer arg.Free(proc, false, nil)

	result, err := processValue(&arg.ctr, arg, proc, process.NewAnalyzer(0, false, false, "fill"))
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.NotNil(t, result.Batch)

	values := vector.MustFixedColWithTypeCheck[types.Decimal128](result.Batch.Vecs[0])
	require.Equal(t, types.Decimal128FromInt64(100), values[0])
	require.Equal(t, types.Decimal128FromInt64(-2109048), values[1])
	require.False(t, result.Batch.Vecs[0].IsNull(0))
}

func TestProcessPrevFillsFromPreviousValueAcrossBatches(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	first := batch.NewWithSize(1)
	first.SetVector(0, testutil.MakeInt64Vector([]int64{0, 10, 0}, []uint64{0, 2}, proc.Mp()))
	first.SetRowCount(3)
	defer first.Clean(proc.Mp())

	second := batch.NewWithSize(1)
	second.SetVector(0, testutil.MakeInt64Vector([]int64{0, 30}, []uint64{0}, proc.Mp()))
	second.SetRowCount(2)
	defer second.Clean(proc.Mp())

	arg := &Fill{ColLen: 1}
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second}))
	arg.ctr.prevVecs = make([]*vector.Vector, 1)
	defer arg.Free(proc, false, nil)

	analyzer := process.NewAnalyzer(0, false, false, "fill")

	result, err := processPrev(&arg.ctr, arg, proc, analyzer)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	firstValues := vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])
	require.True(t, result.Batch.Vecs[0].IsNull(0))
	require.Equal(t, int64(10), firstValues[1])
	require.Equal(t, int64(10), firstValues[2])

	result, err = processPrev(&arg.ctr, arg, proc, analyzer)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	secondValues := vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])
	require.Equal(t, []int64{10, 30}, secondValues)
	require.False(t, result.Batch.Vecs[0].IsNull(0))

	result, err = processPrev(&arg.ctr, arg, proc, analyzer)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	require.Nil(t, result.Batch)
}

func TestProcessDefaultPassesThroughBatchAndStops(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	input := batch.NewWithSize(1)
	input.SetVector(0, testutil.MakeInt64Vector([]int64{1, 2}, nil, proc.Mp()))
	input.SetRowCount(2)
	defer input.Clean(proc.Mp())

	arg := &Fill{}
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))

	result, err := processDefault(&arg.ctr, arg, proc, process.NewAnalyzer(0, false, false, "fill"))
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.Same(t, input, result.Batch)

	result, err = processDefault(&arg.ctr, arg, proc, process.NewAnalyzer(0, false, false, "fill"))
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	require.Nil(t, result.Batch)
}

func TestLinearFillValueUsesExpressionForNonDecimal128(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	input := batch.NewWithSize(1)
	input.SetVector(0, testutil.MakeInt64Vector([]int64{10, 0, 30}, []uint64{1}, proc.Mp()))
	input.SetRowCount(3)
	defer input.Clean(proc.Mp())

	resultVec := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(resultVec, int64(20), false, proc.Mp()))
	defer resultVec.Free(proc.Mp())

	ctr := &container{
		bats: []*batch.Batch{input},
		exes: []colexec.ExpressionExecutor{
			&fillStubExpressionExecutor{result: resultVec},
		},
	}

	vec, owned, err := linearFillValue(ctr, proc, 0, input, 0, input, 2)
	require.NoError(t, err)
	require.False(t, owned)
	require.Same(t, resultVec, vec)
	require.Equal(t, int64(20), vector.GetFixedAtNoTypeCheck[int64](vec, 0))
}

type fillStubExpressionExecutor struct {
	result *vector.Vector
}

func (s *fillStubExpressionExecutor) Eval(*process.Process, []*batch.Batch, *bitmap.Bitmap) (*vector.Vector, error) {
	return s.result, nil
}

func (s *fillStubExpressionExecutor) EvalWithoutResultReusing(*process.Process, []*batch.Batch, *bitmap.Bitmap) (*vector.Vector, error) {
	return s.result, nil
}

func (s *fillStubExpressionExecutor) ResetForNextQuery() {}

func (s *fillStubExpressionExecutor) Free() {}

func (s *fillStubExpressionExecutor) IsColumnExpr() bool {
	return false
}

func TestConsumeNextStabilizesSelfAliasedVarlenSources(t *testing.T) {
	mpool.EnableDebugPoisonOnFree()
	defer mpool.DisableDebugPoisonOnFree()

	varlenTypes := []types.Type{
		types.T_char.ToType(), types.T_varchar.ToType(),
		types.T_binary.ToType(), types.T_varbinary.ToType(),
		types.T_json.ToType(), types.T_blob.ToType(), types.T_text.ToType(),
		types.T_array_float32.ToType(), types.T_array_float64.ToType(),
		types.T_array_bf16.ToType(), types.T_array_float16.ToType(),
		types.T_array_int8.ToType(), types.T_array_uint8.ToType(),
		types.T_datalink.ToType(),
	}
	for _, typ := range varlenTypes {
		t.Run(typ.String(), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()

			const rows = 1001
			payload := bytes.Repeat([]byte("b"), 256)
			if typ.Oid == types.T_json {
				value, err := types.ParseStringToByteJson(`"` + string(payload) + `"`)
				require.NoError(t, err)
				payload, err = types.EncodeJson(value)
				require.NoError(t, err)
			}
			vec := vector.NewVec(typ, proc.Mp())
			require.NoError(t, vec.PreExtend(rows, proc.Mp()))
			vec.SetLength(rows)
			for i := 0; i < rows-1; i++ {
				vec.SetNull(uint64(i))
			}
			require.NoError(t, vector.SetBytesAt(vec, rows-1, payload, proc.Mp()))

			bat := batch.NewWithSize(1)
			bat.SetVector(0, vec)
			bat.SetRowCount(rows)
			defer bat.Clean(proc.Mp())

			ctr := &container{
				bats:    []*batch.Batch{bat},
				nextRun: make([][]fillCoord, 1),
			}
			ap := &Fill{ColLen: 1}

			require.NoError(t, ctr.consumeNext(ap, bat, 0, proc))
			require.Empty(t, ctr.nextRun[0])
			for i := 0; i < rows; i++ {
				require.False(t, vec.IsNull(uint64(i)))
				require.Equal(t, payload, vec.GetBytesAt(i))
			}
		})
	}
}

func TestConsumeNextReleasesSnapshotOnAllocationFailure(t *testing.T) {
	mp, err := mpool.NewMPool("fill-next-snapshot-oom", mpool.MB, mpool.NoFixed)
	require.NoError(t, err)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	defer proc.Free()

	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vec.PreExtend(2, mp))
	vec.SetLength(2)
	vec.SetNull(0)
	require.NoError(t, vector.SetBytesAt(vec, 1, bytes.Repeat([]byte("b"), 256), mp))

	bat := batch.NewWithSize(1)
	bat.SetVector(0, vec)
	bat.SetRowCount(2)
	defer bat.Clean(mp)

	reserved, err := mp.Alloc(int(mp.Cap()-mp.CurrNB()), true)
	require.NoError(t, err)
	defer mp.Free(reserved)

	ctr := &container{
		bats:    []*batch.Batch{bat},
		nextRun: make([][]fillCoord, 1),
	}
	err = ctr.consumeNext(&Fill{ColLen: 1}, bat, 0, proc)
	require.ErrorContains(t, err, "mpool out of space")
	require.Equal(t, mp.Cap(), mp.CurrNB())
}

func TestConsumeNextReleasesSnapshotOnWriteFailure(t *testing.T) {
	mp, err := mpool.NewMPool("fill-next-write-error", 0, mpool.NoFixed)
	require.NoError(t, err)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	defer proc.Free()

	payload := bytes.Repeat([]byte("b"), types.VarlenaInlineSize+1)
	previousVec := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, previousVec.PreExtend(1, mp))
	previousVec.SetLength(1)
	previousVec.SetNull(0)
	previous := batch.NewWithSize(1)
	previous.SetVector(0, previousVec)
	previous.SetRowCount(1)

	currentVec := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, currentVec.PreExtend(2, mp))
	currentVec.SetLength(2)
	currentVec.SetNull(0)
	require.NoError(t, vector.SetBytesAt(currentVec, 1, payload, mp))
	current := batch.NewWithSize(1)
	current.SetVector(0, currentVec)
	current.SetRowCount(2)

	ctr := &container{
		bats:    []*batch.Batch{previous, current},
		nextRun: [][]fillCoord{{{seq: 0, row: 1}}},
	}
	err = ctr.consumeNext(&Fill{ColLen: 1}, current, 1, proc)
	require.ErrorContains(t, err, "vector idx out of range")
	previous.Clean(mp)
	current.Clean(mp)
	require.Zero(t, mp.CurrNB())
}

func (s *fillStubExpressionExecutor) TypeName() string {
	return "fillStubExpressionExecutor"
}

// Test_setValueRune: a type without a case of its own is filled through the
// vector's row copy.
func Test_setValueRune(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	rt, ok := types.NewRuneType(2, false, types.CharsetUTF8)
	require.True(t, ok)
	ab, err := types.ParseValue(rt, "ab", nil)
	require.NoError(t, err)
	v1 := vector.NewVec(rt, proc.Mp())
	v2 := vector.NewVec(rt, proc.Mp())
	defer v1.Free(proc.Mp())
	defer v2.Free(proc.Mp())
	require.NoError(t, vector.AppendAny(v2, ab, false, proc.Mp()))
	require.NoError(t, vector.AppendAny(v1, nil, true, proc.Mp()))
	require.NoError(t, setValue(v1, v2, 0, 0, proc.Mp()))
	require.False(t, v1.IsNull(0))
	require.Equal(t, v2.GetRawBytesAt(0), v1.GetRawBytesAt(0))
}
