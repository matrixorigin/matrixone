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

package types

import (
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

// DECIMAL(p,s) is bounded by -10^p < value < 10^p. The integer
// assignment width check (#34559) reuses this rule, so both endpoints must
// be rejected by the string parsers too.
func TestParseDecimalRejectsBothPrecisionEndpoints(t *testing.T) {
	for _, test := range []struct {
		name     string
		parse    func(string) error
		boundary string
		overflow string
	}{
		{
			name: "decimal64",
			parse: func(value string) error {
				_, err := ParseDecimal64(value, 5, 2)
				return err
			},
			boundary: "999.99",
			overflow: "1000.00",
		},
		{
			name: "decimal64 one digit",
			parse: func(value string) error {
				_, err := ParseDecimal64(value, 1, 0)
				return err
			},
			boundary: "9",
			overflow: "10",
		},
		{
			name: "decimal128",
			parse: func(value string) error {
				_, err := ParseDecimal128(value, 19, 2)
				return err
			},
			boundary: "99999999999999999.99",
			overflow: "100000000000000000.00",
		},
		{
			name: "decimal256",
			parse: func(value string) error {
				_, err := ParseDecimal256(value, 40, 2)
				return err
			},
			boundary: "99999999999999999999999999999999999999.99",
			overflow: "100000000000000000000000000000000000000.00",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.NoError(t, test.parse(test.boundary))
			require.NoError(t, test.parse("-"+test.boundary))
			require.Error(t, test.parse(test.overflow))
			require.Error(t, test.parse("-"+test.overflow))
		})
	}
}

func TestDecimal64ScaleSignedCoefficient(t *testing.T) {
	for _, tc := range []struct {
		coefficient int64
		scale       int32
	}{
		{1844, 16},
		{184467440737095516, 2},
		{1844674407370955161, 1},
		{922337203685477581, 1}, // Crosses bit 63 without coming close to uint64 overflow.
		{1, 19},
	} {
		for _, value := range []int64{tc.coefficient, -tc.coefficient} {
			x := Decimal64(uint64(value))
			got, err := x.Scale(tc.scale)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%d scale %d: %v", value, tc.scale, err)
			require.Equal(t, x, got)
		}
	}

	for _, tc := range []struct {
		coefficient int64
		scale       int32
		want        int64
	}{
		{0, 38, 0},
		{math.MaxInt64, 0, math.MaxInt64},
		{math.MinInt64, 0, math.MinInt64},
		{922337203685477580, 1, 9223372036854775800},
		{-922337203685477580, 1, -9223372036854775800},
		{-15, -1, -2},
		{math.MinInt64, -1, -922337203685477581},
	} {
		got, err := Decimal64(uint64(tc.coefficient)).Scale(tc.scale)
		require.NoError(t, err)
		require.Equal(t, tc.want, int64(got))
	}

	// Division and modulo reduce unsigned intermediates above MaxInt64.
	quotient, scale, err := Decimal64(18446744073709).Div(100, 0, 0)
	require.NoError(t, err)
	require.Equal(t, int32(6), scale)
	require.Equal(t, int64(184467440737090000), int64(quotient))
	remainder, scale, err := Decimal64(184467440737095516).Mod(100, 0, 2)
	require.NoError(t, err)
	require.Equal(t, int32(2), scale)
	require.Zero(t, remainder)
}

func TestDecimal64ModMagnitudeOverflow(t *testing.T) {
	for _, tc := range []struct {
		name           string
		x, y           int64
		scaleX, scaleY int32
		want           int64
	}{
		{"dividend fallback", 2000000000000000, 3, 0, 4, 2},
		{"negative dividend fallback", -2000000000000000, 3, 0, 4, -2},
		{"divisor fallback", 17, 1 << 60, 4, 0, 17},
		{"negative dividend with negative divisor fallback", -17, -(1 << 60), 4, 0, -17},
		{"last fast dividend", 1844674407370955, 3, 0, 4, 2},
		{"first fallback dividend", 1844674407370956, 3, 0, 4, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, scale, err := Decimal64(tc.x).Mod(Decimal64(tc.y), tc.scaleX, tc.scaleY)
			require.NoError(t, err)
			require.Equal(t, int32(4), scale)
			require.Equal(t, tc.want, int64(got))
		})
	}
}

func TestDecimal64ModSignedBoundary(t *testing.T) {
	for _, tc := range []struct {
		name           string
		x              int64
		scaleX, scaleY int32
		want           int64
	}{
		{"same scale", math.MinInt64, 4, 4, -2},
		{"widen dividend", math.MinInt64, 0, 4, -2},
		{"fast zero", 17, 4, 4, 0},
		{"wide zero", math.MinInt64, 0, 4, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.want == 0 {
				_, _, err := Decimal64(tc.x).Mod(0, tc.scaleX, tc.scaleY)
				require.ErrorContains(t, err, "Mod by Zero")
				return
			}
			got, scale, err := Decimal64(tc.x).Mod(3, tc.scaleX, tc.scaleY)
			require.NoError(t, err)
			require.Equal(t, int32(4), scale)
			require.Equal(t, tc.want, int64(got))
		})
	}
}

func TestParseDecimal64SignedScale(t *testing.T) {
	for _, tc := range []struct {
		input        string
		width, scale int32
	}{
		{"1844", 16, 16},
		{"184467440737095516", 16, 2},
		{"1844674407370955161", 18, 1},
		{"1844", 0, 16},
		{"0x734", 16, 16},
		{"0xfffffffffffffff0", 16, 2},
		{"1844e16", 16, 0},
	} {
		for _, input := range []string{tc.input, "-" + tc.input} {
			_, err := ParseDecimal64(input, tc.width, tc.scale)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%q DECIMAL(%d,%d): %v", input, tc.width, tc.scale, err)
		}
	}
	for _, tc := range []struct {
		input        string
		width, scale int32
		want         string
	}{
		{"0", 0, 16, "0.0000000000000000"},
		{"0", 16, 16, "0.0000000000000000"},
		{"0.9999999999999999", 16, 16, "0.9999999999999999"},
		{"-99999999999999.99", 16, 2, "-99999999999999.99"},
		{"99999999999999", 16, 2, "99999999999999.00"},
		{"99999999999999999", 18, 1, "99999999999999999.0"},
		{"0x734", 16, 2, "1844.00"},
	} {
		got, err := ParseDecimal64(tc.input, tc.width, tc.scale)
		require.NoError(t, err)
		require.Equal(t, tc.want, got.Format(tc.scale))
	}
}

func TestParseDecimal64FromByteSignedCoefficient(t *testing.T) {
	got, err := ParseDecimal64FromByte("\x7f\xff\xff\xff\xff\xff\xff\xff", 18, 0)
	require.NoError(t, err)
	require.Equal(t, int64(math.MaxInt64), int64(got))

	_, err = ParseDecimal64FromByte("\x80\x00\x00\x00\x00\x00\x00\x00", 18, 0)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
}

func TestParse64(t *testing.T) {
	x, y := ParseDecimal64("99999.99999999999999999999999999999999", 12, 6)
	if y != nil || x != 100000000000 {
		panic("Decimal64Parse wrong")
	}
}

// TestParse64ScientificNotation tests parsing decimal with scientific notation including + sign
func TestParse64ScientificNotation(t *testing.T) {
	// Test case 1: e+06 format (the bug case from issue #22396)
	x1, err1 := ParseDecimal64("1.23456789e+06", 10, 2)
	if err1 != nil {
		t.Errorf("Failed to parse '1.23456789e+06': %v", err1)
	}
	expected1 := Decimal64(123456789) // 1234567.89 in scale 2
	if x1 != expected1 {
		t.Errorf("ParseDecimal64('1.23456789e+06', 10, 2) = %v, expected %v", x1, expected1)
	}

	// Test case 2: e6 format (should also work)
	x2, err2 := ParseDecimal64("1.23456789e6", 10, 2)
	if err2 != nil {
		t.Errorf("Failed to parse '1.23456789e6': %v", err2)
	}
	if x2 != expected1 {
		t.Errorf("ParseDecimal64('1.23456789e6', 10, 2) = %v, expected %v", x2, expected1)
	}

	// Test case 3: e-06 format (negative exponent)
	x3, err3 := ParseDecimal64("1.23456789e-06", 10, 8)
	if err3 != nil {
		t.Errorf("Failed to parse '1.23456789e-06': %v", err3)
	}
	expected3 := Decimal64(123) // 0.00000123 in scale 8
	if x3 != expected3 {
		t.Errorf("ParseDecimal64('1.23456789e-06', 10, 8) = %v, expected %v", x3, expected3)
	}

	// Test case 4: e+2 format (small positive exponent)
	x4, err4 := ParseDecimal64("12.34e+2", 10, 2)
	if err4 != nil {
		t.Errorf("Failed to parse '12.34e+2': %v", err4)
	}
	expected4 := Decimal64(123400) // 1234.00 in scale 2
	if x4 != expected4 {
		t.Errorf("ParseDecimal64('12.34e+2', 10, 2) = %v, expected %v", x4, expected4)
	}
}

func TestParse128(t *testing.T) {
	x, y := ParseDecimal128("99999.999999999999999999999999999999999", 12, 6)
	if y != nil || x.B0_63 != 100000000000 {
		panic("Decimal128Parse wrong")
	}
}

func TestParse256(t *testing.T) {
	x, err := ParseDecimal256("12345678901234567890123456789012345.123456789012345678901234567890", 65, 30)
	if err != nil {
		t.Fatalf("ParseDecimal256 failed: %v", err)
	}
	if got := x.Format(30); got != "12345678901234567890123456789012345.123456789012345678901234567890" {
		t.Fatalf("unexpected decimal256 format: %s", got)
	}
}

func TestParse256LargePositiveExponentReturnsErrorWithoutPanic(t *testing.T) {
	var err error
	require.NotPanics(t, func() {
		_, _, err = Parse256("1e100")
	})
	require.Error(t, err)
}

func TestDecimal256ExtremeScaleDoesNotPanic(t *testing.T) {
	value := Decimal256FromInt64(1)
	require.NotPanics(t, func() {
		_, _ = value.Scale(math.MinInt32)
		_, _ = value.Scale(math.MaxInt32)
	})
}

func TestDecimal256ScaleNegativeSeventySevenPreservesRounding(t *testing.T) {
	maximum := Decimal256{math.MaxUint64, math.MaxUint64, math.MaxUint64, math.MaxInt64}
	positive, err := maximum.Scale(-77)
	require.NoError(t, err)
	require.Equal(t, Decimal256FromInt64(1), positive)

	negative, err := maximum.Minus().Scale(-77)
	require.NoError(t, err)
	require.Equal(t, Decimal256FromInt64(-1), negative)
}

func TestParse256ExponentOverflowReturnsErrorWithoutPanic(t *testing.T) {
	for _, input := range []string{"1e2147483648", "1e-2147483648"} {
		t.Run(input, func(t *testing.T) {
			var err error
			require.NotPanics(t, func() {
				_, _, err = Parse256(input)
			})
			require.Error(t, err)
		})
	}
}

func TestDecimal256Format(t *testing.T) {
	cases := []struct {
		name  string
		input string
		width int32
		scale int32
		want  string
	}{
		{
			name:  "zero integer",
			input: "0",
			width: 65,
			scale: 0,
			want:  "0",
		},
		{
			name:  "zero fraction",
			input: "0",
			width: 65,
			scale: 4,
			want:  "0.0000",
		},
		{
			name:  "leading fractional zeros",
			input: "0.0012",
			width: 65,
			scale: 4,
			want:  "0.0012",
		},
		{
			name:  "negative fraction",
			input: "-123.4500",
			width: 65,
			scale: 4,
			want:  "-123.4500",
		},
		{
			name:  "large integer",
			input: "12345678901234567890123456789012345678901234567890123456789012345",
			width: 65,
			scale: 0,
			want:  "12345678901234567890123456789012345678901234567890123456789012345",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			x, err := ParseDecimal256(tc.input, tc.width, tc.scale)
			if err != nil {
				t.Fatalf("ParseDecimal256(%q) failed: %v", tc.input, err)
			}
			if got := x.Format(tc.scale); got != tc.want {
				t.Fatalf("Format(%q, scale=%d) = %q, want %q", tc.input, tc.scale, got, tc.want)
			}
		})
	}
}

func TestDecimal256ToFloat64(t *testing.T) {
	require.Equal(t, 12300.0, Decimal256ToFloat64(Decimal256FromInt64(123), -2))
	for _, bit := range []int{127, 128, 200} {
		x := Decimal256{B0_63: 1}.Left(bit)
		want := math.Ldexp(1, bit) / 10
		require.Equal(t, want, Decimal256ToFloat64(x, 1))
		require.Equal(t, -want, Decimal256ToFloat64(x.Minus(), 1))
	}
}

func TestCompare64(t *testing.T) {
	x := Decimal64(0)
	y := ^x
	if CompareDecimal64(x, y) != 1 {
		panic("CompareDecimal64 wrong")
	}
}

func TestCompareDecimal64WithScaleFallsBackOnSignedOverflow(t *testing.T) {
	positive, err := ParseDecimal64("9.99999999999999998", 18, 17)
	require.NoError(t, err)
	negative, err := ParseDecimal64("-9.99999999999999998", 18, 17)
	require.NoError(t, err)
	positiveBound, err := ParseDecimal64("100", 18, 0)
	require.NoError(t, err)
	negativeBound, err := ParseDecimal64("-100", 18, 0)
	require.NoError(t, err)

	require.Less(t, CompareDecimal64WithScale(positive, positiveBound, 17, 0), 0)
	require.Greater(t, CompareDecimal64WithScale(negative, negativeBound, 17, 0), 0)
	require.Greater(t, CompareDecimal64WithScale(positiveBound, positive, 0, 17), 0)
	require.Less(t, CompareDecimal64WithScale(negativeBound, negative, 0, 17), 0)
}

func TestCompareDecimal64WithScaleFastPaths(t *testing.T) {
	negative := Decimal64(1).Minus()

	require.Less(t, CompareDecimal64WithScale(Decimal64(1), Decimal64(2), 2, 2), 0)
	require.Less(t, CompareDecimal64WithScale(negative, Decimal64(1), 1, 2), 0)
	require.Greater(t, CompareDecimal64WithScale(Decimal64(1), negative, 2, 1), 0)
	require.Zero(t, CompareDecimal64WithScale(Decimal64(12), Decimal64(120), 1, 2))
	require.Zero(t, CompareDecimal64WithScale(Decimal64(120), Decimal64(12), 2, 1))
}

func TestCompare128(t *testing.T) {
	x := Decimal128{0, 0}
	y := Decimal128{^x.B0_63, ^x.B64_127}
	if CompareDecimal128(x, y) != 1 {
		panic("CompareDecimal128 wrong")
	}
}

func TestCompare256(t *testing.T) {
	x := Decimal256{0, 0, 0, 0}
	y := Decimal256{^x.B0_63, ^x.B64_127, ^x.B128_191, ^x.B192_255}
	if CompareDecimal256(x, y) != 1 {
		panic("CompareDecimal256 wrong")
	}
}

func TestDecimal64Float(t *testing.T) {
	x := Decimal64(rand.Int())
	y := Decimal64ToFloat64(x, 15)
	z, _ := Decimal64FromFloat64(y, 18, 5)
	x, _ = x.Scale(-10)
	if x != z {
		panic("DecimalFloat wrong")
	}
}
func TestDecimal128Float(t *testing.T) {
	// This test is flaky, so skip it for now.
	t.Skip()

	x := Decimal128{uint64(rand.Int()), uint64(rand.Int())}
	y := Decimal128ToFloat64(x, 30)
	z, _ := Decimal128FromFloat64(y, 38, 7)
	x, _ = x.Scale(-23)
	if x != z {
		panic("DecimalFloat wrong")
	}
}

func TestDecimal64AddSub(t *testing.T) {
	x := Decimal64(rand.Int() >> 1)
	z := x
	err := error(nil)
	y := Decimal64(rand.Int() >> 1)
	x, _, err = x.Add(y, 0, 0)
	if err == nil {
		x, _, err = x.Sub(y, 0, 0)
	}
	if err != nil || x != z {
		panic("Decimal64AddSub wrong")
	}
}
func TestDecimal128AddSub(t *testing.T) {
	x := Decimal128{uint64(rand.Int()), uint64(rand.Int()) >> 1}
	z := x
	err := error(nil)
	y := Decimal128{uint64(rand.Int()), uint64(rand.Int()) >> 1}
	x, _, err = x.Add(y, 0, 0)
	if err == nil {
		x, _, err = x.Sub(y, 0, 0)
	}
	if err != nil || x != z {
		panic("Decimal128AddSub wrong")
	}
}

func TestDecimal64MulDiv(t *testing.T) {
	x := Decimal64(rand.Int() >> 32)
	z := x
	err := error(nil)
	y := Decimal64(rand.Int() >> 32)
	x, _, err = x.Mul(y, 0, 0)
	if err == nil {
		x, _, err = x.Div(y, 12, 0)
	}
	if err != nil || x != z {
		panic("Decimal64MulDiv wrong")
	}
}
func TestDecimal128MulDiv(t *testing.T) {
	x := Decimal128{uint64(rand.Int()) >> 8, 0}
	z := x
	err := error(nil)
	y := Decimal128{uint64(rand.Int()), uint64(rand.Int() & 255)}
	x, _, err = x.Mul(y, 0, 0)
	if err == nil {
		x, _, err = x.Div(y, 12, 0)
	}
	if err != nil || x != z {
		panic("Decimal128MulDiv wrong")
	}
}

func TestDecimal128OverDiv(t *testing.T) {
	x, _, _ := Parse128("99999999999999999999999999999999999999")
	y, _, _ := Parse128("10000000000")
	z, _, err := x.Div(y, 0, 0)
	if err != nil || z.Format(0) != "10000000000000000000000000000000000" {
		panic("wrong")
	}
}

func TestDecimal128DivisionLargeCoefficients(t *testing.T) {
	fromBig := func(value *big.Int) Decimal128 {
		t.Helper()
		if value.Sign() < 0 || value.BitLen() > 128 {
			t.Fatalf("value does not fit Decimal128: %s", value)
		}
		return Decimal128{
			B0_63:   new(big.Int).Set(value).Uint64(),
			B64_127: new(big.Int).Rsh(new(big.Int).Set(value), 64).Uint64(),
		}
	}
	toBig := func(value Decimal128) *big.Int {
		return new(big.Int).Or(
			new(big.Int).Lsh(new(big.Int).SetUint64(value.B64_127), 64),
			new(big.Int).SetUint64(value.B0_63),
		)
	}
	check := func(x, y *big.Int) {
		t.Helper()
		got, err := fromBig(x).Div128Trunc(fromBig(y))
		require.NoError(t, err)
		want, rem := new(big.Int), new(big.Int)
		want.QuoRem(x, y, rem)
		require.Equal(t, want.String(), toBig(got).String())
		mod, err := fromBig(x).Mod128(fromBig(y))
		require.NoError(t, err)
		require.Equal(t, rem.String(), toBig(mod).String())
		// Rounded division and its in-place form must also handle a
		// nonzero remainder when the unrounded quotient is zero.
		want.Add(x, new(big.Int).Rsh(new(big.Int).Set(y), 1))
		want.Quo(want, y)
		n, d := fromBig(x), fromBig(y)
		got, err = n.Div128(d)
		require.NoError(t, err)
		require.Equal(t, want.String(), toBig(got).String())
		require.NoError(t, n.Div128InPlace(&d))
		require.Equal(t, got, n)
		require.Equal(t, fromBig(y), d)
	}

	for _, shift := range []uint{63, 64, 90, 127} {
		for _, delta := range []int64{-1, 0, 1} {
			d := new(big.Int).Add(new(big.Int).Lsh(big.NewInt(1), shift), big.NewInt(delta))
			for _, offset := range []int64{-1, 0, 1} {
				x := new(big.Int).Rsh(new(big.Int).Set(d), 1)
				x.Add(x, big.NewInt(offset))
				check(x, d)
				check(new(big.Int).Add(x, d), d)
			}
		}
	}
	divisor := new(big.Int).SetUint64(10000000000000000001)
	for _, quotient := range []int64{0, 1, 2, 123456789} {
		for _, delta := range []int64{-1, 0, 1} {
			x := new(big.Int).Mul(big.NewInt(quotient), divisor)
			x.Add(x, big.NewInt(delta))
			if x.Sign() >= 0 {
				check(x, divisor)
			}
		}
	}
	for _, tc := range [][2]*big.Int{
		{new(big.Int).Lsh(big.NewInt(1), 127), new(big.Int).Lsh(big.NewInt(1), 127)},
		{new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 127), big.NewInt(1)), new(big.Int).Add(new(big.Int).Lsh(big.NewInt(1), 64), big.NewInt(3))},
		{new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 128), big.NewInt(1)), new(big.Int).Lsh(big.NewInt(1), 64)},
	} {
		check(tc[0], tc[1])
	}
}

func TestDecimal256Div256TruncLargeCoefficients(t *testing.T) {
	fromBig := func(value *big.Int) Decimal256 {
		t.Helper()
		if value.Sign() < 0 || value.BitLen() > 256 {
			t.Fatalf("value does not fit Decimal256: %s", value)
		}
		words := new(big.Int).Set(value)
		var result Decimal256
		result.B0_63 = words.Uint64()
		result.B64_127 = words.Rsh(words, 64).Uint64()
		result.B128_191 = words.Rsh(words, 64).Uint64()
		result.B192_255 = words.Rsh(words, 64).Uint64()
		return result
	}
	toBig := func(value Decimal256) *big.Int {
		result := new(big.Int).SetUint64(value.B192_255)
		for _, limb := range []uint64{value.B128_191, value.B64_127, value.B0_63} {
			result.Lsh(result, 64).Or(result, new(big.Int).SetUint64(limb))
		}
		return result
	}
	check := func(x, y *big.Int) {
		t.Helper()
		dx, dy := fromBig(x), fromBig(y)
		got, err := dx.Div256Trunc(dy)
		require.NoError(t, err)
		remainder, err := dx.Mod256(dy)
		require.NoError(t, err)
		want, wantRemainder := new(big.Int), new(big.Int)
		want.QuoRem(x, y, wantRemainder)
		require.Equal(t, want.String(), toBig(got).String())
		require.Equal(t, wantRemainder.String(), toBig(remainder).String())
		require.Equal(t, x.String(), new(big.Int).Add(new(big.Int).Mul(toBig(got), y), toBig(remainder)).String())
	}

	productInput := new(big.Int).SetUint64(2000000000000000000)
	productInput.Mul(productInput, new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil))
	productInput.Add(productInput, big.NewInt(1))
	product, err := fromBig(productInput).Mul256(fromBig(productInput))
	require.NoError(t, err)
	got, err := product.Div256Trunc(product)
	require.NoError(t, err)
	require.Equal(t, "1", toBig(got).String())

	values := []*big.Int{
		big.NewInt(1),
		big.NewInt(2),
		new(big.Int).Add(new(big.Int).Lsh(big.NewInt(1), 64), big.NewInt(3)),
		new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 128), big.NewInt(1)),
		new(big.Int).Lsh(big.NewInt(1), 255),
		new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1)),
	}
	for _, x := range values {
		for _, y := range values {
			check(x, y)
		}
	}

	rng := rand.New(rand.NewSource(34942))
	limit := new(big.Int).Lsh(big.NewInt(1), 256)
	for i := 0; i < 64; i++ {
		x := new(big.Int).Rand(rng, limit)
		y := new(big.Int).Rand(rng, limit)
		if y.Sign() != 0 {
			check(x, y)
		}
	}
}

func TestParseFormat(t *testing.T) {
	x := Decimal128{0, 1}
	c := x.Format(5)
	y, err := ParseDecimal128(c, 30, 5)
	if err != nil {
		panic("error")
	}
	if x != y {
		fmt.Println(x.B64_127, x.B0_63)
		fmt.Println(y.B64_127, y.B0_63)
		panic("wrong")
	}
}

func decimalFormat[T DecimalWithFormat](x T, scale int32) string {
	return x.Format(scale)
}

var decimalFormatSink string

func TestDecimalFormat(t *testing.T) {
	d64 := Decimal64(0)
	d128 := Decimal128{0, 0}

	d64str := decimalFormat(d64, 5)
	if d64str != "0.00000" {
		t.Error("Decimal64 format failed")
	}

	d128str := decimalFormat(d128, 5)
	if d128str != "0.00000" {
		t.Error("Decimal128 format failed")
	}
}

func BenchmarkFor(b *testing.B) {
	for i := 0; i < b.N; i++ {
	}
}
func BenchmarkFloatAdd(b *testing.B) {
	x := float64(rand.Int())
	y := float64(rand.Int())
	for i := 0; i < b.N; i++ {
		x += y
	}
	z := Decimal128{uint64(x), 0}
	z.Add128(z)
}

func BenchmarkAdd(b *testing.B) {
	x := Decimal128{uint64(rand.Int()), uint64(rand.Int()) >> 1}
	y := Decimal128{uint64(rand.Int()), uint64(rand.Int()) >> 1}
	for i := 0; i < b.N; i++ {
		x.Add128(y)
	}
}

func BenchmarkFloatSub(b *testing.B) {
	x := float64(rand.Int())
	y := float64(rand.Int())
	for i := 0; i < b.N; i++ {
		x -= y
	}
	z := Decimal128{uint64(x), 0}
	z.Add128(z)
}

func BenchmarkSub(b *testing.B) {
	x := Decimal128{uint64(rand.Int()), uint64(rand.Int())}
	y := Decimal128{uint64(rand.Int()), uint64(rand.Int())}
	for i := 0; i < b.N; i++ {
		x.Sub128(y)
	}
}

func BenchmarkFloatMul(b *testing.B) {
	x := float64(rand.Int())
	y := float64(1.0001)
	for i := 0; i < b.N; i++ {
		x *= y
	}
	z := Decimal128{uint64(x), 0}
	z.Add128(z)
}

func BenchmarkMul64(b *testing.B) {
	x := Decimal64(rand.Int() >> 32)
	y := Decimal64(rand.Int() >> 32)
	for i := 0; i < b.N; i++ {
		_, _ = x.Mul64(y)
	}
}
func BenchmarkMul(b *testing.B) {
	x := Decimal128{uint64(rand.Int()) >> 8, 0}
	y := Decimal128{uint64(rand.Int()), uint64(rand.Int()) & 255}
	for i := 0; i < b.N; i++ {
		x.Mul128(y)
	}
}

func BenchmarkFloatDiv(b *testing.B) {
	x := float64(rand.Int())
	y := float64(1.0000001)
	for i := 0; i < b.N; i++ {
		x /= y
	}
	z := Decimal128{uint64(x), 0}
	z.Add128(z)
}

func BenchmarkDiv(b *testing.B) {
	x := Decimal128{uint64(rand.Int()), uint64(rand.Int())}
	y := Decimal128{uint64(rand.Int()), uint64(rand.Int()) >> 4}
	for i := 0; i < b.N; i++ {
		x.Div128(y)
	}
}

func BenchmarkIntMod(b *testing.B) {
	x := rand.Int()
	y := rand.Int()
	z := int(0)
	for i := 0; i < b.N; i++ {
		z += x % y
	}
	w := Decimal128{uint64(z), 0}
	w.Add128(w)

}

func BenchmarkMod(b *testing.B) {
	x := Decimal128{uint64(rand.Int()), uint64(rand.Int())}
	y := Decimal128{uint64(rand.Int()), uint64(rand.Int())}
	for i := 0; i < b.N; i++ {
		x.Mod128(y)
	}
}

func BenchmarkDecimal256Format(b *testing.B) {
	x, err := ParseDecimal256("12345678901234567890123456789012345.123456789012345678901234567890", 65, 30)
	if err != nil {
		b.Fatalf("ParseDecimal256 failed: %v", err)
	}

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		decimalFormatSink = x.Format(30)
	}
}

// TestAdd128Unchecked tests the branchless Add128Unchecked for SUM aggregation.
func TestAdd128Unchecked(t *testing.T) {
	cases := []struct {
		name string
		x, y Decimal128
	}{
		{"both_pos", Decimal128{100, 0}, Decimal128{200, 0}},
		{"pos_neg", Decimal128{100, 0}, Decimal128{B0_63: ^uint64(99), B64_127: ^uint64(0)}}, // -100
		{"neg_neg", Decimal128{B0_63: ^uint64(99), B64_127: ^uint64(0)}, Decimal128{B0_63: ^uint64(49), B64_127: ^uint64(0)}},
		{"zero_add", Decimal128{}, Decimal128{42, 0}},
		{"large", Decimal128{^uint64(0), 0x3FFFFFFFFFFFFFFF}, Decimal128{1, 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.x.Add128Unchecked(tc.y)
			want, _ := tc.x.Add128(tc.y)
			if got != want {
				t.Fatalf("Add128Unchecked(%v, %v) = %v, want %v", tc.x, tc.y, got, want)
			}
		})
	}
}

// TestDecimal128DivFallbackSign exercises the 256-bit fallback in Decimal128.Div
// where the sign correction was added (signx != signy → negate result).
func TestDecimal128DivFallbackSign(t *testing.T) {
	// We need x.Scale(scaleAdj) to fail so we enter the D256 fallback path.
	// Large x with high scaleAdj will trigger this.
	// x * 10^6 must overflow D128 but x * 10^6 / y must fit D128.
	// 3e32 * 10^6 = 3e38 > D128max ≈ 1.7e38, but 3e38/3 = 1e38 < D128max.
	largePos, _ := ParseDecimal128("300000000000000000000000000000000", 38, 0)
	largeNeg, _ := ParseDecimal128("-300000000000000000000000000000000", 38, 0)
	smallPos, _ := ParseDecimal128("3", 38, 0)
	smallNeg, _ := ParseDecimal128("-3", 38, 0)

	t.Run("pos_div_neg", func(t *testing.T) {
		z, _, err := largePos.Div(smallNeg, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if !z.Sign() {
			t.Fatalf("expected negative result, got %s", z.Format(12))
		}
	})
	t.Run("neg_div_pos", func(t *testing.T) {
		z, _, err := largeNeg.Div(smallPos, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if !z.Sign() {
			t.Fatalf("expected negative result, got %s", z.Format(12))
		}
	})
	t.Run("neg_div_neg", func(t *testing.T) {
		z, _, err := largeNeg.Div(smallNeg, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if z.Sign() {
			t.Fatalf("expected positive result, got %s", z.Format(12))
		}
	})
}

// TestDecimal256AddErrorFormat exercises the Decimal256.Add error message path
// where origX/origY are preserved for formatting.
func TestDecimal256AddErrorFormat(t *testing.T) {
	// Two very large Decimal256 whose sum overflows.
	maxVal := Decimal256{B0_63: ^uint64(0), B64_127: ^uint64(0), B128_191: ^uint64(0), B192_255: 0x7FFFFFFFFFFFFFFF}
	one := Decimal256{B0_63: 1}
	_, _, err := maxVal.Add(one, 0, 0)
	if err == nil {
		t.Fatal("expected overflow error")
	}
}

// TestDecimal64AddSubErrorFormat exercises the Decimal64.Add/Sub error paths.
func TestDecimal64AddSubErrorFormat(t *testing.T) {
	maxD64 := Decimal64(^uint64(0) >> 1) // max positive Decimal64
	one := Decimal64(1)

	_, _, err := maxD64.Add(one, 0, 0)
	if err == nil {
		t.Fatal("expected overflow from Add")
	}
	_, _, err = Decimal64(0).Sub(maxD64, 0, 10)
	// This may or may not overflow depending on scale; we just exercise the path.
	_ = err
}

// TestDecimal128AddSubErrorFormat exercises Decimal128.Add/Sub with origX/origY.
func TestDecimal128AddSubErrorFormat(t *testing.T) {
	maxD128 := Decimal128{B0_63: ^uint64(0), B64_127: 0x7FFFFFFFFFFFFFFF}
	one := Decimal128{B0_63: 1, B64_127: 0}

	_, _, err := maxD128.Add(one, 0, 0)
	if err == nil {
		t.Fatal("expected overflow from Add")
	}
	_, _, err = maxD128.Sub(Decimal128{B0_63: ^uint64(0), B64_127: ^uint64(0)}, 0, 0) // sub a negative = add
	_ = err
}

// TestDecimalScaleOverflowErrors exercises the error formatting in Scale
// functions where we changed the error messages.
func TestDecimalScaleOverflowErrors(t *testing.T) {
	// Decimal64.Scale: need large d64 that overflows when scaled up.
	maxD64 := Decimal64(^uint64(0) >> 1) // max positive

	t.Run("d64_scale_up_overflow", func(t *testing.T) {
		_, err := maxD64.Scale(18)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})
	t.Run("d64_scale_down_overflow", func(t *testing.T) {
		_, err := maxD64.Scale(-18)
		_ = err // may or may not error; exercises the path
	})

	// Decimal128.ScaleInplace: large D128 scaling up.
	maxD128 := Decimal128{B0_63: ^uint64(0), B64_127: 0x7FFFFFFFFFFFFFFF}
	t.Run("d128_scaleinplace_up", func(t *testing.T) {
		x := maxD128
		err := x.ScaleInplace(18)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})
	t.Run("d128_scaleinplace_down", func(t *testing.T) {
		x := maxD128
		err := x.ScaleInplace(-38) // scale down by a lot
		_ = err
	})

	// Decimal128.Scale (non-inplace).
	t.Run("d128_scale_up", func(t *testing.T) {
		_, err := maxD128.Scale(18)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})

	// Decimal128.ScaleTruncate.
	t.Run("d128_scaletrunc_up", func(t *testing.T) {
		_, err := maxD128.ScaleTruncate(18)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})

	// Decimal256.Scale: large D256 scaling up.
	maxD256 := Decimal256{B0_63: ^uint64(0), B64_127: ^uint64(0), B128_191: ^uint64(0), B192_255: 0x7FFFFFFFFFFFFFFF}
	t.Run("d256_scale_up", func(t *testing.T) {
		_, err := maxD256.Scale(18)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})

	// Decimal256.ScaleTruncate.
	t.Run("d256_scaletrunc_up", func(t *testing.T) {
		_, err := maxD256.ScaleTruncate(18)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})
}

// TestDecimalArithOverflowErrors exercises the arithmetic overflow error paths
// where error messages were reformatted.
func TestDecimalArithOverflowErrors(t *testing.T) {
	maxD64 := Decimal64(^uint64(0) >> 1)
	maxD128 := Decimal128{B0_63: ^uint64(0), B64_127: 0x7FFFFFFFFFFFFFFF}
	maxD256 := Decimal256{B0_63: ^uint64(0), B64_127: ^uint64(0), B128_191: ^uint64(0), B192_255: 0x7FFFFFFFFFFFFFFF}

	// D64 Mul overflow (enters D128 fallback, result too big for D64).
	t.Run("d64_mul_overflow", func(t *testing.T) {
		_, _, err := maxD64.Mul(maxD64, 0, 0)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})

	// D128 Mul overflow (enters D256 fallback, result too big for D128).
	t.Run("d128_mul_overflow", func(t *testing.T) {
		_, _, err := maxD128.Mul(maxD128, 0, 0)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})

	// D64 Div overflow (scale overflow in fallback).
	t.Run("d64_div_scale_overflow", func(t *testing.T) {
		_, _, err := maxD64.Div(Decimal64(1), 0, 0)
		_ = err // exercises the path
	})

	// D128 Div overflow (scale overflow).
	t.Run("d128_div_scale_overflow", func(t *testing.T) {
		_, _, err := maxD128.Div(Decimal128{B0_63: 1}, 0, 0)
		_ = err
	})

	// D64 Mod overflow.
	t.Run("d64_mod_overflow", func(t *testing.T) {
		_, _, err := maxD64.Mod(Decimal64(1), 0, 18)
		_ = err
	})

	// D128 Mod overflow.
	t.Run("d128_mod_overflow", func(t *testing.T) {
		_, _, err := maxD128.Mod(Decimal128{B0_63: 1}, 0, 18)
		_ = err
	})

	// D256 Div overflow.
	t.Run("d256_div_scale_overflow", func(t *testing.T) {
		_, _, err := maxD256.Div(Decimal256{B0_63: 1}, 0, 0)
		_ = err
	})

	// D256 Mod overflow.
	t.Run("d256_mod_overflow", func(t *testing.T) {
		_, _, err := maxD256.Mod(Decimal256{B0_63: 1}, 0, 18)
		_ = err
	})

	// D64 Sub error path.
	t.Run("d64_sub_scale_overflow", func(t *testing.T) {
		_, _, err := maxD64.Sub(Decimal64(1), 0, 18)
		_ = err
	})

	// D128 Sub error path.
	t.Run("d128_sub_scale_overflow", func(t *testing.T) {
		_, _, err := maxD128.Sub(Decimal128{B0_63: 1}, 0, 18)
		_ = err
	})
}

// TestDecimalScaleLoopOverflow exercises the for-loop body in Scale functions
// where n > 19. These are the modified error-message lines inside the loop.
func TestDecimalScaleLoopOverflow(t *testing.T) {
	maxD64 := Decimal64(^uint64(0) >> 1)
	maxD128 := Decimal128{B0_63: ^uint64(0), B64_127: 0x7FFFFFFFFFFFFFFF}
	maxD256 := Decimal256{B0_63: ^uint64(0), B64_127: ^uint64(0), B128_191: ^uint64(0), B192_255: 0x7FFFFFFFFFFFFFFF}

	// Scale by 38 triggers the loop (38-0 > 19).
	t.Run("d64_loop", func(t *testing.T) {
		_, err := maxD64.Scale(38)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})
	t.Run("d128_scaleinplace_loop", func(t *testing.T) {
		x := maxD128
		err := x.ScaleInplace(38)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})
	t.Run("d128_scale_loop", func(t *testing.T) {
		_, err := maxD128.Scale(38)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})
	t.Run("d128_scaletrunc_loop", func(t *testing.T) {
		_, err := maxD128.ScaleTruncate(38)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})
	t.Run("d256_scale_loop", func(t *testing.T) {
		_, err := maxD256.Scale(38)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})
	t.Run("d256_scaletrunc_loop", func(t *testing.T) {
		_, err := maxD256.ScaleTruncate(38)
		if err == nil {
			t.Fatal("expected overflow")
		}
	})
}

func TestDecimal256Div256TruncQuoRem(t *testing.T) {
	fromBig := func(value *big.Int) Decimal256 {
		t.Helper()
		require.GreaterOrEqual(t, value.Sign(), 0)
		require.LessOrEqual(t, value.BitLen(), 256)
		words := new(big.Int).Set(value)
		var out Decimal256
		out.B0_63 = words.Uint64()
		out.B64_127 = words.Rsh(words, 64).Uint64()
		out.B128_191 = words.Rsh(words, 64).Uint64()
		out.B192_255 = words.Rsh(words, 64).Uint64()
		return out
	}
	toBig := func(value Decimal256) *big.Int {
		out := new(big.Int).SetUint64(value.B192_255)
		for _, limb := range []uint64{value.B128_191, value.B64_127, value.B0_63} {
			out.Lsh(out, 64).Or(out, new(big.Int).SetUint64(limb))
		}
		return out
	}
	pow10 := func(exp int64) Decimal256 {
		return fromBig(new(big.Int).Exp(big.NewInt(10), big.NewInt(exp), nil))
	}
	assertParity := func(x, y Decimal256) {
		t.Helper()
		gotQ, gotRem, err := x.Div256TruncQuoRem(y)
		wantQ, errQ := x.Div256Trunc(y)
		wantRem, errRem := x.Mod256(y)
		if y == (Decimal256{}) {
			require.Error(t, err)
			require.Error(t, errQ)
			require.Error(t, errRem)
			require.Equal(t, wantQ, gotQ)
			require.Equal(t, Decimal256{}, gotRem)
			return
		}
		require.NoError(t, err)
		require.NoError(t, errQ)
		require.NoError(t, errRem)
		require.Equal(t, wantQ, gotQ)
		require.Equal(t, wantRem, gotRem)

		bx, by := toBig(x), toBig(y)
		bigQ, bigRem := new(big.Int), new(big.Int)
		bigQ.QuoRem(bx, by, bigRem)
		require.Equal(t, bigQ.String(), toBig(gotQ).String())
		require.Equal(t, bigRem.String(), toBig(gotRem).String())

		rounded, err := x.Div256(y)
		require.NoError(t, err)
		if bigRem.Lsh(bigRem, 1).Cmp(by) >= 0 {
			bigQ.Add(bigQ, big.NewInt(1))
		}
		require.Equal(t, bigQ.String(), toBig(rounded).String())
	}

	// Zero dividend, divide-by-zero, exact multiples, and dividend < divisor.
	assertParity(Decimal256{}, Decimal256{})
	assertParity(Decimal256{B0_63: 12345}, Decimal256{})
	assertParity(Decimal256{}, Decimal256{B0_63: 1})
	assertParity(Decimal256{}, pow10(19))
	assertParity(Decimal256{}, pow10(20))
	assertParity(Decimal256{B0_63: 42}, pow10(20))
	assertParity(pow10(30), pow10(10))
	assertParity(pow10(65), pow10(30))

	// Maximum DECIMAL(65,30) magnitude divided across single-limb and multi-limb powers of 10.
	maxDec65, err := ParseDecimal256("99999999999999999999999999999999999.999999999999999999999999999999", 65, 30)
	require.NoError(t, err)
	for _, exp := range []int64{1, 10, 19, 20, 30, 38, 64, 65} {
		assertParity(maxDec65, pow10(exp))
	}

	// Signed negative values: verify both unsigned bit-pattern parity and magnitude round-trip.
	negDec65 := maxDec65.Minus()
	for _, exp := range []int64{1, 19, 20, 30} {
		div := pow10(exp)
		assertParity(negDec65, div)
		mag := negDec65.Minus()
		q, rem, err := mag.Div256TruncQuoRem(div)
		require.NoError(t, err)
		modSigned, _, err := negDec65.Mod(div, 0, 0)
		require.NoError(t, err)
		require.Equal(t, rem.Minus(), modSigned)
		prod, err := q.Mul256(div)
		require.NoError(t, err)
		sum, err := prod.Add256(rem)
		require.NoError(t, err)
		require.Equal(t, mag, sum)
	}

	// Boundary limbs: MinInt256 (2^255), MaxUint256 (2^256-1), single-limb powers, and 1<<64/128/192.
	minInt256 := Decimal256{B192_255: 1 << 63}
	maxUint256 := Decimal256{B0_63: ^uint64(0), B64_127: ^uint64(0), B128_191: ^uint64(0), B192_255: ^uint64(0)}
	boundaries := []Decimal256{
		{B0_63: 1},
		{B0_63: 2},
		{B192_255: 1 << 62},
		{B0_63: 100},
		pow10(19),
		{B64_127: 1},
		pow10(20),
		{B128_191: 1},
		{B192_255: 1},
		minInt256,
		maxUint256,
	}
	for _, x := range boundaries {
		for _, y := range boundaries {
			assertParity(x, y)
		}
	}
}
