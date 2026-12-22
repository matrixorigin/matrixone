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

package types

import (
	"math/big"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// decimalTextOracle is the text of an unscaled value, by big.Int.
func decimalTextOracle(value *big.Int, scale int32) string {
	digits := new(big.Int).Abs(value).String()
	if scale < 0 && value.Sign() == 0 {
		return ""
	}
	if scale > 0 {
		if missing := int(scale) + 1 - len(digits); missing > 0 {
			digits = strings.Repeat("0", missing) + digits
		}
		digits = digits[:len(digits)-int(scale)] + "." + digits[len(digits)-int(scale):]
	}
	if value.Sign() < 0 {
		return "-" + digits
	}
	return digits
}

// TestDecimalAppendFormat checks the text around every power of ten, where
// the number of digits changes and the 19-digit words of a wide value start
// with zeros, and around the limits of the machine words.
func TestDecimalAppendFormat(t *testing.T) {
	one := big.NewInt(1)
	var bases []*big.Int
	for power := big.NewInt(1); power.BitLen() < 256; power = new(big.Int).Mul(power, big.NewInt(10)) {
		bases = append(bases, power, new(big.Int).Mul(power, big.NewInt(7)))
	}
	for _, bit := range []uint{63, 64, 127, 128, 191, 192, 255} {
		bases = append(bases, new(big.Int).Lsh(one, bit))
	}
	values := make([]*big.Int, 1, 1+6*len(bases))
	values[0] = new(big.Int)
	for _, base := range bases {
		for _, delta := range []int64{-1, 0, 1} {
			value := new(big.Int).Add(base, big.NewInt(delta))
			values = append(values, value, new(big.Int).Neg(value))
		}
	}
	scales := []int32{-3, -1, 0, 1, 2, 18, 19, 20, 38, 39, 76}

	fits := func(value *big.Int, bits uint) bool {
		limit := new(big.Int).Lsh(one, bits-1)
		return value.Cmp(limit) < 0 && value.Cmp(new(big.Int).Neg(limit)) >= 0
	}
	mask := new(big.Int).SetUint64(^uint64(0))
	word := func(value *big.Int, i uint) uint64 {
		// Rsh and And of a negative value follow two's complement.
		return new(big.Int).And(new(big.Int).Rsh(value, 64*i), mask).Uint64()
	}
	checked := 0
	for _, value := range values {
		for _, scale := range scales {
			want := decimalTextOracle(value, scale)
			check := func(text string, appended []byte) {
				require.Equal(t, want, text, "%s scale %d", value, scale)
				require.Equal(t, "ab"+want, string(appended))
				checked++
			}
			if fits(value, 64) {
				x := Decimal64(word(value, 0))
				check(x.Format(scale), x.AppendFormat([]byte("ab"), scale))
			}
			if fits(value, 128) {
				x := Decimal128{B0_63: word(value, 0), B64_127: word(value, 1)}
				check(x.Format(scale), x.AppendFormat([]byte("ab"), scale))
			}
			if fits(value, 256) {
				x := Decimal256{B0_63: word(value, 0), B64_127: word(value, 1),
					B128_191: word(value, 2), B192_255: word(value, 3)}
				check(x.Format(scale), x.AppendFormat([]byte("ab"), scale))
			}
		}
	}
	require.Greater(t, checked, 10000)
}
