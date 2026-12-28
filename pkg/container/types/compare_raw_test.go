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
	"bytes"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestRawCompareCoversEveryOid fails when a T_ constant is neither a row of
// rawCompareRows nor listed in rawCompareUnsupported, or is both.
func TestRawCompareCoversEveryOid(t *testing.T) {
	unsupported := map[T]bool{}
	for _, oid := range rawCompareUnsupported {
		unsupported[oid] = true
		require.Panics(t, func() { RawComparator(oid) }, oid.OidString())
	}
	for _, oid := range AllOids() {
		require.True(t, (rawCompareFuncs[oid] != nil) != unsupported[oid],
			"type id %d (%s): must be exactly one of a rawCompareRows row or rawCompareUnsupported", oid, oid.String())
	}
	require.Panics(t, func() {
		buildRawCompareFuncs([]rawCompareRow{{T_int8, rawCompareBytes}, {T_int8, rawCompareBytes}})
	})
}

// TestCompareRaw lists values of each type in ascending order.
func TestCompareRaw(t *testing.T) {
	obj := NewObjectid()
	blk1, blk2 := NewBlockidWithObjectID(&obj, 1036), NewBlockidWithObjectID(&obj, 1291)
	row1, row2, row3 := NewRowid(&blk1, 1291), NewRowid(&blk2, 1036), NewRowid(&blk2, 1291)
	ts1 := BuildTS(100, 10)
	ts2 := ts1.Next()
	bf := func(v ...float32) []byte { return ArrayToBytes(Float32ToBF16Slice(v)) }
	f16 := func(v ...float32) []byte { return ArrayToBytes(Float32ToFloat16Slice(v)) }
	cell := func(oid T, v ...float32) []byte {
		f, ok := oid.BlockScaledFormat()
		require.True(t, ok)
		raw, err := AppendBlockScaled(nil, f, v)
		require.NoError(t, err)
		return raw
	}
	neg := ^uint64(0)
	nan, inf := math.NaN(), math.Inf(1)

	ascending := map[T][][]byte{
		T_bool:       {EncodeFixed(false), EncodeFixed(true)},
		T_bit:        {EncodeFixed(uint64(1)), EncodeFixed(uint64(1 << 63))},
		T_int8:       {EncodeFixed(int8(-1)), EncodeFixed(int8(1))},
		T_int16:      {EncodeFixed(int16(-1)), EncodeFixed(int16(1))},
		T_int32:      {EncodeFixed(int32(-1)), EncodeFixed(int32(1))},
		T_int64:      {EncodeFixed(int64(-1)), EncodeFixed(int64(1))},
		T_uint8:      {EncodeFixed(uint8(1)), EncodeFixed(uint8(255))},
		T_uint16:     {EncodeFixed(uint16(1)), EncodeFixed(uint16(256))},
		T_uint32:     {EncodeFixed(uint32(1)), EncodeFixed(uint32(256))},
		T_uint64:     {EncodeFixed(uint64(1)), EncodeFixed(uint64(256))},
		T_float32:    {EncodeFixed(float32(nan)), EncodeFixed(float32(-inf)), EncodeFixed(float32(-2)), EncodeFixed(float32(1))},
		T_float64:    {EncodeFixed(nan), EncodeFixed(-inf), EncodeFixed(-2.0), EncodeFixed(1.0), EncodeFixed(inf)},
		T_bf16:       {EncodeFixed(BF16FromFloat32(-3)), EncodeFixed(BF16FromFloat32(-2)), EncodeFixed(BF16FromFloat32(1))},
		T_float16:    {EncodeFixed(Float16FromFloat32(-3)), EncodeFixed(Float16FromFloat32(-2)), EncodeFixed(Float16FromFloat32(1))},
		T_float8:     {EncodeFixed(Float8FromFloat32(-3)), EncodeFixed(Float8FromFloat32(-2)), EncodeFixed(Float8FromFloat32(1))},
		T_float4:     {EncodeFixed(Float4FromFloat32(-2)), EncodeFixed(Float4FromFloat32(1))},
		T_decimal64:  {EncodeFixed(Decimal64(neg)), EncodeFixed(Decimal64(1))},
		T_decimal128: {EncodeFixed(Decimal128{neg, neg}), EncodeFixed(Decimal128{1, 0}), EncodeFixed(Decimal128{0, 1})},
		T_decimal256: {EncodeFixed(Decimal256{neg, neg, neg, neg}), EncodeFixed(Decimal256{1, 0, 0, 0}), EncodeFixed(Decimal256{0, 0, 0, 1})},
		T_date:       {EncodeFixed(Date(-1)), EncodeFixed(Date(1))},
		T_time:       {EncodeFixed(Time(-1)), EncodeFixed(Time(1))},
		T_datetime:   {EncodeFixed(Datetime(1)), EncodeFixed(Datetime(256))},
		T_timestamp:  {EncodeFixed(Timestamp(1)), EncodeFixed(Timestamp(256))},
		T_year:       {EncodeFixed(MoYear(1901)), EncodeFixed(MoYear(2155))},
		T_enum:       {EncodeFixed(Enum(1)), EncodeFixed(Enum(256))},
		T_uuid:       {EncodeFixed(Uuid{0, 1}), EncodeFixed(Uuid{1})},
		T_rune1:      {EncodeFixed(Rune1{RuneFill}), EncodeFixed(Rune1{}), EncodeFixed(Rune1{'a'}), EncodeFixed(Rune1{'b'}), EncodeFixed(Rune1{0x10FFFF})},
		T_rune2:      {EncodeFixed(Rune2{RuneFill, RuneFill}), EncodeFixed(Rune2{}), EncodeFixed(Rune2{'a', RuneFill}), EncodeFixed(Rune2{'a'}), EncodeFixed(Rune2{'a', ' '}), EncodeFixed(Rune2{'a', 'b'}), EncodeFixed(Rune2{0x80})},
		T_rune3:      {EncodeFixed(Rune3{RuneFill, RuneFill, RuneFill}), EncodeFixed(Rune3{0, RuneFill, RuneFill}), EncodeFixed(Rune3{'a', RuneFill, RuneFill}), EncodeFixed(Rune3{'a', 0, RuneFill}), EncodeFixed(Rune3{'a', 'b', RuneFill}), EncodeFixed(Rune3{'a', 'b', 'c'}), EncodeFixed(Rune3{'a', 0x10FFFF, RuneFill})},
		T_rune4:      {EncodeFixed(Rune4{}), EncodeFixed(Rune4{'z', 'z', 'z', 'z'}), EncodeFixed(Rune4{0x10000})},
		T_TS:         {ts1[:], ts2[:]},
		T_Rowid:      {row1[:], row2[:], row3[:]},
		T_Blockid:    {blk1[:], blk2[:]},

		T_array_float32: {ArrayToBytes([]float32{-1, 5}), ArrayToBytes([]float32{1}), ArrayToBytes([]float32{1, 2})},
		T_array_float64: {ArrayToBytes([]float64{-1, 5}), ArrayToBytes([]float64{1}), ArrayToBytes([]float64{1, 2})},
		T_array_bf16:    {bf(-2, 1), bf(-1, 1), bf(1, 2), bf(1, 3)},
		T_array_float16: {f16(-2, 1), f16(-1, 1), f16(1, 2), f16(1, 3)},
		T_array_int8:    {ArrayToBytes([]int8{-5, 2}), ArrayToBytes([]int8{-5, 3}), ArrayToBytes([]int8{1})},
		T_array_uint8:   {ArrayToBytes([]uint8{1, 100}), ArrayToBytes([]uint8{1, 200})},
		T_array_float8:  {cell(T_array_float8, -1, 5, 5), cell(T_array_float8, 3, 0, 0)},
		T_array_float4:  {cell(T_array_float4, -1, 5, 5), cell(T_array_float4, 3, 0, 0)},
	}
	for _, r := range rawCompareRows {
		vals := ascending[r.oid]
		if r.oid == T_any {
			require.Zero(t, CompareRaw([]byte("a"), []byte("b"), T_any, 0, 0))
			continue
		}
		if vals == nil {
			require.True(t, r.oid.FixedLength() < 0, r.oid.String())
			vals = [][]byte{{}, []byte("a"), []byte("ab"), []byte("b")}
		}
		compare := RawComparator(r.oid)
		for i := range vals {
			for j := range vals {
				want := 0
				if i < j {
					want = -1
				} else if i > j {
					want = 1
				}
				require.Equal(t, want, compare(vals[i], vals[j], 0, 0), "%s: %d, %d", r.oid.String(), i, j)
				require.Equal(t, want, CompareRaw(vals[i], vals[j], r.oid, 0, 0), "%s: %d, %d", r.oid.String(), i, j)
			}
		}
	}

	// either side of a row id comparison may be a prefix
	for _, n := range []int{SegmentidSize, ObjectidSize} {
		require.Zero(t, CompareRaw(row1[:], row3[:n], T_Rowid, 0, 0))
		require.Zero(t, CompareRaw(row1[:n], row3[:], T_Rowid, 0, 0))
	}
	require.Equal(t, -1, CompareRaw(row1[:], blk2[:], T_Rowid, 0, 0))
	require.Equal(t, 1, CompareRaw(blk2[:], row1[:], T_Rowid, 0, 0))
	require.Zero(t, CompareRaw(blk2[:], row3[:], T_Rowid, 0, 0))
}

func TestCompareRawDecimalScale(t *testing.T) {
	for _, oid := range []T{T_decimal64, T_decimal128, T_decimal256} {
		val := func(s string, scale int32) []byte {
			d, err := ParseDecimal256(s, 65, scale)
			require.NoError(t, err)
			return EncodeFixed(d)[:oid.TypeLen()]
		}
		// A trailing digit in the first discarded word must still break
		// the tie after reducing by several powers of ten.
		scale := min(oid.ToType().Width, int32(65)) - 1
		tail := "." + strings.Repeat("0", int(scale)-1) + "1"
		for _, prefix := range []string{"0", "1", "-1"} {
			coarse, fine := val(prefix, 0), val(prefix+tail, scale)
			want := -1
			if prefix == "-1" {
				want = 1
			}
			require.Equal(t, want, CompareRaw(coarse, fine, oid, 0, scale))
			require.Equal(t, -want, CompareRaw(fine, coarse, oid, scale, 0))
		}
		texts := []string{"-123.46", "-123.45", "0.00", "123.45", "123.46"}
		for i, x := range texts {
			for j, y := range texts {
				want := bytes.Compare([]byte{byte(i)}, []byte{byte(j)})
				require.Equal(t, want, CompareRaw(val(x, 2), val(y, 5), oid, 2, 5), "%s %s %s", oid.String(), x, y)
				require.Equal(t, want, CompareRaw(val(x, 5), val(y, 2), oid, 5, 2), "%s %s %s", oid.String(), x, y)
			}
		}
	}

	// At whole 19-digit boundaries no partial word remains.
	for scale := int32(19); scale <= 57; scale += 19 {
		fine, err := ParseDecimal256("1", 65, scale)
		require.NoError(t, err)
		require.Zero(t, CompareDecimal256WithScale(Decimal256{B0_63: 1}, fine, 0, scale))
	}

	// values that overflow at the other scale
	big := Decimal256{0, 0, 0, 1 << 62}
	one := Decimal256{1, 0, 0, 0}
	require.Equal(t, 1, CompareDecimal256WithScale(big, one, 0, 30))
	require.Equal(t, -1, CompareDecimal256WithScale(one, big, 30, 0))
	require.Equal(t, -1, CompareDecimal256WithScale(big.Minus(), one.Minus(), 0, 30))
	require.Equal(t, 1, CompareDecimal256WithScale(one.Minus(), big.Minus(), 30, 0))
	require.Equal(t, -1, CompareDecimal256WithScale(big.Minus(), one, 0, 30))
	require.Equal(t, 1, CompareDecimal256WithScale(one, big.Minus(), 0, 30))
}
