// Copyright 2023 Matrix Origin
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

package lockop

import (
	"bytes"
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/stretchr/testify/require"
)

func TestFetchFixedRows(t *testing.T) {
	testFixedKeys(t, types.T_bit, []uint64{1, 0, 2}, 0, math.MaxUint64, (*types.Packer).EncodeUint64)
	testFixedKeys(t, types.T_int8, []int8{1, 0, 2}, math.MinInt8, math.MaxInt8, (*types.Packer).EncodeInt8)
	testFixedKeys(t, types.T_int16, []int16{1, 0, 2}, math.MinInt16, math.MaxInt16, (*types.Packer).EncodeInt16)
	testFixedKeys(t, types.T_int32, []int32{1, 0, 2}, math.MinInt32, math.MaxInt32, (*types.Packer).EncodeInt32)
	testFixedKeys(t, types.T_int64, []int64{1, 0, 2}, math.MinInt64, math.MaxInt64, (*types.Packer).EncodeInt64)
	testFixedKeys(t, types.T_uint8, []uint8{1, 0, 2}, 0, math.MaxUint8, (*types.Packer).EncodeUint8)
	testFixedKeys(t, types.T_uint16, []uint16{1, 0, 2}, 0, math.MaxUint16, (*types.Packer).EncodeUint16)
	testFixedKeys(t, types.T_uint32, []uint32{1, 0, 2}, 0, math.MaxUint32, (*types.Packer).EncodeUint32)
	testFixedKeys(t, types.T_uint64, []uint64{1, 0, 2}, 0, math.MaxUint64, (*types.Packer).EncodeUint64)
	testFixedKeys(t, types.T_float32, []float32{0.1, 0, 0.2}, -math.MaxFloat32, math.MaxFloat32, (*types.Packer).EncodeFloat32)
	testFixedKeys(t, types.T_float64, []float64{0.1, 0, 0.2}, -math.MaxFloat64, math.MaxFloat64, (*types.Packer).EncodeFloat64)
	testFixedKeys(t, types.T_date, []types.Date{1, 0, 2}, math.MinInt32, math.MaxInt32, (*types.Packer).EncodeDate)
	testFixedKeys(t, types.T_year, []types.MoYear{1, 0, 2}, math.MinInt16, math.MaxInt16, (*types.Packer).EncodeMoYear)
	testFixedKeys(t, types.T_time, []types.Time{1, 0, 2}, math.MinInt64, math.MaxInt64, (*types.Packer).EncodeTime)
	testFixedKeys(t, types.T_datetime, []types.Datetime{1, 0, 2}, math.MinInt64, math.MaxInt64, (*types.Packer).EncodeDatetime)
	testFixedKeys(t, types.T_timestamp, []types.Timestamp{1, 0, 2}, math.MinInt64, math.MaxInt64, (*types.Packer).EncodeTimestamp)
	testFixedKeys(t, types.T_enum, []types.Enum{1, 0, 2}, 0, math.MaxUint16, (*types.Packer).EncodeEnum)

	max64 := types.Decimal64(999999999999999999)
	testFixedKeys(t, types.T_decimal64, []types.Decimal64{1, 0, 2}, max64.Minus(), max64, (*types.Packer).EncodeDecimal64)
	max128, _, err := types.Parse128(strings.Repeat("9", 38))
	require.NoError(t, err)
	testFixedKeys(t, types.T_decimal128, []types.Decimal128{{B0_63: 1, B64_127: 1}, {}, {B0_63: 2, B64_127: 2}},
		max128.Minus(), max128, (*types.Packer).EncodeDecimal128)
	max256, _, err := types.Parse256(strings.Repeat("9", 76))
	require.NoError(t, err)
	testFixedKeys(t, types.T_decimal256, []types.Decimal256{
		{B0_63: 1, B64_127: 1, B128_191: 1, B192_255: 1}, {}, {B0_63: 2, B64_127: 2, B128_191: 2, B192_255: 2}},
		max256.Minus(), max256, (*types.Packer).EncodeDecimal256)
	var maxID types.Uuid
	copy(maxID[:], bytes.Repeat([]byte{0xff}, len(maxID)))
	testFixedKeys(t, types.T_uuid, []types.Uuid{{1}, {}, {2}}, types.Uuid{}, maxID,
		func(p *types.Packer, v types.Uuid) { p.EncodeStringType(v[:]) })
}

func testFixedKeys[T any](t *testing.T, oid types.T, values []T, low, high T, encode func(*types.Packer, T)) {
	t.Helper()
	testLockKeys(t, oid.ToType(), values, low, high, encode, vector.AppendFixedList[T])
}

func TestFetchStringRows(t *testing.T) {
	for _, oid := range []types.T{types.T_char, types.T_varchar, types.T_binary, types.T_varbinary} {
		testLockKeys(t, types.New(oid, 2, 0), [][]byte{{1}, {0}, {2}}, []byte{}, nil, func(p *types.Packer, v []byte) {
			if v == nil {
				p.EncodeStringTypeMax()
			} else {
				p.EncodeStringType(v)
			}
		}, vector.AppendBytesList)
	}
}

// The first two keys are out of order. The third would extend the range if the filter let it through.
func testLockKeys[T any](t *testing.T, tp types.Type, values []T, low, high T,
	encode func(*types.Packer, T), appendList func(*vector.Vector, []T, []bool, *mpool.MPool) error) {
	t.Helper()
	t.Run(tp.Oid.String(), func(t *testing.T) {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		v := vector.NewVec(tp)
		defer v.Free(mp)
		p := types.NewPacker()
		defer p.Close()
		key := func(x T) []byte {
			p.Reset()
			encode(p, x)
			return p.Bytes()
		}
		first, second := key(values[0]), key(values[1])
		bounds := [][]byte{key(low), key(high)}
		require.Negative(t, bytes.Compare(bounds[0], bounds[1]))
		fetch := GetFetchRowsFunc(tp)
		check := func(limit int, table bool, filter RowsFilter, cols []int32, kind lock.Granularity, want ...[]byte) {
			t.Helper()
			ok, rows, g := fetch(v, p, tp, limit, table, filter, cols)
			require.Equal(t, len(want) > 0, ok)
			require.Equal(t, kind, g)
			require.Len(t, rows, len(want))
			for i, k := range want {
				require.Equal(t, k, rows[i])
			}
		}
		check(1, false, nil, nil, lock.Granularity_Row)
		require.NoError(t, appendList(v, values[:1], nil, mp))
		check(1, false, nil, nil, lock.Granularity_Row, first)
		require.NoError(t, appendList(v, values[1:2], nil, mp))
		check(2, false, nil, nil, lock.Granularity_Row, first, second)
		check(1, false, nil, nil, lock.Granularity_Range, second, first)
		check(2, true, nil, nil, lock.Granularity_Range, bounds...)

		require.NoError(t, appendList(v, values[2:], nil, mp))
		filter := getRowsFilter(1, []uint64{1, 2})
		partial := []int32{0, 0, 1}
		check(3, false, filter, partial, lock.Granularity_Row, first, second)
		check(2, false, filter, partial, lock.Granularity_Range, second, first)
		check(3, true, filter, partial, lock.Granularity_Range, bounds...)
		none := []int32{1, 1, 1}
		check(3, false, filter, none, lock.Granularity_Row)
		check(2, false, filter, none, lock.Granularity_Row)
		check(2, false, filter, []int32{1, 0, 1}, lock.Granularity_Row, second)
		check(3, true, filter, none, lock.Granularity_Range, bounds...)
	})
}

func TestFetchBoolRows(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	p := types.NewPacker()
	defer p.Close()
	tp := types.T_bool.ToType()
	vec := vector.NewVec(tp)
	defer vec.Free(mp)
	require.NoError(t, vector.AppendFixedList(vec, []bool{false, true}, nil, mp))
	p.EncodeBool(false)
	low := p.Bytes()
	p.Reset()
	p.EncodeBool(true)
	want := [][]byte{low, p.Bytes()}
	fetch := GetFetchRowsFunc(tp)
	for _, tc := range []struct {
		limit int
		table bool
	}{{2, false}, {1, false}, {2, true}} {
		ok, rows, g := fetch(vec, p, tp, tc.limit, tc.table, nil, nil)
		require.True(t, ok)
		require.Equal(t, lock.Granularity_Range, g)
		require.Equal(t, want, rows)
	}
	ok, rows, _ := fetch(vec, p, tp, 1, false, getRowsFilter(1, []uint64{1, 2}), []int32{1, 1})
	require.False(t, ok)
	require.Empty(t, rows)
}

func TestFetchEqualKeys(t *testing.T) {
	checkEqualKeys(t, types.T_int16, []int16{1, 1}, (*types.Packer).EncodeInt16)
	negativeZero := math.Copysign(0, -1)
	checkEqualKeys(t, types.T_float32, []float32{0, float32(negativeZero)}, (*types.Packer).EncodeFloat32)
	checkEqualKeys(t, types.T_float64, []float64{0, negativeZero}, (*types.Packer).EncodeFloat64)
}

func checkEqualKeys[T any](t *testing.T, oid types.T, values []T, encode func(*types.Packer, T)) {
	t.Run(oid.String(), func(t *testing.T) {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		p := types.NewPacker()
		defer p.Close()
		tp := oid.ToType()
		v := vector.NewVec(tp)
		defer v.Free(mp)
		require.NoError(t, vector.AppendFixedList(v, values, nil, mp))
		encode(p, values[0])
		key := p.Bytes()
		fetch := GetFetchRowsFunc(tp)
		for _, limit := range []int{1, 2} {
			ok, rows, g := fetch(v, p, tp, limit, false, nil, nil)
			require.True(t, ok)
			require.Equal(t, lock.Granularity_Row, g)
			for _, row := range rows {
				require.Equal(t, key, row)
			}
			require.Len(t, rows, limit)
		}
	})
}

func TestFetchRowsSkipsConstNull(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	p := types.NewPacker()
	defer p.Close()
	for _, oid := range []types.T{types.T_uint64, types.T_varchar, types.T_bool} {
		t.Run(oid.String(), func(t *testing.T) {
			tp := oid.ToType()
			vec := vector.NewConstNull(tp, 3, mp)
			defer vec.Free(mp)
			fetch := GetFetchRowsFunc(tp)
			ok, rows, g := fetch(vec, p, tp, 1, false, nil, nil)
			require.False(t, ok)
			require.Empty(t, rows)
			require.Equal(t, lock.Granularity_Row, g)
			ok, rows, g = fetch(vec, p, tp, 1, true, nil, nil)
			require.True(t, ok)
			require.Len(t, rows, 2)
			require.Equal(t, lock.Granularity_Range, g)
		})
	}
}

func TestFetchRowsSkipsPartialNull(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	fixed := vector.NewVec(types.T_uint64.ToType())
	require.NoError(t, vector.AppendFixed(fixed, uint64(0), true, mp))
	require.NoError(t, vector.AppendFixed(fixed, uint64(0), false, mp))
	require.NoError(t, vector.AppendFixed(fixed, uint64(1), false, mp))
	defer fixed.Free(mp)
	fetcher := GetFetchRowsFunc(types.T_uint64.ToType())
	packer := types.NewPacker()
	defer packer.Close()
	ok, rows, granularity := fetcher(fixed, packer, types.T_uint64.ToType(), 10, false, nil, nil)
	require.True(t, ok)
	require.Equal(t, lock.Granularity_Row, granularity)
	require.Len(t, rows, 2)
	packer.Reset()
	packer.EncodeUint64(0)
	require.Equal(t, packer.Bytes(), rows[0])
	packer.Reset()
	packer.EncodeUint64(1)
	require.Equal(t, packer.Bytes(), rows[1])

	text := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(text, nil, true, mp))
	require.NoError(t, vector.AppendBytes(text, []byte{}, false, mp))
	require.NoError(t, vector.AppendBytes(text, []byte("x"), false, mp))
	defer text.Free(mp)
	fetcher = GetFetchRowsFunc(types.T_varchar.ToType())
	ok, rows, granularity = fetcher(text, packer, types.T_varchar.ToType(), 10, false, nil, nil)
	require.True(t, ok)
	require.Equal(t, lock.Granularity_Row, granularity)
	require.Len(t, rows, 2)
	packer.Reset()
	packer.EncodeStringType([]byte{})
	require.Equal(t, packer.Bytes(), rows[0])
	packer.Reset()
	packer.EncodeStringType([]byte("x"))
	require.Equal(t, packer.Bytes(), rows[1])
}

func TestFetchConstRows(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	p := types.NewPacker()
	defer p.Close()
	fixed, err := vector.NewConstFixed(types.T_int64.ToType(), int64(42), 3, mp)
	require.NoError(t, err)
	defer fixed.Free(mp)
	text, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("abc"), 3, mp)
	require.NoError(t, err)
	defer text.Free(mp)
	filter := getRowsFilter(1, []uint64{1, 2})
	for _, v := range []*vector.Vector{fixed, text} {
		tp := *v.GetType()
		fetch := GetFetchRowsFunc(tp)
		p.Reset()
		if tp.Oid == types.T_int64 {
			p.EncodeInt64(42)
		} else {
			p.EncodeStringType([]byte("abc"))
		}
		want := [][]byte{p.Bytes()}
		t.Run(tp.Oid.String(), func(t *testing.T) {
			for _, limit := range []int{1, 3} {
				ok, rows, g := fetch(v, p, tp, limit, false, filter, []int32{1, 1, 0})
				require.True(t, ok)
				require.Equal(t, lock.Granularity_Row, g)
				require.Equal(t, want, rows)
				ok, rows, _ = fetch(v, p, tp, limit, false, filter, []int32{1, 1, 1})
				require.False(t, ok)
				require.Empty(t, rows)
				ok, rows, g = fetch(v, p, tp, limit, false, nil, nil)
				require.True(t, ok)
				require.Equal(t, lock.Granularity_Row, g)
				require.Equal(t, want, rows)
				require.Equal(t, 3, v.Length())
			}
		})
	}
}

func TestFetchDecimal64RangeAcrossZero(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	p := types.NewPacker()
	defer p.Close()
	tp := types.T_decimal64.ToType()
	vec := vector.NewVec(tp)
	defer vec.Free(mp)
	min := types.Decimal64(3).Minus()
	require.NoError(t, vector.AppendFixedList(vec, []types.Decimal64{2, 0, min, 1}, nil, mp))
	ok, rows, g := GetFetchRowsFunc(tp)(vec, p, tp, 2, false, nil, nil)
	require.True(t, ok)
	require.Equal(t, lock.Granularity_Range, g)
	p.Reset()
	p.EncodeDecimal64(min)
	lo := p.Bytes()
	p.Reset()
	p.EncodeDecimal64(2)
	require.Equal(t, [][]byte{lo, p.Bytes()}, rows)
}
