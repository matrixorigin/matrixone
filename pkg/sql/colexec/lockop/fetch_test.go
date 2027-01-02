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
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFetchBoolRows(t *testing.T) {
	values := []bool{false, true}
	runFetchRowsTest(
		t,
		types.New(types.T_bool, 0, 0),
		values,
		lock.Granularity_Row,
		values,
		values,
		values,
		func(packer *types.Packer, v bool) {
			packer.EncodeBool(v)
		},
		nil,
		nil,
		false,
	)
}

func TestFetchFixedKeys(t *testing.T) {
	checkFixedKey(t, types.T_bit, []uint64{1, 0, 2}, []uint64{0, math.MaxUint64}, (*types.Packer).EncodeUint64)
	checkFixedKey(t, types.T_int8, []int8{1, 0, 2}, []int8{math.MinInt8, math.MaxInt8}, (*types.Packer).EncodeInt8)
	checkFixedKey(t, types.T_int16, []int16{1, 0, 2}, []int16{math.MinInt16, math.MaxInt16}, (*types.Packer).EncodeInt16)
	checkFixedKey(t, types.T_int32, []int32{1, 0, 2}, []int32{math.MinInt32, math.MaxInt32}, (*types.Packer).EncodeInt32)
	checkFixedKey(t, types.T_int64, []int64{1, 0, 2}, []int64{math.MinInt64, math.MaxInt64}, (*types.Packer).EncodeInt64)
	checkFixedKey(t, types.T_uint8, []uint8{1, 0, 2}, []uint8{0, math.MaxUint8}, (*types.Packer).EncodeUint8)
	checkFixedKey(t, types.T_uint16, []uint16{1, 0, 2}, []uint16{0, math.MaxUint16}, (*types.Packer).EncodeUint16)
	checkFixedKey(t, types.T_uint32, []uint32{1, 0, 2}, []uint32{0, math.MaxUint32}, (*types.Packer).EncodeUint32)
	checkFixedKey(t, types.T_uint64, []uint64{1, 0, 2}, []uint64{0, math.MaxUint64}, (*types.Packer).EncodeUint64)
	checkFixedKey(t, types.T_float32, []float32{0.1, 0.0, 0.2}, []float32{
		math.Float32frombits(math.MaxUint32),
		math.Float32frombits(math.MaxInt32),
	}, (*types.Packer).EncodeFloat32)
	checkFixedKey(t, types.T_float64, []float64{0.1, 0.0, 0.2}, []float64{
		math.Float64frombits(math.MaxUint64),
		math.Float64frombits(math.MaxInt64),
	}, (*types.Packer).EncodeFloat64)
	checkFixedKey(t, types.T_date, []types.Date{1, 0, 2}, []types.Date{math.MinInt32, math.MaxInt32}, (*types.Packer).EncodeDate)
	checkFixedKey(t, types.T_time, []types.Time{1, 0, 2}, []types.Time{math.MinInt64, math.MaxInt64}, (*types.Packer).EncodeTime)
	checkFixedKey(t, types.T_datetime, []types.Datetime{1, 0, 2}, []types.Datetime{math.MinInt64, math.MaxInt64}, (*types.Packer).EncodeDatetime)
	checkFixedKey(t, types.T_timestamp, []types.Timestamp{1, 0, 2}, []types.Timestamp{math.MinInt64, math.MaxInt64}, (*types.Packer).EncodeTimestamp)
	decimal64Max := types.Decimal64(999999999999999999)
	checkFixedKey(t, types.T_decimal64, []types.Decimal64{1, 0, 2}, []types.Decimal64{decimal64Max.Minus(), decimal64Max}, (*types.Packer).EncodeDecimal64)
	decimal128Max, _, err := types.Parse128("99999999999999999999999999999999999999")
	require.NoError(t, err)
	checkFixedKey(t, types.T_decimal128, []types.Decimal128{
		{B0_63: 1, B64_127: 1}, {}, {B0_63: 2, B64_127: 2},
	}, []types.Decimal128{decimal128Max.Minus(), decimal128Max}, (*types.Packer).EncodeDecimal128)
	decimal256Max := maxDecimal256Value()
	checkFixedKey(t, types.T_decimal256, []types.Decimal256{
		{B0_63: 1, B64_127: 1, B128_191: 1, B192_255: 1},
		{B0_63: 0, B64_127: 0, B128_191: 0, B192_255: 0},
		{B0_63: 2, B64_127: 2, B128_191: 2, B192_255: 2},
	}, []types.Decimal256{decimal256Max.Minus(), decimal256Max}, (*types.Packer).EncodeDecimal256)
	checkFixedKey(t, types.T_uuid, []types.Uuid{{1}, {}, {2}}, []types.Uuid{minUUID, maxUUID}, func(p *types.Packer, v types.Uuid) { p.EncodeStringType(v[:]) })
}

func checkFixedKey[T any](t *testing.T, oid types.T, values, bounds []T, encode func(*types.Packer, T)) {
	t.Helper()
	t.Run(oid.String(), func(t *testing.T) {
		tp := types.New(oid, 0, 0)
		want := values[:2]
		span := []T{values[1], values[0]}
		runFetchRowsTest(t, tp, want, lock.Granularity_Row, want, span, bounds, encode, nil, nil, false)
		filter := getRowsFilter(1, []uint64{1, 2})
		runFetchRowsTest(t, tp, values, lock.Granularity_Row, want, span, bounds, encode, filter, []int32{0, 0, 1}, false)
		runFetchRowsTest(t, tp, values, lock.Granularity_Row, nil, nil, bounds, encode, filter, []int32{1, 1, 1}, true)
	})
}

func TestFetchCharRows(t *testing.T) {
	values := [][]byte{{1}, {0}}
	expectRangeValues := [][]byte{{0}, {1}}
	runFetchBytesRowsTest(
		t,
		types.New(types.T_char, 2, 0),
		values,
		lock.Granularity_Row,
		values,
		expectRangeValues,
		[][]byte{{}, nil},
		func(packer *types.Packer, v []byte) {
			if v == nil {
				packer.EncodeStringTypeMax()
			} else {
				packer.EncodeStringType(v)
			}
		},
		nil,
		nil,
	)
}

func TestFetchCharRowsWithFilter(t *testing.T) {
	values := [][]byte{{1}, {0}, {2}}
	expectRangeValues := [][]byte{{0}, {1}}
	runFetchBytesRowsTest(
		t,
		types.New(types.T_char, 2, 0),
		values,
		lock.Granularity_Row,
		values[:2],
		expectRangeValues,
		[][]byte{{}, nil},
		func(packer *types.Packer, v []byte) {
			if v == nil {
				packer.EncodeStringTypeMax()
			} else {
				packer.EncodeStringType(v)
			}
		},
		getRowsFilter(1, []uint64{1, 2}),
		[]int32{0, 0, 1},
	)
}

func TestFetchVarcharRows(t *testing.T) {
	values := [][]byte{{1}, {0}}
	expectRangeValues := [][]byte{{0}, {1}}
	runFetchBytesRowsTest(
		t,
		types.New(types.T_varchar, 2, 0),
		values,
		lock.Granularity_Row,
		values,
		expectRangeValues,
		[][]byte{{}, nil},
		func(packer *types.Packer, v []byte) {
			if v == nil {
				packer.EncodeStringTypeMax()
			} else {
				packer.EncodeStringType(v)
			}
		},
		nil,
		nil,
	)
}

func TestFetchVarcharRowsWithFilter(t *testing.T) {
	values := [][]byte{{1}, {0}, {2}}
	expectRangeValues := [][]byte{{0}, {1}}
	runFetchBytesRowsTest(
		t,
		types.New(types.T_varchar, 2, 0),
		values,
		lock.Granularity_Row,
		values[:2],
		expectRangeValues,
		[][]byte{{}, nil},
		func(packer *types.Packer, v []byte) {
			if v == nil {
				packer.EncodeStringTypeMax()
			} else {
				packer.EncodeStringType(v)
			}
		},
		getRowsFilter(1, []uint64{1, 2}),
		[]int32{0, 0, 1},
	)
}

func TestFetchRangeWithSameMinAndMax(t *testing.T) {
	values := []int16{1, 1}
	runFetchRowsTest(
		t,
		types.New(types.T_int16, 0, 0),
		values,
		lock.Granularity_Row,
		values,
		values[:1],
		[]int16{math.MinInt16, math.MaxInt16},
		func(packer *types.Packer, v int16) {
			packer.EncodeInt16(v)
		},
		nil,
		nil,
		false,
	)
}

func runFetchRowsTest[T any](
	t *testing.T,
	tp types.Type,
	values []T,
	expectG lock.Granularity,
	expectValues []T,
	expectRangeValues []T,
	expectLockTableValues []T,
	fn func(*types.Packer, T),
	filter RowsFilter,
	filterCols []int32,
	filterAll bool) {
	runFetchRowsTestWithAppendFunc(
		t,
		tp,
		values,
		expectG,
		expectValues,
		expectRangeValues,
		expectLockTableValues,
		fn,
		func(vec *vector.Vector, mp *mpool.MPool) {
			require.NoError(t, vector.AppendFixedList(vec, values, nil, mp))
		},
		filter,
		filterCols,
		filterAll,
	)
}

func runFetchBytesRowsTest(
	t *testing.T,
	tp types.Type,
	values [][]byte,
	expectG lock.Granularity,
	expectValues [][]byte,
	expectRangeValues [][]byte,
	expectLockTableValues [][]byte,
	fn func(*types.Packer, []byte),
	filter RowsFilter,
	filterCols []int32) {
	runFetchRowsTestWithAppendFunc(
		t,
		tp,
		values,
		expectG,
		expectValues,
		expectRangeValues,
		expectLockTableValues,
		fn,
		func(vec *vector.Vector, mp *mpool.MPool) {
			for _, v := range values {
				require.NoError(t, vector.AppendBytes(vec, v[:], false, mp))
			}
		},
		filter,
		filterCols,
		false,
	)
}

func runFetchRowsTestWithAppendFunc[T any](
	t *testing.T,
	tp types.Type,
	values []T,
	expectG lock.Granularity,
	expectValues []T,
	expectRangeValues []T,
	expectLockTableValues []T,
	fn func(*types.Packer, T),
	appendFunc func(vec *vector.Vector, mp *mpool.MPool),
	filter RowsFilter,
	filterCols []int32,
	filterAll bool) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	vec := vector.NewVec(tp, mp)
	defer vec.Free(mp)
	appendFunc(vec, mp)

	packer := types.NewPacker()
	defer packer.Close()
	fetcher := GetFetchRowsFunc(tp)
	assertFN := func(values []T, rows [][]byte) {
		for idx, v := range values {
			packer.Reset()
			fn(packer, v)
			assert.Equal(t, packer.Bytes(), rows[idx])
		}
	}

	for _, limit := range []int{len(values), len(values) - 1} {
		ok, rows, g := fetcher(vec, packer, tp, limit, false, filter, filterCols)
		require.Equal(t, !filterAll, ok)
		if filterAll {
			require.Empty(t, rows)
			continue
		}
		want, granularity := expectValues, expectG
		if limit < len(values) {
			want = expectRangeValues
			if len(want) > 1 {
				granularity = lock.Granularity_Range
			}
		}
		require.Equal(t, granularity, g)
		require.Len(t, rows, len(want))
		assertFN(want, rows)
	}

	// lock table
	ok, rows, g := fetcher(vec, packer, tp, len(values), true, filter, filterCols)
	require.True(t, ok)
	assert.Equal(t, lock.Granularity_Range, g)
	require.Equal(t, 2, len(rows))
	assertFN(expectLockTableValues, rows)
}

func TestDecimal128(t *testing.T) {
	packer := types.NewPacker()
	decimal128Fn := func(v types.Decimal128) []byte {
		packer.Reset()
		packer.EncodeDecimal128(v)
		return packer.Bytes()
	}
	max128, _, _ := types.Parse128("99999999999999999999999999999999999999")
	minDecimal128 := decimal128Fn(max128.Minus())
	maxDecimal128 := decimal128Fn(max128)
	assert.True(t, bytes.Compare(minDecimal128, maxDecimal128) < 0)
}

func TestFetchRowsSkipsConstNull(t *testing.T) {
	mp := mpool.MustNew("test")
	vec := vector.NewConstNull(types.T_uint64.ToType(), 1, mp)
	defer vec.Free(mp)

	fetcher := GetFetchRowsFunc(types.T_uint64.ToType())
	ok, rows, granularity := fetcher(vec, types.NewPacker(), types.T_uint64.ToType(), 1, false, nil, nil)
	require.False(t, ok)
	require.Empty(t, rows)
	require.Equal(t, lock.Granularity_Row, granularity)

	ok, rows, granularity = fetcher(vec, types.NewPacker(), types.T_uint64.ToType(), 1, true, nil, nil)
	require.True(t, ok)
	require.Len(t, rows, 2)
	require.Equal(t, lock.Granularity_Range, granularity)
}

func TestSupportsTotalLockTableRange(t *testing.T) {
	require.True(t, SupportsTotalLockTableRange(types.T_uint32.ToType()))
	require.True(t, SupportsTotalLockTableRange(types.T_varchar.ToType()))
	require.True(t, SupportsTotalLockTableRange(types.T_float32.ToType()))
	require.True(t, SupportsTotalLockTableRange(types.T_float64.ToType()))
	require.False(t, SupportsTotalLockTableRange(types.T_blob.ToType()))
	for oid := 0; oid <= math.MaxUint8; oid++ {
		typ := types.Type{Oid: types.T(oid)}
		want := getFetchRowsFunc(typ) != nil
		require.Equalf(t, want, SupportsTotalLockTableRange(typ),
			"logical-plan admission drifted from lockop support for oid %d", oid)
	}
	require.NotPanics(t, func() { GetFetchRowsFunc(types.T_uint32.ToType()) })
	require.Panics(t, func() { GetFetchRowsFunc(types.T_blob.ToType()) })
}

func TestFetchFloat32RowsUsesPackedKeyOrder(t *testing.T) {
	positiveNaN := math.Float32frombits(0x7fc00001)
	negativeNaN := math.Float32frombits(0xffc00001)
	values := []float32{
		positiveNaN,
		0,
		negativeNaN,
		float32(math.Inf(1)),
		float32(math.Inf(-1)),
		math.Float32frombits(1),
		math.Float32frombits(0x80000000),
	}
	runFetchRowsTest(
		t,
		types.T_float32.ToType(),
		values,
		lock.Granularity_Row,
		values,
		[]float32{negativeNaN, positiveNaN},
		[]float32{
			math.Float32frombits(math.MaxUint32),
			math.Float32frombits(math.MaxInt32),
		},
		func(packer *types.Packer, v float32) {
			packer.EncodeFloat32(v)
		},
		nil,
		nil,
		false,
	)
}

func TestFetchFloat64RowsUsesPackedKeyOrder(t *testing.T) {
	positiveNaN := math.Float64frombits(0x7ff8000000000001)
	negativeNaN := math.Float64frombits(0xfff8000000000001)
	values := []float64{
		positiveNaN,
		0,
		negativeNaN,
		math.Inf(1),
		math.Inf(-1),
		math.Float64frombits(1),
		math.Float64frombits(0x8000000000000000),
	}
	runFetchRowsTest(
		t,
		types.T_float64.ToType(),
		values,
		lock.Granularity_Row,
		values,
		[]float64{negativeNaN, positiveNaN},
		[]float64{
			math.Float64frombits(math.MaxUint64),
			math.Float64frombits(math.MaxInt64),
		},
		func(packer *types.Packer, v float64) {
			packer.EncodeFloat64(v)
		},
		nil,
		nil,
		false,
	)
}

func TestFetchFloatLockTableRangesCoverEveryEncodedPayload(t *testing.T) {
	tests := []struct {
		name         string
		typ          types.Type
		payloadBytes int
		encodeZero   func(*types.Packer)
	}{
		{
			name:         "float32",
			typ:          types.T_float32.ToType(),
			payloadBytes: 4,
			encodeZero: func(packer *types.Packer) {
				packer.EncodeFloat32(0)
			},
		},
		{
			name:         "float64",
			typ:          types.T_float64.ToType(),
			payloadBytes: 8,
			encodeZero: func(packer *types.Packer) {
				packer.EncodeFloat64(0)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			packer := types.NewPacker()
			defer packer.Close()
			test.encodeZero(packer)
			zeroKey := packer.Bytes()
			require.Len(t, zeroKey, test.payloadBytes+1)

			ok, rows, granularity := GetFetchRowsFunc(test.typ)(
				nil, packer, test.typ, 0, true, nil, nil)
			require.True(t, ok)
			require.Equal(t, lock.Granularity_Range, granularity)
			require.Len(t, rows, 2)

			wantMin := make([]byte, len(zeroKey))
			wantMin[0] = zeroKey[0]
			wantMax := bytes.Repeat([]byte{math.MaxUint8}, len(zeroKey))
			wantMax[0] = zeroKey[0]
			require.Equal(t, wantMin, rows[0])
			require.Equal(t, wantMax, rows[1])
		})
	}
}

func TestFetchRowsSkipsPartialNull(t *testing.T) {
	mp := mpool.MustNew("test")

	fixed := vector.NewVec(types.T_uint64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(fixed, uint64(0), true, mp))
	require.NoError(t, vector.AppendFixed(fixed, uint64(0), false, mp))
	require.NoError(t, vector.AppendFixed(fixed, uint64(1), false, mp))
	defer fixed.Free(mp)
	fetcher := GetFetchRowsFunc(types.T_uint64.ToType())
	packer := types.NewPacker()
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

	text := vector.NewVec(types.T_varchar.ToType(), mp)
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

func TestDecimal256(t *testing.T) {
	packer := types.NewPacker()
	decimal256Fn := func(v types.Decimal256) []byte {
		packer.Reset()
		packer.EncodeDecimal256(v)
		return packer.Bytes()
	}
	max256 := maxDecimal256Value()
	minDecimal256 := decimal256Fn(max256.Minus())
	maxDecimal256 := decimal256Fn(max256)
	assert.True(t, bytes.Compare(minDecimal256, maxDecimal256) < 0)
}

func TestFetchConstantPartitionKeys(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	p := types.NewPacker()
	defer p.Close()
	fixed, err := vector.NewConstFixed(types.T_int64.ToType(), int64(73), 3, mp)
	require.NoError(t, err)
	defer fixed.Free(mp)
	str, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("constant"), 3, mp)
	require.NoError(t, err)
	defer str.Free(mp)
	for _, v := range []*vector.Vector{fixed, str} {
		tp := *v.GetType()
		fetch := GetFetchRowsFunc(tp)
		for _, limit := range []int{1, 3} {
			t.Run(fmt.Sprintf("%s/limit=%d", tp, limit), func(t *testing.T) {
				filter := getRowsFilter(2, []uint64{1, 2})
				for _, cols := range [][]int32{{0, 0, 0}, {0, 1, 1}, {1, 1, 1}, {0, 0, 1}, {0, 1, 0}, {1, 0, 0}} {
					ok, keys, g := fetch(v, p, tp, limit, false, filter, cols)
					require.Equal(t, lock.Granularity_Row, g)
					if !slices.Contains(cols, int32(1)) {
						require.False(t, ok)
						require.Empty(t, keys)
						continue
					}
					require.True(t, ok)
					p.Reset()
					if v == fixed {
						p.EncodeInt64(73)
					} else {
						p.EncodeStringType([]byte("constant"))
					}
					require.Equal(t, [][]byte{p.Bytes()}, keys)
				}
			})
		}
	}
}
