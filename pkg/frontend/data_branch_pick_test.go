// Copyright 2025 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"encoding/hex"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	tree "github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/stretchr/testify/require"
)

func TestValidateBetweenSnapshotRange(t *testing.T) {
	tests := []struct {
		name    string
		from    *types.TS
		to      *types.TS
		wantErr string
	}{
		{
			name: "forward physical range",
			from: types.BuildTSForTest(1, 0),
			to:   types.BuildTSForTest(2, 0),
		},
		{
			name: "equal range",
			from: types.BuildTSForTest(1, 1),
			to:   types.BuildTSForTest(1, 1),
		},
		{
			name:    "reversed physical range",
			from:    types.BuildTSForTest(2, 0),
			to:      types.BuildTSForTest(1, 0),
			wantErr: "start snapshot 'from' is later than end snapshot 'to'",
		},
		{
			name:    "reversed logical range",
			from:    types.BuildTSForTest(1, 2),
			to:      types.BuildTSForTest(1, 1),
			wantErr: "start snapshot 'from' is later than end snapshot 'to'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateBetweenSnapshotRange("from", "to", tt.from, tt.to)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestResolveBetweenSnapshotsReversedRange(t *testing.T) {
	earlyTS := types.BuildTSForTest(1, 0).ToTimestamp()
	lateTS := types.BuildTSForTest(2, 0).ToTimestamp()
	snapshots := map[string]*pbplan.Snapshot{
		"early": {TS: &earlyTS},
		"late":  {TS: &lateTS},
	}
	originalResolver := resolveSnapshotForBetween
	resolveSnapshotForBetween = func(_ *Session, atTs *tree.AtTimeStamp) (*pbplan.Snapshot, error) {
		return snapshots[atTs.SnapshotName], nil
	}
	t.Cleanup(func() {
		resolveSnapshotForBetween = originalResolver
	})

	from, to, err := resolveBetweenSnapshots(nil, "late", "early")

	require.Nil(t, from)
	require.Nil(t, to)
	require.ErrorContains(t, err, "start snapshot 'late' is later than end snapshot 'early'")
}

func TestSegmentBuilder_SingleValue(t *testing.T) {
	pkType := types.T_int32.ToType()
	sb := newSegmentBuilder(pkType)

	v := int32(42)
	sb.observe(types.EncodeInt32(&v))

	segments := sb.finalize()
	require.Len(t, segments, 1)

	zm := index.ZM(segments[0])
	require.True(t, zm.IsInited())
	require.Equal(t, types.T_int32, zm.GetType())
}

func TestSegmentBuilder_ConsecutiveValues_SingleSegment(t *testing.T) {
	// 1, 2, 3, ..., 10 — all close together, should be one segment.
	pkType := types.T_int64.ToType()
	sb := newSegmentBuilder(pkType)

	for i := int64(1); i <= 10; i++ {
		sb.observe(types.EncodeInt64(&i))
	}

	segments := sb.finalize()
	require.Len(t, segments, 1)

	zm := index.ZM(segments[0])
	min := types.DecodeInt64(zm.GetMinBuf())
	max := types.DecodeInt64(zm.GetMaxBuf())
	require.Equal(t, int64(1), min)
	require.Equal(t, int64(10), max)
}

func TestSegmentBuilder_LargeGap_SplitsSegment(t *testing.T) {
	// Values: 1, 2, 3, 4, 5, 1000000, 1000001, 1000002, 1000003, 1000004
	// The huge gap (5 → 1000000) should trigger a split after enough samples.
	pkType := types.T_int64.ToType()
	sb := newSegmentBuilder(pkType)

	// First cluster: 1-5
	for i := int64(1); i <= 5; i++ {
		sb.observe(types.EncodeInt64(&i))
	}
	// Second cluster: 1000000-1000004
	for i := int64(1000000); i <= 1000004; i++ {
		sb.observe(types.EncodeInt64(&i))
	}

	segments := sb.finalize()
	require.Equal(t, 2, len(segments), "expected 2 segments for 2 clusters")

	// Segment 0: [1, 5]
	zm0 := index.ZM(segments[0])
	require.Equal(t, int64(1), types.DecodeInt64(zm0.GetMinBuf()))
	require.Equal(t, int64(5), types.DecodeInt64(zm0.GetMaxBuf()))

	// Segment 1: [1000000, 1000004]
	zm1 := index.ZM(segments[1])
	require.Equal(t, int64(1000000), types.DecodeInt64(zm1.GetMinBuf()))
	require.Equal(t, int64(1000004), types.DecodeInt64(zm1.GetMaxBuf()))
}

func TestSegmentBuilder_LargeGapResetsGapStatistics(t *testing.T) {
	pkType := types.T_int64.ToType()
	sb := newSegmentBuilder(pkType)

	for _, value := range []int64{
		1, 2, 3, 4, 5,
		1000000, 1000100, 1000200, 1000300, 1000400,
	} {
		sb.observe(types.EncodeInt64(&value))
	}

	segments := sb.finalize()
	require.Len(t, segments, 2)

	first := index.ZM(segments[0])
	require.Equal(t, int64(1), types.DecodeInt64(first.GetMinBuf()))
	require.Equal(t, int64(5), types.DecodeInt64(first.GetMaxBuf()))

	second := index.ZM(segments[1])
	require.Equal(t, int64(1000000), types.DecodeInt64(second.GetMinBuf()))
	require.Equal(t, int64(1000400), types.DecodeInt64(second.GetMaxBuf()))
}

func TestSegmentBuilder_StringType_CountBased(t *testing.T) {
	// String types use count-based splitting (maxSegmentSize cap).
	// With only a few values, should be one segment.
	pkType := types.T_varchar.ToType()
	sb := newSegmentBuilder(pkType)

	sb.observe([]byte("apple"))
	sb.observe([]byte("banana"))
	sb.observe([]byte("cherry"))
	sb.observe([]byte("date"))

	segments := sb.finalize()
	require.Len(t, segments, 1)

	zm := index.ZM(segments[0])
	require.Equal(t, types.T_varchar, zm.GetType())
}

func TestBuildSegmentsFromSortedVec_Int32(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_int32.ToType()
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	// Add values: 10, 20, 30 (already sorted, close together).
	for _, v := range []int32{10, 20, 30} {
		require.NoError(t, vector.AppendFixed(vec, v, false, mp))
	}

	segments := buildSegmentsFromSortedVec(vec, pkType)
	require.NotEmpty(t, segments)

	// All values are close → single segment.
	// (minGapSample=4 means gap-based splitting needs at least 4 gaps,
	// but we only have 2 gaps, so no splitting occurs.)
	require.Len(t, segments, 1)
}

func TestBuildSegmentsFromSortedVec_Empty(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_int64.ToType()
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	segments := buildSegmentsFromSortedVec(vec, pkType)
	require.Nil(t, segments)
}

func TestBuildPKFilterFromVec_ProducesValidFilter(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_int64.ToType()
	vec := vector.NewVec(pkType, mp)

	// Two clusters: [1..5] and [1000..1005]
	for i := int64(1); i <= 5; i++ {
		require.NoError(t, vector.AppendFixed(vec, i, false, mp))
	}
	for i := int64(1000); i <= 1005; i++ {
		require.NoError(t, vector.AppendFixed(vec, i, false, mp))
	}

	pkFilter := buildPKFilterFromVec(vec, pkType, 0)
	// vec is NOT freed inside buildPKFilterFromVec — caller is responsible.
	vec.Free(mp)

	require.NotNil(t, pkFilter)
	require.NotEmpty(t, pkFilter.Segments)
	require.Equal(t, 0, pkFilter.PrimarySeqnum)
}

func TestBuildPKFilterFromVec_NilVec(t *testing.T) {
	pkFilter := buildPKFilterFromVec(nil, types.T_int32.ToType(), 0)
	require.Nil(t, pkFilter)
}

func TestNumericGap_Int64(t *testing.T) {
	pkType := types.T_int64.ToType()
	a := int64(10)
	b := int64(50)
	gap := numericGap(types.EncodeInt64(&a), types.EncodeInt64(&b), pkType)
	require.InDelta(t, 40.0, gap, 0.001)
}

func TestNumericGap_Uint32(t *testing.T) {
	pkType := types.T_uint32.ToType()
	a := uint32(100)
	b := uint32(300)
	gap := numericGap(types.EncodeUint32(&a), types.EncodeUint32(&b), pkType)
	require.InDelta(t, 200.0, gap, 0.001)
}

func TestNumericGap_AllTypes(t *testing.T) {
	tests := []struct {
		name   string
		oid    types.T
		pkType types.Type // if Oid==0, uses oid.ToType()
		encode func() ([]byte, []byte)
		expect float64
	}{
		{"int8", types.T_int8, types.Type{}, func() ([]byte, []byte) {
			a, b := int8(10), int8(30)
			return types.EncodeInt8(&a), types.EncodeInt8(&b)
		}, 20.0},
		{"int16", types.T_int16, types.Type{}, func() ([]byte, []byte) {
			a, b := int16(100), int16(500)
			return types.EncodeInt16(&a), types.EncodeInt16(&b)
		}, 400.0},
		{"int32", types.T_int32, types.Type{}, func() ([]byte, []byte) {
			a, b := int32(10), int32(60)
			return types.EncodeInt32(&a), types.EncodeInt32(&b)
		}, 50.0},
		{"uint8", types.T_uint8, types.Type{}, func() ([]byte, []byte) {
			a, b := uint8(5), uint8(55)
			return types.EncodeUint8(&a), types.EncodeUint8(&b)
		}, 50.0},
		{"uint8_reverse", types.T_uint8, types.Type{}, func() ([]byte, []byte) {
			a, b := uint8(55), uint8(5)
			return types.EncodeUint8(&a), types.EncodeUint8(&b)
		}, 50.0},
		{"uint16", types.T_uint16, types.Type{}, func() ([]byte, []byte) {
			a, b := uint16(100), uint16(600)
			return types.EncodeUint16(&a), types.EncodeUint16(&b)
		}, 500.0},
		{"uint16_reverse", types.T_uint16, types.Type{}, func() ([]byte, []byte) {
			a, b := uint16(600), uint16(100)
			return types.EncodeUint16(&a), types.EncodeUint16(&b)
		}, 500.0},
		{"uint64", types.T_uint64, types.Type{}, func() ([]byte, []byte) {
			a, b := uint64(1000), uint64(2000)
			return types.EncodeUint64(&a), types.EncodeUint64(&b)
		}, 1000.0},
		{"uint64_reverse", types.T_uint64, types.Type{}, func() ([]byte, []byte) {
			a, b := uint64(2000), uint64(1000)
			return types.EncodeUint64(&a), types.EncodeUint64(&b)
		}, 1000.0},
		{"float32", types.T_float32, types.Type{}, func() ([]byte, []byte) {
			a, b := float32(1.5), float32(3.5)
			return types.EncodeFloat32(&a), types.EncodeFloat32(&b)
		}, 2.0},
		{"float64", types.T_float64, types.Type{}, func() ([]byte, []byte) {
			a, b := float64(10.0), float64(25.0)
			return types.EncodeFloat64(&a), types.EncodeFloat64(&b)
		}, 15.0},
		{"decimal64", types.T_decimal64, types.New(types.T_decimal64, 10, 2), func() ([]byte, []byte) {
			a, _ := types.ParseDecimal64("10.50", 10, 2)
			b, _ := types.ParseDecimal64("20.50", 10, 2)
			return types.EncodeDecimal64(&a), types.EncodeDecimal64(&b)
		}, 10.0},
		{"decimal128", types.T_decimal128, types.New(types.T_decimal128, 20, 2), func() ([]byte, []byte) {
			a, _ := types.ParseDecimal128("100.25", 20, 2)
			b, _ := types.ParseDecimal128("200.75", 20, 2)
			return types.EncodeDecimal128(&a), types.EncodeDecimal128(&b)
		}, 100.50},
		{"decimal256", types.T_decimal256, types.New(types.T_decimal256, 39, 4), func() ([]byte, []byte) {
			a, _ := types.ParseDecimal256("1234567890123456789012345678901230.0001", 39, 4)
			b, _ := types.ParseDecimal256("1234567890123456789012345678901232.0001", 39, 4)
			return types.EncodeDecimal256(&a), types.EncodeDecimal256(&b)
		}, 2.0},
		{"varchar_returns_zero", types.T_varchar, types.Type{}, func() ([]byte, []byte) {
			return []byte("aaa"), []byte("zzz")
		}, 0.0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pkType := tt.pkType
			if pkType.Oid == 0 {
				pkType = tt.oid.ToType()
			}
			a, b := tt.encode()
			gap := numericGap(a, b, pkType)
			require.InDelta(t, tt.expect, gap, 0.01)
		})
	}
}

func TestIsNumericType(t *testing.T) {
	numeric := []types.T{
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
	}
	for _, oid := range numeric {
		require.True(t, isNumericType(oid), "expected numeric: %s", oid)
	}
	nonNumeric := []types.T{types.T_varchar, types.T_char, types.T_date, types.T_bool}
	for _, oid := range nonNumeric {
		require.False(t, isNumericType(oid), "expected non-numeric: %s", oid)
	}
}

func TestUnescapeMySQLString(t *testing.T) {
	tests := []struct {
		name   string
		input  string
		expect string
	}{
		{"no_escapes", "hello world", "hello world"},
		{"backslash_n", `hello\nworld`, "hello\nworld"},
		{"backslash_t", `col\tval`, "col\tval"},
		{"backslash_r", `line\rend`, "line\rend"},
		{"backslash_0", `null\0byte`, "null\x00byte"},
		{"backslash_b", `back\bspace`, "back\bspace"},
		{"backslash_Z", `ctrl\Zchar`, "ctrl\x1achar"},
		{"backslash_backslash", `path\\dir`, `path\dir`},
		{"backslash_quote", `it\'s`, `it's`},
		{"double_single_quote", "it''s", "it's"},
		{"mixed", `a\nb''c\\d`, "a\nb'c\\d"},
		{"empty", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.expect, unescapeMySQLString(tt.input))
		})
	}
}

func TestAppendNumericStringToVec_AllTypes(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	tests := []struct {
		name   string
		pkType types.Type // explicit type (if Oid==0, uses oid.ToType())
		oid    types.T
		input  string
		verify func(*vector.Vector)
	}{
		{"bool_true", types.Type{}, types.T_bool, "true", func(v *vector.Vector) {
			require.True(t, vector.GetFixedAtNoTypeCheck[bool](v, 0))
		}},
		{"bool_numeric_false", types.Type{}, types.T_bool, "0", func(v *vector.Vector) {
			require.False(t, vector.GetFixedAtNoTypeCheck[bool](v, 0))
		}},
		{"bit", types.New(types.T_bit, 8, 0), types.T_bit, "255", func(v *vector.Vector) {
			require.Equal(t, uint64(255), vector.GetFixedAtNoTypeCheck[uint64](v, 0))
		}},
		{"int8", types.Type{}, types.T_int8, "42", func(v *vector.Vector) {
			require.Equal(t, int8(42), vector.GetFixedAtNoTypeCheck[int8](v, 0))
		}},
		{"int16", types.Type{}, types.T_int16, "-100", func(v *vector.Vector) {
			require.Equal(t, int16(-100), vector.GetFixedAtNoTypeCheck[int16](v, 0))
		}},
		{"int32", types.Type{}, types.T_int32, "999", func(v *vector.Vector) {
			require.Equal(t, int32(999), vector.GetFixedAtNoTypeCheck[int32](v, 0))
		}},
		{"int64", types.Type{}, types.T_int64, "123456789", func(v *vector.Vector) {
			require.Equal(t, int64(123456789), vector.GetFixedAtNoTypeCheck[int64](v, 0))
		}},
		{"uint8", types.Type{}, types.T_uint8, "200", func(v *vector.Vector) {
			require.Equal(t, uint8(200), vector.GetFixedAtNoTypeCheck[uint8](v, 0))
		}},
		{"uint16", types.Type{}, types.T_uint16, "60000", func(v *vector.Vector) {
			require.Equal(t, uint16(60000), vector.GetFixedAtNoTypeCheck[uint16](v, 0))
		}},
		{"uint32", types.Type{}, types.T_uint32, "4000000", func(v *vector.Vector) {
			require.Equal(t, uint32(4000000), vector.GetFixedAtNoTypeCheck[uint32](v, 0))
		}},
		{"uint64", types.Type{}, types.T_uint64, "18000000000", func(v *vector.Vector) {
			require.Equal(t, uint64(18000000000), vector.GetFixedAtNoTypeCheck[uint64](v, 0))
		}},
		{"float32", types.Type{}, types.T_float32, "3.14", func(v *vector.Vector) {
			require.InDelta(t, float32(3.14), vector.GetFixedAtNoTypeCheck[float32](v, 0), 0.001)
		}},
		{"float64", types.Type{}, types.T_float64, "2.71828", func(v *vector.Vector) {
			require.InDelta(t, 2.71828, vector.GetFixedAtNoTypeCheck[float64](v, 0), 0.00001)
		}},
		{"decimal64", types.New(types.T_decimal64, 10, 2), types.T_decimal64, "12.34", func(v *vector.Vector) {
			expected, _ := types.ParseDecimal64("12.34", 10, 2)
			require.Equal(t, expected, vector.MustFixedColNoTypeCheck[types.Decimal64](v)[0])
		}},
		{"decimal128", types.New(types.T_decimal128, 20, 2), types.T_decimal128, "56789.12", func(v *vector.Vector) {
			expected, _ := types.ParseDecimal128("56789.12", 20, 2)
			require.Equal(t, expected, vector.MustFixedColNoTypeCheck[types.Decimal128](v)[0])
		}},
		{"decimal256", types.New(types.T_decimal256, 39, 4), types.T_decimal256, "1234567890123456789012345678901234.5678", func(v *vector.Vector) {
			expected, _ := types.ParseDecimal256("1234567890123456789012345678901234.5678", 39, 4)
			require.Equal(t, expected, vector.MustFixedColNoTypeCheck[types.Decimal256](v)[0])
		}},
		{"year", types.Type{}, types.T_year, "2024", func(v *vector.Vector) {
			require.Equal(t, types.MoYear(2024), vector.GetFixedAtNoTypeCheck[types.MoYear](v, 0))
		}},
		{"varchar", types.Type{}, types.T_varchar, "hello", func(v *vector.Vector) {
			require.Equal(t, []byte("hello"), v.GetBytesAt(0))
		}},
		{"char", types.Type{}, types.T_char, "world", func(v *vector.Vector) {
			require.Equal(t, []byte("world"), v.GetBytesAt(0))
		}},
		{"text", types.Type{}, types.T_text, "long text", func(v *vector.Vector) {
			require.Equal(t, []byte("long text"), v.GetBytesAt(0))
		}},
		{"blob", types.Type{}, types.T_blob, "binary", func(v *vector.Vector) {
			require.Equal(t, []byte("binary"), v.GetBytesAt(0))
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pkType := tt.pkType
			if pkType.Oid == 0 {
				pkType = tt.oid.ToType()
			}
			vec := vector.NewVec(pkType, mp)
			defer vec.Free(mp)

			err := appendNumericStringToVec(vec, tt.input, pkType, time.UTC, mp)
			require.NoError(t, err)
			require.Equal(t, 1, vec.Length())
			tt.verify(vec)
		})
	}
}

func TestAppendNumericStringToVec_BitOutOfRange(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.New(types.T_bit, 8, 0)
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	err = appendNumericStringToVec(vec, "256", pkType, time.UTC, mp)
	require.Error(t, err)
	require.Contains(t, err.Error(), "bit(8)")
}

func TestAppendNumericStringToVec_UnsupportedType(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_json.ToType()
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	err = appendNumericStringToVec(vec, "123", pkType, time.UTC, mp)
	require.Error(t, err)
	require.Contains(t, err.Error(), "unsupported PK type")
}

func TestAppendNumericStringToVec_ParseError(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_int32.ToType()
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	err = appendNumericStringToVec(vec, "not_a_number", pkType, time.UTC, mp)
	require.Error(t, err)
}

func TestAppendExprToVec_StrVal(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_varchar.ToType()
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	expr := tree.NewStrVal("test_value")
	err = appendExprToVec(vec, expr, pkType, time.UTC, mp)
	require.NoError(t, err)
	require.Equal(t, 1, vec.Length())
	require.Equal(t, []byte("test_value"), vec.GetBytesAt(0))
}

func TestAppendExprToVecWithPrepareParams(t *testing.T) {
	newVector := func(t *testing.T, values []string, null bool) (*mpool.MPool, *vector.Vector) {
		t.Helper()
		mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
		require.NoError(t, err)
		params := vector.NewVec(types.T_text.ToType(), mp)
		for _, value := range values {
			require.NoError(t, vector.AppendBytes(params, []byte(value), null, mp))
		}
		return mp, params
	}

	t.Run("converts prepared value", func(t *testing.T) {
		mp, params := newVector(t, []string{"42"}, false)
		defer mp.Free(nil)
		defer params.Free(mp)

		vec := vector.NewVec(types.T_int32.ToType(), mp)
		defer vec.Free(mp)
		expr := tree.NewParentExpr(tree.NewParamExpr(1))
		require.NoError(t, appendExprToVecWithPrepareParams(
			vec, expr, *vec.GetType(), time.UTC, mp, params))
		require.Equal(t, []int32{42}, vector.MustFixedColNoTypeCheck[int32](vec))
	})

	for _, tc := range []struct {
		name   string
		values []string
		null   bool
		offset int
		want   string
	}{
		{name: "missing execution values", offset: 1, want: "has no execution value"},
		{name: "parameter out of range", values: []string{"1"}, offset: 2, want: "out of range"},
		{name: "null parameter", values: []string{""}, null: true, offset: 1, want: "must not be NULL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp, params := newVector(t, tc.values, tc.null)
			defer mp.Free(nil)
			defer params.Free(mp)

			vec := vector.NewVec(types.T_int32.ToType(), mp)
			defer vec.Free(mp)
			if tc.name == "missing execution values" {
				params = nil
			}
			err := appendExprToVecWithPrepareParams(
				vec, tree.NewParamExpr(tc.offset), *vec.GetType(), time.UTC, mp, params)
			require.ErrorContains(t, err, tc.want)
			require.Zero(t, vec.Length())
		})
	}
}

func TestAppendExprToVec_BoolLiteral(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_bool.ToType()
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	expr := tree.NewNumVal(true, "true", false, tree.P_bool)
	err = appendExprToVec(vec, expr, pkType, time.UTC, mp)
	require.NoError(t, err)
	require.True(t, vector.GetFixedAtNoTypeCheck[bool](vec, 0))
}

func TestAppendExprToVec_BitLiteral(t *testing.T) {
	tests := []struct {
		name    string
		literal string
		pkType  types.Type
		want    uint64
		wantErr string
	}{
		{name: "bit8 empty", literal: "b''", pkType: types.New(types.T_bit, 8, 0), want: 0},
		{name: "bit8 zero", literal: "b'00000000'", pkType: types.New(types.T_bit, 8, 0), want: 0},
		{name: "bit8 one", literal: "b'00000001'", pkType: types.New(types.T_bit, 8, 0), want: 1},
		{name: "bit8 uppercase prefix", literal: "B'10000000'", pkType: types.New(types.T_bit, 8, 0), want: 128},
		{name: "bit8 maximum", literal: "b'11111111'", pkType: types.New(types.T_bit, 8, 0), want: math.MaxUint8},
		{name: "bit64 maximum", literal: "b'1111111111111111111111111111111111111111111111111111111111111111'", pkType: types.New(types.T_bit, 64, 0), want: math.MaxUint64},
		{name: "bit8 overflow", literal: "b'100000000'", pkType: types.New(types.T_bit, 8, 0), wantErr: "out of range"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmtNode, err := parsers.ParseOne(
				context.Background(),
				dialect.MYSQL,
				"data branch pick src into dst keys("+tc.literal+")",
				1,
			)
			require.NoError(t, err)
			stmt := stmtNode.(*tree.DataBranchPick)
			require.Len(t, stmt.Keys.KeyExprs, 1)
			num, ok := stmt.Keys.KeyExprs[0].(*tree.NumVal)
			require.True(t, ok)
			require.Equal(t, tree.P_bit, num.ValType)

			mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
			require.NoError(t, err)
			defer mp.Free(nil)
			vec := vector.NewVec(tc.pkType, mp)
			defer vec.Free(mp)

			err = appendExprToVec(vec, num, tc.pkType, time.UTC, mp)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Zero(t, vec.Length())
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, vec.Length())
			require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[uint64](vec, 0))
		})
	}
}

func TestAppendExprToVec_UnaryBitLiteral(t *testing.T) {
	tests := []struct {
		name    string
		literal string
		want    uint64
		wantErr string
	}{
		{name: "unary plus", literal: "+b'1'", want: 1},
		{name: "unary minus", literal: "-b'1'", wantErr: "out of range"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmtNode, err := parsers.ParseOne(
				context.Background(),
				dialect.MYSQL,
				"data branch pick src into dst keys("+tc.literal+")",
				1,
			)
			require.NoError(t, err)
			stmt := stmtNode.(*tree.DataBranchPick)
			require.Len(t, stmt.Keys.KeyExprs, 1)
			unary, ok := stmt.Keys.KeyExprs[0].(*tree.UnaryExpr)
			require.True(t, ok)
			num, ok := unary.Expr.(*tree.NumVal)
			require.True(t, ok)
			require.Equal(t, tree.P_bit, num.ValType)

			mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
			require.NoError(t, err)
			defer mp.Free(nil)
			pkType := types.New(types.T_bit, 8, 0)
			vec := vector.NewVec(pkType, mp)
			defer vec.Free(mp)

			err = appendExprToVec(vec, unary, pkType, time.UTC, mp)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Zero(t, vec.Length())
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, vec.Length())
			require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[uint64](vec, 0))
		})
	}
}

func TestAppendExprToVec_ParenthesizedBitLiteral(t *testing.T) {
	tests := []struct {
		name    string
		literal string
		want    uint64
		wantErr string
	}{
		{name: "direct", literal: "(b'1')", want: 1},
		{name: "parenthesized unary operand", literal: "+(b'1')", want: 1},
		{name: "parenthesized unary expression", literal: "(+b'1')", want: 1},
		{name: "nested", literal: "((+((b'1'))))", want: 1},
		{name: "negative", literal: "(-(b'1'))", wantErr: "out of range"},
		{name: "non literal", literal: "(b'1' + 0)", wantErr: "unsupported expression type"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmtNode, err := parsers.ParseOne(
				context.Background(),
				dialect.MYSQL,
				"data branch pick src into dst keys("+tc.literal+")",
				1,
			)
			require.NoError(t, err)
			stmt := stmtNode.(*tree.DataBranchPick)
			require.Len(t, stmt.Keys.KeyExprs, 1)

			mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
			require.NoError(t, err)
			defer mp.Free(nil)
			pkType := types.New(types.T_bit, 8, 0)
			vec := vector.NewVec(pkType, mp)
			defer vec.Free(mp)

			err = appendExprToVec(vec, stmt.Keys.KeyExprs[0], pkType, time.UTC, mp)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Zero(t, vec.Length())
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, vec.Length())
			require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[uint64](vec, 0))
		})
	}
}

func TestAppendExprToVec_InvalidBitLiteralAST(t *testing.T) {
	tests := []string{
		"",
		"0",
		"0x1",
		"0b102",
	}

	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.New(types.T_bit, 8, 0)
	for _, literal := range tests {
		t.Run(literal, func(t *testing.T) {
			vec := vector.NewVec(pkType, mp)
			defer vec.Free(mp)

			num := tree.NewNumVal(literal, literal, false, tree.P_bit)
			err := appendExprToVec(vec, num, pkType, time.UTC, mp)
			require.ErrorContains(t, err, "invalid bit literal")
			require.Zero(t, vec.Length())
		})
	}
}

func TestAppendExprToVec_IntegerPKNumericLiteralForms(t *testing.T) {
	stmtNode, err := parsers.ParseOne(
		context.Background(),
		dialect.MYSQL,
		"data branch pick src into dst keys(0x2, 3e0, -4e0, +5e0, -0x6)",
		1,
	)
	require.NoError(t, err)

	stmt, ok := stmtNode.(*tree.DataBranchPick)
	require.True(t, ok)
	require.Len(t, stmt.Keys.KeyExprs, 5)

	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	vec := vector.NewVec(types.T_int32.ToType(), mp)
	defer vec.Free(mp)
	for _, expr := range stmt.Keys.KeyExprs {
		require.NoError(t, appendExprToVec(vec, expr, *vec.GetType(), time.UTC, mp))
	}
	require.Equal(t, []int32{2, 3, -4, 5, -6}, vector.MustFixedColNoTypeCheck[int32](vec))
}

// pickBinaryKeyExprs parses a real "data branch pick src into dst keys(...)"
// statement so a fixture exercises the parser's actual literal categories
// (P_char, P_hexnum, P_ScoreBinaryHexnum, ...), not hand-built AST nodes.
func pickBinaryKeyExprs(t *testing.T, keysSQL string) []tree.Expr {
	t.Helper()
	stmtNode, err := parsers.ParseOne(
		context.Background(),
		dialect.MYSQL,
		"data branch pick src into dst keys("+keysSQL+")",
		1,
	)
	require.NoError(t, err)
	stmt, ok := stmtNode.(*tree.DataBranchPick)
	require.True(t, ok)
	require.NotNil(t, stmt.Keys)
	return stmt.Keys.KeyExprs
}

// requireBinaryKeys appends each KEYS expression to a fresh typed vector and
// compares every produced row, in pickup order, against an independent hex
// oracle.
func requireBinaryKeys(t *testing.T, pkType types.Type, keyExprs []tree.Expr, want []string) {
	t.Helper()
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)
	for _, expr := range keyExprs {
		require.NoError(t, appendExprToVec(vec, expr, pkType, time.UTC, mp))
	}
	require.Equal(t, len(want), vec.Length())
	for i, wantHex := range want {
		expected, decodeErr := hex.DecodeString(wantHex)
		require.NoError(t, decodeErr)
		require.Equal(t, expected, vec.GetBytesAt(i), "key %d", i)
	}
}

func TestAppendExprToVec_BinaryPKLiteralAndHexForms(t *testing.T) {
	// 'a', x'61' and 0x61 address the same stored 0x61 byte key while '0x61'
	// remains four ASCII bytes; NUL/multibyte literals keep their verbatim
	// bytes and BINARY(4) zero-pads to the declared width.
	keyExprs := pickBinaryKeyExprs(t, `'a', x'61', 0x61, '0x61', _binary '61', _binary x'61', 0x6, 'a\0b', '中', '', x''`)
	require.Equal(t, 11, len(keyExprs))
	requireBinaryKeys(t, types.New(types.T_binary, 4, 0), keyExprs, []string{
		"61000000", // 'a': zero-padded to BINARY(4)
		"61000000", // x'61': same key bytes as 'a'
		"61000000", // 0x61: plain-hex spelling of x'61'
		"30783631", // '0x61': plain string stays four ASCII bytes
		"36310000", // _binary '61': string introducer form, padded
		"61000000", // _binary x'61': hexadecimal introducer form
		"06000000", // 0x6: odd hex digits get a high zero nibble
		"61006200", // 'a\0b': embedded NUL is content, not padding
		"e4b8ad00", // '中': multibyte UTF-8 bytes padded by byte length
		"00000000", // '': empty string pads to the full width
		"00000000", // x'': empty hexadecimal literal pads to the full width
	})
}

func TestAppendExprToVec_VarbinaryPKLiteralForms(t *testing.T) {
	// VARBINARY keeps the original byte length: no padding, a trailing zero
	// byte is data, and hex-looking strings are never decoded a second time.
	keyExprs := pickBinaryKeyExprs(t, `'a', x'61', 0x6, '0x61', 'ab\0', '', x''`)
	require.Equal(t, 7, len(keyExprs))
	requireBinaryKeys(t, types.New(types.T_varbinary, 8, 0), keyExprs, []string{
		"61",       // 'a'
		"61",       // x'61'
		"06",       // 0x6
		"30783631", // '0x61': four ASCII bytes
		"616200",   // 'ab\0': trailing zero byte preserved, length 3
		"",         // '': raw empty key
		"",         // x'': raw empty key
	})
}

func TestAppendExprToVec_BinaryPKOverCapacityAndUnsupportedLiterals(t *testing.T) {
	tests := []struct {
		name    string
		keys    string
		wantErr string
	}{
		{"string over binary width", `'abcde'`, "range"},
		{"hex over binary width", `x'6161616161'`, "range"},
		{"signed unary on binary key", `-0x61`, "unary expression not supported"},
		{"integer literal", `1`, "is not a string or hexadecimal"},
		{"decimal literal", `1.5`, "is not a string or hexadecimal"},
		{"bit literal", `b'01'`, "is not a string or hexadecimal"},
		{"boolean literal", `true`, "is not a string or hexadecimal"},
		{"null literal", `null`, "is not a string or hexadecimal"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			keyExprs := pickBinaryKeyExprs(t, tc.keys)
			require.Equal(t, 1, len(keyExprs))

			pkType := types.New(types.T_binary, 4, 0)
			mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
			require.NoError(t, err)
			defer mp.Free(nil)

			vec := vector.NewVec(pkType, mp)
			defer vec.Free(mp)

			require.ErrorContains(t, appendExprToVec(vec, keyExprs[0], pkType, time.UTC, mp), tc.wantErr)

			// The failed conversion appended nothing, and the same vector
			// still serves a legal key afterwards.
			require.Zero(t, vec.Length())
			require.NoError(t, appendNumericStringToVec(vec, "a", pkType, time.UTC, mp))
			require.Equal(t, 1, vec.Length())
			require.Equal(t, []byte{'a', 0, 0, 0}, vec.GetBytesAt(0))
		})
	}

	// The shared converter serves string constants and prepare-parameter
	// bytes with the same capacity enforcement for VARBINARY.
	t.Run("varbinary over capacity via shared converter", func(t *testing.T) {
		pkType := types.New(types.T_varbinary, 3, 0)
		mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
		require.NoError(t, err)
		defer mp.Free(nil)

		vec := vector.NewVec(pkType, mp)
		defer vec.Free(mp)

		require.ErrorContains(t, appendNumericStringToVec(vec, "abcd", pkType, time.UTC, mp), "range")
		require.Zero(t, vec.Length())
		require.NoError(t, appendNumericStringToVec(vec, "ab", pkType, time.UTC, mp))
		require.Equal(t, []byte("ab"), vec.GetBytesAt(0))
	})
}

// TestAppendNumericStringToVec_BinaryWidthBoundaries pins the declared-width
// legality guard on the shared converter (string constants and prepare
// parameters): illegal metadata is rejected before any allocation, while
// legal extremes keep the assignment contract.
func TestAppendNumericStringToVec_BinaryWidthBoundaries(t *testing.T) {
	tests := []struct {
		name    string
		pkType  types.Type
		input   string
		wantHex string
		wantErr string
	}{
		{name: "binary negative width", pkType: types.New(types.T_binary, -1, 0), input: "a", wantErr: "invalid declared length"},
		{name: "binary width over limit", pkType: types.New(types.T_binary, types.MaxBinaryLen+1, 0), input: "a", wantErr: "invalid declared length"},
		{name: "binary width MaxInt32", pkType: types.New(types.T_binary, math.MaxInt32, 0), input: "a", wantErr: "invalid declared length"},
		{name: "varbinary negative width", pkType: types.New(types.T_varbinary, -1, 0), input: "a", wantErr: "invalid declared length"},
		{name: "varbinary width over limit", pkType: types.New(types.T_varbinary, types.MaxVarBinaryLen+1, 0), input: "a", wantErr: "invalid declared length"},
		{name: "binary legal maximum pads", pkType: types.New(types.T_binary, types.MaxBinaryLen, 0), input: "a",
			wantHex: "61" + strings.Repeat("00", types.MaxBinaryLen-1)},
		{name: "varbinary legal maximum keeps raw bytes", pkType: types.New(types.T_varbinary, types.MaxVarBinaryLen, 0), input: "a", wantHex: "61"},
		{name: "binary width zero accepts empty", pkType: types.New(types.T_binary, 0, 0), input: "", wantHex: ""},
		{name: "binary width zero rejects non-empty", pkType: types.New(types.T_binary, 0, 0), input: "a", wantErr: "range"},
		{name: "binary multibyte over capacity", pkType: types.New(types.T_binary, 2, 0), input: "中", wantErr: "range"},
		{name: "varbinary trailing NUL is content", pkType: types.New(types.T_varbinary, 4, 0), input: "a\x00", wantHex: "6100"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
			require.NoError(t, err)
			defer mp.Free(nil)

			vec := vector.NewVec(tc.pkType, mp)
			defer vec.Free(mp)

			appendErr := appendNumericStringToVec(vec, tc.input, tc.pkType, time.UTC, mp)
			if tc.wantErr != "" {
				require.ErrorContains(t, appendErr, tc.wantErr)
				require.Zero(t, vec.Length())
				return
			}
			require.NoError(t, appendErr)
			require.Equal(t, 1, vec.Length())
			expected, decodeErr := hex.DecodeString(tc.wantHex)
			require.NoError(t, decodeErr)
			require.Equal(t, expected, vec.GetBytesAt(0))
		})
	}
}

func TestAppendExprToVec_BinaryPKPreparedParams(t *testing.T) {
	// The SQL PREPARE and native COM_STMT prepared callers converge on the
	// same prepare-parameter vector: bound bytes participate verbatim, with
	// no second hexadecimal decoding.
	binaryType := types.New(types.T_binary, 4, 0)
	varbinaryType := types.New(types.T_varbinary, 8, 0)

	for _, tc := range []struct {
		name   string
		pkType types.Type
		values []string
		want   []string
	}{
		{name: "binary(4) pads bound bytes", pkType: binaryType,
			values: []string{"a", "0x61", "a\x00b", "\xff\x61", ""},
			want:   []string{"61000000", "30783631", "61006200", "ff610000", "00000000"}},
		{name: "varbinary(8) keeps raw length", pkType: varbinaryType,
			values: []string{"a", "ab\x00", "0x61", "\xff\xfe", ""},
			want:   []string{"61", "616200", "30783631", "fffe", ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
			require.NoError(t, err)
			defer mp.Free(nil)

			params := vector.NewVec(types.T_text.ToType(), mp)
			defer params.Free(mp)
			for _, value := range tc.values {
				require.NoError(t, vector.AppendBytes(params, []byte(value), false, mp))
			}

			vec := vector.NewVec(tc.pkType, mp)
			defer vec.Free(mp)
			for i := range tc.values {
				require.NoError(t, appendExprToVecWithPrepareParams(
					vec, tree.NewParamExpr(i+1), tc.pkType, time.UTC, mp, params))
			}
			require.Equal(t, len(tc.want), vec.Length())
			for i, wantHex := range tc.want {
				expected, decodeErr := hex.DecodeString(wantHex)
				require.NoError(t, decodeErr)
				require.Equal(t, expected, vec.GetBytesAt(i), "bound value %d", i)
			}
		})
	}

	t.Run("param errors leave the target vector untouched", func(t *testing.T) {
		pkType := binaryType
		mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
		require.NoError(t, err)
		defer mp.Free(nil)

		params := vector.NewVec(types.T_text.ToType(), mp)
		defer params.Free(mp)
		require.NoError(t, vector.AppendBytes(params, nil, true, mp))              // 1: NULL
		require.NoError(t, vector.AppendBytes(params, []byte("abcde"), false, mp)) // 2: over capacity
		require.NoError(t, vector.AppendBytes(params, []byte("a"), false, mp))     // 3: legal

		vec := vector.NewVec(pkType, mp)
		defer vec.Free(mp)

		require.ErrorContains(t, appendExprToVecWithPrepareParams(
			vec, tree.NewParamExpr(1), pkType, time.UTC, mp, params), "must not be NULL")
		require.Zero(t, vec.Length())

		require.ErrorContains(t, appendExprToVecWithPrepareParams(
			vec, tree.NewParamExpr(2), pkType, time.UTC, mp, params), "range")
		require.Zero(t, vec.Length())

		require.ErrorContains(t, appendExprToVecWithPrepareParams(
			vec, tree.NewParamExpr(1), pkType, time.UTC, mp, nil), "has no execution value")
		require.Zero(t, vec.Length())

		// Rejections never partially apply; the same vector and parameters
		// then serve a legal key.
		require.NoError(t, appendExprToVecWithPrepareParams(
			vec, tree.NewParamExpr(3), pkType, time.UTC, mp, params))
		require.Equal(t, 1, vec.Length())
		require.Equal(t, []byte{'a', 0, 0, 0}, vec.GetBytesAt(0))
	})
}

func TestAppendExprToVec_CompositeBinaryPKComponents(t *testing.T) {
	// Mirrors materializeCompositeValuesUnified: every tuple element flows
	// through the converter with its own column type, and the real serial()
	// encoding (already exercised by typed-subquery PICK) accepts the binary
	// component.
	keyExprs := pickBinaryKeyExprs(t, `(1, 'a'), (2, x'62'), (3, _binary '63')`)
	require.Len(t, keyExprs, 3)

	intType := types.T_int32.ToType()
	binType := types.New(types.T_binary, 2, 0)

	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	intVec := vector.NewVec(intType, mp)
	binVec := vector.NewVec(binType, mp)
	defer intVec.Free(mp)
	defer binVec.Free(mp)

	for _, expr := range keyExprs {
		tup, ok := expr.(*tree.Tuple)
		require.True(t, ok)
		require.Len(t, tup.Exprs, 2)
		require.NoError(t, appendExprToVec(intVec, tup.Exprs[0], intType, time.UTC, mp))
		require.NoError(t, appendExprToVec(binVec, tup.Exprs[1], binType, time.UTC, mp))
	}
	require.Equal(t, []int32{1, 2, 3}, vector.MustFixedColNoTypeCheck[int32](intVec))
	require.Equal(t, "6100", hex.EncodeToString(binVec.GetBytesAt(0))) // 'a': string zero-padded
	require.Equal(t, "6200", hex.EncodeToString(binVec.GetBytesAt(1))) // x'62': hex byte zero-padded
	require.Equal(t, "3633", hex.EncodeToString(binVec.GetBytesAt(2))) // _binary '63': ASCII digits are data

	// One serial()-encoded composite key per tuple.
	encodedVec := encodeCompositePK(t, mp, []*vector.Vector{intVec, binVec})
	defer encodedVec.Free(mp)
	require.Equal(t, 3, encodedVec.Length())
}

func TestAppendExprToVec_IntegerPKNumericLiteralBoundaries(t *testing.T) {
	tests := []struct {
		name    string
		literal string
		pkType  types.Type
		want    any
		wantErr string
	}{
		{name: "signed minimum", literal: "-1.28e2", pkType: types.T_int8.ToType(), want: int8(-128)},
		{name: "signed maximum", literal: "+1.27e2", pkType: types.T_int8.ToType(), want: int8(127)},
		{name: "unsigned negative zero", literal: "-0x0", pkType: types.T_uint8.ToType(), want: uint8(0)},
		{name: "unsigned maximum", literal: "0xffffffffffffffff", pkType: types.T_uint64.ToType(), want: uint64(math.MaxUint64)},
		{name: "fractional scientific", literal: "1.1e0", pkType: types.T_int32.ToType(), wantErr: "is not an integer"},
		{name: "signed underflow", literal: "-1.29e2", pkType: types.T_int8.ToType(), wantErr: "out of range"},
		{name: "signed overflow", literal: "1.28e2", pkType: types.T_int8.ToType(), wantErr: "out of range"},
		{name: "unsigned negative", literal: "-1e0", pkType: types.T_uint8.ToType(), wantErr: "invalid syntax"},
		{name: "unsigned overflow", literal: "0x100", pkType: types.T_uint8.ToType(), wantErr: "out of range"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmtNode, err := parsers.ParseOne(
				context.Background(),
				dialect.MYSQL,
				"data branch pick src into dst keys("+tc.literal+")",
				1,
			)
			require.NoError(t, err)
			stmt := stmtNode.(*tree.DataBranchPick)

			mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
			require.NoError(t, err)
			defer mp.Free(nil)
			vec := vector.NewVec(tc.pkType, mp)
			defer vec.Free(mp)

			err = appendExprToVec(vec, stmt.Keys.KeyExprs[0], tc.pkType, time.UTC, mp)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Zero(t, vec.Length())
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, vec.Length())
			switch want := tc.want.(type) {
			case int8:
				require.Equal(t, want, vector.GetFixedAtNoTypeCheck[int8](vec, 0))
			case uint8:
				require.Equal(t, want, vector.GetFixedAtNoTypeCheck[uint8](vec, 0))
			case uint64:
				require.Equal(t, want, vector.GetFixedAtNoTypeCheck[uint64](vec, 0))
			default:
				t.Fatalf("unsupported expected type %T", want)
			}
		})
	}
}

func TestAppendExprToVec_PreservesUnarySignForFloatPK(t *testing.T) {
	stmtNode, err := parsers.ParseOne(
		context.Background(),
		dialect.MYSQL,
		"data branch pick src into dst keys(-3e0)",
		1,
	)
	require.NoError(t, err)
	stmt := stmtNode.(*tree.DataBranchPick)

	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)
	pkType := types.T_float64.ToType()
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	require.NoError(t, appendExprToVec(vec, stmt.Keys.KeyExprs[0], pkType, time.UTC, mp))
	require.Equal(t, float64(-3), vector.GetFixedAtNoTypeCheck[float64](vec, 0))
}

func TestAppendExprToVec_UnaryMinus(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_int32.ToType()
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	num := tree.NewNumVal[int64](42, "42", false, tree.P_int64)
	expr := tree.NewUnaryExpr(tree.UNARY_MINUS, num)
	err = appendExprToVec(vec, expr, pkType, time.UTC, mp)
	require.NoError(t, err)
	require.Equal(t, 1, vec.Length())
	require.Equal(t, int32(-42), vector.GetFixedAtNoTypeCheck[int32](vec, 0))
}

func TestAppendExprToVec_UnaryPlus(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_int64.ToType()
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	num := tree.NewNumVal[int64](99, "99", false, tree.P_int64)
	expr := tree.NewUnaryExpr(tree.UNARY_PLUS, num)
	err = appendExprToVec(vec, expr, pkType, time.UTC, mp)
	require.NoError(t, err)
	require.Equal(t, int64(99), vector.GetFixedAtNoTypeCheck[int64](vec, 0))
}

func TestAppendExprToVec_UnsupportedExpr(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_int32.ToType()
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	expr := &tree.UnresolvedName{}
	err = appendExprToVec(vec, expr, pkType, time.UTC, mp)
	require.Error(t, err)
	require.Contains(t, err.Error(), "unsupported expression type")
}

func TestSegmentBuilder_HardCapSplit(t *testing.T) {
	// Verify that maxSegmentSize (8192) triggers a split even for
	// consecutive values.
	pkType := types.T_int64.ToType()
	sb := newSegmentBuilder(pkType)

	for i := int64(0); i < int64(maxSegmentSize+100); i++ {
		sb.observe(types.EncodeInt64(&i))
	}

	segments := sb.finalize()
	require.Equal(t, 2, len(segments), "expected 2 segments after exceeding maxSegmentSize")

	zm0 := index.ZM(segments[0])
	require.Equal(t, int64(0), types.DecodeInt64(zm0.GetMinBuf()))
	require.Equal(t, int64(maxSegmentSize-1), types.DecodeInt64(zm0.GetMaxBuf()))

	zm1 := index.ZM(segments[1])
	require.Equal(t, int64(maxSegmentSize), types.DecodeInt64(zm1.GetMinBuf()))
}

func TestSegmentBuilder_FlushEmpty(t *testing.T) {
	pkType := types.T_int32.ToType()
	sb := newSegmentBuilder(pkType)
	// Finalize without any observe calls.
	segments := sb.finalize()
	require.Nil(t, segments)
}

// ---------- End-to-end PK filter pruning tests ----------

// makeBlockZM builds a ZoneMap for the given int32 range [min, max].
func makeBlockZM(min, max int32) index.ZM {
	zm := index.NewZM(types.T_int32, 0)
	index.UpdateZM(zm, types.EncodeInt32(&min))
	index.UpdateZM(zm, types.EncodeInt32(&max))
	return zm
}

func makeBlockZMVarchar(min, max string) index.ZM {
	zm := index.NewZM(types.T_varchar, 0)
	index.UpdateZM(zm, []byte(min))
	index.UpdateZM(zm, []byte(max))
	return zm
}

// TestPKFilterPruning_SinglePK_Int32 verifies that buildPKFilterFromVec
// produces segments that correctly prune block ZoneMaps for single-column
// int32 primary keys.
func TestPKFilterPruning_SinglePK_Int32(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_int32.ToType()
	pkSeqnum := 0

	// Simulate KEYS (10, 20, 30, 50, 51, 52).
	vec := vector.NewVec(pkType, mp)
	for _, v := range []int32{10, 20, 30, 50, 51, 52} {
		require.NoError(t, vector.AppendFixed(vec, v, false, mp))
	}
	require.NoError(t, vec.InplaceSort(mp))

	pkFilter := buildPKFilterFromVec(vec, pkType, pkSeqnum)
	vec.Free(mp)

	require.NotNil(t, pkFilter)
	require.Equal(t, pkSeqnum, pkFilter.PrimarySeqnum)
	require.Greater(t, len(pkFilter.Segments), 0)

	// Block [5, 15] — contains key 10 → should match
	require.True(t, index.AnySegmentOverlaps(makeBlockZM(5, 15), pkFilter.Segments))

	// Block [25, 35] — contains key 30 → should match
	require.True(t, index.AnySegmentOverlaps(makeBlockZM(25, 35), pkFilter.Segments))

	// Block [48, 55] — contains keys 50,51,52 → should match
	require.True(t, index.AnySegmentOverlaps(makeBlockZM(48, 55), pkFilter.Segments))

	// Block [10, 52] — spans all keys → should match
	require.True(t, index.AnySegmentOverlaps(makeBlockZM(10, 52), pkFilter.Segments))

	// Block [100, 200] — entirely above all keys → should NOT match
	require.False(t, index.AnySegmentOverlaps(makeBlockZM(100, 200), pkFilter.Segments))

	// Block [0, 5] — entirely below all keys → should NOT match
	require.False(t, index.AnySegmentOverlaps(makeBlockZM(0, 5), pkFilter.Segments))
}

// TestPKFilterPruning_SinglePK_Varchar verifies pruning for varchar PK.
func TestPKFilterPruning_SinglePK_Varchar(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_varchar.ToType()
	pkSeqnum := 2 // simulate column at seqnum 2

	// Simulate KEYS ('apple', 'banana', 'mango').
	vec := vector.NewVec(pkType, mp)
	for _, s := range []string{"apple", "banana", "mango"} {
		require.NoError(t, vector.AppendBytes(vec, []byte(s), false, mp))
	}
	require.NoError(t, vec.InplaceSort(mp))

	pkFilter := buildPKFilterFromVec(vec, pkType, pkSeqnum)
	vec.Free(mp)

	require.NotNil(t, pkFilter)
	require.Equal(t, pkSeqnum, pkFilter.PrimarySeqnum)

	// Block ["alpha", "avocado"] — overlaps segment containing "apple" → match
	require.True(t, index.AnySegmentOverlaps(makeBlockZMVarchar("alpha", "avocado"), pkFilter.Segments))

	// Block ["lemon", "nectarine"] — contains "mango" → match
	require.True(t, index.AnySegmentOverlaps(makeBlockZMVarchar("lemon", "nectarine"), pkFilter.Segments))

	// Block ["peach", "plum"] — above all keys → no match
	require.False(t, index.AnySegmentOverlaps(makeBlockZMVarchar("peach", "plum"), pkFilter.Segments))

	// Block ["aaa", "ant"] — below all keys → no match
	require.False(t, index.AnySegmentOverlaps(makeBlockZMVarchar("aaa", "ant"), pkFilter.Segments))
}

// TestPKFilterPruning_Decimal64 verifies pruning for decimal64 PK.
func TestPKFilterPruning_Decimal64(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.New(types.T_decimal64, 10, 2)
	pkSeqnum := 0

	// Simulate KEYS (10.50, 20.00, 30.75).
	vec := vector.NewVec(pkType, mp)
	for _, s := range []string{"10.50", "20.00", "30.75"} {
		v, parseErr := types.ParseDecimal64(s, 10, 2)
		require.NoError(t, parseErr)
		require.NoError(t, vector.AppendFixed(vec, v, false, mp))
	}
	require.NoError(t, vec.InplaceSort(mp))

	pkFilter := buildPKFilterFromVec(vec, pkType, pkSeqnum)
	vec.Free(mp)

	require.NotNil(t, pkFilter)
	require.Greater(t, len(pkFilter.Segments), 0)

	// Block containing 10.50 → match
	lo, _ := types.ParseDecimal64("5.00", 10, 2)
	hi, _ := types.ParseDecimal64("15.00", 10, 2)
	blockZM := index.NewZM(types.T_decimal64, 2)
	index.UpdateZM(blockZM, types.EncodeDecimal64(&lo))
	index.UpdateZM(blockZM, types.EncodeDecimal64(&hi))
	require.True(t, index.AnySegmentOverlaps(blockZM, pkFilter.Segments))

	// Block entirely above → no match
	lo2, _ := types.ParseDecimal64("50.00", 10, 2)
	hi2, _ := types.ParseDecimal64("60.00", 10, 2)
	blockZM2 := index.NewZM(types.T_decimal64, 2)
	index.UpdateZM(blockZM2, types.EncodeDecimal64(&lo2))
	index.UpdateZM(blockZM2, types.EncodeDecimal64(&hi2))
	require.False(t, index.AnySegmentOverlaps(blockZM2, pkFilter.Segments))
}

// TestPKFilterPruning_SeqnumPreserved verifies that pkSeqnum is correctly
// stored in PKFilter and not confused with column index.
func TestPKFilterPruning_SeqnumPreserved(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_int64.ToType()

	vec := vector.NewVec(pkType, mp)
	require.NoError(t, vector.AppendFixed(vec, int64(100), false, mp))
	require.NoError(t, vec.InplaceSort(mp))

	// Simulate a schema where PK is at column index 2 but seqnum 5
	// (e.g., after dropping columns).
	pkFilter := buildPKFilterFromVec(vec, pkType, 5)
	vec.Free(mp)

	require.NotNil(t, pkFilter)
	require.Equal(t, 5, pkFilter.PrimarySeqnum, "PrimarySeqnum should be the seqnum, not column index")
}

// TestPKFilterPruning_LargeKeySet verifies that a large number of keys
// produces multiple segments and all are used for pruning.
func TestPKFilterPruning_LargeKeySet(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_int64.ToType()

	// Insert 1000 keys: 0, 10, 20, ..., 9990
	vec := vector.NewVec(pkType, mp)
	for i := int64(0); i < 1000; i++ {
		require.NoError(t, vector.AppendFixed(vec, i*10, false, mp))
	}
	require.NoError(t, vec.InplaceSort(mp))

	pkFilter := buildPKFilterFromVec(vec, pkType, 0)
	vec.Free(mp)

	require.NotNil(t, pkFilter)
	// Should have at least 1 segment
	require.Greater(t, len(pkFilter.Segments), 0)

	// Block containing key 500 (value 5000) → should match
	blockZM := index.NewZM(types.T_int64, 0)
	v1, v2 := int64(4990), int64(5010)
	index.UpdateZM(blockZM, types.EncodeInt64(&v1))
	index.UpdateZM(blockZM, types.EncodeInt64(&v2))
	require.True(t, index.AnySegmentOverlaps(blockZM, pkFilter.Segments))

	// Block entirely outside key range → should not match
	blockZM2 := index.NewZM(types.T_int64, 0)
	v3, v4 := int64(10000), int64(20000)
	index.UpdateZM(blockZM2, types.EncodeInt64(&v3))
	index.UpdateZM(blockZM2, types.EncodeInt64(&v4))
	require.False(t, index.AnySegmentOverlaps(blockZM2, pkFilter.Segments))

	// Block before key range → should not match
	blockZM3 := index.NewZM(types.T_int64, 0)
	v5, v6 := int64(-100), int64(-1)
	index.UpdateZM(blockZM3, types.EncodeInt64(&v5))
	index.UpdateZM(blockZM3, types.EncodeInt64(&v6))
	require.False(t, index.AnySegmentOverlaps(blockZM3, pkFilter.Segments))
}

// encodeCompositePK encodes component vectors into a __mo_cpkey_col vector
// using the same serial() function that production code uses.
// encodeCompositePK returns the serial() encoding of compVecs as a vector of mp.
func encodeCompositePK(t *testing.T, mp *mpool.MPool, compVecs []*vector.Vector) *vector.Vector {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	encodedVec, err := function.RunFunctionDirectly(
		proc, function.SerialFunctionEncodeID, compVecs, compVecs[0].Length())
	require.NoError(t, err)
	defer encodedVec.Free(proc.Mp())
	owned, err := encodedVec.Dup(mp)
	require.NoError(t, err)
	return owned
}

// TestPKFilterPruning_CompositePK_IntVarchar verifies that composite PK
// (int32, varchar) encoded via serial() produces segments that correctly
// prune block ZoneMaps.
func TestPKFilterPruning_CompositePK_IntVarchar(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	// Simulate a table with PRIMARY KEY (id INT, name VARCHAR).
	// KEYS ((1, 'alice'), (2, 'bob'), (5, 'eve'))

	// Build component vectors.
	intVec := vector.NewVec(types.T_int32.ToType(), mp)
	varcharVec := vector.NewVec(types.T_varchar.ToType(), mp)
	for _, pair := range []struct {
		id   int32
		name string
	}{
		{1, "alice"}, {2, "bob"}, {5, "eve"},
	} {
		require.NoError(t, vector.AppendFixed(intVec, pair.id, false, mp))
		require.NoError(t, vector.AppendBytes(varcharVec, []byte(pair.name), false, mp))
	}

	// Encode into __mo_cpkey_col.
	encodedVec := encodeCompositePK(t, mp, []*vector.Vector{intVec, varcharVec})
	defer encodedVec.Free(mp)
	intVec.Free(mp)
	varcharVec.Free(mp)

	require.Equal(t, 3, encodedVec.Length())

	// Sort (lexicographic order on serial-encoded bytes).
	require.NoError(t, encodedVec.InplaceSort(mp))

	// The __mo_cpkey_col type in production is T_varchar.
	cpkType := types.T_varchar.ToType()
	pkSeqnum := 3 // simulate __mo_cpkey_col at seqnum 3

	pkFilter := buildPKFilterFromVec(encodedVec, cpkType, pkSeqnum)
	require.NotNil(t, pkFilter)
	require.Equal(t, pkSeqnum, pkFilter.PrimarySeqnum)
	require.Greater(t, len(pkFilter.Segments), 0)

	// Construct block ZoneMaps from encoded composite keys.
	// Block that spans (1,'alice') to (2,'bob') → should match.
	key1 := encodedVec.GetRawBytesAt(0) // smallest after sort
	key2 := encodedVec.GetRawBytesAt(1)
	blockZM1 := index.NewZM(types.T_varchar, 0)
	index.UpdateZM(blockZM1, key1)
	index.UpdateZM(blockZM1, key2)
	require.True(t, index.AnySegmentOverlaps(blockZM1, pkFilter.Segments))

	// Block that spans (5,'eve') only → should match.
	key3 := encodedVec.GetRawBytesAt(2)
	blockZM2 := index.NewZM(types.T_varchar, 0)
	index.UpdateZM(blockZM2, key3)
	index.UpdateZM(blockZM2, key3) // single-key range
	require.True(t, index.AnySegmentOverlaps(blockZM2, pkFilter.Segments))

	// Build an "outside" key that is lexicographically beyond all KEYS values.
	// Encode (100, 'zzz') — well above our key set.
	outsideIntVec := vector.NewVec(types.T_int32.ToType(), mp)
	outsideVarcharVec := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendFixed(outsideIntVec, int32(100), false, mp))
	require.NoError(t, vector.AppendBytes(outsideVarcharVec, []byte("zzz"), false, mp))
	outsideEnc := encodeCompositePK(t, mp, []*vector.Vector{outsideIntVec, outsideVarcharVec})
	defer outsideEnc.Free(mp)
	outsideIntVec.Free(mp)
	outsideVarcharVec.Free(mp)

	outsideKey := outsideEnc.GetRawBytesAt(0)
	blockZM3 := index.NewZM(types.T_varchar, 0)
	index.UpdateZM(blockZM3, outsideKey)
	index.UpdateZM(blockZM3, outsideKey)
	require.False(t, index.AnySegmentOverlaps(blockZM3, pkFilter.Segments))
}

// TestPKFilterPruning_CompositePK_IntInt verifies pruning for a
// (int32, int32) composite PK.
func TestPKFilterPruning_CompositePK_IntInt(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	// KEYS ((1, 10), (1, 20), (2, 10), (3, 30))
	col1 := vector.NewVec(types.T_int32.ToType(), mp)
	col2 := vector.NewVec(types.T_int32.ToType(), mp)
	for _, pair := range []struct{ a, b int32 }{
		{1, 10}, {1, 20}, {2, 10}, {3, 30},
	} {
		require.NoError(t, vector.AppendFixed(col1, pair.a, false, mp))
		require.NoError(t, vector.AppendFixed(col2, pair.b, false, mp))
	}

	encodedVec := encodeCompositePK(t, mp, []*vector.Vector{col1, col2})
	defer encodedVec.Free(mp)
	col1.Free(mp)
	col2.Free(mp)

	require.NoError(t, encodedVec.InplaceSort(mp))

	cpkType := types.T_varchar.ToType()
	pkFilter := buildPKFilterFromVec(encodedVec, cpkType, 0)
	require.NotNil(t, pkFilter)
	require.Greater(t, len(pkFilter.Segments), 0)

	// Block spanning first two keys → match
	blockZM1 := index.NewZM(types.T_varchar, 0)
	index.UpdateZM(blockZM1, encodedVec.GetRawBytesAt(0))
	index.UpdateZM(blockZM1, encodedVec.GetRawBytesAt(1))
	require.True(t, index.AnySegmentOverlaps(blockZM1, pkFilter.Segments))

	// Block spanning all keys → match
	blockZM2 := index.NewZM(types.T_varchar, 0)
	index.UpdateZM(blockZM2, encodedVec.GetRawBytesAt(0))
	index.UpdateZM(blockZM2, encodedVec.GetRawBytesAt(3))
	require.True(t, index.AnySegmentOverlaps(blockZM2, pkFilter.Segments))

	// Block below all keys: encode (0, 0) and (0, 5)
	belowCol1 := vector.NewVec(types.T_int32.ToType(), mp)
	belowCol2 := vector.NewVec(types.T_int32.ToType(), mp)
	require.NoError(t, vector.AppendFixed(belowCol1, int32(0), false, mp))
	require.NoError(t, vector.AppendFixed(belowCol1, int32(0), false, mp))
	require.NoError(t, vector.AppendFixed(belowCol2, int32(0), false, mp))
	require.NoError(t, vector.AppendFixed(belowCol2, int32(5), false, mp))
	belowEnc := encodeCompositePK(t, mp, []*vector.Vector{belowCol1, belowCol2})
	defer belowEnc.Free(mp)
	belowCol1.Free(mp)
	belowCol2.Free(mp)

	blockZM3 := index.NewZM(types.T_varchar, 0)
	index.UpdateZM(blockZM3, belowEnc.GetRawBytesAt(0))
	index.UpdateZM(blockZM3, belowEnc.GetRawBytesAt(1))
	require.False(t, index.AnySegmentOverlaps(blockZM3, pkFilter.Segments))

	// Block above all keys: encode (100, 100) and (200, 200)
	aboveCol1 := vector.NewVec(types.T_int32.ToType(), mp)
	aboveCol2 := vector.NewVec(types.T_int32.ToType(), mp)
	require.NoError(t, vector.AppendFixed(aboveCol1, int32(100), false, mp))
	require.NoError(t, vector.AppendFixed(aboveCol1, int32(200), false, mp))
	require.NoError(t, vector.AppendFixed(aboveCol2, int32(100), false, mp))
	require.NoError(t, vector.AppendFixed(aboveCol2, int32(200), false, mp))
	aboveEnc := encodeCompositePK(t, mp, []*vector.Vector{aboveCol1, aboveCol2})
	defer aboveEnc.Free(mp)
	aboveCol1.Free(mp)
	aboveCol2.Free(mp)

	blockZM4 := index.NewZM(types.T_varchar, 0)
	index.UpdateZM(blockZM4, aboveEnc.GetRawBytesAt(0))
	index.UpdateZM(blockZM4, aboveEnc.GetRawBytesAt(1))
	require.False(t, index.AnySegmentOverlaps(blockZM4, pkFilter.Segments))
}

// TestAppendStrValToVec_DateTypes verifies that string literal KEYS values
// for date/datetime/timestamp/time/uuid PK types are parsed and appended
// as fixed-width values instead of panicking with an unsafe slice cast.
func TestAppendStrValToVec_DateTypes(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	tests := []struct {
		name   string
		pkType types.Type
		strVal string
	}{
		{"date", types.T_date.ToType(), "2025-01-03"},
		{"datetime", types.New(types.T_datetime, 0, 0), "2025-01-03 12:30:45"},
		{"timestamp", types.New(types.T_timestamp, 0, 0), "2025-01-03 12:30:45"},
		{"time", types.New(types.T_time, 0, 0), "12:30:45"},
		{"year", types.T_year.ToType(), "2024"},
		{"uuid", types.T_uuid.ToType(), "12345678-1234-1234-1234-123456789012"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vec := vector.NewVec(tt.pkType, mp)
			defer vec.Free(mp)

			// This used to panic with "unsafe slice cast" for fixed-width types.
			err := appendStrValToVec(vec, tt.strVal, tt.pkType, time.UTC, mp)
			require.NoError(t, err, "appendStrValToVec should not error for %s", tt.name)
			require.Equal(t, 1, vec.Length(), "vector should have one element")
		})
	}
}

func TestAppendStrValToVec_TimestampUsesSessionTimeZone(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.New(types.T_timestamp, 0, 6)
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	loc := time.FixedZone("UTC+08", 8*60*60)
	require.NoError(t, appendStrValToVec(vec, "2025-01-03 12:30:45", pkType, loc, mp))
	require.Equal(t, 1, vec.Length())

	got := vector.GetFixedAtNoTypeCheck[types.Timestamp](vec, 0)
	want, err := types.ParseTimestamp(loc, "2025-01-03 12:30:45", pkType.Scale)
	require.NoError(t, err)
	require.Equal(t, want, got)

	utcWant, err := types.ParseTimestamp(time.UTC, "2025-01-03 12:30:45", pkType.Scale)
	require.NoError(t, err)
	require.NotEqual(t, utcWant, got)
}

// TestAppendStrValToVec_PrunesCorrectly verifies that date PK values
// parsed from string literals produce segments that correctly prune objects.
func TestAppendStrValToVec_PrunesCorrectly(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_date.ToType()
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	// Add three dates via string literal parsing.
	for _, s := range []string{"2025-01-01", "2025-06-15", "2025-12-31"} {
		require.NoError(t, appendStrValToVec(vec, s, pkType, time.UTC, mp))
	}
	require.Equal(t, 3, vec.Length())

	require.NoError(t, vec.InplaceSort(mp))

	pkFilter := buildPKFilterFromVec(vec, pkType, 0)
	require.NotNil(t, pkFilter)
	require.Greater(t, len(pkFilter.Segments), 0)

	// Object spanning Jan-Dec → should match.
	d1, _ := types.ParseDateCast("2025-01-01")
	d2, _ := types.ParseDateCast("2025-12-31")
	objZM := index.NewZM(types.T_date, 0)
	index.UpdateZM(objZM, types.EncodeDate(&d1))
	index.UpdateZM(objZM, types.EncodeDate(&d2))
	require.True(t, index.AnySegmentOverlaps(objZM, pkFilter.Segments))

	// Object entirely in 2024 → should not match.
	d3, _ := types.ParseDateCast("2024-01-01")
	d4, _ := types.ParseDateCast("2024-12-31")
	objZM2 := index.NewZM(types.T_date, 0)
	index.UpdateZM(objZM2, types.EncodeDate(&d3))
	index.UpdateZM(objZM2, types.EncodeDate(&d4))
	require.False(t, index.AnySegmentOverlaps(objZM2, pkFilter.Segments))
}

// TestAppendNumericStringToVec_DateAsNumber verifies that a numeric literal
// like 20250103 is correctly parsed as a date PK value.
func TestAppendNumericStringToVec_DateAsNumber(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_date.ToType()
	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)

	err = appendNumericStringToVec(vec, "20250103", pkType, time.UTC, mp)
	require.NoError(t, err)
	require.Equal(t, 1, vec.Length())
}

func TestCoercePickKeyVectorToType_RejectsNullEvenWhenTypeMatches(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	srcVec := vector.NewVec(types.T_int32.ToType(), mp)
	defer srcVec.Free(mp)

	require.NoError(t, vector.AppendFixed(srcVec, int32(10), false, mp))
	require.NoError(t, vector.AppendFixed(srcVec, int32(0), true, mp))

	coerced, owned, err := coercePickKeyVectorToType(nil, srcVec, types.T_int32.ToType(), mp)
	require.Error(t, err)
	require.Contains(t, err.Error(), "cannot be NULL")
	require.Nil(t, coerced)
	require.False(t, owned)
}

func TestCoercePickKeyVectorToType_RejectsUnsupportedSourceType(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	srcVec := vector.NewVec(types.T_json.ToType(), mp)
	defer srcVec.Free(mp)

	jsonValue, err := types.ParseStringToByteJson(`{"k":1}`)
	require.NoError(t, err)
	jsonBytes, err := types.EncodeJson(jsonValue)
	require.NoError(t, err)
	require.NoError(t, vector.AppendBytes(srcVec, jsonBytes, false, mp))

	coerced, owned, err := coercePickKeyVectorToType(nil, srcVec, types.T_int32.ToType(), mp)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not supported")
	require.Nil(t, coerced)
	require.False(t, owned)
}

func TestCoercePickKeyVectorToType_Decimal256ReformatsToTargetType(t *testing.T) {
	ses := newValidateSession(t)

	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	srcType := types.New(types.T_decimal256, 40, 4)
	dstType := types.New(types.T_decimal256, 39, 4)
	srcVal, err := types.ParseDecimal256("1234567890123456789012345678901234.5678", srcType.Width, srcType.Scale)
	require.NoError(t, err)

	srcVec := vector.NewVec(srcType, mp)
	defer srcVec.Free(mp)
	require.NoError(t, vector.AppendFixed(srcVec, srcVal, false, mp))

	coerced, owned, err := coercePickKeyVectorToType(ses, srcVec, dstType, mp)
	require.NoError(t, err)
	require.True(t, owned)
	defer coerced.Free(mp)

	expected, err := types.ParseDecimal256("1234567890123456789012345678901234.5678", dstType.Width, dstType.Scale)
	require.NoError(t, err)
	require.Equal(t, expected, vector.MustFixedColNoTypeCheck[types.Decimal256](coerced)[0])
}

func TestExtractPKValDecimal256(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.New(types.T_decimal256, 39, 4)
	pkVal, err := types.ParseDecimal256("1234567890123456789012345678901234.5678", pkType.Width, pkType.Scale)
	require.NoError(t, err)

	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)
	require.NoError(t, vector.AppendFixed(vec, pkVal, false, mp))

	require.Equal(t, pkVal, extractPKVal(vec, 0))
}

func TestExtractPKValYear(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	pkType := types.T_year.ToType()
	pkVal := types.MoYear(2024)

	vec := vector.NewVec(pkType, mp)
	defer vec.Free(mp)
	require.NoError(t, vector.AppendFixed(vec, pkVal, false, mp))

	require.Equal(t, pkVal, extractPKVal(vec, 0))
}

func TestExtractPKValArrayTypes(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	tests := []struct {
		name   string
		typ    types.Type
		append func(*vector.Vector) error
		want   any
	}{
		{
			name: "float32",
			typ:  types.New(types.T_array_float32, 2, 0),
			append: func(vec *vector.Vector) error {
				return vector.AppendArray(vec, []float32{1, 2}, false, mp)
			},
			want: []float32{1, 2},
		},
		{
			name: "float64",
			typ:  types.New(types.T_array_float64, 2, 0),
			append: func(vec *vector.Vector) error {
				return vector.AppendArray(vec, []float64{1, 2}, false, mp)
			},
			want: []float64{1, 2},
		},
		{
			name: "bf16",
			typ:  types.New(types.T_array_bf16, 2, 0),
			append: func(vec *vector.Vector) error {
				return vector.AppendArray(vec, []types.BF16{1, 2}, false, mp)
			},
			want: []types.BF16{1, 2},
		},
		{
			name: "float16",
			typ:  types.New(types.T_array_float16, 2, 0),
			append: func(vec *vector.Vector) error {
				return vector.AppendArray(vec, []types.Float16{1, 2}, false, mp)
			},
			want: []types.Float16{1, 2},
		},
		{
			name: "int8",
			typ:  types.New(types.T_array_int8, 2, 0),
			append: func(vec *vector.Vector) error {
				return vector.AppendArray(vec, []int8{1, 2}, false, mp)
			},
			want: []int8{1, 2},
		},
		{
			name: "uint8",
			typ:  types.New(types.T_array_uint8, 2, 0),
			append: func(vec *vector.Vector) error {
				return vector.AppendArray(vec, []uint8{1, 2}, false, mp)
			},
			want: []uint8{1, 2},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vec := vector.NewVec(tt.typ, mp)
			t.Cleanup(func() { vec.Free(mp) })
			require.NoError(t, tt.append(vec))
			require.Equal(t, tt.want, extractPKVal(vec, 0))
		})
	}
}

func TestMaterializeSubqueryUnified_AuthFailureShortCircuits(t *testing.T) {
	ses := newValidateSession(t)
	stmtNode, err := parsers.ParseOne(
		context.Background(),
		dialect.MYSQL,
		"data branch pick src into dst keys(select k from secret_keys)",
		1,
	)
	require.NoError(t, err)

	stmt, ok := stmtNode.(*tree.DataBranchPick)
	require.True(t, ok)

	oldBuildPlanWithAuthorization := buildPlanWithAuthorization
	defer func() {
		buildPlanWithAuthorization = oldBuildPlanWithAuthorization
	}()

	wantErr := moerr.NewInternalErrorNoCtx("permission denied")
	called := 0
	var capturedNeutralOwner *tree.Select
	buildPlanWithAuthorization = func(
		reqCtx context.Context,
		ses FeSession,
		ctx plan2.CompilerContext,
		stmt tree.Statement, _ *plan2.PlanningInput, owner *tree.Select,
	) (*plan2.Plan, error) {
		called++
		capturedNeutralOwner = owner
		return nil, wantErr
	}

	pkFilter, err := materializeSubqueryUnified(
		context.Background(),
		ses,
		nil,
		stmt,
		tableStuff{},
		false,
		nil,
	)
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, 1, called)
	require.Nil(t, pkFilter)
	// The KEYS subquery is only preplanned for key materialization and never
	// owns the session's export executor: its probe must thread the neutral
	// owner even when the parsed KEYS SELECT itself carries an Ep.
	require.Nil(t, capturedNeutralOwner, "the KEYS materialization probe must stay ownership-neutral")
}

func TestMaterializeSubqueryUnified_RejectsNilSelect(t *testing.T) {
	ses := newValidateSession(t)

	pkFilter, err := materializeSubqueryUnified(
		context.Background(),
		ses,
		nil,
		&tree.DataBranchPick{Keys: &tree.PickKeys{Type: tree.PickKeysSubquery}},
		tableStuff{},
		false,
		nil,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "KEYS subquery is nil")
	require.Nil(t, pkFilter)
}

func newPickSubqueryPlanForTest(cols ...string) *plan2.Plan {
	return &plan2.Plan{
		Plan: &plan2.Plan_Query{
			Query: &plan2.Query{
				Headings: cols,
			},
		},
	}
}

func TestMaterializeSubqueryUnified_SinglePKSuccessBuildsFilterAndHashmap(t *testing.T) {
	ses := newValidateSession(t)
	stmtNode, err := parsers.ParseOne(
		context.Background(),
		dialect.MYSQL,
		"data branch pick src into dst keys(select k from source_keys)",
		1,
	)
	require.NoError(t, err)

	stmt, ok := stmtNode.(*tree.DataBranchPick)
	require.True(t, ok)

	oldBuildPlanWithAuthorization := buildPlanWithAuthorization
	defer func() {
		buildPlanWithAuthorization = oldBuildPlanWithAuthorization
	}()
	buildPlanWithAuthorization = func(
		reqCtx context.Context,
		ses FeSession,
		ctx plan2.CompilerContext,
		stmt tree.Statement, _ *plan2.PlanningInput, _ *tree.Select,
	) (*plan2.Plan, error) {
		return newPickSubqueryPlanForTest("k"), nil
	}

	tblStuff := tableStuff{}
	tblStuff.def.colTypes = []types.Type{types.T_int64.ToType()}
	tblStuff.def.pkColIdx = 0
	tblStuff.def.pkColIdxes = []int{0}

	hm, err := databranchutils.NewBranchHashmap(databranchutils.WithBranchHashmapShardCount(1))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, hm.Close())
	}()

	exec := &pickStreamingExecutor{
		result: executor.Result{
			Batches: []*batch.Batch{buildPickStreamingBatch(
				t,
				ses.proc.Mp(),
				[]types.Type{types.T_int64.ToType()},
				[][]any{{int64(7)}, {int64(9)}},
			)},
			Mp: ses.proc.Mp(),
		},
	}
	bh := newPickStreamingBackExecForTest(t, ses, exec)

	pkFilter, err := materializeSubqueryUnified(
		context.Background(),
		ses,
		bh,
		stmt,
		tblStuff,
		true,
		hm,
	)
	require.NoError(t, err)
	require.Contains(t, exec.sql, "ORDER BY 1")
	require.True(t, pkFilter == nil || len(pkFilter.Segments) > 0)
	require.Greater(t, hm.ItemCount(), int64(0))

	probe := vector.NewVec(types.T_int64.ToType(), ses.proc.Mp())
	defer probe.Free(ses.proc.Mp())
	require.NoError(t, vector.AppendFixed(probe, int64(7), false, ses.proc.Mp()))
	require.NoError(t, vector.AppendFixed(probe, int64(9), false, ses.proc.Mp()))

	results, err := hm.GetByVectors([]*vector.Vector{probe})
	require.NoError(t, err)
	require.Len(t, results, 2)
	for _, result := range results {
		require.True(t, result.Exists)
	}
}

func TestMaterializeSubqueryUnified_PreservesStringLiteralQuotes(t *testing.T) {
	ses := newValidateSession(t)
	stmtNode, err := parsers.ParseOne(
		context.Background(),
		dialect.MYSQL,
		"data branch pick orders_fix into orders keys(select order_id from orders_fix where customer = 'Grace') when conflict accept",
		1,
	)
	require.NoError(t, err)

	stmt, ok := stmtNode.(*tree.DataBranchPick)
	require.True(t, ok)

	oldBuildPlanWithAuthorization := buildPlanWithAuthorization
	defer func() {
		buildPlanWithAuthorization = oldBuildPlanWithAuthorization
	}()
	buildPlanWithAuthorization = func(
		reqCtx context.Context,
		ses FeSession,
		ctx plan2.CompilerContext,
		stmt tree.Statement, _ *plan2.PlanningInput, _ *tree.Select,
	) (*plan2.Plan, error) {
		return newPickSubqueryPlanForTest("order_id"), nil
	}

	tblStuff := tableStuff{}
	tblStuff.def.colTypes = []types.Type{types.T_int64.ToType()}
	tblStuff.def.pkColIdx = 0
	tblStuff.def.pkColIdxes = []int{0}

	hm, err := databranchutils.NewBranchHashmap(databranchutils.WithBranchHashmapShardCount(1))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, hm.Close())
	}()

	exec := &pickStreamingExecutor{
		result: executor.Result{
			Batches: []*batch.Batch{buildPickStreamingBatch(
				t,
				ses.proc.Mp(),
				[]types.Type{types.T_int64.ToType()},
				nil,
			)},
			Mp: ses.proc.Mp(),
		},
	}
	bh := newPickStreamingBackExecForTest(t, ses, exec)

	pkFilter, err := materializeSubqueryUnified(
		context.Background(),
		ses,
		bh,
		stmt,
		tblStuff,
		false,
		hm,
	)
	require.NoError(t, err)
	require.Nil(t, pkFilter)
	require.Contains(t, exec.sql, "customer = 'Grace'")
	require.NotContains(t, exec.sql, "customer = Grace")
}

func TestMaterializeSubqueryUnified_CompositePKOrdersAllColumns(t *testing.T) {
	ses := newValidateSession(t)
	stmtNode, err := parsers.ParseOne(
		context.Background(),
		dialect.MYSQL,
		"data branch pick src into dst keys(select k1, k2 from composite_keys)",
		1,
	)
	require.NoError(t, err)

	stmt, ok := stmtNode.(*tree.DataBranchPick)
	require.True(t, ok)

	oldBuildPlanWithAuthorization := buildPlanWithAuthorization
	defer func() {
		buildPlanWithAuthorization = oldBuildPlanWithAuthorization
	}()
	buildPlanWithAuthorization = func(
		reqCtx context.Context,
		ses FeSession,
		ctx plan2.CompilerContext,
		stmt tree.Statement, _ *plan2.PlanningInput, _ *tree.Select,
	) (*plan2.Plan, error) {
		return newPickSubqueryPlanForTest("k1", "k2"), nil
	}

	tblStuff := tableStuff{}
	tblStuff.def.colTypes = []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}
	tblStuff.def.pkColIdx = 0
	tblStuff.def.pkColIdxes = []int{0, 1}
	tblStuff.def.pkKind = compositeKind

	hm, err := databranchutils.NewBranchHashmap(databranchutils.WithBranchHashmapShardCount(1))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, hm.Close())
	}()

	exec := &pickStreamingExecutor{
		result: executor.Result{
			Batches: []*batch.Batch{buildPickStreamingBatch(
				t,
				ses.proc.Mp(),
				[]types.Type{types.T_int64.ToType(), types.T_varchar.ToType()},
				nil,
			)},
			Mp: ses.proc.Mp(),
		},
	}
	bh := newPickStreamingBackExecForTest(t, ses, exec)

	pkFilter, err := materializeSubqueryUnified(
		context.Background(),
		ses,
		bh,
		stmt,
		tblStuff,
		false,
		hm,
	)
	require.NoError(t, err)
	require.Nil(t, pkFilter)
	require.Contains(t, exec.sql, "ORDER BY 1, 2")
}

func TestMaterializeSubqueryUnified_PropagatesStreamingError(t *testing.T) {
	ses := newValidateSession(t)
	stmtNode, err := parsers.ParseOne(
		context.Background(),
		dialect.MYSQL,
		"data branch pick src into dst keys(select k from source_keys)",
		1,
	)
	require.NoError(t, err)

	stmt, ok := stmtNode.(*tree.DataBranchPick)
	require.True(t, ok)

	oldBuildPlanWithAuthorization := buildPlanWithAuthorization
	defer func() {
		buildPlanWithAuthorization = oldBuildPlanWithAuthorization
	}()
	buildPlanWithAuthorization = func(
		reqCtx context.Context,
		ses FeSession,
		ctx plan2.CompilerContext,
		stmt tree.Statement, _ *plan2.PlanningInput, _ *tree.Select,
	) (*plan2.Plan, error) {
		return newPickSubqueryPlanForTest("k"), nil
	}
	wantErr := moerr.NewInternalErrorNoCtx("subquery failed")
	bh := newPickStreamingBackExecForTest(t, ses, &pickStreamingExecutor{err: wantErr})

	hm, err := databranchutils.NewBranchHashmap(databranchutils.WithBranchHashmapShardCount(1))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, hm.Close())
	}()

	tblStuff := tableStuff{}
	tblStuff.def.colTypes = []types.Type{types.T_int64.ToType()}
	tblStuff.def.pkColIdx = 0
	tblStuff.def.pkColIdxes = []int{0}

	pkFilter, err := materializeSubqueryUnified(
		context.Background(),
		ses,
		bh,
		stmt,
		tblStuff,
		false,
		hm,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "KEYS subquery streaming error")
	require.Contains(t, err.Error(), wantErr.Error())
	require.Nil(t, pkFilter)
}

func TestFormatPickKeyVectorValueAsString_AllSupportedKinds(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	ses := newValidateSession(t)
	loc := time.FixedZone("UTC+08", 8*60*60)
	ses.SetTimeZone(loc)

	dec64Type := types.New(types.T_decimal64, 10, 2)
	dec64Val, err := types.ParseDecimal64("10.50", dec64Type.Width, dec64Type.Scale)
	require.NoError(t, err)
	dec128Type := types.New(types.T_decimal128, 20, 3)
	dec128Val, err := types.ParseDecimal128("200.125", dec128Type.Width, dec128Type.Scale)
	require.NoError(t, err)
	dec256Type := types.New(types.T_decimal256, 65, 30)
	dec256Val, err := types.ParseDecimal256("300.125000000000000000000000000000", dec256Type.Width, dec256Type.Scale)
	require.NoError(t, err)
	dateVal, err := types.ParseDateCast("2025-01-03")
	require.NoError(t, err)
	yearVal, err := types.ParseMoYear("2025")
	require.NoError(t, err)
	datetimeType := types.New(types.T_datetime, 0, 0)
	datetimeVal, err := types.ParseDatetime("2025-01-03 12:30:45", datetimeType.Scale)
	require.NoError(t, err)
	timestampType := types.New(types.T_timestamp, 0, 6)
	timestampVal, err := types.ParseTimestamp(loc, "2025-01-03 12:30:45", timestampType.Scale)
	require.NoError(t, err)
	timeType := types.New(types.T_time, 0, 0)
	timeVal, err := types.ParseTime("12:30:45", timeType.Scale)
	require.NoError(t, err)
	uuidVal := types.Uuid([16]byte{0x12, 0x34, 0x56, 0x78, 0x12, 0x34, 0x12, 0x34, 0x12, 0x34, 0x12, 0x34, 0x56, 0x78, 0x90, 0x12})

	tests := []struct {
		name    string
		typ     types.Type
		append  func(*vector.Vector)
		want    string
		wantErr string
	}{
		{
			name: "bool true",
			typ:  types.T_bool.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, true, false, mp))
			},
			want: "1",
		},
		{
			name: "bool false",
			typ:  types.T_bool.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, false, false, mp))
			},
			want: "0",
		},
		{
			name: "bit",
			typ:  types.T_bit.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, uint64(7), false, mp))
			},
			want: "7",
		},
		{
			name: "int8",
			typ:  types.T_int8.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, int8(-8), false, mp))
			},
			want: "-8",
		},
		{
			name: "int16",
			typ:  types.T_int16.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, int16(-16), false, mp))
			},
			want: "-16",
		},
		{
			name: "int32",
			typ:  types.T_int32.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, int32(-32), false, mp))
			},
			want: "-32",
		},
		{
			name: "int64",
			typ:  types.T_int64.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, int64(-64), false, mp))
			},
			want: "-64",
		},
		{
			name: "uint8",
			typ:  types.T_uint8.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, uint8(8), false, mp))
			},
			want: "8",
		},
		{
			name: "uint16",
			typ:  types.T_uint16.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, uint16(16), false, mp))
			},
			want: "16",
		},
		{
			name: "uint32",
			typ:  types.T_uint32.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, uint32(32), false, mp))
			},
			want: "32",
		},
		{
			name: "uint64",
			typ:  types.T_uint64.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, uint64(64), false, mp))
			},
			want: "64",
		},
		{
			name: "float32",
			typ:  types.T_float32.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, float32(1.25), false, mp))
			},
			want: "1.25",
		},
		{
			name: "float64",
			typ:  types.T_float64.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, float64(2.5), false, mp))
			},
			want: "2.5",
		},
		{
			name: "varchar",
			typ:  types.T_varchar.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendBytes(vec, []byte("alice"), false, mp))
			},
			want: "alice",
		},
		{
			name: "decimal64",
			typ:  dec64Type,
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, dec64Val, false, mp))
			},
			want: dec64Val.Format(dec64Type.Scale),
		},
		{
			name: "decimal128",
			typ:  dec128Type,
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, dec128Val, false, mp))
			},
			want: dec128Val.Format(dec128Type.Scale),
		},
		{
			name: "decimal256",
			typ:  dec256Type,
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, dec256Val, false, mp))
			},
			want: dec256Val.Format(dec256Type.Scale),
		},
		{
			name: "date",
			typ:  types.T_date.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, dateVal, false, mp))
			},
			want: dateVal.String(),
		},
		{
			name: "year",
			typ:  types.T_year.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, yearVal, false, mp))
			},
			want: yearVal.String(),
		},
		{
			name: "datetime",
			typ:  datetimeType,
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, datetimeVal, false, mp))
			},
			want: datetimeVal.String(),
		},
		{
			name: "timestamp",
			typ:  timestampType,
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, timestampVal, false, mp))
			},
			want: timestampVal.String2(loc, timestampType.Scale),
		},
		{
			name: "time",
			typ:  timeType,
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, timeVal, false, mp))
			},
			want: timeVal.String(),
		},
		{
			name: "year",
			typ:  types.T_year.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, yearVal, false, mp))
			},
			want: yearVal.String(),
		},
		{
			name: "uuid",
			typ:  types.T_uuid.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, uuidVal, false, mp))
			},
			want: uuidVal.String(),
		},
		{
			name: "enum",
			typ:  types.T_enum.ToType(),
			append: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixed(vec, types.Enum(5), false, mp))
			},
			want: "5",
		},
		{
			name: "unsupported json",
			typ:  types.T_json.ToType(),
			append: func(vec *vector.Vector) {
				value, err := types.ParseStringToByteJson(`{"k":1}`)
				require.NoError(t, err)
				encoded, err := types.EncodeJson(value)
				require.NoError(t, err)
				require.NoError(t, vector.AppendBytes(vec, encoded, false, mp))
			},
			wantErr: "not supported",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vec := vector.NewVec(tt.typ, mp)
			defer vec.Free(mp)
			tt.append(vec)

			got, err := formatPickKeyVectorValueAsString(ses, vec, 0)
			if tt.wantErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestPickKeyDecimal256AndYearPaths(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mp.Free(nil)

	ses := newValidateSession(t)
	decType := types.New(types.T_decimal256, 65, 30)
	decVal, err := types.ParseDecimal256("42.000000000000000000000000000000", decType.Width, decType.Scale)
	require.NoError(t, err)
	yearVal, err := types.ParseMoYear("2025")
	require.NoError(t, err)

	decVec := vector.NewVec(decType, mp)
	defer decVec.Free(mp)
	require.NoError(t, appendNumericStringToVec(decVec, decVal.Format(decType.Scale), decType, time.UTC, mp))
	require.Equal(t, decVal, extractPKVal(decVec, 0))
	decString, err := formatPickKeyVectorValueAsString(ses, decVec, 0)
	require.NoError(t, err)
	require.Equal(t, decVal.Format(decType.Scale), decString)

	decStrVec := vector.NewVec(decType, mp)
	defer decStrVec.Free(mp)
	require.NoError(t, appendStrValToVec(decStrVec, decVal.Format(decType.Scale), decType, time.UTC, mp))
	require.Equal(t, decVal, extractPKVal(decStrVec, 0))

	yearVec := vector.NewVec(types.T_year.ToType(), mp)
	defer yearVec.Free(mp)
	require.NoError(t, appendNumericStringToVec(yearVec, yearVal.String(), types.T_year.ToType(), time.UTC, mp))
	require.Equal(t, yearVal, extractPKVal(yearVec, 0))
	yearString, err := formatPickKeyVectorValueAsString(ses, yearVec, 0)
	require.NoError(t, err)
	require.Equal(t, yearVal.String(), yearString)

	yearStrVec := vector.NewVec(types.T_year.ToType(), mp)
	defer yearStrVec.Free(mp)
	require.NoError(t, appendStrValToVec(yearStrVec, "2025", types.T_year.ToType(), time.UTC, mp))
	require.Equal(t, yearVal, extractPKVal(yearStrVec, 0))
}

type pickStreamingExecutor struct {
	result executor.Result
	err    error
	sql    string
}

func (e *pickStreamingExecutor) Exec(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
	e.sql = sql
	if e.err != nil {
		return executor.Result{}, e.err
	}
	if streamCh, _, ok := opts.Streaming(); ok {
		streamCh <- e.result
		return executor.Result{}, nil
	}
	return e.result, nil
}

func (e *pickStreamingExecutor) ExecTxn(ctx context.Context, execFunc func(txn executor.TxnExecutor) error, opts executor.Options) error {
	return nil
}

func newPickStreamingBackExecForTest(t *testing.T, ses *Session, exec executor.SQLExecutor) *backExec {
	t.Helper()

	if ses.respr == nil {
		ses.respr = &NullResp{}
	}
	if ses.txnCompileCtx == nil {
		ses.txnCompileCtx = InitTxnCompilerContext("")
	}
	ses.SetDatabaseName("pick_test")

	rt := moruntime.NewRuntime(
		metadata.ServiceType_CN,
		ses.GetService(),
		nil,
		moruntime.WithClock(clock.NewHLCClock(func() int64 { return time.Now().UnixNano() }, 0)),
	)
	moruntime.SetupServiceBasedRuntime(ses.GetService(), rt)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, exec)

	backSes := &backSession{}
	backSes.service = ses.GetService()
	backSes.txnHandler = InitTxnHandler(ses.GetService(), nil, context.Background(), nil)
	return &backExec{backSes: backSes}
}

func buildPickStreamingBatch(t *testing.T, mp *mpool.MPool, colTypes []types.Type, rows [][]any) *batch.Batch {
	t.Helper()

	bat := batch.NewWithSize(len(colTypes))
	for i, typ := range colTypes {
		bat.Vecs[i] = vector.NewVec(typ, mp)
	}

	for _, row := range rows {
		require.Len(t, row, len(colTypes))
		for colIdx, val := range row {
			switch typed := val.(type) {
			case int64:
				require.NoError(t, vector.AppendFixed(bat.Vecs[colIdx], typed, false, mp))
			case types.Decimal256:
				require.NoError(t, vector.AppendFixed(bat.Vecs[colIdx], typed, false, mp))
			case types.MoYear:
				require.NoError(t, vector.AppendFixed(bat.Vecs[colIdx], typed, false, mp))
			case string:
				require.NoError(t, vector.AppendBytes(bat.Vecs[colIdx], []byte(typed), false, mp))
			default:
				require.Failf(t, "unsupported test row type", "col %d has value %#v", colIdx, val)
			}
		}
	}
	bat.SetRowCount(len(rows))
	return bat
}

func TestDirectPickCloneCommit(t *testing.T) {
	fork, commit := types.BuildTS(5, 0), types.BuildTS(6, 1)
	direct := branchMetaInfo{
		lcaTableId:          1,
		pathFromLCAToTar:    []uint64{1},
		pathFromLCAToBase:   []uint64{1, 2},
		pathFromLCAToBaseTS: []types.TS{{}, fork},
	}
	require.True(t, direct.directPickCloneCommit(1, 2, commit))
	require.False(t, direct.directPickCloneCommit(1, 2, fork))
	require.False(t, direct.directPickCloneCommit(1, 2, fork.Prev()))
	require.False(t, direct.directPickCloneCommit(2, 1, commit))
	require.False(t, direct.directPickCloneCommit(1, 3, commit))
	for _, change := range []func(*branchMetaInfo){
		func(m *branchMetaInfo) { m.pathFromLCAToTar = []uint64{1, 3} },
		func(m *branchMetaInfo) { m.pathFromLCAToBase = []uint64{1, 3, 2} },
		func(m *branchMetaInfo) { m.pathFromLCAToBaseLineageOnly = []bool{false, true} },
		func(m *branchMetaInfo) { m.pathFromLCAToBaseClearsRows = []bool{false, true} },
		func(m *branchMetaInfo) { m.pathFromLCAToBaseTS = []types.TS{{}, {}} },
	} {
		m := direct
		change(&m)
		require.False(t, m.directPickCloneCommit(1, 2, commit))
	}
}

type pickCommitHandle struct {
	stubEngineChangesHandle
	closed bool
}

func (h *pickCommitHandle) Close() error {
	h.closed = true
	return nil
}

func TestScanPickParentCommit(t *testing.T) {
	mp := mpool.MustNewZero()
	keys, err := databranchutils.NewBranchHashmap(databranchutils.WithBranchHashmapShardCount(1))
	require.NoError(t, err)
	defer keys.Close()
	scan := func(ctx context.Context, handle *pickCommitHandle) error {
		err := scanPickParentCommit(ctx, mp, handle, dataBranchKeySet{keys}, 1, types.T_int64)
		require.True(t, handle.closed)
		require.Zero(t, mp.CurrNB())
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	h := &pickCommitHandle{}
	require.ErrorIs(t, scan(ctx, h), context.Canceled)
	require.Zero(t, h.idx)

	ctx = context.Background()
	gap := moerr.NewFileNotFound(ctx, "clone commit history")
	data := func() *batch.Batch {
		return buildHashDiffDataBatch(t, mp, [][]any{{int64(1), "a", "b", "c"}})
	}
	h = &pickCommitHandle{}
	h.responses = []stubEngineChangesHandleResponse{
		{data: data()},
		{data: data(), tombstone: data(), err: gap},
	}
	require.ErrorIs(t, scan(ctx, h), gap)
	require.Equal(t, 2, h.idx)
}
