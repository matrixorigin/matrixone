// Copyright 2024 Matrix Origin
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

package compile

import (
	"context"
	"encoding/hex"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestExactFloatFuzzyCheckPreservesStorageIdentity(t *testing.T) {
	mp, err := mpool.NewMPool("test_exact_float_fuzzy_check", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	packer := types.NewPacker()
	defer packer.Close()
	encode := func(value float64) []byte {
		packer.Reset()
		packer.EncodeFloat64(value)
		return append([]byte(nil), packer.GetBuf()...)
	}

	positiveZero := encode(0)
	negativeZero := encode(math.Copysign(0, -1))
	nanPayload0 := encode(math.Float64frombits(0x7ff8000000000000))
	nanPayload1 := encode(math.Float64frombits(0x7ff8000000000001))

	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	defer vec.Free(mp)
	for _, key := range [][]byte{positiveZero, negativeZero, nanPayload0, nanPayload1} {
		require.NoError(t, vector.AppendBytes(vec, key, false, mp))
	}

	f := &fuzzyCheck{
		db:            "db",
		tbl:           "t",
		attr:          "k",
		exactFloatKey: true,
		col: &plan.ColDef{
			Name: "k",
			Typ:  plan.Type{Id: int32(types.T_float64)},
		},
	}
	require.NoError(t, f.firstlyCheck(context.Background(), vec),
		"signed zero and distinct NaN payloads are distinct primary keys")

	keys, err := f.genCollsionKeys(vec)
	require.NoError(t, err)
	require.Equal(t, []string{
		"unhex('" + hex.EncodeToString(positiveZero) + "')",
		"unhex('" + hex.EncodeToString(negativeZero) + "')",
		"unhex('" + hex.EncodeToString(nanPayload0) + "')",
		"unhex('" + hex.EncodeToString(nanPayload1) + "')",
	}, keys[0])
	f.condition = strings.Join(keys[0], ", ")
	require.Equal(t,
		"select serial(k) from `db`.`t` where serial(k) in ("+f.condition+") group by serial(k) having count(*) > 1 limit 1;",
		f.duplicateCheckSQL())

	require.NoError(t, vector.AppendBytes(vec, negativeZero, false, mp))
	err = f.firstlyCheck(context.Background(), vec)
	require.ErrorContains(t, err, "Duplicate entry '-0'")

	_, err = f.exactFloatKeyDisplay([]byte{0xff})
	require.Error(t, err)
}

func TestFuzzyCheckDuplicateSQLModes(t *testing.T) {
	compound := &fuzzyCheck{
		db:           "db",
		tbl:          "t",
		condition:    "(a = 1 and b = 2)",
		isCompound:   true,
		compoundCols: []*plan.ColDef{{Name: "a"}, {Name: "b"}},
	}
	require.Equal(t,
		"select serial(a, b) from `db`.`t` where (a = 1 and b = 2) group by serial(a, b) having count(*) > 1 limit 1;",
		compound.duplicateCheckSQL())

	hidden := &fuzzyCheck{
		db:               "db",
		tbl:              "hidden",
		attr:             "k",
		condition:        "1, 2",
		onlyInsertHidden: true,
	}
	require.Equal(t,
		"select k from `db`.`hidden` where k in (1, 2) group by k having count(*) > 1 limit 1;",
		hidden.duplicateCheckSQL())
}

func TestExactFloatBackgroundSQLCheckFormatsDuplicateIdentity(t *testing.T) {
	proc := testutil.NewProcess(t)
	compile := &Compile{
		proc: proc,
		pn:   &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{}}},
	}
	f := &fuzzyCheck{
		db:            "db",
		tbl:           "t",
		attr:          "k",
		exactFloatKey: true,
		col: &plan.ColDef{
			Name: "k",
			Typ:  plan.Type{Id: int32(types.T_float64)},
		},
	}

	check := func(t *testing.T, key []byte) error {
		memResult := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, proc.Mp())
		memResult.NewBatchWithRowCount(1)
		require.NoError(t, executor.AppendBytesRows(memResult, 0, [][]byte{key}))
		rt := moruntime.ServiceRuntime(proc.GetService())
		oldExecutor, hadOldExecutor := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
		newExecutor := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			require.Equal(t, f.duplicateCheckSQL(), sql)
			return memResult.GetResult(), nil
		})
		rt.SetGlobalVariables(moruntime.InternalSQLExecutor, newExecutor)
		t.Cleanup(func() {
			if hadOldExecutor {
				rt.SetGlobalVariables(moruntime.InternalSQLExecutor, oldExecutor)
			} else {
				rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, newExecutor)
			}
		})
		return f.backgroundSQLCheck(compile)
	}

	t.Run("decoded duplicate", func(t *testing.T) {
		packer := types.NewPacker()
		defer packer.Close()
		packer.EncodeFloat64(math.Copysign(0, -1))
		err := check(t, append([]byte(nil), packer.GetBuf()...))
		require.ErrorContains(t, err, "Duplicate entry '-0'")
	})

	t.Run("malformed identity", func(t *testing.T) {
		require.Error(t, check(t, []byte{0xff}))
	})
}

func TestVectorToStringNullHandling(t *testing.T) {
	mp, err := mpool.NewMPool("test_vectorToString", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	t.Run("per_row_null_check", func(t *testing.T) {
		// Vector with mix of NULLs and values
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, int64(42), false, mp))
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(vec, int64(99), false, mp))
		defer vec.Free(mp)

		// Non-NULL row should return value
		s, err := vectorToString(vec, 0)
		require.NoError(t, err)
		require.Equal(t, "42", s)

		// NULL row should return empty string
		s, err = vectorToString(vec, 1)
		require.NoError(t, err)
		require.Equal(t, "", s)

		// Non-NULL row after NULL should still return value
		s, err = vectorToString(vec, 2)
		require.NoError(t, err)
		require.Equal(t, "99", s)
	})

	t.Run("all_nulls", func(t *testing.T) {
		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
		defer vec.Free(mp)

		s, err := vectorToString(vec, 0)
		require.NoError(t, err)
		require.Equal(t, "", s)

		s, err = vectorToString(vec, 1)
		require.NoError(t, err)
		require.Equal(t, "", s)
	})

	t.Run("varchar_values", func(t *testing.T) {
		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendBytes(vec, []byte("hello"), false, mp))
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp)) // NULL
		defer vec.Free(mp)

		s, err := vectorToString(vec, 0)
		require.NoError(t, err)
		require.Equal(t, "hello", s)

		s, err = vectorToString(vec, 1)
		require.NoError(t, err)
		require.Equal(t, "", s)
	})

	// Cover more type branches in vectorToString
	t.Run("bool", func(t *testing.T) {
		vec := vector.NewVec(types.T_bool.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, true, false, mp))
		require.NoError(t, vector.AppendFixed(vec, false, true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(vec, false, false, mp))
		defer vec.Free(mp)

		s, _ := vectorToString(vec, 0)
		require.Equal(t, "true", s)
		s, _ = vectorToString(vec, 1)
		require.Equal(t, "", s) // NULL
		s, _ = vectorToString(vec, 2)
		require.Equal(t, "false", s)
	})

	t.Run("int_types", func(t *testing.T) {
		// int8
		vec8 := vector.NewVec(types.T_int8.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec8, int8(7), false, mp))
		require.NoError(t, vector.AppendFixed(vec8, int8(0), true, mp))
		defer vec8.Free(mp)
		s, _ := vectorToString(vec8, 0)
		require.Equal(t, "7", s)
		s, _ = vectorToString(vec8, 1)
		require.Equal(t, "", s)

		// int16
		vec16 := vector.NewVec(types.T_int16.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec16, int16(16), false, mp))
		require.NoError(t, vector.AppendFixed(vec16, int16(0), true, mp))
		defer vec16.Free(mp)
		s, _ = vectorToString(vec16, 0)
		require.Equal(t, "16", s)
		s, _ = vectorToString(vec16, 1)
		require.Equal(t, "", s)

		// int32
		vec32 := vector.NewVec(types.T_int32.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec32, int32(32), false, mp))
		require.NoError(t, vector.AppendFixed(vec32, int32(0), true, mp))
		defer vec32.Free(mp)
		s, _ = vectorToString(vec32, 0)
		require.Equal(t, "32", s)
		s, _ = vectorToString(vec32, 1)
		require.Equal(t, "", s)
	})

	t.Run("uint_types", func(t *testing.T) {
		vec8 := vector.NewVec(types.T_uint8.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec8, uint8(8), false, mp))
		require.NoError(t, vector.AppendFixed(vec8, uint8(0), true, mp))
		defer vec8.Free(mp)
		s, _ := vectorToString(vec8, 0)
		require.Equal(t, "8", s)
		s, _ = vectorToString(vec8, 1)
		require.Equal(t, "", s)

		vec16 := vector.NewVec(types.T_uint16.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec16, uint16(16), false, mp))
		require.NoError(t, vector.AppendFixed(vec16, uint16(0), true, mp))
		defer vec16.Free(mp)
		s, _ = vectorToString(vec16, 0)
		require.Equal(t, "16", s)

		vec32 := vector.NewVec(types.T_uint32.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec32, uint32(32), false, mp))
		require.NoError(t, vector.AppendFixed(vec32, uint32(0), true, mp))
		defer vec32.Free(mp)
		s, _ = vectorToString(vec32, 0)
		require.Equal(t, "32", s)

		vec64 := vector.NewVec(types.T_uint64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec64, uint64(64), false, mp))
		require.NoError(t, vector.AppendFixed(vec64, uint64(0), true, mp))
		defer vec64.Free(mp)
		s, _ = vectorToString(vec64, 0)
		require.Equal(t, "64", s)
	})

	t.Run("float_types", func(t *testing.T) {
		vec32 := vector.NewVec(types.T_float32.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec32, float32(1.5), false, mp))
		require.NoError(t, vector.AppendFixed(vec32, float32(0), true, mp))
		defer vec32.Free(mp)
		s, _ := vectorToString(vec32, 0)
		require.Equal(t, "1.5", s)
		s, _ = vectorToString(vec32, 1)
		require.Equal(t, "", s)

		vec64 := vector.NewVec(types.T_float64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec64, float64(2.5), false, mp))
		require.NoError(t, vector.AppendFixed(vec64, float64(0), true, mp))
		defer vec64.Free(mp)
		s, _ = vectorToString(vec64, 0)
		require.Equal(t, "2.5", s)
		s, _ = vectorToString(vec64, 1)
		require.Equal(t, "", s)
	})

	t.Run("decimal_types", func(t *testing.T) {
		dec64 := vector.NewVec(types.New(types.T_decimal64, 10, 2), mp)
		d64, _ := types.Decimal64FromFloat64(3.14, 64, 2)
		require.NoError(t, vector.AppendFixed(dec64, d64, false, mp))
		require.NoError(t, vector.AppendFixed(dec64, d64, true, mp)) // NULL
		defer dec64.Free(mp)
		s, _ := vectorToString(dec64, 0)
		require.NotEmpty(t, s)
		s, _ = vectorToString(dec64, 1)
		require.Equal(t, "", s)

		dec128 := vector.NewVec(types.New(types.T_decimal128, 20, 2), mp)
		d128, _ := types.Decimal128FromFloat64(6.28, 128, 2)
		require.NoError(t, vector.AppendFixed(dec128, d128, false, mp))
		require.NoError(t, vector.AppendFixed(dec128, d128, true, mp))
		defer dec128.Free(mp)
		s, _ = vectorToString(dec128, 0)
		require.NotEmpty(t, s)
		s, _ = vectorToString(dec128, 1)
		require.Equal(t, "", s)
	})

	t.Run("bit_type", func(t *testing.T) {
		vec := vector.NewVec(types.T_bit.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, uint64(0xFF), false, mp))
		require.NoError(t, vector.AppendFixed(vec, uint64(0), true, mp))
		defer vec.Free(mp)
		s, _ := vectorToString(vec, 0)
		require.Equal(t, "255", s)
		s, _ = vectorToString(vec, 1)
		require.Equal(t, "", s)
	})

	t.Run("char_text_blob", func(t *testing.T) {
		for _, oid := range []types.T{types.T_char, types.T_text, types.T_blob, types.T_binary, types.T_varbinary} {
			vec := vector.NewVec(oid.ToType(), mp)
			require.NoError(t, vector.AppendBytes(vec, []byte("data"), false, mp))
			require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
			defer vec.Free(mp)
			s, _ := vectorToString(vec, 0)
			require.Equal(t, "data", s, "type %v", oid)
			s, _ = vectorToString(vec, 1)
			require.Equal(t, "", s, "NULL for type %v", oid)
		}
	})

	t.Run("uuid", func(t *testing.T) {
		vec := vector.NewVec(types.T_uuid.ToType(), mp)
		u, _ := types.ParseUuid("12345678-1234-1234-1234-123456789abc")
		require.NoError(t, vector.AppendFixed(vec, u, false, mp))
		require.NoError(t, vector.AppendFixed(vec, u, true, mp))
		defer vec.Free(mp)
		s, _ := vectorToString(vec, 0)
		require.NotEmpty(t, s)
		s, _ = vectorToString(vec, 1)
		require.Equal(t, "", s)
	})

	t.Run("date_time_types", func(t *testing.T) {
		// date
		dv := vector.NewVec(types.T_date.ToType(), mp)
		d, _ := types.ParseDateCast("2024-01-15")
		require.NoError(t, vector.AppendFixed(dv, d, false, mp))
		require.NoError(t, vector.AppendFixed(dv, d, true, mp))
		defer dv.Free(mp)
		s, _ := vectorToString(dv, 0)
		require.Contains(t, s, "2024")
		s, _ = vectorToString(dv, 1)
		require.Equal(t, "", s)

		// time
		tv := vector.NewVec(types.T_time.ToType(), mp)
		tm, _ := types.ParseTime("12:30:45", 0)
		require.NoError(t, vector.AppendFixed(tv, tm, false, mp))
		require.NoError(t, vector.AppendFixed(tv, tm, true, mp))
		defer tv.Free(mp)
		s, _ = vectorToString(tv, 0)
		require.Contains(t, s, "12")
		s, _ = vectorToString(tv, 1)
		require.Equal(t, "", s)

		// datetime
		dtv := vector.NewVec(types.New(types.T_datetime, 0, 0), mp)
		dt, _ := types.ParseDatetime("2024-01-15 12:30:45", 0)
		require.NoError(t, vector.AppendFixed(dtv, dt, false, mp))
		require.NoError(t, vector.AppendFixed(dtv, dt, true, mp))
		defer dtv.Free(mp)
		s, _ = vectorToString(dtv, 0)
		require.Contains(t, s, "2024")
		s, _ = vectorToString(dtv, 1)
		require.Equal(t, "", s)

		// timestamp
		tsv := vector.NewVec(types.New(types.T_timestamp, 0, 0), mp)
		ts, _ := types.ParseTimestamp(time.Local, "2024-01-15 12:30:45", 0)
		require.NoError(t, vector.AppendFixed(tsv, ts, false, mp))
		require.NoError(t, vector.AppendFixed(tsv, ts, true, mp))
		defer tsv.Free(mp)
		s, _ = vectorToString(tsv, 0)
		require.Contains(t, s, "2024")
		s, _ = vectorToString(tsv, 1)
		require.Equal(t, "", s)

		// year
		yv := vector.NewVec(types.T_year.ToType(), mp)
		require.NoError(t, vector.AppendFixed(yv, types.MoYear(2024), false, mp))
		require.NoError(t, vector.AppendFixed(yv, types.MoYear(0), true, mp))
		defer yv.Free(mp)
		s, _ = vectorToString(yv, 0)
		require.Contains(t, s, "2024")
		s, _ = vectorToString(yv, 1)
		require.Equal(t, "", s)
	})

	t.Run("enum_type", func(t *testing.T) {
		vec := vector.NewVec(types.T_enum.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, types.Enum(3), false, mp))
		require.NoError(t, vector.AppendFixed(vec, types.Enum(0), true, mp))
		defer vec.Free(mp)
		s, _ := vectorToString(vec, 0)
		require.Equal(t, "3", s)
		s, _ = vectorToString(vec, 1)
		require.Equal(t, "", s)
	})

	t.Run("json_type", func(t *testing.T) {
		vec := vector.NewVec(types.T_json.ToType(), mp)
		bj, _ := types.ParseStringToByteJson(`{"key":"val"}`)
		bjBytes, _ := bj.Marshal()
		require.NoError(t, vector.AppendBytes(vec, bjBytes, false, mp))
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
		defer vec.Free(mp)
		s, _ := vectorToString(vec, 0)
		require.Contains(t, s, "key")
		s, _ = vectorToString(vec, 1)
		require.Equal(t, "", s)
	})
}

func TestFirstlyCheckSkipsNulls(t *testing.T) {
	mp, err := mpool.NewMPool("test_firstlyCheck", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	t.Run("all_nulls_no_error", func(t *testing.T) {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp))
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp))
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp))
		defer vec.Free(mp)

		f := &fuzzyCheck{attr: "pk"}
		err := f.firstlyCheck(context.Background(), vec)
		require.NoError(t, err, "all-NULL rows must not trigger duplicate error")
	})

	t.Run("nulls_mixed_with_distinct_values", func(t *testing.T) {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, int64(1), false, mp))
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(vec, int64(2), false, mp))
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp)) // NULL
		defer vec.Free(mp)

		f := &fuzzyCheck{attr: "pk"}
		err := f.firstlyCheck(context.Background(), vec)
		require.NoError(t, err, "NULLs should be skipped, 1 and 2 are distinct")
	})

	t.Run("real_dup_still_caught", func(t *testing.T) {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, int64(5), false, mp))
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp))  // NULL
		require.NoError(t, vector.AppendFixed(vec, int64(5), false, mp)) // dup!
		defer vec.Free(mp)

		f := &fuzzyCheck{attr: "pk"}
		err := f.firstlyCheck(context.Background(), vec)
		require.Error(t, err, "real duplicate must be caught")
		require.Contains(t, err.Error(), "Duplicate entry")
	})

	t.Run("compound_all_nulls_no_error", func(t *testing.T) {
		// Compound key: all rows are NULL (serial() propagated)
		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
		defer vec.Free(mp)

		f := &fuzzyCheck{
			attr:       "__mo_cpkey_col",
			isCompound: true,
			compoundCols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
			},
		}
		err := f.firstlyCheck(context.Background(), vec)
		require.NoError(t, err, "compound all-NULL rows must not trigger duplicate error")
	})

	t.Run("compound_mixed_nulls_distinct", func(t *testing.T) {
		packer := types.NewPacker()
		defer packer.Close()

		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		// Row 0: packed (1, 10) — non-NULL
		packer.Reset()
		packer.EncodeInt64(1)
		packer.EncodeInt64(10)
		require.NoError(t, vector.AppendBytes(vec, packer.GetBuf(), false, mp))
		// Row 1: NULL
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
		// Row 2: packed (2, 20) — non-NULL
		packer.Reset()
		packer.EncodeInt64(2)
		packer.EncodeInt64(20)
		require.NoError(t, vector.AppendBytes(vec, packer.GetBuf(), false, mp))
		defer vec.Free(mp)

		f := &fuzzyCheck{
			attr:       "__mo_cpkey_col",
			isCompound: true,
			compoundCols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
			},
		}
		err := f.firstlyCheck(context.Background(), vec)
		require.NoError(t, err, "NULLs should be skipped, (1,10) and (2,20) are distinct")
	})

	t.Run("compound_dup_caught", func(t *testing.T) {
		packer := types.NewPacker()
		defer packer.Close()

		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		// Row 0: packed (1, 10)
		packer.Reset()
		packer.EncodeInt64(1)
		packer.EncodeInt64(10)
		require.NoError(t, vector.AppendBytes(vec, packer.GetBuf(), false, mp))
		// Row 1: NULL
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
		// Row 2: packed (1, 10) — duplicate!
		packer.Reset()
		packer.EncodeInt64(1)
		packer.EncodeInt64(10)
		require.NoError(t, vector.AppendBytes(vec, packer.GetBuf(), false, mp))
		defer vec.Free(mp)

		f := &fuzzyCheck{
			attr:       "__mo_cpkey_col",
			isCompound: true,
			compoundCols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
			},
		}
		err := f.firstlyCheck(context.Background(), vec)
		require.Error(t, err, "compound duplicate must be caught")
		require.Contains(t, err.Error(), "Duplicate entry")
	})
}

func TestGenCollsionKeysSkipsNulls(t *testing.T) {
	mp, err := mpool.NewMPool("test_genCollsionKeys", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	t.Run("non_compound_filters_nulls", func(t *testing.T) {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, int64(1), false, mp))
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(vec, int64(3), false, mp))
		defer vec.Free(mp)

		f := &fuzzyCheck{attr: "pk"}
		keys, err := f.genCollsionKeys(vec)
		require.NoError(t, err)
		require.Len(t, keys[0], 2, "should only have 2 non-NULL keys")
	})

	t.Run("non_compound_all_nulls", func(t *testing.T) {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp))
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp))
		defer vec.Free(mp)

		f := &fuzzyCheck{attr: "pk"}
		keys, err := f.genCollsionKeys(vec)
		require.NoError(t, err)
		require.Len(t, keys[0], 0, "all NULLs should produce empty keys")
	})

	t.Run("compound_filters_nulls", func(t *testing.T) {
		// For compound keys, the packed tuple is a Varlena vector.
		// If ANY component column is NULL, serial() marks the tuple NULL.
		packer := types.NewPacker()
		defer packer.Close()

		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		// Row 0: non-NULL packed tuple
		packer.Reset()
		packer.EncodeInt64(1)
		packer.EncodeInt64(10)
		require.NoError(t, vector.AppendBytes(vec, packer.GetBuf(), false, mp))
		// Row 1: NULL (component column was NULL)
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
		// Row 2: non-NULL packed tuple
		packer.Reset()
		packer.EncodeInt64(2)
		packer.EncodeInt64(20)
		require.NoError(t, vector.AppendBytes(vec, packer.GetBuf(), false, mp))
		defer vec.Free(mp)

		f := &fuzzyCheck{
			attr:       "__mo_cpkey_col",
			isCompound: true,
			compoundCols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
			},
		}
		keys, err := f.genCollsionKeys(vec)
		require.NoError(t, err)
		// 2 columns, each should have 2 non-NULL entries
		require.Len(t, keys, 2)
		require.Len(t, keys[0], 2, "column a should have 2 non-NULL keys")
		require.Len(t, keys[1], 2, "column b should have 2 non-NULL keys")
	})
}

func TestFillAllNullsSkipsBackgroundCheck(t *testing.T) {
	mp, err := mpool.NewMPool("test_fill", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	t.Run("non_compound_all_nulls", func(t *testing.T) {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp))
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp))

		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vec
		bat.SetRowCount(2)
		defer func() {
			vec.Free(mp)
			bat.Clean(mp)
		}()

		f := &fuzzyCheck{attr: "pk"}
		err := f.fill(context.Background(), bat)
		require.NoError(t, err)
		require.Equal(t, 0, f.cnt, "cnt should be 0 when all keys are NULL")
		require.Equal(t, "", f.condition, "condition should be empty")
	})

	t.Run("non_compound_mixed", func(t *testing.T) {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, int64(42), false, mp))
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(vec, int64(99), false, mp))

		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vec
		bat.SetRowCount(3)
		defer func() {
			vec.Free(mp)
			bat.Clean(mp)
		}()

		f := &fuzzyCheck{attr: "pk"}
		err := f.fill(context.Background(), bat)
		require.NoError(t, err)
		require.Equal(t, 2, f.cnt, "cnt should only count non-NULL keys")
		require.NotEmpty(t, f.condition, "condition should be generated for non-NULL keys")
		// condition should contain the two non-NULL values
		require.Contains(t, f.condition, "42")
		require.Contains(t, f.condition, "99")
	})

	t.Run("compound_all_nulls", func(t *testing.T) {
		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))

		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vec
		bat.SetRowCount(2)
		defer func() {
			vec.Free(mp)
			bat.Clean(mp)
		}()

		f := &fuzzyCheck{
			attr:       "__mo_cpkey_col",
			isCompound: true,
			compoundCols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
			},
		}
		err := f.fill(context.Background(), bat)
		require.NoError(t, err)
		require.Equal(t, 0, f.cnt, "compound all-NULLs should have cnt=0")
		require.Equal(t, "", f.condition)
	})

	t.Run("compound_mixed_nulls", func(t *testing.T) {
		packer := types.NewPacker()
		defer packer.Close()

		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		// Row 0: packed (1, 10) — non-NULL
		packer.Reset()
		packer.EncodeInt64(1)
		packer.EncodeInt64(10)
		require.NoError(t, vector.AppendBytes(vec, packer.GetBuf(), false, mp))
		// Row 1: NULL
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
		// Row 2: packed (2, 20) — non-NULL
		packer.Reset()
		packer.EncodeInt64(2)
		packer.EncodeInt64(20)
		require.NoError(t, vector.AppendBytes(vec, packer.GetBuf(), false, mp))

		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vec
		bat.SetRowCount(3)
		defer func() {
			vec.Free(mp)
			bat.Clean(mp)
		}()

		f := &fuzzyCheck{
			attr:       "__mo_cpkey_col",
			isCompound: true,
			compoundCols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
			},
		}
		err := f.fill(context.Background(), bat)
		require.NoError(t, err)
		require.Equal(t, 2, f.cnt, "compound mixed should count only 2 non-NULL keys")
		require.NotEmpty(t, f.condition)
	})
}

// TestFillOnlyInsertHidden tests the hidden unique index path (onlyInsertHidden=true).
// This covers the backfill/CREATE UNIQUE INDEX path where the hidden table receives
// only the unique column values.
func TestFillOnlyInsertHidden(t *testing.T) {
	mp, err := mpool.NewMPool("test_fill_hidden", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	t.Run("hidden_with_values", func(t *testing.T) {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, int64(10), false, mp))
		require.NoError(t, vector.AppendFixed(vec, int64(20), false, mp))

		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vec
		bat.SetRowCount(2)
		defer func() {
			vec.Free(mp)
			bat.Clean(mp)
		}()

		f := &fuzzyCheck{
			attr:             "pk",
			onlyInsertHidden: true,
		}
		err := f.fill(context.Background(), bat)
		require.NoError(t, err)
		require.Equal(t, 2, f.cnt)
		require.Contains(t, f.condition, "10")
		require.Contains(t, f.condition, "20")
	})

	t.Run("hidden_dup_caught_by_firstly_check_skipped", func(t *testing.T) {
		// onlyInsertHidden skips firstlyCheck — duplicates in the hidden table
		// are caught by backgroundSQLCheck, not the in-batch check.
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, int64(5), false, mp))
		require.NoError(t, vector.AppendFixed(vec, int64(5), false, mp)) // dup value

		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vec
		bat.SetRowCount(2)
		defer func() {
			vec.Free(mp)
			bat.Clean(mp)
		}()

		f := &fuzzyCheck{
			attr:             "pk",
			onlyInsertHidden: true,
		}
		// fill should NOT error — firstlyCheck is skipped for hidden tables
		err := f.fill(context.Background(), bat)
		require.NoError(t, err)
		require.Equal(t, 2, f.cnt)
	})
}

// TestFillEndToEndConditionGeneration exercises the full fill() pipeline:
// fill() → firstlyCheck → genCollsionKeys → condition string generation
// and verifies the generated SQL condition is valid for backgroundSQLCheck.
func TestFillEndToEndConditionGeneration(t *testing.T) {
	mp, err := mpool.NewMPool("test_e2e_fill", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	t.Run("non_compound_nulls_skipped_real_dup_caught", func(t *testing.T) {
		// Multiple NULLs + a real duplicate value. firstlyCheck should catch the dup.
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, int64(7), false, mp))
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp))  // NULL
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp))  // NULL
		require.NoError(t, vector.AppendFixed(vec, int64(7), false, mp)) // dup!

		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vec
		bat.SetRowCount(4)
		defer func() {
			vec.Free(mp)
			bat.Clean(mp)
		}()

		f := &fuzzyCheck{attr: "pk"}
		err := f.fill(context.Background(), bat)
		require.Error(t, err, "real duplicate should be caught")
		require.Contains(t, err.Error(), "Duplicate entry")
	})

	t.Run("non_compound_nulls_only_skips_background_sql", func(t *testing.T) {
		// All NULLs → cnt=0, condition="" → backgroundSQLCheck would be skipped
		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))

		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vec
		bat.SetRowCount(3)
		defer func() {
			vec.Free(mp)
			bat.Clean(mp)
		}()

		f := &fuzzyCheck{attr: "name"}
		err := f.fill(context.Background(), bat)
		require.NoError(t, err)
		require.Equal(t, 0, f.cnt, "all NULLs → cnt=0 → backgroundSQLCheck skipped")
		require.Equal(t, "", f.condition)
	})

	t.Run("compound_mixed_generates_valid_condition", func(t *testing.T) {
		packer := types.NewPacker()
		defer packer.Close()

		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		// Row 0: packed (10, 100) — non-NULL
		packer.Reset()
		packer.EncodeInt64(10)
		packer.EncodeInt64(100)
		require.NoError(t, vector.AppendBytes(vec, packer.GetBuf(), false, mp))
		// Row 1: NULL
		require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
		// Row 2: packed (20, 200) — non-NULL
		packer.Reset()
		packer.EncodeInt64(20)
		packer.EncodeInt64(200)
		require.NoError(t, vector.AppendBytes(vec, packer.GetBuf(), false, mp))

		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vec
		bat.SetRowCount(3)
		defer func() {
			vec.Free(mp)
			bat.Clean(mp)
		}()

		f := &fuzzyCheck{
			attr:       "__mo_cpkey_col",
			isCompound: true,
			compoundCols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
			},
		}
		err := f.fill(context.Background(), bat)
		require.NoError(t, err)
		require.Equal(t, 2, f.cnt)
		// Condition should contain both column names
		require.Contains(t, f.condition, "a =")
		require.Contains(t, f.condition, "b =")
	})
}

func TestFillCompoundConditionUsesSingleQuotedSQLLiterals(t *testing.T) {
	mp, err := mpool.NewMPool("test_compound_condition_quotes", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	packer := types.NewPacker()
	defer packer.Close()

	dateVal := types.DateFromCalendar(2025, 1, 3)
	yearVal := types.MoYear(2024)
	decVal, err := types.ParseDecimal64("12.34", 10, 2)
	require.NoError(t, err)

	nameVal := `O'Reilly\docs`
	packer.EncodeStringType([]byte(nameVal))
	packer.EncodeDate(dateVal)
	packer.EncodeMoYear(yearVal)
	packer.EncodeDecimal64(decVal)

	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(vec, packer.GetBuf(), false, mp))

	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(1)
	defer func() {
		vec.Free(mp)
		bat.Clean(mp)
	}()

	f := &fuzzyCheck{
		attr:       "__mo_cpkey_col",
		isCompound: true,
		compoundCols: []*plan.ColDef{
			{Name: "name", Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: "d", Typ: plan.Type{Id: int32(types.T_date)}},
			{Name: "y", Typ: plan.Type{Id: int32(types.T_year)}},
			{Name: "amount", Typ: plan.Type{Id: int32(types.T_decimal64), Scale: 2}},
		},
	}

	require.NoError(t, f.fill(context.Background(), bat))
	require.Contains(t, f.condition, "name = "+sqlquote.String(nameVal))
	require.Contains(t, f.condition, "d = "+sqlquote.String(dateVal.String()))
	require.Contains(t, f.condition, "y = "+sqlquote.String(yearVal.String()))
	require.Contains(t, f.condition, "amount = "+decVal.Format(2))
	require.NotContains(t, f.condition, `"`, "fuzzyCheck SQL literals must stay valid under ANSI_QUOTES")
}

// TestConcurrentFirstlyCheck verifies that firstlyCheck is safe to call
// concurrently with independent fuzzyCheck instances (simulating concurrent INSERTs).
func TestConcurrentFirstlyCheck(t *testing.T) {
	mp, err := mpool.NewMPool("test_concurrent_fc", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	const numGoroutines = 8
	const numRows = 100

	var wg sync.WaitGroup
	errors := make(chan error, numGoroutines)

	for g := 0; g < numGoroutines; g++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			// Each goroutine creates its own vector and fuzzyCheck
			vec := vector.NewVec(types.T_int64.ToType(), mp)
			for i := 0; i < numRows; i++ {
				isNull := (i % 3) == 0 // every 3rd row is NULL
				if isNull {
					vector.AppendFixed(vec, int64(0), true, mp)
				} else {
					// Use goroutineID*numRows+i to ensure unique values across goroutines
					vector.AppendFixed(vec, int64(goroutineID*numRows+i), false, mp)
				}
			}
			defer vec.Free(mp)

			f := &fuzzyCheck{attr: "pk"}
			if err := f.firstlyCheck(context.Background(), vec); err != nil {
				errors <- err
			}
		}(g)
	}

	wg.Wait()
	close(errors)

	for err := range errors {
		t.Errorf("unexpected error: %v", err)
	}
}

// TestFuzzyFormatQuotesRune: a RuneX key renders as a quoted CHAR / VARCHAR
// literal in the background duplicate check.
func TestFuzzyFormatQuotesRune(t *testing.T) {
	mp := mpool.MustNewZero()
	rt, ok := types.NewRuneType(2, false, types.CharsetUTF8)
	require.True(t, ok)
	vec := vector.NewVec(rt, mp)
	defer vec.Free(mp)
	for _, s := range []string{"ab", "1"} {
		val, err := types.ParseValue(rt, s, nil)
		require.NoError(t, err)
		require.NoError(t, vector.AppendAny(vec, val, false, mp))
	}
	f := &fuzzyCheck{}
	got, err := f.format(vec)
	require.NoError(t, err)
	require.Equal(t, []string{"'ab'", "'1'"}, got)
}
