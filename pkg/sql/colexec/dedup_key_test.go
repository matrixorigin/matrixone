// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package colexec

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestFormatDedupKeyDecodesFloatIdentity(t *testing.T) {
	pool := mpool.MustNewZero()
	packer := types.NewPacker()
	defer packer.Close()

	packer.EncodeFloat32(1)
	float32Key := append([]byte(nil), packer.Bytes()...)
	packer.Reset()
	packer.EncodeFloat64(math.Copysign(0, -1))
	float64Key := append([]byte(nil), packer.Bytes()...)

	vec := vector.NewVec(types.T_varchar.ToType())
	defer vec.Free(pool)
	require.NoError(t, vector.AppendBytes(vec, float32Key, false, pool))
	require.NoError(t, vector.AppendBytes(vec, float64Key, false, pool))

	got, err := FormatDedupKey(vec, 0, []plan.Type{{Id: int32(types.T_float32)}})
	require.NoError(t, err)
	require.Equal(t, "1", got)

	got, err = FormatDedupKey(vec, 1, []plan.Type{{Id: int32(types.T_float64)}})
	require.NoError(t, err)
	require.Equal(t, "-0", got)
}

func TestFormatDedupKeyRejectsMalformedEncodedIdentity(t *testing.T) {
	pool := mpool.MustNewZero()
	vec := vector.NewVec(types.T_varchar.ToType())
	defer vec.Free(pool)
	require.NoError(t, vector.AppendBytes(vec, []byte{0xff}, false, pool))

	_, err := FormatDedupKey(vec, 0, []plan.Type{{Id: int32(types.T_float64)}})
	require.Error(t, err)

	_, err = FormatDedupKey(vec, 0, []plan.Type{
		{Id: int32(types.T_float64)},
		{Id: int32(types.T_int64)},
	})
	require.Error(t, err)
}

func TestFormatDedupKeyBinaryWeight(t *testing.T) {
	pool := mpool.MustNewZero()
	v := vector.NewVec(types.T_varbinary.ToType())
	defer v.Free(pool)
	require.NoError(t, vector.AppendBytes(v, []byte{0x0e, 0xb9, 0x00}, false, pool))
	got, err := FormatDedupKey(v, 0, []plan.Type{{Id: int32(types.T_varchar)}})
	require.NoError(t, err)
	require.Equal(t, "0x0eb900", got)
	got, err = FormatDedupKey(v, 0, []plan.Type{{Id: int32(types.T_char)}})
	require.NoError(t, err)
	require.Equal(t, "0x0eb900", got)
}

func TestFormatDedupWarningDerivedExpr(t *testing.T) {
	pool := mpool.MustNewZero()
	v := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(v, []byte("abc-original"), false, pool))
	enum := vector.NewVec(types.T_enum.ToType())
	require.NoError(t, vector.AppendFixed(enum, types.Enum(2), false, pool))
	bat := batch.NewWithSize(2)
	bat.Vecs[0], bat.Vecs[1] = v, enum
	bat.SetRowCount(1)
	defer bat.Clean(pool)
	textType := plan.Type{Id: int32(types.T_varchar)}
	enumType := plan.Type{Id: int32(types.T_enum), Enumvalues: "red,blue"}
	col := func(pos int32, typ plan.Type) *plan.Expr {
		return &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
	}
	wrap := func(id int32, args ...*plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{Obj: int64(id) << 32}, Args: args}}}
	}
	for _, id := range []int32{function.UNICODE_CI_KEY, function.SUBSTRING, function.LEFT, function.INDEX_BINARY_PREFIX, function.CAST} {
		got, ok := formatDedupWarningExpr(bat, 0, wrap(id, col(0, textType)), "uk", []plan.Type{textType})
		require.True(t, ok)
		require.Equal(t, "abc-original", got)
	}
	got, ok := formatDedupWarningExpr(bat, 0, wrap(function.SERIAL, wrap(function.UNICODE_CI_KEY, col(0, textType)), wrap(function.CAST, col(1, enumType))), "uk", []plan.Type{textType, enumType})
	require.True(t, ok)
	require.Equal(t, "(abc-original,blue)", got)
	for _, tc := range []struct {
		lit  *plan.Literal
		typ  plan.Type
		want string
	}{
		{&plan.Literal{Value: &plan.Literal_Bval{Bval: true}}, plan.Type{Id: int32(types.T_bool)}, "true"},
		{&plan.Literal{Value: &plan.Literal_Fval{Fval: 1.25}}, plan.Type{Id: int32(types.T_float32)}, "1.25"},
		{&plan.Literal{Value: &plan.Literal_Dval{Dval: 2.5}}, plan.Type{Id: int32(types.T_float64)}, "2.5"},
		{&plan.Literal{Value: &plan.Literal_Decimal64Val{Decimal64Val: &plan.Decimal64{A: 123}}}, plan.Type{Id: int32(types.T_decimal64), Scale: 2}, "1.23"},
		{&plan.Literal{Value: &plan.Literal_Decimal128Val{Decimal128Val: &plan.Decimal128{A: 123}}}, plan.Type{Id: int32(types.T_decimal128), Scale: 2}, "1.23"},
		{&plan.Literal{Value: &plan.Literal_Dateval{Dateval: 0}}, plan.Type{Id: int32(types.T_date)}, types.Date(0).String()},
		{&plan.Literal{Value: &plan.Literal_Datetimeval{Datetimeval: 0}}, plan.Type{Id: int32(types.T_datetime)}, types.Datetime(0).String2(0)},
		{&plan.Literal{Value: &plan.Literal_Timestampval{Timestampval: 0}}, plan.Type{Id: int32(types.T_timestamp)}, types.Timestamp(0).String2(time.Local, 0)},
		{&plan.Literal{Value: &plan.Literal_Timeval{Timeval: 0}}, plan.Type{Id: int32(types.T_time)}, types.Time(0).String2(0)},
		{&plan.Literal{Value: &plan.Literal_EnumVal{EnumVal: 2}}, enumType, "blue"},
	} {
		got, ok := formatDedupWarningExpr(nil, 0, &plan.Expr{Typ: tc.typ, Expr: &plan.Expr_Lit{Lit: tc.lit}}, "uk", []plan.Type{tc.typ})
		require.True(t, ok, tc.lit)
		require.Equal(t, tc.want, got)
	}
}

func TestDedupWarningFormattingFallbackAndMissingMetadata(t *testing.T) {
	pool := mpool.MustNewZero()
	vec := vector.NewVec(types.T_varchar.ToType())
	defer vec.Free(pool)
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeInt32(1)
	packer.EncodeInt32(2)
	require.NoError(t, vector.AppendBytes(vec, packer.Bytes(), false, pool))
	typ := plan.Type{Id: int32(types.T_varchar)}
	key, err := formatDedupWarningKey(vec, 0, catalog.IndexTableIndexColName, []plan.Type{typ})
	require.NoError(t, err)
	require.Contains(t, key, "1")
	require.Contains(t, key, "2")
	for _, row := range []int{-1, 1} {
		_, err := formatDedupWarningKey(vec, row, "uk", []plan.Type{typ})
		require.Error(t, err)
	}
	_, err = formatDedupWarningKey(nil, 0, "uk", []plan.Type{typ})
	require.Error(t, err)
	budget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	warnings := process.NewWarningDiagnosticBatch(64, false, budget)
	defer warnings.Discard()
	RecordDuplicateWarning(nil, vec, 0, "uk", []plan.Type{typ})
	RecordDuplicateWarning(warnings, nil, 0, "uk", []plan.Type{typ})
	RecordDuplicateWarning(warnings, vec, 0, catalog.IndexTableIndexColName, []plan.Type{typ})
	RecordDuplicateWarningForBatch(warnings, nil, 0, []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 123}}}}, "uk", []plan.Type{typ})
	RecordDuplicateWarningForBatch(warnings, nil, 0, []*plan.Expr{{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: string(packer.Bytes())}}}}}, "uk", []plan.Type{{Id: int32(types.T_int32)}, {Id: int32(types.T_int32)}})
	total, records, owner, charge, _ := warnings.Take()
	defer owner.Release(charge)
	require.EqualValues(t, 4, total)
	require.Len(t, records, 2)
	require.Contains(t, records[1].Message, "(1,2)")
}
