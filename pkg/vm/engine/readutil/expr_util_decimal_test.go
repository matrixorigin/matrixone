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

package readutil

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	sqlutil "github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/stretchr/testify/require"
)

func decimalBoundExpr(oid types.T, scale int32) *plan.Expr {
	return &plan.Expr{Typ: plan.Type{Id: int32(oid), Scale: scale}}
}

func TestNormalizeSortKeyDecimalBounds(t *testing.T) {
	enc64 := func(v types.Decimal64) []byte { return types.EncodeDecimal64(&v) }
	enc128 := func(v types.Decimal128) []byte { return types.EncodeDecimal128(&v) }
	enc256 := func(v types.Decimal256) []byte { return types.EncodeDecimal256(&v) }

	t.Run("decimal128 exact scale up and negative", func(t *testing.T) {
		value := types.Decimal128{B0_63: 1}
		got, ok := normalizeSortKeyDecimalBounds(types.New(types.T_decimal128, 20, 4), []*plan.Expr{decimalBoundExpr(types.T_decimal128, 0)}, [][]byte{enc128(value)})
		require.True(t, ok)
		require.Equal(t, uint64(10000), types.DecodeDecimal128(got[0]).B0_63)
		got, ok = normalizeSortKeyDecimalBounds(types.New(types.T_decimal128, 20, 4), []*plan.Expr{decimalBoundExpr(types.T_decimal128, 0)}, [][]byte{enc128(value.Minus())})
		require.True(t, ok)
		scaledNegative := types.DecodeDecimal128(got[0])
		require.Equal(t, (types.Decimal128{B0_63: 10000}).Minus(), scaledNegative)
		require.True(t, scaledNegative.Sign())
	})

	t.Run("decimal128 exact scale down", func(t *testing.T) {
		value := types.Decimal128{B0_63: 10000}
		got, ok := normalizeSortKeyDecimalBounds(types.New(types.T_decimal128, 20, 2), []*plan.Expr{decimalBoundExpr(types.T_decimal128, 4)}, [][]byte{enc128(value)})
		require.True(t, ok)
		require.Equal(t, uint64(100), types.DecodeDecimal128(got[0]).B0_63)
	})

	t.Run("decimal128 lossy scale down fails open", func(t *testing.T) {
		value := types.Decimal128{B0_63: 10050}
		_, ok := normalizeSortKeyDecimalBounds(types.New(types.T_decimal128, 20, 2), []*plan.Expr{decimalBoundExpr(types.T_decimal128, 4)}, [][]byte{enc128(value)})
		require.False(t, ok)
	})

	t.Run("decimal64 overflow fails open", func(t *testing.T) {
		_, ok := normalizeSortKeyDecimalBounds(types.New(types.T_decimal64, 18, 18), []*plan.Expr{decimalBoundExpr(types.T_decimal64, 0)}, [][]byte{enc64(types.Decimal64Max)})
		require.False(t, ok)
	})

	t.Run("decimal256 exact and lossy", func(t *testing.T) {
		value := types.Decimal256{B0_63: 1}
		got, ok := normalizeSortKeyDecimalBounds(types.New(types.T_decimal256, 50, 4), []*plan.Expr{decimalBoundExpr(types.T_decimal256, 0)}, [][]byte{enc256(value)})
		require.True(t, ok)
		require.Equal(t, uint64(10000), types.DecodeDecimal256(got[0]).B0_63)
		value = types.Decimal256{B0_63: 10050}
		_, ok = normalizeSortKeyDecimalBounds(types.New(types.T_decimal256, 50, 2), []*plan.Expr{decimalBoundExpr(types.T_decimal256, 4)}, [][]byte{enc256(value)})
		require.False(t, ok)
	})

	t.Run("zero and null remain exact", func(t *testing.T) {
		got, ok := normalizeSortKeyDecimalBounds(types.New(types.T_decimal128, 20, 38), []*plan.Expr{decimalBoundExpr(types.T_decimal128, 0)}, [][]byte{enc128(types.Decimal128{}), nil})
		require.False(t, ok, "mismatched expression and value counts fail closed")
		_ = got
		got, ok = normalizeSortKeyDecimalBounds(types.New(types.T_decimal128, 20, 38), []*plan.Expr{decimalBoundExpr(types.T_decimal128, 0), decimalBoundExpr(types.T_decimal128, 0)}, [][]byte{enc128(types.Decimal128{}), nil})
		require.True(t, ok)
		require.Equal(t, types.Decimal128{}, types.DecodeDecimal128(got[0]))
		require.Nil(t, got[1])
	})

	t.Run("type mismatch fails open", func(t *testing.T) {
		_, ok := normalizeSortKeyDecimalBounds(types.New(types.T_decimal128, 20, 4), []*plan.Expr{decimalBoundExpr(types.T_decimal64, 0)}, [][]byte{enc64(types.Decimal64(1))})
		require.False(t, ok)
	})
}

func decimalPKTableDefForTest(colType plan.Type) *plan.TableDef {
	return &plan.TableDef{
		Name:          "decimal_pk",
		Name2ColIndex: map[string]int32{"amount": 0},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"amount"}, PkeyColName: "amount"},
		Cols: []*plan.ColDef{{
			Name: "amount", ColId: 1, Seqnum: 0, Primary: true, Typ: colType,
		}},
	}
}

func TestConstructBasePKFilterDecimalScaleBoundaries(t *testing.T) {
	colType := plan.Type{Id: int32(types.T_decimal128), Width: 20, Scale: 4}
	tableDef := decimalPKTableDefForTest(colType)
	m := mpool.MustNew(t.Name())
	t.Cleanup(func() { mpool.DeleteMPool(m) })

	t.Run("in_range metadata is not a decimal bound", func(t *testing.T) {
		expr := decimalInRangeFoldedFilter(t, colType, decimalBound{"1", 0}, decimalBound{"2", 0}, 0)
		filter, err := ConstructBasePKFilter(expr, tableDef, m)
		require.NoError(t, err)
		t.Cleanup(filter.Cleanup)
		require.True(t, filter.Valid)
		require.Equal(t, function.BETWEEN, filter.Op)
		require.Equal(t, uint64(10000), types.DecodeDecimal128(filter.LB).B0_63)
		require.Equal(t, uint64(20000), types.DecodeDecimal128(filter.UB).B0_63)
	})

	t.Run("or with lossy branch fails open", func(t *testing.T) {
		exact := decimalFoldedFilter(t, colType, "=", decimalBound{"0", 0})
		lossy := decimalFoldedFilter(t, colType, "<", decimalBound{"0.50005", 5})
		filter, err := ConstructBasePKFilter(foldedFunction("or", []*plan.Expr{exact, lossy}), tableDef, m)
		require.NoError(t, err)
		require.False(t, filter.Valid)
	})

	t.Run("in vector scale mismatch fails open", func(t *testing.T) {
		vectorType := colType
		vectorType.Scale = 5
		expr := sortedUnknownVectorFilterWithType(t, colType, vectorType, []string{"0.5", "0.50005"}, false)
		filter, err := ConstructBasePKFilter(expr, tableDef, m)
		require.NoError(t, err)
		require.False(t, filter.Valid)
	})
}

func TestDecodePKInVectorMetadataDoesNotNormalize(t *testing.T) {
	m := mpool.MustNew(t.Name())
	t.Cleanup(func() { mpool.DeleteMPool(m) })
	vec := vector.NewVec(types.New(types.T_decimal128, 20, 4), m)
	for i := 3; i >= 1; i-- {
		require.NoError(t, vector.AppendFixed(vec, types.Decimal128{B0_63: uint64(i)}, i == 2, m))
	}
	data, err := vec.MarshalBinary()
	require.NoError(t, err)
	vec.Free(m)

	decoded, err := decodePKInVector(data)
	require.NoError(t, err)
	defer decoded.Free(nil)
	require.True(t, decoded.GetNulls().Any(), "metadata decode must not remove NULLs")
	require.False(t, decoded.GetSorted(), "metadata decode must not sort the payload")

	normalized, err := unmarshalPKInVector(data)
	require.NoError(t, err)
	defer normalized.Free(nil)
	require.False(t, normalized.GetNulls().Any())
	require.True(t, normalized.GetSorted())
	require.Equal(t, 2, normalized.Length())
}

func BenchmarkConstructBasePKFilterDecimalINWithNull(b *testing.B) {
	colType := plan.Type{Id: int32(types.T_decimal128), Width: 20, Scale: 4}
	tableDef := decimalPKTableDefForTest(colType)
	m := mpool.MustNew(b.Name())
	b.Cleanup(func() { mpool.DeleteMPool(m) })
	vec := vector.NewVec(types.New(types.T_decimal128, 20, 4), m)
	const count = 2048
	for i := count; i >= 1; i-- {
		if err := vector.AppendFixed(vec, types.Decimal128{B0_63: uint64(i)}, i%16 == 0, m); err != nil {
			b.Fatal(err)
		}
	}
	data, err := vec.MarshalBinary()
	if err != nil {
		b.Fatal(err)
	}
	vec.Free(m)
	colExpr := &plan.Expr{
		Typ:  colType,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "amount"}},
	}
	expr := sqlutil.MakeInExpr(context.Background(), colExpr, count, data, false)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		filter, err := ConstructBasePKFilter(expr, tableDef, m)
		if err != nil {
			b.Fatal(err)
		}
		if !filter.Valid {
			b.Fatal("expected valid filter")
		}
		filter.Cleanup()
		filter.Vec = nil
	}
}
