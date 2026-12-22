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

package external

import (
	"bytes"
	"context"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
	"github.com/stretchr/testify/require"
)

func TestHiveParquetFooterRange(t *testing.T) {
	b := hiveParquetBound{hiveParquetComparison: hiveParquetComparison{name: "amount", hiveType: "bigint", value: parquet.Int64Value(10)}, typ: parquet.Int64Type}
	group := format.RowGroup{NumRows: 3, Columns: []format.ColumnChunk{{MetaData: format.ColumnMetaData{PathInSchema: []string{"amount"}, Type: format.Int64, NumValues: 3}}}}
	md := &group.Columns[0].MetaData
	for _, tc := range []struct {
		op     PartitionOp
		lo, hi int64
		skip   bool
	}{
		{PartOpEq, 0, 9, true}, {PartOpEq, 10, 12, false}, {PartOpEq, 11, 12, true},
		{PartOpLt, 10, 12, true}, {PartOpLt, 9, 10, false}, {PartOpLe, 10, 12, false}, {PartOpLe, 11, 12, true},
		{PartOpGt, 1, 10, true}, {PartOpGt, 10, 11, false}, {PartOpGe, 1, 9, true}, {PartOpGe, 1, 10, false},
	} {
		b.op = tc.op
		md.Statistics = format.Statistics{MinValue: parquet.Int64Value(tc.lo).Bytes(), MaxValue: parquet.Int64Value(tc.hi).Bytes(), NullCount: 1}
		require.Equal(t, tc.skip, b.excludes(&group), "%+v", tc)
	}
	b.op = PartOpEq
	one, two := parquet.Int64Value(1).Bytes(), parquet.Int64Value(2).Bytes()
	for _, stats := range []format.Statistics{
		{}, {Min: one, Max: two}, {MinValue: one}, {MaxValue: two}, {MinValue: []byte{1}, MaxValue: two},
		{MinValue: two, MaxValue: one}, {MinValue: one, MaxValue: two, NullCount: 3},
	} {
		md.Statistics = stats
		require.False(t, b.excludes(&group))
	}
	b.typ = parquet.DoubleType
	b.hiveType = "double"
	b.value = parquet.DoubleValue(10)
	md.Type = format.Double
	md.Statistics = format.Statistics{MinValue: parquet.DoubleValue(math.NaN()).Bytes(), MaxValue: parquet.DoubleValue(1).Bytes()}
	require.False(t, b.excludes(&group))
}

func TestHiveParquetRowGroupSelection(t *testing.T) {
	type record struct {
		Amount int64 `parquet:"aMoUnT"`
	}
	var data bytes.Buffer
	w := parquet.NewGenericWriter[record](&data, parquet.MaxRowsPerRowGroup(2), parquet.DataPageStatistics(true))
	_, err := w.Write([]record{{0}, {1}, {2}, {3}, {4}, {5}})
	require.NoError(t, err)
	require.NoError(t, w.Close())
	f, err := parquet.OpenFile(bytes.NewReader(data.Bytes()), int64(data.Len()))
	require.NoError(t, err)
	sqlType := plan.Type{Id: int32(types.T_int64)}
	p := &ExternalParam{ExParamConst: ExParamConst{Ctx: context.Background(),
		Extern: &tree.ExternParam{ExParamConst: tree.ExParamConst{HivePartitioning: true, HivePartitionCols: []string{"part"}, Format: tree.PARQUET}, ExParam: tree.ExParam{ExternType: int32(plan.ExternType_EXTERNAL_TB)}},
		Cols:   []*plan.ColDef{{Name: "part", Typ: sqlType}, {Name: "amount", Typ: sqlType}},
		Attrs:  []plan.ExternAttr{{ColName: "amount", ColIndex: 1}},
	}, ExParam: ExParam{Filter: &FilterParam{}}}
	col, lit := makeColExpr(1, "table.amount"), makeLitInt64(3)
	col.Typ, lit.Typ = sqlType, sqlType
	expr := makeFuncExpr(function.LESS_THAN, lit, col)
	p.Filter.FilterExpr = expr
	hints := hiveParquetComparisons(p)
	require.Len(t, hints, 1)
	check := func(expected int, skipped int64) {
		t.Helper()
		h := ParquetHandler{file: f}
		require.NoError(t, h.selectRowGroups(p, hints))
		require.Len(t, h.rowGroups, expected)
		require.Equal(t, skipped, p.takeParquetProfile().RowGroupsPruned)
	}
	check(1, 2)
	p.ParquetRowGroupShards = []*pipeline.ParquetRowGroupShard{{RowGroupStart: 0, RowGroupEnd: 2}}
	check(0, 2)
	p.Attrs = append(p.Attrs, plan.ExternAttr{ColName: "missing", ColIndex: 0})
	h := ParquetHandler{file: f}
	require.ErrorContains(t, h.selectRowGroups(p, hints), "not found")
	p.Attrs = p.Attrs[:1]
	p.ParquetRowGroupShards = nil
	order := f.Metadata().ColumnOrders
	f.Metadata().ColumnOrders = nil
	check(3, 0)
	f.Metadata().ColumnOrders = order
	md := &f.Metadata().RowGroups[0].Columns[0].MetaData
	old := md.Statistics
	md.Statistics = format.Statistics{}
	check(2, 1)
	md.Statistics = old
	bad := hints[0]
	bad.hiveType = "date"
	require.Empty(t, bindHiveParquetComparisons(p, f, []hiveParquetComparison{bad}))
	mixed := makeUnaryMinusExpr(col)
	p.Filter.FilterExpr = makeAndExpr(expr, mixed)
	require.Len(t, hiveParquetComparisons(p), 1)
	p.Filter.FilterExpr = makeOrExpr(expr, mixed)
	require.Empty(t, hiveParquetComparisons(p))
	p.Filter.FilterExpr = makeFuncExpr(function.LESS_THAN, lit, mixed)
	require.Empty(t, hiveParquetComparisons(p))
	p.Filter.FilterExpr = expr
	col.GetCol().ColPos = 0
	require.Empty(t, hiveParquetComparisons(p))
	col.GetCol().ColPos = 1
	p.NeedRowOrdinal = true
	require.Empty(t, hiveParquetComparisons(p))
	p.NeedRowOrdinal = false
	p.Extern.ExternType = int32(plan.ExternType_ICEBERG_TB)
	require.Empty(t, hiveParquetComparisons(p))
}

func TestHiveParquetFloatBounds(t *testing.T) {
	negZero := math.Copysign(0, -1)
	groups := [][]float64{{negZero, 0}, {math.Inf(-1), -2, -1}, {math.SmallestNonzeroFloat64, 2, math.Inf(1)}}
	for _, group := range groups {
		lo := parquet.DoubleValue(group[0]).Bytes()
		hi := parquet.DoubleValue(group[len(group)-1]).Bytes()
		for _, literal := range []float64{math.Inf(-1), -1, negZero, 0, math.SmallestNonzeroFloat64, 1, math.Inf(1)} {
			for _, op := range []PartitionOp{PartOpEq, PartOpLt, PartOpLe, PartOpGt, PartOpGe} {
				b := hiveParquetBound{hiveParquetComparison: hiveParquetComparison{op: op, hiveType: "double", value: parquet.DoubleValue(literal)}, typ: parquet.DoubleType}
				// A footer can omit NaN from its extrema. SQL's ordinary
				// ordered comparisons never match that extra value.
				for _, value := range append(append([]float64(nil), group...), math.NaN()) {
					matches := map[PartitionOp]bool{PartOpEq: value == literal, PartOpLt: value < literal, PartOpLe: value <= literal, PartOpGt: value > literal, PartOpGe: value >= literal}
					if matches[op] {
						require.False(t, b.rangeExcludes(lo, hi), "%v %v %v", value, op, literal)
					}
				}
			}
		}
	}
}

func TestHiveParquetStringAndExceptionalFloatComparisonFallback(t *testing.T) {
	p := &ExternalParam{ExParamConst: ExParamConst{
		Extern: &tree.ExternParam{ExParamConst: tree.ExParamConst{HivePartitioning: true}, ExParam: tree.ExParam{ExternType: int32(plan.ExternType_EXTERNAL_TB)}},
		Cols:   []*plan.ColDef{{Name: "x"}},
	}, ExParam: ExParam{Filter: &FilterParam{}}}
	for _, tc := range []struct {
		typ plan.Type
		lit *plan.Literal
	}{
		{plan.Type{Id: int32(types.T_text)}, &plan.Literal{Value: &plan.Literal_Sval{Sval: "Aa "}}},
		{plan.Type{Id: int32(types.T_float64)}, &plan.Literal{Value: &plan.Literal_Dval{Dval: math.NaN()}}},
		{plan.Type{Id: int32(types.T_float32), Scale: 2}, &plan.Literal{Value: &plan.Literal_Fval{Fval: 1.25}}},
	} {
		col := makeColExpr(0, "x")
		col.Typ = tc.typ
		p.Cols[0].Typ = tc.typ
		literal := &plan.Expr{Typ: tc.typ, Expr: &plan.Expr_Lit{Lit: tc.lit}}
		p.Filter.FilterExpr = makeEqExpr(col, literal)
		require.Empty(t, hiveParquetComparisons(p))
	}
}
