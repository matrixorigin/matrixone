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
	"math"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
)

// A conjunct is a necessary condition for the original residual predicate.
// Bind once per file: external schemas can differ between files.
type hiveParquetComparison struct {
	name, hiveType string
	op             PartitionOp
	value          parquet.Value
}

func hiveParquetComparisons(p *ExternalParam) []hiveParquetComparison {
	if p == nil || p.Extern == nil || (!p.Extern.HivePartitioning && p.Extern.HiveTable == nil) ||
		p.Extern.ExternType != int32(plan.ExternType_EXTERNAL_TB) || p.NeedRowOrdinal || p.Filter == nil {
		return nil
	}
	var result []hiveParquetComparison
	var walk func(*plan.Expr)
	walk = func(e *plan.Expr) {
		f := e.GetF()
		if f == nil {
			return
		}
		id, _ := function.DecodeOverloadID(f.Func.GetObj())
		switch id {
		case function.AND:
			for _, a := range f.Args {
				walk(a)
			}
			return
		case function.EQUAL, function.LESS_THAN, function.LESS_EQUAL, function.GREAT_THAN, function.GREAT_EQUAL:
		default:
			return
		}
		if len(f.Args) != 2 {
			return
		}
		col, lit := f.Args[0], f.Args[1]
		op := compareFunctionToPartitionOp(id)
		if col.GetCol() == nil {
			col, lit = lit, col
			op = reversePartitionCompareOp(op)
		}
		ref := col.GetCol()
		l := lit.GetLit()
		if ref == nil || l == nil || l.Isnull || ref.ColPos < 0 || int(ref.ColPos) >= len(p.Cols) {
			return
		}
		def := p.Cols[ref.ColPos]
		if def == nil || def.Hidden || p.isHivePartitionCol(def.Name) || col.Typ.Id != def.Typ.Id || lit.Typ.Id != def.Typ.Id {
			return
		}
		c := hiveParquetComparison{name: def.Name, op: op}
		switch v := l.Value.(type) {
		case *plan.Literal_I8Val:
			c.hiveType, c.value = "tinyint", parquet.Int32Value(v.I8Val)
		case *plan.Literal_I16Val:
			c.hiveType, c.value = "smallint", parquet.Int32Value(v.I16Val)
		case *plan.Literal_I32Val:
			c.hiveType, c.value = "int", parquet.Int32Value(v.I32Val)
		case *plan.Literal_I64Val:
			c.hiveType, c.value = "bigint", parquet.Int64Value(v.I64Val)
		case *plan.Literal_Dateval:
			c.hiveType, c.value = "date", parquet.Int32Value(types.Date(v.Dateval).DaysSinceUnixEpoch())
		case *plan.Literal_Fval:
			if def.Typ.Scale > 0 || col.Typ.Scale > 0 || lit.Typ.Scale > 0 || math.IsNaN(float64(v.Fval)) {
				return
			}
			c.hiveType, c.value = "float", parquet.FloatValue(v.Fval)
		case *plan.Literal_Dval:
			if def.Typ.Scale > 0 || col.Typ.Scale > 0 || lit.Typ.Scale > 0 || math.IsNaN(v.Dval) {
				return
			}
			c.hiveType, c.value = "double", parquet.DoubleValue(v.Dval)
		case *plan.Literal_Bval:
			c.hiveType, c.value = "boolean", parquet.BooleanValue(v.Bval)
		default:
			return
		}
		result = append(result, c)
	}
	walk(p.Filter.FilterExpr)
	return result
}

type hiveParquetBound struct {
	hiveParquetComparison
	index int
	typ   parquet.Type
}

func bindHiveParquetComparisons(p *ExternalParam, file *parquet.File, hints []hiveParquetComparison) []hiveParquetBound {
	if len(hints) == 0 {
		return nil
	}
	lookup := newParquetColumnLookup(file.Root())
	orders := file.Metadata().ColumnOrders
	var bound []hiveParquetBound
	for _, hint := range hints {
		c, err := lookup.find(p.Ctx, hint.name)
		if err != nil || c == nil || !c.Leaf() || c.Repeated() || !compatibleHiveParquetType(hint.hiveType, c.Type()) {
			continue
		}
		i := c.Index()
		if i < 0 || i >= len(orders) || orders[i].TypeOrder == nil {
			continue
		}
		hint.name = c.Name()
		bound = append(bound, hiveParquetBound{hint, i, c.Type()})
	}
	return bound
}

// Only modern fixed-width min_value/max_value use the verified type-defined order.
// Missing, malformed, all-null or inconsistent statistics leave the group selected.
func (b hiveParquetBound) excludes(group *format.RowGroup) bool {
	if b.index >= len(group.Columns) {
		return false
	}
	chunk := &group.Columns[b.index]
	md := &chunk.MetaData
	if chunk.FilePath != "" || len(md.PathInSchema) != 1 || md.PathInSchema[0] != b.name || md.Type != format.Type(b.typ.Kind()) || md.NumValues != group.NumRows || group.NumRows <= 0 {
		return false
	}
	raw := &md.Statistics
	if raw.NullCount < 0 || raw.NullCount >= group.NumRows {
		return false
	}
	return b.rangeExcludes(raw.MinValue, raw.MaxValue)
}

func (b hiveParquetBound) rangeExcludes(minValue, maxValue []byte) bool {
	width := 1
	switch b.typ.Kind() {
	case parquet.Int32, parquet.Float:
		width = 4
	case parquet.Int64, parquet.Double:
		width = 8
	}
	if len(minValue) != width || len(maxValue) != width {
		return false
	}
	if b.typ.Kind() == parquet.Boolean && (minValue[0] > 1 || maxValue[0] > 1) {
		return false
	}
	lo, hi := b.typ.Kind().Value(minValue), b.typ.Kind().Value(maxValue)
	switch b.typ.Kind() {
	case parquet.Float:
		if math.IsNaN(float64(lo.Float())) || math.IsNaN(float64(hi.Float())) {
			return false
		}
	case parquet.Double:
		if math.IsNaN(lo.Double()) || math.IsNaN(hi.Double()) {
			return false
		}
	}
	// Keep malformed annotated ranges for the ordinary reader to handle.
	switch b.hiveType {
	case "tinyint":
		if lo.Int32() < math.MinInt8 || hi.Int32() > math.MaxInt8 {
			return false
		}
	case "smallint":
		if lo.Int32() < math.MinInt16 || hi.Int32() > math.MaxInt16 {
			return false
		}
	case "date":
		if lo.Int32() < types.DateFromCalendar(1, 1, 1).DaysSinceUnixEpoch() || hi.Int32() > types.DateFromCalendar(9999, 12, 31).DaysSinceUnixEpoch() {
			return false
		}
	}
	if b.typ.Compare(lo, hi) > 0 {
		return false
	}
	lower, upper := b.typ.Compare(lo, b.value), b.typ.Compare(hi, b.value)
	switch b.op {
	case PartOpEq:
		return lower > 0 || upper < 0
	case PartOpLt:
		return lower >= 0
	case PartOpLe:
		return lower > 0
	case PartOpGt:
		return upper <= 0
	case PartOpGe:
		return upper < 0
	}
	return false
}
