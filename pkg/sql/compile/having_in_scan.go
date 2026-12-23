// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// applyHavingInScan lets the scan below an aggregation drop the rows of groups
// that are complete in one block and fail the first HAVING condition. The
// aggregation still computes every group it gets.
//
// Its choice between a direct index and a hash table depends on how many groups
// it has seen, so it must also know how many the scan has dropped. That number
// only arrives in the scan's own pipeline: directly, or through a local shuffle
// that routes the keys of the dropped groups like rows. The callers build
// exactly these two plans.
func (c *Compile) applyHavingInScan(node, scan *plan.Node, s *Scope, local *shuffle.Shuffle) {
	// Any operator above the scan could remove rows that the step has counted,
	// for example a filter that cannot run inside the scan.
	op, ok := s.RootOp.(*table_scan.TableScan)
	if !ok || s.DataSource == nil || s.DataSource.node != scan || local != nil && local.ShuffleExpr != nil {
		return
	}
	if spec := groupHavingOfScan(node, scan); spec != nil {
		spec.SendKeys = local != nil
		op.GroupHaving = spec
		s.DataSource.markKeyRuns = true
	}
}

// groupHavingOfScan returns nil unless the aggregation groups a plain table
// scan by the leading integer column of a composite primary key, and its first
// HAVING condition compares an aggregate with a constant.
//
// Dropping the rows of a group early skips everything the query would have
// computed for it. So no aggregate may be able to fail or warn, and only the
// first condition counts: the filter evaluates the others only for the groups
// that pass it. That holds as well if the filter moves conditions that can fail
// behind others, because this one cannot fail.
func groupHavingOfScan(node, scan *plan.Node) *table_scan.GroupHaving {
	if len(node.FilterList) == 0 || len(node.RuntimeFilterProbeList) != 0 || len(node.GroupBy) != 1 ||
		slices.Contains(node.GroupingFlag, false) || len(node.GroupByHashKey) != 0 ||
		plan2.IsSortRollupOption(node.ExtraOptions) || node.SampleFunc != nil {
		return nil
	}
	// A membership filter in the aggregation ignores some groups.
	if threshold, _ := plan2.RawGroupMembershipThreshold(node); threshold > 0 {
		return nil
	}
	def := scan.TableDef
	if scan.NodeType != plan.Node_TABLE_SCAN || def == nil || def.Pkey == nil || def.Partition != nil ||
		def.ClusterBy != nil || len(def.Pkey.Names) < 2 || def.Pkey.PkeyColName != catalog.CPrimaryKeyColName ||
		scan.Limit != nil || scan.Offset != nil || len(scan.OrderBy) != 0 || len(scan.AggList) != 0 ||
		scan.IndexReaderParam != nil || scan.SampleFunc != nil || len(scan.RuntimeFilterProbeList) != 0 ||
		len(scan.RecvMsgList) != 0 {
		return nil
	}
	if _, expand := plan2.DecodeGroupingSetExpandOption(scan.ExtraOptions); expand {
		return nil
	}
	for _, expr := range scan.ProjectList {
		if expr.GetCol() == nil {
			return nil
		}
	}
	key := scanColumn(node.GroupBy[0], scan)
	if key == nil || !types.T(key.Typ.Id).IsInteger() || def.Cols[key.GetCol().ColPos].Name != def.Pkey.Names[0] {
		return nil
	}
	aggs := make([]runAggregate, len(node.AggList))
	for i, expr := range node.AggList {
		var ok bool
		if aggs[i], ok = exactAggregate(expr, scan); !ok {
			return nil
		}
	}
	cond, ok := runCondition(node.FilterList[0], aggs)
	if !ok {
		return nil
	}
	return &table_scan.GroupHaving{Key: int(key.GetCol().ColPos), Cond: cond}
}

type runAggregate struct {
	op     table_scan.RunAggregateOp
	column int
	arg    types.Type
}

// exactAggregate admits aggregates over plain columns that cannot fail or warn.
func exactAggregate(expr *plan.Expr, scan *plan.Node) (agg runAggregate, ok bool) {
	f := expr.GetF()
	if f == nil || uint64(f.Func.Obj)&function.Distinct != 0 || f.GetAggConfig() != nil || len(f.Args) != 1 {
		return agg, false
	}
	id, _ := function.DecodeOverloadID(f.Func.Obj)
	switch id {
	case function.STARCOUNT, function.COUNT:
		agg.op = table_scan.RunCount
	case function.SUM:
		agg.op = table_scan.RunSum
	case function.MIN:
		agg.op = table_scan.RunMin
	case function.MAX:
		agg.op = table_scan.RunMax
	default:
		return agg, false
	}
	agg.column = -1
	if arg := scanColumn(f.Args[0], scan); arg != nil {
		agg.column, agg.arg = int(arg.GetCol().ColPos), types.MustTypeFromPlan(arg.Typ)
	} else if id != function.STARCOUNT || f.Args[0].GetLit() == nil {
		// Only COUNT(*) has no column; its argument is a literal.
		return agg, false
	}
	if id == function.STARCOUNT {
		agg.column = -1 // it counts NULLs too
	}
	return agg, table_scan.RunAggregateIsExact(agg.op, agg.arg, types.MustTypeFromPlan(expr.Typ))
}

// runCondition translates a comparison of an aggregate with a constant.
func runCondition(expr *plan.Expr, aggs []runAggregate) (cond table_scan.RunCondition, ok bool) {
	f := expr.GetF()
	if f == nil || len(f.Args) != 2 {
		return cond, false
	}
	left, right := f.Args[0], f.Args[1]
	constant, constantScale, swapped := exactConstant(left)
	if swapped {
		left = right
	} else if constant, constantScale, ok = exactConstant(right); !ok {
		return cond, false
	}
	if arg := castArg(left); arg != nil {
		if !widensInteger(types.MustTypeFromPlan(arg.Typ), types.MustTypeFromPlan(left.Typ)) {
			return cond, false
		}
		left = arg
	}
	// The key is column 0, the aggregates follow.
	col := left.GetCol()
	if col == nil || col.ColPos < 1 || int(col.ColPos) > len(aggs) {
		return cond, false
	}
	agg := aggs[col.ColPos-1]
	if agg.op != table_scan.RunCount && !agg.arg.Oid.IsInteger() && agg.arg.Oid != types.T_decimal64 {
		return cond, false
	}
	var cmp table_scan.RunCompareOp
	id, _ := function.DecodeOverloadID(f.Func.Obj)
	switch id {
	case function.EQUAL:
		cmp = table_scan.RunEqual
	case function.LESS_THAN:
		cmp = table_scan.RunLess
	case function.LESS_EQUAL:
		cmp = table_scan.RunLessEqual
	case function.GREAT_THAN:
		cmp = table_scan.RunGreater
	case function.GREAT_EQUAL:
		cmp = table_scan.RunGreaterEqual
	default:
		return cond, false
	}
	if swapped {
		cmp = cmp.Swapped()
	}
	scale := int32(0)
	if agg.op != table_scan.RunCount && agg.arg.Oid == types.T_decimal64 {
		scale = agg.arg.Scale
	}
	return table_scan.NewRunCondition(agg.op, agg.column, scale, cmp, constant, constantScale)
}

// castArg returns what a cast converts, or nil if expr is no cast. The second
// argument of a cast only carries the type.
func castArg(expr *plan.Expr) *plan.Expr {
	f := expr.GetF()
	if f == nil || len(f.Args) == 0 {
		return nil
	}
	if id, _ := function.DecodeOverloadID(f.Func.Obj); id != function.CAST {
		return nil
	}
	return f.Args[0]
}

func widensInteger(from, to types.Type) bool {
	if !from.Oid.IsInteger() || !to.Oid.IsInteger() {
		return false
	}
	if from.Oid.IsSignedInt() == to.Oid.IsSignedInt() {
		return from.Oid.FixedLength() <= to.Oid.FixedLength()
	}
	return from.Oid.IsUnsignedInt() && from.Oid.FixedLength() < to.Oid.FixedLength()
}

// exactConstant returns the value of an integer or decimal literal as an
// integer and its decimal scale. Casts of literals are folded before.
func exactConstant(expr *plan.Expr) (value types.Decimal128, scale int32, ok bool) {
	lit := expr.GetLit()
	if lit == nil || lit.Isnull {
		return value, 0, false
	}
	signed := func(v int64) types.Decimal128 {
		return types.Decimal128{B0_63: uint64(v), B64_127: uint64(v >> 63)}
	}
	switch v := lit.Value.(type) {
	case *plan.Literal_I8Val:
		value = signed(int64(v.I8Val))
	case *plan.Literal_I16Val:
		value = signed(int64(v.I16Val))
	case *plan.Literal_I32Val:
		value = signed(int64(v.I32Val))
	case *plan.Literal_I64Val:
		value = signed(v.I64Val)
	case *plan.Literal_U8Val:
		value.B0_63 = uint64(v.U8Val)
	case *plan.Literal_U16Val:
		value.B0_63 = uint64(v.U16Val)
	case *plan.Literal_U32Val:
		value.B0_63 = uint64(v.U32Val)
	case *plan.Literal_U64Val:
		value.B0_63 = v.U64Val
	case *plan.Literal_Decimal64Val:
		value, scale = signed(v.Decimal64Val.A), expr.Typ.Scale
	case *plan.Literal_Decimal128Val:
		value = types.Decimal128{B0_63: uint64(v.Decimal128Val.A), B64_127: uint64(v.Decimal128Val.B)}
		scale = expr.Typ.Scale
	default:
		return value, 0, false
	}
	typ := types.T(expr.Typ.Id)
	return value, scale, typ.IsInteger() || typ.IsDecimal()
}

// scanColumn returns the table column that an expression over the scan's
// projection stands for, or nil.
func scanColumn(expr *plan.Expr, scan *plan.Node) *plan.Expr {
	col := expr.GetCol()
	if col == nil {
		return nil
	}
	if len(scan.ProjectList) > 0 {
		if col.ColPos < 0 || int(col.ColPos) >= len(scan.ProjectList) {
			return nil
		}
		expr = scan.ProjectList[col.ColPos]
		if col = expr.GetCol(); col == nil {
			return nil
		}
	}
	if col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.Cols) {
		return nil
	}
	return expr
}
