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
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// applyHavingInScan lets the scans below an aggregation drop the rows of groups
// that are complete in one block and fail HAVING. The aggregation still
// computes every group it gets, so a scan without this step, for example one
// that is sent to another CN, only leaves more work to it.
func (c *Compile) applyHavingInScan(node, scan *plan.Node, ss []*Scope) {
	spec := groupHavingOfScan(node, scan)
	if spec == nil {
		return
	}
	for _, s := range ss {
		// Any operator above the scan could remove rows that the step has
		// counted, for example a filter that cannot run inside the scan.
		if op, ok := s.RootOp.(*table_scan.TableScan); ok && s.DataSource != nil && s.DataSource.node == scan {
			op.GroupHaving = spec
			s.DataSource.markKeyRuns = true
		}
	}
}

// groupHavingOfScan returns nil unless the aggregation groups a plain table
// scan by the leading integer column of a composite primary key, and HAVING and
// the aggregates have the same value however early they are computed.
func groupHavingOfScan(node, scan *plan.Node) *table_scan.GroupHaving {
	if len(node.FilterList) == 0 || len(node.GroupBy) != 1 || slices.Contains(node.GroupingFlag, false) ||
		len(node.GroupByHashKey) != 0 || plan2.IsSortRollupOption(node.ExtraOptions) || node.SampleFunc != nil {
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
	key := scanColumn(node.GroupBy[0], scan)
	if key == nil || !types.T(key.Typ.Id).IsInteger() || def.Cols[key.GetCol().ColPos].Name != def.Pkey.Names[0] {
		return nil
	}
	spec := &table_scan.GroupHaving{Key: int(key.GetCol().ColPos), Having: node.FilterList}
	for _, expr := range node.AggList {
		// An aggregate that could fail must not lose its error with a dropped
		// group, so all of them have to be ones the scan can compute, also those
		// HAVING does not read.
		agg, ok := runAggregate(expr, scan)
		if !ok {
			return nil
		}
		spec.Aggs = append(spec.Aggs, agg)
	}
	read := make([]bool, len(spec.Aggs))
	for _, expr := range node.FilterList {
		if !plainHaving(expr, read) {
			return nil
		}
	}
	for i := range spec.Aggs {
		if !read[i] {
			spec.Aggs[i].Op = table_scan.RunUnused
		}
	}
	return spec
}

func runAggregate(expr *plan.Expr, scan *plan.Node) (agg table_scan.RunAggregate, ok bool) {
	f := expr.GetF()
	if f == nil || uint64(f.Func.Obj)&function.Distinct != 0 || f.GetAggConfig() != nil || len(f.Args) != 1 {
		return agg, false
	}
	result := types.MustTypeFromPlan(expr.Typ)
	var op table_scan.RunAggregateOp
	id, _ := function.DecodeOverloadID(f.Func.Obj)
	switch id {
	case function.STARCOUNT:
		// COUNT(*) has a literal here, but STARCOUNT(expr) computes expr, which
		// could fail or warn.
		if f.Args[0].GetLit() == nil && scanColumn(f.Args[0], scan) == nil {
			return agg, false
		}
		return table_scan.NewRunAggregate(table_scan.RunCount, -1, types.Type{}, result)
	case function.COUNT:
		op = table_scan.RunCount
	case function.SUM:
		op = table_scan.RunSum
	case function.MIN:
		op = table_scan.RunMin
	case function.MAX:
		op = table_scan.RunMax
	default:
		return agg, false
	}
	arg := scanColumn(f.Args[0], scan)
	if arg == nil {
		return agg, false
	}
	return table_scan.NewRunAggregate(op, int(arg.GetCol().ColPos), types.MustTypeFromPlan(arg.Typ), result)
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

// plainHaving admits comparisons and exact arithmetic of columns and constants,
// and marks the aggregates they read.
func plainHaving(expr *plan.Expr, read []bool) bool {
	if col := expr.GetCol(); col != nil {
		// The key is column 0, the aggregates follow.
		if col.ColPos < 0 || int(col.ColPos) > len(read) {
			return false
		}
		if col.ColPos > 0 {
			read[col.ColPos-1] = true
		}
		return true
	}
	if expr.GetLit() != nil || expr.GetP() != nil {
		return true
	}
	f := expr.GetF()
	if f == nil {
		return false
	}
	args := f.Args
	id, _ := function.DecodeOverloadID(f.Func.Obj)
	switch id {
	case function.CAST:
		if len(args) == 0 || !losslessCast(types.MustTypeFromPlan(args[0].Typ), types.MustTypeFromPlan(expr.Typ)) {
			return false
		}
		args = args[:1] // the second one only carries the type
	case function.EQUAL, function.NOT_EQUAL, function.GREAT_THAN, function.GREAT_EQUAL,
		function.LESS_THAN, function.LESS_EQUAL, function.AND, function.OR, function.NOT,
		function.PLUS, function.MINUS, function.MULTI:
	default:
		return false
	}
	for _, arg := range args {
		if !plainHaving(arg, read) {
			return false
		}
	}
	return true
}

// losslessCast admits casts that keep every value. Any other cast can report a
// warning, which would then appear twice.
func losslessCast(from, to types.Type) bool {
	digits := func(t types.Type) int32 {
		switch t.Oid.FixedLength() {
		case 1:
			return 3
		case 2:
			return 5
		case 4:
			return 10
		}
		return 20
	}
	switch {
	case from.Oid.IsInteger() && to.Oid.IsInteger():
		if from.Oid.IsSignedInt() == to.Oid.IsSignedInt() {
			return from.Oid.FixedLength() <= to.Oid.FixedLength()
		}
		return from.Oid.IsUnsignedInt() && from.Oid.FixedLength() < to.Oid.FixedLength()
	case from.Oid.IsInteger() && to.Oid.IsDecimal():
		return to.Width-to.Scale >= digits(from)
	case from.Oid.IsDecimal() && to.Oid.IsDecimal():
		return to.Scale >= from.Scale && to.Width-to.Scale >= from.Width-from.Scale
	}
	return false
}
