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
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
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
	// All aggregates, also those HAVING does not use: one that fails must make
	// the scan keep the group, so that the aggregation reports the error.
	for _, expr := range node.AggList {
		f := expr.GetF()
		if f == nil || uint64(f.Func.Obj)&function.Distinct != 0 || f.GetAggConfig() != nil || len(f.Args) != 1 {
			return nil
		}
		arg := f.Args[0]
		id, _ := function.DecodeOverloadID(f.Func.Obj)
		switch id {
		case function.STARCOUNT:
			if arg.GetLit() == nil {
				arg = scanColumn(arg, scan)
			}
		case function.SUM, function.COUNT, function.MIN, function.MAX:
			arg = scanColumn(arg, scan)
			if arg != nil && !exactFixedType(types.T(arg.Typ.Id)) {
				return nil
			}
		default:
			return nil
		}
		if arg == nil {
			return nil
		}
		spec.Aggs = append(spec.Aggs, aggexec.MakeAggFunctionExpression(f.Func.Obj, false, []*plan.Expr{arg}, nil))
	}
	for _, expr := range node.FilterList {
		if !plainHaving(expr) {
			return nil
		}
	}
	return spec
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

func exactFixedType(t types.T) bool {
	return t.IsInteger() || t.IsDecimal() || t.IsDateRelate()
}

// plainHaving admits comparisons and exact arithmetic of columns and constants.
func plainHaving(expr *plan.Expr) bool {
	if expr.GetCol() != nil || expr.GetLit() != nil || expr.GetP() != nil {
		return true
	}
	f := expr.GetF()
	if f == nil {
		return false
	}
	id, _ := function.DecodeOverloadID(f.Func.Obj)
	switch id {
	case function.CAST:
		return len(f.Args) > 0 && exactCast(types.T(f.Args[0].Typ.Id), types.T(expr.Typ.Id)) && plainHaving(f.Args[0])
	case function.EQUAL, function.NOT_EQUAL, function.GREAT_THAN, function.GREAT_EQUAL,
		function.LESS_THAN, function.LESS_EQUAL, function.AND, function.OR, function.NOT,
		function.PLUS, function.MINUS, function.MULTI:
	default:
		return false
	}
	for _, arg := range f.Args {
		if !plainHaving(arg) {
			return false
		}
	}
	return true
}

// exactCast admits the implicit casts between integers and decimals. A value
// that does not fit is an error, which makes the scan keep the group.
func exactCast(from, to types.T) bool {
	return from.IsInteger() && (to.IsInteger() || to.IsDecimal()) || from.IsDecimal() && to.IsDecimal()
}
