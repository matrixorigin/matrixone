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
package plan

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

// minRecursiveLookupRows is the smallest table worth looking keys up in. A
// lookup opens a reader, about a millisecond; hashing this many rows once
// costs about as much.
const minRecursiveLookupRows = 100_000

// maxRecursiveLookupFraction is the part of a table, as 1/n of its rows, from
// which a round does not look its keys up but reads the whole table. It is the
// hashedFraction of lookupjoin.
const maxRecursiveLookupFraction = 8

// RecursiveLookup describes a join of a recursive CTE's previous round with a
// table on the table's leading key column, so that each round can read only
// the table rows its keys select.
type RecursiveLookup struct {
	// ProbeKey is the key over the recursive side's output.
	ProbeKey *plan.Expr
	// TableKey is the key column in the scan's TableDef.Cols.
	TableKey *plan.Expr
	// NotOnPk tells that TableKey is not the complete primary key.
	NotOnPk bool
}

// FindRecursiveLookup returns how the rounds of join can look up its right
// child. The plan must have its final column positions. The caller proves that
// the left child is the recursive side.
func FindRecursiveLookup(ctx context.Context, service string, nodes []*plan.Node, join *plan.Node) (RecursiveLookup, bool) {
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_INNER || join.IsRightJoin ||
		len(join.RuntimeFilterBuildList) != 0 || len(join.Children) != 2 ||
		join.Stats != nil && join.Stats.HashmapStats != nil && join.Stats.HashmapStats.Shuffle {
		return RecursiveLookup{}, false
	}
	scan := nodes[join.Children[1]]
	if !canLookUpScan(scan) {
		return RecursiveLookup{}, false
	}
	// A lookup evaluates the scan's and the join's expressions on fewer rows,
	// so none of them may fail or have a side effect.
	if !areTruncationSafePredicates(scan.FilterList) {
		return RecursiveLookup{}, false
	}
	for _, expr := range scan.ProjectList {
		if !isTruncationSafeRowExpr(expr) {
			return RecursiveLookup{}, false
		}
	}
	for _, cond := range join.OnList {
		if !isTruncationSafePredicateExpr(cond) {
			return RecursiveLookup{}, false
		}
	}
	for _, cond := range join.OnList {
		if lookup, ok := recursiveLookupKey(ctx, service, scan, cond); ok {
			return lookup, true
		}
	}
	return RecursiveLookup{}, false
}

func canLookUpScan(scan *plan.Node) bool {
	return scan.NodeType == plan.Node_TABLE_SCAN && scan.TableDef != nil && scan.ObjRef != nil &&
		scan.Stats != nil && scan.Stats.TableCnt >= minRecursiveLookupRows &&
		!features.IsPartitioned(scan.TableDef.FeatureFlag) &&
		scan.Limit == nil && scan.Offset == nil && len(scan.OrderBy) == 0 && len(scan.AggList) == 0 &&
		len(scan.RuntimeFilterProbeList) == 0 && len(scan.RecvMsgList) == 0 && len(scan.SendMsgList) == 0 &&
		scan.IndexReaderParam == nil && !scan.IndexScanInfo.IsIndexScan
}

// recursiveLookupKey matches cond as recursive key = leading key column.
func recursiveLookupKey(ctx context.Context, service string, scan *plan.Node, cond *plan.Expr) (RecursiveLookup, bool) {
	fn := cond.GetF()
	if fn == nil || fn.Func.GetObjName() != "=" || len(fn.Args) != 2 {
		return RecursiveLookup{}, false
	}
	probe, build := fn.Args[0], fn.Args[1]
	if isJoinSideExpr(probe, 1) && isJoinSideExpr(build, 0) {
		probe, build = build, probe
	}
	if !isJoinSideExpr(probe, 0) || build.GetCol() == nil || build.GetCol().RelPos != 1 {
		return RecursiveLookup{}, false
	}
	pos := build.GetCol().ColPos
	if pos < 0 || int(pos) >= len(scan.ProjectList) {
		return RecursiveLookup{}, false
	}
	column := scan.ProjectList[pos].GetCol()
	if column == nil || column.ColPos < 0 || int(column.ColPos) >= len(scan.TableDef.Cols) ||
		util.GetSortOrder(scan.TableDef, column.ColPos) != 0 {
		return RecursiveLookup{}, false
	}
	col := scan.TableDef.Cols[column.ColPos]
	if col.Typ.PadSpace || probe.Typ.PadSpace || col.Typ.CollationVersion != 0 || probe.Typ.CollationVersion != 0 {
		return RecursiveLookup{}, false
	}
	encoding, ok := exactRuntimeFilterPlanEncoding(exactFilterEnv{ctx: ctx, service: service},
		makeTypeByPlan2Type(col.Typ), makeTypeByPlan2Expr(probe), false)
	if !ok || encoding != keycodec.ExactRuntimeFilterRaw {
		return RecursiveLookup{}, false
	}
	return RecursiveLookup{
		ProbeKey: DeepCopyExpr(probe),
		TableKey: &plan.Expr{Typ: col.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: column.ColPos, Name: col.Name}}},
		NotOnPk:  scan.TableDef.Pkey == nil || col.Name != scan.TableDef.Pkey.PkeyColName,
	}, true
}

// isJoinSideExpr reports whether expr is a column of one join input, or a cast
// of one.
func isJoinSideExpr(expr *plan.Expr, side int32) bool {
	if fn := expr.GetF(); fn != nil && fn.Func.GetObjName() == "cast" && len(fn.Args) == 2 {
		expr = fn.Args[0]
	}
	col := expr.GetCol()
	return col != nil && col.RelPos == side
}
