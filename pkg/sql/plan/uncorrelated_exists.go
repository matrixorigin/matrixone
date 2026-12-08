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

package plan

import (
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// optimizeUncorrelatedExists runs after correlation has been ruled out and
// before the positive filter acquires a MARK join. A scalar COUNT(*) over a
// plain scan always produces one row. A raw scan needs a witness, but its
// consumer cannot distinguish one witness from many.
func (builder *QueryBuilder) optimizeUncorrelatedExists(rootID int32) (int32, bool) {
	if builder.qry.StmtType != plan.Query_SELECT || builder.qry.Correlation != nil ||
		builder.isForUpdate || builder.sqlCalcFoundRows || builder.persistedViewTarget != "" ||
		builder.zeroScalarPolicy != zeroScalarExecutable || builder.subqueryPredicatePlanningDisabled() {
		return rootID, false
	}

	project := builder.qry.Nodes[rootID]
	if project.NodeType != plan.Node_PROJECT || !plainExistsInputNode(project) ||
		len(project.ProjectList) != 1 || len(project.BindingTags) != 1 || len(project.Children) != 1 {
		return rootID, false
	}
	owner := builder.ctxByNode[rootID]
	if owner == nil || owner.queryBlockOwner == nil {
		return rootID, false
	}
	inputID := project.Children[0]
	input := builder.qry.Nodes[inputID]
	isCount := input.NodeType == plan.Node_AGG
	if isCount {
		if !plainExistsInputNode(input) || !scalarAggPlainNode(input) ||
			len(input.Children) != 1 || len(input.BindingTags) != 2 ||
			len(input.GroupBy) != 0 || len(input.GroupingFlag) != 0 || len(input.AggList) != 1 ||
			!existsLocalColumn(project.ProjectList[0], input.BindingTags[1]) ||
			project.ProjectList[0].GetCol().ColPos != 0 || !isPlainExistsStarCount(input.AggList[0]) {
			return rootID, false
		}
		inputID = input.Children[0]
		input = builder.qry.Nodes[inputID]
	}
	scanOwner := builder.ctxByNode[inputID]
	if scanOwner == nil || scanOwner.queryBlockOwner != owner.queryBlockOwner ||
		input.NodeType != plan.Node_TABLE_SCAN || !plainExistsInputNode(input) || !scalarAggPlainNode(input) ||
		len(input.Children) != 0 || len(input.BindingTags) != 1 || len(input.BlockFilterList) != 0 ||
		input.ObjRef == nil || input.TableDef == nil || input.ParentObjRef != nil ||
		input.ObjRef.SchemaName == catalog.MO_CATALOG || input.ObjRef.PubInfo != nil || input.ObjRef.SubscriptionName != "" ||
		(input.TableDef.TableType != "" && input.TableDef.TableType != catalog.SystemOrdinaryRel) ||
		input.TableDef.ViewSql != nil || input.ClusterTable != nil || input.ExternScan != nil ||
		IsSnapshotValid(input.ScanSnapshot) || input.GetScanSnapshot().GetTenant() != nil ||
		input.IndexScanInfo.IsIndexScan || input.IndexReaderParam != nil || builder.indexHintsByScan[inputID] != nil {
		return rootID, false
	}
	if isCount {
		// The inner scan leaves the executable plan, but its authorizations
		// and catalog identity still belong to the original SQL statement.
		builder.appendValidationCarrier(validationPrivilegeCarrier(input))
		if builder.isReusablePlan() {
			builder.qry.CatalogDependencies = appendPrepareSchemas(builder.qry.CatalogDependencies,
				prepareSchemaRefWithSnapshot(input.ObjRef, input.TableDef, input.ScanSnapshot))
		}
		return rootID, true
	}

	expr := project.ProjectList[0]
	lit := expr.GetLit()
	if !existsLocalColumn(expr, input.BindingTags[0]) && (lit == nil || lit.Src != nil || expr.PreparedNumeric != nil) {
		return rootID, false
	}
	// Give the cap its own scan and binding tags. Existing pagination
	// pushdown can move the limit onto the scan, so no other consumer may
	// share this copy. SQL LIMIT lowering merges parallel producers before
	// publishing the global result to the join.
	bounded, _ := builder.copyExistentialDisjunctionInput([]int32{rootID, inputID})
	builder.qry.Nodes[bounded].Limit = makePlan2Uint64ConstExprWithType(1)
	return bounded, false
}

func plainExistsInputNode(node *plan.Node) bool {
	return node.Limit == nil && node.Offset == nil && node.RankOption == nil &&
		len(node.OrderBy) == 0 && len(node.FilterList) == 0 && len(node.OnList) == 0 &&
		len(node.ViewPath) == 0 && len(node.LockTargets) == 0 && len(node.WinSpecList) == 0 &&
		!node.FilterIsBarrier && !node.IsEnd && !node.NotCacheable &&
		node.ExtraOptions == "" && node.ValuesWarningRow() == 0
}

func existsLocalColumn(expr *plan.Expr, tag int32) bool {
	col := expr.GetCol()
	return col != nil && col.RelPos == tag && expr.PreparedNumeric == nil
}

func isPlainExistsStarCount(expr *plan.Expr) bool {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 1 || uint64(fn.Func.Obj)&function.Distinct != 0 {
		return false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	lit := fn.Args[0].GetLit()
	return id == function.STARCOUNT && lit != nil && lit.Src == nil && lit.GetI64Val() == 1
}
