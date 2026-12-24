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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// boundedScalarCountTruth replaces the scalar aggregate with the same input
// under a one-row witness projection. The caller owns a direct WHERE consumer
// and uses the ordinary EXISTS MARK-to-SEMI lowering.
func (builder *QueryBuilder) boundedScalarCountTruth(outerID int32, expr *plan.Expr) (int32, bool) {
	f := expr.GetF()
	if f == nil || f.Func == nil || len(f.Args) != 2 || expr.PreparedNumeric != nil || expr.AuxId < 0 {
		return 0, false
	}
	id, _ := function.DecodeOverloadID(f.Func.Obj)
	if id != function.GREAT_THAN || f.Args[0].Typ.Id != int32(types.T_int64) ||
		f.Args[1].Typ.Id != int32(types.T_int64) || f.Args[0].PreparedNumeric != nil ||
		f.Args[1].PreparedNumeric != nil {
		return 0, false
	}
	sub, zero := f.Args[0].GetSub(), f.Args[1].GetLit()
	if sub == nil || sub.Typ != plan.SubqueryRef_SCALAR || sub.Child != nil || sub.RowSize != 1 ||
		zero == nil || zero.Isnull || zero.Src != nil || zero.GetI64Val() != 0 ||
		!builder.canOptimizeUncorrelatedExistence() {
		return 0, false
	}

	// An empty SEMI build can skip the outer child entirely. A scalar COUNT
	// supplies a row even when it counts zero, so its outer child can still
	// report errors or effects. Only skip the one-row dummy input used by
	// SELECT without a real FROM source.
	outer := builder.qry.Nodes[outerID]
	if outer.NodeType != plan.Node_VALUE_SCAN || !plainUnboundedInputNode(outer) ||
		!plainCountReportNode(outer) || len(outer.Children) != 0 ||
		outer.TableDef != nil || outer.RowsetData != nil {
		return 0, false
	}

	project := builder.qry.Nodes[sub.NodeId]
	owner := builder.ctxByNode[sub.NodeId]
	if owner == nil || owner.queryBlockOwner == nil || owner.hasHaving ||
		project.NodeType != plan.Node_PROJECT || !plainUnboundedInputNode(project) ||
		len(project.Children) != 1 || len(project.ProjectList) != 1 || len(project.BindingTags) != 1 {
		return 0, false
	}
	agg := builder.qry.Nodes[project.Children[0]]
	if agg.NodeType != plan.Node_AGG || !plainUnboundedInputNode(agg) || !plainCountReportNode(agg) ||
		len(agg.Children) != 1 || len(agg.BindingTags) != 2 || len(agg.GroupBy) != 0 ||
		len(agg.GroupingFlag) != 0 || len(agg.AggList) != 1 ||
		!isPlainExistsStarCount(agg.AggList[0]) ||
		!existsLocalColumn(project.ProjectList[0], agg.BindingTags[1]) || project.ProjectList[0].GetCol().ColPos != 0 {
		return 0, false
	}

	// Leave unfiltered COUNT on its existing path, which can use table
	// metadata. At this point the WHERE predicates still own a filter node.
	filterID := agg.Children[0]
	scanID, ok := builder.totalLocalScanFilter(filterID, owner)
	if !ok {
		return 0, false
	}
	return builder.boundedWitnessProject([]int32{filterID, scanID}, owner), true
}

// totalLocalScanFilter returns the plain scan below a FILTER whose predicates
// read only that scan and cannot fail. Stopping the scan after one qualifying
// row then cannot suppress a predicate error.
func (builder *QueryBuilder) totalLocalScanFilter(filterID int32, owner *BindContext) (int32, bool) {
	filter := builder.qry.Nodes[filterID]
	if filter.NodeType != plan.Node_FILTER || !plainCountReportNode(filter) ||
		builder.ctxByNode[filterID] != owner || len(filter.Children) != 1 ||
		len(filter.BindingTags) != 0 || len(filter.FilterList) == 0 {
		return 0, false
	}
	scanID := filter.Children[0]
	if !builder.isPlainOrdinaryScan(scanID, owner) {
		return 0, false
	}
	scan := builder.qry.Nodes[scanID]
	tags := map[int32]bool{scan.BindingTags[0]: true}
	for _, predicate := range filter.FilterList {
		if !existentialDisjunctionExprIsLocal(predicate, tags) ||
			!builder.existentialPredicateIsTotal(predicate, nil) {
			return 0, false
		}
	}
	return scanID, true
}

// boundedWitnessProject copies the input chain under a one-row constant
// projection. Fresh bindings keep a different consumer from acquiring the
// limit once pagination pushdown moves it onto the scan.
func (builder *QueryBuilder) boundedWitnessProject(chain []int32, owner *BindContext) int32 {
	input, _ := builder.copyExistentialDisjunctionInput(chain)
	return builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{input},
		BindingTags: []int32{builder.genNewBindTag()},
		ProjectList: []*plan.Expr{makePlan2Int64ConstExprWithType(1)},
		Limit:       makePlan2Uint64ConstExprWithType(1),
	}, owner)
}

// boundedPlainGroupWitness bounds a plain GROUP BY witness. Grouping by
// non-empty keys without aggregates or HAVING is non-empty exactly when its
// input is, so one input row decides the existential consumer.
func (builder *QueryBuilder) boundedPlainGroupWitness(rootID int32, owner *BindContext) (int32, bool) {
	project := builder.qry.Nodes[rootID]
	aggID := project.Children[0]
	agg := builder.qry.Nodes[aggID]
	// Without keys the aggregate is scalar and returns a row on empty input.
	// A plain GROUP BY marks every key active; grouping extensions do not.
	if owner.hasHaving || owner.isDistinct || owner.isGroupingSet || owner.groupingFuncAllowed ||
		owner.sortRollup || owner.normalizeGroupingSetDistinct || agg.NodeType != plan.Node_AGG ||
		builder.ctxByNode[aggID] != owner || !plainUnboundedInputNode(agg) || !scalarAggPlainNode(agg) ||
		len(agg.Children) != 1 || len(agg.BindingTags) != 2 || len(agg.GroupBy) == 0 ||
		len(agg.AggList) != 0 || len(agg.GroupingFlag) != len(agg.GroupBy) ||
		hasInactiveGroupingColumn(agg.GroupingFlag) ||
		!truncationSafeLocalExpr(project.ProjectList[0], map[int32]bool{agg.BindingTags[0]: true}) {
		return 0, false
	}

	chain := []int32{agg.Children[0]}
	if builder.qry.Nodes[chain[0]].NodeType == plan.Node_FILTER {
		scanID, ok := builder.totalLocalScanFilter(chain[0], owner)
		if !ok {
			return 0, false
		}
		chain = append(chain, scanID)
	} else if !builder.isPlainOrdinaryScan(chain[0], owner) {
		return 0, false
	}

	// The grouping keys are no longer evaluated, so they must not hide an error.
	scanTags := map[int32]bool{builder.qry.Nodes[chain[len(chain)-1]].BindingTags[0]: true}
	for _, key := range agg.GroupBy {
		if !truncationSafeLocalExpr(key, scanTags) {
			return 0, false
		}
	}
	return builder.boundedWitnessProject(chain, owner), true
}

// truncationSafeLocalExpr proves that an expression reading only tags can
// stop being evaluated without hiding an error or a parameter-dependent value.
func truncationSafeLocalExpr(expr *plan.Expr, tags map[int32]bool) bool {
	return isTruncationSafeRowExpr(expr) && existentialDisjunctionExprIsLocal(expr, tags)
}

func (builder *QueryBuilder) canOptimizeUncorrelatedExistence() bool {
	return builder.qry.StmtType == plan.Query_SELECT && builder.qry.Correlation == nil &&
		!builder.isForUpdate && !builder.sqlCalcFoundRows && builder.persistedViewTarget == "" &&
		builder.zeroScalarPolicy == zeroScalarExecutable && !builder.subqueryPredicatePlanningDisabled()
}

// optimizeUncorrelatedExists runs after correlation has been ruled out and
// before the positive filter acquires a MARK join. A scalar COUNT(*) over a
// plain scan always produces one row. A raw scan or a plain GROUP BY needs a
// witness, but its consumer cannot distinguish one witness from many.
func (builder *QueryBuilder) optimizeUncorrelatedExists(rootID int32) (int32, bool) {
	if !builder.canOptimizeUncorrelatedExistence() {
		return rootID, false
	}

	project := builder.qry.Nodes[rootID]
	if project.NodeType != plan.Node_PROJECT || !plainUnboundedInputNode(project) ||
		len(project.ProjectList) != 1 || len(project.BindingTags) != 1 || len(project.Children) != 1 {
		return rootID, false
	}
	owner := builder.ctxByNode[rootID]
	if owner == nil || owner.queryBlockOwner == nil {
		return rootID, false
	}
	inputID := project.Children[0]
	input := builder.qry.Nodes[inputID]
	if input.NodeType == plan.Node_AGG && len(input.GroupBy) > 0 {
		if bounded, ok := builder.boundedPlainGroupWitness(rootID, owner); ok {
			return bounded, false
		}
		return rootID, false
	}
	isCount := input.NodeType == plan.Node_AGG
	if isCount {
		if !plainUnboundedInputNode(input) || !scalarAggPlainNode(input) ||
			len(input.Children) != 1 || len(input.BindingTags) != 2 ||
			len(input.GroupBy) != 0 || len(input.GroupingFlag) != 0 || len(input.AggList) != 1 ||
			!existsLocalColumn(project.ProjectList[0], input.BindingTags[1]) ||
			project.ProjectList[0].GetCol().ColPos != 0 || !isPlainExistsStarCount(input.AggList[0]) {
			return rootID, false
		}
		inputID = input.Children[0]
		input = builder.qry.Nodes[inputID]
	}
	if !builder.isPlainOrdinaryScan(inputID, owner) {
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

// isPlainOrdinaryScan identifies an unfiltered scan in the same query block.
// Stopping after a witness row must not skip predicate evaluation or scan a
// different relation with special visibility or access semantics.
func (builder *QueryBuilder) isPlainOrdinaryScan(scanID int32, owner *BindContext) bool {
	scan := builder.qry.Nodes[scanID]
	scanOwner := builder.ctxByNode[scanID]
	return owner != nil && owner.queryBlockOwner != nil &&
		scanOwner != nil && scanOwner.queryBlockOwner == owner.queryBlockOwner &&
		scan.NodeType == plan.Node_TABLE_SCAN && plainUnboundedInputNode(scan) && scalarAggPlainNode(scan) &&
		len(scan.Children) == 0 && len(scan.BindingTags) == 1 && len(scan.BlockFilterList) == 0 &&
		scan.ObjRef != nil && scan.TableDef != nil && scan.ParentObjRef == nil &&
		scan.ObjRef.SchemaName != catalog.MO_CATALOG && scan.ObjRef.PubInfo == nil && scan.ObjRef.SubscriptionName == "" &&
		(scan.TableDef.TableType == "" || scan.TableDef.TableType == catalog.SystemOrdinaryRel) &&
		scan.TableDef.ViewSql == nil && scan.ClusterTable == nil && scan.ExternScan == nil &&
		!IsSnapshotValid(scan.ScanSnapshot) && scan.GetScanSnapshot().GetTenant() == nil &&
		!scan.IndexScanInfo.IsIndexScan && scan.IndexReaderParam == nil && builder.indexHintsByScan[scanID] == nil
}

func plainUnboundedInputNode(node *plan.Node) bool {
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
