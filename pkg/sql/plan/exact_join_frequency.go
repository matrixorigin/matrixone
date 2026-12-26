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

package plan

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	plan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	pbstats "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	analyzestats "github.com/matrixorigin/matrixone/pkg/statistics/analyze"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type exactJoinScan struct {
	node         *plan.Node
	distribution *pbstats.ExactJoinDistribution
}

type exactJoinEdge struct {
	left, right *plan.ColRef
}

func exactJoinScanForNode(node *plan.Node, builder *QueryBuilder) (*exactJoinScan, bool) {
	if builder == nil || builder.compCtx == nil ||
		node == nil || node.NodeType != plan.Node_TABLE_SCAN || node.TableDef == nil ||
		len(node.BindingTags) != 1 || len(node.FilterList) != 0 ||
		len(node.BlockFilterList) != 0 || node.Limit != nil || node.Offset != nil ||
		node.Stats == nil || IsSnapshotValid(node.ScanSnapshot) {
		return nil, false
	}
	// The frequency cache is keyed by table ID, not by scan snapshot.
	w := builder.getStatsInfoByTableID(node.TableDef.TblId)
	if w == nil || w.GetStats() == nil {
		return nil, false
	}
	stats := w.GetStats()
	d := stats.JoinDistribution
	if d == nil || d.Version != pbstats.ExactJoinDistributionVersion ||
		d.PopulationRows == 0 ||
		(d.PopulationRows > pbstats.ExactJoinMaxRows && (len(d.Columns) > 0 || len(d.Pairs) > 0)) ||
		len(d.Columns) > pbstats.ExactJoinMaxColumns ||
		len(d.Pairs) > pbstats.ExactJoinMaxColumns*(pbstats.ExactJoinMaxColumns-1)/2 ||
		d.TableVersion != node.TableDef.Version ||
		float64(d.PopulationRows) != stats.TableCnt ||
		node.Stats.Outcnt != stats.TableCnt ||
		node.Stats.TableCnt != stats.TableCnt ||
		stats.TableName == "" {
		return nil, false
	}
	return &exactJoinScan{node: node, distribution: d}, true
}

// JoinDomainDependency keeps just the identity and observation timestamp
// of a domain that justified a rewrite. The bitmap belongs to the stats cache.
type JoinDomainDependency struct {
	database, table uint64
	analyzed        types.TS
}

func (d JoinDomainDependency) current(proc *process.Process) bool {
	if proc == nil || proc.Base == nil || proc.GetTxnOperator() == nil {
		return false
	}
	reader, ok := proc.GetTxnOperator().GetWorkspace().(interface {
		JoinDomainCurrent(db, table uint64, analyzed types.TS) bool
	})
	return ok && reader.JoinDomainCurrent(d.database, d.table, d.analyzed)
}

type exactJoinKeyDomain struct {
	*pbstats.IntegerDomain
	distinct   uint64
	dependency JoinDomainDependency
}

// exactJoinDomain accepts only the column from this ANALYZE generation.
// Ordinary extrema, NULL counts and NDV can all come from a row sample.
func exactJoinDomain(node *plan.Node, ref *plan.ColRef, builder *QueryBuilder) *exactJoinKeyDomain {
	scan, ok := exactJoinScanForNode(node, builder)
	if !ok || ref == nil || ref.RelPos != node.BindingTags[0] || ref.ColPos < 0 || int(ref.ColPos) >= len(node.TableDef.Cols) {
		return nil
	}
	col := node.TableDef.Cols[ref.ColPos]
	dist := scan.distribution
	domains := dist.IntegerDomains
	if col == nil || len(domains) == 0 || len(domains) > analyzestats.MaxIntegerDomains ||
		dist.ProtoSize() > pbstats.ExactJoinMaxProtoBytes || len(dist.IntegerDomainSnapshot) != len(types.TS{}) {
		return nil
	}
	var found *pbstats.IntegerDomain
	var count uint64
	for i, d := range domains {
		ndv, valid := analyzestats.IntegerDomainNDV(d, dist.PopulationRows)
		if !valid || (i > 0 && (domains[0].Name == d.Name || domains[0].Seqnum == d.Seqnum)) {
			return nil
		}
		if d.Name == col.Name && d.Seqnum == col.Seqnum && d.TypeId == uint32(col.Typ.Id) {
			found, count = d, ndv
		}
	}
	dep := JoinDomainDependency{database: node.TableDef.DbId, table: node.TableDef.TblId, analyzed: types.TS(dist.IntegerDomainSnapshot)}
	if found == nil || !dep.current(builder.compCtx.GetProcess()) {
		return nil
	}
	return &exactJoinKeyDomain{IntegerDomain: found, distinct: count, dependency: dep}
}

func exactJoinColumn(scan *exactJoinScan, ref *plan.ColRef) (*pbstats.JoinColumnDistribution, int, bool) {
	if scan == nil || ref == nil || ref.RelPos != scan.node.BindingTags[0] ||
		ref.ColPos < 0 || int(ref.ColPos) >= len(scan.node.TableDef.Cols) {
		return nil, 0, false
	}
	column := scan.node.TableDef.Cols[ref.ColPos]
	if column == nil || !types.T(column.Typ.Id).IsInteger() {
		return nil, 0, false
	}
	for i, summary := range scan.distribution.Columns {
		if summary != nil && summary.Name == column.Name &&
			summary.Seqnum == uint32(column.Seqnum) &&
			summary.TypeId == uint32(column.Typ.Id) {
			return summary, i, true
		}
	}
	return nil, 0, false
}

func exactJoinEdgeFromNode(node *plan.Node) (exactJoinEdge, bool) {
	if node == nil || node.NodeType != plan.Node_JOIN ||
		node.JoinType != plan.Node_INNER || len(node.OnList) != 1 ||
		len(node.FilterList) != 0 || len(node.Children) != 2 {
		return exactJoinEdge{}, false
	}
	fn := node.OnList[0].GetF()
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "=" || len(fn.Args) != 2 {
		return exactJoinEdge{}, false
	}
	left, right := fn.Args[0].GetCol(), fn.Args[1].GetCol()
	if left == nil || right == nil || left.RelPos == right.RelPos ||
		fn.Args[0].Typ.Id != fn.Args[1].Typ.Id {
		return exactJoinEdge{}, false
	}
	return exactJoinEdge{left: left, right: right}, true
}

func exactJoinColumnCounts(column *pbstats.JoinColumnDistribution) map[uint64]uint64 {
	counts := make(map[uint64]uint64, len(column.Values))
	for _, value := range column.Values {
		if value != nil {
			counts[value.Key] = value.Count
		}
	}
	return counts
}

func estimateExactTwoTableJoin(
	left, right *exactJoinScan,
	edge exactJoinEdge,
) (float64, bool) {
	if edge.left.RelPos != left.node.BindingTags[0] {
		left, right = right, left
	}
	lcol, _, lok := exactJoinColumn(left, edge.left)
	rcol, _, rok := exactJoinColumn(right, edge.right)
	if !lok || !rok || lcol.TypeId != rcol.TypeId {
		return 0, false
	}
	rightCounts := exactJoinColumnCounts(rcol)
	var rows float64
	for _, v := range lcol.Values {
		if v != nil {
			rows += float64(v.Count) * float64(rightCounts[v.Key])
		}
	}
	return rows, true
}

// estimateExactJoinRows only consumes complete same-snapshot ANALYZE evidence
// for direct integer equijoins. All other shapes retain the normal estimator.
func estimateExactJoinRows(node *plan.Node, builder *QueryBuilder) (float64, bool) {
	edge, ok := exactJoinEdgeFromNode(node)
	if !ok {
		return 0, false
	}
	leftNode, rightNode := builder.qry.Nodes[node.Children[0]], builder.qry.Nodes[node.Children[1]]
	if leftNode.NodeType == plan.Node_TABLE_SCAN && rightNode.NodeType == plan.Node_TABLE_SCAN {
		left, lok := exactJoinScanForNode(leftNode, builder)
		right, rok := exactJoinScanForNode(rightNode, builder)
		if !lok || !rok {
			return 0, false
		}
		return estimateExactTwoTableJoin(left, right, edge)
	}
	var nested, outer *plan.Node
	if leftNode.NodeType == plan.Node_JOIN && rightNode.NodeType == plan.Node_TABLE_SCAN {
		nested, outer = leftNode, rightNode
	} else if rightNode.NodeType == plan.Node_JOIN && leftNode.NodeType == plan.Node_TABLE_SCAN {
		nested, outer = rightNode, leftNode
	} else {
		return 0, false
	}
	innerEdge, ok := exactJoinEdgeFromNode(nested)
	if !ok {
		return 0, false
	}
	innerLeftNode, innerRightNode := builder.qry.Nodes[nested.Children[0]], builder.qry.Nodes[nested.Children[1]]
	first, ok1 := exactJoinScanForNode(innerLeftNode, builder)
	second, ok2 := exactJoinScanForNode(innerRightNode, builder)
	third, ok3 := exactJoinScanForNode(outer, builder)
	if !ok1 || !ok2 || !ok3 {
		return 0, false
	}
	byTag := map[int32]*exactJoinScan{
		first.node.BindingTags[0]:  first,
		second.node.BindingTags[0]: second,
		third.node.BindingTags[0]:  third,
	}
	if len(byTag) != 3 {
		return 0, false
	}
	thirdTag := third.node.BindingTags[0]
	var factRef, outerDimRef *plan.ColRef
	if edge.left.RelPos == thirdTag {
		factRef, outerDimRef = edge.right, edge.left
	} else if edge.right.RelPos == thirdTag {
		factRef, outerDimRef = edge.left, edge.right
	} else {
		return 0, false
	}
	fact := byTag[factRef.RelPos]
	if fact == nil || fact == third {
		return 0, false
	}
	var innerFactRef, innerDimRef *plan.ColRef
	if innerEdge.left.RelPos == factRef.RelPos {
		innerFactRef, innerDimRef = innerEdge.left, innerEdge.right
	} else if innerEdge.right.RelPos == factRef.RelPos {
		innerFactRef, innerDimRef = innerEdge.right, innerEdge.left
	} else {
		return 0, false
	}
	innerDim := byTag[innerDimRef.RelPos]
	if innerDim == nil || innerDim == fact || innerDim == third {
		return 0, false
	}
	factA, indexA, okA := exactJoinColumn(fact, innerFactRef)
	factB, indexB, okB := exactJoinColumn(fact, factRef)
	dimA, _, okDimA := exactJoinColumn(innerDim, innerDimRef)
	dimB, _, okDimB := exactJoinColumn(third, outerDimRef)
	if !okA || !okB || !okDimA || !okDimB ||
		indexA == indexB || factA.TypeId != dimA.TypeId || factB.TypeId != dimB.TypeId {
		return 0, false
	}
	var pair *pbstats.JoinPairDistribution
	for _, p := range fact.distribution.Pairs {
		if p != nil && (p.FirstColumn == uint32(indexA) && p.SecondColumn == uint32(indexB) ||
			p.FirstColumn == uint32(indexB) && p.SecondColumn == uint32(indexA)) {
			pair = p
			break
		}
	}
	if pair == nil {
		return 0, false
	}
	countsA, countsB := exactJoinColumnCounts(dimA), exactJoinColumnCounts(dimB)
	reversed := pair.FirstColumn != uint32(indexA)
	var rows float64
	for _, value := range pair.Values {
		if value == nil {
			continue
		}
		a, b := value.First, value.Second
		if reversed {
			a, b = b, a
		}
		rows += float64(value.Count) * float64(countsA[a]) * float64(countsB[b])
	}
	return rows, true
}
