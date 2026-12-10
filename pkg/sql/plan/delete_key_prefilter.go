// Copyright 2021 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

const deleteLookupKeyLimit = 64

type deleteLookupJoin struct {
	join       *plan.Node
	index      *plan.Node
	sourceSide int
}

type deleteLookupFilter struct {
	index *plan.Node
	probe *plan.RuntimeFilterSpec
	build *plan.RuntimeFilterSpec
}

// prefilterDeleteIndexes adds only missing filters after the ordinary
// optimizer has selected physical joins and remapped their columns.
func (builder *QueryBuilder) prefilterDeleteIndexes() {
	q := builder.qry
	if q.StmtType != plan.Query_DELETE || len(q.Steps) != 1 ||
		len(q.BackgroundQueries) != 0 || builder.isPrepareStatement ||
		builder.optimizerHints != nil && builder.optimizerHints.runtimeFilter != 0 {
		return
	}
	root := q.Nodes[q.Steps[0]]
	if root.NodeType != plan.Node_MULTI_UPDATE || len(root.Children) != 1 {
		return
	}
	indexTables := deleteIndexTableIDs(root)
	if len(indexTables) == 0 {
		return
	}
	input := q.Nodes[root.Children[0]]
	for input.NodeType == plan.Node_LOCK_OP && len(input.Children) == 1 {
		input = q.Nodes[input.Children[0]]
	}
	chain := make(map[int32]deleteLookupJoin)
	var edges []deleteLookupJoin
	for input.NodeType == plan.Node_JOIN && len(input.Children) == 2 {
		indexSide := -1
		for side, child := range input.Children {
			scan := q.Nodes[child]
			if scan.NodeType != plan.Node_TABLE_SCAN || scan.TableDef == nil || scan.IndexScanInfo.IsIndexScan {
				continue
			}
			if _, ok := indexTables[scan.TableDef.TblId]; ok {
				indexSide = side
				break
			}
		}
		if indexSide < 0 {
			break
		}
		if input.GetStats().GetHashmapStats().GetShuffle() {
			return
		}
		edge := deleteLookupJoin{input, q.Nodes[input.Children[indexSide]], 1 - indexSide}
		edges = append(edges, edge)
		chain[input.NodeId] = edge
		input = q.Nodes[input.Children[edge.sourceSide]]
	}
	if len(edges) == 0 || !validDeleteLookupSource(q, input, root.UpdateCtxList[0].GetTableDef().GetTblId()) {
		return
	}
	// Runtime-filter messages are coordinator-local. Keep the existing
	// placement and do not add a dependency to a distributed scan.
	if GetExecType(q, false, false) == ExecTypeAP_MULTICN {
		return
	}
	var filters []deleteLookupFilter
	for _, edge := range edges {
		if edge.join.JoinType != plan.Node_INNER || len(edge.index.RuntimeFilterProbeList) != 0 ||
			len(edge.join.OnList) != 1 || len(edge.join.RuntimeFilterBuildList) != 0 {
			continue
		}
		eq := edge.join.OnList[0].GetF()
		if eq == nil || eq.Func == nil || !IsEqualFunc(eq.Func.Obj) || len(eq.Args) != 2 {
			continue
		}
		for i, arg := range eq.Args {
			indexCol := arg.GetCol()
			if indexCol == nil || indexCol.RelPos != int32(1-edge.sourceSide) || indexCol.ColPos < 0 ||
				int(indexCol.ColPos) >= len(edge.index.ProjectList) {
				continue
			}
			scanKey := edge.index.ProjectList[indexCol.ColPos]
			col := scanKey.GetCol()
			pk := edge.index.GetTableDef().GetPkey().GetPkeyColName()
			if col == nil || pk == "" || col.ColPos < 0 || int(col.ColPos) >= len(edge.index.TableDef.Cols) ||
				edge.index.TableDef.Cols[col.ColPos].Name != pk || GetSortOrder(edge.index.TableDef, col.ColPos) != 0 {
				continue
			}
			key := DeepCopyExpr(eq.Args[1-i])
			if !remapDeleteLookupKey(q, key, edge.join.Children[edge.sourceSide], input.NodeId, int32(edge.sourceSide), chain) {
				continue
			}
			probeKey := DeepCopyExpr(scanKey)
			probeKey.GetCol().Name = pk
			tag := builder.genNewMsgTag()
			var probe, build *plan.RuntimeFilterSpec
			var ok bool
			if f := key.GetF(); f != nil {
				parts := make([]*plan.Expr, len(f.Args))
				for i, arg := range f.Args {
					parts[i] = input.ProjectList[arg.GetCol().ColPos]
				}
				probe, build, ok = builder.makeSerializedExactRuntimeFilterPair(
					tag, f.Func.Obj == function.SerialFullFunctionEncodeID,
					deleteLookupKeyLimit, probeKey, key, parts, false,
				)
			} else {
				probe, build, ok = builder.makeExactRuntimeFilterPair(
					tag, false, deleteLookupKeyLimit, probeKey, key, false,
				)
			}
			if ok {
				filters = append(filters, deleteLookupFilter{edge.index, probe, build})
			}
			break
		}
	}
	if len(filters) == 0 {
		return
	}

	// Everything below uses physical column positions. Keep the original
	// join and scan statistics and introduce one shared target source.
	add := func(n *plan.Node) int32 {
		n.NodeId = int32(len(q.Nodes))
		q.Nodes = append(q.Nodes, n)
		builder.ctxByNode = append(builder.ctxByNode, nil)
		return n.NodeId
	}
	project := physicalIdentityProjection(input)
	stageStats := func(n *plan.Node) *plan.Stats {
		stats := DeepCopyStats(n.Stats)
		stats.HashmapStats = &plan.HashMapStats{}
		return stats
	}
	sink := add(&plan.Node{
		NodeType: plan.Node_SINK, Children: []int32{input.NodeId},
		ProjectList: project, Stats: stageStats(input),
	})
	q.Steps = []int32{sink, root.NodeId}
	tail := edges[len(edges)-1]
	tail.join.Children[tail.sourceSide] = add(&plan.Node{
		NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0},
		ProjectList: DeepCopyExprList(project), Stats: stageStats(input),
	})
	for _, f := range filters {
		f.index.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{f.probe}
		q.Nodes[sink].RuntimeFilterBuildList = append(q.Nodes[sink].RuntimeFilterBuildList, f.build)
	}
}

// MultiUpdate owns the target and its index tables. Match those contexts to
// the target's index definitions rather than tracking scan nodes during bind.
func deleteIndexTableIDs(root *plan.Node) map[uint64]struct{} {
	if len(root.UpdateCtxList) < 2 {
		return nil
	}
	target := root.UpdateCtxList[0].GetTableDef()
	if target.GetTblId() == 0 {
		return nil
	}
	schema := root.UpdateCtxList[0].GetObjRef().GetSchemaName()
	ids := make(map[uint64]struct{}, len(target.Indexes))
	for _, idx := range target.Indexes {
		if idx == nil || !idx.TableExist || idx.IndexTableName == "" || isSpatialIndexDef(idx) {
			continue
		}
		for _, update := range root.UpdateCtxList[1:] {
			table := update.GetTableDef()
			if update.GetObjRef().GetSchemaName() == schema && table.GetTblId() != 0 &&
				table.GetName() == idx.IndexTableName &&
				table.GetPkey().GetPkeyColName() == indexLookupColumnName(idx) {
				ids[table.TblId] = struct{}{}
				break
			}
		}
	}
	return ids
}

// An index backfill can provide the target rows when its filter dependency
// is satisfied by its own index scan before the sink starts.
func validDeleteLookupSource(q *plan.Query, source *plan.Node, tableID uint64) bool {
	if source.Stats == nil || len(source.ProjectList) == 0 ||
		len(source.RecvMsgList) != 0 || len(source.SendMsgList) != 0 ||
		len(source.RuntimeFilterProbeList) != 0 {
		return false
	}
	if source.NodeType == plan.Node_TABLE_SCAN {
		return source.GetTableDef().GetTblId() == tableID &&
			(len(source.FilterList) != 0 || source.Limit != nil)
	}
	if source.NodeType != plan.Node_JOIN || source.JoinType != plan.Node_INDEX ||
		len(source.Children) != 2 || len(source.RuntimeFilterBuildList) != 1 {
		return false
	}
	table, index := q.Nodes[source.Children[0]], q.Nodes[source.Children[1]]
	if table.NodeType != plan.Node_TABLE_SCAN || table.GetTableDef().GetTblId() != tableID ||
		index.NodeType != plan.Node_TABLE_SCAN || !index.IndexScanInfo.IsIndexScan ||
		len(table.RuntimeFilterProbeList) != 1 || len(index.RuntimeFilterProbeList) != 0 ||
		len(table.RuntimeFilterBuildList) != 0 || len(index.RuntimeFilterBuildList) != 0 ||
		len(table.RecvMsgList) != 0 || len(table.SendMsgList) != 0 ||
		len(index.RecvMsgList) != 0 || len(index.SendMsgList) != 0 {
		return false
	}
	if len(table.FilterList) == 0 && len(index.FilterList) == 0 && source.Limit == nil {
		return false
	}
	probe, build := table.RuntimeFilterProbeList[0], source.RuntimeFilterBuildList[0]
	return probe != nil && build != nil && probe.Tag == build.Tag
}

func physicalIdentityProjection(node *plan.Node) []*plan.Expr {
	output := make([]*plan.Expr, len(node.ProjectList))
	for i, col := range node.ProjectList {
		output[i] = GetColExpr(col.Typ, 0, int32(i))
	}
	return output
}

func remapDeleteLookupKey(
	q *plan.Query, expr *plan.Expr, input, source, relPos int32, chain map[int32]deleteLookupJoin,
) bool {
	if col := expr.GetCol(); col != nil {
		if col.RelPos != relPos || col.ColPos < 0 {
			return false
		}
		for input != source {
			edge, ok := chain[input]
			if !ok || int(col.ColPos) >= len(edge.join.ProjectList) {
				return false
			}
			slot := edge.join.ProjectList[col.ColPos].GetCol()
			if slot == nil || slot.RelPos != int32(edge.sourceSide) || slot.ColPos < 0 {
				return false
			}
			col.ColPos = slot.ColPos
			input = edge.join.Children[edge.sourceSide]
		}
		col.RelPos = 0
		return int(col.ColPos) < len(q.Nodes[source].ProjectList)
	}
	f := expr.GetF()
	if f == nil || f.Func == nil || len(f.Args) == 0 ||
		f.Func.Obj != function.SerialFunctionEncodeID && f.Func.Obj != function.SerialFullFunctionEncodeID {
		return false
	}
	for _, arg := range f.Args {
		if arg.GetCol() == nil || !remapDeleteLookupKey(q, arg, input, source, relPos, chain) {
			return false
		}
	}
	return true
}
