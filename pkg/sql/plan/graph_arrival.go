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
	"context"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// graphArrival identifies the result join of a single shortest-path
// aggregate. The first edge is a column in the vertex row itself.
type graphArrival struct {
	cte *tree.CTE
	end string
}

// buildGraphArrival runs once on the final aggregate, after ordinary
// join ordering. A recursive scan has a placeholder estimate. Count only
// the first step, whose distinct departure keys survive deduplication
// and whose phase is already eligible. Dangling ends also reach the join.
func (builder *QueryBuilder) buildGraphArrival(root int32) {
	q := builder.qry
	if builder.optimizerHints != nil && (builder.optimizerHints.joinOrdering != 0 || builder.optimizerHints.determineShuffle != 0) ||
		builder.joinSpillMem != 0 || len(builder.recursiveCTEOwners) != 1 {
		return
	}
	join := q.Nodes[root]
	for (join.NodeType == plan.Node_PROJECT || join.NodeType == plan.Node_AGG) && len(join.Children) == 1 {
		// CalcNodeDOP forces the entire input of a single-stage aggregate
		// to one worker, even for a shuffled join. Check the aggregate
		// left by optimizeDistinctAgg before costing a parallel build.
		if join.NodeType == plan.Node_AGG && RequiresSingleStageDistinctAgg(join) {
			return
		}
		join = q.Nodes[join.Children[0]]
	}
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_INNER || len(join.OnList) != 1 ||
		len(join.RuntimeFilterBuildList) != 0 || join.SpillMem != 0 ||
		builder.joinInputContainsCTEHashBuildScan(join.Children[1], make(map[int32]bool)) {
		return
	}
	vertex, rows := q.Nodes[join.Children[0]], q.Nodes[join.Children[1]]
	if rows.NodeType == plan.Node_FILTER && len(rows.Children) == 1 {
		rows = q.Nodes[rows.Children[0]]
	}
	if rows.NodeType != plan.Node_SINK_SCAN || len(rows.BindingTags) != 1 ||
		!isPrimaryKeyLeaf(vertex, map[int32]bool{rows.BindingTags[0]: true}, join.OnList) ||
		vertex.Stats == nil || vertex.Stats.TableCnt < threshHoldForHashShuffle ||
		len(vertex.FilterList) != 0 || IsSnapshotValid(vertex.ScanSnapshot) {
		return
	}
	// The first search column holds the departure key. Without it the
	// build could retain just the arrival key on either side.
	reads := make(map[[2]int32]int)
	builder.countColRefsAbove(root, join.NodeId, reads)
	if reads[[2]int32{rows.BindingTags[0], 0}] == 0 {
		return
	}
	for id, ref := range builder.recursiveCTEOwners {
		cte := q.Nodes[id]
		if ref.ast != builder.graphArrival.cte || len(cte.SourceStep) == 0 {
			return
		}
		anchor := q.Nodes[q.Steps[cte.SourceStep[0]]]
		for (anchor.NodeType == plan.Node_SINK || anchor.NodeType == plan.Node_PROJECT) && len(anchor.Children) == 1 {
			anchor = q.Nodes[anchor.Children[0]]
		}
		if builder.arrivalBuildFits(vertex, anchor) {
			join.Children[0], join.Children[1] = join.Children[1], join.Children[0]
		}
	}
}

func (builder *QueryBuilder) arrivalBuildFits(vertex, anchor *plan.Node) bool {
	def := vertex.TableDef
	if anchor.NodeType != plan.Node_TABLE_SCAN || anchor.Stats == nil || anchor.TableDef == nil ||
		anchor.TableDef.TblId != def.TblId || len(anchor.BindingTags) != 1 || IsSnapshotValid(anchor.ScanSnapshot) {
		return false
	}
	key := SinglePrimaryKeyColumn(def)
	pos, ok := anchor.TableDef.Name2ColIndex[builder.graphArrival.end]
	if !ok || key == nil || !types.T(key.Typ.Id).IsInteger() || key.Typ.Id != anchor.TableDef.Cols[pos].Typ.Id ||
		types.T(key.Typ.Id).TypeLen() != 8 {
		return false
	}
	if len(anchor.FilterList) != 0 && (len(anchor.FilterList) != 1 ||
		!isNotNullOnColumn(anchor.FilterList[0], anchor.BindingTags[0], pos)) {
		return false
	}
	proc := builder.compCtx.GetProcess()
	recorder, ok := builder.compCtx.(interface{ RecordJoinDomain(JoinDomainDependency) })
	if !ok || proc == nil || proc.Base == nil || proc.Base.Lim.Size != 0 || proc.GetTxnOperator() == nil {
		return false
	}
	ws, ok := proc.GetTxnOperator().GetWorkspace().(interface {
		NonNullRowBounds(context.Context, uint64, uint64, uint32, types.Type) (uint64, uint64, types.TS)
	})
	if !ok {
		return false
	}
	end := anchor.TableDef.Cols[pos]
	// Keep the PK runtime filter when the endpoints could fit in an
	// IN list. Many departures may all point at a single vertex.
	vertices := vertex.Stats.TableCnt
	ndv := builder.getColNdv(&plan.ColRef{RelPos: anchor.BindingTags[0], ColPos: pos})
	if !(ndv > float64(GetInFilterCardLimitOnPK(proc.GetService(), vertices)) && ndv <= vertices) {
		return false
	}
	first, all, ts := ws.NonNullRowBounds(builder.GetContext(), def.DbId, def.TblId, end.Seqnum, MakeTypeByPlan2Type(end.Typ))
	available := int64(system.MemoryTotal()) - fileservice.GlobalMemoryCacheSizeHint.Load()
	if !arrivalCostAllows(vertices, anchor.Stats.Outcnt, first, all) ||
		!arrivalBuildMemoryFits(all, system.GoMaxProcs(), colexec.ResolveSpillThreshold(0), available) ||
		!arrivalBuildPays(all, min(float64(first), anchor.Stats.Outcnt), ndv, groupShuffleWorkers(vertex, builder)) {
		return false
	}
	dep := JoinDomainDependency{database: def.DbId, table: def.TblId, analyzed: ts}
	if ts.IsEmpty() || !dep.current(proc) {
		return false
	}
	recorder.RecordJoinDomain(dep)
	return true
}

// The vertex build retains one 8-byte key. A pair retains at least two,
// plus row lists for repeated arrivals. Require a 4:3 payload advantage
// before counting any expansion. Check both estimates against independent
// snapshot bounds. A large discrepancy can also distort shuffle planning.
func arrivalCostAllows(vertices, anchors float64, first, all uint64) bool {
	if first == 0 || first > all {
		return false
	}
	n, k := float64(all), float64(first)
	return vertices == n && anchors >= 0.8*k && anchors <= 1.2*k && anchors <= n &&
		3*min(k, anchors) >= 2*n
}

// Estimate build work on the critical path, not peak memory. The pair
// build is serial. Charge a busy vertex worker twice the average rows
// (at most the whole table), including the hash table's capacity steps.
// Ignore repeated-key lists and subsequent hops on the pair side.
func arrivalBuildPays(rows uint64, pairs, ndv float64, workers int32) bool {
	if workers < 2 {
		return false
	}
	busy := uint64(math.Ceil(2 * float64(rows) / float64(workers)))
	keys := uint64(min(ndv, pairs))
	return hashtable.EstimateInt64HashMapSize(busy)+8*busy <
		hashtable.EstimateInt64HashMapSize(keys)+16*uint64(pairs)
}

// Budget the whole build independently of estimated parallelism. Keep
// two copies of all keys within one worker's automatic spill target.
// Each PK build preallocates for its bucket. Even if every bucket just
// doubled at half load, at most four 16-byte cells per row suffice,
// plus one initial allocation per worker. Reserve the same amount again
// for growth within one eighth of CN memory after the cache reservation.
func arrivalBuildMemoryFits(rows uint64, cpus int, target, available int64) bool {
	if cpus < 1 || target <= 0 || available <= 0 || rows > uint64(target)/16 {
		return false
	}
	budget := uint64(available) / 16
	initial := hashtable.Int64HashMapInitialAllocationBytes()
	return uint64(cpus) <= budget/initial && rows <= (budget-uint64(cpus)*initial)/(64+8)
}
