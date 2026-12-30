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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// addPublishedViewBlockRanges runs on the validated positional plan. Only a
// subscriber FILTER on a live protected stream can supply a range. The
// subscriber predicate remains the only exact test for those rows.
func (builder *QueryBuilder) addPublishedViewBlockRanges(streams PublishedViewStreams) {
	if len(streams.LiveScans) == 0 || (builder.optimizerHints != nil && builder.optimizerHints.blockFilter == 2) {
		return
	}
	tracer := publishedViewRangeTracer{
		nodes: builder.qry.Nodes, streams: streams, liveScans: make(map[int32]struct{}, len(streams.LiveScans)),
	}
	for _, id := range streams.LiveScans {
		tracer.liveScans[id] = struct{}{}
	}
	visited := make(map[int32]struct{})
	var visit func(int32)
	visit = func(id int32) {
		if _, seen := visited[id]; seen {
			return
		}
		visited[id] = struct{}{}
		n := tracer.nodes[id]
		if HasLiteralZeroLimit(n) {
			return
		}
		if n.NodeType == pb.Node_FILTER && len(n.Children) == 1 && len(n.FilterList) == 1 && n.Limit == nil && n.Offset == nil {
			if _, live := streams.LiveConsumers[n.Children[0]]; live {
				if colIndex, ok := PublishedViewRangeColumn(n.FilterList[0]); ok {
					predicate := n.FilterList[0]
					scan, key, proven := tracer.trace(n.Children[0], predicate.GetF().Args[colIndex])
					if proven {
						blockRange := DeepCopyExpr(predicate)
						blockRange.GetF().Args[colIndex] = key
						if ExprIsZonemappable(builder.GetContext(), blockRange) {
							scan.BlockFilterList = deduplicateBlockFilterList(append(scan.BlockFilterList, blockRange))
						}
					}
				}
			}
		}
		for _, child := range n.Children {
			visit(child)
		}
	}
	for step, root := range builder.qry.Steps {
		if _, protected := streams.Producers[int32(step)]; !protected {
			visit(root)
		}
	}
}

// PublishedViewRangeColumn identifies the bare integer column in a checked
// published-view range with a same-type, source-free literal.
func PublishedViewRangeColumn(expr *Expr) (int, bool) {
	fn := expr.GetF()
	if !hasNonNilFunctionArgs(fn, 2) {
		return 0, false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	switch id {
	case function.EQUAL, function.LESS_THAN, function.LESS_EQUAL, function.GREAT_THAN, function.GREAT_EQUAL:
	default:
		return 0, false
	}
	i := 0
	if fn.Args[i].GetCol() == nil {
		i = 1
	}
	column, bound := fn.Args[i], fn.Args[1-i]
	col, lit := column.GetCol(), bound.GetLit()
	return i, col != nil && col.RelPos == 0 && col.ColPos >= 0 && types.T(column.Typ.Id).IsInteger() &&
		column.Typ.Id == bound.Typ.Id && lit != nil && lit.Value != nil && !lit.Isnull && lit.Src == nil &&
		!lit.IsBin && lit.RuntimeParameterKind == 0 && queryPublicationExprIsTotal(expr)
}

type publishedViewRangeTracer struct {
	nodes     []*Node
	streams   PublishedViewStreams
	liveScans map[int32]struct{}
}

// wanted is a child output reference. ProjectList resolves that position to
// this node's input layout. A nil wanted checks the other JOIN input for
// errors and effects without attempting to move the subscriber range there.
func (t publishedViewRangeTracer) trace(id int32, wanted *Expr) (*Node, *Expr, bool) {
	n := t.nodes[id]
	if n.Limit != nil || n.Offset != nil || n.RankOption != nil || len(n.OrderBy) != 0 ||
		len(n.GroupBy) != 0 || len(n.AggList) != 0 || len(n.WinSpecList) != 0 ||
		!queryPublicationNodeExpressionsAreTotal(n, queryPublicationExprIsTotal) {
		return nil, nil, false
	}
	for _, expr := range n.ProjectList {
		col := expr.GetCol()
		if col == nil || col.RelPos < 0 || col.ColPos < 0 ||
			(col.RelPos != 0 && (n.NodeType != pb.Node_JOIN || col.RelPos != 1)) {
			return nil, nil, false
		}
	}
	var input *Expr
	if wanted != nil {
		pos := wanted.GetCol().ColPos
		if int(pos) >= len(n.ProjectList) || !publishedViewSlotTypeMatches(wanted.Typ, n.ProjectList[pos].Typ) {
			return nil, nil, false
		}
		input = n.ProjectList[pos]
	}

	switch n.NodeType {
	case pb.Node_SINK_SCAN:
		if step, ok := t.streams.LiveConsumers[id]; ok {
			return t.trace(t.streams.Producers[step], input)
		}
	case pb.Node_SINK, pb.Node_PROJECT, pb.Node_FILTER:
		if len(n.Children) == 1 && len(n.SourceStep) == 0 {
			return t.trace(n.Children[0], input)
		}
	case pb.Node_JOIN:
		if n.JoinType == pb.Node_INNER && len(n.Children) == 2 && len(n.SourceStep) == 0 {
			side := input.GetCol().GetRelPos()
			if _, _, ok := t.trace(n.Children[1-side], nil); ok {
				return t.trace(n.Children[side], input)
			}
		}
	case pb.Node_TABLE_SCAN:
		if _, live := t.liveScans[id]; !live || len(n.Children) != 0 || len(n.SourceStep) != 0 {
			return nil, nil, false
		}
		if input == nil {
			return nil, nil, true
		}
		pos := input.GetCol().ColPos
		def := n.TableDef
		pk := def.Pkey
		if n.IndexScanInfo.IsIndexScan || def.ClusterBy != nil || pk == nil || len(pk.Names) != 1 || int(pos) >= len(def.Cols) {
			return nil, nil, false
		}
		col := def.Cols[pos]
		if col == nil || col.Hidden || !col.Primary || col.Name == catalog.FakePrimaryKeyColName ||
			col.Name != pk.PkeyColName || col.Name != pk.Names[0] || !publishedViewSlotTypeMatches(input.Typ, col.Typ) {
			return nil, nil, false
		}
		key := publishedViewSlot(0, pos, col.Typ)
		// Storage removes the exact qualifier. Both identifiers may
		// contain dots, so an unqualified name would be ambiguous.
		key.GetCol().TblName = def.Name
		key.GetCol().Name = def.Name + "." + col.Name
		return n, key, true
	}
	return nil, nil, false
}
