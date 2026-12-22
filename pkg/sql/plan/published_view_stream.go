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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
)

// PublishedViewStreamOption describes a coordinator plan shape, not permission.
// These logical SINK nodes are never emitted as worker pipeline operators.
const PublishedViewStreamOption = "published-view-stream"

// PublishedViewStreams is compile-time wiring. Dead producers appear in
// Producers, but have no entry in LiveConsumers and are never started.
type PublishedViewStreams struct {
	Producers     map[int32]int32 // step -> sink node
	LiveConsumers map[int32]int32 // scan node -> producer step
	LiveScans     []int32         // checked table scans, in executable traversal order
}

func (r PublishedViewBindingRequirement) MatchesScan(n *Node) bool {
	ref, def := n.GetObjRef(), n.GetTableDef()
	return n.GetNodeType() == pb.Node_TABLE_SCAN && n.ScanSnapshot == nil &&
		n.ParentObjRef == nil && n.IndexReaderParam == nil && n.GetRankOption() == nil && n.GetTableDef().GetTblFunc() == nil &&
		publishedViewBindingIdentity(ref, def, r.Alias, r.Database, r.Name) &&
		uint32(ref.PubInfo.TenantId) == r.Publisher && def.DbId == r.DatabaseID && def.TblId == r.TableID &&
		def.LogicalId == r.LogicalID && def.Version == r.Version && def.TableType == r.Kind && r.Kind == catalog.SystemOrdinaryRel
}

// HasLiteralZeroLimit identifies the plan shape for which the compiler emits
// an empty pipeline without constructing the node's operators or children.
func HasLiteralZeroLimit(n *Node) bool {
	limit, ok := n.GetLimit().GetLit().GetValue().(*pb.Literal_U64Val)
	return ok && limit.U64Val == 0
}

// ValidatePublishedViewStreams checks the optimized graph, independently of
// binding contexts. Unreachable leaves retain their authorization requirements.
func ValidatePublishedViewStreams(ctx context.Context, q *Query, reqs []PublishedViewBindingRequirement) (PublishedViewStreams, error) {
	return ValidatePublishedViewStreamsWithFoundRows(ctx, q, reqs, nil)
}

// ValidatePublishedViewStreamsWithFoundRows keeps the producer for a counted
// LIMIT 0 alive. Nested zero limits still prune their own input streams.
func ValidatePublishedViewStreamsWithFoundRows(ctx context.Context, q *Query, reqs []PublishedViewBindingRequirement, countOwner *Node) (PublishedViewStreams, error) {
	var result PublishedViewStreams
	if len(reqs) == 0 {
		for _, n := range q.GetNodes() {
			if n.GetExtraOptions() == PublishedViewStreamOption {
				return result, moerr.NewInternalError(ctx, "published view plan is missing its statement requirements")
			}
		}
		return result, nil
	}
	invalid := moerr.NewInternalError(ctx, "invalid published view stream topology")
	if q == nil || q.StmtType != pb.Query_SELECT || len(q.Steps) == 0 {
		return result, invalid
	}
	result.Producers = make(map[int32]int32)
	result.LiveConsumers = make(map[int32]int32)
	consumers, sinks := make(map[int32]int32), make(map[int32]int32)
	leaves := make(map[int32]int)
	node := func(id int32) *Node {
		if id < 0 || int(id) >= len(q.Nodes) {
			return nil
		}
		return q.Nodes[id]
	}
	for i, r := range reqs {
		if r.Parent < -1 || int(r.Parent) >= i {
			return result, invalid
		}
		if r.Node >= 0 {
			if r.Parent < 0 || r.Step != -1 || r.Consumer != -1 {
				return result, invalid
			}
			if _, exists := leaves[r.Node]; exists {
				return result, invalid
			}
			leaves[r.Node] = i
			continue
		}
		if r.Kind != catalog.SystemViewRel || r.Step < 0 || int(r.Step) >= len(q.Steps)-1 || len(r.Output) == 0 {
			return result, invalid
		}
		if _, exists := result.Producers[r.Step]; exists {
			return result, invalid
		}
		if _, exists := consumers[r.Consumer]; exists {
			return result, invalid
		}
		sinkID := q.Steps[r.Step]
		if _, exists := sinks[sinkID]; exists {
			return result, invalid
		}
		sink, scan := node(sinkID), node(r.Consumer)
		if sink.GetNodeType() != pb.Node_SINK || sink.GetExtraOptions() != PublishedViewStreamOption || sink.RecursiveSink || sink.RecursiveCte || len(sink.Children) != 1 || len(sink.SourceStep) != 0 ||
			scan.GetNodeType() != pb.Node_SINK_SCAN || scan.GetExtraOptions() != PublishedViewStreamOption || len(scan.Children) != 0 || len(scan.SourceStep) != 1 || scan.SourceStep[0] != r.Step {
			return result, invalid
		}
		out := node(sink.Children[0])
		if out.GetNodeType() != pb.Node_PROJECT || len(out.ProjectList) != len(r.Output) || len(sink.ProjectList) != len(r.Output) {
			return result, invalid
		}
		for j, typ := range r.Output {
			col := sink.ProjectList[j].GetCol()
			if col == nil || col.ColPos != int32(j) || !publishedViewSlotTypeMatches(typ, out.ProjectList[j].Typ) || !publishedViewSlotTypeMatches(typ, sink.ProjectList[j].Typ) {
				return result, invalid
			}
		}
		for _, e := range scan.ProjectList {
			col := e.GetCol()
			if col == nil || col.RelPos != 0 || col.ColPos < 0 || int(col.ColPos) >= len(r.Output) || !publishedViewSlotTypeMatches(e.Typ, r.Output[col.ColPos]) {
				return result, invalid
			}
		}
		consumers[r.Consumer], sinks[sinkID], result.Producers[r.Step] = int32(i), r.Step, sinkID
	}
	for id, n := range q.Nodes {
		if n.GetExtraOptions() == PublishedViewStreamOption {
			_, sink := sinks[int32(id)]
			_, scan := consumers[int32(id)]
			if !sink && !scan {
				return result, invalid
			}
		}
	}

	owners := make(map[int32]int32)
	active := make(map[int32]bool)
	type messageDomain struct {
		step, kind      int32
		sends, receives bool
	}
	// MessageBoard subscribers match the numeric tag, not the message kind.
	domains := make(map[int32]messageDomain)
	invalidDomain := false
	var walk func(int32, int32, bool) error
	walk = func(id, step int32, executable bool) error {
		n := node(id)
		if n == nil || active[id] {
			return invalid
		}
		// Keep checking logical ownership in a pruned branch, but don't count
		// its operators as runtime message endpoints or start its producers.
		executable = executable && (n == countOwner || !HasLiteralZeroLimit(n))
		sinkID, protected := result.Producers[step]
		if prev, ok := owners[id]; ok {
			if _, isConsumer := consumers[id]; isConsumer {
				return invalid
			}
			if _, prevProtected := result.Producers[prev]; (protected || prevProtected) && prev != step {
				return invalid
			}
			// Revisit ordinary shared subtrees: a second path to a protected
			// consumer would cause the compiler to start its producer twice.
			if protected {
				return invalid
			}
		}
		owners[id], active[id] = step, true
		defer delete(active, id)
		if producer, ok := sinks[id]; ok && (producer != step || q.Steps[step] != id) {
			return invalid
		}
		if i, ok := leaves[id]; ok {
			r := reqs[i]
			if !protected || reqs[r.Parent].Step != step || !r.MatchesScan(n) {
				return invalid
			}
			if executable {
				result.LiveScans = append(result.LiveScans, id)
			}
		} else if protected {
			switch n.NodeType {
			case pb.Node_VALUE_SCAN, pb.Node_PROJECT, pb.Node_FILTER, pb.Node_JOIN, pb.Node_AGG, pb.Node_DISTINCT, pb.Node_SORT, pb.Node_SINK, pb.Node_SINK_SCAN, pb.Node_UNION, pb.Node_UNION_ALL:
			default:
				return invalid
			}
		}
		if i, ok := consumers[id]; ok {
			r := reqs[i]
			if r.Step >= step || (r.Parent < 0 && protected) || (r.Parent >= 0 && reqs[r.Parent].Step != step) {
				return invalid
			}
			if executable {
				result.LiveConsumers[id] = r.Step
			}
			if err := walk(result.Producers[r.Step], r.Step, executable); err != nil {
				return err
			}
		} else {
			for _, src := range n.SourceStep {
				if src < 0 || int(src) >= len(q.Steps) {
					return invalid
				}
				if _, ok := result.Producers[src]; ok || protected {
					return invalid
				}
			}
		}
		record := func(tag, kind int32, send bool) {
			d, found := domains[tag]
			if !found {
				d.step, d.kind = step, kind
			} else if d.step != step || d.kind != kind {
				if _, prevProtected := result.Producers[d.step]; prevProtected || protected {
					invalidDomain = true
				}
				return
			}
			d.sends = d.sends || send
			d.receives = d.receives || !send
			domains[tag] = d
		}
		if executable {
			for _, msg := range n.SendMsgList {
				record(msg.MsgTag, msg.MsgType, true)
			}
			for _, msg := range n.RecvMsgList {
				record(msg.MsgTag, msg.MsgType, false)
			}
			for _, rf := range n.RuntimeFilterBuildList {
				record(rf.Tag, int32(message.MsgRuntimeFilter), true)
			}
			for _, rf := range n.RuntimeFilterProbeList {
				record(rf.Tag, int32(message.MsgRuntimeFilter), false)
			}
		}
		if protected && id != sinkID && n.NodeType == pb.Node_SINK {
			return invalid
		}
		for _, child := range n.Children {
			if err := walk(child, step, executable); err != nil {
				return err
			}
		}
		return nil
	}
	for i, root := range q.Steps {
		if _, protected := result.Producers[int32(i)]; !protected {
			if err := walk(root, int32(i), true); err != nil {
				return result, err
			}
		}
	}
	if invalidDomain {
		return result, invalid
	}
	for _, d := range domains {
		// A live receiver cannot depend on a sender pruned from its step.
		if _, protected := result.Producers[d.step]; protected && d.receives && !d.sends {
			return result, invalid
		}
	}
	return result, nil
}
