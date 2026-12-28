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

package compile

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/physical"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	routing "github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"
)

// A scan's routing layout is locality evidence, not a delivered-partition
// proof: an object's midpoint chooses an owner even if its rows cross a cut.
type scanRangeAffinity struct {
	Known        bool
	ScanNode     int32
	Type         int32
	Owners       []string
	Min, Max     int64
	SignedCuts   []int64
	UnsignedCuts []uint64
	Nulls        int64
}

type joinRangeKey struct {
	Condition int
	Type      int32
	NDV       physical.Quantity
	Probe     scanRangeAffinity
	Build     scanRangeAffinity
}

// Inspect both the chosen equality and alternatives. The finalized plan and
// actual child scopes avoid attributing the transient first-pass Hybrid flag
// to an input that was ultimately compiled as broadcast.
func joinRangeKeys(q *plan.Query, join, left, right *plan.Node, probe, build []*Scope, workers engine.Nodes) []joinRangeKey {
	if q == nil || join == nil || join.GetStats().GetHashmapStats() == nil || len(workers) < 2 {
		return nil
	}
	var keys []joinRangeKey
	for i, cond := range join.OnList {
		f := cond.GetF()
		if f == nil || f.Func == nil || !plan2.IsEqualFunc(f.Func.Obj) || len(f.Args) != 2 {
			continue
		}
		a, b := f.Args[0], f.Args[1]
		if a == nil || b == nil || a.GetCol() == nil || b.GetCol() == nil || a.Typ.Id != b.Typ.Id || !types.T(a.Typ.Id).IsInteger() {
			continue
		}
		if a.GetCol().RelPos == 1 && b.GetCol().RelPos == 0 {
			a, b = b, a
		}
		if a.GetCol().RelPos != 0 || b.GetCol().RelPos != 1 {
			continue
		}
		ndv := physical.Quantity{}
		if finiteEstimate(cond.Ndv) {
			ndv = physical.Known(cond.Ndv)
		}
		keys = append(keys, joinRangeKey{
			Condition: i, Type: a.Typ.Id, NDV: ndv,
			Probe: scanAffinity(q, left, a.GetCol().ColPos, a.Typ.Id, probe, workers),
			Build: scanAffinity(q, right, b.GetCol().ColPos, b.Typ.Id, build, workers),
		})
	}
	return keys
}

// Recover the scan whose first sort-key column is carried by an output slot.
// Only a bare probe column of an ordinary broadcast inner join is eligible;
// a build key, expression, limit, aggregation or another distribution is
// intentionally not traced. Bound the walk even for a malformed cyclic plan.
func rangeAffinityScan(q *plan.Query, node *plan.Node, slot, typ int32) *plan.Node {
	for depth := 0; depth < len(q.Nodes); depth++ {
		if node == nil || node.Limit != nil || node.Offset != nil || len(node.OrderBy) != 0 ||
			slot < 0 || int(slot) >= len(node.ProjectList) {
			return nil
		}
		e := node.ProjectList[slot]
		if e == nil || e.Typ.Id != typ || e.GetCol() == nil || e.GetCol().RelPos != 0 {
			return nil
		}
		slot = e.GetCol().ColPos
		h := node.GetStats().GetHashmapStats()
		switch node.NodeType {
		case plan.Node_TABLE_SCAN:
			if h == nil || !h.Shuffle || h.ShuffleType != plan.ShuffleType_Range || h.ShuffleColIdx != typ ||
				node.TableDef == nil || node.TableDef.Pkey == nil || len(node.AggList) != 0 ||
				slot < 0 || int(slot) >= len(node.TableDef.Cols) || node.TableDef.Cols[slot] == nil ||
				node.TableDef.Cols[slot].Typ.Id != typ || util.GetSortOrder(node.TableDef, slot) != 0 {
				return nil
			}
			return node
		case plan.Node_JOIN:
			if node.JoinType != plan.Node_INNER || node.IsRightJoin || len(node.Children) != 2 || h == nil || h.Shuffle {
				return nil
			}
		case plan.Node_PROJECT, plan.Node_FILTER:
			if len(node.Children) != 1 {
				return nil
			}
		default:
			return nil
		}
		child := node.Children[0]
		if child < 0 || int(child) >= len(q.Nodes) {
			return nil
		}
		node = q.Nodes[child]
	}
	return nil
}

func scanAffinity(q *plan.Query, node *plan.Node, slot, typ int32, scopes []*Scope, workers engine.Nodes) scanRangeAffinity {
	var result scanRangeAffinity
	if q == nil || len(workers) < 2 || len(scopes) != len(workers) {
		return result
	}
	scan := rangeAffinityScan(q, node, slot, typ)
	if scan == nil {
		return result
	}
	// The actual output scopes must retain the same range scan and owner
	// mapping. Do not infer it from logical placement or a set of addresses.
	// In particular an intervening gather produces a different DataSource.
	seen := make([]bool, len(workers))
	for _, s := range scopes {
		if s == nil || s.IsEnd || s.DataSource == nil || s.DataSource.node != scan || s.NodeInfo.CNCNT != int32(len(workers)) {
			return result
		}
		idx := s.NodeInfo.CNIDX
		if idx < 0 || int(idx) >= len(workers) || seen[idx] || !sameExecutionNode(workers[idx], s.NodeInfo) || workers[idx].Id == "" {
			return result
		}
		seen[idx] = true
	}
	h := scan.Stats.HashmapStats
	result = scanRangeAffinity{Known: true, ScanNode: scan.NodeId, Type: typ, Min: h.ShuffleColMin, Max: h.ShuffleColMax, Nulls: h.Nullcnt}
	for _, w := range workers {
		result.Owners = append(result.Owners, w.Id)
	}
	result.SignedCuts, result.UnsignedCuts = routing.RangeBoundaries(types.T(typ), scan.Stats, len(workers))
	return result
}
