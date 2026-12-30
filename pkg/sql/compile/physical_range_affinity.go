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

// All equality inputs have been checked and oriented on the private node.
// String keys can keep their original partition function; only integer
// domains can prove locality or supply a replacement range key.
func joinRangeKeys(q *plan.Query, join, left, right *plan.Node, probe, build []*Scope, workers engine.Nodes) []joinRangeKey {
	keys := make([]joinRangeKey, 0, len(join.OnList))
	for i, cond := range join.OnList {
		args := cond.GetF().Args
		a, b := args[0], args[1]
		if a.Typ.Id != b.Typ.Id {
			continue
		}
		if !types.T(a.Typ.Id).IsInteger() {
			if int32(i) == join.Stats.HashmapStats.ShuffleColIdx && isStringShuffleKeyType(a.Typ.Id) {
				keys = append(keys, joinRangeKey{Condition: i, Type: a.Typ.Id})
			}
			continue
		}
		keys = append(keys, joinRangeKey{
			Condition: i, Type: a.Typ.Id, NDV: physical.Known(cond.Ndv),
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
	if !scanOwnersMatch(scan, scopes, workers) {
		return result
	}
	h := scan.Stats.HashmapStats
	result = scanRangeAffinity{Known: true, ScanNode: scan.NodeId, Type: typ, Min: h.ShuffleColMin, Max: h.ShuffleColMax, Nulls: h.Nullcnt}
	for _, w := range workers {
		result.Owners = append(result.Owners, w.Id)
	}
	result.SignedCuts, result.UnsignedCuts = routing.RangeBoundaries(types.T(typ), scan.Stats, len(workers))
	return result
}

// Hashing an object identifier assigns the object independently of the
// join key. An unknown source (including a merged stream) is not a hash.
func objectHashInput(scopes []*Scope, workers engine.Nodes) bool {
	if len(scopes) == 0 || scopes[0] == nil || scopes[0].DataSource == nil {
		return false
	}
	scan := scopes[0].DataSource.node
	h := scan.GetStats().GetHashmapStats()
	return scan != nil && scan.NodeType == plan.Node_TABLE_SCAN && h != nil && h.Shuffle &&
		h.ShuffleType == plan.ShuffleType_Hash && scanOwnersMatch(scan, scopes, workers)
}

// Verify the scan's actual owner mapping, not just a set of addresses.
func scanOwnersMatch(scan *plan.Node, scopes []*Scope, workers engine.Nodes) bool {
	if len(scopes) != len(workers) {
		return false
	}
	seen := make([]bool, len(workers))
	for _, s := range scopes {
		if s == nil || s.IsEnd || s.DataSource == nil || s.DataSource.node != scan || s.NodeInfo.CNCNT != int32(len(workers)) {
			return false
		}
		idx := s.NodeInfo.CNIDX
		if idx < 0 || int(idx) >= len(workers) || seen[idx] || !sameExecutionNode(workers[idx], s.NodeInfo) || workers[idx].Id == "" {
			return false
		}
		seen[idx] = true
	}
	return true
}
