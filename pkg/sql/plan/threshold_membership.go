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
	"math"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

const thresholdMembershipOption = "observed_threshold_membership:1"

// Keep the immutable declared PK types; unused PK columns disappear during physical column pruning.
func thresholdMembershipCatalog(q *pb.Query) map[int32]*pb.TableDef {
	if q == nil || q.StmtType != pb.Query_SELECT || q.Correlation != nil {
		return nil
	}
	possible := false
	for _, n := range q.Nodes {
		if n != nil && n.NodeType == pb.Node_AGG && len(n.GroupBy) == 2 && len(n.AggList) == 1 && len(n.FilterList) == 1 && n.Stats.GetHashmapStats().GetShuffle() {
			possible = true
			break
		}
	}
	if !possible {
		return nil
	}
	m := make(map[int32]*pb.TableDef)
	for id, n := range q.Nodes {
		if n != nil && n.NodeType == pb.Node_TABLE_SCAN && n.TableDef != nil {
			m[int32(id)] = n.TableDef
		}
	}
	return m
}

func thresholdRawGroup(n *pb.Node) (k int64, x int) {
	if n == nil || n.NodeType != pb.Node_AGG || len(n.Children) != 1 || len(n.GroupBy) != 2 || len(n.AggList) != 1 || len(n.FilterList) != 1 || len(n.ProjectList) != 1 ||
		len(n.GroupByHashKey) != 0 || (len(n.GroupingFlag) != 0 && len(n.GroupingFlag) != len(n.GroupBy)) || hasInactiveGroupingColumn(n.GroupingFlag) || len(n.BlockFilterList) != 0 || len(n.WinSpecList) != 0 || n.OrderBy != nil || n.Limit != nil || n.Offset != nil || n.RollupFilter || len(n.PhysicalEqualityKeyList) != 0 || n.FilterIsBarrier || !n.Stats.GetHashmapStats().GetShuffle() {
		return 0, 0
	}
	a := n.AggList[0].GetF()
	if a == nil || a.Func == nil || len(a.Args) != 1 || a.Args[0].GetLit() == nil || a.Args[0].GetLit().Src != nil || a.Args[0].GetLit().Isnull || len(a.AggConfig) != 0 || a.AggConfigType != 0 || (uint64(a.Func.Obj)&function.Distinct) != 0 {
		return 0, 0
	}
	id, o := function.DecodeOverloadID(a.Func.Obj)
	if id != function.STARCOUNT || o != 0 {
		return 0, 0
	}
	out := n.ProjectList[0].GetCol()
	if out == nil || out.RelPos != -1 || out.ColPos < 0 || int(out.ColPos) >= len(n.GroupBy) || out.ColPos != n.Stats.HashmapStats.ShuffleColIdx {
		return 0, 0
	}
	for i, e := range n.GroupBy {
		c := e.GetCol()
		if c == nil || c.RelPos != 0 || c.ColPos < 0 {
			return 0, 0
		}
		t := types.T(e.Typ.Id)
		if !t.IsInteger() && (i == int(out.ColPos) || t != types.T_date) {
			return 0, 0
		}
	}
	f := n.FilterList[0].GetF()
	if f == nil || f.Func == nil || len(f.Args) != 2 {
		return 0, 0
	}
	c, l := f.Args[0].GetCol(), f.Args[1].GetLit()
	if c == nil || c.RelPos != -2 || c.ColPos != int32(len(n.GroupBy)) || l == nil || l.Isnull || l.Src != nil {
		return 0, 0
	}
	v, ok := l.Value.(*pb.Literal_I64Val)
	if !ok {
		return 0, 0
	}
	k = v.I64Val
	op, _ := function.DecodeOverloadID(f.Func.Obj)
	switch op {
	case function.GREAT_THAN:
		if k == math.MaxInt64 {
			return 0, 0
		}
		k++
	case function.GREAT_EQUAL:
	default:
		return 0, 0
	}
	if k <= 0 {
		return 0, 0
	}
	return k, int(out.ColPos)
}

// The marker is emitted only after proving both the declared row bound and the live consumer.
func RawGroupMembershipThreshold(n *pb.Node) (int64, int) {
	if n == nil || n.ExtraOptions != thresholdMembershipOption {
		return 0, 0
	}
	return thresholdRawGroup(n)
}

func thresholdJoinEquality(n *pb.Node) ([2]int32, bool) {
	var keys [2]int32
	if n == nil || n.NodeType != pb.Node_JOIN || len(n.Children) != 2 || n.IsRightJoin || len(n.OnList) != 1 || len(n.FilterList) != 0 || len(n.BlockFilterList) != 0 ||
		n.Limit != nil || n.Offset != nil || len(n.OrderBy) != 0 || n.FilterIsBarrier || n.DedupJoinCtx != nil || len(n.WinSpecList) != 0 || len(n.AggList) != 0 ||
		len(n.GroupBy) != 0 || len(n.LockTargets) != 0 || n.ExtraOptions != "" || len(n.PhysicalEqualityKeyList) != 0 {
		return keys, false
	}
	a := n.OnList[0].GetF()
	if a == nil || a.Func == nil || !IsEqualFunc(a.Func.Obj) || len(a.Args) != 2 || !types.T(a.Args[0].Typ.Id).IsInteger() || a.Args[0].Typ.Id != a.Args[1].Typ.Id {
		return keys, false
	}
	l, r := a.Args[0].GetCol(), a.Args[1].GetCol()
	if l == nil || r == nil || l.RelPos == r.RelPos || l.RelPos < 0 || r.RelPos < 0 || l.RelPos > 1 || r.RelPos > 1 || l.ColPos < 0 || r.ColPos < 0 {
		return keys, false
	}
	keys[l.RelPos], keys[r.RelPos] = l.ColPos, r.ColPos
	return keys, true
}

func thresholdScanColumn(n *pb.Node, col int32) (string, bool) {
	if n == nil || n.NodeType != pb.Node_TABLE_SCAN || n.TableDef == nil || n.ObjRef == nil || n.IndexReaderParam != nil || n.IndexSearchScan != nil ||
		n.IndexScanInfo.IsIndexScan || n.ClusterTable != nil || n.ParentObjRef != nil || n.ExternScan != nil || n.SampleFunc != nil ||
		(n.TableDef.TableType != "" && n.TableDef.TableType != catalog.SystemOrdinaryRel) || n.ObjRef.SchemaName == catalog.MO_CATALOG ||
		col < 0 || int(col) >= len(n.ProjectList) || n.Limit != nil || n.Offset != nil || len(n.OrderBy) != 0 {
		return "", false
	}
	c := n.ProjectList[col].GetCol()
	if c == nil || c.RelPos != 0 || c.ColPos < 0 || int(c.ColPos) >= len(n.TableDef.Cols) || n.TableDef.Cols[c.ColPos] == nil {
		return "", false
	}
	return n.TableDef.Cols[c.ColPos].Name, true
}

func thresholdLookup(n *pb.Node, col int32, full *pb.TableDef) bool {
	name, ok := thresholdScanColumn(n, col)
	if !ok || full == nil {
		return false
	}
	pk, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(full)
	return ok && len(pk) == 1 && full.Cols[pk[0]].Name == name
}

// For fixed x a base PK made entirely of non-null integers has at most 2^bits
// distinct remainders. Each raw INNER lookup must match at most one row.
func thresholdPerKeyBound(q *pb.Query, id, col int32, full map[int32]*pb.TableDef) bool {
	for {
		n := q.Nodes[id]
		if n.NodeType == pb.Node_TABLE_SCAN {
			name, ok := thresholdScanColumn(n, col)
			d := full[id]
			if !ok || d == nil {
				return false
			}
			pk, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(d)
			if !ok {
				return false
			}
			found := false
			bits := 0
			for _, i := range pk {
				p := d.Cols[i]
				t := types.T(p.Typ.Id)
				if !p.Typ.NotNullable || !t.IsInteger() {
					return false
				}
				if p.Name == name {
					found = true
					continue
				}
				bits += 8 * t.TypeLen()
			}
			return found && bits < 63
		}
		ks, ok := thresholdJoinEquality(n)
		if !ok || n.JoinType != pb.Node_INNER || col < 0 || int(col) >= len(n.ProjectList) {
			return false
		}
		p := n.ProjectList[col].GetCol()
		if p == nil || p.RelPos < 0 || p.RelPos > 1 {
			return false
		}
		other := 1 - p.RelPos
		d := n.Children[other]
		if !thresholdLookup(q.Nodes[d], ks[other], full[d]) {
			return false
		}
		col, id = p.ColPos, n.Children[p.RelPos]
	}
}

func markThresholdMembershipGroups(q *pb.Query, full map[int32]*pb.TableDef) {
	if len(full) == 0 {
		return
	}
	owner := make(map[int32]int32)
	seen := make(map[int32]bool)
	var walk func(int32)
	walk = func(id int32) {
		if seen[id] {
			return
		}
		seen[id] = true
		for _, child := range q.Nodes[id].Children {
			if _, ok := owner[child]; ok {
				owner[child] = -1
			} else {
				owner[child] = id
			}
			walk(child)
		}
	}
	for _, r := range q.Steps {
		owner[r] = -1
		walk(r)
	}
	for id := range seen {
		n := q.Nodes[id]
		k, x := thresholdRawGroup(n)
		if k == 0 || n.ExtraOptions != "" {
			continue
		}
		parent, ok := owner[id]
		if !ok || parent < 0 {
			continue
		}
		p := q.Nodes[parent]
		ks, ok := thresholdJoinEquality(p)
		if !ok {
			continue
		}
		match := id
		if p.JoinType == pb.Node_INNER {
			side := int32(0)
			if p.Children[1] == id {
				side = 1
			}
			other := 1 - side
			d := p.Children[other]
			dim := q.Nodes[d]
			if ks[side] != 0 || len(p.ProjectList) != 1 || !thresholdLookup(dim, ks[other], full[d]) ||
				len(dim.FilterList) != 0 || len(dim.BlockFilterList) != 0 {
				continue
			}
			c := p.ProjectList[0].GetCol()
			if c == nil || c.RelPos < 0 || c.RelPos > 1 || c.ColPos != ks[c.RelPos] {
				continue
			}
			match = parent
			parent, ok = owner[match]
			if !ok || parent < 0 {
				continue
			}
			p = q.Nodes[parent]
			ks, ok = thresholdJoinEquality(p)
			if !ok {
				continue
			}
		}
		if p.JoinType != pb.Node_SEMI || p.Children[1] != match || ks[1] != 0 {
			continue
		}
		preserved := true
		for _, e := range p.ProjectList {
			if c := e.GetCol(); c == nil || c.RelPos != 0 {
				preserved = false
				break
			}
		}
		if preserved && thresholdPerKeyBound(q, n.Children[0], n.GroupBy[x].GetCol().ColPos, full) {
			n.ExtraOptions = thresholdMembershipOption
		}
	}
}
