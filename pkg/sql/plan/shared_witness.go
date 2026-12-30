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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// WitnessPlan is local to compilation. Slots are in the pruned scan schema,
// before projection. Neither cached plans nor remote scopes carry this choice.
type WitnessPlan struct {
	Scan, Semi, Anti        int32
	Key, Value, Left, Right int
}

func (w *WitnessPlan) Removes(id int32) bool {
	return w != nil && (id == w.Semi || id == w.Anti)
}

// SharedWitnessEnabled follows the optimizer_hints convention: 1 disables
// the rewrite. Resolve at execution compilation, even on a logical cache hit.
func SharedWitnessEnabled(hints string) bool {
	value := 0
	for _, part := range strings.Split(hints, ",") {
		if k, v, ok := splitOptimizerHint(part); ok && k == "sharedWitness" {
			value = v
		}
	}
	return value == 0
}

// ChooseWitness recognizes the two domains after column remapping and join
// reordering. Only the surviving side may include other joins. Require both
// correlations to resolve to the same scan occurrence, not just table ID.
func ChooseWitness(q *pb.Query) *WitnessPlan {
	if q == nil || q.StmtType != pb.Query_SELECT || len(q.Steps) != 1 || q.Correlation != nil || len(q.SelectLockReferences) > 0 || GetForceScanOnMultiCN() {
		return nil
	}
	w := &WitnessPlan{Semi: -1, Anti: -1}
	for i, n := range q.Nodes {
		if n == nil || n.NodeType != pb.Node_JOIN {
			continue
		}
		switch n.JoinType {
		case pb.Node_SEMI:
			if w.Semi >= 0 {
				return nil
			}
			w.Semi = int32(i)
		case pb.Node_ANTI:
			if w.Anti >= 0 {
				return nil
			}
			w.Anti = int32(i)
		case pb.Node_INNER:
		default:
			return nil
		}
	}
	if w.Semi < 0 || w.Anti < 0 {
		return nil
	}
	tree := newRuntimeFilterTree(q, q.Steps[0], func(n *pb.Node) bool {
		if n.ScanSnapshot != nil || n.NullAwareList || n.NullAwareOuter || len(n.PhysicalEqualityKeyList) > 0 {
			return false
		}
		// A removed join may have supplied the partitioning. Preserve
		// the ordinary plan whenever a surviving operator relies on it.
		if (n.NodeType == pb.Node_AGG || n.NodeType == pb.Node_JOIN && n.JoinType == pb.Node_INNER) && n.Stats.GetHashmapStats().GetShuffleMethod() == pb.ShuffleMethod_Reuse {
			return false
		}
		if n.NodeType == pb.Node_JOIN {
			if len(n.FilterList) != 0 || !LocalDomainPredicatesAreTotal(n.OnList) {
				return false
			}
			if n.JoinType == pb.Node_INNER {
				for _, e := range n.OnList {
					if !witnessComparison(e, function.EQUAL) {
						return false
					}
				}
			} else {
				if !n.MarkExistenceOnly {
					return false
				}
				// The shuffle's private readiness signal disappears with its owner.
				for _, list := range [][]*pb.RuntimeFilterSpec{n.RuntimeFilterBuildList, n.RuntimeFilterProbeList} {
					for _, spec := range list {
						if spec == nil || spec.Expr != nil || spec.BuildExpr != nil || !n.Stats.GetHashmapStats().GetShuffle() {
							return false
						}
					}
				}
				return len(n.Children) == 2 && deepRuntimeFilterPlainNode(n)
			}
		}
		if n.NodeType == pb.Node_FILTER && !LocalDomainPredicatesAreTotal(n.FilterList) {
			return false
		}
		return deepRuntimeFilterOrdinaryNode(n)
	})
	if tree == nil || len(tree.order) != len(q.Nodes) {
		return nil
	}
	// An empty build may skip the opposite input entirely. Check every
	// branch below the first join, including pushed-down scan filters.
	// In preorder the nodes before that join are all unary ancestors.
	inJoin := false
	for _, id := range tree.order {
		n := q.Nodes[id]
		if n.NodeId != id {
			return nil
		}
		inJoin = inJoin || n.NodeType == pb.Node_JOIN
		if inJoin && !witnessJoinInput(n) {
			return nil
		}
	}
	proof := localDomainProof{query: q}
	a, ok := witnessPair(&proof, q.Nodes[w.Semi])
	if !ok {
		return nil
	}
	b, ok := witnessPair(&proof, q.Nodes[w.Anti])
	if !ok || a.k != b.k || a.v != b.v || len(a.probe.FilterList)+len(a.probe.BlockFilterList) != 0 {
		return nil
	}
	w.Scan, w.Key, w.Value = a.k.scan, int(a.k.col), int(a.v.col)
	scan := q.Nodes[w.Scan]
	x, y, ok := witnessPredicate(scan)
	if !ok {
		return nil
	}
	u, v, ok := witnessPredicate(b.probe)
	if !ok || !sameWitnessColumn(scan, x, b.probe, u) || !sameWitnessColumn(scan, y, b.probe, v) {
		return nil
	}
	w.Left, w.Right = x, y
	for _, spec := range scan.RuntimeFilterProbeList {
		col := spec.GetExpr().GetCol()
		if !spec.GetNotOnPk() || spec.UseMembershipFilter || col == nil || (int(col.ColPos) != w.Key && int(col.ColPos) != w.Value) {
			return nil
		}
	}
	if !witnessCheaper(scan.Stats, a.probe.Stats, b.probe.Stats) {
		return nil
	}
	return w
}

func witnessJoinInput(n *pb.Node) bool {
	switch n.NodeType {
	case pb.Node_TABLE_SCAN, pb.Node_JOIN, pb.Node_FILTER, pb.Node_PROJECT:
	default:
		return false
	}
	if n.Limit != nil || n.Offset != nil || len(n.OrderBy) != 0 || len(n.AggList) != 0 ||
		!LocalDomainPredicatesAreTotal(n.FilterList) || !LocalDomainPredicatesAreTotal(n.BlockFilterList) {
		return false
	}
	for _, e := range n.ProjectList {
		if e.GetCol() == nil {
			return false
		}
	}
	return true
}

type witnessMatch struct {
	k, v  localDomainColumn
	probe *pb.Node
}

func witnessComparison(e *pb.Expr, op int32) bool {
	f := e.GetF()
	if f == nil || f.Func == nil || len(f.Args) != 2 || f.Args[0].GetCol() == nil || f.Args[1].GetCol() == nil || f.Args[0].Typ.Id != f.Args[1].Typ.Id {
		return false
	}
	id, _ := function.DecodeOverloadID(f.Func.Obj)
	return id == op
}

func witnessPair(p *localDomainProof, n *pb.Node) (witnessMatch, bool) {
	var m witnessMatch
	side := int32(0)
	if n.IsRightJoin {
		side = 1
	}
	outer, inner := n.Children[side], n.Children[1-side]
	probe := p.query.Nodes[inner]
	// SELECT 1 can leave a forwarding projection above the scan. Trace
	// both ON slots through it, but never elide computed expressions.
	for probe.NodeType == pb.Node_PROJECT {
		if len(probe.FilterList)+len(probe.RuntimeFilterProbeList) != 0 {
			return m, false
		}
		probe = p.query.Nodes[probe.Children[0]]
	}
	if len(n.OnList) != 2 || !plainWitnessScan(probe) || len(probe.RuntimeFilterProbeList) > 0 {
		return m, false
	}
	for _, e := range n.ProjectList {
		if e.GetCol().RelPos != side {
			return m, false
		}
	}
	for _, e := range n.OnList {
		eq := witnessComparison(e, function.EQUAL)
		if !eq && !witnessComparison(e, function.NOT_EQUAL) {
			return m, false
		}
		f := e.GetF()
		l, r := f.Args[0].GetCol(), f.Args[1].GetCol()
		if l.RelPos != side {
			l, r = r, l
		}
		if l.RelPos != side || r.RelPos != 1-side {
			return m, false
		}
		col, ok := p.output(outer, l.ColPos, 0)
		if !ok {
			return m, false
		}
		other, ok := p.output(inner, r.ColPos, 0)
		if !ok || other.scan != probe.NodeId || col.typ != other.typ || !sameWitnessColumn(p.query.Nodes[col.scan], int(col.col), probe, int(other.col)) {
			return m, false
		}
		if eq {
			// A wide integer span can hide very few keys. With large
			// average groups the ordinary joins can probe just a few
			// candidates. Cost the shared pass only in the measured
			// regime of small groups (at most eight rows on average).
			if !(e.Ndv >= probe.Stats.GetTableCnt()/8) || math.IsInf(e.Ndv, 0) {
				return m, false
			}
			m.k = col
		} else {
			m.v = col
		}
	}
	if m.k.scan != m.v.scan || !localDomainInteger(m.k.typ) || !localDomainInteger(m.v.typ) {
		return m, false
	}
	s := p.query.Nodes[m.k.scan]
	if !plainWitnessScan(s) || s.TableDef.TblId != probe.TableDef.TblId || s.ObjRef.SchemaName != probe.ObjRef.SchemaName || s.TableDef.Version != probe.TableDef.Version ||
		len(s.TableDef.Pkey.GetNames()) < 2 || s.TableDef.Pkey.Names[0] != s.TableDef.Cols[m.k.col].Name {
		return m, false
	}
	for _, e := range s.ProjectList {
		c := e.GetCol()
		if c.RelPos != 0 || (c.ColPos != m.k.col && c.ColPos != m.v.col) {
			return m, false
		}
	}
	m.probe = probe
	return m, true
}

func plainWitnessScan(n *pb.Node) bool {
	d := n.TableDef
	return n.NodeType == pb.Node_TABLE_SCAN && d != nil && d.TableType == catalog.SystemOrdinaryRel && !d.IsTemporary && !d.IsDynamic && d.Partition == nil && d.TblId > 0 &&
		n.ObjRef != nil && n.ObjRef.PubInfo == nil && n.ClusterTable == nil && n.ParentObjRef == nil && !n.IndexScanInfo.IsIndexScan && len(n.AggList) == 0
}

func sameWitnessColumn(a *pb.Node, i int, b *pb.Node, j int) bool {
	x, y := a.TableDef.Cols[i], b.TableDef.Cols[j]
	return x.Name == y.Name && x.Typ.Id == y.Typ.Id && x.Seqnum == y.Seqnum
}

func witnessPredicate(s *pb.Node) (int, int, bool) {
	cols := s.TableDef.Cols
	if len(cols) != 4 || len(s.FilterList) != 1 || !witnessComparison(s.FilterList[0], function.GREAT_THAN) {
		return 0, 0, false
	}
	f := s.FilterList[0].GetF()
	a, b := f.Args[0].GetCol(), f.Args[1].GetCol()
	i, j := int(a.ColPos), int(b.ColPos)
	if i < 0 || j < 0 || i >= len(cols) || j >= len(cols) || i == j || a.RelPos != 0 || b.RelPos != 0 {
		return 0, 0, false
	}
	t := types.T(cols[i].Typ.Id)
	return i, j, cols[i].Typ.Id == cols[j].Typ.Id && (t == types.T_int32 || t == types.T_date)
}

// Costs are CPU ns per table row. Estimate work from the ranges left on
// each input, not the product of join selectivities. A candidate filter can
// save most of the first pass but must never prune the shared input.
func witnessCheaper(candidate, all, filtered *pb.Stats) bool {
	rows := all.GetTableCnt()
	if !(rows > 0) || math.IsInf(rows, 0) || all.GetBlockNum() < 64 || filtered.GetBlockNum() < 64 || candidate.GetTableCnt() != rows || filtered.GetTableCnt() != rows {
		return false
	}
	fraction := func(s *pb.Stats) float64 { return min(1, s.GetCost()/rows) }
	// Two narrow keys plus join probes, a four-column read plus probes,
	// and an already-filtered candidate pass. Charge the shared pass for
	// the full four columns, measured classification and edge handling.
	separate := 5.5*fraction(all) + 7.5*fraction(filtered) + 5*fraction(candidate)
	const shared = 6.1 + 4.86 + 0.5
	return separate > shared*1.05
}
