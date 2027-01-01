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
	"math/bits"
	"runtime"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
)

const (
	// localDomainBitmapMaxSpan is the widest key range worth a bitmap: 3 MiB,
	// one bit per value. It is tested with one load, which beats a bloom filter
	// only while the bitmap stays in the caches near a core (issue #35462).
	localDomainBitmapMaxSpan = 3 << 20 * 8
	// localDomainBitmapMinProbeRows is the smallest probe table worth a bitmap.
	localDomainBitmapMinProbeRows = 2_000_000
)

// localDomainBitmapFaster says that a bitmap is known to be tested faster than a
// bloom filter on this machine. That is measured on arm64 only. On amd64 the
// bloom filter's AVX2 loop takes 34 instructions per key and the bitmap's 19
// (GOAMD64=v3), too close to rely on without a measurement. It is a variable
// for tests.
var localDomainBitmapFaster = runtime.GOARCH == "arm64"

// OrderedDomainRange is a sizing hint for a validated join-build domain,
// never proof of membership. Scan range shuffle records the extrema of
// the leading sort column. A joined build can contain any subset of it.
func OrderedDomainRange(q *planpb.Query, d *planpb.LocalRuntimeFilterDomain) (lo, hi int64, unique bool) {
	if !localDomainBitmapFaster || d.KeyBitmap || d.KeyType != int32(types.T_int64) || len(d.Targets) != 1 {
		return
	}
	join := q.Nodes[d.SourceScanNodeId]
	if join.NodeType != planpb.Node_JOIN || join.JoinType != planpb.Node_INNER ||
		q.Nodes[join.Children[1]].NodeType != planpb.Node_JOIN {
		return
	}
	target := d.Targets[0]
	scan := q.Nodes[target.ScanNodeId]
	// A selective predicate can run first and send only its survivors
	// to TestSelected. PreferSelected accepts at most a third of a block.
	// Do not pay for a full bitmap on that estimate or an unknown one.
	scanStats := scan.GetStats()
	if len(scan.FilterList) != 0 && !(scanStats.GetOutcnt() > scanStats.GetCost()/3) {
		return
	}
	if len(scan.RuntimeFilterProbeList) != 0 || util.GetSortOrderByName(scan.TableDef, target.ColumnName) != 0 ||
		!readToEnd(q, d.SourceScanNodeId, planParents(q)) {
		return
	}
	for _, msg := range scan.RecvMsgList {
		if msg.MsgType == int32(message.MsgTopValue) {
			return
		}
	}
	id, col, ok := joinBuildKeyColumn(q, join)
	if !ok {
		return
	}
	build := q.Nodes[id]
	stats := build.GetStats().GetHashmapStats()
	if stats == nil || stats.ShuffleType != planpb.ShuffleType_Range ||
		stats.ShuffleColIdx != d.KeyType || util.GetSortOrderByName(build.TableDef, col) != 0 {
		return
	}
	lo, hi = stats.ShuffleColMin, stats.ShuffleColMax
	if lo < 0 || hi <= lo || hi >= 1<<53 {
		return 0, 0, false
	}
	// Extrema come from sampled objects. Round out to a grid of 16-32
	// intervals across the sample, so a missing edge object need not
	// invalidate the entire fill. Charge the rounded range. The writers
	// still have to prove every key fits, even with fresh statistics.
	shift := max(0, bits.Len64(uint64(hi-lo+1))-5)
	mask := int64(1)<<shift - 1
	pk := scan.TableDef.Pkey
	return lo &^ mask, hi | mask, pk != nil && len(pk.Names) == 1 && pk.Names[0] == target.ColumnName
}

// localRuntimeFilterDomainsWithStats plans the domains of q with the table
// statistics that stats returns, nil when a table has none.
func localRuntimeFilterDomainsWithStats(q *planpb.Query, stats func(tableID uint64) *pb.StatsInfo) []*planpb.LocalRuntimeFilterDomain {
	domains := LocalRuntimeFilterDomains(q, func(scan *planpb.Node, column string) float64 {
		s := stats(scan.TableDef.TblId)
		if s == nil {
			return -1
		}
		return s.NdvMap[column]
	})
	if !localDomainBitmapFaster {
		return domains
	}
	var parents []int32
	for _, d := range domains {
		if q.Nodes[d.SourceScanNodeId].NodeType != planpb.Node_JOIN {
			continue // a scan-sourced domain has no hash table to read keys from
		}
		if parents == nil {
			parents = planParents(q)
		}
		d.KeyBitmap = localDomainKeyBitmap(q, d, parents, stats)
	}
	return domains
}

// localDomainKeyBitmap reports whether the join-build domain d may replace its
// bloom filter by a bitmap of its keys while its probe scan runs. It decides on
// the shape of the plan and on facts about base tables, never on row estimates
// after a filter or join: the recorded range of the column the build keys come
// from, and the rows of the probe table. The bitmap's size and whether it is
// worth its fill are decided later, from the keys the build really has.
func localDomainKeyBitmap(q *planpb.Query, d *planpb.LocalRuntimeFilterDomain, parents []int32, stats func(tableID uint64) *pb.StatsInfo) bool {
	if len(d.Targets) != 1 {
		return false
	}
	scan := q.Nodes[d.Targets[0].ScanNodeId]
	if len(scan.RuntimeFilterProbeList) != 0 || !readToEnd(q, d.SourceScanNodeId, parents) {
		return false
	}
	for _, msg := range scan.RecvMsgList {
		if msg.MsgType == int32(message.MsgTopValue) {
			return false
		}
	}
	source, column, ok := joinBuildKeyColumn(q, q.Nodes[d.SourceScanNodeId])
	if !ok {
		return false
	}
	s := stats(q.Nodes[source].TableDef.TblId)
	if !StatsInfoUsableForCache(s) || s.DataTypeMap[column] != uint64(d.KeyType) {
		return false
	}
	lo, hasLo := s.MinValMap[column]
	hi, hasHi := s.MaxValMap[column]
	span, exact := exactIntegerStatsSpan(types.T(d.KeyType), lo, hi)
	// The bitmap sees keys zero-extended: a range across zero is not narrow.
	if !hasLo || !hasHi || !exact || lo < 0 || span > localDomainBitmapMaxSpan {
		return false
	}
	t := stats(scan.TableDef.TblId)
	return StatsInfoUsableForCache(t) && t.TableCnt >= max(localDomainBitmapMinProbeRows, span)
}

// planParents returns the parent of each node of the plan, -1 for a root. It
// starts from the roots: q.Nodes may still hold nodes that were taken out of
// the plan and name children that are in it.
func planParents(q *planpb.Query) []int32 {
	parents := make([]int32, len(q.Nodes))
	for i := range parents {
		parents[i] = -1
	}
	seen := make([]bool, len(q.Nodes))
	stack := append([]int32(nil), q.Steps...)
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if seen[id] {
			continue
		}
		seen[id] = true
		for _, child := range q.Nodes[id].Children {
			parents[child] = id
			stack = append(stack, child)
		}
	}
	return parents
}

// readToEnd reports whether the plan shows that all output of nodeID is read:
// a node that reads all of its input follows, and nothing before it can stop
// early. An unknown node may.
func readToEnd(q *planpb.Query, nodeID int32, parents []int32) bool {
	for range q.Nodes {
		if n := q.Nodes[nodeID]; n.Limit != nil || n.Offset != nil {
			return false
		}
		parentID := parents[nodeID]
		if parentID < 0 {
			return false
		}
		parent := q.Nodes[parentID]
		switch parent.NodeType {
		case planpb.Node_AGG, planpb.Node_WINDOW:
			return parent.Limit == nil && parent.Offset == nil
		case planpb.Node_SORT:
			return true // also with a LIMIT
		case planpb.Node_JOIN:
			if len(parent.Children) == 2 && parent.Children[1] == nodeID {
				return true // the build side
			}
		case planpb.Node_FILTER, planpb.Node_PROJECT:
		default:
			return false
		}
		nodeID = parentID
	}
	return false
}

// joinBuildKeyColumn returns the base table column that the build key of join
// comes from.
func joinBuildKeyColumn(q *planpb.Query, join *planpb.Node) (scanID int32, column string, ok bool) {
	for _, expr := range join.OnList {
		fn := expr.GetF()
		if fn == nil || fn.Func == nil || fn.Func.ObjName != "=" || len(fn.Args) != 2 {
			continue
		}
		// joinBuildLocalDomain admits one equality, between two columns.
		for _, arg := range fn.Args {
			if key := arg.GetCol(); key != nil && key.RelPos == 1 && len(join.Children) == 2 {
				return baseColumn(q, join.Children[1], key.ColPos)
			}
		}
	}
	return 0, "", false
}

// baseColumn follows the output column pos of a node down to its table scan,
// through nodes that only pass it on.
func baseColumn(q *planpb.Query, nodeID, pos int32) (scanID int32, column string, ok bool) {
	for range q.Nodes {
		if nodeID < 0 || int(nodeID) >= len(q.Nodes) {
			return 0, "", false
		}
		n := q.Nodes[nodeID]
		if pos < 0 || int(pos) >= len(n.ProjectList) {
			return 0, "", false
		}
		col := n.ProjectList[pos].GetCol()
		if col == nil {
			return 0, "", false
		}
		child := col.RelPos
		switch n.NodeType {
		case planpb.Node_TABLE_SCAN:
			if n.TableDef == nil || col.ColPos < 0 || int(col.ColPos) >= len(n.TableDef.Cols) {
				return 0, "", false
			}
			return nodeID, n.TableDef.Cols[col.ColPos].Name, true
		case planpb.Node_AGG:
			// An aggregate's output refers to its group keys as relation -1.
			if col.RelPos != -1 || col.ColPos < 0 || int(col.ColPos) >= len(n.GroupBy) {
				return 0, "", false
			}
			if col = n.GroupBy[col.ColPos].GetCol(); col == nil {
				return 0, "", false
			}
			child = 0
		case planpb.Node_JOIN, planpb.Node_PROJECT, planpb.Node_FILTER, planpb.Node_SORT:
		default:
			return 0, "", false
		}
		if child < 0 || int(child) >= len(n.Children) {
			return 0, "", false
		}
		nodeID, pos = n.Children[child], col.ColPos
	}
	return 0, "", false
}
