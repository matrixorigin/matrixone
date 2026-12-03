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
	"slices"
	"strings"

	"github.com/cespare/xxhash/v2"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

type indexPointAccess struct {
	index   int
	filters []int32
}

type indexPointInterval struct {
	lower, upper float64
}

func pointSampleInterval(matches, missing, candidates int) indexPointInterval {
	// Bound every completion of the original sample. Eviction or admission
	// can correlate with the data, so a cache hit is not a sampling decision.
	lower := float64(matches) / engine.PointSampleRows
	upper := float64(matches+missing) / engine.PointSampleRows
	width := math.Sqrt(math.Log(2*float64(candidates)/0.01) / (2 * engine.PointSampleRows))
	return indexPointInterval{max(0, lower-width), min(1, upper+width)}
}

// AnalyzeIndexPrefix describes one distinct user-key prefix collected by a full ANALYZE.
type AnalyzeIndexPrefix struct {
	Columns []*plan.ColDef
	Key     string
}

func AnalyzeIndexPrefixes(table *plan.TableDef) []AnalyzeIndexPrefix {
	if len(table.Indexes) < 2 || len(table.Indexes) > engine.MaxPointSampleCandidates || table.IsTemporary || table.IsDynamic ||
		table.Partition != nil || catalog.IsSystemTable(table.TblId) {
		return nil
	}
	// Limit total column encodings per input row, including overlapping key
	// lengths. Skip optional statistics as a group if their cost is too high.
	const maxKeyComponents = 2 * engine.MaxPointSampleColumns
	components := 0
	seen := make(map[string]bool)
	var result []AnalyzeIndexPrefix
	var firstShape []string
	distinctShapes := false
	for _, idx := range table.Indexes {
		if !idx.TableExist || !catalog.IsRegularIndexAlgo(idx.IndexAlgo) || !comparablePointIndex(idx) {
			continue
		}
		lengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idx.IndexAlgoParams)
		if err != nil {
			continue
		}
		var cols []*plan.ColDef
		var names []string
		for _, part := range idx.Parts[:len(idx.Parts)-1] {
			name := catalog.ResolveAlias(part)
			pos, ok := table.Name2ColIndex[name]
			if !ok || pos < 0 || int(pos) >= len(table.Cols) || lengths[name] != 0 {
				break
			}
			col := table.Cols[pos]
			if col.Hidden || !pointFrequencyType(col.Typ) {
				break
			}
			cols = append(cols, col)
			names = append(names, name)
			key := strings.Join(names, "\x00")
			if seen[key] {
				continue
			}
			components += len(cols)
			if components > maxKeyComponents {
				return nil
			}
			seen[key] = true
			result = append(result, AnalyzeIndexPrefix{Columns: cols, Key: key})
		}
		if len(names) > 0 && !distinctShapes {
			if firstShape == nil {
				firstShape = names
			} else {
				distinctShapes = !slices.Equal(firstShape, names)
			}
		}
	}
	if !distinctShapes {
		return nil
	}
	return result
}

func pointFrequencyType(typ plan.Type) bool {
	return compositePointType(typ) && types.T(typ.Id).IsFixedLen()
}

func comparablePointIndex(idx *IndexDef) bool {
	return !idx.Unique && !isSpatialIndexDef(idx) && len(idx.IncludedColumns) == 0 && len(idx.Parts) >= 2 && len(idx.Parts) <= engine.MaxPointSampleColumns+1
}

// Observe compatible ordinary point candidates after native admission. Every
// residual must stay on the base scan, where it preserves the same predicate
// and ordering evaluation for every candidate.
func (builder *QueryBuilder) preferredPointIndex(node *plan.Node, indexes []*IndexDef, group []indexPointAccess) (winner int, sampled bool) {
	if len(group) < 2 || len(group) > engine.MaxPointSampleCandidates || node == nil || node.TableDef == nil || node.TableDef.Pkey == nil || node.Stats == nil || len(node.FilterList) == 0 ||
		len(node.FilterList) > engine.MaxPointSampleColumns || len(node.BindingTags) != 1 ||
		node.ObjRef == nil || node.ObjRef.Obj <= 0 || uint64(node.ObjRef.Obj) != node.TableDef.TblId ||
		node.ObjRef.PubInfo != nil || node.ObjRef.SubscriptionName != "" ||
		node.ScanSnapshot.GetTS() != nil || node.ObjRef.Snapshot.GetTS() != nil ||
		builder.isPrepareStatement || builder.qry == nil || builder.qry.StmtType != plan.Query_SELECT ||
		len(builder.qry.Params) != 0 || GetForceScanOnMultiCN() ||
		len(node.OrderBy) != 0 || node.IndexReaderParam != nil || node.TableDef.IsTemporary || node.TableDef.IsDynamic || node.TableDef.Partition != nil ||
		catalog.IsSystemTable(node.TableDef.TblId) ||
		node.Stats.TableCnt <= objectio.BlockMaxRows ||
		math.Trunc(node.Stats.TableCnt) != node.Stats.TableCnt {
		return -1, false
	}
	var columnPositions [engine.MaxPointSampleColumns]int32
	var columnNames [engine.MaxPointSampleColumns]string
	for i, expr := range node.FilterList {
		fn := expr.GetF()
		if fn == nil || fn.Func == nil || fn.Func.ObjName != "=" || len(fn.Args) != 2 ||
			fn.Args[0] == nil || fn.Args[1] == nil || !pointFrequencyType(fn.Args[0].Typ) ||
			!sameIndexComparisonDomain(makeTypeByPlan2Expr(fn.Args[0]), makeTypeByPlan2Expr(fn.Args[1])) {
			return -1, false
		}
		col, lit := fn.Args[0].GetCol(), fn.Args[1].GetLit()
		if col == nil || col.RelPos != node.BindingTags[0] || lit == nil || lit.Isnull ||
			col.ColPos < 0 || int(col.ColPos) >= len(node.TableDef.Cols) ||
			slices.Contains(columnPositions[:i], col.ColPos) {
			return -1, false
		}
		coldef := node.TableDef.Cols[col.ColPos]
		if coldef == nil || coldef.Typ.Id != fn.Args[0].Typ.Id || coldef.Seqnum >= objectio.SEQNUM_UPPER {
			return -1, false
		}
		columnPositions[i] = col.ColPos
		columnNames[i] = coldef.Name
	}
	for _, candidate := range group {
		idx := indexes[candidate.index]
		if !comparablePointIndex(idx) ||
			len(candidate.filters) == 0 || len(candidate.filters) > len(node.FilterList) {
			return -1, false
		}
		for _, pos := range candidate.filters {
			if pos < 0 || int(pos) >= len(node.FilterList) {
				return -1, false
			}
		}
		for j := range node.FilterList {
			if slices.Contains(candidate.filters, int32(j)) {
				continue
			}
			name := columnNames[j]
			pk := node.TableDef.Pkey
			if name == pk.PkeyColName || slices.Contains(pk.Names, name) {
				return -1, false
			}
			// A residual on any stored index part can move below the
			// backfill. Leave those paths to the ordinary ranking.
			for _, part := range idx.Parts {
				if catalog.ResolveAlias(part) == name {
					return -1, false
				}
			}
		}
	}
	if builder.compCtx == nil {
		return -1, false
	}
	if reader, ok := builder.compCtx.(interface {
		IndexPrefixStats(table *plan.TableDef) engine.IndexPrefixFrequencies
	}); ok {
		if frequencies := reader.IndexPrefixStats(node.TableDef); len(frequencies) != 0 {
			if winner := builder.analyzedPointWinner(node, group, columnNames, frequencies); winner >= 0 {
				return winner, false
			}
		}
	}
	if node.Stats.TableCnt > 32*objectio.BlockMaxRows {
		return -1, false
	}
	provider, ok := builder.compCtx.(interface {
		SamplePointIndexMatches(db, table uint64, rows int, candidates [][]engine.IndexPointKey) (engine.IndexPointSample, bool)
	})
	if !ok {
		return -1, false
	}
	var keyGroups [engine.MaxPointSampleCandidates][engine.MaxPointSampleColumns]engine.IndexPointKey
	var candidates [engine.MaxPointSampleCandidates][]engine.IndexPointKey
	for i, candidate := range group {
		for j, pos := range candidate.filters {
			fn := node.FilterList[pos].GetF()
			value, ok := fn.Args[1].GetLit().Value.(*plan.Literal_I32Val)
			if !ok || types.T(fn.Args[0].Typ.Id) != types.T_int32 {
				return -1, false
			}
			keyGroups[i][j] = engine.IndexPointKey{Seqnum: uint16(node.TableDef.Cols[columnPositions[pos]].Seqnum), Value: value.I32Val}
		}
		candidates[i] = keyGroups[i][:len(candidate.filters)]
	}
	sample, ok := provider.SamplePointIndexMatches(node.TableDef.DbId, node.TableDef.TblId, int(node.Stats.TableCnt), candidates[:len(group)])
	if !ok || sample.Observed <= 0 || sample.Observed > engine.PointSampleRows {
		return -1, false
	}
	var result [engine.MaxPointSampleCandidates]indexPointInterval
	for i := range group {
		matches := sample.Matches[i]
		if matches < 0 || matches > sample.Observed {
			return -1, false
		}
		result[i] = pointSampleInterval(matches, engine.PointSampleRows-sample.Observed, len(group))
	}
	return separatedPointWinner(result[:len(group)]), true
}

// Rank only a complete set of measurements from the same ANALYZE. Encode
// literals with the same serial_full function used when collecting the keys.
func (builder *QueryBuilder) analyzedPointWinner(node *plan.Node, group []indexPointAccess, names [engine.MaxPointSampleColumns]string, stats engine.IndexPrefixFrequencies) int {
	var args [engine.MaxPointSampleColumns]*plan.Expr
	var cols [engine.MaxPointSampleColumns]string
	var intervals [engine.MaxPointSampleCandidates]indexPointInterval
	for i, access := range group {
		n := len(access.filters)
		for j, pos := range access.filters {
			cols[j] = names[pos]
			args[j] = node.FilterList[pos].GetF().Args[1]
		}
		dist := stats[strings.Join(cols[:n], "\x00")]
		if dist == nil || dist.Rows == 0 {
			return -1
		}
		var hash uint64
		if len(dist.Frequent) > 0 {
			key, err := bindFuncExprAndConstFold(builder.GetContext(), builder.compCtx.GetProcess(), "serial_full", args[:n])
			if err != nil || key.GetLit() == nil || key.GetLit().Isnull {
				return -1
			}
			packed, ok := key.GetLit().Value.(*plan.Literal_Sval)
			if !ok {
				return -1
			}
			hash = xxhash.Sum64String(packed.Sval)
		}
		lower, upper := dist.Bounds(hash)
		intervals[i] = indexPointInterval{float64(lower), float64(upper)}
	}
	return separatedPointWinner(intervals[:len(group)])
}

// Choose a strict separation from every other admitted candidate. Falling
// back on overlapping intervals preserves the native ranking and its ties.
func separatedPointWinner(intervals []indexPointInterval) int {
	best := 0
	for i := 1; i < len(intervals); i++ {
		if intervals[i].upper < intervals[best].upper {
			best = i
		}
	}
	for i, interval := range intervals {
		if i != best && intervals[best].upper >= interval.lower {
			return -1
		}
	}
	return best
}
