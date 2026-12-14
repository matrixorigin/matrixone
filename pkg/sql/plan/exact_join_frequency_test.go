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
	"context"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

func testJoinColumn(name string, seq uint32, counts map[uint64]uint64) *statsinfo.JoinColumnDistribution {
	c := &statsinfo.JoinColumnDistribution{Name: name, Seqnum: seq, TypeId: uint32(types.T_int32)}
	keys := make([]uint64, 0, len(counts))
	for key := range counts {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	for _, key := range keys {
		c.Values = append(c.Values, &statsinfo.JoinKeyFrequency{Key: key, Count: counts[key]})
	}
	return c
}

func testFactDistribution(swapped bool) *statsinfo.ExactJoinDistribution {
	a, b := make(map[uint64]uint64), make(map[uint64]uint64)
	pairs := make(map[[2]uint64]uint64)
	for id := 1; id <= 10000; id++ {
		ak, bk := uint64(1), uint64(1)
		if id > 9000 {
			ak, bk = uint64(2+id%10), uint64(2+id%50)
		}
		if swapped && id >= 8001 && id <= 9000 {
			bk = uint64(2 + id%50)
		}
		if swapped && id > 9000 {
			bk = 1
		}
		a[ak]++
		b[bk]++
		pairs[[2]uint64{ak, bk}]++
	}
	d := &statsinfo.ExactJoinDistribution{
		Version: 1, TableVersion: 1, PopulationRows: 10000,
		Columns: []*statsinfo.JoinColumnDistribution{
			testJoinColumn("a", 0, a), testJoinColumn("b", 1, b),
		},
	}
	p := &statsinfo.JoinPairDistribution{FirstColumn: 0, SecondColumn: 1}
	for key, count := range pairs {
		p.Values = append(p.Values, &statsinfo.JoinPairFrequency{
			First: key[0], Second: key[1], Count: count,
		})
	}
	d.Pairs = []*statsinfo.JoinPairDistribution{p}
	return d
}

func testJoinScan(tag int32, tableID uint64, rows float64, names ...string) *pb.Node {
	cols := make([]*pb.ColDef, len(names))
	for i, name := range names {
		cols[i] = &pb.ColDef{Name: name, Seqnum: uint32(i), Typ: pb.Type{Id: int32(types.T_int32)}}
	}
	return &pb.Node{
		NodeType:    pb.Node_TABLE_SCAN,
		TableDef:    &pb.TableDef{TblId: tableID, Version: 1, Cols: cols},
		BindingTags: []int32{tag},
		Stats:       &pb.Stats{Outcnt: rows, TableCnt: rows, Selectivity: 1, HashmapStats: &pb.HashMapStats{}},
	}
}

func testJoinEquality(leftTag, leftCol, rightTag, rightCol int32) *pb.Expr {
	l := GetColExpr(pb.Type{Id: int32(types.T_int32)}, leftTag, leftCol)
	r := GetColExpr(pb.Type{Id: int32(types.T_int32)}, rightTag, rightCol)
	return &pb.Expr{Typ: pb.Type{Id: int32(types.T_bool)}, Expr: &pb.Expr_F{
		F: &pb.Function{Func: &pb.ObjectRef{ObjName: "="}, Args: []*pb.Expr{l, r}},
	}}
}

func TestExactJoinFrequencyTracksCorrelation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		swapped bool
		want    float64
	}{
		{"hot pair", false, 37000},
		{"reshuffled marginals", true, 36000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fact := testJoinScan(1, 1, 10000, "a", "b")
			da := testJoinScan(2, 2, 12, "a")
			db := testJoinScan(3, 3, 52, "b")
			first := &pb.Node{NodeType: pb.Node_JOIN, JoinType: pb.Node_INNER,
				Children: []int32{0, 2}, OnList: []*pb.Expr{testJoinEquality(1, 1, 3, 0)}}
			last := &pb.Node{NodeType: pb.Node_JOIN, JoinType: pb.Node_INNER,
				Children: []int32{3, 1}, OnList: []*pb.Expr{testJoinEquality(1, 0, 2, 0)}}
			cache := NewStatsCache()
			cache.Set(1, &statsinfo.StatsInfo{TableName: "fact", TableCnt: 10000, JoinDistribution: testFactDistribution(tc.swapped)})
			daCounts := map[uint64]uint64{1: 2}
			for key := uint64(2); key <= 11; key++ {
				daCounts[key] = 1
			}
			cache.Set(2, &statsinfo.StatsInfo{TableName: "da", TableCnt: 12,
				JoinDistribution: &statsinfo.ExactJoinDistribution{Version: 1, TableVersion: 1,
					PopulationRows: 12, Columns: []*statsinfo.JoinColumnDistribution{testJoinColumn("a", 0, daCounts)}}})
			dbCounts := map[uint64]uint64{1: 2}
			for key := uint64(2); key <= 51; key++ {
				dbCounts[key] = 1
			}
			cache.Set(3, &statsinfo.StatsInfo{TableName: "db", TableCnt: 52,
				JoinDistribution: &statsinfo.ExactJoinDistribution{Version: 1, TableVersion: 1,
					PopulationRows: 52, Columns: []*statsinfo.JoinColumnDistribution{testJoinColumn("b", 0, dbCounts)}}})
			builder := &QueryBuilder{
				qry: &pb.Query{Nodes: []*pb.Node{fact, da, db, first, last}},
				compCtx: &statsCacheCompilerContext{
					MockCompilerContext: &MockCompilerContext{ctx: context.Background()},
					statsCache:          cache,
				},
			}
			ReCalcNodeStats(3, builder, false, true, true)
			ReCalcNodeStats(4, builder, false, true, true)
			require.Equal(t, float64(19000), first.Stats.Outcnt)
			require.Equal(t, tc.want, last.Stats.Outcnt)
			require.Equal(t, float64(1), last.Stats.Selectivity)

			first.Children = []int32{2, 0}
			first.OnList = []*pb.Expr{testJoinEquality(3, 0, 1, 1)}
			last.Children = []int32{1, 3}
			last.OnList = []*pb.Expr{testJoinEquality(2, 0, 1, 0)}
			ReCalcNodeStats(3, builder, false, true, true)
			ReCalcNodeStats(4, builder, false, true, true)
			require.Equal(t, float64(19000), first.Stats.Outcnt)
			require.Equal(t, tc.want, last.Stats.Outcnt)

			// An extra predicate or a stale table definition must never
			// consume the exact frequencies.
			last.OnList = append(last.OnList, testJoinEquality(1, 1, 2, 0))
			_, ok := estimateExactJoinRows(last, builder)
			require.False(t, ok)
			last.OnList = last.OnList[:1]
			fact.FilterList = []*pb.Expr{testJoinEquality(1, 0, 2, 0)}
			_, ok = estimateExactJoinRows(last, builder)
			require.False(t, ok)
			fact.FilterList = nil
			fact.TableDef.Version++
			_, ok = estimateExactJoinRows(last, builder)
			require.False(t, ok)
		})
	}
}

func TestExactJoinFrequencyRejectsHistoricalScanWithCurrentStats(t *testing.T) {
	for _, tc := range []struct {
		name          string
		leftSnapshot  *pb.Snapshot
		rightSnapshot *pb.Snapshot
		wantExact     bool
	}{
		{name: "current scans", wantExact: true},
		{name: "left historical", leftSnapshot: &pb.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 1}}},
		{name: "right historical", rightSnapshot: &pb.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 1}}},
		{name: "empty snapshot is current", leftSnapshot: &pb.Snapshot{}, wantExact: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left := testJoinScan(1, 1, 10000, "k")
			right := testJoinScan(2, 2, 10000, "k")
			left.ScanSnapshot = tc.leftSnapshot
			right.ScanSnapshot = tc.rightSnapshot
			join := &pb.Node{NodeType: pb.Node_JOIN, JoinType: pb.Node_INNER,
				Children: []int32{0, 1}, OnList: []*pb.Expr{testJoinEquality(1, 0, 2, 0)}}
			cache := NewStatsCache()
			// The table-ID cache describes the current generation. A historical
			// scan can have the same schema and 10,000 rows with a different key.
			for id, name := range map[uint64]string{1: "left", 2: "right"} {
				cache.Set(id, &statsinfo.StatsInfo{TableName: name, TableCnt: 10000,
					JoinDistribution: &statsinfo.ExactJoinDistribution{
						Version: 1, TableVersion: 1, PopulationRows: 10000,
						Columns: []*statsinfo.JoinColumnDistribution{
							testJoinColumn("k", 0, map[uint64]uint64{2: 10000}),
						},
					},
				})
			}
			builder := &QueryBuilder{
				qry: &pb.Query{Nodes: []*pb.Node{left, right, join}},
				compCtx: &statsCacheCompilerContext{
					MockCompilerContext: &MockCompilerContext{ctx: context.Background()},
					statsCache:          cache,
				},
			}
			rows, exact := estimateExactJoinRows(join, builder)
			require.Equal(t, tc.wantExact, exact)
			if exact {
				require.Equal(t, float64(100000000), rows)
			}
		})
	}
}
