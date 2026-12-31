// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package plan

import (
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

// keyBitmapTestQuery aggregates (node 3) a 10M-row fact joined to a dim whose
// key column holds 1 to 1000000.
func keyBitmapTestQuery() (*planpb.Query, map[uint64]*pb.StatsInfo) {
	q := joinDomainTestQuery(planpb.Node_INNER, false)
	stats := map[uint64]*pb.StatsInfo{}
	for i, rows := range []float64{10e6, 1e6} {
		q.Nodes[i].TableDef.TblId = uint64(i + 1)
		q.Nodes[i].Stats.TableCnt = rows
		s := NewStatsInfo()
		s.TableName = q.Nodes[i].TableDef.Cols[0].Name
		s.TableCnt, s.AccurateObjectNumber, s.BlockNumber = rows, 1, 100
		s.NdvMap["key"], s.MinValMap["key"], s.MaxValMap["key"] = 1e6, 1, 1e6
		s.DataTypeMap["key"] = uint64(types.T_int64)
		stats[uint64(i+1)] = s
	}
	q.Nodes[0].Stats.Outcnt = 10e6
	q.Nodes = append(q.Nodes, &planpb.Node{NodeId: 3, NodeType: planpb.Node_AGG, Children: []int32{2}, Stats: &planpb.Stats{Outcnt: 1}})
	q.Steps = []int32{3}
	return q, stats
}

func setLocalDomainBitmapFaster(t *testing.T, faster bool) {
	old := localDomainBitmapFaster
	localDomainBitmapFaster = faster
	t.Cleanup(func() { localDomainBitmapFaster = old })
}

func TestOrderedDomainRange(t *testing.T) {
	setLocalDomainBitmapFaster(t, true)
	q, _ := keyBitmapTestQuery()
	d := joinBuildLocalDomain(q, 2, func(*planpb.Node, string) float64 { return 1e6 })
	require.NotNil(t, d)
	for _, scan := range q.Nodes[:2] {
		scan.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "key", Names: []string{"key"}}
	}
	declined := func() {
		t.Helper()
		lo, hi, unique := OrderedDomainRange(q, d)
		require.Zero(t, lo)
		require.Zero(t, hi)
		require.False(t, unique)
	}
	declined() // direct scan
	q.Nodes = append(q.Nodes, &planpb.Node{NodeType: planpb.Node_JOIN, NodeId: 4, Children: []int32{1, 5},
		ProjectList: []*planpb.Expr{GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 0, 0)}},
		&planpb.Node{NodeType: planpb.Node_TABLE_SCAN, NodeId: 5})
	q.Nodes[2].Children[1] = 4
	declined() // missing statistics
	q.Nodes[1].Stats.HashmapStats = &planpb.HashMapStats{ShuffleType: planpb.ShuffleType_Range, ShuffleColIdx: int32(types.T_int64), ShuffleColMin: 1, ShuffleColMax: 600e6}
	lo, hi, unique := OrderedDomainRange(q, d)
	require.Zero(t, lo)
	require.EqualValues(t, 603979775, hi)
	require.True(t, unique)
	q.Nodes[0].FilterList = []*planpb.Expr{makePlan2BoolConstExprWithType(true)}
	q.Nodes[0].Stats.Cost = 8192
	q.Nodes[0].Stats.Outcnt = 2048
	declined()
	q.Nodes[0].Stats.Outcnt = 4096
	_, hi, _ = OrderedDomainRange(q, d)
	require.EqualValues(t, 603979775, hi)
	q.Nodes[0].FilterList = nil
	q.Nodes[1].Stats.HashmapStats.ShuffleColMin = 2e6
	q.Nodes[1].Stats.HashmapStats.ShuffleColMax = 591e6
	q.Nodes[0].TableDef.Pkey.Names = []string{"key", "other"}
	lo, hi, unique = OrderedDomainRange(q, d)
	require.Zero(t, lo)
	require.EqualValues(t, 603979775, hi)
	require.False(t, unique)
	q.Nodes[0].TableDef.ClusterBy = &planpb.ClusterByDef{Name: "other"}
	declined()
	q.Nodes[0].TableDef.ClusterBy = nil
	q.Nodes[2].JoinType = planpb.Node_SEMI
	declined()
	q.Nodes[2].JoinType = planpb.Node_INNER
	d.KeyBitmap = true
	declined()
	d.KeyBitmap = false
	q.Nodes[3].Limit = GetColExpr(planpb.Type{Id: int32(types.T_uint64)}, 0, 0)
	declined()
}

// Without a measurement for the machine's CPUs every domain keeps its bloom filter.
func TestKeyBitmapNeedsAMeasuredArchitecture(t *testing.T) {
	for _, faster := range []bool{false, true} {
		setLocalDomainBitmapFaster(t, faster)
		q, stats := keyBitmapTestQuery()
		domains := localRuntimeFilterDomainsWithStats(q, func(id uint64) *pb.StatsInfo { return stats[id] })
		require.Len(t, domains, 1)
		require.Equal(t, faster, domains[0].KeyBitmap)
	}
}

func TestKeyBitmapAdmission(t *testing.T) {
	setLocalDomainBitmapFaster(t, true)
	limit := GetColExpr(planpb.Type{Id: int32(types.T_uint64)}, 0, 0)
	above := func(kind planpb.Node_NodeType) func(*planpb.Query, map[uint64]*pb.StatsInfo) {
		return func(q *planpb.Query, _ map[uint64]*pb.StatsInfo) { q.Nodes[3].NodeType = kind }
	}
	for _, tc := range []struct {
		name   string
		change func(*planpb.Query, map[uint64]*pb.StatsInfo)
		want   bool
	}{
		{name: "aggregate above", want: true},
		{name: "sort with limit above", want: true, change: func(q *planpb.Query, _ map[uint64]*pb.StatsInfo) {
			q.Nodes[3].NodeType, q.Nodes[3].Limit = planpb.Node_SORT, limit
		}},
		{name: "window above", want: true, change: above(planpb.Node_WINDOW)},
		{name: "aggregate with limit above", change: func(q *planpb.Query, _ map[uint64]*pb.StatsInfo) { q.Nodes[3].Limit = limit }},
		{name: "removed node left in the list", want: true, change: func(q *planpb.Query, _ map[uint64]*pb.StatsInfo) {
			q.Nodes = append(q.Nodes, &planpb.Node{NodeId: 4, NodeType: planpb.Node_PROJECT, Children: []int32{2}, Stats: &planpb.Stats{}})
		}},
		{name: "nothing reads to the end", change: above(planpb.Node_PROJECT)},
		{name: "unknown node above", change: above(planpb.Node_UNION_ALL)},
		{name: "join with limit", change: func(q *planpb.Query, _ map[uint64]*pb.StatsInfo) { q.Nodes[2].Limit = limit }},
		{name: "join with offset", change: func(q *planpb.Query, _ map[uint64]*pb.StatsInfo) { q.Nodes[2].Offset = limit }},
		{name: "top value reaches the scan", change: func(q *planpb.Query, _ map[uint64]*pb.StatsInfo) {
			q.Nodes[0].RecvMsgList = []planpb.MsgHeader{{MsgType: int32(message.MsgTopValue)}}
		}},
		{name: "key range from zero", want: true, change: func(_ *planpb.Query, s map[uint64]*pb.StatsInfo) { s[2].MinValMap["key"] = 0 }},
		{name: "negative minimum", change: func(_ *planpb.Query, s map[uint64]*pb.StatsInfo) { s[2].MinValMap["key"] = -1 }},
		{name: "wide range", change: func(_ *planpb.Query, s map[uint64]*pb.StatsInfo) { s[2].MaxValMap["key"] = 3<<23 + 1 }},
		{name: "no range", change: func(_ *planpb.Query, s map[uint64]*pb.StatsInfo) { delete(s[2].MaxValMap, "key") }},
		{name: "no statistics", change: func(_ *planpb.Query, s map[uint64]*pb.StatsInfo) { delete(s, 2) }},
		{name: "type changed since", change: func(_ *planpb.Query, s map[uint64]*pb.StatsInfo) {
			s[2].DataTypeMap["key"] = uint64(types.T_int32)
		}},
		{name: "small probe table", change: func(_ *planpb.Query, s map[uint64]*pb.StatsInfo) { s[1].TableCnt = 1_999_999 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, stats := keyBitmapTestQuery()
			if tc.change != nil {
				tc.change(q, stats)
			}
			domains := localRuntimeFilterDomainsWithStats(q, func(id uint64) *pb.StatsInfo { return stats[id] })
			if len(domains) == 0 { // some shapes get no filter at all
				require.False(t, tc.want)
				return
			}
			require.Equal(t, tc.want, domains[0].KeyBitmap)
			q.LocalRuntimeFilterDomains = domains
			require.Equal(t, tc.want, DeepCopyQuery(q).LocalRuntimeFilterDomains[0].KeyBitmap)
		})
	}

	// The build side of a join is read to its end, whatever follows.
	q, stats := keyBitmapTestQuery()
	other := &planpb.Node{NodeId: 4, NodeType: planpb.Node_TABLE_SCAN, TableDef: &planpb.TableDef{}, Stats: &planpb.Stats{}}
	q.Nodes[3] = &planpb.Node{NodeId: 3, NodeType: planpb.Node_JOIN, Children: []int32{4, 2}, Stats: &planpb.Stats{}, Limit: limit}
	q.Nodes = append(q.Nodes, other)
	d := localRuntimeFilterDomainsWithStats(q, func(id uint64) *pb.StatsInfo { return stats[id] })
	require.Len(t, d, 1)
	require.True(t, d[0].KeyBitmap)
	q.Nodes[3].Children = []int32{2, 4}
	d = localRuntimeFilterDomainsWithStats(q, func(id uint64) *pb.StatsInfo { return stats[id] })
	require.Len(t, d, 1)
	require.False(t, d[0].KeyBitmap)
}

// The TPC-H filters that may become a bitmap at SF100, and no others.
func TestKeyBitmapTPCH(t *testing.T) {
	setLocalDomainBitmapFaster(t, true)
	var got []string
	for i := 1; i <= 22; i++ {
		sql, err := os.ReadFile(fmt.Sprintf("tpch/q%d.sql", i))
		require.NoError(t, err)
		q := optimizeTPCHWithStats(t, string(sql), nil)
		for _, d := range q.LocalRuntimeFilterDomains {
			if d.KeyBitmap {
				require.Equal(t, planpb.Node_JOIN, q.Nodes[d.SourceScanNodeId].NodeType)
				got = append(got, fmt.Sprintf("q%d %s", i, d.Targets[0].ColumnName))
			}
		}
	}
	slices.Sort(got)
	require.Equal(t, []string{
		"q11 ps_suppkey", "q11 ps_suppkey", "q14 p_partkey", "q16 ps_partkey", "q2 ps_partkey", "q2 ps_partkey",
		"q20 l_partkey", "q20 ps_partkey", "q21 l_suppkey", "q22 o_custkey", "q3 o_custkey",
		"q5 c_nationkey", "q5 o_custkey", "q7 l_suppkey", "q7 o_custkey", "q8 c_nationkey", "q8 l_partkey", "q9 ps_partkey",
	}, got)
}
