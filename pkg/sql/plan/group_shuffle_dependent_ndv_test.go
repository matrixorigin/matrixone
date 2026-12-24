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
	"os"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	pbstats "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/stretchr/testify/require"
)

// groupShuffle returns the only aggregate with groupKeys group keys, and the
// name of the column it distributes its input on, or "" if it does not shuffle.
func groupShuffle(t *testing.T, query *planpb.Query, groupKeys int) (*planpb.Node, string) {
	t.Helper()
	var agg *planpb.Node
	for _, n := range query.Nodes {
		if n.NodeType == planpb.Node_AGG && len(n.GroupBy) == groupKeys {
			require.Nil(t, agg, "expected one aggregate with %d group keys", groupKeys)
			agg = n
		}
	}
	require.NotNil(t, agg)
	if !agg.Stats.HashmapStats.Shuffle {
		return agg, ""
	}
	col := agg.GroupBy[agg.Stats.HashmapStats.ShuffleColIdx].GetCol()
	require.NotNil(t, col)
	return agg, col.Name
}

// A column determined by a single-column primary key cannot have more distinct
// values than that key. ANALYZE samples each column on its own, so on TPC-H
// SF100 it estimated c_custkey (the primary key, 15M values) at 14,965,094 and
// c_name at 15,000,000. Q10 groups by both; the aggregate then distributed on
// c_name and lost the reuse of the join's c_custkey partitioning, which made
// Q10 about 8% slower on the Spark.
func TestQ10GroupShuffleKeepsTheDeterminingKey(t *testing.T) {
	q10, err := os.ReadFile("tpch/q10.sql")
	require.NoError(t, err)
	nameFirst := strings.Replace(string(q10), "group by\n\tc_custkey,\n\tc_name,", "group by\n\tc_name,\n\tc_custkey,", 1)
	require.NotEqual(t, string(q10), nameFirst)

	sampled := map[string]float64{"c_custkey": 14_965_094, "c_acctbal": 1_099_761}
	exact := map[string]float64{"c_custkey": 15e6, "c_acctbal": 1_099_761}
	for _, test := range []struct {
		name string
		sql  string
		ndv  map[string]float64
	}{
		{"sampled key below its dependents", string(q10), sampled},
		{"sampled key below its dependents, dependent listed first", nameFirst, sampled},
		// Controls: with the key's NDV exact, a tie must still pick the key.
		{"exact key", string(q10), exact},
		{"exact key, dependent listed first", nameFirst, exact},
	} {
		t.Run(test.name, func(t *testing.T) {
			// The customer columns are read after the top 20 (late group
			// fetch), which leaves c_custkey and n_name in the group. That
			// rule keeps the distribution chosen for the whole group and does
			// not apply when it is on a customer column other than the key.
			agg, key := groupShuffle(t, optimizeTPCHWithStats(t, test.sql, test.ndv), 2)
			require.Equal(t, "customer.c_custkey", key)
			require.Equal(t, planpb.ShuffleMethod_Reuse, agg.Stats.HashmapStats.ShuffleMethod,
				"the join below is already partitioned on c_custkey")
		})
	}
}

func TestBoundDeterminedGroupNDVs(t *testing.T) {
	intType := planpb.Type{Id: int32(types.T_int64), NotNullable: true}
	table := func(pk ...string) *planpb.TableDef {
		def := &planpb.TableDef{Cols: []*planpb.ColDef{
			{Name: "k1", Typ: intType}, {Name: "k2", Typ: intType}, {Name: "v", Typ: intType},
		}}
		def.Pkey = &planpb.PrimaryKeyDef{PkeyColName: pk[0], Names: pk}
		if len(pk) > 1 {
			def.Pkey.PkeyColName = catalog.CPrimaryKeyColName
		}
		return def
	}
	col := func(tag, pos int32, ndv float64) *planpb.Expr {
		return &planpb.Expr{Typ: intType, Ndv: ndv, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: tag, ColPos: pos}}}
	}
	for _, test := range []struct {
		name    string
		tables  map[int32]*planpb.TableDef
		groupBy []*planpb.Expr
		hashKey []int32
		want    []float64
	}{
		{
			name:    "a dependent above its single-column key is capped",
			tables:  map[int32]*planpb.TableDef{1: table("k1")},
			groupBy: []*planpb.Expr{col(1, 2, 150), col(1, 0, 100)},
			hashKey: []int32{1},
			want:    []float64{100, 100},
		},
		{
			name:    "a dependent below its key is kept",
			tables:  map[int32]*planpb.TableDef{1: table("k1")},
			groupBy: []*planpb.Expr{col(1, 0, 100), col(1, 2, 40)},
			hashKey: []int32{0},
			want:    []float64{100, 40},
		},
		{
			name:    "an unknown key NDV caps nothing",
			tables:  map[int32]*planpb.TableDef{1: table("k1")},
			groupBy: []*planpb.Expr{col(1, 0, 0), col(1, 2, 150)},
			hashKey: []int32{0},
			want:    []float64{0, 150},
		},
		{
			name:    "a composite key's dependent may exceed each key column",
			tables:  map[int32]*planpb.TableDef{1: table("k1", "k2")},
			groupBy: []*planpb.Expr{col(1, 0, 100), col(1, 1, 20), col(1, 2, 1500)},
			hashKey: []int32{0, 1},
			want:    []float64{100, 20, 1500},
		},
		{
			name:    "another instance of the table is not capped by this one's key",
			tables:  map[int32]*planpb.TableDef{1: table("k1"), 2: table("k1")},
			groupBy: []*planpb.Expr{col(1, 0, 100), col(1, 2, 150), col(2, 2, 150)},
			hashKey: []int32{0, 2},
			want:    []float64{100, 100, 150},
		},
		{
			name:    "without a physical key proof nothing is capped",
			tables:  map[int32]*planpb.TableDef{1: table("k1")},
			groupBy: []*planpb.Expr{col(1, 0, 100), col(1, 2, 150)},
			want:    []float64{100, 150},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			builder := &QueryBuilder{tag2Table: test.tables}
			node := &planpb.Node{NodeType: planpb.Node_AGG, GroupBy: test.groupBy, GroupByHashKey: test.hashKey}
			builder.boundDeterminedGroupNDVs(node)
			got := make([]float64, len(node.GroupBy))
			for i, expr := range node.GroupBy {
				got[i] = expr.Ndv
			}
			require.Equal(t, test.want, got)
		})
	}
}

// Group keys with the same NDV are equally good at spreading the groups, so
// the choice between them must not cost the shuffle or an exchange: a key the
// group shuffle cannot distribute on loses to one it can, and a key the join
// below is already partitioned on wins over the physical key.
func TestGroupShuffleKeyTieBreak(t *testing.T) {
	const (
		key       = int32(0) // the primary key, the only physical group key
		dependent = int32(1)
		noShuffle = int32(-1)
	)
	for _, test := range []struct {
		name         string
		keyType      types.T
		keyNDV       float64
		joinShuffled bool // the join below is hash-partitioned on the dependent
		// Below threshHoldForHashShuffle a new or reused hash distribution is
		// rejected; only a range distribution is admitted.
		groups     float64
		keyRange   bool // the key has the statistics for a range distribution
		want       int32
		wantMethod planpb.ShuffleMethod
		wantType   planpb.ShuffleType
	}{
		{"the physical key wins a plain tie", types.T_int64, 100_000, false, 3_000_000, false, key, planpb.ShuffleMethod_Normal, planpb.ShuffleType_Hash},
		{"the key the join is partitioned on wins", types.T_int64, 100_000, true, 3_000_000, false, dependent, planpb.ShuffleMethod_Reuse, planpb.ShuffleType_Hash},
		{"the join's key wins over a range key", types.T_int64, 100_000, true, 3_000_000, true, dependent, planpb.ShuffleMethod_Reuse, planpb.ShuffleType_Hash},
		{"a range key wins over a rejected reuse", types.T_int64, 100_000, true, 1_000_000, true, key, planpb.ShuffleMethod_Normal, planpb.ShuffleType_Range},
		{"an unsupported physical key loses", types.T_uuid, 100_000, false, 3_000_000, false, dependent, planpb.ShuffleMethod_Normal, planpb.ShuffleType_Hash},
		{"an unsupported physical key loses to the join's key", types.T_uuid, 100_000, true, 3_000_000, false, dependent, planpb.ShuffleMethod_Reuse, planpb.ShuffleType_Hash},
		// Controls: only a tie is broken, and only toward an admitted strategy.
		{"a higher-NDV key beats the join's key", types.T_int64, 200_000, true, 3_000_000, false, key, planpb.ShuffleMethod_Normal, planpb.ShuffleType_Hash},
		{"a higher-NDV unsupported key still gives up the shuffle", types.T_uuid, 200_000, false, 3_000_000, false, noShuffle, planpb.ShuffleMethod_Normal, planpb.ShuffleType_Hash},
		{"no admitted strategy gives up the shuffle", types.T_int64, 100_000, true, 1_000_000, false, noShuffle, planpb.ShuffleMethod_Normal, planpb.ShuffleType_Hash},
	} {
		for _, dependentFirst := range []bool{false, true} {
			name := test.name
			if dependentFirst {
				name += ", dependent listed first"
			}
			t.Run(name, func(t *testing.T) {
				join := &planpb.Node{
					NodeType: planpb.Node_JOIN,
					JoinType: planpb.Node_INNER,
					Children: []int32{0, 1},
					OnList:   []*planpb.Expr{makeShuffleJoinEquality(t, types.T_int64, 100_000, 10, 20, dependent)},
					Stats: &planpb.Stats{Outcnt: 10_000_000, Selectivity: 1, HashmapStats: &planpb.HashMapStats{
						Shuffle: test.joinShuffled,
					}},
				}
				groupBy := []*planpb.Expr{
					{Typ: planpb.Type{Id: int32(test.keyType)}, Ndv: test.keyNDV,
						Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 10, ColPos: key}}},
					{Typ: planpb.Type{Id: int32(types.T_int64)}, Ndv: 100_000,
						Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 10, ColPos: dependent}}},
				}
				hashKey := []int32{0}
				if dependentFirst {
					groupBy[0], groupBy[1] = groupBy[1], groupBy[0]
					hashKey[0] = 1
				}
				agg := &planpb.Node{
					NodeType:       planpb.Node_AGG,
					Children:       []int32{2},
					GroupBy:        groupBy,
					GroupByHashKey: hashKey,
					Stats: &planpb.Stats{Outcnt: 10_000_000, Selectivity: 1, HashmapStats: &planpb.HashMapStats{
						HashmapSize: test.groups,
					}},
				}
				statsCache := NewStatsCache()
				if test.keyRange {
					stats := NewStatsInfo()
					stats.TableCnt = 10_000_000
					stats.MinValMap["k"] = 1
					stats.MaxValMap["k"] = 10_000_000
					stats.ShuffleRangeMap["k"] = &pbstats.ShuffleRange{Overlap: 0.1, Uniform: 0.1}
					statsCache.Set(1, stats)
				}
				builder := NewQueryBuilder(planpb.Query_SELECT, &statsCacheCompilerContext{
					MockCompilerContext: &MockCompilerContext{ctx: context.Background()},
					statsCache:          statsCache,
				}, false, false)
				builder.qry.Nodes = []*planpb.Node{
					makeShuffleJoinTestChild(10, 10_000_000), makeShuffleJoinTestChild(20, 3_000_000), join, agg,
				}
				builder.tag2Table[10] = &planpb.TableDef{TblId: 1, Cols: []*planpb.ColDef{
					{Name: "k", Typ: planpb.Type{Id: int32(test.keyType)}},
					{Name: "d", Typ: planpb.Type{Id: int32(types.T_int64)}},
				}}

				determineShuffleForGroupBy(agg, builder, false)

				if test.want == noShuffle {
					require.False(t, agg.Stats.HashmapStats.Shuffle)
					return
				}
				require.True(t, agg.Stats.HashmapStats.Shuffle)
				col := agg.GroupBy[agg.Stats.HashmapStats.ShuffleColIdx].GetCol()
				require.Equal(t, test.want, col.ColPos)
				require.Equal(t, test.wantMethod, agg.Stats.HashmapStats.ShuffleMethod)
				require.Equal(t, test.wantType, agg.Stats.HashmapStats.ShuffleType)
			})
		}
	}
}

// The exchange hashes a CHAR key's stored bytes while the group ignores its
// trailing spaces, so a shuffle on a CHAR key can split one group between two
// owners. Breaking an NDV tie must never move the distribution to a CHAR key.
func TestGroupShuffleKeyTieBreakNeverMovesToChar(t *testing.T) {
	const (
		chCol     = int32(0)
		otherCol  = int32(1)
		noShuffle = int32(-1)
	)
	ch := func() *planpb.Expr {
		return &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_char), Width: 8}, Ndv: 100_000,
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 10, ColPos: chCol}}}
	}
	col := func(typ types.T) *planpb.Expr {
		return &planpb.Expr{Typ: planpb.Type{Id: int32(typ)}, Ndv: 100_000,
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 10, ColPos: otherCol}}}
	}
	rtrim := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_varchar)}, Ndv: 100_000,
		Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: "rtrim"},
			Args: []*planpb.Expr{ch()},
		}}}
	for _, test := range []struct {
		name    string
		groupBy []*planpb.Expr
		hashKey []int32
		want    int32
	}{
		// GROUP BY RTRIM(ch), ch: main gives up the shuffle on the expression.
		{"an expression is not replaced by its CHAR column", []*planpb.Expr{rtrim, ch()}, nil, noShuffle},
		{"an unsupported key is not replaced by a CHAR key", []*planpb.Expr{col(types.T_uuid), ch()}, nil, noShuffle},
		{"a physical key is kept over a CHAR dependent", []*planpb.Expr{col(types.T_int64), ch()}, []int32{0}, otherCol},
		{"a physical CHAR key loses to its dependent", []*planpb.Expr{ch(), col(types.T_int64)}, []int32{0}, otherCol},
		{"a dependent is kept over a physical CHAR key", []*planpb.Expr{col(types.T_int64), ch()}, []int32{1}, otherCol},
		// Control: a CHAR key listed first among unusable keys is chosen as on main.
		{"a CHAR key listed first is unchanged", []*planpb.Expr{ch(), rtrim}, nil, chCol},
	} {
		t.Run(test.name, func(t *testing.T) {
			agg := &planpb.Node{
				NodeType:       planpb.Node_AGG,
				Children:       []int32{0},
				GroupBy:        test.groupBy,
				GroupByHashKey: test.hashKey,
				Stats: &planpb.Stats{Outcnt: 10_000_000, Selectivity: 1, HashmapStats: &planpb.HashMapStats{
					HashmapSize: 3_000_000,
				}},
			}
			builder := NewQueryBuilder(planpb.Query_SELECT, &statsCacheCompilerContext{
				MockCompilerContext: &MockCompilerContext{ctx: context.Background()},
				statsCache:          NewStatsCache(),
			}, false, false)
			builder.qry.Nodes = []*planpb.Node{makeShuffleJoinTestChild(10, 10_000_000), agg}

			determineShuffleForGroupBy(agg, builder, false)

			if test.want == noShuffle {
				require.False(t, agg.Stats.HashmapStats.Shuffle)
				return
			}
			require.True(t, agg.Stats.HashmapStats.Shuffle)
			require.Equal(t, test.want, agg.GroupBy[agg.Stats.HashmapStats.ShuffleColIdx].GetCol().ColPos)
			require.Equal(t, planpb.ShuffleType_Hash, agg.Stats.HashmapStats.ShuffleType)
		})
	}
}

// GROUP BY a.k, a.v, b.x with a.k the BIGINT primary key of a, a.v its BIGINT
// dependent and b.x a key of another table, at estimates 2,500,000 / 2,500,020
// / 2,500,010. Without the cap the shuffle distributes on a.v. Capping a.v at
// a.k would leave b.x strictly highest, so the cap must not apply when b.x is
// CHAR: the choice stays on a.v.
func TestDeterminedNDVCapNeverPromotesChar(t *testing.T) {
	intType := planpb.Type{Id: int32(types.T_int64), NotNullable: true}
	a := &planpb.TableDef{
		Cols: []*planpb.ColDef{{Name: "k", Typ: intType}, {Name: "v", Typ: intType}},
		Pkey: &planpb.PrimaryKeyDef{PkeyColName: "k", Names: []string{"k"}},
	}
	const aTag, bTag = int32(10), int32(11)
	col := func(tag, pos int32, typ types.T, ndv float64) *planpb.Expr {
		return &planpb.Expr{Typ: planpb.Type{Id: int32(typ), Width: 8}, Ndv: ndv,
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: tag, ColPos: pos}}}
	}
	for _, test := range []struct {
		name     string
		groupBy  []*planpb.Expr
		wantNDVs []float64
		wantTag  int32
		wantCol  int32
	}{
		{
			name: "a strictly higher CHAR key of another table undoes the cap",
			groupBy: []*planpb.Expr{col(aTag, 0, types.T_int64, 2_500_000), col(aTag, 1, types.T_int64, 2_500_020),
				col(bTag, 0, types.T_char, 2_500_010)},
			wantNDVs: []float64{2_500_000, 2_500_020, 2_500_010},
			wantTag:  aTag, wantCol: 1,
		},
		{
			name: "a CHAR key listed first and tied by the cap undoes the cap",
			groupBy: []*planpb.Expr{col(bTag, 0, types.T_char, 2_500_000), col(aTag, 0, types.T_int64, 2_500_000),
				col(aTag, 1, types.T_int64, 2_500_020)},
			wantNDVs: []float64{2_500_000, 2_500_000, 2_500_020},
			wantTag:  aTag, wantCol: 1,
		},
		{
			name: "a CHAR key that was already highest keeps the cap",
			groupBy: []*planpb.Expr{col(aTag, 0, types.T_int64, 2_500_000), col(aTag, 1, types.T_int64, 2_500_020),
				col(bTag, 0, types.T_char, 2_500_030)},
			wantNDVs: []float64{2_500_000, 2_500_000, 2_500_030},
			wantTag:  bTag, wantCol: 0,
		},
		{
			// Control: the same estimates with a BIGINT key keep the cap.
			name: "a strictly higher BIGINT key of another table keeps the cap",
			groupBy: []*planpb.Expr{col(aTag, 0, types.T_int64, 2_500_000), col(aTag, 1, types.T_int64, 2_500_020),
				col(bTag, 0, types.T_int64, 2_500_010)},
			wantNDVs: []float64{2_500_000, 2_500_000, 2_500_010},
			wantTag:  bTag, wantCol: 0,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			hashKey := make([]int32, 0, len(test.groupBy))
			for i, expr := range test.groupBy {
				if c := expr.GetCol(); c.RelPos != aTag || c.ColPos == 0 {
					hashKey = append(hashKey, int32(i))
				}
			}
			agg := &planpb.Node{
				NodeType:       planpb.Node_AGG,
				Children:       []int32{0},
				GroupBy:        test.groupBy,
				GroupByHashKey: hashKey,
				Stats: &planpb.Stats{Outcnt: 10_000_000, Selectivity: 1, HashmapStats: &planpb.HashMapStats{
					HashmapSize: 3_000_000,
				}},
			}
			builder := NewQueryBuilder(planpb.Query_SELECT, &statsCacheCompilerContext{
				MockCompilerContext: &MockCompilerContext{ctx: context.Background()},
				statsCache:          NewStatsCache(),
			}, false, false)
			builder.tag2Table = map[int32]*planpb.TableDef{aTag: a}
			builder.qry.Nodes = []*planpb.Node{makeShuffleJoinTestChild(10, 10_000_000), agg}

			builder.boundDeterminedGroupNDVs(agg)
			got := make([]float64, len(agg.GroupBy))
			for i, expr := range agg.GroupBy {
				got[i] = expr.Ndv
			}
			require.Equal(t, test.wantNDVs, got)

			determineShuffleForGroupBy(agg, builder, false)
			require.True(t, agg.Stats.HashmapStats.Shuffle)
			chosen := agg.GroupBy[agg.Stats.HashmapStats.ShuffleColIdx].GetCol()
			require.Equal(t, test.wantTag, chosen.RelPos)
			require.Equal(t, test.wantCol, chosen.ColPos)
		})
	}
}
