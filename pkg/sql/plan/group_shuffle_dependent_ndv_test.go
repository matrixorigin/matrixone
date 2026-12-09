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
	"os"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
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
			agg, key := groupShuffle(t, optimizeTPCHWithStats(t, test.sql, test.ndv), 7)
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
