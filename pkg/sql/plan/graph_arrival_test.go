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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/stretchr/testify/require"
)

type arrivalWorkspace struct{ outerDomainWorkspace }

func (*arrivalWorkspace) NonNullRowBounds(context.Context, uint64, uint64, uint32, types.Type) (uint64, uint64, types.TS) {
	return 2000000, 2000000, types.BuildTS(2, 0)
}

type arrivalContext struct {
	*recursiveStepContext
	recorded int
}

func (c *arrivalContext) RecordJoinDomain(JoinDomainDependency) { c.recorded++ }

func (c *arrivalContext) Stats(obj *planpb.ObjectRef, snap *Snapshot) (*statsinfo.StatsInfo, error) {
	st, err := c.recursiveStepContext.Stats(obj, snap)
	if st != nil {
		st.TableCnt = 2000000
		st.BlockNumber = 250
		st.NdvMap["id"] = st.TableCnt
		st.NdvMap["parent"] = st.TableCnt
		c.cache.Set(100001, st)
	}
	return st, err
}

// A graph with one edge per departure can start the search from a
// projection of the vertex table alone. Exercise the result join without
// changing which input feeds the recursive member.
func TestGraphArrivalBuild(t *testing.T) {
	compiler := newGraphTestCompiler(t, "create table orders (id bigint primary key, parent bigint not null)")
	compiler.tables["orders"].TblId = 100001
	op, closeClient := client.NewTestTxnOperator(t.Context())
	t.Cleanup(closeClient)
	op.AddWorkspace(&arrivalWorkspace{})
	compiler.GetProcess().Base.TxnOperator = op
	registerGraph(t, compiler, `create property graph links
        vertex tables (orders as v key(id) label person properties(id,parent))
        edge tables (orders as e key(id) source key(id) references v(id)
            destination key(parent) references v(id) label edge no properties)`)
	for _, tc := range []struct {
		pattern, property string
		vertexBuild       bool
		limited           bool
	}{
		{"(a)->+(b)", "id", true, false},
		{"(a)->+(b)", "id", false, true},
		{"(a)->+(b)", "parent", false, false},
		{"(a)->{1,3}(b)", "id", true, false},
		{"(a)->{2,3}(b)", "id", false, false},
		{"(a)->*(b)", "id", false, false},
	} {
		t.Run(tc.pattern+" "+tc.property, func(t *testing.T) {
			compiler.GetProcess().Base.Lim.Size = 0
			if tc.limited {
				compiler.GetProcess().Base.Lim.Size = 1 << 20
			}
			ctx := &arrivalContext{recursiveStepContext: &recursiveStepContext{MockCompilerContext: compiler, cache: NewStatsCache()}}
			p, err := buildGraphPlan(t, ctx, "select count(*),sum(src+dst) from graph_table(links match any shortest "+tc.pattern+" columns(a.id as src,b."+tc.property+" as dst)) g")
			require.NoError(t, err)
			want := tc.vertexBuild && system.GoMaxProcs() >= 2 &&
				arrivalBuildMemoryFits(2000000, system.GoMaxProcs(), 128<<20, int64(system.MemoryTotal())-fileservice.GlobalMemoryCacheSizeHint.Load())
			require.Equal(t, want, ctx.recorded == 1)
			q := p.GetQuery()
			outer := &planpb.Query{Nodes: q.Nodes, Steps: q.Steps[len(q.Steps)-1:]}
			require.Equal(t, 1, countNodes(outer, planpb.Node_JOIN))
			for _, n := range reachableNodes(outer) {
				if n.NodeType == planpb.Node_JOIN {
					require.Equal(t, want, q.Nodes[n.Children[1]].NodeType == planpb.Node_TABLE_SCAN)
				}
			}
		})
	}
}

func TestGraphArrivalCosts(t *testing.T) {
	// Holding one key per row can still cost more than a pair build
	// when the vertex map crosses a capacity boundary.
	require.False(t, arrivalBuildPays(2867200, 1949696, 1949696, 2))
	require.True(t, arrivalBuildPays(2867200, 2867200, 2867200, 2))
	require.False(t, arrivalBuildPays(2867200, 2867200, 2867200, 1))
	const target = 128 << 20
	// At 23 buckets an even split crosses the 8 MiB cell boundary.
	// Leave room regardless of the actual split or execution DOP.
	for _, cpus := range []int{23, 24} {
		require.False(t, arrivalBuildMemoryFits(6217728, cpus, target, 2816<<20))
		require.True(t, arrivalBuildMemoryFits(6217728, cpus, target, 8<<30))
	}
	require.True(t, arrivalBuildMemoryFits(2000000, 8, target, 4<<30))
	require.False(t, arrivalBuildMemoryFits(2000000, 8, 8<<20, 4<<30))
	require.False(t, arrivalBuildMemoryFits(6553600, 8, target, 1<<30))
	require.False(t, arrivalBuildMemoryFits(2000000, 8, target, 0))
	for _, tc := range []struct {
		name              string
		vertices, anchors float64
		observed          uint64
		want              bool
	}{
		{"broad", 1000000, 751000, 750000, true},
		{"sparse", 1000000, 75000, 75000, false},
		{"ten times too many anchors", 1000000, 750000, 75000, false},
		{"ten times too few anchors", 1000000, 75000, 750000, false},
		{"ten times too many vertices", 10000000, 750000, 750000, false},
		{"ten times too few vertices", 100000, 750000, 750000, false},
		{"no cached object counts", 1000000, 750000, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, arrivalCostAllows(tc.vertices, tc.anchors, tc.observed, 1000000))
		})
	}
}
