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

const arrivalRows = 2_867_200

// Planning only needs the workspace. A full test transaction client
// replaces the default runtime shared by the planner tests.
type arrivalTxn struct {
	client.TxnOperator
	workspace arrivalWorkspace
}

func (op *arrivalTxn) GetWorkspace() client.Workspace { return &op.workspace }

type arrivalWorkspace struct{ outerDomainWorkspace }

func (*arrivalWorkspace) NonNullRowBounds(context.Context, uint64, uint64, uint32, types.Type) (uint64, uint64, types.TS) {
	return arrivalRows, arrivalRows, types.BuildTS(2, 0)
}

type arrivalContext struct {
	*recursiveStepContext
	recorded int
	maxDop   int64
}

func (c *arrivalContext) ResolveVariable(name string, system, global bool) (interface{}, error) {
	if name == "max_dop" {
		return c.maxDop, nil
	}
	return c.recursiveStepContext.ResolveVariable(name, system, global)
}

func (c *arrivalContext) RecordJoinDomain(JoinDomainDependency) { c.recorded++ }

func (c *arrivalContext) Stats(obj *planpb.ObjectRef, snap *Snapshot) (*statsinfo.StatsInfo, error) {
	st, err := c.recursiveStepContext.Stats(obj, snap)
	if st != nil {
		st.TableCnt = arrivalRows
		st.BlockNumber = arrivalRows / 8192
		st.NdvMap["id"] = st.TableCnt
		st.NdvMap["parent"] = st.TableCnt
		c.cache.Set(100001, st)
	}
	return st, err
}

func newArrivalCompiler(t *testing.T) *MockCompilerContext {
	t.Helper()
	compiler := newGraphTestCompiler(t, "create table orders (id bigint primary key, parent bigint not null)")
	compiler.tables["orders"].TblId = 100001
	compiler.GetProcess().Base.TxnOperator = &arrivalTxn{}
	registerGraph(t, compiler, `create property graph links
        vertex tables (orders as v key(id) label person properties(id,parent))
        edge tables (orders as e key(id) source key(id) references v(id)
            destination key(parent) references v(id) label edge no properties)`)
	compiler.GetProcess().Base.Lim.Size = 0
	return compiler
}

// A graph with one edge per departure can start the search from a
// projection of the vertex table alone. Exercise the result join without
// changing which input feeds the recursive member.
func TestGraphArrivalBuild(t *testing.T) {
	compiler := newArrivalCompiler(t)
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
				arrivalBuildMemoryFits(arrivalRows, system.GoMaxProcs(), 128<<20, int64(system.MemoryTotal())-fileservice.GlobalMemoryCacheSizeHint.Load())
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

// At this cardinality two workers justify a vertex build, but one does
// not. Check the join after the normal DISTINCT rewrites and DOP pass.
func TestGraphArrivalAggregateDOP(t *testing.T) {
	compiler := newArrivalCompiler(t)
	for _, tc := range []struct {
		expr   string
		maxDop int64
		single bool
	}{
		{"sum(src), sum(distinct dst)", 2, true},
		{"min(dst), count(*), sum(src), avg(distinct dst)", 2, true},
		{"sum(src), sum(dst)", 2, false},
		{"count(distinct src), sum(src+dst)", 2, false},
		{"sum(src), sum(dst)", 1, true},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			ctx := &arrivalContext{
				recursiveStepContext: &recursiveStepContext{MockCompilerContext: compiler, cache: NewStatsCache()},
				maxDop:               tc.maxDop,
			}
			p, err := buildGraphPlan(t, ctx, "select "+tc.expr+" from graph_table(links match any shortest (a)->+(b) columns(a.id as src,b.id as dst)) g")
			require.NoError(t, err)
			q := p.GetQuery()
			require.Equal(t, tc.maxDop, q.MaxDop)
			cpus := int32(min(int(q.MaxDop), system.GoMaxProcs()))
			CalcQueryDOP(p, cpus, 1, ExecTypeAP_ONECN)
			outer := &planpb.Query{Nodes: q.Nodes, Steps: q.Steps[len(q.Steps)-1:]}
			require.Equal(t, 1, countNodes(outer, planpb.Node_JOIN))
			for _, n := range reachableNodes(outer) {
				if n.NodeType != planpb.Node_JOIN {
					continue
				}
				dop := cpus
				if tc.single {
					dop = 1
				}
				require.Equal(t, dop, n.Stats.Dop)
				want := dop > 1 &&
					arrivalBuildMemoryFits(arrivalRows, system.GoMaxProcs(), 128<<20, int64(system.MemoryTotal())-fileservice.GlobalMemoryCacheSizeHint.Load())
				require.Equal(t, want, q.Nodes[n.Children[1]].NodeType == planpb.Node_TABLE_SCAN, "join DOP %d", n.Stats.Dop)
				require.Equal(t, want, ctx.recorded == 1)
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
