// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"slices"
	"strings"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// joinDomainTestQuery is fact (node 0, probe) joined to dim (node 1, build)
// on key, as join node 2: 1000 build keys against 100000 probe rows.
func joinDomainTestQuery(joinType planpb.Node_JoinType, right bool) *planpb.Query {
	typ := planpb.Type{Id: int32(types.T_int64)}
	scan := func(id int32, rows float64) *planpb.Node {
		return &planpb.Node{NodeId: id, NodeType: planpb.Node_TABLE_SCAN,
			ProjectList: []*planpb.Expr{GetColExpr(typ, 0, 0), GetColExpr(typ, 0, 1)},
			TableDef:    &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "key", Typ: typ}, {Name: "other", Typ: typ}}},
			Stats:       &planpb.Stats{Outcnt: rows, TableCnt: rows}}
	}
	join := &planpb.Node{NodeId: 2, NodeType: planpb.Node_JOIN, JoinType: joinType, IsRightJoin: right,
		Children: []int32{0, 1}, OnList: []*planpb.Expr{makeRuntimeFilterTestEq(typ, 0, 1, 0, 0)},
		ProjectList: []*planpb.Expr{GetColExpr(typ, 0, 0)},
		Stats:       &planpb.Stats{Outcnt: 1000, HashmapStats: &planpb.HashMapStats{HashmapSize: 1000}}}
	return &planpb.Query{StmtType: planpb.Query_SELECT, Steps: []int32{2},
		Nodes: []*planpb.Node{scan(0, 100000), scan(1, 1000), join}}
}

// joinDomainTestExpectedPass gives the probe scan an exact IN filter of join 2
// on an ordinary column, which the planner expects to PASS: a unique build of
// 1000 keys against a limit of 100.
func joinDomainTestExpectedPass(q *planpb.Query, typ planpb.Type) {
	q.Nodes[2].Stats.HashmapStats.HashOnPK = true
	q.Nodes[2].RuntimeFilterBuildList = []*planpb.RuntimeFilterSpec{{Tag: 1, UpperLimit: 100, NotOnPk: true, Expr: GetColExpr(typ, -1, 0)}}
	q.Nodes[0].RuntimeFilterProbeList = []*planpb.RuntimeFilterSpec{{Tag: 1, NotOnPk: true, Expr: GetColExpr(typ, 0, 0)}}
}

func joinDomainTestNotEqual(typ planpb.Type, leftPos, rightPos int32) *planpb.Expr {
	return &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_bool), NotNullable: true},
		Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: getFunctionObjRef(function.EncodeOverloadID(int32(function.NOT_EQUAL), 0), "<>"),
			Args: []*planpb.Expr{GetColExpr(typ, 0, leftPos), GetColExpr(typ, 1, rightPos)},
		}},
	}
}

// A probe row whose key is not among the build keys matches nothing, so the
// domain may reject it exactly when the join never outputs an unmatched
// probe row, and only for a key the join matches on alone.
func TestJoinBuildLocalDomainAdmission(t *testing.T) {
	typ := planpb.Type{Id: int32(types.T_int64)}
	narrow := types.New(types.T_decimal64, 1, 0)
	fallible, err := makePlan2CastExpr(context.Background(), GetColExpr(typ, 0, 1), makePlan2Type(&narrow))
	require.NoError(t, err)
	for _, tc := range []struct {
		name     string
		joinType planpb.Node_JoinType
		right    bool
		change   func(*planpb.Query)
		admitted bool
	}{
		{name: "inner", joinType: planpb.Node_INNER, admitted: true},
		{name: "semi", joinType: planpb.Node_SEMI, admitted: true},
		{name: "right semi", joinType: planpb.Node_SEMI, right: true, admitted: true},
		{name: "right anti", joinType: planpb.Node_ANTI, right: true, admitted: true},
		{name: "anti outputs the unmatched probe rows", joinType: planpb.Node_ANTI},
		{name: "left join preserves the probe", joinType: planpb.Node_LEFT},
		{name: "outer join preserves the probe", joinType: planpb.Node_OUTER},
		{name: "mark join reports misses", joinType: planpb.Node_MARK},
		{name: "single join", joinType: planpb.Node_SINGLE, right: true},
		{name: "residual inequality keeps the equality key", joinType: planpb.Node_SEMI, right: true, admitted: true,
			change: func(q *planpb.Query) {
				q.Nodes[2].OnList = append(q.Nodes[2].OnList, joinDomainTestNotEqual(typ, 1, 1))
			}},
		{name: "commuted equality", joinType: planpb.Node_INNER, admitted: true, change: func(q *planpb.Query) {
			a := q.Nodes[2].OnList[0].GetF().Args
			a[0], a[1] = a[1], a[0]
		}},
		{name: "composite key", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			q.Nodes[2].OnList = append(q.Nodes[2].OnList, makeRuntimeFilterTestEq(typ, 0, 1, 1, 1))
		}},
		{name: "computed key", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			q.Nodes[2].OnList[0].GetF().Args[0] = DeepCopyExpr(fallible)
		}},
		{name: "non-integer key", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			for _, arg := range q.Nodes[2].OnList[0].GetF().Args {
				arg.Typ.Id = int32(types.T_varchar)
			}
		}},
		{name: "probe already has a runtime filter", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			// A valid exact filter of this join: only the domain rule refuses it.
			q.Nodes[2].RuntimeFilterBuildList = []*planpb.RuntimeFilterSpec{{Tag: 1, Expr: GetColExpr(typ, -1, 0)}}
			q.Nodes[0].RuntimeFilterProbeList = []*planpb.RuntimeFilterSpec{{Tag: 1, Expr: GetColExpr(typ, 0, 0)}}
		}},
		// The join's own exact filter on an ordinary column, keyed by a unique
		// build of 1000 keys against a limit of 100: HashBuild will PASS it.
		{name: "own runtime filter expected to pass", joinType: planpb.Node_INNER, admitted: true, change: func(q *planpb.Query) {
			joinDomainTestExpectedPass(q, typ)
		}},
		{name: "own runtime filter within its limit", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			joinDomainTestExpectedPass(q, typ)
			q.Nodes[2].RuntimeFilterBuildList[0].UpperLimit = 1000
		}},
		{name: "duplicate build keys may fit the limit", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			joinDomainTestExpectedPass(q, typ)
			q.Nodes[2].Stats.HashmapStats.HashOnPK = false
		}},
		{name: "runtime filter on the primary key", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			joinDomainTestExpectedPass(q, typ)
			q.Nodes[2].RuntimeFilterBuildList[0].NotOnPk = false
		}},
		{name: "point runtime filter", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			joinDomainTestExpectedPass(q, typ)
			q.Nodes[2].RuntimeFilterBuildList[0].UpperLimit = 1
		}},
		{name: "runtime filter of another join", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			joinDomainTestExpectedPass(q, typ)
			q.Nodes[0].RuntimeFilterProbeList[0].Tag = 2
		}},
		{name: "second runtime filter that may filter", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			joinDomainTestExpectedPass(q, typ)
			q.Nodes[0].RuntimeFilterProbeList = append(q.Nodes[0].RuntimeFilterProbeList,
				&planpb.RuntimeFilterSpec{Tag: 2, Expr: GetColExpr(typ, 0, 1), NotOnPk: true})
		}},
		{name: "probe is not a scan", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			filter := &planpb.Node{NodeId: 3, NodeType: planpb.Node_FILTER, Children: []int32{0},
				ProjectList: q.Nodes[0].ProjectList, Stats: q.Nodes[0].Stats}
			q.Nodes = append(q.Nodes, filter)
			q.Nodes[2].Children[0] = 3
		}},
		{name: "total probe predicate", joinType: planpb.Node_INNER, admitted: true, change: func(q *planpb.Query) {
			q.Nodes[0].FilterList = []*planpb.Expr{makePlan2BoolConstExprWithType(true)}
		}},
		{name: "fallible probe predicate must still run", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			q.Nodes[0].FilterList = []*planpb.Expr{DeepCopyExpr(fallible)}
		}},
		{name: "computed probe projection must still run", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			q.Nodes[0].ProjectList = append(q.Nodes[0].ProjectList, DeepCopyExpr(fallible))
		}},
		{name: "probe limit", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			q.Nodes[0].Limit = makePlan2Int64ConstExprWithType(1)
		}},
		{name: "build keys at ten percent of the probe NDV", joinType: planpb.Node_ANTI, right: true, admitted: true, change: func(q *planpb.Query) {
			q.Nodes[2].Stats.HashmapStats.HashmapSize = 10000
		}},
		// The probe NDV estimate can be several times low, so half of it is
		// no reason to refuse: the probe scan stops testing a domain that
		// rejects under a tenth of its rows.
		{name: "build keys reach half of the probe NDV", joinType: planpb.Node_INNER, admitted: true, change: func(q *planpb.Query) {
			q.Nodes[2].Stats.HashmapStats.HashmapSize = 50000
		}},
		{name: "build keys reach nine tenths of the probe NDV", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			q.Nodes[2].Stats.HashmapStats.HashmapSize = 90000
		}},
		// A build estimate above the probe's output is often a default
		// selectivity: the domain is sized for at most its memory cap and
		// gives up if the keys it observes pass too many.
		{name: "build estimate larger than the probe", joinType: planpb.Node_INNER, admitted: true, change: func(q *planpb.Query) {
			q.Nodes[0].Stats.Outcnt = 3000
		}},
		{name: "shared probe", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			q.Nodes[2].Children[1] = 0
		}},
		{name: "correlated query", joinType: planpb.Node_INNER, change: func(q *planpb.Query) {
			q.Correlation = &planpb.CorrelationSpec{}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := joinDomainTestQuery(tc.joinType, tc.right)
			if tc.change != nil {
				tc.change(q)
			}
			before := proto.Clone(q).(*planpb.Query)
			domains := LocalRuntimeFilterDomains(q, func(*planpb.Node, string) float64 { return 100000 })
			require.True(t, proto.Equal(before, q), "analysis changes no join, estimate or wait")
			if !tc.admitted {
				require.Empty(t, domains)
				return
			}
			require.Len(t, domains, 1)
			require.Equal(t, int32(2), domains[0].SourceScanNodeId, "the JOIN is the source")
			require.Equal(t, int32(types.T_int64), domains[0].KeyType)
			require.Len(t, domains[0].Targets, 1)
			target := domains[0].Targets[0]
			require.Equal(t, int32(0), target.ScanNodeId, "only the join's own probe scan")
			require.Equal(t, "key", target.ColumnName)
			require.Equal(t, float64(100000), target.ProbeNdv)
		})
	}
}

// A build that is a filtered primary-key scan already gives its probe a
// scan-sourced domain with the same keys; the join must not add a second.
func TestJoinBuildLocalDomainDefersToScanDomain(t *testing.T) {
	q := joinDomainTestQuery(planpb.Node_INNER, false)
	dim := q.Nodes[1]
	dim.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "key", Names: []string{"key"}}
	dim.FilterList = []*planpb.Expr{makePlan2BoolConstExprWithType(true)}
	dim.Stats.TableCnt = 100000
	domains := LocalRuntimeFilterDomains(q, func(*planpb.Node, string) float64 { return 100000 })
	require.Len(t, domains, 1)
	require.Equal(t, int32(1), domains[0].SourceScanNodeId, "the scan-sourced domain stays")
	require.Equal(t, int32(0), domains[0].Targets[0].ScanNodeId)

	dim.FilterList = nil
	domains = LocalRuntimeFilterDomains(q, func(*planpb.Node, string) float64 { return 100000 })
	require.Len(t, domains, 1)
	require.Equal(t, int32(2), domains[0].SourceScanNodeId, "without it, the join's build is the source")
}

func TestJoinBuildLocalDomainStatsAndValidation(t *testing.T) {
	q := joinDomainTestQuery(planpb.Node_SEMI, true)
	require.Empty(t, LocalRuntimeFilterDomains(q, func(*planpb.Node, string) float64 { return -1 }), "unknown probe NDV")
	q.LocalRuntimeFilterDomains = LocalRuntimeFilterDomains(q, func(*planpb.Node, string) float64 { return 100000 })
	require.Len(t, q.LocalRuntimeFilterDomains, 1)
	require.Len(t, ValidLocalRuntimeFilterDomains(q), 1, "compile revalidates without statistics")

	q.Nodes[2].JoinType, q.Nodes[2].IsRightJoin = planpb.Node_ANTI, false
	require.Empty(t, ValidLocalRuntimeFilterDomains(q), "a hint never authorizes a join that cannot reject")
}

// The final node compaction renumbers nodes; a join-build hint must follow its
// JOIN by identity.
func TestJoinBuildLocalDomainCompaction(t *testing.T) {
	q := joinDomainTestQuery(planpb.Node_INNER, false)
	dead := &planpb.Node{NodeId: 0, NodeType: planpb.Node_PROJECT}
	q.Nodes = append([]*planpb.Node{dead}, q.Nodes...)
	for i, n := range q.Nodes[1:] {
		n.NodeId = int32(i + 1)
	}
	join := q.Nodes[3]
	join.Children = []int32{1, 2}
	q.Steps = []int32{3}
	q.LocalRuntimeFilterDomains = LocalRuntimeFilterDomains(q, func(*planpb.Node, string) float64 { return 100000 })
	require.Len(t, q.LocalRuntimeFilterDomains, 1)
	(&BaseOptimizer{}).pruneUsedNodes(q)
	require.Len(t, q.LocalRuntimeFilterDomains, 1)
	domain := q.LocalRuntimeFilterDomains[0]
	require.Same(t, join, q.Nodes[domain.SourceScanNodeId])
	require.NotEqual(t, int32(3), domain.SourceScanNodeId, "fixture must exercise an actual numbering change")
	require.Equal(t, join.Children[0], domain.Targets[0].ScanNodeId)
}

// tpchSF100Plan optimizes a TPC-H query against SF100-scaled statistics.
func tpchSF100Plan(t *testing.T, name string) *planpb.Query {
	sql, err := os.ReadFile("tpch/" + name + ".sql")
	require.NoError(t, err)
	return tpchSF100PlanSQL(t, string(sql))
}

// tpchSF100PlanSQL plans a query against the TPC-H tables at SF100 sizes.
func tpchSF100PlanSQL(t *testing.T, sql string) *planpb.Query {
	return tpchSF100PlanSQLWithHints(t, sql, "")
}

// tpchSF100PlanSQLWithHints plans sql as tpchSF100PlanSQL does, under the
// given optimizer_hints.
func tpchSF100PlanSQLWithHints(t *testing.T, sql, hints string) *planpb.Query {
	return tpchPlanWithStats(t, sql, hints, tpchSF100Rows(), nil)
}

func tpchSF100Rows() map[string]float64 {
	return map[string]float64{"nation": 25, "part": 20000000, "supplier": 1000000, "partsupp": 80000000,
		"customer": 15000000, "orders": 150000000, "lineitem": 600121500}
}

func tpchPlanWithStats(t *testing.T, sql, hints string, rows, columnNDV map[string]float64) *planpb.Query {
	t.Helper()
	ctx := newTPCHCompilerWithStats(t, hints, rows, columnNDV)
	stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	query, err := NewBaseOptimizer(ctx).Optimize(stmts[0], false, nil)
	require.NoError(t, err)
	return query
}

func newTPCHCompilerWithStats(t *testing.T, hints string, rows, columnNDV map[string]float64) *fixedStatsCompilerContext {
	t.Helper()
	mock := newTestCompiler(t, false)
	if hints != "" {
		mock.SetContext(context.WithValue(mock.GetContext(), defines.OptimizerHints{}, hints))
	}
	cache := NewStatsCache()
	for name, count := range rows {
		table := mock.tables[name]
		require.NotNil(t, table)
		stats := NewStatsInfo()
		stats.TableName, stats.TableCnt = name, count
		stats.AccurateObjectNumber = 1
		stats.BlockNumber = int64(count/8192) + 1
		for _, col := range table.Cols {
			ndv := count
			for suffix, keys := range map[string]float64{"partkey": rows["part"], "suppkey": rows["supplier"],
				"orderkey": rows["orders"], "custkey": rows["customer"], "nationkey": 25} {
				if strings.HasSuffix(col.Name, suffix) {
					ndv = keys
				}
			}
			if override, ok := columnNDV[col.Name]; ok {
				if override == 0 {
					continue // no statistics for this column
				}
				ndv = override
			}
			stats.NdvMap[col.Name] = ndv
			stats.MinValMap[col.Name], stats.MaxValMap[col.Name] = 1, ndv
			stats.DataTypeMap[col.Name] = uint64(col.Typ.Id)
			stats.SizeMap[col.Name] = uint64(count) * 8
		}
		cache.Set(table.TblId, stats)
	}
	return &fixedStatsCompilerContext{statsCacheCompilerContext: &statsCacheCompilerContext{MockCompilerContext: mock, statsCache: cache}}
}

// Q21's semi and anti joins shuffle on l_orderkey and publish no scan
// filter; through the production optimizer, each gets a domain on its own
// lineitem probe scan.
func TestJoinBuildLocalDomainQ21(t *testing.T) {
	q := tpchSF100Plan(t, "q21")
	found := map[string]bool{}
	for _, domain := range q.LocalRuntimeFilterDomains {
		join := q.Nodes[domain.SourceScanNodeId]
		if join.NodeType != planpb.Node_JOIN {
			continue
		}
		require.Len(t, domain.Targets, 1)
		probe := q.Nodes[domain.Targets[0].ScanNodeId]
		require.Equal(t, join.Children[0], domain.Targets[0].ScanNodeId, "a domain targets its join's probe child")
		require.Empty(t, probe.RuntimeFilterProbeList)
		if probe.TableDef.Name == "lineitem" && join.IsRightJoin {
			require.Equal(t, "l_orderkey", domain.Targets[0].ColumnName)
			found[join.JoinType.String()] = true
		}
	}
	require.True(t, found[planpb.Node_SEMI.String()], "the EXISTS join filters l2")
	require.True(t, found[planpb.Node_ANTI.String()], "the NOT EXISTS join filters l3")
}

// asSinkProducerStep makes q's only step the first of two: its root feeds a
// SINK, and the second step reads the stored rows through a SINK_SCAN.
func asSinkProducerStep(q *planpb.Query) {
	root := q.Steps[0]
	sink := int32(len(q.Nodes))
	q.Nodes = append(q.Nodes,
		&planpb.Node{NodeId: sink, NodeType: planpb.Node_SINK, Children: []int32{root}},
		&planpb.Node{NodeId: sink + 1, NodeType: planpb.Node_SINK_SCAN, SourceStep: []int32{0}},
		&planpb.Node{NodeId: sink + 2, NodeType: planpb.Node_PROJECT, Children: []int32{sink + 1}})
	q.Steps = []int32{sink, sink + 2}
}

// Each step's tree is proved on its own. A step that stores its rows keeps
// the domains of the joins below its SINK; a join reading another step's rows
// gets none, as no filter may wait across steps.
func TestLocalRuntimeFilterDomainsPerStep(t *testing.T) {
	ndv := func(*planpb.Node, string) float64 { return 100000 }
	single := LocalRuntimeFilterDomains(joinDomainTestQuery(planpb.Node_INNER, false), ndv)
	require.Len(t, single, 1)

	t.Run("producer step", func(t *testing.T) {
		q := joinDomainTestQuery(planpb.Node_INNER, false)
		asSinkProducerStep(q)
		before := proto.Clone(q).(*planpb.Query)
		domains := LocalRuntimeFilterDomains(q, ndv)
		require.True(t, proto.Equal(before, q), "analysis changes nothing")
		require.Len(t, domains, 1)
		require.True(t, proto.Equal(single[0], domains[0]), "same domain as the single-step plan")
		require.Equal(t, domains, ValidLocalRuntimeFilterDomains(withDomains(q, domains)))
	})
	t.Run("both steps", func(t *testing.T) {
		q := joinDomainTestQuery(planpb.Node_INNER, false)
		asSinkProducerStep(q)
		// The consumer step joins two scans of its own: nodes 6, 7 and 8.
		second := joinDomainTestQuery(planpb.Node_INNER, false)
		base := int32(len(q.Nodes))
		for _, n := range second.Nodes {
			n.NodeId += base
			for i := range n.Children {
				n.Children[i] += base
			}
		}
		q.Nodes = append(q.Nodes, second.Nodes...)
		q.Steps[1] = base + 2
		domains := LocalRuntimeFilterDomains(q, ndv)
		require.Len(t, domains, 2)
		require.Equal(t, []int32{2, base + 2}, []int32{domains[0].SourceScanNodeId, domains[1].SourceScanNodeId})
		require.Equal(t, []int32{0, base}, []int32{domains[0].Targets[0].ScanNodeId, domains[1].Targets[0].ScanNodeId})
	})
	t.Run("join reads another step", func(t *testing.T) {
		q := joinDomainTestQuery(planpb.Node_INNER, false)
		// Step 0 stores dim; the join builds from the stored rows.
		q.Nodes = append(q.Nodes,
			&planpb.Node{NodeId: 3, NodeType: planpb.Node_SINK, Children: []int32{1}},
			&planpb.Node{NodeId: 4, NodeType: planpb.Node_SINK_SCAN, SourceStep: []int32{0},
				ProjectList: q.Nodes[1].ProjectList, Stats: q.Nodes[1].Stats})
		q.Nodes[2].Children[1] = 4
		q.Steps = []int32{3, 2}
		require.Empty(t, LocalRuntimeFilterDomains(q, ndv))
	})
	t.Run("recursive sink", func(t *testing.T) {
		q := joinDomainTestQuery(planpb.Node_INNER, false)
		asSinkProducerStep(q)
		q.Nodes[q.Steps[0]].RecursiveSink = true
		require.Empty(t, LocalRuntimeFilterDomains(q, ndv))
	})
}

func withDomains(q *planpb.Query, domains []*planpb.LocalRuntimeFilterDomain) *planpb.Query {
	q.LocalRuntimeFilterDomains = domains
	return q
}

// A join-build domain is sized for the build rows join ordering estimated
// when the final estimate is lower, and that size survives the derivation
// after folding and a deep copy.
func TestJoinBuildDomainKeepsCapacityRows(t *testing.T) {
	q := joinDomainTestQuery(planpb.Node_INNER, false)
	ndv := func(*planpb.Node, string) float64 { return 100000 }
	builder := &QueryBuilder{qry: q}
	builder.recordCapacityRows(2)
	require.Equal(t, 1000.0, builder.capacityRows[q.Nodes[1]])

	planned := LocalRuntimeFilterDomains(q, ndv)
	require.Len(t, planned, 1)
	builder.sizeJoinBuildDomains(planned)
	require.Zero(t, planned[0].BuildRows, "no capacity above the hashmap size")

	builder.capacityRows[q.Nodes[1]] = 4000
	builder.sizeJoinBuildDomains(planned)
	require.Equal(t, 4000.0, planned[0].BuildRows)

	derived := keepBuildRows(LocalRuntimeFilterDomains(q, ndv), planned)
	require.Equal(t, 4000.0, derived[0].BuildRows, "folding derives the domain again")
	q.LocalRuntimeFilterDomains = derived
	require.Equal(t, 4000.0, DeepCopyQuery(q).LocalRuntimeFilterDomains[0].BuildRows)
	remapLocalRuntimeFilterDomains(q, slices.Clone(q.Nodes))
	require.Len(t, q.LocalRuntimeFilterDomains, 1)
	require.Equal(t, 4000.0, q.LocalRuntimeFilterDomains[0].BuildRows, "renumbering keeps it")
}
