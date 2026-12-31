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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	statspb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func makeRuntimeFilterTestEq(typ planpb.Type, leftTag, rightTag, leftPos, rightPos int32) *planpb.Expr {
	return makeRuntimeFilterTestEqTypes(typ, typ, leftTag, rightTag, leftPos, rightPos)
}

func makeRuntimeFilterTestEqTypes(
	leftType, rightType planpb.Type,
	leftTag, rightTag, leftPos, rightPos int32,
) *planpb.Expr {
	return planpb.NewFunctionExpr(planpb.Type{Id: int32(types.T_bool), NotNullable: true}, getFunctionObjRef(function.EncodeOverloadID(int32(function.EQUAL), 0), "="), []*planpb.Expr{
		GetColExpr(leftType, leftTag, leftPos),
		GetColExpr(rightType, rightTag, rightPos),
	})
}

func makeMixedSideRuntimeFilterResidual(typ planpb.Type, leftTag, rightTag int32) *planpb.Expr {
	mixedArg := planpb.NewFunctionExpr(typ, getFunctionObjRef(function.EncodeOverloadID(int32(function.PLUS), 0), "+"), []*planpb.Expr{
		GetColExpr(typ, leftTag, 0),
		GetColExpr(typ, rightTag, 0),
	})
	return planpb.NewFunctionExpr(
		planpb.Type{Id: int32(types.T_bool), NotNullable: true},
		getFunctionObjRef(function.EncodeOverloadID(int32(function.EQUAL), 0), "="),
		[]*planpb.Expr{mixedArg, GetColExpr(typ, rightTag, 0)},
	)
}

func newRuntimeFilterSingleTestBuilder(t testing.TB, rightSingle bool) *QueryBuilder {
	pkType := planpb.Type{Id: int32(types.T_int64), NotNullable: true}
	return &QueryBuilder{
		compCtx: newTestCompiler(t, true),
		qry: &planpb.Query{Nodes: []*planpb.Node{
			{
				NodeType:    planpb.Node_TABLE_SCAN,
				NodeId:      0,
				BindingTags: []int32{1},
				TableDef: &planpb.TableDef{
					Name:          "discardable_probe",
					Cols:          []*planpb.ColDef{{Name: "id", Typ: pkType}},
					Name2ColIndex: map[string]int32{"id": 0},
					Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				},
				Stats: &planpb.Stats{Cost: 1_000_000, Outcnt: 1_000_000, TableCnt: 1_000_000, BlockNum: 123},
			},
			{
				NodeType:    planpb.Node_TABLE_SCAN,
				NodeId:      1,
				BindingTags: []int32{2},
				TableDef: &planpb.TableDef{
					Name:          "preserved_build",
					Cols:          []*planpb.ColDef{{Name: "id", Typ: pkType}},
					Name2ColIndex: map[string]int32{"id": 0},
					Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				},
				Stats: &planpb.Stats{Cost: 3, Outcnt: 3, TableCnt: 3, BlockNum: 1, Selectivity: 1},
			},
			{
				NodeType:    planpb.Node_JOIN,
				NodeId:      2,
				Children:    []int32{0, 1},
				JoinType:    planpb.Node_SINGLE,
				IsRightJoin: rightSingle,
				OnList:      []*planpb.Expr{makeRuntimeFilterTestEq(pkType, 1, 2, 0, 0)},
				Stats: &planpb.Stats{HashmapStats: &planpb.HashMapStats{
					HashmapSize: 3,
					HashOnPK:    true,
				}},
			},
		}},
	}
}

func configureRuntimeFilterCompositePK(builder *QueryBuilder) (*planpb.Node, *planpb.Node) {
	probe := builder.qry.Nodes[0]
	build := builder.qry.Nodes[1]
	pkType := probe.TableDef.Cols[0].Typ
	cpType := planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen, NotNullable: true}
	probe.TableDef.Cols = []*planpb.ColDef{
		{Name: "a", Typ: pkType},
		{Name: "b", Typ: pkType},
		{Name: catalog.CPrimaryKeyColName, Typ: cpType},
	}
	probe.TableDef.Name2ColIndex = map[string]int32{"a": 0, "b": 1, catalog.CPrimaryKeyColName: 2}
	probe.TableDef.Pkey = &planpb.PrimaryKeyDef{
		PkeyColName: catalog.CPrimaryKeyColName,
		Names:       []string{"a", "b"},
	}
	build.TableDef.Cols = []*planpb.ColDef{{Name: "a", Typ: pkType}, {Name: "b", Typ: pkType}}
	build.TableDef.Name2ColIndex = map[string]int32{"a": 0, "b": 1}
	build.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}}
	builder.qry.Nodes[2].OnList = []*planpb.Expr{
		makeRuntimeFilterTestEq(pkType, 1, 2, 0, 0),
		makeRuntimeFilterTestEq(pkType, 1, 2, 1, 1),
	}
	return probe, build
}

func TestCompositeLeadingColumnRuntimeFilter(t *testing.T) {
	// Use a small configured budget to test the boundary without large data or
	// inventing statistics for an actual table. Restore the shared mock runtime.

	setPlanTestGlobalVariable(t, "", "runtime_filter_limit_in", int64(3))

	tests := []struct {
		name   string
		mutate func(*QueryBuilder)
		want   bool
	}{
		{name: "leading component at ordinary-column budget", want: true},
		{name: "below ordinary-column budget", want: true, mutate: func(b *QueryBuilder) {
			b.qry.Nodes[2].Stats.HashmapStats.HashmapSize = 2
		}},
		{name: "above ordinary-column budget", mutate: func(b *QueryBuilder) {
			b.qry.Nodes[2].Stats.HashmapStats.HashmapSize = 4
		}},
		{name: "right semi retains distributed placement", mutate: func(b *QueryBuilder) {
			b.qry.Nodes[2].JoinType = planpb.Node_SEMI
			b.qry.Nodes[2].IsRightJoin = true
		}},
		{name: "fallible scan predicate is not truncated", mutate: func(b *QueryBuilder) {
			b.qry.Nodes[0].FilterList = []*planpb.Expr{
				makeMixedSideRuntimeFilterResidual(b.qry.Nodes[0].TableDef.Cols[0].Typ, 1, 1),
			}
		}},
		{name: "nonleading component retains cost gate", mutate: func(b *QueryBuilder) {
			col := b.qry.Nodes[2].OnList[0].GetF().Args[0].GetCol()
			col.ColPos, col.Name = 1, "b"
		}},
		{name: "unselective build retains cost gate", mutate: func(b *QueryBuilder) {
			b.qry.Nodes[2].Stats.HashmapStats.HashmapSize = 100
		}},
		{name: "incompatible equality representation", mutate: func(b *QueryBuilder) {
			b.qry.Nodes[2].OnList[0].GetF().Args[1].Typ.Id = int32(types.T_uint64)
		}},
		{name: "disabled by optimizer hint", mutate: func(b *QueryBuilder) {
			b.optimizerHints = &OptimizerHints{runtimeFilter: 1}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := newRuntimeFilterSingleTestBuilder(t, false)
			probe, _ := configureRuntimeFilterCompositePK(builder)
			join := builder.qry.Nodes[2]
			join.JoinType = planpb.Node_INNER
			join.OnList = join.OnList[:1]
			join.OnList[0].GetF().Args[0].GetCol().Name = "a"
			if test.mutate != nil {
				test.mutate(builder)
			}
			builder.generateRuntimeFilters(2)
			if !test.want {
				require.Empty(t, join.RuntimeFilterBuildList)
				require.Empty(t, probe.RuntimeFilterProbeList)
				return
			}
			require.Len(t, join.RuntimeFilterBuildList, 1)
			require.Len(t, probe.RuntimeFilterProbeList, 1)
			buildSpec, probeSpec := join.RuntimeFilterBuildList[0], probe.RuntimeFilterProbeList[0]
			require.Equal(t, buildSpec.Tag, probeSpec.Tag)
			require.True(t, probeSpec.NotOnPk, "a component must not use full primary-key lookup")
			require.True(t, buildSpec.NotOnPk)
			require.False(t, probeSpec.MatchPrefix)
			require.Equal(t, int32(0), probeSpec.Expr.GetCol().ColPos)
			require.Equal(t, int32(types.T_int64), probeSpec.Expr.Typ.Id)
			require.Equal(t, planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1, buildSpec.KeyEncoding)
			require.Equal(t, int32(3), buildSpec.UpperLimit)
		})
	}
}

func TestCompositeRuntimeFilterResolvesHiddenKeyBeforeAdmission(t *testing.T) {
	builder := newRuntimeFilterSingleTestBuilder(t, false)
	probe, build := configureRuntimeFilterCompositePK(builder)
	builder.compCtx = &statsCacheCompilerContext{
		MockCompilerContext: builder.compCtx.(*MockCompilerContext),
		statsCache:          NewStatsCache(),
	}
	builder.tag2Table = map[int32]*TableDef{1: probe.TableDef, 2: build.TableDef}
	join := builder.qry.Nodes[2]
	join.JoinType = planpb.Node_INNER
	keyType := probe.TableDef.Cols[2].Typ
	build.TableDef.Cols[0].Typ = keyType
	join.OnList = []*planpb.Expr{makeRuntimeFilterTestEq(keyType, 1, 2, 2, 0)}
	// Resolving NDV also supplies the initially absent column name. This is
	// the full serialized key, not a component subject to the new admission.
	probe.FilterList = []*planpb.Expr{makeMixedSideRuntimeFilterResidual(probe.TableDef.Cols[0].Typ, 1, 1)}
	builder.generateRuntimeFilters(2)
	require.Equal(t, catalog.CPrimaryKeyColName, join.OnList[0].GetF().Args[0].GetCol().Name)
	require.Len(t, join.RuntimeFilterBuildList, 1)
	require.Len(t, probe.RuntimeFilterProbeList, 1)
	require.False(t, probe.RuntimeFilterProbeList[0].NotOnPk)
	require.Equal(t, GetInFilterCardLimitOnPK(builder.compCtx.GetProcess().GetService(), probe.Stats.TableCnt), join.RuntimeFilterBuildList[0].UpperLimit)
}

func TestRightSingleRuntimeFilterSemanticAndDeliveryContract(t *testing.T) {
	t.Run("right single filters only the discardable probe and is colocated", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		probeStatsBefore := DeepCopyStats(builder.qry.Nodes[0].Stats)

		builder.generateRuntimeFilters(2)
		builder.forceJoinOnOneCN(2, false)

		join := builder.qry.Nodes[2]
		probe := builder.qry.Nodes[0]
		build := builder.qry.Nodes[1]
		require.Len(t, join.RuntimeFilterBuildList, 1)
		require.Len(t, probe.RuntimeFilterProbeList, 1)
		require.Equal(t, join.RuntimeFilterBuildList[0].Tag, probe.RuntimeFilterProbeList[0].Tag)
		require.Empty(t, build.RuntimeFilterProbeList)
		require.True(t, probe.Stats.ForceOneCN)
		require.True(t, build.Stats.ForceOneCN)
		require.Equal(t, probeStatsBefore.Cost, probe.Stats.Cost)
		require.Equal(t, probeStatsBefore.Outcnt, probe.Stats.Outcnt)
		require.Equal(t, probeStatsBefore.BlockNum, probe.Stats.BlockNum)
	})

	t.Run("left single preserves unmatched probe rows", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, false)
		builder.generateRuntimeFilters(2)
		builder.forceJoinOnOneCN(2, false)

		require.Empty(t, builder.qry.Nodes[2].RuntimeFilterBuildList)
		require.Empty(t, builder.qry.Nodes[0].RuntimeFilterProbeList)
		require.False(t, builder.qry.Nodes[0].Stats.ForceOneCN)
	})

	t.Run("residual condition remains on the join", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		builder.qry.Nodes[2].OnList = append(builder.qry.Nodes[2].OnList, MakeFalseExpr())

		builder.generateRuntimeFilters(2)

		require.Len(t, builder.qry.Nodes[2].RuntimeFilterBuildList, 1)
		require.Len(t, builder.qry.Nodes[2].OnList, 2)
		require.True(t, IsFalseExpr(builder.qry.Nodes[2].OnList[1]))
	})

	t.Run("mixed-side equality remains residual and is not used as an RF key", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		pkType := builder.qry.Nodes[0].TableDef.Cols[0].Typ
		mixed := makeMixedSideRuntimeFilterResidual(pkType, 1, 2)
		builder.qry.Nodes[2].OnList = append(builder.qry.Nodes[2].OnList, mixed)

		builder.generateRuntimeFilters(2)

		require.Len(t, builder.qry.Nodes[2].RuntimeFilterBuildList, 1)
		require.Len(t, builder.qry.Nodes[2].OnList, 2)
		require.Same(t, mixed, builder.qry.Nodes[2].OnList[1])
	})
}

func TestIrregularDeleteRuntimeFilterFinalizesAfterShufflePlacement(t *testing.T) {
	t.Run("broadcast keeps producer and scan colocated", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, false)
		builder.qry.Steps = []int32{2}
		join, scan := builder.qry.Nodes[2], builder.qry.Nodes[0]
		join.JoinType = planpb.Node_INNER
		join.RuntimeFilterBuildList = []*planpb.RuntimeFilterSpec{{Tag: 42, Expr: GetColExpr(scan.TableDef.Cols[0].Typ, 2, 0)}}
		scan.RuntimeFilterProbeList = []*planpb.RuntimeFilterSpec{{Tag: 42, Expr: GetColExpr(scan.TableDef.Cols[0].Typ, 1, 0)}}
		builder.irregularDeleteRuntimeFilters = []irregularDeleteRuntimeFilter{{scanID: 0, joinID: 2, tag: 42}}

		builder.forceJoinOnOneCN(2, false)
		builder.finalizeIrregularDeleteRuntimeFilters()

		require.True(t, scan.Stats.ForceOneCN)
		require.Len(t, scan.RuntimeFilterProbeList, 1)
		require.Len(t, join.RuntimeFilterBuildList, 1)
		require.NotEqual(t, ExecTypeAP_MULTICN, GetExecType(builder.qry, false, false))
	})

	t.Run("shuffle replaces scan filter with shuffle dependency", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, false)
		join, scan := builder.qry.Nodes[2], builder.qry.Nodes[0]
		join.JoinType = planpb.Node_INNER
		join.Stats.HashmapStats.Shuffle = true
		join.RuntimeFilterBuildList = []*planpb.RuntimeFilterSpec{{Tag: 42}}
		scan.RuntimeFilterProbeList = []*planpb.RuntimeFilterSpec{{Tag: 42}}
		builder.irregularDeleteRuntimeFilters = []irregularDeleteRuntimeFilter{{scanID: 0, joinID: 2, tag: 42}}

		builder.forceJoinOnOneCN(2, false)
		builder.finalizeIrregularDeleteRuntimeFilters()
		builder.generateRuntimeFilters(2)

		require.Empty(t, scan.RuntimeFilterProbeList)
		require.Len(t, join.RuntimeFilterBuildList, 1)
		require.NotEqual(t, int32(42), join.RuntimeFilterBuildList[0].Tag)
		require.Len(t, join.RuntimeFilterProbeList, 1)
		require.Equal(t, join.RuntimeFilterBuildList[0].Tag, join.RuntimeFilterProbeList[0].Tag)
	})

	t.Run("forced multi-CN drops the scan consumer", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, false)
		join, scan := builder.qry.Nodes[2], builder.qry.Nodes[0]
		join.JoinType = planpb.Node_INNER
		join.RuntimeFilterBuildList = []*planpb.RuntimeFilterSpec{{Tag: 42}}
		scan.RuntimeFilterProbeList = []*planpb.RuntimeFilterSpec{{Tag: 42}}
		builder.irregularDeleteRuntimeFilters = []irregularDeleteRuntimeFilter{{scanID: 0, joinID: 2, tag: 42}}
		builder.optimizerHints = &OptimizerHints{forceOneCN: 1}

		builder.finalizeIrregularDeleteRuntimeFilters()

		require.Empty(t, scan.RuntimeFilterProbeList)
		require.Len(t, join.RuntimeFilterBuildList, 1)
		require.False(t, scan.Stats.ForceOneCN)
		require.Nil(t, join.RuntimeFilterBuildList[0].Expr)
		require.Nil(t, join.RuntimeFilterBuildList[0].BuildExpr)
	})

	t.Run("global force multi-CN drops the scan consumer", func(t *testing.T) {
		old := GetForceScanOnMultiCN()
		SetForceScanOnMultiCN(true)
		t.Cleanup(func() { SetForceScanOnMultiCN(old) })

		builder := newRuntimeFilterSingleTestBuilder(t, false)
		join, scan := builder.qry.Nodes[2], builder.qry.Nodes[0]
		join.JoinType = planpb.Node_INNER
		join.RuntimeFilterBuildList = []*planpb.RuntimeFilterSpec{{Tag: 42}}
		scan.RuntimeFilterProbeList = []*planpb.RuntimeFilterSpec{{Tag: 42}}
		builder.irregularDeleteRuntimeFilters = []irregularDeleteRuntimeFilter{{scanID: 0, joinID: 2, tag: 42}}

		builder.forceJoinOnOneCN(2, false)
		builder.finalizeIrregularDeleteRuntimeFilters()

		require.Empty(t, scan.RuntimeFilterProbeList)
		require.Len(t, join.RuntimeFilterBuildList, 1)
		require.False(t, scan.Stats.ForceOneCN)
		require.Equal(t, ExecTypeAP_MULTICN, GetExecType(builder.qry, false, false))
	})
}

func TestIrregularDeleteRuntimeFilterDropsLocalConsumerForDistributedIVF(t *testing.T) {
	query := requiredIVFPlacementPlan()
	// Put the exact filter on an INDEX-local scan. That scan may be scheduled
	// locally while the surrounding scalar PRE still requires multiple CNs.
	const tag int32 = 42
	localScan := &planpb.Node{
		NodeId: 5, NodeType: planpb.Node_TABLE_SCAN,
		ObjRef: query.Nodes[0].ObjRef, TableDef: query.Nodes[0].TableDef,
		ProjectList: query.Nodes[0].ProjectList, Stats: &planpb.Stats{},
		RuntimeFilterProbeList: []*planpb.RuntimeFilterSpec{{Tag: tag}},
	}
	indexJoin := &planpb.Node{
		NodeId: 6, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INDEX,
		Children: []int32{0, 5}, OnList: query.Nodes[4].OnList,
		ProjectList: query.Nodes[4].ProjectList, Stats: &planpb.Stats{},
		RuntimeFilterBuildList: []*planpb.RuntimeFilterSpec{{Tag: tag}},
	}
	query.Nodes = append(query.Nodes, localScan, indexJoin)
	query.Nodes[4].Children[0] = 6
	localScan.Stats.ForceOneCN = true
	_, _, localScans, eligible := RequiredIVFPlacement(query)
	require.True(t, eligible)
	require.Contains(t, localScans, int32(5))
	require.Equal(t, ExecTypeAP_MULTICN, GetExecType(query, false, false))
	localScan.Stats.ForceOneCN = false

	builder := &QueryBuilder{qry: query, irregularDeleteRuntimeFilters: []irregularDeleteRuntimeFilter{
		{scanID: 5, joinID: 6, tag: tag},
	}}
	builder.finalizeIrregularDeleteRuntimeFilters()

	require.Empty(t, localScan.RuntimeFilterProbeList)
	require.Len(t, indexJoin.RuntimeFilterBuildList, 1)
	require.Equal(t, tag, indexJoin.RuntimeFilterBuildList[0].Tag)
	require.Nil(t, indexJoin.RuntimeFilterBuildList[0].Expr)
	require.False(t, localScan.Stats.ForceOneCN)
}

func TestScalarPredicateRuntimeFilterPreservesSinglePosition(t *testing.T) {
	logicPlan := mustPlanSQL(t, `
		select n.n_name
		from tpch.nation n join tpch.region r
			on n.n_regionkey = r.r_regionkey
		where n.n_nationkey = (
			select n2.n_nationkey
			from tpch.nation n2
			where n2.n_name = 'FRANCE'
		)`)

	query := logicPlan.GetQuery()
	require.NotNil(t, query)
	var single *planpb.Node
	for _, node := range query.Nodes {
		if node.NodeType == planpb.Node_JOIN &&
			node.JoinType == planpb.Node_SINGLE &&
			len(node.OnList) == 0 && len(node.RuntimeFilterBuildList) == 1 {
			single = node
			break
		}
	}
	require.NotNil(t, single)
	require.Equal(t, int32(1), single.RuntimeFilterBuildList[0].UpperLimit)
	require.True(t, single.RuntimeFilterBuildList[0].ScalarPredicate)

	outerScans := make(map[string]*planpb.Node)
	var visit func(int32)
	visit = func(nodeID int32) {
		node := query.Nodes[nodeID]
		if node.NodeType == planpb.Node_TABLE_SCAN && node.TableDef != nil {
			outerScans[node.TableDef.Name] = node
		}
		for _, childID := range node.Children {
			visit(childID)
		}
	}
	visit(single.Children[0])
	require.Contains(t, outerScans, "nation")
	require.Contains(t, outerScans, "region",
		"SINGLE must stay above the row-eliminating outer join")
	require.Len(t, outerScans["nation"].RuntimeFilterProbeList, 1)
	require.Equal(t, single.RuntimeFilterBuildList[0].Tag,
		outerScans["nation"].RuntimeFilterProbeList[0].Tag)
}

func TestScalarPredicateRuntimeFilterProtocolGate(t *testing.T) {
	optimizer := newTestOptimizer(t)
	ctx := optimizer.CurrentContext()

	build := func(version int64) *planpb.Query {
		setPlanTestGlobalVariable(t, ctx.GetProcess().GetService(), moruntime.MOProtocolVersion, version)
		logicPlan := mustPlan(t, optimizer, `
			select n.n_name from tpch.nation n
			where n.n_regionkey = (
				select r.r_regionkey from tpch.region r where r.r_name = 'EUROPE'
			)`)
		return logicPlan.GetQuery()
	}
	hasScalarFilter := func(query *planpb.Query) bool {
		for _, node := range query.Nodes {
			for _, spec := range node.RuntimeFilterBuildList {
				if spec.ScalarPredicate {
					return true
				}
			}
		}
		return false
	}

	require.False(t, hasScalarFilter(build(defines.MORPCVersion42)),
		"an older participant would decode the optional field as false")
	require.True(t, hasScalarFilter(build(defines.MORPCVersion43)))
	setPlanTestGlobalVariable(t, ctx.GetProcess().GetService(), "optimizer_hints", "subqueryPredicatePlanning=1")
	require.False(t, hasScalarFilter(build(defines.MORPCVersion43)),
		"the cohort rollback must retain the historical plan")
}

func TestCorrelatedScalarPredicateDoesNotCreateRuntimeFilter(t *testing.T) {
	logicPlan := mustPlanSQL(t, `
		select n.n_name from tpch.nation n
		where n.n_regionkey = (
			select r.r_regionkey from tpch.region r
			where r.r_name = n.n_name
		)`)

	foundCorrelatedSingle := false
	for _, node := range logicPlan.GetQuery().Nodes {
		if node.NodeType != planpb.Node_JOIN || node.JoinType != planpb.Node_SINGLE ||
			len(node.OnList) == 0 {
			continue
		}
		foundCorrelatedSingle = true
		for _, spec := range node.RuntimeFilterBuildList {
			require.False(t, spec.ScalarPredicate,
				"a correlated SINGLE must not publish an uncorrelated scalar filter")
		}
	}
	require.True(t, foundCorrelatedSingle)
}

func TestScalarRuntimeFilterScanColumnStopsAtSemanticBarriers(t *testing.T) {
	typ := planpb.Type{Id: int32(types.T_int64)}
	tests := []struct {
		name        string
		nodeType    planpb.Node_NodeType
		joinType    planpb.Node_JoinType
		childPos    int32
		rightJoin   bool
		shuffle     bool
		unsafeOn    bool
		unsafeScan  bool
		unsafePeer  bool
		unboundPeer bool
		wantProbe   bool
	}{
		{name: "inner left", nodeType: planpb.Node_JOIN, joinType: planpb.Node_INNER, wantProbe: true},
		{name: "shuffled inner lineage", nodeType: planpb.Node_JOIN, joinType: planpb.Node_INNER, shuffle: true, wantProbe: true},
		{name: "inner build side with safe unbound scan peer", nodeType: planpb.Node_JOIN, joinType: planpb.Node_INNER, childPos: 1, unboundPeer: true, wantProbe: true},
		{name: "inner build side with fallible peer", nodeType: planpb.Node_JOIN, joinType: planpb.Node_INNER, childPos: 1, unsafePeer: true},
		{name: "semi preserved side", nodeType: planpb.Node_JOIN, joinType: planpb.Node_SEMI, wantProbe: true},
		{name: "semi build side", nodeType: planpb.Node_JOIN, joinType: planpb.Node_SEMI, childPos: 1},
		{name: "right semi physical build side", nodeType: planpb.Node_JOIN, joinType: planpb.Node_SEMI, rightJoin: true},
		{name: "anti preserved side", nodeType: planpb.Node_JOIN, joinType: planpb.Node_ANTI, wantProbe: true},
		{name: "right anti physical build side", nodeType: planpb.Node_JOIN, joinType: planpb.Node_ANTI, rightJoin: true},
		{name: "outer join", nodeType: planpb.Node_JOIN, joinType: planpb.Node_LEFT},
		{name: "nested single", nodeType: planpb.Node_JOIN, joinType: planpb.Node_SINGLE},
		{name: "unproven join condition", nodeType: planpb.Node_JOIN, joinType: planpb.Node_INNER, unsafeOn: true},
		{name: "unproven scan predicate", nodeType: planpb.Node_JOIN, joinType: planpb.Node_INNER, unsafeScan: true},
		{name: "projection", nodeType: planpb.Node_PROJECT},
		{name: "window", nodeType: planpb.Node_WINDOW},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			children := []int32{0}
			if tc.nodeType == planpb.Node_JOIN {
				children = []int32{0, 1}
			}
			builder := &QueryBuilder{qry: &planpb.Query{Nodes: []*planpb.Node{
				{
					NodeType:    planpb.Node_TABLE_SCAN,
					ProjectList: []*planpb.Expr{GetColExpr(typ, 10, 0)},
					BindingTags: []int32{10},
					TableDef:    &planpb.TableDef{Cols: []*planpb.ColDef{{Typ: typ}}},
				},
				{
					NodeType:    planpb.Node_TABLE_SCAN,
					ProjectList: []*planpb.Expr{GetColExpr(typ, 11, 0)},
					BindingTags: []int32{11},
					TableDef:    &planpb.TableDef{Cols: []*planpb.ColDef{{Typ: typ}}},
				},
				{
					NodeType:    tc.nodeType,
					JoinType:    tc.joinType,
					IsRightJoin: tc.rightJoin,
					Children:    children,
					ProjectList: []*planpb.Expr{GetColExpr(typ, tc.childPos, 0)},
					Stats: &planpb.Stats{HashmapStats: &planpb.HashMapStats{
						Shuffle: tc.shuffle,
					}},
				},
			}}}
			unsafePredicate := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_bool)}}
			if tc.unsafeOn {
				builder.qry.Nodes[2].OnList = []*planpb.Expr{unsafePredicate}
			}
			if tc.unsafeScan {
				builder.qry.Nodes[0].FilterList = []*planpb.Expr{unsafePredicate}
			}
			if tc.unsafePeer {
				builder.qry.Nodes[0].ProjectList = []*planpb.Expr{unsafePredicate}
			}
			if tc.unboundPeer {
				builder.qry.Nodes[0].BindingTags = nil
			}

			_, _, ok := builder.scalarRuntimeFilterScanColumn(
				2, 0, make(map[[2]int32]bool))
			require.Equal(t, tc.wantProbe, ok)
		})
	}
}

func TestSubqueryPredicatePlanningOptimizerHint(t *testing.T) {
	builder := &QueryBuilder{}
	require.False(t, builder.subqueryPredicatePlanningDisabled())
	handleOptimizerHints("subqueryPredicatePlanning=1", builder)
	require.True(t, builder.subqueryPredicatePlanningDisabled())
	handleOptimizerHints("subqueryPredicatePlanning=0", builder)
	require.False(t, builder.subqueryPredicatePlanningDisabled())
}

func TestFloatRuntimeFilterUsesOnlySoundEncoding(t *testing.T) {
	setPlanTestGlobalVariable(t, "", moruntime.MOProtocolVersion, defines.MORPCVersion8)

	tests := []struct {
		name     string
		typ      planpb.Type
		want     bool
		encoding planpb.RuntimeFilterKeyEncoding
	}{
		{
			name: "scaled FLOAT32 is omitted",
			typ:  planpb.Type{Id: int32(types.T_float32), Width: 5, Scale: 2},
		},
		{
			name:     "unscaled FLOAT32 closes signed zero",
			typ:      planpb.Type{Id: int32(types.T_float32)},
			want:     true,
			encoding: planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_FLOAT_ZERO_CLOSED_V1,
		},
		{
			name:     "FLOAT64 closes signed zero",
			typ:      planpb.Type{Id: int32(types.T_float64)},
			want:     true,
			encoding: planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_FLOAT_ZERO_CLOSED_V1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := newRuntimeFilterSingleTestBuilder(t, true)
			builder.qry.Nodes[0].TableDef.Cols[0].Typ = test.typ
			builder.qry.Nodes[1].TableDef.Cols[0].Typ = test.typ
			builder.qry.Nodes[2].OnList = []*planpb.Expr{
				makeRuntimeFilterTestEq(test.typ, 1, 2, 0, 0),
			}

			builder.generateRuntimeFilters(2)

			if !test.want {
				require.Empty(t, builder.qry.Nodes[2].RuntimeFilterBuildList)
				require.Empty(t, builder.qry.Nodes[0].RuntimeFilterProbeList)
				return
			}
			require.Len(t, builder.qry.Nodes[2].RuntimeFilterBuildList, 1)
			require.Len(t, builder.qry.Nodes[0].RuntimeFilterProbeList, 1)
			require.Equal(t, test.encoding,
				builder.qry.Nodes[2].RuntimeFilterBuildList[0].KeyEncoding)
			require.Equal(t, test.typ,
				*builder.qry.Nodes[2].RuntimeFilterBuildList[0].ProbeType)
		})
	}

	t.Run("different decimal scales", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		probeType := planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2}
		buildType := planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 3}
		builder.qry.Nodes[0].TableDef.Cols[0].Typ = probeType
		builder.qry.Nodes[1].TableDef.Cols[0].Typ = buildType
		builder.qry.Nodes[2].OnList = []*planpb.Expr{
			makeRuntimeFilterTestEqTypes(probeType, buildType, 1, 2, 0, 0),
		}
		require.True(t, isEquiCond(builder.qry.Nodes[2].OnList[0],
			map[int32]bool{1: true}, map[int32]bool{2: true}))

		builder.generateRuntimeFilters(2)

		require.Empty(t, builder.qry.Nodes[2].RuntimeFilterBuildList)
		require.Empty(t, builder.qry.Nodes[0].RuntimeFilterProbeList)
	})

	t.Run("same decimal scale carries explicit raw pair contract", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		decimalType := planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 3}
		builder.qry.Nodes[0].TableDef.Cols[0].Typ = decimalType
		builder.qry.Nodes[1].TableDef.Cols[0].Typ = decimalType
		builder.qry.Nodes[2].OnList = []*planpb.Expr{
			makeRuntimeFilterTestEq(decimalType, 1, 2, 0, 0),
		}

		builder.generateRuntimeFilters(2)

		require.Len(t, builder.qry.Nodes[2].RuntimeFilterBuildList, 1)
		spec := builder.qry.Nodes[2].RuntimeFilterBuildList[0]
		require.Equal(t, planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
			spec.KeyEncoding)
		require.NotNil(t, spec.ProbeType)
		require.Equal(t, decimalType, *spec.ProbeType)
		require.Nil(t, spec.Expr)
		require.Equal(t, decimalType, spec.BuildExpr.Typ)
	})

	t.Run("different varchar widths remain raw-compatible", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		probeType := planpb.Type{Id: int32(types.T_varchar), Width: 10}
		buildType := planpb.Type{Id: int32(types.T_varchar), Width: 20}
		builder.qry.Nodes[0].TableDef.Cols[0].Typ = probeType
		builder.qry.Nodes[1].TableDef.Cols[0].Typ = buildType
		builder.qry.Nodes[2].OnList = []*planpb.Expr{
			makeRuntimeFilterTestEqTypes(probeType, buildType, 1, 2, 0, 0),
		}

		builder.generateRuntimeFilters(2)

		require.Len(t, builder.qry.Nodes[2].RuntimeFilterBuildList, 1)
		require.Len(t, builder.qry.Nodes[0].RuntimeFilterProbeList, 1)
		spec := builder.qry.Nodes[2].RuntimeFilterBuildList[0]
		require.Equal(t, planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
			spec.KeyEncoding)
		require.Equal(t, probeType, *spec.ProbeType)
		require.Nil(t, spec.Expr)
		require.Equal(t, buildType, spec.BuildExpr.Typ)
	})

	t.Run("float closure follows the deployment rollout gate", func(t *testing.T) {
		build := func(version int64) *QueryBuilder {
			builder := newRuntimeFilterSingleTestBuilder(t, true)
			floatType := planpb.Type{Id: int32(types.T_float64)}
			builder.qry.Nodes[0].TableDef.Cols[0].Typ = floatType
			builder.qry.Nodes[1].TableDef.Cols[0].Typ = floatType
			builder.qry.Nodes[2].OnList = []*planpb.Expr{
				makeRuntimeFilterTestEq(floatType, 1, 2, 0, 0),
			}
			sid := builder.compCtx.GetProcess().GetService()
			setPlanTestGlobalVariable(t, sid, moruntime.MOProtocolVersion, version)
			builder.generateRuntimeFilters(2)
			return builder
		}

		gateV7 := build(defines.MORPCVersion7)
		require.Empty(t, gateV7.qry.Nodes[2].RuntimeFilterBuildList)
		require.Empty(t, gateV7.qry.Nodes[0].RuntimeFilterProbeList)

		gateV8 := build(defines.MORPCVersion8)
		require.Len(t, gateV8.qry.Nodes[2].RuntimeFilterBuildList, 1)
		require.Equal(t,
			planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_FLOAT_ZERO_CLOSED_V1,
			gateV8.qry.Nodes[2].RuntimeFilterBuildList[0].KeyEncoding)

		loweredGate := build(defines.MORPCVersion7)
		require.Empty(t, loweredGate.qry.Nodes[2].RuntimeFilterBuildList)
		require.Empty(t, loweredGate.qry.Nodes[0].RuntimeFilterProbeList)
	})

	t.Run("raw contract remains enabled below the rollout gate", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		sid := builder.compCtx.GetProcess().GetService()

		typ := planpb.Type{Id: int32(types.T_int64)}
		probeExpr := GetColExpr(typ, 1, 0)
		buildExpr := GetColExpr(typ, -1, 0)

		setPlanTestGlobalVariable(t, sid, moruntime.MOProtocolVersion, defines.MORPCVersion7)
		_, preRollout, ok := builder.makeExactRuntimeFilterPair(
			1, false, 100, probeExpr, buildExpr, false)
		require.True(t, ok)
		require.Equal(t,
			planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
			preRollout.KeyEncoding)
		require.NotNil(t, preRollout.Expr)
		require.NotNil(t, preRollout.BuildExpr)
		require.True(t,
			exprStructuralEqual(preRollout.Expr, preRollout.BuildExpr))

		setPlanTestGlobalVariable(t, sid, moruntime.MOProtocolVersion, defines.MORPCVersion8)
		_, versioned, ok := builder.makeExactRuntimeFilterPair(
			1, false, 100, probeExpr, buildExpr, false)
		require.True(t, ok)
		require.Nil(t, versioned.Expr)
		require.NotNil(t, versioned.BuildExpr)

		setPlanTestGlobalVariable(t, sid, moruntime.MOProtocolVersion, defines.MORPCVersion7)
		_, loweredGate, ok := builder.makeExactRuntimeFilterPair(
			1, false, 100, probeExpr, buildExpr, false)
		require.True(t, ok)
		require.Equal(t,
			planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
			loweredGate.KeyEncoding)
		require.NotNil(t, loweredGate.Expr)
		require.True(t,
			exprStructuralEqual(loweredGate.Expr, loweredGate.BuildExpr))

		decimalType := planpb.Type{
			Id: int32(types.T_decimal64), Width: 18, Scale: 2}
		decimalProbe := GetColExpr(decimalType, 1, 0)
		decimalBuild := GetColExpr(decimalType, -1, 0)
		_, _, ok = builder.makeExactRuntimeFilterPair(
			2, false, 100, decimalProbe, decimalBuild, false)
		require.False(t, ok,
			"metadata-dependent RAW must wait for versioned producers")

		enumType := planpb.Type{
			Id:         int32(types.T_enum),
			Enumvalues: "small,large",
		}
		enumProbe := GetColExpr(enumType, 1, 0)
		enumBuild := GetColExpr(enumType, -1, 0)
		_, _, ok = builder.makeExactRuntimeFilterPair(
			3, false, 100, enumProbe, enumBuild, false)
		require.False(t, ok,
			"ENUM RAW must wait for versioned consumers with ENUM IN")

		setPlanTestGlobalVariable(t, sid, moruntime.MOProtocolVersion, defines.MORPCVersion8)
		_, decimalV8, ok := builder.makeExactRuntimeFilterPair(
			2, false, 100, decimalProbe, decimalBuild, false)
		require.True(t, ok)
		require.Nil(t, decimalV8.Expr)
		require.NotNil(t, decimalV8.BuildExpr)

		_, enumV8, ok := builder.makeExactRuntimeFilterPair(
			3, false, 100, enumProbe, enumBuild, false)
		require.True(t, ok)
		require.Equal(t,
			planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
			enumV8.KeyEncoding)
		require.Nil(t, enumV8.Expr)
		require.NotNil(t, enumV8.BuildExpr)
	})
}

func TestExactRuntimeFilterPairRequiresMaterializableShape(t *testing.T) {
	builder := newRuntimeFilterSingleTestBuilder(t, true)
	varcharType := planpb.Type{
		Id: int32(types.T_varchar), Width: types.MaxVarcharLen,
	}
	intType := planpb.Type{Id: int32(types.T_int32)}
	probe := GetColExpr(varcharType, 1, 0)

	for _, functionName := range []string{"serial", "serial_full"} {
		t.Run(functionName+" output type is not a composite contract", func(t *testing.T) {
			build := mustBindFunction(t, builder.GetContext(),
				functionName,
				[]*planpb.Expr{
					GetColExpr(intType, -1, 0),
					GetColExpr(intType, -1, 1),
				})
			require.Equal(t, types.T_varchar, types.T(build.Typ.Id))

			probeSpec, buildSpec, ok := builder.makeExactRuntimeFilterPair(
				1, functionName == "serial_full", 100, probe, build, false)
			require.False(t, ok)
			require.Nil(t, probeSpec)
			require.Nil(t, buildSpec)
		})
	}

	t.Run("prefix consumer must support the probe type", func(t *testing.T) {
		probeSpec, buildSpec, ok := builder.makeExactRuntimeFilterPair(
			1,
			true,
			100,
			GetColExpr(intType, 1, 0),
			GetColExpr(intType, -1, 0),
			false,
		)
		require.False(t, ok)
		require.Nil(t, probeSpec)
		require.Nil(t, buildSpec)
	})

	t.Run("direct producer slot is explicit", func(t *testing.T) {
		probeSpec, buildSpec, ok := builder.makeExactRuntimeFilterPair(
			1,
			false,
			100,
			GetColExpr(intType, 1, 0),
			GetColExpr(intType, -1, 1),
			false,
		)
		require.True(t, ok)
		require.NotNil(t, probeSpec)
		require.Equal(t, int32(1),
			buildSpec.BuildExpr.GetCol().ColPos)
	})

	t.Run("negative direct producer slot is invalid", func(t *testing.T) {
		probeSpec, buildSpec, ok := builder.makeExactRuntimeFilterPair(
			1,
			false,
			100,
			GetColExpr(intType, 1, 0),
			GetColExpr(intType, -1, -1),
			false,
		)
		require.False(t, ok)
		require.Nil(t, probeSpec)
		require.Nil(t, buildSpec)
	})
}

func TestSafeRuntimeFilterIntegerCast(t *testing.T) {
	for _, test := range []struct {
		name      string
		source    types.T
		target    types.T
		narrowing bool
		safe      bool
	}{
		{name: "signed widening", source: types.T_int32, target: types.T_int64, safe: true},
		{name: "signed narrowing", source: types.T_int64, target: types.T_int32, narrowing: true, safe: true},
		{name: "unsigned widening", source: types.T_uint8, target: types.T_uint64, safe: true},
		{name: "unsigned narrowing", source: types.T_uint64, target: types.T_uint16, narrowing: true, safe: true},
		{name: "reverse widening", source: types.T_int64, target: types.T_int32},
		{name: "reverse narrowing", source: types.T_int32, target: types.T_int64, narrowing: true},
		{name: "cross signedness", source: types.T_int64, target: types.T_uint64},
		{name: "non integer source", source: types.T_varchar, target: types.T_int32},
		{name: "non integer target", source: types.T_int32, target: types.T_decimal64},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.safe, safeRuntimeFilterIntegerCast(
				test.source, test.target, test.narrowing))
		})
	}
}

func TestSerializedRuntimeFilterComponentColRejectsForgedShape(t *testing.T) {
	require.Nil(t, serializedRuntimeFilterComponentCol(nil))
	require.Nil(t, serializedRuntimeFilterComponentCol(&planpb.Expr{}))
	require.Nil(t, serializedRuntimeFilterComponentCol(planpb.NewFunctionExpr(
		planpb.Type{},
		&planpb.ObjectRef{ObjName: "plus"},
		[]*planpb.Expr{GetColExpr(planpb.Type{Id: int32(types.T_int32)}, 1, 0)},
	)))
}

func TestSerializedExactRuntimeFilterPairContract(t *testing.T) {
	builder := newRuntimeFilterSingleTestBuilder(t, true)
	sid := builder.compCtx.GetProcess().GetService()

	setPlanTestGlobalVariable(t, sid, moruntime.MOProtocolVersion, defines.MORPCVersion8)

	varcharType := planpb.Type{
		Id: int32(types.T_varchar), Width: types.MaxVarcharLen,
	}
	intType := planpb.Type{Id: int32(types.T_int32)}
	finalProbe := GetColExpr(varcharType, 1, 0)
	componentProbes := []*planpb.Expr{
		GetColExpr(intType, 1, 0),
		GetColExpr(intType, 1, 1),
	}

	for _, test := range []struct {
		functionName string
		marker       planpb.RuntimeFilterKeyEncoding
		matchPrefix  bool
	}{
		{
			functionName: function.SerialFunctionName,
			marker: planpb.
				RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_SERIAL_V1,
		},
		{
			functionName: function.SerialFullFunctionName,
			marker: planpb.
				RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_SERIAL_FULL_V1,
			matchPrefix: true,
		},
	} {
		t.Run(test.functionName, func(t *testing.T) {
			build := mustBindFunction(t, builder.GetContext(),
				test.functionName,
				[]*planpb.Expr{
					GetColExpr(intType, -1, 0),
					GetColExpr(intType, -1, 1),
				})

			probeSpec, buildSpec, ok :=
				builder.makeSerializedExactRuntimeFilterPair(
					1,
					test.matchPrefix,
					100,
					finalProbe,
					build,
					componentProbes,
					false,
				)
			require.True(t, ok)
			require.NotNil(t, probeSpec)
			require.Equal(t, test.marker, buildSpec.KeyEncoding)
			require.Nil(t, buildSpec.Expr)
			require.NotNil(t, buildSpec.BuildExpr)
			require.Equal(t, varcharType, *buildSpec.ProbeType)
			require.Equal(t,
				[]planpb.Type{intType, intType},
				buildSpec.KeyComponentProbeTypes)
		})
	}

	t.Run("tuple marker must match consumer prefix semantics", func(t *testing.T) {
		for _, test := range []struct {
			name         string
			functionName string
			wrongPrefix  bool
		}{
			{
				name:         "serial cannot drive prefix in",
				functionName: function.SerialFunctionName,
				wrongPrefix:  true,
			},
			{
				name:         "serial full requires prefix in",
				functionName: function.SerialFullFunctionName,
			},
		} {
			t.Run(test.name, func(t *testing.T) {
				build := mustBindFunction(t, builder.GetContext(),
					test.functionName,
					[]*planpb.Expr{GetColExpr(intType, -1, 0)})
				_, _, ok := builder.makeSerializedExactRuntimeFilterPair(
					1,
					test.wrongPrefix,
					100,
					finalProbe,
					build,
					componentProbes[:1],
					false,
				)
				require.False(t, ok)
			})
		}
	})

	t.Run("tuple function identity and build slots are part of the contract", func(t *testing.T) {
		for _, test := range []struct {
			name   string
			mutate func(*planpb.Expr)
		}{
			{
				name: "encoded function id drift",
				mutate: func(build *planpb.Expr) {
					build.GetF().Func.Obj++
				},
			},
			{
				name: "negative materialization slot",
				mutate: func(build *planpb.Expr) {
					build.GetF().Args[0].GetCol().ColPos = -1
				},
			},
		} {
			t.Run(test.name, func(t *testing.T) {
				build := mustBindFunction(t, builder.GetContext(),
					function.SerialFunctionName,
					[]*planpb.Expr{GetColExpr(intType, -1, 0)})
				test.mutate(build)

				probeSpec, buildSpec, ok :=
					builder.makeSerializedExactRuntimeFilterPair(
						1,
						false,
						100,
						finalProbe,
						build,
						componentProbes[:1],
						false,
					)
				require.False(t, ok)
				require.Nil(t, probeSpec)
				require.Nil(t, buildSpec)
			})
		}
	})

	t.Run("tuple result must retain the production varchar type", func(t *testing.T) {
		build := mustBindFunction(t, builder.GetContext(),
			function.SerialFunctionName,
			[]*planpb.Expr{GetColExpr(intType, -1, 0)})
		build.Typ = intType

		probeSpec, buildSpec, ok :=
			builder.makeSerializedExactRuntimeFilterPair(
				1,
				false,
				100,
				GetColExpr(intType, 1, 0),
				build,
				componentProbes[:1],
				false,
			)
		require.False(t, ok)
		require.Nil(t, probeSpec)
		require.Nil(t, buildSpec)
	})

	t.Run("component decimal scale mismatch", func(t *testing.T) {
		scale2 := planpb.Type{
			Id: int32(types.T_decimal64), Width: 18, Scale: 2,
		}
		scale3 := planpb.Type{
			Id: int32(types.T_decimal64), Width: 18, Scale: 3,
		}
		build := mustBindFunction(t, builder.GetContext(),
			function.SerialFunctionName,
			[]*planpb.Expr{GetColExpr(scale3, -1, 0)})

		probeSpec, buildSpec, ok :=
			builder.makeSerializedExactRuntimeFilterPair(
				1,
				false,
				100,
				finalProbe,
				build,
				[]*planpb.Expr{GetColExpr(scale2, 1, 0)},
				false,
			)
		require.False(t, ok)
		require.Nil(t, probeSpec)
		require.Nil(t, buildSpec)
	})

	t.Run("float component has no bounded tuple closure", func(t *testing.T) {
		floatType := planpb.Type{Id: int32(types.T_float64)}
		build := mustBindFunction(t, builder.GetContext(),
			function.SerialFullFunctionName,
			[]*planpb.Expr{GetColExpr(floatType, -1, 0)})

		_, _, ok := builder.makeSerializedExactRuntimeFilterPair(
			1,
			true,
			100,
			finalProbe,
			build,
			[]*planpb.Expr{GetColExpr(floatType, 1, 0)},
			false,
		)
		require.False(t, ok)
	})

	t.Run("pre-rollout deployment omits tuple contract", func(t *testing.T) {
		setPlanTestGlobalVariable(t, sid, moruntime.MOProtocolVersion, defines.MORPCVersion7)
		build := mustBindFunction(t, builder.GetContext(),
			function.SerialFunctionName,
			[]*planpb.Expr{GetColExpr(intType, -1, 0)})

		_, _, ok := builder.makeSerializedExactRuntimeFilterPair(
			1,
			false,
			100,
			finalProbe,
			build,
			componentProbes[:1],
			false,
		)
		require.False(t, ok)
	})
}

func TestSortedMembershipFilterProtocolGate(t *testing.T) {
	builder := newRuntimeFilterSingleTestBuilder(t, true)
	sid := builder.compCtx.GetProcess().GetService()

	setPlanTestGlobalVariable(t, sid, moruntime.MOProtocolVersion, defines.MORPCVersion9)
	require.False(t, localProtocolEnablesSortedMembershipFilter(sid))
	setPlanTestGlobalVariable(t, sid, moruntime.MOProtocolVersion, defines.MORPCVersion10)
	require.True(t, localProtocolEnablesSortedMembershipFilter(sid))
	setPlanTestGlobalVariable(t, sid, moruntime.MOProtocolVersion, defines.MORPCVersion9)
	require.False(t, localProtocolEnablesSortedMembershipFilter(sid))
}

func TestFinalizeFuzzyRuntimeFilterKeepsDecisionAtomic(t *testing.T) {
	setPlanTestGlobalVariable(t, "", moruntime.MOProtocolVersion, defines.MORPCVersion8)

	newBuilder := func(t testing.TB, tableCost, sinkCost float64) (*QueryBuilder, *planpb.Node, *planpb.Node, *planpb.Node) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		tableScan := builder.qry.Nodes[0]
		sinkScan := builder.qry.Nodes[1]
		fuzzy := builder.qry.Nodes[2]
		fuzzy.NodeType = planpb.Node_FUZZY_FILTER
		tableScan.Stats.Cost = tableCost
		tableScan.Stats.Outcnt = 800
		tableScan.Stats.TableCnt = 1_000
		tableScan.Stats.BlockNum = 100
		tableScan.Stats.Selectivity = 0.8
		sinkScan.Stats.Cost = sinkCost
		sinkScan.Stats.Outcnt = 10
		sinkScan.Stats.TableCnt = 10

		typ := tableScan.TableDef.Cols[0].Typ
		probeSpec := MakeRuntimeFilter(
			71, false, 0, GetColExpr(typ, 1, 0), false)
		buildSpec := MakeRuntimeFilter(
			71, false, 100, GetColExpr(typ, 0, 0), false)
		buildSpec.BuildExpr = DeepCopyExpr(buildSpec.Expr)
		buildSpec.Expr = nil
		buildSpec.ProbeType = DeepCopyType(&typ)
		buildSpec.KeyEncoding =
			planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1
		tableScan.RuntimeFilterProbeList =
			[]*planpb.RuntimeFilterSpec{probeSpec}
		fuzzy.RuntimeFilterBuildList =
			[]*planpb.RuntimeFilterSpec{buildSpec}
		return builder, tableScan, sinkScan, fuzzy
	}

	t.Run("build on table clears only candidate state", func(t *testing.T) {
		builder, tableScan, _, fuzzy := newBuilder(t, 20, 100)
		before := DeepCopyStats(tableScan.Stats)

		builder.finalizeFuzzyRuntimeFilter(fuzzy)

		require.Equal(t, planpb.Node_FUZZY_BUILD_SIDE_TABLE,
			fuzzy.FuzzyBuildSide)
		require.Empty(t, fuzzy.RuntimeFilterBuildList)
		require.Empty(t, tableScan.RuntimeFilterProbeList)
		require.Equal(t, before, tableScan.Stats)
		require.False(t, tableScan.Stats.ForceOneCN)
	})

	t.Run("malformed pair cannot publish optimistic state", func(t *testing.T) {
		builder, tableScan, _, fuzzy := newBuilder(t, 100, 100)
		before := DeepCopyStats(tableScan.Stats)
		fuzzy.RuntimeFilterBuildList[0].BuildExpr.GetCol().ColPos = 1

		builder.finalizeFuzzyRuntimeFilter(fuzzy)

		require.Empty(t, fuzzy.RuntimeFilterBuildList)
		require.Empty(t, tableScan.RuntimeFilterProbeList)
		require.Equal(t, before, tableScan.Stats)
		require.False(t, tableScan.Stats.ForceOneCN)
		require.Equal(t,
			planpb.Node_FUZZY_BUILD_SIDE_UNSPECIFIED,
			fuzzy.FuzzyBuildSide)
	})

	t.Run("pre rollout fuzzy transport removes both dependency ends", func(t *testing.T) {
		builder, tableScan, _, fuzzy := newBuilder(t, 300_000, 1_000_000)
		sid := builder.compCtx.GetProcess().GetService()

		setPlanTestGlobalVariable(t, sid, moruntime.MOProtocolVersion, defines.MORPCVersion7)

		before := DeepCopyStats(tableScan.Stats)

		builder.finalizeFuzzyRuntimeFilter(fuzzy)

		require.Empty(t, fuzzy.RuntimeFilterBuildList)
		require.Empty(t, tableScan.RuntimeFilterProbeList)
		require.Equal(t, before, tableScan.Stats)
		require.False(t, tableScan.Stats.ForceOneCN)
		require.Equal(t,
			planpb.Node_FUZZY_BUILD_SIDE_UNSPECIFIED,
			fuzzy.FuzzyBuildSide)
	})

	t.Run("build on sink publishes pair placement and stats together", func(t *testing.T) {
		builder, tableScan, sinkScan, fuzzy := newBuilder(t, 300_000, 1_000_000)
		tableScan.Stats.TableCnt = 1_000_000
		sinkScan.Stats.Outcnt = 1

		builder.finalizeFuzzyRuntimeFilter(fuzzy)

		require.Equal(t, planpb.Node_FUZZY_BUILD_SIDE_SINK,
			fuzzy.FuzzyBuildSide)
		require.Len(t, fuzzy.RuntimeFilterBuildList, 1)
		require.Len(t, tableScan.RuntimeFilterProbeList, 1)
		require.True(t, tableScan.Stats.ForceOneCN)
		require.Equal(t, sinkScan.Stats.Outcnt, tableScan.Stats.Outcnt)
		require.Equal(t, sinkScan.Stats.Outcnt/tableScan.Stats.TableCnt,
			tableScan.Stats.Selectivity)
		after := DeepCopyStats(tableScan.Stats)

		// Finalization is idempotent if a later planning pass revisits the node.
		builder.finalizeFuzzyRuntimeFilter(fuzzy)
		require.Equal(t, after, tableScan.Stats)
		require.Len(t, fuzzy.RuntimeFilterBuildList, 1)
		require.Len(t, tableScan.RuntimeFilterProbeList, 1)
	})
}

func TestSingleJoinStatsUseSemanticPreservedSide(t *testing.T) {
	t.Run("left SINGLE preserves physical left stats", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, false)

		reCalcNodeStatsAfterSwap(2, builder, false, false, false)

		join := builder.qry.Nodes[2]
		require.Equal(t, builder.qry.Nodes[0].Stats.Outcnt, join.Stats.Outcnt)
		require.Equal(t, builder.qry.Nodes[0].Stats.BlockNum, join.Stats.BlockNum)
		require.Equal(t, builder.qry.Nodes[1].Stats.Outcnt, join.Stats.HashmapStats.HashmapSize)
	})

	t.Run("right SINGLE preserves physical right stats after child swap", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
			NodeType: planpb.Node_PROJECT,
			NodeId:   3,
			Children: []int32{2},
			Stats:    DefaultStats(),
		})

		reCalcNodeStatsAfterSwap(3, builder, true, false, false)

		join := builder.qry.Nodes[2]
		require.Equal(t, builder.qry.Nodes[1].Stats.Outcnt, join.Stats.Outcnt)
		require.Equal(t, builder.qry.Nodes[1].Stats.BlockNum, join.Stats.BlockNum)
		require.Equal(t, builder.qry.Nodes[1].Stats.Selectivity, join.Stats.Selectivity)
		require.Equal(t, builder.qry.Nodes[1].Stats.Outcnt, join.Stats.HashmapStats.HashmapSize)
		require.Equal(t, join.Stats.Outcnt, builder.qry.Nodes[3].Stats.Outcnt)
	})

	t.Run("right SINGLE cardinality sizes a downstream join build side", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		pkType := builder.qry.Nodes[0].TableDef.Cols[0].Typ
		downstreamProbe := &planpb.Node{
			NodeType:    planpb.Node_TABLE_SCAN,
			NodeId:      3,
			BindingTags: []int32{3},
			TableDef: &planpb.TableDef{
				Name:          "downstream_probe",
				Cols:          []*planpb.ColDef{{Name: "id", Typ: pkType}},
				Name2ColIndex: map[string]int32{"id": 0},
				Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			},
			Stats: &planpb.Stats{
				Cost:        1_000,
				Outcnt:      1_000,
				TableCnt:    1_000,
				BlockNum:    10,
				Selectivity: 1,
			},
		}
		downstreamJoin := &planpb.Node{
			NodeType: planpb.Node_JOIN,
			NodeId:   4,
			Children: []int32{3, 2},
			JoinType: planpb.Node_INNER,
			OnList: []*planpb.Expr{
				makeRuntimeFilterTestEq(pkType, 3, 2, 0, 0),
			},
			Stats: DefaultStats(),
		}
		downstreamJoin.OnList[0].Ndv = 3
		builder.qry.Nodes = append(builder.qry.Nodes, downstreamProbe, downstreamJoin)

		reCalcNodeStatsAfterSwap(4, builder, true, false, false)

		rightSingle := builder.qry.Nodes[2]
		require.Equal(t, float64(3), rightSingle.Stats.Outcnt)
		require.Equal(t, rightSingle.Stats.Outcnt, downstreamJoin.Stats.HashmapStats.HashmapSize)
		require.Equal(t, float64(1_000), downstreamJoin.Stats.Outcnt)
	})

	t.Run("right SINGLE applies limit after selecting the preserved side", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		builder.qry.Nodes[2].Limit = MakePlan2Uint64ConstExprWithType(1)

		reCalcNodeStatsAfterSwap(2, builder, false, false, false)

		require.Equal(t, float64(1), builder.qry.Nodes[2].Stats.Outcnt)
	})
}

func TestSemiJoinStatsEncodedPrimaryKey(t *testing.T) {
	builder := newRuntimeFilterSingleTestBuilder(t, false)
	stored, keys := configureRuntimeFilterCompositePK(builder)
	encoded := MakeHiddenColDefByName(catalog.CPrimaryKeyColName)
	stored.TableDef.Cols[2] = encoded
	keys.TableDef.Pkey = nil
	keys.TableDef.Cols[0].Typ = encoded.Typ
	join := builder.qry.Nodes[2]
	join.JoinType = planpb.Node_SEMI
	join.OnList = []*planpb.Expr{makeRuntimeFilterTestEq(encoded.Typ, 1, 2, 2, 0)}
	estimate := func() float64 {
		return estimateSemiJoinOutcnt(join, builder, 0, 1, stored.Stats, keys.Stats)
	}
	// Even a non-unique stream of candidate PKs can match at most
	// one stored row per key. Test both orders of the equality.
	require.Equal(t, keys.Stats.Outcnt, estimate())
	join.OnList[0] = makeRuntimeFilterTestEq(encoded.Typ, 2, 1, 0, 2)
	require.Equal(t, keys.Stats.Outcnt, estimate())
	require.Equal(t, stored.Stats.Outcnt-keys.Stats.Outcnt,
		estimateAntiJoinOutcnt(join, builder, 0, 1, stored.Stats, keys.Stats))

	unknown := stored.Stats.Outcnt / 2
	encoded.Hidden = false
	require.Equal(t, unknown, estimate())
	encoded.Hidden = true
	encoded.Typ.Charset = uint32(types.CharsetUTF8)
	require.Equal(t, unknown, estimate())
	encoded.Typ.Charset = uint32(types.CharsetBinary)
	typ := stored.TableDef.Cols[0].Typ
	keys.TableDef.Cols[0].Typ = typ
	join.OnList[0] = makeRuntimeFilterTestEq(typ, 1, 2, 0, 0)
	require.Equal(t, unknown, estimate(), "a prefix can match many stored rows")
}

func TestSemiJoinStatsUseSemanticPreservedSide(t *testing.T) {
	for _, tc := range []struct {
		name              string
		preservedRows     float64
		matchingSel       float64
		preservedSel      float64
		wantLogicalLeft   float64
		wantPhysicalRight float64
		limit             *planpb.Expr
	}{
		// Both direct inputs have unique join keys, so even the pre-swap
		// logical-left estimate cannot exceed the matching input's row count.
		{name: "unfiltered", preservedRows: 5, matchingSel: 1, preservedSel: 1, wantLogicalLeft: 5, wantPhysicalRight: 5},
		{name: "directional filtering", preservedRows: 5, matchingSel: 0, preservedSel: 1, wantLogicalLeft: 5, wantPhysicalRight: 0},
		{name: "empty preserved input", matchingSel: 1, preservedSel: 1},
		{name: "limit zero", preservedRows: 5, matchingSel: 1, preservedSel: 1, limit: MakePlan2Uint64ConstExprWithType(0)},
		{name: "limit one", preservedRows: 5, matchingSel: 1, preservedSel: 1, wantLogicalLeft: 1, wantPhysicalRight: 1, limit: MakePlan2Uint64ConstExprWithType(1)},
		{name: "limit above preserved input", preservedRows: 5, matchingSel: 1, preservedSel: 1, wantLogicalLeft: 5, wantPhysicalRight: 5, limit: MakePlan2Uint64ConstExprWithType(7)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := newRuntimeFilterSingleTestBuilder(t, true)
			matching, preserved, join := builder.qry.Nodes[0], builder.qry.Nodes[1], builder.qry.Nodes[2]
			matching.Stats = &planpb.Stats{Cost: 40, Outcnt: 40, TableCnt: 40, BlockNum: 11, Selectivity: tc.matchingSel}
			preserved.Stats = &planpb.Stats{Cost: tc.preservedRows, Outcnt: tc.preservedRows, TableCnt: tc.preservedRows, BlockNum: 7, Selectivity: tc.preservedSel}
			join.JoinType, join.Limit = planpb.Node_SEMI, tc.limit

			// IsRightJoin is set before the physical swap. The ordinary pass
			// must still preserve the logical left input at this point.
			ReCalcNodeStats(2, builder, false, false, false)
			require.Equal(t, tc.wantLogicalLeft, join.Stats.Outcnt)
			require.Equal(t, matching.Stats.BlockNum, join.Stats.BlockNum)

			builder.qry.Nodes = append(builder.qry.Nodes,
				&planpb.Node{NodeType: planpb.Node_PROJECT, NodeId: 3, Children: []int32{2}, Stats: DefaultStats()},
				&planpb.Node{NodeType: planpb.Node_JOIN, NodeId: 4, Children: []int32{0, 3}, JoinType: planpb.Node_INNER, Stats: DefaultStats()},
			)
			for range 2 {
				reCalcNodeStatsAfterSwap(4, builder, true, false, false)
				require.Equal(t, tc.wantPhysicalRight, join.Stats.Outcnt)
				require.LessOrEqual(t, join.Stats.Outcnt, preserved.Stats.Outcnt)
				require.Equal(t, preserved.Stats.BlockNum, join.Stats.BlockNum)
				require.Equal(t, preserved.Stats.Outcnt, join.Stats.HashmapStats.HashmapSize)
				require.Equal(t, matching.Stats.Cost+preserved.Stats.Cost, join.Stats.Cost)
				require.Equal(t, tc.wantPhysicalRight, builder.qry.Nodes[3].Stats.Outcnt)
				require.Equal(t, tc.wantPhysicalRight, builder.qry.Nodes[4].Stats.HashmapStats.HashmapSize)
			}
		})
	}
}

func TestRightSingleRuntimeFilterConservativeEligibility(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*QueryBuilder)
	}{
		{
			name: "probe is not a direct table scan",
			mutate: func(builder *QueryBuilder) {
				builder.qry.Nodes[0].NodeType = planpb.Node_PROJECT
			},
		},
		{
			name: "probe scan has limit",
			mutate: func(builder *QueryBuilder) {
				builder.qry.Nodes[0].Limit = MakePlan2Int64ConstExprWithType(1)
			},
		},
		{
			name: "probe scan has offset",
			mutate: func(builder *QueryBuilder) {
				builder.qry.Nodes[0].Offset = MakePlan2Uint64ConstExprWithType(1)
			},
		},
		{
			name: "probe metadata has no primary key",
			mutate: func(builder *QueryBuilder) {
				builder.qry.Nodes[0].TableDef.Pkey = nil
			},
		},
		{
			name: "build exceeds planner limit",
			mutate: func(builder *QueryBuilder) {
				builder.qry.Nodes[1].Stats.Outcnt = 5_000_001
			},
		},
		{
			name: "preserved build is not a direct table scan",
			mutate: func(builder *QueryBuilder) {
				builder.qry.Nodes[1].NodeType = planpb.Node_AGG
			},
		},
		{
			name: "build estimate exceeds exact IN limit",
			mutate: func(builder *QueryBuilder) {
				builder.qry.Nodes[0].Stats.TableCnt = 100_000
				builder.qry.Nodes[1].Stats.Outcnt = 50_000
			},
		},
		{
			name: "small filtered output still scans a build table above exact IN limit",
			mutate: func(builder *QueryBuilder) {
				builder.qry.Nodes[0].Stats.TableCnt = 100_000
				builder.qry.Nodes[1].Stats.Outcnt = 3
				builder.qry.Nodes[1].Stats.TableCnt = 50_000
			},
		},
		{
			name: "unavailable build statistics do not localize a naturally multi-CN query",
			mutate: func(builder *QueryBuilder) {
				builder.qry.Nodes[1].Stats = DefaultStats()
				builder.qry.Nodes[0].Stats.Cost = float64(costThresholdForOneCN + 1)
				builder.qry.Nodes[0].Stats.BlockNum = int32(BlockThresholdForOneCN + 1)
			},
		},
		{
			name: "forced multi-CN execution keeps unavailable build statistics on fallback",
			mutate: func(builder *QueryBuilder) {
				builder.qry.Nodes[1].Stats = DefaultStats()
				builder.optimizerHints = &OptimizerHints{execType: 3}
			},
		},
		{
			name: "local placement override is active",
			mutate: func(builder *QueryBuilder) {
				builder.optimizerHints = &OptimizerHints{forceOneCN: 1}
			},
		},
		{
			name: "right single RF feature gate is disabled",
			mutate: func(builder *QueryBuilder) {
				builder.optimizerHints = &OptimizerHints{disableRightSingleRF: 1}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := newRuntimeFilterSingleTestBuilder(t, true)
			test.mutate(builder)

			builder.generateRuntimeFilters(2)

			require.Empty(t, builder.qry.Nodes[2].RuntimeFilterBuildList)
			require.Empty(t, builder.qry.Nodes[0].RuntimeFilterProbeList)
		})
	}

	t.Run("unavailable build statistics use bounded runtime fallback when query is already local", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		builder.qry.Nodes[1].Stats = DefaultStats()
		require.NotEqual(t, ExecTypeAP_MULTICN, GetExecType(builder.qry, false, false))

		builder.generateRuntimeFilters(2)
		builder.forceJoinOnOneCN(2, false)

		require.Len(t, builder.qry.Nodes[2].RuntimeFilterBuildList, 1)
		require.Len(t, builder.qry.Nodes[0].RuntimeFilterProbeList, 1)
		require.True(t, builder.qry.Nodes[0].Stats.ForceOneCN)
		require.True(t, builder.qry.Nodes[1].Stats.ForceOneCN)
	})

	t.Run("leading cluster key remains prunable with non-PK row filtering", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		probe := builder.qry.Nodes[0]
		probeType := probe.TableDef.Cols[0].Typ
		probe.TableDef.Cols = append(probe.TableDef.Cols, &planpb.ColDef{Name: "cluster_key", Typ: probeType})
		probe.TableDef.Name2ColIndex["cluster_key"] = 1
		probe.TableDef.ClusterBy = &planpb.ClusterByDef{Name: "cluster_key"}
		joinKey := builder.qry.Nodes[2].OnList[0].GetF().Args[0]
		joinKey.GetCol().ColPos = 1
		joinKey.GetCol().Name = "cluster_key"

		builder.generateRuntimeFilters(2)
		builder.forceJoinOnOneCN(2, false)

		require.Len(t, builder.qry.Nodes[2].RuntimeFilterBuildList, 1)
		require.Len(t, probe.RuntimeFilterProbeList, 1)
		require.True(t, probe.RuntimeFilterProbeList[0].NotOnPk)
		require.Equal(t, int32(1), probe.RuntimeFilterProbeList[0].Expr.GetCol().ColPos)
		require.True(t, probe.Stats.ForceOneCN)
		require.True(t, builder.qry.Nodes[1].Stats.ForceOneCN)
	})

	t.Run("non-leading composite key does not sacrifice multi-CN scan", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		probe := builder.qry.Nodes[0]
		pkType := probe.TableDef.Cols[0].Typ
		probe.TableDef.Cols = []*planpb.ColDef{
			{Name: "leading", Typ: pkType},
			{Name: "lookup", Typ: pkType},
			{Name: catalog.CPrimaryKeyColName, Typ: planpb.Type{Id: int32(types.T_varchar)}},
		}
		probe.TableDef.Name2ColIndex = map[string]int32{
			"leading":                  0,
			"lookup":                   1,
			catalog.CPrimaryKeyColName: 2,
		}
		probe.TableDef.Pkey = &planpb.PrimaryKeyDef{
			PkeyColName: catalog.CPrimaryKeyColName,
			Names:       []string{"leading", "lookup"},
		}
		joinKey := builder.qry.Nodes[2].OnList[0].GetF().Args[0]
		joinKey.GetCol().ColPos = 1
		joinKey.GetCol().Name = "lookup"

		builder.generateRuntimeFilters(2)

		require.Empty(t, builder.qry.Nodes[2].RuntimeFilterBuildList)
		require.Empty(t, probe.RuntimeFilterProbeList)
	})

	t.Run("full composite primary key builds serialized runtime filter", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		probe, build := configureRuntimeFilterCompositePK(builder)

		builder.generateRuntimeFilters(2)
		builder.forceJoinOnOneCN(2, false)

		join := builder.qry.Nodes[2]
		require.Len(t, join.RuntimeFilterBuildList, 1)
		require.Len(t, probe.RuntimeFilterProbeList, 1)
		probeSpec := probe.RuntimeFilterProbeList[0]
		buildSpec := join.RuntimeFilterBuildList[0]
		require.Equal(t, buildSpec.Tag, probeSpec.Tag)
		require.Equal(t, catalog.CPrimaryKeyColName, probeSpec.Expr.GetCol().Name)
		require.Equal(t, int32(2), probeSpec.Expr.GetCol().ColPos)
		require.Equal(t, function.SerialFunctionName, buildSpec.BuildExpr.GetF().Func.ObjName)
		require.Equal(t, []planpb.Type{probe.TableDef.Cols[0].Typ, probe.TableDef.Cols[1].Typ},
			buildSpec.KeyComponentProbeTypes)
		require.Equal(t, int32(0), buildSpec.BuildExpr.GetF().Args[0].GetCol().ColPos)
		require.Equal(t, int32(1), buildSpec.BuildExpr.GetF().Args[1].GetCol().ColPos)
		require.Equal(t, planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_SERIAL_V1, buildSpec.KeyEncoding)
		require.True(t, probe.Stats.ForceOneCN)
		require.True(t, build.Stats.ForceOneCN)
	})

	t.Run("wider join keys are narrowed into composite key domain", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		probe, _ := configureRuntimeFilterCompositePK(builder)
		intType := planpb.Type{Id: int32(types.T_int32), NotNullable: true}
		wideType := planpb.Type{Id: int32(types.T_int64), NotNullable: true}
		probe.TableDef.Cols[0].Typ = intType
		probe.TableDef.Cols[1].Typ = intType
		join := builder.qry.Nodes[2]
		join.OnList = []*planpb.Expr{
			makeRuntimeFilterTestEqTypes(wideType, wideType, 1, 2, 0, 0),
			makeRuntimeFilterTestEqTypes(wideType, wideType, 1, 2, 1, 1),
		}
		for _, condition := range join.OnList {
			col := condition.GetF().Args[0].GetCol()
			casted, err := appendCastBeforeExpr(builder.GetContext(), GetColExpr(intType, col.RelPos, col.ColPos), wideType)
			require.NoError(t, err)
			condition.GetF().Args[0] = casted
		}

		builder.generateRuntimeFilters(2)

		require.Len(t, join.RuntimeFilterBuildList, 1)
		buildArgs := join.RuntimeFilterBuildList[0].BuildExpr.GetF().Args
		require.Equal(t, "cast", buildArgs[0].GetF().Func.ObjName)
		require.Equal(t, int32(types.T_int32), buildArgs[0].Typ.Id)
		require.Equal(t, int32(0), buildArgs[0].GetF().Args[0].GetCol().ColPos)
		require.Equal(t, int32(1), buildArgs[1].GetF().Args[0].GetCol().ColPos)
	})

	t.Run("composite primary key encoding follows key order", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		probe, _ := configureRuntimeFilterCompositePK(builder)
		join := builder.qry.Nodes[2]
		join.OnList[0], join.OnList[1] = join.OnList[1], join.OnList[0]

		builder.generateRuntimeFilters(2)

		require.Len(t, join.RuntimeFilterBuildList, 1)
		buildExpr := join.RuntimeFilterBuildList[0].BuildExpr.GetF()
		require.Equal(t, int32(1), buildExpr.Args[0].GetCol().ColPos)
		require.Equal(t, int32(0), buildExpr.Args[1].GetCol().ColPos)
		require.Equal(t, []planpb.Type{probe.TableDef.Cols[0].Typ, probe.TableDef.Cols[1].Typ},
			join.RuntimeFilterBuildList[0].KeyComponentProbeTypes)
	})

	t.Run("leading composite component does not introduce local-only placement", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		probe, _ := configureRuntimeFilterCompositePK(builder)
		builder.qry.Nodes[2].OnList = builder.qry.Nodes[2].OnList[:1]

		builder.generateRuntimeFilters(2)
		builder.forceJoinOnOneCN(2, false)

		require.Empty(t, builder.qry.Nodes[2].RuntimeFilterBuildList)
		require.Empty(t, probe.RuntimeFilterProbeList)
		require.False(t, probe.Stats.ForceOneCN)
		require.False(t, builder.qry.Nodes[1].Stats.ForceOneCN)
	})

	t.Run("composite probe preserves existing runtime filters", func(t *testing.T) {
		builder := newRuntimeFilterSingleTestBuilder(t, true)
		probe, _ := configureRuntimeFilterCompositePK(builder)
		existing := &planpb.RuntimeFilterSpec{Tag: 99, Expr: GetColExpr(probe.TableDef.Cols[0].Typ, 1, 0)}
		probe.RuntimeFilterProbeList = []*planpb.RuntimeFilterSpec{existing}

		builder.generateRuntimeFilters(2)

		require.Len(t, probe.RuntimeFilterProbeList, 2)
		require.Same(t, existing, probe.RuntimeFilterProbeList[0])
		require.Len(t, builder.qry.Nodes[2].RuntimeFilterBuildList, 1)
	})
}

func TestAnalyzeRuntimeFilterJoinPolicy(t *testing.T) {
	tests := []struct {
		name      string
		joinType  planpb.Node_JoinType
		right     bool
		eligible  bool
		localOnly bool
	}{
		{name: "inner", joinType: planpb.Node_INNER, eligible: true},
		{name: "left", joinType: planpb.Node_LEFT},
		{name: "left single", joinType: planpb.Node_SINGLE},
		{name: "right single", joinType: planpb.Node_SINGLE, right: true, eligible: true, localOnly: true},
		{name: "right", joinType: planpb.Node_RIGHT, eligible: true, localOnly: true},
		{name: "outer", joinType: planpb.Node_OUTER},
		{name: "left semi", joinType: planpb.Node_SEMI, eligible: true},
		{name: "right semi", joinType: planpb.Node_SEMI, right: true, eligible: true, localOnly: true},
		{name: "left anti", joinType: planpb.Node_ANTI},
		{name: "right anti", joinType: planpb.Node_ANTI, right: true, eligible: true, localOnly: true},
		{name: "left dedup", joinType: planpb.Node_DEDUP, eligible: true},
		{name: "right dedup", joinType: planpb.Node_DEDUP, right: true},
		{name: "index", joinType: planpb.Node_INDEX, eligible: true, localOnly: true},
		{name: "mark", joinType: planpb.Node_MARK},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			policy := analyzeRuntimeFilterJoinPolicy(&planpb.Node{
				NodeType:    planpb.Node_JOIN,
				JoinType:    test.joinType,
				IsRightJoin: test.right,
			})
			require.Equal(t, test.eligible, policy.eligible)
			require.Equal(t, test.localOnly, policy.requiresLocalDelivery)
		})
	}
}

func TestForceJoinOnOneCNRuntimeFilterPolicy(t *testing.T) {
	tests := []struct {
		name     string
		joinType planpb.Node_JoinType
		right    bool
		shuffle  bool
		force    bool
	}{
		{name: "right join", joinType: planpb.Node_RIGHT, force: true},
		{name: "shuffle right join", joinType: planpb.Node_RIGHT, shuffle: true},
		{name: "left semi", joinType: planpb.Node_SEMI},
		{name: "right semi", joinType: planpb.Node_SEMI, right: true, force: true},
		{name: "shuffle right semi", joinType: planpb.Node_SEMI, right: true, shuffle: true},
		{name: "left anti", joinType: planpb.Node_ANTI},
		{name: "right anti", joinType: planpb.Node_ANTI, right: true, force: true},
		{name: "shuffle right anti", joinType: planpb.Node_ANTI, right: true, shuffle: true},
		{name: "right single", joinType: planpb.Node_SINGLE, right: true, force: true},
		{name: "shuffle right single", joinType: planpb.Node_SINGLE, right: true, shuffle: true},
		{name: "left dedup", joinType: planpb.Node_DEDUP, force: true},
		{name: "right dedup", joinType: planpb.Node_DEDUP, right: true, force: true},
		{name: "shuffle dedup", joinType: planpb.Node_DEDUP, shuffle: true},
		{name: "mark", joinType: planpb.Node_MARK},
		{name: "outer", joinType: planpb.Node_OUTER},
		{name: "shuffle index remains local", joinType: planpb.Node_INDEX, shuffle: true, force: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := newRuntimeFilterSingleTestBuilder(t, test.right)
			join := builder.qry.Nodes[2]
			join.JoinType = test.joinType
			join.IsRightJoin = test.right
			join.Stats.HashmapStats.Shuffle = test.shuffle
			join.RuntimeFilterBuildList = []*planpb.RuntimeFilterSpec{{Tag: 1}}

			builder.forceJoinOnOneCN(2, false)

			require.Equal(t, test.force, builder.qry.Nodes[0].Stats.ForceOneCN)
			require.Equal(t, test.force, builder.qry.Nodes[1].Stats.ForceOneCN)
		})
	}
}

func TestDisableRightSingleRuntimeFilterHint(t *testing.T) {
	builder := newRuntimeFilterSingleTestBuilder(t, true)
	builder.optimizerHints = &OptimizerHints{}

	handleOptimizerHints("disableRightSingleRF=1", builder)
	builder.generateRuntimeFilters(2)

	require.Equal(t, 1, builder.optimizerHints.disableRightSingleRF)
	require.Empty(t, builder.qry.Nodes[2].RuntimeFilterBuildList)
	require.Empty(t, builder.qry.Nodes[0].RuntimeFilterProbeList)
}

func TestDedupPrimaryKeyRuntimeFilterWithStaleStats(t *testing.T) {
	for _, tc := range []struct {
		name      string
		single    bool
		ndv       float64
		mutate    func(*QueryBuilder)
		limit     int64
		wantLimit int32
		want      bool
	}{
		{name: "serialized composite key", ndv: 64, want: true},
		{name: "single primary key", single: true, ndv: 64, want: true},
		{name: "replace caps dense validation at probe selectivity", ndv: 64, want: true, wantLimit: 19, mutate: func(b *QueryBuilder) {
			b.replaceProbePartitions = map[*planpb.Node]int32{b.qry.Nodes[0]: 1}
			b.qry.Nodes[2].Stats.HashmapStats.HashmapSize = 32
			b.qry.Nodes[1].Stats.Outcnt = 32
		}},
		{name: "replace retains sparse validation with stale NDV", ndv: 1, want: true, wantLimit: 300, mutate: func(b *QueryBuilder) {
			b.replaceProbePartitions = map[*planpb.Node]int32{b.qry.Nodes[0]: 1}
			b.qry.Nodes[0].Stats.TableCnt = 1000
			b.qry.Nodes[0].Stats.Outcnt = 1000
		}},
		{name: "replace retains one probe on tiny table", ndv: 1, want: true, wantLimit: 1, mutate: func(b *QueryBuilder) {
			b.replaceProbePartitions = map[*planpb.Node]int32{b.qry.Nodes[0]: 1}
			b.qry.Nodes[0].Stats.TableCnt = 2
			b.qry.Nodes[0].Stats.Outcnt = 2
		}},
		{name: "replace costs default scan without assuming emptiness", limit: 10000, ndv: 1, want: true, wantLimit: 300, mutate: func(b *QueryBuilder) {
			b.replaceProbePartitions = map[*planpb.Node]int32{b.qry.Nodes[0]: 1}
			b.qry.Nodes[0].Stats = DefaultStats()
		}},
		{name: "replace preserves unknown row count budget", ndv: 1, want: true, wantLimit: 32, mutate: func(b *QueryBuilder) {
			b.replaceProbePartitions = map[*planpb.Node]int32{b.qry.Nodes[0]: 1}
			b.qry.Nodes[0].Stats.TableCnt = 0
		}},
		{name: "partitioned replace bounds total probes", ndv: 64, want: true, wantLimit: 8, mutate: func(b *QueryBuilder) {
			b.replaceProbePartitions = map[*planpb.Node]int32{b.qry.Nodes[0]: 4}
		}},
		{name: "partitioned replace retains point probes", ndv: 64, want: true, wantLimit: 1, mutate: func(b *QueryBuilder) {
			b.replaceProbePartitions = map[*planpb.Node]int32{b.qry.Nodes[0]: 64}
		}},
		{name: "unknown NDV", ndv: -1, want: true},
		{name: "empty statistics", ndv: 0, want: true},
		{name: "at exact IN budget", ndv: 64, want: true, mutate: func(b *QueryBuilder) {
			b.qry.Nodes[2].Stats.HashmapStats.HashmapSize = 32
			b.qry.Nodes[1].Stats.Outcnt = 32
		}},
		{name: "above exact IN budget", ndv: 64, mutate: func(b *QueryBuilder) {
			b.qry.Nodes[2].Stats.HashmapStats.HashmapSize = 33
			b.qry.Nodes[1].Stats.Outcnt = 33
		}},
		{name: "ordinary join retains cost gate", ndv: 64, mutate: func(b *QueryBuilder) {
			b.qry.Nodes[2].JoinType = planpb.Node_INNER
		}},
		{name: "right dedup preserves probe", ndv: 64, mutate: func(b *QueryBuilder) {
			b.qry.Nodes[2].IsRightJoin = true
		}},
		{name: "partial composite key retains cost gate", ndv: 64, mutate: func(b *QueryBuilder) {
			probe := b.qry.Nodes[0]
			typ := probe.TableDef.Cols[0].Typ
			b.qry.Nodes[1].TableDef.Cols[0].Typ = typ
			b.qry.Nodes[2].OnList = []*planpb.Expr{makeRuntimeFilterTestEq(typ, 1, 2, 0, 0)}
		}},
		{name: "nonleading primary key retains cost gate", ndv: 64, mutate: func(b *QueryBuilder) {
			b.qry.Nodes[0].TableDef.ClusterBy = &planpb.ClusterByDef{Name: "a"}
		}},
		{name: "limited probe is not truncated", ndv: 64, mutate: func(b *QueryBuilder) {
			b.qry.Nodes[0].Limit = makePlan2Uint64ConstExprWithType(1)
		}},
		{name: "incompatible equality encoding", ndv: 64, mutate: func(b *QueryBuilder) {
			b.qry.Nodes[2].OnList[0].GetF().Args[1].Typ.Id = int32(types.T_int64)
		}},
		{name: "large build retains existing guard", ndv: 64, mutate: func(b *QueryBuilder) {
			b.qry.Nodes[1].Stats.Outcnt = 320001
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setPlanTestGlobalVariable(t, "", "runtime_filter_limit_in", max(tc.limit, int64(32)))
			b := newRuntimeFilterSingleTestBuilder(t, false)
			probe, build, join := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[2]
			keyPos := int32(0)
			if !tc.single {
				configureRuntimeFilterCompositePK(b)
				keyPos = 2
			}
			keyType := probe.TableDef.Cols[keyPos].Typ
			build.TableDef.Cols[0].Typ = keyType
			join.JoinType = planpb.Node_DEDUP
			join.OnList = []*planpb.Expr{makeRuntimeFilterTestEq(keyType, 1, 2, keyPos, 0)}
			join.Stats.HashmapStats.HashmapSize = 16
			build.Stats.Outcnt = 16
			probe.TableDef.TblId = 41
			probe.Stats.TableCnt, probe.Stats.Outcnt = 64, 64
			ctx := &statsCacheCompilerContext{MockCompilerContext: b.compCtx.(*MockCompilerContext), statsCache: NewStatsCache()}
			ctx.statsCache.Set(41, &statspb.StatsInfo{NdvMap: map[string]float64{probe.TableDef.Pkey.PkeyColName: tc.ndv}})
			b.compCtx = ctx
			b.tag2Table = map[int32]*TableDef{1: probe.TableDef}
			if tc.mutate != nil {
				tc.mutate(b)
			}
			b.generateRuntimeFilters(2)
			require.Equal(t, tc.want, len(join.RuntimeFilterBuildList) == 1)
			require.Equal(t, tc.want, len(probe.RuntimeFilterProbeList) == 1)
			if tc.want {
				buildSpec, probeSpec := join.RuntimeFilterBuildList[0], probe.RuntimeFilterProbeList[0]
				require.Equal(t, buildSpec.Tag, probeSpec.Tag)
				limit := tc.wantLimit
				if limit == 0 {
					limit = 32
				}
				require.Equal(t, limit, buildSpec.UpperLimit)
				require.Equal(t, keyPos, probeSpec.Expr.GetCol().ColPos)
				require.False(t, probeSpec.NotOnPk)
				require.False(t, probeSpec.MatchPrefix)
				require.Empty(t, build.RuntimeFilterProbeList)
			}
		})
	}
}

func TestSingletonRuntimeFilterBenefitBoundary(t *testing.T) {
	for _, tc := range []struct {
		ndv  float64
		want bool
	}{{9, false}, {10, false}, {11, true}, {10000, true}, {30000, true}} {
		t.Run(fmt.Sprintf("ndv=%g", tc.ndv), func(t *testing.T) {
			b := newRuntimeFilterSingleTestBuilder(t, false)
			probe, join := b.qry.Nodes[0], b.qry.Nodes[2]
			probe.TableDef.TblId = 41
			probe.Stats.TableCnt, probe.Stats.Outcnt = tc.ndv, tc.ndv
			ctx := &statsCacheCompilerContext{MockCompilerContext: b.compCtx.(*MockCompilerContext), statsCache: NewStatsCache()}
			ctx.statsCache.Set(41, &statspb.StatsInfo{NdvMap: map[string]float64{"id": tc.ndv}})
			b.compCtx = ctx
			b.tag2Table = map[int32]*TableDef{1: probe.TableDef}
			join.JoinType = planpb.Node_INNER
			join.Stats.HashmapStats.HashmapSize = 1
			b.qry.Nodes[1].Stats.Outcnt = 1
			b.generateRuntimeFilters(2)
			require.Equal(t, tc.want, len(join.RuntimeFilterBuildList) == 1)
			require.Equal(t, tc.want, len(probe.RuntimeFilterProbeList) == 1)
		})
	}
}

// runtimeFilterContextTrace verifies the planner does not obtain session state
// before the exact-filter contract actually needs it.
type runtimeFilterContextTrace struct {
	CompilerContext
	calls []string
}

func (c *runtimeFilterContextTrace) GetContext() context.Context {
	c.calls = append(c.calls, "context")
	return c.CompilerContext.GetContext()
}
func (c *runtimeFilterContextTrace) GetProcess() *process.Process {
	c.calls = append(c.calls, "process")
	return c.CompilerContext.GetProcess()
}

func TestExactRuntimeFilterDependencyOrder(t *testing.T) {
	builder := newRuntimeFilterSingleTestBuilder(t, true)
	trace := &runtimeFilterContextTrace{CompilerContext: builder.compCtx}
	rt := moruntime.ServiceRuntime(trace.CompilerContext.GetProcess().GetService())
	old, hadOld := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	t.Cleanup(func() {
		if hadOld {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, old)
			return
		}
		if current, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion); ok {
			rt.CompareAndDeleteGlobalVariables(moruntime.MOProtocolVersion, current)
		}
	})
	builder.compCtx = trace
	intType := types.T_int64.ToType()
	scaled := types.T_float32.ToType()
	scaled.Scale = 2
	decimal := types.T_decimal64.ToType()
	decimal.Width = 18
	decimal.Scale = 2
	float := types.T_float64.ToType()
	mismatchedDecimal := decimal
	mismatchedDecimal.Scale++
	intExpr := planpb.Type{Id: int32(types.T_int64)}
	probe := GetColExpr(intExpr, 1, 0)
	build := GetColExpr(intExpr, -1, 0)
	tests := []struct {
		name    string
		version int64
		run     func() bool
		want    bool
		calls   []string
	}{
		{"invalid pair", defines.MORPCVersion7, func() bool {
			_, _, ok := builder.makeExactRuntimeFilterPair(1, false, 10, nil, nil, false)
			return ok
		}, false, nil},
		{"unsupported scaled float", defines.MORPCVersion7, func() bool {
			_, ok := builder.exactRuntimeFilterPlanEncoding(scaled, scaled, false)
			return ok
		}, false, nil},
		{"incompatible decimal scales", defines.MORPCVersion7, func() bool {
			_, ok := builder.exactRuntimeFilterPlanEncoding(decimal, mismatchedDecimal, false)
			return ok
		}, false, nil},
		{"legacy raw encoding", defines.MORPCVersion7, func() bool {
			_, ok := builder.exactRuntimeFilterPlanEncoding(intType, intType, false)
			return ok
		}, true, []string{"context"}},
		{"legacy raw pair", defines.MORPCVersion7, func() bool {
			_, _, ok := builder.makeExactRuntimeFilterPair(1, false, 10, probe, build, false)
			return ok
		}, true, []string{"context", "process"}},
		{"decimal rejected without protocol", -1, func() bool {
			_, ok := builder.exactRuntimeFilterPlanEncoding(decimal, decimal, false)
			return ok
		}, false, []string{"process"}},
		{"decimal rejected by old protocol", defines.MORPCVersion7, func() bool {
			_, ok := builder.exactRuntimeFilterPlanEncoding(decimal, decimal, false)
			return ok
		}, false, []string{"process"}},
		{"decimal admitted by new protocol", defines.MORPCVersion8, func() bool {
			_, ok := builder.exactRuntimeFilterPlanEncoding(decimal, decimal, false)
			return ok
		}, true, []string{"process", "context"}},
		{"float admitted by new protocol", defines.MORPCVersion8, func() bool {
			_, ok := builder.exactRuntimeFilterPlanEncoding(float, float, false)
			return ok
		}, true, []string{"process", "context"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.version < 0 {
				if current, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion); ok {
					rt.CompareAndDeleteGlobalVariables(moruntime.MOProtocolVersion, current)
				}
			} else {
				rt.SetGlobalVariables(moruntime.MOProtocolVersion, tc.version)
			}
			trace.calls = nil
			require.Equal(t, tc.want, tc.run())
			require.Equal(t, tc.calls, trace.calls)
		})
	}
	t.Run("nil process retains the legacy raw contract", func(t *testing.T) {
		compiler := trace.CompilerContext.(*MockCompilerContext)
		previousGetProcess := compiler.GetProcessFunc
		compiler.GetProcessFunc = func() *process.Process { return nil }
		defer func() { compiler.GetProcessFunc = previousGetProcess }()

		defaultRuntime := moruntime.ServiceRuntime("")
		previous, hadPrevious := defaultRuntime.GetGlobalVariables(moruntime.MOProtocolVersion)
		defer func() {
			if hadPrevious {
				defaultRuntime.SetGlobalVariables(moruntime.MOProtocolVersion, previous)
			} else if current, ok := defaultRuntime.GetGlobalVariables(moruntime.MOProtocolVersion); ok {
				defaultRuntime.CompareAndDeleteGlobalVariables(moruntime.MOProtocolVersion, current)
			}
		}()
		defaultRuntime.SetGlobalVariables(moruntime.MOProtocolVersion, int64(defines.MORPCVersion7))
		trace.calls = nil
		consumer, producer, ok := builder.makeExactRuntimeFilterPair(1, false, 10, probe, build, false)
		require.True(t, ok)
		require.NotNil(t, consumer)
		require.NotNil(t, producer)
		require.NotNil(t, producer.Expr)
		require.NotNil(t, producer.BuildExpr)
		require.Equal(t, planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1, producer.KeyEncoding)
		require.Equal(t, []string{"context", "process"}, trace.calls)
	})
}
