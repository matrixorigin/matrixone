// Copyright 2021-2024 Matrix Origin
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

package compile

import (
	"context"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dedupjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/deletion"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/filter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/insert"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/intersectall"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/loopjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergeorder"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergetop"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/minusall"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/multi_update"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/order"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/preinsert"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/rightdedupjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/unionall"
	windowop "github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestDupOperator(t *testing.T) {
	dupOperator(
		insert.NewPartitionInsert(
			&insert.Insert{},
			1,
		),
		0,
		0,
	)

	dupOperator(
		deletion.NewPartitionDelete(
			&deletion.Deletion{},
			1,
		),
		0,
		0,
	)

	assertFilter := filter.NewArgument()
	defer assertFilter.Release()
	assertFilter.IsAssert = true
	duplicatedFilter := dupOperator(assertFilter, 0, 1).(*filter.Filter)
	defer duplicatedFilter.Release()
	require.True(t, duplicatedFilter.IsAssert)
}

func TestDupOperatorUnionAllMarker(t *testing.T) {
	source := unionall.NewArgument()
	defer source.Release()

	duplicated := dupOperator(source, 2, 4).(*unionall.UnionAll)
	defer duplicated.Release()
	require.Zero(t, duplicated.SequentialBranches)
	require.Equal(t, int32(2), duplicated.GetOperatorBase().ParallelID)
	require.Equal(t, int32(4), duplicated.GetOperatorBase().MaxParallel)

	sequential := unionall.NewArgument().WithSequentialBranches(2)
	defer sequential.Release()
	require.Panics(t, func() { dupOperator(sequential, 0, 1) })
}

func TestCompleteKeyShuffleCloneAndRemoteBoundary(t *testing.T) {
	c := NewMockCompile(t)
	defer c.proc.Free()
	source := shuffle.NewArgument()
	defer source.Release()
	source.BucketNum = 4
	source.DrainAllBuckets = true
	source.ShuffleType = int32(plan.ShuffleType_Hash)
	source.ShuffleKeyColumns = []int32{0, 2}
	clone := dupOperator(source, 0, 1).(*shuffle.Shuffle)
	defer clone.Release()
	defer clone.Free(c.proc, false, nil)
	require.Equal(t, source.ShuffleKeyColumns, clone.ShuffleKeyColumns)
	clone.ShuffleKeyColumns[0] = 1
	require.Equal(t, int32(0), source.ShuffleKeyColumns[0])
	_, _, err := convertToPipelineInstruction(source, c.proc, &scopeContext{}, 1)
	require.ErrorContains(t, err, "coordinator-local")
}

func TestConstructMergeGroupCarriesEmptyGroupingSetMetadata(t *testing.T) {
	groupNode := &plan.Node{GroupBy: []*plan.Expr{
		{Typ: plan.Type{Id: int32(types.T_varchar), Width: 20}},
		{Typ: plan.Type{Id: int32(types.T_int32)}},
		{Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true}},
	}}
	expandNode := &plan.Node{
		GroupingFlag: []bool{true, true, true, false, false, false},
		ExtraOptions: "grouping_set_expand:3",
	}

	merge := constructMergeGroup(groupNode, expandNode, nil, true)
	defer merge.Release()
	require.Equal(t, []int64{2}, merge.EmptyGroupingSetIDs)
	require.Equal(t, []types.Type{
		types.NewWithCharset(types.T_varchar, 20, 0, 0),
		types.T_int32.ToType(),
		types.T_int64.ToType(),
	}, merge.GroupByTypes)

	legacyGroupNode := &plan.Node{
		GroupBy:      groupNode.GroupBy[:2],
		GroupingFlag: []bool{false, false},
	}
	legacyMerge := constructMergeGroup(legacyGroupNode, &plan.Node{}, nil, true)
	defer legacyMerge.Release()
	require.True(t, legacyMerge.EmptyGroupingSet)
	require.Len(t, legacyMerge.GroupByTypes, 2)
}

func TestConstructRestrictForCheckConstraintNodes(t *testing.T) {
	assertExpr := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "_check_constraint_assert"},
	}}}
	notNullAssert := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "_not_null_assert"},
	}}}
	boolExpr := plan2.MakePlan2BoolConstExprWithType(true)
	for _, testCase := range []struct {
		node         *plan.Node
		wantFastPath bool
	}{
		{node: &plan.Node{NodeType: plan.Node_ASSERT, FilterList: []*plan.Expr{assertExpr}}, wantFastPath: true},
		{node: &plan.Node{NodeType: plan.Node_ASSERT, FilterList: []*plan.Expr{notNullAssert}}, wantFastPath: true},
		{node: &plan.Node{NodeType: plan.Node_ASSERT, FilterList: []*plan.Expr{boolExpr}}},
		{node: &plan.Node{NodeType: plan.Node_FILTER, FilterList: []*plan.Expr{boolExpr}, FilterIsBarrier: true}},
	} {
		node := testCase.node
		op := constructRestrict(node, plan2.DeepCopyExprList(node.FilterList))
		require.Len(t, op.FilterExprs, len(node.FilterList))
		require.False(t, op.IsEnd,
			"CHECK operators must return their surviving batch to downstream DML")
		require.Equal(t, testCase.wantFastPath, op.IsAssert)
	}
}

func TestIdentityProjectionOfChild(t *testing.T) {
	identity := []*plan.Expr{
		{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}},
		{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}},
	}
	child := []*plan.Expr{{}, {}}
	require.True(t, isIdentityProjectionOfChild(identity, child))
	require.False(t, isIdentityProjectionOfChild(identity[:1], child))
	nonIdentity := plan2.DeepCopyExprList(identity)
	nonIdentity[1].GetCol().ColPos = 0
	require.False(t, isIdentityProjectionOfChild(nonIdentity, child))
}

func TestHashBuildRowSelectionsForMembership(t *testing.T) {
	for _, tc := range []struct {
		name                               string
		kind                               plan.Node_JoinType
		right, residual, buildOutput, want bool
	}{
		{name: "left semi", kind: plan.Node_SEMI},
		{name: "left anti", kind: plan.Node_ANTI},
		{name: "right semi tracks matches", kind: plan.Node_SEMI, right: true, want: true},
		{name: "residual checks build rows", kind: plan.Node_ANTI, residual: true, want: true},
		{name: "build row projected", kind: plan.Node_SEMI, buildOutput: true, want: true},
		{name: "inner preserves duplicates", kind: plan.Node_INNER, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := hashjoin.NewArgument()
			defer j.Release()
			j.JoinType, j.IsRightJoin = tc.kind, tc.right
			j.EqConds = [][]*plan.Expr{{makeMarkJoinTestColumn(0, 0, false)}, {makeMarkJoinTestColumn(1, 0, false)}}
			j.ResultCols = []colexec.ResultPos{colexec.NewResultPos(0, 0)}
			if tc.buildOutput {
				j.ResultCols[0] = colexec.NewResultPos(1, 0)
			}
			if tc.residual {
				j.NonEqCond = &plan.Expr{}
			}
			b := constructBroadcastHashBuild(j, nil, 1)
			defer b.Release()
			sh := constructShuffleHashBuild(&plan.Node{}, j, nil)
			defer sh.Release()
			require.Equal(t, tc.want, b.NeedAllocateSels)
			require.Equal(t, tc.want, sh.NeedAllocateSels)
		})
	}
}

func TestJoinHashBuildTopologyPinsSpillToSingleConsumer(t *testing.T) {
	operators := []vm.Operator{
		&hashjoin.HashJoin{EqConds: [][]*plan.Expr{{}, {}}},
		&dedupjoin.DedupJoin{Conditions: [][]*plan.Expr{{}, {}}},
		&rightdedupjoin.RightDedupJoin{Conditions: [][]*plan.Expr{{}, {}}},
	}

	for _, operator := range operators {
		t.Run(operator.OpType().String(), func(t *testing.T) {
			broadcast := constructBroadcastHashBuild(operator, nil, 4)
			require.False(t, broadcast.IsShuffle)
			require.Equal(t, int32(4), broadcast.JoinMapRefCnt)
			broadcast.Release()

			shuffle := constructShuffleHashBuild(&plan.Node{}, operator, nil)
			require.True(t, shuffle.IsShuffle)
			require.Equal(t, int32(1), shuffle.JoinMapRefCnt)
			shuffle.Release()
		})
	}
}

func TestLocalDedupSpillAdmission(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		action                  plan.Node_OnDuplicateAction
		ctx                     *plan.DedupJoinCtx
		workers                 int
		remote, mandatory, want bool
	}{
		{name: "ordinary", action: plan.Node_FAIL, workers: 1, want: true},
		{name: "shared", action: plan.Node_FAIL, workers: 2},
		{name: "remote", action: plan.Node_FAIL, workers: 1, remote: true},
		{name: "required filter", action: plan.Node_FAIL, workers: 1, mandatory: true},
		{name: "old columns", action: plan.Node_FAIL, workers: 1, ctx: &plan.DedupJoinCtx{}},
		{name: "ignore", action: plan.Node_IGNORE, workers: 1},
		{name: "update", action: plan.Node_UPDATE, workers: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewMockCompile(t)
			c.addr = "cn1:6001"
			input := generateScopeWithRootOperator(c.proc, []vm.OpType{vm.TableScan})
			input.NodeInfo.Addr, input.NodeInfo.Mcpu = c.addr, 1
			if tc.remote {
				input.NodeInfo.Addr = "cn2:6001"
			}
			join := dedupjoin.NewArgument()
			join.Conditions = [][]*plan.Expr{nil, nil}
			join.OnDuplicateAction = tc.action
			probe := &Scope{Proc: c.proc, RootOp: join}
			probe.NodeInfo.Addr, probe.NodeInfo.Mcpu = c.addr, tc.workers
			node := &plan.Node{SpillMem: 1 << 20, DedupJoinCtx: tc.ctx,
				RuntimeFilterBuildList: []*plan.RuntimeFilterSpec{{Tag: 1, MustApply: tc.mandatory}}}
			c.compileBuildSideForBroadcastJoin(node, []*Scope{probe}, []*Scope{input})
			build := input.RootOp.(*hashbuild.HashBuild)
			require.False(t, build.IsShuffle)
			require.Equal(t, tc.want, build.LocalDedupSpill)
			if tc.want {
				require.Equal(t, node.SpillMem, build.SpillThreshold)
			}
			build.GetChildren(0).Release()
			build.Release()
			join.Release()
		})
	}
}

func TestLoopJoinBuildCarriesScalarRuntimeFilter(t *testing.T) {
	join := loopjoin.NewArgument()
	defer join.Release()
	join.JoinMapTag = 1
	spec := &plan.RuntimeFilterSpec{
		Tag: 42, UpperLimit: 1, ScalarPredicate: true,
	}

	op := constructJoinBuildOperator(
		&Compile{}, join, 1, []*plan.RuntimeFilterSpec{spec})
	build, ok := op.(*hashbuild.HashBuild)
	require.True(t, ok)
	defer build.Release()

	require.False(t, build.NeedHashMap)
	require.True(t, build.RuntimeFilterSpec.ScalarPredicate)
	require.Same(t, spec, build.RuntimeFilterSpec)
}

func TestConstructFuzzyFilterUsesFinalizedBuildSide(t *testing.T) {
	newNodes := func(side plan.Node_FuzzyBuildSide, tableCost, sinkCost float64) (
		*plan.Node, *plan.Node, *plan.Node, *plan.RuntimeFilterSpec,
	) {
		typ := plan.Type{Id: int32(types.T_int64)}
		spec := &plan.RuntimeFilterSpec{
			Tag:         1,
			BuildExpr:   &plan.Expr{Typ: typ},
			KeyEncoding: plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
		}
		node := &plan.Node{
			NodeType:       plan.Node_FUZZY_FILTER,
			FuzzyBuildSide: side,
			TableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "id", Typ: typ}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
			},
			RuntimeFilterBuildList: []*plan.RuntimeFilterSpec{spec},
		}
		tableScan := &plan.Node{
			NodeType: plan.Node_TABLE_SCAN,
			Stats:    &plan.Stats{Cost: tableCost},
			RuntimeFilterProbeList: []*plan.RuntimeFilterSpec{{
				Tag: 1, Expr: &plan.Expr{Typ: typ},
			}},
		}
		sinkScan := &plan.Node{
			NodeType: plan.Node_SINK_SCAN,
			Stats:    &plan.Stats{Cost: sinkCost},
		}
		return node, tableScan, sinkScan, spec
	}

	t.Run("sink decision survives rewritten cost ratio", func(t *testing.T) {
		node, tableScan, sinkScan, spec := newNodes(
			plan.Node_FUZZY_BUILD_SIDE_SINK, 8_192, 1_000_000)
		op := constructFuzzyFilter(node, tableScan, sinkScan)
		defer op.Release()

		require.Equal(t, 1, op.BuildIdx)
		require.Same(t, spec, op.RuntimeFilterSpec)
		require.Len(t, node.RuntimeFilterBuildList, 1)
		require.Len(t, tableScan.RuntimeFilterProbeList, 1)
	})

	t.Run("table decision overrides later cost drift", func(t *testing.T) {
		node, tableScan, sinkScan, _ := newNodes(
			plan.Node_FUZZY_BUILD_SIDE_TABLE, 1_000_000, 1)
		op := constructFuzzyFilter(node, tableScan, sinkScan)
		defer op.Release()

		require.Equal(t, 0, op.BuildIdx)
		require.Nil(t, op.RuntimeFilterSpec)
		require.Empty(t, node.RuntimeFilterBuildList)
		require.Empty(t, tableScan.RuntimeFilterProbeList)
	})

	t.Run("uses projected exact float identity type", func(t *testing.T) {
		node, tableScan, sinkScan, _ := newNodes(
			plan.Node_FUZZY_BUILD_SIDE_SINK, 10, 10)
		node.TableDef.Cols[0].Typ = plan.Type{Id: int32(types.T_float64)}
		identityType := plan.Type{Id: int32(types.T_varchar)}
		tableScan.ProjectList = []*plan.Expr{{Typ: identityType}}
		sinkScan.ProjectList = []*plan.Expr{{Typ: identityType}}

		op := constructFuzzyFilter(node, tableScan, sinkScan)
		defer op.Release()

		require.Equal(t, identityType, op.PkTyp)
	})

	t.Run("uses table projection when sink projection is absent", func(t *testing.T) {
		node, tableScan, sinkScan, _ := newNodes(
			plan.Node_FUZZY_BUILD_SIDE_TABLE, 10, 10)
		identityType := plan.Type{Id: int32(types.T_varchar)}
		tableScan.ProjectList = []*plan.Expr{{Typ: identityType}}

		op := constructFuzzyFilter(node, tableScan, sinkScan)
		defer op.Release()

		require.Equal(t, identityType, op.PkTyp)
	})
}

func TestConstructAggregateConfigIncludesGroupConcatMaxLen(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
		require.Equal(t, "group_concat_max_len", name)
		require.True(t, system)
		require.False(t, global)
		return uint64(5), nil
	})

	valueArg := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}}
	separatorArg := plan2.MakePlan2StringConstExprWithType("")
	args, config := constructTestAggregateConfig(&plan.Function{
		Func: &plan.ObjectRef{ObjName: plan2.NameGroupConcat},
		Args: []*plan.Expr{valueArg, separatorArg},
	}, proc)

	require.Equal(t, []*plan.Expr{valueArg}, args)
	require.Equal(t, aggexec.EncodeGroupConcatConfig("", 5), config)
}

func TestGroupConcatMaxLenAsUint64(t *testing.T) {
	tests := []struct {
		name  string
		value interface{}
		want  uint64
		ok    bool
	}{
		{name: "int", value: int(5), want: 5, ok: true},
		{name: "negative int", value: int(-1)},
		{name: "uint", value: uint(5), want: 5, ok: true},
		{name: "int8", value: int8(5), want: 5, ok: true},
		{name: "negative int8", value: int8(-1)},
		{name: "uint8", value: uint8(5), want: 5, ok: true},
		{name: "int16", value: int16(5), want: 5, ok: true},
		{name: "negative int16", value: int16(-1)},
		{name: "uint16", value: uint16(5), want: 5, ok: true},
		{name: "int32", value: int32(5), want: 5, ok: true},
		{name: "negative int32", value: int32(-1)},
		{name: "uint32", value: uint32(5), want: 5, ok: true},
		{name: "int64", value: int64(5), want: 5, ok: true},
		{name: "negative int64", value: int64(-1)},
		{name: "uint64", value: uint64(5), want: 5, ok: true},
		{name: "float", value: float64(5)},
		{name: "string", value: "5"},
		{name: "nil", value: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := groupConcatMaxLenAsUint64(tt.value)
			require.Equal(t, tt.want, got)
			require.Equal(t, tt.ok, ok)
		})
	}
}

func TestConstructAggregateConfigPreservesOrderedGroupConcatArgs(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
		require.Equal(t, "group_concat_max_len", name)
		require.True(t, system)
		require.False(t, global)
		return int64(5), nil
	})

	valueArg := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}}
	orderArg := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}}
	args, config := constructTestAggregateConfig(&plan.Function{
		Func:      &plan.ObjectRef{ObjName: plan2.NameGroupConcat},
		Args:      []*plan.Expr{valueArg, orderArg},
		AggConfig: testOrderedGroupConcatConfig(),
	}, proc)

	require.Equal(t, []*plan.Expr{valueArg, orderArg}, args)
	payload := aggexec.EncodeGroupConcatOrderPayload(
		1, []byte{byte(plan.OrderBySpec_ASC)}, []uint32{1}, ",")
	require.Equal(t, aggexec.EncodeGroupConcatOrderedConfig(payload, 5), config)
}

func TestConstructAggregateConfigApproxPercentileWithinGroup(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	value := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}}
	percentile := plan2.MakePlan2Float64ConstExprWithType(0.25)
	for _, tc := range []struct {
		name       string
		planConfig []byte
		want       string
	}{
		{name: "ordinary form", want: "0.25"},
		{name: "ordered ascending", planConfig: []byte{0}, want: "0.25"},
		{name: "ordered descending", planConfig: []byte{1}, want: "DESC:0.25"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fn := &plan.Function{
				Func: &plan.ObjectRef{ObjName: plan2.NameApproxPercentile},
				Args: []*plan.Expr{value, percentile},
			}
			require.NoError(t, splitTestCall(fn))
			fn.AggConfig.GetPercentile().WithinGroup = tc.planConfig != nil
			fn.AggConfig.GetPercentile().Descending = len(tc.planConfig) == 1 && tc.planConfig[0] == 1
			args, config := constructTestAggregateConfig(fn, proc)
			require.Equal(t, []*plan.Expr{value}, args)
			require.Equal(t, tc.want, string(config))
		})
	}
}

func TestConstructAggregateConfigOrderedPercentile(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	value := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}}
	percentile := plan2.MakePlan2Float64ConstExprWithType(0.95)
	fn := &plan.Function{
		Func: &plan.ObjectRef{ObjName: plan2.NamePercentileCont},
		Args: []*plan.Expr{value, percentile},
	}
	require.NoError(t, splitTestCall(fn))
	fn.AggConfig.GetPercentile().Descending = true
	args, config := constructTestAggregateConfig(fn, proc)

	require.Equal(t, []*plan.Expr{value}, args)
	require.Equal(t, aggexec.EncodeOrderedPercentileConfig([]byte("0.95"), true), config)

	args, config = constructTestAggregateConfig(&plan.Function{
		Func: &plan.ObjectRef{ObjName: plan2.NamePercentileDisc},
		Args: []*plan.Expr{value, plan2.MakePlan2Float64ConstExprWithType(0)},
	}, proc)
	require.Equal(t, []*plan.Expr{value}, args)
	require.Equal(t, aggexec.EncodeOrderedPercentileConfig([]byte("0"), false), config)
}

func TestConstructAggregateConfigPreparedPercentile(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte("0.25"), false, proc.Mp()))
	defer params.Free(proc.Mp())
	proc.SetPrepareParams(params)

	value := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}}
	for _, tc := range []struct {
		name string
		want []byte
	}{
		{name: plan2.NameApproxPercentile, want: []byte("0.25")},
		{name: plan2.NamePercentileCont, want: aggexec.EncodeOrderedPercentileConfig([]byte("0.25"), false)},
		{name: plan2.NamePercentileDisc, want: aggexec.EncodeOrderedPercentileConfig([]byte("0.25"), false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			percentile := &plan.Expr{
				Typ:  plan.Type{Id: int32(types.T_text)},
				Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
			}
			bound, err := plan2.BindFuncExprImplByPlanExpr(
				context.Background(), tc.name, []*plan.Expr{value, percentile})
			require.NoError(t, err)
			args, config := constructTestAggregateConfig(bound.GetF(), proc)
			require.Equal(t, []*plan.Expr{value}, args)
			require.Equal(t, tc.want, config)
		})
	}
}

func TestConstructAggregateConfigPreparedPercentileExpression(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	value := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}}
	parameter := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_text)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}
	percent := plan2.MakePlan2Float64ConstExprWithType(100)
	configExpr, err := plan2.BindFuncExprImplByPlanExpr(
		context.Background(), "/", []*plan.Expr{parameter, percent})
	require.NoError(t, err)

	for _, tc := range []struct {
		name string
		want []byte
	}{
		{name: plan2.NameApproxPercentile, want: []byte("0.5")},
		{name: plan2.NamePercentileCont, want: aggexec.EncodeOrderedPercentileConfig([]byte("0.5"), false)},
		{name: plan2.NamePercentileDisc, want: aggexec.EncodeOrderedPercentileConfig([]byte("0.5"), false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bound, bindErr := plan2.BindFuncExprImplByPlanExpr(
				context.Background(), tc.name, []*plan.Expr{value, plan2.DeepCopyExpr(configExpr)})
			require.NoError(t, bindErr)
			original := plan2.DeepCopyExpr(bound.GetF().Args[1])

			check := func(param []byte, isNull bool) ([]byte, error) {
				params := vector.NewVec(types.T_text.ToType(), proc.Mp())
				require.NoError(t, vector.AppendBytes(params, param, isNull, proc.Mp()))
				proc.SetPrepareParams(params)
				baseline := proc.Mp().CurrNB()
				_, config, configErr := constructTestAggregateConfigWithError(bound.GetF(), proc)
				require.Equal(t, baseline, proc.Mp().CurrNB())
				proc.SetPrepareParams(nil)
				params.Free(proc.Mp())
				return config, configErr
			}

			config, configErr := check([]byte("50"), false)
			require.NoError(t, configErr)
			require.Equal(t, tc.want, config)

			_, configErr = check([]byte("150"), false)
			require.ErrorContains(t, configErr, "must be finite and in [0,1]")
			_, configErr = check(nil, true)
			require.ErrorContains(t, configErr, "cannot be NULL")
			// A textual NaN is a MySQL nonnumeric string, hence zero.
			// Actual IEEE NaN/Inf rejection is covered by config-vector tests.
			config, configErr = check([]byte("NaN"), false)
			require.NoError(t, configErr)
			zero := []byte("0")
			if tc.name != plan2.NameApproxPercentile {
				zero = aggexec.EncodeOrderedPercentileConfig(zero, false)
			}
			require.Equal(t, zero, config)

			config, configErr = check([]byte("50"), false)
			require.NoError(t, configErr)
			require.Equal(t, tc.want, config)
			require.Equal(t, original, bound.GetF().AggConfig.GetPercentile().GetFraction(),
				"prepared execution must not mutate the cached expression")
		})
	}
}

func TestConstructAggregateConfigPreparedPercentileExpressionDivisionByZero(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte("50"), false, proc.Mp()))
	defer params.Free(proc.Mp())
	proc.SetPrepareParams(params)

	parameter := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_text)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}
	configExpr, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "/", []*plan.Expr{
		parameter,
		plan2.MakePlan2Float64ConstExprWithType(0),
	})
	require.NoError(t, err)
	value := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}}
	bound, err := plan2.BindFuncExprImplByPlanExpr(
		context.Background(), plan2.NamePercentileCont, []*plan.Expr{value, configExpr})
	require.NoError(t, err)

	_, _, err = constructTestAggregateConfigWithError(bound.GetF(), proc)
	require.Error(t, err)
}

func TestConstructAggregateConfigPreparedDecimalPercentilePreservesPrecision(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	parameter := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_text)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}
	decimalType := types.New(types.T_decimal128, 19, 18)
	configExpr, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "cast", []*plan.Expr{
		parameter,
		{
			Typ:  plan2.MakePlan2Type(&decimalType),
			Expr: &plan.Expr_T{T: &plan.TargetType{}},
		},
	})
	require.NoError(t, err)
	configExpr.GetF().SyntaxExplicitCast = true
	value := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}}

	for _, tc := range []struct {
		name string
		want []byte
	}{
		{name: plan2.NameApproxPercentile, want: []byte("0.500000000000000001")},
		{name: plan2.NamePercentileCont, want: aggexec.EncodeOrderedPercentileConfig([]byte("0.500000000000000001"), false)},
		{name: plan2.NamePercentileDisc, want: aggexec.EncodeOrderedPercentileConfig([]byte("0.500000000000000001"), false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bound, bindErr := plan2.BindFuncExprImplByPlanExpr(
				context.Background(), tc.name, []*plan.Expr{value, plan2.DeepCopyExpr(configExpr)})
			require.NoError(t, bindErr)
			require.Equal(t, int32(types.T_decimal128), bound.GetF().Args[1].Typ.Id)

			check := func(param string) ([]byte, error) {
				params := vector.NewVec(types.T_text.ToType(), proc.Mp())
				require.NoError(t, vector.AppendBytes(params, []byte(param), false, proc.Mp()))
				proc.SetPrepareParams(params)
				baseline := proc.Mp().CurrNB()
				_, config, configErr := constructTestAggregateConfigWithError(bound.GetF(), proc)
				require.Equal(t, baseline, proc.Mp().CurrNB())
				proc.SetPrepareParams(nil)
				params.Free(proc.Mp())
				return config, configErr
			}

			config, configErr := check("0.500000000000000001")
			require.NoError(t, configErr)
			require.Equal(t, tc.want, config)

			_, configErr = check("1.000000000000000001")
			require.ErrorContains(t, configErr,
				"must be in [0,1], got 1.000000000000000001")
		})
	}
}

func TestPreflightPercentileConfigsReturnsPreparedValueError(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	value := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}}
	for _, test := range []struct {
		name       string
		function   string
		descending bool
		wantConfig []byte
	}{
		{name: "ordinary approx", function: plan2.NameApproxPercentile, wantConfig: []byte("0.25")},
		{name: "ordered approx descending", function: plan2.NameApproxPercentile, descending: true, wantConfig: aggexec.EncodeApproxPercentileConfig([]byte("0.25"), true)},
		{name: "continuous", function: plan2.NamePercentileCont},
		{name: "discrete", function: plan2.NamePercentileDisc},
	} {
		t.Run(test.name, func(t *testing.T) {
			percentile := &plan.Expr{
				Typ:  plan.Type{Id: int32(types.T_text)},
				Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
			}
			bound, err := plan2.BindFuncExprImplByPlanExpr(
				context.Background(), test.function,
				[]*plan.Expr{value, percentile})
			require.NoError(t, err)
			percentileConfigOf(bound.GetF()).Descending = test.descending
			node := &plan.Node{AggList: []*plan.Expr{bound}}

			check := func(param []byte, isNull bool) error {
				params := vector.NewVec(types.T_text.ToType(), proc.Mp())
				require.NoError(t, vector.AppendBytes(params, param, isNull, proc.Mp()))
				proc.SetPrepareParams(params)
				baseline := proc.Mp().CurrNB()
				err := preflightTestPercentileConfigs(node, proc)
				require.Equal(t, baseline, proc.Mp().CurrNB(),
					"preflight evaluation must release its temporary vector")
				proc.SetPrepareParams(nil)
				params.Free(proc.Mp())
				return err
			}

			err = check([]byte("1.5"), false)
			require.ErrorContains(t, err,
				"percentile argument of "+test.function+" must be finite and in [0,1]")
			err = check(nil, true)
			require.ErrorContains(t, err,
				"percentile argument of "+test.function+" cannot be NULL")

			params := vector.NewVec(types.T_text.ToType(), proc.Mp())
			require.NoError(t, vector.AppendBytes(params, []byte("0.25"), false, proc.Mp()))
			proc.SetPrepareParams(params)
			baseline := proc.Mp().CurrNB()
			require.NoError(t, preflightTestPercentileConfigs(node, proc),
				"the same prepared aggregate must remain reusable after rejected executions")
			require.Equal(t, baseline, proc.Mp().CurrNB())
			if test.wantConfig != nil {
				_, config, configErr := constructTestAggregateConfigWithError(bound.GetF(), proc)
				require.NoError(t, configErr)
				require.Equal(t, test.wantConfig, config)
				require.Equal(t, baseline, proc.Mp().CurrNB())
			}
			proc.SetPrepareParams(nil)
			params.Free(proc.Mp())
		})
	}
}

func TestConstructAggregateConfigOrderedPercentileNormalizesStaticCast(t *testing.T) {
	for _, tc := range []struct {
		name string
		fn   string
		desc bool
	}{
		{name: "continuous ascending", fn: plan2.NamePercentileCont},
		{name: "discrete descending", fn: plan2.NamePercentileDisc, desc: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := plan2.NewMockCompilerContext(false, newPlanTestProcess(t))
			direction := ""
			if tc.desc {
				direction = " desc"
			}
			stmt, err := parsers.ParseOne(
				context.Background(),
				dialect.MYSQL,
				"select "+tc.fn+"(0.5) within group (order by n_nationkey"+direction+") from nation",
				1,
			)
			require.NoError(t, err)
			defer stmt.Free()
			queryPlan, err := plan2.BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)

			var percentileFn *plan.Function
			for _, node := range queryPlan.GetQuery().GetNodes() {
				for _, aggregate := range node.GetAggList() {
					if fn := aggregate.GetF(); fn != nil && fn.GetFunc().GetObjName() == tc.fn {
						percentileFn = fn
					}
				}
			}
			require.NotNil(t, percentileFn)
			require.Len(t, percentileFn.GetArgs(), 1)
			fraction := percentileFn.GetAggConfig().GetPercentile().GetFraction()
			require.NotNil(t, fraction.GetF(), "raw planner output should retain the static cast")
			originalConfigExpr := plan2.DeepCopyExpr(fraction)

			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			defer proc.Free()
			args, config := constructTestAggregateConfig(percentileFn, proc)
			require.Len(t, args, 1)
			require.Equal(t,
				aggexec.EncodeOrderedPercentileConfig([]byte("0.5"), tc.desc),
				config)
			require.Equal(t, originalConfigExpr, percentileFn.GetAggConfig().GetPercentile().GetFraction())
		})
	}
}

func TestConstructAggregateConfigApproxPercentileNormalizesStaticCast(t *testing.T) {
	ctx := plan2.NewMockCompilerContext(false, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(
		context.Background(), dialect.MYSQL,
		"select approx_percentile(0.5) within group (order by n_nationkey) from nation", 1)
	require.NoError(t, err)
	defer stmt.Free()
	queryPlan, err := plan2.BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)

	var percentileFn *plan.Function
	for _, node := range queryPlan.GetQuery().GetNodes() {
		for _, aggregate := range node.GetAggList() {
			if fn := aggregate.GetF(); fn != nil && fn.GetFunc().GetObjName() == plan2.NameApproxPercentile {
				percentileFn = fn
			}
		}
	}
	require.NotNil(t, percentileFn)
	require.Len(t, percentileFn.GetArgs(), 1)
	require.NotNil(t, percentileFn.GetAggConfig().GetPercentile().GetFraction().GetF(),
		"raw planner output should retain the static cast")

	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	args, config := constructTestAggregateConfig(percentileFn, proc)
	require.Len(t, args, 1)
	require.Equal(t, []byte("0.5"), config)
}

func TestConstructAggregateConfigOrderedPercentileRejectsInvalidInput(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	value := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}}
	percentile := plan2.MakePlan2Float64ConstExprWithType(0.5)
	percentileColumn := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_float64)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}},
	}

	for _, fn := range []string{plan2.NamePercentileCont, plan2.NamePercentileDisc} {
		t.Run(fn+" wrong argument count", func(t *testing.T) {
			_, _, err := constructTestAggregateConfigWithError(&plan.Function{
				Func: &plan.ObjectRef{ObjName: fn},
				Args: []*plan.Expr{value},
			}, proc)
			require.ErrorContains(t, err, "requires a value and percentile argument")
		})
		t.Run(fn+" nonconstant percentile", func(t *testing.T) {
			_, _, err := constructTestAggregateConfigWithError(&plan.Function{
				Func: &plan.ObjectRef{ObjName: fn},
				Args: []*plan.Expr{value, percentileColumn},
			}, proc)
			require.ErrorContains(t, err, "must be a constant")
		})
	}

	args, config := constructTestAggregateConfig(&plan.Function{
		Func: &plan.ObjectRef{ObjName: plan2.NamePercentileCont},
		Args: []*plan.Expr{value, percentile},
	}, proc)
	require.Equal(t, []*plan.Expr{value}, args)
	require.Equal(t, aggexec.EncodeOrderedPercentileConfig([]byte("0.5"), false), config)
}

func TestDupHashBuildPreservesNullTracking(t *testing.T) {
	source := hashbuild.NewArgument()
	defer source.Release()
	source.TrackNullKeys = true
	source.AuxiliaryRowIdColIdx = 4

	duplicated := dupOperator(source, 0, 1).(*hashbuild.HashBuild)
	defer duplicated.Release()
	require.True(t, duplicated.TrackNullKeys)
	require.Equal(t, source.AuxiliaryRowIdColIdx, duplicated.AuxiliaryRowIdColIdx)
}

func TestAuxiliaryArbitrationRemoteCodec(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	ctx := &scopeContext{id: 1}
	for _, buildMode := range []bool{false, true} {
		t.Run(map[bool]string{false: "join", true: "build"}[buildMode], func(t *testing.T) {
			intType := types.T_int32.ToType()
			key := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}
			var original vm.Operator
			if buildMode {
				op := hashbuild.NewArgument()
				op.Conditions = []*plan.Expr{key}
				op.NeedHashMap, op.NeedBatches, op.NeedAllocateSels = true, true, true
				op.IsDedup, op.OnDuplicateAction = true, plan.Node_IGNORE
				op.DelColIdx, op.DedupDeleteMarkerColIdx, op.AuxiliaryRowIdColIdx = 1, 2, 4
				original = op
			} else {
				op := dedupjoin.NewArgument()
				op.Conditions = [][]*plan.Expr{{key}, {key}}
				op.LeftTypes = []types.Type{intType}
				op.RightTypes = []types.Type{intType, intType, types.T_bool.ToType(), intType}
				op.Result = []colexec.ResultPos{colexec.NewResultPos(1, 3)}
				op.OnDuplicateAction = plan.Node_IGNORE
				op.DelColIdx, op.DedupDeleteMarkerColIdx, op.AuxiliaryRowIdColIdx = 1, 2, 4
				original = op
			}
			defer original.Release()
			_, instruction, err := convertToPipelineInstruction(original, proc, ctx, 1)
			require.NoError(t, err)
			data, err := instruction.Marshal()
			require.NoError(t, err)
			var wire pipeline.Instruction
			require.NoError(t, wire.Unmarshal(data))
			restored, err := convertToVmOperator(&wire, ctx, nil)
			require.NoError(t, err)
			defer restored.Release()
			if buildMode {
				op := restored.(*hashbuild.HashBuild)
				require.Equal(t, int32(4), op.AuxiliaryRowIdColIdx)
				require.Equal(t, int32(2), op.DedupDeleteMarkerColIdx)
				require.Equal(t, int32(1), op.DelColIdx)
			} else {
				op := restored.(*dedupjoin.DedupJoin)
				require.Equal(t, int32(4), op.AuxiliaryRowIdColIdx)
				require.Equal(t, int32(2), op.DedupDeleteMarkerColIdx)
				require.Equal(t, int32(1), op.DelColIdx)
			}
		})
	}
}

func TestDupSetOperatorPreservesPhysicalEqualityKeys(t *testing.T) {
	source := intersectall.NewArgument()
	defer source.Release()
	source.KeyExprs = []*plan.Expr{plan2.MakePlan2Int64ConstExprWithType(7)}

	duplicated := dupOperator(source, 0, 1).(*intersectall.IntersectAll)
	defer duplicated.Release()
	require.Equal(t, source.KeyExprs, duplicated.KeyExprs)
}

func TestDupMinusAllPreservesPhysicalEqualityKeys(t *testing.T) {
	source := minusall.NewArgument()
	defer source.Release()
	source.KeyExprs = []*plan.Expr{plan2.MakePlan2Int64ConstExprWithType(9)}

	duplicated := dupOperator(source, 0, 1).(*minusall.MinusAll)
	defer duplicated.Release()
	require.Equal(t, source.KeyExprs, duplicated.KeyExprs)
}

func TestDupOperatorMergeTop(t *testing.T) {
	op := mergetop.NewArgument()
	op.Limit = plan2.MakePlan2Int64ConstExprWithType(10)
	op.Fs = []*plan.OrderBySpec{{Flag: plan.OrderBySpec_DESC}}
	result := dupOperator(op, 0, 1)
	if result == nil {
		t.Fatal("dupOperator returned nil for MergeTop")
	}
	dupOp := result.(*mergetop.MergeTop)
	if dupOp.Limit != op.Limit {
		t.Errorf("Limit mismatch")
	}
}

func TestDupOperatorMergeOrder(t *testing.T) {
	op := mergeorder.NewArgument()
	op.OrderBySpecs = []*plan.OrderBySpec{{Flag: plan.OrderBySpec_ASC}}
	op.SpillThreshold = 1234
	result := dupOperator(op, 0, 1)
	if result == nil {
		t.Fatal("dupOperator returned nil for MergeOrder")
	}
	dupOp := result.(*mergeorder.MergeOrder)
	if len(dupOp.OrderBySpecs) != len(op.OrderBySpecs) {
		t.Errorf("OrderBySpecs length mismatch: got %d, want %d", len(dupOp.OrderBySpecs), len(op.OrderBySpecs))
	}
	if dupOp.SpillThreshold != op.SpillThreshold {
		t.Errorf("SpillThreshold mismatch: got %d, want %d", dupOp.SpillThreshold, op.SpillThreshold)
	}
}

func TestDupOperatorWindowPreservesSpillThreshold(t *testing.T) {
	op := windowop.NewArgument()
	defer op.Release()
	op.SpillThreshold = 1234

	duplicated := dupOperator(op, 0, 1).(*windowop.Window)
	defer duplicated.Release()
	require.Equal(t, op.SpillThreshold, duplicated.SpillThreshold)
}

func TestDupOperatorOrderPreservesSpecsAndAllocationContract(t *testing.T) {
	op := order.NewArgument()
	defer op.Release()
	op.OrderBySpec = []*plan.OrderBySpec{{Flag: plan.OrderBySpec_DESC}}

	duplicated := dupOperator(op, 0, 1).(*order.Order)
	defer duplicated.Release()
	require.Equal(t, op.OrderBySpec, duplicated.OrderBySpec)
	_, ownsAllocation := any(duplicated).(executionAllocationAccountOwner)
	require.True(t, ownsAllocation)
}

func TestDupOperatorPartitionMultiUpdate(t *testing.T) {
	innerOp := multi_update.NewArgument()
	op := multi_update.NewPartitionMultiUpdate(innerOp)
	result := dupOperator(op, 0, 1)
	if result == nil {
		t.Fatal("dupOperator returned nil for PartitionMultiUpdate")
	}
}

func TestPartitionConstructionAndDuplicationPreserveHashConfiguration(t *testing.T) {
	node := &plan.Node{
		PartitionAlgorithm: plan.Node_PARTITION_ALGORITHM_HASH,
		SpillMem:           4096,
		OrderBy:            []*plan.OrderBySpec{{Flag: plan.OrderBySpec_DESC}},
	}
	op := constructPartition(node)
	require.Equal(t, node.PartitionAlgorithm, op.Algorithm)
	require.Equal(t, node.SpillMem, op.SpillMem)

	duplicated := dupOperator(op, 0, 1).(*partition.Partition)
	defer duplicated.Release()
	require.Equal(t, op.Algorithm, duplicated.Algorithm)
	require.Equal(t, op.SpillMem, duplicated.SpillMem)
}

func TestPartitionIndexInsertRequiresExplicitRouting(t *testing.T) {
	// ON DELETE SET NULL can retain extra FK columns on a plain index insert.
	// The projection width alone cannot distinguish them from partition keys.
	node := &plan.Node{
		NodeType: plan.Node_INSERT,
		InsertCtx: &plan.InsertCtx{TableDef: &plan.TableDef{
			FeatureFlag: features.IndexTable,
			Cols:        []*plan.ColDef{{}, {}},
		}},
		ProjectList: []*plan.Expr{{}, {}, {}},
	}
	require.False(t, isPartitionIndexInsert(node))

	node.InsertCtx.PartitionIndexRouting = true
	require.True(t, isPartitionIndexInsert(node))
	copied := plan2.DeepCopyInsertCtx(node.InsertCtx)
	data, err := copied.Marshal()
	require.NoError(t, err)
	node.InsertCtx = &plan.InsertCtx{}
	require.NoError(t, node.InsertCtx.Unmarshal(data))
	require.True(t, isPartitionIndexInsert(node))
}

func TestHasPartitionedUpdateTargetChecksEveryMainContext(t *testing.T) {
	contexts := []*plan.UpdateCtx{
		{TableDef: &plan.TableDef{TblId: 1}},
		{TableDef: &plan.TableDef{TblId: 2, FeatureFlag: features.Partitioned}},
		{TableDef: &plan.TableDef{TblId: 3, FeatureFlag: features.IndexTable}},
	}
	require.True(t, hasPartitionedUpdateTarget(contexts))

	contexts[1].TableDef.FeatureFlag = 0
	contexts[2].TableDef.FeatureFlag = features.Partitioned | features.IndexTable
	require.False(t, hasPartitionedUpdateTarget(contexts))
}

func TestDupOperatorMultiUpdateCountDeleteAffectRows(t *testing.T) {
	op := multi_update.NewArgument()
	op.Action = multi_update.UpdateWriteTable
	op.IsOnduplicateKeyUpdate = true
	op.CountDeleteAffectRows = true
	op.RejectZeroTemporal = true
	result := dupOperator(op, 0, 1)
	if result == nil {
		t.Fatal("dupOperator returned nil for MultiUpdate")
	}
	dupOp := result.(*multi_update.MultiUpdate)
	if !dupOp.CountDeleteAffectRows {
		t.Error("CountDeleteAffectRows not preserved by dupOperator")
	}
	if dupOp.Action != op.Action {
		t.Errorf("Action mismatch: got %v, want %v", dupOp.Action, op.Action)
	}
	if dupOp.IsOnduplicateKeyUpdate != op.IsOnduplicateKeyUpdate {
		t.Errorf("IsOnduplicateKeyUpdate mismatch: got %v, want %v",
			dupOp.IsOnduplicateKeyUpdate, op.IsOnduplicateKeyUpdate)
	}
	if !dupOp.RejectZeroTemporal {
		t.Error("RejectZeroTemporal not preserved by dupOperator")
	}
}

func TestDupOperatorPreInsertState(t *testing.T) {
	op := preinsert.NewArgument()
	op.RejectZeroTemporal = true
	op.TrackAutoIncrementGenerated = true
	op.AutoIncrementGeneratedColumn = 4
	op.HasTargetSelector = true
	op.TargetRowNumberCol = 7
	op.TargetActiveCol = 8
	op.TargetRowIDCol = 9
	result := dupOperator(op, 0, 1)
	require.NotNil(t, result)
	cloned := result.(*preinsert.PreInsert)
	require.True(t, cloned.RejectZeroTemporal)
	require.True(t, cloned.TrackAutoIncrementGenerated)
	require.Equal(t, int32(4), cloned.AutoIncrementGeneratedColumn)
	require.True(t, cloned.HasTargetSelector)
	require.Equal(t, int32(7), cloned.TargetRowNumberCol)
	require.Equal(t, int32(8), cloned.TargetActiveCol)
	require.Equal(t, int32(9), cloned.TargetRowIDCol)
}

func TestRefreshZeroTemporalWritePolicy(t *testing.T) {
	pre := preinsert.NewArgument()
	pre.RejectZeroTemporal = true
	multi := multi_update.NewArgument()
	multi.RejectZeroTemporal = true
	multi.AppendChild(pre)

	require.NoError(t, refreshZeroTemporalWritePolicy(multi, false))
	require.False(t, multi.RejectZeroTemporal)
	require.False(t, pre.RejectZeroTemporal)

	require.NoError(t, refreshZeroTemporalWritePolicy(multi, true))
	require.True(t, multi.RejectZeroTemporal)
	require.True(t, pre.RejectZeroTemporal)
}

func TestDupOperatorDispatchRecCTE(t *testing.T) {
	op := dispatch.NewArgument()
	op.RecCTE = true
	op.RecSink = true
	op.IsSink = true
	result := dupOperator(op, 0, 1)
	if result == nil {
		t.Fatal("dupOperator returned nil for Dispatch")
	}
	dupOp := result.(*dispatch.Dispatch)
	if dupOp.RecCTE != op.RecCTE {
		t.Errorf("RecCTE mismatch: got %v, want %v", dupOp.RecCTE, op.RecCTE)
	}
}

func TestConstructTimeWindowUsesRegularSumForCountCache(t *testing.T) {
	arg := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 0, ColPos: 1},
		},
	}
	ts := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_datetime)},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 0, ColPos: 0},
		},
	}
	node := &plan.Node{
		AggList: []*plan.Expr{
			{
				Typ: plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{
							Obj:     function.AggSumOverloadID,
							ObjName: "sum",
						},
						Args: []*plan.Expr{arg},
					},
				},
			},
		},
		GroupBy:   []*plan.Expr{ts},
		Timestamp: ts,
		Interval:  makeTimeWindowIntervalExpr(1, "second"),
	}

	timeWin := constructTimeWindow(context.Background(), node, nil)
	require.Len(t, timeWin.Aggs, 1)
	require.Equal(t, int64(function.AggSumOverloadID), timeWin.Aggs[0].GetAggID())
	require.Equal(t, types.T_int64, timeWin.Types[0].Oid)
}

func TestConstructTimeWindowUsesRegularSumForPartialSum(t *testing.T) {
	arg := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_decimal128), Width: 38, Scale: 0},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 0, ColPos: 1},
		},
	}
	ts := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_datetime)},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 0, ColPos: 0},
		},
	}
	node := &plan.Node{
		AggList: []*plan.Expr{
			{
				Typ: plan.Type{Id: int32(types.T_uint64)},
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{
							Obj:     function.AggSumOverloadID,
							ObjName: "sum",
						},
						Args: []*plan.Expr{arg},
					},
				},
			},
		},
		GroupBy:   []*plan.Expr{ts},
		Timestamp: ts,
		Interval:  makeTimeWindowIntervalExpr(1, "second"),
	}

	timeWin := constructTimeWindow(context.Background(), node, nil)
	require.Len(t, timeWin.Aggs, 1)
	require.Equal(t, int64(function.AggSumOverloadID), timeWin.Aggs[0].GetAggID())
	require.Equal(t, types.T_decimal128, timeWin.Types[0].Oid)
}

func TestConstructTimeWindowApproxPercentileConfig(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	fn, err := function.GetFunctionByName(context.Background(), plan2.NameApproxPercentile, []types.Type{
		types.T_int32.ToType(), types.T_float64.ToType(),
	})
	require.NoError(t, err)

	for _, tc := range []struct {
		name       string
		percentile *plan.Expr
		want       string
	}{
		{name: "lower endpoint", percentile: plan2.MakePlan2Float64ConstExprWithType(0), want: "0"},
		{name: "upper endpoint", percentile: plan2.MakePlan2Float64ConstExprWithType(1), want: "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := makeTimeWindowAggNode(fn.GetEncodedOverloadID(), plan2.NameApproxPercentile, tc.percentile)
			arg := constructTimeWindow(context.Background(), node, proc)
			require.Len(t, arg.Aggs, 1)
			require.Len(t, arg.Aggs[0].GetArgExpressions(), 1)
			require.Equal(t, tc.want, string(arg.Aggs[0].GetExtraConfig()))
		})
	}
}

func TestConstructTimeWindowApproxPercentileRejectsInvalidConfig(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	fn, err := function.GetFunctionByName(context.Background(), plan2.NameApproxPercentile, []types.Type{
		types.T_int32.ToType(), types.T_float64.ToType(),
	})
	require.NoError(t, err)
	nonConstant := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_float64)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 2}},
	}

	for _, tc := range []struct {
		name       string
		percentile *plan.Expr
		want       string
	}{
		{
			name:       "below range",
			percentile: plan2.MakePlan2Float64ConstExprWithType(-0.01),
			want:       "invalid input: percentile argument of approx_percentile must be finite and in [0,1], got -0.01",
		},
		{
			name:       "above range",
			percentile: plan2.MakePlan2Float64ConstExprWithType(1.01),
			want:       "invalid input: percentile argument of approx_percentile must be finite and in [0,1], got 1.01",
		},
		{
			name:       "non constant",
			percentile: nonConstant,
			want:       "invalid input: percentile argument of approx_percentile must be a constant or parameter",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := makeTimeWindowAggNode(fn.GetEncodedOverloadID(), plan2.NameApproxPercentile, tc.percentile)
			require.NotPanics(t, func() {
				err = validateTestAggregateConfigs(node, proc)
			})
			require.ErrorContains(t, err, tc.want)
			require.NotContains(t, err.Error(), "operator.go")
		})
	}
}

func TestCompileRejectsInvalidAggregateConfigWithoutPanicFrames(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	fn, err := function.GetFunctionByName(context.Background(), plan2.NameApproxPercentile, []types.Type{
		types.T_int32.ToType(), types.T_float64.ToType(),
	})
	require.NoError(t, err)
	node := makeTimeWindowAggNode(
		fn.GetEncodedOverloadID(),
		plan2.NameApproxPercentile,
		plan2.MakePlan2Float64ConstExprWithType(-0.01),
	)
	node.NodeType = plan.Node_TIME_WINDOW

	c := &Compile{proc: proc}
	_, err = c.compilePlanScopeWithUnionAllDemand(
		0, 0, []*plan.Node{node}, false)
	require.ErrorContains(t, err,
		"invalid input: percentile argument of approx_percentile")
	require.NotContains(t, err.Error(), "operator.go")
	require.NotContains(t, err.Error(), "compile.go")
}

func TestCompileValidatesAggregateConfigsBeforeBuildingEachOperator(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	fn, err := function.GetFunctionByName(context.Background(), plan2.NameApproxPercentile, []types.Type{
		types.T_int32.ToType(), types.T_float64.ToType(),
	})
	require.NoError(t, err)

	newInvalidAggregate := func() *plan.Expr {
		return makeTimeWindowAggNode(
			fn.GetEncodedOverloadID(),
			plan2.NameApproxPercentile,
			plan2.MakePlan2Float64ConstExprWithType(-0.01),
		).AggList[0]
	}
	tests := []struct {
		name string
		node func() *plan.Node
	}{
		{
			name: "aggregate",
			node: func() *plan.Node {
				return &plan.Node{
					NodeType: plan.Node_AGG,
					AggList:  []*plan.Expr{newInvalidAggregate()},
				}
			},
		},
		{
			name: "window",
			node: func() *plan.Node {
				return &plan.Node{
					NodeType: plan.Node_WINDOW,
					WinSpecList: []*plan.Expr{{
						Expr: &plan.Expr_W{W: &plan.WindowSpec{
							WindowFunc: newInvalidAggregate(),
						}},
					}},
				}
			},
		},
		{
			name: "time window",
			node: func() *plan.Node {
				node := makeTimeWindowAggNode(
					fn.GetEncodedOverloadID(),
					plan2.NameApproxPercentile,
					plan2.MakePlan2Float64ConstExprWithType(-0.01),
				)
				node.NodeType = plan.Node_TIME_WINDOW
				return node
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &Compile{proc: proc}
			var err error
			require.NotPanics(t, func() {
				_, err = c.compilePlanScopeWithUnionAllDemand(
					0, 0, []*plan.Node{tc.node()}, false)
			})
			require.ErrorContains(t, err,
				"invalid input: percentile argument of approx_percentile")
			require.NotContains(t, err.Error(), "operator.go")
			require.NotContains(t, err.Error(), "compile.go")
		})
	}
}

func TestConstructAggregateConfigRejectsOrderedPercentileErrors(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	value := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int32)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}},
	}
	nonConstant := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_float64)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 2}},
	}
	for _, name := range []string{plan2.NamePercentileCont, plan2.NamePercentileDisc} {
		for _, tc := range []struct {
			name   string
			config *plan.Expr
			want   string
		}{
			{
				name:   "below range",
				config: plan2.MakePlan2Float64ConstExprWithType(-0.01),
				want:   "must be finite and in [0,1], got -0.01",
			},
			{
				name:   "above range",
				config: plan2.MakePlan2Float64ConstExprWithType(1.01),
				want:   "must be finite and in [0,1], got 1.01",
			},
			{
				name:   "non constant",
				config: nonConstant,
				want:   "must be a constant",
			},
			{
				name:   "unsupported type",
				config: plan2.MakePlan2StringConstExprWithType("0.5"),
				want:   "unsupported percentile type",
			},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				f := &plan.Function{
					Func: &plan.ObjectRef{ObjName: name},
					Args: []*plan.Expr{value, tc.config},
				}
				_, _, err := constructTestAggregateConfigWithError(f, proc)
				require.ErrorContains(t, err, tc.want)
			})
		}
	}
}

func TestConstructAggregateConfigPropagatesConfigExpressionErrors(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	value := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int32)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}},
	}
	invalidConfig := &plan.Expr{Typ: plan.Type{Id: int32(types.T_float64)}}
	for _, name := range []string{plan2.NamePercentileCont, plan2.NamePercentileDisc} {
		f := &plan.Function{
			Func: &plan.ObjectRef{ObjName: name},
			Args: []*plan.Expr{value, invalidConfig},
		}
		_, _, err := constructTestAggregateConfigWithError(f, proc)
		require.Error(t, err, name)
	}
}

func TestConstructAggregateConfigCoversLegacyConfigurationFailures(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	value := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}}
	badString := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}}

	_, _, err := constructTestAggregateConfigWithError(nil, proc)
	require.ErrorContains(t, err, "configuration is nil")
	require.Panics(t, func() { constructTestAggregateConfig(nil, proc) })

	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		return nil, moerr.NewInvalidInputNoCtx("cannot resolve group_concat_max_len")
	})
	_, _, err = constructTestAggregateConfigWithError(&plan.Function{
		Func: &plan.ObjectRef{ObjName: plan2.NameGroupConcat},
		Args: []*plan.Expr{value},
	}, proc)
	require.ErrorContains(t, err, "cannot resolve group_concat_max_len")

	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		return "invalid", nil
	})
	_, _, err = constructTestAggregateConfigWithError(&plan.Function{
		Func: &plan.ObjectRef{ObjName: plan2.NameGroupConcat},
		Args: []*plan.Expr{value},
	}, proc)
	require.ErrorContains(t, err, "group_concat_max_len has invalid value")

	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		return int64(1024), nil
	})
	_, _, err = constructTestAggregateConfigWithError(&plan.Function{
		Func: &plan.ObjectRef{ObjName: plan2.NameGroupConcat},
		Args: []*plan.Expr{value, badString},
	}, proc)
	require.Error(t, err)

}

func TestGroupConcatNullSeparatorConfig(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		return int64(1024), nil
	})
	value := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}}
	f := &plan.Function{
		Func: &plan.ObjectRef{ObjName: plan2.NameGroupConcat},
		Args: []*plan.Expr{value, plan2.MakePlan2NullTextConstExprWithType("NULL")},
	}
	args, config, err := constructTestAggregateConfigWithError(f, proc)
	require.NoError(t, err)
	require.Len(t, args, 1)
	require.Equal(t, aggexec.EncodeGroupConcatConfig("", 1024), config)
}

func TestConstructAggregateConfigPreservesOtherSpecialConfigs(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
		require.Equal(t, "group_concat_max_len", name)
		require.True(t, system)
		require.False(t, global)
		return int64(1024), nil
	})
	value := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int32)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}},
	}

	for _, tc := range []struct {
		name       string
		config     string
		wantConfig []byte
	}{
		{name: plan2.NameGroupConcat, config: "|", wantConfig: aggexec.EncodeGroupConcatConfig("|", 1024)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &plan.Function{
				Func: &plan.ObjectRef{ObjName: tc.name},
				Args: []*plan.Expr{value, plan2.MakePlan2StringConstExprWithType(tc.config)},
			}
			args, config := constructTestAggregateConfig(f, proc)
			require.Len(t, args, 1)
			require.Equal(t, tc.wantConfig, config)
		})
	}
}

func makeTimeWindowAggNode(functionID int64, name string, config *plan.Expr) *plan.Node {
	value := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int32)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}},
	}
	ts := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_datetime)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}},
	}
	node := &plan.Node{
		AggList: []*plan.Expr{{
			Typ: plan.Type{Id: int32(types.T_float64)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: functionID, ObjName: name},
				Args: []*plan.Expr{value, config},
			}},
		}},
		GroupBy:   []*plan.Expr{ts},
		Timestamp: ts,
		Interval:  makeTimeWindowIntervalExpr(1, "second"),
	}
	if err := splitTestNode(node); err != nil {
		panic(err)
	}
	return node
}

func TestConstructGapFillDisablesTumblingFastPath(t *testing.T) {
	gapFillStart := &plan.Expr{Typ: plan.Type{Id: int32(types.T_datetime)}}
	gapFillEnd := &plan.Expr{Typ: plan.Type{Id: int32(types.T_datetime)}}
	node := &plan.Node{
		NodeType:     plan.Node_TIME_WINDOW,
		Interval:     makeTimeWindowIntervalExpr(1, "minute"),
		GroupBy:      []*plan.Expr{{Typ: plan.Type{Id: int32(types.T_datetime)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}},
		Timestamp:    &plan.Expr{Typ: plan.Type{Id: int32(types.T_datetime)}},
		WEnd:         &plan.Expr{Typ: plan.Type{Id: int32(types.T_datetime)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}},
		GapFillMode:  plan.Node_GAP_FILL_PARTITION,
		GapFillStart: gapFillStart,
		GapFillEnd:   gapFillEnd,
		ProjectList:  []*plan.Expr{},
		BindingTags:  []int32{},
		AggList:      []*plan.Expr{},
	}
	arg := constructTimeWindow(context.Background(), node, nil)
	require.True(t, arg.GapFill)
	require.Equal(t, arg.Interval, arg.Sliding)
	require.Same(t, gapFillStart, arg.GapFillStart)
	require.Same(t, gapFillEnd, arg.GapFillEnd)
	require.Nil(t, arg.EndExpr, "GAPFILL must not use the existing-window-only interval fast path")
	arg.Release()
}

func TestConstructTimeWindowPromotesDateBoundaryRuntimeType(t *testing.T) {
	dateTs := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_date)},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 0, ColPos: 0},
		},
	}
	datetimeGroup := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_datetime)},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 1, ColPos: 0},
		},
	}
	node := &plan.Node{
		NodeType:    plan.Node_TIME_WINDOW,
		Interval:    makeTimeWindowIntervalExpr(1, "minute"),
		GroupBy:     []*plan.Expr{datetimeGroup},
		Timestamp:   dateTs,
		WEnd:        datetimeGroup,
		ProjectList: []*plan.Expr{},
		BindingTags: []int32{},
		AggList: []*plan.Expr{
			{
				Typ: plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_F{F: &plan.Function{
					Func: &plan.ObjectRef{
						Obj:     function.AggSumOverloadID,
						ObjName: "sum",
					},
					Args: []*plan.Expr{{
						Typ: plan.Type{Id: int32(types.T_int64)},
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{RelPos: 0, ColPos: 1},
						},
					}},
				}},
			},
			{
				Typ:  plan.Type{Id: int32(types.T_datetime), NotNullable: true},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: plan2.TimeWindowStart}},
			},
			{
				Typ:  plan.Type{Id: int32(types.T_datetime), NotNullable: true},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: plan2.TimeWindowEnd}},
			},
		},
	}

	arg := constructTimeWindow(context.Background(), node, nil)
	require.Equal(t, int32(types.T_datetime), arg.TsType.Id)
	require.True(t, arg.TsType.NotNullable)
	require.True(t, arg.WStart)
	require.True(t, arg.WEnd)
	arg.Release()
}

func TestProjectedMongoColumnsUsesExternalScanLayout(t *testing.T) {
	columns := []sqlmongodb.ColumnMapping{
		{Name: "id", Path: "_id"},
		{Name: "pump", Path: "pump"},
		{Name: "value", Path: "value"},
	}
	tableDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "value"},
		{Name: "pump"},
		{Name: "__mo_hidden", Hidden: true},
	}}
	projected, err := projectedMongoColumns(t.Context(), columns, tableDef, false)
	require.NoError(t, err)
	require.Equal(t, []sqlmongodb.ColumnMapping{columns[2], columns[1]}, projected)

	_, err = projectedMongoColumns(t.Context(), columns, &plan.TableDef{Cols: []*plan.ColDef{{Name: "missing"}}}, false)
	require.Error(t, err)
	_, err = projectedMongoColumns(t.Context(), columns, nil, false)
	require.Error(t, err)
	queryOnly, err := projectedMongoColumns(t.Context(), columns, &plan.TableDef{Cols: []*plan.ColDef{{Name: "hidden", Hidden: true}}}, true)
	require.NoError(t, err)
	require.Empty(t, queryOnly)
	_, err = projectedMongoColumns(t.Context(), columns, &plan.TableDef{Cols: []*plan.ColDef{{Name: "hidden", Hidden: true}}}, false)
	require.Error(t, err)
}

func TestDupOperatorLoopJoinMarkPos(t *testing.T) {
	op := loopjoin.NewArgument()
	op.MarkPos = 3
	result := dupOperator(op, 0, 1)
	if result == nil {
		t.Fatal("dupOperator returned nil for LoopJoin")
	}
	dupOp := result.(*loopjoin.LoopJoin)
	if dupOp.MarkPos != op.MarkPos {
		t.Errorf("MarkPos mismatch: got %d, want %d", dupOp.MarkPos, op.MarkPos)
	}
}

func TestDupOperatorShuffleSharesPoolAcrossWorkers(t *testing.T) {
	op := shuffle.NewArgument()
	op.BucketNum = 4
	op.DrainAllBuckets = true
	op.StringHashKey = true

	dupCtx := newOperatorDupContext()
	dup1 := dupOperatorWithContext(op, 0, 2, dupCtx).(*shuffle.Shuffle)
	dup2 := dupOperatorWithContext(op, 1, 2, dupCtx).(*shuffle.Shuffle)

	require.Nil(t, op.GetShufflePool(), "duplicating must not mutate the reusable template")
	require.Same(t, dup1.GetShufflePool(), dup2.GetShufflePool())
	nextGeneration := dupOperatorWithContext(op, 0, 2, newOperatorDupContext()).(*shuffle.Shuffle)
	require.NotSame(t, dup1.GetShufflePool(), nextGeneration.GetShufflePool())
	require.Equal(t, int32(0), dup1.CurrentShuffleIdx)
	require.Equal(t, int32(1), dup2.CurrentShuffleIdx)
	require.True(t, dup1.DrainAllBuckets)
	require.True(t, dup2.DrainAllBuckets)
	require.True(t, dup1.StringHashKey)
	require.True(t, dup2.StringHashKey)
}

func TestDupOperatorDedupJoinSharesMailboxOnlyWithinGeneration(t *testing.T) {
	op := dedupjoin.NewArgument()
	op.AuxiliaryRowIdColIdx = 4

	dupCtx := newOperatorDupContext()
	dup1 := dupOperatorWithContext(op, 0, 2, dupCtx).(*dedupjoin.DedupJoin)
	dup2 := dupOperatorWithContext(op, 1, 2, dupCtx).(*dedupjoin.DedupJoin)

	require.Nil(t, op.Mailbox, "duplicating must not mutate the reusable template")
	require.Same(t, dup1.Mailbox, dup2.Mailbox)
	require.Equal(t, op.AuxiliaryRowIdColIdx, dup1.AuxiliaryRowIdColIdx)
	require.Equal(t, op.AuxiliaryRowIdColIdx, dup2.AuxiliaryRowIdColIdx)
	nextGeneration := dupOperatorWithContext(op, 0, 2, newOperatorDupContext()).(*dedupjoin.DedupJoin)
	require.NotSame(t, dup1.Mailbox, nextGeneration.Mailbox)
	require.Equal(t, op.AuxiliaryRowIdColIdx, nextGeneration.AuxiliaryRowIdColIdx)
}

func TestDupOperatorHashJoinSharesMailboxOnlyWithinGeneration(t *testing.T) {
	op := hashjoin.NewArgument()
	op.EmitCompressedRowCount = true
	staleMailbox := hashjoin.NewBitmapMailbox(2)
	staleMailbox.SealAndDrain(mpool.MustNewZero())
	op.Mailbox = staleMailbox

	dupCtx := newOperatorDupContext()
	dup1 := dupOperatorWithContext(op, 0, 2, dupCtx).(*hashjoin.HashJoin)
	dup2 := dupOperatorWithContext(op, 1, 2, dupCtx).(*hashjoin.HashJoin)

	require.Same(t, staleMailbox, op.Mailbox, "duplicating must not mutate the reusable template")
	require.NotSame(t, staleMailbox, dup1.Mailbox, "a stale template mailbox must not enter a new execution")
	require.Same(t, dup1.Mailbox, dup2.Mailbox)
	require.True(t, dup1.EmitCompressedRowCount)
	require.True(t, dup2.EmitCompressedRowCount)
	nextGeneration := dupOperatorWithContext(op, 0, 2, newOperatorDupContext()).(*hashjoin.HashJoin)
	require.NotSame(t, dup1.Mailbox, nextGeneration.Mailbox)
}

// The workers of a FULL OUTER JOIN without equality have to combine their
// matches; other loop joins and a single worker have nothing to exchange.
func TestDupOperatorLoopJoinSharesMailboxForFullOuter(t *testing.T) {
	op := loopjoin.NewArgument()
	op.JoinType = plan.Node_OUTER

	dupCtx := newOperatorDupContext()
	dup1 := dupOperatorWithContext(op, 0, 2, dupCtx).(*loopjoin.LoopJoin)
	dup2 := dupOperatorWithContext(op, 1, 2, dupCtx).(*loopjoin.LoopJoin)
	require.Nil(t, op.Mailbox, "duplicating must not mutate the reusable template")
	require.NotNil(t, dup1.Mailbox)
	require.Same(t, dup1.Mailbox, dup2.Mailbox)
	require.Equal(t, []uint64{2, 2}, []uint64{dup1.NumCPU, dup2.NumCPU})
	require.Equal(t, []bool{true, false}, []bool{dup1.IsMerger, dup2.IsMerger})
	nextGeneration := dupOperatorWithContext(op, 0, 2, newOperatorDupContext()).(*loopjoin.LoopJoin)
	require.NotSame(t, dup1.Mailbox, nextGeneration.Mailbox)

	require.Zero(t, dupOperator(op, 0, 1).(*loopjoin.LoopJoin).NumCPU)
	op.JoinType = plan.Node_LEFT
	require.Nil(t, dupOperator(op, 0, 2).(*loopjoin.LoopJoin).Mailbox)
}

func TestDupOperatorAssignsSharedShuffleConsumerIndex(t *testing.T) {
	hashBuild := hashbuild.NewArgument()
	hashBuild.IsShuffle = true
	hashBuild.ShuffleIdx = -1
	require.Equal(t, int32(2), dupOperator(hashBuild, 2, 4).(*hashbuild.HashBuild).ShuffleIdx)

	hashJoin := hashjoin.NewArgument()
	hashJoin.IsShuffle = true
	hashJoin.ShuffleIdx = -1
	require.Equal(t, int32(2), dupOperator(hashJoin, 2, 4).(*hashjoin.HashJoin).ShuffleIdx)

	dedupJoin := dedupjoin.NewArgument()
	dedupJoin.IsShuffle = true
	dedupJoin.ShuffleIdx = -1
	require.Equal(t, int32(2), dupOperator(dedupJoin, 2, 4).(*dedupjoin.DedupJoin).ShuffleIdx)

	rightDedupJoin := rightdedupjoin.NewArgument()
	rightDedupJoin.IsShuffle = true
	rightDedupJoin.ShuffleIdx = -1
	rightDedupJoin.InputKeysUnique = true
	require.Equal(t, int32(2), dupOperator(rightDedupJoin, 2, 4).(*rightdedupjoin.RightDedupJoin).ShuffleIdx)
	require.True(t, dupOperator(rightDedupJoin, 2, 4).(*rightdedupjoin.RightDedupJoin).InputKeysUnique)
}

func TestConstructShuffleOperatorForJoinSupportsColumnsAndExpressions(t *testing.T) {
	left := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 3}},
	}
	right := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "serial_full"},
		}},
	}
	node := &plan.Node{
		OnList: []*plan.Expr{{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{left, right}}}}},
		Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{
			ShuffleColIdx: 0,
			ShuffleType:   plan.ShuffleType_Range,
		}},
		RuntimeFilterProbeList: []*plan.RuntimeFilterSpec{{Tag: 42}},
	}

	leftShuffle := constructShuffleOperatorForJoin(4, node, true)
	require.Equal(t, int32(3), leftShuffle.ShuffleColIdx)
	require.Nil(t, leftShuffle.ShuffleExpr)
	require.Equal(t, int32(42), leftShuffle.RuntimeFilterSpec.Tag)

	rightShuffle := constructShuffleOperatorForJoin(4, node, false)
	require.Equal(t, right.Typ.Id, rightShuffle.ShuffleExpr.Typ.Id)
	require.Equal(t, "serial_full", rightShuffle.ShuffleExpr.GetF().Func.ObjName)
	require.Nil(t, rightShuffle.RuntimeFilterSpec)
}

func TestRangeShuffleJoinSingleBucketSkewedBatch(t *testing.T) {
	const (
		key       = int64(7)
		rowCount  = 8192
		bucketNum = int32(1)
	)
	left := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}},
	}
	right := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}},
	}
	node := &plan.Node{
		OnList: []*plan.Expr{{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{left, right}}}}},
		Stats: &plan.Stats{
			TableCnt: rowCount,
			HashmapStats: &plan.HashMapStats{
				ShuffleColIdx: 0,
				ShuffleType:   plan.ShuffleType_Range,
				ShuffleColMin: key,
				ShuffleColMax: key,
				Ranges:        []float64{float64(key), float64(key), float64(key), float64(key)},
			},
		},
	}

	arg := constructShuffleOperatorForJoin(bucketNum, node, true)
	require.Nil(t, arg.ShuffleRangeInt64)

	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeScalarInt64(key, rowCount, mp)
	input.SetRowCount(rowCount)
	source := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	arg.AppendChild(source)
	defer func() {
		source.Free(proc, false, nil)
		arg.Reset(proc, false, nil)
		arg.Free(proc, false, nil)
		arg.Release()
		proc.Free()
		require.Equal(t, int64(0), mp.CurrNB())
	}()
	require.NoError(t, vm.Prepare(arg, proc))

	rows := 0
	for {
		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		if result.Batch == nil {
			break
		}
		if result.Batch.IsEmpty() {
			continue
		}
		require.Equal(t, int32(0), result.Batch.ShuffleIDX)
		rows += result.Batch.RowCount()
	}
	require.Equal(t, rowCount, rows)
}

func TestGetPercentileConfig(t *testing.T) {
	mp, err := mpool.NewMPool("test_pct_config", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	t.Run("float64", func(t *testing.T) {
		vec, err := vector.NewConstFixed(types.T_float64.ToType(), float64(0.95), 1, mp)
		require.NoError(t, err)
		defer vec.Free(mp)
		cfg, err := getPercentileConfig(vec)
		require.NoError(t, err)
		require.Equal(t, "0.95", string(cfg))
	})

	t.Run("float32", func(t *testing.T) {
		vec, err := vector.NewConstFixed(types.T_float32.ToType(), float32(0.5), 1, mp)
		require.NoError(t, err)
		defer vec.Free(mp)
		cfg, err := getPercentileConfig(vec)
		require.NoError(t, err)
		require.Equal(t, "0.5", string(cfg))
	})

	t.Run("int64", func(t *testing.T) {
		vec, err := vector.NewConstFixed(types.T_int64.ToType(), int64(0), 1, mp)
		require.NoError(t, err)
		defer vec.Free(mp)
		cfg, err := getPercentileConfig(vec)
		require.NoError(t, err)
		require.Equal(t, "0", string(cfg))
	})

	t.Run("int32", func(t *testing.T) {
		vec, err := vector.NewConstFixed(types.T_int32.ToType(), int32(1), 1, mp)
		require.NoError(t, err)
		defer vec.Free(mp)
		cfg, err := getPercentileConfig(vec)
		require.NoError(t, err)
		require.Equal(t, "1", string(cfg))
	})

	for _, tc := range []struct {
		name   string
		newVec func() (*vector.Vector, error)
		want   string
	}{
		{name: "bit", newVec: func() (*vector.Vector, error) {
			return vector.NewConstFixed(types.T_bit.ToType(), uint64(1), 1, mp)
		}, want: "1"},
		{name: "int8", newVec: func() (*vector.Vector, error) {
			return vector.NewConstFixed(types.T_int8.ToType(), int8(0), 1, mp)
		}, want: "0"},
		{name: "int16", newVec: func() (*vector.Vector, error) {
			return vector.NewConstFixed(types.T_int16.ToType(), int16(1), 1, mp)
		}, want: "1"},
		{name: "uint8", newVec: func() (*vector.Vector, error) {
			return vector.NewConstFixed(types.T_uint8.ToType(), uint8(1), 1, mp)
		}, want: "1"},
		{name: "uint16", newVec: func() (*vector.Vector, error) {
			return vector.NewConstFixed(types.T_uint16.ToType(), uint16(1), 1, mp)
		}, want: "1"},
		{name: "uint32", newVec: func() (*vector.Vector, error) {
			return vector.NewConstFixed(types.T_uint32.ToType(), uint32(1), 1, mp)
		}, want: "1"},
		{name: "uint64", newVec: func() (*vector.Vector, error) {
			return vector.NewConstFixed(types.T_uint64.ToType(), uint64(1), 1, mp)
		}, want: "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vec, err := tc.newVec()
			require.NoError(t, err)
			defer vec.Free(mp)
			cfg, err := getPercentileConfig(vec)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(cfg))
		})
	}

	t.Run("decimal64 preserves exact text", func(t *testing.T) {
		typ := types.New(types.T_decimal64, 10, 6)
		value, err := types.ParseDecimal64("0.123456", typ.Width, typ.Scale)
		require.NoError(t, err)
		vec, err := vector.NewConstFixed(typ, value, 1, mp)
		require.NoError(t, err)
		defer vec.Free(mp)
		cfg, err := getPercentileConfig(vec)
		require.NoError(t, err)
		require.Equal(t, "0.123456", string(cfg))
	})

	t.Run("decimal128 preserves exact text", func(t *testing.T) {
		typ := types.New(types.T_decimal128, 38, 30)
		value, err := types.ParseDecimal128("0.123456789012345678901234567890", typ.Width, typ.Scale)
		require.NoError(t, err)
		vec, err := vector.NewConstFixed(typ, value, 1, mp)
		require.NoError(t, err)
		defer vec.Free(mp)
		cfg, err := getPercentileConfig(vec)
		require.NoError(t, err)
		require.Equal(t, "0.123456789012345678901234567890", string(cfg))
	})
}

func TestGetPercentileConfigRejectsInvalidVectors(t *testing.T) {
	mp, err := mpool.NewMPool("test_pct_config_invalid", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	flat := vector.NewVec(types.T_float64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(flat, 0.5, false, mp))
	nullVec := vector.NewConstNull(types.T_float64.ToType(), 1, mp)
	unsupported, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("0.5"), 1, mp)
	require.NoError(t, err)
	below, err := vector.NewConstFixed(types.T_float64.ToType(), -0.1, 1, mp)
	require.NoError(t, err)
	above, err := vector.NewConstFixed(types.T_float64.ToType(), 1.1, 1, mp)
	require.NoError(t, err)
	nan, err := vector.NewConstFixed(types.T_float64.ToType(), math.NaN(), 1, mp)
	require.NoError(t, err)
	inf, err := vector.NewConstFixed(types.T_float64.ToType(), math.Inf(1), 1, mp)
	require.NoError(t, err)
	decimalType := types.New(types.T_decimal128, 38, 37)
	decimalAboveValue, err := types.ParseDecimal128(
		"1.0000000000000000000000000000000000001", decimalType.Width, decimalType.Scale)
	require.NoError(t, err)
	decimalAbove, err := vector.NewConstFixed(decimalType, decimalAboveValue, 1, mp)
	require.NoError(t, err)

	tests := []struct {
		name string
		vec  *vector.Vector
	}{
		{name: "non-constant", vec: flat},
		{name: "null", vec: nullVec},
		{name: "unsupported", vec: unsupported},
		{name: "below range", vec: below},
		{name: "above range", vec: above},
		{name: "nan", vec: nan},
		{name: "infinity", vec: inf},
		{name: "decimal above range beyond float64 precision", vec: decimalAbove},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer tc.vec.Free(mp)
			require.NotPanics(t, func() {
				_, err := getPercentileConfig(tc.vec)
				require.Error(t, err)
			})
		})
	}
}

func TestValidateApproxPercentileExpr(t *testing.T) {
	column := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_float64)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}},
	}
	parameter := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_float64)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}

	require.Error(t, validateApproxPercentileExpr(nil))
	require.Error(t, validateApproxPercentileExpr(column))
	literal := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_I64Val{I64Val: 1},
		}},
	}
	require.NoError(t, validateApproxPercentileExpr(literal))
	require.NoError(t, validateApproxPercentileExpr(parameter))
}

func TestValidateOrderedPercentileExpr(t *testing.T) {
	column := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_float64)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}},
	}
	parameter := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_float64)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}
	literal := plan2.MakePlan2Float64ConstExprWithType(0.5)

	require.Error(t, validateOrderedPercentileExpr(nil, plan2.NamePercentileCont))
	require.Error(t, validateOrderedPercentileExpr(column, plan2.NamePercentileCont))
	require.NoError(t, validateOrderedPercentileExpr(parameter, plan2.NamePercentileDisc))
	require.NoError(t, validateOrderedPercentileExpr(literal, plan2.NamePercentileCont))
}

func makeTimeWindowIntervalExpr(value int64, unit string) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_List{
			List: &plan.ExprList{
				List: []*plan.Expr{
					{
						Expr: &plan.Expr_Lit{
							Lit: &plan.Literal{
								Value: &plan.Literal_I64Val{I64Val: value},
							},
						},
					},
					{
						Expr: &plan.Expr_Lit{
							Lit: &plan.Literal{
								Value: &plan.Literal_Sval{Sval: unit},
							},
						},
					},
				},
			},
		},
	}
}

func TestPreInsertEstimatedRowsAreOnlyBoundedPrefetchHints(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		name  string
		auto  bool
		stats *plan.Stats
		want  int64
	}{
		{"finite", true, &plan.Stats{Outcnt: 5}, 5},
		{"finite_conservative_bound", true, &plan.Stats{Outcnt: math.MaxUint32}, math.MaxUint32},
		{"saturating", true, &plan.Stats{Outcnt: float64(math.MaxUint64)}, math.MaxInt64},
		{"nan", true, &plan.Stats{Outcnt: math.NaN()}, 0},
		{"missing", true, nil, 0},
		{"no_auto", false, &plan.Stats{Outcnt: 5}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			child := &plan.Node{Stats: tc.stats}
			node := &plan.Node{Children: []int32{0}, PreInsertCtx: &plan.PreInsertCtx{
				Ref: &plan.ObjectRef{}, TableDef: &plan.TableDef{}, HasAutoCol: tc.auto}}
			op, err := constructPreInsert([]*plan.Node{child}, node, nil, proc)
			require.NoError(t, err)
			defer op.Release()
			require.Equal(t, tc.want, op.EstimatedRowCount)
		})
	}
}

// A null-aware ANTI LoopJoin keeps its flag in every parallel copy and across
// the remote encoding; a lost flag would make a copy count UNKNOWN as no match.
func TestLoopJoinNullAwareSurvivesDupAndRemote(t *testing.T) {
	node := &plan.Node{
		NodeType:      plan.Node_JOIN,
		JoinType:      plan.Node_ANTI,
		NullAwareList: true,
		ProjectList:   []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}},
		SendMsgList:   []plan.MsgHeader{{MsgTag: 1, MsgType: int32(message.MsgJoinMap)}},
		OnList:        []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(true)},
	}
	op := constructLoopJoin(node, []types.Type{types.T_int32.ToType()}, []types.Type{types.T_int32.ToType()}, nil)
	defer op.Release()
	require.True(t, op.NullAware)
	copied := dupOperator(op, 1, 2).(*loopjoin.LoopJoin)
	defer copied.Release()
	require.True(t, copied.NullAware)
	_, instruction, err := convertToPipelineInstruction(copied, nil, nil, 0)
	require.NoError(t, err)
	bytes, err := instruction.Marshal()
	require.NoError(t, err)
	var decoded pipeline.Instruction
	require.NoError(t, decoded.Unmarshal(bytes))
	decodedOp, err := convertToVmOperator(&decoded, nil, nil)
	require.NoError(t, err)
	roundtrip := decodedOp.(*loopjoin.LoopJoin)
	defer roundtrip.Release()
	require.True(t, roundtrip.NullAware)

	node.NullAwareList = false
	plain := constructLoopJoin(node, []types.Type{types.T_int32.ToType()}, []types.Type{types.T_int32.ToType()}, nil)
	defer plain.Release()
	require.False(t, plain.NullAware)
}

// The null-aware fields of a NOT IN hash join, its build and the list's
// shuffle survive parallel copies and the remote encoding, and the copies of
// one local shuffle join share one ListFacts per generation.
func TestNullAwareHashJoinFieldsSurviveDupAndRemote(t *testing.T) {
	join := hashjoin.NewArgument()
	join.JoinType = plan.Node_ANTI
	join.IsRightJoin = true
	join.IsShuffle = true
	join.ShuffleIdx = -1
	join.NullAwareOuter, join.NullAwareList = true, true
	join.EqConds = [][]*plan.Expr{{}, {}}
	dupCtx := newOperatorDupContext()
	j1 := dupOperatorWithContext(join, 0, 2, dupCtx).(*hashjoin.HashJoin)
	j2 := dupOperatorWithContext(join, 1, 2, dupCtx).(*hashjoin.HashJoin)
	require.True(t, j1.NullAwareOuter && j1.NullAwareList && j2.NullAwareOuter && j2.NullAwareList)
	require.NotNil(t, j1.Facts)
	require.Same(t, j1.Facts, j2.Facts)
	require.NotSame(t, j1.Facts, dupOperatorWithContext(join, 0, 2, newOperatorDupContext()).(*hashjoin.HashJoin).Facts)
	join.NullAwareOuter = false
	require.Nil(t, dupOperatorWithContext(join, 0, 2, newOperatorDupContext()).(*hashjoin.HashJoin).Facts,
		"only an unproven outer key needs the shared facts")

	build := hashbuild.NewArgument()
	build.NullAwareOuter, build.TrackNullKeys = true, true
	b1 := dupOperator(build, 0, 1).(*hashbuild.HashBuild)
	require.True(t, b1.NullAwareOuter && b1.TrackNullKeys)

	shuf := shuffle.NewArgument()
	shuf.BucketNum = 2
	shuf.CopyNullKey, shuf.SendRowMark = true, true
	s1 := dupOperatorWithContext(shuf, 0, 2, newOperatorDupContext()).(*shuffle.Shuffle)
	require.True(t, s1.CopyNullKey && s1.SendRowMark)

	_, in, err := convertToPipelineInstruction(s1, nil, nil, 0)
	require.NoError(t, err)
	require.True(t, in.Shuffle.CopyNullKey && in.Shuffle.SendRowMark)
	_, in, err = convertToPipelineInstruction(b1, nil, nil, 0)
	require.NoError(t, err)
	require.True(t, in.HashBuild.NullAwareOuter)
	j1.NullAwareOuter = true
	_, in, err = convertToPipelineInstruction(j1, nil, nil, 0)
	require.NoError(t, err)
	require.True(t, in.HashJoin.NullAwareOuter && in.HashJoin.NullAwareList)
	decoded, err := convertToVmOperator(in, nil, nil)
	require.NoError(t, err)
	dj := decoded.(*hashjoin.HashJoin)
	require.True(t, dj.NullAwareOuter && dj.NullAwareList)
	dj.Release()
}

// A null-aware RIGHT ANTI join on a reused shuffle keeps main's plain join
// when its list key is unproven, or its outer key is unproven and a bucket
// runs on another CN; the plan node itself keeps the facts.
func TestNullAwareStaysPlainOnReuse(t *testing.T) {
	node := &plan.Node{JoinType: plan.Node_ANTI, IsRightJoin: true}
	for _, tc := range []struct {
		outer, list, reuse, remote, plain bool
	}{
		{false, true, true, false, true},
		{true, false, true, true, true},
		{true, false, true, false, false},
		{true, true, false, true, false},
		{false, false, true, true, false},
	} {
		node.NullAwareOuter, node.NullAwareList = tc.outer, tc.list
		require.Equal(t, tc.plain, nullAwareStaysPlainOnReuse(node, tc.reuse, tc.remote), "%+v", tc)
	}
	node.NullAwareOuter, node.NullAwareList = true, true
	plain := plainNullAwareJoin(node)
	require.False(t, plain.NullAwareOuter || plain.NullAwareList)
	require.True(t, node.NullAwareOuter && node.NullAwareList)
	node.IsRightJoin = false
	require.False(t, nullAwareStaysPlainOnReuse(node, true, true), "a left ANTI join builds its list")
}

// The dedup join checks an assignment by the labels of its target, an ENUM or SET.
func TestLabelAssignments(t *testing.T) {
	number := plan.Type{Id: int32(types.T_uint64)}
	set, other := number, number
	set.Enumvalues, other.Enumvalues = "a,b", "x"
	column := func(typ plan.Type) *plan.Expr {
		return &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	}
	enum := plan.Type{Id: int32(types.T_enum), Enumvalues: "1#1:e", Charset: types.EnumEncodingFramed}
	oldEnum := plan.Type{Id: int32(types.T_enum), Enumvalues: "1#1:e"} // one label with the same text
	targets := []*plan.Expr{column(number), column(set), column(enum)}

	exprs := []*plan.Expr{column(set), column(number), column(other), column(set), column(enum), column(plan.Type{Id: enum.Id}), column(oldEnum)}
	labeled := labelAssignments(exprs, []int32{0, 1, 1, 1, 2, 2, 2}, targets, true)
	require.Len(t, labeled, len(exprs))
	for i, typ := range []plan.Type{number, set, set, set, enum, enum, enum} {
		require.Equal(t, typ, labeled[i].Typ, i)
	}
	require.Equal(t, "a,b", exprs[0].Typ.Enumvalues, "the plan must stay as it is")
	require.Empty(t, exprs[1].Typ.Enumvalues)

	unchanged := []*plan.Expr{column(number), column(set)}
	require.Same(t, &unchanged[0], &labelAssignments(unchanged, []int32{0, 1}, targets, true)[0])
	require.Empty(t, labelAssignments(nil, nil, targets, true))

	for i, expr := range labelAssignments(exprs, []int32{0, 1, 1, 1, 2, 2, 2}, targets, false) {
		require.Empty(t, expr.Typ.Enumvalues, "%d without check", i)
	}
}

func TestUnknownLabelError(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	c := &Compile{proc: proc}
	proc.MergeODKUResultSummary(process.ODKUResultSummary{HasAction: true})
	require.NoError(t, c.unknownLabelError(t.Context()))
	proc.MergeODKUResultSummary(process.ODKUResultSummary{UnknownSetNumber: 9})
	require.ErrorContains(t, c.unknownLabelError(t.Context()), "SET value: '9'")
	proc.MergeODKUResultSummary(process.ODKUResultSummary{UnknownEnumNumber: 4})
	require.ErrorContains(t, c.unknownLabelError(t.Context()), "ENUM value: '4'")
}
