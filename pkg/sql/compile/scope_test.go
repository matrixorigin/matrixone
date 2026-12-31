// Copyright 2021 Matrix Origin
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
	"bytes"
	"cmp"
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/fulltext"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/filter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/indexjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/loopjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergetop"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/offset"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/product"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/projection"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/timewin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/top"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/value_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/vectorscan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
)

func TestRefreshGroupConcatMaxLenForPreparedCompileReuse(t *testing.T) {
	proc := testutil.NewProcess(t)
	sessionMaxLen := uint64(5)
	proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
		require.Equal(t, "group_concat_max_len", name)
		require.True(t, system)
		require.False(t, global)
		return sessionMaxLen, nil
	})

	newGroupConcatExpr := func(separator string) aggexec.AggFuncExecExpression {
		return aggexec.MakeAggFunctionExpression(
			aggexec.AggIdOfGroupConcat,
			false,
			nil,
			aggexec.EncodeGroupConcatConfig(separator, 1024))
	}
	orderConfig := []byte{1, 2, 3}
	newOrderedGroupConcatExpr := func() aggexec.AggFuncExecExpression {
		return aggexec.MakeAggFunctionExpression(
			aggexec.AggIdOfGroupConcat,
			false,
			nil,
			aggexec.EncodeGroupConcatOrderedConfig(orderConfig, 1024))
	}
	groupArg := group.NewArgument()
	groupArg.Aggs = []aggexec.AggFuncExecExpression{
		newGroupConcatExpr(""),
		newOrderedGroupConcatExpr(),
	}
	mergeGroupArg := group.NewArgumentMergeGroup()
	mergeGroupArg.Aggs = []aggexec.AggFuncExecExpression{newGroupConcatExpr("|")}
	windowArg := window.NewArgument()
	windowArg.Aggs = []aggexec.AggFuncExecExpression{newGroupConcatExpr(",")}
	timeArg := timewin.NewArgument()
	timeArg.Aggs = []aggexec.AggFuncExecExpression{newGroupConcatExpr(";")}
	scopes := []*Scope{
		{RootOp: groupArg},
		{RootOp: timeArg},
		{RootOp: mergeGroupArg},
		{RootOp: windowArg},
	}

	require.NoError(t, refreshGroupConcatMaxLen(scopes, proc, 1024))
	// The prepare-time 1024-byte value is a floor. Lowering the session value
	// for EXECUTE must not make the prepared plan truncate at 5 bytes.
	require.Equal(t, aggexec.EncodeGroupConcatConfig("", 1024), groupArg.Aggs[0].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatOrderedConfig(orderConfig, 1024), groupArg.Aggs[1].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatConfig("|", 1024), mergeGroupArg.Aggs[0].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatConfig(",", 1024), windowArg.Aggs[0].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatConfig(";", 1024), timeArg.Aggs[0].GetExtraConfig())

	sessionMaxLen = 1024
	require.NoError(t, refreshGroupConcatMaxLen(scopes, proc, 1024))
	require.Equal(t, aggexec.EncodeGroupConcatConfig("", 1024), groupArg.Aggs[0].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatOrderedConfig(orderConfig, 1024), groupArg.Aggs[1].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatConfig("|", 1024), mergeGroupArg.Aggs[0].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatConfig(",", 1024), windowArg.Aggs[0].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatConfig(";", 1024), timeArg.Aggs[0].GetExtraConfig())

	// A prepared plan with a smaller floor expands for a larger execution-time
	// value, then returns to its original floor when the session value drops.
	lowFloor := group.NewArgument()
	lowFloor.Aggs = []aggexec.AggFuncExecExpression{
		aggexec.MakeAggFunctionExpression(
			aggexec.AggIdOfGroupConcat,
			false,
			nil,
			aggexec.EncodeGroupConcatConfig("", 5)),
	}
	lowFloorScopes := []*Scope{{RootOp: lowFloor}}
	sessionMaxLen = 1024
	require.NoError(t, refreshGroupConcatMaxLen(lowFloorScopes, proc, 5))
	require.Equal(t, aggexec.EncodeGroupConcatConfig("", 1024), lowFloor.Aggs[0].GetExtraConfig())
	sessionMaxLen = 5
	require.NoError(t, refreshGroupConcatMaxLen(lowFloorScopes, proc, 5))
	require.Equal(t, aggexec.EncodeGroupConcatConfig("", 5), lowFloor.Aggs[0].GetExtraConfig())

	groupArg.Release()
	mergeGroupArg.Release()
	windowArg.Release()
	lowFloor.Release()
	timeArg.Release()
}

func GetFilePath() string {
	dir, _ := os.Getwd()
	return dir
}

func checkSrcOpsWithDst(srcRoot vm.Operator, dstRoot vm.Operator) bool {
	if srcRoot == nil && dstRoot == nil {
		return true
	}
	if srcRoot == nil || dstRoot == nil {
		return false
	}
	if srcRoot.OpType() != dstRoot.OpType() {
		return false
	}
	srcNumChildren := srcRoot.GetOperatorBase().NumChildren()
	dstNumChildren := dstRoot.GetOperatorBase().NumChildren()
	if srcNumChildren != dstNumChildren {
		return false
	}
	for i := 0; i < srcNumChildren; i++ {
		res := checkSrcOpsWithDst(srcRoot.GetOperatorBase().GetChildren(i), dstRoot.GetOperatorBase().GetChildren(i))
		if !res {
			return false
		}
	}
	return true
}

func TestLogtailWatermarkProjectionStaysOnCoordinator(t *testing.T) {
	c := NewMockCompile(t)
	c.addr = "coordinator:6001"
	c.anal = &AnalyzeModule{curNodeIdx: 1, isFirst: true}
	expr := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.MO_LOGTAIL_APPLIED_TIME, 0)},
	}}}
	node := &plan.Node{ProjectList: []*plan.Expr{expr}}
	scan := table_scan.NewArgument()
	worker := &Scope{Magic: Remote, Proc: c.proc, NodeInfo: engine.Node{Addr: "worker:6001", Mcpu: 1}, RootOp: scan}

	out := c.compileProjection(node, []*Scope{worker})
	require.Len(t, out, 1)
	require.True(t, c.scopesRunOnCoordinator(out))
	require.IsType(t, &projection.Projection{}, out[0].RootOp)
	require.Nil(t, scan.ProjectList, "the remote scan must not evaluate the watermark")
}

func TestCompileProjectionUserLevelLockRunsOnCoordinator(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.addr = "cn1:6001"
	testCompile.anal = &AnalyzeModule{curNodeIdx: 1, isFirst: true}

	node := &plan.Node{
		ProjectList: []*plan.Expr{makeUserLevelLockExpr(function.GET_LOCK)},
	}
	ss := []*Scope{
		{Magic: Remote, Proc: testCompile.proc, NodeInfo: engine.Node{Addr: "cn2:6001", Mcpu: 1}, RootOp: table_scan.NewArgument()},
		{Magic: Remote, Proc: testCompile.proc, NodeInfo: engine.Node{Addr: "cn3:6001", Mcpu: 1}, RootOp: table_scan.NewArgument()},
	}

	out := testCompile.compileProjection(node, ss)
	require.Len(t, out, 1)
	require.IsType(t, &projection.Projection{}, out[0].RootOp)
	require.IsType(t, &merge.Merge{}, out[0].RootOp.GetOperatorBase().GetChildren(0))
	for _, scanScope := range ss {
		require.IsType(t, &connector.Connector{}, scanScope.RootOp)
		require.Nil(t, scanScope.RootOp.GetOperatorBase().GetChildren(0).(*table_scan.TableScan).ProjectList)
	}
}

func TestCompileProjectionFoundRowsRunsOnCoordinator(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.addr = "cn1:6001"
	testCompile.anal = &AnalyzeModule{curNodeIdx: 1, isFirst: true}

	node := &plan.Node{ProjectList: []*plan.Expr{{
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: int64(function.FOUND_ROWS) << 32},
		}},
	}}}
	scanScope := &Scope{
		Magic:    Remote,
		Proc:     testCompile.proc,
		NodeInfo: engine.Node{Addr: "cn2:6001", Mcpu: 1},
		RootOp:   table_scan.NewArgument(),
	}

	out := testCompile.compileProjection(node, []*Scope{scanScope})
	require.Len(t, out, 1)
	require.IsType(t, &projection.Projection{}, out[0].RootOp)
	require.IsType(t, &merge.Merge{}, out[0].RootOp.GetOperatorBase().GetChildren(0))
	require.IsType(t, &connector.Connector{}, scanScope.RootOp)
	require.Nil(t, scanScope.RootOp.GetOperatorBase().GetChildren(0).(*table_scan.TableScan).ProjectList)
}

func TestCompileRestrictUserLevelLockRunsOnCoordinator(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.addr = "cn1:6001"
	testCompile.anal = &AnalyzeModule{curNodeIdx: 1, isFirst: true}

	node := &plan.Node{
		FilterList: []*plan.Expr{makeUserLevelLockExpr(function.GET_LOCK)},
	}
	ss := []*Scope{
		{Magic: Remote, Proc: testCompile.proc, NodeInfo: engine.Node{Addr: "cn2:6001", Mcpu: 1}, RootOp: table_scan.NewArgument()},
		{Magic: Remote, Proc: testCompile.proc, NodeInfo: engine.Node{Addr: "cn3:6001", Mcpu: 1}, RootOp: table_scan.NewArgument()},
	}

	out := testCompile.compileRestrict(node, ss)
	require.Len(t, out, 1)
	require.IsType(t, &filter.Filter{}, out[0].RootOp)
	require.IsType(t, &merge.Merge{}, out[0].RootOp.GetOperatorBase().GetChildren(0))
	for _, scanScope := range ss {
		require.IsType(t, &connector.Connector{}, scanScope.RootOp)
		require.Nil(t, scanScope.RootOp.GetOperatorBase().GetChildren(0).(*table_scan.TableScan).FilterExprs)
	}
}

func TestUserLevelLockNodeExpressionScannerCoversSortAndWindow(t *testing.T) {
	require.True(t, nodeHasUserLevelLockFunction(&plan.Node{
		OrderBy: []*plan.OrderBySpec{{Expr: makeUserLevelLockExpr(function.GET_LOCK)}},
	}))
	require.True(t, nodeHasUserLevelLockFunction(&plan.Node{
		WinSpecList: []*plan.Expr{{
			Expr: &plan.Expr_W{W: &plan.WindowSpec{
				PartitionBy: []*plan.Expr{makeUserLevelLockExpr(function.GET_LOCK)},
				Frame: &plan.FrameClause{
					Start: &plan.FrameBound{Val: makeUserLevelLockExpr(function.GET_LOCK)},
				},
			}},
		}},
	}))
}

func TestCompileProjectionUserLevelLockSingleRemoteScopeMergesToCoordinator(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.addr = "cn1:6001"
	testCompile.anal = &AnalyzeModule{curNodeIdx: 1, isFirst: true}

	node := &plan.Node{
		ProjectList: []*plan.Expr{{
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: int64(function.RELEASE_ALL_LOCKS) << 32},
			}},
		}},
	}
	scanScope := &Scope{
		Magic:    Remote,
		Proc:     testCompile.proc,
		NodeInfo: engine.Node{Addr: "cn2:6001", Mcpu: 1},
		RootOp:   table_scan.NewArgument(),
	}

	out := testCompile.compileProjection(node, []*Scope{scanScope})
	require.Len(t, out, 1)
	require.IsType(t, &projection.Projection{}, out[0].RootOp)
	require.IsType(t, &merge.Merge{}, out[0].RootOp.GetOperatorBase().GetChildren(0))
	require.IsType(t, &connector.Connector{}, scanScope.RootOp)
	require.Nil(t, scanScope.RootOp.GetOperatorBase().GetChildren(0).(*table_scan.TableScan).ProjectList)
}

func TestCompileTableScanOrdinaryFilterIsInlineOnly(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.anal = &AnalyzeModule{curNodeIdx: 1, isFirst: true}
	scope := generateScopeWithRootOperator(testCompile.proc, []vm.OpType{vm.TableScan})
	node := makeOrdinaryTableScanFilterNode()

	out := testCompile.compileTableScanFiltersAndProjection(node, []*Scope{scope})

	require.Len(t, out, 1)
	require.NoError(t, checkScopeWithExpectedList(out[0], []vm.OpType{vm.TableScan}))
	ts := out[0].RootOp.(*table_scan.TableScan)
	require.NotEmpty(t, ts.FilterExprs)
	require.NotEmpty(t, ts.ProjectList)
}

func TestCompileTableScanOrdinaryFilterFallsBackWhenNotEmbedded(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.addr = "cn1:6001"
	testCompile.anal = &AnalyzeModule{curNodeIdx: 1, isFirst: true}
	scanScope := &Scope{
		Magic:    Remote,
		Proc:     testCompile.proc,
		NodeInfo: engine.Node{Addr: "cn2:6001", Mcpu: 1},
		RootOp:   table_scan.NewArgument(),
	}
	node := makeOrdinaryTableScanFilterNode()
	node.ProjectList = []*plan.Expr{makeUserLevelLockExpr(function.GET_LOCK)}

	out := testCompile.compileTableScanFiltersAndProjection(node, []*Scope{scanScope})

	require.Len(t, out, 1)
	require.IsType(t, &projection.Projection{}, out[0].RootOp)
	require.IsType(t, &filter.Filter{}, out[0].RootOp.GetOperatorBase().GetChildren(0))
	require.IsType(t, &merge.Merge{}, out[0].RootOp.GetOperatorBase().GetChildren(0).GetOperatorBase().GetChildren(0))
	require.IsType(t, &connector.Connector{}, scanScope.RootOp)
	require.Nil(t, scanScope.RootOp.GetOperatorBase().GetChildren(0).(*table_scan.TableScan).FilterExprs)
}

func BenchmarkCompileTableScanOrdinaryFilterInlineOnly(b *testing.B) {
	proc := testutil.NewProcess(b)
	node := makeOrdinaryTableScanFilterNode()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		c := &Compile{
			proc: proc,
			anal: &AnalyzeModule{curNodeIdx: 1, isFirst: true},
		}
		scope := generateScopeWithRootOperator(proc, []vm.OpType{vm.TableScan})
		out := c.compileTableScanFiltersAndProjection(node, []*Scope{scope})
		if len(out) != 1 {
			b.Fatalf("expected one scope, got %d", len(out))
		}
		if _, ok := out[0].RootOp.(*table_scan.TableScan); !ok {
			b.Fatalf("ordinary table scan filter should stay inline, got %T", out[0].RootOp)
		}
	}
}

func makeOrdinaryTableScanFilterNode() *plan.Node {
	return &plan.Node{
		FilterList:  []*plan.Expr{plan.NewLiteralExpr(plan.Type{}, &plan.Literal{Value: &plan.Literal_Bval{Bval: true}})},
		ProjectList: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}},
	}
}

func makeUserLevelLockExpr(fid int64) *plan.Expr {
	return plan.NewFunctionExpr(plan.Type{}, &plan.ObjectRef{Obj: int64(fid) << 32}, []*plan.Expr{
		{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "concat"},
			Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}},
		}}},
		{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Dval{Dval: 0}}}},
	})
}

func TestScopeSerialization(t *testing.T) {
	testCases := []string{
		"select 1",
		"select * from nation",
		"select * from nation limit 2, 1",
		"select * from nation left join region on nation.n_regionkey = region.r_regionkey",
	}

	var sourceScopes = generateScopeCases(t, testCases)

	for i, sourceScope := range sourceScopes {
		data, errEncode := encodeScope(sourceScope)
		require.NoError(t, errEncode)
		targetScope, errDecode := decodeScope(data, sourceScope.Proc, false, nil)
		require.NoError(t, errDecode)

		// Just do simple check
		require.Equal(t, checkSrcOpsWithDst(sourceScope.RootOp, targetScope.RootOp), true, fmt.Sprintf("related SQL is '%s'", testCases[i]))

		if sourceScope.DataSource == nil {
			require.Nil(t, targetScope.DataSource)
		} else {
			require.Equal(t, sourceScope.DataSource.SchemaName, targetScope.DataSource.SchemaName)
			require.Equal(t, sourceScope.DataSource.RelationName, targetScope.DataSource.RelationName)
			require.Equal(t, sourceScope.DataSource.PushdownId, targetScope.DataSource.PushdownId)
			require.Equal(t, sourceScope.DataSource.PushdownAddr, targetScope.DataSource.PushdownAddr)
		}
		require.Equal(t, sourceScope.NodeInfo.Addr, targetScope.NodeInfo.Addr)
		require.Equal(t, sourceScope.NodeInfo.Id, targetScope.NodeInfo.Id)
	}

}

func TestOrderedSetWindowStaysOffRemotePipelineWire(t *testing.T) {
	rt := runtime.ServiceRuntime("")
	originalVersion, hadVersion := rt.GetGlobalVariables(runtime.MOProtocolVersion)
	t.Cleanup(func() {
		if hadVersion {
			rt.SetGlobalVariables(runtime.MOProtocolVersion, originalVersion)
		} else {
			rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})
	// Version 16 predates remote ordered-set aggregate support. The window can
	// still be planned because its aggregate executor never leaves this CN.
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion16)
	source := generateScopeCases(t, []string{
		"select percentile_disc(0.5) within group (order by n_nationkey desc) " +
			"over (partition by n_regionkey) from nation",
	})[0]
	foundWindow := false
	require.NoError(t, vm.HandleAllOp(source.RootOp, func(_ vm.Operator, op vm.Operator) error {
		if _, ok := op.(*window.Window); ok {
			foundWindow = true
		}
		return nil
	}))
	require.True(t, foundWindow, "the window must execute above the coordinator merge")
	require.NotEmpty(t, source.PreScopes)

	// Window has no pipeline protobuf representation. Rolling-version safety
	// relies on compileWin retaining it on the coordinator while only the
	// existing scan/merge inputs cross the wire.
	for _, remoteInput := range source.PreScopes {
		remoteInput.Proc.Base.TxnOperator = fakeTxnOperator{}
		require.NoError(t, vm.HandleAllOp(remoteInput.RootOp, func(_ vm.Operator, op vm.Operator) error {
			_, isWindow := op.(*window.Window)
			require.False(t, isWindow, "window operators must not enter the remote pipeline wire")
			return nil
		}))
		require.True(t, checkPipelineStandaloneExecutableAtRemote(remoteInput))
	}
}

func TestCompileOrderByLimitOffsetUsesTopCandidateBudget(t *testing.T) {
	catalog.SetupDefines("")
	tests := []struct {
		name                 string
		sql                  string
		candidateLimit       uint64
		offset               uint64
		expectResidentGather bool
	}{
		{
			name:                 "resident candidate prefix",
			sql:                  "select n_regionkey from nation order by n_regionkey limit 2 + 3 offset 0 + 2",
			candidateLimit:       7,
			offset:               2,
			expectResidentGather: true,
		},
		{
			name:                 "derived candidate prefix",
			sql:                  "select * from (select n_regionkey from nation order by n_regionkey) d limit 5 offset 2",
			candidateLimit:       7,
			offset:               2,
			expectResidentGather: true,
		},
		{
			name:           "candidate prefix above resident threshold",
			sql:            "select n_regionkey from nation order by n_regionkey limit 8193 offset 8192",
			candidateLimit: mergeTopResidentPlanThreshold + 1,
			offset:         8192,
		},
		{
			name:           "derived candidate prefix above resident threshold",
			sql:            "select * from (select n_regionkey from nation order by n_regionkey) d limit 8193 offset 8192",
			candidateLimit: mergeTopResidentPlanThreshold + 1,
			offset:         8192,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			scope := generateScopeCases(t, []string{test.sql})[0]
			var topLimits []uint64
			var offsets []uint64
			var opTypes []vm.OpType
			var visitOperator func(vm.Operator)
			visitOperator = func(operator vm.Operator) {
				if operator == nil {
					return
				}
				base := operator.GetOperatorBase()
				for i := 0; i < base.NumChildren(); i++ {
					visitOperator(base.GetChildren(i))
				}
				opTypes = append(opTypes, operator.OpType())
				switch op := operator.(type) {
				case *top.Top:
					topLimits = append(topLimits, op.Limit.GetLit().GetU64Val())
				case *mergetop.MergeTop:
					topLimits = append(topLimits, op.Limit.GetLit().GetU64Val())
				case *offset.Offset:
					offsets = append(offsets, op.OffsetExpr.GetLit().GetU64Val())
				}
			}
			var visitScope func(*Scope)
			visitScope = func(current *Scope) {
				visitOperator(current.RootOp)
				for _, preScope := range current.PreScopes {
					visitScope(preScope)
				}
			}
			visitScope(scope)

			if !test.expectResidentGather {
				require.Empty(t, topLimits)
				require.Contains(t, opTypes, vm.Order)
				require.Contains(t, opTypes, vm.MergeOrder)
				require.Contains(t, offsets, test.offset)
				return
			}
			require.NotEmpty(t, topLimits)
			for _, candidateLimit := range topLimits {
				require.Equal(t, test.candidateLimit, candidateLimit)
			}
			require.Contains(t, offsets, test.offset)
			require.NotContains(t, opTypes, vm.Order)
			if test.expectResidentGather {
				require.NotContains(t, opTypes, vm.MergeOrder)
			}
		})
	}
}

func checkScopeRoot(t *testing.T, s *Scope) {
	require.NotEqual(t, nil, s.RootOp)
	for i := range s.PreScopes {
		checkScopeRoot(t, s.PreScopes[i])
	}
}

func TestScopeResetKeepsReusableRelationHandle(t *testing.T) {
	rel := &mockRelationForMembershipFilter{}
	s := &Scope{
		RootOp: colexec.NewMockOperator(),
		DataSource: &Source{
			R:   &struct{ engine.Reader }{},
			Rel: rel,
		},
	}

	require.NoError(t, s.Reset(NewMockCompile(t)))
	require.Nil(t, s.DataSource.R)
	require.Same(t, rel, s.DataSource.Rel)
}

func TestPreparedScopeRunReleasesCompletedReader(t *testing.T) {
	for _, outcome := range []string{"success", "read error", "read panic"} {
		t.Run(outcome, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.BuildPipelineContext(context.Background())
			reader := &mockReaderForParallelOrderBy{}
			rel := &mockRelationForMembershipFilter{}
			scan := table_scan.NewArgument()
			scope := &Scope{
				RootOp: scan,
				Proc:   proc,
				DataSource: &Source{
					R:   reader,
					Rel: rel,
				},
			}
			reader.onRead = func() {
				require.Same(t, reader, scope.DataSource.R, "reader must remain live during execution")
				if outcome == "read panic" {
					panic("read panic")
				}
			}
			if outcome == "read error" {
				reader.readErr = moerr.NewInternalErrorNoCtx("read error")
			}
			compile := &Compile{proc: proc, isPrepare: true}
			err := scope.Run(compile)
			if outcome == "success" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, outcome)
			}
			require.Equal(t, 1, reader.closeCalls)
			require.Nil(t, scan.Reader)
			require.Nil(t, scope.DataSource.R)
			require.Same(t, rel, scope.DataSource.Rel)
		})
	}
}

func TestScopeRunAppliesScanReadPolicy(t *testing.T) {
	for _, skip := range []bool{false, true} {
		for _, fromObjRef := range []bool{false, true} {
			for _, entries := range []bool{false, true} {
				proc := testutil.NewProcess(t)
				proc.BuildPipelineContext(context.Background())
				reader := &mockReaderForParallelOrderBy{}
				node := &plan.Node{NodeType: plan.Node_TABLE_SCAN}
				if skip {
					node.ReadPolicy = uint64(fileservice.ColumnPrefetch | fileservice.SkipFullFilePreloads)
				}
				if entries {
					node.TableDef = &plan.TableDef{TableType: catalog.SystemSI_IVFFLAT_TblType_Entries}
				}
				tableDef := &plan.TableDef{TblId: 42}
				if fromObjRef {
					// A rewritten scan can carry its table only in the object reference.
					tableDef.TblId = 0
					node.ObjRef = &plan.ObjectRef{Obj: 42}
				}
				scope := &Scope{
					RootOp: table_scan.NewArgument(),
					Proc:   proc,
					DataSource: &Source{
						R:        reader,
						Rel:      &mockRelationForMembershipFilter{},
						TableDef: tableDef,
						node:     node,
					},
				}
				require.NoError(t, scope.Run(&Compile{proc: proc}))
				want := fileservice.Policy(0)
				if skip {
					want = fileservice.SkipFullFilePreloads | fileservice.ColumnPrefetch
				}
				if entries {
					// An entries table reads whole objects into the index-file cache.
					want = fileservice.IndexFileObject
				}
				require.Equal(t, []fileservice.Policy{want}, reader.readPolicies)
				wantGroup := uint64(0)
				if want != 0 {
					wantGroup = 42
				}
				require.Equal(t, []uint64{wantGroup}, reader.readGroups, "the reads of a scan with a policy are grouped by their table")
			}
		}
	}
}

func TestScopeSmallExtentReadsOnlyForTPLockingSelect(t *testing.T) {
	for _, tc := range []struct {
		name     string
		execType plan2.ExecType
		stmt     plan.Query_StatementType
		lock     bool
		want     bool
	}{
		{"TP locking select", plan2.ExecTypeTP, plan.Query_SELECT, true, true},
		{"TP plain select", plan2.ExecTypeTP, plan.Query_SELECT, false, false},
		{"AP locking select", plan2.ExecTypeAP_ONECN, plan.Query_SELECT, true, false},
		{"TP DML", plan2.ExecTypeTP, plan.Query_UPDATE, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.BuildPipelineContext(t.Context())
			c := &Compile{proc: proc, execType: tc.execType}
			q := &plan.Query{StmtType: tc.stmt}
			if tc.lock {
				q.Nodes = []*plan.Node{{NodeType: plan.Node_LOCK_OP}}
			}
			require.NoError(t, c.validateLockPlan(&plan.Plan{Plan: &plan.Plan_Query{Query: q}}))
			scan := table_scan.NewArgument()
			scan.PreferSmallExtentReads = !tc.want
			reader := &mockReaderForParallelOrderBy{onRead: func() {
				require.Equal(t, tc.want, scan.PreferSmallExtentReads)
			}}
			scope := &Scope{Proc: proc, RootOp: scan, DataSource: &Source{R: reader}}
			require.NoError(t, scope.Run(c))
			require.Len(t, reader.readPolicies, 1)
		})
	}
}

func TestPreparedScopeRunReleasesBuiltReader(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		name := "direct"
		if parallel {
			name = "parallel single reader"
		}
		t.Run(name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.BuildPipelineContext(context.Background())
			reader := &mockReaderForParallelOrderBy{}
			rel := &mockRelationForParallelOrderBy{readers: []engine.Reader{reader}}
			scope := &Scope{
				RootOp:   table_scan.NewArgument(),
				Proc:     proc,
				NodeInfo: engine.Node{Mcpu: 1},
				DataSource: &Source{
					Rel: rel,
				},
			}
			reader.onRead = func() {
				require.Same(t, reader, scope.DataSource.R)
			}
			compile := &Compile{proc: proc, isPrepare: true}
			configureReaderPathTest(t, compile, scope)
			var err error
			if parallel {
				err = scope.ParallelRun(compile)
			} else {
				err = scope.Run(compile)
			}
			require.NoError(t, err)
			require.Equal(t, 1, reader.closeCalls)
			require.Nil(t, scope.DataSource.R)
			require.Same(t, rel, scope.DataSource.Rel)
		})
	}
}

func TestPreparedParallelWorkersReleaseBuiltReaders(t *testing.T) {
	c := NewMockCompile(t)
	c.isPrepare = true
	readers := []*mockReaderForParallelOrderBy{{}, {}}
	source := &Scope{
		RootOp:   table_scan.NewArgument(),
		Proc:     c.proc,
		NodeInfo: engine.Node{Mcpu: 2},
		DataSource: &Source{
			Rel: &mockRelationForParallelOrderBy{readers: []engine.Reader{
				readers[0], readers[1],
			}},
		},
	}
	configureReaderPathTest(t, c, source)
	parallel, err := buildScanParallelRun(source, c)
	require.NoError(t, err)
	require.Len(t, parallel.PreScopes, 2)
	for i, worker := range parallel.PreScopes {
		require.Same(t, readers[i], worker.DataSource.R)
		require.NoError(t, worker.Run(c))
		require.Equal(t, 1, readers[i].closeCalls)
		require.Nil(t, worker.DataSource.R)
	}
}

func TestLockMetaResetKeepsReusableRelationHandles(t *testing.T) {
	l := NewLockMeta()
	databaseRel := &mockRelationForMembershipFilter{}
	tableRel := &mockRelationForMembershipFilter{}
	l.database_rel = databaseRel
	l.table_rel = tableRel

	l.reset(nil)

	require.Same(t, databaseRel, l.database_rel)
	require.Same(t, tableRel, l.table_rel)
}

func TestScopeSerialization2(t *testing.T) {
	testCompile := NewMockCompile(t)
	var reg process.WaitRegister
	testCompile.proc.Reg.MergeReceivers = []*process.WaitRegister{&reg}

	// join->Shuffle->Dispatch
	s := generateScopeWithRootOperator(
		testCompile.proc,
		[]vm.OpType{vm.HashJoin, vm.Shuffle, vm.Dispatch})
	s.IsEnd = true
	//join->connector
	s1 := generateScopeWithRootOperator(
		testCompile.proc,
		[]vm.OpType{vm.HashJoin, vm.Connector})
	s.PreScopes = []*Scope{s1}

	// tablescan-> projection -> connector.)
	s2 := generateScopeWithRootOperator(
		testCompile.proc,
		[]vm.OpType{vm.TableScan, vm.Projection, vm.Connector})
	s.PreScopes[0].PreScopes = []*Scope{s2}
	scopeData, err := encodeScope(s)
	require.NoError(t, err)
	scope, err := decodeScope(scopeData, testCompile.proc, true, nil)
	require.NoError(t, err)
	checkScopeRoot(t, scope)
}

func TestDecodeRemoteScopePreservesRemoteRunContextDuringPipelineInit(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.counterSet = &perfcounter.CounterSet{}
	sourceScope := generateScopeWithRootOperator(
		testCompile.proc,
		[]vm.OpType{vm.TableScan, vm.Projection})
	scopeData, err := encodeScope(sourceScope)
	require.NoError(t, err)

	remoteScope, err := decodeScope(scopeData, testCompile.proc, true, nil)
	require.NoError(t, err)
	testCompile.scopes = []*Scope{remoteScope}
	testCompile.InitPipelineContextToExecuteQuery()

	require.Equal(t, true, testCompile.proc.Ctx.Value(defines.RemoteRunContext{}))
	require.Equal(t, true, remoteScope.Proc.Ctx.Value(defines.RemoteRunContext{}))
}

func generateScopeCases(t *testing.T, testCases []string) []*Scope {
	// getScope method generate and return the scope of a SQL string.
	getScope := func(t1 *testing.T, sql string) *Scope {
		proc := testutil.NewProcess(t)
		ctrl := gomock.NewController(t)
		txnCli, txnOp := newTestTxnClientAndOp(ctrl)
		proc.Base.TxnClient = txnCli
		proc.Base.TxnOperator = txnOp
		e := newStubEngine()
		db := newStubDatabase("tpch")
		db.rels["nation"] = newStubRelation("nation")
		db.rels["region"] = newStubRelation("region")
		e.dbs["tpch"] = db
		compilerCtx := plan2.NewMockCompilerContext(true, testutil.NewPlanProcess(t1))
		compilerCtx.SetContext(defines.AttachAccountId(context.Background(), catalog.System_Account))
		opt := plan2.NewBaseOptimizer(compilerCtx)
		ctx := compilerCtx.GetContext()
		stmts, err := mysql.Parse(ctx, sql, 1)
		require.NoError(t1, err)
		qry, err := opt.Optimize(stmts[0], false, nil)
		require.NoError(t1, err)
		proc.Ctx = ctx
		proc.ReplaceTopCtx(ctx)
		c := NewCompile("test", "tpch", sql, "", "", e, proc, nil, false, nil, time.Now())
		qry.Nodes[0].Stats.Cost = 10000000 // to hint this is ap query for unit test
		err = c.Compile(ctx, &plan.Plan{Plan: &plan.Plan_Query{Query: qry}}, func(batch *batch.Batch, crs *perfcounter.CounterSet) error {
			return nil
		})
		require.NoError(t1, err)
		// ignore the last operator if it's output
		if c.scopes[0].RootOp.OpType() == vm.Output {
			c.scopes[0].RootOp = c.scopes[0].RootOp.GetOperatorBase().GetChildren(0)
		}
		return c.scopes[0]
	}

	result := make([]*Scope, len(testCases))
	for i, sql := range testCases {
		result[i] = getScope(t, sql)
	}
	return result
}

func TestMessageSenderOnClientReceive(t *testing.T) {
	sender := new(messageSenderOnClient)
	sender.receiveCh = make(chan morpc.Message, 1)

	// case 1: use source context, and source context is canceled
	{
		sourceCtx, sourceCancel := context.WithCancel(context.Background())
		sender.ctx = sourceCtx
		sender.ctxCancel = sourceCancel
		sourceCancel()
		v, err := sender.receiveMessage()
		require.NoError(t, err)
		require.Equal(t, nil, v)
	}

	// case 2: use derived context, and source context is canceled
	{
		sourceCtx, sourceCancel := context.WithCancel(context.Background())
		receiveCtx, receiveCancel := context.WithTimeout(sourceCtx, 3*time.Second)
		sender.ctx = receiveCtx
		sender.ctxCancel = receiveCancel
		sourceCancel()

		startTime := time.Now()
		v, err := sender.receiveMessage()
		require.NoError(t, err)
		require.Equal(t, nil, v)
		require.True(t, time.Since(startTime) < 3*time.Second)
		receiveCancel()
	}

	// case 3: receive a nil message
	{
		sourceCtx, sourceCancel := context.WithCancel(context.Background())
		sender.ctx = sourceCtx
		sender.ctxCancel = sourceCancel
		sender.receiveCh <- nil
		_, err := sender.receiveMessage()
		require.NotNil(t, err)
		sourceCancel()
	}

	// case 4: receive a message
	{
		sourceCtx, sourceCancel := context.WithCancel(context.Background())
		sender.ctx = sourceCtx
		sender.ctxCancel = sourceCancel
		data := &pipeline.Message{}
		sender.receiveCh <- data
		v, err := sender.receiveMessage()
		require.NoError(t, err)
		require.Equal(t, data, v)
		sourceCancel()
	}

	// case 5: channel is closed
	{
		sourceCtx, sourceCancel := context.WithCancel(context.Background())
		sender.ctx = sourceCtx
		sender.ctxCancel = sourceCancel
		close(sender.receiveCh)
		_, err := sender.receiveMessage()
		require.NotNil(t, err)
	}
}

func TestMessageSenderOnClientReceiveBatchContextDone(t *testing.T) {
	t.Run("cancel preserves context identity", func(t *testing.T) {
		sender := new(messageSenderOnClient)
		sender.receiveCh = make(chan morpc.Message, 1)
		ctx, cancel := context.WithCancel(context.Background())
		sender.ctx = ctx
		sender.ctxCancel = cancel
		cancel()

		bat, over, err := sender.receiveBatch()
		require.Nil(t, bat)
		require.False(t, over)
		require.Error(t, err)
		require.ErrorIs(t, err, ctx.Err())
	})

	t.Run("upstream deadline preserves context identity", func(t *testing.T) {
		sender := new(messageSenderOnClient)
		sender.receiveCh = make(chan morpc.Message, 1)
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		sender.ctx = ctx
		sender.ctxCancel = cancel
		defer cancel()

		<-ctx.Done()

		bat, over, err := sender.receiveBatch()
		require.Nil(t, bat)
		require.False(t, over)
		require.Error(t, err)
		require.ErrorIs(t, err, ctx.Err())
	})

	t.Run("internal deadline returns rpc timeout", func(t *testing.T) {
		sender := new(messageSenderOnClient)
		sender.receiveCh = make(chan morpc.Message, 1)
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		sender.ctx = ctx
		sender.ctxCancel = cancel
		sender.useInternalTimeout = true
		defer cancel()

		<-ctx.Done()

		bat, over, err := sender.receiveBatch()
		require.Nil(t, bat)
		require.False(t, over)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrRPCTimeout))
	})

	t.Run("cancel during merge loop preserves context identity", func(t *testing.T) {
		sender := new(messageSenderOnClient)
		sender.receiveCh = make(chan morpc.Message, 1)
		ctx, cancel := context.WithCancel(context.Background())
		sender.ctx = ctx
		sender.ctxCancel = cancel
		defer cancel()

		sender.receiveCh <- &pipeline.Message{Sid: pipeline.Status_WaitingNext, Data: []byte("partial")}
		go func() {
			time.Sleep(10 * time.Millisecond)
			cancel()
		}()

		bat, over, err := sender.receiveBatch()
		require.Nil(t, bat)
		require.False(t, over)
		require.Error(t, err)
		require.ErrorIs(t, err, ctx.Err())
	})
}

func TestMessageSenderOnClientReceiveBatchReturnsStreamClosed(t *testing.T) {
	sender := new(messageSenderOnClient)
	sender.ctx = context.Background()
	sender.receiveCh = make(chan morpc.Message)
	close(sender.receiveCh)

	bat, over, err := sender.receiveBatch()
	require.Nil(t, bat)
	require.False(t, over)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrStreamClosed))
	require.True(t, sender.safeToClose)
	require.True(t, sender.receiveClosed)
}

func TestNewParallelScope(t *testing.T) {
	// function `newParallelScope` will dispatch one scope's work into n scopes.
	testCompile := NewMockCompile(t)

	var reg process.WaitRegister
	testCompile.proc.Reg.MergeReceivers = []*process.WaitRegister{&reg}

	// 1. test (rightSemi -> projection -> limit -> connector.)
	{
		scopeToParallel := generateScopeWithRootOperator(
			testCompile.proc,
			[]vm.OpType{vm.HashJoin, vm.Projection, vm.Limit, vm.Connector})

		scopeToParallel.NodeInfo.Mcpu = 4
		_, ss := newParallelScope(scopeToParallel)
		require.NoError(t, checkScopeWithExpectedList(ss[0], []vm.OpType{vm.HashJoin, vm.Projection, vm.Limit, vm.Connector}))
		require.NoError(t, checkScopeWithExpectedList(ss[1], []vm.OpType{vm.HashJoin, vm.Projection, vm.Limit, vm.Connector}))
		require.NoError(t, checkScopeWithExpectedList(ss[2], []vm.OpType{vm.HashJoin, vm.Projection, vm.Limit, vm.Connector}))
		require.NoError(t, checkScopeWithExpectedList(ss[3], []vm.OpType{vm.HashJoin, vm.Projection, vm.Limit, vm.Connector}))
	}

	// 2. test (right -> filter -> projection -> connector.)
	{
		scopeToParallel := generateScopeWithRootOperator(
			testCompile.proc,
			[]vm.OpType{vm.HashJoin, vm.Filter, vm.Projection, vm.Connector})

		scopeToParallel.NodeInfo.Mcpu = 4

		_, ss := newParallelScope(scopeToParallel)
		require.NoError(t, checkScopeWithExpectedList(ss[0], []vm.OpType{vm.HashJoin, vm.Filter, vm.Projection, vm.Connector}))
		require.NoError(t, checkScopeWithExpectedList(ss[1], []vm.OpType{vm.HashJoin, vm.Filter, vm.Projection, vm.Connector}))
		require.NoError(t, checkScopeWithExpectedList(ss[2], []vm.OpType{vm.HashJoin, vm.Filter, vm.Projection, vm.Connector}))
		require.NoError(t, checkScopeWithExpectedList(ss[3], []vm.OpType{vm.HashJoin, vm.Filter, vm.Projection, vm.Connector}))
	}

	// 3. test (rightanti -> shuffle  -> dispatch.)
	{
		scopeToParallel := generateScopeWithRootOperator(
			testCompile.proc,
			[]vm.OpType{vm.HashJoin, vm.Shuffle, vm.Dispatch})

		scopeToParallel.NodeInfo.Mcpu = 3
		templateShuffle := scopeToParallel.RootOp.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle)
		templateShuffle.BucketNum = 3

		_, ss := newParallelScope(scopeToParallel)
		require.NoError(t, checkScopeWithExpectedList(ss[0], []vm.OpType{vm.HashJoin, vm.Shuffle, vm.Dispatch}))
		require.NoError(t, checkScopeWithExpectedList(ss[1], []vm.OpType{vm.HashJoin, vm.Shuffle, vm.Dispatch}))
		require.NoError(t, checkScopeWithExpectedList(ss[2], []vm.OpType{vm.HashJoin, vm.Shuffle, vm.Dispatch}))
		firstPool := ss[0].RootOp.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle).GetShufflePool()
		require.Same(t, firstPool, ss[1].RootOp.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle).GetShufflePool())
		require.Same(t, firstPool, ss[2].RootOp.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle).GetShufflePool())
		require.Nil(t, templateShuffle.GetShufflePool())

		_, nextGeneration := newParallelScope(scopeToParallel)
		nextPool := nextGeneration[0].RootOp.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle).GetShufflePool()
		require.NotSame(t, firstPool, nextPool)
		require.Nil(t, templateShuffle.GetShufflePool())
	}
}

func TestNewParallelScopeConsolidatesOrderedTopStreams(t *testing.T) {
	c := NewMockCompile(t)
	external := process.NewPipelineEdge(1, 1)
	external.OrderedStream = true
	limitExpr := plan2.MakePlan2Uint64ConstExprWithType(100000)
	orderBy := []*plan.OrderBySpec{{
		Expr: plan.NewColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 0, ""),
	}}
	localTop := top.NewArgument().WithLimit(limitExpr).WithFs(orderBy).WithOrderedOutput()
	localTop.AppendChild(table_scan.NewArgument())
	out := connector.NewArgument().WithReg(external)
	out.AppendChild(localTop)
	s := &Scope{
		Magic:    Normal,
		NodeInfo: engine.Node{Mcpu: 4},
		Proc:     c.proc,
		RootOp:   out,
	}

	ordered, workers := newParallelScope(s)
	require.Equal(t, Merge, ordered.Magic)
	require.True(t, ordered.ConcurrentPreScopes)
	require.Equal(t, 1, ordered.NodeInfo.Mcpu)
	require.Len(t, workers, 4)
	require.Len(t, ordered.PreScopes, 4)
	require.Len(t, ordered.Proc.Reg.MergeReceivers, 4)

	orderedOut, ok := ordered.RootOp.(*connector.Connector)
	require.True(t, ok)
	require.Same(t, external, orderedOut.Reg)
	globalTop, ok := orderedOut.GetOperatorBase().GetChildren(0).(*mergetop.MergeTop)
	require.True(t, ok)
	require.True(t, globalTop.OrderedStreams)
	require.Same(t, limitExpr, globalTop.Limit)
	for i, worker := range workers {
		workerOut, ok := worker.RootOp.(*connector.Connector)
		require.True(t, ok)
		require.Same(t, ordered.Proc.Reg.MergeReceivers[i], workerOut.Reg)
		require.Equal(t, 1, workerOut.Reg.NilBatchCnt)
		require.True(t, workerOut.Reg.OrderedStream)
		_, ok = workerOut.GetOperatorBase().GetChildren(0).(*top.Top)
		require.True(t, ok)
	}

	s.release()
	c.proc.Free()
}

func TestParallelScopeGenerationsReleasedAtCompileResetBoundary(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.isPrepare = true
	testCompile.proc.Reg.MergeReceivers = []*process.WaitRegister{{}}
	scopeToParallel := generateScopeWithRootOperator(
		testCompile.proc,
		[]vm.OpType{vm.HashJoin, vm.Projection, vm.Limit, vm.Connector},
	)
	scopeToParallel.NodeInfo.Mcpu = 2

	first, firstWorkers := newParallelScope(scopeToParallel)
	require.Len(t, firstWorkers, 2)
	require.Contains(t, scopeToParallel.PreScopes, first)
	require.Equal(t, []*Scope{first}, scopeToParallel.parallelGenerations)

	require.NoError(t, scopeToParallel.reset(testCompile, false))
	require.NotContains(t, scopeToParallel.PreScopes, first)
	require.Empty(t, scopeToParallel.parallelGenerations)

	second, secondWorkers := newParallelScope(scopeToParallel)
	require.Len(t, secondWorkers, 2)
	require.Contains(t, scopeToParallel.PreScopes, second)
	require.Equal(t, []*Scope{second}, scopeToParallel.parallelGenerations)
	require.Len(t, scopeToParallel.PreScopes, 1,
		"reused execution must retain only its current physical generation")

	// The final generation remains attached for post-run physical-plan
	// analysis and is released with the owning template.
	scopeToParallel.release()
}

func TestCompileExternValueScan(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.cnList = engine.Nodes{engine.Node{Addr: "cn1:6001"}, engine.Node{Addr: "cn2:6001"}}
	testCompile.addr = "cn1:6001"
	testCompile.execType = plan2.ExecTypeAP_MULTICN
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}
	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			Filepath: "test.csv",
		},
	}
	n := &plan.Node{
		TableDef:   &plan.TableDef{},
		ExternScan: &plan.ExternScan{},
	}
	rs, err := testCompile.compileExternValueScan(n, param, true)
	require.NoError(t, err)
	require.NoError(t, checkScopeWithExpectedList(rs[0], []vm.OpType{vm.External}))
}

func TestCompileExternScanParallelWrite(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.cnList = engine.Nodes{engine.Node{Addr: "cn1:6001", Mcpu: 4}, engine.Node{Addr: "cn2:6001", Mcpu: 4}}
	testCompile.addr = "cn1:6001"
	testCompile.execType = plan2.ExecTypeAP_MULTICN
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}
	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			Filepath: "test.csv",
		},
	}
	n := &plan.Node{
		TableDef:   &plan.TableDef{},
		ExternScan: &plan.ExternScan{},
	}
	rs, err := testCompile.compileExternScanParallelWrite(n, param, []string{"a", "b"}, []int64{100000, 100000}, true)
	require.NoError(t, err)
	require.NoError(t, checkScopeWithExpectedList(rs[0], []vm.OpType{vm.Merge}))
	require.NoError(t, checkScopeWithExpectedList(rs[0].PreScopes[0], []vm.OpType{vm.External, vm.Dispatch}))
}

func TestGetLoadWriteS3ParallelSizeCapsLoad(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.ncpu = 16
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}
	n := &plan.Node{Stats: &plan.Stats{
		Cost:    float64(colexec.WriteS3Threshold * 16),
		Rowsize: 1,
	}}

	require.Equal(t, 16, testCompile.getLoadWriteS3ParallelSize(n, 16))

	testCompile.anal.qry.LoadTag = true
	require.Equal(t, loadWriteS3ParallelSizeLimit, testCompile.getLoadWriteS3ParallelSize(n, 16))
}

// TestCompileExternScanParallelWriteSourceScopeHasCorrectAddr verifies the
// regression fix for #25554: compileExternScanParallelWrite constructs the
// source scope with the current CN address so sameExecutionNode correctly
// identifies it as local in constructDispatchLocalAndRemote. Without this
// fix the empty address causes RemoteRegs to be generated with an empty
// NodeAddr, leading to "SendToAnyLocalFunc should not send to remote" and
// infinite morpc retry to an empty address.
func TestCompileExternScanParallelWriteSourceScopeHasCorrectAddr(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.cnList = engine.Nodes{{Addr: "cn1:6001", Mcpu: 4}}
	testCompile.addr = "cn1:6001"
	testCompile.execType = plan2.ExecTypeAP_ONECN
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}
	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			Filepath: "test.csv",
		},
	}
	// Use explicit stats to guarantee mcpu >= 2 regardless of GOMAXPROCS.
	n := &plan.Node{
		TableDef:   &plan.TableDef{},
		ExternScan: &plan.ExternScan{},
		Stats:      &plan.Stats{Cost: 1000000, Rowsize: 2000},
	}
	rs, err := testCompile.compileExternScanParallelWrite(n, param, []string{"a"}, []int64{100000}, true)
	require.NoError(t, err)

	// The source scope (pre-scope of the first returned scope) must have
	// the current CN address so sameExecutionNode matches the merge scopes.
	sourceScope := rs[0].PreScopes[0]
	require.Equal(t, testCompile.addr, sourceScope.NodeInfo.Addr,
		"source scope address must match current CN so dispatch stays local")

	// Dispatch must be SendToAnyLocalFunc with zero RemoteRegs.
	dispatchOp, ok := sourceScope.RootOp.(*dispatch.Dispatch)
	require.True(t, ok, "source scope must have a dispatch root operator")
	require.Equal(t, dispatch.SendToAnyLocalFunc, dispatchOp.FuncId)
	require.Empty(t, dispatchOp.RemoteRegs,
		"RemoteRegs must be empty; a non-empty RemoteRegs with SendToAnyLocalFunc causes 'should not send to remote' error")
	require.Len(t, dispatchOp.LocalRegs, len(rs),
		"all merge scopes are on the current CN so LocalRegs must cover every merge scope")
}

func TestConstructLocalDispatchFromScopesRejectsRemoteTarget(t *testing.T) {
	testCompile := NewMockCompile(t)
	source := &Scope{NodeInfo: engine.Node{Addr: "cn1:6001", Mcpu: 2}}
	localTarget := &Scope{
		NodeInfo: engine.Node{Addr: "cn1:6001", Mcpu: 1},
		Proc:     testCompile.proc.NewNoContextChildProc(1),
	}
	remoteTarget := &Scope{
		NodeInfo: engine.Node{Addr: "cn2:6001", Mcpu: 1},
		Proc:     testCompile.proc.NewNoContextChildProc(1),
	}

	arg, err := constructLocalDispatchFromScopes(0, []*Scope{localTarget}, source)
	require.NoError(t, err)
	require.Len(t, arg.LocalRegs, 1)
	require.Empty(t, arg.RemoteRegs)
	require.Equal(t, []int{0}, arg.ShuffleRegIdxLocal)

	untouchedTarget := &Scope{
		NodeInfo: engine.Node{Addr: "cn1:6001", Mcpu: 1},
		Proc:     testCompile.proc.NewNoContextChildProc(1),
	}
	beforeNilBatchCnt := untouchedTarget.Proc.Reg.MergeReceivers[0].NilBatchCnt
	_, err = constructLocalDispatchFromScopes(0, []*Scope{untouchedTarget, remoteTarget}, source)
	require.Error(t, err)
	require.Contains(t, err.Error(), "different CN")
	require.Equal(t, beforeNilBatchCnt, untouchedTarget.Proc.Reg.MergeReceivers[0].NilBatchCnt,
		"validation failure must not partially mutate earlier targets")
	require.Empty(t, remoteTarget.RemoteReceivRegInfos)
}

func TestNewMergeScopeReceiverConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name         string
		workers      int
		remote, load bool
	}{{"empty", -1, false, false}, {"zero_workers", 0, false, false}, {"local", 1, false, false}, {"parallel", 8, false, false}, {"remote", 8, true, false}, {"load", 8, false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewMockCompile(t)
			c.addr = "cn1:6001"
			c.anal = &AnalyzeModule{qry: &plan.Query{}}
			var inputs []*Scope
			if tc.workers >= 0 {
				addr := c.addr
				if tc.remote {
					addr = "cn2:6001"
				}
				c.proc.Base.LoadTag = tc.load
				input := newScope(Normal)
				input.NodeInfo = engine.Node{Addr: addr, Mcpu: tc.workers}
				input.Proc = c.proc.NewNoContextChildProc(0)
				inputs = []*Scope{input}
			}
			s := c.newMergeScope(inputs)
			t.Cleanup(func() { ReleaseScopes([]*Scope{s}) })
			require.Equal(t, inputs, s.PreScopes)
			require.True(t, c.hasMergeOp)
			if len(inputs) == 0 {
				require.Nil(t, s.Proc.Reg.MergeReceivers)
				return
			}
			require.Len(t, s.Proc.Reg.MergeReceivers, 1)
			reg := s.Proc.Reg.MergeReceivers[0]
			require.Same(t, reg, inputs[0].RootOp.(*connector.Connector).Reg)
			length, capacity := process.WaitRegisterChannelState(reg)
			require.Zero(t, length)
			wantCapacity := max(1, tc.workers)
			if tc.load {
				wantCapacity = loadMergeReceiverChannelBufferSize
			}
			require.Equal(t, wantCapacity, capacity)
			wantEnds := tc.workers
			if tc.remote {
				wantEnds = 1
			}
			require.Equal(t, wantEnds, reg.NilBatchCnt)
			select {
			case <-reg.Done():
				t.Fatal("fresh edge is terminal")
			default:
			}
			select {
			case <-reg.Aborted():
				t.Fatal("fresh edge is aborted")
			default:
			}
		})
	}
}

func TestConstructLocalDispatchFromScopesRejectsInvalidInputs(t *testing.T) {
	testCompile := NewMockCompile(t)
	source := &Scope{NodeInfo: engine.Node{Addr: "cn1:6001", Mcpu: 2}}
	validTarget := &Scope{
		NodeInfo: engine.Node{Addr: "cn1:6001", Mcpu: 1},
		Proc:     testCompile.proc.NewNoContextChildProc(1),
	}

	tests := []struct {
		name    string
		idx     int
		targets []*Scope
		source  *Scope
		errText string
	}{
		{
			name:    "nil source",
			targets: []*Scope{validTarget},
			errText: "source scope is nil",
		},
		{
			name:    "empty targets",
			source:  source,
			targets: nil,
			errText: "requires at least one target scope",
		},
		{
			name:    "nil target",
			source:  source,
			targets: []*Scope{nil},
			errText: "target scope 0 is nil",
		},
		{
			name:   "target without process",
			source: source,
			targets: []*Scope{{
				NodeInfo: engine.Node{Addr: "cn1:6001", Mcpu: 1},
			}},
			errText: "target scope 0 has no process",
		},
		{
			name:    "merge receiver index out of range",
			idx:     1,
			source:  source,
			targets: []*Scope{validTarget},
			errText: "has no merge receiver at index 1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := constructLocalDispatchFromScopes(tt.idx, tt.targets, tt.source)
			require.Error(t, err)
			require.Contains(t, err.Error(), tt.errText)
		})
	}
}

// A prepared statement's cached compile reuses its scope tree across
// executions. The previous run's cleanup delivers End into the pipeline edges
// and marks them done; a done edge silently rejects both data and End, so
// without clearing that state the next run's receivers would wait forever.
// Scope.Reset must clear the terminal state on the whole scope tree.
func TestScopeResetClearsPipelineEdgeTerminalState(t *testing.T) {
	testCompile := NewMockCompile(t)

	child := &Scope{
		Magic: Normal,
		Proc:  testCompile.proc.NewNoContextChildProc(1),
	}
	s := &Scope{
		Magic:     Merge,
		Proc:      testCompile.proc.NewNoContextChildProc(2),
		PreScopes: []*Scope{child},
	}

	regs := make([]*process.WaitRegister, 0, len(s.Proc.Reg.MergeReceivers)+len(child.Proc.Reg.MergeReceivers))
	regs = append(regs, s.Proc.Reg.MergeReceivers...)
	regs = append(regs, child.Proc.Reg.MergeReceivers...)
	for _, reg := range regs {
		require.True(t, reg.SendEnd())
		select {
		case <-reg.Done():
		default:
			t.Fatal("edge should be done after SendEnd")
		}
	}

	require.NoError(t, s.Reset(testCompile))

	for _, reg := range regs {
		select {
		case <-reg.Done():
			t.Fatal("Reset must clear edge terminal state for reuse")
		default:
		}
		select {
		case <-reg.Ch2:
			t.Fatal("Reset must drain stale buffered signals")
		default:
		}
		require.True(t, reg.SendEnd(), "edge must accept End again after Reset")
	}
}

func TestCompileExternScanParallelReadWrite(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.cnList = engine.Nodes{engine.Node{Addr: "cn1:6001", Mcpu: 4}, engine.Node{Addr: "cn2:6001", Mcpu: 4}}
	testCompile.addr = "cn1:6001"
	testCompile.execType = plan2.ExecTypeAP_MULTICN
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}
	ctx := fileservice.WithSQLFileAccess(t.Context(), "sys", "moadmin")
	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			Filepath: "test.csv",
			Tail:     &tree.TailParameter{},
		},
		ExParam: tree.ExParam{
			Ctx:    ctx,
			Strict: true,
		},
	}
	n := &plan.Node{
		TableDef:   &plan.TableDef{},
		ExternScan: &plan.ExternScan{},
	}
	filePath := fmt.Sprintf("%s/../../../test/distributed/resources/load_data/parallel_1.txt", GetFilePath())
	filePath = path.Clean("/" + filePath)
	fileSize := []int64{int64(colexec.WriteS3Threshold) * 2}
	ss, err := testCompile.compileExternScanParallelReadWrite(n, param, []string{filePath}, fileSize, true, -1)
	require.NoError(t, err)
	for _, scope := range ss {
		t.Cleanup(scope.release)
	}
	param.Strict = false
	ss, err = testCompile.compileExternScanParallelReadWrite(n, param, []string{filePath}, fileSize, false, -1)
	require.NoError(t, err)
	for _, scope := range ss {
		t.Cleanup(scope.release)
	}
	// This fixture is shorter than the nominal split, so the fast probe
	// reaches EOF. The compiler must pass on only the remaining whole range.
	require.NotEmpty(t, ss)
	ext := ss[0].RootOp.(*external.External)
	require.Equal(t, []int64{0, -1}, ext.Es.FileOffsetTotal[0].Offset)
	fileSize = []int64{int64(colexec.WriteS3Threshold) * 3}
	ss, err = testCompile.compileExternScanParallelReadWrite(n, param, []string{filePath}, fileSize, false, -1)
	require.NoError(t, err)
	for _, scope := range ss {
		t.Cleanup(scope.release)
	}
	fileSize = []int64{int64(colexec.WriteS3Threshold) * 8}
	shared, err := fileservice.NewLocalETLFS(defines.SharedFileServiceName, path.Dir(filePath))
	require.NoError(t, err)
	t.Cleanup(func() { shared.Close(t.Context()) })
	param.FileService = shared
	param.Filepath = fileservice.JoinPath(shared.Name(), path.Base(filePath))
	ss, err = testCompile.compileExternScanParallelReadWrite(n, param, []string{param.Filepath}, fileSize, false, -1)
	require.NoError(t, err)
	for _, scope := range ss {
		t.Cleanup(scope.release)
	}
	require.Len(t, ss, 2)
	require.Equal(t, []int64{0, -1}, ss[0].RootOp.(*external.External).Es.FileOffsetTotal[0].Offset)
	require.Empty(t, ss[1].RootOp.(*external.External).Es.FileOffsetTotal[0].Offset)

	// Compressed files should not be split for parallel read.
	gzPath := fmt.Sprintf("%s/../../../test/distributed/resources/load_data/parallel_1.txt.gz", GetFilePath())
	gzPath = path.Clean("/" + gzPath)
	_, err = testCompile.compileExternScanParallelReadWrite(n, param, []string{gzPath}, fileSize, false, -1)
	require.Error(t, err)
}

func TestCompileExternScanParallelReadWriteRejectsParquet(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.proc.Ctx = context.Background()
	testCompile.cnList = engine.Nodes{{Addr: "cn1:6001", Mcpu: 4}}
	testCompile.addr = "cn1:6001"
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}
	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			Format:   tree.PARQUET,
			Filepath: "test.parq",
			Tail:     &tree.TailParameter{},
		},
		ExParam: tree.ExParam{
			Parallel: true,
		},
	}
	n := &plan.Node{
		TableDef:   &plan.TableDef{},
		ExternScan: &plan.ExternScan{},
	}

	_, err := testCompile.compileExternScanParallelReadWrite(n, param, []string{"test.parq"}, []int64{int64(colexec.WriteS3Threshold) * 2}, true, -1)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal))
	require.Contains(t, err.Error(), "parquet load cannot use byte-offset parallel read")
}

func TestGetReadWriteParallelFlagDisablesParquetReadSplit(t *testing.T) {
	testCompile := NewMockCompile(t)
	fileList := []string{"test.parq"}

	readParallel, writeParallel := testCompile.getReadWriteParallelFlag(
		&tree.ExternParam{
			ExParamConst: tree.ExParamConst{Format: tree.PARQUET},
			ExParam:      tree.ExParam{Parallel: true},
		},
		fileList,
	)
	require.False(t, readParallel)
	require.True(t, writeParallel)

	readParallel, writeParallel = testCompile.getReadWriteParallelFlag(
		&tree.ExternParam{
			ExParamConst: tree.ExParamConst{Format: tree.PARQUET},
			ExParam: tree.ExParam{
				Local:    true,
				Parallel: true,
			},
		},
		fileList,
	)
	require.False(t, readParallel)
	require.True(t, writeParallel)

	readParallel, writeParallel = testCompile.getReadWriteParallelFlag(
		&tree.ExternParam{
			ExParamConst: tree.ExParamConst{
				Format:       tree.PARQUET,
				CompressType: tree.GZIP,
			},
			ExParam: tree.ExParam{
				Parallel: true,
			},
		},
		[]string{"test.parq.gz"},
	)
	require.False(t, readParallel)
	require.True(t, writeParallel)

	readParallel, writeParallel = testCompile.getReadWriteParallelFlag(
		&tree.ExternParam{
			ExParamConst: tree.ExParamConst{Format: tree.CSV},
			ExParam:      tree.ExParam{Parallel: true},
		},
		[]string{"test.csv"},
	)
	require.True(t, readParallel)
	require.True(t, writeParallel)

	readParallel, writeParallel = testCompile.getReadWriteParallelFlag(
		&tree.ExternParam{
			ExParamConst: tree.ExParamConst{Format: tree.PARQUET},
			ExParam: tree.ExParam{
				Parallel:              false,
				ParallelLoadRequested: true,
			},
		},
		fileList,
	)
	require.False(t, readParallel)
	require.False(t, writeParallel)
}

func TestCompileExternScanHiveFileFanout(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.cnList = engine.Nodes{{Addr: "cn1:6001", Mcpu: 2}, {Addr: "cn2:6001", Mcpu: 2}}
	testCompile.addr = "cn1:6001"
	testCompile.execType = plan2.ExecTypeAP_MULTICN
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}

	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType:         tree.S3,
			Filepath:         "warehouse/sales",
			Format:           tree.PARQUET,
			HivePartitioning: true,
			Tail:             &tree.TailParameter{},
		},
		ExParam: tree.ExParam{
			Parallel: true,
		},
	}
	n := &plan.Node{
		TableDef: &plan.TableDef{},
		ExternScan: &plan.ExternScan{
			TbColToDataCol: map[string]int32{},
		},
	}
	fileList := []string{
		"warehouse/sales/year=2024/month=01/p0.parquet",
		"warehouse/sales/year=2024/month=02/p1.parquet",
		"warehouse/sales/year=2025/month=01/p2.parquet",
		"warehouse/sales/year=2025/month=02/p3.parquet",
	}
	fileSize := []int64{10, 20, 30, 40}

	ss, err := testCompile.compileExternScanHiveFileFanout(n, param, fileList, fileSize, true)
	require.NoError(t, err)
	require.Len(t, ss, 4)
	require.Equal(t, "warehouse/sales", param.Filepath)
	require.True(t, param.Parallel)

	totalFiles := 0
	for _, scope := range ss {
		require.NoError(t, checkScopeWithExpectedList(scope, []vm.OpType{vm.External}))
		require.Equal(t, 1, scope.NodeInfo.Mcpu)
		ext, ok := scope.RootOp.(*external.External)
		require.True(t, ok)
		require.False(t, ext.Es.Extern.Parallel)
		require.Equal(t, "warehouse/sales", ext.Es.Extern.Filepath)
		require.Len(t, ext.Es.FileOffsetTotal, len(ext.Es.FileList))
		for _, off := range ext.Es.FileOffsetTotal {
			require.Equal(t, []int64{0, -1}, off.Offset)
		}
		totalFiles += len(ext.Es.FileList)
	}
	require.Equal(t, len(fileList), totalFiles)
}

func TestCompileExternScanParquetLoadFileFanout(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.cnList = engine.Nodes{{Addr: "cn1:6001", Mcpu: 2}, {Addr: "cn2:6001", Mcpu: 2}}
	testCompile.addr = "cn1:6001"
	testCompile.execType = plan2.ExecTypeAP_MULTICN
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}

	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.S3,
			Filepath: "warehouse/load/*.parquet",
			Format:   tree.PARQUET,
			Tail:     &tree.TailParameter{},
		},
		ExParam: tree.ExParam{
			ExternType: int32(plan.ExternType_LOAD),
			Parallel:   true,
		},
	}
	n := &plan.Node{
		TableDef: &plan.TableDef{},
		ExternScan: &plan.ExternScan{
			Type:           int32(plan.ExternType_LOAD),
			TbColToDataCol: map[string]int32{},
		},
	}
	fileList := []string{
		"warehouse/load/part-000.parquet",
		"warehouse/load/part-001.parquet",
		"warehouse/load/part-002.parquet",
	}
	fileSize := []int64{30, 10, 20}

	ss, err := testCompile.compileExternScanParquetLoadFileFanout(n, param, fileList, fileSize, true)
	require.NoError(t, err)
	require.Len(t, ss, 3)
	require.Equal(t, "warehouse/load/*.parquet", param.Filepath)
	require.True(t, param.Parallel)
	require.False(t, param.HivePartitioning)

	totalFiles := 0
	for _, scope := range ss {
		require.NoError(t, checkScopeWithExpectedList(scope, []vm.OpType{vm.External}))
		require.Equal(t, 1, scope.NodeInfo.Mcpu)
		ext, ok := scope.RootOp.(*external.External)
		require.True(t, ok)
		require.False(t, ext.Es.Extern.Parallel)
		require.False(t, ext.Es.Extern.HivePartitioning)
		require.Equal(t, "warehouse/load/*.parquet", ext.Es.Extern.Filepath)
		require.Len(t, ext.Es.FileOffsetTotal, len(ext.Es.FileList))
		for _, off := range ext.Es.FileOffsetTotal {
			require.Equal(t, []int64{0, -1}, off.Offset)
		}
		totalFiles += len(ext.Es.FileList)
	}
	require.Equal(t, len(fileList), totalFiles)
}

func TestCompileExternScanParquetLoadDefaultAtThresholdUsesFileFanoutWithoutFooterReads(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.proc.Base.SessionInfo.Account = "sys"
	testCompile.proc.Base.SessionInfo.Role = "moadmin"
	testCompile.addr = "cn1:6001"
	testCompile.ncpu = 2
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}
	testCompile.proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		if varName == "sql_mode" {
			return "", nil
		}
		return nil, nil
	})

	// This is the post-bind form of an omitted PARALLEL clause that crossed the
	// admission threshold. The files are deliberately not Parquet: successful
	// compilation proves the file-fanout branch does not open a footer before it
	// creates the independently executable scopes.
	dir := t.TempDir()
	for _, name := range []string{"part-0.parquet", "part-1.parquet"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("not a parquet file"), 0o600))
	}
	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.INFILE,
			Filepath: filepath.Join(dir, "part-*.parquet"),
			Format:   tree.PARQUET,
			FileSize: int64(plan2.LoadParallelMinSize),
			Tail:     &tree.TailParameter{},
		},
		ExParam: tree.ExParam{
			ExternType:            int32(plan.ExternType_LOAD),
			Parallel:              true,
			ParallelLoadRequested: true,
		},
	}
	createSQL, err := json.Marshal(param)
	require.NoError(t, err)
	n := &plan.Node{
		Stats:    &plan.Stats{Cost: float64(plan2.LoadParallelMinSize), Rowsize: 1},
		TableDef: &plan.TableDef{Createsql: string(createSQL)},
		ExternScan: &plan.ExternScan{
			Type:           int32(plan.ExternType_LOAD),
			TbColToDataCol: map[string]int32{},
		},
	}

	ss, err := testCompile.compileExternScan(n)
	require.NoError(t, err)
	require.Len(t, ss, 2)
	for _, scope := range ss {
		require.NoError(t, checkScopeWithExpectedList(scope, []vm.OpType{vm.External}))
		ext, ok := scope.RootOp.(*external.External)
		require.True(t, ok)
		require.False(t, ext.Es.Extern.Parallel)
		require.True(t, ext.Es.Extern.ParallelLoadRequested)
		require.True(t, ext.Es.ParquetWholeFileFanout)
		require.Empty(t, ext.Es.ParquetRowGroupShards)
		require.Len(t, ext.Es.FileList, 1)
	}
}

// parquetFanoutCancellationProbe models an admitted file shard that has begun
// execution and will only finish when the statement context is canceled.  The
// test uses it after compileExternScan has constructed the real bounded
// whole-file fanout shape; it deliberately has no timing dependency.
type parquetFanoutCancellationProbe struct {
	*colexec.MockOperator
	started    chan<- struct{}
	terminated *atomic.Int32
}

func (op *parquetFanoutCancellationProbe) Call(proc *process.Process) (vm.CallResult, error) {
	op.started <- struct{}{}
	<-proc.Ctx.Done()
	op.terminated.Add(1)
	return vm.CancelResult, proc.Ctx.Err()
}

func TestCompileExternScanParquetLoadDefaultFanoutContextCancellationTerminatesAllShards(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.proc.Base.SessionInfo.Account = "sys"
	testCompile.proc.Base.SessionInfo.Role = "moadmin"
	testCompile.addr = "cn1:6001"
	testCompile.ncpu = 2
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}
	testCompile.proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		if varName == "sql_mode" {
			return "", nil
		}
		return nil, nil
	})

	// This is the admitted post-bind form of an omitted PARALLEL clause. The
	// plan package owns the parser/binder/default transition; its focused tests
	// prove that transition. Here two files fill DOP, so compilation must create
	// two independently executable whole-file scopes without footer reads.
	dir := t.TempDir()
	for _, name := range []string{"part-0.parquet", "part-1.parquet"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("not a parquet file"), 0o600))
	}
	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.INFILE,
			Filepath: filepath.Join(dir, "part-*.parquet"),
			Format:   tree.PARQUET,
			FileSize: int64(plan2.LoadParallelMinSize),
			Tail:     &tree.TailParameter{},
		},
		ExParam: tree.ExParam{
			ExternType:            int32(plan.ExternType_LOAD),
			Parallel:              true,
			ParallelLoadRequested: true,
		},
	}
	createSQL, err := json.Marshal(param)
	require.NoError(t, err)
	n := &plan.Node{
		Stats:    &plan.Stats{Cost: float64(plan2.LoadParallelMinSize), Rowsize: 1},
		TableDef: &plan.TableDef{Createsql: string(createSQL)},
		ExternScan: &plan.ExternScan{
			Type:           int32(plan.ExternType_LOAD),
			TbColToDataCol: map[string]int32{},
		},
	}

	scopes, err := testCompile.compileExternScan(n)
	require.NoError(t, err)
	require.Len(t, scopes, 2)

	queryCtx, cancelQuery := context.WithCancel(context.Background())
	t.Cleanup(cancelQuery)
	testCompile.proc.BuildPipelineContext(queryCtx)
	started := make(chan struct{}, len(scopes))
	var terminated atomic.Int32
	for _, scope := range scopes {
		ext, ok := scope.RootOp.(*external.External)
		require.True(t, ok)
		require.Len(t, ext.Es.FileList, 1)
		scope.Proc = testCompile.proc.NewContextChildProc(0)
		scope.RootOp = &parquetFanoutCancellationProbe{
			MockOperator: colexec.NewMockOperator(),
			started:      started,
			terminated:   &terminated,
		}
	}
	testCompile.scopes = scopes
	testCompile.pn = &plan.Plan{}
	testCompile.execType = plan2.ExecTypeAP_ONECN
	testCompile.affectRows = &atomic.Uint64{}

	runDone := make(chan error, 1)
	go func() {
		_, err := testCompile.runOnce()
		runDone <- err
	}()
	for range scopes {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("admitted parquet fanout shard did not begin execution")
		}
	}

	// The client/query context is canceled only after every shard is in flight.
	// runOnce must return, and each independently admitted scope must observe
	// that cancellation. Transactional zero-partial-row visibility remains
	// asserted through the real LOAD rollback BVT.
	cancelQuery()
	select {
	case err := <-runDone:
		// A client cancellation must survive scope cleanup.
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("client cancellation did not terminate admitted parquet fanout")
	}
	require.Equal(t, int32(len(scopes)), terminated.Load())
	for _, scope := range scopes {
		require.ErrorIs(t, scope.Proc.Ctx.Err(), context.Canceled)
	}
}

func TestCompileExternScanIcebergCoordinator(t *testing.T) {
	testCompile := NewMockCompile(t)
	enableProtectedIcebergCNToCNForTest(t, testCompile)
	testCompile.cnList = engine.Nodes{{Addr: "cn1:6001", Mcpu: 2}, {Addr: "cn2:6001", Mcpu: 2}}
	testCompile.addr = "cn1:6001"
	testCompile.execType = plan2.ExecTypeAP_MULTICN
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}

	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.S3,
			Filepath: "warehouse/iceberg/orders",
			Format:   tree.PARQUET,
			Tail:     &tree.TailParameter{},
		},
		ExParam: tree.ExParam{
			ExternType: int32(plan.ExternType_ICEBERG_TB),
			Parallel:   true,
		},
	}
	n := &plan.Node{
		TableDef: &plan.TableDef{},
		ExternScan: &plan.ExternScan{
			Type:           int32(plan.ExternType_ICEBERG_TB),
			TbColToDataCol: map[string]int32{},
		},
	}
	dataTasks := []*pipeline.IcebergDataFileTask{
		{FilePath: "warehouse/iceberg/orders/part-0.parquet", FileSize: 100, RecordCount: 10, RowGroupStart: 0, RowGroupEnd: 1, HasResidualFilter: true, ResidualFilterHash: "filter_digest:part0"},
		{FilePath: "warehouse/iceberg/orders/part-1.parquet", FileSize: 60, RecordCount: 6, RowGroupStart: 1, RowGroupEnd: 2, HasResidualFilter: true, ResidualFilterHash: "filter_digest:part1"},
		{FilePath: "warehouse/iceberg/orders/part-2.parquet", FileSize: 40, RecordCount: 4, RowGroupStart: 2, RowGroupEnd: 3, HasResidualFilter: true, ResidualFilterHash: "filter_digest:part2"},
	}
	deleteTasks := []*pipeline.IcebergDeleteFileTask{
		{DeleteType: "position", DeleteFilePath: "warehouse/iceberg/orders/delete-0.parquet", ReferencedDataFile: dataTasks[0].FilePath},
		{DeleteType: "equality", DeleteFilePath: "warehouse/iceberg/orders/delete-all.parquet"},
		{DeleteType: "position", DeleteFilePath: "warehouse/iceberg/orders/delete-other.parquet", ReferencedDataFile: "warehouse/iceberg/orders/other.parquet"},
	}
	columns := []*pipeline.IcebergColumnMapping{{MoColIndex: 0, IcebergFieldId: 1, CurrentFieldName: "order_id"}}
	snapshot := &pipeline.IcebergSnapshotRuntime{SnapshotId: 42, SchemaId: 7}
	fileList := []string{dataTasks[0].FilePath, dataTasks[1].FilePath, dataTasks[2].FilePath}
	physicalFileSizes := []int64{500, 310, 270}
	runtime := icebergExternalScanRuntime{
		dataTasks:         dataTasks,
		fileList:          fileList,
		physicalFileSizes: physicalFileSizes,
		deleteTasks:       deleteTasks,
		columns:           columns,
		snapshot:          snapshot,
		objectIORef:       registerCompileTestObjectIO(t),
		hiddenReadCols:    []int32{3},
		needRowOrdinal:    true,
	}

	ss, err := testCompile.compileExternScanIcebergCoordinator(n, param, runtime, true)
	require.NoError(t, err)
	require.Len(t, ss, 1)
	require.True(t, param.Parallel)

	seen := make(map[string]bool)
	for _, scope := range ss {
		require.NoError(t, checkScopeWithExpectedList(scope, []vm.OpType{vm.External}))
		require.Equal(t, "cn1:6001", scope.NodeInfo.Addr)
		require.Equal(t, 1, scope.NodeInfo.Mcpu)
		require.True(t, scope.IsLoad)
		ext, ok := scope.RootOp.(*external.External)
		require.True(t, ok)
		require.False(t, ext.Es.Extern.Parallel)
		require.Equal(t, int32(plan.ExternType_ICEBERG_TB), ext.Es.Extern.ExternType)
		require.Equal(t, dataTasks, ext.Es.IcebergDataTasks)
		require.Equal(t, fileList, ext.Es.FileList)
		require.Equal(t, physicalFileSizes, ext.Es.FileSize)
		require.Len(t, ext.Es.FileOffsetTotal, len(ext.Es.IcebergDataTasks))
		require.Len(t, ext.Es.ParquetRowGroupShards, len(dataTasks))
		require.Equal(t, columns, ext.Es.IcebergColumns)
		require.Equal(t, snapshot, ext.Es.IcebergSnapshot)
		require.Equal(t, runtime.objectIORef, ext.Es.IcebergObjectIORef)
		require.Equal(t, []int32{3}, ext.Es.IcebergHiddenReadCols)
		require.True(t, ext.Es.NeedRowOrdinal)
		for i, task := range ext.Es.IcebergDataTasks {
			require.Equal(t, task.FilePath, ext.Es.FileList[i])
			require.Equal(t, int32(i), ext.Es.ParquetRowGroupShards[i].FileIndex)
			require.Equal(t, task.FileSize, ext.Es.ParquetRowGroupShards[i].Bytes)
			require.Equal(t, []int64{0, -1}, ext.Es.FileOffsetTotal[i].Offset)
			require.True(t, task.HasResidualFilter)
			require.NotEmpty(t, task.ResidualFilterHash)
			require.Greater(t, task.RowGroupEnd, task.RowGroupStart)
			seen[task.FilePath] = true
		}
		deletePaths := make(map[string]bool)
		for _, task := range ext.Es.IcebergDeleteTasks {
			deletePaths[task.DeleteFilePath] = true
		}
		require.True(t, deletePaths["warehouse/iceberg/orders/delete-all.parquet"])
		require.True(t, deletePaths["warehouse/iceberg/orders/delete-0.parquet"])
		require.False(t, deletePaths["warehouse/iceberg/orders/delete-other.parquet"])
	}
	require.Equal(t, map[string]bool{
		"warehouse/iceberg/orders/part-0.parquet": true,
		"warehouse/iceberg/orders/part-1.parquet": true,
		"warehouse/iceberg/orders/part-2.parquet": true,
	}, seen)
}

func TestIcebergProjectedAttrsKeepsMappedAndHiddenReadColumns(t *testing.T) {
	attrs := []plan.ExternAttr{
		{ColName: "id", ColIndex: 0},
		{ColName: "__mo_iceberg_data_file_path", ColIndex: 1},
		{ColName: "__mo_iceberg_row_ordinal", ColIndex: 2},
		{ColName: "new_optional", ColIndex: 3},
		{ColName: "__mo_iceberg_delete_key", ColIndex: 4},
		{ColName: "unused", ColIndex: 5},
	}
	got := icebergProjectedAttrs(attrs, []*pipeline.IcebergColumnMapping{
		{MoColIndex: 0, IcebergFieldId: 1, CurrentFieldName: "id"},
		{MoColIndex: 3, IcebergFieldId: 5, CurrentFieldName: "new_optional", DefaultNullFill: true},
	}, []int32{4})

	require.Equal(t, []plan.ExternAttr{
		{ColName: "id", ColIndex: 0},
		{ColName: "__mo_iceberg_data_file_path", ColIndex: 1},
		{ColName: "__mo_iceberg_row_ordinal", ColIndex: 2},
		{ColName: "new_optional", ColIndex: 3},
		{ColName: "__mo_iceberg_delete_key", ColIndex: 4},
	}, got)
}

func TestEnsureIcebergHiddenReadColumnsAddsSyntheticScanInput(t *testing.T) {
	param := &external.ExternalParam{
		ExParamConst: external.ExParamConst{
			Attrs: []plan.ExternAttr{
				{ColName: "id", ColIndex: 0},
				{ColName: "amount", ColIndex: 1},
			},
			Cols: []*plan.ColDef{
				{Name: "id"},
				{Name: "amount"},
			},
		},
	}
	ensureIcebergHiddenReadColumns(param, []*pipeline.IcebergColumnMapping{
		{MoColIndex: 0, CurrentFieldName: "id"},
		{MoColIndex: 2, CurrentFieldName: "hidden_key", IsHidden: true},
		{MoColIndex: 1, CurrentFieldName: "amount"},
	})

	require.Len(t, param.Cols, 3)
	require.Equal(t, "hidden_key", param.Cols[2].Name)
	require.Equal(t, []plan.ExternAttr{
		{ColName: "id", ColIndex: 0},
		{ColName: "amount", ColIndex: 1},
		{ColName: "hidden_key", ColIndex: 2},
	}, param.Attrs)
}

func TestConstructExternalLegacyPathDoesNotSetIcebergRuntime(t *testing.T) {
	node := &plan.Node{
		TableDef: &plan.TableDef{},
		ExternScan: &plan.ExternScan{
			Type:           int32(plan.ExternType_EXTERNAL_TB),
			TbColToDataCol: map[string]int32{},
		},
	}
	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.S3,
			Filepath: "warehouse/plain/*.parquet",
			Format:   tree.PARQUET,
			Tail:     &tree.TailParameter{},
		},
		ExParam: tree.ExParam{
			ExternType: int32(plan.ExternType_EXTERNAL_TB),
		},
	}

	op := constructExternal(
		node, param, context.Background(),
		[]string{"warehouse/plain/part-0.parquet"},
		[]int64{128},
		makeWholeFileOffsets(1),
		true,
		pipeline.ArrowExecutionScope_UnknownArrowExecutionScope,
	)

	require.Equal(t, int32(plan.ExternType_EXTERNAL_TB), op.Es.Extern.ExternType)
	require.Nil(t, op.Es.IcebergDataTasks)
	require.Nil(t, op.Es.IcebergDeleteTasks)
	require.Nil(t, op.Es.IcebergColumns)
	require.Nil(t, op.Es.IcebergSnapshot)
	require.Empty(t, op.Es.IcebergObjectIORef)
	require.Empty(t, op.Es.IcebergHiddenReadCols)
	require.False(t, op.Es.NeedRowOrdinal)
	require.Equal(t, []string{"warehouse/plain/part-0.parquet"}, op.Es.FileList)
	require.Equal(t, []int64{128}, op.Es.FileSize)
}

func TestSplitParquetRowGroupShardsBalancesAndReindexesFiles(t *testing.T) {
	fileList := []string{"warehouse/load/part-000.parquet", "warehouse/load/part-001.parquet"}
	fileSize := []int64{190, 30}
	rowGroups := []parquetRowGroupMeta{
		{fileIndex: 0, rowGroupIndex: 0, numRows: 10, bytes: 100},
		{fileIndex: 0, rowGroupIndex: 1, numRows: 9, bytes: 90},
		{fileIndex: 1, rowGroupIndex: 0, numRows: 1, bytes: 10},
		{fileIndex: 1, rowGroupIndex: 1, numRows: 2, bytes: 20},
	}
	nodes := engine.Nodes{{Addr: "cn1:6001", Mcpu: 1}, {Addr: "cn2:6001", Mcpu: 1}}

	shards, err := splitParquetRowGroupShards(fileList, fileSize, rowGroups, nodes)
	require.NoError(t, err)
	require.Len(t, shards, 2)

	loads := make(map[string]int64)
	seen := make(map[string]bool)
	for _, shard := range shards {
		require.NotEmpty(t, shard.fileList)
		require.Len(t, shard.fileList, len(shard.fileSize))
		require.Nil(t, shard.originalToLocal)
		for _, rowGroupShard := range shard.rowGroupShards {
			require.GreaterOrEqual(t, rowGroupShard.FileIndex, int32(0))
			require.Less(t, int(rowGroupShard.FileIndex), len(shard.fileList))
			file := shard.fileList[rowGroupShard.FileIndex]
			for rowGroupIdx := rowGroupShard.RowGroupStart; rowGroupIdx < rowGroupShard.RowGroupEnd; rowGroupIdx++ {
				seen[fmt.Sprintf("%s:%d", file, rowGroupIdx)] = true
			}
			loads[shard.node.Addr] += rowGroupShard.Bytes
		}
	}
	require.Equal(t, map[string]bool{
		"warehouse/load/part-000.parquet:0": true,
		"warehouse/load/part-000.parquet:1": true,
		"warehouse/load/part-001.parquet:0": true,
		"warehouse/load/part-001.parquet:1": true,
	}, seen)
	require.Equal(t, int64(110), loads["cn1:6001"])
	require.Equal(t, int64(110), loads["cn2:6001"])
}

func TestSplitParquetRowGroupShardsKeepsEachFileContiguous(t *testing.T) {
	fileList := []string{"warehouse/load/many-groups.parquet"}
	fileSize := []int64{800}
	rowGroups := make([]parquetRowGroupMeta, 8)
	for i := range rowGroups {
		rowGroups[i] = parquetRowGroupMeta{
			fileIndex:     0,
			rowGroupIndex: int32(i),
			numRows:       10,
			bytes:         100,
		}
	}
	nodes := engine.Nodes{{Addr: "cn1:6001", Mcpu: 1}, {Addr: "cn2:6001", Mcpu: 1}}

	shards, err := splitParquetRowGroupShards(fileList, fileSize, rowGroups, nodes)
	require.NoError(t, err)
	require.Len(t, shards, 2)

	ranges := make([][2]int32, 0, 2)
	for _, shard := range shards {
		require.Equal(t, fileList, shard.fileList)
		require.Len(t, shard.rowGroupShards, 1)
		ranges = append(ranges, [2]int32{
			shard.rowGroupShards[0].RowGroupStart,
			shard.rowGroupShards[0].RowGroupEnd,
		})
	}
	slices.SortFunc(ranges, func(left, right [2]int32) int {
		return cmp.Compare(left[0], right[0])
	})
	require.Equal(t, [][2]int32{{0, 4}, {4, 8}}, ranges)
}

func TestCompileExternScanParquetRowGroupFanout(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.cnList = engine.Nodes{{Addr: "cn1:6001", Mcpu: 2}, {Addr: "cn2:6001", Mcpu: 2}}
	testCompile.addr = "cn1:6001"
	testCompile.execType = plan2.ExecTypeAP_MULTICN
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}

	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.S3,
			Filepath: "warehouse/load/big.parquet",
			Format:   tree.PARQUET,
			Tail:     &tree.TailParameter{},
		},
		ExParam: tree.ExParam{
			ExternType: int32(plan.ExternType_LOAD),
			Parallel:   true,
		},
	}
	n := &plan.Node{
		TableDef: &plan.TableDef{},
		ExternScan: &plan.ExternScan{
			Type:           int32(plan.ExternType_LOAD),
			TbColToDataCol: map[string]int32{},
		},
	}
	fileList := []string{"warehouse/load/big.parquet"}
	fileSize := []int64{220}
	rowGroups := []parquetRowGroupMeta{
		{fileIndex: 0, rowGroupIndex: 0, numRows: 10, bytes: 100},
		{fileIndex: 0, rowGroupIndex: 1, numRows: 9, bytes: 90},
		{fileIndex: 0, rowGroupIndex: 2, numRows: 2, bytes: 20},
		{fileIndex: 0, rowGroupIndex: 3, numRows: 1, bytes: 10},
	}

	ss, err := testCompile.compileExternScanParquetRowGroupFanout(n, param, fileList, fileSize, rowGroups, true)
	require.NoError(t, err)
	require.Len(t, ss, 4)
	require.True(t, param.Parallel)

	seen := make(map[int32]bool)
	var totalRows int64
	for _, scope := range ss {
		require.NoError(t, checkScopeWithExpectedList(scope, []vm.OpType{vm.External}))
		require.Equal(t, 1, scope.NodeInfo.Mcpu)
		require.True(t, scope.IsLoad)
		ext, ok := scope.RootOp.(*external.External)
		require.True(t, ok)
		require.False(t, ext.Es.Extern.Parallel)
		require.Equal(t, []string{"warehouse/load/big.parquet"}, ext.Es.FileList)
		require.Equal(t, []int64{int64(220)}, ext.Es.FileSize)
		require.Equal(t, []*pipeline.FileOffset{{Offset: []int64{0, -1}}}, ext.Es.FileOffsetTotal)
		require.NotEmpty(t, ext.Es.ParquetRowGroupShards)
		for _, shard := range ext.Es.ParquetRowGroupShards {
			require.Equal(t, int32(0), shard.FileIndex)
			for rowGroupIdx := shard.RowGroupStart; rowGroupIdx < shard.RowGroupEnd; rowGroupIdx++ {
				seen[rowGroupIdx] = true
			}
			totalRows += shard.NumRows
		}
	}
	require.Equal(t, map[int32]bool{0: true, 1: true, 2: true, 3: true}, seen)
	require.Equal(t, int64(22), totalRows)
}

func TestReadLoadParquetRowGroupMetadataLocalFile(t *testing.T) {
	testCompile := NewMockCompile(t)
	data := writeCompileInt32ParquetWithRowGroups(t, []int32{0, 1, 2, 3, 4, 5}, 2)
	filePath := filepath.Join(t.TempDir(), "rg.parquet")
	require.NoError(t, os.WriteFile(filePath, data, 0o600))

	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.INFILE,
			Filepath: filePath,
			Format:   tree.PARQUET,
		},
		ExParam: tree.ExParam{
			Ctx: fileservice.WithSQLFileAccess(t.Context(), "sys", "moadmin"),
		},
	}

	metas, stats, err := testCompile.readLoadParquetRowGroupMetadata(
		&plan.Node{}, param, []string{filePath}, []int64{int64(len(data))})
	require.NoError(t, err)
	require.Len(t, metas, 3)
	t.Logf("parquet footer metadata stats: files=%d row_groups=%d rows=%d bytes=%d read_calls=%d read_bytes=%d duration=%s",
		stats.Files, stats.RowGroups, stats.Rows, stats.Bytes, stats.ReadCalls, stats.ReadBytes, stats.Duration)
	require.Equal(t, parquetFooterStats{
		Files:     1,
		RowGroups: 3,
		Rows:      6,
		Bytes:     int64(len(data)),
		ReadCalls: stats.ReadCalls,
		ReadBytes: stats.ReadBytes,
		Duration:  stats.Duration,
	}, stats)
	require.Positive(t, stats.ReadCalls)
	require.Positive(t, stats.ReadBytes)
	require.Positive(t, stats.Duration)
	for i, meta := range metas {
		require.Equal(t, int32(0), meta.fileIndex)
		require.Equal(t, int32(i), meta.rowGroupIndex)
		require.Equal(t, int64(2), meta.numRows)
		require.Positive(t, meta.bytes)
	}
}

type parquetMetadataIndexFixture struct {
	Value int64 `parquet:"value"`
}

type parquetMetadataReadRange struct {
	offset int64
	length int
}

type parquetMetadataTrackingReaderAt struct {
	reader *bytes.Reader
	reads  []parquetMetadataReadRange
}

func (r *parquetMetadataTrackingReaderAt) ReadAt(p []byte, offset int64) (int, error) {
	r.reads = append(r.reads, parquetMetadataReadRange{offset: offset, length: len(p)})
	return r.reader.ReadAt(p, offset)
}

func (r *parquetMetadataTrackingReaderAt) readsOffset(offset int64) bool {
	for _, read := range r.reads {
		if read.offset <= offset && offset < read.offset+int64(read.length) {
			return true
		}
	}
	return false
}

func TestReadLoadParquetRowGroupMetadataSkipsUnusedIndexSections(t *testing.T) {
	var data bytes.Buffer
	writer := parquet.NewGenericWriter[parquetMetadataIndexFixture](
		&data,
		parquet.MaxRowsPerRowGroup(1),
		parquet.DataPageStatistics(true),
		parquet.BloomFilters(parquet.SplitBlockFilter(10, "value")),
	)
	_, err := writer.Write([]parquetMetadataIndexFixture{{Value: 1}, {Value: 2}, {Value: 3}})
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	metadataFile, err := parquet.OpenFile(bytes.NewReader(data.Bytes()), int64(data.Len()))
	require.NoError(t, err)
	chunk := metadataFile.Metadata().RowGroups[0].Columns[0]
	require.Positive(t, chunk.ColumnIndexOffset)
	require.Positive(t, chunk.OffsetIndexOffset)
	require.Positive(t, chunk.MetaData.BloomFilterOffset)

	reader := &parquetMetadataTrackingReaderAt{reader: bytes.NewReader(data.Bytes())}
	file, err := openParquetLoadMetadataFile(reader, int64(data.Len()))
	require.NoError(t, err)
	require.Len(t, file.RowGroups(), 3)
	require.False(t, reader.readsOffset(chunk.ColumnIndexOffset))
	require.False(t, reader.readsOffset(chunk.OffsetIndexOffset))
	require.False(t, reader.readsOffset(chunk.MetaData.BloomFilterOffset))
}

func TestCompileExternScanParquetLoadUsesRowGroupMetadata(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.proc.Base.SessionInfo.Account = "sys"
	testCompile.proc.Base.SessionInfo.Role = "moadmin"
	testCompile.ncpu = 3 // Logical capacity for three independent row-group scopes.
	testCompile.addr = "cn1:6001"
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}
	testCompile.proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		if varName == "sql_mode" {
			return "", nil
		}
		return nil, nil
	})

	data := writeCompileInt32ParquetWithRowGroups(t, []int32{0, 1, 2, 3, 4, 5}, 2)
	filePath := filepath.Join(t.TempDir(), "rg.parquet")
	require.NoError(t, os.WriteFile(filePath, data, 0o600))

	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.INFILE,
			Filepath: filePath,
			Format:   tree.PARQUET,
			FileSize: int64(len(data)),
			Tail:     &tree.TailParameter{},
		},
		ExParam: tree.ExParam{
			ExternType:            int32(plan.ExternType_LOAD),
			Parallel:              true,
			ParallelLoadRequested: true,
		},
	}
	createSQL, err := json.Marshal(param)
	require.NoError(t, err)
	node := &plan.Node{
		Stats: &plan.Stats{Cost: float64(len(data)), Rowsize: 1},
		TableDef: &plan.TableDef{
			Createsql: string(createSQL),
			Cols:      []*plan.ColDef{{Name: "c"}},
		},
		ExternScan: &plan.ExternScan{
			Type:           int32(plan.ExternType_LOAD),
			TbColToDataCol: map[string]int32{},
		},
	}

	ss, err := testCompile.compileExternScan(node)
	require.NoError(t, err)
	require.Len(t, ss, 3)

	seen := make(map[int32]bool)
	for _, scope := range ss {
		require.NoError(t, checkScopeWithExpectedList(scope, []vm.OpType{vm.External}))
		ext := scope.RootOp.(*external.External)
		require.False(t, ext.Es.Extern.Parallel)
		require.Equal(t, []string{filePath}, ext.Es.FileList)
		require.Equal(t, []*pipeline.FileOffset{{Offset: []int64{0, -1}}}, ext.Es.FileOffsetTotal)
		require.NotEmpty(t, ext.Es.ParquetRowGroupShards)
		for _, shard := range ext.Es.ParquetRowGroupShards {
			require.Equal(t, int32(0), shard.FileIndex)
			for rowGroupIdx := shard.RowGroupStart; rowGroupIdx < shard.RowGroupEnd; rowGroupIdx++ {
				seen[rowGroupIdx] = true
			}
		}
	}
	require.Equal(t, map[int32]bool{0: true, 1: true, 2: true}, seen)
}

func TestCompileExternScanParquetLoadUsesRowGroupFanoutWithEmptyFiles(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.proc.Base.SessionInfo.Account = "sys"
	testCompile.proc.Base.SessionInfo.Role = "moadmin"
	testCompile.ncpu = 3 // Leave capacity beyond two files so footer planning is exercised.
	testCompile.addr = "cn1:6001"
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}
	testCompile.proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		if varName == "sql_mode" {
			return "", nil
		}
		return nil, nil
	})

	dir := t.TempDir()
	emptyData := writeCompileInt32ParquetWithRowGroups(t, nil, 2)
	data := writeCompileInt32ParquetWithRowGroups(t, []int32{0, 1, 2, 3}, 2)
	emptyFile := filepath.Join(dir, "part-0.parquet")
	dataFile := filepath.Join(dir, "part-1.parquet")
	require.NoError(t, os.WriteFile(emptyFile, emptyData, 0o600))
	require.NoError(t, os.WriteFile(dataFile, data, 0o600))
	pattern := filepath.Join(dir, "part-*.parquet")

	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.INFILE,
			Filepath: pattern,
			Format:   tree.PARQUET,
			FileSize: int64(len(emptyData) + len(data)),
			Tail:     &tree.TailParameter{},
		},
		ExParam: tree.ExParam{
			ExternType: int32(plan.ExternType_LOAD),
			Parallel:   true,
		},
	}
	createSQL, err := json.Marshal(param)
	require.NoError(t, err)
	node := &plan.Node{
		Stats: &plan.Stats{Cost: float64(len(emptyData) + len(data)), Rowsize: 1},
		TableDef: &plan.TableDef{
			Createsql: string(createSQL),
			Cols:      []*plan.ColDef{{Name: "c"}},
		},
		ExternScan: &plan.ExternScan{
			Type:           int32(plan.ExternType_LOAD),
			TbColToDataCol: map[string]int32{},
		},
	}

	ss, err := testCompile.compileExternScan(node)
	require.NoError(t, err)
	require.Len(t, ss, 2)

	seen := make(map[int32]bool)
	for _, scope := range ss {
		require.NoError(t, checkScopeWithExpectedList(scope, []vm.OpType{vm.External}))
		ext := scope.RootOp.(*external.External)
		require.False(t, ext.Es.Extern.Parallel)
		require.Equal(t, []string{dataFile}, ext.Es.FileList)
		require.NotEmpty(t, ext.Es.ParquetRowGroupShards)
		for _, shard := range ext.Es.ParquetRowGroupShards {
			require.Equal(t, int32(0), shard.FileIndex)
			for rowGroupIdx := shard.RowGroupStart; rowGroupIdx < shard.RowGroupEnd; rowGroupIdx++ {
				seen[rowGroupIdx] = true
			}
		}
	}
	require.Equal(t, map[int32]bool{0: true, 1: true}, seen)
}

func TestCompileExternScanParquetRowGroupFanoutValidatesEmptyFileColumnCount(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.proc.Base.SessionInfo.Account = "sys"
	testCompile.proc.Base.SessionInfo.Role = "moadmin"
	testCompile.ncpu = 3 // Leave capacity beyond two files so footer validation is exercised.
	testCompile.addr = "cn1:6001"
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}
	testCompile.proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		if varName == "sql_mode" {
			return "", nil
		}
		return nil, nil
	})

	dir := t.TempDir()
	emptyData := writeCompileEmptyParquet(t, parquet.Group{
		"c":     parquet.Leaf(parquet.Int32Type),
		"extra": parquet.Leaf(parquet.Int32Type),
	})
	data := writeCompileInt32ParquetWithRowGroups(t, []int32{0, 1, 2, 3}, 2)
	emptyFile := filepath.Join(dir, "part-0.parquet")
	dataFile := filepath.Join(dir, "part-1.parquet")
	require.NoError(t, os.WriteFile(emptyFile, emptyData, 0o600))
	require.NoError(t, os.WriteFile(dataFile, data, 0o600))
	pattern := filepath.Join(dir, "part-*.parquet")

	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.INFILE,
			Filepath: pattern,
			Format:   tree.PARQUET,
			FileSize: int64(len(emptyData) + len(data)),
			Tail:     &tree.TailParameter{},
		},
		ExParam: tree.ExParam{
			ExternType: int32(plan.ExternType_LOAD),
			Parallel:   true,
		},
	}
	createSQL, err := json.Marshal(param)
	require.NoError(t, err)
	node := &plan.Node{
		Stats: &plan.Stats{Cost: float64(len(emptyData) + len(data)), Rowsize: 1},
		TableDef: &plan.TableDef{
			Createsql: string(createSQL),
			Cols:      []*plan.ColDef{{Name: "c"}},
		},
		ExternScan: &plan.ExternScan{
			Type:           int32(plan.ExternType_LOAD),
			TbColToDataCol: map[string]int32{},
		},
	}

	_, err = testCompile.compileExternScan(node)
	require.Error(t, err)
	require.Contains(t, err.Error(), "column count mismatch")
}

func TestCompileExternScanParquetLoadUsesFileFanoutMainPath(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.proc.Base.SessionInfo.Account = "sys"
	testCompile.proc.Base.SessionInfo.Role = "moadmin"
	testCompile.addr = "cn1:6001"
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}
	testCompile.proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		if varName == "sql_mode" {
			return "", nil
		}
		return nil, nil
	})

	dir := t.TempDir()
	data0 := writeCompileInt32ParquetWithRowGroups(t, []int32{0, 1}, 10)
	data1 := writeCompileInt32ParquetWithRowGroups(t, []int32{2, 3}, 10)
	file0 := filepath.Join(dir, "part-0.parquet")
	file1 := filepath.Join(dir, "part-1.parquet")
	require.NoError(t, os.WriteFile(file0, data0, 0o600))
	require.NoError(t, os.WriteFile(file1, data1, 0o600))
	pattern := filepath.Join(dir, "part-*.parquet")

	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.INFILE,
			Filepath: pattern,
			Format:   tree.PARQUET,
			FileSize: int64(len(data0) + len(data1)),
			Tail:     &tree.TailParameter{},
		},
		ExParam: tree.ExParam{
			ExternType: int32(plan.ExternType_LOAD),
			Parallel:   true,
		},
	}
	createSQL, err := json.Marshal(param)
	require.NoError(t, err)
	node := &plan.Node{
		Stats: &plan.Stats{Cost: float64(len(data0) + len(data1)), Rowsize: 1},
		TableDef: &plan.TableDef{
			Createsql: string(createSQL),
		},
		ExternScan: &plan.ExternScan{
			Type:           int32(plan.ExternType_LOAD),
			TbColToDataCol: map[string]int32{},
		},
	}

	ss, err := testCompile.compileExternScan(node)
	require.NoError(t, err)
	require.Len(t, ss, 2)

	seen := make(map[string]bool)
	for _, scope := range ss {
		require.NoError(t, checkScopeWithExpectedList(scope, []vm.OpType{vm.External}))
		ext := scope.RootOp.(*external.External)
		require.False(t, ext.Es.Extern.Parallel)
		require.True(t, ext.Es.ParquetWholeFileFanout)
		require.Empty(t, ext.Es.ParquetRowGroupShards)
		require.Len(t, ext.Es.FileList, 1)
		require.Len(t, ext.Es.FileOffsetTotal, 1)
		require.Equal(t, []int64{0, -1}, ext.Es.FileOffsetTotal[0].Offset)
		seen[ext.Es.FileList[0]] = true
	}
	require.Equal(t, map[string]bool{file0: true, file1: true}, seen)
}

func writeCompileInt32ParquetWithRowGroups(t *testing.T, values []int32, rowsPerGroup int64) []byte {
	t.Helper()
	var buf bytes.Buffer
	schema := parquet.NewSchema("x", parquet.Group{"c": parquet.Leaf(parquet.Int32Type)})
	w := parquet.NewWriter(&buf, schema, parquet.MaxRowsPerRowGroup(rowsPerGroup))
	rows := make([]parquet.Row, len(values))
	for i, value := range values {
		rows[i] = parquet.Row{parquet.Int32Value(value).Level(0, 0, 0)}
	}
	_, err := w.WriteRows(rows)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	require.Len(t, f.RowGroups(), (len(values)+int(rowsPerGroup)-1)/int(rowsPerGroup))
	return buf.Bytes()
}

func writeCompileEmptyParquet(t *testing.T, group parquet.Group) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := parquet.NewWriter(&buf, parquet.NewSchema("x", group))
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func TestCompileBuildSideForBroadcastJoinSkipsEmptyCN(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.cnList = engine.Nodes{{Addr: "cn1:6001", Mcpu: 2}, {Addr: "cn2:6001", Mcpu: 2}}
	testCompile.addr = "cn1:6001"
	testCompile.execType = plan2.ExecTypeAP_MULTICN
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}

	node := &plan.Node{
		Stats: &plan.Stats{
			HashmapStats: &plan.HashMapStats{},
		},
	}
	buildScope := generateScopeWithRootOperator(testCompile.proc, []vm.OpType{vm.TableScan})
	buildScope.NodeInfo = engine.Node{Addr: "cn1:6001", Mcpu: 1}
	rs := []*Scope{
		generateScopeWithRootOperator(testCompile.proc, []vm.OpType{vm.HashJoin}),
		generateScopeWithRootOperator(testCompile.proc, []vm.OpType{vm.HashJoin}),
		generateScopeWithRootOperator(testCompile.proc, []vm.OpType{vm.HashJoin}),
	}
	for _, scope := range rs {
		scope.NodeInfo = engine.Node{Addr: "cn1:6001", Mcpu: 1}
	}

	out := testCompile.compileBuildSideForBroadcastJoin(node, rs, []*Scope{buildScope})

	require.Equal(t, rs, out)
	for _, probe := range rs {
		require.Empty(t, probe.PreScopes, "a probe cannot own the shared source/map")
	}
	out = testCompile.finishProductBuilds(out, true)
	require.Len(t, out, 1)
	job := out[0].PreScopes[len(out[0].PreScopes)-1]
	require.Len(t, job.PreScopes, 1)
	require.Same(t, buildScope, job.PreScopes[0].PreScopes[0])
	require.NoError(t, checkScopeWithExpectedList(job.PreScopes[0], []vm.OpType{vm.Merge, vm.HashBuild, vm.Connector}))
	require.NoError(t, checkScopeWithExpectedList(buildScope, []vm.OpType{vm.TableScan, vm.Dispatch}))
	dispatchOp, ok := buildScope.RootOp.(*dispatch.Dispatch)
	require.True(t, ok)
	require.Len(t, dispatchOp.LocalRegs, 1)
	require.Empty(t, dispatchOp.RemoteRegs)
}

func TestCompileBuildSideForBroadcastJoinGroupsDuplicateCN(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.cnList = engine.Nodes{{Addr: "cn1:6001", Mcpu: 2}, {Addr: "cn2:6001", Mcpu: 2}}
	testCompile.addr = "cn1:6001"
	testCompile.execType = plan2.ExecTypeAP_MULTICN
	testCompile.anal = &AnalyzeModule{qry: &plan.Query{}}

	node := &plan.Node{
		Stats: &plan.Stats{
			HashmapStats: &plan.HashMapStats{},
		},
	}
	buildScope := generateScopeWithRootOperator(testCompile.proc, []vm.OpType{vm.TableScan})
	buildScope.NodeInfo = engine.Node{Addr: "cn1:6001", Mcpu: 1}
	rs := []*Scope{
		generateScopeWithRootOperator(testCompile.proc, []vm.OpType{vm.HashJoin}),
		generateScopeWithRootOperator(testCompile.proc, []vm.OpType{vm.HashJoin}),
	}
	for _, scope := range rs {
		scope.NodeInfo = engine.Node{Addr: "cn1:6001", Mcpu: 1}
	}

	out := testCompile.compileBuildSideForBroadcastJoin(node, rs, []*Scope{buildScope})
	for _, probe := range rs {
		require.Empty(t, probe.PreScopes)
	}
	out = testCompile.finishProductBuilds(out, true)
	require.Len(t, out, 1)
	job := out[0].PreScopes[len(out[0].PreScopes)-1]
	require.Len(t, job.PreScopes, 1)
	require.Same(t, buildScope, job.PreScopes[0].PreScopes[0])
	require.NoError(t, checkScopeWithExpectedList(job.PreScopes[0], []vm.OpType{vm.Merge, vm.HashBuild, vm.Connector}))
	dispatchOp, ok := buildScope.RootOp.(*dispatch.Dispatch)
	require.True(t, ok)
	require.Len(t, dispatchOp.LocalRegs, 1)
	require.Empty(t, dispatchOp.RemoteRegs)
}

func TestBroadcastJoinMapReferencesCountProbeWorkers(t *testing.T) {
	for _, tc := range []struct {
		name   string
		probes engine.Nodes
		want   map[string]int32
	}{
		{
			name:   "single packed scope",
			probes: engine.Nodes{{Addr: "cn1:6001", Mcpu: 4}},
			want:   map[string]int32{"cn1:6001": 4},
		},
		{
			name:   "one packed scope per CN",
			probes: engine.Nodes{{Addr: "cn1:6001", Mcpu: 2}, {Addr: "cn2:6001", Mcpu: 3}},
			want:   map[string]int32{"cn1:6001": 2, "cn2:6001": 3},
		},
		{
			name:   "colocated single worker scopes",
			probes: engine.Nodes{{Addr: "cn1:6001", Mcpu: 1}, {Addr: "cn1:6001", Mcpu: 1}},
			want:   map[string]int32{"cn1:6001": 2},
		},
		{
			name:   "colocated packed scopes",
			probes: engine.Nodes{{Addr: "cn1:6001", Mcpu: 2}, {Addr: "cn1:6001", Mcpu: 3}},
			want:   map[string]int32{"cn1:6001": 5},
		},
		{
			name:   "remote colocated probes with local source",
			probes: engine.Nodes{{Addr: "cn2:6001", Mcpu: 1}, {Addr: "cn2:6001", Mcpu: 1}},
			want:   map[string]int32{"cn2:6001": 2},
		},
		{
			name:   "mixed groups on multiple CNs",
			probes: engine.Nodes{{Addr: "cn1:6001", Mcpu: 2}, {Addr: "cn1:6001", Mcpu: 1}, {Addr: "cn2:6001", Mcpu: 4}},
			want:   map[string]int32{"cn1:6001": 3, "cn2:6001": 4},
		},
	} {
		for _, opType := range []vm.OpType{vm.HashJoin, vm.Product} {
			t.Run(fmt.Sprintf("%s/%d", tc.name, opType), func(t *testing.T) {
				c := NewMockCompile(t)
				c.cnList = engine.Nodes{{Addr: "cn1:6001", Mcpu: 4}, {Addr: "cn2:6001", Mcpu: 4}}
				c.addr = "cn1:6001"
				c.execType = plan2.ExecTypeAP_MULTICN
				c.anal = &AnalyzeModule{qry: &plan.Query{}}
				node := &plan.Node{Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}}
				buildScope := generateScopeWithRootOperator(c.proc, []vm.OpType{vm.TableScan})
				buildScope.NodeInfo = engine.Node{Addr: c.addr, Mcpu: 1}
				probes := make([]*Scope, len(tc.probes))
				for i, probe := range tc.probes {
					probes[i] = generateScopeWithRootOperator(c.proc, []vm.OpType{opType})
					probes[i].NodeInfo = probe
				}

				owners := c.compileBuildSideForBroadcastJoin(node, probes, []*Scope{buildScope})
				sharedOwner := len(probes) > 1 && (opType == vm.Product ||
					hasMultiScopeGroup(c.groupBroadcastProbeScopesByCN(probes, c.queryWorkerStageNodes())))
				if sharedOwner {
					require.Equal(t, probes, owners)
					// Model a downstream rewrite of packed DOP before ownership
					// transfer: refcounts must use the final worker templates.
					if tc.name == "colocated packed scopes" {
						probes[0].NodeInfo.Mcpu = 1
					}
				}
				owners = c.finishProductBuilds(owners, true)
				builds := make(map[string]*hashbuild.HashBuild)
				seen := make(map[*Scope]bool)
				var visit func(*Scope)
				visit = func(scope *Scope) {
					require.False(t, seen[scope], "scope must have exactly one owner")
					seen[scope] = true
					require.NoError(t, vm.HandleAllOp(scope.RootOp, func(_ vm.Operator, op vm.Operator) error {
						if build, ok := op.(*hashbuild.HashBuild); ok {
							require.NotContains(t, builds, scope.NodeInfo.Addr)
							builds[scope.NodeInfo.Addr] = build
						}
						return nil
					}))
					for _, pre := range scope.PreScopes {
						visit(pre)
					}
				}
				for _, owner := range owners {
					visit(owner)
				}
				if sharedOwner {
					require.Len(t, owners, 1)
					owner := owners[0]
					require.True(t, owner.ConcurrentPreScopes)
					for _, probe := range probes {
						require.Empty(t, probe.PreScopes, "a probe must not own shared producers")
					}
					job := owner.PreScopes[len(owner.PreScopes)-1]
					require.True(t, job.ConcurrentPreScopes)
					require.Len(t, job.Proc.Reg.MergeReceivers, len(tc.want))
					if opType == vm.Product {
						require.Contains(t, job.PreScopes, buildScope)
						require.Len(t, job.PreScopes, len(tc.want)+1)
					} else if _, localProbe := tc.want[c.addr]; localProbe {
						require.Len(t, job.PreScopes, len(tc.want))
						var localBuild *Scope
						for _, producer := range job.PreScopes {
							if sameExecutionNode(producer.NodeInfo, buildScope.NodeInfo) {
								require.Nil(t, localBuild, "one build on the source CN")
								localBuild = producer
							}
						}
						require.NotNil(t, localBuild)
						require.Len(t, localBuild.PreScopes, 1)
						require.Same(t, buildScope, localBuild.PreScopes[0],
							"the colocated build owns the serial source directly")
					} else {
						require.Contains(t, job.PreScopes, buildScope, "a coordinator source stays beside the remote builds")
						require.Len(t, job.PreScopes, len(tc.want)+1)
					}
					require.False(t, owner.RootOp.(*merge.Merge).Partial,
						"auxiliary job must not change the result receiver range")
					for _, pre := range job.PreScopes {
						conn, ok := pre.RootOp.(*connector.Connector)
						if ok && conn.GetChildren(0).OpType() == vm.HashBuild {
							require.Contains(t, job.Proc.Reg.MergeReceivers, conn.Reg)
							require.NotContains(t, owner.Proc.Reg.MergeReceivers, conn.Reg)
						}
					}
				}
				require.Len(t, builds, len(tc.want))
				for addr, want := range tc.want {
					require.Contains(t, builds, addr)
					if sharedOwner && tc.name == "colocated packed scopes" && addr == "cn1:6001" {
						want--
					}
					require.Equal(t, want, builds[addr].JoinMapRefCnt, addr)
				}
			})
		}
	}
}

func TestBroadcastSharedJoinPreservesSourcePlacement(t *testing.T) {
	for _, opType := range []vm.OpType{vm.HashJoin, vm.LoopJoin} {
		for _, tc := range []struct {
			name      string
			source    string
			sourceDOP int
			probes    []string
		}{
			{"remote_colocated", "cn2:6001", 1, []string{"cn2:6001", "cn2:6001"}},
			{"mixed_groups", "cn2:6001", 1, []string{"cn1:6001", "cn1:6001", "cn2:6001"}},
			{"source_without_probe", "cn3:6001", 1, []string{"cn2:6001", "cn2:6001"}},
			{"remote_parallel_source", "cn2:6001", 2, []string{"cn2:6001", "cn2:6001"}},
		} {
			t.Run(fmt.Sprintf("%d/%s", opType, tc.name), func(t *testing.T) {
				c := NewMockCompile(t)
				t.Cleanup(c.proc.Free)
				c.addr = "cn1:6001"
				c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 2}, {Addr: "cn2:6001", Mcpu: 2}, {Addr: "cn3:6001", Mcpu: 2}}
				c.execType = plan2.ExecTypeAP_MULTICN
				c.anal = &AnalyzeModule{qry: &plan.Query{}}
				node := &plan.Node{Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}}
				source := newScope(Remote)
				source.Proc = c.proc.NewNoContextChildProc(0)
				if tc.sourceDOP == 1 {
					source.RootOp = value_scan.NewArgument()
				} else {
					source.RootOp = table_scan.NewArgument()
				}
				source.NodeInfo = engine.Node{Addr: tc.source, Mcpu: tc.sourceDOP}
				probes := make([]*Scope, len(tc.probes))
				for i, addr := range tc.probes {
					probes[i] = newScope(Remote)
					probes[i].Proc = c.proc.NewNoContextChildProc(0)
					if opType == vm.HashJoin {
						arg := hashjoin.NewArgument()
						arg.EqConds = [][]*plan.Expr{nil, nil}
						probes[i].RootOp = arg
					} else {
						probes[i].RootOp = loopjoin.NewArgument()
					}
					probes[i].NodeInfo = engine.Node{Addr: addr, Mcpu: 1}
				}
				owners := c.compileBuildSideForBroadcastJoin(node, probes, []*Scope{source})
				owners = c.finishProductBuilds(owners, true)
				t.Cleanup(func() { ReleaseScopes(owners) })
				require.Len(t, owners, 1)
				job := owners[0].PreScopes[len(owners[0].PreScopes)-1]
				wantOwner := tc.probes[0]
				for _, addr := range tc.probes {
					if addr == tc.source {
						wantOwner = tc.source
					}
				}
				var sourceOwner *Scope
				for _, build := range job.PreScopes {
					if walkScopes([]*Scope{build}, func(s *Scope) bool { return s == source }) {
						require.Nil(t, sourceOwner)
						sourceOwner = build
					}
					require.Nil(t, findPipelineExternalLocalReceiver(build), "each producer fragment must contain its local receivers")
				}
				require.NotNil(t, sourceOwner, "source must belong to an independent build")
				require.Equal(t, wantOwner, sourceOwner.NodeInfo.Addr)
				require.Equal(t, tc.source, source.NodeInfo.Addr)
				direct := wantOwner == tc.source && tc.sourceDOP == 1
				senders := 1
				if wantOwner == tc.source {
					senders = tc.sourceDOP
				}
				var sender *Scope
				if direct {
					sender = source
				} else {
					require.Len(t, sourceOwner.PreScopes, 1)
					sender = sourceOwner.PreScopes[0]
					require.Equal(t, Merge, sender.Magic)
					require.Equal(t, wantOwner, sender.NodeInfo.Addr)
					require.Equal(t, []*Scope{source}, sender.PreScopes)
					require.Equal(t, senders, sender.Proc.Reg.MergeReceivers[0].NilBatchCnt)
					require.Same(t, sender.Proc.Reg.MergeReceivers[0], source.RootOp.(*connector.Connector).Reg)
				}
				dispatchOp := sender.RootOp.(*dispatch.Dispatch)
				require.Len(t, dispatchOp.LocalRegs, 1)
				require.Same(t, sourceOwner.Proc.Reg.MergeReceivers[0], dispatchOp.LocalRegs[0])
				for _, probe := range probes {
					require.Empty(t, probe.PreScopes)
				}
				wantFragments := map[string]uint32{"cn2:6001": 3}
				if tc.name == "mixed_groups" {
					wantFragments["cn2:6001"] = 2
				} else if tc.name == "source_without_probe" {
					wantFragments["cn3:6001"] = 1
				}
				require.Equal(t, wantFragments, collectRemoteFragmentCounts(owners, c.addr), "nested same-CN source must not add a remote fragment")
				wireScope, withoutOutput := getScopeForRemoteRunEncoding(sourceOwner)
				require.False(t, withoutOutput)
				require.Equal(t, vm.HashBuild, wireScope.RootOp.OpType())
				decoded := roundTripBroadcastPlacementScope(t, c, sourceOwner)
				require.Len(t, decoded.PreScopes, 1)
				d := decoded.PreScopes[0].RootOp.(*dispatch.Dispatch)
				require.Same(t, decoded.Proc.Reg.MergeReceivers[0], d.LocalRegs[0])
				require.Empty(t, decoded.RemoteReceivRegInfos)
				if !direct {
					relay := decoded.PreScopes[0]
					require.Equal(t, senders, relay.Proc.Reg.MergeReceivers[0].NilBatchCnt)
					require.Len(t, relay.PreScopes, 1)
					require.Equal(t, Remote, relay.PreScopes[0].Magic)
					require.Equal(t, tc.source, relay.PreScopes[0].NodeInfo.Addr)
					require.Same(t, relay.Proc.Reg.MergeReceivers[0], relay.PreScopes[0].RootOp.(*connector.Connector).Reg)
				}
			})
		}
	}
}

func TestBroadcastIndexJoinKeepsIndexBuildOwnership(t *testing.T) {
	c := NewMockCompile(t)
	t.Cleanup(c.proc.Free)
	c.addr = "cn1:6001"
	c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 2}, {Addr: "cn2:6001", Mcpu: 2}}
	c.execType = plan2.ExecTypeAP_MULTICN
	c.anal = &AnalyzeModule{qry: &plan.Query{}}
	probes := make([]*Scope, 2)
	for i := range probes {
		probes[i] = newScope(Remote)
		probes[i].Proc = c.proc.NewNoContextChildProc(0)
		probes[i].NodeInfo = engine.Node{Addr: c.addr, Mcpu: 1}
		probes[i].RootOp = indexjoin.NewArgument()
	}
	source := generateScopeWithRootOperator(c.proc.NewNoContextChildProc(0), []vm.OpType{vm.TableScan})
	source.NodeInfo = engine.Node{Addr: c.addr, Mcpu: 1}
	node := &plan.Node{Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}}
	out := c.compileBuildSideForBroadcastJoin(node, probes, []*Scope{source})
	t.Cleanup(func() { ReleaseScopes(out) })
	require.Empty(t, c.pendingProductBuilds, "IndexBuild is not a shared HashBuild producer")
	require.Equal(t, probes, c.finishProductBuilds(out, true))
	require.Len(t, probes[0].PreScopes, 2)
	require.Empty(t, probes[1].PreScopes)
	require.Same(t, source, probes[0].PreScopes[0])
	require.NoError(t, checkScopeWithExpectedList(probes[0].PreScopes[1], []vm.OpType{vm.Merge, vm.IndexBuild}))
}

func generateScopeWithRootOperator(proc *process.Process, operatorList []vm.OpType) *Scope {
	simpleFakeArgument := func(id vm.OpType) vm.Operator {
		switch id {
		case vm.Projection:
			return projection.NewArgument()
		case vm.Limit:
			return limit.NewArgument()
		case vm.Connector:
			return connector.NewArgument().WithReg(proc.Reg.MergeReceivers[0])
		case vm.Filter:
			return filter.NewArgument()
		case vm.Dispatch:
			return dispatch.NewArgument()
		case vm.Shuffle:
			return shuffle.NewArgument()
		case vm.TableScan:
			return table_scan.NewArgument()
		case vm.HashJoin:
			arg := hashjoin.NewArgument()
			arg.EqConds = [][]*plan.Expr{nil, nil}
			return arg
		case vm.Product:
			return product.NewArgument()
		case vm.Merge:
			return merge.NewArgument()
		default:
			panic("unsupported for ut.")
		}
	}

	ret := &Scope{
		Proc: proc,
	}

	for i := 0; i < len(operatorList); i++ {
		ret.setRootOperator(simpleFakeArgument(operatorList[i]))
	}
	return ret
}

func checkScopeWithExpectedList(s *Scope, requiredOperator []vm.OpType) error {
	resultOperators := getReverseList(s.RootOp)

	if len(resultOperators) != len(requiredOperator) {
		return moerr.NewInternalErrorNoCtx(fmt.Sprintf(
			"required %d operators but get %d", len(requiredOperator), len(resultOperators)))
	}

	for i, expected := range requiredOperator {
		if expected != resultOperators[i] {
			return moerr.NewInternalErrorNoCtx(fmt.Sprintf(
				"the %dth operator need %d but get %d",
				i+1, expected, resultOperators[i]))
		}
	}

	return nil
}

func getReverseList(rootOp vm.Operator) []vm.OpType {
	return getReverseList2(rootOp, nil)
}

func getReverseList2(rootOp vm.Operator, stack []vm.OpType) []vm.OpType {
	if rootOp == nil {
		return stack
	}
	base := rootOp.GetOperatorBase()
	if base == nil {
		panic("unexpected to get an empty base.")
	}

	if len(base.Children) > 0 {
		stack = getReverseList2(base.GetChildren(0), stack)
	}

	stack = append(stack, rootOp.OpType())
	return stack
}

type fakeStreamSender2 struct {
	morpc.Stream
	number int
}

func (s *fakeStreamSender2) Close(_ bool) error {
	s.number++
	return nil
}

func TestNotifyMessageClean(t *testing.T) {
	proc := testutil.NewProcess(t)

	ff := &fakeStreamSender2{
		number: 0,
	}
	sender := &messageSenderOnClient{
		streamSender: ff,
		safeToClose:  true,
	}
	// Repeated cleanup attempts must retire a sender exactly once.
	n1 := notifyMessageResult{
		sender: sender,
		err:    moerr.NewInternalErrorNoCtx("there is an error."),
	}
	n2 := notifyMessageResult{
		sender: sender,
		err:    nil,
	}

	n1.clean(proc, context.Background())
	require.Equal(t, 1, ff.number)

	n2.clean(proc, context.Background())
	require.Equal(t, 1, ff.number)
}

func TestScopeHoldAnyCannotRemoteOperator(t *testing.T) {
	s0 := &Scope{
		RootOp: &dispatch.Dispatch{RecCTE: false},
	}
	s1 := &Scope{
		RootOp: &dispatch.Dispatch{RecCTE: true},
	}
	s2 := &Scope{
		RootOp: &dispatch.Dispatch{RecCTE: false},
	}
	s0.PreScopes = []*Scope{s1, s2}

	require.NotNil(t, s1.holdAnyCannotRemoteOperator())
	require.NotNil(t, s0.holdAnyCannotRemoteOperator())
	require.Nil(t, s2.holdAnyCannotRemoteOperator())
}

func TestRemoteRunMalformedAddressTerminatesReceiver(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc.Ctx = ctx
	proc.BuildPipelineContext(ctx)
	reg := process.NewPipelineEdge(1, 0)
	dispatchOp := dispatch.NewArgument()
	dispatchOp.LocalRegs = []*process.WaitRegister{reg}
	s := &Scope{
		Magic:    Remote,
		NodeInfo: engine.Node{Addr: "malformed-remote-address"},
		Proc:     proc,
		RootOp:   dispatchOp,
	}
	c := &Compile{proc: proc, addr: "local:6001"}

	err := s.RemoteRun(c)
	require.ErrorContains(t, err, "malformed remote CN address")

	select {
	case signal := <-reg.Ch2:
		_, signalErr := signal.Action()
		require.ErrorIs(t, signalErr, err)
	case <-time.After(time.Second):
		t.Fatal("malformed remote start failure did not terminate its receiver")
	}
}

func TestRemoteRunNonStandalonePipelineFailsInsteadOfExecutingOnWrongCN(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc.Ctx = ctx
	proc.BuildPipelineContext(ctx)
	proc.Base.TxnOperator = fakeTxnOperator{}
	reg := process.NewPipelineEdge(1, 0)
	rootProc := proc.NewContextChildProc(1)
	preProc := proc.NewContextChildProc(0)
	preDispatch := dispatch.NewArgument()
	preDispatch.LocalRegs = []*process.WaitRegister{reg}
	pre := &Scope{Magic: Remote, NodeInfo: engine.Node{Addr: "remote:6001"}, Proc: preProc, RootOp: preDispatch}
	s := &Scope{
		Magic:     Remote,
		NodeInfo:  engine.Node{Addr: "remote:6001"},
		Proc:      rootProc,
		RootOp:    dispatch.NewArgument(),
		PreScopes: []*Scope{pre},
	}
	c := &Compile{proc: proc, addr: "local:6001"}

	err := s.RemoteRun(c)
	require.ErrorContains(t, err, "not standalone executable")
	select {
	case <-proc.Ctx.Done():
		require.ErrorIs(t, context.Cause(proc.Ctx), err)
	case <-time.After(time.Second):
		t.Fatal("non-standalone remote start failure did not cancel sibling pipelines")
	}
}

func TestMergeRunReturnsWhenRemotePreScopeAddressIsMalformed(t *testing.T) {
	c := NewMockCompile(t)
	c.execType = plan2.ExecTypeAP_MULTICN
	c.hasMergeOp = true

	parent := &Scope{
		Magic:  Merge,
		Proc:   c.proc.NewContextChildProc(1),
		RootOp: merge.NewArgument(),
	}
	child := &Scope{
		Magic:    Remote,
		NodeInfo: engine.Node{Addr: "malformed-remote-address"},
		Proc:     c.proc.NewContextChildProc(0),
		RootOp:   connector.NewArgument().WithReg(parent.Proc.Reg.MergeReceivers[0]),
	}
	parent.PreScopes = []*Scope{child}

	done := make(chan error, 1)
	go func() {
		done <- parent.MergeRun(c)
	}()

	select {
	case err := <-done:
		require.ErrorContains(t, err, "malformed remote CN address")
		require.ErrorIs(t, context.Cause(parent.Proc.Ctx), err)
	case <-time.After(2 * time.Second):
		parent.Proc.Cancel(moerr.NewInternalErrorNoCtx("test timeout"))
		t.Fatal("merge run hung after malformed remote pre-scope failed")
	}
}

func TestCollectMergeRunResultsPrefersProducerError(t *testing.T) {
	stoppedCtx, stop := context.WithCancelCause(context.Background())
	stop(process.ErrPipelineStopped)
	cleanupErr := process.ErrPipelineEndSignalDeliveryFailed
	producerErr := moerr.NewDuplicateEntryNoCtx("1000000", "")
	notifyErr := moerr.NewInternalErrorNoCtx("remote producer failed")
	internalCancelCtx, cancelInternal := context.WithCancelCause(context.Background())
	cancelInternal(producerErr)
	externalCancelCtx, cancelExternal := context.WithCancel(context.Background())
	cancelExternal()

	tests := []struct {
		name     string
		current  scopeRunResult
		preScope []scopeRunResult
		notify   []error
		want     error
	}{
		{
			name:     "producer error replaces cleanup fallback",
			current:  scopeRunResult{err: cleanupErr},
			preScope: []scopeRunResult{newScopeRunResultForContext(context.Canceled, stoppedCtx, context.Background()), {err: producerErr}},
			want:     producerErr,
		},
		{
			name:    "remote notifier error replaces cleanup fallback",
			current: scopeRunResult{err: cleanupErr},
			notify:  []error{notifyErr},
			want:    notifyErr,
		},
		{
			name:     "cleanup fallback does not replace producer error",
			current:  scopeRunResult{err: producerErr},
			preScope: []scopeRunResult{{err: cleanupErr}},
			want:     producerErr,
		},
		{
			name:     "internally canceled merge resolves to producer error",
			current:  newScopeRunResultForContext(context.Canceled, internalCancelCtx, nil),
			preScope: []scopeRunResult{{err: producerErr}},
			want:     producerErr,
		},
		{
			name:     "internally interrupted merge resolves to producer error",
			current:  newScopeRunResultForContext(moerr.ConvertGoError(context.Background(), context.Canceled), internalCancelCtx, nil),
			preScope: []scopeRunResult{{err: producerErr}},
			want:     producerErr,
		},
		{
			name:     "externally canceled merge remains canceled",
			current:  newScopeRunResultForContext(context.Canceled, externalCancelCtx, nil),
			preScope: []scopeRunResult{{err: producerErr}},
			want:     context.Canceled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			preScopeResults := make(chan scopeRunResult, len(tt.preScope))
			for _, result := range tt.preScope {
				preScopeResults <- result
			}
			notifyResults := make(chan notifyMessageResult, len(tt.notify))
			for _, err := range tt.notify {
				notifyResults <- notifyMessageResult{err: err}
			}

			got := (&Compile{}).collectMergeRunResults(
				testutil.NewProcess(t),
				tt.current,
				preScopeResults,
				notifyResults, context.Background())

			require.Same(t, tt.want, process.UnwrapPipelineFailure(got))
			require.Empty(t, preScopeResults)
			require.Empty(t, notifyResults)
		})
	}
}

func TestScopeGetRelDataError(t *testing.T) {
	// Create a new scope
	s := newScope(Normal)
	s.Proc = testutil.NewProcess(t)
	s.NodeInfo = engine.Node{
		Mcpu: 1,
	}
	s.DataSource = &Source{
		node: &plan.Node{
			Stats: &plan.Stats{},
			ObjRef: &plan.ObjectRef{
				SchemaName: "test_db",
			},
			TableDef: &plan.TableDef{
				Name: "test_table",
			},
		},
	}

	// Create a mock compile with engine
	catalog.SetupDefines("")
	c := NewMockCompile(t)
	c.proc = s.Proc
	c.e = newStubEngine()

	// Test case: error when expanding ranges
	err := s.getRelData(c, nil)
	require.Error(t, err)
}

// mockRelation is a mock Relation that captures the FilterHint passed to BuildReaders
type mockRelationForMembershipFilter struct {
	engine.Relation
	capturedHint engine.FilterHint
}

func (m *mockRelationForMembershipFilter) BuildReaders(
	ctx context.Context,
	proc any,
	expr *plan.Expr,
	relData engine.RelData,
	num int,
	txnOffset int,
	orderBy bool,
	policy engine.TombstoneApplyPolicy,
	filterHint engine.FilterHint,
) ([]engine.Reader, error) {
	m.capturedHint = filterHint
	return []engine.Reader{}, nil
}

type mockReaderForParallelOrderBy struct {
	orderByCalls int
	orderBy      []*plan.OrderBySpec
	closeCalls   int
	onRead       func()
	readErr      error
	readPolicies []fileservice.Policy
	readGroups   []uint64
}

func (m *mockReaderForParallelOrderBy) Close() error {
	m.closeCalls++
	return nil
}

func (m *mockReaderForParallelOrderBy) Read(ctx context.Context, _ []string, _ *plan.Expr, _ *mpool.MPool, _ *batch.Batch) (bool, error) {
	m.readPolicies = append(m.readPolicies, fileservice.GetFileServicePolicy(ctx))
	m.readGroups = append(m.readGroups, fileservice.GetPreloadGroup(ctx))
	if m.onRead != nil {
		m.onRead()
	}
	return true, m.readErr
}

func (m *mockReaderForParallelOrderBy) SetOrderBy(orderBy []*plan.OrderBySpec) {
	m.orderByCalls++
	m.orderBy = orderBy
}

func (m *mockReaderForParallelOrderBy) GetOrderBy() []*plan.OrderBySpec {
	return m.orderBy
}

func (m *mockReaderForParallelOrderBy) SetIndexParam(*plan.IndexReaderParam) {}

func (m *mockReaderForParallelOrderBy) SetFilterZM(objectio.ZoneMap) {}

type mockRelationForParallelOrderBy struct {
	engine.Relation
	readers []engine.Reader
}

func (m *mockRelationForParallelOrderBy) BuildReaders(
	context.Context,
	any,
	*plan.Expr,
	engine.RelData,
	int,
	int,
	bool,
	engine.TombstoneApplyPolicy,
	engine.FilterHint,
) ([]engine.Reader, error) {
	return m.readers, nil
}

func TestBuildScanParallelRunSetsOrderByOnParallelReaders(t *testing.T) {
	c := NewMockCompile(t)
	scope := generateScopeWithRootOperator(c.proc, []vm.OpType{vm.Projection})

	orderBy := []*plan.OrderBySpec{{Flag: plan.OrderBySpec_DESC}}
	reader1 := &mockReaderForParallelOrderBy{}
	reader2 := &mockReaderForParallelOrderBy{}

	scope.DataSource = &Source{
		Rel:                &mockRelationForParallelOrderBy{readers: []engine.Reader{reader1, reader2}},
		FilterExpr:         nil,
		OrderBy:            orderBy,
		RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{},
	}
	scope.NodeInfo = engine.Node{Mcpu: 2}

	configureReaderPathTest(t, c, scope)
	mergeScope, err := buildScanParallelRun(scope, c)
	require.NoError(t, err)
	require.NotNil(t, mergeScope)
	require.Len(t, mergeScope.PreScopes, 2)

	for _, reader := range []*mockReaderForParallelOrderBy{reader1, reader2} {
		require.Equal(t, 1, reader.orderByCalls)
		require.Equal(t, orderBy, reader.orderBy)
	}
}

func TestRuntimeFilterResultKeepsItsOriginatingSpec(t *testing.T) {
	probeType := plan.Type{Id: int32(types.T_int64), NotNullable: true}

	tests := []struct {
		name            string
		passingNotOnPK  bool
		acceptedNotOnPK bool
	}{
		{
			name:            "PASS on PK before non-PK IN",
			passingNotOnPK:  false,
			acceptedNotOnPK: true,
		},
		{
			name:            "PASS on non-PK before PK IN",
			passingNotOnPK:  true,
			acceptedNotOnPK: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			board := message.NewMessageBoard()
			defer board.Reset()
			proc.SetMessageBoard(board)

			passingSpec := plan2.MakeRuntimeFilter(
				101, false, 1, plan2.GetColExpr(probeType, 1, 0), test.passingNotOnPK)
			acceptedSpec := plan2.MakeRuntimeFilter(
				102, false, 1, plan2.GetColExpr(probeType, 1, 0), test.acceptedNotOnPK)
			tableScan := table_scan.NewArgument()
			defer tableScan.Release()
			scope := &Scope{
				Proc:   proc,
				RootOp: tableScan,
				DataSource: &Source{
					RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{passingSpec, acceptedSpec},
				},
			}
			compile := &Compile{proc: proc}

			message.SendMessage(message.RuntimeFilterMessage{
				Tag: passingSpec.Tag,
				Typ: message.RuntimeFilter_PASS,
			}, board)
			message.SendMessage(message.RuntimeFilterMessage{
				Tag:  acceptedSpec.Tag,
				Typ:  message.RuntimeFilter_IN,
				Card: 1,
			}, board)

			runtimeFilters, emptyScan, err := scope.waitForRuntimeFilters(compile)
			require.NoError(t, err)
			require.False(t, emptyScan)
			require.Len(t, runtimeFilters, 1)
			require.Same(t, acceptedSpec, runtimeFilters[0].spec)

			blockFilters, err := scope.handleRuntimeFilters(compile, runtimeFilters)
			require.NoError(t, err)
			require.Len(t, blockFilters, 1)
			require.Same(t, runtimeFilters[0].expr, blockFilters[0])
			if test.acceptedNotOnPK {
				require.Equal(t, runtimeFilters[0].expr, tableScan.RuntimeFilterExprs[0])
				require.Nil(t, scope.DataSource.FilterExpr)
			} else {
				require.Empty(t, tableScan.RuntimeFilterExprs)
				require.NotNil(t, scope.DataSource.FilterExpr)
			}
		})
	}
}

func TestWaitForRuntimeFiltersPreservesUniqueJoinKeyPayloadForVectorScan(t *testing.T) {
	proc := testutil.NewProcess(t)
	board := message.NewMessageBoard()
	defer board.Reset()
	proc.SetMessageBoard(board)
	spec := &plan.RuntimeFilterSpec{Tag: 109, UseMembershipFilter: true, MustApply: true,
		Expr: plan2.GetColExpr(plan.Type{Id: int32(types.T_int64)}, 1, 0)}
	scope := &Scope{
		Proc: proc,
		DataSource: &Source{
			RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{spec},
		},
	}
	keys := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	defer keys.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(keys, int64(7), false, proc.Mp()))
	payload, err := keys.MarshalBinary()
	require.NoError(t, err)
	filter, _ := testutil.RuntimeMembership(t, payload)
	message.SendMessage(message.RuntimeFilterMessage{
		Tag:     spec.Tag,
		Typ:     message.RuntimeFilter_MEMBERSHIP,
		Filter:  filter,
		KeyType: types.T_int64,
		Card:    1,
	}, board)

	filters, empty, err := scope.waitForRuntimeFilters(&Compile{proc: proc})
	defer releaseRuntimeKeyFilters(filters)
	require.NoError(t, err)
	require.False(t, empty)
	require.Len(t, filters, 1)
	require.Same(t, spec, filters[0].spec)
	require.Nil(t, filters[0].expr)
	require.Equal(t, filter, filters[0].filter)
	require.Equal(t, uint64(1), filters[0].card)
}

func TestIVFFlatPreservesMembershipBuildFailure(t *testing.T) {
	proc := testutil.NewProcess(t)
	board := message.NewMessageBoard()
	defer board.Reset()
	proc.SetMessageBoard(board)
	ctrl := gomock.NewController(t)
	op := mock_frontend.NewMockTxnOperator(ctrl)
	op.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	proc.Base.TxnOperator = op
	proc.Base.SessionInfo.StorageEngine = mock_frontend.NewMockEngine(ctrl)
	spec := &plan.RuntimeFilterSpec{Tag: 110, UseMembershipFilter: true}
	build := hashbuild.NewArgument()
	defer build.Release()
	build.JoinMapTag = 111
	build.RuntimeFilterSpec = spec
	cause := moerr.NewResourceExhaustedf(proc.Ctx, "hash build memory budget exceeded")
	build.Reset(proc, true, cause)
	defer build.Free(proc, true, cause)
	scan := &plan.IndexSearchScan{
		Index:       &plan.IndexDef{IndexAlgo: "ivfflat"},
		SourceTable: &plan.ObjectRef{},
		QueryPayload: plan.NewLiteralExpr(
			plan.Type{Id: int32(types.T_array_float32), Width: 2},
			&plan.Literal{Value: &plan.Literal_VecVal{VecVal: string(types.ArrayToBytes([]float32{1, 2}))}},
		),
		CandidateLimit: plan2.MakePlan2Uint64ConstExprWithType(1),
	}
	scope := &Scope{Proc: proc, DataSource: &Source{
		RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{spec},
		node:               &plan.Node{NodeType: plan.Node_INDEX_SEARCH_SCAN, IndexSearchScan: scan},
	}}
	readers, _, err := scope.buildReaders(&Compile{proc: proc})
	require.Empty(t, readers)
	require.EqualError(t, err, cause.Error())
	require.True(t, moerr.IsMoErrCode(err, cause.ErrorCode()))
}

func TestWaitForRuntimeFiltersRejectsPassForRequiredFilter(t *testing.T) {
	proc := testutil.NewProcess(t)
	board := message.NewMessageBoard()
	defer board.Reset()
	proc.SetMessageBoard(board)
	spec := &plan.RuntimeFilterSpec{Tag: 110, UseMembershipFilter: true, MustApply: true}
	scope := &Scope{
		Proc: proc,
		DataSource: &Source{
			RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{spec},
		},
	}
	message.SendMessage(message.RuntimeFilterMessage{
		Tag: spec.Tag,
		Typ: message.RuntimeFilter_PASS,
	}, board)

	filters, empty, err := scope.waitForRuntimeFilters(&Compile{proc: proc})
	require.ErrorContains(t, err, "required runtime filter 110 is unavailable")
	require.Nil(t, filters)
	require.False(t, empty)
}

func TestRequiredVectorDomainRejectsMalformedPayload(t *testing.T) {
	proc := testutil.NewProcess(t)
	v := testutil.MakeInt64Vector([]int64{9}, nil, proc.Mp())
	defer v.Free(proc.Mp())
	data, err := v.MarshalBinary()
	require.NoError(t, err)
	exact, _ := testutil.RuntimeMembership(t, data)
	bloom, err := docfilter.NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, 1, 0, nil)
	require.NoError(t, err)
	defer bloom.Free()
	for _, tc := range []struct {
		name   string
		oid    types.T
		filter docfilter.MembershipFilter
		card   int32
	}{
		{"valid", types.T_int64, exact, 1},
		{"wrong_type", types.T_int32, exact, 1},
		{"not_exact", types.T_int64, bloom, 1},
		{"missing_filter", types.T_int64, nil, 1},
		{"zero_card", types.T_int64, exact, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			board := message.NewMessageBoard()
			defer board.Reset()
			proc.SetMessageBoard(board)
			spec := &plan.RuntimeFilterSpec{Tag: 112, MustApply: true, UseMembershipFilter: true,
				Expr: plan2.GetColExpr(plan.Type{Id: int32(types.T_int64)}, 1, 0)}
			s := &Scope{Proc: proc, DataSource: &Source{RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{spec}}}
			message.SendMessage(message.RuntimeFilterMessage{Tag: spec.Tag, Typ: message.RuntimeFilter_MEMBERSHIP, Filter: tc.filter, KeyType: tc.oid, Card: tc.card}, board)
			filters, empty, err := s.waitForRuntimeFilters(&Compile{proc: proc})
			defer releaseRuntimeKeyFilters(filters)
			require.False(t, empty)
			if tc.name == "valid" {
				require.NoError(t, err)
				require.Len(t, filters, 1)
			} else {
				require.Error(t, err)
				require.Nil(t, filters)
			}
		})
	}
	testutil.AssertInvalidRuntimeKeys(t, data[:3])
}

func TestOptionalMembershipAcceptsBloomAndReleasesShare(t *testing.T) {
	proc := testutil.NewProcess(t)
	v := testutil.MakeInt64Vector([]int64{9}, nil, proc.Mp())
	defer v.Free(proc.Mp())
	bloom, err := docfilter.NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, 1, 0, nil)
	require.NoError(t, err)
	board := message.NewMessageBoard()
	proc.SetMessageBoard(board)
	spec := &plan.RuntimeFilterSpec{Tag: 113, UseMembershipFilter: true,
		Expr: plan2.GetColExpr(plan.Type{Id: int32(types.T_int64)}, 1, 0)}
	msg := message.RuntimeFilterMessage{Tag: spec.Tag, Typ: message.RuntimeFilter_MEMBERSHIP, Filter: bloom, KeyType: types.T_int64, Card: 1}
	msg.SetMemoryRelease(bloom.Free)
	message.SendMessage(msg, board)
	s := &Scope{Proc: proc, DataSource: &Source{RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{spec}}}
	filters, empty, err := s.waitForRuntimeFilters(&Compile{proc: proc})
	require.NoError(t, err)
	require.False(t, empty)
	require.Len(t, filters, 1)
	board.Reset()
	require.True(t, filters[0].filter.Valid(), "the receipt holds its own share")
	require.True(t, filters[0].filter.Test(types.EncodeFixed(int64(9))))
	releaseRuntimeKeyFilters(filters)
	require.False(t, filters[0].filter.Valid())
}

func TestRequiredVectorDomainRejectsCharBloomMembership(t *testing.T) {
	proc := testutil.NewProcess(t)
	keys := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer keys.Free(proc.Mp())
	require.NoError(t, vector.AppendBytes(keys, []byte("c1      "), false, proc.Mp()))
	data, err := keys.MarshalBinary()
	require.NoError(t, err)
	filter, _ := testutil.RuntimeMembership(t, data)
	spec := &plan.RuntimeFilterSpec{
		MustApply: true,
		Expr:      plan2.GetColExpr(plan.Type{Id: int32(types.T_char), Width: 8}, 1, 0),
	}
	err = vectorscan.ValidateRequiredMembership(spec, message.RuntimeFilterMessage{
		Typ:     message.RuntimeFilter_MEMBERSHIP,
		Card:    1,
		Filter:  filter,
		KeyType: types.T_varchar,
	})
	require.ErrorContains(t, err, "not an exact set")
}

func TestWaitForRuntimeFiltersRejectsCanceledRequiredFilter(t *testing.T) {
	proc := testutil.NewProcess(t)
	board := message.NewMessageBoard()
	defer board.Reset()
	proc.SetMessageBoard(board)
	const tag int32 = 111
	scope := &Scope{
		Proc: proc,
		DataSource: &Source{RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{{
			Tag: tag, UseMembershipFilter: true, MustApply: true,
		}}},
	}
	ctx, cancel := context.WithCancel(proc.Ctx)
	cancel()
	proc.Ctx = ctx

	filters, empty, err := scope.waitForRuntimeFilters(&Compile{proc: proc})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, filters)
	require.False(t, empty)
}

func TestVectorScanMembershipFilterExtractsTypedPayload(t *testing.T) {
	proc := testutil.NewProcess(t)
	v := testutil.MakeInt64Vector([]int64{2, 4, 6, 8}, nil, proc.Mp())
	defer v.Free(proc.Mp())
	data, err := v.MarshalBinary()
	require.NoError(t, err)
	filter, count := testutil.RuntimeMembership(t, data)
	spec := &plan.RuntimeFilterSpec{UseMembershipFilter: true, MustApply: true}
	membership, card, hasMembership, required := vectorScanMembershipFilter([]receivedRuntimeFilter{{spec: spec, filter: filter, card: count}})
	require.True(t, hasMembership)
	require.True(t, required)
	require.Equal(t, filter, membership)
	require.Equal(t, uint64(4), card)
}

// noSearchTestAlgo is a registered index algorithm without a scan reader.
const noSearchTestAlgo = "no_search_test"

// noSearchPlugin has the hooks of the fulltext plugin but no Search.
type noSearchPlugin struct{ indexplugin.AlgoPlugin }

func (noSearchPlugin) Algo() string { return noSearchTestAlgo }

// Registered from init(): indexplugin.Register panics on a duplicate algo and the
// registry has no Unregister, so registering in a test body fails a -count=2 rerun.
func init() {
	fulltextPlugin, ok := indexplugin.Get(catalog.MOIndexFullTextAlgo.ToString())
	if !ok {
		panic("fulltext index plugin is not registered")
	}
	indexplugin.Register(noSearchPlugin{fulltextPlugin})
}

func TestBuildVectorIndexReadersRejectsIncompleteRuntimeState(t *testing.T) {
	proc := testutil.NewProcess(t)
	newScopeFor := func(spec *plan.IndexSearchScan) *Scope {
		return &Scope{
			Proc: proc,
			DataSource: &Source{node: &plan.Node{
				NodeType:        plan.Node_INDEX_SEARCH_SCAN,
				IndexSearchScan: spec,
			}},
		}
	}

	_, err := newScopeFor(nil).buildVectorIndexReaders(nil, false)
	require.ErrorContains(t, err, "missing index metadata")
	_, err = newScopeFor(&plan.IndexSearchScan{}).buildVectorIndexReaders(nil, false)
	require.ErrorContains(t, err, "missing index metadata")

	nullQuery := &plan.IndexSearchScan{
		Index:        &plan.IndexDef{IndexAlgo: "ivfflat"},
		QueryPayload: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}},
	}
	readers, err := newScopeFor(nullQuery).buildVectorIndexReaders(nil, false)
	require.NoError(t, err)
	require.Len(t, readers, 1)

	query := plan.NewLiteralExpr(
		plan.Type{Id: int32(types.T_array_float32), Width: 2},
		&plan.Literal{Value: &plan.Literal_VecVal{VecVal: string(types.ArrayToBytes([]float32{1, 2}))}},
	)
	nullLimit := &plan.IndexSearchScan{
		Index:          &plan.IndexDef{IndexAlgo: "ivfflat"},
		QueryPayload:   query,
		CandidateLimit: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}},
	}
	_, err = newScopeFor(nullLimit).buildVectorIndexReaders(nil, false)
	require.ErrorContains(t, err, "result limit did not fold")

	wrongLimitType := &plan.IndexSearchScan{
		Index:          &plan.IndexDef{IndexAlgo: "ivfflat"},
		QueryPayload:   query,
		CandidateLimit: plan2.MakePlan2Int64ConstExprWithType(1),
	}
	_, err = newScopeFor(wrongLimitType).buildVectorIndexReaders(nil, false)
	require.ErrorContains(t, err, "result limit is not uint64")

	noReaderPlugin := &plan.IndexSearchScan{
		Index:          &plan.IndexDef{IndexAlgo: noSearchTestAlgo},
		QueryPayload:   query,
		CandidateLimit: plan2.MakePlan2Uint64ConstExprWithType(1),
	}
	_, err = newScopeFor(noReaderPlugin).buildVectorIndexReaders(nil, false)
	require.ErrorContains(t, err, "has no scan reader")

	ivfflatPlugin := &plan.IndexSearchScan{
		Index:          &plan.IndexDef{IndexAlgo: "ivfflat"},
		QueryPayload:   query,
		CandidateLimit: plan2.MakePlan2Uint64ConstExprWithType(1),
	}
	_, err = newScopeFor(ivfflatPlugin).buildVectorIndexReaders(nil, false)
	require.ErrorContains(t, err, "requires a process, transaction, and storage engine")

	unknownPlugin := &plan.IndexSearchScan{
		Index:          &plan.IndexDef{IndexAlgo: "missing"},
		QueryPayload:   query,
		CandidateLimit: plan2.MakePlan2Uint64ConstExprWithType(1),
	}
	_, err = newScopeFor(unknownPlugin).buildVectorIndexReaders(nil, false)
	require.ErrorContains(t, err, "is not registered")

	membership, _, hasMembership, required := vectorScanMembershipFilter(nil)
	require.Nil(t, membership)
	require.False(t, hasMembership)
	require.False(t, required)
	membership, _, hasMembership, required = vectorScanMembershipFilter([]receivedRuntimeFilter{{
		spec: &plan.RuntimeFilterSpec{UseMembershipFilter: true, MustApply: true},
		expr: &plan.Expr{},
	}})
	require.Nil(t, membership)
	require.True(t, hasMembership)
	require.True(t, required)
	membership, _, hasMembership, required = vectorScanMembershipFilter([]receivedRuntimeFilter{{
		expr: &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{}}},
	}})
	require.Nil(t, membership)
	require.False(t, hasMembership)
	require.False(t, required)
	membership, _, hasMembership, required = vectorScanMembershipFilter([]receivedRuntimeFilter{{
		expr: &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{
			{}, {Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{Data: []byte{9, 8, 7}}}},
		}}}},
	}})
	require.Nil(t, membership, "ordinary IN payloads are not membership key payloads")
	require.False(t, hasMembership)
	require.False(t, required)
}

func TestShuffleJoinStageNodesDistributesReceiversAndKeepsSinkScanWorker(t *testing.T) {
	c := NewMockCompile(t)
	c.addr = "cn-local:6001"
	c.cnList = engine.Nodes{
		{Id: "cn-local", Addr: "cn-local:6001", Mcpu: 8},
		{Id: "cn-remote", Addr: "cn-remote:6001", Mcpu: 8},
	}

	sinkMerge := merge.NewArgument().WithSinkScan(true)
	root := projection.NewArgument()
	root.AppendChild(sinkMerge)
	sinkScope := &Scope{
		RootOp:   root,
		NodeInfo: engine.Node{Id: "cn-local", Addr: "cn-local:6001", Mcpu: 1},
	}

	stageNodes, local := c.shuffleJoinStageNodes([]*Scope{sinkScope}, nil)
	require.True(t, local)
	require.Len(t, stageNodes, 2)
	require.Equal(t, "cn-local:6001", stageNodes[0].Addr)
	require.Equal(t, "cn-remote:6001", stageNodes[1].Addr)

	normalScope := &Scope{RootOp: merge.NewArgument()}
	stageNodes, local = c.shuffleJoinStageNodes([]*Scope{normalScope}, nil)
	require.False(t, local)
	require.Len(t, stageNodes, 2)

	c.cnList = engine.Nodes{
		{Id: "cn-remote", Addr: "cn-remote:6001", Mcpu: 8},
	}
	stageNodes, local = c.shuffleJoinStageNodes([]*Scope{sinkScope}, nil)
	require.True(t, local)
	require.Len(t, stageNodes, 2)
	require.Equal(t, "cn-remote:6001", stageNodes[0].Addr)
	require.Equal(t, "cn-local:6001", stageNodes[1].Addr)

	c.cnList = nil
	stageNodes, local = c.shuffleJoinStageNodes([]*Scope{sinkScope}, nil)
	require.True(t, local)
	require.Len(t, stageNodes, 1)
	require.Equal(t, "cn-local:6001", stageNodes[0].Addr)
}

func TestAttachShuffleDispatchSourceFallsBackToFirstReceiver(t *testing.T) {
	receivers := []*Scope{
		{NodeInfo: engine.Node{Id: "cn-local", Addr: "cn-local:6001", Mcpu: 1}},
		{NodeInfo: engine.Node{Id: "cn-local", Addr: "cn-local:6001", Mcpu: 1}},
	}
	remoteSource := &Scope{NodeInfo: engine.Node{Id: "cn-remote", Addr: "cn-remote:6001", Mcpu: 8}}

	attachShuffleDispatchSource(receivers, remoteSource, true)
	require.Equal(t, []*Scope{remoteSource}, receivers[0].PreScopes)
	require.Empty(t, receivers[1].PreScopes)

	localSource := &Scope{NodeInfo: engine.Node{Id: "cn-local", Addr: "cn-local:6001", Mcpu: 8}}
	attachShuffleDispatchSource(receivers[1:], localSource, false)
	require.Equal(t, []*Scope{localSource}, receivers[1].PreScopes)

	unmatched := []*Scope{{NodeInfo: engine.Node{Id: "cn-local", Addr: "cn-local:6001", Mcpu: 1}}}
	attachShuffleDispatchSource(unmatched, remoteSource, false)
	require.Empty(t, unmatched[0].PreScopes)
}

// A dropped scan and a NULL query return no rows without searching, after the
// plugin's EmptyScanHooks checked the request.
func TestBuildVectorIndexReadersRunsEmptyScanHooks(t *testing.T) {
	proc := testutil.NewProcess(t)
	scope := func(spec *plan.IndexSearchScan) *Scope {
		return &Scope{
			Proc:       proc,
			NodeInfo:   engine.Node{Mcpu: 2},
			DataSource: &Source{node: &plan.Node{NodeType: plan.Node_INDEX_SEARCH_SCAN, IndexSearchScan: spec}},
		}
	}
	spec := func(pattern *plan.Expr, guard bool) *plan.IndexSearchScan {
		return &plan.IndexSearchScan{
			Index:         &plan.IndexDef{IndexAlgo: catalog.MoIndexFullText2Algo.ToString()},
			QueryPayload:  pattern,
			AlgoExprs:     []*plan.Expr{{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Bval{Bval: guard}}}}},
			AlgoExprNames: []string{fulltext.ZeroRelevanceGuardExpr},
		}
	}
	pattern := plan2.MakePlan2StringConstExprWithType("apple")
	nullPattern := &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}

	readers, err := scope(spec(pattern, false)).buildVectorIndexReaders(nil, true)
	require.NoError(t, err)
	require.Len(t, readers, 2)
	_, err = scope(spec(pattern, true)).buildVectorIndexReaders(nil, true)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "a dropped scan still checks the guard")

	readers, err = scope(spec(nullPattern, false)).buildVectorIndexReaders(nil, false)
	require.NoError(t, err)
	require.Len(t, readers, 2)
	_, err = scope(spec(nullPattern, true)).buildVectorIndexReaders(nil, false)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "a NULL query still checks the guard")
}

func TestHasMembershipFilterSpec(t *testing.T) {
	require.False(t, hasMembershipFilterSpec(nil))
	require.False(t, hasMembershipFilterSpec([]*plan.RuntimeFilterSpec{nil, {}}))
	require.True(t, hasMembershipFilterSpec([]*plan.RuntimeFilterSpec{{}, {UseMembershipFilter: true}}))
}

func TestPrepareIndexSearchScanForExecutionRejects(t *testing.T) {
	proc := testutil.NewProcess(t)
	_, err := prepareIndexSearchScanForExecution(nil, proc)
	require.ErrorContains(t, err, "missing its specification")
	_, err = prepareIndexSearchScanForExecution(&Source{node: &plan.Node{IndexSearchScan: &plan.IndexSearchScan{
		Index:         &plan.IndexDef{},
		QueryPayload:  plan2.MakePlan2StringConstExprWithType("apple"),
		AlgoExprs:     []*plan.Expr{plan2.MakePlan2Uint64ConstExprWithType(1)},
		AlgoExprNames: nil,
	}}}, proc)
	require.ErrorContains(t, err, "not all named")

	c := &Compile{proc: proc}
	err = c.compileIndexSearchScanDataSource(&Scope{DataSource: &Source{node: &plan.Node{}}})
	require.ErrorContains(t, err, "missing its specification")
	err = c.compileIndexSearchScanDataSource(&Scope{DataSource: &Source{node: &plan.Node{IndexSearchScan: &plan.IndexSearchScan{}}}})
	require.Error(t, err)
}

func TestRetainedExternalSourceRechecksRole(t *testing.T) {
	c := NewMockCompile(t)
	c.proc.Base.SessionInfo.Account = "sys"
	c.proc.Base.SessionInfo.Role = "moadmin"
	param := &tree.ExternParam{ExParamConst: tree.ExParamConst{ScanType: tree.INFILE, Filepath: "/owned/source.csv", Tail: &tree.TailParameter{}}}
	encoded, err := json.Marshal(param)
	require.NoError(t, err)
	scan := &plan.ExternScan{Type: int32(plan.ExternType_LOAD)}
	_, err = c.getExternParam(c.proc, scan, string(encoded))
	require.NoError(t, err)
	c.proc.Base.SessionInfo.Role = "public"
	_, err = c.getExternParam(c.proc, scan, string(encoded))
	require.ErrorContains(t, err, "only the sys account moadmin role")
}

// rangesPolicyRelation records the read policy of the context its Ranges runs under.
type rangesPolicyRelation struct {
	*stubRelation
	policy fileservice.Policy
}

func (r *rangesPolicyRelation) Ranges(ctx context.Context, _ engine.RangesParam) (engine.RelData, error) {
	r.policy = fileservice.GetFileServicePolicy(ctx)
	return nil, moerr.NewInternalErrorNoCtx("ranges recorded")
}

// The block pruning of a narrow scan, which reads object metadata and bloom filters,
// runs under the scan's read policy.
func TestScopeGetRelDataAppliesScanReadPolicy(t *testing.T) {
	catalog.SetupDefines("")
	for _, narrow := range []bool{false, true} {
		rel := &rangesPolicyRelation{stubRelation: newStubRelation("t")}
		e := newStubEngine()
		db := newStubDatabase("db")
		e.databaseFn = func(context.Context, string, client.TxnOperator) (engine.Database, error) {
			return &rangesPolicyDatabase{stubDatabase: db, rel: rel}, nil
		}
		s := newScope(Normal)
		s.Proc = testutil.NewProcess(t)
		s.NodeInfo = engine.Node{Mcpu: 1, CNCNT: 1}
		s.DataSource = &Source{node: &plan.Node{
			NodeType: plan.Node_TABLE_SCAN,
			Stats:    &plan.Stats{},
			ObjRef:   &plan.ObjectRef{SchemaName: "db", ObjName: "t"},
			TableDef: &plan.TableDef{Name: "t"},
		}}
		if narrow {
			s.DataSource.node.ReadPolicy = uint64(fileservice.ColumnPrefetch | fileservice.SkipFullFilePreloads)
		}
		c := NewMockCompile(t)
		c.proc = s.Proc
		c.e = e
		require.ErrorContains(t, s.getRelData(c, nil), "ranges recorded")
		want := fileservice.Policy(0)
		if narrow {
			want = fileservice.SkipFullFilePreloads | fileservice.ColumnPrefetch
		}
		require.Equal(t, want, rel.policy)
	}
}

type rangesPolicyDatabase struct {
	*stubDatabase
	rel engine.Relation
}

func (db *rangesPolicyDatabase) Relation(context.Context, string, any) (engine.Relation, error) {
	return db.rel, nil
}

// A dependent table scan reads with its node's read policy: the context of its
// resolution, ranges and readers carries the policy, and so does its operator.
func TestDependentSourceAppliesScanReadPolicy(t *testing.T) {
	for _, tc := range []struct {
		name      string
		policy    fileservice.Policy
		tableType string
		want      fileservice.Policy
	}{
		{"node policy", fileservice.SkipFullFilePreloads, "", fileservice.SkipFullFilePreloads},
		{"ivf entries", fileservice.ColumnPrefetch | fileservice.SkipFullFilePreloads,
			catalog.SystemSI_IVFFLAT_TblType_Entries, fileservice.IndexFileObject},
		{"control", 0, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			defer p.Free()
			budget, err := p.GetExecutionResourceBudget()
			require.NoError(t, err)
			registry, err := mpool.NewAllocationAccountRegistry(1, 1024)
			require.NoError(t, err)
			account, err := registry.OpenWithController(1<<26, budget)
			require.NoError(t, err)
			defer func() {
				account.Seal()
				_, err := registry.Finalize(account)
				require.NoError(t, err)
			}()
			allocation, err := p.Mp().WithAccount(account, mpool.AllocationOwnerDependent, 1, mpool.AllocationCapacityClassDefault)
			require.NoError(t, err)

			ctrl := gomock.NewController(t)
			var seen []fileservice.Policy
			record := func(ctx context.Context) { seen = append(seen, fileservice.GetFileServicePolicy(ctx)) }
			reader := mock_frontend.NewMockReader(ctrl)
			reader.EXPECT().Close().Return(nil).AnyTimes()
			rel := mock_frontend.NewMockRelation(ctrl)
			rel.EXPECT().Ranges(gomock.Any(), gomock.Any()).DoAndReturn(
				func(ctx context.Context, _ engine.RangesParam) (engine.RelData, error) {
					record(ctx)
					return nil, nil
				})
			rel.EXPECT().BuildReaders(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(ctx context.Context, _ any, _ *plan.Expr, _ engine.RelData, _, _ int, _ bool, _ engine.TombstoneApplyPolicy, _ engine.FilterHint) ([]engine.Reader, error) {
					record(ctx)
					return []engine.Reader{reader}, nil
				})
			db := mock_frontend.NewMockDatabase(ctrl)
			db.EXPECT().Relation(gomock.Any(), "t", gomock.Any()).DoAndReturn(
				func(ctx context.Context, _ string, _ any) (engine.Relation, error) {
					record(ctx)
					return rel, nil
				})
			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().Database(gomock.Any(), "db", gomock.Any()).DoAndReturn(
				func(ctx context.Context, _ string, _ any) (engine.Database, error) {
					record(ctx)
					return db, nil
				})

			typ := types.T_int32.ToType().PlanType()
			n := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ReadPolicy: uint64(tc.policy),
				ObjRef:   &plan.ObjectRef{SchemaName: "db", ObjName: "t"},
				TableDef: &plan.TableDef{Name: "t", TableType: tc.tableType, Cols: []*plan.ColDef{{Name: "k", Typ: typ}}},
			}
			c := &Compile{proc: p, e: eng}
			factory, err := c.compileDependentSource(n)
			require.NoError(t, err)
			source, err := factory(p, allocation, account)
			require.NoError(t, err)
			defer source.Close()
			require.Equal(t, []fileservice.Policy{tc.want, tc.want, tc.want, tc.want}, seen)
			op, ok := source.(*dependentNativeSource).op.(*table_scan.TableScan)
			require.True(t, ok)
			require.Equal(t, tc.want, op.ReadPolicy)
			require.NoError(t, source.Close())
		})
	}
}

func TestScopePartialScanScopeContext(t *testing.T) {
	baseCtx := context.Background()
	c := &Compile{proc: &process.Process{Ctx: baseCtx}}
	for _, tc := range []struct {
		name        string
		isRemote    bool
		cnCnt       int32
		wantPartial bool
	}{
		{name: "single_cn_local", isRemote: false, cnCnt: 1, wantPartial: false},
		{name: "non_distributed_local_zero", isRemote: false, cnCnt: 0, wantPartial: false},
		{name: "single_cn_remote_full_owner", isRemote: true, cnCnt: 1, wantPartial: false},
		{name: "multi_cn_local_subset", isRemote: false, cnCnt: 2, wantPartial: true},
		{name: "multi_cn_remote_subset", isRemote: true, cnCnt: 2, wantPartial: true},
		{name: "remote_unknown_cn_count", isRemote: true, cnCnt: 0, wantPartial: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Scope{
				IsRemote: tc.isRemote,
				NodeInfo: engine.Node{CNCNT: tc.cnCnt},
			}
			require.Equal(t, tc.wantPartial, s.isPartialScanScope())
			ctx := s.readerBuildContext(c)
			require.Equal(t, tc.wantPartial, readutil.IsPartialScanScope(ctx))
		})
	}
}
