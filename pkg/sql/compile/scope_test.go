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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/parquet-go/parquet-go"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/buffer"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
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
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergetop"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/offset"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/preinsertunique"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/projection"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/top"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestRefreshGroupConcatMaxLenForNonPreparedCompileReuse(t *testing.T) {
	proc := testutil.NewProcess(t)
	sessionMaxLen := int64(5)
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
			aggexec.EncodeGroupConcatOrderedConfig(orderConfig, 1024),
			plan.AggregateConfigType_AGG_CONFIG_GROUP_CONCAT_ORDER)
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
	scopes := []*Scope{
		{RootOp: groupArg},
		{RootOp: mergeGroupArg},
		{RootOp: windowArg},
	}

	require.NoError(t, refreshGroupConcatMaxLen(scopes, proc, false, 0))
	require.Equal(t, aggexec.EncodeGroupConcatConfig("", 5), groupArg.Aggs[0].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatOrderedConfig(orderConfig, 5), groupArg.Aggs[1].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatConfig("|", 5), mergeGroupArg.Aggs[0].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatConfig(",", 5), windowArg.Aggs[0].GetExtraConfig())

	sessionMaxLen = 1024
	require.NoError(t, refreshGroupConcatMaxLen(scopes, proc, false, 0))
	require.Equal(t, aggexec.EncodeGroupConcatConfig("", 1024), groupArg.Aggs[0].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatOrderedConfig(orderConfig, 1024), groupArg.Aggs[1].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatConfig("|", 1024), mergeGroupArg.Aggs[0].GetExtraConfig())
	require.Equal(t, aggexec.EncodeGroupConcatConfig(",", 1024), windowArg.Aggs[0].GetExtraConfig())

	groupArg.Release()
	mergeGroupArg.Release()
	windowArg.Release()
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

func TestSessionProjectionStaysOnCoordinator(t *testing.T) {
	c := NewMockCompile(t)
	c.addr = "coordinator:6001"
	c.anal = &AnalyzeModule{curNodeIdx: 1, isFirst: true}
	for _, id := range []int32{function.MO_LOGTAIL_APPLIED_TIME, function.NEXTVAL, function.SETVAL, function.CURRVAL, function.LASTVAL} {
		expr := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(id, 0)},
		}}}
		node := &plan.Node{ProjectList: []*plan.Expr{expr}}
		scan := table_scan.NewArgument()
		worker := &Scope{Magic: Remote, Proc: c.proc, NodeInfo: engine.Node{Addr: "worker:6001", Mcpu: 1}, RootOp: scan}

		out := c.compileProjection(node, []*Scope{worker})
		require.Len(t, out, 1)
		require.True(t, c.scopesRunOnCoordinator(out), "function %d", id)
		require.IsType(t, &projection.Projection{}, out[0].RootOp)
		require.Nil(t, scan.ProjectList, "the remote scan must not evaluate function %d", id)
	}
}

func TestShuffleCannotRedistributeSequenceEvaluation(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	node, _ := newShuffleGroupTestNodes(4)
	require.True(t, c.canCompileShuffleGroup(node))

	// The group still has a valid shuffle key, but a second key requires
	// the coordinator even when the sequence call is nested.
	key := makeBuiltinExpr(function.ISNULL)
	key.GetF().Args = []*plan.Expr{makeBuiltinExpr(function.NEXTVAL)}
	node.GroupBy = append(node.GroupBy, key)
	require.False(t, c.canCompileShuffleGroup(node))
}

func TestCompileProjectionUserLevelLockRunsOnCoordinator(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.addr = "cn1:6001"
	testCompile.anal = &AnalyzeModule{curNodeIdx: 1, isFirst: true}

	node := &plan.Node{
		ProjectList: []*plan.Expr{makeBuiltinExpr(function.GET_LOCK)},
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
		FilterList: []*plan.Expr{makeBuiltinExpr(function.GET_LOCK)},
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
	require.True(t, nodeHasCoordinatorOnlyFunction(&plan.Node{
		OrderBy: []*plan.OrderBySpec{{Expr: makeBuiltinExpr(function.GET_LOCK)}},
	}))
	require.True(t, nodeHasCoordinatorOnlyFunction(&plan.Node{
		WinSpecList: []*plan.Expr{{
			Expr: &plan.Expr_W{W: &plan.WindowSpec{
				PartitionBy: []*plan.Expr{makeBuiltinExpr(function.GET_LOCK)},
				Frame: &plan.FrameClause{
					Start: &plan.FrameBound{Val: makeBuiltinExpr(function.GET_LOCK)},
				},
			}},
		}},
	}))
}

func TestReadOnlySelectPlanUsesReachableEffects(t *testing.T) {
	query := &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{
			{NodeType: plan.Node_PROJECT, Children: []int32{1}, ProjectList: []*plan.Expr{makeBuiltinExpr(function.SLEEP)}},
			{NodeType: plan.Node_VALUE_SCAN},
			{NodeType: plan.Node_LOCK_OP},
		},
	}
	p := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}
	require.True(t, IsReadOnlySelectPlan(p), "an unreachable lock does not execute")

	query.Nodes[0].Children = []int32{2}
	require.False(t, IsReadOnlySelectPlan(p), "the expanded plan can acquire row locks")

	query.Nodes[0].Children = []int32{1}
	save := makeBuiltinExpr(function.SAVE_FILE)
	query.Nodes[1].RowsetData = &plan.RowsetData{Cols: []*plan.ColData{{Data: []*plan.RowsetExpr{{Expr: save}}}}}
	require.False(t, IsReadOnlySelectPlan(p), "a VALUES row can have side effects")

	query.Nodes[1].RowsetData = nil
	query.Nodes[0].ProjectList = []*plan.Expr{makeBuiltinExpr(function.FAULT_INJECT)}
	require.False(t, IsReadOnlySelectPlan(p), "administrative commands can mutate process state")
	query.Nodes[0].ProjectList = []*plan.Expr{makeBuiltinExpr(function.PYTHON_UDF)}
	require.False(t, IsReadOnlySelectPlan(p), "external code can write outside the transaction")

	query.Nodes[0].ProjectList = nil
	query.Nodes[1] = &plan.Node{NodeType: plan.Node_FUNCTION_SCAN, TableDef: &plan.TableDef{
		TblFunc: &plan.TableFunction{Name: "sql_tvf"},
	}}
	require.False(t, IsReadOnlySelectPlan(p), "row-returning foreign SQL can write")
	query.Nodes[1].TableDef.TblFunc.Name = "moplugin_table"
	require.False(t, IsReadOnlySelectPlan(p), "a table plugin can write via an allowlisted HTTP host")
	query.Nodes[1] = &plan.Node{NodeType: plan.Node_EXTERNAL_SCAN, ExternScan: &plan.ExternScan{}}
	require.True(t, IsReadOnlySelectPlan(p), "file reads remain eligible")
	query.Nodes[1].ExternScan.ForeignScan = &plan.ForeignScan{Kind: "sql"}
	require.False(t, IsReadOnlySelectPlan(p), "an external table's opaque SQL can write")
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

func TestIVFCandidateListPrefix(t *testing.T) {
	encoded := &plan.Expr{Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{IsConst: true, Data: []byte("key")}}}
	values := &plan.Expr{Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{Len: 2}}}
	filter := func(name, column string, rhs *plan.Expr) *plan.Expr {
		col := &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{
			Name: "hidden.entries." + column, TblName: "hidden.entries",
		}}}
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: name}, Args: []*plan.Expr{col, rhs},
		}}}
	}
	node := &plan.Node{
		TableDef:         &plan.TableDef{TableType: catalog.SystemSI_IVFFLAT_TblType_Entries},
		IndexReaderParam: &plan.IndexReaderParam{SkipNaN: true},
	}
	other := filter("prefix_in", catalog.IndexTablePrimaryColName, values)
	eq := filter("prefix_eq", catalog.CPrimaryKeyColName, encoded)
	in := filter("prefix_in", catalog.CPrimaryKeyColName, values)
	require.Same(t, eq, ivfCandidateListPrefix(node, []*plan.Expr{other, eq}))
	require.Same(t, in, ivfCandidateListPrefix(node, []*plan.Expr{other, in}))
	require.Nil(t, ivfCandidateListPrefix(node, []*plan.Expr{other,
		filter("=", catalog.CPrimaryKeyColName, encoded), filter("prefix_in", catalog.CPrimaryKeyColName, encoded)}))

	node.FilterList = []*plan.Expr{other}
	require.Nil(t, ivfCandidateListPrefix(node, []*plan.Expr{in}))
	node.FilterList = nil
	node.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{}}
	require.Nil(t, ivfCandidateListPrefix(node, []*plan.Expr{in}))
	node.RuntimeFilterProbeList = nil
	node.IndexReaderParam.SkipNaN = false
	require.Nil(t, ivfCandidateListPrefix(node, []*plan.Expr{in}))
	node.IndexReaderParam.SkipNaN = true
	node.TableDef.TableType = ""
	require.Nil(t, ivfCandidateListPrefix(node, []*plan.Expr{in}))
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
	node.ProjectList = []*plan.Expr{makeBuiltinExpr(function.GET_LOCK)}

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
		FilterList: []*plan.Expr{{Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_Bval{Bval: true},
		}}}},
		ProjectList: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}},
	}
}

func makeBuiltinExpr(fid int64) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: int64(fid) << 32},
			Args: []*plan.Expr{
				{Expr: &plan.Expr_F{F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: "concat"},
					Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}},
				}}},
				{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Dval{Dval: 0}}}},
			},
		}},
	}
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

func TestCompileOrderByLimitOffsetUsesTopCandidateBudget(t *testing.T) {
	catalog.SetupDefines("")
	scope := generateScopeCases(t, []string{
		"select n_regionkey from nation order by n_regionkey limit 2 + 3 offset 0 + 2",
	})[0]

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

	require.NotEmpty(t, topLimits)
	for _, candidateLimit := range topLimits {
		require.Equal(t, uint64(7), candidateLimit)
	}
	require.Contains(t, offsets, uint64(2))
	require.NotContains(t, opTypes, vm.Order)
	require.NotContains(t, opTypes, vm.MergeOrder)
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

func TestScopeSmallExtentReadsOnlyForTPLockingSelect(t *testing.T) {
	for _, tc := range []struct {
		name       string
		execType   plan2.ExecType
		stmt       plan.Query_StatementType
		lock, want bool
	}{
		{"TP locking select", plan2.ExecTypeTP, plan.Query_SELECT, true, true},
		{"TP plain select", plan2.ExecTypeTP, plan.Query_SELECT, false, false},
		{"AP locking select", plan2.ExecTypeAP_ONECN, plan.Query_SELECT, true, false},
		{"TP DML", plan2.ExecTypeTP, plan.Query_UPDATE, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.BuildPipelineContext(t.Context())
			c := &Compile{proc: proc, execType: tc.execType, needLockMeta: tc.lock,
				pn: &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{StmtType: tc.stmt}}}}
			scan := table_scan.NewArgument()
			scan.PreferSmallExtentReads = !tc.want
			called := false
			reader := &mockReaderForParallelOrderBy{onRead: func() {
				called = true
				require.Equal(t, tc.want, scan.PreferSmallExtentReads)
			}}
			scope := &Scope{Proc: proc, RootOp: scan, DataSource: &Source{R: reader}}
			require.NoError(t, scope.Run(c))
			require.True(t, called)
		})
	}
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
					Rel:        rel,
					FilterList: []*plan.Expr{plan2.MakeFalseExpr()},
				},
			}
			reader.onRead = func() {
				require.Same(t, reader, scope.DataSource.R)
			}
			compile := &Compile{proc: proc, isPrepare: true}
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
			FilterList: []*plan.Expr{plan2.MakeFalseExpr()},
		},
	}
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
		proc.Base.SessionInfo.Buf = buffer.New()
		ctrl := gomock.NewController(t)
		txnCli, txnOp := newTestTxnClientAndOp(ctrl)
		proc.Base.TxnClient = txnCli
		proc.Base.TxnOperator = txnOp
		e := newStubEngine()
		db := newStubDatabase("tpch")
		db.rels["nation"] = newStubRelation("nation")
		db.rels["region"] = newStubRelation("region")
		e.dbs["tpch"] = db
		compilerCtx := plan2.NewMockCompilerContext(true)
		compilerCtx.SetContext(defines.AttachAccountId(context.Background(), catalog.System_Account))
		opt := plan2.NewBaseOptimizer(compilerCtx)
		ctx := compilerCtx.GetContext()
		stmts, err := mysql.Parse(ctx, sql, 1)
		require.NoError(t1, err)
		qry, err := opt.Optimize(stmts[0], false)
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
	t.Run("cancel returns query interrupted", func(t *testing.T) {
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
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrQueryInterrupted))
	})

	t.Run("upstream deadline returns query interrupted", func(t *testing.T) {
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
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrQueryInterrupted))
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

	t.Run("cancel during merge loop returns query interrupted", func(t *testing.T) {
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
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrQueryInterrupted))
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

func TestCompileLegacyEmptyResultScan(t *testing.T) {
	c := NewMockCompile(t)
	c.anal = &AnalyzeModule{qry: &plan.Query{}}
	c.proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
		if name == "sql_mode" {
			return "", nil
		}
		return nil, nil
	})
	node := &plan.Node{
		NodeType:   plan.Node_EXTERNAL_SCAN,
		ExternScan: &plan.ExternScan{Type: int32(plan.ExternType_RESULT_SCAN)},
		TableDef:   &plan.TableDef{TableType: "query_result", Createsql: `{"Filepath":""}`},
	}
	scopes, err := c.compileExternScan(node)
	require.NoError(t, err)
	require.Len(t, scopes, 1)
	scope := scopes[0]
	t.Cleanup(func() {
		scope.RootOp.Free(scope.Proc, false, nil)
		scope.release()
	})
	require.NoError(t, checkScopeWithExpectedList(scope, []vm.OpType{vm.ValueScan}))
	require.NoError(t, scope.RootOp.Prepare(scope.Proc))
	result, err := scope.RootOp.Call(scope.Proc)
	require.NoError(t, err)
	require.Nil(t, result.Batch, "an empty saved result has no input file or rows")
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

func TestNewMergeScopeLimitsLoadReceiverChannelBuffer(t *testing.T) {
	tests := []struct {
		name                           string
		address                        string
		mcpu, capacity, nilCount, ends int
		load, empty                    bool
	}{
		{name: "normal", address: "cn1:6001", mcpu: 8, capacity: 8, nilCount: 8, ends: 8},
		{name: "load", address: "cn1:6001", mcpu: 8, capacity: loadMergeReceiverChannelBufferSize, nilCount: 8, ends: 8, load: true},
		{name: "remote", address: "cn2:6001", mcpu: 8, capacity: 8, nilCount: 1, ends: 1},
		{name: "default end count", address: "cn1:6001", capacity: 1, ends: 1},
		{name: "empty", empty: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := NewMockCompile(t)
			c.addr = "cn1:6001"
			c.anal = &AnalyzeModule{qry: &plan.Query{}}
			c.proc.Base.LoadTag = tc.load
			mp := c.proc.Mp()
			t.Cleanup(func() { c.proc.Free(); require.Zero(t, mp.CurrNB()) })
			var inputs []*Scope
			if !tc.empty {
				input := newScope(Remote)
				input.NodeInfo = engine.Node{Addr: tc.address, Mcpu: tc.mcpu}
				input.Proc = c.proc.NewNoContextChildProc(0)
				input.RootOp = projection.NewArgument()
				inputs = []*Scope{input}
			}
			merged := c.newMergeScope(inputs)
			t.Cleanup(merged.release)
			require.Equal(t, inputs, merged.PreScopes)
			require.Same(t, c.proc.Base, merged.Proc.Base)
			require.Equal(t, tc.load, merged.Proc.Base.LoadTag)
			if tc.empty {
				require.Nil(t, merged.Proc.Reg.MergeReceivers)
				return
			}
			require.Len(t, merged.Proc.Reg.MergeReceivers, 1)
			reg := merged.Proc.Reg.MergeReceivers[0]
			require.Same(t, reg, inputs[0].RootOp.(*connector.Connector).Reg)
			checkFresh := func() {
				require.Equal(t, tc.capacity, cap(reg.Ch2))
				require.Empty(t, reg.Ch2)
				require.Equal(t, tc.nilCount, reg.NilBatchCnt)
				require.NoError(t, reg.Err())
				select {
				case <-reg.Done():
					t.Fatal("fresh receiver is done")
				default:
				}
				select {
				case <-reg.Aborted():
					t.Fatal("fresh receiver is aborted")
				default:
				}
			}
			checkFresh()
			for sent := 0; sent < tc.ends; sent++ {
				require.True(t, reg.SendEnd())
				<-reg.Ch2
				if sent+1 < tc.ends {
					select {
					case <-reg.Done():
						t.Fatal("receiver ended before all senders")
					default:
					}
				}
			}
			select {
			case <-reg.Done():
			default:
				t.Fatal("receiver did not complete")
			}
			reg.ResetForReuse(tc.capacity, tc.nilCount)
			checkFresh()
			failure := moerr.NewInternalErrorNoCtx("merge receiver failure")
			// A bounded LOAD buffer may not hold every sender's notification;
			// the fatal state must retain the cause even when enqueue is partial.
			require.Equal(t, tc.capacity >= tc.ends, reg.SendError(failure))
			require.Same(t, failure, reg.Err())
			reg.ResetTerminalStateForReuse()
			checkFresh()
			require.Equal(t, tc.capacity >= tc.ends, reg.Abort(context.Canceled))
			require.ErrorIs(t, reg.Err(), context.Canceled)
			select {
			case <-reg.Aborted():
			default:
				t.Fatal("receiver did not abort")
			}
			reg.ResetForReuse(tc.capacity, tc.nilCount)
			checkFresh()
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

	var regs []*process.WaitRegister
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
	_, err := testCompile.compileExternScanParallelReadWrite(n, param, []string{filePath}, fileSize, true)
	require.NoError(t, err)
	param.Strict = false
	_, err = testCompile.compileExternScanParallelReadWrite(n, param, []string{filePath}, fileSize, false)
	require.NoError(t, err)
	fileSize = []int64{int64(colexec.WriteS3Threshold) * 3}
	_, err = testCompile.compileExternScanParallelReadWrite(n, param, []string{filePath}, fileSize, false)
	require.NoError(t, err)

	// A custom line prefix prevents a safe byte split. Non-strict mode
	// must schedule the one surviving range even when three were requested.
	jsonParam := *param
	jsonParam.Format = tree.JSONLINE
	jsonParam.Tail = &tree.TailParameter{Lines: &tree.Lines{StartingBy: "record:"}}
	jsonParam.Parallel = true
	scopes, err := testCompile.compileExternScanParallelReadWrite(n, &jsonParam, []string{filePath}, fileSize, true)
	require.NoError(t, err)
	require.Len(t, scopes, 1)
	require.Equal(t, 1, scopes[0].NodeInfo.Mcpu)

	// Compressed files should not be split for parallel read.
	gzPath := fmt.Sprintf("%s/../../../test/distributed/resources/load_data/parallel_1.txt.gz", GetFilePath())
	gzPath = path.Clean("/" + gzPath)
	_, err = testCompile.compileExternScanParallelReadWrite(n, param, []string{gzPath}, fileSize, false)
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

	_, err := testCompile.compileExternScanParallelReadWrite(n, param, []string{"test.parq"}, []int64{int64(colexec.WriteS3Threshold) * 2}, true)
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

func TestSplitIcebergDataFileShardsBalancesFiles(t *testing.T) {
	tasks := []*pipeline.IcebergDataFileTask{
		{FilePath: "warehouse/iceberg/part-0.parquet", FileSize: 100, RecordCount: 10},
		{FilePath: "warehouse/iceberg/part-1.parquet", FileSize: 60, RecordCount: 6},
		{FilePath: "warehouse/iceberg/part-2.parquet", FileSize: 40, RecordCount: 4},
		{FilePath: "warehouse/iceberg/part-3.parquet", FileSize: 20, RecordCount: 2},
	}
	nodes := engine.Nodes{{Addr: "cn1:6001", Mcpu: 1}, {Addr: "cn2:6001", Mcpu: 1}}

	shards := splitIcebergDataFileShards(tasks, nodes)
	require.Len(t, shards, 2)

	seen := make(map[string]bool)
	loads := make(map[string]int64)
	for _, shard := range shards {
		require.NotEmpty(t, shard.dataTasks)
		require.Len(t, shard.fileList, len(shard.dataTasks))
		require.Len(t, shard.fileSize, len(shard.dataTasks))
		for i, task := range shard.dataTasks {
			require.Equal(t, task.FilePath, shard.fileList[i])
			require.Equal(t, task.FileSize, shard.fileSize[i])
			seen[task.FilePath] = true
			loads[shard.node.Addr] += task.FileSize
		}
	}
	require.Equal(t, map[string]bool{
		"warehouse/iceberg/part-0.parquet": true,
		"warehouse/iceberg/part-1.parquet": true,
		"warehouse/iceberg/part-2.parquet": true,
		"warehouse/iceberg/part-3.parquet": true,
	}, seen)
	require.Equal(t, int64(120), loads["cn1:6001"])
	require.Equal(t, int64(100), loads["cn2:6001"])
}

func TestCompileExternScanIcebergFileFanout(t *testing.T) {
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
	runtime := icebergExternalScanRuntime{
		dataTasks:      dataTasks,
		deleteTasks:    deleteTasks,
		columns:        columns,
		snapshot:       snapshot,
		objectIORef:    registerCompileTestObjectIO(t),
		hiddenReadCols: []int32{3},
		needRowOrdinal: true,
	}

	ss, err := testCompile.compileExternScanIcebergFileFanout(n, param, runtime, true)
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
		require.Len(t, ext.Es.FileList, len(ext.Es.IcebergDataTasks))
		require.Len(t, ext.Es.FileSize, len(ext.Es.IcebergDataTasks))
		require.Len(t, ext.Es.FileOffsetTotal, len(ext.Es.IcebergDataTasks))
		require.Equal(t, columns, ext.Es.IcebergColumns)
		require.Equal(t, snapshot, ext.Es.IcebergSnapshot)
		require.Equal(t, runtime.objectIORef, ext.Es.IcebergObjectIORef)
		require.Equal(t, []int32{3}, ext.Es.IcebergHiddenReadCols)
		require.True(t, ext.Es.NeedRowOrdinal)
		for i, task := range ext.Es.IcebergDataTasks {
			require.Equal(t, task.FilePath, ext.Es.FileList[i])
			require.Equal(t, task.FileSize, ext.Es.FileSize[i])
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
			ExternType: int32(plan.ExternType_LOAD),
			Parallel:   true,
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
	testCompile.ncpu = 2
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

	require.Same(t, rs[0], out[0])
	require.Len(t, rs[0].PreScopes, 2)
	require.Empty(t, rs[1].PreScopes)
	require.Empty(t, rs[2].PreScopes)
	require.Same(t, buildScope, rs[0].PreScopes[0])
	require.NoError(t, checkScopeWithExpectedList(rs[0].PreScopes[1], []vm.OpType{vm.Merge, vm.HashBuild}))
	require.NoError(t, checkScopeWithExpectedList(buildScope, []vm.OpType{vm.TableScan, vm.Dispatch}))
	dispatchOp, ok := buildScope.RootOp.(*dispatch.Dispatch)
	require.True(t, ok)
	require.Len(t, dispatchOp.LocalRegs, 1)
	require.Empty(t, dispatchOp.RemoteRegs)
}

func TestCompileBuildSideForBroadcastJoinGroupsDuplicateCN(t *testing.T) {
	testCompile := NewMockCompile(t)
	testCompile.cnList = engine.Nodes{
		{Addr: "cn1:6001", Mcpu: 4},
		{Addr: "cn2:6001", Mcpu: 4},
		{Addr: "cn3:6001", Mcpu: 4},
	}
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
	rs[0].NodeInfo = engine.Node{Addr: "cn1:6001", Mcpu: 2}
	rs[1].NodeInfo = engine.Node{Addr: "cn1:6001", Mcpu: 3}
	rs[2].NodeInfo = engine.Node{Addr: "cn2:6001", Mcpu: 4}

	testCompile.compileBuildSideForBroadcastJoin(node, rs, []*Scope{buildScope})

	require.Len(t, rs[0].PreScopes, 2)
	require.Empty(t, rs[1].PreScopes)
	require.Same(t, buildScope, rs[0].PreScopes[0])
	require.NoError(t, checkScopeWithExpectedList(rs[0].PreScopes[1], []vm.OpType{vm.Merge, vm.HashBuild}))
	dispatchOp, ok := buildScope.RootOp.(*dispatch.Dispatch)
	require.True(t, ok)
	require.Len(t, dispatchOp.LocalRegs, 1)
	require.Len(t, dispatchOp.RemoteRegs, 1)

	// Each parallel probe releases its own reference to the CN-local build.
	require.Equal(t, int32(5), rs[0].PreScopes[1].RootOp.(*hashbuild.HashBuild).JoinMapRefCnt)
	require.Len(t, rs[2].PreScopes, 1)
	require.Equal(t, int32(4), rs[2].PreScopes[0].RootOp.(*hashbuild.HashBuild).JoinMapRefCnt)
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

	n1.clean(proc)
	require.Equal(t, 1, ff.number)

	n2.clean(proc)
	require.Equal(t, 1, ff.number)
}

func TestSuppressRemoteRunCancelError(t *testing.T) {
	t.Run("suppress query interrupted after proc cancel", func(t *testing.T) {
		queryCtx := context.Background()
		ctx, cancel := context.WithCancel(queryCtx)
		cancel()
		require.NoError(t, suppressRemoteRunCancelError(ctx, queryCtx, moerr.NewQueryInterrupted(ctx)))
	})

	t.Run("suppress raw context cancellation after proc cancel", func(t *testing.T) {
		queryCtx := context.Background()
		ctx, cancel := context.WithCancel(queryCtx)
		cancel()
		require.NoError(t, suppressRemoteRunCancelError(ctx, queryCtx, fmt.Errorf("open remote stream: %w", context.Canceled)))
	})

	t.Run("suppress joined cancellation fallout after proc cancel", func(t *testing.T) {
		queryCtx := context.Background()
		ctx, cancel := context.WithCancel(queryCtx)
		cancel()
		err := errors.Join(context.Canceled, moerr.NewQueryInterrupted(ctx))
		require.NoError(t, suppressRemoteRunCancelError(ctx, queryCtx, err))
	})

	t.Run("keep independent deadline joined with cancellation", func(t *testing.T) {
		queryCtx := context.Background()
		ctx, cancel := context.WithCancel(queryCtx)
		cancel()
		err := suppressRemoteRunCancelError(
			ctx, queryCtx, errors.Join(context.DeadlineExceeded, context.Canceled))
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})

	t.Run("keep substantive error joined with cancellation", func(t *testing.T) {
		queryCtx := context.Background()
		ctx, cancel := context.WithCancel(queryCtx)
		cancel()
		primaryErr := moerr.NewInternalErrorNoCtx("remote execution failed")
		err := suppressRemoteRunCancelError(
			ctx, queryCtx, errors.Join(primaryErr, context.Canceled))
		require.ErrorIs(t, err, primaryErr)
	})

	t.Run("keep rpc timeout after proc cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := suppressRemoteRunCancelError(ctx, nil, moerr.NewRPCTimeout(ctx))
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrRPCTimeout))
	})

	t.Run("keep query interrupted while proc still active", func(t *testing.T) {
		ctx := context.Background()
		err := suppressRemoteRunCancelError(ctx, nil, moerr.NewQueryInterrupted(ctx))
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrQueryInterrupted))
	})

	t.Run("keep raw context cancellation while proc still active", func(t *testing.T) {
		ctx := context.Background()
		err := suppressRemoteRunCancelError(ctx, nil, context.Canceled)
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("keep query cancellation after pipeline cancel", func(t *testing.T) {
		queryCtx, cancelQuery := context.WithCancel(context.Background())
		pipelineCtx, cancelPipeline := context.WithCancel(queryCtx)
		cancelQuery()
		cancelPipeline()
		err := suppressRemoteRunCancelError(pipelineCtx, queryCtx, context.Canceled)
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("keep substantive pipeline cancellation cause", func(t *testing.T) {
		queryCtx := context.Background()
		pipelineCtx, cancelPipeline := context.WithCancelCause(queryCtx)
		substantiveErr := moerr.NewInternalErrorNoCtx("remote execution failed")
		cancelPipeline(substantiveErr)
		err := suppressRemoteRunCancelError(pipelineCtx, queryCtx, context.Canceled)
		require.ErrorIs(t, err, substantiveErr)
	})

	t.Run("keep deadline classification instead of timeout cause", func(t *testing.T) {
		diagnostic := moerr.NewInternalErrorNoCtx("request timeout diagnostic")
		requestCtx, cancelRequest := context.WithDeadlineCause(
			context.Background(),
			time.Now().Add(-time.Second),
			diagnostic,
		)
		defer cancelRequest()
		queryCtx, cancelQuery := context.WithCancel(requestCtx)
		defer cancelQuery()
		pipelineCtx, cancelPipeline := context.WithCancelCause(queryCtx)
		defer cancelPipeline(nil)

		<-pipelineCtx.Done()
		require.ErrorIs(t, queryCtx.Err(), context.DeadlineExceeded)
		require.Equal(t, diagnostic, context.Cause(queryCtx))
		err := suppressRemoteRunCancelError(
			pipelineCtx,
			queryCtx,
			moerr.NewQueryInterrupted(pipelineCtx),
		)
		require.Equal(t, context.DeadlineExceeded, err)
	})

	t.Run("keep substantive error joined with cancellation", func(t *testing.T) {
		queryCtx := context.Background()
		pipelineCtx, cancelPipeline := context.WithCancel(queryCtx)
		cancelPipeline()
		substantiveErr := moerr.NewInternalErrorNoCtx("operator failed")
		joined := errors.Join(context.Canceled, substantiveErr)

		err := suppressRemoteRunCancelError(pipelineCtx, queryCtx, joined)
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, substantiveErr)
	})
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

func TestCleanPipelineWitchStartFail(t *testing.T) {
	s := &Scope{
		Proc: testutil.NewProcess(t),
	}
	s.Proc.BuildPipelineContext(context.Background())
	op := connector.NewArgument()
	op.Reg = &process.WaitRegister{
		Ch2: make(chan process.PipelineSignal, 1),
	}
	s.RootOp = op

	cleanPipelineWitchStartFail(s, moerr.NewInternalErrorNoCtx("test cleanPipelineWitchStartFail"), false)

	require.Equal(t, 1, len(op.Reg.Ch2))
	signal := <-op.Reg.Ch2
	_, err := signal.Action()
	require.Error(t, err)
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
			preScope: []scopeRunResult{{err: context.Canceled}, {err: producerErr}},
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
			current:  scopeRunResult{err: context.Canceled, ctx: internalCancelCtx},
			preScope: []scopeRunResult{{err: producerErr}},
			want:     producerErr,
		},
		{
			name:     "internally interrupted merge resolves to producer error",
			current:  scopeRunResult{err: moerr.NewQueryInterrupted(context.Background()), ctx: internalCancelCtx},
			preScope: []scopeRunResult{{err: producerErr}},
			want:     producerErr,
		},
		{
			name:     "externally canceled merge remains canceled",
			current:  scopeRunResult{err: context.Canceled, ctx: externalCancelCtx},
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

			got := collectMergeRunResults(
				testutil.NewProcess(t),
				tt.current,
				preScopeResults,
				notifyResults)

			require.Same(t, tt.want, got)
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
}

func (m *mockReaderForParallelOrderBy) Close() error {
	m.closeCalls++
	return nil
}

func (m *mockReaderForParallelOrderBy) Read(context.Context, []string, *plan.Expr, *mpool.MPool, *batch.Batch) (bool, error) {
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

func TestBuildReadersMembershipFilterHint(t *testing.T) {
	t.Run("MembershipFilter set when node is IVFFLAT Entries and context has membership filter", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		expectedMembershipFilter := []byte{1, 2, 3, 4, 5}
		ctx := context.WithValue(proc.Ctx, defines.IvfMembershipFilter{}, expectedMembershipFilter)
		proc.Ctx = ctx

		mockRel := &mockRelationForMembershipFilter{}
		s := &Scope{
			Proc: proc,
			DataSource: &Source{
				Rel: mockRel,
				node: &plan.Node{
					TableDef: &plan.TableDef{
						TableType: catalog.SystemSI_IVFFLAT_TblType_Entries,
					},
				},
				FilterExpr: nil,
			},
			NodeInfo: engine.Node{
				Mcpu: 1,
			},
			TxnOffset: 0,
		}

		c := NewMockCompile(t)
		c.proc = proc
		// Use MakeFalseExpr to make emptyScan = true, skipping getRelData
		s.DataSource.FilterList = []*plan.Expr{plan2.MakeFalseExpr()}
		s.DataSource.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{}

		readers, err := s.buildReaders(c)
		require.NoError(t, err)
		require.NotNil(t, readers)
		require.Equal(t, expectedMembershipFilter, mockRel.capturedHint.MembershipFilterBytes)
	})

	t.Run("MembershipFilter not set when node is nil", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		expectedMembershipFilter := []byte{1, 2, 3, 4, 5}
		ctx := context.WithValue(proc.Ctx, defines.IvfMembershipFilter{}, expectedMembershipFilter)
		proc.Ctx = ctx

		mockRel := &mockRelationForMembershipFilter{}
		s := &Scope{
			Proc: proc,
			DataSource: &Source{
				Rel:                mockRel,
				node:               nil, // node is nil
				FilterExpr:         nil,
				FilterList:         []*plan.Expr{},
				RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{},
			},
			NodeInfo: engine.Node{
				Mcpu: 1,
			},
			TxnOffset: 0,
		}

		c := NewMockCompile(t)
		c.proc = proc
		s.DataSource.FilterList = []*plan.Expr{plan2.MakeFalseExpr()}

		readers, err := s.buildReaders(c)
		require.NoError(t, err)
		require.NotNil(t, readers)
		require.Nil(t, mockRel.capturedHint.MembershipFilterBytes)
	})

	t.Run("MembershipFilter not set when TableDef is nil", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		expectedMembershipFilter := []byte{1, 2, 3, 4, 5}
		ctx := context.WithValue(proc.Ctx, defines.IvfMembershipFilter{}, expectedMembershipFilter)
		proc.Ctx = ctx

		mockRel := &mockRelationForMembershipFilter{}
		s := &Scope{
			Proc: proc,
			DataSource: &Source{
				Rel: mockRel,
				node: &plan.Node{
					TableDef: nil, // TableDef is nil
				},
				FilterExpr:         nil,
				FilterList:         []*plan.Expr{},
				RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{},
			},
			NodeInfo: engine.Node{
				Mcpu: 1,
			},
			TxnOffset: 0,
		}

		c := NewMockCompile(t)
		c.proc = proc
		s.DataSource.FilterList = []*plan.Expr{plan2.MakeFalseExpr()}

		readers, err := s.buildReaders(c)
		require.NoError(t, err)
		require.NotNil(t, readers)
		require.Nil(t, mockRel.capturedHint.MembershipFilterBytes)
	})

	t.Run("MembershipFilter not set when TableType is not IVFFLAT Entries", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		expectedMembershipFilter := []byte{1, 2, 3, 4, 5}
		ctx := context.WithValue(proc.Ctx, defines.IvfMembershipFilter{}, expectedMembershipFilter)
		proc.Ctx = ctx

		mockRel := &mockRelationForMembershipFilter{}
		s := &Scope{
			Proc: proc,
			DataSource: &Source{
				Rel: mockRel,
				node: &plan.Node{
					TableDef: &plan.TableDef{
						TableType: catalog.SystemSI_IVFFLAT_TblType_Metadata, // different type
					},
				},
				FilterExpr:         nil,
				FilterList:         []*plan.Expr{},
				RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{},
			},
			NodeInfo: engine.Node{
				Mcpu: 1,
			},
			TxnOffset: 0,
		}

		c := NewMockCompile(t)
		c.proc = proc
		s.DataSource.FilterList = []*plan.Expr{plan2.MakeFalseExpr()}

		readers, err := s.buildReaders(c)
		require.NoError(t, err)
		require.NotNil(t, readers)
		require.Nil(t, mockRel.capturedHint.MembershipFilterBytes)
	})

	t.Run("MembershipFilter not set when context has no IvfMembershipFilter", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		// No IvfMembershipFilter in context

		mockRel := &mockRelationForMembershipFilter{}
		s := &Scope{
			Proc: proc,
			DataSource: &Source{
				Rel: mockRel,
				node: &plan.Node{
					TableDef: &plan.TableDef{
						TableType: catalog.SystemSI_IVFFLAT_TblType_Entries,
					},
				},
				FilterExpr:         nil,
				FilterList:         []*plan.Expr{},
				RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{},
			},
			NodeInfo: engine.Node{
				Mcpu: 1,
			},
			TxnOffset: 0,
		}

		c := NewMockCompile(t)
		c.proc = proc
		s.DataSource.FilterList = []*plan.Expr{plan2.MakeFalseExpr()}

		readers, err := s.buildReaders(c)
		require.NoError(t, err)
		require.NotNil(t, readers)
		require.Nil(t, mockRel.capturedHint.MembershipFilterBytes)
	})

	t.Run("MembershipFilter not set when context value is not []byte", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		ctx := context.WithValue(proc.Ctx, defines.IvfMembershipFilter{}, "not a byte slice")
		proc.Ctx = ctx

		mockRel := &mockRelationForMembershipFilter{}
		s := &Scope{
			Proc: proc,
			DataSource: &Source{
				Rel: mockRel,
				node: &plan.Node{
					TableDef: &plan.TableDef{
						TableType: catalog.SystemSI_IVFFLAT_TblType_Entries,
					},
				},
				FilterExpr:         nil,
				FilterList:         []*plan.Expr{},
				RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{},
			},
			NodeInfo: engine.Node{
				Mcpu: 1,
			},
			TxnOffset: 0,
		}

		c := NewMockCompile(t)
		c.proc = proc
		s.DataSource.FilterList = []*plan.Expr{plan2.MakeFalseExpr()}

		readers, err := s.buildReaders(c)
		require.NoError(t, err)
		require.NotNil(t, readers)
		require.Nil(t, mockRel.capturedHint.MembershipFilterBytes)
	})

	t.Run("MembershipFilter not set when context value is empty []byte", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		ctx := context.WithValue(proc.Ctx, defines.IvfMembershipFilter{}, []byte{}) // empty byte slice
		proc.Ctx = ctx

		mockRel := &mockRelationForMembershipFilter{}
		s := &Scope{
			Proc: proc,
			DataSource: &Source{
				Rel: mockRel,
				node: &plan.Node{
					TableDef: &plan.TableDef{
						TableType: catalog.SystemSI_IVFFLAT_TblType_Entries,
					},
				},
				FilterExpr:         nil,
				FilterList:         []*plan.Expr{},
				RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{},
			},
			NodeInfo: engine.Node{
				Mcpu: 1,
			},
			TxnOffset: 0,
		}

		c := NewMockCompile(t)
		c.proc = proc
		s.DataSource.FilterList = []*plan.Expr{plan2.MakeFalseExpr()}

		readers, err := s.buildReaders(c)
		require.NoError(t, err)
		require.NotNil(t, readers)
		require.Nil(t, mockRel.capturedHint.MembershipFilterBytes)
	})
}

func TestBuildScanParallelRunSetsOrderByOnParallelReaders(t *testing.T) {
	c := NewMockCompile(t)
	scope := generateScopeWithRootOperator(c.proc, []vm.OpType{vm.Projection})

	orderBy := []*plan.OrderBySpec{{Flag: plan.OrderBySpec_DESC}}
	reader1 := &mockReaderForParallelOrderBy{}
	reader2 := &mockReaderForParallelOrderBy{}

	scope.DataSource = &Source{
		Rel:                &mockRelationForParallelOrderBy{readers: []engine.Reader{reader1, reader2}},
		FilterList:         []*plan.Expr{plan2.MakeFalseExpr()},
		FilterExpr:         nil,
		OrderBy:            orderBy,
		RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{},
	}
	scope.NodeInfo = engine.Node{Mcpu: 2}

	mergeScope, err := buildScanParallelRun(scope, c)
	require.NoError(t, err)
	require.NotNil(t, mergeScope)
	require.Len(t, mergeScope.PreScopes, 2)

	for _, reader := range []*mockReaderForParallelOrderBy{reader1, reader2} {
		require.Equal(t, 1, reader.orderByCalls)
		require.Equal(t, orderBy, reader.orderBy)
	}
}

func TestLocalRangesPolicyForPartitionedIvfEntries(t *testing.T) {
	ivfNode := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN,
		TableDef: &plan.TableDef{TableType: catalog.SystemSI_IVFFLAT_TblType_Entries},
		IndexReaderParam: &plan.IndexReaderParam{
			Limit:        &plan.Expr{},
			OrigFuncName: "l2_distance",
		},
	}
	ordinaryNode := &plan.Node{NodeType: plan.Node_TABLE_SCAN, TableDef: &plan.TableDef{}}

	require.Equal(t, engine.DataCollectPolicy(engine.Policy_CollectAllData), localRangesPolicy(ivfNode, 0))
	require.Equal(t, engine.DataCollectPolicy(engine.Policy_CollectCommittedPersistedData), localRangesPolicy(ivfNode, 1))
	require.Equal(t, engine.DataCollectPolicy(engine.Policy_CollectAllData), localRangesPolicy(ordinaryNode, 1))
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

func TestCompileODKUArbiterPreservesSingleLocalOwner(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		change                     func(*Compile, *Scope)
		inline, ordinary, multiple bool
	}{
		{name: "local remote scope", inline: true},
		{name: "existing merge dependencies", inline: true, change: func(c *Compile, s *Scope) {
			s.Magic = Merge
			s.RootOp.Release()
			s.RootOp = merge.NewArgument()
			s.Proc.Reg.MergeReceivers = []*process.WaitRegister{process.NewPipelineEdge(1, 1)}
			child := newScope(Remote)
			child.NodeInfo = engine.Node{Addr: c.addr, Mcpu: 3}
			child.Proc = c.proc.NewNoContextChildProc(0)
			child.RootOp = projection.NewArgument()
			s.PreScopes = []*Scope{child}
		}},
		{name: "remote placement", change: func(_ *Compile, s *Scope) { s.NodeInfo.Addr = "cn2:6001" }},
		{name: "unknown placement", change: func(_ *Compile, s *Scope) { s.NodeInfo.Addr = "" }},
		{name: "parallel input", change: func(_ *Compile, s *Scope) { s.NodeInfo.Mcpu = 2 }},
		{name: "remote execution", change: func(_ *Compile, s *Scope) { s.IsRemote = true }},
		{name: "ended input", change: func(_ *Compile, s *Scope) { s.IsEnd = true }},
		{name: "load input", change: func(_ *Compile, s *Scope) { s.IsLoad = true }},
		{name: "table function", change: func(_ *Compile, s *Scope) { s.IsTbFunc = true }},
		{name: "vector execution", change: func(_ *Compile, s *Scope) { s.VectorQueryScope = true }},
		{name: "unsupported scope kind", change: func(_ *Compile, s *Scope) { s.Magic = Normal }},
		{name: "multiple streams", multiple: true},
		{name: "ordinary unique insert", ordinary: true, inline: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewMockCompile(t)
			c.addr = "cn1:6001"
			c.anal = &AnalyzeModule{qry: &plan.Query{}}
			mp := c.proc.Mp()
			t.Cleanup(func() { c.proc.Free(); require.Zero(t, mp.CurrNB()) })
			input := newScope(Remote)
			input.NodeInfo = engine.Node{Addr: c.addr, Mcpu: 1}
			input.Proc = c.proc.NewNoContextChildProc(0)
			input.RootOp = projection.NewArgument()
			if tc.change != nil {
				tc.change(c, input)
			}
			childOp := input.RootOp
			dependencies := append([]*Scope(nil), input.PreScopes...)
			receivers := append([]*process.WaitRegister(nil), input.Proc.Reg.MergeReceivers...)
			inputs := []*Scope{input}
			if tc.multiple {
				other := newScope(Remote)
				other.NodeInfo = input.NodeInfo
				other.Proc = c.proc.NewNoContextChildProc(0)
				other.RootOp = projection.NewArgument()
				inputs = append(inputs, other)
			}
			node := &plan.Node{PreInsertUkCtx: &plan.PreInsertUkCtx{}}
			if !tc.ordinary {
				node.PreInsertUkCtx.OdkuActions = &plan.OdkuActionCtx{}
			}
			result := c.compilePreInsertUk(node, inputs)
			require.Len(t, result, 1)
			t.Cleanup(func() { ReleaseScopes(result) })
			arbiter, ok := result[0].RootOp.(*preinsertunique.PreInsertUnique)
			require.True(t, ok)
			require.Same(t, node.PreInsertUkCtx, arbiter.PreInsertCtx)
			require.Equal(t, !tc.ordinary, c.hasMergeOp)
			if tc.inline {
				require.Same(t, input, result[0])
				require.Same(t, childOp, arbiter.GetChildren(0))
				require.Equal(t, dependencies, result[0].PreScopes)
				require.Equal(t, receivers, result[0].Proc.Reg.MergeReceivers)
			} else {
				require.NotSame(t, input, result[0])
				require.Equal(t, Merge, result[0].Magic)
				require.Equal(t, 1, result[0].NodeInfo.Mcpu)
				require.Equal(t, inputs, result[0].PreScopes)
				require.Len(t, result[0].Proc.Reg.MergeReceivers, len(inputs))
				for i, s := range inputs {
					if s.IsEnd {
						require.Same(t, childOp, s.RootOp, "ended scopes retain their existing terminal operator")
					} else {
						require.Same(t, result[0].Proc.Reg.MergeReceivers[i], s.RootOp.(*connector.Connector).Reg)
					}
				}
			}
		})
	}
}

func TestPreparedGroupConcatFloorM4A(t *testing.T) {
	proc := testutil.NewProcess(t)
	limit := int64(4)
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return limit, nil })
	arg := group.NewArgument()
	defer arg.Release()
	arg.Aggs = []aggexec.AggFuncExecExpression{aggexec.MakeAggFunctionExpression(aggexec.AggIdOfGroupConcat, false, nil, aggexec.EncodeGroupConcatConfig(":", 100))}
	scopes := []*Scope{{RootOp: arg}}
	for _, tc := range []struct {
		session int64
		want    uint64
	}{{4, 100}, {150, 150}, {4, 150}} {
		limit = tc.session
		require.NoError(t, refreshGroupConcatMaxLen(scopes, proc, true, 0))
		require.Equal(t, aggexec.EncodeGroupConcatConfig(":", tc.want), arg.Aggs[0].GetExtraConfig())
	}
}

func TestIntegerAssignment15345ProjectionPlacement(t *testing.T) {
	for _, tc := range []struct {
		name, mode      string
		id              int32
		prepared, merge bool
	}{
		{"ignore in strict mode", "STRICT_TRANS_TABLES", function.CAST_IGNORE, false, true},
		{"non-strict assignment", "", function.CAST_ASSIGN, false, true},
		{"prepared assignment", "STRICT_TRANS_TABLES", function.CAST_ASSIGN, true, true},
		{"strict assignment", "STRICT_TRANS_TABLES", function.CAST_ASSIGN, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewMockCompile(t)
			c.addr = "cn1:6001"
			c.anal = &AnalyzeModule{curNodeIdx: 1, isFirst: true}
			c.SetIsPrepare(tc.prepared)
			c.proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return tc.mode, nil })
			name := "cast_assign"
			if tc.id == function.CAST_IGNORE {
				name = "cast_ignore"
			}
			node := &plan.Node{ProjectList: []*plan.Expr{{Typ: plan.Type{Id: int32(types.T_uint8)},
				Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{
					Obj: function.EncodeOverloadID(tc.id, 0), ObjName: name,
				}}},
			}}}
			scans := []*Scope{
				{Magic: Remote, Proc: c.proc, NodeInfo: engine.Node{Addr: "cn2:6001", Mcpu: 1}, RootOp: table_scan.NewArgument()},
				{Magic: Remote, Proc: c.proc, NodeInfo: engine.Node{Addr: "cn3:6001", Mcpu: 1}, RootOp: table_scan.NewArgument()},
			}
			out := c.compileProjection(node, scans)
			if !tc.merge {
				require.Len(t, out, 2)
				for _, s := range out {
					require.IsType(t, &table_scan.TableScan{}, s.RootOp)
				}
				return
			}
			require.Len(t, out, 1)
			require.True(t, c.scopesRunOnCoordinator(out))
			require.IsType(t, &projection.Projection{}, out[0].RootOp)
			require.IsType(t, &merge.Merge{}, out[0].RootOp.GetOperatorBase().GetChildren(0))
		})
	}
}
