// Copyright 2024 Matrix Origin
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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	ivfflatplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newIvfIncludeModeTestBuilder(t *testing.T) (*QueryBuilder, *BindContext, *plan.Node, int32, *MultiTableIndex) {
	baseMockCtx := NewMockCompilerContext(false)
	mockCtx := &customMockCompilerContext{
		MockCompilerContext: baseMockCtx,
		resolveVarFunc: func(varName string, isSystem, isGlobal bool) (interface{}, error) {
			switch varName {
			case "enable_vector_prefilter_by_default":
				return int8(0), nil
			case "ivf_threads_search":
				return int64(4), nil
			case "probe_limit":
				return int64(10), nil
			}
			return baseMockCtx.ResolveVariable(varName, isSystem, isGlobal)
		},
	}

	tableDef := &plan.TableDef{
		Name: "t_include_modes",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "embedding", Typ: plan.Type{Id: int32(types.T_array_float32)}},
			{Name: "title", Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: "category", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "note", Typ: plan.Type{Id: int32(types.T_varchar)}},
		},
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: "id",
			Names:       []string{"id"},
		},
		Name2ColIndex: map[string]int32{
			"id":        0,
			"embedding": 1,
			"title":     2,
			"category":  3,
			"note":      4,
		},
	}

	idxAlgoParams := `{"op_type":"` + metric.DistFuncOpTypes["l2_distance"] + `"}`
	includedColumns := []string{"title", "category"}
	multiTableIndex := &MultiTableIndex{
		IndexAlgo: catalog.MoIndexIvfFlatAlgo.ToString(),
		IndexDefs: map[string]*plan.IndexDef{
			catalog.SystemSI_IVFFLAT_TblType_Metadata: {
				IndexName:          "idx_include_modes",
				IndexAlgo:          catalog.MoIndexIvfFlatAlgo.ToString(),
				IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Metadata,
				IndexTableName:     "meta",
				IndexAlgoParams:    idxAlgoParams,
				Parts:              []string{"embedding"},
				IncludedColumns:    includedColumns,
			},
			catalog.SystemSI_IVFFLAT_TblType_Centroids: {
				IndexName:          "idx_include_modes",
				IndexAlgo:          catalog.MoIndexIvfFlatAlgo.ToString(),
				IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Centroids,
				IndexTableName:     "centroids",
				Parts:              []string{"embedding"},
				IndexAlgoParams:    idxAlgoParams,
				IncludedColumns:    includedColumns,
			},
			catalog.SystemSI_IVFFLAT_TblType_Entries: {
				IndexName:          "idx_include_modes",
				IndexAlgo:          catalog.MoIndexIvfFlatAlgo.ToString(),
				IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Entries,
				IndexTableName:     "entries",
				IndexAlgoParams:    idxAlgoParams,
				Parts:              []string{"embedding"},
				IncludedColumns:    includedColumns,
			},
		},
	}

	builder := NewQueryBuilder(plan.Query_SELECT, mockCtx, false, true)
	ctx := NewBindContext(builder, nil)
	scanNode := &plan.Node{
		NodeType:    plan.Node_TABLE_SCAN,
		TableDef:    tableDef,
		ObjRef:      &plan.ObjectRef{SchemaName: "db", ObjName: "t_include_modes"},
		BindingTags: []int32{builder.genNewBindTag()},
	}
	scanNodeID := builder.appendNode(scanNode, ctx)
	for int(scanNodeID) >= len(builder.ctxByNode) {
		builder.ctxByNode = append(builder.ctxByNode, ctx)
	}
	for i := 0; i < 20; i++ {
		builder.ctxByNode = append(builder.ctxByNode, ctx)
	}

	return builder, ctx, scanNode, scanNodeID, multiTableIndex
}

func newIvfIncludeModeVectorSortContext(scanNode *plan.Node, scanNodeID int32, mode string, projectColPoses ...int32) *vectorSortContext {
	scanTag := scanNode.BindingTags[0]
	projectList := make([]*plan.Expr, 0, len(projectColPoses))
	for _, colPos := range projectColPoses {
		colDef := scanNode.TableDef.Cols[colPos]
		projectList = append(projectList, &plan.Expr{
			Typ: colDef.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{RelPos: scanTag, ColPos: colPos, Name: colDef.Name},
			},
		})
	}

	float32Typ := plan.Type{Id: int32(types.T_array_float32)}
	distFnExpr := &plan.Function{
		Func: &ObjectRef{ObjName: "l2_distance"},
		Args: []*plan.Expr{
			{Typ: float32Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 1, Name: "embedding"}}},
			{Typ: float32Typ, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_VecVal{VecVal: "[1,1,1]"}}}},
		},
	}

	return &vectorSortContext{
		scanNode: scanNode,
		sortNode: &plan.Node{NodeType: plan.Node_SORT},
		projNode: &plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{scanNodeID},
			ProjectList: projectList,
		},
		distFnExpr:  distFnExpr,
		limit:       makePlan2Uint64ConstExprWithType(2),
		resultLimit: makePlan2Uint64ConstExprWithType(2),
		rankOption:  &plan.RankOption{Mode: mode},
	}
}

func setIvfIncludeModeTestPagination(vecCtx *vectorSortContext, limit, offset uint64) {
	vecCtx.limit = makePlan2Uint64ConstExprWithType(limit + offset)
	vecCtx.resultLimit = makePlan2Uint64ConstExprWithType(limit)
	vecCtx.resultOffset = makePlan2Uint64ConstExprWithType(offset)
	vecCtx.sortNode.Limit = makePlan2Uint64ConstExprWithType(limit)
	vecCtx.sortNode.Offset = makePlan2Uint64ConstExprWithType(offset)
}

func makeIvfIncludeModeIsNotNullFilter(scanNode *plan.Node, colPos int32) *plan.Expr {
	colDef := scanNode.TableDef.Cols[colPos]
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "is_not_null"},
			Args: []*plan.Expr{{
				Typ: colDef.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: scanNode.BindingTags[0],
					ColPos: colPos,
					Name:   colDef.Name,
				}},
			}},
		}},
	}
}

func findIvfTableFunctionNode(builder *QueryBuilder, nodeID int32) *plan.Node {
	if int(nodeID) >= len(builder.qry.Nodes) || builder.qry.Nodes[nodeID] == nil {
		return nil
	}
	node := builder.qry.Nodes[nodeID]
	if node.NodeType == plan.Node_FUNCTION_SCAN {
		return node
	}
	for _, childID := range node.Children {
		if found := findIvfTableFunctionNode(builder, childID); found != nil {
			return found
		}
	}
	return nil
}

func TestIvfOrdinarySortRequiresNullCoverage(t *testing.T) {
	for _, tc := range []struct {
		name         string
		notNull      bool
		predicateCol int32
		explicitRank bool
		wantIVF      bool
	}{
		{name: "nullable", predicateCol: -1, wantIVF: true},
		{name: "another column is not null", predicateCol: 4},
		{name: "embedding is not null", predicateCol: 1, wantIVF: true},
		{name: "not null schema", notNull: true, predicateCol: -1, wantIVF: true},
		{name: "explicit rank", predicateCol: -1, explicitRank: true, wantIVF: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, _, scan, scanID, index := newIvfIncludeModeTestBuilder(t)
			scan.TableDef.Cols[1].Typ.NotNullable = tc.notNull
			if tc.predicateCol >= 0 {
				scan.FilterList = []*plan.Expr{makeIvfIncludeModeIsNotNullFilter(scan, tc.predicateCol)}
			}
			vecCtx := newIvfIncludeModeVectorSortContext(scan, scanID, "pre", 0, 2)
			setIvfNullableOrderingTestLiteral(scan, vecCtx)
			if !tc.explicitRank {
				vecCtx.rankOption = nil
			}
			pluginContext, pluginIndex := toPlanplugin(vecCtx, index)
			applicable, err := builder.CanApplyIvfflat(pluginContext, pluginIndex)
			require.NoError(t, err)
			require.Equal(t, tc.wantIVF, applicable)

			_, err = builder.applyIndicesForSortUsingIvfflat(scanID, vecCtx, index, nil, nil)
			require.NoError(t, err)
			child := vecCtx.projNode.Children[0]
			tf := findIvfTableFunctionNode(builder, child)
			require.Equal(t, tc.wantIVF, tf != nil)
			if tf != nil {
				require.Equal(t, tc.name == "nullable", tf.ExtraOptions == ivfflatplan.GlobalPageCursor)
			}
			if tc.name == "nullable" {
				candidates := builder.qry.Nodes[builder.qry.Nodes[child].Children[0]]
				require.Equal(t, plan.Node_UNION_ALL, candidates.NodeType)
				nullScan := builder.qry.Nodes[builder.qry.Nodes[candidates.Children[1]].Children[0]]
				require.Equal(t, "isnull", nullScan.FilterList[0].GetF().Func.ObjName)
				require.Len(t, nullScan.BlockFilterList, 1)
				require.Equal(t, uint64(2), nullScan.Limit.GetLit().GetU64Val())
				require.Nil(t, nullScan.Offset)
			}
			if !tc.wantIVF {
				require.Equal(t, scanID, child)
			}
		})
	}
}

func setIvfNullableOrderingTestLiteral(scan *plan.Node, vc *vectorSortContext) {
	scan.TableDef.Cols[1].Typ.Width = 3
	vc.distFnExpr.Args[1].GetLit().Value = &plan.Literal_VecVal{VecVal: string(types.ArrayToBytes([]float32{1, 1, 1}))}
}

func TestIvfSearchPhysicalPrefixSurvivesOutputPruning(t *testing.T) {
	for pos, name := range []string{"pkid", "score", catalog.SystemSI_IVFFLAT_IncludeColPrefix + "title"} {
		t.Run(name, func(t *testing.T) {
			builder, ctx, scan, _, _ := newIvfIncludeModeTestBuilder(t)
			tag := builder.genNewBindTag()
			tf := &plan.Node{NodeType: plan.Node_FUNCTION_SCAN, BindingTags: []int32{tag}, TableDef: &plan.TableDef{
				TblFunc: &plan.TableFunction{Name: "ivf_search"},
				Cols:    buildIvfSearchColDefs([]string{"title", "note"}, scan.TableDef),
			}}
			id := builder.appendNode(tf, ctx)
			_, err := builder.remapAllColRefs(id, 0, map[[2]int32]int{{tag, int32(pos)}: 1}, nil, nil)
			require.NoError(t, err)
			require.Len(t, tf.TableDef.Cols, max(2, pos+1))
			require.Equal(t, "pkid", tf.TableDef.Cols[0].Name)
			require.Equal(t, "score", tf.TableDef.Cols[1].Name)
			require.Len(t, tf.ProjectList, 1)
			out := tf.ProjectList[0].GetCol()
			require.Equal(t, name, tf.TableDef.Cols[out.ColPos].Name)
		})
	}
}

func TestIvfNullableRowsStayOutsideNarrowingAndInsidePagination(t *testing.T) {
	for _, tc := range []struct {
		name      string
		columns   []int32
		wantFetch bool
	}{
		{"covered payload", []int32{0, 2}, false},
		{"noncovered payload", []int32{0, 4}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, _, scan, scanID, index := newIvfIncludeModeTestBuilder(t)
			vc := newIvfIncludeModeVectorSortContext(scan, scanID, "", tc.columns...)
			setIvfNullableOrderingTestLiteral(scan, vc)
			vc.rankOption = nil
			setIvfIncludeModeTestPagination(vc, 2, 3)
			_, err := builder.applyIndicesForSortUsingIvfflat(scanID, vc, index, nil, nil)
			require.NoError(t, err)
			sort := builder.qry.Nodes[vc.projNode.Children[0]]
			require.Equal(t, uint64(3), sort.Offset.GetLit().GetU64Val())
			root := builder.qry.Nodes[sort.Children[0]]
			if tc.wantFetch {
				require.Equal(t, plan.Node_JOIN, root.NodeType)
				root = builder.qry.Nodes[root.Children[1]]
			}
			require.Equal(t, plan.Node_UNION_ALL, root.NodeType)
			nullProject := builder.qry.Nodes[root.Children[1]]
			right := builder.qry.Nodes[nullProject.Children[0]]
			require.NotEqual(t, scan.BindingTags[0], right.BindingTags[0])
			require.Equal(t, right.BindingTags[0], right.FilterList[0].GetF().Args[0].GetCol().RelPos)
			require.True(t, nullProject.ProjectList[1].GetLit().Isnull)
			require.Equal(t, uint64(5), right.Limit.GetLit().GetU64Val())
			require.Nil(t, right.Offset)
			ReCalcNodeStats(right.NodeId, builder, false, true, true)
			require.Len(t, right.BlockFilterList, 1)
			require.Equal(t, root.BindingTags[0], sort.OrderBy[0].Expr.GetCol().RelPos)

			// Check before the optional join-locality pass: ordinary scans may
			// have their flags reset there, hiding an accidental query-wide pin.
			// Use explicit estimates, not GetExecType's missing-stats fallback.
			for _, node := range builder.qry.Nodes {
				if node.Stats == nil {
					node.Stats = DefaultMinimalStats()
				}
			}
			sort.Stats.BlockNum = int32(BlockThresholdForOneCN) + 1
			sort.Stats.Cost = float64(costThresholdForOneCN) + 1
			require.Equal(t, ExecTypeAP_MULTICN, GetExecType(builder.qry, false, false))
			require.Equal(t, ExecTypeAP_ONECN, GetExecType(builder.qry, true, false),
				"transaction-local DDL still prevents distributed execution")
		})
	}
}

func TestIvfNullableOrderingKeepsUnsafeInputsRelational(t *testing.T) {
	for _, change := range []string{"async", "historical", "subscription", "publisher", "temporary", "membership", "float-pk", "runtime-filter", "wrong-width", "inner-limit"} {
		t.Run(change, func(t *testing.T) {
			builder, _, scan, scanID, index := newIvfIncludeModeTestBuilder(t)
			vc := newIvfIncludeModeVectorSortContext(scan, scanID, "", 0)
			setIvfNullableOrderingTestLiteral(scan, vc)
			vc.rankOption = nil
			switch change {
			case "async":
				for _, def := range index.IndexDefs {
					def.IndexAlgoParams = `{"op_type":"vector_l2_ops","async":"true"}`
				}
			case "historical":
				scan.ScanSnapshot = &plan.Snapshot{}
			case "subscription":
				scan.ObjRef.SubscriptionName = "subscriber_alias"
			case "publisher":
				scan.ObjRef.PubInfo = &plan.PubInfo{TenantId: 7}
			case "temporary":
				scan.TableDef.IsTemporary = true
			case "membership":
				vc.hasMembership = true
			case "float-pk":
				scan.TableDef.Cols[0].Typ.Id = int32(types.T_float64)
			case "runtime-filter":
				scan.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{}}
			case "wrong-width":
				scan.TableDef.Cols[1].Typ.Width++
			case "inner-limit":
				scan.Limit = makePlan2Uint64ConstExprWithType(1)
			}
			ctx, err := builder.prepareIvfIndexContext(vc, index)
			require.NoError(t, err)
			require.Nil(t, ctx)
		})
	}
}

func TestIvfOrdinarySortBindsBothDistanceOperands(t *testing.T) {
	nullProbe := &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
	param := &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
	variable := &plan.Expr{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "needle"}}}
	runtimeLiteral := &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{
		Value: &plan.Literal_VecVal{VecVal: "[1,1,1]"},
		Src:   variable,
	}}}
	stableCast, err := makePlan2CastExpr(t.Context(), makePlan2StringConstExprWithType("[1,1,1]"),
		plan.Type{Id: int32(types.T_array_float32), Width: 3})
	require.NoError(t, err)
	require.Len(t, stableCast.GetF().GetArgs(), 2)
	require.NotNil(t, stableCast.GetF().Args[0].GetLit())
	runtimeCast := DeepCopyExpr(stableCast)
	runtimeCast.GetF().Args[0].GetLit().Src = variable
	for _, tc := range []struct {
		name         string
		probe        *plan.Expr
		otherBinding bool
		explicitRank bool
		wantIVF      bool
	}{
		{name: "non-null literal", wantIVF: true},
		{name: "typed NULL", probe: nullProbe},
		{name: "unbound parameter", probe: param},
		{name: "session variable", probe: variable},
		{name: "runtime-sourced literal", probe: runtimeLiteral},
		{name: "cast of a stable literal", probe: stableCast, wantIVF: true},
		{name: "cast of a runtime-sourced literal", probe: runtimeCast},
		{name: "explicit nprobe with a parameter", probe: param, explicitRank: true, wantIVF: true},
		{name: "same position on another input", otherBinding: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, _, scan, scanID, index := newIvfIncludeModeTestBuilder(t)
			scan.TableDef.Cols[1].Typ.NotNullable = true
			vc := newIvfIncludeModeVectorSortContext(scan, scanID, "", 0)
			vc.rankOption = nil
			if tc.explicitRank {
				vc.rankOption = &plan.RankOption{Nprobe: 1}
			}
			args := vc.distFnExpr.Args
			args[0].Typ = scan.TableDef.Cols[1].Typ
			if tc.probe != nil {
				args[1].Expr = DeepCopyExpr(tc.probe).Expr
			}
			if tc.otherBinding {
				args[0].GetCol().RelPos = builder.genNewBindTag()
			}
			// Exercise the commuted form and detect type changes as well as swaps.
			args[1].Typ.Width = 3
			args[0], args[1] = args[1], args[0]
			before := DeepCopyExprList(args)
			pluginCtx, pluginIndex := toPlanplugin(vc, index)
			applicable, err := builder.CanApplyIvfflat(pluginCtx, pluginIndex)
			require.NoError(t, err)
			require.Equal(t, tc.wantIVF, applicable)
			require.Equal(t, before, vc.distFnExpr.Args)

			_, err = builder.applyIndicesForSortUsingIvfflat(scanID, vc, index, nil, nil)
			require.NoError(t, err)
			require.Equal(t, tc.wantIVF, findIvfTableFunctionNode(builder, vc.projNode.Children[0]) != nil)
			require.Equal(t, before, vc.distFnExpr.Args)
		})
	}
}

func TestEnsureIvfIncludeSearchRoundLimitAtLeastK(t *testing.T) {
	k := makePlan2Uint64ConstExprWithType(5)
	require.Equal(t, uint64(5), ensureIvfIncludeSearchRoundLimitAtLeastK(0, k))
	require.Equal(t, uint64(5), ensureIvfIncludeSearchRoundLimitAtLeastK(3, k))
	require.Equal(t, uint64(7), ensureIvfIncludeSearchRoundLimitAtLeastK(7, k))
	require.Equal(t, uint64(0), ensureIvfIncludeSearchRoundLimitAtLeastK(0, nil))
}

func TestApplyIndicesForSortUsingIvfflat_PostModeDoesNotAutoUseIncludeOptimization(t *testing.T) {
	builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)

	scanTag := scanNode.BindingTags[0]
	scanNode.FilterList = []*plan.Expr{
		{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: ">="},
					Args: []*plan.Expr{
						{Typ: scanNode.TableDef.Cols[3].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 3, Name: "category"}}},
						MakePlan2Int32ConstExprWithType(20),
					},
				},
			},
		},
		{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: "="},
					Args: []*plan.Expr{
						{Typ: scanNode.TableDef.Cols[4].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 4, Name: "note"}}},
						makePlan2StringConstExprWithType("n2"),
					},
				},
			},
		},
	}

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "post", 0, 2, 4)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)
	joinNode := builder.qry.Nodes[sortNode.Children[0]]
	require.Equal(t, plan.Node_JOIN, joinNode.NodeType)

	tableFuncNode := findIvfTableFunctionNode(builder, sortNode.Children[0])
	require.NotNil(t, tableFuncNode)
	require.Equal(t, plan.Node_FUNCTION_SCAN, tableFuncNode.NodeType)
	require.Len(t, tableFuncNode.TableDef.Cols, 2)
	require.Equal(t, uint64(12), tableFuncNode.Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(12), tableFuncNode.IndexReaderParam.GetLimit().GetLit().GetU64Val())
	require.Len(t, tableFuncNode.TblFuncExprList, 2)

	require.Len(t, scanNode.FilterList, 2)
	require.Equal(t, "category", scanNode.FilterList[0].GetF().Args[0].GetCol().Name)
	require.Equal(t, "note", scanNode.FilterList[1].GetF().Args[0].GetCol().Name)
}

func TestApplyIndicesForSortUsingIvfflat_ElidesImpliedVectorNotNullOnlyForSyncPostMode(t *testing.T) {
	t.Run("sync post", func(t *testing.T) {
		builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
		scanNode.FilterList = []*plan.Expr{makeIvfIncludeModeIsNotNullFilter(scanNode, 1)}
		colRefCnt := map[[2]int32]int{{scanNode.BindingTags[0], 1}: 1}

		vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "post", 0, 2)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, colRefCnt, nil)
		require.NoError(t, err)

		require.Empty(t, scanNode.FilterList)
		require.Zero(t, colRefCnt[[2]int32{scanNode.BindingTags[0], 1}])
		tableFuncNode := findIvfTableFunctionNode(builder, vecCtx.projNode.Children[0])
		require.NotNil(t, tableFuncNode)
		require.Equal(t, uint64(2), tableFuncNode.Limit.GetLit().GetU64Val())
		require.False(t, tableFuncNode.Stats.GetForceOneCN())
	})

	t.Run("sync default post", func(t *testing.T) {
		builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
		scanNode.FilterList = []*plan.Expr{makeIvfIncludeModeIsNotNullFilter(scanNode, 1)}

		vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "", 0, 2)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
		require.NoError(t, err)

		require.Empty(t, scanNode.FilterList)
		tableFuncNode := findIvfTableFunctionNode(builder, vecCtx.projNode.Children[0])
		require.NotNil(t, tableFuncNode)
		require.Equal(t, uint64(2), tableFuncNode.Limit.GetLit().GetU64Val())
		require.False(t, tableFuncNode.Stats.GetForceOneCN())
	})

	t.Run("sync post keeps projected vector reference", func(t *testing.T) {
		builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
		scanNode.FilterList = []*plan.Expr{makeIvfIncludeModeIsNotNullFilter(scanNode, 1)}
		colRefCnt := map[[2]int32]int{{scanNode.BindingTags[0], 1}: 2}

		vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "post", 0, 1)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, colRefCnt, nil)
		require.NoError(t, err)

		require.Empty(t, scanNode.FilterList)
		require.Equal(t, 1, colRefCnt[[2]int32{scanNode.BindingTags[0], 1}])
	})

	t.Run("sync post keeps other residual filter", func(t *testing.T) {
		builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
		otherFilter := makeIvfIncludeModeIsNotNullFilter(scanNode, 4)
		colRefCnt := map[[2]int32]int{
			{scanNode.BindingTags[0], 1}: 1,
			{scanNode.BindingTags[0], 4}: 1,
		}
		scanNode.FilterList = []*plan.Expr{
			makeIvfIncludeModeIsNotNullFilter(scanNode, 1),
			otherFilter,
		}

		vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "post", 0, 2)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, colRefCnt, nil)
		require.NoError(t, err)

		require.Equal(t, []*plan.Expr{otherFilter}, scanNode.FilterList)
		require.Zero(t, colRefCnt[[2]int32{scanNode.BindingTags[0], 1}])
		require.Equal(t, 1, colRefCnt[[2]int32{scanNode.BindingTags[0], 4}])
		tableFuncNode := findIvfTableFunctionNode(builder, vecCtx.projNode.Children[0])
		require.NotNil(t, tableFuncNode)
		require.Equal(t, uint64(12), tableFuncNode.Limit.GetLit().GetU64Val())
		require.False(t, tableFuncNode.Stats.GetForceOneCN())
	})

	t.Run("async post", func(t *testing.T) {
		builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
		for _, indexDef := range multiTableIndex.IndexDefs {
			indexDef.IndexAlgoParams = `{"op_type":"vector_l2_ops","async":"true"}`
		}
		scanNode.FilterList = []*plan.Expr{makeIvfIncludeModeIsNotNullFilter(scanNode, 1)}
		colRefCnt := map[[2]int32]int{{scanNode.BindingTags[0], 1}: 1}

		vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "post", 0, 2)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, colRefCnt, nil)
		require.NoError(t, err)

		require.Len(t, scanNode.FilterList, 1)
		require.Equal(t, 1, colRefCnt[[2]int32{scanNode.BindingTags[0], 1}])
		tableFuncNode := findIvfTableFunctionNode(builder, vecCtx.projNode.Children[0])
		require.NotNil(t, tableFuncNode)
		require.Equal(t, uint64(12), tableFuncNode.Limit.GetLit().GetU64Val())
		require.True(t, tableFuncNode.Stats.GetForceOneCN())
	})

	t.Run("sync pre", func(t *testing.T) {
		builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
		scanNode.FilterList = []*plan.Expr{makeIvfIncludeModeIsNotNullFilter(scanNode, 1)}
		colRefCnt := map[[2]int32]int{{scanNode.BindingTags[0], 1}: 1}

		vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "pre", 0, 2)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, colRefCnt, nil)
		require.NoError(t, err)

		require.Len(t, scanNode.FilterList, 1)
		require.Equal(t, 1, colRefCnt[[2]int32{scanNode.BindingTags[0], 1}])
		tableFuncNode := findIvfTableFunctionNode(builder, vecCtx.projNode.Children[0])
		require.NotNil(t, tableFuncNode)
		require.Equal(t, uint64(2), tableFuncNode.Limit.GetLit().GetU64Val())
		require.True(t, tableFuncNode.Stats.GetForceOneCN())
	})
}

func TestIvfScalarPrefilterOwnsQualification(t *testing.T) {
	t.Run("ordinary residual preserves floating key identity", func(t *testing.T) {
		builder, _, scan, scanID, index := newIvfIncludeModeTestBuilder(t)
		scan.TableDef.Cols[0].Typ = plan.Type{Id: int32(types.T_float64)}
		scan.TableDef.Cols[1].Typ.NotNullable = true
		scan.FilterList = []*plan.Expr{makeCompositeUniqueInt32VecInFilterExpr(t, scan.BindingTags[0], 3, 10, 20)}
		ctx := newIvfIncludeModeVectorSortContext(scan, scanID, "", 0, 2)
		ctx.rankOption = nil
		root, err := builder.applyIndicesForSortUsingIvfflat(scanID, ctx, index, nil, nil)
		require.NoError(t, err)
		require.Equal(t, scanID, root)
		require.Nil(t, findIvfTableFunctionNode(builder, root))
	})
	for _, mode := range []string{"pre", "include", "post", "ordinary"} {
		t.Run(mode, func(t *testing.T) {
			builder, _, scan, scanID, index := newIvfIncludeModeTestBuilder(t)
			scan.TableDef.Cols[0].Typ = plan.Type{Id: int32(types.T_varchar), Width: 32}
			scan.ScanSnapshot = &plan.Snapshot{Tenant: &plan.SnapshotTenant{TenantID: 42}}
			draw, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "rand", nil)
			require.NoError(t, err)
			sample, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "<", []*plan.Expr{draw, MakePlan2Float64ConstExprWithType(0.5)})
			require.NoError(t, err)
			access := makeCompositeUniqueInt32VecInFilterExpr(t, scan.BindingTags[0], 3, 10, 20)
			scan.FilterList = []*plan.Expr{sample, access}
			ctx := newIvfIncludeModeVectorSortContext(scan, scanID, mode, 0, 2)
			if mode == "ordinary" {
				scan.TableDef.Cols[1].Typ.NotNullable = true
				ctx.rankOption = nil
			}
			_, err = builder.applyIndicesForSortUsingIvfflat(scanID, ctx, index, nil, nil)
			require.NoError(t, err)
			root := ctx.projNode.Children[0]
			search := findIvfTableFunctionNode(builder, root)
			require.NotNil(t, search)
			require.Len(t, search.TblFuncExprList, 2) // no predicate SQL in the entries search
			var owners []*plan.Node
			for id := range reachableVectorJoinNodeIDs(builder.qry, root) {
				node := builder.qry.Nodes[id]
				for _, filter := range node.FilterList {
					if exprCallsFunc(filter, "rand") {
						owners = append(owners, node)
					}
				}
			}
			require.Len(t, owners, 1)
			if mode == "post" {
				require.Same(t, scan, owners[0])
				require.Empty(t, search.RuntimeFilterProbeList)
				return
			}
			require.NotSame(t, scan, owners[0])
			require.Equal(t, []*plan.Expr{access}, scan.FilterList)
			require.Equal(t, scan.ScanSnapshot, owners[0].ScanSnapshot)
			require.Len(t, search.RuntimeFilterProbeList, 1)
			probe := search.RuntimeFilterProbeList[0]
			require.True(t, probe.UseMembershipFilter && probe.MustApply)
			builds := 0
			for id := range reachableVectorJoinNodeIDs(builder.qry, root) {
				for _, build := range builder.qry.Nodes[id].RuntimeFilterBuildList {
					if build.Tag == probe.Tag {
						require.True(t, build.UseMembershipFilter && build.MustApply)
						builds++
					}
				}
			}
			require.Equal(t, 1, builds)
		})
	}
}

func TestApplyIndicesForSortUsingIvfflat_IncludeModePartialPushdownKeepsResidualFilter(t *testing.T) {
	builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)

	scanTag := scanNode.BindingTags[0]
	scanNode.FilterList = []*plan.Expr{
		{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: ">="},
					Args: []*plan.Expr{
						{Typ: scanNode.TableDef.Cols[3].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 3, Name: "category"}}},
						MakePlan2Int32ConstExprWithType(20),
					},
				},
			},
		},
		{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: "="},
					Args: []*plan.Expr{
						{Typ: scanNode.TableDef.Cols[4].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 4, Name: "note"}}},
						makePlan2StringConstExprWithType("n2"),
					},
				},
			},
		},
	}

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "include", 0, 2, 4)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)
	joinNode := builder.qry.Nodes[sortNode.Children[0]]
	require.Equal(t, plan.Node_JOIN, joinNode.NodeType)

	tableFuncNode := findIvfTableFunctionNode(builder, sortNode.Children[0])
	require.NotNil(t, tableFuncNode)
	require.Equal(t, plan.Node_FUNCTION_SCAN, tableFuncNode.NodeType)
	require.Len(t, tableFuncNode.TableDef.Cols, 2)
	require.Equal(t, uint64(2), tableFuncNode.Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(2), tableFuncNode.IndexReaderParam.GetLimit().GetLit().GetU64Val())
	require.Len(t, tableFuncNode.TblFuncExprList, 5)
	assert.Contains(t, tableFuncNode.TblFuncExprList[2].GetLit().GetSval(), catalog.SystemSI_IVFFLAT_IncludeColPrefix+"category")
	assert.Equal(t, uint64(0), tableFuncNode.TblFuncExprList[3].GetLit().GetU64Val())
	assert.Equal(t, uint64(0), tableFuncNode.TblFuncExprList[4].GetLit().GetU64Val())
	require.Len(t, tableFuncNode.RuntimeFilterProbeList, 1)
	require.True(t, tableFuncNode.RuntimeFilterProbeList[0].UseMembershipFilter)
	require.True(t, tableFuncNode.Stats.GetForceOneCN())

	require.Len(t, scanNode.FilterList, 1)
	require.Equal(t, "note", scanNode.FilterList[0].GetF().Args[0].GetCol().Name)
}

func TestApplyIndicesForSortUsingIvfflat_IncludeModeResidualOnlyUsesSingleRoundPreFilter(t *testing.T) {
	builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)

	scanTag := scanNode.BindingTags[0]
	scanNode.FilterList = []*plan.Expr{
		{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: "="},
					Args: []*plan.Expr{
						{Typ: scanNode.TableDef.Cols[4].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 4, Name: "note"}}},
						makePlan2StringConstExprWithType("n2"),
					},
				},
			},
		},
	}

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "include", 0, 2, 4)
	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	tableFuncNode := findIvfTableFunctionNode(builder, vecCtx.projNode.Children[0])
	require.NotNil(t, tableFuncNode)
	require.Equal(t, uint64(2), tableFuncNode.Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(2), tableFuncNode.IndexReaderParam.GetLimit().GetLit().GetU64Val())
	require.Len(t, tableFuncNode.TblFuncExprList, 2)
	require.Len(t, tableFuncNode.RuntimeFilterProbeList, 1)
	require.True(t, tableFuncNode.RuntimeFilterProbeList[0].UseMembershipFilter)
	require.True(t, tableFuncNode.Stats.GetForceOneCN())
	require.Len(t, scanNode.FilterList, 1)
	require.Equal(t, "note", scanNode.FilterList[0].GetF().Args[0].GetCol().Name)
}

func TestApplyIndicesForSortUsingIvfflat_OldProtocolKeepsRelationalPlan(t *testing.T) {
	builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)

	scanTag := scanNode.BindingTags[0]
	scanNode.FilterList = []*plan.Expr{
		{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: "="},
				Args: []*plan.Expr{
					{Typ: scanNode.TableDef.Cols[4].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 4, Name: "note"}}},
					makePlan2StringConstExprWithType("n2"),
				},
			}},
		},
	}

	sid := builder.compCtx.GetProcess().GetService()
	rt := moruntime.ServiceRuntime(sid)
	original, hadOriginal := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	t.Cleanup(func() {
		if hadOriginal {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, original)
		} else {
			rt.SetGlobalVariables(
				moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion9)

	vecCtx := newIvfIncludeModeVectorSortContext(
		scanNode, scanNodeID, "include", 0, 2, 4)
	nodeCount := len(builder.qry.Nodes)
	gotNodeID, err := builder.applyIndicesForSortUsingIvfflat(
		scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)
	require.Equal(t, scanNodeID, gotNodeID)
	require.Len(t, builder.qry.Nodes, nodeCount)
	require.Len(t, scanNode.FilterList, 1)
	require.Equal(t, "note", scanNode.FilterList[0].GetF().Args[0].GetCol().Name)
}

func TestApplyIndicesForSortUsingIvfflat_PreModeDoesNotAutoUseIncludePushdown(t *testing.T) {
	builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)

	scanTag := scanNode.BindingTags[0]
	scanNode.FilterList = []*plan.Expr{
		{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: ">="},
					Args: []*plan.Expr{
						{Typ: scanNode.TableDef.Cols[3].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 3, Name: "category"}}},
						MakePlan2Int32ConstExprWithType(20),
					},
				},
			},
		},
	}

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "pre", 0, 2, 3)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)
	require.Equal(t, plan.Node_JOIN, builder.qry.Nodes[sortNode.Children[0]].NodeType)

	tableFuncNode := findIvfTableFunctionNode(builder, sortNode.Children[0])
	require.NotNil(t, tableFuncNode)
	require.Len(t, tableFuncNode.TableDef.Cols, 2)
	require.Equal(t, uint64(2), tableFuncNode.Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(2), tableFuncNode.IndexReaderParam.GetLimit().GetLit().GetU64Val())
	require.Len(t, tableFuncNode.TblFuncExprList, 2)
	require.Len(t, tableFuncNode.RuntimeFilterProbeList, 1)
	require.True(t, tableFuncNode.Stats.GetForceOneCN())
}

func TestApplyIndicesForSortUsingIvfflat_PreModeWithoutFiltersUsesCandidateWindow(t *testing.T) {
	builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "pre", 0, 2, 3)
	setIvfIncludeModeTestPagination(vecCtx, 2, 1)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)
	require.Equal(t, plan.Node_JOIN, builder.qry.Nodes[sortNode.Children[0]].NodeType)

	tableFuncNode := findIvfTableFunctionNode(builder, sortNode.Children[0])
	require.NotNil(t, tableFuncNode)
	require.Len(t, tableFuncNode.TableDef.Cols, 2)
	require.Equal(t, uint64(3), tableFuncNode.Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(3), tableFuncNode.IndexReaderParam.GetLimit().GetLit().GetU64Val())
	require.Len(t, tableFuncNode.TblFuncExprList, 2)
	require.Empty(t, tableFuncNode.RuntimeFilterProbeList)
	require.False(t, tableFuncNode.Stats.GetForceOneCN())
}

func TestApplyIndicesForSortUsingIvfflat_AsyncIndexForcesOneCN(t *testing.T) {
	builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
	for _, indexDef := range multiTableIndex.IndexDefs {
		indexDef.IndexAlgoParams = `{"op_type":"vector_l2_ops","async":"true"}`
	}

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "pre", 0, 2, 3)
	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	tableFuncNode := findIvfTableFunctionNode(builder, vecCtx.projNode.Children[0])
	require.NotNil(t, tableFuncNode)
	require.True(t, tableFuncNode.Stats.GetForceOneCN())
}

func TestApplyIndicesForSortUsingIvfflat_PreModeWithFiltersUsesCandidateWindow(t *testing.T) {
	builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)

	scanTag := scanNode.BindingTags[0]
	scanNode.FilterList = []*plan.Expr{
		{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: "="},
					Args: []*plan.Expr{
						{Typ: scanNode.TableDef.Cols[3].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 3, Name: "category"}}},
						MakePlan2Int32ConstExprWithType(20),
					},
				},
			},
		},
	}

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "pre", 0, 2, 3)
	setIvfIncludeModeTestPagination(vecCtx, 2, 1)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)
	require.Equal(t, plan.Node_JOIN, builder.qry.Nodes[sortNode.Children[0]].NodeType)

	tableFuncNode := findIvfTableFunctionNode(builder, sortNode.Children[0])
	require.NotNil(t, tableFuncNode)
	require.Len(t, tableFuncNode.TableDef.Cols, 2)
	require.Equal(t, uint64(3), tableFuncNode.Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(3), tableFuncNode.IndexReaderParam.GetLimit().GetLit().GetU64Val())
	require.Len(t, tableFuncNode.TblFuncExprList, 2)
	require.Len(t, tableFuncNode.RuntimeFilterProbeList, 1)
	require.True(t, tableFuncNode.Stats.GetForceOneCN())
}

func TestApplyIndicesForSortUsingIvfflat_IncludeModeWithoutMetadataFallsBackToPost(t *testing.T) {
	builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)

	idxAlgoParams := `{"op_type":"` + metric.DistFuncOpTypes["l2_distance"] + `"}`
	multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Metadata].IndexAlgoParams = idxAlgoParams
	multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Centroids].IndexAlgoParams = idxAlgoParams
	multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Entries].IndexAlgoParams = idxAlgoParams
	multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Metadata].IncludedColumns = nil
	multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Centroids].IncludedColumns = nil
	multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Entries].IncludedColumns = nil

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "include", 0, 2, 3)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)
	require.Equal(t, plan.Node_JOIN, builder.qry.Nodes[sortNode.Children[0]].NodeType)

	tableFuncNode := findIvfTableFunctionNode(builder, sortNode.Children[0])
	require.NotNil(t, tableFuncNode)
	require.Len(t, tableFuncNode.TableDef.Cols, 2)
	require.Equal(t, uint64(2), tableFuncNode.Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(2), tableFuncNode.IndexReaderParam.GetLimit().GetLit().GetU64Val())
	require.Len(t, tableFuncNode.TblFuncExprList, 5)
	assert.Empty(t, tableFuncNode.TblFuncExprList[2].GetLit().GetSval())
}

func TestApplyIndicesForSortUsingIvfflat_IncludeModeIndexOnlyPushdownOverfetchesFirstRound(t *testing.T) {
	builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)

	scanTag := scanNode.BindingTags[0]
	scanNode.FilterList = []*plan.Expr{
		{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: ">="},
					Args: []*plan.Expr{
						{Typ: scanNode.TableDef.Cols[3].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 3, Name: "category"}}},
						MakePlan2Int32ConstExprWithType(20),
					},
				},
			},
		},
	}

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "include", 0, 2, 3)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)

	tableFuncNode := builder.qry.Nodes[sortNode.Children[0]]
	require.Equal(t, plan.Node_FUNCTION_SCAN, tableFuncNode.NodeType)
	require.Equal(t, uint64(2), tableFuncNode.Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(2), tableFuncNode.IndexReaderParam.GetLimit().GetLit().GetU64Val())
	require.Len(t, tableFuncNode.TblFuncExprList, 5)
	assert.Contains(t, tableFuncNode.TblFuncExprList[2].GetLit().GetSval(), catalog.SystemSI_IVFFLAT_IncludeColPrefix+"category")
	assert.Equal(t, uint64(12), tableFuncNode.TblFuncExprList[3].GetLit().GetU64Val())
}

func TestApplyIndicesForSortUsingIvfflat_IncludeModePushdownRoundLimitUsesOffsetCompensatedK(t *testing.T) {
	builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)

	scanTag := scanNode.BindingTags[0]
	scanNode.FilterList = []*plan.Expr{
		{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: ">="},
					Args: []*plan.Expr{
						{Typ: scanNode.TableDef.Cols[3].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 3, Name: "category"}}},
						MakePlan2Int32ConstExprWithType(20),
					},
				},
			},
		},
	}

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "include", 0, 2, 3)
	setIvfIncludeModeTestPagination(vecCtx, 2, 3)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)

	tableFuncNode := builder.qry.Nodes[sortNode.Children[0]]
	require.Equal(t, plan.Node_FUNCTION_SCAN, tableFuncNode.NodeType)
	require.Equal(t, uint64(5), tableFuncNode.Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(5), tableFuncNode.IndexReaderParam.GetLimit().GetLit().GetU64Val())
	require.Len(t, tableFuncNode.TblFuncExprList, 5)
	assert.Contains(t, tableFuncNode.TblFuncExprList[2].GetLit().GetSval(), catalog.SystemSI_IVFFLAT_IncludeColPrefix+"category")
	assert.Equal(t, uint64(25), tableFuncNode.TblFuncExprList[3].GetLit().GetU64Val())
	assert.Equal(t, uint64(10), tableFuncNode.TblFuncExprList[4].GetLit().GetU64Val())
}

func TestApplyIndicesForSortUsingIvfflat_IncludeModeWithoutFiltersDoesNotDoubleCountOffset(t *testing.T) {
	builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "include", 0, 2, 3)
	setIvfIncludeModeTestPagination(vecCtx, 2, 3)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)

	tableFuncNode := builder.qry.Nodes[sortNode.Children[0]]
	require.Equal(t, plan.Node_FUNCTION_SCAN, tableFuncNode.NodeType)
	require.Equal(t, uint64(5), tableFuncNode.Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(5), tableFuncNode.IndexReaderParam.GetLimit().GetLit().GetU64Val())
	require.Len(t, tableFuncNode.TblFuncExprList, 5)
	assert.Empty(t, tableFuncNode.TblFuncExprList[2].GetLit().GetSval())
	assert.Equal(t, uint64(5), tableFuncNode.TblFuncExprList[3].GetLit().GetU64Val())
	assert.Equal(t, uint64(10), tableFuncNode.TblFuncExprList[4].GetLit().GetU64Val())
}

func TestSerializeFiltersToSQL_DoesNotPushMixedOR(t *testing.T) {
	_, _, scanNode, _, _ := newIvfIncludeModeTestBuilder(t)
	scanTag := scanNode.BindingTags[0]

	orExpr := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: "or"},
				Args: []*plan.Expr{
					{
						Typ: plan.Type{Id: int32(types.T_bool)},
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{ObjName: "="},
								Args: []*plan.Expr{
									{Typ: scanNode.TableDef.Cols[3].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 3, Name: "category"}}},
									MakePlan2Int32ConstExprWithType(20),
								},
							},
						},
					},
					{
						Typ: plan.Type{Id: int32(types.T_bool)},
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{ObjName: "="},
								Args: []*plan.Expr{
									{Typ: scanNode.TableDef.Cols[4].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 4, Name: "note"}}},
									makePlan2StringConstExprWithType("n2"),
								},
							},
						},
					},
				},
			},
		},
	}

	sql, pushdown, remaining, err := serializeFiltersToSQL([]*plan.Expr{orExpr}, scanNode, []string{"title", "category"}, 1, time.UTC)
	require.NoError(t, err)
	assert.Empty(t, sql)
	assert.Empty(t, pushdown)
	require.Len(t, remaining, 1)
}

func TestSerializeFiltersToSQL_FormatsFunctionsCastAndArithmetic(t *testing.T) {
	_, _, scanNode, _, _ := newIvfIncludeModeTestBuilder(t)
	scanTag := scanNode.BindingTags[0]

	lowerTitleFilter := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: "="},
				Args: []*plan.Expr{
					{
						Typ: plan.Type{Id: int32(types.T_varchar)},
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{ObjName: "lower"},
								Args: []*plan.Expr{
									{Typ: scanNode.TableDef.Cols[2].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 2, Name: "title"}}},
								},
							},
						},
					},
					makePlan2StringConstExprWithType("beta"),
				},
			},
		},
	}

	castCategoryFilter := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: ">="},
				Args: []*plan.Expr{
					{
						Typ: plan.Type{Id: int32(types.T_int64)},
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{ObjName: "cast"},
								Args: []*plan.Expr{
									{Typ: scanNode.TableDef.Cols[3].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 3, Name: "category"}}},
									{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
								},
							},
						},
					},
					makePlan2Int64ConstExprWithType(20),
				},
			},
		},
	}

	arithmeticFilter := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: ">="},
				Args: []*plan.Expr{
					{
						Typ: plan.Type{Id: int32(types.T_int32)},
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{ObjName: "+"},
								Args: []*plan.Expr{
									{Typ: scanNode.TableDef.Cols[3].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: 3, Name: "category"}}},
									MakePlan2Int32ConstExprWithType(1),
								},
							},
						},
					},
					MakePlan2Int32ConstExprWithType(21),
				},
			},
		},
	}

	sql, pushdown, remaining, err := serializeFiltersToSQL(
		[]*plan.Expr{lowerTitleFilter, castCategoryFilter, arithmeticFilter},
		scanNode,
		[]string{"title", "category"},
		1,
		time.UTC,
	)
	require.NoError(t, err)
	require.Len(t, pushdown, 3)
	assert.Empty(t, remaining)
	assert.Contains(t, sql, `lower(`)
	assert.Contains(t, sql, catalog.SystemSI_IVFFLAT_IncludeColPrefix+"title")
	assert.Contains(t, sql, `"beta"`)
	assert.Contains(t, sql, `cast(`)
	assert.Contains(t, sql, `as bigint`)
	assert.Contains(t, sql, catalog.SystemSI_IVFFLAT_IncludeColPrefix+"category")
	assert.Contains(t, sql, `+ 1`)
	assert.Contains(t, sql, `>= 21`)
}

func TestIvfLiteralToAST_QuotesStringSafely(t *testing.T) {
	cases := []struct {
		name string
		lit  *plan.Literal
		want string
	}{
		{
			name: "single quote and backslash",
			lit:  &plan.Literal{Value: &plan.Literal_Sval{Sval: `O'Reilly\docs`}},
			want: "\"O'Reilly\\\\\\\\docs\"",
		},
		{
			name: "empty string",
			lit:  &plan.Literal{Value: &plan.Literal_Sval{Sval: ""}},
			want: `""`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ast, err := ivfLiteralToAST(tc.lit, plan.Type{Id: int32(types.T_varchar)}, time.UTC)
			require.NoError(t, err)
			sql := tree.StringWithOpts(ast, dialect.MYSQL, tree.WithQuoteString(true))
			require.Equal(t, tc.want, sql)
		})
	}
}

func TestCanDoIndexOnlyScan_CompositePrimaryKeyIsConservative(t *testing.T) {
	tableDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: catalog.CPrimaryKeyColName,
			Names:       []string{"id1", "id2"},
		},
	}

	requiredCols := map[string]struct{}{
		"id1": {},
	}
	assert.False(t, canDoIndexOnlyScan(requiredCols, tableDef, []string{"title"}))
}
