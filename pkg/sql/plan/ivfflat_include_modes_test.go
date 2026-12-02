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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	ivfflatplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newIvfIncludeModeTestBuilder(t *testing.T) (*QueryBuilder, *BindContext, *plan.Node, int32, *MultiTableIndex) {
	baseMockCtx := NewMockCompilerContext(false, newPlanTestProcess(t))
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
	if node.NodeType == plan.Node_INDEX_SEARCH_SCAN {
		return node
	}
	for _, childID := range node.Children {
		if found := findIvfTableFunctionNode(builder, childID); found != nil {
			return found
		}
	}
	return nil
}

func TestIvfSyntheticJoinsUseStoredFloatPrimaryKeyIdentity(t *testing.T) {
	for _, tc := range []struct {
		pk   types.T
		mode string
	}{
		{types.T_float32, "pre"}, {types.T_float64, "pre"},
		{types.T_float64, "post"}, {types.T_int64, "pre"},
	} {
		t.Run(tc.pk.String()+"/"+tc.mode, func(t *testing.T) {
			ctx := newVectorJoinMockCtx(t)
			table := newVectorJoinTableDef(false, true)
			table.Name, table.TblId = "ivf_key_identity", 901
			table.Cols[0].Typ = plan.Type{Id: int32(tc.pk), NotNullable: true}
			table.Cols[1].Typ.Width = 2
			table.Cols = append(table.Cols, &plan.ColDef{Name: "note", Typ: plan.Type{Id: int32(types.T_int32)}})
			table.Name2ColIndex["note"] = 2
			for _, def := range newVectorJoinIvfIndex().IndexDefs {
				def.TableExist = true
				table.Indexes = append(table.Indexes, def)
				ctx.tables[def.IndexTableName] = &plan.TableDef{Name: def.IndexTableName, TblId: uint64(910 + len(table.Indexes))}
				ctx.objects[def.IndexTableName] = &plan.ObjectRef{SchemaName: "tpch", ObjName: def.IndexTableName}
			}
			ctx.tables[table.Name] = table
			ctx.objects[table.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: table.Name, Obj: int64(table.TblId)}
			stmts, err := mysql.Parse(ctx.GetContext(), "select id, note from ivf_key_identity where note > 0 "+
				"order by l2_distance(v,'[0,0]') limit 2 offset 1 by rank with option 'mode="+tc.mode+"'", 1)
			require.NoError(t, err)
			require.Len(t, stmts, 1)
			defer stmts[0].Free()
			p, err := BuildPlan(ctx, stmts[0], false, nil)
			require.NoError(t, err)
			query := p.GetQuery()
			search := findNodeUnder(query, query.Steps[0], plan.Node_INDEX_SEARCH_SCAN)
			require.NotNil(t, search)
			require.Equal(t, int32(tc.pk), search.TableDef.Cols[0].Typ.Id, "the reader still outputs the original PK type")
			require.Equal(t, uint64(3), search.IndexSearchScan.CandidateLimit.GetLit().GetU64Val())
			outer := findNodeUnder(query, query.Steps[0], plan.Node_JOIN)
			require.NotNil(t, outer)
			require.Equal(t, plan.Node_INNER, outer.JoinType)
			serialized := tc.pk != types.T_int64
			checkKey := func(expr *plan.Expr) {
				if !serialized {
					require.NotNil(t, expr.GetCol())
					require.Equal(t, int32(tc.pk), expr.Typ.Id)
					return
				}
				require.Equal(t, function.SerialFunctionName, expr.GetF().GetFunc().GetObjName())
				require.Equal(t, int32(types.T_varchar), expr.Typ.Id)
				require.Equal(t, types.CharsetBinary, uint8(expr.Typ.Charset))
				require.Equal(t, int32(tc.pk), expr.GetF().Args[0].Typ.Id)
			}
			require.Len(t, outer.OnList, 1)
			for _, arg := range outer.OnList[0].GetF().Args {
				checkKey(arg)
			}
			if serialized {
				require.Empty(t, outer.RuntimeFilterBuildList, "a numeric scan filter would operate in the wrong key domain")
			}
			if tc.mode == "post" {
				require.Empty(t, search.RuntimeFilterProbeList)
				return
			}
			semi := findReachableSemiJoin(query, query.Steps[0])
			require.NotNil(t, semi)
			require.Len(t, semi.RuntimeFilterBuildList, 1)
			require.Len(t, search.RuntimeFilterProbeList, 1)
			build, probe := semi.RuntimeFilterBuildList[0], search.RuntimeFilterProbeList[0]
			require.True(t, build.MustApply && probe.MustApply && build.UseMembershipFilter && probe.UseMembershipFilter)
			require.Equal(t, build.Tag, probe.Tag)
			require.Equal(t, build.Expr.Typ.Id, probe.Expr.Typ.Id)
			checkKey(probe.Expr)
			require.Equal(t, probe.Expr.Typ.Id, semi.OnList[0].GetF().Args[0].Typ.Id)
			require.Equal(t, probe.Expr.Typ.Id, semi.OnList[0].GetF().Args[1].Typ.Id)
		})
	}
}

func TestApplyIndicesForSortUsingIvfflat_PostModeBuildsEmptyFallback(t *testing.T) {
	builder, ctx, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
	for _, def := range multiTableIndex.IndexDefs {
		scanNode.TableDef.Indexes = append(scanNode.TableDef.Indexes, def)
	}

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
	vecCtx.providerNodeID = -1
	sortExpr := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_float64)},
		Expr: &plan.Expr_F{F: vecCtx.distFnExpr},
	}
	sortID := builder.appendNode(&plan.Node{
		NodeType:   plan.Node_SORT,
		Children:   []int32{scanNodeID},
		OrderBy:    []*plan.OrderBySpec{{Expr: sortExpr}},
		Limit:      DeepCopyExpr(vecCtx.limit),
		RankOption: DeepCopyRankOption(vecCtx.rankOption),
	}, ctx)
	projectID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{sortID},
		ProjectList: vecCtx.projNode.ProjectList,
	}, ctx)
	vecCtx.projNode = builder.qry.Nodes[projectID]
	vecCtx.sortNode = builder.qry.Nodes[sortID]
	vecCtx.orderExpr = sortExpr
	vecCtx.limit = builder.qry.Nodes[sortID].Limit
	vecCtx.resultLimit = builder.qry.Nodes[sortID].Limit

	root, err := builder.applyIndicesForSortUsingIvfflat(projectID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	adaptive := builder.qry.Nodes[root]
	require.Equal(t, plan.Node_ADAPTIVE_TOP, adaptive.NodeType)
	require.True(t, adaptive.GetAdaptiveTopFallbackOnEmpty())
	require.Len(t, adaptive.Children, 2)

	postRoot := adaptive.Children[0]
	tableFuncNode := findIvfTableFunctionNode(builder, postRoot)
	require.NotNil(t, tableFuncNode)
	require.Equal(t, plan.Node_INDEX_SEARCH_SCAN, tableFuncNode.NodeType)
	require.Len(t, tableFuncNode.TableDef.Cols, 2)
	require.Equal(t, uint64(2), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.True(t, tableFuncNode.IndexSearchScan.GetPostFilterOverFetch())
	require.Empty(t, tableFuncNode.IndexSearchScan.PreFilters)
	require.Zero(t, testAlgoExpr(tableFuncNode.IndexSearchScan, ivfflatplan.FirstRoundLimitExpr))
	require.Zero(t, testIvfScanOptions(t, tableFuncNode.IndexSearchScan).BucketExpandStep)

	require.Len(t, scanNode.FilterList, 2)
	require.Equal(t, "category", scanNode.FilterList[0].GetF().Args[0].GetCol().Name)
	require.Equal(t, "note", scanNode.FilterList[1].GetF().Args[0].GetCol().Name)
}

func TestRemoveIvfCandidateImpliedNotNullFilterIsNarrow(t *testing.T) {
	_, _, scanNode, _, _ := newIvfIncludeModeTestBuilder(t)
	scanTag := scanNode.BindingTags[0]
	boolType := Type{Id: int32(types.T_bool)}

	direct := makeIvfHelperFnExpr(
		"is_not_null", boolType,
		makeIvfHelperColExpr(scanTag, 1, scanNode.TableDef),
	)
	directAlias := makeIvfHelperFnExpr(
		"isnotnull", boolType,
		makeIvfHelperColExpr(scanTag, 1, scanNode.TableDef),
	)
	otherColumn := makeIvfHelperFnExpr(
		"is_not_null", boolType,
		makeIvfHelperColExpr(scanTag, 4, scanNode.TableDef),
	)
	isNull := makeIvfHelperFnExpr(
		"is_null", boolType,
		makeIvfHelperColExpr(scanTag, 1, scanNode.TableDef),
	)
	wrappedVector := makeIvfHelperFnExpr(
		"is_not_null", boolType,
		makeIvfHelperFnExpr(
			"cast",
			scanNode.TableDef.Cols[1].Typ,
			makeIvfHelperColExpr(scanTag, 1, scanNode.TableDef),
		),
	)

	remaining, removed := removeIvfCandidateImpliedNotNullFilter(
		[]*Expr{direct, otherColumn, nil, directAlias, isNull, wrappedVector},
		scanTag,
		1,
	)
	require.Equal(t, []*Expr{otherColumn, nil, isNull, wrappedVector}, remaining)
	require.Equal(t, []*Expr{direct, directAlias}, removed)
}

func TestApplyIndicesForSortUsingIvfflat_ElidesImpliedVectorNotNullOnlyForSyncPostMode(t *testing.T) {
	t.Run("sync post", func(t *testing.T) {
		builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
		scanTag := scanNode.BindingTags[0]
		scanNode.FilterList = []*plan.Expr{makeIvfIncludeModeIsNotNullFilter(scanNode, 1)}
		colRefCnt := map[[2]int32]int{{scanTag, 1}: 1}

		vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "post", 0, 2)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, colRefCnt, nil)
		require.NoError(t, err)

		require.Empty(t, scanNode.FilterList)
		require.Zero(t, colRefCnt[[2]int32{scanTag, 1}])
	})

	t.Run("sync default post", func(t *testing.T) {
		builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
		scanNode.FilterList = []*plan.Expr{makeIvfIncludeModeIsNotNullFilter(scanNode, 1)}

		vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "", 0, 2)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
		require.NoError(t, err)

		require.Empty(t, scanNode.FilterList)
	})

	t.Run("sync post keeps projected vector reference", func(t *testing.T) {
		builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
		scanTag := scanNode.BindingTags[0]
		scanNode.FilterList = []*plan.Expr{makeIvfIncludeModeIsNotNullFilter(scanNode, 1)}
		colRefCnt := map[[2]int32]int{{scanTag, 1}: 2}

		vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "post", 0, 1)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, colRefCnt, nil)
		require.NoError(t, err)

		require.Empty(t, scanNode.FilterList)
		require.Equal(t, 1, colRefCnt[[2]int32{scanTag, 1}])
	})

	t.Run("sync post keeps other residual filter", func(t *testing.T) {
		builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
		scanTag := scanNode.BindingTags[0]
		otherFilter := makeIvfIncludeModeIsNotNullFilter(scanNode, 4)
		colRefCnt := map[[2]int32]int{
			{scanTag, 1}: 1,
			{scanTag, 4}: 1,
		}
		scanNode.FilterList = []*plan.Expr{
			makeIvfIncludeModeIsNotNullFilter(scanNode, 1),
			otherFilter,
		}

		vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "post", 0, 2)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, colRefCnt, nil)
		require.NoError(t, err)

		require.Equal(t, []*plan.Expr{otherFilter}, scanNode.FilterList)
		require.Zero(t, colRefCnt[[2]int32{scanTag, 1}])
		require.Equal(t, 1, colRefCnt[[2]int32{scanTag, 4}])
	})

	t.Run("async post", func(t *testing.T) {
		builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
		for _, indexDef := range multiTableIndex.IndexDefs {
			indexDef.IndexAlgoParams = `{"op_type":"vector_l2_ops","async":"true"}`
		}
		scanTag := scanNode.BindingTags[0]
		scanNode.FilterList = []*plan.Expr{makeIvfIncludeModeIsNotNullFilter(scanNode, 1)}
		colRefCnt := map[[2]int32]int{{scanTag, 1}: 1}

		vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "post", 0, 2)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, colRefCnt, nil)
		require.NoError(t, err)

		require.Len(t, scanNode.FilterList, 1)
		require.Equal(t, 1, colRefCnt[[2]int32{scanTag, 1}])
	})

	t.Run("sync pre", func(t *testing.T) {
		builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
		scanTag := scanNode.BindingTags[0]
		scanNode.FilterList = []*plan.Expr{makeIvfIncludeModeIsNotNullFilter(scanNode, 1)}
		colRefCnt := map[[2]int32]int{{scanTag, 1}: 1}

		vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "pre", 0, 2)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, colRefCnt, nil)
		require.NoError(t, err)

		require.Len(t, scanNode.FilterList, 1)
		require.Equal(t, 1, colRefCnt[[2]int32{scanTag, 1}])
	})
}

// The membership producer scan applies the filters of the index search too, so the
// membership key set holds only rows that pass every filter.
func TestApplyIndicesForSortUsingIvfflat_MembershipProducerAppliesIndexFilters(t *testing.T) {
	for _, mode := range []string{"pre", "iterative"} {
		t.Run(mode, func(t *testing.T) {
			builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
			scanTag := scanNode.BindingTags[0]
			filter := func(colPos int32, name, fn string, val *plan.Expr) *plan.Expr {
				return &plan.Expr{
					Typ: plan.Type{Id: int32(types.T_bool)},
					Expr: &plan.Expr_F{F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: fn},
						Args: []*plan.Expr{
							{Typ: scanNode.TableDef.Cols[colPos].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: colPos, Name: name}}},
							val,
						},
					}},
				}
			}
			scanNode.FilterList = []*plan.Expr{
				filter(3, "category", ">=", MakePlan2Int32ConstExprWithType(20)),
				filter(0, "id", ">", MakePlan2Int64ConstExprWithType(7)),
				filter(4, "note", "=", makePlan2StringConstExprWithType("n2")),
			}

			vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, mode, 0, 2, 4)
			_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
			require.NoError(t, err)

			tableFuncNode := findIvfTableFunctionNode(builder, builder.qry.Nodes[vecCtx.projNode.Children[0]].Children[0])
			require.NotNil(t, tableFuncNode)
			require.Len(t, tableFuncNode.IndexSearchScan.PreFilters, 2)
			require.Len(t, tableFuncNode.RuntimeFilterProbeList, 1)

			// the row-fetch scan keeps the residual filter only
			require.Len(t, scanNode.FilterList, 1)
			require.Equal(t, "note", scanNode.FilterList[0].GetF().Args[0].GetCol().Name)

			var producers [][]string
			for _, node := range builder.qry.Nodes {
				if node == nil || node.NodeType != plan.Node_TABLE_SCAN || node.NodeId == scanNode.NodeId {
					continue
				}
				var names []string
				for _, expr := range node.FilterList {
					col := expr.GetF().Args[0].GetCol()
					require.Equal(t, node.BindingTags[0], col.RelPos, "producer filters are bound to the copied scan")
					names = append(names, col.Name)
				}
				producers = append(producers, names)
			}
			require.Len(t, producers, 1)
			require.ElementsMatch(t, []string{"category", "id", "note"}, producers[0])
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

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "iterative", 0, 2, 4)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)
	joinNode := builder.qry.Nodes[sortNode.Children[0]]
	require.Equal(t, plan.Node_JOIN, joinNode.NodeType)

	tableFuncNode := findIvfTableFunctionNode(builder, sortNode.Children[0])
	require.NotNil(t, tableFuncNode)
	require.Equal(t, plan.Node_INDEX_SEARCH_SCAN, tableFuncNode.NodeType)
	require.Len(t, tableFuncNode.TableDef.Cols, 2)
	require.Equal(t, uint64(2), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.Equal(t, uint64(2), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.True(t, tableFuncNode.IndexSearchScan.GetPostFilterOverFetch())
	require.Len(t, tableFuncNode.IndexSearchScan.PreFilters, 1)
	assert.Equal(t, int32(5), tableFuncNode.IndexSearchScan.PreFilters[0].GetF().Args[0].GetCol().ColPos)
	assert.Equal(t, catalog.SystemSI_IVFFLAT_IncludeColPrefix+"category", tableFuncNode.IndexSearchScan.PreFilters[0].GetF().Args[0].GetCol().Name)
	assert.Zero(t, testAlgoExpr(tableFuncNode.IndexSearchScan, ivfflatplan.FirstRoundLimitExpr))
	assert.Zero(t, testIvfScanOptions(t, tableFuncNode.IndexSearchScan).BucketExpandStep)
	require.Len(t, tableFuncNode.RuntimeFilterProbeList, 1)
	require.True(t, tableFuncNode.RuntimeFilterProbeList[0].UseMembershipFilter)
	require.True(t, tableFuncNode.Stats.GetForceOneCN())
	for _, node := range builder.qry.Nodes {
		if node != nil && len(node.RuntimeFilterBuildList) > 0 {
			require.Equal(t, plan.Node_SEMI, node.JoinType)
		}
	}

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

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "iterative", 0, 2, 4)
	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	tableFuncNode := findIvfTableFunctionNode(builder, vecCtx.projNode.Children[0])
	require.NotNil(t, tableFuncNode)
	require.Equal(t, uint64(2), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.Equal(t, uint64(2), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.True(t, tableFuncNode.IndexSearchScan.GetPostFilterOverFetch())
	require.Empty(t, tableFuncNode.IndexSearchScan.PreFilters)
	require.Zero(t, testAlgoExpr(tableFuncNode.IndexSearchScan, ivfflatplan.FirstRoundLimitExpr))
	require.Len(t, tableFuncNode.RuntimeFilterProbeList, 1)
	require.True(t, tableFuncNode.RuntimeFilterProbeList[0].UseMembershipFilter)
	require.True(t, tableFuncNode.Stats.GetForceOneCN())
	require.Len(t, scanNode.FilterList, 1)
	require.Equal(t, "note", scanNode.FilterList[0].GetF().Args[0].GetCol().Name)
}

func TestApplyIndicesForSortUsingIvfflat_ProtocolVersionDoesNotGateScan(t *testing.T) {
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
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion10)

	vecCtx := newIvfIncludeModeVectorSortContext(
		scanNode, scanNodeID, "iterative", 0, 2, 4)
	gotNodeID, err := builder.applyIndicesForSortUsingIvfflat(
		scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)
	require.Equal(t, scanNodeID, gotNodeID)
	require.NotNil(t, findIvfTableFunctionNode(builder, vecCtx.projNode.Children[0]))
	require.Len(t, scanNode.FilterList, 1)
	require.Equal(t, "note", scanNode.FilterList[0].GetF().Args[0].GetCol().Name)
}

func TestApplyIndicesForSortUsingIvfflat_PreModeUsesIncludePushdown(t *testing.T) {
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
	// the INCLUDE columns cover the filter and the projection: an index-only scan
	tableFuncNode := builder.qry.Nodes[sortNode.Children[0]]
	require.Equal(t, plan.Node_INDEX_SEARCH_SCAN, tableFuncNode.NodeType)
	require.Equal(t, uint64(2), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.False(t, tableFuncNode.IndexSearchScan.GetPostFilterOverFetch())
	require.Len(t, tableFuncNode.IndexSearchScan.PreFilters, 1)
	require.Equal(t, catalog.SystemSI_IVFFLAT_IncludeColPrefix+"category", tableFuncNode.IndexSearchScan.PreFilters[0].GetF().Args[0].GetCol().Name)
	require.Empty(t, tableFuncNode.RuntimeFilterProbeList)
	require.Empty(t, scanNode.FilterList)
	require.False(t, testIvfScanOptions(t, tableFuncNode.IndexSearchScan).Iterative)
	require.True(t, testIvfScanOptions(t, tableFuncNode.IndexSearchScan).ExpandShortPage)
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
	// the INCLUDE columns cover the projection: an index-only scan
	tableFuncNode := builder.qry.Nodes[sortNode.Children[0]]
	require.Equal(t, plan.Node_INDEX_SEARCH_SCAN, tableFuncNode.NodeType)
	require.Equal(t, uint64(3), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.False(t, tableFuncNode.IndexSearchScan.GetPostFilterOverFetch())
	require.Empty(t, tableFuncNode.IndexSearchScan.PreFilters)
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
	// note is not an INCLUDE column: the filter reaches the search through membership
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
	require.Equal(t, uint64(3), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.Equal(t, uint64(3), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.True(t, tableFuncNode.IndexSearchScan.GetPostFilterOverFetch())
	require.Empty(t, tableFuncNode.IndexSearchScan.PreFilters)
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

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "iterative", 0, 2, 3)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)
	require.Equal(t, plan.Node_JOIN, builder.qry.Nodes[sortNode.Children[0]].NodeType)

	tableFuncNode := findIvfTableFunctionNode(builder, sortNode.Children[0])
	require.NotNil(t, tableFuncNode)
	require.Len(t, tableFuncNode.TableDef.Cols, 2)
	require.Equal(t, uint64(2), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.Equal(t, uint64(2), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.Empty(t, tableFuncNode.IndexSearchScan.PreFilters)
}

func TestApplyIndicesForSortUsingIvfflat_IncludeModeIndexOnlyPushdownWidens(t *testing.T) {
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

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "iterative", 0, 2, 3)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)

	tableFuncNode := builder.qry.Nodes[sortNode.Children[0]]
	require.Equal(t, plan.Node_INDEX_SEARCH_SCAN, tableFuncNode.NodeType)
	require.Equal(t, uint64(2), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.Equal(t, uint64(2), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.Len(t, tableFuncNode.IndexSearchScan.PreFilters, 1)
	assert.Zero(t, testAlgoExpr(tableFuncNode.IndexSearchScan, ivfflatplan.FirstRoundLimitExpr))
	assert.Equal(t, uint32(10), testIvfScanOptions(t, tableFuncNode.IndexSearchScan).BucketExpandStep)
}

func TestApplyIndicesForSortUsingIvfflat_IncludeModePushdownCandidateLimitIncludesOffset(t *testing.T) {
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

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "iterative", 0, 2, 3)
	setIvfIncludeModeTestPagination(vecCtx, 2, 3)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)

	tableFuncNode := builder.qry.Nodes[sortNode.Children[0]]
	require.Equal(t, plan.Node_INDEX_SEARCH_SCAN, tableFuncNode.NodeType)
	require.Equal(t, uint64(5), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.Equal(t, uint64(5), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.Len(t, tableFuncNode.IndexSearchScan.PreFilters, 1)
	assert.Zero(t, testAlgoExpr(tableFuncNode.IndexSearchScan, ivfflatplan.FirstRoundLimitExpr))
	assert.Equal(t, uint32(10), testIvfScanOptions(t, tableFuncNode.IndexSearchScan).BucketExpandStep)
}

func TestApplyIndicesForSortUsingIvfflat_IncludeModeWithoutFiltersDoesNotDoubleCountOffset(t *testing.T) {
	builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)

	vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, "iterative", 0, 2, 3)
	setIvfIncludeModeTestPagination(vecCtx, 2, 3)

	_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
	require.Equal(t, plan.Node_SORT, sortNode.NodeType)

	tableFuncNode := builder.qry.Nodes[sortNode.Children[0]]
	require.Equal(t, plan.Node_INDEX_SEARCH_SCAN, tableFuncNode.NodeType)
	require.Equal(t, uint64(5), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.Equal(t, uint64(5), tableFuncNode.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val())
	require.Empty(t, tableFuncNode.IndexSearchScan.PreFilters)
	assert.Zero(t, testAlgoExpr(tableFuncNode.IndexSearchScan, ivfflatplan.FirstRoundLimitExpr))
	assert.Equal(t, uint32(10), testIvfScanOptions(t, tableFuncNode.IndexSearchScan).BucketExpandStep)
}

func TestApplyIndicesForSortUsingIvfflat_PreMatchesIterativeIndexFilters(t *testing.T) {
	type shape struct {
		root            plan.Node_NodeType
		preFilters      int
		runtimeFilters  int
		postOverFetch   bool
		opts            ivfflatplan.ScanOptions
		candidateLimit  uint64
		residualFilters int
	}
	build := func(mode string, covered bool) shape {
		builder, _, scanNode, scanNodeID, multiTableIndex := newIvfIncludeModeTestBuilder(t)
		scanTag := scanNode.BindingTags[0]
		col, name, val := int32(4), "note", makePlan2StringConstExprWithType("n2")
		if covered {
			col, name, val = 3, "category", MakePlan2Int32ConstExprWithType(20)
		}
		scanNode.FilterList = []*plan.Expr{{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: "="},
				Args: []*plan.Expr{
					{Typ: scanNode.TableDef.Cols[col].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: col, Name: name}}},
					val,
				},
			}},
		}}
		vecCtx := newIvfIncludeModeVectorSortContext(scanNode, scanNodeID, mode, 0, 2, 3)
		_, err := builder.applyIndicesForSortUsingIvfflat(scanNodeID, vecCtx, multiTableIndex, nil, nil)
		require.NoError(t, err)
		sortNode := builder.qry.Nodes[vecCtx.projNode.Children[0]]
		tf := findIvfTableFunctionNode(builder, sortNode.Children[0])
		require.NotNil(t, tf)
		return shape{
			root:            builder.qry.Nodes[sortNode.Children[0]].NodeType,
			preFilters:      len(tf.IndexSearchScan.PreFilters),
			runtimeFilters:  len(tf.RuntimeFilterProbeList),
			postOverFetch:   tf.IndexSearchScan.GetPostFilterOverFetch(),
			opts:            testIvfScanOptions(t, tf.IndexSearchScan),
			candidateLimit:  tf.IndexSearchScan.GetCandidateLimit().GetLit().GetU64Val(),
			residualFilters: len(scanNode.FilterList),
		}
	}
	for _, covered := range []bool{true, false} {
		iterative := build("iterative", covered)
		require.True(t, iterative.opts.Iterative)
		pre := build("pre", covered)
		require.False(t, pre.opts.Iterative)
		require.Zero(t, pre.opts.BucketExpandStep)
		require.True(t, pre.opts.ExpandShortPage)
		require.Equal(t, iterative.preFilters, pre.preFilters, "pre uses INCLUDE columns as iterative, covered=%v", covered)
	}
}
