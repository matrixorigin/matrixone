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
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/util/gpumode"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ============================================================================
// Tests for prepareIvfIndexContext
// ============================================================================

func TestIvfOrdinaryNullableColumnPlan(t *testing.T) {
	const query = "select id from equi_chunks%s order by l2_distance(v,%s) limit 2%s"
	for _, tc := range []struct {
		name, source, probe, hint string
		indexed                   bool
	}{
		{"literal", "", "'[0,0]'", "", true},
		{"force", "", "'[0,0]'", " by rank with option 'mode=force'", false},
		{"null_probe", "", "cast(null as vecf32(2))", "", false},
		{"wrong_width", "", "'[0,0,0]'", "", false},
		{"historical", " {MO_TS = 1}", "'[0,0]'", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := equiVectorPlanFixture(t, fmt.Sprintf(query, tc.source, tc.probe, tc.hint), false, false, func(ctx *customMockCompilerContext) {
				ctx.tables["equi_chunks"].Cols[1].Typ.NotNullable = false
			})
			require.Equal(t, tc.indexed, len(equiVectorSearchNodes(q)) != 0)
		})
	}
}

func TestIvfPrimaryKeyBackfetchPlan(t *testing.T) {
	const query = "select %s from equi_chunks order by l2_distance(v,'[0,0]') limit 2%s"
	for _, tc := range []struct {
		name, projection, rankOption string
		pkType                       types.T
		nullableVector, readsSource  bool
	}{
		{"double_id_only", "id", "", types.T_float64, false, false},
		{"double_payload", "id, category", "", types.T_float64, false, true},
		{"float_pre_nullable_payload", "id, category", " by rank with option 'mode=pre'", types.T_float32, true, true},
		{"double_post_nullable_payload", "id, category", " by rank with option 'mode=post'", types.T_float64, true, true},
		{"bigint_payload", "id, category", "", types.T_int64, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := equiVectorPlanFixture(t, fmt.Sprintf(query, tc.projection, tc.rankOption), false, false, func(ctx *customMockCompilerContext) {
				table := ctx.tables["equi_chunks"]
				table.Cols[0].Typ = plan.Type{Id: int32(tc.pkType), NotNullable: true}
				table.Cols[1].Typ.NotNullable = !tc.nullableVector
			})
			searches := equiVectorSearchNodes(q)
			require.Len(t, searches, 1)
			require.Equal(t, int32(tc.pkType), searches[0].TableDef.Cols[0].Typ.Id)

			var source *plan.Node
			for id := range reachableVectorJoinNodeIDs(q, q.Steps[0]) {
				node := q.Nodes[id]
				if node.NodeType == plan.Node_TABLE_SCAN && node.GetTableDef().GetName() == "equi_chunks" {
					source = node
					break
				}
			}
			if !tc.readsSource {
				require.Nil(t, source)
				return
			}
			require.NotNil(t, source)
			require.Len(t, source.RuntimeFilterProbeList, 1)
			probe := source.RuntimeFilterProbeList[0].GetExpr()
			require.NotNil(t, probe.GetCol())
			require.Equal(t, int32(tc.pkType), probe.Typ.Id, "source pruning must use the original PK type")
		})
	}
}

func TestIvfF64RawPayloadKeepsIndex(t *testing.T) {
	const sql = "select id, v, category from equi_chunks order by l2_distance(v,'[0,0]') limit 2"
	q := equiVectorPlanFixture(t, sql, false, false, func(ctx *customMockCompilerContext) {
		ctx.tables["equi_chunks"].Cols[1].Typ = plan.Type{Id: int32(types.T_array_float64), Width: 2}
	})
	require.Len(t, equiVectorSearchNodes(q), 1)
}

func TestIvfF64RangeOnlyKeepsIndex(t *testing.T) {
	const sql = `select id from equi_chunks where l2_distance(v,'[0,0]') < cast('1.414213578' as double)
		order by l2_distance(v,'[0,0]') limit 2`
	q := equiVectorPlanFixture(t, sql, false, false, func(ctx *customMockCompilerContext) {
		ctx.tables["equi_chunks"].Cols[1].Typ = plan.Type{Id: int32(types.T_array_float64), Width: 2, NotNullable: true}
	})
	searches := equiVectorSearchNodes(q)
	require.Len(t, searches, 1)
	bound := searches[0].GetIndexReaderParam().GetDistRange()
	require.NotNil(t, bound, "qualify the distance before selecting the candidate page")
	require.Equal(t, plan.BoundType_EXCLUSIVE, bound.UpperBoundType)
	upper, ok := plan.GetLiteralFloat64(bound.UpperBound)
	require.True(t, ok)
	require.Equal(t, 1.414213578, upper)
}

func TestIvfF64LossyRangeFallbackKeepsScalarIndex(t *testing.T) {
	const sql = `select id from equi_chunks where category = 'x' and l2_distance(v,'[0,0]') < 1.1
		order by l2_distance(v,'[0,0]') limit 2`
	q := equiVectorPlanFixture(t, sql, false, false, func(ctx *customMockCompilerContext) {
		table := ctx.tables["equi_chunks"]
		table.Cols[1].Typ.Id = int32(types.T_array_float64)
		for _, index := range table.Indexes {
			index.IndexAlgoParams = `{"op_type":"vector_l2_ops","lists":"1","quantization":"bf16"}`
		}
		equiVectorInputIndexFixture(ctx)
	})
	require.Empty(t, equiVectorSearchNodes(q), "compare the distance on the F64 source")
	var indexes []string
	for id := range reachableVectorJoinNodeIDs(q, q.Steps[0]) {
		if name := q.Nodes[id].IndexScanInfo.IndexName; name != "" {
			indexes = append(indexes, name)
		}
	}
	require.Contains(t, indexes, "idx_category_document", "declining IVF must not suppress scalar access")
}

func TestIvfNullableSourceDefaultAutoKeepsOriginalPlan(t *testing.T) {
	const sql = "select id from equi_chunks order by l2_distance(v,'[0,0]') limit 2"
	q := equiVectorPlanFixture(t, sql, false, true, func(ctx *customMockCompilerContext) {
		ctx.tables["equi_chunks"].Cols[1].Typ.NotNullable = false
	})
	require.Empty(t, equiVectorSearchNodes(q))
}

func TestIvfNullableSourceCandidateAndScore(t *testing.T) {
	for _, tc := range []struct {
		name, projection            string
		quantized, floatPK, indexed bool
	}{
		{"lossless_score", "id, l2_distance(v,'[0,0]')", false, false, true},
		{"lossy_score", "id, l2_distance(v,'[0,0]')", true, false, false},
		{"lossy_id_only", "id", true, false, true},
		{"floating_pk", "id", false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := fmt.Sprintf("select %s from equi_chunks order by l2_distance(v,'[0,0]') limit 2", tc.projection)
			q := equiVectorPlanFixture(t, sql, false, false, func(ctx *customMockCompilerContext) {
				table := ctx.tables["equi_chunks"]
				table.Cols[1].Typ.NotNullable = false
				if tc.floatPK {
					table.Cols[0].Typ = plan.Type{Id: int32(types.T_float64), NotNullable: true}
				}
				if tc.quantized {
					for _, index := range table.Indexes {
						index.IndexAlgoParams = `{"op_type":"vector_l2_ops","lists":"1","quantization":"bf16"}`
					}
				}
			})
			require.Equal(t, tc.indexed, len(equiVectorSearchNodes(q)) != 0)
		})
	}
}

func makeConsistentIvfMultiTableIndexForTest(indexName, idxAlgoParams string, parts []string) *MultiTableIndex {
	clonedParts := append([]string(nil), parts...)
	return &MultiTableIndex{
		IndexAlgo: catalog.MoIndexIvfFlatAlgo.ToString(),
		IndexDefs: map[string]*plan.IndexDef{
			catalog.SystemSI_IVFFLAT_TblType_Metadata: {
				IndexName:          indexName,
				IndexAlgo:          catalog.MoIndexIvfFlatAlgo.ToString(),
				IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Metadata,
				IndexAlgoParams:    idxAlgoParams,
				Parts:              append([]string(nil), clonedParts...),
			},
			catalog.SystemSI_IVFFLAT_TblType_Centroids: {
				IndexName:          indexName,
				IndexAlgo:          catalog.MoIndexIvfFlatAlgo.ToString(),
				IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Centroids,
				IndexAlgoParams:    idxAlgoParams,
				Parts:              append([]string(nil), clonedParts...),
			},
			catalog.SystemSI_IVFFLAT_TblType_Entries: {
				IndexName:          indexName,
				IndexAlgo:          catalog.MoIndexIvfFlatAlgo.ToString(),
				IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Entries,
				IndexAlgoParams:    idxAlgoParams,
				Parts:              append([]string(nil), clonedParts...),
			},
		},
	}
}

// TestPrepareIvfIndexContext_NilVecCtx tests the case where vecCtx is nil
func TestPrepareIvfIndexContext_NilVecCtx(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	multiTableIndex := &MultiTableIndex{}

	result, err := builder.prepareIvfIndexContext(nil, multiTableIndex)
	assert.NoError(t, err)
	assert.Nil(t, result)
}

// TestPrepareIvfIndexContext_NilMultiTableIndex tests the case where multiTableIndex is nil
func TestPrepareIvfIndexContext_NilMultiTableIndex(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	vecCtx := &vectorSortContext{}

	result, err := builder.prepareIvfIndexContext(vecCtx, nil)
	assert.NoError(t, err)
	assert.Nil(t, result)
}

// TestPrepareIvfIndexContext_NilDistFnExpr tests the case where distFnExpr is nil
func TestPrepareIvfIndexContext_NilDistFnExpr(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	vecCtx := &vectorSortContext{
		distFnExpr: nil,
	}
	multiTableIndex := &MultiTableIndex{}

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	assert.NoError(t, err)
	assert.Nil(t, result)
}

// TestPrepareIvfIndexContext_ForceModeEnabled tests the case where rankOption.Mode is "force"
func TestPrepareIvfIndexContext_ForceModeEnabled(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
		},
		rankOption: &plan.RankOption{
			Mode: "force",
		},
	}
	multiTableIndex := &MultiTableIndex{}

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	assert.NoError(t, err)
	assert.Nil(t, result)
}

// TestPrepareIvfIndexContext_NilMetaDef tests the case where metaDef is nil
func TestPrepareIvfIndexContext_NilMetaDef(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
		},
	}
	multiTableIndex := &MultiTableIndex{
		IndexDefs: map[string]*plan.IndexDef{
			catalog.SystemSI_IVFFLAT_TblType_Metadata:  nil,
			catalog.SystemSI_IVFFLAT_TblType_Centroids: {},
			catalog.SystemSI_IVFFLAT_TblType_Entries:   {},
		},
	}

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	assert.NoError(t, err)
	assert.Nil(t, result)
}

// TestPrepareIvfIndexContext_NilIdxDef tests the case where idxDef is nil
func TestPrepareIvfIndexContext_NilIdxDef(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
		},
	}
	multiTableIndex := &MultiTableIndex{
		IndexDefs: map[string]*plan.IndexDef{
			catalog.SystemSI_IVFFLAT_TblType_Metadata:  {},
			catalog.SystemSI_IVFFLAT_TblType_Centroids: nil,
			catalog.SystemSI_IVFFLAT_TblType_Entries:   {},
		},
	}

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	assert.NoError(t, err)
	assert.Nil(t, result)
}

// TestPrepareIvfIndexContext_NilEntriesDef tests the case where entriesDef is nil
func TestPrepareIvfIndexContext_NilEntriesDef(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
		},
	}
	multiTableIndex := &MultiTableIndex{
		IndexDefs: map[string]*plan.IndexDef{
			catalog.SystemSI_IVFFLAT_TblType_Metadata:  {},
			catalog.SystemSI_IVFFLAT_TblType_Centroids: {},
			catalog.SystemSI_IVFFLAT_TblType_Entries:   nil,
		},
	}

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	assert.NoError(t, err)
	assert.Nil(t, result)
}

// TestPrepareIvfIndexContext_InvalidIndexAlgoParams tests the case where IndexAlgoParams is invalid JSON
func TestPrepareIvfIndexContext_InvalidIndexAlgoParams(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
		},
	}
	multiTableIndex := &MultiTableIndex{
		IndexDefs: map[string]*plan.IndexDef{
			catalog.SystemSI_IVFFLAT_TblType_Metadata: {
				IndexAlgoParams: "invalid json",
			},
			catalog.SystemSI_IVFFLAT_TblType_Centroids: {},
			catalog.SystemSI_IVFFLAT_TblType_Entries:   {},
		},
	}

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	assert.NoError(t, err)
	assert.Nil(t, result)
}

// TestPrepareIvfIndexContext_OpTypeMismatch tests the case where op_type doesn't match the distance function
func TestPrepareIvfIndexContext_OpTypeMismatch(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
		},
	}
	multiTableIndex := &MultiTableIndex{
		IndexDefs: map[string]*plan.IndexDef{
			catalog.SystemSI_IVFFLAT_TblType_Metadata: {
				IndexAlgoParams: `{"op_type": "cosine_similarity"}`,
			},
			catalog.SystemSI_IVFFLAT_TblType_Centroids: {},
			catalog.SystemSI_IVFFLAT_TblType_Entries:   {},
		},
	}

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	assert.NoError(t, err)
	assert.Nil(t, result)
}

// TestPrepareIvfIndexContext_ArgsNotFound tests the case where getArgsFromDistFn returns found=false
func TestPrepareIvfIndexContext_ArgsNotFound(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	scanNode := &plan.Node{
		BindingTags: []int32{0},
		TableDef: &plan.TableDef{
			Name: "test_table",
			Name2ColIndex: map[string]int32{
				"vec_col": 0,
				"id":      1,
			},
			Cols: []*plan.ColDef{
				{
					Name: "vec_col",
					Typ: plan.Type{
						Id:          int32(types.T_array_float32),
						NotNullable: true,
					},
				},
				{
					Name: "id",
					Typ: plan.Type{
						Id: int32(types.T_int64),
					},
				},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: "id",
			},
		},
	}

	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
			Args: []*plan.Expr{
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Lit{
						Lit: &plan.Literal{},
					},
				},
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Lit{
						Lit: &plan.Literal{},
					},
				},
			},
		},
		scanNode: scanNode,
	}

	multiTableIndex := makeConsistentIvfMultiTableIndexForTest(
		"idx_ivf_args_not_found",
		`{"op_type": "`+metric.DistFuncOpTypes["l2_distance"]+`"}`,
		[]string{"vec_col"},
	)

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	assert.NoError(t, err)
	assert.Nil(t, result)
}

// TestPrepareIvfIndexContext_ResolveVariableError_IvfThreads tests the case where ResolveVariable returns error for ivf_threads_search
func TestPrepareIvfIndexContext_ResolveVariableError_IvfThreads(t *testing.T) {
	baseMockCtx := NewMockCompilerContext(true)
	mockCtx := &customMockCompilerContext{
		MockCompilerContext: baseMockCtx,
		resolveVarFunc: func(varName string, isSystem, isGlobal bool) (interface{}, error) {
			if varName == "ivf_threads_search" {
				return nil, moerr.NewInternalError(context.Background(), "test error")
			}
			return baseMockCtx.ResolveVariable(varName, isSystem, isGlobal)
		},
	}

	builder := NewQueryBuilder(plan.Query_SELECT, mockCtx, false, true)

	scanNode := &plan.Node{
		BindingTags: []int32{0},
		TableDef: &plan.TableDef{
			Name: "test_table",
			Name2ColIndex: map[string]int32{
				"vec_col": 0,
				"id":      1,
			},
			Cols: []*plan.ColDef{
				{
					Name: "vec_col",
					Typ: plan.Type{
						Id:          int32(types.T_array_float32),
						NotNullable: true,
					},
				},
				{
					Name: "id",
					Typ: plan.Type{
						Id:    int32(types.T_int64),
						Width: 64,
					},
				},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: "id",
			},
		},
	}

	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
			Args: []*plan.Expr{
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							ColPos: 0,
						},
					},
				},
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Lit{
						Lit: &plan.Literal{},
					},
				},
			},
		},
		scanNode: scanNode,
	}

	multiTableIndex := makeConsistentIvfMultiTableIndexForTest(
		"idx_ivf_resolve_threads",
		`{"op_type": "`+metric.DistFuncOpTypes["l2_distance"]+`"}`,
		[]string{"vec_col"},
	)

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	assert.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "test error")
}

// TestPrepareIvfIndexContext_ResolveVariableError_ProbeLimit tests the case where ResolveVariable returns error for probe_limit
func TestPrepareIvfIndexContext_ResolveVariableError_ProbeLimit(t *testing.T) {
	baseMockCtx := NewMockCompilerContext(true)
	mockCtx := &customMockCompilerContext{
		MockCompilerContext: baseMockCtx,
		resolveVarFunc: func(varName string, isSystem, isGlobal bool) (interface{}, error) {
			if varName == "ivf_threads_search" {
				return int64(4), nil
			}
			if varName == "probe_limit" {
				return nil, moerr.NewInternalError(context.Background(), "probe_limit error")
			}
			return baseMockCtx.ResolveVariable(varName, isSystem, isGlobal)
		},
	}

	builder := NewQueryBuilder(plan.Query_SELECT, mockCtx, false, true)

	scanNode := &plan.Node{
		BindingTags: []int32{0},
		TableDef: &plan.TableDef{
			Name: "test_table",
			Name2ColIndex: map[string]int32{
				"vec_col": 0,
				"id":      1,
			},
			Cols: []*plan.ColDef{
				{
					Name: "vec_col",
					Typ: plan.Type{
						Id:          int32(types.T_array_float32),
						NotNullable: true,
					},
				},
				{
					Name: "id",
					Typ: plan.Type{
						Id:    int32(types.T_int64),
						Width: 64,
					},
				},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: "id",
			},
		},
	}

	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
			Args: []*plan.Expr{
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							ColPos: 0,
						},
					},
				},
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Lit{
						Lit: &plan.Literal{},
					},
				},
			},
		},
		scanNode: scanNode,
	}

	multiTableIndex := makeConsistentIvfMultiTableIndexForTest(
		"idx_ivf_resolve_probe",
		`{"op_type": "`+metric.DistFuncOpTypes["l2_distance"]+`"}`,
		[]string{"vec_col"},
	)

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	assert.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "probe_limit error")
}

// TestPrepareIvfIndexContext_ProbeLimitNotInt64 tests the case where probe_limit is not int64
func TestPrepareIvfIndexContext_ProbeLimitNotInt64(t *testing.T) {
	baseMockCtx := NewMockCompilerContext(true)
	mockCtx := &customMockCompilerContext{
		MockCompilerContext: baseMockCtx,
		resolveVarFunc: func(varName string, isSystem, isGlobal bool) (interface{}, error) {
			if varName == "ivf_threads_search" {
				return int64(4), nil
			}
			if varName == "probe_limit" {
				return "not an int64", nil // Wrong type
			}
			return baseMockCtx.ResolveVariable(varName, isSystem, isGlobal)
		},
	}

	builder := NewQueryBuilder(plan.Query_SELECT, mockCtx, false, true)

	scanNode := &plan.Node{
		BindingTags: []int32{0},
		TableDef: &plan.TableDef{
			Name: "test_table",
			Name2ColIndex: map[string]int32{
				"vec_col": 0,
				"id":      1,
			},
			Cols: []*plan.ColDef{
				{
					Name: "vec_col",
					Typ: plan.Type{
						Id:          int32(types.T_array_float32),
						NotNullable: true,
					},
				},
				{
					Name: "id",
					Typ: plan.Type{
						Id:    int32(types.T_int64),
						Width: 64,
					},
				},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: "id",
			},
		},
	}

	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
			Args: []*plan.Expr{
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							ColPos: 0,
						},
					},
				},
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Lit{
						Lit: &plan.Literal{},
					},
				},
			},
		},
		scanNode: scanNode,
	}

	multiTableIndex := makeConsistentIvfMultiTableIndexForTest(
		"idx_ivf_probe_type",
		`{"op_type": "`+metric.DistFuncOpTypes["l2_distance"]+`"}`,
		[]string{"vec_col"},
	)

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	assert.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "probe_limit is not int64")
}

// TestPrepareIvfIndexContext_Success tests the successful case
func TestPrepareIvfIndexContext_Success(t *testing.T) {
	baseMockCtx := NewMockCompilerContext(true)
	mockCtx := &customMockCompilerContext{
		MockCompilerContext: baseMockCtx,
		resolveVarFunc: func(varName string, isSystem, isGlobal bool) (interface{}, error) {
			if varName == "ivf_threads_search" {
				return int64(4), nil
			}
			if varName == "probe_limit" {
				return int64(10), nil
			}
			return baseMockCtx.ResolveVariable(varName, isSystem, isGlobal)
		},
	}

	builder := NewQueryBuilder(plan.Query_SELECT, mockCtx, false, true)

	scanNode := &plan.Node{
		BindingTags: []int32{0},
		TableDef: &plan.TableDef{
			Name: "test_table",
			Name2ColIndex: map[string]int32{
				"vec_col": 0,
				"id":      1,
			},
			Cols: []*plan.ColDef{
				{
					Name: "vec_col",
					Typ: plan.Type{
						Id:          int32(types.T_array_float32),
						NotNullable: true,
					},
				},
				{
					Name: "id",
					Typ: plan.Type{
						Id:    int32(types.T_int64),
						Width: 64,
					},
				},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: "id",
			},
		},
	}

	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
			Args: []*plan.Expr{
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							ColPos: 0,
						},
					},
				},
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Lit{
						Lit: &plan.Literal{},
					},
				},
			},
		},
		scanNode: scanNode,
	}

	idxAlgoParams := `{"op_type": "` + metric.DistFuncOpTypes["l2_distance"] + `", "lists": 100}`
	multiTableIndex := makeConsistentIvfMultiTableIndexForTest(
		"idx_ivf_success",
		idxAlgoParams,
		[]string{"vec_col"},
	)

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	require.NoError(t, err)
	require.NotNil(t, result)

	assert.Equal(t, vecCtx, result.vecCtx)
	assert.Equal(t, multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Metadata], result.metaDef)
	assert.Equal(t, multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Centroids], result.idxDef)
	assert.Equal(t, multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Entries], result.entriesDef)
	assert.Equal(t, "l2_distance", result.origFuncName)
	assert.Equal(t, int32(0), result.partPos)
	assert.Equal(t, int32(1), result.pkPos)
	assert.Equal(t, idxAlgoParams, result.params)
	assert.Equal(t, int64(4), result.nThread)
	assert.Equal(t, int64(10), result.nProbe)
	assert.NotNil(t, result.vecLitArg)
}

// TestCalculateAdaptiveNprobe tests the calculateAdaptiveNprobe function
func TestCalculateAdaptiveNprobe(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	tests := []struct {
		name        string
		baseNprobe  int64
		selectivity float64
		totalLists  int64
		expected    int64
	}{
		{
			name:        "nil stats",
			baseNprobe:  10,
			selectivity: -1, // Use -1 to indicate nil stats in test helper
			totalLists:  100,
			expected:    10,
		},
		{
			name:        "selectivity 1.0",
			baseNprobe:  10,
			selectivity: 1.0,
			totalLists:  100,
			expected:    10,
		},
		{
			name:        "selectivity 0.25 (compensation 2x)",
			baseNprobe:  10,
			selectivity: 0.25,
			totalLists:  100,
			expected:    20,
		},
		{
			name:        "selectivity 0.01 (compensation 10x)",
			baseNprobe:  10,
			selectivity: 0.01,
			totalLists:  100,
			expected:    100,
		},
		{
			name:        "selectivity 0.0001 (compensation 100x, capped by totalLists)",
			baseNprobe:  10,
			selectivity: 0.0001,
			totalLists:  100,
			expected:    100,
		},
		{
			name:        "adaptive nprobe less than base (should not happen with sqrt(1/s) where s < 1)",
			baseNprobe:  10,
			selectivity: 0.99,
			totalLists:  100,
			expected:    11, // ceil(10 * sqrt(1/0.99)) = ceil(10 * 1.005) = 11
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stats *plan.Stats
			if tt.selectivity >= 0 {
				stats = &plan.Stats{Selectivity: tt.selectivity}
			}
			result := builder.calculateAdaptiveNprobe(tt.baseNprobe, stats, tt.totalLists)
			assert.Equal(t, tt.expected, result)
		})
	}
}

// TestPrepareIvfIndexContext_AdaptiveNprobe tests the adaptive nprobe logic in prepareIvfIndexContext
func TestPrepareIvfIndexContext_AdaptiveNprobe(t *testing.T) {
	baseMockCtx := NewMockCompilerContext(true)
	mockCtx := &customMockCompilerContext{
		MockCompilerContext: baseMockCtx,
		resolveVarFunc: func(varName string, isSystem, isGlobal bool) (interface{}, error) {
			if varName == "ivf_threads_search" {
				return int64(4), nil
			}
			if varName == "probe_limit" {
				return int64(10), nil
			}
			return baseMockCtx.ResolveVariable(varName, isSystem, isGlobal)
		},
	}

	builder := NewQueryBuilder(plan.Query_SELECT, mockCtx, false, true)

	scanNode := &plan.Node{
		BindingTags: []int32{0},
		TableDef: &plan.TableDef{
			Name: "test_table",
			Name2ColIndex: map[string]int32{
				"vec_col": 0,
				"id":      1,
			},
			Cols: []*plan.ColDef{
				{
					Name: "vec_col",
					Typ: plan.Type{
						Id: int32(types.T_array_float32),
					},
				},
				{
					Name: "id",
					Typ: plan.Type{
						Id:    int32(types.T_int64),
						Width: 64,
					},
				},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: "id",
			},
		},
		Stats: &plan.Stats{
			Selectivity: 0.25, // Compensation factor = sqrt(1/0.25) = 2
		},
	}

	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
			Args: []*plan.Expr{
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							ColPos: 0,
						},
					},
				},
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Lit{
						Lit: &plan.Literal{},
					},
				},
			},
		},
		scanNode:   scanNode,
		rankOption: &plan.RankOption{Mode: "auto"}, // Enable auto mode
	}

	// 1. Adaptive nprobe enabled (auto mode, selectivity 0.25, totalLists 100)
	idxAlgoParams := `{"op_type": "` + metric.DistFuncOpTypes["l2_distance"] + `", "lists": 100}`
	multiTableIndex := makeConsistentIvfMultiTableIndexForTest(
		"idx_ivf_auto_adaptive",
		idxAlgoParams,
		[]string{"vec_col"},
	)

	// Case 1: Adaptive mode enabled, compensation applied
	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	require.NoError(t, err)
	require.NotNil(t, result)
	// baseNprobe is 10 (from probe_limit), compensation is 2, expected nProbe = 20
	assert.Equal(t, int64(20), result.nProbe)
	vecCtx.rankOption.Nprobe = 4
	result, err = builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	require.NoError(t, err)
	require.Equal(t, int64(8), result.nProbe)
	vecCtx.rankOption.Nprobe = 0

	// Case 2: Adaptive mode disabled because totalLists is missing
	idxAlgoParamsNoLists := `{"op_type": "` + metric.DistFuncOpTypes["l2_distance"] + `"}`
	multiTableIndexNoLists := makeConsistentIvfMultiTableIndexForTest(
		"idx_ivf_auto_no_lists",
		idxAlgoParamsNoLists,
		[]string{"vec_col"},
	)
	result, err = builder.prepareIvfIndexContext(vecCtx, multiTableIndexNoLists)
	require.NoError(t, err)
	require.NotNil(t, result)
	// Should use baseNprobe (10) because totalLists is -1
	assert.Equal(t, int64(10), result.nProbe)

	// Case 3: Adaptive mode disabled because mode is "force"
	vecCtxForce := &vectorSortContext{
		distFnExpr: vecCtx.distFnExpr,
		scanNode:   scanNode,
		rankOption: &plan.RankOption{Mode: "force"},
	}
	result, err = builder.prepareIvfIndexContext(vecCtxForce, multiTableIndex)
	assert.NoError(t, err)
	// Force mode should return nil (meaning use original search)
	assert.Nil(t, result)
}

func TestPrepareIvfIndexContext_ImplicitDescendingOrderDisablesIvfRewrite(t *testing.T) {
	baseMockCtx := NewMockCompilerContext(true)
	mockCtx := &customMockCompilerContext{
		MockCompilerContext: baseMockCtx,
		resolveVarFunc: func(varName string, isSystem, isGlobal bool) (interface{}, error) {
			if varName == "ivf_threads_search" {
				return int64(4), nil
			}
			if varName == "probe_limit" {
				return int64(10), nil
			}
			return baseMockCtx.ResolveVariable(varName, isSystem, isGlobal)
		},
	}

	builder := NewQueryBuilder(plan.Query_SELECT, mockCtx, false, true)

	scanNode := &plan.Node{
		TableDef: &plan.TableDef{
			Name: "test_table",
			Name2ColIndex: map[string]int32{
				"vec_col": 0,
				"id":      1,
			},
			Cols: []*plan.ColDef{
				{
					Name: "vec_col",
					Typ:  plan.Type{Id: int32(types.T_array_float32)},
				},
				{
					Name: "id",
					Typ:  plan.Type{Id: int32(types.T_int64), Width: 64},
				},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: "id",
			},
		},
	}

	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
			Args: []*plan.Expr{
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{ColPos: 0},
					},
				},
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Lit{
						Lit: &plan.Literal{},
					},
				},
			},
		},
		scanNode:      scanNode,
		sortDirection: plan.OrderBySpec_DESC,
	}

	idxAlgoParams := `{"op_type": "` + metric.DistFuncOpTypes["l2_distance"] + `", "lists": 100}`
	multiTableIndex := makeConsistentIvfMultiTableIndexForTest(
		"idx_ivf_desc_implicit",
		idxAlgoParams,
		[]string{"vec_col"},
	)

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	require.NoError(t, err)
	require.Nil(t, result)
}

func TestPrepareIvfIndexContext_ExplicitDescendingOrderFallsBackToOriginalSearch(t *testing.T) {
	baseMockCtx := NewMockCompilerContext(true)
	mockCtx := &customMockCompilerContext{
		MockCompilerContext: baseMockCtx,
		resolveVarFunc: func(varName string, isSystem, isGlobal bool) (interface{}, error) {
			if varName == "ivf_threads_search" {
				return int64(4), nil
			}
			if varName == "probe_limit" {
				return int64(10), nil
			}
			return baseMockCtx.ResolveVariable(varName, isSystem, isGlobal)
		},
	}

	builder := NewQueryBuilder(plan.Query_SELECT, mockCtx, false, true)

	scanNode := &plan.Node{
		TableDef: &plan.TableDef{
			Name: "test_table",
			Name2ColIndex: map[string]int32{
				"vec_col": 0,
				"id":      1,
			},
			Cols: []*plan.ColDef{
				{
					Name: "vec_col",
					Typ:  plan.Type{Id: int32(types.T_array_float32)},
				},
				{
					Name: "id",
					Typ:  plan.Type{Id: int32(types.T_int64), Width: 64},
				},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: "id",
			},
		},
	}

	vecCtx := &vectorSortContext{
		distFnExpr: &plan.Function{
			Func: &ObjectRef{
				ObjName: "l2_distance",
			},
			Args: []*plan.Expr{
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{ColPos: 0},
					},
				},
				{
					Typ: plan.Type{Id: int32(types.T_array_float32)},
					Expr: &plan.Expr_Lit{
						Lit: &plan.Literal{},
					},
				},
			},
		},
		scanNode:      scanNode,
		sortDirection: plan.OrderBySpec_DESC,
		rankOption:    &plan.RankOption{Mode: "pre"},
	}

	idxAlgoParams := `{"op_type": "` + metric.DistFuncOpTypes["l2_distance"] + `", "lists": 100}`
	multiTableIndex := makeConsistentIvfMultiTableIndexForTest(
		"idx_ivf_desc_explicit",
		idxAlgoParams,
		[]string{"vec_col"},
	)

	result, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	require.NoError(t, err)
	require.Nil(t, result)
}

// ============================================================================
// Tests for shouldUseForceMode
// ============================================================================

func TestShouldUseForceMode(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	tests := []struct {
		name        string
		tableCnt    float64
		selectivity float64
		limitVal    uint64
		expected    bool
	}{
		{
			name:        "nil stats - should return false",
			tableCnt:    0, // Indicates nil stats
			selectivity: 0,
			limitVal:    10,
			expected:    false,
		},
		{
			name:        "small table (10 rows), limit 10 - table < limit*2",
			tableCnt:    10,
			selectivity: 1.0,
			limitVal:    10,
			expected:    true,
		},
		{
			name:        "small table (15 rows), limit 10 - table < limit*2",
			tableCnt:    15,
			selectivity: 1.0,
			limitVal:    10,
			expected:    true,
		},
		{
			name:        "medium table (25 rows), limit 10 - table > limit*2",
			tableCnt:    25,
			selectivity: 1.0,
			limitVal:    10,
			expected:    false,
		},
		{
			name:        "large table with high selectivity - estimated rows < limit*2",
			tableCnt:    1000,
			selectivity: 0.01, // 1000 * 0.01 = 10 estimated rows
			limitVal:    10,
			expected:    true,
		},
		{
			name:        "large table with low selectivity - estimated rows > limit*2",
			tableCnt:    1000,
			selectivity: 0.5, // 1000 * 0.5 = 500 estimated rows
			limitVal:    10,
			expected:    false,
		},
		{
			name:        "very small table (3 rows), limit 5 - force mode",
			tableCnt:    3,
			selectivity: 1.0,
			limitVal:    5,
			expected:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stats *plan.Stats
			if tt.tableCnt > 0 {
				stats = &plan.Stats{
					TableCnt:    tt.tableCnt,
					Selectivity: tt.selectivity,
				}
			}

			scanNode := &plan.Node{
				Stats: stats,
			}

			limitExpr := &plan.Expr{
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Value: &plan.Literal_U64Val{U64Val: tt.limitVal},
					},
				},
			}

			vecCtx := &vectorSortContext{
				scanNode: scanNode,
				limit:    limitExpr,
			}

			result := builder.shouldUseForceMode(vecCtx)
			assert.Equal(t, tt.expected, result, "Test case: %s", tt.name)
		})
	}
}

func TestShouldUseForceMode_NilLimit(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	vecCtx := &vectorSortContext{
		scanNode: &plan.Node{
			Stats: &plan.Stats{TableCnt: 10},
		},
		limit: nil, // nil limit
	}

	result := builder.shouldUseForceMode(vecCtx)
	assert.False(t, result)
}

func TestShouldUseForceMode_NonLiteralLimit(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	// Limit is a column reference, not a literal
	vecCtx := &vectorSortContext{
		scanNode: &plan.Node{
			Stats: &plan.Stats{TableCnt: 10},
		},
		limit: &plan.Expr{
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{ColPos: 0},
			},
		},
	}

	result := builder.shouldUseForceMode(vecCtx)
	assert.False(t, result)
}

// ============================================================================
// Tests for resolveVectorSearchMode
// ============================================================================

func TestResolveVectorSearchMode(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	// Create a vecCtx with stats that won't trigger force mode
	largeTableCtx := func() *vectorSortContext {
		return &vectorSortContext{
			scanNode: &plan.Node{
				Stats: &plan.Stats{
					TableCnt:    10000,
					Selectivity: 0.5,
				},
			},
			limit: &plan.Expr{
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Value: &plan.Literal_U64Val{U64Val: 10},
					},
				},
			},
		}
	}

	tests := []struct {
		name                       string
		userMode                   string
		enablePrefilterByDefault   bool
		enableAutoModeByDefault    bool
		expectedMode               string
		expectedIsAutoMode         bool
		expectedShouldDisableIndex bool
	}{
		// Test explicit force mode
		{
			name:                       "explicit force mode",
			userMode:                   "force",
			enablePrefilterByDefault:   false,
			enableAutoModeByDefault:    false,
			expectedMode:               "force",
			expectedIsAutoMode:         false,
			expectedShouldDisableIndex: true,
		},
		// Test explicit auto mode
		{
			name:                       "explicit auto mode",
			userMode:                   "auto",
			enablePrefilterByDefault:   false,
			enableAutoModeByDefault:    false,
			expectedMode:               "post",
			expectedIsAutoMode:         true,
			expectedShouldDisableIndex: false,
		},
		// Test implicit auto mode (via session variable)
		{
			name:                       "implicit auto mode via session variable",
			userMode:                   "",
			enablePrefilterByDefault:   false,
			enableAutoModeByDefault:    true,
			expectedMode:               "post",
			expectedIsAutoMode:         true,
			expectedShouldDisableIndex: false,
		},
		// Test explicit pre mode
		{
			name:                       "explicit pre mode",
			userMode:                   "pre",
			enablePrefilterByDefault:   false,
			enableAutoModeByDefault:    false,
			expectedMode:               "pre",
			expectedIsAutoMode:         false,
			expectedShouldDisableIndex: false,
		},
		// Test explicit post mode
		{
			name:                       "explicit post mode",
			userMode:                   "post",
			enablePrefilterByDefault:   false,
			enableAutoModeByDefault:    false,
			expectedMode:               "post",
			expectedIsAutoMode:         false,
			expectedShouldDisableIndex: false,
		},
		// Test default behavior with prefilter enabled
		{
			name:                       "default with prefilter enabled",
			userMode:                   "",
			enablePrefilterByDefault:   true,
			enableAutoModeByDefault:    false,
			expectedMode:               "pre",
			expectedIsAutoMode:         false,
			expectedShouldDisableIndex: false,
		},
		// Test default behavior with nothing enabled
		{
			name:                       "default with nothing enabled",
			userMode:                   "",
			enablePrefilterByDefault:   false,
			enableAutoModeByDefault:    false,
			expectedMode:               "post",
			expectedIsAutoMode:         false,
			expectedShouldDisableIndex: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vecCtx := largeTableCtx()
			if tt.userMode != "" {
				vecCtx.rankOption = &plan.RankOption{Mode: tt.userMode}
			}

			mode, isAutoMode, shouldDisableIndex := builder.resolveVectorSearchMode(
				vecCtx,
				tt.enablePrefilterByDefault,
				tt.enableAutoModeByDefault,
			)

			assert.Equal(t, tt.expectedMode, mode, "mode mismatch")
			assert.Equal(t, tt.expectedIsAutoMode, isAutoMode, "isAutoMode mismatch")
			assert.Equal(t, tt.expectedShouldDisableIndex, shouldDisableIndex, "shouldDisableIndex mismatch")
		})
	}
}

func TestResolveVectorSearchMode_AutoModeTriggersForce(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	// Small table that should trigger force mode in auto
	vecCtx := &vectorSortContext{
		scanNode: &plan.Node{
			Stats: &plan.Stats{
				TableCnt:    5,
				Selectivity: 1.0,
			},
		},
		limit: &plan.Expr{
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_U64Val{U64Val: 10},
				},
			},
		},
		rankOption: &plan.RankOption{Mode: "auto"},
	}

	mode, isAutoMode, shouldDisableIndex := builder.resolveVectorSearchMode(
		vecCtx,
		false, // enablePrefilterByDefault
		false, // enableAutoModeByDefault
	)

	// Should trigger force mode due to small dataset
	assert.Equal(t, "force", mode)
	assert.True(t, isAutoMode)
	assert.True(t, shouldDisableIndex)
}

// ============================================================================
// Tests for buildPkExprFromNode
// ============================================================================

// TestBuildPkExprFromNode_NilBuilder tests when builder is nil
func TestBuildPkExprFromNode_NilBuilder(t *testing.T) {
	var builder *QueryBuilder
	result := builder.buildPkExprFromNode(0, plan.Type{}, "id")
	assert.Nil(t, result)
}

// TestBuildPkExprFromNode_NegativeNodeID tests when nodeID is negative
func TestBuildPkExprFromNode_NegativeNodeID(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	result := builder.buildPkExprFromNode(-1, plan.Type{}, "id")
	assert.Nil(t, result)
}

// TestBuildPkExprFromNode_TableScan_Success tests TABLE_SCAN node with valid setup
func TestBuildPkExprFromNode_TableScan_Success(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	scanNode := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN,
		TableDef: &plan.TableDef{
			Name2ColIndex: map[string]int32{
				"id":   0,
				"name": 1,
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: "id",
			},
		},
		BindingTags: []int32{100},
	}

	builder.qry.Nodes = append(builder.qry.Nodes, scanNode)

	pkType := plan.Type{Id: int32(types.T_int64)}
	result := builder.buildPkExprFromNode(0, pkType, "id")

	require.NotNil(t, result)
	assert.Equal(t, pkType, result.Typ)
	col := result.GetCol()
	require.NotNil(t, col)
	assert.Equal(t, int32(100), col.RelPos)
	assert.Equal(t, int32(0), col.ColPos)
	assert.Equal(t, "id", col.Name)
}

func TestBuildPkExprFromNode_IndexTableScan_UsesIndexPrimaryColumn(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	scanNode := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN,
		TableDef: &plan.TableDef{
			Name2ColIndex: map[string]int32{
				catalog.IndexTableIndexColName:   0,
				catalog.IndexTablePrimaryColName: 1,
			},
		},
		BindingTags: []int32{101},
		IndexScanInfo: plan.IndexScanInfo{
			IsIndexScan: true,
		},
	}

	builder.qry.Nodes = append(builder.qry.Nodes, scanNode)

	pkType := plan.Type{Id: int32(types.T_int64)}
	result := builder.buildPkExprFromNode(0, pkType, "id")

	require.NotNil(t, result)
	col := result.GetCol()
	require.NotNil(t, col)
	assert.Equal(t, int32(101), col.RelPos)
	assert.Equal(t, int32(1), col.ColPos)
	assert.Equal(t, "id", col.Name)
}

// TestBuildPkExprFromNode_TableScan_NilTableDef tests TABLE_SCAN with nil TableDef
func TestBuildPkExprFromNode_TableScan_NilTableDef(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	scanNode := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN,
		TableDef: nil,
	}

	builder.qry.Nodes = append(builder.qry.Nodes, scanNode)
	result := builder.buildPkExprFromNode(0, plan.Type{}, "id")
	assert.Nil(t, result)
}

// TestBuildPkExprFromNode_TableScan_NoBindingTags tests TABLE_SCAN with no BindingTags
func TestBuildPkExprFromNode_TableScan_NoBindingTags(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	scanNode := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN,
		TableDef: &plan.TableDef{
			Name2ColIndex: map[string]int32{"id": 0},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id"},
		},
		BindingTags: []int32{},
	}

	builder.qry.Nodes = append(builder.qry.Nodes, scanNode)
	result := builder.buildPkExprFromNode(0, plan.Type{}, "id")
	assert.Nil(t, result)
}

// TestBuildPkExprFromNode_Project_Success tests PROJECT node
func TestBuildPkExprFromNode_Project_Success(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	builder.nameByColRef = make(map[[2]int32]string)
	builder.nameByColRef[[2]int32{100, 0}] = "id"

	projNode := &plan.Node{
		NodeType: plan.Node_PROJECT,
		ProjectList: []*plan.Expr{
			{
				Typ: plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 100,
						ColPos: 0,
						Name:   "id",
					},
				},
			},
		},
		Children: []int32{},
	}

	builder.qry.Nodes = append(builder.qry.Nodes, projNode)

	result := builder.buildPkExprFromNode(0, plan.Type{Id: int32(types.T_int64)}, "id")
	require.NotNil(t, result)
	assert.Equal(t, int32(types.T_int64), result.Typ.Id)
}

// TestBuildPkExprFromNode_Project_Recursive tests PROJECT node that recurses to child
func TestBuildPkExprFromNode_Project_Recursive(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	scanNode := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN,
		TableDef: &plan.TableDef{
			Name2ColIndex: map[string]int32{"id": 0},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id"},
		},
		BindingTags: []int32{100},
	}

	projNode := &plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: []*plan.Expr{},
		Children:    []int32{0},
	}

	builder.qry.Nodes = append(builder.qry.Nodes, scanNode, projNode)

	result := builder.buildPkExprFromNode(1, plan.Type{Id: int32(types.T_int64)}, "id")
	assert.Nil(t, result)
}

// TestBuildPkExprFromNode_Join_Recursive tests JOIN node
func TestBuildPkExprFromNode_Join_Recursive(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	scanNode := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN,
		TableDef: &plan.TableDef{
			Name2ColIndex: map[string]int32{"id": 0},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id"},
		},
		BindingTags: []int32{100},
	}

	joinNode := &plan.Node{
		NodeType: plan.Node_JOIN,
		Children: []int32{0},
	}

	builder.qry.Nodes = append(builder.qry.Nodes, scanNode, joinNode)

	result := builder.buildPkExprFromNode(1, plan.Type{Id: int32(types.T_int64)}, "id")
	require.NotNil(t, result)
}

func TestBuildPkExprFromNode_Project_ExposesPk_Success(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	builder.nameByColRef = make(map[[2]int32]string)
	builder.nameByColRef[[2]int32{200, 1}] = "id"

	projNode := &plan.Node{
		NodeType: plan.Node_PROJECT,
		ProjectList: []*plan.Expr{
			{
				Typ: plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 200,
						ColPos: 1,
						Name:   "id",
					},
				},
			},
		},
		Children: []int32{0},
	}
	builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{}, projNode)

	result := builder.buildPkExprFromNode(1, plan.Type{Id: int32(types.T_int64)}, "id")
	require.NotNil(t, result)
	col := result.GetCol()
	require.NotNil(t, col)
	assert.Equal(t, int32(200), col.RelPos)
	assert.Equal(t, int32(1), col.ColPos)
}

// ============================================================================
// Tests for findScanNodeByTag
// ============================================================================

func TestFindScanNodeByTag_FindsMatchingScan(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	scanNode := &plan.Node{
		NodeType:    plan.Node_TABLE_SCAN,
		BindingTags: []int32{321},
	}
	projNode := &plan.Node{
		NodeType: plan.Node_PROJECT,
		Children: []int32{0},
	}

	builder.qry.Nodes = append(builder.qry.Nodes, scanNode, projNode)

	result := builder.findScanNodeByTag(1, 321)
	assert.Equal(t, int32(0), result)
}

func TestFindScanNodeByTag_CycleDoesNotLoop(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	// Create a malformed graph cycle: node0 -> node1 -> node0.
	node0 := &plan.Node{
		NodeType: plan.Node_PROJECT,
		Children: []int32{1},
	}
	node1 := &plan.Node{
		NodeType: plan.Node_JOIN,
		Children: []int32{0},
	}

	builder.qry.Nodes = append(builder.qry.Nodes, node0, node1)

	result := builder.findScanNodeByTag(0, 999)
	assert.Equal(t, int32(-1), result)
}

// ============================================================================
// Tests for getColName
// ============================================================================

// TestGetColName_NilCol tests when col is nil
func TestGetColName_NilCol(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	result := builder.getColName(nil)
	assert.Equal(t, "", result)
}

// TestGetColName_NilBuilder tests when builder is nil
func TestGetColName_NilBuilder(t *testing.T) {
	var builder *QueryBuilder
	col := &plan.ColRef{Name: "test_col"}
	result := builder.getColName(col)
	assert.Equal(t, "test_col", result)
}

// TestGetColName_NilNameByColRef tests when nameByColRef is nil
func TestGetColName_NilNameByColRef(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	builder.nameByColRef = nil
	col := &plan.ColRef{Name: "test_col"}
	result := builder.getColName(col)
	assert.Equal(t, "test_col", result)
}

// TestGetColName_FoundInMap tests when name is found in map
func TestGetColName_FoundInMap(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	builder.nameByColRef = make(map[[2]int32]string)
	builder.nameByColRef[[2]int32{100, 5}] = "mapped_name"

	col := &plan.ColRef{
		RelPos: 100,
		ColPos: 5,
		Name:   "original_name",
	}

	result := builder.getColName(col)
	assert.Equal(t, "mapped_name", result)
}

// TestGetColName_NotFoundInMap tests when name is not in map
func TestGetColName_NotFoundInMap(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	builder.nameByColRef = make(map[[2]int32]string)

	col := &plan.ColRef{
		RelPos: 100,
		ColPos: 5,
		Name:   "original_name",
	}

	result := builder.getColName(col)
	assert.Equal(t, "original_name", result)
}

// ============================================================================
// Tests for rebindScanNode
// ============================================================================

// TestRebindScanNode_NilNode tests when scanNode is nil
func TestRebindScanNode_NilNode(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	// Should not panic
	builder.rebindScanNode(nil)
}

// TestRebindScanNode_NoBindingTags tests when BindingTags is empty
func TestRebindScanNode_NoBindingTags(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	scanNode := &plan.Node{
		BindingTags: []int32{},
	}
	// Should not panic
	builder.rebindScanNode(scanNode)
}

// TestRebindScanNode_Success tests successful rebinding
func TestRebindScanNode_Success(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	oldTag := int32(100)
	scanNode := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN,
		TableDef: &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "id"},
				{Name: "name"},
			},
		},
		BindingTags: []int32{oldTag},
		FilterList: []*plan.Expr{
			{
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: oldTag,
						ColPos: 0,
					},
				},
			},
		},
		BlockFilterList: []*plan.Expr{
			{
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: oldTag,
						ColPos: 1,
					},
				},
			},
		},
	}

	builder.rebindScanNode(scanNode)

	newTag := scanNode.BindingTags[0]
	assert.NotEqual(t, oldTag, newTag)

	// Check FilterList was updated
	filterCol := scanNode.FilterList[0].GetCol()
	assert.Equal(t, newTag, filterCol.RelPos)

	// Check BlockFilterList was updated
	blockFilterCol := scanNode.BlockFilterList[0].GetCol()
	assert.Equal(t, newTag, blockFilterCol.RelPos)
}

// ============================================================================
// Tests for replaceColRefTag
// ============================================================================

// TestReplaceColRefTag_NilExpr tests when expr is nil
func TestReplaceColRefTag_NilExpr(t *testing.T) {
	// Should not panic
	replaceColRefTag(nil, 100, 200)
}

// TestReplaceColRefTag_ColRef tests replacing tag in ColRef
func TestReplaceColRefTag_ColRef(t *testing.T) {
	expr := &plan.Expr{
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: 100,
				ColPos: 5,
			},
		},
	}

	replaceColRefTag(expr, 100, 200)

	col := expr.GetCol()
	assert.Equal(t, int32(200), col.RelPos)
}

// TestReplaceColRefTag_ColRef_NoMatch tests when tag doesn't match
func TestReplaceColRefTag_ColRef_NoMatch(t *testing.T) {
	expr := &plan.Expr{
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: 150,
				ColPos: 5,
			},
		},
	}

	replaceColRefTag(expr, 100, 200)

	col := expr.GetCol()
	assert.Equal(t, int32(150), col.RelPos)
}

// TestReplaceColRefTag_Function tests replacing tag in function args
func TestReplaceColRefTag_Function(t *testing.T) {
	expr := &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Args: []*plan.Expr{
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: 100,
							},
						},
					},
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: 100,
							},
						},
					},
				},
			},
		},
	}

	replaceColRefTag(expr, 100, 200)

	fn := expr.GetF()
	assert.Equal(t, int32(200), fn.Args[0].GetCol().RelPos)
	assert.Equal(t, int32(200), fn.Args[1].GetCol().RelPos)
}

// TestReplaceColRefTag_List tests replacing tag in list
func TestReplaceColRefTag_List(t *testing.T) {
	expr := &plan.Expr{
		Expr: &plan.Expr_List{
			List: &plan.ExprList{
				List: []*plan.Expr{
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: 100,
							},
						},
					},
				},
			},
		},
	}

	replaceColRefTag(expr, 100, 200)

	list := expr.GetList()
	assert.Equal(t, int32(200), list.List[0].GetCol().RelPos)
}

// ============================================================================
// Tests for canApplyRegularIndex
// ============================================================================

// TestCanApplyRegularIndex_NilNode tests when node is nil
func TestCanApplyRegularIndex_NilNode(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	result := builder.canApplyRegularIndex(nil)
	assert.False(t, result)
}

// TestCanApplyRegularIndex_NilTableDef tests when TableDef is nil
func TestCanApplyRegularIndex_NilTableDef(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	node := &plan.Node{
		TableDef: nil,
	}
	result := builder.canApplyRegularIndex(node)
	assert.False(t, result)
}

// TestCanApplyRegularIndex_ZeroCols tests when there are no columns
func TestCanApplyRegularIndex_ZeroCols(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	node := &plan.Node{
		TableDef: &plan.TableDef{
			Cols: []*plan.ColDef{},
		},
	}
	result := builder.canApplyRegularIndex(node)
	assert.False(t, result)
}

// TestCanApplyRegularIndex_NoFilters tests when there are no filters
func TestCanApplyRegularIndex_NoFilters(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	node := &plan.Node{
		TableDef: &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "id"},
				{Name: "name"},
			},
		},
		FilterList: []*plan.Expr{},
	}
	result := builder.canApplyRegularIndex(node)
	assert.False(t, result)
}

// TestCanApplyRegularIndex_ColRefOutOfRange tests when colPos is out of range
func TestCanApplyRegularIndex_ColRefOutOfRange(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	node := &plan.Node{
		TableDef: &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "id"},
				{Name: "name"},
			},
		},
		FilterList: []*plan.Expr{
			{
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						ColPos: 10, // Out of range
					},
				},
			},
		},
	}
	result := builder.canApplyRegularIndex(node)
	assert.False(t, result)
}

// TestCanApplyRegularIndex_Success tests successful case
func TestCanApplyRegularIndex_Success(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	node := &plan.Node{
		TableDef: &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "id"},
				{Name: "name"},
			},
		},
		FilterList: []*plan.Expr{
			{
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						ColPos: 0,
					},
				},
			},
		},
	}
	result := builder.canApplyRegularIndex(node)
	assert.True(t, result)
}

func TestClearLimitOffsetInSubtree_ClearsAllNodes(t *testing.T) {
	qry := &plan.Query{}
	scan := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN,
		Limit:    &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 1}}}},
		Offset:   &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 2}}}},
	}
	join := &plan.Node{
		NodeType: plan.Node_JOIN,
		Children: []int32{0},
		Limit:    &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 3}}}},
		Offset:   &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 4}}}},
	}
	proj := &plan.Node{
		NodeType: plan.Node_PROJECT,
		Children: []int32{1},
		Limit:    &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 5}}}},
		Offset:   &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 6}}}},
	}
	qry.Nodes = append(qry.Nodes, scan, join, proj)

	clearLimitOffsetInSubtree(qry, 2)

	assert.Nil(t, qry.Nodes[0].Limit)
	assert.Nil(t, qry.Nodes[0].Offset)
	assert.Nil(t, qry.Nodes[1].Limit)
	assert.Nil(t, qry.Nodes[1].Offset)
	assert.Nil(t, qry.Nodes[2].Limit)
	assert.Nil(t, qry.Nodes[2].Offset)
}

// ============================================================================
// Tests for colRefsWithin
// ============================================================================

// TestColRefsWithin_NilExpr tests when expr is nil
func TestColRefsWithin_NilExpr(t *testing.T) {
	result := colRefsWithin(nil, 10)
	assert.True(t, result)
}

// TestColRefsWithin_ColRef_Within tests when ColPos is within range
func TestColRefsWithin_ColRef_Within(t *testing.T) {
	expr := &plan.Expr{
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				ColPos: 5,
			},
		},
	}
	result := colRefsWithin(expr, 10)
	assert.True(t, result)
}

// TestColRefsWithin_ColRef_OutOfRange tests when ColPos is out of range
func TestColRefsWithin_ColRef_OutOfRange(t *testing.T) {
	expr := &plan.Expr{
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				ColPos: 15,
			},
		},
	}
	result := colRefsWithin(expr, 10)
	assert.False(t, result)
}

// TestColRefsWithin_Function_AllWithin tests when all args are within range
func TestColRefsWithin_Function_AllWithin(t *testing.T) {
	expr := &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Args: []*plan.Expr{
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{ColPos: 3},
						},
					},
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{ColPos: 7},
						},
					},
				},
			},
		},
	}
	result := colRefsWithin(expr, 10)
	assert.True(t, result)
}

// TestColRefsWithin_Function_OneOutOfRange tests when one arg is out of range
func TestColRefsWithin_Function_OneOutOfRange(t *testing.T) {
	expr := &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Args: []*plan.Expr{
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{ColPos: 3},
						},
					},
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{ColPos: 15},
						},
					},
				},
			},
		},
	}
	result := colRefsWithin(expr, 10)
	assert.False(t, result)
}

// TestColRefsWithin_List_AllWithin tests when all list items are within range
func TestColRefsWithin_List_AllWithin(t *testing.T) {
	expr := &plan.Expr{
		Expr: &plan.Expr_List{
			List: &plan.ExprList{
				List: []*plan.Expr{
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{ColPos: 2},
						},
					},
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{ColPos: 8},
						},
					},
				},
			},
		},
	}
	result := colRefsWithin(expr, 10)
	assert.True(t, result)
}

// TestColRefsWithin_List_OneOutOfRange tests when one list item is out of range
func TestColRefsWithin_List_OneOutOfRange(t *testing.T) {
	expr := &plan.Expr{
		Expr: &plan.Expr_List{
			List: &plan.ExprList{
				List: []*plan.Expr{
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{ColPos: 2},
						},
					},
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{ColPos: 20},
						},
					},
				},
			},
		},
	}
	result := colRefsWithin(expr, 10)
	assert.False(t, result)
}

// TestColRefsWithin_Literal tests with literal (non-ColRef) expr
func TestColRefsWithin_Literal(t *testing.T) {
	expr := &plan.Expr{
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_I64Val{I64Val: 42},
			},
		},
	}
	result := colRefsWithin(expr, 10)
	assert.True(t, result)
}

// TestColRefsWithin_NestedFunction tests nested function expressions
func TestColRefsWithin_NestedFunction(t *testing.T) {
	expr := &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Args: []*plan.Expr{
					{
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Args: []*plan.Expr{
									{
										Expr: &plan.Expr_Col{
											Col: &plan.ColRef{ColPos: 5},
										},
									},
								},
							},
						},
					},
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{ColPos: 3},
						},
					},
				},
			},
		},
	}
	result := colRefsWithin(expr, 10)
	assert.True(t, result)
}

func TestIvfHistoricalPaginationAfterNullFilter(t *testing.T) {
	for _, owner := range []plan.Node_NodeType{plan.Node_TABLE_SCAN, plan.Node_PROJECT} {
		t.Run(owner.String(), func(t *testing.T) {
			b, projID, sortID, _ := newExactVectorFallbackApplyIndicesCase(t, plan.OrderBySpec_ASC, nil)
			b.compCtx = newVectorJoinMockCtx()
			proj, originalSort := b.qry.Nodes[projID], b.qry.Nodes[sortID]
			scanID := originalSort.Children[0]
			scan := b.qry.Nodes[scanID]
			scan.Stats = DefaultStats()
			scan.ScanSnapshot = &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 1}}
			window := scan
			if owner == plan.Node_PROJECT {
				window = proj
			}
			window.Limit, originalSort.Limit = originalSort.Limit, nil // LIMIT 2 OFFSET 3
			window.Offset = makePlan2Uint64ConstExprWithType(3)
			window.RankOption = &plan.RankOption{Mode: "pre"}

			_, err := b.applyIndicesForProject(projID, proj, nil, nil)
			require.NoError(t, err)
			ranked := b.qry.Nodes[proj.Children[0]]
			require.Equal(t, plan.Node_SORT, ranked.NodeType)
			require.EqualValues(t, 2, ranked.Limit.GetLit().GetU64Val()) // not the candidate budget of 5
			require.EqualValues(t, 3, ranked.Offset.GetLit().GetU64Val())
			filter := b.qry.Nodes[ranked.Children[0]]
			require.Equal(t, plan.Node_FILTER, filter.NodeType)
			require.Len(t, filter.FilterList, 1)
			predicate := filter.FilterList[0].GetF()
			require.Equal(t, "isnotnull", predicate.GetFunc().GetObjName())
			require.Len(t, predicate.Args, 1)
			require.Equal(t, "l2_distance", predicate.Args[0].GetF().GetFunc().GetObjName())
			require.Equal(t, []int32{scanID}, filter.Children)
			for _, node := range []*plan.Node{proj, filter, scan} {
				require.Nil(t, node.Limit)
				require.Nil(t, node.Offset)
			}
		})
	}
}

func TestIvfHistoricalAutoUsesExactRanking(t *testing.T) {
	const query = "select id from equi_chunks%s where l2_distance(v,'[0,0]')<=0 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=auto'"
	for _, tc := range []struct {
		name, snapshot string
		useIVF         bool
	}{
		{"current", "", true},
		{"historical", " {MO_TS = 1}", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := equiVectorPlanFixture(t, fmt.Sprintf(query, tc.snapshot), false, false)
			require.Equal(t, tc.useIVF, len(equiVectorSearchNodes(q)) > 0)
			adaptive := slices.ContainsFunc(q.Nodes, func(n *plan.Node) bool {
				return n.GetRankOption().GetMode() == "auto"
			})
			require.Equal(t, tc.useIVF, adaptive)
		})
	}
}

func TestCoveredIvfL2Domain(t *testing.T) {
	const tag, vec = 11, 1
	probe := "[0,0]"
	testCase := func() *ivfIndexContext {
		bound := makeDistFnFilter("<=", "l2_distance", tag, vec, probe, f32Lit(2.5))
		scalar := makeStringEqFilterExpr(tag, 0, "wiki")
		distance := bound.GetF().Args[0].GetF()
		return &ivfIndexContext{
			vecCtx: &vectorSortContext{
				scanNode: &plan.Node{
					BindingTags: []int32{tag},
					FilterList:  []*plan.Expr{bound, scalar},
					TableDef: &plan.TableDef{
						Cols:    []*plan.ColDef{{Name: "file_id"}, {Name: "embedding"}},
						Indexes: []*plan.IndexDef{{TableExist: true, Parts: []string{"file_id"}}},
					},
				},
				sortNode:   &plan.Node{OrderBy: []*plan.OrderBySpec{{}}},
				rankOption: &plan.RankOption{Mode: "pre"},
				distFnExpr: distance,
			},
			vecLitArg:    distance.Args[1],
			origFuncName: metric.DistFn_L2Distance,
			partPos:      vec, partType: plan.Type{Id: int32(types.T_array_float32)},
			pkType: plan.Type{Id: int32(types.T_int64)},
			params: `{"quantization":"float32"}`,
		}
	}
	applies := func(ivf *ivfIndexContext, async bool) bool {
		scan := ivf.vecCtx.scanNode
		var b *QueryBuilder
		rest, bounds := b.getDistRangeFromFilters(append([]*plan.Expr(nil), scan.FilterList...), ivf.partPos, ivf.origFuncName, ivf.vecLitArg)
		return coveredIvfL2Domain(ivf, rest, bounds, async)
	}
	require.Equal(t, !gpumode.GpuMode, applies(testCase(), false))
	require.False(t, applies(testCase(), true))
	for _, tc := range []struct {
		name   string
		change func(*ivfIndexContext)
	}{
		{"lossy entries", func(i *ivfIndexContext) { i.params = `{"quantization":"int8"}` }},
		{"runtime probe", func(i *ivfIndexContext) { i.vecCtx.vecArgExpr = &plan.Expr{} }},
		{"membership subquery", func(i *ivfIndexContext) { i.vecCtx.hasMembership = true }},
		{"explicit scan snapshot", func(i *ivfIndexContext) {
			i.vecCtx.scanNode.ScanSnapshot = &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 1}}
		}},
		{"noninteger PK", func(i *ivfIndexContext) { i.pkType.Id = int32(types.T_varchar) }},
		{"second sort key", func(i *ivfIndexContext) {
			i.vecCtx.sortNode.OrderBy = append(i.vecCtx.sortNode.OrderBy, &plan.OrderBySpec{})
		}},
		{"uncovered scalar", func(i *ivfIndexContext) { i.vecCtx.scanNode.TableDef.Indexes[0].Parts[0] = "other" }},
		{"lower bound", func(i *ivfIndexContext) { i.vecCtx.scanNode.FilterList[0].GetF().Func.ObjName = ">=" }},
		{"another relation", func(i *ivfIndexContext) {
			i.vecCtx.scanNode.FilterList[0].GetF().Args[0].GetF().Args[0].GetCol().RelPos++
		}},
		{"another probe", func(i *ivfIndexContext) {
			i.vecLitArg = makeDistFnFilter("<", "l2_distance", tag, vec, "[1,0]", f32Lit(1)).GetF().Args[0].GetF().Args[1]
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ivf := testCase()
			tc.change(ivf)
			require.False(t, applies(ivf, false))
		})
	}
}

func TestCoveredIvfScalar(t *testing.T) {
	scan := &plan.Node{
		ObjRef: &plan.ObjectRef{SchemaName: "db"},
		TableDef: &plan.TableDef{Cols: []*plan.ColDef{
			{Name: "g"},
		}},
	}
	for _, tc := range []struct {
		name    string
		column  types.T
		literal *plan.Expr
		want    string
		applies bool
	}{
		{"int", types.T_int32, makePlan2Int32ConstExprWithType(-7), "-7", true},
		{"max unsigned", types.T_uint64, makePlan2Uint64ConstExprWithType(^uint64(0)), "18446744073709551615", true},
		{"text bytes", types.T_char, makePlan2StringConstExprWithType("a\x00'\\b"), "a\x00'\\b", true},
		{"oversized scalar", types.T_varchar, makePlan2StringConstExprWithType(strings.Repeat("x", types.MaxStringSize+1)), "", false},
		{"binary literal", types.T_varchar, makePlan2StringConstExprWithType("a", true), "", false},
		{"invalid UTF-8", types.T_varchar, makePlan2StringConstExprWithType("\xff"), "", false},
		{"different integer type", types.T_int32, makePlan2Uint64ConstExprWithType(^uint64(0)), "", false},
		{"floating point", types.T_float32, makePlan2Float32ConstExprWithType(2.5), "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scan.TableDef.Cols[0].Typ.Id = int32(tc.column)
			eq := makeStringEqFilterExpr(1, 0, "")
			eq.GetF().Args[1] = tc.literal
			scalar := coveredIvfScalar(scan, eq)
			if !tc.applies {
				require.Nil(t, scalar)
				return
			}
			require.NotNil(t, scalar)
			require.Equal(t, "g", scalar.Column)
			require.Equal(t, int32(tc.column), scalar.Type)
			require.Equal(t, tc.want, scalar.Value)
		})
	}

	eq := makeStringEqFilterExpr(1, 0, "wiki")
	scan.TableDef.Cols[0].Typ.Id = int32(types.T_varchar)
	eq.GetF().Args[1].GetLit().Src = &plan.Expr{}
	require.Nil(t, coveredIvfScalar(scan, eq))
	eq.GetF().Args[1].GetLit().Src = nil
	scan.ObjRef.SubscriptionName = "subscriber"
	require.Nil(t, coveredIvfScalar(scan, eq))
}

func TestWorthIvfL2Backfill(t *testing.T) {
	// Estimates are for keys from a selected secondary-index join, before L2.
	for _, tc := range []struct {
		name        string
		total, keys float64
		dimensions  int32
		want        bool
	}{
		{"small backfill", 65536, 512, 64, false},
		{"large backfill", 65536, 16000, 64, true},
		{"small table", 120, 1, 768, false},
		{"wide block with a skewed equality", 10000000, 1, 768, true},
		{"unknown cardinality", 0, 0, 768, false},
		{"inconsistent cardinality", 100, 101, 768, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stats := &plan.Stats{TableCnt: tc.total, Outcnt: tc.keys}
			require.Equal(t, tc.want, worthIvfL2Backfill(stats, tc.dimensions, types.T_int64))
		})
	}
}

func TestCoveredIvfL2ProducerRetainsExactScalar(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bigint := plan.Type{Id: int32(types.T_int64)}
	text := plan.Type{Id: int32(types.T_varchar), Width: 32}
	def := &plan.IndexDef{IndexTableName: "ig", Parts: []string{"g", "id"}}
	source := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN, NodeId: 0, BindingTags: []int32{3},
		TableDef: &plan.TableDef{
			Cols:          []*plan.ColDef{{Name: "id", Typ: bigint}, {Name: "g", Typ: text}},
			Name2ColIndex: map[string]int32{"id": 0, "g": 1},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			Indexes:       []*plan.IndexDef{def},
		},
	}
	index := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN, NodeId: 1, BindingTags: []int32{4},
		TableDef:      &plan.TableDef{Cols: []*plan.ColDef{{Name: catalog.IndexTableIndexColName, Typ: text}, {Name: catalog.IndexTablePrimaryColName, Typ: bigint}}},
		IndexScanInfo: plan.IndexScanInfo{IsIndexScan: true, IndexTableName: "ig"},
		Stats:         &plan.Stats{TableCnt: 65536, Outcnt: 1000},
	}
	join := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INDEX, Children: []int32{0, 1}}
	builder.qry.Nodes = []*plan.Node{source, index, join}
	ivf := &ivfIndexContext{vecCtx: &vectorSortContext{scanNode: &plan.Node{BindingTags: []int32{2}}}, partType: plan.Type{Id: int32(types.T_array_float32), Width: 768}, pkType: bigint}
	predicate := makeStringEqFilterExpr(2, 1, "a")

	require.EqualValues(t, -1, builder.coveredIvfL2Producer(0, source, predicate, ivf))
	def.IndexAlgoParams = `{"prefix_lengths":"g:1"}`
	require.EqualValues(t, -1, builder.coveredIvfL2Producer(2, source, predicate, ivf))
	require.Empty(t, index.FilterList)
	def.IndexAlgoParams = ""
	require.EqualValues(t, 1, builder.coveredIvfL2Producer(2, source, predicate, ivf))
	require.Len(t, index.FilterList, 1)
	recheck := index.FilterList[0].GetF()
	require.Equal(t, "=", recheck.Func.ObjName)
	require.Equal(t, "serial_extract", wrappedSerialFuncName(t, recheck.Args[0]))
	require.EqualValues(t, 2, predicate.GetF().Args[0].GetCol().RelPos)
}
