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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	cagraplan "github.com/matrixorigin/matrixone/pkg/vectorindex/cagra/plugin/plan"
	hnswplan "github.com/matrixorigin/matrixone/pkg/vectorindex/hnsw/plugin/plan"
	ivfpqplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfpq/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
)

// newGpuAlgoVectorJoinCtx extends the vector-join mock with the session variables
// the ivfpq and cagra rewrites resolve. Without them prepare*IndexContext bails out
// early and produces no search at all, which would make this regression pass
// vacuously for those two algorithms.
func newGpuAlgoVectorJoinCtx(t testing.TB) *customMockCompilerContext {
	base := newVectorJoinMockCtx(t)
	inner := base.resolveVarFunc
	base.resolveVarFunc = func(varName string, isSystem, isGlobal bool) (interface{}, error) {
		switch varName {
		case "ivfpq_threads_search", "cagra_threads_search":
			return int64(4), nil
		case "ivfpq_batch_window", "cagra_batch_window":
			return int64(1000), nil
		case "gpu_multi_simulation":
			return int64(0), nil
		default:
			return inner(varName, isSystem, isGlobal)
		}
	}
	return base
}

// newVectorJoinTwoTableIndex builds the metadata+storage index pair that hnsw,
// ivfpq and cagra all take. Only the algorithm name and the two table-type
// constants differ between them.
func newVectorJoinTwoTableIndex(algo, metaType, storageType string) *MultiTableIndex {
	idxAlgoParams := `{"op_type": "` + metric.DistFuncOpTypes["l2_distance"] + `"}`
	def := func(tblType, tblName string) *plan.IndexDef {
		return &plan.IndexDef{
			IndexName:          "idx_v",
			IndexAlgo:          algo,
			IndexAlgoTableType: tblType,
			IndexTableName:     tblName,
			Parts:              []string{"v"},
			IndexAlgoParams:    idxAlgoParams,
		}
	}
	return &MultiTableIndex{
		IndexAlgo: algo,
		IndexDefs: map[string]*plan.IndexDef{
			metaType:    def(metaType, "idx_meta"),
			storageType: def(storageType, "idx_storage"),
		},
	}
}

// TestProviderChildSearchRunsPerProviderRow pins the provider-child shape of an
// hnsw search: the query vector comes from the joined provider row, so the
// INDEX_SEARCH_SCAN runs under a CROSS APPLY of the provider and carries the
// semantic k and the post-filter flag; execution sizes the candidate budget per
// row (#26869). ivfpq and cagra: TestProviderChildCuvsSearchRunsPerProviderRow.
func TestProviderChildSearchRunsPerProviderRow(t *testing.T) {
	const literalK = uint64(7)
	for _, lim := range []struct {
		name  string
		limit *plan.Expr
	}{
		{name: "literal k", limit: makePlan2Uint64ConstExprWithType(literalK)},
		{name: "prepared LIMIT ?", limit: &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_uint64)},
			Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
		}},
	} {
		t.Run("hnsw/"+lim.name, func(t *testing.T) {
			tc := newVectorJoinPlanCase(t, vectorJoinPlanOptions{
				joinType:              plan.Node_INNER,
				providerSingle:        true,
				providerVectorNotNull: true,
			})
			// A residual filter on the base scan makes the search post-filtered.
			mainScan := tc.builder.qry.Nodes[tc.mainScanNodeID]
			mainScan.FilterList = append(mainScan.FilterList,
				newVectorJoinEqFilter(mainScan.BindingTags[0], 0))
			tc.builder.compCtx = newGpuAlgoVectorJoinCtx(t)

			vecCtx := tc.builder.buildVectorSortContextThroughJoin(tc.projNode)
			require.NotNil(t, vecCtx, "test setup: the provider-child context must build")
			vecCtx.sortNode.Limit = DeepCopyExpr(lim.limit)
			vecCtx.limit = DeepCopyExpr(lim.limit)

			_, err := tc.builder.applyIndicesForSortUsingHnsw(tc.projNodeID, vecCtx, newVectorJoinHnswIndex(), nil)
			require.NoError(t, err)

			apply := findFirstNodeByType(tc.builder, plan.Node_APPLY)
			require.NotNil(t, apply, "a provider row drives the search through CROSS APPLY")
			require.Equal(t, plan.Node_CROSSAPPLY, apply.ApplyType)
			require.Len(t, apply.Children, 2)
			require.Equal(t, tc.providerNodeID, apply.Children[0])
			search := tc.builder.qry.Nodes[apply.Children[1]]
			require.Equal(t, plan.Node_INDEX_SEARCH_SCAN, search.NodeType)
			require.Empty(t, search.Children)
			require.False(t, search.IndexSearchScan.PostFilterOverFetch)
			require.Equal(t, lim.limit.GetLit().GetU64Val(), search.IndexSearchScan.CandidateLimit.GetLit().GetU64Val())
			if lim.limit.GetP() != nil {
				require.NotNil(t, search.IndexSearchScan.CandidateLimit.GetP(), "a prepared k is bound at execution")
			}
		})
	}
}

type providerChildCuvsAlgo struct {
	name  string
	index func() *MultiTableIndex
	apply func(*QueryBuilder, int32, *vectorSortContext, *MultiTableIndex) (int32, error)
	// iterative decodes the iterative flag of the search's scan options.
	iterative func([]byte) (bool, error)
}

func providerChildCuvsAlgos() []providerChildCuvsAlgo {
	return []providerChildCuvsAlgo{
		{
			name: "ivfpq",
			index: func() *MultiTableIndex {
				return newVectorJoinTwoTableIndex(catalog.MoIndexIvfpqAlgo.ToString(),
					catalog.Ivfpq_TblType_Metadata, catalog.Ivfpq_TblType_Storage)
			},
			apply: func(b *QueryBuilder, id int32, vc *vectorSortContext, m *MultiTableIndex) (int32, error) {
				return b.applyIndicesForSortUsingIvfpq(id, vc, m, nil)
			},
			iterative: func(data []byte) (bool, error) {
				opts, err := ivfpqplan.DecodeScanOptions(data)
				return opts.Iterative, err
			},
		},
		{
			name: "cagra",
			index: func() *MultiTableIndex {
				return newVectorJoinTwoTableIndex(catalog.MoIndexCagraAlgo.ToString(),
					catalog.Cagra_TblType_Metadata, catalog.Cagra_TblType_Storage)
			},
			apply: func(b *QueryBuilder, id int32, vc *vectorSortContext, m *MultiTableIndex) (int32, error) {
				return b.applyIndicesForSortUsingCagra(id, vc, m, nil)
			},
			iterative: func(data []byte) (bool, error) {
				opts, err := cagraplan.DecodeScanOptions(data)
				return opts.Iterative, err
			},
		},
	}
}

// TestProviderChildCuvsSearchRunsPerProviderRow pins the provider-child shape of an ivfpq
// and a cagra search without a filter: the query vector is the provider row's column, the
// INDEX_SEARCH_SCAN runs under a CROSS APPLY of the provider, and the APPLY joins the
// table on the primary key (#34376).
func TestProviderChildCuvsSearchRunsPerProviderRow(t *testing.T) {
	for _, algo := range providerChildCuvsAlgos() {
		t.Run(algo.name, func(t *testing.T) {
			tc := newVectorJoinPlanCase(t, vectorJoinPlanOptions{
				joinType:              plan.Node_INNER,
				providerSingle:        true,
				providerVectorNotNull: true,
			})
			tc.builder.compCtx = newGpuAlgoVectorJoinCtx(t)

			vecCtx := tc.builder.buildVectorSortContextThroughJoin(tc.projNode)
			require.NotNil(t, vecCtx, "test setup: the provider-child context must build")
			require.NotNil(t, vecCtx.vecArgExpr, "the provider supplies the query vector")

			_, err := algo.apply(tc.builder, tc.projNodeID, vecCtx, algo.index())
			require.NoError(t, err)

			apply := findFirstNodeByType(tc.builder, plan.Node_APPLY)
			require.NotNil(t, apply, "a provider row drives the search through CROSS APPLY")
			require.Equal(t, plan.Node_CROSSAPPLY, apply.ApplyType)
			require.Len(t, apply.Children, 2)
			require.Equal(t, tc.providerNodeID, apply.Children[0])
			search := tc.builder.qry.Nodes[apply.Children[1]]
			require.Equal(t, plan.Node_INDEX_SEARCH_SCAN, search.NodeType)
			require.Empty(t, search.Children)
			require.NotNil(t, search.IndexSearchScan.QueryPayload.GetCol(), "the query vector is the provider's column")
			require.Equal(t, vecCtx.limit.GetLit().GetU64Val(), search.IndexSearchScan.CandidateLimit.GetLit().GetU64Val())

			var join *plan.Node
			for _, n := range tc.builder.qry.Nodes {
				if n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_INNER && len(n.Children) == 2 && n.Children[1] == apply.NodeId {
					join = n
				}
			}
			require.NotNil(t, join, "the table joins the APPLY's candidates on the primary key")
			require.Equal(t, tc.mainScanNodeID, join.Children[0])
		})
	}
}

// TestProviderChildPreFilterBuildsMembership pins the filtered provider-child shape of an
// hnsw, ivfpq and cagra search in pre, iterative and auto: the APPLY of the provider and the per-row
// search is the left side of the membership SEMI join, and the search, not the APPLY,
// probes the membership of the filtered rows' primary keys, required for an integer key
// as for a literal query vector (#34376).
func TestProviderChildPreFilterBuildsMembership(t *testing.T) {
	for _, mode := range []struct {
		name      string
		iterative bool
	}{
		{name: "pre"}, {name: "iterative", iterative: true}, {name: "auto", iterative: true},
	} {
		for _, pk := range []types.T{types.T_varchar, types.T_int64} {
			t.Run("hnsw/"+mode.name+"/"+pk.String(), func(t *testing.T) {
				providerChildPreFilter(t, mode.name, mode.iterative, pk, func(b *QueryBuilder, id int32, vc *vectorSortContext) error {
					_, err := b.applyIndicesForSortUsingHnsw(id, vc, newVectorJoinHnswIndex(), nil)
					return err
				}, func(data []byte) (bool, error) {
					opts, err := hnswplan.DecodeScanOptions(data)
					return opts.Iterative, err
				})
			})
			for _, algo := range providerChildCuvsAlgos() {
				t.Run(algo.name+"/"+mode.name+"/"+pk.String(), func(t *testing.T) {
					providerChildPreFilter(t, mode.name, mode.iterative, pk, func(b *QueryBuilder, id int32, vc *vectorSortContext) error {
						_, err := algo.apply(b, id, vc, algo.index())
						return err
					}, algo.iterative)
				})
			}
		}
	}
}

func providerChildPreFilter(t *testing.T, mode string, iterative bool, pk types.T,
	apply func(*QueryBuilder, int32, *vectorSortContext) error, decodeIterative func([]byte) (bool, error)) {
	tc := newVectorJoinPlanCase(t, vectorJoinPlanOptions{
		joinType:              plan.Node_INNER,
		providerSingle:        true,
		providerVectorNotNull: true,
	})
	mainScan := tc.builder.qry.Nodes[tc.mainScanNodeID]
	mainScan.TableDef.Cols[0].Typ = plan.Type{Id: int32(pk)}
	mainScan.FilterList = append(mainScan.FilterList,
		newVectorJoinEqFilter(mainScan.BindingTags[0], 0))
	tc.builder.compCtx = newGpuAlgoVectorJoinCtx(t)

	vecCtx := tc.builder.buildVectorSortContextThroughJoin(tc.projNode)
	require.NotNil(t, vecCtx, "test setup: the provider-child context must build")
	vecCtx.rankOption = &plan.RankOption{Mode: mode}

	require.NoError(t, apply(tc.builder, tc.projNodeID, vecCtx))

	applyNode := findFirstNodeByType(tc.builder, plan.Node_APPLY)
	require.NotNil(t, applyNode, "a provider row drives the search through CROSS APPLY")
	search := tc.builder.qry.Nodes[applyNode.Children[1]]
	require.Equal(t, plan.Node_INDEX_SEARCH_SCAN, search.NodeType)
	require.Len(t, search.RuntimeFilterProbeList, 1)
	probe := search.RuntimeFilterProbeList[0]
	require.True(t, probe.UseMembershipFilter)
	require.Equal(t, pk.IsInteger(), probe.MustApply, "an integer key set is required; a bloom is not")
	require.True(t, search.Stats.ForceOneCN, "the membership is delivered on the CN that builds it")

	var semi *plan.Node
	for _, n := range tc.builder.qry.Nodes {
		if n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_SEMI {
			semi = n
		}
	}
	require.NotNil(t, semi, "the filtered rows build the membership through a SEMI join")
	require.Equal(t, applyNode.NodeId, semi.Children[0], "the APPLY is the SEMI join's probe side")
	require.Len(t, semi.RuntimeFilterBuildList, 1)
	build := semi.RuntimeFilterBuildList[0]
	require.Equal(t, probe.Tag, build.Tag)
	require.Equal(t, probe.MustApply, build.MustApply)
	require.True(t, build.UseMembershipFilter)

	gotIterative, err := decodeIterative(search.IndexSearchScan.AlgoOptions)
	require.NoError(t, err)
	require.Equal(t, iterative, gotIterative)
}
