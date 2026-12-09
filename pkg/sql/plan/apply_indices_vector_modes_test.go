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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	cagraplan "github.com/matrixorigin/matrixone/pkg/vectorindex/cagra/plugin/plan"
	hnswplan "github.com/matrixorigin/matrixone/pkg/vectorindex/hnsw/plugin/plan"
	ivfpqplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfpq/plugin/plan"
	"github.com/stretchr/testify/require"
)

func hnswAutoPlanFixture(t *testing.T, sql string) *plan.Query {
	t.Helper()
	ctx := newVectorJoinMockCtx(t)
	table := newVectorJoinTableDef(true, true)
	table.Name, table.TblId = "hnsw_auto", 901
	table.Cols[0].Typ = plan.Type{Id: int32(types.T_int64), NotNullable: true}
	table.Cols[1].Typ.Width = 2
	table.Cols = append(table.Cols, &plan.ColDef{Name: "category", Typ: plan.Type{Id: int32(types.T_int32)}})
	table.Name2ColIndex["category"] = 2
	for i, def := range table.Indexes {
		def.TableExist = true
		ctx.tables[def.IndexTableName] = &plan.TableDef{Name: def.IndexTableName, TblId: uint64(910 + i)}
		ctx.objects[def.IndexTableName] = &plan.ObjectRef{SchemaName: "tpch", ObjName: def.IndexTableName}
	}
	ctx.tables[table.Name] = table
	ctx.objects[table.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: table.Name, Obj: int64(table.TblId)}
	statements, err := mysql.Parse(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, statements, 1)
	defer statements[0].Free()
	p, err := BuildPlan(ctx, statements[0], false, nil)
	require.NoError(t, err)
	return p.GetQuery()
}

func findNodeOfType(query *plan.Query, typ plan.Node_NodeType) *plan.Node {
	for _, node := range query.Nodes {
		if node.NodeType == typ {
			return node
		}
	}
	return nil
}

// findNodeUnder returns the first node of type typ in the subtree of root.
func findNodeUnder(query *plan.Query, root int32, typ plan.Node_NodeType) *plan.Node {
	node := query.Nodes[root]
	if node.NodeType == typ {
		return node
	}
	for _, child := range node.Children {
		if found := findNodeUnder(query, child, typ); found != nil {
			return found
		}
	}
	return nil
}

func countHnswSearches(query *plan.Query, root int32) int {
	node := query.Nodes[root]
	n := 0
	if node.NodeType == plan.Node_INDEX_SEARCH_SCAN {
		n++
	}
	for _, child := range node.Children {
		n += countHnswSearches(query, child)
	}
	return n
}

func TestHnswAutoRunsIterativePre(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sql       string
		semi      bool
		iterative bool
		overFetch bool
	}{
		{"filter", `select id from hnsw_auto where category = 1
			order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=auto'`, true, true, false},
		{"no_filter", `select id from hnsw_auto
			order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=auto'`, false, false, true},
		{"explicit_post", `select id from hnsw_auto
			order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=post'`, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := hnswAutoPlanFixture(t, tc.sql)
			require.Equal(t, 1, countHnswSearches(query, query.Steps[0]))
			search := findNodeOfType(query, plan.Node_INDEX_SEARCH_SCAN)
			opts, err := hnswplan.DecodeScanOptions(search.IndexSearchScan.AlgoOptions)
			require.NoError(t, err)
			require.Equal(t, tc.iterative, opts.Iterative)
			require.Equal(t, tc.semi, findReachableSemiJoin(query, query.Steps[0]) != nil)
			require.Equal(t, tc.overFetch, search.IndexSearchScan.PostFilterOverFetch)
			if tc.semi {
				require.EqualValues(t, 10000, opts.PrefilterExactThreshold)
			}
		})
	}
}

func findReachableSemiJoin(query *plan.Query, root int32) *plan.Node {
	node := query.Nodes[root]
	if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_SEMI {
		return node
	}
	for _, child := range node.Children {
		if found := findReachableSemiJoin(query, child); found != nil {
			return found
		}
	}
	return nil
}

func TestIndexSearchAlias(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
	ctx := NewBindContext(builder, nil)
	require.Equal(t, "mo_hnsw_alias_0", indexSearchAlias(ctx, "mo_hnsw_alias"))
	ctx.bindingByTable["mo_hnsw_alias_0"] = &Binding{}
	require.Equal(t, "mo_hnsw_alias_1", indexSearchAlias(ctx, "mo_hnsw_alias"))
}

func TestHnswIterativeWidens(t *testing.T) {
	for _, tc := range []struct {
		mode      string
		semi      bool
		iterative bool
		exact     int64
	}{
		{"pre", true, false, 10000},
		{"iterative", true, true, 10000},
		{"post", false, false, 0},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			query := hnswAutoPlanFixture(t, `select id from hnsw_auto where category = 1
				order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=`+tc.mode+`'`)
			search := findNodeOfType(query, plan.Node_INDEX_SEARCH_SCAN)
			require.NotNil(t, search)
			opts, err := hnswplan.DecodeScanOptions(search.IndexSearchScan.AlgoOptions)
			require.NoError(t, err)
			require.Equal(t, tc.iterative, opts.Iterative)
			require.Equal(t, tc.exact, opts.PrefilterExactThreshold, "only a prefiltered search scans a small membership")
			require.Equal(t, tc.semi, findNodeOfType(query, plan.Node_JOIN) != nil && findSemiJoin(query) != nil)
		})
	}
}

func findSemiJoin(query *plan.Query) *plan.Node {
	for _, node := range query.Nodes {
		if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_SEMI {
			return node
		}
	}
	return nil
}

func cagraPlanFixture(t *testing.T, sql string) *plan.Query {
	t.Helper()
	return cuvsPlanFixture(t, catalog.MoIndexCagraAlgo.ToString(),
		[]string{catalog.Cagra_TblType_Metadata, catalog.Cagra_TblType_Storage}, sql)
}

// cuvsPlanFixture plans sql over table cagra_iter with an index of algo whose hidden
// tables have roles.
func cuvsPlanFixture(t *testing.T, algo string, roles []string, sql string) *plan.Query {
	t.Helper()
	return cuvsPlanFixtureCtx(t, newVectorJoinMockCtx(t), algo, roles, sql)
}

// cuvsPlanFixtureCtx is cuvsPlanFixture with the compiler context ctx.
func cuvsPlanFixtureCtx(t *testing.T, ctx *customMockCompilerContext, algo string, roles []string, sql string) *plan.Query {
	t.Helper()
	table := newVectorJoinTableDef(false, true)
	table.Name, table.TblId = "cagra_iter", 971
	table.Cols[0].Typ = plan.Type{Id: int32(types.T_int64), NotNullable: true}
	table.Cols[1].Typ.Width = 2
	table.Cols = append(table.Cols,
		&plan.ColDef{Name: "category", Typ: plan.Type{Id: int32(types.T_int32)}},
		&plan.ColDef{Name: "note", Typ: plan.Type{Id: int32(types.T_int32)}})
	table.Name2ColIndex["category"] = 2
	table.Name2ColIndex["note"] = 3
	params := `{"op_type":"vector_l2_ops","included_columns":"category"}`
	for i, role := range roles {
		def := &plan.IndexDef{
			IndexName: "idx_cagra_v", IndexAlgo: algo, IndexAlgoTableType: role,
			IndexTableName: "cagra_" + role, Parts: []string{"v"}, IndexAlgoParams: params, TableExist: true,
		}
		table.Indexes = append(table.Indexes, def)
		ctx.tables[def.IndexTableName] = &plan.TableDef{Name: def.IndexTableName, TblId: uint64(980 + i)}
		ctx.objects[def.IndexTableName] = &plan.ObjectRef{SchemaName: "tpch", ObjName: def.IndexTableName}
	}
	ctx.tables[table.Name] = table
	ctx.objects[table.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: table.Name, Obj: int64(table.TblId)}
	statements, err := mysql.Parse(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	defer statements[0].Free()
	p, err := BuildPlan(ctx, statements[0], false, nil)
	require.NoError(t, err)
	return p.GetQuery()
}

func TestCagraFilterPushdownByMode(t *testing.T) {
	for _, tc := range []struct {
		name, filter, mode     string
		iterative, pushed, pre bool
	}{
		{"covered, iterative", "category = 1", "iterative", true, true, false},
		{"covered, pre", "category = 1", "pre", false, true, false},
		{"covered, no mode", "category = 1", "", false, true, false},
		{"covered, post", "category = 1", "post", false, false, false},
		{"primary key, post", "id < 5", "post", false, true, false},
		{"residual, iterative", "category = 1 and note = 2", "iterative", true, true, true},
		{"residual only, pre", "note = 2", "pre", false, false, true},
		{"residual, no mode", "category = 1 and note = 2", "", false, true, false},
		{"residual, post", "note = 2", "post", false, false, false},
		{"no filter, iterative", "", "iterative", true, false, false},
		{"distance only, pre", "l2_distance(v,'[0,0]') < 1", "pre", false, false, false},
		{"distance only, iterative", "l2_distance(v,'[0,0]') < 1", "iterative", false, false, false},
		{"distance and residual, pre", "note = 2 and l2_distance(v,'[0,0]') < 1", "pre", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			where := ""
			if tc.filter != "" {
				where = " where " + tc.filter
			}
			option := ""
			if tc.mode != "" {
				option = " by rank with option 'mode=" + tc.mode + "'"
			}
			query := cagraPlanFixture(t, "select id from cagra_iter"+where+
				" order by l2_distance(v,'[0,0]') limit 2"+option)
			search := findNodeOfType(query, plan.Node_INDEX_SEARCH_SCAN)
			require.NotNil(t, search)
			opts, err := cagraplan.DecodeScanOptions(search.IndexSearchScan.AlgoOptions)
			require.NoError(t, err)
			require.Equal(t, tc.iterative, opts.Iterative)
			require.Equal(t, tc.pushed, opts.FilterJSON != "")
			// a filter outside the search goes through membership: the PRE shape,
			// whose producer applies every filter, and no post-filter over-fetch
			semi := findSemiJoin(query)
			require.Equal(t, tc.pre, semi != nil)
			if tc.pre {
				require.False(t, search.IndexSearchScan.PostFilterOverFetch)
				require.Len(t, search.RuntimeFilterProbeList, 1)
				require.True(t, search.RuntimeFilterProbeList[0].UseMembershipFilter)
				producer := findNodeUnder(query, semi.Children[1], plan.Node_TABLE_SCAN)
				require.NotNil(t, producer)
				// distance range predicates move to the search node, not the producer
				want := 0
				for _, term := range strings.Split(tc.filter, " and ") {
					if !strings.HasPrefix(term, "l2_distance") {
						want++
					}
				}
				require.Len(t, producer.FilterList, want)
			}
		})
	}
}

// cuvsAutoMockCtx is the vector mock with enable_vector_auto_mode_by_default on.
func cuvsAutoMockCtx(t *testing.T) *customMockCompilerContext {
	ctx := newVectorJoinMockCtx(t)
	base := ctx.resolveVarFunc
	ctx.resolveVarFunc = func(varName string, isSystem, isGlobal bool) (interface{}, error) {
		if varName == "enable_vector_auto_mode_by_default" {
			return int8(1), nil
		}
		return base(varName, isSystem, isGlobal)
	}
	return ctx
}

func TestCuvsAutoRunsIterative(t *testing.T) {
	for _, tc := range []struct {
		name, filter, option      string
		iterative, pre, overFetch bool
	}{
		{"auto, include filter", " where category = 1", "mode=auto", true, false, true},
		{"auto, filter outside the search", " where note = 2", "mode=auto", true, true, false},
		{"auto, no filter", "", "mode=auto", true, false, false},
		{"auto, distance filter only", " where l2_distance(v,'[0,0]') < 1", "mode=auto", false, false, true},
		{"default, include filter", " where category = 1", "", true, false, true},
		{"default, filter outside the search", " where note = 2", "", true, true, false},
		{"default, no filter", "", "", true, false, false},
		{"explicit post", " where category = 1", "mode=post", false, false, true},
		// a volatile filter cannot run in both PRE scans: auto runs one search that keeps the
		// INCLUDE filter and over-fetches
		{"auto, volatile filter", " where category = 1 and rand() < 2", "mode=auto", false, false, true},
	} {
		for _, idx := range []struct {
			algo  string
			roles []string
		}{
			{catalog.MoIndexCagraAlgo.ToString(), []string{catalog.Cagra_TblType_Metadata, catalog.Cagra_TblType_Storage}},
			{catalog.MoIndexIvfpqAlgo.ToString(), []string{catalog.Ivfpq_TblType_Metadata, catalog.Ivfpq_TblType_Storage}},
		} {
			t.Run(idx.algo+"/"+tc.name, func(t *testing.T) {
				option := ""
				if tc.option != "" {
					option = " by rank with option '" + tc.option + "'"
				}
				query := cuvsPlanFixtureCtx(t, cuvsAutoMockCtx(t), idx.algo, idx.roles, "select id from cagra_iter"+tc.filter+
					" order by l2_distance(v,'[0,0]') limit 2"+option)
				require.Equal(t, 1, countHnswSearches(query, query.Steps[0]), "one index search, never force")
				search := findNodeOfType(query, plan.Node_INDEX_SEARCH_SCAN)
				require.NotNil(t, search)
				require.Equal(t, tc.pre, findReachableSemiJoin(query, query.Steps[0]) != nil)
				require.Equal(t, tc.overFetch, search.IndexSearchScan.PostFilterOverFetch)
				if idx.algo == catalog.MoIndexCagraAlgo.ToString() {
					opts, err := cagraplan.DecodeScanOptions(search.IndexSearchScan.AlgoOptions)
					require.NoError(t, err)
					require.Equal(t, tc.iterative, opts.Iterative)
					if strings.Contains(tc.filter, "category") && tc.option != "mode=post" {
						require.NotEmpty(t, opts.FilterJSON, "the INCLUDE filter runs in the search")
					}
					return
				}
				opts, err := ivfpqplan.DecodeScanOptions(search.IndexSearchScan.AlgoOptions)
				require.NoError(t, err)
				require.Equal(t, tc.iterative, opts.Iterative)
			})
		}
	}
}

// A mode the index does not support is an error only when that index serves the query.
func TestVectorModeCheckedOnlyForServingIndex(t *testing.T) {
	for _, option := range []string{"'nprobe=4'", "'max_nprobe=4'"} {
		query := cagraPlanFixture(t, "select id from cagra_iter order by cosine_distance(v,'[0,0]') limit 2 by rank with option "+option)
		require.Nil(t, findNodeOfType(query, plan.Node_INDEX_SEARCH_SCAN), option)
	}
}
