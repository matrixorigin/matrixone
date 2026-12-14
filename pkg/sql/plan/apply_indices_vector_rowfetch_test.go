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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

// The row fetch of a vector search reads only the candidate rows: a secondary index on a
// filtered column replaces it only as an index-only scan, never through a join (hints
// included), and the candidate keys always reach it as a runtime filter.

func rowFetchVectorPlan(t *testing.T, sql string, ivf bool) *pb.Query {
	t.Helper()
	ctx := newVectorJoinMockCtx(t)
	table := newVectorJoinTableDef(!ivf, false)
	table.Name, table.TblId = "rowfetch_vector", 901
	table.Cols[0].Typ = pb.Type{Id: int32(types.T_int64), NotNullable: true}
	table.Cols[1].Typ.Width = 2
	table.Cols = append(table.Cols, &pb.ColDef{Name: "category", Typ: pb.Type{Id: int32(types.T_int32)}})
	table.Name2ColIndex["category"] = 2
	if ivf {
		for _, def := range newVectorJoinIvfIndex().IndexDefs {
			def.IndexAlgoParams = `{"op_type":"vector_l2_ops","lists":"4"}`
			table.Indexes = append(table.Indexes, def)
		}
	}
	table.Indexes = append(table.Indexes, &pb.IndexDef{
		IndexName: "idx_category", IndexTableName: "rowfetch_idx", TableExist: true,
		Parts: []string{"category", catalog.CreateAlias("id")},
	})
	for i, def := range table.Indexes {
		def.TableExist = true
		ctx.tables[def.IndexTableName] = &pb.TableDef{Name: def.IndexTableName, TblId: uint64(910 + i)}
		ctx.objects[def.IndexTableName] = &pb.ObjectRef{SchemaName: "tpch", ObjName: def.IndexTableName, Obj: int64(910 + i)}
	}
	ctx.tables["rowfetch_idx"].Cols = []*pb.ColDef{
		{Name: catalog.IndexTableIndexColName, Typ: pb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}},
		{Name: catalog.IndexTablePrimaryColName, Typ: pb.Type{Id: int32(types.T_int64)}},
	}
	ctx.tables["rowfetch_idx"].Name2ColIndex = map[string]int32{catalog.IndexTableIndexColName: 0, catalog.IndexTablePrimaryColName: 1}
	ctx.tables[table.Name] = table
	ctx.objects[table.Name] = &pb.ObjectRef{SchemaName: "tpch", ObjName: table.Name, Obj: int64(table.TblId)}
	statements, err := mysql.Parse(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, statements, 1)
	defer statements[0].Free()
	p, err := BuildPlan(ctx, statements[0], false, nil)
	require.NoError(t, err)
	return p.GetQuery()
}

func rowFetchIndexJoins(query *pb.Query, nodeID int32) int {
	node := query.Nodes[nodeID]
	n := 0
	if node.NodeType == pb.Node_JOIN && node.JoinType == pb.Node_INDEX {
		n++
	}
	for _, child := range node.Children {
		n += rowFetchIndexJoins(query, child)
	}
	return n
}

func rowFetchVectorNodes(query *pb.Query, nodeID int32) (scan, candidateJoin *pb.Node) {
	node := query.Nodes[nodeID]
	if node.NodeType == pb.Node_TABLE_SCAN && !node.IndexScanInfo.IsIndexScan && node.ObjRef.GetObjName() == "rowfetch_vector" {
		scan = node
	}
	if node.NodeType == pb.Node_JOIN && node.JoinType == pb.Node_INNER && len(node.Children) == 2 {
		left := countHnswSearches(query, node.Children[0])
		right := countHnswSearches(query, node.Children[1])
		if left+right == 1 {
			candidateJoin = node
		}
	}
	for _, child := range node.Children {
		childScan, childJoin := rowFetchVectorNodes(query, child)
		if childScan != nil {
			scan = childScan
		}
		if childJoin != nil {
			candidateJoin = childJoin
		}
	}
	return scan, candidateJoin
}

func TestVectorRowFetchKeepsCandidateFilter(t *testing.T) {
	for _, ivf := range []bool{false, true} {
		for _, limit := range []int{2, 10, 100} {
			t.Run(fmt.Sprintf("ivf=%v/limit=%d", ivf, limit), func(t *testing.T) {
				sql := fmt.Sprintf(`select id, v from rowfetch_vector where category = 3
					order by l2_distance(v,'[0,0]') limit %d by rank with option 'mode=post'`, limit)
				query := rowFetchVectorPlan(t, sql, ivf)
				scan, candidateJoin := rowFetchVectorNodes(query, query.Steps[0])
				require.NotNil(t, scan)
				require.NotNil(t, candidateJoin)
				require.Zero(t, rowFetchIndexJoins(query, query.Steps[0]))
				require.Len(t, candidateJoin.RuntimeFilterBuildList, 1)
				require.Len(t, scan.RuntimeFilterProbeList, 1)
				require.Equal(t, candidateJoin.RuntimeFilterBuildList[0].Tag, scan.RuntimeFilterProbeList[0].Tag)
			})
		}
	}
}

func TestVectorRowFetchIgnoresIndexHints(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		ivf       bool
	}{
		{"none", `select id, v from (select id, v, category from rowfetch_vector
			where category = 3 order by l2_distance(v,'[0,0]')
			limit 2 by rank with option 'mode=post') q order by category`, false},
		{"force index", `select id, v from (select id, v, category from rowfetch_vector force index (idx_category)
			where category = 3 order by l2_distance(v,'[0,0]')
			limit 2 by rank with option 'mode=post') q order by category`, false},
		{"force index for order by", `select id, v from (select id, v, category from rowfetch_vector force index for order by (idx_category)
			where category = 3 order by l2_distance(v,'[0,0]')
			limit 2 by rank with option 'mode=post') q order by category`, false},
		{"force index for join", `select id, v from rowfetch_vector force index for join (idx_category) where category = 3
			order by l2_distance(v,'[0,0]') limit 2000 by rank with option 'mode=post'`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := rowFetchVectorPlan(t, tc.sql, tc.ivf)
			require.Equal(t, 1, countHnswSearches(query, query.Steps[0]))
			scan, candidateJoin := rowFetchVectorNodes(query, query.Steps[0])
			require.NotNil(t, scan)
			require.NotNil(t, candidateJoin)
			require.Zero(t, rowFetchIndexJoins(query, query.Steps[0]))
		})
	}
}

func TestVectorRowFetchObservedEqualityStaysOnBaseScan(t *testing.T) {
	for _, tc := range []struct {
		name   string
		marked bool
	}{
		{name: "control"},
		{name: "row_fetch", marked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			addIndexHintChoiceTableForTest(mock)
			ctx := &equalityBoundContext{
				CompilerContext:  mock.CurrentContext(),
				rows:             100000,
				total:            100000,
				observed:         newEqualityObservation(100000, 13),
				prefixCandidates: 240, prefixTotal: 100000,
			}
			builder := NewQueryBuilder(pb.Query_SELECT, ctx, false, true)
			obj, table, err := builder.compCtx.Resolve("tpch", "index_hint_t", nil, nil)
			require.NoError(t, err)
			table.Indexes = table.Indexes[:1]
			vectorPos := int32(len(table.Cols))
			table.Cols = append(table.Cols, &pb.ColDef{Name: "v", Typ: pb.Type{Id: int32(types.T_array_float32), Width: 256}})
			table.Name2ColIndex["v"] = vectorPos
			tag := builder.genNewBindTag()
			column := GetColExpr(table.Cols[1].Typ, tag, 1)
			column.GetCol().Name = table.Cols[1].Name
			eq, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*pb.Expr{column, makePlan2Int32ConstExprWithType(500)})
			require.NoError(t, err)
			eq.Selectivity = 0.5
			vector := GetColExpr(table.Cols[vectorPos].Typ, tag, vectorPos)
			vector.GetCol().Name = "v"
			notNull, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*pb.Expr{vector})
			require.NoError(t, err)
			notNull.Selectivity = 1
			scan := &pb.Node{
				NodeType: pb.Node_TABLE_SCAN, ObjRef: obj, TableDef: table,
				BindingTags: []int32{tag}, FilterList: []*pb.Expr{eq, notNull},
				Stats: &pb.Stats{TableCnt: 100000, Outcnt: 50000, Selectivity: 0.5, Cost: 100000},
			}
			scanID := builder.appendNode(scan, NewBindContext(builder, nil))
			scan.Stats = &pb.Stats{TableCnt: 100000, Outcnt: 50000, Selectivity: 0.5, Cost: 100000}
			eq.Selectivity, notNull.Selectivity = 0.5, 1
			_, ctx.cachedIndex, err = builder.compCtx.ResolveIndexTableByRef(obj, table.Indexes[0].IndexTableName, nil, nil)
			require.NoError(t, err)
			ctx.GetStatsCache().Set(ctx.cachedIndex.TblId, newEqualityObservation(100000, 13))
			require.True(t, regularIndexFiltersHaveStableEvaluation(scan))
			refs := map[[2]int32]int{{tag, 0}: 1, {tag, 1}: 1, {tag, vectorPos}: 1}
			cost := builder.newEncodedRegularIndexCostContext(scan, refs)
			require.True(t, cost.valid)
			require.False(t, cost.indexCoversRequiredColumns(table.Indexes[0]))
			require.False(t, builder.isReusablePlan())
			require.False(t, builder.isScanProtected(scanID))
			require.True(t, catalog.IsRegularIndexAlgo(table.Indexes[0].IndexAlgo))
			require.False(t, indexUnsafeForRead(table.Indexes[0], table))
			require.True(t, regularIndexPrefixMetadataUsable(table.Indexes[0]))
			require.Nil(t, cost.matchPointBackfill(table.Indexes[0], false))
			require.Equal(t, []int32{0}, cost.matchDeferredPrefixBackfill(table.Indexes[0]))
			_, _, ok := builder.deferredIndexedEqualityRows(scan, table.Indexes[0], []int32{0}, &Snapshot{})
			require.True(t, ok)
			ctx.prefixCalls = 0
			require.False(t, builder.scanHintsForceIndexes(scan))
			require.Equal(t, float64(100000), scan.Stats.TableCnt)
			if tc.marked {
				builder.markVectorRowFetchScan(scanID)
			}
			selected, err := builder.applyIndicesForFilters(scanID, scan, refs, map[[2]int32]*pb.Expr{})
			require.NoError(t, err)
			if !tc.marked {
				// the ordinary scan reaches the deferred equality choice
				require.Positive(t, ctx.prefixCalls)
			}
			require.False(t, builder.indexOnlyAccess)
			if builder.qry.Nodes[selected].NodeType == pb.Node_JOIN {
				require.Equal(t, pb.Node_INDEX, builder.qry.Nodes[selected].JoinType)
			}
			if tc.marked {
				require.Equal(t, "TABLE_SCAN", builder.qry.Nodes[selected].NodeType.String(), "row fetch must stay on the base scan")
			} else {
				require.Equal(t, pb.Node_JOIN, builder.qry.Nodes[selected].NodeType)
				require.Equal(t, pb.Node_INDEX, builder.qry.Nodes[selected].JoinType)
			}
		})
	}
}
