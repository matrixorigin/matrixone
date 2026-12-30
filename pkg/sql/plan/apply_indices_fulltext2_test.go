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
	"encoding/json"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestFulltext2ParserFromParams(t *testing.T) {
	require.Equal(t, "", fulltext2ParserFromParams(""))
	require.Equal(t, "ngram", fulltext2ParserFromParams(`{"parser":"ngram"}`))
	require.Equal(t, "gojieba", fulltext2ParserFromParams(`{"parser":"gojieba","position_free":"true"}`))
	require.Equal(t, "", fulltext2ParserFromParams(`{no json`)) // malformed → default
	require.Equal(t, "", fulltext2ParserFromParams(`{"other":"x"}`))
}

func TestFulltext2PositionFreeFromParams(t *testing.T) {
	require.False(t, fulltext2PositionFreeFromParams(""))
	require.True(t, fulltext2PositionFreeFromParams(`{"position_free":"true"}`))
	require.False(t, fulltext2PositionFreeFromParams(`{"position_free":"false"}`))
	require.False(t, fulltext2PositionFreeFromParams(`{bad json`))
	require.False(t, fulltext2PositionFreeFromParams(`{"parser":"ngram"}`))
}

func ft2ScanNode(indexName, storeTbl, metaTbl string) *plan.Node {
	return &plan.Node{
		ObjRef: &plan.ObjectRef{SchemaName: "db"},
		TableDef: &plan.TableDef{
			Indexes: []*plan.IndexDef{
				{IndexName: indexName, IndexAlgoTableType: catalog.FullText2Index_TblType_Storage, IndexTableName: storeTbl},
				{IndexName: indexName, IndexAlgoTableType: catalog.FullText2Index_TblType_Metadata, IndexTableName: metaTbl},
			},
		},
	}
}

func TestFindFulltext2IndexTables(t *testing.T) {
	b := &QueryBuilder{}
	node := ft2ScanNode("ft2idx", "__store", "__meta")
	idxdef := &plan.IndexDef{IndexName: "ft2idx"}

	store, meta, ok := b.findFulltext2IndexTables(node, idxdef)
	require.True(t, ok)
	require.Equal(t, "__store", store)
	require.Equal(t, "__meta", meta)

	// nil guards.
	_, _, ok = b.findFulltext2IndexTables(nil, idxdef)
	require.False(t, ok)
	_, _, ok = b.findFulltext2IndexTables(node, nil)
	require.False(t, ok)

	// only the storage sibling present → incomplete → ok=false.
	partial := &plan.Node{TableDef: &plan.TableDef{Indexes: []*plan.IndexDef{
		{IndexName: "ft2idx", IndexAlgoTableType: catalog.FullText2Index_TblType_Storage, IndexTableName: "__store"},
	}}}
	_, _, ok = b.findFulltext2IndexTables(partial, idxdef)
	require.False(t, ok)
}

func TestBuildFulltext2SearchCfg(t *testing.T) {
	b := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	node := ft2ScanNode("ft2idx", "__store", "__meta")

	// positional index, NL mode → cfg JSON with parser.
	idxdef := &plan.IndexDef{IndexName: "ft2idx", IndexAlgoParams: `{"parser":"ngram"}`}
	cfg, err := b.buildFulltext2SearchCfg(node, idxdef, int64(tree.FULLTEXT_NL))
	require.NoError(t, err)
	var m map[string]string
	require.NoError(t, json.Unmarshal([]byte(cfg), &m))
	require.Equal(t, "db", m["db"])
	require.Equal(t, "__store", m["index"])
	require.Equal(t, "__meta", m["metadata"])
	require.Equal(t, "ngram", m["parser"])

	// tables not found → error.
	_, err = b.buildFulltext2SearchCfg(node, &plan.IndexDef{IndexName: "missing"}, int64(tree.FULLTEXT_NL))
	require.ErrorContains(t, err, "not found")

	// POSITION_FREE index + non-BM25 mode → rejected.
	pf := &plan.IndexDef{IndexName: "ft2idx", IndexAlgoParams: `{"position_free":"true"}`}
	_, err = b.buildFulltext2SearchCfg(node, pf, int64(tree.FULLTEXT_NL))
	require.ErrorContains(t, err, "POSITION_FREE")

	// POSITION_FREE index + BM25 mode → allowed.
	cfg, err = b.buildFulltext2SearchCfg(node, pf, int64(tree.FULLTEXT_BM25))
	require.NoError(t, err)
	require.Contains(t, cfg, "__store")
}

func fulltext2MatchFilter(fn *plan.Function) *plan.Expr {
	return &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: fn},
	}
}

func fulltext2ColumnExpr(tag, pos int32, name string, typ plan.Type) *plan.Expr {
	return &plan.Expr{
		Typ: typ,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: tag,
			ColPos: pos,
			Name:   name,
		}},
	}
}

func newFulltext2CoveredFixture(t *testing.T, withIncludeFilter, withSort bool) (*QueryBuilder, int32, *plan.Node, *plan.Node, *plan.IndexDef) {
	t.Helper()

	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	ctx := NewBindContext(builder, nil)
	tableDef := &plan.TableDef{
		Name: "docs",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64), Width: 64}},
			{Name: "body", Typ: plan.Type{Id: int32(types.T_text)}},
			{Name: "title", Typ: plan.Type{Id: int32(types.T_varchar), Width: 128}},
		},
		Name2ColIndex: map[string]int32{"id": 0, "body": 1, "title": 2},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	}
	idxdef := &plan.IndexDef{
		IndexName:          "ft2_docs",
		IndexAlgo:          catalog.MoIndexFullText2Algo.ToString(),
		IndexAlgoTableType: catalog.FullText2Index_TblType_Storage,
		IndexTableName:     "__ft2_docs_store",
		IndexAlgoParams:    `{"parser":"ngram"}`,
		IncludedColumns:    []string{"title"},
		Parts:              []string{"body"},
		TableExist:         true,
	}
	metaDef := &plan.IndexDef{
		IndexName:          idxdef.IndexName,
		IndexAlgo:          idxdef.IndexAlgo,
		IndexAlgoTableType: catalog.FullText2Index_TblType_Metadata,
		IndexTableName:     "__ft2_docs_meta",
		IndexAlgoParams:    idxdef.IndexAlgoParams,
		TableExist:         true,
	}
	tableDef.Indexes = []*plan.IndexDef{idxdef, metaDef}

	tag := builder.genNewBindTag()
	match := ft2TestMatch("hello", 0, tag, "body")
	match.Args[2].GetCol().ColPos = 1
	filters := []*plan.Expr{fulltext2MatchFilter(match)}
	if withIncludeFilter {
		filters = append(filters, &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: "="},
				Args: []*plan.Expr{
					fulltext2ColumnExpr(tag, 0, "id", tableDef.Cols[0].Typ),
					makePlan2Int64ConstExprWithType(7),
				},
			}},
		})
	}
	scan := &plan.Node{
		NodeType:    plan.Node_TABLE_SCAN,
		TableDef:    tableDef,
		ObjRef:      &plan.ObjectRef{SchemaName: "db", ObjName: "docs"},
		BindingTags: []int32{tag},
		FilterList:  filters,
		Stats:       &plan.Stats{},
	}
	scanID := builder.appendNode(scan, ctx)

	project := &plan.Node{
		NodeType: plan.Node_PROJECT,
		ProjectList: []*plan.Expr{
			fulltext2ColumnExpr(tag, 0, "id", tableDef.Cols[0].Typ),
			fulltext2MatchFilter(match),
			fulltext2ColumnExpr(tag, 2, "title", tableDef.Cols[2].Typ),
		},
	}
	if withSort {
		sort := &plan.Node{NodeType: plan.Node_SORT, Children: []int32{scanID}, Stats: &plan.Stats{}}
		sortID := builder.appendNode(sort, ctx)
		project.Children = []int32{sortID}
	} else {
		project.Children = []int32{scanID}
	}
	projectID := builder.appendNode(project, ctx)
	return builder, projectID, project, scan, idxdef
}

func TestFulltext2CoveredProjectionUsesTVFOutputs(t *testing.T) {
	for _, tc := range []struct {
		name              string
		withIncludeFilter bool
		withSort          bool
		wantArgs          int
	}{
		{name: "implicit score sort", wantArgs: 3},
		{name: "include prefilter and explicit sort", withIncludeFilter: true, withSort: true, wantArgs: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, projectID, project, scan, idxdef := newFulltext2CoveredFixture(t, tc.withIncludeFilter, tc.withSort)
			filterIDs, filterDefs := builder.getFullTextMatchFiltersFromScanNode(scan)
			require.Equal(t, []int32{0}, filterIDs)
			require.Len(t, filterDefs, 1)
			projectIDs, projectDefs := builder.getFullTextMatchFromProject(project, scan)
			require.Equal(t, []int32{1}, projectIDs)
			require.Len(t, projectDefs, 1)
			var sortNode *plan.Node
			if tc.withSort {
				sortNode = builder.qry.Nodes[project.Children[0]]
			}
			if tc.withIncludeFilter {
				_, _, residual, err := buildFilterPredicateJSON(scan.FilterList[1:], scan, []string{"title"}, "id", true)
				require.NoError(t, err)
				require.Empty(t, residual)
			}

			newID, err := builder.applyIndicesForProjectionUsingFullTextIndex(
				projectID, project, sortNode, scan,
				[]int32{0}, []*plan.IndexDef{idxdef},
				[]int32{1}, []*plan.IndexDef{idxdef},
				nil, nil, nil, nil,
			)
			require.NoError(t, err)
			require.Equal(t, projectID, newID)
			require.Empty(t, scan.FilterList)

			if sortNode == nil {
				sortNode = builder.qry.Nodes[project.Children[0]]
			}
			require.Equal(t, plan.Node_SORT, sortNode.NodeType)
			search := builder.qry.Nodes[sortNode.Children[0]]
			require.Equal(t, plan.Node_FUNCTION_SCAN, search.NodeType)
			require.Equal(t, fulltext2_search_func_name, search.TableDef.TblFunc.Name)
			require.Len(t, search.TblFuncExprList, tc.wantArgs)
			require.Equal(t, scan.TableDef.Cols[0].Typ.Id, search.TableDef.Cols[0].Typ.Id)

			pk := project.ProjectList[0].GetCol()
			require.NotNil(t, pk)
			require.Equal(t, search.BindingTags[0], pk.RelPos)
			require.Equal(t, int32(0), pk.ColPos)
			score := project.ProjectList[1].GetCol()
			require.NotNil(t, score)
			require.Equal(t, search.BindingTags[0], score.RelPos)
			require.Equal(t, int32(1), score.ColPos)
			included := project.ProjectList[2].GetCol()
			require.NotNil(t, included)
			require.Equal(t, search.BindingTags[0], included.RelPos)
			require.Equal(t, int32(2), included.ColPos)
			if tc.withIncludeFilter {
				require.Contains(t, search.TblFuncExprList[3].GetLit().GetSval(), `"col":-1`)
			}
		})
	}
}

func newFulltext2JoinChildFixture(t *testing.T, matchOnRight bool) (*QueryBuilder, int32) {
	t.Helper()

	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	ctx := NewBindContext(builder, nil)
	newTableDef := func(name string) *plan.TableDef {
		indexName := "ft2_" + name
		storage := &plan.IndexDef{
			IndexName:          indexName,
			IndexAlgo:          catalog.MoIndexFullText2Algo.ToString(),
			IndexAlgoTableType: catalog.FullText2Index_TblType_Storage,
			IndexTableName:     "__" + indexName + "_store",
			IndexAlgoParams:    `{"parser":"ngram"}`,
			Parts:              []string{"body"},
			TableExist:         true,
		}
		metadata := &plan.IndexDef{
			IndexName:          indexName,
			IndexAlgo:          storage.IndexAlgo,
			IndexAlgoTableType: catalog.FullText2Index_TblType_Metadata,
			IndexTableName:     "__" + indexName + "_meta",
			IndexAlgoParams:    storage.IndexAlgoParams,
			Parts:              []string{"body"},
			TableExist:         true,
		}
		return &plan.TableDef{
			Name: name,
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64), Width: 64}},
				{Name: "body", Typ: plan.Type{Id: int32(types.T_text)}},
			},
			Name2ColIndex: map[string]int32{"id": 0, "body": 1},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			Indexes:       []*plan.IndexDef{storage, metadata},
		}
	}

	leftDef := newTableDef("left_docs")
	rightDef := newTableDef("right_docs")
	leftTag := builder.genNewBindTag()
	rightTag := builder.genNewBindTag()
	matchTag := leftTag
	if matchOnRight {
		matchTag = rightTag
	}
	match := ft2TestMatch("hello", 0, matchTag, "body")
	match.Args[2].GetCol().ColPos = 1
	wrapped := fulltext2ComparisonExpr(">", ft2TestExpr(match), makePlan2Float64ConstExprWithType(0.01))
	newScan := func(tableDef *plan.TableDef, tag int32, filters []*plan.Expr) *plan.Node {
		return &plan.Node{
			NodeType:    plan.Node_TABLE_SCAN,
			TableDef:    tableDef,
			ObjRef:      &plan.ObjectRef{SchemaName: "db", ObjName: tableDef.Name},
			BindingTags: []int32{tag},
			FilterList:  filters,
			Stats:       &plan.Stats{TableCnt: 1000, Outcnt: 100, Selectivity: 0.1, Cost: 1000},
		}
	}
	var leftFilters, rightFilters []*plan.Expr
	if matchOnRight {
		rightFilters = []*plan.Expr{wrapped}
	} else {
		leftFilters = []*plan.Expr{wrapped}
	}
	leftScanID := builder.appendNode(newScan(leftDef, leftTag, leftFilters), ctx)
	rightScanID := builder.appendNode(newScan(rightDef, rightTag, rightFilters), ctx)
	joinCond, err := BindFuncExprImplByPlanExpr(context.Background(), "=", []*plan.Expr{
		fulltext2ColumnExpr(leftTag, 0, "id", leftDef.Cols[0].Typ),
		fulltext2ColumnExpr(rightTag, 0, "id", rightDef.Cols[0].Typ),
	})
	require.NoError(t, err)
	joinID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		Children: []int32{leftScanID, rightScanID},
		JoinType: plan.Node_INNER,
		OnList:   []*plan.Expr{joinCond},
	}, ctx)
	return builder, joinID
}

func countFulltext2SearchNodes(builder *QueryBuilder, nodeID int32) int {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) || builder.qry.Nodes[nodeID] == nil {
		return 0
	}
	node := builder.qry.Nodes[nodeID]
	count := 0
	if node.NodeType == plan.Node_FUNCTION_SCAN && node.TableDef != nil && node.TableDef.TblFunc != nil &&
		node.TableDef.TblFunc.Name == fulltext2_search_func_name {
		count++
	}
	for _, childID := range node.Children {
		count += countFulltext2SearchNodes(builder, childID)
	}
	return count
}

func TestFulltext2WrappedMatchJoinChild(t *testing.T) {
	for _, matchOnRight := range []bool{false, true} {
		t.Run(map[bool]string{false: "left", true: "right"}[matchOnRight], func(t *testing.T) {
			builder, joinID := newFulltext2JoinChildFixture(t, matchOnRight)
			joinNode := builder.qry.Nodes[joinID]
			originalMatchedScanID := joinNode.Children[0]
			if matchOnRight {
				originalMatchedScanID = joinNode.Children[1]
			}

			newID, err := builder.applyIndicesForJoins(joinID, joinNode, map[[2]int32]int{}, map[[2]int32]*plan.Expr{})
			require.NoError(t, err)
			require.Equal(t, joinID, newID)

			matchedChildID := builder.qry.Nodes[joinID].Children[0]
			if matchOnRight {
				matchedChildID = builder.qry.Nodes[joinID].Children[1]
			}
			require.NotEqual(t, originalMatchedScanID, matchedChildID)
			matchedChild := builder.qry.Nodes[matchedChildID]
			require.Equal(t, plan.Node_FILTER, matchedChild.NodeType)
			require.Len(t, matchedChild.FilterList, 1)
			require.False(t, exprCallsFunc(matchedChild.FilterList[0], "fulltext_match"))
			require.Len(t, matchedChild.Children, 1)
			require.Equal(t, plan.Node_JOIN, builder.qry.Nodes[matchedChild.Children[0]].NodeType)
			require.Equal(t, 1, countFulltext2SearchNodes(builder, matchedChildID))
		})
	}
}

func TestFulltext2CoveredProjectionDeclinesUncoveredColumn(t *testing.T) {
	builder, projectID, project, scan, idxdef := newFulltext2CoveredFixture(t, false, false)
	project.ProjectList = append(project.ProjectList, fulltext2ColumnExpr(scan.BindingTags[0], 1, "body", scan.TableDef.Cols[1].Typ))

	newID, err := builder.applyIndicesForProjectionUsingFullTextIndex(
		projectID, project, nil, scan,
		[]int32{0}, []*plan.IndexDef{idxdef},
		[]int32{1}, []*plan.IndexDef{idxdef},
		nil, nil, nil, nil,
	)
	require.NoError(t, err)
	require.Equal(t, projectID, newID)
	sort := builder.qry.Nodes[project.Children[0]]
	require.Equal(t, plan.Node_SORT, sort.NodeType)
	join := builder.qry.Nodes[sort.Children[0]]
	require.Equal(t, plan.Node_JOIN, join.NodeType)
	require.Equal(t, plan.Node_TABLE_SCAN, builder.qry.Nodes[join.Children[0]].NodeType)
	require.Equal(t, plan.Node_FUNCTION_SCAN, builder.qry.Nodes[join.Children[1]].NodeType)
}

func TestFulltext2MatchUsesBoundColumns(t *testing.T) {
	builder, _, _, scan, upperIndex := newFulltext2CoveredFixture(t, false, false)
	tag := scan.BindingTags[0]
	scan.TableDef.Cols[1].Name = "Ɤ"
	scan.TableDef.Cols[2].Name = "ɤ"
	upperIndex.Parts = []string{"Ɤ"}
	lowerIndex := DeepCopyIndexDef(upperIndex)
	lowerIndex.IndexName = "ft2_lower"
	lowerIndex.Parts = []string{"ɤ"}
	scan.TableDef.Indexes = append(scan.TableDef.Indexes, lowerIndex)

	upper := ft2TestMatch("needle", 0, tag, "docs.Ɤ")
	upper.Args[2].GetCol().ColPos = 1
	lower := ft2TestMatch("needle", 0, tag, "ɤ")
	lower.Args[2].GetCol().ColPos = 2
	require.Same(t, upperIndex, builder.findMatchFullTextIndex(upper, scan))
	require.Same(t, lowerIndex, builder.findMatchFullTextIndex(lower, scan))
	require.False(t, builder.equalsFullTextMatchFunc(upper, lower))

	unqualified := ft2TestMatch("needle", 0, tag, "Ɤ")
	unqualified.Args[2].GetCol().ColPos = 1
	require.True(t, builder.equalsFullTextMatchFunc(upper, unqualified))
}

func fulltext2ComparisonExpr(op string, left, right *plan.Expr) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: op},
			Args: []*plan.Expr{left, right},
		}},
	}
}

func TestFulltext2MatchShapeHelpers(t *testing.T) {
	match := ft2TestMatch("hello", 0, 1, "body")
	matchExpr := ft2TestExpr(match)
	wrapped := &plan.Expr{
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "round"},
			Args: []*plan.Expr{matchExpr},
		}},
	}
	list := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
		wrapped,
		makePlan2Int64ConstExprWithType(1),
	}}}}

	require.True(t, exprCallsFunc(list, "fulltext_match"))
	require.False(t, exprCallsFunc(nil, "fulltext_match"))
	require.False(t, exprCallsFunc(makePlan2StringConstExprWithType("plain"), "fulltext_match"))
	matches := collectNestedFullTextMatches(list, nil)
	require.Len(t, matches, 1)
	require.Same(t, matchExpr, matches[0])
	require.Empty(t, collectNestedFullTextMatches(nil, nil))

	replaced := replaceScoreFnInExprBy(list, func(fn *plan.Function) *plan.Expr {
		if fn != nil && fn.Func != nil && fn.Func.ObjName == "fulltext_match" {
			return makePlan2Float32ConstExprWithType(0.75)
		}
		return nil
	})
	require.NotNil(t, replaced.GetList())
	require.Equal(t, float32(0.75), replaced.GetList().List[0].GetF().Args[0].GetLit().GetFval())
	require.Nil(t, replaceScoreFnInExprBy(nil, nil))

	for _, name := range []string{"round", "cast", "floor", "ceil"} {
		expr := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: name},
			Args: []*plan.Expr{matchExpr},
		}}}
		require.Same(t, matchExpr, monotoneWrappedFullTextMatch(expr), name)
	}
	require.Same(t, matchExpr, monotoneWrappedFullTextMatch(matchExpr))
	require.Nil(t, monotoneWrappedFullTextMatch(nil))
	require.Nil(t, monotoneWrappedFullTextMatch(&plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "round"},
	}}}))
	require.Nil(t, monotoneWrappedFullTextMatch(&plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "sqrt"},
		Args: []*plan.Expr{matchExpr},
	}}}))
}

func TestFulltext2DrivingMatchAndLiteralGuards(t *testing.T) {
	match := ft2TestMatch("hello", 0, 1, "body")
	matchExpr := ft2TestExpr(match)
	value := makePlan2Float64ConstExprWithType(0.5)

	require.Len(t, collectDrivingFullText2Matches(fulltext2ComparisonExpr(">", matchExpr, value), nil), 1)
	require.Len(t, collectDrivingFullText2Matches(fulltext2ComparisonExpr(">=", matchExpr, value), nil), 1)
	require.Len(t, collectDrivingFullText2Matches(fulltext2ComparisonExpr("<", value, matchExpr), nil), 1)
	require.Len(t, collectDrivingFullText2Matches(fulltext2ComparisonExpr("<=", value, matchExpr), nil), 1)
	require.Len(t, collectDrivingFullText2Matches(fulltext2ComparisonExpr("and",
		fulltext2ComparisonExpr(">", matchExpr, value),
		fulltext2ComparisonExpr(">=", matchExpr, value)), nil), 2)
	for _, expr := range []*plan.Expr{
		fulltext2ComparisonExpr(">=", matchExpr, makePlan2Float64ConstExprWithType(0)),
		fulltext2ComparisonExpr(">", matchExpr, makePlan2Float64ConstExprWithType(-1)),
		fulltext2ComparisonExpr("<", matchExpr, value),
		fulltext2ComparisonExpr(">", value, matchExpr),
		fulltext2ComparisonExpr(">=", value, matchExpr),
		fulltext2ComparisonExpr(">", matchExpr, makePlan2StringConstExprWithType("0.5")),
		fulltext2ComparisonExpr(">", makePlan2StringConstExprWithType("0.5"), value),
	} {
		require.Empty(t, collectDrivingFullText2Matches(expr, nil))
	}

	for _, tc := range []struct {
		expr *plan.Expr
		want float64
	}{
		{makePlan2Int64ConstExprWithType(-2), -2},
		{makePlan2Uint64ConstExprWithType(3), 3},
		{makePlan2Float32ConstExprWithType(0.25), 0.25},
		{makePlan2Float64ConstExprWithType(0.75), 0.75},
	} {
		got, ok := constValueAsFloat(tc.expr)
		require.True(t, ok)
		require.Equal(t, tc.want, got)
	}
	for _, expr := range []*plan.Expr{nil, makePlan2StringConstExprWithType("not numeric"), matchExpr} {
		_, ok := constValueAsFloat(expr)
		require.False(t, ok)
	}
}

func TestFulltext2WrappedMatchDiscovery(t *testing.T) {
	builder, _, project, scan, idxdef := newFulltext2CoveredFixture(t, false, false)
	tag := scan.BindingTags[0]
	second := ft2TestMatch("other", 0, tag, "body")
	scan.FilterList = append(scan.FilterList, fulltext2ComparisonExpr(">", ft2TestExpr(second), makePlan2Float64ConstExprWithType(0.5)))
	project.ProjectList = append(project.ProjectList, &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "round"},
		Args: []*plan.Expr{ft2TestExpr(second)},
	}}})

	gotExprs, gotDefs := builder.getWrappedFullText2Matches(project, scan, []int32{0}, []int32{1})
	require.Len(t, gotExprs, 1)
	require.Len(t, gotDefs, 1)
	require.Same(t, second, gotExprs[0].GetF())
	require.Same(t, idxdef, gotDefs[0])

	upperBuilder, _, upperProject, upperScan, _ := newFulltext2CoveredFixture(t, false, false)
	upperMatch := ft2TestMatch("upper", 0, upperScan.BindingTags[0], "body")
	upperScan.FilterList = []*plan.Expr{fulltext2ComparisonExpr("<", ft2TestExpr(upperMatch), makePlan2Float64ConstExprWithType(0.5))}
	upperProject.ProjectList = nil
	gotExprs, gotDefs = upperBuilder.getWrappedFullText2Matches(upperProject, upperScan, nil, nil)
	require.Empty(t, gotExprs)
	require.Empty(t, gotDefs)

	classicBuilder, _, classicProject, classicScan, _ := newFulltext2CoveredFixture(t, false, false)
	classicScan.TableDef.Indexes[0].IndexAlgo = catalog.MOIndexFullTextAlgo.ToString()
	classicMatch := ft2TestMatch("classic", 0, classicScan.BindingTags[0], "body")
	classicProject.ProjectList = []*plan.Expr{{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "round"},
		Args: []*plan.Expr{ft2TestExpr(classicMatch)},
	}}}}
	gotExprs, gotDefs = classicBuilder.getWrappedFullText2Matches(classicProject, classicScan, nil, nil)
	require.Empty(t, gotExprs)
	require.Empty(t, gotDefs)

	malformedBuilder, _, malformedProject, malformedScan, _ := newFulltext2CoveredFixture(t, false, false)
	malformedProject.ProjectList = []*plan.Expr{{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "fulltext_match"},
		Args: []*plan.Expr{makePlan2StringConstExprWithType("missing mode")},
	}}}}
	gotExprs, gotDefs = malformedBuilder.getWrappedFullText2Matches(malformedProject, malformedScan, nil, nil)
	require.Empty(t, gotExprs)
	require.Empty(t, gotDefs)

	gotExprs, gotDefs = builder.getWrappedFullText2Matches(nil, nil, nil, nil)
	require.Empty(t, gotExprs)
	require.Empty(t, gotDefs)
}

func TestFulltext2ServingAndCoverageHelpers(t *testing.T) {
	match := ft2TestMatch("hello", 0, 1, "body")
	builder := &QueryBuilder{}
	served := []fulltextServedMatch{{fn: match, nodeID: 1, fulltext2: true}}
	require.True(t, builder.isServedFullText2Match(match, served))
	require.False(t, builder.isServedFullText2Match(nil, served))
	require.False(t, builder.isServedFullText2Match(&plan.Function{Func: &plan.ObjectRef{ObjName: "other"}}, served))
	require.False(t, builder.isServedFullText2Match(match, []fulltextServedMatch{{fn: match}}))

	scoreNode := &plan.Node{
		BindingTags: []int32{7},
		TableDef:    &plan.TableDef{Cols: []*plan.ColDef{{}, {Typ: plan.Type{Id: int32(types.T_float32)}}}},
	}
	scoreBuilder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{scoreNode}}}
	scoreRef := scoreBuilder.fullText2ScoreColRef(0)
	require.NotNil(t, scoreRef)
	require.Equal(t, int32(7), scoreRef.GetCol().RelPos)
	require.Equal(t, int32(1), scoreRef.GetCol().ColPos)
	invalidBuilder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{
		{},
		{TableDef: &plan.TableDef{Cols: []*plan.ColDef{{}, {}}}},
		{TableDef: &plan.TableDef{Cols: []*plan.ColDef{{}, {Typ: plan.Type{Id: int32(types.T_float32)}}}}},
	}}}
	require.Nil(t, invalidBuilder.fullText2ScoreColRef(-1))
	require.Nil(t, invalidBuilder.fullText2ScoreColRef(0))
	require.Nil(t, invalidBuilder.fullText2ScoreColRef(1))
	require.Nil(t, invalidBuilder.fullText2ScoreColRef(2))

	list := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{ft2TestExpr(match)}}}}
	require.True(t, hasUnservedFullText2Match(list, func(*plan.Function) bool { return false }))
	require.False(t, hasUnservedFullText2Match(list, func(*plan.Function) bool { return true }))
	require.False(t, hasUnservedFullText2Match(nil, func(*plan.Function) bool { return false }))
	require.False(t, hasUnservedFullText2Match(makePlan2Int64ConstExprWithType(1), func(*plan.Function) bool { return false }))

	coveredBuilder, _, _, scan, _ := newFulltext2CoveredFixture(t, false, false)
	coveredMatch := ft2TestMatch("covered", 0, scan.BindingTags[0], "body")
	require.True(t, coveredBuilder.exprHasFullText2Match(ft2TestExpr(coveredMatch), scan))
	scan.TableDef.Indexes[0].IndexAlgo = catalog.MOIndexFullTextAlgo.ToString()
	require.False(t, coveredBuilder.exprHasFullText2Match(ft2TestExpr(coveredMatch), scan))
	require.False(t, coveredBuilder.exprHasFullText2Match(nil, scan))

	require.True(t, isProjIndexPosition([]int32{1, 3}, 3))
	require.False(t, isProjIndexPosition([]int32{1, 3}, 2))

	scanTag := int32(10)
	otherTag := int32(11)
	expr := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
		fulltext2ColumnExpr(scanTag, 0, "", plan.Type{Id: int32(types.T_int64)}),
		{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: "pair"}, Args: []*plan.Expr{
			fulltext2ColumnExpr(scanTag, 2, "", plan.Type{Id: int32(types.T_varchar)}),
			fulltext2ColumnExpr(otherTag, 0, "other", plan.Type{Id: int32(types.T_int64)}),
		}}}},
	}}}}
	var positions []int32
	require.True(t, visitFulltextBaseColRefs(expr, scanTag, func(col *plan.ColRef) bool {
		positions = append(positions, col.ColPos)
		return true
	}))
	require.Equal(t, []int32{0, 2}, positions)
	require.False(t, visitFulltextBaseColRefs(expr, scanTag, func(*plan.ColRef) bool { return false }))
}

func TestFulltext2IndexNodeAndPkHelpers(t *testing.T) {
	fixtureBuilder, _, _, scan, _ := newFulltext2CoveredFixture(t, false, false)
	require.Equal(t, "id", fulltext2PeelablePkColName(scan))
	scan.TableDef.Cols[0].Typ.Id = int32(types.T_text)
	require.Empty(t, fulltext2PeelablePkColName(scan))
	noPk := &plan.Node{TableDef: &plan.TableDef{Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}}}}}
	require.Empty(t, fulltext2PeelablePkColName(noPk))

	typ, ok := baseColTypeByName(scan, "TITLE")
	require.True(t, ok)
	require.Equal(t, int32(types.T_varchar), typ.Id)
	_, ok = baseColTypeByName(scan, "missing")
	require.False(t, ok)
	_, ok = baseColTypeByName(nil, "title")
	require.False(t, ok)

	ctx := NewBindContext(fixtureBuilder, nil)
	nodeID, err := fixtureBuilder.buildFulltext2SearchNode(ctx, []*plan.Expr{
		makePlan2StringConstExprWithType("{}"),
		makePlan2StringConstExprWithType("hello"),
		makePlan2Int64ConstExprWithType(0),
	}, nil)
	require.NoError(t, err)
	require.Equal(t, plan.Node_FUNCTION_SCAN, fixtureBuilder.qry.Nodes[nodeID].NodeType)
	require.Equal(t, fulltext2_search_func_name, fixtureBuilder.qry.Nodes[nodeID].TableDef.TblFunc.Name)
	require.Len(t, ft2SearchBaseColDefs(), 2)
}

func TestFulltext2ProjectionWithoutIndexBecomesScore(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	tag := builder.genNewBindTag()
	scan := &plan.Node{
		TableDef: &plan.TableDef{
			Name: "docs",
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "body", Typ: plan.Type{Id: int32(types.T_text)}},
			},
			Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
		},
		BindingTags: []int32{tag},
	}
	project := &plan.Node{ProjectList: []*plan.Expr{
		fulltext2MatchFilter(ft2TestMatch("hello", 0, tag, "body")),
	}}
	ids, defs := builder.getFullTextMatchFromProject(project, scan)
	require.Empty(t, ids)
	require.Empty(t, defs)
	require.Equal(t, "fulltext_match_score", project.ProjectList[0].GetF().Func.ObjName)
}

func newFulltext2ScoreOptimizer() *issue24822Optimizer {
	opt := newIssue24822Optimizer()
	ft := opt.ctx.tables["ft"]
	store := ft.Indexes[0]
	store.IndexAlgo = catalog.MoIndexFullText2Algo.ToString()
	store.IndexAlgoTableType = catalog.FullText2Index_TblType_Storage
	store.IncludedColumns = []string{"base_id"}
	meta := *store
	meta.IndexAlgoTableType = catalog.FullText2Index_TblType_Metadata
	meta.IndexTableName += "_meta"
	ft.Indexes = append(ft.Indexes, &meta)

	// PREPARE records dependencies on both physical index tables.
	opt.ctx.objects[meta.IndexTableName] = &plan.ObjectRef{SchemaName: "tpch", ObjName: meta.IndexTableName}
	opt.ctx.tables[meta.IndexTableName] = &plan.TableDef{Name: meta.IndexTableName}
	return opt
}

func TestFulltext2StableTopKScore(t *testing.T) {
	cfg := makePlan2StringConstExprWithType(`{"parser":"gojieba"}`)
	pattern := makePlan2StringConstExprWithType("cat dog")
	param := &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{}}}
	bm25 := makePlan2Int64ConstExprWithType(int64(tree.FULLTEXT_BM25))
	boolean := makePlan2Int64ConstExprWithType(int64(tree.FULLTEXT_BOOLEAN))
	require.False(t, fulltext2StableTopKScore([]*plan.Expr{cfg, pattern, bm25}))
	require.False(t, fulltext2StableTopKScore([]*plan.Expr{cfg, param, boolean}))
	require.False(t, fulltext2StableTopKScore([]*plan.Expr{cfg, param, bm25}))
}

func TestFulltext2ExplicitScoreLimit(t *testing.T) {
	const match = "match(title, body) against('hello' in boolean mode)"
	const page = " order by score desc limit 2"
	for _, path := range []struct{ name, column string }{
		{"covered", "base_id"},
		{"lookup", "title"},
	} {
		t.Run(path.name, func(t *testing.T) {
			cols := "ft.id, " + path.column + ", " + match + " as score"
			query := "select " + cols + " from ft where " + match
			withPattern := func(pattern string) string {
				return strings.ReplaceAll(query, "'hello' in boolean mode", pattern)
			}
			for _, tc := range []struct {
				name, sql string
				want      int // -1 leaves the TVF unbounded
			}{
				{"alias", query + page, 2},
				{"two boolean terms", withPattern("'cat dog' in boolean mode") + page, 2},
				{"less first", withPattern("'<cat dog' in boolean mode") + page, -1},
				{"less second", withPattern("'cat <dog' in boolean mode") + page + " offset 1", -1},
				{"greater first", withPattern("'>cat dog' in boolean mode") + page + " offset 1", -1},
				{"greater second", withPattern("'cat >dog' in boolean mode") + page, -1},
				{"both weighted", withPattern("'<cat >dog' in boolean mode") + page, -1},
				{"grouped", withPattern("'(cat dog)' in boolean mode") + page, -1},
				{"two bm25 terms", withPattern("'cat dog' in bm25 mode") + page, 2},
				{"phrase", withPattern("'cat dog fox'") + page, 2},
				{"boolean disjunction", withPattern("'cat dog fox' in boolean mode") + page, -1},
				{"bm25 disjunction", withPattern("'cat dog fox' in bm25 mode") + page + " offset 1", -1},
				{"bm25 separators", withPattern("'cat-dog-fox' in bm25 mode") + page, -1},
				{"bm25 ngrams", withPattern("'一二三四五六七' in bm25 mode") + page, -1},
				{"bound boolean", "prepare p from \"" + withPattern("? in boolean mode") + page + "\"", -1},
				{"bound bm25", "prepare p from \"" + withPattern("? in bm25 mode") + page + " offset 1\"", -1},
				{"match", query + " order by " + match + " desc limit 2", 2},
				{"offset", query + page + " offset 1", 3},
				{"include", query + " and base_id = '1'" + page, 2},
				{"include offset", query + " and base_id = '1'" + page + " offset 1", 3},
				{"pk", query + " and ft.id > '1'" + page, 2},
				{"pk offset", query + " and ft.id > '1'" + page + " offset 1", 3},
				{"include implicit", query + " and base_id = '1' limit 2 offset 1", 3},
				{"pk implicit", query + " and ft.id > '1' limit 2 offset 1", 3},
				{"include residual", query + " and base_id = '1' and title <> 'excluded'" + page, -1},
				{"include secondary", query + " and base_id = '1' order by score desc, ft.id limit 2", -1},
				{"include range", query + " and base_id = '1' and " + match + " > 0.1" + page, -1},
				{"zero", query + " order by score desc limit 0", 0},
				{"secondary", query + " order by score desc, ft.id limit 2", -1},
				{"ascending", query + " order by score asc limit 2", -1},
				{"other column", query + " order by ft.id desc limit 2", -1},
				{"expression", query + " order by score + 1 desc limit 2", -1},
				{"unbounded", query + " order by score desc", -1},
				{"overflow", query + " order by score desc limit 18446744073709551615 offset 1", -1},
				{"max", query + " order by score desc limit 2147483647", 2147483647},
				{"too large", query + " order by score desc limit 2147483647 offset 1", -1},
				{"prepared", "prepare p from \"" + query + " order by score desc limit ?\"", -1},
				{"dynamic offset", "prepare p from \"" + query + page + " offset ?\"", -1},
				{"residual", query + " and title <> 'excluded'" + page, -1},
				{"range", query + " and " + match + " > 0.1" + page, -1},
				{"intersection", query + " and match(title, body) against('world')" + page, -1},
				{"found rows", "select sql_calc_found_rows " + cols + " from ft where " + match + page, -1},
				{"user join", "select " + cols + " from ft join t on ft.id = t.id where " + match + page, -1},
				{"aggregate", "select max(score) as score from (" + query + ") x" + page, -1},
				{"window", "select score, row_number() over (order by id) from (" + query + ") x" + page, -1},
			} {
				t.Run(tc.name, func(t *testing.T) {
					p, err := runOneStmt(newFulltext2ScoreOptimizer(), t, tc.sql)
					require.NoError(t, err)
					q := p.GetQuery()
					if prep := p.GetDcl().GetPrepare(); prep != nil {
						q = prep.Plan.GetQuery()
					}
					var scans []*plan.Node
					var joins int
					var visit func(int32)
					visit = func(id int32) {
						n := q.Nodes[id]
						if n.NodeType == plan.Node_JOIN {
							joins++
						}
						if n.NodeType == plan.Node_FUNCTION_SCAN && n.TableDef.GetTblFunc().GetName() == fulltext2_search_func_name {
							scans = append(scans, n)
						}
						for _, child := range n.Children {
							visit(child)
						}
					}
					visit(q.Steps[0])
					require.NotEmpty(t, scans)
					if tc.want < 0 {
						for _, s := range scans {
							require.Nil(t, s.Limit)
						}
						return
					}
					require.Len(t, scans, 1)
					require.Equal(t, path.name == "covered", joins == 0)
					if path.name == "covered" && !strings.Contains(tc.sql, " order by ") {
						// The covered rewrite paginates implicit pages only on the score sort.
						require.Nil(t, scans[0].Limit)
					} else {
						require.NotNil(t, scans[0].Limit)
						require.Equal(t, makePlan2Uint64ConstExprWithType(uint64(tc.want)).GetLit(), scans[0].Limit.GetLit())
					}
					require.Nil(t, scans[0].Offset)
					sorts := collectReachableSortNodes(q)
					require.NotEmpty(t, sorts)
					require.NotNil(t, sorts[0].Limit)
					if strings.HasSuffix(tc.sql, " offset 1") {
						require.Equal(t, uint64(2), sorts[0].Limit.GetLit().GetU64Val())
						require.Equal(t, uint64(1), sorts[0].Offset.GetLit().GetU64Val())
					}
				})
			}
		})
	}
}

func TestFulltext2RepeatedMatchProjection(t *testing.T) {
	const mHello = "match(title, body) against('hello' in boolean mode)"
	const mWorld = "match(title, body) against('world' in boolean mode)"

	collect := func(q *plan.Query) (scans []*plan.Node, proj *plan.Node, sorts []*plan.Node) {
		var visit func(int32)
		visit = func(id int32) {
			n := q.Nodes[id]
			if n.NodeType == plan.Node_PROJECT && proj == nil {
				proj = n
			}
			if n.NodeType == plan.Node_SORT {
				sorts = append(sorts, n)
			}
			if n.NodeType == plan.Node_FUNCTION_SCAN && n.TableDef.GetTblFunc().GetName() == fulltext2_search_func_name {
				scans = append(scans, n)
			}
			for _, child := range n.Children {
				visit(child)
			}
		}
		visit(q.Steps[0])
		return scans, proj, sorts
	}

	assertRepeatedScoreCols := func(t *testing.T, proj *plan.Node, scans []*plan.Node, sorts []*plan.Node, wantSorts int) {
		t.Helper()
		require.Len(t, scans, 1)
		require.NotNil(t, proj)
		require.Len(t, proj.ProjectList, 4)
		idCol := proj.ProjectList[0].GetCol()
		s1 := proj.ProjectList[2].GetCol()
		s2 := proj.ProjectList[3].GetCol()
		require.NotNil(t, idCol)
		require.NotNil(t, s1)
		require.NotNil(t, s2)
		require.Equal(t, int32(types.T_float32), proj.ProjectList[2].Typ.Id)
		require.Equal(t, int32(types.T_float32), proj.ProjectList[3].Typ.Id)
		require.Equal(t, s1.RelPos, s2.RelPos)
		require.Equal(t, s1.ColPos, s2.ColPos)
		require.False(t, s2.RelPos == idCol.RelPos && s2.ColPos == idCol.ColPos,
			"repeated MATCH score must not bind to unrelated column (RelPos=%d ColPos=%d)", s2.RelPos, s2.ColPos)
		require.Len(t, sorts, wantSorts)
		for _, s := range sorts {
			require.Len(t, s.OrderBy, 1)
		}
	}

	t.Run("lookup_with_where", func(t *testing.T) {
		sql := "select ft.id, ft.title, " + mHello + " as s1, " + mHello + " as s2 from ft where " + mHello
		p, err := runOneStmt(newFulltext2ScoreOptimizer(), t, sql)
		require.NoError(t, err)
		scans, proj, sorts := collect(p.GetQuery())
		assertRepeatedScoreCols(t, proj, scans, sorts, 1)
	})

	t.Run("covered_with_where", func(t *testing.T) {
		sql := "select ft.id, ft.base_id, " + mHello + " as s1, " + mHello + " as s2 from ft where " + mHello
		p, err := runOneStmt(newFulltext2ScoreOptimizer(), t, sql)
		require.NoError(t, err)
		scans, proj, sorts := collect(p.GetQuery())
		assertRepeatedScoreCols(t, proj, scans, sorts, 1)
	})

	t.Run("without_where_reuses_single_stream", func(t *testing.T) {
		sql := "select ft.id, ft.title, " + mHello + " as s1, " + mHello + " as s2 from ft"
		p, err := runOneStmt(newFulltext2ScoreOptimizer(), t, sql)
		require.NoError(t, err)
		scans, proj, sorts := collect(p.GetQuery())
		assertRepeatedScoreCols(t, proj, scans, sorts, 1)
	})

	t.Run("repeated_vs_distinct_under_limit", func(t *testing.T) {
		sameSQL := "select ft.id, ft.title, " + mHello + " as s1, " + mHello + " as s2 from ft where " + mHello + " order by s1 desc limit 2"
		pSame, err := runOneStmt(newFulltext2ScoreOptimizer(), t, sameSQL)
		require.NoError(t, err)
		scansSame, projSame, sortsSame := collect(pSame.GetQuery())
		assertRepeatedScoreCols(t, projSame, scansSame, sortsSame, 2)
		require.NotNil(t, scansSame[0].Limit)
		require.Equal(t, uint64(2), scansSame[0].Limit.GetLit().GetU64Val())

		diffSQL := "select ft.id, ft.title, " + mHello + " as s1, " + mWorld + " as s2 from ft where " + mHello + " order by s1 desc limit 2"
		pDiff, err := runOneStmt(newFulltext2ScoreOptimizer(), t, diffSQL)
		require.NoError(t, err)
		scansDiff, projDiff, _ := collect(pDiff.GetQuery())
		require.Len(t, scansDiff, 2)
		for _, s := range scansDiff {
			require.Nil(t, s.Limit)
		}
		s1 := projDiff.ProjectList[2].GetCol()
		s2 := projDiff.ProjectList[3].GetCol()
		require.NotNil(t, s1)
		require.NotNil(t, s2)
		require.False(t, s1.RelPos == s2.RelPos && s1.ColPos == s2.ColPos)
	})
}

func TestFulltext2NonCoveredRestoresIncludeFilter(t *testing.T) {
	collect := func(q *plan.Query) (tableScans []*plan.Node, ftScans []*plan.Node, joins int) {
		var visit func(int32)
		visit = func(id int32) {
			n := q.Nodes[id]
			switch n.NodeType {
			case plan.Node_TABLE_SCAN:
				tableScans = append(tableScans, n)
			case plan.Node_JOIN:
				joins++
			case plan.Node_FUNCTION_SCAN:
				if n.TableDef.GetTblFunc().GetName() == fulltext2_search_func_name {
					ftScans = append(ftScans, n)
				}
			}
			for _, child := range n.Children {
				visit(child)
			}
		}
		visit(q.Steps[0])
		return tableScans, ftScans, joins
	}

	t.Run("include_only_non_covered_rechecks_without_second_scan", func(t *testing.T) {
		// ft.title is not in INCLUDE(base_id), so this takes the non-covered JOIN path.
		// base_id = 1 is peeled into fulltext2_search predicate JSON (arg 3), skipping
		// the pre-filter second scan, while the base Table Scan MUST retain base_id = 1
		// so live base-table values are re-checked if CDC lags an UPDATE.
		sql := "select ft.id, ft.title, ft.base_id from ft where match(title, body) against('hello') and base_id = '1'"
		p, err := runOneStmt(newFulltext2ScoreOptimizer(), t, sql)
		require.NoError(t, err)
		tableScans, ftScans, joins := collect(p.GetQuery())
		require.Len(t, ftScans, 1)
		require.GreaterOrEqual(t, len(ftScans[0].TblFuncExprList), 4)
		require.Contains(t, ftScans[0].TblFuncExprList[3].GetLit().GetSval(), `"op":"="`)
		require.Equal(t, 1, joins, "must not add a second pre-filter join when no residual filter remains")
		require.Len(t, tableScans, 1)
		require.Len(t, tableScans[0].FilterList, 1, "base table scan must re-check peeled INCLUDE filter on current values")
	})

	t.Run("include_and_pk_score_page", func(t *testing.T) {
		const match = "match(title, body) against('hello' in boolean mode)"
		sql := "select ft.id, ft.title, " + match + " as score from ft where " + match +
			" and base_id = '1' and ft.id > '1' order by score desc limit 2 offset 1"
		p, err := runOneStmt(newFulltext2ScoreOptimizer(), t, sql)
		require.NoError(t, err)
		tableScans, ftScans, joins := collect(p.GetQuery())
		require.Len(t, ftScans, 1)
		require.Len(t, ftScans[0].TblFuncExprList, 4)
		preds := ftScans[0].TblFuncExprList[3].GetLit().GetSval()
		require.Contains(t, preds, `"col":0`)
		require.Contains(t, preds, `"col":-1`)
		require.Equal(t, uint64(3), ftScans[0].Limit.GetLit().GetU64Val())
		require.Equal(t, 1, joins)
		require.Len(t, tableScans, 1)
		require.Len(t, tableScans[0].FilterList, 2, "the lookup must recheck both pushed filters")
	})

	t.Run("include_plus_residual_non_covered_rechecks_all_filters", func(t *testing.T) {
		sql := "select ft.id, ft.title, ft.base_id from ft where match(title, body) against('hello') and base_id = '1' and title = 'hello'"
		p, err := runOneStmt(newFulltext2ScoreOptimizer(), t, sql)
		require.NoError(t, err)
		tableScans, ftScans, _ := collect(p.GetQuery())
		require.Len(t, ftScans, 1)
		require.GreaterOrEqual(t, len(ftScans[0].TblFuncExprList), 4)
		require.Contains(t, ftScans[0].TblFuncExprList[3].GetLit().GetSval(), `"op":"="`)
		require.NotEmpty(t, tableScans)
		for _, ts := range tableScans {
			require.Len(t, ts.FilterList, 2, "base scan must keep both INCLUDE and residual filters")
		}
	})

	t.Run("covered_query_stays_join_free", func(t *testing.T) {
		sql := "select ft.id, ft.base_id from ft where match(title, body) against('hello') and base_id = '1'"
		p, err := runOneStmt(newFulltext2ScoreOptimizer(), t, sql)
		require.NoError(t, err)
		tableScans, ftScans, joins := collect(p.GetQuery())
		require.Len(t, ftScans, 1)
		require.Empty(t, tableScans)
		require.Zero(t, joins)
	})
}
