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
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

// likesQuery is the shape of LDBC Interactive Complex 7: the 20 latest likers
// of one person's messages, joined back to their likes and the liked messages.
const likesQuery = `select p.id, l.cd, m.id
	from (select l2.pid, max(l2.cd) as cd from likes l2, message m2
	      where m2.id = l2.mid and m2.creator = 5
	      group by l2.pid order by cd desc limit 20) tmp,
	     message m, person p, likes l
	where p.id = tmp.pid and tmp.pid = l.pid and tmp.cd = l.cd and l.mid = m.id %s`

// planLikes binds sql over person (65,645 rows, primary key id), likes
// (28.8M rows, primary key (pid, mid)) and message (29.3M rows, primary key
// id), with statistics like those of LDBC SNB SF10.
func planLikes(t *testing.T, sql string) *plan.Query {
	return planLikesWithMessages(t, sql, 29_301_171)
}

// planLikesWithMessages is planLikes with messageRows rows in message.
func planLikesWithMessages(t *testing.T, sql string, messageRows float64) *plan.Query {
	mock := NewEmptyCompilerContext(testutil.NewPlanProcess(t))
	mock.dbs = map[string]bool{"tpch": true}
	statsCache := NewStatsCache()
	int64Col := func(name string) *plan.ColDef {
		return &plan.ColDef{Name: name, Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true}}
	}
	for i, table := range []struct {
		name string
		rows float64
		cols []*plan.ColDef
		pkey *plan.PrimaryKeyDef
		ndv  map[string]float64
	}{
		{"person", 65_645, []*plan.ColDef{int64Col("id")},
			&plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			map[string]float64{"id": 65_645}},
		{"likes", 28_789_223, []*plan.ColDef{int64Col("pid"), int64Col("mid"),
			{Name: "cd", Typ: plan.Type{Id: int32(types.T_datetime), NotNullable: true}},
			{Name: catalog.CPrimaryKeyColName, Typ: plan.Type{Id: int32(types.T_varchar), Width: 65535}, Hidden: true}},
			&plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"pid", "mid"}},
			map[string]float64{"pid": 65_645, "mid": 14_000_000, "cd": 28_000_000, catalog.CPrimaryKeyColName: 28_789_223}},
		{"message", messageRows, []*plan.ColDef{int64Col("id"), int64Col("creator")},
			&plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			map[string]float64{"id": messageRows, "creator": min(messageRows, 65_645)}},
	} {
		id := uint64(3001 + i)
		name2Col := make(map[string]int32, len(table.cols))
		for pos, col := range table.cols {
			name2Col[col.Name] = int32(pos)
			col.Primary = col.Name == table.pkey.PkeyColName
		}
		mock.tables[table.name] = &plan.TableDef{
			TblId: id, Name: table.name, TableType: catalog.SystemOrdinaryRel,
			Cols: table.cols, Name2ColIndex: name2Col, Pkey: table.pkey,
		}
		mock.objects[table.name] = &plan.ObjectRef{Obj: int64(id), ObjName: table.name, SchemaName: "tpch"}
		statsCache.Set(id, &statsinfo.StatsInfo{TableName: table.name, TableCnt: table.rows,
			BlockNumber: int64(math.Ceil(table.rows / 8192)), NdvMap: table.ndv})
	}
	ctx := &fixedStatsCompilerContext{statsCacheCompilerContext: &statsCacheCompilerContext{
		MockCompilerContext: mock, statsCache: statsCache,
	}}
	stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	defer stmts[0].Free()
	logicPlan, err := BuildPlan(ctx, stmts[0], false, nil)
	require.NoError(t, err)
	return logicPlan.GetQuery()
}

// outerScan returns the scan of table that is not below an aggregate, that is
// not in the subquery tmp, and the join reading it.
func outerScan(t *testing.T, qry *plan.Query, table string) (scan, join *plan.Node) {
	parent := make(map[int32]int32)
	var walk func(int32)
	walk = func(id int32) {
		for _, child := range qry.Nodes[id].Children {
			parent[child] = id
			walk(child)
		}
	}
	for _, step := range qry.Steps {
		parent[step] = -1
		walk(step)
	}
	for id, up := range parent {
		node := qry.Nodes[id]
		if node.NodeType != plan.Node_TABLE_SCAN || node.TableDef.Name != table {
			continue
		}
		belowAgg := false
		for p := up; p >= 0; p = parent[p] {
			belowAgg = belowAgg || qry.Nodes[p].NodeType == plan.Node_AGG
		}
		if !belowAgg {
			require.Nil(t, scan, "one outer scan of %s", table)
			scan = node
			require.GreaterOrEqual(t, up, int32(0))
			join = qry.Nodes[up]
			require.Equal(t, plan.Node_JOIN, join.NodeType)
		}
	}
	require.NotNil(t, scan, "no outer scan of %s", table)
	return scan, join
}

func subtreeHasAgg(qry *plan.Query, id int32) bool {
	node := qry.Nodes[id]
	if node.NodeType == plan.Node_AGG {
		return true
	}
	for _, child := range node.Children {
		if subtreeHasAgg(qry, child) {
			return true
		}
	}
	return false
}

func isAncestorOf(qry *plan.Query, ancestor, id int32) bool {
	for _, child := range qry.Nodes[ancestor].Children {
		if child == id || isAncestorOf(qry, child, id) {
			return true
		}
	}
	return false
}

func probesColumn(scan *plan.Node, name string) bool {
	for _, spec := range scan.RuntimeFilterProbeList {
		if col := spec.Expr.GetCol(); col != nil && (col.Name == name || strings.HasSuffix(col.Name, "."+name)) {
			return true
		}
	}
	return false
}

func TestDimensionOfDimensionJoinedAfterSmallParent(t *testing.T) {
	qry := planLikes(t, fmt.Sprintf(likesQuery, ""))
	likesScan, likesJoin := outerScan(t, qry, "likes")
	messageScan, messageJoin := outerScan(t, qry, "message")

	// likes meets the 20 latest likers before the unfiltered message.
	require.True(t, subtreeHasAgg(qry, likesJoin.NodeId), "likes must join the likers first")
	require.True(t, isAncestorOf(qry, messageJoin.NodeId, likesJoin.NodeId), "message is joined above likes")
	require.Less(t, likesJoin.Stats.Outcnt, 1e6, "the likers keep few likes")

	// The likers filter the likes scan on one of the two join keys, and the
	// likes left filter message: neither table is read in full.
	require.True(t, probesColumn(likesScan, "pid"), "%v", likesScan.RuntimeFilterProbeList)
	require.True(t, probesColumn(messageScan, "id"), "%v", messageScan.RuntimeFilterProbeList)
}

func TestDimensionOfDimensionStaysWhenDeferringSavesNoScan(t *testing.T) {
	for _, tc := range []struct {
		name        string
		messageRows float64
	}{
		// The 28.8M likes are under a tenth of the messages: their keys
		// already filter the message scan.
		{"dimension keys filter it", 400_000_000},
		// 6,000 messages are one block, read whole whatever filters them.
		{"one block", 6_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qry := planLikesWithMessages(t, fmt.Sprintf(likesQuery, ""), tc.messageRows)
			_, likesJoin := outerScan(t, qry, "likes")
			_, messageJoin := outerScan(t, qry, "message")
			require.Same(t, likesJoin, messageJoin, "likes joins message directly")
		})
	}
}

func TestFilteringDimensionOfDimensionStaysInSubtree(t *testing.T) {
	// A filter on message may reduce likes more than the likers do, so likes
	// still joins message in its own subtree, before the likers.
	qry := planLikes(t, fmt.Sprintf(likesQuery, "and m.creator = 7"))
	_, likesJoin := outerScan(t, qry, "likes")
	_, messageJoin := outerScan(t, qry, "message")
	require.Same(t, likesJoin, messageJoin, "likes joins the filtered message directly")
}

func TestFewKeysBoundSkippedWhileOrderingJoins(t *testing.T) {
	// 3 build rows against a probe whose join key has 1M distinct values in
	// 1M rows: each build row matches one probe row.
	builder := newRuntimeFilterSingleTestBuilder(t, false)
	builder.qry.StmtType = plan.Query_SELECT
	join := builder.qry.Nodes[2]
	join.JoinType = plan.Node_INNER
	join.OnList[0].GetF().Args[0].Ndv = 1_000_000
	builder.syntheticNDVCols = map[[2]int32]struct{}{{1, 0}: {}}
	probe, build := builder.qry.Nodes[0].Stats, builder.qry.Nodes[1].Stats
	require.Equal(t, float64(3), fewKeysJoinRows(join, builder, probe, build))

	// Join ordering compares subtrees by their counts and keeps the general
	// estimate, so an underestimated input cannot reorder the joins above it.
	builder.orderingJoins = true
	require.True(t, math.IsInf(fewKeysJoinRows(join, builder, probe, build), 1))
}

func TestSingleKeyRuntimeFilterNeedsLeadingSortKey(t *testing.T) {
	builder := newRuntimeFilterSingleTestBuilder(t, false)
	scan, _ := configureRuntimeFilterCompositePK(builder)
	tag := scan.BindingTags[0]
	a, b := GetColExpr(scan.TableDef.Cols[0].Typ, tag, 0), GetColExpr(scan.TableDef.Cols[1].Typ, tag, 1)
	// The keys are b and a, not the whole key (a, b) in order: filter on a,
	// the column the scan is sorted on first.
	require.Equal(t, 1, runtimeFilterKeySlot(scan, []*plan.Expr{b, a}))
	// b alone would test every row of the scan.
	require.Equal(t, -1, runtimeFilterKeySlot(scan, []*plan.Expr{b, b}))
}

func TestRuntimeFilterProbesMostSelectiveFirst(t *testing.T) {
	// The scan reads two keys with 1M distinct values each. One build side
	// holds 5,000 rows, the other 20: the 20-key filter runs first, and the
	// 5,000-key filter tests only the rows it keeps.
	builder := newRuntimeFilterSingleTestBuilder(t, false)
	scan := builder.qry.Nodes[0]
	typ := scan.TableDef.Cols[0].Typ
	tag := scan.BindingTags[0]
	builder.syntheticNDVCols = map[[2]int32]struct{}{{tag, 0}: {}, {tag, 1}: {}}
	probe := func(filterTag, colPos int32) *plan.RuntimeFilterSpec {
		expr := GetColExpr(typ, tag, colPos)
		expr.Ndv = 1_000_000
		return &plan.RuntimeFilterSpec{Tag: filterTag, Expr: expr}
	}
	weak, strong := probe(1, 1), probe(2, 0)
	scan.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{weak, strong}
	for tag, rows := range map[int32]float64{1: 5_000, 2: 20} {
		builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{
			NodeType:               plan.Node_JOIN,
			NodeId:                 int32(len(builder.qry.Nodes)),
			Stats:                  &plan.Stats{HashmapStats: &plan.HashMapStats{HashmapSize: rows}},
			RuntimeFilterBuildList: []*plan.RuntimeFilterSpec{{Tag: tag}},
		})
	}

	builder.orderRuntimeFilterProbes()
	require.Equal(t, []*plan.RuntimeFilterSpec{strong, weak}, scan.RuntimeFilterProbeList)
}

// The first build-side pass swaps the inputs of INNER joins, which join
// ordering reads, on the ordering's estimates; the other joins only record a
// side, on the bound. determineJoinSides keeps the two apart.
func TestDetermineJoinSidesSplitsByJoinKind(t *testing.T) {
	setup := func() *QueryBuilder {
		builder := graphPlanBuilder(t, plan.Node_SEMI, 450_000, 450_000)
		builder.qry.Nodes[0].Stats.Outcnt = 10 // the INNER join swaps its inputs
		return builder
	}

	builder := setup()
	builder.determineJoinSides(5, false)
	require.Equal(t, []int32{0, 1}, builder.qry.Nodes[2].Children, "INNER join left alone")
	require.True(t, builder.qry.Nodes[5].IsRightJoin, "SEMI join builds on its left input")

	builder = setup()
	builder.determineJoinSides(5, true)
	require.Equal(t, []int32{1, 0}, builder.qry.Nodes[2].Children, "INNER join swapped")
	require.False(t, builder.qry.Nodes[5].IsRightJoin, "SEMI join left alone")
}
