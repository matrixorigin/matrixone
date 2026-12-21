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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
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
	mock := NewEmptyCompilerContext(newPlanTestProcess(t))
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
		{"message", 29_301_171, []*plan.ColDef{int64Col("id"), int64Col("creator")},
			&plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			map[string]float64{"id": 29_301_171, "creator": 65_645}},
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
			BlockNumber: int64(table.rows / 8192), NdvMap: table.ndv})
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

func TestFilteringDimensionOfDimensionStaysInSubtree(t *testing.T) {
	// A filter on message may reduce likes more than the likers do, so likes
	// still joins message in its own subtree, before the likers.
	qry := planLikes(t, fmt.Sprintf(likesQuery, "and m.creator = 7"))
	_, likesJoin := outerScan(t, qry, "likes")
	_, messageJoin := outerScan(t, qry, "message")
	require.Same(t, likesJoin, messageJoin, "likes joins the filtered message directly")
}

func TestFewKeysBoundNeedsLimitedInput(t *testing.T) {
	// Without the LIMIT, the likers' count is only an estimate: the join keeps
	// the general estimate instead of multiplying a possible underestimate.
	sql := strings.Replace(fmt.Sprintf(likesQuery, ""), " order by cd desc limit 20", "", 1)
	qry := planLikes(t, sql)
	_, likesJoin := outerScan(t, qry, "likes")
	require.Greater(t, likesJoin.Stats.Outcnt, 1e6, "the likes join keeps the general estimate")
}
