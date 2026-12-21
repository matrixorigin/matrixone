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
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
)

// existentialJoinShapes binds sql over three tables with columns a and b:
// small (100 rows), big (10M rows) and bigpk (10M rows, primary key a). It returns the plan's join types and
// whether a join reads the scan of `inner` through an aggregate without
// aggregate functions, that is, through its distinct keys.
func existentialJoinShapes(t *testing.T, sql, inner string) (map[plan.Node_JoinType]int, bool) {
	mock := NewEmptyCompilerContext(newPlanTestProcess(t))
	mock.dbs = map[string]bool{"tpch": true}
	statsCache := NewStatsCache()
	for i, table := range []struct {
		name string
		rows float64
	}{{"small", 100}, {"big", 10_000_000}, {"bigpk", 10_000_000}} {
		id := uint64(2001 + i)
		pkey := &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName}
		if table.name == "bigpk" {
			pkey = &plan.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}}
		}
		mock.tables[table.name] = &plan.TableDef{
			TblId: id, Name: table.name, TableType: catalog.SystemOrdinaryRel,
			Cols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
			},
			Pkey: pkey,
		}
		mock.objects[table.name] = &plan.ObjectRef{Obj: int64(id), ObjName: table.name, SchemaName: "tpch"}
		statsCache.Set(id, &statsinfo.StatsInfo{TableName: table.name, TableCnt: table.rows,
			NdvMap: map[string]float64{"a": table.rows / 10, "b": table.rows / 10}})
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

	nodes := logicPlan.GetQuery().Nodes
	joins := make(map[plan.Node_JoinType]int)
	distinct, direct := false, false
	var walk func(int32)
	walk = func(id int32) {
		node := nodes[id]
		if node.NodeType == plan.Node_JOIN {
			joins[node.JoinType]++
			for _, child := range node.Children {
				if scan := nodes[child]; scan.NodeType == plan.Node_TABLE_SCAN && scan.TableDef.Name == inner {
					direct = true
				}
				agg := nodes[child]
				if agg.NodeType != plan.Node_AGG || len(agg.AggList) != 0 || len(agg.Children) != 1 {
					continue
				}
				// The aggregate reads the scan itself, so the estimates see its NDV.
				below := nodes[agg.Children[0]]
				if below.NodeType == plan.Node_TABLE_SCAN && below.TableDef.Name == inner {
					distinct = true
				}
			}
		}
		for _, child := range node.Children {
			walk(child)
		}
	}
	for _, step := range logicPlan.GetQuery().Steps {
		walk(step)
	}
	if direct {
		joins[directScanJoin]++
	}
	return joins, distinct
}

// directScanJoin counts joins that read the subquery's scan without anything
// in between, in the map existentialJoinShapes returns.
const directScanJoin = plan.Node_JoinType(-1)

func TestSmallOuterExistsUsesDistinctLeftJoin(t *testing.T) {
	for name, sql := range map[string]string{
		"exists": `select s.a, case when exists (select 1 from big
			where big.a = s.a and big.b > 3) then 1 else 0 end from small s`,
		"not exists": `select s.a, not exists (select 1 from big where big.a = s.a) from small s`,
		"exists under or": `select s.a from small s
			where s.b = 3 or exists (select 1 from big where big.a = s.a)`,
	} {
		t.Run(name, func(t *testing.T) {
			joins, distinct := existentialJoinShapes(t, sql, "big")
			require.Zero(t, joins[plan.Node_MARK], "%v", joins)
			require.True(t, distinct, "big must be joined through its distinct keys: %v", joins)
		})
	}
}

// On the primary key every outer row matches at most once: no DISTINCT, and
// the join reads the scan directly so the outer keys filter it.
func TestSmallOuterExistsOnPrimaryKeyJoinsTheScan(t *testing.T) {
	joins, distinct := existentialJoinShapes(t, `select s.a, exists (select 1 from bigpk
		where bigpk.a = s.b) from small s`, "bigpk")
	require.Zero(t, joins[plan.Node_MARK], "%v", joins)
	require.False(t, distinct)
	require.NotZero(t, joins[directScanJoin], "%v", joins)
}

func TestExistentialMarkKeptWhenRewriteDoesNotApply(t *testing.T) {
	for name, sql := range map[string]string{
		"large outer": `select b.a, exists (select 1 from small s where s.a = b.a) from big b`,
		"in needs a three-valued mark": `select s.a, s.a in (select big.a from big
			where big.b = s.b) from small s`,
		"non-equality correlation": `select s.a, exists (select 1 from big where big.a < s.a) from small s`,
		// No runtime filter crosses an aggregate on two columns.
		"two keys, not unique": `select s.a, exists (select 1 from big
			where big.a = s.a and big.b = s.b) from small s`,
	} {
		t.Run(name, func(t *testing.T) {
			joins, distinct := existentialJoinShapes(t, sql, "big")
			require.NotZero(t, joins[plan.Node_MARK], "%v", joins)
			require.False(t, distinct)
		})
	}

	// A filtering EXISTS is a SEMI join, which the rewrite never sees.
	joins, distinct := existentialJoinShapes(t, `select s.a from small s
		where exists (select 1 from big where big.a = s.a)`, "big")
	require.Zero(t, joins[plan.Node_MARK])
	require.Zero(t, joins[plan.Node_LEFT]+joins[plan.Node_RIGHT], "%v", joins)
	require.False(t, distinct)
}
