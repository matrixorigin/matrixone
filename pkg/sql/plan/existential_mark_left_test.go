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

// existentialJoinShapes binds sql over three tables: small (100 rows), big
// (10M rows) and bigpk (10M rows, primary key a). Their integer columns a and b
// and DATETIME column d have rows/10 distinct values, their integer column k 50.
// It returns the plan's join types and whether a join reads the scan of
// `inner` through an aggregate without aggregate functions, that is, through
// its distinct keys.
func existentialJoinShapes(t *testing.T, sql, inner string) (map[plan.Node_JoinType]int, bool) {
	shape := existentialPlanShape(t, sql, inner)
	return shape.joins, shape.distinct
}

type existentialShape struct {
	joins    map[plan.Node_JoinType]int
	distinct bool
	// filtered: the scan of the subquery's table probes a runtime filter.
	filtered bool
	// groups counts aggregates without aggregate functions anywhere in the plan.
	groups int
}

// hintedCompilerContext plans with the given optimizer_hints.
type hintedCompilerContext struct {
	*fixedStatsCompilerContext
	hints string
}

func (ctx *hintedCompilerContext) ResolveVariable(name string, isSystemVar, isGlobalVar bool) (interface{}, error) {
	if name == "optimizer_hints" {
		return ctx.hints, nil
	}
	return ctx.fixedStatsCompilerContext.ResolveVariable(name, isSystemVar, isGlobalVar)
}

// existentialPlanShape is existentialJoinShapes with more of the plan, planned
// with the optimizer hints given, if any.
func existentialPlanShape(t *testing.T, sql, inner string, hints ...string) existentialShape {
	mock := NewEmptyCompilerContext(newPlanTestProcess(t))
	mock.dbs = map[string]bool{"tpch": true}
	mock.isDml = true // keep Row_ID, as the engine does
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
				{Name: "d", Typ: plan.Type{Id: int32(types.T_datetime)}},
				{Name: "k", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: catalog.Row_ID, Typ: plan.Type{Id: int32(types.T_Rowid), NotNullable: true}, Hidden: true},
			},
			Name2ColIndex: map[string]int32{"a": 0, "b": 1, "d": 2, "k": 3, catalog.Row_ID: 4},
			Pkey:          pkey,
		}
		mock.objects[table.name] = &plan.ObjectRef{Obj: int64(id), ObjName: table.name, SchemaName: "tpch"}
		statsCache.Set(id, &statsinfo.StatsInfo{TableName: table.name, TableCnt: table.rows,
			NdvMap: map[string]float64{"a": table.rows / 10, "b": table.rows / 10, "d": table.rows / 10, "k": 50}})
	}
	ctx := &hintedCompilerContext{fixedStatsCompilerContext: &fixedStatsCompilerContext{
		statsCacheCompilerContext: &statsCacheCompilerContext{MockCompilerContext: mock, statsCache: statsCache},
	}}
	if len(hints) > 0 {
		ctx.hints = hints[0]
	}
	stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	defer stmts[0].Free()
	logicPlan, err := BuildPlan(ctx, stmts[0], false, nil)
	require.NoError(t, err)

	nodes := logicPlan.GetQuery().Nodes
	shape := existentialShape{joins: make(map[plan.Node_JoinType]int)}
	joins := shape.joins
	distinct, direct := false, false
	var walk func(int32)
	walk = func(id int32) {
		node := nodes[id]
		if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef.Name == inner && len(node.RuntimeFilterProbeList) > 0 {
			shape.filtered = true
		}
		if node.NodeType == plan.Node_AGG && len(node.AggList) == 0 {
			shape.groups++
		}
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
	shape.distinct = distinct
	return shape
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
			shape := existentialPlanShape(t, sql, "big")
			require.Zero(t, shape.joins[plan.Node_MARK], "%v", shape.joins)
			require.True(t, shape.distinct, "big must be joined through its distinct keys: %v", shape.joins)
			require.True(t, shape.filtered, "the outer keys must filter the scan of big")
		})
	}
}

// A scalar aggregate correlated through a range groups by the marks below it
// and passes them on. Without an equality its LEFT join stays a LEFT join, which
// keeps the filter from crossing a DISTINCT, so only the primary key qualifies.
func TestSmallOuterExistsBelowScalarReaggregation(t *testing.T) {
	const scalar = `(select min(r.b) from small r where r.a <= s.a)`
	for _, inner := range []string{"bigpk", "big"} {
		exists := `exists (select 1 from ` + inner + ` b where b.a = s.a)`
		for _, sql := range []string{
			`select ` + exists + ` e, ` + scalar + ` m from small s`,
			`select ` + exists + ` e, not ` + exists + ` n, ` + scalar + ` m, ` + scalar + ` + 1 o from small s`,
			`select s.a from small s where (s.b = 3 or ` + exists + `) and ` + scalar + ` > 1`,
			`select e, count(*) from (select ` + exists + ` e, ` + scalar + ` m from small s) x where m > 1 group by e`,
		} {
			shape := existentialPlanShape(t, sql, inner)
			require.Equal(t, inner == "bigpk", shape.joins[plan.Node_MARK] == 0, "%v: %s", shape.joins, sql)
			require.Equal(t, inner == "bigpk", shape.filtered, sql)
			require.False(t, shape.distinct, sql)
		}
	}
}

// An unrelated scalar with an equality leaves a RIGHT join, which a filter
// through a DISTINCT tolerates.
func TestSmallOuterExistsBesideScalarReaggregation(t *testing.T) {
	const exists = `exists (select 1 from big where big.a = s.a)`
	for predicate, distinct := range map[string]bool{
		`r.a <= s.a`:               false,
		`r.a <= s.a and r.b = s.b`: true,
	} {
		scalar := `(select min(r.b) from bigpk r where ` + predicate + `)`
		for _, sql := range []string{
			`select ` + exists + ` e, ` + scalar + ` m from small s`,
			`select ` + exists + ` e from small s union all select ` + scalar + ` > 0 from small s`,
		} {
			shape := existentialPlanShape(t, sql, "big")
			require.Equal(t, distinct, shape.joins[plan.Node_MARK] == 0, "%v: %s", shape.joins, sql)
			require.Equal(t, distinct, shape.distinct, sql)
			require.Equal(t, distinct, shape.filtered, sql)
		}
	}
	shape := existentialPlanShape(t, `select `+exists+` e, t.b from small s left join small t on t.a < s.a`, "big")
	require.NotZero(t, shape.joins[plan.Node_MARK], "%v", shape.joins)
	require.False(t, shape.distinct)
}

// On the primary key every outer row matches at most once: no DISTINCT, and
// the join reads the scan directly so the outer keys filter it.
func TestSmallOuterExistsOnPrimaryKeyJoinsTheScan(t *testing.T) {
	shape := existentialPlanShape(t, `select s.a, exists (select 1 from bigpk
		where bigpk.a = s.b) from small s`, "bigpk")
	require.Zero(t, shape.joins[plan.Node_MARK], "%v", shape.joins)
	require.False(t, shape.distinct)
	require.NotZero(t, shape.joins[directScanJoin], "%v", shape.joins)
	require.True(t, shape.filtered, "the outer keys must filter the scan of bigpk")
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
		// A runtime filter crosses an aggregate only on an integer key, so
		// DISTINCT would group all of big.
		"datetime key, not unique": `select s.a, exists (select 1 from big
			where big.d = s.d) from small s`,
		// big has 50 distinct k for 100 outer rows: the join would build on
		// the distinct keys, so the outer keys would filter nothing.
		"distinct keys fewer than the outer rows": `select s.a, exists (select 1 from big
			where big.k = s.k) from small s`,
	} {
		t.Run(name, func(t *testing.T) {
			shape := existentialPlanShape(t, sql, "big")
			require.NotZero(t, shape.joins[plan.Node_MARK], "%v", shape.joins)
			require.False(t, shape.distinct)
			require.Zero(t, shape.groups, "the fallback must not add grouping")
		})
	}

	// Hints that keep joins left-sided leave the build on the subquery.
	for _, hints := range []string{"disableRightJoin=1", "joinOrdering=1"} {
		shape := existentialPlanShape(t, `select s.a, exists (select 1 from big
			where big.a = s.a) from small s`, "big", hints)
		require.NotZero(t, shape.joins[plan.Node_MARK], "%s: %v", hints, shape.joins)
		require.Zero(t, shape.groups, hints)
	}

	// A filtering EXISTS is a SEMI join, which the rewrite never sees.
	joins, distinct := existentialJoinShapes(t, `select s.a from small s
		where exists (select 1 from big where big.a = s.a)`, "big")
	require.Zero(t, joins[plan.Node_MARK])
	require.Zero(t, joins[plan.Node_LEFT]+joins[plan.Node_RIGHT], "%v", joins)
	require.False(t, distinct)
}
