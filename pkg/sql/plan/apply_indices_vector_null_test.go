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
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

// nullVectorPlan plans sql over vnull(id, v vecf32(2) NULL with an HNSW index,
// category int, w vecf32(2) NULL without an index).
func nullVectorPlan(t *testing.T, sql string) *plan.Query {
	t.Helper()
	return nullVectorPlanWith(t, sql, false, nil)
}

// nullVectorPlanWith is nullVectorPlan with an IVF-Flat index instead when ivf,
// and the session variables vars.
func nullVectorPlanWith(t *testing.T, sql string, ivf bool, vars map[string]any) *plan.Query {
	t.Helper()
	ctx := newVectorJoinMockCtx(t)
	if len(vars) > 0 {
		resolve := ctx.resolveVarFunc
		ctx.resolveVarFunc = func(name string, system, global bool) (any, error) {
			if v, ok := vars[name]; ok {
				return v, nil
			}
			return resolve(name, system, global)
		}
	}
	table := newVectorJoinTableDef(!ivf, false)
	table.Name, table.TblId = "vnull", 905
	table.Cols[0].Typ = plan.Type{Id: int32(types.T_int64), NotNullable: true}
	table.Cols[1].Typ.Width = 2
	table.Cols = append(table.Cols,
		&plan.ColDef{Name: "category", Typ: plan.Type{Id: int32(types.T_int32)}},
		&plan.ColDef{Name: "w", Typ: plan.Type{Id: int32(types.T_array_float32), Width: 2}})
	table.Name2ColIndex["category"] = 2
	table.Name2ColIndex["w"] = 3
	if ivf {
		for _, def := range newVectorJoinIvfIndex().IndexDefs {
			def.IndexAlgoParams = `{"op_type":"vector_l2_ops","lists":"4"}`
			table.Indexes = append(table.Indexes, def)
		}
	}
	for i, def := range table.Indexes {
		def.TableExist = true
		ctx.tables[def.IndexTableName] = &plan.TableDef{Name: def.IndexTableName, TblId: uint64(915 + i)}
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

// notNullColumns returns the names of the columns that the table scans of vnull
// under root filter with IS NOT NULL, one entry per scan.
func notNullColumns(query *plan.Query, root int32) [][]string {
	var out [][]string
	var walk func(int32)
	walk = func(id int32) {
		node := query.Nodes[id]
		if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef.GetName() == "vnull" {
			var cols []string
			for _, filter := range node.FilterList {
				fn := filter.GetF()
				if fn == nil || fn.Func.GetObjName() != "isnotnull" || fn.Args[0].GetCol() == nil {
					continue
				}
				name := fn.Args[0].GetCol().Name
				cols = append(cols, name[strings.LastIndex(name, ".")+1:])
			}
			out = append(out, cols)
		}
		for _, child := range node.Children {
			walk(child)
		}
	}
	walk(root)
	return out
}

func requireEveryScanRejects(t *testing.T, scans [][]string, col string) {
	t.Helper()
	require.NotEmpty(t, scans)
	for _, cols := range scans {
		require.Contains(t, cols, col)
	}
}

func requireNoScanRejects(t *testing.T, scans [][]string, col string) {
	t.Helper()
	require.NotEmpty(t, scans)
	for _, cols := range scans {
		require.NotContains(t, cols, col)
	}
}

func TestRankedVectorQueryRejectsNullVectors(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
	}{
		{"force", `select id from vnull order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=force'`},
		{"force desc", `select id from vnull order by l2_distance(v,'[0,0]') desc limit 2 by rank with option 'mode=force'`},
		{"auto desc", `select id from vnull order by l2_distance(v,'[0,0]') desc limit 2 by rank with option 'mode=auto'`},
		{"post desc", `select id from vnull order by l2_distance(v,'[0,0]') desc limit 2 by rank with option 'mode=post'`},
		{"pre volatile", `select id from vnull where rand() < 0.5 order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre'`},
		{"iterative volatile", `select id from vnull where rand() < 0.5 order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=iterative'`},
		{"alias", `select id, l2_distance(v,'[0,0]') as d from vnull order by d limit 2 by rank with option 'mode=force'`},
		{"unindexed column", `select id from vnull order by l2_distance(w,'[0,0]') limit 2 by rank with option 'mode=force'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := nullVectorPlan(t, tc.sql)
			col := "v"
			if tc.name == "unindexed column" {
				col = "w"
			}
			requireEveryScanRejects(t, notNullColumns(query, query.Steps[0]), col)
		})
	}
}

func TestRankedVectorQueryOverJoinRejectsNullVectors(t *testing.T) {
	query := nullVectorPlan(t, `select a.id from vnull a join vnull b on a.id = b.id
		order by l2_distance(a.v,'[0,0]') limit 2 by rank with option 'mode=force'`)
	scans := notNullColumns(query, query.Steps[0])
	require.Len(t, scans, 2)
	rejecting := 0
	for _, cols := range scans {
		if len(cols) > 0 {
			require.Equal(t, []string{"v"}, cols)
			rejecting++
		}
	}
	require.Equal(t, 1, rejecting)
}

func TestRankedAutoRejectsNullVectorsInEveryBranch(t *testing.T) {
	query := nullVectorPlan(t, `select id from vnull where category = 1
		order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=auto'`)
	adaptive := findNodeOfType(query, plan.Node_ADAPTIVE_TOP)
	require.NotNil(t, adaptive)
	require.Len(t, adaptive.Children, 3)
	for _, child := range adaptive.Children {
		// The row-fetch scan rejects NULL vectors; a PRE membership producer does not
		// read the vector column.
		scans := notNullColumns(query, child)
		require.Contains(t, scans[0], "v")
		for _, cols := range scans[1:] {
			require.NotContains(t, cols, "v")
		}
	}
}

func TestRankedPreWithoutFilterKeepsPostPlan(t *testing.T) {
	query := nullVectorPlan(t, `select id from vnull
		order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre'`)
	require.NotNil(t, findNodeOfType(query, plan.Node_INDEX_SEARCH_SCAN))
	// The filter on the vector stays on the joined scan of the async index and makes no PRE plan.
	require.Nil(t, findReachableSemiJoin(query, query.Steps[0]))
	requireEveryScanRejects(t, notNullColumns(query, query.Steps[0]), "v")
}

func TestUnrankedVectorQueryNullVectors(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
	}{
		// No index serves these: the relational order keeps NULL vectors.
		{"desc", `select id from vnull order by l2_distance(v,'[0,0]') desc limit 2`},
		{"no limit", `select id from vnull order by l2_distance(v,'[0,0]')`},
		{"other metric", `select id from vnull order by cosine_distance(v,'[0,0]') limit 2`},
		{"unindexed column", `select id from vnull order by l2_distance(w,'[0,0]') limit 2`},
		{"norm", `select id from vnull order by l2_norm(v) limit 2 by rank with option 'mode=force'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := nullVectorPlan(t, tc.sql)
			scans := notNullColumns(query, query.Steps[0])
			requireNoScanRejects(t, scans, "v")
			requireNoScanRejects(t, scans, "w")
		})
	}
}

func TestIvfImplicitAutoSubstringLookup(t *testing.T) {
	const base = "select id, category from vnull where locate('1',cast(category as varchar(20))) > 0"
	const order = " order by l2_distance(v,'[0,0]') limit "
	vars := map[string]any{"enable_vector_auto_mode_by_default": int8(1)}
	q := nullVectorPlanWith(t, base+order+"30", true, vars)
	top := findNodeOfType(q, plan.Node_ADAPTIVE_TOP)
	require.NotNil(t, top)
	require.Len(t, top.Children, 2)
	require.Nil(t, findReachableSemiJoin(q, top.Children[0]))
	require.NotNil(t, findReachableSemiJoin(q, top.Children[1]))
	for i, child := range top.Children {
		search := findNodeUnder(q, child, plan.Node_INDEX_SEARCH_SCAN)
		require.NotNil(t, search)
		require.Equal(t, i == 1, testIvfScanOptions(t, search.IndexSearchScan).Iterative)
	}
	for _, sql := range []string{
		base + order + "101",
		base + order + "30 offset 99",
		base + " and rand() < 0.5" + order + "30",
		base + order + "30 by rank with option 'mode=auto'",
		base + order + "30 by rank with option 'mode=pre'",
		base + order + "30 by rank with option 'mode=post'",
		"select id from vnull where category=1" + order + "30",
	} {
		other := nullVectorPlanWith(t, sql, true, vars)
		require.Nil(t, findNodeOfType(other, plan.Node_ADAPTIVE_TOP), sql)
	}
}

func TestUnrankedImplicitAutoRejectsNullVectorsInExactBranch(t *testing.T) {
	query := nullVectorPlanWith(t, `select id from vnull where category = 1
		order by l2_distance(v,'[0,0]') limit 2`, true, map[string]any{"enable_vector_auto_mode_by_default": int8(1)})
	require.Nil(t, findNodeOfType(query, plan.Node_ADAPTIVE_TOP))
	require.NotNil(t, findNodeOfType(query, plan.Node_INDEX_SEARCH_SCAN))

	exact := nullVectorPlanWith(t, `select id from vnull where category = 1
		order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=force'`, true, nil)
	require.Nil(t, findNodeOfType(exact, plan.Node_INDEX_SEARCH_SCAN))
	requireEveryScanRejects(t, notNullColumns(exact, exact.Steps[0]), "v")
}

func TestUnrankedIvfQueryKeepsIndexPlanWithoutNotNull(t *testing.T) {
	for _, mode := range []int8{0, 1} {
		query := nullVectorPlanWith(t, `select id from vnull order by l2_distance(v,'[0,0]') limit 2`,
			true, map[string]any{"enable_vector_prefilter_by_default": mode})
		require.NotNil(t, findNodeOfType(query, plan.Node_INDEX_SEARCH_SCAN))
		require.Nil(t, findReachableSemiJoin(query, query.Steps[0]))
		for _, cols := range notNullColumns(query, query.Steps[0]) {
			require.NotContains(t, cols, "v")
		}
	}
}

func TestUnrankedIndexedQueryRejectsNullVectors(t *testing.T) {
	query := nullVectorPlan(t, `select id from vnull order by l2_distance(v,'[0,0]') limit 2`)
	require.NotNil(t, findNodeOfType(query, plan.Node_INDEX_SEARCH_SCAN))
	requireEveryScanRejects(t, notNullColumns(query, query.Steps[0]), "v")
}

func TestRankedVectorQueryShapesRejectNullVectors(t *testing.T) {
	for _, tc := range []struct{ name, sql, col string }{
		{"union", `(select w from vnull) union all (select w from vnull)
			order by l2_distance(w,'[0,0]') desc limit 2 by rank with option 'mode=force'`, "w"},
		{"parenthesized argument", `select id from vnull order by l2_distance((w),'[0,0]') limit 2 by rank with option 'mode=force'`, "w"},
		{"parenthesized alias", `select id, (l2_distance(w,'[0,0]')) as d from vnull order by d limit 2 by rank with option 'mode=force'`, "w"},
		{"argument alias", `select id, w as q from vnull order by l2_distance(q,'[0,0]') limit 2 by rank with option 'mode=force'`, "w"},
		{"duplicate alias", `select id as d, l2_distance(w,'[0,0]') as d from vnull order by d limit 2 by rank with option 'mode=force'`, "w"},
		{"group key", `select w, count(*) from vnull group by w order by l2_distance(w,'[0,0]') limit 2 by rank with option 'mode=force'`, "w"},
		{"window projection", `select id, row_number() over (order by id) as rn from vnull order by l2_distance(w,'[0,0]') limit 1 by rank with option 'mode=force'`, "w"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := nullVectorPlan(t, tc.sql)
			requireEveryScanRejects(t, notNullColumns(query, query.Steps[0]), tc.col)
		})
	}
}

func TestUnrankedIndexedShapesRejectNullVectors(t *testing.T) {
	for _, tc := range []struct{ name, sql string }{
		{"secondary key", `select id from vnull order by l2_distance(v,'[0,0]'), id limit 2`},
		{"join", `select a.id from vnull a join vnull b on a.id = b.id order by l2_distance(a.v,'[0,0]') limit 2`},
		{"window projection", `select id, row_number() over (order by id) as rn from vnull order by l2_distance(v,'[0,0]') limit 2`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := nullVectorPlan(t, tc.sql)
			scans := notNullColumns(query, query.Steps[0])
			found := false
			for _, cols := range scans {
				found = found || slices.Contains(cols, "v")
			}
			require.True(t, found, "scans %v", scans)
		})
	}
}

func TestHasNonDistFnFilterChecksScanTag(t *testing.T) {
	vec := plan.Type{Id: int32(types.T_array_float32)}
	notNull := func(tag int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "isnotnull"},
			Args: []*plan.Expr{{Typ: vec, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag, ColPos: 1}}}},
		}}}
	}
	require.False(t, hasNonDistFnFilter([]*plan.Expr{notNull(7)}, 7, 1, "l2_distance", nil))
	require.True(t, hasNonDistFnFilter([]*plan.Expr{notNull(8)}, 7, 1, "l2_distance", nil))
}

func TestRankedWindowArgumentKeepsNullVectors(t *testing.T) {
	query := nullVectorPlan(t, `select id from vnull order by l2_distance(first_value(w) over (order by id),'[0,0]') limit 1 by rank with option 'mode=force'`)
	requireNoScanRejects(t, notNullColumns(query, query.Steps[0]), "w")
}
