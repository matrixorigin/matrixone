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
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestVirtualTimestampReadAndIndexEligibility(t *testing.T) {
	ref := func(pos int32, typ types.T) *pb.Expr {
		return &pb.Expr{Typ: pb.Type{Id: int32(typ)}, Expr: &pb.Expr_Col{Col: &pb.ColRef{ColPos: pos}}}
	}
	table := &pb.TableDef{
		Cols: []*pb.ColDef{
			{Name: "ts", Typ: pb.Type{Id: int32(types.T_timestamp)}},
			{Name: "d", Typ: pb.Type{Id: int32(types.T_date)}, GeneratedCol: &pb.GeneratedCol{Expr: ref(0, types.T_date)}},
			{Name: "child", Typ: pb.Type{Id: int32(types.T_date)}, GeneratedCol: &pb.GeneratedCol{Expr: ref(1, types.T_date)}},
			{Name: "stored", Typ: pb.Type{Id: int32(types.T_date)}, GeneratedCol: &pb.GeneratedCol{Expr: ref(0, types.T_date), IsStored: true}},
			{Name: "stable", Typ: pb.Type{Id: int32(types.T_date)}, GeneratedCol: &pb.GeneratedCol{Expr: ref(3, types.T_date)}},
		},
		Name2ColIndex: map[string]int32{"ts": 0, "d": 1, "child": 2, "stored": 3, "stable": 4},
	}
	require.True(t, virtualTimestampColumn(table, 1))
	require.True(t, virtualTimestampColumn(table, 2))
	require.False(t, virtualTimestampColumn(table, 3))
	require.False(t, virtualTimestampColumn(table, 4))
	require.True(t, indexUsesVirtualTimestamp(&pb.IndexDef{Parts: []string{"stored", "child"}}, table))
	require.False(t, indexUsesVirtualTimestamp(&pb.IndexDef{Parts: []string{"stable"}}, table))

	bound := expandVirtualTimestampColumn(table, 2, 17, 0, make(map[int32]bool))
	require.NotNil(t, bound)
	require.Equal(t, int32(17), bound.GetCol().RelPos)
	require.Equal(t, int32(0), bound.GetCol().ColPos)
	correlated := expandVirtualTimestampColumn(table, 2, 17, 1, make(map[int32]bool))
	require.NotNil(t, correlated)
	require.Equal(t, int32(17), correlated.GetCorr().RelPos)
	require.Equal(t, int32(0), correlated.GetCorr().ColPos)
	require.Equal(t, int32(1), correlated.GetCorr().Depth)

	// A unique key keeps its writer-time value visible to readers. Dependent
	// virtual columns use that same physical leaf.
	table.Indexes = []*pb.IndexDef{{Unique: true, Parts: []string{"d"}}}
	require.False(t, virtualTimestampColumn(table, 1))
	require.False(t, virtualTimestampColumn(table, 2))
	require.False(t, indexUsesVirtualTimestamp(&pb.IndexDef{Parts: []string{"d"}}, table))
}

func TestVirtualTimestampOrdinaryColumnDoesNotAllocate(t *testing.T) {
	table := &pb.TableDef{Cols: make([]*pb.ColDef, 4096)}
	for i := range table.Cols {
		table.Cols[i] = &pb.ColDef{Typ: pb.Type{Id: int32(types.T_int64)}}
	}
	ctx := &BindContext{builder: &QueryBuilder{}}
	binding := &Binding{virtualTimestampTable: table}
	require.Zero(t, testing.AllocsPerRun(10, func() {
		for i := range table.Cols {
			if virtualTimestampColumn(table, int32(i)) {
				panic("ordinary column classified as affected")
			}
			if _, affected, err := ctx.bindVirtualTimestampRead(binding, int32(i), 0); err != nil || affected {
				panic("ordinary column binding changed")
			}
		}
	}))
}

func TestVirtualTimestampClassificationSharedDependencies(t *testing.T) {
	table := &pb.TableDef{
		Cols:          []*pb.ColDef{{Name: "x", Typ: pb.Type{Id: int32(types.T_int32)}}},
		Name2ColIndex: map[string]int32{"x": 0},
	}
	for level := 1; level <= 30; level++ {
		name := fmt.Sprintf("g%d", level)
		previous := &pb.Expr{Typ: pb.Type{Id: int32(types.T_int32)}, Expr: &pb.Expr_Col{Col: &pb.ColRef{ColPos: int32(level - 1)}}}
		expr := &pb.Expr{Typ: pb.Type{Id: int32(types.T_int32)}, Expr: &pb.Expr_F{F: &pb.Function{Args: []*pb.Expr{previous, DeepCopyExpr(previous)}}}}
		table.Cols = append(table.Cols, &pb.ColDef{Name: name, Typ: expr.Typ, GeneratedCol: &pb.GeneratedCol{Expr: expr}})
		table.Name2ColIndex[name] = int32(level)
	}
	start := time.Now()
	require.False(t, indexUsesVirtualTimestamp(&pb.IndexDef{Parts: []string{"g30"}}, table))
	require.Less(t, time.Since(start), 5*time.Second)
}

func TestVirtualTimestampExpansionAdmissionChecksDescendants(t *testing.T) {
	table := &pb.TableDef{Name: "dag", Cols: []*pb.ColDef{{Name: "source", Typ: pb.Type{Id: int32(types.T_datetime)}}}}
	ref := func(pos int32, typ types.T) *pb.Expr {
		return &pb.Expr{Typ: pb.Type{Id: int32(typ)}, Expr: &pb.Expr_Col{Col: &pb.ColRef{ColPos: pos}}}
	}
	table.Cols = append(table.Cols, &pb.ColDef{Name: "g0", Typ: pb.Type{Id: int32(types.T_date)},
		GeneratedCol: &pb.GeneratedCol{Expr: ref(0, types.T_date)}})
	for level := 1; level <= 16; level++ {
		previous := ref(int32(level), types.T_int32)
		table.Cols = append(table.Cols, &pb.ColDef{Name: fmt.Sprintf("g%d", level),
			Typ: pb.Type{Id: int32(types.T_int32)}, GeneratedCol: &pb.GeneratedCol{Expr: &pb.Expr{
				Typ:  pb.Type{Id: int32(types.T_int32)},
				Expr: &pb.Expr_F{F: &pb.Function{Args: []*pb.Expr{previous, DeepCopyExpr(previous)}}},
			}}})
	}
	require.Empty(t, VirtualTimestampExpansionFindings(table), "datetime source is session stable")
	table.Cols[0].Typ.Id = int32(types.T_timestamp)
	// g15 expands to exactly 65,535 surviving expression nodes. DDL
	// admission and runtime expansion must count replaced references alike.
	require.Equal(t, 65535, virtualTimestampReadCost(table, 16))
	require.NotNil(t, expandVirtualTimestampColumn(table, 16, 1, 0, make(map[int32]bool)))
	boundary := &pb.TableDef{Name: "boundary", Cols: append([]*pb.ColDef(nil), table.Cols[:17]...)}
	boundary.Cols = append(boundary.Cols, &pb.ColDef{Name: "exact", GeneratedCol: &pb.GeneratedCol{
		Expr: &pb.Expr{Expr: &pb.Expr_F{F: &pb.Function{Args: []*pb.Expr{ref(16, types.T_int32)}}}},
	}})
	require.Equal(t, maxVirtualTimestampExpansionNodes, virtualTimestampReadCost(boundary, 17))
	require.Empty(t, VirtualTimestampExpansionFindings(boundary))
	require.NotNil(t, expandVirtualTimestampColumn(boundary, 17, 1, 0, make(map[int32]bool)))
	boundary.Cols = append(boundary.Cols, &pb.ColDef{Name: "over", GeneratedCol: &pb.GeneratedCol{
		Expr: &pb.Expr{Expr: &pb.Expr_F{F: &pb.Function{Args: []*pb.Expr{ref(17, types.T_int32)}}}},
	}})
	require.Equal(t, maxVirtualTimestampExpansionNodes+1, virtualTimestampReadCost(boundary, 18))
	require.Equal(t, "over", VirtualTimestampExpansionFindings(boundary)[0].Column)
	require.Nil(t, expandVirtualTimestampColumn(boundary, 18, 1, 0, make(map[int32]bool)))
	findings := VirtualTimestampExpansionFindings(table)
	require.Len(t, findings, 1)
	require.Equal(t, "g16", findings[0].Column)
	require.Equal(t, maxVirtualTimestampExpansionNodes+1, findings[0].Cost)
	require.ErrorContains(t, validateVirtualTimestampExpansion(t.Context(), table), "g16")
	require.Equal(t, maxVirtualTimestampExpansionNodes, saturatingVirtualTimestampCost(maxVirtualTimestampExpansionNodes-1, 1))
	require.Equal(t, maxVirtualTimestampExpansionNodes+1, saturatingVirtualTimestampCost(maxVirtualTimestampExpansionNodes, 1))
}

func TestVirtualTimestampHistoricalOversizeCatalogPlans(t *testing.T) {
	ref := func(pos int32, typ pb.Type) *pb.Expr {
		return &pb.Expr{Typ: typ, Expr: &pb.Expr_Col{Col: &pb.ColRef{ColPos: pos}}}
	}
	table := &pb.TableDef{Name: "legacydag", Cols: []*pb.ColDef{{Name: "ts", ColId: 1, Typ: types.T_timestamp.ToType().PlanType()}}, Name2ColIndex: map[string]int32{"ts": 0}}
	year, err := BindFuncExprImplByPlanExpr(t.Context(), "year", []*pb.Expr{ref(0, table.Cols[0].Typ)})
	require.NoError(t, err)
	table.Cols = append(table.Cols, &pb.ColDef{Name: "g0", ColId: 2, Typ: year.Typ, GeneratedCol: &pb.GeneratedCol{Expr: year}})
	table.Name2ColIndex["g0"] = 1
	// g14 is the first column whose read expression exceeds the budget.
	const lastLevel = 14
	for level := 1; level <= lastLevel; level++ {
		previous := ref(int32(level), table.Cols[level].Typ)
		expr, err := BindFuncExprImplByPlanExpr(t.Context(), "+", []*pb.Expr{previous, DeepCopyExpr(previous)})
		require.NoError(t, err)
		name := fmt.Sprintf("g%d", level)
		table.Cols = append(table.Cols, &pb.ColDef{Name: name, ColId: uint64(level + 2), Typ: expr.Typ, GeneratedCol: &pb.GeneratedCol{Expr: expr}})
		table.Name2ColIndex[name] = int32(level + 1)
	}
	table.Name2ColIndex["val"] = int32(len(table.Cols))
	table.Cols = append(table.Cols, &pb.ColDef{Name: "val", ColId: 20, Typ: types.T_int64.ToType().PlanType()})
	table.Name2ColIndex["updated_at"] = int32(len(table.Cols))
	table.Cols = append(table.Cols, &pb.ColDef{Name: "updated_at", ColId: 21, Typ: types.T_datetime.ToType().PlanType()})
	table.Name2ColIndex["id"] = int32(len(table.Cols))
	table.Cols = append(table.Cols, &pb.ColDef{Name: "id", ColId: 22, Typ: types.T_int64.ToType().PlanType()})
	table.Pkey = &pb.PrimaryKeyDef{Names: []string{"id"}, PkeyColName: "id"}
	table.Name2ColIndex[catalog.Row_ID] = int32(len(table.Cols))
	table.Cols = append(table.Cols, &pb.ColDef{Name: catalog.Row_ID, ColId: 23, Hidden: true,
		Typ: pb.Type{Id: int32(types.T_Rowid), Width: 16, NotNullable: true}})
	require.Equal(t, []VirtualTimestampExpansionFinding{
		{Column: "g14", Cost: maxVirtualTimestampExpansionNodes + 1},
	}, VirtualTimestampExpansionFindings(table))
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	compiler.tables["legacydag"] = table
	compiler.objects["legacydag"] = &pb.ObjectRef{SchemaName: "tpch", ObjName: "legacydag", Obj: 12345}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, "select g14 from legacydag where g14 > 0", 1)
	require.NoError(t, err)
	defer stmt.Free()
	pl, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	projectCount := 0
	exprNodes := 0
	visited := make(map[int32]bool)
	var walk func(int32)
	walk = func(nodeID int32) {
		if visited[nodeID] {
			return
		}
		visited[nodeID] = true
		node := pl.GetQuery().Nodes[nodeID]
		if node.NodeType == pb.Node_PROJECT && node.ExtraOptions == virtualTimestampStageOption {
			require.NotEmpty(t, node.ProjectList)
			require.LessOrEqual(t, len(node.ProjectList), 2*len(table.Cols))
			projectCount++
			for _, expr := range node.ProjectList {
				require.NoError(t, pb.VisitExprTree(expr, func(*pb.Expr) error {
					exprNodes++
					return nil
				}))
			}
		}
		for _, child := range node.Children {
			walk(child)
		}
	}
	for _, step := range pl.GetQuery().Steps {
		walk(step)
	}
	require.Equal(t, lastLevel+1, projectCount)
	require.Less(t, exprNodes, 2000)

	t.Run("ordered primary key update retains duplicate check", func(t *testing.T) {
		compiler.isDml = true
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "update legacydag set id=id+10, val=val+1 order by id", 1)
		require.NoError(t, err)
		defer stmt.Free()
		update, err := BuildPlan(compiler, stmt, false, nil)
		require.NoError(t, err)
		for _, node := range update.GetQuery().Nodes {
			if node == nil || !node.FilterIsBarrier {
				continue
			}
			for _, expr := range node.FilterList {
				if exprContainsFunc(expr, "assert") {
					return
				}
			}
		}
		t.Fatal("ordered primary key update must retain the duplicate-key assertion")
	})

	// The index stores the writer-time key. A staged reader-time value must
	// never replace the physical OLD key used to find and maintain its row.
	const indexTableName = "__mo_index_legacydag_g0"
	table.Indexes = []*pb.IndexDef{{
		IndexName: "idx_g0", IndexTableName: indexTableName,
		IndexAlgo: catalog.MoIndexDefaultAlgo.ToString(),
		Parts:     []string{"g0"}, TableExist: true,
	}}
	indexTable := &pb.TableDef{
		Name: indexTableName, TblId: 12346,
		Cols: []*pb.ColDef{
			{Name: catalog.IndexTableIndexColName, Typ: table.Cols[1].Typ},
			{Name: catalog.IndexTablePrimaryColName, Typ: table.Cols[table.Name2ColIndex["id"]].Typ},
			{Name: catalog.Row_ID, Typ: table.Cols[table.Name2ColIndex[catalog.Row_ID]].Typ},
		},
		Pkey: &pb.PrimaryKeyDef{Names: []string{catalog.IndexTablePrimaryColName}, PkeyColName: catalog.IndexTablePrimaryColName},
		Name2ColIndex: map[string]int32{
			catalog.IndexTableIndexColName: 0, catalog.IndexTablePrimaryColName: 1, catalog.Row_ID: 2,
		},
	}
	compiler.tables[indexTableName] = indexTable
	compiler.objects[indexTableName] = &pb.ObjectRef{SchemaName: "tpch", ObjName: indexTableName, Obj: 12346}
	compiler.id2name[indexTable.TblId] = indexTableName

	// A sequential UPDATE binds each RHS to the current row image. Re-stage
	// the historical DAG for that image, including after a TIMESTAMP write.
	compiler.isDml = true
	for _, sql := range []string{
		"update legacydag set val=g14, updated_at=now()",
		"update legacydag set ts=now(), val=g14",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			update, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			stages := 0
			for _, node := range update.GetQuery().Nodes {
				if node != nil && node.NodeType == pb.Node_PROJECT && node.ExtraOptions == virtualTimestampStageOption {
					stages++
				}
			}
			require.GreaterOrEqual(t, stages, 2*(lastLevel+1), "sequential UPDATE must stage the current row beyond the scan")
			// Inspect the binder plan before optimizer join rewrites change
			// child ordering and collapse the OLD-key projection chain.
			builder := NewQueryBuilder(pb.Query_UPDATE, compiler, false, true)
			_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
			require.NoError(t, err)
			var join *pb.Node
			for _, node := range builder.qry.Nodes {
				if node == nil || node.NodeType != pb.Node_JOIN || len(node.Children) != 2 {
					continue
				}
				right := builder.qry.Nodes[node.Children[1]]
				if right.NodeType == pb.Node_TABLE_SCAN && right.TableDef != nil && right.TableDef.Name == indexTableName {
					join = node
				}
			}
			require.NotNil(t, join, "binder must retain index maintenance join")
			require.NotEmpty(t, join.OnList)
			oldG0Pos := int32(len(table.Cols) + 1)
			foundOldKey := false
			require.NoError(t, pb.VisitExprTree(join.OnList[0], func(expr *pb.Expr) error {
				if col := expr.GetCol(); col != nil && col.ColPos == oldG0Pos {
					foundOldKey = true
				}
				return nil
			}))
			require.True(t, foundOldKey, "index lookup must use the physical OLD g0 slot")
		})
	}
}
