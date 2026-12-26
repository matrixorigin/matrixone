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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestRestrictedFKChecksUseSQLEquality(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	floatType := Type{Id: int32(types.T_float64)}
	intType := Type{Id: int32(types.T_int32)}
	builder := NewQueryBuilder(plan.Query_UPDATE, NewMockCompilerContext(true), false, false)
	builder.qry.Nodes = []*Node{{
		NodeType: plan.Node_PROJECT,
		ProjectList: []*Expr{
			GetColExpr(floatType, 0, 0), GetColExpr(intType, 0, 1), GetColExpr(floatType, 0, 2),
		},
		Stats: &plan.Stats{Outcnt: 4},
	}}
	table := &TableDef{
		Cols: []*ColDef{
			{Name: "g", ColId: 1, Typ: floatType},
			{Name: "tenant", ColId: 2, Typ: intType},
		},
		Fkeys: []*plan.ForeignKeyDef{{Cols: []uint64{1, 2}}},
	}
	nodeID, err := appendRestrictedFKChecks(builder, nil, 0, 0, table, table.Fkeys, []int{2, 1})
	require.NoError(t, err)
	filters := builder.qry.Nodes[nodeID].FilterList
	require.Len(t, filters, 1)
	assertion := filters[0].GetF()
	require.NotNil(t, assertion)
	require.Equal(t, "assert", assertion.Func.ObjName)

	rows := batch.NewWithSize(3)
	rows.Vecs[0] = vector.NewVec(types.T_float64.ToType())
	rows.Vecs[1] = vector.NewVec(types.T_int32.ToType())
	rows.Vecs[2] = vector.NewVec(types.T_float64.ToType())
	defer rows.Clean(proc.Mp())
	require.NoError(t, vector.AppendFixedList(rows.Vecs[0], []float64{0, 0, 1, 0}, nil, proc.Mp()))
	require.NoError(t, vector.AppendFixedList(rows.Vecs[1], []int32{3, 3, 3, 0}, []bool{false, false, false, true}, proc.Mp()))
	require.NoError(t, vector.AppendFixedList(rows.Vecs[2], []float64{math.Copysign(0, -1), 1, 0, 1}, []bool{false, false, true, false}, proc.Mp()))
	rows.SetRowCount(4)

	// Signed zero is equal, a different non-NULL tuple is not, and a NULL
	// in either final component exempts the tuple from a parent match.
	allowed, free, err := colexec.GetReadonlyResultFromExpression(proc, assertion.Args[0], []*batch.Batch{rows})
	require.NoError(t, err)
	defer free()
	require.False(t, allowed.GetNulls().Any())
	require.Equal(t, []bool{true, false, true, true}, vector.MustFixedColNoTypeCheck[bool](allowed))
}

func TestCascadeRecomputedKeyUsesMaterializedColumns(t *testing.T) {
	typ := Type{Id: int32(types.T_int32)}
	derived := func(pos int32) *plan.GeneratedCol {
		return &plan.GeneratedCol{IsStored: true, Expr: GetColExpr(typ, 0, pos)}
	}
	table := &TableDef{
		Cols: []*ColDef{
			{Name: "x", ColId: 10},
			{Name: "other", ColId: 11},
			{Name: "g", ColId: 12, GeneratedCol: derived(0)},
			{Name: "y", ColId: 13, GeneratedCol: derived(2)},
			{Name: "z", ColId: 14, GeneratedCol: derived(1)},
		},
		Name2ColIndex: map[string]int32{"x": 0, "other": 1, "g": 2, "y": 3, "z": 4},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"y"}},
	}
	up := &dmlPlanCtx{tableDef: table, updateColPosMap: map[string]int{"x": 5}}
	require.NoError(t, up.prepareFKGeneratedColumns())
	fk := &plan.ForeignKeyDef{Cols: []uint64{10, 13}}
	b := NewQueryBuilder(plan.Query_DELETE, NewMockCompilerContext(true), false, false)
	require.True(t, up.recomputesFK(b, fk), "a transitive dependency is recomputed")
	require.False(t, up.recomputesFK(b, &plan.ForeignKeyDef{Cols: []uint64{10, 14}}), "an unrelated generated column keeps its old slot")

	// REPLACE guards changes to a generated primary key instead of assigning it.
	b.qry.StmtType = plan.Query_INSERT
	require.False(t, up.recomputesFK(b, fk))
	table.Pkey = nil
	require.True(t, up.recomputesFK(b, fk), "a missing primary-key descriptor cannot guard y")
}

func TestFKParentWithoutActionGraph(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	ctx.id2name = map[uint64]string{2: "outside", 3: "child", 4: "descendant", 5: "cycle_a", 6: "cycle_b"}
	ctx.tables = map[string]*TableDef{
		"outside":    {TblId: 2},
		"child":      {TblId: 3, Fkeys: []*plan.ForeignKeyDef{{ForeignTbl: 1}}},
		"descendant": {TblId: 4, Fkeys: []*plan.ForeignKeyDef{{ForeignTbl: 3}}},
		"cycle_a":    {TblId: 5, Fkeys: []*plan.ForeignKeyDef{{ForeignTbl: 6}}},
		"cycle_b":    {TblId: 6, Fkeys: []*plan.ForeignKeyDef{{ForeignTbl: 5}}},
	}
	builder := NewQueryBuilder(plan.Query_UPDATE, ctx, false, false)
	bindCtx := NewBindContext(builder, nil)
	for _, tc := range []struct {
		name         string
		root, parent uint64
		stable       bool
	}{
		{"independent", 1, 2, true},
		{"root", 1, 1, false},
		{"descendant", 1, 4, false},
		{"independent cycle", 1, 5, true},
		{"self reference", 1, 0, false},
		{"ambiguous root", 0, 2, false},
		{"missing definition", 1, 7, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			update := dmlPlanCtx{fkActionRoot: tc.root}
			stable, err := update.canLookupParentKey(builder, bindCtx, &plan.ForeignKeyDef{ForeignTbl: tc.parent})
			require.NoError(t, err)
			require.Equal(t, tc.stable, stable)
		})
	}
}

func TestCascadePreservesUnmatchedRowsAfterJoinOrdering(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	builder := NewQueryBuilder(plan.Query_DELETE, ctx, false, false)
	builder.sinkColRef = make(map[[2]int32]int)
	bindCtx := NewBindContext(builder, nil)
	child := ctx.tables["replace_fk_c"]
	rows := foreignKeyRowProject(child, 0)
	rows = append(rows, GetColExpr(child.Cols[1].Typ, 0, 3))
	input := builder.appendNode(&Node{NodeType: plan.Node_VALUE_SCAN, ProjectList: rows}, bindCtx)
	_, _, err := appendOutgoingFKLookup(builder, bindCtx, input, 0, child, []int{0, 3, 2})
	require.NoError(t, err)
	for _, node := range builder.qry.Nodes {
		if node.NodeType == plan.Node_JOIN {
			require.Equal(t, plan.Node_RIGHT, node.JoinType)
			require.True(t, node.IsRightJoin, "a missing parent must reach the FK assertion")
			require.Equal(t, plan.Node_TABLE_SCAN, builder.qry.Nodes[node.Children[0]].NodeType)
			require.Len(t, node.OnList, 1)
			require.GreaterOrEqual(t, HashJoinKeySide(node.OnList[0]), int32(0))
			return
		}
	}
	t.Fatal("missing parent lookup")
}

func TestReduceSinkScanKeepsFKMarkJoinInputs(t *testing.T) {
	q := &Query{
		Nodes: []*Node{
			{NodeType: plan.Node_LOCK_OP},
			{NodeType: plan.Node_SINK, Children: []int32{0}},
			{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}},
			{NodeType: plan.Node_TABLE_SCAN},
			{NodeType: plan.Node_JOIN, JoinType: plan.Node_MARK, Children: []int32{2, 3}},
		},
		Steps: []int32{1, 4},
	}
	reduceSinkSinkScanNodes(q)
	require.Equal(t, []int32{1, 4}, q.Steps)
	require.Equal(t, []int32{2, 3}, q.Nodes[4].Children)
	require.Equal(t, []int32{0}, q.Nodes[2].SourceStep)
}

func TestReduceSinkScanPreservesProjection(t *testing.T) {
	inputType := Type{Id: int32(types.T_decimal64), Width: 18}
	for _, tc := range []struct {
		name            string
		columns         []int32
		want            []types.Decimal64
		projectionScale int32
		direct          bool
	}{
		{name: "empty", want: []types.Decimal64{101, 202, 303}, direct: true},
		{name: "identity", columns: []int32{0, 1, 2}, want: []types.Decimal64{101, 202, 303}, direct: true},
		{name: "prefix", columns: []int32{0, 1}, want: []types.Decimal64{101, 202}},
		{name: "skip middle", columns: []int32{0, 2}, want: []types.Decimal64{101, 303}},
		{name: "reorder", columns: []int32{2, 1, 0}, want: []types.Decimal64{303, 202, 101}},
		{name: "duplicate", columns: []int32{0, 0, 2}, want: []types.Decimal64{101, 101, 303}},
		{name: "different scale", columns: []int32{0, 1, 2}, want: []types.Decimal64{101, 202, 303}, projectionScale: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			projectType := inputType
			projectType.Scale = tc.projectionScale
			project := make([]*Expr, len(tc.columns))
			for i, col := range tc.columns {
				project[i] = GetColExpr(projectType, 0, col)
			}
			input := []*Expr{
				GetColExpr(inputType, 0, 0), GetColExpr(inputType, 0, 1), GetColExpr(inputType, 0, 2),
			}
			q := &Query{
				Nodes: []*Node{
					{NodeType: plan.Node_VALUE_SCAN, ProjectList: input},
					// The sink's metadata is narrower than the batch it sends.
					{NodeType: plan.Node_SINK, Children: []int32{0}, ProjectList: input[:2]},
					{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}, ProjectList: project},
					{NodeType: plan.Node_MULTI_UPDATE, Children: []int32{2}},
				},
				Steps: []int32{1, 3},
			}

			reduceSinkSinkScanNodes(q)
			require.Equal(t, []int32{3}, q.Steps)
			child := q.Nodes[3].Children[0]
			if tc.direct {
				require.Zero(t, child)
			} else {
				require.Equal(t, int32(2), child)
				require.Equal(t, plan.Node_PROJECT, q.Nodes[child].NodeType)
				require.Equal(t, []int32{0}, q.Nodes[child].Children)
				require.Empty(t, q.Nodes[child].SourceStep)
			}

			proc := testutil.NewProcess(t)
			defer proc.Free()
			rows := batch.NewWithSize(3)
			defer rows.Clean(proc.Mp())
			for i, value := range []types.Decimal64{101, 202, 303} {
				rows.Vecs[i] = vector.NewVec(types.New(types.T_decimal64, inputType.Width, inputType.Scale))
				require.NoError(t, vector.AppendFixed(rows.Vecs[i], value, false, proc.Mp()))
			}
			rows.SetRowCount(1)
			output := q.Nodes[child].ProjectList
			require.Len(t, output, len(tc.want))
			for i, expr := range output {
				require.Equal(t, tc.projectionScale, expr.Typ.Scale)
				vec, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{rows})
				require.NoError(t, err)
				defer free()
				require.Equal(t, []types.Decimal64{tc.want[i]}, vector.MustFixedColNoTypeCheck[types.Decimal64](vec))
			}
		})
	}
}

func TestReduceSinkScanMergesChainAndRenumbersRemainingStep(t *testing.T) {
	intType := Type{Id: int32(types.T_int64)}
	input := []*Expr{GetColExpr(intType, 0, 0), GetColExpr(intType, 0, 1)}
	crop := []*Expr{GetColExpr(intType, 0, 1)}
	q := &Query{
		Nodes: []*Node{
			{NodeType: plan.Node_VALUE_SCAN, ProjectList: input},
			{NodeType: plan.Node_SINK, Children: []int32{0}},
			{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}, ProjectList: input},
			{NodeType: plan.Node_SINK, Children: []int32{2}},
			{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{1}, ProjectList: crop},
			{NodeType: plan.Node_SINK, Children: []int32{4}},
			{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{2}},
			{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{2}},
			{NodeType: plan.Node_FILTER, Children: []int32{6}},
			{NodeType: plan.Node_FILTER, Children: []int32{7}},
			{NodeType: plan.Node_JOIN, Children: []int32{8, 9}},
		},
		Steps: []int32{1, 3, 5, 10},
	}

	reduceSinkSinkScanNodes(q)
	require.Equal(t, []int32{5, 10}, q.Steps)
	require.Equal(t, []int32{4}, q.Nodes[5].Children)
	require.Equal(t, plan.Node_PROJECT, q.Nodes[4].NodeType)
	require.Equal(t, []int32{0}, q.Nodes[4].Children)
	require.Empty(t, q.Nodes[4].SourceStep)
	require.Same(t, crop[0], q.Nodes[4].ProjectList[0])
	for _, nodeID := range []int32{6, 7} {
		require.Equal(t, plan.Node_SINK_SCAN, q.Nodes[nodeID].NodeType)
		require.Equal(t, []int32{0}, q.Nodes[nodeID].SourceStep)
	}
}

func TestReduceSinkScanPreservesRecursiveEdges(t *testing.T) {
	// Removing the exchange at step zero moves the anchor, recursive input
	// and feedback edge, including the CTE's second source.
	q := &Query{
		Nodes: []*Node{
			{NodeType: plan.Node_VALUE_SCAN},
			{NodeType: plan.Node_SINK, Children: []int32{0}},
			{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}},
			{NodeType: plan.Node_SINK, Children: []int32{2}},
			{NodeType: plan.Node_RECURSIVE_SCAN, SourceStep: []int32{3}},
			{NodeType: plan.Node_SINK, Children: []int32{4}},
			{NodeType: plan.Node_RECURSIVE_CTE, SourceStep: []int32{1, 2}},
			{NodeType: plan.Node_SINK, Children: []int32{6}, RecursiveSink: true},
		},
		Steps: []int32{1, 3, 5, 7},
	}
	reduceSinkSinkScanNodes(q)
	require.Equal(t, []int32{3, 5, 7}, q.Steps)
	require.Equal(t, []int32{0, 1}, q.Nodes[6].SourceStep)
	require.Equal(t, []int32{2}, q.Nodes[4].SourceStep)
}
