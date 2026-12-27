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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// Child columns alternate between nullable and non-null. The root's input
// references start with the opposite contract so a stale type is observable.
func projectionRemapFixture(
	t testing.TB, kind pb.Node_NodeType, inputWidth int, slots ...int32,
) (*QueryBuilder, *pb.Node, map[[2]int32]int) {
	t.Helper()
	b := NewQueryBuilder(pb.Query_SELECT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, false)
	child := &pb.Node{NodeType: pb.Node_PROJECT, Children: []int32{0}, BindingTags: []int32{10}}
	for i := range inputWidth {
		typ := pb.Type{Id: int32(types.T_int64), NotNullable: i%2 == 0}
		child.ProjectList = append(child.ProjectList, pb.NewLiteralExpr(typ, &pb.Literal{
			Isnull: !typ.NotNullable, Value: &pb.Literal_I64Val{I64Val: int64(i)},
		}))
		b.nameByColRef[[2]int32{10, int32(i)}] = fmt.Sprintf("s.c%d", i)
	}
	root := &pb.Node{NodeType: kind, Children: []int32{1}, BindingTags: []int32{20}}
	for _, pos := range slots {
		typ := pb.Type{Id: int32(types.T_int64), NotNullable: pos%2 != 0}
		root.ProjectList = append(root.ProjectList, GetColExpr(typ, 10, pos))
	}
	b.qry.Nodes = []*pb.Node{{NodeType: pb.Node_VALUE_SCAN}, child, root}
	return b, root, make(map[[2]int32]int)
}

func TestRetainedProjectionCoordinates(t *testing.T) {
	for _, kind := range []pb.Node_NodeType{pb.Node_PROJECT, pb.Node_MATERIAL} {
		t.Run(kind.String(), func(t *testing.T) {
			b, root, refs := projectionRemapFixture(t, kind, 6, 1, 4, 2, 4, 3)
			// Two outputs read the same input. Another consumer still needs column 0.
			refs[[2]int32{10, 0}] = 1
			for _, i := range []int32{1, 3, 4} {
				refs[[2]int32{20, i}] = 1
			}
			mapping, err := b.remapAllColRefs(2, 0, refs, nil, nil)
			require.NoError(t, err)
			require.Empty(t, root.BindingTags)
			require.Equal(t, [][2]int32{{20, 1}, {20, 3}, {20, 4}}, mapping.localToGlobal)
			require.Len(t, mapping.globalToLocal, 3)
			require.Len(t, root.ProjectList, 3)
			require.Len(t, b.qry.Nodes[1].ProjectList, 3)
			for i, pos := range []int32{2, 2, 1} {
				require.Equal(t, [2]int32{0, int32(i)}, mapping.globalToLocal[mapping.localToGlobal[i]])
				expr := root.ProjectList[i]
				require.Equal(t, int32(0), expr.GetCol().RelPos)
				require.Equal(t, pos, expr.GetCol().ColPos)
				require.Equal(t, []string{"s.c4", "s.c4", "s.c3"}[i], expr.GetCol().Name)
				require.Equal(t, i != 2, expr.Typ.NotNullable)
			}
			require.Equal(t, 1, refs[[2]int32{10, 0}])
			require.Zero(t, refs[[2]int32{10, 4}])
			require.Zero(t, refs[[2]int32{10, 3}])
		})
	}
	t.Run("row carrier", func(t *testing.T) {
		b, root, refs := projectionRemapFixture(t, pb.Node_PROJECT, 4, 3, 0)
		mapping, err := b.remapAllColRefs(2, 0, refs, nil, nil)
		require.NoError(t, err)
		require.True(t, mapping.preserveRowCount)
		require.Equal(t, [][2]int32{{20, 0}}, mapping.localToGlobal)
		require.Len(t, root.ProjectList, 1)
		require.Equal(t, "s.c3", root.ProjectList[0].GetCol().Name)
		require.Zero(t, refs[[2]int32{10, 3}])
	})
	t.Run("grouping sets", func(t *testing.T) {
		b, root, refs := projectionRemapFixture(t, pb.Node_PROJECT, 5, 0, 2, 3, 4)
		root.ExtraOptions = groupingSetExpandOptionPrefix + "2"
		root.GroupingFlag = []bool{true, true, false, true}
		refs[[2]int32{20, 1}] = 1
		mapping, err := b.remapAllColRefs(2, 0, refs, nil, nil)
		require.NoError(t, err)
		require.Equal(t, [][2]int32{{20, 0}, {20, 1}, {20, 2}, {20, 3}}, mapping.localToGlobal)
		require.False(t, root.ProjectList[0].Typ.NotNullable)
		require.True(t, root.ProjectList[1].Typ.NotNullable)
	})
	t.Run("source error after pruning", func(t *testing.T) {
		b, _, refs := projectionRemapFixture(t, pb.Node_PROJECT, 4, 0, 1, 7)
		refs[[2]int32{20, 2}] = 1
		_, err := b.remapAllColRefs(2, 0, refs, nil, nil)
		require.ErrorContains(t, err, "RelPos=10, ColPos=7")
		require.ErrorContains(t, err, "Expression Index: 2")
	})
}

func TestPreInsertProjectionCoordinates(t *testing.T) {
	t.Run("fixed update", func(t *testing.T) {
		b, root, refs := projectionRemapFixture(t, pb.Node_PRE_INSERT, 6, 4, 3, 5, 0)
		root.PreInsertCtx = &pb.PreInsertCtx{
			IsNewUpdate: true, ColOffset: 1, HasTargetSelector: true,
			TargetRowNumberCol: 1, TargetActiveCol: 3, TargetRowIdCol: 2,
		}
		refs[[2]int32{20, 1}] = 1
		original := root.ProjectList
		mapping, err := b.remapAllColRefs(2, 0, refs, nil, nil)
		require.NoError(t, err)
		require.Equal(t, [][2]int32{{20, 0}, {20, 1}, {20, 2}, {20, 3}}, mapping.localToGlobal)
		require.Len(t, root.ProjectList, 4)
		require.NotSame(t, &original[0], &root.ProjectList[0])
		for i, pos := range []int32{2, 1, 3, 0} {
			require.Equal(t, pos, root.ProjectList[i].GetCol().ColPos)
		}
		ctx := root.PreInsertCtx
		require.Equal(t, []int32{1, 3, 2}, []int32{ctx.TargetRowNumberCol, ctx.TargetActiveCol, ctx.TargetRowIdCol})
	})
	t.Run("ODKU target", func(t *testing.T) {
		b, root, refs := projectionRemapFixture(t, pb.Node_PRE_INSERT_UK, 8, 1, 4, 2, 4)
		ctx := &pb.PreInsertUkCtx{
			OdkuTargetArbitration: true, PkColumn: 4,
			KeyColumns: []int32{6}, TargetColumns: []int32{3},
			InsertForeignKeys: []pb.ODKUForeignKeyCheck{{OfferedCols: []pb.ColRef{{RelPos: 10, ColPos: 7}}}},
		}
		root.PreInsertUkCtx = ctx
		refs[[2]int32{20, 1}] = 1
		refs[[2]int32{20, 3}] = 1
		mapping, err := b.remapAllColRefs(2, 0, refs, nil, nil)
		require.NoError(t, err)
		require.Equal(t, [][2]int32{{20, 1}, {20, 3}}, mapping.localToGlobal)
		require.Equal(t, int32(1), ctx.OutputColumns)
		require.Equal(t, int32(1), ctx.PkColumn)
		require.Equal(t, []int32{0}, ctx.TargetColumns)
		require.Equal(t, []int32{2}, ctx.KeyColumns)
		require.Equal(t, int32(3), ctx.InsertForeignKeys[0].OfferedCols[0].ColPos)
		require.Equal(t, int32(1), root.ProjectList[1].GetCol().ColPos)
		for i := range int32(8) {
			require.Zero(t, refs[[2]int32{10, i}])
		}
	})
	t.Run("IGNORE auto increment", func(t *testing.T) {
		b, root, refs := projectionRemapFixture(t, pb.Node_PRE_INSERT_UK, 9, 1, 2, 6, 4)
		ctx := &pb.PreInsertUkCtx{
			InsertIgnoreMultiDedup: true, KeyColumns: []int32{7}, ConflictColumns: []int32{8},
			AutoIncrementReorder: true, AutoIncrementColumn: 6,
			AutoIncrementGeneratedColumn: 5, AutoIncrementOutputColumn: 2,
			InsertAdmitted: &pb.ColRef{RelPos: 10, ColPos: 3},
		}
		root.PreInsertUkCtx = ctx
		refs[[2]int32{20, 2}] = 1
		mapping, err := b.remapAllColRefs(2, 0, refs, nil, nil)
		require.NoError(t, err)
		require.Equal(t, [][2]int32{{20, 2}}, mapping.localToGlobal)
		require.Equal(t, int32(1), ctx.OutputColumns)
		require.Zero(t, ctx.AutoIncrementOutputColumn)
		require.Equal(t, int32(2), ctx.AutoIncrementColumn)
		require.Equal(t, int32(1), ctx.AutoIncrementGeneratedColumn)
		require.Zero(t, ctx.InsertAdmitted.ColPos)
		require.Equal(t, []int32{3}, ctx.KeyColumns)
		require.Equal(t, []int32{4}, ctx.ConflictColumns)
		require.True(t, root.ProjectList[0].Typ.NotNullable)
		for i := range int32(9) {
			require.Zero(t, refs[[2]int32{10, i}])
		}
	})
	for _, tc := range []struct {
		name string
		ctx  *pb.PreInsertUkCtx
		msg  string
	}{
		{"missing target", &pb.PreInsertUkCtx{OdkuTargetArbitration: true, PkColumn: 1}, "ODKU target output was pruned"},
		{"missing auto output", &pb.PreInsertUkCtx{
			InsertIgnoreMultiDedup: true, AutoIncrementReorder: true,
			AutoIncrementColumn: 1, AutoIncrementGeneratedColumn: 2, AutoIncrementOutputColumn: 1,
		}, "INSERT IGNORE auto-increment output was pruned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, root, refs := projectionRemapFixture(t, pb.Node_PRE_INSERT_UK, 4, 0, 1)
			root.PreInsertUkCtx = tc.ctx
			_, err := b.remapAllColRefs(2, 0, refs, nil, nil)
			require.ErrorContains(t, err, tc.msg)
		})
	}
}

func TestRetainedProjectionInvalidLayout(t *testing.T) {
	t.Run("empty carrier", func(t *testing.T) {
		b, _, refs := projectionRemapFixture(t, pb.Node_PROJECT, 2)
		_, err := b.remapAllColRefs(2, 0, refs, nil, nil)
		require.ErrorContains(t, err, "missing row carrier")
	})
	t.Run("selector outside fixed layout", func(t *testing.T) {
		b, root, refs := projectionRemapFixture(t, pb.Node_PRE_INSERT, 4, 2, 1)
		root.PreInsertCtx = &pb.PreInsertCtx{IsNewUpdate: true, HasTargetSelector: true, TargetRowIdCol: 2}
		_, err := b.remapAllColRefs(2, 0, refs, nil, nil)
		require.ErrorContains(t, err, "invalid PRE_INSERT target selector")
		require.Empty(t, refs)
		require.Equal(t, []int32{10}, b.qry.Nodes[1].BindingTags)
	})
}
