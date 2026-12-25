// Copyright 2024 Matrix Origin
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

package deletion

import (
	"context"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

func TestPartitionDeleteCallDoesNotMutateSharedObjectRef(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc, eng, _, _ := prepareDeletionTest(t, ctrl)

	raw := &Deletion{
		DeleteCtx: &DeleteCtx{
			Ref: &plan.ObjectRef{
				SchemaName: "testDb",
				ObjName:    "testTable",
			},
			Engine:        eng,
			PrimaryKeyIdx: 1,
		},
	}
	require.NoError(t, raw.Prepare(proc))

	op := &PartitionDelete{
		raw: raw,
		meta: partition.PartitionMetadata{
			Partitions: []partition.Partition{
				{
					PartitionID:        1,
					PartitionTableName: "partition_table",
					ExprWithRowID: &pbplan.Expr{
						Typ: pbplan.Type{Id: int32(types.T_bool)},
						Expr: &pbplan.Expr_Lit{
							Lit: &pbplan.Literal{Value: &pbplan.Literal_Bval{Bval: true}},
						},
					},
				},
			},
		},
	}
	bat := batch.NewWithSize(2)
	bat.SetAttributes([]string{"row_id", "pk"})
	bat.Vecs[0] = testutil.MakeRowIdVector([]types.Rowid{types.BuildTestRowid(1, 1)}, nil, proc.Mp())
	bat.Vecs[1] = testutil.MakeInt64Vector([]int64{1}, nil, proc.Mp())
	bat.SetRowCount(1)
	op.AppendChild(
		colexec.NewMockOperator().WithBatchs([]*batch.Batch{
			bat,
		}),
	)

	_, err := op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, "testTable", raw.DeleteCtx.Ref.ObjName)

	raw.Free(proc, false, nil)
	proc.Free()
}

func TestPartitionDeleteAffectedRowsAndMultiPartitionClean(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	defer proc.Free()

	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	relParent := mock_frontend.NewMockRelation(ctrl)
	relP0 := mock_frontend.NewMockRelation(ctrl)
	relP1 := mock_frontend.NewMockRelation(ctrl)

	var p0RowIDs, p1RowIDs []types.Rowid
	relP0.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, bat *batch.Batch, _ string) error {
			p0RowIDs = append(p0RowIDs, vector.MustFixedColWithTypeCheck[types.Rowid](bat.Vecs[0])...)
			return nil
		}).Times(1)
	relP1.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, bat *batch.Batch, _ string) error {
			p1RowIDs = append(p1RowIDs, vector.MustFixedColWithTypeCheck[types.Rowid](bat.Vecs[0])...)
			return nil
		}).Times(1)

	eng.EXPECT().Database(gomock.Any(), "testDb", gomock.Any()).Return(db, nil).AnyTimes()
	db.EXPECT().Relation(gomock.Any(), "part_tbl", gomock.Any()).Return(relParent, nil).AnyTimes()
	db.EXPECT().Relation(gomock.Any(), "part_0", gomock.Any()).Return(relP0, nil).Times(1)
	db.EXPECT().Relation(gomock.Any(), "part_1", gomock.Any()).Return(relP1, nil).Times(1)

	raw := &Deletion{
		DeleteCtx: &DeleteCtx{
			Ref: &plan.ObjectRef{
				SchemaName: "testDb",
				ObjName:    "part_tbl",
			},
			Engine:          eng,
			RowIdIdx:        0,
			PrimaryKeyIdx:   1,
			AddAffectedRows: true,
		},
	}
	require.NoError(t, raw.Prepare(proc))
	defer raw.Free(proc, false, nil)

	partPred := func(eqVal int64) *pbplan.Expr {
		expr, err := plan.BindFuncExprImplByPlanExpr(proc.Ctx, "=", []*pbplan.Expr{
			{Typ: pbplan.Type{Id: int32(types.T_int64)}, Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{ColPos: 1}}},
			{Typ: pbplan.Type{Id: int32(types.T_int64)}, Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{Value: &pbplan.Literal_I64Val{I64Val: eqVal}}}},
		})
		require.NoError(t, err)
		return expr
	}

	op := &PartitionDelete{
		raw: raw,
		meta: partition.PartitionMetadata{
			Partitions: []partition.Partition{
				{PartitionID: 1, PartitionTableName: "part_0", ExprWithRowID: partPred(10)},
				{PartitionID: 2, PartitionTableName: "part_1", ExprWithRowID: partPred(20)},
			},
		},
	}
	var modArg vm.ModificationArgument = op

	r0 := types.BuildTestRowid(1, 1)
	r1 := types.BuildTestRowid(2, 2)
	bat := batch.NewWithSize(2)
	bat.SetAttributes([]string{"row_id", "pk"})
	bat.Vecs[0] = testutil.MakeRowIdVector([]types.Rowid{r0, r1}, nil, proc.Mp())
	bat.Vecs[1] = testutil.MakeInt64Vector([]int64{10, 20}, nil, proc.Mp())
	bat.SetRowCount(2)
	op.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))

	_, err := op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, uint64(2), modArg.GetAffectedRows())
	require.Equal(t, []types.Rowid{r0}, p0RowIDs)
	require.Equal(t, []types.Rowid{r1}, p1RowIDs)
}
