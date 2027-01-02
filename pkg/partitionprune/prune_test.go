// Copyright 2022 Matrix Origin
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

package partitionprune

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func newPruneInput(t *testing.T) (*process.Process, *batch.Batch) {
	t.Helper()
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := process.NewTopProcess(context.Background(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	bat := batch.NewWithSize(2)
	t.Cleanup(func() {
		bat.Clean(mp)
		proc.Free()
		require.Zero(t, mp.CurrNB())
		require.Zero(t, mp.OnHeapCurrNB())
	})
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())
	for i, v := range []string{"a", "b", "c"} {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(i+1), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte(v), false, mp))
	}
	bat.SetRowCount(3)
	return proc, bat
}

func parityPartition(typ types.T, id uint64) partition.Partition {
	col := plan.NewColExpr(plan.Type{Id: int32(typ)}, 0, 0, "")
	return partition.Partition{Position: uint32(id), Expr: hashPartitionExpr(col, 2, id)}
}

func requirePrunedRows(t *testing.T, bat *batch.Batch, ids []int64, names ...string) {
	t.Helper()
	require.Equal(t, len(ids), bat.RowCount())
	require.Equal(t, ids, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]))
	for i, name := range names {
		require.Equal(t, name, bat.Vecs[1].GetStringAt(i))
	}
}

func TestPrunePartitionByExpr(t *testing.T) {
	proc, bat := newPruneInput(t)
	// Exercise both the narrower declared key and the input vector's own type.
	for _, typ := range []types.T{types.T_int32, types.T_int64} {
		t.Run(typ.String(), func(t *testing.T) {
			result, err := PrunePartitionByExpr(proc, bat, parityPartition(typ, 0), -1)
			require.NoError(t, err)
			defer result.Clean(proc.Mp())
			requirePrunedRows(t, result, []int64{2}, "b")
			requirePrunedRows(t, bat, []int64{1, 2, 3}, "a", "b", "c")
		})
	}
}

func TestPrune(t *testing.T) {
	proc, bat := newPruneInput(t)
	t.Run("multiple partitions", func(t *testing.T) {
		metadata := partition.PartitionMetadata{Partitions: []partition.Partition{
			parityPartition(types.T_int32, 0), parityPartition(types.T_int32, 1),
		}}
		result, err := Prune(proc, bat, metadata, -1)
		require.NoError(t, err)
		defer result.Close()
		var positions []uint32
		result.Iter(func(part partition.Partition, rows *batch.Batch) bool {
			positions = append(positions, part.Position)
			if part.Position == 0 {
				requirePrunedRows(t, rows, []int64{2}, "b")
			} else {
				requirePrunedRows(t, rows, []int64{1, 3}, "a", "c")
			}
			return true
		})
		require.Equal(t, []uint32{0, 1}, positions)
		requirePrunedRows(t, bat, []int64{1, 2, 3}, "a", "b", "c")
	})

	t.Run("empty partitions", func(t *testing.T) {
		metadata := partition.PartitionMetadata{
			Partitions: []partition.Partition{},
		}

		_, err := Prune(proc, bat, metadata, -1)
		require.Error(t, err)
	})

	t.Run("all rows miss partitions returns invalid input before empty result", func(t *testing.T) {
		metadata := partition.PartitionMetadata{
			Partitions: []partition.Partition{
				{
					Expr: plan.NewLiteralExpr(plan.Type{Id: int32(types.T_bool)}, &plan.Literal{Value: &plan.Literal_Bval{Bval: false}}),
				},
			},
		}

		_, err := Prune(proc, bat, metadata, -1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "Table has no partition for value from column_list")
		var diagnostic *moerr.Error
		require.ErrorAs(t, err, &diagnostic)
		require.Equal(t, moerr.ErrInvalidInput, diagnostic.ErrorCode())
		require.Equal(t, moerr.ER_NO_PARTITION_FOR_GIVEN_VALUE, diagnostic.MySQLCode())
		require.Equal(t, "HY000", diagnostic.SqlState())
	})
}
