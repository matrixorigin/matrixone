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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	p "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestPrunePartitionByExpr(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(
		context.Background(),
		mp,
		nil, // no txn client
		nil, // no txn operator
		nil, // no file service
		nil, // no lock service
		nil, // no query client
		nil, // no hakeeper
		nil, // no udf service
		nil, // no auto increase
		nil,
	)
	defer proc.Free()

	bat := batch.NewWithSize(2)
	defer bat.Clean(mp)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)

	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(1), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(2), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(3), false, proc.Mp()))

	require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte("a"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte("b"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte("c"), false, proc.Mp()))

	bat.SetRowCount(3)

	t.Run("normal filter", func(t *testing.T) {
		// hash 2
		// 1%2=1, 2%2=0, 3%2=1
		expr := plan.NewFunctionExpr(plan.Type{Id: 10}, &plan.ObjectRef{Obj: 0, ObjName: "="}, []*plan.Expr{
			plan.NewFunctionExpr(plan.Type{Id: 28}, &plan.ObjectRef{Obj: 64424509440, ObjName: "%"}, []*plan.Expr{
				plan.NewFunctionExpr(plan.Type{Id: 28}, &plan.ObjectRef{Obj: 90194313216, ObjName: "cast"}, []*plan.Expr{
					plan.NewColExpr(plan.Type{Id: 22}, 0, 0, ""),
					{
						Typ:  plan.Type{Id: 28},
						Expr: &plan.Expr_T{T: &plan.TargetType{}},
					},
				}),
				plan.NewLiteralExpr(plan.Type{Id: 28}, &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 2}}),
			}),
			plan.NewLiteralExpr(plan.Type{Id: 28}, &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 0}}),
		})

		partition := partition.Partition{
			Expr: expr,
		}

		result, err := PrunePartitionByExpr(proc, bat, partition, -1)
		require.NoError(t, err)
		defer result.Clean(mp)
		require.Equal(t, 1, result.RowCount())
	})
}

func TestPrune(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(
		context.Background(),
		mp,
		nil, // no txn client
		nil, // no txn operator
		nil, // no file service
		nil, // no lock service
		nil, // no query client
		nil, // no hakeeper
		nil, // no udf service
		nil, // no auto increase
		nil,
	)
	defer proc.Free()

	bat := batch.NewWithSize(2)
	defer bat.Clean(mp)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)

	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(1), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(2), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(3), false, proc.Mp()))

	require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte("a"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte("b"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte("c"), false, proc.Mp()))

	bat.SetRowCount(3)

	t.Run("multiple partitions", func(t *testing.T) {
		metadata := partition.PartitionMetadata{
			Partitions: []partition.Partition{
				{
					Expr: plan.NewFunctionExpr(plan.Type{Id: 10}, &plan.ObjectRef{Obj: 0, ObjName: "="}, []*plan.Expr{
						plan.NewFunctionExpr(plan.Type{Id: 28}, &plan.ObjectRef{Obj: 64424509440, ObjName: "%"}, []*plan.Expr{
							plan.NewFunctionExpr(plan.Type{Id: 28}, &plan.ObjectRef{Obj: 90194313216, ObjName: "cast"}, []*plan.Expr{
								plan.NewColExpr(plan.Type{Id: 22}, 1, 0, "name"),
								{
									Typ:  plan.Type{Id: 28},
									Expr: &plan.Expr_T{T: &plan.TargetType{}},
								},
							}),
							plan.NewLiteralExpr(plan.Type{Id: 28}, &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 2}}),
						}),
						plan.NewLiteralExpr(plan.Type{Id: 28}, &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 0}}),
					}),
				},
				{
					Expr: plan.NewFunctionExpr(plan.Type{Id: 10}, &plan.ObjectRef{Obj: 0, ObjName: "="}, []*plan.Expr{
						plan.NewFunctionExpr(plan.Type{Id: 28}, &plan.ObjectRef{Obj: 64424509440, ObjName: "%"}, []*plan.Expr{
							plan.NewFunctionExpr(plan.Type{Id: 28}, &plan.ObjectRef{Obj: 90194313216, ObjName: "cast"}, []*plan.Expr{
								plan.NewColExpr(plan.Type{Id: 22}, 1, 0, "name"),
								{
									Typ:  plan.Type{Id: 28},
									Expr: &plan.Expr_T{T: &plan.TargetType{}},
								},
							}),
							plan.NewLiteralExpr(plan.Type{Id: 28}, &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 2}}),
						}),
						plan.NewLiteralExpr(plan.Type{Id: 28}, &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 1}}),
					}),
				},
			},
		}

		result, err := Prune(proc, bat, metadata, -1)
		require.NoError(t, err)
		defer result.Close()
		require.Equal(t, 2, batchCount(result))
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
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
	})
}

func batchCount(result partitionservice.PruneResult) int {
	count := 0
	result.Iter(func(partition partition.Partition, bat *batch.Batch) bool {
		count++
		return true
	})
	return count
}

// Bind real overloads so these tests exercise evaluation with incompatible
// incoming and resolved identities, rather than only inspecting rewritten ASTs.
func bindPartitionTestExpr(t *testing.T, name string, args ...*plan.Expr) *plan.Expr {
	t.Helper()
	expr, err := p.BindFuncExprImplByPlanExpr(context.Background(), name, args)
	require.NoError(t, err)
	return expr
}

func partitionTestColumn(pos int32) *plan.Expr {
	return &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos, Name: "id"}}}
}

func TestPruneRepeatedResolvedIdentity(t *testing.T) {
	for _, shape := range []string{"sum", "square", "nested"} {
		for _, rowID := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/rowid=%v", shape, rowID), func(t *testing.T) {
				mp := mpool.MustNewZeroNoFixed()
				proc := process.NewTopProcess(context.Background(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
				defer proc.Free()
				build := func(pos int32) *plan.Expr {
					value := bindPartitionTestExpr(t, "+", partitionTestColumn(pos), partitionTestColumn(pos))
					if shape == "square" {
						value = bindPartitionTestExpr(t, "*", partitionTestColumn(pos), partitionTestColumn(pos))
					}
					if shape == "nested" {
						value = bindPartitionTestExpr(t, "*", partitionTestColumn(pos), value)
					}
					zero := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}}}
					return bindPartitionTestExpr(t, ">=", value, zero)

				}
				expr, shifted := build(0), build(1)
				original := p.DeepCopyExpr(expr)
				originalShifted := p.DeepCopyExpr(shifted)
				bat := batch.NewWithSize(3)
				index := 2
				if rowID {
					bat = batch.NewWithSize(4)
					bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
					require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.Rowid{}, false, mp))
					index++
				}
				defer bat.Clean(mp)
				offset := 0
				if rowID {
					offset = 1
				}
				for i, v := range []int64{-1, 42, 1} {
					bat.Vecs[i+offset] = vector.NewVec(types.T_int64.ToType(), mp)
					require.NoError(t, vector.AppendFixed(bat.Vecs[i+offset], v, false, mp))
				}
				bat.SetRowCount(1)
				// partitionIndex excludes RowID, while index selects the actual
				// resolved vector in the batch.
				result, err := PrunePartitionByExpr(proc, bat, partition.Partition{Expr: expr, ExprWithRowID: shifted}, 2)
				require.NoError(t, err)
				defer result.Clean(mp)
				require.Equal(t, 1, result.RowCount())
				require.Equal(t, []int64{1}, vector.MustFixedColWithTypeCheck[int64](result.Vecs[index]))
				require.Equal(t, original, expr)
				require.Equal(t, originalShifted, shifted)
			})
		}
	}
}

func TestPartitionColumnTraversal(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reverse=%v", reverse), func(t *testing.T) {
			direct := partitionTestColumn(0)
			nested := bindPartitionTestExpr(t, "+", partitionTestColumn(0), partitionTestColumn(1))
			args := []*plan.Expr{direct, nested}
			if reverse {
				args[0], args[1] = args[1], args[0]
			}
			expr := bindPartitionTestExpr(t, "+", args...)
			// Select the first schema column, preserving the other column.
			mustReplaceColPos(expr, 3)
			require.Equal(t, int32(3), direct.GetCol().ColPos)
			require.Equal(t, int32(3), nested.GetF().Args[0].GetCol().ColPos)
			require.Equal(t, int32(1), nested.GetF().Args[1].GetCol().ColPos)
		})
	}
	root := partitionTestColumn(2)
	mustReplaceColPos(root, 4)
	require.Equal(t, int32(4), root.GetCol().ColPos)

}

func TestPrunePreservesOtherPartitionColumns(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(context.Background(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	defer proc.Free()
	build := func(offset int32) *plan.Expr {
		other := partitionTestColumn(offset + 1)
		other.GetCol().Name = "other"
		sum := bindPartitionTestExpr(t, "+", partitionTestColumn(offset), other)
		zero := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}}}
		return bindPartitionTestExpr(t, "<", sum, zero)

	}
	expr, shifted := build(0), build(1)
	for _, rowID := range []bool{false, true} {
		for _, explicit := range []int32{-1, 2} {
			t.Run(fmt.Sprintf("rowid=%v/index=%d", rowID, explicit), func(t *testing.T) {
				offset := 0
				if rowID {
					offset = 1
				}
				bat := batch.NewWithSize(3 + offset)
				defer bat.Clean(mp)
				if rowID {
					bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
					require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.Rowid{}, false, mp))
				}
				for i, v := range []int64{-1, -100, 1} {
					bat.Vecs[i+offset] = vector.NewVec(types.T_int64.ToType(), mp)
					require.NoError(t, vector.AppendFixed(bat.Vecs[i+offset], v, false, mp))
				}
				bat.SetRowCount(1)
				before, beforeShifted := p.DeepCopyExpr(expr), p.DeepCopyExpr(shifted)
				result, err := PrunePartitionByExpr(proc, bat, partition.Partition{Expr: expr, ExprWithRowID: shifted}, explicit)
				require.NoError(t, err)
				defer result.Clean(mp)
				require.Equal(t, 1, result.RowCount(), "unrelated column must remain -100")
				require.Equal(t, []int64{-100}, vector.MustFixedColWithTypeCheck[int64](result.Vecs[1+offset]))
				require.Equal(t, before, expr)
				require.Equal(t, beforeShifted, shifted)
			})
		}
	}
}

func TestRemapPartitionColumnsPreservesCatalogPredicate(t *testing.T) {
	col := func(pos int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
	}
	predicate := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Args: []*plan.Expr{col(2), col(0), col(2)},
	}}}
	meta := partition.PartitionMetadata{Partitions: []partition.Partition{{Expr: predicate}}}
	mapped, err := RemapPartitionColumns(t.Context(), meta, map[int32]int32{0: 5, 2: 2})
	require.NoError(t, err)
	for i, want := range []int32{2, 5, 2} {
		require.Equal(t, want, mapped.Partitions[0].Expr.GetF().Args[i].GetCol().ColPos)
	}
	require.Equal(t, int32(0), predicate.GetF().Args[1].GetCol().ColPos)
	_, err = RemapPartitionColumns(t.Context(), meta, map[int32]int32{2: 2})
	require.ErrorContains(t, err, "missing partition routing column")
}

func TestValidatePartitionInput(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(context.Background(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	defer proc.Free()
	b := batch.NewWithSize(1)
	b.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	defer b.Clean(mp)
	for _, v := range []int64{0, 1, 3} {
		require.NoError(t, vector.AppendFixed(b.Vecs[0], v, v == 0, mp))
	}
	b.SetRowCount(3)
	two := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 2}}}}
	left := partition.Partition{Expr: bindPartitionTestExpr(t, "<", partitionTestColumn(0), two)}
	right := partition.Partition{Expr: bindPartitionTestExpr(t, ">=", partitionTestColumn(0), two)}
	// The writer routes NULL to the first range. A SQL OR of the two
	// predicates would produce UNKNOWN instead.
	before := mp.CurrNB()
	meta := &partition.PartitionMetadata{Method: partition.PartitionMethod_Range, Partitions: []partition.Partition{left, right}}
	require.NoError(t, Validate(proc, b, meta))
	meta.Partitions = []partition.Partition{left}
	require.ErrorContains(t, Validate(proc, b, meta), "no partition")
	meta.Partitions = []partition.Partition{right, right, left}
	require.ErrorContains(t, Validate(proc, b, meta), "multiple partitions")
	// For HASH, matching the first destination is optional.
	meta.Method = partition.PartitionMethod_Hash
	require.NoError(t, Validate(proc, b, meta))
	meta.Partitions = nil
	require.ErrorContains(t, Validate(proc, b, meta), "missing partition predicates")
	require.Equal(t, before, mp.CurrNB())
	require.Equal(t, 3, b.RowCount())
}

func TestPruneOwnsSplits(t *testing.T) {
	mp, err := mpool.NewMPool("partition splits", 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)
	proc := process.NewTopProcess(t.Context(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	defer proc.Free()

	// Keep the source outside the bounded destination pool so we can force a
	// copy failure after one complete partition and one partial row.
	src := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(src)
	b := batch.NewWithSize(2)
	defer b.Clean(src)
	b.Vecs[0] = vector.NewVec(types.T_int64.ToType(), src)
	b.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), src)
	for _, i := range []int64{1, 2} {
		require.NoError(t, vector.AppendFixed(b.Vecs[0], i, false, src))
		require.NoError(t, vector.AppendBytes(b.Vecs[1], []byte("a variable length payload"), false, src))
	}
	b.SetRowCount(2)
	two := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 2}}}}
	left := partition.Partition{Expr: bindPartitionTestExpr(t, "<", partitionTestColumn(0), two)}
	right := partition.Partition{Expr: bindPartitionTestExpr(t, ">=", partitionTestColumn(0), two)}
	meta := partition.PartitionMetadata{Partitions: []partition.Partition{left, right}}
	before := mp.CurrNB()
	for range 3 {
		result, err := Prune(proc, b, meta, -1)
		require.NoError(t, err)
		require.Greater(t, mp.CurrNB(), before)
		// Both writer phases borrow the same data. Stopping early in the
		// second pass must also free partitions it did not visit.
		require.Equal(t, 2, batchCount(result))
		visits := 0
		result.Iter(func(_ partition.Partition, split *batch.Batch) bool {
			visits++
			require.Equal(t, "a variable length payload", split.Vecs[1].GetStringAt(0))
			return false
		})
		require.Equal(t, 1, visits)
		result.Close()
		require.True(t, result.Empty())
		result.Close()
		require.Equal(t, before, mp.CurrNB())
		require.Equal(t, "a variable length payload", b.Vecs[1].GetStringAt(1))
	}

	_, err = Prune(proc, b, partition.PartitionMetadata{Partitions: []partition.Partition{left}}, -1)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
	require.Equal(t, before, mp.CurrNB())

	require.NoError(t, vector.AppendFixed(b.Vecs[0], int64(3), false, src))
	require.NoError(t, vector.AppendBytes(b.Vecs[1], make([]byte, 2<<20), false, src))
	b.SetRowCount(3)
	_, err = Prune(proc, b, meta, -1)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity), err)
	require.Equal(t, before, mp.CurrNB())
	require.Len(t, b.Vecs[1].GetBytesAt(2), 2<<20)
}
