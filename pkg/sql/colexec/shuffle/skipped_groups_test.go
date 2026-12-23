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

package shuffle

import (
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each skipped group is counted once, for the bucket of its key, wherever the
// rows of its batch go.
func TestLocalShuffleKeepsSkippedGroups(t *testing.T) {
	mp := mpool.MustNewZero()
	parent := testutil.NewProcessWithOwnedMPool(t, "", mp)
	defer parent.Free()

	skippedKeys := func(keys ...[]int64) *vector.Vector {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(vec, slices.Concat(keys...), nil, mp))
		return vec
	}
	input := func(skipped *vector.Vector, keys ...[]int64) *batch.Batch {
		bat := newKeyBatch(mp, slices.Concat(keys...))
		if skipped != nil {
			bat.SkippedGroups, bat.SkippedKeys = int64(skipped.Length()), skipped
		}
		return bat
	}
	zero, one := keysForBucket(0, 2, 40), keysForBucket(1, 2, 40)
	skipped := []*vector.Vector{
		skippedKeys(zero[4:5]),              // the bucket of the rows
		skippedKeys(zero[5:15]),             // only the other bucket
		skippedKeys(zero[15:18], one[4:34]), // both, unevenly
		skippedKeys(one[34:40]),
	}
	children := []*colexec.MockOperator{
		colexec.NewMockOperator().WithBatchs([]*batch.Batch{

			input(skipped[0], zero[:4]), input(skipped[1], one[:4]),
			input(skipped[2], zero[:4], one[:4]), input(nil, zero[:4], one[:4])}),
		colexec.NewMockOperator().WithBatchs([]*batch.Batch{input(skipped[3], one[:4])}),
	}
	pool := NewShufflePool(2, 2, false)
	var got, rows [2]int64
	var wg sync.WaitGroup
	args := make([]*Shuffle, 2)
	for i := range args {
		proc := parent.NewNoContextChildProc(0)
		proc.BuildPipelineContext(parent.GetTopContext())
		args[i] = newHashShuffle(2, int32(i), pool, children[i])
		require.NoError(t, vm.Prepare(args[i], proc))
		wg.Go(func() {
			for {
				result, err := vm.Exec(args[i], proc)
				if err != nil || result.Batch == nil {
					return
				}
				assert.Nil(t, result.Batch.SkippedKeys)
				got[i] += result.Batch.SkippedGroups
				rows[i] += int64(result.Batch.RowCount())
			}
		})
	}
	wg.Wait()
	require.Equal(t, [2]int64{12, 16}, rows)
	require.Equal(t, [2]int64{14, 36}, got)
	for i, arg := range args {
		arg.Reset(parent, false, nil)
		children[i].Reset(parent, false, nil)
	}
	for i, arg := range args {
		arg.Free(parent, false, nil)
		children[i].Free(parent, false, nil)
		arg.Release()
	}
	for _, vec := range skipped {
		vec.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}

// A range shuffle finds the bucket of a skipped key as it finds that of a row.
func TestSkippedKeysUseTheRangesOfRows(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	defer proc.Free()
	t.Run("int16", func(t *testing.T) { checkSkippedKeyRanges[int16](t, proc, types.T_int16) })
	t.Run("int32", func(t *testing.T) { checkSkippedKeyRanges[int32](t, proc, types.T_int32) })
	t.Run("int64", func(t *testing.T) { checkSkippedKeyRanges[int64](t, proc, types.T_int64) })
	t.Run("uint16", func(t *testing.T) { checkSkippedKeyRanges[uint16](t, proc, types.T_uint16) })
	t.Run("uint32", func(t *testing.T) { checkSkippedKeyRanges[uint32](t, proc, types.T_uint32) })
	t.Run("uint64", func(t *testing.T) { checkSkippedKeyRanges[uint64](t, proc, types.T_uint64) })
}

func checkSkippedKeyRanges[T int16 | int32 | int64 | uint16 | uint32 | uint64](
	t *testing.T, proc *process.Process, oid types.T,
) {
	const buckets = 4
	keys := make([]T, 120)
	for i := range keys {
		keys[i] = T(i)
	}
	for _, bounds := range []bool{false, true} {
		arg := NewArgument()
		arg.BucketNum = buckets
		arg.ShuffleType = int32(plan.ShuffleType_Range)
		arg.ShuffleColMin, arg.ShuffleColMax = 10, 100
		if bounds && oid.IsSignedInt() {
			arg.ShuffleRangeInt64 = []int64{7, 50, 90}
		} else if bounds {
			arg.ShuffleRangeUint64 = []uint64{7, 50, 90}
		}
		arg.ctr.sels = make([][]int64, buckets)
		arg.ctr.shufflePool = NewShufflePool(buckets, 1, false)
		arg.ctr.shufflePool.skippedGroups = make([]atomic.Int64, buckets)
		// All keys at once and runs that fit in one bucket or not.
		for _, size := range []int{len(keys), 10, 1} {
			for part := range slices.Chunk(keys, size) {
				vec := vector.NewVec(oid.ToType(), proc.Mp())
				require.NoError(t, vector.AppendFixedList(vec, part, nil, proc.Mp()))
				rows := batch.NewWithSize(1)
				rows.Vecs[0] = vec
				rows.SetRowCount(len(part))
				want := bucketSelections{sels: arg.clearSels()}
				getShuffledSelsByRangeWithoutNull(arg, rows, &want)
				var counts [buckets]int64
				if want.mixed {
					for bucket, sels := range want.sels {
						counts[bucket] = int64(len(sels))
					}
				} else {
					counts[want.first] = int64(len(part))
				}
				rows.SkippedKeys = vec
				arg.countSkippedGroups(rows)
				for bucket := range counts {
					require.Equal(t, counts[bucket], arg.ctr.shufflePool.skippedGroups[bucket].Swap(0))
				}
				vec.Free(proc.Mp())
			}
		}
		arg.Release()
	}
}
