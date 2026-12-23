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
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

// The skipped groups of a batch reach the consumers of the buckets that get its
// rows, once each, over all three ways: handed over, whole and split.
func TestLocalShuffleKeepsSkippedGroups(t *testing.T) {
	mp := mpool.MustNewZero()
	parent := testutil.NewProcessWithOwnedMPool(t, "", mp)
	defer parent.Free()

	input := func(skipped int64, keys ...[]int64) *batch.Batch {
		var all []int64
		for _, k := range keys {
			all = append(all, k...)
		}
		bat := newKeyBatch(mp, all)
		bat.SkippedGroups = skipped
		return bat
	}
	zero, one := keysForBucket(0, 2, 4), keysForBucket(1, 2, 4)
	children := []*colexec.MockOperator{
		colexec.NewMockOperator().WithBatchs([]*batch.Batch{
			input(1, zero), input(10, one), input(200, zero, one), input(0, one)}),
		colexec.NewMockOperator().WithBatchs([]*batch.Batch{input(1000, one)}),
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
				got[i] += result.Batch.SkippedGroups
				rows[i] += int64(result.Batch.RowCount())
			}
		})
	}
	wg.Wait()
	require.Equal(t, [2]int64{8, 16}, rows)
	require.Equal(t, [2]int64{101, 1110}, got)
	for i, arg := range args {
		arg.Reset(parent, false, nil)
		children[i].Reset(parent, false, nil)
	}
	for i, arg := range args {
		arg.Free(parent, false, nil)
		children[i].Free(parent, false, nil)
		arg.Release()
	}
	require.Zero(t, mp.CurrNB())
}
