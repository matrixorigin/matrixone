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

package mergerecursive

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	routing "github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// A local shuffle above the recursive scan runs the scan in its own producer
// goroutine and hands each batch to the consumer without a copy. The scan
// frees a round only when it is asked for the next one, which the producer
// does only after the consumer is done with the batch it got. A slow consumer
// therefore reads every batch intact, also across rounds of very different
// sizes and when the query is canceled in the middle (#35744).
func TestMergeRecursiveUnderLocalShuffle(t *testing.T) {
	for _, cancelAt := range []int{-1, 4} {
		name := "complete"
		if cancelAt >= 0 {
			name = "canceled"
		}
		t.Run(name, func(t *testing.T) { runUnderLocalShuffle(t, cancelAt) })
	}
}

// runUnderLocalShuffle reads rounds of 3, 1, 6 and 1 batches through a local
// shuffle. With cancelAt >= 0 it cancels the query after that many batches.
func runUnderLocalShuffle(t *testing.T, cancelAt int) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return int64(1 << 30), nil })
	// The shuffle's producer runs under the query context, as in a statement.
	proc.BuildPipelineContext(proc.Base.GetContextBase().BuildQueryCtx(proc.Ctx))
	_, cancelQuery := process.GetQueryCtxFromProc(proc)
	source := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(source) })
	// A constant routing column that hashes to bucket 0: the shuffle hands
	// the scan's own batches to the consumer of that bucket.
	key := int64(0)
	for routing.SimpleInt64HashToRange(uint64(key), 2) != 0 {
		key++
	}
	var input []*batch.Batch
	next := int64(0)
	for _, n := range []int{3, 1, 6, 1} {
		for range n {
			values := make([]int64, 4000)
			for i := range values {
				values[i] = next
				next++
			}
			bat := batch.NewWithSize(2)
			var err error
			bat.Vecs[0], err = vector.NewConstFixed(types.T_int64.ToType(), key, len(values), source)
			require.NoError(t, err)
			bat.Vecs[1] = testutil.NewInt64Vector(len(values), types.T_int64.ToType(), source, false, nil, values)
			bat.SetRowCount(len(values))
			input = append(input, bat)
		}
		marker := batch.NewWithSize(2)
		marker.Vecs[0] = vector.NewVec(types.T_int64.ToType(), source)
		marker.Vecs[1] = vector.NewVec(types.T_int64.ToType(), source)
		marker.SetLast()
		input = append(input, marker)
	}

	scan := &MergeRecursive{}
	scan.AppendChild(colexec.NewMockOperator().WithBatchs(input))
	arg := shuffle.NewArgument()
	arg.BucketNum = 2
	arg.CurrentShuffleIdx = 0
	arg.ShuffleColIdx = 0
	arg.ShuffleType = int32(plan.ShuffleType_Hash)
	arg.SetShufflePool(shuffle.NewShufflePool(2, 1, false))
	arg.AppendChild(scan)
	require.NoError(t, vm.Prepare(arg, proc))

	want, read := int64(0), 0
	for {
		if read == cancelAt {
			cancelQuery()
		}
		result, err := vm.Exec(arg, proc)
		if cancelAt >= 0 && read >= cancelAt {
			// After the cancel the shuffle stops, with or without an error.
			_ = err
			break
		}
		require.NoError(t, err)
		bat := result.Batch
		if bat == nil {
			break
		}
		if bat.IsEmpty() || bat.Last() {
			continue
		}
		// A slow reader: the producer must not touch this batch meanwhile.
		time.Sleep(5 * time.Millisecond)
		got := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[1])
		require.Len(t, got, 4000)
		for _, v := range got {
			require.Equal(t, want, v)
			want++
		}
		read++
	}
	if cancelAt < 0 {
		require.Equal(t, next, want)
	}

	// Reset stops the shuffle's producer before the scan is freed.
	arg.Reset(proc, cancelAt >= 0, nil)
	arg.Free(proc, cancelAt >= 0, nil)
	scan.Free(proc, cancelAt >= 0, nil)
	colexec.FreeMockChildren(scan)
	arg.Release()
	proc.Free()
	require.Zero(t, mp.CurrNB())
	require.Zero(t, source.CurrNB())
}
