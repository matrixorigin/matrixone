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

package shuffle

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	routing "github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"
)

func TestShuffleStagesOnlyWhenProducersShareALane(t *testing.T) {
	for _, tc := range []struct {
		holders  int32
		drainAll bool
		staged   bool
	}{
		{holders: 2},
		{holders: shuffleProducerTailBlocksPerBucket},
		{holders: shuffleProducerTailBlocksPerBucket + 1, staged: true},
		{holders: 32, staged: true},
		{holders: 32, drainAll: true},
	} {
		arg := NewArgument()
		arg.DrainAllBuckets = tc.drainAll
		arg.SetShufflePool(NewShufflePool(tc.holders, tc.holders, tc.drainAll))
		arg.initStages()
		if !tc.staged {
			require.Nil(t, arg.ctr.stages, "holders %d drainAll %v", tc.holders, tc.drainAll)
			continue
		}
		require.Len(t, arg.ctr.stages, int(tc.holders))
		// A stage holds no more than the pool's per-producer tail.
		require.Equal(t, objectio.BlockMaxRows*shuffleProducerTailBlocksPerBucket/int(tc.holders),
			arg.ctr.shufflePool.producerBatchMaxRows)
		arg.freeStages(testutil.NewProcess(t))
	}
}

// Staged producers deliver every row once, to the consumer of its bucket.
func TestStagedFixedBucketShufflePreservesEveryRow(t *testing.T) {
	const (
		bucketNum = 8
		perBucket = 37
		times     = 300 // more than a staged batch per bucket
	)
	w := newStagedWorkers(t, bucketNum, func(i int, mp *mpool.MPool) *repeatChild {
		keys := mixedKeys(bucketNum, perBucket, int64(i)<<32)
		return &repeatChild{MockOperator: colexec.NewMockOperator(), bat: newKeyBatch(mp, keys), times: times}
	})
	var mu sync.Mutex
	seen := make(map[int64]int)
	wrong := 0
	errs := w.consume(t, func(i int, bat *batch.Batch) {
		keys := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
		mu.Lock()
		defer mu.Unlock()
		for _, k := range keys[:bat.RowCount()] {
			if routing.SimpleInt64HashToRange(uint64(k), bucketNum) != uint64(i) {
				wrong++
			}
			seen[k]++
		}
	})
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.Zero(t, wrong)
	require.Len(t, seen, bucketNum*bucketNum*perBucket)
	for k, n := range seen {
		require.Equal(t, times, n, "key %d", k)
	}
	w.close(t, false, nil)
}

// A recursive marker reaches the consumer only after the producer has written
// every row it read before the marker into the pool.
func TestStagedFixedBucketShuffleWritesRowsBeforeMarker(t *testing.T) {
	const (
		bucketNum = 8
		perBucket = 5
	)
	w := newStagedWorkers(t, bucketNum, func(i int, mp *mpool.MPool) *repeatChild {
		c := &repeatChild{MockOperator: colexec.NewMockOperator()}
		if i == 0 {
			c.bat = newKeyBatch(mp, mixedKeys(bucketNum, perBucket, 0))
			c.times = 1
			c.last = newKeyBatch(mp, nil)
			c.last.Recursive = 1
		}
		return c
	})
	pool := w.args[0].GetShufflePool()
	inPool := -1
	errs := w.consume(t, func(i int, bat *batch.Batch) {
		if i == 0 && bat.Last() {
			// The producer waits for this marker's ack, so the pool is still.
			inPool = 0
			for b := range pool.batchSets {
				pool.batchLocks[b].Lock()
				for _, set := range pool.batchSets[b] {
					inPool += set.RowCount()
				}
				pool.batchLocks[b].Unlock()
			}
		}
	})
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, bucketNum*perBucket, inPool)
	w.close(t, false, nil)
}

// A failed query frees the rows its producers had staged.
func TestStagedFixedBucketShuffleFreesStagesOnCancel(t *testing.T) {
	const bucketNum = 8
	w := newStagedWorkers(t, bucketNum, func(i int, mp *mpool.MPool) *repeatChild {
		keys := mixedKeys(bucketNum, 3, int64(i)<<32)
		return &repeatChild{MockOperator: colexec.NewMockOperator(), bat: newKeyBatch(mp, keys), times: 1 << 30}
	})
	sentinel := context.DeadlineExceeded
	var once sync.Once
	errs := w.consume(t, func(int, *batch.Batch) {
		once.Do(func() {
			for _, proc := range w.procs {
				proc.Cancel(sentinel)
			}
		})
	})
	failed := false
	for _, err := range errs {
		failed = failed || err != nil
	}
	require.True(t, failed)
	w.close(t, true, sentinel)
}
