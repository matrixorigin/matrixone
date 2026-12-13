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

package shuffle

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm"
	routing "github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// The tests in this file run on synctest's fake clock. It advances only while
// every goroutine is blocked, so each sleep below is the only elapsed time.

// slowChild takes delay to produce each batch and the end of input.
type slowChild struct {
	*colexec.MockOperator
	delay time.Duration
}

func (c *slowChild) Call(proc *process.Process) (vm.CallResult, error) {
	time.Sleep(c.delay)
	return c.MockOperator.Call(proc)
}

// slowKey is a key expression that takes delay to evaluate column 0. It
// reports lockWait of that as time blocked on a bucket lock: a goroutine
// blocked on a mutex would stop the fake clock.
type slowKey struct {
	colexec.ExpressionExecutor
	shuffle         *Shuffle
	delay, lockWait time.Duration
}

func (e *slowKey) Eval(_ *process.Process, bats []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	time.Sleep(e.delay)
	e.shuffle.ctr.lockWait += e.lockWait
	return bats[0].Vecs[0], nil
}

func (e *slowKey) Free() {}

// onFakeClock runs fn in a synctest bubble with n processes that share mp, and
// checks that fn returned all memory. The processes' background services start
// outside the bubble, which would otherwise wait for them; their pipeline
// contexts belong to it.
func onFakeClock(t *testing.T, n int, fn func(t *testing.T, mp *mpool.MPool, procs []*process.Process)) {
	mp := mpool.MustNewZero()
	parent := testutil.NewProcessWithOwnedMPool(t, "", mp)
	defer parent.Free()
	synctest.Test(t, func(t *testing.T) {
		procs := make([]*process.Process, n)
		for i := range procs {
			procs[i] = parent.NewNoContextChildProc(0)
			procs[i].BuildPipelineContext(parent.GetTopContext())
			defer procs[i].Cancel(nil)
		}
		fn(t, mp, procs)
	})
	require.Zero(t, mp.CurrNB())
}

// keysForBucket returns n distinct int64 keys that hash to bucket.
func keysForBucket(bucket, bucketNum uint64, n int) []int64 {
	keys := make([]int64, 0, n)
	for v := int64(0); len(keys) < n; v++ {
		if routing.SimpleInt64HashToRange(uint64(v), bucketNum) == bucket {
			keys = append(keys, v)
		}
	}
	return keys
}

func newKeyBatch(mp *mpool.MPool, keys []int64) *batch.Batch {
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = testutil.NewInt64Vector(len(keys), types.T_int64.ToType(), mp, false, nil, keys)
	bat.SetRowCount(len(keys))
	return bat
}

func newHashShuffle(bucketNum, idx int32, pool *ShufflePool, child vm.Operator) *Shuffle {
	arg := NewArgument()
	arg.BucketNum = bucketNum
	arg.CurrentShuffleIdx = idx
	arg.ShuffleType = int32(plan.ShuffleType_Hash)
	arg.SetShufflePool(pool)
	arg.AppendChild(child)
	return arg
}

func drainRows(t *testing.T, arg *Shuffle, proc *process.Process) (rows int) {
	for {
		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		if result.Batch == nil || result.Status == vm.ExecStop {
			return rows
		}
		rows += result.Batch.RowCount()
	}
}

// A local shuffle's consumer is idle while its producer runs the child, and
// the producer's partitioning is the shuffle's only work.
func TestLocalShuffleSeparatesWaitFromWork(t *testing.T) {
	const childDelay, keyDelay, lockWait = time.Second, 5 * time.Second, 2 * time.Second

	for _, tc := range []struct {
		name   string
		bucket uint64 // bucket of the input rows; the consumer drains bucket 0
		rows   int
	}{
		{"direct handoff", 0, 4},
		{"other bucket", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			onFakeClock(t, 1, func(t *testing.T, mp *mpool.MPool, procs []*process.Process) {
				proc := procs[0]
				child := &slowChild{
					MockOperator: colexec.NewMockOperator().WithBatchs(
						[]*batch.Batch{newKeyBatch(mp, keysForBucket(tc.bucket, 2, 4))}),
					delay: childDelay,
				}
				pool := NewShufflePool(2, 1, false)
				arg := newHashShuffle(2, 0, pool, child)
				arg.ctr.exprExec = &slowKey{shuffle: arg, delay: keyDelay, lockWait: lockWait}
				require.NoError(t, vm.Prepare(arg, proc))

				require.Equal(t, tc.rows, drainRows(t, arg, proc))
				arg.Reset(proc, false, nil)

				// Two child calls (one batch, then the end) and one key evaluation.
				stats := arg.OpAnalyzer.GetOpStats()
				wait := 2*childDelay + keyDelay
				require.Equal(t, int64(wait), stats.WaitTimeConsumed)
				require.Equal(t, int64(wait), stats.ResourceWaitNS[resource.WaitOther])
				require.Equal(t, int64(keyDelay-lockWait), stats.TimeConsumed)
				require.Zero(t, stats.ResourceQuality)

				child.Reset(proc, false, nil)
				arg.Free(proc, false, nil)
				child.Free(proc, false, nil)
				arg.Release()
			})
		})
	}
}

// A canceled consumer still records the time it was blocked.
func TestLocalShuffleRecordsWaitOnCancel(t *testing.T) {
	onFakeClock(t, 1, func(t *testing.T, _ *mpool.MPool, procs []*process.Process) {
		proc := procs[0]
		child := &slowChild{MockOperator: colexec.NewMockOperator(), delay: 5 * time.Second}
		arg := newHashShuffle(1, 0, NewShufflePool(1, 1, false), child)
		require.NoError(t, vm.Prepare(arg, proc))

		time.AfterFunc(time.Second, func() { proc.Cancel(context.Canceled) })
		_, err := vm.Exec(arg, proc)
		require.ErrorIs(t, err, context.Canceled)

		stats := arg.OpAnalyzer.GetOpStats()
		require.Equal(t, int64(time.Second), stats.WaitTimeConsumed)
		require.Zero(t, stats.TimeConsumed)

		arg.Reset(proc, true, err)
		child.Reset(proc, true, err)
		arg.Free(proc, true, err)
		child.Free(proc, true, err)
		arg.Release()
	})
}

// A synchronous worker is idle while it waits for the other workers of the
// pool to finish, or for room in the pool.
func TestSynchronousShuffleSeparatesWaitFromWork(t *testing.T) {
	t.Run("other workers", func(t *testing.T) {
		onFakeClock(t, 2, func(t *testing.T, _ *mpool.MPool, procs []*process.Process) {
			pool := NewShufflePool(1, 2, true)
			var args [2]*Shuffle
			var children [2]*slowChild
			delays := [2]time.Duration{time.Second, 4 * time.Second}
			for i := range args {
				children[i] = &slowChild{MockOperator: colexec.NewMockOperator(), delay: delays[i]}
				args[i] = newHashShuffle(1, 0, pool, children[i])
				args[i].DrainAllBuckets = true
				require.NoError(t, vm.Prepare(args[i], procs[i]))
			}

			done := make(chan struct{})
			go func() {
				defer close(done)
				drainRows(t, args[1], procs[1])
			}()
			drainRows(t, args[0], procs[0])
			<-done

			stats := args[0].OpAnalyzer.GetOpStats()
			require.Equal(t, int64(delays[1]-delays[0]), stats.WaitTimeConsumed)
			require.Zero(t, stats.TimeConsumed)
			stats = args[1].OpAnalyzer.GetOpStats()
			require.Zero(t, stats.WaitTimeConsumed)
			require.Zero(t, stats.TimeConsumed)

			for i := range args {
				args[i].Reset(procs[i], false, nil)
				children[i].Reset(procs[i], false, nil)
			}
			for i := range args {
				args[i].Free(procs[i], false, nil)
				children[i].Free(procs[i], false, nil)
				args[i].Release()
			}
		})
	})

	t.Run("bucket lock", func(t *testing.T) {
		onFakeClock(t, 1, func(t *testing.T, mp *mpool.MPool, procs []*process.Process) {
			proc := procs[0]
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{newKeyBatch(mp, []int64{1, 2})})
			arg := newHashShuffle(1, 0, NewShufflePool(1, 1, true), child)
			arg.DrainAllBuckets = true
			arg.ctr.exprExec = &slowKey{shuffle: arg, delay: 5 * time.Second, lockWait: 2 * time.Second}
			require.NoError(t, vm.Prepare(arg, proc))
			require.Equal(t, 2, drainRows(t, arg, proc))

			stats := arg.OpAnalyzer.GetOpStats()
			require.Equal(t, int64(2*time.Second), stats.WaitTimeConsumed)
			require.Equal(t, int64(3*time.Second), stats.TimeConsumed)

			arg.Reset(proc, false, nil)
			child.Reset(proc, false, nil)
			arg.Free(proc, false, nil)
			child.Free(proc, false, nil)
			arg.Release()
		})
	})

	t.Run("room in the pool", func(t *testing.T) {
		onFakeClock(t, 1, func(t *testing.T, _ *mpool.MPool, procs []*process.Process) {
			arg := newHashShuffle(1, 0, NewShufflePool(1, 1, true), colexec.NewMockOperator())
			arg.OpAnalyzer = process.NewAnalyzer(0, false, false, opName)

			room := make(chan struct{})
			time.AfterFunc(2*time.Second, func() { close(room) })
			arg.OpAnalyzer.Start()
			require.True(t, arg.waitSpace(procs[0], room))
			arg.OpAnalyzer.Stop()

			stats := arg.OpAnalyzer.GetOpStats()
			require.Equal(t, int64(2*time.Second), stats.WaitTimeConsumed)
			require.Zero(t, stats.TimeConsumed)
		})
	})
}

// Only a contended bucket lock is measured. A blocked mutex cannot be observed
// from outside, so the holder keeps it longer until the writer ran into it.
func TestLockBucketMeasuresContention(t *testing.T) {
	pool := NewShufflePool(1, 1, true)
	var wait time.Duration
	pool.lockBucket(0, &wait)
	require.Zero(t, wait)

	for hold := time.Millisecond; wait == 0 && hold < 5*time.Second; hold *= 2 {
		done := make(chan struct{})
		go func() {
			defer close(done)
			pool.lockBucket(0, &wait)
		}()
		time.Sleep(hold)
		pool.batchLocks[0].Unlock()
		<-done
	}
	pool.batchLocks[0].Unlock()
	require.Positive(t, wait)
}
