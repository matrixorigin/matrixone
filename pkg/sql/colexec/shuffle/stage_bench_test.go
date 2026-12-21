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
	"fmt"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	routing "github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// repeatChild returns bat times times, each after work of busy CPU, then a
// recursive marker if it has one, then the end of input.
type repeatChild struct {
	*colexec.MockOperator
	bat      *batch.Batch
	times    int
	work     time.Duration
	last     *batch.Batch
	sent     int
	lastSent bool
}

func (c *repeatChild) Call(*process.Process) (vm.CallResult, error) {
	if c.sent < c.times {
		c.sent++
		for end := time.Now().Add(c.work); time.Now().Before(end); {
		}
		return vm.CallResult{Batch: c.bat}, nil
	}
	if c.last != nil && !c.lastSent {
		c.lastSent = true
		return vm.CallResult{Batch: c.last}, nil
	}
	return vm.CallResult{Status: vm.ExecStop}, nil
}

// mixedKeys returns perBucket keys for every bucket, interleaved, from start
// up, so that every input batch is spread over all buckets.
func mixedKeys(bucketNum, perBucket int, start int64) []int64 {
	byBucket := make([][]int64, bucketNum)
	for v := start; ; v++ {
		b := routing.SimpleInt64HashToRange(uint64(v), uint64(bucketNum))
		if len(byBucket[b]) < perBucket {
			byBucket[b] = append(byBucket[b], v)
		}
		full := true
		for _, keys := range byBucket {
			full = full && len(keys) == perBucket
		}
		if full {
			break
		}
	}
	keys := make([]int64, 0, bucketNum*perBucket)
	for i := range perBucket {
		for b := range byBucket {
			keys = append(keys, byBucket[b][i])
		}
	}
	return keys
}

// stagedWorkers runs one fixed-bucket Shuffle per bucket over one pool, each
// consuming its bucket in its own goroutine, as a local shuffle under a scan.
type stagedWorkers struct {
	mp       *mpool.MPool
	procs    []*process.Process
	args     []*Shuffle
	children []*repeatChild
}

func newStagedWorkers(t testing.TB, bucketNum int, child func(i int, mp *mpool.MPool) *repeatChild) *stagedWorkers {
	w := &stagedWorkers{mp: mpool.MustNewZero()}
	pool := NewShufflePool(int32(bucketNum), int32(bucketNum), false)
	for i := range bucketNum {
		proc := testutil.NewProcessWithMPool(t, "", w.mp)
		proc.BuildPipelineContext(proc.Ctx)
		c := child(i, w.mp)
		arg := newHashShuffle(int32(bucketNum), int32(i), pool, c)
		require.NoError(t, vm.Prepare(arg, proc))
		w.procs = append(w.procs, proc)
		w.args = append(w.args, arg)
		w.children = append(w.children, c)
	}
	return w
}

// consume runs every consumer; onBatch sees each batch a consumer returns.
func (w *stagedWorkers) consume(t testing.TB, onBatch func(i int, bat *batch.Batch)) []error {
	errs := make([]error, len(w.args))
	var wg sync.WaitGroup
	for i := range w.args {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for {
				result, err := vm.Exec(w.args[i], w.procs[i])
				if err != nil {
					errs[i] = err
					return
				}
				if result.Batch == nil || result.Status == vm.ExecStop {
					return
				}
				if onBatch != nil && (result.Batch.Last() || !result.Batch.IsEmpty()) {
					onBatch(i, result.Batch)
				}
			}
		}(i)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("fixed-bucket shuffle workers did not finish")
	}
	return errs
}

func (w *stagedWorkers) close(t testing.TB, failed bool, err error) {
	for i, arg := range w.args {
		arg.Reset(w.procs[i], failed, err)
		w.children[i].Free(w.procs[i], failed, err)
		for _, bat := range []*batch.Batch{w.children[i].bat, w.children[i].last} {
			if bat != nil {
				bat.Clean(w.mp)
			}
		}
		arg.Free(w.procs[i], failed, err)
		arg.Release()
		w.procs[i].Free()
	}
	require.Equal(t, int64(0), w.mp.CurrNB())
	mpool.DeleteMPool(w.mp)
}

func processCPU() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// wideKeyBatch returns a batch of keys in column 0 and cols-1 copies of them,
// as a scan of a few fixed-width columns returns.
func wideKeyBatch(mp *mpool.MPool, keys []int64, cols int) *batch.Batch {
	bat := batch.NewWithSize(cols)
	for c := range cols {
		bat.Vecs[c] = testutil.NewInt64Vector(len(keys), types.T_int64.ToType(), mp, false, nil, keys)
	}
	bat.SetRowCount(len(keys))
	return bat
}

// BenchmarkFixedBucketShuffleUnderScan runs dop local shuffles over one pool.
// Each child "scans" blocks, taking scanWork of CPU per block, and returns
// rowsPerBlock rows of cols columns (four by default) spread over every
// bucket. The total input
// does not depend on dop, so the ideal wall time falls as 1/dop. The sparse
// cases are a filtered scan under a range shuffle; the dense one is a scan
// that keeps every row.
func BenchmarkFixedBucketShuffleUnderScan(b *testing.B) {
	for _, tc := range []struct {
		rowsPerBlock, blocks, cols int
		scanWork                   time.Duration
		solo                       bool
	}{
		// One producer with input, whole batches to another bucket: the lock
		// is not contended, so staging only adds a copy.
		{rowsPerBlock: 25, blocks: 32768, solo: true},
		// One row per bucket at dop 32, at and past the widest staged batch (4).
		{rowsPerBlock: 32, blocks: 2048, cols: 4, scanWork: 33 * time.Microsecond},
		{rowsPerBlock: 32, blocks: 2048, cols: 5, scanWork: 33 * time.Microsecond},
		{rowsPerBlock: 32, blocks: 2048, cols: 64, scanWork: 33 * time.Microsecond},
		{rowsPerBlock: 128, blocks: 8192, scanWork: 33 * time.Microsecond},
		{rowsPerBlock: 512, blocks: 4096, scanWork: 33 * time.Microsecond},
		// 63 rows per bucket: below stageWriteRows, but at dop 32 four BIGINT
		// columns make the writes too wide to stage; they go to the pool.
		{rowsPerBlock: 2016, blocks: 2048, scanWork: 33 * time.Microsecond},
		{rowsPerBlock: 8192, blocks: 512},
	} {
		for _, dop := range []int{4, 8, 16, 32} {
			cols := max(tc.cols, 4)
			name := fmt.Sprintf("rows=%d/cols=%d/dop=%d", tc.rowsPerBlock, cols, dop)
			if tc.solo {
				name = fmt.Sprintf("solo/rows=%d/cols=%d/dop=%d", tc.rowsPerBlock, cols, dop)
			}
			b.Run(name, func(b *testing.B) {
				defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(min(dop, runtime.NumCPU())))
				var wall, cpu time.Duration
				for range b.N {
					w := newStagedWorkers(b, dop, func(i int, mp *mpool.MPool) *repeatChild {
						if tc.solo {
							child := &repeatChild{MockOperator: colexec.NewMockOperator()}
							if i == 0 {
								keys := keysForBucket(1, uint64(dop), tc.rowsPerBlock)
								child.bat, child.times = wideKeyBatch(mp, keys, cols), tc.blocks
							}
							return child
						}
						keys := mixedKeys(dop, tc.rowsPerBlock/dop, int64(i)<<32)
						return &repeatChild{
							MockOperator: colexec.NewMockOperator(),
							bat:          wideKeyBatch(mp, keys, cols),
							times:        tc.blocks / dop,
							work:         tc.scanWork,
						}
					})
					start, cpu0 := time.Now(), processCPU()
					for _, err := range w.consume(b, nil) {
						require.NoError(b, err)
					}
					wall += time.Since(start)
					cpu += processCPU() - cpu0
					w.close(b, false, nil)
				}
				b.ReportMetric(float64(wall.Microseconds())/1000/float64(b.N), "wall-ms")
				b.ReportMetric(float64(cpu.Microseconds())/1000/float64(b.N), "cpu-ms")
			})
		}
	}
}
