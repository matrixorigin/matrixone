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

package mergecte

import (
	"fmt"
	"math/rand"
	"syscall"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// BenchmarkMergeCTEPairStream measures a round, including queuing the
// winners and releasing the operator. The late round starts with a populated
// set. Its previous output has been sent but the cache is still owned by
// MergeCTE. The input pool is separate. The operator pool includes cached
// rows, while the statement allocation budget counts keys and metadata.
func BenchmarkMergeCTEPairStream(b *testing.B) {
	if !hashtable.Int64BatchHashExact {
		b.Skip("bit matrix requires exact integer hashes")
	}
	for _, sources := range []int{1, 10, 100} {
		for _, dup := range []int{98, 50, 1} {
			for _, round := range []struct {
				name        string
				prior, rows int
			}{
				{"small", 0, 8192},
				{"large", 0, 128 * 8192},
				{"late", 6_000_000, 10_000_000},
				{"settled", 6_000_000, 10_000_000},
			} {
				if round.prior > 0 && (sources != 100 || dup != 98) {
					continue
				}
				b.Run(fmt.Sprintf("%s/src%d/dup%d", round.name, sources, dup), func(b *testing.B) {
					mp := mpool.MustNewZero()
					b.Cleanup(func() { mpool.DeleteMPool(mp) })
					settled := round.name == "settled"
					prior, _ := pairStream(b, mp, sources, 0, round.prior, 0, settled)
					input, want := pairStream(b, mp, sources, round.prior, round.rows, dup, settled)
					for _, workers := range []int{1, 2, 4, 8} {
						for _, path := range []string{"matrix", "packed"} {
							b.Run(fmt.Sprintf("w%d/%s", workers, path), func(b *testing.B) {
								benchPairRound(b, path, workers, prior, input, round.rows, want, settled)
							})
						}
					}
				})
			}
		}
	}
}

// New pairs fill consecutive rows of a dense product, with non-contiguous
// integer values on both axes. Repeats sample uniformly from the prefix
// already emitted, including earlier batches and the previous round.
func pairStream(b *testing.B, mp *mpool.MPool, sources, prior, rows, dup int, settled bool) ([]*batch.Batch, int) {
	rnd := rand.New(rand.NewSource(1))
	var batches []*batch.Batch
	next := prior
	for base := 0; base < rows; base += colexec.DefaultBatchSize {
		n := min(rows-base, colexec.DefaultBatchSize)
		bat := batch.NewWithSize(3)
		b.Cleanup(func() { bat.Clean(mp) })
		batches = append(batches, bat)
		var cols [3][]int64
		for j := range cols {
			v := vector.NewVec(types.T_int64.ToType(), mp)
			bat.Vecs[j] = v
			require.NoError(b, v.PreExtend(n, mp))
			v.SetLength(n)
			cols[j] = vector.MustFixedColNoTypeCheck[int64](v)
		}
		for i := range n {
			pos := base + i
			id := next
			if ((pos+1)*(100-dup)+99)/100 > next-prior {
				next++
			} else {
				id = rnd.Intn(next)
			}
			cols[0][i] = int64(id%sources)*0x7654321 + 3
			target := id / sources
			if settled && id%sources == 0 {
				// Introduce the last 2000 targets through the first source.
				// The other 99 fill consecutive targets, keeping the matrix
				// dense while it learns all 62000 numbers in the first round.
				target = (target + 2000) % 62000
			}
			cols[1][i] = int64(target)*0x1234567 + 17
			cols[2][i] = int64(pos)
		}
		bat.SetRowCount(n)
	}
	return batches, next - prior
}

func benchPairRound(b *testing.B, path string, workers int, prior, input []*batch.Batch, rows, want int, settled bool) {
	proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
	const limit = 2 << 30
	proc.Base.Lim.Size = limit
	budget, err := proc.GetExecutionResourceBudget()
	require.NoError(b, err)
	registry, err := mpool.NewAllocationAccountRegistry(1, 16384)
	require.NoError(b, err)
	account, err := registry.OpenWithController(limit, budget)
	require.NoError(b, err)
	defer func() {
		account.Seal()
		_, err := registry.Finalize(account)
		require.NoError(b, err)
	}()
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true).WithDedupKeys([]int32{0, 1}).WithWorkers(workers)
	defer arg.Release()
	require.NoError(b, arg.SetAllocationAccount(account))
	defer func() {
		arg.Free(proc, false, nil)
		require.NoError(b, arg.ClearAllocationAccount(account))
		require.Zero(b, budget.Used())
	}()
	add := func(batches []*batch.Batch) {
		for _, bat := range batches {
			if _, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat); err != nil {
				b.Fatal(err)
			}
		}
	}
	prepare := func() {
		if err := arg.Prepare(proc); err != nil {
			b.Fatal(err)
		}
		if path == "packed" {
			keys, err := newPackedKeys(proc, &arg.ctr)
			if err != nil {
				b.Fatal(err)
			}
			arg.ctr.keys = keys
		}
	}
	cpu := func() int64 {
		var usage syscall.Rusage
		if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
			b.Fatal(err)
		}
		return usage.Utime.Nano() + usage.Stime.Nano()
	}
	var elapsedCPU int64
	b.ResetTimer()
	start := cpu()
	for range b.N {
		if len(prior) > 0 {
			elapsedCPU += cpu() - start
			b.StopTimer()
			prepare()
			add(prior)
			if settled {
				// Replay full batches to settle the numbering. The tail can be short.
				add(prior[:(defaultSplitRows+colexec.DefaultBatchSize-1)/colexec.DefaultBatchSize])
				if path == "matrix" {
					k := arg.ctr.keys.(*bitMatrix)
					require.Nil(b, k.packed)
					require.Equal(b, uint64(62000), k.columns[1].table.GroupCount())
					if workers > 1 {
						vecs := input[0].Vecs[:2]
						n := input[0].RowCount()
						require.True(b, k.canProbe(vecs, n))
						hints := k.probe(vecs, 0, n, n/2)
						require.NotEmpty(b, hints[0])
						require.NotEmpty(b, hints[1])
					}
				}
			}
			arg.ctr.bats = nil
			b.StartTimer()
			start = cpu()
		} else {
			prepare()
		}
		add(input)
		kept := 0
		for _, bat := range arg.ctr.bats {
			kept += bat.RowCount()
		}
		if kept != want {
			b.Fatalf("kept %d, want %d", kept, want)
		}
		arg.Reset(proc, false, nil)
	}
	elapsedCPU += cpu() - start
	b.StopTimer()
	candidates := float64(b.N) * float64(rows)
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/candidates, "ns/candidate")
	b.ReportMetric(float64(elapsedCPU)/candidates, "cpu-ns/candidate")
	pool, _ := proc.Mp().ResourceSnapshot()
	b.ReportMetric(float64(pool.PeakLiveBytes)/(1<<20), "pool-peak-MiB")
	b.ReportMetric(float64(budget.Peak())/(1<<20), "budget-peak-MiB")
}
