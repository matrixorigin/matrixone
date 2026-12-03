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

package process

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// growthBenchWork stands in for the hash and aggregate work of one 256-row
// chunk; at SF100 Q18 spends about 23us of CPU per chunk.
func growthBenchWork(iterations int) uint64 {
	x := uint64(1)
	for i := 0; i < iterations; i++ {
		x = x*6364136223846793005 + 1442695040888963407
	}
	return x
}

var growthBenchSink atomic.Uint64

// BenchmarkGroupGrowthBudgetPerChunk replays what every group-by worker does
// for each chunk that creates groups: ask its growth participant for the
// advisory retained limit, then raise its spill-recovery floor. All workers
// share one CN budget, as the group instances of one statement do.
func BenchmarkGroupGrowthBudgetPerChunk(b *testing.B) {
	const workIterations = 20_000
	for _, mode := range []string{"budget", "budget-amortized", "work-only"} {
		for _, workers := range []int{1, 6, 18, 32} {
			benchmarkGroupGrowthBudgetPerChunk(b, mode, workers, workIterations)
		}
	}
}

func benchmarkGroupGrowthBudgetPerChunk(b *testing.B, mode string, workers, workIterations int) {
	{
		b.Run(fmt.Sprintf("%s/workers=%d", mode, workers), func(b *testing.B) {
			budget := MustNewExecutionResourceBudget(1<<50, 1<<50)
			budget.memoryHeadroomProvider = func() (uint64, bool) { return 1 << 45, true }
			budget.memoryHeadroomTTL = executionResourceBudgetCapRefreshTTL
			budget.memoryHeadroomNow = time.Now
			budget.memoryHeadroomSafety = 1 << 30
			generation, err := budget.OpenGeneration(1)
			if err != nil {
				b.Fatal(err)
			}
			type worker struct {
				participant *ExecutionMemoryGrowthParticipant
				recovery    *ExecutionRecoveryCapacity
			}
			ws := make([]worker, workers)
			for i := range ws {
				if ws[i].participant, err = generation.RegisterMemoryGrowthParticipant(); err != nil {
					b.Fatal(err)
				}
				if ws[i].recovery, err = NewExecutionRecoveryCapacity(generation); err != nil {
					b.Fatal(err)
				}
			}
			chunks := b.N/workers + 1
			b.ResetTimer()
			start := time.Now()
			var wg sync.WaitGroup
			for i := range ws {
				wg.Add(1)
				go func(w worker) {
					defer wg.Done()
					var sink uint64
					used, floor, reserved := uint64(0), uint64(0), uint64(0)
					for c := 0; c < chunks; c++ {
						if mode == "work-only" {
							sink += growthBenchWork(workIterations)
							continue
						}
						used += 4 << 10
						floor += 256 * 8
						// budget-amortized asks once per 8K-row batch and grows the
						// recovery floor in 1/8 steps instead of on every chunk.
						if mode == "budget" || c%32 == 0 {
							limit, err := w.participant.RetainedLimit(used)
							if err != nil || limit == 0 {
								panic(err)
							}
						}
						target := floor
						if mode == "budget-amortized" {
							target = floor + floor/8
						}
						if mode == "budget" || floor > reserved {
							if err := w.recovery.EnsureCapacity(target); err != nil {
								panic(err)
							}
							reserved = target
						}
						sink += growthBenchWork(workIterations)
					}
					growthBenchSink.Add(sink)
				}(ws[i])
			}
			wg.Wait()
			elapsed := time.Since(start)
			b.StopTimer()
			b.ReportMetric(float64(chunks*workers)/elapsed.Seconds(), "chunks/s")
			for i := range ws {
				ws[i].participant.Release()
				if _, err := ws[i].recovery.TrimUnusedCapacity(); err != nil {
					b.Fatal(err)
				}
				if err := ws[i].recovery.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
