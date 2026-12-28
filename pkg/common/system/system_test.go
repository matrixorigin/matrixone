// Copyright 2021 - 2022 Matrix Origin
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

package system

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elastic/gosigar"
	"github.com/elastic/gosigar/cgroup"
	"github.com/lni/goutils/leaktest"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/stopper"
)

func TestCPU(t *testing.T) {
	defer leaktest.AfterTest(t)()
	st := stopper.NewStopper("test")
	defer st.Stop()
	Run(st)
	mcpu := NumCPU()
	time.Sleep(2 * time.Second)
	acpu := CPUAvailable()
	require.Equal(t, true, float64(mcpu) >= acpu)
}

func TestMemory(t *testing.T) {
	totalMemory := MemoryTotal()
	availableMemory := MemoryAvailable()
	require.Equal(t, true, totalMemory >= availableMemory)
}

func TestMinHierarchicalCgroupLimit(t *testing.T) {
	root := t.TempDir()
	parent := filepath.Join(root, "tenant")
	child := filepath.Join(parent, "query")
	require.NoError(t, os.MkdirAll(child, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "memory.max"), []byte("max\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(parent, "memory.max"), []byte("2147483648\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(child, "memory.max"), []byte("max\n"), 0o600))
	require.Equal(t, uint64(2<<30), minHierarchicalLimit(child, root, "memory.max"))

	// A non-PID-1 process may remain in the same nested cgroup while its
	// ancestor limit is lowered. Re-reading the hierarchy must observe the
	// lower limit instead of retaining a process-start snapshot.
	require.NoError(t, os.WriteFile(filepath.Join(parent, "memory.max"), []byte("1073741824\n"), 0o600))
	require.Equal(t, uint64(1<<30), minHierarchicalLimit(child, root, "memory.max"))

	dir, ok := cgroupDirectory(root, "/tenant", "/tenant/query")
	require.True(t, ok)
	require.Equal(t, filepath.Join(root, "query"), dir)
	_, ok = cgroupDirectory(root, "/tenant", "/other/query")
	require.False(t, ok)
	dir, ok = cgroupDirectory(root, "/", "/tenant/query")
	require.True(t, ok)
	require.Equal(t, filepath.Join(root, "tenant", "query"), dir)
}

// Benchmark_GoRutinues
// goos: darwin
// goarch: arm64
// pkg: github.com/matrixorigin/matrixone/pkg/common/system
// cpu: Apple M1 Pro
// Benchmark_GoRutinues
// Benchmark_GoRutinues/Atomic
// Benchmark_GoRutinues/Atomic-10         	1000000000	         0.5446 ns/op
// Benchmark_GoRutinues/GoMaxProcs
// Benchmark_GoRutinues/GoMaxProcs-10     	87136477	        14.06 ns/op
// Benchmark_GoRutinues/NumGoroutine
// Benchmark_GoRutinues/NumGoroutine-10   	249281432	         4.795 ns/op
func Benchmark_GoRutinues(b *testing.B) {
	var v atomic.Int32
	b.Logf("v: %d, runtime.GOMAXPROCS(0): %d, runtime.NumGoroutine: %d",
		v.Load(), runtime.GOMAXPROCS(0), runtime.NumGoroutine())
	b.Run("Atomic", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			v.Load()
		}
	})
	b.Run("GoMaxProcs", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			runtime.GOMAXPROCS(0)
		}
	})
	b.Run("NumGoroutine", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			runtime.NumGoroutine() // running go routines, not eq GOMAXPROCS
		}
	})
}

func TestEffectiveGoMaxProcs(t *testing.T) {
	tests := []struct {
		name            string
		availableCPUs   int
		currentMaxProcs int
		expected        int
	}{
		{
			name:            "available CPUs unavailable",
			availableCPUs:   0,
			currentMaxProcs: 8,
			expected:        8,
		},
		{
			name:            "scheduler limit unavailable",
			availableCPUs:   24,
			currentMaxProcs: 0,
			expected:        24,
		},
		{
			name:            "scheduler limit below available CPUs",
			availableCPUs:   24,
			currentMaxProcs: 8,
			expected:        8,
		},
		{
			name:            "scheduler limit matches available CPUs",
			availableCPUs:   24,
			currentMaxProcs: 24,
			expected:        24,
		},
		{
			name:            "scheduler limit above available CPUs",
			availableCPUs:   24,
			currentMaxProcs: 32,
			expected:        24,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.expected, effectiveGoMaxProcs(
				test.availableCPUs,
				test.currentMaxProcs,
			))
		})
	}
}

// TestSetGoMaxProcs
// ut for https://github.com/matrixorigin/MO-Cloud/issues/4486
func TestSetGoMaxProcs(t *testing.T) {
	// init
	initMaxProcs := runtime.GOMAXPROCS(0)
	type args struct {
		n int
	}
	tests := []struct {
		name    string
		args    args
		wantRet int
		wantGet int
	}{
		{
			name: "normal",
			args: args{
				n: 5,
			},
			wantRet: initMaxProcs,
			wantGet: 5,
		},
		{
			name: "zero",
			args: args{
				n: 0,
			},
			wantRet: 5,
			wantGet: 5,
		},
		{
			name: "nagetive",
			args: args{
				n: -1,
			},
			wantRet: 5,
			wantGet: 5,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := SetGoMaxProcs(tt.args.n)
			require.Equal(t, tt.wantRet, got)
			gotQuery := GoMaxProcs()
			require.Equal(t, tt.wantGet, gotQuery)
		})
	}
}

// ============================================================================
// Tests for quota refresh debouncing (Issue #20964)
// ============================================================================

func TestShouldRefreshQuotaConfig(t *testing.T) {
	// Reset state
	lastQuotaRefreshTime.Store(0)

	t.Run("first call should allow refresh", func(t *testing.T) {
		if !shouldRefreshQuotaConfig() {
			t.Error("first call should return true")
		}
	})

	t.Run("immediate second call should be debounced", func(t *testing.T) {
		// Simulate a refresh
		lastQuotaRefreshTime.Store(time.Now().UnixNano())

		// Immediate call should be blocked
		if shouldRefreshQuotaConfig() {
			t.Error("immediate second call should return false (debounced)")
		}
	})

	t.Run("call after debounce period should allow refresh", func(t *testing.T) {
		// Set last refresh to 2 seconds ago
		lastQuotaRefreshTime.Store(time.Now().UnixNano() - 2*int64(time.Second))

		if !shouldRefreshQuotaConfig() {
			t.Error("call after debounce period should return true")
		}
	})

	t.Run("call exactly at debounce boundary should allow refresh", func(t *testing.T) {
		// Set last refresh to exactly quotaRefreshDebounceSeconds ago
		lastQuotaRefreshTime.Store(time.Now().UnixNano() - int64(quotaRefreshDebounceSeconds)*int64(time.Second))

		if !shouldRefreshQuotaConfig() {
			t.Error("call at debounce boundary should return true")
		}
	})
}

func TestRefreshQuotaConfigDebounce(t *testing.T) {
	// Reset state
	lastQuotaRefreshTime.Store(0)

	t.Run("refreshQuotaConfig updates timestamp", func(t *testing.T) {
		before := time.Now().UnixNano()
		refreshQuotaConfig()
		after := lastQuotaRefreshTime.Load()

		if after < before {
			t.Errorf("timestamp not updated: got %d, want >= %d", after, before)
		}
	})

	t.Run("multiple rapid refreshes are debounced", func(t *testing.T) {
		lastQuotaRefreshTime.Store(0)

		// First refresh should succeed
		if !shouldRefreshQuotaConfig() {
			t.Fatal("first refresh should be allowed")
		}
		refreshQuotaConfig()

		// Rapid subsequent calls should be blocked
		blocked := 0
		for i := 0; i < 5; i++ {
			if !shouldRefreshQuotaConfig() {
				blocked++
			}
			time.Sleep(100 * time.Millisecond)
		}

		if blocked == 0 {
			t.Error("expected some calls to be debounced")
		}
	})
}

func TestDebounceSimulatesK8sScaling(t *testing.T) {
	// Simulate k8s vertical scaling scenario where kubelet updates
	// both cpu.max and memory.max in quick succession

	lastQuotaRefreshTime.Store(0)

	// First event (cpu.max changed)
	if !shouldRefreshQuotaConfig() {
		t.Fatal("first event should trigger refresh")
	}
	refreshQuotaConfig()
	firstRefreshTime := lastQuotaRefreshTime.Load()

	// Second event (memory.max changed) - happens immediately after
	time.Sleep(10 * time.Millisecond)
	if shouldRefreshQuotaConfig() {
		t.Error("second event should be debounced (< 1s)")
	}

	// Verify timestamp wasn't updated by the debounced call
	if lastQuotaRefreshTime.Load() != firstRefreshTime {
		t.Error("debounced call should not update timestamp")
	}

	// After debounce period, next event should trigger refresh
	time.Sleep(time.Duration(quotaRefreshDebounceSeconds) * time.Second)
	if !shouldRefreshQuotaConfig() {
		t.Error("event after debounce period should trigger refresh")
	}
}

func BenchmarkShouldRefreshQuotaConfig(b *testing.B) {
	lastQuotaRefreshTime.Store(time.Now().UnixNano() - 10*int64(time.Second))

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		shouldRefreshQuotaConfig()
	}
}

func TestConcurrentDebounce(t *testing.T) {
	// Test concurrent access to debounce mechanism
	lastQuotaRefreshTime.Store(0)

	done := make(chan bool, 10)

	// Simulate 10 concurrent goroutines calling shouldRefreshQuotaConfig
	for i := 0; i < 10; i++ {
		go func() {
			for j := 0; j < 100; j++ {
				shouldRefreshQuotaConfig()
				time.Sleep(1 * time.Millisecond)
			}
			done <- true
		}()
	}

	// Wait for all goroutines
	for i := 0; i < 10; i++ {
		<-done
	}

	// Should complete without panic or race condition
	t.Log("concurrent debounce test passed")
}

func TestHostPressureUsage(t *testing.T) {
	m := gosigar.Mem{Total: 100, Free: 3, Used: 97, ActualFree: 71}
	require.Equal(t, uint64(29), hostPressureUsage(m))
	for _, v := range []uint64{0, 2, 3, 101} {
		m.ActualFree = v
		require.Equal(t, uint64(97), hostPressureUsage(m))
	}
}

var cgroupV1Unlimited = uint64(1<<63) - uint64(os.Getpagesize())

func TestCgroupV1PageCounterMax(t *testing.T) {
	for _, page := range []uint64{4096, 16384, 65536} {
		unlimited := uint64(1<<63) - page
		require.Zero(t, normalizeMemoryCapacity(unlimited, page))
		require.Equal(t, unlimited-page, normalizeMemoryCapacity(unlimited-page, page))
	}
}

func TestNormalizeCgroupMemoryLimit(t *testing.T) {
	require.Equal(t, uint64(0), NormalizeMemoryCapacity(0))
	require.Equal(t, uint64(8<<30), NormalizeMemoryCapacity(8<<30))
	require.Equal(t, cgroupV1Unlimited-4096, NormalizeMemoryCapacity(cgroupV1Unlimited-4096))
	require.Equal(t, uint64(0), NormalizeMemoryCapacity(cgroupV1Unlimited))
	require.Equal(t, uint64(0), NormalizeMemoryCapacity(math.MaxInt64))
	require.Equal(t, uint64(0), NormalizeMemoryCapacity(math.MaxUint64))

	require.Equal(t, uint64(0), normalizeCgroupLimit(-1))
	require.Equal(t, uint64(0), normalizeCgroupLimit(0))
	require.Equal(t, uint64(16<<30), normalizeCgroupLimit(16<<30))
	require.Equal(t, uint64(0), normalizeCgroupLimit(int64(cgroupV1Unlimited)))
	require.Equal(t, uint64(0), normalizeCgroupLimit(math.MaxInt64))

	const hostRAM = uint64(251 << 30)
	require.Equal(t, uint64(16<<30), effectiveContainerMemoryTotal(16<<30, hostRAM))
	require.Equal(t, hostRAM, effectiveContainerMemoryTotal(int64(cgroupV1Unlimited), hostRAM))
	require.Equal(t, hostRAM, effectiveContainerMemoryTotal(math.MaxInt64, hostRAM))
	require.Equal(t, uint64(0), effectiveContainerMemoryTotal(int64(cgroupV1Unlimited), cgroupV1Unlimited))
}

func TestMinHierarchicalCgroupLimitIgnoresV1Unlimited(t *testing.T) {
	root := t.TempDir()
	parent := filepath.Join(root, "tenant")
	child := filepath.Join(parent, "query")
	require.NoError(t, os.MkdirAll(child, 0o700))

	// Unlimited cgroup v1 sentinel at every level must return 0 (unbounded),
	// not 9.22 EB.
	require.NoError(t, os.WriteFile(filepath.Join(root, "memory.limit_in_bytes"), []byte(strconv.FormatUint(cgroupV1Unlimited, 10)+"\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(parent, "memory.limit_in_bytes"), []byte("9223372036854775807\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(child, "memory.limit_in_bytes"), []byte(strconv.FormatUint(cgroupV1Unlimited, 10)+"\n"), 0o600))
	require.Equal(t, uint64(0), minHierarchicalLimit(child, root, "memory.limit_in_bytes"))

	// A finite ancestor limit still governs even when the leaf is unlimited.
	require.NoError(t, os.WriteFile(filepath.Join(parent, "memory.limit_in_bytes"), []byte("2147483648\n"), 0o600))
	require.Equal(t, uint64(2<<30), minHierarchicalLimit(child, root, "memory.limit_in_bytes"))
}

func TestRefreshQuotaConfigUnlimitedCgroupFallsBackToHost(t *testing.T) {
	origMem := memoryTotal.Load()
	origCPU := cpuNum.Load()
	origRefresh := lastQuotaRefreshTime.Load()
	t.Cleanup(func() {
		memoryTotal.Store(origMem)
		cpuNum.Store(origCPU)
		lastQuotaRefreshTime.Store(origRefresh)
	})

	const hostRAM = uint64(251 << 30)
	okCPU := func(int) (cgroup.CPUSubsystem, error) {
		return cgroup.CPUSubsystem{}, nil
	}
	okHost := func() (gosigar.Mem, error) {
		return gosigar.Mem{Total: hostRAM}, nil
	}

	t.Run("cgroup v1 PAGE_COUNTER_MAX falls back to host RAM", func(t *testing.T) {
		memoryTotal.Store(0)
		refreshQuotaConfigFrom(quotaSources{
			inContainer: true,
			cpuStats:    okCPU,
			memLimit:    func(int) (int64, error) { return int64(cgroupV1Unlimited), nil },
			hostMemory:  okHost,
		})
		require.Equal(t, hostRAM, MemoryTotal())
	})

	t.Run("cgroup v1 LONG_MAX falls back to host RAM", func(t *testing.T) {
		memoryTotal.Store(0)
		refreshQuotaConfigFrom(quotaSources{
			inContainer: true,
			cpuStats:    okCPU,
			memLimit:    func(int) (int64, error) { return math.MaxInt64, nil },
			hostMemory:  okHost,
		})
		require.Equal(t, hostRAM, MemoryTotal())
	})

	t.Run("cgroup memLimit error falls back to host RAM", func(t *testing.T) {
		memoryTotal.Store(0)
		refreshQuotaConfigFrom(quotaSources{
			inContainer: true,
			cpuStats:    okCPU,
			memLimit:    func(int) (int64, error) { return 0, errors.New("no cgroup memory controller") },
			hostMemory:  okHost,
		})
		require.Equal(t, hostRAM, MemoryTotal())
	})

	t.Run("zero reading at startup falls back to host RAM", func(t *testing.T) {
		memoryTotal.Store(0)
		refreshQuotaConfigFrom(quotaSources{
			inContainer: true,
			cpuStats:    okCPU,
			memLimit:    func(int) (int64, error) { return 0, nil },
			hostMemory:  okHost,
		})
		require.Equal(t, hostRAM, MemoryTotal())
	})

	t.Run("failed refresh preserves finite limit until recovery", func(t *testing.T) {
		memoryTotal.Store(0)
		src := quotaSources{
			inContainer: true,
			cpuStats:    okCPU,
			memLimit:    func(int) (int64, error) { return 8 << 30, nil },
			hostMemory:  okHost,
		}
		refreshQuotaConfigFrom(src)
		require.Equal(t, uint64(8<<30), MemoryTotal())
		src.memLimit = func(int) (int64, error) { return 0, errors.New("read failed") }
		refreshQuotaConfigFrom(src)
		require.Equal(t, uint64(8<<30), MemoryTotal())
		for _, limit := range []int64{0, -1} {
			src.memLimit = func(int) (int64, error) { return limit, nil }
			refreshQuotaConfigFrom(src)
			require.Equal(t, uint64(8<<30), MemoryTotal())
		}
		src.memLimit = func(int) (int64, error) { return 16 << 30, nil }
		refreshQuotaConfigFrom(src)
		require.Equal(t, uint64(16<<30), MemoryTotal())
		src.memLimit = func(int) (int64, error) { return int64(cgroupV1Unlimited), nil }
		refreshQuotaConfigFrom(src)
		require.Equal(t, hostRAM, MemoryTotal())
	})

	t.Run("host fallback error keeps prior MemoryTotal", func(t *testing.T) {
		memoryTotal.Store(32 << 30)
		refreshQuotaConfigFrom(quotaSources{
			inContainer: true,
			cpuStats:    okCPU,
			memLimit:    func(int) (int64, error) { return int64(cgroupV1Unlimited), nil },
			hostMemory:  func() (gosigar.Mem, error) { return gosigar.Mem{}, errors.New("proc unavailable") },
		})
		require.Equal(t, uint64(32<<30), MemoryTotal())
	})
}
