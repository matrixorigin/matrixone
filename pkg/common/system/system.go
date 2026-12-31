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
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/elastic/gosigar"
	"github.com/elastic/gosigar/cgroup"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/logutil"
)

var (
	// pid is the process ID.
	pid int
	// cpuNum is the total number of CPU of this node.
	cpuNum atomic.Int32
	// memoryTotal is the total memory of this node.
	memoryTotal atomic.Uint64
	// cpuUsage is the CPU statistics updated every second.
	cpuUsage atomic.Uint64

	goMaxProcs atomic.Int32

	// lastQuotaRefreshTime tracks the last time quota config was refreshed.
	// Used to debounce frequent cgroup config changes during k8s vertical scaling.
	lastQuotaRefreshTime atomic.Int64
)

const (
	// quotaRefreshDebounceSeconds is the minimum interval between quota refreshes.
	// This prevents excessive refreshes when kubelet updates both cpu.max and memory.max
	// during vertical pod autoscaling.
	quotaRefreshDebounceSeconds = 1
)

// InContainer returns if the process is running in a container.
func InContainer() bool {
	return pid == 1
}

// NumCPU return the total number of CPU of this node.
func NumCPU() int {
	return int(cpuNum.Load())
}

// CPUAvailable returns the available cpu of this node.
func CPUAvailable() float64 {
	usage := math.Float64frombits(cpuUsage.Load())
	return math.Round((1 - usage) * float64(cpuNum.Load()))
}

// MemoryTotal returns the total size of memory of this node.
func MemoryTotal() uint64 {
	return memoryTotal.Load()
}

// CgroupMemoryLimit returns the memory limit for the current process cgroup,
// including when the process is not PID 1 (for example a systemd scope or a
// nested container cgroup). Zero means unavailable or unbounded.
func CgroupMemoryLimit() uint64 {
	if limit := hierarchicalCgroupMemoryLimit(pid); limit > 0 {
		return limit
	}
	limit, err := cgroup.GetMemLimit(pid)
	if err != nil {
		return 0
	}
	return normalizeCgroupLimit(limit)
}

// NormalizeMemoryCapacity maps a raw memory-capacity reading onto the value
// used by sizing callers. Zero means that no finite capacity was discovered.
// In particular, cgroup v1 reports PAGE_COUNTER_MAX (and some kernels report
// LONG_MAX) for an unlimited hierarchy; treating either as a real capacity
// turns an automatic budget into an effectively infinite (or overflowing) one.
func NormalizeMemoryCapacity(limit uint64) uint64 {
	return normalizeMemoryCapacity(limit, uint64(os.Getpagesize()))
}

func normalizeMemoryCapacity(limit, pageSize uint64) uint64 {
	// cgroup v1 PAGE_COUNTER_MAX in bytes is LONG_MAX rounded down
	// to the kernel page boundary, which can be larger than 4 KiB.
	if limit >= uint64(math.MaxInt64)&^(pageSize-1) {
		return 0
	}
	return limit
}

// normalizeCgroupLimit maps a raw cgroup limit onto "0 means no bound".
func normalizeCgroupLimit(limit int64) uint64 {
	if limit <= 0 {
		return 0
	}
	return NormalizeMemoryCapacity(uint64(limit))
}

func effectiveContainerMemoryTotal(limit int64, hostTotal uint64) uint64 {
	if normalized := normalizeCgroupLimit(limit); normalized > 0 {
		return normalized
	}
	return NormalizeMemoryCapacity(hostTotal)
}

func readCgroupLimit(path string) (uint64, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	value := strings.TrimSpace(string(data))
	if value == "" || value == "max" {
		return 0, false
	}
	limit, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, false
	}
	limit = NormalizeMemoryCapacity(limit)
	return limit, limit != 0
}

func hierarchicalCgroupMemoryLimit(pid int) uint64 {
	cgroupData, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pid))
	if err != nil {
		return 0
	}
	mountData, err := os.ReadFile(fmt.Sprintf("/proc/%d/mountinfo", pid))
	if err != nil {
		return 0
	}

	v2Path := ""
	v1MemoryPath := ""
	for _, line := range strings.Split(string(cgroupData), "\n") {
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 {
			continue
		}
		if parts[0] == "0" && parts[1] == "" {
			v2Path = parts[2]
		}
		for _, controller := range strings.Split(parts[1], ",") {
			if controller == "memory" {
				v1MemoryPath = parts[2]
			}
		}
	}

	for _, line := range strings.Split(string(mountData), "\n") {
		leftRight := strings.SplitN(line, " - ", 2)
		if len(leftRight) != 2 {
			continue
		}
		left := strings.Fields(leftRight[0])
		right := strings.Fields(leftRight[1])
		if len(left) < 5 || len(right) < 3 {
			continue
		}
		mountRoot, mountPoint, fsType := left[3], left[4], right[0]
		switch fsType {
		case "cgroup2":
			if v2Path != "" {
				if dir, ok := cgroupDirectory(mountPoint, mountRoot, v2Path); ok {
					return minHierarchicalLimit(dir, mountPoint, "memory.max")
				}
			}
		case "cgroup":
			if v1MemoryPath != "" && strings.Contains(","+right[2]+",", ",memory,") {
				if dir, ok := cgroupDirectory(mountPoint, mountRoot, v1MemoryPath); ok {
					return minHierarchicalLimit(dir, mountPoint, "memory.limit_in_bytes")
				}
			}
		}
	}
	return 0
}

func cgroupDirectory(mountPoint, mountRoot, processPath string) (string, bool) {
	mountRoot = filepath.Clean(mountRoot)
	processPath = filepath.Clean(processPath)
	rel, err := filepath.Rel(mountRoot, processPath)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return "", false
	}
	return filepath.Join(mountPoint, rel), true
}

func minHierarchicalLimit(dir, mountPoint, filename string) uint64 {
	dir = filepath.Clean(dir)
	mountPoint = filepath.Clean(mountPoint)
	var minimum uint64
	for {
		if limit, ok := readCgroupLimit(filepath.Join(dir, filename)); ok && limit > 0 &&
			(minimum == 0 || limit < minimum) {
			minimum = limit
		}
		if dir == mountPoint {
			break
		}
		parent := filepath.Dir(dir)
		if parent == dir || (parent != mountPoint && !strings.HasPrefix(parent, mountPoint+string(os.PathSeparator))) {
			break
		}
		dir = parent
	}
	return minimum
}

// MemoryAvailable returns the available size of memory of this node.
func MemoryAvailable() uint64 {
	if InContainer() {
		used, err := cgroup.GetMemUsage(pid)
		if err != nil {
			logutil.Errorf("failed to get memory usage: %v", err)
			return 0
		}
		total := memoryTotal.Load()
		if used < 0 || uint64(used) >= total {
			return 0
		}
		return total - uint64(used)
	}
	s := gosigar.ConcreteSigar{}
	mem, err := s.GetMem()
	if err != nil {
		logutil.Errorf("failed to get memory stats: %v", err)
	}
	return mem.Free
}

// MemoryUsedForPressure excludes reclaimable Linux host cache when deciding
// whether to shed work. Preserve cgroup accounting and other OS metrics.
func MemoryUsedForPressure() uint64 {
	if InContainer() || runtime.GOOS != "linux" {
		return MemoryUsed()
	}
	mem, err := (&gosigar.ConcreteSigar{}).GetMem()
	if err != nil {
		logutil.Errorf("failed to get memory stats: %v", err)
		return 0
	}
	return hostPressureUsage(mem)
}

func hostPressureUsage(mem gosigar.Mem) uint64 {
	if mem.ActualFree < mem.Free || mem.ActualFree > mem.Total {
		return mem.Used
	}
	return mem.Total - mem.ActualFree
}

func MemoryUsed() uint64 {
	if InContainer() {
		used, err := cgroup.GetMemUsage(pid)
		if err != nil {
			logutil.Errorf("failed to get memory usage: %v", err)
			return 0
		}
		return uint64(used)
	}
	s := gosigar.ConcreteSigar{}
	mem, err := s.GetMem()
	if err != nil {
		logutil.Errorf("failed to get memory stats: %v", err)
	}
	return mem.Used
}

// MemoryGolang returns the total size of golang's memory.
func MemoryGolang() int {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return int(ms.Alloc)
}

// GoRoutines returns the number of goroutine.
func GoRoutines() int {
	return runtime.NumGoroutine()
}

// GoMaxProcs returns the maximum number of CPUs that can be executing goroutine.
// co-operate with SetGoMaxProcs
func GoMaxProcs() int {
	return int(goMaxProcs.Load())
}

// effectiveGoMaxProcs never raises a scheduler limit already established by
// the Go runtime or GOMAXPROCS, while preserving the detected CPU upper bound.
func effectiveGoMaxProcs(availableCPUs, currentMaxProcs int) int {
	if availableCPUs < 1 {
		return currentMaxProcs
	}
	if currentMaxProcs < 1 {
		return availableCPUs
	}
	if currentMaxProcs < availableCPUs {
		return currentMaxProcs
	}
	return availableCPUs
}

// SetGoMaxProcs
// co-operate with pkg/cnservice/service.handleGoMaxProcs
func SetGoMaxProcs(n int) (ret int) {
	ret = runtime.GOMAXPROCS(n)
	if n < 1 {
		// fix https://github.com/matrixorigin/MO-Cloud/issues/4486
		goMaxProcs.Store(int32(ret))
		logutil.Infof("call runtime.GOMAXPROCS(%d): %d, keep: %d", n, ret, ret)
	} else {
		goMaxProcs.Store(int32(n))
		logutil.Infof("call runtime.GOMAXPROCS(%d): %d, keep: %d", n, ret, n)
	}
	return ret
}

func runWithContainer(stopper *stopper.Stopper) {
	if err := stopper.RunNamedTask("system runner", func(ctx context.Context) {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		var prevStats *cgroup.CPUAccountingSubsystem
		for {
			select {
			case <-ticker.C:
				stats, err := cgroup.GetCPUAcctStats(pid)
				if err != nil {
					logutil.Errorf("failed to get cpu acct cgroup stats: %v", err)
					continue
				}
				if prevStats != nil {
					work := stats.Stats.UserNanos + stats.Stats.SystemNanos -
						(prevStats.Stats.UserNanos + prevStats.Stats.SystemNanos)
					total := uint64(cpuNum.Load()) * uint64(time.Second)
					if total != 0 {
						usage := float64(work) / float64(total)
						cpuUsage.Store(math.Float64bits(usage))
					}
				}
				prevStats = &stats

			case <-ctx.Done():
				return
			}
		}
	}); err != nil {
		logutil.Errorf("failed to start system runner: %v", err)
	}

	// do watch cpu.max and memory.max to upgrade resource.
	runWatchCgroupConfig(stopper)
}

func runWithoutContainer(stopper *stopper.Stopper) {
	if err := stopper.RunNamedTask("system runner", func(ctx context.Context) {
		s := gosigar.ConcreteSigar{}
		cpuC, stopC := s.CollectCpuStats(time.Second)
		for {
			select {
			case cpu := <-cpuC:
				work := cpu.User + cpu.Nice + cpu.Sys
				total := cpu.Total()
				if total != 0 {
					usage := float64(work) / float64(total)
					cpuUsage.Store(math.Float64bits(usage))
				}

			case <-ctx.Done():
				stopC <- struct{}{}
				return
			}
		}
	}); err != nil {
		logutil.Errorf("failed to start system runner: %v", err)
	}
}

// Run starts a new goroutine go calculate the CPU usage.
func Run(stopper *stopper.Stopper) {
	if InContainer() {
		runWithContainer(stopper)
	} else {
		runWithoutContainer(stopper)
	}
	runSystemMonitor(stopper)
}

func runSystemMonitor(stopper *stopper.Stopper) {
	err := stopper.RunTask(
		func(ctx context.Context) {
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()

			last := time.Now()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					interval := time.Since(last)
					if interval > time.Second*2 {
						logutil.Info("system is busy",
							zap.String("expect", "1s"),
							zap.Duration("actual", interval))
					}
					last = time.Now()
				}
			}
		},
	)
	if err != nil {
		panic(err)
	}
}

// shouldRefreshQuotaConfig checks if enough time has passed since last refresh.
// This debounces frequent cgroup updates during k8s vertical scaling where kubelet
// may update both cpu.max and memory.max files even if only one value changed.
func shouldRefreshQuotaConfig() bool {
	now := time.Now().UnixNano()
	last := lastQuotaRefreshTime.Load()

	// Always allow first refresh (last == 0)
	if last == 0 {
		return true
	}

	// Check if debounce period has passed
	return now-last >= int64(quotaRefreshDebounceSeconds)*int64(time.Second)
}

type quotaSources struct {
	inContainer bool
	cpuStats    func(pid int) (cgroup.CPUSubsystem, error)
	memLimit    func(pid int) (int64, error)
	hostMemory  func() (gosigar.Mem, error)
}

func nodeQuotaSources() quotaSources {
	return quotaSources{
		inContainer: InContainer(),
		cpuStats:    cgroup.GetCPUStats,
		memLimit:    cgroup.GetMemLimit,
		hostMemory: func() (gosigar.Mem, error) {
			s := gosigar.ConcreteSigar{}
			return s.GetMem()
		},
	}
}

// refreshQuotaConfig get CPU/Mem config from dev. If run in container, get it from the cgroup config.
// Tips: Currently, the callings are serial in two places: 1) init; 2) runWatchCgroupConfig
func refreshQuotaConfig() {
	refreshQuotaConfigFrom(nodeQuotaSources())
}

func refreshQuotaConfigFrom(src quotaSources) {
	lastQuotaRefreshTime.Store(time.Now().UnixNano())
	hostMemoryTotal := func() (uint64, bool) {
		mem, err := src.hostMemory()
		if err != nil {
			logutil.Errorf("failed to get memory stats: %v", err)
			return 0, false
		}
		return mem.Total, true
	}
	if src.inContainer {
		cpu, err := src.cpuStats(pid)
		if err != nil {
			logutil.Errorf("failed to get cgroup cpu stats: %v", err)
		} else {
			if cpu.CFS.PeriodMicros != 0 && cpu.CFS.QuotaMicros != 0 {
				cpuNum.Store(int32(cpu.CFS.QuotaMicros / cpu.CFS.PeriodMicros))
			} else {
				cpuNum.Store(int32(runtime.NumCPU()))
			}
		}
		limit, err := src.memLimit(pid)
		if err != nil || limit <= 0 {
			if err != nil {
				logutil.Errorf("failed to get cgroup mem limit: %v", err)
			}
			// gosigar can return (0, nil) without reading a value. Only
			// bootstrap from the host until a positive reading confirms
			// a finite quota or an explicit unlimited sentinel.
			if memoryTotal.Load() == 0 {
				if total, ok := hostMemoryTotal(); ok {
					memoryTotal.CompareAndSwap(0, NormalizeMemoryCapacity(total))
				}
			}
		} else if normalized := normalizeCgroupLimit(limit); normalized > 0 {
			memoryTotal.Store(normalized)
		} else {
			// An unlimited cgroup is not a 9.2 EB machine. Fall back to the
			// host memory capacity so automatic consumers keep a finite sizing
			// input while CgroupMemoryLimit remains 0 (unbounded).
			if total, ok := hostMemoryTotal(); ok {
				if effective := effectiveContainerMemoryTotal(limit, total); effective > 0 {
					memoryTotal.Store(effective)
				}
			}
		}
	} else {
		cpuNum.Store(int32(runtime.NumCPU()))
		if total, ok := hostMemoryTotal(); ok {
			memoryTotal.Store(total)
		}
	}
}

func init() {
	pid = os.Getpid()
	refreshQuotaConfig()
	SetGoMaxProcs(effectiveGoMaxProcs(
		int(cpuNum.Load()),
		runtime.GOMAXPROCS(0),
	))
}
