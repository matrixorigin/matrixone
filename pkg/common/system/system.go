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
	"io"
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
// nested container cgroup). Zero means unavailable.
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
// used by the sizing callers. Zero means that no finite capacity was
// discovered. In particular, cgroup v1 reports PAGE_COUNTER_MAX (and some
// kernels report LONG_MAX) for an unlimited hierarchy; treating either as a
// real capacity turns an automatic budget into an effectively infinite one.
//
// This is exported because callers that combine MemoryTotal with
// CgroupMemoryLimit must apply the same normalization to both sources. A
// physical host cannot have a finite memory capacity anywhere near this
// sentinel, so values at or above it are unambiguously invalid for sizing.
func NormalizeMemoryCapacity(limit uint64) uint64 {
	return normalizeMemoryCapacity(limit, uint64(os.Getpagesize()))
}

func normalizeMemoryCapacity(limit, pageSize uint64) uint64 {
	if limit == 0 {
		return 0
	}
	if pageSize == 0 || pageSize&(pageSize-1) != 0 {
		pageSize = 4096
	}
	// cgroup v1 PAGE_COUNTER_MAX in bytes is LONG_MAX rounded down to the
	// kernel page boundary (4 KiB, 16 KiB, or 64 KiB). Cap against both
	// the runtime page size and the 4 KiB sentinel so values at or above
	// either unlimited marker are normalized to 0.
	unlimited := uint64(math.MaxInt64) &^ (pageSize - 1)
	if unlimited > cgroupV1Unlimited {
		unlimited = cgroupV1Unlimited
	}
	if limit >= unlimited {
		return 0
	}
	return limit
}

// normalizeCgroupLimit maps a raw cgroup limit onto "0 means no bound".
//
// The gosigar fallback above returns v1's unlimited sentinel verbatim -- its own
// tests assert a limit of 9223372036854771712 -- so filtering the sentinel only
// inside the hierarchy walk left this path still reporting ~9.2 EB as a real
// limit, and MemoryAvailableIncludingCache's second tier still derived a budget
// from it.
func normalizeCgroupLimit(limit int64) uint64 {
	if limit <= 0 {
		return 0
	}
	return NormalizeMemoryCapacity(uint64(limit))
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

// reclaimableCgroupCache reports clean filesystem cache on the reclaimable
// LRUs. Active file pages are recently used, not pinned: unlike anonymous or
// unevictable memory, the kernel can reclaim them under cgroup pressure.
//
// Bound the LRU counters by file minus shmem, and keep dirty/writeback pages
// charged. Missing or malformed counters leave the full usage charged. Read
// one snapshot and use only hierarchical total_* counters on cgroup v1; mixing
// local and hierarchical counters could credit a parent's children's cache
// without charging their dirty pages.
func reclaimableCgroupCache(statPath string) (uint64, bool) {
	data, err := os.ReadFile(statPath)
	if err != nil {
		return 0, false
	}
	stats := make(map[string]uint64)
	v1 := false
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		v1 = v1 || strings.HasPrefix(fields[0], "total_")
		if value, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
			stats[fields[0]] = value
		}
	}
	keys := [6]string{"file", "shmem", "inactive_file", "active_file", "file_dirty", "file_writeback"}
	if v1 {
		keys = [6]string{"total_cache", "total_shmem", "total_inactive_file", "total_active_file", "total_dirty", "total_writeback"}
	}
	var values [6]uint64
	for i, key := range keys {
		value, ok := stats[key]
		if !ok {
			return 0, false
		}
		values[i] = value
	}
	file, shmem, inactive, active, dirty, writeback := values[0], values[1], values[2], values[3], values[4], values[5]
	if shmem >= file {
		return 0, true
	}
	if active > math.MaxUint64-inactive {
		return 0, false
	}
	reclaimable := min(file-shmem, inactive+active)
	if dirty >= reclaimable {
		return 0, true
	}
	reclaimable -= dirty
	if writeback >= reclaimable {
		return 0, true
	}
	return reclaimable - writeback, true
}

// cgroupStatPath locates memory.stat for a pid on the single-level fallback path,
// trying cgroup v2 first and then v1's memory controller.
func cgroupStatPath(pid int) string {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pid))
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(data), "\n") {
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 {
			continue
		}
		if parts[0] == "0" && parts[1] == "" {
			return filepath.Join("/sys/fs/cgroup", parts[2], "memory.stat")
		}
		if strings.Contains(","+parts[1]+",", ",memory,") {
			return filepath.Join("/sys/fs/cgroup/memory", parts[2], "memory.stat")
		}
	}
	return ""
}

// readCgroupUint reads a single-value cgroup file. Zero is a valid usage;
// missing, empty, malformed and "max" values are unavailable.
func readCgroupUint(path string) (uint64, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	value := strings.TrimSpace(string(data))
	if value == "" || value == "max" {
		return 0, false
	}
	v, perr := strconv.ParseUint(value, 10, 64)
	if perr != nil {
		return 0, false
	}
	return v, true
}

// cgroupV1Unlimited is what cgroup v1 writes into memory.limit_in_bytes when no
// limit is set: PAGE_COUNTER_MAX, i.e. LONG_MAX rounded down to a page
// boundary. Only v2 signals "no limit" with the string "max". Kernels that
// report a bare LONG_MAX are covered too, since it is larger than this.
const cgroupV1Unlimited = uint64(0x7FFFFFFFFFFFF000)

// readCgroupLimit reads a cgroup LIMIT file. ok is false when the file is
// missing or empty, when it holds v2's "max", and when it holds v1's numeric
// unlimited sentinel -- all three mean "this level imposes no bound".
//
// The sentinel matters because it parses as a perfectly good integer: treating
// it as a real limit makes an unlimited v1 hierarchy report ~9.2 EB of headroom
// as a MEASURED figure, and every caller that sizes an allocation from that
// figure loses its memory bound entirely rather than falling back to the host
// reading.
func readCgroupLimit(path string) (uint64, bool) {
	v, ok := readCgroupUint(path)
	if !ok || v >= cgroupV1Unlimited {
		return 0, false
	}
	return v, true
}

// minHierarchicalHeadroom returns the tightest `limit - usage` across every
// governing level from `dir` up to `mountPoint`, and whether any level imposed
// a limit at all.
//
// Taking the minimum LIMIT and subtracting only the leaf's usage (which is what
// CgroupMemoryLimit + GetMemUsage(pid) amounts to) overstates headroom whenever
// an ancestor is the binding constraint: a parent capped at 8 GiB with 7 GiB
// already charged to sibling processes has 1 GiB left, but leaf-usage
// arithmetic reports nearly the whole 8 GiB. Headroom has to be computed at
// each level and then minimised.
//
// A level that publishes a limit but no readable usage makes the whole
// measurement unavailable rather than being skipped -- skipping a governing
// level is exactly the overstatement this exists to prevent.
func minHierarchicalHeadroom(dir, mountPoint, limitFile, usageFile, statFile string) (uint64, bool) {
	dir = filepath.Clean(dir)
	mountPoint = filepath.Clean(mountPoint)
	var (
		minimum uint64
		found   bool
	)
	for {
		if limit, ok := readCgroupLimit(filepath.Join(dir, limitFile)); ok && limit > 0 {
			usage, uok := readCgroupUint(filepath.Join(dir, usageFile))
			if !uok {
				return 0, false
			}
			// Page-cache recency is not a hard allocation boundary. Credit only
			// clean reclaimable file pages, at this same governing level.
			if reclaimable, rok := reclaimableCgroupCache(filepath.Join(dir, statFile)); rok {
				if reclaimable > usage {
					usage = 0
				} else {
					usage -= reclaimable
				}
			}
			var headroom uint64
			if limit > usage {
				headroom = limit - usage
			}
			if !found || headroom < minimum {
				minimum = headroom
				found = true
			}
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
	return minimum, found
}

// hierarchicalCgroupHeadroom is the headroom twin of
// hierarchicalCgroupMemoryLimit: same cgroup/mountinfo resolution, but it
// returns the tightest per-level `limit - usage` instead of the tightest limit.
// ok is false when no cgroup hierarchy could be resolved for the process.
func hierarchicalCgroupHeadroom(pid int) (uint64, bool) {
	cgroupData, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pid))
	if err != nil {
		return 0, false
	}
	mountData, err := os.ReadFile(fmt.Sprintf("/proc/%d/mountinfo", pid))
	if err != nil {
		return 0, false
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
					return minHierarchicalHeadroom(dir, mountPoint, "memory.max", "memory.current",
						"memory.stat")
				}
			}
		case "cgroup":
			if v1MemoryPath != "" && strings.Contains(","+right[2]+",", ",memory,") {
				if dir, ok := cgroupDirectory(mountPoint, mountRoot, v1MemoryPath); ok {
					return minHierarchicalHeadroom(dir, mountPoint, "memory.limit_in_bytes", "memory.usage_in_bytes",
						"memory.stat")
				}
			}
		}
	}
	return 0, false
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
		return saturatingAvailableMemory(memoryTotal.Load(), used)
	}
	mem, err := hostMemoryStats()
	if err != nil {
		logutil.Errorf("failed to get memory stats: %v", err)
	}
	return mem.Free
}

func saturatingAvailableMemory(total uint64, used int64) uint64 {
	if used < 0 || uint64(used) >= total {
		return 0
	}
	return total - uint64(used)
}

// MemoryAvailableIncludingCache returns memory that could be allocated on this
// node after reclaiming clean file cache, without swapping anonymous memory.
// This is the number to use for sizing bulk
// allocations (index build buffers, ANN staging arrays):
//
//   - When a cgroup memory limit is discoverable for the current process
//     (regardless of whether the process is PID 1), it is `limit - cgroup
//     non-reclaimable usage`, bounded also by host MemAvailable. This bounds
//     allocations by the CN's actual budget rather than
//     the host's, so mo-service behind an init/entrypoint on a large node
//     with a small cgroup does not size against the whole host and get
//     OOM-killed by the cgroup.
//   - Otherwise (bare-metal, no cgroup): gosigar ActualFree, i.e. Linux
//     /proc/meminfo:MemAvailable — MemFree plus reclaimable page cache and
//     buffers. Raw MemFree drops to a few GiB the moment the cache warms up
//     even when the kernel can reclaim hundreds of GiB on demand.
//
// The second return reports whether the measurement SUCCEEDED. A zero value
// with measured==true means the budget is genuinely exhausted; callers must
// not conflate that with measured==false (unavailable), because the two
// demand opposite responses -- fail the request vs. fall back to another bound.
func MemoryAvailableIncludingCache() (avail uint64, measured bool) {
	// Prefer the hierarchy walk: a constrained ancestor contributes its own
	// usage and cache, not just its limit. Fall back to single-level accounting
	// only when the hierarchy cannot be resolved.
	if headroom, ok := hierarchicalCgroupHeadroom(pid); ok {
		avail, measured = headroom, true
	} else if limit := CgroupMemoryLimit(); limit > 0 {
		used, err := cgroup.GetMemUsage(pid)
		if err != nil {
			logutil.Errorf("failed to get cgroup memory usage: %v", err)
			return 0, false
		}
		// Same correction as the hierarchy walk: cgroup usage counts page cache and
		// this function promises reclaimable cache is available.
		usage := uint64(used)
		if reclaimable, rok := reclaimableCgroupCache(cgroupStatPath(pid)); rok {
			usage -= min(usage, reclaimable)
		}
		if usage >= limit {
			// Measured, and genuinely exhausted. This is NOT the same as an
			// unavailable measurement: reporting it as unmeasured is what let
			// callers silently disable their memory bound on a full cgroup.
			return 0, true
		}
		avail, measured = limit-usage, true
	}
	mem, err := hostMemoryStats()
	if err != nil {
		logutil.Errorf("failed to get memory stats: %v", err)
		return avail, measured
	}
	if measured {
		return min(avail, mem.ActualFree), true
	}
	return mem.ActualFree, true
}

// ProcessResidentMemory returns the resident set size of this process. The
// second return is false when it cannot be read.
func ProcessResidentMemory() (uint64, bool) {
	var mem gosigar.ProcMem
	if err := mem.Get(pid); err != nil {
		return 0, false
	}
	return mem.Resident, true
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
	mem, err := hostMemoryStats()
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
	ret, keep := setGoMaxProcs(n)
	logutil.Infof("call runtime.GOMAXPROCS(%d): %d, keep: %d", n, ret, keep)
	return ret
}

// setGoMaxProcs applies n to the Go runtime and records the worker budget
// GoMaxProcs reports. It returns the previous runtime setting and the budget
// kept. It does not log: package init calls it, and anything printed there
// would reach every program that links this package, before that program
// can configure logging.
func setGoMaxProcs(n int) (ret, keep int) {
	ret = runtime.GOMAXPROCS(n)
	keep = n
	if n < 1 {
		// fix https://github.com/matrixorigin/MO-Cloud/issues/4486
		keep = ret
	}
	goMaxProcs.Store(int32(keep))
	return ret, keep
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

func effectiveContainerMemoryTotal(limit int64, hostTotal uint64) uint64 {
	if normalized := normalizeCgroupLimit(limit); normalized > 0 {
		return normalized
	}
	return NormalizeMemoryCapacity(hostTotal)
}

// quotaSources are where refreshQuotaConfigFrom reads the CPU and memory
// quota.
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
		hostMemory:  hostMemoryStats,
	}
}

// quotaReport receives a quota source that could not be read; the quota
// then falls back to the host value or keeps its previous value.
type quotaReport func(source string, err error)

func logQuotaReport(source string, err error) {
	logutil.Errorf("failed to get %s: %v", source, err)
}

// stderrQuotaReport reports to w during package initialization, before any
// program that links this package can configure logging: the default logger
// writes to stdout, which belongs to that program.
func stderrQuotaReport(w io.Writer) quotaReport {
	return func(source string, err error) {
		fmt.Fprintf(w, "matrixone: failed to get %s: %v\n", source, err)
	}
}

// refreshQuotaConfig get CPU/Mem config from dev. If run in container, get it from the cgroup config.
// Tips: Currently, the callings are serial in two places: 1) init, which reports to stderr;
// 2) runWatchCgroupConfig, which runs after logging is configured and logs.
func refreshQuotaConfig() {
	refreshQuotaConfigFrom(nodeQuotaSources(), logQuotaReport)
}

func refreshQuotaConfigFrom(src quotaSources, report quotaReport) {
	lastQuotaRefreshTime.Store(time.Now().UnixNano())
	hostMemoryTotal := func() (uint64, bool) {
		mem, err := src.hostMemory()
		if err != nil {
			report("host memory stats", err)
			return 0, false
		}
		return mem.Total, true
	}
	if src.inContainer {
		cpu, err := src.cpuStats(pid)
		if err != nil {
			report("cgroup cpu stats", err)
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
				report("cgroup mem limit", err)
			}
			// Transient cgroup read errors and zero/negative readings must
			// preserve an already-discovered container quota. Only fall back
			// to host memory during initial bootstrap (memoryTotal == 0).
			if memoryTotal.Load() == 0 {
				if total, ok := hostMemoryTotal(); ok {
					if normalized := NormalizeMemoryCapacity(total); normalized > 0 {
						memoryTotal.CompareAndSwap(0, normalized)
					}
				}
			}
		} else if normalized := normalizeCgroupLimit(limit); normalized > 0 {
			memoryTotal.Store(normalized)
		} else {
			// An unlimited cgroup is not a 9.2 EB machine. Keep the host
			// capacity as the total so automatic consumers still have a
			// finite sizing input; CgroupMemoryLimit independently remains
			// zero and therefore does not impose a bound.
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
	refreshQuotaConfigFrom(nodeQuotaSources(), stderrQuotaReport(os.Stderr))
	setGoMaxProcs(effectiveGoMaxProcs(
		int(cpuNum.Load()),
		runtime.GOMAXPROCS(0),
	))
}
