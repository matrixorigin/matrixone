//go:build linux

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

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	thpModeFile = "/sys/kernel/mm/transparent_hugepage/enabled"
	// Memory left to the rest of the host while the controller holds pages, and
	// the lower bound at which it stops taking more.
	hostReserveBytes = 12 << 30
	hostFloorBytes   = 8 << 30
)

// hugePageBytes is the size of a transparent huge page: 2 MiB on x86-64 and on
// ARM64 with 4 KiB pages, more on ARM64 with larger pages.
var hugePageBytes = func() uint64 {
	raw, err := os.ReadFile("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size")
	if err != nil {
		return 2 << 20
	}
	n, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil || n == 0 {
		return 2 << 20
	}
	return n
}()

// hugePagesOffered reports whether a process can get transparent huge pages.
func hugePagesOffered() bool {
	raw, err := os.ReadFile(thpModeFile)
	return err == nil && !strings.Contains(string(raw), "[never]")
}

// HostMemory describes the whole host, not the application cgroup. Counters are
// cumulative since boot; only differences between two snapshots are meaningful.
type HostMemory struct {
	FreeBytes      uint64            `json:"free_bytes"`
	AvailableBytes uint64            `json:"available_bytes"`
	HugeFreeBytes  uint64            `json:"huge_free_bytes"`
	Counters       map[string]uint64 `json:"vmstat"`
	CPU            HostCPU           `json:"cpu"`
}

// HostCPU is the CPU time of all processors since boot.
type HostCPU struct {
	BusyUsec  uint64 `json:"busy_usec"`
	TotalUsec uint64 `json:"total_usec"`
}

// parseHostCPU reads the summary line of /proc/stat, whose unit is 1/100 s.
// Guest time is already part of user time.
func parseHostCPU(stat string) (c HostCPU, err error) {
	line, _, _ := strings.Cut(stat, "\n")
	fields := strings.Fields(line)
	if len(fields) < 9 || fields[0] != "cpu" {
		return c, errors.New("unrecognized /proc/stat")
	}
	for i, raw := range fields[1:9] {
		ticks, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return c, err
		}
		c.TotalUsec += ticks * 10_000
		if i != 3 && i != 4 { // idle and iowait
			c.BusyUsec += ticks * 10_000
		}
	}
	return c, nil
}

func hostCPU() (HostCPU, error) {
	raw, err := os.ReadFile("/proc/stat")
	if err != nil {
		return HostCPU{}, err
	}
	return parseHostCPU(string(raw))
}

// busyPercent may see counters step back slightly; it then reports no load.
func (c HostCPU) busyPercent(since HostCPU) float64 {
	if c.TotalUsec <= since.TotalUsec || c.BusyUsec <= since.BusyUsec {
		return 0
	}
	return 100 * float64(c.BusyUsec-since.BusyUsec) / float64(c.TotalUsec-since.TotalUsec)
}

// waitIdleHost returns after three consecutive intervals at or below the limit.
func waitIdleHost(ctx context.Context, percent float64, interval, limit time.Duration, sample func() (HostCPU, error)) error {
	ctx, cancel := context.WithTimeoutCause(ctx, limit, fmt.Errorf("host did not stay below %g%% CPU", percent))
	defer cancel()
	previous, err := sample()
	if err != nil {
		return err
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for quiet := 0; quiet < 3; {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-tick.C:
		}
		current, err := sample()
		if err != nil {
			return err
		}
		if current.busyPercent(previous) <= percent {
			quiet++
		} else {
			quiet = 0
		}
		previous = current
	}
	return nil
}

// hugeFreeBytes adds up the free blocks that hold at least one huge page.
func hugeFreeBytes(buddyinfo string, pageBytes, hugeBytes uint64) (uint64, error) {
	var total uint64
	zones := 0
	for _, line := range strings.Split(strings.TrimSpace(buddyinfo), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 5 || fields[0] != "Node" || fields[2] != "zone" {
			return 0, fmt.Errorf("unrecognized buddyinfo line %q", line)
		}
		zones++
		for order, raw := range fields[4:] {
			count, err := strconv.ParseUint(raw, 10, 64)
			if err != nil {
				return 0, err
			}
			if block := pageBytes << order; block >= hugeBytes {
				total += count * block
			}
		}
	}
	if zones == 0 {
		return 0, errors.New("buddyinfo has no zones")
	}
	return total, nil
}

func meminfoBytes(meminfo, key string) (uint64, error) {
	for _, line := range strings.Split(meminfo, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 3 && fields[0] == key+":" && fields[2] == "kB" {
			n, err := strconv.ParseUint(fields[1], 10, 64)
			return n << 10, err
		}
	}
	return 0, fmt.Errorf("meminfo lacks %s", key)
}

func hostMeminfo(key string) (uint64, error) {
	raw, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0, err
	}
	return meminfoBytes(string(raw), key)
}

func hostMemory() (m HostMemory, err error) {
	if m.CPU, err = hostCPU(); err != nil {
		return m, err
	}
	if m.FreeBytes, err = hostMeminfo("MemFree"); err != nil {
		return m, err
	}
	if m.AvailableBytes, err = hostMeminfo("MemAvailable"); err != nil {
		return m, err
	}
	buddy, err := os.ReadFile("/proc/buddyinfo")
	if err != nil {
		return m, err
	}
	if m.HugeFreeBytes, err = hugeFreeBytes(string(buddy), uint64(os.Getpagesize()), hugePageBytes); err != nil {
		return m, err
	}
	raw, err := os.ReadFile("/proc/vmstat")
	if err != nil {
		return m, err
	}
	all := numericFields(string(raw))
	m.Counters = map[string]uint64{}
	for _, key := range []string{"thp_fault_alloc", "thp_fault_fallback", "compact_stall", "pswpin", "pswpout"} {
		// Kernels without transparent huge pages omit these counters.
		if value, ok := all[key]; ok {
			m.Counters[key] = value
		}
	}
	return m, nil
}

// takeHugePages faults in up to size bytes as huge pages and gives them back.
// The kernel reclaims page cache and compacts free memory to serve the faults.
func takeHugePages(ctx context.Context, size uint64) (retErr error) {
	size = size / hugePageBytes * hugePageBytes
	if size == 0 {
		return nil
	}
	b, err := syscall.Mmap(-1, 0, int(size), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_PRIVATE|syscall.MAP_ANON|syscall.MAP_NORESERVE)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, syscall.Munmap(b)) }()
	const madvHugepage = 14
	if err := syscall.Madvise(b, madvHugepage); err != nil {
		return fmt.Errorf("transparent huge pages unavailable: %w", err)
	}
	for i := uint64(0); i < size; i += hugePageBytes {
		if i%(1<<30) == 0 {
			if err := ctx.Err(); err != nil {
				return context.Cause(ctx)
			}
			available, err := hostMeminfo("MemAvailable")
			if err != nil {
				return err
			}
			if available < hostFloorBytes {
				return nil
			}
		}
		b[i] = 1
	}
	return nil
}

// prepareHostMemory makes at least want bytes available in free blocks of a huge page
// or more, or fails. Memory held by the kernel cannot be moved, so repeating it
// more often does not help.
func prepareHostMemory(ctx context.Context, want uint64) (m HostMemory, err error) {
	for attempt := 0; ; attempt++ {
		if m, err = hostMemory(); err != nil || m.HugeFreeBytes >= want {
			return m, err
		}
		if attempt == 2 {
			return m, fmt.Errorf("only %d bytes are free in blocks of a huge page or more; the campaign requires %d", m.HugeFreeBytes, want)
		}
		if m.AvailableBytes <= hostReserveBytes {
			return m, fmt.Errorf("only %d bytes of host memory are available", m.AvailableBytes)
		}
		if err := takeHugePages(ctx, m.AvailableBytes-hostReserveBytes); err != nil {
			return m, err
		}
	}
}
