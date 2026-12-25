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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"unsafe"
)

// affinityWatch replaces the cpuset and io cgroup controllers where the user
// manager does not delegate them. Processes start with a CPU affinity that they
// could change themselves, so every thread is checked repeatedly. Storage I/O
// comes from the processes' own counters.
type affinityWatch struct {
	cpus      []int
	mu        sync.Mutex
	threads   map[int]bool
	escaped   map[string]bool
	narrowed  map[string]bool
	processes map[int][2]uint64
}

func newAffinityWatch(cpus []int) *affinityWatch {
	cpus = slices.Clone(cpus)
	slices.Sort(cpus)
	return &affinityWatch{cpus: cpus, threads: map[int]bool{}, escaped: map[string]bool{}, narrowed: map[string]bool{}, processes: map[int][2]uint64{}}
}

// gone reports that a process or thread exited while its files were read.
func gone(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH)
}

func (w *affinityWatch) observe(group string) error {
	raw, err := os.ReadFile(filepath.Join(group, "cgroup.procs"))
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, field := range strings.Fields(string(raw)) {
		pid, err := strconv.Atoi(field)
		if err != nil {
			return err
		}
		if err := w.observeProcess(pid); err != nil && !gone(err) {
			return err
		}
	}
	return nil
}

func (w *affinityWatch) observeProcess(pid int) error {
	root := filepath.Join("/proc", strconv.Itoa(pid))
	tasks, err := os.ReadDir(filepath.Join(root, "task"))
	if err != nil {
		return err
	}
	for _, task := range tasks {
		tid, err := strconv.Atoi(task.Name())
		if err != nil {
			return err
		}
		status, err := os.ReadFile(filepath.Join(root, "task", task.Name(), "status"))
		if gone(err) {
			continue
		}
		if err != nil {
			return err
		}
		if err := w.observeThread(tid, string(status)); err != nil {
			return err
		}
	}
	read, write, err := processIO(pid)
	if err != nil {
		return err
	}
	old := w.processes[pid]
	w.processes[pid] = [2]uint64{max(old[0], read), max(old[1], write)}
	return nil
}

func (w *affinityWatch) observeThread(tid int, status string) error {
	name, allowed := "", ""
	for _, line := range strings.Split(status, "\n") {
		if value, ok := strings.CutPrefix(line, "Name:"); ok {
			name = strings.TrimSpace(value)
		}
		if value, ok := strings.CutPrefix(line, "Cpus_allowed_list:"); ok {
			allowed = strings.TrimSpace(value)
		}
	}
	cpus, err := parseCPUSet(allowed)
	if err != nil {
		return fmt.Errorf("thread %d CPU affinity: %w", tid, err)
	}
	w.threads[tid] = true
	slices.Sort(cpus)
	if slices.Equal(cpus, w.cpus) {
		return nil
	}
	change := fmt.Sprintf("%s (thread %d): %s", name, tid, allowed)
	for _, cpu := range cpus {
		if !slices.Contains(w.cpus, cpu) {
			w.escaped[change] = true
			return nil
		}
	}
	w.narrowed[change] = true
	return nil
}

// AffinityReceipt lists what was seen since the arm started.
type AffinityReceipt struct {
	CPUs    string `json:"cpus"`
	Threads int    `json:"threads_checked"`
	// Escaped threads could run outside CPUs and invalidate the arm. Narrowed
	// threads chose a part of CPUs themselves.
	Escaped  []string `json:"escaped,omitempty"`
	Narrowed []string `json:"narrowed,omitempty"`
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for key := range m {
		out = append(out, key)
	}
	slices.Sort(out)
	return out
}

func (w *affinityWatch) receipt() (r *AffinityReceipt, read, write uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, io := range w.processes {
		read += io[0]
		write += io[1]
	}
	return &AffinityReceipt{CPUs: cpuSet(w.cpus), Threads: len(w.threads), Escaped: sortedKeys(w.escaped), Narrowed: sortedKeys(w.narrowed)}, read, write
}

type cpuMask [64]uint64

func setAffinity(tid int, mask *cpuMask) error {
	if _, _, errno := syscall.RawSyscall(syscall.SYS_SCHED_SETAFFINITY, uintptr(tid), unsafe.Sizeof(*mask), uintptr(unsafe.Pointer(mask))); errno != 0 {
		return fmt.Errorf("set CPU affinity: %w", errno)
	}
	return nil
}

func maskOf(cpus []int) *cpuMask {
	var mask cpuMask
	for _, cpu := range cpus {
		mask[cpu/64] |= 1 << (cpu % 64)
	}
	return &mask
}

// withAffinity runs start on a thread bound to cpus. A process forked by start
// inherits the binding before it executes anything. While the thread is locked,
// the Go runtime does not clone its own new threads from it.
func withAffinity(cpus []int, start func() error) (retErr error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var old cpuMask
	if _, _, errno := syscall.RawSyscall(syscall.SYS_SCHED_GETAFFINITY, 0, unsafe.Sizeof(old), uintptr(unsafe.Pointer(&old))); errno != 0 {
		return fmt.Errorf("get CPU affinity: %w", errno)
	}
	if err := setAffinity(0, maskOf(cpus)); err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, setAffinity(0, &old)) }()
	return start()
}

// bindController moves every thread of this process to the controller CPUs.
// The second pass covers threads created from an unbound one during the first.
func bindController(cpus []int) error {
	mask := maskOf(cpus)
	for range 2 {
		tasks, err := os.ReadDir("/proc/self/task")
		if err != nil {
			return err
		}
		for _, task := range tasks {
			tid, err := strconv.Atoi(task.Name())
			if err != nil {
				return err
			}
			if err := setAffinity(tid, mask); err != nil && !errors.Is(err, syscall.ESRCH) {
				return err
			}
		}
	}
	return nil
}

func processIO(pid int) (read, write uint64, err error) {
	raw, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "io"))
	if err != nil {
		return 0, 0, err
	}
	io := numericFields(strings.ReplaceAll(string(raw), ":", ""))
	read, ok := io["read_bytes"]
	write, ok2 := io["write_bytes"]
	if !ok || !ok2 {
		return 0, 0, errors.New("process I/O counters are unavailable")
	}
	return read, write, nil
}

// applicationIO adds up the storage I/O of the processes in the caller's cgroup,
// which are the worker and its server.
func applicationIO() (read, write uint64, err error) {
	raw, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return 0, 0, err
	}
	path, ok := strings.CutPrefix(strings.TrimSpace(string(raw)), "0::")
	if !ok {
		return 0, 0, errors.New("cgroup v2 is required")
	}
	procs, err := os.ReadFile(filepath.Join("/sys/fs/cgroup", path, "cgroup.procs"))
	if err != nil {
		return 0, 0, err
	}
	for _, field := range strings.Fields(string(procs)) {
		pid, err := strconv.Atoi(field)
		if err != nil {
			return 0, 0, err
		}
		r, w, err := processIO(pid)
		if err != nil {
			return 0, 0, err
		}
		read, write = read+r, write+w
	}
	return read, write, nil
}
