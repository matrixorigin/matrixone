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
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestControllerFallback(t *testing.T) {
	for _, tc := range []struct {
		available string
		affinity  bool
		ok        bool
	}{
		{"cpuset cpu io memory pids\n", false, true},
		{"cpu memory pids\n", true, true},
		{"cpuset cpu memory pids\n", true, true},
		{"cpuset cpu io pids\n", false, false},
		{"", false, false},
	} {
		got, err := needsAffinity(tc.available)
		if got != tc.affinity || (err == nil) != tc.ok {
			t.Fatal(tc, got, err)
		}
	}
}

func ownCPUs(t *testing.T) []int {
	t.Helper()
	status, err := os.ReadFile("/proc/thread-self/status")
	if err != nil {
		t.Skip(err)
	}
	for _, line := range strings.Split(string(status), "\n") {
		if value, ok := strings.CutPrefix(line, "Cpus_allowed_list:"); ok {
			cpus, err := parseCPUSet(strings.TrimSpace(value))
			if err != nil {
				t.Fatal(err)
			}
			return cpus
		}
	}
	t.Fatal("no CPU affinity in status")
	return nil
}

// A child must have the binding from its first instruction, the parent must keep
// its own, and a later change by the child must be noticed.
func TestAffinityWatchFindsChanges(t *testing.T) {
	all := ownCPUs(t)
	if len(all) < 2 {
		t.Skip("two CPUs are needed")
	}
	child := exec.Command("sleep", "30")
	if err := withAffinity(all[:1], child.Start); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = child.Process.Kill(); _ = child.Wait() })
	if after := ownCPUs(t); len(after) != len(all) {
		t.Fatal("the controller lost its own CPUs", after)
	}
	group := t.TempDir()
	if err := os.WriteFile(filepath.Join(group, "cgroup.procs"), []byte(strconv.Itoa(child.Process.Pid)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	check := func(w *affinityWatch) *AffinityReceipt {
		t.Helper()
		if err := w.observe(group); err != nil {
			t.Fatal(err)
		}
		r, _, _ := w.receipt()
		if r.Threads != 1 {
			t.Fatal(r)
		}
		return r
	}
	bound := newAffinityWatch(all[:1])
	if r := check(bound); len(r.Escaped)+len(r.Narrowed) != 0 {
		t.Fatal(r)
	}
	if r := check(newAffinityWatch(all[:2])); len(r.Escaped) != 0 || len(r.Narrowed) != 1 {
		t.Fatal(r)
	}
	if err := setAffinity(child.Process.Pid, maskOf(all[:2])); err != nil {
		t.Fatal(err)
	}
	if r := check(bound); len(r.Escaped) != 1 || !strings.Contains(r.Escaped[0], "sleep") {
		t.Fatal(r)
	}
	// Evidence outlives the change and the process.
	if err := setAffinity(child.Process.Pid, maskOf(all[:1])); err != nil {
		t.Fatal(err)
	}
	if r := check(bound); len(r.Escaped) != 1 {
		t.Fatal(r)
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = child.Wait()
	if r := check(bound); len(r.Escaped) != 1 {
		t.Fatal(r)
	}
}

func TestAffinityWatchCountsStorageWrites(t *testing.T) {
	w := newAffinityWatch(ownCPUs(t))
	group := t.TempDir()
	if err := os.WriteFile(filepath.Join(group, "cgroup.procs"), []byte(strconv.Itoa(os.Getpid())), 0600); err != nil {
		t.Fatal(err)
	}
	observe := func() uint64 {
		t.Helper()
		if err := w.observe(group); err != nil {
			t.Skipf("process I/O counters unavailable: %v", err)
		}
		_, _, write := w.receipt()
		return write
	}
	before := observe()
	path := filepath.Join(t.TempDir(), "data")
	if err := checkPersistentFS(filepath.Dir(path)); err != nil {
		t.Skip(err)
	}
	if err := os.WriteFile(path, make([]byte, 8<<20), 0600); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for observe() < before+8<<20 {
		if time.Now().After(deadline) {
			t.Fatal("written bytes were not counted")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
