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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestHugeFreeBytes(t *testing.T) {
	// 4 KiB pages: orders 9 and 10 are blocks of 2 and 4 MiB.
	const small = "Node 0, zone      DMA      9      9      9      9      9      9      9      9      9      1      2\n" +
		"Node 0, zone   Normal 485397 188384 107121  89334  63187  42167  25424  14153   7744      3      4\n"
	got, err := hugeFreeBytes(small, 4<<10, 2<<20)
	if err != nil || got != (4*2+6*4)<<20 {
		t.Fatal(got, err)
	}
	// 64 KiB pages: 2 MiB is order 5.
	got, err = hugeFreeBytes("Node 0, zone Normal 7 7 7 7 7 2 1", 64<<10, 2<<20)
	if err != nil || got != (2*2+4)<<20 {
		t.Fatal(got, err)
	}
	for _, raw := range []string{"", "Node 0, zone Normal", "Node 0, zone Normal 1 x", "unexpected text in this file"} {
		if _, err := hugeFreeBytes(raw, 4<<10, 2<<20); err == nil {
			t.Fatalf("accepted %q", raw)
		}
	}
}

func TestHostMemoryPreparation(t *testing.T) {
	m, err := hostMemory()
	if err != nil {
		t.Skipf("host memory counters unavailable: %v", err)
	}
	if m.AvailableBytes == 0 || m.FreeBytes == 0 {
		t.Fatal(m)
	}
	// Already satisfied and impossible targets must not take host memory.
	if _, err := prepareHostMemory(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancelCause(t.Context())
	reason := errors.New("campaign stopped")
	cancel(reason)
	if err := takeHugePages(canceled, 64<<20); !errors.Is(err, reason) {
		t.Fatal("preparation ignored cancellation", err)
	}
	if err := takeHugePages(t.Context(), hugePageBytes-1); err != nil {
		t.Fatal(err)
	}
}

func TestCampaignMemorySettings(t *testing.T) {
	valid := campaignFixture(t.TempDir())
	valid.MemoryBytes, valid.MOCacheBytes, valid.HugeFreeBytes = 100<<30, 64<<30, 70<<30
	for _, tc := range []struct {
		name   string
		mutate func(*Campaign)
		ok     bool
	}{
		{"100 GiB budget", func(*Campaign) {}, true},
		{"32 GiB budget with template cache", func(c *Campaign) { c.MemoryBytes, c.MOCacheBytes, c.HugeFreeBytes = 32<<30, 0, 0 }, true},
		{"ten CPUs", func(c *Campaign) {
			c.CPUs, c.ControllerCPUs = []int{5, 6, 7, 8, 9, 15, 16, 17, 18, 19}, []int{0, 1}
		}, true},
		{"five CPUs", func(c *Campaign) { c.CPUs = c.CPUs[:5] }, true},
		{"one CPU", func(c *Campaign) { c.CPUs = c.CPUs[:1] }, true},
		{"no CPUs", func(c *Campaign) { c.CPUs = nil }, false},
		{"below the minimum", func(c *Campaign) { c.MemoryBytes, c.MOCacheBytes, c.HugeFreeBytes = 3<<30, 0, 0 }, false},
		{"large host", func(c *Campaign) { c.MemoryBytes = 500 << 30 }, true},
		{"budget not whole GiB", func(c *Campaign) { c.MemoryBytes = 64<<30 + 1 }, false},
		{"cache starves execution", func(c *Campaign) { c.MOCacheBytes = 76 << 30 }, false},
		{"negative cache", func(c *Campaign) { c.MOCacheBytes = -1 << 20 }, false},
		{"prepared memory exceeds budget", func(c *Campaign) { c.HugeFreeBytes = 101 << 30 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := valid
			tc.mutate(&c)
			if err := c.validate(); (err == nil) != tc.ok {
				t.Fatal(err)
			}
		})
	}
	if got := valid.moCacheBytes(Trial{MemoryBytes: 100 << 30}); got != 64<<30 {
		t.Fatal(got)
	}
	if got := valid.moCacheBytes(Trial{MemoryBytes: 25 << 30}); got != 16<<30 {
		t.Fatal(got)
	}
	if got := (Campaign{MemoryBytes: 32 << 30}).moCacheBytes(Trial{MemoryBytes: 8 << 30}); got != 0 {
		t.Fatal(got)
	}
	valid.Mode = "full"
	budgets := map[int64]int{}
	for _, trial := range schedule(valid) {
		if trial.Experiment == "memory" {
			budgets[trial.MemoryBytes>>30]++
		}
	}
	if len(budgets) != 3 || budgets[8] != 5 || budgets[16] != 5 || budgets[32] != 5 {
		t.Fatal(budgets)
	}
	for experiment, want := range map[string]bool{"warm": true, "process-cold-os": true, "process-warm-os": false} {
		if valid.preparesHost(Trial{Experiment: experiment}, "queries") != want {
			t.Fatal(experiment)
		}
	}
	if valid.preparesHost(Trial{Experiment: "load"}, "load") {
		t.Fatal("loading does not need prepared memory")
	}
}

func TestMemoryCacheLaunch(t *testing.T) {
	const template = "[[fileservice]]\nname = \"LOCAL\"\nbackend = \"DISK-V2\"\n\n[[fileservice]]\nname = \"SHARED\"\ndata-dir = \"x\"\n\n[log]\nlevel = \"info\"\n"
	got, err := withMemoryCache(template, 64<<30)
	want := strings.Replace(template, "[log]", "[fileservice.cache]\nmemory-capacity = \"65536MB\"\n\n[log]", 1)
	if err != nil || got != want {
		t.Fatalf("%v\n%s", err, got)
	}
	if _, err := withMemoryCache(got, 1<<30); err == nil {
		t.Fatal("an existing cache setting was duplicated")
	}
	if _, err := withMemoryCache("[log]\n", 1<<30); err == nil {
		t.Fatal("a template without SHARED was accepted")
	}

	c := campaignFixture(t.TempDir())
	c.MOSource = filepath.Join("..", "..")
	d, err := prepareDeployment(c, "1", "mo", 1)
	if err != nil {
		t.Fatal(err)
	}
	arm := t.TempDir()
	path, err := d.cachedLaunch(arm, 20<<30)
	if err != nil {
		t.Fatal(err)
	}
	launch, cn := readText(t, path), readText(t, filepath.Join(arm, "cn.toml"))
	if !strings.Contains(launch, filepath.Join(arm, "cn.toml")) || strings.Contains(launch, filepath.Join(d.Root, "cn.toml")) || !strings.Contains(launch, filepath.Join(d.Root, "tn.toml")) {
		t.Fatal(launch)
	}
	if strings.Count(cn, "memory-capacity = \"20480MB\"") != 1 || strings.Contains(readText(t, filepath.Join(d.Root, "cn.toml")), "memory-capacity") {
		t.Fatal(cn)
	}
}

func readText(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestDiscardedResultStillExecutesCompletely(t *testing.T) {
	ctx, cancel := context.WithTimeoutCause(t.Context(), 15*time.Second, errors.New("discard fixture deadline"))
	defer cancel()
	e := Engine{Name: "duckdb", Database: filepath.Join(t.TempDir(), "discard.db"), Threads: 2, MemoryBytes: 256 << 20}
	db, err := openEngine(ctx, e)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	conn, err := configureConn(ctx, db, e)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.ExecContext(ctx, "CREATE SEQUENCE executed"); err != nil {
		t.Fatal(err)
	}
	d := Dataset{Queries: []Query{{Number: 1, Columns: []Column{{Kind: "int"}}, Statements: []string{"SELECT nextval('executed') FROM range(50000)"}}}}
	r := WorkerRequest{Engine: e, Queries: []int{1}, Repetitions: 1, Clients: 1, DiscardResults: true, OutputRoot: t.TempDir(), QueryDeadlineNS: int64(5 * time.Second)}
	queries, wave, err := runQueryStreams(ctx, db, conn, r, d, nil, nil)
	if err != nil || len(queries) != 1 || wave <= 0 {
		t.Fatal(queries, wave, err)
	}
	got := queries[0].Capture
	if got.Rows != -1 || got.File != (FileID{}) || got.ElapsedNS <= 0 {
		t.Fatalf("%+v", got)
	}
	var executed int64
	if err := conn.QueryRowContext(ctx, "SELECT currval('executed')").Scan(&executed); err != nil || executed != 50000 {
		t.Fatal("result was abandoned before the query finished", executed, err)
	}
	if entries, err := os.ReadDir(r.OutputRoot); err != nil || len(entries) != 0 {
		t.Fatal(entries, err)
	}
	if err := compareCaptures(r.OutputRoot, r.OutputRoot, got, got, d.Queries[0]); err == nil {
		t.Fatal("a discarded result passed a comparison")
	}
	failing := Query{Number: 2, Columns: []Column{{Kind: "int"}}, Statements: []string{"SELECT CAST(CASE WHEN range = 49999 THEN 'x' ELSE '1' END AS INTEGER) FROM range(50000)"}}
	if _, err := executeUnitClock(ctx, conn, failing, "", 0, "duckdb", nil, nil); err == nil {
		t.Fatal("a late execution error was lost")
	}
	r.Version, r.Operation, r.Reference = formatVersion, "queries", true
	if _, err := runWorker(ctx, r, nil); err == nil || !strings.Contains(err.Error(), "discarded results") {
		t.Fatal(err)
	}
}

func TestWarmOptionsReachWorkers(t *testing.T) {
	c := campaignFixture(t.TempDir())
	c.MOHugePages, c.MOAutoSpill, c.RefreshMOStatistics = true, true, true
	c.CPUs = []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}
	mo, duck := loadDeployment(c, "1", "mo", 1).Engine, loadDeployment(c, "1", "duckdb", 1).Engine
	if !mo.HugePages || duck.HugePages || !mo.AutoSpill || duck.AutoSpill || mo.Threads != 10 || duck.Threads != 10 {
		t.Fatal(mo, duck)
	}
	for experiment, want := range map[string]bool{"warm": true, "process-warm-os": false, "process-cold-os": false} {
		trial := Trial{Experiment: experiment, Scale: "1", Clients: 1, Queries: allQueries()}
		if got := scoredRequest(c, Frozen{}, trial).RefreshStatistics; got != want {
			t.Fatal(experiment, got)
		}
	}
	for _, trial := range schedule(c) {
		if trial.Experiment != "cpu" && trial.Cores != 10 {
			t.Fatal(trial)
		}
	}
}

func TestWarmSelection(t *testing.T) {
	c := campaignFixture(t.TempDir())
	c.Mode, c.Datasets = "warm", map[string]string{"100": "/data/sf100"}
	c.WarmPairs, c.WarmRepetitions = 1, 5
	if err := c.validate(); err != nil {
		t.Fatal(err)
	}
	trials := schedule(c)
	if len(trials) != 1 || trials[0].Scale != "100" || !slices.Equal(trials[0].Arms, []string{"mo", "duckdb"}) {
		t.Fatal(trials)
	}
	if got := scoredRequest(c, Frozen{}, trials[0]).Repetitions; got != 5 {
		t.Fatal(got)
	}
	for _, datasets := range []map[string]string{{}, {"30": "/data/sf30"}, {"100": "/data/sf100", "30": "/data/sf30"}} {
		c.Datasets = datasets
		if err := c.validate(); err == nil {
			t.Fatal("accepted", datasets)
		}
	}
	mo := WorkerReceipt{Queries: []QueryReceipt{{Query: 1, Capture: Capture{ElapsedNS: 1e9}}, {Query: 2, Capture: Capture{ElapsedNS: 2e9}}, {Query: 1, Repetition: 1, Capture: Capture{ElapsedNS: 5e9}}}}
	duck := WorkerReceipt{Queries: []QueryReceipt{{Query: 1, Capture: Capture{ElapsedNS: 4e9}}, {Query: 2, Capture: Capture{ElapsedNS: 4e9}}, {Query: 1, Repetition: 1, Capture: Capture{ElapsedNS: 6e9}}}}
	if got := passTimes(mo, duck, 2); !slices.Equal(got, []pairedTimes{{3, 8}, {5, 6}}) {
		t.Fatal(got)
	}
}

func TestIdleHost(t *testing.T) {
	got, err := parseHostCPU("cpu  10 1 4 80 5 0 0 0 3 0\ncpu0 1 1 1 1 1 1 1 1 1 1\n")
	if err != nil || got != (HostCPU{BusyUsec: 150_000, TotalUsec: 1_000_000}) {
		t.Fatal(got, err)
	}
	if _, err := parseHostCPU("intr 5"); err == nil {
		t.Fatal("accepted an unknown format")
	}
	// Load after two quiet intervals starts the count again.
	loads := []uint64{0, 1, 2, 50, 1, 1, 1}
	calls := 0
	var now HostCPU
	sample := func() (HostCPU, error) {
		now.BusyUsec += loads[min(calls, len(loads)-1)]
		now.TotalUsec += 100
		calls++
		return now, nil
	}
	if err := waitIdleHost(t.Context(), 5, time.Millisecond, 10*time.Second, sample); err != nil || calls != len(loads) {
		t.Fatal(calls, err)
	}
	busy := func() (HostCPU, error) { now.BusyUsec += 50; now.TotalUsec += 100; return now, nil }
	if err := waitIdleHost(t.Context(), 5, time.Millisecond, 20*time.Millisecond, busy); err == nil || !strings.Contains(err.Error(), "did not stay below") {
		t.Fatal(err)
	}
}

func TestQuietRun(t *testing.T) {
	q := quietRun{previous: Usage{CPUUsec: 100, ReadBytes: 5}}
	for i, step := range []struct {
		cpu, read uint64
		want      int
	}{
		{100_100, 5, 1},   // 0.1 cores
		{200_100, 5, 2},   // quiet again
		{1_200_100, 5, 0}, // a full core restarts the count
		{1_200_200, 5, 1}, // quiet
		{1_200_300, 6, 0}, // a storage read restarts it too
		{1_200_400, 6, 1}, // and quiet again
	} {
		if got := q.add(Usage{CPUUsec: step.cpu, ReadBytes: step.read}, time.Second); got != step.want {
			t.Fatal(i, got)
		}
	}
}

func TestHostWindowColumns(t *testing.T) {
	before := &HostMemory{HugeFreeBytes: 70 << 30, Counters: map[string]uint64{"thp_fault_fallback": 5, "pswpin": 9}}
	after := &HostMemory{Counters: map[string]uint64{"thp_fault_fallback": 8, "pswpin": 9}}
	got := strings.Join(hostWindow(ArmRecord{HostBefore: before, HostAfter: after}), ",")
	if got != "75161927680,N/A,3,N/A,0,N/A,N/A" {
		t.Fatal(got)
	}
	// Archived receipts have no host snapshots.
	if got := strings.Join(hostWindow(ArmRecord{}), ","); got != "N/A,N/A,N/A,N/A,N/A,N/A,N/A" {
		t.Fatal(got)
	}
	arms := []ArmRecord{{Engine: "mo", Before: Usage{ReadBytes: 4}, After: Usage{ReadBytes: 4}}, {Engine: "mo", Before: Usage{ReadBytes: 4}, After: Usage{ReadBytes: 10}}, {Engine: "duckdb", After: Usage{ReadBytes: 99}}}
	if maxWindowRead(arms, "mo") != 6 {
		t.Fatal(maxWindowRead(arms, "mo"))
	}
}
