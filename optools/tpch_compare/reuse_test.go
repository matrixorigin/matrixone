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
	"io"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestOnlyWindowReads(t *testing.T) {
	read := fmt.Errorf("arm: %w", errWindowRead)
	other := errors.New("threads left the application CPUs")
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{nil, false}, {read, true}, {errors.Join(read, nil), true}, {other, false},
		{errors.Join(read, other), false}, {fmt.Errorf("x: %w", errors.Join(other, read)), false},
	} {
		if got := onlyWindowReads(tc.err); got != tc.want {
			t.Fatalf("%v: got %t", tc.err, got)
		}
	}
}

func TestReusedDataLocation(t *testing.T) {
	c := Campaign{Root: "/new", ReuseData: map[string]string{"mo": "/old"}, PortBase: 34000, CPUs: []int{1, 2}}
	source := Campaign{Root: "/old", PortBase: 34000, CPUs: []int{1, 2, 3, 4}}
	reused, original := loadDeployment(c, "100", "mo", 1), loadDeployment(source, "100", "mo", 1)
	if reused.Root != original.Root || reused.Launch != original.Launch || reused.Engine.Database != original.Engine.Database || reused.Engine.Threads != 2 {
		t.Fatalf("reused deployment %+v, original %+v", reused, original)
	}
	if got := loadDeployment(c, "100", "duckdb", 1).Root; got != "/new/engines/sf100/duckdb/load-1" {
		t.Fatal(got)
	}
}

func TestReusedCampaignChecks(t *testing.T) {
	root := t.TempDir()
	config := filepath.Join(root, "campaign.json")
	source := Campaign{Version: formatVersion, Root: root, Mode: "warm", PortBase: 34000}
	if err := publishJSON(config, source); err != nil {
		t.Fatal(err)
	}
	id, err := identify(config)
	if err != nil {
		t.Fatal(err)
	}
	p := Preflight{Version: formatVersion, Config: id, MO: FileID{SHA256: "mo"}, DatasetIDs: map[string]FileID{"100": {SHA256: "data"}}}
	if err := publishJSON(filepath.Join(root, "preflight.json"), p); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		change func(*Campaign, *Preflight)
		ok     bool
	}{
		"same":            {func(*Campaign, *Preflight) {}, true},
		"other binary":    {func(_ *Campaign, p *Preflight) { p.MO.SHA256 = "x" }, false},
		"other ports":     {func(c *Campaign, _ *Preflight) { c.PortBase++ }, false},
		"other input":     {func(_ *Campaign, p *Preflight) { p.DatasetIDs = map[string]FileID{"100": {SHA256: "x"}} }, false},
		"missing dataset": {func(_ *Campaign, p *Preflight) { p.DatasetIDs = map[string]FileID{"10": {SHA256: "data"}} }, false},
	} {
		c, mine := Campaign{Root: "/new", PortBase: 34000, ReuseData: map[string]string{"mo": root}}, p
		tc.change(&c, &mine)
		if _, _, err := reusedCampaign(c, mine, "mo"); (err == nil) != tc.ok {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestScoredRequestSurvivesJSON(t *testing.T) {
	c := Campaign{Mode: "warm", DiscardResults: true, DeliveredQueries: []int{11}, SettleBackground: true, RefreshMOStatistics: true, WarmupPasses: 2}
	trial := Trial{Experiment: "warm", Scale: "100", Clients: 1, Queries: allQueries(), Repetitions: 5}
	want := scoredRequest(c, Frozen{DeadlinesNS: map[string]map[int]int64{"100": {}}}, trial)
	path := filepath.Join(t.TempDir(), "request.json")
	if err := publishJSON(path, want); err != nil {
		t.Fatal(err)
	}
	if got, err := readJSON[WorkerRequest](path); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%v\n got %+v\nwant %+v", err, got, want)
	}
}

func TestConsecutiveRuns(t *testing.T) {
	ctx, cancel := context.WithTimeoutCause(t.Context(), 20*time.Second, errors.New("consecutive runs fixture deadline"))
	defer cancel()
	e := Engine{Name: "duckdb", Database: filepath.Join(t.TempDir(), "runs.db"), Threads: 1, MemoryBytes: 256 << 20}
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
	q := Query{Columns: []Column{{Kind: "int"}}, Statements: []string{"SELECT 1"}}
	d := Dataset{Queries: []Query{q, q}}
	r := WorkerRequest{Engine: e, Queries: []int{1, 2}, Repetitions: 5, Clients: 1, DiscardResults: true, ConsecutiveRuns: true, RequireNoReads: true, QueryDeadlineNS: int64(5 * time.Second)}
	// usage is called before and after every run; reading runs are given by number.
	usage := func(reading ...int) func() (uint64, uint64, error) {
		calls, total := 0, uint64(0)
		return func() (uint64, uint64, error) {
			if calls%2 == 1 && slices.Contains(reading, calls/2) {
				total += 4096
			}
			calls++
			return total, 0, nil
		}
	}
	var out WorkerReceipt
	if err := runConsecutive(ctx, conn, r, d, nil, usage(0, 3), &out); err != nil {
		t.Fatal(err)
	}
	if len(out.First) != 2 || out.First[0].ReadBytes != 4096 || len(out.Queries) != 10 || len(out.Replaced) != 1 || out.Replaced[0].Query != 1 || out.WaveNS <= 0 {
		t.Fatalf("%+v", out)
	}
	for i, q := range out.Queries {
		if q.Query != i/5+1 || q.Repetition != i%5 || q.ReadBytes != 0 {
			t.Fatalf("run %d: %+v", i, q)
		}
	}
	if err := runConsecutive(ctx, conn, r, d, nil, usage(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12), &WorkerReceipt{}); err == nil {
		t.Fatal("accepted a query whose warm runs keep reading storage")
	}
	report := t.TempDir()
	mo := out
	mo.Engine, out.Engine = "mo", "duckdb"
	set := func(r *WorkerReceipt, ms int64) {
		for _, list := range []*[]QueryReceipt{&r.First, &r.Queries} {
			*list = slices.Clone(*list)
			for i := range *list {
				(*list)[i].Capture.ElapsedNS = ms * 1e6
				if len(*list) == 10 { // Warm runs differ, so a median would not pass.
					(*list)[i].Capture.ElapsedNS = (ms + []int64{-10, -10, -10, 0, 30}[i%5]) * 1e6
				}
			}
		}
	}
	set(&mo, 80)
	set(&out, 100)
	cell := &reportCell{Trial: Trial{Queries: []int{1, 2}, Repetitions: 5, Scale: "1"}, Workers: []WorkerReceipt{mo, out}}
	if err := writeWarm(io.Discard, report, cell); err != nil {
		t.Fatal(err)
	}
	table := readText(t, filepath.Join(report, "warm.md"))
	for _, want := range []string{"| Q1 | 80.0 | 100.0 | -20.0% | 80.0 | 100.0 |", "| **Total** | 160.0 | 200.0 | -20.0% |", "ran 6 times in a row"} {
		if !strings.Contains(table, want) {
			t.Fatalf("missing %q in %s", want, table)
		}
	}
}
