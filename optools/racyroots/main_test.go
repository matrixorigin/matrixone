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

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestClassify(t *testing.T) {
	dir := filepath.Join("testdata", "mod", "pkg", "tests", "a")
	lines, err := run("", true, []string{dir}, rotation{})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, line := range lines {
		fields := strings.Split(line, "\t")
		if len(fields) != 3 || fields[0] != dir {
			t.Fatalf("malformed line %q", line)
		}
		got[fields[1]] = fields[2]
	}
	want := map[string]string{
		"TestSequential":           "-",
		"TestMentionsDirective":    "-",
		"TestGoStatement":          "go statement in TestGoStatement",
		"TestClosure":              "go statement in TestClosure",
		"TestLocalWaitGroup":       "sync.WaitGroup in waitGroupHelper",
		"TestErrgroup":             "errgroup in TestErrgroup",
		"TestGoMethod":             "Go call in TestGoMethod",
		"TestStartMethod":          "Go call in start",
		"TestParallel":             "Parallel in TestParallel",
		"TestTimeAfterFunc":        "time.AfterFunc in TestTimeAfterFunc",
		"TestContextAfterFunc":     "context.AfterFunc in TestContextAfterFunc",
		"TestCrossPackage":         "sync.WaitGroup in Spawn",
		"TestCrossPackageIndirect": "sync.WaitGroup in Spawn",
		"TestDirective":            directive,
		"TestDirectiveNoSpace":     directive,
		"TestCycleA":               "go statement in cycleA",
		"TestCycleB":               "go statement in cycleA",
		"TestRaceTagged":           "race build constraint",
	}
	if !reflect.DeepEqual(got, want) {
		for name := range want {
			if got[name] != want[name] {
				t.Errorf("%s: got %q, want %q", name, got[name], want[name])
			}
		}
		for name := range got {
			if _, ok := want[name]; !ok {
				t.Errorf("unexpected root %s (%q)", name, got[name])
			}
		}
	}

	// The default output lists only the racy roots.
	racy, err := run("", false, []string{dir}, rotation{})
	if err != nil {
		t.Fatal(err)
	}
	if len(racy) != len(want)-2 {
		t.Fatalf("racy roots: got %d lines, want %d:\n%s", len(racy), len(want)-2, strings.Join(racy, "\n"))
	}
	for _, line := range racy {
		if name := strings.Split(line, "\t")[1]; want[name] == "-" {
			t.Fatalf("sequential root %s listed as racy", name)
		}
	}
}

func TestErrors(t *testing.T) {
	if _, err := run("", false, []string{t.TempDir()}, rotation{}); err == nil {
		t.Fatal("a directory without go.mod above it must fail")
	}
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "go.mod"), "module example.com/x\n")
	writeFile(t, filepath.Join(dir, "x_test.go"), "package x\nfunc TestBroken(t *testing.T) {\n")
	if _, err := run("", false, []string{dir}, rotation{}); err == nil {
		t.Fatal("a test file that does not parse must fail")
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// Rotation lists one fixed, cost-balanced bucket of the sequential roots per
// seed and never changes the reason of a root that needs -race on its own.
func TestRotation(t *testing.T) {
	dir := filepath.Join("testdata", "mod", "pkg", "tests", "a")
	profile := filepath.Join(t.TempDir(), "profile.tsv")
	// Two sequential roots: one profiled, one not.
	writeFile(t, profile, "# comment\nexample.com/m/pkg/tests/a\tTestSequential\t5000\textra\nexample.com/m/pkg/tests/a\tTestGoStatement\t9000\n")
	reasons := func(rot rotation) map[string]string {
		t.Helper()
		lines, err := run("", true, []string{dir}, rot)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]string{}
		for _, line := range lines {
			fields := strings.Split(line, "\t")
			got[fields[1]] = fields[2]
		}
		return got
	}
	base := reasons(rotation{})
	all := reasons(rotation{mod: 1, seed: "x", profile: profile})
	for name, reason := range base {
		want := reason
		if reason == "-" {
			want = "rotation bucket 0/1"
		}
		if all[name] != want {
			t.Errorf("mod 1: %s: got %q, want %q", name, all[name], want)
		}
	}
	// Every seed selects exactly one bucket; over the seeds every sequential
	// root is selected, and a seed always selects the same roots.
	seen := map[string]bool{}
	for i := 0; i < 64; i++ {
		rot := rotation{mod: 2, seed: fmt.Sprint("pr-", i), profile: profile}
		got := reasons(rot)
		if !reflect.DeepEqual(got, reasons(rot)) {
			t.Fatalf("seed %s is not deterministic", rot.seed)
		}
		for name, reason := range got {
			if base[name] != "-" && reason != base[name] {
				t.Fatalf("%s: racy reason changed to %q", name, reason)
			}
			if base[name] == "-" && reason != "-" {
				seen[name] = true
			}
		}
	}
	if !seen["TestSequential"] || !seen["TestMentionsDirective"] {
		t.Fatalf("rotation never selected some sequential roots: %v", seen)
	}
	if _, err := run("", true, []string{dir}, rotation{mod: 2, seed: "s", profile: filepath.Join(t.TempDir(), "missing")}); err == nil {
		t.Fatal("an unreadable profile must fail")
	}
	writeFile(t, profile, "example.com/m/pkg/tests/a\tTestSequential\tlots\n")
	if _, err := run("", true, []string{dir}, rotation{mod: 2, seed: "s", profile: profile}); err == nil {
		t.Fatal("a malformed profile must fail")
	}
}

// The buckets balance profiled cost: no bucket holds the expensive roots.
func TestRotationBalance(t *testing.T) {
	var roots []rootClass
	costs := map[string]int64{}
	var profile strings.Builder
	for i := 0; i < 400; i++ {
		name := fmt.Sprintf("TestR%03d", i)
		cost := int64(1000 + (i*7919)%20000)
		if i < 8 {
			cost = 100000 // a few very expensive roots
		}
		costs[name] = cost
		roots = append(roots, rootClass{dir: "d", rel: "pkg/x", name: name, reason: "-"})
		fmt.Fprintf(&profile, "m/pkg/x\t%s\t%d\n", name, cost)
	}
	path := filepath.Join(t.TempDir(), "profile.tsv")
	writeFile(t, path, profile.String())
	const mod = 16
	var total int64
	for _, cost := range costs {
		total += cost
	}
	for b := 0; b < 200; b++ {
		trial := append([]rootClass(nil), roots...)
		if err := (rotation{mod: mod, seed: fmt.Sprint(b), profile: path}).apply("m", trial); err != nil {
			t.Fatal(err)
		}
		var picked int64
		for _, root := range trial {
			if root.reason != "-" {
				picked += costs[root.name]
			}
		}
		if ideal := total / mod; picked < ideal*9/10 || picked > ideal*11/10 {
			t.Fatalf("seed %d picked %d ms, ideal %d ms", b, picked, ideal)
		}
	}
}
