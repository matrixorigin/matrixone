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

// Rotation adds a seed-dependent share of the sequential roots and never
// changes the reason of a root that needs -race on its own.
func TestRotation(t *testing.T) {
	dir := filepath.Join("testdata", "mod", "pkg", "tests", "a")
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
	if all := reasons(rotation{mod: 1, seed: "x"}); len(all) != len(base) {
		t.Fatalf("got %d roots, want %d", len(all), len(base))
	} else {
		for name, reason := range base {
			want := reason
			if reason == "-" {
				want = "rotation 1/1"
			}
			if all[name] != want {
				t.Errorf("mod 1: %s: got %q, want %q", name, all[name], want)
			}
		}
	}
	// Same seed, same pick; over many seeds each sequential root is picked
	// about 1/mod of the time.
	if !reflect.DeepEqual(reasons(rotation{mod: 3, seed: "abc"}), reasons(rotation{mod: 3, seed: "abc"})) {
		t.Fatal("rotation is not deterministic for one seed")
	}
	const seeds, mod = 3000, 4
	for _, name := range []string{"TestSequential", "TestMentionsDirective"} {
		picked := 0
		for i := 0; i < seeds; i++ {
			if rotationPick(mod, fmt.Sprint(i), "pkg/tests/a", name) {
				picked++
			}
		}
		if picked < seeds/mod*8/10 || picked > seeds/mod*12/10 {
			t.Errorf("%s picked %d of %d seeds, want about %d", name, picked, seeds, seeds/mod)
		}
	}
	if rotationPick(0, "x", "pkg/tests/a", "TestSequential") {
		t.Fatal("mod 0 must pick nothing")
	}
	// The pick uses the module-relative directory, not the path given.
	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		rot := rotation{mod: 2, seed: fmt.Sprint(i)}
		rel, err := run("", true, []string{dir}, rot)
		if err != nil {
			t.Fatal(err)
		}
		full, err := run("", true, []string{abs}, rot)
		if err != nil {
			t.Fatal(err)
		}
		for j := range rel {
			if strings.SplitN(rel[j], "\t", 2)[1] != strings.SplitN(full[j], "\t", 2)[1] {
				t.Fatalf("seed %d: %q vs %q", i, rel[j], full[j])
			}
		}
	}
}
