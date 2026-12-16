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
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestClassify(t *testing.T) {
	dir := filepath.Join("testdata", "mod", "pkg", "tests", "a")
	lines, err := run("", true, []string{dir})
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
	racy, err := run("", false, []string{dir})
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
	if _, err := run("", false, []string{t.TempDir()}); err == nil {
		t.Fatal("a directory without go.mod above it must fail")
	}
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "go.mod"), "module example.com/x\n")
	writeFile(t, filepath.Join(dir, "x_test.go"), "package x\nfunc TestBroken(t *testing.T) {\n")
	if _, err := run("", false, []string{dir}); err == nil {
		t.Fatal("a test file that does not parse must fail")
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}
