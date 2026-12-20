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
	"sort"
	"strings"
	"testing"
)

var testDir = filepath.Join("testdata", "mod", "pkg", "tests", "a")

// reasons returns root -> reason for the test package under rot.
func reasons(t *testing.T, rot rotation, dirs ...string) map[string]string {
	t.Helper()
	if len(dirs) == 0 {
		dirs = []string{testDir}
	}
	lines, err := run("", true, dirs, rot, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, line := range lines {
		fields := strings.Split(line, "\t")
		if len(fields) != 3 {
			t.Fatalf("malformed line %q", line)
		}
		got[fields[1]] = fields[2]
	}
	return got
}

// Every root of the test files is listed, whatever its build constraint;
// TestMain, lower-case names, methods and non-test files are not roots.
func TestListRoots(t *testing.T) {
	got := reasons(t, rotation{})
	names := make([]string, 0, len(got))
	for name, reason := range got {
		names = append(names, name)
		if reason != "-" {
			t.Errorf("%s: without rotation got %q, want -", name, reason)
		}
	}
	sort.Strings(names)
	want := []string{"Test", "TestOne", "TestRaceOnly", "TestThree", "TestTwo", "Test_Underscore"}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("roots: got %v, want %v", names, want)
	}
	// Without -v nothing is selected without rotation.
	lines, err := run("", false, []string{testDir}, rotation{}, nil)
	if err != nil || len(lines) != 0 {
		t.Fatalf("got %v, %v; want nothing", lines, err)
	}
}

func TestErrors(t *testing.T) {
	if _, err := run("", false, []string{t.TempDir()}, rotation{}, nil); err == nil {
		t.Fatal("a directory without go.mod above it must fail")
	}
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "go.mod"), "go 1.25\n")
	if _, err := run("", false, []string{dir}, rotation{}, nil); err == nil {
		t.Fatal("a go.mod without a module path must fail")
	}
	writeFile(t, filepath.Join(dir, "go.mod"), "module example.com/x\n")
	writeFile(t, filepath.Join(dir, "x_test.go"), "package x\nfunc TestBroken(t *testing.T) {\n")
	if _, err := run("", false, []string{dir}, rotation{}, nil); err == nil {
		t.Fatal("a test file that does not parse must fail")
	}
}

// Rotation selects one fixed bucket per seed: the same roots for the same
// seed, every root for some seed, every root with mod 1.
func TestRotation(t *testing.T) {
	profile := filepath.Join(t.TempDir(), "profile.tsv")
	writeFile(t, profile, "# comment\nexample.com/m/pkg/tests/a\tTestOne\t5000\textra\nexample.com/m/pkg/tests/a\tTestTwo\t9000\n")
	base := reasons(t, rotation{})
	for name, reason := range reasons(t, rotation{mod: 1, seed: "x", profiles: []string{profile}}) {
		if reason != "rotation bucket 0/1" {
			t.Errorf("mod 1: %s: got %q", name, reason)
		}
	}
	seen := map[string]bool{}
	for i := 0; i < 64; i++ {
		rot := rotation{mod: 2, seed: fmt.Sprint("pr-", i), profiles: []string{profile}}
		got := reasons(t, rot)
		if !reflect.DeepEqual(got, reasons(t, rot)) {
			t.Fatalf("seed %s is not deterministic", rot.seed)
		}
		for name, reason := range got {
			if reason != "-" {
				seen[name] = true
			}
		}
	}
	if len(seen) != len(base) {
		t.Fatalf("rotation selected %v of %v", seen, base)
	}
	// The bucket depends on the module-relative directory, not the path given.
	abs, err := filepath.Abs(testDir)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 16; i++ {
		rot := rotation{mod: 4, seed: fmt.Sprint(i), profiles: []string{profile}}
		if !reflect.DeepEqual(reasons(t, rot), reasons(t, rot, abs)) {
			t.Fatalf("seed %d: bucket depends on the path spelling", i)
		}
	}
	if _, err := run("", true, []string{testDir}, rotation{mod: 2, seed: "s", profiles: []string{filepath.Join(t.TempDir(), "missing")}}, nil); err == nil {
		t.Fatal("an unreadable profile must fail")
	}
	writeFile(t, profile, "example.com/m/pkg/tests/a\tTestOne\tlots\n")
	if _, err := run("", true, []string{testDir}, rotation{mod: 2, seed: "s", profiles: []string{profile}}, nil); err == nil {
		t.Fatal("a malformed cost must fail")
	}
	writeFile(t, profile, "example.com/m/pkg/tests/a\tTestOne\n")
	if _, err := run("", true, []string{testDir}, rotation{mod: 2, seed: "s", profiles: []string{profile}}, nil); err == nil {
		t.Fatal("a short profile line must fail")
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
		roots = append(roots, rootClass{dir: "d", name: name, key: "m/pkg/x\t" + name, reason: "-"})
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
		if err := (rotation{mod: mod, seed: fmt.Sprint(b), profiles: []string{path}}).apply(trial); err != nil {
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

// Package mode buckets whole packages, balanced by a PACKAGE<TAB>MS profile;
// a root profile and a package profile can be given together.
func TestPackages(t *testing.T) {
	dir := t.TempDir()
	pkgProfile := filepath.Join(dir, "light.tsv")
	rootProfile := filepath.Join(dir, "race.tsv")
	var pkgs []string
	var b strings.Builder
	for i := 0; i < 64; i++ {
		pkg := fmt.Sprintf("m/p%02d", i)
		pkgs = append(pkgs, pkg)
		if i%4 != 0 {
			fmt.Fprintf(&b, "%s\t%d\n", pkg, 1000+i*100)
		}
	}
	writeFile(t, pkgProfile, "# light\n"+b.String())
	writeFile(t, rootProfile, "m/p01\tTestX\t5\n")
	seen := map[string]int{}
	for i := 0; i < 200; i++ {
		rot := rotation{mod: 8, seed: fmt.Sprint("pr-", i), profiles: []string{pkgProfile, rootProfile}}
		lines, err := runPackages("", false, append(pkgs, pkgs[0]), rot, nil)
		if err != nil {
			t.Fatal(err)
		}
		again, err := runPackages("", false, pkgs, rot, nil)
		if err != nil || !reflect.DeepEqual(lines, again) {
			t.Fatalf("seed %d: %v vs %v (%v)", i, lines, again, err)
		}
		if len(lines) == 0 || len(lines) > 16 {
			t.Fatalf("seed %d selected %d of 64 packages", i, len(lines))
		}
		for _, line := range lines {
			seen[line]++
		}
	}
	if len(seen) != len(pkgs) {
		t.Fatalf("rotation reached %d of %d packages", len(seen), len(pkgs))
	}
	verbose, err := runPackages("", true, pkgs, rotation{}, nil)
	if err != nil || len(verbose) != len(pkgs) || verbose[0] != "m/p00\t-" {
		t.Fatalf("verbose: %v, %v", verbose, err)
	}
	if _, err := runPackages("", false, []string{"a b"}, rotation{}, nil); err == nil {
		t.Fatal("an import path with a space must fail")
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}
