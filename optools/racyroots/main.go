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

// racyroots prints the unit tests that run under -race in this UT run. The
// UT runner runs every other test without -race.
//
// Every test is treated alike: whether its own code starts goroutines says
// nothing about whether the code it drives can race. With -rotate N the
// units are split into N buckets of about equal race cost and the bucket
// -seed hashes to is printed (see rotation.go). A seed per pull request runs a
// fixed 1/N of the race cost under -race for that PR; the nightly run (the UT
// runner's UT_RACE_SCOPE=all) runs everything under -race.
//
// A unit is a root test of a package directory, for packages run from a
// prebuilt test binary, or with -packages a whole package, for packages run by
// go test.
//
// With -touched DIFF the units the change under test touches run under -race
// as well, whatever their bucket (see touched.go): a root whose test code
// changed, directly or through a helper, table or type of the same test
// files, or a package whose test files changed.
//
// Usage: racyroots [-module path] [-v] [-touched DIFF] -rotate N -seed S [-profile TSV]... DIR...
//
//	racyroots [-v] -packages [-touched DIFF] -rotate N -seed S [-profile TSV]... IMPORTPATH...
//
// Output: DIR<TAB>ROOT for every selected root, or IMPORTPATH for every
// selected package, sorted; with -v every unit with its bucket, or "-".
package main

import (
	"bufio"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

func main() {
	module := flag.String("module", "", "module path (default: read from the nearest go.mod)")
	verbose := flag.Bool("v", false, "print every root with its bucket, or \"-\"")
	rotate := flag.Int("rotate", 0, "select one of N cost-balanced buckets of the roots, picked by -seed (0: none)")
	seed := flag.String("seed", "", "rotation seed, such as the pull request")
	packages := flag.Bool("packages", false, "the arguments are import paths and each whole package is one unit")
	touchedDiff := flag.String("touched", "", "unified diff of the change; the units it touches run under -race too")
	var profiles profileFlag
	flag.Var(&profiles, "profile", "race cost profile that balances the buckets (repeatable)")
	flag.Parse()
	if flag.NArg() == 0 || *rotate < 0 {
		fmt.Fprintln(os.Stderr, "usage: racyroots [-module path] [-v] [-packages] -rotate N -seed S [-profile TSV]... DIR|IMPORTPATH...")
		os.Exit(2)
	}
	rot := rotation{*rotate, *seed, profiles}
	var touched touchedFiles
	var lines []string
	var err error
	if *touchedDiff != "" {
		touched, err = readTouched(*touchedDiff)
	}
	if err == nil && *packages {
		lines, err = runPackages(*module, *verbose, flag.Args(), rot, touched)
	} else if err == nil {
		lines, err = run(*module, *verbose, flag.Args(), rot, touched)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "racyroots:", err)
		os.Exit(1)
	}
	w := bufio.NewWriter(os.Stdout)
	for _, line := range lines {
		fmt.Fprintln(w, line)
	}
	if err := w.Flush(); err != nil {
		fmt.Fprintln(os.Stderr, "racyroots:", err)
		os.Exit(1)
	}
}

type profileFlag []string

func (p *profileFlag) String() string     { return strings.Join(*p, ",") }
func (p *profileFlag) Set(v string) error { *p = append(*p, v); return nil }

// rootClass is one unit: a root test, or a whole package.
type rootClass struct {
	dir    string // as given on the command line
	name   string // the root; empty for a package
	key    string // profile key: IMPORTPATH<TAB>ROOT, or IMPORTPATH
	reason string // "-" when the unit runs without -race
}

// runPackages buckets whole packages given by import path.
func runPackages(module string, verbose bool, paths []string, rot rotation, touched touchedFiles) ([]string, error) {
	seen := map[string]bool{}
	var all []rootClass
	for _, path := range paths {
		if path == "" || strings.ContainsAny(path, " \t") {
			return nil, fmt.Errorf("bad import path %q", path)
		}
		if !seen[path] {
			seen[path] = true
			all = append(all, rootClass{dir: path, key: path, reason: "-"})
		}
	}
	if err := rot.apply(all); err != nil {
		return nil, err
	}
	if touched != nil {
		_, module, err := findModule(".", module)
		if err != nil {
			return nil, err
		}
		count := 0
		for i, unit := range all {
			rel, ok := strings.CutPrefix(unit.dir, module+"/")
			if unit.dir == module {
				rel, ok = ".", true
			}
			if ok && touched.dirTouched(rel) {
				all[i].reason = touchedReason
				count++
			}
		}
		fmt.Fprintf(os.Stderr, "racyroots: the change touches the test files of %d of %d packages\n", count, len(all))
	}
	var lines []string
	for _, unit := range all {
		switch {
		case verbose:
			lines = append(lines, unit.dir+"\t"+unit.reason)
		case unit.reason != "-":
			lines = append(lines, unit.dir)
		}
	}
	sort.Strings(lines)
	return lines, nil
}

func run(module string, verbose bool, dirs []string, rot rotation, touched touchedFiles) ([]string, error) {
	root, module, err := findModule(dirs[0], module)
	if err != nil {
		return nil, err
	}
	fset := token.NewFileSet()
	var all []rootClass
	hits := map[int]bool{}
	for _, dir := range dirs {
		rel, err := relDir(root, dir)
		if err != nil {
			return nil, err
		}
		names, files, err := listRoots(fset, dir)
		if err != nil {
			return nil, err
		}
		pkg := module
		if rel != "." {
			pkg += "/" + rel
		}
		var roots map[string]bool
		if touched != nil && touched.dirTouched(rel) {
			rels := map[string]string{}
			for path := range files {
				if rels[path], err = relDir(root, path); err != nil {
					return nil, err
				}
			}
			roots = touchedRoots(fset, files, rels, touched)
		}
		for _, name := range names {
			if roots[name] {
				hits[len(all)] = true
			}
			all = append(all, rootClass{dir, name, pkg + "\t" + name, "-"})
		}
	}
	if err := rot.apply(all); err != nil {
		return nil, err
	}
	for i := range hits {
		all[i].reason = touchedReason
	}
	if touched != nil {
		fmt.Fprintf(os.Stderr, "racyroots: the change touches %d of %d roots\n", len(hits), len(all))
	}
	var lines []string
	for _, root := range all {
		switch {
		case verbose:
			lines = append(lines, root.dir+"\t"+root.name+"\t"+root.reason)
		case root.reason != "-":
			lines = append(lines, root.dir+"\t"+root.name)
		}
	}
	sort.Strings(lines)
	return lines, nil
}

// findModule locates go.mod above dir and reads the module path from it
// unless one was given.
func findModule(dir, module string) (string, string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", "", err
	}
	for d := abs; ; d = filepath.Dir(d) {
		data, err := os.ReadFile(filepath.Join(d, "go.mod"))
		if err == nil {
			if module == "" {
				for _, line := range strings.Split(string(data), "\n") {
					if f := strings.Fields(line); len(f) == 2 && f[0] == "module" {
						module = f[1]
						break
					}
				}
			}
			if module == "" {
				return "", "", fmt.Errorf("no module path in %s", filepath.Join(d, "go.mod"))
			}
			return d, module, nil
		}
		if filepath.Dir(d) == d {
			return "", "", fmt.Errorf("no go.mod above %s", dir)
		}
	}
}

// relDir returns dir relative to the module root with forward slashes, so a
// root's bucket does not depend on where the checkout lives.
func relDir(root, dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(root, abs)
	if err != nil {
		return "", err
	}
	return filepath.ToSlash(rel), nil
}

// listRoots returns the root test functions of dir's test files, whatever
// their build constraints, and the parsed files by path.
func listRoots(fset *token.FileSet, dir string) ([]string, map[string]*ast.File, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*_test.go"))
	if err != nil {
		return nil, nil, err
	}
	var names []string
	files := make(map[string]*ast.File, len(paths))
	for _, file := range paths {
		f, err := parser.ParseFile(fset, file, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, nil, err
		}
		files[file] = f
		for _, decl := range f.Decls {
			if fd, ok := decl.(*ast.FuncDecl); ok && fd.Recv == nil && isRoot(fd.Name.Name) {
				names = append(names, fd.Name.Name)
			}
		}
	}
	return names, files, nil
}

// isRoot reports whether name is a test function go test runs as a root.
func isRoot(name string) bool {
	if !strings.HasPrefix(name, "Test") || name == "TestMain" {
		return false
	}
	rest := name[len("Test"):]
	return rest == "" || !(rest[0] >= 'a' && rest[0] <= 'z')
}
