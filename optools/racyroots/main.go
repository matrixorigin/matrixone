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

// racyroots prints the root tests of the given package directories that run
// under -race in this run. The UT runner runs every other root of an
// embedded-cluster package from a binary built without -race.
//
// Every root is treated alike: each runs a multi-goroutine cluster, so the
// test's own code says nothing about whether it needs the race detector. With
// -rotate N the roots are split into N buckets of about equal race cost and
// the bucket -seed hashes to is printed (see rotation.go). A seed per pull
// request runs a fixed 1/N of the race cost under -race for that PR; the
// nightly run (the UT runner's UT_EMBEDDED_RACE_SCOPE=all) runs them all.
//
// Usage: racyroots [-module path] [-v] -rotate N -seed S [-profile TSV] DIR...
// Output: DIR<TAB>ROOT for every selected root, sorted; with -v every root
// with its bucket.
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
	profile := flag.String("profile", "", "race cost profile (PACKAGE<TAB>ROOT<TAB>MS) that balances the buckets")
	flag.Parse()
	if flag.NArg() == 0 || *rotate < 0 {
		fmt.Fprintln(os.Stderr, "usage: racyroots [-module path] [-v] -rotate N -seed S [-profile TSV] DIR...")
		os.Exit(2)
	}
	lines, err := run(*module, *verbose, flag.Args(), rotation{*rotate, *seed, *profile})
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

type rootClass struct {
	dir    string // as given on the command line
	rel    string // module-relative, forward slashes
	name   string
	reason string // "-" when the root runs without -race
}

func run(module string, verbose bool, dirs []string, rot rotation) ([]string, error) {
	root, module, err := findModule(dirs[0], module)
	if err != nil {
		return nil, err
	}
	fset := token.NewFileSet()
	var all []rootClass
	for _, dir := range dirs {
		rel, err := relDir(root, dir)
		if err != nil {
			return nil, err
		}
		names, err := listRoots(fset, dir)
		if err != nil {
			return nil, err
		}
		for _, name := range names {
			all = append(all, rootClass{dir, rel, name, "-"})
		}
	}
	if err := rot.apply(module, all); err != nil {
		return nil, err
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
// their build constraints.
func listRoots(fset *token.FileSet, dir string) ([]string, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*_test.go"))
	if err != nil {
		return nil, err
	}
	var names []string
	for _, file := range files {
		f, err := parser.ParseFile(fset, file, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		for _, decl := range f.Decls {
			if fd, ok := decl.(*ast.FuncDecl); ok && fd.Recv == nil && isRoot(fd.Name.Name) {
				names = append(names, fd.Name.Name)
			}
		}
	}
	return names, nil
}

// isRoot reports whether name is a test function go test runs as a root.
func isRoot(name string) bool {
	if !strings.HasPrefix(name, "Test") || name == "TestMain" {
		return false
	}
	rest := name[len("Test"):]
	return rest == "" || !(rest[0] >= 'a' && rest[0] <= 'z')
}
