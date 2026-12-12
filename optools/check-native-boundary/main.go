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

// check-native-boundary enforces the native-code boundary of issue #34224:
// only the allocator under mpool (pkg/common/malloc) calls C through cgo, and
// every other native call goes through pkg/common/xcall, the one package that
// uses purego.
//
// It checks MatrixOne's own Go files (third-party modules are out of scope),
// parsed regardless of build tags, so every platform and tag is covered:
// `import "C"` only in the allocator, purego only in the bridge.
//
// Packages that do not meet the rule yet are listed in cgoPending, each with
// its way out. An entry that no longer uses cgo is an error too, so the list
// only shrinks.
package main

import (
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// cgoPackages may use cgo: the allocator.
var cgoPackages = []string{"pkg/common/malloc"}

// puregoPackages may import purego: the bridge.
var puregoPackages = []string{"pkg/common/xcall"}

// cgoPending lists MatrixOne packages that still use cgo, keyed by directory.
var cgoPending = map[string]string{
	"pkg/vectorindex/usearchex":      "usearch filtered search (libmo): purego binding over libusearch_c",
	"pkg/cuvs":                       "cuVS indexes (gpu tag): purego over libmocuvs.so",
	"pkg/sql/compile/siriusbridge":   "Sirius engine (sirius tag): purego over sirius_c.h",
	"optools/testdata/mo_cgo_native": "mo-cgo-test wrapper fixture: goes with libmo",
}

// sourceFile is one Go file of the module and the paths it imports.
type sourceFile struct {
	path    string // slash-separated, relative to the module root
	imports []string
}

// inPackages reports whether the file lies in one of the package directories.
func inPackages(path string, dirs []string) bool {
	for _, d := range dirs {
		if strings.HasPrefix(path, d+"/") && !strings.Contains(path[len(d)+1:], "/") {
			return true
		}
	}
	return false
}

func pendingDir(path string) (string, bool) {
	for d := range cgoPending {
		if inPackages(path, []string{d}) {
			return d, true
		}
	}
	return "", false
}

// checkSources applies the source rules; it returns the violations and the
// pending directories still in use.
func checkSources(files []sourceFile) (problems []string, used map[string]bool) {
	used = map[string]bool{}
	for _, f := range files {
		for _, imp := range f.imports {
			switch {
			case imp == "C":
				if inPackages(f.path, cgoPackages) {
					continue
				}
				if d, ok := pendingDir(f.path); ok {
					used[d] = true
					continue
				}
				problems = append(problems, fmt.Sprintf(
					"%s: imports \"C\"; only %s may use cgo, other native calls go through pkg/common/xcall",
					f.path, strings.Join(cgoPackages, ", ")))
			case imp == "github.com/ebitengine/purego" || strings.HasPrefix(imp, "github.com/ebitengine/purego/"):
				if !inPackages(f.path, puregoPackages) {
					problems = append(problems, fmt.Sprintf(
						"%s: imports %s; only %s may use purego", f.path, imp, strings.Join(puregoPackages, ", ")))
				}
			}
		}
	}
	return problems, used
}

func stale(pending map[string]string, used map[string]bool, what string) (problems []string) {
	for k := range pending {
		if !used[k] {
			problems = append(problems, fmt.Sprintf("%s %s no longer uses cgo: remove it from the pending list", what, k))
		}
	}
	return problems
}

func repoRoot() (string, error) {
	out, err := exec.Command("git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		return "", fmt.Errorf("git rev-parse: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

func readSources(root string) ([]sourceFile, error) {
	cmd := exec.Command("git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*.go")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git ls-files: %w", err)
	}
	fset := token.NewFileSet()
	var files []sourceFile
	for _, path := range strings.Split(strings.TrimRight(string(out), "\x00"), "\x00") {
		if path == "" {
			continue
		}
		full := filepath.Join(root, filepath.FromSlash(path))
		if _, err := os.Stat(full); err != nil {
			continue // deleted in the work tree
		}
		f, err := parser.ParseFile(fset, full, nil, parser.ImportsOnly)
		if err != nil {
			return nil, err
		}
		sf := sourceFile{path: path}
		for _, imp := range f.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", path, err)
			}
			sf.imports = append(sf.imports, p)
		}
		files = append(files, sf)
	}
	return files, nil
}

func run() ([]string, error) {
	root, err := repoRoot()
	if err != nil {
		return nil, err
	}
	files, err := readSources(root)
	if err != nil {
		return nil, err
	}
	problems, used := checkSources(files)
	problems = append(problems, stale(cgoPending, used, "package")...)
	slices.Sort(problems)
	return problems, nil
}

func main() {
	problems, err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, "check-native-boundary:", err)
		os.Exit(2)
	}
	for _, p := range problems {
		fmt.Fprintln(os.Stderr, p)
	}
	if len(problems) > 0 {
		fmt.Fprintln(os.Stderr, "check-native-boundary: see docs/sql/xcall-sdk.md (only the allocator uses cgo)")
		os.Exit(1)
	}
}
