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
	"bufio"
	"fmt"
	"go/ast"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// touchedReason marks a unit that runs under -race because the change under
// test touches it, whatever its rotation bucket.
const touchedReason = "touched"

// lineRange is a closed range of lines of a file after the change.
type lineRange struct{ from, to int }

// touchedFile is what a change did to one test file.
type touchedFile struct {
	whole   bool        // a new file: every declaration is touched
	changed []lineRange // added or replaced lines
	removed []int       // lines were removed between line n and n+1
}

// touchedFiles maps a path relative to the module root, with forward
// slashes, to what the change did to it.
type touchedFiles map[string]*touchedFile

// readTouched reads a unified diff of the change, such as
// git diff -U0 --no-renames BASE HEAD -- '*_test.go' run at the module root.
// Only the side after the change matters: a deleted file touches nothing.
func readTouched(path string) (touchedFiles, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	files := touchedFiles{}
	var current *touchedFile
	fromNull := false
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for line := 1; sc.Scan(); line++ {
		text := sc.Text()
		switch {
		case strings.HasPrefix(text, "diff "):
			current, fromNull = nil, false
		case strings.HasPrefix(text, "--- "):
			fromNull = strings.TrimSpace(text[4:]) == "/dev/null"
		case strings.HasPrefix(text, "+++ "):
			name, err := diffPath(text[4:])
			if err != nil {
				return nil, fmt.Errorf("%s:%d: %v", path, line, err)
			}
			if name == "/dev/null" {
				current = nil
				continue
			}
			name = strings.TrimPrefix(name, "b/")
			current = files[name]
			if current == nil {
				current = &touchedFile{}
				files[name] = current
			}
			if fromNull {
				current.whole = true
			}
		case strings.HasPrefix(text, "@@ "):
			if current == nil {
				continue
			}
			start, count, err := parseHunk(text)
			if err != nil {
				return nil, fmt.Errorf("%s:%d: %v", path, line, err)
			}
			if count == 0 {
				current.removed = append(current.removed, start)
			} else {
				current.changed = append(current.changed, lineRange{start, start + count - 1})
			}
		}
	}
	return files, sc.Err()
}

// diffPath returns the path of a "--- " or "+++ " line of a diff. Git quotes
// a path with unusual characters, a non-ASCII name included unless
// core.quotePath is off, C style: "b/pkg/\303\251_test.go". Its escapes are
// a subset of Go's, octal bytes among them.
func diffPath(field string) (string, error) {
	name := strings.TrimSpace(field)
	if !strings.HasPrefix(name, `"`) {
		return name, nil
	}
	unquoted, err := strconv.Unquote(name)
	if err != nil {
		return "", fmt.Errorf("bad quoted path %s", name)
	}
	return unquoted, nil
}

// parseHunk returns the start and length of the new side of a hunk header,
// "@@ -a[,b] +c[,d] @@ ...".
func parseHunk(header string) (int, int, error) {
	fields := strings.Fields(header)
	if len(fields) < 4 || !strings.HasPrefix(fields[2], "+") {
		return 0, 0, fmt.Errorf("bad hunk header %q", header)
	}
	spec := fields[2][1:]
	count := 1
	if i := strings.IndexByte(spec, ','); i >= 0 {
		n, err := strconv.Atoi(spec[i+1:])
		if err != nil || n < 0 {
			return 0, 0, fmt.Errorf("bad hunk header %q", header)
		}
		count, spec = n, spec[:i]
	}
	start, err := strconv.Atoi(spec)
	if err != nil || start < 0 {
		return 0, 0, fmt.Errorf("bad hunk header %q", header)
	}
	return start, count, nil
}

// touches reports whether the change touched the lines from..to of the file:
// it added or replaced one of them, or removed lines strictly inside them.
func (t *touchedFile) touches(from, to int) bool {
	if t.whole {
		return true
	}
	for _, r := range t.changed {
		if r.from <= to && from <= r.to {
			return true
		}
	}
	for _, n := range t.removed {
		if from <= n && n+1 <= to {
			return true
		}
	}
	return false
}

// dirTouched reports whether the change touched any test file directly in
// the module-relative directory rel.
func (t touchedFiles) dirTouched(rel string) bool {
	for name := range t {
		dir := filepath.ToSlash(filepath.Dir(filepath.FromSlash(name)))
		if dir == rel && strings.HasSuffix(name, "_test.go") {
			return true
		}
	}
	return false
}

// testDecl is one top-level declaration of a package's test files.
type testDecl struct {
	names []string        // the names it declares
	refs  map[string]bool // every identifier it mentions
	hit   bool            // the change touched its lines
}

// touchedRoots returns the roots of the parsed test files that the change
// touches: a root whose declaration changed, or that reaches a changed
// declaration of the same test files (a helper, a test table, a type)
// through the names it mentions. Names are matched without types, so a
// root may be selected because of an unrelated declaration of the same name;
// that only adds race coverage. A TestMain or init that changed, or that
// reaches a change, touches every root. Helpers outside the test files are not followed.
func touchedRoots(fset *token.FileSet, files map[string]*ast.File, rels map[string]string, touched touchedFiles) map[string]bool {
	var decls []*testDecl
	for path, f := range files {
		change := touched[rels[path]]
		for _, decl := range f.Decls {
			d := &testDecl{refs: map[string]bool{}}
			switch decl := decl.(type) {
			case *ast.FuncDecl:
				d.names = []string{decl.Name.Name}
				if decl.Recv != nil {
					// A method only matters to the roots that call it.
					d.names = []string{"." + decl.Name.Name}
				}
			case *ast.GenDecl:
				if decl.Tok == token.IMPORT {
					continue
				}
				for _, spec := range decl.Specs {
					switch spec := spec.(type) {
					case *ast.ValueSpec:
						for _, name := range spec.Names {
							d.names = append(d.names, name.Name)
						}
					case *ast.TypeSpec:
						d.names = append(d.names, spec.Name.Name)
					}
				}
			}
			ast.Inspect(decl, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.Ident:
					d.refs[n.Name] = true
				case *ast.SelectorExpr:
					d.refs["."+n.Sel.Name] = true
				}
				return true
			})
			if change != nil {
				d.hit = change.touches(fset.Position(decl.Pos()).Line, fset.Position(decl.End()).Line)
			}
			decls = append(decls, d)
		}
	}
	hit := map[string]bool{}
	for _, d := range decls {
		if d.hit {
			for _, name := range d.names {
				hit[name] = true
			}
		}
	}
	for grew := len(hit) > 0; grew; {
		grew = false
		for _, d := range decls {
			if d.hit {
				continue
			}
			for ref := range d.refs {
				if hit[ref] {
					d.hit, grew = true, true
					for _, name := range d.names {
						hit[name] = true
					}
					break
				}
			}
		}
	}
	// Decide after the propagation: a change to a helper only TestMain or
	// init reaches is a change to the package's setup. Neither is a root, so
	// it has no other way in.
	all := hit["TestMain"] || hit["init"]
	roots := map[string]bool{}
	for _, d := range decls {
		for _, name := range d.names {
			if isRoot(name) && (all || hit[name]) {
				roots[name] = true
			}
		}
	}
	return roots
}
