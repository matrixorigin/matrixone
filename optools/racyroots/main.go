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

// racyroots prints the root tests of the given package directories that need
// the race detector: a root whose own test code runs work concurrently. The
// UT runner runs every other root of an embedded-cluster package without
// -race. Those roots drive a cluster through SQL, one statement after
// another, and under -race they cost several times the CPU for no detection
// that a concurrent root does not also provide.
//
// A root needs the race detector when its body, its closures or a helper it
// calls by name starts a goroutine (a go statement, a Go method call such as
// sync.WaitGroup.Go or errgroup.Group.Go, time.AfterFunc or
// context.AfterFunc), uses errgroup or sync.WaitGroup, or calls Parallel. Helpers are followed into the package's own test files and into
// the module's pkg/tests packages. Production code is not followed: the
// cluster under test always runs goroutines. A "ut:race" line in a root's doc
// comment forces it into the set.
//
// The classification misses concurrency that lives in the server or in test
// hooks the server calls, so with -rotate N every other root is also listed
// when a hash of the seed, its module-relative directory and its name is 0
// modulo N. A seed per commit puts a different, reproducible 1/N of the
// sequential roots under -race on every run; a full run (the UT runner's
// UT_EMBEDDED_RACE_SCOPE=all) covers them all.
//
// Usage: racyroots [-module path] [-rotate N -seed S] DIR...
// Output: DIR<TAB>ROOT for every racy root, sorted.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"go/ast"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// directive in a root's doc comment forces the race detector.
const directive = "ut:race"

// helperTree is the module subtree whose non-test helpers are followed.
const helperTree = "/pkg/tests/"

type funcRef struct {
	decl    *ast.FuncDecl
	imports map[string]string // file-local name -> import path
	// raceTagged marks a file whose build constraint names the race tag.
	// Its roots exist in only one of the two binaries; keep them where
	// they ran before, under -race.
	raceTagged bool
}

type pkgFuncs map[string][]funcRef

type classifier struct {
	module string
	// rotate > 0 also selects the sequential roots that rotationPick picks
	// for seed.
	rotate  int
	seed    string
	root    string // module root directory
	fset    *token.FileSet
	helpers map[string]pkgFuncs // import path -> non-test functions
	// racy caches positive results only. A negative result found while a
	// caller was still in progress can be wrong for another root, so a
	// function proven sequential is visited again by the next root.
	racy    map[*ast.FuncDecl]string
	visited map[*ast.FuncDecl]bool // the current root's traversal
}

func main() {
	module := flag.String("module", "", "module path (default: read from the nearest go.mod)")
	verbose := flag.Bool("v", false, "print every root with the reason it needs -race, or \"-\"")
	rotate := flag.Int("rotate", 0, "also select about 1/N of the sequential roots, picked by -seed (0: none)")
	seed := flag.String("seed", "", "rotation seed, such as the commit under test")
	flag.Parse()
	if flag.NArg() == 0 || *rotate < 0 {
		fmt.Fprintln(os.Stderr, "usage: racyroots [-module path] [-rotate N -seed S] DIR...")
		os.Exit(2)
	}
	lines, err := run(*module, *verbose, flag.Args(), rotation{*rotate, *seed})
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

// rotation selects 1/mod of the sequential roots by seed; mod 0 selects none.
type rotation struct {
	mod  int
	seed string
}

func run(module string, verbose bool, dirs []string, rot rotation) ([]string, error) {
	c := &classifier{
		module:  module,
		rotate:  rot.mod,
		seed:    rot.seed,
		fset:    token.NewFileSet(),
		helpers: map[string]pkgFuncs{},
		racy:    map[*ast.FuncDecl]string{},
	}
	var lines []string
	for _, dir := range dirs {
		if c.root == "" {
			if err := c.findModule(dir); err != nil {
				return nil, err
			}
		}
		roots, err := c.classify(dir)
		if err != nil {
			return nil, err
		}
		for _, root := range roots {
			switch {
			case verbose:
				lines = append(lines, dir+"\t"+root.name+"\t"+root.reason)
			case root.reason != "-":
				lines = append(lines, dir+"\t"+root.name)
			}
		}
	}
	sort.Strings(lines)
	return lines, nil
}

// findModule locates go.mod above dir and reads the module path from it
// unless one was given.
func (c *classifier) findModule(dir string) error {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	for d := abs; ; d = filepath.Dir(d) {
		data, err := os.ReadFile(filepath.Join(d, "go.mod"))
		if err == nil {
			c.root = d
			if c.module == "" {
				for _, line := range strings.Split(string(data), "\n") {
					if f := strings.Fields(line); len(f) == 2 && f[0] == "module" {
						c.module = f[1]
						break
					}
				}
			}
			if c.module == "" {
				return fmt.Errorf("no module path in %s", filepath.Join(d, "go.mod"))
			}
			return nil
		}
		if filepath.Dir(d) == d {
			return fmt.Errorf("no go.mod above %s", dir)
		}
	}
}

// parseDir returns the functions of dir's test or non-test files.
func (c *classifier) parseDir(dir string, tests bool) (pkgFuncs, []funcRef, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		return nil, nil, err
	}
	funcs := pkgFuncs{}
	var roots []funcRef
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") != tests {
			continue
		}
		f, err := parser.ParseFile(c.fset, file, nil, parser.ParseComments)
		if err != nil {
			return nil, nil, err
		}
		raceTagged := false
		for _, group := range f.Comments {
			if group.Pos() >= f.Package {
				break
			}
			for _, comment := range group.List {
				if expr, err := constraint.Parse(comment.Text); err == nil {
					expr.Eval(func(tag string) bool {
						raceTagged = raceTagged || tag == "race"
						return true
					})
				}
			}
		}
		imports := map[string]string{}
		for _, spec := range f.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return nil, nil, err
			}
			name := path[strings.LastIndex(path, "/")+1:]
			if spec.Name != nil {
				name = spec.Name.Name
			}
			imports[name] = path
		}
		for _, decl := range f.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			ref := funcRef{fd, imports, raceTagged}
			funcs[fd.Name.Name] = append(funcs[fd.Name.Name], ref)
			if tests && fd.Recv == nil && isRoot(fd.Name.Name) {
				roots = append(roots, ref)
			}
		}
	}
	return funcs, roots, nil
}

// isRoot reports whether name is a test function go test runs as a root.
func isRoot(name string) bool {
	if !strings.HasPrefix(name, "Test") || name == "TestMain" {
		return false
	}
	rest := name[len("Test"):]
	return rest == "" || !(rest[0] >= 'a' && rest[0] <= 'z')
}

type rootClass struct {
	name   string
	reason string // "-" when the root is sequential
}

func (c *classifier) classify(dir string) ([]rootClass, error) {
	funcs, roots, err := c.parseDir(dir, true)
	if err != nil {
		return nil, err
	}
	rel, err := c.relDir(dir)
	if err != nil {
		return nil, err
	}
	classes := make([]rootClass, 0, len(roots))
	for _, root := range roots {
		c.visited = map[*ast.FuncDecl]bool{}
		reason := c.reason(root, funcs, 0)
		switch {
		case hasDirective(root.decl.Doc):
			reason = directive
		case root.raceTagged:
			reason = "race build constraint"
		}
		if reason == "" && rotationPick(c.rotate, c.seed, rel, root.decl.Name.Name) {
			reason = fmt.Sprintf("rotation 1/%d", c.rotate)
		}
		if reason == "" {
			reason = "-"
		}
		classes = append(classes, rootClass{root.decl.Name.Name, reason})
	}
	return classes, nil
}

// relDir returns dir relative to the module root with forward slashes, so a
// root's rotation does not depend on where the checkout lives.
func (c *classifier) relDir(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(c.root, abs)
	if err != nil {
		return "", err
	}
	return filepath.ToSlash(rel), nil
}

// rotationPick reports whether the root name in the module-relative package
// directory rel is in this seed's 1/mod share of the sequential roots.
func rotationPick(mod int, seed, rel, name string) bool {
	if mod <= 0 {
		return false
	}
	h := fnv.New64a()
	h.Write([]byte(seed + "\x00" + rel + "\x00" + name))
	return h.Sum64()%uint64(mod) == 0
}

// hasDirective accepts "// ut:race" and "//ut:race". CommentGroup.Text
// drops the second form as a tool directive, so read the raw comments.
func hasDirective(doc *ast.CommentGroup) bool {
	if doc == nil {
		return false
	}
	for _, comment := range doc.List {
		if strings.TrimSpace(strings.TrimPrefix(comment.Text, "//")) == directive {
			return true
		}
	}
	return false
}

// helperFuncs returns the non-test functions of a pkg/tests helper package,
// or nil for any other import.
func (c *classifier) helperFuncs(path string) pkgFuncs {
	if !strings.HasPrefix(path, c.module+helperTree) {
		return nil
	}
	if funcs, ok := c.helpers[path]; ok {
		return funcs
	}
	c.helpers[path] = nil // cycle guard
	dir := filepath.Join(c.root, filepath.FromSlash(strings.TrimPrefix(path, c.module+"/")))
	funcs, _, err := c.parseDir(dir, false)
	if err != nil {
		// An unreadable helper cannot prove a root sequential.
		funcs = pkgFuncs{"": nil}
	}
	c.helpers[path] = funcs
	return funcs
}

// reason names the first concurrency construct reachable from fn, or "".
func (c *classifier) reason(fn funcRef, local pkgFuncs, depth int) string {
	if r, ok := c.racy[fn.decl]; ok {
		return r
	}
	if c.visited[fn.decl] {
		return ""
	}
	c.visited[fn.decl] = true
	r := ""
	follow := func(candidates []funcRef, scope pkgFuncs) {
		for _, callee := range candidates {
			if r != "" {
				return
			}
			r = c.reason(callee, scope, depth+1)
		}
	}
	ast.Inspect(fn.decl.Body, func(n ast.Node) bool {
		if r != "" {
			return false
		}
		switch x := n.(type) {
		case *ast.GoStmt:
			r = "go statement in " + fn.decl.Name.Name
		case *ast.SelectorExpr:
			if id, ok := x.X.(*ast.Ident); ok {
				path := fn.imports[id.Name]
				switch {
				case path == "golang.org/x/sync/errgroup":
					r = "errgroup in " + fn.decl.Name.Name
				case path == "sync" && x.Sel.Name == "WaitGroup":
					r = "sync.WaitGroup in " + fn.decl.Name.Name
				}
			}
		case *ast.CallExpr:
			if depth >= 16 {
				return true
			}
			switch f := x.Fun.(type) {
			case *ast.Ident:
				follow(local[f.Name], local)
			case *ast.SelectorExpr:
				switch {
				case f.Sel.Name == "Parallel" && len(x.Args) == 0:
					r = "Parallel in " + fn.decl.Name.Name
				case f.Sel.Name == "Go" && len(x.Args) == 1:
					// sync.WaitGroup.Go, errgroup.Group.Go and the like: the
					// group's type is often named only in a struct field.
					r = "Go call in " + fn.decl.Name.Name
				case f.Sel.Name == "AfterFunc":
					if id, ok := f.X.(*ast.Ident); ok && (fn.imports[id.Name] == "time" || fn.imports[id.Name] == "context") {
						r = id.Name + ".AfterFunc in " + fn.decl.Name.Name
					}
				}
				if r != "" {
					return false
				}
				if id, ok := f.X.(*ast.Ident); ok {
					if path, isImport := fn.imports[id.Name]; isImport {
						if funcs := c.helperFuncs(path); funcs != nil {
							if _, unreadable := funcs[""]; unreadable {
								r = "unreadable helper package " + path
								return false
							}
							follow(funcs[f.Sel.Name], funcs)
						}
						return true
					}
				}
				// A method: follow every same-named function of this
				// package. Over-matching only keeps a root under -race.
				follow(local[f.Sel.Name], local)
			}
		}
		return true
	})
	if r != "" {
		c.racy[fn.decl] = r
	}
	return r
}
