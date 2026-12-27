// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// check-function-registry compares the wire identities used by stored SQL plans.
package main

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"flag"
	"fmt"
	"go/ast"
	"go/constant"
	"go/format"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"maps"
	"os"
	"os/exec"
	"path"
	"slices"
	"strconv"
	"strings"
)

const registryPath = "pkg/sql/plan/function/"

type registry struct {
	byName map[string]int
	byID   map[int]string
	calls  map[string][]signature
}

func numericID(expr ast.Expr) (int, bool) {
	literal, ok := expr.(*ast.BasicLit)
	if !ok || literal.Kind != token.INT {
		return 0, false
	}
	n, err := strconv.ParseUint(literal.Value, 0, 31)
	return int(n), err == nil
}

func readIDs(source *ast.File) (registry, error) {
	for _, decl := range source.Decls {
		group, ok := decl.(*ast.GenDecl)
		if !ok || group.Tok != token.CONST || !slices.ContainsFunc(group.Specs, func(spec ast.Spec) bool {
			return spec.(*ast.ValueSpec).Names[0].Name == "FUNCTION_END_NUMBER"
		}) {
			continue
		}
		ids := registry{byName: make(map[string]int), byID: make(map[int]string)}
		for _, spec := range group.Specs {
			value := spec.(*ast.ValueSpec)
			name := value.Names[0].Name
			if name == "FUNCTION_END_NUMBER" {
				continue
			}
			if len(value.Names) != 1 || len(value.Values) != 1 {
				return registry{}, fmt.Errorf("%s needs a single explicit ID", name)
			}
			id, ok := numericID(value.Values[0])
			if !ok {
				return registry{}, fmt.Errorf("%s needs an explicit non-negative numeric ID", name)
			}
			if previous, exists := ids.byID[id]; exists {
				return registry{}, fmt.Errorf("ID %d is used by both %s and %s", id, previous, name)
			}
			ids.byName[name], ids.byID[id] = id, name
		}
		return ids, nil
	}
	return registry{}, fmt.Errorf("function ID constants not found")
}

func field(lit *ast.CompositeLit, name string) ast.Expr {
	for _, element := range lit.Elts {
		pair, ok := element.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if key, ok := pair.Key.(*ast.Ident); ok && key.Name == name {
			return pair.Value
		}
	}
	return nil
}

// treeSource holds the declarations needed to describe a registry without
// executing another branch's Go code or building its native dependencies.
type treeSource struct {
	constants *types.Package
	decls     map[string]ast.Node
	lists     map[string]*ast.CompositeLit
	functions map[string]*ast.FuncDecl
	ids       *ast.File
}

func evaluatorField(name string) bool {
	return name == "eval" || name == "newOp"
}

// Load a single Git subtree. Reading the package together also finds overload
// factories and return-type helpers kept outside the four registration files.
func loadRegistry(ref string) (registry, error) {
	tree, err := exec.Command("git", "rev-parse", "--verify", "--end-of-options", ref+":"+strings.TrimSuffix(registryPath, "/")).Output()
	if err != nil {
		return registry{}, fmt.Errorf("resolve %s: %w", ref, err)
	}
	data, err := exec.Command("git", "archive", strings.TrimSpace(string(tree)), ":(glob)*.go", ":(exclude,glob)*_test.go").Output()
	if err != nil {
		return registry{}, fmt.Errorf("read function registry at %s: %w", ref, err)
	}
	src := treeSource{decls: make(map[string]ast.Node), lists: make(map[string]*ast.CompositeLit), functions: make(map[string]*ast.FuncDecl)}
	fset := token.NewFileSet()
	var constFiles []*ast.File
	files := tar.NewReader(bytes.NewReader(data))
	for {
		entry, err := files.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return registry{}, err
		}
		if path.Dir(entry.Name) != "." || !strings.HasSuffix(entry.Name, ".go") || strings.HasSuffix(entry.Name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, entry.Name, files, parser.SkipObjectResolution)
		if err != nil {
			return registry{}, err
		}
		for n := range ast.Preorder(f) {
			switch lit := n.(type) {
			case *ast.CompositeLit:
				lit.Elts = slices.DeleteFunc(lit.Elts, func(e ast.Expr) bool {
					pair, ok := e.(*ast.KeyValueExpr)
					if !ok {
						return false
					}
					key, ok := pair.Key.(*ast.Ident)
					return ok && (evaluatorField(key.Name) || key.Name == "checkFn")
				})
			case *ast.AssignStmt:
				// A factory may rebind an evaluator after copying a slot.
				// Preserve the target and index in the signature, not the implementation.
				if lit.Tok == token.ASSIGN && len(lit.Lhs) == 1 && len(lit.Rhs) == 1 {
					if dst, ok := lit.Lhs[0].(*ast.SelectorExpr); ok && evaluatorField(dst.Sel.Name) {
						dst.Sel = ast.NewIdent("eval")
						lit.Rhs[0] = ast.NewIdent("_")
					}
				}
			}
		}
		if path.Base(entry.Name) == "function_id.go" {
			src.ids = f
		}
		constFile := &ast.File{Name: f.Name, FileStart: f.FileStart, FileEnd: f.FileEnd}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil {
					src.decls[d.Name.Name] = d.Body
					src.functions[d.Name.Name] = d
				}
			case *ast.GenDecl:
				if d.Tok == token.CONST {
					constFile.Decls = append(constFile.Decls, d)
				}
				if d.Tok != token.VAR && d.Tok != token.CONST {
					continue
				}
				for _, spec := range d.Specs {
					values := spec.(*ast.ValueSpec)
					if len(values.Values) != len(values.Names) {
						continue
					}
					for i, v := range values.Values {
						name := values.Names[i].Name
						src.decls[name] = v
						if list, ok := v.(*ast.CompositeLit); ok && isSliceOf(list.Type, "FuncNew") {
							src.lists[name] = list
						}
					}
				}
			}
		}
		if len(constFile.Decls) > 0 {
			constFiles = append(constFiles, constFile)
		}
	}
	if src.ids == nil || len(src.lists) == 0 {
		return registry{}, fmt.Errorf("%s: missing function IDs or registration lists", ref)
	}
	r, err := readIDs(src.ids)
	if err != nil {
		return registry{}, err
	}
	// Evaluate local Go constants, including iota, without importing the target
	// tree. Unrelated constants may refer to imports outside this projection.
	config := types.Config{Error: func(error) {}}
	src.constants, _ = config.Check("function", fset, constFiles, nil)
	r.calls = make(map[string][]signature)
	init, ok := src.decls["initAllSupportedFunctions"].(*ast.BlockStmt)
	if !ok {
		return registry{}, fmt.Errorf("%s: missing registry initializer", ref)
	}
	for _, stmt := range init.List {
		loop, ok := stmt.(*ast.RangeStmt)
		if !ok {
			return registry{}, fmt.Errorf("%s: unsupported registry initializer", ref)
		}
		name, ok := loop.X.(*ast.Ident)
		if !ok || src.lists[name.Name] == nil {
			return registry{}, fmt.Errorf("%s: unknown registration list %s", ref, printed(loop.X))
		}
		for _, entry := range src.lists[name.Name].Elts {
			fn, calls, err := src.registration(entry, r.byName)
			if err != nil {
				return registry{}, fmt.Errorf("%s: %w", ref, err)
			}
			// Historical trees can contain shadowed entries. Match their last assignment.
			r.calls[fn] = calls
		}
	}
	return r, nil
}

func isSliceOf(expr ast.Expr, name string) bool {
	slice, ok := expr.(*ast.ArrayType)
	if !ok || slice.Len != nil {
		return false
	}
	elem, ok := slice.Elt.(*ast.Ident)
	return ok && elem.Name == name
}

func (s *treeSource) registration(entry ast.Expr, ids map[string]int) (string, []signature, error) {
	if expr := s.declaration(entry, "FuncNew"); expr != nil {
		id, ok := field(expr, "functionId").(*ast.Ident)
		if ok {
			if _, known := ids[id.Name]; known {
				calls := field(expr, "Overloads")
				if calls == nil {
					return "", nil, fmt.Errorf("%s has no overload declaration", id.Name)
				}
				return id.Name, s.overloads(calls), nil
			}
		}
	} else if expr, ok := entry.(*ast.CallExpr); ok {
		for _, arg := range expr.Args {
			if id, ok := arg.(*ast.Ident); ok {
				if _, found := ids[id.Name]; found {
					return id.Name, []signature{{args: s.fingerprint(expr)}}, nil
				}
			}
		}
	}
	return "", nil, fmt.Errorf("cannot identify registry entry %s", printed(entry))
}

func printed(node ast.Node) string {
	var out bytes.Buffer
	if node != nil {
		_ = format.Node(&out, token.NewFileSet(), node)
	}
	return out.String()
}

// Hash the declaration and the package-local helpers that determine its shape.
// Generated lists are compared as a unit. The executor is not a wire field.
func (s *treeSource) fingerprint(node ast.Expr) string {
	if node == nil {
		return ""
	}
	h := sha256.New()
	seen := make(map[string]bool)
	var visit func(ast.Node)
	visit = func(root ast.Node) {
		io.WriteString(h, printed(root))
		ast.Inspect(root, func(n ast.Node) bool {
			if _, ok := n.(*ast.SelectorExpr); ok {
				return false // package selectors are already present in the printed expression
			}
			id, ok := n.(*ast.Ident)
			if !ok || seen[id.Name] || s.decls[id.Name] == nil {
				return true
			}
			seen[id.Name] = true
			visit(s.decls[id.Name])
			return true
		})
	}
	visit(node)
	return fmt.Sprintf("%x", h.Sum(nil))
}

type signature struct {
	ordinal string // empty for an opaque generated list or entry
	args    string
	result  string
}

func (s *treeSource) ordinal(expr ast.Expr) string {
	if n, ok := numericID(expr); ok || expr == nil {
		return strconv.Itoa(n)
	}
	value, err := types.Eval(token.NewFileSet(), s.constants, token.NoPos, printed(expr))
	if err == nil && value.Value != nil && value.Value.Kind() == constant.Int {
		return value.Value.ExactString()
	}
	return s.fingerprint(expr)
}

func singleReturn(body *ast.BlockStmt) ast.Expr {
	if body != nil && len(body.List) == 1 {
		if ret, ok := body.List[0].(*ast.ReturnStmt); ok && len(ret.Results) == 1 {
			return ret.Results[0]
		}
	}
	return nil
}

// Expand a single returned literal only when the fields that identify its
// persisted slots are passed directly. Keep the fingerprint for factories
// that construct or transform those fields.
func (s *treeSource) declaration(e ast.Expr, kind string) *ast.CompositeLit {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		lit, _ := e.(*ast.CompositeLit)
		return lit
	}
	name, ok := call.Fun.(*ast.Ident)
	if !ok {
		return nil
	}
	fn := s.functions[name.Name]
	if fn == nil || len(fn.Type.Params.List) != len(call.Args) {
		return nil
	}
	lit, ok := singleReturn(fn.Body).(*ast.CompositeLit)
	if !ok || printed(lit.Type) != kind {
		return nil
	}
	values := make(map[string]ast.Expr, len(call.Args))
	for i, param := range fn.Type.Params.List {
		if len(param.Names) != 1 {
			return nil
		}
		values[param.Names[0].Name] = call.Args[i]
	}
	out := &ast.CompositeLit{}
	for _, item := range lit.Elts {
		kv, ok := item.(*ast.KeyValueExpr)
		if !ok {
			return nil
		}
		if kind == "FuncNew" && printed(kv.Key) != "functionId" && printed(kv.Key) != "Overloads" {
			continue
		}
		id, ok := kv.Value.(*ast.Ident)
		if !ok || values[id.Name] == nil {
			return nil
		}
		out.Elts = append(out.Elts, &ast.KeyValueExpr{Key: kv.Key, Value: values[id.Name]})
	}
	return out
}

func (s *treeSource) resultExpr(e ast.Expr) ast.Expr {
	switch fn := e.(type) {
	case *ast.FuncLit:
		if result := singleReturn(fn.Body); result != nil {
			// A direct forwarding closure adds no binding rule. Hash the
			// resolver itself, including its body and dependencies.
			call, ok := result.(*ast.CallExpr)
			if ok && len(call.Args) == 1 && !call.Ellipsis.IsValid() && len(fn.Type.Params.List) == 1 {
				names := fn.Type.Params.List[0].Names
				target, ok := call.Fun.(*ast.Ident)
				input, isID := call.Args[0].(*ast.Ident)
				if ok && isID && len(names) == 1 && input.Name == names[0].Name && s.functions[target.Name] != nil {
					return s.resultExpr(target)
				}
			}
			return result
		}
	case *ast.Ident:
		// Only a resolver with an unnamed input can be substituted here.
		// Keep parameter-dependent named resolvers in the dependency hash.
		decl := s.functions[fn.Name]
		if decl != nil && len(decl.Type.Params.List) == 1 && len(decl.Type.Params.List[0].Names) == 0 {
			if result := singleReturn(decl.Body); result != nil {
				return result
			}
		}
	}
	return e
}

func (s *treeSource) overloads(node ast.Expr) []signature {
	lit, ok := node.(*ast.CompositeLit)
	if !ok {
		if call, ok := node.(*ast.CallExpr); ok {
			if fn, ok := call.Fun.(*ast.Ident); ok && fn.Name == "append" && len(call.Args) >= 2 {
				prefix := s.overloads(call.Args[0])
				for _, tail := range call.Args[1:] {
					prefix = append(prefix, signature{args: s.fingerprint(tail)})
				}
				return prefix
			}
		}
		return []signature{{args: s.fingerprint(node)}}
	}
	calls := make([]signature, 0, len(lit.Elts))
	for _, e := range lit.Elts {
		ov := s.declaration(e, "overload")
		if ov == nil {
			calls = append(calls, signature{args: s.fingerprint(e)})
			continue
		}
		ordinal := s.ordinal(field(ov, "overloadId"))
		ret := s.resultExpr(field(ov, "retType"))
		calls = append(calls, signature{ordinal, s.fingerprint(field(ov, "args")), s.fingerprint(ret)})
	}
	return calls
}

// A released position must still exist. An active development branch can have
// additional, as yet unshipped overloads. An existing divergence is accepted
// only while both definitions still match the recorded comparison points.
func compare(source, head, priorSource, base registry, peer bool) error {
	for _, name := range slices.Sorted(maps.Keys(head.calls)) {
		for i, call := range head.calls[name] {
			if call.ordinal != "" && call.ordinal != strconv.Itoa(i) && call != base.slot(name, i) {
				return fmt.Errorf("%s overload at position %d has ID %s", name, i, call.ordinal)
			}
		}
	}
	var existing []string
	for _, name := range slices.Sorted(maps.Keys(source.byName)) {
		id := source.byName[name]
		if other, ok := head.byID[id]; ok && other != name {
			return fmt.Errorf("ID %d belongs to %s and %s", id, name, other)
		}
		headID, found := head.byName[name]
		if found && headID != id {
			return fmt.Errorf("%s uses IDs %d and %d", name, id, headID)
		}
		if !found {
			if !peer || len(base.calls[name]) != 0 {
				return fmt.Errorf("released function %s (%d) is missing", name, id)
			}
			continue
		}
		for i, before := range source.calls[name] {
			after := head.slot(name, i)
			if before == after {
				continue
			}
			if peer && after == (signature{}) && base.slot(name, i) == (signature{}) {
				continue
			}
			// The identities repaired by #33700 have no accepted exception.
			if id < 562 && (id < 305 || id > 307) && priorSource.slot(name, i) == before && base.slot(name, i) == after {
				existing = append(existing, fmt.Sprintf("%s/%d", name, i))
				continue
			}
			return fmt.Errorf("%s (%d) overload %d changed", name, id, i)
		}
	}
	if len(existing) != 0 {
		_, err := fmt.Fprintf(os.Stdout, "Existing differences (%d): %s\n", len(existing), strings.Join(existing, " "))
		return err
	}
	return nil
}

func (r registry) slot(name string, index int) signature {
	if index < len(r.calls[name]) {
		return r.calls[name][index]
	}
	return signature{}
}

func run(args []string) error {
	flags := flag.NewFlagSet("check-function-registry", flag.ContinueOnError)
	base := flags.String("base", "", "candidate branch before this change (default: candidate parent)")
	releaseBase := flags.String("release-base", "", "reviewed release snapshot for existing differences")
	peerBase := flags.String("peer-base", "", "reviewed peer snapshot for existing differences")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() < 2 || flags.NArg() > 3 {
		return fmt.Errorf("usage: check-function-registry [-base ref] [-release-base ref] [-peer-base ref] <release> <candidate> [peer]")
	}
	release, candidate := flags.Arg(0), flags.Arg(1)
	if *base == "" {
		*base = candidate + "^1"
	}
	if *releaseBase == "" {
		*releaseBase = release
	}
	if *peerBase == "" {
		*peerBase = release
	}
	cache := map[string]registry{}
	for _, ref := range append([]string{*base, *peerBase, *releaseBase}, flags.Args()...) {
		if _, ok := cache[ref]; !ok {
			r, err := loadRegistry(ref)
			if err != nil {
				return fmt.Errorf("load %s: %w", ref, err)
			}
			cache[ref] = r
		}
	}
	for i, source := range append([]string{release}, flags.Args()[2:]...) {
		prior := *releaseBase
		if i != 0 {
			prior = *peerBase
		}
		if _, err := fmt.Fprintf(os.Stdout, "Checking %s -> %s against %s -> %s\n", source, candidate, prior, *base); err != nil {
			return err
		}
		if err := compare(cache[source], cache[candidate], cache[prior], cache[*base], i != 0); err != nil {
			return fmt.Errorf("%s -> %s: %w", source, candidate, err)
		}
	}
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
