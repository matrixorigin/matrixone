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

package native

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/xcall"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/xcall/registry"
)

func init() {
	registry.Register(Runtime{language: udf.LanguageC})
	registry.Register(Runtime{language: udf.LanguageLib})
}

// Runtime is the runtime of LANGUAGE C or LANGUAGE LIB functions.
type Runtime struct {
	language string
}

var (
	_ registry.Runtime = Runtime{}
	_ registry.Hinted  = Runtime{}
)

func (r Runtime) Language() string { return r.language }

// Enabled returns why C and LIB functions cannot run in this process, or
// nil.
func Enabled() error {
	if !xcall.Settings().Enabled {
		return moerr.NewNotSupportedNoCtx("C and LIB functions are disabled ([xcall] c-udf = false)")
	}
	return nil
}

func (r Runtime) Validate(ctx context.Context, def registry.Definition) error {
	body, err := DecodeBody(r.language, def.Body)
	if err != nil {
		return err
	}
	if err := CheckTypes(r.language, body.Vector(), def.ArgTypes, def.ReturnTypes); err != nil {
		return err
	}
	if err := Enabled(); err != nil {
		return err
	}
	// build once, as the first call will: a C body compiles, a LIB handler
	// resolves
	p := vectorPattern
	if !body.Vector() {
		p = 0 // every argument FLAT
	}
	code, _, err := build(r.language, body, def, p)
	if err != nil {
		return err
	}
	code.Free()
	return nil
}

func (r Runtime) Fingerprint(body, argTypes, returnType string) (string, error) {
	return Fingerprint(r.language, body, argTypes, returnType)
}

// Hints: a SCALAR wrapper answers the NULL rows of a RETURNS NULL ON NULL
// INPUT function itself, and a single fixed-size result is read in place.
func (r Runtime) Hints(def registry.Definition) registry.Hints {
	body, err := DecodeBody(r.language, def.Body)
	if err != nil {
		return registry.Hints{}
	}
	return registry.Hints{
		NullRows: !body.Vector(),
		Output:   len(def.ReturnTypes) == 1 && !def.ReturnTypes[0].IsVarlen(),
	}
}

func (r Runtime) Bind(ctx context.Context, def registry.Definition) (registry.Callable, error) {
	body, err := DecodeBody(r.language, def.Body)
	if err != nil {
		return nil, err
	}
	if err := CheckTypes(r.language, body.Vector(), def.ArgTypes, def.ReturnTypes); err != nil {
		return nil, err
	}
	if err := Enabled(); err != nil {
		return nil, err
	}
	c := &callable{language: r.language, body: body, def: def, key: definitionKey(def)}
	if body.Vector() && r.language == udf.LanguageLib {
		// a VECTOR LIB handler is the library's own XCall function: resolve
		// it now, through the cache, so a missing one fails the bind
		if err := c.function(); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// definitionKey is the digest a definition's units are cached under.
func definitionKey(def registry.Definition) string {
	h := sha256.New()
	h.Write([]byte(def.Language))
	h.Write([]byte{0})
	h.Write([]byte(def.Body))
	for _, ts := range [][]types.Type{def.ArgTypes, def.ReturnTypes} {
		h.Write([]byte{0})
		for _, t := range ts {
			h.Write([]byte(t.DescString()))
			h.Write([]byte{1})
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// build compiles (or, for a VECTOR LIB function, resolves) the code of body
// for argument pattern p. The unit is zero when nothing was compiled.
func build(language string, body Body, def registry.Definition, p pattern) (xcall.Unit, xcall.Func, error) {
	l := label(language)
	var lib uintptr
	if language == udf.LanguageLib {
		path, err := ResolveLibrary(body.Source)
		if err != nil {
			return xcall.Unit{}, xcall.Func{}, err
		}
		if lib, err = xcall.OpenLibrary(path); err != nil {
			return xcall.Unit{}, xcall.Func{}, err
		}
		if xcall.LibrarySymbol(lib, body.Handler) == 0 {
			return xcall.Unit{}, xcall.Func{}, moerr.NewInvalidInputNoCtxf("library %s has no function %s", body.Source, body.Handler)
		}
		if body.Vector() {
			return xcall.Unit{}, xcall.NewFunc(body.Handler, xcall.LibrarySymbol(lib, body.Handler),
				xcall.LibrarySymbol(lib, body.Handler+"_init"), xcall.LibrarySymbol(lib, body.Handler+"_free")), nil
		}
	}

	var src string
	var syms []xcall.Symbol
	switch {
	case body.Vector():
		src = body.Source + vectorPrototype(body.Handler)
	case language == udf.LanguageLib:
		src = scalarWrapper(handlerAlias, body.Strict(), def.ArgTypes, def.ReturnTypes[0], p)
		syms = []xcall.Symbol{{Name: handlerAlias, Addr: xcall.LibrarySymbol(lib, body.Handler)}}
	default:
		src = body.Source + scalarWrapper(body.Handler, body.Strict(), def.ArgTypes, def.ReturnTypes[0], p)
	}
	code, err := xcall.Compile(src, syms)
	if err != nil {
		var ce *xcall.CompileError
		if errors.As(err, &ce) {
			return xcall.Unit{}, xcall.Func{}, moerr.NewInvalidInputNoCtxf("%s function %s does not compile:\n%s", l, body.Handler, ce.Message)
		}
		return xcall.Unit{}, xcall.Func{}, err
	}
	entry, init, free := wrapperName, uintptr(0), uintptr(0)
	if body.Vector() {
		entry = body.Handler
		init, free = code.Symbol(body.Handler+"_init"), code.Symbol(body.Handler+"_free")
	}
	fn := code.Symbol(entry)
	if fn == 0 {
		code.Free()
		return xcall.Unit{}, xcall.Func{}, moerr.NewInvalidInputNoCtxf("%s function %s does not define %s", l, body.Handler, entry)
	}
	return code, xcall.NewFunc(body.Handler, fn, init, free), nil
}

// ResolveLibrary returns the file of a LIB function's library: path, under
// [xcall] c-lib-dir, symbolic links followed, which must stay under it.
func ResolveLibrary(path string) (string, error) {
	dir := xcall.Settings().LibDir
	if dir == "" {
		return "", moerr.NewNotSupportedNoCtx("LANGUAGE LIB needs [xcall] c-lib-dir")
	}
	if filepath.IsAbs(path) {
		return "", moerr.NewInvalidInputNoCtxf("library path %s must be relative to c-lib-dir", path)
	}
	root, err := filepath.EvalSymlinks(dir)
	if err == nil {
		root, err = filepath.Abs(root)
	}
	if err != nil {
		return "", moerr.NewInvalidInputNoCtxf("c-lib-dir %s: %v", dir, err)
	}
	full, err := filepath.EvalSymlinks(filepath.Join(root, path))
	if err != nil {
		return "", moerr.NewInvalidInputNoCtxf("library %s is not in c-lib-dir", path)
	}
	if rel, err := filepath.Rel(root, full); err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", moerr.NewInvalidInputNoCtxf("library %s is not in c-lib-dir", path)
	}
	return full, nil
}

// callable is a bound C or LIB function: one XCall instance, called through
// the wrapper of each argument pattern it meets (SCALAR) or the handler
// itself (VECTOR).
type callable struct {
	language string
	body     Body
	def      registry.Definition
	key      string
	// fn is the function of pattern p, bound once one was called.
	fn    xcall.Func
	p     pattern
	bound bool
	// units are the units the instance holds, by pattern.
	units map[pattern]*unit
	nat   xcall.Native
	in    []xcall.Vector
	views []vector.NativeView
	out   []xcall.Vector
	// results are read-only views of out.
	results []vector.Vector
}

var (
	_ registry.Callable  = (*callable)(nil)
	_ registry.Outputter = (*callable)(nil)
)

// function binds the function of the pattern of c.in.
func (c *callable) function() error {
	p := vectorPattern
	if !c.body.Vector() {
		p = patternOf(c.in)
	}
	if c.bound && p == c.p {
		return nil
	}
	u, ok := c.units[p]
	if !ok {
		var err error
		u, err = units.acquire(unitKey{def: c.key, p: p}, func() (xcall.Unit, xcall.Func, error) {
			return build(c.language, c.body, c.def, p)
		})
		if err != nil {
			return err
		}
		if c.units == nil {
			c.units = make(map[pattern]*unit, 1)
		}
		c.units[p] = u
	}
	c.fn, c.p, c.bound = u.fn, p, true
	return nil
}

// run calls the function over rows rows of in into c.out.
func (c *callable) run(ctx context.Context, in []*vector.Vector, rows int) error {
	if c.in == nil {
		c.in = make([]xcall.Vector, len(in))
		c.views = make([]vector.NativeView, len(in))
		c.out = make([]xcall.Vector, len(c.def.ReturnTypes))
		c.results = make([]vector.Vector, len(c.def.ReturnTypes))
	}
	if len(in) != len(c.in) {
		return moerr.NewInternalErrorNoCtxf("%s function %s: %d arguments, want %d", label(c.language), c.body.Handler, len(in), len(c.in))
	}
	for i, v := range in {
		c.views[i] = c.in[i].SetInput(v)
	}
	for i := range c.out {
		c.out[i].SetOutput(c.def.ReturnTypes[i], rows)
		// a handler that does not begin an output leaves it empty
		c.out[i].DataLen, c.out[i].AreaLen, c.out[i].NullsLen = 0, 0, 0
	}
	err := c.function()
	if err == nil {
		c.nat.SetFunc(c.fn)
		err = c.nat.Call(ctx, c.in, c.out)
	}
	runtime.KeepAlive(in)
	clear(c.views)
	return err
}

// result makes c.results[i] a view of output i, checked.
func (c *callable) result(i, rows int) (*vector.Vector, error) {
	words, nbits := c.out[i].NullWords()
	w := &c.results[i]
	typ := c.def.ReturnTypes[i]
	if err := vector.ReferenceInto(w, typ, rows, c.out[i].DataBytes(), c.out[i].AreaBytes(), words, nbits); err != nil {
		return nil, moerr.NewInvalidInputNoCtxf("%s function %s returned a malformed result: %v", label(c.language), c.body.Handler, err)
	}
	if typ.IsVarlen() {
		area := c.out[i].AreaBytes()
		for row, v := range vector.MustFixedColNoTypeCheck[types.Varlena](w) {
			if v.IsSmall() || w.IsNull(uint64(row)) {
				continue
			}
			if off, n := v.OffsetLen(); uint64(off)+uint64(n) > uint64(len(area)) {
				return nil, moerr.NewInvalidInputNoCtxf("%s function %s returned a malformed string at row %d", label(c.language), c.body.Handler, row)
			}
		}
	}
	return w, nil
}

func (c *callable) Call(ctx context.Context, in []*vector.Vector, rows int, out []vector.FunctionResultWrapper) error {
	if err := c.run(ctx, in, rows); err != nil {
		return err
	}
	for i, r := range out {
		if r == nil {
			continue
		}
		v, err := c.result(i, rows)
		if err != nil {
			return err
		}
		if err := r.AppendVector(v, rows); err != nil {
			return err
		}
	}
	return nil
}

func (c *callable) Output(ctx context.Context, in []*vector.Vector, rows int) (*vector.Vector, error) {
	if err := c.run(ctx, in, rows); err != nil {
		return nil, err
	}
	return c.result(0, rows)
}

// Reset ends the statement: the instance is closed (a VECTOR handler's
// _free hook runs); the units and output buffers are kept.
func (c *callable) Reset() {
	c.nat.Reset()
	clear(c.results)
}

// Free closes the instance, then lets go of its units.
func (c *callable) Free() {
	c.nat.Free()
	clear(c.results)
	for _, u := range c.units {
		units.release(u)
	}
	c.units = nil
	c.bound = false
}

func (c *callable) RetainedBytes() uint64 {
	return c.nat.RetainedBytes()
}
