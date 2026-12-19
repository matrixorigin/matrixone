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
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/xcall"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/xcall/registry"
	"github.com/stretchr/testify/require"
)

// setup loads the source tree's SDK and makes its directory c-lib-dir: the
// SDK doubles as the test library (cgo/xcall/xcall_test_kernels.c).
func setup(t testing.TB) {
	t.Helper()
	require.NoError(t, xcall.Load(xcall.SourceTreeSDKPath()), "build the SDK with make")
	require.NoError(t, xcall.JitAvailable(), "build thirdparties (libtcc) and the SDK")
	s := xcall.Settings()
	t.Cleanup(func() { xcall.SetSettings(s) })
	s.Enabled = true
	s.LibDir = filepath.Dir(xcall.SourceTreeSDKPath())
	xcall.SetSettings(s)
}

func sdkLib() string { return filepath.Base(xcall.SourceTreeSDKPath()) }

func typ(t types.T) types.Type { return t.ToType() }

// definition is a definition of language with body b.
func definition(t testing.TB, language string, b Body, args []types.Type, rets ...types.Type) registry.Definition {
	t.Helper()
	raw, err := EncodeBody(language, b)
	require.NoError(t, err)
	return registry.Definition{Language: language, Body: raw, ArgTypes: args, ReturnTypes: rets}
}

func bind(t testing.TB, def registry.Definition) registry.Callable {
	t.Helper()
	r, ok := registry.Lookup(def.Language)
	require.True(t, ok)
	require.NoError(t, r.Validate(context.Background(), def))
	c, err := r.Bind(context.Background(), def)
	require.NoError(t, err)
	t.Cleanup(c.Free)
	return c
}

func int64s(t testing.TB, mp *mpool.MPool, vals []int64, nulls ...int) *vector.Vector {
	v := vector.NewVec(types.T_int64.ToType(), mp)
	isNull := map[int]bool{}
	for _, n := range nulls {
		isNull[n] = true
	}
	for i, x := range vals {
		require.NoError(t, vector.AppendFixed(v, x, isNull[i], mp))
	}
	return v
}

// call runs c over in into a fresh result of type rt and returns it.
func call(t testing.TB, mp *mpool.MPool, c registry.Callable, rt types.Type, rows int, in ...*vector.Vector) *vector.Vector {
	t.Helper()
	res := vector.NewFunctionResultWrapper(rt, mp)
	require.NoError(t, res.PreExtendAndReset(rows))
	require.NoError(t, c.Call(context.Background(), in, rows, []vector.FunctionResultWrapper{res}))
	return res.GetResultVector()
}

// values reads an int64 result, -1 for NULL.
func values(v *vector.Vector) []int64 {
	out := make([]int64, v.Length())
	col := vector.MustFixedColNoTypeCheck[int64](v)
	for i := range out {
		if v.IsNull(uint64(i)) {
			out[i] = -1
		} else {
			out[i] = col[i]
		}
	}
	return out
}

const addStrict = `int64_t add(int64_t a, int64_t b) { return a + b; }`

const addNulls = `int64_t add(int64_t a, bool a_null, int64_t b, bool b_null, bool *r_null) {
	if (a_null && b_null) { *r_null = true; return 0; }
	return a + b; /* a NULL argument reads 0 */
}`

func TestScalarCStrictAndNulls(t *testing.T) {
	setup(t)
	mp := mpool.MustNewZero()
	i64 := typ(types.T_int64)
	a := int64s(t, mp, []int64{1, 2, 3, 4}, 1, 3)
	b := int64s(t, mp, []int64{10, 20, 30, 40}, 2, 3)

	strict := NewBody(udf.LanguageC, "add", addStrict)
	strict.NullPolicy = udf.NullReturnNull
	c := bind(t, definition(t, udf.LanguageC, strict, []types.Type{i64, i64}, i64))
	require.Equal(t, []int64{11, -1, -1, -1}, values(call(t, mp, c, i64, 4, a, b)))

	c = bind(t, definition(t, udf.LanguageC, NewBody(udf.LanguageC, "add", addNulls), []types.Type{i64, i64}, i64))
	require.Equal(t, []int64{11, 20, 3, -1}, values(call(t, mp, c, i64, 4, a, b)))
}

// TestScalarBlocks crosses the wrapper's 64-row blocks with and without
// NULLs.
func TestScalarBlocks(t *testing.T) {
	setup(t)
	mp := mpool.MustNewZero()
	i64 := typ(types.T_int64)
	const n = 200
	vals := make([]int64, n)
	for i := range vals {
		vals[i] = int64(i)
	}
	body := NewBody(udf.LanguageC, "add", addStrict)
	body.NullPolicy = udf.NullReturnNull
	c := bind(t, definition(t, udf.LanguageC, body, []types.Type{i64, i64}, i64))
	got := values(call(t, mp, c, i64, n, int64s(t, mp, vals), int64s(t, mp, vals, 63, 64, 199)))
	for i, x := range got {
		if i == 63 || i == 64 || i == 199 {
			require.Equal(t, int64(-1), x, i)
		} else {
			require.Equal(t, int64(2*i), x, i)
		}
	}
}

// TestScalarClasses calls one function on FLAT, CONST and DICT arguments:
// one unit per class pattern, one context across them.
func TestScalarClasses(t *testing.T) {
	setup(t)
	mp := mpool.MustNewZero()
	i64 := typ(types.T_int64)
	const n = 400
	flatVals := make([]int64, n)
	for i := range flatVals {
		flatVals[i] = int64(i % 3)
	}
	flat := int64s(t, mp, flatVals, 7)
	dict := vector.NewVec(i64, mp)
	encoded, err := vector.EncodeDict(dict, flat, mp)
	require.NoError(t, err)
	require.True(t, encoded)
	five, err := vector.NewConstFixed(i64, int64(5), n, mp)
	require.NoError(t, err)
	null := vector.NewConstNull(i64, n, mp)

	// Handlers r and c0 and macros named like the wrapper's own names, had
	// they no xc__ prefix: no pattern may break them.
	var macros strings.Builder
	for _, m := range []string{"n", "e", "o", "m", "i", "rc", "rn", "in", "out", "ctx", "nin", "nout", "v0", "w0", "k0", "e0", "m0", "n1", "a0", "c1", "cn1"} {
		macros.WriteString("#define " + m + " !\n")
	}
	for _, c := range []struct {
		handler string
		strict  bool
	}{{"add", true}, {"add", false}, {"r", false}, {"c0", true}} {
		handler, strict := c.handler, c.strict
		src := addNulls
		if strict {
			src = addStrict
		}
		src = strings.Replace(src, "add(", handler+"(", 1)
		if handler != "add" {
			src = strings.ReplaceAll(src, "a_null", "an")
			src = strings.ReplaceAll(src, "b_null", "bn")
			src = strings.ReplaceAll(src, "r_null", "rnull")
			src = macros.String() + src
		}
		body := NewBody(udf.LanguageC, handler, src)
		if strict {
			body.NullPolicy = udf.NullReturnNull
		}
		c := bind(t, definition(t, udf.LanguageC, body, []types.Type{i64, i64}, i64)).(*callable)
		// value is row i of an argument, -1 for NULL
		value := func(v *vector.Vector, i int) int64 {
			switch {
			case v == null:
				return -1
			case v == five:
				return 5
			case i == 7:
				return -1
			}
			return flatVals[i]
		}
		for _, args := range [][2]*vector.Vector{{flat, five}, {dict, five}, {five, dict}, {dict, flat}, {flat, null}} {
			got := values(call(t, mp, c, i64, n, args[0], args[1]))
			for i, x := range got {
				l, r := value(args[0], i), value(args[1], i)
				want := l + r
				switch {
				case l < 0 && r < 0 || strict && (l < 0 || r < 0):
					want = -1
				case l < 0:
					want = r
				case r < 0:
					want = l
				}
				require.Equal(t, want, x, "row %d handler %s strict %v", i, handler, strict)
			}
		}
		require.Len(t, c.units, 4) // a CONST NULL is a CONST
	}
}

// TestScalarTypes runs every SCALAR type through an identity function.
func TestScalarTypes(t *testing.T) {
	setup(t)
	mp := mpool.MustNewZero()
	for oid, ct := range scalarCTypes {
		tt := typ(oid)
		body := NewBody(udf.LanguageC, "id", ct+" id("+ct+" x) { return x; }")
		body.NullPolicy = udf.NullReturnNull
		c := bind(t, definition(t, udf.LanguageC, body, []types.Type{tt}, tt))
		in := vector.NewVec(tt, mp)
		for i := 0; i < 3; i++ {
			require.NoError(t, vector.AppendAny(in, oneOf(oid, i), i == 1, mp))
		}
		got := call(t, mp, c, tt, 3, in)
		require.True(t, got.IsNull(1), oid.String())
		for _, i := range []int{0, 2} {
			require.Equal(t, oneOf(oid, i), vector.GetAny(got, i, true), oid.String())
		}
	}
}

// oneOf is value i of a type, each one that type's extreme.
func oneOf(t types.T, i int) any {
	// typeswitch:partial the SCALAR types only.
	switch t {
	case types.T_bool:
		return i == 0
	case types.T_int8:
		return []int8{-128, 0, 127}[i]
	case types.T_int16:
		return []int16{-32768, 0, 32767}[i]
	case types.T_int32:
		return []int32{-1 << 31, 0, 1<<31 - 1}[i]
	case types.T_int64:
		return []int64{-1 << 63, 0, 1<<63 - 1}[i]
	case types.T_uint8:
		return []uint8{0, 1, 255}[i]
	case types.T_uint16:
		return []uint16{0, 1, 65535}[i]
	case types.T_uint32:
		return []uint32{0, 1, 1<<32 - 1}[i]
	case types.T_uint64:
		return []uint64{0, 1, 1<<64 - 1}[i]
	case types.T_float32:
		return []float32{-1.5, 0, 3.25e30}[i]
	case types.T_float64:
		return []float64{-1.5e300, 0, 2.5}[i]
	}
	panic(t.String())
}

func TestScalarLib(t *testing.T) {
	setup(t)
	mp := mpool.MustNewZero()
	i64 := typ(types.T_int64)
	a := int64s(t, mp, []int64{1, 2, 3}, 1, 2)
	b := int64s(t, mp, []int64{10, 20, 30}, 2)

	strict := NewBody(udf.LanguageLib, "xc_test_add_i64", sdkLib())
	strict.NullPolicy = udf.NullReturnNull
	c := bind(t, definition(t, udf.LanguageLib, strict, []types.Type{i64, i64}, i64))
	require.Equal(t, []int64{11, -1, -1}, values(call(t, mp, c, i64, 3, a, b)))

	c = bind(t, definition(t, udf.LanguageLib, NewBody(udf.LanguageLib, "xc_test_add_i64_nulls", sdkLib()), []types.Type{i64, i64}, i64))
	require.Equal(t, []int64{11, 20, -1}, values(call(t, mp, c, i64, 3, a, b)))
}

// vectorSource is a VECTOR handler that sees NULLs, fails on a negative
// value with a message, and returns in its second output how many instances
// were freed before it: its hooks run once per instance.
const vectorSource = `
static int64_t frees;
int32_t twice_init(XCContext *ctx) { ctx->user = malloc(1); return ctx->user ? XC_OK : XC_ERR_NOMEM; }
void twice_free(XCContext *ctx) { free(ctx->user); frees++; }
int32_t twice(XCContext *ctx, XCVector *in, int32_t nin, XCVector *out, int32_t nout) {
	if (nin != 1 || nout != 2) return XC_ERR_NARGS;
	int32_t rc;
	if ((rc = xc_out_begin(&out[0])) || (rc = xc_out_begin(&out[1]))) return rc;
	for (int64_t i = 0; i < out[0].length; i++) {
		*(int64_t *)xc_out_fixed(&out[1], i) = frees;
		if (xc_is_null(&in[0], i)) {
			*(int64_t *)xc_out_fixed(&out[0], i) = 0;
			if ((rc = xc_out_set_null(&out[0], i))) return rc;
			continue;
		}
		int64_t x = XC_FIXED(int64_t, &in[0], i);
		if (x < 0) { xc_ctx_error(ctx, "negative value %lld at row %lld", (long long)x, (long long)i); return XC_ERR_TYPE; }
		*(int64_t *)xc_out_fixed(&out[0], i) = 2 * x;
	}
	return XC_OK;
}
`

func TestVectorC(t *testing.T) {
	setup(t)
	mp := mpool.MustNewZero()
	i64 := typ(types.T_int64)
	body := NewBody(udf.LanguageC, "twice", vectorSource)
	body.Mode = udf.ModeVector
	body.Returns = []udf.ReturnValue{udf.NewReturnValue("v", i64), udf.NewReturnValue("frees", i64)}
	c := bind(t, definition(t, udf.LanguageC, body, []types.Type{i64}, i64, i64))

	run := func(in *vector.Vector) ([]int64, []int64, error) {
		r0, r1 := vector.NewFunctionResultWrapper(i64, mp), vector.NewFunctionResultWrapper(i64, mp)
		require.NoError(t, r0.PreExtendAndReset(in.Length()))
		require.NoError(t, r1.PreExtendAndReset(in.Length()))
		err := c.Call(context.Background(), []*vector.Vector{in}, in.Length(), []vector.FunctionResultWrapper{r0, r1})
		if err != nil {
			return nil, nil, err
		}
		return values(r0.GetResultVector()), values(r1.GetResultVector()), nil
	}
	v, frees, err := run(int64s(t, mp, []int64{1, 2, 3}, 1))
	require.NoError(t, err)
	require.Equal(t, []int64{2, -1, 6}, v)
	base := frees[0]

	_, _, err = run(int64s(t, mp, []int64{1, -4}))
	require.ErrorContains(t, err, "negative value -4 at row 1")

	// a reset ends the instance: its _free runs, and the next call opens
	// another
	c.Reset()
	_, frees, err = run(int64s(t, mp, []int64{1}))
	require.NoError(t, err)
	require.Equal(t, base+1, frees[0])

	// Output reads the first value in place
	out, err := c.(registry.Outputter).Output(context.Background(), []*vector.Vector{int64s(t, mp, []int64{5})}, 1)
	require.NoError(t, err)
	require.Equal(t, []int64{10}, values(out))
}

func TestVectorLib(t *testing.T) {
	setup(t)
	mp := mpool.MustNewZero()
	i64 := typ(types.T_int64)
	body := NewBody(udf.LanguageLib, "XCall_test_calls", sdkLib())
	body.Mode = udf.ModeVector
	c := bind(t, definition(t, udf.LanguageLib, body, []types.Type{i64}, i64))
	in := int64s(t, mp, []int64{0, 0})
	// bind resolved the handler once, into the one unit the calls use
	require.Len(t, c.(*callable).units, 1)
	require.Equal(t, vectorPattern, c.(*callable).p)
	require.Equal(t, []int64{1, 1}, values(call(t, mp, c, i64, 2, in)))
	require.Equal(t, []int64{2, 2}, values(call(t, mp, c, i64, 2, in)))
	require.Len(t, c.(*callable).units, 1)
	c.Reset() // a new instance counts from 1 again: its _init ran
	require.Equal(t, []int64{1, 1}, values(call(t, mp, c, i64, 2, in)))

	// the cancel flag reaches the handler
	body = NewBody(udf.LanguageLib, "XCall_test_wait_cancel", sdkLib())
	body.Mode = udf.ModeVector
	c = bind(t, definition(t, udf.LanguageLib, body, []types.Type{i64}, i64))
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	res := vector.NewFunctionResultWrapper(i64, mp)
	require.NoError(t, res.PreExtendAndReset(2))
	err := c.Call(ctx, []*vector.Vector{in}, 2, []vector.FunctionResultWrapper{res})
	require.ErrorIs(t, err, context.Canceled)
}

func TestCreateErrors(t *testing.T) {
	setup(t)
	i64 := typ(types.T_int64)
	validate := func(language string, b Body, args []types.Type, rets ...types.Type) error {
		raw, err := EncodeBody(language, b)
		if err != nil {
			return err
		}
		r, _ := registry.Lookup(language)
		return r.Validate(context.Background(), registry.Definition{Language: language, Body: raw, ArgTypes: args, ReturnTypes: rets})
	}
	strict := func(b Body) Body { b.NullPolicy = udf.NullReturnNull; return b }
	vec := func(b Body) Body { b.Mode = udf.ModeVector; return b }
	two := []types.Type{i64, i64}

	// a compile error, with its text and line
	require.ErrorContains(t, validate(udf.LanguageC, strict(NewBody(udf.LanguageC, "add", "int64_t add(int64_t a, int64_t b) {\n  return a + c;\n}")), two, i64), "<source>:2: error: 'c' undeclared")
	// a handler whose signature does not match the mode
	require.ErrorContains(t, validate(udf.LanguageC, NewBody(udf.LanguageC, "add", addStrict), two, i64), "does not compile")
	require.ErrorContains(t, validate(udf.LanguageC, strict(NewBody(udf.LanguageC, "add", addStrict)), []types.Type{i64}, i64), "does not compile")
	require.ErrorContains(t, validate(udf.LanguageC, vec(NewBody(udf.LanguageC, "add", addStrict)), two, i64), "does not compile")
	// a handler that is not there
	require.ErrorContains(t, validate(udf.LanguageC, vec(NewBody(udf.LanguageC, "add", "int x;")), two, i64), "does not define add")
	require.ErrorContains(t, validate(udf.LanguageLib, NewBody(udf.LanguageLib, "no_such_fn", sdkLib()), two, i64), "has no function no_such_fn")
	// libraries outside c-lib-dir, or missing
	require.ErrorContains(t, validate(udf.LanguageLib, NewBody(udf.LanguageLib, "f", "../.gitignore"), two, i64), "not in c-lib-dir")
	require.ErrorContains(t, validate(udf.LanguageLib, NewBody(udf.LanguageLib, "f", "/lib/libc.so.6"), two, i64), "relative to c-lib-dir")
	require.ErrorContains(t, validate(udf.LanguageLib, NewBody(udf.LanguageLib, "f", "missing.so"), two, i64), "not in c-lib-dir")
	outside := filepath.Join(t.TempDir(), "outside.so")
	require.NoError(t, os.WriteFile(outside, nil, 0o644))
	link := filepath.Join(t.TempDir(), "outside.so")
	require.NoError(t, os.Symlink(outside, link))
	s := xcall.Settings()
	s.LibDir = filepath.Dir(link)
	xcall.SetSettings(s)
	require.ErrorContains(t, validate(udf.LanguageLib, NewBody(udf.LanguageLib, "f", "outside.so"), two, i64), "not in c-lib-dir")
	s.LibDir = ""
	xcall.SetSettings(s)
	require.ErrorContains(t, validate(udf.LanguageLib, NewBody(udf.LanguageLib, "f", "x.so"), two, i64), "needs [xcall] c-lib-dir")
	// types and modes
	require.ErrorContains(t, validate(udf.LanguageC, NewBody(udf.LanguageC, "f", "x"), []types.Type{typ(types.T_varchar)}, i64), "argument 1 of type VARCHAR")
	require.ErrorContains(t, validate(udf.LanguageC, NewBody(udf.LanguageC, "f", "x"), two, i64, i64), "needs MODE VECTOR")
	require.ErrorContains(t, validate(udf.LanguageC, NewBody(udf.LanguageC, "xc__f", "x"), two, i64), "reserved prefix")
	// the c-udf gate
	s.Enabled = false
	xcall.SetSettings(s)
	require.ErrorContains(t, validate(udf.LanguageC, strict(NewBody(udf.LanguageC, "add", addStrict)), two, i64), "c-udf = false")
}

func TestCache(t *testing.T) {
	setup(t)
	var builds int
	var mu sync.Mutex
	idle, max := time.Hour, 2
	c := newUnitCache(func() (time.Duration, int) { return idle, max })
	build := func() (xcall.Unit, xcall.Func, error) {
		mu.Lock()
		builds++
		mu.Unlock()
		time.Sleep(10 * time.Millisecond)
		code, err := xcall.Compile("int f(void) { return 1; }", nil)
		return code, xcall.Func{}, err
	}

	// single flight: eight acquires, one build
	var wg sync.WaitGroup
	got := make([]*unit, 8)
	for i := range got {
		wg.Add(1)
		go func() {
			defer wg.Done()
			u, err := c.acquire(unitKey{def: "a"}, build)
			require.NoError(t, err)
			got[i] = u
		}()
	}
	wg.Wait()
	require.Equal(t, 1, builds)
	for _, u := range got {
		require.Same(t, got[0], u)
	}
	// a unit in use is never evicted
	for _, u := range got[1:] {
		c.release(u)
	}
	for _, k := range []string{"b", "c", "d"} {
		u, err := c.acquire(unitKey{def: k}, build)
		require.NoError(t, err)
		c.release(u)
	}
	held, idleUnits := c.stats()
	require.Equal(t, 3, held) // a (in use) and the two most recent idle ones
	require.Equal(t, 2, idleUnits)
	c.release(got[0])
	held, _ = c.stats()
	require.Equal(t, 2, held) // a is now the most recent; b went

	// a failed build is not kept
	_, err := c.acquire(unitKey{def: "bad"}, func() (xcall.Unit, xcall.Func, error) {
		code, err := xcall.Compile("syntax error", nil)
		return code, xcall.Func{}, err
	})
	require.Error(t, err)
	held, _ = c.stats()
	require.Equal(t, 2, held)

	// idle units go after jit-cache-idle
	idle = 20 * time.Millisecond
	c = newUnitCache(func() (time.Duration, int) { return idle, max })
	u, err := c.acquire(unitKey{def: "e"}, build)
	require.NoError(t, err)
	c.release(u)
	require.Eventually(t, func() bool { held, _ := c.stats(); return held == 0 }, 5*time.Second, 10*time.Millisecond)
}

// TestUnitsShared: two instances of a definition share its unit.
func TestUnitsShared(t *testing.T) {
	setup(t)
	mp := mpool.MustNewZero()
	i64 := typ(types.T_int64)
	body := NewBody(udf.LanguageC, "add", addStrict)
	body.NullPolicy = udf.NullReturnNull
	def := definition(t, udf.LanguageC, body, []types.Type{i64, i64}, i64)
	c1, c2 := bind(t, def).(*callable), bind(t, def).(*callable)
	a := int64s(t, mp, []int64{1})
	call(t, mp, c1, i64, 1, a, a)
	call(t, mp, c2, i64, 1, a, a)
	require.Same(t, c1.units[0], c2.units[0])
	require.Equal(t, 2, c1.units[0].refs)
}

func TestBodyAndFingerprint(t *testing.T) {
	body := NewBody(udf.LanguageC, "add", addStrict)
	raw, err := EncodeBody(udf.LanguageC, body)
	require.NoError(t, err)
	require.NotContains(t, raw, "mode")
	require.NotContains(t, raw, "null_policy")
	fc, err := Fingerprint(udf.LanguageC, raw, "[]", "BIGINT")
	require.NoError(t, err)
	body.NullPolicy = udf.NullReturnNull
	strict, err := EncodeBody(udf.LanguageC, body)
	require.NoError(t, err)
	fs, err := Fingerprint(udf.LanguageC, strict, "[]", "BIGINT")
	require.NoError(t, err)
	require.NotEqual(t, fc, fs)
	fl, err := Fingerprint(udf.LanguageLib, raw, "[]", "BIGINT")
	require.NoError(t, err)
	require.NotEqual(t, fc, fl) // a domain per language
	_, err = DecodeBody(udf.LanguageC, `{"definition_schema_version":1,"handler":"add","source":"x","extra":1}`)
	require.Error(t, err)

	// A single value's declared type, in full.
	vec := udf.NewReturnValue("", types.New(types.T_array_float32, 3, 0))
	body = NewBody(udf.LanguageC, "vd", addStrict)
	body.Mode, body.Return = udf.ModeVector, &vec
	raw, err = EncodeBody(udf.LanguageC, body)
	require.NoError(t, err)
	decoded, err := DecodeBody(udf.LanguageC, raw)
	require.NoError(t, err)
	typ, ok := decoded.ReturnType()
	require.True(t, ok)
	require.Equal(t, types.New(types.T_array_float32, 3, 0), typ)
	// not with RETURNS (...), not named, not a type SCALAR cannot return
	body.Returns = []udf.ReturnValue{udf.NewReturnValue("", types.T_int64.ToType()), udf.NewReturnValue("", types.T_int64.ToType())}
	_, err = EncodeBody(udf.LanguageC, body)
	require.Error(t, err)
	body.Returns, body.Mode = nil, ""
	_, err = EncodeBody(udf.LanguageC, body)
	require.Error(t, err)
	named := udf.NewReturnValue("v", types.T_int64.ToType())
	body.Return = &named
	_, err = EncodeBody(udf.LanguageC, body)
	require.Error(t, err)
}

// TestHeaders: a C function sees the shipped headers (xcall_include beside
// the SDK) and no other, and every function they declare links.
func TestHeaders(t *testing.T) {
	setup(t)
	u, err := xcall.Compile(`#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>
#include <limits.h>
#include <string.h>
#include <stdlib.h>
#include <math.h>
#include "xcall_sdk.h"
#include <xcall_c.h>
int64_t f(int64_t a) { return a < INT_MAX ? a + (int64_t)strlen("ab") : INT64_MAX; }`, nil)
	require.NoError(t, err)
	require.NotZero(t, u.Symbol("f"))
	u.Free()

	_, err = xcall.Compile("#include <stdio.h>\nint f(void) { return 0; }", nil)
	require.ErrorContains(t, err, "stdio.h")
	// no file outside the include paths, no library or option from the source
	valid := filepath.Join(t.TempDir(), "valid.h")
	require.NoError(t, os.WriteFile(valid, []byte("int g;\n"), 0o644))
	for src, want := range map[string]string{
		`#include "` + valid + `"`:                "not found",
		`#include <../xcall_include/xcall_sdk.h>`: "not found",
		`#include "runtime_test.go"`:              "not found",
		`#pragma comment(lib, "m")`:               "#pragma comment is not supported",
		`#pragma comment(option, "-I/")`:          "#pragma comment is not supported",
	} {
		_, err = xcall.Compile(src+"\nint f(void) { return 0; }", nil)
		require.ErrorContains(t, err, want, src)
	}

	jit := filepath.Join(filepath.Dir(xcall.SourceTreeSDKPath()), "xcall_include", "jit")
	decl := regexp.MustCompile(`(?m)^[a-z ]+[ *]([a-z0-9_]+)\(`)
	var src strings.Builder
	src.WriteString("void *all[] = {\n")
	n := 0
	for _, h := range []string{"string.h", "stdlib.h", "math.h"} {
		text, err := os.ReadFile(filepath.Join(jit, h))
		require.NoError(t, err)
		for _, m := range decl.FindAllStringSubmatch(string(text), -1) {
			src.WriteString("    (void *)" + m[1] + ",\n")
			n++
		}
	}
	src.WriteString("};\n")
	require.Greater(t, n, 40)
	u, err = xcall.Compile(src.String(), nil)
	require.NoError(t, err, "a declared function is not in xc_jit_symbols")
	u.Free()
}
