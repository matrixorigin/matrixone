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

// Package xcall loads the XCall SDK (xcall_sdk.so) with purego and calls its
// kernels over vectors. The interface is cgo/xcall/xcall_include/xcall_sdk.h; the design is
// docs/sql/xcall-sdk.md.
package xcall

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/ebitengine/purego"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
)

// ABIVersion is XC_ABI_VERSION of the header this package was written for.
const ABIVersion = 2

// Vector classes, the XC_* values; they equal vector.FLAT, CONSTANT, DICT.
const (
	ClassFlat  = int64(vector.FLAT)
	ClassConst = int64(vector.CONSTANT)
	ClassDict  = int64(vector.DICT)
)

// Vector flags.
const (
	FlagSorted    = uint64(1) << 0
	FlagConstNull = uint64(1) << 1
)

// Runtimes, XCAbiInfo.runtimes bits.
const (
	RuntimeC    = uint64(1) << 0
	RuntimeCUDA = uint64(1) << 1
)

// Vector is XCVector. The pointers are C memory, or Go memory kept alive by
// the caller for the length of a call.
type Vector struct {
	Cls      int64
	Typ      types.Type
	Data     unsafe.Pointer
	DataLen  uint64
	Area     unsafe.Pointer
	AreaLen  uint64
	Length   int64
	Nulls    unsafe.Pointer
	NullsLen uint64
	Flags    uint64
	DataCap  uint64
	AreaCap  uint64
	NullsCap uint64
	reserved [2]uint64
}

type abiInfo struct {
	abiVersion      int32
	sizeofVector    int32
	sizeofType      int32
	offTyp          int32
	offData         int32
	offArea         int32
	offLength       int32
	offNulls        int32
	offFlags        int32
	offDataCap      int32
	sizeofContext   int32
	offCtxUser      int32
	offCtxCancelled int32
	offCtxErr       int32
	offCtxErrCap    int32
	_               int32 // reserved0
	runtimes        uint64
}

// cContext is XCContext. It lives in C memory, allocated by XCall_CtxNew;
// its pointers are C pointers, held as integers.
type cContext struct {
	structSize uint64
	abiVersion uint32
	reserved0  uint32
	user       uintptr
	cancelled  uintptr // const volatile int32_t *
	err        uintptr // char *, errCap bytes
	errCap     uint64
	reserved   [4]uint64
}

// cptr converts a C address to a pointer; C memory is not the GC's.
func cptr(u uintptr) unsafe.Pointer {
	return *(*unsafe.Pointer)(unsafe.Pointer(&u))
}

func contextAt(c uintptr) *cContext {
	return (*cContext)(cptr(c))
}

// A C call goes through runtime.cgocall exactly as a cgo call does. The
// trampoline (call_amd64.s, call_arm64.s) runs on the system stack, loads the
// arguments from a frame on the caller's stack, calls the function and stores
// its result. cgocall is declared noescape, so the frame stays on the stack
// and a call allocates nothing; function pointers are resolved before the
// call (Load, Lookup, init), so a call does no lookup either.
//
// Go pointers ride in the frame's pointer slots: the GC keeps what they point
// at alive, and a stack move before the call updates them. The stack does not
// move while C runs. Integers ride in the integer slots and are never taken
// for pointers.

//go:linkname runtime_cgocall runtime.cgocall
//go:noescape
func runtime_cgocall(fn uintptr, frame unsafe.Pointer) int32

// trampolineABI0 is the trampoline's address, set by the assembly; it is 0 on
// an architecture without one.
var trampolineABI0 uintptr

const maxCArgs = 6

// cFrame is what the trampoline reads; its offsets are in the assembly.
type cFrame struct {
	fn uintptr
	i  [maxCArgs]uintptr
	p  [maxCArgs]unsafe.Pointer
	r  uintptr
}

// Arg is one integer-class argument of a C call: a pointer or an integer.
type Arg struct {
	p unsafe.Pointer
	i uintptr
}

// Ptr passes p. C may read and write what p points at for the length of the
// call, but must not keep p or follow Go pointers stored there.
func Ptr[T any](p *T) Arg { return Arg{p: unsafe.Pointer(p)} }

// Int passes an integer, or a C pointer held as uintptr.
func Int[T ~int | ~int32 | ~int64 | ~uint | ~uint32 | ~uint64 | ~uintptr](v T) Arg {
	return Arg{i: uintptr(v)}
}

// callC calls the C function fn with up to six integer-class arguments and
// returns its integer-class result.
func callC(fn uintptr, args ...Arg) uintptr {
	if trampolineABI0 == 0 {
		panic("xcall: no C call trampoline for " + runtime.GOARCH)
	}
	if fn == 0 || len(args) > maxCArgs {
		panic("xcall: bad C call")
	}
	f := cFrame{fn: fn}
	for k, a := range args {
		f.i[k], f.p[k] = a.i, a.p
	}
	runtime_cgocall(trampolineABI0, unsafe.Pointer(&f))
	return f.r
}

// cFrameLayout returns the frame offsets the assembly assumes.
func cFrameLayout() (i, p, r uintptr) {
	var f cFrame
	return unsafe.Offsetof(f.i), unsafe.Offsetof(f.p), unsafe.Offsetof(f.r)
}

// pbitmapLayout is checked by XCPBitmap_V1 before returning its table.
func pbitmapLayout() (table, fixed uintptr) {
	return unsafe.Sizeof(pbitmapAPI{}), unsafe.Sizeof(fixedKeys{})
}

func sliceData[T any](s []T) unsafe.Pointer {
	if len(s) == 0 {
		return nil
	}
	return unsafe.Pointer(unsafe.SliceData(s))
}

// SetInput points x at src's backing, keeping src's class. The returned view
// holds the memory x points to: keep it reachable until the call returns.
func (x *Vector) SetInput(src *vector.Vector) vector.NativeView {
	nv := src.NativeView()
	*x = Vector{
		Cls:      int64(nv.Class),
		Typ:      *src.GetType(),
		Data:     sliceData(nv.Data),
		DataLen:  uint64(len(nv.Data)),
		Area:     sliceData(nv.Area),
		AreaLen:  uint64(len(nv.Area)),
		Length:   int64(src.Length()),
		Nulls:    sliceData(nv.Nulls),
		NullsLen: uint64(nv.NullBits),
	}
	if nv.ConstNull {
		x.Flags |= FlagConstNull
	}
	if nv.Sorted {
		x.Flags |= FlagSorted
	}
	return nv
}

// SetOutput prepares x, an output vector, for a call over length rows of
// typ. The buffers the SDK owns are kept for reuse.
func (x *Vector) SetOutput(typ types.Type, length int) {
	x.Cls = ClassFlat
	x.Typ = typ
	x.Length = int64(length)
}

// DataBytes returns the output's data. It is valid until the next call on x
// or FreeVecs.
func (x *Vector) DataBytes() []byte {
	if x.Data == nil {
		return nil
	}
	return unsafe.Slice((*byte)(x.Data), x.DataLen)
}

// AreaBytes returns the output's area, valid as DataBytes.
func (x *Vector) AreaBytes() []byte {
	if x.Area == nil {
		return nil
	}
	return unsafe.Slice((*byte)(x.Area), x.AreaLen)
}

// Float64s returns the first n values of a float64 output, valid as
// DataBytes.
func (x *Vector) Float64s(n int) []float64 {
	if x.Data == nil || uint64(n)*8 > x.DataLen {
		return nil
	}
	return unsafe.Slice((*float64)(x.Data), n)
}

// Int64s returns the first n values of an int64 output, valid as DataBytes.
func (x *Vector) Int64s(n int) []int64 {
	if x.Data == nil || uint64(n)*8 > x.DataLen {
		return nil
	}
	return unsafe.Slice((*int64)(x.Data), n)
}

// Layout reports the Go mirror's size and field offsets, in the order
// XCall_AbiInfo reports them, for tests.
func Layout() (size, typSize uintptr, offsets map[string]uintptr) {
	var v Vector
	return unsafe.Sizeof(v), unsafe.Sizeof(v.Typ), map[string]uintptr{
		"typ":       unsafe.Offsetof(v.Typ),
		"data":      unsafe.Offsetof(v.Data),
		"data_len":  unsafe.Offsetof(v.DataLen),
		"area":      unsafe.Offsetof(v.Area),
		"area_len":  unsafe.Offsetof(v.AreaLen),
		"length":    unsafe.Offsetof(v.Length),
		"nulls":     unsafe.Offsetof(v.Nulls),
		"nulls_len": unsafe.Offsetof(v.NullsLen),
		"flags":     unsafe.Offsetof(v.Flags),
		"data_cap":  unsafe.Offsetof(v.DataCap),
		"area_cap":  unsafe.Offsetof(v.AreaCap),
		"nulls_cap": unsafe.Offsetof(v.NullsCap),
		"reserved":  unsafe.Offsetof(v.reserved),
	}
}

// IsNull reports whether row i of an output is NULL.
func (x *Vector) IsNull(i int) bool {
	if x.Nulls == nil || uint64(i) >= x.NullsLen {
		return false
	}
	w := unsafe.Slice((*uint64)(x.Nulls), (x.NullsLen+63)/64)
	return w[i>>6]&(uint64(1)<<(i&63)) != 0
}

// NullWords returns the output's null bitmap, row i at bit i%64 of word
// i/64, and the number of rows it covers; nil and 0 when no row is NULL. It
// is valid as DataBytes.
func (x *Vector) NullWords() ([]uint64, int) {
	if x.Nulls == nil || x.NullsLen == 0 {
		return nil, 0
	}
	return unsafe.Slice((*uint64)(x.Nulls), (x.NullsLen+63)/64), int(x.NullsLen)
}

// HasNulls reports whether the output's bitmap marks any row.
func (x *Vector) HasNulls() bool {
	return x.Nulls != nil && x.NullsLen > 0
}

// RetainedBytes is the memory the SDK holds for vs.
func RetainedBytes(vs []Vector) uint64 {
	var n uint64
	for i := range vs {
		n += vs[i].DataCap + vs[i].AreaCap + vs[i].NullsCap/8
	}
	return n
}

// Config is the [xcall] section of a service's config.
type Config struct {
	// SDKPath is the SDK library. Empty means lib/xcall_sdk.so (.dylib on
	// macOS) in the directory of the running binary.
	SDKPath string `toml:"sdk-path"`
	// CUDF turns LANGUAGE C and LANGUAGE LIB functions on or off; on by
	// default.
	CUDF *bool `toml:"c-udf"`
	// CLibDir is the directory LANGUAGE LIB paths are relative to; empty
	// means LANGUAGE LIB cannot load a library.
	CLibDir string `toml:"c-lib-dir"`
	// JitCacheIdle is how long a compiled unit nothing uses is kept; 10
	// minutes by default.
	JitCacheIdle toml.Duration `toml:"jit-cache-idle"`
	// JitCacheMaxUnits bounds the compiled units kept while unused; 1024 by
	// default.
	JitCacheMaxUnits int `toml:"jit-cache-max-units"`
}

// LibName is the SDK's file name on this platform.
func LibName() string {
	if runtime.GOOS == "darwin" {
		return "xcall_sdk.dylib"
	}
	return "xcall_sdk.so"
}

var sdk struct {
	mu     sync.Mutex // serializes Load and Lookup's misses
	loaded atomic.Pointer[sdkFuncs]
	err    error // why the SDK is not loaded; guarded by mu
}

// sdkFuncs is a loaded SDK: published once, then only read, without a lock.
type sdkFuncs struct {
	handle   uintptr
	freeVec  uintptr
	strError uintptr
	ctxNew   uintptr
	ctxFree  uintptr
	// The JIT (xcall_jit.c): XCJit_Available, _Compile, _Symbol, _Free.
	jitAvailable, jitCompile, jitSymbol, jitFree uintptr
	// usearchSearch is XCUsearch_FilteredSearch, or 0 for an SDK built
	// without it.
	usearchSearch   uintptr
	usearchGet      uintptr
	usearchSearch64 uintptr // distinct symbol so the SDK cannot write float slots into a double buffer
	pbitmap         *pbitmapAPI
	runtimes        uint64
	// funcs holds the XCall_* functions resolved so far. It is never written
	// once published; Lookup publishes a copy with the new function.
	funcs map[string]Func
}

// LoadAtStartup loads the SDK named by cfg and logs failures. The service
// checks Ready before starting. Standalone callers see errors on first use.
//
// With no path configured it tries lib/<LibName> beside the running binary,
// where make stages it, then <LibName> on the dynamic loader's search path,
// where the images install it. A test binary tries the source tree's SDK
// last.
func LoadAtStartup(cfg Config) {
	startupOnce.Do(func() {
		loadAtStartup(cfg)
	})
}

// startupOnce makes LoadAtStartup run once per process: a launch config
// starts several services in one process.
var startupOnce sync.Once

func loadAtStartup(cfg Config) {
	candidates := []string{cfg.SDKPath}
	if cfg.SDKPath == "" {
		candidates = candidates[:0]
		if exe, err := os.Executable(); err == nil {
			candidates = append(candidates, filepath.Join(filepath.Dir(exe), "lib", LibName()))
		}
		candidates = append(candidates, LibName())
		if testing.Testing() {
			candidates = append(candidates, SourceTreeSDKPath())
		}
	}
	var errs []error
	for _, path := range candidates {
		err := Load(path)
		if err == nil {
			logutil.Info("xcall: SDK loaded", zap.String("path", path))
			return
		}
		errs = append(errs, err)
	}
	err := errors.Join(errs...)
	setLoadError(err)
	logutil.Warn("xcall: SDK not loaded", zap.Error(err))
}

func setLoadError(err error) {
	sdk.mu.Lock()
	defer sdk.mu.Unlock()
	if sdk.loaded.Load() == nil {
		sdk.err = err
	}
}

// Load opens the SDK at path and checks that its interface matches this
// package. Once an SDK is loaded, Load does nothing.
func Load(path string) (err error) {
	sdk.mu.Lock()
	defer sdk.mu.Unlock()
	if sdk.loaded.Load() != nil {
		return nil
	}
	defer func() {
		if err != nil {
			sdk.err = err
		}
	}()
	h, err := purego.Dlopen(path, purego.RTLD_NOW|purego.RTLD_LOCAL)
	if err != nil {
		return moerr.NewInternalErrorNoCtxf("xcall: cannot open %s: %v", path, err)
	}
	ok := false
	defer func() {
		if !ok {
			_ = purego.Dlclose(h)
		}
	}()
	sym := func(name string) (uintptr, error) {
		p, err := purego.Dlsym(h, name)
		if err != nil {
			return 0, moerr.NewInternalErrorNoCtxf("xcall: %s has no %s: %v", path, name, err)
		}
		return p, nil
	}
	abi, err := sym("XCall_AbiInfo")
	if err != nil {
		return err
	}
	var info abiInfo
	if rc := int32(callC(abi, Ptr(&info))); rc != 0 {
		return moerr.NewInternalErrorNoCtxf("xcall: XCall_AbiInfo failed with %d", int32(rc))
	}
	if err := checkABI(&info); err != nil {
		return moerr.NewInternalErrorNoCtxf("xcall: %s: %v", path, err)
	}
	f := &sdkFuncs{handle: h, runtimes: info.runtimes, funcs: map[string]Func{}}
	if f.freeVec, err = sym("XCall_FreeVec"); err != nil {
		return err
	}
	if f.strError, err = sym("XCall_StrError"); err != nil {
		return err
	}
	if f.ctxNew, err = sym("XCall_CtxNew"); err != nil {
		return err
	}
	if f.ctxFree, err = sym("XCall_CtxFree"); err != nil {
		return err
	}
	for _, j := range []struct {
		name string
		p    *uintptr
	}{
		{"XCJit_Available", &f.jitAvailable},
		{"XCJit_Compile", &f.jitCompile},
		{"XCJit_Symbol", &f.jitSymbol},
		{"XCJit_Free", &f.jitFree},
	} {
		if *j.p, err = sym(j.name); err != nil {
			return err
		}
	}
	if p, err := purego.Dlsym(h, "XCUsearch_FilteredSearch"); err == nil {
		f.usearchSearch = p
	}
	if p, err := purego.Dlsym(h, "XCUsearch_Get"); err == nil {
		f.usearchGet = p
	}
	if p, err := purego.Dlsym(h, "XCUsearch_RankWithModes64"); err == nil {
		f.usearchSearch64 = p
	}
	if p, err := purego.Dlsym(h, "XCPBitmap_V1"); err == nil {
		table, fixed := pbitmapLayout()
		f.pbitmap = bindPBitmap(p, table, fixed)
	}
	ok = true
	sdk.err = nil
	sdk.loaded.Store(f)
	return nil
}

func checkABI(info *abiInfo) error {
	var v Vector
	var c cContext
	want := abiInfo{
		abiVersion:      ABIVersion,
		sizeofVector:    int32(unsafe.Sizeof(v)),
		sizeofType:      int32(unsafe.Sizeof(v.Typ)),
		offTyp:          int32(unsafe.Offsetof(v.Typ)),
		offData:         int32(unsafe.Offsetof(v.Data)),
		offArea:         int32(unsafe.Offsetof(v.Area)),
		offLength:       int32(unsafe.Offsetof(v.Length)),
		offNulls:        int32(unsafe.Offsetof(v.Nulls)),
		offFlags:        int32(unsafe.Offsetof(v.Flags)),
		offDataCap:      int32(unsafe.Offsetof(v.DataCap)),
		sizeofContext:   int32(unsafe.Sizeof(c)),
		offCtxUser:      int32(unsafe.Offsetof(c.user)),
		offCtxCancelled: int32(unsafe.Offsetof(c.cancelled)),
		offCtxErr:       int32(unsafe.Offsetof(c.err)),
		offCtxErrCap:    int32(unsafe.Offsetof(c.errCap)),
		runtimes:        info.runtimes,
	}
	if *info != want {
		return moerr.NewInternalErrorNoCtxf("interface mismatch: SDK reports %+v, MatrixOne expects %+v", *info, want)
	}
	return nil
}

// Loaded reports whether the SDK is loaded.
func Loaded() bool {
	return sdk.loaded.Load() != nil
}

// Ready checks that the loaded SDK supports filtered search and paged bitmaps.
// mo-service checks it after LoadAtStartup and refuses to start on an error.
func Ready() error {
	f := sdk.loaded.Load()
	if f == nil {
		sdk.mu.Lock()
		defer sdk.mu.Unlock()
		return notLoaded()
	}
	if f.usearchSearch == 0 {
		return errNoUsearchSearch()
	}
	if f.pbitmap == nil {
		return errNoPBitmap()
	}
	return nil
}

// Runtimes reports the RuntimeXxx bits the loaded SDK was built with.
func Runtimes() uint64 {
	if f := sdk.loaded.Load(); f != nil {
		return f.runtimes
	}
	return 0
}

// notLoaded is the error for a missing SDK; the caller holds sdk.mu.
func notLoaded() error {
	if sdk.err != nil {
		return moerr.NewInternalErrorNoCtxf("xcall sdk not loaded: %v", sdk.err)
	}
	return moerr.NewInternalErrorNoCtx("xcall sdk not loaded")
}

// Func is an XCall function of the loaded SDK, with its optional instance
// hooks XCall_<name>_init and XCall_<name>_free.
type Func struct {
	fn, init, free uintptr
	name           string
}

// Lookup returns XCall_<name>, or XCall_<name>_cuda for runtime "CUDA".
// runtime "" or "C" is the C kernel.
func Lookup(name, rt string) (Func, error) {
	sym := "XCall_" + name
	switch rt {
	case "", "C":
	case "CUDA":
		sym += "_cuda"
	default:
		return Func{}, moerr.NewInvalidInputNoCtxf("unsupported xcall runtime %q", rt)
	}
	f := sdk.loaded.Load()
	if f == nil {
		sdk.mu.Lock()
		defer sdk.mu.Unlock()
		return Func{}, notLoaded()
	}
	if fn, ok := f.funcs[sym]; ok {
		return fn, nil
	}

	// a miss: resolve under the lock and publish a copy with the function
	sdk.mu.Lock()
	defer sdk.mu.Unlock()
	f = sdk.loaded.Load()
	if fn, ok := f.funcs[sym]; ok {
		return fn, nil
	}
	p, err := purego.Dlsym(f.handle, sym)
	if err != nil {
		return Func{}, moerr.NewInternalErrorNoCtxf(
			"xcall function %s is not available for runtime %s", name, runtimeName(rt))
	}
	fn := Func{fn: p, name: sym}
	if p, err := purego.Dlsym(f.handle, sym+"_init"); err == nil {
		fn.init = p
	}
	if p, err := purego.Dlsym(f.handle, sym+"_free"); err == nil {
		fn.free = p
	}
	next := *f
	next.funcs = make(map[string]Func, len(f.funcs)+1)
	for k, v := range f.funcs {
		next.funcs[k] = v
	}
	next.funcs[sym] = fn
	sdk.loaded.Store(&next)
	return fn, nil
}

func runtimeName(rt string) string {
	if rt == "" {
		return "C"
	}
	return rt
}

// Name is the function's symbol.
func (f Func) Name() string { return f.name }

// Callable is one instance of a function that MatrixOne calls batch by
// batch (docs/rfcs/20261215_xcall_remote_runtime.md): an XCall function of
// the SDK here, a UDF runtime's function later. The runtime that fills an
// output owns its buffers, and Free releases them.
type Callable interface {
	// Call evaluates one batch: every input and output has the same row
	// count. ctx is the statement's context. in and out are values; out
	// must be the same slice on every call, as its buffers are reused.
	Call(ctx context.Context, in, out []Vector) error
	// Reset ends the instance's per-statement state at statement end and
	// keeps reusable buffers.
	Reset()
	// Free releases the outputs and everything the instance holds. It may be
	// called more than once.
	Free()
	// RetainedBytes is the memory the instance holds outside the operator's
	// mpool accounting.
	RetainedBytes() uint64
}

// contextErrCap is the size of an instance's message buffer.
const contextErrCap = 1024

// errCancelled is XC_ERR_CANCELLED.
const errCancelled = 7

// Native is the native runtime's Callable: an instance of an XCall function
// of the loaded SDK, with its own XCContext. The first call opens the
// instance: it allocates the context, runs the function's _init hook and has
// a cancel of the call's context set the context's cancel flag. Reset and
// Free close it: they stop that hook and run the _free hook. An instance is
// used by one goroutine at a time.
type Native struct {
	fn     Func
	ctx    uintptr // the open instance's XCContext; 0 when none is open
	cancel *cancelFlag
	stop   func() bool
	out    []Vector // the outputs of the last call; Free releases them
}

var _ Callable = (*Native)(nil)

// cancelFlag lets a statement's cancel reach an open instance's flag without
// racing with the instance's close.
type cancelFlag struct {
	mu   sync.Mutex
	flag uintptr // the context's cancel flag; 0 once the instance is closed
}

func (c *cancelFlag) set() {
	c.mu.Lock()
	if c.flag != 0 {
		atomic.StoreInt32((*int32)(cptr(c.flag)), 1)
	}
	c.mu.Unlock()
}

// NewNative returns an instance of fn; nothing is allocated until its first
// call.
func NewNative(fn Func) *Native {
	return &Native{fn: fn}
}

// SetFunc makes n an instance of fn. An open instance of another function is
// closed first; output buffers are kept. A function of the same name and
// hooks is the same function at another entry point (a JIT wrapper compiled
// for other input classes): its open instance is kept.
func (n *Native) SetFunc(fn Func) {
	if n.ctx != 0 && (n.fn.name != fn.name || n.fn.init != fn.init || n.fn.free != fn.free) {
		n.close()
	}
	n.fn = fn
}

// Func is the function n calls.
func (n *Native) Func() Func { return n.fn }

// Call runs the function over in and out, opening the instance first if
// none is open.
func (n *Native) Call(ctx context.Context, in, out []Vector) error {
	if n.fn.fn == 0 {
		return moerr.NewInternalErrorNoCtx("xcall: call of an unbound function")
	}
	if n.ctx == 0 {
		if err := n.open(ctx); err != nil {
			return err
		}
	}
	var pin, pout *Vector
	if len(in) > 0 {
		pin = &in[0]
	}
	if len(out) > 0 {
		pout = &out[0]
	}
	if len(n.out) > 0 && &n.out[0] != pout {
		// other outputs than the last call's: the last call's are released
		FreeVecs(n.out)
	}
	n.out = out
	rc := int32(callC(n.fn.fn, Int(n.ctx), Ptr(pin), Int(len(in)), Ptr(pout), Int(len(out))))
	if rc == 0 {
		return nil
	}
	if rc == errCancelled && ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return n.fn.failure(n.ctx, rc, "")
}

// open allocates the instance's context and runs its _init hook.
func (n *Native) open(ctx context.Context) error {
	f := sdk.loaded.Load()
	c := callC(f.ctxNew, Int(contextErrCap))
	if c == 0 {
		return moerr.NewInternalErrorNoCtxf("xcall %s: cannot allocate its context", n.fn.name)
	}
	if n.fn.init != 0 {
		if rc := int32(callC(n.fn.init, Int(c))); rc != 0 {
			err := n.fn.failure(c, rc, " init")
			callC(f.ctxFree, Int(c))
			return err
		}
	}
	n.ctx = c
	if ctx != nil && ctx.Done() != nil {
		n.cancel = &cancelFlag{flag: contextAt(c).cancelled}
		n.stop = context.AfterFunc(ctx, n.cancel.set)
	}
	return nil
}

// close ends the open instance, if any: the cancel hook is stopped, and once
// a cancel that already started has finished, the _free hook runs and the
// context is released.
func (n *Native) close() {
	if n.ctx == 0 {
		return
	}
	if n.stop != nil {
		n.stop()
		n.stop = nil
	}
	if n.cancel != nil {
		n.cancel.mu.Lock()
		n.cancel.flag = 0
		n.cancel.mu.Unlock()
		n.cancel = nil
	}
	if n.fn.free != 0 {
		callC(n.fn.free, Int(n.ctx))
	}
	callC(sdk.loaded.Load().ctxFree, Int(n.ctx))
	n.ctx = 0
}

// Reset closes the instance at statement end; output buffers are kept for
// the next statement.
func (n *Native) Reset() {
	n.close()
}

// Free closes the instance and releases its output buffers.
func (n *Native) Free() {
	n.close()
	FreeVecs(n.out)
	n.out = nil
}

// RetainedBytes is the memory the SDK holds for the instance.
func (n *Native) RetainedBytes() uint64 {
	b := RetainedBytes(n.out)
	if n.ctx != 0 {
		b += uint64(unsafe.Sizeof(cContext{})) + contextErrCap
	}
	return b
}

// failure is the error of a call (or of a hook, named by what) that
// returned rc, with the message the function left in context c, which it
// clears.
func (f Func) failure(c uintptr, rc int32, what string) error {
	msg := strError(rc)
	cc := contextAt(c)
	if cc.err != 0 && cc.errCap > 0 {
		// bounded by the buffer: a function may have written it without
		// xc_ctx_error and its NUL
		buf := unsafe.Slice((*byte)(cptr(cc.err)), cc.errCap)
		if i := bytes.IndexByte(buf, 0); i != 0 {
			if i < 0 {
				i = len(buf)
			}
			msg += ": " + string(buf[:i])
		}
		buf[0] = 0
	}
	return moerr.NewInternalErrorNoCtxf("xcall %s%s failed (%d): %s", f.name, what, rc, msg)
}

func strError(rc int32) string {
	return goString(callC(sdk.loaded.Load().strError, Int(rc)))
}

// UsearchSearch is XCUsearchSearch (cgo/xcall/xcall_usearch.h): one usearch
// filtered search. Index and Filter are C memory; it holds no Go pointers.
type UsearchSearch struct {
	Index      unsafe.Pointer // usearch_index_t
	Filter     unsafe.Pointer // membership handle, or nil to keep every key
	QueryKind  int64          // usearch_scalar_kind_t of the query
	FilterKind int64          // MO_MEMBERSHIP_* (cgo/membership.h)
	Exact      int64          // 0 the graph, 1 every key, UsearchExactByKeys the membership's keys
	MetricKind int64          // usearch_metric_kind_t, for UsearchExactByKeys
	Count      uint64         // slots in keys and distances
	found      uint64
	err        uintptr // usearch's message, 0 on success
}

// UsearchExactByKeys is XC_USEARCH_EXACT_BY_KEYS: an exact search measures the keys of
// its exact membership that the index holds instead of every indexed key; equal distances
// are ordered by ascending key.
const UsearchExactByKeys = 2

// UsearchLayout reports UsearchSearch's size and field offsets, for tests that
// check it against XCUsearchSearch without importing unsafe themselves.
func UsearchLayout() (size uintptr, offsets map[string]uintptr) {
	var s UsearchSearch
	return unsafe.Sizeof(s), map[string]uintptr{
		"index":       unsafe.Offsetof(s.Index),
		"filter":      unsafe.Offsetof(s.Filter),
		"query_kind":  unsafe.Offsetof(s.QueryKind),
		"filter_kind": unsafe.Offsetof(s.FilterKind),
		"exact":       unsafe.Offsetof(s.Exact),
		"metric_kind": unsafe.Offsetof(s.MetricKind),
		"count":       unsafe.Offsetof(s.Count),
		"found":       unsafe.Offsetof(s.found),
		"error":       unsafe.Offsetof(s.err),
	}
}

func errNoUsearchSearch() error {
	return moerr.NewInternalErrorNoCtx("xcall: the loaded SDK has no XCUsearch_FilteredSearch")
}

func usearchSDK() (*sdkFuncs, error) {
	f := sdk.loaded.Load()
	if f == nil {
		LoadAtStartup(Config{})
		if f = sdk.loaded.Load(); f == nil {
			sdk.mu.Lock()
			defer sdk.mu.Unlock()
			return nil, notLoaded()
		}
	}
	return f, nil
}

// UsearchGet reads a candidate in the query's storage format. The SDK
// checks the buffer size against the live index before writing.
func UsearchGet[T float32 | float64 | ~uint16](s *UsearchSearch, key uint64, dst []T) error {
	if s == nil || s.Index == nil || len(dst) == 0 {
		return moerr.NewInternalErrorNoCtx("usearch get needs an index and a destination")
	}
	f, err := usearchSDK()
	if err != nil {
		return err
	}
	if f.usearchGet == 0 {
		return moerr.NewInternalErrorNoCtx("xcall: the loaded SDK has no XCUsearch_Get")
	}
	width := 2
	switch any(dst).(type) {
	case []float32:
		width = 4
	case []float64:
		width = 8
	}
	if msg := callC(f.usearchGet, Arg{p: s.Index}, Int(key), Ptr(&dst[0]), Int(len(dst)*width), Int(s.QueryKind)); msg != 0 {
		return moerr.NewInternalErrorNoCtx(goString(msg))
	}
	return nil
}

// UsearchFilteredSearch runs s in the SDK: usearch searches s.Index for the
// len(keys) nearest keys to query, and tests every candidate against the
// membership in C. It returns how many keys it found; keys and distances
// hold them. keys and distances must have the same, non-zero length.
//
// A process that has not loaded the SDK (an embedded service, a test) loads
// it from the default places on first use.
func UsearchFilteredSearch(s *UsearchSearch, query unsafe.Pointer, keys []uint64, distances []float32) (int, error) {
	return usearchFilteredSearch(s, query, keys, distances, 0)
}

// UsearchL2Mode carries independent block and scalar reduction choices to the SDK.
type UsearchL2Mode uint64

const (
	UsearchL2SIMD UsearchL2Mode = 1 << iota
	UsearchL2FMA
)

// UsearchFilteredSearch64 preserves distances that cannot be represented by
// the legacy float slots. An older SDK must fail before writing any slot.
func UsearchFilteredSearch64(s *UsearchSearch, query unsafe.Pointer, keys []uint64, distances []float64, mode UsearchL2Mode) (int, error) {
	return usearchFilteredSearch(s, query, keys, distances, mode)
}

func usearchFilteredSearch[D float32 | float64](s *UsearchSearch, query unsafe.Pointer, keys []uint64, distances []D, mode UsearchL2Mode) (int, error) {
	if len(keys) == 0 || len(keys) != len(distances) {
		return 0, moerr.NewInternalErrorNoCtx("xcall: usearch search needs result slots")
	}
	f, err := usearchSDK()
	if err != nil {
		return 0, err
	}
	entry := f.usearchSearch
	_, wide := any(distances).([]float64)
	if wide {
		entry = f.usearchSearch64
		if entry == 0 {
			return 0, moerr.NewInternalErrorNoCtx("xcall: the loaded SDK has no XCUsearch_RankWithModes64")
		}
	} else if entry == 0 {
		return 0, errNoUsearchSearch()
	}
	s.Count = uint64(len(keys))
	s.found, s.err = 0, 0
	// The SDK refuses a struct of another size rather than write into it.
	var rc uintptr
	if wide {
		rc = callC(entry, Ptr(s), Int(unsafe.Sizeof(*s)), Arg{p: query}, Ptr(&keys[0]), Ptr(&distances[0]), Int(mode))
	} else {
		rc = callC(entry, Ptr(s), Int(unsafe.Sizeof(*s)), Arg{p: query}, Ptr(&keys[0]), Ptr(&distances[0]))
	}
	if int32(rc) != 0 {
		return 0, moerr.NewInternalErrorNoCtx("xcall: the loaded SDK's XCUsearchSearch layout differs from this binary's")
	}
	if s.err != 0 {
		return 0, moerr.NewInternalErrorNoCtx(goString(s.err))
	}
	return int(min(s.found, s.Count)), nil
}

// goString copies the NUL-terminated C string at r.
func goString(r uintptr) string {
	if r == 0 {
		return ""
	}
	p := *(*unsafe.Pointer)(unsafe.Pointer(&r))
	n := 0
	for *(*byte)(unsafe.Add(p, n)) != 0 {
		n++
	}
	return string(unsafe.Slice((*byte)(p), n))
}

// FreeVecs releases the buffers of output vectors the SDK filled, and zeroes
// them. A zeroed vector is left alone, so calling it twice is harmless.
func FreeVecs(vs []Vector) {
	if len(vs) == 0 {
		return
	}
	held := false
	for i := range vs {
		if vs[i].Data != nil || vs[i].Area != nil || vs[i].Nulls != nil {
			held = true
			break
		}
	}
	if !held {
		return
	}
	callC(sdk.loaded.Load().freeVec, Ptr(&vs[0]), Int(len(vs)))
}

// SourceTreeSDKPath is where make leaves the SDK in the source tree this
// package was compiled from. Tests load it from there.
func SourceTreeSDKPath() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", "..", "cgo", "xcall", LibName())
}
