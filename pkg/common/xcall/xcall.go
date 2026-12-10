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
// kernels over vectors. The interface is cgo/xcall/xcall_sdk.h; the design is
// docs/sql/xcall-sdk.md.
package xcall

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
)

// ABIVersion is XC_ABI_VERSION of the header this package was written for.
const ABIVersion = 1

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
	abiVersion   int32
	sizeofVector int32
	sizeofType   int32
	offTyp       int32
	offData      int32
	offArea      int32
	offLength    int32
	offNulls     int32
	offFlags     int32
	offDataCap   int32
	runtimes     uint64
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
}

// LibName is the SDK's file name on this platform.
func LibName() string {
	if runtime.GOOS == "darwin" {
		return "xcall_sdk.dylib"
	}
	return "xcall_sdk.so"
}

var sdk struct {
	mu       sync.RWMutex
	loaded   bool
	err      error // why the SDK is not loaded
	handle   uintptr
	freeVec  uintptr
	strError uintptr
	runtimes uint64
	funcs    map[string]uintptr
}

// LoadAtStartup loads the SDK named by cfg. A failure is logged, not
// returned: the service runs, and an XCall function fails when used.
//
// With no path configured it tries lib/<LibName> beside the running binary,
// where make stages it, then <LibName> on the dynamic loader's search path,
// where the images install it.
func LoadAtStartup(cfg Config) {
	startupOnce.Do(func() { loadAtStartup(cfg) })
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
	logutil.Warn("xcall: SDK not loaded, XCall functions will fail", zap.Error(err))
}

func setLoadError(err error) {
	sdk.mu.Lock()
	defer sdk.mu.Unlock()
	if !sdk.loaded {
		sdk.err = err
	}
}

// Load opens the SDK at path and checks that its interface matches this
// package. Once an SDK is loaded, Load does nothing.
func Load(path string) (err error) {
	sdk.mu.Lock()
	defer sdk.mu.Unlock()
	if sdk.loaded {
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
	if rc, _, _ := purego.SyscallN(abi, uintptr(unsafe.Pointer(&info))); int32(rc) != 0 {
		return moerr.NewInternalErrorNoCtxf("xcall: XCall_AbiInfo failed with %d", int32(rc))
	}
	if err := checkABI(&info); err != nil {
		return moerr.NewInternalErrorNoCtxf("xcall: %s: %v", path, err)
	}
	if sdk.freeVec, err = sym("XCall_FreeVec"); err != nil {
		return err
	}
	if sdk.strError, err = sym("XCall_StrError"); err != nil {
		return err
	}
	ok = true
	sdk.handle = h
	sdk.runtimes = info.runtimes
	sdk.funcs = make(map[string]uintptr)
	sdk.loaded = true
	sdk.err = nil
	return nil
}

func checkABI(info *abiInfo) error {
	var v Vector
	want := abiInfo{
		abiVersion:   ABIVersion,
		sizeofVector: int32(unsafe.Sizeof(v)),
		sizeofType:   int32(unsafe.Sizeof(v.Typ)),
		offTyp:       int32(unsafe.Offsetof(v.Typ)),
		offData:      int32(unsafe.Offsetof(v.Data)),
		offArea:      int32(unsafe.Offsetof(v.Area)),
		offLength:    int32(unsafe.Offsetof(v.Length)),
		offNulls:     int32(unsafe.Offsetof(v.Nulls)),
		offFlags:     int32(unsafe.Offsetof(v.Flags)),
		offDataCap:   int32(unsafe.Offsetof(v.DataCap)),
		runtimes:     info.runtimes,
	}
	if *info != want {
		return moerr.NewInternalErrorNoCtxf("interface mismatch: SDK reports %+v, MatrixOne expects %+v", *info, want)
	}
	return nil
}

// Loaded reports whether the SDK is loaded.
func Loaded() bool {
	sdk.mu.RLock()
	defer sdk.mu.RUnlock()
	return sdk.loaded
}

// Runtimes reports the RuntimeXxx bits the loaded SDK was built with.
func Runtimes() uint64 {
	sdk.mu.RLock()
	defer sdk.mu.RUnlock()
	return sdk.runtimes
}

func notLoaded() error {
	if sdk.err != nil {
		return moerr.NewInternalErrorNoCtxf("xcall sdk not loaded: %v", sdk.err)
	}
	return moerr.NewInternalErrorNoCtx("xcall sdk not loaded")
}

// Func is an XCall function of the loaded SDK.
type Func struct {
	fn   uintptr
	name string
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
	sdk.mu.RLock()
	if !sdk.loaded {
		defer sdk.mu.RUnlock()
		return Func{}, notLoaded()
	}
	fn, ok := sdk.funcs[sym]
	sdk.mu.RUnlock()
	if ok {
		return Func{fn: fn, name: sym}, nil
	}

	sdk.mu.Lock()
	defer sdk.mu.Unlock()
	if fn, ok = sdk.funcs[sym]; !ok {
		var err error
		if fn, err = purego.Dlsym(sdk.handle, sym); err != nil {
			return Func{}, moerr.NewInternalErrorNoCtxf(
				"xcall function %s is not available for runtime %s", name, runtimeName(rt))
		}
		sdk.funcs[sym] = fn
	}
	return Func{fn: fn, name: sym}, nil
}

func runtimeName(rt string) string {
	if rt == "" {
		return "C"
	}
	return rt
}

// Name is the function's symbol.
func (f Func) Name() string { return f.name }

// Call runs f over in and out.
func (f Func) Call(in, out []Vector) error {
	var pin, pout unsafe.Pointer
	if len(in) > 0 {
		pin = unsafe.Pointer(&in[0])
	}
	if len(out) > 0 {
		pout = unsafe.Pointer(&out[0])
	}
	r, _, _ := purego.SyscallN(f.fn, uintptr(pin), uintptr(len(in)), uintptr(pout), uintptr(len(out)))
	runtime.KeepAlive(in)
	runtime.KeepAlive(out)
	if rc := int32(r); rc != 0 {
		return moerr.NewInternalErrorNoCtxf("xcall %s failed (%d): %s", f.name, rc, strError(rc))
	}
	return nil
}

func strError(rc int32) string {
	sdk.mu.RLock()
	fn := sdk.strError
	sdk.mu.RUnlock()
	r, _, _ := purego.SyscallN(fn, uintptr(rc))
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
	sdk.mu.RLock()
	fn := sdk.freeVec
	sdk.mu.RUnlock()
	purego.SyscallN(fn, uintptr(unsafe.Pointer(&vs[0])), uintptr(len(vs)))
	runtime.KeepAlive(vs)
}

// SourceTreeSDKPath is where make leaves the SDK in the source tree this
// package was compiled from. Tests load it from there.
func SourceTreeSDKPath() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", "..", "cgo", "xcall", LibName())
}
