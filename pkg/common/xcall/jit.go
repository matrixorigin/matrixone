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

package xcall

import (
	"bytes"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ebitengine/purego"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
)

// The native UDF languages (LANGUAGE C and LANGUAGE LIB) run on what this
// file adds to the native runtime: the SDK's JIT (cgo/xcall/xcall_jit.c, over
// libtcc) and libraries opened with purego.

// Defaults of the [xcall] settings of C UDFs.
const (
	DefaultJitCacheIdle     = 10 * time.Minute
	DefaultJitCacheMaxUnits = 1024
)

// UDFSettings are the [xcall] settings of C UDFs, defaults filled in.
type UDFSettings struct {
	// Enabled is c-udf: LANGUAGE C and LANGUAGE LIB functions can be created
	// and called.
	Enabled bool
	// LibDir is c-lib-dir: the directory LANGUAGE LIB paths are relative to.
	// Empty means no library can be loaded.
	LibDir string
	// JitCacheIdle is how long an unused compiled unit is kept.
	JitCacheIdle time.Duration
	// JitCacheMaxUnits bounds the compiled units kept unused.
	JitCacheMaxUnits int
}

var udfSettings atomic.Pointer[UDFSettings]

// Settings returns the settings of C UDFs: those of the CN's [xcall]
// (ConfigureUDFs), or the defaults.
func Settings() UDFSettings {
	if s := udfSettings.Load(); s != nil {
		return *s
	}
	return Config{}.udfSettings()
}

// SetSettings replaces the settings of C UDFs, for tests.
func SetSettings(s UDFSettings) {
	udfSettings.Store(&s)
}

// ConfigureUDFs sets the settings of C UDFs from a CN service's [xcall]: C
// UDFs run in CNs, so the other services of a launch config, which share
// the process, do not set them. The CNs of one process share the settings
// and the unit cache, so a CN whose settings differ from those of a CN
// started before it is refused (CheckUDFSettings refuses such a launch
// before any service starts).
func ConfigureUDFs(cfg Config) error {
	s := cfg.udfSettings()
	if udfSettings.CompareAndSwap(nil, &s) {
		return nil
	}
	if old := udfSettings.Load(); *old != s {
		logutil.Error("xcall: CNs of one process have different C UDF settings",
			zap.Bool("c-udf", s.Enabled), zap.String("c-lib-dir", s.LibDir),
			zap.Bool("running c-udf", old.Enabled), zap.String("running c-lib-dir", old.LibDir))
		return errDifferentUDFSettings
	}
	return nil
}

var errDifferentUDFSettings = moerr.NewBadConfigNoCtx(
	"the CNs of one process must have the same [xcall] c-udf, c-lib-dir, jit-cache-idle and jit-cache-max-units")

// CheckUDFSettings refuses the [xcall] sections of CNs that would run in one
// process with different C UDF settings.
func CheckUDFSettings(cfgs ...Config) error {
	for _, c := range cfgs[min(1, len(cfgs)):] {
		if c.udfSettings() != cfgs[0].udfSettings() {
			return errDifferentUDFSettings
		}
	}
	return nil
}

func (c Config) udfSettings() UDFSettings {
	s := UDFSettings{
		Enabled:          c.CUDF == nil || *c.CUDF,
		LibDir:           c.CLibDir,
		JitCacheIdle:     c.JitCacheIdle.Duration,
		JitCacheMaxUnits: c.JitCacheMaxUnits,
	}
	if s.JitCacheIdle <= 0 {
		s.JitCacheIdle = DefaultJitCacheIdle
	}
	if s.JitCacheMaxUnits <= 0 {
		s.JitCacheMaxUnits = DefaultJitCacheMaxUnits
	}
	return s
}

// NewFunc returns the XCall function at fn, with its optional hooks init and
// free (0 when absent), under name.
func NewFunc(name string, fn, init, free uintptr) Func {
	return Func{fn: fn, init: init, free: free, name: name}
}

// loadedSDK returns the loaded SDK, loading it from the default places in a
// process that has not (an embedded service, a test).
func loadedSDK() (*sdkFuncs, error) {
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

const jitErrCap = 4096

// cText returns s as a NUL-terminated C string in Go memory.
func cText(s string) []byte {
	b := make([]byte, len(s)+1)
	copy(b, s)
	return b
}

// goText is the NUL-terminated text at the start of b.
func goText(b []byte) string {
	if i := bytes.IndexByte(b, 0); i >= 0 {
		b = b[:i]
	}
	return string(b)
}

// JitAvailable returns why the C compiler cannot be used, or nil.
func JitAvailable() error {
	f, err := loadedSDK()
	if err != nil {
		return err
	}
	msg := make([]byte, 512)
	if rc := int32(callC(f.jitAvailable, Ptr(&msg[0]), Int(len(msg)))); rc != 0 {
		return moerr.NewNotSupportedNoCtx(goText(msg))
	}
	return nil
}

// Symbol is a symbol a compiled unit may use, by address.
type Symbol struct {
	Name string
	Addr uintptr
}

// Unit is compiled code. Its functions stay valid until Free.
type Unit struct {
	h uintptr
}

// jitArgs is XCJitArgs.
type jitArgs struct {
	srcLen uint64
	errCap uint64
	nsyms  int32
	_      int32
	unit   uintptr
}

// CompileError is the compiler's report on a source it refused.
type CompileError struct {
	Message string
}

func (e *CompileError) Error() string { return e.Message }

// Compile compiles src, after an implicit #include <xcall_c.h>, into a unit;
// syms are the symbols it may use besides the whitelisted ones. A source the compiler refuses
// returns a *CompileError with its messages.
func Compile(src string, syms []Symbol) (Unit, error) {
	f, err := loadedSDK()
	if err != nil {
		return Unit{}, err
	}
	text := cText(src)
	var names []byte
	addrs := make([]uint64, len(syms))
	for i, s := range syms {
		names = append(append(names, s.Name...), 0)
		addrs[i] = uint64(s.Addr)
	}
	namesArg, addrsArg := Int(0), Int(0)
	if len(syms) > 0 {
		namesArg, addrsArg = Ptr(&names[0]), Ptr(&addrs[0])
	}
	msg := make([]byte, jitErrCap)
	args := jitArgs{srcLen: uint64(len(src)), errCap: uint64(len(msg)), nsyms: int32(len(syms))}
	rc := int32(callC(f.jitCompile, Ptr(&text[0]), namesArg, addrsArg, Ptr(&msg[0]), Ptr(&args)))
	switch {
	case rc == 0:
		return Unit{h: args.unit}, nil
	case rc == errRuntime && goText(msg) != "" && JitAvailable() == nil:
		return Unit{}, &CompileError{Message: goText(msg)}
	case rc == errRuntime:
		return Unit{}, moerr.NewNotSupportedNoCtx(goText(msg))
	}
	return Unit{}, moerr.NewInternalErrorNoCtxf("xcall: compile failed (%d): %s", rc, strError(rc))
}

// errRuntime is XC_ERR_RUNTIME.
const errRuntime = 6

// Symbol returns the address of name in u, or 0.
func (u Unit) Symbol(name string) uintptr {
	if u.h == 0 {
		return 0
	}
	n := cText(name)
	return callC(sdk.loaded.Load().jitSymbol, Int(u.h), Ptr(&n[0]))
}

// Free releases u and its code.
func (u Unit) Free() {
	if u.h != 0 {
		callC(sdk.loaded.Load().jitFree, Int(u.h))
	}
}

// Libraries stay open for the life of the process: dlclose is unsafe for
// libraries with static constructors or thread-local storage.
var libraries struct {
	mu   sync.Mutex
	open map[string]uintptr
}

// OpenLibrary opens the shared library at path, once per process; path is
// resolved already.
func OpenLibrary(path string) (uintptr, error) {
	libraries.mu.Lock()
	defer libraries.mu.Unlock()
	if h, ok := libraries.open[path]; ok {
		return h, nil
	}
	h, err := purego.Dlopen(path, purego.RTLD_NOW|purego.RTLD_LOCAL)
	if err != nil {
		return 0, moerr.NewInvalidInputNoCtxf("cannot open library %s: %v", path, err)
	}
	if libraries.open == nil {
		libraries.open = make(map[string]uintptr)
	}
	libraries.open[path] = h
	return h, nil
}

// LibrarySymbol returns the address of name in the library h, or 0.
func LibrarySymbol(h uintptr, name string) uintptr {
	p, err := purego.Dlsym(h, name)
	if err != nil {
		return 0
	}
	return p
}
