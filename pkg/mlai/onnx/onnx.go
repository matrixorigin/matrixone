// Copyright 2021 - 2025 Matrix Origin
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

// Package onnx isolates all use of the onnxruntime_go library (which dlopens
// the onnxruntime shared library at runtime). The onnx_run builtin SQL
// function is a thin wrapper over this package.
//
// The onnxruntime environment is initialized lazily and at most once. If the
// shared library cannot be loaded, initialization fails but is remembered:
// every later call returns that error, while the database itself starts
// normally (initialization is never triggered at process start).
package onnx

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/samber/lo"
	ort "github.com/yalue/onnxruntime_go"
)

// EnvLibPath lets an operator point MatrixOne at a specific onnxruntime
// shared library, overriding the default search.
const EnvLibPath = "MO_ONNXRUNTIME_LIB"

var (
	initOnce sync.Once
	initDone = make(chan struct{})
	initErr  error
)

// MaxRuntimeMemoryBytes caps the ORT CPU arena that serves allocations made
// DURING model execution (outputs and intermediate tensors). onnx_run accepts
// arbitrary model bytes, so without this a model using e.g. Expand or
// ConstantOfShape could exhaust CN memory inside onnxruntime before any
// Go-side check runs; with it, such a model fails its Run with an allocator
// error instead. 1 GiB matches the datalink model-size cap.
const MaxRuntimeMemoryBytes = 1 << 30

// sharedLibName returns the platform-specific onnxruntime library file name,
// matching what thirdparties/Makefile downloads.
func sharedLibName() string {
	switch runtime.GOOS {
	case "darwin":
		// Only arm64 is packaged for macOS.
		return "onnxruntime_arm64.dylib"
	case "linux":
		if runtime.GOARCH == "arm64" {
			return "onnxruntime_arm64.so"
		}
		return "onnxruntime.so"
	default:
		return ""
	}
}

// resolveLibPath finds the onnxruntime shared library. Search order:
//  1. $MO_ONNXRUNTIME_LIB (explicit path);
//  2. next to the mo-service binary, or its lib/ subdir (production layout);
//  3. system library dirs (/usr/local/lib, /usr/lib) — the docker image
//     installs thirdparties/install/lib/*.so into /usr/local/lib;
//  4. thirdparties/install/lib/<name> discovered by walking up from the
//     working directory (dev / test layout).
func resolveLibPath() (string, error) {
	if p := os.Getenv(EnvLibPath); p != "" {
		if fileExists(p) {
			return p, nil
		}
		return "", moerr.NewInternalErrorNoCtxf(
			"onnx: %s points to a non-existent file: %s", EnvLibPath, p)
	}

	name := sharedLibName()
	if name == "" {
		return "", moerr.NewInternalErrorNoCtxf(
			"onnx: unsupported platform %s/%s", runtime.GOOS, runtime.GOARCH)
	}

	// (2) Beside the executable, or in its lib/ subdir (the mo-service rpath is
	// ${ORIGIN}/lib, so shared libs are shipped there).
	if exe, err := os.Executable(); err == nil {
		dir := filepath.Dir(exe)
		for _, cand := range []string{
			filepath.Join(dir, name),
			filepath.Join(dir, "lib", name),
		} {
			if fileExists(cand) {
				return cand, nil
			}
		}
	}

	// (3) System library dirs: the release docker image copies
	// thirdparties/install/lib/*.so into /usr/local/lib.
	for _, dir := range []string{"/usr/local/lib", "/usr/lib"} {
		if cand := filepath.Join(dir, name); fileExists(cand) {
			return cand, nil
		}
	}

	// (4) thirdparties/install/lib walking up from cwd.
	if wd, err := os.Getwd(); err == nil {
		dir := wd
		for {
			cand := filepath.Join(dir, "thirdparties", "install", "lib", name)
			if fileExists(cand) {
				return cand, nil
			}
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
	}

	return "", moerr.NewInternalErrorNoCtxf(
		"onnx: could not locate onnxruntime shared library %q; set %s",
		name, EnvLibPath)
}

func fileExists(p string) bool {
	st, err := os.Stat(p)
	return err == nil && !st.IsDir()
}

func initialize() error {
	path, err := resolveLibPath()
	if err != nil {
		return err
	}
	ort.SetSharedLibraryPath(path)
	if err := ort.InitializeEnvironment(); err != nil {
		return moerr.NewInternalErrorNoCtxf("onnx: failed to initialize onnxruntime from %s: %v", path, err)
	}
	// Sessions share one capped CPU arena. kSameAsRequested (1) avoids
	// power-of-two overshoot near the cap.
	memInfo, err := ort.GetMemoryInfo()
	if err != nil {
		return moerr.NewInternalErrorNoCtxf("onnx: failed to get onnxruntime memory info: %v", err)
	}
	cfg, err := ort.NewArenaCfg(MaxRuntimeMemoryBytes, 1, -1, -1)
	if err != nil {
		return moerr.NewInternalErrorNoCtxf("onnx: failed to create arena config: %v", err)
	}
	defer cfg.Destroy()
	if err := ort.CreateAndRegisterAllocator(memInfo, cfg); err != nil {
		return moerr.NewInternalErrorNoCtxf("onnx: failed to register capped allocator: %v", err)
	}
	return nil
}

// Available reports whether the onnxruntime environment is usable. It triggers
// lazy initialization on first call. onnx_run must call this before doing any
// work so that a failed runtime surfaces as a clean SQL error rather than a
// crash, and so the database can start without onnxruntime present.
func Available(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	initOnce.Do(func() {
		go func() {
			defer close(initDone)
			if p, ok := lo.TryWithErrorValue(func() error {
				initErr = initialize()
				return nil
			}); !ok {
				initErr = moerr.ConvertPanicError(context.Background(), p)
			}
		}()
	})
	select {
	case <-initDone:
		return initErr
	case <-ctx.Done():
		return ctx.Err()
	}
}
