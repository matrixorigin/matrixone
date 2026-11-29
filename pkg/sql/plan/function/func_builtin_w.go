// Copyright 2021 - 2022 Matrix Origin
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

package function

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"runtime"

	extism "github.com/extism/go-sdk"
	"github.com/matrixorigin/matrixone/pkg/common/async"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/datalink"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/tetratelabs/wazero"
	"golang.org/x/sync/semaphore"
)

// Native compilation may continue after its query has expired. Limit how many
// deadline-bearing calls can initialize modules, including those still draining.
const maxTimedWasmBytes = 64 << 20

var wasmInitSlots = semaphore.NewWeighted(int64(runtime.GOMAXPROCS(0)))
var wasmURLSlots = semaphore.NewWeighted(int64(runtime.GOMAXPROCS(0)))

// buildWasm loads the image from an HTTP URL or a datalink.
func buildWasm(proc *process.Process, wasmurl string) (*extism.Plugin, error) {
	ctx := proc.Ctx
	timed := process.StatementTimeoutFromContext(ctx) != process.StatementTimeoutNone
	u, err := url.Parse(wasmurl)
	if err != nil {
		return nil, err
	}

	var wasm extism.Wasm
	var read func(context.Context) ([]byte, error)
	var releaseInput func()
	if u.Scheme == "http" || u.Scheme == "https" {
		if !timed {
			image, err := readWasmURL(ctx, wasmurl, -1)
			if err != nil {
				return nil, err
			}
			wasm = extism.WasmData{Data: image}
		} else {
			if err := wasmURLSlots.Acquire(ctx, 1); err != nil {
				return nil, err
			}
			releaseInput = func() { wasmURLSlots.Release(1) }
			read = func(ctx context.Context) ([]byte, error) { return readWasmURL(ctx, wasmurl, maxTimedWasmBytes) }
		}
	} else {
		dl, err := datalink.NewDatalink(wasmurl, proc)
		if err != nil {
			return nil, err
		}
		if !timed {
			image, err := dl.GetBytes(proc)
			if err != nil {
				return nil, err
			}
			wasm = extism.WasmData{Data: image}
		} else {
			fs := proc.GetFileService()
			releaseInput, err = dl.AcquireRead(ctx, fs)
			if err != nil {
				return nil, err
			}
			account, role := proc.GetSessionInfo().Account, proc.GetSessionInfo().Role
			read = func(ctx context.Context) ([]byte, error) {
				return dl.GetBytesWithContext(fileservice.WithSQLFileAccess(ctx, account, role), fs, maxTimedWasmBytes)
			}
		}
	}
	config := extism.PluginConfig{EnableWasi: true}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		config.RuntimeConfig = wazero.NewRuntimeConfig().WithCloseOnContextDone(true)
	}
	if !timed {
		return extism.NewPlugin(ctx, extism.Manifest{Wasm: []extism.Wasm{wasm}}, config, nil)
	}
	// The worker owns the image through compilation. Transfer its admission
	// once the compiler accepts it so a slow compile cannot occupy file I/O.
	release := releaseInput
	return async.Await(ctx, func() { release() }, func(ctx context.Context) (*extism.Plugin, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		image, err := read(ctx)
		if err != nil {
			return nil, err
		}
		if err := wasmInitSlots.Acquire(ctx, 1); err != nil {
			return nil, err
		}
		releaseInput()
		release = func() { wasmInitSlots.Release(1) }
		manifest := extism.Manifest{Wasm: []extism.Wasm{extism.WasmData{Data: image}}}
		return extism.NewPlugin(ctx, manifest, config, nil)
	}, closeWasm)
}

func readWasmURL(ctx context.Context, url string, maxBytes int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, moerr.NewInternalErrorf(ctx, "failed to fetch Wasm data from URL: HTTP %d", resp.StatusCode)
	}
	if maxBytes < 0 {
		return io.ReadAll(resp.Body)
	}
	if resp.ContentLength <= maxBytes {
		image, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
		if err != nil {
			return nil, err
		}
		if int64(len(image)) <= maxBytes {
			return image, nil
		}
	}
	return nil, moerr.NewInvalidInputNoCtxf("Wasm module exceeds the %d-byte limit", maxBytes)
}

func closeWasm(plugin *extism.Plugin) {
	if plugin != nil {
		_ = plugin.Close()
	}
}

func wasm(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, selectList *FunctionSelectList) error {
	return tryWasmImpl(params, result, proc, length, selectList, false)
}

func tryWasm(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, selectList *FunctionSelectList) error {
	return tryWasmImpl(params, result, proc, length, selectList, true)
}

func tryWasmImpl(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, selectList *FunctionSelectList, isTry bool) error {
	p1 := vector.GenerateFunctionStrParameter(params[0])
	if !params[0].IsConst() {
		return moerr.NewInvalidInput(proc.Ctx, "wasm url must be constant.")
	}
	url, isnull := p1.GetStrValue(0)
	if isnull {
		return moerr.NewInvalidInput(proc.Ctx, "wasm url cannot be null.")
	}
	ctx := proc.Ctx
	if err := ctx.Err(); err != nil {
		return err
	}
	plugin, err := buildWasm(proc, string(url))
	if err != nil {
		return err
	}
	defer func() { _ = plugin.Close() }()
	if err := ctx.Err(); err != nil {
		return err
	}

	rs := vector.MustFunctionResult[types.Varlena](result)
	p2 := vector.GenerateFunctionStrParameter(params[1])
	p3 := vector.GenerateFunctionStrParameter(params[2])

	if selectList.IgnoreAllRow() {
		rs.AddNullRange(0, uint64(length))
		return nil
	}

	for i := uint64(0); i < uint64(length); i++ {
		fn, isnull := p2.GetStrValue(i)
		if isnull {
			rs.AppendBytes(nil, true)
			continue
		}
		arg, isnull := p3.GetStrValue(i)
		if isnull {
			rs.AppendBytes(nil, true)
			continue
		}

		_, res, err := plugin.CallWithContext(ctx, string(fn), arg)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			if isTry {
				rs.AppendBytes(nil, true)
			} else {
				return err
			}
		} else {
			rs.AppendBytes(res, false)
		}
	}
	return nil
}
