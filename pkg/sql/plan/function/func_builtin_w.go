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
	"net/url"
	"runtime"

	extism "github.com/extism/go-sdk"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/datalink"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/samber/lo"
	"github.com/tetratelabs/wazero"
	"golang.org/x/sync/semaphore"
)

// Native compilation may continue after its query has expired. Limit how many
// deadline-bearing calls can initialize modules, including those still draining.
var wasmInitSlots = semaphore.NewWeighted(int64(runtime.GOMAXPROCS(0)))

// buildWasm loads the image from an HTTP URL or a datalink.
func buildWasm(proc *process.Process, wasmurl string) (*extism.Plugin, error) {
	ctx := proc.Ctx
	_, timed := ctx.Deadline()
	ownsSlot := false
	if timed {
		if err := wasmInitSlots.Acquire(ctx, 1); err != nil {
			return nil, err
		}
		ownsSlot = true
		defer func() {
			if ownsSlot {
				wasmInitSlots.Release(1)
			}
		}()
	}
	u, err := url.Parse(wasmurl)
	if err != nil {
		return nil, err
	}

	var manifest extism.Manifest
	if u.Scheme == "http" || u.Scheme == "https" {
		// manifest is created from wasm url.
		manifest = extism.Manifest{
			Wasm: []extism.Wasm{
				extism.WasmUrl{
					Url: wasmurl,
				},
			},
		}
	} else {
		// treat as datalink
		wasmdl, err := datalink.NewDatalink(wasmurl, proc)
		if err != nil {
			return nil, err
		}
		image, err := wasmdl.GetBytes(proc)
		if err != nil {
			return nil, err
		}
		manifest = extism.Manifest{
			Wasm: []extism.Wasm{
				extism.WasmData{
					Data: image,
				},
			},
		}
	}

	// enable wasi: tinygo build wasm need wasi.
	config := extism.PluginConfig{
		EnableWasi: true,
	}
	if !timed {
		return extism.NewPlugin(ctx, manifest, config, nil)
	}

	config.RuntimeConfig = wazero.NewRuntimeConfig().WithCloseOnContextDone(true)
	// The constructor consumes only the owned manifest. Datalink access and
	// its process dependencies have already been handled by this goroutine.
	ownsSlot = false
	return awaitWasmInit(ctx, wasmInitSlots, func() (*extism.Plugin, error) {
		return extism.NewPlugin(ctx, manifest, config, nil)
	})
}

// awaitWasmInit takes ownership of one acquired slot. The unbuffered handoff
// transfers the plugin to the caller or leaves cleanup with the constructor.
func awaitWasmInit(
	ctx context.Context, slots *semaphore.Weighted, init func() (*extism.Plugin, error),
) (*extism.Plugin, error) {
	type outcome struct {
		plugin *extism.Plugin
		err    error
	}
	done := make(chan outcome)
	go func() {
		defer slots.Release(1)
		var out outcome
		if out.err = ctx.Err(); out.err == nil {
			// Extism uses MustInstantiate for WASI initialization. Contain SDK
			// panics here because this goroutine outlives a canceled query.
			if value, ok := lo.TryWithErrorValue(func() error {
				out.plugin, out.err = init()
				return nil
			}); !ok {
				out.err = moerr.ConvertPanicError(ctx, value)
			}
		}
		select {
		case done <- out:
		case <-ctx.Done():
			if out.plugin != nil {
				_ = out.plugin.Close()
			}
		}
	}()
	select {
	case out := <-done:
		return out.plugin, out.err
	case <-ctx.Done():
		return nil, ctx.Err()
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
