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
	"net/url"

	extism "github.com/extism/go-sdk"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/datalink"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/tetratelabs/wazero"
)

// buildWasm loads the image from an HTTP URL or a datalink.
func buildWasm(proc *process.Process, wasmurl string) (*extism.Plugin, error) {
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
	// Enable guest interruption when the process context has a deadline.
	// Calls without a deadline retain the default runtime configuration.
	if _, timed := proc.Ctx.Deadline(); timed {
		config.RuntimeConfig = wazero.NewRuntimeConfig().WithCloseOnContextDone(true)
	}
	return extism.NewPlugin(proc.Ctx, manifest, config, nil)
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
