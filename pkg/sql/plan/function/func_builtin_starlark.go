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

package function

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	ujson "github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.starlark.net/starlark"
	"go.starlark.net/syntax"
	"go.uber.org/zap"
)

// STARLARK calls main with a string argument and returns the Starlark
// representation of its result. TRY_STARLARK maps call errors to SQL NULL.
// Invalid programs and result storage failures fail the entire evaluation.
type opBuiltInStarlark struct {
	th *starlark.Thread
	fn starlark.Value
}

func newOpBuiltInStarlark() *opBuiltInStarlark {
	return &opBuiltInStarlark{}
}

func (op *opBuiltInStarlark) buildFn(proc *process.Process, program string) error {
	if op.fn != nil {
		return nil
	}

	op.th = &starlark.Thread{
		Print: func(thread *starlark.Thread, msg string) {
			logutil.Info("starlark", zap.String("msg", msg))
		},
	}

	moJq := func(thread *starlark.Thread, fn *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		var jq string
		var data string
		if err := starlark.UnpackPositionalArgs("jq", args, kwargs, 2, &jq, &data); err != nil {
			return nil, err
		}

		res, err := ujson.RunJQOnString(jq, data)
		if err != nil {
			return nil, err
		}

		bs := ujson.MustMarshal(res)
		return starlark.String(string(bs)), nil
	}

	predeclared := starlark.StringDict{
		"jq": starlark.NewBuiltin("jq", moJq),
	}

	globals, err := starlark.ExecFileOptions(
		&syntax.FileOptions{
			While:           true,
			TopLevelControl: true,
			GlobalReassign:  true,
			Recursion:       true,
		},
		op.th,
		"",
		program,
		predeclared,
	)
	if err != nil {
		return err
	}

	if globals["main"] == nil {
		return moerr.NewInvalidInput(proc.Ctx, "failed to parse starlark program")
	}

	op.fn = globals["main"]
	return nil
}

func (op *opBuiltInStarlark) starlark(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int) error {
	return op.tryStarlarkImpl(params, result, proc, length, false)
}

func (op *opBuiltInStarlark) tryStarlark(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int) error {
	return op.tryStarlarkImpl(params, result, proc, length, true)
}

func (op *opBuiltInStarlark) tryStarlarkImpl(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, isTry bool) error {
	p1 := vector.GenerateFunctionStrParameter(params[0])
	if !params[0].IsConst() {
		return moerr.NewInvalidInput(proc.Ctx, "starlark code must be constant.")
	}
	code, isnull := p1.GetStrValue(0)
	if isnull {
		return moerr.NewInvalidInput(proc.Ctx, "starlark code cannot be null.")
	}
	if err := op.buildFn(proc, string(code)); err != nil {
		return err
	}

	rs := vector.MustFunctionResult[types.Varlena](result)
	parg := vector.GenerateFunctionStrParameter(params[1])

	for i := uint64(0); i < uint64(length); i++ {
		arg, isNull := parg.GetStrValue(i)
		var value []byte
		if !isNull {
			res, err := starlark.Call(op.th, op.fn, starlark.Tuple{starlark.String(string(arg))}, nil)
			if err != nil && !isTry {
				return err
			}
			isNull = err != nil || res == nil
			if !isNull {
				value = []byte(res.String())
			}
		}
		if err := rs.AppendBytes(value, isNull); err != nil {
			return err
		}
	}
	return nil
}
