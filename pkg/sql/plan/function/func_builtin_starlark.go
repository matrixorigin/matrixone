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
	"context"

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

const starlarkQueryContext = "query-context"

var starlarkBuiltins = starlark.StringDict{
	"jq": starlark.NewBuiltin("jq", starlarkJQ),
}

type opBuiltInStarlark struct {
	program string
	fn      starlark.Value
}

func newOpBuiltInStarlark() *opBuiltInStarlark {
	return &opBuiltInStarlark{}
}

func starlarkJQ(thread *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	var jq, data string
	if err := starlark.UnpackPositionalArgs("jq", args, kwargs, 2, &jq, &data); err != nil {
		return nil, err
	}
	ctx := thread.Local(starlarkQueryContext).(context.Context)
	res, err := ujson.RunJQOnStringWithContext(ctx, jq, data)
	if err != nil {
		return nil, err
	}
	return starlark.String(ujson.MustMarshal(res)), nil
}

func (op *opBuiltInStarlark) buildFn(ctx context.Context, thread *starlark.Thread, program string) error {
	globals, err := starlark.ExecFileOptions(&syntax.FileOptions{
		While:           true,
		TopLevelControl: true,
		GlobalReassign:  true,
		Recursion:       true,
	}, thread, "", program, starlarkBuiltins)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if err != nil {
		return err
	}
	if globals["main"] == nil {
		return moerr.NewInvalidInput(ctx, "failed to parse starlark program")
	}
	// ExecFileOptions freezes the globals. The cached function does not own a
	// query context or thread, so it can be used by the next evaluation.
	op.program, op.fn = program, globals["main"]
	return nil
}

func (op *opBuiltInStarlark) starlark(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, selectList *FunctionSelectList) error {
	return op.tryStarlarkImpl(params, result, proc, length, selectList, false)
}

func (op *opBuiltInStarlark) tryStarlark(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, selectList *FunctionSelectList) error {
	return op.tryStarlarkImpl(params, result, proc, length, selectList, true)
}

func (op *opBuiltInStarlark) tryStarlarkImpl(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, selectList *FunctionSelectList, isTry bool) error {
	p1 := vector.GenerateFunctionStrParameter(params[0])
	if !params[0].IsConst() {
		return moerr.NewInvalidInput(proc.Ctx, "starlark code must be constant.")
	}
	code, isnull := p1.GetStrValue(0)
	if isnull {
		return moerr.NewInvalidInput(proc.Ctx, "starlark code cannot be null.")
	}
	ctx := proc.Ctx
	if err := ctx.Err(); err != nil {
		return err
	}
	thread := &starlark.Thread{
		Print: func(_ *starlark.Thread, msg string) {
			logutil.Info("starlark", zap.String("msg", msg))
		},
	}
	thread.SetLocal(starlarkQueryContext, ctx)
	stop := context.AfterFunc(ctx, func() { thread.Cancel(ctx.Err().Error()) })
	defer stop()
	if op.fn == nil || op.program != string(code) {
		if err := op.buildFn(ctx, thread, string(code)); err != nil {
			return err
		}
	}

	rs := vector.MustFunctionResult[types.Varlena](result)
	parg := vector.GenerateFunctionStrParameter(params[1])

	for i := uint64(0); i < uint64(length); i++ {
		arg, isnull := parg.GetStrValue(i)
		if isnull {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		res, err := starlark.Call(thread, op.fn, starlark.Tuple{starlark.String(string(arg))}, nil)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			if !isTry {
				return err
			}
			res = nil
		}

		if res == nil {
			err = rs.AppendBytes(nil, true)
		} else {
			err = rs.AppendBytes([]byte(res.String()), false)
		}
		if err != nil {
			return err
		}
	}
	return nil
}
