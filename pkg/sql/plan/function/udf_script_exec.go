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

package function

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/matrixorigin/matrixone/pkg/xcall/registry"
)

// isScriptRoutineCall reports whether f is a call of a Starlark or jq
// function: its RoutineCall carries the body it runs.
func isScriptRoutineCall(f *plan.Function) bool {
	return f.GetRoutineCall() != nil && IsScriptLanguage(f.RoutineCall.Language)
}

// scriptCall is the execution of a script routine call: the body, bound to
// its language's runtime on the first call, and kept across statements.
type scriptCall struct {
	runtime  registry.Runtime
	def      registry.Definition
	callable registry.Callable
	// single is the out of a single-value call, reused.
	single []vector.FunctionResultWrapper
}

func newScriptCall(f *plan.Function) (*scriptCall, error) {
	call := f.RoutineCall
	runtime, err := scriptRuntime(call.Language)
	if err != nil {
		return nil, err
	}
	body := call.GetSql().GetBody()
	if body == "" {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s routine call has no body", ScriptLanguageLabel(call.Language))
	}
	def := registry.Definition{Language: call.Language, Body: body, ArgTypes: make([]types.Type, len(call.ArgumentTypes))}
	for i, typ := range call.ArgumentTypes {
		def.ArgTypes[i] = types.MustTypeFromPlan(*typ)
	}
	if f.ValueIndex == 0 {
		def.ReturnTypes = []types.Type{types.MustTypeFromPlan(call.ReturnType)}
	} else {
		def.ReturnTypes = make([]types.Type, len(f.ReturnTypes))
		for i, typ := range f.ReturnTypes {
			def.ReturnTypes[i] = types.MustTypeFromPlan(*typ)
		}
	}
	return &scriptCall{runtime: runtime, def: def, single: make([]vector.FunctionResultWrapper, 1)}, nil
}

func (s *scriptCall) eval(params []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	s.single[0] = result
	err := s.evalMulti(params, s.single, proc, length)
	s.single[0] = nil
	return err
}

func (s *scriptCall) evalMulti(params []*vector.Vector, results []vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if s.callable == nil {
		callable, err := s.runtime.Bind(proc.Ctx, s.def)
		if err != nil {
			return err
		}
		s.callable = callable
	}
	return s.callable.Call(proc.Ctx, params, length, results)
}

// reset ends the statement; the bound body is kept.
func (s *scriptCall) reset() error {
	if s.callable != nil {
		s.callable.Reset()
	}
	return nil
}

func (s *scriptCall) free() error {
	if s.callable != nil {
		s.callable.Free()
		s.callable = nil
	}
	return nil
}

// output evaluates every row and returns the callable's own result, for a
// runtime whose Hints say Output.
func (s *scriptCall) output(params []*vector.Vector, proc *process.Process, length int) (*vector.Vector, error) {
	if s.callable == nil {
		callable, err := s.runtime.Bind(proc.Ctx, s.def)
		if err != nil {
			return nil, err
		}
		s.callable = callable
	}
	o, ok := s.callable.(registry.Outputter)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtxf("%s routine call has no output", ScriptLanguageLabel(s.def.Language))
	}
	return o.Output(proc.Ctx, params, length)
}

func (s *scriptCall) retainedBytes() uint64 {
	if s.callable == nil {
		return 0
	}
	return s.callable.RetainedBytes()
}

// StrictRoutineCall reports whether f calls a RETURNS NULL ON NULL INPUT
// routine.
func StrictRoutineCall(f *plan.Function) bool {
	return f.GetRoutineCall().GetNullPolicy() == udf.NullReturnNull
}

// hints are the runtime's hints for the call's definition, if it has any.
func (s *scriptCall) hints() registry.Hints {
	if h, ok := s.runtime.(registry.Hinted); ok {
		return h.Hints(s.def)
	}
	return registry.Hints{}
}

// scriptExecution is the execution of the script routine call f. A STRICT
// call is not given the rows with a NULL argument unless its runtime answers
// them itself.
func scriptExecution(f *plan.Function) (Execution, error) {
	var e Execution
	var hints registry.Hints
	if f.ValueIndex == 0 {
		s, err := newScriptCall(f)
		if err != nil {
			return Execution{}, err
		}
		hints = s.hints()
		e = Execution{Eval: s.eval, Reset: s.reset, Free: s.free, Retained: s.retainedBytes}
		if hints.Output {
			e.Output = s.output
		}
	} else {
		v, err := scriptValueCall(f, nil)
		if err != nil {
			return Execution{}, err
		}
		hints = v.script.hints()
		e = Execution{Eval: v.Eval, Reset: v.Reset, Free: v.Free, Retained: v.retainedBytes}
	}
	if StrictRoutineCall(f) {
		e.Strict, e.SkipNullRows = true, !hints.NullRows
	}
	return e, nil
}
