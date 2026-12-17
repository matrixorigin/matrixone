// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf"
	jqudf "github.com/matrixorigin/matrixone/pkg/udf/jq"
	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/matrixorigin/matrixone/pkg/xcall/registry"
)

// Script languages (Starlark, jq) define a function by a body the CN runs
// itself: their runtimes (pkg/udf/starlark, pkg/udf/jq) are registered in
// pkg/xcall/registry, and a call binds as a routine call that the expression
// executor runs over the runtime's callable.

// The built-ins of the script languages. A call binds as a routine call that
// carries its language's built-in id, and the executor runs it on the
// language's runtime. Before, a call was built-in(body, NULL of the return
// type, args cast to the declared types); a partition expression stored then
// still holds one, which the built-in runs on the same runtime.
const (
	StarlarkUdfFunctionName = "__mo_starlark_udf"
	JqUdfFunctionName       = "__mo_jq_udf"
)

// ScriptUdfFunctionID is the id and name of the built-in of a script
// language, which a call of a function of the language carries.
func ScriptUdfFunctionID(language string) (int32, string, error) {
	switch language {
	case udf.LanguageStarlark:
		return STARLARK_UDF, StarlarkUdfFunctionName, nil
	case udf.LanguageJq:
		return JQ_UDF, JqUdfFunctionName, nil
	}
	return 0, "", udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %q is not a script language", language)
}

// IsScriptLanguage reports whether language is a script language.
func IsScriptLanguage(language string) bool {
	return language == udf.LanguageStarlark || language == udf.LanguageJq
}

// IsScriptUdfBuiltin reports whether name is the built-in of a script
// language or the aggregate of a user-defined aggregate. Those built-ins run
// whatever body they are given, so SQL text may not call them.
func IsScriptUdfBuiltin(name string) bool {
	name = strings.ToLower(name)
	return name == StarlarkUdfFunctionName || name == JqUdfFunctionName || name == UdaFunctionName
}

// ScriptLanguageLabel is the language's name in messages.
func ScriptLanguageLabel(language string) string {
	switch language {
	case udf.LanguageSQL:
		return "SQL"
	case udf.LanguageStarlark:
		return "Starlark"
	case udf.LanguagePython:
		return "Python"
	}
	return language
}

// scriptTypeSupported is the type check of a script language.
func scriptTypeSupported(language string) func(types.T) bool {
	if language == udf.LanguageJq {
		return jqudf.TypeSupported
	}
	return starlarkudf.TypeSupported
}

// CheckScriptSignature rejects a declaration whose argument or return type
// the language cannot exchange.
func CheckScriptSignature(language string, args []types.Type, ret types.Type) error {
	return udf.CheckScriptTypes(ScriptLanguageLabel(language), scriptTypeSupported(language), args, []types.Type{ret})
}

// scriptRuntime is the registered runtime of a script language.
func scriptRuntime(language string) (registry.Runtime, error) {
	if IsScriptLanguage(language) {
		if runtime, ok := registry.Lookup(language); ok {
			return runtime, nil
		}
	}
	return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %q is not a script language", language)
}

// NewScriptRoutineBody returns the catalog body of a script function after
// its runtime has checked it the way the first call will. mode is SCALAR,
// VECTOR or empty (SCALAR).
func NewScriptRoutineBody(
	ctx context.Context, language, handler, source, mode string, argNames []string, argTypes []types.Type, returns []ReturnValue,
) (string, error) {
	runtime, err := scriptRuntime(language)
	if err != nil {
		return "", err
	}
	if mode != udf.ModeVector {
		mode = ""
	}
	var body string
	switch language {
	case udf.LanguageStarlark:
		starlarkBody := starlarkudf.NewBody(handler, source)
		starlarkBody.Returns, starlarkBody.Mode = returns, mode
		body, err = starlarkudf.EncodeBody(starlarkBody)
	case udf.LanguageJq:
		if handler != "" {
			return "", moerr.NewInvalidInputNoCtx("jq functions take no HANDLER")
		}
		jqBody := jqudf.NewBody(source, argNames)
		jqBody.Returns, jqBody.Mode = returns, mode
		body, err = jqudf.EncodeBody(jqBody)
	}
	if err != nil {
		return "", moerr.NewInvalidInputNoCtxf("%v", err)
	}
	returnTypes := make([]types.Type, len(returns))
	for i, v := range returns {
		returnTypes[i] = v.Type()
	}
	if err := runtime.Validate(ctx, registry.Definition{Language: language, Body: body, ArgTypes: argTypes, ReturnTypes: returnTypes}); err != nil {
		return "", err
	}
	return body, nil
}

// DecodeScriptRoutineBody checks that raw is a catalog body of language.
func DecodeScriptRoutineBody(language, raw string) error {
	var err error
	switch language {
	case udf.LanguageStarlark:
		_, err = starlarkudf.DecodeBody(raw)
	case udf.LanguageJq:
		_, err = jqudf.DecodeBody(raw)
	default:
		err = udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %q is not a script language", language)
	}
	return err
}

// InProcessRoutineFingerprint is the revision integrity key of a language that
// uses the in-process revision contract (see udf.InProcessDefinitionSchemaVersion).
func InProcessRoutineFingerprint(language, body, argTypes, returnType string) (string, error) {
	switch language {
	case udf.LanguageSQL:
		return SQLRoutineFingerprint(body, argTypes, returnType)
	case udf.LanguageStarlark, udf.LanguageJq:
		runtime, err := scriptRuntime(language)
		if err != nil {
			return "", err
		}
		return runtime.Fingerprint(body, argTypes, returnType)
	case udf.LanguageAggregate:
		if !json.Valid([]byte(body)) {
			return "", udferr.Newf("aggregate definition is not valid JSON")
		}
		return udf.RoutineFingerprint("matrixone-aggregate-definition", udf.AggregateDefinitionSchemaVersion, body, argTypes, returnType)
	case udf.LanguageCallback:
		if !json.Valid([]byte(body)) {
			return "", udferr.Newf("table function definition is not valid JSON")
		}
		return udf.RoutineFingerprint("matrixone-table-callback-definition", udf.CallbackDefinitionSchemaVersion, body, argTypes, returnType)
	}
	return "", udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: language %q has no in-process revision contract", language)
}

// scriptUdfTypeCheck returns the overload check of a script built-in:
// (body string, return carrier, args...) where every type after the body is
// one the language exchanges.
func scriptUdfTypeCheck(supported func(types.T) bool) func([]overload, []types.Type) checkResult {
	return func(_ []overload, inputs []types.Type) checkResult {
		if len(inputs) < 2 || !inputs[0].Oid.IsMySQLString() {
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		}
		for _, typ := range inputs[1:] {
			if !supported(typ.Oid) {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
		}
		return newCheckResultWithSuccess(0)
	}
}

// opScriptUdfAlias evaluates a script built-in of a stored expression: it
// binds the constant body to the language's runtime on the first batch.
type opScriptUdfAlias struct {
	language string
	callable registry.Callable
	// single is the out of a single-value call, reused.
	single []vector.FunctionResultWrapper
}

func newOpScriptUdfAlias(language string) *opScriptUdfAlias {
	return &opScriptUdfAlias{language: language, single: make([]vector.FunctionResultWrapper, 1)}
}

func (op *opScriptUdfAlias) bind(proc *process.Process, params []*vector.Vector, results []vector.FunctionResultWrapper) error {
	if op.callable != nil {
		return nil
	}
	ctx := proc.Ctx
	if len(params) < 2 || !params[0].IsConst() || params[0].IsConstNull() {
		return moerr.NewInternalErrorf(ctx, "%s function call has no constant body", ScriptLanguageLabel(op.language))
	}
	runtime, err := scriptRuntime(op.language)
	if err != nil {
		return err
	}
	raw, _ := vector.GenerateFunctionStrParameter(params[0]).GetStrValue(0)
	def := registry.Definition{Language: op.language, Body: string(raw)}
	for _, arg := range params[2:] {
		def.ArgTypes = append(def.ArgTypes, *arg.GetType())
	}
	for _, result := range results {
		def.ReturnTypes = append(def.ReturnTypes, *result.GetResultVector().GetType())
	}
	op.callable, err = runtime.Bind(ctx, def)
	return err
}

func (op *opScriptUdfAlias) eval(params []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	op.single[0] = result
	defer func() { op.single[0] = nil }()
	return op.evalMulti(params, op.single, proc, length)
}

func (op *opScriptUdfAlias) evalMulti(params []*vector.Vector, results []vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if err := op.bind(proc, params, results); err != nil {
		return err
	}
	return op.callable.Call(proc.Ctx, params[2:], length, results)
}

func (op *opScriptUdfAlias) free() error {
	if op.callable != nil {
		op.callable.Free()
		op.callable = nil
	}
	return nil
}
