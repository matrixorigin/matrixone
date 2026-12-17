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
	"crypto/sha256"
	"encoding/hex"
	"io"
	"math"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// Script languages (Starlark, jq) define a function by a body the CN runs
// itself. Each has a JSON catalog body, a fingerprint, the types it can
// exchange and an internal built-in that a call binds to:
// built-in(body, NULL of the return type, args cast to the declared types).

// IsScriptLanguage reports whether language is a script language.
func IsScriptLanguage(language string) bool {
	return language == udf.LanguageStarlark || language == udf.LanguageJq
}

// ScriptUdfFunctionName is the built-in a call of a script function binds to.
func ScriptUdfFunctionName(language string) (string, error) {
	switch language {
	case udf.LanguageStarlark:
		return StarlarkUdfFunctionName, nil
	case udf.LanguageJq:
		return JqUdfFunctionName, nil
	}
	return "", udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %q is not a script language", language)
}

// IsScriptUdfBuiltin reports whether name is the built-in of a script
// language or the aggregate of a user-defined aggregate. Those built-ins run
// whatever body they are given, so only the routine binder may call them; SQL
// text may not.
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

// CheckScriptSignature rejects a declaration whose argument or return type
// the language cannot exchange.
func CheckScriptSignature(language string, args []types.Type, ret types.Type) error {
	supported := StarlarkTypeSupported
	if language == udf.LanguageJq {
		supported = JqTypeSupported
	}
	label := ScriptLanguageLabel(language)
	for i, arg := range args {
		if !supported(arg.Oid) {
			return moerr.NewNotSupportedNoCtxf("%s function argument %d of type %s", label, i+1, arg.String())
		}
	}
	if !supported(ret.Oid) {
		return moerr.NewNotSupportedNoCtxf("%s function return type %s", label, ret.String())
	}
	return nil
}

// NewScriptRoutineBody returns the catalog body of a script function after
// checking it the way the first call will.
func NewScriptRoutineBody(
	ctx context.Context, language, handler, source string, argNames []string, argTypes []types.Type, returns []ReturnValue,
) (string, error) {
	switch language {
	case udf.LanguageStarlark:
		starlarkBody := NewStarlarkRoutineBody(handler, source)
		starlarkBody.Returns = returns
		body, err := EncodeStarlarkRoutineBody(starlarkBody)
		if err != nil {
			return "", moerr.NewInvalidInputNoCtxf("%v", err)
		}
		if err := ValidateStarlarkRoutine(ctx, body, len(argTypes)); err != nil {
			return "", err
		}
		return body, nil
	case udf.LanguageJq:
		if handler != "" {
			return "", moerr.NewInvalidInputNoCtx("jq functions take no HANDLER")
		}
		jq := NewJqRoutineBody(source, argNames)
		jq.Returns = returns
		body, err := EncodeJqRoutineBody(jq)
		if err != nil {
			return "", moerr.NewInvalidInputNoCtxf("%v", err)
		}
		if _, err := compileJqRoutine(ctx, jq); err != nil {
			return "", err
		}
		return body, nil
	}
	return "", udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %q is not a script language", language)
}

// DecodeScriptRoutineBody checks that raw is a catalog body of language.
func DecodeScriptRoutineBody(language, raw string) error {
	switch language {
	case udf.LanguageStarlark:
		_, err := DecodeStarlarkRoutineBody(raw)
		return err
	case udf.LanguageJq:
		_, err := DecodeJqRoutineBody(raw)
		return err
	}
	return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %q is not a script language", language)
}

// InProcessRoutineFingerprint is the revision integrity key of a language that
// uses the in-process revision contract (see udf.InProcessDefinitionSchemaVersion).
func InProcessRoutineFingerprint(language, body, argTypes, returnType string) (string, error) {
	switch language {
	case udf.LanguageSQL:
		return SQLRoutineFingerprint(body, argTypes, returnType)
	case udf.LanguageStarlark:
		return StarlarkRoutineFingerprint(body, argTypes, returnType)
	case udf.LanguageJq:
		return JqRoutineFingerprint(body, argTypes, returnType)
	case udf.LanguageAggregate:
		if !json.Valid([]byte(body)) {
			return "", udferr.Newf("aggregate definition is not valid JSON")
		}
		return scriptRoutineFingerprint("matrixone-aggregate-definition", udf.AggregateDefinitionSchemaVersion, body, argTypes, returnType)
	case udf.LanguageCallback:
		if !json.Valid([]byte(body)) {
			return "", udferr.Newf("table function definition is not valid JSON")
		}
		return scriptRoutineFingerprint("matrixone-table-callback-definition", udf.CallbackDefinitionSchemaVersion, body, argTypes, returnType)
	}
	return "", udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: language %q has no in-process revision contract", language)
}

// scriptRoutineFingerprint hashes a script revision's catalog body, stored
// argument types and return type under a per-language domain.
func scriptRoutineFingerprint(domain string, schemaVersion int, body, argTypes, returnType string) (string, error) {
	if returnType == "" {
		return "", udferr.Newf("routine definition is incomplete")
	}
	encoded, err := json.Marshal(struct {
		SchemaVersion int    `json:"schema_version"`
		Body          string `json:"body"`
		ArgTypes      string `json:"arg_types"`
		ReturnType    string `json:"return_type"`
	}{
		SchemaVersion: schemaVersion,
		Body:          body,
		ArgTypes:      argTypes,
		ReturnType:    returnType,
	})
	if err != nil {
		return "", errutil.Wrapf(err, "marshal routine definition")
	}
	digest := sha256.New()
	digest.Write([]byte(domain + "\x00"))
	digest.Write(encoded)
	return hex.EncodeToString(digest.Sum(nil)), nil
}

// scriptFloatInRange reports whether f is a finite value within max. A
// script's integer may exceed every float (it converts to infinity), and a
// script can compute infinity or NaN; SQL FLOAT and DOUBLE hold neither.
func scriptFloatInRange(f, max float64) bool {
	return !math.IsNaN(f) && math.Abs(f) <= max
}

// decodeStrictJSON decodes the one JSON value in raw into v, rejecting
// unknown fields and trailing values: a catalog body is what runs.
func decodeStrictJSON(raw string, v any, what string) error {
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(v); err != nil {
		return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: %s routine body is malformed", what)
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s routine body contains more than one JSON value", what)
	}
	return nil
}

// scriptUdfTypeCheck returns the overload check of a script built-in:
// (body string, return carrier, args...) where every type after the body is
// one the language exchanges. The binder casts the arguments first.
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
