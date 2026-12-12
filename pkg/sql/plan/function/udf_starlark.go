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
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.starlark.net/starlark"
	"go.starlark.net/syntax"
)

// A Starlark function (CREATE FUNCTION ... LANGUAGE starlark) runs inside the
// CN on the starlark-go interpreter. The catalog stores a StarlarkRoutineBody;
// the binder turns a call into StarlarkUdfFunctionName(body, ret, args...),
// whose operator compiles the body once and calls the handler once per row.
//
// The handler sees only the Starlark universe: no SQL, no I/O, no clock. Module
// globals are frozen after the body runs, so one row cannot change what the
// next row sees.

// DefaultStarlarkHandler is the entry point used when CREATE FUNCTION has no
// HANDLER clause.
const DefaultStarlarkHandler = "main"

// StarlarkUdfFunctionName is the built-in a Starlark function call binds to.
// Its arguments are the catalog body (a constant), a NULL of the return type,
// and the call's arguments already cast to the declared types.
const StarlarkUdfFunctionName = "__mo_starlark_udf"

// StarlarkRoutineBody is the catalog body of a Starlark function.
type StarlarkRoutineBody struct {
	DefinitionSchemaVersion int    `json:"definition_schema_version"`
	Handler                 string `json:"handler"`
	Source                  string `json:"source"`
}

func NewStarlarkRoutineBody(handler, source string) StarlarkRoutineBody {
	if handler == "" {
		handler = DefaultStarlarkHandler
	}
	return StarlarkRoutineBody{
		DefinitionSchemaVersion: udf.StarlarkDefinitionSchemaVersion,
		Handler:                 handler,
		Source:                  source,
	}
}

func (body StarlarkRoutineBody) Validate() error {
	if body.DefinitionSchemaVersion != udf.StarlarkDefinitionSchemaVersion {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Starlark definition schema %d is not supported", body.DefinitionSchemaVersion)
	}
	if !isStarlarkIdentifier(body.Handler) {
		return udferr.Newf("Starlark handler %q is not an identifier", body.Handler)
	}
	if strings.TrimSpace(body.Source) == "" {
		return udferr.Newf("Starlark function body is empty")
	}
	if !utf8.ValidString(body.Source) {
		return udferr.Newf("Starlark function body is not valid UTF-8")
	}
	return nil
}

func isStarlarkIdentifier(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		letter := r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
		if !letter && (i == 0 || r < '0' || r > '9') {
			return false
		}
	}
	return true
}

// EncodeStarlarkRoutineBody returns the catalog form of body.
func EncodeStarlarkRoutineBody(body StarlarkRoutineBody) (string, error) {
	if err := body.Validate(); err != nil {
		return "", err
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return "", errutil.Wrapf(err, "marshal Starlark routine body")
	}
	if len(encoded) > types.MaxStringSize {
		return "", udferr.Newf("Starlark function body exceeds the %d-byte catalog limit", types.MaxStringSize)
	}
	return string(encoded), nil
}

// DecodeStarlarkRoutineBody decodes the one catalog form a Starlark function
// may have. Unknown fields and trailing values are rejected: the catalog body
// is what runs.
func DecodeStarlarkRoutineBody(raw string) (StarlarkRoutineBody, error) {
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	var body StarlarkRoutineBody
	if err := decoder.Decode(&body); err != nil {
		return StarlarkRoutineBody{}, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: Starlark routine body is malformed")
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		return StarlarkRoutineBody{}, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Starlark routine body contains more than one JSON value")
	}
	if err := body.Validate(); err != nil {
		return StarlarkRoutineBody{}, err
	}
	return body, nil
}

// StarlarkRoutineFingerprint is the integrity key of a Starlark revision. It
// covers the catalog body (handler and source), the stored argument types and
// the return type, under a domain separate from SQL's.
func StarlarkRoutineFingerprint(body, argTypes, returnType string) (string, error) {
	if _, err := DecodeStarlarkRoutineBody(body); err != nil {
		return "", err
	}
	if returnType == "" {
		return "", udferr.Newf("Starlark routine definition is incomplete")
	}
	encoded, err := json.Marshal(struct {
		SchemaVersion int    `json:"schema_version"`
		Body          string `json:"body"`
		ArgTypes      string `json:"arg_types"`
		ReturnType    string `json:"return_type"`
	}{
		SchemaVersion: udf.StarlarkDefinitionSchemaVersion,
		Body:          body,
		ArgTypes:      argTypes,
		ReturnType:    returnType,
	})
	if err != nil {
		return "", errutil.Wrapf(err, "marshal Starlark routine definition")
	}
	digest := sha256.New()
	digest.Write([]byte("matrixone-starlark-udf-definition\x00"))
	digest.Write(encoded)
	return hex.EncodeToString(digest.Sum(nil)), nil
}

// InProcessRoutineFingerprint is the revision integrity key of a language that
// uses the in-process revision contract (see udf.InProcessDefinitionSchemaVersion).
func InProcessRoutineFingerprint(language, body, argTypes, returnType string) (string, error) {
	switch language {
	case udf.LanguageSQL:
		return SQLRoutineFingerprint(body, argTypes, returnType)
	case udf.LanguageStarlark:
		return StarlarkRoutineFingerprint(body, argTypes, returnType)
	}
	return "", udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: language %q has no in-process revision contract", language)
}

// StarlarkTypeSupported reports whether a Starlark function may take or
// return a value of type t.
func StarlarkTypeSupported(t types.T) bool {
	// typeswitch:partial Starlark functions exchange bool, integer, float and character-string values only.
	switch t {
	case types.T_bool,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_char, types.T_varchar, types.T_text:
		return true
	}
	return false
}

// CheckStarlarkSignature rejects a declaration whose argument or return type
// has no Starlark mapping.
func CheckStarlarkSignature(args []types.Type, ret types.Type) error {
	for i, arg := range args {
		if !StarlarkTypeSupported(arg.Oid) {
			return moerr.NewNotSupportedNoCtxf("Starlark function argument %d of type %s", i+1, arg.String())
		}
	}
	if !StarlarkTypeSupported(ret.Oid) {
		return moerr.NewNotSupportedNoCtxf("Starlark function return type %s", ret.String())
	}
	return nil
}

var starlarkUdfFileOptions = syntax.FileOptions{
	While:           true,
	TopLevelControl: true,
	GlobalReassign:  true,
	Recursion:       true,
}

// starlarkRoutine is a compiled Starlark function. Its globals are frozen, so
// one value may be called from several threads.
type starlarkRoutine struct {
	handler string
	fn      starlark.Callable
}

func newStarlarkThread() *starlark.Thread {
	// Print is discarded: a per-row print would be an unbounded log.
	return &starlark.Thread{Name: "starlark-udf", Print: func(*starlark.Thread, string) {}}
}

// runStarlark runs f on a fresh thread that ctx cancels.
func runStarlark[T any](ctx context.Context, f func(*starlark.Thread) (T, error)) (T, error) {
	thread := newStarlarkThread()
	stop := context.AfterFunc(ctx, func() { thread.Cancel(context.Cause(ctx).Error()) })
	defer stop()
	return f(thread)
}

// compileStarlarkRoutine runs the body's top level and returns its handler,
// which must accept nargs positional arguments.
func compileStarlarkRoutine(ctx context.Context, body StarlarkRoutineBody, nargs int) (*starlarkRoutine, error) {
	globals, err := runStarlark(ctx, func(thread *starlark.Thread) (starlark.StringDict, error) {
		return starlark.ExecFileOptions(&starlarkUdfFileOptions, thread, "<starlark udf>", body.Source, nil)
	})
	if err != nil {
		return nil, starlarkError(ctx, body.Handler, err)
	}
	globals.Freeze()
	value, ok := globals[body.Handler]
	if !ok {
		return nil, moerr.NewInvalidInputf(ctx, "Starlark function body does not define handler %q", body.Handler)
	}
	fn, ok := value.(starlark.Callable)
	if !ok {
		return nil, moerr.NewInvalidInputf(ctx, "Starlark handler %q is a %s, not a function", body.Handler, value.Type())
	}
	if def, ok := fn.(*starlark.Function); ok {
		positional := def.NumParams() - def.NumKwonlyParams()
		if def.HasVarargs() {
			positional--
		}
		if def.HasKwargs() {
			positional--
		}
		required := 0
		for i := 0; i < positional; i++ {
			if def.ParamDefault(i) == nil {
				required++
			}
		}
		for i := positional; i < positional+def.NumKwonlyParams(); i++ {
			if def.ParamDefault(i) == nil {
				// Calls pass arguments by position only.
				return nil, moerr.NewInvalidInputf(ctx, "Starlark handler %q has a required keyword-only parameter", body.Handler)
			}
		}
		if required > nargs || (positional < nargs && !def.HasVarargs()) {
			return nil, moerr.NewInvalidInputf(ctx, "Starlark handler %q cannot be called with %d arguments", body.Handler, nargs)
		}
	}
	return &starlarkRoutine{handler: body.Handler, fn: fn}, nil
}

// ValidateStarlarkRoutine checks a catalog body the way the first call will:
// decode, run the top level and find a handler that takes nargs arguments.
func ValidateStarlarkRoutine(ctx context.Context, raw string, nargs int) error {
	body, err := DecodeStarlarkRoutineBody(raw)
	if err != nil {
		return err
	}
	_, err = compileStarlarkRoutine(ctx, body, nargs)
	return err
}

func starlarkError(ctx context.Context, handler string, err error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	msg := err.Error()
	if evalErr, ok := err.(*starlark.EvalError); ok {
		msg = evalErr.Backtrace()
	}
	return moerr.NewInvalidInputf(ctx, "Starlark function %s: %s", handler, msg)
}

// starlarkArgReader returns the row's value as a Starlark value (None for NULL).
type starlarkArgReader func(row uint64) starlark.Value

func newStarlarkArgReader(v *vector.Vector) (starlarkArgReader, error) {
	// typeswitch:partial Starlark functions exchange bool, integer, float and character-string values only.
	switch v.GetType().Oid {
	case types.T_bool:
		return fixedStarlarkReader(v, func(x bool) starlark.Value { return starlark.Bool(x) }), nil
	case types.T_int8:
		return fixedStarlarkReader(v, func(x int8) starlark.Value { return starlark.MakeInt64(int64(x)) }), nil
	case types.T_int16:
		return fixedStarlarkReader(v, func(x int16) starlark.Value { return starlark.MakeInt64(int64(x)) }), nil
	case types.T_int32:
		return fixedStarlarkReader(v, func(x int32) starlark.Value { return starlark.MakeInt64(int64(x)) }), nil
	case types.T_int64:
		return fixedStarlarkReader(v, func(x int64) starlark.Value { return starlark.MakeInt64(x) }), nil
	case types.T_uint8:
		return fixedStarlarkReader(v, func(x uint8) starlark.Value { return starlark.MakeUint64(uint64(x)) }), nil
	case types.T_uint16:
		return fixedStarlarkReader(v, func(x uint16) starlark.Value { return starlark.MakeUint64(uint64(x)) }), nil
	case types.T_uint32:
		return fixedStarlarkReader(v, func(x uint32) starlark.Value { return starlark.MakeUint64(uint64(x)) }), nil
	case types.T_uint64:
		return fixedStarlarkReader(v, func(x uint64) starlark.Value { return starlark.MakeUint64(x) }), nil
	case types.T_float32:
		return fixedStarlarkReader(v, func(x float32) starlark.Value { return starlark.Float(x) }), nil
	case types.T_float64:
		return fixedStarlarkReader(v, func(x float64) starlark.Value { return starlark.Float(x) }), nil
	case types.T_char, types.T_varchar, types.T_text:
		p := vector.GenerateFunctionStrParameter(v)
		return func(row uint64) starlark.Value {
			s, null := p.GetStrValue(row)
			if null {
				return starlark.None
			}
			return starlark.String(s)
		}, nil
	}
	return nil, moerr.NewNotSupportedNoCtxf("Starlark function argument of type %s", v.GetType().String())
}

func fixedStarlarkReader[T types.FixedSizeTExceptStrType](v *vector.Vector, conv func(T) starlark.Value) starlarkArgReader {
	p := vector.GenerateFunctionFixedTypeParameter[T](v)
	return func(row uint64) starlark.Value {
		x, null := p.GetValue(row)
		if null {
			return starlark.None
		}
		return conv(x)
	}
}

// starlarkResultWriter appends one handler result to the function result;
// None appends NULL.
type starlarkResultWriter func(value starlark.Value) error

func newStarlarkResultWriter(ctx context.Context, handler string, result vector.FunctionResultWrapper) (starlarkResultWriter, error) {
	typ := *result.GetResultVector().GetType()
	mismatch := func(value starlark.Value) error {
		return moerr.NewInvalidInputf(ctx, "Starlark function %s returned %s, expected %s", handler, value.Type(), typ.String())
	}
	outOfRange := func(value starlark.Value) error {
		return moerr.NewOutOfRangef(ctx, typ.String(), "Starlark function %s returned %s", handler, value.String())
	}
	// typeswitch:partial Starlark functions exchange bool, integer, float and character-string values only.
	switch typ.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return func(value starlark.Value) error {
			if value == starlark.None {
				return rs.Append(false, true)
			}
			b, ok := value.(starlark.Bool)
			if !ok {
				return mismatch(value)
			}
			return rs.Append(bool(b), false)
		}, nil
	case types.T_int8:
		return signedStarlarkWriter[int8](result, math.MinInt8, math.MaxInt8, mismatch, outOfRange), nil
	case types.T_int16:
		return signedStarlarkWriter[int16](result, math.MinInt16, math.MaxInt16, mismatch, outOfRange), nil
	case types.T_int32:
		return signedStarlarkWriter[int32](result, math.MinInt32, math.MaxInt32, mismatch, outOfRange), nil
	case types.T_int64:
		return signedStarlarkWriter[int64](result, math.MinInt64, math.MaxInt64, mismatch, outOfRange), nil
	case types.T_uint8:
		return unsignedStarlarkWriter[uint8](result, math.MaxUint8, mismatch, outOfRange), nil
	case types.T_uint16:
		return unsignedStarlarkWriter[uint16](result, math.MaxUint16, mismatch, outOfRange), nil
	case types.T_uint32:
		return unsignedStarlarkWriter[uint32](result, math.MaxUint32, mismatch, outOfRange), nil
	case types.T_uint64:
		return unsignedStarlarkWriter[uint64](result, math.MaxUint64, mismatch, outOfRange), nil
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return func(value starlark.Value) error {
			if value == starlark.None {
				return rs.Append(0, true)
			}
			f, ok := starlark.AsFloat(value)
			if !ok {
				return mismatch(value)
			}
			if !math.IsInf(f, 0) && !math.IsNaN(f) && math.Abs(f) > math.MaxFloat32 {
				return outOfRange(value)
			}
			return rs.Append(float32(f), false)
		}, nil
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return func(value starlark.Value) error {
			if value == starlark.None {
				return rs.Append(0, true)
			}
			f, ok := starlark.AsFloat(value)
			if !ok {
				return mismatch(value)
			}
			return rs.Append(f, false)
		}, nil
	case types.T_char, types.T_varchar, types.T_text:
		rs := vector.MustFunctionResult[types.Varlena](result)
		width := int(typ.Width)
		if typ.Oid == types.T_text {
			width = 0
		}
		return func(value starlark.Value) error {
			if value == starlark.None {
				return rs.AppendBytes(nil, true)
			}
			s, ok := value.(starlark.String)
			if !ok {
				return mismatch(value)
			}
			if len(s) > types.MaxStringSize || width > 0 && utf8.RuneCountInString(string(s)) > width {
				return moerr.NewInvalidInputf(ctx, "Starlark function %s returned a string longer than %s allows", handler, typ.String())
			}
			return rs.AppendBytes([]byte(s), false)
		}, nil
	}
	return nil, moerr.NewNotSupportedf(ctx, "Starlark function return type %s", typ.String())
}

func signedStarlarkWriter[T int8 | int16 | int32 | int64](
	result vector.FunctionResultWrapper, lo, hi int64, mismatch, outOfRange func(starlark.Value) error,
) starlarkResultWriter {
	rs := vector.MustFunctionResult[T](result)
	return func(value starlark.Value) error {
		if value == starlark.None {
			return rs.Append(0, true)
		}
		i, ok := value.(starlark.Int)
		if !ok {
			return mismatch(value)
		}
		x, ok := i.Int64()
		if !ok || x < lo || x > hi {
			return outOfRange(value)
		}
		return rs.Append(T(x), false)
	}
}

func unsignedStarlarkWriter[T uint8 | uint16 | uint32 | uint64](
	result vector.FunctionResultWrapper, hi uint64, mismatch, outOfRange func(starlark.Value) error,
) starlarkResultWriter {
	rs := vector.MustFunctionResult[T](result)
	return func(value starlark.Value) error {
		if value == starlark.None {
			return rs.Append(0, true)
		}
		i, ok := value.(starlark.Int)
		if !ok {
			return mismatch(value)
		}
		x, ok := i.Uint64()
		if !ok || x > hi {
			return outOfRange(value)
		}
		return rs.Append(T(x), false)
	}
}

// opStarlarkUdf evaluates StarlarkUdfFunctionName. The routine is compiled on
// the first batch and kept for the life of the expression executor.
type opStarlarkUdf struct {
	routine *starlarkRoutine
}

func newOpStarlarkUdf() *opStarlarkUdf {
	return &opStarlarkUdf{}
}

func (op *opStarlarkUdf) eval(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int) error {
	ctx := proc.Ctx
	if len(params) < 2 || !params[0].IsConst() || params[0].IsConstNull() {
		return moerr.NewInternalError(ctx, "Starlark function call has no constant body")
	}
	args := params[2:]
	if op.routine == nil {
		raw, _ := vector.GenerateFunctionStrParameter(params[0]).GetStrValue(0)
		body, err := DecodeStarlarkRoutineBody(string(raw))
		if err != nil {
			return err
		}
		if op.routine, err = compileStarlarkRoutine(ctx, body, len(args)); err != nil {
			return err
		}
	}
	readers := make([]starlarkArgReader, len(args))
	for i, arg := range args {
		reader, err := newStarlarkArgReader(arg)
		if err != nil {
			return err
		}
		readers[i] = reader
	}
	write, err := newStarlarkResultWriter(ctx, op.routine.handler, result)
	if err != nil {
		return err
	}
	_, err = runStarlark(ctx, func(thread *starlark.Thread) (struct{}, error) {
		for row := uint64(0); row < uint64(length); row++ {
			// A fresh tuple per row: a *args handler receives part of it.
			tuple := make(starlark.Tuple, len(readers))
			for i, read := range readers {
				tuple[i] = read(row)
			}
			value, err := starlark.Call(thread, op.routine.fn, tuple, nil)
			if err != nil {
				return struct{}{}, starlarkError(ctx, op.routine.handler, err)
			}
			if err = write(value); err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, nil
	})
	return err
}

// starlarkUdfTypeCheck accepts (body string, return carrier, args...) when
// every type after the body has a Starlark mapping. The binder casts the
// arguments to their declared types before this check.
func starlarkUdfTypeCheck(_ []overload, inputs []types.Type) checkResult {
	if len(inputs) < 2 || !inputs[0].Oid.IsMySQLString() {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	for _, typ := range inputs[1:] {
		if !StarlarkTypeSupported(typ.Oid) {
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		}
	}
	return newCheckResultWithSuccess(0)
}
