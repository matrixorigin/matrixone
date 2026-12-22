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

package starlark

import (
	"bytes"
	"context"
	"io"
	"math"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/itchyny/gojq"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf"
	jqudf "github.com/matrixorigin/matrixone/pkg/udf/jq"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	starlarkjson "go.starlark.net/lib/json"
	sl "go.starlark.net/starlark"
	"go.starlark.net/syntax"
)

// A Starlark function (CREATE FUNCTION ... LANGUAGE starlark) runs inside the
// CN on the starlark-go interpreter. The catalog stores a Body. Runtime binds
// it to a function instance that compiles the body once; a SCALAR handler is
// called once per row, a VECTOR one once per batch with one list per
// argument.
//
// The handler sees the Starlark universe plus json (encode, decode, indent)
// and jq(query, json_text): no SQL, no I/O, no clock. Module globals are
// frozen after the body runs, so one row cannot change what the next row
// sees.

// jqCodeLimit bounds the jq programs a routine keeps compiled.
const jqCodeLimit = 10

// DefaultHandler is the entry point used when CREATE FUNCTION has no
// HANDLER clause.
const DefaultHandler = "main"

// Body is the catalog body of a Starlark function.
type Body struct {
	DefinitionSchemaVersion int    `json:"definition_schema_version"`
	Handler                 string `json:"handler"`
	Source                  string `json:"source"`
	// Returns lists the values of a function declared RETURNS (t1, ..., tN),
	// in order; it is empty for a function that returns one value.
	Returns []udf.ReturnValue `json:"returns,omitempty"`
	// Mode is udf.ModeVector for MODE VECTOR; it is omitted for SCALAR, so
	// the bodies and fingerprints of SCALAR functions do not change.
	Mode string `json:"mode,omitempty"`
	// NullPolicy is udf.NullReturnNull for RETURNS NULL ON NULL INPUT; it is
	// omitted for the default, CALLED ON NULL INPUT, so earlier bodies and
	// their fingerprints do not change.
	NullPolicy string `json:"null_policy,omitempty"`
}

func NewBody(handler, source string) Body {
	if handler == "" {
		handler = DefaultHandler
	}
	return Body{
		DefinitionSchemaVersion: udf.StarlarkDefinitionSchemaVersion,
		Handler:                 handler,
		Source:                  source,
	}
}

func (body Body) Validate() error {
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
	if body.Mode != "" && body.Mode != udf.ModeVector {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Starlark routine body has mode %q", body.Mode)
	}
	if body.NullPolicy != "" && body.NullPolicy != udf.NullReturnNull {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Starlark routine body has NULL policy %q", body.NullPolicy)
	}
	return udf.ValidateReturnValues(body.Returns, TypeSupported, "Starlark")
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

// EncodeBody returns the catalog form of body.
func EncodeBody(body Body) (string, error) {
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

// DecodeBody decodes the one catalog form a Starlark function
// may have. Unknown fields and trailing values are rejected: the catalog body
// is what runs.
func DecodeBody(raw string) (Body, error) {
	var body Body
	if err := udf.DecodeStrictJSON(raw, &body, "Starlark"); err != nil {
		return Body{}, err
	}
	if err := body.Validate(); err != nil {
		return Body{}, err
	}
	return body, nil
}

// Fingerprint is the integrity key of a Starlark revision. It
// covers the catalog body (handler and source), the stored argument types and
// the return type, under a domain separate from SQL's.
func Fingerprint(body, argTypes, returnType string) (string, error) {
	if _, err := DecodeBody(body); err != nil {
		return "", err
	}
	return udf.RoutineFingerprint("matrixone-starlark-udf-definition", udf.StarlarkDefinitionSchemaVersion, body, argTypes, returnType)
}

// TypeSupported reports whether a Starlark function may take or return a
// value of type t.
func TypeSupported(t types.T) bool {
	return udf.ScriptTypeSupported(t)
}

var fileOptions = syntax.FileOptions{
	While:           true,
	TopLevelControl: true,
	GlobalReassign:  true,
	Recursion:       true,
}

// routine is a compiled Starlark function. Its globals are frozen, so
// one value may be called from several threads.
type routine struct {
	handler string
	fn      *sl.Function
}

// ctxKey holds the query context in a thread, for builtins that run
// outside the interpreter's own cancellation checks.
const ctxKey = "mo.ctx"

func newThread(ctx context.Context) *sl.Thread {
	// Print is discarded: a per-row print would be an unbounded log.
	thread := &sl.Thread{Name: "starlark-udf", Print: func(*sl.Thread, string) {}}
	thread.SetLocal(ctxKey, ctx)
	return thread
}

// runThread runs f on a fresh thread that ctx cancels.
func runThread[T any](ctx context.Context, f func(*sl.Thread) (T, error)) (T, error) {
	thread := newThread(ctx)
	stop := context.AfterFunc(ctx, func() { thread.Cancel(context.Cause(ctx).Error()) })
	defer stop()
	return f(thread)
}

// compile runs the body's top level and returns its handler,
// which must accept nargs positional arguments.
func compile(ctx context.Context, body Body, nargs int) (*routine, error) {
	predeclared := sl.StringDict{
		"json": starlarkjson.Module,
		"jq":   newJqBuiltin().builtin(),
	}
	globals, err := runThread(ctx, func(thread *sl.Thread) (sl.StringDict, error) {
		return sl.ExecFileOptions(&fileOptions, thread, "<starlark udf>", body.Source, predeclared)
	})
	if err != nil {
		return nil, evalError(ctx, body.Handler, err)
	}
	globals.Freeze()
	value, ok := globals[body.Handler]
	if !ok {
		return nil, moerr.NewInvalidInputf(ctx, "Starlark function body does not define handler %q", body.Handler)
	}
	// Only a def or lambda declares a signature that CREATE can check; a
	// builtin or other callable would fail on the first row instead.
	def, ok := value.(*sl.Function)
	if !ok {
		return nil, moerr.NewInvalidInputf(ctx, "Starlark handler %q is a %s, not a function defined by def or lambda", body.Handler, value.Type())
	}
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
	return &routine{handler: body.Handler, fn: def}, nil
}

// jqBuiltin is the jq(query, json_text) builtin of one routine. It returns
// the program's result as JSON text: its one value, null for none, an array
// for more than one, as the starlark() built-in's jq does. Compiled programs
// are kept per routine; the query context stops a running program.
type jqBuiltin struct {
	mu    sync.Mutex
	codes map[string]*gojq.Code
}

func newJqBuiltin() *jqBuiltin {
	return &jqBuiltin{codes: make(map[string]*gojq.Code)}
}

func (j *jqBuiltin) builtin() *sl.Builtin {
	return sl.NewBuiltin("jq", j.call)
}

func (j *jqBuiltin) compile(query string) (*gojq.Code, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if code, ok := j.codes[query]; ok {
		return code, nil
	}
	parsed, err := gojq.Parse(query)
	if err != nil {
		return nil, err
	}
	code, err := gojq.Compile(parsed)
	if err != nil {
		return nil, err
	}
	if len(j.codes) >= jqCodeLimit {
		clear(j.codes)
	}
	j.codes[query] = code
	return code, nil
}

func (j *jqBuiltin) call(thread *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var query, data string
	if err := sl.UnpackPositionalArgs(fn.Name(), args, kwargs, 2, &query, &data); err != nil {
		return nil, err
	}
	ctx, _ := thread.Local(ctxKey).(context.Context)
	if ctx == nil {
		ctx = context.Background()
	}
	code, err := j.compile(query)
	if err != nil {
		return nil, err
	}
	var input any
	if strings.TrimSpace(data) != "" {
		decoder := json.NewDecoder(bytes.NewReader([]byte(data)))
		decoder.UseNumber()
		if err := decoder.Decode(&input); err != nil {
			return nil, err
		}
		var extra json.RawMessage
		if err := decoder.Decode(&extra); err != io.EOF {
			return nil, moerr.NewInvalidInputNoCtx("jq data has more than one JSON value")
		}
	}
	var results []any
	iter := code.RunWithContext(ctx, input)
	for {
		v, ok := iter.Next()
		if !ok {
			break
		}
		if err, ok := v.(error); ok {
			return nil, err
		}
		results = append(results, v)
	}
	var out any
	switch len(results) {
	case 0:
	case 1:
		out = results[0]
	default:
		out = results
	}
	var enc jqudf.Encoder
	enc.Init(false, 0)
	if err := enc.Encode(out); err != nil {
		return nil, err
	}
	return sl.String(enc.Bytes()), nil
}

func evalError(ctx context.Context, handler string, err error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	msg := err.Error()
	if evalErr, ok := err.(*sl.EvalError); ok {
		msg = evalErr.Backtrace()
	}
	return moerr.NewInvalidInputf(ctx, "Starlark function %s: %s", handler, msg)
}

// argReader returns the row's value as a Starlark value (None for NULL).
type argReader func(row uint64) sl.Value

func newArgReader(v *vector.Vector) (argReader, error) {
	// typeswitch:partial Starlark functions exchange bool, integer, float and character-string values only.
	switch v.GetType().Oid {
	case types.T_bool:
		return fixedReader(v, func(x bool) sl.Value { return sl.Bool(x) }), nil
	case types.T_int8:
		return fixedReader(v, func(x int8) sl.Value { return sl.MakeInt64(int64(x)) }), nil
	case types.T_int16:
		return fixedReader(v, func(x int16) sl.Value { return sl.MakeInt64(int64(x)) }), nil
	case types.T_int32:
		return fixedReader(v, func(x int32) sl.Value { return sl.MakeInt64(int64(x)) }), nil
	case types.T_int64:
		return fixedReader(v, func(x int64) sl.Value { return sl.MakeInt64(x) }), nil
	case types.T_uint8:
		return fixedReader(v, func(x uint8) sl.Value { return sl.MakeUint64(uint64(x)) }), nil
	case types.T_uint16:
		return fixedReader(v, func(x uint16) sl.Value { return sl.MakeUint64(uint64(x)) }), nil
	case types.T_uint32:
		return fixedReader(v, func(x uint32) sl.Value { return sl.MakeUint64(uint64(x)) }), nil
	case types.T_uint64:
		return fixedReader(v, func(x uint64) sl.Value { return sl.MakeUint64(x) }), nil
	case types.T_float32:
		return fixedReader(v, func(x float32) sl.Value { return sl.Float(x) }), nil
	case types.T_float64:
		return fixedReader(v, func(x float64) sl.Value { return sl.Float(x) }), nil
	case types.T_char, types.T_varchar, types.T_text:
		p := vector.GenerateFunctionStrParameter(v)
		return func(row uint64) sl.Value {
			s, null := p.GetStrValue(row)
			if null {
				return sl.None
			}
			return sl.String(s)
		}, nil
	}
	return nil, moerr.NewNotSupportedNoCtxf("Starlark function argument of type %s", v.GetType().String())
}

func fixedReader[T types.FixedSizeTExceptStrType](v *vector.Vector, conv func(T) sl.Value) argReader {
	p := vector.GenerateFunctionFixedTypeParameter[T](v)
	return func(row uint64) sl.Value {
		x, null := p.GetValue(row)
		if null {
			return sl.None
		}
		return conv(x)
	}
}

// resultWriter appends one handler result to the function result;
// None appends NULL.
type resultWriter func(value sl.Value) error

func newResultWriter(ctx context.Context, handler string, result vector.FunctionResultWrapper) (resultWriter, error) {
	typ := *result.GetResultVector().GetType()
	mismatch := func(value sl.Value) error {
		return moerr.NewInvalidInputf(ctx, "Starlark function %s returned %s, expected %s", handler, value.Type(), typ.String())
	}
	outOfRange := func(value sl.Value) error {
		return moerr.NewOutOfRangef(ctx, typ.String(), "Starlark function %s returned %s", handler, value.String())
	}
	// typeswitch:partial Starlark functions exchange bool, integer, float and character-string values only.
	switch typ.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return func(value sl.Value) error {
			if value == sl.None {
				return rs.Append(false, true)
			}
			b, ok := value.(sl.Bool)
			if !ok {
				return mismatch(value)
			}
			return rs.Append(bool(b), false)
		}, nil
	case types.T_int8:
		return signedWriter[int8](result, math.MinInt8, math.MaxInt8, mismatch, outOfRange), nil
	case types.T_int16:
		return signedWriter[int16](result, math.MinInt16, math.MaxInt16, mismatch, outOfRange), nil
	case types.T_int32:
		return signedWriter[int32](result, math.MinInt32, math.MaxInt32, mismatch, outOfRange), nil
	case types.T_int64:
		return signedWriter[int64](result, math.MinInt64, math.MaxInt64, mismatch, outOfRange), nil
	case types.T_uint8:
		return unsignedWriter[uint8](result, math.MaxUint8, mismatch, outOfRange), nil
	case types.T_uint16:
		return unsignedWriter[uint16](result, math.MaxUint16, mismatch, outOfRange), nil
	case types.T_uint32:
		return unsignedWriter[uint32](result, math.MaxUint32, mismatch, outOfRange), nil
	case types.T_uint64:
		return unsignedWriter[uint64](result, math.MaxUint64, mismatch, outOfRange), nil
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return func(value sl.Value) error {
			if value == sl.None {
				return rs.Append(0, true)
			}
			f, ok := sl.AsFloat(value)
			if !ok {
				return mismatch(value)
			}
			if !udf.FloatInRange(f, math.MaxFloat32) {
				return outOfRange(value)
			}
			return rs.Append(float32(f), false)
		}, nil
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return func(value sl.Value) error {
			if value == sl.None {
				return rs.Append(0, true)
			}
			f, ok := sl.AsFloat(value)
			if !ok {
				return mismatch(value)
			}
			if !udf.FloatInRange(f, math.MaxFloat64) {
				return outOfRange(value)
			}
			return rs.Append(f, false)
		}, nil
	case types.T_char, types.T_varchar, types.T_text:
		rs := vector.MustFunctionResult[types.Varlena](result)
		width := int(typ.Width)
		if typ.Oid == types.T_text {
			width = 0
		}
		return func(value sl.Value) error {
			if value == sl.None {
				return rs.AppendBytes(nil, true)
			}
			s, ok := value.(sl.String)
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

func signedWriter[T int8 | int16 | int32 | int64](
	result vector.FunctionResultWrapper, lo, hi int64, mismatch, outOfRange func(sl.Value) error,
) resultWriter {
	rs := vector.MustFunctionResult[T](result)
	return func(value sl.Value) error {
		if value == sl.None {
			return rs.Append(0, true)
		}
		i, ok := value.(sl.Int)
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

func unsignedWriter[T uint8 | uint16 | uint32 | uint64](
	result vector.FunctionResultWrapper, hi uint64, mismatch, outOfRange func(sl.Value) error,
) resultWriter {
	rs := vector.MustFunctionResult[T](result)
	return func(value sl.Value) error {
		if value == sl.None {
			return rs.Append(0, true)
		}
		i, ok := value.(sl.Int)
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
