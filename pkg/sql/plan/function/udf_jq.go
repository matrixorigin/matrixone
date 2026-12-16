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
	"bytes"
	"context"
	"math"
	"math/big"
	"strings"
	"unicode/utf8"

	"github.com/itchyny/gojq"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// A jq function (CREATE FUNCTION ... LANGUAGE jq) runs a jq program on gojq,
// once per row. Its input "." is the array of all arguments, in declaration
// order; $ARGS is the same array, and each argument is also the variable
// $name. SQL NULL is null
// both ways, for a JSON result too. A program that emits no value
// returns NULL; one that emits more than one is an error. The program sees
// NULL arguments (as jq does, null + 1 is 1); it is not skipped.
//
// gojq gives a program no environment ($ENV is empty) and no input/inputs.

// JqUdfFunctionName is the built-in a jq function call binds to.
const JqUdfFunctionName = "__mo_jq_udf"

// jqArgsVariable is bound to the program's input, the argument array.
const jqArgsVariable = "$ARGS"

// JqRoutineBody is the catalog body of a jq function. ArgNames are the
// declared argument names, which the program sees as variables.
type JqRoutineBody struct {
	DefinitionSchemaVersion int      `json:"definition_schema_version"`
	Source                  string   `json:"source"`
	ArgNames                []string `json:"arg_names"`
	// Returns lists the values of a function declared RETURNS (t1, ..., tN),
	// in order; it is empty for a function that returns one value.
	Returns []ReturnValue `json:"returns,omitempty"`
}

func NewJqRoutineBody(source string, argNames []string) JqRoutineBody {
	if argNames == nil {
		argNames = []string{}
	}
	return JqRoutineBody{
		DefinitionSchemaVersion: udf.JqDefinitionSchemaVersion,
		Source:                  source,
		ArgNames:                argNames,
	}
}

func (body JqRoutineBody) Validate() error {
	if body.DefinitionSchemaVersion != udf.JqDefinitionSchemaVersion {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: jq definition schema %d is not supported", body.DefinitionSchemaVersion)
	}
	if strings.TrimSpace(body.Source) == "" {
		return udferr.Newf("jq function body is empty")
	}
	if !utf8.ValidString(body.Source) {
		return udferr.Newf("jq function body is not valid UTF-8")
	}
	if body.ArgNames == nil {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: jq routine body has no argument names")
	}
	return validateReturnValues(body.Returns, JqTypeSupported, "jq")
}

// EncodeJqRoutineBody returns the catalog form of body.
func EncodeJqRoutineBody(body JqRoutineBody) (string, error) {
	if err := body.Validate(); err != nil {
		return "", err
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return "", errutil.Wrapf(err, "marshal jq routine body")
	}
	if len(encoded) > types.MaxStringSize {
		return "", udferr.Newf("jq function body exceeds the %d-byte catalog limit", types.MaxStringSize)
	}
	return string(encoded), nil
}

// DecodeJqRoutineBody decodes the one catalog form a jq function may have.
func DecodeJqRoutineBody(raw string) (JqRoutineBody, error) {
	var body JqRoutineBody
	if err := decodeStrictJSON(raw, &body, "jq"); err != nil {
		return JqRoutineBody{}, err
	}
	if err := body.Validate(); err != nil {
		return JqRoutineBody{}, err
	}
	return body, nil
}

// JqRoutineFingerprint is the integrity key of a jq revision.
func JqRoutineFingerprint(body, argTypes, returnType string) (string, error) {
	if _, err := DecodeJqRoutineBody(body); err != nil {
		return "", err
	}
	return scriptRoutineFingerprint("matrixone-jq-udf-definition", udf.JqDefinitionSchemaVersion, body, argTypes, returnType)
}

// JqTypeSupported reports whether a jq function may take or return a value of
// type t: the Starlark types and JSON.
func JqTypeSupported(t types.T) bool {
	return t == types.T_json || StarlarkTypeSupported(t)
}

// jqRoutine is a compiled jq function. variables lists the declared argument
// positions bound as $name, in the order the compiled program expects them.
type jqRoutine struct {
	code      *gojq.Code
	variables []int
}

func isJqIdentifier(name string) bool {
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

// compileJqRoutine parses and compiles the program with its variables. An
// argument whose name is not a jq identifier, repeats an earlier one or is
// ARGS is reachable only by position.
func compileJqRoutine(ctx context.Context, body JqRoutineBody) (*jqRoutine, error) {
	query, err := gojq.Parse(body.Source)
	if err != nil {
		return nil, moerr.NewInvalidInputf(ctx, "jq function: %v", err)
	}
	routine := &jqRoutine{}
	names := []string{jqArgsVariable}
	seen := map[string]bool{jqArgsVariable: true}
	for i, name := range body.ArgNames {
		variable := "$" + name
		if !isJqIdentifier(name) || seen[variable] {
			continue
		}
		seen[variable] = true
		names = append(names, variable)
		routine.variables = append(routine.variables, i)
	}
	if routine.code, err = gojq.Compile(query, gojq.WithVariables(names)); err != nil {
		return nil, moerr.NewInvalidInputf(ctx, "jq function: %v", err)
	}
	return routine, nil
}

// run evaluates the program on one row, with args as its input, and returns
// its single result (nil for no result or null). args must not be reused:
// the result may contain it.
func (r *jqRoutine) run(ctx context.Context, args []any) (any, error) {
	if args == nil {
		args = []any{}
	}
	values := make([]any, len(r.variables)+1)
	values[0] = args
	for j, i := range r.variables {
		values[j+1] = args[i]
	}
	iter := r.code.RunWithContext(ctx, args, values...)
	var result any
	count := 0
	for {
		v, ok := iter.Next()
		if !ok {
			break
		}
		if err, ok := v.(error); ok {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			return nil, moerr.NewInvalidInputf(ctx, "jq function: %v", err)
		}
		if count++; count > 1 {
			return nil, moerr.NewInvalidInputf(ctx, "jq function returned more than one value; wrap the program in [...] to return an array")
		}
		result = v
	}
	return result, nil
}

// jqArgReader returns the row's value as a jq value (nil for NULL).
type jqArgReader func(row uint64) (any, error)

func newJqArgReader(ctx context.Context, v *vector.Vector) (jqArgReader, error) {
	// typeswitch:partial jq functions exchange bool, integer, float, character-string and JSON values only.
	switch v.GetType().Oid {
	case types.T_bool:
		return fixedJqReader[bool](v), nil
	case types.T_int8:
		return fixedJqReader[int8](v), nil
	case types.T_int16:
		return fixedJqReader[int16](v), nil
	case types.T_int32:
		return fixedJqReader[int32](v), nil
	case types.T_int64:
		return fixedJqReader[int64](v), nil
	case types.T_uint8:
		return fixedJqReader[uint8](v), nil
	case types.T_uint16:
		return fixedJqReader[uint16](v), nil
	case types.T_uint32:
		return fixedJqReader[uint32](v), nil
	case types.T_uint64:
		return fixedJqReader[uint64](v), nil
	case types.T_float32:
		return fixedJqReader[float32](v), nil
	case types.T_float64:
		return fixedJqReader[float64](v), nil
	case types.T_char, types.T_varchar, types.T_text:
		p := vector.GenerateFunctionStrParameter(v)
		return func(row uint64) (any, error) {
			s, null := p.GetStrValue(row)
			if null {
				return nil, nil
			}
			return string(s), nil
		}, nil
	case types.T_json:
		p := vector.GenerateFunctionStrParameter(v)
		return func(row uint64) (any, error) {
			raw, null := p.GetStrValue(row)
			if null {
				return nil, nil
			}
			text, err := marshalJSONForFloatStringProof(ctx, types.DecodeJson(raw))
			if err != nil {
				return nil, err
			}
			decoder := json.NewDecoder(bytes.NewReader(text))
			decoder.UseNumber()
			var value any
			if err := decoder.Decode(&value); err != nil {
				return nil, err
			}
			return value, nil
		}, nil
	}
	return nil, moerr.NewNotSupportedf(ctx, "jq function argument of type %s", v.GetType().String())
}

func fixedJqReader[T bool | int8 | int16 | int32 | int64 | uint8 | uint16 | uint32 | uint64 | float32 | float64](v *vector.Vector) jqArgReader {
	p := vector.GenerateFunctionFixedTypeParameter[T](v)
	return func(row uint64) (any, error) {
		x, null := p.GetValue(row)
		if null {
			return nil, nil
		}
		// gojq normalizes Go integer and float32 values itself.
		return x, nil
	}
}

// jqResultWriter appends one program result; nil appends NULL.
type jqResultWriter func(value any) error

// jqInteger returns value as an integer: a jq int, a big integer, or a float
// with no fractional part (jq numbers are doubles).
func jqInteger(value any) (*big.Int, bool) {
	switch x := value.(type) {
	case int:
		return big.NewInt(int64(x)), true
	case *big.Int:
		return x, true
	case float64:
		if math.IsInf(x, 0) || math.IsNaN(x) || x != math.Trunc(x) {
			return nil, false
		}
		i, _ := big.NewFloat(x).Int(nil)
		return i, true
	}
	return nil, false
}

func jqFloat(value any) (float64, bool) {
	switch x := value.(type) {
	case int:
		return float64(x), true
	case float64:
		return x, true
	case *big.Int:
		f, _ := new(big.Float).SetInt(x).Float64()
		return f, true
	}
	return 0, false
}

func jqTypeName(value any) string {
	switch value.(type) {
	case bool:
		return "boolean"
	case int, float64, *big.Int:
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	}
	return "null"
}

func newJqResultWriter(ctx context.Context, result vector.FunctionResultWrapper) (jqResultWriter, error) {
	typ := *result.GetResultVector().GetType()
	mismatch := func(value any) error {
		return moerr.NewInvalidInputf(ctx, "jq function returned a %s, expected %s", jqTypeName(value), typ.String())
	}
	outOfRange := func(value any) error {
		return moerr.NewOutOfRangef(ctx, typ.String(), "jq function returned %v", value)
	}
	// typeswitch:partial jq functions exchange bool, integer, float, character-string and JSON values only.
	switch typ.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return func(value any) error {
			if value == nil {
				return rs.Append(false, true)
			}
			b, ok := value.(bool)
			if !ok {
				return mismatch(value)
			}
			return rs.Append(b, false)
		}, nil
	case types.T_int8:
		return signedJqWriter[int8](result, math.MinInt8, math.MaxInt8, mismatch, outOfRange), nil
	case types.T_int16:
		return signedJqWriter[int16](result, math.MinInt16, math.MaxInt16, mismatch, outOfRange), nil
	case types.T_int32:
		return signedJqWriter[int32](result, math.MinInt32, math.MaxInt32, mismatch, outOfRange), nil
	case types.T_int64:
		return signedJqWriter[int64](result, math.MinInt64, math.MaxInt64, mismatch, outOfRange), nil
	case types.T_uint8:
		return unsignedJqWriter[uint8](result, math.MaxUint8, mismatch, outOfRange), nil
	case types.T_uint16:
		return unsignedJqWriter[uint16](result, math.MaxUint16, mismatch, outOfRange), nil
	case types.T_uint32:
		return unsignedJqWriter[uint32](result, math.MaxUint32, mismatch, outOfRange), nil
	case types.T_uint64:
		return unsignedJqWriter[uint64](result, math.MaxUint64, mismatch, outOfRange), nil
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return func(value any) error {
			if value == nil {
				return rs.Append(0, true)
			}
			f, ok := jqFloat(value)
			if !ok {
				return mismatch(value)
			}
			if !scriptFloatInRange(f, math.MaxFloat32) {
				return outOfRange(value)
			}
			return rs.Append(float32(f), false)
		}, nil
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return func(value any) error {
			if value == nil {
				return rs.Append(0, true)
			}
			f, ok := jqFloat(value)
			if !ok {
				return mismatch(value)
			}
			if !scriptFloatInRange(f, math.MaxFloat64) {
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
		return func(value any) error {
			if value == nil {
				return rs.AppendBytes(nil, true)
			}
			s, ok := value.(string)
			if !ok {
				return mismatch(value)
			}
			if len(s) > types.MaxStringSize || width > 0 && utf8.RuneCountInString(s) > width {
				return moerr.NewInvalidInputf(ctx, "jq function returned a string longer than %s allows", typ.String())
			}
			return rs.AppendBytes([]byte(s), false)
		}, nil
	case types.T_json:
		rs := vector.MustFunctionResult[types.Varlena](result)
		var enc JqEncoder
		enc.intialize(false, 0)
		return func(value any) error {
			if value == nil {
				return rs.AppendBytes(nil, true)
			}
			defer enc.done()
			if err := enc.encode(value); err != nil {
				return err
			}
			bj, err := bytejson.ParseFromByteSlice(enc.bytes())
			if err != nil {
				return err
			}
			return rs.AppendByteJson(bj, false)
		}, nil
	}
	return nil, moerr.NewNotSupportedf(ctx, "jq function return type %s", typ.String())
}

func signedJqWriter[T int8 | int16 | int32 | int64](
	result vector.FunctionResultWrapper, lo, hi int64, mismatch, outOfRange func(any) error,
) jqResultWriter {
	rs := vector.MustFunctionResult[T](result)
	return func(value any) error {
		if value == nil {
			return rs.Append(0, true)
		}
		i, ok := jqInteger(value)
		if !ok {
			return mismatch(value)
		}
		if !i.IsInt64() || i.Int64() < lo || i.Int64() > hi {
			return outOfRange(value)
		}
		return rs.Append(T(i.Int64()), false)
	}
}

func unsignedJqWriter[T uint8 | uint16 | uint32 | uint64](
	result vector.FunctionResultWrapper, hi uint64, mismatch, outOfRange func(any) error,
) jqResultWriter {
	rs := vector.MustFunctionResult[T](result)
	return func(value any) error {
		if value == nil {
			return rs.Append(0, true)
		}
		i, ok := jqInteger(value)
		if !ok {
			return mismatch(value)
		}
		if !i.IsUint64() || i.Uint64() > hi {
			return outOfRange(value)
		}
		return rs.Append(T(i.Uint64()), false)
	}
}

// opJqUdf evaluates JqUdfFunctionName. The program is compiled on the first
// batch and kept for the life of the expression executor.
type opJqUdf struct {
	routine *jqRoutine
}

func newOpJqUdf() *opJqUdf {
	return &opJqUdf{}
}

func (op *opJqUdf) eval(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int) error {
	if err := op.prepare(proc.Ctx, params); err != nil {
		return err
	}
	write, err := newJqResultWriter(proc.Ctx, result)
	if err != nil {
		return err
	}
	return op.run(proc.Ctx, params[2:], length, write)
}

// evalMulti runs a function declared RETURNS (t1, ..., tN): the program
// returns an array of N values per row, value i going to results[i].
func (op *opJqUdf) evalMulti(params []*vector.Vector, results []vector.FunctionResultWrapper,
	proc *process.Process, length int) error {
	ctx := proc.Ctx
	if err := op.prepare(ctx, params); err != nil {
		return err
	}
	writes := make([]jqResultWriter, len(results))
	for i, result := range results {
		write, err := newJqResultWriter(ctx, result)
		if err != nil {
			return err
		}
		writes[i] = write
	}
	return op.run(ctx, params[2:], length, func(value any) error {
		if value == nil {
			// null is a row whose values are all NULL.
			for _, write := range writes {
				if err := write(nil); err != nil {
					return err
				}
			}
			return nil
		}
		values, ok := value.([]any)
		if !ok {
			return moerr.NewInvalidInputf(ctx, "jq function returned %s, expected an array of %d values", jqTypeName(value), len(writes))
		}
		if len(values) != len(writes) {
			return moerr.NewInvalidInputf(ctx, "jq function returned %d values, expected %d", len(values), len(writes))
		}
		for i, write := range writes {
			if err := write(values[i]); err != nil {
				return err
			}
		}
		return nil
	})
}

// prepare compiles the program of the call's constant body, on the first batch.
func (op *opJqUdf) prepare(ctx context.Context, params []*vector.Vector) error {
	if len(params) < 2 || !params[0].IsConst() || params[0].IsConstNull() {
		return moerr.NewInternalError(ctx, "jq function call has no constant body")
	}
	if op.routine != nil {
		return nil
	}
	raw, _ := vector.GenerateFunctionStrParameter(params[0]).GetStrValue(0)
	body, err := DecodeJqRoutineBody(string(raw))
	if err != nil {
		return err
	}
	if len(body.ArgNames) != len(params)-2 {
		return moerr.NewInternalErrorf(ctx, "jq function has %d arguments, called with %d", len(body.ArgNames), len(params)-2)
	}
	op.routine, err = compileJqRoutine(ctx, body)
	return err
}

// run evaluates the program once per row of args and hands each result to emit.
func (op *opJqUdf) run(ctx context.Context, args []*vector.Vector, length int, emit jqResultWriter) error {
	readers := make([]jqArgReader, len(args))
	for i, arg := range args {
		reader, err := newJqArgReader(ctx, arg)
		if err != nil {
			return err
		}
		readers[i] = reader
	}
	for row := uint64(0); row < uint64(length); row++ {
		// A fresh slice per row: it is the program's input, which the
		// result may contain.
		values := make([]any, len(readers))
		var err error
		for i, read := range readers {
			if values[i], err = read(row); err != nil {
				return err
			}
		}
		value, err := op.routine.run(ctx, values)
		if err != nil {
			return err
		}
		if err = emit(value); err != nil {
			return err
		}
	}
	return nil
}
