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
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	jsonValueNullResponse    int64 = 1
	jsonValueErrorResponse   int64 = 2
	jsonValueDefaultResponse int64 = 3
)

type jsonValueState uint8

const (
	jsonValueSQLNull jsonValueState = iota
	jsonValueEmpty
	jsonValueOneValue
	jsonValueMultiple
	jsonValueSourceParseError
	jsonValueHardError
)

type jsonValueExtracted struct {
	state jsonValueState
	value bytejson.ByteJson
	text  string
	err   error
}

// jsonValueInputParameter reads a document or path without assuming that the
// planner inserted a string cast. The seven-argument internal overload keeps
// prepared parameters in their runtime domain; a fixed-width value therefore
// needs the same textual representation that the rest of the expression
// engine exposes rather than being reinterpreted as a Varlena descriptor.
type jsonValueInputParameter struct{ vec *vector.Vector }

func newJsonValueInputParameter(v *vector.Vector) jsonValueInputParameter {
	return jsonValueInputParameter{vec: v}
}
func (p jsonValueInputParameter) get(row uint64) ([]byte, bool, error) {
	if p.vec == nil || p.vec.IsNull(row) {
		return nil, true, nil
	}
	if p.vec.GetType().IsVarlen() {
		value, err := p.vec.GetBytesAtChecked(int(row))
		return value, false, err
	}
	return []byte(p.vec.RowToString(int(row))), false, nil
}

func decodeJSONValueStored(data []byte) (bytejson.ByteJson, error) {
	if len(data) < 2 {
		return bytejson.Null, moerr.NewInvalidInputNoCtx("invalid binary JSON document")
	}
	var value bytejson.ByteJson
	if err := value.Unmarshal(data); err != nil {
		return bytejson.Null, err
	}
	if err := bytejson.ValidateStoredJSONDocument(value); err != nil {
		return bytejson.Null, err
	}
	return value, nil
}

// jsonValueContract runs the clause-bearing seven-argument overload. The
// expression executor supplies the selected rows as ordinary vector inputs.
func jsonValueContract(
	ivecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
) error {
	ctx := jsonValueEvaluationContext(proc)
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ivecs) != 7 {
		return moerr.NewInvalidArg(jsonValueContext(proc), "json_value arguments", len(ivecs))
	}
	target := *ivecs[2].GetType()
	implicitText := target.Oid == types.T_any
	if implicitText {
		target = types.NewWithCharset(types.T_varchar, 512, 0, types.CharsetUTF8MB4Bin)
	}
	onEmpty := jsonValueResponseMode(ivecs[3])
	onError := jsonValueResponseMode(ivecs[5])

	// typeswitch:partial JSON_VALUE supports FLOAT/DOUBLE, not low-precision float targets.
	switch target.Oid {
	case types.T_char, types.T_varchar, types.T_text,
		types.T_binary, types.T_varbinary, types.T_blob:
		return jsonValueTextResult(ivecs, result, proc, length, target, onEmpty, onError)
	case types.T_json:
		return jsonValueJSONResult(ivecs, result, proc, length, onEmpty, onError)
	case types.T_int8:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueInt8)
	case types.T_int16:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueInt16)
	case types.T_int32:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueInt32)
	case types.T_int64:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueInt64)
	case types.T_uint8:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueUint8)
	case types.T_uint16:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueUint16)
	case types.T_uint32:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueUint32)
	case types.T_uint64:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueUint64)
	case types.T_float32:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueFloat32)
	case types.T_float64:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueFloat64)
	case types.T_decimal64:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueDecimal64)
	case types.T_decimal128:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueDecimal128)
	case types.T_decimal256:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueDecimal256)
	case types.T_date:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueDate)
	case types.T_time:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueTime)
	case types.T_datetime:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueDatetime)
	case types.T_year:
		return jsonValueFixedResult(ivecs, result, proc, length, target, onEmpty, onError, parseJSONValueYear)
	default:
		return moerr.NewInvalidArg(jsonValueContext(proc), "json_value RETURNING type", target.String())
	}
}

func jsonValueResponseMode(v *vector.Vector) int64 {
	p := vector.GenerateFunctionFixedTypeParameter[int64](v)
	mode, null := p.GetValue(0)
	if null {
		return jsonValueNullResponse
	}
	return mode
}

// Binding can reuse a Process whose previous pipeline has already ended.
// The live binding request owns cancellation then; execution uses its pipeline.
func jsonValueEvaluationContext(proc *process.Process) context.Context {
	if proc == nil || proc.Base == nil || proc.GetBaseProcessRunningStatus() {
		return jsonValueContext(proc)
	}
	if ctx := proc.GetTopContext(); ctx != nil {
		return ctx
	}
	return context.Background()
}

func jsonValueContext(proc *process.Process) context.Context {
	if proc == nil || proc.Ctx == nil {
		return context.Background()
	}
	return proc.Ctx
}

func jsonValueExtractAtPath(doc []byte, docType types.T, path bytejson.Path) jsonValueExtracted {
	var err error

	var value bytejson.ByteJson
	if docType == types.T_json {
		// T_json values are normally validated by the storage layer, but an
		// expression can still provide an empty/malformed binary payload (for
		// example through a test vector or a remote plan).
		value, err = decodeJSONValueStored(doc)
		if err != nil {
			return jsonValueExtracted{state: jsonValueHardError, err: err}
		}
	} else {
		value, err = types.ParseSliceToByteJsonWithDepthLimit(doc, bytejson.JSONDocumentMaxNestingDepth)
		if err != nil {
			if bytejson.IsJSONDocumentDepthError(err) {
				return jsonValueExtracted{state: jsonValueHardError, err: err}
			}
			return jsonValueExtracted{state: jsonValueSourceParseError, err: jsonValueDocumentSyntaxError(doc)}
		}
	}

	matched, exists := value.QueryWithExists([]*bytejson.Path{&path})
	if !exists {
		return jsonValueExtracted{state: jsonValueEmpty}
	}
	if !path.IsSimple() {
		if matched.Type != bytejson.TpCodeArray {
			return jsonValueExtracted{state: jsonValueMultiple}
		}
		count := matched.GetElemCnt()
		switch {
		case count == 0:
			return jsonValueExtracted{state: jsonValueEmpty}
		case count > 1:
			return jsonValueExtracted{state: jsonValueMultiple}
		default:
			matched = matched.GetArrayElem(0)
		}
	}
	if matched.IsNull() {
		return jsonValueExtracted{state: jsonValueSQLNull}
	}
	text, err := matched.Unquote()
	if err != nil {
		return jsonValueExtracted{state: jsonValueSourceParseError, err: err}
	}
	return jsonValueExtracted{
		state: jsonValueOneValue,
		value: matched,
		text:  text,
	}
}

func jsonValueExecuteCore(
	ivecs []*vector.Vector,
	proc *process.Process,
	length int,
	onEmpty, onError int64,
	appendValue func(jsonValueExtracted) (conversionErr, outputErr error),
	appendNull func() error,
	appendDefault func(uint64, bool) error,
) error {
	docParam := newJsonValueInputParameter(ivecs[0])
	pathParam := newJsonValueInputParameter(ivecs[1])
	docType := ivecs[0].GetType().Oid
	ctx := jsonValueEvaluationContext(proc)

	for row := uint64(0); row < uint64(length); row++ {
		doc, docNull, docErr := docParam.get(row)
		path, pathNull, pathErr := pathParam.get(row)
		if pathErr != nil {
			return pathErr
		}
		if pathNull {
			if err := appendNull(); err != nil {
				return err
			}
			continue
		}
		if docErr != nil {
			return docErr
		}
		// Contract paths are validated even for NULL documents. Keep that
		// ordering and reuse this parse for extraction within the same row.
		pathText := string(path)
		parsedPath, pathParseErr := types.ParseStringToPath(pathText)
		if pathParseErr != nil {
			return moerr.NewInvalidArgNoCtx("json_value", "invalid path expression")
		}
		if docNull {
			if err := appendNull(); err != nil {
				return err
			}
			continue
		}

		extracted := jsonValueExtractAtPath(doc, docType, parsedPath)
		switch extracted.state {
		case jsonValueSQLNull:
			if err := appendNull(); err != nil {
				return err
			}
		case jsonValueEmpty:
			if err := jsonValueApplyResponse(extracted, onEmpty, row, appendNull, appendDefault, jsonValueContext(proc)); err != nil {
				return err
			}
		case jsonValueMultiple:
			if err := jsonValueApplyResponse(extracted, onError, row, appendNull, appendDefault, jsonValueContext(proc)); err != nil {
				return err
			}
		case jsonValueSourceParseError:
			if onError != jsonValueErrorResponse {
				appendJSONValueWarning(proc, extracted.err)
			}
			if err := jsonValueApplyResponse(extracted, onError, row, appendNull, appendDefault, jsonValueContext(proc)); err != nil {
				return err
			}
		case jsonValueHardError:
			return extracted.err
		case jsonValueOneValue:
			err, outputErr := appendValue(extracted)
			// ON ERROR is a value-conversion policy, not an allocation fallback.
			// Never publish a NULL/default after failing to append the result.
			if outputErr != nil {
				return outputErr
			}
			if err != nil {
				extracted.err = err
				if err = jsonValueApplyResponse(extracted, onError, row, appendNull, appendDefault, jsonValueContext(proc)); err != nil {
					return err
				}
			}
		}
	}
	return ctx.Err()
}

func jsonValueApplyResponse(
	extracted jsonValueExtracted,
	mode int64,
	row uint64,
	appendNull func() error,
	appendDefault func(uint64, bool) error,
	ctx context.Context,
) error {
	switch mode {
	case jsonValueNullResponse:
		return appendNull()
	case jsonValueDefaultResponse:
		return appendDefault(row, extracted.state == jsonValueEmpty)
	case jsonValueErrorResponse:
		if extracted.state == jsonValueEmpty {
			return moerr.NewMissingJSONValue(ctx, "json_value")
		}
		if extracted.state == jsonValueMultiple {
			return moerr.NewMultipleJSONValues(ctx, "json_value")
		}
		return extracted.err
	default:
		return moerr.NewInvalidArgNoCtx("json_value response mode", mode)
	}
}

// Format the SQL/JSON diagnostic from the input syntax. The JSON parser's
// internal error can embed the source text, so do not expose it as a warning.
func jsonValueDocumentSyntaxError(doc []byte) *moerr.Error {
	var syntax *json.SyntaxError
	reason, pos := "Invalid value.", 0
	if err := json.Unmarshal(doc, new(struct{})); errors.As(err, &syntax) {
		pos = max(0, int(syntax.Offset)-1)
		switch {
		case syntax.Error() == "unexpected end of JSON input":
			pos = len(doc)
		case strings.Contains(syntax.Error(), "after top-level value"):
			reason = "The document root must not be followed by other values."
		case strings.Contains(syntax.Error(), "looking for beginning of object key"):
			reason = "Missing a name for object member."
		case strings.Contains(syntax.Error(), "after object key:value pair"):
			reason = "Missing a comma or '}' after an object member."
		case strings.Contains(syntax.Error(), "after array element"):
			reason = "Missing a comma or ']' after an array element."
		}
	}
	return moerr.NewJSONValueInvalidDocument(moerr.Context(), reason, pos)
}

func appendJSONValueWarning(proc *process.Process, err error) {
	if proc == nil || err == nil {
		return
	}
	if appender, ok := proc.GetWarningSink().(warningDiagnosticAppender); ok {
		appender.AppendWarningDiagnostic(moerr.ER_INVALID_JSON_TEXT_IN_PARAM, err.Error())
	}
}

func jsonValueTextResult(
	ivecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	target types.Type,
	onEmpty, onError int64,
) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	emptyDefault := vector.GenerateFunctionStrParameter(ivecs[4])
	errorDefault := vector.GenerateFunctionStrParameter(ivecs[6])
	return jsonValueExecuteCore(ivecs, proc, length, onEmpty, onError,
		func(extracted jsonValueExtracted) (error, error) {
			value, err := jsonValueText(extracted.text, target)
			if err != nil {
				return moerr.NewPreparedParamOutOfRange(moerr.Context(), "STRING", "json_value"), nil
			}
			// AppendBytes validates and copies synchronously into caller-owned
			// storage; the temporary view of value must not escape this call.
			return nil, rs.AppendBytes(util.UnsafeStringToBytes(value), false)
		},
		rs.AppendMustNullForBytesResult,
		func(row uint64, onEmpty bool) error {
			defaults := errorDefault
			if onEmpty {
				defaults = emptyDefault
			}
			value, null := defaults.GetStrValue(row)
			return rs.AppendBytes(value, null)
		})
}

func jsonValueJSONResult(
	ivecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	onEmpty, onError int64,
) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	emptyDefault := vector.GenerateFunctionStrParameter(ivecs[4])
	errorDefault := vector.GenerateFunctionStrParameter(ivecs[6])
	return jsonValueExecuteCore(ivecs, proc, length, onEmpty, onError,
		func(extracted jsonValueExtracted) (error, error) {
			return nil, rs.AppendByteJson(extracted.value, false)
		},
		rs.AppendMustNullForBytesResult,
		func(row uint64, onEmpty bool) error {
			defaults := errorDefault
			if onEmpty {
				defaults = emptyDefault
			}
			value, null := defaults.GetStrValue(row)
			if null {
				return rs.AppendMustNullForBytesResult()
			}
			defaultJSON, err := decodeJSONValueStored(value)
			if err != nil {
				return err
			}
			return rs.AppendByteJson(defaultJSON, false)
		})
}

func jsonValueFixedResult[T types.FixedSizeTExceptStrType](
	ivecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	target types.Type,
	onEmpty, onError int64,
	convert func(jsonValueExtracted, types.Type) (T, error),
) error {
	rs := vector.MustFunctionResult[T](result)
	emptyDefault := vector.GenerateFunctionFixedTypeParameter[T](ivecs[4])
	errorDefault := vector.GenerateFunctionFixedTypeParameter[T](ivecs[6])
	return jsonValueExecuteCore(ivecs, proc, length, onEmpty, onError,
		func(extracted jsonValueExtracted) (error, error) {
			value, err := convert(extracted, target)
			if err != nil {
				return moerr.NewPreparedParamOutOfRange(moerr.Context(), jsonValueTargetName(target.Oid), "json_value"), nil
			}
			return nil, rs.Append(value, false)
		},
		func() error {
			var zero T
			return rs.Append(zero, true)
		},
		func(row uint64, onEmpty bool) error {
			defaults := errorDefault
			if onEmpty {
				defaults = emptyDefault
			}
			value, null := defaults.GetValue(row)
			return rs.Append(value, null)
		})
}

func jsonValueTargetName(oid types.T) string {
	switch {
	case oid.IsSignedInt():
		return "SIGNED"
	case oid.IsUnsignedInt():
		return "UNSIGNED"
	case oid.IsDecimal():
		return "DECIMAL"
	}
	return strings.ToUpper(oid.String())
}

func jsonValueText(value string, target types.Type) (string, error) {
	if target.Oid == types.T_binary || target.Oid == types.T_varbinary || target.Charset == types.CharsetBinary {
		if target.Oid != types.T_blob && target.Width >= 0 && len(value) > int(target.Width) {
			return "", moerr.NewDataTruncatedNoCtx("JSON_VALUE", "result exceeds binary width")
		}
	} else if !utf8.ValidString(value) {
		return "", moerr.NewInvalidInputNoCtx("invalid UTF-8 JSON_VALUE result")
	} else if target.Oid != types.T_text && target.Width >= 0 && len(value) > int(target.Width) && utf8.RuneCountInString(value) > int(target.Width) {
		return "", moerr.NewDataTruncatedNoCtx("JSON_VALUE", "result exceeds character width")
	}
	return value, nil
}

func jsonValueRequireScalar(extracted jsonValueExtracted) error {
	return jsonValueRequireScalarType(extracted.value.Type)
}

func jsonValueRequireScalarType(typ bytejson.TpCode) error {
	if typ == bytejson.TpCodeObject || typ == bytejson.TpCodeArray {
		return moerr.NewInvalidInputNoCtx("JSON_VALUE composite cannot be converted to a scalar")
	}
	return nil
}

func jsonValueNumericText(extracted jsonValueExtracted) (string, error) {
	if err := jsonValueRequireScalar(extracted); err != nil {
		return "", err
	}
	return jsonValueNumberText(extracted.text, extracted.value.Type == bytejson.TpCodeLiteral), nil
}

func parseJSONValueInt8(e jsonValueExtracted, _ types.Type) (int8, error) {
	v, err := parseJSONValueInt64(e, types.T_int8.ToType())
	if err = checkedIntegerRange(err, v, math.MinInt8, math.MaxInt8); err != nil {
		return 0, err
	}
	return int8(v), nil
}

func parseJSONValueInt16(e jsonValueExtracted, _ types.Type) (int16, error) {
	v, err := parseJSONValueInt64(e, types.T_int16.ToType())
	if err = checkedIntegerRange(err, v, math.MinInt16, math.MaxInt16); err != nil {
		return 0, err
	}
	return int16(v), nil
}

func parseJSONValueInt32(e jsonValueExtracted, _ types.Type) (int32, error) {
	v, err := parseJSONValueInt64(e, types.T_int32.ToType())
	if err = checkedIntegerRange(err, v, math.MinInt32, math.MaxInt32); err != nil {
		return 0, err
	}
	return int32(v), nil
}

func parseJSONValueInt64(e jsonValueExtracted, _ types.Type) (int64, error) {
	switch e.value.Type {
	case bytejson.TpCodeFloat64:
		v := e.value.GetFloat64()
		if v > math.MinInt64 && v < -float64(math.MinInt64) {
			return int64(math.RoundToEven(v)), nil
		}
	case bytejson.TpCodeInt64, bytejson.TpCodeUint64:
		if value, ok := bytejson.NumericToInt64(e.value); ok {
			return value, nil
		}
	case bytejson.TpCodeDecimal:
		if text, err := jsonValueRoundDecimalToInteger(e.text); err == nil {
			if value, err := strconv.ParseInt(text, 10, 64); err == nil {
				return value, nil
			}
		}
	case bytejson.TpCodeString:
		if value, err := strconv.ParseInt(jsonValueTrimNumericPrefix(e.text), 10, 64); err == nil {
			return value, nil
		}
	case bytejson.TpCodeLiteral:
		if e.value.Data[0] == bytejson.LiteralTrue {
			return 1, nil
		}
		return 0, nil
	}
	return 0, moerr.NewOutOfRangeNoCtxf("SIGNED", "JSON_VALUE value %q", e.text)
}

// MySQL accepts leading spaces and tabs in integer text but requires the
// entire remainder to be an integer, with no decimal point or exponent.
func jsonValueTrimNumericPrefix(text string) string {
	return strings.TrimLeft(text, " 	")
}

func parseJSONValueUnsignedText(text string) (uint64, error) {
	text = jsonValueTrimNumericPrefix(text)
	if strings.HasPrefix(text, "-") {
		if value, err := strconv.ParseInt(text, 10, 64); err == nil && value == 0 {
			return 0, nil
		}
	}
	return strconv.ParseUint(strings.TrimPrefix(text, "+"), 10, 64)
}

func checkedIntegerRange(err error, value, min, max int64) error {
	if err != nil {
		return err
	}
	if value < min || value > max {
		return moerr.NewOutOfRangeNoCtxf("SIGNED", "JSON_VALUE integer %d", value)
	}
	return nil
}

func parseJSONValueUint8(e jsonValueExtracted, _ types.Type) (uint8, error) {
	v, err := parseJSONValueUint64(e, types.T_uint8.ToType())
	if err = checkedUnsignedRange(err, v, math.MaxUint8); err != nil {
		return 0, err
	}
	return uint8(v), nil
}

func parseJSONValueUint16(e jsonValueExtracted, _ types.Type) (uint16, error) {
	v, err := parseJSONValueUint64(e, types.T_uint16.ToType())
	if err = checkedUnsignedRange(err, v, math.MaxUint16); err != nil {
		return 0, err
	}
	return uint16(v), nil
}

func parseJSONValueUint32(e jsonValueExtracted, _ types.Type) (uint32, error) {
	v, err := parseJSONValueUint64(e, types.T_uint32.ToType())
	if err = checkedUnsignedRange(err, v, math.MaxUint32); err != nil {
		return 0, err
	}
	return uint32(v), nil
}

func parseJSONValueUint64(e jsonValueExtracted, _ types.Type) (uint64, error) {
	switch e.value.Type {
	case bytejson.TpCodeFloat64:
		if v := e.value.GetFloat64(); v >= -0.5 && v < -float64(math.MinInt64) {
			return uint64(math.RoundToEven(v)), nil
		}
	case bytejson.TpCodeInt64, bytejson.TpCodeUint64:
		if value, ok := bytejson.NumericToUint64(e.value); ok {
			return value, nil
		}
	case bytejson.TpCodeDecimal:
		if text, err := jsonValueRoundDecimalToInteger(e.text); err == nil {
			if value, err := strconv.ParseUint(text, 10, 64); err == nil {
				return value, nil
			}
		}
	case bytejson.TpCodeString:
		if value, err := parseJSONValueUnsignedText(e.text); err == nil {
			return value, nil
		}
	case bytejson.TpCodeLiteral:
		if e.value.Data[0] == bytejson.LiteralTrue {
			return 1, nil
		}
		return 0, nil
	}
	return 0, moerr.NewOutOfRangeNoCtxf("UNSIGNED", "JSON_VALUE value %q", e.text)
}

func jsonValueRoundDecimalToInteger(text string) (string, error) {
	// A stored exact decimal rounds half away from zero before the integer
	// range check. DECIMAL(20,0) can represent every signed/unsigned input
	// in range, including values outside the signed integer domain.
	target := types.New(types.T_decimal128, 20, 0)
	rounded, err := convertJSONValueDecimal(text, target, false, types.ParseDecimal128)
	if err != nil {
		return "", err
	}
	return rounded.Format(0), nil
}

func checkedUnsignedRange(err error, value, max uint64) error {
	if err != nil {
		return err
	}
	if value > max {
		return moerr.NewOutOfRangeNoCtxf("UNSIGNED", "JSON_VALUE integer %d", value)
	}
	return nil
}

func parseJSONValueFloat32(e jsonValueExtracted, _ types.Type) (float32, error) {
	s, err := jsonValueNumericText(e)
	if err != nil {
		return 0, err
	}
	v, err := strconv.ParseFloat(s, 32)
	_, valid := jsonValueDecimalLayout(s)
	if !valid || err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, moerr.NewOutOfRangeNoCtxf("FLOAT", "JSON_VALUE value %q", s)
	}
	return float32(v), nil
}

func parseJSONValueFloat64(e jsonValueExtracted, _ types.Type) (float64, error) {
	s, err := jsonValueNumericText(e)
	if err != nil {
		return 0, err
	}
	v, err := strconv.ParseFloat(s, 64)
	_, valid := jsonValueDecimalLayout(s)
	if !valid || err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, moerr.NewOutOfRangeNoCtxf("DOUBLE", "JSON_VALUE value %q", s)
	}
	return v, nil
}

func parseJSONValueDecimal[T types.Decimal64 | types.Decimal128 | types.Decimal256](
	e jsonValueExtracted, target types.Type, parse func(string, int32, int32) (T, error),
) (T, error) {
	var zero T
	text, err := jsonValueNumericText(e)
	if err != nil {
		return zero, err
	}
	return convertJSONValueDecimal(text, target, false, parse)
}

func convertJSONValueDecimal[T types.Decimal64 | types.Decimal128 | types.Decimal256](
	text string, target types.Type, isDefault bool, parse func(string, int32, int32) (T, error),
) (T, error) {
	var zero T
	layout, ok := jsonValueDecimalLayout(text)
	if !ok {
		return zero, moerr.NewTruncatedWrongValue(moerr.Context(), "DECIMAL", text)
	}

	// MySQL checks the number of integer digits before rounding to scale.
	// The result may gain a leading digit when rounding carries across it.
	integerCapacity := int64(target.Width - target.Scale)
	if (!layout.zero && layout.exponent > integerCapacity-layout.integerDigits) ||
		(isDefault && layout.exponent < layout.fractionalDigits-int64(target.Scale)) {
		if isDefault {
			return zero, moerr.NewPreparedParamOutOfRange(moerr.Context(), "DECIMAL DEFAULT", "json_value")
		}
		return zero, moerr.NewPreparedParamOutOfRange(moerr.Context(), "DECIMAL", "json_value")
	}
	if layout.zero || layout.exponent < -int64(target.Scale)-1-layout.integerDigits {
		return zero, nil
	}
	width := target.Width
	if !isDefault {
		width++
	}
	return parse(strings.TrimSpace(text), width, target.Scale)
}

func parseJSONValueDecimal64(e jsonValueExtracted, target types.Type) (types.Decimal64, error) {
	return parseJSONValueDecimal(e, target, types.ParseDecimal64)
}

func parseJSONValueDecimal128(e jsonValueExtracted, target types.Type) (types.Decimal128, error) {
	return parseJSONValueDecimal(e, target, types.ParseDecimal128)
}

func parseJSONValueDecimal256(e jsonValueExtracted, target types.Type) (types.Decimal256, error) {
	return parseJSONValueDecimal(e, target, types.ParseDecimal256)
}

func parseJSONValueDate(e jsonValueExtracted, _ types.Type) (types.Date, error) {
	s, err := jsonValueTemporalText(e)
	if err != nil {
		return 0, err
	}
	value, err := types.ParseDateCast(s)
	if err == nil && value == types.ZeroDate {
		err = moerr.NewTruncatedWrongValue(moerr.Context(), "datetime", s)
	}
	return value, err
}

func parseJSONValueTime(e jsonValueExtracted, target types.Type) (types.Time, error) {
	s, err := jsonValueTemporalText(e)
	if err != nil {
		return 0, err
	}
	s = types.TruncateTemporalFractionForParse(s, target.Scale)
	return types.ParseTime(s, target.Scale)
}

func parseJSONValueDatetime(e jsonValueExtracted, target types.Type) (types.Datetime, error) {
	s, err := jsonValueTemporalText(e)
	if err != nil {
		return 0, err
	}
	return jsonValueDatetime(s, target.Scale, false)
}

func jsonValueTemporalText(e jsonValueExtracted) (string, error) {
	switch e.value.Type {
	case bytejson.TpCodeString, bytejson.TpCodeDate, bytejson.TpCodeTime, bytejson.TpCodeDatetime:
		return strings.TrimSpace(e.text), nil
	default:
		return "", moerr.NewInvalidInputNoCtx("JSON_VALUE temporal conversion requires a JSON string or temporal scalar")
	}
}

func jsonValueDatetime(text string, scale int32, allowDate bool) (types.Datetime, error) {
	if !allowDate && !strings.ContainsAny(text, " T") && len(text) < 14 {
		return 0, moerr.NewTruncatedWrongValue(moerr.Context(), "datetime", text)
	}
	value, err := types.ParseDatetime(types.TruncateTemporalFractionForParse(text, scale), scale)
	if err == nil && value == types.ZeroDatetime {
		err = moerr.NewTruncatedWrongValue(moerr.Context(), "datetime", text)
	}
	return value, err
}

func parseJSONValueYear(e jsonValueExtracted, _ types.Type) (types.MoYear, error) {
	v, err := parseJSONValueInt64(e, types.T_int64.ToType())
	if err != nil {
		return 0, err
	}
	return jsonValueYear(v)
}

func jsonValueYear(v int64) (types.MoYear, error) {
	year := types.MoYear(v)
	if v != int64(year) || types.ValidateMoYear(year) != nil {
		return 0, moerr.NewPreparedParamOutOfRange(moerr.Context(), "YEAR", "json_value")
	}
	return year, nil
}

// ConvertJSONValueDefault converts a DEFAULT to the target's native value.
// Binding stores this value directly so evaluation never casts it again.
func ConvertJSONValueDefault(ctx context.Context, text, temporal string, target types.Type) (any, error) {
	if temporal != "" {
		var err error
		text, err = jsonValueTypedTemporalDefault(text, temporal)
		if err != nil {
			return nil, err
		}
	}
	e := jsonValueExtracted{value: bytejson.ByteJson{Type: bytejson.TpCodeString}, text: text}
	// typeswitch:partial MySQL JSON_VALUE RETURNING has no TIMESTAMP or low-precision float target.
	switch target.Oid {
	case types.T_char, types.T_varchar, types.T_text, types.T_binary, types.T_varbinary, types.T_blob:
		value, err := jsonValueText(text, target)
		if err != nil {
			return nil, moerr.NewPreparedParamOutOfRange(ctx, "CHAR DEFAULT", "json_value")
		}
		return value, nil
	case types.T_int64, types.T_uint64, types.T_year:
		return jsonValueIntegerDefault(ctx, text, target.Oid)
	case types.T_float32:
		return parseJSONValueFloat32(e, target)
	case types.T_float64:
		return parseJSONValueFloat64(e, target)
	case types.T_decimal64:
		return convertJSONValueDecimal(text, target, true, types.ParseDecimal64)
	case types.T_decimal128:
		return convertJSONValueDecimal(text, target, true, types.ParseDecimal128)
	case types.T_decimal256:
		return convertJSONValueDecimal(text, target, true, types.ParseDecimal256)
	case types.T_date:
		return parseJSONValueDate(e, target)
	case types.T_time, types.T_datetime:
		if !jsonValueTemporalDefaultScaleFits(text, target.Scale) {
			return nil, moerr.NewPreparedParamOutOfRange(ctx, jsonValueTargetName(target.Oid)+" DEFAULT", "json_value")
		}
		if target.Oid == types.T_time {
			return parseJSONValueTime(e, target)
		}
		return jsonValueDatetime(strings.TrimSpace(text), target.Scale, temporal == "date")
	case types.T_json:
		value, err := types.ParseSliceToByteJsonWithDepthLimit([]byte(text), bytejson.JSONDocumentMaxNestingDepth)
		if err != nil {
			return nil, jsonValueDocumentSyntaxError([]byte(text))
		}
		encoded, err := value.Marshal()
		return string(encoded), err
	default:
		return nil, moerr.NewInvalidArg(ctx, "json_value RETURNING type", target.String())
	}
}

func jsonValueIntegerDefault(ctx context.Context, text string, oid types.T) (any, error) {
	input := jsonValueTrimNumericPrefix(text)
	name := jsonValueTargetName(oid)
	unsigned := oid == types.T_uint64
	if oid != types.T_year {
		name = "INTEGER " + name
	}
	// Parse the complete literal first. Text containing a fraction or
	// exponent is a bad integer spelling; a valid out-of-range integer
	// gets the range diagnostic.
	var value any
	var err error
	if unsigned {
		value, err = strconv.ParseUint(strings.TrimPrefix(input, "+"), 10, 64)
		if strings.HasPrefix(input, "-") {
			if _, negErr := strconv.ParseInt(input, 10, 64); !errors.Is(negErr, strconv.ErrSyntax) {
				err = strconv.ErrRange
			}
		}
	} else {
		var signed int64
		signed, err = strconv.ParseInt(input, 10, 64)
		if err == nil && oid == types.T_year {
			return jsonValueYear(signed)
		}
		value = signed
	}
	switch {
	case errors.Is(err, strconv.ErrSyntax):
		return nil, moerr.NewTruncatedWrongValue(ctx, name, text)
	case err != nil:
		return nil, moerr.NewPreparedParamOutOfRange(ctx, jsonValueTargetName(oid)+" DEFAULT", "json_value")
	default:
		return value, nil
	}
}

func jsonValueTypedTemporalDefault(text, temporal string) (string, error) {
	switch temporal {
	case "date":
		v, err := types.ParseDateCastWithoutTime(text)
		if err != nil || v == types.ZeroDate {
			return "", moerr.NewTruncatedWrongValue(moerr.Context(), "date", text)
		}
		return v.String(), nil
	case "time":
		v, err := types.ParseTimeWithoutDate(text, 6)
		if err != nil {
			return "", err
		}
		return v.String2(jsonValueTemporalLiteralScale(text)), nil
	case "timestamp":
		v, err := jsonValueDatetime(strings.TrimSpace(text), 6, false)
		if err != nil || v == types.ZeroDatetime {
			return "", moerr.NewTruncatedWrongValue(moerr.Context(), "datetime", text)
		}
		return v.String2(jsonValueTemporalLiteralScale(text)), nil
	default:
		return "", moerr.NewInvalidInputNoCtx("invalid JSON_VALUE temporal DEFAULT")
	}
}

func jsonValueTemporalLiteralScale(text string) int32 {
	_, fraction, _ := strings.Cut(strings.TrimSpace(text), ".")
	return int32(min(6, len(fraction)))
}

func jsonValueTemporalDefaultScaleFits(text string, scale int32) bool {
	_, fraction, _ := strings.Cut(strings.TrimSpace(text), ".")
	return len(strings.TrimRight(fraction, "0")) <= int(scale)
}

// jsonValueNumberText normalizes a numeric input for binding and execution.
// A JSON string is not a boolean, so callers must opt in to boolean spelling.
func jsonValueNumberText(text string, allowBoolean bool) string {
	text = strings.TrimSpace(text)
	if allowBoolean {
		switch {
		case strings.EqualFold(text, "true"):
			return "1"
		case strings.EqualFold(text, "false"):
			return "0"
		}
	}
	return text
}

type jsonValueDecimalShape struct {
	integerDigits, fractionalDigits, exponent int64
	zero                                      bool
}

func jsonValueDecimalLayout(text string) (jsonValueDecimalShape, bool) {
	mantissa, exponentText, hasExponent := strings.Cut(strings.TrimSpace(text), "e")
	if !hasExponent {
		mantissa, exponentText, hasExponent = strings.Cut(mantissa, "E")
	}
	if len(mantissa) > 0 && (mantissa[0] == '+' || mantissa[0] == '-') {
		mantissa = mantissa[1:]
	}

	var digits, leadingZeros, fractionalDigits int64
	dot := false
	for i := 0; i < len(mantissa); i++ {
		ch := mantissa[i]
		if ch == '.' && !dot {
			dot = true
			continue
		}
		if ch < '0' || ch > '9' {
			return jsonValueDecimalShape{}, false
		}
		digits++
		if dot {
			fractionalDigits++
		}
		if ch == '0' && leadingZeros == digits-1 {
			leadingZeros++
		}
	}
	if digits == 0 {
		return jsonValueDecimalShape{}, false
	}

	// Saturate oversized exponents while checking every character.
	// The exponent's magnitude never controls memory allocation.
	var exponent int64
	if hasExponent {
		negative := strings.HasPrefix(exponentText, "-")
		if negative || strings.HasPrefix(exponentText, "+") {
			exponentText = exponentText[1:]
		}
		if exponentText == "" {
			return jsonValueDecimalShape{}, false
		}
		for i := 0; i < len(exponentText); i++ {
			ch := exponentText[i]
			if ch < '0' || ch > '9' {
				return jsonValueDecimalShape{}, false
			}
			digit := int64(ch - '0')
			if exponent > (math.MaxInt64-digit)/10 {
				exponent = math.MaxInt64
			} else {
				exponent = exponent*10 + digit
			}
		}
		if negative {
			exponent = -exponent
		}
	}
	return jsonValueDecimalShape{
		integerDigits:    digits - fractionalDigits - leadingZeros,
		fractionalDigits: fractionalDigits,
		exponent:         exponent,
		zero:             digits == leadingZeros,
	}, true
}
