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
	"errors"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/util/json"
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

// ValidateJSONValueDocumentType is shared by binding and runtime parameter
// admission for the clause-bearing overload.
func ValidateJSONValueDocumentType(ctx context.Context, typ types.Type) error {
	switch typ.Oid {
	case types.T_any, types.T_json,
		types.T_char, types.T_varchar, types.T_text,
		types.T_binary, types.T_varbinary, types.T_blob:
		return nil
	default:
		return moerr.NewJSONValueDocumentType(ctx)
	}
}

func ParseJSONValuePath(ctx context.Context, text string) (bytejson.Path, error) {
	path, position, err := bytejson.ParseJSONValuePath(text)
	if err != nil {
		return path, moerr.NewJSONValueInvalidPath(ctx, position)
	}
	return path, nil
}

// jsonValueInputParameter reads a document or expression-valued path.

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
	if err := ValidateJSONValueDocumentType(ctx, *ivecs[0].GetType()); err != nil {
		return err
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

func jsonValueExtractAtPath(ctx context.Context, doc []byte, docType types.T, path bytejson.Path) jsonValueExtracted {
	if err := ctx.Err(); err != nil {
		return jsonValueExtracted{state: jsonValueHardError, err: err}
	}
	var err error

	var value bytejson.ByteJson
	if docType == types.T_json {
		// T_json values are normally validated by the storage layer, but an
		// expression can still provide an empty/malformed binary payload (for
		// example through a test vector or a remote plan).
		value, err = decodeJSONValueStored(doc)
		if err != nil {
			if bytejson.IsJSONDocumentDepthError(err) {
				err = moerr.NewJSONValueDocumentDepth(moerr.Context())
			}
			return jsonValueExtracted{state: jsonValueHardError, err: err}
		}
	} else {
		value, err = parseJSONValueTextDocument(ctx, doc)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrJSONValueInvalidDocument) {
				return jsonValueExtracted{state: jsonValueSourceParseError, err: err}
			}
			return jsonValueExtracted{state: jsonValueHardError, err: err}
		}
	}

	matched, exists, multiple, err := value.QuerySingleDistinctValue(ctx, path)
	if err != nil {
		return jsonValueExtracted{state: jsonValueHardError, err: err}
	}
	if multiple {
		return jsonValueExtracted{state: jsonValueMultiple}
	}
	if !exists {
		return jsonValueExtracted{state: jsonValueEmpty}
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
	docType := ivecs[0].GetType()
	binaryDoc := docType.Charset == types.CharsetBinary || docType.Oid == types.T_binary ||
		docType.Oid == types.T_varbinary || docType.Oid == types.T_blob
	ctx := jsonValueEvaluationContext(proc)

	for row := uint64(0); row < uint64(length); row++ {
		if err := ctx.Err(); err != nil {
			return err
		}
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
		parsedPath, pathParseErr := ParseJSONValuePath(ctx, util.UnsafeBytesToString(path))
		if pathParseErr != nil {
			return pathParseErr
		}
		if docNull {
			if err := appendNull(); err != nil {
				return err
			}
			continue
		}

		// A binary string is eligible as a SQL string argument, but MySQL
		// rejects its charset at evaluation only if the row is non-NULL.
		if docType.Oid != types.T_json && binaryDoc {
			return moerr.NewInvalidJSONCharset(ctx, "binary")
		}
		extracted := jsonValueExtractAtPath(ctx, doc, docType.Oid, parsedPath)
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

func parseJSONValueTextDocument(ctx context.Context, doc []byte) (bytejson.ByteJson, error) {
	value, err := bytejson.ParseJSONValueDocument(ctx, doc)
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return value, err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return value, ctxErr
	}
	if bytejson.IsJSONDocumentDepthError(err) {
		return value, moerr.NewJSONValueDocumentDepth(ctx)
	}
	if !moerr.IsMoErrCode(err, moerr.ErrJSONValueInvalidDocument) {
		err = jsonValueDocumentSyntaxError(doc)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return value, ctxErr
		}
	}
	return value, err
}

// Format the SQL/JSON diagnostic from the input syntax. The JSON parser's
// internal error can embed the source text, so do not expose it as a warning.
func jsonValueDocumentSyntaxError(doc []byte) *moerr.Error {
	reason, pos := "Invalid value.", 0
	if syntax := json.StandardSyntaxError(doc); syntax != nil {
		pos = max(0, int(syntax.Offset)-1)
		message := syntax.Error()
		switch {
		case len(strings.Trim(util.UnsafeBytesToString(doc), " \t\r\n")) == 0:
			reason, pos = "The document is empty.", len(doc)
		case message == "unexpected end of JSON input":
			pos = len(doc)
			if jsonValueEndsInsideString(doc) {
				reason = "Missing a closing quotation mark in string."
			} else if len(doc) != 0 && doc[pos-1] == '{' {
				reason = "Missing a name for object member."
			} else if missing := jsonValueMissingNumberPart(doc); missing != "" {
				reason = missing
			}
		case strings.Contains(message, "after top-level value"):
			reason = "The document root must not be followed by other values."
		case strings.Contains(message, "looking for beginning of object key"):
			reason = "Missing a name for object member."
		case strings.Contains(message, "after object key:value pair"):
			reason = "Missing a comma or '}' after an object member."
		case strings.Contains(message, "after array element"):
			reason = "Missing a comma or ']' after an array element."
		case strings.Contains(message, "numeric literal"):
			// Older standard scanners detect a missing digit by probing a
			// synthetic space at EOF while their offset still points at the
			// last byte. Go 1.27 can report a plain unexpected EOF instead.
			if pos == len(doc)-1 && doc[pos] != ' ' && strings.HasPrefix(message, "invalid character ' '") {
				pos = len(doc)
			}
			if missing := jsonValueMissingNumberPart(doc[:pos]); missing != "" {
				reason = missing
			}
		}
	}
	return moerr.NewJSONValueInvalidDocument(moerr.Context(), reason, pos)
}

// Once a syntax error has been located, the bytes already consumed distinguish
// an unfinished exponent from a missing fractional digit.
func jsonValueMissingNumberPart(prefix []byte) string {
	i := len(prefix) - 1
	if i > 0 && (prefix[i] == '+' || prefix[i] == '-') {
		i--
		if prefix[i] != 'e' && prefix[i] != 'E' {
			return ""
		}
	}
	if i < 1 || prefix[i-1] < '0' || prefix[i-1] > '9' {
		return ""
	}
	switch prefix[i] {
	case 'e', 'E':
		return "Miss exponent in number."
	case '.':
		return "Miss fraction part in number."
	default:
		return ""
	}
}

func jsonValueEndsInsideString(doc []byte) bool {
	quoted := false
	for i := 0; i < len(doc); i++ {
		if doc[i] == '"' {
			quoted = !quoted
		} else if quoted && doc[i] == '\\' {
			i++
		}
	}
	return quoted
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
	value, err := parseJSONValueFloat64(e, types.T_float64.ToType())
	if err != nil {
		return 0, moerr.NewOutOfRangeNoCtxf("FLOAT", "JSON_VALUE value %q", e.text)
	}
	// MySQL narrows the valid double directly. A magnitude outside FLOAT's
	// finite range can round to infinity at runtime. DEFAULT has its own
	// bind-time range check.
	return float32(value), nil
}

func parseJSONValueFloat64(e jsonValueExtracted, _ types.Type) (float64, error) {
	if e.value.Type == bytejson.TpCodeFloat64 {
		// Use the value decoded from the document before any result formatting.
		return e.value.GetFloat64(), nil
	}
	if err := jsonValueRequireScalar(e); err != nil {
		return 0, err
	}
	if e.text == "" {
		return 0, nil
	}
	text := strings.TrimLeft(e.text, jsonValueRealWhitespace)
	if e.value.Type == bytejson.TpCodeLiteral {
		text = jsonValueNumberText(text, true)
	}
	value, ok := parseJSONValueRealText(text)
	if !ok {
		return 0, moerr.NewOutOfRangeNoCtxf("DOUBLE", "JSON_VALUE value %q", e.text)
	}
	return value, nil
}

const jsonValueRealWhitespace = " \t\r\n\v\f"

func parseJSONValueRealText(text string) (float64, bool) {
	_, valid := jsonValueDecimalLayout(text)
	if !valid {
		return 0, false
	}
	value, err := strconv.ParseFloat(text, 64)
	return value, err == nil
}

func parseJSONValueRealDefault(ctx context.Context, input string) (float64, error) {
	text := strings.Trim(input, jsonValueRealWhitespace)
	if text == "" {
		return 0, nil
	}
	value, ok := parseJSONValueRealText(text)
	if !ok {
		return 0, moerr.NewTruncatedWrongValue(ctx, "DOUBLE", input)
	}
	return value, nil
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
	value, err := parseJSONValueDecimal(e, target, types.ParseDecimal256)
	// The pre-rounding precision check allows a single carry digit.
	// At most 10^18 fits in a signed 64-bit coefficient.
	return types.Decimal64(value.B0_63), err
}

func parseJSONValueDecimal128(e jsonValueExtracted, target types.Type) (types.Decimal128, error) {
	value, err := parseJSONValueDecimal(e, target, types.ParseDecimal256)
	// At most 10^38 fits in a signed 128-bit coefficient.
	return types.Decimal128{B0_63: value.B0_63, B64_127: value.B64_127}, err
}

func parseJSONValueDecimal256(e jsonValueExtracted, target types.Type) (types.Decimal256, error) {
	return parseJSONValueDecimal(e, target, types.ParseDecimal256)
}

func parseJSONValueDate(e jsonValueExtracted, _ types.Type) (types.Date, error) {
	s, err := jsonValueTemporalText(e)
	if err != nil {
		return 0, err
	}
	if wall, _, ok := jsonValueDatetimeOffset(s); ok {
		s = wall
	}
	value, err := types.ParseDateCast(jsonValueCompactDate(s))
	if err == nil && value == types.ZeroDate {
		err = moerr.NewTruncatedWrongValue(moerr.Context(), "datetime", s)
	}
	return value, err
}

func jsonValueCompactDate(text string) string {
	if len(text) == 6 && strings.Trim(text, "0123456789") == "" {
		return jsonValueExpandShortYear(text)
	}
	return text
}

// Compact YYMMDD and YYMMDDHHMMSS use the MySQL 00–69 / 70–99 year split.
func jsonValueExpandShortYear(s string) string {
	if s[:2] >= "70" {
		return "19" + s
	}
	return "20" + s
}

func parseJSONValueTime(e jsonValueExtracted, target types.Type) (types.Time, error) {
	s := strings.TrimSpace(e.text)
	switch e.value.Type {
	case bytejson.TpCodeTime:
		return parseJSONValueTimeText(s, target)
	case bytejson.TpCodeString:
	default:
		return 0, moerr.NewInvalidInputNoCtx("JSON_VALUE TIME conversion requires a JSON string or TIME scalar")
	}

	if wall, _, ok := jsonValueDatetimeOffset(s); ok {
		s = wall
	}
	// MySQL accepts an empty fractional field in textual TIME inputs.
	whole, fraction, hasFraction := strings.Cut(s, ".")
	if hasFraction && fraction == "" {
		s = whole
	}
	compactDatetime := (len(whole) == 12 || len(whole) == 14) && strings.Trim(whole, "0123456789") == ""
	if compactDatetime || (len(whole) >= 12 && strings.ContainsAny(whole, " T")) {
		if wall, err := jsonValueDatetime(s, target.Scale, false, false); err == nil {
			return jsonValueWallClock(wall), nil
		}
	}
	// The strict-colon rule applies to durations, after the datetime attempt.
	if !strings.ContainsRune(s, ':') {
		return 0, moerr.NewTruncatedWrongValue(moerr.Context(), "time", s)
	}
	return parseJSONValueTimeText(s, target)
}

func parseJSONValueTimeText(s string, target types.Type) (types.Time, error) {
	if s == "" {
		return 0, moerr.NewTruncatedWrongValue(moerr.Context(), "time", s)
	}
	full, err := types.ParseTime(types.TruncateTemporalFractionForParse(s, 6), 6)
	if err != nil {
		return 0, err
	}
	if !jsonValueTimeInRange(full) {
		return 0, moerr.NewPreparedParamOutOfRange(moerr.Context(), "TIME", "json_value")
	}
	return full.TruncateToScaleWithoutRounding(target.Scale), nil
}

func jsonValueTimeInRange(v types.Time) bool {
	const limit = types.Time((838*3600 + 59*60 + 59) * 1_000_000)
	return v >= -limit && v <= limit
}

// jsonValueDatetimeOffset recognizes an offset following a datetime's clock.
// Offsets on typed TIMESTAMP literals use the session zone. A JSON string
// being extracted as TIME uses the clock fields directly.
func jsonValueDatetimeOffset(text string) (wall string, offset int, ok bool) {
	if len(text) < 25 {
		return text, 0, false
	}
	n := len(text) - 6
	if (text[n] != '-' && text[n] != '+') || text[n+3] != ':' {
		return text, 0, false
	}
	hourDigits, minuteDigits := text[n+1:n+3], text[n+4:]
	if strings.Trim(hourDigits, "0123456789") != "" || strings.Trim(minuteDigits, "0123456789") != "" {
		return text, 0, false
	}
	hours, _ := strconv.Atoi(hourDigits)
	minutes, _ := strconv.Atoi(minuteDigits)
	if hours > 14 || minutes > 59 || hours == 14 && minutes != 0 || text[n:] == "-00:00" {
		return text, 0, false
	}
	offset = 3600*hours + 60*minutes
	if text[n] == '-' {
		offset = -offset
	}
	return text[:n], offset, true
}

func parseJSONValueDatetime(e jsonValueExtracted, target types.Type) (types.Datetime, error) {
	s, err := jsonValueTemporalText(e)
	if err != nil {
		return 0, err
	}
	if wall, _, ok := jsonValueDatetimeOffset(s); ok {
		s = wall
	}
	return jsonValueDatetime(s, target.Scale, true, false)
}

func jsonValueTemporalText(e jsonValueExtracted) (string, error) {
	switch e.value.Type {
	case bytejson.TpCodeString, bytejson.TpCodeDate, bytejson.TpCodeTime, bytejson.TpCodeDatetime:
		return strings.TrimSpace(e.text), nil
	default:
		return "", moerr.NewInvalidInputNoCtx("JSON_VALUE temporal conversion requires a JSON string or temporal scalar")
	}
}

func jsonValueDatetime(text string, scale int32, allowCompactDate, roundFraction bool) (types.Datetime, error) {
	original := text
	whole, fraction, fractional := strings.Cut(text, ".")
	if strings.Trim(whole, "0123456789") == "" {
		if len(whole) == 12 {
			text = jsonValueExpandShortYear(whole)
			if fractional {
				text += "." + fraction
			}
		} else if allowCompactDate && !fractional && (len(whole) == 6 || len(whole) == 8) {
			text = jsonValueCompactDate(whole) + "000000"
		}
	}
	if !strings.ContainsAny(text, " T") && len(text) < 14 {
		return 0, moerr.NewTruncatedWrongValue(moerr.Context(), "datetime", original)
	}
	if !roundFraction {
		text = types.TruncateTemporalFractionForParse(text, scale)
	}
	value, err := types.ParseDatetime(text, scale)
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
func ConvertJSONValueDefault(ctx context.Context, text, temporal string, target types.Type, proc *process.Process) (any, error) {
	if temporal != "" {
		value, formatted, err := jsonValueTypedTemporalDefault(ctx, text, temporal, target, proc)
		if err != nil || value != nil {
			return value, err
		}
		text = formatted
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
		value, err := parseJSONValueRealDefault(ctx, text)
		if err != nil {
			return nil, err
		}
		if math.Abs(value) > math.MaxFloat32 {
			return nil, moerr.NewPreparedParamOutOfRange(ctx, "FLOAT DEFAULT", "json_value")
		}
		return float32(value), nil
	case types.T_float64:
		return parseJSONValueRealDefault(ctx, text)
	// Parse defaults with the same exact decimal parser used for extraction.
	// The default precision check bounds the coefficient before narrowing.
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		value, err := convertJSONValueDecimal(text, target, true, types.ParseDecimal256)
		if err != nil {
			return nil, err
		}
		switch target.Oid {
		case types.T_decimal64:
			return types.Decimal64(value.B0_63), nil
		case types.T_decimal128:
			return types.Decimal128{B0_63: value.B0_63, B64_127: value.B64_127}, nil
		case types.T_decimal256:
			return value, nil
		default:
			return nil, moerr.NewInvalidArg(ctx, "json_value RETURNING type", target.String())
		}
	case types.T_date, types.T_time, types.T_datetime:
		if wall, offset, ok := jsonValueDatetimeOffset(strings.TrimSpace(text)); ok {
			scale := target.Scale
			roundFraction := false
			if target.Oid == types.T_date {
				// Rounding to microseconds can change the normalized date.
				scale = 6
				truncate, err := process.ResolveTimeTruncateFractional(proc)
				if err != nil {
					return nil, err
				}
				roundFraction = !truncate
			} else if !jsonValueTemporalDefaultScaleFits(wall, scale) {
				return nil, moerr.NewPreparedParamOutOfRange(ctx, "TIME DEFAULT", "json_value")
			}
			value, err := jsonValueDatetime(wall, scale, false, roundFraction)
			if err != nil {
				return nil, err
			}
			value = normalizeJSONValueDefaultOffset(value, offset, jsonValueDefaultTimeZone(proc))
			return jsonValueCalendarDefault(ctx, value, text, target)
		}
		if target.Oid == types.T_date {
			return parseJSONValueDate(e, target)
		}
		if !jsonValueTemporalDefaultScaleFits(text, target.Scale) {
			return nil, moerr.NewPreparedParamOutOfRange(ctx, jsonValueTargetName(target.Oid)+" DEFAULT", "json_value")
		}
		if target.Oid == types.T_time {
			return parseJSONValueTimeText(strings.TrimSpace(text), target)
		}
		return jsonValueDatetime(strings.TrimSpace(text), target.Scale, true, false)
	case types.T_json:
		value, err := parseJSONValueTextDocument(ctx, util.UnsafeStringToBytes(text))
		if err != nil {
			return nil, err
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

// Use the source calendar or clock value for temporal targets. For other
// targets MySQL reads the typed literal's formatted value.
func jsonValueTypedTemporalDefault(ctx context.Context, text, temporal string, target types.Type, proc *process.Process) (any, string, error) {
	var wall types.Datetime
	var clock types.Time
	var rendered string
	loc := jsonValueDefaultTimeZone(proc)
	switch temporal {
	case "date":
		v, err := types.ParseDateCastWithoutTime(jsonValueCompactDate(strings.TrimSpace(text)))
		if err != nil || v == types.ZeroDate {
			return nil, "", moerr.NewJSONValueTemporalLiteral(ctx, "DATE", text)
		}
		wall = v.ToDatetime()
		rendered = v.String()
	case "time":
		v, err := types.ParseTimeWithoutDate(text, 6)
		if err != nil || strings.TrimSpace(text) == "" || !jsonValueTimeInRange(v) {
			return nil, "", moerr.NewJSONValueTemporalLiteral(ctx, "TIME", text)
		}
		clock = v
		rendered = v.String2(jsonValueTemporalLiteralScale(text))
		// typeswitch:partial Only DATE and DATETIME require a calendar date.
		if target.Oid == types.T_date || target.Oid == types.T_datetime {
			// MySQL anchors a typed TIME to the date at binding, including
			// PREPARE. A view is bound again when its query is opened.
			now := time.Now()
			if proc != nil && proc.GetUnixTime() != 0 {
				now = time.Unix(0, proc.GetUnixTime())
			}
			date := types.DatetimeFromUnix(loc, now.Unix()).ToDate()
			wall = date.ToDatetime() + types.Datetime(v)
		}
	case "timestamp":
		local := strings.TrimSpace(text)
		local, offset, hasOffset := jsonValueDatetimeOffset(local)
		v, err := jsonValueDatetime(local, 6, false, true)
		if err != nil {
			return nil, "", moerr.NewJSONValueTemporalLiteral(ctx, "DATETIME", text)
		}
		wall = v
		if hasOffset {
			wall = normalizeJSONValueDefaultOffset(v, offset, loc)
		}
		rendered = wall.String2(jsonValueTemporalLiteralScale(local))
	default:
		return nil, "", moerr.NewInvalidInput(ctx, "invalid JSON_VALUE temporal DEFAULT")
	}

	// typeswitch:partial JSON_VALUE accepts only DATE, TIME and DATETIME here.
	switch target.Oid {
	case types.T_date, types.T_time, types.T_datetime:
		if temporal == "time" && target.Oid == types.T_time {
			if clock != clock.TruncateToScaleWithoutRounding(target.Scale) {
				return nil, "", moerr.NewPreparedParamOutOfRange(ctx, "TIME DEFAULT", "json_value")
			}
			return clock, "", nil
		}
		value, err := jsonValueCalendarDefault(ctx, wall, text, target)
		return value, "", err
	default:
		return nil, rendered, nil
	}
}

// DATE and DATETIME defaults must stay within the calendar after offset
// normalization. TIME uses only the wall clock.
func jsonValueCalendarDefault(ctx context.Context, wall types.Datetime, text string, target types.Type) (any, error) {
	if target.Oid != types.T_time && (wall < types.DatetimeEpoch || wall.Year() > types.MaxDatetimeYear) {
		return nil, moerr.NewTruncatedWrongValue(ctx, strings.ToLower(target.Oid.String()), text)
	}
	if target.Oid == types.T_date {
		return wall.ToDate(), nil
	}
	if wall != wall.TruncateToScaleWithoutRounding(target.Scale) {
		return nil, moerr.NewPreparedParamOutOfRange(ctx, "TIME DEFAULT", "json_value")
	}
	if target.Oid == types.T_datetime {
		return wall, nil
	}
	return jsonValueWallClock(wall), nil
}

func jsonValueWallClock(wall types.Datetime) types.Time {
	const microsPerDay = types.SecsPerDay * types.MicroSecsPerSec
	clock := int64(wall) % microsPerDay
	if clock < 0 {
		clock += microsPerDay
	}
	return types.Time(clock)
}

func jsonValueDefaultTimeZone(proc *process.Process) *time.Location {
	if proc != nil && proc.GetSessionInfo().TimeZone != nil {
		return proc.GetSessionInfo().TimeZone
	}
	return time.UTC
}

func normalizeJSONValueDefaultOffset(wall types.Datetime, offset int, loc *time.Location) types.Datetime {
	ts := wall.ConvertToGoTime(time.FixedZone("", offset))
	return types.DatetimeFromUnixWithNsec(loc, ts.Unix(), int64(ts.Nanosecond()))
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
