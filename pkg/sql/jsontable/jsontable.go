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

// Package jsontable holds the JSON_TABLE plan payload and the conversion of
// JSON values to column values. The planner uses it to validate DEFAULT
// values; the table function uses it to produce rows.
package jsontable

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// Column kinds and ON EMPTY / ON ERROR actions, as spelled in the parser tree.
const (
	KindPath       = "path"
	KindExists     = "exists"
	KindOrdinality = "ordinality"
	KindNested     = "nested"

	ActionNull    = "null"
	ActionError   = "error"
	ActionDefault = "default"
)

// Spec is the FUNCTION_SCAN payload of a JSON_TABLE call.
type Spec struct {
	RootPath string   `json:"root_path"`
	Columns  []Column `json:"columns"`
}

// Response is an ON EMPTY or ON ERROR clause.
type Response struct {
	Action  string `json:"action"`
	Default string `json:"default,omitempty"`
}

// Column is one COLUMNS entry. A nested entry has only Path and Children.
type Column struct {
	// Name is the lower-case binding name; OriginName keeps the user spelling
	// for error messages.
	Name       string     `json:"name,omitempty"`
	OriginName string     `json:"origin_name,omitempty"`
	Kind       string     `json:"kind"`
	Type       types.Type `json:"type"`
	Path       string     `json:"path,omitempty"`
	OnEmpty    Response   `json:"on_empty"`
	OnError    Response   `json:"on_error"`
	Children   []Column   `json:"children,omitempty"`
}

// SupportedType reports whether JSON_TABLE can produce a column of type oid.
func SupportedType(oid types.T) bool {
	switch oid {
	case types.T_bool, types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64, types.T_decimal64, types.T_decimal128,
		types.T_char, types.T_varchar, types.T_text, types.T_binary, types.T_varbinary, types.T_blob,
		types.T_json, types.T_date, types.T_time, types.T_datetime, types.T_timestamp, types.T_year:
		return true
	}
	return false
}

// Failure classifies why a JSON value cannot be stored in a column.
type Failure int

const (
	// NoFailure means the value converted.
	NoFailure Failure = iota
	// InvalidValue: the value does not parse as the column type (MySQL 3156).
	InvalidValue
	// CastOutOfRange: a number is outside the 64-bit integer range (MySQL 3155).
	CastOutOfRange
	// OutOfRange: the value does not fit the column (MySQL 3669).
	OutOfRange
	// Composite: an array or object, or several values, for a scalar column (MySQL 3666).
	Composite
)

// Value is a converted column value. V holds the Go value that the vector of
// the column type stores: a fixed-size value, or []byte for string and JSON
// types.
type Value struct {
	V    any
	Null bool
}

// NullValue is SQL NULL.
var NullValue = Value{Null: true}

// Convert converts the values a column path selected. No value is not handled
// here: the caller applies ON EMPTY.
func Convert(matches []bytejson.ByteJson, typ types.Type, loc *time.Location) (Value, Failure) {
	if typ.Oid == types.T_json {
		value := matches[0]
		if len(matches) > 1 {
			value = bytejson.MergeToArray(matches)
		} else if value.IsNull() {
			return NullValue, NoFailure
		}
		data, err := types.EncodeJson(value)
		if err != nil {
			return NullValue, InvalidValue
		}
		return Value{V: data}, NoFailure
	}
	if len(matches) > 1 {
		return NullValue, Composite
	}
	return ConvertScalar(matches[0], typ, loc)
}

// ConvertScalar converts one JSON value to a non-JSON column type. It follows
// MySQL: JSON null is SQL NULL, and any lossy conversion except rounding of
// numbers to the column scale is a failure. Like MySQL, a DOUBLE rounds half
// to even when stored in an integer column.
func ConvertScalar(value bytejson.ByteJson, typ types.Type, loc *time.Location) (Value, Failure) {
	if value.IsNull() {
		return NullValue, NoFailure
	}
	if value.Type == bytejson.TpCodeObject || value.Type == bytejson.TpCodeArray {
		return NullValue, Composite
	}
	switch typ.Oid {
	case types.T_int8:
		return convertSigned[int8](value, math.MinInt8, math.MaxInt8)
	case types.T_int16:
		return convertSigned[int16](value, math.MinInt16, math.MaxInt16)
	case types.T_int32:
		return convertSigned[int32](value, math.MinInt32, math.MaxInt32)
	case types.T_int64:
		return convertSigned[int64](value, math.MinInt64, math.MaxInt64)
	case types.T_uint8:
		return convertUnsigned[uint8](value, math.MaxUint8)
	case types.T_uint16:
		return convertUnsigned[uint16](value, math.MaxUint16)
	case types.T_uint32:
		return convertUnsigned[uint32](value, math.MaxUint32)
	case types.T_uint64:
		return convertUnsigned[uint64](value, math.MaxUint64)
	case types.T_bit:
		// MySQL stores the integer's bit pattern. For BIT(64), a
		// negative signed value therefore fits without losing any bits.
		if typ.Width < 1 || typ.Width > types.MaxBitLen {
			return NullValue, OutOfRange
		}
		if value.Type == bytejson.TpCodeFloat64 {
			// MySQL coerces a JSON DOUBLE to a signed integer before
			// storing its bits. It rejects both -2^63 and the largest
			// representable double below 2^63. Exact JSON integers,
			// including the full unsigned range, skip these bounds.
			f := value.GetFloat64()
			if math.IsNaN(f) || f <= math.MinInt64 || f >= math.Nextafter(float64(math.MaxInt64), 0) {
				return NullValue, CastOutOfRange
			}
		}
		v, failure := convertUnsigned[uint64](value, math.MaxUint64)
		if failure == OutOfRange {
			signed, signedFailure := convertSigned[int64](value, math.MinInt64, math.MaxInt64)
			if signedFailure == NoFailure {
				v, failure = Value{V: uint64(signed.V.(int64))}, NoFailure
			}
		}
		if failure == NoFailure && v.V.(uint64)>>typ.Width != 0 {
			return NullValue, OutOfRange
		}
		return v, failure
	case types.T_bool:
		v, failure := convertSigned[int64](value, math.MinInt64, math.MaxInt64)
		if failure != NoFailure {
			return v, failure
		}
		return Value{V: v.V.(int64) != 0}, NoFailure
	case types.T_float32, types.T_float64:
		return convertFloat(value, typ.Oid)
	case types.T_decimal64, types.T_decimal128:
		return convertDecimal(value, typ)
	case types.T_char, types.T_varchar, types.T_text, types.T_binary, types.T_varbinary, types.T_blob:
		text, ok := scalarText(value)
		if !ok {
			return NullValue, InvalidValue
		}
		switch typ.Oid {
		case types.T_char, types.T_varchar:
			if typ.Width > 0 && utf8.RuneCountInString(text) > int(typ.Width) {
				return NullValue, OutOfRange
			}
		case types.T_binary, types.T_varbinary:
			if typ.Width > 0 && len(text) > int(typ.Width) {
				return NullValue, OutOfRange
			}
			// A typed BINARY result can be stored without another cast.
			if typ.Oid == types.T_binary && len(text) < int(typ.Width) {
				padded := make([]byte, typ.Width)
				copy(padded, text)
				return Value{V: padded}, NoFailure
			}
		}
		return Value{V: []byte(text)}, NoFailure
	case types.T_date, types.T_time, types.T_datetime, types.T_timestamp:
		return convertTemporal(value, typ, loc)
	case types.T_year:
		return convertYear(value)
	}
	return NullValue, InvalidValue
}

func isStringLike(value bytejson.ByteJson) bool {
	switch value.Type {
	case bytejson.TpCodeString, bytejson.TpCodeDate, bytejson.TpCodeTime, bytejson.TpCodeDatetime,
		bytejson.TpCodeBlob, bytejson.TpCodeOpaque, bytejson.TpCodeBit:
		return true
	}
	return false
}

func isLiteral(value bytejson.ByteJson, literal byte) bool {
	return value.Type == bytejson.TpCodeLiteral && len(value.Data) > 0 && value.Data[0] == literal
}

// scalarText is the text MySQL stores for a JSON scalar in a string column:
// a string without quotes, otherwise the JSON text.
func scalarText(value bytejson.ByteJson) (string, bool) {
	// A decoded JSON string already holds its value. Unquote would also strip
	// quotes that belong to the data, such as the string "\"ABC\"".
	if value.Type == bytejson.TpCodeString {
		return string(value.GetString()), true
	}
	if isStringLike(value) {
		text, err := value.Unquote()
		return text, err == nil
	}
	return value.String(), true
}

// numberText returns the text of a string value with leading blanks removed,
// as MySQL parses numbers in strings.
func numberText(value bytejson.ByteJson) (string, bool) {
	text, ok := scalarText(value)
	if !ok {
		return "", false
	}
	return strings.TrimLeft(text, " \t\n\r"), true
}

type signed interface{ int8 | int16 | int32 | int64 }

type unsigned interface {
	uint8 | uint16 | uint32 | uint64
}

func convertSigned[T signed](value bytejson.ByteJson, lo, hi int64) (Value, Failure) {
	var v int64
	switch {
	case value.Type == bytejson.TpCodeInt64:
		v = value.GetInt64()
	case value.Type == bytejson.TpCodeUint64:
		u := value.GetUint64()
		if u > math.MaxInt64 {
			return NullValue, OutOfRange
		}
		v = int64(u)
	case value.Type == bytejson.TpCodeFloat64:
		f := math.RoundToEven(value.GetFloat64())
		if math.IsNaN(f) || f < math.MinInt64 || f >= math.MaxInt64 {
			return NullValue, CastOutOfRange
		}
		v = int64(f)
	case isLiteral(value, bytejson.LiteralTrue):
		v = 1
	case isLiteral(value, bytejson.LiteralFalse):
		v = 0
	case value.Type == bytejson.TpCodeString:
		text, ok := numberText(value)
		if !ok {
			return NullValue, InvalidValue
		}
		var err error
		v, err = strconv.ParseInt(text, 10, 64)
		if err != nil {
			if isRangeError(err) {
				return NullValue, OutOfRange
			}
			return NullValue, InvalidValue
		}
	default:
		return NullValue, InvalidValue
	}
	if v < lo || v > hi {
		return NullValue, OutOfRange
	}
	return Value{V: T(v)}, NoFailure
}

func convertUnsigned[T unsigned](value bytejson.ByteJson, hi uint64) (Value, Failure) {
	var v uint64
	switch {
	case value.Type == bytejson.TpCodeInt64:
		i := value.GetInt64()
		if i < 0 {
			return NullValue, OutOfRange
		}
		v = uint64(i)
	case value.Type == bytejson.TpCodeUint64:
		v = value.GetUint64()
	case value.Type == bytejson.TpCodeFloat64:
		f := math.RoundToEven(value.GetFloat64())
		if math.IsNaN(f) || f < math.MinInt64 || f >= math.MaxUint64 {
			return NullValue, CastOutOfRange
		}
		if f < 0 {
			return NullValue, OutOfRange
		}
		v = uint64(f)
	case isLiteral(value, bytejson.LiteralTrue):
		v = 1
	case isLiteral(value, bytejson.LiteralFalse):
		v = 0
	case value.Type == bytejson.TpCodeString:
		text, ok := numberText(value)
		if !ok {
			return NullValue, InvalidValue
		}
		if strings.HasPrefix(text, "-") {
			if _, err := strconv.ParseInt(text, 10, 64); err == nil || isRangeError(err) {
				return NullValue, OutOfRange
			}
			return NullValue, InvalidValue
		}
		var err error
		v, err = strconv.ParseUint(strings.TrimPrefix(text, "+"), 10, 64)
		if err != nil {
			if isRangeError(err) {
				return NullValue, OutOfRange
			}
			return NullValue, InvalidValue
		}
	default:
		return NullValue, InvalidValue
	}
	if v > hi {
		return NullValue, OutOfRange
	}
	return Value{V: T(v)}, NoFailure
}

func isRangeError(err error) bool {
	numErr, ok := err.(*strconv.NumError)
	return ok && numErr.Err == strconv.ErrRange
}

func convertFloat(value bytejson.ByteJson, oid types.T) (Value, Failure) {
	var f float64
	switch {
	case value.Type == bytejson.TpCodeInt64 || value.Type == bytejson.TpCodeUint64 || value.Type == bytejson.TpCodeFloat64:
		f = value.GetFloat64()
	case isLiteral(value, bytejson.LiteralTrue):
		f = 1
	case isLiteral(value, bytejson.LiteralFalse):
		f = 0
	case value.Type == bytejson.TpCodeString:
		text, ok := numberText(value)
		if !ok {
			return NullValue, InvalidValue
		}
		var err error
		f, err = strconv.ParseFloat(text, 64)
		if err != nil {
			if isRangeError(err) {
				return NullValue, OutOfRange
			}
			return NullValue, InvalidValue
		}
	default:
		return NullValue, InvalidValue
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return NullValue, OutOfRange
	}
	if oid == types.T_float32 {
		if math.Abs(f) > math.MaxFloat32 {
			return NullValue, OutOfRange
		}
		return Value{V: float32(f)}, NoFailure
	}
	return Value{V: f}, NoFailure
}

func convertDecimal(value bytejson.ByteJson, typ types.Type) (Value, Failure) {
	var text string
	switch {
	case value.Type == bytejson.TpCodeInt64:
		text = strconv.FormatInt(value.GetInt64(), 10)
	case value.Type == bytejson.TpCodeUint64:
		text = strconv.FormatUint(value.GetUint64(), 10)
	case value.Type == bytejson.TpCodeFloat64:
		f := value.GetFloat64()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return NullValue, OutOfRange
		}
		text = strconv.FormatFloat(f, 'f', -1, 64)
	case isLiteral(value, bytejson.LiteralTrue):
		text = "1"
	case isLiteral(value, bytejson.LiteralFalse):
		text = "0"
	case value.Type == bytejson.TpCodeString:
		var ok bool
		text, ok = numberText(value)
		if !ok {
			return NullValue, InvalidValue
		}
		text = strings.TrimPrefix(strings.TrimRight(text, " \t\n\r"), "+")
		if _, err := strconv.ParseFloat(text, 64); err != nil && !isRangeError(err) {
			return NullValue, InvalidValue
		}
	default:
		return NullValue, InvalidValue
	}
	if typ.Oid == types.T_decimal64 {
		d, err := types.ParseDecimal64(text, typ.Width, typ.Scale)
		if err != nil {
			return NullValue, OutOfRange
		}
		return Value{V: d}, NoFailure
	}
	d, err := types.ParseDecimal128(text, typ.Width, typ.Scale)
	if err != nil {
		return NullValue, OutOfRange
	}
	return Value{V: d}, NoFailure
}

func convertTemporal(value bytejson.ByteJson, typ types.Type, loc *time.Location) (Value, Failure) {
	if !isStringLike(value) {
		return NullValue, OutOfRange
	}
	text, ok := scalarText(value)
	if !ok {
		return NullValue, OutOfRange
	}
	text = strings.TrimSpace(text)
	var (
		v   any
		err error
	)
	switch typ.Oid {
	case types.T_date:
		v, err = types.ParseDateCast(text)
	case types.T_time:
		v, err = types.ParseTime(text, typ.Scale)
	case types.T_datetime:
		v, err = types.ParseDatetime(text, typ.Scale)
	case types.T_timestamp:
		if loc == nil {
			loc = time.Local
		}
		v, err = types.ParseTimestamp(loc, text, typ.Scale)
	}
	if err != nil {
		return NullValue, OutOfRange
	}
	return Value{V: v}, NoFailure
}

var existsTrue, existsFalse = mustParseJSON("1"), mustParseJSON("0")

func mustParseJSON(text string) bytejson.ByteJson {
	value, err := types.ParseStringToByteJson(text)
	if err != nil {
		panic(err)
	}
	return value
}

func convertYear(value bytejson.ByteJson) (Value, Failure) {
	var (
		year types.MoYear
		err  error
	)
	if value.Type == bytejson.TpCodeString {
		text, ok := numberText(value)
		if !ok {
			return NullValue, OutOfRange
		}
		year, err = types.ParseMoYear(strings.TrimRight(text, " \t\n\r"))
	} else {
		v, failure := convertSigned[int64](value, math.MinInt64, math.MaxInt64)
		if failure != NoFailure {
			return NullValue, OutOfRange
		}
		year, err = types.ParseMoYearFromInt(v.V.(int64))
	}
	if err != nil {
		return NullValue, OutOfRange
	}
	return Value{V: year}, NoFailure
}

// ExistsValue converts the EXISTS PATH result to the column type.
func ExistsValue(exists bool, typ types.Type, loc *time.Location) (Value, Failure) {
	flag := existsFalse
	if exists {
		flag = existsTrue
	}
	if typ.Oid == types.T_json {
		return Convert([]bytejson.ByteJson{flag}, typ, loc)
	}
	return ConvertScalar(flag, typ, loc)
}

// castTypeName is the type name MySQL reports in error 3156.
func castTypeName(oid types.T) string {
	switch {
	case oid.IsInteger() || oid == types.T_bool || oid == types.T_bit:
		return "INTEGER"
	case oid == types.T_float32 || oid == types.T_float64:
		return "DOUBLE"
	case oid.IsDecimal():
		return "DECIMAL"
	case oid == types.T_date:
		return "DATE"
	case oid == types.T_time:
		return "TIME"
	case oid == types.T_datetime || oid == types.T_timestamp:
		return "DATETIME"
	}
	return strings.ToUpper(oid.String())
}

// FailureError is the error MySQL returns for failure under ERROR ON ERROR.
func FailureError(ctx context.Context, failure Failure, column string, typ types.Type) error {
	switch failure {
	case InvalidValue:
		return moerr.NewJSONTableError(ctx, moerr.ER_INVALID_JSON_VALUE_FOR_CAST,
			fmt.Sprintf("Invalid JSON value for CAST to %s from column %s at row 1", castTypeName(typ.Oid), column))
	case CastOutOfRange:
		return moerr.NewJSONTableError(ctx, moerr.ER_NUMERIC_JSON_VALUE_OUT_OF_RANGE,
			fmt.Sprintf("Out of range JSON value for CAST to %s from column %s at row 1", castTypeName(typ.Oid), column))
	case Composite:
		return moerr.NewJSONTableError(ctx, moerr.ER_WRONG_JSON_TABLE_VALUE,
			fmt.Sprintf("Can't store an array or an object in the scalar JSON_TABLE column '%s'", column))
	default:
		return moerr.NewJSONTableError(ctx, moerr.ER_JT_VALUE_OUT_OF_RANGE,
			fmt.Sprintf("Value is out of range for JSON_TABLE's column '%s'", column))
	}
}

// MissingError is the error MySQL returns under ERROR ON EMPTY.
func MissingError(ctx context.Context, column string) error {
	return moerr.NewJSONTableError(ctx, moerr.ER_MISSING_JSON_TABLE_VALUE,
		fmt.Sprintf("Missing value for JSON_TABLE column '%s'", column))
}

// ConvertDefault parses and converts a DEFAULT value. MySQL checks DEFAULT
// values before reading any row, so the planner calls this to reject bad
// ones and the executor calls it again to build the value.
func ConvertDefault(ctx context.Context, text string, column string, typ types.Type, loc *time.Location) (Value, error) {
	value, err := types.ParseStringToByteJson(text)
	if err != nil {
		return NullValue, moerr.NewInvalidJSONTextInParam(ctx, 1, "JSON_TABLE")
	}
	if typ.Oid != types.T_json && (value.Type == bytejson.TpCodeObject || value.Type == bytejson.TpCodeArray) {
		return NullValue, moerr.NewErrInvalidDefault(ctx, column)
	}
	converted, failure := Convert([]bytejson.ByteJson{value}, typ, loc)
	if failure != NoFailure {
		return NullValue, FailureError(ctx, failure, column, typ)
	}
	return converted, nil
}
