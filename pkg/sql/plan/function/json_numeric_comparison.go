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
	"bytes"
	"encoding/binary"
	"math"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	JSONNumericCompareName = "__mo_json_numeric_compare"
	JSONNumericKeyName     = "__mo_json_numeric_key"
)

const (
	JSONCompareEquality int64 = iota
	JSONCompareOrdering
	JSONCompareNullSafe
)

// IsJSONNumericPeer excludes BIT, YEAR and ENUM, which have their own coercion rules.
func IsJSONNumericPeer(t types.T) bool {
	return t.IsInteger() || t.IsFloat() || t.IsDecimal()
}

func jsonNumericCompareCheck(_ []overload, in []types.Type) checkResult {
	if len(in) != 3 || in[0].Oid != types.T_json || (!IsJSONNumericPeer(in[1].Oid) && in[1].Oid != types.T_text) || in[2].Oid != types.T_int64 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	return newCheckResultWithSuccess(0)
}

// Direct parameters travel as TEXT even when a client sends a number.
// Preserve the existing text equality and JSON ordering contracts for nonnumbers.
func compareJSONTextParam(doc bytejson.ByteJson, param []byte) (int, error) {
	if doc.Type == bytejson.TpCodeString {
		s, err := doc.Unquote()
		return bytes.Compare([]byte(s), param), err
	}
	data, err := doc.MarshalJSON()
	return bytes.Compare(data, param), err
}

// For exact SQL peers, keep the integer represented by a large JSON DOUBLE.
// At and above 2^53 every finite binary64 is integral, but its shortest
// round-trip decimal can denote another integer (e.g. 2^60 + 24 for 2^60).
// Keep fractional values and comparisons against FLOAT/DOUBLE unchanged.
func exactJSONOperand(v bytejson.ByteJson) bytejson.ByteJson {
	if v.Type != bytejson.TpCodeFloat64 {
		return v
	}
	f := v.GetFloat64()
	if math.Abs(f) < 1<<53 || math.IsInf(f, 0) || math.IsNaN(f) {
		return v
	}
	switch {
	case f >= 0 && f < 1<<64:
		return bytejson.ByteJson{Type: bytejson.TpCodeUint64, Data: binary.LittleEndian.AppendUint64(nil, uint64(f))}
	case f < 0 && f >= math.MinInt64:
		return bytejson.ByteJson{Type: bytejson.TpCodeInt64, Data: binary.LittleEndian.AppendUint64(nil, uint64(int64(f)))}
	default:
		// DECIMAL can still represent integers beyond the 64-bit range.
		return newTypedByteJson(bytejson.TpCodeDecimal, strconv.FormatFloat(f, 'f', 0, 64))
	}
}

func compareJSONNumber(doc, number bytejson.ByteJson, single bool) (int, error) {
	// NULL has already been handled. Every nonnumeric JSON category,
	// including booleans, sorts after a SQL number.
	if !jsonOverlapNumericType(doc.Type) {
		return 1, nil
	}
	if number.Type != bytejson.TpCodeFloat64 {
		return compareJSONOverlapNumeric(exactJSONOperand(doc), number), nil
	}
	f, err := jsonComparisonFloat(doc, single)
	if err != nil {
		return 0, err
	}
	return compareFloat64Total(f, number.GetFloat64()), nil
}

// Only an approximate SQL peer selects floating-point comparison.
func jsonComparisonFloat(doc bytejson.ByteJson, single bool) (float64, error) {
	f, _, _ := jsonToScalar(doc)
	if doc.Type == bytejson.TpCodeDecimal {
		var err error
		f, err = strconv.ParseFloat(string(doc.GetString()), 64)
		if err != nil {
			return 0, err
		}
	}
	if single && math.Abs(f) <= math.MaxFloat32 {
		f = float64(float32(f))
	}
	return f, nil
}

func jsonNumericCompare(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[int64](result)
	docs, peer, modes := parameters[0], parameters[1], parameters[2]
	kind := peer.GetPrepareParamKind()
	text := peer.GetType().Oid == types.T_text && (kind.IsString() || kind == vector.PrepareParamBoolean)
	single := peer.GetType().Oid == types.T_float32 || kind == vector.PrepareParamFloat32
	var number, orderedText bytejson.ByteJson
	var ready bool
	for i := 0; i < length; i++ {
		row := uint64(i)
		if modes.IsNull(row) || functionRowSkipped(selectList, row) {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		mode := vector.GetFixedAtNoTypeCheck[int64](modes, i)
		leftNull, rightNull := docs.IsNull(row), peer.IsNull(row)
		var doc bytejson.ByteJson
		if !leftNull {
			doc = types.DecodeJson(docs.GetBytesAt(i))
			leftNull = !text && doc.IsNull()
		}
		var cmp int
		var err error
		switch {
		case leftNull || rightNull:
			if leftNull != rightNull {
				cmp = 1
			}
		case text && mode == JSONCompareOrdering:
			if !peer.IsConst() || orderedText.Data == nil {
				encoded, err := encodeJsonOrderingParam(peer.GetBytesAt(i))
				if err != nil {
					return err
				}
				orderedText = types.DecodeJson(encoded)
			}
			cmp = bytejson.CompareByteJson(doc, orderedText)
		case text:
			cmp, err = compareJSONTextParam(doc, peer.GetBytesAt(i))
		default:
			if !ready {
				if peer.GetType().Oid == types.T_text {
					number, _, err = jsonPreparedScalar(proc, peer, i, "JSON comparison")
				} else {
					number, err = jsonMemberValue(proc, peer, i)
				}
				if err != nil {
					return err
				}
				ready = peer.IsConst()
			}
			cmp, err = compareJSONNumber(doc, number, single)
		}
		if err != nil {
			return err
		}
		if err := rs.Append(int64(cmp), (leftNull || rightNull) && mode != JSONCompareNullSafe); err != nil {
			return err
		}
	}
	return nil
}

func jsonNumericKeyCheck(_ []overload, in []types.Type) checkResult {
	if len(in) == 1 && in[0].Oid == types.T_json {
		return newCheckResultWithSuccess(1)
	}
	if len(in) != 2 || (in[0].Oid != types.T_json && !in[0].Oid.IsDecimal() && !in[0].Oid.IsFloat()) || in[1].Oid != types.T_int64 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	return newCheckResultWithSuccess(0)
}

// Compare signed zeros and NaNs the same way as compareFloat64Total.
func appendJSONFloatKey(buf []byte, f float64) []byte {
	if f == 0 {
		return append(buf, '0')
	}
	if math.IsNaN(f) {
		f = math.NaN()
	}
	return binary.LittleEndian.AppendUint64(buf, math.Float64bits(f))
}

// An unscaled SQL decimal and a JSON integer can use the same canonical
// significand/exponent as jsonOverlapNumericKey without parsing big.Ints.
func scaledJSONKey(digits []byte, scale int32) []byte {
	n := len(digits)
	digits = bytes.TrimRight(digits, "0")
	if len(digits) == 0 {
		return append(digits, '0')
	}
	exponent := int64(n-len(digits)) - int64(scale)
	if exponent != 0 {
		digits = strconv.AppendInt(append(digits, 'e'), exponent, 10)
	}
	return digits
}

// Keys are for equality only. Keep nonnumbers distinct from both numbers
// and NULL. In particular, SQL NOT and null-safe equality can observe this.
func appendJSONNumericKey(buf []byte, value bytejson.ByteJson, domain types.T) ([]byte, error) {
	if !jsonOverlapNumericType(value.Type) {
		return append(buf, 'x'), nil
	}
	if domain.IsFloat() {
		f, err := jsonComparisonFloat(value, domain == types.T_float32)
		if err != nil {
			return nil, err
		}
		return appendJSONFloatKey(buf, f), nil
	}
	value = exactJSONOperand(value)
	switch value.Type {
	case bytejson.TpCodeInt64:
		return scaledJSONKey(strconv.AppendInt(buf, value.GetInt64(), 10), 0), nil
	case bytejson.TpCodeUint64:
		return scaledJSONKey(strconv.AppendUint(buf, value.GetUint64(), 10), 0), nil
	}
	// Encode the normalized significand and exponent used for exact
	// comparisons, without converting a large integer through float64.
	key, ok := jsonOverlapNumericKeyFromByteJSON(value)
	if !ok {
		return nil, moerr.NewInvalidInputNoCtx("invalid JSON numeric key")
	}
	if key.sign < 0 {
		buf = append(buf, '-')
	}
	buf = append(buf, key.digits...)
	if key.sign != 0 && key.exponent.Sign() != 0 {
		buf = key.exponent.Append(append(buf, 'e'), 10)
	}
	return buf, nil
}

func jsonNumericKey(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	input, domains := parameters[0], parameters[1]
	typ := input.GetType()
	var scratch [32]byte
	for i := 0; i < length; i++ {
		row := uint64(i)
		if functionRowSkipped(selectList, row) || input.IsNull(row) || domains.IsNull(row) {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		buf := scratch[:0]
		switch typ.Oid {
		case types.T_json:
			value := types.DecodeJson(input.GetBytesAt(i))
			if value.IsNull() {
				if err := rs.AppendBytes(nil, true); err != nil {
					return err
				}
				continue
			}
			domain := types.T(vector.GetFixedAtNoTypeCheck[int64](domains, i))
			key, err := appendJSONNumericKey(buf, value, domain)
			if err != nil {
				return err
			}
			buf = key
		case types.T_float32:
			buf = appendJSONFloatKey(buf, float64(vector.GetFixedAtNoTypeCheck[float32](input, i)))
		case types.T_float64:
			buf = appendJSONFloatKey(buf, vector.GetFixedAtNoTypeCheck[float64](input, i))
		case types.T_decimal64:
			v := vector.GetFixedAtNoTypeCheck[types.Decimal64](input, i)
			buf = scaledJSONKey(strconv.AppendInt(buf, int64(v), 10), typ.Scale)
		case types.T_decimal128:
			v := vector.GetFixedAtNoTypeCheck[types.Decimal128](input, i)
			buf = scaledJSONKey(append(buf, types.Decimal256FromDecimal128(v).Format(0)...), typ.Scale)
		case types.T_decimal256:
			v := vector.GetFixedAtNoTypeCheck[types.Decimal256](input, i)
			buf = scaledJSONKey(append(buf, v.Format(0)...), typ.Scale)
		}
		if err := rs.AppendBytes(buf, false); err != nil {
			return err
		}
	}
	return nil
}

// DECIMAL(20,0) represents every signed and unsigned integer plus an
// unmatched value (2^64). Never turn a non-integral number into a match by
// rounding it, or a nonnumber into an unknown predicate by returning NULL.
func jsonIntegerValue(doc bytejson.ByteJson) types.Decimal128 {
	unmatched := types.Decimal128{B64_127: 1}
	doc = exactJSONOperand(doc)
	switch doc.Type {
	case bytejson.TpCodeInt64:
		return types.Decimal128FromInt64(doc.GetInt64())
	case bytejson.TpCodeUint64:
		return types.Decimal128{B0_63: doc.GetUint64()}
	case bytejson.TpCodeFloat64, bytejson.TpCodeDecimal:
		key, ok := jsonOverlapNumericKeyFromByteJSON(doc)
		if !ok {
			return unmatched
		}
		if key.sign == 0 {
			return types.Decimal128{}
		}
		// An exact integer has no fractional digits after normalization.
		// At most 20 digits can participate, even for an exponent literal.
		if key.exponent.Sign() < 0 || !key.adjusted.IsInt64() || key.adjusted.Int64() >= 20 {
			return unmatched
		}
		digits := key.digits + strings.Repeat("0", int(key.exponent.Int64()))
		n, err := strconv.ParseUint(digits, 10, 64)
		if err != nil {
			return unmatched
		}
		v := types.Decimal128{B0_63: n}
		if key.sign < 0 {
			return v.Minus()
		}
		return v
	default:
		return unmatched
	}
}

func jsonIntegerKey(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	in := vector.GenerateFunctionStrParameter(parameters[0])
	rs := vector.MustFunctionResult[types.Decimal128](result)
	for row := uint64(0); row < uint64(length); row++ {
		data, null := in.GetStrValue(row)
		var key types.Decimal128
		null = null || functionRowSkipped(selectList, row)
		if !null {
			doc := types.DecodeJson(data)
			null = doc.IsNull()
			key = jsonIntegerValue(doc)
		}
		if err := rs.Append(key, null); err != nil {
			return err
		}
	}
	return nil
}
