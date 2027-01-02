// Copyright 2021 - 2022 Matrix Origin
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
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/itchyny/gojq"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/exp/constraints"
)

// jq: see https://github.com/itchyny/gojq
//
// jq(json, query): jq is a function that takes a json string and a jq query.
// It returns the result of the jq query on the json string. If either json
// or query is NULL, the result is NULL.
//
// try_jq: try_jq is the same as jq, but it will not return an error
// if either the json data or jq query has errors.  Instead, it will
// return a NULL value.

const (
	jqMapSizeLimit = 10
)

type opBuiltInJq struct {
	jqCache map[string]*gojq.Code
	enc     JqEncoder
}

func newOpBuiltInJq() *opBuiltInJq {
	return &opBuiltInJq{jqCache: make(map[string]*gojq.Code), enc: JqEncoder{w: new(bytes.Buffer)}}
}

func (op *opBuiltInJq) jq(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, selectList *FunctionSelectList) error {
	return op.tryJqImpl(params, result, proc, length, selectList, false)
}

func (op *opBuiltInJq) tryJq(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, selectList *FunctionSelectList) error {
	return op.tryJqImpl(params, result, proc, length, selectList, true)
}

func (op *opBuiltInJq) tryJqImpl(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, selectList *FunctionSelectList,
	isTry bool) error {
	ctx := proc.Ctx
	if err := ctx.Err(); err != nil {
		return err
	}
	rs := vector.MustFunctionResult[types.Varlena](result)
	if selectList.IgnoreAllRow() || params[0].IsConstNull() || params[1].IsConstNull() {
		rs.SetNullResult(uint64(length))
		return nil
	}

	docs := vector.GenerateFunctionStrParameter(params[0])
	queries := vector.GenerateFunctionStrParameter(params[1])
	var constCode *gojq.Code
	if params[1].IsConst() {
		query, _ := queries.GetStrValue(0)
		var err error
		constCode, err = op.getJqCode(string(query))
		if err == nil && params[0].IsConst() {
			doc, _ := docs.GetStrValue(0)
			err = op.jqImpl(ctx, doc, constCode)
		}
		if err != nil {
			if !isTry || ctx.Err() != nil {
				return err
			}
			rs.SetNullResult(uint64(length))
			return nil
		}
		if params[0].IsConst() {
			for i := uint64(0); i < uint64(length); i++ {
				if err := rs.AppendBytes(op.enc.w.Bytes(), selectList.Contains(i)); err != nil {
					return err
				}
			}
			return nil
		}
	}

	for i := uint64(0); i < uint64(length); i++ {
		doc, isNull := docs.GetStrValue(i)
		isNull = isNull || selectList.Contains(i)
		code := constCode
		var err error
		if !isNull && code == nil {
			var query []byte
			query, isNull = queries.GetStrValue(i)
			if !isNull {
				code, err = op.getJqCode(string(query))
			}
		}
		if !isNull && err == nil {
			err = op.jqImpl(ctx, doc, code)
		}
		if err != nil {
			if !isTry || ctx.Err() != nil {
				return err
			}
			isNull = true
		}
		// TRY_JQ only suppresses evaluation errors. A failed write loses a row.
		if err := rs.AppendBytes(op.enc.w.Bytes(), isNull); err != nil {
			return err
		}
	}
	return nil
}

func (op *opBuiltInJq) jqImpl(ctx context.Context, jsonStr []byte, code *gojq.Code) error {
	op.enc.w.Reset()
	var jv any
	err := json.Unmarshal(jsonStr, &jv)
	if err != nil {
		return err
	}

	iter := code.RunWithContext(ctx, jv)
	for {
		v, ok := iter.Next()
		if !ok {
			break
		}
		if verr, ok := v.(error); ok {
			return verr
		}

		if err := op.enc.encode(v); err != nil {
			return err
		}
	}
	return nil
}

func (op *opBuiltInJq) getJqCode(jq string) (*gojq.Code, error) {
	code, ok := op.jqCache[jq]
	if ok {
		return code, nil
	}

	pq, err := gojq.Parse(jq)
	if err != nil {
		return nil, err
	}

	code, err = gojq.Compile(pq)
	if err != nil {
		return nil, err
	}

	// if we have cached too many, we need to remove some
	if len(op.jqCache) == jqMapSizeLimit {
		clear(op.jqCache)
	}
	op.jqCache[jq] = code
	return code, nil
}

// JqEncoder writes compact JSON using the escaping and number formatting
// rules of gojq/cli/encode.go.
type JqEncoder struct {
	w   *bytes.Buffer
	buf [64]byte
}

func (e *JqEncoder) encode(v any) error {
	switch v := v.(type) {
	case nil:
		e.w.Write([]byte("null"))
	case bool:
		if v {
			e.w.Write([]byte("true"))
		} else {
			e.w.Write([]byte("false"))
		}
	case int:
		e.w.Write(strconv.AppendInt(e.buf[:0], int64(v), 10))
	case float64:
		e.encodeFloat64(v)
	case *big.Int:
		e.w.Write(v.Append(e.buf[:0], 10))
	case string:
		e.encodeString(v)
	case []any:
		if err := e.encodeArray(v); err != nil {
			return err
		}
	case map[string]any:
		if err := e.encodeObject(v); err != nil {
			return err
		}
	default:
		panic(fmt.Sprintf("invalid type: %[1]T (%[1]v)", v))
	}
	return nil
}

// ref: floatEncoder in encoding/json
func (e *JqEncoder) encodeFloat64(f float64) {
	if math.IsNaN(f) {
		e.w.Write([]byte("null"))
		return
	}
	if f >= math.MaxFloat64 {
		f = math.MaxFloat64
	} else if f <= -math.MaxFloat64 {
		f = -math.MaxFloat64
	}
	format := byte('f')
	if x := math.Abs(f); x != 0 && x < 1e-6 || x >= 1e21 {
		format = 'e'
	}
	buf := strconv.AppendFloat(e.buf[:0], f, format, -1, 64)
	if format == 'e' {
		// clean up e-09 to e-9
		if n := len(buf); n >= 4 && buf[n-4] == 'e' && buf[n-3] == '-' && buf[n-2] == '0' {
			buf[n-2] = buf[n-1]
			buf = buf[:n-1]
		}
	}
	e.w.Write(buf)
}

// ref: encodeState#string in encoding/json
func (e *JqEncoder) encodeString(s string) {
	e.w.WriteByte('"')
	start := 0
	for i := 0; i < len(s); {
		if b := s[i]; b < utf8.RuneSelf {
			if ' ' <= b && b <= '~' && b != '"' && b != '\\' {
				i++
				continue
			}
			if start < i {
				e.w.WriteString(s[start:i])
			}
			switch b {
			case '"':
				e.w.WriteString(`\"`)
			case '\\':
				e.w.WriteString(`\\`)
			case '\b':
				e.w.WriteString(`\b`)
			case '\f':
				e.w.WriteString(`\f`)
			case '\n':
				e.w.WriteString(`\n`)
			case '\r':
				e.w.WriteString(`\r`)
			case '\t':
				e.w.WriteString(`\t`)
			default:
				const hex = "0123456789abcdef"
				e.w.WriteString(`\u00`)
				e.w.WriteByte(hex[b>>4])
				e.w.WriteByte(hex[b&0xF])
			}
			i++
			start = i
			continue
		}
		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			if start < i {
				e.w.WriteString(s[start:i])
			}
			e.w.WriteString(`\ufffd`)
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		e.w.WriteString(s[start:])
	}
	e.w.WriteByte('"')
}

func (e *JqEncoder) encodeArray(vs []any) error {
	e.w.WriteByte('[')
	for i, v := range vs {
		if i > 0 {
			e.w.WriteByte(',')
		}
		if err := e.encode(v); err != nil {
			return err
		}
	}
	e.w.WriteByte(']')
	return nil
}

func (e *JqEncoder) encodeObject(vs map[string]any) error {
	e.w.WriteByte('{')
	type keyVal struct {
		key string
		val any
	}
	kvs := make([]keyVal, len(vs))
	var i int
	for k, v := range vs {
		kvs[i] = keyVal{k, v}
		i++
	}
	slices.SortFunc(kvs, func(a, b keyVal) int {
		return cmp.Compare(a.key, b.key)
	})
	for i, kv := range kvs {
		if i > 0 {
			e.w.WriteByte(',')
		}
		e.encodeString(kv.key)
		e.w.WriteByte(':')
		if err := e.encode(kv.val); err != nil {
			return err
		}
	}
	e.w.WriteByte('}')
	return nil
}

type opBuiltInJsonRow struct {
	enc []JqEncoder
}

func newOpBuiltInJsonRow() *opBuiltInJsonRow {
	return &opBuiltInJsonRow{}
}

func (op *opBuiltInJsonRow) jsonRow(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	ulen := uint64(length)
	if selectList.IgnoreAllRow() {
		rs.SetNullResult(ulen)
		return nil
	}
	if length > len(op.enc) {
		op.enc = slices.Grow(op.enc, length-len(op.enc))
		for len(op.enc) < length {
			op.enc = append(op.enc, JqEncoder{w: new(bytes.Buffer)})
		}
	}

	for j := 0; j < length; j++ {
		op.enc[j].w.Reset()
		op.enc[j].w.WriteByte('[')
	}

	for i := 0; i < len(params); i++ {
		// write separator first
		if i > 0 {
			for j := 0; j < length; j++ {
				op.enc[j].w.WriteByte(',')
			}
		}

		fromType := params[i].GetType()
		switch fromType.Oid {
		case types.T_any: // scalar null
			op.encodeScalarNull(ulen)
		case types.T_bool:
			op.encodeBool(params[i], ulen)
		case types.T_int8:
			encodeInt[int8](op, params[i], ulen)
		case types.T_int16:
			encodeInt[int16](op, params[i], ulen)
		case types.T_int32:
			encodeInt[int32](op, params[i], ulen)
		case types.T_int64:
			encodeInt[int64](op, params[i], ulen)
		case types.T_uint8:
			encodeInt[uint8](op, params[i], ulen)
		case types.T_uint16:
			encodeInt[uint16](op, params[i], ulen)
		case types.T_uint32:
			encodeInt[uint32](op, params[i], ulen)
		case types.T_uint64:
			encodeInt[uint64](op, params[i], ulen)
		case types.T_float32:
			encodeFloat[float32](op, params[i], ulen)
		case types.T_float64:
			encodeFloat[float64](op, params[i], ulen)
		case types.T_decimal64:
			encodeDecimal[types.Decimal64](op, params[i], ulen)
		case types.T_decimal128:
			encodeDecimal[types.Decimal128](op, params[i], ulen)
		case types.T_date:
			encodeFixedStringer[types.Date](op, params[i], ulen)
		case types.T_time:
			encodeFixedStringer[types.Time](op, params[i], ulen)
		case types.T_datetime:
			encodeFixedStringer[types.Datetime](op, params[i], ulen)
		case types.T_timestamp:
			encodeFixedStringer[types.Timestamp](op, params[i], ulen)
		case types.T_char, types.T_varchar, types.T_text:
			encodeString(op, params[i], ulen)
		case types.T_binary, types.T_varbinary, types.T_blob:
			// well, in cast, we handle binary as if they are string.
			// However it id deemed too dangerous to do so in json_row.
			return moerr.NewInvalidInputf(proc.Ctx, "binary data not supported json_row: %v", fromType.String())
		case types.T_array_float32:
			// vector of float, we will encode them as json array
			encodeFloatArray[float32](op, params[i], ulen)
		case types.T_array_float64:
			// vector of float, we will encode them as json array
			encodeFloatArray[float64](op, params[i], ulen)
		case types.T_array_bf16:
			encodeNarrowArray[types.BF16](op, params[i], ulen,
				func(x types.BF16) float64 { return float64(x.ToFloat32()) })
		case types.T_array_float16:
			encodeNarrowArray[types.Float16](op, params[i], ulen,
				func(x types.Float16) float64 { return float64(x.ToFloat32()) })
		case types.T_array_int8:
			encodeNarrowArray[int8](op, params[i], ulen,
				func(x int8) float64 { return float64(x) })
		case types.T_array_uint8:
			encodeNarrowArray[uint8](op, params[i], ulen,
				func(x uint8) float64 { return float64(x) })
		case types.T_uuid:
			encodeFixedStringer[types.Uuid](op, params[i], ulen)
		case types.T_json:
			if err := encodeJson(op, params[i], ulen); err != nil {
				return err
			}
		default:
			return moerr.NewInvalidInputf(proc.Ctx, "unsupported type for json_row: %v", fromType.String())
		}
	}

	for j := 0; j < length; j++ {
		op.enc[j].w.WriteByte(']')
		if err := rs.AppendBytes(op.enc[j].w.Bytes(), selectList.Contains(uint64(j))); err != nil {
			return err
		}
	}
	return nil
}

func (op *opBuiltInJsonRow) encodeScalarNull(length uint64) {
	for i := uint64(0); i < length; i++ {
		op.enc[i].w.WriteString("null")
	}
}

func (op *opBuiltInJsonRow) encodeBool(v *vector.Vector, length uint64) {
	p := vector.GenerateFunctionFixedTypeParameter[bool](v)
	for i := uint64(0); i < length; i++ {
		v, null := p.GetValue(i)
		if null {
			op.enc[i].w.WriteString("null")
		} else {
			if v {
				op.enc[i].w.WriteString("true")
			} else {
				op.enc[i].w.WriteString("false")
			}
		}
	}
}

func encodeInt[T constraints.Integer](op *opBuiltInJsonRow, v *vector.Vector, length uint64) {
	p := vector.GenerateFunctionFixedTypeParameter[T](v)
	for i := uint64(0); i < length; i++ {
		v, null := p.GetValue(i)
		if null {
			op.enc[i].w.WriteString("null")
		} else {
			op.enc[i].w.Write(strconv.AppendInt(op.enc[i].buf[:0], int64(v), 10))
		}
	}
}

func encodeFloat[T constraints.Float](op *opBuiltInJsonRow, v *vector.Vector, length uint64) {
	p := vector.GenerateFunctionFixedTypeParameter[T](v)
	for i := uint64(0); i < length; i++ {
		v, null := p.GetValue(i)
		if null {
			op.enc[i].w.WriteString("null")
		} else {
			op.enc[i].encodeFloat64(float64(v))
		}
	}
}

func encodeDecimal[T types.DecimalWithFormat](op *opBuiltInJsonRow, v *vector.Vector, length uint64) {
	p := vector.GenerateFunctionFixedTypeParameter[T](v)
	fromTyp := v.GetType()
	for i := uint64(0); i < length; i++ {
		v, null := p.GetValue(i)
		if null {
			op.enc[i].w.WriteString("null")
		} else {
			bs := []byte(v.Format(fromTyp.Scale))
			op.enc[i].w.Write(bs)
		}
	}
}

func encodeFixedStringer[T types.FixedWithStringer](op *opBuiltInJsonRow, v *vector.Vector, length uint64) {
	p := vector.GenerateFunctionFixedTypeParameter[T](v)
	for i := uint64(0); i < length; i++ {
		v, null := p.GetValue(i)
		if null {
			op.enc[i].w.WriteString("null")
		} else {
			op.enc[i].encodeString(v.String())
		}
	}
}

func encodeString(op *opBuiltInJsonRow, v *vector.Vector, length uint64) {
	p := vector.GenerateFunctionStrParameter(v)
	for i := uint64(0); i < length; i++ {
		v, null := p.GetStrValue(i)
		if null {
			op.enc[i].w.WriteString("null")
		} else {
			op.enc[i].encodeString(string(v))
		}
	}
}

func encodeFloatArray[T constraints.Float](op *opBuiltInJsonRow, v *vector.Vector, length uint64) {
	// GenStrParam: array is varlena also.
	p := vector.GenerateFunctionStrParameter(v)
	for i := uint64(0); i < length; i++ {
		v, null := p.GetStrValue(i)
		if null {
			op.enc[i].w.WriteString("null")
		} else {
			vv := types.BytesToArray[T](v)
			op.enc[i].w.WriteByte('[')
			for j, val := range vv {
				if j > 0 {
					op.enc[i].w.WriteByte(',')
				}
				ff := float64(val)
				op.enc[i].encodeFloat64(ff)
			}
			op.enc[i].w.WriteByte(']')
		}
	}
}

// encodeNarrowArray is encodeFloatArray for element types that are not
// constraints.Float: BF16/Float16 need ToFloat32(), int8/uint8 are plain
// integers. The JSON shape emitted is identical to the f32/f64 arrays.
func encodeNarrowArray[T types.ArrayElement](op *opBuiltInJsonRow, v *vector.Vector, length uint64, toF64 func(T) float64) {
	p := vector.GenerateFunctionStrParameter(v)
	for i := uint64(0); i < length; i++ {
		v, null := p.GetStrValue(i)
		if null {
			op.enc[i].w.WriteString("null")
		} else {
			vv := types.BytesToArray[T](v)
			op.enc[i].w.WriteByte('[')
			for j, val := range vv {
				if j > 0 {
					op.enc[i].w.WriteByte(',')
				}
				op.enc[i].encodeFloat64(toF64(val))
			}
			op.enc[i].w.WriteByte(']')
		}
	}
}

func encodeJson(op *opBuiltInJsonRow, v *vector.Vector, length uint64) error {
	// GenStrParam: json is varlena also.
	p := vector.GenerateFunctionStrParameter(v)
	for i := uint64(0); i < length; i++ {
		v, null := p.GetStrValue(i)
		if null {
			op.enc[i].w.WriteString("null")
		} else {
			bj := types.DecodeJson(v)
			val, err := bj.MarshalJSON()
			// this should a valid json and we should never
			// error here.   Check it anyway.
			if err != nil {
				return err
			}
			// note here we already have a valid json string
			// do NOT use encodeString, which will escape
			// the string again.
			op.enc[i].w.Write(val)
		}
	}
	return nil
}
