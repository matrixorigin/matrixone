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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func jsonMemberOfCheckFn(_ []overload, inputs []types.Type) checkResult {
	if len(inputs) != 2 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	if !jsonConstructorSupportsType(inputs[0].Oid) {
		return newCheckResultWithInvalidJSONArgument(1)
	}
	// The document type is checked at execution, after SQL NULL and row selection.
	if inputs[0].Oid == types.T_any || inputs[1].Oid == types.T_any {
		out := append([]types.Type(nil), inputs...)
		for i, t := range out {
			if t.Oid == types.T_any {
				out[i] = types.T_varchar.ToType()
			}
		}
		return newCheckResultWithCast(0, out)
	}
	return newCheckResultWithSuccess(0)
}

// Preserve the SQL scalar type. Only the right operand is a JSON document.
func jsonMemberValue(proc *process.Process, v *vector.Vector, row int) (bytejson.ByteJson, error) {
	if v.IsConst() {
		row = 0
	}
	// MEMBER OF compares YEAR as a number, unlike JSON_ARRAY's temporal string.
	if v.GetType().Oid == types.T_year {
		return bytejson.CreateByteJSON(uint64(vector.GetFixedAtNoTypeCheck[types.MoYear](v, row)))
	}
	if v.GetType().Oid.IsMySQLString() {
		// The prepared transport is text, not necessarily the SQL scalar type.
		kind := v.GetPrepareParamKind()
		switch kind {
		case vector.PrepareParamDate:
			return newTypedByteJson(bytejson.TpCodeDate, string(v.GetBytesAt(row))), nil
		case vector.PrepareParamTime:
			return newTypedByteJson(bytejson.TpCodeTime, string(v.GetBytesAt(row))), nil
		case vector.PrepareParamDatetime:
			return newTypedByteJson(bytejson.TpCodeDatetime, string(v.GetBytesAt(row))), nil
		case vector.PrepareParamBinaryString:
			return newTypedByteJson(bytejson.TpCodeOpaque, string(v.GetBytesAt(row))), nil
		case vector.PrepareParamDecimal:
			// The wire payload is decimal text. Parsing it as a JSON number
			// would round fractional values through float64 before comparison.
			value := string(v.GetBytesAt(row))
			if !validDecimalParameter(value) {
				return bytejson.ByteJson{}, moerr.NewInvalidInput(proc.Ctx, "invalid decimal parameter for MEMBER OF")
			}
			return newTypedByteJson(bytejson.TpCodeDecimal, value), nil
		case vector.PrepareParamFloat32:
			value, err := parsePreparedFloat(string(v.GetBytesAt(row)), kind)
			if err != nil {
				return bytejson.ByteJson{}, err
			}
			return bytejson.CreateByteJSON(value)
		case vector.PrepareParamBoolean:
			return bytejson.CreateByteJSON(string(v.GetBytesAt(row)) == "1" || string(v.GetBytesAt(row)) == "true")
		}
		if !kind.IsString() {
			return types.ParseSliceToByteJson(v.GetBytesAt(row))
		}
	}
	x, err := (&opBuiltInJsonArray{}).convertToAny(proc, v, row)
	if err != nil {
		return bytejson.ByteJson{}, err
	}
	if doc, ok := x.(bytejson.ByteJson); ok {
		return doc, bytejson.ValidateJSONDocumentDepth(doc)
	}
	return bytejson.CreateByteJSON(x)
}

func jsonMemberOf(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[int64](result)
	left, input := parameters[0], parameters[1]
	right := jsonOverlapOperand{parameter: input, functionName: "member of"}
	typ, kind := input.GetType(), input.GetPrepareParamKind()
	binaryDoc := typ.Oid.IsMySQLString() && (typ.Charset == types.CharsetBinary ||
		types.CharsetType(typ.Oid) == types.CharsetBinary || input.GetIsBin() ||
		kind == vector.PrepareParamBinaryString)
	// Prepared non-string values also travel as text. Only construct a
	// byte reader for JSON or a genuine text document.
	if typ.Oid == types.T_json || (typ.Oid.IsMySQLString() && !binaryDoc && kind == vector.PrepareParamNone) {
		rs.UseOptFunctionParamFrame(1)
		right.wrapper = vector.OptGetBytesParamFromWrapper(rs, 0, input)
	}
	for row := uint64(0); row < uint64(length); row++ {
		skip := selectList != nil && (selectList.IgnoreAllRow() || !selectList.ShouldEvalAllRow() && selectList.Contains(row))
		if skip || left.IsNull(row) || input.IsNull(row) {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		if right.wrapper == nil {
			if binaryDoc {
				return moerr.NewInvalidJSONCharset(proc.Ctx, "binary")
			}
			return moerr.NewInvalidTypeForJSON(proc.Ctx, 2, right.functionName)
		}
		doc, null, err := right.documentAt(row, proc)
		if err != nil {
			return err
		}
		value, err := jsonMemberValue(proc, left, int(row))
		if err != nil {
			return err
		}
		var match bool
		if doc.Type == bytejson.TpCodeArray {
			match = jsonOverlapArrayContains(doc, value)
		} else {
			match = equalJSONOverlapExact(doc, value)
		}
		var n int64
		if match {
			n = 1
		}
		if err := rs.Append(n, null); err != nil {
			return err
		}
	}
	return nil
}
