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
	if t := inputs[1].Oid; t != types.T_any && t != types.T_json && !t.IsMySQLString() {
		return newCheckResultWithInvalidJSONArgument(2)
	}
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
	if v.GetType().Oid.IsMySQLString() && !v.GetPrepareParamKind().IsString() {
		if v.GetPrepareParamKind() == vector.PrepareParamBoolean {
			return bytejson.CreateByteJSON(string(v.GetBytesAt(row)) == "1" || string(v.GetBytesAt(row)) == "true")
		}
		return types.ParseSliceToByteJson(v.GetBytesAt(row))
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
	rs.UseOptFunctionParamFrame(1)
	left := parameters[0]
	right := jsonOverlapOperand{parameter: parameters[1], wrapper: vector.OptGetBytesParamFromWrapper(rs, 0, parameters[1]), functionName: "member of"}
	typ := right.parameter.GetType()
	binaryDoc := typ.Oid.IsMySQLString() && (typ.Charset == types.CharsetBinary ||
		types.CharsetType(typ.Oid) == types.CharsetBinary || right.parameter.GetIsBin() ||
		right.parameter.GetPrepareParamKind() == vector.PrepareParamBinaryString)
	for row := uint64(0); row < uint64(length); row++ {
		skip := selectList != nil && (selectList.IgnoreAllRow() || !selectList.ShouldEvalAllRow() && selectList.Contains(row))
		if skip || left.IsNull(row) || parameters[1].IsNull(row) {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		// Check the domain before parsing bytes, but only for evaluated non-NULL pairs.
		if binaryDoc {
			return moerr.NewInvalidJSONCharset(proc.Ctx, "binary")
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
