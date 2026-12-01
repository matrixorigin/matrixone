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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/storage"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func ivfVectorStorableOverloads() []overload {
	// Only types supported by IVF-FLAT DDL are valid input.
	oids := [...]types.T{types.T_array_float32, types.T_array_float64, types.T_array_bf16,
		types.T_array_float16, types.T_array_int8, types.T_array_uint8}
	res := make([]overload, len(oids))
	for i, oid := range oids {
		res[i] = overload{
			overloadId: i,
			args:       []types.T{oid, types.T_varchar, types.T_float64, types.T_float64},
			retType:    func([]types.Type) types.Type { return types.T_bool.ToType() },
			newOp:      func() executeLogicOfOverload { return ivfVectorStorable },
		}
	}
	return res
}

// ivfVectorStorable checks the current vector, not a historical ignored-key
// entry. NULL bounds mean that no trained integer quantizer bounds are known.
func ivfVectorStorable(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int) error {
	values := vector.GenerateFunctionStrParameter(args[0])
	quantization := vector.GenerateFunctionStrParameter(args[1])
	minima := vector.GenerateFunctionFixedTypeParameter[float64](args[2])
	maxima := vector.GenerateFunctionFixedTypeParameter[float64](args[3])
	out := vector.MustFunctionResult[bool](result)
	constConfig := args[1].IsConst() && args[2].IsConst() && args[3].IsConst()
	var s storage.Storage
	var nullConfig bool
	for row := uint64(0); row < uint64(length); row++ {
		if row == 0 || !constConfig {
			q, null := quantization.GetStrValue(row)
			min, noMin := minima.GetValue(row)
			max, noMax := maxima.GetValue(row)
			nullConfig = null
			s = storage.NewStorage(args[0].GetType().Oid, functionUtil.QuickBytesToStr(q), min, max, !noMin && !noMax)
		}
		v, null := values.GetStrValue(row)
		ok := false
		if !null && !nullConfig {
			err := s.Check(v)
			if err != nil {
				if _, ignored := vectorindex.UnstorableCode(err); !ignored {
					return err
				}
			}
			ok = err == nil
		}
		if err := out.Append(ok, null || nullConfig); err != nil {
			return err
		}
	}
	return nil
}
