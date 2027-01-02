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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
)

var supportedWindowInNewFramework = []FuncNew{
	orderWindow(RANK, "rank", 0, aggexec.SingleWindowReturnType),
	orderWindow(ROW_NUMBER, "row_number", 0, aggexec.SingleWindowReturnType),
	orderWindow(DENSE_RANK, "dense_rank", 0, aggexec.SingleWindowReturnType),
	orderWindow(PERCENT_RANK, "percent_rank", 0, fixedResult(types.T_float64)),
	orderWindow(NTILE, "ntile", 1, aggexec.SingleWindowReturnType),
	orderWindow(CUME_DIST, "cume_dist", 0, aggexec.CumeDistReturnType),
	valueWindow(LAG, "lag", 1, 3),
	valueWindow(LEAD, "lead", 1, 3),
	valueWindow(FIRST_VALUE, "first_value", 1, 1),
	valueWindow(LAST_VALUE, "last_value", 1, 1),
	valueWindow(NTH_VALUE, "nth_value", 2, 2),
}

func orderWindow(id int, name string, arity int, result func([]types.Type) types.Type) FuncNew {
	return FuncNew{
		functionId: id, class: plan.Function_WIN_ORDER, layout: STANDARD_FUNCTION,
		checkFn: func(_ []overload, inputs []types.Type) checkResult {
			if len(inputs) != arity {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			return newCheckResultWithSuccess(0)
		},
		Overloads: []overload{{isWin: true, aggName: name, retType: result}},
	}
}

func valueWindow(id int, name string, minArgs, maxArgs int) FuncNew {
	return FuncNew{
		functionId: id, class: plan.Function_WIN_VALUE, layout: STANDARD_FUNCTION,
		checkFn: func(_ []overload, inputs []types.Type) checkResult {
			if len(inputs) < minArgs || len(inputs) > maxArgs {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			return checkValueWindowDomain(inputs)
		},
		Overloads: []overload{{isWin: true, aggName: name, retType: valueWindowResult}},
	}
}

func valueWindowResult(parameters []types.Type) types.Type {
	if len(parameters) == 0 {
		return types.T_any.ToType()
	}
	return parameters[0]
}

// checkValueWindowDomain gives domainless NULL the same concrete transport
// type as SELECT NULL. Typed inputs retain their complete declared type.
func checkValueWindowDomain(inputs []types.Type) checkResult {
	if inputs[0].Oid == types.T_any {
		targets := append([]types.Type(nil), inputs...)
		targets[0] = types.T_text.ToType()
		return newCheckResultWithCast(0, targets)
	}
	return newCheckResultWithSuccess(0)
}
