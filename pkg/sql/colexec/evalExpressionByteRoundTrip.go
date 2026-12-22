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

package colexec

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type byteRoundTripKind uint8

const (
	byteRoundTripNone byteRoundTripKind = iota
	byteRoundTripHex
	byteRoundTripUUID
)

// fuseByteRoundTrip removes only a direct, one-argument binary round trip whose
// two registered kernels are exact byte inverses. The outer executor keeps its
// declared result type and all ordinary selection, NULL, folding and ownership
// behavior; its argument becomes the inner argument's original executor.
func (expr *FunctionExpressionExecutor) fuseByteRoundTrip(expression *plan.Expr) {
	outer := expression.GetF()
	if outer == nil || outer.Func == nil || len(outer.Args) != 1 ||
		expr.overloadID != outer.Func.Obj || len(expr.parameterExecutor) != 1 ||
		len(expr.parameterTypes) != 1 || expr.outputFn != nil {
		return
	}
	outerFID, outerOverload := function.DecodeOverloadID(outer.Func.Obj)
	if outerOverload != 0 || outerFID != expr.fid {
		return
	}

	innerExpression := outer.Args[0]
	inner := innerExpression.GetF()
	if inner == nil || inner.Func == nil || len(inner.Args) != 1 || inner.Args[0] == nil {
		return
	}
	innerExecutor, ok := expr.parameterExecutor[0].(*FunctionExpressionExecutor)
	if !ok || innerExecutor.overloadID != inner.Func.Obj || innerExecutor.outputFn != nil ||
		len(innerExecutor.parameterExecutor) != 1 || innerExecutor.parameterExecutor[0] == nil {
		return
	}
	innerFID, innerOverload := function.DecodeOverloadID(inner.Func.Obj)
	if innerOverload != 0 || innerFID != innerExecutor.fid {
		return
	}

	var kind byteRoundTripKind
	switch {
	case outerFID == function.UNHEX && innerFID == function.HEX:
		kind = byteRoundTripHex
	case outerFID == function.UUID_TO_BIN && innerFID == function.BIN_TO_UUID:
		kind = byteRoundTripUUID
	default:
		return
	}
	switch types.T(inner.Args[0].Typ.Id) {
	case types.T_binary, types.T_varbinary, types.T_blob:
	default:
		return
	}

	sourceExecutor := innerExecutor.parameterExecutor[0]
	innerExecutor.parameterExecutor[0] = nil
	innerExecutor.Free()
	expr.parameterExecutor[0] = sourceExecutor
	expr.parameterResults[0] = nil
	expr.parameterTypes[0] = types.MustTypeFromPlan(inner.Args[0].Typ)
	expr.byteRoundTrip = kind
	expr.bindByteRoundTrip()
}

func (expr *FunctionExpressionExecutor) bindByteRoundTrip() {
	switch expr.byteRoundTrip {
	case byteRoundTripHex:
		expr.evalFn = evalHexByteRoundTrip
	case byteRoundTripUUID:
		expr.evalFn = evalUUIDByteRoundTrip
	}
}

func evalHexByteRoundTrip(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int) error {
	source := vector.GenerateFunctionStrParameter(parameters[0])
	rs := vector.MustFunctionResult[types.Varlena](result)
	for row := uint64(0); row < uint64(length); row++ {
		value, null := source.GetStrValue(row)
		if err := rs.AppendBytes(value, null); err != nil {
			return err
		}
	}
	return nil
}

func evalUUIDByteRoundTrip(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	source := vector.GenerateFunctionStrParameter(parameters[0])
	rs := vector.MustFunctionResult[types.Varlena](result)
	for row := uint64(0); row < uint64(length); row++ {
		value, null := source.GetStrValue(row)
		if null {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		// BIN_TO_UUID rejects every other length before formatting. Keep that
		// validation and its original error owner even though no parse is needed.
		if len(value) != 16 {
			return moerr.NewInvalidArg(proc.Ctx, "bin_to_uuid", len(value))
		}
		if err := rs.AppendBytes(value, false); err != nil {
			return err
		}
	}
	return nil
}
