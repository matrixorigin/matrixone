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
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// absorbingComparisonTypeDomain is the conservative error-free comparison
// domain for skipped work. It is deliberately narrower than
// numericComparisonTypeDomain: DECIMAL256 comparisons can return Scale errors,
// and other non-integer families are not needed by the absorbing fast paths.
func absorbingComparisonTypeDomain(parameters []types.Type) bool {
	if len(parameters) != 2 || parameters[0].Oid != parameters[1].Oid {
		return false
	}
	switch parameters[0].Oid {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
		return true
	default:
		return false
	}
}

// absorbingExpressionHasNoVisibleEffects is deliberately narrower than
// RepeatableExpression: repeatability alone does not make an error, warning,
// volatile value, or runtime call safe to skip. The admitted calls are the
// audited, deterministic string/numeric operations used by the absorbing
// proofs below. Unknown executors and wrappers fail closed. Memo wrappers are
// unwrapped so sharing an admitted proof input does not disable absorption.
func absorbingExpressionHasNoVisibleEffects(executor ExpressionExecutor) bool {
	switch source := executor.(type) {
	case fusedExpressionExecutor:
		return absorbingExpressionHasNoVisibleEffects(source.genericRoot())
	case *memoExpressionExecutor:
		return absorbingExpressionHasNoVisibleEffects(source.state.executor)
	case *FixedVectorExpressionExecutor:
		return true
	case *ColumnExpressionExecutor:
		return source.textColumn == nil
	case *FunctionExpressionExecutor:
		if source.volatile || source.timeDependent || source.rowScopedDiagnostics ||
			source.outputFn != nil || source.textRows != nil {
			return false
		}
		switch source.fid {
		case function.CAST:
			if len(source.parameterExecutor) == 0 || len(source.parameterTypes) == 0 {
				return false
			}
			from := source.parameterTypes[0]
			to := source.resultType
			if !from.Oid.IsInteger() {
				return false
			}
			formattedBytes, known := function.StringResultByteBound(from)
			if !known {
				return false
			}
			// Integer digits are single-byte characters. A bounded target must
			// hold the widest source value; otherwise the cast can truncate or
			// raise a width error/warning and is not safe to skip or reorder.
			switch to.Oid {
			case types.T_char, types.T_varchar, types.T_text:
				if to.Width < 0 || to.Width > 0 && uint64(to.Width) < formattedBytes {
					return false
				}
			default:
				return false
			}
		case function.REPEAT:
			if int32(source.overloadID) != 0 || len(source.parameterExecutor) != 2 {
				return false
			}
		case function.LENGTH:
			if int32(source.overloadID) < 0 || int32(source.overloadID) > 3 || len(source.parameterExecutor) != 1 {
				return false
			}
		case function.EQUAL, function.NOT_EQUAL, function.GREAT_THAN, function.GREAT_EQUAL,
			function.LESS_THAN, function.LESS_EQUAL:
			if len(source.parameterTypes) != 2 || !absorbingComparisonTypeDomain(source.parameterTypes) {
				return false
			}
		default:
			return false
		}
		for _, parameter := range source.parameterExecutor {
			if !absorbingExpressionHasNoVisibleEffects(parameter) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func (expr *FunctionExpressionExecutor) canSkipAndRHS() bool {
	return expr.fid == function.AND && int32(expr.overloadID) == 0 &&
		len(expr.parameterExecutor) == 2 && len(expr.parameterTypes) == 2 &&
		expr.parameterTypes[0].Oid == types.T_bool && expr.parameterTypes[1].Oid == types.T_bool &&
		absorbingExpressionHasNoVisibleEffects(expr.parameterExecutor[1])
}

func (expr *FunctionExpressionExecutor) canSkipRepeatSource() bool {
	if expr.fid != function.REPEAT || int32(expr.overloadID) != 0 || len(expr.parameterExecutor) != 2 {
		return false
	}
	source, ok := expr.parameterExecutor[0].(*FunctionExpressionExecutor)
	return ok && source.fid == function.REPEAT && int32(source.overloadID) == 0 &&
		absorbingExpressionHasNoVisibleEffects(source)
}

func (expr *FunctionExpressionExecutor) setAbsorbedParameter(index, rowCount int) error {
	var (
		result *vector.Vector
		err    error
	)
	if expr.fid == function.AND {
		result, err = newExpressionConstFixed(types.T_bool.ToType(), false, rowCount, expr.m, expr.allocation)
	} else {
		result, err = newExpressionConstBytes(expr.parameterTypes[0], nil, rowCount, expr.m, expr.allocation)
	}
	if err != nil {
		return err
	}
	if expr.absorbedParameter != nil {
		expr.absorbedParameter.Free(expr.m)
	}
	expr.absorbedParameter = result
	expr.parameterResults[index] = result
	return nil
}

func (expr *FunctionExpressionExecutor) evalAbsorbingAnd(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) error {
	rowCount := expressionRowCount(batches)
	var err error
	expr.parameterResults[0], err = expr.parameterExecutor[0].Eval(proc, batches, selectList)
	if err != nil {
		return err
	}
	left := vector.GenerateFunctionFixedTypeParameter[bool](expr.parameterResults[0])
	allFalse := true
	for row := 0; row < rowCount; row++ {
		if selectList != nil && !selectList.Contains(uint64(row)) {
			continue
		}
		value, isNull := left.GetValue(uint64(row))
		if isNull || value {
			allFalse = false
			break
		}
	}
	if allFalse {
		return expr.setAbsorbedParameter(1, rowCount)
	}
	expr.parameterResults[1], err = expr.parameterExecutor[1].Eval(proc, batches, selectList)
	return err
}

// proveNestedRepeatNonNull evaluates only the nested arguments, in their
// original order, and applies the exact kernel NULL/size rule. It never calls
// the nested REPEAT kernel and therefore never constructs its result payload.
func (expr *FunctionExpressionExecutor) proveNestedRepeatNonNull(
	proc *process.Process,
	batches []*batch.Batch,
	selectList *bitmap.Bitmap,
) (bool, error) {
	source := expr.parameterExecutor[0].(*FunctionExpressionExecutor)
	for i := range source.parameterExecutor {
		result, err := source.parameterExecutor[i].Eval(proc, batches, selectList)
		if err != nil {
			return false, err
		}
		source.parameterResults[i] = result
	}
	strings := vector.GenerateFunctionStrParameter(source.parameterResults[0])
	counts := vector.GenerateFunctionFixedTypeParameter[int64](source.parameterResults[1])
	maxResultLen := function.RepeatResultLimit(source.resultType)
	rowCount := expressionRowCount(batches)
	for row := 0; row < rowCount; row++ {
		if selectList != nil && !selectList.Contains(uint64(row)) {
			continue
		}
		value, sourceNull := strings.GetStrValue(uint64(row))
		count, countNull := counts.GetValue(uint64(row))
		if sourceNull || countNull || !function.RepeatWithinResultLimit(value, count, maxResultLen) {
			return false, nil
		}
	}
	return true, nil
}

func (expr *FunctionExpressionExecutor) evalAbsorbingRepeat(
	proc *process.Process,
	batches []*batch.Batch,
	selectList *bitmap.Bitmap,
) error {
	rowCount := expressionRowCount(batches)
	source := expr.parameterExecutor[0].(*FunctionExpressionExecutor)
	// Preserve the nested executor's normal folding gate before using the
	// post-parameter fallback. Recomputing a folded source would duplicate its
	// evaluation and discard the folded result's constant metadata.
	if source.folded.needFoldingCheck {
		if err := source.doFold(proc, proc.GetBaseProcessRunningStatus()); err != nil {
			return err
		}
	}
	if source.folded.canFold {
		expr.parameterResults[0] = source.getFoldedVector(rowCount)
		result, err := expr.parameterExecutor[1].Eval(proc, batches, selectList)
		expr.parameterResults[1] = result
		return err
	}
	// Evaluate the nested arguments first, exactly once and in their original
	// order. A failed proof completes the nested call from those arguments before
	// the outer count; a successful proof may defer only the effect-free payload.
	nonNull, err := expr.proveNestedRepeatNonNull(proc, batches, selectList)
	if err != nil {
		return err
	}
	if !nonNull {
		expr.parameterResults[0], err = source.evalWithParameters(proc, batches, selectList, -1, rowCount)
		if err != nil {
			return err
		}
		expr.parameterResults[1], err = expr.parameterExecutor[1].Eval(proc, batches, selectList)
		return err
	}

	expr.parameterResults[1], err = expr.parameterExecutor[1].Eval(proc, batches, selectList)
	if err != nil {
		return err
	}
	counts := vector.GenerateFunctionFixedTypeParameter[int64](expr.parameterResults[1])
	allZero := true
	for row := 0; row < rowCount; row++ {
		if selectList != nil && !selectList.Contains(uint64(row)) {
			continue
		}
		count, isNull := counts.GetValue(uint64(row))
		if isNull || count != 0 {
			allZero = false
			break
		}
	}
	if allZero {
		return expr.setAbsorbedParameter(0, rowCount)
	}
	expr.parameterResults[0], err = source.evalWithParameters(proc, batches, selectList, -1, rowCount)
	return err
}
