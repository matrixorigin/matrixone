// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package colexec

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// booleanProducesNoNulls proves result validity for this evaluation. Eval uses this only for a
// full, unmasked, accounted Boolean result; other results retain normal admission.
func (expr *FunctionExpressionExecutor) booleanProducesNoNulls() bool {
	logical, comparison := false, false
	switch expr.fid {
	case function.NOT:
		if len(expr.parameterResults) != 1 || int32(expr.overloadID) != 0 {
			return false
		}
		logical = true
	case function.AND, function.OR, function.XOR:
		if len(expr.parameterResults) < 2 || int32(expr.overloadID) != 0 ||
			expr.fid == function.XOR && len(expr.parameterResults) != 2 {
			return false
		}
		logical = true
	case function.EQUAL, function.NOT_EQUAL, function.GREAT_THAN, function.GREAT_EQUAL,
		function.LESS_THAN, function.LESS_EQUAL:
		if len(expr.parameterResults) != 2 || int32(expr.overloadID) < 0 || int32(expr.overloadID) > 1 {
			return false
		}
		comparison = true
	case function.BETWEEN:
	case function.PREFIX_BETWEEN:
		if len(expr.parameterResults) != 3 || int32(expr.overloadID) != 0 {
			return false
		}
	case function.IN, function.NOT_IN:
		// The kernel caches list membership, including its NULL bit. A
		// per-batch or unproven list cannot establish a non-NULL cache result.
		list := expr.fixedMembershipList()
		if list == nil || len(expr.parameterResults) != 2 || expr.parameterResults[1] != list {
			return false
		}
	default:
		return false
	}
	for _, argument := range expr.parameterResults {
		if argument == nil || argument.HasNull() {
			return false
		}
		if logical && argument.GetType().Oid != types.T_bool {
			return false
		}
	}
	// The byte-prefix range kernel can set a NULL bit only from a NULL
	// argument.
	if logical || expr.fid == function.PREFIX_BETWEEN {
		return true
	}
	if comparison && numericComparisonDomain(expr.parameterResults) {
		return true
	}
	// Strings, temporal comparisons, BETWEEN and fixed-list membership have
	// no proof here; their results keep ordinary NULL admission.
	return false
}

func numericComparisonDomain(parameters []*vector.Vector) bool {
	return numericComparisonTypeDomain([]types.Type{*parameters[0].GetType(), *parameters[1].GetType()})
}

func numericComparisonTypeDomain(parameters []types.Type) bool {
	if len(parameters) != 2 || parameters[0].Oid != parameters[1].Oid {
		return false
	}
	// typeswitch:partial only native float32/64 comparison kernels are audited here.
	switch parameters[0].Oid {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64, types.T_decimal64, types.T_decimal128, types.T_decimal256:
		return true
	default:
		return false
	}
}

// decimal128ProducesNoNulls admits only the ordinary decimal multiply and
// lossless implicit D64->D128 cast paths. Their non-NULL branches write values
// or return the existing error; they do not synthesize NULLs. Physical input
// normalization and nullable/masked result admission remain separate contracts.
func (expr *FunctionExpressionExecutor) decimal128ProducesNoNulls() bool {
	if len(expr.parameterResults) != 2 || int32(expr.overloadID) != 0 {
		return false
	}
	switch expr.fid {
	case function.MULTI:
		left, right := expr.parameterResults[0], expr.parameterResults[1]
		if !decimalValueIsNonNull(left) || !decimalValueIsNonNull(right) {
			return false
		}
		oid := left.GetType().Oid
		return oid == right.GetType().Oid && (oid == types.T_decimal64 || oid == types.T_decimal128)
	case function.CAST:
		if expr.rowScopedDecimalCast || expr.rowScopedDiagnostics || !decimalValueIsNonNull(expr.parameterResults[0]) {
			return false
		}
		source := *expr.parameterResults[0].GetType()
		target := expr.resultType
		// The second operand is a typed NULL target placeholder, not a value
		// consumed by CAST. Still verify that its declared target agrees.
		placeholder := expr.parameterResults[1]
		if placeholder == nil || placeholder.GetType().Oid != target.Oid || placeholder.GetType().Width != target.Width || placeholder.GetType().Scale != target.Scale ||
			source.Oid != types.T_decimal64 || source.Width <= 0 || source.Width > 18 || source.Scale < 0 || source.Scale > source.Width ||
			target.Width <= 0 || target.Width > 38 || target.Scale < source.Scale || target.Scale > target.Width {
			return false
		}
		// Precision-18 D64 may carry the complete signed-int64 domain.
		// Reserve 19 coefficient digits before increasing the scale.
		width := source.Width
		if width == 18 {
			width = 19
		}
		return target.Width-target.Scale >= width-source.Scale
	default:
		return false
	}
}

func decimalValueIsNonNull(value *vector.Vector) bool {
	return value != nil && !value.HasNull()
}

// fixedMembershipList identifies the execution-owned literal/runtime-filter
// list, whose row domain and contents stay independent of input batches. These
// executors do not resize the list in Eval. As for the existing membership
// cache, changing its contents requires ResetForNextQuery before evaluation.
// No new cache/generation state is introduced at the expression boundary.
func (expr *FunctionExpressionExecutor) fixedMembershipList() *vector.Vector {
	if len(expr.parameterExecutor) != 2 {
		return nil
	}
	list, ok := expr.parameterExecutor[1].(*FixedVectorExpressionExecutor)
	if !ok || !list.noNeedToSetLength || list.resultVector == nil {
		return nil
	}
	value := list.resultVector
	oid := value.GetType().Oid
	if !(oid.IsSignedInt() || oid.IsUnsignedInt() || oid.IsMySQLString()) {
		return nil
	}
	return value
}
