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

package plan

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// A bare integer denotes an ordinal in a column definition; a quoted number
// denotes a member. Parenthesized expression defaults follow normal assignment.
func enumLiteralDefault(typ plan.Type, expr tree.Expr, expression bool, purpose defaultExprBindingPurpose) (literal, ordinal bool) {
	if !isEnumPlanType(&typ) || expression || purpose != defaultExprForDDL {
		return false, false
	}
	signed := false
	for {
		u, ok := expr.(*tree.UnaryExpr)
		if !ok || (u.Op != tree.UNARY_PLUS && u.Op != tree.UNARY_MINUS) {
			break
		}
		signed = true
		expr = u.Expr
	}
	n, ok := expr.(*tree.NumVal)
	if !ok {
		return false, false
	}
	ordinal = n.ValType == tree.P_int64 || n.ValType == tree.P_uint64
	return !signed || ordinal || n.ValType == tree.P_float64 || n.ValType == tree.P_decimal, ordinal
}

// Validate a literal without using assignment's non-strict adjustment: a DDL
// default must be valid even when ordinary DML would store the error member.
func validateEnumLiteralDefault(ctx context.Context, proc *process.Process, typ plan.Type, expr *plan.Expr, column string, ordinal bool) error {
	if isNullExpr(expr) {
		return nil
	}
	members, err := types.DecodeEnumMembers(typ.Enumvalues, typ.GetEnumEncoding())
	if err != nil {
		return err
	}
	source := expr
	target := plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
	if ordinal {
		target = plan.Type{Id: int32(types.T_int64)}
		if types.T(expr.Typ.Id).IsUnsignedInt() {
			target.Id = int32(types.T_uint64)
		}
	} else if expr.Typ.Id == int32(types.T_bool) {
		expr, err = appendCastBeforeExpr(ctx, expr, plan.Type{Id: int32(types.T_int64)})
		if err != nil {
			return err
		}
	}
	converted, err := appendCastBeforeExpr(ctx, expr, target)
	if err != nil {
		return err
	}
	executor, err := colexec.NewExpressionExecutor(processForBoundExpr(ctx, converted, proc), converted)
	if err != nil {
		return err
	}
	defer executor.Free()
	value, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) || moerr.IsMoErrCode(err, moerr.ErrInvalidArg) {
			return moerr.NewErrInvalidDefault(ctx, column)
		}
		return err
	}
	if value.IsNull(0) {
		return nil
	}
	if ordinal {
		var number uint64
		if target.Id == int32(types.T_uint64) {
			number = vector.GetFixedAtWithTypeCheck[uint64](value, 0)
		} else {
			signed := vector.GetFixedAtWithTypeCheck[int64](value, 0)
			if signed > 0 {
				number = uint64(signed)
			}
		}
		if number == 0 || number > uint64(len(members)) {
			return moerr.NewErrInvalidDefault(ctx, column)
		}
		return nil
	}
	lookup, err := types.NewEnumLookup(members, typ.EnumCollation, false)
	if err != nil {
		return err
	}
	member, err := lookup.Match(value.GetStringAt(0))
	if err != nil {
		return err
	}
	if member == 0 {
		return moerr.NewErrInvalidDefault(ctx, column)
	}
	if t := types.T(source.Typ.Id); t.IsFloat() || t.IsDecimal() || t == types.T_bool {
		numeric, err := enumNumericLiteralAssignment(ctx, source)
		if err != nil {
			return err
		}
		return validateEnumLiteralDefault(ctx, proc, typ, numeric, column, true)
	}
	return nil
}

// After label admission, non-integral numeric literals follow MySQL's
// numeric assignment: truncate toward zero before interpreting the ordinal.
func enumNumericLiteralAssignment(ctx context.Context, expr *plan.Expr) (*plan.Expr, error) {
	typ := types.T(expr.Typ.Id)
	if typ == types.T_bool {
		return appendCastBeforeExpr(ctx, expr, plan.Type{Id: int32(types.T_int64)})
	}
	if !typ.IsFloat() && !typ.IsDecimal() {
		return expr, nil
	}
	var err error
	if typ.IsDecimal() {
		expr, err = appendCastBeforeExpr(ctx, expr, plan.Type{Id: int32(types.T_float64)})
		if err != nil {
			return nil, err
		}
	}
	expr, err = BindFuncExprImplByPlanExpr(ctx, "truncate", []*plan.Expr{expr, makePlan2Int64ConstExprWithType(0)})
	if err != nil {
		return nil, err
	}
	return appendCastBeforeExpr(ctx, expr, plan.Type{Id: int32(types.T_int64)})
}
