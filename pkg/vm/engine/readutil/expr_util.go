// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package readutil

import (
	"context"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func NewColumnExpr(pos int, typ plan.Type, name string) *plan.Expr {
	return &plan.Expr{
		Typ: typ,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				Name:   name,
				ColPos: int32(pos),
			},
		},
	}
}

func ConstructInExpr(
	ctx context.Context,
	colName string,
	colVec *vector.Vector,
) *plan.Expr {
	data, _ := colVec.MarshalBinary()
	colExpr := NewColumnExpr(0, plan2.MakePlan2Type(colVec.GetType()), colName)
	return plan2.MakeInExpr(
		ctx,
		colExpr,
		int32(colVec.Length()),
		data,
		false,
	)
}

func getColDefByName(expr *plan.Expr, col *plan.ColRef, tableDef *plan.TableDef) *plan.ColDef {
	name := col.Name
	colPos := col.ColPos
	physicalName := plan2.ColRefColumnName(col)
	pos := tableDef.Name2ColIndex[physicalName]
	common.DoIfDebugEnabled(func() {
		// ColPos is local to the scan (and can be a metadata-only slot),
		// while tableDef is the full relation schema. Validate the name used
		// for resolution instead of indexing this schema with ColPos.
		if int(pos) >= len(tableDef.Cols) || tableDef.Cols[pos].Name != physicalName {
			logutil.Error(
				"Bad-ColExpr",
				zap.String("col-name", name),
				zap.Int32("scan-col-pos", colPos),
				zap.Int32("relation-col-pos", pos),
				zap.String("col-expr", plan2.FormatExpr(expr, plan2.FormatOption{})),
			)
		}
	})
	return tableDef.Cols[pos]
}

func evalValue(
	expr *plan.Expr,
	exprImpl *plan.Expr_F,
	tblDef *plan.TableDef,
	isVec bool,
	pkName string,
) (
	ok bool, oid types.T, vals [][]byte,
) {
	var val []byte
	var col *plan.Expr_Col
	var valExprs []*plan.Expr

	if !isVec {
		col, vals, valExprs, ok = mustColConstValueWithTypeFromBinaryFuncExpr(exprImpl)
	} else {
		col, val, ok = mustColVecValueFromBinaryFuncExpr(exprImpl)
	}

	if !ok {
		return false, 0, nil
	}

	colName := col.Col.Name

	common.DoIfDebugEnabled(func() {
		if colName == "" {
			logutil.Error(
				"Bad-ColExpr",
				zap.String("col-name", colName),
				zap.String("pk-name", pkName),
				zap.String("col-expr", plan2.FormatExpr(expr, plan2.FormatOption{})),
			)
		}
	})
	physicalName := plan2.ColRefColumnName(col.Col)
	if physicalName != pkName {
		return false, 0, nil
	}

	colPos := tblDef.Name2ColIndex[physicalName]

	common.DoIfDebugEnabled(func() {
		if int(colPos) >= len(tblDef.Cols) || tblDef.Cols[colPos].Name != physicalName {
			logutil.Error(
				"Bad-ColExpr",
				zap.String("col-name", colName),
				zap.Int32("scan-col-pos", col.Col.ColPos),
				zap.Int32("relation-col-pos", colPos),
				zap.String("col-expr", plan2.FormatExpr(expr, plan2.FormatOption{})),
			)
		}
	})

	colType := tblDef.Cols[colPos].Typ
	if isVec {
		if types.T(colType.Id).IsDecimal() && !decimalVectorMatchesColumn(val, colType) {
			return false, 0, nil
		}
		return true, types.T(colType.Id), [][]byte{val}
	}
	if types.T(colType.Id).IsDecimal() {
		for i, value := range valExprs {
			if exprImpl.F.Func.ObjName == "in_range" && i == 2 {
				continue
			}
			if value.Typ.Id != colType.Id || value.Typ.Scale != colType.Scale {
				return false, 0, nil
			}
		}
	}
	if mixedTemporalColumnAndValues(types.T(tblDef.Cols[colPos].Typ.Id), valExprs) {
		return false, 0, nil
	}
	return true, types.T(tblDef.Cols[colPos].Typ.Id), vals
}

// Raw decimal membership requires the vector payload's actual physical type.
func decimalVectorMatchesColumn(data []byte, colType plan.Type) bool {
	if err := validatePKInVectorEncoding(data); err != nil {
		return false
	}
	vec := vector.NewVec(types.T_any.ToType())
	if err := vec.UnmarshalBinary(data); err != nil || validatePKInVectorShape(vec) != nil {
		return false
	}
	return int32(vec.GetType().Oid) == colType.Id && vec.GetType().Scale == colType.Scale
}

// A BasePKFilter compares persisted primary-key bytes directly. DATETIME and
// TIMESTAMP use different physical domains, so a cross-typed scalar predicate
// cannot be represented without the session time zone. Keep it on the residual
// expression path instead of constructing a filter that can drop matching rows.
func mixedTemporalColumnAndValues(
	columnType types.T,
	values []*plan.Expr,
) bool {
	for _, value := range values {
		valueType := types.T(value.Typ.Id)
		if columnType == types.T_datetime && valueType == types.T_timestamp ||
			columnType == types.T_timestamp && valueType == types.T_datetime {
			return true
		}
	}
	return false
}

func mustColConstValueFromBinaryFuncExpr(
	expr *plan.Expr_F,
) (*plan.Expr_Col, [][]byte, bool) {
	colExpr, vals, _, ok := mustColConstValueWithTypeFromBinaryFuncExpr(expr)
	return colExpr, vals, ok
}

func mustColConstValueWithTypeFromBinaryFuncExpr(
	expr *plan.Expr_F,
) (*plan.Expr_Col, [][]byte, []*plan.Expr, bool) {
	// Both zone maps and PK filters interpret a range as column, lower,
	// upper [, flags]. Unlike a binary comparison, it cannot be reversed
	// when the only column occurs in a bound.
	var arity int
	switch expr.F.GetFunc().GetObjName() {
	case "between", "prefix_between":
		arity = 3
	case "in_range", "prefix_in_range":
		arity = 4
	}
	if arity != 0 {
		args := expr.F.Args
		if len(args) != arity {
			return nil, nil, nil, false
		}
		col, ok := args[0].GetExpr().(*plan.Expr_Col)
		if !ok || col.Col == nil {
			return nil, nil, nil, false
		}
		for _, arg := range args[1:] {
			if folded := arg.GetFold(); folded == nil || !folded.IsConst {
				return nil, nil, nil, false
			}
		}
		values, ok := getConstBytesFromExpr(args[1:])
		return col, values, args[1:], ok
	}

	var (
		colExpr  *plan.Expr_Col
		tmpExpr  *plan.Expr_Col
		valExprs []*plan.Expr
		ok       bool
	)

	for idx := range expr.F.Args {
		if tmpExpr, ok = expr.F.Args[idx].Expr.(*plan.Expr_Col); !ok {
			valExprs = append(valExprs, expr.F.Args[idx])
		} else {
			colExpr = tmpExpr
		}
	}

	if len(valExprs) == 0 || colExpr == nil {
		return nil, nil, nil, false
	}

	vals, ok := getConstBytesFromExpr(valExprs)
	if !ok {
		return nil, nil, nil, false
	}
	return colExpr, vals, valExprs, true
}

func getConstBytesFromExpr(exprs []*plan.Expr) ([][]byte, bool) {
	vals := make([][]byte, len(exprs))
	for idx := range exprs {
		if fExpr, ok := exprs[idx].Expr.(*plan.Expr_Fold); ok {
			if fExpr.Fold.Data == nil {
				// cases:
				//   1. array/array.sql
				//   2. array/array_index_1.sql
				//   3. array/array_index.sql
				//   4. dml/select/select.test
				return nil, false
			}

			if len(fExpr.Fold.Data) == 0 {
				// create table t (a varchar primary key);
				// explain analyze select * from t where a = ''; (empty string)
				//
				// other cases:
				// 	1. ddl/alter_table_AddDrop_column.sql
				//  2. cases/ddl/lowercase.test
				//  3. ddl/drop_if_exists.sql
				//  4. ddl/create_table_as_select.sql
				//  5. dml/delete/delete_multiple_table.sql

				vals[idx] = nil
				continue
				//return nil, false
			}

			if !fExpr.Fold.IsConst {
				return nil, false
			}

			vals[idx] = nil
			vals[idx] = append(vals[idx], fExpr.Fold.Data...)
		} else {
			logutil.Warnf("const folded val expr is not a fold expr: %s\n", plan2.FormatExpr(exprs[idx], plan2.FormatOption{}))
			return nil, false
		}
	}

	return vals, true
}

func getConstValueByExpr(
	expr *plan.Expr, proc *process.Process,
) *plan.Literal {
	exec, err := colexec.NewExpressionExecutor(proc, expr)
	if err != nil {
		return nil
	}
	defer exec.Free()
	vec, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	if err != nil {
		return nil
	}
	return rule.GetConstantValue(vec, true, 0)
}

func mustColVecValueFromBinaryFuncExpr(expr *plan.Expr_F) (*plan.Expr_Col, []byte, bool) {
	var (
		colExpr  *plan.Expr_Col
		valExpr  *plan.Expr
		ok       bool
		exprImpl *plan.Expr_Vec
	)
	if colExpr, ok = expr.F.Args[0].Expr.(*plan.Expr_Col); ok {
		valExpr = expr.F.Args[1]
	} else if colExpr, ok = expr.F.Args[1].Expr.(*plan.Expr_Col); ok {
		valExpr = expr.F.Args[0]
	} else {
		return nil, nil, false
	}

	if exprImpl, ok = valExpr.Expr.(*plan.Expr_Vec); !ok {
		if fExpr, ok := valExpr.Expr.(*plan.Expr_Fold); ok {
			if len(fExpr.Fold.Data) == 0 {
				return nil, nil, false
			}
			if fExpr.Fold.IsConst {
				return nil, nil, false
			}
			return colExpr, fExpr.Fold.Data, ok
		}

		logutil.Warnf("const folded val expr is not a vec expr: %s\n", plan2.FormatExpr(valExpr, plan2.FormatOption{}))
		return nil, nil, false
	}

	return colExpr, exprImpl.Vec.Data, ok
}

func getPkExpr(
	expr *plan.Expr, pkName string, proc *process.Process,
) *plan.Expr {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		switch exprImpl.F.Func.ObjName {
		case "or":
			leftPK := getPkExpr(exprImpl.F.Args[0], pkName, proc)
			if leftPK == nil {
				return nil
			}
			rightPK := getPkExpr(exprImpl.F.Args[1], pkName, proc)
			if rightPK == nil {
				return nil
			}
			if litExpr, ok := leftPK.Expr.(*plan.Expr_Lit); ok {
				if litExpr.Lit.Isnull {
					return rightPK
				}
			}
			if litExpr, ok := rightPK.Expr.(*plan.Expr_Lit); ok {
				if litExpr.Lit.Isnull {
					return leftPK
				}
			}
			return &plan.Expr{
				Expr: &plan.Expr_List{
					List: &plan.ExprList{
						List: []*plan.Expr{leftPK, rightPK},
					},
				},
				Typ: leftPK.Typ,
			}

		case "and":
			pkBytes := getPkExpr(exprImpl.F.Args[0], pkName, proc)
			if pkBytes != nil {
				return pkBytes
			}
			return getPkExpr(exprImpl.F.Args[1], pkName, proc)

		case "=":
			if col := exprImpl.F.Args[0].GetCol(); col != nil {
				if plan2.ColRefColumnName(col) != pkName {
					return nil
				}
				constVal := getConstValueByExpr(exprImpl.F.Args[1], proc)
				if constVal == nil {
					return nil
				}
				return &plan.Expr{
					Typ: exprImpl.F.Args[1].Typ,
					Expr: &plan.Expr_Lit{
						Lit: constVal,
					},
				}
			}
			if col := exprImpl.F.Args[1].GetCol(); col != nil {
				if plan2.ColRefColumnName(col) != pkName {
					return nil
				}
				constVal := getConstValueByExpr(exprImpl.F.Args[0], proc)
				if constVal == nil {
					return nil
				}
				return &plan.Expr{
					Typ: exprImpl.F.Args[0].Typ,
					Expr: &plan.Expr_Lit{
						Lit: constVal,
					},
				}
			}
			return nil

		case "in":
			if col := exprImpl.F.Args[0].GetCol(); col != nil {
				if plan2.ColRefColumnName(col) != pkName {
					return nil
				}
				return exprImpl.F.Args[1]
			}

		case "prefix_eq", "prefix_between", "prefix_in", "prefix_in_range", "between":
			if col := exprImpl.F.Args[0].GetCol(); col != nil {
				if plan2.ColRefColumnName(col) != pkName {
					return nil
				}
				return expr
			}
		}
	}

	return nil
}

// return canEval, isNull, isVec, evaledVal
func getPkValueByExpr(
	expr *plan.Expr,
	pkName string,
	oid types.T,
	mustOne bool,
	proc *process.Process,
) (bool, bool, bool, any) {
	valExpr := getPkExpr(expr, pkName, proc)
	if valExpr == nil {
		return false, false, false, nil
	}

	switch exprImpl := valExpr.Expr.(type) {
	case *plan.Expr_Lit:
		if exprImpl.Lit.Isnull {
			return false, true, false, nil
		}
		canEval, val := evalLiteralExpr(exprImpl.Lit, oid)
		if canEval {
			return true, false, false, val
		} else {
			return false, false, false, nil
		}

	case *plan.Expr_Vec:
		if mustOne {
			vec := vector.NewVec(types.T_any.ToType())
			vec.UnmarshalBinary(exprImpl.Vec.Data)
			if vec.Length() != 1 {
				return false, false, false, nil
			}
			exprLit := rule.GetConstantValue(vec, true, 0)
			if exprLit == nil {
				return false, false, false, nil
			}
			if exprLit.Isnull {
				return false, true, false, nil
			}
			canEval, val := evalLiteralExpr(exprLit, oid)
			if canEval {
				return true, false, false, val
			}
			return false, false, false, nil
		}
		return true, false, true, exprImpl.Vec.Data

	case *plan.Expr_List:
		if mustOne {
			return false, false, false, nil
		}
		canEval, vec, put := evalExprListToVec(oid, exprImpl, proc)
		if !canEval || vec == nil || vec.Length() == 0 {
			return false, false, false, nil
		}
		data, _ := vec.MarshalBinary()
		put()
		return true, false, true, data
	}

	return false, false, false, nil
}

func evalExprListToVec(
	oid types.T, expr *plan.Expr_List, proc *process.Process,
) (canEval bool, vec *vector.Vector, put func()) {
	if expr == nil {
		return false, nil, nil
	}
	canEval, vec = recurEvalExprList(oid, expr, nil, proc)
	if !canEval {
		if vec != nil {
			vec.Free(proc.GetMPool())
		}
		return false, nil, nil
	}
	put = func() {
		vec.Free(proc.GetMPool())
	}
	vec.InplaceSort()
	return
}

func recurEvalExprList(
	oid types.T, inputExpr *plan.Expr_List, inputVec *vector.Vector, proc *process.Process,
) (canEval bool, outputVec *vector.Vector) {
	outputVec = inputVec
	for _, expr := range inputExpr.List.List {
		switch expr2 := expr.Expr.(type) {
		case *plan.Expr_Lit:
			canEval, val := evalLiteralExpr(expr2.Lit, oid)
			if !canEval {
				return false, outputVec
			}
			if outputVec == nil {
				outputVec = vector.NewVec(oid.ToType())
			}
			// TODO: not use appendAny
			if err := vector.AppendAny(outputVec, val, false, proc.Mp()); err != nil {
				return false, outputVec
			}
		case *plan.Expr_Vec:
			vec := vector.NewVec(oid.ToType())
			if err := vec.UnmarshalBinary(expr2.Vec.Data); err != nil {
				return false, outputVec
			}
			if outputVec == nil {
				outputVec = vector.NewVec(oid.ToType())
			}
			sels := make([]int32, vec.Length())
			for i := 0; i < vec.Length(); i++ {
				sels[i] = int32(i)
			}
			if err := outputVec.UnionBatch(
				vec, 0, vec.Length(), nil, proc.Mp(),
			); err != nil {
				return false, outputVec
			}
		case *plan.Expr_List:
			if canEval, outputVec = recurEvalExprList(oid, expr2, outputVec, proc); !canEval {
				return false, outputVec
			}
		default:
			return false, outputVec
		}
	}
	return true, outputVec
}

func evalLiteralExpr(expr *plan.Literal, oid types.T) (canEval bool, val any) {
	switch val := expr.Value.(type) {
	case *plan.Literal_I8Val:
		return transferIval(val.I8Val, oid)
	case *plan.Literal_I16Val:
		return transferIval(val.I16Val, oid)
	case *plan.Literal_I32Val:
		return transferIval(val.I32Val, oid)
	case *plan.Literal_I64Val:
		return transferIval(val.I64Val, oid)
	case *plan.Literal_Dval:
		return transferDval(val.Dval, oid)
	case *plan.Literal_Sval:
		return transferSval(val.Sval, oid)
	case *plan.Literal_Bval:
		return transferBval(val.Bval, oid)
	case *plan.Literal_U8Val:
		return transferUval(val.U8Val, oid)
	case *plan.Literal_U16Val:
		return transferUval(val.U16Val, oid)
	case *plan.Literal_U32Val:
		return transferUval(val.U32Val, oid)
	case *plan.Literal_U64Val:
		return transferUval(val.U64Val, oid)
	case *plan.Literal_Fval:
		return transferFval(val.Fval, oid)
	case *plan.Literal_Dateval:
		return transferDateval(val.Dateval, oid)
	case *plan.Literal_Timeval:
		return transferTimeval(val.Timeval, oid)
	case *plan.Literal_Datetimeval:
		return transferDatetimeval(val.Datetimeval, oid)
	case *plan.Literal_Decimal64Val:
		return transferDecimal64val(val.Decimal64Val.A, oid)
	case *plan.Literal_Decimal128Val:
		return transferDecimal128val(val.Decimal128Val.A, val.Decimal128Val.B, oid)
	case *plan.Literal_Timestampval:
		return transferTimestampval(val.Timestampval, oid)
	case *plan.Literal_Jsonval:
		return transferSval(val.Jsonval, oid)
	case *plan.Literal_EnumVal:
		return transferUval(val.EnumVal, oid)
	}
	return
}

func transferIval[T int32 | int64](v T, oid types.T) (bool, any) {
	switch oid {
	case types.T_bit:
		return true, uint64(v)
	case types.T_int8:
		return true, int8(v)
	case types.T_int16:
		return true, int16(v)
	case types.T_int32:
		return true, int32(v)
	case types.T_int64:
		return true, int64(v)
	case types.T_uint8:
		return true, uint8(v)
	case types.T_uint16:
		return true, uint16(v)
	case types.T_uint32:
		return true, uint32(v)
	case types.T_uint64:
		return true, uint64(v)
	case types.T_float32:
		return true, float32(v)
	case types.T_float64:
		return true, float64(v)
	default:
		return false, nil
	}
}

func transferUval[T uint32 | uint64](v T, oid types.T) (bool, any) {
	switch oid {
	case types.T_bit:
		return true, uint64(v)
	case types.T_int8:
		return true, int8(v)
	case types.T_int16:
		return true, int16(v)
	case types.T_int32:
		return true, int32(v)
	case types.T_int64:
		return true, int64(v)
	case types.T_uint8:
		return true, uint8(v)
	case types.T_uint16:
		return true, uint16(v)
	case types.T_uint32:
		return true, uint32(v)
	case types.T_uint64:
		return true, uint64(v)
	case types.T_float32:
		return true, float32(v)
	case types.T_float64:
		return true, float64(v)
	default:
		return false, nil
	}
}

func transferFval(v float32, oid types.T) (bool, any) {
	switch oid {
	case types.T_float32:
		return true, float32(v)
	case types.T_float64:
		return true, float64(v)
	default:
		return false, nil
	}
}

func transferDval(v float64, oid types.T) (bool, any) {
	switch oid {
	case types.T_float32:
		return true, float32(v)
	case types.T_float64:
		return true, float64(v)
	default:
		return false, nil
	}
}

func transferSval(v string, oid types.T) (bool, any) {
	switch oid {
	case types.T_json:
		return true, []byte(v)
	case types.T_char, types.T_varchar:
		return true, []byte(v)
	case types.T_text, types.T_blob, types.T_datalink:
		return true, []byte(v)
	case types.T_binary, types.T_varbinary:
		return true, []byte(v)
	case types.T_uuid:
		var uv types.Uuid
		copy(uv[:], []byte(v)[:])
		return true, uv
		//TODO: should we add T_array for this code?
	default:
		return false, nil
	}
}

func transferBval(v bool, oid types.T) (bool, any) {
	switch oid {
	case types.T_bool:
		return true, v
	default:
		return false, nil
	}
}

func transferDateval(v int32, oid types.T) (bool, any) {
	switch oid {
	case types.T_date:
		return true, types.Date(v)
	default:
		return false, nil
	}
}

func transferTimeval(v int64, oid types.T) (bool, any) {
	switch oid {
	case types.T_time:
		return true, types.Time(v)
	default:
		return false, nil
	}
}

func transferDatetimeval(v int64, oid types.T) (bool, any) {
	switch oid {
	case types.T_datetime:
		return true, types.Datetime(v)
	default:
		return false, nil
	}
}

func transferTimestampval(v int64, oid types.T) (bool, any) {
	switch oid {
	case types.T_timestamp:
		return true, types.Timestamp(v)
	default:
		return false, nil
	}
}

func transferDecimal64val(v int64, oid types.T) (bool, any) {
	switch oid {
	case types.T_decimal64:
		return true, types.Decimal64(v)
	default:
		return false, nil
	}
}

func transferDecimal128val(a, b int64, oid types.T) (bool, any) {
	switch oid {
	case types.T_decimal128:
		return true, types.Decimal128{B0_63: uint64(a), B64_127: uint64(b)}
	default:
		return false, nil
	}
}

// for test
func MakeColExprForTest(idx int32, typ types.T, colName ...string) *plan.Expr {
	schema := []string{"a", "b", "c", "d"}
	var name = schema[idx]
	if len(colName) > 0 {
		name = colName[0]
	}

	containerType := typ.ToType()
	exprType := plan2.MakePlan2Type(&containerType)

	return &plan.Expr{
		Typ: exprType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: 0,
				ColPos: idx,
				Name:   name,
			},
		},
	}
}

func MakeFunctionExprForTest(name string, args []*plan.Expr) *plan.Expr {
	argTypes := make([]types.Type, len(args))
	for i, arg := range args {
		argTypes[i] = plan2.MakeTypeByPlan2Expr(arg)
	}

	finfo, err := function.GetFunctionByName(context.TODO(), name, argTypes)
	if err != nil {
		panic(err)
	}

	retTyp := finfo.GetReturnType()

	return &plan.Expr{
		Typ: plan2.MakePlan2Type(&retTyp),
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					Obj:     finfo.GetEncodedOverloadID(),
					ObjName: name,
				},
				Args: args,
			},
		},
	}
}

func MakeInExprForTest[T any](
	arg0 *plan.Expr, vals []T, oid types.T, mp *mpool.MPool,
) *plan.Expr {
	vec := vector.NewVec(oid.ToType())
	for _, val := range vals {
		_ = vector.AppendAny(vec, val, false, mp)
	}
	data, _ := vec.MarshalBinary()
	vec.Free(mp)
	return &plan.Expr{
		Typ: plan.Type{
			Id:          int32(types.T_bool),
			NotNullable: true,
		},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					Obj:     function.InFunctionEncodedID,
					ObjName: function.InFunctionName,
				},
				Args: []*plan.Expr{
					arg0,
					{
						Typ: plan2.MakePlan2Type(vec.GetType()),
						Expr: &plan.Expr_Vec{
							Vec: &plan.LiteralVec{
								Len:  int32(len(vals)),
								Data: data,
							},
						},
					},
				},
			},
		},
	}
}
