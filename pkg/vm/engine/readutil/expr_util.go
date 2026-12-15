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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	sqlutil "github.com/matrixorigin/matrixone/pkg/sql/util"
	"go.uber.org/zap"
)

func candidateColumnDefinition(expr *plan.Expr, table *plan.TableDef) *plan.ColDef {
	if expr == nil || expr.GetCol() == nil || table == nil {
		return nil
	}
	name := expr.GetCol().Name
	name = name[strings.LastIndexByte(name, '.')+1:]
	position, ok := table.Name2ColIndex[name]
	if !ok || position < 0 || int(position) >= len(table.Cols) {
		return nil
	}
	return table.Cols[position]
}

// candidateScalarFilterSafe checks the physical domain of an independently
// proved pruning hint. The reader and the raw sort-key filter have different
// comparison contracts; neither follows from the candidate bit alone.
func candidateScalarFilterSafe(expr *plan.Expr, table *plan.TableDef, rawKey bool) bool {
	if expr == nil || table == nil || expr.GetF() == nil || expr.GetF().Func == nil {
		return false
	}
	fn := expr.GetF()
	name := fn.Func.ObjName
	var arity int
	switch name {
	case "=", "<", "<=", ">", ">=", "prefix_eq":
		arity = 2
	case "between", "prefix_between":
		arity = 3
	default:
		return false
	}
	if len(fn.Args) != arity || fn.Args[0] == nil || fn.Args[0].GetCol() == nil {
		return false
	}
	colDef := candidateColumnDefinition(fn.Args[0], table)
	if colDef == nil {
		return false
	}
	column := colDef.Typ
	kind := types.T(column.Id)
	bytesDomain := kind == types.T_varchar || kind == types.T_varbinary
	switch kind {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_datetime, types.T_timestamp, types.T_decimal64, types.T_decimal128,
		types.T_varchar, types.T_varbinary:
	default:
		return false
	}
	if types.IsUnicodeCollation(uint8(column.Charset)) || column.PadSpace ||
		!bytesDomain && (name == "prefix_eq" || name == "prefix_between") {
		return false
	}
	columnType := types.New(kind, column.Width, column.Scale)
	columnType.Charset = uint8(column.Charset)
	for _, bound := range fn.Args[1:] {
		if bound == nil || bound.GetFold() == nil || bound.GetFold().Data == nil ||
			(len(bound.GetFold().Data) != 0 && !bound.GetFold().IsConst) || bound.Typ.PadSpace ||
			types.IsUnicodeCollation(uint8(bound.Typ.Charset)) || types.T(bound.Typ.Id) != kind {
			return false
		}
		value := bound.GetFold().Data
		if size := kind.FixedLength(); size > 0 && len(value) != size {
			return false
		}
		if rawKey {
			valueType := types.New(types.T(bound.Typ.Id), bound.Typ.Width, bound.Typ.Scale)
			valueType.Charset = uint8(bound.Typ.Charset)
			if !keycodec.SupportsExactRawRuntimeFilterPair(columnType, valueType) {
				return false
			}
		}
	}
	return true
}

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

// ConstructInExpr builds `colName IN (<colVec>)`.
//
// The payload is published ordered and flagged, because zone-map pruning
// binary-searches it (ZM.AnyIn) and drops blocks that hold matching rows when the
// order is wrong -- and because colexec refuses to prune on a payload whose order
// it cannot establish, so an unflagged one silently loses block filtering.
//
// The caller's vector is never modified. Callers pass vectors they use
// positionally elsewhere: disttae's transfer pairs searchPKColumn with
// searchEntryPos and searchBatPos by index, so sorting it in place would
// mis-associate rows. Normalising a private copy costs one clone per scan, not
// per block.
//
// Errors are returned rather than swallowed. Publishing a filter built from a
// payload that failed to encode would prune against garbage, and silently
// skipping normalisation would cost pruning with no signal that anything went
// wrong.
func ConstructInExpr(
	ctx context.Context,
	colName string,
	colVec *vector.Vector,
) (*plan.Expr, error) {
	data, err := colVec.MarshalBinary()
	if err != nil {
		return nil, err
	}
	length := colVec.Length()
	if !colVec.GetSorted() && length > 1 {
		if data, length, err = normalizeInPayload(data); err != nil {
			return nil, err
		}
	}
	colExpr := NewColumnExpr(0, colVec.GetType().PlanType(), colName)
	return sqlutil.MakeInExpr(
		ctx,
		colExpr,
		int32(length),
		data,
		false,
	), nil
}

var (
	// ErrInExprSingleKeyTooLarge reports that a single key exceeds the caller's
	// bounded IN-expression payload limit, before any vector clone or marshal.
	ErrInExprSingleKeyTooLarge = moerr.NewInvalidInputNoCtx("in expression single key exceeds maxBytes")
	// ErrInExprPayloadTooLarge reports that the combined IN-expression payload
	// exceeds the caller's maxBytes cap.
	ErrInExprPayloadTooLarge = moerr.NewInvalidInputNoCtx("in expression payload exceeds maxBytes")
)

// InExprHandle owns a bounded IN-expression filter and releases its pinned
// capacity reservation when Close is invoked.
type InExprHandle struct {
	Expr  *plan.Expr
	Close func()
}

// ConstructInExprAtPos builds a sorted, compact, memory-accounted IN filter
// targeting column position colPos. When maxBytes > 0 it enforces a zero-alloc
// lower-bound check before cloning and an exact PrepareMarshalBinaryTrusted cap
// before allocating the wire buffer.
func ConstructInExprAtPos(
	ctx context.Context,
	colName string,
	colPos int32,
	colVec *vector.Vector,
	mp *mpool.MPool,
	maxBytes int,
) (InExprHandle, error) {
	if colVec == nil || colVec.Length() == 0 {
		return InExprHandle{Close: func() {}}, nil
	}
	const wireHeaderLowerBound = 64
	length := colVec.Length()
	// A constant has one physical cell, regardless of its logical length.
	storedRows := length
	if colVec.IsConstNull() {
		storedRows = 0
	} else if colVec.IsConst() {
		storedRows = 1
	}
	var liveExt uint64
	if storedRows > 0 && colVec.GetType().IsVarlen() {
		varlenBytes := uint64(types.VarlenaSize)
		var totalLower uint64 = wireHeaderLowerBound
		for i := 0; i < storedRows; i++ {
			if colVec.IsNull(uint64(i)) {
				continue
			}
			ext := uint64(vector.VarlenaPayloadSize(colVec, i))
			if maxBytes > 0 && wireHeaderLowerBound+varlenBytes+ext > uint64(maxBytes) {
				return InExprHandle{}, ErrInExprSingleKeyTooLarge
			}
			liveExt += ext
			totalLower += varlenBytes + ext
		}
		if maxBytes > 0 && totalLower > uint64(maxBytes) {
			return InExprHandle{}, ErrInExprPayloadTooLarge
		}
	} else if maxBytes > 0 && storedRows > 0 {
		elemSize := uint64(colVec.GetType().TypeSize())
		if wireHeaderLowerBound+elemSize > uint64(maxBytes) {
			return InExprHandle{}, ErrInExprSingleKeyTooLarge
		}
		if wireHeaderLowerBound+uint64(storedRows)*elemSize > uint64(maxBytes) {
			return InExprHandle{}, ErrInExprPayloadTooLarge
		}
	}

	needsSort := !colVec.GetSorted() && length > 1 && !colVec.HasNull()
	bloatedVarlen := colVec.GetType().IsVarlen() && uint64(len(colVec.GetArea())) > 2*liveExt+64*1024
	src := colVec
	var owned *vector.Vector
	if needsSort || bloatedVarlen {
		cloneMP := mp
		var tempMP *mpool.MPool
		if cloneMP == nil {
			tempMP = mpool.MustNewZero()
			defer mpool.DeleteMPool(tempMP)
			cloneMP = tempMP
		}
		var err error
		owned, err = colVec.CloneWindow(0, length, cloneMP)
		if err != nil {
			return InExprHandle{}, err
		}
		defer owned.Free(cloneMP)
		if needsSort {
			if err := owned.InplaceSortAndCompact(cloneMP); err != nil {
				return InExprHandle{}, err
			}
		}
		src = owned
	}

	marshalPlan, err := src.PrepareMarshalBinaryTrusted()
	if err != nil {
		return InExprHandle{}, err
	}
	wireSize := marshalPlan.Size()
	if maxBytes > 0 && wireSize > maxBytes {
		if !src.IsConstNull() && (src.Length() == 1 || src.IsConst()) {
			return InExprHandle{}, ErrInExprSingleKeyTooLarge
		}
		return InExprHandle{}, ErrInExprPayloadTooLarge
	}

	var lease *mpool.CapacityLease
	if mp != nil && mp.IsView() && wireSize > 0 {
		lease, err = mp.ReservePinnedCapacity(uint64(wireSize))
		if err != nil {
			return InExprHandle{}, err
		}
	}
	committed := false
	defer func() {
		if !committed && lease != nil {
			lease.Release()
		}
	}()

	dst := make([]byte, wireSize)
	if _, err = marshalPlan.MarshalToBytes(dst); err != nil {
		return InExprHandle{}, err
	}
	colExpr := NewColumnExpr(int(colPos), colVec.GetType().PlanType(), colName)
	expr := sqlutil.MakeInExpr(ctx, colExpr, int32(src.Length()), dst, false)
	closeFn := func() {}
	if lease != nil {
		released := false
		closeFn = func() {
			if !released {
				released = true
				lease.Release()
			}
		}
	}
	committed = true
	return InExprHandle{Expr: expr, Close: closeFn}, nil
}

// normalizeInPayload re-encodes an IN payload in ascending order with the sorted
// flag set, so zone-map pruning can binary-search it.
//
// It decodes into its own vector rather than sorting the caller's: callers pass
// vectors they use positionally elsewhere, and reordering one in place would
// mis-associate rows against its parallel arrays.
//
// A payload carrying NULLs is returned unchanged so optional zone-map pruning
// remains conservative and the original SQL NULL semantics are retained.
func normalizeInPayload(data []byte) ([]byte, int, error) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	return normalizeInPayloadWithPool(data, mp)
}

func normalizeInPayloadWithPool(data []byte, mp *mpool.MPool) ([]byte, int, error) {
	// Decoding with a pool copies, so data is never mutated.
	owned := vector.NewVec(types.T_any.ToType(), mp)
	defer owned.Free(mp)
	if err := owned.UnmarshalBinary(data); err != nil {
		return nil, 0, err
	}
	if owned.GetNulls().Any() {
		return data, owned.Length(), nil
	}
	if err := owned.InplaceSortAndCompact(mp); err != nil {
		return nil, 0, err
	}
	// Returned directly rather than branched on: there is nothing to unwind here,
	// and the caller discards the length whenever the error is non-nil.
	sorted, err := owned.MarshalBinary()
	return sorted, owned.Length(), err
}

func getColDefByName(expr *plan.Expr, name string, colPos int32, tableDef *plan.TableDef) *plan.ColDef {
	idx := strings.Index(name, ".")
	var pos int32
	if idx >= 0 {
		subName := name[idx+1:]
		pos = tableDef.Name2ColIndex[subName]
	} else {
		pos = tableDef.Name2ColIndex[name]
	}
	logutil.DoIfDebugEnabled(func() {
		// ColPos is local to the scan (and can be a metadata-only slot),
		// while tableDef is the full relation schema. Validate the name used
		// for resolution instead of indexing this schema with ColPos.
		if int(pos) >= len(tableDef.Cols) || tableDef.Cols[pos].Name != name[strings.LastIndexByte(name, '.')+1:] {
			logutil.Error(
				"Bad-ColExpr",
				zap.String("col-name", name),
				zap.Int32("scan-col-pos", colPos),
				zap.Int32("relation-col-pos", pos),
				zap.String("col-expr", sqlutil.FormatExpr(expr, sqlutil.FormatOption{})),
			)
		}
	})
	return tableDef.Cols[pos]
}

func compPkCol(colName string, pkName string) bool {
	dotIdx := strings.Index(colName, ".")
	colName = colName[dotIdx+1:]
	return colName == pkName
}

// normalizeSortKeyDecimalBounds converts scalar constants to the column's
// persisted scale. A round trip proves that no SQL value was rounded,
// truncated or overflowed. Otherwise the caller must use residual SQL
// evaluation instead of risking false-negative sort-key pruning.
func normalizeSortKeyDecimalBounds(columnType types.Type, valueExprs []*plan.Expr, values [][]byte) ([][]byte, bool) {
	if !columnType.Oid.IsDecimal() {
		return values, true
	}
	if len(valueExprs) != len(values) {
		return nil, false
	}
	normalized := make([][]byte, len(values))
	copy(normalized, values)
	for i, valueExpr := range valueExprs {
		if valueExpr == nil || types.T(valueExpr.Typ.Id) != columnType.Oid {
			return nil, false
		}
		if values[i] == nil {
			continue
		}
		if len(values[i]) != columnType.Oid.FixedLength() {
			return nil, false
		}
		delta := columnType.Scale - valueExpr.Typ.Scale
		if delta == 0 {
			continue
		}
		switch columnType.Oid {
		case types.T_decimal64:
			value := types.DecodeDecimal64(values[i])
			scaled, err := value.Scale(delta)
			if err != nil {
				return nil, false
			}
			roundTrip, err := scaled.Scale(-delta)
			if err != nil || roundTrip.Compare(value) != 0 {
				return nil, false
			}
			normalized[i] = types.EncodeDecimal64(&scaled)
		case types.T_decimal128:
			value := types.DecodeDecimal128(values[i])
			scaled, err := value.Scale(delta)
			if err != nil {
				return nil, false
			}
			roundTrip, err := scaled.Scale(-delta)
			if err != nil || roundTrip.Compare(value) != 0 {
				return nil, false
			}
			normalized[i] = types.EncodeDecimal128(&scaled)
		case types.T_decimal256:
			value := types.DecodeDecimal256(values[i])
			scaled, err := value.Scale(delta)
			if err != nil {
				return nil, false
			}
			roundTrip, err := scaled.Scale(-delta)
			if err != nil || roundTrip.Compare(value) != 0 {
				return nil, false
			}
			normalized[i] = types.EncodeDecimal256(&scaled)
		default:
			return nil, false
		}
	}
	return normalized, true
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

	logutil.DoIfDebugEnabled(func() {
		if colName == "" {
			logutil.Error(
				"Bad-ColExpr",
				zap.String("col-name", colName),
				zap.String("pk-name", pkName),
				zap.String("col-expr", sqlutil.FormatExpr(expr, sqlutil.FormatOption{})),
			)
		}
	})
	if !compPkCol(colName, pkName) {
		return false, 0, nil
	}

	var (
		colPos int32
		idx    = strings.Index(colName, ".")
	)
	if idx == -1 {
		colPos = tblDef.Name2ColIndex[colName]
	} else {
		colPos = tblDef.Name2ColIndex[colName[idx+1:]]
	}

	logutil.DoIfDebugEnabled(func() {
		if colPos != col.Col.ColPos {
			logutil.Error(
				"Bad-ColExpr",
				zap.String("col-name", colName),
				zap.Int32("col-actual-pos", col.Col.ColPos),
				zap.Int32("col-expected-pos", colPos),
				zap.String("col-expr", sqlutil.FormatExpr(expr, sqlutil.FormatOption{})),
			)
		}
	})

	columnType := types.New(types.T(tblDef.Cols[colPos].Typ.Id), tblDef.Cols[colPos].Typ.Width, tblDef.Cols[colPos].Typ.Scale)
	if isVec {
		if columnType.Oid.IsDecimal() {
			// MakeInExpr labels the argument with the column type, while the
			// serialized vector carries its own type and scale. Inspect only the
			// decoded metadata; filter construction owns NULL removal and sorting.
			vec, err := decodePKInVector(val)
			if err != nil {
				return false, 0, nil
			}
			defer vec.Free(nil)
			if vec.GetType().Oid != columnType.Oid || vec.GetType().Scale != columnType.Scale {
				return false, 0, nil
			}
		}
		return true, columnType.Oid, [][]byte{val}
	}
	if mixedTemporalColumnAndValues(columnType.Oid, valExprs) {
		return false, 0, nil
	}
	if columnType.Oid.IsDecimal() {
		boundCount := len(vals)
		if exprImpl.F.Func.ObjName == "in_range" || exprImpl.F.Func.ObjName == "prefix_in_range" {
			// The third argument is the open/closed range marker, not a decimal
			// bound. Keep it out of type and scale validation.
			boundCount = 2
		}
		if len(valExprs) < boundCount || len(vals) < boundCount {
			return false, 0, nil
		}
		normalized, normalizedOK := normalizeSortKeyDecimalBounds(columnType, valExprs[:boundCount], vals[:boundCount])
		if !normalizedOK {
			return false, 0, nil
		}
		copy(vals[:boundCount], normalized)
	}
	return true, columnType.Oid, vals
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
			logutil.Warnf("const folded val expr is not a fold expr: %s\n", sqlutil.FormatExpr(exprs[idx], sqlutil.FormatOption{}))
			return nil, false
		}
	}

	return vals, true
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

		logutil.Warnf("const folded val expr is not a vec expr: %s\n", sqlutil.FormatExpr(valExpr, sqlutil.FormatOption{}))
		return nil, nil, false
	}

	return colExpr, exprImpl.Vec.Data, ok
}

func MakeColExprForTest(idx int32, typ types.T, colName ...string) *plan.Expr {
	schema := []string{"a", "b", "c", "d"}
	var name = schema[idx]
	if len(colName) > 0 {
		name = colName[0]
	}

	containerType := typ.ToType()
	exprType := containerType.PlanType()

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
		argTypes[i] = types.MustTypeFromPlan(arg.Typ)
	}

	finfo, err := function.GetFunctionByName(context.TODO(), name, argTypes)
	if err != nil {
		panic(err)
	}

	retTyp := finfo.GetReturnType()

	return &plan.Expr{
		Typ: retTyp.PlanType(),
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
	vec := vector.NewVec(oid.ToType(), mp)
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
						Typ: vec.GetType().PlanType(),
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
