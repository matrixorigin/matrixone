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

package colexec

import (
	"encoding/hex"
	"strconv"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// ValidateDedupAction rejects plans from the removed grouped ODKU path before
// either side starts producing data. Ordered updates have a single action owner.
func ValidateDedupAction(action plan.Node_OnDuplicateAction) error {
	switch action {
	case plan.Node_FAIL, plan.Node_IGNORE:
		return nil
	case plan.Node_UPDATE:
		return moerr.NewNotSupportedNoCtx("ODKU requires the ordered action operator")
	default:
		return moerr.NewInternalErrorNoCtx("invalid dedup action")
	}
}

// MayMatchBothZeroSigns checks a normalized constraint key. For packed
// keys a payload hit only causes an extra physical comparison.
func MayMatchBothZeroSigns(v *vector.Vector, row int) bool {
	switch v.GetType().Oid {
	case types.T_float32:
		return vector.GetFixedAtNoTypeCheck[float32](v, row) == 0
	case types.T_float64:
		return vector.GetFixedAtNoTypeCheck[float64](v, row) == 0
	case types.T_varchar, types.T_varbinary:
		return types.MayContainConstraintZero(v.GetBytesAt(row))
	default:
		return false
	}
}

// FormatDedupKey formats a duplicate key from the expression vector used by a
// DEDUP join. FLOAT/DOUBLE primary-key identity expressions are serial(...)
// encodings, so decode those bytes with the original column types instead of
// leaking the binary identity key into the user-facing duplicate-entry error.
func FormatDedupKey(vec *vector.Vector, row int, colTypes []plan.Type) (string, error) {
	if len(colTypes) == 1 {
		originalType := types.T(colTypes[0].Id)
		// A collation weight is binary and cannot be decoded into the original
		// spelling. Never put its raw bytes into a text protocol diagnostic.
		if (originalType == types.T_varchar || originalType == types.T_char) && vec.GetType().Oid == types.T_varbinary {
			return "0x" + hex.EncodeToString(vec.GetBytesAt(row)), nil
		}
		if (originalType == types.T_float32 || originalType == types.T_float64) &&
			(vec.GetType().Oid == types.T_varchar || vec.GetType().Oid == types.T_varbinary) {
			items, err := types.StringifyTuple(vec.GetBytesAt(row), colTypes)
			if err != nil {
				return "", err
			}
			return items[0], nil
		}

		return vec.RowToString(row), nil
	}

	items, err := types.StringifyTuple(vec.GetBytesAt(row), colTypes)
	if err != nil {
		return "", err
	}
	return "(" + strings.Join(items, ",") + ")", nil
}

// RecordDuplicateWarning never alters a row's IGNORE disposition. The batch
// counts even a key which is missing or cannot be formatted.
func RecordDuplicateWarning(warnings *process.WarningDiagnosticBatch, vec *vector.Vector, row int, name string, colTypes []plan.Type, ordinal ...uint64) {
	if warnings == nil {
		return
	}
	warnings.AddConstraintWarning(moerr.ER_DUP_ENTRY, func() (string, bool) {
		key, err := formatDedupWarningKey(vec, row, name, colTypes)
		if err != nil {
			return "", false
		}
		return moerr.NewDuplicateEntryNoCtx(key, name).Error(), true
	}, ordinal...)
}

func formatDedupWarningKey(vec *vector.Vector, row int, name string, colTypes []plan.Type) (key string, err error) {
	defer func() {
		if recover() != nil {
			key = ""
			err = moerr.NewInternalErrorNoCtx("cannot format duplicate key")
		}
	}()
	if vec == nil || row < 0 || row >= vec.Length() || len(colTypes) == 0 || name == "" {
		return "", moerr.NewInternalErrorNoCtx("missing duplicate key metadata")
	}
	if len(colTypes) == 1 && name == catalog.IndexTableIndexColName && vec.GetType().Oid == types.T_varchar {
		t, _, schema, err := types.DecodeTuple(vec.GetBytesAt(row))
		if err == nil && len(schema) > 1 {
			return t.ErrString(make([]int32, len(schema))), nil
		}
	}
	if len(colTypes) == 1 && types.T(colTypes[0].Id) == types.T_enum {
		switch vec.GetType().Oid {
		case types.T_enum:
			return formatDedupEnum(vector.GetFixedAtNoTypeCheck[types.Enum](vec, row), colTypes[0]), nil
		case types.T_uint16:
			return formatDedupEnum(types.Enum(vector.GetFixedAtNoTypeCheck[uint16](vec, row)), colTypes[0]), nil
		}
	}
	if len(colTypes) > 1 {
		return formatDedupWarningTuple(vec.GetBytesAt(row), colTypes)
	}
	return FormatDedupKey(vec, row, colTypes)
}

// WarningRowOrdinal reads a retained statement ordinal, independent of batch splits.
func WarningRowOrdinal(bat *batch.Batch, row int, ordinalCol int32) []uint64 {
	if ordinalCol <= 0 || bat == nil || int(ordinalCol) > len(bat.Vecs) {
		return nil
	}
	vec := bat.Vecs[ordinalCol-1]
	if vec == nil || vec.GetType().Oid != types.T_int64 || row < 0 || row >= vec.Length() || vec.IsNull(uint64(row)) {
		return nil
	}
	return []uint64{uint64(vector.GetFixedAtNoTypeCheck[int64](vec, row))}
}

// RecordDuplicateWarningForBatch reads display values from the rejected row.
// Only column references, known key wrappers and immutable literals are
// inspected. If available, an already evaluated key is a formatting fallback.
func RecordDuplicateWarningForBatch(warnings *process.WarningDiagnosticBatch, bat *batch.Batch, row int, keyExprs []*plan.Expr, name string, colTypes []plan.Type, evaluated ...*vector.Vector) {
	RecordOrderedDuplicateWarningForBatch(warnings, bat, row, 0, keyExprs, name, colTypes, evaluated...)
}

func RecordOrderedDuplicateWarningForBatch(warnings *process.WarningDiagnosticBatch, bat *batch.Batch, row int, ordinalCol int32, keyExprs []*plan.Expr, name string, colTypes []plan.Type, evaluated ...*vector.Vector) {
	if warnings == nil {
		return
	}
	warnings.AddConstraintWarning(moerr.ER_DUP_ENTRY, func() (message string, ok bool) {
		defer func() {
			if recover() != nil {
				message = ""
				ok = false
			}
		}()
		if len(colTypes) == 0 || name == "" {
			return "", false
		}
		var key string
		var valid bool
		if len(keyExprs) == 1 {
			key, valid = formatDedupWarningExpr(bat, row, keyExprs[0], name, colTypes)
		}
		if !valid && len(evaluated) == 1 {
			var err error
			key, err = formatDedupWarningKey(evaluated[0], row, name, colTypes)
			valid = err == nil
		}
		if !valid {
			return "", false
		}
		return moerr.NewDuplicateEntryNoCtx(key, name).Error(), true
	}, WarningRowOrdinal(bat, row, ordinalCol)...)
}

func formatDedupWarningExpr(bat *batch.Batch, row int, expr *plan.Expr, name string, colTypes []plan.Type) (string, bool) {
	if expr == nil || len(colTypes) == 0 {
		return "", false
	}
	if raw := function.SerializedFloatColumn(expr); raw != nil {
		expr = raw
	}
	if raw := function.ConstraintKeyInput(expr); raw != nil {
		return formatDedupWarningExpr(bat, row, raw, name, colTypes)
	}
	// Comparison-key wrappers deliberately discard display information.
	// Follow the original column without re-evaluating the expression.
	if f := expr.GetF(); f != nil && f.Func != nil && len(f.Args) > 0 {
		id, _ := function.DecodeOverloadID(f.Func.Obj)
		switch id {
		case function.UNICODE_CI_KEY, function.COLLATION_UTF8_BIN_KEY, function.ENUM_GENERAL_CI_KEY, function.SUBSTRING, function.LEFT, function.INDEX_BINARY_PREFIX, function.CAST:
			return formatDedupWarningExpr(bat, row, f.Args[0], name, colTypes)
		}
	}
	if col := expr.GetCol(); col != nil {
		if bat == nil || col.ColPos < 0 || int(col.ColPos) >= len(bat.Vecs) {
			return "", false
		}
		if len(colTypes) == 1 && types.T(expr.Typ.Id) == types.T_enum {
			colTypes = []plan.Type{expr.Typ}
		}
		key, err := formatDedupWarningKey(bat.Vecs[col.ColPos], row, name, colTypes)
		return key, err == nil
	}
	if literal := expr.GetLit(); literal != nil && !literal.Isnull {
		// Constant-folded packed keys still carry the original tuple bytes.
		if len(colTypes) > 1 {
			key, err := formatDedupWarningTuple([]byte(literal.GetSval()), colTypes)
			return key, err == nil
		}
		switch value := literal.Value.(type) {
		case *plan.Literal_Sval:
			if (types.T(colTypes[0].Id) == types.T_char || types.T(colTypes[0].Id) == types.T_varchar) && types.T(expr.Typ.Id) == types.T_varbinary {
				return "0x" + hex.EncodeToString([]byte(value.Sval)), true
			}
			return value.Sval, true
		case *plan.Literal_Bval:
			return strconv.FormatBool(value.Bval), true
		case *plan.Literal_Fval:
			return strconv.FormatFloat(float64(value.Fval), 'g', -1, 32), true
		case *plan.Literal_Dval:
			return strconv.FormatFloat(value.Dval, 'g', -1, 64), true
		case *plan.Literal_Decimal64Val:
			return types.Decimal64(value.Decimal64Val.A).Format(expr.Typ.Scale), true
		case *plan.Literal_Decimal128Val:
			return (types.Decimal128{B0_63: uint64(value.Decimal128Val.A), B64_127: uint64(value.Decimal128Val.B)}).Format(expr.Typ.Scale), true
		case *plan.Literal_Dateval:
			return types.Date(value.Dateval).String(), true
		case *plan.Literal_Datetimeval:
			return types.Datetime(value.Datetimeval).String2(expr.Typ.Scale), true
		case *plan.Literal_Timestampval:
			return types.Timestamp(value.Timestampval).String2(time.Local, expr.Typ.Scale), true
		case *plan.Literal_Timeval:
			return types.Time(value.Timeval).String2(expr.Typ.Scale), true
		case *plan.Literal_EnumVal:
			return formatDedupEnum(types.Enum(value.EnumVal), expr.Typ), true
		case *plan.Literal_I8Val:
			return strconv.FormatInt(int64(value.I8Val), 10), true
		case *plan.Literal_I16Val:
			return strconv.FormatInt(int64(value.I16Val), 10), true
		case *plan.Literal_I32Val:
			return strconv.FormatInt(int64(value.I32Val), 10), true
		case *plan.Literal_I64Val:
			return strconv.FormatInt(value.I64Val, 10), true
		case *plan.Literal_U8Val:
			return strconv.FormatUint(uint64(value.U8Val), 10), true
		case *plan.Literal_U16Val:
			if types.T(colTypes[0].Id) == types.T_enum {
				return formatDedupEnum(types.Enum(value.U16Val), colTypes[0]), true
			}
			return strconv.FormatUint(uint64(value.U16Val), 10), true
		case *plan.Literal_U32Val:
			return strconv.FormatUint(uint64(value.U32Val), 10), true
		case *plan.Literal_U64Val:
			return strconv.FormatUint(value.U64Val, 10), true
		}
	}
	if f := expr.GetF(); f != nil && f.Func != nil {
		id, _ := function.DecodeOverloadID(f.Func.Obj)
		if (id == function.SERIAL || id == function.SERIAL_FULL) && len(f.Args) == len(colTypes) && len(colTypes) > 1 {
			items := make([]string, len(colTypes))
			for i, arg := range f.Args {
				item, ok := formatDedupWarningExpr(bat, row, arg, name, colTypes[i:i+1])
				if !ok {
					return "", false
				}
				items[i] = item
			}
			return "(" + strings.Join(items, ",") + ")", true
		}
	}
	return "", false
}

func formatDedupEnum(ordinal types.Enum, typ plan.Type) string {
	members, err := types.DecodeEnumMembers(typ.Enumvalues, typ.EnumEncoding)
	if err == nil {
		if display, err := members.Value(ordinal); err == nil {
			return display
		}
	}
	return ordinal.String()
}

func formatDedupWarningTuple(raw []byte, colTypes []plan.Type) (string, error) {
	items, err := types.StringifyTuple(raw, colTypes)
	if err != nil {
		return "", err
	}
	for i, typ := range colTypes {
		if types.T(typ.Id) == types.T_enum {
			if ordinal, err := strconv.ParseUint(items[i], 10, 16); err == nil {
				items[i] = formatDedupEnum(types.Enum(ordinal), typ)
			}
		}
	}
	return "(" + strings.Join(items, ",") + ")", nil
}
