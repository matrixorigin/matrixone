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
		if originalType == types.T_varchar && vec.GetType().Oid == types.T_varbinary {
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
func RecordDuplicateWarning(warnings *process.WarningDiagnosticBatch, vec *vector.Vector, row int, name string, colTypes []plan.Type) {
	if warnings == nil {
		return
	}
	warnings.AddConstraintWarning(moerr.ER_DUP_ENTRY, func() (string, bool) {
		key, err := formatDedupWarningKey(vec, row, name, colTypes)
		if err != nil {
			return "", false
		}
		return moerr.NewDuplicateEntryNoCtx(key, name).Error(), true
	})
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
	return FormatDedupKey(vec, row, colTypes)
}

// RecordDuplicateWarningForBatch formats the rejected build row after the
// join's worker bitmaps are merged. Only column references, serialized key
// expressions and immutable literals are inspected; no expression is executed.
func RecordDuplicateWarningForBatch(warnings *process.WarningDiagnosticBatch, bat *batch.Batch, row int, keyExprs []*plan.Expr, name string, colTypes []plan.Type) {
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
		if len(keyExprs) != 1 || len(colTypes) == 0 || name == "" {
			return "", false
		}
		key, valid := formatDedupWarningExpr(bat, row, keyExprs[0], name, colTypes)
		if !valid {
			return "", false
		}
		return moerr.NewDuplicateEntryNoCtx(key, name).Error(), true
	})
}

func formatDedupWarningExpr(bat *batch.Batch, row int, expr *plan.Expr, name string, colTypes []plan.Type) (string, bool) {
	if expr == nil {
		return "", false
	}
	if raw := function.SerializedFloatColumn(expr); raw != nil {
		expr = raw
	}
	if raw := function.ConstraintKeyInput(expr); raw != nil {
		expr = raw
	}
	if col := expr.GetCol(); col != nil {
		if bat == nil || col.ColPos < 0 || int(col.ColPos) >= len(bat.Vecs) {
			return "", false
		}
		key, err := formatDedupWarningKey(bat.Vecs[col.ColPos], row, name, colTypes)
		return key, err == nil
	}
	if literal := expr.GetLit(); literal != nil && !literal.Isnull {
		// Constant-folded packed keys still carry the original tuple bytes.
		if len(colTypes) > 1 {
			items, err := types.StringifyTuple([]byte(literal.GetSval()), colTypes)
			if err != nil {
				return "", false
			}
			return "(" + strings.Join(items, ",") + ")", true
		}
		switch value := literal.Value.(type) {
		case *plan.Literal_Sval:
			return value.Sval, true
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
