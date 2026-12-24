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
	"strings"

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
