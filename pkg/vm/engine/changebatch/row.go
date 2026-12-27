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

package changebatch

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// ReadRow writes owned values into dst. A nil projection reads the first
// len(dst) columns. Otherwise dst[i] comes from src[i]. Choose the vector
// before decoding it, since omitted generated columns can have unsupported
// types. Discard the contents of dst on error.
func ReadRow(ctx context.Context, bat *batch.Batch, offset int, dst []any, src []int) error {
	if len(dst) == 0 {
		return nil
	}
	if bat == nil {
		return moerr.NewInternalError(ctx, "batch is nil")
	}
	if offset < 0 {
		return moerr.NewInternalErrorf(ctx, "negative batch row index %d", offset)
	}
	if src == nil {
		if len(dst) > len(bat.Vecs) {
			return moerr.NewInternalErrorf(ctx, "row length %d exceeds batch vector count %d", len(dst), len(bat.Vecs))
		}
	} else if len(dst) > len(src) {
		return moerr.NewInternalErrorf(ctx, "projected row length %d exceeds source column mapping %d", len(dst), len(src))
	}
	for i := range dst {
		col := i
		if src != nil {
			col = src[i]
			if col < 0 || col >= len(bat.Vecs) {
				return moerr.NewInternalErrorf(ctx, "projected column index %d out of range for batch with %d vectors", col, len(bat.Vecs))
			}
		}
		v := bat.Vecs[col]
		if v == nil {
			return moerr.NewInternalErrorf(ctx, "batch vector %d is nil", col)
		}
		row := offset
		if v.IsConst() {
			if v.IsConstNull() {
				dst[i] = nil
				continue
			}
			row = 0
		} else if row >= v.Length() {
			// ChangesHandle ends both inserts and tombstones with commit-ts.
			// ValidateKeys also admits one flat transaction timestamp for
			// the whole commit. Never broadcast a short data column.
			commitTS := col == len(bat.Vecs)-1 && v.GetType().Oid == types.T_TS
			if !commitTS || v.Length() != 1 || v.HasNull() || (bat.RowCount() > 0 && row >= bat.RowCount()) {
				return moerr.NewInternalErrorf(ctx, "row %d out of range for batch vector %d of length %d", row, col, v.Length())
			}
			row = 0
		}
		if !vector.SupportsAny(v.GetType().Oid) {
			return moerr.NewInternalErrorf(ctx, "batch vector %d has unsupported type %d", col, v.GetType().Oid)
		}
		dst[i] = vector.ExportValue(v, row)
	}
	return nil
}
