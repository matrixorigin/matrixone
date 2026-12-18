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

package readutil

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
)

func (mixin *withFilterMixin) bindSparseProjection() *objectio.SparseDataProjection {
	if mixin.tableDef.TableType != catalog.SystemOrdinaryRel {
		return nil
	}

	var omitted map[uint16]types.T
	for _, col := range mixin.tableDef.Cols {
		typ := types.T(col.Typ.Id)
		if col.Hidden || col.Seqnum >= objectio.SEQNUM_UPPER {
			continue
		}
		var elementBytes int64
		switch typ {
		case types.T_array_float32:
			elementBytes = 4
		case types.T_array_float64:
			elementBytes = 8
		default:
			continue
		}
		if int64(col.Typ.Width)*elementBytes < 4<<10 {
			continue
		}
		if omitted == nil {
			omitted = make(map[uint16]types.T)
		}
		omitted[uint16(col.Seqnum)] = typ
	}
	if len(omitted) == 0 {
		return nil
	}

	projected := make(map[uint16]types.T, len(mixin.columns.seqnums)+len(mixin.filterState.seqnums))
	for i, seq := range mixin.columns.seqnums {
		if seq == objectio.SEQNUM_ROWID {
			continue
		}
		typ := mixin.columns.colTypes[i].Oid
		if seq >= objectio.SEQNUM_UPPER || typ.IsArrayRelate() {
			return nil
		}
		projected[seq] = typ
	}
	if len(projected) == 0 {
		return nil
	}

	filter := &mixin.filterState
	if filter.filter.Valid {
		if len(filter.seqnums) == 0 || len(filter.seqnums) != len(filter.colTypes) {
			return nil
		}
		for i, seq := range filter.seqnums {
			typ := filter.colTypes[i].Oid
			if seq >= objectio.SEQNUM_UPPER || typ.IsArrayRelate() {
				return nil
			}
			projected[seq] = typ
		}
	}

	return &objectio.SparseDataProjection{ReadColumns: projected, OmittedVectors: omitted}
}

// Only Next receives this context, and the sources inspect it at prefetch
// batch boundaries. No projection state is stored in a source or shared plan.
type sparsePrefetch struct {
	context.Context
	projection *objectio.SparseDataProjection
}

// SparseDataPrefetch checks only cached metadata. On a miss, queue metadata
// instead of fetching the entire candidate or blocking Next on storage.
func SparseDataPrefetch(ctx context.Context, info *objectio.BlockInfo) (skipWhole, needMeta bool) {
	hint, ok := ctx.(sparsePrefetch)
	if !ok || !hint.projection.EligibleBlock(info) {
		return false, false
	}
	sparse, hit := hint.projection.CachedSparse(ctx, info.MetaLocation())
	return sparse || !hit, !hit
}
