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

package databranchutils

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// PutCountedRows inserts bounded partial counts keyed by the exact encoded
// tuple. The ordinary hashmap stores one entry per physical row, so inserting
// many identical visible rows into it can form a very long probe chain.
// Aggregate repeated keys before insertion instead. The result stores
// (encoded tuple, uint64 count); the same key may occur in multiple flushes.
func PutCountedRows(ctx context.Context, dst BranchHashmap, vecs []*vector.Vector, keyCols []int, mp *mpool.MPool) error {
	if len(keyCols) == 0 {
		return moerr.NewInvalidInputNoCtx("counted rows require a visible row key")
	}
	rowCount := -1
	for _, col := range keyCols {
		if col < 0 || col >= len(vecs) || vecs[col] == nil {
			return moerr.NewInvalidInputNoCtx("invalid counted row key column")
		}
		if rowCount < 0 {
			rowCount = vecs[col].Length()
		} else if rowCount != vecs[col].Length() {
			return moerr.NewInvalidInputNoCtx("counted row key column length mismatch")
		}
	}
	if rowCount == 0 {
		return ctx.Err()
	}
	const maxKeys = 2048
	const maxKeyBytes = 1 << 20
	counts := make(map[string]uint64)
	keyBytes := 0
	packer := types.NewPacker()
	defer packer.Close()
	flush := func() error {
		if len(counts) == 0 {
			return ctx.Err()
		}
		keys := vector.NewVec(types.T_varbinary.ToType(), mp)
		values := vector.NewVec(types.T_uint64.ToType(), mp)
		defer keys.Free(mp)
		defer values.Free(mp)
		for key, count := range counts {
			if err := vector.AppendBytes(keys, []byte(key), false, mp); err != nil {
				return err
			}
			if err := vector.AppendFixed(values, count, false, mp); err != nil {
				return err
			}
		}
		if err := dst.PutByVectorsWithContext(ctx, []*vector.Vector{keys, values}, []int{0}); err != nil {
			return err
		}
		clear(counts)
		keyBytes = 0
		return nil
	}
	for row := 0; row < rowCount; row++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		packer.Reset()
		if err := encodeRow(packer, vecs, keyCols, row); err != nil {
			return err
		}
		key := string(packer.GetBuf())
		if n, ok := counts[key]; ok {
			counts[key] = n + 1
			continue
		}
		if len(counts) >= maxKeys || (len(counts) != 0 && keyBytes+len(key) > maxKeyBytes) {
			if err := flush(); err != nil {
				return err
			}
		}
		counts[key] = 1
		keyBytes += len(key)
	}
	return flush()
}
