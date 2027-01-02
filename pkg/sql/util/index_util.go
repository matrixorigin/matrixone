// Copyright 2021 Matrix Origin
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

package util

import (
	"context"
	"strings"

	"github.com/cespare/xxhash/v2"
	"github.com/google/uuid"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	DefaultPackerSize = 4096
)

type PackerList struct {
	ps []*types.Packer
}

func (list *PackerList) Free() {
	for _, p := range list.ps {
		if p != nil {
			p.Close()
		}
	}
	list.ps = nil
}

func (list *PackerList) Reset() {
	for _, p := range list.ps {
		p.Reset()
	}
}

func (list *PackerList) ResetN(n int) {
	for i := 0; i < n; i++ {
		list.ps[i].Reset()
	}
}

func (list *PackerList) PackerCount() int {
	return len(list.ps)
}

func BuildIndexTableName(ctx context.Context, unique bool) (string, error) {
	var name string
	if unique {
		name = catalog.UniqueIndexTableNamePrefix
	} else {
		name = catalog.SecondaryIndexTableNamePrefix
	}
	id, err := uuid.NewV7()
	if err != nil {
		return "", moerr.NewInternalError(ctx, "newuuid failed")
	}
	name += id.String()
	return name, nil
}

// IsIndexTableName checks if the given table name is an index table name with a valid UUID.
func IsIndexTableName(tableName string) bool {
	if catalog.IsUniqueIndexTable(tableName) {
		// Strip the prefix and check if the remaining part is a valid UUID
		uuidPart := strings.TrimPrefix(tableName, catalog.UniqueIndexTableNamePrefix)
		_, err := uuid.Parse(uuidPart)
		return err == nil
	} else if catalog.IsSecondaryIndexTable(tableName) {
		// Strip the prefix and check if the remaining part is a valid UUID
		uuidPart := strings.TrimPrefix(tableName, catalog.SecondaryIndexTableNamePrefix)
		_, err := uuid.Parse(uuidPart)
		return err == nil
	}
	return false // Not an index table name
}

// BuildIndexBatch writes the index key, owner and optional old index RowID.
// Only a compound secondary index encodes NULL parts instead of dropping rows.
func BuildIndexBatch(
	input, output *batch.Batch, columns []int32, pkPos int,
	packers *PackerList, unique bool, proc *process.Process,
) error {
	if len(columns) == 0 {
		return moerr.NewInternalError(proc.Ctx, "missing index key columns")
	}
	key := input.Vecs[columns[0]]
	var removed *nulls.Nulls
	src := [3]*vector.Vector{key, input.Vecs[pkPos]}
	if len(output.Vecs) == 3 {
		src[2] = input.Vecs[len(input.Vecs)-1]
	}
	start := 0
	if len(columns) == 1 {
		removed = key.GetNulls()
		if key.IsConstNull() {
			// A constant NULL has no per-row bitmap.
			output.SetRowCount(0)
			return nil
		}
	} else {
		parts := make([]*vector.Vector, len(columns))
		for i, pos := range columns {
			parts[i] = input.Vecs[pos]
			if unique && parts[i].IsConstNull() {
				output.SetRowCount(0)
				return nil
			}
		}
		if unique {
			removed = new(nulls.Nulls)
		}
		if err := serializeIndex(parts, output.Vecs[0], proc, packers, removed); err != nil {
			return err
		}
		// Serialization already emitted the surviving keys.
		start = 1
	}
	if err := compactIndexColumns(src[start:len(output.Vecs)], output.Vecs[start:], removed, proc); err != nil {
		return err
	}
	rows := output.Vecs[0].Length()
	for _, v := range output.Vecs[1:] {
		if v.Length() != rows {
			return moerr.NewInternalError(proc.Ctx, "misaligned index batch")
		}
	}
	output.SetRowCount(rows)
	return nil
}

// Apply one selection to every column. Union appends into the caller's
// vectors and preserves physical values, including the sign of zero.
func compactIndexColumns(src, dst []*vector.Vector, removed *nulls.Nulls, proc *process.Process) error {
	if removed.IsEmpty() {
		for i, v := range src {
			if err := dst[i].UnionBatch(v, 0, v.Length(), nil, proc.Mp()); err != nil {
				return err
			}
		}
		return nil
	}
	sels := vector.GetSels()
	for i := 0; i < src[0].Length(); i++ {
		if !removed.Contains(uint64(i)) {
			sels = append(sels, int64(i))
		}
	}
	defer vector.PutSels(sels)
	for i, v := range src {
		if err := dst[i].Union(v, sels, proc.Mp()); err != nil {
			return err
		}
	}
	return nil
}

func (list *PackerList) prepare(n int, size uint64) {
	if n > len(list.ps) {
		list.Free()
		list.ps = types.NewPackerArrayWithSize(n, size)
	}
}

// A nil removal bitmap keeps each NULL in the tuple. Unique indexes
// instead collect rows to omit from both the key and its owner columns.
func (list *PackerList) pack(vs []*vector.Vector, removed *nulls.Nulls) error {
	n := vs[0].Length()
	for _, v := range vs {
		if v.Length() != n {
			return moerr.NewInternalErrorNoCtx("misaligned tuple columns")
		}
		if !v.IsConstNull() && !function.SerialTypeSupported(v.GetType().Oid) {
			return moerr.NewInternalErrorNoCtxf("unsupported tuple column type %s", v.GetType())
		}
		function.SerialHelper(v, removed, list.ps, removed == nil)
	}
	return nil
}

func serializeIndex(
	vs []*vector.Vector, vec *vector.Vector, proc *process.Process,
	packers *PackerList, removed *nulls.Nulls,
) error {
	n := vs[0].Length()
	packers.prepare(n, DefaultPackerSize)
	defer packers.ResetN(n)
	if err := packers.pack(vs, removed); err != nil {
		return err
	}
	count := n - removed.Count()
	if count == 0 {
		return nil
	}
	if err := vec.PreExtend(count, proc.Mp()); err != nil {
		return err
	}
	for i, p := range packers.ps[:n] {
		if removed.Contains(uint64(i)) {
			continue
		}
		if err := vector.AppendBytes(vec, p.GetBuf(), false, proc.Mp()); err != nil {
			return err
		}
	}
	return nil
}

func XXHashVectors(vs []*vector.Vector,
	proc *process.Process,
	packers *PackerList,
	hashCode []uint64) ([]uint64, int, error) {
	if len(vs) == 0 {
		return nil, 0, nil
	}

	// extend the hashCode slice if necessary
	rowCount := vs[0].Length()
	if rowCount > len(hashCode) {
		hashCode = make([]uint64, rowCount)
	} else {
		hashCode = hashCode[:rowCount]
	}

	packers.prepare(rowCount, 512)
	defer packers.ResetN(rowCount)
	if err := packers.pack(vs, nil); err != nil {
		return nil, 0, err
	}
	for i := 0; i < rowCount; i++ {
		hashCode[i] = xxhash.Sum64(packers.ps[i].GetBuf())
	}

	return hashCode, rowCount, nil
}
