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
		serialize := serialWithoutCompacted
		if unique {
			serialize = serialWithCompacted
		}
		var err error
		removed, err = serialize(parts, output.Vecs[0], proc, packers, DefaultPackerSize)
		if err != nil {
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

// Unique indexes omit a row if any key part is NULL.
func serialWithCompacted(
	vs []*vector.Vector,
	vec *vector.Vector,
	proc *process.Process,
	packers *PackerList,
	packerSize uint64,
) (*nulls.Nulls, error) {
	// resolve vs
	length := vs[0].Length()
	val := make([][]byte, 0, length)
	if length > cap(packers.ps) {
		packers.Free()
		packers.ps = types.NewPackerArrayWithSize(length, packerSize)
	}
	defer func() {
		for i := 0; i < length; i++ {
			packers.ps[i].Reset()
		}
	}()
	bitMap := new(nulls.Nulls)

	ps := packers.ps
	for _, v := range vs {
		vNull := v.GetNulls()
		hasNull := v.HasNull()
		switch v.GetType().Oid {
		case types.T_bool:
			s := vector.MustFixedColNoTypeCheck[bool](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeBool(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeBool(b)
				}
			}
		case types.T_bit:
			s := vector.MustFixedColNoTypeCheck[uint64](v)
			for i, b := range s {
				if nulls.Contains(v.GetNulls(), uint64(i)) {
					nulls.Add(bitMap, uint64(i))
				} else {
					ps[i].EncodeUint64(b)
				}
			}
		case types.T_int8:
			s := vector.MustFixedColNoTypeCheck[int8](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeInt8(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeInt8(b)
				}
			}
		case types.T_int16:
			s := vector.MustFixedColNoTypeCheck[int16](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeInt16(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeInt16(b)
				}
			}
		case types.T_int32:
			s := vector.MustFixedColNoTypeCheck[int32](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeInt32(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeInt32(b)
				}
			}
		case types.T_int64:
			s := vector.MustFixedColNoTypeCheck[int64](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeInt64(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeInt64(b)
				}
			}
		case types.T_uint8:
			s := vector.MustFixedColNoTypeCheck[uint8](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeUint8(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeUint8(b)
				}
			}
		case types.T_uint16:
			s := vector.MustFixedColNoTypeCheck[uint16](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeUint16(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeUint16(b)
				}
			}
		case types.T_uint32:
			s := vector.MustFixedColNoTypeCheck[uint32](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeUint32(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeUint32(b)
				}
			}
		case types.T_uint64:
			s := vector.MustFixedColNoTypeCheck[uint64](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeUint64(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeUint64(b)
				}
			}
		case types.T_float32:
			s := vector.MustFixedColNoTypeCheck[float32](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeFloat32(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeFloat32(b)
				}
			}
		case types.T_float64:
			s := vector.MustFixedColNoTypeCheck[float64](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeFloat64(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeFloat64(b)
				}
			}
		case types.T_date:
			s := vector.MustFixedColNoTypeCheck[types.Date](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeDate(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeDate(b)
				}
			}
		case types.T_time:
			s := vector.MustFixedColNoTypeCheck[types.Time](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeTime(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeTime(b)
				}
			}
		case types.T_datetime:
			s := vector.MustFixedColNoTypeCheck[types.Datetime](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeDatetime(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeDatetime(b)
				}
			}
		case types.T_timestamp:
			s := vector.MustFixedColNoTypeCheck[types.Timestamp](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeTimestamp(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeTimestamp(b)
				}
			}
		case types.T_enum:
			s := vector.MustFixedColNoTypeCheck[types.Enum](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeEnum(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeEnum(b)
				}
			}
		case types.T_year:
			s := vector.MustFixedColNoTypeCheck[types.MoYear](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeMoYear(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeMoYear(b)
				}
			}
		case types.T_decimal64:
			s := vector.MustFixedColNoTypeCheck[types.Decimal64](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeDecimal64(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeDecimal64(b)
				}
			}
		case types.T_decimal128:
			s := vector.MustFixedColNoTypeCheck[types.Decimal128](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeDecimal128(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeDecimal128(b)
				}
			}
		case types.T_decimal256:
			s := vector.MustFixedColNoTypeCheck[types.Decimal256](v)
			if hasNull {
				for i, b := range s {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeDecimal256(b)
					}
				}
			} else {
				for i, b := range s {
					ps[i].EncodeDecimal256(b)
				}
			}
		case types.T_json, types.T_char, types.T_varchar, types.T_binary, types.T_varbinary, types.T_blob, types.T_text,
			types.T_array_float32, types.T_array_float64, types.T_datalink:
			// NOTE 1: We will consider T_array as bytes here just like JSON, VARBINARY and BLOB.
			// If not, we need to define arrayType in types/tuple.go as arrayF32TypeCode, arrayF64TypeCode etc
			// NOTE 2: vs is []string and not []byte. vs[i] is not of form "[1,2,3]". It is binary string of []float32{1,2,3}
			// NOTE 3: This class is mainly used by PreInsertUnique which gets triggered before inserting into column having
			// Unique Key or Primary Key constraint. Vector cannot be UK or PK.
			vs, area := vector.MustVarlenaRawData(v)
			if hasNull {
				for i := range vs {
					if nulls.Contains(vNull, uint64(i)) {
						nulls.Add(bitMap, uint64(i))
					} else {
						ps[i].EncodeStringType(vs[i].GetByteSlice(area))
					}
				}
			} else {
				for i := range vs {
					ps[i].EncodeStringType(vs[i].GetByteSlice(area))
				}
			}
		}
	}

	for i := 0; i < length; i++ {
		if !nulls.Contains(bitMap, uint64(i)) {
			val = append(val, ps[i].GetBuf())
		}
	}

	err := vector.AppendBytesList(vec, val, nil, proc.Mp())

	return bitMap, err
}

// Secondary indexes retain NULL parts in the encoded tuple.
func serialWithoutCompacted(
	vs []*vector.Vector,
	vec *vector.Vector,
	proc *process.Process,
	packers *PackerList,
	packerSize uint64,
) (*nulls.Nulls, error) {
	rowCount := vs[0].Length()
	if rowCount > cap(packers.ps) {
		packers.Free()
		packers.ps = types.NewPackerArrayWithSize(rowCount, packerSize)
	}
	defer func() {
		packers.ResetN(rowCount)
	}()

	ps := packers.ps
	for _, v := range vs {
		if v.IsConstNull() {
			for i := 0; i < v.Length(); i++ {
				ps[i].EncodeNull()
			}
			continue
		}
		function.SerialHelper(v, nil, ps, true)
	}

	for i := 0; i < rowCount; i++ {
		if err := vector.AppendBytes(vec, ps[i].GetBuf(), false, proc.Mp()); err != nil {
			return nil, err
		}
	}

	return new(nulls.Nulls), nil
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

	// extend the packers slice if necessary
	if rowCount > cap(packers.ps) {
		packers.Free()
		// few hash values is longer than 512 bytes
		packers.ps = types.NewPackerArrayWithSize(rowCount, 512)
	}
	defer func() {
		packers.ResetN(rowCount)
	}()

	// pack them all.
	for _, v := range vs {
		if v.IsConstNull() {
			for i := 0; i < v.Length(); i++ {
				packers.ps[i].EncodeNull()
			}
			continue
		}
		function.SerialHelper(v, nil, packers.ps, true)
	}

	for i := 0; i < rowCount; i++ {
		hashCode[i] = xxhash.Sum64(packers.ps[i].GetBuf())
	}

	return hashCode, rowCount, nil
}
