// Copyright 2021 - 2022 Matrix Origin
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

package compare

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// CheckOrderInput verifies payload-free ANY vectors before sorting or copying
// them. MergeOrder uses declared key types, while Top derives its comparators
// from the first batch and may map spill keys back to input columns.
func CheckOrderInput(vecs []*vector.Vector, rows int, cmps []Compare, spillKeys []int32) error {
	for _, vec := range vecs {
		if vec.GetType().Oid != types.T_any {
			continue
		}
		if vec.Length() != rows {
			return moerr.NewInternalErrorNoCtxf("ANY column has %d rows, expected %d", vec.Length(), rows)
		}
		if !vec.IsNullOnlyAny() {
			return moerr.NewInternalErrorNoCtx("cannot order non-NULL ANY values")
		}
	}
	for i, cmp := range cmps {
		pos := i
		if len(spillKeys) != 0 {
			if i >= len(spillKeys) {
				return moerr.NewInternalErrorNoCtx("missing spill key for order comparator")
			}
			pos = int(spillKeys[i])
		}
		_, nullOnly := cmp.(*nullOrder)
		if pos < 0 || pos >= len(vecs) || nullOnly != (vecs[pos].GetType().Oid == types.T_any) {
			return moerr.NewInternalErrorNoCtx("ANY column changed type during sort")
		}
	}
	return nil
}

// NewOrderWithNullOnlyAny is for operators that validate each batch with
// CheckOrderInput. Generic comparisons cannot assume ANY values are NULL.
func NewOrderWithNullOnlyAny(typ types.Type, desc, nullsLast bool, collation string) Compare {
	if typ.Oid == types.T_any {
		return new(nullOrder)
	}
	return NewOrderWithCollation(typ, desc, nullsLast, collation)
}

// nullOrder is for legacy ANY columns validated by CheckOrderInput. There is
// no physical value to compare. Copy still transfers NULL and grouping bits.
type nullOrder [2]*vector.Vector

func (c *nullOrder) Set(i int, v *vector.Vector)      { c[i] = v }
func (c *nullOrder) Vector() *vector.Vector           { return c[0] }
func (*nullOrder) Compare(int, int, int64, int64) int { return 0 }
func (c *nullOrder) Copy(from, to int, src, dst int64, proc *process.Process) error {
	return c[to].Copy(c[from], dst, src, proc.Mp())
}

// New constructs the generic vector comparator used by equality and identity
// consumers. SQL ORDER BY operators must use NewOrder.
func New(typ types.Type, desc, nullsLast bool) Compare {
	return newCompareFor(typ, desc, nullsLast, false)
}

// NewOrder constructs a comparator for SQL ORDER BY. Scalar floating-point
// values use the engine's explicit ordering relation: NaNs are peers and sort
// last in both directions.
func NewOrder(typ types.Type, desc, nullsLast bool) Compare {
	return newCompareFor(typ, desc, nullsLast, true)
}

// NewOrderWithCollation applies a plan's internal order override to a copy of
// the comparison type. The vectors keep their original types and ownership.
func NewOrderWithCollation(typ types.Type, desc, nullsLast bool, collation string) Compare {
	if collation == types.OrderCollationBinary {
		typ.Charset = types.CharsetBinary
	}
	if collation == types.OrderCollationPhysicalFloat {
		switch typ.Oid {
		case types.T_float32:
			return newCompare(physicalOrder(types.Float32PhysicalCompare, desc), genericCopy[float32], nullsLast)
		case types.T_float64:
			return newCompare(physicalOrder(types.Float64PhysicalCompare, desc), genericCopy[float64], nullsLast)
		}
	}
	return NewOrder(typ, desc, nullsLast)
}

func physicalOrder[T any](cmp func(T, T) int, desc bool) func(T, T) int {
	if desc {
		return func(x, y T) int { return cmp(y, x) }
	}
	return cmp
}

func newCompareFor(typ types.Type, desc, nullsLast, sqlOrder bool) Compare {
	switch typ.Oid {
	case types.T_bool:
		if desc {
			return newCompare(types.BoolDescCompare, boolCopy[bool], nullsLast)
		}
		return newCompare(types.BoolAscCompare, boolCopy[bool], nullsLast)
	case types.T_bit:
		if desc {
			return newCompare(types.GenericDescCompare[uint64], genericCopy[uint64], nullsLast)
		}
		return newCompare(types.GenericAscCompare[uint64], genericCopy[uint64], nullsLast)
	case types.T_int8:
		if desc {
			return newCompare(types.GenericDescCompare[int8], genericCopy[int8], nullsLast)
		}
		return newCompare(types.GenericAscCompare[int8], genericCopy[int8], nullsLast)
	case types.T_int16:
		if desc {
			return newCompare(types.GenericDescCompare[int16], genericCopy[int16], nullsLast)
		}
		return newCompare(types.GenericAscCompare[int16], genericCopy[int16], nullsLast)
	case types.T_int32:
		if desc {
			return newCompare(types.GenericDescCompare[int32], genericCopy[int32], nullsLast)
		}
		return newCompare(types.GenericAscCompare[int32], genericCopy[int32], nullsLast)
	case types.T_int64:
		if desc {
			return newCompare(types.GenericDescCompare[int64], genericCopy[int64], nullsLast)
		}
		return newCompare(types.GenericAscCompare[int64], genericCopy[int64], nullsLast)
	case types.T_uint8:
		if desc {
			return newCompare(types.GenericDescCompare[uint8], genericCopy[uint8], nullsLast)
		}
		return newCompare(types.GenericAscCompare[uint8], genericCopy[uint8], nullsLast)
	case types.T_uint16:
		if desc {
			return newCompare(types.GenericDescCompare[uint16], genericCopy[uint16], nullsLast)
		}
		return newCompare(types.GenericAscCompare[uint16], genericCopy[uint16], nullsLast)
	case types.T_uint32:
		if desc {
			return newCompare(types.GenericDescCompare[uint32], genericCopy[uint32], nullsLast)
		}
		return newCompare(types.GenericAscCompare[uint32], genericCopy[uint32], nullsLast)
	case types.T_uint64:
		if desc {
			return newCompare(types.GenericDescCompare[uint64], genericCopy[uint64], nullsLast)
		}
		return newCompare(types.GenericAscCompare[uint64], genericCopy[uint64], nullsLast)
	case types.T_float32:
		if !sqlOrder {
			if desc {
				return newCompare(types.GenericDescCompare[float32], genericCopy[float32], nullsLast)
			}
			return newCompare(types.GenericAscCompare[float32], genericCopy[float32], nullsLast)
		}
		if desc {
			return newCompare(types.Float32OrderDescCompare, genericCopy[float32], nullsLast)
		}
		return newCompare(types.Float32OrderAscCompare, genericCopy[float32], nullsLast)
	case types.T_float64:
		if !sqlOrder {
			if desc {
				return newCompare(types.GenericDescCompare[float64], genericCopy[float64], nullsLast)
			}
			return newCompare(types.GenericAscCompare[float64], genericCopy[float64], nullsLast)
		}
		if desc {
			return newCompare(types.Float64OrderDescCompare, genericCopy[float64], nullsLast)
		}
		return newCompare(types.Float64OrderAscCompare, genericCopy[float64], nullsLast)
	case types.T_date:
		if desc {
			return newCompare(types.GenericDescCompare[types.Date], genericCopy[types.Date], nullsLast)
		}
		return newCompare(types.GenericAscCompare[types.Date], genericCopy[types.Date], nullsLast)
	case types.T_datetime:
		if desc {
			return newCompare(types.GenericDescCompare[types.Datetime], genericCopy[types.Datetime], nullsLast)
		}
		return newCompare(types.GenericAscCompare[types.Datetime], genericCopy[types.Datetime], nullsLast)
	case types.T_time:
		if desc {
			return newCompare(types.GenericDescCompare[types.Time], genericCopy[types.Time], nullsLast)
		}
		return newCompare(types.GenericAscCompare[types.Time], genericCopy[types.Time], nullsLast)
	case types.T_timestamp:
		if desc {
			return newCompare(types.GenericDescCompare[types.Timestamp], genericCopy[types.Timestamp], nullsLast)
		}
		return newCompare(types.GenericAscCompare[types.Timestamp], genericCopy[types.Timestamp], nullsLast)
	case types.T_decimal64:
		if desc {
			return newCompare(types.Decimal64DescCompare, decimal64Copy, nullsLast)
		}
		return newCompare(types.Decimal64AscCompare, decimal64Copy, nullsLast)
	case types.T_decimal128:
		if desc {
			return newCompare(types.Decimal128DescCompare, decimal128Copy, nullsLast)
		}
		return newCompare(types.Decimal128AscCompare, decimal128Copy, nullsLast)
	case types.T_decimal256:
		if desc {
			return newCompare(types.Decimal256DescCompare, decimal256Copy, nullsLast)
		}
		return newCompare(types.Decimal256AscCompare, decimal256Copy, nullsLast)
	case types.T_TS:
		if desc {
			return newCompare(types.TxntsDescCompare, txntsCopy, nullsLast)
		}
		return newCompare(types.TxntsAscCompare, txntsCopy, nullsLast)
	case types.T_Rowid:
		if desc {
			return newCompare(types.RowidDescCompare, rowidCopy, nullsLast)
		}
		return newCompare(types.RowidAscCompare, rowidCopy, nullsLast)
	case types.T_Blockid:
		if desc {
			return newCompare(types.BlockidDescCompare, blockidCopy, nullsLast)
		}
		return newCompare(types.BlockidAscCompare, blockidCopy, nullsLast)
	case types.T_uuid:
		if desc {
			return newCompare(types.UuidDescCompare, uuidCopy, nullsLast)
		}
		return newCompare(types.UuidAscCompare, uuidCopy, nullsLast)
	case types.T_enum:
		if desc {
			return newCompare(types.GenericDescCompare[types.Enum], genericCopy[types.Enum], nullsLast)
		}
		return newCompare(types.GenericAscCompare[types.Enum], genericCopy[types.Enum], nullsLast)
	case types.T_year:
		if desc {
			return newCompare(types.GenericDescCompare[types.MoYear], genericCopy[types.MoYear], nullsLast)
		}
		return newCompare(types.GenericAscCompare[types.MoYear], genericCopy[types.MoYear], nullsLast)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_varbinary, types.T_json, types.T_text, types.T_datalink, types.T_geometry:
		var charset uint8
		if sqlOrder && typ.Oid.IsMySQLString() {
			charset = typ.Charset
		}
		return &strCompare{
			desc:        desc,
			nullsLast:   nullsLast,
			charset:     charset,
			vs:          make([]*vector.Vector, 2),
			isConstNull: make([]bool, 2),
		}
	case types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8:
		//NOTE: Used by merge_order, merge_top, top agg operators.
		return &arrayCompare{
			sqlOrder:    sqlOrder,
			desc:        desc,
			nullsLast:   nullsLast,
			vs:          make([]*vector.Vector, 2),
			isConstNull: make([]bool, 2),
		}
	}
	return nil
}

func boolCopy[T bool](vecDst, vecSrc []T, dst, src int64) {
	vecDst[dst] = vecSrc[src]
}

func decimal64Copy(vecDst, vecSrc []types.Decimal64, dst, src int64) {
	vecDst[dst] = vecSrc[src]
}

func decimal128Copy(vecDst, vecSrc []types.Decimal128, dst, src int64) {
	vecDst[dst] = vecSrc[src]
}

func decimal256Copy(vecDst, vecSrc []types.Decimal256, dst, src int64) {
	vecDst[dst] = vecSrc[src]
}

func uuidCopy(vecDst, vecSrc []types.Uuid, dst, src int64) {
	vecDst[dst] = vecSrc[src]
}

func txntsCopy(vecDst, vecSrc []types.TS, dst, src int64) {
	vecDst[dst] = vecSrc[src]
}
func rowidCopy(vecDst, vecSrc []types.Rowid, dst, src int64) {
	vecDst[dst] = vecSrc[src]
}

func blockidCopy(vecDst, vecSrc []types.Blockid, dst, src int64) {
	vecDst[dst] = vecSrc[src]
}

func genericCopy[T types.OrderedT](vecDst, vecSrc []T, dst, src int64) {
	vecDst[dst] = vecSrc[src]
}

func newCompare[T any](cmp func(T, T) int, cpy func([]T, []T, int64, int64), nullsLast bool) *compare[T] {
	return &compare[T]{
		cmp:         cmp,
		cpy:         cpy,
		xs:          make([][]T, 2),
		ns:          make([]*nulls.Nulls, 2),
		gs:          make([]*nulls.Nulls, 2),
		vs:          make([]*vector.Vector, 2),
		isConstNull: make([]bool, 2),
		nullsLast:   nullsLast,
	}
}

func (c *compare[T]) Vector() *vector.Vector {
	return c.vs[0]
}

func (c *compare[T]) Set(idx int, vec *vector.Vector) {
	c.vs[idx] = vec
	if vec == nil {
		c.ns[idx], c.xs[idx], c.gs[idx] = nil, nil, nil
		c.isConstNull[idx] = false
		return
	}
	c.ns[idx] = vec.GetNulls()
	c.xs[idx] = vector.ExpandFixedCol[T](vec)
	c.isConstNull[idx] = vec.IsConstNull()
	c.gs[idx] = vec.GetGrouping()
}

func (c *compare[T]) Compare(veci, vecj int, vi, vj int64) int {
	n0 := c.isConstNull[veci] || c.ns[veci].Contains(uint64(vi)) ||
		c.gs[veci].Contains(uint64(vi))
	n1 := c.isConstNull[vecj] || c.ns[vecj].Contains(uint64(vj)) ||
		c.gs[vecj].Contains(uint64(vj))
	cmp := nullsCompare(n0, n1, c.nullsLast)
	if cmp != 0 {
		return cmp - nullsCompareFlag
	}
	return c.cmp(c.xs[veci][vi], c.xs[vecj][vj])
}

func (c *compare[T]) Copy(vecSrc, vecDst int, src, dst int64, proc *process.Process) error {
	if c.gs[vecSrc].Contains(uint64(src)) ||
		c.gs[vecDst].Contains(uint64(dst)) {
		return c.vs[vecDst].Copy(c.vs[vecSrc], dst, src, proc.Mp())
	}
	if c.isConstNull[vecSrc] || c.ns[vecSrc].Contains(uint64(src)) {
		nulls.Add(c.ns[vecDst], uint64(dst))
	} else {
		nulls.Del(c.ns[vecDst], uint64(dst))
		c.cpy(c.xs[vecDst], c.xs[vecSrc], dst, src)
	}
	return nil
}
