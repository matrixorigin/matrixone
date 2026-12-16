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

package vector

import (
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// SQLColumn is a vector as a SQLCompare reads it. What depends on the vector
// being constant is resolved when the column is made, once, and not for every
// row compared.
//
// It borrows the vector and holds no copy of its data: the vector may grow or
// have its values replaced, but when it changes between flat and constant, or
// is freed, the column must be made again.
type SQLColumn struct {
	vec   *Vector
	nulls *nulls.Nulls
	mask  int64 // of a row number: 0 for a constant, whose only row is 0
}

// nullRow is the null bitmap of every constant NULL: one row, set. It is
// read-only, over the encoding of a bitmap (count, rows, size, words).
var nullRow = func() *nulls.Nulls {
	var n nulls.Nulls
	if err := n.ReadNoCopy(types.EncodeSlice([]uint64{1, 1, 8, 1})); err != nil {
		panic(err)
	}
	return &n
}()

// NewSQLColumn makes a column of v.
func NewSQLColumn(v *Vector) SQLColumn {
	switch {
	case v.IsConstNull():
		return SQLColumn{vec: v, nulls: nullRow}
	case v.IsConst():
		return SQLColumn{vec: v}
	default:
		return SQLColumn{vec: v, nulls: &v.nsp, mask: -1}
	}
}

// Vector returns the vector of the column.
func (c SQLColumn) Vector() *Vector {
	return c.vec
}

// AppendSQLColumns appends the column of each of vecs to dst.
func AppendSQLColumns(dst []SQLColumn, vecs ...*Vector) []SQLColumn {
	for _, v := range vecs {
		dst = append(dst, NewSQLColumn(v))
	}
	return dst
}

// SQLCompare orders row i of a against row j of b: negative, zero or positive.
// Two NULLs are equal. It has no state, so one SQLCompare serves any columns
// of its type, flat, dictionary or constant, and any number of goroutines. Type, direction,
// NULL placement and collation are resolved when it is made.
type SQLCompare func(a SQLColumn, i int64, b SQLColumn, j int64) int

// NewSQLCompare returns the SQL ORDER BY order of typ: NaN sorts after every
// number in both directions and equals itself, json compares by value, and a
// string by its collation. It is not the order values are stored in, which is
// types.RawComparator's.
func NewSQLCompare(typ types.Type, desc, nullsLast bool) (SQLCompare, error) {
	return newSQLCompare(sqlOrder{typ: typ, desc: desc, nullsLast: nullsLast})
}

// NewSQLIdentityCompare returns the order of typ whose equality is that of
// PARTITION BY. It is NewSQLCompare's except for a string, which compares by
// its bytes unless its collation is a Unicode one.
func NewSQLIdentityCompare(typ types.Type, desc, nullsLast bool) (SQLCompare, error) {
	return newSQLCompare(sqlOrder{typ: typ, desc: desc, nullsLast: nullsLast, identity: true})
}

// SQLCompares orders rows by several columns, the first one first.
type SQLCompares []SQLCompare

// Compare orders row i of the columns a against row j of the columns b.
func (cs SQLCompares) Compare(a []SQLColumn, i int64, b []SQLColumn, j int64) int {
	for k, compare := range cs {
		if r := compare(a[k], i, b[k], j); r != 0 {
			return r
		}
	}
	return 0
}

// SupportsSQLCompare reports whether values of type oid can be compared by
// NewSQLCompare and NewSQLIdentityCompare.
func SupportsSQLCompare(oid types.T) bool {
	return vectorTypeOps[oid].supported
}

// sqlOrder is what a SQLCompare is made for.
type sqlOrder struct {
	typ       types.Type
	desc      bool
	nullsLast bool
	identity  bool
}

func newSQLCompare(o sqlOrder) (SQLCompare, error) {
	if o.typ.Oid == types.T_any {
		return compareAnyRows, nil
	}
	ops := &vectorTypeOps[o.typ.Oid]
	if !ops.supported {
		return nil, moerr.NewNotSupportedNoCtxf("comparison of %s", o.typ.Oid.String())
	}
	return ops.sqlCompare(o), nil
}

// compareNulls orders two rows at least one of which is NULL.
func compareNulls(aNull, bNull, nullsLast bool) int {
	if aNull == bNull {
		return 0
	}
	if aNull == nullsLast {
		return 1
	}
	return -1
}

// compareAnyRows compares the rows of T_any, which has no value but NULL.
func compareAnyRows(a SQLColumn, i int64, b SQLColumn, j int64) int {
	if !a.nulls.Contains(uint64(i&a.mask)) || !b.nulls.Contains(uint64(j&b.mask)) {
		panic(moerr.NewNotSupportedNoCtx("non-NULL ANY comparison"))
	}
	return 0
}

// Compare values, not dictionary codes: two columns can use different dictionaries.
func sqlFixedAt[T any](v *Vector, i int64) T {
	if v.IsDict() {
		return dictFixedAt[T](v, int(i))
	}
	return fixedElem[T](v.data, i)
}

// bytesAt returns the bytes of row i, already masked, of a varlena column.
func (c SQLColumn) bytesAt(i int64) []byte {
	if c.vec.IsDict() {
		return c.vec.dictVarlenaAt(int(i)).GetByteSlice(c.vec.area)
	}
	return varlenaElem(c.vec.data, i).GetByteSlice(c.vec.area)
}

// Each kernel below opens with the same inlined steps, since a call here costs
// as much as the comparison. The functions that make them are not inlined: the
// compiler inlines nothing into a closure it has copied into the initializer of
// the type-ops table.

// orderedSQLCompare compares elements by the language operators, inlined. T
// must have no NaN.
//
//go:noinline
func orderedSQLCompare[T types.OrderedT](o sqlOrder) SQLCompare {
	nullsLast := o.nullsLast
	less, greater := -1, 1
	if o.desc {
		less, greater = 1, -1
	}
	return func(a SQLColumn, i int64, b SQLColumn, j int64) int {
		i, j = i&a.mask, j&b.mask
		aNull, bNull := a.nulls.Contains(uint64(i)), b.nulls.Contains(uint64(j))
		if aNull || bNull {
			return compareNulls(aNull, bNull, nullsLast)
		}
		x, y := sqlFixedAt[T](a.vec, i), sqlFixedAt[T](b.vec, j)
		if x < y {
			return less
		}
		if x > y {
			return greater
		}
		return 0
	}
}

// fixedSQLCompare compares elements with asc or desc.
//
//go:noinline
func fixedSQLCompare[T types.FixedSizeT](o sqlOrder, asc, desc func(x, y T) int) SQLCompare {
	nullsLast := o.nullsLast
	compare := asc
	if o.desc {
		compare = desc
	}
	return func(a SQLColumn, i int64, b SQLColumn, j int64) int {
		i, j = i&a.mask, j&b.mask
		aNull, bNull := a.nulls.Contains(uint64(i)), b.nulls.Contains(uint64(j))
		if aNull || bNull {
			return compareNulls(aNull, bNull, nullsLast)
		}
		return compare(sqlFixedAt[T](a.vec, i), sqlFixedAt[T](b.vec, j))
	}
}

// bytesSQLCompare compares the bytes of varlena elements with compare.
//
//go:noinline
func bytesSQLCompare(o sqlOrder, compare func(x, y []byte) int) SQLCompare {
	nullsLast := o.nullsLast
	if o.desc {
		return func(a SQLColumn, i int64, b SQLColumn, j int64) int {
			i, j = i&a.mask, j&b.mask
			aNull, bNull := a.nulls.Contains(uint64(i)), b.nulls.Contains(uint64(j))
			if aNull || bNull {
				return compareNulls(aNull, bNull, nullsLast)
			}
			return compare(b.bytesAt(j), a.bytesAt(i))
		}
	}
	return func(a SQLColumn, i int64, b SQLColumn, j int64) int {
		i, j = i&a.mask, j&b.mask
		aNull, bNull := a.nulls.Contains(uint64(i)), b.nulls.Contains(uint64(j))
		if aNull || bNull {
			return compareNulls(aNull, bNull, nullsLast)
		}
		return compare(a.bytesAt(i), b.bytesAt(j))
	}
}

// lowPrecSQLCompare compares low-precision floats by value.
func lowPrecSQLCompare[T types.LowPrecFloat](o sqlOrder) SQLCompare {
	return fixedSQLCompare(o,
		func(x, y T) int { return types.Float32OrderAscCompare(x.ToFloat32(), y.ToFloat32()) },
		func(x, y T) int { return types.Float32OrderDescCompare(x.ToFloat32(), y.ToFloat32()) })
}

// stringSQLCompare compares strings by their type's collation.
func stringSQLCompare(o sqlOrder) SQLCompare {
	if o.identity && !types.IsUnicodeCollation(o.typ.Charset) {
		return bytesSQLCompare(o, bytes.Compare)
	}
	return bytesSQLCompare(o, types.StringOrderCompare(o.typ))
}

func jsonSQLCompare(o sqlOrder) SQLCompare {
	return bytesSQLCompare(o, func(x, y []byte) int {
		return bytejson.CompareByteJson(types.DecodeJson(x), types.DecodeJson(y))
	})
}

// arraySQLCompare compares numeric vectors of T elements with compare.
func arraySQLCompare[T types.ArrayElement](o sqlOrder, compare func(x, y []T) int) SQLCompare {
	return bytesSQLCompare(o, func(x, y []byte) int {
		return compare(types.BytesToArray[T](x), types.BytesToArray[T](y))
	})
}

func blockScaledSQLCompare(o sqlOrder) SQLCompare {
	return bytesSQLCompare(o, func(x, y []byte) int {
		return types.CompareBlockScaledFromBytes(x, y, false)
	})
}
