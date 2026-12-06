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
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// constSetFixedFunc is getConstSetFunction for a fixed-size element type T:
// it sets v to a constant holding row sel of w.
func constSetFixedFunc[T types.FixedSizeT](mp *mpool.MPool) func(v, w *Vector, sel int64, length int) error {
	return func(v, w *Vector, sel int64, length int) error {
		if w.IsConstNull() || w.nsp.Contains(uint64(sel)) {
			return SetConstNull(v, length, mp)
		}
		ws := MustFixedColNoTypeCheck[T](w)
		if w.IsConst() {
			return SetConstFixed(v, ws[0], length, mp)
		}
		return SetConstFixed(v, ws[sel], length, mp)
	}
}

// minMaxCompared returns the encoded min and max of the non-null rows of v,
// whose elements are T ordered by compare. v has at least one non-null row.
func minMaxCompared[T types.FixedSizeT](v *Vector, compare func(a, b T) int) (minv, maxv []byte) {
	col := MustFixedColNoTypeCheck[T](v)
	var minVal, maxVal T
	first := true
	hasNull := v.HasNull()
	for i := range col {
		if hasNull && v.IsNull(uint64(i)) {
			continue
		}
		if first {
			minVal, maxVal = col[i], col[i]
			first = false
			continue
		}
		if compare(col[i], minVal) < 0 {
			minVal = col[i]
		}
		if compare(maxVal, col[i]) < 0 {
			maxVal = col[i]
		}
	}
	return types.EncodeFixed(minVal), types.EncodeFixed(maxVal)
}

// runeOps are the type ops of a RuneX type: values order as their UTF-8
// bytes, except that the SQL order (not identity) of a case-insensitive or
// Unicode collation is that collation's order of the text, as for the CHAR /
// VARCHAR the RuneX stands for.
func runeOps[R types.RuneT]() typeOps {
	ops := comparedOps(types.RuneAscCompare[R], types.RuneDescCompare[R])
	bytewise := ops.sqlCompare
	ops.sqlCompare = func(o sqlOrder) SQLCompare {
		if o.identity || !(types.IsCaseInsensitiveCollation(o.typ.Charset) || types.IsUnicodeCollation(o.typ.Charset)) {
			return bytewise(o)
		}
		compare := types.StringOrderCompare(o.typ.RuneStringType())
		return fixedSQLCompare(o,
			func(x, y R) int { return runeTextCompare(compare, x, y) },
			func(x, y R) int { return runeTextCompare(compare, y, x) })
	}
	return ops
}

// runeTextCompare compares the UTF-8 text of two RuneX values by compare.
func runeTextCompare[R types.RuneT](compare func(x, y []byte) int, a, b R) int {
	var x, y [4 * types.MaxRuneLen]byte
	return compare(types.RuneToBytes(x[:0], a), types.RuneToBytes(y[:0], b))
}

// RuneTextVector returns a new vector of the CHAR(N) / VARCHAR(N) type that v,
// a RuneX vector, stands for (docs/design/20261204-rune-types.md), holding
// the UTF-8 text of v's rows, with v's NULLs and constness: the form in which
// code that writes strings out (export, ...) reads a RuneX column.
//
// With padChar (sql_mode PAD_CHAR_TO_FULL_LENGTH) a CHAR(N)'s text is padded
// with spaces to N characters, as a CHAR column reads in that mode.
func RuneTextVector(v *Vector, padChar bool, mp *mpool.MPool) (*Vector, error) {
	typ := v.typ.RuneStringType()
	padTo := 0
	if padChar && !v.typ.IsRuneVarchar() {
		padTo = int(v.typ.Width)
	}
	switch {
	case v.IsConstNull():
		return NewConstNull(typ, v.Length(), mp), nil
	case v.IsConst():
		return NewConstBytes(typ, AppendRuneText(nil, v.GetRawBytesAt(0), padTo), v.Length(), mp)
	}
	out := NewVec(typ, mp)
	if err := out.PreExtend(v.Length(), mp); err != nil {
		out.Free(mp)
		return nil, err
	}
	var buf []byte
	for i := 0; i < v.Length(); i++ {
		var err error
		if v.IsNull(uint64(i)) {
			err = AppendBytes(out, nil, true, mp)
		} else {
			buf = AppendRuneText(buf[:0], v.GetRawBytesAt(i), padTo)
			err = AppendBytes(out, buf, false, mp)
		}
		if err != nil {
			out.Free(mp)
			return nil, err
		}
	}
	return out, nil
}

// AppendRuneText appends the text of the raw RuneX value raw to buf, padded
// with spaces to padTo characters.
func AppendRuneText(buf, raw []byte, padTo int) []byte {
	start := len(buf)
	buf = types.AppendRawRuneUTF8(buf, raw)
	for n := utf8.RuneCount(buf[start:]); n < padTo; n++ {
		buf = append(buf, ' ')
	}
	return buf
}
