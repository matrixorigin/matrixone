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
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

func mustSQLCompare(t testing.TB, typ types.Type, desc, nullsLast bool) SQLCompare {
	t.Helper()
	compare, err := NewSQLCompare(typ, desc, nullsLast)
	require.NoError(t, err)
	return compare
}

func mustSQLIdentityCompare(t testing.TB, typ types.Type) SQLCompare {
	t.Helper()
	compare, err := NewSQLIdentityCompare(typ, false, false)
	require.NoError(t, err)
	return compare
}

func sign(n int) int {
	return min(max(n, -1), 1)
}

// cmp compares with columns made for the occasion.
func (compare SQLCompare) cmp(a *Vector, i int64, b *Vector, j int64) int {
	return compare(NewSQLColumn(a), i, NewSQLColumn(b), j)
}

// TestSQLCompareEveryType checks every type, flat and constant, against the
// stored order where the two agree, and against its own order laws elsewhere.
func TestSQLCompareEveryType(t *testing.T) {
	rng := rand.New(rand.NewSource(33554))
	for _, r := range typeOpsRows {
		if r.oid == types.T_json {
			continue // random bytes are not documents; see TestSQLCompareJSON
		}
		mp := mpool.MustNewZero()
		typ := r.oid.ToType()
		typ.Charset = types.CharsetBinary // other collations: TestSQLCompareCollation
		v := orderVector(t, rng, typ, 40, true, mp)
		nanRows := make([]bool, v.Length())
		if r.oid.IsFloat() {
			for i := range nanRows {
				if !v.IsNull(uint64(i)) {
					nanRows[i] = math.IsNaN(mustFloat(t, r.oid, v.GetRawBytesAt(i)))
				}
			}
		}
		raw := types.RawComparator(r.oid)
		for _, desc := range []bool{false, true} {
			for _, nullsLast := range []bool{false, true} {
				order := mustSQLCompare(t, typ, desc, nullsLast)
				identity, err := NewSQLIdentityCompare(typ, desc, nullsLast)
				require.NoError(t, err)
				for i := 0; i < v.Length(); i++ {
					ci, err := v.CloneToFlatCompact(mp) // an independent vector
					require.NoError(t, err)
					constant := NewConstNull(typ, 1000, mp)
					if !v.IsNull(uint64(i)) {
						constant.Free(mp)
						constant = NewVec(typ, mp)
						require.NoError(t, setConstRow(constant, v, i, 1000, mp))
					}
					for j := 0; j < v.Length(); j++ {
						check := func(kind string, want, got int) {
							if want != got {
								t.Helper()
								t.Fatalf("%s desc=%v nullsLast=%v %d %d %s: got %d, want %d", r.oid.OidString(), desc, nullsLast, i, j, kind, got, want)
							}
						}
						got := sign(order.cmp(v, int64(i), v, int64(j)))
						iNull, jNull := v.IsNull(uint64(i)), v.IsNull(uint64(j))
						switch {
						case iNull || jNull:
							want := 0
							if iNull != jNull {
								want = -1
								if iNull == nullsLast {
									want = 1
								}
							}
							check("null order", want, got)
						case nanRows[i] || nanRows[j]:
							want := 0
							if nanRows[i] != nanRows[j] {
								want = -1
								if nanRows[i] {
									want = 1
								}
							}
							check("NaN order", want, got) // last in both directions
						default:
							want := sign(raw(v.GetRawBytesAt(i), v.GetRawBytesAt(j), 0, 0))
							if desc {
								want = -want
							}
							check("raw order", want, got)
						}
						check("reverse", -got, sign(order.cmp(v, int64(j), v, int64(i))))
						check("copy", got, sign(order.cmp(ci, int64(i), v, int64(j))))
						check("constant", got, sign(order.cmp(constant, 999, v, int64(j))))
						check("reverse constant", -got, sign(order.cmp(v, int64(j), constant, 7)))
						check("identity", got, sign(identity.cmp(v, int64(i), v, int64(j))))
					}
					ci.Free(mp)
					constant.Free(mp)
				}
			}
		}
		v.Free(mp)
		require.Zero(t, mp.CurrNB(), r.oid.OidString())
	}
}

// setConstRow makes v a constant of row i of w.
func setConstRow(v, w *Vector, i, length int, mp *mpool.MPool) error {
	ops, _ := opsOf(w)
	return ops.setConst(v, GetAny(w, i, true), length, mp)
}

func TestSQLCompareUnsupportedType(t *testing.T) {
	for _, oid := range typeOpsUnsupported {
		compare, err := NewSQLCompare(types.Type{Oid: oid}, false, false)
		_, identityErr := NewSQLIdentityCompare(types.Type{Oid: oid}, false, false)
		if oid == types.T_any {
			require.NoError(t, err)
			require.NoError(t, identityErr)
			continue
		}
		require.Nil(t, compare)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), oid.String())
		require.True(t, moerr.IsMoErrCode(identityErr, moerr.ErrNotSupported), oid.String())
	}
}

// ANY is the type of NULL: two NULLs are equal and it has no other value.
func TestSQLCompareAny(t *testing.T) {
	mp := mpool.MustNewZero()
	typ := types.T_any.ToType()
	constant := NewConstNull(typ, 3, mp)
	flat := NewVec(typ, mp)
	flat.SetLength(3)
	flat.GetNulls().AddRange(0, 3)
	for _, compare := range []SQLCompare{mustSQLCompare(t, typ, true, true), mustSQLIdentityCompare(t, typ)} {
		require.Zero(t, compare.cmp(constant, 2, flat, 1))
		require.Zero(t, compare.cmp(flat, 1, constant, 2))
		flat.GetNulls().Del(0)
		require.Panics(t, func() { compare.cmp(flat, 0, constant, 0) })
		flat.GetNulls().Add(0)
	}
	constant.Free(mp)
	flat.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestSQLCompareNaNPayloads(t *testing.T) {
	mp := mpool.MustNewZero()
	v := NewVec(types.T_float64.ToType(), mp)
	defer v.Free(mp)
	require.NoError(t, AppendFixedList(v, []float64{math.Inf(1),
		math.Float64frombits(0x7ff8000000000001), math.Float64frombits(0xfff8000000000002),
		0, math.Copysign(0, -1)}, nil, mp))
	for _, compare := range []SQLCompare{
		mustSQLCompare(t, *v.GetType(), false, false),
		mustSQLCompare(t, *v.GetType(), true, false),
		mustSQLIdentityCompare(t, *v.GetType()),
	} {
		require.Negative(t, compare.cmp(v, 0, v, 1))
		require.Positive(t, compare.cmp(v, 1, v, 0))
		require.Zero(t, compare.cmp(v, 1, v, 2))
		require.Zero(t, compare.cmp(v, 1, v, 1))
		require.Zero(t, compare.cmp(v, 3, v, 4))
	}
}

// The type the order was made for owns the collation, not the vector, which a
// storage or spill path may have left with the bare string type.
func TestSQLCompareCollation(t *testing.T) {
	mp := mpool.MustNewZero()
	v := NewVec(types.T_varchar.ToType(), mp)
	defer v.Free(mp)
	require.NoError(t, AppendStringList(v, []string{"b", "A", "C", "a", "a "}, nil, mp))
	const b, A, C, a, aPad = 0, 1, 2, 3, 4
	charset := func(charset uint8) types.Type {
		return types.NewWithCharset(types.T_varchar, 64, 0, charset)
	}

	general := mustSQLCompare(t, charset(types.CharsetUTF8), false, false)
	require.Positive(t, general.cmp(v, b, v, A))
	require.Positive(t, general.cmp(v, C, v, b))
	require.Zero(t, general.cmp(v, A, v, a))
	require.Zero(t, general.cmp(v, aPad, v, a))
	desc := mustSQLCompare(t, charset(types.CharsetUTF8), true, false)
	require.Negative(t, desc.cmp(v, C, v, b))

	unicode := mustSQLCompare(t, charset(types.CharsetUTF8MB4UnicodeCI), false, false)
	require.Zero(t, unicode.cmp(v, A, v, a))
	require.Positive(t, unicode.cmp(v, C, v, b))

	for _, cs := range []uint8{types.CharsetUTF8MB4Bin, types.CharsetBinary, types.CharsetLegacy} {
		binary := mustSQLCompare(t, charset(cs), false, false)
		require.Negative(t, binary.cmp(v, C, v, b), cs)
		require.Negative(t, binary.cmp(v, A, v, a), cs)
	}

	// identity keeps the bytes of a general_ci string
	identity := mustSQLIdentityCompare(t, charset(types.CharsetUTF8))
	require.Negative(t, identity.cmp(v, C, v, b))
	require.Negative(t, identity.cmp(v, A, v, a))
	require.Zero(t, mustSQLIdentityCompare(t, charset(types.CharsetUTF8MB4UnicodeCI)).cmp(v, A, v, a))
}

func TestSQLCompareJSON(t *testing.T) {
	mp := mpool.MustNewZero()
	typ := types.T_json.ToType()
	v := NewVec(typ, mp)
	defer v.Free(mp)
	row := map[string]int64{}
	for i, text := range []string{"0", "1", "1.0", "1e0", "2", "false", "true",
		`{"a":1}`, `{"a":1.0}`, "[1]", "[1.0]"} {
		value, err := bytejson.ParseFromString(text)
		require.NoError(t, err)
		encoded, err := value.Marshal()
		require.NoError(t, err)
		require.NoError(t, AppendBytes(v, encoded, false, mp))
		row[text] = int64(i)
	}
	for _, compare := range []SQLCompare{mustSQLCompare(t, typ, false, false), mustSQLIdentityCompare(t, typ)} {
		for _, peers := range [][2]string{{"1", "1.0"}, {"1", "1e0"}, {`{"a":1}`, `{"a":1.0}`}, {"[1]", "[1.0]"}} {
			require.Zero(t, compare.cmp(v, row[peers[0]], v, row[peers[1]]), peers)
		}
		for _, less := range [][2]string{{"0", "1"}, {"1.0", "2"}, {"2", "false"}, {"false", "true"}} {
			require.Negative(t, compare.cmp(v, row[less[0]], v, row[less[1]]), less)
		}
		require.NotZero(t, compare.cmp(v, row["[1]"], v, row[`{"a":1}`]))
	}
	desc := mustSQLCompare(t, typ, true, false)
	require.Positive(t, desc.cmp(v, row["0"], v, row["1"]))
	require.Zero(t, desc.cmp(v, row["1"], v, row["1.0"]))
}

func TestSQLComparesOrderBySeveralColumns(t *testing.T) {
	mp := mpool.MustNewZero()
	a, b := NewVec(types.T_int32.ToType(), mp), NewVec(types.T_varchar.ToType(), mp)
	defer a.Free(mp)
	defer b.Free(mp)
	require.NoError(t, AppendFixedList(a, []int32{1, 1, 2}, nil, mp))
	require.NoError(t, AppendStringList(b, []string{"x", "y", "x"}, nil, mp))
	cols := AppendSQLColumns(nil, a, b)
	compares := SQLCompares{
		mustSQLCompare(t, *a.GetType(), false, false),
		mustSQLCompare(t, *b.GetType(), true, true),
	}
	require.Positive(t, compares.Compare(cols, 0, cols, 1))
	require.Negative(t, compares.Compare(cols, 0, cols, 2))
	require.Zero(t, compares.Compare(cols, 2, cols, 2))
	require.Zero(t, SQLCompares(nil).Compare(nil, 0, nil, 1))
}

// A comparison allocates nothing, whatever the length of a constant vector.
func TestSQLCompareAllocatesNothing(t *testing.T) {
	mp := mpool.MustNewZero()
	constant, err := NewConstFixed(types.T_int64.ToType(), int64(7), 8192, mp)
	require.NoError(t, err)
	defer constant.Free(mp)
	s, err := NewConstBytes(types.T_varchar.ToType(), make([]byte, 100), 8192, mp)
	require.NoError(t, err)
	defer s.Free(mp)
	ints, strs := mustSQLCompare(t, *constant.GetType(), false, false), mustSQLCompare(t, *s.GetType(), true, false)
	require.Zero(t, testing.AllocsPerRun(100, func() {
		ints.cmp(constant, 5, constant, 8191)
		strs.cmp(s, 5, s, 8191)
	}))
}

func BenchmarkSQLCompare(b *testing.B) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(1))
	ints := func() *Vector {
		v := NewVec(types.T_int64.ToType(), mp)
		for range 8192 {
			require.NoError(b, AppendFixed(v, rng.Int63(), false, mp))
		}
		return v
	}
	x, y := ints(), ints()
	constant, err := NewConstFixed(types.T_int64.ToType(), int64(1)<<62, 8192, mp)
	require.NoError(b, err)
	compare := mustSQLCompare(b, types.T_int64.ToType(), false, false)
	for _, c := range []struct {
		name string
		y    *Vector
	}{{"int64", y}, {"int64/const", constant}} {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			a, b2 := NewSQLColumn(x), NewSQLColumn(c.y)
			sum := 0
			for i := 0; b.Loop(); i++ {
				sum += compare(a, int64(i*7&8191), b2, int64(i&8191))
			}
			_ = sum
		})
	}
}

// A column stays valid while its vector grows, and reads a constant NULL made
// either way.
func TestSQLColumn(t *testing.T) {
	mp := mpool.MustNewZero()
	typ := types.T_varchar.ToType()
	v := NewVec(typ, mp)
	defer v.Free(mp)
	col := NewSQLColumn(v)
	for i := range 1000 {
		require.NoError(t, AppendBytes(v, fmt.Appendf(nil, "%040d", i), i%10 == 3, mp))
	}
	compare := mustSQLCompare(t, typ, false, false)
	require.Negative(t, compare(col, 1, col, 999))
	require.Negative(t, compare(col, 993, col, 0))
	require.Zero(t, compare(col, 993, col, 3))

	null := NewConstNull(typ, 10, mp)
	defer null.Free(mp)
	marked, err := NewConstBytes(typ, []byte("x"), 10, mp)
	require.NoError(t, err)
	defer marked.Free(mp)
	require.Positive(t, compare(NewSQLColumn(marked), 9, col, 999))
	marked.GetNulls().Add(0)
	for _, c := range AppendSQLColumns(nil, null, marked) {
		require.Zero(t, compare(c, 9, col, 993))
		require.Negative(t, compare(c, 9, col, 0))
		require.Positive(t, compare(col, 0, c, 9))
	}
}
