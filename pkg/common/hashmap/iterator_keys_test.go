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

package hashmap

import (
	"math/rand"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

var (
	distinctIDs = []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	groupedIDs  = []uint64{1, 2, 1, 3, 1, 4, 1, 5, 1, 6}
	skippedIDs  = []uint64{0, 1, 0, 2, 0, 3, 0, 4, 0, 5}
)

func checkIterator(t *testing.T, it Iterator, keys []*vector.Vector, want []uint64) {
	t.Helper()
	ids, _, err := it.Insert(0, len(want), keys)
	require.NoError(t, err)
	require.Equal(t, want, ids)
	ids, _, err = it.Find(0, len(want), keys)
	require.NoError(t, err)
	require.Equal(t, want, ids)
	ids, _, err = it.Insert(0, len(want), keys)
	require.NoError(t, err)
	require.Equal(t, want, ids)
}

func newKeyPool(t testing.TB) *mpool.MPool {
	t.Helper()
	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		require.Zero(t, mp.CurrNB())
	})
	return mp
}

// The test owns each key from allocation, including partially filled columns.
// Cleanup runs in reverse order, before newKeyPool checks the balance.
func newKeyVector(t testing.TB, mp *mpool.MPool, typ types.Type) *vector.Vector {
	t.Helper()
	v := vector.NewVec(typ, mp)
	t.Cleanup(func() { v.Free(mp) })
	return v
}

func fixedKeys[T types.FixedSizeT](t testing.TB, mp *mpool.MPool, oid types.T, values []T) *vector.Vector {
	t.Helper()
	v := newKeyVector(t, mp, oid.ToType())
	require.NoError(t, vector.AppendFixedList(v, values, nil, mp))
	require.Equal(t, values, vector.MustFixedColWithTypeCheck[T](v))
	return v
}

func textKey(t testing.TB, mp *mpool.MPool, value string) *vector.Vector {
	t.Helper()
	v := newKeyVector(t, mp, types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(v, []byte(value), false, mp))
	return v
}

func newVectors(t testing.TB, ts []types.Type, nullable bool, n int, mp *mpool.MPool) []*vector.Vector {
	return makeKeys(t, ts, nullable, n, mp, rowNumber)
}

func randomNullableKeys(t testing.TB, ts []types.Type, n int, mp *mpool.MPool) []*vector.Vector {
	rng := rand.New(rand.NewSource(1))
	return makeKeys(t, ts, true, n, mp, func(int) int { return rng.Int() })
}

func makeKeys(t testing.TB, ts []types.Type, nullable bool, n int, mp *mpool.MPool, value func(int) int) []*vector.Vector {
	t.Helper()
	vecs := make([]*vector.Vector, len(ts))
	for i, typ := range ts {
		v := generatedKey(t, mp, typ, n, value)
		vecs[i] = v
		ns := v.GetNulls()
		require.NoError(t, ns.InitWithSize(n, mp))
		if nullable {
			for j := 0; j < n; j += 2 {
				ns.Set(uint64(j))
			}
		}
	}
	return vecs
}

func generatedKey(t testing.TB, mp *mpool.MPool, typ types.Type, n int, value func(int) int) *vector.Vector {
	t.Helper()
	v := newKeyVector(t, mp, typ)
	var err error
	switch typ.Oid {
	case types.T_int8:
		err = fillKey[int8](v, mp, n, value)
	case types.T_int16:
		err = fillKey[int16](v, mp, n, value)
	case types.T_int32:
		err = fillKey[int32](v, mp, n, value)
	case types.T_int64:
		err = fillKey[int64](v, mp, n, value)
	case types.T_uint32:
		err = fillKey[uint32](v, mp, n, value)
	case types.T_decimal64:
		err = fillKey[types.Decimal64](v, mp, n, value)
	case types.T_decimal128:
		for i := 0; i < n; i++ {
			if err = vector.AppendFixed(v, types.Decimal128{B0_63: uint64(value(i))}, false, mp); err != nil {
				break
			}
		}
	case types.T_char, types.T_varchar:
		for i := 0; i < n; i++ {
			if err = vector.AppendBytes(v, []byte(strconv.Itoa(value(i))), false, mp); err != nil {
				break
			}
		}
	default:
		t.Fatalf("unsupported hash key type %v", typ)
	}
	require.NoError(t, err)
	return v
}

func rowNumber(i int) int { return i }

func fillKey[T ~int8 | ~int16 | ~int32 | ~int64 | ~uint32 | ~uint64](v *vector.Vector, mp *mpool.MPool, n int, value func(int) int) error {
	for i := 0; i < n; i++ {
		if err := vector.AppendFixed(v, T(value(i)), false, mp); err != nil {
			return err
		}
	}
	return nil
}
