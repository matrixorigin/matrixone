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

package index

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/stretchr/testify/require"
)

func TestARTIndexNumeric(t *testing.T) {
	typ := types.T_int32.ToType()
	idx := NewSimpleARTMap()

	var err error
	var rows []uint32
	val := int32(0)
	_, err = idx.Search(types.EncodeInt32(&val))
	require.Error(t, err)

	var vecs []*vector.Vector
	for i := 0; i < 10; i++ {
		vec := testutils.MockVector2(typ, 100, i*100)
		vecs = append(vecs, vec)
		defer vector.ReleaseVector(vec)
	}

	val = int32(55)
	_, err = idx.Search(types.EncodeInt32(&val))
	require.Error(t, err)

	err = idx.BatchInsert(vecs[0], 0, 100, uint32(0))
	require.NoError(t, err)

	val = int32(55)
	rows, err = idx.Search(types.EncodeInt32(&val))
	require.NoError(t, err)
	require.Equal(t, uint32(55), rows[0])

	val = int32(100)
	_, err = idx.Search(types.EncodeInt32(&val))
	require.ErrorIs(t, err, ErrNotFound)

	err = idx.BatchInsert(vecs[0], 0, 100, uint32(100))
	require.NoError(t, err)

	err = idx.BatchInsert(vecs[1], 0, 100, uint32(100))
	require.NoError(t, err)

	val = int32(123)
	rows, err = idx.Search(types.EncodeInt32(&val))
	require.NoError(t, err)
	require.Equal(t, uint32(123), rows[0])

	val = int32(233)
	_, err = idx.Search(types.EncodeInt32(&val))
	require.ErrorIs(t, err, ErrNotFound)

	val = int32(55)
	buf := types.EncodeInt32(&val)
	bufval := make([]byte, len(buf))
	copy(bufval, buf)
	err = idx.Insert(bufval, uint32(55))
	require.NoError(t, err)

	val = int32(55)
	rows, err = idx.Search(types.EncodeInt32(&val))
	require.NoError(t, err)
	require.Equal(t, uint32(55), rows[0])

}

func TestArtIndexString(t *testing.T) {
	typ := types.T_varchar.ToType()
	idx := NewSimpleARTMap()

	var err error
	var rows []uint32
	_, err = idx.Search([]byte(strconv.Itoa(0)))
	require.Error(t, err)

	var vecs []*vector.Vector
	for i := 0; i < 10; i++ {
		vec := testutils.MockVector2(typ, 100, i*100)
		vecs = append(vecs, vec)
		defer vector.ReleaseVector(vec)
	}

	_, err = idx.Search([]byte(strconv.Itoa(55)))
	require.ErrorIs(t, err, ErrNotFound)

	err = idx.BatchInsert(vecs[0], 0, 100, uint32(0))
	require.NoError(t, err)
	t.Log(idx.String())

	rows, err = idx.Search([]byte(strconv.Itoa(55)))
	require.NoError(t, err)
	require.Equal(t, uint32(55), rows[0])

	_, err = idx.Search([]byte(strconv.Itoa(100)))
	require.ErrorIs(t, err, ErrNotFound)

	err = idx.BatchInsert(vecs[0], 0, 100, uint32(100))
	require.NoError(t, err)

	err = idx.BatchInsert(vecs[1], 0, 100, uint32(100))
	require.NoError(t, err)

	rows, err = idx.Search([]byte(strconv.Itoa(123)))
	require.NoError(t, err)
	require.Equal(t, uint32(123), rows[0])

	_, err = idx.Search([]byte(strconv.Itoa(233)))
	require.ErrorIs(t, err, ErrNotFound)
}

func BenchmarkArt(b *testing.B) {
	tr := NewSimpleARTMap()
	b.Run("tree-insert", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			j := uint32(i)
			tr.Insert(types.EncodeUint32(&j), uint32(i))
		}
	})
	buf := []byte("hello")
	b.Run("tree-search", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tr.Search(buf)
		}
	})
}

func TestARTSearchPrefix(t *testing.T) {
	for seed := range uint64(300) {
		rnd := rand.New(rand.NewPCG(seed, 0))
		// Few letters, so that keys share long prefixes and are prefixes of others.
		randomKey := func() []byte {
			key := bytes.Repeat([]byte{7}, rnd.IntN(2)*15)
			for range rnd.IntN(12) {
				key = append(key, []byte{0, 1, 255}[rnd.IntN(3)])
			}
			return append(key, bytes.Repeat([]byte{1}, rnd.IntN(2)*rnd.IntN(20))...)
		}
		idx := NewSimpleARTMap()
		keys := make([][]byte, rnd.IntN(600))
		for row := range keys {
			keys[row] = randomKey()
			require.NoError(t, idx.Insert(keys[row], uint32(row)))
		}
		for row := range keys {
			if rnd.IntN(4) == 0 {
				require.NoError(t, idx.DeleteAt(keys[row], uint32(row)))
				keys[row] = nil
			}
		}
		for range 100 {
			prefix := randomKey()
			if len(keys) > 0 && rnd.IntN(2) == 0 {
				key := keys[rnd.IntN(len(keys))]
				prefix = key[:rnd.IntN(len(key)+1)]
			}
			if len(prefix) == 0 {
				continue
			}
			var want, got []uint32
			for row, key := range keys {
				if key != nil && bytes.HasPrefix(key, prefix) {
					want = append(want, uint32(row))
				}
			}
			idx.SearchPrefix(prefix, func(rows []uint32) { got = append(got, rows...) })
			slices.Sort(got)
			require.Equal(t, want, got, "seed %d, prefix %v", seed, prefix)
		}
	}
}
