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

package hashmap

import (
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// Inserted by their states, rows group as a StrHashMap that keeps NULL keys
// groups them: -0 with 0, CHAR values with and without trailing spaces, NULL
// with NULL, and a constant column with its value.
func TestRowHasherGroupsAsStrHashMap(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	floats := vector.NewVec(types.T_float64.ToType(), mp)
	chars := vector.NewVec(types.New(types.T_char, 8, 0), mp)
	defer floats.Free(mp)
	defer chars.Free(mp)
	for _, row := range []struct {
		f     float64
		s     string
		fNull bool
	}{
		{0, "a", false}, {math.Copysign(0, -1), "a  ", false}, {1, "a", false}, {0, "b", true},
		{2, "b", true}, {1, "a ", false}, {math.Inf(1), "", false}, {math.Inf(1), "", false},
	} {
		require.NoError(t, vector.AppendFixed(floats, row.f, row.fNull, mp))
		require.NoError(t, vector.AppendBytes(chars, []byte(row.s), false, mp))
	}
	constant, err := vector.NewConstFixed(types.T_int32.ToType(), int32(7), floats.Length(), mp)
	require.NoError(t, err)
	defer constant.Free(mp)
	vecs := []*vector.Vector{floats, chars, constant}
	n := floats.Length()

	m, err := NewStrHashMap(true, mp)
	require.NoError(t, err)
	defer m.Free()
	want, _, err := m.NewIterator().Insert(0, n, vecs)
	require.NoError(t, err)

	hasher := NewRowHasher(mp, nil)
	defer hasher.Free()
	table := &hashtable.StringHashMap{}
	require.NoError(t, table.Init(mp))
	defer table.Free()
	got := make([]uint64, n)
	// In two parts, so that the hasher is reused.
	for _, part := range [][2]int{{0, 3}, {3, n}} {
		states, err := hasher.HashStates(part[0], part[1]-part[0], vecs)
		require.NoError(t, err)
		require.NoError(t, table.InsertHashStates(nil, states, got[part[0]:part[1]]))
	}
	require.Equal(t, want[:n], got)
	require.Equal(t, []uint64{1, 1, 2, 3, 3, 2, 4, 4}, got)
}
