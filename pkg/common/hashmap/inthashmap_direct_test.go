// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package hashmap

import (
	"bytes"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// planAndCommit runs one transactional unit the way the group operator does.
func planAndCommit(
	t *testing.T,
	m *IntHashMap,
	itr TransactionalIterator,
	plan *InsertPlan,
	start, count int,
	vecs []*vector.Vector,
) []uint64 {
	t.Helper()
	require.NoError(t, itr.PreviewInsert(start, count, vecs, m.GroupCount(), plan))
	require.NoError(t, m.PreAlloc(plan.NewGroups()))
	values, _, err := itr.CommitPreview(plan)
	require.NoError(t, err)
	return append([]uint64(nil), values...)
}

func TestIntHashMapDirectIndexMatchesHashTable(t *testing.T) {
	mp := mpool.MustNewZero()
	// Clustered keys with repeats, then keys too sparse for the direct index,
	// then clustered keys again.
	var keys []int64
	for key := int64(0); key < 12000; key++ {
		keys = append(keys, key*4, key*4)
	}
	for row := int64(1); row <= 256; row++ {
		keys = append(keys, row<<40)
	}
	for key := int64(0); key < 3000; key++ {
		keys = append(keys, 1<<30+key, key*4)
	}
	single := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(single, keys, nil, mp))
	defer single.Free(mp)
	// Two INT columns pack into one H8 key, the second above the first.
	left, right := vector.NewVec(types.T_int32.ToType(), mp), vector.NewVec(types.T_int32.ToType(), mp)
	for _, key := range keys {
		require.NoError(t, vector.AppendFixed(left, int32(key%1000), false, mp))
		require.NoError(t, vector.AppendFixed(right, int32(key/1000), false, mp))
	}
	defer left.Free(mp)
	defer right.Free(mp)

	for name, vecs := range map[string][]*vector.Vector{
		"one BIGINT": {single},
		"two INT":    {left, right},
	} {
		t.Run(name, func(t *testing.T) {
			hashed, err := NewIntHashMap(false, mp)
			require.NoError(t, err)
			defer hashed.Free()
			direct, err := NewIntHashMap(false, mp)
			require.NoError(t, err)
			defer direct.Free()
			require.NoError(t, direct.EnableDirectIndex())
			hashedItr, directItr := hashed.NewTransactionalIterator(), direct.NewTransactionalIterator()
			var hashedPlan, directPlan InsertPlan

			wasDirect := true
			for start := 0; start < len(keys); start += UnitLimit {
				count := min(UnitLimit, len(keys)-start)
				want := planAndCommit(t, hashed, hashedItr, &hashedPlan, start, count, vecs)
				got := planAndCommit(t, direct, directItr, &directPlan, start, count, vecs)
				require.Equal(t, want, got, "rows %d+%d", start, count)
				require.Equal(t, hashed.GroupCount(), direct.GroupCount())
				// Once in the hash table the keys stay there.
				require.False(t, direct.DirectIndexed() && !wasDirect)
				wasDirect = direct.DirectIndexed()
				if start == 0 || name == "one BIGINT" && start+count <= 24000 {
					// Clustered keys stay direct until the sparse ones.
					require.True(t, direct.DirectIndexed(), "rows %d+%d", start, count)
				}
				if start%(16*UnitLimit) == 0 {
					wantFound, _, err := hashedItr.Find(start, count, vecs)
					require.NoError(t, err)
					wantFound = append([]uint64(nil), wantFound...)
					gotFound, _, err := directItr.Find(start, count, vecs)
					require.NoError(t, err)
					require.Equal(t, wantFound, gotFound)
				}
			}
			require.False(t, direct.DirectIndexed(), "the sparse keys must move the map")
			require.Equal(t,
				hashed.FillGroupHashes(make([]uint64, hashed.GroupCount())),
				direct.FillGroupHashes(make([]uint64, direct.GroupCount())))
		})
	}
}

func TestIntHashMapDirectIndexKeepsHashTableContracts(t *testing.T) {
	mp := mpool.MustNewZero()
	input := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(input, []int64{5, 6, 5, 7}, nil, mp))
	defer input.Free(mp)
	newDirect := func() (*IntHashMap, TransactionalIterator) {
		m, err := NewIntHashMap(false, mp)
		require.NoError(t, err)
		require.NoError(t, m.EnableDirectIndex())
		return m, m.NewTransactionalIterator()
	}

	t.Run("NULL markers and NaN rejection exclude it", func(t *testing.T) {
		nullable, err := NewIntHashMap(true, mp)
		require.NoError(t, err)
		defer nullable.Free()
		require.ErrorIs(t, nullable.EnableDirectIndex(), mpool.ErrAllocationAccountInvalid)
		m, _ := newDirect()
		defer m.Free()
		require.ErrorIs(t, m.SetRejectNaN(), mpool.ErrAllocationAccountInvalid)
	})

	t.Run("an unplanned insert moves the keys first", func(t *testing.T) {
		m, itr := newDirect()
		defer m.Free()
		var plan InsertPlan
		require.Equal(t, []uint64{1, 2, 1, 3}, planAndCommit(t, m, itr, &plan, 0, 4, []*vector.Vector{input}))
		values, _, err := itr.Insert(1, 3, []*vector.Vector{input})
		require.NoError(t, err)
		require.Equal(t, []uint64{2, 1, 3}, values)
		require.False(t, m.DirectIndexed())
		require.Equal(t, uint64(3), m.GroupCount())
	})

	t.Run("a serialized map reads back as the hash table", func(t *testing.T) {
		m, itr := newDirect()
		defer m.Free()
		var plan InsertPlan
		planAndCommit(t, m, itr, &plan, 0, 4, []*vector.Vector{input})
		var buf bytes.Buffer
		_, err := m.WriteTo(&buf)
		require.NoError(t, err)
		var read IntHashMap
		_, err = read.UnmarshalFrom(&buf, mp)
		require.NoError(t, err)
		defer read.Free()
		values, _, err := read.NewIterator().Find(0, 4, []*vector.Vector{input})
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 2, 1, 3}, values)
	})
}

func TestIntHashMapDirectIndexFallsBackWhenPagesDoNotFit(t *testing.T) {
	// The first unit needs two pages, which do not fit; the hash table does.
	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := registry.Open(hashtable.Int64HashMapInitialAllocationBytes() + 1024)
	require.NoError(t, err)
	selection, err := hashtable.NewAllocationAccountSelection(account, 1, 24, 25)
	require.NoError(t, err)
	mp := mpool.MustNewZero()
	m, err := NewIntHashMapWithAllocation(false, mp, selection)
	require.NoError(t, err)
	require.NoError(t, m.EnableDirectIndex())
	require.Zero(t, account.Snapshot().Used)

	keys := make([]int64, UnitLimit)
	for row := range keys {
		keys[row] = int64(row) * 64
	}
	input := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(input, keys, nil, mp))
	defer input.Free(mp)
	var plan InsertPlan
	values := planAndCommit(t, m, m.NewTransactionalIterator(), &plan, 0, UnitLimit, []*vector.Vector{input})
	for row, value := range values {
		require.Equal(t, uint64(row+1), value)
	}
	require.False(t, m.DirectIndexed())
	require.Equal(t, uint64(UnitLimit), m.GroupCount())

	m.Free()
	snapshot, first, err := registry.CompleteTerminal(account)
	require.NoError(t, err)
	require.True(t, first)
	require.Zero(t, snapshot.Used)
}

// BenchmarkIntHashMapGroupInsert runs the group operator's insert units over
// 4M rows, 1M groups: in key order as in a primary-key scan, in eight
// interleaved runs, and in random order, which the direct index leaves.
func BenchmarkIntHashMapGroupInsert(b *testing.B) {
	const rows = 1 << 22
	mp := mpool.MustNewZero()
	ordered := make([]int64, rows)
	for row := range ordered {
		ordered[row] = int64(row) / 4 * 4
	}
	interleaved := make([]int64, rows)
	for row := range interleaved {
		run, offset := row%8, row/8
		interleaved[row] = int64(run*rows/8+offset) / 4 * 4
	}
	random := append([]int64(nil), ordered...)
	state := uint64(1)
	for row := len(random) - 1; row > 0; row-- {
		state = state*6364136223846793005 + 1442695040888963407
		other := int(state>>33) % (row + 1)
		random[row], random[other] = random[other], random[row]
	}
	for _, input := range []struct {
		name string
		keys []int64
	}{{"ordered", ordered}, {"interleaved", interleaved}, {"random", random}} {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		if err := vector.AppendFixedList(vec, input.keys, nil, mp); err != nil {
			b.Fatal(err)
		}
		vecs := []*vector.Vector{vec}
		for _, direct := range []bool{false, true} {
			name := input.name + "/hash"
			if direct {
				name = input.name + "/direct"
			}
			b.Run(name, func(b *testing.B) {
				b.SetBytes(rows * 8)
				for range b.N {
					m, err := NewIntHashMap(false, mp)
					if err != nil {
						b.Fatal(err)
					}
					if direct {
						if err = m.EnableDirectIndex(); err != nil {
							b.Fatal(err)
						}
					}
					itr := m.NewTransactionalIterator()
					var plan InsertPlan
					for start := 0; start < rows; start += UnitLimit {
						if err = itr.PreviewInsert(start, UnitLimit, vecs, m.GroupCount(), &plan); err != nil {
							b.Fatal(err)
						}
						if err = m.PreAlloc(plan.NewGroups()); err != nil {
							b.Fatal(err)
						}
						if _, _, err = itr.CommitPreview(&plan); err != nil {
							b.Fatal(err)
						}
					}
					m.Free()
				}
			})
		}
		vec.Free(mp)
	}
}
