// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package hashtable

import (
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

// Batches planned on a table of several segments get the mappings of a
// sequential insert, for every batch length around the prefetched group, with
// hits, new keys, repeats within the batch and skipped rows. TestMain checks
// that every prefetched address belongs to the table.
func TestPlanInsertOnSegmentedTablesMatchesSequentialInsert(t *testing.T) {
	const preload = 300_000
	for _, useRing := range []bool{false, true} {
		mp := mpool.MustNewNoLock(t.Name())
		ints, strs := new(Int64HashMap), new(StringHashMap)
		require.NoError(t, ints.Init(mp))
		require.NoError(t, strs.Init(mp))
		rng := rand.New(rand.NewSource(35))
		mapped := make(map[uint64]uint64, preload)
		var known []uint64

		insert := func(n, newOf8 int) {
			require.NoError(t, ints.ResizeOnDemand(n))
			require.NoError(t, strs.ResizeOnDemand(uint64(n)))
			hashes, states, ring := make([]uint64, n), make([][3]uint64, n), make([]int64, n)
			want, base := make([]uint64, n), uint64(len(mapped))
			for i := range hashes {
				switch {
				case i > 0 && rng.Intn(8) == 0:
					hashes[i] = hashes[rng.Intn(i)]
				case len(known) == 0 || rng.Intn(8) < newOf8:
					hashes[i] = rng.Uint64() | 1
				default:
					hashes[i] = known[rng.Intn(len(known))]
				}
				states[i] = [3]uint64{hashes[i], ^hashes[i], 7}
				if ring[i] = 1; useRing && rng.Intn(5) == 0 {
					ring[i] = 0
					continue
				}
				if _, ok := mapped[hashes[i]]; !ok {
					mapped[hashes[i]] = uint64(len(mapped)) + 1
					known = append(known, hashes[i])
				}
				want[i] = mapped[hashes[i]]
			}

			values, slots, inserted := make([]uint64, n), make([]uint64, n), make([]uint8, n)
			groups, version, complete, err := ints.PlanInsertBatch(
				n, base, ring, hashes, nil, values, slots, inserted, useRing, true)
			require.NoError(t, err)
			require.True(t, complete)
			require.Equal(t, uint64(len(mapped))-base, groups)
			require.Equal(t, want, values)
			require.NoError(t, ints.CommitInsertBatchPlan(version, base, hashes, values, slots, inserted))

			groups, version, complete, err = strs.PlanInsertStringBatch(
				base, ring, states, values, slots, inserted, useRing)
			require.NoError(t, err)
			require.True(t, complete)
			require.Equal(t, uint64(len(mapped))-base, groups)
			require.Equal(t, want, values)
			require.NoError(t, strs.CommitInsertStringBatchPlan(version, base, states, values, slots, inserted))
		}
		for len(mapped) < preload {
			insert(256, 8)
		}
		require.Greater(t, len(ints.cells), 1)
		require.Greater(t, len(strs.cells), 1)
		for _, n := range []int{1, probeGroup - 1, probeGroup, probeGroup + 1, 2 * probeGroup, 2*probeGroup + 1, 255, 256} {
			for _, newOf8 := range []int{0, 4, 8} {
				insert(n, newOf8)
			}
		}
		ints.Free()
		strs.Free()
		require.Zero(t, mp.CurrNB())
		mpool.DeleteMPool(mp)
	}
}
