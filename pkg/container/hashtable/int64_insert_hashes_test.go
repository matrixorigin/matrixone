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

package hashtable

import (
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/stretchr/testify/require"
)

// InsertHashes numbers the keys as they first come, skips the rows whose
// zValue is 0, and keeps the numbers as the table grows past one block.
func TestInt64HashMapInsertHashes(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ht := new(Int64HashMap)
	require.NoError(t, ht.Init(mp))
	defer ht.Free()

	rng := rand.New(rand.NewSource(1))
	numbers := make(map[uint64]uint64)
	const batch = 4096
	hashes := make([]uint64, batch)
	values := make([]uint64, batch)
	zValues := make([]int64, batch)
	for round := range 200 {
		for i := range hashes {
			// Few keys, so that they repeat; hash 0 is a key too.
			hashes[i] = rng.Uint64() % 300_000
			zValues[i] = int64(rng.Intn(10) % 9)
		}
		take := zValues
		if round%2 == 0 {
			take = nil
		}
		require.NoError(t, ht.InsertHashes(take, hashes, values))
		for i, hash := range hashes {
			if take != nil && take[i] == 0 {
				continue
			}
			number, ok := numbers[hash]
			if !ok {
				number = uint64(len(numbers) + 1)
				numbers[hash] = number
			}
			require.Equal(t, number, values[i])
		}
	}
	require.Greater(t, len(ht.cells), 1)
	require.Equal(t, uint64(len(numbers)), ht.Cardinality())
	require.NoError(t, ht.InsertHashes(nil, nil, nil))
}

// A table with a load scale fills its cells as a table that many times its
// size would: eight tables of a sixteenth of the keys each fit in cells of
// 16 MiB, at the load of a 128 MiB table, where one table alone would grow.
func TestLoadScale(t *testing.T) {
	const cells = 1 << 20
	require.Equal(t, uint64(cells/2), scaledMaxElemCnt(cells, intCellSize, 1))
	require.Equal(t, uint64(cells*3/4+cells*3/4/16), scaledMaxElemCnt(cells, intCellSize, 8))
	require.Equal(t, maxElemCnt(cells, strCellSize), scaledMaxElemCnt(cells, strCellSize, 0))

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	for _, scale := range []uint64{1, 8} {
		ht := new(Int64HashMap)
		require.NoError(t, ht.Init(mp))
		ht.SetLoadScale(scale)
		require.NoError(t, ht.ResizeOnDemand(cells*5/8))
		want := uint64(cells)
		if scale == 1 {
			want *= 2
		}
		require.Equal(t, want, ht.cellCnt)
		ht.Free()

		st := new(StringHashMap)
		require.NoError(t, st.Init(mp))
		st.SetLoadScale(scale)
		require.False(t, st.PlanResize(cells*5/8).Noop)
		require.Equal(t, want, st.PlanResize(cells*5/8).TargetCellCount)
		st.Free()
	}
}

// A table with a load scale that cannot grow takes keys up to seven eighths of
// its cells; then it fails as other tables do.
func TestLoadScaleFillsWhenItCannotGrow(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	for _, scale := range []uint64{1, 8} {
		ht := new(Int64HashMap)
		require.NoError(t, ht.Init(mp))
		ht.SetLoadScale(scale)
		ht.SetResizeAdmission(func(ResizePlan) (ResizeReservation, error) {
			return nil, moerr.NewInternalErrorNoCtx("no memory")
		})
		limit := ht.cellCnt - ht.cellCnt/8
		hashes := make([]uint64, limit)
		for i := range hashes {
			hashes[i] = uint64(i) + 1
		}
		values := make([]uint64, limit)
		err := ht.InsertHashes(nil, hashes, values)
		if scale == 1 {
			require.Error(t, err)
			require.Zero(t, ht.Cardinality())
		} else {
			require.NoError(t, err)
			require.Equal(t, limit, ht.Cardinality())
			require.Error(t, ht.InsertHashes(nil, []uint64{limit + 1}, values[:1]))
		}
		ht.Free()
	}
}

// A table with a load scale past its load limit takes keys it holds without
// asking to grow, and grows for those it lacks.
func TestLoadScaleGrowsOnlyForMissingKeys(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ht := new(Int64HashMap)
	require.NoError(t, ht.Init(mp))
	defer ht.Free()
	ht.SetLoadScale(8)
	growths := 0
	refuse := true
	ht.SetResizeAdmission(func(ResizePlan) (ResizeReservation, error) {
		growths++
		if refuse {
			return nil, moerr.NewInternalErrorNoCtx("no memory")
		}
		return nil, nil
	})
	limit := ht.cellCnt - ht.cellCnt/8
	hashes := make([]uint64, limit)
	for i := range hashes {
		hashes[i] = uint64(i) + 1
	}
	values := make([]uint64, limit)
	require.NoError(t, ht.InsertHashes(nil, hashes, values))
	growths = 0
	for range 100 {
		require.NoError(t, ht.InsertHashes(nil, hashes[:32], values[:32]))
	}
	require.Zero(t, growths)
	refuse = false
	require.NoError(t, ht.InsertHashes(nil, []uint64{limit + 1}, values[:1]))
	require.Equal(t, 1, growths)
	require.Equal(t, limit+1, ht.Cardinality())

	st := new(StringHashMap)
	require.NoError(t, st.Init(mp))
	defer st.Free()
	st.SetLoadScale(8)
	st.SetResizeAdmission(func(ResizePlan) (ResizeReservation, error) {
		return nil, moerr.NewInternalErrorNoCtx("no memory")
	})
	states := make([][3]uint64, st.cellCnt-st.cellCnt/8)
	for i := range states {
		states[i] = [3]uint64{uint64(i) + 1, 0, 0}
	}
	values = make([]uint64, len(states))
	require.NoError(t, st.InsertHashStates(nil, states, values))
	require.NoError(t, st.InsertHashStates(nil, states[:32], values[:32]))
	require.Error(t, st.InsertHashStates(nil, [][3]uint64{{uint64(len(states)) + 1}}, values[:1]))
}
