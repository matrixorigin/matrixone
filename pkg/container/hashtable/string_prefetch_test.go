// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package hashtable

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/stretchr/testify/require"
)

// pairKeys returns n keys of two BIGINT columns, from the first-th on.
func pairKeys(first, n int) [][]byte {
	buf, keys := make([]byte, 16*n), make([][]byte, n)
	for i := range keys {
		keys[i] = buf[16*i : 16*i+16]
		binary.LittleEndian.PutUint64(keys[i], uint64(first+i)*0x9e3779b97f4a7c15)
		binary.LittleEndian.PutUint64(keys[i][8:], uint64(first+i))
	}
	return keys
}

// A table of several blocks prefetches its cells in groups of probeGroup. The
// mappings must be those of one insert after the other, for batches around the
// group size, with repeated keys, with rows to skip and with missing keys.
func TestStringHashMapPrefetchedBatchesMatchSequential(t *testing.T) {
	const distinct = 200_000
	for _, batch := range []int{1, probeGroup - 1, probeGroup, probeGroup + 1, 2*probeGroup + 3, 256} {
		for _, ring := range []bool{false, true} {
			t.Run(fmt.Sprintf("batch %d ring %v", batch, ring), func(t *testing.T) {
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				ht := new(StringHashMap)
				require.NoError(t, ht.Init(mp))
				defer ht.Free()
				require.NoError(t, ht.ResizeOnDemand(distinct))
				require.Greater(t, len(ht.cells), 1, "the table has several blocks")

				want := make(map[int]uint64)
				states, values, zValues := make([][3]uint64, batch), make([]uint64, batch), make([]int64, batch)
				for first := 0; first < 4_000; first += batch/2 + 1 { // half of a batch repeats the one before
					keys := pairKeys(first, batch)
					for i := range zValues {
						values[i], zValues[i] = 0, int64((first+i)%3)
					}
					if ring {
						require.NoError(t, ht.InsertStringBatchWithRing(zValues, states, keys, values))
					} else {
						require.NoError(t, ht.InsertStringBatch(states, keys, values))
					}
					for i := range keys {
						if ring && zValues[i] == 0 {
							require.Zero(t, values[i])
							continue
						}
						if want[first+i] == 0 {
							want[first+i] = uint64(len(want) + 1)
						}
						require.Equal(t, want[first+i], values[i])
					}
				}
				require.Equal(t, uint64(len(want)), ht.Cardinality())
				for first := 0; first < 8_000; first += batch { // the second half is missing
					ht.FindStringBatch(states, pairKeys(first, batch), values)
					for i, value := range values {
						require.Equal(t, want[first+i], value)
					}
				}
				require.Equal(t, uint64(len(want)), ht.Cardinality())
			})
		}
	}
}

func BenchmarkStringHashMapPairKeys(b *testing.B) {
	defer mpool.CheckPrefetch(mpool.CheckPrefetch(false)) // TestMain turns on this check, which costs far more than a probe
	const batch = 256
	for _, rows := range []int{1 << 8, 1 << 12, 1 << 16, 1 << 19, 1 << 22} {
		keys := make([][][]byte, 0, rows/batch)
		for i := range rows / batch {
			// Probe in an order that has nothing to do with the insert order.
			keys = append(keys, pairKeys(i*batch, batch))
		}
		build := func(b *testing.B, mp *mpool.MPool) *StringHashMap {
			ht := new(StringHashMap)
			require.NoError(b, ht.Init(mp))
			require.NoError(b, ht.ResizeOnDemand(uint64(rows)))
			states, values := make([][3]uint64, batch), make([]uint64, batch)
			for _, k := range keys {
				require.NoError(b, ht.InsertStringBatch(states, k, values))
			}
			return ht
		}
		b.Run(fmt.Sprintf("build/rows=%d", rows), func(b *testing.B) {
			mp := mpool.MustNewZero()
			for b.Loop() {
				build(b, mp).Free()
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(rows), "ns/row")
		})
		b.Run(fmt.Sprintf("find/rows=%d", rows), func(b *testing.B) {
			ht := build(b, mpool.MustNewZero())
			defer ht.Free()
			states, values := make([][3]uint64, batch), make([]uint64, batch)
			n := 0
			for b.Loop() {
				ht.FindStringBatch(states, keys[n%len(keys)], values)
				n++
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/batch, "ns/row")
		})
	}
}
