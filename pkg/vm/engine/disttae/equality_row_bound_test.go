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

package disttae

import (
	"github.com/stretchr/testify/require"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
)

func TestEqualityDomainBlockBound(t *testing.T) {
	// Exercise both ends and the interior of signed ranges including nulls.
	for _, values := range [][]int32{{0, 0, 0, 1}, {-2, -1, -2, 2}, {0, 0}, {-1, 1}, {-2147483648, 2147483647}} {
		zm := index.NewZM(types.T_int32, 0)
		var sum int64
		for _, x := range values {
			require.NoError(t, zm.Update(x))
			sum += int64(x)
		}
		zm.SetSum(types.EncodeInt64(&sum))
		col := objectio.BuildColumnMeta()
		col.SetZoneMap(zm)
		col.SetNullCnt(1)
		for _, v := range values {
			d := equalityDomain{value: int64(v)}
			actual := uint64(1)
			for _, x := range values {
				if x != v {
					actual++
				}
			}
			n := d.nonMatches(col, uint32(len(values)+1))
			require.LessOrEqual(t, n, actual)
			if sum == 0 {
				require.Zero(t, n)
			}
			if len(values) == 4 && values[0] == 0 {
				require.Equal(t, actual, n)
			}
		}
	}
}

func TestEqualityDomainLiveKeys(t *testing.T) {
	var d equalityDomain
	for i, record := range []struct{ rows, known uint32 }{{120000, 119760}, {90000, 180}, {90000, 89820}} {
		var id types.Objectid
		id[0] = byte(i + 1)
		stats := objectio.NewObjectStatsWithObjectID(&id, false, true, true)
		zm := index.NewZM(types.T_int32, 0)
		require.NoError(t, zm.Update(int32(0)))
		require.NoError(t, zm.Update(int32(record.rows-1)))
		require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(stats, zm))
		require.NoError(t, objectio.SetObjectStatsRowCnt(stats, record.rows))
		require.True(t, d.add(objectio.ObjectEntry{ObjectStats: *stats}, uint64(record.known)))
	}
	// A wide range may touch both older objects. Duplicates must only
	// reduce confidence, never create additional nonmatches.
	var del objectio.ObjectEntry
	zm := index.NewZM(types.T_Rowid, 0)
	for _, id := range []byte{1, 2} {
		var row types.Rowid
		row[0] = id
		require.NoError(t, zm.Update(row))
	}
	require.NoError(t, objectio.SetObjectStatsRowCnt(&del.ObjectStats, 90000))
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(&del.ObjectStats, zm))
	d.discount(del)
	bound, total := d.estimate(0, 0)
	require.Equal(t, uint64(420), bound)
	require.Equal(t, uint64(120000), total)
	d.discount(del)
	weak, _ := d.estimate(10, 5)
	require.Equal(t, uint64(30195), weak)
	d.discount(objectio.ObjectEntry{})
	_, total = d.estimate(0, 0)
	require.Zero(t, total)
}
