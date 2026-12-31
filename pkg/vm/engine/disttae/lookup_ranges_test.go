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

package disttae

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/stretchr/testify/require"
)

func TestLookupBlockBudget(t *testing.T) {
	// The filtered scan reads the packed key and the primary key column.
	// Binary keys are rejected by the planner even if a block would fit.
	for _, tc := range []struct {
		full, pk uint64
		blocks   int
	}{
		{1, 24, 0}, {2, 24, 0}, {4, 24, 1}, {8, 24, 2},
		{8, 8, 4}, {8, 1, 5},
	} {
		w := LookupWidths{Full: tc.full, Filtered: types.VarlenaSize + tc.pk}
		require.Equal(t, tc.blocks, w.BlockBudget(1<<20), "widths=%v", w)
		rows := 4 * 8 * objectio.BlockMaxRows * w.Filtered / w.Full
		require.Equal(t, 3, w.BlockBudget(rows-1))
		require.Equal(t, 4, w.BlockBudget(rows))
		require.Equal(t, 512, w.BlockBudget(1<<32))
	}
}

func TestLookupSnapshotHasRows(t *testing.T) {
	widths := LookupWidths{Full: 8, Filtered: 8}
	part := logtailreplay.NewPartitionState("", false, 42, false)
	ts := types.BuildTS(2, 0)
	require.Zero(t, lookupBudget(nil, ts, widths))
	add := func(at int64, rows uint32, appendable, tombstone bool) {
		id := types.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&id, appendable, false, false)
		require.NoError(t, objectio.SetObjectStatsRowCnt(stats, rows))
		require.NoError(t, objectio.SetObjectStatsSize(stats, 1))
		require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, (rows+objectio.BlockMaxRows-1)/objectio.BlockMaxRows))
		require.NoError(t, part.HandleObjectEntry(t.Context(), nil, objectio.ObjectEntry{ObjectStats: *stats, CreateTime: types.BuildTS(at, 0)}, tombstone))
	}
	// Future rows and an appendable object cannot fund a scan, even
	// when the estimated size of the table is arbitrarily large.
	add(1, 32*objectio.BlockMaxRows-1, false, false)
	add(3, 100*objectio.BlockMaxRows, false, false)
	add(1, objectio.BlockMaxRows, true, false)
	require.Zero(t, lookupBudget(part, ts, widths))
	add(1, 1, false, false)
	require.Equal(t, 4, lookupBudget(part, ts, widths))
	require.Equal(t, 1, lookupBudget(part, ts, LookupWidths{Full: 8, Filtered: 32}))
	add(1, 1, false, true)
	require.Zero(t, lookupBudget(part, ts, widths))
}

func TestLimitLookupBlocks(t *testing.T) {
	filter := limitLookupBlocks(func(i int, _ objectio.BlockObject, _ objectio.BloomFilter) (bool, bool, error) {
		return false, i%2 == 0, nil
	}, 2)
	for i := range 5 {
		stop, match, err := filter(i, nil, nil)
		require.False(t, stop)
		if i == 4 {
			require.ErrorIs(t, err, errLookupBudget)
		} else {
			require.NoError(t, err)
			require.Equal(t, i%2 == 0, match)
		}
	}
}

func TestTryLookupRangesCumulativeBudget(t *testing.T) {
	tbl, eng, fs, keys := newPersistedPKCheckTableBlocks(t, types.T_int64, false, 2, false)
	ctx := tbl.proc.Load().Ctx
	tbl.tableDef.Cols[0].Primary = true
	tbl.db.op.SetSnapshotTS(types.BuildTS(50, 0).ToTimestamp())
	tbl.getTxn().readOnly.Store(true)
	rel := &txnTableDelegate{origin: tbl}

	// Two real blocks contain key 7. A disjoint object funds a two-block
	// budget but must never be opened, so it needs no backing file.
	id := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, false, true, false)
	require.NoError(t, objectio.SetObjectStatsRowCnt(stats, 64*objectio.BlockMaxRows))
	require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 64))
	require.NoError(t, objectio.SetObjectStatsSize(stats, 1))
	zm := index.NewZM(types.T_int64, 0)
	require.NoError(t, zm.Update(int64(1000)))
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(stats, zm))
	part := eng.GetOrCreateLatestPart(ctx, uint64(tbl.accountId), tbl.db.databaseId, tbl.tableId)
	state, done := part.MutateState()
	err := state.HandleObjectEntry(ctx, fs, objectio.ObjectEntry{ObjectStats: *stats, CreateTime: types.BuildTS(40, 0)}, false)
	done()
	require.NoError(t, err)

	col := plan.NewColExpr(tbl.tableDef.Cols[0].Typ, 0, 0, "pk")
	data, err := keys.Vecs[0].MarshalBinary()
	require.NoError(t, err)
	filter := util.MakeInExpr(ctx, col, 1, data, false)
	widths := LookupWidths{Full: 8, Filtered: 32}
	require.Equal(t, 2, lookupBudget(part.Snapshot(), types.BuildTS(50, 0), widths))
	for _, scanned := range []int{0, 1, 2} {
		data, err := TryLookupRanges(ctx, rel, []*plan.Expr{filter}, widths, scanned)
		require.NoError(t, err)
		if scanned == 0 {
			require.NotNil(t, data)
			require.Equal(t, 3, data.DataCnt(), "two matching blocks plus the in-memory marker")
		} else {
			require.Nil(t, data, "a partial range list would lose matches")
		}
	}
}
