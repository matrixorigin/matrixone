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

package tables

import (
	"context"
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/data"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/stretchr/testify/require"
)

type tombstoneScanCounter struct {
	data.Object
	scans       int
	batch       *batch.BatchWithDeletes
	batchOnScan int
	err         error
	errorOnScan int
}

func (counter *tombstoneScanCounter) CollectObjectTombstoneInRange(
	_ context.Context,
	_ types.TS,
	_ types.TS,
	_ *types.Objectid,
	bat **batch.BatchWithDeletes,
	_ *mpool.MPool,
	_ *containers.VectorPool,
) error {
	counter.scans++
	if counter.batch != nil && counter.scans == counter.batchOnScan {
		*bat = counter.batch
	}
	if counter.scans == counter.errorOnScan {
		return counter.err
	}
	return nil
}

func TestTombstoneRangeScanFallsBackForUninitializedZoneMap(t *testing.T) {
	for _, tc := range []struct {
		name       string
		initialize bool
		wantScans  int
	}{
		{name: "unknown summary scans candidate", wantScans: 1},
		{name: "known nonmatching summary prunes candidate", initialize: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := catalog.MockCatalog(nil)
			defer c.Close()
			db, err := c.CreateDBEntry("db", "", "", nil)
			require.NoError(t, err)
			table, err := db.CreateTableEntry(catalog.MockSchema(1, 0), nil, nil)
			require.NoError(t, err)

			targetID := objectio.NewObjectid()
			id := objectio.NewObjectid()
			stats := objectio.NewObjectStatsWithObjectID(&id, true, false, false)
			if tc.initialize {
				zm := index.NewZM(types.T_Rowid, 0)
				otherID := objectio.NewObjectid()
				zm.Update(types.NewRowIDWithObjectIDBlkNumAndRowID(otherID, 0, 0))
				require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(stats, zm))
			}
			dataObject := &tombstoneScanCounter{}
			entry, err := table.CreateCommittedObject(
				types.BuildTS(1, 0),
				&objectio.CreateObjOpt{Stats: stats, IsTombstone: true},
				func(*catalog.ObjectEntry) data.Object { return dataObject },
			)
			require.NoError(t, err)
			catalog.MockDroppedObjectEntry2List(entry, types.BuildTS(3, 0))

			bat, err := TombstoneRangeScanByObject(
				context.Background(),
				table,
				targetID,
				types.BuildTS(2, 0),
				types.BuildTS(4, 0),
				nil,
				nil,
			)
			require.NoError(t, err)
			if bat != nil {
				bat.Close()
			}
			require.Nil(t, bat)
			require.Equal(t, tc.wantScans, dataObject.scans)
		})
	}
}

func TestTombstoneRangeScanClosesPartialBatchOnError(t *testing.T) {
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(1, 0), nil, nil)
	require.NoError(t, err)

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	partial := batch.NewBatchWithDeletes(0)
	defer partial.Close()
	values := vector.NewVec(types.T_int64.ToType(), mp)
	values.MustAppendValue(int64(1), false)
	partial.AddVector(values)

	dataObject := &tombstoneScanCounter{
		batch:       partial,
		batchOnScan: 1,
		err:         errors.New("injected scan failure"),
		errorOnScan: 2,
	}
	for i := uint64(1); i <= 2; i++ {
		id := objectio.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&id, false, false, true)
		_, err = table.CreateCommittedObject(
			types.BuildTS(int64(i), 0),
			&objectio.CreateObjOpt{Stats: stats, IsTombstone: true},
			func(*catalog.ObjectEntry) data.Object { return dataObject },
		)
		require.NoError(t, err)
	}

	bat, err := TombstoneRangeScanByObject(
		context.Background(), table, objectio.NewObjectid(), types.TS{}, types.BuildTS(2, 0), nil, nil,
	)
	require.EqualError(t, err, "injected scan failure")
	require.Nil(t, bat)
	require.Equal(t, 2, dataObject.scans, "one candidate builds output before the next fails")
	require.Nil(t, partial.Vecs[0], "the partially built batch must be closed on error")
	require.Zero(t, mp.CurrNB())
}

func TestTombstoneRangeScanReturnsErrorWhenObjectDataIsUnavailable(t *testing.T) {
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(1, 0), nil, nil)
	require.NoError(t, err)

	id := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, false, false, true)
	_, err = table.CreateCommittedObject(
		types.BuildTS(1, 0),
		&objectio.CreateObjOpt{Stats: stats, IsTombstone: true},
		nil,
	)
	require.NoError(t, err)

	bat, err := TombstoneRangeScanByObject(
		context.Background(), table, objectio.NewObjectid(), types.TS{}, types.BuildTS(2, 0), nil, nil,
	)
	require.ErrorContains(t, err, "tombstone object data is unavailable")
	require.Nil(t, bat)
}

func TestTombstoneRangeScanKeepsOlderAppendableCandidates(t *testing.T) {
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(1, 0), nil, nil)
	require.NoError(t, err)

	oldID := objectio.NewObjectid()
	oldStats := objectio.NewObjectStatsWithObjectID(&oldID, true, false, false)
	oldData := &tombstoneScanCounter{}
	_, err = table.CreateCommittedObject(
		types.BuildTS(1, 0),
		&objectio.CreateObjOpt{Stats: oldStats, IsTombstone: true},
		func(*catalog.ObjectEntry) data.Object { return oldData },
	)
	require.NoError(t, err)

	newerID := objectio.NewObjectid()
	newerStats := objectio.NewObjectStatsWithObjectID(&newerID, true, false, false)
	newer, err := table.CreateCommittedObject(
		types.BuildTS(2, 0),
		&objectio.CreateObjOpt{Stats: newerStats, IsTombstone: true},
		nil,
	)
	require.NoError(t, err)
	catalog.MockDroppedObjectEntry2List(newer, types.BuildTS(3, 0))

	targetID := objectio.NewObjectid()
	bat, err := TombstoneRangeScanByObject(
		context.Background(),
		table,
		targetID,
		types.BuildTS(4, 0),
		types.BuildTS(5, 0),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Nil(t, bat)
	// Object creation order does not order later append commits. Even though
	// the newer object's lifetime precedes start, the older appendable object
	// can still contain rows committed in the requested range.
	require.Equal(t, 1, oldData.scans)
}

func TestTombstoneRangeScanKeepsNonAppendableCNSourceAfterDrop(t *testing.T) {
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(1, 0), nil, nil)
	require.NoError(t, err)

	targetID := objectio.NewObjectid()
	sourceID := objectio.NewObjectid()
	sourceStats := objectio.NewObjectStatsWithObjectID(&sourceID, false, false, true)
	zm := index.NewZM(types.T_Rowid, 0)
	zm.Update(types.NewRowIDWithObjectIDBlkNumAndRowID(targetID, 0, 0))
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(sourceStats, zm))
	sourceData := &tombstoneScanCounter{}
	source, err := table.CreateCommittedObject(
		types.BuildTS(1, 0),
		&objectio.CreateObjOpt{Stats: sourceStats, IsTombstone: true},
		func(*catalog.ObjectEntry) data.Object { return sourceData },
	)
	require.NoError(t, err)
	catalog.MockDroppedObjectEntry2List(source, types.BuildTS(4, 0))

	bat, err := TombstoneRangeScanByObject(
		context.Background(),
		table,
		targetID,
		types.TS{},
		types.BuildTS(3, 0),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Nil(t, bat)
	require.Equal(t, 1, sourceData.scans)

	sourceData.scans = 0
	bat, err = TombstoneRangeScanByObject(
		context.Background(),
		table,
		targetID,
		types.TS{},
		types.BuildTS(4, 0),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Nil(t, bat)
	require.Equal(t, 1, sourceData.scans)
}

func TestTombstoneRangeScanUsesCNSourceWhenTNReplacementCommitsInsideRange(t *testing.T) {
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(1, 0), nil, nil)
	require.NoError(t, err)

	targetID := objectio.NewObjectid()
	newStats := func(cnCreated bool) *objectio.ObjectStats {
		id := objectio.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&id, false, false, cnCreated)
		zm := index.NewZM(types.T_Rowid, 0)
		zm.Update(types.NewRowIDWithObjectIDBlkNumAndRowID(targetID, 0, 0))
		require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(stats, zm))
		return stats
	}

	sourceData := &tombstoneScanCounter{}
	source, err := table.CreateCommittedObject(
		types.BuildTS(3, 0),
		&objectio.CreateObjOpt{Stats: newStats(true), IsTombstone: true},
		func(*catalog.ObjectEntry) data.Object { return sourceData },
	)
	require.NoError(t, err)
	catalog.MockDroppedObjectEntry2List(source, types.BuildTS(4, 0))

	replacementData := &tombstoneScanCounter{}
	_, err = table.CreateCommittedObject(
		types.BuildTS(4, 0),
		&objectio.CreateObjOpt{Stats: newStats(false), IsTombstone: true},
		func(*catalog.ObjectEntry) data.Object { return replacementData },
	)
	require.NoError(t, err)

	bat, err := TombstoneRangeScanByObject(
		context.Background(),
		table,
		targetID,
		types.BuildTS(2, 0),
		types.BuildTS(3, 0),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Nil(t, bat)
	require.Equal(t, 1, sourceData.scans)
	require.Zero(t, replacementData.scans)

	sourceData.scans = 0

	bat, err = TombstoneRangeScanByObject(
		context.Background(),
		table,
		targetID,
		types.BuildTS(2, 0),
		types.BuildTS(5, 0),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Nil(t, bat)
	require.Equal(t, 1, sourceData.scans)
	require.Zero(t, replacementData.scans)
}

func TestTombstoneRangeScanUsesCNReplacementAfterCNRewrite(t *testing.T) {
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(1, 0), nil, nil)
	require.NoError(t, err)

	targetID := objectio.NewObjectid()
	newStats := func() *objectio.ObjectStats {
		id := objectio.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&id, false, false, true)
		zm := index.NewZM(types.T_Rowid, 0)
		zm.Update(types.NewRowIDWithObjectIDBlkNumAndRowID(targetID, 0, 0))
		require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(stats, zm))
		return stats
	}

	sourceData := &tombstoneScanCounter{}
	source, err := table.CreateCommittedObject(
		types.BuildTS(3, 0),
		&objectio.CreateObjOpt{Stats: newStats(), IsTombstone: true},
		func(*catalog.ObjectEntry) data.Object { return sourceData },
	)
	require.NoError(t, err)
	droppedSource := catalog.MockDroppedObjectEntry2List(source, types.BuildTS(4, 0))
	objectio.SetObjectStatsCNDeleted(&droppedSource.ObjectStats, true)

	replacementData := &tombstoneScanCounter{}
	_, err = table.CreateCommittedObject(
		types.BuildTS(4, 0),
		&objectio.CreateObjOpt{Stats: newStats(), IsTombstone: true},
		func(*catalog.ObjectEntry) data.Object { return replacementData },
	)
	require.NoError(t, err)

	bat, err := TombstoneRangeScanByObject(
		context.Background(),
		table,
		targetID,
		types.BuildTS(2, 0),
		types.BuildTS(3, 0),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Nil(t, bat)
	require.Equal(t, 1, sourceData.scans)
	require.Zero(t, replacementData.scans)

	sourceData.scans = 0

	bat, err = TombstoneRangeScanByObject(
		context.Background(),
		table,
		targetID,
		types.BuildTS(2, 0),
		types.BuildTS(5, 0),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Nil(t, bat)
	require.Zero(t, sourceData.scans)
	require.Equal(t, 1, replacementData.scans)
}

func TestTombstoneRangeScanSkipsCNSourceRemovedWithoutReplacement(t *testing.T) {
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(1, 0), nil, nil)
	require.NoError(t, err)

	targetID := objectio.NewObjectid()
	sourceID := objectio.NewObjectid()
	sourceStats := objectio.NewObjectStatsWithObjectID(&sourceID, false, false, true)
	zm := index.NewZM(types.T_Rowid, 0)
	zm.Update(types.NewRowIDWithObjectIDBlkNumAndRowID(targetID, 0, 0))
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(sourceStats, zm))
	sourceData := &tombstoneScanCounter{}
	source, err := table.CreateCommittedObject(
		types.BuildTS(3, 0),
		&objectio.CreateObjOpt{Stats: sourceStats, IsTombstone: true},
		func(*catalog.ObjectEntry) data.Object { return sourceData },
	)
	require.NoError(t, err)
	droppedSource := catalog.MockDroppedObjectEntry2List(source, types.BuildTS(4, 0))
	objectio.SetObjectStatsCNDeleted(&droppedSource.ObjectStats, true)

	bat, err := TombstoneRangeScanByObject(
		context.Background(),
		table,
		targetID,
		types.BuildTS(2, 0),
		types.BuildTS(5, 0),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Nil(t, bat)
	require.Zero(t, sourceData.scans)
}
