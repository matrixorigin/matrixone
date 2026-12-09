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
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/data"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/require"
)

type tombstoneScanCounter struct {
	data.Object
	scans       int
	batch       *containers.Batch
	batchOnScan int
	err         error
	errorOnScan int
}

func (counter *tombstoneScanCounter) CollectObjectTombstoneInRange(
	_ context.Context,
	_ types.TS,
	_ types.TS,
	_ *types.Objectid,
	bat **containers.Batch,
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

func TestTombstoneRangeScanClosesPartialBatchOnError(t *testing.T) {
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(1, 0), nil, nil)
	require.NoError(t, err)

	partial := catalog.MockBatch(catalog.MockSchema(1, 0), 1)
	defer partial.Close()
	dataObject := &tombstoneScanCounter{
		batch:       partial,
		batchOnScan: 1,
		err:         errors.New("injected scan failure"),
		errorOnScan: 2,
	}
	targetID := objectio.NewObjectid()
	for i := int64(1); i <= 2; i++ {
		id := objectio.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&id, false, false, true)
		zm := index.NewZM(types.T_Rowid, 0)
		zm.Update(types.NewRowIDWithObjectIDBlkNumAndRowID(targetID, 0, 0))
		require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(stats, zm))
		source, err := table.CreateCommittedObject(
			types.BuildTS(i, 0),
			&objectio.CreateObjOpt{Stats: stats, IsTombstone: true},
			func(*catalog.ObjectEntry) data.Object { return dataObject },
		)
		require.NoError(t, err)
		catalog.MockDroppedObjectEntry2List(source, types.BuildTS(4, 0))
	}

	bat, err := TombstoneRangeScanByObject(
		context.Background(), table, targetID, types.TS{}, types.BuildTS(2, 0), nil, nil,
	)
	require.EqualError(t, err, "injected scan failure")
	require.Nil(t, bat)
	require.Equal(t, 2, dataObject.scans, "one candidate builds output before the next fails")
	require.Nil(t, partial.Vecs[0], "the partially built batch must be closed on error")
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

type settingsScanObject struct {
	data.Object
	batch   *containers.Batch
	scanErr error
	fillErr error
	scans   int
	fills   int
}

func (o *settingsScanObject) Scan(
	_ context.Context, bat **containers.Batch, _ txnif.TxnReader,
	_ any, _ uint16, _ []int, _ *mpool.MPool,
) error {
	o.scans++
	if o.scans == 1 {
		*bat = o.batch
		return nil
	}
	return o.scanErr
}

func (o *settingsScanObject) FillBlockTombstones(
	_ context.Context, _ txnif.TxnReader, _ *objectio.Blockid,
	_ **nulls.Nulls, _ uint64, _ *mpool.MPool,
) error {
	o.fills++
	if o.fills == 2 {
		return o.fillErr
	}
	return nil
}

func TestReadMergeSettingsBatchOwnsPartialScan(t *testing.T) {
	injected := errors.New("injected second-block read failure")
	for _, tc := range []struct {
		name    string
		scanErr error
		fillErr error
	}{
		{name: "complete"},
		{name: "data scan failure", scanErr: injected},
		{name: "tombstone scan failure", fillErr: injected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := catalog.MockCatalog(nil)
			defer c.Close()
			db, err := c.CreateDBEntry("db", "", "", nil)
			require.NoError(t, err)
			schema := catalog.MockSchema(1, 0)
			table, err := db.CreateTableEntry(schema, nil, nil)
			require.NoError(t, err)

			partial := catalog.MockBatch(schema, 1)
			defer partial.Close()
			releases := 0
			partial.DataRelease = func() { releases++ }
			dataObject := &settingsScanObject{batch: partial, scanErr: tc.scanErr}
			tombstone := &settingsScanObject{fillErr: tc.fillErr}
			for _, obj := range []*settingsScanObject{dataObject, tombstone} {
				id := objectio.NewObjectid()
				stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
				require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 2))
				require.NoError(t, objectio.SetObjectStatsSize(stats, 1))
				_, err = table.CreateCommittedObject(
					types.BuildTS(1, 0), &objectio.CreateObjOpt{Stats: stats, IsTombstone: obj == tombstone},
					func(*catalog.ObjectEntry) data.Object { return obj },
				)
				require.NoError(t, err)
			}

			txn := txnbase.MockTxnReaderWithStartTS(types.BuildTS(2, 0))
			txn.Store = &txnbase.NoopTxnStore{}
			bat, err := ReadMergeSettingsBatch(context.Background(), table, txn)
			require.Equal(t, 2, dataObject.scans)
			if tc.scanErr != nil || tc.fillErr != nil {
				require.ErrorIs(t, err, injected)
				require.Nil(t, bat)
				require.Nil(t, partial.Vecs[0])
			} else {
				require.NoError(t, err)
				require.Same(t, partial, bat)
				require.Equal(t, 1, bat.Length())
				require.Zero(t, releases)
				bat.Close()
			}
			require.Equal(t, 1, releases)
		})
	}
}
