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

package gc

import (
	"context"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
)

const (
	Default_Coarse_EstimateRows = 10000000
	Default_Coarse_Probility    = 0.00001
	Default_CanGC_TailSize      = 64 * malloc.MB
)

type GCJobExecutorOption func(*GCJob)

func WithGCJobCoarseConfig(
	estimateRows int,
	probility float64,
	size int,
) GCJobExecutorOption {
	return func(e *GCJob) {
		e.config.coarseEstimateRows = estimateRows
		e.config.coarseProbility = probility
		e.config.canGCCacheSize = size
	}
}

type CheckpointBasedGCJob struct {
	GCExecutor
	config struct {
		coarseEstimateRows int
		coarseProbility    float64
		canGCCacheSize     int
	}
	sourcer        engine.BaseReader
	tables         *logtail.TableSnapshots
	iscpTables     map[uint64]types.TS
	ts             *types.TS
	globalCkpLoc   objectio.Location
	globalCkpVer   uint32
	checkpointCli  checkpoint.Runner      // Added to access catalog
	syncProtection *SyncProtectionManager // Sync protection manager for cross-cluster sync

	result struct {
		vecToGC    *vector.Vector
		filesNotGC []objectio.ObjectStats
	}
}

func NewCheckpointBasedGCJob(
	ts *types.TS,
	globalCkpLoc objectio.Location,
	gckpVersion uint32,
	sourcer engine.BaseReader,
	tables *logtail.TableSnapshots,
	iscpTables map[uint64]types.TS,
	checkpointCli checkpoint.Runner,
	syncProtection *SyncProtectionManager,
	buffer *batch.FreeList,
	isOwner bool,
	mp *mpool.MPool,
	fs fileservice.FileService,

	opts ...GCJobExecutorOption,
) *CheckpointBasedGCJob {
	e := &CheckpointBasedGCJob{
		sourcer:        sourcer,
		tables:         tables,
		ts:             ts,
		globalCkpLoc:   globalCkpLoc,
		globalCkpVer:   gckpVersion,
		iscpTables:     iscpTables,
		checkpointCli:  checkpointCli,
		syncProtection: syncProtection,
	}
	for _, opt := range opts {
		opt(e)
	}
	if e.config.canGCCacheSize <= 0 {
		e.config.canGCCacheSize = Default_CanGC_TailSize
	}
	e.GCExecutor = *NewGCExecutor(buffer, isOwner, e.config.canGCCacheSize, mp, fs)
	return e
}

func (e *CheckpointBasedGCJob) Close() error {
	if e.sourcer != nil {
		e.sourcer.Close()
		e.sourcer = nil
	}
	e.tables = nil
	e.ts = nil
	e.globalCkpLoc = nil
	e.globalCkpVer = 0
	e.result.vecToGC = nil
	e.result.filesNotGC = nil
	return e.GCExecutor.Close()
}

func (e *CheckpointBasedGCJob) Execute(ctx context.Context) error {
	buffer := batch.NewFreeListWithLimit(mpool.MB * 16)
	defer buffer.Close(e.mp)
	transObjects := make(map[string]map[uint64]*ObjectEntry, 100)
	var readers *activeSnapshotFiles
	if e.tables.HasActiveSnapshots() {
		readers = &activeSnapshotFiles{
			protected: make(map[string]bool),
			drops:     make(map[*ObjectEntry]types.TS),
		}
	}
	coarseFilter, releaseCoarse, err := MakeBloomfilterCoarseFilter(
		ctx,
		e.config.coarseEstimateRows,
		e.config.coarseProbility,
		buffer,
		e.globalCkpLoc,
		e.globalCkpVer,
		e.ts,
		&transObjects,
		readers,
		e.syncProtection,
		e.mp,
		e.fs,
	)
	if err != nil {
		return err
	}
	defer releaseCoarse()

	fineFilter, err := MakeSnapshotAndPitrFineFilter(
		e.ts,
		e.tables,
		transObjects,
		readers,
		e.iscpTables,
		e.checkpointCli,
	)
	if err != nil {
		return err
	}

	e.result.vecToGC = vector.NewVec(types.New(types.T_varchar, types.MaxVarcharLen, 0), e.mp)
	finalSinker, err := MakeFinalCanGCSinker(e.result.vecToGC, e.mp)
	if err != nil {
		return err
	}

	newFiles, err := e.Run(
		ctx,
		e.sourcer.Read,
		coarseFilter,
		fineFilter,
		finalSinker,
	)
	if err != nil {
		e.result.vecToGC.Free(e.mp)
		e.result.vecToGC = nil
		return err
	}
	transObjects = nil

	e.result.filesNotGC = make([]objectio.ObjectStats, 0, len(newFiles))
	e.result.filesNotGC = append(e.result.filesNotGC, newFiles...)
	return nil
}

func (e *CheckpointBasedGCJob) Result() (*vector.Vector, []objectio.ObjectStats) {
	return e.result.vecToGC, e.result.filesNotGC
}

func dataProcess(b *bloomfilter.BloomFilter, vec *vector.Vector, pool *mpool.MPool) error {
	gcVec := vector.NewVec(types.New(types.T_varchar, types.MaxVarcharLen, 0), pool)
	for i := 0; i < vec.Length(); i++ {
		stats := objectio.ObjectStats(vec.GetBytesAt(i))
		if err := vector.AppendBytes(
			gcVec, []byte(stats.ObjectName().UnsafeString()), false, pool,
		); err != nil {
			return err
		}
	}
	b.Add(gcVec)
	gcVec.Free(pool)
	return nil
}

// activeSnapshotFiles is shared by the two sequential filters of one GC job.
// The coarse scan sees creation and deletion records in either order. Keep
// their resolved lifetime separate from the ordinary snapshot/PITR lookup.
type activeSnapshotFiles struct {
	protected map[string]bool
	drops     map[*ObjectEntry]types.TS
}

func (r *activeSnapshotFiles) merge(name string, entry *ObjectEntry, db uint64, create, drop types.TS) {
	known, ok := r.drops[entry]
	if !ok {
		known = entry.dropTS
	}
	if entry.db != db || entry.createTS != create ||
		(!known.IsEmpty() && !drop.IsEmpty() && known != drop) {
		// Conflicting records for the same alias cannot establish a safe lifetime.
		r.protected[name] = true
		return
	}
	// The regular scan records the last row. Only an out-of-order creation
	// record would hide a known drop and need an extra entry here.
	if drop.IsEmpty() && !known.IsEmpty() {
		r.drops[entry] = known
	}
}

// The fine scan starts after all candidate aliases have been collected.
// Cache decisions for shared names to examine each alias only once.
func (r *activeSnapshotFiles) protects(
	name string, aliases map[uint64]*ObjectEntry, snapshots *logtail.TableSnapshots,
) bool {
	if keep, ok := r.protected[name]; ok {
		return keep
	}
	keep := len(aliases) == 0
	for _, entry := range aliases {
		drop, ok := r.drops[entry]
		if !ok {
			drop = entry.dropTS
		}
		if snapshots.ActiveSnapshotRefers(entry.createTS, drop) {
			keep = true
			break
		}
	}
	if len(aliases) > 1 {
		r.protected[name] = keep
	}
	return keep
}

func MakeBloomfilterCoarseFilter(
	ctx context.Context,
	rowCount int,
	probability float64,
	buffer *batch.FreeList,
	location objectio.Location,
	ckpVersion uint32,
	ts *types.TS,
	transObjects *map[string]map[uint64]*ObjectEntry,
	readers *activeSnapshotFiles,
	syncProtection *SyncProtectionManager,
	mp *mpool.MPool,
	fs fileservice.FileService,
) (
	FilterFn,
	func(),
	error,
) {
	reader := logtail.NewCKPReader(ckpVersion, location, mp, fs)
	var err error
	if err = reader.ReadMeta(ctx); err != nil {
		return nil, nil, err
	}
	bf, err := BuildBloomfilter(
		ctx,
		rowCount,
		probability,
		ckputil.TableObjectsAttr_ID_Idx,
		reader.LoadBatchData,
		ckputil.DataScan_TableIDAtrrs,
		ckputil.DataScan_TableIDTypes,
		buffer,
		mp,
		dataProcess,
	)
	if err != nil {
		return nil, nil, err
	}
	// The returned filter reads bf; release frees it once the filter is done.
	release := func() { bf.Free() }
	return func(
		ctx context.Context,
		bm *bitmap.Bitmap,
		bat *batch.Batch,
		mp *mpool.MPool,
	) (err error) {
		createTSs := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[1])
		dropTSs := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[2])
		dbs := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[3])
		tableIDs := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[4])
		nameVec := vector.NewVec(types.New(types.T_varchar, types.MaxVarcharLen, 0), mp)
		for i := 0; i < bat.Vecs[0].Length(); i++ {
			stats := objectio.ObjectStats(bat.Vecs[0].GetBytesAt(i))
			if err = vector.AppendBytes(
				nameVec, []byte(stats.ObjectName().UnsafeString()), false, mp,
			); err != nil {
				return err
			}
		}
		defer nameVec.Free(mp)
		bf.Test(
			nameVec,
			func(exists bool, i int) {
				if exists {
					return
				}

				createTS := createTSs[i]
				dropTS := dropTSs[i]
				if !createTS.LT(ts) || !dropTS.LT(ts) {
					return
				}

				// Check if the object is protected by sync protection
				// If protected, skip marking it for GC so it stays in filesNotGC
				buf := bat.Vecs[0].GetRawBytesAt(i)
				stats := (objectio.ObjectStats)(buf)
				name := stats.ObjectName().UnsafeString()

				if syncProtection != nil && syncProtection.IsProtected(name) {
					// Protected file: don't mark for GC, it will stay in filesNotGC
					return
				}

				bm.Add(uint64(i))
				tid := tableIDs[i]
				if (*transObjects)[name] == nil ||
					(*transObjects)[name][tableIDs[i]] == nil {
					if (*transObjects)[name] == nil {
						(*transObjects)[name] = make(map[uint64]*ObjectEntry)
					}
					object := &ObjectEntry{
						stats:    &stats,
						createTS: createTS,
						dropTS:   dropTS,
						db:       dbs[i],
						table:    tid,
					}
					(*transObjects)[name][tid] = object
					return
				}
				entry := (*transObjects)[name][tid]
				if readers != nil {
					readers.merge(name, entry, dbs[i], createTS, dropTS)
				}
				entry.dropTS = dropTS
			},
		)
		return nil

	}, release, nil
}

// makeTableExists returns a function that tells whether a table existed when
// makeTableExists was called, or at the end of the last checkpoint that GC scanned.
func makeTableExists(
	tables *logtail.TableSnapshots, checkpointCli checkpoint.Runner,
) func(ctx context.Context, dbID, tableID uint64) (bool, error) {
	cat := checkpointCli.GetCatalog()
	var lookup *catalog.TableLookup
	if cat != nil {
		lookup = cat.NewTableLookup()
	}
	now := types.BuildTS(time.Now().UTC().UnixNano(), 0)
	return func(ctx context.Context, dbID, tableID uint64) (bool, error) {
		if _, ok, err := tables.Account(ctx, dbID, tableID); err != nil || ok {
			return ok, err
		}
		if cat == nil {
			return false, nil
		}
		table, exists, err := lookup.Get(ctx, dbID, tableID)
		if err != nil || table == nil {
			return exists, err
		}
		// The MVCC chain behind GetDeleteAtLocked is mutated by concurrent
		// catalog drops, under the lock of the entry.
		table.RLock()
		defer table.RUnlock()
		drop := table.GetDeleteAtLocked()
		return drop.IsEmpty() || drop.GT(&now), nil
	}
}

func MakeSnapshotAndPitrFineFilter(
	ts *types.TS,
	tables *logtail.TableSnapshots,
	transObjects map[string]map[uint64]*ObjectEntry,
	readers *activeSnapshotFiles,
	iscpTables map[uint64]types.TS,
	checkpointCli checkpoint.Runner,
) (
	filter FilterFn,
	err error,
) {
	filterStart := time.Now()
	defer func() {
		// Record filter duration
		duration := time.Since(filterStart).Seconds()
		v2.GCCheckpointFilterDurationHistogram.Observe(duration)
		v2.GCSnapshotCollectDurationHistogram.Observe(duration)
	}()
	tableExists := makeTableExists(tables, checkpointCli)
	pending := tables.PendingSnapshotTables()
	return func(
		ctx context.Context,
		bm *bitmap.Bitmap,
		bat *batch.Batch,
		mp *mpool.MPool,
	) error {
		createTSs := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[1])
		deleteTSs := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[2])
		dbIDs := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[3])
		tableIDs := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[4])
		for i := 0; i < bat.Vecs[0].Length(); i++ {
			buf := bat.Vecs[0].GetRawBytesAt(i)
			tableID := tableIDs[i]
			// Keep the row in the window so a later scan can reclaim it.
			if pending != nil && pending[tableID] {
				continue
			}
			stats := (objectio.ObjectStats)(buf)
			name := stats.ObjectName().UnsafeString()
			createTS := createTSs[i]
			deleteTS := deleteTSs[i]

			if readers != nil && readers.protects(name, transObjects[name], tables) {
				v2.GCObjectProtectedCounter.Inc()
				continue
			}

			sp, pitr, err := tables.Get(ctx, dbIDs[i], tableID)
			if err != nil {
				return err
			}

			if transObjects[name] != nil {
				tables := transObjects[name]
				if objectEntry := tables[tableID]; objectEntry != nil {
					// The table has not been dropped, and the dropTS is empty, so it cannot be deleted.
					if objectEntry.dropTS.IsEmpty() {
						if exists, err := tableExists(ctx, objectEntry.db, tableID); err != nil {
							return err
						} else if exists {
							continue
						}
					}

					if !logtail.ObjectIsSnapshotRefers(
						objectEntry.stats, pitr, &objectEntry.createTS, &objectEntry.dropTS, sp,
					) {
						if iscpTables == nil {
							bm.Add(uint64(i))
							continue
						}
						if iscpTS, ok := iscpTables[objectEntry.table]; ok {
							if objectEntry.stats.GetCNCreated() || objectEntry.stats.GetAppendable() {
								if (!objectEntry.dropTS.IsEmpty() && objectEntry.dropTS.GT(&iscpTS)) ||
									objectEntry.createTS.GT(&iscpTS) {
									continue
								}
							}
						}
						bm.Add(uint64(i))
						v2.GCObjectSkippedCounter.Inc()
					} else {
						v2.GCObjectProtectedCounter.Inc()
						v2.GCTableProtectedCounter.Inc()
					}
					continue
				}
			}
			if !createTS.LT(ts) || !deleteTS.LT(ts) {
				continue
			}
			if deleteTS.IsEmpty() {
				logutil.Warn("GC-PANIC-TS-EMPTY",
					zap.String("name", name),
					zap.String("createTS", createTS.ToString()))
				continue
			}
			if !logtail.ObjectIsSnapshotRefers(
				&stats, pitr, &createTS, &deleteTS, sp,
			) {
				if iscpTables == nil {
					bm.Add(uint64(i))
					continue
				}
				if iscpTS, ok := iscpTables[tableID]; ok {
					if stats.GetCNCreated() || stats.GetAppendable() {
						if (!deleteTS.IsEmpty() && deleteTS.GT(&iscpTS)) ||
							createTS.GT(&iscpTS) {
							continue
						}
					}
				}
				bm.Add(uint64(i))
				v2.GCObjectSkippedCounter.Inc()
			} else {
				v2.GCObjectProtectedCounter.Inc()
			}
		}
		return nil
	}, nil
}

func MakeFinalCanGCSinker(
	vec *vector.Vector,
	mp *mpool.MPool,
) (
	SinkerFn,
	error,
) {
	return func(
		ctx context.Context, bat *batch.Batch,
	) error {
		var dropTSs []types.TS
		var tableIDs []uint64
		if bat.Vecs[0].Length() > 0 {
			dropTSs = vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[2])
			tableIDs = vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[4])
		}
		for i := 0; i < bat.Vecs[0].Length(); i++ {
			stats := objectio.ObjectStats(bat.Vecs[0].GetBytesAt(i))
			dropTS := dropTSs[i]
			tableID := tableIDs[i]
			if !dropTS.IsEmpty() {
				if err := vector.AppendBytes(
					vec, []byte(stats.ObjectName().UnsafeString()), false, mp,
				); err != nil {
					return err
				}
				continue
			}
			if !logtail.IsMoTable(tableID) {
				if err := vector.AppendBytes(
					vec, []byte(stats.ObjectName().UnsafeString()), false, mp,
				); err != nil {
					return err
				}
			}
		}
		return nil
	}, nil
}
