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

package logtail

import (
	"context"
	"maps"
	"slices"
	"sort"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"go.uber.org/zap"

	catalog2 "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/blockio"
)

// ScanMoTables visits the rows of mo_tables, with the given columns, as of the end
// of the last checkpoint that SnapshotMeta was updated with. The callback must
// copy what it retains.
type ScanMoTables func(ctx context.Context, columns []uint16, visit func(bat *batch.Batch, row int) error) error

// NewScanMoTables reads mo_tables from checkpoints that have all changes up to
// end.
func NewScanMoTables(checkpoints []CheckpointLocation, end types.TS, fs fileservice.FileService, mp *mpool.MPool) ScanMoTables {
	type object struct {
		stats   objectio.ObjectStats
		dropped bool
	}
	var data []objectio.ObjectStats
	var source *BackupDeltaLocDataSource
	load := func(ctx context.Context) error {
		objects := make(map[int8]map[objectio.ObjectId]object)
		if err := VisitTableInCheckpoints(ctx, checkpoints, catalog2.MO_TABLES_ID, fs, func(kind int8, stats objectio.ObjectStats, create, drop types.TS) {
			if create.GT(&end) {
				return
			}
			if objects[kind] == nil {
				objects[kind] = make(map[objectio.ObjectId]object)
			}
			id := *stats.ObjectName().ObjectId()
			dropped := objects[kind][id].dropped || !drop.IsEmpty() && drop.LE(&end)
			objects[kind][id] = object{stats: stats, dropped: dropped}
		}); err != nil {
			return err
		}
		visible := func(kind int8) (stats []objectio.ObjectStats) {
			for _, object := range objects[kind] {
				if !object.dropped {
					stats = append(stats, object.stats)
				}
			}
			return stats
		}
		data = visible(ckputil.ObjectType_Data)
		source = NewSnapshotDataSource(ctx, fs, end, visible(ckputil.ObjectType_Tombstone))
		return nil
	}
	return func(ctx context.Context, columns []uint16, visit func(bat *batch.Batch, row int) error) error {
		if source == nil {
			if err := load(ctx); err != nil {
				return err
			}
		}
		// Keep the checkpoint listing across passes, but release the filtered
		// tombstone batches on every exit, including a failed visitor.
		defer source.Close()
		for _, stats := range data {
			for i := range stats.BlkCnt() {
				if ctx.Err() != nil {
					return context.Cause(ctx)
				}
				location := objectio.BuildLocation(stats.ObjectName(), stats.Extent(), 0, uint16(i))
				block := objectio.BlockInfo{
					BlockID: *objectio.BuildObjectBlockid(stats.ObjectName(), uint16(i)),
					MetaLoc: objectio.ObjectLocation(location),
				}
				bat, _, err := blockio.BlockDataReadBackup(ctx, &block, source, columns, end, fs, mp)
				if err != nil {
					return err
				}
				for row := range bat.Vecs[0].Length() {
					if err = visit(bat, row); err != nil {
						break
					}
				}
				bat.Clean(mp)
				if err != nil {
					return err
				}
			}
		}
		return nil
	}
}

// liveTables has what GC must know about the tables that are not dropped. It is
// made for one GC run, and has no entry for most tables.
type liveTables struct {
	ids *roaring64.Bitmap
	// accounts has the account of each database. Tables of mo_catalog are of all
	// accounts, so tables of another account than the one here are in otherAccounts.
	accounts      map[uint64]uint32
	otherAccounts map[uint64]uint32
	// infos has the tables for which more must be known: some of mo_catalog, and
	// in a database with a PITR of a table, those with a parent or with a logical ID
	// that is not their own ID.
	infos map[uint64]*tableInfo
	// snapshotTables has the database of the tables with a snapshot of a single
	// table, by the ID that the snapshot has.
	snapshotTables map[uint64]uint64
}

func (l *liveTables) get(dbID, tid uint64) *tableInfo {
	if info := l.infos[tid]; info != nil {
		return info
	}
	if !l.ids.Contains(tid) {
		return nil
	}
	account, ok := l.otherAccounts[tid]
	if !ok {
		account = l.accounts[dbID]
	}
	return &tableInfo{accountID: account, dbID: dbID, tid: tid}
}

// TableSnapshots tells which snapshots and which PITR bound protect a table. It
// is for one GC run, and not safe for concurrent use.
//
// SnapshotMeta knows the dropped tables. The others are read from mo_tables when
// they are needed. If this fails, the caller must not delete anything.
type TableSnapshots struct {
	sm        *SnapshotMeta
	snapshots *SnapshotInfo
	pitr      *PitrInfo
	scan      ScanMoTables
	live      *liveTables
	// all snapshots, and the lowest bound of all PITRs, protect system tables.
	all     []types.TS
	minPitr types.TS
	// Active transaction snapshots are private to this pass. Get and snapshot
	// storage accounting must only see durable snapshots and PITR.
	active []types.TS
	// byDatabase has the snapshots of single tables. They protect all tables in
	// the same database.
	byDatabase map[uint64][]types.TS
	found      map[uint64]tableProtection // tables that were looked up
}

// SetActiveSnapshots borrows the sorted reader points for this GC pass.
// The caller must keep them immutable for the lifetime of the lookup.
func (t *TableSnapshots) SetActiveSnapshots(points []types.TS) {
	t.active = points
}

func (t *TableSnapshots) HasActiveSnapshots() bool {
	return len(t.active) != 0
}

// ActiveSnapshotRefers includes both endpoints: a transaction reading just
// before its exclusive snapshot may still need an object dropped at that TS.
func (t *TableSnapshots) ActiveSnapshotRefers(create, drop types.TS) bool {
	if !t.HasActiveSnapshots() {
		return false
	}
	if !create.Valid() || !drop.Valid() || (!drop.IsEmpty() && drop.LT(&create)) {
		return true
	}
	i := sort.Search(len(t.active), func(i int) bool { return t.active[i].GE(&create) })
	return i < len(t.active) && (drop.IsEmpty() || t.active[i].LE(&drop))
}

type tableProtection struct {
	snapshots []types.TS
	pitr      *types.TS
}

// TableSnapshots returns a lookup.
func (sm *SnapshotMeta) TableSnapshots(snapshots *SnapshotInfo, pitr *PitrInfo, scan ScanMoTables) *TableSnapshots {
	return &TableSnapshots{
		sm: sm, snapshots: snapshots, pitr: pitr, scan: scan,
		all: sortAndDedupTS(snapshots.ToTsList()), minPitr: pitr.MinTS(),
		found: make(map[uint64]tableProtection),
	}
}

// load reads mo_tables, once.
func (t *TableSnapshots) load(ctx context.Context) error {
	if t.live != nil {
		return nil
	}
	start := time.Now()
	live := &liveTables{
		ids: roaring64.New(), accounts: make(map[uint64]uint32),
		otherAccounts: make(map[uint64]uint32), infos: make(map[uint64]*tableInfo),
		snapshotTables: make(map[uint64]uint64),
	}
	t.sm.RLock()
	defer t.sm.RUnlock()

	// Tables under a PITR of a table have the same database. The PITR has the ID
	// or the logical ID of the table.
	pitrDatabases := make(map[uint64]struct{})
	underPitr := func(tid, logicalID uint64) bool {
		return len(t.pitr.tables[tid]) > 0 || logicalID != 0 && len(t.pitr.tables[logicalID]) > 0
	}
	for tid, info := range t.sm.tableIDIndex {
		if underPitr(tid, info.owner.logicalID) {
			pitrDatabases[info.dbID] = struct{}{}
		}
	}
	columns := []uint16{catalog2.MO_TABLES_REL_ID_IDX, catalog2.MO_TABLES_RELDATABASE_ID_IDX, catalog2.MO_TABLES_ACCOUNT_ID_IDX, catalog2.MO_TABLES_REL_NAME_IDX}
	if len(t.pitr.tables)+len(t.snapshots.tables) > 0 {
		columns = append(columns, catalog2.MO_TABLES_LOGICAL_ID_IDX)
	}
	if err := t.scan(ctx, columns, func(bat *batch.Batch, row int) error {
		tid := vector.GetFixedAtNoTypeCheck[uint64](bat.Vecs[0], row)
		dbID := vector.GetFixedAtNoTypeCheck[uint64](bat.Vecs[1], row)
		account := vector.GetFixedAtNoTypeCheck[uint32](bat.Vecs[2], row)
		live.ids.Add(tid)
		if first, ok := live.accounts[dbID]; !ok {
			live.accounts[dbID] = account
		} else if first != account {
			live.otherAccounts[tid] = account
		}
		if dbID == catalog2.MO_CATALOG_ID {
			info := &tableInfo{accountID: account, dbID: dbID, tid: tid}
			info.pk = types.Tuple{account, catalog2.MO_CATALOG, bat.Vecs[3].GetStringAt(row)}.ErrString(nil)
			if info.needsAllTenantSnapshots() || info.isDatabaseRestoreCatalog() {
				live.infos[tid] = info
			}
		}
		if len(columns) > 4 {
			logicalID := pitrLogicalID(bat.Vecs[4], row)
			t.addSnapshotTable(live.snapshotTables, tid, logicalID, dbID)
			if underPitr(tid, logicalID) {
				pitrDatabases[dbID] = struct{}{}
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if len(pitrDatabases) > 0 {
		columns = []uint16{
			catalog2.MO_TABLES_REL_ID_IDX, catalog2.MO_TABLES_RELDATABASE_ID_IDX, catalog2.MO_TABLES_ACCOUNT_ID_IDX,
			catalog2.MO_TABLES_LOGICAL_ID_IDX, catalog2.MO_TABLES_EXTRA_INFO_IDX,
		}
		if err := t.scan(ctx, columns, func(bat *batch.Batch, row int) error {
			dbID := vector.GetFixedAtNoTypeCheck[uint64](bat.Vecs[1], row)
			if _, ok := pitrDatabases[dbID]; !ok {
				return nil
			}
			parent, err := pitrParent(bat.Vecs[4], row)
			if err != nil {
				return err
			}
			tid := vector.GetFixedAtNoTypeCheck[uint64](bat.Vecs[0], row)
			logicalID := pitrLogicalID(bat.Vecs[3], row)
			if parent == 0 && (logicalID == 0 || logicalID == tid) {
				return nil // the table itself is all that a PITR can have
			}
			info := live.infos[tid]
			if info == nil {
				info = &tableInfo{accountID: vector.GetFixedAtNoTypeCheck[uint32](bat.Vecs[2], row), dbID: dbID, tid: tid}
				live.infos[tid] = info
			}
			info.owner = pitrOwnership{parentID: parent, logicalID: logicalID}
			return nil
		}); err != nil {
			return err
		}
	}
	t.live = live
	logutil.Info(
		"GC-Load-Live-Tables",
		zap.Uint64("tables", live.ids.GetCardinality()),
		zap.Uint64("bitmap-bytes", live.ids.GetSizeInBytes()),
		zap.Int("databases", len(live.accounts)),
		zap.Int("other-accounts", len(live.otherAccounts)),
		zap.Int("infos", len(live.infos)),
		zap.Duration("cost", time.Since(start)),
	)
	return nil
}

// infoLocked returns nil for a table that is neither live nor in the list of dropped
// tables. The caller must have the lock of SnapshotMeta.
func (t *TableSnapshots) infoLocked(dbID, tid uint64) *tableInfo {
	if info := t.sm.tableIDIndex[tid]; info != nil {
		return info
	}
	return t.live.get(dbID, tid)
}

// Account returns the account of a table, and false if the table is not known.
func (t *TableSnapshots) Account(ctx context.Context, dbID, tid uint64) (uint32, bool, error) {
	if err := t.load(ctx); err != nil {
		return 0, false, err
	}
	t.sm.RLock()
	defer t.sm.RUnlock()
	info := t.infoLocked(dbID, tid)
	if info == nil {
		return 0, false, nil
	}
	return info.accountID, true, nil
}

// Get returns nothing for a table that is not known.
func (t *TableSnapshots) Get(ctx context.Context, dbID, tid uint64) ([]types.TS, *types.TS, error) {
	if len(t.all) == 0 && t.minPitr.IsEmpty() {
		return nil, nil, nil
	}
	p, ok := t.found[tid]
	if !ok {
		if err := t.load(ctx); err != nil {
			return nil, nil, err
		}
		t.sm.RLock()
		defer t.sm.RUnlock()
		p.snapshots, p.pitr = t.getLocked(t.infoLocked(dbID, tid), tid)
		t.found[tid] = p
	}
	return p.snapshots, p.pitr, nil
}

func (t *TableSnapshots) getLocked(info *tableInfo, tid uint64) ([]types.TS, *types.TS) {
	switch tid {
	case catalog2.MO_DATABASE_ID, catalog2.MO_TABLES_ID, catalog2.MO_COLUMNS_ID:
		return t.all, &t.minPitr
	}
	if info == nil {
		return nil, nil
	}
	// Restores and historical branch creation read these system-owned
	// catalogs at tenant snapshot timestamps, just like mo_tables.
	if info.needsAllTenantSnapshots() {
		return t.all, &t.minPitr
	}
	if catalog2.IsSystemTable(tid) {
		return nil, nil
	}

	accountID := info.accountID
	applicable := slices.Concat(
		t.databaseSnapshotsLocked(info.dbID),
		t.snapshots.database[info.dbID],
		t.snapshots.account[accountID],
		t.snapshots.cluster,
	)
	if len(t.snapshots.databaseCatalog[accountID])+len(t.snapshots.unscopedDatabaseCatalog) > 0 && info.isDatabaseRestoreCatalog() {
		applicable = append(applicable, t.snapshots.databaseCatalog[accountID]...)
		applicable = append(applicable, t.snapshots.unscopedDatabaseCatalog...)
	}
	if len(applicable) > 0 {
		applicable = sortAndDedupTS(applicable)
	}

	// Every active PITR can require historical mo_catalog metadata during
	// restore. Protect all catalog tables with the global PITR lower bound,
	// even when a legacy sys_mo_catalog_pitr row is narrower than another
	// active PITR. Non-catalog tables keep their scoped PITR lookup.
	if info.dbID == catalog2.MO_CATALOG_ID {
		return applicable, &t.minPitr
	}
	return applicable, t.pitrOfTableLocked(info)
}

// addSnapshotTable adds the database of a table if a snapshot of a single table has
// its ID or its logical ID. TRUNCATE and a copying ALTER replace a table, and the
// new one keeps the logical ID and the database.
func (t *TableSnapshots) addSnapshotTable(databases map[uint64]uint64, tid, logicalID, dbID uint64) {
	for _, id := range [...]uint64{tid, logicalID} {
		if id != 0 && len(t.snapshots.tables[id]) > 0 {
			databases[id] = dbID
		}
	}
}

// databaseSnapshotsLocked returns the snapshots of single tables in a database.
func (t *TableSnapshots) databaseSnapshotsLocked(dbID uint64) []types.TS {
	if t.byDatabase == nil {
		t.byDatabase = make(map[uint64][]types.TS)
		if len(t.snapshots.tables) > 0 {
			databases := maps.Clone(t.live.snapshotTables)
			if databases == nil {
				databases = make(map[uint64]uint64)
			}
			for tid, info := range t.sm.tableIDIndex {
				t.addSnapshotTable(databases, tid, info.owner.logicalID, info.dbID)
			}
			for tid, database := range databases {
				t.byDatabase[database] = append(t.byDatabase[database], t.snapshots.tables[tid]...)
			}
		}
	}
	return t.byDatabase[dbID]
}

func (t *TableSnapshots) parentLocked(table *tableInfo) *tableInfo {
	if table.owner.parentID == 0 {
		return nil
	}
	parent := t.infoLocked(table.dbID, table.owner.parentID)
	if parent == nil || parent.dbID != table.dbID || parent.accountID != table.accountID {
		return nil
	}
	return parent
}

func (t *TableSnapshots) pitrOfTableLocked(table *tableInfo) *types.TS {
	dbID, accountID := table.dbID, table.accountID
	ts := t.pitr.GetTS(accountID, dbID, table.tid)
	// Legacy table policies used the stable logical ID. A physical index
	// can also inherit its partition's or the partitioned table's policy.
	for depth := 0; depth <= 2 && table != nil; depth++ {
		for _, id := range []uint64{table.tid, table.owner.logicalID} {
			if bounds := t.pitr.tables[id]; id != 0 && len(bounds) > 0 && (ts.IsEmpty() || bounds[0].LT(&ts)) {
				ts = bounds[0]
			}
		}
		table = t.parentLocked(table)
	}
	return &ts
}

// PendingSnapshotTables returns a stable set for one GC pass.
func (t *TableSnapshots) PendingSnapshotTables() map[uint64]bool {
	sm := t.sm
	sm.RLock()
	defer sm.RUnlock()
	return maps.Clone(sm.pendingSnapshotTables)
}

// PruneDroppedTables forgets the tables dropped until end that no snapshot and no
// PITR protects. The snapshots and PITRs are known until end: a table that was dropped
// later may be in a newer one. It must be called after GC used t for all objects.
func (t *TableSnapshots) PruneDroppedTables(ctx context.Context, end types.TS) error {
	sm := t.sm
	sm.RLock()
	hasDropped, hasSpecial := false, false
	for _, table := range sm.tableIDIndex {
		if !table.deleteAt.IsEmpty() && table.deleteAt.LE(&end) {
			hasDropped = true
			hasSpecial = hasSpecial || sm.isSpecialLocked(table.tid)
		}
	}
	sm.RUnlock()
	// Without dropped tables, mo_tables is not needed. Without any protection, it
	// is only needed to know if a table of snapshots or PITRs was really dropped.
	if hasDropped && (hasSpecial || len(t.all) > 0 || !t.minPitr.IsEmpty()) {
		if err := t.load(ctx); err != nil {
			return err
		}
	}
	clear(t.found)
	sm.Lock()
	defer sm.Unlock()
	sm.pitr.trimPitrHistory(t.pitr.pitrHistoryStart)
	if hasDropped {
		if t.live == nil {
			t.live = &liveTables{ids: roaring64.New()}
			defer func() { t.live = nil }()
		}
		catalogPITR := t.minPitr
		hasDatabaseHistory := !catalogPITR.IsEmpty()
		// An index can outlive its partition and the physical table that
		// links it to a logical PITR. Keep that path until its last user expires.
		parents := make(map[uint64]struct{})
		keepParents := func(child *tableInfo) {
			for parent := t.parentLocked(child); parent != nil; parent = t.parentLocked(parent) {
				if _, kept := parents[parent.tid]; kept {
					break
				}
				parents[parent.tid] = struct{}{}
			}
		}
		for _, table := range t.live.infos {
			keepParents(table)
		}
		var drop []*tableInfo
		for _, table := range sm.tableIDIndex {
			if table.deleteAt.IsEmpty() || table.deleteAt.GT(&end) {
				keepParents(table)
				continue
			}
			if t.live.ids.Contains(table.tid) {
				// An ALTER deleted the row that was read, and the new row was in
				// an earlier checkpoint. Or a flush moved the delete of an old row.
				if sm.isSpecialLocked(table.tid) {
					table.deleteAt = types.TS{}
				} else {
					sm.removeTableLocked(table)
				}
				continue
			}
			if t.ActiveSnapshotRefers(table.createAt, table.deleteAt) {
				keepParents(table)
				continue
			}
			snapshots, ts := slices.Concat(
				t.databaseSnapshotsLocked(table.dbID),
				t.snapshots.database[table.dbID],
				t.snapshots.account[table.accountID],
				t.snapshots.cluster,
			), t.pitrOfTableLocked(table)
			if table.needsAllTenantSnapshots() {
				// A replaced catalog generation can still be read by a
				// tenant snapshot. Retain its index until that reference ends.
				snapshots, ts = slices.Clone(t.all), &catalogPITR
			} else if catalogs := t.snapshots.databaseCatalog[table.accountID]; (hasDatabaseHistory ||
				len(catalogs)+len(t.snapshots.unscopedDatabaseCatalog) > 0) && table.isDatabaseRestoreCatalog() {
				// Match the object-retention bound when retaining an old
				// generation of a catalog read by database PITR.
				snapshots = append(append(snapshots, catalogs...), t.snapshots.unscopedDatabaseCatalog...)
				ts = &catalogPITR
			}
			if isSnapshotRefers(table, sortAndDedupTS(snapshots), ts) {
				keepParents(table)
			} else {
				drop = append(drop, table)
			}
		}
		for _, table := range drop {
			if _, kept := parents[table.tid]; kept {
				continue
			}
			sm.removeTableLocked(table)
			if len(sm.objects[table.tid]) > 0 {
				if sm.pendingSnapshotTables == nil {
					sm.pendingSnapshotTables = make(map[uint64]bool)
				}
				sm.pendingSnapshotTables[table.tid] = true
			}
			delete(sm.objects, table.tid)
		}
		t.byDatabase = nil
	}
	hoursAgo := types.BuildTS(time.Now().UnixNano()-int64(3*time.Hour), 0)
	for key := range sm.aobjDelTsMap {
		if key.LT(&hoursAgo) {
			delete(sm.aobjDelTsMap, key)
		}
	}
	return nil
}

// loadDroppedTables resolves only tombstones committed within the scan window.
// Their target rows must be readable unless a rebuild encounters objects that
// an earlier GC already deleted.
func loadDroppedTables(ctx context.Context, fs fileservice.FileService, rows []tombstone, rebuild bool) (map[uint64]*tableInfo, error) {
	slices.SortFunc(rows, func(a, b tombstone) int { return a.rowid.Compare(&b.rowid) })
	dropped := make(map[uint64]*tableInfo)
	var current objectio.ObjectId
	var location objectio.Location
	var meta objectio.ObjectDataMeta
	for len(rows) > 0 {
		id := *rows[0].rowid.BorrowBlockID()
		n := 1
		for n < len(rows) && *rows[n].rowid.BorrowBlockID() == id {
			n++
		}
		if object := id.Object(); location == nil || *object != current {
			location = nil
			current = *object
			name := objectio.BuildObjectNameWithObjectID(object)
			reader, err := objectio.NewObjectReaderWithStr(name.String(), fs)
			if err != nil {
				return nil, err
			}
			// Only the ID of the object is known, so read its header first.
			header, err := reader.ReadAllMeta(ctx, engine.DebugAllocator)
			if rebuild && moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
				logutil.Warn("GC-Dropped-Tables-Not-Found", zap.String("object", name.String()), zap.Int("tables", n))
				rows = rows[n:]
				continue
			}
			if err != nil {
				return nil, err
			}
			meta = header.MustDataMeta()
			location = objectio.BuildLocation(name, *reader.GetMetaExtent(), 0, 0)
		}
		if uint32(id.Sequence()) >= meta.BlockCount() {
			return nil, moerr.NewInternalErrorf(ctx, "mo_tables has no block %s", id.String())
		}
		location.SetID(id.Sequence())
		commitPos, ok := objectio.ResolveSpecialColumnLayout(meta.GetBlockMeta(uint32(id.Sequence()))).Resolve(objectio.SEQNUM_COMMITTS)
		if !ok {
			return nil, moerr.NewInternalErrorf(ctx, "block %s of mo_tables has no commit timestamp", id.String())
		}
		if err := loadDroppedTablesOfBlock(ctx, fs, location, commitPos, rows[:n], dropped); err != nil {
			return nil, err
		}
		rows = rows[n:]
	}
	return dropped, nil
}

func loadDroppedTablesOfBlock(
	ctx context.Context, fs fileservice.FileService, location objectio.Location, commitPos uint16,
	rows []tombstone, dropped map[uint64]*tableInfo,
) error {
	bat, _, err := ioutil.LoadOneBlockWithIndex(ctx, fs, []uint16{
		catalog2.MO_TABLES_REL_ID_IDX, catalog2.MO_TABLES_RELDATABASE_ID_IDX, catalog2.MO_TABLES_ACCOUNT_ID_IDX,
		catalog2.MO_TABLES_VERSION_IDX, catalog2.MO_TABLES_LOGICAL_ID_IDX, catalog2.MO_TABLES_EXTRA_INFO_IDX, commitPos,
	}, location, objectio.SchemaData)
	if err != nil {
		return err
	}
	defer bat.Clean(engine.DebugAllocator)
	for _, row := range rows {
		i := int(row.rowid.GetRowOffset())
		if i >= bat.Vecs[0].Length() {
			return moerr.NewInternalErrorf(ctx, "mo_tables has no row %s", row.rowid.String())
		}
		parent, err := pitrParent(bat.Vecs[5], i)
		if err != nil {
			return err
		}
		tid := vector.GetFixedAtWithTypeCheck[uint64](bat.Vecs[0], i)
		table := &tableInfo{
			tid:       tid,
			dbID:      vector.GetFixedAtWithTypeCheck[uint64](bat.Vecs[1], i),
			accountID: vector.GetFixedAtWithTypeCheck[uint32](bat.Vecs[2], i),
			owner:     pitrOwnership{parentID: parent, logicalID: pitrLogicalID(bat.Vecs[4], i)},
			deleteAt:  row.ts,
			pk:        row.pk.ErrString(nil),
		}
		// ALTER writes a new row. Then the creation time is not known, and
		// the table counts as older than all snapshots.
		if vector.GetFixedAtWithTypeCheck[uint32](bat.Vecs[3], i) == 0 {
			table.createAt = vector.GetFixedAtWithTypeCheck[types.TS](bat.Vecs[6], i)
		}
		if last := dropped[tid]; last != nil {
			if last.createAt.LT(&table.createAt) {
				table.createAt = last.createAt
			}
			if last.deleteAt.GT(&table.deleteAt) {
				last.createAt = table.createAt
				continue
			}
		}
		dropped[tid] = table
	}
	return nil
}
