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
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/compute"
)

// Only replacements and physical children need an entry. GC and backup
// must follow the same edges when testing a table policy.
type tableOwners map[uint64]pitrOwnership

type pitrOwnership struct {
	parentID, logicalID uint64
}

// In older catalog blocks the commit timestamp occupies the logical ID slot.
func pitrLogicalID(v *vector.Vector, row int) uint64 {
	if v == nil || v.GetType().Oid != types.T_uint64 || v.IsNull(uint64(row)) {
		return 0
	}
	return vector.GetFixedAtWithTypeCheck[uint64](v, row)
}

func pitrParent(extra *vector.Vector, row int) (uint64, error) {
	if extra.IsNull(uint64(row)) {
		return 0, nil
	}
	var schema api.SchemaExtra
	if err := schema.Unmarshal(extra.GetBytesAt(row)); err != nil {
		return 0, err
	}
	if features.IsPartition(schema.FeatureFlag) || features.IsIndexTable(schema.FeatureFlag) {
		return schema.ParentTableID, nil
	}
	return 0, nil
}

func (owners tableOwners) record(tid uint64, extra, logical *vector.Vector, row int) error {
	parent, err := pitrParent(extra, row)
	if err != nil {
		return err
	}
	id := pitrLogicalID(logical, row)
	if id == tid {
		id = 0
	}
	if parent == 0 && id == 0 {
		return nil
	}
	// A physical ID is never reused. Reading an older version without
	// one of the columns must not erase a link from a newer version.
	owner := owners[tid]
	if (parent != 0 && owner.parentID != 0 && parent != owner.parentID) ||
		(id != 0 && owner.logicalID != 0 && id != owner.logicalID) {
		return moerr.NewInternalErrorNoCtxf("conflicting mo_tables ownership for table %d", tid)
	}
	if parent != 0 {
		owner.parentID = parent
	}
	if id != 0 {
		owner.logicalID = id
	}
	owners[tid] = owner
	return nil
}

func (owners tableOwners) lowerBound(p *PitrInfo, account uint32, db, tid uint64) types.TS {
	ts := p.GetTS(account, db, tid)
	if len(p.tables) == 0 {
		return ts
	}
	// The longest ownership chain is index -> partition -> base table.
	for depth := 0; depth <= 2 && tid != 0; depth++ {
		owner := owners[tid]
		for _, id := range []uint64{owner.logicalID, owner.parentID} {
			if id == 0 {
				continue
			}
			if b := p.tables[id]; len(b) > 0 && (ts.IsEmpty() || b[0].LT(&ts)) {
				ts = b[0]
			}
		}
		tid = owner.parentID
	}
	return ts
}

// A table snapshot covers its database, including hidden tables. A logical
// ID can outlive the original physical row in the GC catalog.
func (sm *SnapshotMeta) tableSnapshotDBs(snapshots *SnapshotInfo) map[uint64][]types.TS {
	if len(snapshots.tables) == 0 {
		return nil
	}
	byDB := make(map[uint64][]types.TS)
	var missing map[uint64][]types.TS
	for tid, points := range snapshots.tables {
		if len(points) == 0 {
			continue
		}
		if table := sm.tableIDIndex[tid]; table != nil {
			byDB[table.dbID] = append(byDB[table.dbID], points...)
		} else {
			if missing == nil {
				missing = make(map[uint64][]types.TS)
			}
			missing[tid] = points
		}
	}
	if len(missing) > 0 {
		for tid, owner := range sm.owners {
			points := missing[owner.logicalID]
			if len(points) == 0 {
				continue
			}
			if table := sm.tableIDIndex[tid]; table != nil {
				byDB[table.dbID] = append(byDB[table.dbID], points...)
				delete(missing, owner.logicalID)
				if len(missing) == 0 {
					break
				}
			}
		}
	}
	for db, points := range byDB {
		byDB[db] = compute.SortAndDedup(points, (*types.TS).LT, (*types.TS).EQ)
	}
	return byDB
}

func (p *SnapshotInfo) forTable(t *tableInfo, byDB map[uint64][]types.TS) []types.TS {
	tables, db, account := byDB[t.dbID], p.database[t.dbID], p.account[t.accountID]
	// tableSnapshotDBs already sorted and deduplicated these points.
	// Share the read-only slice unless another scope contributes.
	other := len(db) + len(account) + len(p.cluster)
	if other == 0 {
		return tables
	}
	points := make([]types.TS, 0, len(tables)+other)
	points = append(points, tables...)
	points = append(points, db...)
	points = append(points, account...)
	points = append(points, p.cluster...)
	return compute.SortAndDedup(points, (*types.TS).LT, (*types.TS).EQ)
}

// Checkpoints can repeat a file, or split its creation and deletion
// across roots. A drop wins independently of scan order.
type historyObjects map[objectio.ObjectId]*objectInfo

func (objects historyObjects) collect(ctx context.Context, reader *CKPReader, cut types.TS) error {
	if err := reader.ReadMeta(ctx); err != nil {
		return err
	}
	return reader.ConsumeCheckpointWithTableID(ctx, func(_ context.Context, _ fileservice.FileService, obj objectio.ObjectEntry, tomb bool) error {
		if tomb || obj.Extent().End() == 0 {
			return nil
		}
		if !cut.IsEmpty() && (obj.CreateTime.GT(&cut) || (obj.GetAppendable() && obj.DeleteTime.IsEmpty())) {
			return nil
		}
		id := *obj.ObjectName().ObjectId()
		if objects[id] == nil || !obj.DeleteTime.IsEmpty() {
			objects[id] = &objectInfo{stats: obj.ObjectStats, createAt: obj.CreateTime, deleteAt: obj.DeleteTime}
		}
		return nil
	})
}

var tableOwnerTypes = []types.Type{types.T_uint64.ToType(), types.T_uint64.ToType(), types.T_uint64.ToType()}

// A filtered global checkpoint can omit the only mo_tables row linking
// a retired index to its parent. Commit the links with the catalog cut.
func (sm *SnapshotMeta) writeTableOwners(writer *objectio.ObjectWriter, mp *mpool.MPool) error {
	var base tableOwners
	if sm.base != nil {
		base = sm.base.owners
	}
	links := batch.NewWithSchema(false, nil, tableOwnerTypes)
	defer links.Clean(mp)
	capacity := len(base) + len(sm.owners)
	if err := links.PreExtend(mp, capacity); err != nil {
		return err
	}
	batch.SetLength(links, capacity)
	ids := vector.MustFixedColWithTypeCheck[uint64](links.Vecs[0])
	parents := vector.MustFixedColWithTypeCheck[uint64](links.Vecs[1])
	logical := vector.MustFixedColWithTypeCheck[uint64](links.Vecs[2])
	n := 0
	appendLink := func(id uint64, owner pitrOwnership) {
		ids[n], parents[n], logical[n] = id, owner.parentID, owner.logicalID
		n++
	}
	for id, owner := range base {
		if _, updated := sm.owners[id]; !updated {
			appendLink(id, owner)
		}
	}
	for id, owner := range sm.owners {
		appendLink(id, owner)
	}
	batch.SetLength(links, n)
	_, _, err := writer.WriteSubBlock(links, objectio.ConvertToSchemaType(tableOwnerSchema))
	return err
}

func (file *snapshotFile) readTableOwners(ctx context.Context, tables map[uint64]*tableInfo) (tableOwners, error) {
	blocks, release, err := file.reader.LoadSubColumns(ctx, []uint16{0, 1, 2}, tableOwnerTypes, tableOwnerSchema, common.DebugAllocator)
	if release != nil {
		defer release()
	}
	if err != nil {
		return nil, err
	}
	if len(blocks) != 1 {
		return nil, moerr.NewInternalError(ctx, "incomplete GC table ownership")
	}
	b := blocks[0]
	for _, v := range b.Vecs {
		if v.GetType().Oid != types.T_uint64 || v.Length() != b.RowCount() || v.HasNull() {
			return nil, moerr.NewInternalError(ctx, "invalid GC table ownership column")
		}
	}
	ids := vector.MustFixedColWithTypeCheck[uint64](b.Vecs[0])
	parents := vector.MustFixedColWithTypeCheck[uint64](b.Vecs[1])
	logical := vector.MustFixedColWithTypeCheck[uint64](b.Vecs[2])
	owners := make(tableOwners, len(ids))
	for i, id := range ids {
		owner := pitrOwnership{parentID: parents[i], logicalID: logical[i]}
		if _, duplicate := owners[id]; duplicate || tables[id] == nil || owner == (pitrOwnership{}) {
			return nil, moerr.NewInternalErrorf(ctx, "invalid GC ownership for table %d", id)
		}
		owners[id] = owner
	}
	return owners, context.Cause(ctx)
}

func (owners tableOwners) load(ctx context.Context, fs fileservice.FileService, mp *mpool.MPool, objects historyObjects) error {
	// Bound both remote reads and resident batches. Only merging a decoded
	// block needs serialization: two catalog files may describe the same ID.
	var mu sync.Mutex
	read := func(ctx context.Context, obj *objectInfo) error {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		loc := obj.stats.ObjectLocation()
		meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
		if err != nil {
			return err
		}
		data, ok := meta.DataMeta()
		if !ok {
			return moerr.NewInternalErrorf(ctx, "missing mo_tables data in %s", loc.Name().String())
		}
		for block := uint32(0); block < data.BlockCount(); block++ {
			if err := owners.readBlock(ctx, fs, mp, &mu, &data, loc.Name().String(), block); err != nil {
				return err
			}
		}
		return context.Cause(ctx)
	}
	if len(objects) <= 1 {
		for _, obj := range objects {
			return read(ctx, obj)
		}
		return context.Cause(ctx)
	}
	group, readCtx := errgroup.WithContext(ctx)
	group.SetLimit(4)
	for _, obj := range objects {
		if readCtx.Err() != nil {
			break
		}
		group.Go(func() error { return read(readCtx, obj) })
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return context.Cause(ctx)
}

func (owners tableOwners) readBlock(
	ctx context.Context, fs fileservice.FileService, mp *mpool.MPool, mu *sync.Mutex,
	data *objectio.ObjectDataMeta, name string, block uint32,
) error {
	bm := data.GetBlockMeta(block)
	// ColumnCount excludes holes in projected blocks. Inspect the actual
	// sequence number before requesting the optional logical ID.
	if bm.GetMetaColumnCount() <= catalog.MO_TABLES_EXTRA_INFO_IDX ||
		bm.ColumnMeta(catalog.MO_TABLES_REL_ID_IDX).DataType() != uint8(types.T_uint64) ||
		bm.ColumnMeta(catalog.MO_TABLES_EXTRA_INFO_IDX).DataType() == 0 {
		return moerr.NewInternalErrorf(ctx, "missing mo_tables ownership columns in %s", name)
	}
	cols := []uint16{catalog.MO_TABLES_REL_ID_IDX, catalog.MO_TABLES_EXTRA_INFO_IDX}
	if bm.GetMetaColumnCount() > catalog.MO_TABLES_LOGICAL_ID_IDX &&
		bm.ColumnMeta(catalog.MO_TABLES_LOGICAL_ID_IDX).DataType() == uint8(types.T_uint64) {
		cols = append(cols, catalog.MO_TABLES_LOGICAL_ID_IDX)
	}
	b, err := objectio.ReadOneBlockAllColumns(ctx, data, name, block, cols, fileservice.SkipAllCache, fs)
	if err != nil {
		return err
	}
	defer b.Clean(mp)
	mu.Lock()
	defer mu.Unlock()
	var logical *vector.Vector
	if len(b.Vecs) > 2 {
		logical = b.Vecs[2]
	}
	for i, tid := range vector.MustFixedColWithTypeCheck[uint64](b.Vecs[0]) {
		if err := owners.record(tid, b.Vecs[1], logical, i); err != nil {
			return err
		}
	}
	return nil
}
