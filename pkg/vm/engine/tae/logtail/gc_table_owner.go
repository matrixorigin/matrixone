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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
)

type gcTableOwner struct {
	parentID  uint64
	logicalID uint64
}

func (p *SnapshotInfo) HasTablePITR() bool {
	return len(p.tables) != 0
}

// TablePITRStart bounds conservative retention for unresolved physical IDs.
func (p *SnapshotInfo) TablePITRStart() (start types.TS) {
	for _, bounds := range p.tables {
		if len(bounds) > 0 && (start.IsEmpty() || bounds[0].LT(&start)) {
			start = bounds[0]
		}
	}
	return
}

func gcOwner(extra *vector.Vector, logical []*vector.Vector, row int) (gcTableOwner, error) {
	var owner gcTableOwner
	// In older catalog blocks the logical ID is absent or the commit
	// timestamp occupies its slot.
	if len(logical) > 0 && logical[0].GetType().Oid == types.T_uint64 && !logical[0].IsNull(uint64(row)) {
		owner.logicalID = vector.GetFixedAtWithTypeCheck[uint64](logical[0], row)
	}
	if !extra.IsNull(uint64(row)) {
		var schema api.SchemaExtra
		if err := schema.Unmarshal(extra.GetBytesAt(row)); err != nil {
			return gcTableOwner{}, err
		}
		if features.IsPartition(schema.FeatureFlag) || features.IsIndexTable(schema.FeatureFlag) {
			owner.parentID = schema.ParentTableID
		}
	}
	return owner, nil
}

// ReplayTableOwners restores the in-memory links omitted by the GC table
// cache. Read superseded mo_tables rows too: a table dropped within the
// PITR window can still be restored. Publish only after the entire scan.
func (sm *SnapshotMeta) ReplayTableOwners(
	ctx context.Context, fs fileservice.FileService, mp *mpool.MPool, start types.TS, readers []*CKPReader,
) error {
	objects := make(map[objectio.ObjectId]objectio.ObjectEntry)
	for _, reader := range readers {
		if err := reader.ReadMeta(ctx); err != nil {
			return err
		}
		err := reader.ConsumeCheckpointWithTableID(ctx, func(
			_ context.Context, _ fileservice.FileService, obj objectio.ObjectEntry, tomb bool,
		) error {
			if tomb || obj.Extent().End() == 0 {
				return nil
			}
			id := *obj.ObjectName().ObjectId()
			if _, ok := objects[id]; !ok || !obj.DeleteTime.IsEmpty() {
				objects[id] = obj
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	owners := make(map[uint64]gcTableOwner)
	for _, obj := range objects {
		if !obj.DeleteTime.IsEmpty() && !obj.DeleteTime.GT(&start) {
			continue
		}
		if err := readGCTableOwners(ctx, fs, mp, obj.ObjectLocation(), owners); err != nil {
			return err
		}
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if len(owners) == 0 {
		return moerr.NewInternalError(ctx, "GC cannot rebuild table PITR ownership from empty mo_tables history")
	}
	sm.Lock()
	defer sm.Unlock()
	for tid, table := range sm.tableIDIndex {
		owner, ok := owners[tid]
		table.ownerPending = !ok
		if ok {
			table.owner = owner
		}
	}
	return nil
}

func readGCTableOwners(
	ctx context.Context, fs fileservice.FileService, mp *mpool.MPool,
	loc objectio.Location, owners map[uint64]gcTableOwner,
) error {
	meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
	if err != nil {
		return err
	}
	data, ok := meta.DataMeta()
	if !ok {
		return moerr.NewInternalErrorf(ctx, "GC missing mo_tables data in %s", loc.Name().String())
	}
	for block := uint32(0); block < data.BlockCount(); block++ {
		cols := []uint16{catalog.MO_TABLES_REL_ID_IDX, catalog.MO_TABLES_EXTRA_INFO_IDX}
		bm := data.GetBlockMeta(block)
		// ColumnCount counts stored columns, not the largest sequence
		// number. A projected block can have holes or hidden columns.
		if bm.GetMetaColumnCount() <= catalog.MO_TABLES_EXTRA_INFO_IDX ||
			bm.ColumnMeta(catalog.MO_TABLES_EXTRA_INFO_IDX).DataType() == 0 {
			return moerr.NewInternalErrorf(ctx, "GC missing mo_tables.extra_info in %s", loc.Name().String())
		}
		if bm.GetMetaColumnCount() > catalog.MO_TABLES_LOGICAL_ID_IDX &&
			bm.ColumnMeta(catalog.MO_TABLES_LOGICAL_ID_IDX).DataType() == uint8(types.T_uint64) {
			cols = append(cols, catalog.MO_TABLES_LOGICAL_ID_IDX)
		}
		b, err := objectio.ReadOneBlockAllColumns(ctx, &data, loc.Name().String(), block, cols, fileservice.SkipAllCache, fs)
		if err != nil {
			return err
		}
		for i, tid := range vector.MustFixedColWithTypeCheck[uint64](b.Vecs[0]) {
			owner, err := gcOwner(b.Vecs[1], b.Vecs[2:], i)
			if err != nil {
				b.Clean(mp)
				return err
			}
			if prev, ok := owners[tid]; ok {
				// Superseded rows can lack a logical ID on upgrade. Never
				// let iteration order discard a known ownership edge.
				if owner.logicalID == 0 {
					owner.logicalID = prev.logicalID
				}
				if owner.parentID == 0 {
					owner.parentID = prev.parentID
				}
				if (prev.logicalID != 0 && prev.logicalID != owner.logicalID) ||
					(prev.parentID != 0 && prev.parentID != owner.parentID) {
					b.Clean(mp)
					return moerr.NewInternalErrorf(ctx, "GC conflicting PITR owners for table %d", tid)
				}
			}
			owners[tid] = owner
		}
		b.Clean(mp)
	}
	return nil
}
