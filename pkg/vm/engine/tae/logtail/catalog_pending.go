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
	"slices"
	"strings"

	catalog2 "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

const (
	pendingCatalogSchema uint16 = iota
	tableOwnerSchema
)

const catalogProjectionBudget = 8 << 20

var catalogRowColumns = [...]uint16{
	catalog2.MO_TABLES_REL_ID_IDX,
	catalog2.MO_TABLES_ACCOUNT_ID_IDX,
	catalog2.MO_TABLES_RELDATABASE_ID_IDX,
	catalog2.MO_TABLES_REL_NAME_IDX,
	catalog2.MO_TABLES_RELDATABASE_IDX,
	catalog2.MO_TABLES_CPKEY_IDX,
	catalog2.MO_TABLES_EXTRA_INFO_IDX,
	catalog2.MO_TABLES_LOGICAL_ID_IDX,
}

type catalogProjection struct {
	data    *batch.Batch
	rows    int
	aborts  *vector.Vector
	memSize int64
}

func (p *catalogProjection) close() {
	if p != nil && p.data != nil {
		p.data.Clean(engine.DebugAllocator)
	}
}

func (p *catalogProjection) visit(
	start, end types.TS,
	apply func(*batch.Batch, int, types.TS) error,
) (bool, error) {
	commit := p.data.Vecs[p.rows]
	pending := false
	for row := 0; row < p.data.RowCount(); row++ {
		if p.aborts != nil && vector.GetFixedAtNoTypeCheck[bool](p.aborts, row) {
			continue
		}
		at := vector.GetFixedAtNoTypeCheck[types.TS](commit, row)
		if at.GT(&end) {
			pending = true
			continue
		}
		if !at.LT(&start) {
			if err := apply(p.data, row, at); err != nil {
				return false, err
			}
		}
	}
	return pending, nil
}

func readCatalogProjection(
	ctx context.Context,
	fs fileservice.FileService,
	stats objectio.ObjectStats,
	columns []uint16,
) (*catalogProjection, error) {
	if stats.BlkCnt() != 1 {
		return nil, moerr.NewInternalErrorf(ctx, "expected one appendable mo_tables block in %s, got %d", stats.ObjectName().String(), stats.BlkCnt())
	}
	location := stats.ObjectLocation()
	meta, err := objectio.FastLoadObjectMeta(ctx, &location, false, fs)
	if err != nil {
		return nil, err
	}
	data, ok := meta.DataMeta()
	if !ok || data.BlockCount() != stats.BlkCnt() || data.BlockIndex().BlockCount() != stats.BlkCnt() {
		return nil, moerr.NewInternalErrorf(ctx, "invalid mo_tables block index for %s", location.Name().String())
	}
	block := data.GetBlockMeta(0)
	layout := objectio.ResolveSpecialColumnLayout(block)
	commit, ok := layout.Resolve(objectio.SEQNUM_COMMITTS)
	if !ok {
		return nil, moerr.NewInternalError(ctx, "missing mo_tables commit timestamp")
	}
	seqnums := make([]uint16, len(columns), len(columns)+2)
	copy(seqnums, columns)
	seqnums = append(seqnums, commit)
	abort, hasAbort := layout.Resolve(objectio.SEQNUM_ABORT)
	if hasAbort {
		seqnums = append(seqnums, abort)
	}
	for _, seqnum := range seqnums {
		if seqnum >= block.GetMetaColumnCount() || block.ColumnMeta(seqnum).DataType() == 0 {
			return nil, moerr.NewInternalErrorf(ctx, "missing mo_tables column %d", seqnum)
		}
	}
	bat, err := objectio.ReadOneBlockAllColumns(
		ctx, &data, stats.ObjectName().String(), 0, seqnums, fileservice.SkipAllCache, fs,
	)
	if err != nil {
		return nil, err
	}
	if len(bat.Vecs) != len(seqnums) {
		bat.Clean(engine.DebugAllocator)
		return nil, moerr.NewInternalErrorf(ctx, "invalid mo_tables projection: got %d columns, want %d", len(bat.Vecs), len(seqnums))
	}
	for i, col := range bat.Vecs {
		if col.Length() != int(block.GetRows()) {
			bat.Clean(engine.DebugAllocator)
			return nil, moerr.NewInternalErrorf(ctx, "invalid mo_tables row count in column %d", seqnums[i])
		}
	}
	commitVec := bat.Vecs[len(columns)]
	if commitVec.GetType().Oid != types.T_TS || commitVec.HasNull() {
		bat.Clean(engine.DebugAllocator)
		return nil, moerr.NewInternalError(ctx, "invalid mo_tables commit timestamp column")
	}
	var abortVec *vector.Vector
	if hasAbort {
		abortVec = bat.Vecs[len(columns)+1]
		if abortVec.GetType().Oid != types.T_bool || (!abortVec.IsConstNull() && abortVec.HasNull()) {
			bat.Clean(engine.DebugAllocator)
			return nil, moerr.NewInternalError(ctx, "invalid mo_tables abort column")
		}
		if abortVec.IsConstNull() {
			abortVec = nil
		}
	}
	return &catalogProjection{data: bat, rows: len(columns), aborts: abortVec, memSize: int64(bat.Size())}, nil
}

func closeUnusedCatalogProjections(
	old, current map[objectio.ObjectStats]*catalogProjection,
) {
	for stats, projection := range old {
		if current[stats] != projection {
			projection.close()
		}
	}
}

func recordCatalogObject(index catalogObjectIndex, stats objectio.ObjectStats, create, drop types.TS) {
	id := *stats.ObjectName().ObjectId()
	info := index[id]
	if info == nil {
		info = &objectInfo{stats: stats}
		index[id] = info
	} else if stats.GetAppendable() || !info.stats.GetAppendable() {
		info.stats = stats
	}
	if !create.IsEmpty() {
		info.createAt = create
	}
	if !drop.IsEmpty() {
		info.deleteAt = drop
	}
}

func appendPendingCatalogObjects(bat *batch.Batch, index catalogObjectIndex) error {
	stats := bat.Vecs[0]
	created := bat.Vecs[1]
	deleted := bat.Vecs[2]
	delta := bat.Vecs[3]
	tids := bat.Vecs[4]
	for _, info := range index {
		if err := vector.AppendBytes(stats, info.stats[:], false, engine.DebugAllocator); err != nil {
			return err
		}
		if err := vector.AppendFixed[types.TS](created, info.createAt, false, engine.DebugAllocator); err != nil {
			return err
		}
		if err := vector.AppendFixed[types.TS](deleted, info.deleteAt, false, engine.DebugAllocator); err != nil {
			return err
		}
		if err := vector.AppendBytes(delta, nil, true, engine.DebugAllocator); err != nil {
			return err
		}
		if err := vector.AppendFixed[uint64](tids, catalog2.MO_TABLES_ID, false, engine.DebugAllocator); err != nil {
			return err
		}
	}
	return nil
}

func writePendingCatalog(writer *objectio.ObjectWriter, pending pendingCatalogInfo) error {
	for _, index := range []catalogObjectIndex{pending.objects, pending.tombstones} {
		bat := batch.NewWithSize(len(objectInfoSchemaTypes))
		for i, typ := range objectInfoSchemaTypes {
			bat.Vecs[i] = vector.NewVec(typ, engine.DebugAllocator)
		}
		if err := appendPendingCatalogObjects(bat, index); err != nil {
			bat.Clean(engine.DebugAllocator)
			return err
		}
		bat.SetRowCount(bat.Vecs[0].Length())
		_, _, err := writer.WriteSubBlock(bat, objectio.ConvertToSchemaType(pendingCatalogSchema))
		bat.Clean(engine.DebugAllocator)
		if err != nil {
			return err
		}
	}
	return nil
}

func readPendingCatalog(ctx context.Context, reader *ioutil.BlockReader) (pendingCatalogInfo, error) {
	return readPendingCatalogWithAllocator(ctx, reader, engine.DebugAllocator)
}

func readPendingCatalogWithAllocator(
	ctx context.Context, reader *ioutil.BlockReader, mp *mpool.MPool,
) (pendingCatalogInfo, error) {
	pending := pendingCatalogInfo{}
	pending.init()
	idxes := make([]uint16, len(objectInfoSchemaTypes))
	for i := range idxes {
		idxes[i] = uint16(i)
	}
	batches, release, err := reader.LoadSubColumns(
		ctx, idxes, objectInfoSchemaTypes, pendingCatalogSchema, mp,
	)
	if release != nil {
		defer release()
	}
	if err != nil {
		return pendingCatalogInfo{}, err
	}
	if len(batches) != 2 {
		return pendingCatalogInfo{}, moerr.NewInternalErrorf(ctx, "incomplete pending catalog: got %d blocks", len(batches))
	}
	for block, bat := range batches {
		if bat == nil || len(bat.Vecs) != len(objectInfoSchemaTypes) {
			return pendingCatalogInfo{}, moerr.NewInternalErrorf(ctx, "invalid pending catalog block %d", block)
		}
		defer bat.Clean(mp)
		for col, vec := range bat.Vecs {
			if vec == nil || vec.Length() != bat.RowCount() || vec.GetType().Oid != objectInfoSchemaTypes[col].Oid {
				return pendingCatalogInfo{}, moerr.NewInternalErrorf(ctx, "invalid pending catalog column %d in block %d", col, block)
			}
		}
		if bat.Vecs[0].GetType().Oid != types.T_varchar ||
			bat.Vecs[1].GetType().Oid != types.T_TS || bat.Vecs[2].GetType().Oid != types.T_TS ||
			bat.Vecs[4].GetType().Oid != types.T_uint64 {
			return pendingCatalogInfo{}, moerr.NewInternalErrorf(ctx, "invalid pending catalog schema in block %d", block)
		}
		if bat.Vecs[0].HasNull() || bat.Vecs[1].HasNull() || bat.Vecs[2].HasNull() || bat.Vecs[4].HasNull() {
			return pendingCatalogInfo{}, moerr.NewInternalErrorf(ctx, "null pending catalog value in block %d", block)
		}
		index := pending.objects
		if block == 1 {
			index = pending.tombstones
		}
		stats := bat.Vecs[0]
		created := vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[1])
		deleted := vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[2])
		tids := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[4])
		for row := 0; row < bat.RowCount(); row++ {
			if tids[row] != catalog2.MO_TABLES_ID || stats.GetType().Oid != types.T_varchar {
				return pendingCatalogInfo{}, moerr.NewInternalErrorf(ctx, "invalid pending mo_tables object in block %d", block)
			}
			raw := stats.GetBytesAt(row)
			if len(raw) != len(objectio.ObjectStats{}) {
				return pendingCatalogInfo{}, moerr.NewInternalErrorf(ctx, "invalid pending object stats in block %d", block)
			}
			objectStats := objectio.ObjectStats(raw)
			objectID := objectStats.ObjectName().ObjectId()
			if !objectStats.GetAppendable() || objectStats.BlkCnt() == 0 || objectID == nil {
				return pendingCatalogInfo{}, moerr.NewInternalErrorf(ctx, "invalid pending object %s", objectStats.ObjectName().String())
			}
			id := *objectID
			if _, duplicate := index[id]; duplicate {
				return pendingCatalogInfo{}, moerr.NewInternalErrorf(ctx, "duplicate pending object %s", objectStats.ObjectName().String())
			}
			index[id] = &objectInfo{stats: objectStats, createAt: created[row], deleteAt: deleted[row]}
		}
	}
	return pending, context.Cause(ctx)
}

// SetCatalogEnd marks the checkpoint boundary represented by the paired .snap
// and .acct files. Pending object rows at or before it have already been applied.
func (sm *SnapshotMeta) SetCatalogEnd(end types.TS) {
	sm.Lock()
	sm.catalogEnd = end
	sm.Unlock()
}

// LoadPendingCatalogLocations returns physical files retained by a snapshot's
// pending-catalog subblocks so backup closure can include them.
func LoadPendingCatalogLocations(
	ctx context.Context, name string, fs fileservice.FileService,
) ([]objectio.Location, error) {
	reader, err := ioutil.NewFileReaderNoCache(fs, name)
	if err != nil {
		return nil, err
	}
	if _, err := reader.LoadAllBlocks(ctx, engine.CheckpointAllocator); err != nil {
		return nil, err
	}
	pending, err := readPendingCatalog(ctx, reader)
	if err != nil {
		return nil, err
	}
	locations := make(map[string]objectio.Location, len(pending.objects)+len(pending.tombstones))
	for _, index := range []catalogObjectIndex{pending.objects, pending.tombstones} {
		for _, info := range index {
			loc := info.stats.ObjectLocation()
			locations[loc.Name().String()] = loc
		}
	}
	result := make([]objectio.Location, 0, len(locations))
	for _, loc := range locations {
		result = append(result, loc)
	}
	slices.SortFunc(result, func(a, b objectio.Location) int {
		return strings.Compare(a.Name().String(), b.Name().String())
	})
	return result, context.Cause(ctx)
}
