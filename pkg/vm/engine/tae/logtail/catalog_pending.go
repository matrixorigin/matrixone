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
	data   *batch.Batch
	width  int
	aborts *vector.Vector
}

func (p *catalogProjection) close() {
	if p != nil && p.data != nil {
		p.data.Clean(engine.DebugAllocator)
	}
}

// Ordinary mo_tables rows only cancel a DROP at the same or an earlier
// timestamp. Keep their IDs and visibility columns across checkpoint scans.
// A block containing catalog or explicitly registered tables needs all fields.
func (p *catalogProjection) trimTableRows(sm *SnapshotMeta) {
	for row := 0; row < p.data.RowCount(); row++ {
		if p.data.Vecs[4].UnsafeGetStringAt(row) == catalog2.MO_CATALOG ||
			sm.isSpecialLocked(vector.GetFixedAtNoTypeCheck[uint64](p.data.Vecs[0], row)) {
			return
		}
	}
	for _, col := range p.data.Vecs[1:p.width] {
		col.Free(engine.DebugAllocator)
	}
	p.data.Vecs = slices.Delete(p.data.Vecs, 1, p.width)
	p.width = 1
}

func (p *catalogProjection) visit(
	start, end types.TS,
	apply func([]*vector.Vector, int, types.TS) error,
) (bool, error) {
	commit := p.data.Vecs[p.width]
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
			if err := apply(p.data.Vecs[:p.width], row, at); err != nil {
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
	return &catalogProjection{data: bat, width: len(columns), aborts: abortVec}, nil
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

// Snapshot objects and pending catalog objects share the same persisted
// columns. Column 3 is reserved for a delta location and is never consulted.
func appendGCObject(bat *batch.Batch, tid uint64, info *objectInfo) error {
	mp := engine.DebugAllocator
	if err := vector.AppendBytes(bat.Vecs[0], info.stats[:], false, mp); err != nil {
		return err
	}
	if err := vector.AppendFixed(bat.Vecs[1], info.createAt, false, mp); err != nil {
		return err
	}
	if err := vector.AppendFixed(bat.Vecs[2], info.deleteAt, false, mp); err != nil {
		return err
	}
	if err := vector.AppendBytes(bat.Vecs[3], nil, true, mp); err != nil {
		return err
	}
	return vector.AppendFixed(bat.Vecs[4], tid, false, mp)
}

func visitGCObjects(ctx context.Context, bat *batch.Batch, visit func(uint64, *objectInfo) error) error {
	if bat == nil || len(bat.Vecs) != len(objectInfoSchemaTypes) {
		return moerr.NewInternalError(ctx, "invalid GC object block")
	}
	for _, col := range [...]int{0, 1, 2, 4} {
		v := bat.Vecs[col]
		if v == nil || v.Length() != bat.RowCount() || v.GetType().Oid != objectInfoSchemaTypes[col].Oid || v.HasNull() {
			return moerr.NewInternalErrorf(ctx, "invalid GC object column %d", col)
		}
	}
	for row := 0; row < bat.RowCount(); row++ {
		raw := bat.Vecs[0].GetBytesAt(row)
		if len(raw) != len(objectio.ObjectStats{}) {
			return moerr.NewInternalErrorf(ctx, "invalid GC object stats at row %d", row)
		}
		info := &objectInfo{
			stats:    objectio.ObjectStats(raw),
			createAt: vector.GetFixedAtNoTypeCheck[types.TS](bat.Vecs[1], row),
			deleteAt: vector.GetFixedAtNoTypeCheck[types.TS](bat.Vecs[2], row),
		}
		if err := visit(vector.GetFixedAtNoTypeCheck[uint64](bat.Vecs[4], row), info); err != nil {
			return err
		}
	}
	return context.Cause(ctx)
}

func writePendingCatalog(writer *objectio.ObjectWriter, pending pendingCatalogInfo) error {
	for _, index := range []catalogObjectIndex{pending.objects, pending.tombstones} {
		bat := batch.NewWithTypes(objectInfoSchemaTypes, engine.DebugAllocator)
		for _, info := range index {
			if err := appendGCObject(bat, catalog2.MO_TABLES_ID, info); err != nil {
				bat.Clean(engine.DebugAllocator)
				return err
			}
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
	batches, release, err := reader.LoadSubColumns(
		ctx, []uint16{0, 1, 2, 3, 4}, objectInfoSchemaTypes, pendingCatalogSchema, engine.DebugAllocator,
	)
	if release != nil {
		defer release()
	}
	for _, bat := range batches {
		if bat != nil {
			defer bat.Clean(engine.DebugAllocator)
		}
	}
	if err != nil {
		return pendingCatalogInfo{}, err
	}
	if len(batches) != 2 {
		return pendingCatalogInfo{}, moerr.NewInternalErrorf(ctx, "incomplete pending catalog: got %d blocks", len(batches))
	}
	var pending pendingCatalogInfo
	pending.init()
	for i, index := range []catalogObjectIndex{pending.objects, pending.tombstones} {
		err := visitGCObjects(ctx, batches[i], func(tid uint64, info *objectInfo) error {
			stats := &info.stats
			id := stats.ObjectName().ObjectId()
			if tid != catalog2.MO_TABLES_ID || !stats.GetAppendable() || stats.BlkCnt() != 1 || id == nil {
				return moerr.NewInternalErrorf(ctx, "invalid pending mo_tables object in block %d", i)
			}
			if index[*id] != nil {
				return moerr.NewInternalErrorf(ctx, "duplicate pending object %s", stats.ObjectName().String())
			}
			index[*id] = info
			return nil
		})
		if err != nil {
			return pendingCatalogInfo{}, err
		}
	}
	return pending, nil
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
