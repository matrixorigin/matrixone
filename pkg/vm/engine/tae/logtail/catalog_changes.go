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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
)

// The appendable file is sealed before checkpointing. Its rows can span
// multiple windows, in any commit order (tombstones are sorted by row ID).
// Keep only the projection needed for replay, never the full mo_tables row.
type catalogProjection struct {
	columns         []*vector.Vector
	commits, aborts *vector.Vector
	bytes           int64
}

func readCatalogProjection(
	ctx context.Context, fs fileservice.FileService, stats *objectio.ObjectStats, columns []uint16,
) (*catalogProjection, error) {
	if stats.BlkCnt() != 1 {
		return nil, moerr.NewInternalErrorf(ctx, "expected one appendable mo_tables block in %s, got %d", stats.ObjectName().String(), stats.BlkCnt())
	}
	data, err := loadCatalogDataMeta(ctx, fs, stats)
	if err != nil {
		return nil, err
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
	var size int64
	for _, col := range seqnums {
		if col >= block.GetMetaColumnCount() || block.ColumnMeta(col).DataType() == 0 {
			return nil, moerr.NewInternalErrorf(ctx, "missing mo_tables column %d", col)
		}
		size += int64(block.ColumnMeta(col).Location().OriginSize())
	}
	// ReadOneBlockAllColumns returns vectors independent of the FileService
	// read result. No pooled batch or file handle survives the read.
	b, err := objectio.ReadOneBlockAllColumns(ctx, &data, stats.ObjectName().String(), 0, seqnums, fileservice.SkipAllCache, fs)
	if err != nil {
		return nil, err
	}
	for i, v := range b.Vecs {
		if v.Length() != int(block.GetRows()) {
			return nil, moerr.NewInternalErrorf(ctx, "invalid mo_tables row count in column %d", seqnums[i])
		}
	}
	p := &catalogProjection{columns: b.Vecs[:len(columns)], commits: b.Vecs[len(columns)], bytes: size}
	if p.commits.GetType().Oid != types.T_TS || p.commits.HasNull() {
		return nil, moerr.NewInternalError(ctx, "invalid mo_tables commit timestamp column")
	}
	if hasAbort {
		p.aborts = b.Vecs[len(columns)+1]
		if p.aborts.GetType().Oid != types.T_bool || p.aborts.HasNull() {
			return nil, moerr.NewInternalError(ctx, "invalid mo_tables abort column")
		}
	}
	return p, nil
}

func (p *catalogProjection) visit(
	start, end types.TS, apply func([]*vector.Vector, int, types.TS) error,
) (bool, error) {
	pending := false
	for i := range p.commits.Length() {
		if p.aborts != nil && vector.GetFixedAtNoTypeCheck[bool](p.aborts, i) {
			continue
		}
		at := vector.GetFixedAtNoTypeCheck[types.TS](p.commits, i)
		if at.GT(&end) {
			pending = true
		} else if !at.LT(&start) {
			if err := apply(p.columns, i, at); err != nil {
				return false, err
			}
		}
	}
	return pending, nil
}

// A scan shares only immutable projections with its predecessor. The durable
// pending index is sufficient after restart, on eviction or on a stats change.
func (sm *SnapshotMeta) readCatalogChanges(
	ctx context.Context, fs fileservice.FileService, start, end types.TS, trackUnflushed bool,
) ([]*tableInfo, []tombstone, map[uint64]struct{}, error) {
	var next map[objectio.ObjectStats]*catalogProjection
	var remaining int64 = catalogReadBudget
	visit := func(
		objects objectIndex, obj *objectInfo, columns []uint16,
		apply func([]*vector.Vector, int, types.TS) error,
	) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		p := sm.catalogProjections[obj.stats]
		if p == nil {
			var err error
			p, err = readCatalogProjection(ctx, fs, &obj.stats, columns)
			if err != nil {
				return err
			}
		}
		if len(p.columns) != len(columns) {
			return moerr.NewInternalError(ctx, "inconsistent mo_tables object kind")
		}
		pending, err := p.visit(start, end, apply)
		if err != nil {
			return err
		}
		if !pending {
			delete(objects, *obj.stats.ObjectName().ObjectId())
		} else if p.bytes <= remaining {
			if next == nil {
				next = make(map[objectio.ObjectStats]*catalogProjection)
			}
			next[obj.stats] = p
			remaining -= p.bytes
		}
		return nil
	}

	var creates []*tableInfo
	var unflushed map[uint64]struct{}
	var packer types.Packer
	defer packer.Close()
	var currentObjLive bool
	addTable := func(cols []*vector.Vector, i int, at types.TS) error {
		table, err := sm.readCatalogRow(&packer, cols, i, at)
		if err != nil {
			return err
		}
		creates = append(creates, table)
		if trackUnflushed && currentObjLive {
			if unflushed == nil {
				unflushed = make(map[uint64]struct{})
			}
			unflushed[table.tid] = struct{}{}
		}
		return nil
	}
	data := sm.pendingCatalog.objects
	ordered := make([]*objectInfo, 0, len(data))
	for _, obj := range data {
		ordered = append(ordered, obj)
	}
	slices.SortFunc(ordered, func(a, b *objectInfo) int {
		return a.createAt.Compare(&b.createAt)
	})
	for _, obj := range ordered {
		currentObjLive = obj.deleteAt.IsEmpty()
		if !currentObjLive {
			sm.aobjDelTsMap[obj.deleteAt] = struct{}{}
		}
		if err := visit(data, obj, catalogRowColumns[:], addTable); err != nil {
			return nil, nil, nil, err
		}
	}

	var drops []tombstone
	addDelete := func(cols []*vector.Vector, i int, at types.TS) error {
		// The matching flush can arrive in a later checkpoint than the
		// tombstone object. Test the transfer at replay time.
		if _, ok := sm.aobjDelTsMap[at]; ok {
			return nil
		}
		if cols[0].GetType().Oid != types.T_Rowid || cols[0].IsNull(uint64(i)) {
			return moerr.NewInternalError(ctx, "invalid catalog tombstone rowid")
		}
		pk, err := decodeCatalogKey(cols[1].GetRawBytesAt(i))
		if err != nil {
			return err
		}
		rid := vector.GetFixedAtNoTypeCheck[types.Rowid](cols[0], i)
		drops = append(drops, tombstone{rowid: rid, pk: pk, ts: at})
		return nil
	}
	tombstones := sm.pendingCatalog.tombstones
	for _, obj := range tombstones {
		if err := visit(tombstones, obj, objectio.TombstoneSeqnums_CN_Created, addDelete); err != nil {
			return nil, nil, nil, err
		}
	}
	sm.catalogProjections = next
	return creates, drops, unflushed, nil
}
