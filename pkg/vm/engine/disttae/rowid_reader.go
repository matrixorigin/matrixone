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

package disttae

import (
	"context"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
)

var _ engine.RowIDReaderFactory = (*txnTableDelegate)(nil)

type rowIDReader struct {
	table      *txnTableDelegate
	state      *logtailreplay.PartitionState
	tombstones *tombstoneObjectIndex
}

func (tbl *txnTableDelegate) NewRowIDReader() engine.RowIDReader {
	return &rowIDReader{table: tbl}
}

// ReadRowsByRowID resolves committed rows against one partition state. Only
// blocks with unresolved row IDs enter the historical disk read.
func (r *rowIDReader) ReadRowsByRowID(
	ctx context.Context,
	rowids []types.Rowid,
	snapshot types.TS,
	attrs []string,
	mp *mpool.MPool,
	budget *engine.RowIDReadBudget,
) ([][]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(rowids) > engine.MaxRowIDReadRows {
		return nil, engine.ErrRowIDReadLimit
	}
	tbl := r.table
	if tbl.combined.is {
		return nil, moerr.NewInternalErrorNoCtx("rowid lookup is not supported for combined relations")
	}
	if len(rowids) == 0 {
		return nil, nil
	}
	if mp == nil {
		mp = tbl.origin.proc.Load().Mp()
	}

	def := tbl.origin.GetTableDef(ctx)
	cfg := snapshotScanReaderConfig{
		attrs:    append([]string{catalog.Row_ID}, attrs...),
		seqnums:  make([]uint16, 1, len(attrs)+1),
		colTypes: make([]types.Type, 1, len(attrs)+1),
	}
	cfg.seqnums[0] = objectio.SEQNUM_ROWID
	cfg.colTypes[0] = types.T_Rowid.ToType()
	for _, attr := range attrs {
		idx, ok := def.Name2ColIndex[attr]
		if !ok {
			idx, ok = def.Name2ColIndex[strings.ToLower(attr)]
		}
		if !ok || idx < 0 || int(idx) >= len(def.Cols) {
			return nil, moerr.NewInternalErrorNoCtxf("rowid lookup column %q not found", attr)
		}
		col := def.Cols[idx]
		cfg.seqnums = append(cfg.seqnums, uint16(col.Seqnum))
		cfg.colTypes = append(cfg.colTypes, plan2.ExprType2Type(&col.Typ))
	}

	// Pin the immutable state lazily. Insert-only refreshes need no history.
	var err error
	if r.state == nil {
		state, err := tbl.origin.getPartitionState(ctx)
		if err != nil {
			return nil, err
		}
		r.state = state
	}
	// A nil value denotes a requested row that has not been copied yet.
	rows := make(map[types.Rowid][]any, len(rowids))
	pending := make(map[types.Blockid]int)
	for _, id := range rowids {
		if _, exists := rows[id]; !exists {
			rows[id] = nil
			pending[id.CloneBlockID()]++
		}
	}

	var disk []types.Blockid
	vecs := make([]*vector.Vector, len(attrs))
	for block, count := range pending {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		iter := r.state.NewRowsIter(snapshot, &block, false)
		for count > 0 && iter.Next() {
			if err = ctx.Err(); err != nil {
				break
			}
			entry := iter.Entry()
			if row, ok := rows[entry.RowID]; !ok || row != nil || entry.Batch == nil {
				continue
			}
			rows[entry.RowID], err = copyReplayRow(entry, attrs, vecs, budget)
			if err != nil {
				break
			}
			count--
		}
		_ = iter.Close()
		if err != nil {
			return nil, err
		}
		if count > 0 {
			disk = append(disk, block)
		}
	}
	if len(disk) != 0 {
		if err := r.readPersistedRowIDs(ctx, snapshot, disk, cfg, rows, mp, budget); err != nil {
			return nil, err
		}
	}

	result := make([][]any, len(rowids))
	for i, id := range rowids {
		if rows[id] == nil {
			return nil, moerr.NewInternalErrorNoCtxf("rowid %s not found at snapshot %s", id.String(), snapshot.String())
		}
		result[i] = rows[id]
	}
	return result, nil
}

func copyReplayRow(entry *logtailreplay.RowEntry, attrs []string, vecs []*vector.Vector, budget *engine.RowIDReadBudget) ([]any, error) {
	for i, attr := range attrs {
		idx := slices.IndexFunc(entry.Batch.Attrs, func(name string) bool { return strings.EqualFold(name, attr) })
		if idx < 0 || idx >= len(entry.Batch.Vecs) || entry.Batch.Vecs[idx] == nil {
			return nil, moerr.NewInternalErrorNoCtxf("historical row is missing column %q", attr)
		}
		vecs[i] = entry.Batch.Vecs[idx]
	}
	return copyRowIDReaderRow(vecs, int(entry.Offset), budget)
}

func (r *rowIDReader) readPersistedRowIDs(
	ctx context.Context, snapshot types.TS,
	blocks []types.Blockid, cfg snapshotScanReaderConfig, rows map[types.Rowid][]any,
	mp *mpool.MPool, budget *engine.RowIDReadBudget,
) error {
	// Group blocks by object so each historical object is resolved once,
	// including objects since retired by a merge.
	slices.SortFunc(blocks, func(a, b types.Blockid) int { return a.Compare(&b) })
	ranges := objectio.PreAllocBlockInfoSlice(len(blocks))
	tbl := r.table.origin
	fs := tbl.getTxn().engine.fs
	for len(blocks) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := *objectio.ShortName(&blocks[0])
		obj, visible, err := r.state.GetVisibleDataObject(name, snapshot)
		if err != nil {
			return err
		}
		var meta []objectio.BlockObject
		if visible && obj.Rows() == 0 {
			loc := obj.ObjectLocation()
			loaded, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
			if err != nil {
				return err
			}
			var ok bool
			meta, ok = loaded.CheckedDataBlocks(uint16(obj.BlkCnt()))
			if !ok || uint32(len(meta)) != obj.BlkCnt() {
				return moerr.NewInternalErrorNoCtxf("invalid block metadata for %s", loc.String())
			}
		}
		for len(blocks) > 0 && *objectio.ShortName(&blocks[0]) == name {
			seq := blocks[0].Sequence()
			blocks = blocks[1:]
			if !visible || uint32(seq) >= obj.BlkCnt() {
				continue
			}
			blk := obj.ConstructBlockInfo(seq)
			if meta != nil {
				blk.MetaLocation().SetRows(meta[seq].GetRows())
			}
			ranges.AppendBlockInfo(&blk)
		}
	}
	if ranges.Len() == 0 {
		return nil
	}

	// The memory lookup is complete. Use the normal block reader and its
	// block-local tombstone filtering at the delete's predecessor timestamp.
	if r.tombstones == nil && r.state.ApproxTombstoneObjectsNum() != 0 {
		idx, err := newHistoricalTombstoneIndex(ctx, r.state, snapshot)
		if err != nil {
			return err
		}
		r.tombstones = idx
	}
	source, err := NewLocalDataSource(ctx, tbl, 0, r.state, ranges, nil, true,
		engine.Policy_CheckCommittedOnly, engine.GeneralLocalDataSource)
	if err != nil {
		return err
	}
	source.snapshotTS = snapshot
	source.pStateTombstoneObjects.index = r.tombstones
	// A sparse lookup should not prefetch whole objects.
	source.rc.prefetchDisabled = true
	cfg.readSpec = source.readSpec
	return readSnapshotWithSource(ctx, fs, source, snapshot, cfg, mp, func(bat *batch.Batch) error {
		for i, id := range vector.MustFixedColNoTypeCheck[types.Rowid](bat.Vecs[0]) {
			if err := ctx.Err(); err != nil {
				return err
			}
			if row, ok := rows[id]; !ok || row != nil {
				continue
			}
			row, err := copyRowIDReaderRow(bat.Vecs[1:], i, budget)
			if err != nil {
				return err
			}
			rows[id] = row
		}
		return nil
	})
}

func rowIDReaderValue(vec *vector.Vector, row int) any {
	if vec == nil || vec.IsConstNull() || vec.GetNulls().Contains(uint64(row)) {
		return nil
	}
	if vec.IsConst() {
		row = 0
	}
	return vector.GetAny(vec, row, true)
}

// Include map/slice/interface overhead as well as variable-width payloads.
// Charge before allocating the result or copying a vector's borrowed bytes.
func copyRowIDReaderRow(vecs []*vector.Vector, row int, budget *engine.RowIDReadBudget) ([]any, error) {
	bytes := 128 + 128*len(vecs)
	for _, vec := range vecs {
		if vec == nil || vec.IsConstNull() {
			continue
		}
		offset := row
		if vec.IsConst() {
			offset = 0
		}
		if !vec.GetNulls().Contains(uint64(offset)) && vec.GetType().IsVarlen() {
			size := len(vec.GetBytesAt(offset))
			if size > engine.MaxRowIDReadBytes/2 {
				return nil, engine.ErrRowIDReadLimit
			}
			bytes += 2 * size
		}
	}
	if err := budget.Charge(bytes); err != nil {
		return nil, err
	}
	result := make([]any, len(vecs))
	for i, vec := range vecs {
		result[i] = rowIDReaderValue(vec, row)
	}
	return result, nil
}
