// Copyright 2021-2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package readutil

import (
	"context"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	sqlutil "github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	BatchPrefetchSize = 1000
)

// --------------------------------------------------------------------------------
//	RemoteDataSource defines and APIs
// --------------------------------------------------------------------------------

type RemoteDataSource struct {
	ctx  context.Context
	proc *process.Process

	fs fileservice.FileService
	ts types.TS

	batchPrefetchCursor int
	cursor              int
	data                engine.RelData

	// columnPrefetchCursor is the block the column prefetches reach.
	columnPrefetchCursor int
	prefetch             ScanPrefetch
	// singleBlockScan is true when the full scan reliably has only one persisted
	// block, so whole-column object prefetch is skipped while exact reads remain.
	singleBlockScan bool

	orderBy  []*plan.OrderBySpec
	readSpec *objectio.ColumnReadSpec
	// The permutation belongs to this reader; never reorder shared RelData.
	orderedBlocks []orderedRemoteBlock
	filterZM      objectio.ZoneMap
}

type orderedRemoteBlock struct {
	index int
	zm    objectio.ZoneMap
}

// UsableOrderZoneMap reports whether a block bound can safely participate in
// ordered pruning. Missing or incompatible metadata must leave the block in
// the scan. A truncated string maximum can be smaller than an actual value.
func UsableOrderZoneMap(zm objectio.ZoneMap, typ plan.Type, desc bool) bool {
	if !zm.IsInited() || int32(zm.GetType()) != typ.Id || (desc && zm.MaxTruncated()) {
		return false
	}
	if zm.GetType().IsDecimal() {
		return zm.GetScale() == int32(uint8(typ.Scale)&0x3f)
	}
	return true
}

// OrderHeadNullsLead reports the effective NULL placement of a leading order
// spec: whether NULL keys may lead the requested head. It resolves exactly
// like the Order comparator (pkg/sql/colexec/order): the NULLS FIRST bit is
// consulted first — it also wins when both NULLS bits are present — then the
// NULLS LAST bit, and otherwise a DESC order trails NULLs while an ASC order
// leads with them. Readers and the cutoff summary must reach the same verdict
// from the same flag, so the shared definition lives here.
func OrderHeadNullsLead(flag plan.OrderBySpec_OrderByFlag) bool {
	if flag&plan.OrderBySpec_NULLS_FIRST != 0 {
		return true
	}
	if flag&plan.OrderBySpec_NULLS_LAST != 0 {
		return false
	}
	return flag&plan.OrderBySpec_DESC == 0
}

func (rs *RemoteDataSource) String() string {
	return "RemoteDataSource"
}

func (rs *RemoteDataSource) Next(
	ctx context.Context,
	cols []string,
	colTypes []types.Type,
	seqNums []uint16,
	_ int32,
	_ any,
	_ *mpool.MPool,
	_ *batch.Batch,
) (*objectio.BlockInfo, engine.DataState, error) {

	if err := ctx.Err(); err != nil {
		return nil, engine.End, err
	}
	if len(rs.orderBy) > 0 && rs.orderedBlocks == nil {
		if err := rs.orderBlocks(ctx, cols, colTypes, seqNums); err != nil {
			return nil, engine.End, err
		}
	}
	for rs.cursor < rs.data.DataCnt() {
		if rs.orderedBlocks == nil || !rs.filterZM.IsInited() {
			break
		}
		zm := rs.orderedBlocks[rs.cursor].zm
		if !zm.IsInited() ||
			(rs.descending() && rs.filterZM.CompareMax(zm) <= 0) ||
			(!rs.descending() && rs.filterZM.CompareMin(zm) >= 0) {
			break
		}
		rs.cursor++
	}
	if rs.cursor >= rs.data.DataCnt() {
		return nil, engine.End, nil
	}
	rs.batchPrefetch(ctx, seqNums)
	cur := rs.blockAt(rs.cursor)
	// An ordered scan reads blocks of objects in zone-map order and may read one block of
	// an object; a confirmed single-block point scan likewise reads only one block.
	// Neither asks for an object's whole column ranges, ahead of it or when entering it.
	if rs.columnPrefetchAllowed(ctx) {
		rs.prefetch.Reach(ctx, rs.fs, &cur, seqNums)
	}
	rs.cursor++
	return &cur, engine.Persisted, nil
}

func (rs *RemoteDataSource) SetSingleBlockScan(single bool) {
	rs.singleBlockScan = single
}

func (rs *RemoteDataSource) PrefetchInitializedForTest() bool {
	return rs.prefetch.InitializedForTest()
}

func (rs *RemoteDataSource) columnPrefetchAllowed(ctx context.Context) bool {
	return rs.orderedBlocks == nil && !rs.singleBlockScan && fileservice.GetFileServicePolicy(ctx).Any(fileservice.ColumnPrefetch)
}

func (rs *RemoteDataSource) BoundedColumnPrefetch(ctx context.Context) bool {
	return rs.singleBlockScan && len(rs.orderBy) == 0 && rs.orderedBlocks == nil && !IsPartialScanScope(ctx)
}

func (rs *RemoteDataSource) blockAt(i int) objectio.BlockInfo {
	if rs.orderedBlocks != nil {
		i = rs.orderedBlocks[i].index
	}
	return rs.data.GetBlockInfo(i)
}

func (rs *RemoteDataSource) batchPrefetch(ctx context.Context, seqNums []uint16) {
	if rs.columnPrefetchAllowed(ctx) {
		rs.prefetchColumns(ctx, seqNums)
	}
	// TODO: remove proc and don't GetService
	if rs.proc == nil {
		return
	}
	if rs.batchPrefetchCursor >= rs.data.DataCnt() ||
		rs.cursor < rs.batchPrefetchCursor {
		return
	}

	bathSize := min(BatchPrefetchSize, rs.data.DataCnt()-rs.cursor)

	begin := rs.cursor
	end := begin + bathSize

	bids := make([]objectio.Blockid, end-begin)
	blks := make([]*objectio.BlockInfo, end-begin)
	for idx := begin; idx < end; idx++ {
		blk := rs.blockAt(idx)
		blks[idx-begin] = &blk
		bids[idx-begin] = blk.BlockID
	}

	policy := fileservice.GetFileServicePolicy(ctx)
	if !ioutil.PrefetchSkipped(ctx, rs.fs, policy, blks[0]) {
		var err error
		if skip, needMeta := SparseDataPrefetch(ctx, blks[0]); needMeta {
			err = ioutil.PrefetchMeta(rs.proc.GetService(), rs.fs, blks[0].MetaLocation())
		} else if !skip {
			err = ioutil.PrefetchWithPolicy(
				rs.proc.GetService(), rs.fs, blks[0].MetaLocation(), policy&fileservice.IndexFileObject)
		}
		if err != nil {
			logutil.Errorf("pefetch block data: %s", err.Error())
		}
	}

	tombstoner := rs.data.GetTombstones()
	if tombstoner != nil {
		rs.data.GetTombstones().PrefetchTombstones(rs.ctx, rs.proc.GetService(), rs.fs, bids)
	}

	rs.batchPrefetchCursor = end
}

// prefetchColumns prefetches the ranges of the columns seqNums of the objects of the
// blocks the scan reads next, staying at least half a window ahead of it.
func (rs *RemoteDataSource) prefetchColumns(ctx context.Context, seqNums []uint16) {
	n := rs.data.DataCnt()
	if rs.columnPrefetchCursor >= n || rs.columnPrefetchCursor-rs.cursor >= BatchPrefetchSize/2 {
		return
	}
	begin := max(rs.columnPrefetchCursor, rs.cursor)
	end := min(rs.cursor+BatchPrefetchSize, n)
	now := time.Now()
	pace := rs.prefetch.Pace(now, rs.cursor)
	for idx := begin; idx < end; {
		due := now.Add(time.Duration(float64(idx-rs.cursor) / pace * float64(time.Second))).UnixNano()
		blk := rs.blockAt(idx)
		obj := *blk.BlockID.Object()
		// The object's blocks past the window are its too: the next window does not
		// prefetch it again.
		idx++
		for idx < n {
			next := rs.blockAt(idx)
			if !next.BlockID.Object().EQ(&obj) {
				break
			}
			idx++
		}
		end = max(end, idx)
		rs.prefetch.PrefetchColumnsAhead(ctx, rs.fs, &blk, seqNums, due)
	}
	rs.columnPrefetchCursor = max(end, begin)
}

func (rs *RemoteDataSource) Close() {
	rs.prefetch.End()
	rs.columnPrefetchCursor = 0
	rs.cursor = 0
	rs.batchPrefetchCursor = 0
	rs.orderedBlocks = nil
	rs.filterZM = nil
}

func (rs *RemoteDataSource) applyInMemTombstones(
	bid *objectio.Blockid,
	rows *bitmap.Bitmap,
	deletedRows *objectio.Bitmap,
) {
	tombstones := rs.data.GetTombstones()
	if tombstones == nil || !tombstones.HasAnyInMemoryTombstone() {
		return
	}
	tombstones.ApplyInMemTombstones(bid, rows, deletedRows)
}

func (rs *RemoteDataSource) applyPersistedTombstones(
	ctx context.Context,
	bid *objectio.Blockid,
	rows *bitmap.Bitmap,
	mask *objectio.Bitmap,
) error {
	tombstones := rs.data.GetTombstones()
	if tombstones == nil || !tombstones.HasAnyTombstoneFile() {
		return nil
	}
	return tombstones.ApplyPersistedTombstones(ctx, rs.fs, &rs.ts, bid, rows, mask)
}

func (rs *RemoteDataSource) ApplyTombstones(
	ctx context.Context,
	bid *objectio.Blockid,
	rows *bitmap.Bitmap,
	applyPolicy engine.TombstoneApplyPolicy,
) error {
	if rows.IsEmpty() {
		return nil
	}
	rs.applyInMemTombstones(bid, rows, nil)
	if rows.IsEmpty() {
		return nil
	}
	return rs.applyPersistedTombstones(ctx, bid, rows, nil)
}

func (rs *RemoteDataSource) GetTombstones(
	ctx context.Context, bid *objectio.Blockid,
) (mask objectio.Bitmap, err error) {

	mask = objectio.GetReusableBitmap()

	rs.applyInMemTombstones(bid, nil, &mask)

	if err = rs.applyPersistedTombstones(ctx, bid, nil, &mask); err != nil {
		mask.Release()
		return
	}

	return
}

func (rs *RemoteDataSource) SetOrderBy(orderBy []*plan.OrderBySpec) {
	// Zonemaps alone cannot exclude a block containing a better NULL key.
	rs.orderBy = nil
	if len(orderBy) > 0 && orderBy[0] != nil && orderBy[0].Expr != nil &&
		orderBy[0].Expr.GetCol() != nil && orderBy[0].Expr.Typ.NotNullable {
		rs.orderBy = orderBy
	}
}

func (rs *RemoteDataSource) GetOrderBy() []*plan.OrderBySpec {
	return rs.orderBy
}

func (rs *RemoteDataSource) descending() bool {
	return rs.orderBy[0].Flag&plan.OrderBySpec_DESC != 0
}

func (rs *RemoteDataSource) SetFilterZM(zm objectio.ZoneMap) {
	if len(rs.orderBy) == 0 || !UsableOrderZoneMap(zm, rs.orderBy[0].Expr.Typ, rs.descending()) {
		return
	}
	if !rs.filterZM.IsInited() ||
		(rs.descending() && rs.filterZM.CompareMax(zm) < 0) ||
		(!rs.descending() && rs.filterZM.CompareMin(zm) > 0) {
		rs.filterZM = zm.Clone()
	}
}

func (rs *RemoteDataSource) orderBlocks(ctx context.Context, cols []string, colTypes []types.Type, seqNums []uint16) error {
	orderExpr := rs.orderBy[0].Expr
	// ColPos is relative to the compiled projection, not the storage schema.
	// Match the schema's lower-case normalization, not broader Unicode folding.
	pos, ok := sqlutil.ResolveColumnName(orderExpr.GetCol().Name, func(name string) (int32, bool) {
		pos := slices.IndexFunc(cols, func(candidate string) bool { return strings.ToLower(candidate) == name })
		return int32(pos), pos >= 0
	})
	col := int(pos)
	// Without an unambiguous column, never use a zone map.
	if !ok || col >= len(seqNums) || col >= len(colTypes) || int32(colTypes[col].Oid) != orderExpr.Typ.Id {
		rs.orderBy = nil
		rs.filterZM = nil
		return nil
	}

	blocks := make([]orderedRemoteBlock, rs.data.DataCnt())
	var meta objectio.ObjectDataMeta
	for i := range blocks {
		if err := ctx.Err(); err != nil {
			return err
		}
		blk := rs.data.GetBlockInfo(i)
		blocks[i].index = i
		if blk.IsAppendable() {
			continue
		}
		location := blk.MetaLocation()
		if !objectio.IsSameObjectLocVsMeta(location, meta) {
			loaded, err := objectio.FastLoadObjectMeta(ctx, &location, false, rs.fs)
			if err != nil {
				return err
			}
			meta = loaded.MustDataMeta()
		}
		blockMeta := meta.GetBlockMeta(uint32(location.ID()))
		if rs.readSpec == nil && seqNums[col] > blockMeta.GetMaxSeqnum() {
			continue
		}
		colMeta, err := objectio.ResolveColumnMeta(rs.readSpec, blockMeta, seqNums[col])
		if err != nil {
			return err
		}
		zm := colMeta.ZoneMap()
		if UsableOrderZoneMap(zm, orderExpr.Typ, rs.descending()) {
			blocks[i].zm = zm
		}
	}
	slices.SortFunc(blocks, func(a, b orderedRemoteBlock) int {
		ai, bi := a.zm.IsInited(), b.zm.IsInited()
		if !ai && !bi {
			return 0
		}
		if !ai {
			return -1
		}
		if !bi {
			return 1
		}
		if rs.descending() {
			return b.zm.CompareMax(a.zm)
		}
		return a.zm.CompareMin(b.zm)
	})
	if err := ctx.Err(); err != nil {
		return err
	}
	rs.orderedBlocks = blocks
	return nil
}

func NewRemoteDataSource(
	ctx context.Context,
	fs fileservice.FileService,
	snapshotTS timestamp.Timestamp,
	relData engine.RelData,
) (source *RemoteDataSource) {
	return &RemoteDataSource{
		data: stripFirstEmptyBlock(relData),
		ctx:  ctx,
		fs:   fs,
		ts:   types.TimestampToTS(snapshotTS),
	}
}

func stripFirstEmptyBlock(relData engine.RelData) engine.RelData {
	if relData == nil {
		return relData
	}
	switch rd := relData.(type) {
	case *ObjListRelData:
		if rd == nil {
			return nil
		}
		rd.expand()
		relData = &rd.blocklistRelData
	case *BlockListRelData:
		if rd == nil {
			return nil
		}
		relData = rd
	default:
		return relData
	}
	if relData.DataCnt() == 0 {
		return relData
	}
	blk := relData.GetBlockInfo(0)
	if blk.IsMemBlk() {
		return relData.DataSlice(1, relData.DataCnt())
	}
	return relData
}

// --------------------------------------------------------------------------------
//	util functions
// --------------------------------------------------------------------------------

// FastApplyDeletesByRowIds applies the deleted rowids of block checkBid.
// With a non-nil rows (a selection of the block's rows) it removes them from
// rows; otherwise it adds them to deletesMask, when that is non-nil.
// isDeletedRowIdsSorted says deletedRowIds is sorted, so the block's rowids
// are one contiguous run found by binary search.
func FastApplyDeletesByRowIds(
	checkBid *objectio.Blockid,
	rows *bitmap.Bitmap,
	deletesMask *objectio.Bitmap,
	deletedRowIds []objectio.Rowid,
	isDeletedRowIdsSorted bool,
) {
	if rows == nil && deletesMask == nil {
		return
	}
	if rows != nil && rows.IsEmpty() {
		return
	}
	apply := func(o uint32) {
		if rows != nil {
			rows.Remove(uint64(o))
		} else {
			deletesMask.Add(uint64(o))
		}
	}
	if !isDeletedRowIdsSorted {
		for i := range deletedRowIds {
			if bid, o := deletedRowIds[i].Decode(); bid.EQ(checkBid) {
				apply(o)
			}
		}
		return
	}
	s, e := ioutil.FindStartEndOfBlockFromSortedRowids(deletedRowIds, checkBid)
	if rows != nil && e-s >= 32 && rows.Count() < e-s {
		// A selection smaller than the block's deletes (a point read,
		// or a sparse search result): merge the selected rows, ascending,
		// with the block's deletes, which share one block id and so are
		// ascending by offset, galloping over the deletes between them.
		block := deletedRowIds[s:e]
		j := 0
		itr := rows.IteratorValue()
		for itr.HasNext() && j < len(block) {
			row := uint32(itr.Next())
			if block[j].GetRowOffset() < row {
				lo, step := j, 1
				for lo+step < len(block) && block[lo+step].GetRowOffset() < row {
					lo += step
					step <<= 1
				}
				hi := min(lo+step, len(block))
				j = lo + 1 + sort.Search(hi-lo-1, func(i int) bool {
					return block[lo+1+i].GetRowOffset() >= row
				})
			}
			if j < len(block) && block[j].GetRowOffset() == row {
				rows.Remove(uint64(row))
				j++
			}
		}
		return
	}
	for i := s; i < e; i++ {
		if bid, o := deletedRowIds[i].Decode(); bid.EQ(checkBid) {
			apply(o)
		}
	}
}

// FastApplyDeletesByRowOffsets applies the deleted row offsets of a block.
// With a non-nil rows it removes them from rows; otherwise it adds them to
// deletedMask, when that is non-nil.
func FastApplyDeletesByRowOffsets(
	rows *bitmap.Bitmap,
	deletedMask *objectio.Bitmap,
	offsets []int64,
) {
	if rows != nil {
		for _, o := range offsets {
			if o >= 0 {
				rows.Remove(uint64(o))
			}
		}
		return
	}
	if deletedMask != nil {
		for _, o := range offsets {
			deletedMask.Add(uint64(o))
		}
	}
}
