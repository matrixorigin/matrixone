// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objectio

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// This is the large-span threshold used by the FileService range planner.
const sparseVectorMinBytes = 8 << 20

// SparseDataProjection holds the physical columns used by one reader. The
// column maps are read-only after binding and contain persisted sequence numbers.
type SparseDataProjection struct {
	ReadColumns    map[uint16]types.T
	OmittedVectors map[uint16]types.T
}

// EligibleBlock is the cheap location and visibility check before consulting
// metadata. The metadata offset bounds the packed data extents.
func (p *SparseDataProjection) EligibleBlock(info *BlockInfo) bool {
	if p == nil || info.IsAppendable() {
		return false
	}
	loc := info.MetaLocation()
	return !loc.IsEmpty() && loc.Extent().Offset() > sparseVectorMinBytes
}

// CachedSparse reports whether the object is sparse and whether usable
// metadata was available without waiting for storage.
func (p *SparseDataProjection) CachedSparse(ctx context.Context, loc Location) (sparse, hit bool) {
	object, ok := tryCachedObjectBlocks(ctx, loc, 1<<16)
	return ok && p.isSparse(object, loc), ok
}

// IsSparse verifies the projection against V3 physical metadata. An individual
// skipped vector must account for the gap on its own. Sizes are compressed
// object bytes, summed once per projected column (including PK filter inputs).
func (p *SparseDataProjection) IsSparse(meta ObjectMeta, loc Location) bool {
	object, ok := parseObjectDataBlocks(meta, loc, 1<<16)
	return ok && p.isSparse(object, loc)
}

func (p *SparseDataProjection) isSparse(object cachedObjectBlocks, loc Location) bool {
	h := BlockHeader(object.data[:headerLen])
	if loc.ID() < object.start || h.Rows() == 0 || h.MetaColumnCount() != h.MaxSeqnum()+1 {
		return false
	}
	block, ok := object.block(uint32(loc.ID() - object.start))
	if !ok || block.GetMetaColumnCount() != block.GetMaxSeqnum()+1 {
		return false
	}

	var projected uint64
	for seq, typ := range p.ReadColumns {
		col := sparseColumnMeta(object.data, block, seq, typ, loc.Extent().Offset())
		if col == nil {
			return false
		}
		projected += uint64(col.Location().Length())
	}
	if projected == 0 {
		return false
	}

	for seq, typ := range p.OmittedVectors {
		col := sparseColumnMeta(object.data, block, seq, typ, loc.Extent().Offset())
		if col == nil || col.NullCnt() >= h.Rows() {
			continue
		}
		length := uint64(col.Location().Length())
		if length > sparseVectorMinBytes && length > 7*projected {
			return true
		}
	}
	return false
}

// V3 aggregates extents by physical column. Check that the current block
// confirms the type and lies inside the matching object extent, including
// when schema evolution has left holes in the sequence numbers.
func sparseColumnMeta(data []byte, block BlockObject, seq uint16, typ types.T, metaOffset uint32) ColumnMeta {
	off := uint32(headerLen) + uint32(seq)*colMetaLen
	end := off + colMetaLen
	if seq >= BlockHeader(data[:headerLen]).MetaColumnCount() ||
		seq >= block.GetMetaColumnCount() || uint64(end) > uint64(len(block)) {
		return nil
	}
	blockCol := ColumnMeta(block[off:end])
	if types.T(blockCol.DataType()) != typ {
		return nil
	}
	col := ColumnMeta(data[off:end])
	aggregate, part := col.Location(), blockCol.Location()
	aggregateEnd := uint64(aggregate.Offset()) + uint64(aggregate.Length())
	partEnd := uint64(part.Offset()) + uint64(part.Length())
	if aggregate.Offset() < HeaderSize || aggregateEnd > uint64(metaOffset) ||
		part.Length() == 0 || part.Offset() < aggregate.Offset() || partEnd > aggregateEnd {
		return nil
	}
	return col
}
