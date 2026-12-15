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

import "github.com/matrixorigin/matrixone/pkg/container/types"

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

// IsSparse verifies the projection against V3 physical metadata. An individual
// skipped vector must account for the gap on its own. Sizes are compressed
// object bytes, summed once per projected column (including PK filter inputs).
func (p *SparseDataProjection) IsSparse(meta ObjectMeta, loc Location) bool {
	data, block := sparseDataBlock(meta, loc)
	if block == nil {
		return false
	}

	var projected uint64
	for seq, typ := range p.ReadColumns {
		col := sparseColumnMeta(data, block, seq, typ, loc.Extent().Offset())
		if col == nil {
			return false
		}
		projected += uint64(col.Location().Length())
	}
	if projected == 0 {
		return false
	}

	for seq, typ := range p.OmittedVectors {
		col := sparseColumnMeta(data, block, seq, typ, loc.Extent().Offset())
		if col == nil || col.NullCnt() >= data.BlockHeader().Rows() {
			continue
		}
		length := uint64(col.Location().Length())
		if length > sparseVectorMinBytes && length > 7*projected {
			return true
		}
	}
	return false
}

// The prefetch path may only have cached bytes. Check the V3 layout and the
// selected block's index entry before slicing either metadata region.
func sparseDataBlock(meta ObjectMeta, loc Location) (ObjectDataMeta, BlockObject) {
	if loc.IsEmpty() || len(meta) < IOEntryHeaderSize+metaHeaderLen {
		return nil, nil
	}
	header := DecodeIOEntryHeader(meta)
	if header.Type != IOET_ObjMeta || header.Version != IOET_ObjectMeta_V3 || meta.DataMetaCount() == 0 {
		return nil, nil
	}
	prefix := meta[IOEntryHeaderSize:]
	offset := uint64(types.DecodeUint32(prefix[dataMetaCount:tombstoneMetaCountOff]))
	if offset < metaHeaderLen || offset+headerLen > uint64(len(prefix)) {
		return nil, nil
	}
	data := ObjectDataMeta(prefix[offset:])
	h := data.BlockHeader()
	if *h.ShortName() != *loc.ShortName() || h.Rows() == 0 || h.MetaColumnCount() != h.MaxSeqnum()+1 {
		return nil, nil
	}
	start, count := uint32(h.StartID()), data.BlockCount()
	id := uint32(loc.ID())
	if start+count > 1<<16 || id < start || id >= start+count {
		return nil, nil
	}
	indexEnd := uint64(data.Length()) + blockCountLen + uint64(count)*posLen
	if indexEnd > uint64(len(data)) || data.BlockIndex().BlockCount() != count {
		return nil, nil
	}
	pos, size := data.BlockIndex().BlockMetaPos(id - start)
	end := uint64(pos) + uint64(size)
	if uint64(pos) < indexEnd || size < headerLen || end > uint64(len(data)) {
		return nil, nil
	}
	block := BlockObject(data[pos:end])
	if block.BlockHeader().Sequence() != loc.ID() || block.GetMetaColumnCount() != block.GetMaxSeqnum()+1 {
		return nil, nil
	}
	return data, block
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
