// Copyright 2021 Matrix Origin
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
package objectio

import (
	"io"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

var (
	VarcharType types.Type
	RowidType   types.Type
	TSType      types.Type
	Uint64Type  types.Type
)

func init() {
	VarcharType = types.T_varchar.ToType()
	RowidType = types.T_Rowid.ToType()
	TSType = types.T_TS.ToType()
	Uint64Type = types.T_uint64.ToType()
}

type CreateObjOpt struct {
	Stats       *ObjectStats
	IsTombstone bool
}

func (o *CreateObjOpt) WithObjectStats(stats *ObjectStats) *CreateObjOpt {
	o.Stats = stats
	return o
}

func (o *CreateObjOpt) WithIsTombstone(tombstone bool) *CreateObjOpt {
	o.IsTombstone = tombstone
	return o
}

type CreateBlockOpt struct {
	Loc *struct {
		Metaloc  Location
		Deltaloc Location
	}

	Id *struct {
		Filen uint16
		Blkn  uint16
	}
}

func (o *CreateBlockOpt) WithMetaloc(s Location) *CreateBlockOpt {
	if o.Loc != nil {
		o.Loc.Metaloc = s
	} else {
		o.Loc = &struct {
			Metaloc  Location
			Deltaloc Location
		}{Metaloc: s}
	}
	return o
}

func (o *CreateBlockOpt) WithDetaloc(s Location) *CreateBlockOpt {
	if o.Loc != nil {
		o.Loc.Deltaloc = s
	} else {
		o.Loc = &struct {
			Metaloc  Location
			Deltaloc Location
		}{Deltaloc: s}
	}
	return o
}

func (o *CreateBlockOpt) WithFileIdx(s uint16) *CreateBlockOpt {
	if o.Id != nil {
		o.Id.Filen = s
	} else {
		o.Id = &struct {
			Filen uint16
			Blkn  uint16
		}{Filen: s}
	}
	return o
}

func (o *CreateBlockOpt) WithBlkIdx(s uint16) *CreateBlockOpt {
	if o.Id != nil {
		o.Id.Blkn = s
	} else {
		o.Id = &struct {
			Filen uint16
			Blkn  uint16
		}{Blkn: s}
	}
	return o
}

func WriteString(str string, w io.Writer) (n int64, err error) {
	// Use UnsafeStringToBytes to avoid allocation: string -> []byte conversion
	// This is safe because:
	// 1. str is valid during the function execution
	// 2. w.Write() only reads from buf, doesn't modify it
	// 3. w.Write() copies data to the writer, so it doesn't depend on buf's lifetime
	buf := util.UnsafeStringToBytes(str)
	size := uint32(len(buf))
	if _, err = w.Write(types.EncodeUint32(&size)); err != nil {
		return
	}
	wn, err := w.Write(buf)
	return int64(wn + 4), err
}

func WriteBytes(b []byte, w io.Writer) (n int64, err error) {
	size := uint32(len(b))
	if _, err = w.Write(types.EncodeUint32(&size)); err != nil {
		return
	}
	wn, err := w.Write(b)
	return int64(wn + 4), err
}

func ReadString(r io.Reader) (str string, n int64, err error) {
	strLen := uint32(0)
	if _, err = io.ReadFull(r, types.EncodeUint32(&strLen)); err != nil {
		return
	}
	buf := make([]byte, strLen)
	if _, err = io.ReadFull(r, buf); err != nil {
		return
	}
	str = string(buf)
	n = 4 + int64(strLen)
	return
}

func ReadBytes(r io.Reader) (buf []byte, n int64, err error) {
	strLen := uint32(0)
	if _, err = io.ReadFull(r, types.EncodeUint32(&strLen)); err != nil {
		return
	}
	buf = make([]byte, strLen)
	if _, err = io.ReadFull(r, buf); err != nil {
		return
	}
	n = 4 + int64(strLen)
	return
}

type Seqnums struct {
	Seqs       []uint16
	MaxSeq     uint16 // do not consider special column like rowid and committs
	MetaColCnt uint16 // include special columns
}

func NewSeqnums(seqs []uint16) *Seqnums {
	s := &Seqnums{
		Seqs: make([]uint16, 0, len(seqs)),
	}
	if len(seqs) == 0 {
		return s
	}

	for _, v := range seqs {
		if v < SEQNUM_UPPER && v > s.MaxSeq {
			s.MaxSeq = v
		}
	}

	maxseq := s.MaxSeq
	for _, v := range seqs {
		if v >= SEQNUM_UPPER {
			s.Seqs = append(s.Seqs, maxseq+1)
			maxseq += 1
		} else {
			s.Seqs = append(s.Seqs, v)
		}
	}
	s.MetaColCnt = maxseq + 1
	return s
}

func (s *Seqnums) InitWithColCnt(colcnt int) {
	for i := 0; i < colcnt; i++ {
		s.Seqs = append(s.Seqs, uint16(i))
	}
	s.MaxSeq = uint16(colcnt) - 1
	s.MetaColCnt = uint16(colcnt)
}

func ConstructRowidColumn(
	id *Blockid, start, length uint32, mp *mpool.MPool,
) (vec *vector.Vector, err error) {
	vec = vector.NewVec(RowidType)
	if err = ConstructRowidColumnTo(vec, id, start, length, mp); err != nil {
		vec = nil
	}
	return
}

func ConstructRowidColumnTo(
	vec *vector.Vector,
	id *Blockid, start, length uint32, mp *mpool.MPool,
) (err error) {
	if err = vec.PreExtend(int(length), mp); err != nil {
		return
	}
	for i := uint32(0); i < length; i++ {
		rid := NewRowid(id, start+i)
		if err = vector.AppendFixed(vec, rid, false, mp); err != nil {
			break
		}
	}
	if err != nil {
		vec.Free(mp)
	}
	return
}

func ConstructRowidColumnToWithSels(
	vec *vector.Vector,
	id *Blockid,
	sels []int64,
	mp *mpool.MPool,
) (err error) {
	if err = vec.PreExtend(len(sels), mp); err != nil {
		return
	}
	for _, row := range sels {
		rid := NewRowid(id, uint32(row))
		if err = vector.AppendFixed(vec, rid, false, mp); err != nil {
			break
		}
	}
	if err != nil {
		vec.Free(mp)
	}
	return
}

func MockOneObj_MulBlks_Rowids(
	blkCnt int,
	rowsPerBlk int,
	reversed bool,
	mp *mpool.MPool,
) (vec *vector.Vector, err error) {
	vec = vector.NewVec(RowidType)
	if err = vec.PreExtend(blkCnt*rowsPerBlk, mp); err != nil {
		vec = nil
		return
	}
	obj := NewObjectid()
	for i := 0; i < blkCnt; i++ {
		var blkId uint16
		if reversed {
			blkId = uint16(blkCnt - i - 1)
		} else {
			blkId = uint16(i)
		}
		bid := NewBlockidWithObjectID(&obj, blkId)
		for j := 0; j < rowsPerBlk; j++ {
			var row uint32
			if reversed {
				row = uint32(rowsPerBlk - j - 1)
			} else {
				row = uint32(j)
			}
			rid := NewRowid(&bid, row)
			if err = vector.AppendFixed(vec, rid, false, mp); err != nil {
				break
			}
		}
	}
	if err != nil {
		vec.Free(mp)
		vec = nil
	}
	return
}

func ForeachBlkInObjStatsList(
	next bool,
	dataMeta ObjectDataMeta,
	onBlock func(blk BlockInfo, blkMeta BlockObject) bool,
	objects ...ObjectStats,
) {
	stop := false
	objCnt := len(objects)

	for idx := 0; idx < objCnt && !stop; idx++ {
		iter := NewStatsBlkIter(&objects[idx], dataMeta)
		pos := uint32(0)
		for iter.Next() {
			blk := iter.Entry()
			var meta BlockObject
			if !dataMeta.IsEmpty() {
				meta = dataMeta.GetBlockMeta(pos)
			}
			pos++
			if !onBlock(blk, meta) {
				stop = true
				break
			}
		}

		if stop && next {
			stop = false
		}
	}
}

type StatsBlkIter struct {
	name       ObjectName
	extent     Extent
	blkCnt     uint16
	totalRows  uint32
	cur        int
	accRows    uint32
	curBlkRows uint32
	meta       ObjectDataMeta
}

func NewStatsBlkIter(stats *ObjectStats, meta ObjectDataMeta) *StatsBlkIter {
	return &StatsBlkIter{
		name:       stats.ObjectName(),
		blkCnt:     uint16(stats.BlkCnt()),
		extent:     stats.Extent(),
		cur:        -1,
		accRows:    0,
		totalRows:  stats.Rows(),
		curBlkRows: BlockMaxRows,
		meta:       meta,
	}
}

func (i *StatsBlkIter) Next() bool {
	if i.cur >= 0 {
		i.accRows += i.curBlkRows
	}
	i.cur++
	return i.cur < int(i.blkCnt)
}

func (i *StatsBlkIter) Entry() BlockInfo {
	if i.cur == -1 {
		i.cur = 0
	}

	// assume that all blks have BlockMaxRows, except the last one
	if i.meta.IsEmpty() {
		if i.cur == int(i.blkCnt-1) {
			i.curBlkRows = i.totalRows - i.accRows
		}
	} else {
		i.curBlkRows = i.meta.GetBlockMeta(uint32(i.cur)).GetRows()
	}

	var blk BlockInfo
	BuildLocationTo(i.name, i.extent, i.curBlkRows, uint16(i.cur), blk.MetaLoc[:])
	FillBlockidWithNameAndSeq(i.name, uint16(i.cur), blk.BlockID[:])

	return blk
}
