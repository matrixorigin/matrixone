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

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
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
	vec = vector.NewVec(RowidType, mp)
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

// ConstructRowidColumnToWithMask appends the rowids of the rows set in mask,
// in row order.
func ConstructRowidColumnToWithMask(
	vec *vector.Vector,
	id *Blockid,
	mask *bitmap.Bitmap,
	mp *mpool.MPool,
) (err error) {
	if err = vec.PreExtend(mask.Count(), mp); err != nil {
		return
	}
	itr := mask.IteratorValue()
	for itr.HasNext() {
		rid := NewRowid(id, uint32(itr.Next()))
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

func NewBatch(ts []types.Type, random bool, n int, m *mpool.MPool) *batch.Batch {
	return batch.NewTestBatch(ts, random, n, m, NewVector)
}

func NewVector(n int, typ types.Type, m *mpool.MPool, random bool, values any) *vector.Vector {
	// Object fixtures use typed enum values and the storage UUID generator.
	// Geometry is outside this fixture's supported input types.
	switch typ.Oid {
	case types.T_enum:
		vs, _ := values.([]types.Enum)
		return NewEnumVector(n, typ, m, random, vs)
	case types.T_uuid:
		return vector.NewTestFixedValueVector(n, typ, m, random, nil)
	case types.T_geometry:
		panic(moerr.NewInternalErrorNoCtxf("unsupport vector's type '%v", typ))
	}
	return vector.NewTestVector(n, typ, m, random, nil, values)
}

func NewTsVector(n int, typ types.Type, m *mpool.MPool, _ bool, vs []types.TS) *vector.Vector {
	return vector.NewTestTSVector(n, typ, m, false, nil, vs)
}

func NewRowidVector(n int, typ types.Type, m *mpool.MPool, _ bool, vs []types.Rowid) *vector.Vector {
	return vector.NewTestRowidVector(n, typ, m, false, nil, vs)
}

func NewBlockidVector(n int, typ types.Type, m *mpool.MPool, _ bool, vs []types.Blockid) *vector.Vector {
	return vector.NewTestBlockidVector(n, typ, m, false, nil, vs)
}

func NewJsonVector(n int, typ types.Type, m *mpool.MPool, _ bool, vs []string) *vector.Vector {
	return vector.NewTestJSONVector(n, typ, m, false, nil, vs)
}

func NewBoolVector(n int, typ types.Type, m *mpool.MPool, _ bool, vs []bool) *vector.Vector {
	return vector.NewTestBoolVector(n, typ, m, false, nil, vs)
}

func NewInt8Vector(n int, typ types.Type, m *mpool.MPool, random bool, vs []int8) *vector.Vector {
	return vector.NewTestIntegerVector[int8](n, typ, m, random, nil, vs)
}

func NewInt16Vector(n int, typ types.Type, m *mpool.MPool, random bool, vs []int16) *vector.Vector {
	return vector.NewTestIntegerVector[int16](n, typ, m, random, nil, vs)
}

func NewInt32Vector(n int, typ types.Type, m *mpool.MPool, random bool, vs []int32) *vector.Vector {
	return vector.NewTestIntegerVector[int32](n, typ, m, random, nil, vs)
}

func NewInt64Vector(n int, typ types.Type, m *mpool.MPool, random bool, vs []int64) *vector.Vector {
	return vector.NewTestIntegerVector[int64](n, typ, m, random, nil, vs)
}

func NewUInt8Vector(n int, typ types.Type, m *mpool.MPool, random bool, vs []uint8) *vector.Vector {
	return vector.NewTestIntegerVector[uint8](n, typ, m, random, nil, vs)
}

func NewUInt16Vector(n int, typ types.Type, m *mpool.MPool, random bool, vs []uint16) *vector.Vector {
	return vector.NewTestIntegerVector[uint16](n, typ, m, random, nil, vs)
}

func NewUInt32Vector(n int, typ types.Type, m *mpool.MPool, random bool, vs []uint32) *vector.Vector {
	return vector.NewTestIntegerVector[uint32](n, typ, m, random, nil, vs)
}

func NewUInt64Vector(n int, typ types.Type, m *mpool.MPool, random bool, vs []uint64) *vector.Vector {
	return vector.NewTestIntegerVector[uint64](n, typ, m, random, nil, vs)
}

func NewFloat32Vector(n int, typ types.Type, m *mpool.MPool, random bool, vs []float32) *vector.Vector {
	return vector.NewTestFloat32Vector(n, typ, m, random, nil, vs)
}

func NewFloat64Vector(n int, typ types.Type, m *mpool.MPool, random bool, vs []float64) *vector.Vector {
	return vector.NewTestFloat64Vector(n, typ, m, random, nil, vs)
}

func NewDecimal64Vector(n int, typ types.Type, m *mpool.MPool, random bool, vs []types.Decimal64) *vector.Vector {
	return vector.NewTestIntegerVector[types.Decimal64](n, typ, m, random, nil, vs)
}

func NewDecimal128Vector(n int, typ types.Type, m *mpool.MPool, random bool, vs []types.Decimal128) *vector.Vector {
	return vector.NewTestDecimal128Vector(n, typ, m, random, nil, vs)
}

func NewDateVector(n int, typ types.Type, m *mpool.MPool, random bool, vs []string) *vector.Vector {
	return vector.NewTestDateVector(n, typ, m, random, nil, vs)
}

func NewTimeVector(n int, typ types.Type, m *mpool.MPool, random bool, vs []string) *vector.Vector {
	return vector.NewTestTimeVector(n, typ, m, random, nil, vs)
}

func NewEnumVector(n int, typ types.Type, m *mpool.MPool, random bool, vs []types.Enum) *vector.Vector {
	return vector.NewTestIntegerVector[types.Enum](n, typ, m, random, nil, vs)
}

func NewDatetimeVector(n int, typ types.Type, m *mpool.MPool, random bool, vs []string) *vector.Vector {
	return vector.NewTestDatetimeVector(n, typ, m, random, nil, vs)
}

func NewTimestampVector(n int, typ types.Type, m *mpool.MPool, random bool, vs []string) *vector.Vector {
	return vector.NewTestTimestampVector(n, typ, m, random, nil, vs)
}

func NewStringVector(n int, typ types.Type, m *mpool.MPool, random bool, vs []string) *vector.Vector {
	return vector.NewTestStringVector(n, typ, m, random, nil, vs)
}

func NewArrayVector[T types.RealNumbers](n int, typ types.Type, m *mpool.MPool, random bool, vs [][]T) *vector.Vector {
	return vector.NewTestArrayVector(n, typ, m, random, nil, vs)
}

func MockOneObj_MulBlks_Rowids(
	blkCnt int,
	rowsPerBlk int,
	reversed bool,
	mp *mpool.MPool,
) (vec *vector.Vector, err error) {
	vec = vector.NewVec(RowidType, mp)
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
