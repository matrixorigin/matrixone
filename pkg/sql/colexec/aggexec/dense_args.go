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

package aggexec

import (
	"encoding/binary"
	"io"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// denseMaxValue is the widest value a denseArgs holds (DECIMAL256).
const denseMaxValue = 32

// MaxVectorLength is the rows of a dense segment.
const MaxVectorLength = 262144

// denseArgs holds the saved arguments of the one group of a single-group
// executor, of one fixed-width argument (aggInfo.denseArgs), in value
// segments of at most MaxVectorLength rows. Appending is a copy and Final
// reads the values in place: a skiplist entry costs an ordered insert, an
// arena that is rebuilt as it grows, and several times the value's bytes.
type denseArgs struct {
	segs []*vector.Vector
	// at is the first segment with room.
	at int
}

// reserve makes room for rows more values, so appending them cannot fail.
func (d *denseArgs) reserve(typ types.Type, rows int, allocation *AllocationAccount, mp *mpool.MPool) error {
	if rows < 0 {
		return mpool.ErrAllocationAccountInvalid
	}
	for i := d.at; rows > 0; i++ {
		if i == len(d.segs) {
			seg, err := allocation.newVector(typ, mp)
			if err != nil {
				return err
			}
			d.segs = append(d.segs, seg)
		}
		seg := d.segs[i]
		n := min(rows, MaxVectorLength-seg.Length())
		if n > 0 {
			if err := seg.PreExtend(n, mp); err != nil {
				return err
			}
			rows -= n
		}
	}
	return nil
}

// tail returns the segment to append to, with room for at least one value.
func (d *denseArgs) tail(typ types.Type, allocation *AllocationAccount, mp *mpool.MPool) (*vector.Vector, error) {
	for d.at < len(d.segs) && d.segs[d.at].Length() >= MaxVectorLength {
		d.at++
	}
	if err := d.reserve(typ, 1, allocation, mp); err != nil {
		return nil, err
	}
	return d.segs[d.at], nil
}

// add appends one value, the raw bytes of a row.
func (d *denseArgs) add(typ types.Type, val []byte, allocation *AllocationAccount, mp *mpool.MPool) error {
	if len(val) != typ.TypeSize() {
		return mpool.ErrAllocationAccountInvariant
	}
	seg, err := d.tail(typ, allocation, mp)
	if err != nil {
		return err
	}
	n := seg.Length()
	seg.SetLength(n + 1)
	copy(seg.GetRawBytesAt(n), val)
	return nil
}

// addRows appends rows offset to offset+n-1 of src, which has no NULL and is
// not constant.
func (d *denseArgs) addRows(typ types.Type, src *vector.Vector, offset, n int, allocation *AllocationAccount, mp *mpool.MPool) error {
	for n > 0 {
		seg, err := d.tail(typ, allocation, mp)
		if err != nil {
			return err
		}
		m := min(n, MaxVectorLength-seg.Length())
		if err = seg.UnionBatch(src, int64(offset), m, nil, mp); err != nil {
			return err
		}
		offset += m
		n -= m
	}
	return nil
}

// each calls fn with each value, in the order they were added.
func (d *denseArgs) each(fn func(val []byte) error) error {
	for _, seg := range d.segs {
		size := seg.GetType().TypeSize()
		data := seg.UnsafeGetRawData()[:seg.Length()*size]
		for len(data) != 0 {
			if err := fn(data[:size]); err != nil {
				return err
			}
			data = data[size:]
		}
	}
	return nil
}

// write writes the values as writeStateArg does a skiplist group's: each its
// 4-byte ordinal and its bytes.
func (d *denseArgs) write(w io.Writer) error {
	var ordinal [kAggArgOrdinalSz]byte
	var n uint32
	return d.each(func(val []byte) error {
		binary.BigEndian.PutUint32(ordinal[:], n)
		n++
		if _, err := w.Write(ordinal[:]); err != nil {
			return err
		}
		_, err := w.Write(val)
		return err
	})
}

func (d *denseArgs) size() int64 {
	var size int64
	for _, seg := range d.segs {
		size += int64(seg.Allocated())
	}
	return size
}

func (d *denseArgs) free(mp *mpool.MPool) {
	for _, seg := range d.segs {
		seg.Free(mp)
	}
	d.segs, d.at = nil, 0
}

// denseKeyValue checks that an argument key of a dense state, as the skiplist
// would store it, belongs to its one group, and returns its value.
func denseKeyValue(key []byte) ([]byte, error) {
	const header = kAggArgPrefixSz + kAggArgOrdinalSz
	if len(key) < header || binary.BigEndian.Uint16(key) != 0 {
		return nil, moerr.NewInternalErrorNoCtx("a single-group aggregate state got a second group")
	}
	return key[header:], nil
}
