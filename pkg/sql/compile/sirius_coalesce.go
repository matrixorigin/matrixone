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

package compile

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/maphash"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// siriusCoalesceTarget is the payload a coalesced lease collects before it
// is published. Native leases are charged in whole pinned-pool blocks, so a
// filtered scan publishing one small lease per reader batch fills the input
// window with mostly empty blocks and splits the input into tiny GPU units.
const siriusCoalesceTarget = 4 << 20

// siriusCoalescer gathers reader batches into fuller leases in the string
// offsets layout. Scan workers share it: each add uses whichever shard it can
// lock, so workers rarely contend. Flush publishes what remains once every
// worker has finished.
//
// With dict, a column whose batches arrive dictionary-coded stays coded: the
// shard keeps one dictionary per column, merges each batch's dictionary into
// it and appends the batch's codes through a 256-entry remap table. A shard
// publishes early when a coded column meets a flat batch or its dictionary
// would outgrow 256 entries; a coded batch joining a flat column is expanded.
//
// The shard buffers stage rows before native credit is acquired, so they are
// allocated from the producer's mpool and charged to the statement like any
// other operator memory. Each shard holds less than twice the target, and
// keeps its capacity across publications; free returns it on every exit.
type siriusCoalescer struct {
	mp      *mpool.MPool
	columns []SiriusReadColumn
	dict    bool
	next    atomic.Uint32
	shards  []siriusCoalesceShard
}

type siriusCoalesceShard struct {
	mu sync.Mutex
	siriusCoalesceBuffer
}

// siriusCoalesceBuffer holds whole rows in the native layout: fixed-width
// values, string offsets plus bytes, or dictionary codes, and NULL bits per
// column.
type siriusCoalesceBuffer struct {
	rows    int
	bytes   int
	columns []siriusCoalesceColumn
	plan    []siriusDictPlan // per column, for the batch being added
}

type siriusCoalesceColumn struct {
	data, area, nulls []byte
	str, hasNull      bool
	width             int
	// dict marks a coded column: data holds one code per row and area the
	// dictionary, the values of a fixed-width one or the bytes of a string
	// one, whose entry i ends at ends[i]. wire is the string dictionary as
	// published: offsets, then area. slots indexes the dictionary for
	// lookup by value: an open-addressing table of code+1 (0 is empty) whose
	// keys are the entries in area, so it copies no value; at most 256 codes
	// in 512 slots, it never fills.
	dict   bool
	ends   []uint32
	slots  [512]uint16
	wire   []byte
	values int // dictionary entries
}

// siriusDictSeed hashes dictionary entries for siriusCoalesceColumn.slots.
var siriusDictSeed = maphash.MakeSeed()

// entry is the value of the coded column's dictionary entry code.
func (col *siriusCoalesceColumn) entry(code int) []byte {
	if !col.str {
		return col.area[code*col.width : (code+1)*col.width]
	}
	start := uint32(0)
	if code > 0 {
		start = col.ends[code-1]
	}
	return col.area[start:col.ends[code]]
}

// find returns the code of the dictionary entry e and true, or the free slot
// where e belongs and false.
func (col *siriusCoalesceColumn) find(e []byte) (int, bool) {
	mask := len(col.slots) - 1
	for i := int(maphash.Bytes(siriusDictSeed, e)) & mask; ; i = (i + 1) & mask {
		s := col.slots[i]
		if s == 0 {
			return i, false
		}
		if bytes.Equal(col.entry(int(s-1)), e) {
			return int(s - 1), true
		}
	}
}

// siriusDictPlan is how one coded column of the batch being added joins its
// shard column: remap gives a batch code's shard code, and fresh lists the
// batch's entries the shard dictionary lacks, in the order they get codes.
type siriusDictPlan struct {
	coded   bool // the batch column is DICT
	entries [][]byte
	text    []byte // RuneX entries converted to text
	ends    []int  // of each entry in text
	remap   [256]uint8
	fresh   []int
}

func newSiriusCoalescer(mp *mpool.MPool, shards int, columns []SiriusReadColumn, dict bool) *siriusCoalescer {
	c := &siriusCoalescer{mp: mp, columns: columns, dict: dict, shards: make([]siriusCoalesceShard, max(1, shards))}
	for i := range c.shards {
		c.shards[i].columns = make([]siriusCoalesceColumn, len(columns))
		c.shards[i].plan = make([]siriusDictPlan, len(columns))
		for j, column := range columns {
			col := &c.shards[i].columns[j]
			col.str = types.T(column.Type.Id).ToType().IsVarlen()
			col.width, _ = siriusElementSize(types.T(column.Type.Id))
		}
	}
	return c
}

// add publishes bat, possibly later. Batches that cannot be appended are
// published directly; row order is irrelevant to a relational read.
func (c *siriusCoalescer) add(ctx context.Context, input SiriusInput, bat *batch.Batch) error {
	if bat == nil || bat.RowCount() == 0 {
		return nil
	}
	if err := validateSiriusBatch(ctx, bat, c.columns); err != nil {
		return err
	}
	size, ok := siriusCoalescibleBytes(bat)
	if !ok || size >= siriusCoalesceTarget {
		// The direct publisher sends text and flat vectors.
		text, free, err := siriusRuneText(bat, c.mp, false)
		if err != nil {
			return err
		}
		defer free()
		return publishSiriusBatch(ctx, input, text, c.columns, true)
	}
	shard := c.lock()
	defer shard.mu.Unlock()
	if !shard.planDict(bat, c.dict) {
		// A coded column cannot take this batch: publish what it holds.
		if err := shard.publish(ctx, input); err != nil {
			return err
		}
		shard.planDict(bat, c.dict)
	}
	if err := shard.reserve(c.mp, bat); err != nil {
		return err
	}
	shard.append(bat, shard.expandedBytes(bat))
	if shard.bytes < siriusCoalesceTarget {
		return nil
	}
	return shard.publish(ctx, input)
}

// flush publishes every non-empty shard. Call it after all workers stopped.
func (c *siriusCoalescer) flush(ctx context.Context, input SiriusInput) error {
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		err := shard.publish(ctx, input)
		shard.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// free returns every shard buffer to the mpool. Call it once no worker can
// add, on success and failure alike; buffered rows are discarded.
func (c *siriusCoalescer) free() {
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		for j := range shard.columns {
			col := &shard.columns[j]
			for _, buf := range []*[]byte{&col.data, &col.area, &col.nulls, &col.wire} {
				c.mp.Free(*buf)
				*buf = nil
			}
		}
		shard.reset()
		shard.mu.Unlock()
	}
}

func (c *siriusCoalescer) lock() *siriusCoalesceShard {
	start := int(c.next.Add(1))
	for i := range c.shards {
		shard := &c.shards[(start+i)%len(c.shards)]
		if shard.mu.TryLock() {
			return shard
		}
	}
	shard := &c.shards[start%len(c.shards)]
	shard.mu.Lock()
	return shard
}

// siriusCoalescibleBytes is the payload bat adds to a buffer, at most: a
// coded column adds its codes and at most its whole dictionary. Constant
// vectors are not expanded into a buffer.
func siriusCoalescibleBytes(bat *batch.Batch) (int, bool) {
	rows, size := bat.RowCount(), 0
	for _, v := range bat.Vecs {
		if v.IsConst() {
			return 0, false
		}
		if v.HasNull() {
			size += (rows + 7) / 8
		}
		if v.IsDict() {
			size += rows + len(v.GetArea())
			continue
		}
		if v.GetType().IsVarlen() {
			size += rows*4 + siriusStringBytes(v, 0, rows)
			continue
		}
		width, _ := siriusElementSize(v.GetType().Oid)
		size += rows * width
	}
	return size, true
}

// siriusDictEntries sets p.entries to the dictionary of the DICT vector v as
// Sirius sees its values: a RuneX entry's text, a string entry's bytes, a
// fixed-width entry's value. The slices are valid while v and p.text are.
func (p *siriusDictPlan) siriusDictEntries(v *vector.Vector) {
	var view vector.Vector
	v.DictEntries(&view)
	n := view.Length()
	p.entries, p.text = p.entries[:0], p.text[:0]
	if !v.GetType().Oid.IsRune() {
		for c := 0; c < n; c++ {
			p.entries = append(p.entries, view.GetRawBytesAt(c))
		}
		return
	}
	p.ends = p.ends[:0]
	for c := 0; c < n; c++ {
		p.text = vector.AppendRuneText(p.text, view.GetRawBytesAt(c), 0)
		p.ends = append(p.ends, len(p.text))
	}
	start := 0
	for _, end := range p.ends {
		p.entries = append(p.entries, p.text[start:end])
		start = end
	}
}

// planDict plans how each column of bat joins the buffer, and reports false
// when a coded column cannot take bat: it is flat, or the merged dictionary
// would exceed 256 entries. An empty buffer takes any batch, coding a column
// when bat's is coded and dict is set. Planning changes no buffered rows.
func (b *siriusCoalesceBuffer) planDict(bat *batch.Batch, dict bool) bool {
	for i, v := range bat.Vecs {
		col, p := &b.columns[i], &b.plan[i]
		p.coded, p.fresh = v.IsDict(), p.fresh[:0]
		if b.rows == 0 {
			col.dict = dict && p.coded
		}
		if !p.coded {
			if col.dict {
				return false
			}
			continue
		}
		p.siriusDictEntries(v)
		if !col.dict {
			continue // expanded through p.entries
		}
		p.remap[vector.DictNullCode] = 0 // a NULL row's code is ignored
		next := col.values
		for c, e := range p.entries {
			if code, ok := col.find(e); ok {
				p.remap[c] = uint8(code)
				continue
			}
			if next == 256 {
				return false
			}
			p.remap[c] = uint8(next)
			p.fresh = append(p.fresh, c)
			next++
		}
	}
	return true
}

// reserve grows the buffers from mp so that append, and the NULL word
// padding of a later publish, fit without allocating. It changes no
// lengths: a failure leaves the buffered rows intact. planDict must have
// planned bat.
func (b *siriusCoalesceBuffer) reserve(mp *mpool.MPool, bat *batch.Batch) error {
	rows := bat.RowCount()
	for i, v := range bat.Vecs {
		col, p := &b.columns[i], &b.plan[i]
		if v.HasNull() || col.hasNull {
			if err := siriusReserve(mp, &col.nulls, (b.rows+rows+63)/64*8-len(col.nulls)); err != nil {
				return err
			}
		}
		data, area := 0, 0
		switch {
		case col.dict:
			data = rows
			for _, c := range p.fresh {
				area += len(p.entries[c])
			}
			if col.str {
				// publish assembles the offsets and the bytes in wire.
				if err := siriusReserve(mp, &col.wire, (col.values+len(p.fresh)+1)*4+len(col.area)+area-len(col.wire)); err != nil {
					return err
				}
			}
		case !col.str:
			data = rows * col.width
		default:
			data = rows * 4
			if len(col.data) == 0 {
				data += 4 // the leading offset
			}
			if p.coded {
				area = siriusDictStringBytes(v, p.entries)
			} else {
				area = siriusStringBytes(v, 0, rows)
			}
		}
		if err := siriusReserve(mp, &col.data, data); err != nil {
			return err
		}
		if err := siriusReserve(mp, &col.area, area); err != nil {
			return err
		}
	}
	return nil
}

// expandedBytes is what bat adds to the buffer once Sirius expands it: a
// coded column counts as the flat column it decodes to. Leases are sized by
// it, so a lease of codes holds the rows a flat one would, and Sirius plans
// it as one frame instead of splitting it row by row. planDict must have
// planned bat.
func (b *siriusCoalesceBuffer) expandedBytes(bat *batch.Batch) int {
	rows, size := bat.RowCount(), 0
	for i, v := range bat.Vecs {
		col, p := &b.columns[i], &b.plan[i]
		if v.HasNull() {
			size += (rows + 7) / 8
		}
		switch {
		case !col.str:
			size += rows * col.width
		case p.coded:
			size += rows*4 + siriusDictStringBytes(v, p.entries)
		default:
			size += rows*4 + siriusStringBytes(v, 0, rows)
		}
	}
	return size
}

// siriusDictStringBytes is the total length of the non-NULL rows of the
// string DICT vector v, whose entries are entries.
func siriusDictStringBytes(v *vector.Vector, entries [][]byte) int {
	size := 0
	for _, c := range v.DictCodes() {
		if c != vector.DictNullCode {
			size += len(entries[c])
		}
	}
	return size
}

// siriusReserve makes room for n more bytes in *buf, allocating from mp.
func siriusReserve(mp *mpool.MPool, buf *[]byte, n int) error {
	if n <= cap(*buf)-len(*buf) {
		return nil
	}
	grown, err := mp.Grow(*buf, len(*buf)+n, true)
	if err != nil {
		return err
	}
	*buf = grown[:len(*buf)]
	return nil
}

// append copies bat into the buffers. reserve must have made room for it:
// every append below stays within capacity, so all bytes remain in mp.
func (b *siriusCoalesceBuffer) append(bat *batch.Batch, size int) {
	rows := bat.RowCount()
	for i, v := range bat.Vecs {
		col, p := &b.columns[i], &b.plan[i]
		if v.HasNull() {
			if !col.hasNull {
				col.hasNull = true
				col.nulls = append(col.nulls[:0], make([]byte, (b.rows+7)/8)...)
			}
			col.nulls = append(col.nulls, make([]byte, (b.rows+rows+7)/8-len(col.nulls))...)
			for row := 0; row < rows; row++ {
				if v.IsNull(uint64(row)) {
					bit := b.rows + row
					col.nulls[bit/8] |= 1 << (bit % 8)
				}
			}
		} else if col.hasNull {
			col.nulls = append(col.nulls, make([]byte, (b.rows+rows+7)/8-len(col.nulls))...)
		}
		switch {
		case col.dict:
			col.appendCodes(v, p)
		case p.coded:
			col.appendExpanded(v, p)
		case !col.str:
			col.data = append(col.data, v.GetData()[:rows*col.width]...)
		default:
			if len(col.data) == 0 {
				col.data = binary.LittleEndian.AppendUint32(col.data, 0)
			}
			values, source := vector.MustVarlenaRawData(v)
			nulls := v.HasNull()
			for row := 0; row < rows; row++ {
				if !nulls || !v.IsNull(uint64(row)) {
					col.area = append(col.area, values[row].GetByteSlice(source)...)
				}
				col.data = binary.LittleEndian.AppendUint32(col.data, uint32(len(col.area)))
			}
		}
	}
	b.rows += rows
	b.bytes += size
}

// appendCodes adds the batch's new dictionary entries to the coded column and
// its rows' codes, remapped to the column's dictionary.
func (col *siriusCoalesceColumn) appendCodes(v *vector.Vector, p *siriusDictPlan) {
	for _, c := range p.fresh {
		e := p.entries[c]
		slot, _ := col.find(e)
		col.slots[slot] = uint16(col.values + 1)
		col.area = append(col.area, e...)
		if col.str {
			col.ends = append(col.ends, uint32(len(col.area)))
		}
		col.values++
	}
	codes := v.DictCodes()
	n := len(col.data)
	col.data = col.data[:n+len(codes)]
	out := col.data[n:]
	for i, c := range codes {
		out[i] = p.remap[c]
	}
}

// appendExpanded adds the rows of a DICT vector to a flat column, reading
// each row's value from its dictionary entry; a NULL row's value is zero.
func (col *siriusCoalesceColumn) appendExpanded(v *vector.Vector, p *siriusDictPlan) {
	codes := v.DictCodes()
	if !col.str {
		n, w := len(col.data), col.width
		col.data = col.data[:n+len(codes)*w]
		out := col.data[n:]
		switch w {
		case 4:
			var table [256]uint32
			for c, e := range p.entries {
				table[c] = binary.LittleEndian.Uint32(e)
			}
			for i, c := range codes {
				binary.LittleEndian.PutUint32(out[i*4:], table[c])
			}
		case 8:
			var table [256]uint64
			for c, e := range p.entries {
				table[c] = binary.LittleEndian.Uint64(e)
			}
			for i, c := range codes {
				binary.LittleEndian.PutUint64(out[i*8:], table[c])
			}
		default:
			for i, c := range codes {
				if c == vector.DictNullCode {
					clear(out[i*w : (i+1)*w])
				} else {
					copy(out[i*w:], p.entries[c])
				}
			}
		}
		return
	}
	if len(col.data) == 0 {
		col.data = binary.LittleEndian.AppendUint32(col.data, 0)
	}
	for _, c := range codes {
		if c != vector.DictNullCode {
			col.area = append(col.area, p.entries[c]...)
		}
		col.data = binary.LittleEndian.AppendUint32(col.data, uint32(len(col.area)))
	}
}

// publish sends the buffered rows as one lease and empties the buffer, which
// keeps its capacity. Publish copies the buffers before returning.
func (b *siriusCoalesceBuffer) publish(ctx context.Context, input SiriusInput) (err error) {
	if b.rows == 0 {
		return nil
	}
	vs := make([]SiriusInputVector, len(b.columns))
	var size uint64
	for i := range b.columns {
		col := &b.columns[i]
		vs[i].Data, vs[i].Area = col.data, col.area
		switch {
		case col.dict:
			vs[i].Class = siriusVectorDict
			if col.str {
				vs[i].Area = col.stringDictionary()
			}
		case col.str:
			vs[i].Class = siriusVectorStringOffsets
		}
		if col.hasNull {
			// Native NULL bitmaps are whole little-endian words.
			col.nulls = append(col.nulls, make([]byte, (b.rows+63)/64*8-len(col.nulls))...)
			vs[i].Nulls = col.nulls
		}
		size += uint64(len(vs[i].Data) + len(vs[i].Area) + len(vs[i].Nulls))
	}
	lease, err := input.Acquire(ctx, size)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lease.Release()) }()
	if err = lease.Publish(ctx, uint32(b.rows), vs); err != nil {
		return err
	}
	b.reset()
	return nil
}

// stringDictionary assembles a coded string column's dictionary in the wire
// layout, n + 1 offsets relative to it and then the entries' bytes, in wire,
// which reserve sized.
func (col *siriusCoalesceColumn) stringDictionary() []byte {
	table := uint32(len(col.ends)+1) * 4
	col.wire = binary.LittleEndian.AppendUint32(col.wire[:0], table)
	for _, end := range col.ends {
		col.wire = binary.LittleEndian.AppendUint32(col.wire, table+end)
	}
	col.wire = append(col.wire, col.area...)
	return col.wire
}

func (b *siriusCoalesceBuffer) reset() {
	for i := range b.columns {
		col := &b.columns[i]
		col.data, col.area, col.nulls, col.hasNull = col.data[:0], col.area[:0], col.nulls[:0], false
		col.dict, col.ends, col.values = false, col.ends[:0], 0
		clear(col.slots[:])
	}
	b.rows, b.bytes = 0, 0
}
