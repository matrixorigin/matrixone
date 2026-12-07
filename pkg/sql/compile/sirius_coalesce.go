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
	"context"
	"encoding/binary"
	"errors"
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
// The shard buffers stage rows before native credit is acquired, so they are
// allocated from the producer's mpool and charged to the statement like any
// other operator memory. Each shard holds less than twice the target, and
// keeps its capacity across publications; free returns it on every exit.
type siriusCoalescer struct {
	mp      *mpool.MPool
	columns []SiriusReadColumn
	next    atomic.Uint32
	shards  []siriusCoalesceShard
}

type siriusCoalesceShard struct {
	mu sync.Mutex
	siriusCoalesceBuffer
}

// siriusCoalesceBuffer holds whole rows in the native layout: fixed-width
// values, string offsets plus bytes, and NULL bits per column.
type siriusCoalesceBuffer struct {
	rows    int
	bytes   int
	columns []siriusCoalesceColumn
}

type siriusCoalesceColumn struct {
	data, area, nulls []byte
	str, hasNull      bool
}

func newSiriusCoalescer(mp *mpool.MPool, shards int, columns []SiriusReadColumn) *siriusCoalescer {
	c := &siriusCoalescer{mp: mp, columns: columns, shards: make([]siriusCoalesceShard, max(1, shards))}
	for i := range c.shards {
		c.shards[i].columns = make([]siriusCoalesceColumn, len(columns))
		for j, column := range columns {
			c.shards[i].columns[j].str = types.T(column.Type.Id).ToType().IsVarlen()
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
		return publishSiriusBatch(ctx, input, bat, c.columns, true)
	}
	shard := c.lock()
	defer shard.mu.Unlock()
	if err := shard.reserve(c.mp, bat); err != nil {
		return err
	}
	shard.append(bat, size)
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
			for _, buf := range []*[]byte{&col.data, &col.area, &col.nulls} {
				c.mp.Free(*buf)
				*buf = nil
			}
		}
		shard.rows, shard.bytes = 0, 0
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

// siriusCoalescibleBytes is the payload bat adds to a buffer. Constant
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
		if v.GetType().IsVarlen() {
			size += rows*4 + siriusStringBytes(v, 0, rows)
			continue
		}
		width, _ := siriusElementSize(v.GetType().Oid)
		size += rows * width
	}
	return size, true
}

// reserve grows the buffers from mp so that append, and the NULL word
// padding of a later publish, fit without allocating. It changes no
// lengths: a failure leaves the buffered rows intact.
func (b *siriusCoalesceBuffer) reserve(mp *mpool.MPool, bat *batch.Batch) error {
	rows := bat.RowCount()
	for i, v := range bat.Vecs {
		col := &b.columns[i]
		if v.HasNull() || col.hasNull {
			if err := siriusReserve(mp, &col.nulls, (b.rows+rows+63)/64*8-len(col.nulls)); err != nil {
				return err
			}
		}
		if !v.GetType().IsVarlen() {
			width, _ := siriusElementSize(v.GetType().Oid)
			if err := siriusReserve(mp, &col.data, rows*width); err != nil {
				return err
			}
			continue
		}
		offsets := rows * 4
		if len(col.data) == 0 {
			offsets += 4 // the leading offset
		}
		if err := siriusReserve(mp, &col.data, offsets); err != nil {
			return err
		}
		if err := siriusReserve(mp, &col.area, siriusStringBytes(v, 0, rows)); err != nil {
			return err
		}
	}
	return nil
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
		col := &b.columns[i]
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
		if !v.GetType().IsVarlen() {
			width, _ := siriusElementSize(v.GetType().Oid)
			col.data = append(col.data, v.GetData()[:rows*width]...)
			continue
		}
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
	b.rows += rows
	b.bytes += size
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
		if col.str {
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

func (b *siriusCoalesceBuffer) reset() {
	for i := range b.columns {
		col := &b.columns[i]
		col.data, col.area, col.nulls, col.hasNull = col.data[:0], col.area[:0], col.nulls[:0], false
	}
	b.rows, b.bytes = 0, 0
}
