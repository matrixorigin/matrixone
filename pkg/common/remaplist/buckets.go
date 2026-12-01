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

package remaplist

import (
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

// SplitBuckets is the one counting sort that splits rows into buckets. ids[i]
// is the bucket of row i. It writes rows 0..len(ids)-1 into rows grouped by
// bucket, in ascending order within each bucket, and the bucket boundaries
// into offs: bucket b is rows[offs[b]:offs[b+1]]. The number of buckets is
// len(offs)-1.
//
// It makes two passes over ids and needs no heap scratch beyond rows and offs,
// so callers that charge their buffers to an allocation account can pass their
// own. A List owner calls List.BuildBuckets instead.
func SplitBuckets(ids []uint64, rows []int64, offs []int64) error {
	if len(offs) == 0 {
		return moerr.NewInternalErrorNoCtx("remaplist: SplitBuckets needs at least one bucket")
	}
	if len(rows) < len(ids) {
		return moerr.NewInternalErrorNoCtxf("remaplist: %d rows do not fit in %d", len(ids), len(rows))
	}
	if len(offs)-1 <= laneMaxBuckets && len(ids) >= laneMinRows {
		return splitBucketsLanes(ids, rows, offs)
	}
	buckets := uint64(len(offs) - 1)
	// Count bucket b in offs[b+1]. The prefix sum then makes offs[b] the start
	// of bucket b, which the placement pass uses as its write cursor.
	clear(offs)
	for _, id := range ids {
		if id >= buckets {
			return moerr.NewInternalErrorNoCtxf("remaplist: bucket %d out of %d", id, buckets)
		}
		offs[id+1]++
	}
	for b := 1; b < len(offs); b++ {
		offs[b] += offs[b-1]
	}
	cursor := offs[:buckets]
	for row, id := range ids {
		rows[cursor[id]] = int64(row)
		cursor[id]++
	}
	// Each cursor now holds the end of its bucket, which is the start of the
	// next one. Shift them back into place.
	copy(offs[1:], offs[:buckets])
	offs[0] = 0
	return nil
}

// With few buckets, consecutive rows mostly hit the same bucket, and each
// counter or cursor increment waits for the store of the one before: one
// serial chain of store-to-load forwards per pass. splitBucketsLanes cuts the
// rows into four contiguous lanes with their own counters and cursors, which
// makes four independent chains. Lane j's rows of bucket b are placed after
// lane j-1's, so each bucket stays in ascending row order. Measured on 8192
// rows: 2 buckets 19.4 -> 7.9 us, 4 buckets 14.5 -> 7.9, 16 buckets
// 10.6 -> 7.8; at 64 buckets the two are even, and above that the four
// counter sets cost more than they save.
const (
	laneMaxBuckets = 32
	laneMinRows    = 256
)

func splitBucketsLanes(ids []uint64, rows []int64, offs []int64) error {
	nb := len(offs) - 1
	buckets := uint64(nb)
	// The counters live on the stack: no allocation, nothing to account.
	var hist [4][laneMaxBuckets]int64
	h0, h1, h2, h3 := hist[0][:nb], hist[1][:nb], hist[2][:nb], hist[3][:nb]
	q := len(ids) / 4
	l0, l1, l2, l3 := ids[:q], ids[q:2*q], ids[2*q:3*q], ids[3*q:]
	for i := range l0 {
		x0, x1, x2, x3 := l0[i], l1[i], l2[i], l3[i]
		if x0 >= buckets || x1 >= buckets || x2 >= buckets || x3 >= buckets {
			return moerr.NewInternalErrorNoCtxf("remaplist: bucket %d out of %d", max(x0, x1, x2, x3), buckets)
		}
		h0[x0]++
		h1[x1]++
		h2[x2]++
		h3[x3]++
	}
	for _, x := range l3[q:] {
		if x >= buckets {
			return moerr.NewInternalErrorNoCtxf("remaplist: bucket %d out of %d", x, buckets)
		}
		h3[x]++
	}
	// Turn the counts into write cursors: bucket b starts with lane 0's rows,
	// then lane 1's, and so on.
	start := int64(0)
	for b := range nb {
		c0, c1, c2, c3 := h0[b], h1[b], h2[b], h3[b]
		offs[b] = start
		h0[b] = start
		h1[b] = start + c0
		h2[b] = start + c0 + c1
		h3[b] = start + c0 + c1 + c2
		start += c0 + c1 + c2 + c3
	}
	offs[nb] = start
	base1, base2, base3 := int64(q), int64(2*q), int64(3*q)
	for i := range l0 {
		x0, x1, x2, x3 := l0[i], l1[i], l2[i], l3[i]
		r := int64(i)
		rows[h0[x0]] = r
		h0[x0]++
		rows[h1[x1]] = base1 + r
		h1[x1]++
		rows[h2[x2]] = base2 + r
		h2[x2]++
		rows[h3[x3]] = base3 + r
		h3[x3]++
	}
	for i := q; i < len(l3); i++ {
		x := l3[i]
		rows[h3[x]] = base3 + int64(i)
		h3[x]++
	}
	return nil
}

// BuildBuckets sets the List to rows 0..len(ids)-1 grouped by bucket, as
// SplitBuckets does: ids[i] < buckets is the bucket of row i. Bucket(b)
// returns the rows of bucket b.
func (r *List) BuildBuckets(ids []uint64, buckets int) error {
	if buckets <= 0 || buckets >= math.MaxInt/8 {
		return moerr.NewInternalErrorNoCtxf("remaplist: %d buckets", buckets)
	}
	if r.mp == nil {
		return errNoInit
	}
	r.rows = r.rows[:0]
	if err := r.reserve(len(ids)); err != nil {
		return err
	}
	r.rows = r.rows[:len(ids)]
	if cap(r.offs) < buckets+1 {
		offs, err := mpool.MakeSlice[int64](buckets+1, r.mp, true)
		if err != nil {
			return err
		}
		r.freeOffs()
		r.offs = offs
	}
	r.offs = r.offs[:buckets+1]
	if err := SplitBuckets(ids, r.rows, r.offs); err != nil {
		r.rows = r.rows[:0]
		r.offs = r.offs[:0]
		return err
	}
	return nil
}

// Buckets is the number of buckets of the last BuildBuckets, or zero.
func (r *List) Buckets() int {
	return max(len(r.offs)-1, 0)
}

// Bucket returns the source rows of bucket b, in ascending order. It is valid
// until the List next changes.
func (r *List) Bucket(b int) []int64 {
	return r.rows[r.offs[b]:r.offs[b+1]]
}

func (r *List) freeOffs() {
	if r.mp != nil && cap(r.offs) > 0 {
		mpool.FreeSlice(r.mp, r.offs)
	}
	r.offs = nil
}
