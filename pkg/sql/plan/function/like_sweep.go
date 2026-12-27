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

package function

import (
	"bytes"
	"context"
	"encoding/binary"
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

const (
	// likeSweepMinRows is the fewest rows of a batch that is swept, and
	// likeSweepMinRun the fewest rows of a run. The sweep leaves the end of a
	// run to the row search, so a short run gains nothing.
	likeSweepMinRows = 32
	likeSweepMinRun  = 4
	// likeSweepMaxRun is the size in bytes at which a run ends. Rows are
	// collected before they are swept, so this bounds what is collected in vain
	// when the sweep ends.
	likeSweepMaxRun = 16 << 10
	// The sweep ends for a batch when it helped with less than half of the
	// rows so far, not counting likeSweepSlack of them. A row with non-ASCII
	// bytes counts as likeSweepNonASCII rows: the fold reads it again, which
	// costs more than the sweep saves on a few others.
	likeSweepSlack    = 32
	likeSweepNonASCII = 4
)

// likeSweep answers LIKE '%segment%...%' for a flat vector of strings, with
// ASCII segments under a caseless fold.
//
// Rows that lie next to each other in the vector's area form a run. The first
// segment is searched over the bytes of a run in one pass, and a row is looked
// at only where the segment or a non-ASCII byte occurs in it. In TPC-H Q13
// (o_comment, 49 bytes on average) 9% of the rows have the first segment, and
// the others do not cost the start and the end of a search each.
//
// matchRow answers the rows between: strings stored in the vector itself, short
// runs and the ends of runs. When too many rows need it, the sweep ends and
// leaves the rest of the batch to the caller's row search.
type likeSweep struct {
	segments []asciiSegment
	subpats  [][]byte // the folded segments
	fold     func([]byte) []byte

	col   []types.Varlena
	area  []byte
	nulls *nulls.Nulls // nil without NULL rows
	out   []bool

	// The row of the run that the sweep is in, and its bytes in the area.
	row, start, end int
	// answered is the last row that an occurrence or a non-ASCII byte answered.
	answered int

	// Over the whole batch: the bytes of the finished runs, the bytes that
	// failed candidates compared, and the rows of runs that it did not help with.
	swept, compared, unhelped int
	// off ends the sweep.
	off bool
}

// likeSweepRows answers the first rows of p1, appends them to rs and returns
// their number. It is 0 when the vector or the pattern does not fit the sweep.
// The caller checks likeSweepMinRows, so that a small batch does not pay a call.
func likeSweepRows(ctx context.Context, p1 vector.FunctionParameterWrapper[types.Varlena], rs *vector.FunctionResult[bool],
	length int, segments []asciiSegment, subpats [][]byte, fold func([]byte) []byte) (int, error) {
	src := p1.GetSourceVector()
	if len(segments[0].needle) == 0 || src.IsConst() || src.IsDict() {
		return 0, nil
	}
	col, area := vector.MustVarlenaRawData(src)
	if len(area) == 0 {
		return 0, nil
	}
	w := likeSweep{segments: segments, subpats: subpats, fold: fold, col: col[:length], area: area, out: rs.MustNextValues(length)}
	clear(w.out)
	if !src.GetNulls().IsEmpty() {
		w.nulls = src.GetNulls()
	}
	base := uint64(rs.ResultLength())
	n, err := w.batch(ctx)
	if err != nil {
		return 0, err
	}
	if w.nulls != nil {
		for r := range n {
			if w.nulls.Contains(uint64(r)) {
				rs.AddNullAt(base + uint64(r))
			}
		}
	}
	rs.MustAppendNextValues(n)
	return n, nil
}

// batch answers rows from the first on and returns how many. out must be all
// false; the answers of NULL rows stay so.
func (w *likeSweep) batch(ctx context.Context) (int, error) {
	rows, first, last, lo, hi := 0, 0, 0, 0, 0
	small := 0
	for r := range w.col {
		if likeBatchCanceled(ctx, uint64(r)) {
			return 0, ctx.Err()
		}
		if w.isNull(r) {
			continue
		}
		if w.col[r].IsSmall() {
			w.out[r] = w.matchRow(w.col[r].ByteSlice())
			if small++; small > likeSweepSlack+r/2 {
				if open := w.run(rows, first, last, lo, hi); w.off {
					return open, nil
				}
				return r + 1, nil
			}
			continue
		}
		start, end := w.extent(r)
		if rows > 0 && start == hi && hi-lo < likeSweepMaxRun {
			rows, last, hi = rows+1, r, end
			continue
		}
		if open := w.run(rows, first, last, lo, hi); w.off {
			return open, nil
		}
		rows, first, last, lo, hi = 1, r, r, start, end
	}
	if open := w.run(rows, first, last, lo, hi); w.off {
		return open, nil
	}
	return len(w.col), nil
}

// count adds rows of runs that the sweep did not help with, up to row r.
func (w *likeSweep) count(r, rows int) {
	w.unhelped += rows
	if w.unhelped > likeSweepSlack+r/2 {
		w.off = true
	}
}

func (w *likeSweep) isNull(r int) bool {
	return w.nulls != nil && w.nulls.Contains(uint64(r))
}

func (w *likeSweep) extent(r int) (start, end int) {
	offset, n := w.col[r].OffsetLen()
	return int(offset), int(offset) + int(n)
}

// matchRow answers one row on its own.
func (w *likeSweep) matchRow(row []byte) bool {
	if isASCII(row) {
		if matched, decided := matchASCIISegments(row, w.segments); decided {
			return matched
		}
	}
	return w.matchFolded(row)
}

func (w *likeSweep) matchFolded(row []byte) bool {
	row = w.fold(row)
	for _, sp := range w.subpats {
		at := bytes.Index(row, sp)
		if at < 0 {
			return false
		}
		row = row[at+len(sp):]
	}
	return true
}

// matchFrom answers the current row by the given segments from the given byte
// on. The bytes before it are ASCII and hold the other segments, or no start of
// the first one. An occurrence in the row's bytes also holds after the fold,
// which maps ASCII characters to themselves or their other case, one at a time.
func (w *likeSweep) matchFrom(from int, segments []asciiSegment) bool {
	if rest := w.area[from:w.end]; isASCII(rest) {
		if matched, decided := matchASCIISegments(rest, segments); decided {
			return matched
		}
	}
	return w.matchFolded(w.area[w.start:w.end])
}

// matchRows answers the rows of a run from the given one on, each on its own.
func (w *likeSweep) matchRows(from, last int) {
	for r := from; r <= last; r++ {
		if !w.col[r].IsSmall() && !w.isNull(r) {
			start, end := w.extent(r)
			w.out[r] = w.matchRow(w.area[start:end])
		}
	}
}

// run answers a run: the given number of rows between first and last, whose
// bytes are area[lo:hi]. The other rows between them are NULL or stored in the
// vector itself. It returns the first row that is still open, which is last+1
// unless the sweep ended.
func (w *likeSweep) run(rows, first, last, lo, hi int) int {
	if rows == 0 {
		return last + 1
	}
	w.answered = -1
	if rows < likeSweepMinRun {
		w.matchRows(first, last)
		w.count(last, rows)
		return last + 1
	}
	w.row = first
	w.start, w.end = w.extent(first)

	// Eight starts at a time, as in asciiSegment.index. The middle byte is
	// tested too: one false candidate costs as much as many words.
	// skipClean goes on 16 starts at a time, but only after a word without a
	// candidate: where they are frequent it would test every start twice.
	s, area := &w.segments[0], w.area[:hi]
	k := len(s.needle)
	mid := k / 2
	middle, middleMask := asciiSearchOnes*uint64(s.needle[mid]), asciiSearchOnes*uint64(s.mask[mid])
	i := lo
	for i+k+7 <= hi {
		a := binary.LittleEndian.Uint64(area[i:])
		x := ((a | s.firstMask) ^ s.first) |
			((binary.LittleEndian.Uint64(area[i+k-1:]) | s.lastMask) ^ s.last) |
			((binary.LittleEndian.Uint64(area[i+mid:]) | middleMask) ^ middle)
		// A byte of found is a candidate or a non-ASCII byte of a, never both:
		// a segment starts with an ASCII byte. Next to a zero byte of x, the
		// subtraction can mark a byte that is neither; matchAt rejects it.
		found := ((x-asciiSearchOnes)&^x | a) & asciiSearchHighs
		if found == 0 {
			i = skipClean(area, i+8, s)
			continue
		}
		i = w.look(i, lo, found, a)
		if w.off {
			if w.answered == w.row {
				return w.row + 1
			}
			return w.row
		}
	}
	// No start from i on was tested, so the rows that reach past i are open. i is
	// inside the first of them.
	for w.end <= i && w.row < last {
		w.nextRow()
	}
	if w.end > i {
		w.out[w.row] = w.matchFrom(i, w.segments)
		w.matchRows(w.row+1, last)
	}
	w.swept += hi - lo
	return last + 1
}

// nextRow moves to the next row of the run. The caller knows that there is one.
func (w *likeSweep) nextRow() {
	w.row++
	for w.col[w.row].IsSmall() || w.isNull(w.row) {
		w.row++
	}
	w.start, w.end = w.extent(w.row)
}

// look handles the bytes that found marks in the word a at area[i:], in their
// order, and returns where the sweep goes on: after the word, or at the end of
// a row that is answered. When it sets off, the sweep does not go on; the rows
// from w.row on, except the answered one, are then open.
func (w *likeSweep) look(i, lo int, found, a uint64) int {
	s := &w.segments[0]
	k := len(s.needle)
	for ; found != 0; found &= found - 1 {
		bit := bits.TrailingZeros64(found)
		at := i + bit/8
		for w.end <= at {
			w.nextRow()
		}
		if a>>bit&1 != 0 {
			w.answered = w.row
			w.out[w.row] = w.matchFolded(w.area[w.start:w.end])
			w.count(w.row, likeSweepNonASCII)
			return w.end
		}
		if at+k > w.end {
			continue // the segment would reach into the next row
		}
		compared, ok := s.matchAt(w.area, at)
		if !ok {
			// See asciiSegment for the budget. It is smaller here, because the
			// row search has to start again.
			if w.compared += compared; w.compared > (w.swept+at-lo)/8+asciiVerifySlack {
				w.off = true
				return i
			}
			continue
		}
		w.answered = w.row
		w.out[w.row] = true
		if len(w.segments) > 1 {
			w.out[w.row] = w.matchFrom(at+k, w.segments[1:])
			w.count(w.row, 1)
		}
		return w.end
	}
	return i + 8
}
