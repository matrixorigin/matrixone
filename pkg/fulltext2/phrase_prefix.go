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

package fulltext2

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
	"sort"

	"github.com/blevesearch/vellum"
)

// prefixPostingCursor contains only scalar state. Source is the next loaded
// directory offset, or an index into the build-side prefix's sorted term range.
// Byte offsets are absolute in the loaded segment and term-relative on the build
// side. next is the next unread posting, so next-1 identifies the current slot.
type prefixPostingCursor struct {
	curDoc, lastDoc int64
	source          int
	docOff, docEnd  int
	posOff, posEnd  int
	next, df        int
	nextPosSlot     uint8 // 0..BlockSize, reset when opening a new block
}

type prefixSlotCursor struct {
	seg        *Segment
	terms      []string // build-side view of Segment.sortedTerms
	subs       []prefixPostingCursor
	first      int // index of the next document (heap root for large unions)
	df         int
	posDoc     int64
	posScratch []int32
	wide       bool
}

const maxPrefixPostingCursors = 1024

func (s *Segment) newPrefixSlotCursor(prefix string) *prefixSlotCursor {
	return s.newPrefixSlotCursorUntil(prefix, nil)
}

func (s *Segment) newPrefixSlotCursorUntil(prefix string, stop func() bool) *prefixSlotCursor {
	c := &prefixSlotCursor{seg: s, posDoc: -1}
	if s.dict == nil {
		c.terms = s.PrefixRange(prefix)
		c.subs = make([]prefixPostingCursor, 0, min(len(c.terms), maxPrefixPostingCursors))
	}
	ok := s.forEachPrefixCursor(prefix, c.terms, func(sub prefixPostingCursor, tp *termPostings) bool {
		if stop != nil && stop() {
			return false
		}
		sub.skipTo(s, tp, 0)
		if sub.curDoc == math.MaxInt64 {
			return true
		}
		if len(c.subs) == maxPrefixPostingCursors {
			c.wide = true
			return false
		}
		c.subs = append(c.subs, sub)
		// Saturate before adding to avoid overflow and cap the estimate at N.
		maxDF := min(s.N, int64(math.MaxInt))
		c.df += int(min(int64(sub.df), maxDF-int64(c.df)))
		return true
	})
	if !ok || c.wide {
		c.subs, c.df = nil, 0
		return c
	}
	for i := len(c.subs)/2 - 1; i >= 0; i-- {
		c.siftDown(i)
	}
	return c
}

// forEachPrefixCursor visits fresh, unadvanced postings. False from visit stops
// enumeration early. A dictionary error invalidates a complete scan.
func (s *Segment) forEachPrefixCursor(prefix string, terms []string, visit func(prefixPostingCursor, *termPostings) bool) bool {
	if s.dict == nil {
		for i, term := range terms {
			tp := s.terms[term]
			if tp == nil {
				continue
			}
			s.trace.expanded()
			if !visit(prefixPostingCursor{curDoc: -1, source: i, df: tp.df()}, tp) {
				break
			}
		}
		return true
	}
	it, ok, err := s.dict.prefixIter(prefix)
	if err != nil || !ok {
		return err == nil
	}
	defer func() { _ = it.Close() }()
	for {
		_, off := it.Current()
		if r, ok := s.validatedPhraseDirectoryAt(off); ok {
			s.trace.expanded()
			if !visit(prefixPostingCursor{
				curDoc: -1, df: r.df, source: len(s.ranking) - len(r.ranking),
				docEnd: len(s.blocks) - len(r.blocks), posEnd: len(s.positions) - len(r.positions),
			}, nil) {
				return true
			}
		}
		if err := it.Next(); err != nil {
			return err == vellum.ErrIteratorDone
		}
	}
}

func (c *prefixSlotCursor) currentDoc() int64 {
	if len(c.subs) == 0 {
		return math.MaxInt64
	}
	return c.subs[c.first].curDoc
}

func (c *prefixSlotCursor) advance() { c.skipTo(c.currentDoc() + 1) }

func (c *prefixSlotCursor) posting(sub *prefixPostingCursor) *termPostings {
	if c.seg.dict == nil {
		return c.seg.terms[c.terms[sub.source]]
	}
	return nil
}

// For small unions, advance all postings at the previous document in place.
// Repeatedly moving a whole posting cursor down a heap costs more than
// comparing a few ordinals, especially when the postings overlap.
const linearPrefixLimit = 4

func (c *prefixSlotCursor) skipTo(target int64) {
	if len(c.subs) > 1 && len(c.subs) <= linearPrefixLimit {
		first := 0
		for i := range c.subs {
			sub := &c.subs[i]
			if sub.curDoc < target {
				sub.skipTo(c.seg, c.posting(sub), target)
			}
			if sub.curDoc < c.subs[first].curDoc {
				first = i
			}
		}
		c.first = first
		return
	}
	for len(c.subs) > 0 && c.subs[0].curDoc < target {
		sub := &c.subs[0]
		sub.skipTo(c.seg, c.posting(sub), target)
		if sub.curDoc == math.MaxInt64 {
			last := len(c.subs) - 1
			*sub = c.subs[last]
			c.subs = c.subs[:last]
		}
		if len(c.subs) > 1 {
			c.siftDown(0)
		}
	}
}

func (c *prefixSlotCursor) siftDown(i int) {
	subs := c.subs
	root := subs[i]
	for child := 2*i + 1; child < len(subs); child = 2*i + 1 {
		if right := child + 1; right < len(subs) && subs[right].curDoc < subs[child].curDoc {
			child = right
		}
		if root.curDoc <= subs[child].curDoc {
			break
		}
		subs[i] = subs[child]
		i = child
	}
	subs[i] = root
}

func (sub *prefixPostingCursor) skipTo(s *Segment, tp *termPostings, target int64) {
	if tp != nil && tp.docIDs != nil {
		i := sub.next
		if i < sub.df && tp.docIDs[i] < target {
			i += sort.Search(sub.df-i, func(j int) bool { return tp.docIDs[i+j] >= target })
		}
		if i < sub.df && tp.docIDs[i] >= 0 && tp.docIDs[i] < s.N {
			if tp.posRaw != nil && (sub.next == 0 || i/BlockSize != (sub.next-1)/BlockSize) {
				b := i / BlockSize
				sub.posOff, sub.posEnd = int(tp.blockPosOff[b]), int(tp.blockPosOff[b+1])
				sub.nextPosSlot = 0
			}
			s.trace.visit(1, 0)
			sub.curDoc, sub.next = tp.docIDs[i], i+1
			return
		}
		sub.curDoc = math.MaxInt64
		return
	}

	blocks := s.blocks
	if tp != nil {
		blocks = tp.blockData
	}
	for sub.next < sub.df {
		b, slot := sub.next/BlockSize, sub.next%BlockSize
		blockLen := min(BlockSize, sub.df-b*BlockSize)
		end := b*BlockSize + blockLen
		if slot == 0 {
			sub.openBlock(s, tp, b)
		}
		if sub.lastDoc >= target {
			// The final blockLen bytes are ranking TFs. Keep malformed gaps
			// from reading into them or into the next posting block.
			docLimit := sub.docEnd - blockLen
			for sub.next < end && sub.docOff < docLimit {
				gap, n := binary.Uvarint(blocks[sub.docOff:docLimit])
				if n <= 0 || gap > uint64(sub.lastDoc-sub.curDoc) || (gap == 0 && sub.next != 0) {
					break
				}
				doc := sub.curDoc + int64(gap)
				if doc < 0 || doc >= s.N {
					break
				}
				sub.docOff += n
				sub.curDoc = doc
				sub.next++
				s.trace.visit(1, 0)
				if doc >= target {
					return
				}
			}
		} else if slot == 0 {
			s.trace.visit(0, 1)
		}
		// Either the block precedes target, or its remaining gaps are bad.
		// Reset from the directory boundary on the next block.
		sub.next = end
	}
	sub.curDoc = math.MaxInt64
}

func (sub *prefixPostingCursor) openBlock(s *Segment, tp *termPostings, b int) {
	if tp != nil {
		sub.curDoc = 0
		if b > 0 {
			sub.curDoc = tp.blockLastDoc[b-1]
		}
		sub.lastDoc = tp.blockLastDoc[b]
		sub.docOff, sub.docEnd = int(tp.blockOff[b]), int(tp.blockOff[b+1])
		if tp.posRaw != nil {
			sub.posOff, sub.posEnd = int(tp.blockPosOff[b]), int(tp.blockPosOff[b+1])
		}
	} else {
		r := termDirectoryReader{
			ranking: s.ranking[sub.source:], blocks: s.blocks[sub.docEnd:],
			positions: s.positions[sub.posEnd:], lastDoc: sub.lastDoc,
		}
		block, _ := r.next() // the entire directory was validated at construction
		sub.curDoc, sub.lastDoc = block.prevDoc, block.lastDoc
		sub.source = len(s.ranking) - len(r.ranking)
		sub.docOff, sub.docEnd = sub.docEnd, len(s.blocks)-len(r.blocks)
		sub.posOff, sub.posEnd = sub.posEnd, len(s.positions)-len(r.positions)
	}
	sub.nextPosSlot = 0
}

func (c *prefixSlotCursor) positions() []int32 {
	d := c.currentDoc()
	if d == c.posDoc {
		return c.posScratch
	}
	c.posDoc = d
	c.posScratch = c.positionsInto(c.posScratch)
	return c.posScratch
}

// positionsInto consumes the current posting positions once. DAAT lends
// this cursor a buffer only for the duration of one aligned document.
func (c *prefixSlotCursor) positionsInto(dst []int32) []int32 {
	d := c.currentDoc()
	if len(c.subs) <= linearPrefixLimit {
		pos := dst[:0]
		matched := 0
		for i := range c.subs {
			sub := &c.subs[i]
			if sub.curDoc == d && d != math.MaxInt64 {
				pos = sub.appendPositions(c.seg, c.posting(sub), pos)
				matched++
			}
		}
		if matched > 1 {
			slices.Sort(pos)
		}
		return pos
	}
	c.posScratch = dst[:0]
	if c.appendMatchingPositions(0, d) > 1 {
		slices.Sort(c.posScratch) // terms are ordered by document, not by byte position
	}
	pos := c.posScratch
	c.posScratch = nil
	return pos
}

// Only descendants equal to the root ordinal can contribute. Walk them without
// removing heap entries, leaving all posting cursors on the same document.
func (c *prefixSlotCursor) appendMatchingPositions(i int, doc int64) int {
	if i >= len(c.subs) || c.subs[i].curDoc != doc {
		return 0
	}
	c.appendPositions(&c.subs[i])
	return 1 + c.appendMatchingPositions(2*i+1, doc) + c.appendMatchingPositions(2*i+2, doc)
}

func (c *prefixSlotCursor) appendPositions(sub *prefixPostingCursor) {
	c.posScratch = sub.appendPositions(c.seg, c.posting(sub), c.posScratch)
}

func (sub *prefixPostingCursor) appendPositions(s *Segment, tp *termPostings, dst []int32) []int32 {
	if tp != nil && tp.positions != nil {
		return append(dst, tp.positions[sub.next-1]...)
	}
	data := s.positions
	if tp != nil {
		data = tp.posRaw
	}
	data = data[sub.posOff:sub.posEnd]
	slot := (sub.next - 1) % BlockSize
	for int(sub.nextPosSlot) < slot {
		data = skipDocPositions(data)
		sub.nextPosSlot++
	}
	before := len(data)
	if singleByteDocPosition(data) {
		s.trace.decoded(2)
		sub.posOff, sub.nextPosSlot = sub.posEnd-len(data)+2, uint8(slot+1)
		return append(dst, int32(data[1]))
	}
	count, data := docPositionCount(data)
	start := len(dst)
	dst = slices.Grow(dst, count)
	tail, data := decodeDocPositionGaps(data, dst[start:start+count])
	s.trace.decoded(before - len(data))
	sub.posOff, sub.nextPosSlot = sub.posEnd-len(data), uint8(slot+1)
	return dst[:start+len(tail)]
}

// A wide prefix retains one bit per document. For a positional lookup it
// replays the dictionary over a small ordinal window, keeping positions only
// within that window. Lone prefixes never request a position window.
type widePrefixCursor struct {
	seg    *Segment
	prefix string
	terms  []string
	docs   docBitset
	doc    int64
	first  int64
	window [][]int32
	df     int
	stop   func() bool
}

const (
	prefixPositionWindow = 4096
	prefixWindowTokens   = 64 * 1024
)

func (s *Segment) newWidePrefixCursor(prefix string, terms []string) *widePrefixCursor {
	return s.newWidePrefixCursorUntil(prefix, terms, nil)
}

func (s *Segment) newWidePrefixCursorUntil(prefix string, terms []string, stop func() bool) *widePrefixCursor {
	c := &widePrefixCursor{seg: s, prefix: prefix, terms: terms, doc: math.MaxInt64, stop: stop}
	if stop != nil && stop() {
		return c
	}
	c.docs = newDocBitset(int(s.N))
	c.doc = -1
	stopped := false
	ok := s.forEachPrefixCursor(prefix, terms, func(sub prefixPostingCursor, tp *termPostings) bool {
		if stop != nil && stop() {
			stopped = true
			return false
		}
		steps := 0
		for sub.skipTo(s, tp, 0); sub.curDoc != math.MaxInt64; sub.skipTo(s, tp, sub.curDoc+1) {
			if stop != nil && steps&255 == 0 && stop() {
				stopped = true
				return false
			}
			steps++
			c.docs.set(int(sub.curDoc))
		}
		return true
	})
	if !ok || stopped || (stop != nil && stop()) {
		c.docs = nil
		c.df = 0
		c.doc = math.MaxInt64
		return c
	}
	for _, word := range c.docs {
		c.df += bits.OnesCount64(word)
	}
	c.skipTo(0)
	return c
}

func (c *widePrefixCursor) currentDoc() int64 { return c.doc }
func (c *widePrefixCursor) advance()          { c.skipTo(c.doc + 1) }

func (c *widePrefixCursor) liveDF(live docBitset) int {
	if live == nil {
		return c.df
	}
	df := 0
	for i, word := range c.docs {
		df += bits.OnesCount64(word & live[i])
	}
	return df
}

func (s *Segment) singlePrefixPhraseDF(prefix string, live docBitset) int {
	c := s.newPrefixSlotCursor(prefix)
	if c.wide {
		return s.newWidePrefixCursor(prefix, c.terms).liveDF(live)
	}
	df := 0
	for d := c.currentDoc(); d != math.MaxInt64; d = c.currentDoc() {
		if live.live(d) {
			df++
		}
		c.advance()
	}
	return df
}

func (c *widePrefixCursor) skipTo(target int64) {
	if target <= c.doc {
		return
	}
	c.doc = math.MaxInt64
	mask := uint64(math.MaxUint64) << (uint(target) & 63)
	for i := target >> 6; i < int64(len(c.docs)); i++ {
		if word := c.docs[i] & mask; word != 0 {
			c.doc = i*64 + int64(bits.TrailingZeros64(word))
			return
		}
		mask = math.MaxUint64
	}
}

func (c *widePrefixCursor) positions() []int32 {
	if c.doc < c.first || c.doc-c.first >= int64(len(c.window)) {
		if c.window == nil {
			c.window = make([][]int32, 0, min(int64(prefixPositionWindow), c.seg.N))
		}
		// Reuse small lists, but do not carry a large document's positions
		// into the next window.
		for i, pos := range c.window {
			if cap(pos) > 64 {
				pos = nil
			}
			c.window[i] = pos[:0]
		}
		c.first = c.doc
		limit := c.first + min(int64(cap(c.window)), c.seg.N-c.first)
		// docLen counts indexed tokens. Always admit the first document,
		// even if it alone exceeds the window's target.
		end, tokens := c.first+1, int64(c.seg.docLen[c.first])
		for end < limit {
			tokens += int64(c.seg.docLen[end])
			if tokens > prefixWindowTokens {
				break
			}
			end++
		}
		c.window = c.window[:end-c.first]
		// The complete presence pass has already validated the immutable
		// dictionary. The same range is safe to replay.
		c.seg.forEachPrefixCursor(c.prefix, c.terms, func(sub prefixPostingCursor, tp *termPostings) bool {
			if c.stop != nil && c.stop() {
				return false
			}
			steps := 0
			for sub.skipTo(c.seg, tp, c.first); sub.curDoc < end; sub.skipTo(c.seg, tp, sub.curDoc+1) {
				if c.stop != nil && steps&255 == 0 && c.stop() {
					return false
				}
				steps++
				i := sub.curDoc - c.first
				c.window[i] = sub.appendPositions(c.seg, tp, c.window[i])
			}
			return true
		})
		if c.stop != nil && c.stop() {
			return nil
		}
	}
	pos := c.window[c.doc-c.first]
	slices.Sort(pos)
	return pos
}
