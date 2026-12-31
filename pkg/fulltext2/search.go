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
	"container/heap"
	"math"
	"slices"
	"sync"
)

// ScoreAlgo selects the relevance formula (mirrors ft_relevancy_algorithm). Both
// use MatrixOne's squared-idf convention.
type ScoreAlgo int

const (
	TfIdf ScoreAlgo = iota // w·tf·idf²
	BM25                   // w·idf²·bm25Factor(tf, docLen, avgDocLen)
)

// fulltext2 has its OWN relevance session variable, distinct from classic
// fulltext's ft_relevancy_algorithm, and defaults to BM25 (the better ranked-
// retrieval default) rather than TF-IDF. Users opt into TF-IDF explicitly with
// SET ft2_relevancy_algorithm='TF-IDF'.
const (
	Fulltext2RelevancyAlgo       = "ft2_relevancy_algorithm"
	Fulltext2RelevancyAlgo_bm25  = "BM25"
	Fulltext2RelevancyAlgo_tfidf = "TF-IDF"
)

const (
	bm25K1 = 1.5
	bm25B  = 0.75
)

// Result is one ranked hit: the source pk and its relevance score. Score is float32
// (matches classic fulltext, whose score/score-map are float32 — float32 relevance is
// enough for BM25/TF-IDF); only the idf/avgDocLen intermediates are computed in float64
// and narrowed, as classic does.
type Result struct {
	Pk    any
	Score float32
	// Include carries the doc's INCLUDE column values (all of the index's INCLUDE columns,
	// in index order; a nil element = SQL NULL) when the index has INCLUDE columns — so a
	// COVERING query is served from the index without a base-table JOIN. nil otherwise.
	Include []any
}

// lookup resolves a term to its posting list on either a build-side segment (the
// terms map) or a loaded one (the FST ordinal). This lets the evaluator run
// against a freshly built segment or a deserialized one uniformly.
func (s *Segment) lookup(term string) (*termPostings, bool) {
	if s.dict != nil {
		return s.LookupLoaded(term)
	}
	p, ok := s.terms[term]
	return p, ok
}

// SearchPhrase returns up to k contiguous phrase hits in descending score order.
func (s *Segment) SearchPhrase(slots []phraseSlot, algo ScoreAlgo, k int) []Result {
	if k <= 0 || s.N == 0 || len(slots) == 0 {
		return nil
	}
	top := s.collectPhraseTopK(slots, algo, k, nil)
	// Segment NL applies IDF in float64 before rounding, as scoreTerm does.
	return top.results([]*Segment{s}, s.N, func(idf2, factor float64) float32 {
		return float32(idf2 * factor)
	})
}

// docTf is a document ord and the term/phrase occurrence count in it.
type docTf struct {
	ord int64
	tf  int
}

// phraseSlot is one position of a positional phrase: a term (star=false) or a word*
// prefix (star=true) that must occur at byte offset `off` from the phrase's first slot.
// Byte offsets (not token indices) match classic fulltext's ngram phrase JOIN, so a
// redundant-ngram-removed CJK phrase (with gaps between kept trigrams) and a prefix tail
// both verify correctly against the doc's byte-position postings.
type phraseSlot struct {
	term string
	star bool
	off  int32
}

// matchPhrase collects the ordered hits for callers that need a hit slice.
func (s *Segment) matchPhrase(slots []phraseSlot) []docTf {
	hits, _ := s.matchPhraseUntil(slots, nil)
	return hits
}

func (s *Segment) matchPhraseUntil(slots []phraseSlot, stop func() bool) ([]docTf, bool) {
	if stop != nil && stop() {
		return nil, false
	}
	var hits []docTf
	s.visitPhraseUntil(slots, stop, func(ord int64, tf int) {
		hits = append(hits, docTf{ord, tf})
	})
	if stop != nil && stop() {
		return nil, false
	}
	return hits, true
}

// phraseCursor walks exact postings in document order. Loaded terms keep one
// directory entry and one decoded doc-ID block. A caller can cache a decoded
// position list on the cursor or lend it a buffer for a single verification.
type phraseCursor struct {
	trace       *queryTrace
	tp          *termPostings
	loaded      *loadedPhraseCursor
	buf         *phraseBuf
	df          int
	idx         int
	curDocBlk   int
	blen        int
	off         int32
	curPosBlk   int
	nextPosSlot int
	posBlock    []byte // start of the opened block, for a defensive same-block rewind
	posData     []byte // unread bytes starting at nextPosSlot
	posBuf      *phrasePositionBuf
	curPosIdx   int
	curPos      []int32
}

// Keep encoded directory state with the loaded cursor allocation so build-side
// searches only allocate the common cursor.
type loadedPhraseCursor struct {
	cursor    phraseCursor
	directory termDirectoryReader
	block     termDirectoryBlock
	dirIndex  int
	docLimit  int64
	maxDocLen int
}

// validatedPhraseDirectory checks every encoded entry before either counting
// its document frequency or emitting hits. The reader copy avoids retaining
// a directory of decoded block offsets.
func (s *Segment) validatedPhraseDirectory(term string) (termDirectoryReader, bool) {
	off, found, err := s.dict.get(term)
	if err != nil || !found {
		return termDirectoryReader{}, false
	}
	return s.validatedPhraseDirectoryAt(off)
}

func (s *Segment) validatedPhraseDirectoryAt(off uint64) (termDirectoryReader, bool) {
	if off >= uint64(len(s.ranking)) {
		return termDirectoryReader{}, false
	}
	directory, ok := s.readTermDirectory(int(off))
	if !ok {
		return termDirectoryReader{}, false
	}
	validation := directory
	for range directory.blockCount {
		if _, ok := validation.next(); !ok {
			return termDirectoryReader{}, false
		}
	}
	return directory, true
}

func (s *Segment) newPhraseCursor(term string) *phraseCursor {
	return s.newPhraseCursorIn(term, nil)
}

// newPhraseCursorIn is newPhraseCursor using dst (when non-nil) as the cursor's
// storage instead of allocating it.
func (s *Segment) newPhraseCursorIn(term string, dst *loadedPhraseCursor) *phraseCursor {
	var c *phraseCursor
	if s.dict == nil {
		tp := s.terms[term]
		if tp == nil {
			return nil
		}
		if dst != nil {
			dst.cursor = phraseCursor{tp: tp, df: tp.df()}
			c = &dst.cursor
		} else {
			c = &phraseCursor{tp: tp, df: tp.df()}
		}
	} else {
		directory, ok := s.validatedPhraseDirectory(term)
		if !ok {
			return nil
		}
		loaded := dst
		if loaded == nil {
			loaded = new(loadedPhraseCursor)
		}
		maxDocLen := s.maxDocLen
		if maxDocLen == 0 && len(s.docLen) != 0 {
			maxDocLen = s.maxDocLenOrScan()
		}
		*loaded = loadedPhraseCursor{directory: directory, dirIndex: -1, docLimit: s.N, maxDocLen: int(maxDocLen)}
		c = &loaded.cursor
		c.loaded, c.df = loaded, directory.df
	}
	c.trace = s.trace
	c.buf, c.curDocBlk, c.curPosBlk = getPhraseBuf(), -1, -1
	c.curPosIdx = -1
	return c
}

func (c *phraseCursor) atEnd() bool { return c.idx >= c.df }

func (c *loadedPhraseCursor) seekDirectory(b int) {
	for c.dirIndex < b {
		// The entire directory was validated before the cursor was returned.
		c.block, _ = c.directory.next()
		c.dirIndex++
	}
}

func (c *phraseCursor) lastDoc(b int) int64 {
	if c.loaded == nil {
		return c.tp.blockLastDoc[b]
	}
	c.loaded.seekDirectory(b)
	return c.loaded.block.lastDoc
}

func (c *phraseCursor) blockLen(b int) int {
	return min(BlockSize, c.df-b*BlockSize)
}

// ensureDocBlock leaves positions compressed until the phrase needs them.
func (c *phraseCursor) ensureDocBlock(b int) {
	if b == c.curDocBlk {
		return
	}
	if c.loaded == nil {
		c.blen = c.tp.fillBlockDocs(b, c.buf.docs[:])
	} else {
		c.loaded.seekDirectory(b)
		block := &c.loaded.block
		c.blen = decodeBlockDocs(block.docs, block.prevDoc, c.buf.docs[:c.blockLen(b)])
	}
	c.trace.visit(c.blen, b-c.curDocBlk-1)
	c.curDocBlk = b
}

func (c *phraseCursor) doc() int64 {
	if c.atEnd() {
		return math.MaxInt64
	}
	c.ensureDocBlock(c.idx / BlockSize)
	i := c.idx % BlockSize
	doc := c.buf.docs[i]
	if c.loaded != nil && (i >= c.blen || doc < 0 || doc >= c.loaded.docLimit) {
		return math.MaxInt64
	}
	return doc
}

// positions returns a read-only list valid until this cursor decodes another
// document or releases its buffer.
func (c *phraseCursor) positions() []int32 {
	if c.idx != c.curPosIdx {
		c.curPos = c.positionsInto(&c.posBuf)
		c.curPosIdx = c.idx
	}
	return c.curPos
}

// positionsInto decodes the current document into caller-owned storage. It
// keeps the encoded position stream forward across documents on this cursor.
func (c *phraseCursor) positionsInto(buf **phrasePositionBuf) []int32 {
	if c.loaded == nil && c.tp.positions != nil {
		return c.tp.positions[c.idx]
	}
	if c.loaded == nil && c.tp.posRaw == nil {
		return nil
	}
	b, slot := c.idx/BlockSize, c.idx%BlockSize
	if b != c.curPosBlk {
		if c.loaded == nil {
			c.posBlock = c.tp.posRaw[c.tp.blockPosOff[b]:c.tp.blockPosOff[b+1]]
		} else {
			c.loaded.seekDirectory(b)
			c.posBlock = c.loaded.block.positions
		}
		c.curPosBlk, c.nextPosSlot, c.posData = b, 0, c.posBlock
	} else if slot < c.nextPosSlot {
		c.nextPosSlot, c.posData = 0, c.posBlock
	}
	for c.nextPosSlot < slot {
		if singleByteDocPosition(c.posData) {
			c.posData = c.posData[2:]
		} else {
			c.posData = skipDocPositions(c.posData)
		}
		c.nextPosSlot++
	}
	if *buf == nil {
		*buf = phrasePositionPool.Get().(*phrasePositionBuf)
	}
	maxTokens := math.MaxInt
	if c.loaded != nil {
		maxTokens = c.loaded.maxDocLen
	}
	before := len(c.posData)
	scratch := *buf
	if cap(scratch.pos) != 0 && maxTokens > 0 && singleByteDocPosition(c.posData) {
		scratch.pos = scratch.pos[:1]
		scratch.pos[0] = int32(c.posData[1])
		c.posData = c.posData[2:]
	} else {
		scratch.pos, c.posData = decodeDocPositionsBounded(c.posData, scratch.pos, maxTokens)
	}
	c.trace.decoded(before - len(c.posData))
	c.nextPosSlot = slot + 1
	return scratch.pos
}

// skipTo advances to the first document at or after target. Only a block
// that can contain target needs its document IDs decoded.
func (c *phraseCursor) skipTo(target int64) {
	initialBlock := c.idx / BlockSize
	var blockCount int
	if c.loaded == nil {
		blockCount = c.tp.nblk()
	} else {
		blockCount = c.loaded.directory.blockCount
	}
	for b := initialBlock; b < blockCount; b++ {
		if c.lastDoc(b) < target {
			continue
		}
		c.ensureDocBlock(b)
		lo, hi := 0, c.blen
		if b == initialBlock {
			lo = c.idx % BlockSize
		}
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if c.buf.docs[mid] < target {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < c.blen {
			c.idx = b*BlockSize + lo
			return
		}
	}
	c.trace.visit(0, blockCount-c.curDocBlk-1)
	c.idx = c.df
}

func exactPhraseSlots(slots []phraseSlot) bool {
	for _, slot := range slots {
		if slot.star {
			return false
		}
	}
	return len(slots) > 0
}

func isLonePrefixPhrase(slots []phraseSlot) bool {
	return len(slots) == 1 && slots[0].star
}

// phraseDocCursor walks one exact or prefix slot in ascending document order.
type phraseDocCursor interface {
	currentDoc() int64
	skipTo(int64)
	advance()
	positions() []int32
}

type phraseCursorSlot struct {
	phraseDocCursor
	slot  phraseSlot
	df    int
	order int
}

func (c *phraseCursor) currentDoc() int64 {
	for !c.atEnd() {
		if doc := c.doc(); doc != math.MaxInt64 {
			return doc
		}
		c.advance()
	}
	return math.MaxInt64
}

func (c *phraseCursor) advance() { c.idx++ }

// visitPhrase reports hits in ordinal order without retaining a hit list.
func (s *Segment) visitPhrase(slots []phraseSlot, visit func(int64, int)) {
	s.visitPhraseUntil(slots, nil, visit)
}

// visitPhraseUntil is visitPhrase that ends the walk once stop (when non-nil) returns
// true, checked before each document the walk considers.
func (s *Segment) visitPhraseUntil(slots []phraseSlot, stop func() bool, visit func(int64, int)) {
	if len(slots) == 0 {
		return
	}
	if len(slots) == 1 && !slots[0].star && s.dict == nil {
		p := s.terms[slots[0].term]
		if p == nil {
			return
		}
		if p.posRaw == nil && p.docIDs != nil {
			for i, ord := range p.docIDs {
				if stop != nil && stop() {
					return
				}
				tf := 0
				if p.positions != nil {
					tf = len(p.positions[i])
				}
				visit(ord, tf)
			}
			return
		}
	}

	ws := phraseWalkPool.Get().(*phraseWalkScratch)
	if len(ws.cursors) < len(slots) {
		ws.cursors = make([]phraseCursorSlot, len(slots))
		ws.loaded = make([]loadedPhraseCursor, len(slots))
	}
	cursors := ws.cursors[:len(slots)]
	var exactScratch [4]*phraseCursor
	exact := exactScratch[:0]
	defer func() {
		releasePhraseCursors(exact)
		// drop references into segment bytes before the scratch is reused
		clear(ws.cursors)
		clear(ws.loaded)
		phraseWalkPool.Put(ws)
	}()
	uncertainAnchor := false
	for i, sl := range slots {
		if stop != nil && stop() {
			return
		}
		if sl.star {
			c := s.newPrefixSlotCursorUntil(sl.term, stop)
			if stop != nil && stop() {
				return
			}
			if c.wide {
				wide := s.newWidePrefixCursorUntil(sl.term, c.terms, stop)
				if wide.df == 0 || (stop != nil && stop()) {
					return
				}
				cursors[i] = phraseCursorSlot{wide, sl, wide.df, i}
				continue
			}
			if len(c.subs) == 0 {
				return
			}
			cursors[i] = phraseCursorSlot{c, sl, c.df, i}
			uncertainAnchor = uncertainAnchor || len(c.subs) > 1
			continue
		}
		c := s.newPhraseCursorIn(sl.term, &ws.loaded[i])
		if c == nil {
			return
		}
		exact = append(exact, c)
		cursors[i] = phraseCursorSlot{c, sl, c.df, i}
	}
	s.visitPhraseCursors(cursors, uncertainAnchor, stop, visit)
}

// phraseWalkScratch is one phrase walk's cursor storage, reused across walks.
type phraseWalkScratch struct {
	cursors []phraseCursorSlot
	loaded  []loadedPhraseCursor
}

var phraseWalkPool = sync.Pool{New: func() any { return new(phraseWalkScratch) }}

func (s *Segment) visitPhraseCursors(cursors []phraseCursorSlot, uncertainAnchor bool, stop func() bool, visit func(int64, int)) {
	// Keep query order on ties: the anchor's duplicates contribute to tf.
	slices.SortStableFunc(cursors, func(a, b phraseCursorSlot) int { return a.df - b.df })
	rc := cursors[0]
	if len(cursors) == 1 {
		for d := rc.currentDoc(); d != math.MaxInt64; d = rc.currentDoc() {
			if stop != nil && stop() {
				return
			}
			tf := 1 // a lone prefix slot is presence-only
			if !rc.slot.star {
				tf = len(rc.positions())
			}
			visit(d, tf)
			rc.advance()
		}
		return
	}

	var scratch [4]phrasePositionProbe
	probes := scratch[:min(len(cursors)-1, len(scratch))]
	if len(cursors)-1 > len(scratch) {
		probes = make([]phrasePositionProbe, len(cursors)-1)
	}
	positionAnchor := 0
nextDoc:
	for d := rc.currentDoc(); d != math.MaxInt64; d = rc.currentDoc() {
		if stop != nil && stop() {
			return
		}
		for _, c := range cursors[1:] {
			c.skipTo(d)
			pd := c.currentDoc()
			if pd == math.MaxInt64 {
				return
			}
			if pd != d {
				if pd > d {
					rc.skipTo(pd)
				} else {
					// A corrupt exact posting can lose monotonicity.
					rc.advance()
				}
				continue nextDoc
			}
		}
		tf := countAlignedPhrase(cursors, positionAnchor, probes)
		if tf > 0 {
			// With unique positions every anchor gives the same TF. Duplicate
			// positions can make TF depend on the legacy (true-DF) anchor.
			if uncertainAnchor && hasDuplicatePhrasePositions(rc.positions(), probes) {
				uncertainAnchor = false
				positionAnchor = s.phrasePositionAnchor(cursors, stop)
				if positionAnchor != 0 {
					tf = countAlignedPhrase(cursors, positionAnchor, probes)
				}
			}
			visit(d, tf)
		}
		rc.advance()
	}
}

func countAlignedPhrase(cursors []phraseCursorSlot, anchor int, probes []phrasePositionProbe) int {
	j := 0
	for i, c := range cursors {
		if i != anchor {
			probes[j] = phrasePositionProbe{cursor: c.phraseDocCursor, off: c.slot.off}
			j++
		}
	}
	c := cursors[anchor]
	return countPhrasePositions(c.positions(), c.slot.off, probes)
}

func hasDuplicatePhrasePositions(anchor []int32, probes []phrasePositionProbe) bool {
	if hasDuplicatePositions(anchor) {
		return true
	}
	for i := range probes {
		if hasDuplicatePositions(probes[i].positions) {
			return true
		}
	}
	return false
}

func hasDuplicatePositions(positions []int32) bool {
	for i := 1; i < len(positions); i++ {
		if positions[i] == positions[i-1] {
			return true
		}
	}
	return false
}

// phrasePositionAnchor recovers the materializing evaluator's anchor for the
// unusual case of duplicate positions and uncertain prefix union cardinality.
// The document intersection still runs in estimated-DF order.
func (s *Segment) phrasePositionAnchor(cursors []phraseCursorSlot, stop func() bool) int {
	best, bestDF := 0, math.MaxInt
	for i, c := range cursors {
		df := c.df
		if _, narrow := c.phraseDocCursor.(*prefixSlotCursor); narrow {
			prefix := s.newPrefixSlotCursorUntil(c.slot.term, stop)
			df = 0
			for prefix.currentDoc() != math.MaxInt64 {
				if stop != nil && stop() {
					return 0
				}
				df++
				prefix.advance()
			}
		}
		if df < bestDF || (df == bestDF && c.order < cursors[best].order) {
			best, bestDF = i, df
		}
	}
	return best
}

// A probe either starts with materialized positions or reads its cursor's
// positions on the first surviving candidate. It is reset for each document.
type phrasePositionProbe struct {
	positions []int32
	cursor    interface{ positions() []int32 }
	scratch   **phrasePositionBuf
	off       int32
	next      int
	prev      int32
}

func (p *phrasePositionProbe) load() []int32 {
	if p.cursor != nil {
		if p.scratch == nil {
			p.positions = p.cursor.positions()
		} else {
			// Only the exact DAAT iterator lends out its position buffers.
			p.positions = p.cursor.(*phraseCursor).positionsInto(p.scratch)
		}
		p.cursor = nil
	}
	return p.positions
}

func countPhrasePositions(anchor []int32, anchorOff int32, probes []phrasePositionProbe) int {
	if len(anchor) == 0 {
		return 0
	}
	if len(probes) == 1 {
		return countPhrasePair(anchor, anchorOff, probes[0].load(), probes[0].off)
	}

	count := 0
candidate:
	for _, pr := range anchor {
		start := pr - anchorOff
		for i := range probes {
			p := &probes[i]
			pos := p.load()
			target := start + p.off
			if target < p.prev {
				p.next = 0 // the int32 offset wrapped
			}
			p.prev = target
			p.next = advancePhrasePosition(pos, p.next, target)
			if p.next == len(pos) || pos[p.next] != target {
				continue candidate
			}
		}
		count++
	}
	return count
}

func countPhrasePair(anchor []int32, anchorOff int32, probe []int32, probeOff int32) int {
	if len(probe) == 0 {
		return 0
	}
	next, count := 0, 0
	prev := int32(math.MinInt32)
	for _, pr := range anchor {
		target := pr - anchorOff + probeOff
		if target < prev {
			// An out-of-order anchor or an int32 wrap can make the probe
			// match again even after it reached the end.
			next = 0
		}
		prev = target
		if next == len(probe) {
			continue
		}
		next = advancePhrasePosition(probe, next, target)
		if next < len(probe) && probe[next] == target {
			// Leave the probe on the match so each duplicate anchor counts.
			count++
		}
	}
	return count
}

// advancePhrasePosition is a lower bound from a monotone starting point. Walk
// nearby positions directly and gallop over larger gaps in skewed lists.
func advancePhrasePosition(pos []int32, next int, target int32) int {
	for range 4 {
		if next == len(pos) || pos[next] >= target {
			return next
		}
		next++
	}
	lo, hi := next, next
	for step := 1; hi < len(pos) && pos[hi] < target; step += min(step, len(pos)-step) {
		lo = hi + 1
		hi += min(step, len(pos)-hi)
	}
	for lo < hi {
		mid := lo + (hi-lo)/2
		if pos[mid] < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

type phraseCandidate struct {
	docLoc
	rawFactor float64
}

type phraseHeap []phraseCandidate

// popPhrase removes the root as heap.Pop does, without boxing it.
func popPhrase(h *phraseHeap) phraseCandidate {
	n := len(*h) - 1
	h.Swap(0, n)
	hit := (*h)[n]
	*h = (*h)[:n]
	if n > 0 {
		heap.Fix(h, 0)
	}
	return hit
}

func (h phraseHeap) Len() int           { return len(h) }
func (h phraseHeap) Less(i, j int) bool { return h[i].rawFactor < h[j].rawFactor }
func (h phraseHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *phraseHeap) Push(item any)     { *h = append(*h, item.(phraseCandidate)) }
func (h *phraseHeap) Pop() any {
	last := len(*h) - 1
	item := (*h)[last]
	*h = (*h)[:last]
	return item
}

// phraseTopK counts live phrase matches and lazily retains up to k candidates.
// The common IDF and positive clause weight can only preserve or collapse the
// raw factor order. If IDF is zero, all retained scores tie at zero.
type phraseTopK struct {
	k          int
	algo       ScoreAlgo
	avg        float64
	segmentAvg func() float64 // lazy local average for standalone BM25 searches
	df         int
	hits       phraseHeap
}

func (s *Segment) collectPhraseTopK(slots []phraseSlot, algo ScoreAlgo, k int, allow Membership) *phraseTopK {
	top := &phraseTopK{k: int(min(int64(k), s.N)), algo: algo, segmentAvg: s.avgDocLenOrMean}
	top.collect(s, 0, slots, nil, allow, top.offer)
	return top
}

func (t *phraseTopK) collect(seg *Segment, si int, slots []phraseSlot, isLive func(int64) bool, allow Membership, offer func(phraseCandidate)) {
	t.collectUntil(seg, si, slots, isLive, allow, nil, offer)
}

func (t *phraseTopK) collectUntil(seg *Segment, si int, slots []phraseSlot, isLive func(int64) bool, allow Membership, stop func() bool, offer func(phraseCandidate)) {
	seg.visitPhraseUntil(slots, stop, func(ord int64, tf int) {
		if isLive != nil && !isLive(ord) {
			return
		}
		t.df++ // WHERE membership does not change the corpus statistics.
		if t.k <= 0 || !allowed(allow, ord) {
			return
		}
		factor := float64(tf)
		if t.algo == BM25 {
			// A standalone loaded segment can need a docLen scan for the
			// average. Defer it until the first admissible BM25 match.
			if t.segmentAvg != nil {
				t.avg = t.segmentAvg()
				t.segmentAvg = nil
			}
			factor = bm25Factor(factor, seg.docLen[ord], t.avg)
		}
		offer(phraseCandidate{docLoc: docLoc{si: si, ord: ord}, rawFactor: factor})
	})
}

func (t *phraseTopK) offer(hit phraseCandidate) {
	// Keep the admission check inline for matches that cannot enter the heap.
	if len(t.hits) < t.k || hit.rawFactor > t.hits[0].rawFactor {
		t.insert(hit)
	}
}

func (t *phraseTopK) insert(hit phraseCandidate) {
	if len(t.hits) < t.k {
		// append and Fix rather than heap.Push, which boxes the candidate
		t.hits = append(t.hits, hit)
		heap.Fix(&t.hits, len(t.hits)-1)
	} else {
		t.hits[0] = hit
		heap.Fix(&t.hits, 0)
	}
}

func (t *phraseTopK) booleanResults(segments []*Segment, n int64, weight float32) []Result {
	return t.results(segments, n, func(idf2, factor float64) float32 {
		// Match evalBoolean's weighted contribution and addition to zero.
		return 0 + weight*float32(idf2*factor)
	})
}

func (t *phraseTopK) results(segments []*Segment, n int64, score func(idf2, factor float64) float32) []Result {
	if len(t.hits) == 0 {
		return nil
	}
	idf2 := idfSquared(n, t.df)
	return t.resultsForFactors(segments, func(factor float64) float32 { return score(idf2, factor) })
}

func (t *phraseTopK) resultsForFactors(segments []*Segment, score func(float64) float32) []Result {
	results := make([]Result, len(t.hits))
	for i := len(results) - 1; i >= 0; i-- {
		hit := popPhrase(&t.hits)
		seg := segments[hit.si]
		results[i] = Result{Pk: seg.pk(hit.ord), Score: score(hit.rawFactor), Include: seg.decodeInclude(hit.ord)}
	}
	return results
}

// idfSquared is MatrixOne's squared inverse document frequency: (log10(N/df))².
// df is clamped to the range [1, n].
//
// The upper clamp matters: df is summed over PHYSICAL postings (dead + live copies both
// counted, matching bm25's gdf), while n is the LIVE doc count, so heavy update churn on a
// small corpus can push df past n before a MERGE reclaims the dead copies. Without the clamp,
// df==n collapses idf to 0 and df>n squares a NEGATIVE log10(n/df) back into a POSITIVE impact
// — a non-monotonic idf that can rank a dirty base+tail differently from the identical corpus
// after compaction. Clamping keeps idf>=0 and monotonically non-increasing in df; a term that
// appears in (at least) every live doc correctly gets idf 0. n>=1 in every scoring path
// (globalN==0 / empty-segment queries short-circuit before this), so the clamp never divides
// by zero.
func idfSquared(n int64, df int) float64 {
	if df < 1 {
		df = 1
	}
	if n >= 1 && int64(df) > n {
		df = int(n)
	}
	idf := math.Log10(float64(n) / float64(df))
	return idf * idf
}

// scoreTerm scores one (tf, idf², doc) contribution under the active algorithm.
func (s *Segment) scoreTerm(algo ScoreAlgo, tf, idf2 float64, ord int64, avgDocLen float64) float32 {
	if algo == BM25 {
		return float32(idf2 * bm25Factor(tf, s.docLen[ord], avgDocLen))
	}
	return float32(tf * idf2) // TfIdf
}

// avgDocLenOrMean returns the segment's AvgDocLen, falling back to the
// single-segment mean when it is unset (a lone segment queried directly).
func (s *Segment) avgDocLenOrMean() float64 {
	if s.AvgDocLen != 0 {
		return s.AvgDocLen
	}
	return meanDocLen(s.docLen)
}

// bm25Factor is MatrixOne's BM25 tf component: tf·(k1+1)/(tf + k1·(1−b+b·dl/avgdl)).
func bm25Factor(tf float64, docLen int32, avgDocLen float64) float64 {
	norm := 1.0
	if avgDocLen > 0 {
		norm = 1.0 - bm25B + bm25B*float64(docLen)/avgDocLen
	}
	return tf * (bm25K1 + 1) / (tf + bm25K1*norm)
}

// meanDocLen is the single-segment average document length (Σ docLen / N). For a
// multi-segment index AvgDocLen is set at load across all segments (§4); this is
// the fallback when a lone segment is queried directly.
func meanDocLen(docLen []int32) float64 {
	if len(docLen) == 0 {
		return 0
	}
	var sum int64
	for _, d := range docLen {
		sum += int64(d)
	}
	return float64(sum) / float64(len(docLen))
}
