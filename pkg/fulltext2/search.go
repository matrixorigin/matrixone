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
	"math/bits"
	"slices"
	"sort"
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

// SearchPhrase runs an NL exact-phrase query: the terms (the tokenized query, in
// order) must occur as a CONTIGUOUS phrase in a document (MatrixOne NL semantics,
// §6). A single term degenerates to a plain term query. Returns up to k hits
// ordered by score desc (equal scores are order-unspecified).
func (s *Segment) SearchPhrase(slots []phraseSlot, algo ScoreAlgo, k int) []Result {
	if k <= 0 || s.N == 0 {
		return nil
	}
	if exactPhraseSlots(slots) {
		top := s.collectExactPhraseTopK(slots, algo, k, nil)
		// Preserve segment NL scoring: scoreTerm multiplies by IDF in
		// float64 before rounding the result to float32.
		return top.results([]*Segment{s}, s.N, func(idf2, factor float64) float32 {
			return float32(idf2 * factor)
		})
	}
	hits := s.matchPhrase(slots)
	if len(hits) == 0 {
		return nil
	}

	// idf uses the PHRASE document frequency (number of docs the phrase occurs
	// in), squared per MatrixOne. df <= N, so idf >= 0.
	idf2 := idfSquared(s.N, len(hits))
	avgDocLen := s.avgDocLenOrMean()

	results := make([]Result, len(hits))
	for i, h := range hits {
		results[i] = Result{
			Pk:      s.pk(h.ord),
			Score:   s.scoreTerm(algo, float64(h.tf), idf2, h.ord, avgDocLen),
			Include: s.decodeInclude(h.ord),
		}
	}

	// Order by score desc, ties by ascending ord (hits are already in ord order,
	// so a stable sort on score desc keeps the ord tiebreak).
	sort.SliceStable(results, func(a, b int) bool { return results[a].Score > results[b].Score })
	if len(results) > k {
		results = results[:k]
	}
	return results
}

// docTf is a document ord and the term/phrase occurrence count in it.
type docTf struct {
	ord int64
	tf  int
}

// matchPhrase returns the documents that contain terms as a CONTIGUOUS phrase,
// each with the phrase occurrence count, in ascending doc ord. Returns nil if
// terms is empty or any term is absent from the segment. Shared by SearchPhrase
// and the boolean phrase clause.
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

// matchPhrase verifies a positional phrase against the segment, returning per-doc phrase
// occurrence counts. The common shape — a multi-slot phrase of EXACT trigrams (every CJK
// query >= 3 chars decomposes to these) — runs the BLOCK-CURSOR conjunctive intersection
// (matchPhraseCursor): it advances a Block-Max cursor per slot in doc order, decoding one
// docID block + one position block at a time, so peak memory is O(nslots × BlockSize)
// regardless of corpus size. A single-slot phrase or one containing a star (prefix) slot
// — only 1-2 char CJK runs — takes the materialize fallback (which handles the presence-
// only prefix union).
func (s *Segment) matchPhrase(slots []phraseSlot) []docTf {
	if len(slots) < 2 {
		return s.matchPhraseFallback(slots)
	}
	for _, sl := range slots {
		if sl.star {
			return s.matchPhraseFallback(slots)
		}
	}
	return s.matchPhraseCursor(slots)
}

// matchPhraseFallback is the materialize-then-probe evaluator: it resolves each slot to
// doc-sorted postings, anchors on the rarest, and intersects their positions. It
// backs the single-slot and star-slot cases (a lone star slot is presence-only via a
// doc-ord bitset). No per-slot map, no re-sort (positions are stored ascending).
func (s *Segment) matchPhraseFallback(slots []phraseSlot) []docTf {
	if len(slots) == 0 {
		return nil
	}
	// Resolve each slot to its doc-sorted postings (docs[i] parallel to pos[i]). A lone
	// star slot skips positions (presence-only); a resolved slot no doc satisfies ⇒ nil.
	single := len(slots) == 1
	docsOf := make([][]int64, len(slots))
	posOf := make([][][]int32, len(slots))
	rare := 0
	for i, sl := range slots {
		d, p, ok := s.slotPostings(sl, single)
		if !ok {
			return nil
		}
		docsOf[i], posOf[i] = d, p
		if len(d) < len(docsOf[rare]) {
			rare = i
		}
	}

	// Single slot: every doc containing it is a hit; tf = its occurrence count (1 for a
	// presence-only star slot).
	if single {
		hits := make([]docTf, 0, len(docsOf[0]))
		for di, ord := range docsOf[0] {
			tf := 1
			if posOf[0] != nil {
				tf = len(posOf[0][di])
			}
			hits = append(hits, docTf{ord, tf})
		}
		return hits
	}

	// Multi-slot: find each rare-slot doc in the other postings, then intersect positions.
	var hits []docTf
	probes := make([]phrasePositionProbe, len(slots)-1)
	for ri, ord := range docsOf[rare] {
		present := true
		probe := 0
		for j := range slots {
			if j == rare {
				continue
			}
			k := sortedIndexInt64(docsOf[j], ord)
			if k < 0 {
				present = false
				break
			}
			probes[probe] = phrasePositionProbe{positions: posOf[j][k], off: slots[j].off}
			probe++
		}
		if !present {
			continue
		}
		if cnt := countPhrasePositions(posOf[rare][ri], slots[rare].off, probes); cnt > 0 {
			hits = append(hits, docTf{ord, cnt})
		}
	}
	return hits
}

// slotPostings resolves one phrase slot to doc-sorted postings (docs parallel to pos).
// An exact slot reuses the term's stored, already-ascending positions directly (no copy,
// no re-sort). A star slot streams its prefix: a LONE star slot (single-slot phrase) is
// presence-only — it unions just the doc IDs (pos==nil) so a hot 2-char prefix cannot
// materialize millions of positions; an embedded star slot (rare) merges positions.
func (s *Segment) slotPostings(sl phraseSlot, single bool) ([]int64, [][]int32, bool) {
	if !sl.star {
		pl, ok := s.lookup(sl.term)
		if !ok {
			return nil, nil, false
		}
		return pl.materializeDocIDs(), pl.materializePositions(), true
	}
	if single {
		docs, err := s.unionDocIDs(sl.term)
		return docs, nil, err == nil && len(docs) != 0
	}
	docs, pos, err := s.mergeStarPostings(sl.term)
	return docs, pos, err == nil && len(docs) != 0
}

// unionDocIDs returns the ascending union of the doc IDs of a prefix's terms — no
// positions (the presence-only path for a lone prefix slot). It unions into a doc-ord
// BITSET rather than a map: a hot 2-char prefix (e.g. 中文*) expands to many trigrams
// covering most of the corpus, and a growing map[int64]struct{} rehashed itself to death
// (the dominant cost once matchPhrase's own map was removed). A bitset is O(N/8) with no
// per-doc allocation or rehash, and the bit walk yields docs already ascending.
func (s *Segment) unionDocIDs(prefix string) ([]int64, error) {
	if s.N == 0 {
		return nil, nil
	}
	var bset []uint64
	any := false
	err := s.forEachPrefixPosting(prefix, func(_ string, pl *termPostings) {
		if bset == nil {
			bset = make([]uint64, (s.N+63)/64)
		}
		for _, ord := range pl.materializeDocIDs() {
			bset[ord>>6] |= uint64(1) << (uint64(ord) & 63)
			any = true
		}
	})
	if err != nil {
		return nil, err
	}
	if !any {
		return nil, nil
	}
	docs := make([]int64, 0, 256)
	for w, word := range bset {
		base := int64(w) << 6
		for word != 0 {
			docs = append(docs, base+int64(bits.TrailingZeros64(word)))
			word &= word - 1
		}
	}
	return docs, nil
}

// mergeStarPostings merges the doc-sorted postings of a prefix expansion into one
// (docs, positions) with per-doc positions sorted (they come from different terms). This
// is the embedded-prefix fallback (a 1-2 char CJK run inside a longer phrase).
// It can be expensive for a dense prefix; a separate change must address that
// without altering this path's positional semantics.
func (s *Segment) mergeStarPostings(prefix string) ([]int64, [][]int32, error) {
	m := make(map[int64][]int32)
	err := s.forEachPrefixPosting(prefix, func(_ string, pl *termPostings) {
		docs := pl.materializeDocIDs()
		pos := pl.materializePositions()
		for di, ord := range docs {
			m[ord] = append(m[ord], pos[di]...)
		}
	})
	if err != nil {
		return nil, nil, err
	}
	if len(m) == 0 {
		return nil, nil, nil
	}
	docs := make([]int64, 0, len(m))
	for ord := range m {
		docs = append(docs, ord)
	}
	slices.Sort(docs)
	pos := make([][]int32, len(docs))
	for i, ord := range docs {
		p := m[ord]
		slices.Sort(p)
		pos[i] = p
	}
	return docs, pos, nil
}

// sortedIndexInt64 returns the index of v in the ascending slice a, or -1 if absent.
func sortedIndexInt64(a []int64, v int64) int {
	i := sort.Search(len(a), func(i int) bool { return a[i] >= v })
	if i < len(a) && a[i] == v {
		return i
	}
	return -1
}

// phraseCursor walks exact postings in document order. Loaded terms keep one
// directory entry and one decoded doc-ID block. A caller can cache a decoded
// position list on the cursor or lend it a buffer for a single verification.
type phraseCursor struct {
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
}

// validatedPhraseDirectory checks every encoded entry before either counting
// its document frequency or emitting hits. The reader copy avoids retaining
// a directory of decoded block offsets.
func (s *Segment) validatedPhraseDirectory(term string) (termDirectoryReader, bool) {
	off, found, err := s.dict.get(term)
	if err != nil || !found || off >= uint64(len(s.ranking)) {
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
	var c *phraseCursor
	if s.dict == nil {
		tp := s.terms[term]
		if tp == nil {
			return nil
		}
		c = &phraseCursor{tp: tp, df: tp.df()}
	} else {
		directory, ok := s.validatedPhraseDirectory(term)
		if !ok {
			return nil
		}
		loaded := &loadedPhraseCursor{directory: directory, dirIndex: -1, docLimit: s.N}
		c = &loaded.cursor
		c.loaded, c.df = loaded, directory.df
	}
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
		c.posData = skipDocPositions(c.posData)
		c.nextPosSlot++
	}
	if *buf == nil {
		*buf = phrasePositionPool.Get().(*phrasePositionBuf)
	}
	(*buf).pos, c.posData = decodeDocPositions(c.posData, (*buf).pos)
	c.nextPosSlot = slot + 1
	return (*buf).pos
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
	c.idx = c.df
}

// matchPhraseCursor runs the block-cursor conjunctive phrase intersection over EXACT
// slots: it drives the rarest slot in doc order and, for each of its docs, skips the
// other cursors to that doc (block-skipping non-overlapping regions) and verifies byte-
// position adjacency. Each cursor holds one doc-ID block and at most one
// document's decoded positions.
func (s *Segment) matchPhraseCursor(slots []phraseSlot) []docTf {
	var hits []docTf
	s.visitExactPhrase(slots, func(ord int64, tf int) {
		hits = append(hits, docTf{ord, tf})
	})
	return hits
}

func exactPhraseSlots(slots []phraseSlot) bool {
	for _, slot := range slots {
		if slot.star {
			return false
		}
	}
	return len(slots) > 0
}

// visitExactPhrase reports hits in ordinal order without retaining a hit list.
func (s *Segment) visitExactPhrase(slots []phraseSlot, visit func(int64, int)) {
	if len(slots) == 0 {
		return
	}
	if len(slots) == 1 && s.dict == nil {
		p := s.terms[slots[0].term]
		if p == nil {
			return
		}
		if p.posRaw == nil {
			for i, ord := range p.docIDs {
				tf := 0
				if p.positions != nil {
					tf = len(p.positions[i])
				}
				visit(ord, tf)
			}
			return
		}
	}
	cursors := make([]*phraseCursor, len(slots))
	defer releasePhraseCursors(cursors)
	for i, sl := range slots {
		c := s.newPhraseCursor(sl.term)
		if c == nil {
			return
		}
		c.off = sl.off
		cursors[i] = c
	}
	visitPhraseCursors(cursors, visit)
}

func visitPhraseCursors(cursors []*phraseCursor, visit func(int64, int)) {
	// Keep query order on ties: the anchor's duplicates contribute to tf.
	slices.SortStableFunc(cursors, func(a, b *phraseCursor) int { return a.df - b.df })
	rc := cursors[0]
	var scratch [4]phrasePositionProbe
	probes := scratch[:min(len(cursors)-1, len(scratch))]
	if len(cursors)-1 > len(scratch) {
		probes = make([]phrasePositionProbe, len(cursors)-1)
	}
nextDoc:
	for !rc.atEnd() {
		d := rc.doc()
		if d == math.MaxInt64 {
			rc.idx++
			continue
		}
		if len(cursors) == 1 {
			visit(d, len(rc.positions()))
			rc.idx++
			continue
		}
		for j, c := range cursors[1:] {
			c.skipTo(d)
			if c.atEnd() {
				return
			}
			pd := c.doc()
			if pd != d {
				if pd > d && pd != math.MaxInt64 {
					rc.skipTo(pd)
				} else {
					// A malformed doc entry is not a valid seek target.
					rc.idx++
				}
				continue nextDoc
			}
			probes[j] = phrasePositionProbe{cursor: c, off: c.off}
		}
		if cnt := countPhrasePositions(rc.positions(), rc.off, probes); cnt > 0 {
			visit(d, cnt)
		}
		rc.idx++
	}
}

// A probe either starts with materialized positions or reads its cursor's
// positions on the first surviving candidate. It is reset for each document.
type phrasePositionProbe struct {
	positions []int32
	cursor    *phraseCursor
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
			p.positions = p.cursor.positionsInto(p.scratch)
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

type exactPhraseCandidate struct {
	docLoc
	rawFactor float64
}

type exactPhraseHeap []exactPhraseCandidate

func (h exactPhraseHeap) Len() int           { return len(h) }
func (h exactPhraseHeap) Less(i, j int) bool { return h[i].rawFactor < h[j].rawFactor }
func (h exactPhraseHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *exactPhraseHeap) Push(item any)     { *h = append(*h, item.(exactPhraseCandidate)) }
func (h *exactPhraseHeap) Pop() any {
	last := len(*h) - 1
	item := (*h)[last]
	*h = (*h)[:last]
	return item
}

// exactPhraseTopK counts live phrase matches and lazily retains up to k candidates.
// The common IDF and positive clause weight can only preserve or collapse the
// raw factor order. If IDF is zero, all retained scores tie at zero.
type exactPhraseTopK struct {
	k          int
	algo       ScoreAlgo
	avg        float64
	segmentAvg func() float64 // lazy local average for standalone BM25 searches
	df         int
	hits       exactPhraseHeap
}

func (s *Segment) collectExactPhraseTopK(slots []phraseSlot, algo ScoreAlgo, k int, allow Membership) *exactPhraseTopK {
	top := &exactPhraseTopK{k: min(k, int(s.N)), algo: algo, segmentAvg: s.avgDocLenOrMean}
	top.collect(s, 0, slots, nil, allow, top.offer)
	return top
}

func (t *exactPhraseTopK) collect(seg *Segment, si int, slots []phraseSlot, isLive func(int64) bool, allow Membership, offer func(exactPhraseCandidate)) {
	seg.visitExactPhrase(slots, func(ord int64, tf int) {
		if isLive != nil && !isLive(ord) {
			return
		}
		t.df++ // WHERE membership does not change the corpus statistics.
		if !allowed(allow, ord) {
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
		offer(exactPhraseCandidate{docLoc: docLoc{si: si, ord: ord}, rawFactor: factor})
	})
}

func (t *exactPhraseTopK) offer(hit exactPhraseCandidate) {
	// Keep the admission check inline for matches that cannot enter the heap.
	if len(t.hits) < t.k || hit.rawFactor > t.hits[0].rawFactor {
		t.insert(hit)
	}
}

func (t *exactPhraseTopK) insert(hit exactPhraseCandidate) {
	if len(t.hits) < t.k {
		heap.Push(&t.hits, hit)
	} else {
		t.hits[0] = hit
		heap.Fix(&t.hits, 0)
	}
}

func (t *exactPhraseTopK) booleanResults(segments []*Segment, n int64, weight float32) []Result {
	return t.results(segments, n, func(idf2, factor float64) float32 {
		// Match evalBoolean's weighted contribution and addition to zero.
		return 0 + weight*float32(idf2*factor)
	})
}

func (t *exactPhraseTopK) results(segments []*Segment, n int64, score func(idf2, factor float64) float32) []Result {
	if len(t.hits) == 0 {
		return nil
	}
	idf2 := idfSquared(n, t.df)
	results := make([]Result, len(t.hits))
	for i := len(results) - 1; i >= 0; i-- {
		hit := heap.Pop(&t.hits).(exactPhraseCandidate)
		seg := segments[hit.si]
		results[i] = Result{Pk: seg.pk(hit.ord), Score: score(idf2, hit.rawFactor), Include: seg.decodeInclude(hit.ord)}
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
