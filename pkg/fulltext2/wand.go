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
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// WAND (Weak-AND, Broder et al. 2003) disjunctive top-k for a pure OR of single
// terms. Each term posting iterator carries a max-impact upper bound (its
// largest possible weighted contribution); the algorithm keeps a top-k min-heap
// whose smallest score is the threshold θ, and skips any document whose summed
// upper bounds cannot reach θ — so most low-scoring documents are never scored.
//
// The result is the SAME top-k the full scan produces — the same set of documents
// and the same score for each; WAND only avoids work. It layers Block-Max WAND
// (Ding & Suel 2011) on top of classic term-level WAND: besides each term's
// whole-list max-impact, the per-block bounds (blockMaxTf/blockMinDocLn over
// BlockSize-doc blocks, derived by deriveTermStats) give a tighter score UB for the
// block covering the pivot, so a whole block region whose summed block-UB can't
// reach θ is skipped without scoring any doc in it. Block-skip only removes docs
// whose score UB is ≤ θ — which the `score > θ` insertion rule would reject anyway.
//
// Tie caveat: the ORDER of documents that share an equal score is unspecified (like
// bm25, which documents "ties arbitrary"). WAND sums a doc's term contributions in
// cursor order and the full scan in clause-map order, so the two can differ in the
// last float ULP and sort exactly-tied docs differently; and at the k-th boundary a
// tie may include one arbitrary member over another. The top-k SET (above the
// boundary) and the score multiset are identical either way.

// termSource is one term's postings on one segment for the ranking cursors: a
// posting list held in memory (build-side), or a loaded segment's validated encoded
// directory, read in place without allocating per-block metadata.
type termSource struct {
	trace     *queryTrace
	tp        *termPostings       // in-memory postings; nil when dir is used
	dir       termDirectoryReader // loaded: positioned at block 0, every entry validated
	df        int
	maxTf     uint8
	minDocLen int32
	docLimit  int64 // segment document count for block ordinal bounds checking
}

func (s *Segment) sourceOf(tp *termPostings) termSource {
	return termSource{trace: s.trace, tp: tp, df: tp.df(), maxTf: tp.maxTf, minDocLen: tp.minDocLen}
}

// lookupSource resolves a term with at least one posting. A loaded entry is used
// only after its whole directory passes validation, as LookupLoaded requires.
func (s *Segment) lookupSource(term string) (termSource, bool) {
	if s.dict == nil {
		tp, ok := s.terms[term]
		if !ok || tp.df() == 0 {
			return termSource{}, false
		}
		return s.sourceOf(tp), true
	}
	dir, ok := s.validatedPhraseDirectory(term)
	if !ok || dir.df == 0 {
		return termSource{}, false
	}
	return termSource{
		trace:     s.trace,
		dir:       dir,
		df:        dir.df,
		maxTf:     dir.maxTf,
		minDocLen: dir.minDocLen,
		docLimit:  int64(s.numDocs()),
	}, true
}

// lookupRanking resolves a term for a ranking cursor. A loaded term of at most
// wandTableBlocks blocks is decoded, in the same pass that validates it, into the
// table of the pooled buffer it returns, so its cursor reads block metadata from
// arrays. Other terms return a nil buffer.
func (s *Segment) lookupRanking(term string) (termSource, *wandBuf, bool) {
	if s.dict == nil {
		src, ok := s.lookupSource(term)
		return src, nil, ok
	}
	off, found, err := s.dict.get(term)
	if err != nil || !found || off >= uint64(len(s.ranking)) {
		return termSource{}, nil, false
	}
	r, ok := s.readTermDirectory(int(off))
	if !ok || r.df == 0 {
		return termSource{}, nil, false
	}
	if r.blockCount <= wandTableBlocks {
		buf := getWandBuf()
		if !decodeTermEntryInto(r, &buf.table) {
			putWandBuf(buf)
			return termSource{}, nil, false
		}
		src := s.sourceOf(&buf.table)
		src.docLimit = int64(s.numDocs())
		return src, buf, true
	}
	dir, ok := s.validatedPhraseDirectoryAt(off)
	if !ok {
		return termSource{}, nil, false
	}
	return termSource{
		trace:     s.trace,
		dir:       dir,
		df:        dir.df,
		maxTf:     dir.maxTf,
		minDocLen: dir.minDocLen,
		docLimit:  int64(s.numDocs()),
	}, nil, true
}

// eachBlockChecked decodes the term's doc IDs and capped tfs one block at a time,
// returning an error if any block is truncated or yields an out-of-range ordinal.
func (src termSource) eachBlockChecked(docs []int64, tfs []uint8, fn func(docs []int64, tfs []uint8) bool) error {
	if src.tp != nil {
		for b := range src.tp.nblk() {
			want := src.tp.blockLen(b)
			n := src.tp.fillBlock(b, docs, tfs)
			if n != want {
				return moerr.NewInternalErrorNoCtxf("fulltext2: truncated posting block %d (decoded %d/%d docs)", b, n, want)
			}
			if src.docLimit > 0 && n > 0 && (docs[0] < 0 || docs[n-1] >= src.docLimit) {
				return moerr.NewInternalErrorNoCtxf("fulltext2: posting block %d ordinal out of range [0,%d)", b, src.docLimit)
			}
			src.trace.visit(n, 0)
			if !fn(docs[:n], tfs[:n]) {
				return nil
			}
		}
		return nil
	}
	r := src.dir
	for b := range r.blockCount {
		block, ok := r.next()
		if !ok {
			return moerr.NewInternalErrorNoCtxf("fulltext2: truncated posting directory at block %d", b)
		}
		want := min(BlockSize, src.df-b*BlockSize)
		n := fillBlockData(block.docs, block.prevDoc, want, docs, tfs)
		if n != want {
			return moerr.NewInternalErrorNoCtxf("fulltext2: truncated posting block %d (decoded %d/%d docs)", b, n, want)
		}
		if src.docLimit > 0 && n > 0 && (docs[0] < 0 || docs[n-1] >= src.docLimit) {
			return moerr.NewInternalErrorNoCtxf("fulltext2: posting block %d ordinal out of range [0,%d)", b, src.docLimit)
		}
		src.trace.visit(n, 0)
		if !fn(docs[:n], tfs[:n]) {
			return nil
		}
	}
	return nil
}

// eachBlockDocsChecked decodes the term's doc IDs one block at a time,
// returning an error if any block is truncated or yields an out-of-range ordinal.
func (src termSource) eachBlockDocsChecked(buf []int64, fn func(docs []int64) bool) error {
	if src.tp != nil {
		for b := range src.tp.nblk() {
			want := src.tp.blockLen(b)
			n := src.tp.fillBlockDocs(b, buf)
			if n != want {
				return moerr.NewInternalErrorNoCtxf("fulltext2: truncated posting block %d (decoded %d/%d docs)", b, n, want)
			}
			if src.docLimit > 0 && n > 0 && (buf[0] < 0 || buf[n-1] >= src.docLimit) {
				return moerr.NewInternalErrorNoCtxf("fulltext2: posting block %d ordinal out of range [0,%d)", b, src.docLimit)
			}
			src.trace.visit(n, 0)
			if !fn(buf[:n]) {
				return nil
			}
		}
		return nil
	}
	r := src.dir
	for b := range r.blockCount {
		block, ok := r.next()
		if !ok {
			return moerr.NewInternalErrorNoCtxf("fulltext2: truncated posting directory at block %d", b)
		}
		want := min(BlockSize, src.df-b*BlockSize)
		n := decodeBlockDocs(block.docs, block.prevDoc, buf[:want])
		if n != want {
			return moerr.NewInternalErrorNoCtxf("fulltext2: truncated posting block %d (decoded %d/%d docs)", b, n, want)
		}
		if src.docLimit > 0 && n > 0 && (buf[0] < 0 || buf[n-1] >= src.docLimit) {
			return moerr.NewInternalErrorNoCtxf("fulltext2: posting block %d ordinal out of range [0,%d)", b, src.docLimit)
		}
		src.trace.visit(n, 0)
		if !fn(buf[:n]) {
			return nil
		}
	}
	return nil
}

// eachBlockDocs decodes the term's doc IDs one block at a time into buf (cap
// BlockSize) until fn returns false.
func (src termSource) eachBlockDocs(buf []int64, fn func(docs []int64) bool) {
	if src.tp != nil {
		for b := range src.tp.nblk() {
			n := src.tp.fillBlockDocs(b, buf)
			src.trace.visit(n, 0)
			if !fn(buf[:n]) {
				return
			}
		}
		return
	}
	r := src.dir
	for b := range r.blockCount {
		block, _ := r.next()
		n := decodeBlockDocs(block.docs, block.prevDoc, buf[:min(BlockSize, src.df-b*BlockSize)])
		src.trace.visit(n, 0)
		if !fn(buf[:n]) {
			return
		}
	}
}

// wandIter is a term's posting cursor for WAND. It decodes one block at a time into
// bDocs/bTfs (a pooled per-cursor buffer). The Block-Max bounds come from the
// in-memory posting list, or, on a loaded segment, from the encoded directory: one
// reader follows the decoded block and a second reads the metadata of the same or
// later blocks, so a bound never moves the decoded block. The cursor state is per
// query, so concurrent queries over the same shared segment never race.
type wandIter struct {
	// hot fields first: the WAND loop reads these per document
	tp        *termPostings // src.tp: in-memory or pooled-table postings; nil for a directory cursor
	idx       int
	cur       int64   // cached doc() for the current idx (math.MaxInt64 when exhausted)
	curBlk    int     // block index currently decoded into bDocs/bTfs (-1 = none)
	blen      int     // valid entries in bDocs/bTfs
	bDocs     []int64 // decoded docIDs of curBlk (cap BlockSize); backed by buf
	bTfs      []uint8 // decoded tfs of curBlk (cap BlockSize); backed by buf
	idf2      float64
	weight    float32
	maxImpact float32 // term-level upper bound of this term's weighted contribution
	df        int
	buf       *wandBuf // pooled backing for bDocs/bTfs; returned by releaseWandIters
	// directory cursor state (tp == nil)
	src       termSource
	dec, meta termDirectoryReader // positioned after decBlk / metaBlk
	decIdx    int                 // block index of decBlk (-1 = none)
	metaIdx   int                 // block index of metaBlk (-1 = none)
	decBlk    termDirectoryBlock
	metaBlk   termDirectoryBlock
	// sticky decode error: set on partial/corrupt block decode and checked at search boundaries
	err error
}

// newWandIterBuf creates one block-decoding posting cursor over src with the buffer
// src was resolved into, or a new one when b is nil. Scoring metadata is filled by
// the owning search path.
func newWandIterBuf(src termSource, b *wandBuf) *wandIter {
	it := new(wandIter)
	initWandIter(it, src, b)
	return it
}

// initWandIter sets up it as a cursor over src, as newWandIterBuf does.
func initWandIter(it *wandIter, src termSource, b *wandBuf) {
	if b == nil {
		b = getWandBuf()
	}
	*it = wandIter{
		tp:      src.tp,
		df:      src.df,
		src:     src,
		dec:     src.dir,
		meta:    src.dir,
		decIdx:  -1,
		metaIdx: -1,
		curBlk:  -1,
		bDocs:   b.docs,
		bTfs:    b.tfs,
		buf:     b,
	}
	it.refresh()
}

// segScratch is one worker's reusable per-segment state. A worker rebuilds its
// cursors and liveness filter for every segment it searches, and reuses this
// storage to do so without allocating.
type segScratch struct {
	iters []wandIter
	ptrs  []*wandIter
	live  livenessMembership
	// conjunctive intersection
	states          []conjunctiveTermState
	stateByTerm     map[string]int
	clauseTermState []int
	probeOrder      []int
}

// cursor returns the i-th reusable cursor of a segment needing n cursors. The
// backing array is sized before the first cursor of a segment is handed out, so
// earlier cursors never move.
func (w *segScratch) cursor(i, n int) *wandIter {
	if i == 0 && len(w.iters) < n {
		w.iters = make([]wandIter, n)
	}
	return &w.iters[i]
}

func (it *wandIter) atEnd() bool { return it.idx >= it.df }

func (it *wandIter) nblk() int {
	if it.tp != nil {
		return len(it.tp.blockLastDoc)
	}
	return it.src.dir.blockCount
}

func (it *wandIter) setCorrupt(err error) {
	if it.err == nil {
		it.err = err
	}
	it.idx = it.df
	it.cur = math.MaxInt64
}

// fill decodes block b into bDocs/bTfs. The cursor only moves forward, so the
// directory reader of a loaded term only moves forward too.
func (it *wandIter) fill(b int) {
	expected := min(BlockSize, it.df-b*BlockSize)
	if it.tp != nil {
		it.blen = it.tp.fillBlock(b, it.bDocs, it.bTfs)
		it.curBlk = b
	} else {
		it.fillDir(b)
	}
	it.src.trace.visit(it.blen, 0)
	if it.blen != expected {
		it.setCorrupt(moerr.NewInternalErrorNoCtxf("fulltext2: truncated posting block %d (decoded %d/%d docs)", b, it.blen, expected))
		return
	}
	if it.src.docLimit > 0 && it.blen > 0 && (it.bDocs[0] < 0 || it.bDocs[it.blen-1] >= it.src.docLimit) {
		it.setCorrupt(moerr.NewInternalErrorNoCtxf("fulltext2: posting block %d ordinal out of range [0,%d)", b, it.src.docLimit))
	}
}

// fillDir is fill for a directory cursor.
func (it *wandIter) fillDir(b int) {
	if b < it.decIdx {
		it.dec, it.decIdx = it.src.dir, -1
	}
	for it.decIdx < b {
		it.decBlk, _ = it.dec.next() // the whole directory was validated
		it.decIdx++
	}
	blen := min(BlockSize, it.df-b*BlockSize)
	it.blen = fillBlockData(it.decBlk.docs, it.decBlk.prevDoc, blen, it.bDocs, it.bTfs)
	it.curBlk = b
}

// metaAt returns block b's directory entry without moving the decoded block.
func (it *wandIter) metaAt(b int) *termDirectoryBlock {
	if b < it.metaIdx {
		if it.decIdx >= 0 && b >= it.decIdx {
			it.meta, it.metaIdx, it.metaBlk = it.dec, it.decIdx, it.decBlk
		} else {
			it.meta, it.metaIdx = it.src.dir, -1
		}
	}
	for it.metaIdx < b {
		it.metaBlk, _ = it.meta.next()
		it.metaIdx++
	}
	return &it.metaBlk
}

// ensure decodes the block containing the cursor's current idx into bDocs/bTfs, if
// not already cached. Cheap (a field compare) when the cursor stays within a block.
func (it *wandIter) ensure() {
	if b := it.idx / BlockSize; b != it.curBlk {
		it.fill(b)
	}
}

// doc returns the cached current doc ord (math.MaxInt64 when exhausted, so an
// exhausted cursor sorts last). It is read many times per pivot iteration
// (insertion sort, pivot scan, blockMax, chooseSkip, alignment) while the cursor
// moves at most once, so cur is recomputed only on move (refresh) — avoiding the
// atEnd() check, the idx/BlockSize division in ensure, and the modulo per read.
func (it *wandIter) doc() int64 { return it.cur }

// refresh recomputes cur after idx changes (construction/advance/skipTo).
func (it *wandIter) refresh() {
	if it.err != nil || it.atEnd() {
		it.cur = math.MaxInt64
		return
	}
	it.ensure()
	if it.err != nil {
		return
	}
	off := it.idx % BlockSize
	if off >= it.blen {
		it.setCorrupt(moerr.NewInternalErrorNoCtxf("fulltext2: posting cursor offset %d exceeds decoded block length %d", off, it.blen))
		return
	}
	it.cur = it.bDocs[off]
}

// tf returns the current posting's capped term frequency.
func (it *wandIter) tf() uint8 {
	if it.err != nil {
		return 0
	}
	it.ensure()
	if it.err != nil {
		return 0
	}
	off := it.idx % BlockSize
	if off >= it.blen {
		it.setCorrupt(moerr.NewInternalErrorNoCtxf("fulltext2: posting tf offset %d exceeds decoded block length %d", off, it.blen))
		return 0
	}
	return it.bTfs[off]
}

// skipTo advances the cursor to the first doc >= d: locate the block from the block
// bounds (no decode), then binary-search within that one block.
func (it *wandIter) skipTo(d int64) {
	if it.err != nil {
		return
	}
	var b int
	if it.tp != nil {
		b = it.tableBlockIndexAt(d)
	} else {
		b = it.dirBlockIndexAt(d)
	}
	if it.src.trace != nil {
		it.src.trace.visit(0, b-it.curBlk-1)
	}
	if b >= it.nblk() {
		it.idx = it.df // past the last posting → exhausted
		it.cur = math.MaxInt64
		return
	}
	if b != it.curBlk {
		it.fill(b)
		if it.err != nil {
			return
		}
	}
	// d <= lastDoc(b) = bDocs[blen-1], so the lower bound is within the block
	// and never moves the cursor backward (d >= current doc). Inline lower-bound
	// binary search rather than sort.Search: avoids the per-call closure and the
	// generic sort.Search frame in this hot skip path.
	lo, hi := 0, it.blen
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if it.bDocs[mid] < d {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= it.blen {
		it.setCorrupt(moerr.NewInternalErrorNoCtxf("fulltext2: posting block %d did not reach target doc %d", b, d))
		return
	}
	it.idx = b*BlockSize + lo
	it.cur = it.bDocs[lo]
}

// tableBlockIndexAt and dirBlockIndexAt return the index of the block (>= the
// current block) containing doc d — the first block whose last ord >= d — or the
// block count if d is past the cursor's last posting. No block is decoded.
// tableBlockIndexAt reads in-memory block bounds; small enough to inline into the
// WAND loop's callers.
func (it *wandIter) tableBlockIndexAt(d int64) int {
	bl := it.tp.blockLastDoc
	// blockLastDoc is ascending, so the first block with bl[b] >= d is a lower-bound
	// binary search from the cursor's current block. The block-skip branch calls this
	// per iters[0..pivot] per pivot step over a long posting list, where the old linear
	// scan was O(nblk); binary search makes it O(log nblk) on the hot WAND loop.
	lo := it.idx / BlockSize
	hi := len(bl)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bl[mid] < d {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// dirBlockIndexAt reads a directory cursor's bounds. The directory is read
// forward. WAND's targets do not decrease, so the metadata reader advances over
// each entry about once per query, and a repeated target is answered from the
// entry it already holds.
func (it *wandIter) dirBlockIndexAt(d int64) int {
	cur, n := it.idx/BlockSize, it.src.dir.blockCount
	if cur >= n {
		return n
	}
	if it.metaIdx < cur || (it.metaIdx > cur && it.metaBlk.prevDoc >= d) {
		it.metaAt(cur)
	}
	b := it.metaIdx
	for b < n && it.metaAt(b).lastDoc < d {
		b++
	}
	return b
}

// blockMax is the weighted Block-Max score upper bound for the block containing
// doc d, in the SAME scorer as termMaxImpact (so it is ≤ the term-level bound). 0
// if d is past the list. The block's max tf and min doc length give the largest
// bm25Factor achievable in the block.
func (it *wandIter) blockMax(d int64, algo ScoreAlgo, avgDocLen float64) float32 {
	var maxTf uint8
	var minDL int32
	if tp := it.tp; tp != nil {
		b := it.tableBlockIndexAt(d)
		if b >= len(tp.blockLastDoc) {
			return 0
		}
		maxTf, minDL = tp.blockMaxTf[b], tp.blockMinDocLn[b]
	} else {
		b := it.dirBlockIndexAt(d)
		if b >= it.src.dir.blockCount {
			return 0
		}
		m := it.metaAt(b)
		maxTf, minDL = m.maxTf, m.minDocLen
	}
	if algo == BM25 {
		return it.weight * float32(it.idf2*bm25Factor(float64(maxTf), minDL, avgDocLen))
	}
	return it.weight * float32(float64(maxTf)*it.idf2) // TfIdf
}

// blockEndAt is the last ord of the block containing doc d (the upper edge of the
// region for which blockMax(d) is a valid bound). math.MaxInt64 if past the list.
func (it *wandIter) blockEndAt(d int64) int64 {
	if tp := it.tp; tp != nil {
		b := it.tableBlockIndexAt(d)
		if b >= len(tp.blockLastDoc) {
			return math.MaxInt64
		}
		return tp.blockLastDoc[b]
	}
	b := it.dirBlockIndexAt(d)
	if b >= it.src.dir.blockCount {
		return math.MaxInt64
	}
	return it.metaAt(b).lastDoc
}

// chooseSkip picks a cursor in [0..pivot] whose curDoc < target (so it makes
// progress), preferring the largest term max-impact (skip the heaviest list). The
// block-skip / align callers guarantee at least one such cursor exists.
func chooseSkip(iters []*wandIter, pivot int, target int64) int {
	best := -1
	var bestImpact float32
	for i := 0; i <= pivot; i++ {
		if iters[i].doc() < target && (best < 0 || iters[i].maxImpact > bestImpact) {
			best = i
			bestImpact = iters[i].maxImpact
		}
	}
	if best < 0 {
		best = 0 // defensive; should not happen
	}
	return best
}

// topKHeap is the bounded top-k-by-score heap shared by the ranked evaluators: keys
// with distance = -score in a max-heap on distance, so keeping the k SMALLEST
// distances keeps the k HIGHEST scores. Its root distance is the threshold θ (the
// k-th best score, negated). Equal scores are equally relevant — ties are
// unspecified. Its arrays grow on demand up to the limit, so a large pushed LIMIT
// costs memory only for the candidates actually admitted.
type topKHeap struct {
	keys  []int64
	dists []float32
	limit int
}

// newTopKHeap returns a heap of at most min(k, maxDocs) entries: it can never hold
// more results than there are documents.
func newTopKHeap(k int, maxDocs int64) *topKHeap {
	if int64(k) > maxDocs {
		k = int(maxDocs)
	}
	k = max(k, 0)
	// start small so a large LIMIT costs memory only as candidates arrive
	n := min(k, 64)
	return &topKHeap{keys: make([]int64, 0, n), dists: make([]float32, 0, n), limit: k}
}

func (h *topKHeap) Len() int   { return len(h.keys) }
func (h *topKHeap) Full() bool { return len(h.keys) >= h.limit }

// Push admits key while the heap has room, then only when dist is below the root.
func (h *topKHeap) Push(key int64, dist float32) {
	if len(h.keys) < h.limit {
		h.keys = append(h.keys, key)
		h.dists = append(h.dists, dist)
		h.siftUp(len(h.keys) - 1)
	} else if h.limit > 0 && dist < h.dists[0] {
		h.keys[0], h.dists[0] = key, dist
		h.siftDown(0)
	}
}

// Peek returns the root: the eviction candidate and the threshold.
func (h *topKHeap) Peek() (int64, float32, bool) {
	if len(h.keys) == 0 {
		return 0, 0, false
	}
	return h.keys[0], h.dists[0], true
}

// Pop removes and returns the root (the lowest score).
func (h *topKHeap) Pop() (int64, float32, bool) {
	n := len(h.keys)
	if n == 0 {
		return 0, 0, false
	}
	key, dist := h.keys[0], h.dists[0]
	n--
	h.keys[0], h.dists[0] = h.keys[n], h.dists[n]
	h.keys, h.dists = h.keys[:n], h.dists[:n]
	h.siftDown(0)
	return key, dist, true
}

func (h *topKHeap) siftUp(j int) {
	for j > 0 {
		i := (j - 1) / 2
		if h.dists[j] <= h.dists[i] {
			break
		}
		h.dists[i], h.dists[j] = h.dists[j], h.dists[i]
		h.keys[i], h.keys[j] = h.keys[j], h.keys[i]
		j = i
	}
}

func (h *topKHeap) siftDown(i int) {
	n := len(h.keys)
	for {
		j := 2*i + 1
		if j >= n {
			return
		}
		if j2 := j + 1; j2 < n && h.dists[j2] > h.dists[j] {
			j = j2
		}
		if h.dists[j] <= h.dists[i] {
			return
		}
		h.dists[i], h.dists[j] = h.dists[j], h.dists[i]
		h.keys[i], h.keys[j] = h.keys[j], h.keys[i]
		i = j
	}
}

// segKey packs a segment index and an ordinal into one heap key, so one heap can
// collect candidates from every segment a worker searches.
func segKey(si int, ord int64) int64 { return int64(si)<<40 | ord }

func splitSegKey(key int64) (int, int64) { return int(key >> 40), key & (1<<40 - 1) }

// searchWAND runs WAND over the disjunctive single-term SHOULD clauses and
// returns the top-k, score desc (ties by ascending ord). allow (nil = allow all) is
// the WHERE-clause prefilter: a doc is admitted to the top-k only if its ord passes,
// so the LIMIT bounds the FILTERED set. Block-skip stays valid — blockSum is a score
// upper bound over every doc in the region regardless of the filter, so a skipped
// region contains no admissible doc that could beat θ.
// buildWandIters makes a posting cursor for each present SHOULD term, with its
// max-impact bound under the given (global or local) stats. Shared by the top-k
// searchWAND and the no-LIMIT streamWAND.
// queryCeilingWAND returns an upper bound on any doc's score in s for the disjunctive
// term clauses — the sum of the present terms' max-impact bounds — using dict lookups
// only (no posting-block loads). It is the segment-level analogue of the per-doc WAND
// bound: a doc's score is the sum of its matched terms' contributions, each ≤ that
// term's max-impact, so no doc in s can score above this ceiling. If the ceiling is
// below the shared global floor, the whole segment can be skipped. Returns 0 when no
// query term is present in s (an empty segment contributes nothing).
func (s *Segment) queryCeilingWAND(clauses []clause, algo ScoreAlgo, gs *globalStats, avgDocLen float64) float32 {
	stop := gs.stopFn()
	var ceil float32
	for i, c := range clauses {
		if stop != nil && i&63 == 0 && stop() {
			return 0
		}
		src, ok := s.lookupSource(c.terms[0])
		if !ok {
			continue
		}
		ceil += c.weight * s.termMaxImpact(algo, gs.idfForDF(s, c.terms[0], src.df), src.maxTf, src.minDocLen, avgDocLen)
	}
	return ceil
}

// buildWandIters returns one cursor per present term. With w the cursors and the
// returned slice reuse the worker's storage and stay valid until its next segment.
func (s *Segment) buildWandIters(clauses []clause, algo ScoreAlgo, gs *globalStats, avgDocLen float64, w *segScratch) ([]*wandIter, error) {
	stop := gs.stopFn()
	var iters []*wandIter
	if w != nil {
		iters = w.ptrs[:0]
	} else {
		iters = make([]*wandIter, 0, len(clauses))
	}
	for i, c := range clauses {
		if stop != nil && i&63 == 0 && stop() {
			releaseWandIters(iters)
			if w != nil {
				w.ptrs = iters[:0]
			}
			return nil, nil
		}
		src, buf, ok := s.lookupRanking(c.terms[0])
		if !ok {
			continue
		}
		idf2 := gs.idfForDF(s, c.terms[0], src.df)
		if stop != nil && stop() {
			releaseWandIters(iters)
			if w != nil {
				w.ptrs = iters[:0]
			}
			return nil, nil
		}
		var it *wandIter
		if w != nil {
			it = w.cursor(len(iters), len(clauses))
			initWandIter(it, src, buf)
		} else {
			it = newWandIterBuf(src, buf)
		}
		if it.err != nil {
			err := it.err
			iters = append(iters, it)
			releaseWandIters(iters)
			if w != nil {
				w.ptrs = iters[:0]
			}
			return nil, err
		}
		it.idf2 = idf2
		it.weight = c.weight
		it.maxImpact = c.weight * s.termMaxImpact(algo, idf2, src.maxTf, src.minDocLen, avgDocLen)
		iters = append(iters, it)
	}
	if w != nil {
		w.ptrs = iters
	}
	return iters, nil
}

func (s *Segment) searchWANDInto(clauses []clause, algo ScoreAlgo, k int, allow Membership, gs *globalStats, h *topKHeap, si int, w *segScratch) error {
	stop := gs.stopFn()
	if stop != nil && stop() {
		return errStreamStopped
	}
	avgDocLen := gs.avgdl(s)

	iters, err := s.buildWandIters(clauses, algo, gs, avgDocLen, w)
	if err != nil {
		return err
	}
	defer releaseWandIters(iters) // recycle the per-cursor block buffers
	if stop != nil && stop() {
		return errStreamStopped
	}
	if len(iters) == 0 {
		return nil
	}

	// h may already hold other segments' candidates; until it is full, accept everything.
	theta := float32(math.Inf(-1))
	if h.Full() {
		_, negRoot, _ := h.Peek()
		theta = -negRoot
	}

	for iter := 0; ; iter++ {
		if stop != nil && iter&255 == 0 && stop() {
			return errStreamStopped
		}
		// Order cursors by current doc ascending (exhausted ones, doc()==sentinel,
		// sort last). Insertion sort, NOT sort.Slice: the iters are nearly sorted
		// between iterations (only the skipped cursor moved), so this is O(len)
		// here; more importantly sort.Slice boxes the slice into an interface{}
		// (runtime.convTslice) and heap-allocates the less closure on every call —
		// in this hot per-pivot loop that alloc churn (plus the reflect Swapper)
		// dominated the entire query CPU.
		for i := 1; i < len(iters); i++ {
			it := iters[i]
			di := it.doc()
			j := i - 1
			for j >= 0 && iters[j].doc() > di {
				iters[j+1] = iters[j]
				j--
			}
			iters[j+1] = it
		}
		if iters[0].atEnd() {
			break // all exhausted
		}

		// Effective pruning threshold: the local k-th best (theta) OR the shared global
		// floor (the best segment's k-th best so far), whichever is higher. floor is -Inf
		// when gs is nil or no segment heap has filled, so eff == theta until then and
		// this is identical to the local-only WAND. See globalStats.minScore.
		floor := gs.floor()
		eff := theta
		if floor > eff {
			eff = floor
		}

		// Term-level WAND pivot: first cursor at which the cumulative max-impact
		// reaches the effective threshold.
		acc, pivot := float32(0), -1
		for i, it := range iters {
			if it.atEnd() {
				break
			}
			acc += it.maxImpact
			if acc >= eff {
				pivot = i
				break
			}
		}
		if pivot < 0 {
			break // no remaining document can reach the threshold
		}
		pivotDoc := iters[pivot].doc()

		// Extend the pivot over every cursor also sitting on pivotDoc, so the
		// block-max sum + skip bounds account for ALL of pivotDoc's contributors (a
		// cursor past the term-UB pivot can still be at pivotDoc). Required for the
		// block-skip bound to be a valid upper bound.
		for pivot+1 < len(iters) && iters[pivot+1].doc() == pivotDoc {
			pivot++
		}

		// Block-Max refinement: the summed per-block upper bounds of iters[0..pivot]
		// for the blocks covering pivotDoc bound every doc in [pivotDoc, minBlockEnd].
		// If that can't exceed θ, skip the whole region instead of scoring pivotDoc.
		// Skipped docs have score ≤ blockSum ≤ θ, which `score > θ` rejects anyway →
		// same top-k SET, less work. (bm25 uses the identical `blockSum <= theta`.)
		blockSum := float32(0)
		for i := 0; i <= pivot; i++ {
			blockSum += iters[i].blockMax(pivotDoc, algo, avgDocLen)
		}
		// Local skip is `<= theta` (local admission is strict `> theta`, so a block
		// whose max equals theta can never be admitted here). The shared-floor skip is
		// STRICT (`< floor`): a block whose max EQUALS floor may hold a doc that ties the
		// global k-th best, which must still be scored and emitted so the merged top-k is
		// identical with or without the floor (ties included). floor <= theta adds nothing.
		if blockSum <= theta || blockSum < floor {
			next := int64(math.MaxInt64)
			for i := 0; i <= pivot; i++ {
				if e := iters[i].blockEndAt(pivotDoc); e < next {
					next = e
				}
			}
			next++ // first doc beyond the limiting block
			if pivot+1 < len(iters) {
				if nd := iters[pivot+1].doc(); nd < next {
					next = nd // never skip past an unaccounted contributor
				}
			}
			if next <= pivotDoc {
				next = pivotDoc + 1 // guarantee forward progress
			}
			skipIt := iters[chooseSkip(iters, pivot, next)]
			skipIt.skipTo(next)
			if skipIt.err != nil {
				return skipIt.err
			}
			continue
		}

		if iters[0].doc() == pivotDoc {
			// All cursors before the pivot are already on pivotDoc. Score + admit it
			// only if it passes the WHERE prefilter; the cursor advance always runs so a
			// filtered-out pivot never stalls the walk.
			if allowed(allow, pivotDoc) {
				var score float32
				for _, it := range iters {
					if it.doc() == pivotDoc {
						// tf-aware, matching the full-scan evalClause scorer so WAND returns the
						// identical ranking (fulltext2 keeps real tf; see termMaxImpact).
						tf := it.tf()
						if it.err != nil {
							return it.err
						}
						score += it.weight * s.scoreTerm(algo, float64(tf), it.idf2, pivotDoc, avgDocLen)
					}
				}
				// FastMaxHeap.Push fills until full, then admits iff -score < root
				// distance (i.e. score > θ) with a single sift — the same replace-root
				// behaviour, done internally. θ is the k-th best score = negated root.
				h.Push(segKey(si, pivotDoc), -score)
				if h.Full() {
					_, negRoot, _ := h.Peek()
					theta = -negRoot
					// Publish to the shared floor ONLY from a heap holding a true k-th
					// best. A segment with fewer than k live docs fills its heap at s.N<k,
					// whose minimum is NOT a lower bound on the GLOBAL k-th best (a tiny
					// high-scoring segment — e.g. the CDC tail — would otherwise inflate the
					// floor above global-k-th and wrongly prune competitive docs elsewhere).
					if h.Len() >= k {
						gs.raise(theta)
					}
				}
			}
			for _, it := range iters {
				if it.doc() == pivotDoc {
					it.idx++
					it.refresh()
					if it.err != nil {
						return it.err
					}
				}
			}
		} else {
			// Not aligned: move a lagging cursor (before the pivot) up to pivotDoc.
			skipIt := iters[chooseSkip(iters, pivot, pivotDoc)]
			skipIt.skipTo(pivotDoc)
			if skipIt.err != nil {
				return skipIt.err
			}
		}
	}
	for _, it := range iters {
		if it.err != nil {
			return it.err
		}
	}
	if stop != nil && stop() {
		return errStreamStopped
	}
	return nil
}

// termMaxImpact is the largest weighted-free score a term can contribute to any
// document, from its raw maxTf (and minDocLen for BM25's saturating factor).
func (s *Segment) termMaxImpact(algo ScoreAlgo, idf2 float64, maxTf uint8, minDocLen int32, avgDocLen float64) float32 {
	if algo == BM25 {
		return float32(idf2 * bm25Factor(float64(maxTf), minDocLen, avgDocLen))
	}
	return float32(float64(maxTf) * idf2) // TfIdf
}

// heapToResults drains the bounded top-k heap into results ordered by score descending
// (equal scores unspecified). FastMaxHeap.Pop yields the largest distance (= lowest
// score) first, so filling back-to-front lands the output in score-desc order.
func heapToResults(s *Segment, h *topKHeap) []Result {
	n := h.Len()
	results := make([]Result, n)
	for i := n - 1; i >= 0; i-- {
		key, negScore, _ := h.Pop()
		_, ord := splitSegKey(key)
		results[i] = Result{Pk: s.pk(ord), Score: -negScore, Include: s.decodeInclude(ord)}
	}
	return results
}
