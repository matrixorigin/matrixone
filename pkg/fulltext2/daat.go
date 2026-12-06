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
)

func isDAATBoolean(q BoolQuery) bool {
	if len(q.adjust) != 0 || len(q.must)+len(q.should) == 0 {
		return false
	}
	for _, clauses := range [...][]clause{q.must, q.should, q.mustNot} {
		for _, c := range clauses {
			switch c.kind {
			case clauseTerm:
				if len(c.terms) != 1 {
					return false
				}
			case clausePhrase:
				if !exactPhraseSlots(c.phrase) {
					return false
				}
			default:
				return false
			}
		}
	}
	return true
}

const daatEOF = math.MaxInt64

// daatIter starts before the first document. skipTo is forward-only, and doc
// returns daatEOF after exhaustion. df is a document frequency estimate for
// ordering probes. Only scoring a hit needs tf.
type daatIter interface {
	doc() int64
	skipTo(int64)
	advance()
	tf() int
	df() int
	close()
}

// A term and a one-slot phrase over it share one document cursor. The term
// reads the stored capped TF while the phrase reads the uncapped position count.
type daatPostingIter struct {
	flat     *termPostings
	loaded   *phraseCursor
	scratch  *daatPositionScratch
	idx      int
	ord      int64
	phraseTF int // -1 until scoring needs this document's position count
}

func (s *Segment) newDAATPostingIter(term string, scratch *daatPositionScratch) *daatPostingIter {
	if s.dict == nil {
		p := s.terms[term]
		if p == nil || p.df() == 0 {
			return nil
		}
		return &daatPostingIter{flat: p, ord: -1}
	}
	// LookupLoaded would allocate metadata for every block in the term.
	c := s.newPhraseCursor(term)
	if c == nil {
		return nil
	}
	return &daatPostingIter{loaded: c, scratch: scratch, ord: -1, phraseTF: -1}
}

func (it *daatPostingIter) doc() int64 { return it.ord }

func (it *daatPostingIter) df() int {
	if it.flat != nil {
		return it.flat.df()
	}
	return it.loaded.df
}

func (it *daatPostingIter) skipTo(target int64) {
	if it.ord >= target {
		return
	}
	if it.flat != nil {
		i, _ := slices.BinarySearch(it.flat.docIDs[it.idx:], target)
		it.idx += i
	} else {
		it.loaded.skipTo(target)
	}
	it.refresh()
}

func (it *daatPostingIter) advance() {
	if it.flat != nil {
		it.idx++
	} else {
		it.loaded.idx++
	}
	it.refresh()
}

func (it *daatPostingIter) refresh() {
	it.ord = daatEOF
	if it.flat != nil {
		if it.idx < len(it.flat.docIDs) {
			it.ord = it.flat.docIDs[it.idx]
		}
		return
	}
	it.phraseTF = -1
	for !it.loaded.atEnd() {
		if d := it.loaded.doc(); d != daatEOF {
			it.ord = d
			return
		}
		it.loaded.idx++
	}
}

func (it *daatPostingIter) tf() int {
	if it.flat == nil {
		if it.phraseTF < 0 {
			it.scratch.grow(1)
			it.phraseTF = len(it.loaded.positionsInto(&it.scratch.slots[0]))
		}
		return it.phraseTF
	}
	if it.flat.positions == nil {
		return 0
	}
	return len(it.flat.positions[it.idx])
}

func (it *daatPostingIter) termTF() int {
	if it.flat != nil {
		return int(it.flat.tfs[it.idx])
	}
	c := it.loaded
	n := c.blockLen(c.curDocBlk)
	data := c.loaded.block.docs
	// A persisted block has one gap varint per posting followed by n TF bytes.
	if len(data) < 2*n {
		return 0
	}
	return int(data[len(data)-n+c.idx%BlockSize])
}

func (it *daatPostingIter) close() { releasePhraseCursors([]*phraseCursor{it.loaded}) }

// A segment evaluates one phrase at a time. A distinct buffer per slot keeps
// lists valid throughout that comparison. Reusing the slots across cursors
// bounds decoded position storage by the widest phrase, even in a wide union.
type daatPositionScratch struct {
	slots  []*phrasePositionBuf
	probes []phrasePositionProbe
}

func (s *daatPositionScratch) grow(n int) {
	if len(s.slots) < n {
		s.slots = append(s.slots, make([]*phrasePositionBuf, n-len(s.slots))...)
	}
}

func (s *daatPositionScratch) count(cursors []*phraseCursor) int {
	s.grow(len(cursors))
	anchor := cursors[0]
	positions := anchor.positionsInto(&s.slots[0])
	if len(positions) == 0 {
		return 0
	}
	if len(cursors) == 2 {
		probe := cursors[1]
		return countPhrasePair(positions, anchor.off, probe.positionsInto(&s.slots[1]), probe.off)
	}

	n := len(cursors) - 1
	if len(s.probes) < n {
		s.probes = make([]phrasePositionProbe, n)
	}
	probes := s.probes[:n]
	for i, c := range cursors[1:] {
		probes[i] = phrasePositionProbe{cursor: c, scratch: &s.slots[i+1], off: c.off}
	}
	count := countPhrasePositions(positions, anchor.off, probes)
	clear(probes)
	return count
}

func (s *daatPositionScratch) close() {
	for _, b := range s.slots {
		releasePhrasePositionBuf(b)
	}
}

// daatPhraseIter intersects the slots of a multi-slot phrase before decoding
// positions. It latches only the current hit and its uncapped phrase frequency.
type daatPhraseIter struct {
	cursors []*phraseCursor
	scratch *daatPositionScratch
	ord     int64
	count   int
}

func (s *Segment) newDAATPhraseIter(slots []phraseSlot, scratch *daatPositionScratch) *daatPhraseIter {
	it := &daatPhraseIter{cursors: make([]*phraseCursor, len(slots)), scratch: scratch, ord: -1}
	ready := false
	defer func() {
		if !ready {
			it.close()
		}
	}()
	for i, slot := range slots {
		c := s.newPhraseCursor(slot.term)
		if c == nil {
			return nil
		}
		it.cursors[i] = c
		c.off = slot.off
	}
	// The dense reference preserves slot order on df ties. In particular,
	// the chosen anchor determines how duplicate positions contribute to TF.
	slices.SortStableFunc(it.cursors, func(a, b *phraseCursor) int { return a.df - b.df })
	ready = true
	return it
}

func (it *daatPhraseIter) doc() int64 { return it.ord }
func (it *daatPhraseIter) tf() int    { return it.count }
func (it *daatPhraseIter) df() int    { return it.cursors[0].df }

func (it *daatPhraseIter) skipTo(target int64) {
	if it.ord < target {
		it.cursors[0].skipTo(target)
		it.find()
	}
}

func (it *daatPhraseIter) advance() {
	it.cursors[0].idx++
	it.find()
}

func (it *daatPhraseIter) find() {
	it.ord = daatEOF
	anchor := it.cursors[0]
nextDoc:
	for !anchor.atEnd() {
		d := anchor.doc()
		if d == daatEOF {
			anchor.idx++
			continue
		}
		for _, c := range it.cursors[1:] {
			pd := seekDAATSlot(c, d)
			if c.atEnd() {
				return
			}
			if pd != d {
				if pd == daatEOF {
					anchor.idx++
				} else {
					anchor.skipTo(pd)
				}
				continue nextDoc
			}
		}
		if count := it.scratch.count(it.cursors); count > 0 {
			it.ord, it.count = d, count
			return
		}
		anchor.idx++
	}
}

// Adjacent hits can advance inside the decoded block. For larger jumps or
// when crossing a block boundary, let skipTo seek before decoding doc IDs.
func seekDAATSlot(c *phraseCursor, target int64) int64 {
	if c.idx/BlockSize == c.curDocBlk {
		d := c.doc()
		if d >= target && d != daatEOF {
			return d
		}
		if d < target && c.idx%BlockSize+1 < c.blen {
			c.idx++
			if d = c.doc(); d >= target && d != daatEOF {
				return d
			}
		}
	}
	c.skipTo(target)
	return c.doc()
}

func (it *daatPhraseIter) close() { releasePhraseCursors(it.cursors) }

type daatKey struct {
	posting bool
	text    string
}

func daatClauseKey(c clause) daatKey {
	if c.kind == clauseTerm {
		return daatKey{posting: true, text: c.terms[0]}
	}
	if len(c.phrase) == 1 {
		return daatKey{posting: true, text: c.phrase[0].term}
	}
	return daatKey{text: slotsKey(c.phrase)}
}

type daatClauseState struct {
	it          daatIter
	roles       uint8
	idf         [2]float64 // separate term and phrase statistics for a shared posting
	hasIDF      [2]bool
	firstScorer int // one-based head of this cursor's score contributions
}

type daatScoreClause struct {
	clause
	state *daatClauseState
	next  int // one-based index of the next contribution for the same cursor
}

func (c daatScoreClause) contribution(s *Segment, gs *globalStats, algo ScoreAlgo, d int64, avg float64) float32 {
	state, kind := c.state, c.kind
	if !state.hasIDF[kind] {
		var idf float64
		if kind == clauseTerm {
			if gs == nil {
				idf = idfSquared(s.N, state.it.df())
			} else {
				idf = gs.idfFor(s, c.terms[0], nil)
			}
		} else {
			localDF := 0
			if gs == nil {
				s.visitExactPhrase(c.phrase, func(int64, int) { localDF++ })
			}
			idf = gs.phraseIdfFor(s, c.phrase, localDF)
		}
		state.idf[kind], state.hasIDF[kind] = idf, true
	}
	var tf int
	if kind == clauseTerm {
		tf = state.it.(*daatPostingIter).termTF()
	} else {
		tf = state.it.tf()
	}
	return c.weight * s.scoreTerm(algo, float64(tf), state.idf[kind], d, avg)
}

func (s *Segment) searchBooleanDAAT(q BoolQuery, algo ScoreAlgo, k int, allow Membership, gs *globalStats) []Result {
	var top daatTopK
	s.scanBooleanDAAT(q, algo, allow, gs, func(ord int64, score float32) {
		top.add(k, daatHit{ord: ord, score: score})
	})
	return top.results([]*Segment{s})
}

// scanBooleanDAAT owns the iterators and position buffers for one segment.
// Probe order is independent of score order. Only admitted hits request scoring
// statistics, so an exclusion-only clause never triggers a global DF scan.
func (s *Segment) scanBooleanDAAT(q BoolQuery, algo ScoreAlgo, allow Membership, gs *globalStats, offer func(int64, float32)) {
	const (
		required = iota
		optional
		excluded
	)
	hasRequired := len(q.must) != 0
	n := len(q.must) + len(q.should) + len(q.mustNot)
	states := make(map[daatKey]*daatClauseState, n)
	var positions daatPositionScratch
	defer func() {
		positions.close()
		for _, state := range states {
			if state.it != nil {
				state.it.close()
			}
		}
	}()

	var must []daatIter
	var should, mustNot daatUnion
	var mustScorers int
	// Keep a scorer per contribution, in MUST then SHOULD query order.
	scorers := make([]daatScoreClause, 0, len(q.must)+len(q.should))
	for role, clauses := range [...][]clause{q.must, q.should, q.mustNot} {
		for _, c := range clauses {
			key := daatClauseKey(c)
			state, ok := states[key]
			if !ok {
				state = &daatClauseState{}
				states[key] = state
				if key.posting {
					if it := s.newDAATPostingIter(key.text, &positions); it != nil {
						state.it = it
					}
				} else if it := s.newDAATPhraseIter(c.phrase, &positions); it != nil {
					state.it = it
				}
			}
			if state.it == nil {
				if role == required {
					return
				}
				continue
			}
			mask := uint8(1 << role)
			if state.roles&mask == 0 {
				switch role {
				case required:
					must = append(must, state.it)
				case optional:
					should.add(state)
				case excluded:
					mustNot.add(state)
				}
				state.roles |= mask
			}
			if role != excluded {
				scorer := daatScoreClause{clause: c, state: state}
				if role == optional {
					scorer.next = state.firstScorer
					state.firstScorer = len(scorers) + 1
				}
				scorers = append(scorers, scorer)
			}
		}
		if role == required {
			mustScorers = len(scorers)
			slices.SortStableFunc(must, func(a, b daatIter) int { return a.df() - b.df() })
			for _, it := range must {
				it.skipTo(0)
				if it.doc() == daatEOF {
					return
				}
			}
		}
	}

	var matches []*daatClauseState
	var matchingScorers []int
	avg := gs.avgdl(s)
	emit := func(d int64) {
		if !allowed(allow, d) || mustNot.contains(d) {
			return
		}
		var score float32
		for _, c := range scorers[:mustScorers] {
			score += c.contribution(s, gs, algo, d, avg)
		}
		// For a SHOULD-driven candidate, seek already positioned this union.
		if !hasRequired || should.seek(d) == d {
			matches = should.collectMatches(d, matches[:0])
			matchingScorers = matchingScorers[:0]
			for _, state := range matches {
				for i := state.firstScorer; i != 0; i = scorers[i-1].next {
					matchingScorers = append(matchingScorers, i-1)
				}
			}
			// Duplicates still add separately, in their original query order.
			slices.Sort(matchingScorers)
			for _, i := range matchingScorers {
				score += scorers[i].contribution(s, gs, algo, d, avg)
			}
		}
		offer(d, score)
	}

	if hasRequired {
		intersectDAAT(must, emit)
	} else {
		for d := should.seek(0); d != daatEOF; d = should.seek(d + 1) {
			emit(d)
		}
	}
}

func intersectDAAT(iters []daatIter, emit func(int64)) {
	driver := iters[0]
nextDoc:
	for d := driver.doc(); d != daatEOF; d = driver.doc() {
		for _, it := range iters[1:] {
			it.skipTo(d)
			if pd := it.doc(); pd != d {
				if pd == daatEOF {
					return
				}
				driver.skipTo(pd)
				continue nextDoc
			}
		}
		emit(d)
		driver.advance()
	}
}

// daatUnion is a forward-only union. It drives SHOULD-only candidates and
// aligns either SHOULD or MUST NOT with a separate candidate stream.
type daatUnion struct {
	entries daatUnionHeap
	started bool
}

const daatUnionLinearLimit = 8

type daatUnionEntry struct {
	state *daatClauseState
	doc   int64
}

func (u *daatUnion) add(state *daatClauseState) {
	u.entries = append(u.entries, daatUnionEntry{state: state, doc: -1})
}

func (u *daatUnion) seek(target int64) int64 {
	if !u.started {
		u.started = true
		active := u.entries[:0]
		first := int64(daatEOF)
		for _, entry := range u.entries {
			entry.doc = seekDAATIter(entry.state.it, target)
			if entry.doc != daatEOF {
				active = append(active, entry)
				first = min(first, entry.doc)
			}
		}
		u.entries = active
		if len(active) > daatUnionLinearLimit {
			heap.Init(&u.entries)
		}
		return first
	}
	return u.align(target, false)
}

func (u *daatUnion) contains(doc int64) bool {
	// Initial entries all have the same cached ordinal and already form a
	// heap. An exclusion only needs one hit, so probe lazily from the root.
	return u.align(doc, true) == doc
}

func (u *daatUnion) align(target int64, stopOnHit bool) int64 {
	if len(u.entries) <= daatUnionLinearLimit {
		first := int64(daatEOF)
		for i := range u.entries {
			entry := &u.entries[i]
			entry.doc = seekDAATIter(entry.state.it, target)
			if stopOnHit && entry.doc == target {
				return target
			}
			first = min(first, entry.doc)
		}
		return first
	}
	for {
		root := &u.entries[0]
		doc := seekDAATIter(root.state.it, target)
		if root.doc == doc {
			return doc
		}
		// A cursor shared with MUST or the other union can advance outside
		// this heap. Its cached ordinal is a lower bound until it is updated
		// at the root. Heap comparisons only use cached ordinals.
		root.doc = doc
		heap.Fix(&u.entries, 0)
		if stopOnHit && doc == target {
			return doc
		}
	}
}

func seekDAATIter(it daatIter, target int64) int64 {
	doc := it.doc()
	if doc >= target {
		return doc
	}
	if doc >= 0 && doc+1 == target {
		it.advance()
		if next := it.doc(); next >= target {
			return next
		}
	}
	it.skipTo(target)
	return it.doc()
}

func (u *daatUnion) collectMatches(doc int64, matches []*daatClauseState) []*daatClauseState {
	if len(u.entries) > daatUnionLinearLimit {
		return u.entries.collectMatches(0, doc, matches)
	}
	for _, entry := range u.entries {
		if entry.doc == doc && entry.state.it.doc() == doc {
			matches = append(matches, entry.state)
		}
	}
	return matches
}

type daatUnionHeap []daatUnionEntry

func (h daatUnionHeap) Len() int           { return len(h) }
func (h daatUnionHeap) Less(i, j int) bool { return h[i].doc < h[j].doc }
func (h daatUnionHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *daatUnionHeap) Push(x any)        { *h = append(*h, x.(daatUnionEntry)) }
func (h *daatUnionHeap) Pop() any {
	i := len(*h) - 1
	entry := (*h)[i]
	(*h)[i] = daatUnionEntry{}
	*h = (*h)[:i]
	return entry
}

// After seek, all cached ordinals are at or after doc. A child can match
// only when its parent has the same cached ordinal, even if that parent's
// shared cursor has already advanced.
func (h daatUnionHeap) collectMatches(i int, doc int64, matches []*daatClauseState) []*daatClauseState {
	if i >= len(h) || h[i].doc != doc {
		return matches
	}
	if state := h[i].state; state.it.doc() == doc {
		matches = append(matches, state)
	}
	matches = h.collectMatches(2*i+1, doc, matches)
	return h.collectMatches(2*i+2, doc, matches)
}

type daatHit struct {
	si    int
	ord   int64
	score float32
}

type daatTopK []daatHit

func (h daatTopK) Len() int           { return len(h) }
func (h daatTopK) Less(i, j int) bool { return h[i].score < h[j].score }
func (h daatTopK) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *daatTopK) Push(x any)        { *h = append(*h, x.(daatHit)) }
func (h *daatTopK) Pop() any {
	i := len(*h) - 1
	hit := (*h)[i]
	*h = (*h)[:i]
	return hit
}

// Grow only on admitted matches, even when LIMIT is larger than the segment.
// Scores tied at the cutoff need no PK tie-break, as in topKResults.
func (h *daatTopK) add(k int, hit daatHit) {
	if len(*h) < k {
		*h = append(*h, hit)
		heap.Fix(h, len(*h)-1)
	} else if hit.score > (*h)[0].score {
		(*h)[0] = hit
		heap.Fix(h, 0)
	}
}

func (h *daatTopK) results(segments []*Segment) []Result {
	if len(*h) == 0 {
		return nil
	}
	results := make([]Result, len(*h))
	for i := len(results) - 1; i >= 0; i-- {
		hit := heap.Pop(h).(daatHit)
		s := segments[hit.si]
		results[i] = Result{Pk: s.pk(hit.ord), Score: hit.score, Include: s.decodeInclude(hit.ord)}
	}
	return results
}
