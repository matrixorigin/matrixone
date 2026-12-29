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

func isDAATBoolean(q BoolQuery) bool {
	if len(q.adjust) != 0 || len(q.must)+len(q.should) == 0 {
		return false
	}
	// Pure prefix MUSTs with non-deferrable weights use the dense evaluator.
	nonDeferrablePrefix := false
	for _, clauses := range [...][]clause{q.must, q.should, q.mustNot} {
		for _, c := range clauses {
			switch c.kind {
			case clauseTerm:
				if len(c.terms) != 1 {
					return false
				}
			case clausePhrase:
				if isLonePrefixPhrase(c.phrase) {
					nonDeferrablePrefix = nonDeferrablePrefix || !c.canDeferPhraseIDF()
				} else if len(c.phrase) == 0 {
					return false
				}
			default:
				return false
			}
		}
	}
	return !nonDeferrablePrefix || !singlePrefixMustShape(q)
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

type daatPostingStorage struct {
	iter   daatPostingIter
	loaded loadedPhraseCursor
}

func (s *Segment) newDAATPostingIter(term string, scratch *daatPositionScratch) *daatPostingIter {
	return s.newDAATPostingIterIn(term, scratch, nil)
}

func (s *Segment) newDAATPostingIterIn(term string, scratch *daatPositionScratch, dst *daatPostingStorage) *daatPostingIter {
	it := daatPostingIter{ord: -1}
	if s.dict == nil {
		p := s.terms[term]
		if p == nil || p.df() == 0 {
			return nil
		}
		it.flat = p
	} else {
		// LookupLoaded would allocate metadata for every block in the term.
		var loaded *loadedPhraseCursor
		if dst != nil {
			loaded = &dst.loaded
		}
		c := s.newPhraseCursorIn(term, loaded)
		if c == nil {
			return nil
		}
		it.loaded, it.scratch, it.phraseTF = c, scratch, -1
	}
	if dst != nil {
		dst.iter = it
		return &dst.iter
	}
	return &daatPostingIter{flat: it.flat, loaded: it.loaded, scratch: it.scratch, ord: it.ord, phraseTF: it.phraseTF}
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
		it.refresh()
		return
	}
	it.seekLoaded(target)
}

// seekLoaded starts after the current hit when its ordinal is below target.
func (it *daatPostingIter) seekLoaded(target int64) int64 {
	if it.ord >= target {
		return it.ord
	}
	c := it.loaded
	if it.ord >= 0 {
		c.idx++
	}
	it.ord = seekDAATSlot(c, target)
	it.phraseTF = -1
	return it.ord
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

// A lone prefix phrase matches document presence with constant TF 1.
type daatPrefixPresenceIter struct {
	narrow *prefixSlotCursor
	wide   *widePrefixCursor
	ord    int64
}

func (s *Segment) newDAATPrefixPresenceIter(prefix string) daatPrefixPresenceIter {
	return s.newDAATPrefixPresenceIterUntil(prefix, nil)
}

func (s *Segment) newDAATPrefixPresenceIterUntil(prefix string, stop func() bool) daatPrefixPresenceIter {
	c := s.newPrefixSlotCursorUntil(prefix, stop)
	if stop != nil && stop() {
		return daatPrefixPresenceIter{ord: daatEOF}
	}
	if c.wide {
		return daatPrefixPresenceIter{wide: s.newWidePrefixCursorUntil(prefix, c.terms, stop), ord: -1}
	}
	return daatPrefixPresenceIter{narrow: c, ord: -1}
}

func (it *daatPrefixPresenceIter) doc() int64 { return it.ord }
func (it *daatPrefixPresenceIter) tf() int    { return 1 }

func (it *daatPrefixPresenceIter) df() int {
	if it.wide != nil {
		return it.wide.df
	}
	if it.narrow != nil {
		return it.narrow.df
	}
	return 0
}

func (it *daatPrefixPresenceIter) skipTo(target int64) {
	if it.ord >= target {
		return
	}
	if it.wide != nil {
		it.wide.skipTo(target)
		it.ord = it.wide.currentDoc()
	} else {
		it.narrow.skipTo(target)
		it.ord = it.narrow.currentDoc()
	}
}

func (it *daatPrefixPresenceIter) advance() {
	if it.ord != daatEOF {
		it.skipTo(it.ord + 1)
	}
}

func (it *daatPrefixPresenceIter) close() {
	it.narrow, it.wide = nil, nil
}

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
	clear(s.slots)
}

// daatPhraseIter intersects the slots of a multi-slot phrase before decoding
// positions. It latches only the current hit and its uncapped phrase frequency.
type daatPhraseIter struct {
	mixed      *daatPrefixPhrase
	cursors    []*phraseCursor
	scratch    *daatPositionScratch
	allow      Membership
	stop       func() bool
	strideStop bool
	ord        int64
	missDoc    int64 // last aligned document whose positions failed to match
	count      int
}

func (s *Segment) newDAATPhraseIter(slots []phraseSlot, scratch *daatPositionScratch, allow Membership) *daatPhraseIter {
	return s.newDAATPhraseIterUntil(slots, scratch, allow, nil)
}

func (s *Segment) newDAATPhraseIterUntil(slots []phraseSlot, scratch *daatPositionScratch, allow Membership, stop func() bool) *daatPhraseIter {
	it := &daatPhraseIter{
		stop: stop, cursors: make([]*phraseCursor, len(slots)), scratch: scratch, allow: allow, ord: -1, missDoc: -1,
	}
	ready := false
	defer func() {
		if !ready {
			it.close()
		}
	}()
	if !exactPhraseSlots(slots) {
		ready = it.initPrefixPhrase(s, slots)
		if !ready {
			return nil
		}
		return it
	}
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
func (it *daatPhraseIter) df() int {
	if it.mixed != nil {
		return it.mixed.slots[0].df
	}
	return it.cursors[0].df
}

func (it *daatPhraseIter) skipTo(target int64) {
	if it.ord < target {
		if it.mixed != nil {
			it.seekPrefixPhrase(target, false)
			return
		}
		it.cursors[0].skipTo(target)
		it.find()
	}
}

func (it *daatPhraseIter) advance() {
	if it.mixed != nil {
		if it.ord != daatEOF {
			it.seekPrefixPhrase(it.ord+1, false)
		}
		return
	}
	it.cursors[0].idx++
	it.find()
}

// probeDoc tests one admitted candidate. Slot seeks can establish a lower
// bound for the next match, but only target can require position decoding.
func (it *daatPhraseIter) probeDoc(target int64) (bool, int64) {
	if it.ord >= target {
		return it.ord == target && it.ord != daatEOF, it.ord
	}
	if it.missDoc == target {
		return false, target + 1
	}
	if it.mixed != nil {
		return it.seekPrefixPhrase(target, true)
	}
	for _, c := range it.cursors {
		doc := seekDAATSlot(c, target)
		if doc == daatEOF {
			it.ord = daatEOF
		}
		if doc != target {
			return false, doc
		}
	}
	if count := it.scratch.count(it.cursors); count > 0 {
		it.ord, it.count = target, count
		return true, target
	}
	it.missDoc = target
	return false, target + 1
}

func (it *daatPhraseIter) find() {
	it.ord = daatEOF
	anchor := it.cursors[0]
	if it.stop == nil {
		it.findBefore(anchor, anchor.df)
		return
	}
	if it.stop() {
		return
	}
	checkEvery := !it.strideStop || it.allow != nil
	iter := 0
nextDoc:
	for !anchor.atEnd() {
		if (checkEvery || iter&63 == 0) && it.stop() {
			return
		}
		iter++
		d := anchor.doc()
		if d == daatEOF {
			anchor.idx++
			continue
		}
		for _, c := range it.cursors[1:] {
			pd := seekDAATSlot(c, d)
			if pd == daatEOF {
				anchor.idx = anchor.df
				return
			}
			if pd != d {
				anchor.skipTo(pd)
				continue nextDoc
			}
		}
		if d == it.missDoc || !allowed(it.allow, d) {
			anchor.idx++
			continue
		}
		if count := it.scratch.count(it.cursors); count > 0 {
			it.ord, it.count = d, count
			return
		}
		anchor.idx++
	}
}

func (it *daatPhraseIter) findBefore(anchor *phraseCursor, end int) {
nextDoc:
	for anchor.idx < end {
		d := anchor.doc()
		if d == daatEOF {
			anchor.idx++
			continue
		}
		for _, c := range it.cursors[1:] {
			pd := seekDAATSlot(c, d)
			if pd == daatEOF {
				anchor.idx = anchor.df
				return
			}
			if pd != d {
				anchor.skipTo(pd)
				continue nextDoc
			}
		}
		if d == it.missDoc || !allowed(it.allow, d) {
			anchor.idx++
			continue
		}
		if count := it.scratch.count(it.cursors); count > 0 {
			it.ord, it.count = d, count
			return
		}
		anchor.idx++
	}
}

// Adjacent and small-stride hits advance directly inside the decoded block.
// For larger jumps or block crossings, let skipTo seek before decoding doc IDs.
func seekDAATSlot(c *phraseCursor, target int64) int64 {
	if uint(c.idx)/BlockSize == uint(c.curDocBlk) {
		slot := c.idx & (BlockSize - 1)
		end := min(c.blen, slot+5)
		if slot < end {
			docLimit := uint64(daatEOF)
			if c.loaded != nil {
				docLimit = uint64(c.loaded.docLimit)
			}
			for i, d := range c.buf.docs[slot:end] {
				if uint64(d) >= docLimit {
					c.idx = c.curDocBlk*BlockSize + slot + i
					goto slow
				}
				if d >= target {
					c.idx = c.curDocBlk*BlockSize + slot + i
					return d
				}
			}
			slot = end
		}
		c.idx = c.curDocBlk*BlockSize + slot
	}
slow:

	for {
		c.skipTo(target)
		doc := c.doc()
		if doc != daatEOF || c.atEnd() {
			return doc
		}
		// The decoded ordinal is unusable, but the directory can still
		// lead to a later slot or block. Keep the same seek target.
		c.idx++
	}
}

func (it *daatPhraseIter) close() { releasePhraseCursors(it.cursors) }

type daatKeyKind uint8

const (
	daatKeyPosting daatKeyKind = iota
	daatKeyPrefixPresence
	daatKeyPhrase
)

type daatKey struct {
	kind daatKeyKind
	text string
}

func daatClauseKey(c clause) daatKey {
	if c.kind == clauseTerm {
		return daatKey{kind: daatKeyPosting, text: c.terms[0]}
	}
	if len(c.phrase) == 1 {
		if c.phrase[0].star {
			return daatKey{kind: daatKeyPrefixPresence, text: c.phrase[0].term}
		}
		return daatKey{kind: daatKeyPosting, text: c.phrase[0].term}
	}
	return daatKey{kind: daatKeyPhrase, text: slotsKey(c.phrase)}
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

func (c *daatScoreClause) contribution(s *Segment, gs *globalStats, algo ScoreAlgo, d int64, avg float64, stop func() bool, scratch *daatPositionScratch) (float32, bool) {
	state, kind := c.state, c.kind
	if !state.hasIDF[kind] {
		n := s.N
		if gs != nil {
			n = gs.n
		}
		var df int
		var ok bool
		if kind == clauseTerm {
			if gs == nil {
				df, ok = state.it.df(), true
			} else {
				df, ok = gs.dfUntil(c.terms[0], stop)
			}
		} else if gs == nil {
			if len(c.phrase) > 1 && !exactPhraseSlots(c.phrase) {
				scratch.close()
			}
			s.visitPhraseUntil(c.phrase, stop, func(int64, int) { df++ })
			ok = stop == nil || !stop()
		} else {
			df, ok = gs.phraseDfWithScratch(c.phrase, stop, scratch)
		}
		if !ok {
			return 0, false
		}
		state.idf[kind], state.hasIDF[kind] = idfSquared(n, df), true
	}
	var tf int
	if kind == clauseTerm {
		tf = state.it.(*daatPostingIter).termTF()
	} else {
		tf = state.it.tf()
	}
	return c.weight * s.scoreTerm(algo, float64(tf), state.idf[kind], d, avg), true
}

func (s *Segment) searchBooleanDAAT(q BoolQuery, algo ScoreAlgo, k int, allow Membership, gs *globalStats) []Result {
	res, _ := s.searchBooleanDAATUntil(q, algo, k, allow, gs, nil)
	return res
}

func (s *Segment) searchBooleanDAATUntil(q BoolQuery, algo ScoreAlgo, k int, allow Membership, gs *globalStats, stop func() bool) ([]Result, error) {
	var streamDone <-chan struct{}
	if stop == nil && gs != nil && gs.idx != nil && gs.idx.streamDone != nil {
		streamDone = gs.idx.streamDone
	}
	if (stop != nil && stop()) || streamCanceled(streamDone) {
		return nil, errStreamStopped
	}
	scanStop, dfStop := stop, stop
	if scanStop == nil && streamDone != nil {
		scanStop = newPollStop(streamDone)
	}
	if _, mixed := positionalPrefixWorkers(q); mixed {
		h := newTopKHeap(k, s.N)
		s.scanBooleanDAATInto(q, algo, allow, gs, scanStop, dfStop, h, 0)
		if (stop != nil && stop()) || streamCanceled(streamDone) {
			return nil, errStreamStopped
		}
		return heapToResults(s, h), nil
	}
	var top daatTopK
	s.scanBooleanDAATCore(q, algo, allow, gs, scanStop, dfStop, nil, func(ord int64, score float32) {
		top.add(k, daatHit{ord: ord, score: score})
	})
	if (stop != nil && stop()) || streamCanceled(streamDone) {
		return nil, errStreamStopped
	}
	return top.results([]*Segment{s}), nil
}

// Multi-slot prefixes used to feed the dense heap in document order.
// Its score-only eviction can displace an earlier tie when a better hit
// arrives. A segment/ordinal tie-break in daatTopK changes that membership.
func (s *Segment) scanBooleanDAATInto(q BoolQuery, algo ScoreAlgo, allow Membership, gs *globalStats, stop, dfStop func() bool, h *topKHeap, si int) {
	s.scanBooleanDAATCore(q, algo, allow, gs, stop, dfStop, nil, func(ord int64, score float32) {
		h.Push(segKey(si, ord), -score)
	})
}

func (s *Segment) scanBooleanDAAT(q BoolQuery, algo ScoreAlgo, allow Membership, gs *globalStats, offer func(int64, float32)) {
	s.scanBooleanDAATUntil(q, algo, allow, gs, nil, offer)
}

func (s *Segment) scanBooleanDAATUntil(q BoolQuery, algo ScoreAlgo, allow Membership, gs *globalStats, stop func() bool, offer func(int64, float32)) {
	s.scanBooleanDAATIn(q, algo, allow, gs, stop, nil, offer)
}

// daatScanScratch reuses a worker's clause and cursor storage across segments.
// Clear references to the old segment before assigning the next one.
type daatScanScratch struct {
	states   []daatClauseState
	postings []daatPostingStorage
	prefixes []daatPrefixPresenceIter
	scorers  []daatScoreClause
	must     []daatIter
	should   daatUnionHeap
	mustNot  daatUnionHeap
}

// scanBooleanDAATIn owns one segment's cursors and position buffers. Only
// admitted hits request scores and populate the query's lazy DF caches.
func (s *Segment) scanBooleanDAATIn(q BoolQuery, algo ScoreAlgo, allow Membership, gs *globalStats, stop func() bool, work *daatScanScratch, offer func(int64, float32)) {
	s.scanBooleanDAATCore(q, algo, allow, gs, stop, stop, work, offer)
}

// scanBooleanDAATCore separates the single-goroutine segment scan predicate
// (scanStop, which may use a local strided poller) from the thread-safe DF
// predicate (dfStop, which may fan out across parallel phrase DF workers).
func (s *Segment) scanBooleanDAATCore(q BoolQuery, algo ScoreAlgo, allow Membership, gs *globalStats, stop, dfStop func() bool, work *daatScanScratch, offer func(int64, float32)) {
	if stop != nil && stop() {
		return
	}
	const (
		required = iota
		optional
		excluded
	)
	hasRequired := len(q.must) != 0
	n := len(q.must) + len(q.should) + len(q.mustNot)
	var smallKeys [8]daatKey
	var smallStates [len(smallKeys)]*daatClauseState
	keys, states := smallKeys[:0], smallStates[:0]
	var wide map[daatKey]*daatClauseState
	if n > len(smallKeys) {
		wide = make(map[daatKey]*daatClauseState, n)
		states = make([]*daatClauseState, 0, n)
	}
	var positions daatPositionScratch
	var must []daatIter
	var should, mustNot daatUnion
	var scorers []daatScoreClause
	var mustScorers int
	scorerCount := len(q.must) + len(q.should)
	if work == nil {
		scorers = make([]daatScoreClause, 0, scorerCount)
	} else {
		work.states = slices.Grow(work.states[:0], n)[:n]
		work.postings = slices.Grow(work.postings[:0], n)[:n]
		work.prefixes = slices.Grow(work.prefixes[:0], n)[:n]
		scorers = slices.Grow(work.scorers[:0], scorerCount)
		must = work.must[:0]
		should.entries, mustNot.entries = work.should[:0], work.mustNot[:0]
	}
	defer func() {
		positions.close()
		for _, state := range states {
			if state.it != nil {
				state.it.close()
			}
		}
		if work != nil {
			clear(work.states)
			clear(work.postings)
			clear(work.prefixes)
			clear(scorers[:cap(scorers)])
			clear(must[:cap(must)])
			clear(should.entries[:cap(should.entries)])
			clear(mustNot.entries[:cap(mustNot.entries)])
			work.scorers, work.must = scorers[:0], must[:0]
			work.should, work.mustNot = should.entries[:0], mustNot.entries[:0]
		}
	}()

	for role, clauses := range [...][]clause{q.must, q.should, q.mustNot} {
		for _, c := range clauses {
			if stop != nil && stop() {
				return
			}
			key := daatClauseKey(c)
			var state *daatClauseState
			if wide != nil {
				state = wide[key]
			} else if i := slices.Index(keys, key); i >= 0 {
				state = states[i]
			}
			if state == nil {
				var posting *daatPostingStorage
				if work == nil {
					state = &daatClauseState{}
				} else {
					state = &work.states[len(states)]
					posting = &work.postings[len(states)]
				}
				states = append(states, state)
				if wide != nil {
					wide[key] = state
				} else {
					keys = append(keys, key)
				}
				switch key.kind {
				case daatKeyPosting:
					if it := s.newDAATPostingIterIn(key.text, &positions, posting); it != nil {
						state.it = it
					}
				case daatKeyPrefixPresence:
					it := s.newDAATPrefixPresenceIterUntil(key.text, stop)
					if stop != nil && stop() {
						return
					}
					if it.df() != 0 {
						if work != nil {
							work.prefixes[len(states)-1] = it
							state.it = &work.prefixes[len(states)-1]
						} else {
							state.it = &it
						}
					}
				case daatKeyPhrase:
					if it := s.newDAATPhraseIterUntil(c.phrase, &positions, allow, stop); it != nil {
						it.strideStop = dfStop == nil && stop != nil
						state.it = it
					}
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
			if hasRequired && !primeDAATMust(must) {
				return
			}
		}
	}

	var matches []*daatClauseState
	var matchingScorers []int
	avg := gs.avgdl(s)
	emit := func(d int64) {
		if (dfStop != nil && dfStop()) || (len(mustNot.entries) != 0 && mustNot.contains(d)) {
			return
		}
		var score float32
		for i := range scorers[:mustScorers] {
			sc, ok := scorers[i].contribution(s, gs, algo, d, avg, dfStop, &positions)
			if !ok {
				return
			}
			score += sc
		}
		// For a SHOULD-driven candidate, seek already positioned this union.
		if len(should.entries) != 0 && (!hasRequired || should.probe(d, false)) {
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
				sc, ok := scorers[i].contribution(s, gs, algo, d, avg, dfStop, &positions)
				if !ok {
					return
				}
				score += sc
			}
		}
		if dfStop == nil || !dfStop() {
			offer(d, score)
		}
	}

	stride := dfStop == nil && stop != nil
	if hasRequired {
		// A phrase driver already applies membership before latching each hit.
		if _, phraseDriver := must[0].(*daatPhraseIter); phraseDriver {
			allow = nil
		}
		if stop != nil && len(must) == 2 {
			a, aPosting := must[0].(*daatPostingIter)
			b, bPosting := must[1].(*daatPostingIter)
			if aPosting && bPosting && a.loaded != nil && b.loaded != nil {
				intersectLoadedPair(a, b, allow, stop, emit)
				return
			}
		}
		intersectDAATCore(must, allow, stop, stride, emit)
	} else {
		for iter, target := 0, int64(0); ; iter++ {
			if stop != nil && (!stride || iter&63 == 0) && stop() {
				break
			}
			d := should.seek(target)
			if d == daatEOF {
				break
			}
			if allowed(allow, d) {
				emit(d)
			}
			target = d + 1
		}
	}
}

// Prime only the driver. On DF ties, start with a posting or presence cursor
// so positional followers can defer decoding until a candidate passes membership.
func primeDAATMust(iters []daatIter) bool {
	slices.SortStableFunc(iters, func(a, b daatIter) int {
		if diff := a.df() - b.df(); diff != 0 {
			return diff
		}
		_, aPhrase := a.(*daatPhraseIter)
		_, bPhrase := b.(*daatPhraseIter)
		switch {
		case aPhrase && !bPhrase:
			return 1
		case !aPhrase && bPhrase:
			return -1
		}
		return 0
	})
	driver := iters[0]
	driver.skipTo(0)
	return driver.doc() != daatEOF
}

// intersectLoadedPair keeps the two loaded cursor seeks concrete for streaming
// conjunctions. The same filters, score order, and exclusion walk power emit.
func intersectLoadedPair(a, b *daatPostingIter, allow Membership, stop func() bool, emit func(int64)) {
	for a.ord != daatEOF && !stop() {
		d := a.ord
		if next := b.seekLoaded(d); next != d {
			if next == daatEOF {
				return
			}
			a.seekLoaded(next)
			continue
		}
		if allowed(allow, d) {
			emit(d)
		}
		a.advance()
	}
}

func intersectDAAT(iters []daatIter, allow Membership, stop func() bool, emit func(int64)) {
	intersectDAATCore(iters, allow, stop, false, emit)
}

func intersectDAATCore(iters []daatIter, allow Membership, stop func() bool, stride bool, emit func(int64)) {
	driver := iters[0]
	var postingBuf [8]*daatPostingIter
	var prefixBuf [8]*daatPrefixPresenceIter
	var phraseBuf [8]*daatPhraseIter
	postings, prefixes, phrases := postingBuf[:0], prefixBuf[:0], phraseBuf[:0]
	for _, it := range iters[1:] {
		switch typed := it.(type) {
		case *daatPostingIter:
			postings = append(postings, typed)
		case *daatPrefixPresenceIter:
			prefixes = append(prefixes, typed)
		default:
			phrases = append(phrases, typed.(*daatPhraseIter))
		}
	}
	checkEvery := !stride || allow != nil
	iter := 0
nextDoc:
	for d := driver.doc(); d != daatEOF; d = driver.doc() {
		if stop != nil && (checkEvery || iter&63 == 0) && stop() {
			return
		}
		iter++
		for _, it := range postings {
			it.skipTo(d)
			if pd := it.doc(); pd != d {
				if pd == daatEOF {
					return
				}
				driver.skipTo(pd)
				continue nextDoc
			}
		}
		for _, it := range prefixes {
			it.skipTo(d)
			if pd := it.doc(); pd != d {
				if pd == daatEOF {
					return
				}
				driver.skipTo(pd)
				continue nextDoc
			}
		}
		if allowed(allow, d) {
			for _, it := range phrases {
				if matched, next := it.probeDoc(d); !matched {
					if next == daatEOF {
						return
					}
					driver.skipTo(next)
					continue nextDoc
				}
			}
			emit(d)
		}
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
	doc   int64 // lower bound on the next hit
	exact bool  // doc was latched when last probed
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
	if len(u.entries) <= daatUnionLinearLimit {
		first := int64(daatEOF)
		for i := range u.entries {
			entry := &u.entries[i]
			entry.doc = seekDAATIter(entry.state.it, target)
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
	}
}

func (u *daatUnion) contains(doc int64) bool { return u.probe(doc, true) }

// probe aligns optional or excluded clauses with an admitted candidate. An
// exclusion can stop at the first hit. Scoring needs to resolve every bound
// at target, including entries whose cursors are shared with another role.
func (u *daatUnion) probe(target int64, stopOnHit bool) bool {
	if len(u.entries) <= daatUnionLinearLimit {
		matched := false
		for i := range u.entries {
			entry := &u.entries[i]
			if entry.doc > target {
				continue
			}
			hit, next := probeDAATIter(entry.state.it, target)
			entry.doc = next
			if hit {
				if stopOnHit {
					return true
				}
				matched = true
			}
		}
		return matched
	}
	// Initial entries all have the same bound and already form a heap.
	for u.entries[0].doc <= target {
		root := &u.entries[0]
		// Unresolved bounds sort first at each ordinal. Once the root is
		// latched here, collectMatches can visit all hits at this ordinal.
		if root.doc == target && root.exact && root.state.it.doc() == target {
			return true
		}
		hit, next := probeDAATIter(root.state.it, target)
		root.doc, root.exact = next, hit
		heap.Fix(&u.entries, 0)
		if hit && stopOnHit {
			return true
		}
	}
	return false
}

func probeDAATIter(it daatIter, target int64) (bool, int64) {
	if phrase, ok := it.(*daatPhraseIter); ok {
		return phrase.probeDoc(target)
	}
	doc := seekDAATIter(it, target)
	return doc == target, doc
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

func (h daatUnionHeap) Len() int { return len(h) }
func (h daatUnionHeap) Less(i, j int) bool {
	if h[i].doc != h[j].doc {
		return h[i].doc < h[j].doc
	}
	return !h[i].exact && h[j].exact
}
func (h daatUnionHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *daatUnionHeap) Push(x any)   { *h = append(*h, x.(daatUnionEntry)) }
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

func (hit daatHit) better(other daatHit) bool {
	if hit.score != other.score {
		return hit.score > other.score
	}
	if hit.si != other.si {
		return hit.si < other.si
	}
	return hit.ord < other.ord
}

func (h daatTopK) Len() int           { return len(h) }
func (h daatTopK) Less(i, j int) bool { return h[j].better(h[i]) }
func (h daatTopK) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *daatTopK) Push(x any)        { *h = append(*h, x.(daatHit)) }
func (h *daatTopK) Pop() any {
	i := len(*h) - 1
	hit := (*h)[i]
	*h = (*h)[:i]
	return hit
}

// Grow only on admitted matches, even when LIMIT is larger than the segment.
// Break ties by segment and ordinal, independent of worker scheduling.
func (h *daatTopK) add(k int, hit daatHit) {
	if len(*h) < k {
		*h = append(*h, hit)
		heap.Fix(h, len(*h)-1)
	} else if hit.better((*h)[0]) {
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
		n := len(*h) - 1
		h.Swap(0, n)
		hit := (*h)[n]
		*h = (*h)[:n]
		if n > 0 {
			heap.Fix(h, 0) // heap.Pop would box the hit
		}
		s := segments[hit.si]
		results[i] = Result{Pk: s.pk(hit.ord), Score: hit.score, Include: s.decodeInclude(hit.ord)}
	}
	return results
}

func (idx *Index) daatAllow(si int, filter *prefilter) Membership {
	allow := mkAllow(idx.segments[si], filter)
	if idx.liveOrd[si] != nil {
		return andAllow(allow, &livenessMembership{idx: idx, si: si})
	}
	return allow
}

func (idx *Index) searchBooleanDAAT(q BoolQuery, algo ScoreAlgo, k int, filter *prefilter, gs *globalStats) ([]Result, error) {
	done := idx.streamDone
	if streamCanceled(done) {
		return nil, errStreamStopped
	}
	var top daatTopK
	workers := idx.daatWorkers(q)
	if _, mixed := positionalPrefixWorkers(q); mixed {
		// Keep the dense visit order across segments too. Only the nested
		// DF pass runs in parallel, after releasing the scan's positions.
		gs.prefixDFWorkers = workers
		h := newTopKHeap(k, idx.globalN)
		if c, ok := singleBooleanPhrase(q); ok {
			handled, err := idx.collectPrefixPhrase(c, algo, filter, gs, workers, nil, h)
			if err != nil {
				return nil, err
			}
			if handled {
				return idx.mergeTopK([]*topKHeap{h}, k), nil
			}
		}
		segStop := newPollStop(done)
		for si, seg := range idx.segments {
			if streamCanceled(done) {
				return nil, errStreamStopped
			}
			seg.scanBooleanDAATInto(q, algo, idx.daatAllow(si, filter), gs, segStop, nil, h, si)
		}
		if streamCanceled(done) {
			return nil, errStreamStopped
		}
		return idx.mergeTopK([]*topKHeap{h}, k), nil
	}
	gs.parallelPhraseDF = true
	if workers == 1 {
		segStop := newPollStop(done)
		for si, seg := range idx.segments {
			if streamCanceled(done) {
				return nil, errStreamStopped
			}
			seg.scanBooleanDAATCore(q, algo, idx.daatAllow(si, filter), gs, segStop, nil, nil, func(ord int64, score float32) {
				top.add(k, daatHit{si: si, ord: ord, score: score})
			})
		}
		if streamCanceled(done) {
			return nil, errStreamStopped
		}
		return top.results(idx.segments), nil
	}

	gs.phraseDFReserved = workers - 1
	gs.phraseDFSlots = daatPhraseSlots(q)
	const maxBatchSize = 64
	batchSize := min(maxBatchSize, max(1, k/workers))
	var mu sync.Mutex
	merge := func(batch []daatHit) daatHit {
		mu.Lock()
		defer mu.Unlock()
		for _, hit := range batch {
			top.add(k, hit)
		}
		if len(top) == k {
			return top[0]
		}
		return daatHit{score: float32(math.Inf(-1)), si: math.MaxInt}
	}
	type workerState struct {
		batch []daatHit
		floor daatHit
	}
	states := make([]workerState, workers)
	batches := make([]daatHit, workers*batchSize)
	for w := range states {
		start, end := w*batchSize, (w+1)*batchSize
		states[w] = workerState{
			batch: batches[start:start:end],
			floor: daatHit{score: float32(math.Inf(-1)), si: math.MaxInt},
		}
	}
	fanOutSegments(len(idx.segments), workers, func(w, si int) {
		if streamCanceled(done) {
			return
		}
		state := &states[w]
		segStop := newPollStop(done)
		idx.segments[si].scanBooleanDAATCore(q, algo, idx.daatAllow(si, filter), gs, segStop, nil, nil, func(ord int64, score float32) {
			hit := daatHit{si: si, ord: ord, score: score}
			// The root can only improve after the heap fills. An equal score
			// can still compete if it precedes the cached root's ordinal.
			if !hit.better(state.floor) {
				return
			}
			state.batch = append(state.batch, hit)
			if len(state.batch) == cap(state.batch) {
				state.floor = merge(state.batch)
				state.batch = state.batch[:0]
			}
		})
	})
	if streamCanceled(done) {
		return nil, errStreamStopped
	}
	for _, state := range states {
		if len(state.batch) != 0 {
			merge(state.batch)
		}
	}
	return top.results(idx.segments), nil
}
