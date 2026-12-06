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
	flat   *termPostings
	loaded *phraseCursor
	idx    int
	ord    int64
}

func (s *Segment) newDAATPostingIter(term string) *daatPostingIter {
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
	return &daatPostingIter{loaded: c, ord: -1}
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
		return len(it.loaded.positions())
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

// daatPhraseIter intersects the slots of a multi-slot phrase before decoding
// positions. It latches only the current hit and its uncapped phrase frequency.
type daatPhraseIter struct {
	cursors []*phraseCursor
	probes  []phrasePositionProbe
	ord     int64
	count   int
}

func (s *Segment) newDAATPhraseIter(slots []phraseSlot) *daatPhraseIter {
	it := &daatPhraseIter{cursors: make([]*phraseCursor, len(slots)), ord: -1}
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
	it.probes = make([]phrasePositionProbe, len(slots)-1)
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
		for i, c := range it.cursors[1:] {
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
			it.probes[i] = phrasePositionProbe{cursor: c, off: c.off}
		}
		if count := countPhrasePositions(anchor.positions(), anchor.off, it.probes); count > 0 {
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
	it     daatIter
	roles  uint8
	idf    [2]float64 // separate term and phrase statistics for a shared posting
	hasIDF [2]bool
}

type daatScoreClause struct {
	clause
	state *daatClauseState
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

// searchBooleanDAAT owns each distinct iterator for the duration of the search.
// Probe order is independent of score order. Only admitted hits request scoring
// statistics, so an exclusion-only clause never triggers a global DF scan.
func (s *Segment) searchBooleanDAAT(q BoolQuery, algo ScoreAlgo, k int, allow Membership, gs *globalStats) []Result {
	const (
		required = iota
		optional
		excluded
	)
	n := len(q.must) + len(q.should) + len(q.mustNot)
	states := make(map[daatKey]*daatClauseState, n)
	defer func() {
		for _, state := range states {
			if state.it != nil {
				state.it.close()
			}
		}
	}()

	var probes [3][]daatIter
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
					if it := s.newDAATPostingIter(key.text); it != nil {
						state.it = it
					}
				} else if it := s.newDAATPhraseIter(c.phrase); it != nil {
					state.it = it
				}
			}
			if state.it == nil {
				if role == required {
					return nil
				}
				continue
			}
			mask := uint8(1 << role)
			if state.roles&mask == 0 {
				probes[role] = append(probes[role], state.it)
				state.roles |= mask
			}
			if role != excluded {
				scorers = append(scorers, daatScoreClause{clause: c, state: state})
			}
		}
		if role == required {
			slices.SortStableFunc(probes[required], func(a, b daatIter) int { return a.df() - b.df() })
			for _, it := range probes[required] {
				it.skipTo(0)
				if it.doc() == daatEOF {
					return nil
				}
			}
		}
	}

	var top daatTopK
	avg := gs.avgdl(s)
	emit := func(d int64) {
		if !allowed(allow, d) {
			return
		}
		for _, it := range probes[excluded] {
			it.skipTo(d)
			if it.doc() == d {
				return
			}
		}
		if len(probes[required]) != 0 {
			for _, it := range probes[optional] {
				it.skipTo(d)
			}
		}
		var score float32
		for _, c := range scorers {
			if c.state.it.doc() == d {
				score += c.contribution(s, gs, algo, d, avg)
			}
		}
		top.add(k, daatHit{ord: d, score: score})
	}

	if len(probes[required]) != 0 {
		intersectDAAT(probes[required], emit)
	} else {
		mergeDAAT(probes[optional], emit)
	}
	return top.results(s)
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

func mergeDAAT(iters []daatIter, emit func(int64)) {
	active := iters[:0]
	d := int64(daatEOF)
	for _, it := range iters {
		it.skipTo(0)
		if pd := it.doc(); pd != daatEOF {
			active = append(active, it)
			d = min(d, pd)
		}
	}
	iters = active
	if len(iters) > 8 {
		h := daatMergeHeap(iters)
		heap.Init(&h)
		for d := h[0].doc(); d != daatEOF; d = h[0].doc() {
			emit(d)
			for h[0].doc() == d {
				h[0].advance()
				heap.Fix(&h, 0)
			}
		}
		return
	}
	for d != daatEOF {
		emit(d)
		next := int64(daatEOF)
		for _, it := range iters {
			pd := it.doc()
			if pd == d {
				it.advance()
				pd = it.doc()
			}
			next = min(next, pd)
		}
		d = next
	}
}

type daatMergeHeap []daatIter

func (h daatMergeHeap) Len() int           { return len(h) }
func (h daatMergeHeap) Less(i, j int) bool { return h[i].doc() < h[j].doc() }
func (h daatMergeHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *daatMergeHeap) Push(x any)        { *h = append(*h, x.(daatIter)) }
func (h *daatMergeHeap) Pop() any {
	i := len(*h) - 1
	it := (*h)[i]
	(*h)[i] = nil
	*h = (*h)[:i]
	return it
}

type daatHit struct {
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
// Strict score comparisons and ordinal-order admission match searchBooleanFull.
func (h *daatTopK) add(k int, hit daatHit) {
	if len(*h) < k {
		*h = append(*h, hit)
		heap.Fix(h, len(*h)-1)
	} else if hit.score > (*h)[0].score {
		(*h)[0] = hit
		heap.Fix(h, 0)
	}
}

func (h *daatTopK) results(s *Segment) []Result {
	results := make([]Result, len(*h))
	for i := len(results) - 1; i >= 0; i-- {
		hit := heap.Pop(h).(daatHit)
		results[i] = Result{Pk: s.pk(hit.ord), Score: hit.score, Include: s.decodeInclude(hit.ord)}
	}
	return results
}
