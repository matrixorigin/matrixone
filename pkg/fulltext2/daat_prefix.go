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
	"cmp"
	"slices"
	"sort"

	"github.com/blevesearch/vellum"
)

// A mixed phrase keeps one prefix cursor per occurrence, even for repeated
// terms. Each scan may need one extra union to resolve a duplicate-position
// anchor. Reserve one nested DF walk for streaming. Ranked queries reverse
// the roles: one ordered scan and parallel DF walks. Each DF walk needs
// at most the widest clause plus one anchor, no more than a full scan.
func positionalPrefixWorkers(q BoolQuery) (int, bool) {
	total, widest := 0, 0
	for _, clauses := range [...][]clause{q.must, q.should, q.mustNot} {
		for _, c := range clauses {
			if c.kind != clausePhrase || len(c.phrase) < 2 {
				continue
			}
			width := 0
			for _, sl := range c.phrase {
				if sl.star {
					width++
				}
			}
			total += width
			widest = max(widest, width)
		}
	}
	if total == 0 {
		return 0, false
	}
	return (concurrentPrefixSlots - widest - 1) / (total + lonePrefixWidth(q) + 1), true
}

// Check every segment before emitting any hit. The wide prefix fallback
// retains a segment-sized bitmap, so it cannot run inside a DAAT worker.
func positionalPrefixesFit(q BoolQuery, segments []*Segment, done <-chan struct{}) bool {
	workers, mixed := positionalPrefixWorkers(q)
	if !mixed {
		return true
	}
	if workers < 1 {
		return false
	}
	for _, clauses := range [...][]clause{q.must, q.should, q.mustNot} {
		for _, c := range clauses {
			for _, sl := range c.phrase {
				if !sl.star {
					continue
				}
				for _, seg := range segments {
					if streamCanceled(done) || !seg.prefixFitsDAAT(sl.term, done) {
						return false
					}
				}
			}
		}
	}
	return true
}

func (s *Segment) prefixFitsDAAT(prefix string, done <-chan struct{}) bool {
	if s.dict == nil {
		i := sort.SearchStrings(s.sortedTerms, prefix) + maxPrefixPostingCursors
		return i >= len(s.sortedTerms) || !hasPrefix(s.sortedTerms[i], prefix)
	}
	it, ok, err := s.dict.prefixIter(prefix)
	if !ok || err != nil {
		return err == nil
	}
	defer func() { _ = it.Close() }()
	for i := range maxPrefixPostingCursors {
		if i%64 == 0 && streamCanceled(done) {
			return false
		}
		if err := it.Next(); err != nil {
			return err == vellum.ErrIteratorDone
		}
	}
	return false
}

type daatPrefixPhrase struct {
	seg       *Segment
	slots     []phraseCursorSlot
	uncertain bool
	anchor    int
}

func (it *daatPhraseIter) initPrefixPhrase(seg *Segment, slots []phraseSlot) bool {
	p := &daatPrefixPhrase{seg: seg, slots: make([]phraseCursorSlot, len(slots))}
	it.mixed = p
	for i, sl := range slots {
		if sl.star {
			c := seg.newPrefixSlotCursorUntil(sl.term, it.stop)
			if len(c.subs) == 0 {
				return false
			}
			p.slots[i] = phraseCursorSlot{c, sl, c.df, i}
			p.uncertain = p.uncertain || len(c.subs) > 1
		} else {
			c := seg.newPhraseCursor(sl.term)
			if c == nil {
				return false
			}
			it.cursors[i] = c
			p.slots[i] = phraseCursorSlot{c, sl, c.df, i}
		}
	}
	slices.SortStableFunc(p.slots, func(a, b phraseCursorSlot) int { return a.df - b.df })
	return true
}

// A probe may only decode the requested document. A driver can continue
// seeking until it finds the first admitted hit.
func (it *daatPhraseIter) seekPrefixPhrase(target int64, probe bool) (bool, int64) {
	slots := it.mixed.slots
next:
	for target < daatEOF && (it.stop == nil || !it.stop()) {
		for i := range slots {
			c := &slots[i]
			var d int64
			if exact, ok := c.phraseDocCursor.(*phraseCursor); ok {
				d = seekDAATSlot(exact, target)
			} else {
				c.skipTo(target)
				d = c.currentDoc()
			}
			if d == daatEOF {
				break next
			}
			if d != target {
				if probe {
					return false, d
				}
				target = d
				if i != 0 {
					continue next
				}
			}
		}
		if target != it.missDoc && (probe || allowed(it.allow, target)) {
			if tf := it.mixed.count(it.scratch, it.stop); tf > 0 {
				it.ord, it.count = target, tf
				return true, target
			}
			it.missDoc = target
		}
		target++
		if probe {
			return false, target
		}
	}
	it.ord = daatEOF
	return false, daatEOF
}

func (p *daatPrefixPhrase) positions(i int, buf **phrasePositionBuf) []int32 {
	if c, ok := p.slots[i].phraseDocCursor.(*phraseCursor); ok {
		return c.positionsInto(buf)
	}
	if *buf == nil {
		*buf = phrasePositionPool.Get().(*phrasePositionBuf)
	}
	b := *buf
	b.pos = p.slots[i].phraseDocCursor.(*prefixSlotCursor).positionsInto(b.pos)
	return b.pos
}

// Decode into the same per-slot buffers used by exact phrases. No cursor
// retains positions while a sibling clause or a nested DF walk runs.
func (p *daatPrefixPhrase) count(s *daatPositionScratch, stop func() bool) int {
	n := len(p.slots)
	s.grow(n)
	if n == 2 {
		// Match the exact-phrase pair path without building probe records.
		a := p.positions(0, &s.slots[0])
		if len(a) == 0 || (stop != nil && stop()) {
			return 0
		}
		b := p.positions(1, &s.slots[1])
		if p.uncertain && (hasDuplicatePositions(a) || hasDuplicatePositions(b)) {
			p.anchor = p.seg.phrasePositionAnchor(p.slots, stop)
			p.uncertain = false
			if stop != nil && stop() {
				return 0
			}
		}
		if p.anchor == 1 {
			return countPhrasePair(b, p.slots[1].slot.off, a, p.slots[0].slot.off)
		}
		return countPhrasePair(a, p.slots[0].slot.off, b, p.slots[1].slot.off)
	}
	if len(s.probes) < n {
		s.probes = make([]phrasePositionProbe, n)
	}
	lists := s.probes[:n]
	defer clear(lists)
	for i, slot := range p.slots {
		if stop != nil && stop() {
			return 0
		}
		pos := p.positions(i, &s.slots[i])
		if len(pos) == 0 {
			return 0
		}
		lists[i] = phrasePositionProbe{positions: pos, off: slot.slot.off}
	}
	if p.uncertain && hasDuplicatePhrasePositions(lists[0].positions, lists[1:]) {
		p.anchor = p.seg.phrasePositionAnchor(p.slots, stop)
		if stop != nil && stop() {
			return 0
		}
		p.uncertain = false
	}
	lists[0], lists[p.anchor] = lists[p.anchor], lists[0]
	return countPhrasePositions(lists[0].positions, lists[0].off, lists[1:])
}

// A single scoring phrase needs its live DF before the first heap push.
// Keep one bounded batch per worker during that parallel count. Sparse
// phrases can then replay the hits in dense order without opening the
// postings twice. On overflow only the DF is reused by the ordered scan.
func (idx *Index) collectPrefixPhrase(c clause, algo ScoreAlgo, filter *prefilter, gs *globalStats, workers int, stop func() bool, h *topKHeap) (bool, error) {
	var streamDone <-chan struct{}
	if stop == nil {
		streamDone = idx.streamDone
	}
	if (stop != nil && stop()) || streamCanceled(streamDone) {
		return false, errStreamStopped
	}
	const batchSize = 64
	type batch struct {
		df   int
		hits [batchSize]docTf // ord holds the packed segment/ordinal key
	}
	batches := make([]batch, workers)
	fanOutSegments(len(idx.segments), workers, func(w, si int) {
		segStop := stop
		if segStop == nil && streamDone != nil {
			segStop = newPollStop(streamDone)
		}
		if segStop != nil && segStop() {
			return
		}
		b := &batches[w]
		idx.segments[si].visitPhraseUntil(c.phrase, segStop, func(ord int64, tf int) {
			if !idx.isLive(si, ord) {
				return
			}
			if b.df < batchSize {
				b.hits[b.df] = docTf{segKey(si, ord), tf}
			}
			b.df++
		})
	})
	// Never publish a partial DF to gs.phraseDfCache when cancelled.
	if (stop != nil && stop()) || streamCanceled(streamDone) {
		return false, errStreamStopped
	}
	df, overflow := 0, false
	for i := range batches {
		df += batches[i].df
		overflow = overflow || batches[i].df > batchSize
	}
	if overflow {
		// All workers have joined and the ranked scan has not started.
		gs.phraseDfCache[slotsKey(c.phrase)] = df
		return false, nil
	}
	hits := make([]docTf, 0, df)
	for i := range batches {
		hits = append(hits, batches[i].hits[:batches[i].df]...)
	}
	slices.SortFunc(hits, func(a, b docTf) int { return cmp.Compare(a.ord, b.ord) })
	idf := idfSquared(gs.n, df)
	last := -1
	var allow Membership
	for i, hit := range hits {
		if i&255 == 0 && ((stop != nil && stop()) || streamCanceled(streamDone)) {
			return false, errStreamStopped
		}
		si, ord := splitSegKey(hit.ord)
		if si != last {
			allow, last = mkAllow(idx.segments[si], filter), si
		}
		if allowed(allow, ord) {
			score := 0 + c.weight*idx.segments[si].scoreTerm(algo, float64(hit.tf), idf, ord, gs.avgDocLen)
			h.Push(hit.ord, -score)
		}
	}
	if (stop != nil && stop()) || streamCanceled(streamDone) {
		return false, errStreamStopped
	}
	return true, nil
}
