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
	"slices"
	"sort"

	"github.com/blevesearch/vellum"
)

// A mixed phrase keeps one prefix cursor per occurrence, even for repeated
// terms. Each scan may need one extra union to resolve a duplicate-position
// anchor. Reserve the same headroom for the serial, nested phrase DF walk.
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

// Decode into the same per-slot buffers used by exact phrases. No cursor
// retains positions while a sibling clause or a nested DF walk runs.
func (p *daatPrefixPhrase) count(s *daatPositionScratch, stop func() bool) int {
	n := len(p.slots)
	s.grow(n)
	if len(s.probes) < n {
		s.probes = make([]phrasePositionProbe, n)
	}
	lists := s.probes[:n]
	defer clear(lists)
	for i, slot := range p.slots {
		if stop != nil && stop() {
			return 0
		}
		var pos []int32
		switch c := slot.phraseDocCursor.(type) {
		case *phraseCursor:
			pos = c.positionsInto(&s.slots[i])
		case *prefixSlotCursor:
			if s.slots[i] == nil {
				s.slots[i] = phrasePositionPool.Get().(*phrasePositionBuf)
			}
			buf := s.slots[i]
			buf.pos = c.positionsInto(buf.pos)
			pos = buf.pos
		}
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
