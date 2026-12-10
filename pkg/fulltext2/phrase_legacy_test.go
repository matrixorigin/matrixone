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
	"math/bits"
	"slices"
	"sort"
)

// matchPhraseFallback is the materialize-then-probe evaluator: it resolves each slot to
// doc-sorted postings, anchors on the rarest, and intersects their positions. It
// models the single-slot and star-slot cases (a lone star slot is presence-only via a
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
// is the materializing reference for embedded prefix phrases.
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

// boundedTopK is the legacy eager heap used by the materializing benchmark.
type topKItem struct {
	pk      any
	score   float32
	include []any // INCLUDE values carried for a covering query (nil when no INCLUDE columns)
}

type boundedTopK struct {
	k int
	h []topKItem
}

// newBoundedTopK does NOT pre-allocate a cap-k backing array: push grows h lazily and
// never past k items, so the heap is bounded by min(k, #matches) — an absurd pushed
// LIMIT (e.g. 5e8) on a query matching a handful of docs costs a handful of slots, not
// a k-sized (multi-GB) allocation.
func newBoundedTopK(k int) *boundedTopK { return &boundedTopK{k: k} }

func (b *boundedTopK) len() int { return len(b.h) }

func (b *boundedTopK) push(pk any, score float32, include []any) {
	if b.k <= 0 {
		return
	}
	if len(b.h) < b.k {
		b.h = append(b.h, topKItem{pk, score, include})
		for i := len(b.h) - 1; i > 0; {
			p := (i - 1) / 2
			if b.h[p].score <= b.h[i].score {
				break
			}
			b.h[p], b.h[i] = b.h[i], b.h[p]
			i = p
		}
		return
	}
	if score <= b.h[0].score {
		return // not better than the current k-th best
	}
	b.h[0] = topKItem{pk, score, include}
	n := len(b.h)
	for i := 0; ; {
		l, r, s := 2*i+1, 2*i+2, i
		if l < n && b.h[l].score < b.h[s].score {
			s = l
		}
		if r < n && b.h[r].score < b.h[s].score {
			s = r
		}
		if s == i {
			break
		}
		b.h[s], b.h[i] = b.h[i], b.h[s]
		i = s
	}
}

// resultsDescScaled returns the retained items as Results in score-descending order,
// each partial score multiplied by scale (the idf² deferred out of the ranking).
func (b *boundedTopK) resultsDescScaled(scale float32) []Result {
	out := make([]Result, len(b.h))
	for i := range b.h {
		out[i] = Result{Pk: b.h[i].pk, Score: b.h[i].score * scale, Include: b.h[i].include}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Score > out[j].Score })
	return out
}
