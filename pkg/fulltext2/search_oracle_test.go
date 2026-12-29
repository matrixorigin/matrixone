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

import "github.com/matrixorigin/matrixone/pkg/vectorindex"

// One-segment forms of the heap-filling searches, returning decoded results.

func (s *Segment) searchBooleanFull(q BoolQuery, algo ScoreAlgo, k int, allow Membership, gs *globalStats) ([]Result, error) {
	if s.N == 0 || k <= 0 {
		return nil, nil
	}
	h := newTopKHeap(k, s.N)
	if err := s.searchBooleanFullInto(q, algo, allow, gs, h, 0); err != nil {
		return nil, err
	}
	return heapToResults(s, h), nil
}

func (s *Segment) searchConjunctiveTerms(clauses []clause, algo ScoreAlgo, k int, allow Membership, gs *globalStats) []Result {
	h := newTopKHeap(k, s.N)
	_ = s.searchConjunctiveTermsInto(clauses, algo, k, allow, gs, h, 0, nil)
	return heapToResults(s, h)
}

func (s *Segment) searchWAND(clauses []clause, algo ScoreAlgo, k int, allow Membership, gs *globalStats) []Result {
	h := newTopKHeap(k, s.N)
	_ = s.searchWANDInto(clauses, algo, k, allow, gs, h, 0, nil)
	return heapToResults(s, h)
}

// topKResults returns the top-k results ordered by score descending. Equal scores are
// equally relevant, so their relative order is unspecified (SQL LIMIT over a tied ORDER
// BY key is itself unspecified) — we do NOT impose an arbitrary pk tie-break, which would
// force a sortKey string alloc for every matched doc (the alloc storm that dominated the
// CPU/GC profile of a query matching far more than k docs, e.g. a common single-term NL
// phrase or a boolean union).
//
// Selection is a bounded SoA FastMaxHeap keyed by result index with distance = -score:
// keeping the k smallest distances yields the k highest scores in O(n) with ZERO
// per-candidate allocation. Pop returns largest-distance (lowest-score) first, so
// filling the output back-to-front lands it in score-descending order.
func topKResults(results []Result, k int) []Result {
	if k <= 0 || len(results) == 0 {
		return nil
	}
	if k > len(results) {
		k = len(results)
	}
	keysBuf := make([]int64, k)
	distsBuf := make([]float32, k)
	h := vectorindex.NewFastMaxHeap[float32, int64](k, keysBuf, distsBuf)
	for i := range results {
		h.Push(int64(i), -results[i].Score)
	}
	out := make([]Result, k)
	for i := k - 1; i >= 0; i-- {
		idx, _, ok := h.Pop()
		if !ok { // fewer than k live entries (e.g. duplicate pushes were bounded out)
			return out[i+1:]
		}
		out[i] = results[idx]
	}
	return out
}

// evalClause returns the weighted (doc ord → score) contribution of one clause.
// A present doc is always a key (even at score 0, so MUST/presence is exact); an
// absent term yields an empty map. The clause weight (> < ~) scales the result.
// Term / prefix / phrase clauses all score with the global corpus idf (gs) — a phrase
// clause via the cross-segment phrase df (gs.phraseDf), so ranking is consistent
// across a base + CDC tail.
//
// scored=false skips the per-doc score computation (idf + scoreTerm) and returns a
// presence-only map (all 0 values). MUST-NOT clauses use this: only the ord set is read
// there, so scoring every doc of a common negated term (e.g. `-the`) was wasted work.
func (s *Segment) evalClause(c clause, algo ScoreAlgo, avgDocLen float64, gs *globalStats, scored bool) (map[int64]float32, error) {
	raw := make(map[int64]float32)
	switch c.kind {
	case clauseTerm:
		if pl, ok := s.lookup(c.terms[0]); ok {
			docs := pl.materializeDocIDs()
			if !scored {
				for _, ord := range docs {
					raw[ord] = 0
				}
				break
			}
			idf2 := gs.idfFor(s, c.terms[0], pl)
			tfs := pl.materializeTfs()
			for i, ord := range docs {
				// tf-aware BM25 (real within-doc occurrence count). Classic fulltext scores
				// boolean matches with tf≡1, but ONLY because its SQL retrieval collapses
				// GROUP BY doc_id to avoid a JOIN row blow-up (sql.go:493-496) — a
				// restriction fulltext2's in-memory scorer does not have. Keeping tf gives
				// better ranking among matched docs (BM25 saturation, k1, tames repetition)
				// and tighter WAND max-impact bounds. This is an intentional divergence.
				raw[ord] = s.scoreTerm(algo, float64(tfs[i]), idf2, ord, avgDocLen)
			}
		}
	case clausePhrase:
		var hits []docTf
		if gs != nil {
			hits = gs.phraseHits(s, c.phrase) // memoized; shared with gs.phraseDf
		} else {
			hits = s.matchPhrase(c.phrase)
		}
		if !scored {
			for _, h := range hits {
				raw[h.ord] = 0
			}
			break
		}
		idf2 := gs.phraseIdfFor(s, c.phrase, len(hits))
		for _, h := range hits {
			// tf-aware: real phrase-occurrence count (see clauseTerm for why fulltext2 keeps
			// tf where classic's SQL forced tf≡1).
			raw[h.ord] = s.scoreTerm(algo, float64(h.tf), idf2, h.ord, avgDocLen)
		}
	case clausePrefix:
		err := s.forEachPrefixPosting(c.terms[0], func(t string, pl *termPostings) {
			// Combined impact = MAX over expanded terms (§6).
			docs := pl.materializeDocIDs()
			if !scored {
				for _, ord := range docs {
					raw[ord] = 0
				}
				return
			}
			idf2 := gs.idfFor(s, t, pl)
			tfs := pl.materializeTfs()
			for i, ord := range docs {
				sc := s.scoreTerm(algo, float64(tfs[i]), idf2, ord, avgDocLen)
				if cur, seen := raw[ord]; !seen || sc > cur {
					raw[ord] = sc
				}
			}
		})
		if err != nil {
			return nil, err
		}
	case clauseGroup:
		for _, ch := range c.children { // OR of children, score = MAX (§6)
			m, err := s.evalClause(ch, algo, avgDocLen, gs, scored)
			if err != nil {
				return nil, err
			}
			for ord, sc := range m {
				if cur, seen := raw[ord]; !seen || sc > cur {
					raw[ord] = sc
				}
			}
		}
	}
	if c.weight != 1.0 {
		for ord := range raw {
			raw[ord] *= c.weight
		}
	}
	return raw, nil
}
