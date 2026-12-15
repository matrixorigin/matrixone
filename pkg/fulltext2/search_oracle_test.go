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
	s.searchConjunctiveTermsInto(clauses, algo, k, allow, gs, h, 0, nil)
	return heapToResults(s, h)
}

func (s *Segment) searchWAND(clauses []clause, algo ScoreAlgo, k int, allow Membership, gs *globalStats) []Result {
	h := newTopKHeap(k, s.N)
	s.searchWANDInto(clauses, algo, k, allow, gs, h, 0, nil)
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
