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
	"math/bits"
	"slices"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/monlp/tokenizer"
)

// docBitset is a dense per-doc-ord bitset (doc ords are dense in [0, N) per segment),
// used by the boolean evaluator instead of map[int64]struct{} — no rehash, ~1/64 the
// memory, and forEach yields ords ascending.
type docBitset []uint64

func newDocBitset(n int) docBitset { return make(docBitset, (n+63)/64) }

// live reports whether ord is set in a liveness bitmap; a nil bitmap is a fully live
// segment, and an ord outside the bitmap is not live.
func (b docBitset) live(ord int64) bool {
	if b == nil {
		return true
	}
	return ord >= 0 && int(ord>>6) < len(b) && b[ord>>6]&(uint64(1)<<(uint(ord)&63)) != 0
}
func (b docBitset) set(i int)      { b[i>>6] |= uint64(1) << (uint(i) & 63) }
func (b docBitset) get(i int) bool { return b[i>>6]&(uint64(1)<<(uint(i)&63)) != 0 }

// forEach calls f with each set bit index, ascending.
func (b docBitset) forEach(f func(int)) {
	for w, word := range b {
		base := w << 6
		for word != 0 {
			f(base + bits.TrailingZeros64(word))
			word &= word - 1
		}
	}
}

// Boolean-mode search (MATCH … AGAINST('…' IN BOOLEAN MODE)).
//
// MatrixOne/MySQL boolean semantics, mapped onto the positional segment:
//   - +clause  → MUST   (AND): the doc must contain it.
//   - -clause  → MUST NOT (the doc must not contain it).
//   - >clause  → SHOULD, impact ×1.1 (boost).
//   - <clause  → SHOULD, impact ×0.9 (demote).
//   - ~clause  → ADJUST, impact ×−1.0: present ⇒ LOWERS the score but does NOT
//     by itself include the doc (a noise-word penalty).
//   - clause   → SHOULD (OR): contributes to the score; at least one SHOULD (or
//     MUST) must match.
//
// A clause is a single TERM, a contiguous "PHRASE", a word* PREFIX, or a ( )
// GROUP whose score is the MAX of its child sub-scorers (§6) and whose presence
// is the union of its children (OR). Groups nest and may carry any prefix.
//
// This engine owns EXECUTION; the query front-end (fulltext.ParsePattern →
// operator tree) is reused at plugin-integration time and translated into these
// clauses. ParseBoolean here is the self-contained parser used to exercise the
// evaluator directly, tokenizing with the index's tokenizer for consistency with
// the build.

type clauseKind int

const (
	clauseTerm   clauseKind = iota // a single term
	clausePhrase                   // a contiguous phrase of terms
	clausePrefix                   // a word* prefix (terms[0] is the prefix)
	clauseGroup                    // ( ) — OR of children, score = max child
)

// Impact multipliers for the > < ~ weight operators (§6).
const (
	weightGreater = 1.1
	weightLess    = 0.9
	weightTilde   = -1.0
)

type clause struct {
	kind     clauseKind
	terms    []string     // leaf (term / prefix)
	phrase   []phraseSlot // clausePhrase: positional (byte-offset) slots
	children []clause     // group
	weight   float32      // impact multiplier (1.0 default; > < ~ change it)
}

// BoolQuery is a parsed boolean-mode query. adjust holds the ~ clauses, which
// adjust score without driving inclusion.
type BoolQuery struct {
	must    []clause // +
	mustNot []clause // -
	should  []clause // bare / > / <
	adjust  []clause // ~
	// dfCutoff is the per-query high-df term cutoff for the ranked bag-of-words path
	// (fulltext2_search_df_cutoff): a pure-disjunction SHOULD term whose global df/N
	// reaches this fraction is dropped before the WAND search. 0 (default) = off. Set only
	// by the BM25 bag-of-words builders; boolean/phrase queries leave it 0.
	dfCutoff float64
}

// SearchBoolean evaluates a boolean query and returns up to k hits, score desc
// (equal scores are order-unspecified). A doc matches when every MUST clause is present,
// no MUST-NOT clause is present, and — with no MUST — at least one SHOULD clause
// is present. Score sums the MUST + SHOULD contributions, then applies ~ ADJUST
// penalties to the matched docs.
//
// A pure disjunction of single terms (bare/>/< SHOULD terms, no MUST/MUST-NOT/~,
// no phrase/prefix/group) is routed to the WAND top-k (searchWAND), which
// early-terminates via term max-impact bounds and returns the identical ranking
// as the full scan. Pure term conjunctions and single exact phrases
// also have bounded top-k paths.
func (s *Segment) SearchBoolean(q BoolQuery, algo ScoreAlgo, k int, allow Membership, gs *globalStats) ([]Result, error) {
	// A query with no clauses at all returns nothing. A ~-only query (adjust, no MUST/
	// SHOULD) still returns its matching rows ranked low — classic/MySQL "~ rates lower
	// but does not exclude" — so it must NOT early-out here (searchBooleanFull's no-MUST
	// candidate set unions the adjust terms).
	if k <= 0 || s.N == 0 || (len(q.must) == 0 && len(q.should) == 0 && len(q.adjust) == 0) {
		return nil, nil
	}
	if c, ok := singleExactPhrase(q); ok && gs == nil && c.canDeferPhraseIDF() {
		top := s.collectPhraseTopK(c.phrase, algo, k, allow)
		return top.booleanResults([]*Segment{s}, s.N, c.weight), nil
	}
	if _, ok := singleExactPhrase(q); !ok && isDAATBoolean(q) {
		if _, conj := conjunctiveTerms(q); !conj {
			if _, disj := disjunctiveTerms(q); !disj {
				return s.searchBooleanDAAT(q, algo, k, allow, gs), nil
			}
		}
	}
	h := newTopKHeap(k, s.N)
	if err := s.searchBooleanInto(q, algo, k, allow, gs, h, 0, nil); err != nil {
		return nil, err
	}
	return heapToResults(s, h), nil
}

// searchBooleanInto adds the segment's top-k candidates for q to h under keys
// segKey(si, ord). h may already hold other segments' candidates.
func (s *Segment) searchBooleanInto(q BoolQuery, algo ScoreAlgo, k int, allow Membership, gs *globalStats, h *topKHeap, si int, w *segScratch) error {
	if k <= 0 || s.N == 0 || (len(q.must) == 0 && len(q.should) == 0 && len(q.adjust) == 0) {
		return nil
	}
	// A single MUST or SHOULD phrase emits each matching ordinal once. With no other
	// clauses to combine, feed those scores directly into the filtered top-k.
	if c, ok := singleExactPhrase(q); ok {
		s.searchExactPhraseInto(c, algo, allow, gs, h, si)
		return nil
	}
	if terms, ok := conjunctiveTerms(q); ok {
		s.searchConjunctiveTermsInto(terms, algo, k, allow, gs, h, si, w)
		return nil
	}
	if terms, ok := disjunctiveTerms(q); ok {
		s.searchWANDInto(terms, algo, k, allow, gs, h, si, w)
		return nil
	}
	if isDAATBoolean(q) {
		s.scanBooleanDAAT(q, algo, allow, gs, func(ord int64, score float32) {
			h.Push(segKey(si, ord), -score)
		})
		return nil
	}
	return s.searchBooleanFullInto(q, algo, allow, gs, h, si)
}

func singleExactPhrase(q BoolQuery) (clause, bool) {
	if len(q.must)+len(q.should) != 1 || len(q.mustNot) != 0 || len(q.adjust) != 0 {
		return clause{}, false
	}
	clauses := q.must
	if len(clauses) == 0 {
		clauses = q.should
	}
	c := clauses[0]
	return c, c.kind == clausePhrase && exactPhraseSlots(c.phrase)
}

// A positive finite weight preserves the ordering of the unscaled factors.
func (c clause) canDeferPhraseIDF() bool {
	return c.weight > 0 && c.weight <= math.MaxFloat32
}

func (s *Segment) searchExactPhraseInto(c clause, algo ScoreAlgo, allow Membership, gs *globalStats, h *topKHeap, si int) {
	var localDF int
	if gs == nil {
		s.visitPhrase(c.phrase, func(int64, int) { localDF++ })
	}
	idf := gs.phraseIdfFor(s, c.phrase, localDF)
	avg := gs.avgdl(s)
	s.visitPhrase(c.phrase, func(ord int64, tf int) {
		if allowed(allow, ord) {
			// Match evalBoolean's addition to an initially positive-zero score.
			score := 0 + c.weight*s.scoreTerm(algo, float64(tf), idf, ord, avg)
			h.Push(segKey(si, ord), -score)
		}
	})
}

// conjunctiveTerms reports whether q is a pure conjunction of single-term MUST
// clauses. A one-term conjunction is included: it degenerates to one ordered posting
// cursor without allocating the dense full-boolean accumulators.
func conjunctiveTerms(q BoolQuery) ([]clause, bool) {
	if len(q.must) == 0 || len(q.mustNot) != 0 || len(q.should) != 0 || len(q.adjust) != 0 {
		return nil, false
	}
	for _, c := range q.must {
		if c.kind != clauseTerm || len(c.terms) != 1 {
			return nil, false
		}
	}
	return q.must, true
}

type conjunctiveTermState struct {
	it *wandIter
}

// searchConjunctiveTerms intersects ordered posting cursors for a pure MUST query.
// One cursor is built per distinct term; duplicate clauses share membership work but
// retain their original score contributions through clauseTermState. The rarest term
// drives the walk and every other cursor skipTo-probes its candidates, so memory is
// O(unique terms * BlockSize + k), independent of the segment's document count.
func (s *Segment) searchConjunctiveTermsInto(clauses []clause, algo ScoreAlgo, k int, allow Membership, gs *globalStats, h *topKHeap, si int, w *segScratch) {
	if k <= 0 || s.N == 0 || len(clauses) == 0 {
		return
	}
	if w == nil {
		w = &segScratch{}
	}

	avgDocLen := gs.avgdl(s)
	if w.stateByTerm == nil {
		w.stateByTerm = make(map[string]int, len(clauses))
	}
	clear(w.stateByTerm)
	states := w.states[:0]
	stateByTerm := w.stateByTerm
	clauseTermState := slices.Grow(w.clauseTermState[:0], len(clauses))[:len(clauses)]
	iters := w.ptrs[:0]
	defer func() {
		releaseWandIters(iters)
		w.states, w.clauseTermState, w.ptrs = states[:0], clauseTermState, iters[:0]
	}()

	driver := -1
	for i, c := range clauses {
		term := c.terms[0]
		if si, ok := stateByTerm[term]; ok {
			clauseTermState[i] = si
			continue
		}
		src, buf, ok := s.lookupRanking(term)
		if !ok {
			return
		}
		it := w.cursor(len(iters), len(clauses))
		initWandIter(it, src, buf)
		it.idf2 = gs.idfForDF(s, term, src.df)
		si := len(states)
		states = append(states, conjunctiveTermState{it: it})
		stateByTerm[term] = si
		clauseTermState[i] = si
		iters = append(iters, it)
		if driver < 0 || src.df < states[driver].it.df {
			driver = si
		}
	}

	driverIter := states[driver].it
	probeOrder := w.probeOrder[:0]
	defer func() { w.probeOrder = probeOrder[:0] }()
	for si := range states {
		if si != driver {
			probeOrder = append(probeOrder, si)
		}
	}
	// Probe rarer lists first. This does not affect score accumulation order.
	for i := 1; i < len(probeOrder); i++ {
		v := probeOrder[i]
		j := i - 1
		for j >= 0 && states[probeOrder[j]].it.df > states[v].it.df {
			probeOrder[j+1] = probeOrder[j]
			j--
		}
		probeOrder[j+1] = v
	}

	for !driverIter.atEnd() {
		doc := driverIter.doc()
		if !allowed(allow, doc) {
			driverIter.idx++
			driverIter.refresh()
			continue
		}

		matched := true
		for _, si := range probeOrder {
			probe := states[si].it
			probe.skipTo(doc)
			if probe.atEnd() {
				return
			}
			if probe.doc() != doc {
				driverIter.skipTo(probe.doc())
				matched = false
				break
			}
		}
		if !matched {
			continue
		}

		var score float32
		for i, c := range clauses {
			it := states[clauseTermState[i]].it
			score += c.weight * s.scoreTerm(algo, float64(it.tf()), it.idf2, doc, avgDocLen)
		}
		h.Push(segKey(si, doc), -score)
		driverIter.idx++
		driverIter.refresh()
	}
}

// disjunctiveTerms reports whether q is a pure OR of single-term SHOULD clauses
// (the WAND-eligible shape) and returns those clauses.
func disjunctiveTerms(q BoolQuery) ([]clause, bool) {
	if len(q.must) != 0 || len(q.mustNot) != 0 || len(q.adjust) != 0 || len(q.should) == 0 {
		return nil, false
	}
	for _, c := range q.should {
		if c.kind != clauseTerm {
			return nil, false
		}
	}
	return q.should, true
}

// evalBoolean runs ONE segment's boolean evaluation against a DENSE per-doc-ord accumulator
// (score []float32 + doc bitsets) rather than a map[int64]float64 per clause plus a
// candidate map, and calls emit(ord, score) for every doc that satisfies the query (all
// MUST present, no MUST-NOT, and — with no MUST — at least one SHOULD/ADJUST) AND passes the
// WHERE/liveness prefilter. Doc ords are dense in [0, N) per segment, so the arrays are O(N)
// with no rehash — a low-selectivity 2-char CJK term matches most of the corpus, and the old
// maps then rehashed themselves to death and held ~30 bytes/doc × (#clauses+1). Peak Go heap
// is O(segment N) (the dense score array + candidate/must bitsets), bounded by the segment
// capacity and freed when the call returns — INDEPENDENT of k. Both the top-k
// searchBooleanFull and the no-LIMIT streaming path (Index.streamBoolean) build on this;
// they differ only in what emit does (bounded heap push vs. stream to the sink).
func (s *Segment) evalBoolean(q BoolQuery, algo ScoreAlgo, allow Membership, gs *globalStats, emit func(ord int, score float32)) error {
	n := int(s.N)
	if n == 0 {
		return nil
	}
	avgDocLen := gs.avgdl(s)
	ds := getDenseScratch(n)
	defer putDenseScratch(ds)
	score := ds.score

	// MUST-NOT: presence only, into an exclusion bitset.
	mustNot := ds.bits(0)
	for _, c := range q.mustNot {
		if err := s.evalClauseInto(c, algo, avgDocLen, gs, false, func(ord int64, _ float32) {
			mustNot.set(int(ord))
		}); err != nil {
			return err
		}
	}

	admit := func(ord int) {
		if mustNot.get(ord) || !allowed(allow, int64(ord)) { // WHERE prefilter (nil = allow all)
			return
		}
		emit(ord, score[ord])
	}

	if len(q.must) > 0 {
		// A candidate must satisfy EVERY MUST clause: count hits per doc (intersection).
		mustHit := ds.counts()
		touched := ds.bits(1)
		for _, c := range q.must {
			if err := s.evalClauseInto(c, algo, avgDocLen, gs, true, func(ord int64, sc float32) {
				score[ord] += sc
				mustHit[ord]++
				touched.set(int(ord))
			}); err != nil {
				return err
			}
		}
		// SHOULD/ADJUST add to the score of whatever docs they touch; only MUST-satisfying
		// docs are collected, so contributions to non-candidates are simply never read.
		for _, cs := range [][]clause{q.should, q.adjust} {
			for _, c := range cs {
				if err := s.evalClauseInto(c, algo, avgDocLen, gs, true, func(ord int64, sc float32) {
					score[ord] += sc
				}); err != nil {
					return err
				}
			}
		}
		need := int32(len(q.must))
		touched.forEach(func(ord int) {
			if mustHit[ord] == need {
				admit(ord)
			}
		})
		return nil
	}

	// No MUST: the candidate set is the union of SHOULD *and* ADJUST. A ~ (ADJUST) term
	// lowers a row's score but does NOT exclude it (MySQL: "rated lower ... but not
	// excluded, as with -"), so a row matching only a ~term is still a candidate, ranked
	// low by its negative contribution — matching classic fulltext.
	cand := ds.bits(1)
	for _, cs := range [][]clause{q.should, q.adjust} {
		for _, c := range cs {
			if err := s.evalClauseInto(c, algo, avgDocLen, gs, true, func(ord int64, sc float32) {
				score[ord] += sc
				cand.set(int(ord))
			}); err != nil {
				return err
			}
		}
	}
	cand.forEach(admit)
	return nil
}

// searchBooleanFull returns the segment's top-k boolean hits by feeding evalBoolean's
// admitted candidates into a bounded top-K heap (score desc; equal scores by ascending ord).
func (s *Segment) searchBooleanFullInto(q BoolQuery, algo ScoreAlgo, allow Membership, gs *globalStats, h *topKHeap, si int) error {
	if s.N == 0 {
		return nil
	}
	return s.evalBoolean(q, algo, allow, gs, func(ord int, score float32) {
		h.Push(segKey(si, int64(ord)), -score)
	})
}

// evalClauseInto streams one clause's weighted (doc, score) contributions to emit, WITHOUT
// building a per-clause map. Term and phrase clauses touch each doc once, so they emit
// directly (weight folded in); prefix and group clauses need a per-doc MAX over their
// expansion/children, so they fall back to evalClause's map (rare, and bounded by the
// prefix's terms). scored=false emits presence only (score 0), for MUST-NOT.
func (s *Segment) evalClauseInto(c clause, algo ScoreAlgo, avgDocLen float64, gs *globalStats, scored bool, emit func(int64, float32)) error {
	w := c.weight
	switch c.kind {
	case clauseTerm:
		src, ok := s.lookupSource(c.terms[0])
		if !ok {
			return nil
		}
		var idf2 float64
		if scored {
			idf2 = gs.idfForDF(s, c.terms[0], src.df)
		}
		var docs [BlockSize]int64
		var tfs [BlockSize]uint8
		src.eachBlock(docs[:], tfs[:], func(d []int64, f []uint8) bool {
			for i, ord := range d {
				if !scored {
					emit(ord, 0)
					continue
				}
				emit(ord, w*s.scoreTerm(algo, float64(f[i]), idf2, ord, avgDocLen))
			}
			return true
		})
	case clausePhrase:
		var hits []docTf
		if gs != nil {
			hits = gs.phraseHits(s, c.phrase) // memoized; shared with gs.phraseDf
		} else {
			hits = s.matchPhrase(c.phrase)
		}
		if !scored {
			for _, hh := range hits {
				emit(hh.ord, 0)
			}
			return nil
		}
		idf2 := gs.phraseIdfFor(s, c.phrase, len(hits))
		for _, hh := range hits {
			emit(hh.ord, w*s.scoreTerm(algo, float64(hh.tf), idf2, hh.ord, avgDocLen))
		}
	case clausePrefix:
		return s.evalPrefixInto(c, algo, avgDocLen, gs, scored, emit)
	default: // clauseGroup: per-doc MAX needs a temp (evalClause applies weight)
		m, err := s.evalClause(c, algo, avgDocLen, gs, scored)
		if err != nil {
			return err
		}
		for ord, sc := range m {
			emit(ord, sc)
		}
	}
	return nil
}

// denseScratch holds evalBoolean's per-document arrays for one segment, reused
// across the segments of a query through a pool.
type denseScratch struct {
	n       int
	score   []float32
	mustHit []int32
	bitsets [2]docBitset
}

var denseScratchPool = sync.Pool{New: func() any { return new(denseScratch) }}

// getDenseScratch returns a scratch whose score array is n zeros.
func getDenseScratch(n int) *denseScratch {
	ds := denseScratchPool.Get().(*denseScratch)
	ds.n = n
	if cap(ds.score) < n {
		ds.score = make([]float32, n)
	} else {
		ds.score = ds.score[:n]
		clear(ds.score)
	}
	return ds
}

// bits returns the i-th bitset (0 or 1), all clear, covering n documents.
func (ds *denseScratch) bits(i int) docBitset {
	w := (ds.n + 63) / 64
	if cap(ds.bitsets[i]) < w {
		ds.bitsets[i] = make(docBitset, w)
	} else {
		ds.bitsets[i] = ds.bitsets[i][:w]
		clear(ds.bitsets[i])
	}
	return ds.bitsets[i]
}

// counts returns n zero counters.
func (ds *denseScratch) counts() []int32 {
	if cap(ds.mustHit) < ds.n {
		ds.mustHit = make([]int32, ds.n)
	} else {
		ds.mustHit = ds.mustHit[:ds.n]
		clear(ds.mustHit)
	}
	return ds.mustHit
}

func putDenseScratch(ds *denseScratch) {
	if cap(ds.score) <= maxScratchPoolDocs {
		denseScratchPool.Put(ds)
	}
}

// maxScratch is a per-document MAX over a clause's expansion in one segment.
type maxScratch struct {
	max  []float32
	seen docBitset
}

var maxScratchPool = sync.Pool{New: func() any { return new(maxScratch) }}

// maxScratchPoolDocs bounds the scratch kept in the pool, so one very large segment
// does not leave a large buffer behind.
const maxScratchPoolDocs = 1 << 20

// evalPrefixInto emits a prefix clause's contribution, as evalClause computes it: per
// document the MAX over expanded terms (the first of equal scores kept), then the
// clause weight. Postings are read block by block into a per-document array.
func (s *Segment) evalPrefixInto(c clause, algo ScoreAlgo, avgDocLen float64, gs *globalStats, scored bool, emit func(int64, float32)) error {
	n := s.numDocs()
	m := maxScratchPool.Get().(*maxScratch)
	if len(m.max) < n {
		m.max, m.seen = make([]float32, n), newDocBitset(n)
	}
	seen := m.seen[:(n+63)/64]
	defer func() {
		clear(seen)
		if len(m.max) <= maxScratchPoolDocs {
			maxScratchPool.Put(m)
		}
	}()
	var docs [BlockSize]int64
	var tfs [BlockSize]uint8
	err := s.forEachPrefixSource(c.terms[0], func(t []byte, src termSource) {
		var idf2 float64
		if scored {
			idf2 = gs.idfForDFBytes(s, t, src.df)
		}
		src.eachBlock(docs[:], tfs[:], func(d []int64, f []uint8) bool {
			for i, ord := range d {
				if !scored {
					seen.set(int(ord))
					continue
				}
				sc := s.scoreTerm(algo, float64(f[i]), idf2, ord, avgDocLen)
				if !seen.get(int(ord)) || sc > m.max[ord] {
					m.max[ord] = sc
					seen.set(int(ord))
				}
			}
			return true
		})
	})
	if err != nil {
		return err
	}
	w := c.weight
	seen.forEach(func(ord int) {
		var sc float32
		if scored {
			sc = m.max[ord]
		}
		if w != 1.0 {
			sc *= w
		}
		emit(int64(ord), sc)
	})
	return nil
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

// forEachTermInRange visits the terms of an inclusive [lo,hi] range one at a
// time, over the loaded FST when present and the build-side sorted key list
// otherwise. A loaded segment
// has NO sortedTerms (build-side only), so a range that consulted just that
// slice would silently return nothing for every persisted segment.
//
// It streams rather than returning a []string because a range over a
// high-cardinality key IS most of that key's vocabulary; the probe that uses it
// keeps peak memory at one term and one posting cursor.
// fn reports whether to CONTINUE; returning false stops the walk without
// inventing an error to unwind with.
func (s *Segment) forEachTermInRange(lo, hi string, fn func(term string) (bool, error)) error {
	if s.dict != nil {
		return s.dict.forEachTermInRange(lo, hi, fn)
	}
	// Build-side: TermRange returns a sub-slice of the in-memory sortedTerms
	// (no copy), so walking it allocates nothing.
	for _, t := range s.TermRange(lo, hi) {
		goOn, err := fn(t)
		if err != nil {
			return err
		}
		if !goOn {
			return nil
		}
	}
	return nil
}

// SearchBooleanText parses query in boolean mode (tokenizing with tok, the index's
// tokenizer) and evaluates it — the convenience entry mirroring
// MATCH(col) AGAINST('query' IN BOOLEAN MODE).
func (s *Segment) SearchBooleanText(query []byte, tok tokenizer.Tokenizer, algo ScoreAlgo, k int) ([]Result, error) {
	q, err := ParseBoolean(query, tok)
	if err != nil {
		return nil, err
	}
	return s.SearchBoolean(q, algo, k, nil, nil) // convenience entry: no prefilter, local stats
}

// ---- parser ----

// bucket classifies a clause by its prefix operator.
type bucket int

const (
	bShould bucket = iota
	bMust
	bMustNot
	bAdjust
)

func bucketOf(prefix byte) bucket {
	switch prefix {
	case '+':
		return bMust
	case '-':
		return bMustNot
	case '~':
		return bAdjust
	default: // '>' '<' 0
		return bShould
	}
}

func weightOf(prefix byte) float32 {
	switch prefix {
	case '>':
		return weightGreater
	case '<':
		return weightLess
	case '~':
		return weightTilde
	default:
		return 1.0
	}
}

// ParseBoolean parses a boolean-mode query string into clauses, tokenizing each
// leaf's text with tok. Surface: leading +/-/>/</~ operators, "quoted phrases",
// trailing * (prefix), and ( ) groups (nestable). A bareword that tokenizes to
// several terms (e.g. a CJK compound) becomes a contiguous phrase.
func ParseBoolean(query []byte, tok tokenizer.Tokenizer) (BoolQuery, error) {
	var q BoolQuery
	for _, rc := range scanBoolean(string(query)) {
		c, ok, err := rawToClause(rc, tok)
		if err != nil {
			return q, err
		}
		if !ok {
			continue
		}
		switch bucketOf(rc.prefix) {
		case bMust:
			q.must = append(q.must, c)
		case bMustNot:
			q.mustNot = append(q.mustNot, c)
		case bAdjust:
			q.adjust = append(q.adjust, c)
		default:
			q.should = append(q.should, c)
		}
	}
	return q, nil
}

// IsConjunctiveTermQuery reports whether query is a pure Boolean conjunction:
// one or more MUST clauses, each of which is a single term, with no other
// clauses. Planner optimizations use the same parser/tokenizer boundary as the
// executor instead of reinterpreting Boolean syntax.
func IsConjunctiveTermQuery(query []byte, parser string) (bool, error) {
	parser = normalizeParser(parser)
	if _, err := DocTokenizer(parser); err != nil {
		return false, err
	}
	q, err := buildBooleanQuery(string(query), parser)
	if err != nil {
		return false, err
	}
	if len(q.must) == 0 || len(q.mustNot) != 0 || len(q.should) != 0 || len(q.adjust) != 0 {
		return false, nil
	}
	for _, c := range q.must {
		if c.kind != clauseTerm {
			return false, nil
		}
	}
	return true, nil
}

// rawToClause builds a clause (with its impact weight) from a raw scanned clause,
// recursing into groups. ok=false when it tokenizes to nothing.
func rawToClause(rc rawClause, tok tokenizer.Tokenizer) (clause, bool, error) {
	w := weightOf(rc.prefix)
	if rc.group {
		var children []clause
		for _, ch := range rc.children { // group members are OR'd; their prefix only sets their own weight
			cc, ok, err := rawToClause(ch, tok)
			if err != nil {
				return clause{}, false, err
			}
			if ok {
				children = append(children, cc)
			}
		}
		if len(children) == 0 {
			return clause{}, false, nil
		}
		return clause{kind: clauseGroup, children: children, weight: w}, true, nil
	}
	terms, err := tokenizeToTerms([]byte(rc.text), tok)
	if err != nil {
		return clause{}, false, err
	}
	if len(terms) == 0 {
		return clause{}, false, nil
	}
	switch {
	case rc.quoted:
		return clause{kind: clausePhrase, phrase: tokenizePhraseSlots(tok, []byte(rc.text)), weight: w}, true, nil
	case rc.star:
		return clause{kind: clausePrefix, terms: terms[:1], weight: w}, true, nil
	case len(terms) == 1:
		return clause{kind: clauseTerm, terms: terms, weight: w}, true, nil
	default:
		return clause{kind: clausePhrase, phrase: tokenizePhraseSlots(tok, []byte(rc.text)), weight: w}, true, nil
	}
}

type rawClause struct {
	prefix   byte // + - > < ~ or 0
	quoted   bool
	star     bool
	group    bool
	text     string
	children []rawClause
}

func isPrefixChar(c byte) bool {
	return c == '+' || c == '-' || c == '>' || c == '<' || c == '~'
}

// scanBoolean splits a boolean query into raw clauses at the top level.
func scanBoolean(q string) []rawClause {
	cs, _ := scanRange(q, 0)
	return cs
}

// scanRange scans clauses from index i until end-of-string or an unmatched ')'
// (a group close), returning the clauses and the index just past the stop point.
func scanRange(q string, i int) ([]rawClause, int) {
	var out []rawClause
	n := len(q)
	for i < n {
		for i < n && q[i] == ' ' {
			i++
		}
		if i >= n {
			break
		}
		if q[i] == ')' {
			return out, i + 1 // end of this group
		}
		var rc rawClause
		if isPrefixChar(q[i]) {
			rc.prefix = q[i]
			i++
		}
		switch {
		case i < n && q[i] == '(':
			rc.group = true
			i++
			rc.children, i = scanRange(q, i)
		case i < n && q[i] == '"':
			rc.quoted = true
			i++
			start := i
			for i < n && q[i] != '"' {
				i++
			}
			rc.text = q[start:i]
			if i < n {
				i++ // closing quote
			}
		default:
			start := i
			for i < n && q[i] != ' ' && q[i] != ')' {
				i++
			}
			word := q[start:i]
			if len(word) > 0 && word[len(word)-1] == '*' {
				rc.star = true
				word = word[:len(word)-1]
			}
			rc.text = word
		}
		if rc.group || rc.text != "" {
			out = append(out, rc)
		}
	}
	return out, i
}
