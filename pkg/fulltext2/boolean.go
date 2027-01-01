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
	"bytes"
	"math"
	"math/bits"
	"slices"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/monlp/tokenizer"
)

const (
	// MaxBooleanNestingDepth bounds parenthesized group nesting in BOOLEAN mode
	// to prevent Go stack exhaustion during parsing and evaluation.
	MaxBooleanNestingDepth = 64
	// MaxBooleanClauses bounds total scanned clauses (including group nodes)
	// across a BOOLEAN query tree before tokenization drops stop words.
	MaxBooleanClauses = 1024
	// MaxBooleanPatternBytes bounds raw BOOLEAN pattern byte length before scanning.
	MaxBooleanPatternBytes = 64 << 10 // 64 KiB
	// MaxPhraseSlots bounds positional phrase slots in a single phrase clause
	// (BOOLEAN or NL mode) to prevent unbounded positional cursor fan-out.
	MaxPhraseSlots = 512
)

func errPhraseTooLong(n int) error {
	return moerr.NewInvalidInputNoCtxf(
		"fulltext2 phrase exceeds maximum of %d terms (got %d)",
		MaxPhraseSlots, n)
}

// ValidateBooleanPattern checks BOOLEAN query structural limits (byte length,
// nesting depth, and clause count) before index loading or empty-index early returns.
func ValidateBooleanPattern(pattern string) error {
	_, err := scanBoolean(pattern)
	return err
}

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

// forEachUntil visits each set bit index ascending until stop returns true.
// Returns false when stopped early.
func (b docBitset) forEachUntil(stop func() bool, f func(int)) bool {
	for w, word := range b {
		if stop != nil && w&3 == 0 && stop() {
			return false
		}
		base := w << 6
		for word != 0 {
			f(base + bits.TrailingZeros64(word))
			word &= word - 1
		}
	}
	return stop == nil || !stop()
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
// as the full scan. Pure term conjunctions and single-slot prefix or exact phrases
// also have bounded top-k paths.
func (s *Segment) SearchBoolean(q BoolQuery, algo ScoreAlgo, k int, allow Membership, gs *globalStats) ([]Result, error) {
	// A query with no clauses at all returns nothing. A ~-only query (adjust, no MUST/
	// SHOULD) still returns its matching rows ranked low — classic/MySQL "~ rates lower
	// but does not exclude" — so it must NOT early-out here (searchBooleanFull's no-MUST
	// candidate set unions the adjust terms).
	if k <= 0 || s.N == 0 || (len(q.must) == 0 && len(q.should) == 0 && len(q.adjust) == 0) {
		return nil, nil
	}
	c, singlePhrase := singleTopKPhrase(q)
	if singlePhrase && gs == nil && c.canDeferPhraseIDF() {
		top := s.collectPhraseTopK(c.phrase, algo, k, allow)
		return top.booleanResults([]*Segment{s}, s.N, c.weight), nil
	}
	if !singlePhrase && isDAATBoolean(q) && prefixCursorsFit(lonePrefixWidth(q), prefixBitmapBytes(s.N)) &&
		positionalPrefixesFit(q, []*Segment{s}, nil) && (gs == nil || positionalPrefixesFit(q, gs.idx.segments, gs.idx.streamDone)) {
		if _, conj := conjunctiveTerms(q); !conj {
			if _, disj := disjunctiveTerms(q); !disj {
				return s.searchBooleanDAATUntil(q, algo, k, allow, gs, nil)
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
	if gs.stopped() {
		return errStreamStopped
	}
	// A single MUST or SHOULD phrase emits each matching ordinal once.
	if c, ok := singleTopKPhrase(q); ok {
		return s.searchPhraseInto(c, algo, allow, gs, h, si)
	}
	if terms, ok := conjunctiveTerms(q); ok {
		return s.searchConjunctiveTermsInto(terms, algo, k, allow, gs, h, si, w)
	}
	if terms, ok := disjunctiveTerms(q); ok {
		return s.searchWANDInto(terms, algo, k, allow, gs, h, si, w)
	}
	// The caller has already gated DAAT against its full search scope.
	return s.searchBooleanFullInto(q, algo, allow, gs, h, si)
}

func singleTopKPhrase(q BoolQuery) (clause, bool) {
	c, ok := singleBooleanPhrase(q)
	return c, ok && (exactPhraseSlots(c.phrase) || isLonePrefixPhrase(c.phrase))
}

func singleBooleanPhrase(q BoolQuery) (clause, bool) {
	if len(q.must)+len(q.should) != 1 || len(q.mustNot) != 0 || len(q.adjust) != 0 {
		return clause{}, false
	}
	clauses := q.must
	if len(clauses) == 0 {
		clauses = q.should
	}
	c := clauses[0]
	return c, c.kind == clausePhrase
}

// A positive finite weight preserves the ordering of the unscaled factors.
func (c clause) canDeferPhraseIDF() bool {
	return c.weight > 0 && c.weight <= math.MaxFloat32
}

func (s *Segment) searchPhraseInto(c clause, algo ScoreAlgo, allow Membership, gs *globalStats, h *topKHeap, si int) error {
	stop := gs.stopFn()
	if stop != nil && stop() {
		return errStreamStopped
	}
	scanStop := stop
	if gs != nil && gs.idx != nil && gs.idx.streamDone != nil {
		scanStop = newPollStop(gs.idx.streamDone)
	}
	var localDF int
	if gs == nil {
		s.visitPhraseUntil(c.phrase, scanStop, func(int64, int) { localDF++ })
		if stop != nil && stop() {
			return errStreamStopped
		}
	}
	idf := gs.phraseIdfFor(s, c.phrase, localDF)
	if stop != nil && stop() {
		return errStreamStopped
	}
	avg := gs.avgdl(s)
	s.visitPhraseUntil(c.phrase, scanStop, func(ord int64, tf int) {
		if allowed(allow, ord) {
			// Match evalBoolean's addition to an initially positive-zero score.
			score := 0 + c.weight*s.scoreTerm(algo, float64(tf), idf, ord, avg)
			h.Push(segKey(si, ord), -score)
		}
	})
	if stop != nil && stop() {
		return errStreamStopped
	}
	return nil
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
func (s *Segment) searchConjunctiveTermsInto(clauses []clause, algo ScoreAlgo, k int, allow Membership, gs *globalStats, h *topKHeap, si int, w *segScratch) error {
	if k <= 0 || s.N == 0 || len(clauses) == 0 {
		return nil
	}
	stop := gs.stopFn()
	if stop != nil && stop() {
		return errStreamStopped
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
		if stop != nil && i&63 == 0 && stop() {
			return errStreamStopped
		}
		term := c.terms[0]
		if si, ok := stateByTerm[term]; ok {
			clauseTermState[i] = si
			continue
		}
		src, buf, ok := s.lookupRanking(term)
		if !ok {
			return nil
		}
		idf2 := gs.idfForDF(s, term, src.df)
		if stop != nil && stop() {
			return errStreamStopped
		}
		it := w.cursor(len(iters), len(clauses))
		initWandIter(it, src, buf)
		it.idf2 = idf2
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

	for iter := 0; !driverIter.atEnd(); iter++ {
		if stop != nil && iter&255 == 0 && stop() {
			return errStreamStopped
		}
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
				return nil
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
	if stop != nil && stop() {
		return errStreamStopped
	}
	return nil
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
	stop := gs.stopFn()
	if stop != nil && stop() {
		return errStreamStopped
	}
	avgDocLen := gs.avgdl(s)
	ds := getDenseScratch(n)
	defer putDenseScratch(ds)
	score := ds.score

	// MUST-NOT: presence only, into an exclusion bitset (no maxScratch allocations).
	mustNot := ds.bits(0)
	for _, c := range q.mustNot {
		if err := s.evalPresenceInto(c, gs, mustNot); err != nil {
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
		if !touched.forEachUntil(stop, func(ord int) {
			if mustHit[ord] == need {
				admit(ord)
			}
		}) {
			return errStreamStopped
		}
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
	if !cand.forEachUntil(stop, admit) {
		return errStreamStopped
	}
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
// directly (weight folded in); prefix and group clauses take a per-doc MAX over their
// expansion/children in a pooled per-document array. scored=false emits presence only (score 0), for MUST-NOT.
func (s *Segment) evalClauseInto(c clause, algo ScoreAlgo, avgDocLen float64, gs *globalStats, scored bool, emit func(int64, float32)) error {
	stop := gs.stopFn()
	if stop != nil && stop() {
		return errStreamStopped
	}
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
			if stop != nil && stop() {
				return errStreamStopped
			}
		}
		var docs [BlockSize]int64
		var tfs [BlockSize]uint8
		stopped := false
		src.eachBlock(docs[:], tfs[:], func(d []int64, f []uint8) bool {
			if stop != nil && stop() {
				stopped = true
				return false
			}
			for i, ord := range d {
				if !scored {
					emit(ord, 0)
					continue
				}
				emit(ord, w*s.scoreTerm(algo, float64(f[i]), idf2, ord, avgDocLen))
			}
			return true
		})
		if stopped || (stop != nil && stop()) {
			return errStreamStopped
		}
	case clausePhrase:
		hits, ok := s.matchPhraseUntil(c.phrase, stop)
		if !ok {
			return errStreamStopped
		}
		if !scored {
			for i, hh := range hits {
				if stop != nil && i&255 == 0 && stop() {
					return errStreamStopped
				}
				emit(hh.ord, 0)
			}
			return nil
		}
		idf2 := gs.phraseIdfFor(s, c.phrase, len(hits))
		if stop != nil && stop() {
			return errStreamStopped
		}
		for i, hh := range hits {
			if stop != nil && i&255 == 0 && stop() {
				return errStreamStopped
			}
			emit(hh.ord, w*s.scoreTerm(algo, float64(hh.tf), idf2, hh.ord, avgDocLen))
		}
	case clausePrefix:
		return s.evalPrefixInto(c, algo, avgDocLen, gs, scored, emit)
	default: // clauseGroup
		return s.evalGroupInto(c, algo, avgDocLen, gs, scored, emit)
	}
	return nil
}

// evalPresenceInto sets bits in dst for every document matching c without computing
// scores or allocating per-group/per-prefix maxScratch buffers. Used for MUST-NOT
// clauses while preserving evalClauseInto's unique-emit contract for direct callers.
func (s *Segment) evalPresenceInto(c clause, gs *globalStats, dst docBitset) error {
	var docs [BlockSize]int64
	return s.evalPresenceWithBuf(c, gs, dst, docs[:])
}

func (s *Segment) evalPresenceWithBuf(c clause, gs *globalStats, dst docBitset, docs []int64) error {
	stop := gs.stopFn()
	if stop != nil && stop() {
		return errStreamStopped
	}
	switch c.kind {
	case clauseTerm:
		src, ok := s.lookupSource(c.terms[0])
		if !ok {
			return nil
		}
		stopped := false
		src.eachBlockDocs(docs, func(d []int64) bool {
			if stop != nil && stop() {
				stopped = true
				return false
			}
			for _, ord := range d {
				dst.set(int(ord))
			}
			return true
		})
		if stopped || (stop != nil && stop()) {
			return errStreamStopped
		}
	case clausePhrase:
		s.visitPhraseUntil(c.phrase, stop, func(ord int64, _ int) {
			dst.set(int(ord))
		})
		if stop != nil && stop() {
			return errStreamStopped
		}
	case clausePrefix:
		stopped := false
		err := s.forEachPrefixSourceUntil(c.terms[0], stop, func(_ []byte, src termSource) {
			src.eachBlockDocs(docs, func(d []int64) bool {
				if stop != nil && stop() {
					stopped = true
					return false
				}
				for _, ord := range d {
					dst.set(int(ord))
				}
				return true
			})
		})
		if err != nil {
			return err
		}
		if stopped || (stop != nil && stop()) {
			return errStreamStopped
		}
	default: // clauseGroup
		for _, ch := range c.children {
			if err := s.evalPresenceWithBuf(ch, gs, dst, docs); err != nil {
				return err
			}
		}
	}
	return nil
}

// evalGroupInto emits a group clause's contribution, as evalClause computes it: per
// document the MAX over its children's weighted contributions (the first of equal
// scores kept), then the group weight.
func (s *Segment) evalGroupInto(c clause, algo ScoreAlgo, avgDocLen float64, gs *globalStats, scored bool, emit func(int64, float32)) error {
	if len(c.children) == 0 {
		return nil
	}
	stop := gs.stopFn()
	if stop != nil && stop() {
		return errStreamStopped
	}
	if len(c.children) == 1 {
		ch := c.children[0]
		if c.weight == 1.0 {
			return s.evalClauseInto(ch, algo, avgDocLen, gs, scored, emit)
		}
		return s.evalClauseInto(ch, algo, avgDocLen, gs, scored, func(ord int64, sc float32) {
			if scored {
				sc *= c.weight
			} else {
				sc = 0
			}
			emit(ord, sc)
		})
	}
	m, seen := getMaxScratch(s.numDocs())
	defer putMaxScratch(m, seen)
	if err := s.evalGroupChildrenInto(c.children, algo, avgDocLen, gs, scored, m, seen); err != nil {
		return err
	}
	if !emitMaxUntil(m, seen, scored, c.weight, stop, emit) {
		return errStreamStopped
	}
	return nil
}

// evalGroupChildrenInto folds children into (m, seen), flattening nested unweighted
// (weight == 1.0) child groups directly into the parent scratch so O(depth*N)
// allocations collapse to O(1*N) with bit-identical float32 MAX results.
func (s *Segment) evalGroupChildrenInto(children []clause, algo ScoreAlgo, avgDocLen float64, gs *globalStats, scored bool, m *maxScratch, seen docBitset) error {
	stop := gs.stopFn()
	for _, ch := range children {
		if stop != nil && stop() {
			return errStreamStopped
		}
		if ch.kind == clauseGroup && ch.weight == 1.0 {
			if err := s.evalGroupChildrenInto(ch.children, algo, avgDocLen, gs, scored, m, seen); err != nil {
				return err
			}
			continue
		}
		err := s.evalClauseInto(ch, algo, avgDocLen, gs, scored, func(ord int64, sc float32) {
			if !seen.get(int(ord)) || sc > m.max[ord] {
				m.max[ord] = sc
				seen.set(int(ord))
			}
		})
		if err != nil {
			return err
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

// prefixDFMergeThreshold is the per-segment short-term expansion count at which
// evalPrefixInto switches from memoized per-term dfBytes lookups to a single
// cross-segment S-way ordered merge anchored at the current term. Narrow
// short-term prefixes stay on dfBytes with zero merge setup; switching at the
// threshold seeks each segment's merge cursor directly to startKey so terms
// already scored via dfBytes are not re-scanned.
//
// longPrefixDFMergeThreshold is the per-segment long-term (> maxTermBytes)
// expansion count at which loaded/mixed scans switch from the bounded narrow
// long-term DF cache (SHA-256 digest map for loaded segments, zero-copy map for
// in-memory segments) to a full-prefix cross-segment precomputation. Keeping
// narrow long scans (< 32 terms/seg) on the bounded cache avoids opening a
// second vellum FSTIterator over 4-128 KiB keys, while switching at 32 (or when
// the bounded cache reaches maxLongPrefixDFCacheEntries) leverages the single-
// reused-iterator sequential scan in computePrefixDFsSequentialInto so broad
// long-key prefixes are both faster than repeated O(S * keyLen) lookups and
// O(1) in simultaneous FSTIterators. Pure in-memory indexes keep short terms on
// O(1) map lookups and switch to merge only if longDFEntries reaches
// maxLongPrefixDFCacheEntries.
const (
	prefixDFMergeThreshold     = 32
	longPrefixDFMergeThreshold = 32
)

func shouldStartPrefixMerge(termLen, entryIdx, longSeen, shortThreshold, longThreshold int, gs *globalStats) bool {
	if termLen <= maxTermBytes {
		return entryIdx-longSeen >= shortThreshold
	}
	return longSeen >= longThreshold || gs.longDFEntries.Load() >= maxLongPrefixDFCacheEntries
}

func resolvePrefixMergeBase(s *Segment, prefix, mergeStartKey string, entryIdx int, t []byte) (int, error) {
	if mergeStartKey == prefix {
		return 0, nil
	}
	cmp := bytes.Compare(t, util.UnsafeStringToBytes(mergeStartKey))
	if cmp < 0 {
		return -1, nil
	}
	if cmp == 0 || entryIdx == 0 {
		return entryIdx, nil
	}
	before, err := s.countPrefixEntriesBefore(prefix, mergeStartKey, t)
	if err != nil {
		return -1, err
	}
	return entryIdx - before, nil
}

// evalPrefixInto emits a prefix clause's contribution, as evalClause computes it: per
// document the MAX over expanded terms (the first of equal scores kept), then the
// clause weight. Postings are read block by block into a per-document array.
func (s *Segment) evalPrefixInto(c clause, algo ScoreAlgo, avgDocLen float64, gs *globalStats, scored bool, emit func(int64, float32)) error {
	if s.dict == nil {
		return s.evalInMemPrefixInto(c, algo, avgDocLen, gs, scored, emit)
	}
	stop := gs.stopFn()
	if stop != nil && stop() {
		return errStreamStopped
	}
	m, seen := getMaxScratch(s.numDocs())
	defer putMaxScratch(m, seen)
	var (
		docs           [BlockSize]int64
		tfs            [BlockSize]uint8
		dfs            *prefixDFVec
		mergeStartKey  string
		mergeBase      = -1
		hasPrecomputed bool
		dfsResolved    bool
		mergeErr       error
		stopped        bool
	)
	prefix := c.terms[0]
	singleSeg := gs != nil && gs.idx != nil && len(gs.idx.segments) == 1 && gs.idx.segments[0] == s
	singleLive := singleSeg && gs.idx.liveOrd[0] == nil
	shortThreshold := prefixDFMergeThreshold
	longThreshold := longPrefixDFMergeThreshold
	longSeen := 0
	err := s.forEachPrefixSourceIndexedUntil(prefix, stop, func(entryIdx int, t []byte, valid bool, src termSource) bool {
		var idf2 float64
		if scored {
			if gs == nil {
				if !valid {
					return true
				}
				idf2 = idfSquared(s.N, src.df)
			} else if singleLive {
				if !valid {
					return true
				}
				if stop != nil && stop() {
					stopped = true
					return false
				}
				idf2 = idfSquared(gs.n, src.df)
			} else if singleSeg {
				if !valid {
					return true
				}
				if stop != nil && stop() {
					stopped = true
					return false
				}
				var (
					df int
					ok bool
				)
				if src.tp != nil {
					df, ok = gs.idx.liveTermDFUntil(0, src.tp, stop)
				} else {
					df, ok = gs.idx.liveLoadedDirDF(0, s, src.dir, stop, &docs)
				}
				if !ok || (stop != nil && stop()) {
					stopped = true
					return false
				}
				idf2 = idfSquared(gs.n, df)
			} else {
				if !dfsResolved {
					if gs.hasPrefixDFs.Load() {
						if dfs, mergeStartKey, hasPrecomputed = gs.readyPrefixDFsForSegment(prefix, s); hasPrecomputed {
							dfsResolved = true
							mergeBase, mergeErr = resolvePrefixMergeBase(s, prefix, mergeStartKey, entryIdx, t)
							if mergeErr != nil {
								return false
							}
						}
					}
					if !dfsResolved && shouldStartPrefixMerge(len(t), entryIdx, longSeen, shortThreshold, longThreshold, gs) {
						startKey := prefix
						if len(t) <= maxTermBytes {
							startKey = string(t)
						}
						dfs, mergeStartKey, hasPrecomputed, mergeErr = gs.prefixDFsForSegment(prefix, startKey, len(t), s, stop)
						dfsResolved = true
						if mergeErr != nil {
							return false
						}
						if hasPrecomputed {
							mergeBase, mergeErr = resolvePrefixMergeBase(s, prefix, mergeStartKey, entryIdx, t)
							if mergeErr != nil {
								return false
							}
						}
					}
					if hasPrecomputed && mergeBase < 0 && shouldStartPrefixMerge(len(t), entryIdx, longSeen, shortThreshold, longThreshold, gs) {
						dfs, mergeStartKey, hasPrecomputed, mergeErr = gs.prefixDFsForSegment(prefix, prefix, len(t), s, stop)
						if mergeErr != nil {
							return false
						}
						if hasPrecomputed {
							mergeBase, mergeErr = resolvePrefixMergeBase(s, prefix, mergeStartKey, entryIdx, t)
							if mergeErr != nil {
								return false
							}
						}
					}
				} else if hasPrecomputed && mergeBase < 0 {
					if bytes.Compare(t, util.UnsafeStringToBytes(mergeStartKey)) >= 0 {
						mergeBase = entryIdx
					} else if shouldStartPrefixMerge(len(t), entryIdx, longSeen, shortThreshold, longThreshold, gs) {
						// Another segment triggered a partial merge at a later startKey,
						// while this segment has many terms strictly before it or the narrow
						// long-term DF cache is full. Upgrade once to a full-prefix merge.
						dfs, mergeStartKey, hasPrecomputed, mergeErr = gs.prefixDFsForSegment(prefix, prefix, len(t), s, stop)
						if mergeErr != nil {
							return false
						}
						if hasPrecomputed {
							mergeBase, mergeErr = resolvePrefixMergeBase(s, prefix, mergeStartKey, entryIdx, t)
							if mergeErr != nil {
								return false
							}
						}
					}
				}
				if !valid {
					return true
				}
				if hasPrecomputed && mergeBase >= 0 {
					if mIdx := entryIdx - mergeBase; mIdx < dfs.len() {
						idf2 = idfSquared(gs.n, int(dfs.at(mIdx)))
					} else {
						idf2 = idfSquared(gs.n, gs.dfBytes(t))
					}
				} else {
					if len(t) > maxTermBytes {
						longSeen++
					}
					idf2 = idfSquared(gs.n, gs.dfBytes(t))
				}
				if stop != nil && stop() {
					stopped = true
					return false
				}
			}
		} else if !valid {
			return true
		}
		src.eachBlock(docs[:], tfs[:], func(d []int64, f []uint8) bool {
			if stop != nil && stop() {
				stopped = true
				return false
			}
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
		return !stopped
	})
	if mergeErr != nil {
		return mergeErr
	}
	if err != nil {
		return err
	}
	if stopped || (stop != nil && stop()) {
		return errStreamStopped
	}
	if !emitMaxUntil(m, seen, scored, c.weight, stop, emit) {
		return errStreamStopped
	}
	return nil
}

func (s *Segment) evalInMemPrefixInto(c clause, algo ScoreAlgo, avgDocLen float64, gs *globalStats, scored bool, emit func(int64, float32)) error {
	stop := gs.stopFn()
	if stop != nil && stop() {
		return errStreamStopped
	}
	m, seen := getMaxScratch(s.numDocs())
	defer putMaxScratch(m, seen)
	var (
		docs           [BlockSize]int64
		tfs            [BlockSize]uint8
		dfs            *prefixDFVec
		mergeStartKey  string
		mergeBase      = -1
		hasPrecomputed bool
		dfsResolved    bool
	)
	prefix := c.terms[0]
	singleSeg := gs != nil && gs.idx != nil && len(gs.idx.segments) == 1 && gs.idx.segments[0] == s
	singleLive := singleSeg && gs.idx.liveOrd[0] == nil
	shortThreshold := prefixDFMergeThreshold
	longThreshold := longPrefixDFMergeThreshold
	if scored && gs != nil && !singleSeg && gs.idx != nil && !gs.idx.hasLoadedSegment() {
		shortThreshold = math.MaxInt
		longThreshold = math.MaxInt
	}
	entryIdx := 0
	longSeen := 0
	for _, term := range s.PrefixRange(prefix) {
		if stop != nil && stop() {
			return errStreamStopped
		}
		tp, ok := s.terms[term]
		if !ok {
			continue
		}
		s.trace.expanded()
		var idf2 float64
		if scored {
			if gs == nil {
				idf2 = idfSquared(s.N, tp.df())
			} else if singleLive {
				idf2 = idfSquared(gs.n, tp.df())
			} else if singleSeg {
				df, liveOK := gs.idx.liveTermDFUntil(0, tp, stop)
				if !liveOK || (stop != nil && stop()) {
					return errStreamStopped
				}
				idf2 = idfSquared(gs.n, df)
			} else {
				if !dfsResolved {
					if gs.hasPrefixDFs.Load() {
						if dfs, mergeStartKey, hasPrecomputed = gs.readyPrefixDFsForSegment(prefix, s); hasPrecomputed {
							dfsResolved = true
							var err error
							mergeBase, err = resolvePrefixMergeBase(s, prefix, mergeStartKey, entryIdx, util.UnsafeStringToBytes(term))
							if err != nil {
								return err
							}
						}
					}
					if !dfsResolved && shouldStartPrefixMerge(len(term), entryIdx, longSeen, shortThreshold, longThreshold, gs) {
						startKey := prefix
						if len(term) <= maxTermBytes {
							startKey = term
						}
						var err error
						dfs, mergeStartKey, hasPrecomputed, err = gs.prefixDFsForSegment(prefix, startKey, len(term), s, stop)
						dfsResolved = true
						if err != nil {
							return err
						}
						if hasPrecomputed {
							mergeBase, err = resolvePrefixMergeBase(s, prefix, mergeStartKey, entryIdx, util.UnsafeStringToBytes(term))
							if err != nil {
								return err
							}
						}
					}
					if hasPrecomputed && mergeBase < 0 && shouldStartPrefixMerge(len(term), entryIdx, longSeen, shortThreshold, longThreshold, gs) {
						var err error
						dfs, mergeStartKey, hasPrecomputed, err = gs.prefixDFsForSegment(prefix, prefix, len(term), s, stop)
						if err != nil {
							return err
						}
						if hasPrecomputed {
							mergeBase, err = resolvePrefixMergeBase(s, prefix, mergeStartKey, entryIdx, util.UnsafeStringToBytes(term))
							if err != nil {
								return err
							}
						}
					}
				} else if hasPrecomputed && mergeBase < 0 {
					if term >= mergeStartKey {
						mergeBase = entryIdx
					} else if shouldStartPrefixMerge(len(term), entryIdx, longSeen, shortThreshold, longThreshold, gs) {
						var err error
						dfs, mergeStartKey, hasPrecomputed, err = gs.prefixDFsForSegment(prefix, prefix, len(term), s, stop)
						if err != nil {
							return err
						}
						if hasPrecomputed {
							mergeBase, err = resolvePrefixMergeBase(s, prefix, mergeStartKey, entryIdx, util.UnsafeStringToBytes(term))
							if err != nil {
								return err
							}
						}
					}
				}
				if hasPrecomputed && mergeBase >= 0 {
					if mIdx := entryIdx - mergeBase; mIdx < dfs.len() {
						idf2 = idfSquared(gs.n, int(dfs.at(mIdx)))
					} else if len(term) <= maxTermBytes {
						idf2 = idfSquared(gs.n, gs.dfShortString(term))
					} else {
						idf2 = idfSquared(gs.n, gs.dfLongString(term))
					}
				} else if len(term) <= maxTermBytes {
					idf2 = idfSquared(gs.n, gs.dfShortString(term))
				} else {
					longSeen++
					idf2 = idfSquared(gs.n, gs.dfLongString(term))
				}
				if stop != nil && stop() {
					return errStreamStopped
				}
			}
		}
		entryIdx++
		for b := range tp.nblk() {
			n := tp.fillBlock(b, docs[:], tfs[:])
			s.trace.visit(n, 0)
			if stop != nil && stop() {
				return errStreamStopped
			}
			for i := 0; i < n; i++ {
				ord := docs[i]
				if !scored {
					seen.set(int(ord))
					continue
				}
				sc := s.scoreTerm(algo, float64(tfs[i]), idf2, ord, avgDocLen)
				if !seen.get(int(ord)) || sc > m.max[ord] {
					m.max[ord] = sc
					seen.set(int(ord))
				}
			}
		}
	}
	if stop != nil && stop() {
		return errStreamStopped
	}
	if !emitMaxUntil(m, seen, scored, c.weight, stop, emit) {
		return errStreamStopped
	}
	return nil
}

// getMaxScratch returns pooled per-document MAX storage for n documents, with seen
// clear.
func getMaxScratch(n int) (*maxScratch, docBitset) {
	m := maxScratchPool.Get().(*maxScratch)
	if len(m.max) < n {
		m.max, m.seen = make([]float32, n), newDocBitset(n)
	}
	return m, m.seen[:(n+63)/64]
}

func putMaxScratch(m *maxScratch, seen docBitset) {
	clear(seen)
	if len(m.max) <= maxScratchPoolDocs {
		maxScratchPool.Put(m)
	}
}

// emitMaxUntil emits each seen document's MAX (0 when not scored) times the clause weight.
func emitMaxUntil(m *maxScratch, seen docBitset, scored bool, w float32, stop func() bool, emit func(int64, float32)) bool {
	return seen.forEachUntil(stop, func(ord int) {
		var sc float32
		if scored {
			sc = m.max[ord]
		}
		if w != 1.0 {
			sc *= w
		}
		emit(int64(ord), sc)
	})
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
	raws, err := scanBoolean(string(query))
	if err != nil {
		return q, err
	}
	for _, rc := range raws {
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
		slots := tokenizePhraseSlots(tok, []byte(rc.text))
		if len(slots) > MaxPhraseSlots {
			return clause{}, false, errPhraseTooLong(len(slots))
		}
		return clause{kind: clausePhrase, phrase: slots, weight: w}, true, nil
	case rc.star:
		return clause{kind: clausePrefix, terms: terms[:1], weight: w}, true, nil
	case len(terms) == 1:
		return clause{kind: clauseTerm, terms: terms, weight: w}, true, nil
	default:
		slots := tokenizePhraseSlots(tok, []byte(rc.text))
		if len(slots) > MaxPhraseSlots {
			return clause{}, false, errPhraseTooLong(len(slots))
		}
		return clause{kind: clausePhrase, phrase: slots, weight: w}, true, nil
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

// scanBoolean splits a boolean query into raw clauses at the top level, enforcing
// byte length, group nesting depth, and total clause count limits.
func scanBoolean(q string) ([]rawClause, error) {
	if len(q) > MaxBooleanPatternBytes {
		return nil, moerr.NewInvalidInputNoCtxf(
			"fulltext2 boolean query exceeds maximum length of %d bytes (got %d)",
			MaxBooleanPatternBytes, len(q))
	}
	var clauses int
	cs, _, err := scanRange(q, 0, 0, &clauses)
	if err != nil {
		return nil, err
	}
	return cs, nil
}

// scanRange scans clauses from index i until end-of-string or an unmatched ')'
// (a group close), returning the clauses and the index just past the stop point.
func scanRange(q string, i, depth int, clauses *int) ([]rawClause, int, error) {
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
			return out, i + 1, nil // end of this group
		}
		var rc rawClause
		if isPrefixChar(q[i]) {
			rc.prefix = q[i]
			i++
		}
		switch {
		case i < n && q[i] == '(':
			if depth+1 > MaxBooleanNestingDepth {
				return nil, i, moerr.NewInvalidInputNoCtxf(
					"fulltext2 boolean query exceeds maximum nesting depth of %d",
					MaxBooleanNestingDepth)
			}
			*clauses++
			if *clauses > MaxBooleanClauses {
				return nil, i, moerr.NewInvalidInputNoCtxf(
					"fulltext2 boolean query exceeds maximum of %d clauses",
					MaxBooleanClauses)
			}
			rc.group = true
			i++
			var err error
			rc.children, i, err = scanRange(q, i, depth+1, clauses)
			if err != nil {
				return nil, i, err
			}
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
		if rc.group {
			out = append(out, rc)
		} else if rc.text != "" {
			*clauses++
			if *clauses > MaxBooleanClauses {
				return nil, i, moerr.NewInvalidInputNoCtxf(
					"fulltext2 boolean query exceeds maximum of %d clauses",
					MaxBooleanClauses)
			}
			out = append(out, rc)
		}
	}
	return out, i, nil
}
