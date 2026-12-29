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
	"context"
	"math/bits"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/monlp/tokenizer"
)

const (
	// Hard parser bounds on BOOLEAN mode queries to prevent unbounded recursion
	// (unrecoverable Go goroutine stack overflow) and per-group dense scratch
	// amplification from deeply nested or huge query strings.
	maxBooleanPatternBytes = 64 * 1024
	maxBooleanNestingDepth = 64
	maxBooleanClauseCount  = 1024
)

// docBitset is a dense per-doc-ord bitset (doc ords are dense in [0, N) per segment),
// used by the boolean evaluator instead of map[int64]struct{} — no rehash, ~1/64 the
// memory, and forEach yields ords ascending.
type docBitset []uint64

func newDocBitset(n int) docBitset { return make(docBitset, (n+63)/64) }
func (b docBitset) set(i int)      { b[i>>6] |= uint64(1) << (uint(i) & 63) }
func (b docBitset) get(i int) bool { return b[i>>6]&(uint64(1)<<(uint(i)&63)) != 0 }

// forEach calls f with each set bit index, ascending.
func (b docBitset) forEach(gs *globalStats, f func(int)) error {
	for w, word := range b {
		// Poll even for sparse bitsets and filters that reject every hit.
		if w&3 == 0 && gs.canceled() {
			return context.Canceled
		}
		base := w << 6
		for word != 0 {
			f(base + bits.TrailingZeros64(word))
			word &= word - 1
		}
	}
	if gs.canceled() {
		return context.Canceled
	}
	return nil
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
}

// SearchBoolean evaluates a boolean query and returns up to k hits, score desc
// (ties by ascending doc ord). A doc matches when every MUST clause is present,
// no MUST-NOT clause is present, and — with no MUST — at least one SHOULD clause
// is present. Score sums the MUST + SHOULD contributions, then applies ~ ADJUST
// penalties to the matched docs.
//
// A pure disjunction of single terms (bare/>/< SHOULD terms, no MUST/MUST-NOT/~,
// no phrase/prefix/group) is routed to the WAND top-k (searchWAND), which
// early-terminates via term max-impact bounds and returns the identical ranking
// as the full scan. Pure single-term MUST clauses use posting intersection.
// Everything else uses the full evaluator.
func (s *Segment) SearchBoolean(q BoolQuery, algo ScoreAlgo, k int, allow Membership, gs *globalStats) ([]Result, error) {
	// A query with no clauses at all returns nothing. A ~-only query (adjust, no MUST/
	// SHOULD) still returns its matching rows ranked low — classic/MySQL "~ rates lower
	// but does not exclude" — so it must NOT early-out here (searchBooleanFull's no-MUST
	// candidate set unions the adjust terms).
	if k <= 0 || s.N == 0 || (len(q.must) == 0 && len(q.should) == 0 && len(q.adjust) == 0) {
		return nil, nil
	}
	if terms, ok := conjunctiveTerms(q); ok {
		return s.searchConjunctiveTerms(terms, algo, k, allow, gs)
	}
	if terms, ok := disjunctiveTerms(q); ok {
		return s.searchWAND(terms, algo, k, allow, gs)
	}
	return s.searchBooleanFull(q, algo, k, allow, gs)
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

// searchConjunctiveTerms shares a block cursor across duplicate terms. Probe
// rare postings first, but accumulate scores in the original clause order so
// repeated terms, weights and float32 rounding match evalBoolean exactly.
func (s *Segment) searchConjunctiveTerms(clauses []clause, algo ScoreAlgo, k int, allow Membership, gs *globalStats) ([]Result, error) {
	if gs.canceled() {
		return nil, context.Canceled
	}
	byTerm := make(map[string]*wandIter, len(clauses))
	byClause := make([]*wandIter, len(clauses))
	iters := make([]*wandIter, 0, len(clauses))
	defer func() { releaseWandIters(iters) }()
	for i, c := range clauses {
		if gs.canceled() {
			return nil, context.Canceled
		}
		term := c.terms[0]
		it := byTerm[term]
		if it == nil {
			pl, ok := s.lookup(term)
			if !ok || pl.df() == 0 {
				return nil, nil
			}
			it = newWandIter(pl)
			iters = append(iters, it)
			it.idf2 = gs.idfFor(s, term, pl)
			byTerm[term] = it
		}
		byClause[i] = it
	}

	slices.SortFunc(iters, func(a, b *wandIter) int { return a.tp.df() - b.tp.df() })
	driver := iters[0]
	avgDocLen := gs.avgdl(s)
	h := newTopKHeap(k, int64(driver.tp.df()))
	step := 0
candidates:
	for !driver.atEnd() {
		if step&0xff == 0 && gs.canceled() {
			return nil, context.Canceled
		}
		step++
		doc := driver.doc()
		for _, probe := range iters[1:] {
			if probe.doc() < doc {
				probe.skipTo(doc)
			}
			if probe.atEnd() {
				break candidates
			}
			if probe.doc() > doc {
				// No intersection is possible before the probe's next posting.
				driver.skipTo(probe.doc())
				continue candidates
			}
		}
		if allowed(allow, doc) {
			var score float32
			for i, c := range clauses {
				it := byClause[i]
				score += c.weight * s.scoreTerm(algo, float64(it.tf()), it.idf2, doc, avgDocLen)
			}
			h.Push(doc, -score)
		}
		driver.idx++
		driver.refresh()
	}
	if gs.canceled() {
		return nil, context.Canceled
	}
	return heapToResults(s, h), nil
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
	if gs.canceled() {
		return context.Canceled
	}
	n := int(s.N)
	if n == 0 {
		return nil
	}
	avgDocLen := gs.avgdl(s)
	score := make([]float32, n)

	// MUST-NOT: presence only, into an exclusion bitset.
	mustNot := newDocBitset(n)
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
		mustHit := make([]int32, n)
		touched := newDocBitset(n)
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
		return touched.forEach(gs, func(ord int) {
			if mustHit[ord] == need {
				admit(ord)
			}
		})
	}

	// No MUST: the candidate set is the union of SHOULD *and* ADJUST. A ~ (ADJUST) term
	// lowers a row's score but does NOT exclude it (MySQL: "rated lower ... but not
	// excluded, as with -"), so a row matching only a ~term is still a candidate, ranked
	// low by its negative contribution — matching classic fulltext.
	cand := newDocBitset(n)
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
	return cand.forEach(gs, admit)
}

// searchBooleanFull returns the segment's top-k boolean hits by feeding evalBoolean's
// admitted candidates into a bounded top-K heap (score desc; equal scores by ascending ord).
func (s *Segment) searchBooleanFull(q BoolQuery, algo ScoreAlgo, k int, allow Membership, gs *globalStats) ([]Result, error) {
	if s.N == 0 || k <= 0 {
		return nil, nil
	}
	h := newTopKHeap(k, s.N)
	if err := s.evalBoolean(q, algo, allow, gs, func(ord int, score float32) {
		h.Push(int64(ord), -score)
	}); err != nil {
		return nil, err
	}
	return heapToResults(s, h), nil
}

// evalClauseInto streams one clause's weighted (doc, score) contributions to emit, WITHOUT
// building a per-clause map. Term and phrase clauses touch each doc once, so they emit
// directly (weight folded in); prefix and group clauses need a per-doc MAX over their
// expansion/children, so they fall back to evalClause's map (rare, and bounded by the
// prefix's terms). scored=false emits presence only (score 0), for MUST-NOT.
func (s *Segment) evalClauseInto(c clause, algo ScoreAlgo, avgDocLen float64, gs *globalStats, scored bool, emit func(int64, float32)) error {
	if gs.canceled() {
		return context.Canceled
	}
	w := c.weight
	switch c.kind {
	case clauseTerm:
		pl, ok := s.lookup(c.terms[0])
		if !ok {
			return nil
		}
		docs := pl.materializeDocIDs()
		if !scored {
			for i, ord := range docs {
				if i&0xff == 0 && gs.canceled() {
					return context.Canceled
				}
				emit(ord, 0)
			}
			return nil
		}
		idf2 := gs.idfFor(s, c.terms[0], pl)
		if gs.canceled() {
			return context.Canceled
		}
		tfs := pl.materializeTfs()
		for i, ord := range docs {
			if i&0xff == 0 && gs.canceled() {
				return context.Canceled
			}
			emit(ord, w*s.scoreTerm(algo, float64(tfs[i]), idf2, ord, avgDocLen))
		}
	case clausePhrase:
		hits := gs.phraseHits(s, c.phrase)
		if gs.canceled() {
			return context.Canceled
		}
		if !scored {
			for i, hh := range hits {
				if i&0xff == 0 && gs.canceled() {
					return context.Canceled
				}
				emit(hh.ord, 0)
			}
			return nil
		}
		idf2 := gs.phraseIdfFor(s, c.phrase, len(hits))
		if gs.canceled() {
			return context.Canceled
		}
		for i, hh := range hits {
			if i&0xff == 0 && gs.canceled() {
				return context.Canceled
			}
			emit(hh.ord, w*s.scoreTerm(algo, float64(hh.tf), idf2, hh.ord, avgDocLen))
		}
	default: // clausePrefix, clauseGroup: per-doc MAX needs a temp (evalClause applies weight)
		m, err := s.evalClause(c, algo, avgDocLen, gs, scored)
		if err != nil {
			return err
		}
		i := 0
		for ord, sc := range m {
			if i&0xff == 0 && gs.canceled() {
				return context.Canceled
			}
			i++
			emit(ord, sc)
		}
	}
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
	if gs.canceled() {
		return nil, context.Canceled
	}
	raw := make(map[int64]float32)
	switch c.kind {
	case clauseTerm:
		if pl, ok := s.lookup(c.terms[0]); ok {
			docs := pl.materializeDocIDs()
			if !scored {
				for i, ord := range docs {
					if i&0xff == 0 && gs.canceled() {
						return nil, context.Canceled
					}
					raw[ord] = 0
				}
				break
			}
			idf2 := gs.idfFor(s, c.terms[0], pl)
			if gs.canceled() {
				return nil, context.Canceled
			}
			tfs := pl.materializeTfs()
			for i, ord := range docs {
				if i&0xff == 0 && gs.canceled() {
					return nil, context.Canceled
				}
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
		hits := gs.phraseHits(s, c.phrase)
		if gs.canceled() {
			return nil, context.Canceled
		}
		if !scored {
			for i, h := range hits {
				if i&0xff == 0 && gs.canceled() {
					return nil, context.Canceled
				}
				raw[h.ord] = 0
			}
			break
		}
		idf2 := gs.phraseIdfFor(s, c.phrase, len(hits))
		if gs.canceled() {
			return nil, context.Canceled
		}
		for i, h := range hits {
			if i&0xff == 0 && gs.canceled() {
				return nil, context.Canceled
			}
			// tf-aware: real phrase-occurrence count (see clauseTerm for why fulltext2 keeps
			// tf where classic's SQL forced tf≡1).
			raw[h.ord] = s.scoreTerm(algo, float64(h.tf), idf2, h.ord, avgDocLen)
		}
	case clausePrefix:
		terms, err := s.prefixTerms(c.terms[0])
		if err != nil {
			return nil, err
		}
		for _, t := range terms { // combined impact = MAX over expanded terms (§6)
			if gs.canceled() {
				return nil, context.Canceled
			}
			pl, ok := s.lookup(t)
			if !ok {
				continue
			}
			docs := pl.materializeDocIDs()
			if !scored {
				for i, ord := range docs {
					if i&0xff == 0 && gs.canceled() {
						return nil, context.Canceled
					}
					raw[ord] = 0
				}
				continue
			}
			idf2 := gs.idfFor(s, t, pl)
			if gs.canceled() {
				return nil, context.Canceled
			}
			tfs := pl.materializeTfs()
			for i, ord := range docs {
				if i&0xff == 0 && gs.canceled() {
					return nil, context.Canceled
				}
				sc := s.scoreTerm(algo, float64(tfs[i]), idf2, ord, avgDocLen) // tf-aware (see clauseTerm)
				if cur, seen := raw[ord]; !seen || sc > cur {
					raw[ord] = sc
				}
			}
		}
	case clauseGroup:
		for _, ch := range c.children { // OR of children, score = MAX (§6)
			if gs.canceled() {
				return nil, context.Canceled
			}
			m, err := s.evalClause(ch, algo, avgDocLen, gs, scored)
			if err != nil {
				return nil, err
			}
			i := 0
			for ord, sc := range m {
				if i&0xff == 0 && gs.canceled() {
					return nil, context.Canceled
				}
				i++
				if cur, seen := raw[ord]; !seen || sc > cur {
					raw[ord] = sc
				}
			}
		}
	}
	if c.weight != 1.0 {
		i := 0
		for ord := range raw {
			if i&0xff == 0 && gs.canceled() {
				return nil, context.Canceled
			}
			i++
			raw[ord] *= c.weight
		}
	}
	return raw, nil
}

// prefixTerms expands a word* prefix to its matching terms, over the loaded FST
// or the build-side sorted key list.
func (s *Segment) prefixTerms(prefix string) ([]string, error) {
	if s.dict != nil {
		return s.dict.prefixTerms(prefix)
	}
	return s.PrefixRange(prefix), nil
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

// scanBoolean splits a boolean query into raw clauses at the top level, enforcing
// pattern length, parenthesis nesting depth, and total clause count limits.
func scanBoolean(q string) ([]rawClause, error) {
	if len(q) > maxBooleanPatternBytes {
		return nil, moerr.NewInvalidInputNoCtxf("fulltext2 boolean pattern length %d exceeds limit %d", len(q), maxBooleanPatternBytes)
	}
	clauses := 0
	cs, _, err := scanRange(q, 0, 0, &clauses)
	if err != nil {
		return nil, err
	}
	return cs, nil
}

// scanRange scans clauses from index i until end-of-string or an unmatched ')'
// (a group close), returning the clauses and the index just past the stop point.
func scanRange(q string, i, depth int, clauses *int) ([]rawClause, int, error) {
	if depth > maxBooleanNestingDepth {
		return nil, i, moerr.NewInvalidInputNoCtxf("fulltext2 boolean query nesting depth exceeds limit %d", maxBooleanNestingDepth)
	}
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
		if rc.group || rc.text != "" {
			*clauses++
			if *clauses > maxBooleanClauseCount {
				return nil, i, moerr.NewInvalidInputNoCtxf("fulltext2 boolean query clause count exceeds limit %d", maxBooleanClauseCount)
			}
			out = append(out, rc)
		}
	}
	return out, i, nil
}
