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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

func TestBooleanGuardDepthClausesAndLength(t *testing.T) {
	b := NewBuilder("guard", int32(types.T_int64))
	feed(t, b, int64(1), "quick", "brown", "fox")
	feed(t, b, int64(2), "lazy", "dog")
	seg := loadedSeg(t, b)
	idx := NewIndex([]*Segment{seg}, nil)

	// Valid depth at the exact limit succeeds.
	atLimit := strings.Repeat("(", maxBooleanNestingDepth) + "fox" + strings.Repeat(")", maxBooleanNestingDepth)
	res, err := idx.SearchQuery([]byte(atLimit), true, ParserDefault, BM25, 10, nil)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1)}, resultIDs(res))

	// Depth exceeding limit returns invalid input cleanly instead of stack-overflowing.
	overLimit := strings.Repeat("(", maxBooleanNestingDepth+1) + "fox" + strings.Repeat(")", maxBooleanNestingDepth+1)
	_, err = idx.SearchQuery([]byte(overLimit), true, ParserDefault, BM25, 10, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "nesting depth exceeds limit")

	// Huge unclosed nesting (previously crashed the CN process with goroutine stack overflow)
	// fails cleanly on both Top-K and streaming paths.
	hugeNesting := strings.Repeat("(", 10000)
	_, err = idx.SearchQuery([]byte(hugeNesting), true, ParserDefault, BM25, 10, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "nesting depth exceeds limit")

	err = idx.StreamQuery([]byte(hugeNesting), true, ParserDefault, BM25, nil, false, func(out *vectorindex.SearchOutput) error {
		return nil
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "nesting depth exceeds limit")

	// Clause count exceeding limit returns invalid input cleanly.
	tooManyClauses := strings.TrimSpace(strings.Repeat("a ", maxBooleanClauseCount+1))
	_, err = idx.SearchQuery([]byte(tooManyClauses), true, ParserDefault, BM25, 10, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "clause count exceeds limit")

	// Clause count at exact limit is accepted.
	atClauseLimit := strings.TrimSpace(strings.Repeat("fox ", maxBooleanClauseCount))
	_, err = buildBooleanQuery(atClauseLimit, ParserDefault)
	require.NoError(t, err)

	// Pattern byte length exceeding limit returns invalid input cleanly.
	atByteLimit := strings.Repeat(" ", maxBooleanPatternBytes-len("fox")) + "fox"
	res, err = idx.SearchQuery([]byte(atByteLimit), true, ParserDefault, BM25, 10, nil)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1)}, resultIDs(res))
	tooLong := strings.Repeat("a", maxBooleanPatternBytes+1)
	_, err = idx.SearchQuery([]byte(tooLong), true, ParserDefault, BM25, 10, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "pattern length")
}

func TestSearchCancellationTopKAndStreaming(t *testing.T) {
	// Build a two-segment index large enough to cross multiple cancellation check intervals.
	buildSeg := func(id string, base int64) *Segment {
		b := NewBuilder(id, int32(types.T_int64))
		for i := int64(0); i < 600; i++ {
			feed(t, b, base+i, "alpha", "beta", "gamma")
		}
		return loadedSeg(t, b)
	}
	idx := NewIndex([]*Segment{buildSeg("s0", 0), buildSeg("s1", 1000)}, nil)

	closed := make(chan struct{})
	close(closed)
	canceledIdx := idx.withDone(closed)
	for _, slots := range [][]phraseSlot{phr("alpha", "beta"), phr("alpha"), {{term: "al", star: true}}} {
		require.NotEmpty(t, idx.segments[0].matchPhrase(slots, nil))
		require.Empty(t, idx.segments[0].matchPhrase(slots, closed))
	}

	// Top-K WAND (disjunctive BM25 & boolean OR).
	_, err := canceledIdx.SearchBagOfWords([]byte("alpha beta"), ParserDefault, BM25, 10, nil)
	require.ErrorIs(t, err, context.Canceled)

	_, err = canceledIdx.SearchQuery([]byte("alpha beta"), true, ParserDefault, BM25, 10, nil)
	require.ErrorIs(t, err, context.Canceled)

	// Top-K pure conjunctive MUST.
	_, err = canceledIdx.SearchQuery([]byte("+alpha +beta"), true, ParserDefault, BM25, 10, nil)
	require.ErrorIs(t, err, context.Canceled)

	// Top-K full boolean evaluator (MUST + MUST-NOT + prefix).
	_, err = canceledIdx.SearchQuery([]byte("+alpha -delta gam*"), true, ParserDefault, BM25, 10, nil)
	require.ErrorIs(t, err, context.Canceled)

	// Top-K NL exact phrase.
	_, err = canceledIdx.SearchQuery([]byte("alpha beta"), false, ParserDefault, BM25, 10, nil)
	require.ErrorIs(t, err, context.Canceled)

	// Streaming paths (disjunctive, phrase, boolean, bag-of-words).
	noopEmit := func(out *vectorindex.SearchOutput) error { return nil }
	require.ErrorIs(t, canceledIdx.StreamQuery([]byte("alpha beta"), true, ParserDefault, BM25, nil, false, noopEmit), context.Canceled)
	require.ErrorIs(t, canceledIdx.StreamQuery([]byte("alpha beta"), false, ParserDefault, BM25, nil, false, noopEmit), context.Canceled)
	require.ErrorIs(t, canceledIdx.StreamQuery([]byte("+alpha -delta"), true, ParserDefault, BM25, nil, false, noopEmit), context.Canceled)
	require.ErrorIs(t, canceledIdx.StreamBagOfWords([]byte("alpha beta"), ParserDefault, BM25, nil, false, noopEmit), context.Canceled)

	// Shared Index must remain unmutated and reusable after a canceled query view.
	res, err := idx.SearchQuery([]byte("+alpha +beta"), true, ParserDefault, BM25, 5, nil)
	require.NoError(t, err)
	require.Len(t, res, 5)

	// Fulltext2Search.Search and SearchInto honor RuntimeConfig.EmitDone without mutating s.idx.
	s := NewFulltext2Search(TableConfig{IndexTable: "__store", Parser: ParserDefault})
	s.idx = idx
	s.loaded = true
	proc := newSearchProc(t)

	_, _, err = s.Search(proc, Fulltext2Query{Pattern: []byte("alpha beta"), Boolean: true}, vectorindex.RuntimeConfig{Limit: 5, EmitDone: closed})
	require.ErrorIs(t, err, context.Canceled)

	var out vectorindex.SearchOutput
	err = s.SearchInto(proc, Fulltext2Query{Pattern: []byte("alpha beta"), BagOfWords: true}, vectorindex.RuntimeConfig{Limit: 5, EmitDone: closed}, &out)
	require.ErrorIs(t, err, context.Canceled)

	err = s.SearchInto(proc, Fulltext2Query{Pattern: []byte("alpha beta"), BagOfWords: true}, vectorindex.RuntimeConfig{Limit: 5}, &out)
	require.NoError(t, err)
	require.Len(t, out.Dists, 5)
}

// Cancel from inside the posting walk, after all query-entry checks. Reject
// every candidate so that cancellation cannot depend on producing a hit.
type cancelOnProbe struct {
	cancel context.CancelFunc
	probes int
}

func (m *cancelOnProbe) Contains(int64) bool {
	m.probes++
	if m.probes == 1 {
		m.cancel()
	}
	return false
}

func TestSearchCancellationDuringWalk(t *testing.T) {
	b := NewBuilder("inflight", int32(types.T_int64))
	for i := int64(0); i < 600; i++ {
		feed(t, b, i, "alpha", "beta")
	}
	seg := loadedSeg(t, b)
	idx := NewIndex([]*Segment{seg}, nil)
	for _, pattern := range []string{"alpha beta", "+alpha +beta", "+alpha -gamma", "alpha -gamma"} {
		t.Run(pattern, func(t *testing.T) {
			q, err := buildBooleanQuery(pattern, ParserDefault)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			m := &cancelOnProbe{cancel: cancel}
			got, err := seg.SearchBoolean(q, BM25, 10, m, idx.withDone(ctx.Done()).newGlobalStats())
			require.ErrorIs(t, err, context.Canceled)
			require.Empty(t, got)
			require.Positive(t, m.probes)
			require.LessOrEqual(t, m.probes, 256)
		})
	}
}

func TestBooleanTermCancellationBetweenBlocks(t *testing.T) {
	b := NewBuilder("blocks", int32(types.T_int64))
	for i := int64(0); i < 2*BlockSize+1; i++ {
		feed(t, b, i, "alpha")
	}
	seg := loadedSeg(t, b)
	idx := NewIndex([]*Segment{seg}, nil)
	c := clause{kind: clauseTerm, terms: []string{"alpha"}, weight: 1}
	for _, scored := range []bool{true, false} {
		ctx, cancel := context.WithCancel(context.Background())
		gs := idx.withDone(ctx.Done()).newGlobalStats()
		seen := 0
		err := seg.evalClauseInto(c, BM25, gs.avgDocLen, gs, scored, func(int64, float32) {
			seen++
			if seen == 1 {
				cancel()
			}
		})
		cancel()
		require.ErrorIs(t, err, context.Canceled)
		require.Positive(t, seen)
		require.LessOrEqual(t, seen, BlockSize, "scored=%t", scored)
	}
}

func TestBooleanPhraseCancellationDuringEmission(t *testing.T) {
	b := NewBuilder("phrases", int32(types.T_int64))
	for i := int64(0); i < 257; i++ {
		feed(t, b, i, "alpha", "beta")
	}
	seg := loadedSeg(t, b)
	idx := NewIndex([]*Segment{seg}, nil)

	// Cancel after matching, while emitting scores or MUST-NOT exclusions.
	// A group emits from a temporary map instead of the phrase hit list.
	for _, pattern := range []string{`"alpha beta"`, `("alpha beta" missing)`} {
		t.Run(pattern, func(t *testing.T) {
			q, err := buildBooleanQuery(pattern, ParserDefault)
			require.NoError(t, err)
			require.Len(t, q.should, 1)
			for _, scored := range []bool{true, false} {
				ctx, cancel := context.WithCancel(context.Background())
				gs := idx.withDone(ctx.Done()).newGlobalStats()
				seen := 0
				err := seg.evalClauseInto(q.should[0], BM25, gs.avgDocLen, gs, scored, func(int64, float32) {
					seen++
					if seen == 1 {
						cancel()
					}
				})
				cancel()
				require.ErrorIs(t, err, context.Canceled, "scored=%t", scored)
				require.Positive(t, seen)
				require.LessOrEqual(t, seen, 256, "scored=%t", scored)
			}
		})
	}
}

// Compare the block walk with flat postings, including the final partial
// block and a negative prefix weight applied after the per-document maximum.
func TestBooleanPostingBlockParity(t *testing.T) {
	b := NewBuilder("parity", int32(types.T_int64))
	for i := int64(0); i < 2*BlockSize+1; i++ {
		if i%2 == 0 {
			feed(t, b, i, "alpha", "alpine", "alpine")
		} else {
			feed(t, b, i, "alpha", "alpha")
		}
	}
	feed(t, b, int64(2*BlockSize+1), "other") // Keep both terms' idf nonzero.
	seg := loadedSeg(t, b)
	avg := seg.avgDocLenOrMean()
	c := clause{kind: clausePrefix, terms: []string{"al"}, weight: -1}
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		want := make(map[int64]float32)
		for _, term := range []string{"alpha", "alpine"} {
			pl, ok := seg.lookup(term)
			require.True(t, ok)
			tfs := pl.materializeTfs()
			idf2 := idfSquared(seg.N, pl.df())
			for i, ord := range pl.materializeDocIDs() {
				sc := seg.scoreTerm(algo, float64(tfs[i]), idf2, ord, avg)
				want[ord] = min(want[ord], -sc)
			}
		}
		got, err := seg.evalClause(c, algo, avg, nil, true)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestSearchCancellationAfterFirstBatch(t *testing.T) {
	b := NewBuilder("batch", int32(types.T_int64))
	for i := int64(0); i < streamBatch+10; i++ {
		feed(t, b, i, "alpha", "beta", "苹果香")
	}
	idx := NewIndex([]*Segment{loadedSeg(t, b)}, nil)
	for _, tc := range []struct {
		query   string
		boolean bool
		bm25    bool
	}{
		{query: "alpha beta", boolean: true},
		{query: "+alpha -gamma", boolean: true},
		{query: "alpha beta"},
		{query: "alpha", bm25: true},
		{query: "苹果", bm25: true}, // short CJK prefix uses streamBoolean
	} {
		ctx, cancel := context.WithCancel(context.Background())
		batches := 0
		emit := func(out *vectorindex.SearchOutput) error {
			batches++
			PutColumnBuffer(out.Keys)
			cancel()
			return nil
		}
		view := idx.withDone(ctx.Done())
		var err error
		if tc.bm25 {
			err = view.StreamBagOfWords([]byte(tc.query), ParserNgram, BM25, nil, false, emit)
		} else {
			err = view.StreamQuery([]byte(tc.query), tc.boolean, ParserDefault, BM25, nil, false, emit)
		}
		cancel()
		require.ErrorIs(t, err, context.Canceled, tc.query)
		require.Equal(t, 1, batches, tc.query)
	}
}
