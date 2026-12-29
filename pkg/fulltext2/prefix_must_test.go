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
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestShortCJKBooleanRouting(t *testing.T) {
	p := func(slots ...phraseSlot) clause { return clause{kind: clausePhrase, phrase: slots, weight: 1} }
	prefix := func(term string) clause { return p(phraseSlot{term: term, star: true}) }
	term := func(term string) clause { return clause{kind: clauseTerm, terms: []string{term}, weight: 1} }
	explicit := func(term string) clause { return clause{kind: clausePrefix, terms: []string{term}, weight: 1} }

	cases := []struct {
		pattern, route string
		must, mustNot  []clause
		daat           bool
	}{
		{"+人 +车", "prefix MUST", []clause{prefix("人"), prefix("车")}, nil, true},
		{"+北京 +上海", "prefix MUST", []clause{prefix("北京"), prefix("上海")}, nil, true},
		{"+北京", "phrase top-k", []clause{prefix("北京")}, nil, true},
		{"+人", "phrase top-k", []clause{prefix("人")}, nil, true},
		{"+北京 +cloud", "DAAT", []clause{prefix("北京"), term("cloud")}, nil, true},
		{"+北京 +北京", "prefix MUST", []clause{prefix("北京"), prefix("北京")}, nil, true},
		{"+北京 -上海", "DAAT", []clause{prefix("北京")}, []clause{prefix("上海")}, true},
		{"+北京 +不存在", "DAAT", []clause{prefix("北京"), p(phraseSlot{term: "不存在"})}, nil, true},
		{"+北京* +上海*", "dense", []clause{explicit("北京"), explicit("上海")}, nil, false},
		{"+共和国 +中国人", "DAAT", []clause{p(phraseSlot{term: "共和国"}), p(phraseSlot{term: "中国人"})}, nil, true},
		{"+机器学习 +深度学习", "DAAT", []clause{
			p(phraseSlot{term: "机器学"}, phraseSlot{term: "器学习", off: 3}),
			p(phraseSlot{term: "深度学"}, phraseSlot{term: "度学习", off: 3}),
		}, nil, true},
		{"+cloud +data", "term MUST", []clause{term("cloud"), term("data")}, nil, true},
		{"+苹果香蕉hell*", "DAAT", []clause{
			p(phraseSlot{term: "苹果香"}, phraseSlot{term: "果香蕉", off: 3}, phraseSlot{term: "hell", off: 12, star: true}),
		}, nil, true},
	}
	for _, tc := range cases {
		t.Run(tc.pattern, func(t *testing.T) {
			q := parseDAATTestQuery(t, tc.pattern, ParserNgram, tc.daat)
			require.Equal(t, tc.must, q.must)
			require.Equal(t, tc.mustNot, q.mustNot)
			require.Empty(t, q.should)
			require.Empty(t, q.adjust)
			c, single := singleTopKPhrase(q)
			_, conj := conjunctiveTerms(q)
			require.Equal(t, tc.route == "phrase top-k", single && c.canDeferPhraseIDF())
			require.Equal(t, tc.route == "prefix MUST", pureSinglePrefixMust(q))
			require.Equal(t, tc.route == "term MUST", conj)
			require.Equal(t, tc.route == "DAAT", !single && !pureSinglePrefixMust(q) && !conj && isDAATBoolean(q))
			if single {
				for _, weight := range []float32{0, -1, float32(math.Inf(1))} {
					q.must[0].weight = weight
					c, ok := singleTopKPhrase(q)
					require.True(t, ok)
					require.False(t, c.canDeferPhraseIDF())
				}
			}
		})
	}
	for _, pattern := range []string{"+北京 上海", "+北京 -上海", "北京 上海", "+北京 ~上海", "+北京 (上海 cloud)"} {
		q, err := buildBooleanQuery(pattern, ParserNgram)
		require.NoError(t, err)
		require.False(t, pureSinglePrefixMust(q))
	}
}

// Seed the dense evaluator with the old phrase-walk DF before asking the new
// DF helper for its count. A shared DF regression must fail even if both
// evaluators would otherwise use the same incorrect score.
func prefixMustOracleStats(t *testing.T, idx *Index, q BoolQuery) *globalStats {
	t.Helper()
	want, got := idx.newGlobalStats(), idx.newGlobalStats()
	got.parallelPhraseDF = true
	for _, clauses := range [...][]clause{q.must, q.should} {
		for _, c := range clauses {
			if c.kind != clausePhrase || !isLonePrefixPhrase(c.phrase) {
				continue
			}
			key := slotsKey(c.phrase)
			if _, exists := want.phraseDfCache[key]; exists {
				continue
			}
			count := 0
			for si, seg := range idx.segments {
				seg.visitPhrase(c.phrase, func(ord int64, _ int) {
					if idx.isLive(si, ord) {
						count++
					}
				})
			}
			want.phraseDfCache[key] = count
			require.Equal(t, count, got.phraseDf(c.phrase), "live DF for %q", c.phrase[0].term)
		}
	}
	return want
}

func assertShortCJKMustOracle(t *testing.T, idx *Index, q BoolQuery, expectedHits int) {
	t.Helper()
	stats := prefixMustOracleStats(t, idx, q)
	filter := &prefilter{include: []compiledIncludePred{{col: 0, kind: incGe, ints: []int64{20}}}}
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		var all []Result
		for si, seg := range idx.segments {
			live := &livenessMembership{idx: idx, si: si}
			hits, err := seg.searchBooleanFull(q, algo, seg.numDocs(), live, stats)
			require.NoError(t, err)
			all = append(all, hits...)
		}
		if expectedHits >= 0 {
			require.Len(t, all, expectedHits)
		}
		var where []Result
		for _, hit := range all {
			if v, present := hit.Include[0].(int64); present && v >= 20 {
				where = append(where, hit)
			}
		}
		for _, workers := range []int{1, 4} {
			idx.threadsSearch = workers
			for _, k := range []int{1, 10, math.MaxInt32} {
				got, err := idx.SearchBoolean(q, algo, k, nil)
				require.NoError(t, err)
				requireExactPhraseTopK(t, got, all, k)

				got, err = idx.SearchBoolean(q, algo, k, filter)
				require.NoError(t, err)
				requireExactPhraseTopK(t, got, where, k)
			}
		}
	}
}

func TestShortCJKBooleanPrefixParity(t *testing.T) {
	baseDocs := []daatTestDoc{
		{0, "北京市 北京市 上海市 cloud 共和国 人群中", int64(10)},
		{1, "北京城 上海市 data", nil},
		{2, "北京市 拉萨市 cloud", int64(20)},
		{3, "上海市 共和国 cloud", int64(30)},
		{4, "北地区 上海市", int64(40)},
		{5, "北京城 上海市", int64(50)},
		{6, "北京城 cloud", int64(60)},
		{7, "filler", int64(70)},
	}
	for pk := int64(8); pk < 32; pk++ {
		body := "北京城 上海市 data 人群中" + strings.Repeat(" cloud", int(pk%5))
		baseDocs = append(baseDocs, daatTestDoc{pk, body, pk})
	}
	tailDocs := []daatTestDoc{
		{1, "北京市 上海市 cloud 人群中", int64(111)},
		{40, "北京市 拉萨市 上海市", int64(140)},
		{41, "cloud 世界杯", nil},
	}
	extraDocs := []daatTestDoc{{45, "北京城 无任何", int64(45)}, {46, "上海市 filler", int64(46)}}

	for _, loaded := range []bool{false, true} {
		for _, dirty := range []bool{false, true} {
			t.Run(fmt.Sprintf("loaded=%t/dirty=%t", loaded, dirty), func(t *testing.T) {
				build := func(docs []daatTestDoc) *Segment {
					seg := buildDAATTestSegment(t, ParserNgram, docs)
					if loaded {
						seg = loadDAATTestSegment(t, seg)
					}
					return seg
				}
				base := build(baseDocs)
				segments := []*Segment{base}
				var deletes map[any]int64
				if dirty {
					tail := build(tailDocs)
					tail.Recency = 2
					segments = append(segments, build(extraDocs[:1]), tail, build(extraDocs[1:]))
					deletes = map[any]int64{int64(0): 1, int64(2): 1}
				}
				idx := NewIndex(segments, deletes)
				require.Equal(t, dirty, idx.liveOrd[0] != nil)
				for _, tc := range []struct {
					pattern              string
					cleanHits, dirtyHits int
				}{
					{"+北京 +上海", 27, 27}, {"+北京", 29, 29}, {"+人", 25, 25},
					{"+北京 +广州", 0, 0}, {"+北京 +不存在", 0, 0}, {"+北京 +拉萨", 1, 1},
					{"+北京 +北京", 29, 29}, {"+北京 +上海 +人", 25, 25},
					{"+北京 +cloud", 22, 21}, {"+北京 -上海", 2, 2},
					{"+北京 +共和国", 1, 0}, {"+北京 +cloud -上海", 2, 1},
					{"+北京 cloud", 29, 29}, {"北京 上海", 31, 32},
					{"+北京 北京 -上海", 2, 2}, {"北京 上海 -北京", 2, 3},
				} {
					t.Run(tc.pattern, func(t *testing.T) {
						q := parseDAATTestQuery(t, tc.pattern, ParserNgram, true)
						hits := tc.cleanHits
						if dirty {
							hits = tc.dirtyHits
						}
						assertShortCJKMustOracle(t, idx, q, hits)
					})
				}
				q := parseDAATTestQuery(t, "+北京 +上海 +北京", ParserNgram, true)
				q.must[0].weight, q.must[1].weight, q.must[2].weight = 1.1, 0.9, 0.625
				require.True(t, pureSinglePrefixMust(q))
				assertShortCJKMustOracle(t, idx, q, 27)

				q = parseDAATTestQuery(t, "+北京", ParserNgram, true)
				for _, weight := range []float32{0, -1} {
					q.must[0].weight = weight
					assertShortCJKMustOracle(t, idx, q, 29)
				}
			})
		}
	}
}

func shortCJKFanoutDocs(n, fanout int) []daatTestDoc {
	const spread = 65
	words := make([]strings.Builder, n)
	for i := range fanout {
		// Keep the suffix alphabet disjoint from the tested prefix runes.
		suffix := string(rune(0x6000+i)) + "日"
		words[i%(spread+2)].WriteString(" 人" + suffix)
		words[spread+i%spread].WriteString(" 车" + suffix)
	}
	words[spread+1].WriteString(" 上海市 cloud")
	docs := make([]daatTestDoc, n)
	for i := range docs {
		docs[i] = daatTestDoc{int64(i), "filler" + words[i].String(), int64(i)}
	}
	return docs
}

func TestShortCJKBooleanPrefixFanoutParity(t *testing.T) {
	for _, fanout := range []int{1, 5, 1024, 1025, 1401} {
		for _, loaded := range []bool{false, true} {
			t.Run(fmt.Sprintf("fanout=%d/loaded=%t", fanout, loaded), func(t *testing.T) {
				build := func(docs []daatTestDoc) *Segment {
					seg := buildDAATTestSegment(t, ParserNgram, docs)
					if loaded {
						seg = loadDAATTestSegment(t, seg)
					}
					return seg
				}
				base := build(shortCJKFanoutDocs(137, fanout))
				for _, prefix := range []string{"人", "车"} {
					cursor := base.newPrefixSlotCursor(prefix)
					require.Equal(t, fanout > maxPrefixPostingCursors, cursor.wide)
					if !cursor.wide {
						require.Len(t, cursor.subs, fanout)
					}
				}
				tail := build([]daatTestDoc{
					{65, "车道长 filler", int64(165)},
					{137, "人群中 车道长 上海市 cloud", int64(237)},
				})
				tail.Recency = 2
				for _, dirty := range []bool{false, true} {
					t.Run(fmt.Sprintf("dirty=%t", dirty), func(t *testing.T) {
						idx := NewIndex([]*Segment{base}, nil)
						if dirty {
							idx = NewIndex([]*Segment{base, tail}, map[any]int64{int64(66): 1})
						}
						intersect := 0
						if dirty {
							intersect = 1
						} else if fanout >= 67 {
							intersect = 2
						}
						people := min(67, fanout)
						if dirty {
							// The updated ord 65 and deleted ord 66 disappear. The tail adds ord 137.
							people -= max(0, people-65)
							people++
						}
						for _, tc := range []struct {
							pattern string
							hits    int
						}{
							{"+人 +车", intersect}, {"+人 +上海", min(1, intersect)},
							{"+人 +cloud", min(1, intersect)}, {"+人 +缺席", 0},
							{"+人 +人", people}, {"+人", people},
							{"人 车 -上海", -1}, {"+车 -人", -1},
						} {
							t.Run(tc.pattern, func(t *testing.T) {
								q := parseDAATTestQuery(t, tc.pattern, ParserNgram, true)
								assertShortCJKMustOracle(t, idx, q, tc.hits)
							})
						}
					})
				}
				for _, pattern := range []string{"+人 +cloud", "+车 -人"} {
					q := parseDAATTestQuery(t, pattern, ParserNgram, true)
					want, err := base.searchBooleanFull(q, BM25, base.numDocs(), nil, nil)
					require.NoError(t, err)
					got, err := base.SearchBoolean(q, BM25, 10, nil, nil)
					require.NoError(t, err)
					requireExactPhraseTopK(t, got, want, 10)
				}
			})
		}
	}
}

func TestShortCJKBooleanPrefixZeroIDF(t *testing.T) {
	docs := make([]daatTestDoc, 32)
	for i := range docs {
		docs[i] = daatTestDoc{int64(i), "北京市 上海市" + strings.Repeat(" filler", i%5), int64(i)}
	}
	seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserNgram, docs))
	idx := NewIndex([]*Segment{seg}, nil)
	for _, pattern := range []string{"+北京", "+北京 +北京", "+北京 +上海", "北京 上海"} {
		q := parseDAATTestQuery(t, pattern, ParserNgram, true)
		assertShortCJKMustOracle(t, idx, q, len(docs))
		got, err := idx.SearchBoolean(q, BM25, 10, nil)
		require.NoError(t, err)
		for _, hit := range got {
			require.Zero(t, math.Float32bits(hit.Score))
		}
	}
}

func TestDAATPrefixPresenceKeyAndProbe(t *testing.T) {
	term := clause{kind: clauseTerm, terms: []string{"foo"}, weight: 1}
	exact := clause{kind: clausePhrase, phrase: []phraseSlot{{term: "foo"}}, weight: 1}
	prefix := clause{kind: clausePhrase, phrase: []phraseSlot{{term: "foo", star: true}}, weight: 0.9}
	require.Equal(t, daatClauseKey(term), daatClauseKey(exact))
	require.NotEqual(t, daatClauseKey(term), daatClauseKey(prefix))
	seg := buildDAATTestSegment(t, ParserNgram, []daatTestDoc{
		{0, "filler", nil},
		{1, "foo " + strings.Repeat("foo ", 300), int64(20)},
		{2, "foobar", int64(30)},
		{3, "foofoobar", int64(40)},
	})
	for _, source := range []*Segment{seg, loadDAATTestSegment(t, seg)} {
		it := source.newDAATPrefixPresenceIter("foo")
		require.EqualValues(t, -1, it.doc())
		for _, target := range []int64{1, 2, 3} {
			matched, next := probeDAATIter(&it, target)
			require.True(t, matched)
			require.Equal(t, target, next)
			require.Equal(t, 1, it.tf())
		}
		require.EqualValues(t, daatEOF, seekDAATIter(&it, 4))
		require.Empty(t, it.narrow.posScratch)
		it.close()
		require.Nil(t, it.narrow)
		require.Nil(t, it.wide)

		for _, q := range []BoolQuery{
			{must: []clause{term, prefix}, should: []clause{exact}},
			{should: []clause{term, prefix, exact}},
			{must: []clause{prefix}, mustNot: []clause{term}},
		} {
			for _, algo := range []ScoreAlgo{BM25, TfIdf} {
				allow := ordSet{1: {}, 2: {}}
				want, err := source.searchBooleanFull(q, algo, 4, allow, nil)
				require.NoError(t, err)
				got, err := source.SearchBoolean(q, algo, 4, allow, nil)
				require.NoError(t, err)
				requireExactPhraseTopK(t, got, want, 4)
			}
		}
	}
}

func TestDAATPrefixPresenceWinsPositionalDFTie(t *testing.T) {
	seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserNgram, []daatTestDoc{
		{0, "foo hot token", nil},
		{1, "hot gap token", nil},
		{2, "foobar", nil},
		{3, "filler", nil},
	}))
	q := parseDAATTestQuery(t, `+"hot token"`, ParserNgram, true)
	var scratch daatPositionScratch
	t.Cleanup(scratch.close)
	phrase := seg.newDAATPhraseIter(q.must[0].phrase, &scratch, nil)
	require.NotNil(t, phrase)
	t.Cleanup(phrase.close)
	prefix := seg.newDAATPrefixPresenceIter("foo")
	t.Cleanup(prefix.close)
	require.Equal(t, phrase.df(), prefix.df())
	iters := []daatIter{phrase, &prefix}
	require.True(t, primeDAATMust(iters))
	require.Same(t, &prefix, iters[0])
	intersectDAAT(iters, ordSet{2: {}}, nil, func(d int64) {
		t.Errorf("unexpected match at ordinal %d", d)
	})
	require.Empty(t, scratch.slots, "membership must be checked before positional probes")
}

func TestShortCJKPrefixWorkerBudget(t *testing.T) {
	seg := &Segment{N: 64}
	idx := &Index{segments: make([]*Segment, 32), threadsSearch: 32}
	for i := range idx.segments {
		idx.segments[i] = seg
	}
	prefix := []phraseSlot{{term: "人", star: true}}
	require.Equal(t, 16, idx.phraseDFWorkers(prefix))
	require.Equal(t, 8, idx.prefixMustWorkers(2))
	require.Equal(t, 1, idx.prefixMustWorkers(17))
	idx.threadsSearch = 3
	require.Equal(t, 3, idx.prefixMustWorkers(2))
	idx.threadsSearch = 32
	// The largest segment needs just over 512 KiB per bitmap after word rounding.
	idx.segments[1] = &Segment{N: prefixBitmapBudget + 1}
	require.Equal(t, 7, idx.phraseDFWorkers(prefix))
	require.Equal(t, 3, idx.prefixMustWorkers(2))
	idx.segments[0] = &Segment{N: 8 * prefixBitmapBudget}
	require.Equal(t, 1, idx.prefixMustWorkers(2))
	idx.segments = idx.segments[:1]
	require.Equal(t, 1, idx.phraseDFWorkers(prefix))
}

func prefixWidthClauses() []clause {
	clauses := make([]clause, concurrentPrefixSlots+1)
	for i := range clauses {
		clauses[i] = clause{kind: clausePhrase, phrase: []phraseSlot{{term: fmt.Sprintf("stem%02dx", i), star: true}}, weight: 1}
	}
	return clauses
}

func TestShortCJKPrefixCursorAdmission(t *testing.T) {
	clauses := prefixWidthClauses()
	for _, n := range []int{2, concurrentPrefixSlots} {
		t.Run(fmt.Sprintf("prefixes=%d", n), func(t *testing.T) {
			docs := int64(prefixBitmapBudget / n * 8)
			small := &Segment{N: 64}
			largest := &Segment{N: docs}
			idx := &Index{segments: []*Segment{small, largest}}
			pure := BoolQuery{must: clauses[:n]}
			mixed := BoolQuery{should: clauses[:n-1], mustNot: clauses[n-2 : n]}
			for _, q := range []BoolQuery{pure, mixed} {
				require.Equal(t, n, lonePrefixWidth(q))
				require.True(t, idx.admitsPrefixCursors(q))
				largest.N++
				require.Equal(t, int64(prefixBitmapBudget/n+8), idx.maxPrefixBitmapBytes())
				require.False(t, idx.admitsPrefixCursors(q))
				largest.N--
			}
		})
	}
	s := &Segment{N: 8*prefixBitmapBudget + 1}
	idx := &Index{segments: []*Segment{s}}
	require.True(t, idx.admitsPrefixCursors(BoolQuery{must: clauses[:1]}))
	require.False(t, idx.admitsPrefixCursors(BoolQuery{must: clauses[:2]}))
	s.N = 64
	require.True(t, idx.admitsPrefixCursors(BoolQuery{must: clauses[:concurrentPrefixSlots]}))
	require.False(t, idx.admitsPrefixCursors(BoolQuery{must: clauses}))
}

func TestShortCJKPrefixWidthDenseFallback(t *testing.T) {
	clauses := prefixWidthClauses()
	for _, fanout := range []int{1, maxPrefixPostingCursors + 1} {
		t.Run(fmt.Sprintf("fanout=%d", fanout), func(t *testing.T) {
			docs := make([]daatTestDoc, 0, len(clauses)+2)
			var shared strings.Builder
			for i, c := range clauses {
				var body strings.Builder
				stem := c.phrase[0].term
				for j := range fanout {
					fmt.Fprintf(&body, "%s%04d ", stem, j)
				}
				fmt.Fprintf(&shared, "%s0000 ", stem)
				docs = append(docs, daatTestDoc{int64(i), body.String(), int64(i)})
			}
			docs = append(docs, daatTestDoc{int64(len(clauses)), shared.String(), nil},
				daatTestDoc{int64(len(clauses) + 1), "unrelated", nil})
			seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserNgram, docs))
			for _, c := range clauses {
				require.Equal(t, fanout > maxPrefixPostingCursors, seg.newPrefixSlotCursor(c.phrase[0].term).wide)
			}
			idx := NewIndex([]*Segment{{PkType: seg.PkType}, seg}, nil)
			for _, n := range []int{10, concurrentPrefixSlots, concurrentPrefixSlots + 1} {
				for _, mixed := range []bool{false, true} {
					t.Run(fmt.Sprintf("prefixes=%d/mixed=%t", n, mixed), func(t *testing.T) {
						q := BoolQuery{must: clauses[:n]}
						scored, hits := n, 1
						if mixed {
							// At width 10, nine independent SHOULD streams exercise the DAAT heap.
							q = BoolQuery{should: clauses[:n-1], mustNot: clauses[n-1 : n]}
							scored, hits = n-1, n-1
						}
						admitted := n <= concurrentPrefixSlots
						require.Equal(t, admitted, idx.admitsPrefixCursors(q))
						want := denseDAATIndexResults(t, idx, q, BM25, len(docs), nil)
						require.Len(t, want, hits)
						got, err := idx.SearchBoolean(q, BM25, 10, nil)
						require.NoError(t, err)
						requireExactPhraseTopK(t, got, want, 10)
						got, err = seg.SearchBoolean(q, BM25, 10, nil, nil)
						require.NoError(t, err)
						requireExactPhraseTopK(t, got, want, 10)

						// With no admissible result, DAAT never requests any score DF.
						// Dense evaluation still scores every positive clause.
						stats := idx.newGlobalStats()
						got, err = seg.SearchBoolean(q, BM25, 10, ordSet{}, stats)
						require.NoError(t, err)
						require.Empty(t, got)
						if admitted {
							require.Empty(t, stats.phraseDfCache)
						} else {
							require.Len(t, stats.phraseDfCache, scored)
						}
					})
				}
			}
		})
	}
}

func TestShortCJKPrefixNonDeferrableAndGlobalStats(t *testing.T) {
	base := buildDAATTestSegment(t, ParserNgram, []daatTestDoc{
		{0, "北京市 上海市 cloud", int64(1)},
		{1, "北京城 filler", int64(2)},
		{2, "unrelated", nil},
	})
	tail := buildDAATTestSegment(t, ParserNgram, []daatTestDoc{
		{3, "上海市 filler", nil},
		{4, "unrelated", nil},
	})
	idx := NewIndex([]*Segment{base, tail}, nil)
	allow := ordSet{0: {}}
	q := parseDAATTestQuery(t, "+北京", ParserNgram, true)
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		stats := idx.newGlobalStats()
		want, err := base.searchBooleanFull(q, algo, 1, allow, stats)
		require.NoError(t, err)
		got, err := base.SearchBoolean(q, algo, 1, allow, idx.newGlobalStats())
		require.NoError(t, err)
		requireExactPhraseTopK(t, got, want, 1)
		local, err := base.SearchBoolean(q, algo, 1, allow, nil)
		require.NoError(t, err)
		require.NotEqual(t, math.Float32bits(local[0].Score), math.Float32bits(got[0].Score))
	}
	q = parseDAATTestQuery(t, "+北京 +上海", ParserNgram, true)
	for _, weight := range []float32{0, -1, float32(math.NaN())} {
		q.must[0].weight = weight
		require.False(t, pureSinglePrefixMust(q))
		require.False(t, isDAATBoolean(q))
		want := denseDAATIndexResults(t, idx, q, BM25, 1, nil)
		got, err := idx.SearchBoolean(q, BM25, 1, nil)
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Len(t, want, 1)
		require.Equal(t, want[0].Pk, got[0].Pk)
		require.Equal(t, want[0].Include, got[0].Include)
		if math.IsNaN(float64(weight)) {
			require.True(t, math.IsNaN(float64(got[0].Score)))
		} else {
			require.Equal(t, math.Float32bits(want[0].Score), math.Float32bits(got[0].Score))
		}
	}
}

func TestShortCJKPrefixEmptyWideCursor(t *testing.T) {
	empty := &widePrefixCursor{doc: daatEOF} // A failed dictionary walk clears docs and DF.
	valid := &widePrefixCursor{docs: docBitset{0b101, 0b10}, df: 3}
	for _, cursors := range [][]daatPrefixPresenceIter{
		{{wide: empty}, {wide: valid}}, {{wide: valid}, {wide: empty}},
	} {
		for _, live := range []docBitset{nil, {0b1, 0b10}} {
			counts := make([]int, 2)
			scanWidePrefixMust(cursors, counts, live, nil, func(ord int64) {
				t.Errorf("empty cursor produced an intersection at ordinal %d", ord)
			})
			for i, cursor := range cursors {
				want := 0
				if cursor.wide == valid {
					want = 3
					if live != nil {
						want = 2
					}
				}
				require.Equal(t, want, counts[i])
			}
		}
	}
}
