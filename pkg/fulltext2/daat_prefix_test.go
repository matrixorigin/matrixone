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
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

func prefixBoolean(slots []phraseSlot) BoolQuery {
	return BoolQuery{must: []clause{{kind: clausePhrase, phrase: slots, weight: 1}}}
}

// The dense Index path feeds a single heap in segment order. Taking a
// per-segment top-k first can evict different tied rows at a finite LIMIT.
func densePrefixRanked(t testing.TB, idx *Index, q BoolQuery, algo ScoreAlgo, k int, pf *prefilter) []Result {
	t.Helper()
	gs := idx.newGlobalStats()
	h := newTopKHeap(k, idx.globalN)
	for si, seg := range idx.segments {
		allow := andAllow(mkAllow(seg, pf), &livenessMembership{idx: idx, si: si})
		require.NoError(t, seg.searchBooleanFullInto(q, algo, allow, gs, h, si))
	}
	return idx.mergeTopK([]*topKHeap{h}, k)
}

func TestDAATPrefixLimitTies(t *testing.T) {
	q := parseDAATTestQuery(t, `+"foo 中"`, ParserNgram, true)
	docs := []daatTestDoc{
		{1, "foo 中国人", int64(10)}, {2, "foo 中国人", nil}, {3, "foo 中国人", int64(30)},
		{4, "foo 中国人 foo 中国人", int64(40)}, {5, "other", nil},
	}
	seg := buildDAATTestSegment(t, ParserNgram, docs)
	for _, gs := range []*globalStats{nil, NewIndex([]*Segment{seg}, nil).newGlobalStats()} {
		for _, k := range []int{3, 4} {
			want, err := seg.searchBooleanFull(q, TfIdf, k, nil, gs)
			require.NoError(t, err)
			got, err := seg.SearchBoolean(q, TfIdf, k, nil, gs)
			require.NoError(t, err)
			require.Equal(t, pkslice(want), pkslice(got))
			assertDAATResults(t, want, got)
		}
	}
	for _, segs := range [][]*Segment{
		{seg},
		{buildDAATTestSegment(t, ParserNgram, docs[:3]), buildDAATTestSegment(t, ParserNgram, docs[3:])},
	} {
		idx := NewIndex(segs, nil)
		want := densePrefixRanked(t, idx, q, TfIdf, 3, nil)
		// The fourth hit displaces the first heap root, not the last tie.
		require.Equal(t, []any{int64(4), int64(2), int64(3)}, pkslice(want))
		for _, threads := range []int{1, 4} {
			idx.threadsSearch = threads
			got, err := idx.SearchBoolean(q, TfIdf, 3, nil)
			require.NoError(t, err)
			require.Equal(t, pkslice(want), pkslice(got))
			assertDAATResults(t, want, got)
		}
	}
}

func checkPrefixBoolean(t *testing.T, idx *Index, q BoolQuery, filters ...*prefilter) {
	t.Helper()
	require.True(t, isDAATBoolean(q))
	require.True(t, idx.admitsPrefixCursors(q))
	require.True(t, positionalPrefixesFit(q, idx.segments, nil))
	limits := []int{0, 1, 3, 32, math.MaxInt32}
	for _, seg := range idx.segments {
		for _, algo := range []ScoreAlgo{BM25, TfIdf} {
			for _, pf := range filters {
				allow := mkAllow(seg, pf)
				for _, k := range limits {
					want, err := seg.searchBooleanFull(q, algo, k, allow, nil)
					require.NoError(t, err)
					got, err := seg.SearchBoolean(q, algo, k, allow, nil)
					require.NoError(t, err)
					assertDAATResults(t, want, got)
					require.Equal(t, pkslice(want), pkslice(got))
				}
			}
		}
	}
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		for _, pf := range filters {
			all := denseDAATIndexResults(t, idx, q, algo, math.MaxInt32, pf)
			for _, k := range limits {
				want := densePrefixRanked(t, idx, q, algo, k, pf)
				for _, threads := range []int{1, 2, 4, 8} {
					idx.threadsSearch = threads
					got, err := idx.SearchBoolean(q, algo, k, pf)
					require.NoError(t, err)
					assertDAATResults(t, want, got)
					require.Equal(t, pkslice(want), pkslice(got))
				}
			}
			for _, threads := range []int{1, 2, 4, 8} {
				idx.threadsSearch = threads
				seen, emit := collectStream(t)
				require.NoError(t, idx.streamBoolean(q, algo, pf, newStreamSink(idx, false, pf, emit)))
				require.Len(t, seen, len(all))
				for _, r := range all {
					score, ok := seen[r.Pk.(int64)]
					require.True(t, ok)
					require.Equal(t, math.Float32bits(r.Score), math.Float32bits(score))
				}
			}
		}
	}
}

func TestDAATPrefixBoolean(t *testing.T) {
	for _, loaded := range []bool{false, true} {
		for _, dirty := range []bool{false, true} {
			t.Run(fmt.Sprintf("loaded=%t/dirty=%t", loaded, dirty), func(t *testing.T) {
				idx, filter := prefixPhraseParityIndexWithUpdates(t, loaded, dirty)
				pk, err := encodePk(int32(types.T_int64), int64(110))
				require.NoError(t, err)
				one := *filter
				one.docFilter = noAllocMembershipFilter{target: pk}
				cases := prefixPhraseCases(t)
				q := prefixBoolean(cases[1].slots)
				checkPrefixBoolean(t, idx, q, nil, filter, &one)
				for _, tc := range cases[2:6] {
					checkPrefixBoolean(t, idx, prefixBoolean(tc.slots), nil)
				}
				q.should = []clause{q.must[0], prefixBoolean(cases[3].slots).must[0]}
				q.mustNot = prefixBoolean(cases[2].slots).must
				checkPrefixBoolean(t, idx, q, nil)
				q.must = nil
				checkPrefixBoolean(t, idx, q, nil)
			})
		}
	}
}

func BenchmarkDAATPrefixBoolean(b *testing.B) {
	const docs = 8192
	idx := loadedPrefixPhraseCorpus(b, 8, docs, 0)
	pattern := prefixPhraseCases(b)[1].slots
	q := prefixBoolean(pattern)
	for _, threads := range []int{1, 4} {
		idx.threadsSearch = threads
		for _, mode := range []string{"ranked", "stream", "early"} {
			b.Run(fmt.Sprintf("%s/t%d", mode, threads), func(b *testing.B) {
				stop := errors.New("first batch")
				b.ReportAllocs()
				for b.Loop() {
					if mode == "ranked" {
						rows, err := idx.SearchBoolean(q, BM25, 10, nil)
						if err != nil || len(rows) != 10 {
							b.Fatal(err, len(rows))
						}
						continue
					}
					n := 0
					sink := newStreamSink(idx, false, nil, func(out *vectorindex.SearchOutput) error {
						n += out.Keys.N
						if mode == "early" {
							return stop
						}
						PutColumnBuffer(out.Keys)
						return nil
					})
					err := idx.streamBoolean(q, BM25, nil, sink)
					if mode == "early" {
						if !errors.Is(err, stop) || n == 0 {
							b.Fatal(err, n)
						}
					} else if err != nil || n != 8*docs*3/4 {
						b.Fatal(err, n)
					}
				}
			})
		}
	}
	idx.threadsSearch = 1
	for _, pattern := range []string{"+foo -other", `+foo +"foo bark"`} {
		q, err := buildBooleanQuery(pattern, ParserDefault)
		require.NoError(b, err)
		b.Run("control/"+pattern, func(b *testing.B) {
			for b.Loop() {
				got, err := idx.SearchBoolean(q, BM25, 10, nil)
				if err != nil || len(got) != 10 {
					b.Fatal(err, len(got))
				}
			}
		})
	}
}

func TestDAATPrefixRepeatedAndWide(t *testing.T) {
	slots := prefixPhraseCases(t)[5].slots // foo bar* bar*
	q := prefixBoolean(slots)
	const n = maxPrefixPostingCursors
	build := func(offset int, wide bool) *Segment {
		b := NewBuilder("repeated", int32(types.T_int64))
		add := func(i int, words ...WordPos) { b.SetDoc(int64(offset+i), words, nil) }
		add(0, WordPos{Word: "foo"}, WordPos{Word: "bark", Pos: 4}, WordPos{Word: "barge", Pos: 4}, WordPos{Word: "barn", Pos: 9})
		for i := 1; i <= n-3; i++ {
			add(i, WordPos{Word: "foo"}, WordPos{Word: fmt.Sprintf("bar%05d", i), Pos: 4}, WordPos{Word: "barn", Pos: 9})
		}
		add(n-2, WordPos{Word: "foo"})
		add(n-1, WordPos{Word: "other"})
		if wide {
			add(n, WordPos{Word: "barwide"})
		}
		s, err := b.Finish()
		require.NoError(t, err)
		require.Equal(t, !wide, s.prefixFitsDAAT("bar", nil))
		return loadDAATTestSegment(t, s)
	}
	base, tail := build(0, false), build(n, false)
	base.Recency, tail.Recency = 1, 3
	// Reuse the first key after a deletion in a newer segment.
	reuse := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{{1, "foo bark barn", nil}}))
	reuse.Recency = 4
	idx := NewIndex([]*Segment{base, tail, reuse}, map[any]int64{int64(1): 2, int64(2): 2})
	idx.threadsSearch = 4
	require.True(t, positionalPrefixesFit(q, idx.segments, nil))
	require.Equal(t, 3, idx.daatWorkers(q))
	gs := idx.newGlobalStats()
	gs.streamDAATWorkers(q)
	require.False(t, gs.parallelPhraseDF)
	var scratch daatPositionScratch
	defer scratch.close()
	it := base.newDAATPhraseIter(slots, &scratch, nil)
	require.NotNil(t, it)
	defer it.close()
	it.skipTo(0)
	require.EqualValues(t, 0, it.doc())
	require.Equal(t, 2, it.tf(), "true prefix union is rarer than foo and contributes both duplicate positions")
	require.Equal(t, 3, len(scratch.slots))
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		want := denseDAATIndexResults(t, idx, q, algo, math.MaxInt32, nil)
		require.Len(t, want, 2*(n-2)-1)
		for _, k := range []int{3, math.MaxInt32} {
			ranked := densePrefixRanked(t, idx, q, algo, k, nil)
			got, err := idx.SearchBoolean(q, algo, k, nil)
			require.NoError(t, err)
			assertDAATResults(t, ranked, got)
			require.Equal(t, pkslice(ranked), pkslice(got))
		}
		seen, emit := collectStream(t)
		require.NoError(t, idx.streamBoolean(q, algo, nil, newStreamSink(idx, false, nil, emit)))
		require.Len(t, seen, len(want))
		for _, row := range want {
			require.Equal(t, math.Float32bits(row.Score), math.Float32bits(seen[row.Pk.(int64)]))
		}
	}
	stop := errors.New("consumer done")
	calls := 0
	sink := newStreamSink(idx, false, nil, func(*vectorindex.SearchOutput) error { calls++; return stop })
	require.ErrorIs(t, idx.streamBoolean(q, BM25, nil, sink), stop)
	require.Equal(t, 1, calls)
	// The extra term in the last segment must veto the entire DAAT route.
	wide := NewIndex([]*Segment{base, build(n, true)}, nil)
	require.False(t, positionalPrefixesFit(q, wide.segments, nil))
	got, err := wide.SearchBoolean(q, BM25, math.MaxInt32, nil)
	require.NoError(t, err)
	assertDAATResults(t, denseDAATIndexResults(t, wide, q, BM25, math.MaxInt32, nil), got)
	tooMany := prefixBoolean(slices.Repeat(slots, 4))
	require.False(t, positionalPrefixesFit(tooMany, idx.segments, nil))
}

func TestDAATPrefixStreamQuery(t *testing.T) {
	const pattern = `+"foo 中 中"`
	q := parseDAATTestQuery(t, pattern, ParserNgram, true)
	require.Equal(t, []phraseSlot{{term: "foo"}, {term: "中", star: true, off: 4}, {term: "中", star: true, off: 8}}, q.must[0].phrase)
	segs := make([]*Segment, 2)
	for si := range segs {
		docs := make([]daatTestDoc, streamBatch+2)
		for i := range docs {
			docs[i] = daatTestDoc{int64(si*len(docs) + i), "foo 中 中国人", int64(i)}
		}
		docs[0].text = "foo 中国人 中"
		segs[si] = loadDAATTestSegment(t, buildDAATTestSegment(t, ParserNgram, docs))
	}
	idx := NewIndex(segs, nil)
	idx.threadsSearch = 2
	require.True(t, positionalPrefixesFit(q, segs, nil))
	want := denseDAATIndexResults(t, idx, q, BM25, math.MaxInt32, nil)
	require.Len(t, want, 2*(streamBatch+1))
	got, emit := collectStream(t)
	require.NoError(t, idx.StreamQuery([]byte(pattern), true, ParserNgram, BM25, nil, false, emit))
	require.Len(t, got, len(want))
	for _, r := range want {
		require.Equal(t, math.Float32bits(r.Score), math.Float32bits(got[r.Pk.(int64)]))
	}
	stop := errors.New("stop")
	batches := 0
	err := idx.StreamQuery([]byte(pattern), true, ParserNgram, BM25, nil, false, func(o *vectorindex.SearchOutput) error {
		batches++
		if o.Keys.N != streamBatch {
			t.Errorf("first batch size = %d", o.Keys.N)
		}
		return stop
	})
	require.ErrorIs(t, err, stop)
	require.Equal(t, 1, batches)
	gs := idx.newGlobalStats()
	checks := 0
	_, ok := gs.phraseDfUntil(q.must[0].phrase, func() bool { checks++; return checks >= 32 })
	require.False(t, ok)
	require.Empty(t, gs.phraseDfCache)
	require.Equal(t, len(want), gs.phraseDf(q.must[0].phrase))
}

// The acceptance suite also needs coverage of compound Boolean queries.
// Keep an explicit Boolean operand so the ranked query exercises mixed DAAT.
func TestDAATWikiBooleanPrefix(t *testing.T) {
	q := parseDAATTestQuery(t, "+分布式计算项目Foldin* -zzexcluded", ParserGojieba, true)
	seg := buildDAATTestSegment(t, ParserGojieba, []daatTestDoc{
		{1, "分布式计算项目Folding", nil},
		{2, "分布式计算项目Folding zzexcluded", nil},
		{3, "分布式计算项目Folder", nil},
	})
	idx := NewIndex([]*Segment{seg}, nil)
	_, mixed := positionalPrefixWorkers(q)
	require.True(t, mixed)
	_, single := singleTopKPhrase(q)
	require.False(t, single)
	require.True(t, idx.admitsPrefixCursors(q) && positionalPrefixesFit(q, idx.segments, nil))
	got, err := idx.SearchBoolean(q, BM25, 10, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, int64(1), got[0].Pk)
	assertDAATResults(t, densePrefixRanked(t, idx, q, BM25, 10, nil), got)
}

func TestDAATPrefixReplayBoundary(t *testing.T) {
	for _, n := range []int{64, 65} {
		docs := make([]daatTestDoc, n)
		for i := range docs {
			docs[i] = daatTestDoc{int64(i + 1), "foo bark", nil}
		}
		docs[n-1].text = "foo bark foo bark"
		seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, docs))
		idx := NewIndex([]*Segment{seg}, nil)
		q := prefixBoolean(prefixPhraseCases(t)[1].slots)
		q.should, q.must = q.must, nil
		gs := idx.newGlobalStats()
		h := newTopKHeap(3, idx.globalN)
		handled, err := idx.collectPrefixPhrase(q.should[0], TfIdf, nil, gs, 1, nil, h)
		require.NoError(t, err)
		require.Equal(t, n == 64, handled)
		if n > 64 {
			require.Zero(t, h.Len())
			require.Equal(t, n, gs.phraseDfCache[slotsKey(q.should[0].phrase)])
		}
		got, err := idx.SearchBoolean(q, TfIdf, 3, nil)
		require.NoError(t, err)
		want := densePrefixRanked(t, idx, q, TfIdf, 3, nil)
		require.Equal(t, pkslice(want), pkslice(got))
		assertDAATResults(t, want, got)
	}
}
