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
	"fmt"
	"math"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

type daatTestDoc struct {
	pk      int64
	text    string
	include any
}

func buildDAATTestSegment(t testing.TB, parser string, docs []daatTestDoc) *Segment {
	t.Helper()
	tokenize, err := CdcTokenizer(parser)
	require.NoError(t, err)
	b := NewBuilder("daat", int32(types.T_int64), WithIncludeTypes([]int32{int32(types.T_int64)}))
	words := make(map[string][]WordPos)
	for _, doc := range docs {
		wp, ok := words[doc.text]
		if !ok {
			var err error
			wp, err = tokenize(doc.text)
			require.NoError(t, err)
			words[doc.text] = wp
		}
		b.SetDoc(doc.pk, wp, []any{doc.include})
	}
	seg, err := b.Finish()
	require.NoError(t, err)
	return seg
}

func loadDAATTestSegment(t testing.TB, seg *Segment) *Segment {
	t.Helper()
	blob, err := seg.Serialize()
	require.NoError(t, err)
	loaded, err := Deserialize(seg.Id, bytes.NewReader(blob))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, loaded.dict.Close()) })
	return loaded
}

func parseDAATTestQuery(t testing.TB, pattern, parser string, eligible bool) BoolQuery {
	t.Helper()
	q, err := buildBooleanQuery(pattern, parser)
	require.NoError(t, err)
	require.Equal(t, eligible, isDAATBoolean(q), pattern)
	return q
}

func assertDAATResults(t *testing.T, want, got []Result) {
	t.Helper()
	require.Len(t, got, len(want))
	require.Equal(t, resultScoreBits(want), resultScoreBits(got))
	for i := 1; i < len(got); i++ {
		require.GreaterOrEqual(t, got[i-1].Score, got[i].Score, "score order")
	}
	includes := make(map[any][]any, len(want))
	for _, r := range want {
		includes[r.Pk] = r.Include
	}
	for _, r := range got {
		values, ok := includes[r.Pk]
		require.True(t, ok, "unexpected or duplicate PK %v", r.Pk)
		require.Equal(t, values, r.Include, "INCLUDE for PK %v", r.Pk)
		delete(includes, r.Pk)
	}
}

func TestDAATSegmentParity(t *testing.T) {
	seg := buildDAATTestSegment(t, ParserNgram, []daatTestDoc{
		{0, "a b c d", int64(10)},
		{1, "c d a b", nil},
		{2, "a b a b c x d", int64(20)},
		{3, "a x b c d", int64(30)},
		{4, "c d c d a b", int64(40)},
		{5, "a b c d", nil},
		{6, "a a a", int64(10)},
		{7, "word 中文简体字典集", int64(70)},
		{8, "中文简体字典集", int64(80)},
		{9, "中文简体字", nil},
		{10, "其他词 中文简", int64(100)},
		{11, strings.Repeat("foo ", 350), nil},
		{12, strings.Repeat("a b ", 300), int64(120)},
		{13, "a b c d e f g h i j k l", int64(130)},
		{14, "e f g h i j k m", nil},
		{15, "nothing", nil},
		{16, "a b c d e f g h i j", int64(160)},
	})
	cases := []struct {
		pattern  string
		fallback bool
	}{
		{pattern: `+"a b" +"c d"`},
		{pattern: `+"a b" -"c d"`},
		{pattern: `+"a b" "c d"`},
		{pattern: `"a b" "c d"`},
		{pattern: `"a b" "c d" -a`},
		{pattern: `+a +"b c"`},
		{pattern: `+"a b" -c`},
		{pattern: `+a -b`},
		{pattern: `+a -a`},
		{pattern: `+"a b" +"a b"`},
		{pattern: `>"a b" <"c d"`},
		{pattern: `+"a b" "a b"`},
		{pattern: `+foo "foo"`},
		{pattern: `+"foo" -missing`},
		{pattern: `+foo -missing`},
		{pattern: `+"a b" -missing`},
		{pattern: `+"a b" +"c missing"`},
		{pattern: `+"a b" +"b a d"`},                      // all slots present, phrase absent
		{pattern: `"a b" "c d" e f g h i j k l m`},        // heap merge
		{pattern: `>a "c d" <"a" b e f g h i j k l m -e`}, // shared term/phrase and optional/excluded cursors
		{pattern: `+中文简 +"中文简体字"`},
		{pattern: `+中文简体字 "中文简体字典集"`},
		{pattern: `"中文简" "中文简体字典集" -"中文简体字"`},
		{pattern: `+"a b" ~"c d"`, fallback: true},
		{pattern: `+"a b" (c d)`, fallback: true},
		{pattern: `+"a b" word*`, fallback: true},
		{pattern: `+"a b" -"中"`},
		{pattern: `+中文简 "中文"`},
	}
	for _, source := range []struct {
		name string
		seg  *Segment
	}{{"build", seg}, {"loaded", loadDAATTestSegment(t, seg)}} {
		for _, tc := range cases {
			t.Run(source.name+"/"+tc.pattern, func(t *testing.T) {
				q := parseDAATTestQuery(t, tc.pattern, ParserNgram, !tc.fallback)
				for _, algo := range []ScoreAlgo{BM25, TfIdf} {
					for _, allow := range []Membership{nil, ordSet{0: {}, 3: {}, 4: {}, 7: {}, 9: {}, 11: {}, 12: {}, 16: {}}} {
						for _, k := range []int{1, 3, 32, math.MaxInt32} {
							want, err := source.seg.searchBooleanFull(q, algo, math.MaxInt32, allow, nil)
							require.NoError(t, err)
							got, err := source.seg.SearchBoolean(q, algo, k, allow, nil)
							require.NoError(t, err)
							requireExactPhraseTopK(t, got, want, k)
						}
					}
				}
			})
		}
		// The same doc supplies both the capped posting TF and the uncapped
		// position TF. Check the absolute score in addition to dense parity.
		got, err := source.seg.SearchBoolean(parseDAATTestQuery(t, `+foo "foo"`, ParserNgram, true), TfIdf, 1, nil, nil)
		require.NoError(t, err)
		require.Equal(t, []any{int64(11)}, pkslice(got))
		idf := idfSquared(source.seg.N, 1)
		want := float32(MaxCappedTf*idf) + float32(350*idf)
		require.Equal(t, math.Float32bits(want), math.Float32bits(got[0].Score))
		got, err = source.seg.SearchBoolean(parseDAATTestQuery(t, `+"a b" -missing`, ParserNgram, true), TfIdf, 1, nil, nil)
		require.NoError(t, err)
		require.Equal(t, []any{int64(12)}, pkslice(got))
		require.Equal(t, math.Float32bits(float32(300*idfSquared(source.seg.N, 8))), math.Float32bits(got[0].Score))
	}
}

func TestDAATScoreOrder(t *testing.T) {
	docs := make([]daatTestDoc, 16)
	for i := range docs {
		docs[i] = daatTestDoc{int64(i), "filler", nil}
	}
	docs[0].text = "a b c d"
	docs[1].text, docs[2].text = "a b", "a b"
	docs[3].text, docs[4].text = "a", "a"
	docs[5].text = "e f g h i j k l m"
	seg := buildDAATTestSegment(t, ParserDefault, docs)
	q := parseDAATTestQuery(t, `+a +b +"c d"`, ParserDefault, true)
	a, b, c := float32(idfSquared(16, 5)), float32(idfSquared(16, 3)), float32(idfSquared(16, 1))
	queryOrder := math.Float32bits((a + b) + c)
	probeOrder := math.Float32bits((c + b) + a)
	require.NotEqual(t, queryOrder, probeOrder, "fixture must distinguish the summation orders")
	want, err := seg.searchBooleanFull(q, TfIdf, 1, nil, nil)
	require.NoError(t, err)
	require.Len(t, want, 1)
	require.Equal(t, queryOrder, math.Float32bits(want[0].Score))
	got, err := seg.SearchBoolean(q, TfIdf, 1, nil, nil)
	require.NoError(t, err)
	assertDAATResults(t, want, got)

	// Both occurrences of a share a cursor. Grouping its contributions in
	// heap traversal order would move the second occurrence ahead of b.
	q = parseDAATTestQuery(t, `a b a "c d" e f g h i j k l m`, ParserDefault, true)
	queryOrder = math.Float32bits(((a + b) + a) + c)
	require.NotEqual(t, queryOrder, math.Float32bits(((a+a)+b)+c))
	for _, source := range []*Segment{seg, loadDAATTestSegment(t, seg)} {
		want, err = source.searchBooleanFull(q, TfIdf, 1, ordSet{0: {}}, nil)
		require.NoError(t, err)
		require.Len(t, want, 1)
		require.Equal(t, int64(0), want[0].Pk)
		require.Equal(t, queryOrder, math.Float32bits(want[0].Score))
		got, err = source.SearchBoolean(q, TfIdf, 1, ordSet{0: {}}, nil)
		require.NoError(t, err)
		assertDAATResults(t, want, got)
	}
}

type countingDAATPostingIter struct {
	daatPostingIter
	docCalls *int
}

func (it *countingDAATPostingIter) doc() int64 {
	(*it.docCalls)++
	return it.daatPostingIter.doc()
}

func TestDAATWideUnionWork(t *testing.T) {
	const width, hitsPerClause = 512, 16
	const candidates = width * hitsPerClause
	for _, role := range []string{"should_union", "must_should", "must_not_disjoint", "must_not_dense"} {
		t.Run(role, func(t *testing.T) {
			var union daatUnion
			docCalls := 0
			for i := range width {
				docs := make([]int64, hitsPerClause)
				for j := range docs {
					docs[j] = int64(2 * (j*width + i))
					switch role {
					case "must_not_disjoint":
						docs[j]++
					case "must_not_dense":
						docs[j] = int64(2 * j)
					}
				}
				union.add(&daatClauseState{it: &countingDAATPostingIter{
					daatPostingIter: daatPostingIter{flat: &termPostings{docIDs: docs}, ord: -1},
					docCalls:        &docCalls,
				}})
			}

			var matches []*daatClauseState
			d := int64(0)
			for i := range candidates {
				switch role {
				case "should_union":
					d = union.seek(d)
					require.EqualValues(t, 2*i, d)
				case "must_should":
					d = int64(2 * i)
					require.True(t, union.probe(d, false))
				case "must_not_disjoint":
					require.False(t, union.contains(int64(2*i)))
					continue
				case "must_not_dense":
					if i < hitsPerClause {
						require.True(t, union.contains(int64(2*i)))
					}
					continue
				}
				matches = union.collectMatches(d, matches[:0])
				require.Len(t, matches, 1)
				require.Equal(t, d, matches[0].it.doc(), "the scoring cursor must point at the hit")
				d++
			}
			if role == "must_not_dense" {
				// Even with every clause matching every candidate, one veto is enough.
				require.Less(t, docCalls, width)
			} else {
				require.Less(t, docCalls, candidates*32)
			}
		})
	}
}

func TestDAATUnionSharedCursor(t *testing.T) {
	var union daatUnion
	for range daatUnionLinearLimit + 1 {
		union.add(&daatClauseState{it: &daatPostingIter{
			flat: &termPostings{docIDs: []int64{0, 2}}, ord: -1,
		}})
	}
	require.EqualValues(t, 0, union.seek(0))
	// A different role moves the root and a child while their cached keys
	// still point to zero. The child's descendants may still match zero.
	union.entries[0].state.it.advance()
	union.entries[1].state.it.advance()
	require.EqualValues(t, 0, union.seek(0))
	require.Len(t, union.collectMatches(0, nil), daatUnionLinearLimit-1)
	require.EqualValues(t, 2, union.seek(1))
	require.Len(t, union.collectMatches(2, nil), daatUnionLinearLimit+1)
	require.EqualValues(t, daatEOF, union.seek(3))
}

func TestDAATPhraseCandidateDecoding(t *testing.T) {
	seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{
		{0, "hot token other", nil},
		{1, "rare match gate hot gap token other", nil},
		{2, "hot token other", nil},
		{3, "rare match gate hot token other", nil},
		{4, "gate hot", nil},
		{5, "hot token other", nil},
		{6, "gate hot token", nil},
		{7, "gate hot token other", nil},
	}))
	phrase := func(t *testing.T, text string, allow Membership) *daatPhraseIter {
		t.Helper()
		q := parseDAATTestQuery(t, `+"`+text+`"`, ParserDefault, true)
		var scratch daatPositionScratch
		it := seg.newDAATPhraseIter(q.must[0].phrase, &scratch, allow)
		require.NotNil(t, it)
		t.Cleanup(scratch.close)
		t.Cleanup(it.close)
		return it
	}
	posting := func(t *testing.T, text string) *daatPostingIter {
		t.Helper()
		it := seg.newDAATPostingIter(text, nil)
		require.NotNil(t, it)
		t.Cleanup(it.close)
		return it
	}
	assertNoPositions := func(t *testing.T, it *daatPhraseIter) {
		t.Helper()
		require.Empty(t, it.scratch.slots)
		for _, c := range it.cursors {
			require.Equal(t, -1, c.curPosBlk)
		}
	}
	t.Run("required_miss_and_resume", func(t *testing.T) {
		it := phrase(t, "hot token", nil)
		gate := posting(t, "gate")
		must := []daatIter{it, gate}
		require.True(t, primeDAATMust(must))
		require.Same(t, gate, must[0])
		assertNoPositions(t, it)
		var hits []int64
		intersectDAAT(must, ordSet{1: {}}, nil, func(d int64) { hits = append(hits, d) })
		require.Empty(t, hits)
		// Ordinal 1 misses by position. Ordinal 2 is a hit, but is never a candidate.
		require.EqualValues(t, 1, it.missDoc)
		for _, c := range it.cursors {
			require.Equal(t, 2, c.nextPosSlot)
		}
		var fresh daatPositionScratch
		it.scratch = &fresh
		defer fresh.close()
		hit, next := it.probeDoc(1)
		require.False(t, hit)
		require.EqualValues(t, 2, next)
		require.Empty(t, fresh.slots, "a second role must reuse the position miss")
		it.skipTo(3)
		require.EqualValues(t, 3, it.doc())
		it.advance()
		require.EqualValues(t, 5, it.doc())
	})
	t.Run("posting_wins_df_tie", func(t *testing.T) {
		it := phrase(t, "other gate", nil)
		gate := posting(t, "gate")
		require.Equal(t, gate.df(), it.df())
		must := []daatIter{it, gate}
		require.True(t, primeDAATMust(must))
		require.Same(t, gate, must[0])
		assertNoPositions(t, it)
	})
	t.Run("posting_and_where_before_phrase", func(t *testing.T) {
		it := phrase(t, "hot token", nil)
		gate, other := posting(t, "gate"), posting(t, "other")
		gate.skipTo(6)
		// The posting rejects 6, and WHERE rejects 7. Both have aligned phrase slots.
		intersectDAAT([]daatIter{gate, it, other}, ordSet{6: {}}, nil, func(d int64) { t.Errorf("unexpected hit: %d", d) })
		assertNoPositions(t, it)
	})
	t.Run("driving_phrase_where", func(t *testing.T) {
		it := phrase(t, "hot token", ordSet{4: {}})
		it.skipTo(0)
		require.EqualValues(t, daatEOF, it.doc())
		assertNoPositions(t, it)
	})
	t.Run("slot_lower_bounds", func(t *testing.T) {
		it := phrase(t, "other hot", nil)
		hit, next := it.probeDoc(4) // the anchor "other" jumps to 5
		require.False(t, hit)
		require.EqualValues(t, 5, next)
		assertNoPositions(t, it)
		it = phrase(t, "other gate", nil)
		hit, next = it.probeDoc(4) // the anchor "gate" aligns, "other" jumps
		require.False(t, hit)
		require.EqualValues(t, 5, next)
		assertNoPositions(t, it)
		hit, next = it.probeDoc(8)
		require.False(t, hit)
		require.EqualValues(t, daatEOF, next)
	})
	t.Run("excluded_and_optional", func(t *testing.T) {
		driver, it := phrase(t, "rare match", nil), phrase(t, "hot token", nil)
		var mustNot, should daatUnion
		state := &daatClauseState{it: it}
		mustNot.add(state)
		should.add(state)
		driver.skipTo(0)
		require.EqualValues(t, 1, driver.doc())
		require.False(t, mustNot.contains(driver.doc()))
		require.False(t, should.probe(driver.doc(), false))
		for _, c := range it.cursors {
			require.Equal(t, 2, c.nextPosSlot)
		}
		driver.advance()
		require.EqualValues(t, 3, driver.doc())
		require.True(t, should.probe(driver.doc(), false))
		require.Equal(t, []*daatClauseState{state}, should.collectMatches(3, nil))
		var fresh daatPositionScratch
		it.scratch = &fresh
		defer fresh.close()
		require.True(t, mustNot.contains(driver.doc()))
		require.Empty(t, fresh.slots, "a second role must reuse the latched hit")
	})
}

func denseDAATIndexResults(t testing.TB, idx *Index, q BoolQuery, algo ScoreAlgo, k int, filter *prefilter) []Result {
	t.Helper()
	gs := idx.newGlobalStats()
	var all []Result
	for si, seg := range idx.segments {
		allow := andAllow(mkAllow(seg, filter), &livenessMembership{idx: idx, si: si})
		hits, err := seg.searchBooleanFull(q, algo, k, allow, gs)
		require.NoError(t, err)
		all = append(all, hits...)
	}
	return topKResults(all, k)
}

func TestDAATWidePhraseUnionParity(t *testing.T) {
	const width = 12
	var common, bonus, optional, excluded strings.Builder
	common.WriteString("required gate ")
	optional.WriteString(` "required gate" "block neg0" "block neg1"`)
	for i := range width {
		fmt.Fprintf(&common, "bonus gap opt%d block gap neg%d ", i, i)
		fmt.Fprintf(&bonus, "bonus opt%d ", i)
		fmt.Fprintf(&optional, ` "bonus opt%d"`, i)
		fmt.Fprintf(&excluded, ` -"block neg%d"`, i)
	}
	base := buildDAATTestSegment(t, ParserDefault, []daatTestDoc{
		{10, common.String() + bonus.String(), int64(100)}, // superseded
		{11, common.String() + bonus.String(), int64(101)},
		{12, common.String() + bonus.String(), int64(102)}, // deleted
		{13, common.String() + "block neg11", int64(103)},  // late heap veto
		{14, common.String() + bonus.String(), int64(59)},  // INCLUDE rejects
		{15, common.String() + bonus.String(), int64(105)}, // PK filter rejects
	})
	tail := buildDAATTestSegment(t, ParserDefault, []daatTestDoc{
		{10, common.String() + "bonus opt2", int64(210)},
		{19, common.String() + bonus.String(), int64(219)}, // follows misses at the previous ordinal
		{20, common.String() + "block neg0", int64(220)},   // shared SHOULD/MUST NOT
		{21, common.String() + bonus.String(), int64(221)},
		{22, common.String(), int64(222)},
	})
	mp := mpool.MustNewZero()
	keys := vector.NewVec(types.T_int64.ToType(), mp)
	defer keys.Free(mp)
	for _, pk := range []int64{10, 11, 12, 13, 14, 19, 20, 21, 22} {
		require.NoError(t, vector.AppendFixed(keys, pk, false, mp))
	}
	encoded, err := docfilter.Build(keys)
	require.NoError(t, err)
	pkFilter, err := docfilter.New(encoded)
	require.NoError(t, err)
	defer pkFilter.Free()
	filter := &prefilter{docFilter: pkFilter, include: []compiledIncludePred{{col: 0, kind: incGe, ints: []int64{60}}}}
	for _, source := range []struct {
		name     string
		segments []*Segment
	}{
		{"built", []*Segment{base, tail}},
		{"loaded", []*Segment{loadDAATTestSegment(t, base), loadDAATTestSegment(t, tail)}},
	} {
		t.Run(source.name, func(t *testing.T) {
			source.segments[1].Recency = 2
			idx := NewIndex(source.segments, map[any]int64{int64(12): 1})
			idx.threadsSearch = 8
			for _, tc := range []struct {
				name, pattern string
				pks           []any
			}{
				{"required", `+"required gate"` + optional.String() + excluded.String(), []any{int64(10), int64(11), int64(19), int64(21), int64(22)}},
				{"optional", strings.TrimSpace(optional.String()) + excluded.String(), []any{int64(10), int64(11), int64(19), int64(21), int64(22)}},
				{"contradictory", `+"required gate"` + optional.String() + excluded.String() + ` -"required gate"`, nil},
			} {
				t.Run(tc.name, func(t *testing.T) {
					q := parseDAATTestQuery(t, tc.pattern, ParserDefault, true)
					require.GreaterOrEqual(t, len(q.should), width)
					require.GreaterOrEqual(t, len(q.mustNot), width)
					for _, algo := range []ScoreAlgo{BM25, TfIdf} {
						want := denseDAATIndexResults(t, idx, q, algo, math.MaxInt32, filter)
						got, err := idx.SearchQuery([]byte(tc.pattern), true, ParserDefault, algo, math.MaxInt32, filter)
						require.NoError(t, err)
						require.ElementsMatch(t, tc.pks, pkslice(got))
						assertDAATResults(t, want, got)
						for _, r := range got {
							if r.Pk == int64(10) {
								require.Equal(t, []any{int64(210)}, r.Include)
							}
						}
					}
				})
			}
		})
	}
}

func TestDAATParallelPhraseDF(t *testing.T) {
	loaded := make([]*Segment, 8)
	for si := range loaded {
		pk := int64(si * 10)
		update := "red blue"
		if si == len(loaded)-1 {
			update = "red gap blue"
		}
		loaded[si] = loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{
			{pk, "red blue red blue", int64(1)},
			{pk + 1, "red gap blue", int64(2)},
			{pk + 2, "red blue", int64(3)},
			{1000, update, int64(4)},
		}))
		loaded[si].Recency = int64(si)
	}
	idx := NewIndex(loaded, map[any]int64{int64(2): 8, int64(22): 8, int64(42): 8, int64(62): 8})
	require.NotNil(t, idx.liveOrd[0])
	require.Nil(t, idx.liveOrd[7])
	const pattern = `+red +"red blue"`
	q := parseDAATTestQuery(t, pattern, ParserDefault, true)
	prefix := slices.Clone(q.must[1].phrase)
	prefix[0].term, prefix[0].star = "re", true
	filter := &prefilter{include: []compiledIncludePred{{col: 0, kind: incGe, ints: []int64{3}}}}
	idx.threadsSearch = 1
	algos := []ScoreAlgo{BM25, TfIdf}
	want := make([][]Result, len(algos))
	for i, algo := range algos {
		want[i] = denseDAATIndexResults(t, idx, q, algo, math.MaxInt32, filter)
		require.Len(t, want[i], 4)
	}
	for _, procs := range []int{1, 2, 4} {
		for _, workers := range []int{1, 2, 4, 8} {
			t.Run(fmt.Sprintf("procs=%d/threads=%d", procs, workers), func(t *testing.T) {
				previous := runtime.GOMAXPROCS(procs)
				t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
				idx.threadsSearch = workers
				gs := idx.newGlobalStats()
				gs.parallelPhraseDF = true
				require.Equal(t, workers, idx.phraseDFWorkers(q.must[1].phrase))
				require.Equal(t, 12, gs.phraseDf(q.must[1].phrase))
				require.Equal(t, 21, gs.phraseDf([]phraseSlot{{term: "red"}}))
				require.Equal(t, 12, gs.phraseDf(prefix))
				start := make(chan struct{})
				var wg sync.WaitGroup
				results := make([][]Result, len(algos))
				errs := make([]error, len(algos))
				for i, algo := range algos {
					wg.Go(func() {
						<-start
						results[i], errs[i] = idx.SearchQuery([]byte(pattern), true, ParserDefault, algo, math.MaxInt32, filter)
					})
				}
				close(start)
				wg.Wait()
				for i := range algos {
					require.NoError(t, errs[i])
					assertDAATResults(t, want[i], results[i])
				}
			})
		}
	}
}

func TestDAATPhraseDFPositionBudget(t *testing.T) {
	const segments = 4
	loaded := make([]*Segment, segments)
	content := "gate " + strings.Repeat("hot warm hot 热气 ", 1<<16)
	for si := range loaded {
		pk := int64(2 * si)
		var include any = pk
		if si == segments-1 {
			include = nil
		}
		loaded[si] = loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{
			{pk, content, include},
			{pk + 1, "gate unrelated", pk + 1},
		}))
	}
	idx := NewIndex(loaded, map[any]int64{int64(0): 1})
	idx.threadsSearch = segments
	filter := &prefilter{include: []compiledIncludePred{{col: 0, kind: incGe, ints: []int64{0}}}}

	for _, tc := range []struct {
		pattern string
		exact   bool
	}{
		{`+gate +"hot warm"`, true},
		{`+gate +"hot 热"`, false},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			q := parseDAATTestQuery(t, tc.pattern, ParserDefault, true)
			slots := q.must[1].phrase
			require.Len(t, slots, 2)
			require.Equal(t, tc.exact, exactPhraseSlots(slots))
			require.Equal(t, segments, idx.phraseWorkers(slots))
			require.Equal(t, 1, idx.phraseDFWorkers(slots))

			for _, algo := range []ScoreAlgo{BM25, TfIdf} {
				all := denseDAATIndexResults(t, idx, q, algo, 10, filter)
				require.ElementsMatch(t, []any{int64(2), int64(4)}, pkslice(all))
				streamed := make(map[any]uint32)
				err := idx.StreamQuery([]byte(tc.pattern), true, ParserDefault, algo, filter, false,
					func(out *vectorindex.SearchOutput) error {
						defer PutColumnBuffer(out.Keys)
						for i, score := range out.Dists {
							pk := types.DecodeInt64(out.Keys.Data[8*i:])
							require.NotContains(t, streamed, pk)
							streamed[pk] = math.Float32bits(score)
						}
						return nil
					})
				require.NoError(t, err)
				require.Equal(t, resultScoreBits(all), streamed)
				got, err := idx.SearchBoolean(q, algo, 1, filter)
				require.NoError(t, err)
				requireExactPhraseTopK(t, got, all, 1)
			}
		})
	}
}

func TestDAATConcurrentSearchQuery(t *testing.T) {
	segments := make([]*Segment, 8)
	for i := range segments {
		base := int64(i * 10)
		built := buildDAATTestSegment(t, ParserNgram, []daatTestDoc{
			{base, "a b c d", int64(i)},
			{base + 1, "a b c d c d", int64(i + 30)},
			{base + 2, "a b 中文简体字典集", int64(i + 40)},
			{base + 3, "c d", nil},
			{0, "a b c d 中文简体字典集", int64(i + 20)}, // updates reuse a PK in every segment
		})
		segments[i] = loadDAATTestSegment(t, built)
		segments[i].Recency = int64(i)
	}
	idx := NewIndex(segments, map[any]int64{int64(0): 6, int64(1): 2, int64(12): 4})
	idx.threadsSearch = 8
	require.NotNil(t, idx.liveOrd[0])
	mp := mpool.MustNewZero()
	keys := vector.NewVec(types.T_int64.ToType(), mp)
	defer keys.Free(mp)
	for _, pk := range []int64{1, 2, 12, 22, 32, 42, 52, 61, 62, 71, 72} {
		require.NoError(t, vector.AppendFixed(keys, pk, false, mp))
	}
	encoded, err := docfilter.Build(keys)
	require.NoError(t, err)
	pkFilter, err := docfilter.New(encoded)
	require.NoError(t, err)
	defer pkFilter.Free()
	filter := &prefilter{
		docFilter: pkFilter,
		include:   []compiledIncludePred{{col: 0, kind: incGe, ints: []int64{35}}},
	}

	type request struct {
		pattern string
		algo    ScoreAlgo
		want    []Result
	}
	patterns := [...]string{`+"a b" +"c d"`, `+"a b" -"c d"`, `+"a b" "c d" a`, `"a b" "c d" -"中文简体字"`}
	algos := [...]ScoreAlgo{BM25, TfIdf}
	requests := make([]request, 0, len(patterns)*len(algos))
	for _, pattern := range patterns {
		q := parseDAATTestQuery(t, pattern, ParserNgram, true)
		for _, algo := range algos {
			want := denseDAATIndexResults(t, idx, q, algo, math.MaxInt32, filter)
			require.NotEmpty(t, want)
			requests = append(requests, request{pattern, algo, want})
		}
	}

	// Independent oracle for the dirty term-frequency path shared with the dense scorer.
	wantDF := 0
	for si, s := range idx.segments {
		p, ok := s.lookup("a")
		require.True(t, ok)
		wantDF += materializedLiveDF(p, idx.liveOrd[si])
	}
	require.Equal(t, wantDF, idx.newGlobalStats().df("a"))

	start := make(chan struct{})
	var wg sync.WaitGroup
	type response struct {
		got []Result
		err error
	}
	responses := make([][4]response, len(requests))
	for i, req := range requests {
		wg.Go(func() {
			<-start
			for j := range responses[i] {
				got, err := idx.SearchQuery([]byte(req.pattern), true, ParserNgram, req.algo, math.MaxInt32, filter)
				responses[i][j] = response{got, err}
			}
		})
	}
	close(start)
	wg.Wait()
	for i, req := range requests {
		t.Run(fmt.Sprintf("%s/%d", req.pattern, req.algo), func(t *testing.T) {
			for _, r := range responses[i] {
				require.NoError(t, r.err)
				assertDAATResults(t, req.want, r.got)
			}
		})
	}

	q := parseDAATTestQuery(t, `+"a b" "c d" a`, ParserNgram, true)
	unfiltered, err := idx.SearchBoolean(q, TfIdf, math.MaxInt32, nil)
	require.NoError(t, err)
	seen := make(map[any][]any)
	for _, hit := range unfiltered {
		seen[hit.Pk] = hit.Include
	}
	require.NotContains(t, seen, int64(1))
	require.NotContains(t, seen, int64(12))
	require.Equal(t, []any{int64(27)}, seen[int64(0)], "newest reused PK survives the delete")
}

func TestDAATCorruptDirectory(t *testing.T) {
	corrupt := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{{1, "a b", nil}}))
	off, found, err := corrupt.dict.get("b")
	require.NoError(t, err)
	require.True(t, found)
	dir, ok := corrupt.readTermDirectory(int(off))
	require.True(t, ok)
	// Keep the header but truncate the block directory.
	corrupt.ranking = corrupt.ranking[:len(corrupt.ranking)-len(dir.ranking)]
	healthy := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{{2, "a b", int64(2)}}))
	idx := NewIndex([]*Segment{corrupt, healthy}, nil)
	for _, tc := range []struct {
		pattern string
		want    []any
	}{
		{`+"a b" a`, []any{int64(2)}},
		{`+a -"a b"`, []any{int64(1)}},
		{`+b "a"`, []any{int64(2)}},
		{`"a b" "a"`, []any{int64(1), int64(2)}},
	} {
		q := parseDAATTestQuery(t, tc.pattern, ParserDefault, true)
		for _, algo := range []ScoreAlgo{BM25, TfIdf} {
			want := denseDAATIndexResults(t, idx, q, algo, math.MaxInt32, nil)
			got, err := idx.SearchBoolean(q, algo, math.MaxInt32, nil)
			require.NoError(t, err)
			require.ElementsMatch(t, tc.want, pkslice(got))
			assertDAATResults(t, want, got)
		}
	}
}

func TestDAATCorruptPhrasePostingResumesAfterBlock(t *testing.T) {
	const otherTerms = "extra0 extra1 extra2 extra3 extra4 extra5 extra6 extra7 extra8"
	docs := make([]daatTestDoc, BlockSize+4)
	for i := range docs {
		content := "alpha beta"
		switch i {
		case 0, BlockSize - 1, BlockSize + 1:
			content += " gate"
		case BlockSize + 3:
			content = otherTerms
		}
		docs[i] = daatTestDoc{int64(i), content, int64(i)}
	}
	seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, docs))
	directory, ok := seg.validatedPhraseDirectory("beta")
	require.True(t, ok)
	first, ok := directory.next()
	require.True(t, ok)
	require.EqualValues(t, BlockSize-1, first.lastDoc)
	require.Equal(t, 2*BlockSize, len(first.docs))
	// Corrupt the last ordinal in the first block, leaving its directory and
	// the following block intact. The posting is still a one-byte gap.
	first.docs[BlockSize-1] = byte(seg.N - (BlockSize - 2))
	next, ok := directory.next()
	require.True(t, ok)
	require.EqualValues(t, BlockSize+2, next.lastDoc)
	idx := NewIndex([]*Segment{seg}, nil)

	for _, tc := range []struct {
		name, pattern string
		want          []any
	}{
		{"phrase_driver", `+"alpha beta" gate`, nil},
		{"phrase_follower", `+gate +"alpha beta"`, []any{int64(0), int64(BlockSize + 1)}},
		{"phrase_exclusion", `+gate -"alpha beta"`, []any{int64(BlockSize - 1)}},
		{"phrase_score", `+gate "alpha beta"`, []any{int64(0), int64(BlockSize - 1), int64(BlockSize + 1)}},
		{"phrase_exclusion_heap", `+gate -"alpha beta" -` + strings.ReplaceAll(otherTerms, " ", " -"), []any{int64(BlockSize - 1)}},
		{"phrase_score_heap", `+gate "alpha beta" ` + otherTerms, []any{int64(0), int64(BlockSize - 1), int64(BlockSize + 1)}},
		{"phrase_union", `gate "alpha beta"`, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := parseDAATTestQuery(t, tc.pattern, ParserDefault, true)
			wantPKs := tc.want
			if wantPKs == nil {
				for ord := range BlockSize + 3 {
					if ord != BlockSize-1 || tc.name == "phrase_union" {
						wantPKs = append(wantPKs, int64(ord))
					}
				}
			}
			for _, algo := range []ScoreAlgo{BM25, TfIdf} {
				k := len(docs)
				want := denseDAATIndexResults(t, idx, q, algo, k, nil)
				require.ElementsMatch(t, wantPKs, pkslice(want))
				got, err := idx.SearchBoolean(q, algo, k, nil)
				require.NoError(t, err)
				assertDAATResults(t, want, got)
			}
		})
	}
}

func TestDAATPresenceDoesNotComputeIDF(t *testing.T) {
	seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{
		{0, "a b c d", nil},
		{1, "a b e f", nil},
		{2, "a b", nil},
	}))
	idx := NewIndex([]*Segment{seg}, nil)
	q := parseDAATTestQuery(t, `+"a b" "e f" -"c d" -d`, ParserDefault, true)
	gs := idx.newGlobalStats()
	got, err := seg.SearchBoolean(q, TfIdf, 10, ordSet{0: {}, 2: {}}, gs)
	require.NoError(t, err)
	require.Equal(t, []any{int64(2)}, pkslice(got))
	require.Equal(t, map[string]int{slotsKey(q.must[0].phrase): 3}, gs.phraseDfCache)
	require.Empty(t, gs.dfCache)

	gs = idx.newGlobalStats()
	got, err = seg.SearchBoolean(q, TfIdf, 10, ordSet{}, gs)
	require.NoError(t, err)
	require.Empty(t, got)
	require.Empty(t, gs.phraseDfCache)
	require.Empty(t, gs.dfCache)
}

func TestDAATAllocationDoesNotScaleWithSegment(t *testing.T) {
	info, _ := debug.ReadBuildInfo()
	raceBuild := info != nil && slices.Contains(info.Settings, debug.BuildSetting{Key: "-race", Value: "true"})
	if raceBuild {
		// The race runtime randomly drops sync.Pool entries. Keep the same
		// result checks here and measure allocation growth in the normal build.
		t.Log("race build: checking result parity without measuring allocations")
	}

	build := func(n int) *Index {
		docs := make([]daatTestDoc, n)
		for i := range docs {
			docs[i] = daatTestDoc{int64(i), "a x b c y d", nil}
		}
		docs[n/2].text, docs[n-1].text = "a b c d", "a b"
		s := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, docs))
		return NewIndex([]*Segment{s}, map[any]int64{int64(BlockSize): 1})
	}
	small, large := build(1024), build(65536)
	measure := func(search func() ([]Result, error), hits int) uint64 {
		t.Helper()
		// sync.Pool has per-P private slots and may discard scratch at GC.
		// Keep warmup and this bounded sample on one P without intervening
		// automatic collections. A single cold scratch skews all 16 runs.
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
		defer debug.SetGCPercent(debug.SetGCPercent(-1))

		// Warm pooled buffers and measure bytes, since the allocation count
		// alone misses posting directories that grow with the number of blocks.
		warm, err := search()
		require.NoError(t, err)
		require.Len(t, warm, hits)
		const runs = 16
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range runs {
			got, err := search()
			if err != nil || len(got) != hits {
				t.Fatalf("want %d hits, got %d (%v)", hits, len(got), err)
			}
		}
		runtime.ReadMemStats(&after)
		return (after.TotalAlloc - before.TotalAlloc) / runs
	}
	for _, tc := range []struct {
		pattern string
		hits    int
	}{
		{`+"a b" +"c d"`, 1},
		{`+"a b" -"c d"`, 1},
		{`"a b" "c d"`, 2},
		{`+"a b" a`, 2}, // exercises dense atomic postings and live term DF on a dirty loaded segment
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			q := parseDAATTestQuery(t, tc.pattern, ParserDefault, true)
			for _, k := range []int{10, math.MaxInt32} {
				want := denseDAATIndexResults(t, large, q, BM25, k, nil)
				got, err := large.SearchBoolean(q, BM25, k, nil)
				require.NoError(t, err)
				require.Len(t, want, tc.hits)
				assertDAATResults(t, want, got)
				if raceBuild {
					continue
				}

				daat := func(idx *Index) uint64 {
					return measure(func() ([]Result, error) { return idx.SearchBoolean(q, BM25, k, nil) }, tc.hits)
				}
				dense := func(idx *Index, pooled bool) uint64 {
					return measure(func() ([]Result, error) {
						if !pooled {
							// Drop the warmed arrays without replacing a live sync.Pool.
							ds := denseScratchPool.Get().(*denseScratch)
							*ds = denseScratch{}
							denseScratchPool.Put(ds)
						}
						return idx.segments[0].searchBooleanFull(q, BM25, k, nil, idx.newGlobalStats())
					}, tc.hits)
				}
				smallDAAT, largeDAAT := daat(small), daat(large)
				smallDense, largeDense := dense(small, true), dense(large, true)
				smallFresh, largeFresh := dense(small, false), dense(large, false)
				t.Logf("k=%d, DAAT %d → %d B/op, dense %d → %d B/op, dense unpooled %d → %d B/op",
					k, smallDAAT, largeDAAT, smallDense, largeDense, smallFresh, largeFresh)
				require.LessOrEqual(t, largeDAAT, smallDAAT+2048)
				require.LessOrEqual(t, largeDense, smallDense+2048)
				// control: the measurement sees the dense arrays when they are not reused
				require.Greater(t, largeFresh, smallFresh+4*(65536-1024)-4096)
			}
		})
	}
}

func BenchmarkDAATBoolean(b *testing.B) {
	const size = 65536
	docs := make([]daatTestDoc, size)
	broad := [...]string{"a x b c y d", "a b c y d", "a x b c d", "a b c d"}
	for i := range docs {
		text := broad[i%len(broad)]
		switch i % 768 {
		case 2:
			text += " rare match rare pair"
		case 256:
			text += " rare match"
		case 512:
			text += " rare pair"
		}
		docs[i] = daatTestDoc{int64(i), text, int64(i)}
	}
	seg := loadDAATTestSegment(b, buildDAATTestSegment(b, ParserDefault, docs))
	idx := NewIndex([]*Segment{seg}, nil)
	for _, tc := range []struct {
		name, selective, broad string
	}{
		{"must_must", `+"rare match" +"rare pair"`, `+"a b" +"c d"`},
		{"must_not", `+"rare match" -"c d"`, `+"a b" -"c d"`},
		{"must_should", `+"rare match" "c d"`, `+"a b" "c d"`},
		{"should_should", `"rare match" "rare pair"`, `"a b" "c d"`},
	} {
		for _, shape := range []struct{ name, pattern string }{{"selective", tc.selective}, {"broad", tc.broad}} {
			q := parseDAATTestQuery(b, shape.pattern, ParserDefault, true)
			for _, mode := range []struct {
				name   string
				search func(BoolQuery, ScoreAlgo, int, Membership, *globalStats) ([]Result, error)
			}{{"DAAT", seg.SearchBoolean}, {"dense", seg.searchBooleanFull}} {
				b.Run(tc.name+"/"+shape.name+"/"+mode.name, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						got, err := mode.search(q, BM25, 10, nil, idx.newGlobalStats())
						if err != nil || len(got) != 10 {
							b.Fatalf("want 10 results, got %d (%v)", len(got), err)
						}
					}
				})
			}
		}
	}
}

func BenchmarkDAATLoadedSegments(b *testing.B) {
	const segments, docsPerSegment, k = 64, 1240, 10
	loaded := make([]*Segment, segments)
	for si := range loaded {
		docs := make([]daatTestDoc, docsPerSegment)
		for i := range docs {
			text := strings.Repeat("hot gap token gap ", 8) + "other gap pair"
			if i%31 == 0 {
				text += " hot token"
			}
			if i%5 != 4 {
				text += " other pair"
			}
			if i%31 <= 1 {
				text += " gate"
			}
			if i%31 == 1 || i%62 == 0 {
				text += " rare match"
			}
			pk := int64(si*docsPerSegment + i)
			docs[i] = daatTestDoc{pk, text, int64(i % 17)}
		}
		loaded[si] = loadDAATTestSegment(b, buildDAATTestSegment(b, ParserDefault, docs))
	}
	idx := NewIndex(loaded, nil)
	where := &prefilter{include: []compiledIncludePred{{col: 0, kind: incGe, ints: []int64{16}}}}
	for _, tc := range []struct {
		name, pattern string
		filter        *prefilter
	}{
		{"must_not", `+"rare match" -"hot token"`, nil},
		{"term_phrase", `+gate +"hot token"`, nil},
		{"where_must_must", `+"hot token" +"other pair"`, where},
		{"must_should", `+"rare match" "hot token"`, nil},
	} {
		q := parseDAATTestQuery(b, tc.pattern, ParserDefault, true)
		for _, workers := range []int{1, 8} {
			idx.threadsSearch = workers
			b.Run(fmt.Sprintf("%s/%dT/DAAT", tc.name, workers), func(b *testing.B) {
				for b.Loop() {
					got, err := idx.SearchBoolean(q, BM25, k, tc.filter)
					if err != nil || len(got) != k {
						b.Fatalf("want %d results, got %d (%v)", k, len(got), err)
					}
				}
			})
			b.Run(fmt.Sprintf("%s/%dT/dense", tc.name, workers), func(b *testing.B) {
				for b.Loop() {
					if got := denseDAATIndexResults(b, idx, q, BM25, k, tc.filter); len(got) != k {
						b.Fatalf("want %d results, got %d", k, len(got))
					}
				}
			})
		}
	}
}

func wideDAATFixture(t testing.TB, width, hitsPerClause int) (*Segment, map[string]string) {
	t.Helper()
	clauses := make([]string, width)
	exclusions := make([]string, width)
	for i := range clauses {
		clauses[i] = fmt.Sprintf("word%d", i)
		exclusions[i] = fmt.Sprintf("-veto%d", i)
	}
	clauses[0] = `"rare pair"`
	exclusions[0] = `-"rare pair"` // shared with the scoring union and one real veto
	docs := make([]daatTestDoc, width*hitsPerClause)
	for i := range docs {
		word := i % width
		content := clauses[word]
		if word == 0 {
			content = "rare pair"
		}
		if i/width%2 == 0 {
			content = "gate " + content
		} else {
			content += fmt.Sprintf(" veto%d", word)
		}
		docs[i] = daatTestDoc{int64(i), content, int64(i)}
	}
	should, mustNot := strings.Join(clauses, " "), strings.Join(exclusions, " ")
	return buildDAATTestSegment(t, ParserDefault, docs), map[string]string{
		"should":          should,
		"must_should":     "+gate " + should,
		"must_not":        "+gate " + mustNot,
		"should_not":      should + " " + mustNot,
		"must_should_not": "+gate " + should + ` "word1" >word1 gate ` + mustNot,
	}
}

func TestDAATWideSearchQuery(t *testing.T) {
	const width, hitsPerClause = 128, 8
	built, patterns := wideDAATFixture(t, width, hitsPerClause)
	for name, source := range map[string]*Segment{"build": built, "loaded": loadDAATTestSegment(t, built)} {
		idx := NewIndex([]*Segment{source}, nil)
		for shape, pattern := range patterns {
			t.Run(name+"/"+shape, func(t *testing.T) {
				q := parseDAATTestQuery(t, pattern, ParserDefault, true)
				for _, algo := range []ScoreAlgo{BM25, TfIdf} {
					for _, k := range []int{10, math.MaxInt32} {
						want := denseDAATIndexResults(t, idx, q, algo, math.MaxInt32, nil)
						require.NotEmpty(t, want)
						got, err := idx.SearchQuery([]byte(pattern), true, ParserDefault, algo, k, nil)
						require.NoError(t, err)
						requireExactPhraseTopK(t, got, want, k)
					}
				}
			})
		}
	}
}

type daatHeapProbeFilter struct {
	docfilter.MembershipFilter
	probe func([]byte)
}

func (f daatHeapProbeFilter) Test(pk []byte) bool {
	f.probe(pk)
	return true
}

func TestDAATSharedPhrasePositions(t *testing.T) {
	const width, repetitions = 64, 1 << 16
	var document, query strings.Builder
	document.WriteString("gate ")
	document.WriteString(strings.Repeat("hot ", repetitions))
	query.WriteString(`+gate "hot"`)
	for i := range width {
		fmt.Fprintf(&document, "hot token%d ", i)
		fmt.Fprintf(&query, ` "hot token%d"`, i)
	}
	query.WriteString(` "hot hot token0"`)
	seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{
		{1, document.String(), int64(10)},
		{2, "gate hot", int64(20)},
		{3, "unrelated", nil},
	}))
	idx := NewIndex([]*Segment{seg}, nil)
	pattern := []byte(query.String())
	q := parseDAATTestQuery(t, string(pattern), ParserDefault, true)
	const k = 10
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		var during, before runtime.MemStats
		probes := 0
		filter := &prefilter{docFilter: daatHeapProbeFilter{probe: func([]byte) {
			probes++
			if probes == 2 {
				// The first PK has matched every optional phrase. The second
				// membership check runs before any phrase cursors advance.
				runtime.GC()
				runtime.ReadMemStats(&during)
			}
		}}}
		runtime.GC()
		runtime.ReadMemStats(&before)
		got, err := idx.SearchQuery(pattern, true, ParserDefault, algo, k, filter)
		require.NoError(t, err)
		require.Equal(t, 2, probes)
		require.Equal(t, []any{int64(1), int64(2)}, pkslice(got))
		want := denseDAATIndexResults(t, idx, q, algo, k, nil)
		assertDAATResults(t, want, got)
		retained := int64(during.HeapAlloc) - int64(before.HeapAlloc)
		t.Logf("algo=%v: live heap growth during search = %d bytes", algo, retained)
		// One 256 KiB positions array per optional phrase would hold 16 MiB.
		// Allow headroom for cursor metadata, shared scratch, and the runtime.
		require.Less(t, retained, int64(4<<20))
	}
}

func TestDAATMultiSegmentPhraseScratch(t *testing.T) {
	const segments, width, repetitions = 8, 16, 1 << 15
	loaded := make([]*Segment, segments)
	for si := range loaded {
		pk := int64(2 * si)
		loaded[si] = loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{
			{pk, "gate " + strings.Repeat("hot ", repetitions+si), pk},
			{pk + 1, "gate", nil},
		}))
	}
	idx := NewIndex(loaded, nil)
	idx.threadsSearch = segments
	pattern := "+gate \"" + strings.Repeat("hot ", width-1) + "hot\""
	q := parseDAATTestQuery(t, pattern, ParserDefault, true)
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		// Park each segment on its second candidate, after the first candidate
		// has decoded the wide phrase. Wait observes one blocked serial scan or
		// all blocked parallel workers without relying on timers.
		synctest.Test(t, func(t *testing.T) {
			resume := make(chan struct{})
			parked := make(chan struct{}, segments)
			filter := &prefilter{docFilter: daatHeapProbeFilter{probe: func(pk []byte) {
				if types.DecodeInt64(pk)%2 == 1 {
					parked <- struct{}{}
					<-resume
				}
			}}}
			var before, during runtime.MemStats
			runtime.GC()
			runtime.GC()
			runtime.ReadMemStats(&before)
			var got []Result
			var err error
			const k = 1
			go func() {
				got, err = idx.SearchQuery([]byte(pattern), true, ParserDefault, algo, k, filter)
			}()
			synctest.Wait()
			active := len(parked)
			runtime.GC()
			runtime.GC()
			runtime.ReadMemStats(&during)
			close(resume)
			synctest.Wait()

			retained := int64(during.HeapAlloc) - int64(before.HeapAlloc)
			t.Logf("active segments = %d, live heap growth = %d bytes", active, retained)
			// Each active segment can hold at least 2 MiB in positions.
			require.Less(t, retained, int64(6<<20))
			require.Equal(t, 1, active)
			require.Len(t, parked, segments)
			require.NoError(t, err)
			all := denseDAATIndexResults(t, idx, q, algo, math.MaxInt32, nil)
			require.Len(t, all, segments*2)
			requireExactPhraseTopK(t, got, all, k)
		})
	}
}

func TestDAATQueryWideTopK(t *testing.T) {
	const segments, docsPerSegment, k = 8, 4096, 2048
	idx := loadedBooleanPhraseCorpus(t, segments, docsPerSegment)
	const pattern = `+alpha "alpha beta"`
	q := parseDAATTestQuery(t, pattern, ParserDefault, true)
	var before, during runtime.MemStats
	sampled := false
	filter := &prefilter{docFilter: daatHeapProbeFilter{probe: func(pk []byte) {
		if types.DecodeInt64(pk) == (segments-1)*docsPerSegment {
			// The first seven segments have each visited more than k hits.
			runtime.GC()
			runtime.GC()
			runtime.ReadMemStats(&during)
			sampled = true
		}
	}}}
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&before)
	got, err := idx.SearchQuery([]byte(pattern), true, ParserDefault, BM25, k, filter)
	require.NoError(t, err)
	require.True(t, sampled)
	retained := int64(during.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("live heap growth at the last segment = %d bytes", retained)
	// Keep one k-sized heap, without retaining earlier segments' decoded results.
	require.Less(t, retained, int64(384<<10))
	all := denseDAATIndexResults(t, idx, q, BM25, math.MaxInt32, nil)
	require.Greater(t, len(all), segments*k)
	requireExactPhraseTopK(t, got, all, k)
}

func BenchmarkDAATWide(b *testing.B) {
	built, patterns := wideDAATFixture(b, 4096, 16)
	seg := loadDAATTestSegment(b, built)
	idx := NewIndex([]*Segment{seg}, nil)
	for _, shape := range []string{"should", "must_should", "must_not", "should_not", "must_should_not"} {
		pattern := []byte(patterns[shape])
		b.Run(shape, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				hits, err := idx.SearchQuery(pattern, true, ParserDefault, BM25, 10, nil)
				if err != nil || len(hits) != 10 {
					b.Fatalf("want 10 results, got %d (%v)", len(hits), err)
				}
			}
		})
	}
}
