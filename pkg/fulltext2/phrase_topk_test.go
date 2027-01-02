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
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func fullIndexPhraseResults(t *testing.T, idx *Index, q BoolQuery, algo ScoreAlgo, filter *prefilter) []Result {
	t.Helper()
	gs := idx.newGlobalStats()
	var results []Result
	for si, seg := range idx.segments {
		allow := andAllow(&livenessMembership{idx: idx, si: si}, mkAllow(seg, filter))
		hits, err := seg.searchBooleanFull(q, algo, seg.numDocs(), allow, gs)
		require.NoError(t, err)
		results = append(results, hits...)
	}
	return results
}

func requireExactPhraseTopK(t *testing.T, got, all []Result, k int) {
	t.Helper()
	// Sort a copy so callers can reuse the reference for the next LIMIT.
	want := slices.Clone(all)
	sort.Slice(want, func(i, j int) bool { return want[i].Score > want[j].Score })
	n := min(max(k, 0), len(want))
	require.Len(t, got, n)
	candidates := make(map[any]Result, len(want))
	for _, r := range want {
		candidates[r.Pk] = r
	}
	for i, r := range got {
		ref, ok := candidates[r.Pk]
		require.True(t, ok, "unexpected or duplicate PK %v", r.Pk)
		delete(candidates, r.Pk)
		require.Equal(t, math.Float32bits(ref.Score), math.Float32bits(r.Score), "PK %v", r.Pk)
		require.Equal(t, math.Float32bits(want[i].Score), math.Float32bits(r.Score), "rank %d", i)
		require.Equal(t, ref.Include, r.Include, "PK %v", r.Pk)
	}
	// A tie across the cutoff can select any of the equally scored documents.
	if n == 0 || n == len(want) || want[n-1].Score != want[n].Score {
		require.ElementsMatch(t, pkslice(want[:n]), pkslice(got))
	}
}

// The NL references use matchPhrase and retain each entry point's original
// scoring order. The index rounds the partial score before applying IDF.
func fullIndexNLResults(idx *Index, slots []phraseSlot, algo ScoreAlgo, filter *prefilter) []Result {
	var results []Result
	df := 0
	for si, seg := range idx.segments {
		allow := mkAllow(seg, filter)
		for _, hit := range seg.matchPhrase(slots) {
			if !idx.isLive(si, hit.ord) {
				continue
			}
			df++
			if allowed(allow, hit.ord) {
				score := seg.scoreTerm(algo, float64(hit.tf), 1, hit.ord, idx.globalAvgDocLen)
				results = append(results, Result{Pk: seg.pk(hit.ord), Score: score, Include: seg.decodeInclude(hit.ord)})
			}
		}
	}
	idf := float32(idfSquared(idx.globalN, df))
	for i := range results {
		results[i].Score *= idf
	}
	return results
}

func fullSegmentNLResults(seg *Segment, slots []phraseSlot, algo ScoreAlgo) []Result {
	hits := seg.matchPhrase(slots)
	idf := idfSquared(seg.N, len(hits))
	avg := seg.avgDocLenOrMean()
	results := make([]Result, len(hits))
	for i, hit := range hits {
		score := seg.scoreTerm(algo, float64(hit.tf), idf, hit.ord, avg)
		results[i] = Result{Pk: seg.pk(hit.ord), Score: score, Include: seg.decodeInclude(hit.ord)}
	}
	return results
}

func TestSingleExactPhraseTopKParity(t *testing.T) {
	for _, lang := range []struct {
		parser, multi, single, gap, other string
	}{
		{ParserDefault, "alpha beta", "alpha", "alpha gap beta", "other"},
		{ParserNgram, "中华人民共和国", "中华人", "中华人 共和国", "其他内容"},
	} {
		for _, loaded := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/loaded=%t", lang.parser, loaded), func(t *testing.T) {
				tokenize, err := CdcTokenizer(lang.parser)
				require.NoError(t, err)
				base := NewBuilder("base", int32(types.T_int64), WithIncludeTypes(incTypesTest))
				tail := NewBuilder("tail", int32(types.T_int64), WithIncludeTypes(incTypesTest))
				add := func(b *Builder, pk int64, text string, visits int, status string, version int64) {
					wps, err := tokenize(strings.Repeat(text+" ", visits))
					require.NoError(t, err)
					b.SetDoc(pk, wps, []any{version, []byte(status)})
				}
				add(base, 101, lang.multi, 9, "keep", 1) // superseded by a lower-TF match
				add(base, 102, lang.multi, 8, "keep", 1) // deleted
				add(base, 103, lang.multi, 3, "keep", 1)
				add(base, 104, lang.multi, 5, "skip", 1)
				add(base, 105, lang.gap, 1, "keep", 1)   // first slot only
				add(base, 107, lang.multi, 7, "keep", 1) // deleted and reinserted
				add(tail, 101, lang.multi, 2, "keep", 2)
				add(tail, 106, lang.multi, 4, "keep", 2)
				add(tail, 107, lang.multi, 1, "keep", 2)
				add(tail, 108, lang.other, 1, "keep", 2)
				add(tail, 109, lang.multi, 6, "skip", 2)
				add(tail, 110, lang.other, 1, "keep", 2)

				segments := make([]*Segment, 0, 2)
				for i, b := range []*Builder{base, tail} {
					seg, err := b.Finish()
					require.NoError(t, err)
					if loaded {
						seg = roundtrip(t, seg)
					}
					seg.Recency = int64(i + 1)
					segments = append(segments, seg)
				}

				preds, err := compileIncludePredicates([]byte(`[{"col":1,"op":"=","val":"keep"}]`), incTypesTest, int32(types.T_int64))
				require.NoError(t, err)
				// Index.SearchBoolean leaves score predicates for the caller. An
				// exclusive upper bound of zero would discard every score here.
				filter := &prefilter{include: preds, scoreRange: &ScoreRange{HasMax: true}}
				// Copy segment descriptors so resolve's global AvgDocLen assignment
				// doesn't affect the standalone segment's local score oracle.
				local := *segments[0]
				idx := NewIndex(segments, map[any]int64{int64(102): 2, int64(107): 2})
				idx.threadsSearch = 8
				for _, phrase := range []string{lang.multi, lang.single} {
					slots, err := phraseSlots(phrase, lang.parser)
					require.NoError(t, err)
					require.True(t, exactPhraseSlots(slots))
					included := []any{int64(101), int64(103), int64(106), int64(107)}
					if phrase == lang.single {
						require.Len(t, slots, 1)
						included = append(included, int64(105))
					} else {
						require.Greater(t, len(slots), 1)
					}
					t.Run(phrase, func(t *testing.T) {
						checkBooleanPhraseTopK(t, idx, &local, lang.parser, phrase, filter, included)
						checkNLPhraseTopK(t, idx, &local, lang.parser, phrase, slots, filter, included)
						checkPhraseWorkerParity(t, idx, lang.parser, phrase, slots, filter, len(included)+2)
					})
				}
				if lang.parser == ParserNgram {
					for _, prefix := range []string{"中", "中华"} {
						slots, err := phraseSlots(prefix, lang.parser)
						require.NoError(t, err)
						require.False(t, exactPhraseSlots(slots))
						checkNLPhraseTopK(t, idx, &local, lang.parser, prefix, slots, filter,
							[]any{int64(101), int64(103), int64(105), int64(106), int64(107)})
						q, err := buildBooleanQuery(prefix, lang.parser)
						require.NoError(t, err)
						require.Len(t, q.should, 1)
						require.False(t, exactPhraseSlots(q.should[0].phrase))
						for _, algo := range []ScoreAlgo{BM25, TfIdf} {
							want := fullIndexPhraseResults(t, idx, q, algo, filter)
							got, err := idx.SearchBoolean(q, algo, 3, filter)
							require.NoError(t, err)
							requireExactPhraseTopK(t, got, want, 3)
						}
					}
				}
			})
		}
	}
}

func checkPhraseWorkerParity(t *testing.T, idx *Index, parser, phrase string, slots []phraseSlot, includeFilter *prefilter, df int) {
	t.Helper()
	serial, candidate := *idx, *idx
	serial.threadsSearch = 1
	pk, err := encodePk(int32(types.T_int64), int64(106))
	require.NoError(t, err)
	where := *includeFilter
	where.docFilter = noAllocMembershipFilter{target: pk}
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		for _, filter := range []*prefilter{nil, includeFilter, &where} {
			// DF collection is independent of the B+/B/NL query mode. Check it
			// once per worker count and k instead of repeating it for every mode.
			for _, threads := range []int{1, 2, 4, 8} {
				candidate.threadsSearch = threads
				for _, k := range []int{1, 3, 8, math.MaxInt32} {
					top := candidate.collectPhraseTopK(slots, algo, k, filter)
					require.Equalf(t, df, top.df, "threads=%d k=%d", threads, k)
				}
			}
			for _, mode := range []struct {
				name, pattern string
				boolean       bool
			}{
				{"B+", fmt.Sprintf("+%q", phrase), true},
				{"B", fmt.Sprintf("%q", phrase), true},
				{"NL", phrase, false},
			} {
				all, err := serial.SearchQuery([]byte(mode.pattern), mode.boolean, parser, algo, math.MaxInt32, filter)
				require.NoError(t, err)
				if filter == &where {
					require.Equal(t, []any{int64(106)}, pkslice(all))
				}
				for _, threads := range []int{1, 2, 4, 8} {
					candidate.threadsSearch = threads
					for _, k := range []int{1, 3, 8, math.MaxInt32} {
						got, err := candidate.SearchQuery([]byte(mode.pattern), mode.boolean, parser, algo, k, filter)
						require.NoError(t, err)
						requireExactPhraseTopK(t, got, all, k)
					}
				}
			}
		}
	}
}

func checkBooleanPhraseTopK(t *testing.T, idx *Index, local *Segment, parser, phrase string, filter *prefilter, included []any) {
	t.Helper()
	quoted := fmt.Sprintf("%q", phrase)
	should := quoted
	if parser == ParserNgram {
		should = phrase
	}
	for _, tc := range []struct {
		pattern string
		weights []float32
	}{
		{"+" + quoted, []float32{1, 1.35, 0.65, 0, -1}},
		{should, []float32{1, 0, -1}},
		{">" + quoted, []float32{1.1}},
		{"<" + quoted, []float32{0.9}},
	} {
		q, err := buildBooleanQuery(tc.pattern, parser)
		require.NoError(t, err)
		clauses := q.should
		if tc.pattern[0] == '+' {
			require.Empty(t, q.should)
			clauses = q.must
		} else {
			require.Empty(t, q.must)
		}
		require.Len(t, clauses, 1)
		require.Equal(t, clausePhrase, clauses[0].kind)
		require.True(t, exactPhraseSlots(clauses[0].phrase))
		require.Equal(t, tc.weights[0], clauses[0].weight)
		_, wand := disjunctiveTerms(q)
		require.False(t, wand)
		q.dfCutoff = 0.01
		for _, weight := range tc.weights {
			clauses[0].weight = weight
			for _, algo := range []ScoreAlgo{BM25, TfIdf} {
				t.Run(fmt.Sprintf("boolean/%s/weight=%g/algo=%d", tc.pattern, weight, algo), func(t *testing.T) {
					for _, pf := range []*prefilter{nil, filter} {
						want := fullIndexPhraseResults(t, idx, q, algo, pf)
						wantPKs := slices.Clone(included)
						if pf == nil {
							wantPKs = append(wantPKs, int64(104), int64(109))
						}
						require.ElementsMatch(t, wantPKs, pkslice(want))
						for _, k := range []int{-1, 0, 1, 3, 8, math.MaxInt32} {
							got, err := idx.SearchBoolean(q, algo, k, pf)
							require.NoError(t, err)
							requireExactPhraseTopK(t, got, want, k)
						}
					}

					for _, gs := range []*globalStats{nil, idx.newGlobalStats()} {
						seg := local
						allow := mkAllow(seg, filter)
						if gs != nil {
							seg = idx.segments[0]
							allow = andAllow(&livenessMembership{idx: idx, si: 0}, mkAllow(seg, filter))
						}
						want, err := seg.searchBooleanFull(q, algo, seg.numDocs(), allow, gs)
						require.NoError(t, err)
						for _, k := range []int{0, 1, 3, math.MaxInt32} {
							got, err := seg.SearchBoolean(q, algo, k, allow, gs)
							require.NoError(t, err)
							requireExactPhraseTopK(t, got, want, k)
						}
					}
				})
			}
		}
	}
}

func checkNLPhraseTopK(t *testing.T, idx *Index, local *Segment, parser, phrase string, slots []phraseSlot, filter *prefilter, included []any) {
	t.Helper()
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		t.Run(fmt.Sprintf("NL/%s/algo=%d", phrase, algo), func(t *testing.T) {
			for _, pf := range []*prefilter{nil, filter} {
				want := fullIndexNLResults(idx, slots, algo, pf)
				wantPKs := slices.Clone(included)
				if pf == nil {
					wantPKs = append(wantPKs, int64(104), int64(109))
				}
				require.ElementsMatch(t, wantPKs, pkslice(want))
				for _, k := range []int{0, 1, 3, 8, math.MaxInt32} {
					got, err := idx.SearchQuery([]byte(phrase), false, parser, algo, k, pf)
					require.NoError(t, err)
					requireExactPhraseTopK(t, got, want, k)
				}
			}
			want := fullSegmentNLResults(local, slots, algo)
			for _, k := range []int{0, 1, 3, math.MaxInt32} {
				requireExactPhraseTopK(t, local.SearchPhrase(slots, algo, k), want, k)
			}
		})
	}
}

func TestExactPhraseTopKScoreRounding(t *testing.T) {
	// N=5, DF=1, TF=3, dl=6 and avgdl=2. Both scorers differ by one
	// float32 ULP if the unscaled factor and IDF are converted separately.
	docs := []Doc{
		{int64(1), []byte("alpha beta alpha beta alpha beta")},
		{int64(2), []byte("other")},
		{int64(3), []byte("other")},
		{int64(4), []byte("other")},
		{int64(5), []byte("other")},
	}
	build := func(docs []Doc) *Segment {
		s, err := BuildSegmentFromDocsParser("rounding", int32(types.T_int64), docs, ParserDefault)
		require.NoError(t, err)
		return roundtrip(t, s)
	}
	local := build(docs)
	idx := NewIndex([]*Segment{build(docs[:2]), build(docs[2:])}, nil)
	q, err := buildBooleanQuery(`+"alpha beta"`, ParserDefault)
	require.NoError(t, err)
	slots := q.must[0].phrase
	require.Equal(t, int32(6), local.docLen[0])
	require.Equal(t, 2.0, local.avgDocLenOrMean())
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		want, err := local.searchBooleanFull(q, algo, 1, nil, nil)
		require.NoError(t, err)
		require.Len(t, want, 1)
		earlyRounded := local.scoreTerm(algo, 3, 1, 0, 2) * float32(idfSquared(5, 1))
		lateBits, earlyBits := math.Float32bits(want[0].Score), math.Float32bits(earlyRounded)
		require.Equal(t, uint32(1), max(lateBits, earlyBits)-min(lateBits, earlyBits))

		got, err := local.SearchBoolean(q, algo, 1, nil, nil)
		require.NoError(t, err)
		requireExactPhraseTopK(t, got, want, 1)
		got, err = idx.SearchBoolean(q, algo, 1, nil)
		require.NoError(t, err)
		requireExactPhraseTopK(t, got, want, 1)

		requireExactPhraseTopK(t, local.SearchPhrase(slots, algo, 1), want, 1)
		want[0].Score = earlyRounded
		requireExactPhraseTopK(t, idx.SearchPhrase(slots, algo, 1, nil), want, 1)
	}

	// Both terms exist, but the phrase never occurs in this order.
	absent, err := buildBooleanQuery(`+"beta other"`, ParserDefault)
	require.NoError(t, err)
	got, err := idx.SearchBoolean(absent, BM25, math.MaxInt32, nil)
	require.NoError(t, err)
	require.Empty(t, got)
	got, err = local.SearchBoolean(absent, BM25, math.MaxInt32, nil, nil)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestExactPhraseTopKCorruptLaterSlot(t *testing.T) {
	badBuild, err := BuildSegmentFromDocsParser("bad", int32(types.T_int64), []Doc{
		{int64(1), []byte("alpha beta")},
		{int64(2), []byte("alpha beta")},
	}, ParserDefault)
	require.NoError(t, err)
	data, err := badBuild.Serialize()
	require.NoError(t, err)
	bad, err := Deserialize("bad", bytes.NewReader(corruptSerializedTermDirectory(t, data, "beta")))
	require.NoError(t, err)
	t.Cleanup(func() { _ = bad.dict.Close() })
	df, ok := bad.lookupLoadedDF("beta")
	require.True(t, ok)
	require.Equal(t, 2, df)

	good, err := BuildSegmentFromDocsParser("good", int32(types.T_int64), []Doc{
		{int64(3), []byte("alpha beta")},
	}, ParserDefault)
	require.NoError(t, err)
	idx := NewIndex([]*Segment{bad, roundtrip(t, good)}, nil)
	idx.threadsSearch = 8
	slots, err := phraseSlots("alpha beta", ParserDefault)
	require.NoError(t, err)
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		require.Equal(t, 1, idx.collectPhraseTopK(slots, algo, 10, nil).df)
		want := []Result{{Pk: int64(3), Score: float32(idfSquared(3, 1))}}
		for _, pattern := range []string{`+"alpha beta"`, `"alpha beta"`} {
			got, err := idx.SearchQuery([]byte(pattern), true, ParserDefault, algo, 10, nil)
			require.NoError(t, err)
			requireExactPhraseTopK(t, got, want, 10)
		}
		requireExactPhraseTopK(t, idx.SearchPhrase(slots, algo, 10, nil), want, 10)
		require.Empty(t, bad.SearchPhrase(slots, algo, 10))
	}
}

type panickingPhraseFilter struct {
	docfilter.MembershipFilter
}

func (panickingPhraseFilter) Test([]byte) bool { panic("phrase filter probe") }

func TestExactPhraseWorkerPanic(t *testing.T) {
	segments := make([]*Segment, 2)
	for i := range segments {
		b := NewBuilder(fmt.Sprintf("seg%d", i), int32(types.T_int64))
		feed(t, b, int64(i), "alpha", "beta")
		segments[i] = loadedSeg(t, b)
	}
	idx := NewIndex(segments, nil)
	idx.threadsSearch = 8
	filter := &prefilter{docFilter: panickingPhraseFilter{}}
	require.PanicsWithValue(t, "phrase filter probe", func() {
		_, _ = idx.SearchQuery([]byte("alpha beta"), false, ParserDefault, BM25, 1, filter)
	})
	got, err := idx.SearchQuery([]byte("alpha beta"), false, ParserDefault, BM25, 10, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []any{int64(0), int64(1)}, pkslice(got))
}

func TestBooleanPhraseTopKFallbacks(t *testing.T) {
	seg, err := BuildSegmentFromDocsParser("fallbacks", int32(types.T_int64), []Doc{
		{int64(1), []byte("alpha beta gamma delta")},
		{int64(2), []byte("alpha beta")},
		{int64(3), []byte("gamma delta")},
		{int64(4), []byte("other")},
	}, ParserDefault)
	require.NoError(t, err)
	seg = roundtrip(t, seg)
	idx := NewIndex([]*Segment{seg}, nil)
	for _, tc := range []struct {
		pattern string
		pks     []any
	}{
		{`~"alpha beta"`, []any{int64(1), int64(2)}},
		{`"alpha beta" "gamma delta"`, []any{int64(1), int64(2), int64(3)}},
		{`+"alpha beta" -"gamma delta"`, []any{int64(2)}},
		{`+"alpha beta" ~"gamma delta"`, []any{int64(1), int64(2)}},
	} {
		q, err := buildBooleanQuery(tc.pattern, ParserDefault)
		require.NoError(t, err)
		for _, algo := range []ScoreAlgo{BM25, TfIdf} {
			want := fullIndexPhraseResults(t, idx, q, algo, nil)
			require.ElementsMatch(t, tc.pks, pkslice(want))
			for _, k := range []int{1, 8} {
				got, err := idx.SearchBoolean(q, algo, k, nil)
				require.NoError(t, err)
				requireExactPhraseTopK(t, got, want, k)
				got, err = seg.SearchBoolean(q, algo, k, nil, nil)
				require.NoError(t, err)
				requireExactPhraseTopK(t, got, want, k)
			}
		}
	}
}
