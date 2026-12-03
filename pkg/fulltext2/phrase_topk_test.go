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

func TestRequiredExactPhraseTopKParity(t *testing.T) {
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
					b.SetDoc(pk, tokenize(strings.Repeat(text+" ", visits)), []any{version, []byte(status)})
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
					q, err := buildBooleanQuery(fmt.Sprintf("+%q", phrase), lang.parser)
					require.NoError(t, err)
					require.Len(t, q.must, 1)
					require.Equal(t, clausePhrase, q.must[0].kind)
					require.True(t, exactPhraseSlots(q.must[0].phrase))
					if phrase == lang.single {
						require.Len(t, q.must[0].phrase, 1)
					} else {
						require.Greater(t, len(q.must[0].phrase), 1)
					}
					for _, weight := range []float32{1, 1.35, 0.65, 0, -1} {
						q.must[0].weight = weight
						for _, algo := range []ScoreAlgo{BM25, TfIdf} {
							t.Run(fmt.Sprintf("%s/weight=%g/algo=%d", phrase, weight, algo), func(t *testing.T) {
								included := []any{int64(101), int64(103), int64(106), int64(107)}
								if phrase == lang.single {
									included = append(included, int64(105))
								}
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

								allow := mkAllow(&local, filter)
								want, err := local.searchBooleanFull(q, algo, local.numDocs(), allow, nil)
								require.NoError(t, err)
								for _, k := range []int{0, 1, 3, math.MaxInt32} {
									got, err := local.SearchBoolean(q, algo, k, allow, nil)
									require.NoError(t, err)
									requireExactPhraseTopK(t, got, want, k)
								}
							})
						}
					}
				}
			})
		}
	}
}

func TestRequiredExactPhraseScalesBeforeFloat32(t *testing.T) {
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
	require.Equal(t, int32(6), local.docLen[0])
	require.Equal(t, 2.0, local.avgDocLenOrMean())
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		want, err := local.searchBooleanFull(q, algo, 1, nil, nil)
		require.NoError(t, err)
		require.Len(t, want, 1)
		earlyRounded := local.scoreTerm(algo, 3, 1, 0, 2) * float32(idfSquared(5, 1))
		require.NotEqual(t, math.Float32bits(want[0].Score), math.Float32bits(earlyRounded))

		got, err := local.SearchBoolean(q, algo, 1, nil, nil)
		require.NoError(t, err)
		requireExactPhraseTopK(t, got, want, 1)
		got, err = idx.SearchBoolean(q, algo, 1, nil)
		require.NoError(t, err)
		requireExactPhraseTopK(t, got, want, 1)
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

func TestRequiredExactPhraseCorruptLaterSlot(t *testing.T) {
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
	q, err := buildBooleanQuery(`+"alpha beta"`, ParserDefault)
	require.NoError(t, err)
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		got, err := idx.SearchBoolean(q, algo, 10, nil)
		require.NoError(t, err)
		require.Equal(t, []any{int64(3)}, pkslice(got))
		require.Equal(t, math.Float32bits(float32(idfSquared(3, 1))), math.Float32bits(got[0].Score))
		requireExactPhraseTopK(t, got, fullIndexPhraseResults(t, idx, q, algo, nil), 10)
	}
}

func TestRequiredExactPhraseTopKAllocation(t *testing.T) {
	measure := func(docsPerSegment int, pattern string, k, want int) int64 {
		idx := loadedBooleanPhraseCorpus(t, 4, docsPerSegment)
		q, err := buildBooleanQuery(pattern, ParserDefault)
		require.NoError(t, err)
		var count int
		result := testing.Benchmark(func(b *testing.B) {
			for b.Loop() {
				hits, err := idx.SearchBoolean(q, BM25, k, nil)
				if err != nil {
					b.Fatal(err)
				}
				count = len(hits)
			}
		})
		require.Equal(t, want, count)
		return result.AllocedBytesPerOp()
	}
	// Increase the corpus and match count 32x at fixed k. Both fixtures fill
	// the same-size cursor blocks, including the buffer space for positions.
	// Allow for sync.Pool dropping some buffers when the race detector is on.
	small := measure(512, `+"alpha beta"`, 3, 3)
	big := measure(16384, `+"alpha beta"`, 3, 3)
	require.LessOrEqual(t, big, small+4096, "broad phrase grew from %d to %d B/op", small, big)
	// A huge LIMIT with only 64 hits must not eagerly reserve for 16,384 docs.
	sparse := measure(4096, `+"rare match"`, math.MaxInt32, 64)
	require.Less(t, sparse, int64(32<<10), "oversized LIMIT used %d B/op", sparse)
	t.Logf("broad 2048 docs: %d B/op, broad 65536 docs: %d B/op, sparse oversized LIMIT: %d B/op", small, big, sparse)
}
