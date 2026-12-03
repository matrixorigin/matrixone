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
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/monlp/tokenizer"
	"github.com/stretchr/testify/require"
)

func bquery(t *testing.T, s *Segment, q string) []any {
	t.Helper()
	rs, err := s.SearchBooleanText([]byte(q), tokenizer.NewSimpleTokenizer(), TfIdf, 10)
	require.NoError(t, err)
	return pkslice(rs)
}

// TestBooleanMode covers the + - " " * and bare-OR surface over the shared
// fulltext corpus.
func TestBooleanMode(t *testing.T) {
	s := fulltextCorpus(t)

	// MUST (AND)
	require.ElementsMatch(t, []any{int64(1), int64(2), int64(4)}, bquery(t, s, "+quick +fox"))
	// MUST + MUST-NOT
	require.Equal(t, []any{int64(2)}, bquery(t, s, "+quick -jumps"))
	// SHOULD (OR) minus MUST-NOT
	require.ElementsMatch(t, []any{int64(2), int64(4)}, bquery(t, s, "fox -dog"))
	// a required absent term → no matches
	require.Empty(t, bquery(t, s, "+fox +cat"))

	// quoted phrase (bare) and required phrase
	require.ElementsMatch(t, []any{int64(1), int64(3)}, bquery(t, s, `"lazy dog"`))
	require.ElementsMatch(t, []any{int64(1), int64(2), int64(4)}, bquery(t, s, `+"quick brown fox"`))

	// bare OR of two separate words
	require.ElementsMatch(t, []any{int64(3), int64(4)}, bquery(t, s, "sleeps high"))

	// prefix: qui* → quick
	require.ElementsMatch(t, []any{int64(1), int64(2), int64(4)}, bquery(t, s, "qui*"))
	// prefix in a MUST, combined with another MUST: (day|dog) AND fox → docs 1,5
	require.ElementsMatch(t, []any{int64(1), int64(5)}, bquery(t, s, "+d* +fox"))
}

// TestBooleanNonContiguousPhrase: a phrase clause still requires adjacency.
func TestBooleanNonContiguousPhrase(t *testing.T) {
	s := fulltextCorpus(t)
	// "quick fox" as a phrase is never adjacent (brown between) → no matches,
	// even though both terms exist.
	require.Empty(t, bquery(t, s, `+"quick fox"`))
}

// TestBooleanOnLoadedSegment exercises the loaded (FST) path, including prefix
// expansion over the FST iterator.
func TestBooleanOnLoadedSegment(t *testing.T) {
	data, err := fulltextCorpus(t).Serialize()
	require.NoError(t, err)
	loaded, err := Deserialize("seg", bytes.NewReader(data))
	require.NoError(t, err)
	t.Cleanup(func() { _ = loaded.dict.Close() })

	require.Equal(t, []any{int64(2)}, bquery(t, loaded, "+quick -jumps"))
	require.ElementsMatch(t, []any{int64(1), int64(2), int64(4)}, bquery(t, loaded, "qui*"))
	require.ElementsMatch(t, []any{int64(1), int64(5)}, bquery(t, loaded, "+d* +fox"))
}

// bqueryOrdered runs a boolean query and returns pks in ranked order.
func bqueryOrdered(t *testing.T, s *Segment, q string) []any {
	t.Helper()
	rs, err := s.SearchBooleanText([]byte(q), tokenizer.NewSimpleTokenizer(), TfIdf, 10)
	require.NoError(t, err)
	return pkslice(rs)
}

// TestBooleanGroups: ( ) groups — OR of children (max sub-scorer), combinable
// with + and nestable.
func TestBooleanGroups(t *testing.T) {
	s := fulltextCorpus(t)
	// (quick OR sleeps) AND fox
	require.ElementsMatch(t, []any{int64(1), int64(2), int64(4)}, bquery(t, s, "+(quick sleeps) +fox"))
	// (lazy OR high) AND fox
	require.ElementsMatch(t, []any{int64(1), int64(4)}, bquery(t, s, "+(lazy high) +fox"))
	// bare group = OR
	require.ElementsMatch(t, []any{int64(3), int64(4)}, bquery(t, s, "(sleeps high)"))
	// nested group
	require.ElementsMatch(t, []any{int64(1), int64(2), int64(4), int64(5)}, bquery(t, s, "+((quick) fox)"))
}

// TestBooleanWeights: > boosts and < demotes a SHOULD clause's rank without
// changing membership.
func TestBooleanWeights(t *testing.T) {
	s := fulltextCorpus(t)
	// membership is unchanged by a weight operator
	require.ElementsMatch(t, []any{int64(1), int64(2), int64(4)}, bquery(t, s, ">quick"))

	// sleeps(doc3) and high(doc4) score equally → tied, order unspecified.
	require.ElementsMatch(t, []any{int64(3), int64(4)}, bqueryOrdered(t, s, "sleeps high"))
	// boosting high gives it a strictly higher score, so it ranks first: [4,3].
	require.Equal(t, []any{int64(4), int64(3)}, bqueryOrdered(t, s, "sleeps >high"))
}

// TestBooleanTilde: ~ penalizes but does not exclude — jumps-bearing docs (1,4)
// sink below the others (2,5), all still present.
func TestBooleanTilde(t *testing.T) {
	s := fulltextCorpus(t)
	// Two equal-score groups: {2,5} (fox, unpenalized) rank above {1,4} (fox + ~jumps
	// penalty); order WITHIN each tied group is unspecified.
	got := bqueryOrdered(t, s, "fox ~jumps")
	require.Len(t, got, 4)
	require.ElementsMatch(t, []any{int64(2), int64(5)}, got[:2])
	require.ElementsMatch(t, []any{int64(1), int64(4)}, got[2:])
}

// TestBooleanGroupsLoaded exercises groups/weights on the loaded (FST) path.
func TestBooleanGroupsLoaded(t *testing.T) {
	data, err := fulltextCorpus(t).Serialize()
	require.NoError(t, err)
	loaded, err := Deserialize("seg", bytes.NewReader(data))
	require.NoError(t, err)
	t.Cleanup(func() { _ = loaded.dict.Close() })

	require.ElementsMatch(t, []any{int64(1), int64(4)}, bquery(t, loaded, "+(lazy high) +fox"))
	// {2,5} rank above {1,4}; order within each tied group is unspecified (see TestBooleanTilde).
	got := bqueryOrdered(t, loaded, "fox ~jumps")
	require.Len(t, got, 4)
	require.ElementsMatch(t, []any{int64(2), int64(5)}, got[:2])
	require.ElementsMatch(t, []any{int64(1), int64(4)}, got[2:])
}

// TestScanBoolean checks the top-level clause scanner directly.
func TestScanBoolean(t *testing.T) {
	got := scanBoolean(`+quick -"lazy dog" fox*`)
	require.Len(t, got, 3)
	require.Equal(t, rawClause{prefix: '+', text: "quick"}, got[0])
	require.Equal(t, rawClause{prefix: '-', quoted: true, text: "lazy dog"}, got[1])
	require.Equal(t, rawClause{star: true, text: "fox"}, got[2])
}

// TestScanBooleanGroups: nested groups and weight prefixes scan correctly.
func TestScanBooleanGroups(t *testing.T) {
	got := scanBoolean(`>quick +(lazy dog) ~jumps`)
	require.Len(t, got, 3)
	require.Equal(t, byte('>'), got[0].prefix)
	require.Equal(t, "quick", got[0].text)
	require.Equal(t, byte('+'), got[1].prefix)
	require.True(t, got[1].group)
	require.Len(t, got[1].children, 2)
	require.Equal(t, "lazy", got[1].children[0].text)
	require.Equal(t, "dog", got[1].children[1].text)
	require.Equal(t, byte('~'), got[2].prefix)
	require.Equal(t, "jumps", got[2].text)
}

func TestIsConjunctiveTermQuery(t *testing.T) {
	tests := []struct {
		query  string
		parser string
		want   bool
	}{
		{query: "+alpha", want: true},
		{query: "+alpha +beta", want: true},
		{query: "+alpha +alpha +beta", want: true},
		{query: "alpha"},
		{query: "+\"alpha beta\""},
		{query: "+alpha*"},
		{query: "+(alpha beta)"},
		{query: "+alpha -beta"},
		{query: "+alpha beta"},
		{query: "+alpha ~beta"},
		{query: "+中", parser: ParserDefault},
		{query: "+中", parser: ParserNgram},
		{query: "+中", parser: ParserJSON},
		{query: "+中文", parser: ParserNgram},
		{query: "+中文学习", parser: ParserNgram},
		{query: "+json.value", parser: ParserJSONValue, want: true},
	}
	for _, tc := range tests {
		t.Run(tc.parser+"/"+tc.query, func(t *testing.T) {
			parser := tc.parser
			if parser == "" {
				parser = ParserDefault
			}
			got, err := IsConjunctiveTermQuery([]byte(tc.query), parser)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	_, err := IsConjunctiveTermQuery([]byte("+alpha"), "unsupported")
	require.Error(t, err)
}

func TestSingleMustPhraseTopK(t *testing.T) {
	seg, err := BuildSegmentFromDocsParser("zh", int32(types.T_int64), []Doc{
		{int64(1), []byte("中华人民共和国中华人民共和国")},
		{int64(2), []byte("中华人民共和国")},
		{int64(3), []byte("中华人民共和国")},
		{int64(4), []byte("共和国")},
	}, ParserNgram)
	require.NoError(t, err)
	allow := ordSet{0: {}, 2: {}}
	for _, pattern := range []string{"+中华人民共和国", "+中华人", "+共和国"} {
		q, err := buildBooleanQuery(pattern, ParserNgram)
		require.NoError(t, err)
		require.Len(t, q.must, 1)
		require.Equal(t, clausePhrase, q.must[0].kind)
		require.True(t, exactPhraseSlots(q.must[0].phrase))
		for _, algo := range []ScoreAlgo{BM25, TfIdf} {
			for _, k := range []int{1, 4} {
				want, err := seg.searchBooleanFull(q, algo, k, allow, nil)
				require.NoError(t, err)
				require.Len(t, want, min(k, 2))
				got, err := seg.SearchBoolean(q, algo, k, allow, nil)
				require.NoError(t, err)
				require.Equal(t, pkslice(want), pkslice(got))
				require.Equal(t, resultScoreBits(want), resultScoreBits(got))
				if pattern == "+共和国" {
					for _, bits := range resultScoreBits(got) {
						require.Zero(t, bits)
					}
				}
			}
		}
	}
}

func TestSingleMustPhrasePreservesUncappedTermFrequency(t *testing.T) {
	const repeats = 16384
	seg, err := BuildSegmentFromDocsParser("single-slot", int32(types.T_int64), []Doc{
		{int64(1), []byte(strings.Repeat("共和国", repeats))},
		{int64(2), []byte("其他内容")},
	}, ParserNgram)
	require.NoError(t, err)
	idx := NewIndex([]*Segment{seg}, nil)
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		hits, err := idx.SearchQuery([]byte("+共和国"), true, ParserNgram, algo, 1, nil)
		require.NoError(t, err)
		require.Equal(t, []any{int64(1)}, pkslice(hits))
		want := seg.scoreTerm(algo, repeats, idfSquared(2, 1), 0, idx.globalAvgDocLen)
		require.Equal(t, math.Float32bits(want), math.Float32bits(hits[0].Score))
	}
}

func fixedMatchPhraseIndex(t testing.TB, n int) *Index {
	t.Helper()
	docs := make([]Doc, n)
	for i := range docs {
		docs[i] = Doc{int64(i), []byte("中华人")}
	}
	docs[0].Text = []byte("中华人民共和国")
	seg, err := BuildSegmentFromDocsParser("build", int32(types.T_int64), docs, ParserNgram)
	require.NoError(t, err)
	encoded, err := seg.Serialize()
	require.NoError(t, err)
	loaded, err := Deserialize("loaded", bytes.NewReader(encoded))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, loaded.dict.Close()) })
	return NewIndex([]*Segment{loaded}, nil)
}

func benchmarkFixedMatchPhrase(b *testing.B, index *Index) {
	b.ReportAllocs()
	query := []byte("+中华人民共和国")
	for b.Loop() {
		hits, err := index.SearchQuery(query, true, ParserNgram, BM25, 1, nil)
		if err != nil || len(hits) != 1 || hits[0].Pk != int64(0) {
			b.Fatalf("expected the only matching row (PK 0), got %v, error %v", hits, err)
		}
	}
}

func BenchmarkSingleMustPhraseFixedMatches(b *testing.B) {
	for _, size := range []int{1024, 8192, 32768} {
		index := fixedMatchPhraseIndex(b, size)
		b.Run(strconv.Itoa(size), func(b *testing.B) { benchmarkFixedMatchPhrase(b, index) })
	}
}

func TestSingleMustPhraseAllocationDoesNotScaleWithLoadedPostings(t *testing.T) {
	measure := func(size int) int64 {
		index := fixedMatchPhraseIndex(t, size)
		passed := false
		result := testing.Benchmark(func(b *testing.B) {
			benchmarkFixedMatchPhrase(b, index)
			passed = true
		})
		require.True(t, passed, "allocation probe must return the expected row")
		return result.AllocedBytesPerOp()
	}
	small, large := measure(1024), measure(32768)
	// K, the term count and the one matching document are fixed. Allow for
	// pool warmup and allocator variation, but reject a per-block directory.
	require.LessOrEqual(t, large, small+2048, "bytes/query grew from %d to %d", small, large)
}
