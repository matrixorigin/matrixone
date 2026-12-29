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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/monlp/tokenizer"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

func TestBagOfWordsShortCJKPrefixRecall(t *testing.T) {
	tok := tokenizer.NewSimpleTokenizer()

	docs := []Doc{
		{Pk: int64(1), Text: []byte("苹果香蕉")},
		{Pk: int64(2), Text: []byte("苹果香瓜")},
		{Pk: int64(3), Text: []byte("红苹果甜")},
		{Pk: int64(4), Text: []byte("hello world")},
	}
	rawSeg, err := BuildSegmentFromDocs("ngram_bm25", int32(types.T_int64), docs, tok)
	require.NoError(t, err)
	raw, err := rawSeg.Serialize()
	require.NoError(t, err)
	seg, err := Deserialize("ngram_bm25", bytes.NewReader(raw))
	require.NoError(t, err)
	t.Cleanup(func() { _ = seg.dict.Close() })
	idx := NewIndex([]*Segment{seg}, nil)

	streamIDs := func(pattern, parser string) map[int64]float32 {
		got := make(map[int64]float32)
		err := idx.StreamBagOfWords([]byte(pattern), parser, BM25, nil, false, func(out *vectorindex.SearchOutput) error {
			for i, pk := range int64ColumnBuffer(out.Keys) {
				require.NotContains(t, got, pk)
				got[pk] = out.Dists[i]
			}
			return nil
		})
		require.NoError(t, err)
		return got
	}

	// 2-char CJK run under ngram: no full trigram exists; must recall via prefix on both
	// Top-K (SearchBagOfWords) and streaming (StreamBagOfWords) paths with matching scores.
	res2, err := idx.SearchBagOfWords([]byte("苹果"), ParserNgram, BM25, 10, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []any{int64(1), int64(2), int64(3)}, resultIDs(res2))
	gotStream2 := streamIDs("苹果", ParserNgram)
	require.Len(t, gotStream2, 3)
	for _, r := range res2 {
		require.Equal(t, r.Score, gotStream2[r.Pk.(int64)])
	}

	// 1-char CJK run under default (ngram) parser.
	res1, err := idx.SearchBagOfWords([]byte("苹"), ParserDefault, BM25, 10, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []any{int64(1), int64(2), int64(3)}, resultIDs(res1))
	require.Len(t, streamIDs("苹", ParserDefault), 3)

	// Mixed 2-char CJK + Latin token recalls union of both on Top-K and streaming.
	resMix, err := idx.SearchBagOfWords([]byte("苹果 hello"), ParserNgram, BM25, 10, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []any{int64(1), int64(2), int64(3), int64(4)}, resultIDs(resMix))
	require.Len(t, streamIDs("苹果 hello", ParserNgram), 4)

	// 3-char CJK run remains exact clauseTerm and stays on the fast disjunctive WAND path.
	q3, err := buildBagOfWordsQuery("苹果香", ParserNgram)
	require.NoError(t, err)
	_, ok := disjunctiveTerms(q3)
	require.True(t, ok)
	res3, err := idx.SearchBagOfWords([]byte("苹果香"), ParserNgram, BM25, 10, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []any{int64(1), int64(2)}, resultIDs(res3))

	// JSON parser shares ngram tokenization and gets the same short-CJK recall.
	resJSON, err := idx.SearchBagOfWords([]byte("苹果"), ParserJSON, BM25, 10, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []any{int64(1), int64(2), int64(3)}, resultIDs(resJSON))

	// A NULL update shadows the old hit. A new row ends in the exact two-rune
	// token, which prefix expansion must also include, exactly once.
	tail := NewBuilder("tail", int32(types.T_int64))
	tail.SetDoc(int64(1), nil, nil)
	feed(t, tail, int64(5), "苹果", "果")
	newer := loadedSeg(t, tail)
	t.Cleanup(func() { _ = newer.dict.Close() })
	newer.Recency = seg.Recency + 1
	idx = NewIndex([]*Segment{seg, newer}, nil)
	all, err := idx.SearchBagOfWords([]byte("苹果"), ParserJSON, BM25, 10, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []any{int64(2), int64(3), int64(5)}, resultIDs(all))
	streamed := streamIDs("苹果 苹果", ParserJSON)
	require.Len(t, streamed, len(all))
	for _, r := range all {
		require.Contains(t, streamed, r.Pk)
		require.Equal(t, r.Score, streamed[r.Pk.(int64)])
	}
	top, err := idx.SearchBagOfWords([]byte("苹果 苹果"), ParserJSON, BM25, 1, nil)
	require.NoError(t, err)
	require.Equal(t, all[:1], top)
}
