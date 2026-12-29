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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// TestReconstructLiveDocsPositionFree: a position-free segment has no positions, so
// ReconstructLiveDocs(true) must rebuild each doc's terms from tf (each term tf times),
// preserving the term SET + tf so a position-free MERGE keeps bag-of-words results.
func TestReconstructLiveDocsPositionFree(t *testing.T) {
	b := NewBuilder("pf", int32(types.T_int64), WithPositionFree())
	feed(t, b, int64(0), "apple", "pie", "apple") // apple x2, pie x1
	feed(t, b, int64(1), "banana", "bread")
	seg := loadedSeg(t, b)
	idx := NewIndex([]*Segment{seg}, nil)

	docs, err := collectLiveDocs(idx, true)
	require.NoError(t, err)

	got := map[any]map[string]int{}
	for _, d := range docs {
		m := map[string]int{}
		for _, w := range d.Terms {
			m[w]++
		}
		got[normalizeKey(d.Pk)] = m
	}
	require.Equal(t, map[string]int{"apple": 2, "pie": 1}, got[normalizeKey(int64(0))])
	require.Equal(t, map[string]int{"banana": 1, "bread": 1}, got[normalizeKey(int64(1))])

	// Rebuild position-free from the reconstruction → bag-of-words queries still work.
	nb := NewBuilder("merged", int32(types.T_int64), WithPositionFree())
	for _, d := range docs {
		for i, w := range d.Terms {
			require.NoError(t, nb.Add(w, d.Positions[i], d.Pk))
		}
	}
	merged, err := nb.Finish()
	require.NoError(t, err)
	midx := NewIndex([]*Segment{merged}, nil)
	res, err := midx.SearchBagOfWords([]byte("apple"), ParserDefault, BM25, 10, nil)
	require.NoError(t, err)
	require.Equal(t, []any{int64(0)}, resultIDs(res))
}

// TestPositionFreeMergePreservesDocLenAndBM25 verifies that MERGE reconstruction on a
// POSITION_FREE segment preserves each document's original docLen even when a term occurs
// more than MaxCappedTf (255) times. Without SetDocLen, docLen shrinks to sum(cappedTF),
// distorting globalAvgDocLen and changing BM25 scores for every document in the index.
func TestPositionFreeMergePreservesDocLenAndBM25(t *testing.T) {
	b := NewBuilder("pf_high_tf", int32(types.T_int64), WithPositionFree())
	// Doc 1 has 1001 tokens (pie repeated 1000x > MaxCappedTf=255); Doc 2 has 301 tokens
	// (no term capped); Doc 3 ensures idf(apple) > 0. Before MERGE Doc 2 is shorter than
	// Doc 1 so Doc 2 ranks #1 for "apple". Without preserving docLen, MERGE shrinks Doc 1
	// from 1001 to 256, flipping the ranking so Doc 1 wrongly outranks Doc 2.
	require.NoError(t, b.Add("apple", 0, int64(1)))
	for i := 0; i < 1000; i++ {
		require.NoError(t, b.Add("pie", int32((i+1)*4), int64(1)))
	}
	require.NoError(t, b.Add("apple", 0, int64(2)))
	for i := 0; i < 150; i++ {
		require.NoError(t, b.Add("pear", int32((i+1)*5), int64(2)))
	}
	for i := 0; i < 150; i++ {
		require.NoError(t, b.Add("bread", int32((151+i)*6), int64(2)))
	}
	feed(t, b, int64(3), "banana")

	seg := loadedSeg(t, b)
	require.Equal(t, []int32{1001, 301, 1}, seg.docLen)
	origIdx := NewIndex([]*Segment{seg}, nil)
	origScores, err := origIdx.SearchBagOfWords([]byte("apple"), ParserDefault, BM25, 10, nil)
	require.NoError(t, err)
	require.Equal(t, []any{int64(2), int64(1)}, resultIDs(origScores))

	// Reconstruct and rebuild via the same path CompactSegments uses.
	docs, err := collectLiveDocs(origIdx, true)
	require.NoError(t, err)
	nb := NewBuilder("merged_pf", int32(types.T_int64), WithPositionFree())
	for _, d := range docs {
		for i, w := range d.Terms {
			require.NoError(t, nb.Add(w, d.Positions[i], d.Pk))
		}
		if len(d.Terms) > 0 && d.DocLen > 0 {
			nb.SetDocLen(d.Pk, d.DocLen)
		}
	}
	mergedSeg := loadedSeg(t, nb)
	require.Equal(t, seg.docLen, mergedSeg.docLen)

	mergedIdx := NewIndex([]*Segment{mergedSeg}, nil)
	require.Equal(t, origIdx.globalAvgDocLen, mergedIdx.globalAvgDocLen)
	mergedScores, err := mergedIdx.SearchBagOfWords([]byte("apple"), ParserDefault, BM25, 10, nil)
	require.NoError(t, err)
	require.Equal(t, origScores, mergedScores)
}
