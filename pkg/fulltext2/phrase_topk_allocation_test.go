//go:build !race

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
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

// Race instrumentation deliberately drops sync.Pool entries, making byte-per-op
// comparisons unstable. TestSingleExactPhraseTopKParity exercises the same
// query modes and LIMIT boundaries under race; keep this allocation guard in
// the non-race coverage lane where the measurements reflect production behavior.
func TestExactPhraseTopKAllocation(t *testing.T) {
	measure := func(t *testing.T, idx *Index, pattern string, boolean bool, k, want int) int64 {
		t.Helper()
		query := []byte(pattern)
		var count int
		result := testing.Benchmark(func(b *testing.B) {
			for b.Loop() {
				hits, err := idx.SearchQuery(query, boolean, ParserDefault, BM25, k, nil)
				if err != nil {
					b.Fatal(err)
				}
				count = len(hits)
			}
		})
		require.Equal(t, want, count)
		return result.AllocedBytesPerOp()
	}
	smallIdx := loadedBooleanPhraseCorpus(t, 4, 512)
	bigIdx := loadedBooleanPhraseCorpus(t, 4, 16384)
	sparseIdx := loadedBooleanPhraseCorpus(t, 4, 4096)
	for _, tc := range []struct {
		name, broad, sparse string
		boolean             bool
	}{
		{"must/multi", `+"alpha beta"`, `+"rare match"`, true},
		{"should/multi", `"alpha beta"`, `"rare match"`, true},
		{"should/single", `"alpha"`, `"rare"`, true},
		{"NL/multi", "alpha beta", "rare match", false},
		{"NL/single", "alpha", "rare", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Increase both document and hit counts 32x; both fixtures fill
			// the cursor blocks and exercise the same bounded working set.
			small := measure(t, smallIdx, tc.broad, tc.boolean, 3, 3)
			big := measure(t, bigIdx, tc.broad, tc.boolean, 3, 3)
			require.LessOrEqual(t, big, small+4096, "broad phrase grew from %d to %d B/op", small, big)
			// A huge LIMIT with only 64 hits must not reserve for 16,384 docs.
			sparse := measure(t, sparseIdx, tc.sparse, tc.boolean, math.MaxInt32, 64)
			require.Less(t, sparse, int64(32<<10), "oversized LIMIT used %d B/op", sparse)
			t.Logf("broad 2048 docs: %d B/op, broad 65536 docs: %d B/op, sparse oversized LIMIT: %d B/op", small, big, sparse)
		})
	}
}

func TestParallelExactPhraseTopKCandidateBudget(t *testing.T) {
	const segments, docsPerSegment, k = 8, 8192, 4096
	idx := loadedBooleanPhraseCorpus(t, segments, docsPerSegment)
	slots := phr("alpha", "beta")
	measure := func(threads int) int64 {
		idx.threadsSearch = threads
		result := testing.Benchmark(func(b *testing.B) {
			for b.Loop() {
				top := idx.collectExactPhraseTopK(slots, BM25, k, nil)
				if len(top.hits) != k || top.df != segments*docsPerSegment/2 {
					b.Fatalf("got %d candidates and df %d", len(top.hits), top.df)
				}
			}
		})
		return result.AllocedBytesPerOp()
	}

	serial, parallel := measure(1), measure(segments)
	// Every loaded segment can fill a heap of size k on its own. Allow
	// worker scratch and batches, but reject a separate k-sized heap per worker.
	require.LessOrEqual(t, parallel, serial+int64(128<<10),
		"parallel candidate collection used %d B/op vs %d serial", parallel, serial)

	want := fullIndexNLResults(idx, slots, BM25, nil)
	requireExactPhraseTopK(t, idx.SearchPhrase(slots, BM25, k, nil), want, k)
}
