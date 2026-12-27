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

	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

func TestPrefixPhraseTopKAllocation(t *testing.T) {
	const segments = 4
	small := loadedPrefixPhraseCorpus(t, segments, 512, 0)
	large := loadedPrefixPhraseCorpus(t, segments, 16384, 0)
	sparse := loadedPrefixPhraseCorpus(t, segments, 4096, 0)
	for _, idx := range []*Index{small, large, sparse} {
		idx.threadsSearch = segments
	}
	prefix := phraseSlot{term: "bar", star: true}
	for _, slots := range [][]phraseSlot{{prefix}, {{term: "foo"}, {term: "bar", star: true, off: 4}}} {
		a := measurePrefixPhrase(t, small, slots, 3, 3)
		b := measurePrefixPhrase(t, large, slots, 3, 3)
		require.LessOrEqual(t, b, a+4096)
		t.Logf("%v across 32x documents: %d -> %d B/op", slots, a, b)
	}
	slots := []phraseSlot{{term: "rare"}, {term: "bar", star: true, off: 5}}
	hits := segments * 4096 / 256
	normal := measurePrefixPhrase(t, sparse, slots, hits, hits)
	oversized := measurePrefixPhrase(t, sparse, slots, math.MaxInt32, hits)
	// A large LIMIT permits a 64-entry batch instead of 16 per worker.
	// The shared heap should still grow only as those 64 hits arrive.
	require.LessOrEqual(t, oversized, normal+int64(8<<10))
	require.Less(t, oversized, int64(40<<10))
	t.Logf("sparse LIMIT equal to hit count vs oversized: %d -> %d B/op", normal, oversized)
}

func TestPrefixPhraseParallelCandidateBudget(t *testing.T) {
	const segments, docs, k = 8, 8192, 4096
	idx := loadedPrefixPhraseCorpus(t, segments, docs, 0)
	slots := []phraseSlot{{term: "foo"}, {term: "bar", star: true, off: 4}}
	idx.threadsSearch = 1
	serial := measurePrefixPhrase(t, idx, slots, k, k)
	idx.threadsSearch = segments
	parallel := measurePrefixPhrase(t, idx, slots, k, k)
	// Each segment can fill a k-sized heap. Permit staging for small worker
	// batches but reject allocation of a separate heap in every worker.
	require.LessOrEqual(t, parallel, serial+int64(128<<10))
	t.Logf("shared candidate budget: %d serial, %d parallel B/op", serial, parallel)
}

func TestPrefixPhraseHighFanoutAllocation(t *testing.T) {
	const fanout, docs = 1024, 4096
	idx := loadedPrefixPhraseCorpus(t, 1, docs, fanout)
	idx.threadsSearch = 1
	prefix := phraseSlot{term: "fan", star: true, off: 4}
	require.Len(t, idx.segments[0].newPrefixSlotCursor(prefix.term).subs, fanout)
	for _, slots := range [][]phraseSlot{{prefix}, {{term: "foo"}, prefix}} {
		b := measurePrefixPhrase(t, idx, slots, 3, 3)
		// Includes cumulative slice growth, plus the iterator and all search
		// allocations. A per-term decoded doc block would cost 1 MiB alone.
		require.Less(t, b, int64(256<<10))
		t.Logf("%v with %d terms: %d B/op", slots, fanout, b)
	}
}

func TestPrefixPhraseWideParallelAllocation(t *testing.T) {
	const fanout, segments = 8192, 4
	idx := loadedPrefixPhraseCorpus(t, segments, fanout, fanout)
	idx.threadsSearch = segments
	prefix := phraseSlot{term: "fan", star: true, off: 4}
	for _, slots := range [][]phraseSlot{{prefix}, {{term: "foo"}, prefix}} {
		b := measurePrefixPhrase(t, idx, slots, 3, 3)
		// One 80-byte cursor per expanded term would cost 2.5 MiB across
		// these segments before accounting for slice growth.
		require.Less(t, b, int64(1536<<10))
		t.Logf("wide parallel query %v: %d B/op", slots, b)
	}
}

func measurePrefixPhrase(t *testing.T, idx *Index, slots []phraseSlot, k, want int) int64 {
	t.Helper()
	result := testing.Benchmark(func(b *testing.B) {
		for b.Loop() {
			if hits := idx.SearchPhrase(slots, BM25, k, nil); len(hits) != want {
				b.Fatalf("got %d hits, want %d", len(hits), want)
			}
		}
	})
	return result.AllocedBytesPerOp()
}

func TestDAATPrefixBooleanAllocation(t *testing.T) {
	q := prefixBoolean(prefixPhraseCases(t)[1].slots)
	measure := func(docs int, stream bool) int64 {
		idx := loadedPrefixPhraseCorpus(t, 4, docs, 0)
		idx.threadsSearch = 4
		// Keep the output volume constant. The sink applies this bound after
		// scoring, so every matching row still exercises the positional path.
		filter := &prefilter{scoreRange: &ScoreRange{HasMax: true, Max: -1}}
		result := testing.Benchmark(func(b *testing.B) {
			for b.Loop() {
				if !stream {
					got, err := idx.SearchBoolean(q, BM25, 3, nil)
					if err != nil || len(got) != 3 {
						b.Fatal(err, len(got))
					}
					continue
				}
				rows := 0
				sink := newStreamSink(idx, false, filter, func(o *vectorindex.SearchOutput) error {
					rows += o.Keys.N
					PutColumnBuffer(o.Keys)
					return nil
				})
				if err := idx.streamBoolean(q, BM25, filter, sink); err != nil || rows != 0 {
					b.Fatal(err, rows)
				}
			}
		})
		return result.AllocedBytesPerOp()
	}
	for _, stream := range []bool{false, true} {
		small, large := measure(512, stream), measure(16384, stream)
		t.Logf("stream=%t 32x docs: %d -> %d B/op", stream, small, large)
		// Allow pool variance, but not per-hit slices.
		require.LessOrEqual(t, large, small+32<<10)
	}
}
