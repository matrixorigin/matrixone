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
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestShortCJKMustAllocation(t *testing.T) {
	const smallN, largeN = 512, 32768
	cases := []struct {
		name, pattern string
		buildDocs     func(int) []daatTestDoc
		hits          int
		bitmapGrowth  int64
	}{
		{
			name: "narrow", pattern: "+北京 +上海", hits: 1,
			buildDocs: func(n int) []daatTestDoc {
				docs := make([]daatTestDoc, n)
				for i := range docs {
					docs[i] = daatTestDoc{int64(i), "北京市", nil}
					if i%2 == 1 {
						docs[i].text = "上海市"
					}
				}
				docs[n-1].text = "北京市 上海市"
				return docs
			},
		},
		{
			name: "wide", pattern: "+人 +车", hits: 2, bitmapGrowth: 2 * (largeN - smallN) / 8,
			buildDocs: func(n int) []daatTestDoc { return shortCJKFanoutDocs(n, 1401) },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := parseDAATTestQuery(t, tc.pattern, ParserNgram, true)
			require.True(t, pureSinglePrefixMust(q))
			measure := func(n int) testing.BenchmarkResult {
				seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserNgram, tc.buildDocs(n)))
				idx := NewIndex([]*Segment{seg}, nil)
				idx.threadsSearch = 1
				return testing.Benchmark(func(b *testing.B) {
					for b.Loop() {
						got, err := idx.SearchBoolean(q, BM25, 10, nil)
						if err != nil || len(got) != tc.hits {
							b.Fatalf("got %d hits (%v), want %d", len(got), err, tc.hits)
						}
					}
				})
			}
			small, large := measure(smallN), measure(largeN)
			// Fixed k, fanout and intersection size. Narrow has no per-document
			// allocation, and wide may grow by one bit per document per prefix.
			require.LessOrEqual(t, large.AllocedBytesPerOp(), small.AllocedBytesPerOp()+tc.bitmapGrowth+2048)
			require.LessOrEqual(t, large.AllocsPerOp(), small.AllocsPerOp()+2)
			t.Logf("%d -> %d docs: %d -> %d B/op, %d -> %d allocs/op", smallN, largeN,
				small.AllocedBytesPerOp(), large.AllocedBytesPerOp(), small.AllocsPerOp(), large.AllocsPerOp())
		})
	}
}

// The wide expansion makes a second cursor construction visible in B/op.
// Compare the public Boolean route with the single-pass collector it should use.
func TestShortCJKSinglePrefixTopKAllocation(t *testing.T) {
	var body strings.Builder
	for i := range maxPrefixPostingCursors + 1 {
		fmt.Fprintf(&body, "北京%c ", rune(0x6000+i))
	}
	seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserNgram, []daatTestDoc{
		{0, body.String(), int64(100)}, {1, "北京城", nil}, {2, "unrelated", nil},
	}))
	require.True(t, seg.newPrefixSlotCursor("北京").wide)
	idx := NewIndex([]*Segment{seg}, nil)
	q := parseDAATTestQuery(t, "+北京", ParserNgram, true)
	c := q.must[0]
	collect := testing.Benchmark(func(b *testing.B) {
		for b.Loop() {
			top := idx.collectPhraseTopK(c.phrase, BM25, 1, nil)
			if len(top.booleanResults(idx.segments, idx.globalN, c.weight)) != 1 {
				b.Fatal("expected one ranked hit")
			}
		}
	})
	ranked := testing.Benchmark(func(b *testing.B) {
		for b.Loop() {
			got, err := idx.SearchBoolean(q, BM25, 1, nil)
			if err != nil || len(got) != 1 {
				b.Fatalf("expected one ranked hit, got %d (%v)", len(got), err)
			}
		}
	})
	require.LessOrEqual(t, ranked.AllocedBytesPerOp(), collect.AllocedBytesPerOp()+2048)
	t.Logf("collector %d B/op, ranked Boolean %d B/op", collect.AllocedBytesPerOp(), ranked.AllocedBytesPerOp())
}

func TestShortCJKPrefixAdmissionAllocations(t *testing.T) {
	clauses := prefixWidthClauses()
	seg := &Segment{N: prefixBitmapBudget / concurrentPrefixSlots * 8}
	idx := &Index{segments: []*Segment{seg}}
	for _, q := range []BoolQuery{
		{must: clauses[:concurrentPrefixSlots]},
		{should: clauses[:concurrentPrefixSlots-1], mustNot: clauses[concurrentPrefixSlots-1 : concurrentPrefixSlots]},
		{should: clauses[:concurrentPrefixSlots], mustNot: clauses[concurrentPrefixSlots:]},
	} {
		for offset := range 2 {
			seg.N = prefixBitmapBudget/concurrentPrefixSlots*8 + int64(offset)
			want := offset == 0 && lonePrefixWidth(q) == concurrentPrefixSlots
			allocs := testing.AllocsPerRun(50, func() {
				if idx.admitsPrefixCursors(q) != want {
					t.Fatal("unexpected prefix admission")
				}
			})
			require.Zero(t, allocs)
		}
	}
}
