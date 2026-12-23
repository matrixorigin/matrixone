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
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
)

func buildDAATParallelBenchIndex(b *testing.B, parser string, segments, docsPerSeg int) *Index {
	b.Helper()
	rng := rand.New(rand.NewSource(34711))
	fillerWords := []string{
		"north", "south", "east", "west", "river", "stone", "cedar", "maple",
		"cloud", "amber", "delta", "ridge", "plain", "harbor", "meadow", "creek",
	}
	cjkFiller := []rune("天地玄黄宇宙洪荒日月盈昃辰宿列张寒来暑往秋收冬藏")

	segs := make([]*Segment, segments)
	pk := int64(0)
	for si := 0; si < segments; si++ {
		docs := make([]Doc, docsPerSeg)
		for i := 0; i < docsPerSeg; i++ {
			var sb strings.Builder
			n := 14 + rng.Intn(20)
			if parser == ParserNgram {
				for j := 0; j < n; j++ {
					sb.WriteRune(cjkFiller[rng.Intn(len(cjkFiller))])
				}
				if i%11 == 0 {
					sb.WriteString(" 共和国")
				}
				if i%17 == 0 {
					sb.WriteString(" 中国人")
				}
				if i%13 == 0 {
					sb.WriteString(" 机器学习")
				}
				if i%19 == 0 {
					sb.WriteString(" 深度学习")
				}
			} else {
				for j := 0; j < n; j++ {
					if j > 0 {
						sb.WriteByte(' ')
					}
					sb.WriteString(fillerWords[rng.Intn(len(fillerWords))])
				}
				if i%7 == 0 {
					sb.WriteString(" alpha")
				}
				if i%11 == 0 {
					sb.WriteString(" beta")
				}
				if i%5 == 0 {
					sb.WriteString(" gamma")
				}
				if i%23 == 0 {
					sb.WriteString(" beta gamma")
				}
			}
			docs[i] = Doc{Pk: pk, Text: []byte(sb.String())}
			pk++
		}
		seg, err := BuildSegmentFromDocsParser(fmt.Sprintf("daat-par-bench-%d", si), int32(types.T_int64), docs, parser)
		if err != nil {
			b.Fatal(err)
		}
		blob, err := seg.Serialize()
		if err != nil {
			b.Fatal(err)
		}
		loaded, err := Deserialize(seg.Id, bytes.NewReader(blob))
		if err != nil {
			b.Fatal(err)
		}
		segs[si] = loaded
	}
	idx := NewIndex(segs, nil)
	b.Cleanup(idx.Free)
	return idx
}

func BenchmarkDAATParallelAndStream(b *testing.B) {
	const (
		numSegs    = 8
		docsPerSeg = 8192 // 65,536 total docs across 8 loaded segments
		topK       = 10
	)
	defaultIdx := buildDAATParallelBenchIndex(b, ParserDefault, numSegs, docsPerSeg)
	ngramIdx := buildDAATParallelBenchIndex(b, ParserNgram, numSegs, docsPerSeg)

	rankedCases := []struct {
		name    string
		idx     *Index
		parser  string
		pattern string
	}{
		{name: "ranked/terms-must-not", idx: defaultIdx, parser: ParserDefault, pattern: "+alpha +beta -gamma"},
		{name: "ranked/terms-must-should", idx: defaultIdx, parser: ParserDefault, pattern: "+alpha beta gamma"},
		{name: "ranked/phrase-must", idx: defaultIdx, parser: ParserDefault, pattern: `+alpha +"beta gamma"`},
		{name: "ranked/ngram-3char-must", idx: ngramIdx, parser: ParserNgram, pattern: "+共和国 +中国人"},
		{name: "ranked/ngram-4char-must", idx: ngramIdx, parser: ParserNgram, pattern: "+机器学习 +深度学习"},
	}

	for _, tc := range rankedCases {
		for _, threads := range []int{1, 4} {
			b.Run(fmt.Sprintf("%s/t%d", tc.name, threads), func(b *testing.B) {
				tc.idx.threadsSearch = threads
				pattern := []byte(tc.pattern)
				res, err := tc.idx.SearchQuery(pattern, true, tc.parser, BM25, topK, nil)
				if err != nil {
					b.Fatal(err)
				}
				if len(res) != topK {
					b.Fatalf("query %q returned %d hits, want full competitive top-%d", tc.pattern, len(res), topK)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := tc.idx.SearchQuery(pattern, true, tc.parser, BM25, topK, nil); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}

	streamCases := []struct {
		name     string
		idx      *Index
		parser   string
		pattern  string
		stopAt   int // 0 = consume all
		wantRows int
	}{
		{name: "stream/conjunctive-terms", idx: defaultIdx, parser: ParserDefault, pattern: "+alpha +beta"},
		{name: "stream/terms-must-not", idx: defaultIdx, parser: ParserDefault, pattern: "+alpha +beta -gamma"},
		// Per segment, alpha occurs every 7 docs and beta gamma every 23
		// or 55 docs, including doc zero. The two sets overlap only at zero.
		{name: "stream/phrase-must", wantRows: numSegs * (1 + (docsPerSeg-1)/(7*23) + (docsPerSeg-1)/(7*55)), idx: defaultIdx, parser: ParserDefault, pattern: `+alpha +"beta gamma"`},
		{name: "stream/ngram-4char-must", idx: ngramIdx, parser: ParserNgram, pattern: "+机器学习 +深度学习"},
		{name: "stream/early-stop", idx: defaultIdx, parser: ParserDefault, pattern: "+alpha +beta", stopAt: 64},
	}

	errBenchStop := errors.New("bench stop")
	for _, tc := range streamCases {
		for _, threads := range []int{1, 4} {
			b.Run(fmt.Sprintf("%s/t%d", tc.name, threads), func(b *testing.B) {
				tc.idx.threadsSearch = threads
				pattern := []byte(tc.pattern)
				countOne := func() int {
					total := 0
					err := tc.idx.StreamQuery(pattern, true, tc.parser, BM25, nil, false, func(out *vectorindex.SearchOutput) error {
						total += len(out.Dists)
						if tc.stopAt > 0 && total >= tc.stopAt {
							return errBenchStop
						}
						PutColumnBuffer(out.Keys)
						return nil
					})
					if err != nil && !errors.Is(err, errBenchStop) {
						b.Fatal(err)
					}
					return total
				}
				got := countOne()
				if tc.wantRows > 0 && got != tc.wantRows {
					b.Fatalf("stream %q returned %d rows, want %d", tc.pattern, got, tc.wantRows)
				}
				if got == 0 || (tc.stopAt > 0 && got < tc.stopAt) {
					b.Fatalf("stream %q returned %d rows", tc.pattern, got)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					countOne()
				}
			})
		}
	}
}
