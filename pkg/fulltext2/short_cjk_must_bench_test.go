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
	"math/rand"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

func buildShortCJKMustBenchIndex(b *testing.B, parser string, segments, docsPerSeg int) *Index {
	b.Helper()
	rng := rand.New(rand.NewSource(27801))
	// Large enough CJK alphabet to exceed maxPrefixPostingCursors (1024) on 1-char prefixes ("人", "车").
	wideRunes := make([]rune, 0, 1400)
	for r := rune(0x4E00); len(wideRunes) < 1400; r++ {
		if r == '北' || r == '京' || r == '上' || r == '海' || r == '拉' || r == '萨' || r == '人' || r == '车' {
			continue
		}
		wideRunes = append(wideRunes, r)
	}
	baseRunes := wideRunes[:64]

	segs := make([]*Segment, segments)
	pk := int64(0)
	for si := 0; si < segments; si++ {
		docs := make([]Doc, docsPerSeg)
		for i := 0; i < docsPerSeg; i++ {
			var sb strings.Builder
			// Vary document length for realistic BM25 ranking.
			nFiller := 12 + rng.Intn(20)
			for j := 0; j < nFiller; j++ {
				sb.WriteRune(baseRunes[rng.Intn(len(baseRunes))])
			}
			// Narrow 2-char CJK prefixes: ~8% each, with 38 overlaps per 16,384 docs.
			hasBJ := i%13 == 0
			hasSH := i%17 == 0 && (i%2 == 0 || !hasBJ)
			if hasBJ {
				sb.WriteString(" 北京")
				sb.WriteRune(baseRunes[i%29])
			}
			if hasSH {
				sb.WriteString(" 上海")
				sb.WriteRune(baseRunes[i%31])
			}
			// Zero-intersection partner: never co-occurs with 北京.
			if !hasBJ && i%23 == 0 {
				sb.WriteString(" 拉萨")
				sb.WriteRune(baseRunes[i%19])
			}
			// Wide 1-char CJK prefixes (>1024 distinct trigrams starting with 人 / 车).
			if i%5 == 0 {
				sb.WriteString(" 人")
				sb.WriteRune(wideRunes[i%len(wideRunes)])
				sb.WriteRune(baseRunes[(i/5)%len(baseRunes)])
			}
			if i%7 == 0 {
				sb.WriteString(" 车")
				sb.WriteRune(wideRunes[(i*3)%len(wideRunes)])
				sb.WriteRune(baseRunes[(i/7)%len(baseRunes)])
			}
			// 3-char exact CJK control.
			if i%19 == 0 {
				sb.WriteString(" 共和国")
			}
			if i%29 == 0 {
				sb.WriteString(" 中国人")
			}
			// Latin control terms.
			if i%11 == 0 {
				sb.WriteString(" cloud")
			}
			if i%19 == 0 {
				sb.WriteString(" data")
			}
			docs[i] = Doc{Pk: pk, Text: []byte(sb.String())}
			pk++
		}
		seg, err := BuildSegmentFromDocsParser(fmt.Sprintf("short-cjk-bench-%d", si), int32(types.T_int64), docs, parser)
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

func BenchmarkShortCJKMust(b *testing.B) {
	const (
		numSegs    = 4
		docsPerSeg = 16384 // 65,536 total docs across 4 loaded segments
		topK       = 10
	)
	ngramIdx := buildShortCJKMustBenchIndex(b, ParserNgram, numSegs, docsPerSeg)
	if !ngramIdx.segments[0].newPrefixSlotCursor("人").wide {
		b.Fatal("expected 1-char prefix '人' to exceed maxPrefixPostingCursors and exercise widePrefixCursor")
	}
	if ngramIdx.segments[0].newPrefixSlotCursor("北京").wide {
		b.Fatal("expected 2-char prefix '北京' to stay on narrow prefixSlotCursor")
	}
	gojiebaIdx := buildShortCJKMustBenchIndex(b, ParserGojieba, numSegs, docsPerSeg)
	sparse, err := ngramIdx.SearchQuery([]byte("+北京 +上海"), true, ParserNgram, BM25, numSegs*docsPerSeg, nil)
	if err != nil || len(sparse) != numSegs*38 {
		b.Fatalf("sparse conjunction: got %d hits (%v), want %d", len(sparse), err, numSegs*38)
	}

	cases := []struct {
		name      string
		idx       *Index
		parser    string
		pattern   string
		allowZero bool
	}{
		{name: "ngram/2char-must-sparse", idx: ngramIdx, parser: ParserNgram, pattern: "+北京 +上海"},
		{name: "ngram/2char-must-zero", idx: ngramIdx, parser: ParserNgram, pattern: "+北京 +拉萨", allowZero: true},
		{name: "ngram/1char-must-wide", idx: ngramIdx, parser: ParserNgram, pattern: "+人 +车"},
		{name: "ngram/2char-single", idx: ngramIdx, parser: ParserNgram, pattern: "+北京"},
		{name: "ngram/2char-mixed-latin", idx: ngramIdx, parser: ParserNgram, pattern: "+北京 +cloud"},
		{name: "ngram/2char-must-not", idx: ngramIdx, parser: ParserNgram, pattern: "+北京 -上海"},
		{name: "ngram/3char-must-control", idx: ngramIdx, parser: ParserNgram, pattern: "+共和国 +中国人"},
		{name: "ngram/latin-must-control", idx: ngramIdx, parser: ParserNgram, pattern: "+cloud +data"},
		{name: "gojieba/2char-must-control", idx: gojiebaIdx, parser: ParserGojieba, pattern: "+北京 +上海"},
	}

	for _, tc := range cases {
		for _, threads := range []int{1, 4} {
			b.Run(fmt.Sprintf("%s/t%d", tc.name, threads), func(b *testing.B) {
				tc.idx.threadsSearch = threads
				pattern := []byte(tc.pattern)
				res, err := tc.idx.SearchQuery(pattern, true, tc.parser, BM25, topK, nil)
				if err != nil {
					b.Fatal(err)
				}
				want := topK
				if tc.allowZero {
					want = 0
				}
				if len(res) != want {
					b.Fatalf("query %q returned %d results, want %d", tc.pattern, len(res), want)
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
}
