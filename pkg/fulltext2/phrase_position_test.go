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
	"math"
	"sort"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// Reference the original per-candidate binary membership tests. Equal df uses
// the first query slot, so duplicates at that slot contribute individually.
func referencePhraseTF(positions [][]int32, slots []phraseSlot, rare int) int {
	tf := 0
candidate:
	for _, pr := range positions[rare] {
		start := pr - slots[rare].off
		for j, pos := range positions {
			if j == rare {
				continue
			}
			target := start + slots[j].off
			i := sort.Search(len(pos), func(i int) bool { return pos[i] >= target })
			if i == len(pos) || pos[i] != target {
				continue candidate
			}
		}
		tf++
	}
	return tf
}

func referencePhraseHits(t *testing.T, seg *Segment, slots []phraseSlot) []docTf {
	t.Helper()
	docs := make([]map[int64][]int32, len(slots))
	rare := 0
	for i, slot := range slots {
		ords, positions, ok := seg.slotPostings(slot, false)
		if !ok {
			return nil
		}
		docs[i] = make(map[int64][]int32, len(ords))
		for j, ord := range ords {
			docs[i][ord] = positions[j]
		}
		if len(docs[i]) < len(docs[rare]) {
			rare = i
		}
	}
	var hits []docTf
	pos := make([][]int32, len(slots))
	for ord := int64(0); ord < seg.N; ord++ {
		for i := range slots {
			pos[i] = docs[i][ord]
		}
		if tf := referencePhraseTF(pos, slots, rare); tf > 0 {
			hits = append(hits, docTf{ord, tf})
		}
	}
	return hits
}

func requirePhraseScoreBits(t *testing.T, got []Result, want map[int64]uint32) {
	t.Helper()
	gotBits := make(map[int64]uint32, len(got))
	for _, hit := range got {
		gotBits[hit.Pk.(int64)] = math.Float32bits(hit.Score)
	}
	require.Len(t, gotBits, len(got), "duplicate PK in the query result")
	require.Equal(t, want, gotBits)
}

func TestPhrasePositionListParity(t *testing.T) {
	positions := func(n int, start int32) []int32 {
		out := make([]int32, n)
		for i := range out {
			out[i] = start + 4*int32(i)
		}
		return out
	}
	for _, tc := range []struct {
		name          string
		anchor, probe []int32
		wantTF        int
	}{
		{"empty anchor", nil, []int32{8}, 0},
		{"empty probe", []int32{3}, nil, 0},
		{"both empty", nil, nil, 0},
		{"singleton", []int32{3}, []int32{8}, 1},
		{"interleaved misses", positions(500, 0), positions(500, 6), 0},
		{"balanced all match", positions(500, 0), positions(500, 5), 500},
		{"balanced partial match", positions(500, 0), positions(500, 1005), 250},
		{"skewed long probe", []int32{3996}, positions(1000, 5), 1},
		{"skewed long anchor", positions(1000, 0), []int32{3997}, 1},
		{"unsorted anchor after probe exhaustion", []int32{10, 0, 15}, []int32{5}, 1},
		{"unsorted duplicate anchors", []int32{10, 0, 15, 0}, []int32{5}, 2},
		{"anchor duplicates", []int32{3, 3, 4, 5, 5}, []int32{8, 10}, 4},
		{"probe duplicates", []int32{3, 5}, []int32{8, 8, 10, 10, 10}, 2},
		{"both duplicate", []int32{3, 3, 5, 5}, []int32{8, 8, 8, 10}, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slots := []phraseSlot{{term: "alpha", off: 3}, {term: "beta", off: 8}}
			pos := [][]int32{tc.anchor, tc.probe}
			tf := referencePhraseTF(pos, slots, 0)
			require.Equal(t, tc.wantTF, tf)
			probes := []phrasePositionProbe{{positions: tc.probe, off: slots[1].off}}
			require.Equal(t, tf, countPhrasePositions(tc.anchor, slots[0].off, probes))

			builder := NewBuilder("position-lists", int32(types.T_int64))
			var words []WordPos
			for i, slot := range slots {
				for _, p := range pos[i] {
					words = append(words, WordPos{Word: slot.term, Pos: p})
				}
			}
			builder.SetDoc(int64(1), words, nil)
			builder.SetDoc(int64(2), []WordPos{{Word: "other"}}, nil)
			build, err := builder.Finish()
			require.NoError(t, err)
			for _, sg := range []*Segment{build, roundtrip(t, build)} {
				hits := referencePhraseHits(t, sg, slots)
				if tf > 0 {
					require.Equal(t, []docTf{{0, tf}}, hits)
				} else {
					require.Empty(t, hits)
				}
				require.Equal(t, hits, sg.matchPhrase(slots))
				require.Equal(t, hits, sg.matchPhraseFallback(slots))
				for _, algo := range []ScoreAlgo{BM25, TfIdf} {
					want := make(map[int64]uint32)
					for _, h := range hits {
						score := sg.scoreTerm(algo, float64(h.tf), idfSquared(sg.N, len(hits)), h.ord, sg.avgDocLenOrMean())
						want[sg.pk(h.ord).(int64)] = math.Float32bits(score)
					}
					requirePhraseScoreBits(t, sg.SearchPhrase(slots, algo, 10), want)
				}
			}
		})
	}
}

func TestPhrasePositionWrap(t *testing.T) {
	for _, nslots := range []int{2, 3, 4, 5} {
		t.Run(fmt.Sprint(nslots), func(t *testing.T) {
			slots := []phraseSlot{{off: -3}, {off: 2}, {off: -7}, {off: -10}, {off: math.MaxInt32}}[:nslots]
			pos := [][]int32{
				{math.MinInt32, math.MinInt32 + 1, math.MaxInt32 - 5, math.MaxInt32 - 4, math.MaxInt32 - 4, math.MaxInt32},
				{math.MinInt32, math.MinInt32, math.MinInt32 + 4, math.MinInt32 + 5},
				{math.MinInt32 + 1, math.MaxInt32 - 8, math.MaxInt32 - 8, math.MaxInt32 - 4},
				{math.MaxInt32 - 11, math.MaxInt32 - 7},
				{math.MinInt32 + 1, -3, -3, 1},
			}[:nslots]
			probes := make([]phrasePositionProbe, nslots-1)
			for i := range probes {
				probes[i] = phrasePositionProbe{positions: pos[i+1], off: slots[i+1].off}
			}
			// The first pair runs out of probe positions before wrap; matches
			// resume after wrap, including the duplicate anchor at MaxInt32-4.
			tf := referencePhraseTF(pos, slots, 0)
			require.Greater(t, tf, 0)
			require.Equal(t, tf, countPhrasePositions(pos[0], slots[0].off, probes))
		})
	}
}

func TestPhrasePositionLazyRarestFirst(t *testing.T) {
	slots, err := phraseSlots("in the present study", ParserDefault)
	require.NoError(t, err)
	require.Len(t, slots, 4)
	for _, match := range []bool{false, true} {
		t.Run(fmt.Sprintf("adjacent=%v", match), func(t *testing.T) {
			first := "in the present report study"
			if match {
				first = "in the present study"
			}
			build, err := BuildSegmentFromDocsParser("lazy", int32(types.T_int64), []Doc{
				{int64(1), []byte(first)},
				{int64(2), []byte("in the present")},
				{int64(3), []byte("in the")},
				{int64(4), []byte("in")},
			}, ParserDefault)
			require.NoError(t, err)
			for _, seg := range []*Segment{build, roundtrip(t, build)} {
				cursors := make([]*phraseCursor, len(slots))
				visitors := make([]phraseCursorSlot, len(slots))
				for i, slot := range slots {
					cursors[i] = seg.newPhraseCursor(slot.term)
					require.NotNil(t, cursors[i])
					visitors[i] = phraseCursorSlot{cursors[i], slot, cursors[i].df, i}
				}
				defer releasePhraseCursors(cursors)
				var hits []docTf
				seg.visitPhraseCursors(visitors, false, nil, func(ord int64, tf int) { hits = append(hits, docTf{ord, tf}) })
				for i, visitor := range visitors {
					c := visitor.phraseDocCursor.(*phraseCursor)
					require.Equal(t, i+1, c.df, "document and position probe order")
					require.Equal(t, 0, c.curDocBlk)
					if match || i < 2 {
						require.Equal(t, 0, c.curPosIdx)
					} else {
						require.Equal(t, -1, c.curPosIdx, "common slot read after the rarer pair failed")
					}
				}
				require.Equal(t, referencePhraseHits(t, seg, slots), hits)
			}
		})
	}
}

func TestPhrasePositionMultiSegmentScores(t *testing.T) {
	for _, tc := range []struct {
		parser, text, gap string
		queries           []string
	}{
		{ParserDefault, "in the present study today", "in the present report study today",
			[]string{"present study", "the present study", "in the present study", "in the present study today"}},
		{ParserNgram, "中文學習教材 人民共和國", "中文學習教材 人民共和國語",
			[]string{"中文學習", "中文學習教材 人民共和國", "中文學習教材 人民"}},
	} {
		for _, loaded := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/loaded=%v", tc.parser, loaded), func(t *testing.T) {
				makeSeg := func(id string, recency int64, docs []Doc) *Segment {
					s, err := BuildSegmentFromDocsParser(id, int32(types.T_int64), docs, tc.parser)
					require.NoError(t, err)
					if loaded {
						s = roundtrip(t, s)
					}
					s.Recency = recency
					return s
				}
				base := makeSeg("base", 1, []Doc{
					{int64(1), []byte(tc.text)},
					{int64(2), []byte(tc.text)},
					{int64(3), []byte(tc.text)},
					{int64(4), []byte(tc.gap)},
				})
				tail := makeSeg("tail", 2, []Doc{
					{int64(1), []byte(strings.Repeat(tc.text+" ", 3))},
					{int64(5), []byte("unrelated")},
				})
				idx := NewIndex([]*Segment{base, tail}, map[any]int64{int64(2): 2})
				for i, query := range tc.queries {
					t.Run(query, func(t *testing.T) {
						slots, err := phraseSlots(query, tc.parser)
						require.NoError(t, err)
						if tc.parser == ParserDefault {
							require.Len(t, slots, i+2)
						} else {
							require.Equal(t, i < 2, exactPhraseSlots(slots))
							require.GreaterOrEqual(t, len(slots), 2)
						}
						var allHits [][]docTf
						var liveTFs = make(map[int64]int)
						for si, seg := range idx.segments {
							hits := referencePhraseHits(t, seg, slots)
							require.Equal(t, hits, seg.matchPhraseFallback(slots))
							require.Equal(t, hits, seg.matchPhrase(slots))
							var liveHits []docTf
							for _, h := range hits {
								if idx.isLive(si, h.ord) {
									liveHits = append(liveHits, h)
									liveTFs[seg.pk(h.ord).(int64)] = h.tf
								}
							}
							allHits = append(allHits, liveHits)
						}
						require.Equal(t, 3, liveTFs[1], "tail update supplies the winning tf")
						require.Equal(t, 1, liveTFs[3])
						require.NotContains(t, liveTFs, int64(2))
						if tc.parser == ParserDefault {
							require.NotContains(t, liveTFs, int64(4), "term presence without adjacency")
						}
						idf2 := idfSquared(idx.globalN, len(liveTFs))
						for _, algo := range []ScoreAlgo{BM25, TfIdf} {
							want := make(map[int64]uint32)
							for si, hits := range allHits {
								seg := idx.segments[si]
								for _, h := range hits {
									factor := seg.scoreTerm(algo, float64(h.tf), 1, h.ord, idx.globalAvgDocLen)
									want[seg.pk(h.ord).(int64)] = math.Float32bits(factor * float32(idf2))
								}
							}
							got, err := idx.SearchQuery([]byte(query), false, tc.parser, algo, 10, nil)
							require.NoError(t, err)
							requirePhraseScoreBits(t, got, want)
						}
					})
				}
			})
		}
	}
}
