// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fulltext

import (
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
	"math"

	"testing"
)

func TestFullTextScoring(t *testing.T) {
	// Each document contains term frequencies in the order produced by
	// the query planner. A JOIN of required terms occupies a single slot.
	type documents map[int][]uint8
	pair := documents{0: {2, 2}, 1: {3, 0}, 11: {0, 3}, 12: {0, 4}}
	weighted := documents{
		0: {2, 2, 0}, 1: {3, 0, 5}, 11: {0, 3, 0}, 12: {0, 4, 0},
		20: {0, 0, 5}, 21: {0, 0, 6}, 22: {0, 0, 7}, 23: {0, 0, 8},
	}
	cases := []struct {
		name, query string
		mode        int64
		docs        documents
		counts      []int64
		hits        []int
	}{
		{"natural", "apple banana", int64(tree.FULLTEXT_NL), pair, []int64{2, 3}, []int{0, 1, 11, 12}},
		{"or", "apple banana", int64(tree.FULLTEXT_BOOLEAN), pair, []int64{2, 3}, []int{0, 1, 11, 12}},
		{"exclude orange", "+apple -orange", int64(tree.FULLTEXT_BOOLEAN), pair, []int64{2, 3}, []int{1}},
		{"optional", "+apple banana", int64(tree.FULLTEXT_BOOLEAN), pair, []int64{2, 3}, []int{0, 1}},
		{"exclude banana", "+apple -banana", int64(tree.FULLTEXT_BOOLEAN), pair, []int64{2, 3}, []int{1}},
		{"downweight", "+apple ~banana", int64(tree.FULLTEXT_BOOLEAN), pair, []int64{2, 3}, []int{0, 1}},
		{"mixed case", "we aRe so Happy", int64(tree.FULLTEXT_BOOLEAN), documents{
			0:  {2, 0, 0, 0},
			1:  {3, 0, 0, 0},
			10: {0, 2, 0, 0},
			11: {0, 3, 0, 0},
			12: {0, 4, 0, 0},
			20: {0, 0, 5, 0},
			21: {0, 0, 6, 0},
			22: {0, 0, 7, 0},
			23: {0, 0, 8, 0},
			30: {0, 0, 0, 1},
			31: {0, 0, 0, 2},
			32: {0, 0, 0, 3},
			33: {0, 0, 0, 4},
		}, []int64{2, 3, 4, 4}, []int{0, 1, 10, 11, 12, 20, 21, 22, 23, 30, 31, 32, 33}},
		{"required join", "+we +aRe +so +Happy", int64(tree.FULLTEXT_BOOLEAN), documents{
			0:  {2, 2, 2, 2},
			1:  {3, 0, 0, 0},
			11: {0, 3, 0, 0},
			12: {0, 4, 0, 0},
			21: {0, 0, 6, 0},
			22: {0, 0, 7, 0},
			23: {0, 0, 8, 0},
			31: {0, 0, 0, 2},
			32: {0, 0, 0, 3},
			33: {0, 0, 0, 4},
		}, []int64{2, 3, 3, 3}, []int{0, 1}},
		{"multiple exclusions", "+we -aRe -so -Happy", int64(tree.FULLTEXT_BOOLEAN), documents{
			0:  {2, 2, 0, 0},
			1:  {3, 0, 0, 0},
			11: {0, 3, 0, 0},
			12: {0, 4, 0, 0},
			20: {0, 0, 5, 0},
			21: {0, 0, 6, 0},
			22: {0, 0, 7, 0},
			23: {0, 0, 8, 0},
			30: {0, 0, 0, 1},
			31: {0, 0, 0, 2},
			32: {0, 0, 0, 3},
			33: {0, 0, 0, 4},
		}, []int64{2, 3, 4, 4}, []int{1}},
		{"missing required", "we aRe so +Happy", int64(tree.FULLTEXT_BOOLEAN), documents{
			0:  {0, 2, 0, 0},
			1:  {0, 3, 0, 0},
			11: {0, 0, 3, 0},
			12: {0, 0, 4, 0},
		}, []int64{0, 2, 2}, []int{}},
		{"weighted group", "+we +(<are >so)", int64(tree.FULLTEXT_BOOLEAN), documents{
			0:  {2, 2, 0, 0},
			1:  {3, 0, 5, 0},
			11: {0, 3, 0, 0},
			12: {0, 4, 0, 0},
			20: {0, 0, 5, 0},
			21: {0, 0, 6, 0},
			22: {0, 0, 7, 0},
			23: {0, 0, 8, 0},
		}, []int64{2, 3, 6}, []int{0, 1}},
		{"downweight after join", "+we +also ~(<are >so)", int64(tree.FULLTEXT_BOOLEAN), weighted, []int64{2, 3, 6}, []int{0, 1}},
		{"downweight group", "+we ~(<are >so)", int64(tree.FULLTEXT_BOOLEAN), weighted, []int64{2, 3, 6}, []int{0, 1}},
		{"prefix", "apple*", int64(tree.FULLTEXT_BOOLEAN), documents{
			0: {2, 2, 0, 0},
			1: {3, 0, 5, 0},
		}, []int64{2}, []int{0, 1}},
		{"phrase", "\"we aRe so Happy\"", int64(tree.FULLTEXT_BOOLEAN), documents{
			0:  {2, 2, 2, 2},
			1:  {3, 2, 0, 0},
			10: {0, 2, 0, 0},
			11: {0, 3, 0, 0},
			12: {0, 4, 0, 0},
			20: {0, 0, 5, 0},
			21: {0, 0, 6, 0},
			22: {0, 0, 7, 0},
			23: {0, 0, 8, 0},
			30: {0, 0, 0, 1},
			31: {0, 0, 0, 2},
			32: {0, 0, 0, 3},
			33: {0, 0, 0, 4},
		}, []int64{2, 5, 5, 5}, []int{0}},
	}
	for _, algo := range []struct {
		name string
		kind FullTextScoreAlgo
	}{{"tfidf", ALGO_TFIDF}, {"bm25", ALGO_BM25}} {
		for _, tc := range cases {
			t.Run(algo.name+"/"+tc.name, func(t *testing.T) {
				search, err := NewSearchAccum("src", "index", tc.query, tc.mode, "", algo.kind)
				require.NoError(t, err)
				sql, err := PatternToSql(search.Pattern, tc.mode, "indextbl", "", algo.kind)
				require.NoError(t, err)
				require.NotEmpty(t, sql)
				search.Nrow = 100
				search.AvgDocLen = 20
				var hits []int
				for id, doc := range tc.docs {
					scores, err := search.Eval(doc, 20, tc.counts)
					require.NoError(t, err)
					if len(scores) == 0 {
						continue
					}
					require.Len(t, scores, 1)
					score := float64(scores[0])
					require.False(t, math.IsNaN(score) || math.IsInf(score, 0), "document %d scored %v", id, score)
					hits = append(hits, id)
				}
				require.ElementsMatch(t, tc.hits, hits)
			})
		}
	}
}

func TestFullTextTermFrequencyAndLength(t *testing.T) {
	// 100 documents and 10 matches give a unit inverse document frequency.
	// BM25 uses k1=1.5, b=0.75. TF-IDF does not normalize document length.
	for _, tc := range []struct {
		tf     uint8
		length int64
		bm25   float64
	}{
		{1, 20, 1}, {3, 20, 5.0 / 3}, {3, 40, 4.0 / 3}, {3, 10, 40.0 / 21},
	} {
		for _, algo := range []FullTextScoreAlgo{ALGO_TFIDF, ALGO_BM25} {
			s, err := NewSearchAccum("src", "index", "apple", int64(tree.FULLTEXT_BOOLEAN), "", algo)
			require.NoError(t, err)
			s.Nrow = 100
			s.AvgDocLen = 20
			result, err := s.Eval([]uint8{tc.tf}, tc.length, []int64{10})
			require.NoError(t, err)
			require.Len(t, result, 1)
			want := float64(tc.tf)
			if algo == ALGO_BM25 {
				want = tc.bm25
			}
			require.InDelta(t, want, result[0], 1e-6, "algo=%v tf=%d length=%d", algo, tc.tf, tc.length)
		}
	}
}
