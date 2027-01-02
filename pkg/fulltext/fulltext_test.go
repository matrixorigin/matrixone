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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type TestCase struct {
	pattern string
	expect  string
}

func TestPatternPhrase(t *testing.T) {
	tests := []TestCase{
		{
			pattern: "\"Ma'trix     Origin\"",
			expect:  "(phrase (text 0 0 ma'trix) (text 1 12 origin))",
		},
		{
			pattern: "\"Matrix Origin\"",
			expect:  "(phrase (text 0 0 matrix) (text 1 7 origin))",
		},
		{
			pattern: "\"Matrix\"",
			expect:  "(phrase (text 0 0 matrix))",
		},
		{
			pattern: "\"    Matrix     \"",
			expect:  "(phrase (text 0 0 matrix))",
		},
		{
			pattern: "\"Matrix     Origin\"",
			expect:  "(phrase (text 0 0 matrix) (text 1 11 origin))",
		},
		{
			pattern: "\"  你好嗎? Hello World  在一起  Happy  再见  \"",
			expect:  "(phrase (text 0 0 你好嗎?) (text 1 11 hello) (text 2 17 world) (text 3 24 在一起) (text 4 35 happy) (text 5 42 再见))",
		},
	}

	for _, c := range tests {
		result, err := PatternToStringWithPosition(c.pattern, int64(tree.FULLTEXT_BOOLEAN))
		require.Nil(t, err)
		assert.Equal(t, c.expect, result)
	}
}

func TestPatternBoolean(t *testing.T) {

	tests := []TestCase{
		{
			pattern: "Ma'trix Origin",
			expect:  "(text 0 ma'trix) (text 1 origin)",
		},
		{
			pattern: "Matrix Origin",
			expect:  "(text 0 matrix) (text 1 origin)",
		},
		{
			pattern: "+Matrix Origin",
			expect:  "(+ (text 0 matrix)) (text 1 origin)",
		},
		{
			pattern: "+Matrix -Origin",
			expect:  "(+ (text 0 matrix)) (- (text 1 origin))",
		},
		{
			pattern: "Matrix ~Origin",
			expect:  "(text 0 matrix) (~ (text 1 origin))",
		},
		{
			pattern: "Matrix +(<Origin >One)",
			expect:  "(+ (group (< (text 0 origin)) (> (text 1 one)))) (text 2 matrix)",
		},
		{
			pattern: "+Matrix +Origin",
			expect:  "(join 0 (+ (text 0 matrix)) (+ (text 0 origin)))",
		},
		{
			pattern: "\"Matrix origin\"",
			expect:  "(phrase (text 0 matrix) (text 1 origin))",
		},
		{
			pattern: "Matrix Origin*",
			expect:  "(text 0 matrix) (* 1 origin*)",
		},
		{
			pattern: "+Matrix +(Origin (One Two))",
			expect:  "(+ (text 0 matrix)) (+ (group (text 1 origin) (group (text 2 one) (text 3 two))))",
		},
		{
			pattern: "+读写汉字 -学中文",
			expect:  "(+ (text 0 读写汉字)) (- (text 1 学中文))",
		},
		{
			pattern: "+读书会 +提效 +社群 +案例 +运营",
			expect:  "(join 0 (+ (text 0 读书会)) (+ (text 0 提效)) (+ (text 0 社群)) (+ (text 0 案例)) (+ (text 0 运营)))",
		},
	}

	for _, c := range tests {
		result, err := PatternToString(c.pattern, int64(tree.FULLTEXT_BOOLEAN))
		require.Nil(t, err)
		assert.Equal(t, c.expect, result)
	}
}

// #29896: a lone double quote satisfied both HasPrefix and HasSuffix, so the phrase
// branch sliced pattern[1:len-1] == pattern[1:0] and panicked with slice bounds out
// of range. A single `"` is not a phrase (no closing quote); it must be handled as an
// ordinary boolean token. This covers every path: the classic plan/exec parser and
// the fulltext2 front-end, which both funnel through ParsePattern/PatternToString.
func TestBooleanSingleQuoteNoPanic29896(t *testing.T) {
	require.NotPanics(t, func() { _, _ = ParsePatternInBooleanMode(`"`, "") })
	require.NotPanics(t, func() { _, _ = PatternToString(`"`, int64(tree.FULLTEXT_BOOLEAN)) })

	// a lone quote is an ordinary one-rune text token, not a phrase
	ps, err := ParsePatternInBooleanMode(`"`, "")
	require.NoError(t, err)
	require.Len(t, ps, 1)
	require.Equal(t, TEXT, ps[0].Operator)
	require.Equal(t, `"`, ps[0].Text)

	// a genuine but empty phrase is still a controlled error, never a panic
	for _, p := range []string{`""`, `"  "`} {
		_, err := ParsePatternInBooleanMode(p, "")
		require.Error(t, err, p)
		require.Contains(t, err.Error(), "phrase is empty string", p)
	}

	// a well-formed phrase still parses
	ps, err = ParsePatternInBooleanMode(`"ok"`, "")
	require.NoError(t, err)
	require.Len(t, ps, 1)
	require.Equal(t, PHRASE, ps[0].Operator)
}

func TestPatternNL(t *testing.T) {

	tests := []TestCase{
		{
			pattern: "Ma'trix Origin",
			expect:  "(* 0 0 ma*) (text 1 3 trix) (text 2 8 origin)",
		},
		{
			pattern: "Matrix Origin",
			expect:  "(text 0 0 matrix) (text 1 7 origin)",
		},
		{
			pattern: "读写汉字 学中文",
			expect:  "(text 0 0 读写汉) (text 1 3 写汉字) (text 2 13 学中文)",
		},
		{
			pattern: "读写",
			expect:  "(* 0 0 读写*)",
		},
		{
			pattern: "肥胖的原因都是因为摄入脂肪多导致的吗",
			expect:  "(text 0 0 肥胖的) (text 1 9 原因都) (text 2 18 是因为) (text 3 27 摄入脂) (text 4 36 肪多导) (text 5 45 致的吗)",
		},
		{
			pattern: "肥胖的原因都是因为摄入fat多导致的吗",
			expect:  "(text 0 0 肥胖的) (text 1 9 原因都) (text 2 18 是因为) (text 3 24 为摄入) (text 4 33 fat) (text 5 36 多导致) (text 6 42 致的吗)",
		},
	}

	for _, c := range tests {
		result, err := PatternToStringWithPosition(c.pattern, int64(tree.FULLTEXT_NL))
		require.Nil(t, err)
		assert.Equal(t, c.expect, result)
	}
}

func TestPatternQueryExpansion(t *testing.T) {

	tests := []TestCase{
		{
			pattern: "Matrix Origin",
			expect:  "(text 0 matrix) (text 1 origin)",
		},
		{
			pattern: "读写汉字 学中文",
			expect:  "(+ (text 0 读写汉字)) (- (text 1 学中文))",
		},
	}

	for _, c := range tests {
		_, err := PatternToString(c.pattern, int64(tree.FULLTEXT_QUERY_EXPANSION))
		require.NotNil(t, err)
	}
}

func TestPatternFail(t *testing.T) {

	tests := []TestCase{
		{
			pattern: "Matrix Origin( ",
		},
		{
			pattern: "(+Matrix Origin",
		},
		{
			pattern: "++Matrix -Origin",
		},
		{
			pattern: "Matrix ~~Origin",
		},
		{
			pattern: "Matrix +(<(+Origin -apple) >One)",
		},
		{
			pattern: "+Matrix --Origin",
		},
	}

	for _, c := range tests {
		_, err := PatternToString(c.pattern, int64(tree.FULLTEXT_BOOLEAN))
		require.NotNil(t, err)
	}
}

func TestPatternNLFail(t *testing.T) {

	tests := []TestCase{
		{
			pattern: "+[[[",
		},
		{
			pattern: "+''",
		},
	}

	for _, c := range tests {
		_, err := PatternToString(c.pattern, int64(tree.FULLTEXT_NL))
		require.NotNil(t, err)
	}
}

func TestFullTextScores(t *testing.T) {
	type document struct {
		id    int
		terms []uint8
	}
	docsNatural := []document{
		{0, []uint8{2, 2}},
		{1, []uint8{3, 0}},
		{11, []uint8{0, 3}},
		{12, []uint8{0, 4}},
	}
	docsDisjunction := []document{
		{0, []uint8{2, 0, 0, 0}},
		{1, []uint8{3, 0, 0, 0}},
		{10, []uint8{0, 2, 0, 0}},
		{11, []uint8{0, 3, 0, 0}},
		{12, []uint8{0, 4, 0, 0}},
		{20, []uint8{0, 0, 5, 0}},
		{21, []uint8{0, 0, 6, 0}},
		{22, []uint8{0, 0, 7, 0}},
		{23, []uint8{0, 0, 8, 0}},
		{30, []uint8{0, 0, 0, 1}},
		{31, []uint8{0, 0, 0, 2}},
		{32, []uint8{0, 0, 0, 3}},
		{33, []uint8{0, 0, 0, 4}},
	}
	docsRequired := []document{
		{0, []uint8{2, 2, 2, 2}},
		{1, []uint8{3, 0, 0, 0}},
		{11, []uint8{0, 3, 0, 0}},
		{12, []uint8{0, 4, 0, 0}},
		{21, []uint8{0, 0, 6, 0}},
		{22, []uint8{0, 0, 7, 0}},
		{23, []uint8{0, 0, 8, 0}},
		{31, []uint8{0, 0, 0, 2}},
		{32, []uint8{0, 0, 0, 3}},
		{33, []uint8{0, 0, 0, 4}},
	}
	docsExcluded := []document{
		{0, []uint8{2, 2, 0, 0}},
		{1, []uint8{3, 0, 0, 0}},
		{11, []uint8{0, 3, 0, 0}},
		{12, []uint8{0, 4, 0, 0}},
		{20, []uint8{0, 0, 5, 0}},
		{21, []uint8{0, 0, 6, 0}},
		{22, []uint8{0, 0, 7, 0}},
		{23, []uint8{0, 0, 8, 0}},
		{30, []uint8{0, 0, 0, 1}},
		{31, []uint8{0, 0, 0, 2}},
		{32, []uint8{0, 0, 0, 3}},
		{33, []uint8{0, 0, 0, 4}},
	}
	docsMissingRequired := []document{
		{0, []uint8{0, 2, 0, 0}},
		{1, []uint8{0, 3, 0, 0}},
		{11, []uint8{0, 0, 3, 0}},
		{12, []uint8{0, 0, 4, 0}},
	}
	docsGroup := []document{
		{0, []uint8{2, 2, 0, 0}},
		{1, []uint8{3, 0, 5, 0}},
		{11, []uint8{0, 3, 0, 0}},
		{12, []uint8{0, 4, 0, 0}},
		{20, []uint8{0, 0, 5, 0}},
		{21, []uint8{0, 0, 6, 0}},
		{22, []uint8{0, 0, 7, 0}},
		{23, []uint8{0, 0, 8, 0}},
	}
	docsRequiredGroup := []document{
		{0, []uint8{2, 2, 0}},
		{1, []uint8{3, 0, 5}},
		{11, []uint8{0, 3, 0}},
		{12, []uint8{0, 4, 0}},
		{20, []uint8{0, 0, 5}},
		{21, []uint8{0, 0, 6}},
		{22, []uint8{0, 0, 7}},
		{23, []uint8{0, 0, 8}},
	}
	docsStar := []document{
		{0, []uint8{2, 2, 0, 0}},
		{1, []uint8{3, 0, 5, 0}},
	}
	docsPhrase := []document{
		{0, []uint8{2, 2, 2, 2}},
		{1, []uint8{3, 2, 0, 0}},
		{10, []uint8{0, 2, 0, 0}},
		{11, []uint8{0, 3, 0, 0}},
		{12, []uint8{0, 4, 0, 0}},
		{20, []uint8{0, 0, 5, 0}},
		{21, []uint8{0, 0, 6, 0}},
		{22, []uint8{0, 0, 7, 0}},
		{23, []uint8{0, 0, 8, 0}},
		{30, []uint8{0, 0, 0, 1}},
		{31, []uint8{0, 0, 0, 2}},
		{32, []uint8{0, 0, 0, 3}},
		{33, []uint8{0, 0, 0, 4}},
	}

	for _, tc := range []struct {
		name, pattern string
		mode          int64
		docs          []document
		counts        []int64
		matches       []int
	}{
		{"natural", "apple banana", int64(tree.FULLTEXT_NL), docsNatural, []int64{2, 3}, []int{0, 1, 11, 12}},
		{"anyTerm", "apple banana", int64(tree.FULLTEXT_BOOLEAN), docsNatural, []int64{2, 3}, []int{0, 1, 11, 12}},
		{"excludeOrange", "+apple -orange", int64(tree.FULLTEXT_BOOLEAN), docsNatural, []int64{2, 3}, []int{1}},
		{"PlusOr", "+apple banana", int64(tree.FULLTEXT_BOOLEAN), docsNatural, []int64{2, 3}, []int{0, 1}},
		{"Minus", "+apple -banana", int64(tree.FULLTEXT_BOOLEAN), docsNatural, []int64{2, 3}, []int{1}},
		{"penalty", "+apple ~banana", int64(tree.FULLTEXT_BOOLEAN), docsNatural, []int64{2, 3}, []int{0, 1}},
		{"disjunction", "we aRe so Happy", int64(tree.FULLTEXT_BOOLEAN), docsDisjunction, []int64{2, 3, 4, 4}, []int{0, 1, 10, 11, 12, 20, 21, 22, 23, 30, 31, 32, 33}},
		// Required terms are joined in SQL. Slot zero counts hits of that join.
		{"required", "+we +aRe +so +Happy", int64(tree.FULLTEXT_BOOLEAN), docsRequired, []int64{2, 3, 3, 3}, []int{0, 1}},
		{"excluded", "+we -aRe -so -Happy", int64(tree.FULLTEXT_BOOLEAN), docsExcluded, []int64{2, 3, 4, 4}, []int{1}},
		{"missingRequired", "we aRe so +Happy", int64(tree.FULLTEXT_BOOLEAN), docsMissingRequired, []int64{0, 2, 2, 0}, []int{}},
		{"Group", "+we +(<are >so)", int64(tree.FULLTEXT_BOOLEAN), docsGroup, []int64{2, 3, 6, 0}, []int{0, 1}},
		{"requiredGroup", "+we +also ~(<are >so)", int64(tree.FULLTEXT_BOOLEAN), docsRequiredGroup, []int64{2, 3, 6}, []int{0, 1}},
		{"weightedGroup", "+we ~(<are >so)", int64(tree.FULLTEXT_BOOLEAN), docsRequiredGroup, []int64{2, 3, 6}, []int{0, 1}},
		{"Star", "apple*", int64(tree.FULLTEXT_BOOLEAN), docsStar, []int64{2, 0, 0, 0}, []int{0, 1}},
		{"Phrase", "\"we aRe so Happy\"", int64(tree.FULLTEXT_BOOLEAN), docsPhrase, []int64{2, 5, 5, 5}, []int{0}},
	} {
		for _, algo := range []struct {
			name  string
			value FullTextScoreAlgo
		}{{"tfidf", ALGO_TFIDF}, {"bm25", ALGO_BM25}} {
			t.Run(algo.name+"/"+tc.name, func(t *testing.T) {
				s, err := NewSearchAccum("src", "index", tc.pattern, tc.mode, "", algo.value)
				require.NoError(t, err)
				sql, err := PatternToSql(s.Pattern, tc.mode, "idxtbl", "", algo.value)
				require.NoError(t, err)
				require.NotEmpty(t, sql)
				s.Nrow = 100
				s.AvgDocLen = 20
				var matched []int
				for _, doc := range tc.docs {
					score, err := s.Eval(doc.terms, 15, tc.counts)
					require.NoError(t, err)
					if len(score) == 0 {
						continue
					}
					require.Len(t, score, 1)
					require.False(t, math.IsNaN(float64(score[0])) || math.IsInf(float64(score[0]), 0), "document %d: %v", doc.id, score)
					matched = append(matched, doc.id)
				}
				require.ElementsMatch(t, tc.matches, matched)
			})
		}
	}
}

func TestRankingWithDocumentLength(t *testing.T) {
	// N/df = 10, so the squared inverse document frequency is one.
	for _, tc := range []struct {
		name   string
		algo   FullTextScoreAlgo
		avg    float64
		length int64
		want   float64
	}{
		{"tfidf", ALGO_TFIDF, 20, 10, 2},
		{"short", ALGO_BM25, 20, 10, 5.0 / 2.9375},
		{"average", ALGO_BM25, 20, 20, 5.0 / 3.5},
		{"long", ALGO_BM25, 20, 40, 5.0 / 4.625},
		{"missing average", ALGO_BM25, 0, 10, 2},
		{"missing lengths", ALGO_BM25, 0, 0, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := NewSearchAccum("src", "index", "apple", int64(tree.FULLTEXT_BOOLEAN), "", tc.algo)
			require.NoError(t, err)
			s.Nrow = 100
			s.AvgDocLen = tc.avg
			result, err := s.Eval([]uint8{2}, tc.length, []int64{10})
			require.NoError(t, err)
			require.Len(t, result, 1)
			require.InDelta(t, tc.want, result[0], 1e-6)
		})
	}
}

func TestFullTextCombine(t *testing.T) {
	p := &Pattern{}

	s1 := []float32{1}
	s2 := []float32{2}

	result, err := p.Combine(nil, nil, nil, s1, s2)
	require.Nil(t, err)

	assert.Equal(t, result[0], float32(2))
}
