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
			expect:  "(phrase (text 0 0 ma) (text 1 3 trix) (text 2 12 origin))",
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
			expect:  "(phrase (text 0 0 你好嗎) (text 1 11 hello) (text 2 17 world) (text 3 24 在一起) (text 4 35 happy) (* 5 42 再见*))",
		},
		// #29271 P2: a SHORT (< ngram) phrase that mixes scripts or contains a breaker must
		// still tokenize like the index -- a raw whole-string leaf ('a中', 'a-', '中。') never
		// matches the stored tokens ('a'@0, '中'@1; the hyphen/punctuation is a discarded
		// breaker). Each emitted token is classified short-Latin-exact (TEXT) / short-CJK-prefix
		// (STAR), matching the >= ngram path.
		{
			pattern: "\"a-\"",
			expect:  "(phrase (text 0 0 a))",
		},
		{
			pattern: "\"-a\"",
			expect:  "(phrase (text 0 1 a))",
		},
		{
			pattern: "\"a中\"",
			expect:  "(phrase (text 0 0 a) (* 1 1 中*))",
		},
		{
			pattern: "\"中a\"",
			expect:  "(phrase (* 0 0 中*) (text 1 3 a))",
		},
		{
			pattern: "\"中。\"",
			expect:  "(phrase (* 0 0 中*))",
		},
		// Single short tokens are unchanged: short Latin -> exact, short CJK -> prefix.
		{
			pattern: "\"a\"",
			expect:  "(phrase (text 0 0 a))",
		},
		{
			pattern: "\"中\"",
			expect:  "(phrase (* 0 0 中*))",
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

func TestFullTextCombine(t *testing.T) {
	p := &Pattern{}

	s1 := []float32{1}
	s2 := []float32{2}

	result, err := p.Combine(nil, nil, nil, s1, s2)
	require.Nil(t, err)

	assert.Equal(t, result[0], float32(2))
}

// #29271: a quoted BOOLEAN phrase on the ""/default/ngram parser must be decomposed by SimpleTokenizer
// -- the same tokenizer the index build uses -- not looked up as the raw whole string, which is never
// an indexed token. Covers the three reported shapes: a CJK phrase (stored as trigrams), a Latin run
// longer than MAX_TOKEN_SIZE=23 (stored truncated), and a hyphen/apostrophe phrase (SimpleTokenizer
// breaks on both). A short CJK tail stays a prefix STAR (苹果 is only ever a prefix of a stored
// trigram like 苹果甜); a short Latin word is stored whole so it matches exactly.
func TestBooleanPhraseDecomposesLikeIndex29271(t *testing.T) {
	tests := []TestCase{
		// CJK phrase: overlapping trigrams positioned as the index stored them.
		{pattern: `"苹果香蕉"`, expect: "(phrase (text 0 0 苹果香) (text 1 3 果香蕉))"},
		// short CJK phrase: prefix, so it reaches 苹果甜 in 红苹果甜.
		{pattern: `"苹果"`, expect: "(phrase (* 0 0 苹果*))"},
		// hyphen and apostrophe are breakers at index time, so the phrase splits on them too.
		{pattern: `"full-text search"`, expect: "(phrase (text 0 0 full) (text 1 5 text) (text 2 10 search))"},
		// a Latin run over 23 bytes is stored truncated to 23; the phrase looks up the same 23 bytes.
		{pattern: `"bbbbbbbbbbbbbbbbbbbbbbbbbb"`, expect: "(phrase (text 0 0 bbbbbbbbbbbbbbbbbbbbbbb))"},
		// a short Latin word is stored whole, so it stays an exact TEXT (not a prefix).
		{pattern: `"is not red"`, expect: "(phrase (text 0 0 is) (text 1 3 not) (text 2 7 red))"},
		// a whole short Latin phrase is matched exactly (not a prefix, which would false-match a
		// longer word since a single-word phrase has no positional anchor).
		{pattern: `"is"`, expect: "(phrase (text 0 0 is))"},
		{pattern: `"a"`, expect: "(phrase (text 0 0 a))"},
	}
	for _, c := range tests {
		result, err := PatternToStringWithPosition(c.pattern, int64(tree.FULLTEXT_BOOLEAN))
		require.Nil(t, err, c.pattern)
		assert.Equal(t, c.expect, result, c.pattern)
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

// A phrase whose body tokenizes to nothing (only breakers/punctuation) is rejected rather than
// looked up as the raw string, matching natural-language mode on the same input (#29271).
func TestBooleanPhraseRejectsEmptyTokenization29271(t *testing.T) {
	for _, p := range []string{`"---"`, `"-.-"`} {
		_, err := PatternToStringWithPosition(p, int64(tree.FULLTEXT_BOOLEAN))
		require.NotNil(t, err, p)
		require.Contains(t, err.Error(), "converted to empty pattern", p)
	}
}

// Validate accepts a STAR child in a PHRASE (SqlPhrase resolves it as a positional prefix_eq) but
// still rejects a compound child (#29271).
func TestPhraseValidateAllowsStarRejectsCompound29271(t *testing.T) {
	ok := &Pattern{Operator: PHRASE, Children: []*Pattern{
		{Operator: TEXT, Text: "abc"},
		{Operator: STAR, Text: "de*"},
	}}
	require.Nil(t, ok.Validate())

	bad := &Pattern{Operator: PHRASE, Children: []*Pattern{
		{Operator: PLUS, Children: []*Pattern{{Operator: TEXT, Text: "x"}}},
	}}
	err := bad.Validate()
	require.NotNil(t, err)
	require.Contains(t, err.Error(), "PHRASE can only have text or star Pattern")
}
