// Copyright 2024 Matrix Origin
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

package tokenizer

import (
	"slices"
	"strings"
	"testing"
)

func collectJieba(tknz *JiebaTokenizer, input string) []Token {
	out := make([]Token, 0, 16)
	for tk, err := range tknz.Tokenize([]byte(input)) {
		if err != nil {
			return nil
		}
		out = append(out, tk)
	}
	return out
}

func tokenString(tk Token) string {
	return string(tk.TokenBytes[1 : tk.TokenBytes[0]+1])
}

func checkJieba(t *testing.T, useHmm bool, input string, want []string) {
	t.Helper()
	tknz, err := NewJiebaTokenizer(useHmm)
	if err != nil {
		t.Fatalf("NewJiebaTokenizer: %v", err)
	}
	defer tknz.Free()

	got := collectJieba(tknz, input)
	if len(got) != len(want) {
		gotStrs := make([]string, len(got))
		for i, tk := range got {
			gotStrs[i] = tokenString(tk)
		}
		t.Fatalf("Tokenize(%q, hmm=%v) length = %d (%v), want %d (%v)",
			input, useHmm, len(got), gotStrs, len(want), want)
	}
	for i, tk := range got {
		if tokenString(tk) != want[i] {
			t.Errorf("Tokenize(%q, hmm=%v)[%d] = %q, want %q",
				input, useHmm, i, tokenString(tk), want[i])
		}
		if tk.TokenPos != int32(i) {
			t.Errorf("Tokenize(%q, hmm=%v)[%d] TokenPos = %d, want %d",
				input, useHmm, i, tk.TokenPos, i)
		}
	}
}

func TestJiebaTokenizerCJK(t *testing.T) {
	checkJieba(t, true, "我来到北京清华大学",
		[]string{"我", "来到", "北京", "清华大学"})

	checkJieba(t, true, "小明硕士毕业于中国科学院计算所",
		[]string{"小明", "硕士", "毕业", "于", "中国科学院", "计算所"})

	checkJieba(t, false, "小明硕士毕业于中国科学院计算所",
		[]string{"小", "明", "硕士", "毕业", "于", "中国科学院", "计算所"})
}

func TestJiebaTokenizerHMMDifference(t *testing.T) {
	// "杭研" is not in the default dictionary; HMM new-word discovery should
	// glue it together while pure dictionary mode keeps the chars separate.
	checkJieba(t, true, "他来到了网易杭研大厦",
		[]string{"他", "来到", "了", "网易", "杭研", "大厦"})
	checkJieba(t, false, "他来到了网易杭研大厦",
		[]string{"他", "来到", "了", "网易", "杭", "研", "大厦"})
}

func TestJiebaTokenizerLatinAndPunct(t *testing.T) {
	// ASCII punctuation and whitespace are dropped; Latin tokens are lowered.
	checkJieba(t, true, "hello, world!", []string{"hello", "world"})
	checkJieba(t, true, "I love 中国", []string{"i", "love", "中国"})
}

func TestJiebaTokenizerEmpty(t *testing.T) {
	tknz, err := NewJiebaTokenizer(true)
	if err != nil {
		t.Fatalf("NewJiebaTokenizer: %v", err)
	}
	defer tknz.Free()

	if got := collectJieba(tknz, ""); len(got) != 0 {
		t.Errorf("empty input produced %d tokens, want 0", len(got))
	}
}

func TestJiebaTokenizerBytePos(t *testing.T) {
	// BytePos must point at the start of the token within the original input.
	input := "我来到北京清华大学"
	tknz, err := NewJiebaTokenizer(true)
	if err != nil {
		t.Fatalf("NewJiebaTokenizer: %v", err)
	}
	defer tknz.Free()

	got := collectJieba(tknz, input)
	wantStarts := []int32{0, 3, 9, 15}
	if len(got) != len(wantStarts) {
		t.Fatalf("got %d tokens, want %d", len(got), len(wantStarts))
	}
	for i, tk := range got {
		if tk.BytePos != wantStarts[i] {
			t.Errorf("token[%d] BytePos = %d, want %d", i, tk.BytePos, wantStarts[i])
		}
		// Token text should be a prefix of input[BytePos:] (modulo lowercase).
		s := tokenString(tk)
		if int(tk.BytePos)+len(s) > len(input) {
			t.Errorf("token[%d] BytePos+len out of range", i)
			continue
		}
		if input[tk.BytePos:int(tk.BytePos)+len(s)] != s {
			t.Errorf("token[%d] %q does not match input slice %q",
				i, s, input[tk.BytePos:int(tk.BytePos)+len(s)])
		}
	}
}

func TestJiebaTokenizerImplementsInterface(t *testing.T) {
	var _ Tokenizer = (*JiebaTokenizer)(nil)
}

func TestSharedJiebaTokenizerSeparatesByHmm(t *testing.T) {
	hmm, err := SharedJiebaTokenizer(true)
	if err != nil {
		t.Fatalf("SharedJiebaTokenizer(true): %v", err)
	}
	noHmm, err := SharedJiebaTokenizer(false)
	if err != nil {
		t.Fatalf("SharedJiebaTokenizer(false): %v", err)
	}
	if hmm == noHmm {
		t.Fatalf("SharedJiebaTokenizer(true) and (false) returned the same instance")
	}
	if !hmm.useHmm || noHmm.useHmm {
		t.Fatalf("useHmm flags wrong: hmm=%v noHmm=%v", hmm.useHmm, noHmm.useHmm)
	}
	// "网易杭研大厦" — "杭研" is not in the dictionary; HMM glues it together,
	// dictionary-only mode keeps the chars separate.
	in := "他来到了网易杭研大厦"
	hmmTokens := collectJieba(hmm, in)
	noHmmTokens := collectJieba(noHmm, in)
	if len(hmmTokens) >= len(noHmmTokens) {
		t.Errorf("HMM should produce fewer tokens than dictionary-only mode for %q (hmm=%d, noHmm=%d)",
			in, len(hmmTokens), len(noHmmTokens))
	}
	// Free is a no-op for shared instances; calling it must not invalidate
	// the singleton for other callers.
	hmm.Free()
	noHmm.Free()
	hmm2, err := SharedJiebaTokenizer(true)
	if err != nil {
		t.Fatalf("SharedJiebaTokenizer(true) after Free: %v", err)
	}
	if got := collectJieba(hmm2, in); len(got) != len(hmmTokens) {
		t.Errorf("shared HMM tokenizer broken after Free: got %d, want %d", len(got), len(hmmTokens))
	}
}

func TestJiebaTokenizerFreeIdempotent(t *testing.T) {
	tknz, err := NewJiebaTokenizer(true)
	if err != nil {
		t.Fatalf("NewJiebaTokenizer: %v", err)
	}
	tknz.Free()
	// Second Free must be a no-op.
	tknz.Free()
	// Tokenize after Free returns no tokens rather than panicking.
	if got := collectJieba(tknz, "我来到北京"); len(got) != 0 {
		t.Errorf("tokenize after Free produced %d tokens, want 0", len(got))
	}
}

func TestJiebaTokenizerLongLatinTruncated(t *testing.T) {
	// A 30-char latin word exceeds MAX_TOKEN_SIZE (23). The output token bytes
	// must be capped at MAX_TOKEN_SIZE.
	input := "abcdefghijklmnopqrstuvwxyzabcd"
	tknz, err := NewJiebaTokenizer(true)
	if err != nil {
		t.Fatalf("NewJiebaTokenizer: %v", err)
	}
	defer tknz.Free()

	got := collectJieba(tknz, input)
	if len(got) == 0 {
		t.Fatalf("expected at least one token for %q", input)
	}
	for i, tk := range got {
		if int(tk.TokenBytes[0]) > MAX_TOKEN_SIZE {
			t.Errorf("token[%d] length %d exceeds MAX_TOKEN_SIZE %d",
				i, tk.TokenBytes[0], MAX_TOKEN_SIZE)
		}
	}
}

func TestJiebaInvalidBytePreservesNeighbors(t *testing.T) {
	for _, hmm := range []bool{false, true} {
		tok, err := SharedJiebaTokenizer(hmm)
		if err != nil {
			t.Fatal(err)
		}
		for _, bad := range []string{"\xff", "\xe4\xb8", "\x80\xfe"} {
			const left, right = "中文分词", "测试数据"
			input := left + bad + right
			// The separator has the same byte length as the invalid span.
			want := collectJieba(tok, left+strings.Repeat(" ", len(bad))+right)
			got := collectJieba(tok, input)
			if len(want) < 2 || !slices.Equal(got, want) {
				t.Fatalf("hmm=%v input=%q: got %v, want %v", hmm, input, got, want)
			}
		}
		for _, s := range []string{"\xff中文分词\x80", "中文\ufffd分词", "中文分词测试数据"} {
			if got := collectJieba(tok, s); len(got) == 0 || got[0].BytePos != int32(strings.Index(s, "中")) {
				t.Fatalf("lost leading word in %q: %v", s, got)
			}
		}
	}
}

func TestJiebaMixedAndValidReplacementBytePos(t *testing.T) {
	type wantTok struct {
		word string
		pos  int32
	}
	assertTokenOffsets := func(t *testing.T, hmm bool, input string, wantPresent []wantTok) {
		t.Helper()
		tok, err := SharedJiebaTokenizer(hmm)
		if err != nil {
			t.Fatal(err)
		}
		got := collectJieba(tok, input)
		if len(got) == 0 {
			t.Fatalf("hmm=%v input=%q produced no tokens", hmm, input)
		}
		found := make(map[string]int32, len(got))
		for i, tk := range got {
			if tk.TokenPos != int32(i) {
				t.Fatalf("hmm=%v input=%q token[%d] TokenPos=%d, want %d", hmm, input, i, tk.TokenPos, i)
			}
			s := tokenString(tk)
			end := int(tk.BytePos) + len(s)
			if tk.BytePos < 0 || end > len(input) {
				t.Fatalf("hmm=%v input=%q token[%d] %q BytePos=%d out of range (len=%d)", hmm, input, i, s, tk.BytePos, len(input))
			}
			if !strings.EqualFold(input[tk.BytePos:end], s) {
				t.Fatalf("hmm=%v input=%q token[%d] %q does not match slice %q at BytePos=%d", hmm, input, i, s, input[tk.BytePos:end], tk.BytePos)
			}
			found[s] = tk.BytePos
		}
		for _, want := range wantPresent {
			pos, ok := found[want.word]
			if !ok {
				t.Fatalf("hmm=%v input=%q missing expected token %q in %v", hmm, input, want.word, got)
			}
			if pos != want.pos {
				t.Fatalf("hmm=%v input=%q token %q BytePos=%d, want %d", hmm, input, want.word, pos, want.pos)
			}
		}
	}

	for _, hmm := range []bool{false, true} {
		// Mixed ASCII, CJK, and invalid UTF-8 keep original byte offsets for query/phrase matching.
		assertTokenOffsets(t, hmm, "ABC中文\xff测试XYZ", []wantTok{
			{"abc", 0}, {"中文", 3}, {"测试", 10}, {"xyz", 16},
		})
		assertTokenOffsets(t, hmm, "\xffABC中文\x80测试123", []wantTok{
			{"abc", 1}, {"中文", 4}, {"测试", 11}, {"123", 17},
		})

		// Contiguous vs ASCII space vs full-width Unicode space offset accounting.
		assertTokenOffsets(t, hmm, "中文分词测试", []wantTok{
			{"中文", 0}, {"分词", 6}, {"测试", 12},
		})
		assertTokenOffsets(t, hmm, "中文分词 测试", []wantTok{
			{"中文", 0}, {"分词", 6}, {"测试", 13},
		})
		assertTokenOffsets(t, hmm, "中文分词\u3000测试", []wantTok{
			{"中文", 0}, {"分词", 6}, {"测试", 15},
		})

		// Valid U+FFFD (3 UTF-8 bytes) does not drop neighboring tokens or shift trailing offsets.
		assertTokenOffsets(t, hmm, "中文\ufffd分词", []wantTok{
			{"中文", 0}, {"分词", 9},
		})

		// Pure invalid UTF-8 bytes emit no tokens.
		tok, err := SharedJiebaTokenizer(hmm)
		if err != nil {
			t.Fatal(err)
		}
		if got := collectJieba(tok, "\xff\xfe\x80"); len(got) != 0 {
			t.Fatalf("hmm=%v pure invalid UTF-8 produced %v, want empty", hmm, got)
		}
	}
}
