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
	"iter"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/unicode"
)

const (
	MAX_TOKEN_SIZE = 23
)

type Token struct {
	TokenBytes [1 + MAX_TOKEN_SIZE]byte
	TokenPos   int32
	BytePos    int32
}

// Tokenizer yields a sequence of (Token, error) pairs. Implementations may
// report errors before any token is emitted (e.g. input validation), or
// mid-stream for tokenizers that can fail partway through the input. Callers
// must check err on each iteration and stop on the first non-nil err.
type Tokenizer interface {
	Tokenize(input []byte) iter.Seq2[Token, error]
}

// SimpleTokenizer holds no per-call state; concurrent Tokenize calls on the
// same instance are safe.
type SimpleTokenizer struct{ keepUnderscore bool }

// NewWordTokenizer keeps underscores within words for default FULLTEXT
// indexes. Explicit ngram indexes retain their existing boundaries.
func NewWordTokenizer() *SimpleTokenizer {
	return &SimpleTokenizer{keepUnderscore: true}
}

const simpleMaxInputSize = 1024 * 1024 * 1024

func NewSimpleTokenizer() *SimpleTokenizer {
	return &SimpleTokenizer{}
}

// simpleState carries the per-call tokenization state. Allocated once per
// Tokenize invocation and threaded through the handler chain.
func (st *simpleState) separator(r rune) bool {
	return !(st.keepUnderscore && r == '_') && IsNgramSeparator(r)
}

type simpleState struct {
	keepUnderscore bool
	input          []byte
	begin          int
	currTokenPos   int32
	done           bool
}

// IsNgramSeparator reports whether a rune breaks a document or query token.
func IsNgramSeparator(r rune) bool {
	if r < 128 {
		if r >= '0' && r <= '9' {
			return false
		} else if r >= 'A' && r <= 'Z' {
			return false
		} else if r >= 'a' && r <= 'z' {
			return false
		}
		return true
	}
	return unicode.IsPunct(r) || unicode.IsSpace(r)
}

// IsNgramLatin reports whether an ngram non-separator starts a Latin run.
func IsNgramLatin(r rune) bool {
	return r < 0x7FF
}

type handler func(st *simpleState, pos int, rune rune, yield func(Token, error) bool) handler

func beginToken(st *simpleState, pos int, rune rune, yield func(Token, error) bool) handler {
	if st.separator(rune) {
		st.begin = pos
		return breakerToken
	} else if IsNgramLatin(rune) {
		st.begin = pos
		return latinToken
	} else {
		st.begin = pos
		return cjkToken
	}
}

func breakerToken(st *simpleState, pos int, rune rune, yield func(Token, error) bool) handler {
	if st.separator(rune) {
		return breakerToken
	} else {
		// if the breaker is not a single byte we increase token count.
		if pos > st.begin+1 {
			st.currTokenPos += 1
		}
		if IsNgramLatin(rune) {
			st.begin = pos
			return latinToken
		} else {
			st.begin = pos
			return cjkToken
		}
	}
}

func latinToken(st *simpleState, pos int, rune rune, yield func(Token, error) bool) handler {
	if st.separator(rune) {
		outputLatin(st, pos, yield)
		st.begin = pos
		return breakerToken
	} else if IsNgramLatin(rune) {
		// noop
		return latinToken
	} else {
		outputLatin(st, pos, yield)
		st.begin = pos
		return cjkToken
	}
}

func cjkToken(st *simpleState, pos int, rune rune, yield func(Token, error) bool) handler {
	if st.separator(rune) {
		outputCJK(st, pos, yield)
		st.begin = pos
		return breakerToken
	} else if IsNgramLatin(rune) {
		outputCJK(st, pos, yield)
		st.begin = pos
		return latinToken
	} else {
		return cjkToken
	}
}

// truncateLatinToken preserves the stored-token boundary for a raw Latin run.
// For an oversized run, drop the rune touching the cap if it is multibyte,
// even if that rune ends exactly at the cap.
func truncateLatinToken(bs []byte) []byte {
	if len(bs) <= MAX_TOKEN_SIZE {
		return bs
	}
	if bs[MAX_TOKEN_SIZE-1] <= 127 {
		return bs[:MAX_TOKEN_SIZE]
	}
	n := 1
	for i := range 4 {
		if bs[MAX_TOKEN_SIZE-i-1] >= 192 {
			break
		}
		n++
	}
	return bs[:MAX_TOKEN_SIZE-n]
}

// NormalizeLatinToken returns the bytes stored for a Latin run. Cap the raw
// run first, then cap the lowercased bytes at a UTF-8 boundary, since lowercasing
// can expand a rune (for example, U+023A becomes U+2C65).
func NormalizeLatinToken(bs []byte) []byte {
	bs = truncateLatinToken(bs)
	return truncateUTF8([]byte(sqlcompat.ToLower(string(bs))), MAX_TOKEN_SIZE)
}

func outputLatin(st *simpleState, pos int, yield func(Token, error) bool) {
	bs := NormalizeLatinToken(st.input[st.begin:pos])
	token := Token{}
	token.TokenBytes[0] = byte(len(bs))
	copy(token.TokenBytes[1:], bs)
	token.TokenPos = st.currTokenPos
	token.BytePos = int32(st.begin)
	if !yield(token, nil) {
		st.done = true
		return
	}
	st.currTokenPos += 1
}

// outputCJK outputs the CJK token from st.begin to pos
// if token contains latin letter, we do not normalize like outputLatin
func outputCJK(st *simpleState, pos int, yield func(Token, error) bool) {
	ibuf := st.input[st.begin:pos]
	ia := 0
	_, ib := utf8.DecodeRune(ibuf)
	_, sz := utf8.DecodeRune(ibuf[ib:])
	ic := ib + sz
	_, sz = utf8.DecodeRune(ibuf[ic:])
	id := ic + sz

	for ia < id {
		token := Token{}
		token.TokenBytes[0] = byte(id - ia)
		copy(token.TokenBytes[1:], ibuf[ia:id])
		token.TokenPos = st.currTokenPos
		token.BytePos = int32(st.begin + ia)
		if !yield(token, nil) {
			st.done = true
			return
		}
		st.currTokenPos += 1
		ia = ib
		ib = ic
		ic = id
		_, sz = utf8.DecodeRune(ibuf[id:])
		id += sz
	}
}

func (t SimpleTokenizer) Tokenize(input []byte) iter.Seq2[Token, error] {
	return func(yield func(Token, error) bool) {
		if len(input) > simpleMaxInputSize {
			yield(Token{}, moerr.NewInternalErrorNoCtx("input too large"))
			return
		}
		if len(input) == 0 {
			return
		}

		st := &simpleState{input: input, keepUnderscore: t.keepUnderscore}
		h := handler(beginToken)

		for pos, rune := range string(input) {
			if st.done {
				return
			}

			h = h(st, pos, rune, yield)
			if h == nil {
				break
			}
		}

		// send a space to output last token
		if !st.done {
			h(st, len(input), ' ', yield)
		}
	}
}
