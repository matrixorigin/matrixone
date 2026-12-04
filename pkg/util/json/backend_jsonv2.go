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

// The default backend: encoding/json (backend_std.go), which Go builds on
// encoding/json/v2, and a jsontext Tokenizer. It does not test the jsonv2
// experiment's build tag, which goes away once v2 is permanent: a build with
// GOEXPERIMENT=nojsonv2, which has no jsontext, fails and must use json_std.

//go:build !json_std && !json_segmentio

package json

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"io"
	"unicode/utf8"
)

// Backend is the name of the compiled backend.
const Backend = "jsonv2"

var tokenizerOptions = []jsontext.Options{
	jsontext.AllowDuplicateNames(true),
	jsontext.AllowInvalidUTF8(true),
}

// Tokenizer reads one JSON text a token at a time; see json.go for the
// contract.
type Tokenizer struct {
	d     jsontext.Decoder
	buf   bytes.Buffer // wraps the input, which jsontext then reads in place
	data  []byte
	raw   []byte // the token's text, for a value
	delim byte
	kind  Kind
	isKey bool
	depth int
	done  bool
	err   error
}

// NewTokenizer returns a Tokenizer of the JSON text b.
func NewTokenizer(b []byte) *Tokenizer {
	t := &Tokenizer{}
	t.Reset(b)
	return t
}

// Reset makes t read b from its start.
func (t *Tokenizer) Reset(b []byte) {
	t.buf = *bytes.NewBuffer(b)
	t.d.Reset(&t.buf, tokenizerOptions...)
	t.data = b
	t.raw, t.delim, t.kind, t.isKey, t.depth, t.done, t.err = nil, 0, KindInvalid, false, 0, false, nil
}

func (t *Tokenizer) fail(err error) bool {
	if errors.Is(err, io.ErrUnexpectedEOF) {
		err = io.ErrUnexpectedEOF
	}
	t.err = err
	return false
}

// Next moves to the next token.
func (t *Tokenizer) Next() bool {
	if t.err != nil {
		return false
	}
	k := t.d.PeekKind()
	if k == 0 {
		// The end of the input, or an error the next read returns.
		_, err := t.d.ReadToken()
		if err == io.EOF {
			if !t.done {
				return t.fail(io.ErrUnexpectedEOF)
			}
			return false
		}
		return t.fail(err)
	}
	if t.done {
		return t.fail(ErrTokenSequence)
	}
	t.raw, t.delim, t.kind, t.isKey = nil, 0, KindInvalid, false
	t.depth = t.d.StackDepth()
	switch k {
	case '{', '[', '}', ']':
		if _, err := t.d.ReadToken(); err != nil {
			return t.fail(err)
		}
		t.delim = byte(k)
		switch k {
		case '{':
			t.kind = KindObject
		case '[':
			t.kind = KindArray
		default:
			t.depth = t.d.StackDepth()
		}
	default:
		if parent, n := t.d.StackIndex(t.depth); parent == '{' && n%2 == 0 {
			t.isKey = true
		}
		v, err := t.d.ReadValue()
		if err != nil {
			return t.fail(err)
		}
		t.raw = v
		switch k {
		case 'n':
			t.kind = KindNull
		case 't', 'f':
			t.kind = KindBool
		case '0':
			t.kind = KindNum
		case '"':
			t.kind = KindString
		}
	}
	if t.d.StackDepth() == 0 && t.kind != KindObject && t.kind != KindArray {
		t.done = true
	}
	return true
}

// Delim returns '[', ']', '{' or '}' when the token is one, else 0.
func (t *Tokenizer) Delim() byte { return t.delim }

// Kind returns the kind of the token; ']' and '}' are KindInvalid.
func (t *Tokenizer) Kind() Kind { return t.kind }

// IsKey reports whether the token is an object key.
func (t *Tokenizer) IsKey() bool { return t.isKey }

// Depth returns the number of containers open around the token.
func (t *Tokenizer) Depth() int { return t.depth }

// Bool returns the value of a boolean token.
func (t *Tokenizer) Bool() bool { return len(t.raw) > 0 && t.raw[0] == 't' }

// String returns the unescaped value of a string token, each byte of invalid
// UTF-8 replaced by U+FFFD as encoding/json does. It may point into the input.
func (t *Tokenizer) String() []byte {
	v := t.raw
	if len(v) < 2 {
		return nil
	}
	if v = v[1 : len(v)-1]; bytes.IndexByte(v, '\\') < 0 && utf8.Valid(v) {
		return v
	}
	s, _ := jsontext.AppendUnquote(nil, t.raw)
	if utf8.Valid(s) {
		return s
	}
	out := make([]byte, 0, len(s)+8)
	for len(s) > 0 {
		r, n := utf8.DecodeRune(s)
		if r == utf8.RuneError && n == 1 {
			out = utf8.AppendRune(out, utf8.RuneError)
		} else {
			out = append(out, s[:n]...)
		}
		s = s[n:]
	}
	return out
}

// Raw returns the text of a number, true, false or null token.
func (t *Tokenizer) Raw() []byte { return t.raw }

// Err returns the error that stopped Next, or nil at the end of the input.
func (t *Tokenizer) Err() error { return t.err }

// Remaining returns the number of input bytes after the token.
func (t *Tokenizer) Remaining() int { return len(t.data) - int(t.d.InputOffset()) }
