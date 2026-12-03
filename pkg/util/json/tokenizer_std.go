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

// The Tokenizer of json_std, and of the default backend in a build without
// the jsonv2 experiment.

//go:build json_std || (!json_segmentio && !goexperiment.jsonv2)

package json

import (
	"bytes"
	"encoding/json"
	"io"
)

// Backend is the name of the compiled backend.
const Backend = "std"

// Tokenizer reads one JSON text a token at a time; see the default backend
// for the contract. This one is built on Decoder.Token, so it copies.
type Tokenizer struct {
	data  []byte
	d     *json.Decoder
	stack []byte // the open containers, '[' or '{'
	key   bool   // the next string in the current object is a key
	tok   Token
	delim byte
	kind  Kind
	isKey bool
	depth int
	raw   []byte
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
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	*t = Tokenizer{data: b, d: d, stack: t.stack[:0]}
}

func (t *Tokenizer) fail(err error) bool {
	t.err = err
	return false
}

// Next moves to the next token.
func (t *Tokenizer) Next() bool {
	if t.err != nil {
		return false
	}
	tok, err := t.d.Token()
	if err == io.EOF {
		if !t.done {
			return t.fail(io.ErrUnexpectedEOF)
		}
		return false
	}
	if err != nil {
		return t.fail(err)
	}
	if t.done {
		return t.fail(ErrTokenSequence)
	}
	t.tok, t.delim, t.kind, t.isKey, t.raw = tok, 0, KindInvalid, false, nil
	t.depth = len(t.stack)
	inObject := len(t.stack) > 0 && t.stack[len(t.stack)-1] == '{'
	switch v := tok.(type) {
	case Delim:
		t.delim = byte(v)
		switch v {
		case '{', '[':
			if v == '{' {
				t.kind = KindObject
			} else {
				t.kind = KindArray
			}
			t.stack = append(t.stack, byte(v))
			t.key = v == '{'
			return true
		default:
			t.stack = t.stack[:len(t.stack)-1]
			t.depth = len(t.stack)
		}
	case string:
		t.kind = KindString
		if inObject && t.key {
			t.isKey, t.key = true, false
			return true
		}
	case Number:
		t.kind, t.raw = KindNum, []byte(v)
	case bool:
		t.kind, t.raw = KindBool, []byte("false")
		if v {
			t.raw = []byte("true")
		}
	case nil:
		t.kind, t.raw = KindNull, []byte("null")
	}
	// A value, or a container's end, completed.
	if len(t.stack) == 0 {
		t.done = true
	} else if t.stack[len(t.stack)-1] == '{' {
		t.key = true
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
func (t *Tokenizer) Bool() bool { b, _ := t.tok.(bool); return b }

// String returns the unescaped value of a string token.
func (t *Tokenizer) String() []byte { s, _ := t.tok.(string); return []byte(s) }

// Raw returns the text of a number, true, false or null token.
func (t *Tokenizer) Raw() []byte { return t.raw }

// Err returns the error that stopped Next, or nil at the end of the input.
func (t *Tokenizer) Err() error { return t.err }

// Remaining returns the number of input bytes after the token.
func (t *Tokenizer) Remaining() int { return len(t.data) - int(t.d.InputOffset()) }
