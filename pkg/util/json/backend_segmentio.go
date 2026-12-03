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

//go:build json_segmentio

package json

import (
	"bytes"
	"io"

	sjson "github.com/segmentio/encoding/json"
)

// Backend is the name of the compiled backend.
const Backend = "segmentio"

// Marshal returns the JSON encoding of v.
func Marshal(v any) ([]byte, error) {
	return sjson.Marshal(v)
}

// MarshalIndent is like Marshal but indents the output.
func MarshalIndent(v any, prefix, indent string) ([]byte, error) {
	return sjson.MarshalIndent(v, prefix, indent)
}

// segmentio parses recursively without a depth limit, so every entry point
// that parses checks depthOK first.

// Unmarshal parses the JSON text data into v.
func Unmarshal(data []byte, v any) error {
	if !depthOK(data) {
		return errTooDeep
	}
	return sjson.Unmarshal(data, v)
}

func unmarshalStrict(data []byte, v any) error {
	return unmarshalFlags(data, v, false, true)
}

// unmarshalFlags decodes data, a whole text, with Decoder's options.
func unmarshalFlags(data []byte, v any, useNumber, strict bool) error {
	if !depthOK(data) {
		return errTooDeep
	}
	var flags sjson.ParseFlags
	if useNumber {
		flags |= sjson.UseNumber
	}
	if strict {
		flags |= sjson.DisallowUnknownFields
	}
	rest, err := sjson.Parse(data, v, flags)
	if err != nil {
		return err
	}
	if len(rest) != 0 {
		return errTrailingText
	}
	return nil
}

// Valid reports whether data is a valid JSON text.
func Valid(data []byte) bool {
	return depthOK(data) && sjson.Valid(data)
}

// Compact appends src to dst with insignificant white space removed.
func Compact(dst *bytes.Buffer, src []byte) error {
	return sjson.Compact(dst, src)
}

// Indent appends an indented form of src to dst.
func Indent(dst *bytes.Buffer, src []byte, prefix, indent string) error {
	return sjson.Indent(dst, src, prefix, indent)
}

// Encoder writes JSON values to an output stream, each followed by a newline.
type Encoder struct {
	e *sjson.Encoder
}

// NewEncoder returns an encoder writing to w.
func NewEncoder(w io.Writer) *Encoder {
	return &Encoder{e: sjson.NewEncoder(w)}
}

// Encode writes the JSON encoding of v.
func (e *Encoder) Encode(v any) error { return e.e.Encode(v) }

// SetIndent makes Encode indent its output as MarshalIndent does.
func (e *Encoder) SetIndent(prefix, indent string) { e.e.SetIndent(prefix, indent) }

// SetEscapeHTML sets whether <, > and & are escaped in strings; they are by
// default.
func (e *Encoder) SetEscapeHTML(on bool) { e.e.SetEscapeHTML(on) }

// Tokenizer reads one JSON text a token at a time without copying it; see
// json.go for the contract.
type Tokenizer struct {
	t     sjson.Tokenizer
	stack []byte // the open containers, '[' or '{'
	state uint8
	delim byte
	kind  Kind
	isKey bool
	depth int
	err   error
	// valid is Valid of the text: segmentio's tokenizer does not check every
	// rule of the grammar, so a text it reads to the end is still an error
	// when it is invalid.
	valid bool
}

// The tokenizer states: what the next token may be.
const (
	tzValue      = iota // a value
	tzValueOrEnd        // a value or ']'
	tzKeyOrEnd          // a key or '}'
	tzKey               // a key
	tzColon             // ':'
	tzCommaOrEnd        // ',' or the container's end
	tzEnd               // the end of the input
)

// NewTokenizer returns a Tokenizer of the JSON text b.
func NewTokenizer(b []byte) *Tokenizer {
	t := &Tokenizer{}
	t.Reset(b)
	return t
}

// Reset makes t read b from its start.
func (t *Tokenizer) Reset(b []byte) {
	t.t.Reset(b)
	t.stack = t.stack[:0]
	t.state = tzValue
	t.delim, t.kind, t.isKey, t.depth, t.err = 0, KindInvalid, false, 0, nil
	t.valid = Valid(b)
}

func (t *Tokenizer) fail(err error) bool {
	t.err = err
	return false
}

func (t *Tokenizer) valueEnd() {
	if len(t.stack) == 0 {
		t.state = tzEnd
	} else {
		t.state = tzCommaOrEnd
	}
}

// Next moves to the next token. It returns false at the end of the input or
// on an error, which Err returns.
func (t *Tokenizer) Next() bool {
	if t.err != nil {
		return false
	}
	for {
		if !t.t.Next() {
			if err := t.t.Err; err != nil {
				if t.t.Remaining() == 0 && t.t.Delim == 0 && truncated(t.t.Value) {
					return t.fail(io.ErrUnexpectedEOF)
				}
				return t.fail(err)
			}
			if t.state != tzEnd {
				return t.fail(io.ErrUnexpectedEOF)
			}
			if !t.valid {
				return t.fail(errInvalidText)
			}
			return false
		}
		if t.state == tzEnd {
			return t.fail(ErrTokenSequence)
		}
		t.delim, t.kind, t.isKey = byte(t.t.Delim), KindInvalid, false
		switch t.delim {
		case ':':
			if t.state != tzColon {
				return t.fail(ErrTokenSequence)
			}
			t.state = tzValue
			continue
		case ',':
			if t.state != tzCommaOrEnd {
				return t.fail(ErrTokenSequence)
			}
			if t.stack[len(t.stack)-1] == '{' {
				t.state = tzKey
			} else {
				t.state = tzValue
			}
			continue
		case '}', ']':
			open := byte('{')
			if t.delim == ']' {
				open = '['
			}
			ok := t.state == tzCommaOrEnd ||
				(t.delim == '}' && t.state == tzKeyOrEnd) ||
				(t.delim == ']' && t.state == tzValueOrEnd)
			if !ok || len(t.stack) == 0 || t.stack[len(t.stack)-1] != open {
				return t.fail(ErrTokenSequence)
			}
			t.stack = t.stack[:len(t.stack)-1]
			t.depth = len(t.stack)
			t.valueEnd()
			return true
		case '{', '[':
			if t.state != tzValue && t.state != tzValueOrEnd {
				return t.fail(ErrTokenSequence)
			}
			t.depth = len(t.stack)
			t.stack = append(t.stack, t.delim)
			if t.delim == '{' {
				t.kind, t.state = KindObject, tzKeyOrEnd
			} else {
				t.kind, t.state = KindArray, tzValueOrEnd
			}
			return true
		}
		switch t.t.Kind().Class() {
		case sjson.Null:
			t.kind = KindNull
		case sjson.Bool:
			t.kind = KindBool
		case sjson.Num:
			t.kind = KindNum
		case sjson.String:
			t.kind = KindString
		default:
			return t.fail(ErrTokenSequence)
		}
		t.depth = len(t.stack)
		if t.state == tzKeyOrEnd || t.state == tzKey {
			if t.kind != KindString {
				return t.fail(ErrTokenSequence)
			}
			t.isKey, t.state = true, tzColon
			return true
		}
		if t.state != tzValue && t.state != tzValueOrEnd {
			return t.fail(ErrTokenSequence)
		}
		t.valueEnd()
		return true
	}
}

// truncated reports whether a token the input ended in could continue into a
// valid one.
func truncated(v []byte) bool {
	if len(v) == 0 {
		return true
	}
	switch v[0] {
	case '"':
		if len(v) < 2 || v[len(v)-1] != '"' {
			return true
		}
		// The closing quote is escaped after an odd number of backslashes.
		n := 0
		for i := len(v) - 2; i > 0 && v[i] == '\\'; i-- {
			n++
		}
		return n%2 == 1
	case 't', 'f', 'n':
		for _, word := range []string{"true", "false", "null"} {
			if len(v) < len(word) && word[:len(v)] == string(v) {
				return true
			}
		}
		return false
	}
	switch v[len(v)-1] {
	case '-', '+', '.', 'e', 'E':
		return true
	}
	return false
}

// Delim returns '[', ']', '{' or '}' when the token is one, else 0.
func (t *Tokenizer) Delim() byte { return t.delim }

// Kind returns the kind of the token; ']' and '}' are KindInvalid.
func (t *Tokenizer) Kind() Kind { return t.kind }

// IsKey reports whether the token is an object key.
func (t *Tokenizer) IsKey() bool { return t.isKey }

// Depth returns the number of containers open around the token: for '[' or
// '{' those around the container it opens, for ']' or '}' those left open.
func (t *Tokenizer) Depth() int { return t.depth }

// Bool returns the value of a boolean token.
func (t *Tokenizer) Bool() bool { return t.t.Bool() }

// String returns the unescaped value of a string token. It may point into the
// input.
func (t *Tokenizer) String() []byte { return t.t.String() }

// Raw returns the text of a number, true, false or null token.
func (t *Tokenizer) Raw() []byte { return t.t.Value }

// Err returns the error that stopped Next, or nil at the end of the input. A
// text that ends before its value does is io.ErrUnexpectedEOF.
func (t *Tokenizer) Err() error { return t.err }

// Remaining returns the number of input bytes after the token.
func (t *Tokenizer) Remaining() int { return t.t.Remaining() }
