// Copyright 2022 Matrix Origin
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

// Package json is the only package in MatrixOne that parses or writes JSON
// text; every other package goes through it.
//
// The parser is a backend chosen at build time:
//
//	(default)       encoding/json, which Go builds on encoding/json/v2, with a
//	                jsontext Tokenizer; needs encoding/json/v2, so a build with
//	                GOEXPERIMENT=nojsonv2 must use json_std
//	json_std        encoding/json with a Tokenizer on Decoder.Token
//	json_segmentio  github.com/segmentio/encoding/json
//
// A backend defines Backend, Marshal, MarshalIndent, Unmarshal,
// unmarshalStrict, Valid, Compact, Indent, the Decoder, Encoder and
// Tokenizer types with the methods documented on them, and their
// constructors. To try another parser, add a backend under its own build tag
// and run the package's tests, which check the contract every backend must
// keep, and its benchmarks with that tag. Nothing outside this package
// changes.
//
// A Tokenizer reads one JSON text a token at a time. Next moves to the next
// value or delimiter [ ] { }; commas and colons are consumed and checked.
// Delim, Kind, IsKey, Depth, Bool, String and Raw describe the token; String
// unescapes a string and replaces each byte of invalid UTF-8 with U+FFFD, as
// encoding/json does. Remaining is the number of input bytes after the token.
// Err is what stopped Next: nil at the end of the text, io.ErrUnexpectedEOF
// when the text ends inside its value, or another error for invalid text.
// Any invalid text is an error, at the latest when Next would return false at
// the end of the text.
//
// This file holds the parts that do not depend on the backend. It must not
// import other MatrixOne packages: everything, including moerr, depends on
// this package.
package json

import (
	"bytes"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/itchyny/gojq"
	"github.com/tidwall/pretty"
)

// These types are shared by every Go JSON library, so they are the vocabulary
// of the API whatever the backend.
type (
	RawMessage            = json.RawMessage
	Number                = json.Number
	Delim                 = json.Delim
	Token                 = json.Token
	Marshaler             = json.Marshaler
	Unmarshaler           = json.Unmarshaler
	SyntaxError           = json.SyntaxError
	UnmarshalTypeError    = json.UnmarshalTypeError
	InvalidUnmarshalError = json.InvalidUnmarshalError
)

// jsonError is the package's error type: this package cannot use moerr,
// which depends on it, and its errors are constants that errors.Is matches.
type jsonError string

func (e jsonError) Error() string { return string(e) }

// MaxDepth is the deepest nesting of arrays and objects a JSON text may have,
// as in encoding/json. Valid, Unmarshal, UnmarshalStrict and Decoder reject
// deeper text without recursing into it, so hostile input cannot exhaust the
// stack.
const MaxDepth = 10000

// ErrTokenSequence is the Tokenizer's error for a token after the top-level
// value; the json_segmentio Tokenizer also returns it for other tokens out of
// order (a missing comma or colon, a mismatched bracket), where the others
// return their parser's syntax error. Truncated text is io.ErrUnexpectedEOF.
const ErrTokenSequence = jsonError("json: invalid token sequence")

// Kind is the kind of a Tokenizer's current token.
type Kind uint8

const (
	KindInvalid Kind = iota
	KindNull
	KindBool
	KindNum
	KindString
	// KindArray and KindObject are the kinds of '[' and '{'; ']' and '}' are
	// KindInvalid with Delim set.
	KindArray
	KindObject
)

// UnmarshalStrict is Unmarshal that rejects object keys v has no field for.
func UnmarshalStrict(data []byte, v any) error {
	return unmarshalStrict(data, v)
}

const errTrailingText = jsonError("json: invalid text after top-level value")

// UnquoteUnicodeString decodes a JSON string, rejecting malformed UTF-8 and
// unpaired UTF-16 escapes instead of replacing them with U+FFFD.
func UnquoteUnicodeString(text string) (string, error) {
	const invalidString = jsonError("json: invalid Unicode string")
	if len(text) < 2 || text[0] != '"' || text[len(text)-1] != '"' || !utf8.ValidString(text) {
		return "", invalidString
	}
	var decoded string
	if err := Unmarshal([]byte(text), &decoded); err != nil {
		return "", err
	}
	// The backend already validated escape syntax. Check the source only
	// when a replacement character could have come from an unpaired escape.
	if !strings.ContainsRune(decoded, utf8.RuneError) {
		return decoded, nil
	}
	for i := 1; i < len(text)-1; i++ {
		if text[i] != '\\' {
			continue
		}
		i++
		if text[i] != 'u' {
			continue
		}
		unit, _ := strconv.ParseUint(text[i+1:i+5], 16, 16)
		i += 4
		switch {
		case unit >= 0xd800 && unit <= 0xdbff:
			if i+6 >= len(text)-1 || text[i+1:i+3] != "\\u" {
				return "", invalidString
			}
			low, _ := strconv.ParseUint(text[i+3:i+7], 16, 16)
			if low < 0xdc00 || low > 0xdfff {
				return "", invalidString
			}
			i += 6
		case unit >= 0xdc00 && unit <= 0xdfff:
			return "", invalidString
		}
	}
	return decoded, nil
}

// MustMarshal must marshal json
func MustMarshal(v any) []byte {
	d, err := Marshal(v)
	if err != nil {
		panic(err)
	}
	return d
}

// MustUnmarshal must unmarshal json
func MustUnmarshal(data []byte, v any) {
	if err := Unmarshal(data, v); err != nil {
		panic(err)
	}
}

// Pretty pretty json
func Pretty(v any) []byte {
	return pretty.Pretty(MustMarshal(v))
}

// ErrNotExist is returned by Get for a key the object does not have.
const ErrNotExist = jsonError("json: key does not exist")

// Value is one JSON value in its text form.
type Value struct {
	raw RawMessage
}

// Get returns the value of key in the JSON object data; of repeated keys, the
// last. The error is ErrNotExist when data is an object without key, or null,
// and a parse error when data is not valid JSON or not an object. It reads data
// with a Tokenizer and builds nothing but the value.
func Get(data []byte, key string) (Value, error) {
	tz := NewTokenizer(data)
	if !tz.Next() {
		return Value{}, tokenizerErr(tz)
	}
	switch {
	case tz.Kind() == KindNull:
		if tz.Next() || tz.Err() != nil {
			return Value{}, tokenizerErr(tz)
		}
		return Value{}, ErrNotExist
	case tz.Delim() != '{':
		return Value{}, errNotObject
	}
	// end is the input offset after the last token read.
	end := func() int { return len(data) - tz.Remaining() }
	var raw []byte
	for tz.Next() {
		if !tz.IsKey() || tz.Depth() != 1 {
			continue
		}
		match := string(tz.String()) == key
		start := end()
		if !tz.Next() {
			break
		}
		// The value starts after the colon following its key.
		for start < len(data) && (data[start] == ':' || data[start] == ' ' || data[start] == '\t' ||
			data[start] == '\n' || data[start] == '\r') {
			start++
		}
		if d := tz.Delim(); d == '{' || d == '[' {
			for tz.Next() && tz.Depth() > 1 {
			}
		}
		if match {
			raw = data[start:end()]
		}
	}
	if err := tz.Err(); err != nil {
		return Value{}, err
	}
	if raw == nil {
		return Value{}, ErrNotExist
	}
	return Value{raw: bytes.Clone(raw)}, nil
}

const errNotObject = jsonError("json: not an object")

// tokenizerErr is the error a Tokenizer stopped with, or the end of the text
// where a value was expected.
func tokenizerErr(tz *Tokenizer) error {
	if err := tz.Err(); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}

// Raw returns the value's JSON text.
func (v Value) Raw() string {
	return string(v.raw)
}

func (v Value) isString() bool {
	return len(v.raw) > 0 && v.raw[0] == '"'
}

// StrictString returns a string value; any other value is an error.
func (v Value) StrictString() (string, error) {
	if !v.isString() {
		return "", jsonError("json: value is not a string")
	}
	var s string
	err := Unmarshal(v.raw, &s)
	return s, err
}

// String returns a string value, or the JSON text of a number, boolean or
// null. An object or array is an error.
func (v Value) String() (string, error) {
	if v.isString() {
		return v.StrictString()
	}
	if len(v.raw) == 0 || v.raw[0] == '{' || v.raw[0] == '[' {
		return "", jsonError("json: value is not a scalar")
	}
	return string(v.raw), nil
}

// Int64 returns an integer value, or a string value holding an integer.
func (v Value) Int64() (int64, error) {
	s, err := v.String()
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(s, 10, 64)
}

// Visitor receives the values of a JSON text in document order from Walk.
// An error returned by a method stops the walk and is returned by Walk.
type Visitor interface {
	OnNull() error
	OnBool(b bool) error
	OnString(s string) error
	// OnNumber receives the number's text, so no precision is lost.
	OnNumber(n Number) error
	OnObjectBegin() error
	OnObjectKey(key string) error
	OnObjectEnd() error
	OnArrayBegin() error
	OnArrayEnd() error
}

const errInvalidText = jsonError("json: invalid JSON text")

// Walk passes the values of the JSON text data to v without building them.
// Invalid text is an error, and v sees nothing of it.
func Walk(data []byte, v Visitor) error {
	if !Valid(data) {
		return errInvalidText
	}
	t := NewTokenizer(data)
	for t.Next() {
		var err error
		switch t.Delim() {
		case '{':
			err = v.OnObjectBegin()
		case '}':
			err = v.OnObjectEnd()
		case '[':
			err = v.OnArrayBegin()
		case ']':
			err = v.OnArrayEnd()
		default:
			switch t.Kind() {
			case KindString:
				if t.IsKey() {
					err = v.OnObjectKey(string(t.String()))
				} else {
					err = v.OnString(string(t.String()))
				}
			case KindNum:
				err = v.OnNumber(Number(t.Raw()))
			case KindBool:
				err = v.OnBool(t.Bool())
			case KindNull:
				err = v.OnNull()
			}
		}
		if err != nil {
			return err
		}
	}
	return t.Err()
}

// RunJQOnString run jq on data.  If the result is a single value, return the value.
// otherwise, return the array of values.  The input data must be a valid json string.
func RunJQOnString(jq string, data string) (any, error) {
	var v any
	if data != "" {
		err := Unmarshal([]byte(data), &v)
		if err != nil {
			return nil, err
		}
	}
	return RunJQOnAny(jq, v)
}

// RunJQOnAny run jq on data.  If the result is a single value, return the value.
// otherwise, return the array of values.  The input data must be a value that
// is unmarshalled from a valid json string.
func RunJQOnAny(jq string, data any) (any, error) {
	if jq == "" {
		return data, nil
	}

	pq, err := gojq.Parse(jq)
	if err != nil {
		return nil, err
	}

	return RunJQ(pq, data)
}

// RunJQ run jq on data.  If the result is a single value, return the value.
// otherwise, return the array of values.
func RunJQ(jq *gojq.Query, data any) (any, error) {
	var res []any
	iter := jq.Run(data)
	for {
		v, ok := iter.Next()
		if !ok {
			break
		}

		if err, ok := v.(error); ok {
			return nil, err
		}

		res = append(res, v)
	}

	if len(res) == 0 {
		return nil, nil
	} else if len(res) == 1 {
		return res[0], nil
	} else {
		return res, nil
	}
}
