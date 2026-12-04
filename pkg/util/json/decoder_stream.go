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

// The json_segmentio backend's Decoder: segmentio's own has no Token or More.

//go:build json_segmentio

package json

import (
	"bytes"
	"io"
)

// segmentio parses recursively without a depth limit, so the backend checks
// a text's depth, without recursion, before parsing it.

const errTooDeep = jsonError("json: exceeded max depth")

// depthOK reports whether the first JSON value in b nests at most MaxDepth
// deep. It scans without recursion and stops at the value's end.
func depthOK(b []byte) bool {
	if len(b) <= MaxDepth {
		return true
	}
	i := 0
	for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\r' || b[i] == '\n') {
		i++
	}
	if i == len(b) || (b[i] != '[' && b[i] != '{') {
		return true
	}
	depth := 0
	for ; i < len(b); i++ {
		switch b[i] {
		case '"':
			for i++; i < len(b) && b[i] != '"'; i++ {
				if b[i] == '\\' {
					i++
				}
			}
		case '[', '{':
			depth++
			if depth > MaxDepth {
				return false
			}
		case ']', '}':
			depth--
			if depth == 0 {
				return true
			}
		}
	}
	return true
}

const errShort = jsonError("json: text ends inside a value")

// scanValue returns the length of the JSON value b starts with, b[0] not
// being white space. It follows strings and brackets without recursion and
// without checking the grammar, which whoever decodes the value does. The
// error is errShort when b ends before the value does, including a number or
// literal that ends b and so may continue, and errTooDeep past MaxDepth.
func scanValue(b []byte) (int, error) {
	depth := 0
	for i := 0; i < len(b); {
		switch c := b[i]; c {
		case '"':
			j := i + 1
			for j < len(b) && b[j] != '"' {
				if b[j] == '\\' {
					j++
				}
				j++
			}
			if j >= len(b) {
				return 0, errShort
			}
			i = j + 1
		case '[', '{':
			depth++
			if depth > MaxDepth {
				return 0, errTooDeep
			}
			i++
			continue
		case ']', '}':
			depth--
			i++
		case ' ', '\t', '\r', '\n', ',', ':':
			i++
			if depth == 0 {
				// Not a value: the decoder reports it.
				return i, nil
			}
			continue
		default:
			j := i + 1
			for j < len(b) && !isDelimiter(b[j]) {
				j++
			}
			if j == len(b) {
				return 0, errShort
			}
			i = j
		}
		if depth <= 0 {
			return i, nil
		}
	}
	return 0, errShort
}

func isDelimiter(c byte) bool {
	switch c {
	case ' ', '\t', '\r', '\n', ',', ':', '[', ']', '{', '}', '"':
		return true
	}
	return false
}

// Decoder reads JSON values from an input stream, as encoding/json's Decoder.
type Decoder struct {
	r    io.Reader
	buf  []byte // the unread input is buf[pos:]
	pos  int
	off  int64 // input offset of buf[0]
	rerr error // the reader's error, once it returned one

	useNumber, strict bool

	tokenState int
	tokenStack []int
}

// NewDecoder returns a decoder reading from r.
func NewDecoder(r io.Reader) *Decoder {
	return &Decoder{r: r}
}

// UseNumber makes Decode store numbers in an interface value as Number.
func (d *Decoder) UseNumber() { d.useNumber = true }

// DisallowUnknownFields makes Decode reject object keys the destination
// struct has no field for.
func (d *Decoder) DisallowUnknownFields() { d.strict = true }

// Buffered returns the data read from the input but not yet decoded.
func (d *Decoder) Buffered() io.Reader { return bytes.NewReader(d.buf[d.pos:]) }

// InputOffset returns the input offset after the last value or token read.
func (d *Decoder) InputOffset() int64 { return d.off + int64(d.pos) }

// fill reads more input. It returns false once the reader has failed.
func (d *Decoder) fill() bool {
	if d.rerr != nil {
		return false
	}
	if d.pos > 0 {
		n := copy(d.buf, d.buf[d.pos:])
		d.buf = d.buf[:n]
		d.off += int64(d.pos)
		d.pos = 0
	}
	const minRead = 4096
	if cap(d.buf)-len(d.buf) < minRead {
		buf := make([]byte, len(d.buf), max(2*cap(d.buf), 8*minRead))
		copy(buf, d.buf)
		d.buf = buf
	}
	n, err := d.r.Read(d.buf[len(d.buf):cap(d.buf)])
	d.buf = d.buf[:len(d.buf)+n]
	if err != nil {
		d.rerr = err
	}
	return true
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}

// peek skips white space and returns the next input byte.
func (d *Decoder) peek() (byte, error) {
	for {
		for d.pos < len(d.buf) {
			if c := d.buf[d.pos]; !isSpace(c) {
				return c, nil
			}
			d.pos++
		}
		if !d.fill() {
			return 0, d.rerr
		}
	}
}

// readValue returns the text of the next value, which whoever decodes it
// checks. It points into d.buf and is valid until the next read. A complete
// value is returned without reading on, so a stream is not blocked waiting
// for the next one; only a number or literal that ends the buffer needs the
// next byte, or the end of the input.
func (d *Decoder) readValue() ([]byte, error) {
	if _, err := d.peek(); err != nil {
		return nil, err
	}
	for {
		rem := d.buf[d.pos:]
		n, err := scanValue(rem)
		if err == nil {
			d.pos += n
			return rem[:n], nil
		}
		if err != errShort {
			return nil, err
		}
		if !d.fill() {
			if d.rerr != io.EOF {
				return nil, d.rerr
			}
			if c := rem[0]; c != '[' && c != '{' && c != '"' {
				d.pos += len(rem)
				return rem, nil
			}
			return nil, io.ErrUnexpectedEOF
		}
	}
}

// Decode reads the next JSON value into v.
func (d *Decoder) Decode(v any) error {
	if err := d.tokenPrepareForDecode(); err != nil {
		return err
	}
	if !d.tokenValueAllowed() {
		return jsonError("json: not at beginning of value")
	}
	raw, err := d.readValue()
	if err != nil {
		return err
	}
	if err = unmarshalFlags(raw, v, d.useNumber, d.strict); err != nil {
		return err
	}
	d.tokenValueEnd()
	return nil
}

// The token states follow encoding/json's Decoder.
const (
	tokenTopValue = iota
	tokenArrayStart
	tokenArrayValue
	tokenArrayComma
	tokenObjectStart
	tokenObjectKey
	tokenObjectColon
	tokenObjectValue
	tokenObjectComma
)

// tokenPrepareForDecode consumes the separator before a value Decode reads in
// the middle of a Token stream.
func (d *Decoder) tokenPrepareForDecode() error {
	switch d.tokenState {
	case tokenArrayComma:
		c, err := d.peek()
		if err != nil {
			return err
		}
		if c != ',' {
			return jsonError("json: expected comma after array element")
		}
		d.pos++
		d.tokenState = tokenArrayValue
	case tokenObjectColon:
		c, err := d.peek()
		if err != nil {
			return err
		}
		if c != ':' {
			return jsonError("json: expected colon after object key")
		}
		d.pos++
		d.tokenState = tokenObjectValue
	}
	return nil
}

func (d *Decoder) tokenValueAllowed() bool {
	switch d.tokenState {
	case tokenTopValue, tokenArrayStart, tokenArrayValue, tokenObjectValue:
		return true
	}
	return false
}

func (d *Decoder) tokenValueEnd() {
	switch d.tokenState {
	case tokenArrayStart, tokenArrayValue:
		d.tokenState = tokenArrayComma
	case tokenObjectValue:
		d.tokenState = tokenObjectComma
	}
}

func tokenError(c byte) error {
	return jsonError("json: invalid character " + string(rune(c)) + " in token stream")
}

// Token returns the next token: a Delim for [ ] { }, a bool, float64 (or
// Number after UseNumber), string or nil. Commas and colons are consumed and
// checked. At the end of the input it returns nil, io.EOF.
func (d *Decoder) Token() (Token, error) {
	for {
		c, err := d.peek()
		if err != nil {
			return nil, err
		}
		switch c {
		case '[':
			if !d.tokenValueAllowed() {
				return nil, tokenError(c)
			}
			d.pos++
			d.tokenStack = append(d.tokenStack, d.tokenState)
			d.tokenState = tokenArrayStart
			return Delim('['), nil
		case ']':
			if d.tokenState != tokenArrayStart && d.tokenState != tokenArrayComma {
				return nil, tokenError(c)
			}
			d.pos++
			d.tokenState = d.tokenStack[len(d.tokenStack)-1]
			d.tokenStack = d.tokenStack[:len(d.tokenStack)-1]
			d.tokenValueEnd()
			return Delim(']'), nil
		case '{':
			if !d.tokenValueAllowed() {
				return nil, tokenError(c)
			}
			d.pos++
			d.tokenStack = append(d.tokenStack, d.tokenState)
			d.tokenState = tokenObjectStart
			return Delim('{'), nil
		case '}':
			if d.tokenState != tokenObjectStart && d.tokenState != tokenObjectComma {
				return nil, tokenError(c)
			}
			d.pos++
			d.tokenState = d.tokenStack[len(d.tokenStack)-1]
			d.tokenStack = d.tokenStack[:len(d.tokenStack)-1]
			d.tokenValueEnd()
			return Delim('}'), nil
		case ':':
			if d.tokenState != tokenObjectColon {
				return nil, tokenError(c)
			}
			d.pos++
			d.tokenState = tokenObjectValue
		case ',':
			switch d.tokenState {
			case tokenArrayComma:
				d.pos++
				d.tokenState = tokenArrayValue
			case tokenObjectComma:
				d.pos++
				d.tokenState = tokenObjectKey
			default:
				return nil, tokenError(c)
			}
		case '"':
			if d.tokenState == tokenObjectStart || d.tokenState == tokenObjectKey {
				var key string
				d.tokenState = tokenTopValue
				if err := d.Decode(&key); err != nil {
					return nil, err
				}
				d.tokenState = tokenObjectColon
				return key, nil
			}
			fallthrough
		default:
			if !d.tokenValueAllowed() {
				return nil, tokenError(c)
			}
			var x any
			if err := d.Decode(&x); err != nil {
				return nil, err
			}
			return x, nil
		}
	}
}

// More reports whether the current array or object has another element.
func (d *Decoder) More() bool {
	c, err := d.peek()
	return err == nil && c != ']' && c != '}'
}
