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

// encoding/json serves the default backend and json_std for everything but
// the Tokenizer. With the jsonv2 experiment, on by default from Go 1.27,
// encoding/json is encoding/json/v2 in its v1 mode; GOEXPERIMENT=nojsonv2
// builds the classic implementation.

//go:build !json_segmentio

package json

import (
	"bytes"
	"encoding/json"
	"io"
)

// Marshal returns the JSON encoding of v.
func Marshal(v any) ([]byte, error) {
	return json.Marshal(v)
}

// MarshalIndent is like Marshal but indents the output.
func MarshalIndent(v any, prefix, indent string) ([]byte, error) {
	return json.MarshalIndent(v, prefix, indent)
}

// Unmarshal parses the JSON text data into v.
func Unmarshal(data []byte, v any) error {
	return json.Unmarshal(data, v)
}

func unmarshalStrict(data []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errTrailingText
	}
	return nil
}

// Valid reports whether data is a valid JSON text.
func Valid(data []byte) bool {
	return json.Valid(data)
}

// Compact appends src to dst with insignificant white space removed.
func Compact(dst *bytes.Buffer, src []byte) error {
	return json.Compact(dst, src)
}

// Indent appends an indented form of src to dst.
func Indent(dst *bytes.Buffer, src []byte, prefix, indent string) error {
	return json.Indent(dst, src, prefix, indent)
}

// Encoder writes JSON values to an output stream, each followed by a newline.
type Encoder struct {
	e *json.Encoder
}

// NewEncoder returns an encoder writing to w.
func NewEncoder(w io.Writer) *Encoder {
	return &Encoder{e: json.NewEncoder(w)}
}

// Encode writes the JSON encoding of v.
func (e *Encoder) Encode(v any) error { return e.e.Encode(v) }

// SetIndent makes Encode indent its output as MarshalIndent does.
func (e *Encoder) SetIndent(prefix, indent string) { e.e.SetIndent(prefix, indent) }

// SetEscapeHTML sets whether <, > and & are escaped in strings; they are by
// default.
func (e *Encoder) SetEscapeHTML(on bool) { e.e.SetEscapeHTML(on) }

// Decoder reads JSON values from an input stream.
type Decoder struct {
	d *json.Decoder
}

// NewDecoder returns a decoder reading from r.
func NewDecoder(r io.Reader) *Decoder {
	return &Decoder{d: json.NewDecoder(r)}
}

// UseNumber makes Decode store numbers in an interface value as Number.
func (d *Decoder) UseNumber() { d.d.UseNumber() }

// DisallowUnknownFields makes Decode reject object keys the destination
// struct has no field for.
func (d *Decoder) DisallowUnknownFields() { d.d.DisallowUnknownFields() }

// Buffered returns the data read from the input but not yet decoded.
func (d *Decoder) Buffered() io.Reader { return d.d.Buffered() }

// InputOffset returns the input offset after the last value or token read.
func (d *Decoder) InputOffset() int64 { return d.d.InputOffset() }

// Decode reads the next JSON value into v.
func (d *Decoder) Decode(v any) error { return d.d.Decode(v) }

// Token returns the next token; see encoding/json's Decoder.Token.
func (d *Decoder) Token() (Token, error) { return d.d.Token() }

// More reports whether the current array or object has another element.
func (d *Decoder) More() bool { return d.d.More() }
