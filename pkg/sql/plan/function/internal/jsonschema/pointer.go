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

package jsonschema

import (
	"strconv"
	"strings"
	"unicode/utf8"
)

const hexDigits = "0123456789ABCDEF"

// appendPointerToken encodes one RFC 6901 JSON Pointer reference token using
// URI fragment percent-encoding matching RapidJSON StringifyUriFragment /
// MySQL 8.0.45 (verified against Phase 0 probes: empty key -> "#/", ~ -> ~0,
// / -> ~1, % -> %25, space -> %20, UTF-8 bytes -> uppercase %XX).
func appendPointerToken(dst []byte, token []byte) []byte {
	dst = append(dst, '/')
	for _, b := range token {
		switch b {
		case '~':
			dst = append(dst, '~', '0')
		case '/':
			dst = append(dst, '~', '1')
		default:
			if isURIFragmentSafe(b) {
				dst = append(dst, b)
			} else {
				dst = append(dst, '%', hexDigits[b>>4], hexDigits[b&0x0f])
			}
		}
	}
	return dst
}

// isURIFragmentSafe matches RFC 6901 section 6 / RapidJSON Pointer::Stringify
// URI fragment unescaped character table: unreserved + sub-delims + ":" + "@"
// (excluding "/" and "~" which are handled via JSON Pointer escaping above, and
// excluding "%" which must always be percent-encoded as "%25").
func isURIFragmentSafe(b byte) bool {
	if (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') {
		return true
	}
	switch b {
	case '-', '.', '_', '!', '$', '&', '\'', '(', ')', '*', '+', ',', ';', '=', ':', '@', '?':
		return true
	default:
		return false
	}
}

func pointerChildString(parent string, token []byte) string {
	buf := make([]byte, 0, len(parent)+1+len(token)+8)
	buf = append(buf, parent...)
	buf = appendPointerToken(buf, token)
	return string(buf)
}

func pointerChildIndex(parent string, index int) string {
	var numBuf [24]byte
	return pointerChildString(parent, strconv.AppendInt(numBuf[:0], int64(index), 10))
}

func buildDocPointer(tokens [][]byte) string {
	if len(tokens) == 0 {
		return "#"
	}
	total := 1
	for _, t := range tokens {
		total += 1 + len(t)
	}
	buf := make([]byte, 0, total+16)
	buf = append(buf, '#')
	for _, t := range tokens {
		buf = appendPointerToken(buf, t)
	}
	return string(buf)
}

// canonicalInternalPointer builds an internal canonical key for indexing nodes
// inside ref.go (not percent-encoded, only ~0/~1 escaped) matching the decoded
// token sequence.
func internalPointerChild(parent string, token []byte) string {
	var b strings.Builder
	b.Grow(len(parent) + 1 + len(token))
	b.WriteString(parent)
	b.WriteByte('/')
	for _, c := range token {
		switch c {
		case '~':
			b.WriteString("~0")
		case '/':
			b.WriteString("~1")
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

func internalPointerChildIndex(parent string, index int) string {
	var numBuf [24]byte
	return internalPointerChild(parent, strconv.AppendInt(numBuf[:0], int64(index), 10))
}

func strictPercentDecode(value string) (string, error) {
	var out strings.Builder
	out.Grow(len(value))
	for i := 0; i < len(value); i++ {
		if value[i] != '%' {
			out.WriteByte(value[i])
			continue
		}
		if i+2 >= len(value) {
			return "", errRefSyntax
		}
		hi, ok1 := unhex(value[i+1])
		lo, ok2 := unhex(value[i+2])
		if !ok1 || !ok2 {
			return "", errRefSyntax
		}
		out.WriteByte((hi << 4) | lo)
		i += 2
	}
	decoded := out.String()
	if !utf8.ValidString(decoded) {
		return "", errRefSyntax
	}
	return decoded, nil
}

func unhex(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

func decodePointerToken(token string) (string, error) {
	if !strings.ContainsRune(token, '~') {
		return token, nil
	}
	var b strings.Builder
	b.Grow(len(token))
	for i := 0; i < len(token); i++ {
		if token[i] != '~' {
			b.WriteByte(token[i])
			continue
		}
		if i+1 >= len(token) || (token[i+1] != '0' && token[i+1] != '1') {
			return "", errRefSyntax
		}
		if token[i+1] == '0' {
			b.WriteByte('~')
		} else {
			b.WriteByte('/')
		}
		i++
	}
	return b.String(), nil
}

func validPointerArrayIndex(value string) bool {
	if value == "0" {
		return true
	}
	if value == "" || value[0] < '1' || value[0] > '9' {
		return false
	}
	for i := 1; i < len(value); i++ {
		if value[i] < '0' || value[i] > '9' {
			return false
		}
	}
	return true
}
