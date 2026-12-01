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

package sqlcompat

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/unicode"
)

// QuoteGoString formats a Go string literal with the 4.2 Unicode print rules.
// JSON_QUOTE consumes this literal, including the release's escape errors.
func QuoteGoString(value string) string {
	var quoted strings.Builder
	quoted.Grow(len(value) + 2)
	quoted.WriteByte('"')
	var escape [12]byte // Two quotes and at most \UXXXXXXXX.
	start := 0
	for i := 0; i < len(value); {
		r, width := rune(value[i]), 1
		if r >= utf8.RuneSelf {
			r, width = utf8.DecodeRuneInString(value[i:])
		}
		end := i + width
		if r == '"' || r == '\\' || (r == utf8.RuneError && width == 1) || !unicode.IsPrint(r) {
			quoted.WriteString(value[start:i])
			escaped := strconv.AppendQuoteToASCII(escape[:0], value[i:end])
			quoted.Write(escaped[1 : len(escaped)-1])
			start = end
		}
		i = end
	}
	quoted.WriteString(value[start:])
	quoted.WriteByte('"')
	return quoted.String()
}
