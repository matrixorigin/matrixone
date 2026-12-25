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

package regexp

import "github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/regexpclass"

// LineMode changes multiline assertions only. Consuming instructions, text
// anchors, word boundaries and scoped flags keep the pinned Go semantics.
type LineMode uint8

const (
	UnixLines LineMode = iota
	WideTextLines
)

// isWideTerminator reports MySQL's multiline line terminators beyond LF
// (CR, VT, FF, NEL U+0085, LS U+2028, PS U+2029). Native LF stays
// special-cased in lazyFlag.match so CRLF remains one atomic break.
func (mode LineMode) isWideTerminator(r rune) bool {
	if mode != WideTextLines {
		return false
	}
	return r == '\r' || r == '\v' || r == '\f' || r == 0x85 || r == 0x2028 || r == 0x2029
}

// CompileWithLineMode compiles expr before publishing the immutable line policy.
func CompileWithLineMode(expr string, mode LineMode) (*Regexp, error) {
	re, err := Compile(expr)
	if err != nil {
		return nil, err
	}
	re.lineMode = mode
	if mode != UnixLines {
		re.lineMask = regexpclass.Classify(expr, regexpclass.DialectRE2).SuppressCRLFInterior()
	}
	return re, nil
}
