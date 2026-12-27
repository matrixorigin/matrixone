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

package function

import (
	"fmt"
	"regexp/syntax"
	"strings"
	"unicode"
)

// Unicode Alphabetic is general category L plus Nl and Other_Alphabetic.
const regexp2AlphabeticProperty = `\p{L}\p{Nl}\p{Other_Alphabetic}`

// regexpRE2SpaceClass is regexp2's ECMAScript POSIX space list: it includes
// NBSP and FEFF but excludes NEL. Use it only in patterns with Unicode POSIX classes.
const regexpRE2SpaceClass = `\x{9}-\x{D}\x{20}\x{A0}\x{1680}\x{2000}-\x{200A}\x{2028}-\x{2029}\x{202F}\x{205F}\x{3000}\x{FEFF}`

// regexpRE2NotSpaceClass is the exact complement over RE2's rune domain.
const regexpRE2NotSpaceClass = `\x{0}-\x{8}\x{E}-\x{1F}\x{21}-\x{9F}\x{A1}-\x{167F}\x{1681}-\x{1FFF}` +
	`\x{200B}-\x{2027}\x{202A}-\x{202E}\x{2030}-\x{205E}\x{2060}-\x{2FFF}` +
	`\x{3001}-\x{FEFE}\x{FF00}-\x{10FFFF}`

// regexpRE2AlphabeticProperty is Unicode Alphabetic expressed with the
// categories RE2 supports plus an explicit, fixed-size Other_Alphabetic table.
// The Unicode table contains 243 ranges, so this cannot grow with user input.
var regexpRE2AlphabeticProperty = buildRegexpRE2AlphabeticProperty()

// Form the complement of the whole union once. Complementing its
// individual categories would admit every rune.
var regexpRE2NotAlphabetic = func() string {
	expr, err := syntax.Parse(`[^`+regexpRE2AlphabeticProperty+`]`, syntax.Perl)
	if err != nil {
		panic(err) // The expression contains only the compiled Unicode tables.
	}
	var out strings.Builder
	appendRegexpRE2ClassRanges(&out, expr.Rune)
	return out.String()
}()

func buildRegexpRE2AlphabeticProperty() string {
	var out strings.Builder
	out.WriteString(`\p{L}\p{Nl}`)
	appendRegexpRE2UnicodeTable(&out, unicode.Properties["Other_Alphabetic"])
	return out.String()
}

func appendRegexpRE2UnicodeTable(out *strings.Builder, table *unicode.RangeTable) {
	if table == nil {
		return
	}
	appendRange := func(lo, hi, stride uint32) {
		if stride == 1 {
			fmt.Fprintf(out, `\x{%X}`, lo)
			if lo != hi {
				fmt.Fprintf(out, `-\x{%X}`, hi)
			}
			return
		}
		for value := lo; value <= hi; value += stride {
			fmt.Fprintf(out, `\x{%X}`, value)
		}
	}
	for _, r := range table.R16 {
		appendRange(uint32(r.Lo), uint32(r.Hi), uint32(r.Stride))
	}
	for _, r := range table.R32 {
		appendRange(r.Lo, r.Hi, r.Stride)
	}
}

// regexpPOSIXTokenEnd skips one complete POSIX token. The regexp2 class
// parser treats only [: as special here; [. and [= are ordinary members.
// A missing terminator consumes the rest of the malformed pattern, so
// repeated openers cannot cause quadratic rescanning.
func regexpPOSIXTokenEnd(pattern string, start int) (int, bool) {
	if start < 0 || start+3 >= len(pattern) || pattern[start] != '[' || pattern[start+1] != ':' {
		return start, false
	}
	if close := strings.Index(pattern[start+2:], ":]"); close >= 0 {
		return start + close + 4, true
	}
	return len(pattern), true
}

// RE2 supports categories and scripts. The Unicode binary properties
// registered only by regexp2 also occur inside character classes.
func regexpRequiresUnicodeProperty(escape string) bool {
	if len(escape) < 5 || (escape[1] != 'p' && escape[1] != 'P') || escape[2] != '{' {
		return false
	}
	end := strings.IndexByte(escape[3:], '}')
	return end > 0 && unicode.Properties[escape[3:3+end]] != nil
}

// The flag indicates an Alphabetic or Decimal_Number token. Mixed space
// classes inherit the SQL whitespace set only alongside one of these tokens.
func regexpPOSIXMember(token string) (string, bool) {
	switch token {
	case "[:alpha:]":
		return regexpRE2AlphabeticProperty, true
	case "[:^alpha:]":
		return regexpRE2NotAlphabetic, true
	case "[:digit:]":
		return `\p{Nd}`, true
	case "[:^digit:]":
		return `\P{Nd}`, true
	case "[:space:]":
		return regexpRE2SpaceClass, false
	case "[:^space:]":
		return regexpRE2NotSpaceClass, false
	default:
		return token, false
	}
}

// translateUnicodePOSIX rewrites class members on a text matcher cache miss.
// Leave escaped brackets, quoted literals, flags and property names intact.
func translateUnicodePOSIX(pattern string) (string, bool, error) {
	if !strings.Contains(pattern, "alpha:]") && !strings.Contains(pattern, "digit:]") {
		return pattern, false, nil
	}
	var out strings.Builder
	start := 0
	unicodeClass := false
	replace := func(lo, hi int, text string) error {
		if err := appendRegexpTranslatedPart(&out, pattern[start:lo]); err != nil {
			return err
		}
		start = hi
		return appendRegexpTranslatedPart(&out, text)
	}
	for i := 0; i < len(pattern); {
		switch pattern[i] {
		case '\\':
			if strings.HasPrefix(pattern[i:], `\Q`) {
				end := strings.Index(pattern[i+2:], `\E`)
				if end < 0 {
					i = len(pattern)
					continue
				}
				i += end + 4
				continue
			}
			i += regexpEscapeTokenLen(pattern, i)
		case '(':
			// RE2 spells the SQL quoted group header (?'name'...) as
			// (?P<name>...). Only change the delimiters of a complete name.
			if strings.HasPrefix(pattern[i:], "(?'") {
				name, _, found := strings.Cut(pattern[i+3:], "'")
				if found && !strings.Contains(name, ">") {
					end := i + len(name) + 4
					if err := replace(i, end, "(?P<"+name+">"); err != nil {
						return "", false, err
					}
					i = end
					continue
				}
			}
			i++
		case '[':
			end, closed := regexpCharClassEndWithStatus(pattern, i)
			if !closed {
				// Let RE2 diagnose the original malformed class.
				i = end
				continue
			}
			for j := i + 1; j < end-1; {
				if pattern[j] == '\\' {
					j += regexpEscapeTokenLen(pattern, j)
					continue
				}
				tokenEnd, ok := regexpPOSIXTokenEnd(pattern, j)
				if !ok {
					j++
					continue
				}
				token := pattern[j:tokenEnd]
				member, target := regexpPOSIXMember(token)
				unicodeClass = unicodeClass || target
				if member != token {
					if err := replace(j, tokenEnd, member); err != nil {
						return "", false, err
					}
					// A hyphen immediately after a POSIX token is literal. Do not
					// let the expanded ranges turn it into a range operator.
					if tokenEnd < end-2 && pattern[tokenEnd] == '-' {
						if err := replace(tokenEnd, tokenEnd+1, `\-`); err != nil {
							return "", false, err
						}
						tokenEnd++
					}
				}
				j = tokenEnd
			}
			i = end
		default:
			i++
		}
	}
	if !unicodeClass {
		return pattern, false, nil
	}
	if err := appendRegexpTranslatedPart(&out, pattern[start:]); err != nil {
		return "", false, err
	}
	return out.String(), true, nil
}
