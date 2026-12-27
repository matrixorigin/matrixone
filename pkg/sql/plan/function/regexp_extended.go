// Copyright 2021 - 2022 Matrix Origin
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
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dlclark/regexp2"
	"github.com/rivo/uniseg"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// Regexp2 works in rune coordinates. Generate position guards only where a
// cluster still contains multiple runes. Starting inside a cluster consumes
// the suffix up to its original boundary. The atomic group prevents a later
// assertion from backtracking into a partial cluster.
type regexpClusterPattern struct {
	subject string
	pattern string
}

func (c *regexpClusterPattern) expand(maxBytes int) (string, error) {
	if c.pattern != "" {
		return c.pattern, nil
	}
	if len(c.subject) > 64<<10 || !utf8.ValidString(c.subject) {
		return "", moerr.NewInvalidInputNoCtx(`regexp: \X requires valid UTF-8 input of at most 64 KiB`)
	}
	var b strings.Builder
	b.WriteString("(?>")
	clusters := uniseg.NewGraphemes(c.subject)
	pos := 0
	for clusters.Next() {
		end := pos + utf8.RuneCountInString(clusters.Str())
		for ; pos+1 < end; pos++ {
			fmt.Fprintf(&b, `(?<=\A(?s:.{%d}))(?s:.{%d})|`, pos, end-pos)
			if b.Len() > maxBytes {
				return "", regexp2PatternTooLargeErr(maxBytes)
			}
		}
		pos = end
	}
	b.WriteString("(?s:.))")
	c.pattern = b.String()
	return c.pattern, nil
}

// Each FindNextMatch has its own regexp2 deadline. Limit the whole scan too,
// including matches of zero width (FindNextMatch advances those by one rune).
func regexp2Visit(re *regexp2.Regexp, str string, start int, occurrence int64, visit func(*regexp2.Match) error) error {
	if len(str) > 1<<20 {
		return moerr.NewInvalidInputNoCtx("regexp: extended search input exceeds 1 MiB")
	}
	deadline := time.Now().Add(re.MatchTimeout)
	m, err := re.FindStringMatchStartingAt(str, start)
	for count := int64(1); m != nil && err == nil; count++ {
		if time.Now().After(deadline) {
			return moerr.NewInvalidInputNoCtx("regexp: extended search timed out")
		}
		if occurrence == 0 || occurrence == count {
			if err := visit(m); err != nil {
				return err
			}
			if occurrence != 0 {
				return nil
			}
		}
		m, err = re.FindNextMatch(m)
	}
	return err
}

func regexp2NthMatch(re *regexp2.Regexp, str string, start int, occurrence int64) (*regexp2.Match, error) {
	var found *regexp2.Match
	err := regexp2Visit(re, str, start, occurrence, func(m *regexp2.Match) error { found = m; return nil })
	return found, err
}

type regexp2CaptureNames struct {
	re    *regexp2.Regexp
	count int
}

func (c regexp2CaptureNames) NumSubexp() int { return c.count }
func (c regexp2CaptureNames) SubexpIndex(name string) int {
	n := c.re.GroupNumberFromName(name)
	if n > c.count {
		return -1
	}
	return n
}

// Reuse the same replacement grammar and output-size checks as the linear
// matcher. Delay template validation until the first selected match, and
// retain only the current match's captures.
func regexp2Replace(re *regexp2.Regexp, str, repl string, start int, occurrence int64, maxBytes int64) (string, error) {
	var offsets, indices []int
	var template regexpReplacementTemplate
	var b strings.Builder
	last := 0
	err := regexp2Visit(re, str, start, occurrence, func(m *regexp2.Match) error {
		if offsets == nil {
			numbers := re.GetGroupNumbers()
			for i, n := range numbers {
				if i != n {
					return invalidRegexpReplacementTemplate()
				}
			}
			var err error
			template, err = parseRegexpReplacementTemplate(repl, regexp2CaptureNames{re, len(numbers) - 1})
			if err != nil {
				return err
			}
			offsets = make([]int, 0, utf8.RuneCountInString(str)+1)
			for i := range str {
				offsets = append(offsets, i)
			}
			offsets = append(offsets, len(str))
			indices = make([]int, len(numbers)*2)
		}
		for i := 0; i < len(indices); i += 2 {
			g := m.GroupByNumber(i / 2)
			if g == nil || len(g.Captures) == 0 {
				indices[i], indices[i+1] = -1, -1
				continue
			}
			indices[i], indices[i+1] = offsets[g.Index], offsets[g.Index+g.Length]
		}
		n, err := regexpAddReplacementSize(uint64(b.Len()), indices[0]-last, maxBytes)
		if err != nil {
			return err
		}
		if _, err = regexpAddTemplateSize(n, indices, template, maxBytes); err != nil {
			return err
		}
		b.WriteString(str[last:indices[0]])
		regexpWriteTemplate(&b, str, indices, template)
		last = indices[1]
		return nil
	})
	if err != nil {
		return "", err
	}
	if offsets == nil {
		return str, nil
	}
	if _, err = regexpAddReplacementSize(uint64(b.Len()), len(str)-last, maxBytes); err != nil {
		return "", err
	}
	b.WriteString(str[last:])
	return b.String(), nil
}
