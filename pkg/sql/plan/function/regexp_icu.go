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
	stdregexpsyntax "regexp/syntax"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/clipperhouse/uax29/v2/graphemes"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/internal/regexp2"
	regexp2syntax "github.com/matrixorigin/matrixone/pkg/sql/plan/function/internal/regexp2/syntax"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/internal/regexpclass"
)

// regexp2MatchTimeout bounds the only path in which MatrixOne permits
// backtracking. Ordinary patterns continue to use Go's linear-time RE2
// implementation. A finite timeout is required here because a user supplied
// ICU pattern can otherwise consume an unbounded amount of CN CPU.
const regexp2MatchTimeout = time.Second

// regexp2's engine materializes the subject as []rune and keeps a backtracking
// stack. These admission limits prevent a complex user pattern from turning a
// single SQL value into an unbounded temporary allocation. The existing RE2
// path is unchanged and remains available for larger ordinary patterns.
const (
	regexp2MaxPatternBytes = 1 << 20
	// Backtracking is an exceptional compatibility path. Keep its temporary
	// subject bounded independently of the normal RE2 path; the latter still
	// handles larger ordinary values.
	regexp2MaxSubjectBytes = 1 << 20
	// Exact \X expansion is specialized against the current subject. It emits a
	// bounded alternative for each possible rune start, so keep that subject
	// smaller than the generic ICU path.
	regexp2MaxGraphemeSubjectBytes = 64 << 10
	// Each ICU \X expands to a bounded compatibility expression. Keep the
	// translated form bounded as well so a small source pattern cannot expand
	// into an unexpectedly large parser/compiler allocation.
	regexp2MaxTranslatedPatternBytes = 1 << 20
	regexp2MaxEvaluation             = 2 * regexp2MatchTimeout
	regexp2MaxCachedBytes            = 32 << 20
	regexp2MaxActiveSubjectBytes     = 64 << 20
	// regexp2 does not expose runner-stack capacity. Reserve a fixed
	// evaluation allowance and discard the per-evaluation regexp after use so
	// retained runner storage cannot accumulate in the matcher cache. The
	// static code/subject admission below makes this allowance executable: a
	// pattern is rejected before regexp2 runs when its worst-case runner state
	// budget cannot fit in this bound.
	regexp2MaxEvaluationMemoryBytes = 8 << 20
	regexp2MaxEvaluationStates      = 1 << 20
	regexp2MaxTrackCount            = 4096
	regexp2MaxRepeatCount           = 1 << 16
	regexp2MaxNullableRepeatCount   = 1 << 10
	regexp2MaxNullableRepeatStates  = 1 << 16
	regexp2RunnerBytesPerState      = 16
	regexp2NullableBytesPerState    = 128
	regexp2CaptureHistoryBytes      = 64
)

var regexp2ActiveSubjectBytes atomic.Int64

func regexp2InvalidInputf(format string, args ...any) error {
	return moerr.NewInvalidInputNoCtxf(format, args...)
}

func regexp2InternalErrorf(format string, args ...any) error {
	return moerr.NewInternalErrorNoCtxf(format, args...)
}

// regexp2Matcher is deliberately kept separate from *regexp.Regexp. The
// latter remains the hot path and the existing cache/test contracts continue
// to use it. This matcher is created only for patterns containing syntax Go's
// RE2 intentionally does not implement.
type regexp2Matcher struct {
	re                *regexp2.Regexp
	expression        string
	rule              string
	binary            bool
	hasGrapheme       bool
	lineMode          regexp2.LineMode
	lineMask          bool
	userGroupToEngine []int
	groupName         map[string]int
	estimatedBytes    int
	evaluationBytes   int64
	releaseBudget     func()
	mu                sync.Mutex
}

func (rs *regexpSet) evictRegexpCacheEntry() {
	if len(rs.mp) > 0 {
		for key := range rs.mp {
			delete(rs.mp, key)
			delete(rs.mayMatchEmpty, key)
			return
		}
	}
	if len(rs.icu) > 0 {
		for key := range rs.icu {
			rs.icuBytes -= rs.icu[key].estimatedBytes
			delete(rs.icu, key)
			return
		}
	}
}

func (m *regexp2Matcher) NumSubexp() int {
	if m == nil || len(m.userGroupToEngine) < 1 {
		return 0
	}
	return len(m.userGroupToEngine) - 1
}

func (m *regexp2Matcher) SubexpIndex(name string) int {
	if m == nil {
		return -1
	}
	if index, ok := m.groupName[name]; ok {
		return index
	}
	return -1
}

// requiresRegexp2Pattern detects the ICU-visible constructs that are absent
// from Go regexp. It is syntax-aware enough not to route escaped text or
// character-class contents through the slower engine.
func requiresRegexp2Pattern(pattern string) bool {
	quoted := false
	class := false
	classFirst := false
	classNegation := false
	freeSpacing := false
	freeSpacingStack := make([]bool, 0, 8)
	for i := 0; i < len(pattern); {
		if quoted {
			if pattern[i] == '\\' && i+1 < len(pattern) && pattern[i+1] == 'E' {
				quoted = false
				i += 2
				continue
			}
			_, size := utf8.DecodeRuneInString(pattern[i:])
			if size < 1 {
				size = 1
			}
			i += size
			continue
		}
		if class {
			if classFirst && !classNegation && pattern[i] == '^' {
				// Keep the first-member state so a following ] is literal.
				// Only this one caret is negation; a second caret is a member.
				classNegation = true
				i++
				continue
			}
			if pattern[i] == '[' {
				if tokenEnd, ok := regexpPOSIXTokenEnd(pattern, i); ok {
					classFirst = false
					i = tokenEnd
					continue
				}
			}
			if pattern[i] == '\\' && i+1 < len(pattern) {
				if pattern[i+1] == 'U' || pattern[i+1] == 'c' || regexpRequiresUnicodeProperty(pattern[i:]) {
					return true
				}
				classFirst = false
				i += regexpEscapeTokenLen(pattern, i)
				continue
			}
			if pattern[i] == ']' && !classFirst {
				class = false
			}
			classFirst = false
			i++
			continue
		}
		if freeSpacing {
			if isRegexpPatternWhitespace(pattern[i]) {
				i++
				continue
			}
			if pattern[i] == '#' {
				for i < len(pattern) && pattern[i] != '\n' {
					i++
				}
				continue
			}
		}
		if pattern[i] == '(' {
			if strings.HasPrefix(pattern[i:], "(?#") {
				return true
			}
			if end, enabled, scoped, ok := regexpInlineFreeSpacing(pattern, i, freeSpacing); ok {
				// RE2 accepts only these inline options. ICU comments and flags
				// must be classified before the regular compiler is selected.
				for _, option := range pattern[i+2 : end] {
					if !strings.ContainsRune("imsU-:)", option) {
						return true
					}
				}
				if scoped {
					freeSpacingStack = append(freeSpacingStack, freeSpacing)
					freeSpacing = enabled
				} else {
					freeSpacing = enabled
				}
				i = end
				continue
			}
			freeSpacingStack = append(freeSpacingStack, freeSpacing)
		}
		if pattern[i] == ')' {
			if n := len(freeSpacingStack); n > 0 {
				freeSpacing = freeSpacingStack[n-1]
				freeSpacingStack = freeSpacingStack[:n-1]
			}
			i++
			continue
		}

		switch pattern[i] {
		case '\\':
			if i+1 >= len(pattern) {
				i++
				continue
			}
			if regexpRequiresUnicodeProperty(pattern[i:]) {
				return true
			}
			switch pattern[i+1] {
			case 'Q':
				quoted = true
				i += 2
				continue
			case 'X', 'U', 'c', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'k', 'g':
				return true
			default:
				i += regexpEscapeTokenLen(pattern, i)
				continue
			}
		case '[':
			class = true
			classFirst = true
			classNegation = false
			i++
			continue
		case '(':
			if i+2 < len(pattern) && pattern[i+1] == '?' {
				switch pattern[i+2] {
				case '=', '!', '>':
					return true
				case '<':
					// (?<= and (?<! are lookbehind; (?<name> is an
					// ICU named capture that Go regexp does not parse.
					return true
				}
			}
		case '*', '+', '?':
			if i+1 < len(pattern) && pattern[i+1] == '+' {
				return true
			}
		case '}':
			if i+1 < len(pattern) && pattern[i+1] == '+' {
				return true
			}
		}
		i++
	}
	return false
}

func regexp2PatternHasGrapheme(pattern string) bool {
	return regexp2GraphemeTokenCount(pattern) > 0
}

func regexp2GraphemeTokenCount(pattern string) int {
	quoted := false
	class := false
	classFirst := false
	freeSpacing := false
	freeSpacingStack := make([]bool, 0, 8)
	count := 0
	for i := 0; i < len(pattern); {
		if quoted {
			if pattern[i] == '\\' && i+1 < len(pattern) && pattern[i+1] == 'E' {
				quoted = false
				i += 2
				continue
			}
			_, size := utf8.DecodeRuneInString(pattern[i:])
			if size < 1 {
				size = 1
			}
			i += size
			continue
		}
		if class {
			if classFirst && pattern[i] == '^' {
				classFirst = false
				i++
				continue
			}
			if pattern[i] == '\\' && i+1 < len(pattern) {
				classFirst = false
				i += regexpEscapeTokenLen(pattern, i)
				continue
			}
			if pattern[i] == ']' && !classFirst {
				class = false
			}
			classFirst = false
			i++
			continue
		}
		if freeSpacing {
			if isRegexpPatternWhitespace(pattern[i]) {
				i++
				continue
			}
			if pattern[i] == '#' {
				for i < len(pattern) && pattern[i] != '\n' {
					i++
				}
				continue
			}
		}
		if pattern[i] == '(' {
			if end, enabled, scoped, ok := regexpInlineFreeSpacing(pattern, i, freeSpacing); ok {
				if scoped {
					freeSpacingStack = append(freeSpacingStack, freeSpacing)
					freeSpacing = enabled
				} else {
					freeSpacing = enabled
				}
				i = end
				continue
			}
			freeSpacingStack = append(freeSpacingStack, freeSpacing)
		}
		if pattern[i] == ')' {
			if n := len(freeSpacingStack); n > 0 {
				freeSpacing = freeSpacingStack[n-1]
				freeSpacingStack = freeSpacingStack[:n-1]
			}
			i++
			continue
		}
		if pattern[i] == '\\' && i+1 < len(pattern) {
			if pattern[i+1] == 'Q' {
				quoted = true
				i += 2
				continue
			}
			if pattern[i+1] == 'X' {
				count++
			}
			i += regexpEscapeTokenLen(pattern, i)
			continue
		}
		if pattern[i] == '[' {
			class = true
			classFirst = true
		}
		i++
	}
	return count
}

func regexpEscapeTokenLen(pattern string, start int) int {
	if start+1 >= len(pattern) {
		return 1
	}
	if pattern[start+1] == 'p' || pattern[start+1] == 'P' || pattern[start+1] == 'x' {
		if start+2 < len(pattern) && pattern[start+2] == '{' {
			if close := strings.IndexByte(pattern[start+3:], '}'); close >= 0 {
				return close + 4
			}
		}
		if pattern[start+1] != 'x' && start+2 < len(pattern) && pattern[start+2] != '{' {
			_, size := utf8.DecodeRuneInString(pattern[start+2:])
			if size < 1 {
				size = 1
			}
			return 2 + size
		}
		if pattern[start+1] == 'x' && start+4 <= len(pattern) &&
			isHexDigit(pattern[start+2]) && isHexDigit(pattern[start+3]) {
			return 4
		}
	}
	if pattern[start+1] == 'u' && start+6 <= len(pattern) {
		valid := true
		for i := start + 2; i < start+6; i++ {
			valid = valid && isHexDigit(pattern[i])
		}
		if valid {
			return 6
		}
	}
	if pattern[start+1] == 'c' && start+2 < len(pattern) {
		return 3
	}
	if pattern[start+1] == 'U' && start+10 <= len(pattern) {
		valid := true
		for i := start + 2; i < start+10; i++ {
			valid = valid && isHexDigit(pattern[i])
		}
		if valid {
			return 10
		}
	}
	if pattern[start+1] >= '0' && pattern[start+1] <= '7' {
		end := start + 2
		for end < len(pattern) && end < start+4 && pattern[end] >= '0' && pattern[end] <= '7' {
			end++
		}
		return end - start
	}
	if pattern[start+1] == 'k' || pattern[start+1] == 'g' {
		if start+2 < len(pattern) &&
			(pattern[start+2] == '<' || pattern[start+2] == '\'' || pattern[start+2] == '{') {
			terminator := byte('>')
			if pattern[start+2] == '\'' {
				terminator = '\''
			} else if pattern[start+2] == '{' {
				terminator = '}'
			}
			if close := strings.IndexByte(pattern[start+3:], terminator); close >= 0 {
				return close + 4
			}
		}
	}
	if pattern[start+1] >= '1' && pattern[start+1] <= '9' {
		i := start + 2
		for i < len(pattern) && pattern[i] >= '0' && pattern[i] <= '9' {
			i++
		}
		return i - start
	}
	return 2
}

func isHexDigit(ch byte) bool {
	return ch >= '0' && ch <= '9' || ch >= 'a' && ch <= 'f' || ch >= 'A' && ch <= 'F'
}

// Keep the byte span of each name so renaming a duplicate cannot alter
// literals, comments, or backreferences with the same spelling.
type regexpCaptureHeader struct {
	name               string
	nameStart, nameEnd int
}

// regexpNamedBackreferenceNameAndEnd recognizes an actual named backreference
// token. The caller handles quoted text, classes, comments and escaped slashes
// before invoking it, so literal "\\k<name>" text is never mistaken for syntax.
func regexpNamedBackreferenceNameAndEnd(pattern string, start int) (name string, end int, ok bool) {
	if start < 0 || start+2 >= len(pattern) || pattern[start] != '\\' {
		return "", 0, false
	}
	nameStart := start + 2
	open := pattern[start+1]
	switch open {
	case 'k', 'g':
		nameStart = start + 3
		open = pattern[start+2]
	case '<', '\'':
	default:
		return "", 0, false
	}
	close := byte('>')
	if open == '{' {
		close = '}'
	} else if open == '\'' {
		close = '\''
	} else if open != '<' {
		return "", 0, false
	}
	if nameStart > len(pattern) {
		return "", 0, false
	}
	closeRelative := strings.IndexByte(pattern[nameStart:], close)
	if closeRelative < 0 {
		return "", 0, false
	}
	return pattern[nameStart : nameStart+closeRelative], nameStart + closeRelative + 1, true
}

// regexp2 assigns unnamed slots before named slots. The SQL interface
// numbers every capturing parenthesis from left to right.
func regexpCaptureHeadersInOrder(pattern string) ([]regexpCaptureHeader, map[string]bool) {
	var captures []regexpCaptureHeader
	namedBackrefs := make(map[string]bool)
	quoted := false
	freeSpacing := false
	freeSpacingStack := make([]bool, 0, 8)
	for i := 0; i < len(pattern); {
		if quoted {
			if pattern[i] == '\\' && i+1 < len(pattern) && pattern[i+1] == 'E' {
				quoted = false
				i += 2
				continue
			}
			_, size := utf8.DecodeRuneInString(pattern[i:])
			if size < 1 {
				size = 1
			}
			i += size
			continue
		}
		if freeSpacing {
			if isRegexpPatternWhitespace(pattern[i]) {
				i++
				continue
			}
			if pattern[i] == '#' {
				for i < len(pattern) && pattern[i] != '\n' {
					i++
				}
				continue
			}
		}
		if pattern[i] == '\\' {
			if name, end, ok := regexpNamedBackreferenceNameAndEnd(pattern, i); ok {
				namedBackrefs[name] = true
				i = end
				continue
			}
			if i+1 < len(pattern) && pattern[i+1] == 'Q' {
				quoted = true
			}
			i += regexpEscapeTokenLen(pattern, i)
			continue
		}
		if pattern[i] == '[' {
			i = regexpCharClassEnd(pattern, i)
			continue
		}
		if pattern[i] == ')' {
			if n := len(freeSpacingStack); n > 0 {
				freeSpacing = freeSpacingStack[n-1]
				freeSpacingStack = freeSpacingStack[:n-1]
			}
			i++
			continue
		}
		if pattern[i] != '(' {
			_, size := utf8.DecodeRuneInString(pattern[i:])
			if size < 1 {
				size = 1
			}
			i += size
			continue
		}

		// Keep the same flag scopes used by regexp2. This is needed for
		// capture numbering: parentheses inside an x-mode comment are text,
		// not captures.
		if end, enabled, scoped, ok := regexpInlineFreeSpacing(pattern, i, freeSpacing); ok {
			if scoped {
				freeSpacingStack = append(freeSpacingStack, freeSpacing)
				freeSpacing = enabled
			} else {
				freeSpacing = enabled
			}
			i = end
			continue
		}
		freeSpacingStack = append(freeSpacingStack, freeSpacing)

		if i+1 >= len(pattern) || pattern[i+1] != '?' {
			captures = append(captures, regexpCaptureHeader{})
			i++
			continue
		}
		if i+3 < len(pattern) && pattern[i+2] == 'P' && pattern[i+3] == '<' {
			if close := strings.IndexByte(pattern[i+4:], '>'); close >= 0 {
				captures = append(captures, regexpCaptureHeader{name: pattern[i+4 : i+4+close], nameStart: i + 4, nameEnd: i + 4 + close})
				i += close + 5
				continue
			}
		}
		if i+2 < len(pattern) && pattern[i+2] == '<' {
			if i+3 < len(pattern) && (pattern[i+3] == '=' || pattern[i+3] == '!') {
				i++
				continue
			}
			if close := strings.IndexByte(pattern[i+3:], '>'); close >= 0 {
				captures = append(captures, regexpCaptureHeader{name: pattern[i+3 : i+3+close], nameStart: i + 3, nameEnd: i + 3 + close})
				i += close + 4
				continue
			}
		}
		if i+2 < len(pattern) && pattern[i+2] == '\'' {
			if close := strings.IndexByte(pattern[i+3:], '\''); close >= 0 {
				captures = append(captures, regexpCaptureHeader{name: pattern[i+3 : i+3+close], nameStart: i + 3, nameEnd: i + 3 + close})
				i += close + 4
				continue
			}
		}
		i++
	}
	return captures, namedBackrefs
}

// regexp2DisambiguateRepeatedCaptureNames preserves user-visible capture
// numbering while giving later repeated names distinct regexp2 slots. RE2
// numbers every capturing group and resolves a replacement name to its first
// declaration; regexp2 otherwise merges repeated names into one slot.
func regexp2DisambiguateRepeatedCaptureNames(pattern string) (string, []string, error) {
	captures, namedBackrefs := regexpCaptureHeadersInOrder(pattern)
	engineNames := make([]string, len(captures))
	counts := make(map[string]int)
	used := make(map[string]bool)
	for i, capture := range captures {
		engineNames[i] = capture.name
		if capture.name != "" {
			counts[capture.name]++
			used[capture.name] = true
		}
	}
	// Synthetic names must not satisfy otherwise-undefined references or
	// collide with user-declared groups. All names come from the same scan.
	for name := range namedBackrefs {
		used[name] = true
	}
	seen := make(map[string]int)
	changed := false
	for i, capture := range captures {
		name := capture.name
		if name == "" || counts[name] < 2 {
			continue
		}
		seen[name]++
		// An actual named backreference needs regexp2's shared slot.
		if seen[name] == 1 || namedBackrefs[name] {
			continue
		}
		baseName := "MoDup" + strconv.Itoa(i+1)
		engineName := baseName
		for suffix := 1; used[engineName]; suffix++ {
			engineName = baseName + "X" + strconv.Itoa(suffix)
		}
		used[engineName] = true
		engineNames[i] = engineName
		changed = true
	}
	if !changed {
		return pattern, engineNames, nil
	}
	var out strings.Builder
	previous := 0
	for i, capture := range captures {
		if engineNames[i] == capture.name {
			continue
		}
		if err := appendRegexpTranslatedPart(&out, pattern[previous:capture.nameStart]); err != nil {
			return "", nil, err
		}
		if err := appendRegexpTranslatedPart(&out, engineNames[i]); err != nil {
			return "", nil, err
		}
		previous = capture.nameEnd
	}
	if err := appendRegexpTranslatedPart(&out, pattern[previous:]); err != nil {
		return "", nil, err
	}
	return out.String(), engineNames, nil
}

func isRegexpPatternWhitespace(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' || ch == '\f'
}

type regexpInlineFlags struct {
	freeSpacing, ungreedy, caseInsensitive bool
}

// Scanners only need x to know when whitespace and comments are literal.
func regexpInlineFreeSpacing(pattern string, start int, current bool) (end int, enabled, scoped, ok bool) {
	end, flags, scoped, ok := parseRegexpInlineFlags(pattern, start, regexpInlineFlags{freeSpacing: current})
	return end, flags.freeSpacing, scoped, ok
}

// Consume the whole header once so mixed flags and scoped resets stay together.
func parseRegexpInlineFlags(pattern string, start int, flags regexpInlineFlags) (end int, next regexpInlineFlags, scoped, ok bool) {
	if start+2 >= len(pattern) || pattern[start] != '(' || pattern[start+1] != '?' {
		return 0, flags, false, false
	}
	enabled, seen := true, false
	next = flags
	for i := start + 2; i < len(pattern); i++ {
		switch pattern[i] {
		case ')', ':':
			if !seen {
				return 0, flags, false, false
			}
			return i + 1, next, pattern[i] == ':', true
		case '-', '+':
			enabled = pattern[i] == '+'
			continue
		case 'x', 'X':
			next.freeSpacing = enabled
		case 'i', 'I':
			next.caseInsensitive = enabled
		case 'U':
			next.ungreedy = enabled
		case 'c', 'C', 'd', 'D', 'e', 'E', 'm', 'M', 'n', 'N', 's', 'S', 'u':
			// The engine handles the remaining options.
		default:
			return 0, flags, false, false
		}
		seen = true
	}
	return 0, flags, false, false
}

// regexp2 assigns U a different meaning. Apply it to quantifiers and retain
// the other options, including the noncapturing group for an empty scope.
func regexp2OptionHeader(header string) string {
	if !strings.Contains(header, "U") {
		return header
	}
	options := strings.TrimSuffix(strings.ReplaceAll(header[2:len(header)-1], "U", ""), "-")
	if options == "" && header[len(header)-1] == ')' {
		return ""
	}
	return "(?" + options + header[len(header)-1:]
}

func regexp2CaptureMapping(pattern string, engineNames []string, tree *regexp2syntax.RegexTree) ([]int, map[string]int, error) {
	captures, _ := regexpCaptureHeadersInOrder(pattern)
	if len(captures) != len(engineNames) {
		return nil, nil, regexp2InternalErrorf("regexp capture group names are inconsistent")
	}
	if len(tree.Capnames) == 0 {
		userToEngine := make([]int, len(captures)+1)
		for i := range userToEngine {
			userToEngine[i] = i
		}
		return userToEngine, make(map[string]int), nil
	}
	unnamedSlots := make([]int, 0, len(tree.Capnames))
	namedSlots := make(map[int]bool)
	for _, name := range engineNames {
		if name != "" {
			namedSlots[tree.Capnames[name]] = true
		}
	}
	for _, slot := range tree.Capnames {
		if slot > 0 && !namedSlots[slot] {
			unnamedSlots = append(unnamedSlots, slot)
		}
	}
	sort.Ints(unnamedSlots)
	userToEngine := make([]int, len(captures)+1)
	userToEngine[0] = 0
	groupName := make(map[string]int)
	unnamedIndex := 0
	for i, capture := range captures {
		userIndex, name := i+1, capture.name
		if name != "" {
			engineName := engineNames[i]
			slot, ok := tree.Capnames[engineName]
			if !ok || slot <= 0 {
				return nil, nil, regexp2InternalErrorf("regexp capture group %q is not addressable", name)
			}
			userToEngine[userIndex] = slot
			if _, exists := groupName[name]; !exists {
				groupName[name] = userIndex
			}
			continue
		}
		if unnamedIndex >= len(unnamedSlots) {
			return nil, nil, regexp2InternalErrorf("regexp capture group numbering is inconsistent")
		}
		userToEngine[userIndex] = unnamedSlots[unnamedIndex]
		unnamedIndex++
	}
	return userToEngine, groupName, nil
}

func remapRegexp2Backreferences(expression string, userToEngine []int) string {
	var out strings.Builder
	out.Grow(len(expression))
	quoted := false
	for i := 0; i < len(expression); {
		if quoted {
			if expression[i] == '\\' && i+1 < len(expression) && expression[i+1] == 'E' {
				out.WriteString(expression[i : i+2])
				quoted = false
				i += 2
				continue
			}
			_, size := utf8.DecodeRuneInString(expression[i:])
			if size < 1 {
				size = 1
			}
			out.WriteString(expression[i : i+size])
			i += size
			continue
		}
		if expression[i] == '[' {
			end := regexpCharClassEnd(expression, i)
			out.WriteString(expression[i:end])
			i = end
			continue
		}
		if expression[i] != '\\' || i+1 >= len(expression) {
			_, size := utf8.DecodeRuneInString(expression[i:])
			if size < 1 {
				size = 1
			}
			out.WriteString(expression[i : i+size])
			i += size
			continue
		}
		if expression[i+1] == 'Q' {
			quoted = true
			out.WriteString(expression[i : i+2])
			i += 2
			continue
		}
		if expression[i+1] >= '1' && expression[i+1] <= '9' {
			end := i + 2
			for end < len(expression) && expression[end] >= '0' && expression[end] <= '9' {
				end++
			}
			userGroup, parseErr := strconv.Atoi(expression[i+1 : end])
			if parseErr == nil && userGroup > 0 && userGroup < len(userToEngine) {
				out.WriteByte('\\')
				out.WriteString(strconv.Itoa(userToEngine[userGroup]))
			} else {
				out.WriteString(expression[i:end])
			}
			i = end
			continue
		}
		length := regexpEscapeTokenLen(expression, i)
		if i+length > len(expression) {
			length = len(expression) - i
		}
		out.WriteString(expression[i : i+length])
		i += length
	}
	return out.String()
}

// regexp2GraphemePatternForSubject builds an exact, subject-bounded \\X
// expression. The UAX #29 package is the source of truth for the cluster
// boundaries; the generated alternatives additionally assert both the start
// and end rune positions. This avoids approximating Extended_Pictographic,
// Indic conjunct, RI parity, or Prepend with general Unicode categories.
//
// The expression is intentionally per-evaluation rather than cached. A cached
// regexp must not retain a user subject through regexp2's runner pool, and a
// subject-specific expansion cannot be reused for a different value.
func regexp2GraphemePatternForSubject(subject string) (string, error) {
	if len(subject) > regexp2MaxGraphemeSubjectBytes {
		return "", regexp2InvalidInputf("regular expression subject with \\X exceeds the maximum supported size of %d bytes", regexp2MaxGraphemeSubjectBytes)
	}
	if !utf8.ValidString(subject) {
		return "", regexp2InvalidInputf("regular expression subject with \\X must be valid UTF-8")
	}
	totalRunes := utf8.RuneCountInString(subject)
	runeOffsets := make([]int, totalRunes+1)
	runeIndex := 0
	for byteOffset := range subject {
		runeOffsets[runeIndex] = byteOffset
		runeIndex++
	}
	runeOffsets[totalRunes] = len(subject)
	var out strings.Builder
	out.Grow(min(regexp2MaxTranslatedPatternBytes, len(subject)*16+64))
	if err := appendRegexpTranslatedPart(&out, "(?>(?:"); err != nil {
		return "", err
	}
	first := true
	clusterStartRune := 0
	iter := graphemes.FromString(subject)
	for iter.Next() {
		cluster := iter.Value()
		clusterEndRune := clusterStartRune + utf8.RuneCountInString(cluster)
		clusterEndByte := iter.End()
		for startRune := clusterStartRune; startRune < clusterEndRune; startRune++ {
			// ICU keeps the full subject's grapheme boundaries while allowing a
			// search to begin inside a cluster. Thus e+acute started at acute
			// matches acute, and the second RI in a three-RI sequence stops at
			// the existing boundary instead of re-pairing with the third RI.
			clusterSuffix := subject[runeOffsets[startRune]:clusterEndByte]
			if !first {
				if err := appendRegexpTranslatedPart(&out, "|"); err != nil {
					return "", err
				}
			}
			if startRune == 0 {
				if err := appendRegexpTranslatedPart(&out, `\A`); err != nil {
					return "", err
				}
			} else {
				prefix := fmt.Sprintf(`(?<=\A(?s:.{%d}))`, startRune)
				if err := appendRegexpTranslatedPart(&out, prefix); err != nil {
					return "", err
				}
			}
			if err := appendRegexpTranslatedPart(&out, regexp2QuoteLiteral(clusterSuffix, false)); err != nil {
				return "", err
			}
			if clusterEndRune == totalRunes {
				if err := appendRegexpTranslatedPart(&out, `\z`); err != nil {
					return "", err
				}
			} else {
				suffix := fmt.Sprintf(`(?=(?s:.{%d})\z)`, totalRunes-clusterEndRune)
				if err := appendRegexpTranslatedPart(&out, suffix); err != nil {
					return "", err
				}
			}
			first = false
		}
		clusterStartRune = clusterEndRune
	}
	if first {
		// A \\X cannot match an empty subject. Keep a valid no-match atom so
		// callers can still compile a pattern containing it.
		if err := appendRegexpTranslatedPart(&out, `(?s:.)`); err != nil {
			return "", err
		}
	}
	if err := appendRegexpTranslatedPart(&out, "))"); err != nil {
		return "", err
	}
	return out.String(), nil
}

func appendRegexpTranslatedPart(out *strings.Builder, value string) error {
	if len(value) > regexp2MaxTranslatedPatternBytes ||
		out.Len() > regexp2MaxTranslatedPatternBytes-len(value) {
		return regexp2InvalidInputf("translated regular expression pattern exceeds the maximum supported size of %d bytes", regexp2MaxTranslatedPatternBytes)
	}
	out.WriteString(value)
	return nil
}

func regexp2QuoteLiteral(value string, binary bool) string {
	var out strings.Builder
	out.Grow(len(value) + 8)
	if binary {
		out.Grow(len(value) * 6)
		for i := 0; i < len(value); i++ {
			// Keep binary quoted text byte-oriented until the common binary
			// encoder maps these byte escapes to its one-rune alphabet.
			fmt.Fprintf(&out, `\x{%02X}`, value[i])
		}
		return out.String()
	}
	for _, r := range value {
		if r < utf8.RuneSelf {
			out.WriteString(regexp2.Escape(string(r)))
			continue
		}
		// regexp2's Escape emits a variable-width \\u escape. A following
		// hexadecimal literal could therefore be consumed as part of the
		// same code point (for example \\u600A). Braced hex escapes are
		// unambiguous and are supported by the RE2 parser mode.
		fmt.Fprintf(&out, `\x{%04X}`, r)
	}
	return out.String()
}

// translateRegexp2Pattern converts syntax regexp2 does not understand while
// leaving ICU lookaround, backreferences, and atomic groups intact. The
// scanner tracks atom boundaries so possessive quantifiers can be rewritten
// as atomic groups without a fragile textual regexp rewrite.
func translateRegexp2Pattern(pattern string, binary bool) (string, error) {
	return translateRegexp2PatternWithGrapheme(pattern, binary, "")
}

func translateRegexp2PatternWithGrapheme(
	pattern string,
	binary bool,
	graphemePattern string,
) (string, error) {
	// The translated-size bound is enforced exactly: every potentially
	// large write goes through appendRegexpTranslatedPart, and the loop
	// rechecks the accumulated size at every token. A conservative
	// bytes-per-source-byte estimate would reject patterns whose actual
	// translation fits the bound — for example the case-fold expansion of
	// a deduplicated alternation, which translates at roughly one output
	// byte per source byte (issue #31175 design, resource contract).
	var out strings.Builder
	out.Grow(min(regexp2MaxTranslatedPatternBytes, len(pattern)+32))
	type group struct {
		start int
		flags regexpInlineFlags
	}
	groups := make([]group, 0, 8)
	var flags regexpInlineFlags
	lastAtomStart := -1
	groupIntroducer := false

	for i := 0; i < len(pattern); {
		if out.Len() > regexp2MaxTranslatedPatternBytes {
			return "", regexp2InvalidInputf("translated regular expression pattern exceeds the maximum supported size of %d bytes", regexp2MaxTranslatedPatternBytes)
		}
		questionIntroducesGroup := groupIntroducer && pattern[i] == '?'
		groupIntroducer = false
		if flags.freeSpacing {
			if isRegexpPatternWhitespace(pattern[i]) {
				out.WriteByte(pattern[i])
				i++
				continue
			}
			if pattern[i] == '#' {
				start := i
				for i < len(pattern) && pattern[i] != '\n' {
					i++
				}
				if err := appendRegexpTranslatedPart(&out, pattern[start:i]); err != nil {
					return "", err
				}
				continue
			}
		}
		if pattern[i] == '(' {
			start := out.Len()
			if end, next, scoped, ok := parseRegexpInlineFlags(pattern, i, flags); ok {
				header := pattern[i:end]
				if !binary {
					header = regexp2OptionHeader(header)
				}
				out.WriteString(header)
				if scoped {
					groups = append(groups, group{start, flags})
					lastAtomStart = start
				}
				flags = next
				i = end
				continue
			}
			groups = append(groups, group{start, flags})
			groupIntroducer = true
			out.WriteByte('(')
			lastAtomStart = start
			i++
			continue
		}
		if pattern[i] == ')' {
			lastAtomStart = out.Len()
			out.WriteByte(')')
			if n := len(groups); n > 0 {
				lastAtomStart, flags = groups[n-1].start, groups[n-1].flags
				groups = groups[:n-1]
			}
			i++
			continue
		}
		if pattern[i] == '\\' {
			start := out.Len()
			if i+1 >= len(pattern) {
				out.WriteByte(pattern[i])
				i++
				lastAtomStart = start
				continue
			}
			if pattern[i+1] == 'Q' {
				end := strings.Index(pattern[i+2:], `\E`)
				literalEnd := len(pattern)
				if end >= 0 {
					literalEnd = i + 2 + end
				}
				hasLiteral := literalEnd > i+2
				if err := appendRegexpTranslatedPart(&out, regexp2QuoteLiteral(pattern[i+2:literalEnd], binary)); err != nil {
					return "", err
				}
				if end >= 0 {
					i = literalEnd + 2
				} else {
					i = literalEnd
				}
				if hasLiteral {
					lastAtomStart = start
				}
				continue
			}
			if pattern[i+1] == 'X' {
				if binary {
					out.WriteString(`(?s:.)`)
				} else if graphemePattern != "" {
					if err := appendRegexpTranslatedPart(&out, graphemePattern); err != nil {
						return "", err
					}
					i += 2
					lastAtomStart = start
					continue
				} else {
					// The base cached matcher only needs a capture-compatible
					// placeholder. A text subject replaces this atom with the
					// exact UAX #29 expansion before evaluation.
					out.WriteString(`(?s:.)`)
				}
				i += 2
				lastAtomStart = start
				continue
			}
			length := regexpEscapeTokenLen(pattern, i)
			if i+length > len(pattern) {
				length = len(pattern) - i
			}
			if pattern[i+1] == 'g' {
				if end, ok := regexpNamedBackreferenceEnd(pattern, i); ok {
					out.WriteString(`\k<`)
					out.WriteString(pattern[i+3 : end-1])
					out.WriteByte('>')
					i = end
					lastAtomStart = start
					continue
				}
			}
			if !binary && pattern[i+1] == 'U' && length == 10 {
				out.WriteString("\\x{")
				out.WriteString(pattern[i+2 : i+10])
				out.WriteByte('}')
				i += length
				lastAtomStart = start
				continue
			}
			out.WriteString(pattern[i : i+length])
			i += length
			lastAtomStart = start
			continue
		}

		if pattern[i] == '[' {
			start := out.Len()
			end, closed := regexpCharClassEndWithStatus(pattern, i)
			classPattern, err := translateRegexp2CharClass(pattern, i, end, binary, closed, flags.caseInsensitive)
			if err != nil {
				return "", err
			}
			if err := appendRegexpTranslatedPart(&out, classPattern); err != nil {
				return "", err
			}
			i = end
			lastAtomStart = start
			continue
		}

		if pattern[i] == '{' {
			if _, ok := regexpQuantifierEnd(pattern, i); !ok {
				return "", regexp2InvalidInputf("invalid regular expression quantifier")
			}
		}
		if quantifierEnd, ok := regexpQuantifierEnd(pattern, i); ok {
			if err := validateRegexp2QuantifierModifiers(pattern, i, quantifierEnd); err != nil {
				return "", err
			}
			if quantifierEnd < len(pattern) && pattern[quantifierEnd] == '+' && lastAtomStart >= 0 {
				atom := out.String()[lastAtomStart:]
				prefix := out.String()[:lastAtomStart]
				if len(prefix)+len(atom)+quantifierEnd-i+4 > regexp2MaxTranslatedPatternBytes {
					return "", regexp2InvalidInputf("translated regular expression pattern exceeds the maximum supported size of %d bytes", regexp2MaxTranslatedPatternBytes)
				}
				out.Reset()
				out.Grow(len(prefix) + len(atom) + quantifierEnd - i + 4)
				out.WriteString(prefix)
				out.WriteString("(?>")
				out.WriteString(atom)
				out.WriteString(pattern[i:quantifierEnd])
				out.WriteByte(')')
				i = quantifierEnd + 1
				lastAtomStart = len(prefix)
				continue
			}
			if !binary && flags.ungreedy && !questionIntroducesGroup {
				if quantifierEnd-i > 1 && pattern[quantifierEnd-1] == '?' {
					out.WriteString(pattern[i : quantifierEnd-1])
				} else {
					out.WriteString(pattern[i:quantifierEnd])
					out.WriteByte('?')
				}
			} else {
				out.WriteString(pattern[i:quantifierEnd])
			}
			i = quantifierEnd
			continue
		}

		lastAtomStart = out.Len()
		_, size := utf8.DecodeRuneInString(pattern[i:])
		out.WriteString(pattern[i : i+size])
		i += size
	}

	if out.Len() > regexp2MaxTranslatedPatternBytes {
		return "", regexp2InvalidInputf("translated regular expression pattern exceeds the maximum supported size of %d bytes", regexp2MaxTranslatedPatternBytes)
	}
	return out.String(), nil
}

func regexp2ClassHasCaseToken(pattern string, start, end int) bool {
	for i := start; i < end; {
		if pattern[i] == '\\' {
			length := regexpEscapeTokenLen(pattern, i)
			if i+length > end {
				length = end - i
			}
			i += length
			continue
		}
		if pattern[i] == '[' {
			if tokenEnd, ok := regexpPOSIXTokenEnd(pattern, i); ok && tokenEnd <= end {
				token := pattern[i:tokenEnd]
				switch token {
				case `[:upper:]`, `[:lower:]`, `[:alnum:]`, `[:word:]`, `[:ascii:]`, `[:graph:]`, `[:print:]`,
					`[:^upper:]`, `[:^lower:]`, `[:^alnum:]`, `[:^word:]`, `[:^ascii:]`, `[:^graph:]`, `[:^print:]`:
					return true
				}

				i = tokenEnd
				continue
			}
		}
		i++
	}
	return false
}

func translateRegexp2CharClass(pattern string, start, end int, binary, closed, caseInsensitive bool) (string, error) {
	bodyStart := start + 1
	outerNegated := false
	if bodyStart < end && pattern[bodyStart] == '^' {
		outerNegated = true
		bodyStart++
	}
	bodyEnd := end
	if closed {
		bodyEnd--
	}
	foldCaseClass := !binary && caseInsensitive && closed && regexp2ClassHasCaseToken(pattern, bodyStart, bodyEnd)
	hasSubtraction := regexp2ClassHasSubtraction(pattern, bodyStart, bodyEnd)
	hasEscapedHyphen := regexp2ClassHasEscapedHyphen(pattern, bodyStart, bodyEnd)
	negatedAlpha := false
	hasTranslatedPOSIXMember := false
	flattenEscapedHyphenClassEnd := 0
	var body strings.Builder
	body.Grow(end - start + 64)
	for i := bodyStart; i < bodyEnd; {
		if flattenEscapedHyphenClassEnd > 0 && i == flattenEscapedHyphenClassEnd-1 {
			i = flattenEscapedHyphenClassEnd
			flattenEscapedHyphenClassEnd = 0
			continue
		}
		if foldCaseClass && body.Len() > regexp2MaxTranslatedPatternBytes {
			return "", regexp2InvalidInputf("translated regular expression pattern exceeds the maximum supported size of %d bytes", regexp2MaxTranslatedPatternBytes)
		}
		if !binary && pattern[i] == '[' {
			if closed && hasEscapedHyphen && i >= bodyStart+2 && pattern[i-1] == '-' && pattern[i-2] == '\\' {
				if _, posix := regexpPOSIXTokenEnd(pattern, i); !posix {
					if nestedEnd, ok := regexp2EscapedHyphenUnionEnd(pattern, i, bodyEnd); ok {
						// A flat, non-negated nested union is associative. Omit only
						// its brackets so regexp2 cannot close the outer class early.
						flattenEscapedHyphenClassEnd = nestedEnd
						i++
						continue
					}
				}
			}
			if tokenEnd, ok := regexpPOSIXTokenEnd(pattern, i); ok && tokenEnd <= bodyEnd {
				token := pattern[i:tokenEnd]
				member, _ := regexpPOSIXMember(token)
				if !foldCaseClass {
					// Keep the compact property notation when compiling a class
					// directly in regexp2. Folded classes first pass through RE2.
					switch token {
					case "[:alpha:]":
						member = regexp2AlphabeticProperty
					case "[:^alpha:]":
						if !hasSubtraction && !hasEscapedHyphen {
							// A neutral member keeps neighboring ^ and - in place.
							// Nd is disjoint from Alphabetic. Subtraction and escaped
							// hyphens need the actual complemented member.
							negatedAlpha = true
							member = `\p{Nd}`
						}
					case "[:space:]", "[:^space:]":
						member = token
					}
				}
				hasTranslatedPOSIXMember = hasTranslatedPOSIXMember || member != token
				if err := appendRegexpTranslatedPart(&body, member); err != nil {
					return "", err
				}
				if closed && member != token && tokenEnd < bodyEnd-1 && pattern[tokenEnd] == '-' && pattern[tokenEnd+1] != '[' {
					// Preserve the source literal hyphen after the expanded member.
					if err := appendRegexpTranslatedPart(&body, `\-`); err != nil {
						return "", err
					}
					tokenEnd++
				}
				i = tokenEnd
				continue
			}
		}
		if flattenEscapedHyphenClassEnd > 0 && i == flattenEscapedHyphenClassEnd-2 && pattern[i] == '-' {
			// Flattening [a-] before a following literal would create a-c.
			// Preserve the nested trailing hyphen as a literal member instead.
			body.WriteString(`\-`)
			i++
			continue
		}
		if pattern[i] != '\\' || i+1 >= bodyEnd {
			body.WriteByte(pattern[i])
			i++
			continue
		}
		length := regexpEscapeTokenLen(pattern, i)
		if i+length > bodyEnd {
			length = bodyEnd - i
		}
		if foldCaseClass && length == 6 && pattern[i+1] == 'u' {
			body.WriteString(`\x{`)
			body.WriteString(pattern[i+2 : i+6])
			body.WriteByte('}')
		} else if foldCaseClass && length == 2 && pattern[i+1] == 'b' {
			body.WriteString(`\x{8}`)
		} else if foldCaseClass && length == 2 && pattern[i+1] == 'e' {
			body.WriteString(`\x{1B}`)
		} else if foldCaseClass && length == 3 && pattern[i+1] == 'c' &&
			((pattern[i+2] >= 'A' && pattern[i+2] <= 'Z') || (pattern[i+2] >= 'a' && pattern[i+2] <= 'z')) {
			control := pattern[i+2]
			if control >= 'a' {
				control -= 'a' - 'A'
			}
			fmt.Fprintf(&body, `\x{%X}`, control-'@')
		} else if !binary && pattern[i+1] == 'U' && length == 10 {
			body.WriteString("\\x{")
			body.WriteString(pattern[i+2 : i+10])
			body.WriteByte('}')
		} else {
			body.WriteString(pattern[i : i+length])
		}
		i += length
	}

	if foldCaseClass && body.Len() > regexp2MaxTranslatedPatternBytes {
		return "", regexp2InvalidInputf("translated regular expression pattern exceeds the maximum supported size of %d bytes", regexp2MaxTranslatedPatternBytes)
	}
	if hasSubtraction {
		if closed && outerNegated && !binary && (foldCaseClass || hasTranslatedPOSIXMember) {
			// ICU complements the completed subtraction for these POSIX classes.
			// An unterminated class must retain its parser error instead of
			// synthesizing the missing outer bracket.
			// Other regexp2 classes retain their established outer-^ behavior.
			return `[\s\S-[` + body.String() + `]]`, nil
		}
		// Go's regexp/syntax has no class-subtraction node. Keep nested
		// sets in regexp2's dialect for folding and subtraction.
		return pattern[start:bodyStart] + body.String() + pattern[bodyEnd:end], nil
	}
	if foldCaseClass {
		return foldRegexp2CharClass(body.String(), outerNegated)
	}
	if negatedAlpha && closed {
		// Keep regexp2 subtraction compact even for repeated complements.
		// For other members O, the outer negation is Alphabetic minus O.
		onlyLetters := `[` + regexp2AlphabeticProperty + `-[` + body.String() + `]]`
		if outerNegated {
			return onlyLetters, nil
		}
		return `[\s\S-` + onlyLetters + `]`, nil
	}
	return pattern[start:bodyStart] + body.String() + pattern[bodyEnd:end], nil
}

// translateRegexp2FoldProperties renders regexp2's Unicode binary
// properties in the syntax understood by Go's fold parser. The surrounding
// class applies FoldCase, so positive members need only explicit ranges. A
// complemented member must fold the property before taking its complement;
// folding the complement instead would admit case variants excluded by the
// source property. Rendered members are cached only for this invocation to
// avoid repeated table scans without shared mutable state.
func translateRegexp2FoldProperties(body string) (string, error) {
	var out strings.Builder
	out.Grow(len(body))
	members := make(map[string]string)
	for i := 0; i < len(body); {
		length := 1
		if body[i] == '\\' {
			length = regexpEscapeTokenLen(body, i)
			if i+length > len(body) {
				length = len(body) - i
			}
		}
		token := body[i : i+length]
		replaced := false
		if length >= 5 && (body[i+1] == 'p' || body[i+1] == 'P') &&
			body[i+2] == '{' && body[i+length-1] == '}' {
			name := body[i+3 : i+length-1]
			if table := unicode.Properties[name]; table != nil {
				cacheKey := body[i+1 : i+length]
				member, cached := members[cacheKey]
				if !cached {
					var raw strings.Builder
					appendRegexpRE2UnicodeTable(&raw, table)
					if raw.Len() > regexp2MaxTranslatedPatternBytes {
						return "", regexp2InvalidInputf("translated regular expression pattern exceeds the maximum supported size of %d bytes", regexp2MaxTranslatedPatternBytes)
					}
					member = raw.String()
					if body[i+1] == 'P' {
						// RE2 folds the members before applying the outer ^.
						complemented, err := stdregexpsyntax.Parse(`[^`+member+`]`, stdregexpsyntax.Perl|stdregexpsyntax.FoldCase)
						if err != nil {
							return "", err
						}
						complementRanges := regexpRE2ClassRanges(complemented)
						if complementRanges == nil && complemented.Op != stdregexpsyntax.OpCharClass {
							return "", regexp2InvalidInputf("invalid regular expression character class")
						}
						var rendered strings.Builder
						appendRegexpRE2ClassRanges(&rendered, complementRanges)
						member = rendered.String()
					}
					if len(member) > regexp2MaxTranslatedPatternBytes {
						return "", regexp2InvalidInputf("translated regular expression pattern exceeds the maximum supported size of %d bytes", regexp2MaxTranslatedPatternBytes)
					}
					members[cacheKey] = member
				}
				// A property is a set, not a range endpoint. RE2's empty
				// set keeps a neighboring dash from binding to the first
				// or last rune of the expansion. It also preserves the
				// syntax error in a range such as a-\p{Dash}.
				const boundary = `\P{Any}`
				if i > 0 && body[i-1] == '-' {
					if err := appendRegexpTranslatedPart(&out, boundary); err != nil {
						return "", err
					}
				}
				if err := appendRegexpTranslatedPart(&out, member); err != nil {
					return "", err
				}
				if i+length < len(body) && body[i+length] == '-' {
					if err := appendRegexpTranslatedPart(&out, boundary); err != nil {
						return "", err
					}
				}
				replaced = true
			}
		}
		if !replaced {
			if err := appendRegexpTranslatedPart(&out, token); err != nil {
				return "", err
			}
		}
		i += length
	}
	return out.String(), nil
}

// foldRegexp2CharClass resolves the complete class with
// RE2's fold-then-complement rules and emits an explicit set under disabled
// case folding. This covers outer negation and unions without asking regexp2
// to reinterpret any complemented member. The existing output-size limit
// bounds the rendered ranges.
func foldRegexp2CharClass(body string, outerNegated bool) (string, error) {
	translated, err := translateRegexp2FoldProperties(body)
	if err != nil {
		return "", err
	}
	var class strings.Builder
	class.WriteByte('[')
	if outerNegated {
		class.WriteByte('^')
	}
	class.WriteString(translated)
	class.WriteByte(']')
	expr, err := stdregexpsyntax.Parse(class.String(), stdregexpsyntax.Perl|stdregexpsyntax.FoldCase)
	if err != nil {
		return "", err
	}
	ranges := regexpRE2ClassRanges(expr)
	if ranges == nil && expr.Op != stdregexpsyntax.OpCharClass {
		return "", regexp2InvalidInputf("invalid regular expression character class")
	}
	var out strings.Builder
	out.WriteString(`(?-i:[`)
	if len(ranges) == 0 {
		out.WriteString(`^\s\S`)
	} else {
		appendRegexpRE2ClassRanges(&out, ranges)
	}
	out.WriteString(`])`)
	return out.String(), nil
}

func appendRegexpRE2ClassRanges(out *strings.Builder, ranges []rune) {
	for i := 0; i < len(ranges); i += 2 {
		fmt.Fprintf(out, `\x{%X}`, ranges[i])
		if ranges[i] != ranges[i+1] {
			fmt.Fprintf(out, `-\x{%X}`, ranges[i+1])
		}
	}
}

func regexpRE2ClassRanges(expr *stdregexpsyntax.Regexp) []rune {
	switch expr.Op {
	case stdregexpsyntax.OpCharClass:
		return expr.Rune
	case stdregexpsyntax.OpLiteral:
		values := make([]rune, 0, len(expr.Rune)*2)
		for _, r := range expr.Rune {
			values = append(values, r)
			if expr.Flags&stdregexpsyntax.FoldCase != 0 {
				for folded := unicode.SimpleFold(r); folded != r; folded = unicode.SimpleFold(folded) {
					values = append(values, folded)
				}
			}
		}
		sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
		ranges := make([]rune, 0, len(values)*2)
		for _, r := range values {
			if len(ranges) > 0 {
				hi := ranges[len(ranges)-1]
				if r <= hi {
					continue
				}
				if r == hi+1 {
					ranges[len(ranges)-1] = r
					continue
				}
			}
			ranges = append(ranges, r, r)
		}
		return ranges
	case stdregexpsyntax.OpAnyChar:
		return []rune{0, utf8.MaxRune}
	case stdregexpsyntax.OpAnyCharNotNL:
		return []rune{0, '\n' - 1, '\n' + 1, utf8.MaxRune}
	default:
		return nil
	}
}

func regexpNamedBackreferenceEnd(pattern string, start int) (int, bool) {
	if start+3 >= len(pattern) || pattern[start] != '\\' || pattern[start+1] != 'g' {
		return 0, false
	}
	open := pattern[start+2]
	close := byte('>')
	if open == '{' {
		close = '}'
	} else if open == '\'' {
		close = '\''
	} else if open != '<' {
		return 0, false
	}
	end := strings.IndexByte(pattern[start+3:], close)
	if end < 0 {
		return 0, false
	}
	return start + 3 + end + 1, true
}

func regexpCharClassEnd(pattern string, start int) int {
	end, _ := regexpCharClassEndWithStatus(pattern, start)
	return end
}

func regexp2SubtractionStart(pattern string, i, end int, first bool) bool {
	if first || i+1 >= end || pattern[i] != '-' || pattern[i+1] != '[' {
		return false
	}
	// A hyphen before a POSIX token remains a literal class member.
	_, posix := regexpPOSIXTokenEnd(pattern, i+1)
	return !posix
}

func regexp2ClassHasSubtraction(pattern string, start, end int) bool {
	first := true
	for i := start; i < end; {
		if pattern[i] == '\\' {
			length := regexpEscapeTokenLen(pattern, i)
			if i+length > end {
				length = end - i
			}
			i += length
			first = false
			continue
		}
		if tokenEnd, ok := regexpPOSIXTokenEnd(pattern, i); ok && tokenEnd <= end {
			i = tokenEnd
			first = false
			continue
		}
		if regexp2SubtractionStart(pattern, i, end, first) {
			return true
		}
		first = false
		i++
	}
	return false
}

func regexp2ClassHasEscapedHyphen(pattern string, start, end int) bool {
	for i := start; i < end; {
		if pattern[i] != '\\' {
			i++
			continue
		}
		length := regexpEscapeTokenLen(pattern, i)
		if i+length > end {
			length = end - i
		}
		if length == 2 && i+1 < end && pattern[i+1] == '-' {
			return true
		}
		i += length
	}
	return false
}

// regexp2EscapedHyphenUnionEnd recognizes a flat, non-negated nested union
// whose brackets can be removed without changing membership. Keep negated,
// subtraction, and further nested classes grouped for their existing handling.
func regexp2EscapedHyphenUnionEnd(pattern string, start, limit int) (int, bool) {
	end, closed := regexpCharClassEndWithStatus(pattern, start)
	if !closed || end > limit || end <= start+2 || pattern[start+1] == '^' {
		return 0, false
	}
	bodyEnd := end - 1
	for i := start + 1; i < bodyEnd; {
		if pattern[i] == '\\' {
			length := regexpEscapeTokenLen(pattern, i)
			if i+length > bodyEnd {
				length = bodyEnd - i
			}
			i += length
			continue
		}
		if tokenEnd, ok := regexpPOSIXTokenEnd(pattern, i); ok && tokenEnd <= bodyEnd {
			i = tokenEnd
			continue
		}
		if pattern[i] == '[' {
			return 0, false
		}
		i++
	}
	return end, true
}

func regexpCharClassEndWithStatus(pattern string, start int) (int, bool) {
	i := start + 1
	if i < len(pattern) && pattern[i] == '^' {
		i++
	}
	first := true
	for i < len(pattern) {
		if pattern[i] == '\\' {
			i += regexpEscapeTokenLen(pattern, i)
			first = false
			continue
		}
		if tokenEnd, ok := regexpPOSIXTokenEnd(pattern, i); ok {
			i = tokenEnd
			first = false
			continue
		}
		if i >= start+3 && pattern[i] == '[' && pattern[i-1] == '-' && pattern[i-2] == '\\' {
			// An escaped hyphen does not start subtraction. ICU still treats
			// the following nested class as a union member; find its end first.
			nestedEnd, closed := regexpCharClassEndWithStatus(pattern, i)
			if !closed {
				return len(pattern), false
			}
			i = nestedEnd
			first = false
			continue
		}
		if regexp2SubtractionStart(pattern, i, len(pattern), first) {
			nestedEnd, closed := regexpCharClassEndWithStatus(pattern, i+1)
			if !closed {
				return len(pattern), false
			}
			i = nestedEnd
			first = false
			continue
		}
		if pattern[i] == ']' && !first {
			return i + 1, true
		}
		first = false
		i++
	}
	return len(pattern), false
}

func regexpQuantifierEnd(pattern string, start int) (int, bool) {
	if start >= len(pattern) {
		return start, false
	}
	switch pattern[start] {
	case '*', '+', '?':
		end := start + 1
		if end < len(pattern) && pattern[end] == '?' {
			end++
		}
		return end, true
	case '{':
		close := strings.IndexByte(pattern[start+1:], '}')
		if close < 0 {
			return start, false
		}
		end := start + close + 2
		if end < len(pattern) && pattern[end] == '?' {
			end++
		}
		return end, true
	}
	return start, false
}

func validateRegexp2SourceRepeatBounds(pattern string) error {
	quoted := false
	freeSpacing := false
	freeSpacingStack := make([]bool, 0, 8)
	for i := 0; i < len(pattern); {
		if quoted {
			if pattern[i] == '\\' && i+1 < len(pattern) && pattern[i+1] == 'E' {
				quoted = false
				i += 2
				continue
			}
			i++
			continue
		}
		if freeSpacing {
			if isRegexpPatternWhitespace(pattern[i]) {
				i++
				continue
			}
			if pattern[i] == '#' {
				for i < len(pattern) && pattern[i] != '\n' {
					i++
				}
				continue
			}
		}
		if pattern[i] == '\\' {
			if i+1 < len(pattern) && pattern[i+1] == 'Q' {
				quoted = true
			}
			i += regexpEscapeTokenLen(pattern, i)
			continue
		}
		if pattern[i] == '[' {
			i = regexpCharClassEnd(pattern, i)
			continue
		}
		if pattern[i] == '(' {
			if end, enabled, scoped, ok := regexpInlineFreeSpacing(pattern, i, freeSpacing); ok {
				if scoped {
					freeSpacingStack = append(freeSpacingStack, freeSpacing)
					freeSpacing = enabled
				} else {
					freeSpacing = enabled
				}
				i = end
				continue
			}
			freeSpacingStack = append(freeSpacingStack, freeSpacing)
			i++
			continue
		}
		if pattern[i] == ')' {
			if n := len(freeSpacingStack); n > 0 {
				freeSpacing = freeSpacingStack[n-1]
				freeSpacingStack = freeSpacingStack[:n-1]
			}
			i++
			continue
		}
		if pattern[i] == '{' {
			end, ok := regexpQuantifierEnd(pattern, i)
			if !ok {
				return regexp2InvalidInputf("invalid regular expression quantifier")
			}
			if err := validateRegexp2QuantifierModifiers(pattern, i, end); err != nil {
				return err
			}
			bodyEnd := regexpQuantifierBodyEnd(pattern, i, end)
			if err := validateRegexp2RepeatBody(pattern[i+1 : bodyEnd-1]); err != nil {
				return err
			}
			i = end
			continue
		}
		i++
	}
	return nil
}

func regexpQuantifierBodyEnd(pattern string, start, end int) int {
	if pattern[start] == '{' && end > start && pattern[end-1] == '?' {
		return end - 1
	}
	return end
}

func validateRegexp2RepeatBody(body string) error {
	comma := strings.IndexByte(body, ',')
	if comma < 0 {
		if body == "" {
			return regexp2InvalidInputf("invalid regular expression quantifier")
		}
		return validateRegexp2RepeatNumber(body)
	}
	if comma == 0 || strings.IndexByte(body[comma+1:], ',') >= 0 {
		return regexp2InvalidInputf("invalid regular expression quantifier")
	}
	if err := validateRegexp2RepeatNumber(body[:comma]); err != nil {
		return err
	}
	if body[comma+1:] == "" {
		return nil
	}
	return validateRegexp2RepeatNumber(body[comma+1:])
}

func validateRegexp2QuantifierModifiers(pattern string, start, end int) error {
	if end >= len(pattern) {
		return nil
	}
	if pattern[end] == '?' {
		return regexp2InvalidInputf("invalid regular expression quantifier")
	}
	if pattern[end] != '+' {
		return nil
	}
	if end > start+1 && pattern[end-1] == '?' ||
		end+1 < len(pattern) && (pattern[end+1] == '*' || pattern[end+1] == '+' || pattern[end+1] == '?') {
		return regexp2InvalidInputf("invalid regular expression quantifier")
	}
	if end+1 < len(pattern) && pattern[end+1] == '{' {
		if _, ok := regexpQuantifierEnd(pattern, end+1); ok {
			return regexp2InvalidInputf("invalid regular expression quantifier")
		}
	}
	return nil
}

func validateRegexp2RepeatNumber(value string) error {
	if value == "" {
		return nil
	}
	n, err := strconv.ParseUint(value, 10, 32)
	if err != nil {
		return regexp2InvalidInputf("invalid regular expression quantifier")
	}
	if n > regexp2MaxRepeatCount {
		return regexp2InvalidInputf("regular expression repetition exceeds the maximum supported count of %d", regexp2MaxRepeatCount)
	}
	return nil
}

func (rs *regexpSet) getRegexp2MatcherWithMatchType(
	pat, pureMatchType string,
	binary bool,
) (*regexp2Matcher, error) {
	binaryCaseFold := binary && strings.ContainsRune(pureMatchType, 'i')
	key := regexpCacheKey{pattern: pat, matchType: pureMatchType, binary: binary, binaryCaseFold: binaryCaseFold}
	if rs.icu == nil {
		rs.icu = make(map[regexpCacheKey]*regexp2Matcher, mapSizeForRegexp)
	}
	if matcher, ok := rs.icu[key]; ok {
		return matcher, nil
	}
	key.pattern = strings.Clone(pat)
	key.matchType = strings.Clone(pureMatchType)
	// The case-fold expansion (issue #31175) can push a pattern the
	// unexpanded admission accepted over one of the downstream size limits
	// below, or exhaust a rewrite budget. The source pattern's own verdict
	// stands when it has one (malformed stays malformed; the build below
	// already validates the source form on the expanded path); a
	// well-formed, source-admitted pattern raises the bounded
	// resource-limit error, because its faithful full-fold expansion
	// cannot be evaluated within bounds and falling back to the engine's
	// per-character caseless orbit would silently narrow the promised
	// match set (issue #31175 design, ownership item 4).
	matcher, expanded, err := rs.buildRegexp2MatcherWithMatchType(pat, pureMatchType, binary, true)
	if err != nil && expanded {
		foldErr := err
		matcher, _, err = rs.buildRegexp2MatcherWithMatchType(pat, pureMatchType, binary, false)
		if err == nil {
			// The source pattern is admissible: only its faithful
			// expansion exceeds a bound. Keep the rewrite's own
			// resource-limit error when it has one; otherwise name the
			// engine admission bound the expanded form crossed.
			if moerr.IsMoErrCode(foldErr, moerr.ErrInternal) {
				err = foldErr
			} else {
				err = regexpCaseFoldResourceLimitf("expanded-pattern admission: %v", foldErr)
			}
			matcher = nil
		}
	}
	if err != nil {
		return nil, err
	}
	for len(rs.mp)+len(rs.icu) >= mapSizeForRegexp ||
		rs.icuBytes+matcher.estimatedBytes > regexp2MaxCachedBytes {
		if len(rs.mp)+len(rs.icu) == 0 {
			break
		}
		rs.evictRegexpCacheEntry()
	}
	rs.icu[key] = matcher
	rs.icuBytes += matcher.estimatedBytes
	return matcher, nil
}

// buildRegexp2MatcherWithMatchType runs the regexp2 admission chain for one
// prepared form of pat: with expand set the case-fold literal expansion is
// applied first, and the returned expanded reports whether that rewrite
// changed the pattern bytes. The caller retries with expand=false when the
// expanded form exceeds a downstream admission limit.
func (rs *regexpSet) buildRegexp2MatcherWithMatchType(
	pat, pureMatchType string,
	binary, expand bool,
) (*regexp2Matcher, bool, error) {
	binaryCaseFold := binary && strings.ContainsRune(pureMatchType, 'i')
	rule, expanded, err := regexpPatternWithPureMatchTypeExpanded(pat, pureMatchType, binary, expand)
	if err != nil {
		return nil, expanded, err
	}
	if binary {
		if err := validateBinaryRegexpPattern(rule); err != nil {
			return nil, expanded, err
		}
	}
	if expanded {
		// The case-fold rewrite can escape text the base grammar rejects
		// (an unmatched '{' becomes a quoted literal), so a malformed
		// interval would compile where the unexpanded admission errored.
		// Validate the source form too and keep its verdict; returning
		// expanded=false keeps the caller from retrying what already
		// carries the base verdict.
		srcRule, _, srcErr := regexpPatternWithPureMatchTypeExpanded(pat, pureMatchType, binary, false)
		if srcErr != nil {
			return nil, false, srcErr
		}
		if err := validateRegexp2SourceRepeatBounds(srcRule); err != nil {
			return nil, false, err
		}
	}
	if err := validateRegexp2SourceRepeatBounds(rule); err != nil {
		return nil, expanded, err
	}
	rule = strings.Clone(rule)
	lineMode := regexp2.UnixLines
	if regexpMatchTypeWideMultiline(pureMatchType) {
		lineMode = regexp2.WideTextLines
		if binary {
			lineMode = regexp2.WideBinaryLines
		}
	}
	// The shared classifier reads the original rule with the flag prefix
	// before the possessive rewrite obscures its flavor. The binary route
	// leaves \U escapes to the engine as literal text.
	classDialect := regexpclass.DialectRegexp2
	if binary {
		classDialect = regexpclass.DialectRegexp2Binary
	}
	engineRule, engineCaptureNames, err := regexp2DisambiguateRepeatedCaptureNames(rule)
	if err != nil {
		return nil, expanded, err
	}
	expression, err := translateRegexp2Pattern(engineRule, binary)
	if err != nil {
		return nil, expanded, err
	}
	if len(expression) > regexp2MaxTranslatedPatternBytes {
		return nil, expanded, regexp2InvalidInputf("translated regular expression pattern exceeds the maximum supported size of %d bytes", regexp2MaxTranslatedPatternBytes)
	}
	if binary {
		expression, err = encodeBinaryRegexpPattern(expression, binaryCaseFold)
		if err != nil {
			return nil, expanded, err
		}
		if len(expression) > regexp2MaxTranslatedPatternBytes {
			return nil, expanded, regexp2InvalidInputf("translated regular expression pattern exceeds the maximum supported size of %d bytes", regexp2MaxTranslatedPatternBytes)
		}
	}
	estimatedBytes := regexp2EstimatedMatcherBytes(len(engineRule), len(expression))
	if estimatedBytes > regexp2MaxCachedBytes {
		return nil, expanded, regexp2InvalidInputf("compiled regular expression exceeds the maximum supported cache size of %d bytes", regexp2MaxCachedBytes)
	}
	if int64(estimatedBytes) > regexp2MaxEvaluationMemoryBytes {
		return nil, expanded, regexp2InvalidInputf("compiled regular expression exceeds the maximum supported evaluation size of %d bytes", regexp2MaxEvaluationMemoryBytes)
	}
	tree, _, release, err := regexp2PrepareExpression(expression)
	if err != nil {
		return nil, expanded, err
	}
	defer release()
	// The cheap size verdicts and the engine's own parse gate ran above, so
	// classification (which never fails) executes only for admitted
	// patterns and inside the reserved compilation budget. Keep classifying
	// the original rule: POSIX translation changes membership, not the
	// multiline start policy.
	lineMask := lineMode != regexp2.UnixLines &&
		regexpclass.Classify(rule, classDialect).SuppressCRLFInterior()
	userGroupToEngine, groupName, err := regexp2CaptureMapping(pat, engineCaptureNames, tree)
	if err != nil {
		return nil, expanded, err
	}
	_, err = compileRegexp2Expression(expression, userGroupToEngine, lineMode, lineMask)
	if err != nil {
		return nil, expanded, err
	}

	matcher := &regexp2Matcher{
		re:                nil,
		expression:        expression,
		rule:              engineRule,
		binary:            binary,
		hasGrapheme:       !binary && regexp2PatternHasGrapheme(pat),
		lineMode:          lineMode,
		lineMask:          lineMask,
		userGroupToEngine: userGroupToEngine,
		groupName:         groupName,
		estimatedBytes:    estimatedBytes,
	}
	return matcher, expanded, nil
}

func regexp2EstimatedMatcherBytes(patternBytes, expressionBytes int) int {
	// regexp2 stores the source, code and character sets. The multiplier is a
	// conservative admission estimate; it is deliberately used for cache
	// admission only, while the independent expression limit bounds transient
	// compiler allocations.
	return 64<<10 + 16*(patternBytes+expressionBytes)
}

func regexp2PrepareExpression(
	expression string,
) (*regexp2syntax.RegexTree, *regexp2syntax.Code, func(), error) {
	compileBudget := int64(64<<10) + int64(len(expression))*8
	if compileBudget > int64(regexp2MaxEvaluationMemoryBytes) {
		return nil, nil, nil, regexp2InvalidInputf("compiled regular expression exceeds the maximum supported evaluation size of %d bytes", regexp2MaxEvaluationMemoryBytes)
	}
	reserved, err := acquireRegexp2SubjectBudget(0, compileBudget)
	if err != nil {
		return nil, nil, nil, err
	}
	release := func() {
		if reserved != 0 {
			regexp2ActiveSubjectBytes.Add(-reserved)
			reserved = 0
		}
	}
	tree, code, err := parseRegexp2Expression(expression, regexp2syntax.RE2)
	if err != nil {
		release()
		return nil, nil, nil, err
	}
	return tree, code, release, nil
}

// Callers reserve their own compile budget before parsing. ICU keeps its
// subject allowance through compilation, JSON Schema uses a separate pool.
func parseRegexp2Expression(
	expression string, options regexp2syntax.RegexOptions,
) (*regexp2syntax.RegexTree, *regexp2syntax.Code, error) {
	tree, err := regexp2syntax.Parse(expression, options)
	if err != nil {
		return nil, nil, err
	}
	code, err := regexp2syntax.Write(tree)
	if err != nil {
		return nil, nil, err
	}
	if err := validateRegexp2CodeBudget(code); err != nil {
		return nil, nil, err
	}
	return tree, code, nil
}

func validateRegexp2CodeBudget(code *regexp2syntax.Code) error {
	if code == nil {
		return regexp2InternalErrorf("regular expression compiler returned no code")
	}
	if code.TrackCount > regexp2MaxTrackCount {
		return regexp2InvalidInputf("regular expression backtracking state exceeds the maximum supported size")
	}
	for i := 0; i < len(code.Codes); {
		op := regexp2syntax.InstOp(code.Codes[i]) & regexp2syntax.Mask
		size := regexp2OpcodeSize(op)
		if i+size > len(code.Codes) {
			return regexp2InternalErrorf("regular expression compiler returned truncated code")
		}
		if regexp2OpcodeHasRepeatLimit(op) && code.Codes[i+size-1] != int(regexp2InfiniteRepeat) &&
			code.Codes[i+size-1] > regexp2MaxRepeatCount {
			return regexp2InvalidInputf("regular expression repetition exceeds the maximum supported count of %d", regexp2MaxRepeatCount)
		}
		if op == regexp2syntax.Setcount && code.Codes[i+1] < 1-regexp2MaxRepeatCount {
			return regexp2InvalidInputf("regular expression repetition exceeds the maximum supported count of %d", regexp2MaxRepeatCount)
		}
		i += size
	}
	if _, err := regexp2NullableRepeatStateBudget(code); err != nil {
		return err
	}
	return nil
}

const regexp2InfiniteRepeat = 1<<31 - 1

func regexp2OpcodeSize(op regexp2syntax.InstOp) int {
	switch op & regexp2syntax.Mask {
	case regexp2syntax.Onerep, regexp2syntax.Notonerep, regexp2syntax.Setrep,
		regexp2syntax.Oneloop, regexp2syntax.Notoneloop, regexp2syntax.Setloop,
		regexp2syntax.Onelazy, regexp2syntax.Notonelazy, regexp2syntax.Setlazy,
		regexp2syntax.Capturemark, regexp2syntax.Branchcount, regexp2syntax.Lazybranchcount:
		return 3
	case regexp2syntax.One, regexp2syntax.Notone, regexp2syntax.Multi,
		regexp2syntax.Ref, regexp2syntax.Testref, regexp2syntax.Goto,
		regexp2syntax.Nullcount, regexp2syntax.Setcount, regexp2syntax.Lazybranch,
		regexp2syntax.Branchmark, regexp2syntax.Lazybranchmark, regexp2syntax.Prune,
		regexp2syntax.Set:
		return 2
	default:
		return 1
	}
}

func regexp2OpcodeHasRepeatLimit(op regexp2syntax.InstOp) bool {
	switch op & regexp2syntax.Mask {
	case regexp2syntax.Onerep, regexp2syntax.Notonerep, regexp2syntax.Setrep,
		regexp2syntax.Oneloop, regexp2syntax.Notoneloop, regexp2syntax.Setloop,
		regexp2syntax.Onelazy, regexp2syntax.Notonelazy, regexp2syntax.Setlazy,
		regexp2syntax.Branchcount, regexp2syntax.Lazybranchcount:
		return true
	default:
		return false
	}
}

type regexp2Repeat struct {
	bodyStart      int
	bodyEnd        int
	maximum        int64
	infinite       bool
	nullable       bool
	assertionScope int
	captureCount   int64
}

func regexp2NullableRepeatStateBudget(code *regexp2syntax.Code) (int64, error) {
	repeats, err := regexp2CollectRepeats(code)
	if err != nil {
		return 0, err
	}
	return regexp2RepeatStateBudget(repeats, 0)
}

func regexp2RepeatStateBudget(repeats []regexp2Repeat, subjectRunes int64) (int64, error) {
	stateBudget := int64(0)
	for i := range repeats {
		if regexp2RepeatHasParent(repeats, i) {
			continue
		}
		cost, ok := regexp2RepeatCost(repeats, i, subjectRunes)
		if !ok || cost > regexp2MaxNullableRepeatStates-stateBudget {
			return 0, regexp2InvalidInputf("nested nullable repetition exceeds the maximum supported state count of %d", regexp2MaxNullableRepeatStates)
		}
		stateBudget += cost
	}
	if stateBudget == 0 {
		stateBudget = 1
	}
	return stateBudget, nil
}

func regexp2CollectRepeats(code *regexp2syntax.Code) ([]regexp2Repeat, error) {
	repeats := make([]regexp2Repeat, 0, 4)
	for i := 0; i < len(code.Codes); {
		op := regexp2syntax.InstOp(code.Codes[i]) & regexp2syntax.Mask
		size := regexp2OpcodeSize(op)
		if i+size > len(code.Codes) {
			return nil, regexp2InternalErrorf("regular expression compiler returned truncated code")
		}
		if op == regexp2syntax.Branchcount || op == regexp2syntax.Branchmark ||
			op == regexp2syntax.Lazybranchcount || op == regexp2syntax.Lazybranchmark {
			if i+1 >= len(code.Codes) {
				return nil, regexp2InternalErrorf("regular expression compiler returned an invalid repetition target")
			}
			bodyStart := code.Codes[i+1]
			if bodyStart < 0 {
				return nil, regexp2InternalErrorf("regular expression compiler returned an invalid repetition body")
			}
			if bodyStart < i {
				maximum, infinite := regexp2RepeatedMaximum(code, i, op, bodyStart)
				nullable := !regexp2RepeatBodyAlwaysConsumes(code, bodyStart, i)
				if nullable && (infinite || maximum > regexp2MaxNullableRepeatCount) {
					return nil, regexp2InvalidInputf("regular expression nullable repetition exceeds the maximum supported count of %d", regexp2MaxNullableRepeatCount)
				}
				if infinite || maximum > 0 {
					repeats = append(repeats, regexp2Repeat{
						bodyStart: bodyStart,
						bodyEnd:   i,
						maximum:   maximum,
						infinite:  infinite,
						nullable:  nullable,
					})
				}
			}
		}
		i += size
	}
	scopes := regexp2AssertionScopes(code)
	for i := range repeats {
		repeats[i].assertionScope = regexp2InnermostAssertionScope(scopes, repeats[i].bodyStart, repeats[i].bodyEnd)
	}
	return repeats, nil
}

type regexp2AssertionScope struct {
	start int
	end   int
}

func regexp2AssertionScopes(code *regexp2syntax.Code) []regexp2AssertionScope {
	scopes := make([]regexp2AssertionScope, 0, 2)
	for pos := 0; pos < len(code.Codes); {
		op := regexp2syntax.InstOp(code.Codes[pos]) & regexp2syntax.Mask
		size := regexp2OpcodeSize(op)
		if pos+size > len(code.Codes) {
			break
		}
		if op == regexp2syntax.Setjump {
			if end, ok := regexp2ZeroWidthAssertionEnd(code, pos, len(code.Codes)); ok {
				scopes = append(scopes, regexp2AssertionScope{start: pos, end: end})
			}
		}
		pos += size
	}
	return scopes
}

func regexp2InnermostAssertionScope(scopes []regexp2AssertionScope, start, end int) int {
	best := -1
	bestWidth := int(^uint(0) >> 1)
	for i, scope := range scopes {
		if scope.start <= start && end <= scope.end && scope.end-scope.start < bestWidth {
			best = i
			bestWidth = scope.end - scope.start
		}
	}
	return best
}

func regexp2RepeatHasParent(repeats []regexp2Repeat, child int) bool {
	for i := range repeats {
		if i == child {
			continue
		}
		if repeats[i].bodyStart <= repeats[child].bodyStart &&
			repeats[child].bodyEnd <= repeats[i].bodyEnd &&
			(repeats[i].bodyStart < repeats[child].bodyStart || repeats[child].bodyEnd < repeats[i].bodyEnd) {
			return true
		}
	}
	return false
}

func regexp2RepeatCost(repeats []regexp2Repeat, parent int, subjectRunes int64) (int64, bool) {
	maximum := regexp2RepeatExecutionMaximum(repeats[parent], subjectRunes)
	if maximum <= 0 {
		return 0, false
	}
	cost := int64(0)
	if repeats[parent].nullable {
		cost = 1
	}
	for i := range repeats {
		if i == parent || !regexp2RepeatDirectChild(repeats, parent, i) {
			continue
		}
		childCost, ok := regexp2RepeatCost(repeats, i, subjectRunes)
		if !ok {
			return 0, false
		}
		if childCost == 0 {
			continue
		}
		if repeats[parent].nullable {
			if childCost > regexp2MaxNullableRepeatStates-cost {
				return 0, false
			}
			cost += childCost
			continue
		}
		if !repeats[i].nullable && repeats[parent].assertionScope == repeats[i].assertionScope {
			if childCost > regexp2MaxNullableRepeatStates-cost {
				return 0, false
			}
			cost += childCost
			continue
		}
		if childCost > regexp2MaxNullableRepeatStates/maximum {
			return 0, false
		}
		childCost *= maximum
		if childCost > regexp2MaxNullableRepeatStates-cost {
			return 0, false
		}
		cost += childCost
	}
	if cost == 0 {
		return 0, true
	}
	if repeats[parent].nullable && cost > regexp2MaxNullableRepeatStates/maximum {
		return 0, false
	}
	if repeats[parent].nullable {
		return maximum * cost, true
	}
	return cost, true
}

func regexp2CaptureHistoryBudget(repeats []regexp2Repeat, subjectRunes int64) (int64, error) {
	totalEntries := int64(0)
	for i := range repeats {
		if regexp2RepeatHasParent(repeats, i) {
			continue
		}
		entries, ok := regexp2RepeatCaptureHistoryCost(repeats, i, subjectRunes)
		if !ok || entries > regexp2MaxEvaluationMemoryBytes/regexp2CaptureHistoryBytes-totalEntries {
			return 0, regexp2InvalidInputf("regular expression evaluation exceeds the maximum supported memory of %d bytes", regexp2MaxEvaluationMemoryBytes)
		}
		totalEntries += entries
	}
	return totalEntries * regexp2CaptureHistoryBytes, nil
}

func regexp2RepeatCaptureHistoryCost(
	repeats []regexp2Repeat,
	parent int,
	subjectRunes int64,
) (int64, bool) {
	maximum := regexp2RepeatExecutionMaximum(repeats[parent], subjectRunes)
	if maximum <= 0 {
		return 0, false
	}
	captureCount := repeats[parent].captureCount
	entryLimit := int64(regexp2MaxEvaluationMemoryBytes / regexp2CaptureHistoryBytes)
	if captureCount > entryLimit/maximum {
		return 0, false
	}
	total := captureCount * maximum
	for i := range repeats {
		if i == parent || !regexp2RepeatDirectChild(repeats, parent, i) {
			continue
		}
		childCost, ok := regexp2RepeatCaptureHistoryCost(repeats, i, subjectRunes)
		if !ok {
			return 0, false
		}
		if !repeats[parent].nullable && !repeats[i].nullable &&
			repeats[parent].assertionScope == repeats[i].assertionScope {
			if childCost > entryLimit-total {
				return 0, false
			}
		} else {
			if childCost > (entryLimit-total)/maximum {
				return 0, false
			}
			childCost *= maximum
		}
		if childCost > entryLimit-total {
			return 0, false
		}
		total += childCost
	}
	return total, true
}

func regexp2RepeatExecutionMaximum(repeat regexp2Repeat, subjectRunes int64) int64 {
	if repeat.infinite {
		return subjectRunes + 1
	}
	return repeat.maximum
}

func regexp2RepeatCaptureCount(
	code *regexp2syntax.Code,
	repeats []regexp2Repeat,
	parent int,
) int64 {
	start, end := repeats[parent].bodyStart, repeats[parent].bodyEnd
	count := int64(0)
	for pos := start; pos < end; {
		op := regexp2syntax.InstOp(code.Codes[pos]) & regexp2syntax.Mask
		size := regexp2OpcodeSize(op)
		if pos+size > end || pos+size > len(code.Codes) {
			return count
		}
		nested := false
		for i := range repeats {
			if i == parent {
				continue
			}
			if repeats[parent].bodyStart <= repeats[i].bodyStart &&
				repeats[i].bodyEnd <= repeats[parent].bodyEnd &&
				(repeats[parent].bodyStart < repeats[i].bodyStart || repeats[i].bodyEnd < repeats[parent].bodyEnd) &&
				repeats[i].bodyStart <= pos && pos < repeats[i].bodyEnd {
				nested = true
				break
			}
		}
		if op == regexp2syntax.Capturemark && !nested {
			count++
		}
		pos += size
	}
	return count
}

func regexp2RepeatDirectChild(
	repeats []regexp2Repeat,
	parent, child int,
) bool {
	if repeats[parent].bodyStart > repeats[child].bodyStart ||
		repeats[child].bodyEnd > repeats[parent].bodyEnd || parent == child {
		return false
	}
	for i := range repeats {
		if i == parent || i == child {
			continue
		}
		if repeats[parent].bodyStart <= repeats[i].bodyStart &&
			repeats[i].bodyEnd <= repeats[parent].bodyEnd &&
			repeats[i].bodyStart <= repeats[child].bodyStart &&
			repeats[child].bodyEnd <= repeats[i].bodyEnd &&
			(repeats[i].bodyStart < repeats[child].bodyStart || repeats[child].bodyEnd < repeats[i].bodyEnd) {
			return false
		}
	}
	return true
}

func regexp2RepeatedMaximum(
	code *regexp2syntax.Code,
	branchIndex int,
	op regexp2syntax.InstOp,
	bodyStart int,
) (int64, bool) {
	if op == regexp2syntax.Branchmark || op == regexp2syntax.Lazybranchmark {
		return 0, true
	}
	limit := int64(code.Codes[branchIndex+2])
	if limit == regexp2InfiniteRepeat {
		return 0, true
	}
	minimum := int64(0)
	for i := regexp2PreviousOpcodeIndex(code, bodyStart); i >= 0; {
		previous := regexp2syntax.InstOp(code.Codes[i]) & regexp2syntax.Mask
		if previous == regexp2syntax.Setcount {
			minimum = int64(1 - code.Codes[i+1])
			break
		}
		if previous == regexp2syntax.Nullcount {
			break
		}
		if previous == regexp2syntax.Branchcount || previous == regexp2syntax.Branchmark ||
			previous == regexp2syntax.Lazybranchcount || previous == regexp2syntax.Lazybranchmark {
			break
		}
		i = regexp2PreviousOpcodeIndex(code, i)
	}
	return minimum + limit, false
}

func regexp2PreviousOpcodeIndex(code *regexp2syntax.Code, end int) int {
	previous := -1
	for i := 0; i < end && i < len(code.Codes); {
		previous = i
		size := regexp2OpcodeSize(regexp2syntax.InstOp(code.Codes[i]) & regexp2syntax.Mask)
		if i+size > end {
			break
		}
		i += size
	}
	return previous
}

func regexp2RepeatBodyAlwaysConsumes(code *regexp2syntax.Code, start, end int) bool {
	visited := make(map[int]struct{}, end-start)
	stack := []int{start}
	for len(stack) > 0 {
		pos := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if pos >= end {
			// A zero-cost path reached the loop exit, so the body is
			// nullable. This is the property that makes an unbounded
			// runner stack possible.
			return false
		}
		if pos < start || pos >= len(code.Codes) {
			continue
		}
		if _, ok := visited[pos]; ok {
			continue
		}
		visited[pos] = struct{}{}
		op := regexp2syntax.InstOp(code.Codes[pos]) & regexp2syntax.Mask
		size := regexp2OpcodeSize(op)
		if pos+size > end || pos+size > len(code.Codes) {
			return false
		}
		stack = append(stack, regexp2ZeroCostSuccessors(code, pos, end, op, size)...)
	}
	return true
}

func regexp2ZeroCostSuccessors(
	code *regexp2syntax.Code,
	pos, end int,
	op regexp2syntax.InstOp,
	size int,
) []int {
	next := pos + size
	toEnd := func(target int) int {
		if target >= end {
			return end
		}
		return target
	}
	switch op {
	case regexp2syntax.One, regexp2syntax.Notone, regexp2syntax.Set,
		regexp2syntax.Onerep, regexp2syntax.Notonerep, regexp2syntax.Setrep:
		if op == regexp2syntax.Onerep || op == regexp2syntax.Notonerep || op == regexp2syntax.Setrep {
			if code.Codes[pos+2] == 0 {
				return []int{next}
			}
		}
		return nil
	case regexp2syntax.Multi:
		if code.Codes[pos+1] >= 0 && code.Codes[pos+1] < len(code.Strings) &&
			len(code.Strings[code.Codes[pos+1]]) == 0 {
			return []int{next}
		}
		return nil
	case regexp2syntax.Oneloop, regexp2syntax.Notoneloop,
		regexp2syntax.Setloop, regexp2syntax.Onelazy,
		regexp2syntax.Notonelazy, regexp2syntax.Setlazy:
		// The operand is a rune or set index, not a jump target. The
		// remaining portion of a primitive loop may match zero runes.
		return []int{next}
	case regexp2syntax.Lazybranch, regexp2syntax.Branchmark,
		regexp2syntax.Lazybranchmark, regexp2syntax.Branchcount,
		regexp2syntax.Lazybranchcount:
		result := []int{next}
		if pos+1 < len(code.Codes) {
			result = append(result, toEnd(code.Codes[pos+1]))
		}
		return result
	case regexp2syntax.Goto:
		if pos+1 < len(code.Codes) {
			return []int{toEnd(code.Codes[pos+1])}
		}
		return []int{end}
	case regexp2syntax.Setjump:
		if target, ok := regexp2ZeroWidthAssertionEnd(code, pos, end); ok {
			return []int{target}
		}
		return []int{next}
	case regexp2syntax.Nothing, regexp2syntax.Stop:
		return nil
	default:
		// Capture, anchors, backreferences, and runner bookkeeping do
		// not prove that input is consumed. Keeping the zero-cost edge
		// is conservative for admission and safe for normal consuming
		// alternatives, which have their own positive-cost opcode.
		return []int{next}
	}
}

func regexp2ZeroWidthAssertionEnd(code *regexp2syntax.Code, start, end int) (int, bool) {
	setjumpSize := regexp2OpcodeSize(regexp2syntax.InstOp(code.Codes[start]) & regexp2syntax.Mask)
	markerPos := start + setjumpSize
	if markerPos >= end || markerPos >= len(code.Codes) ||
		regexp2syntax.InstOp(code.Codes[markerPos])&regexp2syntax.Mask != regexp2syntax.Setmark {
		return 0, false
	}

	nestedSetjumps := 0
	for pos := markerPos + regexp2OpcodeSize(regexp2syntax.Setmark); pos < end; {
		op := regexp2syntax.InstOp(code.Codes[pos]) & regexp2syntax.Mask
		size := regexp2OpcodeSize(op)
		if pos+size > end || pos+size > len(code.Codes) {
			return 0, false
		}
		switch op {
		case regexp2syntax.Setjump:
			nestedSetjumps++
		case regexp2syntax.Forejump:
			if nestedSetjumps > 0 {
				nestedSetjumps--
			}
		case regexp2syntax.Getmark:
			if nestedSetjumps == 0 {
				next := pos + size
				if next < end && next < len(code.Codes) &&
					regexp2syntax.InstOp(code.Codes[next])&regexp2syntax.Mask == regexp2syntax.Forejump {
					return next + regexp2OpcodeSize(regexp2syntax.Forejump), true
				}
			}
		}
		pos += size
	}
	return 0, false
}

// Only the repeat and capture counts depend on the instruction stream.
// Keep the budget inputs independent of the executable program and its tables.
type regexp2EvaluationPlan struct {
	trackCount, capsize int
	repeats             []regexp2Repeat
}

func newRegexp2EvaluationPlan(code *regexp2syntax.Code) (regexp2EvaluationPlan, error) {
	repeats, err := regexp2CollectRepeats(code)
	if err != nil {
		return regexp2EvaluationPlan{}, err
	}
	for i := range repeats {
		repeats[i].captureCount = regexp2RepeatCaptureCount(code, repeats, i)
	}
	return regexp2EvaluationPlan{trackCount: code.TrackCount, capsize: code.Capsize, repeats: repeats}, nil
}

func regexp2EvaluationMemoryBudget(
	code *regexp2syntax.Code,
	subjectRunes int,
	compiledBytes int,
) (int64, error) {
	if code == nil || subjectRunes < 0 || compiledBytes < 0 {
		return 0, regexp2InvalidInputf("invalid regular expression evaluation budget")
	}
	plan, err := newRegexp2EvaluationPlan(code)
	if err != nil {
		return 0, err
	}
	return plan.memoryBudget(subjectRunes, compiledBytes)
}

func (plan regexp2EvaluationPlan) memoryBudget(subjectRunes, compiledBytes int) (int64, error) {
	trackCount := plan.trackCount
	if trackCount < 1 {
		trackCount = 1
	}
	if trackCount > regexp2MaxTrackCount {
		return 0, regexp2InvalidInputf("regular expression backtracking state exceeds the maximum supported size")
	}
	states := int64(subjectRunes+1) * int64(trackCount)
	if states > regexp2MaxEvaluationStates {
		return 0, regexp2InvalidInputf("regular expression evaluation exceeds the maximum supported backtracking state")
	}
	nullableStates, err := regexp2RepeatStateBudget(plan.repeats, int64(subjectRunes))
	if err != nil {
		return 0, err
	}
	captureHistoryBytes, err := regexp2CaptureHistoryBudget(plan.repeats, int64(subjectRunes))
	if err != nil {
		return 0, err
	}
	compiled := int64(compiledBytes)
	if compiled < 64<<10 {
		compiled = 64 << 10
	}
	runnerBytes := states * regexp2RunnerBytesPerState
	nullableRunnerBytes := nullableStates * regexp2NullableBytesPerState
	captureBytes := int64(plan.capsize+1) * 32
	total := compiled + runnerBytes + nullableRunnerBytes + captureHistoryBytes + captureBytes
	if total > regexp2MaxEvaluationMemoryBytes {
		return 0, regexp2InvalidInputf("regular expression evaluation exceeds the maximum supported memory of %d bytes", regexp2MaxEvaluationMemoryBytes)
	}
	return total, nil
}

func regexp2EvaluationBudget(matcher *regexp2Matcher) int64 {
	if matcher != nil && matcher.evaluationBytes > 0 {
		return matcher.evaluationBytes
	}
	budget := int64(regexp2MaxEvaluationMemoryBytes)
	if matcher != nil && int64(matcher.estimatedBytes) > budget {
		budget = int64(matcher.estimatedBytes)
	}
	return budget
}

func compileRegexp2Expression(
	expression string,
	userGroupToEngine []int,
	lineMode regexp2.LineMode,
	lineMask bool,
) (*regexp2.Regexp, error) {
	return compileRegexp2ExpressionWithOptions(expression, regexp2.RE2, userGroupToEngine, lineMode, lineMask)
}

func compileRegexp2ExpressionWithOptions(
	expression string,
	options regexp2.RegexOptions,
	userGroupToEngine []int,
	lineMode regexp2.LineMode,
	lineMask bool,
) (*regexp2.Regexp, error) {
	if len(userGroupToEngine) > 0 {
		expression = remapRegexp2Backreferences(expression, userGroupToEngine)
	}
	re, err := regexp2.Compile(expression, options)
	if err != nil {
		return nil, err
	}
	re.MatchTimeout = regexp2MatchTimeout
	if lineMode != 0 || lineMask {
		re.SetLinePolicy(lineMode, lineMask)
	}
	return re, nil
}

func (m *regexp2Matcher) forSubject(subject string) (*regexp2Matcher, error) {
	if m == nil {
		return nil, regexp2InternalErrorf("nil regular expression matcher")
	}
	if err := validateRegexp2Subject(subject); err != nil {
		return nil, err
	}
	expression := m.expression
	var err error
	if m.hasGrapheme {
		graphemePattern, err := regexp2GraphemePatternForSubject(subject)
		if err != nil {
			return nil, err
		}
		expression, err = translateRegexp2PatternWithGrapheme(m.rule, m.binary, graphemePattern)
		if err != nil {
			return nil, err
		}
	}
	if len(expression) > regexp2MaxTranslatedPatternBytes {
		return nil, regexp2InvalidInputf("translated regular expression pattern exceeds the maximum supported size of %d bytes", regexp2MaxTranslatedPatternBytes)
	}
	_, code, release, err := regexp2PrepareExpression(expression)
	if err != nil {
		return nil, err
	}
	compiledBytes := regexp2EstimatedMatcherBytes(len(m.rule), len(expression))
	evaluationBytes, err := regexp2EvaluationMemoryBudget(
		code, utf8.RuneCountInString(subject), compiledBytes)
	if err != nil {
		release()
		return nil, err
	}
	re, err := compileRegexp2Expression(expression, m.userGroupToEngine, m.lineMode, m.lineMask)
	if err != nil {
		release()
		return nil, err
	}
	return &regexp2Matcher{
		re:                re,
		expression:        expression,
		rule:              m.rule,
		binary:            m.binary,
		hasGrapheme:       false,
		lineMode:          m.lineMode,
		lineMask:          m.lineMask,
		userGroupToEngine: m.userGroupToEngine,
		groupName:         m.groupName,
		estimatedBytes:    compiledBytes,
		evaluationBytes:   evaluationBytes,
		releaseBudget:     release,
	}, nil
}

func (m *regexp2Matcher) release() {
	if m == nil {
		return
	}
	m.mu.Lock()
	releaseBudget := m.releaseBudget
	m.re = nil
	m.releaseBudget = nil
	m.mu.Unlock()
	if releaseBudget != nil {
		releaseBudget()
	}
}

func regexp2MatchError(err error) error {
	if err == nil {
		return nil
	}
	// regexp2 includes the complete subject in its timeout error. Do not expose
	// or retain user data in a SQL error; all runtime failures are intentionally
	// collapsed to a bounded diagnostic.
	if strings.Contains(err.Error(), "match timeout") {
		return regexp2InvalidInputf("regexp match timed out")
	}
	return regexp2InternalErrorf("regexp match failed")
}

func validateRegexp2Subject(str string) error {
	if len(str) > regexp2MaxSubjectBytes {
		return regexp2InvalidInputf("regular expression subject exceeds the maximum supported size of %d bytes", regexp2MaxSubjectBytes)
	}
	return nil
}

type regexp2Input struct {
	value       string
	runes       []rune
	byteOffsets []int
	budget      int64
}

func acquireRegexp2BudgetFrom(counter *atomic.Int64, limit int64, budget int64) (int64, error) {
	if budget < 0 || budget > limit {
		return 0, regexp2InvalidInputf("regular expression subject exceeds the maximum active memory budget")
	}
	for {
		active := counter.Load()
		if active+budget > limit {
			return 0, regexp2InvalidInputf("regular expression evaluation exceeds the maximum active memory budget")
		}
		if counter.CompareAndSwap(active, active+budget) {
			return budget, nil
		}
	}
}

func acquireRegexp2SubjectBudget(valueBytes int, evaluationBytes int64) (int64, error) {
	// The runner needs a rune slice and the offset table needs one machine word
	// per rune. Reserve a conservative fixed multiplier before constructing
	// either, and reserve the compiler/runner allowance before compiling the
	// per-evaluation regexp, so concurrent ICU evaluations have a bounded
	// aggregate footprint.
	if evaluationBytes < 0 {
		return 0, regexp2InvalidInputf("invalid regular expression evaluation budget")
	}
	budget := int64(valueBytes)*16 + 64<<10 + evaluationBytes
	return acquireRegexp2BudgetFrom(&regexp2ActiveSubjectBytes, regexp2MaxActiveSubjectBytes, budget)
}

func newRegexp2Input(value string, binary bool, evaluationBytes int64) (*regexp2Input, error) {
	budget, err := acquireRegexp2SubjectBudget(len(value), evaluationBytes)
	if err != nil {
		return nil, err
	}
	input := &regexp2Input{
		value:  value,
		runes:  []rune(value),
		budget: budget,
	}
	if binary {
		input.byteOffsets = make([]int, len(input.runes)+1)
		for i := range input.runes {
			input.byteOffsets[i] = i
		}
		input.byteOffsets[len(input.runes)] = len(input.runes)
		return input, nil
	}
	input.byteOffsets = make([]int, len(input.runes)+1)
	runeIndex := 0
	for byteOffset := range value {
		input.byteOffsets[runeIndex] = byteOffset
		runeIndex++
	}
	input.byteOffsets[runeIndex] = len(value)
	return input, nil
}

func (input *regexp2Input) release() {
	if input == nil || input.budget == 0 {
		return
	}
	regexp2ActiveSubjectBytes.Add(-input.budget)
	input.value = ""
	input.runes = nil
	input.byteOffsets = nil
	input.budget = 0
}

func (input *regexp2Input) runeIndexAtByte(byteOffset int) int {
	if byteOffset <= 0 {
		return 0
	}
	if byteOffset >= len(input.value) {
		return len(input.runes)
	}
	return utf8.RuneCountInString(input.value[:byteOffset])
}

func (input *regexp2Input) byteOffsetAtRune(runeOffset int) int {
	if runeOffset <= 0 {
		return 0
	}
	if runeOffset >= len(input.byteOffsets) {
		return input.byteOffsets[len(input.byteOffsets)-1]
	}
	return input.byteOffsets[runeOffset]
}

func (m *regexp2Matcher) findAtOrAfter(input *regexp2Input, startRune int) (*regexp2.Match, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Executable regexps belong to this evaluation, so runner reuse retains
	// input only until the evaluation matcher is released.
	if startRune <= 0 {
		match, err := m.re.FindRunesMatch(input.runes)
		return match, regexp2MatchError(err)
	}
	if startRune > len(input.runes) {
		return nil, nil
	}
	match, err := m.re.FindRunesMatchStartingAt(input.runes, startRune)
	return match, regexp2MatchError(err)
}

func regexp2MatchIndices(input *regexp2Input, match *regexp2.Match) [2]int {
	if match == nil {
		return [2]int{}
	}
	start := input.byteOffsetAtRune(match.Index)
	end := input.byteOffsetAtRune(match.Index + match.Length)
	return [2]int{start, end}
}

func regexp2SubmatchIndices(matcher *regexp2Matcher, input *regexp2Input, match *regexp2.Match) []int {
	if match == nil {
		return nil
	}
	groupCount := match.GroupCount()
	if matcher != nil && len(matcher.userGroupToEngine) > 0 {
		groupCount = len(matcher.userGroupToEngine)
	}
	indices := make([]int, 0, groupCount*2)
	for userGroup := 0; userGroup < groupCount; userGroup++ {
		engineGroup := userGroup
		if matcher != nil && userGroup < len(matcher.userGroupToEngine) {
			engineGroup = matcher.userGroupToEngine[userGroup]
		}
		value := match.GroupByNumber(engineGroup)
		if value == nil || len(value.Captures) == 0 {
			indices = append(indices, -1, -1)
			continue
		}
		start := input.byteOffsetAtRune(value.Index)
		end := input.byteOffsetAtRune(value.Index + value.Length)
		indices = append(indices, start, end)
	}
	return indices
}

func (rs *regexpSet) regexp2MatchWithMatchType(
	matcher *regexp2Matcher,
	str string,
	subjectIsBinary bool,
	pureMatchType string,
) (bool, error) {
	if err := validateRegexp2Subject(str); err != nil {
		return false, err
	}
	searchSubject, _ := regexpSearchSubjectAndStart(str, 0, subjectIsBinary, pureMatchType)
	evaluationMatcher, err := matcher.forSubject(searchSubject)
	if err != nil {
		return false, err
	}
	input, err := newRegexp2Input(
		searchSubject, subjectIsBinary, regexp2EvaluationBudget(evaluationMatcher))
	if err != nil {
		evaluationMatcher.release()
		return false, err
	}
	defer input.release()
	defer evaluationMatcher.release()
	match, err := evaluationMatcher.findAtOrAfter(input, 0)
	return match != nil, err
}

func (rs *regexpSet) regexp2VisitMatchesAtOrAfterWithMatchTypeAndDeadline(
	matcher *regexp2Matcher,
	str string,
	startByte int,
	subjectIsBinary bool,
	pureMatchType string,
	limit int64,
	deadline time.Time,
	visit func(start, end int) error,
) (int64, error) {
	if err := validateRegexp2Subject(str); err != nil {
		return 0, err
	}
	searchSubject, searchStart := regexpSearchSubjectAndStart(
		str, startByte, subjectIsBinary, pureMatchType)
	evaluationMatcher, err := matcher.forSubject(searchSubject)
	if err != nil {
		return 0, err
	}
	input, err := newRegexp2Input(
		searchSubject, subjectIsBinary, regexp2EvaluationBudget(evaluationMatcher))
	if err != nil {
		evaluationMatcher.release()
		return 0, err
	}
	defer input.release()
	defer evaluationMatcher.release()
	visited := int64(0)
	nextStart := input.runeIndexAtByte(searchStart)
	for nextStart <= len(input.runes) {
		if time.Now().After(deadline) {
			return visited, regexp2InvalidInputf("regexp match timed out")
		}
		match, err := evaluationMatcher.findAtOrAfter(input, nextStart)
		if err != nil {
			return visited, err
		}
		if match == nil {
			break
		}
		span := regexp2MatchIndices(input, match)
		if err := visit(span[0], span[1]); err != nil {
			return visited, err
		}
		visited++
		if limit > 0 && visited >= limit {
			break
		}
		if match.Length == 0 {
			nextStart = match.Index + 1
		} else {
			nextStart = match.Index + match.Length
		}
	}
	return visited, nil
}

func (rs *regexpSet) regexp2VisitSubmatchesAtOrAfterWithMatchTypeAndDeadline(
	matcher *regexp2Matcher,
	str string,
	startByte int,
	subjectIsBinary bool,
	pureMatchType string,
	limit int64,
	deadline time.Time,
	visit func([]int) error,
) (int64, error) {
	if err := validateRegexp2Subject(str); err != nil {
		return 0, err
	}
	searchSubject, searchStart := regexpSearchSubjectAndStart(
		str, startByte, subjectIsBinary, pureMatchType)
	evaluationMatcher, err := matcher.forSubject(searchSubject)
	if err != nil {
		return 0, err
	}
	input, err := newRegexp2Input(
		searchSubject, subjectIsBinary, regexp2EvaluationBudget(evaluationMatcher))
	if err != nil {
		evaluationMatcher.release()
		return 0, err
	}
	defer input.release()
	defer evaluationMatcher.release()
	visited := int64(0)
	nextStart := input.runeIndexAtByte(searchStart)
	for nextStart <= len(input.runes) {
		if time.Now().After(deadline) {
			return visited, regexp2InvalidInputf("regexp match timed out")
		}
		match, err := evaluationMatcher.findAtOrAfter(input, nextStart)
		if err != nil {
			return visited, err
		}
		if match == nil {
			break
		}
		indices := regexp2SubmatchIndices(evaluationMatcher, input, match)
		if len(indices) < 2 {
			return visited, regexp2InternalErrorf("regexp match returned no whole-match span")
		}
		if err := visit(indices); err != nil {
			return visited, err
		}
		visited++
		if limit > 0 && visited >= limit {
			break
		}
		if match.Length == 0 {
			nextStart = match.Index + 1
		} else {
			nextStart = match.Index + match.Length
		}
	}
	return visited, nil
}

func (rs *regexpSet) regexp2NthMatchAtOrAfterWithMatchType(
	matcher *regexp2Matcher,
	str string,
	startByte int,
	subjectIsBinary bool,
	pureMatchType string,
	occurrence int64,
) ([2]int, bool, error) {
	return rs.regexp2NthMatchAtOrAfterWithMatchTypeAndDeadline(
		matcher, str, startByte, subjectIsBinary, pureMatchType, occurrence,
		time.Now().Add(regexp2MaxEvaluation))
}

func (rs *regexpSet) regexp2NthMatchAtOrAfterWithMatchTypeAndDeadline(
	matcher *regexp2Matcher,
	str string,
	startByte int,
	subjectIsBinary bool,
	pureMatchType string,
	occurrence int64,
	deadline time.Time,
) ([2]int, bool, error) {
	var selected [2]int
	visited, err := rs.regexp2VisitMatchesAtOrAfterWithMatchTypeAndDeadline(
		matcher, str, startByte, subjectIsBinary, pureMatchType, occurrence,
		deadline,
		func(start, end int) error {
			selected = [2]int{start, end}
			return nil
		})
	if err != nil {
		return [2]int{}, false, err
	}
	return selected, visited >= occurrence, nil
}

func (rs *regexpSet) regexp2NthSubmatchesAtOrAfterWithMatchTypeAndDeadline(
	matcher *regexp2Matcher,
	str string,
	startByte int,
	subjectIsBinary bool,
	pureMatchType string,
	occurrence int64,
	deadline time.Time,
) ([]int, bool, error) {
	var selected []int
	visited, err := rs.regexp2VisitSubmatchesAtOrAfterWithMatchTypeAndDeadline(
		matcher, str, startByte, subjectIsBinary, pureMatchType, occurrence,
		deadline,
		func(indices []int) error {
			selected = append(selected[:0], indices...)
			return nil
		})
	if err != nil {
		return nil, false, err
	}
	return selected, visited >= occurrence, nil
}

func (rs *regexpSet) regexp2ReplaceWithMatchType(
	pat, str, replacement string,
	pos, occurrence int64,
	subjectIsBinary bool,
	pureMatchType string,
) (string, error) {
	if err := validateRegexpPattern(pat); err != nil {
		return "", err
	}
	if err := validateRegexp2Subject(str); err != nil {
		return "", err
	}
	matcher, err := rs.getRegexp2MatcherWithMatchType(pat, pureMatchType, subjectIsBinary)
	if err != nil {
		return "", regexpCompileError("regexp_replace", pat, err)
	}
	startByte, ok := regexpSearchStartByte(str, pos, subjectIsBinary)
	if !ok {
		return "", regexp2InvalidInputf("regexp_replace: Index out of bounds in regular expression search. Search start position: %d, Search string length: %d", pos, regexpSubjectLength(str, subjectIsBinary))
	}
	if occurrence < 0 {
		return "", regexp2InvalidInputf("regexp_replace have Index out of bounds in regular expression search, return occurrence %d", occurrence)
	}
	if len(str) == 0 {
		return str, nil
	}
	if regexpReplacementNeedsExpansion(replacement) {
		return rs.regexp2ReplaceWithTemplate(
			matcher, pat, str, replacement, startByte, occurrence, subjectIsBinary,
			pureMatchType, regexpReplaceMaxResultBytes)
	}
	return rs.regexp2ReplaceLiteralWithLimit(
		matcher, str, replacement, startByte, occurrence, subjectIsBinary,
		pureMatchType, regexpReplaceMaxResultBytes)
}

func (rs *regexpSet) regexp2ReplaceLiteralWithLimit(
	matcher *regexp2Matcher,
	str, replacement string,
	startByte int,
	occurrence int64,
	subjectIsBinary bool,
	pureMatchType string,
	maxBytes int64,
) (string, error) {
	return rs.regexp2ReplaceLiteralWithLimitAndDeadline(
		matcher, str, replacement, startByte, occurrence, subjectIsBinary,
		pureMatchType, maxBytes, time.Now().Add(regexp2MaxEvaluation))
}

func (rs *regexpSet) regexp2ReplaceLiteralWithLimitAndDeadline(
	matcher *regexp2Matcher,
	str, replacement string,
	startByte int,
	occurrence int64,
	subjectIsBinary bool,
	pureMatchType string,
	maxBytes int64,
	deadline time.Time,
) (string, error) {
	if occurrence > 0 {
		match, found, err := rs.regexp2NthMatchAtOrAfterWithMatchTypeAndDeadline(
			matcher, str, startByte, subjectIsBinary, pureMatchType, occurrence, deadline)
		if err != nil {
			return "", err
		}
		if !found {
			return str, nil
		}
		var size uint64
		for _, part := range []int{match[0], len(replacement), len(str) - match[1]} {
			var addErr error
			size, addErr = regexpAddReplacementSize(size, part, maxBytes)
			if addErr != nil {
				return "", addErr
			}
		}
		var result strings.Builder
		result.Grow(int(size))
		if err := regexpWriteReplacementString(&result, str[:match[0]], maxBytes); err != nil {
			return "", err
		}
		if err := regexpWriteReplacementString(&result, replacement, maxBytes); err != nil {
			return "", err
		}
		if err := regexpWriteReplacementString(&result, str[match[1]:], maxBytes); err != nil {
			return "", err
		}
		return result.String(), nil
	}

	var size uint64
	last := 0
	matched := false
	_, err := rs.regexp2VisitMatchesAtOrAfterWithMatchTypeAndDeadline(
		matcher, str, startByte, subjectIsBinary, pureMatchType, 0,
		deadline,
		func(start, end int) error {
			var addErr error
			size, addErr = regexpAddReplacementSize(size, start-last, maxBytes)
			if addErr != nil {
				return addErr
			}
			size, addErr = regexpAddReplacementSize(size, len(replacement), maxBytes)
			if addErr != nil {
				return addErr
			}
			last = end
			matched = true
			return nil
		})
	if err != nil {
		return "", err
	}
	if !matched {
		return str, nil
	}
	var addErr error
	size, addErr = regexpAddReplacementSize(size, len(str)-last, maxBytes)
	if addErr != nil {
		return "", addErr
	}
	var result strings.Builder
	result.Grow(int(size))
	last = 0
	_, err = rs.regexp2VisitMatchesAtOrAfterWithMatchTypeAndDeadline(
		matcher, str, startByte, subjectIsBinary, pureMatchType, 0,
		deadline,
		func(start, end int) error {
			if err := regexpWriteReplacementString(&result, str[last:start], maxBytes); err != nil {
				return err
			}
			if err := regexpWriteReplacementString(&result, replacement, maxBytes); err != nil {
				return err
			}
			last = end
			return nil
		})
	if err != nil {
		return "", err
	}
	if err := regexpWriteReplacementString(&result, str[last:], maxBytes); err != nil {
		return "", err
	}
	if uint64(result.Len()) != size {
		return "", regexp2InternalErrorf("regexp_replace: output size changed during replacement")
	}
	return result.String(), nil
}

func (rs *regexpSet) regexp2ReplaceWithTemplate(
	matcher *regexp2Matcher,
	pat, str, replacement string,
	startByte int,
	occurrence int64,
	subjectIsBinary bool,
	pureMatchType string,
	maxBytes int64,
) (string, error) {
	deadline := time.Now().Add(regexp2MaxEvaluation)
	if occurrence > 0 {
		indices, found, err := rs.regexp2NthSubmatchesAtOrAfterWithMatchTypeAndDeadline(
			matcher, str, startByte, subjectIsBinary, pureMatchType, occurrence, deadline)
		if err != nil {
			return "", err
		}
		if !found {
			return str, nil
		}
		template, err := rs.getRegexpReplacementTemplate(
			replacement, matcher, regexpReplacementCacheKey(pat, pureMatchType, subjectIsBinary))
		if err != nil {
			return "", err
		}
		if !template.hasGroups {
			return rs.regexp2ReplaceLiteralWithLimitAndDeadline(
				matcher, str, regexpReplacementLiteral(template), startByte,
				occurrence, subjectIsBinary, pureMatchType, maxBytes, deadline)
		}
		return regexpReplaceSingleTemplate(str, indices, template, maxBytes)
	}

	upperBound, bounded := regexpReplaceOutputUpperBound(len(str), len(replacement))
	if bounded && upperBound <= uint64(maxBytes/2) {
		var result strings.Builder
		last := 0
		parsed := false
		var template regexpReplacementTemplate
		_, err := rs.regexp2VisitSubmatchesAtOrAfterWithMatchTypeAndDeadline(
			matcher, str, startByte, subjectIsBinary, pureMatchType, 0,
			deadline,
			func(indices []int) error {
				if !parsed {
					var parseErr error
					template, parseErr = rs.getRegexpReplacementTemplate(
						replacement, matcher, regexpReplacementCacheKey(pat, pureMatchType, subjectIsBinary))
					if parseErr != nil {
						return parseErr
					}
					result.Grow(min(len(str), 64<<10))
					parsed = true
				}
				if err := regexpWriteReplacementString(&result, str[last:indices[0]], maxBytes); err != nil {
					return err
				}
				if err := regexpWriteTemplate(&result, str, indices, template, maxBytes); err != nil {
					return err
				}
				last = indices[1]
				return nil
			})
		if err != nil {
			return "", err
		}
		if !parsed {
			return str, nil
		}
		if err := regexpWriteReplacementString(&result, str[last:], maxBytes); err != nil {
			return "", err
		}
		return result.String(), nil
	}

	var template regexpReplacementTemplate
	var size uint64
	last := 0
	parsed := false
	found := false
	_, err := rs.regexp2VisitSubmatchesAtOrAfterWithMatchTypeAndDeadline(
		matcher, str, startByte, subjectIsBinary, pureMatchType, 0,
		deadline,
		func(indices []int) error {
			if !parsed {
				var parseErr error
				template, parseErr = rs.getRegexpReplacementTemplate(
					replacement, matcher, regexpReplacementCacheKey(pat, pureMatchType, subjectIsBinary))
				if parseErr != nil {
					return parseErr
				}
				parsed = true
			}
			var addErr error
			size, addErr = regexpAddReplacementSize(size, indices[0]-last, maxBytes)
			if addErr != nil {
				return addErr
			}
			size, addErr = regexpAddTemplateSize(size, str, indices, template, maxBytes)
			if addErr != nil {
				return addErr
			}
			last = indices[1]
			found = true
			return nil
		})
	if err != nil {
		return "", err
	}
	if !found {
		return str, nil
	}
	var addErr error
	size, addErr = regexpAddReplacementSize(size, len(str)-last, maxBytes)
	if addErr != nil {
		return "", addErr
	}
	var result strings.Builder
	result.Grow(int(size))
	last = 0
	_, err = rs.regexp2VisitSubmatchesAtOrAfterWithMatchTypeAndDeadline(
		matcher, str, startByte, subjectIsBinary, pureMatchType, 0,
		deadline,
		func(indices []int) error {
			if err := regexpWriteReplacementString(&result, str[last:indices[0]], maxBytes); err != nil {
				return err
			}
			if err := regexpWriteTemplate(&result, str, indices, template, maxBytes); err != nil {
				return err
			}
			last = indices[1]
			return nil
		})
	if err != nil {
		return "", err
	}
	if err := regexpWriteReplacementString(&result, str[last:], maxBytes); err != nil {
		return "", err
	}
	if uint64(result.Len()) != size {
		return "", regexp2InternalErrorf("regexp_replace: output size changed during replacement")
	}
	return result.String(), nil
}

func (rs *regexpSet) regexp2SubstrWithMatchType(
	pat, str string,
	pos, occurrence int64,
	subjectIsBinary bool,
	pureMatchType string,
) (bool, string, error) {
	if err := validateRegexpPattern(pat); err != nil {
		return false, "", err
	}
	matcher, err := rs.getRegexp2MatcherWithMatchType(pat, pureMatchType, subjectIsBinary)
	if err != nil {
		return false, "", regexpCompileError("regexp_substr", pat, err)
	}
	if err := validateRegexp2Subject(str); err != nil {
		return false, "", err
	}
	startByte, ok := regexpSearchStartByte(str, pos, subjectIsBinary)
	if !ok {
		return false, "", regexp2InvalidInputf("regexp_substr: Index out of bounds in regular expression search. Search start position: %d, Search string length: %d", pos, regexpSubjectLength(str, subjectIsBinary))
	}
	if occurrence < 1 {
		return false, "", regexp2InvalidInputf("regexp_substr have Index out of bounds in regular expression search, return occurrence %d", occurrence)
	}
	match, found, err := rs.regexp2NthMatchAtOrAfterWithMatchType(
		matcher, str, startByte, subjectIsBinary, pureMatchType, occurrence)
	if err != nil {
		return false, "", err
	}
	if !found {
		return false, "", nil
	}
	return true, str[match[0]:match[1]], nil
}

func (rs *regexpSet) regexp2InstrWithMatchType(
	pat, str string,
	pos, occurrence int64,
	retOption int8,
	subjectIsBinary bool,
	pureMatchType string,
) (int64, error) {
	if err := validateRegexpPattern(pat); err != nil {
		return 0, err
	}
	matcher, err := rs.getRegexp2MatcherWithMatchType(pat, pureMatchType, subjectIsBinary)
	if err != nil {
		return 0, regexpCompileError("regexp_instr", pat, err)
	}
	if err := validateRegexp2Subject(str); err != nil {
		return 0, err
	}
	startByte, ok := 0, pos >= 1 && len(str) == 0
	if len(str) != 0 {
		startByte, ok = regexpSearchStartByte(str, pos, subjectIsBinary)
	}
	if !ok {
		return 0, regexp2InvalidInputf("regexp_instr: Index out of bounds in regular expression search. Search start position: %d, Search string length: %d", pos, regexpSubjectLength(str, subjectIsBinary))
	}
	if occurrence < 1 {
		return 0, regexp2InvalidInputf("regexp_instr have Index out of bounds in regular expression search, return occurrence %d", occurrence)
	}
	if retOption < 0 || retOption > 1 {
		return 0, regexp2InvalidInputf("regexp_instr have Index out of bounds in regular expression search, return option %d", retOption)
	}
	searchSubject := str[startByte:]
	match, found, err := rs.regexp2NthMatchAtOrAfterWithMatchType(
		matcher, searchSubject, 0, subjectIsBinary, pureMatchType, occurrence)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, nil
	}
	return regexpSuffixByteOffsetToPosition(searchSubject, pos, match[retOption], subjectIsBinary), nil
}
