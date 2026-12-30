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

// RegexStatus classifies a JSON Schema regex pattern parsed against Linux
// MySQL 8.0.45 (libstdc++ std::regex ECMAScript) syntax.
type RegexStatus uint8

const (
	RegexStatusValidTier1 RegexStatus = iota + 1
	RegexStatusValidTier2
	RegexStatusSyntaxInvalid
	RegexStatusBudgetExceeded
)

// RegexTranslation is the output of parsing and translating a schema regex.
type RegexTranslation struct {
	Status       RegexStatus
	Translated   string
	programBytes int // expanded RE2 instructions and character tables
}

const (
	maxRegexPatternBytes    = 1 << 20 // 1 MiB
	maxRegexQuantifierValue = 100_000
	re2MaxQuantifierValue   = 1000
	maxRegexASTDepth        = 128
	maxRegexCaptureGroups   = 256
)

type regexNodeKind uint8

const (
	rnEmpty regexNodeKind = iota
	rnLiteral
	rnDot
	rnAnchorStart
	rnAnchorEnd
	rnWordBound
	rnNonWordBound
	rnShorthand // \d, \D, \w, \W, \s, \S
	rnCharClass
	rnBackref
	rnGroup
	rnLookahead
	rnConcat
	rnAlt
	rnRepeat
)

type ccItemKind uint8

const (
	ccLit ccItemKind = iota
	ccRange
	ccShorthand
	ccPOSIX
	ccEquivalent
)

type ccItem struct {
	kind      ccItemKind
	r1, r2    rune
	shorthand byte
	posix     string
}

type regexNode struct {
	kind      regexNodeKind
	lit       rune
	shorthand byte
	negated   bool
	ccItems   []ccItem
	backref   int
	capturing bool
	positive  bool // lookahead
	minRepeat int
	maxRepeat int // -1 means unbounded
	lazy      bool
	child     *regexNode
	children  []*regexNode
}

// TranslateMySQLRegex parses pat using Linux libstdc++ std::regex(ECMAScript)
// grammar (verified against Phase 0 MySQL 8.0.45 probes) and translates the AST
// into canonical Go RE2 (Tier 1) or canonical internal/regexp2 (Tier 2) source.
// Raw patterns are never passed through untranslated.
func TranslateMySQLRegex(pat string) RegexTranslation {
	if len(pat) > maxRegexPatternBytes {
		return RegexTranslation{Status: RegexStatusBudgetExceeded}
	}
	if !utf8.ValidString(pat) {
		return RegexTranslation{Status: RegexStatusSyntaxInvalid}
	}

	p := &ecmaParser{src: pat}
	ast, status := p.parseDisjunction(0)
	if status != 0 {
		return RegexTranslation{Status: status}
	}
	if p.pos != len(p.src) {
		return RegexTranslation{Status: RegexStatusSyntaxInvalid}
	}
	var programBytes int64
	var fitsRE2 bool
	if !p.needsTier2 {
		programBytes, fitsRE2 = re2ProgramBytes(ast, re2MaxQuantifierValue)
	}
	if !fitsRE2 {
		var b strings.Builder
		b.Grow(len(pat) + 32)
		emitRegexp2(&b, ast)
		return RegexTranslation{
			Status:     RegexStatusValidTier2,
			Translated: b.String(),
		}
	}
	if programBytes > MaxSchemaBytes {
		return RegexTranslation{Status: RegexStatusBudgetExceeded}
	}
	var b strings.Builder
	b.Grow(len(pat) + 32)
	emitRE2(&b, ast)
	return RegexTranslation{
		Status:       RegexStatusValidTier1,
		Translated:   b.String(),
		programBytes: int(programBytes),
	}
}

type ecmaParser struct {
	src          string
	pos          int
	captureCount int
	closed       [maxRegexCaptureGroups + 1]bool
	needsTier2   bool
}

func (p *ecmaParser) parseDisjunction(depth int) (*regexNode, RegexStatus) {
	if depth > maxRegexASTDepth {
		return nil, RegexStatusBudgetExceeded
	}
	first, st := p.parseAlternative(depth)
	if st != 0 {
		return nil, st
	}
	if p.pos >= len(p.src) || p.src[p.pos] != '|' {
		return first, 0
	}
	alts := []*regexNode{first}
	for p.pos < len(p.src) && p.src[p.pos] == '|' {
		p.pos++
		next, st := p.parseAlternative(depth)
		if st != 0 {
			return nil, st
		}
		alts = append(alts, next)
	}
	return &regexNode{kind: rnAlt, children: alts}, 0
}

func (p *ecmaParser) parseAlternative(depth int) (*regexNode, RegexStatus) {
	var parts []*regexNode
	for p.pos < len(p.src) {
		ch := p.src[p.pos]
		if ch == '|' || ch == ')' {
			break
		}
		term, st := p.parseTerm(depth)
		if st != 0 {
			return nil, st
		}
		parts = append(parts, term)
	}
	if len(parts) == 0 {
		return &regexNode{kind: rnEmpty}, 0
	}
	if len(parts) == 1 {
		return parts[0], 0
	}
	return &regexNode{kind: rnConcat, children: parts}, 0
}

func (p *ecmaParser) parseTerm(depth int) (*regexNode, RegexStatus) {
	ch := p.src[p.pos]
	switch ch {
	case '^':
		p.pos++
		return &regexNode{kind: rnAnchorStart}, 0
	case '$':
		p.pos++
		return &regexNode{kind: rnAnchorEnd}, 0
	case '*', '+', '?':
		// Unescaped quantifier without atom is a syntax error.
		return nil, RegexStatusSyntaxInvalid
	case '{':
		// In libstdc++ std::regex ECMAScript, standalone `{foo}` or `{1,2}` without atom
		// is a syntax error (verified Phase 0: re_brace_foo_* returned 1 = ignored).
		return nil, RegexStatusSyntaxInvalid
	case '(':
		node, quantifiable, st := p.parseGroup(depth + 1)
		if st != 0 {
			return nil, st
		}
		if quantifiable {
			return p.maybeParseQuantifier(node)
		}
		// Lookahead assertions in ECMAScript are not quantifiable in libstdc++
		// (or if followed by quantifier, treat strictly).
		return node, 0
	case '[':
		node, st := p.parseCharClass()
		if st != 0 {
			return nil, st
		}
		return p.maybeParseQuantifier(node)
	case '.':
		p.pos++
		return p.maybeParseQuantifier(&regexNode{kind: rnDot})
	case '\\':
		node, quantifiable, st := p.parseEscapeOutsideClass()
		if st != 0 {
			return nil, st
		}
		if quantifiable {
			return p.maybeParseQuantifier(node)
		}
		return node, 0
	default:
		r, size := utf8.DecodeRuneInString(p.src[p.pos:])
		p.pos += size
		return p.maybeParseQuantifier(&regexNode{kind: rnLiteral, lit: r})
	}
}

func (p *ecmaParser) parseGroup(depth int) (*regexNode, bool, RegexStatus) {
	p.pos++ // skip '('
	if p.pos >= len(p.src) {
		return nil, false, RegexStatusSyntaxInvalid
	}
	if p.src[p.pos] == '?' {
		p.pos++
		if p.pos >= len(p.src) {
			return nil, false, RegexStatusSyntaxInvalid
		}
		switch p.src[p.pos] {
		case ':':
			p.pos++
			inner, st := p.parseDisjunction(depth)
			if st != 0 {
				return nil, false, st
			}
			if p.pos >= len(p.src) || p.src[p.pos] != ')' {
				return nil, false, RegexStatusSyntaxInvalid
			}
			p.pos++
			return &regexNode{kind: rnGroup, capturing: false, child: inner}, true, 0
		case '=', '!':
			positive := p.src[p.pos] == '='
			p.pos++
			p.needsTier2 = true
			inner, st := p.parseDisjunction(depth)
			if st != 0 {
				return nil, false, st
			}
			if p.pos >= len(p.src) || p.src[p.pos] != ')' {
				return nil, false, RegexStatusSyntaxInvalid
			}
			p.pos++
			return &regexNode{kind: rnLookahead, positive: positive, child: inner}, false, 0
		default:
			// Reject lookbehind (?<=, (?<!, named groups (?<n>, (?P<n>, (?'n',
			// inline flags (?i), possessive (?>), comments (?#), conditionals (?(
			// — all confirmed syntax errors on Linux MySQL 8.0.45.
			return nil, false, RegexStatusSyntaxInvalid
		}
	}

	p.captureCount++
	group := p.captureCount
	if p.captureCount > maxRegexCaptureGroups {
		return nil, false, RegexStatusBudgetExceeded
	}
	inner, st := p.parseDisjunction(depth)
	if st != 0 {
		return nil, false, st
	}
	if p.pos >= len(p.src) || p.src[p.pos] != ')' {
		return nil, false, RegexStatusSyntaxInvalid
	}
	p.pos++
	p.closed[group] = true
	return &regexNode{kind: rnGroup, capturing: true, child: inner}, true, 0
}

func (p *ecmaParser) maybeParseQuantifier(atom *regexNode) (*regexNode, RegexStatus) {
	// libstdc++ applies successive quantifiers to the previous result.
	// Group explicitly so neither backend interprets them as modifiers.
	for depth := 0; p.pos < len(p.src) && strings.IndexByte("*+?{", p.src[p.pos]) >= 0; depth++ {
		if depth >= maxRegexASTDepth {
			return nil, RegexStatusBudgetExceeded
		}
		if depth > 0 {
			atom = &regexNode{kind: rnGroup, child: atom}
		}
		var st RegexStatus
		atom, st = p.parseQuantifier(atom)
		if st != 0 {
			return nil, st
		}
	}
	return atom, 0
}

func (p *ecmaParser) parseQuantifier(atom *regexNode) (*regexNode, RegexStatus) {
	var minQ, maxQ int
	switch p.src[p.pos] {
	case '*':
		p.pos++
		minQ, maxQ = 0, -1
	case '+':
		p.pos++
		minQ, maxQ = 1, -1
	case '?':
		p.pos++
		minQ, maxQ = 0, 1
	case '{':
		var st RegexStatus
		minQ, maxQ, st = p.parseBraceQuantifier()
		if st != 0 {
			return nil, st
		}
	}
	lazy := false
	if p.pos < len(p.src) && p.src[p.pos] == '?' {
		p.pos++
		lazy = true
	}
	if minQ > maxRegexQuantifierValue || (maxQ >= 0 && maxQ > maxRegexQuantifierValue) {
		return nil, RegexStatusBudgetExceeded
	}
	return &regexNode{
		kind:      rnRepeat,
		minRepeat: minQ,
		maxRepeat: maxQ,
		lazy:      lazy,
		child:     atom,
	}, 0
}

func (p *ecmaParser) parseBraceQuantifier() (int, int, RegexStatus) {
	p.pos++ // skip '{'
	start := p.pos
	for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
		p.pos++
	}
	if p.pos == start {
		// `{foo}` or `{,2}` -> confirmed syntax error in Linux MySQL 8.0.45.
		return 0, 0, RegexStatusSyntaxInvalid
	}
	minVal, err := strconv.Atoi(p.src[start:p.pos])
	if err != nil {
		return 0, 0, RegexStatusBudgetExceeded
	}
	if p.pos >= len(p.src) {
		return 0, 0, RegexStatusSyntaxInvalid
	}
	if p.src[p.pos] == '}' {
		p.pos++
		return minVal, minVal, 0
	}
	if p.src[p.pos] != ',' {
		return 0, 0, RegexStatusSyntaxInvalid
	}
	p.pos++ // skip ','
	if p.pos >= len(p.src) {
		return 0, 0, RegexStatusSyntaxInvalid
	}
	if p.src[p.pos] == '}' {
		p.pos++
		return minVal, -1, 0
	}
	maxStart := p.pos
	for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
		p.pos++
	}
	if p.pos == maxStart || p.pos >= len(p.src) || p.src[p.pos] != '}' {
		return 0, 0, RegexStatusSyntaxInvalid
	}
	maxVal, err := strconv.Atoi(p.src[maxStart:p.pos])
	if err != nil {
		return 0, 0, RegexStatusBudgetExceeded
	}
	p.pos++ // skip '}'
	if maxVal < minVal {
		return 0, 0, RegexStatusSyntaxInvalid
	}
	return minVal, maxVal, 0
}

func (p *ecmaParser) parseEscapeOutsideClass() (*regexNode, bool, RegexStatus) {
	p.pos++ // skip '\'
	if p.pos >= len(p.src) {
		return nil, false, RegexStatusSyntaxInvalid
	}
	ch := p.src[p.pos]
	switch ch {
	case 'b':
		p.pos++
		return &regexNode{kind: rnWordBound}, false, 0
	case 'B':
		p.pos++
		return &regexNode{kind: rnNonWordBound}, false, 0
	case 'd', 'D', 'w', 'W', 's', 'S':
		p.pos++
		return &regexNode{kind: rnShorthand, shorthand: ch}, true, 0
	case 't':
		p.pos++
		return &regexNode{kind: rnLiteral, lit: '\t'}, true, 0
	case 'n':
		p.pos++
		return &regexNode{kind: rnLiteral, lit: '\n'}, true, 0
	case 'v':
		p.pos++
		return &regexNode{kind: rnLiteral, lit: '\v'}, true, 0
	case 'f':
		p.pos++
		return &regexNode{kind: rnLiteral, lit: '\f'}, true, 0
	case 'r':
		p.pos++
		return &regexNode{kind: rnLiteral, lit: '\r'}, true, 0
	case '0':
		p.pos++
		// ECMAScript consumes exactly the zero. A following digit is
		// a separate atom, just as it is inside a character class.
		return &regexNode{kind: rnLiteral, lit: 0}, true, 0
	case '1', '2', '3', '4', '5', '6', '7', '8', '9':
		start := p.pos
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
		}
		num, err := strconv.Atoi(p.src[start:p.pos])
		// A reference must point to an already closed capture, even
		// when the total capture count would permit a forward reference.
		if err != nil || num > p.captureCount || !p.closed[num] {
			return nil, false, RegexStatusSyntaxInvalid
		}
		p.needsTier2 = true
		return &regexNode{kind: rnBackref, backref: num}, true, 0
	case 'x':
		p.pos++
		r, ok := p.readHexRune(2)
		if !ok {
			return nil, false, RegexStatusSyntaxInvalid
		}
		return &regexNode{kind: rnLiteral, lit: r}, true, 0
	case 'u':
		p.pos++
		r, ok := p.readHexRune(4)
		if !ok {
			return nil, false, RegexStatusSyntaxInvalid
		}
		return &regexNode{kind: rnLiteral, lit: r}, true, 0
	case 'c':
		// libstdc++ consumes the character after \c as a literal.
		p.pos++
		if p.pos == len(p.src) {
			return nil, false, RegexStatusSyntaxInvalid
		}
		fallthrough
	default:
		// Identity escape in Linux libstdc++ std::regex ECMAScript:
		// Let the quantifier parser distinguish \p{2} from invalid \p{L}.
		r, size := utf8.DecodeRuneInString(p.src[p.pos:])
		p.pos += size
		return &regexNode{kind: rnLiteral, lit: r}, true, 0
	}
}

func (p *ecmaParser) readHexRune(digits int) (rune, bool) {
	if p.pos+digits > len(p.src) {
		return 0, false
	}
	var v rune
	for i := 0; i < digits; i++ {
		d, ok := unhex(p.src[p.pos+i])
		if !ok {
			return 0, false
		}
		v = (v << 4) | rune(d)
	}
	p.pos += digits
	return v, true
}

func (p *ecmaParser) parseCharClass() (*regexNode, RegexStatus) {
	p.pos++ // skip '['
	negated := false
	if p.pos < len(p.src) && p.src[p.pos] == '^' {
		negated = true
		p.pos++
	}
	var items []ccItem
	for p.pos < len(p.src) {
		if p.src[p.pos] == ']' {
			p.pos++
			return &regexNode{kind: rnCharClass, negated: negated, ccItems: items}, 0
		}
		first, st := p.parseClassAtom()
		if st != 0 {
			return nil, st
		}
		// Check range a-b
		if p.pos+1 < len(p.src) && p.src[p.pos] == '-' && p.src[p.pos+1] != ']' {
			if first.kind != ccLit {
				return nil, RegexStatusSyntaxInvalid
			}
			p.pos++ // skip '-'
			// libstdc++ accepts a collating symbol only on the left.
			if strings.HasPrefix(p.src[p.pos:], "[.") {
				return nil, RegexStatusSyntaxInvalid
			}
			second, st := p.parseClassAtom()
			if st != 0 {
				return nil, st
			}
			if second.kind != ccLit || first.r1 > second.r1 {
				return nil, RegexStatusSyntaxInvalid
			}
			items = append(items, ccItem{kind: ccRange, r1: first.r1, r2: second.r1})
			continue
		}
		items = append(items, first)
	}
	return nil, RegexStatusSyntaxInvalid
}

func (p *ecmaParser) parseClassAtom() (ccItem, RegexStatus) {
	if p.src[p.pos] == '[' && p.pos+1 < len(p.src) && strings.IndexByte(":.=", p.src[p.pos+1]) >= 0 {
		marker := p.src[p.pos+1]
		name := p.src[p.pos+2:]
		end := strings.Index(name, string(marker)+"]")
		if end < 0 {
			return ccItem{}, RegexStatusSyntaxInvalid
		}
		p.pos += end + 4
		if marker == ':' {
			ranges := posixClassRanges(name[:end])
			if ranges == "" {
				return ccItem{}, RegexStatusSyntaxInvalid
			}
			return ccItem{kind: ccPOSIX, posix: ranges}, 0
		}
		r, ok := collatingChar(name[:end])
		if !ok {
			return ccItem{}, RegexStatusSyntaxInvalid
		}
		if marker == '=' {
			return ccItem{kind: ccEquivalent, r1: r}, 0
		}
		return ccItem{kind: ccLit, r1: r}, 0
	}
	if p.src[p.pos] != '\\' {
		r, size := utf8.DecodeRuneInString(p.src[p.pos:])
		p.pos += size
		return ccItem{kind: ccLit, r1: r}, 0
	}
	p.pos++ // skip '\'
	if p.pos >= len(p.src) {
		return ccItem{}, RegexStatusSyntaxInvalid
	}
	ch := p.src[p.pos]
	switch ch {
	case 'd', 'D', 'w', 'W', 's', 'S':
		p.pos++
		return ccItem{kind: ccShorthand, shorthand: ch}, 0
	case '1', '2', '3', '4', '5', '6', '7', '8', '9', 'B':
		// Backreferences and non-word-boundary assertions are not class atoms.
		return ccItem{}, RegexStatusSyntaxInvalid
	case 'b':
		p.pos++
		return ccItem{kind: ccLit, r1: '\b'}, 0
	case 't':
		p.pos++
		return ccItem{kind: ccLit, r1: '\t'}, 0
	case 'n':
		p.pos++
		return ccItem{kind: ccLit, r1: '\n'}, 0
	case 'v':
		p.pos++
		return ccItem{kind: ccLit, r1: '\v'}, 0
	case 'f':
		p.pos++
		return ccItem{kind: ccLit, r1: '\f'}, 0
	case 'r':
		p.pos++
		return ccItem{kind: ccLit, r1: '\r'}, 0
	case '0':
		p.pos++
		return ccItem{kind: ccLit, r1: 0}, 0
	case 'x':
		p.pos++
		r, ok := p.readHexRune(2)
		if !ok {
			return ccItem{}, RegexStatusSyntaxInvalid
		}
		return ccItem{kind: ccLit, r1: r}, 0
	case 'u':
		p.pos++
		r, ok := p.readHexRune(4)
		if !ok {
			return ccItem{}, RegexStatusSyntaxInvalid
		}
		return ccItem{kind: ccLit, r1: r}, 0
	case 'c':
		p.pos++
		if p.pos == len(p.src) {
			return ccItem{}, RegexStatusSyntaxInvalid
		}
		fallthrough
	default:
		r, size := utf8.DecodeRuneInString(p.src[p.pos:])
		p.pos += size
		return ccItem{kind: ccLit, r1: r}, 0
	}
}

// --- RE2 Emitter (Tier 1) ---

// RE2 lowers counted repeats into copies of their operand. Bound that work
// before regexp.Compile expands it. Each instruction reserves 96 bytes for
// syntax.Inst, slice growth and rune/prefix storage. Saturate at each node
// so even nested repeats cannot overflow the estimate.
// Like regexp/syntax.repeatIsValid, divide the remaining count along each
// path. Siblings share the same limit, and an unbounded repeat uses its
// minimum. A false result selects Tier 2 before expanding anything in RE2.
func re2ProgramBytes(n *regexNode, limit int) (int64, bool) {
	const inst int64 = 96
	var size int64
	switch n.kind {
	case rnRepeat:
		copies := max(1, n.minRepeat, n.maxRepeat)
		if copies > limit {
			return 0, false
		}
		limit /= copies
		if n.maxRepeat == 0 {
			// The operand must parse on its own but is never expanded.
			limit = re2MaxQuantifierValue
			copies = 0
		}
		child, ok := re2ProgramBytes(n.child, limit)
		if !ok {
			return 0, false
		}
		size = int64(copies) * (child + inst)
	case rnGroup:
		var ok bool
		size, ok = re2ProgramBytes(n.child, limit)
		if !ok {
			return 0, false
		}
		if n.capturing {
			size += 2 * inst
		}
	case rnConcat, rnAlt:
		for _, child := range n.children {
			part, ok := re2ProgramBytes(child, limit)
			if !ok {
				return 0, false
			}
			size += part
			if n.kind == rnAlt {
				size += inst
			}
		}
	case rnCharClass:
		size = inst + 64*int64(len(n.ccItems))
	default:
		size = inst
	}
	return min(size, MaxSchemaBytes+1), true
}

func emitRE2(b *strings.Builder, n *regexNode) {
	switch n.kind {
	case rnEmpty:
		return
	case rnLiteral:
		emitRE2Rune(b, n.lit)
	case rnDot:
		b.WriteString(`[^\r\n\x{2028}\x{2029}]`)
	case rnAnchorStart:
		b.WriteByte('^')
	case rnAnchorEnd:
		b.WriteByte('$')
	case rnWordBound:
		b.WriteString(`\b`)
	case rnNonWordBound:
		b.WriteString(`\B`)
	case rnShorthand:
		emitShorthand(b, n.shorthand, false, false)
	case rnCharClass:
		emitCharClass(b, n, false)
	case rnGroup:
		if n.capturing {
			b.WriteByte('(')
		} else {
			b.WriteString("(?:")
		}
		emitRE2(b, n.child)
		b.WriteByte(')')
	case rnConcat:
		for _, c := range n.children {
			emitRE2(b, c)
		}
	case rnAlt:
		for i, c := range n.children {
			if i > 0 {
				b.WriteByte('|')
			}
			emitRE2(b, c)
		}
	case rnRepeat:
		emitRE2(b, n.child)
		emitQuantifier(b, n)
	}
}

func emitRE2Rune(b *strings.Builder, r rune) {
	if r < 0x20 || r == 0x7f {
		b.WriteString(`\x{`)
		b.WriteString(strconv.FormatInt(int64(r), 16))
		b.WriteByte('}')
		return
	}
	switch r {
	case '\\', '.', '+', '*', '?', '(', ')', '|', '[', ']', '{', '}', '^', '$':
		b.WriteByte('\\')
	}
	b.WriteRune(r)
}

// --- internal/regexp2 Emitter (Tier 2) ---

func emitRegexp2(b *strings.Builder, n *regexNode) {
	switch n.kind {
	case rnEmpty:
		return
	case rnLiteral:
		emitRegexp2Rune(b, n.lit)
	case rnDot:
		b.WriteString(`[^\r\n\u2028\u2029]`)
	case rnAnchorStart:
		b.WriteByte('^')
	case rnAnchorEnd:
		b.WriteByte('$')
	case rnWordBound:
		b.WriteString(`\b`)
	case rnNonWordBound:
		b.WriteString(`\B`)
	case rnShorthand:
		emitShorthand(b, n.shorthand, false, true)
	case rnCharClass:
		emitCharClass(b, n, true)
	case rnBackref:
		// regexp2 ECMAScript lets an unmatched capture match empty.
		// libstdc++ requires participation, even for a zero-length match.
		// Keep the test and reference in one atom for quantified references.
		group := strconv.Itoa(n.backref)
		b.WriteString(`(?(`)
		b.WriteString(group)
		b.WriteString(`)\`)
		b.WriteString(group)
		b.WriteString(`|(?!))`)
	case rnGroup:
		if n.capturing {
			b.WriteByte('(')
		} else {
			b.WriteString("(?:")
		}
		emitRegexp2(b, n.child)
		b.WriteByte(')')
	case rnLookahead:
		if n.positive {
			b.WriteString("(?=")
		} else {
			b.WriteString("(?!")
		}
		emitRegexp2(b, n.child)
		b.WriteByte(')')
	case rnConcat:
		for _, c := range n.children {
			emitRegexp2(b, c)
		}
	case rnAlt:
		for i, c := range n.children {
			if i > 0 {
				b.WriteByte('|')
			}
			emitRegexp2(b, c)
		}
	case rnRepeat:
		emitRegexp2(b, n.child)
		emitQuantifier(b, n)
	}
}

func emitRegexp2Rune(b *strings.Builder, r rune) {
	// A decoded digit after a numeric backreference would extend the
	// reference (or turn it into an octal escape) in the emitted pattern.
	if r < 0x20 || r == 0x7f || ('0' <= r && r <= '9') {
		emitHexEscape2(b, r)
		return
	}
	switch r {
	case '\\', '.', '+', '*', '?', '(', ')', '|', '[', ']', '{', '}', '^', '$':
		b.WriteByte('\\')
	}
	b.WriteRune(r)
}

func emitCharClass(b *strings.Builder, n *regexNode, isRegexp2 bool) {
	if len(n.ccItems) == 0 {
		if n.negated && !isRegexp2 {
			b.WriteString(`(?s:.)`)
		} else if n.negated {
			b.WriteString(`[\s\S]`)
		} else {
			b.WriteString(`[^\s\S]`)
		}
		return
	}
	b.WriteByte('[')
	if n.negated {
		b.WriteByte('^')
	}
	for _, it := range n.ccItems {
		switch it.kind {
		case ccLit:
			emitClassRune(b, it.r1, isRegexp2)
		case ccEquivalent:
			emitClassRune(b, it.r1, isRegexp2)
			// The classic locale folds only ASCII letters for equivalence.
			if 'a' <= it.r1 && it.r1 <= 'z' {
				b.WriteRune(it.r1 - 'a' + 'A')
			} else if 'A' <= it.r1 && it.r1 <= 'Z' {
				b.WriteRune(it.r1 - 'A' + 'a')
			}
		case ccRange:
			emitClassRune(b, it.r1, isRegexp2)
			b.WriteByte('-')
			emitClassRune(b, it.r2, isRegexp2)
		case ccShorthand:
			emitShorthand(b, it.shorthand, true, isRegexp2)
		case ccPOSIX:
			b.WriteString(it.posix)
		}
	}
	b.WriteByte(']')
}

func emitClassRune(b *strings.Builder, r rune, isRegexp2 bool) {
	if r < 0x20 || r == 0x7f {
		if isRegexp2 {
			emitHexEscape2(b, r)
		} else {
			b.WriteString(`\x{`)
			b.WriteString(strconv.FormatInt(int64(r), 16))
			b.WriteByte('}')
		}
		return
	}
	// Escape '-', '[', ']', '^', '\' inside classes to eliminate .NET class
	// subtraction ([a-z-[aeiou]]) and ambiguity across both engines.
	switch r {
	case '\\', '-', '[', ']', '^':
		b.WriteByte('\\')
	}
	b.WriteRune(r)
}

func emitHexEscape2(b *strings.Builder, r rune) {
	b.WriteString(`\x`)
	b.WriteByte(hexDigits[(r>>4)&0xf])
	b.WriteByte(hexDigits[r&0xf])
}

func emitShorthand(b *strings.Builder, ch byte, inClass, isRegexp2 bool) {
	switch ch {
	case 'd':
		if inClass {
			b.WriteString(`0-9`)
		} else {
			b.WriteString(`[0-9]`)
		}
	case 'D':
		if inClass {
			b.WriteString(`\D`)
		} else {
			b.WriteString(`[^0-9]`)
		}
	case 'w':
		if inClass {
			b.WriteString(`0-9A-Za-z_`)
		} else {
			b.WriteString(`[0-9A-Za-z_]`)
		}
	case 'W':
		if inClass {
			b.WriteString(`\W`)
		} else {
			b.WriteString(`[^0-9A-Za-z_]`)
		}
	case 's':
		// Matches Linux libstdc++ std::regex \s: ASCII whitespace including \v, excluding NBSP.
		if inClass {
			b.WriteString(`\t\n\v\f\r `)
		} else {
			b.WriteString(`[\t\n\v\f\r ]`)
		}
	case 'S':
		if inClass {
			if isRegexp2 {
				b.WriteString(`\x00-\x08\x0e-\x1f\x21-`)
				b.WriteRune(0x10ffff)
			} else {
				b.WriteString(`\x00-\x08\x0e-\x1f\x21-\x{10ffff}`)
			}
		} else {
			b.WriteString(`[^\t\n\v\f\r ]`)
		}
	}
}

func emitQuantifier(b *strings.Builder, n *regexNode) {
	switch {
	case n.minRepeat == 0 && n.maxRepeat == -1:
		b.WriteByte('*')
	case n.minRepeat == 1 && n.maxRepeat == -1:
		b.WriteByte('+')
	case n.minRepeat == 0 && n.maxRepeat == 1:
		b.WriteByte('?')
	case n.maxRepeat == -1:
		b.WriteByte('{')
		b.WriteString(strconv.Itoa(n.minRepeat))
		b.WriteString(",}")
	case n.minRepeat == n.maxRepeat:
		b.WriteByte('{')
		b.WriteString(strconv.Itoa(n.minRepeat))
		b.WriteByte('}')
	default:
		b.WriteByte('{')
		b.WriteString(strconv.Itoa(n.minRepeat))
		b.WriteByte(',')
		b.WriteString(strconv.Itoa(n.maxRepeat))
		b.WriteByte('}')
	}
	if n.lazy {
		b.WriteByte('?')
	}
}

// The classic locale names ASCII letters directly and all other
// collating symbols by their portable character names.
func collatingChar(name string) (rune, bool) {
	if len(name) == 1 && (('a' <= name[0] && name[0] <= 'z') || ('A' <= name[0] && name[0] <= 'Z')) {
		return rune(name[0]), true
	}
	r, ok := collatingSymbols[name]
	return r, ok
}

var collatingSymbols = map[string]rune{
	"NUL": 0, "SOH": 1, "STX": 2, "ETX": 3, "EOT": 4, "ENQ": 5, "ACK": 6,
	"alert": '\a', "backspace": '\b', "tab": '\t', "newline": '\n', "vertical-tab": '\v', "form-feed": '\f', "carriage-return": '\r',
	"SO": 14, "SI": 15, "DLE": 16, "DC1": 17, "DC2": 18, "DC3": 19, "DC4": 20, "NAK": 21, "SYN": 22, "ETB": 23,
	"CAN": 24, "EM": 25, "SUB": 26, "ESC": 27, "IS4": 28, "IS3": 29, "IS2": 30, "IS1": 31, "DEL": 127,
	"space": ' ', "exclamation-mark": '!', "quotation-mark": '"', "number-sign": '#', "dollar-sign": '$', "percent-sign": '%',
	"ampersand": '&', "apostrophe": '\'', "left-parenthesis": '(', "right-parenthesis": ')', "asterisk": '*', "plus-sign": '+',
	"comma": ',', "hyphen": '-', "period": '.', "slash": '/', "zero": '0', "one": '1', "two": '2', "three": '3', "four": '4',
	"five": '5', "six": '6', "seven": '7', "eight": '8', "nine": '9', "colon": ':', "semicolon": ';', "less-than-sign": '<',
	"equals-sign": '=', "greater-than-sign": '>', "question-mark": '?', "commercial-at": '@', "left-square-bracket": '[',
	"backslash": '\\', "right-square-bracket": ']', "circumflex": '^', "underscore": '_', "grave-accent": '\x60',
	"left-curly-bracket": '{', "vertical-line": '|', "right-curly-bracket": '}', "tilde": '~',
}

// libstdc++ regex_traits::lookup_classname folds ASCII case and supports
// d, w and s. Resolve membership here so both engines see the same ranges,
// including for aliases or names that Go's POSIX syntax does not recognize.
func posixClassRanges(name string) string {
	for i := 0; i < len(name); i++ {
		if name[i] >= utf8.RuneSelf {
			return ""
		}
	}
	switch strings.ToLower(name) {
	case "alnum":
		return `0-9A-Za-z`
	case "alpha":
		return `A-Za-z`
	case "blank":
		return `\t `
	case "cntrl":
		return `\x00-\x1F\x7F`
	case "digit", "d":
		return `0-9`
	case "graph":
		return `\x21-\x7E`
	case "lower":
		return `a-z`
	case "print":
		return `\x20-\x7E`
	case "punct":
		return `\x21-\x2F\x3A-\x40\x5B-\x60\x7B-\x7E`
	case "space", "s":
		return `\x09-\x0D `
	case "upper":
		return `A-Z`
	case "w":
		return `0-9A-Za-z_`
	case "xdigit":
		return `0-9A-Fa-f`
	default:
		return ""
	}
}
