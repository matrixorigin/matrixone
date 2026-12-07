// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package collation

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"
)

// SQL LIKE pattern matching on collation character weights. MySQL compares
// LIKE operands one pattern character against one string character using the
// collation's per-character weights (my_wildcmp_uca in strings/ctype-uca.cc),
// so an accented or dotted character matches exactly when the resolved
// collation assigns it the same weights. A character that expands to several
// weights (for example U+00DF under utf8mb4_unicode_ci) still compares as a
// single character: LIKE never spans an expansion across characters, unlike
// the whole-string collation-key comparison used by = and FIND_IN_SET
// (issue #31175 review).

// LikeMalformedByteWeight is the shared synthetic weight of one malformed
// byte in LIKE comparison. It sits above every valid character weight (all
// of which fit in uint16) and is deliberately one value for every malformed
// byte: the legacy regex matcher decodes each malformed byte as U+FFFD, so
// a malformed pattern byte matches a malformed subject byte. The whole-key
// fallback in general_ci.go keeps per-byte weights instead, because a sort
// comparator must stay transitive.
const LikeMalformedByteWeight = 0x10000

// LikeUnweightedIdentityBase is the base of the synthetic identity weights
// used for characters that have no collation table weight at all. MySQL's
// my_uca_charcmp falls back to code-point identity for such characters
// (wc > maxchar or a weightless page), so the LIKE matcher must compare
// them by their code points instead of equating them through the shared
// 0xFFFD sentinel weight (issue #31175 review). The base sits above every
// real weight (uint16) and above LikeMalformedByteWeight, and identity
// weights never collide because they add the full code point.
const LikeUnweightedIdentityBase = 0x20000

// CharWeightFunc appends the comparison weights of the first character in
// value to dst and returns the extended slice and the character's length in
// bytes. Malformed bytes receive LikeMalformedByteWeight and advance one byte.
type CharWeightFunc func(dst []uint32, value []byte) ([]uint32, int)

// GeneralCICharWeight weighs one character with utf8mb4_general_ci. Every
// character produces exactly one weight, which is also its canonical fold
// rune.
func GeneralCICharWeight(dst []uint32, value []byte) ([]uint32, int) {
	if r, size := utf8.DecodeRune(value); r == utf8.RuneError && size == 1 {
		return append(dst, LikeMalformedByteWeight), 1
	}
	w, size := NextGeneralCIWeight(value)
	return append(dst, w), size
}

// UCA400CharWeight weighs one character with the pinned UCA 4.0.0 table.
// ID224 has no contractions, so per-character weights are context-free;
// expansions (for example U+00DF weighing as "ss") stay attached to their
// single character. A character with no table weight (every supplementary
// character, marked by the pinned table with the 0xFFFD sentinel) falls
// back to a synthetic per-code-point identity weight, exactly as MySQL's
// my_uca_charcmp compares code points when my_char_weight_addr has no
// entry; the genuine U+FFFD has a real table weight and never takes this
// path (issue #31175 review).
func UCA400CharWeight(dst []uint32, value []byte) ([]uint32, int) {
	r, size := utf8.DecodeRune(value)
	if r == utf8.RuneError && size == 1 {
		return append(dst, LikeMalformedByteWeight), 1
	}
	weights := uca400Weights(nil, value[:size])
	if len(weights) == 2 && weights[0] == 0xFF && weights[1] == 0xFD {
		return append(dst, LikeUnweightedIdentityBase+uint32(r)), size
	}
	for i := 0; i+1 < len(weights); i += 2 {
		dst = append(dst, uint32(weights[i])<<8|uint32(weights[i+1]))
	}
	return dst, size
}

// GeneralCIWeightRune exposes the utf8mb4_general_ci weight of one valid
// rune for matchers that compare weight streams as rune sequences.
func GeneralCIWeightRune(r rune) uint32 {
	return utf8mb4GeneralCIWeight(r)
}

// AppendGeneralCIFold appends the UTF-8 encoding of every character's
// utf8mb4_general_ci weight. The result is a one-to-one rune mapping of
// value, so byte-oriented LIKE paths compare exactly the collation's
// per-character weight stream (issue #31175 review).
func AppendGeneralCIFold(dst, value []byte) []byte {
	for len(value) > 0 {
		r, size := utf8.DecodeRune(value)
		if r == utf8.RuneError && size == 1 {
			dst = utf8.AppendRune(dst, LikeMalformedByteWeight)
			value = value[1:]
			continue
		}
		dst = utf8.AppendRune(dst, rune(utf8mb4GeneralCIWeight(r)))
		value = value[size:]
	}
	return dst
}

type LikeTokenKind uint8

const (
	// LikeTokenLiteral is a maximal run of pattern characters compared by
	// weight stream.
	LikeTokenLiteral LikeTokenKind = iota
	// LikeTokenAnyOne is the '_' wildcard: exactly one character.
	LikeTokenAnyOne
	// LikeTokenAnySeq is the '%' wildcard: any run of whole characters.
	LikeTokenAnySeq
)

// LikeToken is one SQL LIKE pattern atom. A literal token carries one
// comparison-weight stream per pattern character, so the matcher compares
// exactly one pattern character against one value character the way
// my_wildcmp_uca does.
type LikeToken struct {
	Kind  LikeTokenKind
	Chars [][]uint32
}

// TokenizeLikePattern splits a SQL LIKE pattern into wildcard and literal
// atoms under the escape rules, weighing literal characters with charWeight.
// A trailing escape character quotes itself, as in the existing matchers.
// Consecutive '%' wildcards merge into one token: "%%" matches exactly the
// same values as "%". Tokenization reports ctx cancellation.
func TokenizeLikePattern(ctx context.Context, pattern []byte, escape rune, escapeEnabled bool, charWeight CharWeightFunc) ([]LikeToken, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var tokens []LikeToken
	var literal [][]uint32
	flush := func() {
		if len(literal) > 0 {
			tokens = append(tokens, LikeToken{Kind: LikeTokenLiteral, Chars: literal})
			literal = nil
		}
	}
	escaped := false
	steps := 0
	for len(pattern) > 0 {
		if steps++; steps%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		r, size := utf8.DecodeRune(pattern)
		if escaped {
			weights, _ := charWeight(nil, pattern[:size])
			literal = append(literal, weights)
			escaped = false
			pattern = pattern[size:]
			continue
		}
		switch {
		case escapeEnabled && r == escape:
			escaped = true
			pattern = pattern[size:]
		case r == '_':
			flush()
			tokens = append(tokens, LikeToken{Kind: LikeTokenAnyOne})
			pattern = pattern[size:]
		case r == '%':
			flush()
			if n := len(tokens); n == 0 || tokens[n-1].Kind != LikeTokenAnySeq {
				tokens = append(tokens, LikeToken{Kind: LikeTokenAnySeq})
			}
			pattern = pattern[size:]
		default:
			weights, _ := charWeight(nil, pattern[:size])
			literal = append(literal, weights)
			pattern = pattern[size:]
		}
	}
	if escaped {
		var raw [utf8.UTFMax]byte
		n := utf8.EncodeRune(raw[:], escape)
		weights, _ := charWeight(nil, raw[:n])
		literal = append(literal, weights)
	}
	flush()
	return tokens, nil
}

// LikeResourceLimitError reports a LIKE evaluation whose over-mask-budget
// segment search crossed the deterministic total-work bound
// max(1<<20, 4 × words × subjectChars) comparisons, with
// words = ceil((width+1)/64) — a small multiple of the Shift-And cost the
// segment would have used had its masks fit (issue #31175 design,
// invariant 7). The SQL layer converts it to the internal-error family
// with the stable message prefix below; the bound is confined to
// adversarial fragmented patterns (thousands of one-character literals
// separated by '_').
type LikeResourceLimitError struct {
	Bound        int64
	Width        int
	SubjectChars int
}

func (e *LikeResourceLimitError) Error() string {
	return fmt.Sprintf("LIKE pattern resource limit exceeded: total anchor-search work bound of %d comparisons (segment width %d characters, subject %d characters)", e.Bound, e.Width, e.SubjectChars)
}

// likeSearchBudget is the shared per-call LIKE search budget (issue #31175
// design, invariant 7): every pattern-character versus subject-character
// weight comparison in KMP scans, the Shift-And scan and fixed-span
// verification charges one shared step — '_' wildcard positions and
// one-character literals included — and context cancellation is observed
// every 1024 shared steps, so no token shape or candidate count can delay
// cancellation beyond that gap. The over-mask-budget anchor fallback
// additionally caps its cumulative charged comparisons (limit/limitErr).
type likeSearchBudget struct {
	ctx   context.Context
	steps int
	total int64
	// limit, when nonzero, caps total: the anchor fallback sets it to its
	// entry total plus the segment's total-work bound and clears it on
	// exit. limitErr is the pre-built resource-limit error charge returns
	// at the cap, so the charged count never crosses the bound. A nil
	// limitErr selects the rune matcher's value error on the slow path.
	limit    int64
	limitErr error
}

// charge accounts one weight comparison against the shared budget.
func (b *likeSearchBudget) charge() error {
	if b.limit > 0 && b.total >= b.limit {
		if b.limitErr == nil {
			return runeLikeResourceLimitError(b.limit)
		}
		return b.limitErr
	}
	b.total++
	if b.steps++; b.steps%1024 == 0 {
		return b.ctx.Err()
	}
	return nil
}

type runeLikeResourceLimitError int64

func (limit runeLikeResourceLimitError) Error() string {
	return fmt.Sprintf("LIKE pattern resource limit exceeded: rune match work bound of %d steps", int64(limit))
}

// MatchRuneLike reports whether value matches a LIKE pattern under a
// collation with one comparison rune per character. A nil fold compares
// code points directly.
//
// Anchored segments need no scratch. Unanchored literal segments use KMP,
// and segments containing '_' use Shift-And. Both decode the subject in
// place and may reserve pattern-sized scratch through reserve.
func MatchRuneLike(ctx context.Context, value, pattern []byte, escape rune, escapeEnabled bool, fold func(rune) rune, reserve func(uint64) (func(), error)) (bool, error) {
	return matchRuneLike(ctx, value, pattern, escape, escapeEnabled, func(r rune) rune {
		// This matcher has always treated malformed bytes as U+FFFD.
		if r == malformedLikeRune {
			r = utf8.RuneError
		}
		if fold != nil {
			return fold(r)
		}
		return r
	}, reserve)
}

// MatchUCA400Like matches UTF-8 text using UCA 4.0.0 weights. Each literal
// consumes one character even when that character has several weights.
// The scratch reservation follows the same rules as MatchRuneLike.
func MatchUCA400Like(ctx context.Context, value, pattern []byte, escape rune, escapeEnabled bool, reserve func(uint64) (func(), error)) (bool, error) {
	return matchRuneLike(ctx, value, pattern, escape, escapeEnabled, uca400LikeKey, reserve)
}

func uca400LikeKey(r rune) rune {
	if uint32(r) <= 0xFFFF {
		if class := uca400LikeClasses()[r]; class != 0 {
			return utf8.MaxRune + rune(class)
		}
	}
	return r
}

// Like comparisons use the full weight sequence of one character. Build
// immutable equivalence classes from the pinned backend once, so matching
// needs neither per-character iterators nor input-sized scratch. The table
// retains 128 KiB per process, independent of queries and their input sizes.
var uca400LikeClasses = sync.OnceValue(func() *[1 << 16]uint16 {
	classes := new([1 << 16]uint16)
	ids := make(map[string]uint16)
	var raw [utf8.UTFMax]byte
	var scratch [32]byte
	for i := range classes {
		r := rune(i)
		if !utf8.ValidRune(r) {
			continue
		}
		width := utf8.EncodeRune(raw[:], r)
		weights := uca400Weights(scratch[:0], raw[:width])
		if bytes.Equal(weights, []byte{0xFF, 0xFD}) {
			continue // An unweighted scalar compares by identity.
		}
		id := ids[string(weights)]
		if id == 0 {
			id = uint16(len(ids) + 1)
			ids[string(weights)] = id
		}
		classes[i] = id
	}
	return classes
})

const malformedLikeRune rune = -1

func decodeLikeRune(value []byte) (rune, int) {
	r, width := utf8.DecodeRune(value)
	if r == utf8.RuneError && width == 1 {
		return malformedLikeRune, width
	}
	return r, width
}

func matchRuneLike(ctx context.Context, value, pattern []byte, escape rune, escapeEnabled bool, key func(rune) rune, reserve func(uint64) (func(), error)) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	budget := likeSearchBudget{ctx: ctx, limit: max(int64(1<<20), 8*(int64(len(value))+int64(len(pattern))))}
	equal := func(left, right rune) bool { return left == right || key(left) == key(right) }
	tailAnchored := false
	for len(pattern) > 0 {
		if err := budget.charge(); err != nil {
			return false, err
		}
		token, kind, width := nextRuneLikeToken(pattern, escape, escapeEnabled)
		pattern = pattern[width:]
		if kind != LikeTokenAnySeq {
			if len(value) == 0 {
				return false, nil
			}
			r, valueWidth := decodeLikeRune(value)
			if !runeLikeTokenMatches(token, kind, r, equal) {
				return false, nil
			}
			value = value[valueWidth:]
			continue
		}

		if !tailAnchored {
			tailAnchored = true
			// Anchor the last fixed-width segment to the end before
			// allowing any wildcard to consume subject characters.
			prefix, tail, ok, err := anchorRuneLikeTail(&budget, value, pattern, escape, escapeEnabled, equal)
			if err != nil || !ok {
				return false, err
			}
			value = value[:prefix]
			pattern = pattern[:tail]
		}
		if len(pattern) == 0 {
			return true, nil
		}
		segmentEnd, chars, wildcards, err := runeLikeSegment(&budget, pattern, escape, escapeEnabled)
		if err != nil {
			return false, err
		}
		if chars == 0 {
			continue // Consecutive percent wildcards.
		}
		var end int
		var found bool
		switch wildcards {
		case 0:
			end, found, err = searchRuneLikeLiteral(&budget, value, pattern[:segmentEnd], chars, escape, escapeEnabled, equal, reserve)
		case chars:
			end, found, err = consumeRuneLikeWildcards(&budget, value, chars)
		default:
			end, found, err = searchRuneLikeMixed(&budget, value, pattern[:segmentEnd], chars, escape, escapeEnabled, key, reserve)
		}
		if err != nil || !found {
			return false, err
		}
		// A leftmost match leaves the most room for later segments.
		value = value[end:]
		pattern = pattern[segmentEnd:]
	}
	return len(value) == 0, nil
}

func runeLikeSegment(b *likeSearchBudget, pattern []byte, escape rune, escapeEnabled bool) (int, int, int, error) {
	pos, chars, wildcards := 0, 0, 0
	for pos < len(pattern) {
		if err := b.charge(); err != nil {
			return 0, 0, 0, err
		}
		_, kind, width := nextRuneLikeToken(pattern[pos:], escape, escapeEnabled)
		if kind == LikeTokenAnySeq {
			break
		}
		if kind == LikeTokenAnyOne {
			wildcards++
		}
		pos += width
		chars++
	}
	return pos, chars, wildcards, nil
}

// A segment made entirely of '_' matches at the current subject position
// whenever enough characters remain.
func consumeRuneLikeWildcards(b *likeSearchBudget, value []byte, count int) (int, bool, error) {
	pos := 0
	for range count {
		if pos == len(value) {
			return 0, false, nil
		}
		if err := b.charge(); err != nil {
			return 0, false, err
		}
		_, width := decodeLikeRune(value[pos:])
		pos += width
	}
	return pos, true, nil
}

// searchRuneLikeMixed streams the subject through Shift-And. One state bit
// represents each matching prefix of the segment. Store only nonempty
// literal masks so scratch is proportional to the pattern, even with many
// distinct runes. The work guard counts each state word processed.
func searchRuneLikeMixed(b *likeSearchBudget, value, pattern []byte, chars int, escape rune, escapeEnabled bool, key func(rune) rune, reserve func(uint64) (func(), error)) (int, bool, error) {
	if chars > len(value) {
		return 0, false, nil
	}
	words := (chars-1)/64 + 1
	if reserve != nil {
		// Allow for a map entry per literal, plus the state and wildcard masks.
		release, err := reserve(64*uint64(chars) + 16*uint64(words))
		if err != nil {
			return 0, false, err
		}
		defer release()
	}
	type maskKey struct {
		character rune
		word      int
	}
	masks := make(map[maskKey]uint64)
	bits := make([]uint64, 2*words)
	state, wild := bits[:words], bits[words:]
	for i, pos := 0, 0; pos < len(pattern); i++ {
		if err := b.charge(); err != nil {
			return 0, false, err
		}
		r, kind, width := nextRuneLikeToken(pattern[pos:], escape, escapeEnabled)
		pos += width
		word, bit := i/64, uint64(1)<<(i%64)
		if kind == LikeTokenAnyOne {
			wild[word] |= bit
		} else {
			masks[maskKey{key(r), word}] |= bit
		}
	}
	lastBit := uint64(1) << ((chars - 1) % 64)
	activeWords := 1
	for pos := 0; pos < len(value); {
		r, width := decodeLikeRune(value[pos:])
		pos += width
		character := key(r)
		carry := uint64(1)
		nextWords := 1
		for word, old := range state[:activeWords] {
			if err := b.charge(); err != nil {
				return 0, false, err
			}
			state[word] = ((old << 1) | carry) & (wild[word] | masks[maskKey{character, word}])
			carry = old >> 63
			if state[word] != 0 {
				// Include the next word when a live prefix can reach it.
				nextWords = word + 1 + int(state[word]>>63)
			}
		}
		activeWords = min(words, nextWords)
		if state[words-1]&lastBit != 0 {
			return pos, true, nil
		}
	}
	return 0, false, nil
}

// searchRuneLikeLiteral finds the end byte of the first match while
// streaming the subject. The pattern table stores one rune per character,
// including characters that expand to multiple collation weights.
func searchRuneLikeLiteral(b *likeSearchBudget, value, pattern []byte, chars int, escape rune, escapeEnabled bool, equal func(rune, rune) bool, reserve func(uint64) (func(), error)) (int, bool, error) {
	if chars > len(value) {
		return 0, false, nil
	}
	var localRunes [32]rune
	var localFailure [32]int
	runes, failure := localRunes[:], localFailure[:]
	if chars > len(runes) {
		if reserve != nil {
			// A rune is four bytes and an int uses at most eight.
			release, err := reserve(uint64(chars) * 12)
			if err != nil {
				return 0, false, err
			}
			defer release()
		}
		runes, failure = make([]rune, chars), make([]int, chars)
	}
	runes, failure = runes[:chars], failure[:chars]
	for i := range runes {
		if err := b.charge(); err != nil {
			return 0, false, err
		}
		token, _, width := nextRuneLikeToken(pattern, escape, escapeEnabled)
		runes[i] = token
		pattern = pattern[width:]
	}
	if err := buildLikeKMPFailure(b, failure, func(i, j int) bool { return equal(runes[i], runes[j]) }); err != nil {
		return 0, false, err
	}
	matched := 0
	for pos := 0; pos < len(value); {
		actual, width := decodeLikeRune(value[pos:])
		pos += width
		next, err := advanceLikeKMP(b, failure, matched, func(i int) bool { return equal(actual, runes[i]) })
		if err != nil {
			return 0, false, err
		}
		matched = next
		if matched == chars {
			return pos, true, nil
		}
	}
	return 0, false, nil
}

func nextRuneLikeToken(pattern []byte, escape rune, escapeEnabled bool) (rune, LikeTokenKind, int) {
	token, width := decodeLikeRune(pattern)
	switch {
	case escapeEnabled && token == escape:
		if width < len(pattern) {
			next, nextWidth := decodeLikeRune(pattern[width:])
			return next, LikeTokenLiteral, width + nextWidth
		}
	case token == '%':
		return token, LikeTokenAnySeq, width
	case token == '_':
		return token, LikeTokenAnyOne, width
	}
	return token, LikeTokenLiteral, width
}

func runeLikeTokenMatches(token rune, kind LikeTokenKind, value rune, equal func(rune, rune) bool) bool {
	return kind == LikeTokenAnyOne || equal(token, value)
}

// anchorRuneLikeTail checks the tokens following the last '%' against the
// subject suffix and returns the byte lengths of the prefixes to match.
func anchorRuneLikeTail(budget *likeSearchBudget, value, pattern []byte, escape rune, escapeEnabled bool, equal func(rune, rune) bool) (valuePrefix, patternPrefix int, ok bool, err error) {
	suffixChars := 0
	for pos := 0; pos < len(pattern); {
		if err := budget.charge(); err != nil {
			return 0, 0, false, err
		}
		_, kind, width := nextRuneLikeToken(pattern[pos:], escape, escapeEnabled)
		pos += width
		if kind == LikeTokenAnySeq {
			patternPrefix, suffixChars = pos, 0
		} else {
			suffixChars++
		}
	}
	valuePrefix = len(value)
	for i := 0; i < suffixChars; i++ {
		if err := budget.charge(); err != nil {
			return 0, 0, false, err
		}
		if valuePrefix == 0 {
			return 0, 0, false, nil
		}
		_, width := utf8.DecodeLastRune(value[:valuePrefix])
		valuePrefix -= width
	}
	valuePos := valuePrefix
	for pos := patternPrefix; pos < len(pattern); {
		if err := budget.charge(); err != nil {
			return 0, 0, false, err
		}
		token, kind, width := nextRuneLikeToken(pattern[pos:], escape, escapeEnabled)
		r, valueWidth := decodeLikeRune(value[valuePos:])
		if !runeLikeTokenMatches(token, kind, r, equal) {
			return 0, 0, false, nil
		}
		pos += width
		valuePos += valueWidth
	}
	return valuePrefix, patternPrefix, true, nil
}

// MatchLikePattern reports whether value matches the tokenized pattern:
// a literal pattern character consumes exactly one value character and the
// two compare by their collation weight streams, '_' consumes exactly one
// character, and '%' consumes any run of whole characters. One character
// with several weights (an expansion such as U+00DF) therefore matches only
// a single pattern character with the same weights and is never split or
// spanned by a wildcard.
//
// Patterns with at most one '%' have determined literal positions and match
// directly. Patterns with more '%' split into fixed-width segments between
// the wildcards, which a leftmost greedy search locates one after another:
// each segment search continues where the previous segment ended, so the
// subject is scanned once (KMP for a pure-literal segment, a bit-parallel
// Shift-And for a segment containing '_'). Expanding '%' into every subject
// position and retrying the literal runs from each was quadratic (issue
// #31175 review). Matching reports ctx cancellation.
func MatchLikePattern(ctx context.Context, tokens []LikeToken, value []byte, charWeight CharWeightFunc) (bool, error) {
	chars, err := prepareLikeSubjectChars(ctx, value, charWeight)
	if err != nil {
		return false, err
	}
	return matchLikeChars(&likeSearchBudget{ctx: ctx}, tokens, chars)
}

// prepareLikeSubjectChars decodes value into per-character weight streams,
// checking ctx cancellation every 1024 characters.
func prepareLikeSubjectChars(ctx context.Context, value []byte, charWeight CharWeightFunc) ([][]uint32, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var chars [][]uint32
	steps := 0
	for len(value) > 0 {
		if steps++; steps%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		var weights []uint32
		var size int
		weights, size = charWeight(weights, value)
		chars = append(chars, weights)
		value = value[size:]
	}
	return chars, nil
}

// matchLikeChars matches the tokenized pattern against the weighed subject
// under the shared per-call search budget.
func matchLikeChars(b *likeSearchBudget, tokens []LikeToken, chars [][]uint32) (bool, error) {
	n := len(chars)

	// Patterns with at most one AnySeq have determined literal positions:
	// without AnySeq the whole pattern has one fixed width, and with one
	// AnySeq the tokens before it must match at the start and the tokens
	// after it at the end. Matching those shapes directly avoids expanding
	// the AnySeq into every subject position and retrying the full literal
	// run from each, which was quadratic (issue #31175 review).
	anySeq := 0
	anySeqIdx := -1
	for i, token := range tokens {
		if token.Kind == LikeTokenAnySeq {
			anySeq++
			anySeqIdx = i
		}
	}
	if anySeq == 0 {
		width := 0
		for _, token := range tokens {
			width += likeTokenWidth(token)
		}
		if width != n {
			return false, nil
		}
		return matchLikeFixedSpan(b, tokens, chars, 0)
	}
	if anySeq == 1 {
		prefix, suffix := tokens[:anySeqIdx], tokens[anySeqIdx+1:]
		prefixWidth, suffixWidth := 0, 0
		for _, token := range prefix {
			prefixWidth += likeTokenWidth(token)
		}
		for _, token := range suffix {
			suffixWidth += likeTokenWidth(token)
		}
		if prefixWidth+suffixWidth > n {
			return false, nil
		}
		if ok, err := matchLikeFixedSpan(b, prefix, chars, 0); err != nil || !ok {
			return ok, err
		}
		return matchLikeFixedSpan(b, suffix, chars, n-suffixWidth)
	}

	return matchLikeSegments(b, tokens, chars)
}

// likeSegment is the fixed-width token run between two '%' wildcards: a
// literal run and '_' placeholders whose total character width is known, so
// its occurrence position determines its end position.
type likeSegment struct {
	tokens []LikeToken
	width  int
}

// matchLikeSegments matches a pattern with two or more AnySeq tokens. The
// pattern is the segments separated by the wildcards, with optional leading
// and trailing '%'. A leftmost greedy search is complete: if any match
// exists with segment end positions q1 <= q2 <= ..., the greedy choice pi
// (the leftmost occurrence of segment i after p(i-1)) satisfies pi <= qi at
// every step, because a segment's match depends only on its own position
// and earlier placement never reduces the room left for later segments.
func matchLikeSegments(b *likeSearchBudget, tokens []LikeToken, chars [][]uint32) (bool, error) {
	n := len(chars)
	leading := tokens[0].Kind == LikeTokenAnySeq
	trailing := tokens[len(tokens)-1].Kind == LikeTokenAnySeq

	var segments []likeSegment
	var cur []LikeToken
	width := 0
	flush := func() {
		if len(cur) > 0 {
			segments = append(segments, likeSegment{tokens: cur, width: width})
			cur = nil
			width = 0
		}
	}
	totalWidth := 0
	for _, token := range tokens {
		if token.Kind == LikeTokenAnySeq {
			flush()
			continue
		}
		cur = append(cur, token)
		width += likeTokenWidth(token)
	}
	flush()
	for _, seg := range segments {
		totalWidth += seg.width
	}
	if totalWidth > n {
		return false, nil
	}

	start := 0
	first := 0
	if !leading {
		if ok, err := matchLikeFixedSpan(b, segments[0].tokens, chars, 0); err != nil || !ok {
			return ok, err
		}
		start = segments[0].width
		first = 1
	}
	end := len(segments)
	limit := n
	if !trailing {
		// The last segment must end at n; the earlier ones must fit before
		// it. The greedy search leaves them the maximal room.
		limit = n - segments[len(segments)-1].width
		end--
	}
	for i := first; i < end; i++ {
		segEnd, ok, err := searchLikeSegment(b, segments[i], chars, start, limit)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
		start = segEnd
	}
	if !trailing {
		return matchLikeFixedSpan(b, segments[len(segments)-1].tokens, chars, limit)
	}
	return true, nil
}

// searchLikeSegment finds the leftmost occurrence of seg among chars whose
// start is at least from and whose end is at most limit, returning the end
// position. A pure-literal segment is located by KMP over the weight
// streams; a segment mixing literals and '_' uses a bit-parallel Shift-And
// whose mask memory is budgeted, with a longest-literal anchor search plus
// verification as the over-budget fallback. A segment of only '_'
// wildcards matches any width run at once.
func searchLikeSegment(b *likeSearchBudget, seg likeSegment, chars [][]uint32, from, limit int) (int, bool, error) {
	if from+seg.width > limit {
		return 0, false, nil
	}
	if len(seg.tokens) == 1 && seg.tokens[0].Kind == LikeTokenLiteral {
		return kmpLikeLiteral(b, seg.tokens[0].Chars, chars, from, limit)
	}
	literals := 0
	for _, token := range seg.tokens {
		if token.Kind == LikeTokenLiteral {
			literals++
		}
	}
	if literals == 0 {
		return from + seg.width, true, nil
	}
	if shiftAndLikeSegmentFits(seg) {
		return shiftAndLikeSegment(b, seg, chars, from, limit)
	}
	return anchorLikeSegmentSearch(b, seg, chars, from, limit)
}

// kmpLikeLiteral is Knuth-Morris-Pratt over per-character weight streams,
// returning the end of the leftmost occurrence of pat inside
// chars[from:limit]. Every weight comparison charges the shared search
// budget (issue #31175 design, invariant 7).
func kmpLikeLiteral(b *likeSearchBudget, pat [][]uint32, chars [][]uint32, from, limit int) (int, bool, error) {
	failure := make([]int, len(pat))
	if err := buildLikeKMPFailure(b, failure, func(i, j int) bool { return slices.Equal(pat[i], pat[j]) }); err != nil {
		return 0, false, err
	}
	matched := 0
	for i := from; i < limit; i++ {
		next, err := advanceLikeKMP(b, failure, matched, func(j int) bool { return slices.Equal(chars[i], pat[j]) })
		if err != nil {
			return 0, false, err
		}
		matched = next
		if matched == len(pat) {
			return i + 1, true, nil
		}
	}
	return 0, false, nil
}

func buildLikeKMPFailure(b *likeSearchBudget, failure []int, equal func(int, int) bool) error {
	for i := 1; i < len(failure); i++ {
		next, err := advanceLikeKMP(b, failure, failure[i-1], func(j int) bool { return equal(i, j) })
		if err != nil {
			return err
		}
		failure[i] = next
	}
	return nil
}

func advanceLikeKMP(b *likeSearchBudget, failure []int, matched int, equal func(int) bool) (int, error) {
	for {
		if err := b.charge(); err != nil {
			return 0, err
		}
		if equal(matched) {
			return matched + 1, nil
		}
		if matched == 0 {
			return 0, nil
		}
		matched = failure[matched-1]
	}
}

// likeShiftAndMaxMaskWords bounds the total Shift-And mask memory per
// segment search (32768 uint64 words = 256KiB).
const likeShiftAndMaxMaskWords = 32768

// shiftAndLikeSegmentFits reports whether the segment's Shift-And masks
// stay inside the word budget: one mask word-slice per distinct literal
// weight vector plus the wildcard mask.
func shiftAndLikeSegmentFits(seg likeSegment) bool {
	words := (seg.width + 63) / 64
	distinct := make(map[string]struct{})
	for _, token := range seg.tokens {
		if token.Kind != LikeTokenLiteral {
			continue
		}
		for _, weights := range token.Chars {
			distinct[likeWeightsKey(weights)] = struct{}{}
		}
	}
	return (len(distinct)+1)*words <= likeShiftAndMaxMaskWords
}

// shiftAndLikeSegment runs the bit-parallel Shift-And search for a segment
// with '_' positions: bit j of the state is live when the segment's first
// j+1 positions match the subject ending at the current character. Each
// distinct literal weight vector maps to the mask of positions expecting
// it; '_' positions are set in every effective mask. The scan stops at the
// first complete match, which is the leftmost occurrence, and charges one
// shared budget step per subject character examined.
func shiftAndLikeSegment(b *likeSearchBudget, seg likeSegment, chars [][]uint32, from, limit int) (int, bool, error) {
	w := seg.width
	words := (w + 63) / 64
	masks := make(map[string][]uint64)
	wild := make([]uint64, words)
	pos := 0
	for _, token := range seg.tokens {
		if token.Kind == LikeTokenAnyOne {
			wild[pos/64] |= 1 << uint(pos%64)
			pos++
			continue
		}
		for _, weights := range token.Chars {
			key := likeWeightsKey(weights)
			mask, ok := masks[key]
			if !ok {
				mask = make([]uint64, words)
				masks[key] = mask
			}
			mask[pos/64] |= 1 << uint(pos%64)
			pos++
		}
	}
	if err := b.ctx.Err(); err != nil {
		return 0, false, err
	}
	topWord, topBit := (w-1)/64, uint((w-1)%64)
	d := make([]uint64, words)
	for i := from; i < limit; i++ {
		if err := b.charge(); err != nil {
			return 0, false, err
		}
		carry := uint64(1)
		for x := 0; x < words; x++ {
			next := d[x] >> 63
			d[x] = (d[x] << 1) | carry
			carry = next
		}
		if mask, ok := masks[likeWeightsKey(chars[i])]; ok {
			for x := 0; x < words; x++ {
				d[x] &= mask[x] | wild[x]
			}
		} else {
			for x := 0; x < words; x++ {
				d[x] &= wild[x]
			}
		}
		if i-from+1 >= w && d[topWord]&(uint64(1)<<topBit) != 0 {
			return i + 1, true, nil
		}
	}
	return 0, false, nil
}

// anchorLikeSegmentSearch is the over-budget fallback for segments whose
// Shift-And masks would exceed the word budget: it KMP-searches the
// segment's longest literal token and verifies each candidate position
// against the whole segment. The leftmost verified candidate is the
// leftmost occurrence. Its cumulative charged comparisons are capped at
// max(1<<20, 4 × words × subjectChars) with words = ceil((width+1)/64),
// a small multiple of the Shift-And cost the segment would have used had
// its masks fit; crossing the cap raises the bounded resource-limit
// error, so an adversarial fragmented pattern (thousands of one-character
// literals separated by '_') cannot multiply candidates by verification
// width into hundreds of millions of uncancellable comparisons (issue
// #31175 design, invariant 7).
func anchorLikeSegmentSearch(b *likeSearchBudget, seg likeSegment, chars [][]uint32, from, limit int) (int, bool, error) {
	anchor := -1
	anchorOff, anchorLen := 0, 0
	off := 0
	for i, token := range seg.tokens {
		if token.Kind == LikeTokenLiteral && len(token.Chars) > anchorLen {
			anchor = i
			anchorOff = off
			anchorLen = len(token.Chars)
		}
		off += likeTokenWidth(token)
	}
	words := (seg.width + 1 + 63) / 64
	bound := int64(4) * int64(words) * int64(len(chars))
	if bound < 1<<20 {
		bound = 1 << 20
	}
	prevLimit, prevLimitErr := b.limit, b.limitErr
	b.limit = b.total + bound
	b.limitErr = &LikeResourceLimitError{Bound: bound, Width: seg.width, SubjectChars: len(chars)}
	defer func() { b.limit, b.limitErr = prevLimit, prevLimitErr }()
	for i := from + anchorOff; ; {
		end, ok, err := kmpLikeLiteral(b, seg.tokens[anchor].Chars, chars, i, limit)
		if err != nil || !ok {
			return 0, false, err
		}
		start := end - anchorLen - anchorOff
		if start < from || start+seg.width > limit {
			return 0, false, nil
		}
		ok, err = matchLikeFixedSpan(b, seg.tokens, chars, start)
		if err != nil {
			return 0, false, err
		}
		if ok {
			return start + seg.width, true, nil
		}
		i = start + anchorOff + 1
	}
}

// likeWeightsKey encodes one character's weight stream as a map key.
func likeWeightsKey(weights []uint32) string {
	var b strings.Builder
	b.Grow(4 * len(weights))
	var buf [4]byte
	for _, w := range weights {
		binary.LittleEndian.PutUint32(buf[:], w)
		b.Write(buf[:])
	}
	return b.String()
}

// likeTokenWidth is the number of value characters one token consumes when
// its position is determined: a literal consumes its characters, '_' one
// character. AnySeq has no fixed width and never reaches this helper.
func likeTokenWidth(token LikeToken) int {
	if token.Kind == LikeTokenLiteral {
		return len(token.Chars)
	}
	return 1
}

// matchLikeFixedSpan compares tokens that contain no AnySeq against the
// value characters starting at chars[start]. The caller guarantees the
// total token width fits, so every AnyOne position is valid. Literal runs
// compare through likeCharsEqual, which bounds the work between ctx checks.
func matchLikeFixedSpan(b *likeSearchBudget, tokens []LikeToken, chars [][]uint32, start int) (bool, error) {
	pos := start
	for _, token := range tokens {
		if token.Kind != LikeTokenLiteral {
			// A single-character wildcard consumes one shared comparison step,
			// the same as one literal character (issue #31175 review).
			if err := b.charge(); err != nil {
				return false, err
			}
			pos++
			continue
		}
		width := len(token.Chars)
		eq, err := likeCharsEqual(b, token.Chars, chars[pos:pos+width])
		if err != nil {
			return false, err
		}
		if !eq {
			return false, nil
		}
		pos += width
	}
	return true, nil
}

// likeCharsEqual compares one literal run character by character, charging one
// shared comparison step per character so cancellation and the optional total
// work bound stay exact (issue #31175 review).
func likeCharsEqual(b *likeSearchBudget, pattern, value [][]uint32) (bool, error) {
	for i := range pattern {
		if err := b.charge(); err != nil {
			return false, err
		}
		if !slices.Equal(pattern[i], value[i]) {
			return false, nil
		}
	}
	return true, nil
}
