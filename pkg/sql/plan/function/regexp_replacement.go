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
	"encoding/binary"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/regexp"
)

const regexpReplaceMaxResultBytes = int64(types.MaxBlobLen)

type regexpReplacementTemplate struct {
	program   []byte
	groupMask []uint64
	groupRefs []byte
	hasGroups bool
}

func regexpReplacementNeedsExpansion(replacement string) bool {
	return strings.ContainsAny(replacement, "$\\")
}

// regexpReplaceOutputUpperBound matches the conservative output-size bound:
// source + (source+1)*replacement. False means the arithmetic overflowed.
func regexpReplaceOutputUpperBound(sourceBytes, replacementBytes int) (uint64, bool) {
	source := uint64(sourceBytes)
	replacement := uint64(replacementBytes)
	maxUint := ^uint64(0)
	matchSlots := source + 1
	if replacement != 0 && matchSlots > (maxUint-source)/replacement {
		return 0, false
	}
	return source + matchSlots*replacement, true
}

func invalidRegexpReplacementTemplate() error {
	return moerr.NewInvalidInputNoCtx("regexp_replace: invalid replacement template")
}

type regexpCaptureNames interface {
	NumSubexp() int
	SubexpIndex(string) int
}

func parseRegexpReplacementTemplate(replacement string, reg regexpCaptureNames) (regexpReplacementTemplate, error) {
	template := regexpReplacementTemplate{
		program: make([]byte, 0, min(len(replacement), 64<<10)),
	}
	for i := 0; i < len(replacement); {
		switch replacement[i] {
		case '\\':
			if i+1 == len(replacement) {
				// ICU treats a trailing quote character as having no following
				// character to quote; it contributes no output byte.
				i = len(replacement)
				continue
			}
			template.program = append(template.program, replacement[i+1])
			i += 2
		case '$':
			group, next, err := parseRegexpReplacementGroup(replacement, i+1, reg)
			if err != nil {
				return regexpReplacementTemplate{}, err
			}
			template.appendGroup(group)
			i = next
		default:
			template.program = append(template.program, replacement[i])
			i++
		}
	}
	return template, nil
}

func (t *regexpReplacementTemplate) appendGroup(group int) {
	position := len(t.program)
	t.program = append(t.program, 0)
	word := position / 64
	for len(t.groupMask) <= word {
		t.groupMask = append(t.groupMask, 0)
	}
	t.groupMask[word] |= uint64(1) << uint(position%64)
	var encoded [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(encoded[:], uint64(group))
	t.groupRefs = append(t.groupRefs, encoded[:n]...)
	t.hasGroups = true
}

func (t *regexpReplacementTemplate) isGroup(position int) bool {
	return position/64 < len(t.groupMask) &&
		t.groupMask[position/64]&(uint64(1)<<uint(position%64)) != 0
}

func (t *regexpReplacementTemplate) visit(visit func(group int, literal []byte) error) error {
	groupOffset := 0
	literalStart := 0
	for position := 0; position < len(t.program); position++ {
		if !t.isGroup(position) {
			continue
		}
		if literalStart < position {
			if err := visit(-1, t.program[literalStart:position]); err != nil {
				return err
			}
		}
		group, n := binary.Uvarint(t.groupRefs[groupOffset:])
		groupOffset += n
		if err := visit(int(group), nil); err != nil {
			return err
		}
		literalStart = position + 1
	}
	if literalStart < len(t.program) {
		return visit(-1, t.program[literalStart:])
	}
	return nil
}

func parseRegexpReplacementGroup(replacement string, start int, reg regexpCaptureNames) (group, next int, err error) {
	if start >= len(replacement) {
		return 0, start, invalidRegexpReplacementTemplate()
	}
	if replacement[start] == '{' {
		closeRelative := strings.IndexByte(replacement[start+1:], '}')
		if closeRelative < 0 {
			return 0, start, invalidRegexpReplacementTemplate()
		}
		closeAt := start + 1 + closeRelative
		name := replacement[start+1 : closeAt]
		group := reg.SubexpIndex(name)
		if name == "" || group < 0 {
			return 0, start, invalidRegexpReplacementTemplate()
		}
		return group, closeAt + 1, nil
	}
	if replacement[start] < '0' || replacement[start] > '9' {
		return 0, start, invalidRegexpReplacementTemplate()
	}

	maxGroup := reg.NumSubexp()
	group = int(replacement[start] - '0')
	if group > maxGroup {
		return 0, start, moerr.WithMySQLDiagnostic(invalidRegexpReplacementTemplate(),
			moerr.ER_REGEXP_INDEX_OUTOFBOUNDS_ERROR, moerr.MySQLDefaultSqlState)
	}
	next = start + 1
	for next < len(replacement) && replacement[next] >= '0' && replacement[next] <= '9' {
		digit := int(replacement[next] - '0')
		if digit > maxGroup || group > (maxGroup-digit)/10 {
			break
		}
		group = group*10 + digit
		next++
	}
	return group, next, nil
}

func regexpReplacementSizeError(maxBytes int64) error {
	return moerr.NewInvalidInputNoCtxf(
		"regexp_replace result exceeds the maximum supported size of %d bytes", maxBytes)
}

func regexpAddReplacementSize(current uint64, size int, maxBytes int64) (uint64, error) {
	if size < 0 || maxBytes < 0 || current > uint64(maxBytes) || uint64(size) > uint64(maxBytes)-current {
		return current, regexpReplacementSizeError(maxBytes)
	}
	return current + uint64(size), nil
}

func regexpAddTemplateSize(
	current uint64,
	indices []int,
	template regexpReplacementTemplate,
	maxBytes int64,
) (uint64, error) {
	err := template.visit(func(group int, literal []byte) error {
		if group < 0 {
			var addErr error
			current, addErr = regexpAddReplacementSize(current, len(literal), maxBytes)
			return addErr
		}
		start, end := indices[group*2], indices[group*2+1]
		if start < 0 || end < 0 {
			return nil
		}
		var addErr error
		current, addErr = regexpAddReplacementSize(current, end-start, maxBytes)
		return addErr
	})
	return current, err
}

func regexpWriteTemplate(b *strings.Builder, str string, indices []int, template regexpReplacementTemplate) {
	_ = template.visit(func(group int, literal []byte) error {
		if group < 0 {
			b.Write(literal)
			return nil
		}
		start, end := indices[group*2], indices[group*2+1]
		if start >= 0 && end >= 0 {
			b.WriteString(str[start:end])
		}
		return nil
	})
}

func regexpAdvancePosition(str string, offset int) int {
	if offset >= len(str) {
		return len(str) + 1
	}
	_, size := utf8.DecodeRuneInString(str[offset:])
	return offset + size
}

// regexpVisitSubmatchesFrom streams non-overlapping matches starting at or
// after startByte while preserving full-subject context for assertions and
// following MySQL/ICU zero-width advancement semantics. The index slice is
// valid only until the next match.
func regexpVisitSubmatchesFrom(
	reg *regexp.Regexp,
	str string,
	startByte int,
	limit int64,
	visit func([]int) error,
) (int64, error) {
	visited := int64(0)
	nextStart := startByte
	var indices []int
	for nextStart <= len(str) {
		indices = reg.FindStringSubmatchIndexFrom(str, nextStart, indices)
		if indices == nil {
			break
		}
		if err := visit(indices); err != nil {
			return visited, err
		}
		visited++
		if limit > 0 && visited >= limit {
			break
		}
		if indices[0] == indices[1] {
			nextStart = regexpAdvancePosition(str, indices[1])
		} else {
			nextStart = indices[1]
		}
	}
	return visited, nil
}

func regexpNthSubmatchesFrom(
	reg *regexp.Regexp,
	str string,
	startByte int,
	occurrence int64,
) ([]int, bool) {
	var selected []int
	visited, _ := regexpVisitSubmatchesFrom(reg, str, startByte, occurrence, func(indices []int) error {
		selected = indices
		return nil
	})
	return selected, visited >= occurrence
}

func regexpNthMatchFrom(
	reg *regexp.Regexp,
	str string,
	startByte int,
	occurrence int64,
) ([2]int, bool) {
	var selected [2]int
	visited, _ := regexpVisitSubmatchesFrom(reg, str, startByte, occurrence, func(indices []int) error {
		selected = [2]int{indices[0], indices[1]}
		return nil
	})
	return selected, visited >= occurrence
}

func regexpReplaceLiteralWithLimit(
	reg *regexp.Regexp,
	str, repl string,
	startByte int,
	occurrence int64,
	maxBytes int64,
) (string, error) {
	if occurrence > 0 {
		match, found := regexpNthMatchFrom(reg, str, startByte, occurrence)
		if !found {
			return str, nil
		}
		size, err := regexpAddReplacementSize(0, match[0], maxBytes)
		if err == nil {
			size, err = regexpAddReplacementSize(size, len(repl), maxBytes)
		}
		if err == nil {
			size, err = regexpAddReplacementSize(size, len(str)-match[1], maxBytes)
		}
		if err != nil {
			return "", err
		}
		var result strings.Builder
		result.Grow(int(size))
		result.WriteString(str[:match[0]])
		result.WriteString(repl)
		result.WriteString(str[match[1]:])
		return result.String(), nil
	}

	var size uint64
	last := 0
	matched := false
	_, err := regexpVisitSubmatchesFrom(reg, str, startByte, 0, func(indices []int) error {
		var addErr error
		size, addErr = regexpAddReplacementSize(size, indices[0]-last, maxBytes)
		if addErr == nil {
			size, addErr = regexpAddReplacementSize(size, len(repl), maxBytes)
		}
		if addErr != nil {
			return addErr
		}
		last = indices[1]
		matched = true
		return nil
	})
	if err != nil {
		return "", err
	}
	if !matched {
		return str, nil
	}
	size, err = regexpAddReplacementSize(size, len(str)-last, maxBytes)
	if err != nil {
		return "", err
	}

	var result strings.Builder
	result.Grow(int(size))
	last = 0
	_, _ = regexpVisitSubmatchesFrom(reg, str, startByte, 0, func(indices []int) error {
		result.WriteString(str[last:indices[0]])
		result.WriteString(repl)
		last = indices[1]
		return nil
	})
	result.WriteString(str[last:])
	return result.String(), nil
}

func regularReplaceWithTemplate(
	reg *regexp.Regexp,
	str, replacement string,
	startByte int,
	occurrence int64,
	maxBytes int64,
) (string, error) {
	if occurrence > 0 {
		indices, found := regexpNthSubmatchesFrom(reg, str, startByte, occurrence)
		if !found {
			return str, nil
		}
		template, err := parseRegexpReplacementTemplate(replacement, reg)
		if err != nil {
			return "", err
		}
		if !template.hasGroups {
			return regexpReplaceLiteralWithLimit(reg, str, string(template.program), startByte, occurrence, maxBytes)
		}
		size, err := regexpAddReplacementSize(0, indices[0], maxBytes)
		if err == nil {
			size, err = regexpAddTemplateSize(size, indices, template, maxBytes)
		}
		if err == nil {
			size, err = regexpAddReplacementSize(size, len(str)-indices[1], maxBytes)
		}
		if err != nil {
			return "", err
		}
		var result strings.Builder
		result.Grow(int(size))
		result.WriteString(str[:indices[0]])
		regexpWriteTemplate(&result, str, indices, template)
		result.WriteString(str[indices[1]:])
		return result.String(), nil
	}

	// When the conservative bound fits comfortably under maxBytes, every
	// non-overlapping match expansion is mathematically bounded by upperBound.
	upperBound, bounded := regexpReplaceOutputUpperBound(len(str), len(replacement))
	if bounded && upperBound <= uint64(maxBytes/2) {
		var result strings.Builder
		last := 0
		parsed := false
		var template regexpReplacementTemplate
		_, err := regexpVisitSubmatchesFrom(reg, str, startByte, 0, func(indices []int) error {
			if !parsed {
				var parseErr error
				template, parseErr = parseRegexpReplacementTemplate(replacement, reg)
				if parseErr != nil {
					return parseErr
				}
				result.Grow(min(len(str), 64<<10))
				parsed = true
			}
			result.WriteString(str[last:indices[0]])
			regexpWriteTemplate(&result, str, indices, template)
			last = indices[1]
			return nil
		})
		if err != nil {
			return "", err
		}
		if !parsed {
			return str, nil
		}
		result.WriteString(str[last:])
		return result.String(), nil
	}

	template, size, found, err := regexpMeasureAllTemplateOutput(reg, str, replacement, startByte, maxBytes)
	if err != nil {
		return "", err
	}
	if !found {
		return str, nil
	}
	var result strings.Builder
	result.Grow(int(size))
	last := 0
	_, _ = regexpVisitSubmatchesFrom(reg, str, startByte, 0, func(indices []int) error {
		result.WriteString(str[last:indices[0]])
		regexpWriteTemplate(&result, str, indices, template)
		last = indices[1]
		return nil
	})
	result.WriteString(str[last:])
	return result.String(), nil
}

func regexpMeasureAllTemplateOutput(
	reg *regexp.Regexp,
	str, replacement string,
	startByte int,
	maxBytes int64,
) (regexpReplacementTemplate, uint64, bool, error) {
	var template regexpReplacementTemplate
	var size uint64
	last := 0
	parsed := false
	matched := false
	_, err := regexpVisitSubmatchesFrom(reg, str, startByte, 0, func(indices []int) error {
		if !parsed {
			var parseErr error
			template, parseErr = parseRegexpReplacementTemplate(replacement, reg)
			if parseErr != nil {
				return parseErr
			}
			parsed = true
		}
		var addErr error
		size, addErr = regexpAddReplacementSize(size, indices[0]-last, maxBytes)
		if addErr == nil {
			size, addErr = regexpAddTemplateSize(size, indices, template, maxBytes)
		}
		if addErr != nil {
			return addErr
		}
		last = indices[1]
		matched = true
		return nil
	})
	if err != nil {
		return regexpReplacementTemplate{}, 0, matched, err
	}
	if !matched {
		return regexpReplacementTemplate{}, 0, false, nil
	}
	size, err = regexpAddReplacementSize(size, len(str)-last, maxBytes)
	if err != nil {
		return regexpReplacementTemplate{}, 0, true, err
	}
	return template, size, true, nil
}
