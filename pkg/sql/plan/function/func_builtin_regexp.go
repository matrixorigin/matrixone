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
	"bytes"
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dlclark/regexp2"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/regexp"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/unicode"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	DefaultEscapeChar = '\\'

	mapSizeForRegexp = 100
)

type opBuiltInRegexp struct {
	regMap regexpSet
}

func newOpBuiltInRegexp() *opBuiltInRegexp {
	return &opBuiltInRegexp{
		regMap: regexpSet{
			mp: make(map[string]*regexp.Regexp, mapSizeForRegexp),
		},
	}
}

func patternCharset(parameters []*vector.Vector) (bool, bool) {
	charset := parameters[0].GetType().Charset
	binary := charset == types.CharsetBinary
	if charset == types.CharsetUTF8 {
		for _, parameter := range parameters {
			binary = binary || parameter.GetIsBin() || parameter.GetPrepareParamKind() == vector.PrepareParamBinaryString
		}
	}
	generalCI := charset == types.CharsetUTF8 && !binary
	return binary, generalCI
}

func (op *opBuiltInRegexp) likeFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	binary, generalCI := patternCharset(parameters)
	if len(parameters) == 3 {
		return op.likeFnWithEscape(parameters, result, proc, length, selectList, false, generalCI, binary)
	}
	if binary {
		return opBinaryBytesBytesToFixedWithErrorCheck[bool](parameters, result, proc, length,
			op.regMap.byteLikeMatchFn(proc.Ctx, parameters[1].IsConst(), DefaultEscapeChar, true), selectList)
	}
	if generalCI {
		if parameters[1].IsConst() && !selectList.IgnoreAllRow() && selectList.ShouldEvalAllRow() {
			optimized, err := optimizeGeneralCILike(proc.Ctx,
				vector.GenerateFunctionStrParameter(parameters[0]), vector.GenerateFunctionStrParameter(parameters[1]),
				vector.MustFunctionResult[bool](result), length)
			if optimized {
				return err
			}
		}
		return opBinaryBytesBytesToFixedWithErrorCheck[bool](parameters, result, proc, length,
			op.regMap.likeMatchFn(proc.Ctx, parameters[1].IsConst(), DefaultEscapeChar, true, false, true), selectList)
	}

	return op.likeFnDefault(parameters, result, proc, length, selectList, false, false)
}

// Persisted LIKE plans use the released behavior regardless of the vector
// charset. Only fresh overloads infer binary or case-insensitive matching.
func (op *opBuiltInRegexp) legacyLikeFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	if len(parameters) == 3 {
		return op.likeFnWithEscape(parameters, result, proc, length, selectList, false, false, false)
	}
	return op.likeFnDefault(parameters, result, proc, length, selectList, false, true)
}

func (op *opBuiltInRegexp) likeFnDefault(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList, caseInsensitive, legacyByteEdges bool) error {
	p1 := vector.GenerateFunctionStrParameter(parameters[0])
	p2 := vector.GenerateFunctionStrParameter(parameters[1])
	rs := vector.MustFunctionResult[bool](result)

	if parameters[1].IsConst() && !selectList.IgnoreAllRow() && selectList.ShouldEvalAllRow() {
		fold := func(value []byte) []byte { return value }
		if caseInsensitive {
			fold = sqlcompat.ToLowerBytes
			if legacyByteEdges {
				fold = bytes.ToLower
			}
		}
		optimized, err := optimizeRuleForLike(proc.Ctx, p1, p2, rs, length, fold, legacyByteEdges)
		if optimized {
			return err
		}
	}

	return opBinaryBytesBytesToFixedWithErrorCheck[bool](parameters, result, proc, length,
		op.regMap.likeMatchFn(proc.Ctx, parameters[1].IsConst(), DefaultEscapeChar, true, caseInsensitive, false), selectList)
}

// Constant literal and prefix patterns are common for ENUM filters. Compare
// collation weights directly instead of folding every value into a regexp.
func optimizeGeneralCILike(ctx context.Context, values, patterns vector.FunctionParameterWrapper[types.Varlena], out *vector.FunctionResult[bool], length int) (bool, error) {
	pattern, null := patterns.GetStrValue(0)
	if null || len(pattern) > 4096 || bytes.ContainsAny(pattern, `\_`) {
		return false, nil
	}
	for _, b := range pattern {
		if b >= utf8.RuneSelf {
			return false, nil
		}
	}
	prefix := false
	if i := bytes.IndexByte(pattern, '%'); i >= 0 {
		if i != len(pattern)-1 {
			return false, nil
		}
		prefix, pattern = true, pattern[:i]
	}
	match := collation.EqualGeneralCI
	if prefix {
		match = collation.HasPrefixGeneralCI
	}
	want := functionUtil.QuickBytesToStr(pattern)
	for i := uint64(0); i < uint64(length); i++ {
		if likeBatchCanceled(ctx, i) {
			return true, ctx.Err()
		}
		value, isNull := values.GetStrValue(i)
		if err := out.Append(!isNull && match(functionUtil.QuickBytesToStr(value), want), isNull); err != nil {
			return true, err
		}
	}
	return true, nil
}

func (op *opBuiltInRegexp) iLikeFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	if len(parameters) == 3 {
		return op.likeFnWithEscape(parameters, result, proc, length, selectList, true, false, false)
	}

	return op.likeFnDefault(parameters, result, proc, length, selectList, true, false)
}

func (op *opBuiltInRegexp) legacyILikeFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return op.likeFnDefault(parameters, result, proc, length, selectList, true, true)
}

func (op *opBuiltInRegexp) likeFnWithEscape(
	parameters []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	selectList *FunctionSelectList,
	caseInsensitive bool,
	generalCI bool,
	binary bool,
) error {
	escape, escapeEnabled, err := likeEscape(parameters[2], proc, binary)
	if err != nil {
		return err
	}
	if binary {
		return opBinaryBytesBytesToFixedWithErrorCheck[bool](parameters[:2], result, proc, length,
			op.regMap.byteLikeMatchFn(proc.Ctx, parameters[1].IsConst(), escape, escapeEnabled), selectList)
	}
	return opBinaryBytesBytesToFixedWithErrorCheck[bool](parameters[:2], result, proc, length,
		op.regMap.likeMatchFn(proc.Ctx, parameters[1].IsConst(), escape, escapeEnabled, caseInsensitive, generalCI), selectList)
}

func likeEscape(arg *vector.Vector, proc *process.Process, binary bool) (rune, bool, error) {
	if !arg.IsConst() {
		return 0, false, moerr.NewInvalidInputNoCtx("Incorrect arguments to ESCAPE")
	}
	var escapeBytes []byte
	escapeIsNull := arg.IsConstNull()
	if !escapeIsNull {
		escapeParam := vector.GenerateFunctionStrParameter(arg)
		var isNull bool
		escapeBytes, isNull = escapeParam.GetStrValue(0)
		escapeIsNull = isNull
	}

	escapeEnabled := false
	var escape rune
	if !escapeIsNull {
		if (binary && len(escapeBytes) > 1) || (!binary && (!utf8.Valid(escapeBytes) || utf8.RuneCount(escapeBytes) > 1)) {
			return 0, false, moerr.NewInvalidInputNoCtx("Incorrect arguments to ESCAPE")
		}
		if len(escapeBytes) == 0 && sessionNoBackslashEscapes(proc) {
			return 0, false, moerr.NewInvalidInputNoCtx("Incorrect arguments to ESCAPE")
		}

		escapeEnabled = len(escapeBytes) != 0
		if escapeEnabled {
			if binary {
				escape = rune(escapeBytes[0])
			} else {
				escape, _ = utf8.DecodeRune(escapeBytes)
			}
		}
	}
	return escape, escapeEnabled, nil
}

// Go regexp operates on runes. Represent each byte as one rune to retain its
// linear-time matcher while making '_' consume exactly one byte.
func (rs *regexpSet) byteLikeMatchFn(ctx context.Context, constantPattern bool, escape rune, escapeEnabled bool) func([]byte, []byte) (bool, error) {
	match := rs.likeMatchFn(ctx, constantPattern, escape, escapeEnabled, false, false)
	var valueRunes, patternRunes []byte
	patternReady := false
	encode := func(dst, src []byte) ([]byte, error) {
		dst = dst[:0]
		for i, b := range src {
			if i&4095 == 0 {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				default:
				}
			}
			dst = utf8.AppendRune(dst, rune(b))
		}
		return dst, nil
	}
	return func(value, pattern []byte) (bool, error) {
		var err error
		valueRunes, err = encode(valueRunes, value)
		if err != nil {
			return false, err
		}
		if !constantPattern || !patternReady {
			patternRunes, err = encode(patternRunes, pattern)
			if err != nil {
				return false, err
			}
			patternReady = true
		}
		return match(valueRunes, patternRunes)
	}
}

// Probe only once per 256 fast-path rows; leave error retrieval on the cold path.
func likeBatchCanceled(ctx context.Context, row uint64) bool {
	if row&255 != 0 {
		return false
	}
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

func optimizeRuleForLike(ctx context.Context, p1, p2 vector.FunctionParameterWrapper[types.Varlena], rs *vector.FunctionResult[bool], length int,
	specialFnForV func([]byte) []byte, legacyByteEdges bool) (bool, error) {
	firstWidth := func(value []byte) int { _, width := utf8.DecodeRune(value); return width }
	lastWidth := func(value []byte) int { _, width := utf8.DecodeLastRune(value); return width }
	if legacyByteEdges {
		// v4.2.9's fast paths count '_' as one byte. Its non-fast
		// regexp fallback continues to match characters.
		byteWidth := func(value []byte) int {
			if len(value) == 0 {
				return 0
			}
			return 1
		}
		firstWidth, lastWidth = byteWidth, byteWidth
	}

	pat, null := p2.GetStrValue(0)
	if null {
		nulls.AddRange(rs.GetResultVector().GetNulls(), 0, uint64(length))
		return true, nil
	}
	pat = specialFnForV(pat)

	n := len(pat)
	// opt rule #1: if expr is empty string, only empty string like empty string.
	if n == 0 {
		for i := uint64(0); i < uint64(length); i++ {
			if likeBatchCanceled(ctx, i) {
				return true, ctx.Err()
			}
			v1, null1 := p1.GetStrValue(i)
			v1 = specialFnForV(v1)
			if err := rs.Append(len(v1) == 0, null1); err != nil {
				return true, err
			}
		}
		return true, nil
	}
	// opt rule #2.1: anything matches %
	if n == 1 && pat[0] == '%' {
		for i := uint64(0); i < uint64(length); i++ {
			if likeBatchCanceled(ctx, i) {
				return true, ctx.Err()
			}
			_, null1 := p1.GetStrValue(i)
			if err := rs.Append(true, null1); err != nil {
				return true, err
			}
		}
		return true, nil
	}
	// opt rule #2.2: a single wildcard consumes one text or legacy byte edge.
	if n == 1 && pat[0] == '_' {
		for i := uint64(0); i < uint64(length); i++ {
			if likeBatchCanceled(ctx, i) {
				return true, ctx.Err()
			}
			v1, null1 := p1.GetStrValue(i)
			v1 = specialFnForV(v1)
			width := firstWidth(v1)
			if err := rs.Append(width != 0 && width == len(v1), null1); err != nil {
				return true, err
			}
		}
		return true, nil
	}
	// opt rule #2.3: single char, no wild card, so it is a simple compare eq.
	if n == 1 && pat[0] != '_' && pat[0] != '%' {
		for i := uint64(0); i < uint64(length); i++ {
			if likeBatchCanceled(ctx, i) {
				return true, ctx.Err()
			}
			v1, null1 := p1.GetStrValue(i)
			v1 = specialFnForV(v1)
			if err := rs.Append(len(v1) == 1 && v1[0] == pat[0], null1); err != nil {
				return true, err
			}
		}
		return true, nil
	}

	// opt rule #3: [_%]somethingInBetween[_%]
	if n > 1 {
		c0, c1 := pat[0], pat[n-1]
		if !bytes.ContainsAny(pat[1:len(pat)-1], "_%") {
			if n > 2 && pat[n-2] == DefaultEscapeChar {
				c1 = DefaultEscapeChar
			}
			switch {
			case !(c0 == '%' || c0 == '_') && !(c1 == '%' || c1 == '_'):
				// Rule 4.1: no wild card, so it is a simple compare eq.
				literal := functionUtil.RemoveEscapeChar(pat, DefaultEscapeChar)
				for i := uint64(0); i < uint64(length); i++ {
					if likeBatchCanceled(ctx, i) {
						return true, ctx.Err()
					}
					v1, null1 := p1.GetStrValue(i)
					v1 = specialFnForV(v1)
					if err := rs.Append(len(v1) == len(literal) && bytes.Equal(literal, v1), null1); err != nil {
						return true, err
					}
				}
				return true, nil

			case c0 == '_' && !(c1 == '%' || c1 == '_'):
				// Rule 4.2: _foobarzoo,
				literal := functionUtil.RemoveEscapeChar(pat[1:], DefaultEscapeChar)
				for i := uint64(0); i < uint64(length); i++ {
					if likeBatchCanceled(ctx, i) {
						return true, ctx.Err()
					}
					v1, null1 := p1.GetStrValue(i)
					v1 = specialFnForV(v1)
					width := firstWidth(v1)
					if err := rs.Append(width != 0 && bytes.Equal(literal, v1[width:]), null1); err != nil {
						return true, err
					}
				}
				return true, nil

			case c0 == '%' && !(c1 == '%' || c1 == '_'):
				// Rule 4.3, %foobarzoo, it turns into a suffix match.
				suffix := functionUtil.RemoveEscapeChar(pat[1:], DefaultEscapeChar)
				for i := uint64(0); i < uint64(length); i++ {
					if likeBatchCanceled(ctx, i) {
						return true, ctx.Err()
					}
					v1, null1 := p1.GetStrValue(i)
					v1 = specialFnForV(v1)
					if err := rs.Append(bytes.HasSuffix(v1, suffix), null1); err != nil {
						return true, err
					}
				}
				return true, nil

			case c1 == '_' && !(c0 == '%' || c0 == '_'):
				// Rule 4.4, foobarzoo_, it turns into eq ingoring last char.
				prefix := functionUtil.RemoveEscapeChar(pat[:n-1], DefaultEscapeChar)
				for i := uint64(0); i < uint64(length); i++ {
					if likeBatchCanceled(ctx, i) {
						return true, ctx.Err()
					}
					v1, null1 := p1.GetStrValue(i)
					v1 = specialFnForV(v1)
					width := lastWidth(v1)
					if err := rs.Append(width != 0 && bytes.Equal(prefix, v1[:len(v1)-width]), null1); err != nil {
						return true, err
					}
				}
				return true, nil

			case c1 == '%' && !(c0 == '%' || c0 == '_'):
				// Rule 4.5 foobarzoo%, prefix match
				prefix := functionUtil.RemoveEscapeChar(pat[:n-1], DefaultEscapeChar)
				for i := uint64(0); i < uint64(length); i++ {
					if likeBatchCanceled(ctx, i) {
						return true, ctx.Err()
					}
					v1, null1 := p1.GetStrValue(i)
					v1 = specialFnForV(v1)
					if err := rs.Append(bytes.HasPrefix(v1, prefix), null1); err != nil {
						return true, err
					}
				}
				return true, nil

			case c0 == '%' && c1 == '%':
				// Rule 4.6 %foobarzoo%, now it is contains
				substr := functionUtil.RemoveEscapeChar(pat[1:n-1], DefaultEscapeChar)
				for i := uint64(0); i < uint64(length); i++ {
					if likeBatchCanceled(ctx, i) {
						return true, ctx.Err()
					}
					v1, null1 := p1.GetStrValue(i)
					v1 = specialFnForV(v1)
					if err := rs.Append(bytes.Contains(v1, substr), null1); err != nil {
						return true, err
					}
				}
				return true, nil

			case c0 == '%' && c1 == '_':
				// Rule 4.7 %foobarzoo_,
				suffix := functionUtil.RemoveEscapeChar(pat[1:n-1], DefaultEscapeChar)
				for i := uint64(0); i < uint64(length); i++ {
					if likeBatchCanceled(ctx, i) {
						return true, ctx.Err()
					}
					v1, null1 := p1.GetStrValue(i)
					v1 = specialFnForV(v1)
					width := lastWidth(v1)
					if err := rs.Append(width != 0 && bytes.HasSuffix(v1[:len(v1)-width], suffix), null1); err != nil {
						return true, err
					}
				}
				return true, nil

			case c0 == '_' && c1 == '%':
				// Rule 4.8 _foobarzoo%
				prefix := functionUtil.RemoveEscapeChar(pat[1:n-1], DefaultEscapeChar)
				for i := uint64(0); i < uint64(length); i++ {
					if likeBatchCanceled(ctx, i) {
						return true, ctx.Err()
					}
					v1, null1 := p1.GetStrValue(i)
					v1 = specialFnForV(v1)
					width := firstWidth(v1)
					if err := rs.Append(width != 0 && bytes.HasPrefix(v1[width:], prefix), null1); err != nil {
						return true, err
					}
				}
				return true, nil
			}
		} else if c0 == '%' && c1 == '%' && !bytes.Contains(pat[1:len(pat)-1], []byte{'_'}) && !bytes.Contains(pat, []byte{'\\', '%'}) {
			pat0 := pat[1:]
			var subpats [][]byte
			for {
				idx := bytes.IndexByte(pat0, '%')
				if idx == -1 {
					break
				}
				subpats = append(subpats, pat0[:idx])
				pat0 = pat0[idx+1:]
			}

		outer:
			for i := uint64(0); i < uint64(length); i++ {
				if likeBatchCanceled(ctx, i) {
					return true, ctx.Err()
				}
				v1, null1 := p1.GetStrValue(i)
				if null1 {
					rs.AppendMustNull()
				} else {
					for _, sp := range subpats {
						idx := bytes.Index(v1, sp)
						if idx == -1 {
							rs.AppendMustValue(false)
							continue outer
						}
						v1 = v1[idx+len(sp):]
					}
					rs.AppendMustValue(true)
				}
			}
			return true, nil
		}
	}
	return optimizeAnchoredLikeSegments(ctx, p1, rs, pat, length, specialFnForV)
}

func optimizeAnchoredLikeSegments(ctx context.Context, p1 vector.FunctionParameterWrapper[types.Varlena], rs *vector.FunctionResult[bool], pat []byte, length int, specialFnForV func([]byte) []byte) (bool, error) {
	n := len(pat)
	// Extend the existing percent-segment optimization to anchored patterns.
	// Keep escapes, Unicode literals and '_' on the regexp path. Limiting each
	// literal bounds candidate verification work during substring searches.
	const maxLikeLiteralSegment = 64
	if n > 1 && (pat[0] != '%' || pat[n-1] != '%') && bytes.Contains(pat, []byte{'%'}) {
		for _, b := range pat {
			if b >= utf8.RuneSelf || b == '_' || b == DefaultEscapeChar {
				return false, nil
			}
		}
		segments := bytes.Split(pat, []byte{'%'})
		for _, segment := range segments {
			if len(segment) > maxLikeLiteralSegment {
				return false, nil
			}
		}
		prefix, suffix := segments[0], segments[len(segments)-1]
		for row := uint64(0); row < uint64(length); row++ {
			if likeBatchCanceled(ctx, row) {
				return true, ctx.Err()
			}
			value, isNull := p1.GetStrValue(row)
			value = specialFnForV(value)
			matched := false
			if !isNull && len(value) >= len(prefix)+len(suffix) &&
				bytes.HasPrefix(value, prefix) && bytes.HasSuffix(value, suffix) {
				remaining := value[len(prefix) : len(value)-len(suffix)]
				matched = true
				for _, segment := range segments[1 : len(segments)-1] {
					at := bytes.Index(remaining, segment)
					if at < 0 {
						matched = false
						break
					}
					remaining = remaining[at+len(segment):]
				}
			}
			if err := rs.Append(matched, isNull); err != nil {
				return true, err
			}
		}
		return true, nil
	}
	return false, nil
}

func (op *opBuiltInRegexp) builtInRegMatch(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	_, ci := patternCharset(parameters)
	return opBinaryStrStrToFixedWithErrorCheck[bool](parameters, result, proc, length, func(v1, v2 string) (bool, error) {
		matched, err := op.regMap.matchPredicate(v2, v1, ci)
		if err != nil {
			return false, err
		}
		return matched, nil
	}, selectList)
}

func (op *opBuiltInRegexp) builtInNotRegMatch(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	_, ci := patternCharset(parameters)
	return opBinaryStrStrToFixedWithErrorCheck[bool](parameters, result, proc, length, func(v1, v2 string) (bool, error) {
		matched, err := op.regMap.matchPredicate(v2, v1, ci)
		if err != nil {
			return false, err
		}
		return !matched, nil
	}, selectList)
}

func (op *opBuiltInRegexp) builtInRegexpSubstr(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	p1 := vector.GenerateFunctionStrParameter(parameters[0])
	p2 := vector.GenerateFunctionStrParameter(parameters[1])

	rs := vector.MustFunctionResult[types.Varlena](result)
	switch len(parameters) {
	case 2:
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetStrValue(i)
			v2, null2 := p2.GetStrValue(i)
			if null1 || null2 || len(v2) == 0 {
				if err := rs.AppendBytes(nil, true); err != nil {
					return err
				}
			} else {
				expr, pat := functionUtil.QuickBytesToStr(v1), functionUtil.QuickBytesToStr(v2)
				match, res, err := op.regMap.regularSubstr(pat, expr, 1, 1)
				if err != nil {
					return err
				}
				if err = rs.AppendBytes(functionUtil.QuickStrToBytes(res), !match); err != nil {
					return err
				}
			}
		}

	case 3:
		positions := vector.GenerateFunctionFixedTypeParameter[int64](parameters[2])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetStrValue(i)
			v2, null2 := p2.GetStrValue(i)
			pos, null3 := positions.GetValue(i)
			if null1 || null2 || null3 || len(v2) == 0 {
				if err := rs.AppendBytes(nil, true); err != nil {
					return err
				}
			} else {
				expr, pat := functionUtil.QuickBytesToStr(v1), functionUtil.QuickBytesToStr(v2)
				match, res, err := op.regMap.regularSubstr(pat, expr, pos, 1)
				if err != nil {
					return err
				}
				if err = rs.AppendBytes(functionUtil.QuickStrToBytes(res), !match); err != nil {
					return err
				}
			}
		}

	case 4:
		positions := vector.GenerateFunctionFixedTypeParameter[int64](parameters[2])
		occurrences := vector.GenerateFunctionFixedTypeParameter[int64](parameters[3])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetStrValue(i)
			v2, null2 := p2.GetStrValue(i)
			pos, null3 := positions.GetValue(i)
			ocur, null4 := occurrences.GetValue(i)
			if null1 || null2 || null3 || null4 || len(v2) == 0 {
				if err := rs.AppendBytes(nil, true); err != nil {
					return err
				}
			} else {
				expr, pat := functionUtil.QuickBytesToStr(v1), functionUtil.QuickBytesToStr(v2)
				match, res, err := op.regMap.regularSubstr(pat, expr, pos, ocur)
				if err != nil {
					return err
				}
				if err = rs.AppendBytes(functionUtil.QuickStrToBytes(res), !match); err != nil {
					return err
				}
			}
		}
		return nil

	}
	return nil
}

func (op *opBuiltInRegexp) builtInRegexpInstr(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	p1 := vector.GenerateFunctionStrParameter(parameters[0])
	p2 := vector.GenerateFunctionStrParameter(parameters[1])

	rs := vector.MustFunctionResult[int64](result)
	switch len(parameters) {
	case 2:
		return opBinaryStrStrToFixedWithErrorCheck[int64](parameters, result, proc, length, func(v1, v2 string) (int64, error) {
			return op.regMap.regularInstr(v2, v1, 1, 1, 0)
		}, selectList)

	case 3:
		positions := vector.GenerateFunctionFixedTypeParameter[int64](parameters[2])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetStrValue(i)
			v2, null2 := p2.GetStrValue(i)
			pos, null3 := positions.GetValue(i)
			if null1 || null2 || null3 {
				if err := rs.Append(0, true); err != nil {
					return err
				}
			} else {
				expr, pat := functionUtil.QuickBytesToStr(v1), functionUtil.QuickBytesToStr(v2)
				index, err := op.regMap.regularInstr(pat, expr, pos, 1, 0)
				if err != nil {
					return err
				}
				if err = rs.Append(index, false); err != nil {
					return err
				}
			}
		}

	case 4:
		positions := vector.GenerateFunctionFixedTypeParameter[int64](parameters[2])
		occurrences := vector.GenerateFunctionFixedTypeParameter[int64](parameters[3])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetStrValue(i)
			v2, null2 := p2.GetStrValue(i)
			pos, null3 := positions.GetValue(i)
			ocur, null4 := occurrences.GetValue(i)
			if null1 || null2 || null3 || null4 {
				if err := rs.Append(0, true); err != nil {
					return err
				}
			} else {
				expr, pat := functionUtil.QuickBytesToStr(v1), functionUtil.QuickBytesToStr(v2)
				index, err := op.regMap.regularInstr(pat, expr, pos, ocur, 0)
				if err != nil {
					return err
				}
				if err = rs.Append(index, false); err != nil {
					return err
				}
			}
		}
		return nil

	case 5:
		positions := vector.GenerateFunctionFixedTypeParameter[int64](parameters[2])
		occurrences := vector.GenerateFunctionFixedTypeParameter[int64](parameters[3])
		resultOption := vector.GenerateFunctionFixedTypeParameter[int8](parameters[4])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetStrValue(i)
			v2, null2 := p2.GetStrValue(i)
			pos, null3 := positions.GetValue(i)
			ocur, null4 := occurrences.GetValue(i)
			resOp, null5 := resultOption.GetValue(i)
			if null1 || null2 || null3 || null4 || null5 {
				if err := rs.Append(0, true); err != nil {
					return err
				}
			} else {
				expr, pat := functionUtil.QuickBytesToStr(v1), functionUtil.QuickBytesToStr(v2)
				index, err := op.regMap.regularInstr(pat, expr, pos, ocur, resOp)
				if err != nil {
					return err
				}
				if err = rs.Append(index, false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (op *opBuiltInRegexp) builtInRegexpLike(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	_, defaultCI := patternCharset(parameters[:2])
	p1 := vector.GenerateFunctionStrParameter(parameters[0])
	p2 := vector.GenerateFunctionStrParameter(parameters[1])
	rs := vector.MustFunctionResult[bool](result)

	if len(parameters) == 2 {
		return opBinaryStrStrToFixedWithErrorCheck[bool](parameters, result, proc, length, func(v1, v2 string) (bool, error) {
			match, err := op.regMap.regularLike(v2, v1, "", defaultCI)
			return match, err
		}, selectList)
	} else if len(parameters) == 3 {
		if parameters[2].IsConstNull() {
			nulls.AddRange(rs.GetResultVector().GetNulls(), 0, uint64(length))
			return nil
		}

		p3 := vector.GenerateFunctionStrParameter(parameters[2])
		for i := uint64(0); i < uint64(length); i++ {
			expr, null1 := p1.GetStrValue(i)
			pat, null2 := p2.GetStrValue(i)
			mt, null3 := p3.GetStrValue(i)
			if null1 || null2 || null3 {
				if err := rs.Append(false, true); err != nil {
					return err
				}
			} else {
				match, err := op.regMap.regularLike(string(pat), string(expr), string(mt), defaultCI)
				if err != nil {
					return err
				}
				if err = rs.Append(match, false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (op *opBuiltInRegexp) builtInRegexpReplace(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	p1 := vector.GenerateFunctionStrParameter(parameters[0]) // expr
	p2 := vector.GenerateFunctionStrParameter(parameters[1]) // pat
	p3 := vector.GenerateFunctionStrParameter(parameters[2]) // repl
	rs := vector.MustFunctionResult[types.Varlena](result)

	if parameters[0].IsConstNull() || parameters[1].IsConstNull() || parameters[2].IsConstNull() {
		for i := uint64(0); i < uint64(length); i++ {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
		}
		return nil
	}

	switch len(parameters) {
	case 3:
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetStrValue(i)
			v2, null2 := p2.GetStrValue(i)
			v3, null3 := p3.GetStrValue(i)
			if null1 || null2 || null3 {
				if err := rs.AppendBytes(nil, true); err != nil {
					return err
				}
			} else {
				val, err := op.regMap.regularReplace(functionUtil.QuickBytesToStr(v2), functionUtil.QuickBytesToStr(v1), functionUtil.QuickBytesToStr(v3), 1, 0)
				if err != nil {
					return err
				}
				if err = rs.AppendBytes([]byte(val), false); err != nil {
					return err
				}
			}
		}

	case 4:
		p4 := vector.GenerateFunctionFixedTypeParameter[int64](parameters[3])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetStrValue(i)
			v2, null2 := p2.GetStrValue(i)
			v3, null3 := p3.GetStrValue(i)
			v4, null4 := p4.GetValue(i)
			if null1 || null2 || null3 || null4 {
				if err := rs.AppendBytes(nil, true); err != nil {
					return err
				}
			} else {
				val, err := op.regMap.regularReplace(functionUtil.QuickBytesToStr(v2), functionUtil.QuickBytesToStr(v1), functionUtil.QuickBytesToStr(v3), v4, 0)
				if err != nil {
					return err
				}
				if err = rs.AppendBytes([]byte(val), false); err != nil {
					return err
				}
			}
		}

	case 5:
		p4 := vector.GenerateFunctionFixedTypeParameter[int64](parameters[3])
		p5 := vector.GenerateFunctionFixedTypeParameter[int64](parameters[4])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetStrValue(i)
			v2, null2 := p2.GetStrValue(i)
			v3, null3 := p3.GetStrValue(i)
			v4, null4 := p4.GetValue(i)
			v5, null5 := p5.GetValue(i)
			if null1 || null2 || null3 || null4 || null5 {
				if err := rs.AppendBytes(nil, true); err != nil {
					return err
				}
			} else {
				val, err := op.regMap.regularReplace(functionUtil.QuickBytesToStr(v2), functionUtil.QuickBytesToStr(v1), functionUtil.QuickBytesToStr(v3), v4, v5)
				if err != nil {
					return err
				}
				if err = rs.AppendBytes([]byte(val), false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

type regexpSet struct {
	extended map[string]*regexp2.Regexp
	mp       map[string]*regexp.Regexp
}

func (rs *regexpSet) getRegularMatcher(pat string) (*regexp.Regexp, error) {
	var err error

	reg, ok := rs.mp[pat]
	if !ok {
		if len(rs.mp) == mapSizeForRegexp {
			for key := range rs.mp {
				delete(rs.mp, key)
				break
			}
		}

		reg, err = regexp.Compile(pat)
		if err != nil {
			return nil, err
		}
		rs.mp[pat] = reg
	}
	return reg, nil
}

// Keep the linear matcher for ordinary patterns. Only retry unsupported
// predicate constructs, and bound the backtracking engine's execution time.
func (rs *regexpSet) matchPredicate(pat, str string, ci bool) (bool, error) {
	if pat == "" {
		return false, moerr.NewRegexpIllegalArgumentNoCtx()
	}
	if ci {
		pat = "(?i)" + pat
	}
	if re := rs.extended[pat]; re != nil {
		return re.MatchString(str)
	}
	reg, err := rs.getRegularMatcher(pat)
	if err == nil {
		return reg.MatchString(str), nil
	}
	if !extendedPredicateSyntax(pat) {
		return false, err
	}
	re, compileErr := regexp2.Compile(pat, regexp2.RE2)
	if compileErr != nil {
		return false, err
	}
	re.MatchTimeout = 100 * time.Millisecond
	if rs.extended == nil || len(rs.extended) >= mapSizeForRegexp {
		rs.extended = make(map[string]*regexp2.Regexp)
	}
	rs.extended[pat] = re
	return re.MatchString(str)
}

func extendedPredicateSyntax(pat string) bool {
	for i := 0; i < len(pat); i++ {
		if pat[i] == '\\' {
			i++
			if i < len(pat) && pat[i] >= '1' && pat[i] <= '9' {
				return true
			}
			continue
		}
		if pat[i] == '(' && (strings.HasPrefix(pat[i:], "(?=") || strings.HasPrefix(pat[i:], "(?!") ||
			strings.HasPrefix(pat[i:], "(?<=") || strings.HasPrefix(pat[i:], "(?<!") || strings.HasPrefix(pat[i:], "(?>")) {
			return true
		}
	}
	return false
}

func (rs *regexpSet) regularMatchForLikeOp(pat []byte, str []byte) (match bool, err error) {
	return rs.regularMatchForLikeOpWithEscape(pat, str, DefaultEscapeChar, true, false)
}

func (rs *regexpSet) regularMatchForLikeOpWithEscape(
	pat []byte,
	str []byte,
	escape rune,
	escapeEnabled bool,
	caseInsensitive bool,
) (match bool, err error) {
	reg, err := rs.prepareLikeRegexp(pat, escape, escapeEnabled, caseInsensitive, false)
	if err != nil {
		return false, nil
	}
	if caseInsensitive {
		str = sqlcompat.ToLowerBytes(str)
	}
	return reg.Match(str), nil
}

// A constant pattern is prepared lazily, once per vector evaluation. The
// vector wrapper remains responsible for NULLs and selection, so unevaluated
// rows never prepare a pattern. No state survives into the next batch.
func (rs *regexpSet) likeMatchFn(ctx context.Context, constantPattern bool, escape rune, escapeEnabled, caseInsensitive, generalCI bool) func([]byte, []byte) (bool, error) {
	var reg *regexp.Regexp
	ready := false
	var scratch []byte
	return func(value, pattern []byte) (bool, error) {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		default:
		}
		if !constantPattern && !generalCI {
			return rs.regularMatchForLikeOpWithEscape(pattern, value, escape, escapeEnabled, caseInsensitive)
		}
		if !ready || !constantPattern {
			reg, _ = rs.prepareLikeRegexp(pattern, escape, escapeEnabled, caseInsensitive, generalCI)
			ready = true
		}
		// Preserve the generic LIKE path's false result on regexp compile failure.
		if reg == nil {
			return false, nil
		}
		if caseInsensitive {
			value = sqlcompat.ToLowerBytes(value)
		} else if generalCI {
			scratch = scratch[:0]
			for len(value) > 0 {
				r, size := utf8.DecodeRune(value)
				scratch = utf8.AppendRune(scratch, rune(collation.GeneralCIWeightRune(r)))
				value = value[size:]
			}
			value = scratch
		}
		return reg.Match(value), nil
	}
}

func (rs *regexpSet) prepareLikeRegexp(pat []byte, escape rune, escapeEnabled, caseInsensitive, generalCI bool) (*regexp.Regexp, error) {
	replace := func(s string) string {
		isRegexMeta := func(r rune) bool {
			switch r {
			case '.', '+', '*', '?', '^', '$', '(', ')', '[', ']', '{', '}', '|', '\\':
				return true
			default:
				return false
			}
		}
		appendLiteral := func(buf *bytes.Buffer, r rune) {
			if caseInsensitive {
				r = unicode.ToLower(r)
			} else if generalCI {
				r = rune(collation.GeneralCIWeightRune(r))
			}
			if isRegexMeta(r) {
				buf.WriteByte('\\')
			}
			buf.WriteRune(r)
		}

		var escaped bool
		var buf bytes.Buffer
		buf.Grow(len(s) * 2)
		for len(s) > 0 {
			r, size := utf8.DecodeRuneInString(s)
			s = s[size:]
			if escaped {
				appendLiteral(&buf, r)
				escaped = false
				continue
			}
			switch {
			case escapeEnabled && r == escape:
				escaped = true
			case r == '_':
				buf.WriteByte('.')
			case r == '%':
				buf.WriteString(".*")
			default:
				appendLiteral(&buf, r)
			}
		}
		if escaped {
			appendLiteral(&buf, escape)
		}
		return buf.String()
	}
	convert := func(expr []byte) string {
		return fmt.Sprintf("^(?s:%s)$", replace(util.UnsafeBytesToString(expr)))
	}

	return rs.getRegularMatcher(convert(pat))
}

// if str[pos:] matched pat.
// return Nth (N = occurrence here) of match result
func regexpStartOffset(str string, pos int64) int {
	// Convert the character position to a byte offset in the original input.
	start := 0
	for character := int64(1); character < pos && start < len(str); character++ {
		_, width := utf8.DecodeRuneInString(str[start:])
		start += width
	}
	return start
}

func (rs *regexpSet) regularSubstr(pat string, str string, pos, occurrence int64) (match bool, substr string, err error) {
	// check position
	start := regexpStartOffset(str, pos)
	// A position immediately after the last character is searchable;
	// offsets beyond it map to the same byte offset but remain invalid.
	if pos < 1 || (start == len(str) && pos > int64(utf8.RuneCountInString(str))+1) {
		return false, "", moerr.NewInvalidInputNoCtxf("regexp_substr: Index out of bounds in regular expression search. Search start position: %d, Search string length: %d", pos, utf8.RuneCountInString(str))
	}
	// check occurrence
	if occurrence < 1 {
		return false, "", moerr.NewInvalidInputNoCtxf("regexp_substr have Index out of bounds in regular expression search, return occurrence %d", occurrence)
	}
	reg, err := rs.getRegularMatcher(pat)
	if err != nil {
		return false, "", err
	}

	// match and return
	matches := reg.FindAllStringSubmatchIndexFrom(str, start, -1)
	if l := int64(len(matches)); l < occurrence {
		return false, "", nil
	}
	m := matches[occurrence-1]
	return true, str[m[0]:m[1]], nil
}

func (rs *regexpSet) regularReplace(pat string, str string, repl string, pos, occurrence int64) (r string, err error) {
	start := regexpStartOffset(str, pos)
	if pos < 1 || start == len(str) {
		return "", moerr.NewInvalidInputNoCtxf("regexp_replace: Index out of bounds in regular expression search. Search start position: %d, Search string length: %d", pos, utf8.RuneCountInString(str))
	}
	// check occurrence
	if occurrence < 0 {
		return "", moerr.NewInvalidInputNoCtxf("regexp_replace have Index out of bounds in regular expression search, return occurrence %d", occurrence)
	}

	reg, err := rs.getRegularMatcher(pat)
	if err != nil {
		pat = "[" + pat + "]"
		return "", moerr.NewInvalidArgNoCtx("regexp_replace have invalid regexp pattern arg", pat)
	}

	expand := strings.ContainsAny(repl, "$\\")
	if !expand && occurrence == 0 {
		return reg.ReplaceAllLiteralStringFrom(str, repl, start), nil
	}
	limit := -1
	if occurrence > 0 {
		if occurrence-1 > int64(len(str)-start) {
			return str, nil
		}
		limit = int(occurrence)
	}
	matches := reg.FindAllStringSubmatchIndexFrom(str, start, limit)
	if len(matches) == 0 || occurrence > int64(len(matches)) {
		return str, nil
	}
	if occurrence > 0 {
		matches = matches[occurrence-1 : occurrence]
	}
	if expand {
		repl, err = regexpReplacementTemplate(repl, reg)
		if err != nil {
			return "", err
		}
	}

	var result []byte
	end := 0
	for _, match := range matches {
		result = append(result, str[end:match[0]]...)
		if expand {
			result = reg.ExpandString(result, repl, str, match)
		} else {
			result = append(result, repl...)
		}
		end = match[1]
	}
	return string(append(result, str[end:]...)), nil
}

// regexpReplacementTemplate translates ICU replacement references into the
// braced numeric references accepted by Go's regexp expander.
func regexpReplacementTemplate(replacement string, reg *regexp.Regexp) (string, error) {
	var template strings.Builder
	maxGroup := reg.NumSubexp()
	for i := 0; i < len(replacement); {
		switch replacement[i] {
		case '\\':
			i++
			if i < len(replacement) {
				if replacement[i] == '$' {
					template.WriteByte('$')
				}
				template.WriteByte(replacement[i])
				i++
			}
		case '$':
			i++
			group := -1
			if i < len(replacement) && replacement[i] == '{' {
				end := strings.IndexByte(replacement[i+1:], '}')
				if end >= 0 {
					group = reg.SubexpIndex(replacement[i+1 : i+1+end])
					i += end + 2
				}
			} else if i < len(replacement) && replacement[i] >= '0' && replacement[i] <= '9' {
				group = int(replacement[i] - '0')
				i++
				// ICU consumes another digit only if it can name a group.
				for i < len(replacement) && replacement[i] >= '0' && replacement[i] <= '9' {
					digit := int(replacement[i] - '0')
					if digit > maxGroup || group > (maxGroup-digit)/10 {
						break
					}
					group = group*10 + digit
					i++
				}
			}
			if group < 0 || group > maxGroup {
				return "", moerr.NewInvalidInputNoCtx("regexp_replace: invalid replacement template")
			}
			template.WriteString("${")
			template.WriteString(strconv.Itoa(group))
			template.WriteByte('}')
		default:
			template.WriteByte(replacement[i])
			i++
		}
	}
	return template.String(), nil
}

// regularInstr return an index indicating the starting or ending position of the match.
// it depends on the value of retOption, if 0 then return start, if 1 then return end.
// return 0 if match failed.
func (rs *regexpSet) regularInstr(pat string, str string, pos, occurrence int64, retOption int8) (index int64, err error) {
	// check position
	start := regexpStartOffset(str, pos)
	if pos < 1 || start == len(str) {
		return 0, moerr.NewInvalidInputNoCtxf("regexp_instr: Index out of bounds in regular expression search. Search start position: %d, Search string length: %d", pos, utf8.RuneCountInString(str))
	}
	// check occurrence
	if occurrence < 1 {
		return 0, moerr.NewInvalidInputNoCtxf("regexp_instr have Index out of bounds in regular expression search, return occurrence %d", occurrence)
	}
	// check retOption
	if retOption < 0 || retOption > 1 {
		return 0, moerr.NewInvalidInputNoCtxf("regexp_instr have Index out of bounds in regular expression search, return option %d", retOption)
	}

	reg, err := rs.getRegularMatcher(pat)
	if err != nil {
		pat = "[" + pat + "]"
		return 0, moerr.NewInvalidArgNoCtx("regexp_instr have invalid regexp pattern arg", pat)
	}

	// The start position defines the input to the matcher, including its
	// beginning-of-string assertions. Report positions in the original string.
	matches := reg.FindAllStringSubmatchIndex(str[start:], -1)
	if int64(len(matches)) < occurrence {
		return 0, nil
	}
	return int64(utf8.RuneCountInString(str[:start+matches[occurrence-1][retOption]])) + 1, nil
}

func (rs *regexpSet) regularLike(pat string, str string, matchType string, defaultCI bool) (bool, error) {
	mt, err := getPureMatchType(matchType, defaultCI)
	if err != nil {
		return false, err
	}
	if pat == "" {
		return false, moerr.NewRegexpIllegalArgumentNoCtx()
	}
	if mt != "" {
		pat = "(?" + mt + ")" + pat
	}
	return rs.matchPredicate(pat, str, false)
}

// Support four arguments:
// i: case insensitive.
// c: case sensitive.
// m: multiple line mode.
// n: '.' can match line terminator.
func getPureMatchType(input string, defaultCI bool) (string, error) {
	retstring := ""
	caseType := ""
	if defaultCI {
		caseType = "i"
	}
	foundn := false
	foundm := false

	for _, c := range input {
		switch string(c) {
		case "i":
			caseType = "i"
		case "c":
			caseType = ""
		case "m":
			if !foundm {
				retstring += "m"
				foundm = true
			}
		case "n":
			if !foundn {
				retstring += "s"
				foundn = true
			}
		default:
			return "", moerr.NewInvalidInputNoCtx("regexp_like got invalid match_type input!")
		}
	}

	retstring += caseType

	return retstring, nil
}
