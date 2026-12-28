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
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/regexp/syntax"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/regexpclass"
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
			mp: make(map[regexpCacheKey]*regexp.Regexp, mapSizeForRegexp),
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

func regexpMatchTypeDefaultCI(parameters []*vector.Vector) bool {
	if parameters[0].GetType().Charset != types.CharsetUTF8 {
		return false
	}
	for _, parameter := range parameters[:2] {
		if parameter.GetType().Charset == types.CharsetBinary ||
			parameter.GetIsBin() ||
			parameter.GetPrepareParamKind() == vector.PrepareParamBinaryString {
			return false
		}
	}
	return true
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

func regexpRowMasked(selectList *FunctionSelectList, row uint64) bool {
	return selectList != nil && (selectList.IgnoreAllRow() || selectList.Contains(row))
}

func appendRegexpNullBytes(rs *vector.FunctionResult[types.Varlena], length int) error {
	for i := uint64(0); i < uint64(length); i++ {
		if err := rs.AppendBytes(nil, true); err != nil {
			return err
		}
	}
	return nil
}

func (op *opBuiltInRegexp) builtInRegexpSubstr(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	if (selectList != nil && selectList.IgnoreAllRow()) || (len(parameters) == 5 && parameters[4].IsConstNull()) {
		return appendRegexpNullBytes(rs, length)
	}

	p1 := vector.GenerateFunctionStrParameter(parameters[0])
	p2 := vector.GenerateFunctionStrParameter(parameters[1])
	var positions, occurrences vector.FunctionParameterWrapper[int64]
	var matchTypes vector.FunctionParameterWrapper[types.Varlena]
	var defaultCI bool
	if len(parameters) >= 3 {
		positions = vector.GenerateFunctionFixedTypeParameter[int64](parameters[2])
	}
	if len(parameters) >= 4 {
		occurrences = vector.GenerateFunctionFixedTypeParameter[int64](parameters[3])
	}
	if len(parameters) == 5 {
		matchTypes = vector.GenerateFunctionStrParameter(parameters[4])
		defaultCI = regexpMatchTypeDefaultCI(parameters)
	}

	for i := uint64(0); i < uint64(length); i++ {
		masked := regexpRowMasked(selectList, i)
		pureMatchType := ""
		if !masked && matchTypes != nil {
			mt, null5 := matchTypes.GetStrValue(i)
			if null5 {
				masked = true
			} else {
				var err error
				pureMatchType, err = getPureMatchType("regexp_substr", functionUtil.QuickBytesToStr(mt), defaultCI)
				if err != nil {
					return err
				}
			}
		}
		if !masked {
			v1, null1 := p1.GetStrValue(i)
			v2, null2 := p2.GetStrValue(i)
			pos, null3 := int64(1), false
			if positions != nil {
				pos, null3 = positions.GetValue(i)
			}
			ocur, null4 := int64(1), false
			if occurrences != nil {
				ocur, null4 = occurrences.GetValue(i)
			}
			if !null2 {
				pat := functionUtil.QuickBytesToStr(v2)
				otherNull := null1 || null3 || null4
				if matchTypes != nil {
					reg, ext, err := op.regMap.compileRegexpForSubject(pat, pureMatchType, functionUtil.QuickBytesToStr(v1), regexp2MaxPatternBytes)
					if err != nil {
						return err
					}
					if !otherNull {
						match, res, err := regularSubstrWithCompiled(reg, ext, functionUtil.QuickBytesToStr(v1), pos, ocur)
						if err != nil {
							return err
						}
						if err = rs.AppendBytes(functionUtil.QuickStrToBytes(res), !match); err != nil {
							return err
						}
						continue
					}
				} else if !otherNull && len(v2) != 0 {
					match, res, err := op.regMap.regularSubstr(pat, functionUtil.QuickBytesToStr(v1), pos, ocur)
					if err != nil {
						return err
					}
					if err = rs.AppendBytes(functionUtil.QuickStrToBytes(res), !match); err != nil {
						return err
					}
					continue
				}
			}
		}
		if err := rs.AppendBytes(nil, true); err != nil {
			return err
		}
	}
	return nil
}

func (op *opBuiltInRegexp) builtInRegexpInstr(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[int64](result)
	if len(parameters) == 2 {
		return opBinaryStrStrToFixedWithErrorCheck[int64](parameters, result, proc, length, func(v1, v2 string) (int64, error) {
			return op.regMap.regularInstr(v2, v1, 1, 1, 0)
		}, selectList)
	}
	if (selectList != nil && selectList.IgnoreAllRow()) || (len(parameters) == 6 && parameters[5].IsConstNull()) {
		nulls.AddRange(rs.GetResultVector().GetNulls(), 0, uint64(length))
		return nil
	}

	p1 := vector.GenerateFunctionStrParameter(parameters[0])
	p2 := vector.GenerateFunctionStrParameter(parameters[1])
	positions := vector.GenerateFunctionFixedTypeParameter[int64](parameters[2])
	var occurrences vector.FunctionParameterWrapper[int64]
	var resultOption vector.FunctionParameterWrapper[int64]
	var legacyOption vector.FunctionParameterWrapper[int8]
	var matchTypes vector.FunctionParameterWrapper[types.Varlena]
	var defaultCI bool
	if len(parameters) >= 4 {
		occurrences = vector.GenerateFunctionFixedTypeParameter[int64](parameters[3])
	}
	if len(parameters) >= 5 {
		// Plans bound before the return option was widened carry an int8 vector.
		if parameters[4].GetType().Oid == types.T_int8 {
			legacyOption = vector.GenerateFunctionFixedTypeParameter[int8](parameters[4])
		} else {
			resultOption = vector.GenerateFunctionFixedTypeParameter[int64](parameters[4])
		}
	}
	if len(parameters) == 6 {
		matchTypes = vector.GenerateFunctionStrParameter(parameters[5])
		defaultCI = regexpMatchTypeDefaultCI(parameters)
	}

	for i := uint64(0); i < uint64(length); i++ {
		masked := regexpRowMasked(selectList, i)
		pureMatchType := ""
		if !masked && matchTypes != nil {
			mt, null6 := matchTypes.GetStrValue(i)
			if null6 {
				masked = true
			} else {
				var err error
				pureMatchType, err = getPureMatchType("regexp_instr", functionUtil.QuickBytesToStr(mt), defaultCI)
				if err != nil {
					return err
				}
			}
		}
		if !masked {
			v1, null1 := p1.GetStrValue(i)
			v2, null2 := p2.GetStrValue(i)
			pos, null3 := positions.GetValue(i)
			ocur, null4 := int64(1), false
			if occurrences != nil {
				ocur, null4 = occurrences.GetValue(i)
			}
			resOp, null5 := int64(0), false
			if resultOption != nil {
				resOp, null5 = resultOption.GetValue(i)
			} else if legacyOption != nil {
				opt, isNull := legacyOption.GetValue(i)
				resOp, null5 = int64(opt), isNull
			}
			if !null2 {
				pat := functionUtil.QuickBytesToStr(v2)
				otherNull := null1 || null3 || null4 || null5
				if matchTypes != nil {
					if err := op.regMap.validateRegexpBeforeNullableResult(pat, pureMatchType, "regexp_instr", otherNull); err != nil {
						return err
					}
				}
				if !otherNull {
					expr := functionUtil.QuickBytesToStr(v1)
					index, err := op.regMap.regularInstrWithMatchType(pat, expr, pos, ocur, resOp, pureMatchType)
					if err != nil {
						return err
					}
					if err = rs.Append(index, false); err != nil {
						return err
					}
					continue
				}
			}
		}
		if err := rs.Append(0, true); err != nil {
			return err
		}
	}
	return nil
}

func (op *opBuiltInRegexp) builtInRegexpLike(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	// A binary character set is distinct from a case-sensitive text
	// collation. Match flags cannot convert binary input into text.
	left, right := parameters[0].GetType().Charset, parameters[1].GetType().Charset
	if (left == types.CharsetBinary) != (right == types.CharsetBinary) {
		first, second := "binary", proc.GetSessionInfo().GetCollation()
		if right == types.CharsetBinary {
			first, second = second, first
		}
		return moerr.WithMySQLDiagnostic(moerr.NewInvalidInputNoCtxf("Character set '%s' cannot be used in conjunction with '%s' in call to regexp_like.", first, second), moerr.ER_CHARACTER_SET_MISMATCH, "HY000")
	}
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
		if (selectList != nil && selectList.IgnoreAllRow()) || parameters[2].IsConstNull() {
			nulls.AddRange(rs.GetResultVector().GetNulls(), 0, uint64(length))
			return nil
		}

		p3 := vector.GenerateFunctionStrParameter(parameters[2])
		for i := uint64(0); i < uint64(length); i++ {
			masked := regexpRowMasked(selectList, i)
			pureMatchType := ""
			if !masked {
				mt, null3 := p3.GetStrValue(i)
				if null3 {
					masked = true
				} else {
					var err error
					pureMatchType, err = getPureMatchType("regexp_like", functionUtil.QuickBytesToStr(mt), defaultCI)
					if err != nil {
						return err
					}
				}
			}
			if !masked {
				expr, null1 := p1.GetStrValue(i)
				pat, null2 := p2.GetStrValue(i)
				if !null2 {
					patStr := functionUtil.QuickBytesToStr(pat)
					if null1 {
						if err := op.regMap.validatePredicatePattern(patStr, pureMatchType); err != nil {
							return err
						}
					} else {
						match, err := op.regMap.regularLikeWithPureMatchType(
							patStr,
							functionUtil.QuickBytesToStr(expr),
							pureMatchType,
						)
						if err != nil {
							return err
						}
						if err = rs.Append(match, false); err != nil {
							return err
						}
						continue
					}
				}
			}
			if err := rs.Append(false, true); err != nil {
				return err
			}
		}
	}
	return nil
}

func (op *opBuiltInRegexp) builtInRegexpReplace(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	if (selectList != nil && selectList.IgnoreAllRow()) ||
		(len(parameters) == 6 && parameters[5].IsConstNull()) ||
		(len(parameters) < 6 && (parameters[0].IsConstNull() || parameters[1].IsConstNull() || parameters[2].IsConstNull())) {
		return appendRegexpNullBytes(rs, length)
	}

	p1 := vector.GenerateFunctionStrParameter(parameters[0]) // expr
	p2 := vector.GenerateFunctionStrParameter(parameters[1]) // pat
	p3 := vector.GenerateFunctionStrParameter(parameters[2]) // repl
	var p4, p5 vector.FunctionParameterWrapper[int64]
	var matchTypes vector.FunctionParameterWrapper[types.Varlena]
	var defaultCI bool
	if len(parameters) >= 4 {
		p4 = vector.GenerateFunctionFixedTypeParameter[int64](parameters[3])
	}
	if len(parameters) >= 5 {
		p5 = vector.GenerateFunctionFixedTypeParameter[int64](parameters[4])
	}
	if len(parameters) == 6 {
		matchTypes = vector.GenerateFunctionStrParameter(parameters[5])
		defaultCI = regexpMatchTypeDefaultCI(parameters)
	}

	for i := uint64(0); i < uint64(length); i++ {
		masked := regexpRowMasked(selectList, i)
		pureMatchType := ""
		if !masked && matchTypes != nil {
			mt, null6 := matchTypes.GetStrValue(i)
			if null6 {
				masked = true
			} else {
				var err error
				pureMatchType, err = getPureMatchType("regexp_replace", functionUtil.QuickBytesToStr(mt), defaultCI)
				if err != nil {
					return err
				}
			}
		}
		if !masked {
			v1, null1 := p1.GetStrValue(i)
			v2, null2 := p2.GetStrValue(i)
			v3, null3 := p3.GetStrValue(i)
			pos, null4 := int64(1), false
			if p4 != nil {
				pos, null4 = p4.GetValue(i)
			}
			ocur, null5 := int64(0), false
			if p5 != nil {
				ocur, null5 = p5.GetValue(i)
			}
			if !null2 {
				pat := functionUtil.QuickBytesToStr(v2)
				otherNull := null1 || null3 || null4 || null5
				if matchTypes != nil {
					if err := op.regMap.validateRegexpBeforeNullableResult(pat, pureMatchType, "regexp_replace", otherNull); err != nil {
						return err
					}
				}
				if !otherNull {
					val, err := op.regMap.regularReplaceWithMatchType(
						pat,
						functionUtil.QuickBytesToStr(v1),
						functionUtil.QuickBytesToStr(v3),
						pos, ocur, pureMatchType,
					)
					if err != nil {
						return err
					}
					if err = rs.AppendBytes(functionUtil.QuickStrToBytes(val), false); err != nil {
						return err
					}
					continue
				}
			}
		}
		if err := rs.AppendBytes(nil, true); err != nil {
			return err
		}
	}
	return nil
}

type regexpCacheKey struct {
	pattern  string
	lineMode regexp.LineMode
}

type regexpSet struct {
	extended      map[regexpCacheKey]*regexp2.Regexp
	mp            map[regexpCacheKey]*regexp.Regexp
	mayMatchEmpty map[regexpCacheKey]bool
}

func (rs *regexpSet) getRegularMatcher(pat string) (*regexp.Regexp, error) {
	reg, _, err := rs.getRegularMatcherInfoWithLineMode(pat, regexp.UnixLines)
	return reg, err
}

func (rs *regexpSet) getRegularMatcherInfoWithLineMode(pat string, lineMode regexp.LineMode) (*regexp.Regexp, bool, error) {
	key := regexpCacheKey{pattern: pat, lineMode: lineMode}
	reg, ok := rs.mp[key]
	if !ok {
		if len(rs.mp) == mapSizeForRegexp {
			for k := range rs.mp {
				delete(rs.mp, k)
				delete(rs.mayMatchEmpty, k)
				break
			}
		}

		// pat can be a zero-copy string backed by a reusable input vector.
		key.pattern = strings.Clone(pat)
		var err error
		reg, err = regexp.CompileWithLineMode(key.pattern, lineMode)
		if err != nil {
			return nil, false, err
		}
		parsed, _ := syntax.Parse(key.pattern, syntax.Perl)
		if rs.mayMatchEmpty == nil {
			rs.mayMatchEmpty = make(map[regexpCacheKey]bool, mapSizeForRegexp)
		}
		rs.mp[key] = reg
		rs.mayMatchEmpty[key] = regexpSyntaxMayMatchEmpty(parsed)
	}
	return reg, rs.mayMatchEmpty[key], nil
}

// regexpSyntaxMayMatchEmpty reports whether any successful match path can
// consume zero input units. It lets ordinary replace-all calls keep
// ReplaceAllLiteralString's fast path while routing anchors, boundaries, and
// nullable repetitions through the MySQL/ICU zero-width iterator.
func regexpSyntaxMayMatchEmpty(expr *syntax.Regexp) bool {
	switch expr.Op {
	case syntax.OpEmptyMatch, syntax.OpBeginLine, syntax.OpEndLine,
		syntax.OpBeginText, syntax.OpEndText, syntax.OpWordBoundary,
		syntax.OpNoWordBoundary, syntax.OpStar, syntax.OpQuest:
		return true
	case syntax.OpCapture, syntax.OpPlus:
		return len(expr.Sub) == 1 && regexpSyntaxMayMatchEmpty(expr.Sub[0])
	case syntax.OpRepeat:
		return expr.Min == 0 || (len(expr.Sub) == 1 && regexpSyntaxMayMatchEmpty(expr.Sub[0]))
	case syntax.OpConcat:
		for _, sub := range expr.Sub {
			if !regexpSyntaxMayMatchEmpty(sub) {
				return false
			}
		}
		return true
	case syntax.OpAlternate:
		for _, sub := range expr.Sub {
			if regexpSyntaxMayMatchEmpty(sub) {
				return true
			}
		}
	}
	return false
}

// Keep the linear matcher for ordinary patterns. Only retry unsupported
// predicate constructs, and bound the backtracking engine's execution time.
func (rs *regexpSet) matchPredicate(pat, str string, ci bool) (bool, error) {
	pureMatchType := ""
	if ci {
		pureMatchType = "i"
	}
	return rs.matchPredicateWithMatchType(pat, str, pureMatchType)
}

func (rs *regexpSet) matchPredicateWithMatchType(pat, str, pureMatchType string) (bool, error) {
	reg, ext, err := rs.compileRegexpForSubject(pat, pureMatchType, str, regexp2MaxPatternBytes)
	if err != nil {
		return false, err
	}
	if reg != nil {
		return reg.MatchString(str), nil
	}
	return ext.MatchString(str)
}

func (rs *regexpSet) validatePredicatePattern(pat, pureMatchType string) error {
	_, _, err := rs.compilePredicateMatcher(pat, pureMatchType)
	return err
}

const regexp2MaxPatternBytes = 1 << 20

func (rs *regexpSet) compilePredicateMatcher(pat, pureMatchType string) (*regexp.Regexp, *regexp2.Regexp, error) {
	return rs.compilePredicateMatcherWithLimit(pat, pureMatchType, regexp2MaxPatternBytes)
}

func (rs *regexpSet) compilePredicateMatcherWithLimit(pat, pureMatchType string, maxBytes int) (*regexp.Regexp, *regexp2.Regexp, error) {
	return rs.compileRegexpForSubject(pat, pureMatchType, "", maxBytes)
}

// Most patterns can be cached by source and flags alone. A grapheme escape
// depends on the subject's cluster boundaries and must not enter that cache.
func (rs *regexpSet) compileRegexpForSubject(pat, pureMatchType, subject string, maxBytes int) (*regexp.Regexp, *regexp2.Regexp, error) {
	if err := validateRegexpRawPattern(pat); err != nil {
		return nil, nil, err
	}
	lineMode := regexpLineMode(pureMatchType)
	rule := regexpPatternWithPureMatchType(pat, pureMatchType)
	key := regexpCacheKey{pattern: rule, lineMode: lineMode}
	if re := rs.extended[key]; re != nil {
		return nil, re, nil
	}
	reg, _, err := rs.getRegularMatcherInfoWithLineMode(rule, lineMode)
	if err == nil {
		return reg, nil, nil
	}
	extended := extendedPredicateSyntax(pat)
	hasX := strings.Contains(pat, `\X`)
	if !extended && !mayContainRegexpPossessive(pat) && !hasX {
		return nil, nil, err
	}
	clusters := regexpClusterPattern{subject: subject}
	r2Pat, possessive, limitErr := buildRegexp2Pattern(pat, pureMatchType, lineMode, maxBytes, &clusters)
	if limitErr != nil {
		return nil, nil, limitErr
	}
	if !extended && !possessive && clusters.pattern == "" {
		return nil, nil, err
	}
	// Clone both key and compiled source so neither can alias a reusable zero-copy vector buffer.
	ownedKey := strings.Clone(rule)
	ownedR2Pat := strings.Clone(r2Pat)
	re, compileErr := regexp2.Compile(ownedR2Pat, regexp2.RE2)
	if compileErr != nil {
		return nil, nil, err
	}
	re.MatchTimeout = 100 * time.Millisecond
	if clusters.pattern != "" {
		return nil, re, nil
	}
	if rs.extended == nil || len(rs.extended) >= mapSizeForRegexp {
		rs.extended = make(map[regexpCacheKey]*regexp2.Regexp)
	}
	key.pattern = ownedKey
	rs.extended[key] = re
	return nil, re, nil
}

// Wide multiline lookaround equivalents for the regexp2 extended-predicate fallback:
// recognizes CR, LF, CRLF, VT, FF, NEL (U+0085), LS (U+2028) and PS (U+2029).
// CRLF-interior start suppression is applied via regexp2SuppressCRLFStart only
// when regexp.SuppressCRLFInterior reports a masked line-anchored pattern (#31125).
const (
	regexp2WideMultilineCaret  = `(?:\A|(?<=\n)|(?<=[\r\v\f\u0085\u2028\u2029])(?!\z))`
	regexp2WideMultilineDollar = `(?:\z|(?=[\r\v\f\u0085\u2028\u2029])|(?<!\r)(?=\n))`
	regexp2SuppressCRLFStart   = `(?!(?<=\r)(?=\n))`
)

func regexp2PatternTooLargeErr(maxBytes int) error {
	return moerr.NewInvalidInputNoCtxf("regular expression pattern exceeds the maximum supported size of %d bytes", maxBytes)
}

// buildRegexp2Pattern enforces the #30646 raw and generated pattern admission
// bound before allocating an expanded fallback pattern.
func buildRegexp2Pattern(pat, pureMatchType string, lineMode regexp.LineMode, maxBytes int, clusters *regexpClusterPattern) (string, bool, error) {
	if len(pat) > maxBytes {
		return "", false, regexp2PatternTooLargeErr(maxBytes)
	}
	flags := strings.ReplaceAll(pureMatchType, "u", "")
	prefix := ""
	if flags != "" {
		prefix = "(?" + flags + ")"
	}
	wideMultiline := lineMode == regexp.WideTextLines
	guard := ""
	if wideMultiline && regexpclass.Classify(prefix+pat, regexpclass.DialectRegexp2Binary).SuppressCRLFInterior() {
		guard = regexp2SuppressCRLFStart
	}
	bodyLimit := maxBytes - len(prefix) - len(guard)
	if bodyLimit < 0 {
		return "", false, regexp2PatternTooLargeErr(maxBytes)
	}
	body, possessive, err := rewriteRegexp2Possessive(pat, bodyLimit, maxBytes)
	if err != nil {
		return "", false, err
	}
	if wideMultiline || strings.Contains(body, `\Q`) || strings.Contains(body, `\X`) ||
		strings.Contains(body, "(?<") || strings.Contains(body, "(?'") || strings.Contains(body, "(?P<") {
		body, err = rewriteRegexp2Pattern(body, wideMultiline, bodyLimit, maxBytes, clusters)
		if err != nil {
			return "", false, err
		}
	} else if len(body) > bodyLimit {
		return "", false, regexp2PatternTooLargeErr(maxBytes)
	}
	return prefix + guard + body, possessive, nil
}

// rewriteRegexp2Pattern translates \Q...\E quotes (not supported natively by
// dlclark/regexp2) and, when wideMultiline is true, rewrites active multiline
// ^ and $ anchors outside character classes (including nested POSIX/subtraction
// classes), quotes, (?#...) comments, and (?x) free-spacing # line comments,
// while bounding every append to bodyLimit.
func rewriteRegexp2Pattern(pat string, wideMultiline bool, bodyLimit, maxBytes int, clusters *regexpClusterPattern) (string, error) {
	return rewriteRegexp2PatternWithCaptureOrder(pat, wideMultiline, bodyLimit, maxBytes, clusters, true)
}

func rewriteRegexp2PatternWithCaptureOrder(pat string, wideMultiline bool, bodyLimit, maxBytes int, clusters *regexpClusterPattern, sqlCaptureOrder bool) (string, error) {
	var b strings.Builder
	b.Grow(min(len(pat), bodyLimit))
	type mode struct{ multiline, freeSpacing, explicitCapture bool }
	captures := 0
	seenNamed := false
	current := mode{multiline: wideMultiline}
	var scopes []mode
	for i := 0; i < len(pat); {
		end := i + 1
		replacement := ""
		if current.freeSpacing && pat[i] == '#' {
			for end < len(pat) && pat[end] != '\n' {
				end++
			}
		} else if strings.HasPrefix(pat[i:], "(?#") {
			end = len(pat)
			if closeIdx := strings.IndexByte(pat[i+3:], ')'); closeIdx >= 0 {
				end = i + 3 + closeIdx + 1
			}
		} else {
			switch pat[i] {
			case '\\':
				if i+1 < len(pat) && pat[i+1] == 'Q' {
					litStart := i + 2
					litEnd := len(pat)
					nextIdx := len(pat)
					if endRel := strings.Index(pat[litStart:], `\E`); endRel >= 0 {
						litEnd = litStart + endRel
						nextIdx = litEnd + 2
					}
					if litEnd-litStart > bodyLimit-b.Len() {
						return "", regexp2PatternTooLargeErr(maxBytes)
					}
					for j := litStart; j < litEnd; {
						r, sz := utf8.DecodeRuneInString(pat[j:litEnd])
						esc := regexp2.Escape(string(r))
						if len(esc) > bodyLimit-b.Len() {
							return "", regexp2PatternTooLargeErr(maxBytes)
						}
						b.WriteString(esc)
						j += max(sz, 1)
					}
					i = nextIdx
					continue
				}
				if i+1 < len(pat) && pat[i+1] == 'X' {
					var err error
					replacement, err = clusters.expand(maxBytes)
					if err != nil {
						return "", err
					}
				}
				end = i + regexp2EscapeTokenLen(pat, i, false)
			case '[':
				end = regexp2CharClassEnd(pat, i)
			case '(':
				if next, nextM, nextX, scoped, ok := regexp2InlineOptions(pat, i, current.multiline, current.freeSpacing); ok {
					if scoped {
						scopes = append(scopes, current)
					}
					current.multiline, current.freeSpacing = nextM, nextX
					neg := false
					for _, option := range pat[i+2 : next-1] {
						switch option {
						case '-', '+':
							neg = option == '-'
						case 'n', 'N':
							current.explicitCapture = !neg
						}
					}
					end = next
				} else {
					scopes = append(scopes, current)
					// ICU numbers all captures in opening-parenthesis order.
					// regexp2 assigns unnamed groups first. Reserve the SQL
					// slot for each ordinary capture after the first named
					// one so both pattern and replacement references agree.
					switch {
					case !sqlCaptureOrder:
					case strings.HasPrefix(pat[i:], "(?("):
						// Conditional groups use regexp2 numbering. Leave the
						// condition header and all capture slots as written.
						return rewriteRegexp2PatternWithCaptureOrder(pat, wideMultiline, bodyLimit, maxBytes, clusters, false)
					case strings.HasPrefix(pat[i:], "(?<="), strings.HasPrefix(pat[i:], "(?<!"):
						// Neither lookbehind assertion introduces a capture.
					case strings.HasPrefix(pat[i:], "(?<"), strings.HasPrefix(pat[i:], "(?'"),
						strings.HasPrefix(pat[i:], "(?P<"):
						captures++
						seenNamed = true
					case !current.explicitCapture && !strings.HasPrefix(pat[i:], "(?"):
						captures++
						if seenNamed {
							replacement = fmt.Sprintf("(?<%d>", captures)
						}
					}
				}
			case ')':
				if n := len(scopes); n > 0 {
					current = scopes[n-1]
					scopes = scopes[:n-1]
				}
			case '^':
				if wideMultiline && current.multiline {
					replacement = regexp2WideMultilineCaret
				}
			case '$':
				if wideMultiline && current.multiline {
					replacement = regexp2WideMultilineDollar
				}
			}
		}
		if replacement == "" {
			replacement = pat[i:end]
		}
		if len(replacement) > bodyLimit-b.Len() {
			return "", regexp2PatternTooLargeErr(maxBytes)
		}
		b.WriteString(replacement)
		i = end
	}
	return b.String(), nil
}

func isRegexpHexDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

// regexp2EscapeTokenLen returns the byte length of the backslash escape at
// start according to pinned dlclark/regexp2@v1.10.0 RE2-compat parsing
// (syntax/parser.go). Notably, \U is a 2-byte literal 'U', \x/\u validate hex
// digits before consuming, \c validates ASCII control letters, and \k<name> /
// \k'name' applies only outside character classes.
func regexp2EscapeTokenLen(pat string, start int, inClass bool) int {
	if start+1 >= len(pat) {
		return 1
	}
	switch pat[start+1] {
	case 'p', 'P':
		if start+2 < len(pat) && pat[start+2] == '{' {
			if closeIdx := strings.IndexByte(pat[start+3:], '}'); closeIdx >= 0 {
				return closeIdx + 4
			}
		}
		if start+2 < len(pat) && ((pat[start+2] >= 'A' && pat[start+2] <= 'Z') || (pat[start+2] >= 'a' && pat[start+2] <= 'z')) {
			return 3
		}
	case 'x':
		if start+2 < len(pat) && pat[start+2] == '{' {
			if closeIdx := strings.IndexByte(pat[start+3:], '}'); closeIdx > 0 {
				valid := true
				for j := start + 3; j < start+3+closeIdx; j++ {
					if !isRegexpHexDigit(pat[j]) {
						valid = false
						break
					}
				}
				if valid {
					return closeIdx + 4
				}
			}
		}
		if start+4 <= len(pat) && isRegexpHexDigit(pat[start+2]) && isRegexpHexDigit(pat[start+3]) {
			return 4
		}
	case 'u':
		if start+6 <= len(pat) &&
			isRegexpHexDigit(pat[start+2]) && isRegexpHexDigit(pat[start+3]) &&
			isRegexpHexDigit(pat[start+4]) && isRegexpHexDigit(pat[start+5]) {
			return 6
		}
	case 'c':
		if start+2 < len(pat) && ((pat[start+2] >= '@' && pat[start+2] <= '_') || (pat[start+2] >= 'a' && pat[start+2] <= 'z')) {
			return 3
		}
	case 'k':
		if !inClass && start+3 < len(pat) && (pat[start+2] == '<' || pat[start+2] == '\'') {
			term := byte('>')
			if pat[start+2] == '\'' {
				term = '\''
			}
			if closeIdx := strings.IndexByte(pat[start+3:], term); closeIdx > 0 {
				return closeIdx + 4
			}
		}
	case '0', '1', '2', '3', '4', '5', '6', '7':
		end := start + 2
		for end < len(pat) && end < start+4 && pat[end] >= '0' && pat[end] <= '7' {
			end++
		}
		return end - start
	}
	_, sz := utf8.DecodeRuneInString(pat[start+1:])
	return 1 + max(sz, 1)
}

func isRegexpWordByte(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || b == '_'
}

// regexp2PosixClassEnd matches pinned dlclark/regexp2@v1.10.0's RE2 POSIX
// bracket token [:name:] / [:^name:] starting at start (parser.go:1541-1565).
// Returns the index after ":]" only when properly terminated; otherwise 0 so
// the caller treats '[' as a literal character (matching parser backtrack).
func regexp2PosixClassEnd(pat string, start int) int {
	if start+2 >= len(pat) || pat[start+1] != ':' {
		return 0
	}
	j := start + 2
	if j+1 < len(pat) && pat[j] == '^' {
		j++
	}
	for j < len(pat) && isRegexpWordByte(pat[j]) {
		j++
	}
	if j+1 < len(pat) && pat[j] == ':' && pat[j+1] == ']' {
		return j + 2
	}
	return 0
}

// regexp2CharClassEnd returns the byte index right after the character class
// starting at start, matching pinned dlclark/regexp2@v1.10.0/syntax/parser.go
// (scanCharSet): leading ']', class escapes, [:name:] / [:^name:] POSIX tokens
// only (never [. or [=), and nested -[... ] subtraction.
func regexp2CharClassEnd(pat string, start int) int {
	i := start + 1
	if i < len(pat) && pat[i] == '^' {
		i++
	}
	first := true
	inRange := false
	for i < len(pat) {
		if pat[i] == ']' && !first {
			return i + 1
		}
		if pat[i] == '\\' {
			// \d/\D/\s/\S/\w/\W/\p/\P/\- never start or complete a range/subtraction.
			n := regexp2EscapeTokenLen(pat, i, true)
			var esc byte
			if i+1 < len(pat) {
				esc = pat[i+1]
			}
			i += n
			if esc == 'd' || esc == 'D' || esc == 's' || esc == 'S' ||
				esc == 'w' || esc == 'W' || esc == 'p' || esc == 'P' || esc == '-' {
				first = false
				continue
			}
			if inRange {
				inRange = false
			} else if i+1 < len(pat) && pat[i] == '-' && pat[i+1] != ']' {
				inRange = true
				i++
			}
			first = false
			continue
		}
		if pat[i] == '[' && !inRange {
			if end := regexp2PosixClassEnd(pat, i); end > 0 {
				i = end
				first = false
				continue
			}
		}
		_, size := utf8.DecodeRuneInString(pat[i:])
		if inRange {
			inRange = false
			if pat[i] == '[' && !first {
				i = regexp2CharClassEnd(pat, i)
				first = false
				continue
			}
			i += size
			first = false
			continue
		}
		if pat[i] == '-' && !first && i+1 < len(pat) && pat[i+1] == '[' {
			i = regexp2CharClassEnd(pat, i+1)
			first = false
			continue
		}
		if i+size+1 < len(pat) && pat[i+size] == '-' && pat[i+size+1] != ']' {
			inRange = true
			i += size + 1
			first = false
			continue
		}
		i += size
		first = false
	}
	return len(pat)
}

func regexp2InlineOptions(pat string, start int, curM, curX bool) (next int, multiline, freeSpacing, scoped, ok bool) {
	if start+2 >= len(pat) || pat[start] != '(' || pat[start+1] != '?' {
		return 0, curM, curX, false, false
	}
	i := start + 2
	neg := false
	m, x := curM, curX
	sawFlag := false
	for i < len(pat) {
		switch pat[i] {
		case '-':
			neg = true
		case '+':
			neg = false
		case 'm', 'M':
			m, sawFlag = !neg, true
		case 'x', 'X':
			x, sawFlag = !neg, true
		case 'i', 'I', 's', 'S', 'U', 'u', 'n', 'N', 'c', 'C', 'd', 'D', 'e', 'E':
			sawFlag = true
		case ':', ')':
			return i + 1, m, x, pat[i] == ':', sawFlag
		default:
			return 0, curM, curX, false, false
		}
		i++
	}
	return 0, curM, curX, false, false
}

// regexp2NamedGroupEnd recognizes simple named capture headers. Numeric
// slots and balancing groups are left to the original regexp2 parser.
func regexp2NamedGroupEnd(pat string, start int) int {
	nameStart, close := start+3, byte('>')
	switch {
	case strings.HasPrefix(pat[start:], "(?<"):
	case strings.HasPrefix(pat[start:], "(?P<"):
		nameStart++
	case strings.HasPrefix(pat[start:], "(?'"):
		close = '\''
	default:
		return 0
	}
	if nameStart >= len(pat) || !isRegexpWordByte(pat[nameStart]) ||
		(pat[nameStart] >= '0' && pat[nameStart] <= '9') {
		return 0
	}
	i := nameStart + 1
	for i < len(pat) && isRegexpWordByte(pat[i]) {
		i++
	}
	if i < len(pat) && pat[i] == close {
		return i + 1
	}
	return 0
}

func mayContainRegexpPossessive(pat string) bool {
	for i := 1; i < len(pat); i++ {
		if pat[i] == '+' && strings.IndexByte("+*?}", pat[i-1]) >= 0 {
			return true
		}
	}
	return false
}

// regexpQuantifierEnd consumes an ordinary repetition operator. regexp2
// validates the numeric limits after the rewrite.
func regexpQuantifierEnd(pat string, i int) int {
	switch pat[i] {
	case '+', '*', '?':
		return i + 1
	case '{':
		j := i + 1
		for j < len(pat) && pat[j] >= '0' && pat[j] <= '9' {
			j++
		}
		if j == i+1 {
			return i
		}
		if j < len(pat) && pat[j] == ',' {
			j++
			for j < len(pat) && pat[j] >= '0' && pat[j] <= '9' {
				j++
			}
		}
		if j < len(pat) && pat[j] == '}' {
			return j + 1
		}
	}
	return i
}

// rewriteRegexp2Possessive turns a possessive repetition into an atomic
// group around the atom and its greedy repetition. Record byte offsets so
// that nested repetitions require just one output allocation.
// An ambiguous atom or a repeated quantifier leaves the pattern unchanged
// so the matcher still reports its original syntax error.
func rewriteRegexp2Possessive(pat string, bodyLimit, maxBytes int) (string, bool, error) {
	if !mayContainRegexpPossessive(pat) {
		return pat, false, nil
	}
	type group struct {
		atom        int
		freeSpacing bool
	}
	var groups []group
	var opens, closes map[int]struct{}
	const atomicOpen = "(?>"
	freeSpacing := false
	atom := -1
	afterPossessive := false
	for i := 0; i < len(pat); {
		switch {
		case strings.HasPrefix(pat[i:], "(?#"):
			end := strings.IndexByte(pat[i+3:], ')')
			if end < 0 {
				return pat, false, nil
			}
			i += 4 + end
			continue
		case freeSpacing && pat[i] == '#':
			end := strings.IndexByte(pat[i:], '\n')
			if end < 0 {
				i = len(pat)
			} else {
				i += end + 1
			}
			continue
		case freeSpacing && strings.IndexByte(" \t\r\n\f", pat[i]) >= 0:
			i++
			continue
		}

		if end := regexpQuantifierEnd(pat, i); end > i {
			if afterPossessive {
				return pat, false, nil
			}
			if end < len(pat) && pat[end] == '+' {
				if atom < 0 {
					return pat, false, nil
				}
				if len(pat)+len(atomicOpen)*(len(closes)+1) > bodyLimit {
					return "", false, regexp2PatternTooLargeErr(maxBytes)
				}
				if opens == nil {
					opens, closes = make(map[int]struct{}), make(map[int]struct{})
				}
				opens[atom], closes[end] = struct{}{}, struct{}{}
				afterPossessive = true
				end++
			} else if end < len(pat) && pat[end] == '?' {
				end++
			}
			atom = -1
			i = end
			continue
		}

		afterPossessive = false
		switch pat[i] {
		case '\\':
			atom = i
			if i+1 < len(pat) && pat[i+1] == 'Q' {
				atom = -1
				end := strings.Index(pat[i+2:], `\E`)
				if end < 0 {
					i = len(pat)
				} else {
					i += end + 4
				}
			} else if i+1 < len(pat) && pat[i+1] >= '0' && pat[i+1] <= '9' {
				// regexp2 can read numeric escapes as backreferences or octal
				// literals. Their extent depends on the capture table.
				atom = -1
				i += 2
				for i < len(pat) && pat[i] >= '0' && pat[i] <= '9' {
					i++
				}
			} else {
				if i+1 < len(pat) && strings.IndexByte("AbBGZz", pat[i+1]) >= 0 {
					atom = -1
				}
				size := regexp2EscapeTokenLen(pat, i, false)
				if size == 2 && i+2 < len(pat) {
					esc, opener := pat[i+1], pat[i+2]
					if esc == 'p' || esc == 'P' || (esc == 'x' && opener == '{') ||
						(esc == 'k' && (opener == '<' || opener == '\'')) {
						return pat, false, nil
					}
				}
				i += size
			}
		case '[':
			atom = i
			i = regexp2CharClassEnd(pat, i)
		case '(':
			atom = -1
			groupAtom, end := i, i+1
			if end < len(pat) && pat[end] == '?' {
				if next, _, x, scoped, ok := regexp2InlineOptions(pat, i, false, freeSpacing); ok {
					if scoped {
						groups = append(groups, group{groupAtom, freeSpacing})
					}
					freeSpacing, i = x, next
					continue
				}
				switch {
				case strings.HasPrefix(pat[i:], "(?:") || strings.HasPrefix(pat[i:], "(?>"):
					end = i + 3
				case strings.HasPrefix(pat[i:], "(?=") || strings.HasPrefix(pat[i:], "(?!"):
					groupAtom, end = -1, i+3
				case strings.HasPrefix(pat[i:], "(?<=") || strings.HasPrefix(pat[i:], "(?<!"):
					groupAtom, end = -1, i+4
				default:
					end = regexp2NamedGroupEnd(pat, i)
					if end == 0 {
						return pat, false, nil
					}
				}
			}
			groups = append(groups, group{groupAtom, freeSpacing})
			i = end
		case ')':
			if len(groups) == 0 {
				return pat, false, nil
			}
			last := groups[len(groups)-1]
			atom, freeSpacing = last.atom, last.freeSpacing
			groups = groups[:len(groups)-1]
			i++
		case '^', '$', '|', '{', '}':
			atom = -1
			i++
		default:
			atom = i
			_, size := utf8.DecodeRuneInString(pat[i:])
			i += size
		}
	}
	if len(groups) != 0 || len(closes) == 0 {
		return pat, false, nil
	}

	var b strings.Builder
	b.Grow(len(pat) + len(atomicOpen)*len(closes))
	for i := 0; i < len(pat); i++ {
		if _, ok := opens[i]; ok {
			b.WriteString(atomicOpen)
		}
		if _, ok := closes[i]; ok {
			b.WriteByte(')')
		} else {
			b.WriteByte(pat[i])
		}
	}
	return b.String(), true, nil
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

func regexpLineMode(pureMatchType string) regexp.LineMode {
	if strings.ContainsRune(pureMatchType, 'm') && !strings.ContainsRune(pureMatchType, 'u') {
		return regexp.WideTextLines
	}
	return regexp.UnixLines
}

func regexpPatternWithPureMatchType(pat, pureMatchType string) string {
	flags := strings.ReplaceAll(pureMatchType, "u", "")
	if flags == "" {
		return pat
	}
	return "(?" + flags + ")" + pat
}

func validateRegexpRawPattern(pat string) error {
	if pat == "" {
		return moerr.NewRegexpIllegalArgumentNoCtx()
	}
	return nil
}

func regexpCompileError(functionName, pat string, err error) error {
	if moerr.IsMoErrCode(err, moerr.ErrRegexpIllegalArgument) {
		return err
	}
	if functionName == "regexp_instr" || functionName == "regexp_replace" {
		return moerr.NewInvalidArgNoCtx(functionName+" have invalid regexp pattern arg", "["+pat+"]")
	}
	return err
}

func (rs *regexpSet) validateRegexpBeforeNullableResult(pat, pureMatchType, functionName string, otherArgNull bool) error {
	if err := validateRegexpRawPattern(pat); err != nil {
		return err
	}
	if otherArgNull {
		_, _, err := rs.compilePredicateMatcher(pat, pureMatchType)
		if err != nil {
			return regexpCompileError(functionName, pat, err)
		}
	}
	return nil
}

func regexpRangeError(pos int64, err error) error {
	if pos < 1 {
		return moerr.WithMySQLDiagnostic(err, moerr.ER_WRONG_PARAMETERS_TO_NATIVE_FCT, "42000")
	}
	return moerr.WithMySQLDiagnostic(err, moerr.ER_REGEXP_INDEX_OUTOFBOUNDS_ERROR, "HY000")
}

func (rs *regexpSet) regularSubstr(pat string, str string, pos, occurrence int64) (match bool, substr string, err error) {
	// Preserve legacy 4.2-dev range-before-compile precedence for 2/3/4-arg arities.
	start := regexpStartOffset(str, pos)
	if pos < 1 || (start == len(str) && pos > int64(utf8.RuneCountInString(str))+1) {
		return false, "", regexpRangeError(pos, moerr.NewInvalidInputNoCtxf("regexp_substr: Index out of bounds in regular expression search. Search start position: %d, Search string length: %d", pos, utf8.RuneCountInString(str)))
	}
	reg, ext, err := rs.compileRegexpForSubject(pat, "", str, regexp2MaxPatternBytes)
	if err != nil {
		return false, "", err
	}
	return regexpSubstrFrom(reg, ext, str, start, occurrence)
}

func regularSubstrWithCompiled(reg *regexp.Regexp, ext *regexp2.Regexp, str string, pos, occurrence int64) (match bool, substr string, err error) {
	start := regexpStartOffset(str, pos)
	// A position immediately after the last character is searchable;
	// offsets beyond it map to the same byte offset but remain invalid.
	if pos < 1 || (start == len(str) && pos > int64(utf8.RuneCountInString(str))+1) {
		return false, "", regexpRangeError(pos, moerr.NewInvalidInputNoCtxf("regexp_substr: Index out of bounds in regular expression search. Search start position: %d, Search string length: %d", pos, utf8.RuneCountInString(str)))
	}
	return regexpSubstrFrom(reg, ext, str, start, occurrence)
}

func regexpSubstrFrom(reg *regexp.Regexp, ext *regexp2.Regexp, str string, start int, occurrence int64) (bool, string, error) {
	// MySQL returns the first match for nonpositive REGEXP_SUBSTR occurrences.
	if occurrence < 1 {
		occurrence = 1
	}
	if ext != nil {
		m, err := regexp2NthMatch(ext, str, start, occurrence)
		if err != nil || m == nil {
			return false, "", err
		}
		return true, m.String(), nil
	}
	selected, found := regexpNthMatchFrom(reg, str, start, occurrence)
	if !found {
		return false, "", nil
	}
	return true, str[selected[0]:selected[1]], nil
}

func (rs *regexpSet) regularReplace(pat string, str string, repl string, pos, occurrence int64) (r string, err error) {
	return rs.regularReplaceWithMatchType(pat, str, repl, pos, occurrence, "")
}

func (rs *regexpSet) regularReplaceWithMatchType(pat string, str string, repl string, pos, occurrence int64, pureMatchType string) (r string, err error) {
	reg, ext, err := rs.compileRegexpForSubject(pat, pureMatchType, str, regexp2MaxPatternBytes)
	if err != nil {
		return "", regexpCompileError("regexp_replace", pat, err)
	}
	start := regexpStartOffset(str, pos)
	if pos < 1 || (len(str) == 0 && pos > 1) || (len(str) > 0 && start == len(str)) {
		return "", regexpRangeError(pos, moerr.NewInvalidInputNoCtxf("regexp_replace: Index out of bounds in regular expression search. Search start position: %d, Search string length: %d", pos, utf8.RuneCountInString(str)))
	}
	// check occurrence
	if occurrence < 0 {
		return "", moerr.NewInvalidInputNoCtxf("regexp_replace have Index out of bounds in regular expression search, return occurrence %d", occurrence)
	}

	// MySQL returns an empty subject unchanged, even for patterns like ^$.
	if len(str) == 0 {
		return str, nil
	}
	if ext != nil {
		return regexp2Replace(ext, str, repl, start, occurrence, regexpReplaceMaxResultBytes)
	}
	if regexpReplacementNeedsExpansion(repl) {
		return regularReplaceWithTemplate(reg, str, repl, start, occurrence, regexpReplaceMaxResultBytes)
	}
	if len(repl) > 0 {
		if upperBound, ok := regexpReplaceOutputUpperBound(len(str), len(repl)); !ok ||
			upperBound > uint64(regexpReplaceMaxResultBytes/2) {
			return regexpReplaceLiteralWithLimit(reg, str, repl, start, occurrence, regexpReplaceMaxResultBytes)
		}
	}
	key := regexpCacheKey{pattern: regexpPatternWithPureMatchType(pat, pureMatchType), lineMode: regexpLineMode(pureMatchType)}
	return regularReplaceLiteral(reg, str, repl, start, occurrence, rs.mayMatchEmpty[key]), nil
}

func regularReplaceLiteral(reg *regexp.Regexp, str, repl string, startByte int, occurrence int64, mayMatchEmpty bool) string {
	if startByte == 0 && occurrence == 0 && !mayMatchEmpty {
		return reg.ReplaceAllLiteralString(str, repl)
	}
	if occurrence == 0 {
		var b strings.Builder
		b.Grow(len(str))
		last := 0
		matched := false
		_, _ = regexpVisitSubmatchesFrom(reg, str, startByte, 0, func(indices []int) error {
			matched = true
			b.WriteString(str[last:indices[0]])
			b.WriteString(repl)
			last = indices[1]
			return nil
		})
		if !matched {
			return str
		}
		b.WriteString(str[last:])
		return b.String()
	}
	match, found := regexpNthMatchFrom(reg, str, startByte, occurrence)
	if !found {
		return str
	}
	return str[:match[0]] + repl + str[match[1]:]
}

// regularInstr return an index indicating the starting or ending position of the match.
// it depends on the value of retOption, if 0 then return start, if 1 then return end.
// return 0 if match failed.
func (rs *regexpSet) regularInstr(pat string, str string, pos, occurrence int64, retOption int8) (index int64, err error) {
	return rs.regularInstrWithMatchType(pat, str, pos, occurrence, int64(retOption), "")
}

func (rs *regexpSet) regularInstrWithMatchType(pat string, str string, pos, occurrence int64, retOption int64, pureMatchType string) (index int64, err error) {
	start := regexpStartOffset(str, pos)
	reg, ext, err := rs.compileRegexpForSubject(pat, pureMatchType, str[start:], regexp2MaxPatternBytes)
	if err != nil {
		return 0, regexpCompileError("regexp_instr", pat, err)
	}
	// check position
	if pos < 1 || (len(str) == 0 && pos > 1) || (len(str) > 0 && start == len(str)) {
		return 0, moerr.WithMySQLDiagnostic(moerr.NewInvalidInputNoCtxf("regexp_instr: Index out of bounds in regular expression search. Search start position: %d, Search string length: %d", pos, utf8.RuneCountInString(str)), moerr.ER_REGEXP_INDEX_OUTOFBOUNDS_ERROR, "HY000")
	}
	// check occurrence
	if occurrence < 1 {
		return 0, moerr.NewInvalidInputNoCtxf("regexp_instr have Index out of bounds in regular expression search, return occurrence %d", occurrence)
	}
	// check retOption
	if retOption < 0 || retOption > 1 {
		return 0, moerr.WithMySQLDiagnostic(moerr.NewInvalidInputNoCtxf("regexp_instr have Index out of bounds in regular expression search, return option %d", retOption), moerr.ER_WRONG_ARGUMENTS, "HY000")
	}

	// The start position defines the input to the matcher, including its
	// beginning-of-string assertions. Report positions in the original string.
	if ext != nil {
		m, err := regexp2NthMatch(ext, str[start:], 0, occurrence)
		if err != nil || m == nil {
			return 0, err
		}
		return pos + int64(m.Index) + retOption*int64(m.Length), nil
	}
	match, found := regexpNthMatchFrom(reg, str[start:], 0, occurrence)
	if !found {
		return 0, nil
	}
	return int64(utf8.RuneCountInString(str[:start+match[retOption]])) + 1, nil
}

func (rs *regexpSet) regularLike(pat string, str string, matchType string, defaultCI bool) (bool, error) {
	mt, err := getPureMatchType("regexp_like", matchType, defaultCI)
	if err != nil {
		return false, err
	}
	return rs.regularLikeWithPureMatchType(pat, str, mt)
}

func (rs *regexpSet) regularLikeWithPureMatchType(pat string, str string, pureMatchType string) (bool, error) {
	return rs.matchPredicateWithMatchType(pat, str, pureMatchType)
}

// Parse MySQL match_type flags:
// i: case insensitive.
// c: case sensitive.
// m: multiple line mode (wide MySQL line terminators unless u is also set).
// n: '.' can match line terminator.
// u: Unix-only line endings (LF-only multiline boundary policy).
func getPureMatchType(function, input string, defaultCI bool) (string, error) {
	retstring := ""
	caseType := ""
	if defaultCI {
		caseType = "i"
	}
	foundn := false
	foundm := false
	foundu := false

	for _, c := range input {
		switch c {
		case 'i':
			caseType = "i"
		case 'c':
			caseType = ""
		case 'm':
			if !foundm {
				retstring += "m"
				foundm = true
			}
		case 'n':
			if !foundn {
				retstring += "s"
				foundn = true
			}
		case 'u':
			// Keep u in the normalized flag key so m (wide terminators) and
			// mu (LF-only) select distinct line modes and cache entries.
			if !foundu {
				retstring += "u"
				foundu = true
			}
		default:
			return "", moerr.NewWrongArguments(context.Background(), function)
		}
	}

	retstring += caseType

	return retstring, nil
}
