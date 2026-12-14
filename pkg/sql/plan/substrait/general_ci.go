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

package substrait

import (
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	spb "github.com/substrait-io/substrait-protobuf/go/substraitpb"
)

const (
	// MOGeneralCICapability is SIRIUS_CAP_MO_GENERAL_CI (a mask value): the
	// engine runs the two functions below.
	MOGeneralCICapability uint64 = 128

	// generalCIFoldName is collation.AppendGeneralCIFold: LIKE on folded
	// text is MO's utf8mb4_general_ci LIKE.
	generalCIFoldName = "mo_general_ci_fold"
	// generalCISortKeyName returns bytes whose order is
	// collation.CompareGeneralCI, MO's utf8mb4_general_ci ORDER BY.
	generalCISortKeyName = "mo_general_ci_sort_key"

	// generalCIWeightDigest is FNV-1a 64 over the little-endian 16-bit
	// weight of every code point U+0000..U+FFFF. Sirius generates its table
	// from MO's and pins the same value (src/collation/general_ci.hpp), so a
	// change to either table fails a test on that side.
	generalCIWeightDigest uint64 = 0xc90d325e6df41768
)

// generalCIText reports whether a value of type t is utf8mb4_general_ci text
// that this export can hand to the engine through the functions above. The
// unicode_ci collations weigh some characters as several elements and stay on
// the CPU.
func (e *exporter) generalCIText(t *planpb.Type) bool {
	return e.profile.generalCI && t.Charset == uint32(types.CharsetUTF8)
}

// generalCIResultType is the VARCHAR either function returns for a value of
// type t: NULL exactly when the value is NULL.
func generalCIResultType(t *planpb.Type) *planpb.Type {
	return &planpb.Type{Id: int32(types.T_varchar), NotNullable: t.NotNullable, Width: types.MaxVarcharLen}
}

// siriusLikePattern rewrites an MO LIKE pattern, whose escape character is
// '\', for the engine's LIKE, which has no escape character, folding every
// literal character as MO's utf8mb4_general_ci LIKE does when fold is set. It
// reports false when the engine cannot express the pattern: a literal that is
// '%' or '_' after escaping or folding.
//
// MO's matcher (prepareLikeRegexp) reads the pattern one character at a time:
// '\' makes the next character literal and a trailing '\' is itself literal;
// '_' is any one character and '%' any run; a general_ci literal is its
// weight, a malformed byte weighing as LikeMalformedByteWeight.
func siriusLikePattern(pattern string, fold bool) (string, bool) {
	out := make([]byte, 0, len(pattern))
	literal := func(r rune, raw string) bool {
		if fold {
			if r == utf8.RuneError && len(raw) == 1 {
				r = collation.LikeMalformedByteWeight
			} else {
				r = rune(collation.GeneralCIWeightRune(r))
			}
			raw = string(r)
		}
		if raw == "%" || raw == "_" {
			return false
		}
		out = append(out, raw...)
		return true
	}
	escaped := false
	for len(pattern) > 0 {
		r, size := utf8.DecodeRuneInString(pattern)
		raw := pattern[:size]
		pattern = pattern[size:]
		switch {
		case escaped:
			escaped = false
			if !literal(r, raw) {
				return "", false
			}
		case r == '\\':
			escaped = true
		case r == '%' || r == '_':
			out = append(out, byte(r))
		default:
			if !literal(r, raw) {
				return "", false
			}
		}
	}
	if escaped && !literal('\\', `\`) {
		return "", false
	}
	return string(out), true
}

// likeArgs adapts exported LIKE arguments to the engine's LIKE: the pattern
// loses MO's '\' escapes, and a utf8mb4_general_ci subject and pattern are
// both folded. The pattern must be a literal: the engine's LIKE has no escape
// character, so only a pattern MO rewrites here keeps MO's meaning.
func (e *exporter) likeArgs(call []*planpb.Expr, args []*spb.Expression) error {
	fold := !bytewiseText(&call[0].Typ)
	text, isText := likePatternText(call[1])
	if !isText {
		return notEligiblef(EligibilityExpression, "LIKE needs a literal pattern")
	}
	pattern, ok := siriusLikePattern(text, fold)
	if !ok {
		return notEligiblef(EligibilityExpression, "LIKE pattern %q has a literal wildcard", text)
	}
	if pattern != text {
		rewritten, err := e.literal(&planpb.Literal{Value: &planpb.Literal_Sval{Sval: pattern}}, &call[1].Typ)
		if err != nil {
			return err
		}
		args[1] = rewritten
	}
	if fold {
		args[0] = e.scalar(generalCIFoldName, generalCIResultType(&call[0].Typ), args[0])
	}
	return nil
}

// likePatternText returns a LIKE pattern's text when it is a string literal,
// or a cast of one to CHAR/VARCHAR wide enough to keep every character (the
// binder's form): such a cast does not change the value.
func likePatternText(x *planpb.Expr) (string, bool) {
	if f := x.GetF(); f != nil {
		if f.Func.GetObjName() != "cast" || len(f.Args) != 2 {
			return "", false
		}
		switch types.T(x.Typ.Id) { // typeswitch:partial the text targets that keep a literal's bytes
		case types.T_char, types.T_varchar:
		default:
			return "", false
		}
		text, ok := likePatternText(f.Args[0])
		if !ok || f.Args[0].GetLit() == nil || (x.Typ.Width > 0 && int32(utf8.RuneCountInString(text)) > x.Typ.Width) {
			return "", false
		}
		return text, true
	}
	lit := x.GetLit()
	sval, ok := lit.GetValue().(*planpb.Literal_Sval)
	if lit == nil || lit.Isnull || !ok {
		return "", false
	}
	return sval.Sval, true
}
