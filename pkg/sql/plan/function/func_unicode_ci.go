// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"bytes"
	"context"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"vitess.io/vitess/go/mysql/collations/colldata"
)

// MySQL collation 224 is utf8mb4_unicode_ci (UCA 4.0, PAD SPACE).
// LIKE matches the original value including terminal spaces.
var unicodeCI = colldata.Lookup(224)
var ai0900 = colldata.Lookup(255)
var as0900 = colldata.Lookup(278)

func unicodeCICharacterLike(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int, selected *FunctionSelectList) error {
	escape, enabled, err := likeEscape(args[2], proc, false)
	if err != nil {
		return err
	}
	weights := unicodeCI
	if len(args) == 4 {
		weights = ai0900
		if vector.GetFixedAtNoTypeCheck[bool](args[3], 0) {
			weights = as0900
		}
	}
	return opBinaryBytesBytesToFixedWithErrorCheck[bool](args[:2], result, proc, rows,
		func(value, pattern []byte) (bool, error) {
			return matchUnicodeWeights(proc.Ctx, value, pattern, escape, enabled, weights)
		}, selected)
}

// Whole-string UCA equality allows expansions (ß = ss), but LIKE compares
// complete weights one character at a time. Only the last % needs a retry
// position: it can absorb everything that earlier wildcards could consume.
func matchUnicodeCI(ctx context.Context, value, pattern []byte, escape rune, enabled bool) (bool, error) {
	return matchUnicodeWeights(ctx, value, pattern, escape, enabled, unicodeCI)
}

func matchUnicodeWeights(ctx context.Context, value, pattern []byte, escape rune, enabled bool, weights colldata.Collation) (bool, error) {
	var retryValue, retryPattern []byte
	for steps := 0; ; steps++ {
		if steps&4095 == 0 && ctx.Err() != nil {
			return false, ctx.Err()
		}
		if len(pattern) == 0 && len(value) == 0 {
			return true, nil
		}
		if len(pattern) > 0 {
			p, size := utf8.DecodeRune(pattern)
			escaped := enabled && p == escape
			if escaped && size < len(pattern) {
				pattern = pattern[size:]
				p, size = utf8.DecodeRune(pattern)
			}
			if !escaped && p == '%' {
				pattern = pattern[size:]
				if len(pattern) == 0 {
					return true, nil
				}
				retryValue, retryPattern = value, pattern
				continue
			}
			if len(value) > 0 {
				v, width := utf8.DecodeRune(value)
				if (!escaped && p == '_') || v == p || weights.Collate(value[:width], pattern[:size], false) == 0 {
					value, pattern = value[width:], pattern[size:]
					continue
				}
			}
		}
		if len(retryValue) == 0 {
			return false, nil
		}
		_, width := utf8.DecodeRune(retryValue)
		retryValue = retryValue[width:]
		value, pattern = retryValue, retryPattern
	}
}

func unicodeCIKey(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
	input := vector.GenerateFunctionStrParameter(args[0])
	out := vector.MustFunctionResult[types.Varlena](result)
	var key []byte
	for row := uint64(0); row < uint64(rows); row++ {
		v, null := input.GetStrValue(row)
		null = null || selected.Contains(row)
		key = key[:0]
		if !null {
			key = unicodeCI.WeightString(key, v, 0)
			for bytes.HasSuffix(key, unicodeSpaceWeight) {
				key = key[:len(key)-len(unicodeSpaceWeight)]
			}
		}
		if err := out.AppendBytes(key, null); err != nil {
			return err
		}
	}
	return nil
}

func unicodeCILike(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
	left := vector.GenerateFunctionStrParameter(args[0])
	right := vector.GenerateFunctionStrParameter(args[1])
	out := vector.MustFunctionResult[bool](result)
	for row := uint64(0); row < uint64(rows); row++ {
		v, ln := left.GetStrValue(row)
		pattern, rn := right.GetStrValue(row)
		null := ln || rn || selected.Contains(row)
		match := !null && unicodeCI.Wildcard(pattern, 0, 0, 0).Match(v)
		if err := out.Append(match, null); err != nil {
			return err
		}
	}
	return nil
}

var unicodeSpaceWeight = unicodeCI.WeightString(nil, []byte(" "), 0)

// PAD SPACE compares primary weights, including expansions and ignorable
// characters. Pad the shorter sequence only after its common prefix.
func compareUnicodeCI(left, right string) int {
	a := unicodeCI.WeightString(nil, []byte(left), 0)
	b := unicodeCI.WeightString(nil, []byte(right), 0)
	n := min(len(a), len(b))
	if cmp := bytes.Compare(a[:n], b[:n]); cmp != 0 {
		return cmp
	}
	tail, sign := a[n:], 1
	if len(b) > n {
		tail, sign = b[n:], -1
	}
	for len(tail) > 0 {
		weight := tail[:len(unicodeSpaceWeight)]
		if cmp := bytes.Compare(weight, unicodeSpaceWeight); cmp != 0 {
			return sign * cmp
		}
		tail = tail[len(weight):]
	}
	return 0
}
func unicodeCICompare(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
	left := vector.GenerateFunctionStrParameter(args[0])
	right := vector.GenerateFunctionStrParameter(args[1])
	out := vector.MustFunctionResult[int64](result)
	for row := uint64(0); row < uint64(rows); row++ {
		l, ln := left.GetStrValue(row)
		r, rn := right.GetStrValue(row)
		null := ln || rn || selected.Contains(row)
		var cmp int64
		if !null {
			cmp = int64(compareUnicodeCI(string(l), string(r)))
		}
		if err := out.Append(cmp, null); err != nil {
			return err
		}
	}
	return nil
}
