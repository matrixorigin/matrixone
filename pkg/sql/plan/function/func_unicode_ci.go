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

func unicodeCICharacterLike(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int, selected *FunctionSelectList) error {
	escape, enabled, err := likeEscape(args[2], proc, false)
	if err != nil {
		return err
	}
	return opBinaryBytesBytesToFixedWithErrorCheck[bool](args[:2], result, proc, rows,
		func(value, pattern []byte) (bool, error) {
			return matchUnicodeCI(proc.Ctx, value, pattern, escape, enabled)
		}, selected)
}

// Whole-string UCA equality allows expansions (ß = ss), but LIKE compares
// complete weights one character at a time. Only the last % needs a retry
// position: it can absorb everything that earlier wildcards could consume.
func matchUnicodeCI(ctx context.Context, value, pattern []byte, escape rune, enabled bool) (bool, error) {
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
				if (!escaped && p == '_') || v == p || unicodeCI.Collate(value[:width], pattern[:size], false) == 0 {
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
			key = unicodeCI.WeightString(key, bytes.TrimRight(v, " "), 0)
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
