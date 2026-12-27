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
	"encoding/binary"
	"sync"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"vitess.io/vitess/go/mysql/collations/colldata"
)

// MySQL collation 224 is utf8mb4_unicode_ci (UCA 4.0, PAD SPACE).
// MySQL collation 255 is utf8mb4_0900_ai_ci (UCA 9.0, NO PAD).
// LIKE matches the original value including terminal spaces.
var (
	unicodeCI = colldata.Lookup(224)
	ai0900    = colldata.Lookup(255)
	as0900    = colldata.Lookup(278)
	uca0900AI = ai0900
)

func unicodeCICharacterLike(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int, selected *FunctionSelectList) error {
	weights := unicodeCI
	if len(args) == 4 {
		weights = ai0900
		if vector.GetFixedAtNoTypeCheck[bool](args[3], 0) {
			weights = as0900
		}
	}
	return ucaCharacterLike(weights, args, result, proc, rows, selected)
}

func uca0900AICharacterLike(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int, selected *FunctionSelectList) error {
	return ucaCharacterLike(uca0900AI, args, result, proc, rows, selected)
}

func ucaCharacterLike(weights colldata.Collation, args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int, selected *FunctionSelectList) error {
	escape, enabled, err := likeEscape(args[2], proc, false)
	if err != nil {
		return err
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

// Collation 224 has no contractions. Its primary weights concatenate in
// code point order. Populate only the BMP pages used by a query, using the
// same UCA table as persisted keys. Zero means to use the original encoder.
var unicodeCIASCII = func() [utf8.RuneSelf]uint16 {
	var weights [utf8.RuneSelf]uint16
	for i := range weights {
		w := unicodeCI.WeightString(nil, []byte{byte(i)}, 0)
		if len(w) == 2 {
			weights[i] = binary.BigEndian.Uint16(w)
		}
	}
	return weights
}()

var unicodeCIPages [256]struct {
	once    sync.Once
	weights [256]uint32
}

func unicodeCIWeightPage(pageNum int) *[256]uint32 {
	page := &unicodeCIPages[pageNum]
	page.once.Do(func() {
		var src [utf8.UTFMax]byte
		var dst [8]byte
		for i := range page.weights {
			n := utf8.EncodeRune(src[:], rune(pageNum<<8|i))
			w := unicodeCI.WeightString(dst[:0], src[:n], 0)
			switch len(w) {
			case 2:
				page.weights[i] = uint32(binary.BigEndian.Uint16(w))
			case 4:
				page.weights[i] = binary.BigEndian.Uint32(w)
			}
		}
	})
	return &page.weights
}

func unicodeCIKeyWeights(dst, value []byte) []byte {
	pageNum := -1
	var page *[256]uint32
	for len(value) != 0 {
		if value[0] < utf8.RuneSelf {
			w := unicodeCIASCII[value[0]]
			if w == 0 {
				return unicodeCI.WeightString(dst, value, 0)
			}
			dst = binary.BigEndian.AppendUint16(dst, w)
			value = value[1:]
			continue
		}

		r, n := utf8.DecodeRune(value)
		if r > 0xffff || r == utf8.RuneError {
			return unicodeCI.WeightString(dst, value, 0)
		}
		nextPage := int(r) >> 8
		if nextPage != pageNum {
			pageNum = nextPage
			page = unicodeCIWeightPage(pageNum)
		}
		w := page[byte(r)]
		switch {
		case w == 0:
			return unicodeCI.WeightString(dst, value, 0)
		case w <= 0xffff:
			dst = binary.BigEndian.AppendUint16(dst, uint16(w))
		default:
			dst = binary.BigEndian.AppendUint32(dst, w)
		}
		value = value[n:]
	}
	return dst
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
			key = unicodeCIKeyWeights(key, v)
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

var (
	unicodeSpaceWeight    = unicodeCI.WeightString(nil, []byte(" "), 0)
	unicodeSpaceWeightVal = binary.BigEndian.Uint16(unicodeSpaceWeight)
)

// appendUnicodeCIOrderKey encodes PAD SPACE UCA 4.0.0 primary weights into a
// byte-comparable sort key that preserves spaces before characters sorting
// below or above space while collapsing trailing spaces and ignorable weights.
func appendUnicodeCIOrderKey(dst, weights []byte) []byte {
	for bytes.HasSuffix(weights, unicodeSpaceWeight) {
		weights = weights[:len(weights)-len(unicodeSpaceWeight)]
	}
	spaces := 0
	for i := 0; i+1 < len(weights); i += 2 {
		w := binary.BigEndian.Uint16(weights[i : i+2])
		if w == unicodeSpaceWeightVal {
			spaces++
			continue
		}
		if w < unicodeSpaceWeightVal {
			for range spaces {
				dst = append(dst, 0x19)
			}
			dst = append(dst, 0x10, weights[i], weights[i+1])
		} else {
			for range spaces {
				dst = append(dst, 0x29)
			}
			dst = append(dst, 0x30, weights[i], weights[i+1])
		}
		spaces = 0
	}
	return append(dst, 0x20)
}

func unicodeCIOrderKey(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
	input := vector.GenerateFunctionStrParameter(args[0])
	out := vector.MustFunctionResult[types.Varlena](result)
	var weights, key []byte
	for row := uint64(0); row < uint64(rows); row++ {
		v, null := input.GetStrValue(row)
		null = null || selected.Contains(row)
		key = key[:0]
		if !null {
			weights = unicodeCI.WeightString(weights[:0], v, 0)
			key = appendUnicodeCIOrderKey(key, weights)
		}
		if err := out.AppendBytes(key, null); err != nil {
			return err
		}
	}
	return nil
}

func uca0900Collation(args []*vector.Vector, flagIdx int) colldata.Collation {
	if len(args) > flagIdx && !args[flagIdx].IsConstNull() && vector.GetFixedAtNoTypeCheck[bool](args[flagIdx], 0) {
		return as0900
	}
	return uca0900AI
}

func uca0900AIKey(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
	col := uca0900Collation(args, 1)
	input := vector.GenerateFunctionStrParameter(args[0])
	out := vector.MustFunctionResult[types.Varlena](result)
	var key []byte
	for row := uint64(0); row < uint64(rows); row++ {
		v, null := input.GetStrValue(row)
		null = null || selected.Contains(row)
		key = key[:0]
		if !null {
			key = col.WeightString(key, v, 0)
		}
		if err := out.AppendBytes(key, null); err != nil {
			return err
		}
	}
	return nil
}

func compareUCA0900AI(left, right string) int {
	return uca0900AI.Collate([]byte(left), []byte(right), false)
}

func uca0900AICompare(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
	col := uca0900Collation(args, 2)
	left := vector.GenerateFunctionStrParameter(args[0])
	right := vector.GenerateFunctionStrParameter(args[1])
	out := vector.MustFunctionResult[int64](result)
	for row := uint64(0); row < uint64(rows); row++ {
		l, ln := left.GetStrValue(row)
		r, rn := right.GetStrValue(row)
		null := ln || rn || selected.Contains(row)
		var cmp int64
		if !null {
			cmp = int64(col.Collate(l, r, false))
		}
		if err := out.Append(cmp, null); err != nil {
			return err
		}
	}
	return nil
}

func uca0900Between(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
	col := uca0900Collation(args, 3)
	return betweenStringRows(args[:3], result, rows, selected, func(a, b []byte) int {
		return col.Collate(a, b, false)
	})
}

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
