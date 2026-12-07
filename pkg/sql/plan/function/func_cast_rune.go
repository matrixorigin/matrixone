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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// RuneX values (docs/design/20261204-rune-types.md) are cast through the
// CHAR(N) / VARCHAR(N) they stand for: a RuneX source is first written out as
// that string, and a RuneX target is first cast to that string, so every rule
// of the string cast (width checks, strict mode, warnings, trailing-space
// trimming) applies unchanged, and then packed.

var runeOids = []types.T{types.T_rune1, types.T_rune2, types.T_rune3, types.T_rune4}

// A RuneX casts to and from what CHAR does, and to every RuneX.
func init() {
	charTargets := supportedTypeCast[types.T_char]
	for src, targets := range supportedTypeCast {
		if src != types.T_char && slices.Contains(targets, types.T_char) {
			supportedTypeCast[src] = append(targets, runeOids...)
		}
	}
	for _, r := range runeOids {
		supportedTypeCast[r] = append(slices.Clone(charTargets), runeOids...)
	}
	supportedTypeCast[types.T_char] = append(charTargets, runeOids...)
}

// castRune is newCast when the source or the target is a RuneX type.
func castRune(
	parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process,
	length int, mode castMode, allowTrailingSpaceTrim bool,
) error {
	from, to := parameters[0], parameters[1]
	if from.GetType().Oid.IsRune() {
		// A CHAR reads padded under PAD_CHAR_TO_FULL_LENGTH, except as a
		// comparison operand, which is PAD SPACE.
		padChar := false
		if mode != castModeComparison && !from.GetType().IsRuneVarchar() {
			var err error
			if padChar, err = process.ResolvePadCharToFullLength(proc); err != nil {
				return err
			}
		}
		// A cast to the represented string type cannot change width
		// or collation. Write directly to the result instead of materializing a
		// temporary string vector and copying it through the string cast.
		if mode == castModeNormal && !result.ArgumentIsBin(0) && from.GetType().RuneStringType().Eq(*to.GetType()) {
			out := vector.MustFunctionResult[types.Varlena](result)
			var scratch [4 * types.MaxRuneLen]byte
			padTo := 0
			if padChar {
				padTo = int(from.GetType().Width)
			}
			for row := range length {
				if from.IsNull(uint64(row)) {
					if err := out.AppendBytes(nil, true); err != nil {
						return err
					}
					continue
				}
				value := vector.AppendRuneText(scratch[:0], from.GetRawBytesAt(row), padTo)
				if err := out.AppendBytes(value, false); err != nil {
					return err
				}
			}
			return nil
		}
		// The text keeps the source's constness, so a constant source keeps
		// the string cast's constant-value diagnostics.
		str, err := vector.RuneTextVector(from, padChar, proc.Mp())
		if err != nil {
			return err
		}
		defer str.Free(proc.Mp())
		from = str
		if !to.GetType().Oid.IsRune() {
			return newCast([]*vector.Vector{from, to}, result, proc, length, mode, allowTrailingSpaceTrim)
		}
	}

	toType := *to.GetType()
	strType := toType.RuneStringType()
	str := vector.NewFunctionResultWrapper(strType, proc.Mp())
	defer str.Free()
	if err := str.PreExtendAndReset(length); err != nil {
		return err
	}
	target := vector.NewConstNull(strType, length, proc.Mp())
	defer target.Free(proc.Mp())
	if err := newCast([]*vector.Vector{from, target}, str, proc, length, mode, allowTrailingSpaceTrim); err != nil {
		return err
	}
	return stringsToRunes(str.GetResultVector(), toType, result, length)
}

// stringsToRunes packs rows [0, length) of src, a string vector already cast
// to toType's CHAR(N) / VARCHAR(N), into result, of the RuneX type toType.
func stringsToRunes(src *vector.Vector, toType types.Type, result vector.FunctionResultWrapper, length int) error {
	switch toType.Oid {
	case types.T_rune1:
		return packStringsAsRunes[types.Rune1](src, toType, result, length)
	case types.T_rune2:
		return packStringsAsRunes[types.Rune2](src, toType, result, length)
	case types.T_rune3:
		return packStringsAsRunes[types.Rune3](src, toType, result, length)
	case types.T_rune4:
		return packStringsAsRunes[types.Rune4](src, toType, result, length)
	}
	return moerr.NewInternalErrorNoCtxf("not a rune type: %s", toType)
}

func packStringsAsRunes[R types.RuneT](src *vector.Vector, toType types.Type, result vector.FunctionResultWrapper, length int) error {
	p := vector.GenerateFunctionStrParameter(src)
	rs := vector.MustFunctionResult[R](result)
	keep := toType.IsRuneVarchar()
	var zero R
	for i := uint64(0); i < uint64(length); i++ {
		s, null := p.GetStrValue(i)
		if null {
			if err := rs.Append(zero, true); err != nil {
				return err
			}
			continue
		}
		v, err := types.ParseRune[R](s, keep)
		if err != nil {
			return err
		}
		if err := rs.Append(v, false); err != nil {
			return err
		}
	}
	return nil
}
