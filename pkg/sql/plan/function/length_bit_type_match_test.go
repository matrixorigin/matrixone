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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// Issue #31183: LENGTH/OCTET_LENGTH/CHAR_LENGTH rejected a BIT column argument
// with "invalid argument function ..., bad value [BIT]". MySQL evaluates the
// family over the BIT value's fixed-width binary string form
// (Field_bit::val_str), so a BIT argument must bind the dedicated BIT
// overload without any cast, keeping the declared width M visible to the
// executor.
func TestLengthFamilyAdmitsBitArgument(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	overloads := map[string]int32{
		"length":           4,
		"octet_length":     4,
		"char_length":      6,
		"character_length": 6,
	}
	for name, wantOverload := range overloads {
		for _, width := range []int32{1, 8, 9, 16, 64} {
			bitType := types.New(types.T_bit, width, 0)
			resolved, err := GetFunctionByName(proc.Ctx, name, []types.Type{bitType})
			require.NoError(t, err, "%s(bit(%d))", name, width)
			_, needCast := resolved.ShouldDoImplicitTypeCast()
			require.False(t, needCast, "%s(bit(%d)) must bind the BIT overload cast-free", name, width)
			require.Equal(t, types.T_int64, resolved.GetReturnType().Oid, "%s(bit(%d))", name, width)
			_, overload := DecodeOverloadID(resolved.GetEncodedOverloadID())
			require.Equal(t, wantOverload, overload, "%s(bit(%d))", name, width)
		}
	}
}

// MySQL's Field_bit::val_str materializes ceil(M/8) big-endian bytes with
// leading zero bytes preserved, so every non-NULL value of a BIT(M) column
// has the same length: the declared byte width. The value-0 and value-1 rows
// at widths 9 and 64 are the counterexamples against a minimal-encoding
// semantics (which would return 1 there); the 0xc3a9 row at width 16 also
// rejects UTF-8 code-point counting (which would return 1).
func TestLengthFamilyBitWidthSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	cases := []struct {
		width  int32
		values []uint64
		want   []int64
	}{
		{1, []uint64{0, 1}, []int64{1, 1}},
		{8, []uint64{0, 0x0f, 0xff}, []int64{1, 1, 1}},
		{9, []uint64{0, 1, 0x100}, []int64{2, 2, 2}},
		{16, []uint64{0, 0xc3a9, 0xffff}, []int64{2, 2, 2}},
		{64, []uint64{0, 1, 0x8000000000000000}, []int64{8, 8, 8}},
	}
	for _, c := range cases {
		values := append(append([]uint64{}, c.values...), 0)
		nullList := make([]bool, len(values))
		nullList[len(values)-1] = true
		want := append(append([]int64{}, c.want...), 0)

		tc := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.New(types.T_bit, c.width, 0), values, nullList),
			},
			NewFunctionTestResult(types.T_int64.ToType(), false, want, nullList),
			LengthBit)
		succeed, info := tc.RunAndFree()
		require.True(t, succeed, "bit(%d): %s", c.width, info)
	}
}

// A BIT vector without a valid declared width falls back to the value's
// minimal big-endian byte count, keeping the executor total for planner
// expressions that lost their width metadata.
func TestLengthFamilyBitWidthFallback(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	values := []uint64{0, 0xff, 0x0100, 0x8000000000000000}
	for _, width := range []int32{0, -1, 65} {
		tc := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.New(types.T_bit, width, 0), values, nil),
			},
			NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1, 1, 2, 8}, nil),
			LengthBit)
		succeed, info := tc.RunAndFree()
		require.True(t, succeed, "bit(%d): %s", width, info)
	}
}

// 4.2 returns unsigned lengths for non-BIT CHAR_LENGTH and signed
// lengths for LENGTH. The additional overload must preserve both.
func TestLengthFamilyKeepsNonBitBinding(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for name, want := range map[string]types.T{"length": types.T_int64, "octet_length": types.T_int64, "char_length": types.T_uint64} {
		for _, oid := range []types.T{types.T_varchar, types.T_char, types.T_text, types.T_blob, types.T_int64} {
			resolved, err := GetFunctionByName(proc.Ctx, name, []types.Type{oid.ToType()})
			require.NoError(t, err)
			require.Equal(t, want, resolved.GetReturnType().Oid)
			targets, cast := resolved.ShouldDoImplicitTypeCast()
			if oid == types.T_int64 {
				require.True(t, cast)
				require.Equal(t, types.T_varchar, targets[0].Oid)
			} else {
				require.False(t, cast)
			}
		}
	}
}

func TestReviewBitLengthStorageWidth(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for width, want := range map[int32]int64{1: 8, 8: 8, 9: 16, 64: 64} {
		typ := types.New(types.T_bit, width, 0)
		fn, err := GetFunctionByName(proc.Ctx, "bit_length", []types.Type{typ})
		require.NoError(t, err)
		_, cast := fn.ShouldDoImplicitTypeCast()
		require.False(t, cast)
		_, overload := DecodeOverloadID(fn.GetEncodedOverloadID())
		require.Equal(t, int32(1), overload)
		nulls := []bool{false, false, true}
		tc := NewFunctionTestCase(proc, []FunctionTestInput{NewFunctionTestInput(typ, []uint64{0, 1, 0}, nulls)},
			NewFunctionTestResult(types.T_int64.ToType(), false, []int64{want, want, 0}, nulls), bitLengthBit)
		ok, msg := tc.RunAndFree()
		require.True(t, ok, "BIT(%d): %s", width, msg)
	}
}
