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
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/stretchr/testify/assert"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func mustResolveFunction(t testing.TB, ctx context.Context, name string, args []types.Type) FuncGetResult {
	t.Helper()
	fn, err := GetFunctionByName(ctx, name, args)
	if err != nil {
		t.Fatalf("resolve %s(%v) failed with %v", name, args, err)
	}
	return fn
}

func TestGetFunctionByIdRejectsUnknownOverload(t *testing.T) {
	// An older CN may receive an overload selected by a newer CN. It must
	// reject the unknown index instead of panicking while indexing Overloads.
	unknown := encodeOverloadID(STR_TO_DATE, 99)
	_, err := GetFunctionById(context.Background(), unknown)
	require.Error(t, err)
	_, exists := GetFunctionByIdWithoutError(unknown)
	require.False(t, exists)
	require.False(t, GetFunctionIsWinOrderFunById(unknown))
}

func TestRegisteredArgumentType(t *testing.T) {
	for _, test := range []struct {
		name   string
		input  types.T
		want   types.T
		legacy bool
	}{
		{"varchar", types.T_varchar, types.T_varchar, false},
		{"canonical_char", types.T_char, types.T_varchar, false},
		{"legacy_char", types.T_char, types.T_char, true},
		{"text", types.T_text, types.T_text, false},
		{"blob", types.T_blob, types.T_blob, false},
		{"decimal", types.T_decimal64, types.T_decimal64, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			resolved := mustResolveFunction(t, t.Context(), "coalesce", []types.Type{test.input.ToType(), test.input.ToType()})
			identity := resolved.GetEncodedOverloadID()
			if test.legacy {
				// This retained registered CHAR identity predates canonical binding.
				identity = encodeOverloadID(COALESCE, 1)
			}
			registered, ok := GetFunctionByIdWithoutError(identity)
			require.True(t, ok)
			argument, ok := registered.GetArgumentType(0)
			require.True(t, ok)
			require.Equal(t, test.want, argument)
			for _, index := range []int{-1, 1} {
				argument, ok = registered.GetArgumentType(index)
				require.False(t, ok)
				require.Equal(t, types.T_any, argument)
			}
		})
	}
}

func TestDecimalFloatAdditionResolvesToDouble(t *testing.T) {
	decimal := types.New(types.T_decimal64, 10, 2)
	double := types.T_float64.ToType()
	doubleScale2 := types.T_float64.ToTypeWithScale(2)
	for _, test := range []struct {
		name string
		in   [2]types.Type
		want [2]types.Type
	}{
		{"double control", [2]types.Type{decimal, double}, [2]types.Type{doubleScale2, double}},
		{"float32 promotes", [2]types.Type{decimal, types.T_float32.ToType()}, [2]types.Type{doubleScale2, double}},
		{"float32 first", [2]types.Type{types.T_float32.ToType(), decimal}, [2]types.Type{double, doubleScale2}},
	} {
		t.Run(test.name, func(t *testing.T) {
			resolved := mustResolveFunction(t, context.Background(), "+", test.in[:])
			targets, shouldCast := resolved.ShouldDoImplicitTypeCast()
			require.True(t, shouldCast)
			require.Equal(t, test.want[:], targets)
			require.Equal(t, test.want[0], resolved.GetReturnType())
			require.Equal(t, int32(0), resolved.overloadId)
		})
	}
}

func Test_fixedTypeCastRule1(t *testing.T) {
	inputs := []struct {
		shouldCast bool
		in         [2]types.Type
		want       [2]types.Type
	}{
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_int64.ToType(), types.T_int32.ToType()},
			want:       [2]types.Type{types.T_int64.ToType(), types.T_int64.ToType()},
		},

		{
			shouldCast: false,
			in:         [2]types.Type{types.T_int64.ToType(), types.T_int64.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_binary.ToType(), types.T_varbinary.ToType()},
			want:       [2]types.Type{types.T_varbinary.ToType(), types.T_varbinary.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_varbinary.ToType(), types.T_binary.ToType()},
			want:       [2]types.Type{types.T_varbinary.ToType(), types.T_varbinary.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_json.ToType(), types.T_bool.ToType()},
			want:       [2]types.Type{types.T_bool.ToType(), types.T_bool.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_bool.ToType(), types.T_json.ToType()},
			want:       [2]types.Type{types.T_bool.ToType(), types.T_bool.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_binary.ToType(), types.T_blob.ToType()},
			want:       [2]types.Type{types.T_blob.ToType(), types.T_blob.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_blob.ToType(), types.T_binary.ToType()},
			want:       [2]types.Type{types.T_blob.ToType(), types.T_blob.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_binary.ToType(), types.T_text.ToType()},
			want:       [2]types.Type{types.T_blob.ToType(), types.T_blob.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_text.ToType(), types.T_binary.ToType()},
			want:       [2]types.Type{types.T_blob.ToType(), types.T_blob.ToType()},
		},

		{
			shouldCast: true,
			in: [2]types.Type{
				{Oid: types.T_decimal64, Width: 38, Size: 16, Scale: 6},
				{Oid: types.T_decimal128, Width: 38, Size: 16, Scale: 4},
			},
			want: [2]types.Type{
				{Oid: types.T_decimal128, Width: 38, Size: 16, Scale: 6},
				{Oid: types.T_decimal128, Width: 38, Size: 16, Scale: 4},
			},
		},
		{
			shouldCast: true,
			in: [2]types.Type{
				types.T_int32.ToType(),
				types.New(types.T_decimal256, 40, 2),
			},
			want: [2]types.Type{
				types.New(types.T_decimal256, 76, 0),
				types.New(types.T_decimal256, 40, 2),
			},
		},

		// special rule, null + null
		// we just cast it as int64 + int64
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_any.ToType(), types.T_any.ToType()},
			want:       [2]types.Type{types.T_int64.ToType(), types.T_int64.ToType()},
		},
	}

	for i, in := range inputs {
		msg := fmt.Sprintf("i = %d", i)

		cast, t1, t2 := fixedTypeCastRule1(in.in[0], in.in[1])
		require.Equal(t, in.shouldCast, cast, msg)
		if in.shouldCast {
			require.Equal(t, in.want[0], t1, msg)
			require.Equal(t, in.want[1], t2, msg)
		}
	}
}

func TestArithmeticTypeCastRule1BitSignedBigintUsesDecimal(t *testing.T) {
	bit64 := types.New(types.T_bit, 64, 0)
	signedBigint := types.T_int64.ToType()
	want := types.New(types.T_decimal128, 38, 0)

	for _, test := range []struct {
		name  string
		left  types.Type
		right types.Type
	}{
		{name: "bit plus signed bigint", left: bit64, right: signedBigint},
		{name: "signed bigint plus bit", left: signedBigint, right: bit64},
	} {
		t.Run(test.name, func(t *testing.T) {
			hasCast, left, right := arithmeticTypeCastRule1(test.left, test.right)
			require.True(t, hasCast)
			require.Equal(t, want, left)
			require.Equal(t, want, right)
		})
	}

	// Preserve the fixed fallback for released bindings. Current comparisons
	// and arithmetic opt into their respective exact domains separately.
	hasCast, left, right := fixedTypeCastRule1(bit64, signedBigint)
	require.True(t, hasCast)
	require.Equal(t, signedBigint, left)
	require.Equal(t, signedBigint, right)
}

func TestGetArithmeticFunctionBitSignedBigintUsesDecimal(t *testing.T) {
	proc := testutil.NewProcess(t)
	bit64 := types.New(types.T_bit, 64, 0)
	want := types.New(types.T_decimal128, 38, 0)

	for _, operands := range []struct {
		name        string
		left, right types.Type
	}{
		{name: "bit-left", left: bit64, right: types.T_int64.ToType()},
		{name: "bit-right", left: types.T_int64.ToType(), right: bit64},
	} {
		for _, name := range []string{"+", "-", "*", "%"} {
			t.Run(operands.name+"/"+name, func(t *testing.T) {
				get := mustResolveFunction(t, proc.Ctx, name, []types.Type{operands.left, operands.right})
				targets, shouldCast := get.ShouldDoImplicitTypeCast()
				require.True(t, shouldCast)
				require.Equal(t, []types.Type{want, want}, targets)
				require.Equal(t, want, get.GetReturnType())
			})
		}
	}
}

func TestArithmeticTypeCastRule1BitWidthsUseUnsignedDomain(t *testing.T) {
	int64Type := types.T_int64.ToType()
	want := types.New(types.T_decimal128, 38, 0)

	// The result of an arithmetic subtree can exceed the declared BIT width, so
	// use the full unsigned domain even for narrow BIT inputs.
	for _, width := range []int32{1, 8, 63, 64} {
		t.Run(fmt.Sprintf("bit-%d", width), func(t *testing.T) {
			hasCast, left, right := arithmeticTypeCastRule1(
				types.New(types.T_bit, width, 0), int64Type,
			)
			require.True(t, hasCast)
			require.Equal(t, want, left)
			require.Equal(t, want, right)
		})
	}
}

func TestComparisonTypeCastRulePreservesTextCharset(t *testing.T) {
	for _, test := range []struct {
		name     string
		left     types.Type
		right    types.Type
		leftOut  uint8
		rightOut uint8
		hasCast  bool
	}{
		{
			name:     "legacy column and default parameter",
			left:     types.NewWithCharset(types.T_varchar, 12, 0, types.CharsetLegacy),
			right:    types.T_varchar.ToType(),
			leftOut:  types.CharsetLegacy,
			rightOut: types.CharsetLegacy,
			hasCast:  true,
		},
		{
			name:     "utf8mb4 bin column and default literal",
			left:     types.NewWithCharset(types.T_varchar, 12, 0, types.CharsetUTF8MB4Bin),
			right:    types.T_varchar.ToType(),
			leftOut:  types.CharsetUTF8MB4Bin,
			rightOut: types.CharsetUTF8MB4Bin,
			hasCast:  true,
		},
		{
			name:     "legacy column and opaque binary value share byte domain",
			left:     types.NewWithCharset(types.T_varchar, 12, 0, types.CharsetLegacy),
			right:    types.NewWithCharset(types.T_varchar, 12, 0, types.CharsetBinary),
			leftOut:  types.CharsetLegacy,
			rightOut: types.CharsetBinary,
			hasCast:  false,
		},
		{
			name:     "ordinary general ci operands",
			left:     types.T_varchar.ToType(),
			right:    types.T_text.ToType(),
			leftOut:  types.CharsetUTF8,
			rightOut: types.CharsetUTF8,
			hasCast:  true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			hasCast, left, right := comparisonTypeCastRule(test.left, test.right)
			require.Equal(t, test.hasCast, hasCast)
			require.Equal(t, test.leftOut, left.Charset)
			require.Equal(t, test.rightOut, right.Charset)
		})
	}
}

func TestComparisonTypeCastRuleNormalizesCharToVarchar(t *testing.T) {
	leftIn := types.NewWithCharset(types.T_char, 8, 0, types.CharsetLegacy)
	rightIn := types.NewWithCharset(types.T_char, 4, 0, types.CharsetLegacy)

	hasCast, leftOut, rightOut := comparisonTypeCastRule(leftIn, rightIn)

	require.True(t, hasCast)
	require.Equal(t, types.T_varchar, leftOut.Oid)
	require.Equal(t, types.T_varchar, rightOut.Oid)
	require.Equal(t, leftIn.Width, leftOut.Width)
	require.Equal(t, rightIn.Width, rightOut.Width)
	require.Equal(t, types.CharsetLegacy, leftOut.Charset)
	require.Equal(t, types.CharsetLegacy, rightOut.Charset)
}

func TestComparisonTypeCastRulePreservesNativeUnicodeRevision(t *testing.T) {
	native := types.NewWithCharset(types.T_varchar, 12, 0, types.CharsetUTF8MB4UnicodeCI)
	defaultText := types.T_varchar.ToType()

	hasCast, left, right := comparisonTypeCastRule(native, defaultText)

	require.True(t, hasCast)
	require.Equal(t, types.CharsetUTF8MB4UnicodeCI, left.Charset)
	require.Equal(t, types.CharsetUTF8MB4UnicodeCI, right.Charset)
	require.Equal(t, uint8(types.CollationVersionV1), left.CollationVersion)
	require.Equal(t, uint8(types.CollationVersionV1), right.CollationVersion)
}

func Test_fixedTypeCastRule2(t *testing.T) {
	inputs := []struct {
		shouldCast bool
		in         [2]types.Type
		want       [2]types.Type
	}{
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_int64.ToType(), types.T_int32.ToType()},
			want:       [2]types.Type{types.T_float64.ToType(), types.T_float64.ToType()},
		},
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_uint64.ToType(), types.T_int64.ToType()},
			want:       [2]types.Type{types.T_decimal128.ToType(), types.T_decimal128.ToType()},
		},
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_int64.ToType(), types.T_uint64.ToType()},
			want:       [2]types.Type{types.T_decimal128.ToType(), types.T_decimal128.ToType()},
		},

		{
			shouldCast: false,
			in:         [2]types.Type{types.T_float64.ToType(), types.T_float64.ToType()},
		},

		{
			shouldCast: true,
			in: [2]types.Type{
				{Oid: types.T_decimal64, Width: 38, Size: 16, Scale: 6},
				types.T_float64.ToType(),
			},
			// After optimization: decimal64 + float64 converts to float64
			// This balances performance and precision (float64 has 15-16 digits)
			want: [2]types.Type{
				{Oid: types.T_float64, Width: 0, Size: 8, Scale: 6},
				{Oid: types.T_float64, Width: 0, Size: 8, Scale: 0},
			},
		},

		{
			shouldCast: true,
			in: [2]types.Type{
				{Oid: types.T_decimal64, Width: 38, Size: 16, Scale: 6},
				{Oid: types.T_decimal128, Width: 38, Size: 16, Scale: 4},
			},
			want: [2]types.Type{
				{Oid: types.T_decimal128, Width: 38, Size: 16, Scale: 6},
				{Oid: types.T_decimal128, Width: 38, Size: 16, Scale: 4},
			},
		},

		// special rule, null / null
		// we just cast it as float64 / float64
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_any.ToType(), types.T_any.ToType()},
			want:       [2]types.Type{types.T_float64.ToType(), types.T_float64.ToType()},
		},
	}

	for i, in := range inputs {
		msg := fmt.Sprintf("i = %d", i)

		cast, t1, t2 := fixedTypeCastRule2(in.in[0], in.in[1])
		require.Equal(t, in.shouldCast, cast, msg)
		if in.shouldCast {
			require.Equal(t, in.want[0], t1, msg)
			require.Equal(t, in.want[1], t2, msg)
		}
	}
}

func Test_fixedImplicitTypeCast_Decimal256MirrorsDecimal128(t *testing.T) {
	for _, target := range []types.T{types.T_bool, types.T_timestamp} {
		can128, cost128 := fixedImplicitTypeCast(types.T_decimal128.ToType(), target)
		require.True(t, can128)

		can256, cost256 := fixedImplicitTypeCast(types.T_decimal256.ToType(), target)
		require.Equal(t, can128, can256, target.String())
		require.Equal(t, cost128, cost256, target.String())
	}
}

func Test_GetFunctionByName(t *testing.T) {
	type fInput struct {
		name string
		args []types.Type

		// expected
		shouldErr bool

		requireFid int32
		requireOid int32

		shouldCast bool
		requireTyp []types.Type

		requireRet types.Type
	}

	cs := []fInput{
		{
			name: "+", args: []types.Type{types.T_int8.ToType(), types.T_int16.ToType()},
			shouldErr:  false,
			requireFid: PLUS, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.New(types.T_int64, 64, -1), types.New(types.T_int64, 64, -1)},
			requireRet: types.New(types.T_int64, 64, -1),
		},

		{
			name: "+", args: []types.Type{types.T_int64.ToType(), types.T_int64.ToType()},
			shouldErr:  false,
			requireFid: PLUS, requireOid: 0,
			shouldCast: false,
			requireRet: types.T_int64.ToType(),
		},

		{
			name: "/", args: []types.Type{types.T_int8.ToType(), types.T_int16.ToType()},
			shouldErr:  false,
			requireFid: DIV, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.T_float64.ToType(), types.T_float64.ToType()},
			requireRet: types.T_float64.ToType(),
		},
		{
			name: "/", args: []types.Type{types.T_uint64.ToType(), types.T_int64.ToType()},
			shouldErr:  false,
			requireFid: DIV, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.T_decimal128.ToType(), types.T_decimal128.ToType()},
			requireRet: types.New(types.T_decimal128, 24, 4),
		},
		{
			name: "/", args: []types.Type{types.T_int64.ToType(), types.T_uint64.ToType()},
			shouldErr:  false,
			requireFid: DIV, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.T_decimal128.ToType(), types.T_decimal128.ToType()},
			requireRet: types.New(types.T_decimal128, 23, 4),
		},

		{
			name: "from_unixtime", args: []types.Type{types.New(types.T_decimal256, 65, 0)},
			shouldErr:  false,
			requireFid: FROM_UNIXTIME, requireOid: 3,
			shouldCast: false,
			requireRet: types.T_datetime.ToType(),
		},

		{
			name: "internal_numeric_scale", args: []types.Type{types.T_char.ToType()},
			shouldErr:  false,
			requireFid: INTERNAL_NUMERIC_SCALE, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.T_varchar.ToType()},
			requireRet: types.T_int64.ToType(),
		},

		{
			// This change adds the two-argument label-aware overload of
			// internal_numeric_scale: the exact probe that the one-argument
			// era rejected as an unknown arity now resolves to label-aware
			// metadata. A scalar INT64 label argument casts through the
			// base formatted-scalar text width (varchar(20)) rather than the
			// default maximum VARCHAR width.
			name: "internal_numeric_scale", args: []types.Type{types.T_char.ToType(), types.T_int64.ToType()},
			shouldErr:  false,
			requireFid: INTERNAL_NUMERIC_SCALE, requireOid: 1,
			shouldCast: true, requireTyp: []types.Type{
				types.T_varchar.ToType(),
				formattedScalarStringType(types.T_int64.ToType()),
			},
			requireRet: types.T_int64.ToType(),
		},
		{
			name: "char_length", args: []types.Type{types.T_binary.ToType()},
			shouldErr:  false,
			requireFid: LENGTH_UTF8, requireOid: 3,
			shouldCast: false,
			requireRet: types.T_int64.ToType(),
		},
		{
			name: "char_length", args: []types.Type{types.T_varbinary.ToType()},
			shouldErr:  false,
			requireFid: LENGTH_UTF8, requireOid: 4,
			shouldCast: false,
			requireRet: types.T_int64.ToType(),
		},
		{
			name: "char_length", args: []types.Type{types.T_blob.ToType()},
			shouldErr:  false,
			requireFid: LENGTH_UTF8, requireOid: 5,
			shouldCast: false,
			requireRet: types.T_int64.ToType(),
		},
		{
			name: "character_length", args: []types.Type{types.T_varbinary.ToType()},
			shouldErr:  false,
			requireFid: LENGTH_UTF8, requireOid: 4,
			shouldCast: false,
			requireRet: types.T_int64.ToType(),
		},

		{
			name: "iff", args: []types.Type{types.T_bool.ToType(), types.T_any.ToType(), types.T_int64.ToType()},
			shouldErr:  false,
			requireFid: IFF, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.T_bool.ToType(), types.T_int64.ToType(), types.T_int64.ToType()},
			requireRet: types.T_int64.ToType(),
		},
		{
			name: "elt", args: []types.Type{types.T_uint64.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
			shouldErr:  false,
			requireFid: ELT, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.T_int64.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
			requireRet: types.T_varchar.ToType(),
		},
		{
			name: "elt", args: []types.Type{types.T_bit.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
			shouldErr:  false,
			requireFid: ELT, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.T_int64.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
			requireRet: types.T_varchar.ToType(),
		},
		{
			name: "uuid_to_bin", args: []types.Type{types.T_varchar.ToType(), types.T_float64.ToType()},
			shouldErr:  false,
			requireFid: UUID_TO_BIN, requireOid: 0,
			shouldCast: false,
			requireRet: types.NewWithCharset(types.T_varbinary, 16, 0, types.CharsetBinary),
		},
		{
			name: "bin_to_uuid", args: []types.Type{types.T_varbinary.ToType(), types.T_float64.ToType()},
			shouldErr:  false,
			requireFid: BIN_TO_UUID, requireOid: 0,
			shouldCast: false,
			requireRet: types.T_varchar.ToType(),
		},
		{
			name: "date_trunc", args: []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()},
			shouldErr: true,
		},
		{
			name: "date_trunc", args: []types.Type{types.T_varchar.ToType(), types.T_datetime.ToTypeWithScale(6)},
			shouldErr:  false,
			requireFid: DATE_TRUNC, requireOid: 0,
			shouldCast: false,
			requireRet: types.T_datetime.ToType(),
		},
		{
			name: "date_trunc", args: []types.Type{types.T_varchar.ToType(), types.T_timestamp.ToType()},
			shouldErr:  false,
			requireFid: DATE_TRUNC, requireOid: 2,
			shouldCast: false,
			requireRet: types.T_timestamp.ToType(),
		},
	}

	proc := testutil.NewProcess(t)
	for i, c := range cs {
		msg := fmt.Sprintf("%dth case", i)

		get, err := GetFunctionByName(proc.Ctx, c.name, c.args)
		if c.shouldErr {
			require.True(t, err != nil, msg)
		} else {
			require.NoError(t, err, msg)
			require.Equal(t, c.requireFid, get.fid, msg)
			require.Equal(t, c.requireOid, get.overloadId, msg)
			require.Equal(t, c.shouldCast, get.needCast, msg)
			if c.shouldCast {
				require.Equal(t, len(c.requireTyp), len(get.targetTypes), msg)
				for j := range c.requireTyp {
					require.Equal(t, c.requireTyp[j], get.targetTypes[j], msg)
				}
			}
			require.Equal(t, c.requireRet, get.retType, msg)
		}
	}
}

func TestGetFunctionByNameWithoutError(t *testing.T) {
	args := []types.Type{types.T_int8.ToType(), types.T_int16.ToType()}

	want := mustResolveFunction(t, context.Background(), "+", args)

	got, ok := GetFunctionByNameWithoutError("+", args)
	require.True(t, ok)
	require.Equal(t, want.fid, got.fid)
	require.Equal(t, want.overloadId, got.overloadId)
	require.Equal(t, want.retType, got.retType)
	require.Equal(t, want.needCast, got.needCast)
	require.Equal(t, want.targetTypes, got.targetTypes)

	_, ok = GetFunctionByNameWithoutError("date_trunc", []types.Type{
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
	})
	require.False(t, ok)

	_, ok = GetFunctionByNameWithoutError("function_does_not_exist", nil)
	require.False(t, ok)
}

func TestPointAliasUsesSTPointFunction(t *testing.T) {
	args := []types.Type{types.T_float64.ToType(), types.T_float64.ToType()}
	point := mustResolveFunction(t, context.Background(), "point", args)
	stPoint := mustResolveFunction(t, context.Background(), "st_point", args)
	require.Equal(t, stPoint.GetEncodedOverloadID(), point.GetEncodedOverloadID())
	require.Equal(t, stPoint.GetReturnType(), point.GetReturnType())
}

func TestMakeTimeReturnScale(t *testing.T) {
	proc := testutil.NewProcess(t)

	integerResult := mustResolveFunction(t, proc.Ctx, "maketime", []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.T_int64.ToType(),
	})
	require.Equal(t, types.T_time.ToType(), integerResult.retType)

	fractionalResult := mustResolveFunction(t, proc.Ctx, "maketime", []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.New(types.T_decimal128, 20, 6),
	})
	require.True(t, fractionalResult.needCast)
	require.Equal(t, types.T_varchar, fractionalResult.targetTypes[2].Oid)
	require.Equal(t, int32(6), fractionalResult.targetTypes[2].Scale)
	require.Equal(t, types.T_time.ToTypeWithScale(6), fractionalResult.retType)

	defaultFloatResult := mustResolveFunction(t, proc.Ctx, "maketime", []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		{Oid: types.T_float64, Size: 8, Scale: -1},
	})
	require.Equal(t, types.T_time.ToTypeWithScale(6), defaultFloatResult.retType)

	variableFloatResult := mustResolveFunction(t, proc.Ctx, "maketime", []types.Type{
		types.T_int64.ToType(), types.T_int64.ToType(), types.T_float64.ToType(),
	})
	require.Equal(t, types.T_time.ToTypeWithScale(6), variableFloatResult.retType,
		"a FLOAT variable can contain fractional seconds even when its plan Scale is zero")
}

func TestTimeArithmeticFloatDurationKeepsFractionalPrecision(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, name := range []string{"addtime", "subtime"} {
		for _, floatType := range []types.T{types.T_float32, types.T_float64,
			types.T_bf16, types.T_float16, types.T_float8, types.T_float4} {
			result := mustResolveFunction(t, proc.Ctx, name, []types.Type{
				types.T_time.ToType(), floatType.ToType(),
			})
			require.True(t, result.needCast)
			require.Equal(t, types.T_varchar, result.targetTypes[1].Oid)
			require.Equal(t, int32(6), result.targetTypes[1].Scale)
			require.Equal(t, int32(6), result.retType.Scale)
		}
	}
}

func TestTimeArithmeticTypedDurationKeepsFractionalPrecision(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, name := range []string{"addtime", "subtime"} {
		for _, tc := range []struct {
			name       string
			first      types.Type
			duration   int32
			result     types.T
			scale      int32
			overloadID int32
		}{
			{"date integer", types.T_date.ToType(), 0, types.T_datetime, 0, 2},
			{"date milliseconds", types.T_date.ToType(), 3, types.T_datetime, 3, 2},
			{"date microseconds", types.T_date.ToType(), 6, types.T_datetime, 6, 2},
			{"datetime duration precision", types.T_datetime.ToType(), 6, types.T_datetime, 6, 2},
			{"datetime first precision", types.T_datetime.ToTypeWithScale(6), 3, types.T_datetime, 6, 2},
			{"time duration precision", types.T_time.ToType(), 6, types.T_time, 6, 0},
			{"time first precision", types.T_time.ToTypeWithScale(6), 3, types.T_time, 6, 0},
			{"timestamp duration precision", types.T_timestamp.ToType(), 6, types.T_datetime, 6, 4},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				result := mustResolveFunction(t, proc.Ctx, name, []types.Type{
					tc.first, types.T_time.ToTypeWithScale(tc.duration),
				})
				require.True(t, result.needCast)
				require.Equal(t, types.T_varchar, result.targetTypes[1].Oid)
				require.Equal(t, int32(17), result.targetTypes[1].Width)
				require.Equal(t, tc.duration, result.targetTypes[1].Scale)
				require.Equal(t, tc.result, result.retType.Oid)
				require.Equal(t, tc.scale, result.retType.Scale)
				require.Equal(t, tc.overloadID, result.overloadId)
			})
		}
	}
}

func TestSecToTimeReturnScale(t *testing.T) {
	proc := testutil.NewProcess(t)

	integerResult := mustResolveFunction(t, proc.Ctx, "sec_to_time", []types.Type{
		types.T_int64.ToType(),
	})
	require.Equal(t, types.T_time.ToType(), integerResult.retType)

	decimalResult := mustResolveFunction(t, proc.Ctx, "sec_to_time", []types.Type{
		types.New(types.T_decimal128, 20, 3),
	})
	require.True(t, decimalResult.needCast)
	require.Equal(t, types.T_varchar, decimalResult.targetTypes[0].Oid)
	require.Equal(t, int32(3), decimalResult.targetTypes[0].Scale)
	require.Equal(t, types.T_time.ToTypeWithScale(3), decimalResult.retType)

	stringResult := mustResolveFunction(t, proc.Ctx, "sec_to_time", []types.Type{
		types.T_varchar.ToType(),
	})
	require.True(t, stringResult.needCast)
	require.Equal(t, int32(-1), stringResult.targetTypes[0].Scale)
	require.Equal(t, types.T_time.ToTypeWithScale(6), stringResult.retType)

	floatResult := mustResolveFunction(t, proc.Ctx, "sec_to_time", []types.Type{
		{Oid: types.T_float64, Size: 8, Scale: -1},
	})
	require.Equal(t, types.T_time.ToTypeWithScale(6), floatResult.retType)

	variableFloatResult := mustResolveFunction(t, proc.Ctx, "sec_to_time", []types.Type{
		types.T_float64.ToType(),
	})
	require.Equal(t, types.T_time.ToTypeWithScale(6), variableFloatResult.retType)
}

func TestUnixTimestampTemporalReturnScale(t *testing.T) {
	proc := testutil.NewProcess(t)

	integerResult := mustResolveFunction(t, proc.Ctx, "unix_timestamp", []types.Type{
		types.T_timestamp.ToType(),
	})
	require.False(t, integerResult.needCast)
	require.Equal(t, types.T_int64.ToType(), integerResult.retType)

	fractionalTimestampResult := mustResolveFunction(t, proc.Ctx, "unix_timestamp", []types.Type{
		types.T_timestamp.ToTypeWithScale(6),
	})
	require.False(t, fractionalTimestampResult.needCast)
	require.Equal(t, types.New(types.T_decimal128, 38, 6), fractionalTimestampResult.retType)

	fractionalDatetimeResult := mustResolveFunction(t, proc.Ctx, "unix_timestamp", []types.Type{
		types.T_datetime.ToTypeWithScale(6),
	})
	require.False(t, fractionalDatetimeResult.needCast)
	require.Equal(t, types.New(types.T_decimal128, 38, 6), fractionalDatetimeResult.retType)
}

func TestUnixTimestampDatetimeOverloadDoesNotAdmitTime(t *testing.T) {
	ctx := context.Background()
	_, err := GetFunctionByName(ctx, "unix_timestamp", []types.Type{types.T_time.ToType()})
	require.ErrorContains(t, err, "invalid argument function unix_timestamp")

	current := mustResolveFunction(t, ctx, "unix_timestamp", []types.Type{types.T_datetime.ToTypeWithScale(6)})
	require.Equal(t, int32(8), current.overloadId)
	require.False(t, current.needCast)

	legacy := mustResolveFunction(t, WithUnixTimestampBinding(ctx, UnixTimestampBeforeDatetime), "unix_timestamp", []types.Type{types.T_datetime.ToTypeWithScale(6)})
	require.Equal(t, int32(1), legacy.overloadId)
	require.True(t, legacy.needCast)
	require.Equal(t, types.T_timestamp, legacy.targetTypes[0].Oid)

	// The verifier's legacy context must not alter ordinary overload families.
	for _, input := range []types.T{types.T_timestamp, types.T_varchar} {
		mustResolveFunction(t, WithUnixTimestampBinding(ctx, UnixTimestampBeforeDatetime), "unix_timestamp", []types.Type{input.ToType()})
	}
}

func requireLegacyMakeTimeSignature(t *testing.T, args []types.T) {
	t.Helper()
	signatures := make([][]types.T, 0, MakeTimeIntegerFloatOverload)
	for _, ov := range allSupportedFunctions[MAKETIME].Overloads[:MakeTimeIntegerFloatOverload] {
		signatures = append(signatures, ov.args)
	}
	require.Contains(t, signatures, args)
}

func TestMakeTimeDecimalHourMinuteUseExactOverloads(t *testing.T) {
	proc := testutil.NewProcess(t)
	decimalType := types.New(types.T_decimal128, 30, 20)
	decimal256Type := types.New(types.T_decimal256, 65, 30)

	tests := []struct {
		inputs []types.Type
		args   []types.T
	}{
		{[]types.Type{decimalType, types.T_int64.ToType(), types.T_int64.ToType()}, []types.T{types.T_decimal128, types.T_float64, types.T_float64}},
		{[]types.Type{decimalType, types.T_varchar.ToType(), types.T_int64.ToType()}, []types.T{types.T_decimal128, types.T_varchar, types.T_float64}},
		{[]types.Type{decimalType, decimalType, types.T_int64.ToType()}, []types.T{types.T_decimal128, types.T_decimal128, types.T_float64}},
		{[]types.Type{decimalType, types.T_int64.ToType(), types.T_varchar.ToType()}, []types.T{types.T_decimal128, types.T_float64, types.T_varchar}},
		{[]types.Type{decimalType, types.T_varchar.ToType(), types.T_varchar.ToType()}, []types.T{types.T_decimal128, types.T_varchar, types.T_varchar}},
		{[]types.Type{types.T_int64.ToType(), decimalType, types.T_int64.ToType()}, []types.T{types.T_float64, types.T_decimal128, types.T_float64}},
		{[]types.Type{types.T_varchar.ToType(), decimalType, types.T_int64.ToType()}, []types.T{types.T_varchar, types.T_decimal128, types.T_float64}},
		{[]types.Type{types.T_int64.ToType(), decimalType, types.T_varchar.ToType()}, []types.T{types.T_float64, types.T_decimal128, types.T_varchar}},
		{[]types.Type{types.T_varchar.ToType(), decimalType, types.T_varchar.ToType()}, []types.T{types.T_varchar, types.T_decimal128, types.T_varchar}},
		{[]types.Type{decimalType, decimalType, types.New(types.T_decimal128, 20, 6)}, []types.T{types.T_decimal128, types.T_decimal128, types.T_varchar}},
		{[]types.Type{decimal256Type, types.T_int64.ToType(), types.T_int64.ToType()}, []types.T{types.T_decimal256, types.T_float64, types.T_float64}},
		{[]types.Type{types.T_int64.ToType(), decimal256Type, types.T_int64.ToType()}, []types.T{types.T_float64, types.T_decimal256, types.T_float64}},
		{[]types.Type{decimal256Type, decimalType, types.T_varchar.ToType()}, []types.T{types.T_decimal256, types.T_decimal128, types.T_varchar}},
		{[]types.Type{decimalType, decimal256Type, types.T_varchar.ToType()}, []types.T{types.T_decimal128, types.T_decimal256, types.T_varchar}},
		{[]types.Type{decimal256Type, decimal256Type, types.T_varchar.ToType()}, []types.T{types.T_decimal256, types.T_decimal256, types.T_varchar}},
	}

	for _, test := range tests {
		result := mustResolveFunction(t, proc.Ctx, "maketime", test.inputs)
		require.True(t, result.needCast)
		selected, err := GetFunctionById(proc.Ctx, result.GetEncodedOverloadID())
		require.NoError(t, err)
		requireLegacyMakeTimeSignature(t, test.args)
		second := types.T_varchar
		if test.inputs[2].Oid.IsInteger() {
			second = types.T_int64
		}
		require.Equal(t, []types.T{types.T_int64, types.T_int64, second}, selected.args)
	}
}

func TestMakeTimeDecimal256OverloadMatrix(t *testing.T) {
	proc := testutil.NewProcess(t)
	decimal128Type := types.New(types.T_decimal128, 30, 20)
	decimal256Type := types.New(types.T_decimal256, 65, 30)
	type typeChoice struct {
		input  types.Type
		target types.T
	}
	hourMinuteChoices := []typeChoice{
		{types.T_int64.ToType(), types.T_float64},
		{types.T_varchar.ToType(), types.T_varchar},
		{decimal128Type, types.T_decimal128},
		{decimal256Type, types.T_decimal256},
	}
	secondChoices := []typeChoice{
		{types.T_int64.ToType(), types.T_float64},
		{types.T_varchar.ToType(), types.T_varchar},
	}

	for _, hour := range hourMinuteChoices {
		for _, minute := range hourMinuteChoices {
			if hour.target != types.T_decimal256 && minute.target != types.T_decimal256 {
				continue
			}
			for _, second := range secondChoices {
				result := mustResolveFunction(t, proc.Ctx, "maketime", []types.Type{hour.input, minute.input, second.input})
				selected, err := GetFunctionById(proc.Ctx, result.GetEncodedOverloadID())
				require.NoError(t, err)
				requireLegacyMakeTimeSignature(t, []types.T{hour.target, minute.target, second.target})
				require.Equal(t, []types.T{types.T_int64, types.T_int64, second.input.Oid}, selected.args)
			}
		}
	}
}

func TestMakeTimeStringSecondUsesExactOverload(t *testing.T) {
	proc := testutil.NewProcess(t)

	result := mustResolveFunction(t, proc.Ctx, "maketime", []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
	})
	require.True(t, result.needCast)
	require.Len(t, result.targetTypes, 3)
	require.Equal(t, types.T_int64, result.targetTypes[0].Oid)
	require.Equal(t, types.T_int64, result.targetTypes[1].Oid)
	require.Equal(t, types.T_varchar, result.targetTypes[2].Oid)
	require.Equal(t, int32(-1), result.targetTypes[2].Scale)
	require.Equal(t, types.T_time.ToTypeWithScale(6), result.retType)
}

func TestSerialFunctionsReturnBinaryVarchar(t *testing.T) {
	proc := testutil.NewProcess(t)
	inputs := []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}

	for _, name := range []string{SerialFunctionName, SerialFullFunctionName} {
		t.Run(name, func(t *testing.T) {
			result := mustResolveFunction(t, proc.Ctx, name, inputs)
			require.Equal(t, types.T_varchar, result.GetReturnType().Oid)
			require.Equal(t, types.CharsetBinary, result.GetReturnType().Charset)
		})
	}
}

func TestConcatFunctionsPreserveStringCollation(t *testing.T) {
	proc := testutil.NewProcess(t)
	general := types.T_varchar.ToType()
	legacy := types.NewWithCharset(types.T_varchar, 32, 0, types.CharsetLegacy)
	utf8mb4Bin := types.NewWithCharset(types.T_varchar, 32, 0, types.CharsetUTF8MB4Bin)
	opaqueBinary := types.NewWithCharset(types.T_varchar, 32, 0, types.CharsetBinary)

	testCases := []struct {
		name        string
		function    string
		inputs      []types.Type
		wantOID     types.T
		wantCharset uint8
	}{
		{
			name:        "concat keeps legacy byte ordering",
			function:    "concat",
			inputs:      []types.Type{general, legacy},
			wantOID:     types.T_text,
			wantCharset: types.CharsetLegacy,
		},
		{
			name:        "concat keeps utf8mb4 bin",
			function:    "concat",
			inputs:      []types.Type{general, utf8mb4Bin},
			wantOID:     types.T_text,
			wantCharset: types.CharsetUTF8MB4Bin,
		},
		{
			name:        "concat ws keeps utf8mb4 bin",
			function:    "concat_ws",
			inputs:      []types.Type{general, utf8mb4Bin, utf8mb4Bin},
			wantOID:     types.T_text,
			wantCharset: types.CharsetUTF8MB4Bin,
		},
		{
			name:        "opaque binary dominates utf8mb4 bin",
			function:    "concat",
			inputs:      []types.Type{utf8mb4Bin, opaqueBinary},
			wantOID:     types.T_varbinary,
			wantCharset: types.CharsetBinary,
		},
		{
			name:        "binary string keeps blob result",
			function:    "concat",
			inputs:      []types.Type{general, types.T_varbinary.ToType()},
			wantOID:     types.T_blob,
			wantCharset: types.T_blob.ToType().Charset,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			result := mustResolveFunction(t, proc.Ctx, testCase.function, testCase.inputs)
			require.Equal(t, testCase.wantOID, result.GetReturnType().Oid)
			require.Equal(t, testCase.wantCharset, result.GetReturnType().Charset)
		})
	}
}

func TestConditionalStringFunctionsPreserveCommonCollation(t *testing.T) {
	proc := testutil.NewProcess(t)
	condition := types.T_bool.ToType()
	binNarrow := types.NewWithCharset(types.T_varchar, 10, 0, types.CharsetUTF8MB4Bin)
	binWide := types.NewWithCharset(types.T_varchar, 80, 0, types.CharsetUTF8MB4Bin)
	generalWide := types.NewWithCharset(types.T_varchar, 80, 0, types.CharsetUTF8)

	tests := []struct {
		name        string
		function    string
		inputs      []types.Type
		wantCharset uint8
		wantWidth   int32
	}{
		{
			name:        "case keeps matching utf8mb4 bin branches",
			function:    "case",
			inputs:      []types.Type{condition, binNarrow, binNarrow},
			wantCharset: types.CharsetUTF8MB4Bin,
			wantWidth:   10,
		},
		{
			name:        "case merges branch widths",
			function:    "case",
			inputs:      []types.Type{condition, binNarrow, binWide},
			wantCharset: types.CharsetUTF8MB4Bin,
			wantWidth:   80,
		},
		{
			name:        "if merges branch widths",
			function:    "if",
			inputs:      []types.Type{condition, binNarrow, binWide},
			wantCharset: types.CharsetUTF8MB4Bin,
			wantWidth:   80,
		},
		{
			name:        "coalesce merges argument widths",
			function:    "coalesce",
			inputs:      []types.Type{binNarrow, binWide},
			wantCharset: types.CharsetUTF8MB4Bin,
			wantWidth:   80,
		},
		{
			name:        "binary collation dominates general ci",
			function:    "coalesce",
			inputs:      []types.Type{generalWide, binNarrow},
			wantCharset: types.CharsetUTF8MB4Bin,
			wantWidth:   80,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := mustResolveFunction(t, proc.Ctx, test.function, test.inputs)
			require.Equal(t, types.T_varchar, result.GetReturnType().Oid)
			require.Equal(t, test.wantCharset, result.GetReturnType().Charset)
			require.Equal(t, test.wantWidth, result.GetReturnType().Width)

			castTypes, shouldCast := result.ShouldDoImplicitTypeCast()
			if shouldCast {
				for i, typ := range castTypes {
					if test.inputs[i].Oid == types.T_bool {
						continue
					}
					require.Equal(t, test.wantCharset, typ.Charset)
					require.Equal(t, test.wantWidth, typ.Width)
				}
			}
		})
	}
}

func TestMinConditionalStringsUsesPropagatedBinaryCollation(t *testing.T) {
	proc := testutil.NewProcess(t)
	narrowType := types.NewWithCharset(types.T_varchar, 10, 0, types.CharsetUTF8MB4Bin)
	wideType := types.NewWithCharset(types.T_varchar, 80, 0, types.CharsetUTF8MB4Bin)
	narrow := vector.NewVec(narrowType, proc.Mp())
	defer narrow.Free(proc.Mp())
	wide := vector.NewVec(wideType, proc.Mp())
	defer wide.Free(proc.Mp())
	for _, value := range []string{"a", "B"} {
		require.NoError(t, vector.AppendBytes(narrow, []byte(value), false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(wide, []byte(value), false, proc.Mp()))
	}
	condition, err := vector.NewConstFixed(types.T_bool.ToType(), true, 2, proc.Mp())
	require.NoError(t, err)
	defer condition.Free(proc.Mp())

	assertBinaryMin := func(t *testing.T, values *vector.Vector) {
		require.Equal(t, types.CharsetUTF8MB4Bin, values.GetType().Charset)
		require.Equal(t, int32(80), values.GetType().Width)
		minExec, err := aggexec.MakeAgg(proc.Mp(), aggexec.AggIdOfMin, false, *values.GetType())
		require.NoError(t, err)
		defer minExec.Free()
		require.NoError(t, minExec.GroupGrow(1))
		require.NoError(t, minExec.BulkFill(0, []*vector.Vector{values}))
		results, err := minExec.Flush()
		require.NoError(t, err)
		require.Len(t, results, 1)
		defer results[0].Free(proc.Mp())
		require.Equal(t, "B", string(results[0].GetBytesAt(0)))
	}

	tests := []struct {
		name   string
		inputs []*vector.Vector
	}{
		{name: "case", inputs: []*vector.Vector{condition, narrow, wide}},
		{name: "if", inputs: []*vector.Vector{condition, narrow, wide}},
		{name: "coalesce", inputs: []*vector.Vector{narrow, wide}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			inputTypes := make([]types.Type, len(test.inputs))
			for i := range test.inputs {
				inputTypes[i] = *test.inputs[i].GetType()
			}
			resolved := mustResolveFunction(t, proc.Ctx, test.name, inputTypes)
			values, err := RunFunctionDirectly(
				proc, resolved.GetEncodedOverloadID(), test.inputs, 2)
			require.NoError(t, err)
			defer values.Free(proc.Mp())
			assertBinaryMin(t, values)
		})
	}
}

func TestDerivedStringFunctionsPreserveSourceCollation(t *testing.T) {
	proc := testutil.NewProcess(t)
	general := types.T_varchar.ToType()
	binaryCollation := types.NewWithCharset(types.T_varchar, 32, 0, types.CharsetUTF8MB4Bin)
	integer := types.T_int64.ToType()

	tests := []struct {
		name       string
		inputs     []types.Type
		wantSource int
	}{
		{name: "left", inputs: []types.Type{binaryCollation, integer}, wantSource: 0},
		{name: "right", inputs: []types.Type{binaryCollation, integer}, wantSource: 0},
		{name: "substring", inputs: []types.Type{binaryCollation, integer}, wantSource: 0},
		{name: "replace", inputs: []types.Type{binaryCollation, general, general}, wantSource: 0},
		{name: "ltrim", inputs: []types.Type{binaryCollation}, wantSource: 0},
		{name: "rtrim", inputs: []types.Type{binaryCollation}, wantSource: 0},
		{name: "trim", inputs: []types.Type{general, general, binaryCollation}, wantSource: 2},
		{name: "elt", inputs: []types.Type{integer, binaryCollation, general}, wantSource: 1},
		{name: "make_set", inputs: []types.Type{integer, binaryCollation, general}, wantSource: 1},
		{name: "export_set", inputs: []types.Type{integer, binaryCollation, general}, wantSource: 1},
		{name: "quote", inputs: []types.Type{binaryCollation}, wantSource: 0},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := mustResolveFunction(t, proc.Ctx, test.name, test.inputs)
			require.Equal(t, test.inputs[test.wantSource].Charset, result.GetReturnType().Charset)
		})
	}
}

func TestMinConvertUsingAndSubstringUseDerivedCollation(t *testing.T) {
	proc := testutil.NewProcess(t)
	inputType := types.NewWithCharset(types.T_varchar, 10, 0, types.CharsetUTF8MB4Bin)
	input := vector.NewVec(inputType, proc.Mp())
	defer input.Free(proc.Mp())
	require.NoError(t, vector.AppendBytes(input, []byte("a"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(input, []byte("B"), false, proc.Mp()))

	assertMin := func(t *testing.T, values *vector.Vector, expected string) {
		minExec, err := aggexec.MakeAgg(proc.Mp(), aggexec.AggIdOfMin, false, *values.GetType())
		require.NoError(t, err)
		defer minExec.Free()
		require.NoError(t, minExec.GroupGrow(1))
		require.NoError(t, minExec.BulkFill(0, []*vector.Vector{values}))
		results, err := minExec.Flush()
		require.NoError(t, err)
		require.Len(t, results, 1)
		defer results[0].Free(proc.Mp())
		require.Equal(t, expected, string(results[0].GetBytesAt(0)))
	}

	for _, test := range []struct {
		name        string
		charset     uint8
		expectedMin string
	}{
		{name: "binary", charset: types.CharsetBinary, expectedMin: "B"},
		{name: "utf8mb4", charset: types.CharsetUTF8, expectedMin: "a"},
	} {
		t.Run("convert_"+test.name, func(t *testing.T) {
			charsetType := types.NewWithCharset(types.T_varchar, int32(len(test.name)), 0, test.charset)
			charset, err := vector.NewConstBytes(charsetType, []byte(test.name), 2, proc.Mp())
			require.NoError(t, err)
			defer charset.Free(proc.Mp())
			convert := mustResolveFunction(t, proc.Ctx, "convert", []types.Type{inputType, charsetType})
			converted, err := RunFunctionDirectly(
				proc, convert.GetEncodedOverloadID(), []*vector.Vector{input, charset}, 2)
			require.NoError(t, err)
			defer converted.Free(proc.Mp())
			require.Equal(t, test.charset, converted.GetType().Charset)
			assertMin(t, converted, test.expectedMin)
		})
	}

	t.Run("substring_utf8mb4_bin", func(t *testing.T) {
		position, err := vector.NewConstFixed(types.T_int64.ToType(), int64(1), 2, proc.Mp())
		require.NoError(t, err)
		defer position.Free(proc.Mp())
		substring := mustResolveFunction(t, proc.Ctx, "substring", []types.Type{inputType, types.T_int64.ToType()})
		values, err := RunFunctionDirectly(
			proc, substring.GetEncodedOverloadID(), []*vector.Vector{input, position}, 2)
		require.NoError(t, err)
		defer values.Free(proc.Mp())
		require.Equal(t, types.CharsetUTF8MB4Bin, values.GetType().Charset)
		assertMin(t, values, "B")
	})
}

func TestMinConcatUsesPropagatedBinaryCollation(t *testing.T) {
	proc := testutil.NewProcess(t)
	inputType := types.NewWithCharset(types.T_varchar, 10, 0, types.CharsetUTF8MB4Bin)
	input := vector.NewVec(inputType, proc.Mp())
	defer input.Free(proc.Mp())
	require.NoError(t, vector.AppendBytes(input, []byte("a"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(input, []byte("B"), false, proc.Mp()))

	concat := mustResolveFunction(t, proc.Ctx, "concat", []types.Type{inputType, inputType})
	concatenated, err := RunFunctionDirectly(
		proc, concat.GetEncodedOverloadID(), []*vector.Vector{input, input}, 2)
	require.NoError(t, err)
	defer concatenated.Free(proc.Mp())
	require.Equal(t, types.CharsetUTF8MB4Bin, concatenated.GetType().Charset)

	minExec, err := aggexec.MakeAgg(
		proc.Mp(), aggexec.AggIdOfMin, false, *concatenated.GetType())
	require.NoError(t, err)
	defer minExec.Free()
	require.NoError(t, minExec.GroupGrow(1))
	require.NoError(t, minExec.BulkFill(0, []*vector.Vector{concatenated}))

	results, err := minExec.Flush()
	require.NoError(t, err)
	require.Len(t, results, 1)
	defer results[0].Free(proc.Mp())
	require.Equal(t, "BB", string(results[0].GetBytesAt(0)))
}

func TestMakeTimeStringArgumentTargets(t *testing.T) {
	proc := testutil.NewProcess(t)
	defaultFloat := types.T_float64.ToType()
	defaultFloat.Scale = -1
	scaledFloat := types.T_float64.ToTypeWithScale(1)

	tests := []struct {
		name         string
		inputs       []types.Type
		overloadArgs []types.T
		returnType   types.Type
	}{
		{
			name: "varchar hour and minute with double second",
			inputs: []types.Type{
				types.T_varchar.ToType(), types.T_varchar.ToType(), defaultFloat,
			},
			overloadArgs: []types.T{types.T_varchar, types.T_varchar, types.T_float64},
			returnType:   types.T_time.ToTypeWithScale(6),
		},
		{
			name: "all varchar",
			inputs: []types.Type{
				types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(),
			},
			overloadArgs: []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			returnType:   types.T_time.ToTypeWithScale(6),
		},
		{
			name: "only hour is varchar",
			inputs: []types.Type{
				types.T_varchar.ToType(), scaledFloat, scaledFloat,
			},
			overloadArgs: []types.T{types.T_varchar, types.T_float64, types.T_float64},
			returnType:   types.T_time.ToTypeWithScale(6),
		},
		{
			name: "only minute is varchar",
			inputs: []types.Type{
				scaledFloat, types.T_varchar.ToType(), scaledFloat,
			},
			overloadArgs: []types.T{types.T_float64, types.T_varchar, types.T_float64},
			returnType:   types.T_time.ToTypeWithScale(6),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := mustResolveFunction(t, proc.Ctx, "maketime", test.inputs)
			requireLegacyMakeTimeSignature(t, test.overloadArgs)
			require.True(t, result.needCast)
			targets := []types.Type{types.T_int64.ToType(), types.T_int64.ToType(), test.inputs[2]}
			if targets[2].Oid == types.T_varchar {
				targets[2].Scale = -1
			}
			require.Equal(t, targets, result.targetTypes)
			require.Equal(t, test.returnType, result.retType)

			selected, err := GetFunctionById(proc.Ctx, result.GetEncodedOverloadID())
			require.NoError(t, err)
			require.Equal(t, []types.T{types.T_int64, types.T_int64, targets[2].Oid}, selected.args)
		})
	}
}

func TestMakeTimeBinaryArgumentsUseNumericOverloads(t *testing.T) {
	proc := testutil.NewProcess(t)
	binaryTypes := []types.T{types.T_binary, types.T_varbinary, types.T_blob}

	for _, binaryType := range binaryTypes {
		for position := range 3 {
			inputs := []types.Type{
				types.T_int64.ToType(),
				types.T_int64.ToType(),
				types.T_int64.ToType(),
			}
			inputs[position] = binaryType.ToType()

			result := mustResolveFunction(t, proc.Ctx, "maketime", inputs)
			require.True(t, result.needCast)
			if position == 2 {
				// Seconds are not an integer parameter. Binary strings may
				// contain fractions and require the floating numeric path.
				require.Equal(t, types.T_float64, result.targetTypes[position].Oid)
				require.Equal(t, int32(-1), result.targetTypes[position].Scale)
				require.Equal(t, types.T_time.ToTypeWithScale(6), result.retType)
			} else {
				require.Equal(t, types.T_int64, result.targetTypes[position].Oid)
			}
		}
	}
}

func TestGetFunctionByNameAESDecryptReturnsBlob(t *testing.T) {
	proc := testutil.NewProcess(t)
	tests := []struct {
		name string
		args []types.Type
	}{
		{
			name: "blob input",
			args: []types.Type{types.T_blob.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "varchar input",
			args: []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "char input",
			args: []types.Type{types.T_char.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "text input",
			args: []types.Type{types.T_text.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "blob input with iv",
			args: []types.Type{types.T_blob.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "varchar input with iv",
			args: []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "char input with iv",
			args: []types.Type{types.T_char.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "text input with iv",
			args: []types.Type{types.T_text.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			get := mustResolveFunction(t, proc.Ctx, "aes_decrypt", tc.args)
			require.Equal(t, int32(AES_DECRYPT), get.fid)
			require.Equal(t, types.T_blob.ToType(), get.retType)
		})
	}
}

func TestGetFunctionIsWinfunByName(t *testing.T) {
	assert.Equal(t, true, GetFunctionIsWinFunByName("rank"))
	assert.Equal(t, false, GetFunctionIsWinFunByName("floor"))
}

func TestGetFunctionIgnoresWindowFrameByName(t *testing.T) {
	assert.True(t, GetFunctionIgnoresWindowFrameByName("lag"))
	assert.True(t, GetFunctionIgnoresWindowFrameByName("lead"))
	assert.False(t, GetFunctionIgnoresWindowFrameByName("first_value"))
	assert.False(t, GetFunctionIgnoresWindowFrameByName("last_value"))
	assert.False(t, GetFunctionIgnoresWindowFrameByName("nth_value"))
	assert.False(t, GetFunctionIgnoresWindowFrameByName("not_a_function"))
}

func TestGetFunctionIsVolatileOrRealTimeRelatedByName(t *testing.T) {
	assert.True(t, GetFunctionIsVolatileOrRealTimeRelatedByName("rand"))
	assert.True(t, GetFunctionIsVolatileOrRealTimeRelatedByName("uuid"))
	assert.True(t, GetFunctionIsVolatileOrRealTimeRelatedByName("now"))
	assert.True(t, GetFunctionIsVolatileOrRealTimeRelatedByName("current_timestamp"))
	assert.True(t, GetFunctionIsVolatileOrRealTimeRelatedByName("current_role_id"))
	assert.False(t, GetFunctionIsVolatileOrRealTimeRelatedByName("abs"))
	assert.False(t, GetFunctionIsVolatileOrRealTimeRelatedByName("bit_count"))
	for _, name := range []string{
		"inet_aton", "inet_ntoa", "inet6_aton", "inet6_ntoa",
		"is_ipv4", "is_ipv6", "is_ipv4_compat", "is_ipv4_mapped",
	} {
		assert.False(t, GetFunctionIsVolatileOrRealTimeRelatedByName(name), name)
	}
	assert.False(t, GetFunctionIsVolatileOrRealTimeRelatedByName("unknown_function"))
}

func TestGetFunctionValueUnstableByID(t *testing.T) {
	// This is an independent semantic inventory, including every overload of
	// the audited families. Production reads each registration's own metadata.
	stable := map[int32]bool{
		CONVERT: true, DATEDIFF: true, UNIX_TIMESTAMP: true,
		EXTRACTVALUE: true, UPDATEXML: true, UNCOMPRESS: true, UNCOMPRESSED_LENGTH: true,
		AES_ENCRYPT: true, AES_DECRYPT: true, CAST_ASSIGN: true, CAST_IGNORE: true,
		CAST:                true, // TemporalCastIntegerOverload reads a statement-stable session mode.
		CAST_INDEX_TO_VALUE: true, CAST_VALUE_TO_INDEX: true, CAST_INDEX_VALUE_TO_INDEX: true, ENUM_DISPLAY_TO_INDEX: true,
		CAST_INDEX_TO_SET_VALUE: true, CAST_SET_VALUE_TO_INDEX: true, CAST_SET_INDEX_VALUE_TO_INDEX: true,
		CAST_GEOMETRY_TO_SUBTYPE: true, CAST_JSON_TO_ARRAY: true, CAST_NANO_TO_TIMESTAMP: true,
		INTERNAL_CHAR_LENGTH: true, INTERNAL_CHAR_SIZE: true, INTERNAL_TABLE_COLLATION: true,
		INTERNAL_COLUMN_CHARACTER_SET: true, INTERNAL_DATETIME_SCALE: true,
		INTERNAL_NUMERIC_PRECISION: true, INTERNAL_NUMERIC_SCALE: true,
		MO_INDEX_SUB_PART:   true,
		MO_SHOW_VISIBLE_BIN: true, MO_SHOW_VISIBLE_BIN_ENUM: true, MO_SHOW_COL_UNIQUE: true,
		MO_LOG_DATE: true, MO_WIN_TRUNCATE: true, MO_WIN_DIVISOR: true, MO_EXPLAIN_PHY: true,
		DATABASE: true, USER: true, FOUND_ROWS: true, ROW_COUNT: true, LAST_INSERT_ID: true, LAST_QUERY_ID: true,
		CHECK_CONSTRAINT_ASSERT: true, NOT_NULL_ASSERT: true, LOAD_FK_IGNORE_CHECK: true, FK_IGNORE_CHECK: true,
		// Admission entries mirror cast_assign/cast_ignore: volatile so
		// sql_mode resolves at execution, execution-stable within one
		// statement.
		UNSIGNED_DECIMAL_ADMISSION: true, UNSIGNED_DECIMAL_ADMISSION_STRICT: true,
		UNSIGNED_DECIMAL_ADMISSION_IGNORE: true,
		STATEMENT_DIGEST_TEXT:             true,
		STATEMENT_DIGEST:                  true,
	}
	annotated := 0
	for _, fn := range allSupportedFunctions {
		// Actual slice positions, not legacy overloadId labels, form wire IDs.
		for index, ov := range fn.Overloads {
			id := EncodeOverloadID(int32(fn.functionId), int32(index))
			if fn.functionId == CAST && index == 13 {
				// Slot 13 is unregistered on main.
				_, known := GetFunctionValueUnstableByID(id)
				require.False(t, known, "reserved CAST overload %d must not dispatch", index)
				continue
			}
			// Temporal bound helpers are statement-stable real-time scalars, not
			// legacy volatile/no-fold functions. Their own scalar policy is tested
			// independently in TestZoneMapTemporalHelperScalarPolicy.
			temporalScalar := fn.functionId == TEMPORAL_DATETIME_BOUND || fn.functionId == TEMPORAL_TIMESTAMP_BOUND
			wantStable := temporalScalar || stable[int32(fn.functionId)] && ov.IsVolatile()
			require.Equal(t, wantStable, ov.executionStable, "function %d overload %d", fn.functionId, index)
			unstable, known := GetFunctionValueUnstableByID(id)
			require.True(t, known)
			require.Equal(t, ov.IsVolatile() && !wantStable, unstable, "function %d overload %d", fn.functionId, index)
			if wantStable && ov.IsVolatile() {
				annotated++
				require.True(t, ov.CannotFold(), "legacy execution restrictions must remain intact")
				require.False(t, IsConstant(&plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{Obj: id}}}}, true))
			}
		}
	}
	// Includes all generated AES overloads, not just the first resolved form.
	require.Greater(t, annotated, len(stable))
	t.Logf("checked %d legacy no-fold, execution-stable overloads", annotated)
	for _, id := range []int64{-1, EncodeOverloadID(int32(len(allSupportedFunctions)), 0), EncodeOverloadID(CAST_ASSIGN, 99)} {
		_, known := GetFunctionValueUnstableByID(id)
		require.False(t, known)
	}
}

func TestProducesNoNullUsesFunctionContract(t *testing.T) {
	require.True(t, ProducesNoNull(EncodeOverloadID(ISNULL, 0)))
	for _, fid := range []int32{COUNT, STARCOUNT, BIT_AND, BIT_OR, BIT_XOR} {
		require.True(t, ProducesNoNull(EncodeOverloadID(fid, 0)),
			"aggregate %d has a non-NULL neutral result", fid)
		require.True(t, HasExecutableCTASTypeDefault(EncodeOverloadID(fid, 0)),
			"aggregate %d can use its SQL type default after CTAS", fid)
	}
	for _, fid := range []int32{HLL_ADD_AGG, HLL_MERGE_AGG} {
		require.True(t, ProducesNoNull(EncodeOverloadID(fid, 0)),
			"aggregate %d always produces an encoded HLL sketch", fid)
		require.False(t, HasExecutableCTASTypeDefault(EncodeOverloadID(fid, 0)),
			"aggregate %d cannot use an empty byte string as an HLL sketch", fid)
	}
	for _, fid := range []int32{JSON_EXTRACT, JSON_EXTRACT_STRING, JSON_EXTRACT_FLOAT64} {
		require.False(t, ProducesNoNull(EncodeOverloadID(fid, 0)),
			"STRICT only describes NULL-input propagation; JSON extractors can still return SQL NULL")
	}
	require.False(t, ProducesNoNull(-1))
	require.False(t, HasExecutableCTASTypeDefault(-1))
}

func TestFunctionLookupRejectsInvalidOverload(t *testing.T) {
	invalid := EncodeOverloadID(BIN, 99)

	_, err := GetFunctionById(context.Background(), invalid)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))

	_, exists := GetFunctionByIdWithoutError(invalid)
	require.False(t, exists)

	zonemappable, err := GetFunctionIsZonemappableById(context.Background(), invalid)
	require.Error(t, err)
	require.False(t, zonemappable)
	require.False(t, GetFunctionIsWinOrderFunById(invalid))
}

func TestDeduceNotNullableKeepsNullSynthesizingFunctionsNullable(t *testing.T) {
	notNull := &plan.Expr{Typ: plan.Type{NotNullable: true}}

	powerArgs := []*plan.Expr{notNull, notNull}
	require.True(t, DeduceNotNullable(EncodeOverloadID(POW, 0), powerArgs))
	require.False(t, DeduceNotNullable(EncodeOverloadID(POW, 1), powerArgs))

	for _, tt := range []struct {
		name     string
		fid      int32
		argCount int
	}{
		{name: "no default database", fid: DATABASE, argCount: 0},
		{name: "division by zero", fid: DIV, argCount: 2},
		{name: "integer division by zero", fid: INTEGER_DIV, argCount: 2},
		{name: "modulo by zero", fid: MOD, argCount: 2},
		{name: "exponential overflow", fid: EXP, argCount: 1},
		{name: "cotangent zero", fid: COT, argCount: 1},
		{name: "inverse hyperbolic cosine domain", fid: ACOSH, argCount: 1},
		{name: "inverse hyperbolic tangent domain", fid: ATANH, argCount: 1},
		{name: "missing JSON path", fid: JSON_EXTRACT, argCount: 2},
		{name: "JSON string extractor", fid: JSON_EXTRACT_STRING, argCount: 2},
		{name: "JSON float64 extractor", fid: JSON_EXTRACT_FLOAT64, argCount: 2},
		{name: "regexp without a match", fid: REGEXP_SUBSTR, argCount: 2},
		{name: "invalid IPv6 address", fid: INET6_ATON, argCount: 1},
		{name: "invalid IPv4 address", fid: INET_ATON, argCount: 1},
		{name: "invalid binary IP length", fid: INET6_NTOA, argCount: 1},
		{name: "out of range elt index", fid: ELT, argCount: 3},
		{name: "invalid hex input", fid: UNHEX, argCount: 1},
		{name: "invalid conversion base", fid: CONV, argCount: 3},
		{name: "invalid SHA2 variant", fid: SHA2, argCount: 2},
		{name: "AES encryption failure", fid: AES_ENCRYPT, argCount: 2},
		{name: "AES decryption failure", fid: AES_DECRYPT, argCount: 2},
		{name: "compression failure", fid: COMPRESS, argCount: 1},
		{name: "decompression failure", fid: UNCOMPRESS, argCount: 1},
		{name: "invalid day of year", fid: MAKEDATE, argCount: 2},
		{name: "date format can reject a date", fid: DATE_FORMAT, argCount: 2},
		{name: "time format can reject a time", fid: TIME_FORMAT, argCount: 2},
		{name: "invalid interval string", fid: TO_INTERVAL, argCount: 2},
		{name: "ST_Intersects with a valid empty geometry", fid: ST_INTERSECTS, argCount: 2},
		{name: "ST_Disjoint with a valid empty geometry", fid: ST_DISJOINT, argCount: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			args := make([]*plan.Expr, tt.argCount)
			for i := range args {
				args[i] = notNull
			}
			require.False(t, DeduceNotNullable(EncodeOverloadID(tt.fid, 0), args))
		})
	}
	for _, source := range []types.T{types.T_char, types.T_varchar, types.T_text, types.T_binary, types.T_varbinary, types.T_blob} {
		t.Run("datetime cast/"+source.String(), func(t *testing.T) {
			args := []*plan.Expr{
				{Typ: plan.Type{Id: int32(source), NotNullable: true}},
				{Typ: plan.Type{Id: int32(types.T_datetime), NotNullable: true}},
			}
			for _, overload := range []int32{0, 1} {
				require.False(t, DeduceNotNullable(EncodeOverloadID(CAST, overload), args))
			}
			for _, overload := range []int32{2, 3} {
				require.True(t, DeduceNotNullable(EncodeOverloadID(CAST, overload), args))
			}
		})
	}
	for _, overload := range []int32{3, 4} {
		require.False(t, DeduceNotNullable(EncodeOverloadID(DATE, overload), []*plan.Expr{notNull}))
	}
	// Typed and numeric conversion guarantees are unchanged.
	for _, source := range []types.T{types.T_datetime, types.T_date, types.T_int64} {
		args := []*plan.Expr{
			{Typ: plan.Type{Id: int32(source), NotNullable: true}},
			{Typ: plan.Type{Id: int32(types.T_datetime), NotNullable: true}},
		}
		for _, overload := range []int32{0, 1} {
			require.True(t, DeduceNotNullable(EncodeOverloadID(CAST, overload), args))
		}
	}
	require.True(t, DeduceNotNullable(EncodeOverloadID(DATE, 1), []*plan.Expr{notNull}))
}

func TestTypedDateConversionNullability(t *testing.T) {
	for _, sourceType := range []types.T{types.T_date, types.T_datetime} {
		source := &plan.Expr{Typ: plan.Type{Id: int32(sourceType), NotNullable: true}}
		target := &plan.Expr{Typ: plan.Type{Id: int32(types.T_date), NotNullable: true}}
		dateOverload := int32(0)
		if sourceType == types.T_datetime {
			dateOverload = 2
		}
		require.False(t, DeduceNotNullable(EncodeOverloadID(DATE, dateOverload), []*plan.Expr{source}))
		require.False(t, DeduceNotNullable(EncodeOverloadID(CAST, 1), []*plan.Expr{source, target}))
		require.True(t, DeduceNotNullable(EncodeOverloadID(CAST, 0), []*plan.Expr{source, target}))
		require.True(t, DeduceNotNullable(EncodeOverloadID(CAST, 3), []*plan.Expr{source, target}))
	}
	dateSource := &plan.Expr{Typ: plan.Type{Id: int32(types.T_date), NotNullable: true}}
	datetimeTarget := &plan.Expr{Typ: plan.Type{Id: int32(types.T_datetime), NotNullable: true}}
	require.True(t, DeduceNotNullable(EncodeOverloadID(CAST, 1), []*plan.Expr{dateSource, datetimeTarget}))
	dateSource.Typ.NotNullable = false
	require.False(t, DeduceNotNullable(EncodeOverloadID(CAST, 1), []*plan.Expr{dateSource, datetimeTarget}))
}

// TIME() string overloads synthesize NULL with a truncation warning for
// invalid input even when the argument column is NOT NULL, so binding must
// not promise a NOT NULL result for them. Typed and numeric overloads fail
// the statement instead and keep their NOT NULL inference.
func TestTimeStringConversionNullability(t *testing.T) {
	for _, tt := range []struct {
		name string
		typ  types.T
		oid  int32
	}{
		{"varchar", types.T_varchar, 5},
		{"char", types.T_char, 6},
		{"text", types.T_text, 7},
		{"blob", types.T_blob, 8},
	} {
		t.Run("string/"+tt.name, func(t *testing.T) {
			op, err := GetFunctionById(t.Context(), EncodeOverloadID(TIME, tt.oid))
			require.NoError(t, err)
			require.Len(t, op.args, 1)
			require.Equal(t, tt.typ, op.args[0])
			args := []*plan.Expr{{Typ: plan.Type{Id: int32(tt.typ), NotNullable: true}}}
			require.False(t, DeduceNotNullable(EncodeOverloadID(TIME, tt.oid), args), "overload %d must stay nullable", tt.oid)
		})
	}
	for _, tt := range []struct {
		name string
		typ  types.T
		oid  int32
	}{
		{"time", types.T_time, 0},
		{"date", types.T_date, 1},
		{"datetime", types.T_datetime, 2},
		{"int64", types.T_int64, 3},
		{"decimal128", types.T_decimal128, 4},
	} {
		t.Run("typed/"+tt.name, func(t *testing.T) {
			op, err := GetFunctionById(t.Context(), EncodeOverloadID(TIME, tt.oid))
			require.NoError(t, err)
			require.Len(t, op.args, 1)
			require.Equal(t, tt.typ, op.args[0])
			args := []*plan.Expr{{Typ: plan.Type{Id: int32(tt.typ), NotNullable: true}}}
			require.True(t, DeduceNotNullable(EncodeOverloadID(TIME, tt.oid), args))
		})
	}
	// A nullable argument keeps the result nullable through the default rule.
	nullable := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}}
	require.False(t, DeduceNotNullable(EncodeOverloadID(TIME, 5), []*plan.Expr{nullable}))
}

func TestTemporalArithmeticOverflowNullability(t *testing.T) {
	notNull := &plan.Expr{Typ: plan.Type{NotNullable: true}}
	for _, tt := range []struct {
		name        string
		fid         int32
		first, last int32
	}{
		{"addtime", ADDTIME, 0, 5},
		{"addtime new", ADDTIME, 9, 11},
		{"subtime", SUBTIME, 0, 5},
		{"subtime new", SUBTIME, 11, 15},
		{"timediff", TIMEDIFF, 0, 8},
		{"date_add", DATE_ADD, 0, 15},
		{"date_sub", DATE_SUB, 0, 15},
		{"maketime", MAKETIME, 0, 38},
		{"timestampadd", TIMESTAMPADD, 0, 7},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for id := tt.first; id <= tt.last; id++ {
				op, err := GetFunctionById(t.Context(), EncodeOverloadID(tt.fid, id))
				require.NoError(t, err)
				args := make([]*plan.Expr, len(op.args))
				for i := range args {
					args[i] = notNull
				}
				require.False(t, DeduceNotNullable(EncodeOverloadID(tt.fid, id), args), "overload %d", id)
			}
		})
	}
	for _, tt := range []struct {
		fid int32
		ids []int32
	}{
		{ADDTIME, []int32{6, 7, 8}},
		{SUBTIME, []int32{6, 7, 8, 9, 10}},
	} {
		for _, id := range tt.ids {
			op, err := GetFunctionById(t.Context(), EncodeOverloadID(tt.fid, id))
			require.NoError(t, err)
			args := make([]*plan.Expr, len(op.args))
			for i := range args {
				args[i] = notNull
			}
			require.True(t, DeduceNotNullable(EncodeOverloadID(tt.fid, id), args), "legacy overload %d", id)
		}
	}
}

func TestTemporalExtractionNullability(t *testing.T) {
	// Enumerate registered overloads so text aliases and optional WEEK modes
	// cannot silently inherit a stronger guarantee than their executor.
	for _, fid := range []int32{EXTRACT, YEAR, MONTH, QUARTER, DAY, DAYOFMONTH,
		HOUR, MINUTE, SECOND, MICROSECOND, WEEK, WEEKOFYEAR, WEEKDAY, YEARWEEK,
		DAYOFWEEK, DAYOFYEAR, DAYNAME, MONTHNAME, FROM_DAYS, TO_DAYS, TO_SECONDS, DATEDIFF} {
		for _, op := range allSupportedFunctions[fid].Overloads {
			args := make([]*plan.Expr, len(op.args))
			for i, typ := range op.args {
				args[i] = &plan.Expr{Typ: plan.Type{Id: int32(typ), NotNullable: true}}
			}
			want := false
			switch fid {
			case EXTRACT:
				want = op.overloadId < 5 // persisted legacy executors
			case TO_DAYS, TO_SECONDS, DATEDIFF:
				want = op.overloadId == 0 // legacy typed executors
			case YEAR, MONTH, QUARTER, DAY, DAYOFMONTH, HOUR, MINUTE, SECOND, MICROSECOND:
				want = !op.args[0].IsMySQLString()
			}
			id := EncodeOverloadID(fid, int32(op.overloadId))
			require.Equal(t, want, DeduceNotNullable(id, args), "function %d overload %d", fid, op.overloadId)
			args[0].Typ.NotNullable = false
			require.False(t, DeduceNotNullable(id, args), "nullable input: function %d overload %d", fid, op.overloadId)
		}
	}
}

func TestOctNullability(t *testing.T) {
	for _, typ := range []types.T{types.T_char, types.T_varchar, types.T_text,
		types.T_binary, types.T_varbinary, types.T_blob, types.T_int64, types.T_float64, types.T_time, types.T_bit} {
		t.Run(typ.String(), func(t *testing.T) {
			fn := mustResolveFunction(t, t.Context(), "oct", []types.Type{typ.ToType()})
			arg := &plan.Expr{Typ: plan.Type{Id: int32(typ), NotNullable: true}}
			want := typ == types.T_int64 || typ == types.T_float64 || typ == types.T_time || typ == types.T_bit
			require.Equal(t, want, DeduceNotNullable(fn.GetEncodedOverloadID(), []*plan.Expr{arg}))
			arg.Typ.NotNullable = false
			require.False(t, DeduceNotNullable(fn.GetEncodedOverloadID(), []*plan.Expr{arg}))
		})
	}
	for id := int32(0); id < OctStringOverloadStart; id++ {
		op, err := GetFunctionById(t.Context(), EncodeOverloadID(OCT, id))
		require.NoError(t, err)
		arg := &plan.Expr{Typ: plan.Type{Id: int32(op.args[0]), NotNullable: true}}
		require.True(t, DeduceNotNullable(EncodeOverloadID(OCT, id), []*plan.Expr{arg}))
	}
}

func TestDeduceNotNullablePreservesArgumentDependentContracts(t *testing.T) {
	notNull := &plan.Expr{Typ: plan.Type{NotNullable: true}}
	nullable := &plan.Expr{Typ: plan.Type{NotNullable: false}}

	for _, tt := range []struct {
		name     string
		fid      int32
		argCount int
	}{
		{name: "equality", fid: EQUAL, argCount: 2},
		{name: "addition", fid: PLUS, argCount: 2},
		{name: "hyperbolic tangent", fid: TANH, argCount: 1},
		{name: "hyperbolic cosine", fid: COSH, argCount: 1},
		{name: "inverse hyperbolic sine", fid: ASINH, argCount: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			args := make([]*plan.Expr, tt.argCount)
			for i := range args {
				args[i] = notNull
			}
			require.True(t, DeduceNotNullable(EncodeOverloadID(tt.fid, 0), args))

			args[0] = nullable
			require.False(t, DeduceNotNullable(EncodeOverloadID(tt.fid, 0), args))
		})
	}
}

func TestDeduceNotNullableForJSONBooleanComparison(t *testing.T) {
	jsonNotNull := &plan.Expr{Typ: plan.Type{Id: int32(types.T_json), NotNullable: true}}
	booleanNotNull := &plan.Expr{Typ: plan.Type{Id: int32(types.T_bool), NotNullable: true}}
	for _, fid := range []int32{EQUAL, NOT_EQUAL} {
		require.False(t, DeduceNotNullable(
			EncodeOverloadID(fid, 0), []*plan.Expr{jsonNotNull, booleanNotNull}))
		require.False(t, DeduceNotNullable(
			EncodeOverloadID(fid, 0), []*plan.Expr{booleanNotNull, jsonNotNull}))
	}
	require.True(t, DeduceNotNullable(
		EncodeOverloadID(NULL_SAFE_EQUAL, 0), []*plan.Expr{jsonNotNull, booleanNotNull}))
}

func TestDeduceNotNullablePreservesExplicitContracts(t *testing.T) {
	notNull := &plan.Expr{Typ: plan.Type{NotNullable: true}}
	nullable := &plan.Expr{Typ: plan.Type{NotNullable: false}}

	require.True(t, DeduceNotNullable(EncodeOverloadID(CASE, 0), []*plan.Expr{notNull, notNull, notNull}))
	require.True(t, DeduceNotNullable(EncodeOverloadID(COALESCE, 0), []*plan.Expr{nullable, notNull}))
	require.True(t, DeduceNotNullable(EncodeOverloadID(ISNULL, 0), []*plan.Expr{nullable}))
}

func TestDeduceNotNullableForWindowFunctions(t *testing.T) {
	notNull := &plan.Expr{Typ: plan.Type{NotNullable: true}}
	nullable := &plan.Expr{Typ: plan.Type{NotNullable: false}}

	for _, tt := range []struct {
		name string
		fid  int32
		args []*plan.Expr
		want bool
	}{
		{name: "lag without default", fid: LAG, args: []*plan.Expr{notNull}},
		{name: "lag with offset only", fid: LAG, args: []*plan.Expr{notNull, notNull}},
		{name: "lag with non-null default", fid: LAG, args: []*plan.Expr{notNull, notNull, notNull}, want: true},
		{name: "lag with nullable default", fid: LAG, args: []*plan.Expr{notNull, notNull, nullable}},
		{name: "lead without default", fid: LEAD, args: []*plan.Expr{notNull}},
		{name: "lead with non-null default", fid: LEAD, args: []*plan.Expr{notNull, notNull, notNull}, want: true},
		{name: "first value can see empty frame", fid: FIRST_VALUE, args: []*plan.Expr{notNull}},
		{name: "last value can see empty frame", fid: LAST_VALUE, args: []*plan.Expr{notNull}},
		{name: "nth value can miss requested row", fid: NTH_VALUE, args: []*plan.Expr{notNull, notNull}},
		{name: "row number is non-null", fid: ROW_NUMBER, want: true},
		{name: "rank is non-null", fid: RANK, want: true},
		{name: "dense rank is non-null", fid: DENSE_RANK, want: true},
		{name: "percent rank is non-null", fid: PERCENT_RANK, want: true},
		{name: "ntile with non-null bucket count", fid: NTILE, args: []*plan.Expr{notNull}, want: true},
		{name: "ntile with nullable bucket count", fid: NTILE, args: []*plan.Expr{nullable}},
		{name: "cume dist is non-null", fid: CUME_DIST, want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, DeduceNotNullable(EncodeOverloadID(tt.fid, 0), tt.args))
		})
	}
}

func TestUserLevelLockBuiltinRegistration(t *testing.T) {
	cases := []struct {
		name string
		id   int
		args [][]types.T
		ret  types.Type
	}{
		{name: "get_lock", id: GET_LOCK, args: [][]types.T{
			{types.T_varchar, types.T_float64},
			{types.T_varchar, types.T_decimal64},
			{types.T_varchar, types.T_decimal128},
			{types.T_varchar, types.T_decimal256},
		}, ret: types.T_int64.ToType()},
		{name: "release_lock", id: RELEASE_LOCK, args: [][]types.T{{types.T_varchar}}, ret: types.T_int64.ToType()},
		{name: "is_free_lock", id: IS_FREE_LOCK, args: [][]types.T{{types.T_varchar}}, ret: types.T_int64.ToType()},
		{name: "is_used_lock", id: IS_USED_LOCK, args: [][]types.T{{types.T_varchar}}, ret: types.T_uint64.ToType()},
		{name: "release_all_locks", id: RELEASE_ALL_LOCKS, args: [][]types.T{{}}, ret: types.T_int64.ToType()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var fn *FuncNew
			for i := range supportedControlBuiltIns {
				if supportedControlBuiltIns[i].functionId == tc.id {
					fn = &supportedControlBuiltIns[i]
					break
				}
			}
			require.NotNil(t, fn)
			require.Equal(t, plan.Function_STRICT, fn.class)
			require.Equal(t, STANDARD_FUNCTION, fn.layout)
			require.Len(t, fn.Overloads, len(tc.args))

			for i, overload := range fn.Overloads {
				require.Equal(t, tc.args[i], overload.args)
				require.True(t, overload.volatile)
				require.True(t, overload.realTimeRelated)
				require.Equal(t, tc.ret, overload.retType(nil))
				require.NotNil(t, overload.testEval(t))
			}
		})
	}
}

func TestUncompressedLengthOverloadsAreVolatile(t *testing.T) {
	for i := range supportedStringBuiltIns {
		if supportedStringBuiltIns[i].functionId != UNCOMPRESSED_LENGTH {
			continue
		}
		require.Len(t, supportedStringBuiltIns[i].Overloads, 4)
		for _, overload := range supportedStringBuiltIns[i].Overloads {
			require.True(t, overload.volatile)
		}
		return
	}
	require.Fail(t, "UNCOMPRESSED_LENGTH registration not found")
}

func TestRunPositionCharFunctionDirectly(t *testing.T) {
	proc := testutil.NewProcess(t)
	inputs := []*vector.Vector{
		testutil.NewVector(2, types.T_char.ToType(), proc.Mp(), false, []string{"y", "a"}),
		testutil.NewVector(2, types.T_char.ToType(), proc.Mp(), false, []string{"xyz", "bbb"}),
	}
	startMp := proc.Mp().CurrNB()

	v, err := RunFunctionDirectly(proc, EncodeOverloadID(POSITION, 1), inputs, 2)
	require.NoError(t, err)
	require.Equal(t, types.T_int64, v.GetType().Oid)
	require.Equal(t, 2, v.Length())
	require.Equal(t, []int64{2, 0}, vector.MustFixedColNoTypeCheck[int64](v))

	v.Free(proc.Mp())
	proc.Free()
	require.Equal(t, startMp, proc.Mp().CurrNB())
}

func TestRunFunctionDirectly(t *testing.T) {
	// fold case.
	{
		proc := testutil.NewProcess(t)
		v0, err1 := vector.NewConstFixed(types.T_bool.ToType(), true, 10, proc.Mp())
		require.NoError(t, err1)
		v1, err2 := vector.NewConstFixed(types.T_bool.ToType(), true, 10, proc.Mp())
		require.NoError(t, err2)
		inputs := []*vector.Vector{v0, v1}
		startMp := proc.Mp().CurrNB()

		v, err := RunFunctionDirectly(proc, AndFunctionEncodedID, inputs, 10)
		require.NoError(t, err)

		require.Equal(t, 10, v.Length())
		wrapper := vector.GenerateFunctionFixedTypeParameter[bool](v)
		for i := 0; i < 10; i++ {
			value, null := wrapper.GetValue(uint64(i))
			require.Equal(t, false, null)
			require.Equal(t, true, value)
		}

		v.Free(proc.Mp())
		proc.Free()
		require.Equal(t, startMp, proc.Mp().CurrNB())
	}

	// non-fold case.
	{
		proc := testutil.NewProcess(t)
		inputs := []*vector.Vector{
			testutil.NewVector(2, types.T_bool.ToType(), proc.Mp(), false, []bool{true, true}),
			testutil.NewVector(2, types.T_bool.ToType(), proc.Mp(), false, []bool{true, true}),
		}
		startMp := proc.Mp().CurrNB()

		v, err := RunFunctionDirectly(proc, AndFunctionEncodedID, inputs, 2)
		require.NoError(t, err)

		require.Equal(t, 2, v.Length())
		wrapper := vector.GenerateFunctionFixedTypeParameter[bool](v)
		for i := 0; i < 2; i++ {
			value, null := wrapper.GetValue(uint64(i))
			require.Equal(t, false, null)
			require.Equal(t, true, value)
		}

		v.Free(proc.Mp())
		require.Equal(t, startMp, proc.Mp().CurrNB())
	}
}

func TestCastNanoToTimestamp(t *testing.T) {
	inputs := []string{
		"2021-04-13 08:00:00.000000099",
		"2021-04-13 08:00:00.000000101",
		"2021-04-13 08:00:00",
	}
	outputs := make([]int64, len(inputs))
	for i, in := range inputs {
		outputs[i] = convertStringToTimeUtcNano(in)
	}

	testCases := initCastNanoToTimestampTestCase(inputs, outputs)

	proc := testutil.NewProcess(t)
	for _, tc := range testCases {
		checkFunction(t, proc, CastNanoToTimestamp, tc.expect, tc.inputs...)
	}

}

func initCastNanoToTimestampTestCase(inputs []string, outputs []int64) []scalarCase {
	res := make([]scalarCase, len(inputs))
	for i := range inputs {
		res[i] = scalarCase{
			info: fmt.Sprintf("case %d", i),
			typ:  types.T_int64,
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(), []int64{outputs[i]}, nil),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{inputs[i]}, nil),
		}
	}
	return res
}

func convertStringToTimeUtcNano(str string) int64 {
	ts, _ := time.Parse("2006-01-02 15:04:05.999999999", str)
	return ts.UTC().UnixNano()
}

func TestZoneMapComparisonDomain(t *testing.T) {
	for _, fid := range []int32{EQUAL, NULL_SAFE_EQUAL, NOT_EQUAL, GREAT_THAN, GREAT_EQUAL, LESS_THAN, LESS_EQUAL, BETWEEN} {
		args := []*plan.Expr{{Typ: plan.Type{Id: int32(types.T_varchar)}}, {Typ: plan.Type{Id: int32(types.T_varchar)}}}
		id := EncodeOverloadID(fid, 0)
		require.True(t, CanUseZoneMapComparison(id, args))
		args[0].Typ.Id = int32(types.T_char)
		require.False(t, CanUseZoneMapComparison(id, args), "CHAR comparison domain %d", fid)
		args[0].Typ.Id = int32(types.T_varchar)
		args[1].Typ.Id = int32(types.T_char)
		require.True(t, CanUseZoneMapComparison(id, args), "VARCHAR domain with CHAR-declared rhs %d", fid)
		args[0] = &plan.Expr{Typ: plan.Type{Id: int32(types.T_char)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: ""}}}}
		require.True(t, CanUseZoneMapComparison(id, args), "literal uses canonical VARCHAR domain %d", fid)
		args[0].GetLit().Isnull = true
		require.False(t, CanUseZoneMapComparison(id, args), "unknown NULL domain %d", fid)
	}
	unicode := plan.Type{Id: int32(types.T_varchar), Charset: uint32(types.CharsetUTF8MB4UnicodeCI)}
	for _, fid := range []int32{EQUAL, NULL_SAFE_EQUAL, NOT_EQUAL, GREAT_THAN, GREAT_EQUAL, LESS_THAN, LESS_EQUAL, BETWEEN} {
		require.False(t, CanUseZoneMapComparison(
			EncodeOverloadID(fid, 0), []*plan.Expr{{Typ: unicode}, {Typ: plan.Type{Id: int32(types.T_varchar)}}}),
			"Unicode comparison must not use raw persisted metadata: %d", fid)
	}
	char := []*plan.Expr{{Typ: plan.Type{Id: int32(types.T_char)}}}
	for _, fid := range []int32{PREFIX_EQ, PREFIX_BETWEEN, AND, OR} {
		require.True(t, CanUseZoneMapComparison(EncodeOverloadID(fid, 0), char), "separate operator domain %d", fid)
	}
}

func TestZoneMapMembershipDomain(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(func() { require.Zero(t, proc.Mp().CurrNB()); proc.Free() })
	for _, oid := range []types.T{types.T_char, types.T_varchar} {
		t.Run(oid.String(), func(t *testing.T) {
			typ := plan.Type{Id: int32(oid), Width: 8}
			v := vector.NewVec(types.New(oid, 8, 0), proc.Mp())
			t.Cleanup(func() { v.Free(proc.Mp()) })
			require.NoError(t, vector.AppendBytes(v, []byte("MO "), false, proc.Mp()))
			data, err := v.MarshalBinary()
			require.NoError(t, err)
			// The SQL tuple declaration is preserved by constant folding. Its actual
			// item or encoded vector type determines PAD SPACE membership semantics.
			list := &plan.Expr{Typ: plan.Type{Id: int32(types.T_tuple)}, Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{{Typ: typ}}}}}
			vec := &plan.Expr{Typ: list.Typ, Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{Data: data}}}
			fold := &plan.Expr{Typ: list.Typ, Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{Data: data}}}
			for _, fid := range []int32{IN, NOT_IN} {
				require.Equal(t, oid != types.T_char, CanUseZoneMapComparison(EncodeOverloadID(fid, 0), []*plan.Expr{{Typ: typ}, list}))
				for _, rhs := range []*plan.Expr{vec, fold} {
					require.True(t, CanUseZoneMapComparison(EncodeOverloadID(fid, 0), []*plan.Expr{{Typ: typ}, rhs}), "encoded domain is validated at the actual decoder")
				}
				malformed := &plan.Expr{Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{Data: []byte{1, 2, 3}}}}
				require.True(t, CanUseZoneMapComparison(EncodeOverloadID(fid, 0), []*plan.Expr{{Typ: typ}, malformed}), "admission does not duplicate checked decoding")
			}
		})
	}
	unicode := plan.Type{Id: int32(types.T_varchar), Charset: uint32(types.CharsetUTF8MB4UnicodeCI)}
	unicodeItem := &plan.Expr{Typ: unicode}
	unicodeList := &plan.Expr{Typ: plan.Type{Id: int32(types.T_tuple)}, Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{unicodeItem}}}}
	require.False(t, CanUseZoneMapComparison(
		EncodeOverloadID(IN, 0), []*plan.Expr{{Typ: unicode}, unicodeList}),
		"Unicode membership must not use raw persisted metadata")
	require.False(t, CanUseZoneMapComparison(
		EncodeOverloadID(IN, 0), []*plan.Expr{{Typ: plan.Type{Id: int32(types.T_varchar)}}, unicodeList}),
		"Unicode list items must not use raw persisted metadata")
}

func TestIntegerComparisonDomainsAreSymmetricAndExact(t *testing.T) {
	signed := []types.T{types.T_int8, types.T_int16, types.T_int32, types.T_int64}
	unsigned := []types.T{types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64}
	expected := [][]types.T{
		{types.T_int16, types.T_int32, types.T_int64, types.T_decimal128},
		{types.T_int16, types.T_int32, types.T_int64, types.T_decimal128},
		{types.T_int32, types.T_int32, types.T_int64, types.T_decimal128},
		{types.T_int64, types.T_int64, types.T_int64, types.T_decimal128},
	}
	for i, signedOID := range signed {
		for j, unsignedOID := range unsigned {
			for _, pair := range [][2]types.T{{signedOID, unsignedOID}, {unsignedOID, signedOID}} {
				cast, left, right := comparisonTypeCastRule(pair[0].ToType(), pair[1].ToType())
				require.True(t, cast)
				require.Equal(t, expected[i][j], left.Oid)
				require.Equal(t, left, right)
				if left.Oid.IsDecimal() {
					require.Equal(t, int32(38), left.Width)
					require.Zero(t, left.Scale)
				}
				for _, op := range []string{"=", "!=", "<", ">", "<=", ">=", "<=>"} {
					mustResolveFunction(t, context.Background(), op, []types.Type{pair[0].ToType(), pair[1].ToType()})
				}
			}
		}
	}
	for _, family := range [][]types.T{signed, unsigned} {
		for i, l := range family {
			for j, r := range family {
				_, left, right := comparisonTypeCastRule(l.ToType(), r.ToType())
				require.Equal(t, family[max(i, j)], left.Oid)
				require.Equal(t, left, right)
			}
		}
	}
	// Arithmetic must keep the historical rule rather than borrow comparison widening.
	_, l, r := arithmeticTypeCastRule1(types.T_int16.ToType(), types.T_uint32.ToType())
	require.Equal(t, types.T_int32, l.Oid)
	require.Equal(t, l, r)
	for _, in := range [][]types.Type{{types.T_int16.ToType(), types.T_uint8.ToType(), types.T_uint16.ToType()}, {types.T_int8.ToType(), types.T_uint64.ToType(), types.T_int64.ToType()}} {
		mustResolveFunction(t, context.Background(), "between", in)
	}
}

func TestTemporalComparisonWidensSynthesizedDecimalDomain(t *testing.T) {
	for _, tc := range []struct {
		name  string
		left  types.Type
		right types.Type
		want  types.Type
	}{
		{
			name:  "bigint then time",
			left:  types.T_int64.ToType(),
			right: types.New(types.T_time, 0, 0),
			want:  types.New(types.T_decimal128, 19, 0),
		},
		{
			name:  "time then bigint",
			left:  types.New(types.T_time, 0, 0),
			right: types.T_int64.ToType(),
			want:  types.New(types.T_decimal128, 19, 0),
		},
		{
			name:  "bigint then fractional time",
			left:  types.T_int64.ToType(),
			right: types.New(types.T_time, 0, 6),
			want:  types.New(types.T_decimal128, 25, 6),
		},
		{
			name:  "uint64 then time",
			left:  types.T_uint64.ToType(),
			right: types.New(types.T_time, 0, 0),
			want:  types.New(types.T_decimal128, 20, 0),
		},
		{
			name:  "bit then time",
			left:  types.New(types.T_bit, 64, 0),
			right: types.New(types.T_time, 0, 0),
			want:  types.New(types.T_decimal128, 20, 0),
		},
		{
			name:  "bit then fractional time",
			left:  types.New(types.T_bit, 64, 0),
			right: types.New(types.T_time, 0, 6),
			want:  types.New(types.T_decimal128, 26, 6),
		},
		{
			name:  "bit then datetime",
			left:  types.New(types.T_bit, 64, 0),
			right: types.New(types.T_datetime, 0, 0),
			want:  types.New(types.T_decimal128, 20, 0),
		},
		{
			name:  "bit then fractional timestamp",
			left:  types.New(types.T_bit, 64, 0),
			right: types.New(types.T_timestamp, 0, 6),
			want:  types.New(types.T_decimal128, 26, 6),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, operands := range [][2]types.Type{{tc.left, tc.right}, {tc.right, tc.left}} {
				hasCast, left, right := comparisonTypeCastRule(operands[0], operands[1])
				require.True(t, hasCast)
				require.Equal(t, tc.want, left)
				require.Equal(t, tc.want, right)
			}
		})
	}
}

func TestCalendarNumericResultTypes(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []types.Type
		want types.T
	}{
		{"week", []types.Type{types.T_date.ToType()}, types.T_int32},
		{"week", []types.Type{types.T_datetime.ToType()}, types.T_int32},
		{"week", []types.Type{types.T_date.ToType(), types.T_int64.ToType()}, types.T_int32},
		{"week", []types.Type{types.T_datetime.ToType(), types.T_int64.ToType()}, types.T_int32},
		{"dayofyear", []types.Type{types.T_date.ToType()}, types.T_int32},
		{"weekofyear", []types.Type{types.T_date.ToType()}, types.T_int64},
	} {
		t.Run(fmt.Sprint(tc.name, tc.args), func(t *testing.T) {
			resolved := mustResolveFunction(t, context.Background(), tc.name, tc.args)
			require.Equal(t, tc.want.ToType(), resolved.retType)
		})
	}
}

func TestHistoricalTemporalNullabilityBinding(t *testing.T) {
	source := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar), NotNullable: true}}
	target := &plan.Expr{Typ: plan.Type{Id: int32(types.T_datetime), NotNullable: true}}
	historical := WithLegacyTemporalNullability(context.Background())
	for _, tc := range []struct {
		fid  int32
		oid  int32
		args []*plan.Expr
	}{
		{DATE, 3, []*plan.Expr{source}}, {DATE, 4, []*plan.Expr{source}},
		{CAST, 0, []*plan.Expr{source, target}}, {CAST, 1, []*plan.Expr{source, target}},
		// Pre-8dd releases also published NOT NULL TIME() string bindings;
		// historical dump re-binding must reproduce them exactly.
		{TIME, 5, []*plan.Expr{source}}, {TIME, 6, []*plan.Expr{source}},
		{TIME, 7, []*plan.Expr{source}}, {TIME, 8, []*plan.Expr{source}},
	} {
		id := EncodeOverloadID(tc.fid, tc.oid)
		require.False(t, DeduceNotNullable(id, tc.args))
		require.False(t, DeduceNotNullableForBinding(context.Background(), id, tc.args))
		require.True(t, DeduceNotNullableForBinding(historical, id, tc.args))
		source.Typ.NotNullable = false
		require.False(t, DeduceNotNullableForBinding(historical, id, tc.args))
		source.Typ.NotNullable = true
	}
	for _, ctx := range []context.Context{context.Background(), historical} {
		require.True(t, DeduceNotNullableForBinding(ctx, EncodeOverloadID(CAST, 3), []*plan.Expr{source, target}))
		require.False(t, DeduceNotNullableForBinding(ctx, EncodeOverloadID(DATE, 0), []*plan.Expr{{Typ: plan.Type{Id: int32(types.T_datetime), NotNullable: true}}}))
	}
}

func TestLegacyTimeNullabilityEraBinding(t *testing.T) {
	source := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar), NotNullable: true}}
	intermediate := WithLegacyTimeNullability(context.Background())
	pre8dd := WithLegacyTemporalNullability(context.Background())
	// The intermediate post-8dd era reconstructed the published TIME()
	// string binding metadata independently: TIME restores NOT NULL while
	// DATE conversions keep their current nullable inference.
	for _, oid := range []int32{5, 6, 7, 8} {
		id := EncodeOverloadID(TIME, oid)
		require.False(t, DeduceNotNullableForBinding(context.Background(), id, []*plan.Expr{source}))
		require.True(t, DeduceNotNullableForBinding(intermediate, id, []*plan.Expr{source}))
		require.True(t, DeduceNotNullableForBinding(pre8dd, id, []*plan.Expr{source}))
	}
	for _, tc := range []struct {
		fid  int32
		oid  int32
		args []*plan.Expr
	}{
		{DATE, 3, []*plan.Expr{source}}, {DATE, 4, []*plan.Expr{source}},
	} {
		id := EncodeOverloadID(tc.fid, tc.oid)
		require.False(t, DeduceNotNullableForBinding(context.Background(), id, tc.args))
		source.Typ.NotNullable = false
		require.False(t, DeduceNotNullableForBinding(intermediate, id, tc.args))
		source.Typ.NotNullable = true
		require.False(t, DeduceNotNullableForBinding(intermediate, id, tc.args))
		require.True(t, DeduceNotNullableForBinding(pre8dd, id, tc.args))
	}
}

func TestMixedBitSignedComparisonAndIfDomains(t *testing.T) {
	ctx := context.Background()
	history := WithLegacyMixedBitIntegerBinding(ctx)
	bit := types.New(types.T_bit, 64, 0)
	i64 := types.T_int64.ToType()
	i32 := types.T_int32.ToType()
	decimal := types.New(types.T_decimal128, 38, 0)
	for _, op := range []string{"=", "!=", "<", ">", "<=", ">=", "<=>"} {
		for _, signed := range []types.Type{types.T_int8.ToType(), types.T_int16.ToType(), i32, i64} {
			for _, args := range [][]types.Type{{bit, signed}, {signed, bit}} {
				modern := mustResolveFunction(t, ctx, op, args)
				legacy := mustResolveFunction(t, history, op, args)
				require.Equal(t, legacy.GetEncodedOverloadID(), modern.GetEncodedOverloadID())
				modernTypes, casts := modern.ShouldDoImplicitTypeCast()
				require.True(t, casts)
				require.Equal(t, []types.Type{decimal, decimal}, modernTypes)
				require.Contains(t, args, bit)
				oldDomain := i64
				if signed.Oid != types.T_int64 {
					oldDomain = types.T_uint64.ToType()
				}
				legacyTypes, casts := legacy.ShouldDoImplicitTypeCast()
				require.True(t, casts)
				require.Equal(t, []types.Type{oldDomain, oldDomain}, legacyTypes)
			}
		}
	}
	between := mustResolveFunction(t, ctx, "between", []types.Type{bit, i32, types.T_uint64.ToType()})
	betweenTypes, casts := between.ShouldDoImplicitTypeCast()
	require.True(t, casts)
	require.Equal(t, []types.Type{decimal, decimal, decimal}, betweenTypes)
	boolType := types.T_bool.ToType()
	for _, mode := range []context.Context{WithMySQLConditionalBooleanContracts(ctx, false), WithMySQLConditionalBooleanContracts(ctx, true)} {
		for _, args := range [][]types.Type{{boolType, bit, i64}, {boolType, i64, bit}} {
			modern := mustResolveFunction(t, mode, "iff", args)
			legacy := mustResolveFunction(t, WithLegacyMixedBitIntegerBinding(mode), "iff", args)
			require.Equal(t, legacy.GetEncodedOverloadID(), modern.GetEncodedOverloadID())
			require.Equal(t, types.New(types.T_decimal128, 21, 0), modern.GetReturnType())
			require.Equal(t, i64, legacy.GetReturnType())
		}
	}
	for _, control := range []struct {
		name string
		args []types.Type
	}{
		{"=", []types.Type{bit, bit}},
		{"=", []types.Type{bit, types.T_uint64.ToType()}},
		{"iff", []types.Type{boolType, bit, bit}},
		{"case", []types.Type{boolType, bit, i64}},
	} {
		require.Equal(t, mustResolveFunction(t, history, control.name, control.args), mustResolveFunction(t, ctx, control.name, control.args))
	}
}

func TestMixedBitSignedBetweenDomainlessBound(t *testing.T) {
	ctx := context.Background()
	bit := types.New(types.T_bit, 64, 0)
	signed := types.T_int64.ToType()
	untyped := types.T_any.ToType()
	exact := types.New(types.T_decimal128, 38, 0)

	for _, tc := range []struct {
		name string
		args []types.Type
	}{
		{"upper", []types.Type{signed, bit, untyped}},
		{"lower", []types.Type{signed, untyped, bit}},
		{"bit_value", []types.Type{bit, signed, untyped}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := append([]types.Type(nil), tc.args...)
			modern := mustResolveFunction(t, ctx, "between", tc.args)
			target, casts := modern.ShouldDoImplicitTypeCast()
			require.True(t, casts)
			require.Equal(t, []types.Type{exact, exact, exact}, target)
			speculative, ok := GetFunctionByNameWithoutError("between", tc.args)
			require.True(t, ok)
			require.Equal(t, modern, speculative)

			probed := false
			history := WithMixedBitIntegerBindingProbe(WithLegacyMixedBitIntegerBinding(ctx), &probed)
			require.Equal(t, original, mixedBitIntegerOperands(history, BETWEEN, tc.args))
			require.True(t, probed, "historical replay must discover domainless bounds before returning raw types")
			if tc.name != "bit_value" {
				legacy := mustResolveFunction(t, history, "between", tc.args)
				target, casts := legacy.ShouldDoImplicitTypeCast()
				require.True(t, casts)
				require.Len(t, target, 3)
				for _, typ := range target {
					require.Equal(t, signed.Oid, typ.Oid)
				}
				require.Equal(t, modern.GetEncodedOverloadID(), legacy.GetEncodedOverloadID())
			}
			require.Equal(t, original, tc.args, "lookup must not change the executable source types")
		})
	}
	for _, args := range [][]types.Type{
		{untyped, signed, bit},    // No domain for the value itself.
		{signed, signed, untyped}, // No BIT operand.
		{bit, untyped, untyped},   // No signed operand.
	} {
		require.Equal(t, args, mixedBitIntegerOperands(ctx, BETWEEN, args))
	}
	require.Equal(t, []types.Type{bit, untyped}, mixedBitIntegerOperands(ctx, EQUAL, []types.Type{bit, untyped}))
}

func TestCompactDateCastOverloadRegistration(t *testing.T) {
	ctx := t.Context()
	args := []types.Type{types.T_varchar.ToType(), types.T_date.ToType()}
	ordinary := mustResolveFunction(t, ctx, "cast", args)
	require.Equal(t, EncodeOverloadID(CAST, 0), ordinary.GetEncodedOverloadID())
	_, err := GetFunctionByNameWithOverload(ctx, "cast", args, 13)
	require.Error(t, err)
	_, err = GetFunctionById(ctx, EncodeOverloadID(CAST, 13))
	require.Error(t, err)

	_, err = GetFunctionByNameWithOverload(ctx, "cast", args, TextTimeCastOverload)
	require.Error(t, err)
	timeArgs := []types.Type{types.T_varchar.ToType(), types.T_time.ToType()}
	timeCast, err := GetFunctionByNameWithOverload(ctx, "cast", timeArgs, TextTimeCastOverload)
	require.NoError(t, err)
	require.Equal(t, EncodeOverloadID(CAST, 12), timeCast.GetEncodedOverloadID())
	_, err = GetFunctionById(ctx, timeCast.GetEncodedOverloadID())
	require.NoError(t, err)

	resolved, err := GetFunctionByNameWithOverload(ctx, "cast", args, CompactDateCastOverload)
	require.NoError(t, err)
	require.Equal(t, EncodeOverloadID(CAST, 14), resolved.GetEncodedOverloadID())
	_, err = GetFunctionById(ctx, resolved.GetEncodedOverloadID())
	require.NoError(t, err)
	for _, invalid := range [][]types.Type{
		{types.T_varchar.ToType(), types.T_datetime.ToType()},
		{types.T_decimal64.ToType(), types.T_date.ToType()},
	} {
		_, err = GetFunctionByNameWithOverload(ctx, "cast", invalid, CompactDateCastOverload)
		require.Error(t, err)
	}
}

func TestCompactDateCastNullability(t *testing.T) {
	id := EncodeOverloadID(CAST, CompactDateCastOverload)
	text := plan.Type{Id: int32(types.T_varchar), NotNullable: true}
	target := &plan.Expr{Typ: plan.Type{Id: int32(types.T_date), NotNullable: true}}
	for _, tc := range []struct {
		value   string
		notNull bool
	}{
		{"2026-01-02", true}, // DESCRIBE must preserve an ordinary literal's NOT NULL metadata.
		{"990101", true},
		{"010229", false},
		{"000000", false}, // NO_ZERO_DATE can turn a zero date into NULL.
		{"0000-00-00", false},
	} {
		lit := plan.NewLiteralExpr(text, &plan.Literal{Value: &plan.Literal_Sval{Sval: tc.value}})
		require.Equal(t, tc.notNull, DeduceNotNullable(id, []*plan.Expr{lit, target}), tc.value)
	}

	// NOT NULL text columns can contain invalid dates.
	col := &plan.Expr{Typ: text, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	require.False(t, DeduceNotNullable(id, []*plan.Expr{col, target}))
}

func TestCompactDateCastExecution(t *testing.T) {
	proc := testutil.NewProcess(t)
	src := NewFunctionTestInput(types.T_varchar.ToType(), []string{"990101", "010229", "19990101"}, nil)
	date := types.T_date.ToType()
	target := NewFunctionTestInput(date, []types.Date{}, nil)
	want := types.DateFromCalendar(1999, 1, 1)
	checkFunction(t, proc, newCompactDateCast,
		NewFunctionTestResult(date, false, []types.Date{want, 0, want}, []bool{false, true, false}), src, target)
	checkFunction(t, proc, NewCast,
		NewFunctionTestResult(date, false, []types.Date{0, 0, want}, []bool{true, true, false}), src, target)
}
