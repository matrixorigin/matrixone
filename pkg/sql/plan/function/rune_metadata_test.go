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
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type builtinFn = func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int) error

// runBuiltin runs fn over args, length rows, and returns the result vector,
// which the caller frees.
func runBuiltin(t *testing.T, proc *process.Process, fn builtinFn, retType types.Type, length int, args ...*vector.Vector) *vector.Vector {
	res := vector.NewFunctionResultWrapper(retType, proc.Mp())
	require.NoError(t, res.PreExtendAndReset(length))
	require.NoError(t, fn(args, res, proc, length))
	return res.GetResultVector()
}

func runeTestTypes() []types.Type {
	var out []types.Type
	for x := int32(1); x <= types.MaxRuneLen; x++ {
		for _, varchar := range []bool{false, true} {
			for _, charset := range []uint8{types.CharsetLegacy, types.CharsetUTF8MB4Bin, types.CharsetUTF8} {
				typ, _ := types.NewRuneType(x, varchar, charset)
				out = append(out, typ)
			}
		}
	}
	return out
}

// TestRuneColumnMetadata: every metadata function describes a RuneX column
// exactly as the CHAR(N) / VARCHAR(N) it stands for.
func TestRuneColumnMetadata(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, typ := range runeTestTypes() {
		t.Run(fmt.Sprintf("%s/%d", typ.DescString(), typ.Charset), func(t *testing.T) {
			strTyp := typ.RuneStringType()
			runeData, err := typ.Marshal()
			require.NoError(t, err)
			strData, err := strTyp.Marshal()
			require.NoError(t, err)
			atttyp := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
			defer atttyp.Free(proc.Mp())
			require.NoError(t, vector.AppendBytes(atttyp, runeData, false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(atttyp, strData, false, proc.Mp()))

			for _, fn := range []builtinFn{builtInInternalCharLength, builtInInternalCharSize,
				builtInInternalCharacterSet, builtInInternalNumericPrecision, builtInInternalNumericScale,
				builtInInternalDatetimeScale} {
				res := runBuiltin(t, proc, fn, types.T_int64.ToType(), 2, atttyp)
				require.Equal(t, res.IsNull(1), res.IsNull(0))
				require.Equal(t, vector.GetFixedAtNoTypeCheck[int64](res, 1), vector.GetFixedAtNoTypeCheck[int64](res, 0))
				res.Free(proc.Mp())
			}
			for _, mode := range []uint8{typNormal, typWithLen} {
				modeVec, err := vector.NewConstFixed(types.T_uint8.ToType(), mode, 2, proc.Mp())
				require.NoError(t, err)
				res := runBuiltin(t, proc, builtInMoShowVisibleBin, types.T_varchar.ToType(), 2, atttyp, modeVec)
				require.Equal(t, res.GetStringAt(1), res.GetStringAt(0), "mode %d", mode)
				res.Free(proc.Mp())
				modeVec.Free(proc.Mp())
			}
		})
	}
	require.Zero(t, proc.Mp().CurrNB())
}

// TestRuneSerial: serial packs a RuneX value as the text of the CHAR /
// VARCHAR it stands for, and serial_extract unpacks it back into the RuneX.
func TestRuneSerial(t *testing.T) {
	proc := testutil.NewProcess(t)
	texts := []string{"a", "", "", "中é", " b"}
	nullRows := []bool{false, false, true, false, false}
	for _, typ := range runeTestTypes() {
		if typ.Width < 2 {
			continue
		}
		t.Run(typ.DescString(), func(t *testing.T) {
			appendText, err := vector.TextAppender(typ, types.TextParseOptions{Loc: time.UTC})
			require.NoError(t, err)
			runes := vector.NewVec(typ, proc.Mp())
			defer runes.Free(proc.Mp())
			strs := vector.NewVec(typ.RuneStringType(), proc.Mp())
			defer strs.Free(proc.Mp())
			for i, s := range texts {
				if nullRows[i] {
					require.NoError(t, vector.AppendAny(runes, nil, true, proc.Mp()))
					require.NoError(t, vector.AppendBytes(strs, nil, true, proc.Mp()))
					continue
				}
				require.NoError(t, appendText(runes, s, proc.Mp()))
				require.NoError(t, vector.AppendBytes(strs, []byte(s), false, proc.Mp()))
			}
			n := len(texts)

			// serial(): per-row pack function
			for _, physical := range []bool{false, true} {
				runePack, err := getPackFunWithPhysical(runes, physical)
				require.NoError(t, err)
				strPack, err := getPackFunWithPhysical(strs, physical)
				require.NoError(t, err)
				for i := 0; i < n; i++ {
					if nullRows[i] {
						continue
					}
					got, want := types.NewPacker(), types.NewPacker()
					runePack(runes, i, got)
					strPack(strs, i, want)
					require.Equal(t, want.Bytes(), got.Bytes())
					got.Close()
					want.Close()
				}
			}

			// the batch serializers, NULL as a marker or as a skipped row
			for _, isFull := range []bool{true, false} {
				got, want := types.NewPackerArray(n), types.NewPackerArray(n)
				var gotNulls, wantNulls nulls.Nulls
				gotNulls.Init(proc.Mp())
				wantNulls.Init(proc.Mp())
				SerialHelper(runes, &gotNulls, got, isFull)
				PhysicalSerialHelper(strs, &wantNulls, want, isFull)
				for i := uint64(0); i < uint64(n); i++ {
					require.Equal(t, wantNulls.Contains(i), gotNulls.Contains(i))
					require.Equal(t, !isFull && nullRows[i], gotNulls.Contains(i))
				}
				gotNulls.Free()
				wantNulls.Free()
				for i := range got {
					require.Equal(t, want[i].Bytes(), got[i].Bytes(), "row %d", i)
					got[i].Close()
					want[i].Close()
				}
			}

			// serial_extract back into the RuneX, constant and per-row index
			packed := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
			defer packed.Free(proc.Mp())
			ps := types.NewPackerArray(n)
			SerialHelper(runes, nil, ps, true)
			for i := range ps {
				require.NoError(t, vector.AppendBytes(packed, ps[i].Bytes(), false, proc.Mp()))
				ps[i].Close()
			}
			target := vector.NewConstNull(typ, n, proc.Mp())
			defer target.Free(proc.Mp())
			for _, constIdx := range []bool{true, false} {
				var idx *vector.Vector
				if constIdx {
					idx, err = vector.NewConstFixed(types.T_int64.ToType(), int64(0), n, proc.Mp())
					require.NoError(t, err)
				} else {
					idx = vector.NewVec(types.T_int64.ToType(), proc.Mp())
					for i := 0; i < n; i++ {
						require.NoError(t, vector.AppendFixed(idx, int64(0), false, proc.Mp()))
					}
				}
				res := runBuiltin(t, proc, builtInSerialExtract, typ, n, packed, idx, target)
				for i := 0; i < n; i++ {
					require.Equal(t, nullRows[i], res.IsNull(uint64(i)))
					if !nullRows[i] {
						require.Equal(t, runes.GetRawBytesAt(i), res.GetRawBytesAt(i), "row %d", i)
					}
				}
				res.Free(proc.Mp())
				idx.Free(proc.Mp())
			}
		})
	}
	require.Zero(t, proc.Mp().CurrNB())
}

// TestTakesRuneAs: the comparisons compare RuneX, the native kernels take it
// as it is, every other function as its string.
func TestTakesRuneAs(t *testing.T) {
	for name, want := range map[string]RuneUse{
		"=": RuneCompared, "<=>": RuneCompared, "in": RuneCompared, "between": RuneCompared, "in_range": RuneCompared,
		"max": RuneNative, "any_value": RuneNative, "count": RuneNative, "serial": RuneNative, "isnull": RuneNative, "grouping": RuneNative,
		"concat": RuneAsString, "left": RuneAsString, "approx_count_distinct": RuneAsString, "no_such_function": RuneAsString,
	} {
		require.Equal(t, want, TakesRuneAs(name), name)
	}
}

// TestRuneSerialSizeBound: a RuneX component is bounded as the CHAR /
// VARCHAR text it is packed as.
func TestRuneSerialSizeBound(t *testing.T) {
	proc := testutil.NewProcess(t)
	for x := 1; x <= types.MaxRuneLen; x++ {
		for _, varchar := range []bool{false, true} {
			rt, ok := types.NewRuneType(int32(x), varchar, types.CharsetUTF8)
			require.True(t, ok)
			got, ok := SerialEncodedTypeSizeBound(rt)
			require.True(t, ok)
			want, ok := SerialEncodedTypeSizeBound(rt.RuneStringType())
			require.True(t, ok)
			require.Equal(t, want, got)
			require.True(t, SerialTypeSupported(rt.Oid))

			vec := vector.NewVec(rt, proc.Mp())
			val, err := types.ParseValue(rt, strings.Repeat("中", x), nil)
			require.NoError(t, err)
			require.NoError(t, vector.AppendAny(vec, val, false, proc.Mp()))
			bound, err := SerialEncodedValueSizeBound(vec, 0)
			require.NoError(t, err)
			require.Equal(t, got, bound)
			packer := types.NewPacker()
			packer.EncodeRawRune(vec.GetRawBytesAt(0))
			require.LessOrEqual(t, uint64(len(packer.Bytes())), bound)
			packer.Close()
			vec.Free(proc.Mp())
		}
	}
}
