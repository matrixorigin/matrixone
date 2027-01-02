// Copyright 2021 Matrix Origin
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
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	hll "github.com/axiomhq/hyperloglog"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/geo"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func initAbsTestCase() []functionCase {
	return []functionCase{
		newFunctionCase("test abs int64",
			wantColumn(types.T_int64, []int64{23, 9999999, 11, 99999, 9999999, 11, 99999, 9999999, 11, 99999, 9999999, 11, 99999}),
			int64Col(-23, 9999999, -11, -99999, 9999999, -11, -99999, 9999999, -11, -99999, 9999999, -11, -99999)),
	}
}

func TestAbs(t *testing.T) {
	runFunctionCases(t, AbsInt64, initAbsTestCase())
}

func TestSign(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	requireFunction(t, proc, SignInt64,
		wantColumn(types.T_int64, []int64{1, 0, -1, 1, -1, 1, -1}),
		int64Col(5, 0, -5, 100, -100, 1, -1))
	requireFunction(t, proc, SignUInt64, wantColumn(types.T_int64, []int64{1, 0, 1, 1}),
		inputColumn(types.T_uint64, []uint64{5, 0, 100, 1}))
	requireFunction(t, proc, SignFloat64,
		wantColumn(types.T_int64, []int64{1, 0, -1, 1, -1, 1, -1}),
		inputColumn(types.T_float64, []float64{5.0, 0.0, -5.0, 0.5, -0.5, 100.5, -100.5}))
	requireFunction(t, proc, SignInt64, wantColumn(types.T_int64, []int64{1, 0, -1}, 1),
		inputColumn(types.T_int64, []int64{5, 0, -5}, 1))
}

func BenchmarkAbsInt64(b *testing.B) {
	benchmarkFunctionCases(b, AbsInt64, initAbsTestCase())
}

func TestAbsArray(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, AbsArray[float32],
		wantColumn(types.T_array_float32, [][]float32{{4, 9999999, 99999}, {0, 25, 49}}),
		inputColumn(types.T_array_float32, [][]float32{{-4, 9999999, -99999}, {0, -25, 49}}))
	requireFunction(t, proc, AbsArray[float64],
		wantColumn(types.T_array_float64, [][]float64{{4, 9999999, 99999}, {0, 25, 49}}),
		inputColumn(types.T_array_float64, [][]float64{{-4, 9999999, -99999}, {0, -25, 49}}))
}

func TestNormalizeL2Array(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, NormalizeL2Array[float32],
		wantColumn(types.T_array_float32, [][]float32{
			{},
			{0.18257418, 0.36514837, 0.5477226, 0.73029673},
			{-0.18257418, 0.36514837, 0.5477226, 0.73029673},
			{0.8108108, 0.27027026, 0.32432434, 0.4054054},
			{0.1576765, 0.315353, 0.5781472, 0.73582363},
		}, 0),
		inputColumn(types.T_array_float32, [][]float32{
			{},
			{1, 2, 3, 4},
			{-1, 2, 3, 4},
			{10, 3.333333333333333, 4, 5},
			{1, 2, 3.6666666666666665, 4.666666666666666}}, 0))
	requireFunction(t, proc, NormalizeL2Array[float64],
		wantColumn(types.T_array_float64, [][]float64{
			{},
			{0.18257418583505536, 0.3651483716701107, 0.5477225575051661, 0.7302967433402214},
			{-0.18257418583505536, 0.3651483716701107, 0.5477225575051661, 0.7302967433402214},
			{0.8108108108108107, 0.27027027027027023, 0.3243243243243243, 0.4054054054054054},
			{0.15767649936829103, 0.31535299873658207, 0.5781471643504004, 0.7358236637186913},
		}, 0),
		inputColumn(types.T_array_float64, [][]float64{
			{},
			{1, 2, 3, 4},
			{-1, 2, 3, 4},
			{10, 3.333333333333333, 4, 5},
			{1, 2, 3.6666666666666665, 4.666666666666666},
		}, 0))
	// int8 input normalizes to a unit vector, which cannot be represented
	// as int8 — the result must widen to vecf32 (not round back to int8).
	requireFunction(t, proc, NormalizeL2Array[int8],
		wantColumn(types.T_array_float32, [][]float32{
			{0.18257418, 0.36514837, 0.5477226, 0.73029673},
			{-0.18257418, 0.36514837, 0.5477226, 0.73029673},
		}),
		inputColumn(types.T_array_int8, [][]int8{{1, 2, 3, 4}, {-1, 2, 3, 4}}))
	requireFunction(t, proc, NormalizeL2Array[uint8],
		wantColumn(types.T_array_float32, [][]float32{
			{0, 0.26726124, 0.5345225, 0.80178374},
			{0.18257418, 0.36514837, 0.5477226, 0.73029673},
		}),
		inputColumn(types.T_array_uint8, [][]uint8{{0, 1, 2, 3}, {10, 20, 30, 40}}))
}

func TestNormalizeL2Selection(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer mpool.DeleteMPool(proc.Mp())
	defer proc.Free()
	typ := types.T_array_float32
	input := inputColumn(typ, [][]float32{{3, 4}, {}, {0, 0}, {4, 3}})
	want := wantColumn(typ, [][]float32{{0.6, 0.8}, {}, {0, 0}, {0.8, 0.6}}, 1)
	mask := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false, true, true}}
	fn := NormalizeL2Array[float32]
	c := NewFunctionTestCase(proc, []FunctionTestInput{input}, want, fn).WithSelectList(mask)
	defer c.Free()
	ok, info := c.Run()
	require.True(t, ok, info)

	require.NoError(t, c.result.PreExtendAndReset(4))
	require.ErrorContains(t, fn(c.parameters, c.result, proc, 4, nil), "cannot normalize empty vector")
}

func TestNormalizeL2WriteFailure(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer mpool.DeleteMPool(proc.Mp())
	defer proc.Free()
	const rows, dim = 600, 1024
	for _, oid := range []types.T{
		types.T_array_float32, types.T_array_float64, types.T_array_bf16,
		types.T_array_float16, types.T_array_int8, types.T_array_uint8,
	} {
		t.Run(oid.String(), func(t *testing.T) {
			typ := types.New(oid, dim, 0)
			res, err := GetFunctionByName(proc.Ctx, "normalize_l2", []types.Type{typ})
			require.NoError(t, err)
			ov, err := GetFunctionById(proc.Ctx, res.GetEncodedOverloadID())
			require.NoError(t, err)
			fn, _, _, _ := ov.GetExecuteMethod()
			want := typ
			if oid == types.T_array_int8 || oid == types.T_array_uint8 {
				want = types.New(types.T_array_float32, dim, 0)
			}
			require.Equal(t, want, res.GetReturnType())

			v, err := vector.NewConstBytes(typ, make([]byte, dim*typ.GetArrayElementSize()), rows, proc.Mp())
			require.NoError(t, err)
			defer v.Free(proc.Mp())
			mp, err := mpool.NewMPool(t.Name(), mpool.MB, mpool.NoFixed)
			require.NoError(t, err)
			defer mpool.DeleteMPool(mp)
			out := vector.NewFunctionResultWrapper(res.GetReturnType(), mp)
			defer out.Free()
			require.NoError(t, out.PreExtendAndReset(rows))
			err = fn([]*vector.Vector{v}, out, proc, rows, nil)
			require.True(t, mpool.IsMPoolCapacityFailure(err), "got %v", err)
		})
	}
}

func TestSummationArray(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, SummationArray[float32],
		wantColumn(types.T_float64, []float64{6, 15}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}, {4, 5, 6}}))
	requireFunction(t, proc, SummationArray[float64],
		wantColumn(types.T_float64, []float64{6, 15}),
		inputColumn(types.T_array_float64, [][]float64{{1, 2, 3}, {4, 5, 6}}))
}

func TestL1NormArray(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, L1NormArray[float32],
		wantColumn(types.T_float64, []float64{6, 15}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}, {4, 5, 6}}))
	requireFunction(t, proc, L1NormArray[float64],
		wantColumn(types.T_float64, []float64{6, 15}),
		inputColumn(types.T_array_float64, [][]float64{{1, 2, 3}, {4, 5, 6}}))
}

func TestL2NormArray(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, L2NormArray[float32],
		wantColumn(types.T_float64, []float64{3.741657257080078, 8.774964332580566}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}, {4, 5, 6}}))
	requireFunction(t, proc, L2NormArray[float64],
		wantColumn(types.T_float64, []float64{3.741657386773941, 8.774964387392124}),
		inputColumn(types.T_array_float64, [][]float64{{1, 2, 3}, {4, 5, 6}}))
}

func TestSubVector(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, SubVectorWith2Args[float32],
		wantColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		int64Col(1))
	requireFunction(t, proc, SubVectorWith2Args[float32],
		wantColumn(types.T_array_float32, [][]float32{{2, 3}}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		int64Col(2))
	requireFunction(t, proc, SubVectorWith2Args[float32],
		wantColumn(types.T_array_float32, [][]float32{{3}}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		int64Col(3))
	requireFunction(t, proc, SubVectorWith2Args[float32],
		wantColumn(types.T_array_float32, [][]float32{{3}}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		int64Col(-1))
	requireFunction(t, proc, SubVectorWith2Args[float32],
		wantColumn(types.T_array_float32, [][]float32{{2, 3}}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		int64Col(-2))
	requireFunction(t, proc, SubVectorWith2Args[float32],
		wantColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		int64Col(-3))
	requireFunction(t, proc, SubVectorWith2Args[float32],
		wantColumn(types.T_array_float32, [][]float32{{}}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		int64Col(0))
	requireFunction(t, proc, SubVectorWith2Args[float64],
		wantColumn(types.T_array_float64, [][]float64{{1, 2, 3}}),
		inputColumn(types.T_array_float64, [][]float64{{1, 2, 3}}),
		int64Col(1))
	requireFunction(t, proc, SubVectorWith3Args[float32],
		wantColumn(types.T_array_float32, [][]float32{{1}}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		int64Col(1),
		int64Col(1))
	requireFunction(t, proc, SubVectorWith3Args[float32],
		wantColumn(types.T_array_float32, [][]float32{{1, 2}}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		int64Col(1),
		int64Col(2))
	requireFunction(t, proc, SubVectorWith3Args[float32],
		wantColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		int64Col(1),
		int64Col(3))
	requireFunction(t, proc, SubVectorWith3Args[float32],
		wantColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		int64Col(1),
		int64Col(4))
	requireFunction(t, proc, SubVectorWith3Args[float32],
		wantColumn(types.T_array_float32, [][]float32{{2, 3}}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		int64Col(-2),
		int64Col(2))
	requireFunction(t, proc, SubVectorWith3Args[float32],
		wantColumn(types.T_array_float32, [][]float32{{1, 2}}),
		inputColumn(types.T_array_float32, [][]float32{{1, 2, 3}}),
		int64Col(-3),
		int64Col(2))
}

func TestAsciiString(t *testing.T) {
	runFunctionCases(t, AsciiString, []functionCase{
		newFunctionCase("test Ascii string", wantColumn(types.T_uint8, []uint8{45, 57, 45}),
			varcharCol("-23", "9999999", "-11")),
	})
}

func initAsciiIntTestCase() []functionCase {
	return []functionCase{
		newFunctionCase("test Ascii Int", wantColumn(types.T_uint8, []uint8{49}), int64Col(11)),
	}
}

func TestAsciiInt(t *testing.T) {
	testCases := initAsciiIntTestCase()

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range testCases {
		tc.check(t, proc, AsciiInt[int64])
	}
}

func initAsciiUintTestCase() []functionCase {
	return []functionCase{
		newFunctionCase("test Ascii Int", wantColumn(types.T_uint8, []uint8{49}),
			inputColumn(types.T_uint64, []uint64{11})),
	}
}

func TestAsciiUint(t *testing.T) {
	testCases := initAsciiUintTestCase()

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range testCases {
		tc.check(t, proc, AsciiUint[uint64])
	}
}

// ORD

func TestOrd(t *testing.T) {
	runFunctionCases(t, Ord, []functionCase{
		newFunctionCase("test ord single byte character",
			wantColumn(types.T_int64, []int64{65, 66, 97, 48, 32}),
			varcharCol("A", "B", "a", "0", " ")),
		newFunctionCase("test ord empty string", wantColumn(types.T_int64, []int64{0}), varcharCol("")),
		newFunctionCase("test ord with NULL", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_varchar, []string{"A"}, 0)),
		newFunctionCase("test ord string (returns first character)",
			wantColumn(types.T_int64, []int64{72, 87, 65}),
			varcharCol("Hello", "World", "ABC")),
	})
}

func TestOrdMultibyteUTF8(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	requireFunction(t, proc, Ord,
		wantColumn(types.T_int64, []int64{0xC3A9, 0xE88CB6, 0xF09F8DB5, 0xC3A9, 0, 0}, 5),
		inputColumn(types.T_varchar, []string{"é", "茶", "🍵", "éx", "", "unused"}, 5))
	for _, typ := range []types.T{types.T_binary, types.T_varbinary, types.T_blob} {
		requireFunction(t, proc, Ord,
			wantColumn(types.T_int64, []int64{0xC3, 0xE8, 0xF0, 0, 0}, 4),
			NewFunctionTestInput(typ.ToType(), []string{"é", "茶", "🍵", "", "unused"}, []bool{false, false, false, false, true}))
	}
}

// QUOTE

func TestQuote(t *testing.T) {
	runFunctionCases(t, Quote, []functionCase{
		newFunctionCase("test quote basic string",
			wantColumn(types.T_varchar, []string{"'Hello'", "'World'", "'Test'"}),
			varcharCol("Hello", "World", "Test")),
		newFunctionCase("test quote with single quote",
			wantColumn(types.T_varchar, []string{"'Don\\'t'", "'It\\'s'", "'O\\'Brien'"}),
			varcharCol("Don't", "It's", "O'Brien")),
		newFunctionCase("test quote with backslash",
			wantColumn(types.T_varchar, []string{"'C:\\\\path'", "'test\\\\file'"}),
			varcharCol("C:\\path", "test\\file")),
		newFunctionCase("test quote with control characters",
			wantColumn(types.T_varchar, []string{"'line1\nline2'", "'tab\ttest'", "'null\\0byte'"}),
			varcharCol("line1\nline2", "tab\ttest", "null\x00byte")),
		newFunctionCase("test quote empty string", wantColumn(types.T_varchar, []string{"''"}), varcharCol("")),
		newFunctionCase("test quote with NULL", wantColumn(types.T_varchar, []string{"NULL"}),
			inputColumn(types.T_varchar, []string{"test"}, 0)),
		newFunctionCase("test quote with carriage return",
			wantColumn(types.T_varchar, []string{"'line1\rline2'"}),
			varcharCol("line1\rline2")),
		newFunctionCase("test quote with Ctrl+Z",
			wantColumn(types.T_varchar, []string{"'test\\Zend'"}),
			varcharCol("test\x1aend")),
	})
}

func TestQuoteBindings(t *testing.T) {
	ctx := context.Background()
	proc := testutil.NewProcess(t)
	defer proc.Free()
	varchar := types.T_varchar.ToType()
	const releasedID int64 = 356 << 32
	for i, typ := range []types.T{types.T_varchar, types.T_char, types.T_text} {
		bound, err := GetFunctionByName(ctx, "quote", []types.Type{typ.ToType()})
		require.NoError(t, err)
		stored := releasedID | int64(i)
		require.Equal(t, stored+3, bound.GetEncodedOverloadID())

		input := NewFunctionTestInput(typ.ToType(),
			[]string{"", "\n", "a'b", "a\x00b", "\x1a", "ab", "\xff", "\r\t", "\\"},
			[]bool{true, false, false, false, false, false, false, false, false})
		check := func(id int64, want []string, null bool) {
			t.Helper()
			ov, err := GetFunctionById(ctx, id)
			require.NoError(t, err)
			nulls := make([]bool, len(want))
			nulls[0] = null
			expected := NewFunctionTestResult(varchar, false, want, nulls)
			tc := NewFunctionTestCase(proc, []FunctionTestInput{input}, expected, fEvalFn(ov.newOp()))
			ok, info := tc.RunAndFree()
			require.True(t, ok, "QUOTE id %d: %s", id, info)
		}
		check(stored, []string{"", "'\\n'", "'a''b'", "'a\\0b'", "'\\Z'", "'ab'", "'\ufffd'", "'\\r\\t'", "'\\\\'"}, true)
		check(bound.GetEncodedOverloadID(), []string{"NULL", "'\n'", "'a\\'b'", "'a\\0b'", "'\\Z'", "'ab'", "'\xff'", "'\r\t'", "'\\\\'"}, false)
	}

	for _, typ := range []types.T{types.T_any, types.T_int64} {
		bound, err := GetFunctionByName(ctx, "quote", []types.Type{typ.ToType()})
		require.NoError(t, err)
		require.Equal(t, releasedID+3, bound.GetEncodedOverloadID())
	}
	_, err := GetFunctionByName(ctx, "quote", nil)
	require.Error(t, err)
}

// SOUNDEX

func TestSoundex(t *testing.T) {
	runFunctionCases(t, Soundex, []functionCase{
		newFunctionCase("test soundex basic",
			wantColumn(types.T_varchar, []string{"H400", "W643", "T230"}),
			varcharCol("Hello", "World", "Test")),
		newFunctionCase("test soundex with vowels",
			wantColumn(types.T_varchar, []string{"A000", "A000"}),
			varcharCol("AEIOU", "aeiou")),
		newFunctionCase("test soundex with non-alphabetic",
			wantColumn(types.T_varchar, []string{"H400", "T230", "A120"}),
			varcharCol("Hello123", "Test!@#", "123ABC")),
		newFunctionCase("test soundex empty string", wantColumn(types.T_varchar, []string{"0000"}), varcharCol("")),
		newFunctionCase("test soundex with NULL", wantColumn(types.T_varchar, []string{""}, 0),
			inputColumn(types.T_varchar, []string{"Hello"}, 0)),
		/*
			// TODO: fix this test case, according to MySQL behavior,
			// I have no idea what the correct result should be.
			{
				info: "test soundex with consecutive duplicates",
				inputs: []FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(),
						[]string{"LLL", "RRR", "MMM"}, nil),
				},
				expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
					[]string{"L000", "R000", "M000"}, nil),
			},
		*/
		newFunctionCase("test soundex with H and W",
			wantColumn(types.T_varchar, []string{"H400", "W643", "W300"}),
			varcharCol("Hello", "World", "What")),
		newFunctionCase("test soundex short strings",
			wantColumn(types.T_varchar, []string{"A000", "A100", "A120"}),
			varcharCol("A", "AB", "ABC")),
	})
}

func TestStAsText(t *testing.T) {
	runFunctionCases(t, StAsText, []functionCase{
		newFunctionCase("test st_astext point and polygon",
			wantColumn(types.T_varchar, []string{"POINT(1 2)", "POLYGON((0 0,1 0,1 1,0 0))"}),
			geometryCol("POINT(1 2)", "POLYGON((0 0,1 0,1 1,0 0))")),
		newFunctionCase("test st_astext null", wantColumn(types.T_varchar, []string{""}, 0),
			inputColumn(types.T_geometry, []string{"LINESTRING(0 0,1 1)"}, 0)),
	})
}

func TestStGeomFromText(t *testing.T) {
	runFunctionCases(t, StGeomFromText, []functionCase{
		newFunctionCase("test st_geomfromtext point polygon and empty",
			wantColumn(types.T_geometry, []string{"POINT(1 2)", "POLYGON((0 0,1 0,1 1,0 0))", "POINT EMPTY", "LINESTRING EMPTY"}),
			varcharCol("POINT(1 2)", "POLYGON((0 0,1 0,1 1,0 0))", "POINT EMPTY", "LINESTRING EMPTY")),
		newFunctionCase("test st_geomfromtext null",
			wantColumn(types.T_geometry, []string{""}, 0),
			inputColumn(types.T_varchar, []string{"LINESTRING(0 0,1 1)"}, 0)),
	})
}

func TestStGeomFromTextRejectNonFiniteCoordinates(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StGeomFromText, types.T_geometry, varcharCol("POINT(NaN 1)"))
	require.ErrorContains(t, err, "invalid geometry payload")
}

func TestStGeomFromTextRejectMalformedStructure(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, input := range []string{
		"POINT(1",
		"LINESTRING(0 0,1",
		"GEOMETRYCOLLECTION(POINT(1 1),)",
	} {
		err := requireFunctionError(t, proc, StGeomFromText, types.T_geometry, varcharCol(input))
		require.ErrorContains(t, err, "invalid geometry payload", "%s", input)
	}
}

func TestStGeomFromTextRejectTooManyPoints(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		if varName == "max_points_in_geometry" {
			return int64(3), nil
		}
		return nil, nil
	})
	err := requireFunctionError(t, proc, StGeomFromText, types.T_geometry, varcharCol("LINESTRING(0 0,1 1,2 2,3 3)"))
	require.ErrorContains(t, err, "max_points_in_geometry=3")
}

func nestedCollectionWKT(depth int) string {
	return strings.Repeat("GEOMETRYCOLLECTION(", depth) + "POINT(0 0)" + strings.Repeat(")", depth)
}

func TestStGeomFromTextRejectExcessiveCollectionDepth(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StGeomFromText, types.T_geometry,
		varcharCol(nestedCollectionWKT(maxGeometryCollectionNestingDepth+1)))
	require.ErrorContains(t, err, "geometry collection nesting depth exceeds")
}

func TestStGeomFromTextWithSRID(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	requireFunction(t, proc, StGeomFromTextWithSRID,
		wantColumn(types.T_geometry, []string{"SRID=4326;POINT(1 2)", "SRID=2147483646;POINT EMPTY", "SRID=0;LINESTRING EMPTY"}),
		varcharCol("POINT(1 2)", "POINT EMPTY", "LINESTRING EMPTY"),
		int64Col(4326, int64(geo.MaxSRID), 0))
}

func TestStGeomFromTextWithSRIDRejectNonFiniteCoordinates(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StGeomFromTextWithSRID, types.T_geometry,
		varcharCol("LINESTRING(0 0,Inf 1)"),
		int64Col(4326))
	require.ErrorContains(t, err, "invalid geometry payload")
}

func TestStGeomFromTextWithSRIDRejectMalformedStructure(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StGeomFromTextWithSRID, types.T_geometry, varcharCol("POINT(1"), int64Col(4326))
	require.ErrorContains(t, err, "invalid geometry payload")
}

func TestStGeomFromTextWithSRIDRejectTooManyPoints(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		if varName == "max_points_in_geometry" {
			return int64(3), nil
		}
		return nil, nil
	})
	err := requireFunctionError(t, proc, StGeomFromTextWithSRID, types.T_geometry,
		varcharCol("LINESTRING(0 0,1 1,2 2,3 3)"),
		int64Col(4326))
	require.ErrorContains(t, err, "max_points_in_geometry=3")
}

func TestStGeomFromTextWithSRIDOutOfRange(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	requireFunction(t, proc, StGeomFromTextWithSRID,
		NewFunctionTestResult(types.T_geometry.ToType(), true, []string{""}, []bool{true}),
		varcharCol("POINT(1 2)"),
		int64Col(5000000000))
}

func TestTypedTextConstructors(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	accept := func(fn fEvalFn, wkt string) {
		t.Helper()
		requireFunction(t, proc, fn, wantColumn(types.T_geometry, []string{wkt}), varcharCol(wkt))
	}
	reject := func(fn fEvalFn, wkt, subtype string) {
		t.Helper()
		err := requireFunctionError(t, proc, fn, types.T_geometry, varcharCol(wkt))
		require.ErrorContains(t, err, "geometry is not a "+subtype, "%s", wkt)
	}
	accept(StPointFromText, "POINT(1 2)")
	reject(StPointFromText, "LINESTRING(0 0,1 1)", "POINT")
	accept(StLineFromText, "LINESTRING(0 0,1 1,2 3)")
	reject(StLineFromText, "POINT(1 2)", "LINESTRING")
	accept(StPolyFromText, "POLYGON((0 0,1 0,1 1,0 0))")
	reject(StPolyFromText, "POINT(1 2)", "POLYGON")
	accept(StMPointFromText, "MULTIPOINT(1 1,2 2)")
	accept(StMLineFromText, "MULTILINESTRING((0 0,1 1),(2 2,3 3))")
	accept(StMPolyFromText, "MULTIPOLYGON(((0 0,1 0,1 1,0 0)))")
	accept(StGeomCollFromText, "GEOMETRYCOLLECTION(POINT(1 1))")
	reject(StGeomCollFromText, "POINT(1 1)", "GEOMETRYCOLLECTION")
}

func TestTypedWKBConstructors(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	accept := func(fn fEvalFn, wkt string) {
		t.Helper()
		requireFunction(t, proc, fn, wantColumn(types.T_geometry, []string{wkt}), varcharCol(string(encodeGeometryPayload(wkt, 0, false))))
	}
	reject := func(fn fEvalFn, wkt, subtype string) {
		t.Helper()
		err := requireFunctionError(t, proc, fn, types.T_geometry, varcharCol(string(encodeGeometryPayload(wkt, 0, false))))
		require.ErrorContains(t, err, "geometry is not a "+subtype, "%s", wkt)
	}
	accept(StPointFromWKB, "POINT(1 2)")
	reject(StPointFromWKB, "LINESTRING(0 0,1 1)", "POINT")
	accept(StLineFromWKB, "LINESTRING(0 0,1 1,2 3)")
	accept(StPolyFromWKB, "POLYGON((0 0,1 0,1 1,0 0))")
	accept(StMPointFromWKB, "MULTIPOINT(1 1,2 2)")
	accept(StGeomCollFromWKB, "GEOMETRYCOLLECTION(POINT(1 1))")
	reject(StGeomCollFromWKB, "POINT(1 1)", "GEOMETRYCOLLECTION")
}

func TestStSRID(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	// SRID lives in the column/expression type (Width = srid+1), not in the
	// payload, so every row of a vector shares the type's SRID.
	geomType := types.T_geometry.ToType()
	geomType.Width = 4327 // encodes SRID 4326
	requireFunction(t, proc, StSRID, wantColumn(types.T_uint32, []uint32{4326, 4326}),
		NewFunctionTestInput(geomType, []string{"POINT(1 2)", "POINT(3 4)"}, nil))
	// An undefined SRID (Width 0) reports SRID 0.
	requireFunction(t, proc, StSRID, wantColumn(types.T_uint32, []uint32{0}), geometryCol("POINT(1 2)"))
}

func TestStGeometryType(t *testing.T) {
	runFunctionCases(t, StGeometryType, []functionCase{
		newFunctionCase("test st_geometrytype basic",
			wantColumn(types.T_varchar, []string{"POINT", "LINESTRING", "POLYGON", "MULTIPOINT"}),
			geometryCol("POINT(1 2)", "LINESTRING(0 0,1 1)", "POLYGON((0 0,1 0,1 1,0 0))", "MULTIPOINT((1 2),(3 4))")),
		newFunctionCase("test st_geometrytype null", wantColumn(types.T_varchar, []string{""}, 0),
			inputColumn(types.T_geometry, []string{"POINT(1 2)"}, 0)),
	})
}

func TestStX(t *testing.T) {
	checkPointCoordinate(t, StX, []float64{1, -3.5})
}

func TestStY(t *testing.T) {
	checkPointCoordinate(t, StY, []float64{2, 4.25})
}

func checkPointCoordinate(t *testing.T, fn fEvalFn, want []float64) {
	t.Helper()
	proc := testutil.NewProcess(t)
	defer proc.Free()
	requireFunction(t, proc, fn, wantColumn(types.T_float64, want), geometryCol("POINT(1 2)", "POINT(-3.5 4.25)"))
	requireFunction(t, proc, fn, wantColumn(types.T_float64, []float64{0}, 0), inputColumn(types.T_geometry, []string{"POINT(1 2)"}, 0))
}

// geom32WKB builds the float32-coordinate WKB payload a GEOMETRY32 cell stores.
func geom32WKB(t *testing.T, wkt string) string {
	t.Helper()
	g, err := geo.ParseWKT(wkt)
	require.NoError(t, err)
	return string(geo.WriteWKBFloat32(g))
}

func TestStXY32(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// GEOMETRY32 ST_X / ST_Y return float32, for both text and float32-WKB input.
	run := func(fn fEvalFn, input string, want float32) {
		t.Helper()
		requireFunction(t, proc, fn, wantColumn(types.T_float32, []float32{want}),
			inputColumn(types.T_geometry32, []string{input}))
	}

	run(StX32, "POINT(1.5 2.5)", 1.5)
	run(StY32, "POINT(1.5 2.5)", 2.5)
	run(StLongitude32, "POINT(1.5 2.5)", 1.5)
	run(StLatitude32, "POINT(1.5 2.5)", 2.5)
	// Real float32 WKB payload.
	run(StX32, geom32WKB(t, "POINT(1.5 2.5)"), 1.5)
	run(StY32, geom32WKB(t, "POINT(1.5 2.5)"), 2.5)

	// The float64 forms still return float64 on a GEOMETRY input.
	requireFunction(t, proc, StX, wantColumn(types.T_float64, []float64{1.5}), geometryCol("POINT(1.5 2.5)"))
}

func TestGeometry32ReturningUnary(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// For a GEOMETRY32 input, a geometry-returning function must emit float32 WKB
	// (shorter than float64 WKB) and round-trip to the expected WKT.
	check := func(fn fEvalFn, in, wantWKT string) {
		t.Helper()
		tc := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				inputColumn(types.T_geometry32, []string{geom32WKB(t, in)}),
			},
			wantColumn(types.T_geometry32, []string{wantWKT}), fn)
		defer tc.Free()
		ok, info := tc.Run()
		require.True(t, ok, info)
		// The output must be float32 WKB (decodable by the float32 reader).
		raw := tc.GetResultVectorDirectly().GetBytesAt(0)
		g, ferr := geo.ReadWKBFloat32(raw)
		require.NoError(t, ferr, "output should be float32 WKB")
		require.Equal(t, wantWKT, geo.WriteWKT(g))
	}

	check(StSwapXY, "POINT(1.5 2.5)", "POINT(2.5 1.5)")
	check(StConvexHull, "MULTIPOINT(0 0, 4 0, 4 4, 0 4, 2 2)", "POLYGON((0 0,4 0,4 4,0 4,0 0))")
	check(StEnvelope, "LINESTRING(0 0, 2 3)", "POLYGON((0 0,2 0,2 3,0 3,0 0))")
	check(StStartPoint, "LINESTRING(1 2, 3 4, 5 6)", "POINT(1 2)")
	check(StEndPoint, "LINESTRING(1 2, 3 4, 5 6)", "POINT(5 6)")
	check(StExteriorRing, "POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))", "LINESTRING(0 0,4 0,4 4,0 4,0 0)")
}

func TestGeometry32Measures(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	runF32 := func(fn fEvalFn, in string, want float32) {
		t.Helper()
		requireFunction(t, proc, fn, wantColumn(types.T_float32, []float32{want}),
			inputColumn(types.T_geometry32, []string{geom32WKB(t, in)}))
	}

	// ST_Length32 / ST_Area32 return float32 for a GEOMETRY32 input.
	runF32(StLength32, "LINESTRING(0 0, 3 4)", 5.0)
	runF32(StArea32, "POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))", 16.0)
}

func TestStXYRejectNonPoint(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StX, types.T_float64, geometryCol("LINESTRING(0 0,1 1)"))
	require.ErrorContains(t, err, "geometry is not a POINT")
	err = requireFunctionError(t, proc, StY, types.T_float64, geometryCol("LINESTRING(0 0,1 1)"))
	require.ErrorContains(t, err, "geometry is not a POINT")
}

func TestStXYRejectNonFinitePoint(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StX, types.T_float64, geometryCol("POINT(NaN 1)"))
	require.ErrorContains(t, err, "invalid point payload")
	err = requireFunctionError(t, proc, StY, types.T_float64, geometryCol("POINT(NaN 1)"))
	require.ErrorContains(t, err, "invalid point payload")
}

func TestStNumGeometries(t *testing.T) {
	runFunctionCases(t, StNumGeometries, []functionCase{
		newFunctionCase("test st_numgeometries basic",
			wantColumn(types.T_int64, []int64{1, 2, 2, 2, 2, 0, 0}, 5, 6),
			geometryCol(
				"POINT(1 2)",
				"MULTIPOINT((1 2),(3 4))",
				"MULTILINESTRING((0 0,1 1),(2 2,3 3))",
				"MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((2 2,3 2,3 3,2 2)))",
				"GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))",
				"GEOMETRYCOLLECTION()",
				"MULTIPOINT()",
			)),
		newFunctionCase("test st_numgeometries null", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_geometry, []string{"POINT(1 2)"}, 0)),
	})
}

func TestStGeometryN(t *testing.T) {
	runFunctionCases(t, StGeometryN, []functionCase{
		newFunctionCase("test st_geometryn basic",
			wantColumn(types.T_geometry, []string{
				"POINT(3 4)",
				"LINESTRING(0 0,1 1)",
				"POLYGON((2 2,3 2,3 3,2 2))",
				"LINESTRING(0 0,1 1)",
			}),
			geometryCol(
				"MULTIPOINT((1 2),(3 4))",
				"MULTILINESTRING((0 0,1 1),(2 2,3 3))",
				"MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((2 2,3 2,3 3,2 2)))",
				"GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))",
			),
			int64Col(2, 1, 2, 2)),
		newFunctionCase("test st_geometryn geometry null",
			wantColumn(types.T_geometry, []string{""}, 0),
			inputColumn(types.T_geometry, []string{"MULTIPOINT((1 2),(3 4))"}, 0),
			int64Col(1)),
		newFunctionCase("test st_geometryn index null",
			wantColumn(types.T_geometry, []string{""}, 0),
			geometryCol("MULTIPOINT((1 2),(3 4))"),
			inputColumn(types.T_int64, []int64{1}, 0)),
	})
}

func TestStGeometryNRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StGeometryN, types.T_geometry, geometryCol("POINT(1 2)"), int64Col(1))
	require.ErrorContains(t, err, "geometry is not a collection")
	err = requireFunctionError(t, proc, StGeometryN, types.T_geometry,
		geometryCol("MULTIPOINT((1 2),(3 4))"),
		int64Col(3))
	require.ErrorContains(t, err, "geometry index out of range")
}

func TestStStartPoint(t *testing.T) {
	runFunctionCases(t, StStartPoint, []functionCase{
		newFunctionCase("test st_startpoint basic",
			wantColumn(types.T_geometry, []string{
				"POINT(0 0)",
				"POINT(1 2)",
				"SRID=4326;POINT(7 8)",
			}),
			geometryCol("LINESTRING(0 0,3 4)", "LINESTRING(1 2,3 4,5 6)", "SRID=4326;LINESTRING(7 8,9 10)")),
		newFunctionCase("test st_startpoint null", wantColumn(types.T_geometry, []string{""}, 0),
			inputColumn(types.T_geometry, []string{"LINESTRING(0 0,3 4)"}, 0)),
	})
}

func TestStStartPointRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StStartPoint, types.T_geometry, geometryCol("POINT(1 1)"))
	require.ErrorContains(t, err, "geometry is not a LINESTRING")
	err = requireFunctionError(t, proc, StStartPoint, types.T_geometry, geometryCol("LINESTRING(1 1)"))
	require.ErrorContains(t, err, "invalid linestring payload")
}

func TestStEndPoint(t *testing.T) {
	runFunctionCases(t, StEndPoint, []functionCase{
		newFunctionCase("test st_endpoint basic",
			wantColumn(types.T_geometry, []string{
				"POINT(3 4)",
				"POINT(5 6)",
				"SRID=4326;POINT(9 10)",
			}),
			geometryCol("LINESTRING(0 0,3 4)", "LINESTRING(1 2,3 4,5 6)", "SRID=4326;LINESTRING(7 8,9 10)")),
		newFunctionCase("test st_endpoint null", wantColumn(types.T_geometry, []string{""}, 0),
			inputColumn(types.T_geometry, []string{"LINESTRING(0 0,3 4)"}, 0)),
	})
}

func TestStEndPointRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StEndPoint, types.T_geometry, geometryCol("POINT(1 1)"))
	require.ErrorContains(t, err, "geometry is not a LINESTRING")
	err = requireFunctionError(t, proc, StEndPoint, types.T_geometry, geometryCol("LINESTRING(1 1)"))
	require.ErrorContains(t, err, "invalid linestring payload")
}

func TestStPointN(t *testing.T) {
	runFunctionCases(t, StPointN, []functionCase{
		newFunctionCase("test st_pointn basic",
			wantColumn(types.T_geometry, []string{
				"POINT(3 4)",
				"POINT(3 4)",
				"SRID=4326;POINT(7 8)",
			}),
			geometryCol("LINESTRING(0 0,3 4)", "LINESTRING(1 2,3 4,5 6)", "SRID=4326;LINESTRING(7 8,9 10)"),
			int64Col(2, 2, 1)),
		newFunctionCase("test st_pointn geometry null",
			wantColumn(types.T_geometry, []string{""}, 0),
			inputColumn(types.T_geometry, []string{"LINESTRING(0 0,3 4)"}, 0),
			int64Col(1)),
		newFunctionCase("test st_pointn index null",
			wantColumn(types.T_geometry, []string{""}, 0),
			geometryCol("LINESTRING(0 0,3 4)"),
			inputColumn(types.T_int64, []int64{1}, 0)),
	})
}

func TestStPointNRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StPointN, types.T_geometry, geometryCol("POINT(1 1)"), int64Col(1))
	require.ErrorContains(t, err, "geometry is not a LINESTRING")
	err = requireFunctionError(t, proc, StPointN, types.T_geometry, geometryCol("LINESTRING(0 0,3 4)"), int64Col(0))
	require.ErrorContains(t, err, "point index must be greater than 0")
	err = requireFunctionError(t, proc, StPointN, types.T_geometry, geometryCol("LINESTRING(0 0,3 4)"), int64Col(3))
	require.ErrorContains(t, err, "point index out of range")
}

func TestStNumPoints(t *testing.T) {
	runFunctionCases(t, StNumPoints, []functionCase{
		newFunctionCase("test st_numpoints basic", wantColumn(types.T_int64, []int64{2, 3, 2}),
			geometryCol("LINESTRING(0 0,3 4)", "LINESTRING(1 2,3 4,5 6)", "SRID=4326;LINESTRING(7 8,9 10)")),
		newFunctionCase("test st_numpoints null", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_geometry, []string{"LINESTRING(0 0,3 4)"}, 0)),
	})
}

func TestStNumPointsRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StNumPoints, types.T_int64, geometryCol("POINT(1 1)"))
	require.ErrorContains(t, err, "geometry is not a LINESTRING")
	err = requireFunctionError(t, proc, StNumPoints, types.T_int64, geometryCol("LINESTRING(0 0)"))
	require.ErrorContains(t, err, "invalid linestring payload")
}

func TestStIsClosed(t *testing.T) {
	runFunctionCases(t, StIsClosed, []functionCase{
		newFunctionCase("test st_isclosed basic",
			wantColumn(types.T_bool, []bool{false, true, true}),
			geometryCol("LINESTRING(0 0,3 4)", "LINESTRING(0 0,3 4,0 0)", "SRID=4326;LINESTRING(1 1,2 2,1 1)")),
		newFunctionCase("test st_isclosed null", wantColumn(types.T_bool, []bool{false}, 0),
			inputColumn(types.T_geometry, []string{"LINESTRING(0 0,3 4,0 0)"}, 0)),
	})
}

func TestStIsClosedRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StIsClosed, types.T_bool, geometryCol("POINT(1 1)"))
	require.ErrorContains(t, err, "geometry is not a LINESTRING")
	err = requireFunctionError(t, proc, StIsClosed, types.T_bool, geometryCol("LINESTRING(0 0)"))
	require.ErrorContains(t, err, "invalid linestring payload")
}

func TestStIsCollection(t *testing.T) {
	runFunctionCases(t, StIsCollection, []functionCase{
		newFunctionCase("test st_iscollection basic",
			wantColumn(types.T_bool, []bool{false, true, true, true, true, true}),
			geometryCol(
				"POINT(1 2)",
				"MULTIPOINT((1 2),(3 4))",
				"MULTILINESTRING((0 0,1 1),(2 2,3 3))",
				"MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((2 2,3 2,3 3,2 2)))",
				"GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))",
				"SRID=4326;MULTIPOINT((7 8),(9 10))",
			)),
		newFunctionCase("test st_iscollection null", wantColumn(types.T_bool, []bool{false}, 0),
			inputColumn(types.T_geometry, []string{"POINT(1 2)"}, 0)),
	})
}

func TestStDimension(t *testing.T) {
	runFunctionCases(t, StDimension, []functionCase{
		newFunctionCase("test st_dimension basic",
			wantColumn(types.T_int64, []int64{0, 1, 2, 1, 1, 2, 0, -1, -1, -1}),
			geometryCol(
				"POINT(1 2)",
				"LINESTRING(0 0,1 1)",
				"POLYGON((0 0,1 0,1 1,0 0))",
				"MULTILINESTRING((0 0,1 1),(2 2,3 3))",
				"GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))",
				"GEOMETRYCOLLECTION(POINT(1 2),POLYGON((0 0,1 0,1 1,0 0)))",
				"SRID=4326;MULTIPOINT((7 8),(9 10))",
				"GEOMETRYCOLLECTION()",
				"MULTIPOINT()",
				"GEOMETRYCOLLECTION(GEOMETRYCOLLECTION())",
			)),
		newFunctionCase("test st_dimension null", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_geometry, []string{"POINT(1 2)"}, 0)),
	})
}

func TestGeometryDimensionFromTextRejectExcessiveCollectionDepth(t *testing.T) {
	dimension, err := geometryDimensionFromText(nestedCollectionWKT(maxGeometryCollectionNestingDepth))
	require.NoError(t, err)
	require.Equal(t, int64(0), dimension)

	_, err = geometryDimensionFromText(nestedCollectionWKT(maxGeometryCollectionNestingDepth + 1))
	require.Error(t, err)
	require.Contains(t, err.Error(), "geometry collection nesting depth exceeds")
}

func TestStIsSimple(t *testing.T) {
	runFunctionCases(t, StIsSimple, []functionCase{
		newFunctionCase("test st_issimple basic",
			wantColumn(types.T_bool, []bool{true, true, true, false, false}),
			geometryCol(
				"POINT(1 2)",
				"LINESTRING(0 0,1 0,2 0)",
				"LINESTRING(0 0,2 0,1 1,0 0)",
				"LINESTRING(0 0,2 2,0 2,2 0)",
				"LINESTRING(0 0,1 0,0 0)",
			)),
		newFunctionCase("test st_issimple null", wantColumn(types.T_bool, []bool{false}, 0),
			inputColumn(types.T_geometry, []string{"POINT(1 2)"}, 0)),
	})
}

func TestStIsSimpleRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StIsSimple, types.T_bool, geometryCol("POLYGON((0 0,1 0,1 1,0 0))"))
	require.ErrorContains(t, err, "geometry type is not supported by ST_IsSimple")
	err = requireFunctionError(t, proc, StIsSimple, types.T_bool, geometryCol("LINESTRING(0 0)"))
	require.ErrorContains(t, err, "invalid linestring payload")
}

func TestStIsRing(t *testing.T) {
	runFunctionCases(t, StIsRing, []functionCase{
		newFunctionCase("test st_isring basic",
			wantColumn(types.T_bool, []bool{false, true, false, false}),
			geometryCol(
				"LINESTRING(0 0,1 0,2 0)",
				"LINESTRING(0 0,2 0,1 1,0 0)",
				"LINESTRING(0 0,2 2,0 2,2 0)",
				"LINESTRING(0 0,1 0,0 0)",
			)),
		newFunctionCase("test st_isring null", wantColumn(types.T_bool, []bool{false}, 0),
			inputColumn(types.T_geometry, []string{"LINESTRING(0 0,2 0,1 1,0 0)"}, 0)),
	})
}

func TestStIsRingRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StIsRing, types.T_bool, geometryCol("POINT(1 2)"))
	require.ErrorContains(t, err, "geometry is not a LINESTRING")
	err = requireFunctionError(t, proc, StIsRing, types.T_bool, geometryCol("LINESTRING(0 0)"))
	require.ErrorContains(t, err, "invalid linestring payload")
}

func TestStEnvelope(t *testing.T) {
	runFunctionCases(t, StEnvelope, []functionCase{
		newFunctionCase("test st_envelope basic",
			wantColumn(types.T_geometry, []string{
				"POINT(1 2)",
				"POLYGON((0 0,2 0,2 3,0 3,0 0))",
				"LINESTRING(1 1,1 3)",
				"POLYGON((0 0,3 0,3 2,0 2,0 0))",
				"SRID=4326;LINESTRING(5 2,5 7)",
			}),
			geometryCol(
				"POINT(1 2)",
				"LINESTRING(0 0,2 3,1 1)",
				"LINESTRING(1 1,1 3,1 2)",
				"POLYGON((0 0,3 0,2 2,0 1,0 0))",
				"SRID=4326;LINESTRING(5 2,5 7,5 4)",
			)),
		newFunctionCase("test st_envelope null", wantColumn(types.T_geometry, []string{""}, 0),
			inputColumn(types.T_geometry, []string{"POINT(1 2)"}, 0)),
	})
}

func TestStEnvelopeRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StEnvelope, types.T_geometry, geometryCol("MULTIPOINT((0 0),(1 1))"))
	require.ErrorContains(t, err, "geometry type is not supported by ST_Envelope")
}

func TestStCentroid(t *testing.T) {
	runFunctionCases(t, StCentroid, []functionCase{
		newFunctionCase("test st_centroid basic",
			wantColumn(types.T_geometry, []string{
				"POINT(1 2)",
				"POINT(1.5 0.5)",
				"POINT(5.166666666666667 5.166666666666667)",
				"SRID=4326;POINT(0 2)",
			}),
			geometryCol(
				"POINT(1 2)",
				"LINESTRING(0 0,2 0,2 2)",
				"POLYGON((0 0,10 0,10 10,0 10,0 0),(0 0,2 0,2 2,0 2,0 0))",
				"SRID=4326;LINESTRING(0 0,0 4)",
			)),
		newFunctionCase("test st_centroid null", wantColumn(types.T_geometry, []string{""}, 0),
			inputColumn(types.T_geometry, []string{"POINT(1 2)"}, 0)),
	})
}

func TestStCentroidRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StCentroid, types.T_geometry, geometryCol("MULTIPOINT((0 0),(1 1))"))
	require.ErrorContains(t, err, "geometry type is not supported by ST_Centroid")
}

func TestStBoundary(t *testing.T) {
	runFunctionCases(t, StBoundary, []functionCase{
		newFunctionCase("test st_boundary basic",
			wantColumn(types.T_geometry, []string{
				"MULTIPOINT((0 0),(4 2))",
				"MULTIPOINT()",
				"MULTILINESTRING((0 0,4 0,4 4,0 4,0 0),(1 1,3 1,3 3,1 3,1 1))",
				"SRID=4326;MULTILINESTRING((0 0,2 0,2 2,0 2,0 0))",
			}),
			geometryCol(
				"LINESTRING(0 0,2 2,4 2)",
				"LINESTRING(0 0,2 0,1 1,0 0)",
				"POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,3 1,3 3,1 3,1 1))",
				"SRID=4326;POLYGON((0 0,2 0,2 2,0 2,0 0))",
			)),
		newFunctionCase("test st_boundary null", wantColumn(types.T_geometry, []string{""}, 0),
			inputColumn(types.T_geometry, []string{"LINESTRING(0 0,2 2,4 2)"}, 0)),
	})
}

func TestStBoundaryRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StBoundary, types.T_geometry, geometryCol("POINT(1 2)"))
	require.ErrorContains(t, err, "geometry type is not supported by ST_Boundary")
}

func TestStIsValid(t *testing.T) {
	runFunctionCases(t, StIsValid, []functionCase{
		newFunctionCase("test st_isvalid basic",
			wantColumn(types.T_bool, []bool{true, true, false, true, false, true, false, true}),
			geometryCol(
				"POINT(1 2)",
				"LINESTRING(0 0,1 1)",
				"LINESTRING(0 0,-0.00 0,0.0 0)",
				"POLYGON((0 0,4 0,4 4,0 4,0 0))",
				"POLYGON((0 0,4 4,4 0,0 4,0 0))",
				"POLYGON((0 0,6 0,6 6,0 6,0 0),(1 1,2 1,2 2,1 2,1 1))",
				"POLYGON((0 0,6 0,6 6,0 6,0 0),(0 1,2 1,2 2,0 2,0 1))",
				"GEOMETRYCOLLECTION()",
			)),
		newFunctionCase("test st_isvalid null", wantColumn(types.T_bool, []bool{false}, 0),
			inputColumn(types.T_geometry, []string{"POINT(1 2)"}, 0)),
	})
}

func TestStIsValidRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StIsValid, types.T_bool, geometryCol("MULTIPOINT((0 0),(1 1))"))
	require.ErrorContains(t, err, "geometry type is not supported by ST_IsValid")
}

func TestStPointOnSurface(t *testing.T) {
	runFunctionCases(t, StPointOnSurface, []functionCase{
		newFunctionCase("test st_pointonsurface basic",
			wantColumn(types.T_geometry, []string{
				"POINT(1 2)",
				"POINT(3 0)",
				"POINT(2 2)",
				"POINT(3 1)",
				"SRID=4326;POINT(1 1)",
			}),
			geometryCol(
				"POINT(1 2)",
				"LINESTRING(0 0,4 0,4 2)",
				"POLYGON((0 0,4 0,4 4,0 4,0 0))",
				"POLYGON((0 0,6 0,6 6,0 6,0 0),(2 2,4 2,4 4,2 4,2 2))",
				"SRID=4326;POLYGON((0 0,2 0,2 2,0 2,0 0))",
			)),
		newFunctionCase("test st_pointonsurface null",
			wantColumn(types.T_geometry, []string{""}, 0),
			inputColumn(types.T_geometry, []string{"POINT(1 2)"}, 0)),
	})
}

func TestStPointOnSurfaceRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StPointOnSurface, types.T_geometry, geometryCol("MULTIPOINT((0 0),(1 1))"))
	require.ErrorContains(t, err, "geometry type is not supported by ST_PointOnSurface")
}

func TestStExteriorRing(t *testing.T) {
	runFunctionCases(t, StExteriorRing, []functionCase{
		newFunctionCase("test st_exteriorring basic",
			wantColumn(types.T_geometry, []string{
				"LINESTRING(0 0,10 0,10 10,0 10,0 0)",
				"LINESTRING(0 0,20 0,20 20,0 20,0 0)",
				"SRID=4326;LINESTRING(0 0,2 0,2 2,0 2,0 0)",
			}),
			geometryCol(
				"POLYGON((0 0,10 0,10 10,0 10,0 0))",
				"POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,15 5,15 15,5 15,5 5))",
				"SRID=4326;POLYGON((0 0,2 0,2 2,0 2,0 0))",
			)),
		newFunctionCase("test st_exteriorring null",
			wantColumn(types.T_geometry, []string{""}, 0),
			inputColumn(types.T_geometry, []string{"POLYGON((0 0,10 0,10 10,0 10,0 0))"}, 0)),
	})
}

func TestStExteriorRingRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StExteriorRing, types.T_geometry, geometryCol("POINT(1 1)"))
	require.ErrorContains(t, err, "geometry is not a POLYGON")
	err = requireFunctionError(t, proc, StExteriorRing, types.T_geometry, geometryCol("POLYGON((0 0,1 1))"))
	require.ErrorContains(t, err, "invalid polygon payload")
}

func TestStNumInteriorRings(t *testing.T) {
	runFunctionCases(t, StNumInteriorRings, []functionCase{
		newFunctionCase("test st_numinteriorrings basic",
			wantColumn(types.T_int64, []int64{0, 1, 2, 1}),
			geometryCol(
				"POLYGON((0 0,10 0,10 10,0 10,0 0))",
				"POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,15 5,15 15,5 15,5 5))",
				"POLYGON((0 0,30 0,30 30,0 30,0 0),(5 5,10 5,10 10,5 10,5 5),(15 15,20 15,20 20,15 20,15 15))",
				"SRID=4326;POLYGON((0 0,2 0,2 2,0 2,0 0),(0.5 0.5,1 0.5,1 1,0.5 1,0.5 0.5))",
			)),
		newFunctionCase("test st_numinteriorrings null", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_geometry, []string{"POLYGON((0 0,10 0,10 10,0 10,0 0))"}, 0)),
	})
}

func TestStNumInteriorRingsRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StNumInteriorRings, types.T_int64, geometryCol("POINT(1 1)"))
	require.ErrorContains(t, err, "geometry is not a POLYGON")
	err = requireFunctionError(t, proc, StNumInteriorRings, types.T_int64, geometryCol("POLYGON((0 0,1 1))"))
	require.ErrorContains(t, err, "invalid polygon payload")
}

func TestStInteriorRingN(t *testing.T) {
	runFunctionCases(t, StInteriorRingN, []functionCase{
		newFunctionCase("test st_interiorringn basic",
			wantColumn(types.T_geometry, []string{
				"LINESTRING(5 5,15 5,15 15,5 15,5 5)",
				"LINESTRING(15 15,20 15,20 20,15 20,15 15)",
				"SRID=4326;LINESTRING(0.5 0.5,1 0.5,1 1,0.5 1,0.5 0.5)",
			}),
			geometryCol(
				"POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,15 5,15 15,5 15,5 5))",
				"POLYGON((0 0,30 0,30 30,0 30,0 0),(5 5,10 5,10 10,5 10,5 5),(15 15,20 15,20 20,15 20,15 15))",
				"SRID=4326;POLYGON((0 0,2 0,2 2,0 2,0 0),(0.5 0.5,1 0.5,1 1,0.5 1,0.5 0.5))",
			),
			int64Col(1, 2, 1)),
		newFunctionCase("test st_interiorringn geometry null",
			wantColumn(types.T_geometry, []string{""}, 0),
			inputColumn(types.T_geometry, []string{"POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,15 5,15 15,5 15,5 5))"}, 0),
			int64Col(1)),
		newFunctionCase("test st_interiorringn index null",
			wantColumn(types.T_geometry, []string{""}, 0),
			geometryCol("POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,15 5,15 15,5 15,5 5))"),
			inputColumn(types.T_int64, []int64{1}, 0)),
	})
}

func TestStInteriorRingNRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StInteriorRingN, types.T_geometry, geometryCol("POINT(1 1)"), int64Col(1))
	require.ErrorContains(t, err, "geometry is not a POLYGON")
	err = requireFunctionError(t, proc, StInteriorRingN, types.T_geometry,
		geometryCol("POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,15 5,15 15,5 15,5 5))"),
		int64Col(0))
	require.ErrorContains(t, err, "ring index must be greater than 0")
	err = requireFunctionError(t, proc, StInteriorRingN, types.T_geometry,
		geometryCol("POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,15 5,15 15,5 15,5 5))"),
		int64Col(2))
	require.ErrorContains(t, err, "ring index out of range")
	err = requireFunctionError(t, proc, StInteriorRingN, types.T_geometry,
		geometryCol("POLYGON((0 0,1 1),(0.1 0.1,0.2 0.2))"),
		int64Col(1))
	require.ErrorContains(t, err, "invalid polygon payload")
}

func TestStIsEmpty(t *testing.T) {
	runFunctionCases(t, StIsEmpty, []functionCase{
		newFunctionCase("test st_isempty basic",
			wantColumn(types.T_bool, []bool{true, false, true, true}),
			geometryCol("POINT EMPTY", "POINT(1 2)", "LINESTRING EMPTY", "GEOMETRYCOLLECTION()")),
		newFunctionCase("test st_isempty null", wantColumn(types.T_bool, []bool{false}, 0),
			inputColumn(types.T_geometry, []string{"POINT(1 2)"}, 0)),
	})
}

func TestStLength(t *testing.T) {
	runFunctionCases(t, StLength, []functionCase{
		newFunctionCase("test st_length basic",
			wantColumn(types.T_float64, []float64{5, 8, 10, 5}),
			geometryCol(
				"LINESTRING(0 0,3 4)",
				"LINESTRING(0 0,3 4,6 4)",
				"MULTILINESTRING((0 0,3 4),(3 4,6 8))",
				"SRID=4326;LINESTRING(0 0,3 4)",
			)),
		newFunctionCase("test st_length null", wantColumn(types.T_float64, []float64{0}, 0),
			inputColumn(types.T_geometry, []string{"LINESTRING(0 0,3 4)"}, 0)),
	})
}

func TestStLengthRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StLength, types.T_float64, geometryCol("POINT(1 1)"))
	require.ErrorContains(t, err, "geometry is not a LINESTRING or MULTILINESTRING")
	err = requireFunctionError(t, proc, StLength, types.T_float64, geometryCol("LINESTRING(0 0,Inf 1)"))
	require.ErrorContains(t, err, "invalid linestring payload")
}

func TestStArea(t *testing.T) {
	runFunctionCases(t, StArea, []functionCase{
		newFunctionCase("test st_area basic",
			wantColumn(types.T_float64, []float64{12, 6, 300, 5, 19, 4}),
			geometryCol(
				"POLYGON((0 0,3 0,3 4,0 4,0 0))",
				"POLYGON((0 0,4 0,0 3,0 0))",
				"POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,15 5,15 15,5 15,5 5))",
				"MULTIPOLYGON(((0 0,1 0,1 1,0 1,0 0)),((2 2,4 2,4 4,2 4,2 2)))",
				"MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0),(1 1,2 1,2 2,1 2,1 1)),((10 10,12 10,12 12,10 12,10 10)))",
				"SRID=4326;POLYGON((0 0,2 0,2 2,0 2,0 0))",
			)),
		newFunctionCase("test st_area null", wantColumn(types.T_float64, []float64{0}, 0),
			inputColumn(types.T_geometry, []string{"POLYGON((0 0,1 0,1 1,0 1,0 0))"}, 0)),
	})
}

func TestStAreaRejectInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	err := requireFunctionError(t, proc, StArea, types.T_float64, geometryCol("POINT(1 1)"))
	require.ErrorContains(t, err, "geometry is not a POLYGON or MULTIPOLYGON")
}

func initBinTestCase() []functionCase {
	return []functionCase{
		newFunctionCase("test Bin Int",
			wantColumn(types.T_varchar, []string{"10", "100", "110", "1000", "10000", "100000", "1000000", "10000000"}),
			inputColumn(types.T_uint8, []uint8{2, 4, 6, 8, 16, 32, 64, 128})),
	}
}

func TestBin(t *testing.T) {
	testCases := initBinTestCase()

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range testCases {
		tc.check(t, proc, Bin[uint8])
	}
}

func initBinFloatTestCase() []functionCase {
	return []functionCase{
		newFunctionCase("test Bin Int",
			wantColumn(types.T_varchar, []string{"10", "100", "110", "1000", "10000", "100000", "1000000", "10000000"}),
			inputColumn(types.T_float32, []float32{2.1111, 4.4261264, 6.1151275, 8.48484, 16.266, 32.3338787, 64.0000000, 128.26454})),
	}
}

func TestBinFloat(t *testing.T) {
	testCases := initBinFloatTestCase()

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range testCases {
		tc.check(t, proc, BinFloat[float32])
	}
}

func TestBitLengthFunc(t *testing.T) {
	runFunctionCases(t, BitLengthFunc, []functionCase{
		newFunctionCase("test BitLengthFunc", wantColumn(types.T_int64, []int64{0}), varcharCol("")),
		newFunctionCase("test BitLengthFunc", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_varchar, []string{""}, 0)),
		newFunctionCase("test BitLengthFunc",
			wantColumn(types.T_int64, []int64{48, 48, 8, 16, 8, 8, 0}),
			varcharCol("matrix", "origin", "=", "mo", " ", "\t", "")),
	})
}

func TestCurrentDate(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.Base.UnixTime = time.Date(2024, time.February, 29, 23, 30, 0, 0, time.UTC).UnixNano()
	for _, tc := range []struct {
		zone *time.Location
		want types.Date
	}{
		{time.UTC, types.DateFromCalendar(2024, 2, 29)},
		{time.FixedZone("UTC+8", 8*60*60), types.DateFromCalendar(2024, 3, 1)},
	} {
		t.Run(tc.zone.String(), func(t *testing.T) {
			proc.GetSessionInfo().TimeZone = tc.zone
			want := wantColumn(types.T_date, []types.Date{tc.want})
			fc := NewFunctionTestCase(proc, nil, want, CurrentDate)
			ok, info := fc.RunAndFree()
			require.True(t, ok, "%s", info)
		})
	}
}

func TestDateToDate(t *testing.T) {
	runFunctionCases(t, DateToDate, []functionCase{
		newFunctionCase("test date to date",
			wantColumn(types.T_date, []types.Date{types.Date(20040403), types.Date(20211003), types.Date(20200823)}),
			inputColumn(types.T_date, []types.Date{types.Date(20040403), types.Date(20211003), types.Date(20200823)})),
	})
}

func initDatetimeToDateTestCase() []functionCase {
	t, _ := types.ParseDatetime("2020-10-10 11:11:11", 6)
	return []functionCase{
		newFunctionCase("test datetime to date",
			wantColumn(types.T_date, []types.Date{t.ToDate()}),
			inputColumn(types.T_datetime, []types.Datetime{t})),
	}
}

func TestDatetimeToDate(t *testing.T) {
	runFunctionCases(t, DatetimeToDate, initDatetimeToDateTestCase())
}

func initTimeToDateTestCase() []functionCase {
	t, _ := types.ParseTime("2020-10-10 11:11:11", 6)
	return []functionCase{
		newFunctionCase("test datetime to date",
			wantColumn(types.T_date, []types.Date{t.ToDate()}),
			inputColumn(types.T_time, []types.Time{t})),
	}
}

func TestTimeToDate(t *testing.T) {
	runFunctionCases(t, TimeToDate, initTimeToDateTestCase())
}

func initDateStringToDateTestCase() []functionCase {
	t, _ := types.ParseDatetime("2020-10-10 11:11:11", 6)
	return []functionCase{
		newFunctionCase("test date string to date",
			wantColumn(types.T_date, []types.Date{t.ToDate()}),
			varcharCol("2020-10-10")),
	}
}

func TestDateStringToDate(t *testing.T) {
	runFunctionCases(t, DateStringToDate, initDateStringToDateTestCase())
}

func TestLastDayZeroTemporalReturnsNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	requireFunction(t, proc, LastDay,
		wantColumn(types.T_varchar, []string{"", "", "2024-02-29"}, 0, 1),
		varcharCol("0000-00-00", "0000-00-00 00:00:00", "2024-02-10"))
}

func TestDateToDay(t *testing.T) {
	runFunctionCases(t, DateToDay, []functionCase{
		newFunctionCase("test date to date", wantColumn(types.T_uint8, []uint8{5, 6, 23}),
			inputColumn(types.T_date, []types.Date{types.Date(20040403), types.Date(20211003), types.Date(20200823)})),
	})
}

func TestDatetimeToDay(t *testing.T) {
	runFunctionCases(t, DatetimeToDay, []functionCase{
		newFunctionCase("test date to date", wantColumn(types.T_uint8, []uint8{1, 1, 1}),
			inputColumn(types.T_datetime, []types.Datetime{types.Datetime(20040403), types.Datetime(20211003), types.Datetime(20200823)})),
	})
}

func TestDayOfYear(t *testing.T) {
	runFunctionCases(t, DayOfYear, []functionCase{
		newFunctionCase("test date of Year", wantColumn(types.T_uint16, []uint16{278, 311, 358}),
			inputColumn(types.T_date, []types.Date{types.Date(20040403), types.Date(20211003), types.Date(20200823)})),
	})
}

func TestEmpty(t *testing.T) {
	runFunctionCases(t, Empty, []functionCase{
		newFunctionCase("test date of Year",
			wantColumn(types.T_bool, []bool{true, false, false}, 2),
			inputColumn(types.T_char, []string{"", "sdfsdf", ""}, 2)),
	})
}

func TestJsonQuote(t *testing.T) {
	runFunctionCases(t, JsonQuote, []functionCase{
		newFunctionCase("test json quote",
			wantColumn(types.T_json, []string{"\f\u0005key:v", "\f\u0006sdfsdf", ""}, 2),
			inputColumn(types.T_varchar, []string{"key:v", "sdfsdf", ""}, 2)),
	})
}

func TestJsonUnquote(t *testing.T) {
	runFunctionCases(t, JsonUnquote, []functionCase{
		newFunctionCase("test json unquote",
			wantColumn(types.T_varchar, []string{"hello", "world", ""}, 2),
			inputColumn(types.T_varchar, []string{`"hello"`, `"world"`, `""`}, 2)),
	})
}

func TestLoadFile(t *testing.T) {
	dir := t.TempDir()
	proc := newSQLFileAccessTestProc(t)
	ctx := proc.Ctx
	filePath1 := filepath.Join(dir, "test1")
	filePath2 := filepath.Join(dir, "test2")
	writeFile := func(filePath string, data []byte) {
		t.Helper()
		fs, readPath, err := fileservice.GetForETL(ctx, proc.Base.FileService, filePath)
		require.NoError(t, err)
		require.NoError(t, fs.Write(ctx, fileservice.IOVector{
			FilePath: readPath,
			Entries: []fileservice.IOEntry{{
				Offset: 0,
				Size:   int64(len(data)),
				Data:   data,
			}},
		}))
	}
	writeFile(filePath1, []byte("12345678"))
	writeFile(filePath2, []byte("abcdefgh"))

	testCases := []functionCase{
		newFunctionCase("test load file with constant path",
			wantColumn(types.T_varchar, []string{"12345678", "12345678"}),
			constColumn(types.T_varchar, []string{filePath1, filePath1})),
		newFunctionCase("test load file with row paths",
			wantColumn(types.T_varchar, []string{"12345678", "abcdefgh"}),
			varcharCol(filePath1, filePath2)),
	}

	for _, tc := range testCases {
		tc.check(t, proc, LoadFile)
	}
}

type borrowedSQLReadService struct {
	*fileservice.MemoryFS
	readErr, closeErr error
	closes            int
	readerCloses      int
}

func (f *borrowedSQLReadService) Close(context.Context) { f.closes++ }

func (f *borrowedSQLReadService) Read(ctx context.Context, v *fileservice.IOVector) error {
	if err := f.MemoryFS.Read(ctx, v); err != nil {
		return err
	}
	for _, entry := range v.Entries {
		if entry.ReadCloserForRead != nil && *entry.ReadCloserForRead != nil {
			*entry.ReadCloserForRead = &borrowedSQLReadCloser{ReadCloser: *entry.ReadCloserForRead, service: f}
		}
	}
	return nil
}

type borrowedSQLReadCloser struct {
	io.ReadCloser
	service *borrowedSQLReadService
}

func (r *borrowedSQLReadCloser) Read(p []byte) (int, error) {
	if r.service.readErr != nil {
		return 0, r.service.readErr
	}
	return r.ReadCloser.Read(p)
}

func (r *borrowedSQLReadCloser) Close() error {
	r.service.readerCloses++
	return errors.Join(r.ReadCloser.Close(), r.service.closeErr)
}

func TestLoadFileBorrowedServiceLifetime(t *testing.T) {
	readErr, closeErr := errors.New("read failed"), errors.New("reader close failed")
	for _, tc := range []struct {
		name                   string
		readErr, closeErr, err error
	}{
		{name: "success"},
		{name: "close error", closeErr: closeErr, err: closeErr},
		{name: "read error", readErr: readErr, err: readErr},
		{name: "read error takes precedence", readErr: readErr, closeErr: closeErr, err: readErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			memory, err := fileservice.NewMemoryFS("shared", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			t.Cleanup(func() { memory.Close(t.Context()) })
			service := &borrowedSQLReadService{MemoryFS: memory, readErr: tc.readErr, closeErr: tc.closeErr}
			proc := testutil.NewProcess(t, testutil.WithFileService(service))
			proc.Base.SessionInfo.Account = "sys"
			proc.Base.SessionInfo.Role = "moadmin"
			require.NoError(t, memory.Write(proc.Ctx, fileservice.IOVector{FilePath: "owned.txt", Entries: []fileservice.IOEntry{{Data: []byte("owned"), Size: 5}}}))
			data, err := readLoadFileContents("shared:owned.txt", proc)
			require.ErrorIs(t, err, tc.err)
			if tc.err == nil {
				require.Equal(t, "owned", string(data))
			} else {
				require.Nil(t, data)
			}
			require.Equal(t, 1, service.readerCloses)
			require.Zero(t, service.closes, "load_file must close its reader, not the borrowed service")
			service.readErr, service.closeErr = nil, nil
			data, err = readLoadFileContents("shared:owned.txt", proc)
			require.NoError(t, err)
			require.Equal(t, "owned", string(data))
			require.Zero(t, service.closes)
		})
	}
}

func TestReadLoadFileKeepsBlobOverflowError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "oversized")
	file, err := os.Create(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	require.NoError(t, file.Truncate(int64(types.MaxBlobLen)+1))
	require.NoError(t, file.Close())

	proc := newSQLFileAccessTestProc(t)
	data, err := readLoadFileContents(path, proc)
	require.Nil(t, data)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal))
	require.ErrorContains(t, err, "Data too long for blob")
}

func TestReadLoadFileContentsHonorsContext(t *testing.T) {
	path := filepath.Join(t.TempDir(), "owned.txt")
	require.NoError(t, os.WriteFile(path, []byte("owned"), 0o600))
	proc := newSQLFileAccessTestProc(t)
	ctx, cancel := context.WithCancel(proc.Ctx)
	cancel()
	proc.Ctx = ctx

	r, err := readLoadFileContents(path, proc)
	require.Nil(t, r)
	require.ErrorContains(t, err, context.Canceled.Error())
}

func TestDatalinkFileFunctionsSkipSelectedRows(t *testing.T) {
	proc := newSQLFileAccessTestProc(t)
	dir := t.TempDir()
	input := filepath.Join(dir, "input.txt")
	output := filepath.Join(dir, "output.txt")
	require.NoError(t, os.WriteFile(input, []byte("selected content"), 0o600))

	// The masked row is intentionally an invalid local target.  Selection must
	// suppress both stage resolution and authorization for that row while the
	// live row still follows the normal read path.
	loadTextCase := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{varcharCol(filepath.Join(dir, "masked.txt"), "file://"+input)},
		wantColumn(types.T_text, []string{"", "selected content"}, 0),
		LoadText,
	).WithSelectList(&FunctionSelectList{AnyNull: true, SelectList: []bool{false, true}})
	s, info := loadTextCase.RunAndFree()
	require.True(t, s, info)

	// The same mask must prevent a write side effect. The second row is a
	// valid owned target and proves that the function still writes selected-in
	// rows and reports their byte count after Close succeeds.
	writeCase := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			varcharCol(filepath.Join(dir, "masked-output.txt"), "file://"+output),
			varcharCol("masked", "written"),
		},
		wantColumn(types.T_int64, []int64{0, int64(len("written"))}, 0),
		WriteFileDatalink,
	).WithSelectList(&FunctionSelectList{AnyNull: true, SelectList: []bool{false, true}})
	s, info = writeCase.RunAndFree()
	require.True(t, s, info)
	data, err := os.ReadFile(output)
	require.NoError(t, err)
	require.Equal(t, "written", string(data))
	_, err = os.Stat(filepath.Join(dir, "masked-output.txt"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestWriteFileDatalinkSkipsNullAndZeroRows(t *testing.T) {
	proc := newSQLFileAccessTestProc(t)
	dir := t.TempDir()

	t.Run("NULL content does not admit or create the target", func(t *testing.T) {
		output := filepath.Join(dir, "null-content.txt")
		requireFunction(t, proc, WriteFileDatalink, wantColumn(types.T_int64, []int64{0}, 0),
			varcharCol(output),
			inputColumn(types.T_varchar, []string{"ignored"}, 0))
		_, err := os.Stat(output)
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("zero rows do not touch a target", func(t *testing.T) {
		requireFunction(t, proc, WriteFileDatalink,
			NewFunctionTestResult(types.T_int64.ToType(), false, []int64{}, []bool{}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{}, []bool{}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{}, []bool{}))
	})
}

func TestWriteFileDatalinkCancellationDoesNotReportSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	memory, err := fileservice.NewMemoryFS("shared", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	service := &blockingSQLFileService{MemoryFS: memory, started: make(chan struct{})}
	proc := testutil.NewProcess(t, testutil.WithFileService(service))
	t.Cleanup(proc.Free)
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"
	proc.ReplaceTopCtx(ctx)
	proc.BuildPipelineContext(ctx)

	tc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			varcharCol("file://shared:80/cancelled.txt"),
			varcharCol("must not persist"),
		},
		NewFunctionTestResult(types.T_int64.ToType(), false, nil, nil),
		WriteFileDatalink,
	)
	defer tc.Free()
	require.NoError(t, tc.result.PreExtendAndReset(tc.fnLength))
	errCh := make(chan error, 1)
	go func() {
		errCh <- WriteFileDatalink(tc.parameters, tc.result, proc, tc.fnLength, nil)
	}()
	select {
	case <-service.started:
	case <-time.After(5 * time.Second):
		t.Fatal("SQL file writer did not reach the in-flight service write")
	}
	cancel()
	select {
	case err = <-errCh:
	case <-time.After(5 * time.Second):
		t.Fatal("SQL file writer did not terminate after cancellation")
	}
	require.Error(t, err)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int32(1), service.writes.Load())
	require.Zero(t, vector.GetFixedAtWithTypeCheck[int64](tc.result.GetResultVector(), 0),
		"cancellation must not report a successful byte count")
	_, err = memory.StatFile(context.Background(), "80/cancelled.txt")
	require.Error(t, err, "cancellation must not leave a persisted file")
}

type blockingSQLFileService struct {
	*fileservice.MemoryFS
	started chan struct{}
	writes  atomic.Int32
}

func (f *blockingSQLFileService) Write(ctx context.Context, vector fileservice.IOVector) error {
	f.writes.Add(1)
	close(f.started)
	<-ctx.Done()
	return ctx.Err()
}

type completionFailingSQLFileService struct {
	*fileservice.MemoryFS
	err    error
	writes atomic.Int32
}

func (f *completionFailingSQLFileService) Write(ctx context.Context, vector fileservice.IOVector) error {
	f.writes.Add(1)
	for _, entry := range vector.Entries {
		if entry.ReaderForWrite == nil {
			continue
		}
		if _, err := io.Copy(io.Discard, entry.ReaderForWrite); err != nil {
			return err
		}
	}
	return f.err
}

func TestWriteFileDatalinkCompletionFailureIsNotReportedAsSuccess(t *testing.T) {
	completionErr := errors.New("completion failed")
	memory, err := fileservice.NewMemoryFS("shared", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	service := &completionFailingSQLFileService{MemoryFS: memory, err: completionErr}
	proc := testutil.NewProcess(t, testutil.WithFileService(service))
	t.Cleanup(proc.Free)
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"

	fc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			// The numeric port keeps this a valid file URL while ParseDatalink's
			// host+path representation still selects the named "shared" service.
			varcharCol("file://shared:80/completion.txt"),
			varcharCol("must not persist"),
		},
		NewFunctionTestResult(types.T_int64.ToType(), false, nil, nil),
		WriteFileDatalink,
	)
	defer fc.Free()
	require.NoError(t, fc.result.PreExtendAndReset(fc.fnLength))
	err = WriteFileDatalink(fc.parameters, fc.result, proc, fc.fnLength, nil)
	require.ErrorIs(t, err, completionErr)
	require.Equal(t, int32(1), service.writes.Load(), "the SQL path must reach the configured service")
	require.Zero(t, vector.GetFixedAtWithTypeCheck[int64](fc.result.GetResultVector(), 0),
		"a completion failure must not report the content length")
	_, err = memory.StatFile(context.Background(), "80/completion.txt")
	require.Error(t, err, "save_file must not report success or leave output after completion failure")
}

func TestLoadFileDatalink(t *testing.T) {
	dir := t.TempDir()
	proc := newSQLFileAccessTestProc(t)
	filePath := filepath.Join(dir, "test")

	err := os.WriteFile(filePath, []byte("12345678"), 0o600)
	require.NoError(t, err)

	datalinkPath := "file://" + filePath
	testCases := []functionCase{
		newFunctionCase("test load file datalink", wantColumn(types.T_text, []string{"12345678"}),
			inputColumn(types.T_datalink, []string{datalinkPath})),
		newFunctionCase("datalink ranges crossing and beyond EOF",
			wantColumn(types.T_text, []string{"", "345678"}, 0),
			inputColumn(types.T_datalink, []string{datalinkPath + "?offset=1000&size=100", datalinkPath + "?offset=2&size=1000"})),
		newFunctionCase("constant datalink beyond EOF", wantColumn(types.T_text, []string{""}, 0),
			constColumn(types.T_datalink, []string{datalinkPath + "?offset=1000&size=100"})),
	}

	for _, tc := range testCases {
		tc.check(t, proc, LoadFileDatalink)
	}
}

func TestLoadFileDatalinkTooLarge(t *testing.T) {
	dir := t.TempDir()
	proc := newSQLFileAccessTestProc(t)
	filePath := filepath.Join(dir, "test")

	err := os.WriteFile(filePath, []byte("1234"), 0o600)
	require.NoError(t, err)

	datalinkPath := fmt.Sprintf("file://%s?offset=0&size=%d", filePath, int64(types.MaxBlobLen)+1)
	testCases := []functionCase{
		newFunctionCase("test load file datalink too large",
			NewFunctionTestResult(types.T_text.ToType(), true, []string{""}, nil),
			inputColumn(types.T_datalink, []string{datalinkPath})),
	}

	for _, tc := range testCases {
		tc.check(t, proc, LoadFileDatalink)
	}
}

func TestMoMemoryUsageRequiresScalar(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	tp := types.T_varchar.ToType()
	for _, tc := range []struct {
		name string
		fn   fEvalFn
	}{
		{"report", MoMemUsage},
		{"enable detail", MoEnableMemUsageDetail},
		{"disable detail", MoDisableMemUsageDetail},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := vector.NewVec(tp)
			defer input.Free(proc.Mp())
			require.NoError(t, vector.AppendBytesList(input, [][]byte{nil, []byte("test")}, []bool{true, false}, proc.Mp()))
			result := vector.NewFunctionResultWrapper(tp, proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(input.Length()))
			err := tc.fn([]*vector.Vector{input}, result, proc, input.Length(), nil)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "expected invalid input, got %v", err)
			require.ErrorContains(t, err, "scalar input")
		})
	}
}

func initSpaceTestCase() []functionCase {
	return []functionCase{
		newFunctionCase("test space", wantColumn(types.T_varchar, []string{" ", "  ", "   ", ""}),
			inputColumn(types.T_uint64, []uint64{1, 2, 3, 0})),
	}
}

func TestSpace(t *testing.T) {
	testCases := initSpaceTestCase()

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range testCases {
		tc.check(t, proc, SpaceNumber[uint64])
	}
}

func TestToTime(t *testing.T) {
	d1, _ := types.ParseDatetime("2022-01-01", 6)
	d2, _ := types.ParseDatetime("2022-01-01 16:22:44", 6)
	//d3, scale, _ := types.Parse128("20221212112233.4444")
	//d3, _ = d3.Scale(3 - scale)
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, DateToTime,
		wantColumn(types.T_time, []types.Time{types.TimeFromClock(false, 0, 0, 0, 0)}),
		inputColumn(types.T_date, []types.Date{d1.ToDate()}))
	requireFunction(t, proc, DatetimeToTime,
		wantColumn(types.T_time, []types.Time{types.TimeFromClock(false, 16, 22, 44, 0)}),
		inputColumn(types.T_datetime, []types.Datetime{d2}))
	requireFunction(t, proc, Int64ToTime,
		wantColumn(types.T_time, []types.Time{types.TimeFromClock(false, 2022121211, 22, 33, 0)}),
		int64Col(20221212112233))
	requireFunction(t, proc, DateStringToTime,
		wantColumn(types.T_time, []types.Time{types.TimeFromClock(false, 16, 22, 44, 123500)}),
		varcharCol("2022-01-01 16:22:44.1235"))
}

func TestToTimeStamp(t *testing.T) {
	d1, _ := types.ParseDatetime("2022-01-01", 6)
	d2, _ := types.ParseDatetime("2022-01-01 00:00:00", 6)
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, DateToTimestamp,
		wantColumn(types.T_timestamp, []types.Timestamp{types.FromClockZone(time.Local, 2022, 1, 1, 0, 0, 0, 0)}),
		inputColumn(types.T_date, []types.Date{d1.ToDate()}))
	requireFunction(t, proc, DatetimeToTimestamp,
		wantColumn(types.T_timestamp, []types.Timestamp{types.FromClockZone(time.Local, 2022, 1, 1, 0, 0, 0, 0)}),
		inputColumn(types.T_datetime, []types.Datetime{d2}))
	requireFunction(t, proc, DateStringToTimestamp,
		wantColumn(types.T_timestamp, []types.Timestamp{types.FromClockZone(time.Local, 2022, 1, 1, 0, 0, 0, 0)}),
		varcharCol("2022-01-01"))
}

func TestValues(t *testing.T) {
	runFunctionCases(t, Values, []functionCase{
		newFunctionCase("values(col_int8)", wantColumn(types.T_int8, []int8{-23}),
			inputColumn(types.T_int8, []int8{-23})),
		newFunctionCase("values(col_uint8)", wantColumn(types.T_uint8, []uint8{23, 24, 25}),
			inputColumn(types.T_uint8, []uint8{23, 24, 25})),
	})
}

func TestHour(t *testing.T) {
	d1, _ := types.ParseDatetime("2004-04-03 10:20:00", 6)
	d2, _ := types.ParseTimestamp(time.Local, "2004-08-03 01:01:37", 6)
	t1, _ := types.ParseTime("15:30:45", 6)
	t2, _ := types.ParseTime("00:00:00", 6)
	t3, _ := types.ParseTime("23:59:59", 6)
	t4, _ := types.ParseTime("272:59:59", 6)
	t5, _ := types.ParseTime("-272:59:59", 6)
	t6 := types.TimeFromClock(false, types.MaxHourInTime, 59, 59, 0)
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, DatetimeToHour, wantColumn(types.T_uint8, []uint8{10}),
		inputColumn(types.T_datetime, []types.Datetime{d1}))
	requireFunction(t, proc, TimestampToHour, wantColumn(types.T_uint8, []uint8{1}),
		inputColumn(types.T_timestamp, []types.Timestamp{d2}))
	requireFunction(t, proc, TimeToHour,
		wantColumn(types.T_uint32, []uint32{15, 0, 23, 272, 272, uint32(types.MaxHourInTime)}),
		inputColumn(types.T_time, []types.Time{t1, t2, t3, t4, t5, t6}))
}

func TestMinute(t *testing.T) {
	d1, _ := types.ParseDatetime("2004-04-03 10:20:00", 6)
	d2, _ := types.ParseTimestamp(time.Local, "2004-08-03 01:01:37", 6)
	t1, _ := types.ParseTime("15:30:45", 6)
	t2, _ := types.ParseTime("00:00:00", 6)
	t3, _ := types.ParseTime("23:59:59", 6)
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, DatetimeToMinute, wantColumn(types.T_uint8, []uint8{20}),
		inputColumn(types.T_datetime, []types.Datetime{d1}))
	requireFunction(t, proc, TimestampToMinute, wantColumn(types.T_uint8, []uint8{1}),
		inputColumn(types.T_timestamp, []types.Timestamp{d2}))
	requireFunction(t, proc, TimeToMinute, wantColumn(types.T_uint8, []uint8{30, 0, 59}),
		inputColumn(types.T_time, []types.Time{t1, t2, t3}))
	requireFunction(t, proc, TimeToMinute, wantColumn(types.T_uint8, []uint8{0}, 0),
		inputColumn(types.T_time, []types.Time{t1}, 0))
}

func TestSecond(t *testing.T) {
	d1, _ := types.ParseDatetime("2004-04-03 10:20:00", 6)
	d2, _ := types.ParseTimestamp(time.Local, "2004-01-03 23:15:08", 6)
	t1, _ := types.ParseTime("15:30:45", 6)
	t2, _ := types.ParseTime("00:00:00", 6)
	t3, _ := types.ParseTime("23:59:59", 6)
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, DatetimeToSecond, wantColumn(types.T_uint8, []uint8{0}),
		inputColumn(types.T_datetime, []types.Datetime{d1}))
	requireFunction(t, proc, TimestampToSecond, wantColumn(types.T_uint8, []uint8{8}),
		inputColumn(types.T_timestamp, []types.Timestamp{d2}))
	requireFunction(t, proc, TimeToSecond, wantColumn(types.T_uint8, []uint8{45, 0, 59}),
		inputColumn(types.T_time, []types.Time{t1, t2, t3}))
	requireFunction(t, proc, TimeToSecond, wantColumn(types.T_uint8, []uint8{0}, 0),
		inputColumn(types.T_time, []types.Time{t1}, 0))
}

func TestBinary(t *testing.T) {
	runFunctionCases(t, Binary, []functionCase{
		newFunctionCase("test hour", wantColumn(types.T_binary, []string{"hello"}), varcharCol("hello")),
	})
}

func TestHexString(t *testing.T) {
	runFunctionCases(t, HexString, []functionCase{
		newFunctionCase("test hex string",
			wantColumn(types.T_varchar, []string{"61", "", "323535", ""}, 3),
			inputColumn(types.T_varchar, []string{"a", "", "255", ""}, 3)),
		{
			//TODO: Verify the multi-row case: original code:https://github.com/m-schen/matrixone/blob/d2f81f4b9d843ecb749fa0277332b4150e1fd87f/pkg/sql/plan/function/builtin/unary/hex_test.go#L58
			info:   "test hex string - multirow",
			inputs: []FunctionTestInput{varcharCol("Hello", "Gopher!")},
			expect: wantColumn(types.T_varchar, []string{"48656C6C6F", "476F7068657221"}),
		},
		newFunctionCase("test encode - string to hex",
			wantColumn(types.T_varchar, []string{"", "616263", "610A62", "615C6E62", "612262"}),
			varcharCol("", "abc", "a\nb", `a\nb`, "a\"b")),
	})
}

func TestHexInt64(t *testing.T) {
	runFunctionCases(t, HexInt64, []functionCase{
		newFunctionCase("test hex int64",
			wantColumn(types.T_varchar, []string{"FF", "D2632E7B3BBD", ""}, 2),
			inputColumn(types.T_int64, []int64{255, 231323423423421, 0}, 2)),
		{
			//TODO: Verify the multi-row case. Original code: https://github.com/m-schen/matrixone/blob/d2f81f4b9d843ecb749fa0277332b4150e1fd87f/pkg/sql/plan/function/builtin/unary/hex_test.go#L116
			info: "test hex int64 - multirow",
			inputs: []FunctionTestInput{
				int64Col(123, 234, 345),
			},
			expect: wantColumn(types.T_varchar, []string{"7B", "EA", "159"}),
		},
	})
}

// HexArray
func initHexArrayTestCase() []functionCase {

	arrayF32Cases := []struct {
		info  string
		data  [][]float32
		wants []string
	}{
		{
			info: "test encode - array_float32 to hex",
			data: [][]float32{
				{0.34881967306137085, 0.0028086076490581036, 0.5752133727073669},
				{0.95072953, 0.54392913, 0.30788785},
				{0.98972348, 0.61145728, 0.27879944},
				{0.37520402, 0.13316834, 0.94819581},
			},
			wants: []string{
				"7e98b23e9e10383b2f41133f",
				"0363733ff13e0b3f7aa39d3e",
				"855e7d3f77881c3fcdbe8e3e",
				"be1ac03e485d083ef6bc723f",
			},
		},
	}

	arrayF64Cases := []struct {
		info  string
		data  [][]float64
		wants []string
	}{
		{
			info: "test encode - array_float64 to hex",
			data: [][]float64{
				{0.34881967306137085, 0.0028086076490581036, 0.5752133727073669},
			},
			wants: []string{
				"000000c00f53d63f000000c01302673f000000e02568e23f",
			},
		},
	}

	var testInputs = make([]functionCase, 0, len(arrayF32Cases)+len(arrayF64Cases))

	for _, c := range arrayF32Cases {

		testInputs = append(testInputs, newFunctionCase(c.info,
			NewFunctionTestResult(types.T_text.ToType(), false, c.wants, []bool{}),
			NewFunctionTestInput(types.T_array_float32.ToType(), c.data, []bool{})))
	}

	for _, c := range arrayF64Cases {

		testInputs = append(testInputs, newFunctionCase(c.info,
			NewFunctionTestResult(types.T_text.ToType(), false, c.wants, []bool{}),
			NewFunctionTestInput(types.T_array_float64.ToType(), c.data, []bool{})))
	}

	return testInputs

}

func TestHexArray(t *testing.T) {
	runFunctionCases(t, HexArray, initHexArrayTestCase())
}

func TestMd5(t *testing.T) {
	runFunctionCases(t, Md5, []functionCase{
		newFunctionCase("test encode - string to md5",
			wantColumn(types.T_blob, []string{
				"d41d8cd98f00b204e9800998ecf8427e",
				"900150983cd24fb0d6963f7d28e17f72",
				"e2fc714c4727ee9395f324cd2e7f331f",
				"c7fa18a56de1b25123523e8475ceb311",
				"0671c72bd761b6ab47f5385798998780",
				"5eca9bd3eb07c006cd43ae48dfde7fd3",
			}),
			varcharCol("", "abc", "abcd", "abc\b", "abc\"d", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")),
	})
}

func TestUnhex(t *testing.T) {
	runFunctionCases(t, Unhex, []functionCase{
		newFunctionCase("test unhex",
			wantColumn(types.T_blob, []string{"abc", "a\nb", `a\nb`, "a\"b", "你好", "", "", ""}, 5, 7),
			inputColumn(types.T_varchar, []string{"616263", "610a62", "615c6e62", "612262", "e4bda0e5a5bd", "invalid", "", ""}, 7)),
		newFunctionCase("test encode - hex to blob",
			wantColumn(types.T_blob, []string{"", "abc", "a\nb", `a\nb`, "a\"b"}),
			varcharCol("", "616263", "610a62", "615c6e62", "612262")),
		newFunctionCase("test encode -  hex to blob(array_float32)",
			wantColumn(types.T_blob, []string{
				functionUtil.QuickBytesToStr(types.ArrayToBytes([]float32{0.34881967306137085, 0.0028086076490581036, 0.5752133727073669})),
				functionUtil.QuickBytesToStr(types.ArrayToBytes([]float32{0.95072953, 0.54392913, 0.30788785})),
				functionUtil.QuickBytesToStr(types.ArrayToBytes([]float32{0.98972348, 0.61145728, 0.27879944})),
				functionUtil.QuickBytesToStr(types.ArrayToBytes([]float32{0.37520402, 0.13316834, 0.94819581})),
			}),
			varcharCol(
				"7e98b23e9e10383b2f41133f",
				"0363733ff13e0b3f7aa39d3e",
				"855e7d3f77881c3fcdbe8e3e",
				"be1ac03e485d083ef6bc723f",
			)),
		newFunctionCase("test encode - hex to blob(array_float64)",
			wantColumn(types.T_blob, []string{
				functionUtil.QuickBytesToStr(types.ArrayToBytes([]float64{0.34881967306137085, 0.0028086076490581036, 0.5752133727073669})),
			}),
			varcharCol("000000c00f53d63f000000c01302673f000000e02568e23f")),
	})
}

// ToBase64
func initToBase64TestCase() []functionCase {
	regularCases := []struct {
		info  string
		data  []string
		wants []string
	}{
		{
			info:  "test encode - string to base64",
			data:  []string{"", "abc", "a\nb", `a\nb`, "a\"b"},
			wants: []string{"", "YWJj", "YQpi", "YVxuYg==", "YSJi"},
		},
	}

	var testInputs = make([]functionCase, 0, len(regularCases))
	for _, c := range regularCases {

		testInputs = append(testInputs, newFunctionCase(c.info,
			NewFunctionTestResult(types.T_text.ToType(), false, c.wants, []bool{}),
			NewFunctionTestInput(types.T_varchar.ToType(), c.data, []bool{})))
	}

	return testInputs

}

func TestToBase64(t *testing.T) {
	runFunctionCases(t, ToBase64, initToBase64TestCase())
}

// FromBase64
func initFromBase64TestCase() []functionCase {
	regularCases := []struct {
		info  string
		data  []string
		wants []string
	}{

		{
			info:  "test encode - base64 to blob",
			data:  []string{"", "YWJj", "YQpi", "YSJi"},
			wants: []string{"", "abc", "a\nb", "a\"b"},
		},
	}

	var testInputs = make([]functionCase, 0, len(regularCases))
	for _, c := range regularCases {

		testInputs = append(testInputs, newFunctionCase(c.info,
			NewFunctionTestResult(types.T_blob.ToType(), false, c.wants, []bool{}),
			NewFunctionTestInput(types.T_varchar.ToType(), c.data, []bool{})))
	}

	return testInputs

}

func TestFromBase64(t *testing.T) {
	runFunctionCases(t, FromBase64, initFromBase64TestCase())
}

func TestVecFromBase64(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// float32 roundtrip: encode [1.5, -2.25, 0, 3.14159] → base64, decode back
	f32 := []float32{1.5, -2.25, 0, 3.14159}
	b64 := types.ArrayToBase64(f32)

	tc := newFunctionCase("vecf32_from_base64 roundtrip",
		wantColumn(types.T_array_float32, [][]float32{f32}),
		varcharCol(b64))
	tc.check(t, proc, VecFromBase64[float32])

	// float64 roundtrip
	f64 := []float64{1.5, -2.25, 0, 3.141592653589793}
	b64 = types.ArrayToBase64(f64)

	tc = newFunctionCase("vecf64_from_base64 roundtrip",
		wantColumn(types.T_array_float64, [][]float64{f64}),
		varcharCol(b64))
	tc.check(t, proc, VecFromBase64[float64])
}

// TestVecFromBase64Narrow exercises VecFromBase64's narrow elemSize branches
// (int8=1, bf16/f16=2) and its error paths via the function-UT harness.
func TestVecFromBase64Narrow(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	mkInput := func(b64 string) []FunctionTestInput {
		return []FunctionTestInput{varcharCol(b64)}
	}
	runCase := func(in []FunctionTestInput, res FunctionTestResult, fn fEvalFn) (bool, string) {
		fcTC := NewFunctionTestCase(proc, in, res, fn)
		return fcTC.RunAndFree()
	}

	// int8 roundtrip (elemSize 1).
	i8 := []int8{1, -2, 127, -128}
	ok, info := runCase(mkInput(types.ArrayToBase64(i8)),
		wantColumn(types.T_array_int8, [][]int8{i8}), VecFromBase64[int8])
	require.Truef(t, ok, "vecint8 roundtrip: %s", info)

	// uint8 roundtrip (elemSize 1). Regression: with the uint8 case missing from
	// the decoder, elemSize was 0 and `n % elemSize` panicked (divide by zero).
	u8 := []uint8{0, 255, 128, 1}
	ok, info = runCase(mkInput(types.ArrayToBase64(u8)),
		wantColumn(types.T_array_uint8, [][]uint8{u8}), VecFromBase64[uint8])
	require.Truef(t, ok, "vecuint8 roundtrip: %s", info)

	// bf16 roundtrip (elemSize 2).
	bf := types.Float32ToBF16Slice([]float32{1.5, -2.25, 0, 8})
	ok, info = runCase(mkInput(types.ArrayToBase64(bf)),
		wantColumn(types.T_array_bf16, [][]types.BF16{bf}), VecFromBase64[types.BF16])
	require.Truef(t, ok, "vecbf16 roundtrip: %s", info)

	// f16 roundtrip.
	f16 := types.Float32ToFloat16Slice([]float32{1.5, -2.25, 0, 8})
	ok, info = runCase(mkInput(types.ArrayToBase64(f16)),
		wantColumn(types.T_array_float16, [][]types.Float16{f16}), VecFromBase64[types.Float16])
	require.Truef(t, ok, "vecf16 roundtrip: %s", info)

	// invalid base64 -> error.
	ok, info = runCase(mkInput("!!!not-base64!!!"),
		NewFunctionTestResult(types.T_array_int8.ToType(), true, [][]int8{nil}, nil), VecFromBase64[int8])
	require.Truef(t, ok, "invalid base64 should error: %s", info)

	// "AQID" decodes to 3 bytes, not a multiple of 2 (bf16 elemSize) -> error.
	ok, info = runCase(mkInput("AQID"),
		NewFunctionTestResult(types.T_array_bf16.ToType(), true, [][]types.BF16{nil}, nil), VecFromBase64[types.BF16])
	require.Truef(t, ok, "odd length should error: %s", info)
}

func TestValidatePasswordStrength(t *testing.T) {
	runFunctionCases(t, ValidatePasswordStrength, []functionCase{
		newFunctionCase("test validate_password_strength - weak password",
			wantColumn(types.T_int64, []int64{0}),
			varcharCol("weak")),
		newFunctionCase("test validate_password_strength - medium password",
			wantColumn(types.T_int64, []int64{50}),
			varcharCol("Password123")),
		newFunctionCase("test validate_password_strength - strong password",
			wantColumn(types.T_int64, []int64{100}),
			varcharCol("Password123!")),
		newFunctionCase("test validate_password_strength - very strong password",
			wantColumn(types.T_int64, []int64{100}),
			varcharCol("VeryStrongP@ssw0rd123!")),
		newFunctionCase("test validate_password_strength - empty string",
			wantColumn(types.T_int64, []int64{0}),
			varcharCol("")),
		newFunctionCase("test validate_password_strength - null input",
			wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_varchar, []string{"password"}, 0)),
		newFunctionCase("test validate_password_strength - short password",
			wantColumn(types.T_int64, []int64{0}),
			varcharCol("abc")),
		newFunctionCase("test validate_password_strength - only lowercase",
			wantColumn(types.T_int64, []int64{25}),
			varcharCol("password123")),
	})
}

func TestBlobLength(t *testing.T) {
	runFunctionCases(t, Length, []functionCase{
		newFunctionCase("test length blob", wantColumn(types.T_int64, []int64{8, 0}),
			NewFunctionTestInput(types.T_blob.ToType(),
				//TODO: verify: Passing String instead of []byte. Original Code: https://github.com/m-schen/matrixone/blob/d2f81f4b9d843ecb749fa0277332b4150e1fd87f/pkg/sql/plan/function/builtin/unary/length_test.go#L117
				[]string{"12345678", ""}, nil)),
	})
}

func TestLength(t *testing.T) {
	runFunctionCases(t, Length, []functionCase{
		{
			//TODO: verify if makevector can be represented like this. Original Code: https://github.com/m-schen/matrixone/blob/d2f81f4b9d843ecb749fa0277332b4150e1fd87f/pkg/sql/plan/function/builtin/unary/length_test.go#L51
			info:   "test length varchar",
			inputs: []FunctionTestInput{varcharCol("abcdefghijklm")},
			expect: wantColumn(types.T_int64, []int64{13}),
		},
		{
			//TODO: verify if makevector can be represented like this. Original Code: https://github.com/m-schen/matrixone/blob/d2f81f4b9d843ecb749fa0277332b4150e1fd87f/pkg/sql/plan/function/builtin/unary/length_test.go#L58
			info:   "test length char",
			inputs: []FunctionTestInput{inputColumn(types.T_char, []string{"abcdefghijklm"})},
			expect: wantColumn(types.T_int64, []int64{13}),
		},
		{
			//TODO: Previously T_Text was not added. Original code: https://github.com/m-schen/matrixone/blob/d2f81f4b9d843ecb749fa0277332b4150e1fd87f/pkg/sql/plan/function/builtin/unary/length_test.go#L71
			info:   "test length text",
			inputs: []FunctionTestInput{inputColumn(types.T_text, []string{"abcdefghijklm"})},
			expect: wantColumn(types.T_int64, []int64{13}),
		},
	})
}

// LengthUTF8

func TestLengthUTF8(t *testing.T) {
	runFunctionCases(t, LengthUTF8, []functionCase{
		newFunctionCase("test lengthutf8",
			wantColumn(types.T_uint64, []uint64{
				3,
				0,
				3,
				5,
				4,
				24,
				29,
				2,
				8,
				4,
				7,
				6,
				6,
				1,
				1,
				1,
				1,
				1,
				1,
				1,
				1,
				1,
				2,
				2,
				2,
				4,
				2,
				10,
			}),
			varcharCol(
				"abc",
				"",
				"   ",
				"中国123",
				"abc😄",
				"中国中国中国中国中国中国中国中国中国中国1234",
				"中国中国中国中国中国中国中国中国中国中国1234😄ggg!",
				"你好",
				"français",
				"にほんご",
				"Español",
				"123456",
				"андрей",
				"\\",
				string(rune(0x0c)),
				string('"'),
				string('\a'),
				string('\b'),
				string('\t'),
				string('\n'),
				string('\r'),
				string(rune(0x10)),
				"你好",
				"再见",
				"今天",
				"日期时间",
				"明天",
				"\n\t\r\b"+string(rune(0))+"\\_\\%\\",
			)),
	})
}

func TestLengthBinary(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, typ := range []types.Type{
		types.T_binary.ToType(),
		types.T_varbinary.ToType(),
		types.T_blob.ToType(),
	} {
		input := NewFunctionTestInput(
			typ,
			[]string{"你好", "", string([]byte{0xff, 0xfe, 0xfd}), "ignored"},
			[]bool{false, false, false, true},
		)
		expected := wantColumn(types.T_uint64, []uint64{6, 0, 3, 0}, 3)
		testCase := NewFunctionTestCase(proc, []FunctionTestInput{input}, expected, LengthBinary)
		success, info := testCase.RunAndFree()
		require.True(t, success, fmt.Sprintf("type is '%s', err info is '%s'", typ, info))
	}
}

// Ltrim

func TestLtrim(t *testing.T) {
	runFunctionCases(t, Ltrim, []functionCase{
		newFunctionCase("test ltrim",
			wantColumn(types.T_varchar, []string{"123", "123", "123 ", "8 ", "8 a ", ""}, 5),
			inputColumn(types.T_varchar, []string{" 123", "  123", "123 ", " 8 ", " 8 a ", ""}, 5)),
	})
}

// Rtrim

func TestRtrim(t *testing.T) {
	runFunctionCases(t, Rtrim, []functionCase{
		newFunctionCase("test rtrim",
			wantColumn(types.T_varchar, []string{
				"barbar",
				"MySQL",
				"a",
				"  20.06",
				"  right",
				"你好",
				"2017-06-15",
				"2017-06-15",

				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"あいうえお",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"龔龖龗龞龡",
				"2017-06-15",
				"2019-06-25",
				"    2019-06-25",
				"   2019-06-25",
				"    2012-10-12",
				"   2004-04-24.",
				"   2008-12-04.",
				"    2012-03-23.",
				"    2013-04-30",
				"  1994-10-04",
				"   2018-06-04",
				" 2012-10-12",
				"1241241^&@%#^*^!@#&*(!&",
				" 123",
			}),
			varcharCol(
				"barbar   ",
				"MySQL",
				"a",
				"  20.06 ",
				"  right  ",
				"你好  ",
				"2017-06-15   ",
				"2017-06-15        ",

				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ ",
				"ｱｲｳｴｵ  ",
				"ｱｲｳｴｵ   ",
				"ｱｲｳｴｵ ",
				"ｱｲｳｴｵ    ",
				"ｱｲｳｴｵ      ",
				"あいうえお",
				"あいうえお ",
				"あいうえお  ",
				"あいうえお   ",
				"あいうえお",
				"あいうえお ",
				"あいうえお   ",
				"龔龖龗龞龡",
				"龔龖龗龞龡 ",
				"龔龖龗龞龡  ",
				"龔龖龗龞龡   ",
				"龔龖龗龞龡",
				"龔龖龗龞龡 ",
				"龔龖龗龞龡   ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ ",
				"ｱｲｳｴｵ  ",
				"ｱｲｳｴｵ   ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ  ",
				"ｱｲｳｴｵ    ",
				"あいうえお",
				"あいうえお ",
				"あいうえお  ",
				"あいうえお   ",
				"あいうえお",
				"あいうえお  ",
				"あいうえお     ",
				"龔龖龗龞龡",
				"龔龖龗龞龡 ",
				"龔龖龗龞龡  ",
				"龔龖龗龞龡   ",
				"龔龖龗龞龡",
				"龔龖龗龞龡 ",
				"龔龖龗龞龡  ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ ",
				"ｱｲｳｴｵ  ",
				"ｱｲｳｴｵ   ",
				"ｱｲｳｴｵ",
				"ｱｲｳｴｵ ",
				"ｱｲｳｴｵ  ",
				"あいうえお",
				"あいうえお ",
				"あいうえお  ",
				"あいうえお   ",
				"あいうえお",
				"あいうえお  ",
				"あいうえお    ",
				"龔龖龗龞龡",
				"龔龖龗龞龡 ",
				"龔龖龗龞龡  ",
				"龔龖龗龞龡   ",
				"龔龖龗龞龡",
				"龔龖龗龞龡  ",
				"龔龖龗龞龡      ",
				"2017-06-15    ",
				"2019-06-25    ",
				"    2019-06-25  ",
				"   2019-06-25   ",
				"    2012-10-12   ",
				"   2004-04-24.   ",
				"   2008-12-04.  ",
				"    2012-03-23.   ",
				"    2013-04-30  ",
				"  1994-10-04  ",
				"   2018-06-04  ",
				" 2012-10-12  ",
				"1241241^&@%#^*^!@#&*(!&    ",
				" 123 ",
			)),
	})
}

// Reverse

func TestReverse(t *testing.T) {
	runFunctionCases(t, Reverse, []functionCase{
		{
			//TODO: How to handle ScalarNulls. Original code: https://github.com/m-schen/matrixone/blob/6715c45c2f6e2b15808b10a21fafc17d03a8ae0b/pkg/sql/plan/function/builtin/unary/reverse_test.go#L75
			info: "test reverse",
			inputs: []FunctionTestInput{varcharCol(
				"abc",
				"abcd",
				"hello",
				"ｱｲｳｴｵ",
				"あいうえお",
				"龔龖龗龞龡",
				"你好",
				"再 见",
				"bcd",
				"def",
				"xyz",
				"1a1",
				"2012",
				"@($)@($#)_@(#",
				"2023-04-24",
				"10:03:23.021412",
				"sdfad  ",
			)},
			expect: wantColumn(types.T_varchar, []string{
				"cba",
				"dcba",
				"olleh",
				"ｵｴｳｲｱ",
				"おえういあ",
				"龡龞龗龖龔",
				"好你",
				"见 再",
				"dcb",
				"fed",
				"zyx",
				"1a1",
				"2102",
				"#(@_)#$(@)$(@",
				"42-40-3202",
				"214120.32:30:01",
				"  dafds",
			}),
		},
	})
}

// Oct

func checkOctInteger[T types.Ints | types.UInts](t *testing.T, oid types.T, values []T, want ...string) {
	t.Helper()
	decimals := make([]types.Decimal128, len(want))
	for i, text := range want {
		value, _, err := types.Parse128(text)
		require.NoError(t, err)
		decimals[i] = value
	}
	proc := testutil.NewProcess(t)
	defer proc.Free()
	fc := NewFunctionTestCase(proc,
		[]FunctionTestInput{NewFunctionTestInput(oid.ToType(), values, nil)},
		NewFunctionTestResult(types.T_decimal128.ToType(), false, decimals, nil), Oct[T])
	ok, info := fc.RunAndFree()
	require.True(t, ok, "%s", info)
}

func TestOctUint8(t *testing.T) {
	checkOctInteger(t, types.T_uint8, []uint8{12, 99, 100, 255},
		"14", "143", "144", "377")
}

func TestOctUint16(t *testing.T) {
	checkOctInteger(t, types.T_uint16, []uint16{12, 99, 100, 255, 1024, 10000, 65535},
		"14", "143", "144", "377", "2000", "23420", "177777")
}

func TestOctUint32(t *testing.T) {
	checkOctInteger(t, types.T_uint32, []uint32{12, 99, 100, 255, 1024, 10000, 65535, 4294967295},
		"14", "143", "144", "377", "2000", "23420", "177777", "37777777777")
}

func TestOctUint64(t *testing.T) {
	checkOctInteger(t, types.T_uint64, []uint64{12, 99, 100, 255, 1024, 10000, 65535, 4294967295, 18446744073709551615},
		"14", "143", "144", "377", "2000", "23420", "177777", "37777777777", "1777777777777777777777")
}

func TestOctInt8(t *testing.T) {
	checkOctInteger(t, types.T_int8, []int8{-128, -1, 127},
		"1777777777777777777600", "1777777777777777777777", "177")
}

func TestOctInt16(t *testing.T) {
	checkOctInteger(t, types.T_int16, []int16{-32768},
		"1777777777777777700000")
}

func TestOctInt32(t *testing.T) {
	checkOctInteger(t, types.T_int32, []int32{-2147483648},
		"1777777777760000000000")
}

func TestOctInt64(t *testing.T) {
	checkOctInteger(t, types.T_int64, []int64{-9223372036854775808},
		"1000000000000000000000")
}

// TestOctDate tests OCT function with DATE type
func TestOctDate(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Test case: OCT(DATE_SUB('2007-08-03', INTERVAL 1 DAY))
	// Expected: 3727 (octal representation of days since epoch)
	testCases := []struct {
		name     string
		dateStr  string
		expected string // Expected octal string representation
	}{
		{
			name:     "OCT with DATE '2007-08-02'",
			dateStr:  "2007-08-02",
			expected: "3727", // This should match MySQL's OCT(DATE_SUB('2007-08-03', INTERVAL 1 DAY))
		},
		{
			name:     "OCT with DATE '2007-08-03'",
			dateStr:  "2007-08-03",
			expected: "3727", // This should match MySQL's OCT(DATE('2007-08-03')) - same year as 2007-08-02
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Parse the date
			date, err := types.ParseDateCast(tc.dateStr)
			require.NoError(t, err)

			// Create input vector
			ivecs := make([]*vector.Vector, 1)
			ivecs[0], err = vector.NewConstFixed(types.T_date.ToType(), date, 1, proc.Mp())
			require.NoError(t, err)

			// Create result vector
			result := vector.NewFunctionResultWrapper(types.T_decimal128.ToType(), proc.Mp())

			// Initialize result vector
			err = result.PreExtendAndReset(1)
			require.NoError(t, err)

			// Call OctDate
			err = OctDate(ivecs, result, proc, 1, nil)
			require.NoError(t, err)

			// Verify result
			resultVec := result.GetResultVector()
			require.False(t, resultVec.GetNulls().Contains(0), "Result should not be NULL")

			decParam := vector.GenerateFunctionFixedTypeParameter[types.Decimal128](resultVec)
			resultDec, null := decParam.GetValue(0)
			require.False(t, null, "Result should not be null")

			// Convert decimal128 to string and verify it matches expected octal
			resultStr := resultDec.Format(0)
			// FIXED: Now we verify the exact value matches MySQL's expected result
			// MySQL behavior: OCT(DATE) returns octal of days since epoch
			require.Equal(t, tc.expected, resultStr, "OCT result should match MySQL's expected value (octal of days)")

			// Cleanup
			for _, v := range ivecs {
				if v != nil {
					v.Free(proc.Mp())
				}
			}
			if result != nil {
				result.Free()
			}
		})
	}
}

// TestOctDatetime tests OCT function with DATETIME type
func TestOctDatetime(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Test case: OCT(DATE_SUB('2007-08-03 17:33:00', INTERVAL 1 MINUTE))
	// Expected: 3727 (octal representation of microseconds since epoch)
	testCases := []struct {
		name     string
		dtStr    string
		expected string // Expected octal string representation (approximate)
	}{
		{
			name:     "OCT with DATETIME '2007-08-02 23:59:00'",
			dtStr:    "2007-08-02 23:59:00",
			expected: "3727", // This should match MySQL's OCT(DATE_SUB('2007-08-03', INTERVAL 1 MINUTE))
		},
		{
			name:     "OCT with DATETIME '2007-08-03 17:33:00'",
			dtStr:    "2007-08-03 17:33:00",
			expected: "3727", // This should match MySQL's OCT(DATETIME('2007-08-03')) - same year as 2007-08-02
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Parse the datetime
			dt, err := types.ParseDatetime(tc.dtStr, 6)
			require.NoError(t, err)

			// Create input vector
			ivecs := make([]*vector.Vector, 1)
			ivecs[0], err = vector.NewConstFixed(types.T_datetime.ToType(), dt, 1, proc.Mp())
			require.NoError(t, err)

			// Create result vector
			result := vector.NewFunctionResultWrapper(types.T_decimal128.ToType(), proc.Mp())

			// Initialize result vector
			err = result.PreExtendAndReset(1)
			require.NoError(t, err)

			// Call OctDatetime
			err = OctDatetime(ivecs, result, proc, 1, nil)
			require.NoError(t, err)

			// Verify result
			resultVec := result.GetResultVector()
			require.False(t, resultVec.GetNulls().Contains(0), "Result should not be NULL")

			decParam := vector.GenerateFunctionFixedTypeParameter[types.Decimal128](resultVec)
			resultDec, null := decParam.GetValue(0)
			require.False(t, null, "Result should not be null")

			// Convert decimal128 to string and verify it matches expected octal
			resultStr := resultDec.Format(0)
			// FIXED: Now we verify the exact value matches MySQL's expected result
			// MySQL behavior: OCT(DATETIME) returns octal of days since epoch, not microseconds
			require.Equal(t, tc.expected, resultStr, "OCT result should match MySQL's expected value (octal of days, not microseconds)")

			// Cleanup
			for _, v := range ivecs {
				if v != nil {
					v.Free(proc.Mp())
				}
			}
			if result != nil {
				result.Free()
			}
		})
	}
}

// TestOctString tests OCT function with string types (varchar, char, text)
// This covers the case where DATE_SUB returns a string and OCT needs to parse it
func TestOctString(t *testing.T) {
	proc := testutil.NewProcess(t)

	testCases := []struct {
		name     string
		inputStr string
		expected string // Expected octal string representation
		desc     string
	}{
		{
			name:     "OCT with DATETIME string '2007-08-02 23:59:00'",
			inputStr: "2007-08-02 23:59:00",
			expected: "3727", // OCT(DATE_SUB('2007-08-03', INTERVAL 1 MINUTE)) should return 3727
			desc:     "OCT(DATE_SUB('2007-08-03', INTERVAL 1 MINUTE)) returns string, OCT should parse it and return days octal",
		},
		{
			name:     "OCT with DATE string '2007-08-02'",
			inputStr: "2007-08-02",
			expected: "3727", // OCT(DATE_SUB('2007-08-03', INTERVAL 1 DAY)) should return 3727
			desc:     "OCT(DATE_SUB('2007-08-03', INTERVAL 1 DAY)) returns string, OCT should parse it and return days octal",
		},
		{
			name:     "OCT with DATETIME string with microseconds '2007-08-02 23:59:00.123456'",
			inputStr: "2007-08-02 23:59:00.123456",
			expected: "3727", // Should return days octal, not microseconds octal
			desc:     "OCT should handle datetime strings with fractional seconds and return days octal",
		},
		{
			name:     "OCT with integer string '12345'",
			inputStr: "12345",
			expected: "30071", // Octal representation of 12345
			desc:     "OCT should handle integer strings",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Create input vector with string type
			ivecs := make([]*vector.Vector, 1)
			var err error
			ivecs[0], err = vector.NewConstBytes(types.T_varchar.ToType(), []byte(tc.inputStr), 1, proc.Mp())
			require.NoError(t, err)

			// Create result vector
			result := vector.NewFunctionResultWrapper(types.T_decimal128.ToType(), proc.Mp())

			// Initialize result vector
			err = result.PreExtendAndReset(1)
			require.NoError(t, err)

			// Call OctString
			err = OctString(ivecs, result, proc, 1, nil)
			require.NoError(t, err, tc.desc)

			// Verify result
			resultVec := result.GetResultVector()
			require.False(t, resultVec.GetNulls().Contains(0), "Result should not be NULL for valid input: %s", tc.desc)

			decParam := vector.GenerateFunctionFixedTypeParameter[types.Decimal128](resultVec)
			resultDec, null := decParam.GetValue(0)
			require.False(t, null, "Result should not be null: %s", tc.desc)

			// Convert decimal128 to string and verify it matches expected octal
			resultStr := resultDec.Format(0)
			// FIXED: Now we verify the exact value matches MySQL's expected result
			require.Equal(t, tc.expected, resultStr, "OCT result should match MySQL's expected value: %s", tc.desc)

			// Cleanup
			for _, v := range ivecs {
				if v != nil {
					v.Free(proc.Mp())
				}
			}
			if result != nil {
				result.Free()
			}
		})
	}

	// Test error case: invalid string that can't be parsed
	t.Run("OCT with invalid string", func(t *testing.T) {
		ivecs := make([]*vector.Vector, 1)
		var err error
		ivecs[0], err = vector.NewConstBytes(types.T_varchar.ToType(), []byte("invalid-date-string"), 1, proc.Mp())
		require.NoError(t, err)

		result := vector.NewFunctionResultWrapper(types.T_decimal128.ToType(), proc.Mp())
		err = result.PreExtendAndReset(1)
		require.NoError(t, err)

		// Call OctString - should return error for invalid input
		err = OctString(ivecs, result, proc, 1, nil)
		require.Error(t, err, "OCT should return error for invalid string input")
		require.Contains(t, err.Error(), "function oct", "Error message should mention function oct")

		// Cleanup
		for _, v := range ivecs {
			if v != nil {
				v.Free(proc.Mp())
			}
		}
		if result != nil {
			result.Free()
		}
	})

	// Test T_text type (overloadId: 14)
	t.Run("OCT with T_text type", func(t *testing.T) {
		testCases := []struct {
			name     string
			inputStr string
			expected string
			desc     string
		}{
			{
				name:     "OCT with T_text DATETIME string",
				inputStr: "2007-08-02 23:59:00",
				expected: "3727",
				desc:     "OCT should handle T_text type with DATETIME string",
			},
			{
				name:     "OCT with T_text DATE string",
				inputStr: "2007-08-02",
				expected: "3727",
				desc:     "OCT should handle T_text type with DATE string",
			},
			{
				name:     "OCT with T_text integer string",
				inputStr: "12345",
				expected: "30071",
				desc:     "OCT should handle T_text type with integer string",
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				// Create input vector with T_text type
				ivecs := make([]*vector.Vector, 1)
				var err error
				ivecs[0], err = vector.NewConstBytes(types.T_text.ToType(), []byte(tc.inputStr), 1, proc.Mp())
				require.NoError(t, err)

				// Create result vector
				result := vector.NewFunctionResultWrapper(types.T_decimal128.ToType(), proc.Mp())

				// Initialize result vector
				err = result.PreExtendAndReset(1)
				require.NoError(t, err)

				// Call OctString
				err = OctString(ivecs, result, proc, 1, nil)
				require.NoError(t, err, tc.desc)

				// Verify result
				resultVec := result.GetResultVector()
				require.False(t, resultVec.GetNulls().Contains(0), "Result should not be NULL for valid input: %s", tc.desc)

				decParam := vector.GenerateFunctionFixedTypeParameter[types.Decimal128](resultVec)
				resultDec, null := decParam.GetValue(0)
				require.False(t, null, "Result should not be null: %s", tc.desc)

				// Convert decimal128 to string and verify it matches expected octal
				resultStr := resultDec.Format(0)
				require.Equal(t, tc.expected, resultStr, "OCT result should match expected value: %s", tc.desc)

				// Cleanup
				for _, v := range ivecs {
					if v != nil {
						v.Free(proc.Mp())
					}
				}
				if result != nil {
					result.Free()
				}
			})
		}

		// Test error case with T_text type
		t.Run("OCT with T_text invalid string", func(t *testing.T) {
			ivecs := make([]*vector.Vector, 1)
			var err error
			ivecs[0], err = vector.NewConstBytes(types.T_text.ToType(), []byte("invalid-date-string"), 1, proc.Mp())
			require.NoError(t, err)

			result := vector.NewFunctionResultWrapper(types.T_decimal128.ToType(), proc.Mp())
			err = result.PreExtendAndReset(1)
			require.NoError(t, err)

			// Call OctString - should return error for invalid input
			err = OctString(ivecs, result, proc, 1, nil)
			require.Error(t, err, "OCT should return error for invalid T_text input")
			require.Contains(t, err.Error(), "function oct", "Error message should mention function oct")

			// Cleanup
			for _, v := range ivecs {
				if v != nil {
					v.Free(proc.Mp())
				}
			}
			if result != nil {
				result.Free()
			}
		})
	})
}

func TestDecode(t *testing.T) {
	runFunctionCases(t, Decode, initDecodeTestCase())
}

func initDecodeTestCase() []functionCase {
	regularCases := []struct {
		info  string
		data  []string
		keys  []string
		wants []string
	}{
		{
			info: "test decode - simple text",
			data: []string{
				"",
				"MatrixOne",
				"MatrixOne",
				"MatrixOne123",
				"MatrixOne#%$%^",
				"MatrixOne",
				"分布式データベース",
				"MatrixOne",
				"MatrixOne数据库",
			},
			keys: []string{
				"",
				"1234567890123456",
				"asdfjasfwefjfjkj",
				"123456789012345678901234",
				"*^%YTu1234567",
				"",
				"pass1234@#$%%^^&",
				"密匙",
				"数据库passwd12345667",
			},
			wants: []string{
				"",
				"973F9E44B6330489C7",
				"BDE957D76C42800E16",
				"928248DD2211D7DB886AD0FE",
				"A5A0BE100EB06512E4422A51DC9C",
				"549D65E48BD9A29CE9",
				"D1D6913ED82E228022A08CD2DCB8869118819FECFE2008176625BB",
				"6B406CBF644FCB9BCA",
				"34B8B67B8C4EDF31009142BC6346E3C32B0C",
			},
		},
	}

	var testInputs = make([]functionCase, 0, len(regularCases))
	for _, c := range regularCases {
		realWants := make([]string, len(c.wants))
		for i, want := range c.wants {
			bytes, err := hex.DecodeString(want)
			if err != nil {
				fmt.Printf("decode string error: %v", err)
			}

			realWants[i] = string(bytes)
		}
		testInputs = append(testInputs, newFunctionCase(c.info,
			NewFunctionTestResult(types.T_blob.ToType(), false, realWants, []bool{}),
			NewFunctionTestInput(types.T_blob.ToType(), c.data, []bool{}),
			NewFunctionTestInput(types.T_varchar.ToType(), c.keys, []bool{})))
	}

	return testInputs
}

func TestEncode(t *testing.T) {
	runFunctionCases(t, Encode, initEncodeTestCase())
}

func initEncodeTestCase() []functionCase {
	regularCases := []struct {
		info  string
		data  []string
		keys  []string
		wants []string
	}{
		{
			info: "test encode - simple text",
			data: []string{
				"",
				"MatrixOne",
				"MatrixOne",
				"MatrixOne123",
				"MatrixOne#%$%^",
				"MatrixOne",
				"分布式データベース",
				"MatrixOne",
				"MatrixOne数据库",
			},
			keys: []string{
				"",
				"1234567890123456",
				"asdfjasfwefjfjkj",
				"123456789012345678901234",
				"*^%YTu1234567",
				"",
				"pass1234@#$%%^^&",
				"密匙",
				"数据库passwd12345667",
			},
			wants: []string{
				"",
				"973F9E44B6330489C7",
				"BDE957D76C42800E16",
				"928248DD2211D7DB886AD0FE",
				"A5A0BE100EB06512E4422A51DC9C",
				"549D65E48BD9A29CE9",
				"D1D6913ED82E228022A08CD2DCB8869118819FECFE2008176625BB",
				"6B406CBF644FCB9BCA",
				"34B8B67B8C4EDF31009142BC6346E3C32B0C",
			},
		},
	}

	var testInputs = make([]functionCase, 0, len(regularCases))
	for _, c := range regularCases {
		realWants := make([]string, len(c.wants))
		for i, want := range c.wants {
			bytes, err := hex.DecodeString(want)
			if err != nil {
				fmt.Printf("decode string error: %v", err)
			}

			realWants[i] = string(bytes)
		}
		testInputs = append(testInputs, newFunctionCase(c.info,
			NewFunctionTestResult(types.T_blob.ToType(), false, realWants, []bool{}),
			NewFunctionTestInput(types.T_varchar.ToType(), c.data, []bool{}),
			NewFunctionTestInput(types.T_varchar.ToType(), c.keys, []bool{})))
	}

	return testInputs
}

// Month

func initDateToMonthTestCase() []functionCase {
	d1, _ := types.ParseDateCast("2004-04-03")
	d2, _ := types.ParseDateCast("2004-08-03")
	d3, _ := types.ParseDateCast("2004-01-03")
	return []functionCase{
		newFunctionCase("test date to month", wantColumn(types.T_uint8, []uint8{4, 8, 1}),
			inputColumn(types.T_date, []types.Date{d1, d2, d3})),
	}
}

func TestDateToMonth(t *testing.T) {
	runFunctionCases(t, DateToMonth, initDateToMonthTestCase())
}

func initDateTimeToMonthTestCase() []functionCase {
	d1, _ := types.ParseDatetime("2004-04-03 13:11:10", 6)
	d2, _ := types.ParseDatetime("1999-08-05 11:01:02", 6)
	d3, _ := types.ParseDatetime("2004-01-03 23:15:08", 6)
	return []functionCase{
		newFunctionCase("test datetime to month", wantColumn(types.T_uint8, []uint8{4, 8, 1}),
			inputColumn(types.T_datetime, []types.Datetime{d1, d2, d3})),
	}
}

func TestDateTimeToMonth(t *testing.T) {
	runFunctionCases(t, DatetimeToMonth, initDateTimeToMonthTestCase())
}

func TestDateStringToMonth(t *testing.T) {
	runFunctionCases(t, DateStringToMonth, []functionCase{
		newFunctionCase("test datestring to month",
			wantColumn(types.T_uint8, []uint8{4, 11, 7, 2}),
			varcharCol("2014-04-03", "2009-11-03", "2012-07-03", "2012-02-03 18:23:15")),
	})
}

// QUARTER

func initDateToQuarterTestCase() []functionCase {
	// Q1: Jan, Feb, Mar
	d1, _ := types.ParseDateCast("2024-01-15") // Q1
	d2, _ := types.ParseDateCast("2024-02-15") // Q1
	d3, _ := types.ParseDateCast("2024-03-15") // Q1
	// Q2: Apr, May, Jun
	d4, _ := types.ParseDateCast("2024-04-15") // Q2
	d5, _ := types.ParseDateCast("2024-05-15") // Q2
	d6, _ := types.ParseDateCast("2024-06-15") // Q2
	// Q3: Jul, Aug, Sep
	d7, _ := types.ParseDateCast("2024-07-15") // Q3
	d8, _ := types.ParseDateCast("2024-08-15") // Q3
	d9, _ := types.ParseDateCast("2024-09-15") // Q3
	// Q4: Oct, Nov, Dec
	d10, _ := types.ParseDateCast("2024-10-15") // Q4
	d11, _ := types.ParseDateCast("2024-11-15") // Q4
	d12, _ := types.ParseDateCast("2024-12-20") // Q4 (user's test case)

	return []functionCase{
		newFunctionCase("test date to quarter - all quarters",
			wantColumn(types.T_uint8, []uint8{1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4}),
			inputColumn(types.T_date, []types.Date{d1, d2, d3, d4, d5, d6, d7, d8, d9, d10, d11, d12})),
		newFunctionCase("test date to quarter - null", wantColumn(types.T_uint8, []uint8{0}, 0),
			inputColumn(types.T_date, []types.Date{d1}, 0)),
	}
}

func TestDateToQuarter(t *testing.T) {
	runFunctionCases(t, DateToQuarter, initDateToQuarterTestCase())
}

func initDateTimeToQuarterTestCase() []functionCase {
	// Q1: Jan, Feb, Mar
	d1, _ := types.ParseDatetime("2024-01-15 10:30:45", 6) // Q1
	d2, _ := types.ParseDatetime("2024-02-15 10:30:45", 6) // Q1
	d3, _ := types.ParseDatetime("2024-03-15 10:30:45", 6) // Q1
	// Q2: Apr, May, Jun
	d4, _ := types.ParseDatetime("2024-04-15 10:30:45", 6) // Q2
	d5, _ := types.ParseDatetime("2024-05-15 10:30:45", 6) // Q2
	d6, _ := types.ParseDatetime("2024-06-15 10:30:45", 6) // Q2
	// Q3: Jul, Aug, Sep
	d7, _ := types.ParseDatetime("2024-07-15 10:30:45", 6) // Q3
	d8, _ := types.ParseDatetime("2024-08-15 10:30:45", 6) // Q3
	d9, _ := types.ParseDatetime("2024-09-15 10:30:45", 6) // Q3
	// Q4: Oct, Nov, Dec
	d10, _ := types.ParseDatetime("2024-10-15 10:30:45", 6) // Q4
	d11, _ := types.ParseDatetime("2024-11-15 10:30:45", 6) // Q4
	d12, _ := types.ParseDatetime("2024-12-20 10:30:45", 6) // Q4

	return []functionCase{
		newFunctionCase("test datetime to quarter - all quarters",
			wantColumn(types.T_uint8, []uint8{1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4}),
			inputColumn(types.T_datetime, []types.Datetime{d1, d2, d3, d4, d5, d6, d7, d8, d9, d10, d11, d12})),
		newFunctionCase("test datetime to quarter - null",
			wantColumn(types.T_uint8, []uint8{0}, 0),
			inputColumn(types.T_datetime, []types.Datetime{d1}, 0)),
	}
}

func TestDateTimeToQuarter(t *testing.T) {
	runFunctionCases(t, DatetimeToQuarter, initDateTimeToQuarterTestCase())
}

// Year

func initDateToYearTestCase() []functionCase {
	d1, _ := types.ParseDateCast("2004-04-03")
	d2, _ := types.ParseDateCast("2014-08-03")
	d3, _ := types.ParseDateCast("2008-01-03")
	return []functionCase{
		newFunctionCase("test date to year", wantColumn(types.T_int64, []int64{2004, 2014, 2008}),
			inputColumn(types.T_date, []types.Date{d1, d2, d3})),
	}
}

func TestDateToYear(t *testing.T) {
	runFunctionCases(t, DateToYear, initDateToYearTestCase())
}

func initDateTimeToYearTestCase() []functionCase {
	d1, _ := types.ParseDatetime("2004-04-03 13:11:10", 6)
	d2, _ := types.ParseDatetime("1999-08-05 11:01:02", 6)
	d3, _ := types.ParseDatetime("2004-01-03 23:15:08", 6)
	return []functionCase{
		newFunctionCase("test datetime to year",
			wantColumn(types.T_int64, []int64{2004, 1999, 2004}),
			inputColumn(types.T_datetime, []types.Datetime{d1, d2, d3})),
	}
}

func TestDateTimeToYear(t *testing.T) {
	runFunctionCases(t, DatetimeToYear, initDateTimeToYearTestCase())
}

func TestDateStringToYear(t *testing.T) {
	runFunctionCases(t, DateStringToYear, []functionCase{
		newFunctionCase("test datestring to year",
			wantColumn(types.T_int64, []int64{2014, 2009, 2012, 2012}),
			varcharCol("2014-04-03", "2009-11-03", "2012-07-03", "2012-02-03 18:23:15")),
	})
}

// Week

func initDateToWeekTestCase() []functionCase {
	d11, _ := types.ParseDateCast("2003-12-30")
	d12, _ := types.ParseDateCast("2004-01-02")
	d13, _ := types.ParseDateCast("2004-12-31")
	d14, _ := types.ParseDateCast("2005-01-01")

	d21, _ := types.ParseDateCast("2001-02-16")
	d22, _ := types.ParseDateCast("2012-06-18")
	d23, _ := types.ParseDateCast("2015-09-25")
	d24, _ := types.ParseDateCast("2022-12-05")
	return []functionCase{
		{
			info: "test date to week - first and last week",
			inputs: []FunctionTestInput{
				inputColumn(types.T_date, []types.Date{d11, d12, d13, d14}),
			},
			// Mode 0 (default): Week starts on Sunday, range 0-53
			expect: wantColumn(types.T_uint8, []uint8{52, 0, 52, 0}),
		},
		{
			info: "test date to week - normal",
			inputs: []FunctionTestInput{
				inputColumn(types.T_date, []types.Date{d21, d22, d23, d24}),
			},
			// Mode 0 (default): Week starts on Sunday, range 0-53
			expect: wantColumn(types.T_uint8, []uint8{6, 25, 38, 49}),
		},
		newFunctionCase("test date to week - null", wantColumn(types.T_uint8, []uint8{0}, 0),
			inputColumn(types.T_date, []types.Date{d11}, 0)),
		//TODO: Ignoring Scalar Nulls: Original code:https://github.com/m-schen/matrixone/blob/749eb739130decdbbf3dcc3dd5b21f656620edd9/pkg/sql/plan/function/builtin/unary/week_test.go#L52
	}
}

func TestDateToWeek(t *testing.T) {
	runFunctionCases(t, DateToWeek, initDateToWeekTestCase())
}

// WeekOfYear

func initDateToWeekOfYearTestCase() []functionCase {
	d11, _ := types.ParseDateCast("2008-02-20")
	d12, _ := types.ParseDateCast("2008-01-01")
	d13, _ := types.ParseDateCast("2008-12-31")
	d14, _ := types.ParseDateCast("2009-01-01")

	d21, _ := types.ParseDateCast("2003-12-30")
	d22, _ := types.ParseDateCast("2004-01-02")
	d23, _ := types.ParseDateCast("2004-12-31")
	d24, _ := types.ParseDateCast("2005-01-01")

	d31, _ := types.ParseDateCast("2001-02-16")
	d32, _ := types.ParseDateCast("2012-06-18")
	d33, _ := types.ParseDateCast("2015-09-25")
	d34, _ := types.ParseDateCast("2022-12-05")
	return []functionCase{
		newFunctionCase("test date to weekofyear - basic",
			wantColumn(types.T_int64, []int64{8, 1, 1, 1}),
			inputColumn(types.T_date, []types.Date{d11, d12, d13, d14})),
		newFunctionCase("test date to weekofyear - first and last week",
			wantColumn(types.T_int64, []int64{1, 1, 53, 53}),
			inputColumn(types.T_date, []types.Date{d21, d22, d23, d24})),
		newFunctionCase("test date to weekofyear - normal",
			wantColumn(types.T_int64, []int64{7, 25, 39, 49}),
			inputColumn(types.T_date, []types.Date{d31, d32, d33, d34})),
		newFunctionCase("test date to weekofyear - null",
			wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_date, []types.Date{d11}, 0)),
	}
}

func initDatetimeToWeekOfYearTestCase() []functionCase {
	dt11, _ := types.ParseDatetime("2008-02-20 10:30:45", 6)
	dt12, _ := types.ParseDatetime("2008-01-01 00:00:00", 6)
	dt13, _ := types.ParseDatetime("2008-12-31 23:59:59", 6)
	dt14, _ := types.ParseDatetime("2009-01-01 00:00:00", 6)

	dt21, _ := types.ParseDatetime("2003-12-30 12:00:00", 6)
	dt22, _ := types.ParseDatetime("2004-01-02 12:00:00", 6)
	return []functionCase{
		newFunctionCase("test datetime to weekofyear - basic",
			wantColumn(types.T_int64, []int64{8, 1, 1, 1}),
			inputColumn(types.T_datetime, []types.Datetime{dt11, dt12, dt13, dt14})),
		newFunctionCase("test datetime to weekofyear - first and last week",
			wantColumn(types.T_int64, []int64{1, 1}),
			inputColumn(types.T_datetime, []types.Datetime{dt21, dt22})),
		newFunctionCase("test datetime to weekofyear - null",
			wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_datetime, []types.Datetime{dt11}, 0)),
	}
}

func TestWeekOfYear(t *testing.T) {
	testCases := initDateToWeekOfYearTestCase()
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range testCases {
		tc.check(t, proc, DateToWeekOfYear)
	}

	testCases2 := initDatetimeToWeekOfYearTestCase()
	for _, tc := range testCases2 {
		tc.check(t, proc, DatetimeToWeekOfYear)
	}
}

func initDateTimeToWeekTestCase() []functionCase {
	d11, _ := types.ParseDatetime("2003-12-30 13:11:10", 6)
	d12, _ := types.ParseDatetime("2004-01-02 19:22:10", 6)
	d13, _ := types.ParseDatetime("2004-12-31 00:00:00", 6)
	d14, _ := types.ParseDatetime("2005-01-01 04:05:06", 6)

	d21, _ := types.ParseDatetime("2001-02-16 13:11:10", 6)
	d22, _ := types.ParseDatetime("2012-06-18 19:22:10", 6)
	d23, _ := types.ParseDatetime("2015-09-25 00:00:00", 6)
	d24, _ := types.ParseDatetime("2022-12-05 04:05:06", 6)
	return []functionCase{
		{
			info: "test datetime to week - first and last week",
			inputs: []FunctionTestInput{
				inputColumn(types.T_datetime, []types.Datetime{d11, d12, d13, d14}),
			},
			// Mode 0 (default): Week starts on Sunday, range 0-53
			expect: wantColumn(types.T_uint8, []uint8{52, 0, 52, 0}),
		},
		{
			info: "test datetime to week - normal",
			inputs: []FunctionTestInput{
				inputColumn(types.T_datetime, []types.Datetime{d21, d22, d23, d24}),
			},
			// Mode 0 (default): Week starts on Sunday, range 0-53
			expect: wantColumn(types.T_uint8, []uint8{6, 25, 38, 49}),
		},
		{
			info: "test datetime to week - null",
			inputs: []FunctionTestInput{
				inputColumn(types.T_datetime, []types.Datetime{d11}, 0),
			},
			// null input returns null, value doesn't matter but should match mode 0
			expect: wantColumn(types.T_uint8, []uint8{52}, 0),
		},
	}
}

func TestDateTimeToWeek(t *testing.T) {
	runFunctionCases(t, DatetimeToWeek, initDateTimeToWeekTestCase())
}

// Week day

func initDateToWeekdayTestCase() []functionCase {
	d11, _ := types.ParseDateCast("2004-04-03")
	d12, _ := types.ParseDateCast("2021-10-03")
	d13, _ := types.ParseDateCast("2020-08-23")
	return []functionCase{
		newFunctionCase("test date to weekday - first and last weekday",
			wantColumn(types.T_int64, []int64{5, 6, 6}),
			inputColumn(types.T_date, []types.Date{d11, d12, d13})),
	}
}

func TestDateToWeekday(t *testing.T) {
	runFunctionCases(t, DateToWeekday, initDateToWeekdayTestCase())
}

func initDateTimeToWeekdayTestCase() []functionCase {
	d11, _ := types.ParseDatetime("2004-04-03 13:11:10", 6)
	d12, _ := types.ParseDatetime("2021-10-03 15:24:18", 6)
	d13, _ := types.ParseDatetime("2020-08-23 21:53:09", 6)

	return []functionCase{
		newFunctionCase("test datetime to weekday - first and last weekday",
			wantColumn(types.T_int64, []int64{5, 6, 6}),
			inputColumn(types.T_datetime, []types.Datetime{d11, d12, d13})),
	}
}

func TestDateTimeToWeekday(t *testing.T) {
	runFunctionCases(t, DatetimeToWeekday, initDateTimeToWeekdayTestCase())
}

// MICROSECOND

func TestMicrosecond(t *testing.T) {
	d1, _ := types.ParseDatetime("2004-04-03 10:20:30.123456", 6)
	d2, _ := types.ParseTimestamp(time.Local, "2004-08-03 01:01:37.654321", 6)
	t1, _ := types.ParseTime("15:30:45.123456", 6)
	t2, _ := types.ParseTime("00:00:00.000000", 6)
	t3, _ := types.ParseTime("23:59:59.999999", 6)
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, DatetimeToMicrosecond,
		wantColumn(types.T_int64, []int64{123456}),
		inputColumn(types.T_datetime, []types.Datetime{d1}))
	requireFunction(t, proc, TimestampToMicrosecond,
		wantColumn(types.T_int64, []int64{654321}),
		inputColumn(types.T_timestamp, []types.Timestamp{d2}))
	requireFunction(t, proc, TimeToMicrosecond,
		wantColumn(types.T_int64, []int64{123456, 0, 999999}),
		inputColumn(types.T_time, []types.Time{t1, t2, t3}))
	requireFunction(t, proc, DatetimeToMicrosecond, wantColumn(types.T_int64, []int64{0}, 0),
		inputColumn(types.T_datetime, []types.Datetime{d1}, 0))
}

// TestStringToMicrosecond tests StringToMicrosecond function with string inputs
func TestStringToMicrosecond(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// Test valid TIME string
	t.Run("valid_time_string", func(t *testing.T) {
		requireFunction(t, proc, StringToMicrosecond, wantColumn(types.T_int64, []int64{123456}),
			varcharCol("15:30:45.123456"))
	})

	// Test valid DATETIME string
	t.Run("valid_datetime_string", func(t *testing.T) {
		requireFunction(t, proc, StringToMicrosecond, wantColumn(types.T_int64, []int64{123456}),
			varcharCol("2004-04-03 10:20:30.123456"))
	})

	// Test valid TIMESTAMP string
	t.Run("valid_timestamp_string", func(t *testing.T) {
		requireFunction(t, proc, StringToMicrosecond, wantColumn(types.T_int64, []int64{654321}),
			varcharCol("2004-08-03 01:01:37.654321"))
	})

	// Test empty string - should return NULL (MySQL behavior)
	t.Run("empty_string_returns_null", func(t *testing.T) {
		tc := functionCase{
			info: "test microsecond with empty string returns NULL",
			inputs: []FunctionTestInput{
				varcharCol(""),
			},
			expect: wantColumn(types.T_int64, []int64{0}, 0), // NULL
		}
		tc.check(t, proc, StringToMicrosecond)
	})

	// Test invalid string - should return NULL (MySQL behavior)
	t.Run("invalid_string_returns_null", func(t *testing.T) {
		tc := functionCase{
			info: "test microsecond with invalid string returns NULL",
			inputs: []FunctionTestInput{
				varcharCol("invalid"),
			},
			expect: wantColumn(types.T_int64, []int64{0}, 0), // NULL
		}
		tc.check(t, proc, StringToMicrosecond)
	})

	// Test NULL input
	t.Run("null_input", func(t *testing.T) {
		requireFunction(t, proc, StringToMicrosecond, wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_varchar, []string{""}, 0))
	})

	// Test mixed valid and invalid strings
	t.Run("mixed_valid_invalid_strings", func(t *testing.T) {
		tc := functionCase{
			info: "test microsecond with mixed valid and invalid strings",
			inputs: []FunctionTestInput{
				varcharCol("15:30:45.123456", "invalid", "2004-04-03 10:20:30.654321"),
			},
			expect: wantColumn(types.T_int64, []int64{123456, 0, 654321}, 1), // Second one is NULL
		}
		tc.check(t, proc, StringToMicrosecond)
	})
}

// DAYOFWEEK

func initDateToDayOfWeekTestCase() []functionCase {
	// 2024-12-20 is a Friday (should be 6 in DAYOFWEEK: 1=Sun, 2=Mon, 3=Tue, 4=Wed, 5=Thu, 6=Fri, 7=Sat)
	// Let's test with known dates
	d1, _ := types.ParseDateCast("2024-12-20") // Friday
	d2, _ := types.ParseDateCast("2024-12-22") // Sunday
	d3, _ := types.ParseDateCast("2024-12-23") // Monday
	d4, _ := types.ParseDateCast("2024-12-21") // Saturday
	return []functionCase{
		newFunctionCase("test date to dayofweek",
			NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{6, 1, 2, 7}, // Friday=6, Sunday=1, Monday=2, Saturday=7
				[]bool{false, false, false, false}),
			inputColumn(types.T_date, []types.Date{d1, d2, d3, d4})),
		newFunctionCase("test date to dayofweek - null", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_date, []types.Date{d1}, 0)),
	}
}

func TestDateToDayOfWeek(t *testing.T) {
	runFunctionCases(t, DateToDayOfWeek, initDateToDayOfWeekTestCase())
}

func initDateTimeToDayOfWeekTestCase() []functionCase {
	d1, _ := types.ParseDatetime("2024-12-20 10:30:45", 6) // Friday
	d2, _ := types.ParseDatetime("2024-12-22 10:30:45", 6) // Sunday
	d3, _ := types.ParseDatetime("2024-12-23 10:30:45", 6) // Monday
	d4, _ := types.ParseDatetime("2024-12-21 10:30:45", 6) // Saturday
	return []functionCase{
		newFunctionCase("test datetime to dayofweek",
			NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{6, 1, 2, 7}, // Friday=6, Sunday=1, Monday=2, Saturday=7
				[]bool{false, false, false, false}),
			inputColumn(types.T_datetime, []types.Datetime{d1, d2, d3, d4})),
		newFunctionCase("test datetime to dayofweek - null",
			wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_datetime, []types.Datetime{d1}, 0)),
	}
}

func TestDateTimeToDayOfWeek(t *testing.T) {
	runFunctionCases(t, DatetimeToDayOfWeek, initDateTimeToDayOfWeekTestCase())
}

func TestPi(t *testing.T) {
	runFunctionCases(t, Pi, []functionCase{
		{
			info: "test pi",
			//TODO: Validate if T_int8 is ok
			inputs: []FunctionTestInput{inputColumn(types.T_int8, []int8{0})},
			expect: wantColumn(types.T_float64, []float64{math.Pi}),
		},
	})
}

func TestRowCount(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	// ROW_COUNT() reads the affected rows recorded on the process, including
	// the -1 sentinel used after result-set statements.
	for _, want := range []int64{0, 1, 2, 100, -1} {
		proc.SetAffectedRows(want)
		requireFunction(t, proc, RowCount,
			wantColumn(types.T_int64, []int64{want}),
			inputColumn(types.T_int8, []int8{0}))
	}
}

func TestFoundRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	fn, err := GetFunctionByName(proc.Ctx, "found_rows", nil)
	require.NoError(t, err)
	require.Equal(t, EncodeOverloadID(FOUND_ROWS, 0), fn.GetEncodedOverloadID())
	require.Equal(t, types.T_uint64.ToType(), fn.GetReturnType())

	for _, want := range []uint64{0, 1, 3, 100} {
		func() {
			proc.SetFoundRows(want)
			out, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), nil, 1)
			require.NoError(t, err)
			defer out.Free(proc.Mp())
			require.Equal(t, []uint64{want}, vector.MustFixedColWithTypeCheck[uint64](out))
		}()
	}
}

func TestUTCTimestamp(t *testing.T) {
	proc := testutil.NewProcess(t)
	fn, err := GetFunctionByName(proc.Ctx, "utc_timestamp", nil)
	require.NoError(t, err)

	out, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), nil, 1)
	require.NoError(t, err)
	defer out.Free(proc.Mp())
	require.Equal(t, types.New(types.T_datetime, 0, 0), *out.GetType())
	require.Len(t, vector.MustFixedColWithTypeCheck[types.Datetime](out), 1)
}

func TestUTCTimestamp_ScaleValidation(t *testing.T) {
	testClockScales(t, "utc_timestamp", UTCTimestamp, types.T_datetime, func(precision time.Duration) any {
		statement := time.Unix(0, utcFunctionTestUnixNano).Truncate(precision)
		return []types.Datetime{types.UnixNanoToTimestamp(statement.UnixNano()).ToDatetime(time.UTC)}
	})
}

func TestSleep(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fn      fEvalFn
		input   FunctionTestInput
		elapsed time.Duration
		want    []uint8
		wantErr string
	}{
		{"integer", Sleep[uint64], inputColumn(types.T_uint64, []uint64{1}), time.Second, []uint8{0}, ""},
		{"integer_null", Sleep[uint64], inputColumn(types.T_uint64, []uint64{1, 0, 1}, 1, 2), time.Second, nil, "input contains null"},
		{"fractional", Sleep[float64], inputColumn(types.T_float64, []float64{0.1, 0.2}), 300 * time.Millisecond, []uint8{0, 0}, ""},
		{"fractional_null", Sleep[float64], inputColumn(types.T_float64, []float64{0.1, 0, 0.1}, 1, 2), 100 * time.Millisecond, nil, "input contains null"},
		{"negative_before_null", Sleep[float64], inputColumn(types.T_float64, []float64{0.1, -1, 0.1}, 2), 100 * time.Millisecond, nil, "input contains negative"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			synctest.Test(t, func(t *testing.T) {
				proc.Ctx = t.Context()
				start := time.Now()
				if tc.wantErr != "" {
					err := requireFunctionError(t, proc, tc.fn, types.T_uint8, tc.input)
					require.ErrorContains(t, err, tc.wantErr)
				} else {
					requireFunction(t, proc, tc.fn, wantColumn(types.T_uint8, tc.want), tc.input)
				}
				require.Equal(t, tc.elapsed, time.Since(start))
			})
		})
	}
}

func resetUserLevelLocksForTest(t *testing.T) {
	t.Helper()
	userLevelLocks.Lock()
	retainedCleanupDone := userLevelLocks.retainedCleanupDone
	userLevelLocks.retainedCleanupGen++
	userLevelLocks.counts = make(map[userLevelLockKey]uint64)
	userLevelLocks.byOwner = make(map[string]map[string]struct{})
	userLevelLocks.txnIDs = make(map[userLevelLockKey][][]byte)
	userLevelLocks.ownerSessions = make(map[string]string)
	userLevelLocks.pendingCleanups = make(map[detachedUserLevelLockCleanupKey]detachedUserLevelLockCleanupRequest)
	userLevelLocks.retainedCloseCleanups = make(map[string]retainedUserLevelLockCloseCleanup)
	userLevelLocks.cleanupReservations = make(map[detachedUserLevelLockCleanupKey]uint64)
	userLevelLocks.retainedCleanupStarted = false
	userLevelLocks.retainedCleanupDone = nil
	userLevelLocks.Unlock()

	// A retained worker can already hold a snapshot of the maps cleared above.
	// Advancing the generation makes it stop after its current bounded handoff;
	// join it before replacing the detached queues so stale work cannot enter the
	// next test's generation.
	if retainedCleanupDone != nil {
		select {
		case <-retainedCleanupDone:
		case <-time.After(5 * time.Second):
			t.Fatal("retained user-level lock cleanup worker did not stop")
		}
	}
	resetDetachedUserLevelLockCleanupsForTest()
}

func detachedUserLevelLockCleanupCount() int {
	detachedUserLevelLockCleanups.Lock()
	defer detachedUserLevelLockCleanups.Unlock()
	return len(detachedUserLevelLockCleanups.entries)
}

func detachedUserLevelLockCleanupCountForKind(kind string) int {
	detachedUserLevelLockCleanups.Lock()
	defer detachedUserLevelLockCleanups.Unlock()
	count := 0
	for key := range detachedUserLevelLockCleanups.entries {
		if key.kind == kind {
			count++
		}
	}
	return count
}

func userLevelLockCleanupOwned(key detachedUserLevelLockCleanupKey) bool {
	detachedUserLevelLockCleanups.Lock()
	_, detached := detachedUserLevelLockCleanups.entries[key]
	detachedUserLevelLockCleanups.Unlock()
	userLevelLocks.Lock()
	_, pending := userLevelLocks.pendingCleanups[key]
	userLevelLocks.Unlock()
	return detached || pending
}

func requireUserLevelLockCleanupOwned(t *testing.T, key detachedUserLevelLockCleanupKey) {
	t.Helper()
	require.True(t, userLevelLockCleanupOwned(key), "cleanup key was not retained: %+v", key)
}

func detachedUserLevelLockCleanupMaxTxnIDCountForKind(kind string) int {
	detachedUserLevelLockCleanups.Lock()
	defer detachedUserLevelLockCleanups.Unlock()
	maxCount := 0
	for key, entry := range detachedUserLevelLockCleanups.entries {
		if key.kind != kind {
			continue
		}
		if len(entry.txnIDs) > maxCount {
			maxCount = len(entry.txnIDs)
		}
	}
	return maxCount
}

func resetDetachedUserLevelLockCleanupsForTest() {
	detachedUserLevelLockCleanups.Lock()
	defer detachedUserLevelLockCleanups.Unlock()
	detachedUserLevelLockCleanups.entries = make(map[detachedUserLevelLockCleanupKey]*detachedUserLevelLockCleanupEntry)
	detachedUserLevelLockCleanups.queue = make(chan detachedUserLevelLockCleanupKey, userLevelLockDetachedCleanupMaxEntries)
	detachedUserLevelLockCleanups.backlog = make(chan detachedUserLevelLockCleanupRequest, userLevelLockDetachedCleanupBacklog)
	detachedUserLevelLockCleanups.started = false
	detachedUserLevelLockCleanups.backlogStarted = false
	for {
		select {
		case <-detachedUserLevelLockCleanups.queue:
		default:
			return
		}
	}
}

func newUserLevelLockTestProcess(t *testing.T, ls lockservice.LockService, account string) *process.Process {
	proc := testutil.NewProcess(t)
	proc.Base.LockService = ls
	proc.GetSessionInfo().SessionId = uuid.New()
	proc.GetSessionInfo().ConnectionID = uint64(time.Now().Nanosecond())
	proc.GetSessionInfo().Account = account
	return proc
}

type userLevelLockTestState struct {
	sync.Mutex
	locks map[string]string
}

type userLevelLockTestService struct {
	id               string
	state            *userLevelLockTestState
	lockErrAfterHold error
	unlockErr        error
	unlockErrOnce    atomic.Bool
	unlockErrByTxnID map[string]error
	blockUnlock      atomic.Bool
	unlockStarted    chan struct{}
	unlockResume     chan struct{}
	unlockMu         sync.Mutex
	unlockedTxnIDs   [][]byte
}

type userLevelLockNotSupportedService struct {
	lockservice.LockService
}

func (s *userLevelLockNotSupportedService) GetLockHolder(context.Context, uint64, []byte, lockpb.LockOptions) (lockpb.WaitTxn, bool, error) {
	return lockpb.WaitTxn{}, false, moerr.NewNotSupportedNoCtx("GetLockHolder")
}

func (s *userLevelLockTestService) GetServiceID() string {
	return s.id
}

func (s *userLevelLockTestService) GetConfig() lockservice.Config {
	return lockservice.Config{ServiceID: s.id}
}

func (s *userLevelLockTestService) Lock(ctx context.Context, tableID uint64, rows [][]byte, txnID []byte, options lockpb.LockOptions) (lockpb.Result, error) {
	key := string(rows[0])
	owner := string(txnID)
	for {
		s.state.Lock()
		holder := s.state.locks[key]
		if holder == "" || holder == owner {
			s.state.locks[key] = owner
			s.state.Unlock()
			if s.lockErrAfterHold != nil {
				return lockpb.Result{}, s.lockErrAfterHold
			}
			return lockpb.Result{}, nil
		}
		s.state.Unlock()

		if options.Policy == lockpb.WaitPolicy_FastFail {
			return lockpb.Result{}, lockservice.ErrLockConflict
		}

		timer := time.NewTimer(5 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return lockpb.Result{}, ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *userLevelLockTestService) Unlock(ctx context.Context, txnID []byte, commitTS timestamp.Timestamp, mutations ...lockpb.ExtraMutation) error {
	s.unlockMu.Lock()
	s.unlockedTxnIDs = append(s.unlockedTxnIDs, append([]byte(nil), txnID...))
	s.unlockMu.Unlock()
waitForUnlock:
	for s.blockUnlock.Load() {
		if s.unlockStarted != nil {
			select {
			case s.unlockStarted <- struct{}{}:
			default:
			}
		}
		if s.unlockResume != nil {
			select {
			case <-s.unlockResume:
				break waitForUnlock
			case <-ctx.Done():
				return ctx.Err()
			}
		} else {
			timer := time.NewTimer(time.Millisecond)
			select {
			case <-timer.C:
			case <-ctx.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				return ctx.Err()
			}
		}
	}
	if s.unlockErr != nil {
		return s.unlockErr
	}
	if s.unlockErrOnce.CompareAndSwap(true, false) {
		return moerr.NewInternalErrorNoCtx("unlock failed once")
	}
	if s.unlockErrByTxnID != nil {
		if err := s.unlockErrByTxnID[string(txnID)]; err != nil {
			return err
		}
	}
	owner := string(txnID)
	s.state.Lock()
	defer s.state.Unlock()
	for key, holder := range s.state.locks {
		if holder == owner {
			delete(s.state.locks, key)
		}
	}
	return nil
}

func (s *userLevelLockTestService) IsOrphanTxn(context.Context, []byte) (bool, error) {
	return false, nil
}

func (s *userLevelLockTestService) Close() error {
	return nil
}

func (s *userLevelLockTestService) GetWaitingList(ctx context.Context, txnID []byte) (bool, []lockpb.WaitTxn, error) {
	return false, nil, nil
}

func (s *userLevelLockTestService) GetLockHolder(ctx context.Context, tableID uint64, row []byte, options lockpb.LockOptions) (lockpb.WaitTxn, bool, error) {
	s.state.Lock()
	defer s.state.Unlock()
	holder := s.state.locks[string(row)]
	if holder == "" {
		return lockpb.WaitTxn{}, false, nil
	}
	return lockpb.WaitTxn{TxnID: []byte(holder)}, true, nil
}

func (s *userLevelLockTestService) ForceRefreshLockTableBinds(targets []uint64, matcher func(bind lockpb.LockTable) bool) {
}

func (s *userLevelLockTestService) GetLockTableBind(group uint32, tableID uint64) (lockpb.LockTable, error) {
	return lockpb.LockTable{}, nil
}

func (s *userLevelLockTestService) GetLatestLockTableBind(bind lockpb.LockTable) (lockpb.LockTable, error) {
	return bind, nil
}

func (s *userLevelLockTestService) IterLocks(func(tableID uint64, keys [][]byte, lock lockservice.Lock) bool) {
}

func (s *userLevelLockTestService) CloseRemoteLockTable(group uint32, tableID, version uint64) (bool, error) {
	return false, nil
}

func runUserLevelLockTest(t *testing.T, fn func([]lockservice.LockService)) {
	t.Helper()
	resetUserLevelLocksForTest(t)
	defer resetUserLevelLocksForTest(t)
	state := &userLevelLockTestState{locks: make(map[string]string)}
	fn([]lockservice.LockService{
		&userLevelLockTestService{id: "user-level-lock-1", state: state},
		&userLevelLockTestService{id: "user-level-lock-2", state: state},
	})
}

// Capacity tests need a stable retained set, not a race with its worker.
func holdRetainedUserLevelLockWorkerForTest(t *testing.T) func() {
	t.Helper()
	userLevelLocks.Lock()
	started := userLevelLocks.retainedCleanupStarted
	if !started {
		userLevelLocks.retainedCleanupStarted = true
	}
	userLevelLocks.Unlock()
	require.False(t, started, "retained cleanup worker must be stopped")
	return func() {
		userLevelLocks.Lock()
		userLevelLocks.retainedCleanupStarted = false
		userLevelLocks.Unlock()
	}
}

func TestUserLevelLockCleanupTestServiceUnblocksInFlightUnlock(t *testing.T) {
	service := &userLevelLockTestService{
		id:            "user-level-lock-unblock",
		state:         &userLevelLockTestState{locks: make(map[string]string)},
		unlockStarted: make(chan struct{}, 1),
	}
	service.blockUnlock.Store(true)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- service.Unlock(ctx, []byte("txn"), timestamp.Timestamp{})
	}()

	select {
	case <-service.unlockStarted:
	case <-time.After(time.Second):
		t.Fatal("unlock did not reach the blocked state")
	}
	service.blockUnlock.Store(false)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(500 * time.Millisecond):
		t.Fatal("in-flight unlock did not observe the test service recovery")
	}
}

func requireUserLevelLockTxnUnlocked(t *testing.T, service *userLevelLockTestService, txnID []byte) {
	t.Helper()
	requireUserLevelLockTxnUnlockedFunc(t, service, func(unlocked []byte) bool {
		return bytes.Equal(unlocked, txnID)
	}, "txnID=%q", string(txnID))
}

func requireUserLevelLockTxnUnlockedFunc(t *testing.T, service *userLevelLockTestService, match func([]byte) bool, msg string, args ...any) {
	t.Helper()
	service.unlockMu.Lock()
	defer service.unlockMu.Unlock()
	for _, unlocked := range service.unlockedTxnIDs {
		if match(unlocked) {
			return
		}
	}
	require.Failf(t, "txn was not unlocked", msg+" unlocked=%v", append(args, service.unlockedTxnIDs)...)
}

func requireUserLevelLockTxnUnlockedForLock(t *testing.T, service *userLevelLockTestService, owner string, connID uint64, name string) {
	t.Helper()
	requireUserLevelLockTxnUnlockedFunc(t, service, func(unlocked []byte) bool {
		parts := strings.Split(string(unlocked), "\x00")
		return len(parts) >= 4 &&
			parts[0] == "mo-user-level-lock" &&
			parts[1] == owner &&
			parts[2] == name &&
			parts[3] == strconv.FormatUint(connID, 10)
	}, "owner=%q connID=%d name=%q", owner, connID, name)
}

func TestUserLevelLockConnectionIDFromProbeTxnID(t *testing.T) {
	txnID := userLevelLockProbeTxnID("owner-1", 1001, "probe_lock", "is_free")
	connID, ok := userLevelLockConnectionIDFromTxnID(txnID)
	require.False(t, ok)
	require.Equal(t, uint64(0), connID)
}

func TestUserLevelLockFunctions(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc := newUserLevelLockTestProcess(t, services[0], "acc")

		cases := []struct {
			name   string
			inputs []FunctionTestInput
			expect FunctionTestResult
			fn     fEvalFn
		}{
			{
				name: "get lock succeeds",
				inputs: []FunctionTestInput{
					varcharCol("prisma_migrate_lock"),
					inputColumn(types.T_float64, []float64{0}),
				},
				expect: wantColumn(types.T_int64, []int64{1}),
				fn:     GetLock,
			},
			{
				name: "held lock is not free",
				inputs: []FunctionTestInput{
					varcharCol("prisma_migrate_lock"),
				},
				expect: wantColumn(types.T_int64, []int64{0}),
				fn:     IsFreeLock,
			},
			{
				name: "used lock returns holder connection id",
				inputs: []FunctionTestInput{
					varcharCol("prisma_migrate_lock"),
				},
				expect: wantColumn(types.T_uint64, []uint64{proc.GetSessionInfo().ConnectionID}),
				fn:     IsUsedLock,
			},
			{
				name: "release held lock",
				inputs: []FunctionTestInput{
					varcharCol("prisma_migrate_lock"),
				},
				expect: wantColumn(types.T_int64, []int64{1}),
				fn:     ReleaseLock,
			},
			{
				name: "released lock is free",
				inputs: []FunctionTestInput{
					varcharCol("prisma_migrate_lock"),
				},
				expect: wantColumn(types.T_int64, []int64{1}),
				fn:     IsFreeLock,
			},
			{
				name: "get lock returns null for null name",
				inputs: []FunctionTestInput{
					inputColumn(types.T_varchar, []string{""}, 0),
					inputColumn(types.T_float64, []float64{0}),
				},
				expect: wantColumn(types.T_int64, []int64{0}, 0),
				fn:     GetLock,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				requireFunction(t, proc, tc.fn, tc.expect, tc.inputs...)
			})
		}
	})
}

func TestUserLevelLockFunctionNullInputs(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc := newUserLevelLockTestProcess(t, services[0], "acc")

		cases := []struct {
			name   string
			inputs []FunctionTestInput
			expect FunctionTestResult
			fn     fEvalFn
		}{
			{
				name: "release lock returns null for null name",
				inputs: []FunctionTestInput{
					inputColumn(types.T_varchar, []string{""}, 0),
				},
				expect: wantColumn(types.T_int64, []int64{0}, 0),
				fn:     ReleaseLock,
			},
			{
				name: "is free lock returns null for null name",
				inputs: []FunctionTestInput{
					inputColumn(types.T_varchar, []string{""}, 0),
				},
				expect: wantColumn(types.T_int64, []int64{0}, 0),
				fn:     IsFreeLock,
			},
			{
				name: "is used lock returns null for null name",
				inputs: []FunctionTestInput{
					inputColumn(types.T_varchar, []string{""}, 0),
				},
				expect: wantColumn(types.T_uint64, []uint64{0}, 0),
				fn:     IsUsedLock,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				requireFunction(t, proc, tc.fn, tc.expect, tc.inputs...)
			})
		}
	})
}

func TestUserLevelLockContention(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")

		v, err := getUserLevelLock("busy_lock", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
		v, err = getUserLevelLock("busy_lock", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)
		v, isNull, err := releaseUserLevelLock("busy_lock", proc2)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(0), v)
		v, isNull, err = releaseUserLevelLock("busy_lock", proc1)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)
		v, err = getUserLevelLock("busy_lock", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestUserLevelLockWaitThenAcquire(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")
		v, err := getUserLevelLock("wait_lock", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		var wg sync.WaitGroup
		wg.Add(1)
		resultC := make(chan int64, 1)
		errC := make(chan error, 1)
		go func() {
			defer wg.Done()
			v, err := getUserLevelLock("wait_lock", -1, proc2)
			resultC <- v
			errC <- err
		}()

		time.Sleep(100 * time.Millisecond)
		v, isNull, err := releaseUserLevelLock("wait_lock", proc1)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)
		wg.Wait()
		require.NoError(t, <-errC)
		require.Equal(t, int64(1), <-resultC)
	})
}

func TestUserLevelLockTimeoutAndCancellation(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")
		v, err := getUserLevelLock("timeout_lock", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		v, err = getUserLevelLock("timeout_lock", 0.05, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)

		ctx, cancel := context.WithCancel(context.Background())
		proc2.BuildPipelineContext(ctx)
		done := make(chan error, 1)
		go func() {
			_, err := getUserLevelLock("timeout_lock", -1, proc2)
			done <- err
		}()
		time.Sleep(50 * time.Millisecond)
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
}

func TestUserLevelLockReentrantRefCount(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")
		v, err := getUserLevelLock("reentrant_lock", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
		v, err = getUserLevelLock("reentrant_lock", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		v, isNull, err := releaseUserLevelLock("reentrant_lock", proc1)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)
		v, err = getUserLevelLock("reentrant_lock", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)

		v, isNull, err = releaseUserLevelLock("reentrant_lock", proc1)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)
		v, err = getUserLevelLock("reentrant_lock", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestUserLevelLockMigrationKeepsOwnershipAndRefCount(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		oldProc := newUserLevelLockTestProcess(t, services[0], "acc")
		newProc := newUserLevelLockTestProcess(t, services[1], "acc")
		newProc.GetSessionInfo().ConnectionID = oldProc.GetSessionInfo().ConnectionID

		v, err := getUserLevelLock("migrate_lock", 0, oldProc)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
		v, err = getUserLevelLock("migrate_lock", 0, oldProc)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		oldOwner, oldConnID := oldProc.GetUserLevelLockIdentity()
		newProc.PinUserLevelLockIdentity(oldOwner, oldConnID)
		states := UserLevelLocksForMigration(oldProc)
		RestoreUserLevelLocksFromMigration(newProc, states)
		DiscardMigratedUserLevelLocks(oldProc)

		v, isNull, err := releaseUserLevelLock("migrate_lock", newProc)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)

		contender := newUserLevelLockTestProcess(t, services[0], "acc")
		v, err = getUserLevelLock("migrate_lock", 0, contender)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)

		v, isNull, err = releaseUserLevelLock("migrate_lock", newProc)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)

		v, err = getUserLevelLock("migrate_lock", 0, contender)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestUserLevelLockMigrationEdgeCases(t *testing.T) {
	resetUserLevelLocksForTest(t)

	require.Empty(t, UserLevelLocksForMigration(nil))
	RestoreUserLevelLocksFromMigration(nil, []UserLevelLockState{{Name: "ignored", Count: 1}})
	RestoreUserLevelLocksFromMigration(testutil.NewProcess(t), nil)
	DiscardMigratedUserLevelLocks(nil)

	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().Account = "acc"
	proc.GetSessionInfo().ConnectionID = 2026
	proc.GetSessionInfo().SessionId = uuid.New()
	RestoreUserLevelLocksFromMigration(proc, []UserLevelLockState{
		{Name: "", Count: 1},
		{Name: "zero_count", Count: 0},
		{Name: "valid_lock", Count: 3},
	})
	require.Equal(t, []UserLevelLockState{{Name: "valid_lock", Count: 3}}, UserLevelLocksForMigration(proc))

	sortProc := testutil.NewProcess(t)
	sortProc.GetSessionInfo().Account = "acc"
	sortProc.GetSessionInfo().ConnectionID = 2027
	sortProc.GetSessionInfo().SessionId = uuid.New()
	RestoreUserLevelLocksFromMigration(sortProc, []UserLevelLockState{
		{Name: "z_lock", Count: 2},
		{Name: "a_lock", Count: 1},
	})
	require.Equal(t, []UserLevelLockState{
		{Name: "a_lock", Count: 1},
		{Name: "z_lock", Count: 2},
	}, UserLevelLocksForMigration(sortProc))
	DiscardMigratedUserLevelLocks(sortProc)

	otherSession := testutil.NewProcess(t)
	otherSession.GetSessionInfo().Account = "acc"
	otherSession.GetSessionInfo().ConnectionID = 2026
	otherSession.GetSessionInfo().SessionId = uuid.New()
	RestoreUserLevelLocksFromMigration(otherSession, []UserLevelLockState{{Name: "valid_lock", Count: 3}})

	proc.GetSessionInfo().SessionId = uuid.New()
	DiscardMigratedUserLevelLocks(proc)
	require.Empty(t, UserLevelLocksForMigration(proc))
	require.Equal(t, []UserLevelLockState{{Name: "valid_lock", Count: 3}}, UserLevelLocksForMigration(otherSession))

	DiscardMigratedUserLevelLocks(otherSession)
	require.Empty(t, UserLevelLocksForMigration(otherSession))
}

func TestReleaseUserLevelLocksCleanup(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")
		v, err := getUserLevelLock("cleanup_lock", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		ReleaseUserLevelLocks(proc1)

		v, err = getUserLevelLock("cleanup_lock", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestUserLevelLockMultiCNExplicitReleaseSurvivesSessionInfoRefresh(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")
		proc1.GetSessionInfo().ConnectionID = 1001
		proc2.GetSessionInfo().ConnectionID = 2002
		executionProc := proc1.NewContextChildProc(0)

		v, err := getUserLevelLock("conn_id_mutation_release", 0, executionProc)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		// doComQuery rebuilds SessionInfo before every statement. Replacing the
		// whole value reproduces the boundary that used to discard the pinned
		// owner after SET CONNECTION ID changed the protocol connection ID.
		sessionID := proc1.GetSessionInfo().SessionId
		proc1.Base.SessionInfo = process.SessionInfo{
			Account:      "acc",
			ConnectionID: 3003,
			SessionId:    sessionID,
		}
		v, isNull, err := releaseUserLevelLock("conn_id_mutation_release", proc1)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)
		owner, connID := proc1.GetUserLevelLockIdentity()
		require.NotEmpty(t, owner)
		require.Equal(t, uint64(1001), connID)

		v, err = getUserLevelLock("conn_id_mutation_release", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestUserLevelLockMultiCNDisconnectCleanupSurvivesSessionInfoRefresh(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")
		proc1.GetSessionInfo().ConnectionID = 1001
		proc2.GetSessionInfo().ConnectionID = 2002
		executionProc := proc1.NewContextChildProc(0)

		v, err := getUserLevelLock("conn_id_mutation_close", 0, executionProc)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		sessionID := proc1.GetSessionInfo().SessionId
		proc1.Base.SessionInfo = process.SessionInfo{
			Account:      "acc",
			ConnectionID: 3003,
			SessionId:    sessionID,
		}
		// Session.Close invokes this cleanup hook on the top session process.
		ReleaseUserLevelLocks(proc1)
		owner, connID := proc1.GetUserLevelLockIdentity()
		require.NotEmpty(t, owner)
		require.Equal(t, uint64(1001), connID)

		v, err = getUserLevelLock("conn_id_mutation_close", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestUserLevelLockConcurrentSessionOperations(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		const (
			workers    = 8
			iterations = 40
		)

		lockName := "concurrent_lock"
		procs := make([]*process.Process, 0, workers)
		for i := 0; i < workers; i++ {
			procs = append(procs, newUserLevelLockTestProcess(t, services[i%len(services)], "acc"))
		}

		start := make(chan struct{})
		errCh := make(chan error, workers)
		var wg sync.WaitGroup

		for idx, proc := range procs {
			wg.Add(1)
			go func(worker int, proc *process.Process) {
				defer wg.Done()
				<-start

				for iter := 0; iter < iterations; iter++ {
					value, err := getUserLevelLock(lockName, 0, proc)
					if err != nil {
						errCh <- fmt.Errorf("worker %d iter %d get lock: %w", worker, iter, err)
						return
					}
					if value == 1 {
						if iter%3 == 0 {
							reentrant, err := getUserLevelLock(lockName, 0, proc)
							if err != nil {
								errCh <- fmt.Errorf("worker %d iter %d reentrant get: %w", worker, iter, err)
								return
							}
							if reentrant != 1 {
								errCh <- fmt.Errorf("worker %d iter %d expected reentrant get to succeed, got %d", worker, iter, reentrant)
								return
							}
						}

						if iter%2 == 0 {
							released, isNull, err := releaseUserLevelLock(lockName, proc)
							if err != nil {
								errCh <- fmt.Errorf("worker %d iter %d release lock: %w", worker, iter, err)
								return
							}
							if isNull || released != 1 {
								errCh <- fmt.Errorf("worker %d iter %d unexpected release result: released=%d isNull=%v", worker, iter, released, isNull)
								return
							}
						} else {
							released, err := releaseAllUserLevelLocks(proc)
							if err != nil {
								errCh <- fmt.Errorf("worker %d iter %d release_all: %w", worker, iter, err)
								return
							}
							if released < 1 {
								errCh <- fmt.Errorf("worker %d iter %d expected release_all to release at least one lock, got %d", worker, iter, released)
								return
							}
						}
					} else {
						_, _, err := isUserLevelLockUsed(lockName, proc)
						if err != nil {
							errCh <- fmt.Errorf("worker %d iter %d is_used_lock: %w", worker, iter, err)
							return
						}
						if iter%5 == 0 {
							released, err := releaseAllUserLevelLocks(proc)
							if err != nil {
								errCh <- fmt.Errorf("worker %d iter %d release_all: %w", worker, iter, err)
								return
							}
							if released != 0 {
								errCh <- fmt.Errorf("worker %d iter %d expected release_all to release 0 locks, got %d", worker, iter, released)
								return
							}
						}
					}
				}
			}(idx, proc)
		}

		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			require.NoError(t, err)
		}

		for _, proc := range procs {
			released, err := releaseAllUserLevelLocks(proc)
			require.NoError(t, err)
			require.Equal(t, int64(0), released)
		}

		finalProc := newUserLevelLockTestProcess(t, services[0], "acc")
		value, err := getUserLevelLock(lockName, 0, finalProc)
		require.NoError(t, err)
		require.Equal(t, int64(1), value)
		released, isNull, err := releaseUserLevelLock(lockName, finalProc)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), released)
	})
}

func TestUserLevelLockConcurrentSameSessionIdentity(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		const workers = 8

		proc := newUserLevelLockTestProcess(t, services[0], "acc")
		proc.GetSessionInfo().ConnectionID = 1001

		start := make(chan struct{})
		errCh := make(chan error, workers)
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				name := fmt.Sprintf("same_session_identity_%d", i)
				v, err := getUserLevelLock(name, 0, proc)
				if err != nil {
					errCh <- err
					return
				}
				if v != 1 {
					errCh <- fmt.Errorf("expected GET_LOCK to return 1, got %d", v)
					return
				}
				v, isNull, err := releaseUserLevelLock(name, proc)
				if err != nil {
					errCh <- err
					return
				}
				if isNull || v != 1 {
					errCh <- fmt.Errorf("unexpected RELEASE_LOCK result: value=%d isNull=%v", v, isNull)
				}
			}(i)
		}

		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			require.NoError(t, err)
		}
		owner, connID := proc.GetUserLevelLockIdentity()
		require.NotEmpty(t, owner)
		require.Equal(t, uint64(1001), connID)
	})
}

func TestIsUsedLockReturnsHolderConnectionID(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")
		proc1.GetSessionInfo().ConnectionID = 1001
		proc2.GetSessionInfo().ConnectionID = 1002

		v, err := getUserLevelLock("holder_lock", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		holder, isNull, err := isUserLevelLockUsed("holder_lock", proc2)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, uint64(1001), holder)

		holder, isNull, err = isUserLevelLockUsed("missing_holder_lock", proc2)
		require.NoError(t, err)
		require.True(t, isNull)
		require.Equal(t, uint64(0), holder)
	})
}

func TestIsUsedLockReturnsConnectionIDForLegacyHolderTxnID(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc := newUserLevelLockTestProcess(t, services[0], "acc")
		proc.GetSessionInfo().ConnectionID = 1001
		state := services[0].(*userLevelLockTestService).state
		state.Lock()
		state.locks[string(userLevelLockRow(proc, "legacy_holder"))] = string(userLevelLockTxnIDOld("acc:1001", "legacy_holder"))
		state.Unlock()

		holder, isNull, err := isUserLevelLockUsed("legacy_holder", proc)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, uint64(1001), holder)
	})
}

func TestIsUsedLockReturnsNullForPreGenerationLegacyUUIDHolderTxnID(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		holderProc := newUserLevelLockTestProcess(t, services[0], "acc")
		holderProc.GetSessionInfo().ConnectionID = 1001
		observerProc := newUserLevelLockTestProcess(t, services[1], "acc")
		observerProc.GetSessionInfo().ConnectionID = 2002
		legacyOwner := fmt.Sprintf("%s:%s", holderProc.GetSessionInfo().Account, holderProc.GetSessionInfo().SessionId.String())
		state := services[0].(*userLevelLockTestService).state
		state.Lock()
		state.locks[string(userLevelLockRow(holderProc, "legacy_uuid_holder"))] = string(userLevelLockTxnIDOld(legacyOwner, "legacy_uuid_holder"))
		state.Unlock()

		holder, isNull, err := isUserLevelLockUsed("legacy_uuid_holder", observerProc)
		require.NoError(t, err)
		require.True(t, isNull)
		require.Equal(t, uint64(0), holder)
	})
}

func TestIsUsedLockReturnsNullWhenHolderLookupNotSupported(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc := newUserLevelLockTestProcess(t, &userLevelLockNotSupportedService{LockService: services[0]}, "acc")

		holder, isNull, err := isUserLevelLockUsed("holder_lookup_not_supported", proc)
		require.NoError(t, err)
		require.True(t, isNull)
		require.Equal(t, uint64(0), holder)
	})
}

func TestIsUsedLockReturnsZeroConnectionID(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc := newUserLevelLockTestProcess(t, services[0], "acc")
		state := services[0].(*userLevelLockTestService).state
		state.Lock()
		state.locks[string(userLevelLockRow(proc, "zero_conn_holder"))] = string(userLevelLockTxnID(userLevelLockOwner(proc), 0, "zero_conn_holder"))
		state.Unlock()

		holder, isNull, err := isUserLevelLockUsed("zero_conn_holder", proc)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, uint64(0), holder)
	})
}

func TestIsUsedLockReturnsNullForMalformedHolderTxnID(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc := newUserLevelLockTestProcess(t, services[0], "acc")
		state := services[0].(*userLevelLockTestService).state
		state.Lock()
		state.locks[string(userLevelLockRow(proc, "bad_holder"))] = "not-a-user-level-lock-txn"
		state.Unlock()

		holder, isNull, err := isUserLevelLockUsed("bad_holder", proc)
		require.NoError(t, err)
		require.True(t, isNull)
		require.Equal(t, uint64(0), holder)
	})
}

func TestReleaseAllUserLevelLocksReturnsReleasedCount(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")

		v, err := getUserLevelLock("release_all_a", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
		v, err = getUserLevelLock("release_all_a", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
		v, err = getUserLevelLock("release_all_b", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		released, err := releaseAllUserLevelLocks(proc1)
		require.NoError(t, err)
		require.Equal(t, int64(3), released)
		released, err = releaseAllUserLevelLocks(proc1)
		require.NoError(t, err)
		require.Equal(t, int64(0), released)

		v, err = getUserLevelLock("release_all_a", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
		v, isNull, err := releaseUserLevelLock("release_all_a", proc2)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)

		requireFunction(t, proc1, ReleaseAllLocks, wantColumn(types.T_int64, []int64{0}))
	})
}

func TestReleaseAllUserLevelLocksReturnsCountWhenUnlockFails(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")
		services[0].(*userLevelLockTestService).unlockErr = moerr.NewInternalErrorNoCtx("unlock failed")

		v, err := getUserLevelLock("release_all_fail_a", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
		v, err = getUserLevelLock("release_all_fail_a", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
		v, err = getUserLevelLock("release_all_fail_b", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		released, err := releaseAllUserLevelLocks(proc1)
		require.Error(t, err)
		require.Equal(t, int64(0), released)

		released, err = releaseAllUserLevelLocks(proc1)
		require.Error(t, err)
		require.Equal(t, int64(0), released)

		services[0].(*userLevelLockTestService).unlockErr = nil
		released, err = releaseAllUserLevelLocks(proc1)
		require.NoError(t, err)
		require.Equal(t, int64(3), released)

		v, err = getUserLevelLock("release_all_fail_a", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestReleaseAllUserLevelLocksStopsAtFirstUnlockFailure(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")
		service := services[0].(*userLevelLockTestService)

		v, err := getUserLevelLock("release_all_partial_a", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
		v, err = getUserLevelLock("release_all_partial_a", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
		v, err = getUserLevelLock("release_all_partial_b", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		var partialBTxnID []byte
		for _, state := range UserLevelLocksForMigration(proc1) {
			if state.Name == "release_all_partial_b" && len(state.TxnIDs) > 0 {
				partialBTxnID = state.TxnIDs[0]
				break
			}
		}
		require.NotEmpty(t, partialBTxnID)
		service.unlockErrByTxnID = map[string]error{
			string(partialBTxnID): moerr.NewInternalErrorNoCtx("unlock failed"),
		}

		released, err := releaseAllUserLevelLocks(proc1)
		require.Error(t, err)
		require.Equal(t, int64(2), released)

		v, err = getUserLevelLock("release_all_partial_a", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		v, err = getUserLevelLock("release_all_partial_b", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)

		service.unlockErrByTxnID = nil
		released, err = releaseAllUserLevelLocks(proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), released)

		v, err = getUserLevelLock("release_all_partial_b", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestReleaseAllUserLevelLocksWithContextKeepsStateAfterRemoteTimeout(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")
		service := services[0].(*userLevelLockTestService)
		service.blockUnlock.Store(true)
		service.unlockStarted = make(chan struct{}, 1)

		v, err := getUserLevelLock("close_timeout_lock", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond*50)
		defer cancel()
		released, err := releaseAllUserLevelLocksWithContext(ctx, proc1)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, int64(0), released)
		require.NotEmpty(t, UserLevelLocksForMigration(proc1))

		v, err = getUserLevelLock("close_timeout_lock", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)

		service.blockUnlock.Store(false)
		released, err = releaseAllUserLevelLocks(proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), released)
		v, err = getUserLevelLock("close_timeout_lock", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestGetLockTimeoutTransfersExactTxnCleanup(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		service.lockErrAfterHold = context.DeadlineExceeded
		service.blockUnlock.Store(true)

		holder := newUserLevelLockTestProcess(t, services[0], "acc")
		contender := newUserLevelLockTestProcess(t, services[1], "acc")
		lockName := "get_lock_timeout_cleanup"

		v, err := getUserLevelLock(lockName, 0.01, holder)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)
		require.Empty(t, UserLevelLocksForMigration(holder))
		require.Equal(t, 1, detachedUserLevelLockCleanupCount())

		v, err = getUserLevelLock(lockName, 0, contender)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)

		service.lockErrAfterHold = nil
		service.blockUnlock.Store(false)
		require.Eventually(t, func() bool {
			return detachedUserLevelLockCleanupCount() == 0
		}, 3*time.Second, 10*time.Millisecond)

		v, err = getUserLevelLock(lockName, 0, contender)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestFailedFastFailUserLevelLockAttemptsAreUnlocked(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		holder := newUserLevelLockTestProcess(t, services[0], "acc")
		contender := newUserLevelLockTestProcess(t, services[0], "acc")
		service := services[0].(*userLevelLockTestService)
		lockName := "fastfail_cleanup"

		v, err := getUserLevelLock(lockName, 0, holder)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		v, err = getUserLevelLock(lockName, 0, contender)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)
		owner, connID := contender.GetUserLevelLockIdentity()
		requireUserLevelLockTxnUnlockedForLock(t, service, owner, connID, lockName)

		v, isNull, err := releaseUserLevelLock(lockName, contender)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(0), v)
		requireUserLevelLockTxnUnlocked(t, service, userLevelLockProbeTxnID(owner, connID, lockName, "release"))

		v, err = isUserLevelLockFree(lockName, contender)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)
		requireUserLevelLockTxnUnlocked(t, service, userLevelLockProbeTxnID(owner, connID, lockName, "is_free"))
	})
}

func TestFailedUserLevelLockAttemptsCleanupUnexpectedErrors(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		holder := newUserLevelLockTestProcess(t, services[0], "acc")
		lockName := "unexpected_error_cleanup"
		lockErr := moerr.NewInternalErrorNoCtx("synthetic lock failed after registration")

		service.lockErrAfterHold = lockErr
		v, err := getUserLevelLock(lockName, 0, holder)
		require.ErrorIs(t, err, lockErr)
		require.Equal(t, int64(0), v)
		owner, connID := holder.GetUserLevelLockIdentity()
		requireUserLevelLockTxnUnlockedForLock(t, service, owner, connID, lockName)
		require.Empty(t, UserLevelLocksForMigration(holder))

		_, isNull, err := releaseUserLevelLock("release_"+lockName, holder)
		require.ErrorIs(t, err, lockErr)
		require.False(t, isNull)
		requireUserLevelLockTxnUnlocked(t, service, userLevelLockProbeTxnID(owner, connID, "release_"+lockName, "release"))

		_, err = isUserLevelLockFree("free_"+lockName, holder)
		require.ErrorIs(t, err, lockErr)
		requireUserLevelLockTxnUnlocked(t, service, userLevelLockProbeTxnID(owner, connID, "free_"+lockName, "is_free"))
	})
}

func TestReleaseUserLevelLocksOnSessionCloseTimeoutDetachesLocalState(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		service.blockUnlock.Store(true)
		service.unlockStarted = make(chan struct{}, 1)

		for i := 0; i < 3; i++ {
			proc := newUserLevelLockTestProcess(t, services[0], "acc")
			name := fmt.Sprintf("close_timeout_detach_%d", i)

			v, err := getUserLevelLock(name, 0, proc)
			require.NoError(t, err)
			require.Equal(t, int64(1), v)
			require.NotEmpty(t, UserLevelLocksForMigration(proc))

			releaseUserLevelLocksOnSessionCloseWithTimeout(proc, 10*time.Millisecond)
			require.Empty(t, UserLevelLocksForMigration(proc))
		}

		userLevelLocks.Lock()
		counts, owners, sessions := len(userLevelLocks.counts), len(userLevelLocks.byOwner), len(userLevelLocks.ownerSessions)
		userLevelLocks.Unlock()
		require.Zero(t, counts)
		require.Zero(t, owners)
		require.Zero(t, sessions)
		require.Equal(t, 3, detachedUserLevelLockCleanupCount())
	})
}

func TestReleaseUserLevelLocksOnSessionCloseErrorTransfersCleanup(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		holder := newUserLevelLockTestProcess(t, services[0], "acc")
		contender := newUserLevelLockTestProcess(t, services[1], "acc")
		service.unlockErrOnce.Store(true)

		v, err := getUserLevelLock("close_error_cleanup", 0, holder)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
		states := UserLevelLocksForMigration(holder)
		require.Len(t, states, 1)
		require.Len(t, states[0].TxnIDs, 1)
		cleanupTxnID := append([]byte(nil), states[0].TxnIDs[0]...)

		releaseUserLevelLocksOnSessionCloseWithTimeout(holder, time.Second)
		require.Empty(t, UserLevelLocksForMigration(holder))

		require.Eventually(t, func() bool {
			v, err := getUserLevelLock("close_error_cleanup", 0, contender)
			return err == nil && v == 1
		}, 2*time.Second, 10*time.Millisecond)
		require.Eventually(t, func() bool {
			service.unlockMu.Lock()
			defer service.unlockMu.Unlock()
			var attempts int
			for _, txnID := range service.unlockedTxnIDs {
				if bytes.Equal(txnID, cleanupTxnID) {
					attempts++
				}
			}
			return attempts >= 2
		}, 2*time.Second, 10*time.Millisecond)
	})
}

func TestGetLockRetryIsFencedFromFailedAttemptCleanup(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		holder := newUserLevelLockTestProcess(t, services[0], "acc")
		contender := newUserLevelLockTestProcess(t, services[1], "acc")
		lockErr := moerr.NewInternalErrorNoCtx("lock response lost")
		service.lockErrAfterHold = lockErr
		service.unlockErrOnce.Store(true)

		v, err := getUserLevelLock("retry_fenced_cleanup", 0, holder)
		require.ErrorIs(t, err, lockErr)
		require.Equal(t, int64(0), v)
		require.Empty(t, UserLevelLocksForMigration(holder))
		service.lockErrAfterHold = nil

		require.Eventually(t, func() bool {
			v, err := getUserLevelLock("retry_fenced_cleanup", 0, holder)
			return err == nil && v == 1
		}, 2*time.Second, 10*time.Millisecond)

		v, err = getUserLevelLock("retry_fenced_cleanup", 0, contender)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)

		v, isNull, err := releaseUserLevelLock("retry_fenced_cleanup", holder)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)

		v, err = getUserLevelLock("retry_fenced_cleanup", 0, contender)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestReleaseUserLevelLocksOnSessionCloseDetachedCleanupReleasesAfterRecovery(t *testing.T) {
	for _, tc := range []struct {
		name             string
		contenderService int
	}{
		{name: "local-lock-table-owner", contenderService: 0},
		{name: "remote-lock-table-owner", contenderService: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runUserLevelLockTest(t, func(services []lockservice.LockService) {
				service := services[0].(*userLevelLockTestService)
				service.blockUnlock.Store(true)
				service.unlockStarted = make(chan struct{}, 1)

				holder := newUserLevelLockTestProcess(t, services[0], "acc")
				contender := newUserLevelLockTestProcess(t, services[tc.contenderService], "acc")
				lockName := "close_timeout_recovery_" + tc.name

				v, err := getUserLevelLock(lockName, 0, holder)
				require.NoError(t, err)
				require.Equal(t, int64(1), v)

				releaseUserLevelLocksOnSessionCloseWithTimeout(holder, 10*time.Millisecond)
				require.Empty(t, UserLevelLocksForMigration(holder))
				require.Equal(t, 1, detachedUserLevelLockCleanupCount())

				v, err = getUserLevelLock(lockName, 0, contender)
				require.NoError(t, err)
				require.Equal(t, int64(0), v)

				service.blockUnlock.Store(false)
				require.Eventually(t, func() bool {
					return detachedUserLevelLockCleanupCount() == 0
				}, 3*time.Second, 10*time.Millisecond)

				v, err = getUserLevelLock(lockName, 0, contender)
				require.NoError(t, err)
				require.Equal(t, int64(1), v)
			})
		})
	}
}

func TestReleaseUserLevelLocksOnSessionCloseRetainsSaturatedHandoffAndRecovers(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		service.blockUnlock.Store(true)
		holder := newUserLevelLockTestProcess(t, services[0], "acc")
		contender := newUserLevelLockTestProcess(t, services[1], "acc")
		lockName := "close_saturated_handoff_recovery"

		v, err := getUserLevelLock(lockName, 0, holder)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		owner := userLevelLockOwner(holder)
		connID := userLevelLockConnectionID(holder)
		states := UserLevelLocksForMigration(holder)
		chunks := userLevelLockCleanupChunks(userLevelLockOwnerCandidates(holder), connID, states)
		require.NotEmpty(t, chunks)
		firstKey := detachedUserLevelLockCleanupKey{
			serviceID: service.GetServiceID(),
			owner:     owner,
			name:      fmt.Sprintf("%s:%d", owner, 0),
			connID:    connID,
			kind:      "session_close",
		}
		fillDetachedUserLevelLockCleanupAdmissionForTest(service, firstKey, chunks[0])
		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.backlog = make(chan detachedUserLevelLockCleanupRequest, userLevelLockDetachedCleanupBacklog)
		detachedUserLevelLockCleanups.backlogStarted = true
		for i := 0; i < userLevelLockDetachedCleanupBacklog; i++ {
			detachedUserLevelLockCleanups.backlog <- detachedUserLevelLockCleanupRequest{
				ls:     service,
				key:    firstKey,
				txnIDs: [][]byte{[]byte(fmt.Sprintf("queued-close-%d", i))},
			}
		}
		detachedUserLevelLockCleanups.Unlock()

		releaseUserLevelLocksOnSessionCloseWithTimeout(holder, 10*time.Millisecond)
		v, err = getUserLevelLock(lockName, 0, contender)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)

		service.blockUnlock.Store(false)
		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.entries = make(map[detachedUserLevelLockCleanupKey]*detachedUserLevelLockCleanupEntry)
		for {
			select {
			case <-detachedUserLevelLockCleanups.queue:
			default:
				goto backlogDrainDone
			}
		}
	backlogDrainDone:
		for {
			select {
			case <-detachedUserLevelLockCleanups.backlog:
			default:
				detachedUserLevelLockCleanups.Unlock()
				goto waitForCleanup
			}
		}
	waitForCleanup:
		// The retained cleanup worker starts asynchronously. It may already own
		// the cleanup snapshot by the time this goroutine observes the shared
		// maps, so assert the durable ownership behavior instead of a transient
		// retainedCloseCleanups entry or which goroutine makes progress.
		_, _ = runRetainedUserLevelLockCleanupPass()
		require.Eventually(t, func() bool {
			return len(UserLevelLocksForMigration(holder)) == 0
		}, 3*time.Second, 10*time.Millisecond)
		require.Eventually(t, func() bool {
			v, err := getUserLevelLock(lockName, 0, contender)
			return err == nil && v == 1
		}, 3*time.Second, 10*time.Millisecond)
	})
}

func TestReleaseUserLevelLocksOnSessionClosePermanentOutageRetainsDedupedCleanup(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		service.blockUnlock.Store(true)
		service.unlockStarted = make(chan struct{}, 1)

		holder := newUserLevelLockTestProcess(t, services[0], "acc")
		contender := newUserLevelLockTestProcess(t, services[1], "acc")
		lockName := "close_timeout_permanent"

		for i := 0; i < 3; i++ {
			v, err := getUserLevelLock(fmt.Sprintf("%s_%d", lockName, i), 0, holder)
			require.NoError(t, err)
			require.Equal(t, int64(1), v)
			releaseUserLevelLocksOnSessionCloseWithTimeout(holder, 10*time.Millisecond)
			require.Empty(t, UserLevelLocksForMigration(holder))
			require.Equal(t, 1, detachedUserLevelLockCleanupCount())
		}

		v, err := getUserLevelLock(lockName+"_0", 0, contender)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)

		require.Never(t, func() bool {
			return detachedUserLevelLockCleanupCount() != 1
		}, 150*time.Millisecond, 10*time.Millisecond)
	})
}

func TestReleaseUserLevelLocksOnSessionCloseFencesReusedConnectionGeneration(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		service.blockUnlock.Store(true)
		service.unlockStarted = make(chan struct{}, 1)

		oldProc := newUserLevelLockTestProcess(t, services[0], "acc")
		oldProc.GetSessionInfo().ConnectionID = 1001
		lockName := "close_timeout_reused_conn"
		v, err := getUserLevelLock(lockName, 0, oldProc)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		releaseUserLevelLocksOnSessionCloseWithTimeout(oldProc, 10*time.Millisecond)
		require.Empty(t, UserLevelLocksForMigration(oldProc))
		require.Equal(t, 1, detachedUserLevelLockCleanupCount())

		reusedConnProc := newUserLevelLockTestProcess(t, services[0], "acc")
		reusedConnProc.GetSessionInfo().ConnectionID = 1001
		reusedConnProc.GetSessionInfo().SessionId = oldProc.GetSessionInfo().SessionId
		v, err = getUserLevelLock(lockName, 0, reusedConnProc)
		require.NoError(t, err)
		require.Equal(t, int64(0), v, "new session reusing the connection id must not be treated as reentrant")
		require.Empty(t, UserLevelLocksForMigration(reusedConnProc))

		service.blockUnlock.Store(false)
		require.Eventually(t, func() bool {
			return detachedUserLevelLockCleanupCount() == 0
		}, 3*time.Second, 10*time.Millisecond)

		v, err = getUserLevelLock(lockName, 0, reusedConnProc)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestReleaseUserLevelLocksOnSessionCloseSplitsOversizedCleanupBatch(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		service.blockUnlock.Store(true)
		service.unlockStarted = make(chan struct{}, 1)

		holder := newUserLevelLockTestProcess(t, services[0], "acc")
		for i := 0; i < userLevelLockDetachedCleanupMaxEntries+1; i++ {
			v, err := getUserLevelLock(fmt.Sprintf("close_oversized_batch_%d", i), 0, holder)
			require.NoError(t, err)
			require.Equal(t, int64(1), v)
		}
		require.Len(t, UserLevelLocksForMigration(holder), userLevelLockDetachedCleanupMaxEntries+1)

		releaseUserLevelLocksOnSessionCloseWithTimeout(holder, 10*time.Millisecond)
		require.Empty(t, UserLevelLocksForMigration(holder))
		expectedChunks := (userLevelLockDetachedCleanupMaxEntries + 1 + userLevelLockDetachedCleanupMaxTxnIDsPerEntry - 1) / userLevelLockDetachedCleanupMaxTxnIDsPerEntry
		require.Equal(t, expectedChunks, detachedUserLevelLockCleanupCountForKind("session_close"))
		require.LessOrEqual(t, detachedUserLevelLockCleanupMaxTxnIDCountForKind("session_close"), userLevelLockDetachedCleanupMaxTxnIDsPerEntry)
	})
}

func TestSessionCloseCleanupAdmissionRollbackOnLaterChunkFailure(t *testing.T) {
	resetUserLevelLocksForTest(t)
	service := &userLevelLockTestService{
		id:    "user-level-lock-atomic-admission",
		state: &userLevelLockTestState{locks: make(map[string]string)},
	}

	detachedUserLevelLockCleanups.Lock()
	oldEntries := detachedUserLevelLockCleanups.entries
	oldQueue := detachedUserLevelLockCleanups.queue
	oldStarted := detachedUserLevelLockCleanups.started
	detachedUserLevelLockCleanups.entries = make(map[detachedUserLevelLockCleanupKey]*detachedUserLevelLockCleanupEntry)
	detachedUserLevelLockCleanups.queue = make(chan detachedUserLevelLockCleanupKey, userLevelLockDetachedCleanupMaxEntries)
	detachedUserLevelLockCleanups.started = true
	detachedUserLevelLockCleanups.Unlock()
	t.Cleanup(func() {
		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.entries = oldEntries
		detachedUserLevelLockCleanups.queue = oldQueue
		detachedUserLevelLockCleanups.started = oldStarted
		detachedUserLevelLockCleanups.Unlock()
		resetUserLevelLocksForTest(t)
	})

	owner := "owner-atomic-admission"
	connID := uint64(1001)
	states := make([]UserLevelLockState, 0, userLevelLockDetachedCleanupMaxEntries+1)
	firstChunkTxnIDs := make([][]byte, 0, userLevelLockDetachedCleanupMaxTxnIDsPerEntry)
	for i := 0; i < userLevelLockDetachedCleanupMaxEntries+1; i++ {
		name := fmt.Sprintf("atomic_batch_%d", i)
		states = append(states, UserLevelLockState{Name: name, Count: 1})
		if len(firstChunkTxnIDs) < userLevelLockDetachedCleanupMaxTxnIDsPerEntry {
			firstChunkTxnIDs = append(firstChunkTxnIDs, userLevelLockTxnIDs(owner, connID, name)...)
		}
	}
	firstKey := detachedUserLevelLockCleanupKey{
		serviceID: service.GetServiceID(),
		owner:     owner,
		name:      fmt.Sprintf("%s:%d", owner, 0),
		connID:    connID,
		kind:      "session_close",
	}
	targetShard := detachedUserLevelLockOverflowShard(firstKey, firstChunkTxnIDs)

	detachedUserLevelLockCleanups.Lock()
	for shard := uint64(0); shard < userLevelLockDetachedCleanupOverflowShards; shard++ {
		if shard == targetShard {
			continue
		}
		key := detachedUserLevelLockOverflowCleanupKey(firstKey, shard)
		entry := &detachedUserLevelLockCleanupEntry{
			key:     key,
			ls:      service,
			backoff: userLevelLockDetachedCleanupInitialBackoff,
		}
		for i := 0; i < userLevelLockDetachedCleanupMaxTxnIDsPerEntry; i++ {
			entry.txnIDs = append(entry.txnIDs, []byte(fmt.Sprintf("full-%d-%d", shard, i)))
		}
		detachedUserLevelLockCleanups.entries[key] = entry
	}
	for i := 0; len(detachedUserLevelLockCleanups.entries) < userLevelLockDetachedCleanupMaxEntries; i++ {
		key := detachedUserLevelLockCleanupKey{
			serviceID: service.GetServiceID(),
			owner:     fmt.Sprintf("ordinary-owner-%d", i),
			name:      fmt.Sprintf("ordinary-lock-%d", i),
			connID:    uint64(i),
			kind:      "lock",
		}
		detachedUserLevelLockCleanups.entries[key] = &detachedUserLevelLockCleanupEntry{
			key:     key,
			ls:      service,
			txnIDs:  [][]byte{[]byte(fmt.Sprintf("ordinary-txn-%d", i))},
			backoff: userLevelLockDetachedCleanupInitialBackoff,
		}
	}
	targetOverflowKey := detachedUserLevelLockOverflowCleanupKey(firstKey, targetShard)
	entryCount := len(detachedUserLevelLockCleanups.entries)
	overflowEntry := detachedUserLevelLockCleanups.entries[targetOverflowKey]
	detachedUserLevelLockCleanups.Unlock()
	require.Equal(t, userLevelLockDetachedCleanupMaxEntries, entryCount)
	require.Nil(t, overflowEntry)

	require.False(t, enqueueDetachedUserLevelLockCleanups(service, []string{owner}, connID, states))

	detachedUserLevelLockCleanups.Lock()
	entryCount = len(detachedUserLevelLockCleanups.entries)
	overflowEntry = detachedUserLevelLockCleanups.entries[targetOverflowKey]
	detachedUserLevelLockCleanups.Unlock()
	require.Equal(t, userLevelLockDetachedCleanupMaxEntries, entryCount)
	require.Nil(t, overflowEntry)
}

func TestDetachedUserLevelLockCleanupPreservesConcurrentTxnIDs(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		service.blockUnlock.Store(true)
		service.unlockStarted = make(chan struct{}, 1)
		service.unlockResume = make(chan struct{})

		key := detachedUserLevelLockCleanupKey{
			serviceID: service.GetServiceID(),
			owner:     "owner-concurrent",
			name:      "lock-concurrent",
			connID:    1001,
			kind:      "lock",
		}
		txn1 := []byte("cleanup-concurrent-1")
		txn2 := []byte("cleanup-concurrent-2")
		service.unlockErrByTxnID = map[string]error{string(txn2): context.DeadlineExceeded}

		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.entries[key] = &detachedUserLevelLockCleanupEntry{
			key:     key,
			ls:      service,
			txnIDs:  [][]byte{txn1},
			queued:  true,
			backoff: userLevelLockDetachedCleanupInitialBackoff,
		}
		detachedUserLevelLockCleanups.Unlock()

		done := make(chan struct{})
		go func() {
			runDetachedUserLevelLockCleanupAttempt(key)
			close(done)
		}()

		select {
		case <-service.unlockStarted:
		case <-time.After(time.Second):
			t.Fatal("cleanup attempt did not start")
		}
		require.True(t, enqueueDetachedUserLevelLockTxnCleanup(service, key, [][]byte{txn2}))
		close(service.unlockResume)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("cleanup attempt did not finish")
		}

		require.Eventually(t, func() bool {
			detachedUserLevelLockCleanups.Lock()
			defer detachedUserLevelLockCleanups.Unlock()
			entry := detachedUserLevelLockCleanups.entries[key]
			return entry != nil && len(entry.txnIDs) == 1 && bytes.Equal(entry.txnIDs[0], txn2)
		}, 2*time.Second, 10*time.Millisecond)
	})
}

func TestDetachedUserLevelLockCleanupReschedulesAfterSuccessfulDrain(t *testing.T) {
	resetUserLevelLocksForTest(t)
	service := &userLevelLockTestService{
		id:    "user-level-lock-saturated-queue",
		state: &userLevelLockTestState{locks: make(map[string]string)},
	}

	detachedUserLevelLockCleanups.Lock()
	oldEntries := detachedUserLevelLockCleanups.entries
	oldQueue := detachedUserLevelLockCleanups.queue
	oldStarted := detachedUserLevelLockCleanups.started
	detachedUserLevelLockCleanups.entries = make(map[detachedUserLevelLockCleanupKey]*detachedUserLevelLockCleanupEntry)
	detachedUserLevelLockCleanups.queue = make(chan detachedUserLevelLockCleanupKey, userLevelLockDetachedCleanupMaxEntries)
	detachedUserLevelLockCleanups.started = true
	detachedUserLevelLockCleanups.Unlock()
	t.Cleanup(func() {
		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.entries = oldEntries
		detachedUserLevelLockCleanups.queue = oldQueue
		detachedUserLevelLockCleanups.started = oldStarted
		detachedUserLevelLockCleanups.Unlock()
		resetUserLevelLocksForTest(t)
	})

	scheduledKey := detachedUserLevelLockCleanupKey{
		serviceID: service.GetServiceID(),
		owner:     "owner-scheduled",
		name:      "lock-scheduled",
		connID:    1001,
		kind:      "lock",
	}
	blockedKey := detachedUserLevelLockCleanupKey{
		serviceID: service.GetServiceID(),
		owner:     "owner-blocked",
		name:      "lock-blocked",
		connID:    1002,
		kind:      "lock",
	}

	detachedUserLevelLockCleanups.Lock()
	detachedUserLevelLockCleanups.entries[scheduledKey] = &detachedUserLevelLockCleanupEntry{
		key:     scheduledKey,
		ls:      service,
		txnIDs:  [][]byte{[]byte("txn-scheduled")},
		queued:  true,
		backoff: userLevelLockDetachedCleanupInitialBackoff,
	}
	detachedUserLevelLockCleanups.queue <- scheduledKey
	for i := 1; i < userLevelLockDetachedCleanupMaxEntries; i++ {
		detachedUserLevelLockCleanups.queue <- detachedUserLevelLockCleanupKey{
			serviceID: service.GetServiceID(),
			owner:     fmt.Sprintf("dummy-owner-%d", i),
			name:      fmt.Sprintf("dummy-lock-%d", i),
			connID:    uint64(i),
			kind:      "dummy",
		}
	}
	detachedUserLevelLockCleanups.Unlock()

	require.True(t, enqueueDetachedUserLevelLockTxnCleanup(service, blockedKey, [][]byte{[]byte("txn-blocked")}))
	detachedUserLevelLockCleanups.Lock()
	entry := detachedUserLevelLockCleanups.entries[blockedKey]
	queued := entry != nil && entry.queued
	queueLen := len(detachedUserLevelLockCleanups.queue)
	detachedUserLevelLockCleanups.Unlock()
	require.NotNil(t, entry)
	require.False(t, queued)
	require.Equal(t, userLevelLockDetachedCleanupMaxEntries, queueLen)

	require.Equal(t, scheduledKey, <-detachedUserLevelLockCleanups.queue)
	runDetachedUserLevelLockCleanupAttempt(scheduledKey)

	detachedUserLevelLockCleanups.Lock()
	entry = detachedUserLevelLockCleanups.entries[blockedKey]
	queued = entry != nil && entry.queued
	detachedUserLevelLockCleanups.Unlock()
	require.NotNil(t, entry)
	require.True(t, queued)
}

func TestDetachedUserLevelLockCleanupQueueIsBoundedAndDeduped(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		service.blockUnlock.Store(true)
		// Keep the synthetic queue saturated until the admission assertions are
		// complete. Letting workers drain 1,024 unrelated entries makes the
		// session-close recovery assertion depend on CI scheduling.
		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.started = true
		detachedUserLevelLockCleanups.Unlock()
		enqueueLockCleanup := func(owner string, connID uint64, name string) bool {
			return enqueueDetachedUserLevelLockTxnCleanup(
				service,
				detachedUserLevelLockCleanupKey{
					serviceID: service.GetServiceID(),
					owner:     owner,
					name:      name,
					connID:    connID,
					kind:      "lock",
				},
				userLevelLockTxnIDs(owner, connID, name),
			)
		}

		for i := 0; i < userLevelLockDetachedCleanupMaxEntries; i++ {
			require.True(t, enqueueLockCleanup(fmt.Sprintf("owner-bounded-%d", i), 1001, "lock"))
		}
		require.Equal(t, userLevelLockDetachedCleanupMaxEntries, detachedUserLevelLockCleanupCount())
		require.True(t, enqueueLockCleanup("owner-bounded-extra", 1001, "overflow_lock"))
		require.LessOrEqual(t, detachedUserLevelLockCleanupCount(), userLevelLockDetachedCleanupMaxEntries+userLevelLockDetachedCleanupOverflowShards)
		require.Equal(t, 1, detachedUserLevelLockCleanupCountForKind("overflow"))

		states := []UserLevelLockState{
			{Name: "close_overload_a", Count: 1},
			{Name: "close_overload_b", Count: 1},
		}
		require.True(t, enqueueDetachedUserLevelLockCleanups(service, []string{"owner-close-overload"}, 1001, states))
		require.LessOrEqual(t, detachedUserLevelLockCleanupCount(), userLevelLockDetachedCleanupMaxEntries+userLevelLockDetachedCleanupOverflowShards)
		require.LessOrEqual(t, detachedUserLevelLockCleanupCountForKind("overflow"), userLevelLockDetachedCleanupOverflowShards)

		holder := newUserLevelLockTestProcess(t, services[0], "acc")
		contender := newUserLevelLockTestProcess(t, services[1], "acc")
		for _, name := range []string{"close_overload_a", "close_overload_b"} {
			v, err := getUserLevelLock(name, 0, holder)
			require.NoError(t, err)
			require.Equal(t, int64(1), v)
		}
		row := string(userLevelLockRow(holder, "close_overload_a"))
		service.state.Lock()
		cleanupTxnID := []byte(service.state.locks[row])
		service.state.Unlock()
		require.NotEmpty(t, cleanupTxnID)

		releaseUserLevelLocksOnSessionCloseWithTimeout(holder, 10*time.Millisecond)
		require.Empty(t, UserLevelLocksForMigration(holder))
		require.LessOrEqual(t, detachedUserLevelLockCleanupCountForKind("overflow"), userLevelLockDetachedCleanupOverflowShards)
		var cleanupKey detachedUserLevelLockCleanupKey
		detachedUserLevelLockCleanups.Lock()
		for key, entry := range detachedUserLevelLockCleanups.entries {
			for _, txnID := range entry.txnIDs {
				if bytes.Equal(txnID, cleanupTxnID) {
					cleanupKey = key
					break
				}
			}
			if cleanupKey.serviceID != "" {
				break
			}
		}
		detachedUserLevelLockCleanups.Unlock()
		require.NotEmpty(t, cleanupKey.serviceID)

		v, err := getUserLevelLock("close_overload_a", 0, contender)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)

		service.blockUnlock.Store(false)
		runDetachedUserLevelLockCleanupAttempt(cleanupKey)
		v, err = getUserLevelLock("close_overload_a", 0, contender)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestDetachedUserLevelLockCleanupFullBacklogHonorsContext(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		key := detachedUserLevelLockCleanupKey{
			serviceID: service.GetServiceID(),
			owner:     "owner-full-backlog",
			name:      "lock-full-backlog",
			connID:    1001,
			kind:      "lock",
		}
		txnIDs := make([][]byte, userLevelLockDetachedCleanupMaxTxnIDsPerEntry+1)
		for i := range txnIDs {
			txnIDs[i] = []byte(fmt.Sprintf("txn-full-backlog-%d", i))
		}

		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.backlog = make(chan detachedUserLevelLockCleanupRequest, userLevelLockDetachedCleanupBacklog)
		detachedUserLevelLockCleanups.backlogStarted = true
		for i := 0; i < userLevelLockDetachedCleanupBacklog; i++ {
			detachedUserLevelLockCleanups.backlog <- detachedUserLevelLockCleanupRequest{
				ls:     service,
				key:    key,
				txnIDs: [][]byte{[]byte(fmt.Sprintf("queued-%d", i))},
			}
		}
		detachedUserLevelLockCleanups.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		start := time.Now()
		require.False(t, handoffDetachedUserLevelLockTxnCleanup(ctx, service, key, txnIDs))
		require.Less(t, time.Since(start), 200*time.Millisecond)
	})
}

func fillDetachedUserLevelLockCleanupAdmissionForTest(
	service *userLevelLockTestService,
	key detachedUserLevelLockCleanupKey,
	txnIDs [][]byte,
) {
	shard := detachedUserLevelLockOverflowShard(key, txnIDs)
	detachedUserLevelLockCleanups.Lock()
	defer detachedUserLevelLockCleanups.Unlock()
	for i := uint64(0); i < userLevelLockDetachedCleanupOverflowShards; i++ {
		overflowKey := detachedUserLevelLockOverflowCleanupKey(key, (shard+i)%userLevelLockDetachedCleanupOverflowShards)
		entry := &detachedUserLevelLockCleanupEntry{
			key:     overflowKey,
			ls:      service,
			backoff: userLevelLockDetachedCleanupInitialBackoff,
		}
		for j := 0; j < userLevelLockDetachedCleanupMaxTxnIDsPerEntry; j++ {
			entry.txnIDs = append(entry.txnIDs, []byte(fmt.Sprintf("overflow-full-%d-%d", i, j)))
		}
		detachedUserLevelLockCleanups.entries[overflowKey] = entry
	}
	for i := 0; len(detachedUserLevelLockCleanups.entries) < userLevelLockDetachedCleanupMaxEntries; i++ {
		fillerKey := detachedUserLevelLockCleanupKey{
			serviceID: service.GetServiceID(),
			owner:     fmt.Sprintf("filler-owner-%d", i),
			name:      fmt.Sprintf("filler-lock-%d", i),
			connID:    uint64(i),
			kind:      "filler",
		}
		detachedUserLevelLockCleanups.entries[fillerKey] = &detachedUserLevelLockCleanupEntry{
			key:     fillerKey,
			ls:      service,
			txnIDs:  [][]byte{[]byte(fmt.Sprintf("filler-txn-%d", i))},
			backoff: userLevelLockDetachedCleanupInitialBackoff,
		}
	}
}

func TestFailedAttemptCleanupWaitsForBacklogAdmissionAndTransfersOwnership(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		service.blockUnlock.Store(true)
		key := detachedUserLevelLockCleanupKey{
			serviceID: service.GetServiceID(),
			owner:     "owner-failed-attempt-backlog",
			name:      "lock-failed-attempt-backlog",
			connID:    1001,
			kind:      "get_lock_failed",
		}
		txnID := []byte("txn-failed-attempt-backlog")
		fillDetachedUserLevelLockCleanupAdmissionForTest(service, key, [][]byte{txnID})

		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.backlog = make(chan detachedUserLevelLockCleanupRequest, userLevelLockDetachedCleanupBacklog)
		detachedUserLevelLockCleanups.backlogStarted = true
		for i := 0; i < userLevelLockDetachedCleanupBacklog; i++ {
			detachedUserLevelLockCleanups.backlog <- detachedUserLevelLockCleanupRequest{
				ls:     service,
				key:    key,
				txnIDs: [][]byte{[]byte(fmt.Sprintf("queued-%d", i))},
			}
		}
		detachedUserLevelLockCleanups.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- cleanupFailedUserLevelLockTxn(ctx, service, key, txnID)
		}()

		select {
		case err := <-done:
			require.Failf(t, "cleanup returned before backlog admission", "err=%v", err)
		case <-time.After(50 * time.Millisecond):
		}

		detachedUserLevelLockCleanups.Lock()
		<-detachedUserLevelLockCleanups.backlog
		detachedUserLevelLockCleanups.Unlock()

		require.NoError(t, <-done)
		detachedUserLevelLockCleanups.Lock()
		backlogLen := len(detachedUserLevelLockCleanups.backlog)
		found := false
		for len(detachedUserLevelLockCleanups.backlog) > 0 {
			req := <-detachedUserLevelLockCleanups.backlog
			if req.key == key && bytes.Equal(req.txnIDs[0], txnID) {
				found = true
			}
		}
		detachedUserLevelLockCleanups.Unlock()
		require.Equal(t, userLevelLockDetachedCleanupBacklog, backlogLen)
		require.True(t, found)
	})
}

func TestTimedOutFailedAttemptCleanupRetainsOwnershipAfterSaturatedHandoff(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		service.blockUnlock.Store(true)
		key := detachedUserLevelLockCleanupKey{
			serviceID: service.GetServiceID(),
			owner:     "owner-timeout-retained",
			name:      "lock-timeout-retained",
			connID:    1001,
			kind:      "get_lock_failed",
		}
		txnID := []byte("txn-timeout-retained")
		service.state.Lock()
		service.state.locks["row-timeout-retained"] = string(txnID)
		service.state.Unlock()
		fillDetachedUserLevelLockCleanupAdmissionForTest(service, key, [][]byte{txnID})
		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.backlog = make(chan detachedUserLevelLockCleanupRequest, userLevelLockDetachedCleanupBacklog)
		detachedUserLevelLockCleanups.backlogStarted = true
		for i := 0; i < userLevelLockDetachedCleanupBacklog; i++ {
			detachedUserLevelLockCleanups.backlog <- detachedUserLevelLockCleanupRequest{
				ls:     service,
				key:    key,
				txnIDs: [][]byte{[]byte(fmt.Sprintf("queued-timeout-%d", i))},
			}
		}
		detachedUserLevelLockCleanups.Unlock()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.NoError(t, cleanupFailedUserLevelLockTxn(ctx, service, key, txnID))
		userLevelLocks.Lock()
		_, retained := userLevelLocks.pendingCleanups[key]
		userLevelLocks.Unlock()
		require.True(t, retained)

		service.blockUnlock.Store(false)
		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.entries = make(map[detachedUserLevelLockCleanupKey]*detachedUserLevelLockCleanupEntry)
		for {
			select {
			case <-detachedUserLevelLockCleanups.queue:
			default:
				goto timeoutQueueDrained
			}
		}
	timeoutQueueDrained:
		for {
			select {
			case <-detachedUserLevelLockCleanups.backlog:
			default:
				goto timeoutBacklogDrained
			}
		}
	timeoutBacklogDrained:
		detachedUserLevelLockCleanups.Unlock()
		// retainDetachedUserLevelLockTxnCleanup starts a worker. Once unlocks
		// resume, that worker may finish before this goroutine runs a pass.
		// Drive a pass opportunistically, then assert only the terminal state.
		_, _ = runRetainedUserLevelLockCleanupPass()

		require.Eventually(t, func() bool {
			userLevelLocks.Lock()
			_, retained := userLevelLocks.pendingCleanups[key]
			userLevelLocks.Unlock()
			service.state.Lock()
			held := service.state.locks["row-timeout-retained"]
			service.state.Unlock()
			return !retained && held == ""
		}, 3*time.Second, 10*time.Millisecond)
	})
}

func TestSuccessfulProbeCleanupRetainsOwnershipAfterSaturatedHandoff(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		proc := newUserLevelLockTestProcess(t, services[0], "acc")
		owner, connID := ensureUserLevelLockIdentity(proc)
		name := "probe_retained_after_saturation"
		txnID := userLevelLockProbeTxnID(owner, connID, name, "release")
		key := userLevelLockFailedAttemptCleanupKey(service, owner, connID, name, "probe:release", txnID)
		service.state.Lock()
		service.state.locks[string(userLevelLockRow(proc, name))] = string(txnID)
		service.state.Unlock()
		service.blockUnlock.Store(true)
		fillDetachedUserLevelLockCleanupAdmissionForTest(service, key, [][]byte{txnID})
		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.backlogStarted = true
		for i := 0; i < userLevelLockDetachedCleanupBacklog; i++ {
			detachedUserLevelLockCleanups.backlog <- detachedUserLevelLockCleanupRequest{
				ls:     service,
				key:    key,
				txnIDs: [][]byte{[]byte(fmt.Sprintf("queued-probe-%d", i))},
			}
		}
		detachedUserLevelLockCleanups.Unlock()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := unlockUserLevelLockProbe(ctx, service, owner, connID, name, "release")
		require.Error(t, err)
		requireUserLevelLockCleanupOwned(t, key)

		service.blockUnlock.Store(false)
		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.entries = make(map[detachedUserLevelLockCleanupKey]*detachedUserLevelLockCleanupEntry)
		for {
			select {
			case <-detachedUserLevelLockCleanups.queue:
			default:
				goto probeQueueDrained
			}
		}
	probeQueueDrained:
		for {
			select {
			case <-detachedUserLevelLockCleanups.backlog:
			default:
				goto probeBacklogDrained
			}
		}
	probeBacklogDrained:
		detachedUserLevelLockCleanups.Unlock()
		// The retained worker races this explicit pass after blockUnlock is
		// cleared. Either goroutine may complete the cleanup, so progress from
		// this particular call is not part of the behavior under test.
		_, _ = runRetainedUserLevelLockCleanupPass()
		require.Eventually(t, func() bool {
			userLevelLocks.Lock()
			_, retained := userLevelLocks.pendingCleanups[key]
			userLevelLocks.Unlock()
			service.state.Lock()
			held := service.state.locks[string(userLevelLockRow(proc, name))]
			service.state.Unlock()
			return !retained && held == ""
		}, 3*time.Second, 10*time.Millisecond)
	})
}

func TestRetainedCleanupRemovesOnlyProcessedTxnIDs(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		defer holdRetainedUserLevelLockWorkerForTest(t)()
		service := services[0].(*userLevelLockTestService)
		key := detachedUserLevelLockCleanupKey{
			serviceID: service.GetServiceID(),
			owner:     "owner-retained-partial",
			name:      "lock-retained-partial",
			connID:    1001,
			kind:      "get_lock_failed",
		}
		txn1 := []byte("txn-retained-1")
		txn2 := []byte("txn-retained-2")
		require.True(t, retainDetachedUserLevelLockTxnCleanup(service, key, [][]byte{txn1}))
		userLevelLocks.Lock()
		snapshot := userLevelLocks.pendingCleanups[key]
		userLevelLocks.Unlock()
		require.True(t, retainDetachedUserLevelLockTxnCleanup(service, key, [][]byte{txn2}))

		userLevelLocks.Lock()
		removeRetainedUserLevelLockPendingTxnIDsLocked(key, snapshot.txnIDs)
		remaining := cloneUserLevelLockTxnIDs(userLevelLocks.pendingCleanups[key].txnIDs)
		removeRetainedUserLevelLockPendingTxnIDsLocked(key, remaining)
		// A late completion for the first snapshot must not recreate the entry.
		removeRetainedUserLevelLockPendingTxnIDsLocked(key, snapshot.txnIDs)
		_, pending := userLevelLocks.pendingCleanups[key]
		userLevelLocks.Unlock()
		require.Equal(t, [][]byte{txn2}, remaining)
		require.False(t, pending)
	})
}

func fillRetainedCleanupEntries(t *testing.T, service lockservice.LockService, n int) {
	t.Helper()
	for i := range n {
		key := detachedUserLevelLockCleanupKey{
			serviceID: service.GetServiceID(),
			owner:     fmt.Sprintf("owner-retained-%d", i),
			name:      fmt.Sprintf("lock-retained-%d", i),
			connID:    uint64(i + 1),
			kind:      "get_lock_failed",
		}
		require.True(t, retainDetachedUserLevelLockTxnCleanup(service, key, [][]byte{[]byte(fmt.Sprintf("txn-%d", i))}))
	}
}

func TestRetainedCleanupAdmissionIsBounded(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		defer holdRetainedUserLevelLockWorkerForTest(t)()
		service := services[0].(*userLevelLockTestService)
		fillRetainedCleanupEntries(t, service, userLevelLockRetainedCleanupMaxEntries-1)
		key := detachedUserLevelLockCleanupKey{
			serviceID: service.GetServiceID(),
			owner:     "owner-retained-last",
			name:      "lock-retained-last",
			connID:    9999,
			kind:      "get_lock_failed",
		}
		// Two callers can share the last slot. Releasing just one must
		// still keep it unavailable to a different key.
		shared := key
		shared.name = "shared"
		require.True(t, reserveRetainedUserLevelLockTxnCleanupSlot(service, shared))
		require.True(t, reserveRetainedUserLevelLockTxnCleanupSlot(service, shared))
		releaseRetainedUserLevelLockTxnCleanupSlot(shared)
		require.False(t, reserveRetainedUserLevelLockTxnCleanupSlot(service, key))
		releaseRetainedUserLevelLockTxnCleanupSlot(shared)
		require.True(t, retainDetachedUserLevelLockTxnCleanup(service, key, [][]byte{[]byte("last")}))
		require.False(t, retainDetachedUserLevelLockTxnCleanup(service, shared, [][]byte{[]byte("txn-overflow")}))
		userLevelLocks.Lock()
		pending := len(userLevelLocks.pendingCleanups)
		userLevelLocks.Unlock()
		require.Equal(t, userLevelLockRetainedCleanupMaxEntries, pending)
	})
}

func TestProbeDoesNotAcquireWhenCleanupReservationIsFull(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		defer holdRetainedUserLevelLockWorkerForTest(t)()
		service := services[0].(*userLevelLockTestService)
		fillRetainedCleanupEntries(t, service, userLevelLockRetainedCleanupMaxEntries)
		proc := newUserLevelLockTestProcess(t, services[0], "acc")
		name := "probe_capacity_full"
		_, isNull, err := releaseUserLevelLock(name, proc)
		require.ErrorContains(t, err, "user-level lock cleanup capacity is full")
		require.False(t, isNull)
		service.state.Lock()
		held := service.state.locks[string(userLevelLockRow(proc, name))]
		service.state.Unlock()
		require.Empty(t, held)
	})
}

func TestSessionCloseRetainsCleanupWhenRetainedCapIsFull(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		defer holdRetainedUserLevelLockWorkerForTest(t)()
		service := services[0].(*userLevelLockTestService)
		service.blockUnlock.Store(true)
		defer service.blockUnlock.Store(false)
		holder := newUserLevelLockTestProcess(t, services[0], "acc")
		contender := newUserLevelLockTestProcess(t, services[1], "acc")
		name := "close_capacity_full"
		v, err := getUserLevelLock(name, 0, holder)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		fillRetainedCleanupEntries(t, service, userLevelLockRetainedCleanupMaxEntries-1)
		owner := userLevelLockOwner(holder)
		connID := userLevelLockConnectionID(holder)
		states := UserLevelLocksForMigration(holder)
		chunks := userLevelLockCleanupChunks(userLevelLockOwnerCandidates(holder), connID, states)
		require.NotEmpty(t, chunks)
		firstKey := detachedUserLevelLockCleanupKey{
			serviceID: service.GetServiceID(),
			owner:     owner,
			name:      fmt.Sprintf("%s:%d", owner, 0),
			connID:    connID,
			kind:      "session_close",
		}
		fillDetachedUserLevelLockCleanupAdmissionForTest(service, firstKey, chunks[0])
		detachedUserLevelLockCleanups.Lock()
		// Keep the synthetic backlog saturated. Starting its consumer here would
		// make capacity availability depend on goroutine scheduling and allow the
		// close cleanup to bypass the retained fallback this test exercises.
		detachedUserLevelLockCleanups.backlogStarted = true
		for i := 0; i < userLevelLockDetachedCleanupBacklog; i++ {
			detachedUserLevelLockCleanups.backlog <- detachedUserLevelLockCleanupRequest{
				ls:     service,
				key:    firstKey,
				txnIDs: [][]byte{[]byte(fmt.Sprintf("queued-close-cap-%d", i))},
			}
		}
		detachedUserLevelLockCleanups.Unlock()

		releaseUserLevelLocksOnSessionCloseWithTimeout(holder, 10*time.Millisecond)
		userLevelLocks.Lock()
		_, retained := userLevelLocks.retainedCloseCleanups[owner]
		userLevelLocks.Unlock()
		require.True(t, retained)
		require.NotEmpty(t, UserLevelLocksForMigration(holder))

		// Remove only the synthetic admission pressure, then verify the durable
		// outcome using the retained owner's normal cleanup pass.
		service.blockUnlock.Store(false)
		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.entries = make(map[detachedUserLevelLockCleanupKey]*detachedUserLevelLockCleanupEntry)
		for {
			select {
			case <-detachedUserLevelLockCleanups.queue:
			default:
				goto closeCapacityQueueDrained
			}
		}
	closeCapacityQueueDrained:
		for {
			select {
			case <-detachedUserLevelLockCleanups.backlog:
			default:
				goto closeCapacityBacklogDrained
			}
		}
	closeCapacityBacklogDrained:
		detachedUserLevelLockCleanups.Unlock()
		_, _ = runRetainedUserLevelLockCleanupPass()

		row := string(userLevelLockRow(holder, name))
		require.Eventually(t, func() bool {
			service.state.Lock()
			held := service.state.locks[row]
			service.state.Unlock()
			return held == "" && len(UserLevelLocksForMigration(holder)) == 0
		}, 3*time.Second, 10*time.Millisecond)

		v, err = getUserLevelLock(name, 0, contender)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestActiveUserLevelLockOwnersBoundRetainedCloseCleanupGrowth(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		defer holdRetainedUserLevelLockWorkerForTest(t)()
		service := services[0].(*userLevelLockTestService)
		userLevelLocks.Lock()
		for i := 0; i < userLevelLockRetainedCleanupMaxEntries; i++ {
			owner := fmt.Sprintf("owner-active-close-cap-%d", i)
			name := fmt.Sprintf("lock-active-close-cap-%d", i)
			key := userLevelLockKey{owner: owner, name: name}
			userLevelLocks.counts[key] = 1
			userLevelLocks.txnIDs[key] = [][]byte{[]byte(fmt.Sprintf("txn-active-close-cap-%d", i))}
			userLevelLocks.byOwner[owner] = map[string]struct{}{name: {}}
			userLevelLocks.ownerSessions[owner] = fmt.Sprintf("session-active-close-cap-%d", i)
		}
		entryCount := retainedUserLevelLockCleanupEntryCountLocked()
		userLevelLocks.Unlock()
		require.Equal(t, userLevelLockRetainedCleanupMaxEntries, entryCount)

		proc := newUserLevelLockTestProcess(t, services[0], "acc")
		v, err := getUserLevelLock("active_close_cap_rejected", 0, proc)
		require.Error(t, err)
		require.Equal(t, int64(0), v)
		service.state.Lock()
		held := service.state.locks[string(userLevelLockRow(proc, "active_close_cap_rejected"))]
		service.state.Unlock()
		require.Empty(t, held)

		require.True(t, retainUserLevelLockCloseCleanup(
			service,
			[]string{"owner-active-close-cap-0"},
			"owner-active-close-cap-0",
			"session-active-close-cap-0",
			1,
		))
		userLevelLocks.Lock()
		entryCount = retainedUserLevelLockCleanupEntryCountLocked()
		userLevelLocks.Unlock()
		require.Equal(t, userLevelLockRetainedCleanupMaxEntries, entryCount)

		require.False(t, retainUserLevelLockCloseCleanup(
			service,
			[]string{"owner-active-close-cap-overflow"},
			"owner-active-close-cap-overflow",
			"session-active-close-cap-overflow",
			9999,
		))
		userLevelLocks.Lock()
		retainedCloseCleanupCount := len(userLevelLocks.retainedCloseCleanups)
		entryCount = retainedUserLevelLockCleanupEntryCountLocked()
		userLevelLocks.Unlock()
		require.Equal(t, 1, retainedCloseCleanupCount)
		require.Equal(t, userLevelLockRetainedCleanupMaxEntries, entryCount)
	})
}

func TestDetachedUserLevelLockCleanupBacklogBatchAdmissionIsAtomic(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		service := services[0].(*userLevelLockTestService)
		key := detachedUserLevelLockCleanupKey{
			serviceID: service.GetServiceID(),
			owner:     "owner-batch-backlog",
			name:      "lock-batch-backlog",
			connID:    1001,
			kind:      "session_close",
		}

		detachedUserLevelLockCleanups.Lock()
		detachedUserLevelLockCleanups.backlog = make(chan detachedUserLevelLockCleanupRequest, userLevelLockDetachedCleanupBacklog)
		detachedUserLevelLockCleanups.backlogStarted = true
		for i := 0; i < userLevelLockDetachedCleanupBacklog-1; i++ {
			detachedUserLevelLockCleanups.backlog <- detachedUserLevelLockCleanupRequest{
				ls:     service,
				key:    key,
				txnIDs: [][]byte{[]byte(fmt.Sprintf("queued-%d", i))},
			}
		}
		before := len(detachedUserLevelLockCleanups.backlog)
		detachedUserLevelLockCleanups.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		requests := []detachedUserLevelLockCleanupRequest{
			{ls: service, key: key, txnIDs: [][]byte{[]byte("txn-batch-0")}},
			{ls: service, key: key, txnIDs: [][]byte{[]byte("txn-batch-1")}},
		}
		require.False(t, handoffDetachedUserLevelLockBacklogCleanups(ctx, requests))

		detachedUserLevelLockCleanups.Lock()
		after := len(detachedUserLevelLockCleanups.backlog)
		detachedUserLevelLockCleanups.Unlock()
		require.Equal(t, before, after)
	})
}

func TestDetachedUserLevelLockCleanupEntryPayloadIsBounded(t *testing.T) {
	const limit = userLevelLockDetachedCleanupMaxTxnIDsPerEntry
	ids := make([][]byte, limit)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("txn-%d", i))
	}
	entry := &detachedUserLevelLockCleanupEntry{}
	// Exercise the last free slot without rebuilding the deduplication map for each ID.
	require.True(t, mergeDetachedUserLevelLockTxnIDs(entry, ids[:limit-1]))
	require.Len(t, entry.txnIDs, limit-1)
	require.True(t, mergeDetachedUserLevelLockTxnIDs(entry, ids[limit-1:]))
	require.Equal(t, ids, entry.txnIDs)
	require.True(t, mergeDetachedUserLevelLockTxnIDs(entry, ids[:1]))
	require.False(t, mergeDetachedUserLevelLockTxnIDs(entry, [][]byte{[]byte("txn-overflow")}))
	require.Equal(t, ids, entry.txnIDs)
}

func TestReleaseAndIsFreeProbeUnlocksHonorCancellationAndCleanupAfterRecovery(t *testing.T) {
	for _, tc := range []struct {
		name string
		fn   func(string, *process.Process) error
	}{
		{
			name: "release_lock_probe",
			fn: func(name string, proc *process.Process) error {
				_, _, err := releaseUserLevelLock(name, proc)
				return err
			},
		},
		{
			name: "is_free_lock_probe",
			fn: func(name string, proc *process.Process) error {
				_, err := isUserLevelLockFree(name, proc)
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runUserLevelLockTest(t, func(services []lockservice.LockService) {
				service := services[0].(*userLevelLockTestService)
				service.blockUnlock.Store(true)
				proc := newUserLevelLockTestProcess(t, services[0], "acc")
				ctx, cancel := context.WithCancel(context.Background())
				proc.BuildPipelineContext(ctx)
				cancel()

				lockName := "probe_cancel_" + tc.name
				owner := userLevelLockOwner(proc)
				connID := userLevelLockConnectionID(proc)
				probeType := "release"
				if tc.name == "is_free_lock_probe" {
					probeType = "is_free"
				}
				txnID := userLevelLockProbeTxnID(owner, connID, lockName, probeType)
				cleanupKey := userLevelLockFailedAttemptCleanupKey(service, owner, connID, lockName, "probe:"+probeType, txnID)
				err := tc.fn(lockName, proc)
				require.ErrorIs(t, err, context.Canceled)
				requireUserLevelLockCleanupOwned(t, cleanupKey)

				state := service.state
				state.Lock()
				held := state.locks[string(userLevelLockRow(proc, lockName))]
				state.Unlock()
				require.NotEmpty(t, held)

				service.blockUnlock.Store(false)
				require.Eventually(t, func() bool {
					if userLevelLockCleanupOwned(cleanupKey) {
						return false
					}
					state.Lock()
					held := state.locks[string(userLevelLockRow(proc, lockName))]
					state.Unlock()
					return held == ""
				}, 3*time.Second, 10*time.Millisecond)
				state.Lock()
				held = state.locks[string(userLevelLockRow(proc, lockName))]
				state.Unlock()
				require.Empty(t, held)
			})
		})
	}
}

func TestReleaseLockLegacyTxnIDCompatible(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")
		owner := userLevelLockOwner(proc1)
		state := services[0].(*userLevelLockTestService).state
		name := "legacy_release"

		state.Lock()
		state.locks[string(userLevelLockRow(proc1, name))] = string(userLevelLockTxnIDOld(owner, name))
		state.Unlock()
		trackUserLevelLock(owner, name)

		v, isNull, err := releaseUserLevelLock(name, proc1)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)

		v, err = getUserLevelLock(name, 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestReleaseLockPreGenerationLegacyTxnIDCompatible(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc1.GetSessionInfo().ConnectionID = 1001
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")
		legacyOwner := proc1.GetSessionInfo().SessionId.String()
		owner, _ := ensureUserLevelLockIdentity(proc1)
		state := services[0].(*userLevelLockTestService).state
		name := "legacy_uuid_release"

		state.Lock()
		state.locks[string(userLevelLockRow(proc1, name))] = string(userLevelLockTxnIDOld(legacyOwner, name))
		state.Unlock()
		trackUserLevelLock(owner, name)

		v, isNull, err := releaseUserLevelLock(name, proc1)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)

		v, err = getUserLevelLock(name, 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestReleaseAllUserLevelLocksLegacyTxnIDCompatible(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")
		owner := userLevelLockOwner(proc1)
		state := services[0].(*userLevelLockTestService).state

		state.Lock()
		state.locks[string(userLevelLockRow(proc1, "legacy_all_a"))] = string(userLevelLockTxnIDOld(owner, "legacy_all_a"))
		state.locks[string(userLevelLockRow(proc1, "legacy_all_b"))] = string(userLevelLockTxnIDOld(owner, "legacy_all_b"))
		state.Unlock()
		trackUserLevelLock(owner, "legacy_all_a")
		trackUserLevelLock(owner, "legacy_all_a")
		trackUserLevelLock(owner, "legacy_all_b")

		released, err := releaseAllUserLevelLocks(proc1)
		require.NoError(t, err)
		require.Equal(t, int64(3), released)

		v, err := getUserLevelLock("legacy_all_a", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		v, err = getUserLevelLock("legacy_all_b", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestReleaseLockNeverCreatedReturnsNull(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		v, isNull, err := releaseUserLevelLock("missing_lock", proc1)
		require.NoError(t, err)
		require.True(t, isNull, "RELEASE_LOCK on never-created lock should return NULL")
		require.Equal(t, int64(0), v)
	})
}

func TestReleaseLockAlreadyReleasedReturnsNull(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		v, err := getUserLevelLock("release_twice", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		v, isNull, err := releaseUserLevelLock("release_twice", proc1)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)

		v, isNull, err = releaseUserLevelLock("release_twice", proc1)
		require.NoError(t, err)
		require.True(t, isNull, "RELEASE_LOCK on already-released lock should return NULL")
		require.Equal(t, int64(0), v)
	})
}

func TestReleaseLockHeldByOtherSessionReturnsZero(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")

		v, err := getUserLevelLock("other_session", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		v, isNull, err := releaseUserLevelLock("other_session", proc2)
		require.NoError(t, err)
		require.False(t, isNull, "RELEASE_LOCK held by other session should return 0 (not NULL)")
		require.Equal(t, int64(0), v)
	})
}

func TestUserLevelLockNameTooLong(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		overlong := strings.Repeat("x", maxUserLevelLockNameLength+1)

		_, err := getUserLevelLock(overlong, 0, proc1)
		require.Error(t, err)

		_, _, err = releaseUserLevelLock(overlong, proc1)
		require.Error(t, err)

		_, err = isUserLevelLockFree(overlong, proc1)
		require.Error(t, err)
	})
}

func TestUserLevelLockNameMaxLength(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		exact64 := strings.Repeat("x", maxUserLevelLockNameLength)

		v, err := getUserLevelLock(exact64, 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		v, isNull, err := releaseUserLevelLock(exact64, proc1)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)

		v, err = isUserLevelLockFree(exact64, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)
	})
}

func TestUserLevelLockEmptyName(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")

		_, err := getUserLevelLock("", 0, proc1)
		require.Error(t, err, "GET_LOCK with empty name should return error")

		_, _, err = releaseUserLevelLock("", proc1)
		require.Error(t, err, "RELEASE_LOCK with empty name should return error")

		_, err = isUserLevelLockFree("", proc1)
		require.Error(t, err, "IS_FREE_LOCK with empty name should return error")
	})
}

func TestUserLevelLockNameContainsNUL(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		name := "bad\x00lock"

		_, err := getUserLevelLock(name, 0, proc1)
		require.Error(t, err)

		_, _, err = releaseUserLevelLock(name, proc1)
		require.Error(t, err)

		_, err = isUserLevelLockFree(name, proc1)
		require.Error(t, err)

		_, _, err = isUserLevelLockUsed(name, proc1)
		require.Error(t, err)
	})
}

func TestUserLevelLockCaseInsensitive(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")
		proc2 := newUserLevelLockTestProcess(t, services[1], "acc")

		// Session A acquires lock with mixed-case name.
		v, err := getUserLevelLock("Case_Lock", 0, proc1)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		// Different casing maps to the same lock identity.
		v, err = getUserLevelLock("CASE_LOCK", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)

		// Lowercase is also the same lock identity.
		v, err = getUserLevelLock("case_lock", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)

		// A different case from the held lock should still report in use.
		v, err = isUserLevelLockFree("case_LOCK", proc2)
		require.NoError(t, err)
		require.Equal(t, int64(0), v)

		// Releasing a different case from the held lock should release it.
		v, isNull, err := releaseUserLevelLock("case_LOCK", proc1)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)

		// The original mixed-case lock name is now available to session B.
		v, err = getUserLevelLock("Case_Lock", 0, proc2)
		require.NoError(t, err)
		require.Equal(t, int64(1), v)

		// Cleanup.
		v, isNull, err = releaseUserLevelLock("case_lock", proc2)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)
	})
}

func TestUserLevelLockMultibyteBoundary(t *testing.T) {
	runUserLevelLockTest(t, func(services []lockservice.LockService) {
		proc1 := newUserLevelLockTestProcess(t, services[0], "acc")

		// 64 Chinese characters — each is 3 bytes in UTF-8, so 192 bytes total.
		// MySQL enforces the limit in characters, not bytes, so this should be valid.
		exact64chars := strings.Repeat("中", maxUserLevelLockNameLength)

		v, err := getUserLevelLock(exact64chars, 0, proc1)
		require.NoError(t, err, "64 Chinese characters should be valid")
		require.Equal(t, int64(1), v)

		v, isNull, err := releaseUserLevelLock(exact64chars, proc1)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), v)

		// 65 Chinese characters — exceeds the 64-character limit.
		overlongChars := strings.Repeat("中", maxUserLevelLockNameLength+1)
		_, err = getUserLevelLock(overlongChars, 0, proc1)
		require.Error(t, err, "65 Chinese characters should be rejected")

		_, _, err = releaseUserLevelLock(overlongChars, proc1)
		require.Error(t, err)

		_, err = isUserLevelLockFree(overlongChars, proc1)
		require.Error(t, err)
	})
}

func TestBitCast(t *testing.T) {
	runFunctionCases(t, BitCast, []functionCase{
		newFunctionCase("test Decode Int8", wantColumn(types.T_int8, []int8{97, 115, 0}, 2),
			NewFunctionTestInput(types.New(types.T_varbinary, 10, 0),
				[]string{"a", "s", ""},
				[]bool{false, false, true}),
			inputColumn(types.T_int8, []int8{0})),
		newFunctionCase("test Decode Int16",
			wantColumn(types.T_int16, []int16{29537, 26212, 0}, 2),
			NewFunctionTestInput(types.New(types.T_varbinary, 10, 0),
				[]string{"as", "df", ""},
				[]bool{false, false, true}),
			inputColumn(types.T_int16, []int16{0})),
		newFunctionCase("test Decode Int32",
			wantColumn(types.T_int32, []int32{1717859169, 996961130, 0}, 2),
			NewFunctionTestInput(types.New(types.T_varbinary, 10, 0),
				[]string{"asdf", "jkl;", ""},
				[]bool{false, false, true}),
			inputColumn(types.T_int32, []int32{0})),
		newFunctionCase("test Decode Int64",
			wantColumn(types.T_int64, []int64{4281915450451063649, 0}, 1),
			NewFunctionTestInput(types.New(types.T_varbinary, 10, 0),
				[]string{"asdfjkl;", ""},
				[]bool{false, true}),
			int64Col(0)),
	})
}

func TestSHA1(t *testing.T) {
	runFunctionCases(t, SHA1Func, []functionCase{
		newFunctionCase("test sha1",
			wantColumn(types.T_varchar, []string{"a9993e364706816aba3e25717850c26c9cd0d89d", "da39a3ee5e6b4b0d3255bfef95601890afd80709", ""}, 2),
			inputColumn(types.T_varchar, []string{"abc", "", ""}, 2)),
	})
}

func TestHllCardinality(t *testing.T) {
	sketch := hll.NewNoSparse()
	sketch.Insert([]byte("a"))
	sketch.Insert([]byte("b"))
	sketch.Insert([]byte("b"))
	data, err := sketch.MarshalBinary()
	require.NoError(t, err)

	testCases := []functionCase{
		newFunctionCase("test hll cardinality", wantColumn(types.T_uint64, []uint64{2, 0, 2}, 1),
			inputColumn(types.T_varbinary, []string{string(data), "", string(data)}, 1)),
		newFunctionCase("test invalid hll sketch",
			NewFunctionTestResult(types.T_uint64.ToType(), true, []uint64{0}, nil),
			inputColumn(types.T_varbinary, []string{"bad"})),
	}

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range testCases {
		tc.check(t, proc, HllCardinality)
	}
}

func TestParseDateExtractPartsVarcharTemporalValidation(t *testing.T) {
	tests := []struct {
		name       string
		input      string
		ok         bool
		month, day uint8
	}{
		{name: "ISO datetime", input: "2024-01-01T12:34:56", ok: true, month: 1, day: 1},
		{name: "slash date", input: "2024/01/15", ok: true, month: 1, day: 15},
		{name: "colon datetime", input: "2024:01:15T12:34:56", ok: true, month: 1, day: 15},
		{name: "valid year zero", input: "0000-01-01", ok: true, month: 1, day: 1},
		{name: "invalid year zero leap day", input: "0000-02-29"},
		{name: "invalid month separator", input: "2024-0x-01"},
		{name: "hour out of range", input: "2024-01-01 24:00:00"},
		{name: "minute out of range", input: "2024-01-01 23:60:00"},
		{name: "oversized year", input: "4294967297-01-01"},
		{name: "dangling ISO separator", input: "2024-01-01T"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			parts, ok := parseDateExtractParts(test.input)
			require.Equal(t, test.ok, ok)
			if ok {
				assert.Equal(t, test.month, parts.month)
				assert.Equal(t, test.day, parts.day)
			}
		})
	}
}

func TestDateStringExtractorsYearZeroAndLegacyDelimiters(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	input := []FunctionTestInput{
		varcharCol("0000-01-01", "2024/01/15", "2024:01:15T12:34:56", "0000-02-29"),
	}
	nulls := []bool{false, false, false, true}
	tests := []struct {
		name   string
		result FunctionTestResult
		fn     fEvalFn
	}{
		{
			name:   "day of month",
			result: NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{1, 15, 15, 0}, nulls),
			fn:     DateStringToDay,
		},
		{
			name:   "day name",
			result: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"Sunday", "Monday", "Monday", ""}, nulls),
			fn:     DateStringToDayName,
		},
		{
			name:   "month name",
			result: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"January", "January", "January", ""}, nulls),
			fn:     DateStringToMonthName,
		},
		{
			name:   "quarter",
			result: NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{1, 1, 1, 0}, nulls),
			fn:     DateStringToQuarter,
		},
		{
			name:   "week of year",
			result: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{52, 3, 3, 0}, nulls),
			fn:     DateStringToWeekOfYear,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			requireFunction(t, proc, test.fn, test.result, input...)
		})
	}
}
func TestCheckAsyncDatalinkSourceEligibility(t *testing.T) {
	proc := newSQLFileAccessTestProc(t)
	fc := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_datalink.ToType(), []string{"file:///owned/not-opened", "://invalid", ""}, []bool{false, false, true}),
		inputColumn(types.T_bool, []bool{false, false, true}),
	}, wantColumn(types.T_bool, []bool{true, true, true}), CheckAsyncDatalinkSource)
	defer fc.Free()
	ok, info := fc.Run()
	require.True(t, ok, info)
	denied := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_datalink.ToType(), []string{"file:///owned/not-opened"}, nil),
		inputColumn(types.T_bool, []bool{true}),
	}, NewFunctionTestResult(types.T_bool.ToType(), false, nil, nil), CheckAsyncDatalinkSource)
	defer denied.Free()
	require.NoError(t, denied.result.PreExtendAndReset(denied.fnLength))
	require.ErrorContains(t, denied.fn(denied.parameters, denied.result, proc, denied.fnLength, nil), "asynchronous indexes require remote Datalink sources")
}

func TestExplicitLastInsertID(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.Base.LastInsertID = new(uint64)
	typ := types.T_uint64.ToType()
	for _, tc := range []struct {
		value uint64
		null  bool
	}{{77, false}, {0, true}, {42, false}, {0, false}} {
		proc.ResetStatementInsertIDs()
		require.False(t, proc.HasExplicitInsertID())
		values := []uint64{tc.value}
		nulls := []bool{tc.null}
		requireFunction(t, proc, SetLastInsertID,
			NewFunctionTestResult(typ, false, values, nulls),
			NewFunctionTestInput(typ, values, nulls))
		require.True(t, proc.HasExplicitInsertID())
		require.Equal(t, tc.value, proc.GetLastInsertID())
		require.Zero(t, proc.GetStatementLastInsertID())
	}
}
