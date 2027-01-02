// Copyright 2021 - 2025 Matrix Origin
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
	"math"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestLeast(t *testing.T) {
	runFunctionCases(t, leastFn, []functionCase{
		// Test int8
		newFunctionCase("test least int8", wantColumn(types.T_int8, []int8{1, 1, -3, 5, -10}),
			inputColumn(types.T_int8, []int8{1, 5, -3, 10, -5}),
			inputColumn(types.T_int8, []int8{2, 3, -1, 5, -10}),
			inputColumn(types.T_int8, []int8{3, 1, 0, 8, -2})),
		// Test int64
		newFunctionCase("test least int64",
			wantColumn(types.T_int64, []int64{50, -50, -10, 150, -200}),
			int64Col(100, -50, 0, 200, -100),
			int64Col(50, -30, -10, 150, -200)),
		// Test uint64
		newFunctionCase("test least uint64",
			wantColumn(types.T_uint64, []uint64{50, 30, 150, 10, 5}),
			inputColumn(types.T_uint64, []uint64{100, 50, 200, 10, 5}),
			inputColumn(types.T_uint64, []uint64{50, 30, 150, 20, 15})),
		// Test float64
		newFunctionCase("test least float64",
			wantColumn(types.T_float64, []float64{1.5, -2.3, 0.0, 8.5, -10.7}),
			inputColumn(types.T_float64, []float64{1.5, -2.3, 0.0, 10.5, -5.7}),
			inputColumn(types.T_float64, []float64{2.5, -1.3, 0.5, 8.5, -10.7})),
		// Test bool
		newFunctionCase("test least bool",
			wantColumn(types.T_bool, []bool{false, false, false, false}),
			inputColumn(types.T_bool, []bool{true, false, true, false}),
			inputColumn(types.T_bool, []bool{false, true, false, true})),
		// Test varchar
		newFunctionCase("test least varchar",
			wantColumn(types.T_varchar, []string{"apple", "ant", "cherry", "cat"}),
			varcharCol("apple", "banana", "cherry", "date"),
			varcharCol("zebra", "ant", "dog", "cat")),
		// Test date
		newFunctionCase("test least date",
			wantColumn(types.T_date, []types.Date{types.Date(1000), types.Date(1800), types.Date(1400)}),
			inputColumn(types.T_date, []types.Date{types.Date(1000), types.Date(2000), types.Date(1500)}),
			inputColumn(types.T_date, []types.Date{types.Date(1200), types.Date(1800), types.Date(1400)})),
		// Test with nulls
		newFunctionCase("test least with nulls",
			wantColumn(types.T_int64, []int64{5, 15, 25}, 1, 2),
			inputColumn(types.T_int64, []int64{10, 20, 30}, 1),
			inputColumn(types.T_int64, []int64{5, 15, 25}, 2)),
		// Test single argument
		newFunctionCase("test least single argument",
			wantColumn(types.T_int64, []int64{42, 100, -50}),
			int64Col(42, 100, -50)),
		// Test three arguments
		newFunctionCase("test least three arguments",
			wantColumn(types.T_int64, []int64{5, 12, 25}),
			int64Col(10, 20, 30),
			int64Col(5, 15, 25),
			int64Col(8, 12, 35)),
	})
}

func TestGreatest(t *testing.T) {
	runFunctionCases(t, greatestFn, []functionCase{
		// Test int8
		newFunctionCase("test greatest int8", wantColumn(types.T_int8, []int8{3, 5, 0, 10, -2}),
			inputColumn(types.T_int8, []int8{1, 5, -3, 10, -5}),
			inputColumn(types.T_int8, []int8{2, 3, -1, 5, -10}),
			inputColumn(types.T_int8, []int8{3, 1, 0, 8, -2})),
		// Test int64
		newFunctionCase("test greatest int64",
			wantColumn(types.T_int64, []int64{100, -30, 0, 200, -100}),
			int64Col(100, -50, 0, 200, -100),
			int64Col(50, -30, -10, 150, -200)),
		// Test uint64
		newFunctionCase("test greatest uint64",
			wantColumn(types.T_uint64, []uint64{100, 50, 200, 20, 15}),
			inputColumn(types.T_uint64, []uint64{100, 50, 200, 10, 5}),
			inputColumn(types.T_uint64, []uint64{50, 30, 150, 20, 15})),
		// Test float64
		newFunctionCase("test greatest float64",
			wantColumn(types.T_float64, []float64{2.5, -1.3, 0.5, 10.5, -5.7}),
			inputColumn(types.T_float64, []float64{1.5, -2.3, 0.0, 10.5, -5.7}),
			inputColumn(types.T_float64, []float64{2.5, -1.3, 0.5, 8.5, -10.7})),
		// Test bool
		newFunctionCase("test greatest bool",
			wantColumn(types.T_bool, []bool{true, true, true, true}),
			inputColumn(types.T_bool, []bool{true, false, true, false}),
			inputColumn(types.T_bool, []bool{false, true, false, true})),
		// Test varchar
		newFunctionCase("test greatest varchar",
			wantColumn(types.T_varchar, []string{"zebra", "banana", "dog", "date"}),
			varcharCol("apple", "banana", "cherry", "date"),
			varcharCol("zebra", "ant", "dog", "cat")),
		// Test date
		newFunctionCase("test greatest date",
			wantColumn(types.T_date, []types.Date{types.Date(1200), types.Date(2000), types.Date(1500)}),
			inputColumn(types.T_date, []types.Date{types.Date(1000), types.Date(2000), types.Date(1500)}),
			inputColumn(types.T_date, []types.Date{types.Date(1200), types.Date(1800), types.Date(1400)})),
		// Test with nulls
		newFunctionCase("test greatest with nulls",
			wantColumn(types.T_int64, []int64{10, 15, 25}, 1, 2),
			inputColumn(types.T_int64, []int64{10, 20, 30}, 1),
			inputColumn(types.T_int64, []int64{5, 15, 25}, 2)),
		// Test single argument
		newFunctionCase("test greatest single argument",
			wantColumn(types.T_int64, []int64{42, 100, -50}),
			int64Col(42, 100, -50)),
		// Test three arguments
		newFunctionCase("test greatest three arguments",
			wantColumn(types.T_int64, []int64{10, 20, 35}),
			int64Col(10, 20, 30),
			int64Col(5, 15, 25),
			int64Col(8, 12, 35)),
	})
}

// TestLeastGreatestCheck verifies the type-promotion behavior of the
// LEAST/GREATEST type checker (issue #25145): mixed numeric arguments are
// promoted to a common type via an implicit cast, identical types succeed
// directly, and non-promotable mixes are rejected.
func TestLeastGreatestCheck(t *testing.T) {
	dec := func(oid types.T, width, scale int32) types.Type {
		typ := oid.ToType()
		typ.Width = width
		typ.Scale = scale
		return typ
	}

	type tc struct {
		name     string
		inputs   []types.Type
		wantOk   bool    // expect a successful check (no failure)
		wantCast bool    // expect an implicit cast to be requested
		target   types.T // expected common Oid when wantCast is true
	}

	cases := []tc{
		{
			name:   "no input",
			inputs: []types.Type{},
			wantOk: false,
		},
		{
			name:   "all same int64",
			inputs: []types.Type{types.T_int64.ToType(), types.T_int64.ToType()},
			wantOk: true,
		},
		{
			name:   "all NULL literals",
			inputs: []types.Type{types.T_any.ToType(), types.T_any.ToType()},
			wantOk: true,
		},
		{
			name:     "bigint + double -> double",
			inputs:   []types.Type{types.T_int64.ToType(), types.T_float64.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_float64,
		},
		{
			name:     "bigint + decimal -> decimal",
			inputs:   []types.Type{types.T_int64.ToType(), dec(types.T_decimal64, 10, 2)},
			wantOk:   true,
			wantCast: true,
			target:   types.T_decimal128,
		},
		{
			name:     "int + float32 -> double",
			inputs:   []types.Type{types.T_int32.ToType(), types.T_float32.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_float64,
		},
		{
			name:     "int8 + int32 -> int32",
			inputs:   []types.Type{types.T_int8.ToType(), types.T_int32.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_int32,
		},
		{
			name:     "int64 + uint64 -> decimal128",
			inputs:   []types.Type{types.T_int64.ToType(), types.T_uint64.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_decimal128,
		},
		{
			name:     "int32 + uint16 -> int64",
			inputs:   []types.Type{types.T_int32.ToType(), types.T_uint16.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_int64,
		},
		{
			name:     "double + NULL literal -> double",
			inputs:   []types.Type{types.T_float64.ToType(), types.T_any.ToType(), types.T_int64.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_float64,
		},
		{
			name:     "uint8 + uint16 -> uint16",
			inputs:   []types.Type{types.T_uint8.ToType(), types.T_uint16.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_uint16,
		},
		{
			name:     "uint8 + uint32 -> uint32",
			inputs:   []types.Type{types.T_uint8.ToType(), types.T_uint32.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_uint32,
		},
		{
			name:     "uint16 + uint64 -> uint64",
			inputs:   []types.Type{types.T_uint16.ToType(), types.T_uint64.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_uint64,
		},
		{
			name:     "bit + bigint -> decimal128",
			inputs:   []types.Type{types.T_bit.ToType(), types.T_int64.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_decimal128,
		},
		{
			name:     "bit + uint32 -> uint64",
			inputs:   []types.Type{types.T_bit.ToType(), types.T_uint32.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_uint64,
		},
		{
			name:     "decimal256 + bigint -> decimal256",
			inputs:   []types.Type{dec(types.T_decimal256, 40, 2), types.T_int64.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_decimal256,
		},
		{
			name:     "decimal128 + decimal64 -> decimal128",
			inputs:   []types.Type{dec(types.T_decimal128, 20, 4), dec(types.T_decimal64, 10, 2)},
			wantOk:   true,
			wantCast: true,
			target:   types.T_decimal128,
		},
		{
			name:     "numeric + varchar -> varchar",
			inputs:   []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_varchar,
		},
		{
			name:     "varchar + int -> varchar",
			inputs:   []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_varchar,
		},
		{
			name:     "varchar + bigint + double -> varchar",
			inputs:   []types.Type{types.T_varchar.ToType(), types.T_int64.ToType(), types.T_float64.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_varchar,
		},
		{
			name:     "text + numeric -> text",
			inputs:   []types.Type{types.T_text.ToType(), types.T_int64.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_text,
		},
		{
			name:     "varchar + varbinary -> varchar",
			inputs:   []types.Type{types.T_varchar.ToType(), types.T_varbinary.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_varchar,
		},
		{
			name:     "blob + numeric -> blob",
			inputs:   []types.Type{types.T_blob.ToType(), types.T_int64.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_blob,
		},
		{
			name:     "binary + numeric -> varbinary",
			inputs:   []types.Type{types.T_binary.ToType(), types.T_int64.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_varbinary,
		},
		{
			name:     "json + varchar -> varchar",
			inputs:   []types.Type{types.T_json.ToType(), types.T_varchar.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_varchar,
		},
		{
			name:     "json + text -> text",
			inputs:   []types.Type{types.T_json.ToType(), types.T_text.ToType()},
			wantOk:   true,
			wantCast: true,
			target:   types.T_text,
		},
		{
			name:   "json + blob rejected",
			inputs: []types.Type{types.T_json.ToType(), types.T_blob.ToType()},
			wantOk: false,
		},
		{
			name:   "json + binary rejected",
			inputs: []types.Type{types.T_json.ToType(), types.T_binary.ToType()},
			wantOk: false,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res := leastGreatestCheck(nil, c.inputs)
			if !c.wantOk {
				require.Equal(t, failedFunctionParametersWrong, res.status,
					"case %q should fail the type check", c.name)
				return
			}
			if c.wantCast {
				require.Equal(t, succeedWithCast, res.status, "case %q should request a cast", c.name)
				require.Len(t, res.finalType, len(c.inputs))
				for i := range res.finalType {
					require.Equal(t, c.target, res.finalType[i].Oid,
						"case %q arg %d cast target", c.name, i)
				}
			} else {
				require.Equal(t, succeedMatched, res.status, "case %q should match directly", c.name)
			}
		})
	}
}

func TestLeastGreatestFunctionResolution(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name        string
		args        []types.Type
		wantReturn  types.T
		wantCast    bool
		wantTargets []types.T
	}{
		{
			name:        "greatest varchar bigint returns varchar",
			args:        []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()},
			wantReturn:  types.T_varchar,
			wantCast:    true,
			wantTargets: []types.T{types.T_varchar, types.T_varchar},
		},
		{
			name:        "least text bigint returns text",
			args:        []types.Type{types.T_text.ToType(), types.T_int64.ToType()},
			wantReturn:  types.T_text,
			wantCast:    true,
			wantTargets: []types.T{types.T_text, types.T_text},
		},
		{
			name:        "pure json returns varchar",
			args:        []types.Type{types.T_json.ToType(), types.T_json.ToType()},
			wantReturn:  types.T_varchar,
			wantCast:    true,
			wantTargets: []types.T{types.T_varchar, types.T_varchar},
		},
		{
			name:        "binary bigint returns varbinary",
			args:        []types.Type{types.T_binary.ToType(), types.T_int64.ToType()},
			wantReturn:  types.T_varbinary,
			wantCast:    true,
			wantTargets: []types.T{types.T_varbinary, types.T_varbinary},
		},
		{
			name:        "text blob returns text",
			args:        []types.Type{types.T_text.ToType(), types.T_blob.ToType()},
			wantReturn:  types.T_text,
			wantCast:    true,
			wantTargets: []types.T{types.T_text, types.T_text},
		},
		{
			name:        "enum varchar returns varchar",
			args:        []types.Type{types.T_enum.ToType(), types.T_varchar.ToType()},
			wantReturn:  types.T_varchar,
			wantCast:    true,
			wantTargets: []types.T{types.T_varchar, types.T_varchar},
		},
		{
			name:        "enum enum returns varchar",
			args:        []types.Type{types.T_enum.ToType(), types.T_enum.ToType()},
			wantReturn:  types.T_varchar,
			wantCast:    true,
			wantTargets: []types.T{types.T_varchar, types.T_varchar},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, fnName := range []string{"greatest", "least"} {
				fn, err := GetFunctionByName(ctx, fnName, c.args)
				require.NoError(t, err, fnName)
				require.Equal(t, c.wantReturn, fn.GetReturnType().Oid, fnName)
				targets, shouldCast := fn.ShouldDoImplicitTypeCast()
				require.Equal(t, c.wantCast, shouldCast, fnName)
				require.Len(t, targets, len(c.wantTargets), fnName)
				for i := range c.wantTargets {
					require.Equal(t, c.wantTargets[i], targets[i].Oid, "%s target %d", fnName, i)
				}
			}
		})
	}
}

func TestLeastGreatestTemporalResolution(t *testing.T) {
	cases := []struct {
		name         string
		inputs       []types.Type
		wantOK       bool
		wantReturn   types.T
		wantOverload int
		wantMode     leastGreatestComparisonMode
		wantTargets  []types.T
	}{
		{
			name:         "date varchar uses packed date and returns varchar",
			inputs:       []types.Type{types.T_date.ToType(), types.T_varchar.ToType()},
			wantOK:       true,
			wantReturn:   types.T_varchar,
			wantOverload: leastGreatestTemporalOverload,
			wantMode:     leastGreatestComparePackedDate,
			wantTargets:  []types.T{types.T_date, types.T_varchar},
		},
		{
			name:         "date datetime uses packed date and returns datetime",
			inputs:       []types.Type{types.T_date.ToType(), types.T_datetime.ToType()},
			wantOK:       true,
			wantReturn:   types.T_datetime,
			wantOverload: leastGreatestTemporalOverload,
			wantMode:     leastGreatestComparePackedDate,
			wantTargets:  []types.T{types.T_date, types.T_datetime},
		},
		{
			name:         "json date bigint casts non temporal peers to varchar",
			inputs:       []types.Type{types.T_json.ToType(), types.T_date.ToType(), types.T_int64.ToType()},
			wantOK:       true,
			wantReturn:   types.T_varchar,
			wantOverload: 2,
			wantMode:     leastGreatestComparePackedDate,
			wantTargets:  []types.T{types.T_varchar, types.T_date, types.T_varchar},
		},
		{
			name:         "json date time keeps temporal inputs for json temporal overload",
			inputs:       []types.Type{types.T_json.ToType(), types.T_date.ToType(), types.T_time.ToType()},
			wantOK:       true,
			wantReturn:   types.T_varchar,
			wantOverload: 2,
			wantMode:     leastGreatestComparePackedDate,
			wantTargets:  []types.T{types.T_varchar, types.T_date, types.T_time},
		},
		{
			name:         "json datetime keeps temporal input for json temporal overload",
			inputs:       []types.Type{types.T_json.ToType(), types.T_datetime.ToType()},
			wantOK:       true,
			wantReturn:   types.T_varchar,
			wantOverload: leastGreatestJSONTemporalOverload,
			wantMode:     leastGreatestComparePackedDate,
			wantTargets:  []types.T{types.T_varchar, types.T_datetime},
		},
		{
			name:         "json timestamp keeps temporal input for json temporal overload",
			inputs:       []types.Type{types.T_json.ToType(), types.T_timestamp.ToType()},
			wantOK:       true,
			wantReturn:   types.T_varchar,
			wantOverload: leastGreatestJSONTemporalOverload,
			wantMode:     leastGreatestComparePackedDate,
			wantTargets:  []types.T{types.T_varchar, types.T_timestamp},
		},
		{
			name:         "year date bigint keeps temporal peers",
			inputs:       []types.Type{types.T_year.ToType(), types.T_date.ToType(), types.T_int64.ToType()},
			wantOK:       true,
			wantReturn:   types.T_varchar,
			wantOverload: leastGreatestTemporalOverload,
			wantMode:     leastGreatestComparePackedDate,
			wantTargets:  []types.T{types.T_year, types.T_date, types.T_varchar},
		},
		{
			name:   "json date text rejected",
			inputs: []types.Type{types.T_json.ToType(), types.T_date.ToType(), types.T_text.ToType()},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			resolution, ok := resolveLeastGreatestType(c.inputs)
			require.Equal(t, c.wantOK, ok)
			if !ok {
				return
			}
			require.Equal(t, c.wantReturn, resolution.resultType.Oid)
			require.Equal(t, c.wantOverload, resolution.overloadID)
			require.Equal(t, c.wantMode, resolution.comparisonMode)
			require.Len(t, resolution.castTypes, len(c.wantTargets))
			for i := range c.wantTargets {
				require.Equal(t, c.wantTargets[i], resolution.castTypes[i].Oid, "target %d", i)
			}
		})
	}
}

func TestLeastGreatestMixedTemporalResolutionPreservesMaxScale(t *testing.T) {
	datetimeScale1 := types.New(types.T_datetime, 64, 1)
	datetimeScale2 := types.New(types.T_datetime, 64, 2)
	datetimeScale6 := types.New(types.T_datetime, 64, 6)
	timestampScale6 := types.New(types.T_timestamp, 64, 6)
	timeScale6 := types.New(types.T_time, 64, 6)

	for _, tc := range []struct {
		inputs    []types.Type
		wantScale int32
	}{
		{[]types.Type{datetimeScale1, datetimeScale2, types.T_varchar.ToType()}, 2},
		{[]types.Type{types.T_varchar.ToType(), datetimeScale2, datetimeScale1}, 2},
		{[]types.Type{timestampScale6, datetimeScale1, types.T_varchar.ToType()}, 6},
	} {
		resolution, ok := resolveLeastGreatestType(tc.inputs)
		require.True(t, ok)
		require.Equal(t, types.T_varchar, resolution.resultType.Oid)
		require.Equal(t, types.T_datetime, resolution.temporalItemType.Oid)
		require.Equal(t, tc.wantScale, resolution.temporalItemType.Scale)
	}

	resolution, ok := resolveLeastGreatestType([]types.Type{
		types.T_date.ToType(), datetimeScale1, datetimeScale6,
	})
	require.True(t, ok)
	require.Equal(t, types.T_datetime, resolution.resultType.Oid)
	require.Equal(t, int32(6), resolution.resultType.Scale)
	require.Equal(t, types.T_datetime, resolution.temporalItemType.Oid)
	require.Equal(t, int32(6), resolution.temporalItemType.Scale)

	resolution, ok = resolveLeastGreatestType([]types.Type{
		types.T_json.ToType(), datetimeScale1, datetimeScale6,
	})
	require.True(t, ok)
	require.Equal(t, types.T_varchar, resolution.resultType.Oid)
	require.Equal(t, types.T_datetime, resolution.temporalItemType.Oid)
	require.Equal(t, int32(6), resolution.temporalItemType.Scale)

	for _, inputs := range [][]types.Type{
		{types.T_date.ToType(), timeScale6, types.T_varchar.ToType()},
		{types.T_json.ToType(), types.T_date.ToType(), timeScale6},
	} {
		resolution, ok := resolveLeastGreatestType(inputs)
		require.True(t, ok)
		require.Equal(t, types.T_datetime, resolution.temporalItemType.Oid)
		require.Equal(t, int32(6), resolution.temporalItemType.Scale)
	}
}

func TestLeastGreatestHighPriorityResolution(t *testing.T) {
	decimalScale1 := types.New(types.T_decimal64, 10, 1)
	decimalScale2 := types.New(types.T_decimal64, 12, 2)

	t.Run("year numeric keeps year for specialized executor", func(t *testing.T) {
		resolution, ok := resolveLeastGreatestType([]types.Type{
			types.T_year.ToType(),
			types.T_decimal128.ToType(),
		})
		require.True(t, ok)
		require.Equal(t, types.T_decimal128, resolution.resultType.Oid)
		require.Equal(t, leastGreatestYearNumericOverload, resolution.overloadID)
		require.Equal(t, []types.T{types.T_year, types.T_decimal128}, []types.T{
			resolution.castTypes[0].Oid,
			resolution.castTypes[1].Oid,
		})
	})

	t.Run("same oid decimal aligns metadata", func(t *testing.T) {
		resolution, ok := resolveLeastGreatestType([]types.Type{decimalScale1, decimalScale2})
		require.True(t, ok)
		require.Equal(t, types.T_decimal64, resolution.resultType.Oid)
		require.Equal(t, int32(12), resolution.resultType.Width)
		require.Equal(t, int32(2), resolution.resultType.Scale)
		require.Len(t, resolution.castTypes, 2)
		for _, target := range resolution.castTypes {
			require.Equal(t, resolution.resultType, target)
		}
	})

	t.Run("same oid decimal256 precision overflow falls back to float64", func(t *testing.T) {
		decimalScale75 := types.New(types.T_decimal256, 76, 75)
		decimalScale0 := types.New(types.T_decimal256, 76, 0)
		resolution, ok := resolveLeastGreatestType([]types.Type{decimalScale75, decimalScale0})
		require.True(t, ok)
		require.Equal(t, types.T_float64, resolution.resultType.Oid)
		require.Equal(t, []types.T{types.T_float64, types.T_float64}, []types.T{
			resolution.castTypes[0].Oid,
			resolution.castTypes[1].Oid,
		})

		for _, name := range []string{"greatest", "least"} {
			fn, err := GetFunctionByName(context.Background(), name, []types.Type{decimalScale75, decimalScale0})
			require.NoError(t, err)
			require.Equal(t, types.T_float64, fn.GetReturnType().Oid)
			targets, shouldCast := fn.ShouldDoImplicitTypeCast()
			require.True(t, shouldCast)
			require.Equal(t, []types.T{types.T_float64, types.T_float64}, []types.T{targets[0].Oid, targets[1].Oid})
		}
	})

	for _, oid := range []types.T{types.T_time, types.T_datetime, types.T_timestamp} {
		t.Run(oid.String()+" same oid aligns scale", func(t *testing.T) {
			scale1 := oid.ToType()
			scale1.Scale = 1
			scale2 := oid.ToType()
			scale2.Scale = 4

			resolution, ok := resolveLeastGreatestType([]types.Type{scale1, scale2})
			require.True(t, ok)
			require.Equal(t, oid, resolution.resultType.Oid)
			require.Equal(t, int32(4), resolution.resultType.Scale)
			require.Len(t, resolution.castTypes, 2)
			for _, target := range resolution.castTypes {
				require.Equal(t, resolution.resultType, target)
			}
		})
	}

	t.Run("unsupported same oid is rejected before executor", func(t *testing.T) {
		intervalType := types.Type{Oid: types.T_interval}
		_, ok := resolveLeastGreatestType([]types.Type{intervalType, intervalType})
		require.False(t, ok)
	})
}

func TestLeastGreatestSupportedOidResolution(t *testing.T) {
	sameOidCases := []struct {
		name string
		typ  types.Type
	}{
		{"uuid", types.T_uuid.ToType()},
		{"rowid", types.T_Rowid.ToType()},
		{"float32 array", types.T_array_float32.ToType()},
		{"float64 array", types.T_array_float64.ToType()},
		{"datalink", types.T_datalink.ToType()},
	}
	for _, tc := range sameOidCases {
		t.Run(tc.name+" same oid", func(t *testing.T) {
			resolution, ok := resolveLeastGreatestType([]types.Type{tc.typ, tc.typ})
			require.True(t, ok)
			require.Equal(t, tc.typ.Oid, resolution.resultType.Oid)
			require.Equal(t, leastGreatestNormalOverload, resolution.overloadID)
			require.Empty(t, resolution.castTypes)
		})
		t.Run(tc.name+" mixed oid", func(t *testing.T) {
			_, ok := resolveLeastGreatestType([]types.Type{tc.typ, types.T_varchar.ToType()})
			require.False(t, ok)
		})
	}

	for _, tc := range []struct {
		name  string
		input []types.Type
	}{
		{"interval same oid", []types.Type{{Oid: types.T_interval}, {Oid: types.T_interval}}},
		{"interval mixed oid", []types.Type{{Oid: types.T_interval}, types.T_varchar.ToType()}},
		{"geometry same oid", []types.Type{{Oid: types.T_geometry}, {Oid: types.T_geometry}}},
		{"geometry mixed oid", []types.Type{{Oid: types.T_geometry}, types.T_varchar.ToType()}},
		{"float arrays mixed oid", []types.Type{types.T_array_float32.ToType(), types.T_array_float64.ToType()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, ok := resolveLeastGreatestType(tc.input)
			require.False(t, ok)
		})
	}
}

func TestLeastGreatestPackedDateMaterializesNullRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	d1, err := types.ParseDateCast("2020-01-01")
	require.NoError(t, err)
	dateTyp := types.T_date.ToType()
	varcharTyp := types.T_varchar.ToType()

	t.Run("ignore all rows", func(t *testing.T) {
		fcTC := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestInput(dateTyp, []types.Date{d1, d1, d1}, nil),
				NewFunctionTestInput(varcharTyp, []string{"2020-01-01", "2020-01-01", "2020-01-01"}, nil),
			},
			NewFunctionTestResult(varcharTyp, false, nil, nil),
			greatestTemporalFn)
		defer fcTC.Free()
		require.NoError(t, fcTC.result.PreExtendAndReset(fcTC.fnLength))
		require.NoError(t, fcTC.fn(fcTC.parameters, fcTC.result, fcTC.proc, fcTC.fnLength, &FunctionSelectList{AllNull: true}))

		resultVec := fcTC.result.GetResultVector()
		require.Equal(t, fcTC.fnLength, resultVec.Length())
		for i := 0; i < fcTC.fnLength; i++ {
			require.True(t, resultVec.IsNull(uint64(i)))
		}
	})

	t.Run("constant null argument", func(t *testing.T) {
		fcTC := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestInput(dateTyp, []types.Date{d1, d1, d1}, nil),
				NewFunctionTestConstInput(varcharTyp, []string{"2020-01-01"}, []bool{true}),
			},
			NewFunctionTestResult(varcharTyp, false, nil, nil),
			greatestTemporalFn)
		defer fcTC.Free()
		require.NoError(t, fcTC.result.PreExtendAndReset(fcTC.fnLength))
		require.NoError(t, fcTC.fn(fcTC.parameters, fcTC.result, fcTC.proc, fcTC.fnLength, nil))

		resultVec := fcTC.result.GetResultVector()
		require.Equal(t, fcTC.fnLength, resultVec.Length())
		for i := 0; i < fcTC.fnLength; i++ {
			require.True(t, resultVec.IsNull(uint64(i)))
		}
	})
}

func TestLeastGreatestVarlenMaterializesNullRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	varcharTyp := types.T_varchar.ToType()

	t.Run("ignore all rows", func(t *testing.T) {
		fcTC := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestInput(varcharTyp, []string{"a", "b", "c"}, nil),
				NewFunctionTestInput(varcharTyp, []string{"d", "e", "f"}, nil),
			},
			NewFunctionTestResult(varcharTyp, false, nil, nil),
			greatestFn)
		defer fcTC.Free()
		require.NoError(t, fcTC.result.PreExtendAndReset(fcTC.fnLength))
		require.NoError(t, fcTC.fn(fcTC.parameters, fcTC.result, fcTC.proc, fcTC.fnLength, &FunctionSelectList{AllNull: true}))

		resultVec := fcTC.result.GetResultVector()
		require.Equal(t, fcTC.fnLength, resultVec.Length())
		for i := 0; i < fcTC.fnLength; i++ {
			require.True(t, resultVec.IsNull(uint64(i)))
		}
	})

	t.Run("constant null argument", func(t *testing.T) {
		fcTC := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestInput(varcharTyp, []string{"a", "b", "c"}, nil),
				NewFunctionTestConstInput(varcharTyp, []string{"x"}, []bool{true}),
			},
			NewFunctionTestResult(varcharTyp, false, nil, nil),
			greatestFn)
		defer fcTC.Free()
		require.NoError(t, fcTC.result.PreExtendAndReset(fcTC.fnLength))
		require.NoError(t, fcTC.fn(fcTC.parameters, fcTC.result, fcTC.proc, fcTC.fnLength, nil))

		resultVec := fcTC.result.GetResultVector()
		require.Equal(t, fcTC.fnLength, resultVec.Length())
		for i := 0; i < fcTC.fnLength; i++ {
			require.True(t, resultVec.IsNull(uint64(i)))
		}
	})
}

func newLeastGreatestTestProcess(t *testing.T) *process.Process {
	t.Helper()
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		proc.Free()
		require.Zero(t, mp.CurrNB())
		require.Zero(t, mp.OnHeapCurrNB())
	})
	return proc
}

func TestLeastGreatestVarlenCapacity(t *testing.T) {
	proc := newLeastGreatestTestProcess(t)
	typ := types.T_text.ToType()
	input := vector.NewVec(typ)
	defer input.Free(proc.Mp())
	const limit = 1 << 20
	for _, s := range []string{"first", strings.Repeat("z", limit), "last"} {
		require.NoError(t, vector.AppendBytes(input, []byte(s), false, proc.Mp()))
	}
	args := []*vector.Vector{input, input}
	for _, tc := range []struct {
		name string
		fn   fEvalFn
	}{{"least", leastFn}, {"greatest", greatestFn}} {
		t.Run(tc.name, func(t *testing.T) {
			// Only the output pool is limited. Descriptors fit, but the
			// second row's payload cannot fit alongside them.
			mp, err := mpool.NewMPool(t.Name(), limit, mpool.NoFixed)
			require.NoError(t, err)
			defer mpool.DeleteMPool(mp)
			result := vector.NewFunctionResultWrapper(typ, mp)
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(3))
			err = tc.fn(args, result, proc, 3, nil)
			require.True(t, mpool.IsMPoolCapacityFailure(err), "got %v", err)
			require.Equal(t, 1, result.GetResultVector().Length())

			// Reuse after the failure must preserve the final active row.
			require.NoError(t, result.PreExtendAndReset(3))
			selected := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false, true}}
			require.NoError(t, tc.fn(args, result, proc, 3, selected))
			out := result.GetResultVector()
			require.Equal(t, 3, out.Length())
			require.Equal(t, 1, out.GetNulls().Count())
			require.True(t, out.IsNull(1))
			require.Equal(t, "first", string(out.GetBytesAt(0)))
			require.Equal(t, "last", string(out.GetBytesAt(2)))
		})
	}
}

func TestLeastGreatestStrictComparison(t *testing.T) {
	proc := newLeastGreatestTestProcess(t)
	negativeZero := math.Copysign(0, -1)
	c := NewFunctionTestCase(proc, []FunctionTestInput{
		inputColumn(types.T_float64, []float64{negativeZero, math.NaN(), 1}),
		inputColumn(types.T_float64, []float64{0, 1, math.NaN()}),
	}, NewFunctionTestResult(types.T_float64.ToType(), false, nil, nil), leastFn)
	defer c.Free()
	for _, fn := range []fEvalFn{leastFn, greatestFn} {
		require.NoError(t, c.result.PreExtendAndReset(3))
		require.NoError(t, fn(c.parameters, c.result, proc, 3, nil))
		got := vector.MustFixedColWithTypeCheck[float64](c.result.GetResultVector())
		require.Equal(t, math.Float64bits(negativeZero), math.Float64bits(got[0]))
		require.True(t, math.IsNaN(got[1]))
		require.Equal(t, 1.0, got[2])
	}
}

func TestLeastGreatestFixedSelection(t *testing.T) {
	proc := newLeastGreatestTestProcess(t)
	c := NewFunctionTestCase(proc, []FunctionTestInput{
		constValue(types.T_int64, int64(4)),
		inputColumn(types.T_int64, []int64{5, 6, 7, 8}, 2),
		int64Col(1, 2, 3, 9),
	}, NewFunctionTestResult(types.T_int64.ToType(), false, nil, nil), leastFn)
	defer c.Free()
	// A reused bitmap may contain bits outside the active batch.
	c.parameters[1].GetNulls().Add(100)
	selected := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false, true, true}}
	for _, tc := range []struct {
		fn          fEvalFn
		first, last int64
	}{{leastFn, 1, 4}, {greatestFn, 5, 9}} {
		require.NoError(t, c.result.PreExtendAndReset(4))
		require.NoError(t, tc.fn(c.parameters, c.result, proc, 4, selected))
		out := c.result.GetResultVector()
		require.Equal(t, 2, out.GetNulls().Count())
		require.True(t, out.IsNull(1))
		require.True(t, out.IsNull(2))
		got := vector.MustFixedColWithTypeCheck[int64](out)
		require.Equal(t, tc.first, got[0])
		require.Equal(t, tc.last, got[3])
	}
}

func TestLeastGreatestYearNumericExecutor(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	decimalType := types.New(types.T_decimal128, 10, 1)
	parseDecimal := func(values ...string) []types.Decimal128 {
		result := make([]types.Decimal128, len(values))
		for i, value := range values {
			parsed, err := types.ParseDecimal128(value, decimalType.Width, decimalType.Scale)
			require.NoError(t, err)
			result[i] = parsed
		}
		return result
	}

	inputs := []FunctionTestInput{
		inputColumn(types.T_year, []types.MoYear{2020, 2022}),
		NewFunctionTestInput(decimalType, parseDecimal("2019.5", "2022.5"), nil),
	}

	requireFunction(t, proc, greatestYearNumericFn,
		NewFunctionTestResult(decimalType, false, parseDecimal("2020.0", "2022.5"), nil),
		inputs...)

	requireFunction(t, proc, leastYearNumericFn,
		NewFunctionTestResult(decimalType, false, parseDecimal("2019.5", "2022.0"), nil),
		inputs...)

	t.Run("double target", func(t *testing.T) {
		inputs := []FunctionTestInput{
			inputColumn(types.T_year, []types.MoYear{2020, 2022}),
			inputColumn(types.T_float64, []float64{2019.5, 2022.5}),
		}
		requireFunction(t, proc, greatestYearNumericFn,
			wantColumn(types.T_float64, []float64{2020, 2022.5}),
			inputs...)

		requireFunction(t, proc, leastYearNumericFn,
			wantColumn(types.T_float64, []float64{2019.5, 2022}),
			inputs...)
	})

	t.Run("bit target", func(t *testing.T) {
		inputs := []FunctionTestInput{
			inputColumn(types.T_year, []types.MoYear{2020, 2022}),
			inputColumn(types.T_bit, []uint64{2019, 2023}),
		}
		requireFunction(t, proc, greatestYearNumericFn,
			wantColumn(types.T_uint64, []uint64{2020, 2023}),
			inputs...)

		requireFunction(t, proc, leastYearNumericFn,
			wantColumn(types.T_uint64, []uint64{2019, 2022}),
			inputs...)
	})
}

func TestLeastGreatestYearNumericFunctionResolution(t *testing.T) {
	cases := []struct {
		name       string
		numericTyp types.Type
		wantTarget types.T
	}{
		{"bigint", types.T_int64.ToType(), types.T_decimal128},
		{"decimal", types.New(types.T_decimal128, 10, 1), types.T_decimal128},
		{"double", types.T_float64.ToType(), types.T_float64},
		{"bit", types.T_bit.ToType(), types.T_uint64},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, name := range []string{"greatest", "least"} {
				fn, err := GetFunctionByName(context.Background(), name, []types.Type{types.T_year.ToType(), tc.numericTyp})
				require.NoError(t, err)
				require.Equal(t, int32(leastGreatestYearNumericOverload), fn.overloadId)
				require.Equal(t, tc.wantTarget, fn.GetReturnType().Oid)

				targets, shouldCast := fn.ShouldDoImplicitTypeCast()
				require.True(t, shouldCast)
				require.Equal(t, []types.T{types.T_year, tc.wantTarget}, []types.T{targets[0].Oid, targets[1].Oid})
			}
		})
	}
}

func TestLeastGreatestJSONTemporalFunctionResolution(t *testing.T) {
	for _, name := range []string{"greatest", "least"} {
		fn, err := GetFunctionByName(context.Background(), name, []types.Type{
			types.T_json.ToType(),
			types.T_date.ToType(),
			types.T_time.ToType(),
		})
		require.NoError(t, err)
		require.Equal(t, int32(2), fn.overloadId)
		require.Equal(t, types.T_varchar, fn.GetReturnType().Oid)

		targets, shouldCast := fn.ShouldDoImplicitTypeCast()
		require.True(t, shouldCast)
		require.Equal(t, []types.T{types.T_varchar, types.T_date, types.T_time}, []types.T{
			targets[0].Oid,
			targets[1].Oid,
			targets[2].Oid,
		})
	}
}

func TestLeastGreatestTemporalExecutor(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	d1, err := types.ParseDateCast("2020-01-01")
	require.NoError(t, err)
	d2, err := types.ParseDateCast("2020-01-03")
	require.NoError(t, err)
	dateTyp := types.T_date.ToType()
	varcharTyp := types.T_varchar.ToType()

	requireFunction(t, proc, greatestTemporalFn,
		NewFunctionTestResult(varcharTyp, false, []string{"2020-01-02", "2020-01-03"}, nil),
		NewFunctionTestInput(dateTyp, []types.Date{d1, d2}, nil),
		NewFunctionTestInput(varcharTyp, []string{"2020-01-02", "2020-01-01"}, nil))

	requireFunction(t, proc, leastTemporalFn,
		NewFunctionTestResult(varcharTyp, false, []string{"2020-01-01", "2020-01-01"}, nil),
		NewFunctionTestInput(dateTyp, []types.Date{d1, d2}, nil),
		NewFunctionTestInput(varcharTyp, []string{"2020-01-02", "2020-01-01"}, nil))

	dt0, err := types.ParseDatetime("2019-12-31 23:59:59", 0)
	require.NoError(t, err)
	dt1, err := types.ParseDatetime("2020-01-02 00:00:00", 0)
	require.NoError(t, err)
	dt2, err := types.ParseDatetime("2020-01-01 12:00:00", 0)
	require.NoError(t, err)
	requireFunction(t, proc, greatestTemporalFn,
		wantColumn(types.T_datetime, []types.Datetime{d1.ToDatetime(), dt1, dt2}),
		NewFunctionTestConstInput(dateTyp, []types.Date{d1, d1, d1}, nil),
		inputColumn(types.T_datetime, []types.Datetime{dt0, dt1, dt2}))

	requireFunction(t, proc, greatestTemporalFn,
		NewFunctionTestResult(varcharTyp, true, []string{""}, nil),
		NewFunctionTestInput(dateTyp, []types.Date{d1}, nil),
		NewFunctionTestInput(varcharTyp, []string{"1"}, nil))

	// JSON-temporal parameters reach this executor after JSON is cast to
	// VARCHAR. The specialized overload keeps the VARCHAR return contract.
	requireFunction(t, proc, greatestJSONTemporalFn,
		NewFunctionTestResult(varcharTyp, false, []string{"2020-01-02", "2020-01-03"}, nil),
		NewFunctionTestInput(dateTyp, []types.Date{d1, d2}, nil),
		NewFunctionTestInput(varcharTyp, []string{"2020-01-02", "2020-01-01"}, nil))
}

func TestLeastGreatestTemporalAllocationsDoNotScaleWithRows(t *testing.T) {
	proc := testutil.NewProcess(t)

	measure := func(rowCount int) float64 {
		dates := make([]types.Date, rowCount)
		datetimes := make([]types.Datetime, rowCount)
		dateVec := newVectorByType(proc.Mp(), types.T_date.ToType(), dates, nil)
		datetimeVec := newVectorByType(proc.Mp(), types.T_datetime.ToType(), datetimes, nil)
		defer dateVec.Free(proc.Mp())
		defer datetimeVec.Free(proc.Mp())

		parameters := []*vector.Vector{dateVec, datetimeVec}
		readers := make([]leastGreatestTemporalReader, len(parameters))
		allocs := testing.AllocsPerRun(1000, func() {
			for i, parameter := range parameters {
				reader, err := newLeastGreatestTemporalReader(parameter)
				if err != nil {
					panic(err)
				}
				readers[i] = reader
			}
		})
		runtime.KeepAlive(readers)
		return allocs
	}

	oneRowAllocs := measure(1)
	batchAllocs := measure(8192)
	require.Zero(t, oneRowAllocs,
		"fixed temporal reader setup must not allocate: one row=%v", oneRowAllocs)
	require.Zero(t, batchAllocs,
		"fixed temporal reader setup must not scale with rows: one row=%v, 8192 rows=%v",
		oneRowAllocs, batchAllocs)
}

func BenchmarkLeastGreatestTemporalFixedReaders(b *testing.B) {
	const rowCount = 8192
	proc := testutil.NewProcess(b)
	dateVec := newVectorByType(proc.Mp(), types.T_date.ToType(), make([]types.Date, rowCount), nil)
	datetimeVec := newVectorByType(proc.Mp(), types.T_datetime.ToType(), make([]types.Datetime, rowCount), nil)
	defer dateVec.Free(proc.Mp())
	defer datetimeVec.Free(proc.Mp())

	result := vector.NewFunctionResultWrapper(types.T_datetime.ToType(), proc.Mp())
	defer result.Free()
	if err := result.PreExtendAndReset(rowCount); err != nil {
		b.Fatal(err)
	}
	parameters := []*vector.Vector{dateVec, datetimeVec}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := result.PreExtendAndReset(rowCount); err != nil {
			b.Fatal(err)
		}
		if err := greatestTemporalFn(parameters, result, proc, rowCount, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func TestLeastGreatestMixedTemporalExecutorPreservesMaxScale(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	loc := time.FixedZone("UTC", 0)
	proc.GetSessionInfo().TimeZone = loc
	stmtProfile := &process.StmtProfile{}
	stmtProfile.SetQueryStart(time.Date(2024, 5, 6, 1, 2, 3, 0, loc))
	proc.SetStmtProfile(stmtProfile)
	datetimeScale1 := types.New(types.T_datetime, 64, 1)
	datetimeScale2 := types.New(types.T_datetime, 64, 2)
	timestampScale6 := types.New(types.T_timestamp, 64, 6)
	timeScale6 := types.New(types.T_time, 64, 6)
	varcharType := types.T_varchar.ToType()

	parseDatetime := func(value string, scale int32) types.Datetime {
		datetime, err := types.ParseDatetime(value, scale)
		require.NoError(t, err)
		return datetime
	}
	parseTimestamp := func(value string, scale int32) types.Timestamp {
		timestamp, err := types.ParseTimestamp(loc, value, scale)
		require.NoError(t, err)
		return timestamp
	}
	parseDate := func(value string) types.Date {
		date, err := types.ParseDateCast(value)
		require.NoError(t, err)
		return date
	}
	parseTime := func(value string, scale int32) types.Time {
		timeValue, err := types.ParseTime(value, scale)
		require.NoError(t, err)
		return timeValue
	}

	type testCase struct {
		name     string
		fn       fEvalFn
		first    FunctionTestInput
		second   FunctionTestInput
		text     string
		expected string
	}

	for _, tc := range []testCase{
		{
			name: "greatest keeps varchar peer precision",
			fn:   greatestTemporalFn,
			first: NewFunctionTestInput(datetimeScale1,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.1", 1)}, nil),
			second: NewFunctionTestInput(datetimeScale2,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.24", 2)}, nil),
			text:     "2020-01-01 00:00:00.25",
			expected: "2020-01-01 00:00:00.25",
		},
		{
			name: "greatest is permutation invariant",
			fn:   greatestTemporalFn,
			first: NewFunctionTestInput(datetimeScale2,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.24", 2)}, nil),
			second: NewFunctionTestInput(datetimeScale1,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.1", 1)}, nil),
			text:     "2020-01-01 00:00:00.25",
			expected: "2020-01-01 00:00:00.25",
		},
		{
			name: "greatest json temporal overload keeps peer precision",
			fn:   greatestJSONTemporalFn,
			first: NewFunctionTestInput(datetimeScale1,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.1", 1)}, nil),
			second: NewFunctionTestInput(datetimeScale2,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.24", 2)}, nil),
			text:     "2020-01-01 00:00:00.25",
			expected: "2020-01-01 00:00:00.25",
		},
		{
			name: "greatest mixed datetime timestamp uses max scale",
			fn:   greatestTemporalFn,
			first: NewFunctionTestInput(datetimeScale1,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.1", 1)}, nil),
			second: NewFunctionTestInput(timestampScale6,
				[]types.Timestamp{parseTimestamp("2020-01-01 00:00:00.123456", 6)}, nil),
			text:     "2020-01-01 00:00:00.123457",
			expected: "2020-01-01 00:00:00.123457",
		},
		{
			name: "greatest mixed datetime timestamp is permutation invariant",
			fn:   greatestTemporalFn,
			first: NewFunctionTestInput(timestampScale6,
				[]types.Timestamp{parseTimestamp("2020-01-01 00:00:00.123456", 6)}, nil),
			second: NewFunctionTestInput(datetimeScale1,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.1", 1)}, nil),
			text:     "2020-01-01 00:00:00.123457",
			expected: "2020-01-01 00:00:00.123457",
		},
		{
			name:  "greatest date time varchar preserves time peer",
			fn:    greatestTemporalFn,
			first: inputColumn(types.T_date, []types.Date{parseDate("2024-05-05")}),
			second: NewFunctionTestInput(timeScale6,
				[]types.Time{parseTime("12:00:00.500000", 6)}, nil),
			text:     "2024-05-06 13:00:00.250000",
			expected: "2024-05-06 13:00:00.250000",
		},
		{
			name:  "least date time varchar preserves time peer",
			fn:    leastTemporalFn,
			first: inputColumn(types.T_date, []types.Date{parseDate("2024-05-07")}),
			second: NewFunctionTestInput(timeScale6,
				[]types.Time{parseTime("12:00:00.500000", 6)}, nil),
			text:     "2024-05-06 11:00:00.250000",
			expected: "2024-05-06 11:00:00.250000",
		},
		{
			name:  "greatest json date time preserves time peer",
			fn:    greatestJSONTemporalFn,
			first: inputColumn(types.T_date, []types.Date{parseDate("2024-05-05")}),
			second: NewFunctionTestInput(timeScale6,
				[]types.Time{parseTime("12:00:00.500000", 6)}, nil),
			text:     "2024-05-06 13:00:00.250000",
			expected: "2024-05-06 13:00:00.250000",
		},
		{
			name: "least json temporal overload keeps peer precision",
			fn:   leastJSONTemporalFn,
			first: NewFunctionTestInput(datetimeScale1,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.3", 1)}, nil),
			second: NewFunctionTestInput(datetimeScale2,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.26", 2)}, nil),
			text:     "2020-01-01 00:00:00.25",
			expected: "2020-01-01 00:00:00.25",
		},
		{
			name: "least mixed datetime timestamp uses max scale",
			fn:   leastTemporalFn,
			first: NewFunctionTestInput(datetimeScale1,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.2", 1)}, nil),
			second: NewFunctionTestInput(timestampScale6,
				[]types.Timestamp{parseTimestamp("2020-01-01 00:00:00.123456", 6)}, nil),
			text:     "2020-01-01 00:00:00.123455",
			expected: "2020-01-01 00:00:00.123455",
		},
		{
			name: "least mixed datetime timestamp is permutation invariant",
			fn:   leastTemporalFn,
			first: NewFunctionTestInput(timestampScale6,
				[]types.Timestamp{parseTimestamp("2020-01-01 00:00:00.123456", 6)}, nil),
			second: NewFunctionTestInput(datetimeScale1,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.2", 1)}, nil),
			text:     "2020-01-01 00:00:00.123455",
			expected: "2020-01-01 00:00:00.123455",
		},
		{
			name: "least keeps varchar peer precision",
			fn:   leastTemporalFn,
			first: NewFunctionTestInput(datetimeScale1,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.3", 1)}, nil),
			second: NewFunctionTestInput(datetimeScale2,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.26", 2)}, nil),
			text:     "2020-01-01 00:00:00.25",
			expected: "2020-01-01 00:00:00.25",
		},
		{
			name: "least is permutation invariant",
			fn:   leastTemporalFn,
			first: NewFunctionTestInput(datetimeScale2,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.26", 2)}, nil),
			second: NewFunctionTestInput(datetimeScale1,
				[]types.Datetime{parseDatetime("2020-01-01 00:00:00.3", 1)}, nil),
			text:     "2020-01-01 00:00:00.25",
			expected: "2020-01-01 00:00:00.25",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireFunction(t, proc, tc.fn,
				NewFunctionTestResult(varcharType, false, []string{tc.expected}, nil),
				tc.first,
				tc.second,
				NewFunctionTestInput(varcharType, []string{tc.text}, nil))
		})
	}
}

func TestLeastGreatestPackedDateRejectsTimeFallback(t *testing.T) {
	_, err := leastGreatestParsePackedDateBytes([]byte("1"), types.T_date.ToType(), nil, time.Local)
	require.Error(t, err)
}

func TestLeastGreatestPackedDateFallsBackToLocalTimezone(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = nil

	date, err := types.ParseDateCast("2020-01-01")
	require.NoError(t, err)
	timestamp, err := types.ParseTimestamp(time.Local, "2020-01-02 12:34:56", 0)
	require.NoError(t, err)

	t.Run("stored timestamp", func(t *testing.T) {
		requireFunction(t, proc, greatestTemporalFn,
			wantColumn(types.T_datetime, []types.Datetime{timestamp.ToDatetime(time.Local)}),
			inputColumn(types.T_date, []types.Date{date}),
			inputColumn(types.T_timestamp, []types.Timestamp{timestamp}))
	})

	t.Run("timestamp string peer", func(t *testing.T) {
		requireFunction(t, proc, greatestTemporalFn,
			wantColumn(types.T_varchar, []string{"2020-01-03 00:00:00"}),
			inputColumn(types.T_timestamp, []types.Timestamp{timestamp}),
			varcharCol("2020-01-03 00:00:00"))
	})
}

func TestLeastGreatestPackedDateUsesStatementStartForTime(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	loc := time.FixedZone("UTC+8", 8*60*60)
	proc.GetSessionInfo().TimeZone = loc
	stmtProfile := &process.StmtProfile{}
	stmtProfile.SetQueryStart(time.Date(2024, 5, 6, 1, 2, 3, 0, loc))
	proc.SetStmtProfile(stmtProfile)

	date, err := types.ParseDateCast("2020-01-01")
	require.NoError(t, err)
	timeValue, err := types.ParseTime("12:34:56", 0)
	require.NoError(t, err)

	resultType := types.T_datetime.ToType()
	requireFunction(t, proc, greatestTemporalFn,
		NewFunctionTestResult(resultType, false,
			[]types.Datetime{types.DatetimeFromClock(2024, 5, 6, 12, 34, 56, 0)}, nil),
		inputColumn(types.T_date, []types.Date{date}),
		inputColumn(types.T_time, []types.Time{timeValue}))
}

func TestLeastGreatestNormalExecutorRestoresTemporalScale(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	timeScale1 := types.New(types.T_time, 64, 1)
	timeScale2 := types.New(types.T_time, 64, 2)
	first, err := types.ParseTime("10:00:00.1", timeScale1.Scale)
	require.NoError(t, err)
	second, err := types.ParseTime("10:00:00.99", timeScale2.Scale)
	require.NoError(t, err)

	// Simulate an execution path whose result wrapper was initialized before
	// the resolver's aligned temporal metadata reached it.
	tc := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(timeScale1, []types.Time{first}, nil),
			NewFunctionTestInput(timeScale2, []types.Time{second}, nil),
		},
		NewFunctionTestResult(types.New(types.T_time, 64, 0), false, []types.Time{second}, nil),
		greatestFn)
	defer tc.Free()
	ok, info := tc.Run()
	require.True(t, ok, info)
	require.Equal(t, int32(2), tc.GetResultVectorDirectly().GetType().Scale)
}

// TestLeastGreatestWidthHelpers covers every branch of the integer-width →
// type helpers used by the LEAST/GREATEST promotion logic.
func TestLeastGreatestWidthHelpers(t *testing.T) {
	require.Equal(t, types.T_int8, signedTypeForWidth(1).Oid)
	require.Equal(t, types.T_int8, signedTypeForWidth(3).Oid)
	require.Equal(t, types.T_int16, signedTypeForWidth(5).Oid)
	require.Equal(t, types.T_int32, signedTypeForWidth(10).Oid)
	require.Equal(t, types.T_int64, signedTypeForWidth(19).Oid)

	require.Equal(t, types.T_uint8, unsignedTypeForWidth(2).Oid)
	require.Equal(t, types.T_uint8, unsignedTypeForWidth(3).Oid)
	require.Equal(t, types.T_uint16, unsignedTypeForWidth(5).Oid)
	require.Equal(t, types.T_uint32, unsignedTypeForWidth(10).Oid)
	require.Equal(t, types.T_uint64, unsignedTypeForWidth(20).Oid)
}

// TestLeastGreatestCommonNumericType drives leastGreatestCommonNumericType
// directly to cover the branches that are awkward to reach through the public
// type checker: the all-unsigned/all-signed paths, the BIT operand, the
// DECIMAL256 seed, and the DECIMAL-precision-overflow fallback to DOUBLE.
func TestLeastGreatestCommonNumericType(t *testing.T) {
	dec := func(oid types.T, width, scale int32) types.Type {
		typ := oid.ToType()
		typ.Width = width
		typ.Scale = scale
		return typ
	}

	cases := []struct {
		name   string
		inputs []types.Type
		wantOk bool
		oid    types.T
	}{
		{"all signed widens to widest", []types.Type{types.T_int16.ToType(), types.T_int8.ToType()}, true, types.T_int16},
		{"all unsigned widens to widest", []types.Type{types.T_uint8.ToType(), types.T_uint32.ToType()}, true, types.T_uint32},
		{"bit treated as unsigned 64-bit", []types.Type{types.T_bit.ToType(), types.T_uint16.ToType()}, true, types.T_uint64},
		{"bit plus signed -> decimal128", []types.Type{types.T_bit.ToType(), types.T_int32.ToType()}, true, types.T_decimal128},
		{"float beats everything", []types.Type{types.T_float32.ToType(), dec(types.T_decimal64, 10, 2)}, true, types.T_float64},
		{"decimal256 source is kept", []types.Type{dec(types.T_decimal256, 50, 4), types.T_int64.ToType()}, true, types.T_decimal256},
		{"decimal precision overflow falls back to double",
			[]types.Type{dec(types.T_decimal128, 38, 38), dec(types.T_decimal256, 76, 0)}, true, types.T_float64},
		{"wide bit keeps an exact decimal256",
			[]types.Type{types.New(types.T_bit, 64, 0), dec(types.T_decimal256, 65, 60)}, true, types.T_decimal256},
		{"uint64 beyond decimal256 falls back to double",
			[]types.Type{types.T_uint64.ToType(), dec(types.T_decimal256, 65, 60)}, true, types.T_float64},
		{"non-numeric rejected", []types.Type{types.T_int64.ToType(), types.T_date.ToType()}, false, types.T_any},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			target, ok := leastGreatestCommonNumericType(c.inputs)
			require.Equal(t, c.wantOk, ok, c.name)
			if ok {
				require.Equal(t, c.oid, target.Oid, c.name)
			}
		})
	}
}

// TestLeastGreatestDecimal256 exercises the DECIMAL256 branch of the leastFn /
// greatestFn executors (added so a promoted DECIMAL256 compares instead of
// hitting the unreachable-code panic).
func TestLeastGreatestDecimal256(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	typ := types.New(types.T_decimal256, 40, 2)
	mk := func(ss []string) []types.Decimal256 {
		out := make([]types.Decimal256, len(ss))
		for i, s := range ss {
			v, err := types.ParseDecimal256(s, typ.Width, typ.Scale)
			require.NoError(t, err)
			out[i] = v
		}
		return out
	}
	a := []string{"10.00", "20.00", "-5.00"}
	b := []string{"3.00", "25.00", "-1.00"}

	requireFunction(t, proc, leastFn,
		NewFunctionTestResult(typ, false, mk([]string{"3.00", "20.00", "-5.00"}), nil),
		NewFunctionTestInput(typ, mk(a), nil),
		NewFunctionTestInput(typ, mk(b), nil))

	requireFunction(t, proc, greatestFn,
		NewFunctionTestResult(typ, false, mk([]string{"10.00", "25.00", "-1.00"}), nil),
		NewFunctionTestInput(typ, mk(a), nil),
		NewFunctionTestInput(typ, mk(b), nil))
}
