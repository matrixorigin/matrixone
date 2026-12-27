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
	"context"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestEnumSetFloatToUint64(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input float64
		want  uint64
		valid bool
	}{
		{"positive fraction", 1.9, 1, true},
		{"negative fraction", -1.9, ^uint64(0), true},
		{"positive boundary", float64(uint64(1) << 63), math.MaxInt64, true},
		{"negative boundary", -float64(uint64(1) << 63), uint64(1) << 63, true},
		{"nan", math.NaN(), 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, valid := EnumSetFloatToUint64(tc.input)
			require.Equal(t, tc.valid, valid)
			require.Equal(t, tc.want, got)
		})
	}
	got, err := preparedEnumSetNumber("-1.9", vector.PrepareParamDecimal)
	require.NoError(t, err)
	require.Equal(t, ^uint64(0), got)
}

func TestCastIndexToValueDisplaysEnumErrorMemberAsEmptyString(t *testing.T) {
	proc := testutil.NewProcess(t)
	testCase := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,b,"}, nil),
			NewFunctionTestInput(types.T_enum.ToType(), []types.Enum{0, 1, 3}, nil),
		},
		NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"", "a", ""}, nil),
		CastIndexToValue,
	)
	succeed, info := testCase.Run()
	require.True(t, succeed, info)
}

func TestCastGeometryToSubtype(t *testing.T) {
	proc := testutil.NewProcess(t)

	testCases := []tcTemp{
		{
			info: "point fits point column",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"POINT"}, []bool{false}),
				NewFunctionTestInput(types.T_geometry.ToType(), []string{"POINT(1 2)"}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_geometry.ToType(), false, []string{"POINT(1 2)"}, []bool{false}),
		},
		{
			info: "generic geometry column accepts point",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"GEOMETRY"}, []bool{false}),
				NewFunctionTestInput(types.T_geometry.ToType(), []string{"POINT(1 2)"}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_geometry.ToType(), false, []string{"POINT(1 2)"}, []bool{false}),
		},
		{
			info: "null payload propagates",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"POINT"}, []bool{false}),
				NewFunctionTestInput(types.T_geometry.ToType(), []string{"POINT(1 2)"}, []bool{true}),
			},
			expect: NewFunctionTestResult(types.T_geometry.ToType(), false, []string{""}, []bool{true}),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.info, func(t *testing.T) {
			tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, CastGeometryToSubtype)
			succeed, info := tcc.Run()
			require.True(t, succeed, info)
		})
	}
}

func TestCastValueToIndexConstDefinition(t *testing.T) {
	proc := testutil.NewProcess(t)
	descriptor := "zero,one,two,three,four,five,six,seven"
	values := []string{"seven", "zero", "THREE", "2", "four", "five", "six", "one"}
	want := []types.Enum{8, 1, 4, 2, 5, 6, 7, 2}
	typeEnums := make([]string, 0, len(values)*8)
	enumValues := make([]string, 0, len(values)*8)
	expected := make([]types.Enum, 0, len(values)*8)
	for range 8 {
		typeEnums = append(typeEnums, descriptor, descriptor, descriptor, descriptor, descriptor, descriptor, descriptor, descriptor)
		enumValues = append(enumValues, values...)
		expected = append(expected, want...)
	}
	inputs := []FunctionTestInput{
		NewFunctionTestConstInput(types.T_varchar.ToType(), typeEnums, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), enumValues, nil),
	}
	expect := NewFunctionTestResult(types.T_enum.ToType(), false, expected, nil)

	tcc := NewFunctionTestCase(proc, inputs, expect, CastValueToIndex)
	succeed, info := tcc.Run()
	require.True(t, succeed, info)
}

func TestInsertIgnoreAdjustsMySQLSpecialTypeValues(t *testing.T) {
	ignoreProc := testutil.NewProcess(t)
	ignoreProc.SetStmtProfile(&process.StmtProfile{})
	ignoreProc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)

	run := func(name string, inputs []FunctionTestInput, expect FunctionTestResult, fn func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int, *FunctionSelectList) error) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			tcc := NewFunctionTestCase(ignoreProc, inputs, expect, fn)
			succeed, info := tcc.Run()
			require.True(t, succeed, info)
		})
	}

	run("enum labels use error member", []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,b", "a,b"}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"bad", "b"}, nil),
	}, NewFunctionTestResult(types.T_enum.ToType(), false, []types.Enum{0, 2}, nil), CastValueToIndex)

	run("enum numeric values use error member", []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,b", "a,b", "a,b"}, nil),
		NewFunctionTestInput(types.T_uint16.ToType(), []uint16{9, 1, 1}, []bool{false, false, true}),
	}, NewFunctionTestResult(types.T_enum.ToType(), false, []types.Enum{0, 1, 0}, []bool{false, false, true}), CastIndexValueToIndex)

	run("set labels retain valid members", []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"x,y,z", "x,y,z", "x,y,z"}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"x,bad", "bad", "x"}, []bool{false, false, true}),
	}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{1, 0, 0}, []bool{false, false, true}), CastSetValueToIndex)

	run("set numeric values retain declared bits", []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"x,y,z", "x,y,z", "x,y,z"}, nil),
		NewFunctionTestInput(types.T_uint64.ToType(), []uint64{99, 4, 1}, []bool{false, false, true}),
	}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{3, 4, 0}, []bool{false, false, true}), CastSetIndexValueToIndex)

	run("set duplicate labels resolve to the first member", []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,a", "a,a", "a,á"}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a", "a,bad", "Á"}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{int64(types.EnumCollationUTF8Bin), int64(types.EnumCollationUTF8Bin), int64(types.EnumCollationGeneralCI)}, nil),
	}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{1, 1, 1}, nil), CastSetValueToIndex)

	run("set duplicate members retain numeric bit positions", []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,a", "a,a", "a,a"}, nil),
		NewFunctionTestInput(types.T_uint64.ToType(), []uint64{1, 2, 7}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{int64(types.EnumCollationUTF8Bin), int64(types.EnumCollationUTF8Bin), int64(types.EnumCollationUTF8Bin)}, nil),
	}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{1, 2, 3}, nil), CastSetIndexValueToIndex)

	for _, tc := range []struct {
		name, definition string
		identity         int64
	}{
		{"invalid collation", "a,b", 255},
		{"invalid domain", "a,a", int64(types.EnumCollationLegacy)},
		{"oversized domain", strings.Repeat("a,", types.MaxSetMembers) + "a", int64(types.EnumCollationUTF8Bin)},
	} {
		run("set ignore preserves "+tc.name+" errors", []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.definition}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"a"}, nil),
			NewFunctionTestInput(types.T_int64.ToType(), []int64{tc.identity}, nil),
		}, NewFunctionTestResult(types.T_uint64.ToType(), true, []uint64{0}, nil), CastSetValueToIndex)
	}
	run("set signed values retain declared bits", []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"x,y,z", "x,y,z", "x,y,z"}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{-1, 2, 1}, []bool{false, false, true}),
	}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{7, 2, 0}, []bool{false, false, true}), castNumericToSet[int64])
	run("set mapping keeps empty and valid members", []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,", "a,", "a,"}, nil),
		NewFunctionTestInput(types.T_uint64.ToType(), []uint64{3, 1, 1}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{",a,5", ",a,5", ",a,5"}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{0, 0, 0}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{0, 0, 0}, nil),
	}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{3, 2, 0}, []bool{false, false, true}), castSetToSet)
	run("set fractional values retain declared bits", []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"x,y,z", "x,y,z", "x,y,z"}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{-1.9, 2.9, 1}, []bool{false, false, true}),
	}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{7, 2, 0}, []bool{false, false, true}), castNumericToSet[float64])

	require.False(t, statementIgnore(nil))
}

func TestSetCollationArguments(t *testing.T) {
	proc := testutil.NewProcess(t)
	inputs := []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,A", "a,b", "a,b", "a,b"}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"A", "Á,B", "b", "a"}, []bool{false, false, false, true}),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{2, 3, 3, 255}, []bool{false, false, true, false}),
	}
	expected := NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{2, 3, 0, 0}, []bool{false, false, true, true})
	tcc := NewFunctionTestCase(proc, inputs, expected, CastSetValueToIndex)
	succeed, info := tcc.Run()
	require.True(t, succeed, info)

	inputs = []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,A", "a,A", "a,A"}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a", "bad", "A"}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{2, 255, 2}, nil),
	}
	expected = NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{1, 0, 2}, []bool{false, true, false})
	masked := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false, true}}
	tcc = NewFunctionTestCase(proc, inputs, expected, func(v []*vector.Vector, r vector.FunctionResultWrapper, p *process.Process, n int, _ *FunctionSelectList) error {
		return CastSetValueToIndex(v, r, p, n, masked)
	})
	succeed, info = tcc.Run()
	require.True(t, succeed, info)
}

func TestEnumValueIndexPreservesParseEnumSemantics(t *testing.T) {
	for _, definition := range []string{
		"low,LOW,2,high,high",
		"K,K,Σ,ς,σ",
	} {
		index, err := types.NewEnumLookup(strings.Split(definition, ","), types.EnumCollationLegacy, true)
		require.NoError(t, err)
		for _, input := range []string{
			"low", "LOW", "LoW", "2", "0x2", "K", "k", "Σ", "ς", "σ",
			"missing", "0", "65537", "18446744073709551615",
		} {
			want, wantErr := types.ParseEnum(definition, input)
			got, gotErr := index.Parse(input)
			require.Equal(t, want, got, "definition=%q input=%q", definition, input)
			if wantErr == nil {
				require.NoError(t, gotErr, "definition=%q input=%q", definition, input)
			} else {
				require.EqualError(t, gotErr, wantErr.Error(), "definition=%q input=%q", definition, input)
			}
		}
	}

	require.False(t, shouldIndexEnumDomain(nil, 1024))
	largeDefinition := strings.Repeat("a,", 1023) + "a"
	require.False(t, shouldIndexEnumDomain(strings.Split(largeDefinition, ","), 8))
	require.False(t, shouldIndexEnumDomain(strings.Split("a,b,c,d,e,f,g", ","), 1024))
	require.False(t, shouldIndexEnumDomain(strings.Split("a,b,c,d,e,f,g,h", ","), enumValueIndexMinRows-1))
	require.True(t, shouldIndexEnumDomain(strings.Split("a,b,c,d,e,f,g,h", ","), enumValueIndexMinRows))
}

func BenchmarkEnumValueIndex(b *testing.B) {
	for _, labelCount := range []int{8, 32, 64, 256, 512, 1024} {
		labels := make([]string, labelCount)
		for i := range labels {
			labels[i] = "value" + strconv.Itoa(i)
		}
		definition := strings.Join(labels, ",")
		batchSize := enumValueIndexMinRows
		inputs := []struct {
			name  string
			value string
		}{
			{name: "exact", value: labels[len(labels)-1]},
			{name: "case-insensitive", value: strings.ToUpper(labels[len(labels)-1])},
			{name: "numeric", value: strconv.Itoa(labelCount)},
		}
		for _, input := range inputs {
			prefix := strconv.Itoa(labelCount) + "-labels/" + strconv.Itoa(batchSize) + "-rows/" + input.name
			b.Run(prefix+"/linear", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					for row := 0; row < batchSize; row++ {
						if _, err := types.ParseEnum(definition, input.value); err != nil {
							b.Fatal(err)
						}
					}
				}
			})
			b.Run(prefix+"/indexed", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					index, err := types.NewEnumLookup(strings.Split(definition, ","), types.EnumCollationLegacy, true)
					if err != nil {
						b.Fatal(err)
					}
					for row := 0; row < batchSize; row++ {
						if _, err := index.Parse(input.value); err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		}
	}
}

func TestCastGeometryToSubtypeRejectMismatch(t *testing.T) {
	proc := testutil.NewProcess(t)
	inputs := []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"POINT"}, []bool{false}),
		NewFunctionTestInput(types.T_geometry.ToType(), []string{"LINESTRING(0 0,1 1)"}, []bool{false}),
	}
	expect := NewFunctionTestResult(types.T_geometry.ToType(), false, []string{""}, []bool{false})

	tcc := NewFunctionTestCase(proc, inputs, expect, CastGeometryToSubtype)
	succeed, info := tcc.Run()
	require.False(t, succeed)
	require.Contains(t, info, "cannot store LINESTRING in POINT column")
}

// SRID mismatch is now rejected at bind time (see funcCastForGeometryType in
// the plan package), not by the runtime cast_geometry_to_subtype, which only
// validates the subtype and normalizes the stored bytes to WKB.

func TestCastGeometryToSubtypeRejectNonFinite(t *testing.T) {
	proc := testutil.NewProcess(t)
	inputs := []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"POINT"}, []bool{false}),
		NewFunctionTestInput(types.T_geometry.ToType(), []string{"POINT(NaN 1)"}, []bool{false}),
	}
	expect := NewFunctionTestResult(types.T_geometry.ToType(), false, []string{""}, []bool{false})

	tcc := NewFunctionTestCase(proc, inputs, expect, CastGeometryToSubtype)
	succeed, info := tcc.Run()
	require.False(t, succeed)
	require.Contains(t, info, "invalid geometry payload")
}

func TestCastGeometryToSubtypeRejectMalformedStructure(t *testing.T) {
	proc := testutil.NewProcess(t)
	inputs := []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"POINT"}, []bool{false}),
		NewFunctionTestInput(types.T_geometry.ToType(), []string{"POINT(1"}, []bool{false}),
	}
	expect := NewFunctionTestResult(types.T_geometry.ToType(), false, []string{""}, []bool{false})

	tcc := NewFunctionTestCase(proc, inputs, expect, CastGeometryToSubtype)
	succeed, info := tcc.Run()
	require.False(t, succeed)
	require.Contains(t, info, "invalid geometry payload")
}

func TestCastGeometryToSubtypeRejectTooManyPoints(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		if varName == "max_points_in_geometry" {
			return int64(3), nil
		}
		return nil, nil
	})
	inputs := []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"LINESTRING"}, []bool{false}),
		NewFunctionTestInput(types.T_geometry.ToType(), []string{"LINESTRING(0 0,1 1,2 2,3 3)"}, []bool{false}),
	}
	expect := NewFunctionTestResult(types.T_geometry.ToType(), false, []string{""}, []bool{false})

	tcc := NewFunctionTestCase(proc, inputs, expect, CastGeometryToSubtype)
	succeed, info := tcc.Run()
	require.False(t, succeed)
	require.Contains(t, info, "max_points_in_geometry=3")
}

func TestCastJsonToArray(t *testing.T) {
	proc := testutil.NewProcess(t)
	jsonTexts := []string{`["red","blue",null]`, `[[1,2],[3,null]]`, `[127]`}
	encoded := makeJSONEncodedFromText(t, jsonTexts, nil)

	testCases := []tcTemp{
		{
			info: "varchar array accepts string elements",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"array(varchar(20))"}, []bool{false}),
				NewFunctionTestInput(types.T_json.ToType(), encoded[:1], []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_json.ToType(), false, encoded[:1], []bool{false}),
		},
		{
			info: "nested integer array accepts nested arrays",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"array(array(int))"}, []bool{false}),
				NewFunctionTestInput(types.T_json.ToType(), encoded[1:2], []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_json.ToType(), false, encoded[1:2], []bool{false}),
		},
		{
			info: "integer alias array accepts matching elements",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"array(int1)"}, []bool{false}),
				NewFunctionTestInput(types.T_json.ToType(), encoded[2:3], []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_json.ToType(), false, encoded[2:3], []bool{false}),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.info, func(t *testing.T) {
			tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, CastJsonToArray)
			succeed, info := tcc.Run()
			require.True(t, succeed, info)
		})
	}
}

func TestCastJsonToArrayRejectsNonArray(t *testing.T) {
	proc := testutil.NewProcess(t)
	encoded := makeJSONEncodedFromText(t, []string{`{"tag":"red"}`}, nil)
	inputs := []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"array(varchar(20))"}, []bool{false}),
		NewFunctionTestInput(types.T_json.ToType(), encoded, []bool{false}),
	}
	expect := NewFunctionTestResult(types.T_json.ToType(), false, []string{""}, []bool{false})

	tcc := NewFunctionTestCase(proc, inputs, expect, CastJsonToArray)
	succeed, info := tcc.Run()
	require.False(t, succeed)
	require.Contains(t, info, "cannot store JSON OBJECT in array(varchar(20)) column")
}

func TestCastJsonToArrayRejectsIncompatibleElement(t *testing.T) {
	proc := testutil.NewProcess(t)
	testCases := []struct {
		name      string
		arrayType string
		jsonText  string
	}{
		{name: "string in int array", arrayType: "array(int)", jsonText: `["1"]`},
		{name: "number in varchar array", arrayType: "array(varchar(20))", jsonText: `[1]`},
		{name: "varchar width", arrayType: "array(varchar(3))", jsonText: `["toolong"]`},
		{name: "varbinary byte width", arrayType: "array(varbinary(3))", jsonText: "[\"\u00e9\u00e9\"]"},
		{name: "scalar in nested array", arrayType: "array(array(int))", jsonText: `[[1],2]`},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			encoded := makeJSONEncodedFromText(t, []string{tc.jsonText}, nil)
			inputs := []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.arrayType}, []bool{false}),
				NewFunctionTestInput(types.T_json.ToType(), encoded, []bool{false}),
			}
			expect := NewFunctionTestResult(types.T_json.ToType(), false, []string{""}, []bool{false})

			tcc := NewFunctionTestCase(proc, inputs, expect, CastJsonToArray)
			succeed, info := tcc.Run()
			require.False(t, succeed)
			require.Contains(t, info, "cannot store JSON value with incompatible element type in "+tc.arrayType+" column")
		})
	}
}

func TestTypedArrayBinaryCompatibilityUsesRawPayloadLength(t *testing.T) {
	spec := typedArrayElementSpec{name: "varbinary", width: 1}

	require.True(t, typedArrayElementCompatible(
		spec, newTypedByteJson(bytejson.TpCodeOpaque, string([]byte{0x00}))))
	require.True(t, typedArrayElementCompatible(
		spec, newTypedByteJson(bytejson.TpCodeBit, string([]byte{0x01}))))
	require.True(t, typedArrayElementCompatible(
		spec, newTypedByteJson(bytejson.TpCodeBlob, "AA==")))
}

func TestEnumEncodedConversion(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, constant := range []bool{false, true} {
		domain := NewFunctionTestInput(types.T_varchar.ToType(), []string{"3#3:a,b0:1:c", "3#3:a,b0:1:c", "3#3:a,b0:1:c"}, nil)
		tag := NewFunctionTestInput(types.T_int64.ToType(), []int64{1, 1, 1}, nil)
		if constant {
			domain = NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"3#3:a,b0:1:c", "3#3:a,b0:1:c", "3#3:a,b0:1:c"}, nil)
			tag = NewFunctionTestConstInput(types.T_int64.ToType(), []int64{1, 1, 1}, nil)
		}
		for _, tc := range []struct {
			value FunctionTestInput
			want  FunctionTestResult
			fn    fEvalFn
		}{
			{NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,b", "", "C"}, nil), NewFunctionTestResult(types.T_enum.ToType(), false, []types.Enum{1, 2, 3}, nil), CastValueToIndex},
			{NewFunctionTestInput(types.T_uint16.ToType(), []uint16{1, 2, 3}, nil), NewFunctionTestResult(types.T_enum.ToType(), false, []types.Enum{1, 2, 3}, nil), CastIndexValueToIndex},
			{NewFunctionTestInput(types.T_enum.ToType(), []types.Enum{0, 1, 2}, nil), NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"", "a,b", ""}, nil), CastIndexToValue},
		} {
			tc := NewFunctionTestCase(proc, []FunctionTestInput{domain, tc.value, tag}, tc.want, tc.fn)
			ok, info := tc.Run()
			require.True(t, ok, info)
		}
	}
	tc := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"2#3:a,b1:c"}, nil),
		NewFunctionTestInput(types.T_enum.ToType(), []types.Enum{1}, nil),
	}, NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"2#3:a"}, nil), CastIndexToValue)
	ok, info := tc.Run()
	require.True(t, ok, info)
}

func TestEnumDisplayToIndex(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	typ := types.T_enum.ToType()
	for _, tc := range []struct {
		name    string
		domains []string
		tags    []int64
		values  []string
		nulls   []bool
		want    []types.Enum
	}{
		{
			name:    "exact bytes and null",
			domains: []string{"4#1:a1:A0:3:a,b", "4#1:a1:A0:3:a,b", "4#1:a1:A0:3:a,b", "4#1:a1:A0:3:a,b", "4#1:a1:A0:3:a,b"},
			tags:    []int64{1, 1, 1, 1, 1},
			values:  []string{"a", "A", "", "a,b", ""},
			nulls:   []bool{false, false, false, false, true},
			want:    []types.Enum{1, 2, 3, 4, 0},
		},
		{
			name:    "changing and legacy domains",
			domains: []string{"a,b", "a,b", "", "1#0:"},
			tags:    []int64{0, 0, 0, 1},
			values:  []string{"", "b", "", ""},
			want:    []types.Enum{0, 2, 0, 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), tc.domains, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), tc.values, tc.nulls),
				NewFunctionTestInput(types.T_int64.ToType(), tc.tags, nil),
			}, NewFunctionTestResult(typ, false, tc.want, tc.nulls), EnumDisplayToIndex)
			ok, info := check.RunAndFree()
			require.True(t, ok, info)
		})
	}

	// Exercise the indexed batch path and retain the first ordinal for exact
	// duplicates without conflating distinct spellings that fold identically.
	const count = 64
	domains, tags := make([]string, count), make([]int64, count)
	values, want := make([]string, count), make([]types.Enum, count)
	for i := range count {
		domains[i] = "a,A,,b,c,d,a,f"
		values[i] = []string{"a", "A", ""}[i%3]
		want[i] = []types.Enum{1, 2, 3}[i%3]
	}
	check := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestConstInput(types.T_varchar.ToType(), domains, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), values, nil),
		NewFunctionTestConstInput(types.T_int64.ToType(), tags, nil),
	}, NewFunctionTestResult(typ, false, want, nil), EnumDisplayToIndex)
	ok, info := check.RunAndFree()
	require.True(t, ok, info)

	for _, tc := range []struct {
		domain string
		tag    int64
		value  string
	}{
		{"a,b", 0, "missing"},
		{"1#9:x", 1, ""},
	} {
		check := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.domain}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.value}, nil),
			NewFunctionTestInput(types.T_int64.ToType(), []int64{tc.tag}, nil),
		}, NewFunctionTestResult(typ, true, nil, nil), EnumDisplayToIndex)
		ok, info := check.RunAndFree()
		require.True(t, ok, info)
	}
}

func TestEnumChangingDomains(t *testing.T) {
	proc := testutil.NewProcess(t)
	// The same payload has different members under the two encoding tags.
	domains := []string{"b,a", "a,b,c", ",x,", "2#3:a,b1:c", "2#3:a,b1:c", "1#0:", "a,b", "1#9:broken"}
	tags := []int64{0, 0, 0, 0, 1, 1, 0, 1}
	domainNulls := []bool{false, false, false, false, false, false, true, false}
	tagNulls := []bool{false, false, false, false, false, false, false, true}
	resultNulls := []bool{false, false, false, false, false, false, true, true}
	for _, encoded := range []bool{false, true} {
		rows := 4
		if encoded {
			rows = len(domains)
		}
		for _, tc := range []struct {
			value FunctionTestInput
			want  FunctionTestResult
			fn    fEvalFn
		}{
			{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"a", "a", "", "b1:c", "a,b", "", "x", "x"}[:rows], nil),
				NewFunctionTestResult(types.T_enum.ToType(), false, []types.Enum{2, 1, 1, 2, 1, 1, 0, 0}[:rows], resultNulls[:rows]),
				CastValueToIndex,
			},
			{
				NewFunctionTestInput(types.T_uint16.ToType(), []uint16{2, 3, 3, 2, 1, 1, 1, 1}[:rows], nil),
				NewFunctionTestResult(types.T_enum.ToType(), false, []types.Enum{2, 3, 3, 2, 1, 1, 0, 0}[:rows], resultNulls[:rows]),
				CastIndexValueToIndex,
			},
			{
				NewFunctionTestInput(types.T_enum.ToType(), []types.Enum{2, 3, 3, 2, 1, 0, 1, 1}[:rows], nil),
				NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"a", "c", "", "b1:c", "a,b", "", "", ""}[:rows], resultNulls[:rows]),
				CastIndexToValue,
			},
		} {
			inputs := []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), domains[:rows], domainNulls[:rows]), tc.value,
			}
			if encoded {
				inputs = append(inputs, NewFunctionTestInput(types.T_int64.ToType(), tags[:rows], tagNulls[:rows]))
			}
			check := NewFunctionTestCase(proc, inputs, tc.want, tc.fn)
			ok, info := check.Run()
			require.True(t, ok, info)
		}
	}
}

func TestEnumToEnumAssignment(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	text, integer, enum := types.T_varchar.ToType(), types.T_int64.ToType(), types.T_enum.ToType()
	// Vary both domain codecs and target collation in the same vector.
	inputs := []FunctionTestInput{
		NewFunctionTestInput(text, []string{"a,A", "3#0:1:A1:2", "a,A", "a,A", "a,A", "3#0:1:A1:2"}, nil),
		NewFunctionTestInput(enum, []types.Enum{1, 2, 0, 1, 3, 3}, []bool{false, false, false, true, false, false}),
		NewFunctionTestInput(integer, []int64{0, 1, 0, 0, 0, 1}, nil),
		NewFunctionTestInput(integer, []int64{2, 2, 2, 2, 3, 2}, nil),
		NewFunctionTestInput(text, []string{"A,a,unused", "3#1:A0:1:2", "A,a", "A,a", "x,y,Á", "3#1:A0:1:2"}, nil),
		NewFunctionTestInput(integer, []int64{0, 1, 0, 0, 0, 1}, nil),
	}
	result := NewFunctionTestResult(enum, false, []types.Enum{2, 1, 0, 0, 1, 3}, []bool{false, false, false, true, false, false})
	check := NewFunctionTestCase(proc, inputs, result, castEnumToEnum)
	ok, info := check.Run()
	require.True(t, ok, info)

	// A CASE branch can exclude a row whose stored ordinal would fail to decode.
	inputs[1] = NewFunctionTestInput(enum, []types.Enum{1, 2, 0, 1, 3, 99}, []bool{false, false, false, true, false, false})
	result = NewFunctionTestResult(enum, false, []types.Enum{2, 1, 0, 0, 1, 0}, []bool{false, false, false, true, false, true})
	check = NewFunctionTestCase(proc, inputs, result, func(args []*vector.Vector, out vector.FunctionResultWrapper, p *process.Process, n int, _ *FunctionSelectList) error {
		mask := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, true, true, true, true, false}}
		return castEnumToEnum(args, out, p, n, mask)
	})
	ok, info = check.Run()
	require.True(t, ok, info)

	for _, tc := range []struct {
		name         string
		value        types.Enum
		ignore, fail bool
	}{
		{"missing target label in strict mode", 2, false, true},
		{"missing target label under IGNORE", 2, true, false},
		{"invalid source ordinal under IGNORE", 3, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", tc.ignore)
			args := []FunctionTestInput{
				NewFunctionTestConstInput(text, []string{"a"}, nil),
				NewFunctionTestInput(enum, []types.Enum{tc.value}, nil),
				NewFunctionTestConstInput(integer, []int64{0}, nil),
				NewFunctionTestConstInput(integer, []int64{2}, nil),
				NewFunctionTestConstInput(text, []string{"a,missing"}, nil),
				NewFunctionTestConstInput(integer, []int64{0}, nil),
			}
			want := NewFunctionTestResult(enum, tc.fail, []types.Enum{0}, nil)
			check := NewFunctionTestCase(proc, args, want, castEnumToEnum)
			ok, info := check.Run()
			require.True(t, ok, info)
		})
	}
}

func TestEnumCollationPerRow(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	text, integer, enum := types.T_varchar.ToType(), types.T_int64.ToType(), types.T_enum.ToType()
	inputs := []FunctionTestInput{
		NewFunctionTestConstInput(text, []string{"a,A", "a,A", "a,A", "a,A"}, nil),
		NewFunctionTestInput(text, []string{"A", "A", "Á", "A"}, nil),
		NewFunctionTestConstInput(integer, []int64{0, 0, 0, 0}, nil),
		NewFunctionTestInput(integer, []int64{0, 2, 3, 0}, []bool{false, false, false, true}),
	}
	check := NewFunctionTestCase(proc, inputs, NewFunctionTestResult(enum, false, []types.Enum{1, 2, 1, 0}, []bool{false, false, false, true}), CastValueToIndex)
	ok, info := check.Run()
	require.True(t, ok, info)

	// An unknown schema tag must still be rejected for a NULL value under IGNORE.
	for _, tag := range []int64{-1, 1, 1<<32 + 2} {
		check = NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestConstInput(text, []string{"a,A"}, nil),
			NewFunctionTestInput(text, []string{""}, []bool{true}),
			NewFunctionTestConstInput(integer, []int64{0}, nil),
			NewFunctionTestConstInput(integer, []int64{tag}, nil),
		}, NewFunctionTestResult(enum, true, nil, nil), CastValueToIndex)
		ok, info = check.Run()
		require.True(t, ok, info)
	}
}

func TestEnumEncodingIgnoreAndNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	for _, tc := range []struct {
		domain string
		tag    int64
	}{
		{"2#1:a", 1}, {"a,b", 257}, {"1#0:", -1},
		{strings.Repeat(",", types.MaxEnumLen), 0},
	} {
		for _, op := range []struct {
			fn     fEvalFn
			input  FunctionTestInput
			output types.Type
		}{
			{CastValueToIndex, NewFunctionTestInput(types.T_varchar.ToType(), []string{"bad"}, nil), types.T_enum.ToType()},
			{CastIndexValueToIndex, NewFunctionTestInput(types.T_uint16.ToType(), []uint16{0}, nil), types.T_enum.ToType()},
			{CastIndexToValue, NewFunctionTestInput(types.T_enum.ToType(), []types.Enum{0}, nil), types.T_varchar.ToType()},
		} {
			check := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.domain}, nil), op.input,
				NewFunctionTestInput(types.T_int64.ToType(), []int64{tc.tag}, nil),
			}, NewFunctionTestResult(op.output, true, nil, nil), op.fn)
			ok, info := check.Run()
			require.True(t, ok, info)
		}
	}
	check := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"1#0:", "1#0:", "1#0:"}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"", "bad", ""}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{1, 1, 1}, nil),
	}, NewFunctionTestResult(types.T_enum.ToType(), false, []types.Enum{1, 0, 0}, []bool{false, false, true}), CastValueToIndex)
	ok, info := check.Run()
	require.True(t, ok, info)
}

func TestEnumNullConstantMetadata(t *testing.T) {
	proc := testutil.NewProcess(t)
	text, integer, enum := types.T_varchar.ToType(), types.T_int64.ToType(), types.T_enum.ToType()
	for _, constantDomain := range []bool{false, true} {
		for _, nullArg := range []int{2, 3} {
			domain := NewFunctionTestInput(text, []string{"1#1:a", "1#1:a"}, nil)
			if constantDomain {
				domain = NewFunctionTestConstInput(text, []string{"1#1:a", "1#1:a"}, nil)
			}
			args := []FunctionTestInput{
				domain,
				NewFunctionTestInput(text, []string{"a", "a"}, nil),
				NewFunctionTestConstInput(integer, []int64{1, 1}, nil),
				NewFunctionTestConstInput(integer, []int64{2, 2}, nil),
			}
			args[nullArg].nullList = []bool{true, true}
			check := NewFunctionTestCase(proc, args,
				NewFunctionTestResult(enum, false, []types.Enum{0, 0}, []bool{true, true}), CastValueToIndex)
			ok, info := check.RunAndFree()
			require.True(t, ok, "constant domain %t, null argument %d: %s", constantDomain, nullArg, info)
		}
	}
}

func TestCasePreservesEnumStorage(t *testing.T) {
	typ := types.T_enum.ToType()
	typ.SetEnumEncoding(1)
	matched, err := GetFunctionByName(t.Context(), "case", []types.Type{types.T_bool.ToType(), typ, typ})
	require.NoError(t, err)
	require.Equal(t, types.T_enum, matched.GetReturnType().Oid)
	proc := testutil.NewProcess(t)
	check := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false}, nil),
		NewFunctionTestInput(typ, []types.Enum{0, 0}, nil),
		NewFunctionTestInput(typ, []types.Enum{2, 2}, nil),
	}, NewFunctionTestResult(typ, false, []types.Enum{0, 2}, nil), caseFn)
	ok, info := check.Run()
	require.True(t, ok, info)
}

func TestFramedEnumIndexedBatch(t *testing.T) {
	proc := testutil.NewProcess(t)
	payload := "8#3:a,b1:c0:1:e1:f1:g1:h1:i"
	values := []string{"i", "A,B", "", "2", "08", "c", "e", "h"}
	ordinals := []types.Enum{8, 1, 3, 2, 8, 2, 4, 7}
	var domains, inputs []string
	var tags []int64
	var expected []types.Enum
	for range 8 {
		for _, value := range values {
			domains = append(domains, payload)
			inputs = append(inputs, value)
			tags = append(tags, 1)
		}
		expected = append(expected, ordinals...)
	}
	check := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestConstInput(types.T_varchar.ToType(), domains, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), inputs, nil),
		NewFunctionTestConstInput(types.T_int64.ToType(), tags, nil),
	}, NewFunctionTestResult(types.T_enum.ToType(), false, expected, nil), CastValueToIndex)
	ok, info := check.Run()
	require.True(t, ok, info)
	require.False(t, shouldIndexEnumDomain(types.EnumMembers{"a,b,c,d,e", "f,g,h,i"}, 64))
}

type r6MockRelData struct {
	engine.RelData
	blocks     []objectio.BlockInfo
	panicOnGet bool
}

func (r *r6MockRelData) DataCnt() int { return len(r.blocks) }
func (r *r6MockRelData) GetBlockInfo(i int) objectio.BlockInfo {
	if r.panicOnGet {
		panic("not implemented")
	}
	return r.blocks[i]
}

type r6MockRelation struct {
	engine.Relation
	combined     bool
	children     []engine.Relation
	childrenErr  error
	seenCtx      context.Context
	usePlanner   bool
	tableDef     *plan.TableDef
	attrs        []*engine.Attribute
	attrsErr     error
	relData      engine.RelData
	rangesErr    error
	extrema      [][2]any
	extremaErr   error
	panicExtrema bool
}

func (r *r6MockRelation) CombinedRelations(ctx context.Context) ([]engine.Relation, bool, error) {
	r.seenCtx = ctx
	return r.children, r.combined, r.childrenErr
}

func (r *r6MockRelation) MaxAndMinValuesUsePlannerColumns() bool {
	return r.usePlanner
}

func (r *r6MockRelation) GetTableDef(context.Context) *plan.TableDef { return r.tableDef }

func (r *r6MockRelation) TableColumns(context.Context) ([]*engine.Attribute, error) {
	return r.attrs, r.attrsErr
}

func (r *r6MockRelation) Ranges(context.Context, engine.RangesParam) (engine.RelData, error) {
	return r.relData, r.rangesErr
}

func (r *r6MockRelation) MaxAndMinValues(context.Context) ([][2]any, []uint8, error) {
	if r.panicExtrema {
		panic("not implemented")
	}
	return r.extrema, nil, r.extremaErr
}

func TestPartitionDDLR6ColExtrema(t *testing.T) {
	memBlk := objectio.EmptyBlockInfo
	persistedBlk := objectio.BlockInfo{BlockID: objectio.Blockid{1}}
	tableDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", OriginName: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "a", OriginName: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "b", OriginName: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
	}
	attrs := []*engine.Attribute{
		{Name: "id", Type: types.T_int32.ToType()},
		{Name: "a", Type: types.T_int32.ToType()},
		{Name: "b", Type: types.T_int32.ToType()},
	}

	eval := func(t *testing.T, rel engine.Relation, fn func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int, *FunctionSelectList) error, col string) (string, bool, error) {
		t.Helper()
		ctrl := gomock.NewController(t)
		eng := mock_frontend.NewMockEngine(ctrl)
		db := mock_frontend.NewMockDatabase(ctrl)
		txn := mock_frontend.NewMockTxnOperator(ctrl)
		proc := testutil.NewProcess(t)
		defer proc.Free()
		proc.Ctx = context.WithValue(defines.AttachAccountId(t.Context(), 0), defines.EngineKey{}, eng)
		proc.Base.TxnOperator = txn
		eng.EXPECT().Database(gomock.Any(), "db", txn).Return(db, nil)
		db.EXPECT().IsSubscription(gomock.Any()).Return(false)
		db.EXPECT().Relation(gomock.Any(), "t", nil).Return(rel, nil)

		in := []*vector.Vector{
			testutil.MakeVarcharVector([]string{"db"}, nil, proc.Mp()),
			testutil.MakeVarcharVector([]string{"t"}, nil, proc.Mp()),
			testutil.MakeVarcharVector([]string{col}, nil, proc.Mp()),
		}
		for _, v := range in {
			defer v.Free(proc.Mp())
		}
		res := vector.NewFunctionResultWrapper(types.T_varchar.ToType(), proc.Mp())
		defer res.Free()
		require.NoError(t, res.PreExtendAndReset(1))
		var err error
		require.NotPanics(t, func() {
			err = fn(in, res, proc, 1, nil)
		})
		if err != nil {
			return "", false, err
		}
		out := res.GetResultVector()
		if out.IsNull(0) {
			return "", true, nil
		}
		return out.GetStringAt(0), false, nil
	}

	t.Run("combined_empty_p1_and_p2_return_null", func(t *testing.T) {
		for _, parts := range []int{1, 2} {
			children := make([]engine.Relation, parts)
			blocks := make([]objectio.BlockInfo, parts)
			for i := range parts {
				children[i] = &r6MockRelation{
					attrs:   attrs,
					relData: &r6MockRelData{blocks: []objectio.BlockInfo{memBlk}},
				}
				blocks[i] = memBlk
			}
			parent := &r6MockRelation{
				combined:     true,
				children:     children,
				attrs:        attrs,
				relData:      &r6MockRelData{blocks: blocks, panicOnGet: true},
				panicExtrema: true,
			}
			for _, fn := range []func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int, *FunctionSelectList) error{MoTableColMin, MoTableColMax} {
				_, isNull, err := eval(t, parent, fn, "a")
				require.NoError(t, err)
				require.True(t, isNull)
			}
		}
	})

	t.Run("combined_merges_populated_and_skips_empty_or_null", func(t *testing.T) {
		p0 := &r6MockRelation{
			attrs:   attrs,
			relData: &r6MockRelData{blocks: nil},
		}
		p1 := &r6MockRelation{
			usePlanner: true,
			tableDef:   tableDef,
			relData:    &r6MockRelData{blocks: []objectio.BlockInfo{memBlk, persistedBlk}},
			extrema:    [][2]any{{int32(1), int32(3)}, {int32(20), int32(40)}, {nil, nil}},
		}
		p2 := &r6MockRelation{
			attrs:   attrs,
			relData: &r6MockRelData{blocks: []objectio.BlockInfo{persistedBlk}},
			extrema: [][2]any{{int32(2), int32(4)}, {int32(5), int32(35)}, {int32(7), int32(9)}},
		}
		parent := &r6MockRelation{
			combined:     true,
			children:     []engine.Relation{p0, p1, p2},
			attrs:        attrs,
			relData:      &r6MockRelData{blocks: []objectio.BlockInfo{memBlk, persistedBlk}, panicOnGet: true},
			panicExtrema: true,
		}

		gotMin, isNull, err := eval(t, parent, MoTableColMin, "a")
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, "5", gotMin)

		gotMax, isNull, err := eval(t, parent, MoTableColMax, "a")
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, "40", gotMax)

		gotBMin, isNull, err := eval(t, parent, MoTableColMin, "b")
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, "7", gotBMin)

		gotBMax, isNull, err := eval(t, parent, MoTableColMax, "b")
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, "9", gotBMax)

		_, isNull, err = eval(t, parent, MoTableColMax, "missing")
		require.NoError(t, err)
		require.True(t, isNull)
	})

	t.Run("non_combined_and_errors", func(t *testing.T) {
		plain := &r6MockRelation{
			usePlanner: true,
			tableDef:   tableDef,
			relData:    &r6MockRelData{blocks: []objectio.BlockInfo{memBlk, persistedBlk}},
			extrema:    [][2]any{{int32(1), int32(2)}, {int32(11), int32(22)}, {int32(3), int32(4)}},
		}
		got, isNull, err := eval(t, plain, MoTableColMax, "a")
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, "22", got)

		injected := moerr.NewInternalErrorNoCtx("injected extrema error")
		for _, bad := range []engine.Relation{
			&r6MockRelation{combined: true, childrenErr: injected},
			&r6MockRelation{combined: true, children: []engine.Relation{&r6MockRelation{attrsErr: injected}}},
			&r6MockRelation{combined: true, children: []engine.Relation{&r6MockRelation{attrs: attrs, rangesErr: injected}}},
			&r6MockRelation{combined: true, children: []engine.Relation{&r6MockRelation{attrs: attrs, relData: &r6MockRelData{blocks: []objectio.BlockInfo{persistedBlk}}, extremaErr: injected}}},
		} {
			_, _, err := eval(t, bad, MoTableColMax, "a")
			require.ErrorIs(t, err, injected)
		}
	})
}

func TestPartitionDDLR7ColExtremaSubscriptionCtx(t *testing.T) {
	persistedBlk := objectio.BlockInfo{BlockID: objectio.Blockid{1}}
	attrs := []*engine.Attribute{
		{Name: "id", Type: types.T_int32.ToType()},
		{Name: "v", Type: types.T_int32.ToType()},
	}
	p0 := &r6MockRelation{
		attrs:   attrs,
		relData: &r6MockRelData{blocks: []objectio.BlockInfo{persistedBlk}},
		extrema: [][2]any{{int32(1), int32(1)}, {int32(10), int32(10)}},
	}
	p1 := &r6MockRelation{
		attrs:   attrs,
		relData: &r6MockRelData{blocks: []objectio.BlockInfo{persistedBlk}},
		extrema: [][2]any{{int32(11), int32(11)}, {int32(50), int32(50)}},
	}
	parent := &r6MockRelation{
		combined:     true,
		children:     []engine.Relation{p0, p1},
		attrs:        attrs,
		relData:      &r6MockRelData{blocks: []objectio.BlockInfo{persistedBlk}, panicOnGet: true},
		panicExtrema: true,
	}

	ctrl := gomock.NewController(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	subDB := mock_frontend.NewMockDatabase(ctrl)
	pubDB := mock_frontend.NewMockDatabase(ctrl)
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	proc := testutil.NewProcess(t)
	defer proc.Free()
	// Subscriber runs under account 7; fallbackSubscriptionSQL returns publisher account 2 / db "origin".
	proc.Ctx = context.WithValue(defines.AttachAccountId(t.Context(), 7), defines.EngineKey{}, eng)
	proc.Base.TxnOperator = txn
	proc.Base.SessionInfo.SqlHelper = &fallbackSubscriptionSQL{}

	eng.EXPECT().Database(gomock.Any(), "sub", txn).Return(subDB, nil)
	subDB.EXPECT().IsSubscription(gomock.Any()).Return(true)
	eng.EXPECT().Database(gomock.Any(), "origin", txn).Return(pubDB, nil)
	pubDB.EXPECT().Relation(gomock.Any(), "pt", nil).Return(parent, nil)

	in := []*vector.Vector{
		testutil.MakeVarcharVector([]string{"sub"}, nil, proc.Mp()),
		testutil.MakeVarcharVector([]string{"pt"}, nil, proc.Mp()),
		testutil.MakeVarcharVector([]string{"v"}, nil, proc.Mp()),
	}
	for _, v := range in {
		defer v.Free(proc.Mp())
	}
	res := vector.NewFunctionResultWrapper(types.T_varchar.ToType(), proc.Mp())
	defer res.Free()
	require.NoError(t, res.PreExtendAndReset(1))

	var err error
	require.NotPanics(t, func() {
		err = MoTableColMax(in, res, proc, 1, nil)
	})
	require.NoError(t, err)
	require.False(t, res.GetResultVector().IsNull(0))
	require.Equal(t, "50", res.GetResultVector().GetStringAt(0))
	require.NotNil(t, parent.seenCtx)
	accID, err := defines.GetAccountId(parent.seenCtx)
	require.NoError(t, err)
	require.EqualValues(t, 2, accID)
}
