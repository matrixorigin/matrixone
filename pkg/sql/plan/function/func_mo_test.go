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
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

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
	succeed, info := testCase.RunAndFree()
	require.True(t, succeed, info)
}

func TestEnumDisplayToIndexReleasedDomains(t *testing.T) {
	registered, err := GetFunctionById(t.Context(), EncodeOverloadID(568, 0))
	require.NoError(t, err)
	eval := registered.newOp()
	varchar := types.T_varchar.ToType()
	int64Type := types.T_int64.ToType()
	enumType := types.T_enum.ToType()
	t.Run("exact labels and empty ordinals", func(t *testing.T) {
		framed := "4#1:a1:A0:3:a,b"
		nulls := []bool{false, false, false, false, false, false, false, true}
		inputs := []FunctionTestInput{
			NewFunctionTestInput(varchar, []string{framed, framed, framed, framed, "a,b", "", "1#0:", framed}, nil),
			NewFunctionTestInput(varchar, []string{"a", "A", "", "a,b", "b", "", "", ""}, nulls),
			NewFunctionTestInput(int64Type, []int64{1, 1, 1, 1, 0, 0, 1, 1}, nil),
		}
		want := NewFunctionTestResult(enumType, false, []types.Enum{1, 2, 3, 4, 2, 0, 1, 0}, nulls)
		check := NewFunctionTestCase(testutil.NewProcess(t), inputs, want, eval)
		ok, info := check.RunAndFree()
		require.True(t, ok, info)
	})
	t.Run("constant domain retains the first exact ordinal", func(t *testing.T) {
		const rows = 64
		domains, tags := make([]string, rows), make([]int64, rows)
		values, expected := make([]string, rows), make([]types.Enum, rows)
		for i := range rows {
			domains[i] = "a,A,,b,c,d,a,f"
			values[i] = []string{"a", "A", ""}[i%3]
			expected[i] = []types.Enum{1, 2, 3}[i%3]
		}
		inputs := []FunctionTestInput{
			NewFunctionTestConstInput(varchar, domains, nil),
			NewFunctionTestInput(varchar, values, nil),
			NewFunctionTestConstInput(int64Type, tags, nil),
		}
		check := NewFunctionTestCase(testutil.NewProcess(t), inputs, NewFunctionTestResult(enumType, false, expected, nil), eval)
		ok, info := check.RunAndFree()
		require.True(t, ok, info)
		// Assignment folds case and keeps the first member in each group.
		for i := range expected {
			if expected[i] == 2 {
				expected[i] = 1
			}
		}
		assignment, err := GetFunctionById(t.Context(), EncodeOverloadID(306, 1))
		require.NoError(t, err)
		check = NewFunctionTestCase(testutil.NewProcess(t), inputs, NewFunctionTestResult(enumType, false, expected, nil), assignment.newOp())
		ok, info = check.RunAndFree()
		require.True(t, ok, info)
	})
	for _, tc := range []struct {
		name, domain, value string
		tag                 int64
	}{
		{"undeclared label", "a,b", "A", 0},
		{"truncated frame", "1#2:a", "a", 1},
		{"unknown tag", "a,b", "a", 2},
		{"tag does not wrap to legacy", "a,b", "a", 1 << 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inputs := []FunctionTestInput{
				NewFunctionTestInput(varchar, []string{tc.domain}, nil),
				NewFunctionTestInput(varchar, []string{tc.value}, nil),
				NewFunctionTestInput(int64Type, []int64{tc.tag}, nil),
			}
			check := NewFunctionTestCase(testutil.NewProcess(t), inputs, NewFunctionTestResult(enumType, true, nil, nil), eval)
			ok, info := check.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func TestTaggedEnumOverloads(t *testing.T) {
	varchar, tagType := types.T_varchar.ToType(), types.T_int64.ToType()
	enum := types.T_enum.ToType()
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	run := func(fid int32, domains []string, tags FunctionTestInput, value FunctionTestInput, want FunctionTestResult) {
		t.Helper()
		f, err := GetFunctionById(t.Context(), EncodeOverloadID(fid, 1))
		require.NoError(t, err)
		inputs := []FunctionTestInput{NewFunctionTestInput(varchar, domains, nil), value, tags}
		check := NewFunctionTestCase(proc, inputs, want, f.newOp())
		ok, info := check.RunAndFree()
		require.True(t, ok, info)
	}

	const framed = "2#3:a,b1:c"
	domains := []string{framed, framed, framed, framed}
	tags := NewFunctionTestInput(tagType, []int64{1, 1, 1, 1}, []bool{false, false, false, true})
	run(305, domains, tags, NewFunctionTestInput(enum, []types.Enum{0, 1, 2, 1}, nil),
		NewFunctionTestResult(varchar, false, []string{"", "a,b", "c", ""}, []bool{false, false, false, true}))
	run(306, domains, tags, NewFunctionTestInput(varchar, []string{"A,B", "0x2", "65537", "c"}, nil),
		NewFunctionTestResult(enum, false, []types.Enum{1, 2, 1, 0}, []bool{false, false, false, true}))
	run(307, domains, tags, NewFunctionTestInput(types.T_uint16.ToType(), []uint16{1, 2, 2, 2}, nil),
		NewFunctionTestResult(enum, false, []types.Enum{1, 2, 2, 0}, []bool{false, false, false, true}))

	// IGNORE adjusts an invalid assigned value, including numeric zero, but
	// cannot make a malformed definition or an out-of-range display valid.
	oneTag := NewFunctionTestInput(tagType, []int64{1}, nil)
	badOrdinal := NewFunctionTestInput(types.T_uint16.ToType(), []uint16{3}, nil)
	badLabel := NewFunctionTestInput(varchar, []string{"absent"}, nil)
	for _, ignore := range []bool{false, true} {
		proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", ignore)
		want := NewFunctionTestResult(enum, !ignore, []types.Enum{0}, nil)
		run(306, []string{framed}, oneTag, badLabel, want)
		run(307, []string{framed}, oneTag, badOrdinal, want)
	}
	run(306, []string{"2#1:a"}, oneTag, badLabel, NewFunctionTestResult(enum, true, nil, nil))
	run(305, []string{framed}, oneTag, NewFunctionTestInput(enum, []types.Enum{3}, nil), NewFunctionTestResult(varchar, true, nil, nil))
}

func TestTaggedEnumBatchDomains(t *testing.T) {
	proc := testutil.NewProcess(t)
	text, tag, enum := types.T_varchar.ToType(), types.T_int64.ToType(), types.T_enum.ToType()
	nulls := []bool{true, true, true}
	labels := NewFunctionTestInput(text, []string{"", "", ""}, nil)
	members := NewFunctionTestConstInput(text, []string{"1#1:x", "1#1:x", "1#1:x"}, nil)
	ordinals := NewFunctionTestInput(enum, []types.Enum{1, 1, 1}, nil)
	for _, c := range []struct {
		name   string
		fn     executeLogicOfOverload
		inputs []FunctionTestInput
		result FunctionTestResult
	}{
		{"constant NULL payload ignores invalid encoding", castTaggedEnumIndexToValue, []FunctionTestInput{
			NewFunctionTestConstInput(text, []string{"", "", ""}, nulls), ordinals,
			NewFunctionTestConstInput(tag, []int64{9, 9, 9}, nil),
		}, NewFunctionTestResult(text, false, []string{"", "", ""}, nulls)},
		{"constant NULL encoding returns NULL ordinals", EnumDisplayToIndex, []FunctionTestInput{
			members, labels, NewFunctionTestConstInput(tag, []int64{0, 0, 0}, nulls),
		}, NewFunctionTestResult(enum, false, []types.Enum{0, 0, 0}, nulls)},
		{"constant payload and changing encoding", castTaggedEnumIndexToValue, []FunctionTestInput{
			members, ordinals, NewFunctionTestInput(tag, []int64{0, 1, 9}, []bool{false, false, true}),
		}, NewFunctionTestResult(text, false, []string{"1#1:x", "x", ""}, []bool{false, false, true})},
		{"invalid encoding checked before NULL input", EnumDisplayToIndex, []FunctionTestInput{
			members, NewFunctionTestInput(text, []string{"", "", ""}, nulls),
			NewFunctionTestConstInput(tag, []int64{9, 9, 9}, nil),
		}, NewFunctionTestResult(enum, true, nil, nil)},
		{"empty legacy domain and NULL domain", EnumDisplayToIndex, []FunctionTestInput{
			NewFunctionTestInput(text, []string{"", "", "a"}, []bool{false, true, false}), labels,
			NewFunctionTestConstInput(tag, []int64{0, 0, 0}, nil),
		}, NewFunctionTestResult(enum, false, []types.Enum{0, 0, 0}, []bool{false, true, false})},
	} {
		t.Run(c.name, func(t *testing.T) {
			tc := NewFunctionTestCase(proc, c.inputs, c.result, c.fn)
			ok, info := tc.RunAndFree()
			require.True(t, ok, info)
		})
	}
	// An empty batch must not decode a malformed constant descriptor.
	tc := NewFunctionTestCase(proc, []FunctionTestInput{members, labels, NewFunctionTestConstInput(tag, []int64{9, 9, 9}, nil)},
		NewFunctionTestResult(enum, false, nil, nil), EnumDisplayToIndex)
	defer tc.Free()
	require.NoError(t, tc.result.PreExtendAndReset(0))
	require.NoError(t, tc.fn(tc.parameters, tc.result, proc, 0))
	require.Zero(t, tc.result.ResultLength())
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
			succeed, info := tcc.RunAndFree()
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
	succeed, info := tcc.RunAndFree()
	require.True(t, succeed, info)
}

func TestInsertIgnoreAdjustsMySQLSpecialTypeValues(t *testing.T) {
	ignoreProc := testutil.NewProcess(t)
	ignoreProc.SetStmtProfile(&process.StmtProfile{})
	ignoreProc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)

	run := func(name string, inputs []FunctionTestInput, expect FunctionTestResult, fn func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int) error) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			tcc := NewFunctionTestCase(ignoreProc, inputs, expect, fn)
			succeed, info := tcc.RunAndFree()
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

	require.False(t, statementIgnore(nil))
}

func TestEnumValueIndexPreservesParseEnumSemantics(t *testing.T) {
	for _, definition := range []string{
		"low,LOW,2,high,high",
		"K,K,Σ,ς,σ",
	} {
		index := buildEnumValueIndex(definition)
		require.NotNil(t, index)
		for _, input := range []string{
			"low", "LOW", "LoW", "2", "0x2", "K", "k", "Σ", "ς", "σ",
			"missing", "0", "65537", "18446744073709551615",
		} {
			want, wantTruncated, wantErr := types.ParseEnumAssignment(definition, input)
			got, gotTruncated, gotErr := index.parse(input)
			require.Equal(t, wantTruncated, gotTruncated)
			require.Equal(t, want, got, "definition=%q input=%q", definition, input)
			if wantErr == nil {
				require.NoError(t, gotErr, "definition=%q input=%q", definition, input)
			} else {
				require.EqualError(t, gotErr, wantErr.Error(), "definition=%q input=%q", definition, input)
			}
		}
	}

	require.Nil(t, buildEnumValueIndex(""))
	largeDefinition := strings.Repeat("a,", 1023) + "a"
	require.Nil(t, buildEnumValueIndexForBatch(largeDefinition, 8))
	require.Nil(t, buildEnumValueIndexForBatch("a,b,c,d,e,f,g", 1024))
	require.Nil(t, buildEnumValueIndexForBatch("a,b,c,d,e,f,g,h", enumValueIndexMinRows-1))
	require.NotNil(t, buildEnumValueIndexForBatch("a,b,c,d,e,f,g,h", enumValueIndexMinRows))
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
					index := buildEnumValueIndexForBatch(definition, batchSize)
					if index == nil {
						b.Fatal("batch should use the enum value index")
					}
					for row := 0; row < batchSize; row++ {
						if _, truncated, err := index.parse(input.value); err != nil || truncated {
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
	succeed, info := tcc.RunAndFree()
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
	succeed, info := tcc.RunAndFree()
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
	succeed, info := tcc.RunAndFree()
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
	succeed, info := tcc.RunAndFree()
	require.False(t, succeed)
	require.Contains(t, info, "max_points_in_geometry=3")
}

func TestCastJsonToArray(t *testing.T) {
	proc := testutil.NewProcess(t)
	jsonTexts := []string{`["red","blue",null]`, `[[1,2],[3,null]]`, `[127]`, `[-8388608,8388607]`, `[0,16777215]`}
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
		{
			info: "signed mediumint array accepts inclusive boundaries",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"array(mediumint)"}, []bool{false}),
				NewFunctionTestInput(types.T_json.ToType(), encoded[3:4], []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_json.ToType(), false, encoded[3:4], []bool{false}),
		},
		{
			info: "unsigned mediumint array accepts inclusive boundaries",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"array(mediumint unsigned)"}, []bool{false}),
				NewFunctionTestInput(types.T_json.ToType(), encoded[4:5], []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_json.ToType(), false, encoded[4:5], []bool{false}),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.info, func(t *testing.T) {
			tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, CastJsonToArray)
			succeed, info := tcc.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestParseFirstArrayTypeParam(t *testing.T) {
	for _, tt := range []struct {
		input string
		width int
		valid bool
	}{
		{input: " 38,18", width: 38, valid: true},
		{input: "-1,ignored", width: -1, valid: true},
		{input: "0", width: 0, valid: true},
		{input: ",10", width: -1},
		{input: "invalid,10", width: -1},
		{input: "999999999999999999999999999", width: -1},
	} {
		t.Run(tt.input, func(t *testing.T) {
			width, valid := parseFirstArrayTypeParam(tt.input)
			require.Equal(t, tt.width, width)
			require.Equal(t, tt.valid, valid)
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
	succeed, info := tcc.RunAndFree()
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
		{name: "signed mediumint upper overflow", arrayType: "array(mediumint)", jsonText: `[8388608]`},
		{name: "signed mediumint lower overflow", arrayType: "array(mediumint)", jsonText: `[-8388609]`},
		{name: "unsigned mediumint overflow", arrayType: "array(mediumint unsigned)", jsonText: `[16777216]`},
		{name: "unsigned mediumint negative", arrayType: "array(mediumint unsigned)", jsonText: `[-1]`},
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
			succeed, info := tcc.RunAndFree()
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

func TestEmptyDomainVectorConversions(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	run := func(inputs []FunctionTestInput, expected FunctionTestResult, fn func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int) error) {
		t.Helper()
		tc := NewFunctionTestCase(proc, inputs, expected, fn)
		ok, info := tc.RunAndFree()
		require.True(t, ok, info)
	}
	run([]FunctionTestInput{NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, nil), NewFunctionTestInput(types.T_varchar.ToType(), []string{"", "1", ""}, []bool{false, false, true})}, NewFunctionTestResult(types.T_enum.ToType(), false, []types.Enum{1, 1, 0}, []bool{false, false, true}), CastValueToIndex)
	run([]FunctionTestInput{NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, nil), NewFunctionTestInput(types.T_enum.ToType(), []types.Enum{0, 1, 0}, []bool{false, false, true})}, NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"", "", ""}, []bool{false, false, true}), CastIndexToValue)
	run([]FunctionTestInput{NewFunctionTestConstInput(types.T_varchar.ToType(), []string{","}, nil), NewFunctionTestInput(types.T_uint64.ToType(), []uint64{0, 1, 0}, []bool{false, false, true})}, NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"", "", ""}, []bool{false, false, true}), CastSetIndexToValue)
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	run([]FunctionTestInput{NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, nil), NewFunctionTestInput(types.T_uint64.ToType(), []uint64{1, 65537, ^uint64(0)}, nil)}, NewFunctionTestResult(types.T_enum.ToType(), false, []types.Enum{1, 0, 0}, nil), castIntegerToEnum[uint64])
	run([]FunctionTestInput{NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, nil), NewFunctionTestInput(types.T_int64.ToType(), []int64{1, -1, 65537}, nil)}, NewFunctionTestResult(types.T_enum.ToType(), false, []types.Enum{1, 0, 0}, nil), castIntegerToEnum[int64])
	run([]FunctionTestInput{NewFunctionTestConstInput(types.T_varchar.ToType(), []string{","}, nil), NewFunctionTestInput(types.T_int64.ToType(), []int64{0, 1, 3, -1}, nil)}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{0, 1, 1, 1}, nil), castIntegerToSet[int64])

}

// Measure the registered executors on a complete input vector, including
// decoding the domain and producing the result. Reuse the same input vectors.
func BenchmarkTaggedEnumBatch(b *testing.B) {
	const rows = 8192
	text, number, enum := types.T_varchar.ToType(), types.T_uint16.ToType(), types.T_enum.ToType()
	payloads, tags := make([]string, rows), make([]int64, rows)
	labels, ordinals, numbers := make([]string, rows), make([]types.Enum, rows), make([]uint16, rows)
	for i := range rows {
		payloads[i] = "a,b,c,d,e,f,g,h"
		labels[i] = "abcdefgh"[i%8 : i%8+1]
		ordinals[i], numbers[i] = types.Enum(i%8+1), uint16(i%8+1)
	}
	for _, domain := range []struct {
		name  string
		input func(types.Type, any, []bool) FunctionTestInput
	}{{"constant", NewFunctionTestConstInput}, {"varying", NewFunctionTestInput}} {
		for _, kernel := range []struct {
			name         string
			id, overload int32
			value        FunctionTestInput
			result       types.Type
		}{
			{"to_label", CAST_INDEX_TO_VALUE, 1, NewFunctionTestInput(enum, ordinals, nil), text},
			{"numeric", CAST_INDEX_VALUE_TO_INDEX, 1, NewFunctionTestInput(number, numbers, nil), enum},
			{"text", CAST_VALUE_TO_INDEX, 1, NewFunctionTestInput(text, labels, nil), enum},
			{"display", ENUM_DISPLAY_TO_INDEX, 0, NewFunctionTestInput(text, labels, nil), enum},
		} {
			b.Run(domain.name+"/"+kernel.name, func(b *testing.B) {
				fn, err := GetFunctionById(b.Context(), EncodeOverloadID(kernel.id, kernel.overload))
				require.NoError(b, err)
				c := NewFunctionTestCase(testutil.NewProcess(b), []FunctionTestInput{
					domain.input(text, payloads, nil), kernel.value, domain.input(types.T_int64.ToType(), tags, nil),
				}, NewFunctionTestResult(kernel.result, false, nil, nil), fn.newOp())
				defer c.Free()
				b.ReportAllocs()
				for b.Loop() {
					if err := c.result.PreExtendAndReset(rows); err != nil {
						b.Fatal(err)
					}
					if err := c.fn(c.parameters, c.result, c.proc, rows); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
