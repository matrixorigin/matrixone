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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func encodeCatalogTypeMetadata(t *testing.T, column types.Type) string {
	t.Helper()
	encoded, err := column.Marshal()
	require.NoError(t, err)
	return string(encoded)
}

func TestInternalColumnMetadataEnumSetOverloadsResolve(t *testing.T) {
	for _, name := range []string{
		"internal_char_length",
		"internal_char_size",
		"internal_numeric_precision",
		"internal_numeric_scale",
	} {
		t.Run(name, func(t *testing.T) {
			declared := []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()}
			resolved, err := GetFunctionByName(context.Background(), name, declared)
			require.NoError(t, err, "two-argument label-aware metadata overload must resolve")
			require.Equal(t, types.T_int64.ToType(), resolved.retType)

			historical, err := GetFunctionByName(context.Background(), name, declared[:1])
			require.NoError(t, err, "historical one-argument overload must keep resolving")
			require.Equal(t, int32(0), historical.overloadId)
		})
	}
}

type internalMetadataRow struct {
	name      string
	column    types.Type
	labels    string
	nullLabel bool
	want      int64
	missing   bool
}

func runInternalMetadataOverload(t *testing.T, fid int32, rows []internalMetadataRow) {
	t.Helper()
	op := allSupportedFunctions[fid].Overloads[len(allSupportedFunctions[fid].Overloads)-1].newOp()
	proc := testutil.NewProcess(t)
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			inputs := []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{encodeCatalogTypeMetadata(t, tc.column)}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{tc.labels}, []bool{tc.nullLabel}),
			}
			result := NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{tc.want}, []bool{tc.missing})
			testCase := NewFunctionTestCase(proc, inputs, result, fEvalFn(op))
			ok, info := testCase.RunAndFree()
			require.True(t, ok, tc.name+": "+info)
		})
	}
}

func runInternalMetadataSingleArg(t *testing.T, fid int32, rows []internalMetadataRow) {
	t.Helper()
	op := allSupportedFunctions[fid].Overloads[0].newOp()
	proc := testutil.NewProcess(t)
	for _, tc := range rows {
		t.Run("historical/"+tc.name, func(t *testing.T) {
			inputs := []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{encodeCatalogTypeMetadata(t, tc.column)}, []bool{false}),
			}
			result := NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{tc.want}, []bool{tc.missing})
			testCase := NewFunctionTestCase(proc, inputs, result, fEvalFn(op))
			ok, info := testCase.RunAndFree()
			require.True(t, ok, tc.name+": "+info)
		})
	}
}

func encodeFramedEnumColumn(t *testing.T, members []string) (types.Type, string) {
	t.Helper()
	payload, encoding, err := types.EncodeEnumMembers(members)
	require.NoError(t, err)
	col := types.T_enum.ToType()
	col.SetEnumEncoding(encoding)
	return col, payload
}

func TestInternalCharLengthDeclaredEnumSetLabels(t *testing.T) {
	enumColumn := types.T_enum.ToType()
	setColumn := types.T_uint64.ToType()
	framedOrdinaryCol, framedOrdinaryLabels := encodeFramedEnumColumn(t, []string{"a", "bb"})
	framedCommaCol, framedCommaLabels := encodeFramedEnumColumn(t, []string{"a,b", "c"})
	framedMultibyteCol, framedMultibyteLabels := encodeFramedEnumColumn(t, []string{"中", "长长"})
	framedEmptyMemberCol, framedEmptyMemberLabels := encodeFramedEnumColumn(t, []string{"a", ""})
	framedOnlyEmptyCol, framedOnlyEmptyLabels := encodeFramedEnumColumn(t, []string{""})

	runInternalMetadataOverload(t, INTERNAL_CHAR_LENGTH, []internalMetadataRow{
		{name: "enum longest member", column: enumColumn, labels: "a,bb", want: 2},
		{name: "enum longest member first", column: enumColumn, labels: "bb,a", want: 2},
		{name: "enum single character members", column: enumColumn, labels: "z,a", want: 1},
		{name: "enum multibyte members", column: enumColumn, labels: "中,长长", want: 2},
		{name: "enum empty member", column: enumColumn, labels: "a,", want: 1},
		{name: "enum empty domain is declared zero length", column: enumColumn, labels: "", want: 0},
		{name: "enum null labels stay null", column: enumColumn, nullLabel: true, want: 0, missing: true},
		{name: "framed enum ordinary members", column: framedOrdinaryCol, labels: framedOrdinaryLabels, want: 2},
		{name: "framed enum members containing comma", column: framedCommaCol, labels: framedCommaLabels, want: 3},
		{name: "framed enum multibyte members", column: framedMultibyteCol, labels: framedMultibyteLabels, want: 2},
		{name: "framed enum empty member", column: framedEmptyMemberCol, labels: framedEmptyMemberLabels, want: 1},
		{name: "framed enum single empty member", column: framedOnlyEmptyCol, labels: framedOnlyEmptyLabels, want: 0},
		{name: "set all members with commas", column: setColumn, labels: "a,bb", want: 4},
		{name: "set two single-character members", column: setColumn, labels: "z,a", want: 3},
		{name: "set multibyte members", column: setColumn, labels: "中,长长", want: 4},
		{name: "set single member", column: setColumn, labels: "a", want: 1},
		{name: "set empty member encoding", column: setColumn, labels: ",", want: 0},
		{name: "set empty plus member", column: setColumn, labels: ",a", want: 2},
		{name: "set without declared labels", column: setColumn, want: 0, missing: true},
		{name: "unsigned integer keeps null length", column: setColumn, labels: "", want: 0, missing: true},
		{name: "varchar keeps declared width", column: types.New(types.T_varchar, 32, 0), labels: "", want: 32},
		{name: "varchar ignores null labels", column: types.New(types.T_varchar, 32, 0), nullLabel: true, want: 32},
		{name: "geometry srid labels stay null", column: types.T_geometry.ToType(), labels: "SRID=0", want: 0, missing: true},
		{name: "json array labels stay null", column: types.T_json.ToType(), labels: "array(int)", want: 0, missing: true},
	})

	// Malformed framed ENUM payload must fail closed rather than misreport length.
	t.Run("malformed framed enum returns error", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		op := allSupportedFunctions[INTERNAL_CHAR_LENGTH].Overloads[1].newOp()
		badCol := types.T_enum.ToType()
		badCol.SetEnumEncoding(types.EnumEncodingFramed)
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{encodeCatalogTypeMetadata(t, badCol)}, []bool{false}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,bb"}, []bool{false}),
		}
		result := NewFunctionTestResult(types.T_int64.ToType(), true, []int64{0}, []bool{false})
		testCase := NewFunctionTestCase(proc, inputs, result, fEvalFn(op))
		ok, info := testCase.RunAndFree()
		require.True(t, ok, info)
	})

	runInternalMetadataSingleArg(t, INTERNAL_CHAR_LENGTH, []internalMetadataRow{
		{name: "enum", column: enumColumn, labels: "a,bb", want: 0, missing: true},
		{name: "set", column: setColumn, labels: "a,bb", want: 0, missing: true},
		{name: "unsigned integer", column: setColumn, want: 0, missing: true},
		{name: "varchar", column: types.New(types.T_varchar, 32, 0), want: 32},
	})
}

func TestInternalCharSizeDeclaredEnumSetLabels(t *testing.T) {
	enumColumn := types.T_enum.ToType()
	setColumn := types.T_uint64.ToType()
	framedOrdinaryCol, framedOrdinaryLabels := encodeFramedEnumColumn(t, []string{"a", "bb"})
	framedCommaCol, framedCommaLabels := encodeFramedEnumColumn(t, []string{"a,b", "c"})
	framedMultibyteCol, framedMultibyteLabels := encodeFramedEnumColumn(t, []string{"中", "长长"})

	runInternalMetadataOverload(t, INTERNAL_CHAR_SIZE, []internalMetadataRow{
		{name: "enum octet length", column: enumColumn, labels: "a,bb", want: 8},
		{name: "enum octet length single character", column: enumColumn, labels: "z,a", want: 4},
		{name: "enum octet length multibyte", column: enumColumn, labels: "中,长长", want: 8},
		{name: "enum empty domain declares zero octet length", column: enumColumn, labels: "", want: 0},
		{name: "enum null labels stay null", column: enumColumn, nullLabel: true, want: 0, missing: true},
		{name: "framed enum ordinary octet length", column: framedOrdinaryCol, labels: framedOrdinaryLabels, want: 8},
		{name: "framed enum comma octet length", column: framedCommaCol, labels: framedCommaLabels, want: 12},
		{name: "framed enum multibyte octet length", column: framedMultibyteCol, labels: framedMultibyteLabels, want: 8},
		{name: "set octet length", column: setColumn, labels: "a,bb", want: 16},
		{name: "set octet length two members", column: setColumn, labels: "z,a", want: 12},
		{name: "set octet length multibyte", column: setColumn, labels: "中,长长", want: 16},
		{name: "set without declared labels", column: setColumn, want: 0, missing: true},
		{name: "unsigned integer keeps null size", column: setColumn, labels: "", want: 0, missing: true},
		{name: "varchar keeps charset-scaled size", column: types.New(types.T_varchar, 32, 0), labels: "", want: 128},
		{name: "varbinary keeps octet width", column: types.New(types.T_varbinary, 16, 0), labels: "", want: 16},
		{name: "geometry srid labels stay null", column: types.T_geometry.ToType(), labels: "SRID=0", want: 0, missing: true},
	})

	runInternalMetadataSingleArg(t, INTERNAL_CHAR_SIZE, []internalMetadataRow{
		{name: "enum", column: enumColumn, labels: "a,bb", want: 0, missing: true},
		{name: "set", column: setColumn, labels: "a,bb", want: 0, missing: true},
		{name: "unsigned integer", column: setColumn, want: 0, missing: true},
		{name: "varchar", column: types.New(types.T_varchar, 32, 0), want: 128},
	})
}

func TestInternalNumericMetadataDeclaredEnumSetLabels(t *testing.T) {
	enumColumn := types.T_enum.ToType()
	setColumn := types.T_uint64.ToType()
	decimal := types.New(types.T_decimal64, 20, 6)
	framedOrdinaryCol, framedOrdinaryLabels := encodeFramedEnumColumn(t, []string{"a", "bb"})

	runInternalMetadataOverload(t, INTERNAL_NUMERIC_PRECISION, []internalMetadataRow{
		{name: "set is not numeric metadata", column: setColumn, labels: "a,bb", want: 0, missing: true},
		{name: "enum stays null", column: enumColumn, labels: "a,bb", want: 0, missing: true},
		{name: "framed enum stays null", column: framedOrdinaryCol, labels: framedOrdinaryLabels, want: 0, missing: true},
		{name: "enum empty domain stays null", column: enumColumn, labels: "", want: 0, missing: true},
		{name: "decimal keeps declared precision", column: decimal, labels: "", want: 20},
	})

	runInternalMetadataOverload(t, INTERNAL_NUMERIC_SCALE, []internalMetadataRow{
		{name: "set is not numeric metadata", column: setColumn, labels: "a,bb", want: 0, missing: true},
		{name: "enum stays null", column: enumColumn, labels: "a,bb", want: 0, missing: true},
		{name: "framed enum stays null", column: framedOrdinaryCol, labels: framedOrdinaryLabels, want: 0, missing: true},
		{name: "enum empty domain stays null", column: enumColumn, labels: "", want: 0, missing: true},
		{name: "decimal keeps declared scale", column: decimal, labels: "", want: 6},
	})
}
