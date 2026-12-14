// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package external

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util/csvparser"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestJSONLineObjectProjectionUsesPhysicalFieldIndex(t *testing.T) {
	const jsonLine = `{"a":"one","b":"two","c":"three","d":"four","e":"five","f":"six"}`
	columns := []string{"a", "b", "c", "d", "e", "f"}
	values := []string{"one", "two", "three", "four", "five", "six"}

	for fieldIdx, column := range columns {
		t.Run(column, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()

			attrs := []plan.ExternAttr{{
				ColName:       column,
				ColIndex:      0,
				ColFieldIndex: int32(fieldIdx),
			}}
			cols := []*plan.ColDef{{
				Name: column,
				Typ:  plan.Type{Id: int32(types.T_varchar)},
			}}
			reader := &CsvReader{}
			line, err := reader.transJsonObject2Lines(proc.Ctx, jsonLine, attrs, cols)
			require.NoError(t, err)
			require.Len(t, line, fieldIdx+1)

			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
			defer bat.Clean(proc.Mp())

			param := &ExternalParam{
				ExParamConst: ExParamConst{
					ColumnListLen: int32(len(columns)),
					StrictSqlMode: true,
					Attrs:         attrs,
					Cols:          cols,
					Extern: &tree.ExternParam{
						ExParamConst: tree.ExParamConst{Format: tree.JSONLINE},
						ExParam:      tree.ExParam{ExternType: int32(plan.ExternType_EXTERNAL_TB)},
					},
				},
				ExParam: ExParam{Fileparam: &ExFileparam{}},
			}

			require.NoError(t, getOneRowData(proc, bat, line, 0, param))
			require.Equal(t, values[fieldIdx], string(bat.Vecs[0].GetBytesAt(0)))
		})
	}
}

func TestJSONLineNullRemainsNullWithParallelLoad(t *testing.T) {
	for _, tc := range []struct {
		name     string
		jsonData string
		line     string
	}{
		{name: "object", jsonData: tree.OBJECT, line: `{"d":null}`},
		{name: "array", jsonData: tree.ARRAY, line: `[null]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()

			attrs := []plan.ExternAttr{{ColName: "d", ColIndex: 0, ColFieldIndex: 0}}
			cols := []*plan.ColDef{{Name: "d", Typ: plan.Type{Id: int32(types.T_int32)}}}
			reader := &CsvReader{}
			line, err := reader.transJson2Lines(proc.Ctx, tc.line, attrs, cols, tc.jsonData)
			require.NoError(t, err)
			require.Equal(t, []csvparser.Field{{IsNull: true}}, line)

			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
			defer bat.Clean(proc.Mp())

			param := &ExternalParam{
				ExParamConst: ExParamConst{
					ParallelLoad:  true,
					ColumnListLen: 1,
					Attrs:         attrs,
					Cols:          cols,
					Extern: &tree.ExternParam{
						ExParamConst: tree.ExParamConst{Format: tree.JSONLINE},
						ExParam:      tree.ExParam{ExternType: int32(plan.ExternType_LOAD), JsonData: tc.jsonData},
					},
				},
				ExParam: ExParam{Fileparam: &ExFileparam{}},
			}

			require.NoError(t, getOneRowData(proc, bat, line, 0, param))
			require.True(t, bat.Vecs[0].GetNulls().Contains(0))

			t.Run("allocation failure", func(t *testing.T) {
				const poolCap = 1 << 20
				mp, err := mpool.NewMPool(t.Name(), poolCap, mpool.NoFixed)
				require.NoError(t, err)
				defer mpool.DeleteMPool(mp)
				limitedProc := testutil.NewProcessWithMPool(t, "", mp)
				defer limitedProc.Free()
				reserved, err := mp.Alloc(poolCap, true)
				require.NoError(t, err)
				defer mp.Free(reserved)
				limitedBatch := batch.NewWithSize(1)
				limitedBatch.Vecs[0] = vector.NewOffHeapVecWithType(types.T_int32.ToType())
				defer limitedBatch.Clean(mp)

				require.Error(t, getOneRowData(limitedProc, limitedBatch, line, 0, param))
				require.Zero(t, limitedBatch.Vecs[0].Length())
			})
		})
	}
}

func TestJSONLineObjectProjectionSkipsExternalFilepath(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	attrs := []plan.ExternAttr{
		{ColName: "c", ColIndex: 0, ColFieldIndex: 2},
		{ColName: catalog.ExternalFilePath, ColIndex: 1},
	}
	cols := []*plan.ColDef{
		{Name: "c", Typ: plan.Type{Id: int32(types.T_varchar)}},
		{Name: catalog.ExternalFilePath, Typ: plan.Type{Id: int32(types.T_varchar)}},
	}
	reader := &CsvReader{}
	line, err := reader.transJsonObject2Lines(proc.Ctx, `{"a":"one","b":"two","c":"three"}`, attrs, cols)
	require.NoError(t, err)
	require.Len(t, line, 3)

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())
	defer bat.Clean(proc.Mp())

	param := &ExternalParam{
		ExParamConst: ExParamConst{
			ColumnListLen: 3,
			StrictSqlMode: true,
			Attrs:         attrs,
			Cols:          cols,
			Extern: &tree.ExternParam{
				ExParamConst: tree.ExParamConst{Format: tree.JSONLINE},
				ExParam:      tree.ExParam{ExternType: int32(plan.ExternType_EXTERNAL_TB)},
			},
		},
		ExParam: ExParam{Fileparam: &ExFileparam{Filepath: "/tmp/rows.jsonl"}},
	}

	require.NoError(t, getOneRowData(proc, bat, line, 0, param))
	require.Equal(t, "three", string(bat.Vecs[0].GetBytesAt(0)))
	require.Equal(t, "/tmp/rows.jsonl", string(bat.Vecs[1].GetBytesAt(0)))
}

func TestJSONLineObjectProjectionMissingKey(t *testing.T) {
	attrs := []plan.ExternAttr{{ColName: "c", ColIndex: 0, ColFieldIndex: 2}}
	cols := []*plan.ColDef{{Name: "c", Typ: plan.Type{Id: int32(types.T_varchar)}}}

	_, err := (&CsvReader{}).transJsonObject2Lines(
		context.Background(), `{"a":"one","b":"two"}`, attrs, cols)
	require.ErrorContains(t, err, "the attr c is not in json")
}

func TestJSONLineObjectProjectionRejectsInvalidPhysicalFieldIndex(t *testing.T) {
	cols := []*plan.ColDef{{Name: "c", Typ: plan.Type{Id: int32(types.T_varchar)}}}
	for _, fieldIdx := range []int32{-1, plan2.TableColumnCountLimit} {
		attrs := []plan.ExternAttr{{ColName: "c", ColIndex: 0, ColFieldIndex: fieldIdx}}
		_, err := (&CsvReader{}).transJsonObject2Lines(
			context.Background(), `{"c":"three"}`, attrs, cols)
		require.ErrorContains(t, err, "invalid external field index")
	}
}

func TestJSONLineObjectProjectionRejectsMissingColumnDefinition(t *testing.T) {
	attrs := []plan.ExternAttr{{ColName: "c", ColIndex: 0, ColFieldIndex: 2}}
	_, err := (&CsvReader{}).transJsonObject2Lines(
		context.Background(), `{"c":"three"}`, attrs, nil)
	require.ErrorContains(t, err, "missing external column definition")
}

func TestJSONLineBinaryFields(t *testing.T) {
	attrs := []plan.ExternAttr{{ColName: "b"}}
	for _, tc := range []struct {
		name    string
		typ     types.T
		value   string
		legacy  bool
		want    string
		null    bool
		wantErr string
	}{
		{"wrapped", types.T_varbinary, `{"$binary":"AP8="}`, false, "\x00\xff", false, ""},
		{"fixed", types.T_binary, `{"$binary":"qwA="}`, false, "\xab\x00", false, ""},
		{"empty", types.T_blob, `{"$binary":""}`, false, "", false, ""},
		{"sentinel bytes", types.T_blob, `{"$binary":"XE4="}`, false, `\N`, false, ""},
		{"null", types.T_varbinary, `null`, false, "", true, ""},
		{"plain", types.T_varbinary, `"test"`, false, "test", false, ""},
		{"bare Base64", types.T_binary, `"AP8="`, false, "AP8=", false, ""},
		{"plain non-Base64", types.T_blob, `"not-base64!"`, false, "not-base64!", false, ""},
		{"untagged null marker", types.T_varbinary, `"\\N"`, false, `\N`, true, ""},
		{"extra key", types.T_blob, `{"$binary":"AP8=","x":1}`, false, "map[$binary:AP8= x:1]", false, ""},
		{"text", types.T_text, `"AP8="`, true, "AP8=", false, ""},
		{"varchar", types.T_varchar, `{"$binary":"AP8="}`, false, "map[$binary:AP8=]", false, ""},
		{"bad payload", types.T_blob, `{"$binary":"AP8=!"}`, false, "", false, "invalid base64"},
		{"bad type", types.T_binary, `{"$binary":42}`, false, "", false, "must be a string"},
		{"legacy", types.T_binary, `"AP8="`, true, "\x00\xff", false, ""},
		{"legacy null marker", types.T_binary, `"\\N"`, true, `\N`, true, ""},
		{"legacy tagged sentinel", types.T_blob, `{"$binary":"XE4="}`, true, `\N`, false, ""},
		{"legacy sentinel", types.T_varbinary, `"XE4="`, true, `\N`, false, ""},
		{"legacy wrapper", types.T_blob, `{"$binary":"qwA="}`, true, "\xab\x00", false, ""},
		{"legacy empty", types.T_blob, `""`, true, "", false, ""},
		{"legacy null", types.T_blob, `null`, true, "", true, ""},
		{"legacy invalid", types.T_blob, `"!!"`, true, "", false, "invalid base64"},
		{"legacy non-string", types.T_blob, `123`, true, "", false, "must be a string"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cols := []*plan.ColDef{{Name: "b", Typ: plan.Type{Id: int32(tc.typ)}}}
			reader := &CsvReader{}
			if tc.legacy {
				reader.param = &ExternalParam{ExParamConst: ExParamConst{Extern: &tree.ExternParam{
					ExParam: tree.ExParam{JsonBinary: plan2.JSONBinaryLegacyBase64},
				}}}
			}
			for _, shape := range []string{tree.OBJECT, tree.ARRAY} {
				line := `{"b":` + tc.value + `}`
				if shape == tree.ARRAY {
					line = "[" + tc.value + "]"
				}
				fields, err := reader.transJson2Lines(t.Context(), line, attrs, cols, shape)
				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr, shape)
					require.Nil(t, fields)
					continue
				}
				require.NoError(t, err, shape)
				require.Equal(t, []csvparser.Field{{Val: tc.want, IsNull: tc.null}}, fields, shape)
			}
		})
	}
}
