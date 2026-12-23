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

package external

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util/csvparser"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

type csvWidthWarningSink struct {
	codes    []uint16
	messages []string
}

func (s *csvWidthWarningSink) AppendWarningDiagnostic(code uint16, message string) {
	s.codes = append(s.codes, code)
	s.messages = append(s.messages, message)
}

func TestCSVZeroWidthWarningAcrossBatches(t *testing.T) {
	proc := testutil.NewProcess(t)
	warnings := &csvWidthWarningSink{}
	proc.WarningSink = warnings
	param := &ExternalParam{ExParamConst: ExParamConst{
		Ctx:           proc.Ctx,
		ColumnListLen: 1,
		Cols:          []*plan.ColDef{{Name: "v", Typ: plan.Type{Id: int32(types.T_varchar)}}},
		Attrs:         []plan.ExternAttr{{ColName: "v"}},
		maxBatchSize:  1 << 20,
		Extern: &tree.ExternParam{
			ExParamConst: tree.ExParamConst{Format: tree.CSV, Tail: &tree.TailParameter{}},
			ExParam:      tree.ExParam{ExternType: int32(plan.ExternType_LOAD)},
		},
	}}
	input := strings.Repeat("\"\"\n", OneBatchMaxRow) + "abc\n"
	source := io.NopCloser(strings.NewReader(input))
	reader := &CsvReader{param: param, reader: source}
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	parser, err := newCSVLoadParser(param.Extern, source)
	require.NoError(t, err)
	reader.plh = &ParseLineHandler{csvReader: parser}

	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.New(types.T_varchar, 0, 0), proc.Mp())
	t.Cleanup(func() { bat.Clean(proc.Mp()) })

	finished, err := reader.ReadBatch(proc.Ctx, bat, proc, nil)
	require.NoError(t, err)
	require.False(t, finished)
	require.Equal(t, OneBatchMaxRow, bat.RowCount())
	require.Empty(t, warnings.codes)

	bat.CleanOnlyData()
	finished, err = reader.ReadBatch(proc.Ctx, bat, proc, nil)
	require.NoError(t, err)
	require.True(t, finished)
	require.Equal(t, 1, bat.RowCount())
	require.False(t, bat.Vecs[0].IsNull(0))
	require.Empty(t, bat.Vecs[0].GetStringAt(0))
	require.Equal(t, []uint16{moerr.WARN_DATA_TRUNCATED}, warnings.codes)
	require.Equal(t, []string{"Data truncated for column 'v'"}, warnings.messages)
}

// In strict SQL mode (non-LOCAL load), getColData must reject over-width
// CHAR/VARCHAR values for both parallel and non-parallel LOAD; LOCAL or
// non-strict loads keep the lenient truncate/accept behavior.
func Test_getColData_StringWidthStrict(t *testing.T) {
	cases := []struct {
		name          string
		oid           types.T
		width         int32
		val           string
		strictSqlMode bool
		local         bool
		parallel      bool
		wantErr       bool
	}{
		{"varchar over-width strict serial", types.T_varchar, 3, "abcd", true, false, false, true},
		{"varchar over-width strict parallel", types.T_varchar, 3, "abcd", true, false, true, true},
		{"char over-width strict serial", types.T_char, 3, "abcd", true, false, false, true},
		{"char over-width strict parallel", types.T_char, 3, "abcd", true, false, true, true},
		{"varchar fits strict serial", types.T_varchar, 3, "abc", true, false, false, false},
		{"varchar fits strict parallel", types.T_varchar, 3, "abc", true, false, true, false},
		{"varchar over-width non-strict", types.T_varchar, 3, "abcd", false, false, false, false},
		{"varchar over-width local", types.T_varchar, 3, "abcd", true, true, false, false},
		{"varchar multibyte over-width strict", types.T_varchar, 2, "你好世", true, false, false, true},
		{"varchar multibyte fits strict", types.T_varchar, 2, "你好", true, false, false, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			colType := plan.Type{Id: int32(tc.oid), Width: tc.width}

			bat := batch.NewWithSize(1)
			vecType := types.New(tc.oid, tc.width, 0)
			if tc.parallel {
				vecType = types.New(types.T_varchar, 0, 0)
			}
			bat.Vecs[0] = vector.NewVec(vecType, proc.Mp())
			t.Cleanup(func() { bat.Clean(proc.Mp()) })

			param := &ExternalParam{
				ExParamConst: ExParamConst{
					Ctx:           context.Background(),
					ParallelLoad:  tc.parallel,
					StrictSqlMode: tc.strictSqlMode,
					Extern: &tree.ExternParam{
						ExParamConst: tree.ExParamConst{
							Format: tree.CSV,
						},
						ExParam: tree.ExParam{
							ExternType: int32(plan.ExternType_LOAD),
							Local:      tc.local,
						},
					},
					Cols: []*plan.ColDef{{Name: "a", Typ: colType}},
				},
			}

			line := []csvparser.Field{{Val: tc.val}}
			attr := plan.ExternAttr{ColName: "a", ColIndex: 0, ColFieldIndex: 0}

			err := getColData(bat, line, 0, param, proc.GetMPool(), attr, proc)
			if tc.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), "Data too long for column 'a'")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestColumnLoaderZeroWidthCSVLoad(t *testing.T) {
	cases := []struct {
		name       string
		format     string
		externType plan.ExternType
		width      int32
		strict     bool
		local      bool
		staged     bool
		wantError  bool
		wantWarn   bool
	}{
		{name: "strict-server", format: tree.CSV, externType: plan.ExternType_LOAD, strict: true, wantError: true},
		{name: "strict-server-staged", format: tree.CSV, externType: plan.ExternType_LOAD, strict: true, staged: true, wantError: true},
		{name: "non-strict-server", format: tree.CSV, externType: plan.ExternType_LOAD, wantWarn: true},
		{name: "non-strict-server-staged", format: tree.CSV, externType: plan.ExternType_LOAD, staged: true, wantWarn: true},
		{name: "strict-local", format: tree.CSV, externType: plan.ExternType_LOAD, strict: true, local: true, wantWarn: true},
		{name: "non-strict-local", format: tree.CSV, externType: plan.ExternType_LOAD, local: true, wantWarn: true},
		{name: "positive-width-staged", format: tree.CSV, externType: plan.ExternType_LOAD, width: 1, strict: true, staged: true},
		{name: "negative-width", format: tree.CSV, externType: plan.ExternType_LOAD, width: -1, local: true},
		{name: "external-table", format: tree.CSV, externType: plan.ExternType_EXTERNAL_TB, strict: true},
		{name: "jsonline", format: tree.JSONLINE, externType: plan.ExternType_LOAD},
	}
	for _, oid := range []types.T{types.T_char, types.T_varchar} {
		for _, tc := range cases {
			t.Run(oid.String()+"/"+tc.name, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				sink := &timeAssignmentWarningSink{}
				proc.WarningSink = sink

				vecType := types.New(oid, tc.width, 0)
				if tc.staged {
					vecType = types.New(types.T_varchar, 0, 0)
				}
				bat := batch.NewWithSize(1)
				vec := vector.NewVec(vecType, proc.Mp())
				bat.Vecs[0] = vec
				t.Cleanup(func() { bat.Clean(proc.Mp()) })

				param := &ExternalParam{
					ExParamConst: ExParamConst{
						Ctx:           proc.Ctx,
						ParallelLoad:  tc.staged,
						StrictSqlMode: tc.strict,
						Extern: &tree.ExternParam{
							ExParamConst: tree.ExParamConst{
								Format: tc.format,
							},
							ExParam: tree.ExParam{
								ExternType: int32(tc.externType),
								Local:      tc.local,
								NullMap:    map[string][]string{"v": {"nullify"}},
							},
						},
						Cols:  []*plan.ColDef{{Name: "v", Typ: plan.Type{Id: int32(oid), Width: tc.width}}},
						Attrs: []plan.ExternAttr{{ColName: "v"}},
					},
				}
				loader := param.columnLoaders(bat, proc)[0]
				for i, field := range []csvparser.Field{{}, {IsNull: true}, {Val: "nullify"}} {
					require.NoError(t, loader.load(vec, []csvparser.Field{field}, i, param, proc, proc.Mp()))
				}
				require.Equal(t, 3, vec.Length())
				require.Empty(t, vec.GetStringAt(0))
				require.False(t, vec.IsNull(0))
				require.True(t, vec.IsNull(1))
				require.True(t, vec.IsNull(2))
				require.Empty(t, sink.codes)

				for i, input := range []string{"é", " "} {
					row := 3 + i
					err := loader.load(vec, []csvparser.Field{{Val: input}}, row, param, proc, proc.Mp())
					if tc.wantError {
						require.ErrorContains(t, err, "Data too long for column 'v'")
						require.Equal(t, 3, vec.Length())
						require.Empty(t, sink.codes)
						continue
					}
					require.NoError(t, err)
					require.Equal(t, row+1, vec.Length())
					require.False(t, vec.IsNull(uint64(row)))
					if tc.wantWarn {
						require.Empty(t, vec.GetStringAt(row))
						require.Len(t, sink.codes, i+1)
						require.Equal(t, moerr.WARN_DATA_TRUNCATED, sink.codes[i])
					} else {
						require.Equal(t, input, vec.GetStringAt(row))
						require.Empty(t, sink.codes)
					}
				}
			})
		}
	}
}
