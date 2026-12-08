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
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util/csvparser"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
)

func TestEnumExternalDomain(t *testing.T) {
	proc := testutil.NewProcess(t)
	typ := plan.Type{Id: int32(types.T_enum), Enumvalues: "4#3:a,b0:3: c 1:d", EnumEncoding: 1}
	// Exact byte lengths include both spaces around the third member.
	col := &plan.ColDef{Name: "e", Typ: typ, Default: &plan.Default{NullAbility: true}}
	param := &ExternalParam{ExParamConst: ExParamConst{Ctx: context.Background(), Cols: []*plan.ColDef{col}, Extern: &tree.ExternParam{}}}
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_enum.ToType())
	t.Cleanup(func() { bat.Clean(proc.Mp()) })
	for _, value := range []string{"a,b", "", " c ", "d"} {
		require.True(t, isLegalLine(param.Extern, param.Cols, []csvparser.Field{{Val: value}}), value)
		require.NoError(t, getColData(bat, []csvparser.Field{{Val: value}}, 0, param, proc.Mp(), plan.ExternAttr{ColIndex: 0, ColName: "e", ColFieldIndex: 0}, proc))
	}
	require.Equal(t, []types.Enum{1, 2, 3, 4}, vector.MustFixedColWithTypeCheck[types.Enum](bat.Vecs[0]))
	// Hive's fill owner decodes once and repeats the resulting ordinal.
	hive := vector.NewVec(types.T_enum.ToType())
	defer hive.Free(proc.Mp())
	require.NoError(t, fillConstantVector(hive, "a,b", col, 7, proc, "e=a,b/part.parquet"))
	require.True(t, hive.IsConst())
	require.Equal(t, types.Enum(1), vector.GetFixedAtNoTypeCheck[types.Enum](hive, 0))
	bad := *col
	bad.Typ.EnumEncoding = 257
	require.Error(t, validatePartitionValue("a,b", "e", tree.HivePartColType{Id: typ.Id, Enumvalues: typ.Enumvalues, EnumEncoding: 257}, proc, "bad"))
	_, err := decodeExternalEnumMembers([]*plan.ColDef{&bad})
	require.Error(t, err)
	require.False(t, isLegalLine(param.Extern, []*plan.ColDef{&bad}, []csvparser.Field{{Val: "a,b"}}))
	op := &External{Es: param}
	op.Reset(proc, false, nil)
	require.Nil(t, param.enumMembers)
	require.NoError(t, param.initEnumMembers())
	require.NotNil(t, param.enumMembers)
	op.Free(proc, true, nil)
	require.Nil(t, param.enumMembers)
}

func TestEnumCSVNumericFallback(t *testing.T) {
	members := types.EnumMembers{"0x2", "b", "c", "d", "e", "f", "g", "h", "i", "j"}
	col := &plan.ColDef{Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: strings.Join(members, ",")}}
	for _, tc := range []struct {
		collation uint32
		input     string
		ordinal   types.Enum
		valid     bool
	}{
		{types.EnumCollationUTF8Bin, "010 ", 10, true},
		{types.EnumCollationGeneralCI, "0X2 ", 1, true},
		{types.EnumCollationUTF8Bin, "08", 8, true},
		{types.EnumCollationGeneralCI, "0", 0, true},
		{types.EnumCollationLegacy, "010", 10, true},
		{types.EnumCollationLegacy, "010 ", 10, true},
		{types.EnumCollationLegacy, "0x2", 1, true},
		{types.EnumCollationLegacy, "0x1", 0, false},
		{types.EnumCollationLegacy, "+1", 1, true},
		{types.EnumCollationLegacy, "0", 0, true},
	} {
		col.Typ.EnumCollation = tc.collation
		fields := []csvparser.Field{{Val: tc.input}}
		require.Equal(t, tc.valid, isLegalLine(&tree.ExternParam{}, []*plan.ColDef{col}, fields), "line boundary: %+v", tc)
		ordinal, err := parseExternalEnum(members, tc.input, tc.collation, false)
		require.Equal(t, tc.valid, err == nil, "%+v: %v", tc, err)
		require.Equal(t, tc.ordinal, ordinal, "%+v", tc)
	}
}

func TestEnumCSVStoredOrdinals(t *testing.T) {
	proc := testutil.NewProcess(t)
	col := &plan.ColDef{Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "3#1:20:1:A", EnumEncoding: 1, EnumCollation: types.EnumCollationUTF8Bin}}
	param := &ExternalParam{ExParamConst: ExParamConst{Ctx: t.Context(), Cols: []*plan.ColDef{col}, Extern: &tree.ExternParam{ExParamConst: tree.ExParamConst{EnumAsOrdinal: true}}}}
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_enum.ToType())
	t.Cleanup(func() { bat.Clean(proc.Mp()) })
	for _, tc := range []struct {
		input string
		want  types.Enum
		valid bool
	}{
		{"0", 0, true}, {"1", 1, true}, {"2", 2, true}, {"3", 3, true},
		{"4", 0, false}, {"65536", 0, false}, {"", 0, false}, {" 1", 0, false}, {"-1", 0, false},
	} {
		t.Run(tc.input, func(t *testing.T) {
			fields := []csvparser.Field{{Val: tc.input}}
			require.Equal(t, tc.valid, isLegalLine(param.Extern, param.Cols, fields))
			err := getColData(bat, fields, 0, param, proc.Mp(), plan.ExternAttr{ColIndex: 0, ColName: "e", ColFieldIndex: 0}, proc)
			if tc.valid {
				require.NoError(t, err)
				values := vector.MustFixedColWithTypeCheck[types.Enum](bat.Vecs[0])
				require.Equal(t, tc.want, values[len(values)-1])
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestSetCSVLocalText(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		t.Run(map[bool]string{false: "serial", true: "parallel"}[parallel], func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			col := &plan.ColDef{Name: "s", Typ: plan.Type{Id: int32(types.T_uint64), Enumvalues: "a,A,0", EnumCollation: types.EnumCollationUTF8Bin}}
			ext := &tree.ExternParam{
				ExParamConst: tree.ExParamConst{Format: tree.CSV},
				ExParam:      tree.ExParam{ExternType: int32(plan.ExternType_LOAD), Local: true},
			}
			param := &ExternalParam{ExParamConst: ExParamConst{Ctx: t.Context(), Cols: []*plan.ColDef{col}, Extern: ext, ParallelLoad: parallel}}
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(makeType(&col.Typ, parallel))
			defer bat.Clean(proc.Mp())
			attr := plan.ExternAttr{ColIndex: 0, ColName: "s", ColFieldIndex: 0}
			for _, tc := range []struct {
				input string
				want  uint64
			}{
				{"A", 2}, {"a", 1}, {"0", 4}, {"", 0}, {"a ", 1},
			} {
				require.True(t, isLegalLine(ext, param.Cols, []csvparser.Field{{Val: tc.input}}), "%q", tc.input)
				require.NoError(t, getColData(bat, []csvparser.Field{{Val: tc.input}}, 0, param, proc.Mp(), attr, proc), "%q", tc.input)
				idx := bat.Vecs[0].Length() - 1
				if parallel {
					require.Equal(t, tc.input, string(bat.Vecs[0].GetBytesAt(idx)), "%q", tc.input)
				} else {
					require.Equal(t, tc.want, vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[0])[idx], "%q", tc.input)
				}
			}
			require.NoError(t, getColData(bat, []csvparser.Field{{IsNull: true}}, 0, param, proc.Mp(), attr, proc))
			require.True(t, bat.Vecs[0].IsNull(uint64(bat.Vecs[0].Length()-1)))
			if !parallel {
				require.False(t, isLegalLine(ext, param.Cols, []csvparser.Field{{Val: " a"}}))
				require.Error(t, getColData(bat, []csvparser.Field{{Val: " a"}}, 0, param, proc.Mp(), attr, proc))
			}
		})
	}
	t.Run("released and empty domains", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		for _, tc := range []struct {
			definition string
			collation  uint32
			input      string
			want       uint64
		}{
			{"a,b", types.EnumCollationLegacy, "A", 1},
			{"a, a", types.EnumCollationLegacy, " a", 2},
			{"", types.EnumCollationUTF8Bin, "", 0},
			{"", types.EnumCollationUTF8Bin, "1", 1},
		} {
			func() {
				col := &plan.ColDef{Name: "s", Typ: plan.Type{Id: int32(types.T_uint64), Enumvalues: tc.definition, EnumCollation: tc.collation}}
				ext := &tree.ExternParam{ExParamConst: tree.ExParamConst{Format: tree.CSV}, ExParam: tree.ExParam{ExternType: int32(plan.ExternType_LOAD), Local: true}}
				param := &ExternalParam{ExParamConst: ExParamConst{Ctx: t.Context(), Cols: []*plan.ColDef{col}, Extern: ext}}
				bat := batch.NewWithSize(1)
				bat.Vecs[0] = vector.NewVec(types.T_uint64.ToType())
				defer bat.Clean(proc.Mp())
				err := getColData(bat, []csvparser.Field{{Val: tc.input}}, 0, param, proc.Mp(), plan.ExternAttr{ColIndex: 0, ColName: "s", ColFieldIndex: 0}, proc)
				require.NoError(t, err)
				require.Equal(t, tc.want, vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[0])[0])
			}()
		}
	})
}

func TestSetCSVStoredBitmaps(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		t.Run(map[bool]string{false: "serial", true: "parallel"}[parallel], func(t *testing.T) {
			proc := testutil.NewProcess(t)
			col := &plan.ColDef{Name: "s", Typ: plan.Type{Id: int32(types.T_uint64), Enumvalues: "2,1", EnumCollation: types.EnumCollationUTF8Bin}}
			ext := &tree.ExternParam{
				ExParamConst: tree.ExParamConst{SetAsBitmap: true},
				ExParam:      tree.ExParam{ExternType: int32(plan.ExternType_LOAD), Local: true},
			}
			param := &ExternalParam{ExParamConst: ExParamConst{Ctx: t.Context(), Cols: []*plan.ColDef{col}, Extern: ext, ParallelLoad: parallel, LoadEmptyNumericAsZero: true}}
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_uint64.ToType())
			t.Cleanup(func() { bat.Clean(proc.Mp()) })
			attr := plan.ExternAttr{ColIndex: 0, ColName: "s", ColFieldIndex: 0}
			for _, tc := range []struct {
				input string
				want  uint64
				valid bool
			}{
				{"0", 0, true}, {"1", 1, true}, {"2", 2, true}, {"3", 3, true},
				{"4", 0, false}, {"", 0, false}, {" 1", 0, false}, {"1x", 0, false}, {"-1", 0, false},
			} {
				fields := []csvparser.Field{{Val: tc.input}}
				require.Equal(t, tc.valid, isLegalLine(ext, param.Cols, fields), "%q", tc.input)
				err := getColData(bat, fields, 0, param, proc.Mp(), attr, proc)
				if tc.valid {
					require.NoError(t, err)
					values := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[0])
					require.Equal(t, tc.want, values[len(values)-1], "%q", tc.input)
				} else {
					require.Error(t, err, "%q", tc.input)
				}
			}
			require.NoError(t, getColData(bat, []csvparser.Field{{IsNull: true}}, 0, param, proc.Mp(), attr, proc))
			require.True(t, bat.Vecs[0].IsNull(uint64(bat.Vecs[0].Length()-1)))
		})
	}
	typ := &plan.Type{Id: int32(types.T_uint64), Enumvalues: "2,1", EnumCollation: types.EnumCollationUTF8Bin}
	ordinary, err := parseExternalSet(typ, "1", false)
	require.NoError(t, err)
	require.Equal(t, uint64(2), ordinary, "ordinary CSV resolves member labels")
	typ.Enumvalues = ""
	bits, err := parseExternalSet(typ, "1", true)
	require.NoError(t, err)
	require.Equal(t, uint64(1), bits, "the empty SET member is distinct from bitmap zero")
	labels := make([]string, 64)
	for i := range labels {
		labels[i] = fmt.Sprintf("member%d", i)
	}
	typ.Enumvalues = strings.Join(labels, ",")
	bits, err = parseExternalSet(typ, "18446744073709551615", true)
	require.NoError(t, err)
	require.Equal(t, ^uint64(0), bits)
}

func TestSetCSVEmptyField(t *testing.T) {
	for _, tc := range []struct {
		name      string
		collation uint32
		local     bool
		parallel  bool
		bitmap    bool
		field     csvparser.Field
		wantNull  bool
		wantErr   bool
		zeroFill  bool
	}{
		{name: "released strict serial quoted empty", collation: types.EnumCollationLegacy, field: csvparser.Field{HasStringQuote: true}, wantNull: true},
		{name: "released strict serial unquoted empty", collation: types.EnumCollationLegacy, wantNull: true},
		{name: "released strict local empty", collation: types.EnumCollationLegacy, local: true, wantNull: true},
		{name: "released parallel empty", collation: types.EnumCollationLegacy, parallel: true},
		{name: "released zero-fill empty", collation: types.EnumCollationLegacy, zeroFill: true},
		{name: "new strict serial empty", collation: types.EnumCollationUTF8Bin, field: csvparser.Field{HasStringQuote: true}},
		{name: "new local empty", collation: types.EnumCollationUTF8Bin, local: true},
		{name: "checkpoint empty bitmap is invalid", collation: types.EnumCollationLegacy, local: true, bitmap: true, wantErr: true},
		{name: "explicit NULL", collation: types.EnumCollationLegacy, field: csvparser.Field{IsNull: true}, wantNull: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			col := &plan.ColDef{Name: "s", Typ: plan.Type{Id: int32(types.T_uint64), Enumvalues: "a", EnumCollation: tc.collation}}
			ext := &tree.ExternParam{
				ExParamConst: tree.ExParamConst{Format: tree.CSV, SetAsBitmap: tc.bitmap},
				ExParam:      tree.ExParam{ExternType: int32(plan.ExternType_LOAD), Local: tc.local},
			}
			param := &ExternalParam{ExParamConst: ExParamConst{Ctx: t.Context(), Cols: []*plan.ColDef{col}, Extern: ext, ParallelLoad: tc.parallel, StrictSqlMode: true, LoadEmptyNumericAsZero: tc.zeroFill}}
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(makeType(&col.Typ, tc.parallel))
			defer bat.Clean(proc.Mp())
			err := getColData(bat, []csvparser.Field{tc.field}, 0, param, proc.Mp(), plan.ExternAttr{ColIndex: 0, ColName: "s", ColFieldIndex: 0}, proc)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantNull, bat.Vecs[0].IsNull(0))
			if !tc.wantNull && !tc.parallel {
				require.Equal(t, uint64(0), vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[0])[0])
			}
		})
	}
}

func TestEnumParquetDomain(t *testing.T) {
	for _, numeric := range []bool{false, true} {
		t.Run(map[bool]string{false: "labels", true: "ordinals"}[numeric], func(t *testing.T) {
			proc := testutil.NewProcess(t)
			st := parquet.ByteArrayType
			rows := []parquet.Row{{parquet.ByteArrayValue([]byte("a,b"))}, {parquet.ByteArrayValue(nil)}, {parquet.ByteArrayValue([]byte("c"))}}
			if numeric {
				st = parquet.Int32Type
				rows = []parquet.Row{{parquet.Int32Value(1)}, {parquet.Int32Value(2)}, {parquet.Int32Value(3)}}
			}
			var data bytes.Buffer
			schema := parquet.NewSchema("enum", parquet.Group{"e": parquet.Leaf(st)})
			writer := parquet.NewWriter(&data, schema)
			_, err := writer.WriteRows(rows)
			require.NoError(t, err)
			require.NoError(t, writer.Close())
			file, err := parquet.OpenFile(bytes.NewReader(data.Bytes()), int64(data.Len()))
			require.NoError(t, err)
			pages := file.RowGroups()[0].ColumnChunks()[0].Pages()
			defer pages.Close()
			page, err := pages.ReadPage()
			require.NoError(t, err)
			var handler ParquetHandler
			target := plan.Type{Id: int32(types.T_enum), Enumvalues: "3#3:a,b0:1:c", EnumEncoding: 1}
			mapper := handler.getMapper(file.Root().Column("e"), target)
			require.NotNil(t, mapper)
			out := vector.NewVec(types.T_enum.ToType())
			defer out.Free(proc.Mp())
			require.NoError(t, mapper.mapping(page, proc, out))
			require.Equal(t, []types.Enum{1, 2, 3}, vector.MustFixedColWithTypeCheck[types.Enum](out))
			target.EnumEncoding = 257
			mapper = handler.getMapper(file.Root().Column("e"), target)
			require.NotNil(t, mapper)
			require.Error(t, mapper.mapping(page, proc, out))
		})
	}
}

func TestEnumLoadAdjustmentAndBoundaryProbe(t *testing.T) {
	col := &plan.ColDef{Name: "e", Typ: plan.Type{
		Id: int32(types.T_enum), Enumvalues: "a,b", EnumCollation: types.EnumCollationGeneralCI,
	}, Default: &plan.Default{NullAbility: true}}
	fields := []csvparser.Field{{Val: "bad"}}
	members := []types.EnumMembers{{"a", "b"}}
	for _, tc := range []struct {
		name      string
		load      bool
		local     bool
		strict    bool
		ordinal   bool
		wantError bool
		wantWarn  uint64
	}{
		{"non-strict load", true, false, false, false, false, 1},
		{"strict local load", true, true, true, false, false, 1},
		{"strict load", true, false, true, false, true, 0},
		{"external scan", false, false, false, false, true, 0},
		{"stored ordinal restore", true, true, false, true, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			budget := process.NewWarningDiagnosticBudget(4096)
			warnings := process.NewWarningDiagnosticBatch(10, true, budget)
			proc.SetWarningDiagnosticBatch(warnings)
			ext := &tree.ExternParam{ExParamConst: tree.ExParamConst{EnumAsOrdinal: tc.ordinal}}
			if tc.load {
				ext.ExternType = int32(plan.ExternType_LOAD)
			} else {
				ext.ExternType = int32(plan.ExternType_EXTERNAL_TB)
			}
			ext.Local = tc.local
			param := &ExternalParam{ExParamConst: ExParamConst{Ctx: t.Context(), Cols: []*plan.ColDef{col}, Extern: ext, StrictSqlMode: tc.strict}}
			adjust := tc.load && !tc.ordinal && (tc.local || !tc.strict)
			require.Equal(t, adjust, isLegalLineWithEnums(ext, param.Cols, fields, members, adjust))
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_enum.ToType())
			defer bat.Clean(proc.Mp())
			err := getColData(bat, fields, 0, param, proc.Mp(), plan.ExternAttr{ColIndex: 0, ColName: "e", ColFieldIndex: 0}, proc)
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, []types.Enum{0}, vector.MustFixedColWithTypeCheck[types.Enum](bat.Vecs[0]))
			}
			total, records, owner, charge, _ := warnings.Take()
			require.Equal(t, tc.wantWarn, total)
			require.Len(t, records, int(tc.wantWarn))
			owner.Release(charge)
			require.Zero(t, budget.Used())
		})
	}
}
