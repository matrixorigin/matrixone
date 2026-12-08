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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestMemoryInputSchemaMatchesPhysicalPrepare(t *testing.T) {
	for _, format := range []string{tree.CSV} {
		for _, parallel := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s-parallel-%t", format, parallel), func(t *testing.T) {
				proc := testutil.NewProc(t)
				t.Cleanup(proc.Free)
				param := &ExternalParam{ExParamConst: ExParamConst{ParallelLoad: parallel, Extern: &tree.ExternParam{ExParamConst: tree.ExParamConst{Format: format, ScanType: tree.INLINE, Tail: &tree.TailParameter{}}, ExParam: tree.ExParam{JsonData: tree.ARRAY}}}, ExParam: ExParam{Fileparam: &ExFileparam{}}}
				for i, oid := range []types.T{types.T_int64, types.T_json, types.T_datetime, types.T_array_float64} {
					name := fmt.Sprintf("c%d", i)
					param.Cols = append(param.Cols, &plan.ColDef{Name: name, Typ: plan.Type{Id: int32(oid)}})
					param.Attrs = append(param.Attrs, plan.ExternAttr{ColName: name, ColIndex: int32(i), ColFieldIndex: int32(i)})
				}
				op := &External{Es: param}
				t.Cleanup(func() { op.Free(proc, false, nil) })
				schema, ok := op.MemoryInputSchema()
				require.True(t, ok)
				require.True(t, op.UsesMemoryInput())
				require.NoError(t, op.Prepare(proc))
				require.Len(t, schema, len(op.ctr.buf.Vecs))
				for i, vec := range op.ctr.buf.Vecs {
					require.Equal(t, *vec.GetType(), schema[i])
					if parallel && !isDirectParallelLoadType(types.T(param.Cols[i].Typ.Id)) {
						require.Equal(t, types.T_varchar, schema[i].Oid)
					} else {
						require.Equal(t, types.T(param.Cols[i].Typ.Id), schema[i].Oid)
					}
				}
			})
		}
	}
}

func TestParallelStoredEnumSetInputUsesTypedVectors(t *testing.T) {
	proc := testutil.NewProc(t)
	t.Cleanup(proc.Free)
	cols := []*plan.ColDef{
		{Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "2#1:20:", EnumEncoding: 1, EnumCollation: types.EnumCollationUTF8Bin}},
		{Name: "s", Typ: plan.Type{Id: int32(types.T_uint64), Enumvalues: "2,1", EnumCollation: types.EnumCollationUTF8Bin}},
		{Name: "n", Typ: plan.Type{Id: int32(types.T_uint64)}},
	}
	param := &ExternalParam{ExParamConst: ExParamConst{
		ParallelLoad: true,
		Extern:       &tree.ExternParam{ExParamConst: tree.ExParamConst{Format: tree.CSV, ScanType: tree.INLINE, Tail: &tree.TailParameter{}, EnumAsOrdinal: true, SetAsBitmap: true}},
		Cols:         cols,
		Attrs: []plan.ExternAttr{
			{ColName: "e", ColIndex: 0, ColFieldIndex: 0},
			{ColName: "s", ColIndex: 1, ColFieldIndex: 1},
			{ColName: "n", ColIndex: 2, ColFieldIndex: 2},
		},
	}, ExParam: ExParam{Fileparam: &ExFileparam{}}}
	op := &External{Es: param}
	t.Cleanup(func() { op.Free(proc, false, nil) })
	schema, ok := op.MemoryInputSchema()
	require.True(t, ok)
	require.NoError(t, op.Prepare(proc))
	for i, expected := range []types.T{types.T_enum, types.T_uint64, types.T_varchar} {
		require.Equal(t, expected, schema[i].Oid)
		require.Equal(t, expected, op.ctr.buf.Vecs[i].GetType().Oid)
	}
}

func TestMemoryInputSchemaRejectsUnprovenSyntheticPath(t *testing.T) {
	op := &External{Es: &ExternalParam{ExParamConst: ExParamConst{Extern: &tree.ExternParam{ExParamConst: tree.ExParamConst{Format: tree.CSV}, ExParam: tree.ExParam{ExternType: int32(plan.ExternType_EXTERNAL_TB)}}, Cols: []*plan.ColDef{{Name: catalog.ExternalFilePath, Typ: plan.Type{Id: int32(types.T_varchar)}}}, Attrs: []plan.ExternAttr{{ColName: catalog.ExternalFilePath}}}}}
	require.False(t, op.UsesMemoryInput())
	_, ok := op.MemoryInputSchema()
	require.False(t, ok)
	op.Es.Attrs[0].ColName = "value"
	require.True(t, op.UsesMemoryInput(), "an ordinary raw-record column retains its existing memory path")
	op.Es.Cols[0].ColId = catalog.ExternalFileLineColId
	op.Es.Attrs[0].ColName = catalog.ExternalFileLine
	require.False(t, op.UsesMemoryInput(), "synthetic file-line values are excluded before Prepare")
	op.Es.Cols[0].ColId = 0
	op.Es.Attrs[0].ColName = "value"
	for _, oid := range []types.T{types.T_geometry, types.T_geometry32} {
		op.Es.Cols[0].Typ.Id = int32(oid)
		require.False(t, op.UsesMemoryInput(), "geometry normalization needs its own expansion contract")
	}
	op.Es.Cols[0].Typ.Id = int32(types.T_varchar)
	op.Es.Attrs[0].ColIndex = -1
	require.False(t, op.UsesMemoryInput(), "invalid synthetic indices decline before dereference")
}

func TestJSONLineRetainsLegacyReaderOutsideMemoryProof(t *testing.T) {
	proc := testutil.NewProc(t)
	t.Cleanup(proc.Free)
	param := &ExternalParam{ExParamConst: ExParamConst{Extern: &tree.ExternParam{ExParamConst: tree.ExParamConst{Format: tree.JSONLINE, Tail: &tree.TailParameter{}}, ExParam: tree.ExParam{JsonData: tree.ARRAY}}, Cols: []*plan.ColDef{{Typ: plan.Type{Id: int32(types.T_int64)}}}, Attrs: []plan.ExternAttr{{ColIndex: 0, ColFieldIndex: 0}}}}
	op := &External{Es: param}
	require.False(t, op.UsesMemoryInput())
	_, ok := op.MemoryInputSchema()
	require.False(t, ok, "JSON construction/normalization is not implied by physical vector types")
	reader, err := NewCsvReader(param, proc)
	require.NoError(t, err, "the legal JSONLINE reader remains available on its existing execution path")
	require.NoError(t, reader.Close())
}
