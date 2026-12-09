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

package search

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	ivfpqplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfpq/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/overfetch"
	"github.com/stretchr/testify/require"
)

func ivfpqSpec(t *testing.T, partType types.T, algoParams string) *plan.IndexSearchScan {
	opts, err := ivfpqplan.EncodeScanOptions(ivfpqplan.ScanOptions{
		ThreadsSearch: 3, BatchWindow: 64, GpuMultiSimulation: 2, Nprobe: 7, KeyPartType: int32(partType), FilterJSON: `[]`,
	})
	require.NoError(t, err)
	return &plan.IndexSearchScan{
		SourceTable:      &plan.ObjectRef{SchemaName: "db"},
		SourceTableDef:   &plan.TableDef{Name: "src"},
		Index:            &plan.IndexDef{IndexAlgoParams: algoParams},
		DistanceFunction: "l2_distance",
		AlgoOptions:      opts,
		HiddenTables: []*plan.IndexHiddenTableRef{
			{Role: catalog.Ivfpq_TblType_Metadata, Object: &plan.ObjectRef{ObjName: "meta"}},
			{Role: catalog.Ivfpq_TblType_Storage, Object: &plan.ObjectRef{ObjName: "idx"}},
		},
	}
}

func ivfpqRequest(queryType types.T, dims int32) searchplugin.Request {
	return searchplugin.Request{
		QueryPayload:    []byte{1, 2, 3, 4},
		QueryType:       plan.Type{Id: int32(queryType), Width: dims},
		CandidateBudget: 5,
	}
}

func TestNewSearchBuildsConfig(t *testing.T) {
	proc := testutil.NewProc(t)
	s, err := newSearch(proc, ivfpqSpec(t, types.T_array_float32, `{"op_type":"vector_l2_ops","quantization":"int8"}`),
		ivfpqRequest(types.T_array_float32, 3))
	require.NoError(t, err)
	require.Equal(t, uint(3), s.idxcfg.CuvsIvfpq.Dimensions)
	require.Equal(t, uint16(metric.Quantization_INT8), s.idxcfg.CuvsIvfpq.Quantization)
	require.Equal(t, "db", s.tblcfg.DbName)
	require.Equal(t, "src", s.tblcfg.SrcTable)
	require.Equal(t, "meta", s.tblcfg.MetadataTable)
	require.Equal(t, "idx", s.tblcfg.IndexTable)
	require.Equal(t, "l2_distance", s.tblcfg.OrigFuncName)
	require.Equal(t, int64(3), s.tblcfg.ThreadsSearch)
	require.Equal(t, int64(64), s.tblcfg.BatchWindow)
	require.Equal(t, int64(2), s.tblcfg.GpuMultiSimulation)
	require.Equal(t, int32(types.T_array_float32), s.tblcfg.KeyPartType)
	require.Equal(t, uint64(5), s.limit)

	s, err = newSearch(proc, ivfpqSpec(t, types.T_array_float32, `{"op_type":"vector_l2_ops"}`),
		searchplugin.Request{QueryPayload: types.ArrayToBytes([]float32{1, 2, 3}), QueryType: plan.Type{Id: int32(types.T_array_float32), Width: 3}})
	require.NoError(t, err)
	require.Equal(t, uint64(1), s.limit)
	require.Equal(t, "[]", s.filterJSON)
	require.Equal(t, uint(7), s.tblcfg.Nprobe)
}

func TestNewSearchF16StoresHalf(t *testing.T) {
	proc := testutil.NewProc(t)
	s, err := newSearch(proc, ivfpqSpec(t, types.T_array_float16, `{"op_type":"vector_l2_ops"}`),
		ivfpqRequest(types.T_array_float16, 2))
	require.NoError(t, err)
	require.Equal(t, uint16(metric.Quantization_F16), s.idxcfg.CuvsIvfpq.Quantization)

	s, err = newSearch(proc, ivfpqSpec(t, types.T_array_float16, `{"op_type":"vector_l2_ops","quantization":"int8"}`),
		ivfpqRequest(types.T_array_float16, 2))
	require.NoError(t, err)
	require.Equal(t, uint16(metric.Quantization_INT8), s.idxcfg.CuvsIvfpq.Quantization)
}

func TestNewSearchRejectsInvalidScans(t *testing.T) {
	proc := testutil.NewProc(t)
	params := `{"op_type":"vector_l2_ops"}`
	req := ivfpqRequest(types.T_array_float32, 1)
	_, err := newSearch(nil, ivfpqSpec(t, types.T_array_float32, params), req)
	require.ErrorContains(t, err, "requires a process")
	_, err = newSearch(proc, &plan.IndexSearchScan{}, req)
	require.ErrorContains(t, err, "missing source or index metadata")

	for name, change := range map[string]func(*plan.IndexSearchScan){
		"op_type":   func(s *plan.IndexSearchScan) { s.Index.IndexAlgoParams = `{"op_type":"vector_none"}` },
		"json":      func(s *plan.IndexSearchScan) { s.Index.IndexAlgoParams = `{` },
		"options":   func(s *plan.IndexSearchScan) { s.AlgoOptions = []byte(`{`) },
		"no tables": func(s *plan.IndexSearchScan) { s.HiddenTables = s.HiddenTables[:1] },
	} {
		spec := ivfpqSpec(t, types.T_array_float32, params)
		change(spec)
		_, err = newSearch(proc, spec, req)
		require.Error(t, err, name)
	}

	_, err = newSearch(proc, ivfpqSpec(t, types.T_array_float32, params), ivfpqRequest(types.T_array_float16, 1))
	require.ErrorContains(t, err, "does not match the index base column type")
	_, err = newSearch(proc, ivfpqSpec(t, types.T_array_float32, params), ivfpqRequest(types.T_array_float64, 1))
	require.ErrorContains(t, err, "must be a float32 array")
}

func TestPostFilterBudgetIsPostFilterLimit(t *testing.T) {
	for _, k := range []uint64{1, 2, 10, 100, 1000} {
		require.Equal(t, overfetch.PostFilterLimit(k), Hooks{}.PostFilterCandidateBudget(k))
	}
}

func TestNewSearchIterative(t *testing.T) {
	proc := testutil.NewProc(t)
	req := ivfpqRequest(types.T_array_float32, 3)
	req.ResultLimit, req.MaxNprobe = 4, 9
	s, err := newSearch(proc, ivfpqSpec(t, types.T_array_float32, `{"op_type":"vector_l2_ops"}`), req)
	require.NoError(t, err)
	require.False(t, s.iterative)

	spec := ivfpqSpec(t, types.T_array_float32, `{"op_type":"vector_l2_ops"}`)
	spec.AlgoOptions, err = ivfpqplan.EncodeScanOptions(ivfpqplan.ScanOptions{KeyPartType: int32(types.T_array_float32), Iterative: true})
	require.NoError(t, err)
	s, err = newSearch(proc, spec, req)
	require.NoError(t, err)
	require.True(t, s.iterative)
	require.Equal(t, uint64(4), s.resultLimit)
	require.Equal(t, uint64(9), s.maxProbe)
	require.True(t, Hooks{}.SupportsIndexFilter())
}

func TestExplainSettingsDescribesIndexFilter(t *testing.T) {
	opts, err := ivfpqplan.EncodeScanOptions(ivfpqplan.ScanOptions{FilterJSON: `[{"col":-1,"op":"between","lo":501,"hi":1000},{"col":1,"op":"=","val":2}]`})
	require.NoError(t, err)
	spec := &plan.IndexSearchScan{
		AlgoOptions:    opts,
		Index:          &plan.IndexDef{IndexAlgoParams: `{"op_type":"vector_l2_ops","included_columns":"category,note"}`},
		SourceTableDef: &plan.TableDef{Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"}},
	}
	settings, err := Hooks{}.ExplainSettings(spec, false)
	require.NoError(t, err)
	require.Equal(t, []string{"Index Filter: id BETWEEN 501 AND 1000 AND note = 2"}, settings)
	settings, err = Hooks{}.ExplainSettings(spec, true)
	require.NoError(t, err)
	require.Equal(t, "Index Filter: id BETWEEN 501 AND 1000 AND note = 2", settings[len(settings)-1])

	spec.AlgoOptions, err = ivfpqplan.EncodeScanOptions(ivfpqplan.ScanOptions{})
	require.NoError(t, err)
	settings, err = Hooks{}.ExplainSettings(spec, false)
	require.NoError(t, err)
	require.Empty(t, settings)

	spec.Index.IndexAlgoParams = "{"
	spec.AlgoOptions, err = ivfpqplan.EncodeScanOptions(ivfpqplan.ScanOptions{FilterJSON: `[{"col":-1,"op":"=","val":1}]`})
	require.NoError(t, err)
	// compact output prints nothing for index params it cannot decode; detailed fails
	settings, err = Hooks{}.ExplainSettings(spec, false)
	require.NoError(t, err)
	require.Empty(t, settings)
	_, err = Hooks{}.ExplainSettings(spec, true)
	require.Error(t, err)
}

func TestExplainSettings(t *testing.T) {
	maxUint := "18446744073709551615"
	if strconv.IntSize == 32 {
		maxUint = "4294967295"
	}
	for _, tc := range []struct {
		name string
		opts ivfpqplan.ScanOptions
		want []string
	}{
		{"zero", ivfpqplan.ScanOptions{}, []string{`NProbe: 0`, `ThreadsSearch: 0`, `BatchWindow: 0`, `GpuMultiSimulation: 0`, `KeyPartType: 0`}},
		{"Nprobe", ivfpqplan.ScanOptions{Nprobe: 8}, []string{`NProbe: 8`, `ThreadsSearch: 0`, `BatchWindow: 0`, `GpuMultiSimulation: 0`, `KeyPartType: 0`}},
		{"ThreadsSearch", ivfpqplan.ScanOptions{ThreadsSearch: 8}, []string{`NProbe: 0`, `ThreadsSearch: 8`, `BatchWindow: 0`, `GpuMultiSimulation: 0`, `KeyPartType: 0`}},
		{"BatchWindow", ivfpqplan.ScanOptions{BatchWindow: 8}, []string{`NProbe: 0`, `ThreadsSearch: 0`, `BatchWindow: 8`, `GpuMultiSimulation: 0`, `KeyPartType: 0`}},
		{"GpuMultiSimulation", ivfpqplan.ScanOptions{GpuMultiSimulation: 8}, []string{`NProbe: 0`, `ThreadsSearch: 0`, `BatchWindow: 0`, `GpuMultiSimulation: 8`, `KeyPartType: 0`}},
		{"KeyPartType", ivfpqplan.ScanOptions{KeyPartType: 8}, []string{`NProbe: 0`, `ThreadsSearch: 0`, `BatchWindow: 0`, `GpuMultiSimulation: 0`, `KeyPartType: 8`}},
		{"maximum signed", ivfpqplan.ScanOptions{ThreadsSearch: 9223372036854775807, BatchWindow: 9223372036854775807, GpuMultiSimulation: 9223372036854775807, KeyPartType: 2147483647}, []string{"NProbe: 0", "ThreadsSearch: 9223372036854775807", "BatchWindow: 9223372036854775807", "GpuMultiSimulation: 9223372036854775807", "KeyPartType: 2147483647"}},
		{"integer boundaries", ivfpqplan.ScanOptions{ThreadsSearch: -9223372036854775808, BatchWindow: -9223372036854775808, GpuMultiSimulation: -9223372036854775808, KeyPartType: -2147483648, Nprobe: ^uint(0)}, []string{`NProbe: ` + maxUint + ``, `ThreadsSearch: -9223372036854775808`, `BatchWindow: -9223372036854775808`, `GpuMultiSimulation: -9223372036854775808`, `KeyPartType: -2147483648`}},
		{"empty array", ivfpqplan.ScanOptions{FilterJSON: `[]`}, []string{`NProbe: 0`, `ThreadsSearch: 0`, `BatchWindow: 0`, `GpuMultiSimulation: 0`, `KeyPartType: 0`, `Filter Predicates: []`}},
		{"predicates", ivfpqplan.ScanOptions{FilterJSON: ` [ {"col":-1,"op":"=","val":9007199254740993}, {"col":0,"op":"in","vals":[1,2]} ] `}, []string{`NProbe: 0`, `ThreadsSearch: 0`, `BatchWindow: 0`, `GpuMultiSimulation: 0`, `KeyPartType: 0`, `Filter Predicates:  [ {"col":-1,"op":"=","val":9007199254740993}, {"col":0,"op":"in","vals":[1,2]} ] `, `Index Filter:  = 9007199254740993 AND #0 IN (1, 2)`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := ivfpqplan.EncodeScanOptions(tc.opts)
			require.NoError(t, err)
			before := append([]byte(nil), data...)
			spec := &plan.IndexSearchScan{AlgoOptions: data}
			got, err := Hooks{}.ExplainSettings(spec, true)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			compact, err := Hooks{}.ExplainSettings(spec, false)
			require.NoError(t, err)
			if tc.name == "predicates" {
				require.Equal(t, []string{`Index Filter:  = 9007199254740993 AND #0 IN (1, 2)`}, compact)
			} else {
				require.Nil(t, compact)
			}
			require.Equal(t, before, spec.AlgoOptions)
		})
	}
	for _, spec := range []*plan.IndexSearchScan{nil, {}, {AlgoOptions: []byte(`{}`)}} {
		got, err := Hooks{}.ExplainSettings(spec, true)
		require.NoError(t, err)
		require.Equal(t, []string{`NProbe: 0`, `ThreadsSearch: 0`, `BatchWindow: 0`, `GpuMultiSimulation: 0`, `KeyPartType: 0`}, got)
	}
	malformed := &plan.IndexSearchScan{AlgoOptions: []byte(`{`)}
	got, err := Hooks{}.ExplainSettings(malformed, true)
	require.Error(t, err)
	require.Nil(t, got)
	// Compact output must not add decoding or reject metadata it previously ignored.
	got, err = Hooks{}.ExplainSettings(malformed, false)
	require.NoError(t, err)
	require.Nil(t, got)
}

// A query vector the index cannot store is rejected.
func TestNewSearchRejectsUnstorableQuery(t *testing.T) {
	proc := testutil.NewProc(t)
	req := ivfpqRequest(types.T_array_float32, 2)
	req.QueryPayload = types.ArrayToBytes([]float32{100000, 1})
	_, err := newSearch(proc, ivfpqSpec(t, types.T_array_float32, `{"op_type":"vector_l2_ops","quantization":"float16"}`), req)
	code, _ := moerr.GetMoErrCode(err)
	require.Equal(t, moerr.ErrIndexVectorOutOfRange, code, "%v", err)
	// float32 storage holds it
	_, err = newSearch(proc, ivfpqSpec(t, types.T_array_float32, `{"op_type":"vector_l2_ops"}`), req)
	require.NoError(t, err)

	req.QueryPayload = types.ArrayToBytes([]float32{1e20, 1})
	_, err = newSearch(proc, ivfpqSpec(t, types.T_array_float32, `{"op_type":"vector_l2_ops"}`), req)
	code, _ = moerr.GetMoErrCode(err)
	require.Equal(t, moerr.ErrIndexVectorOutOfRange, code, "%v", err)
}

func TestExplainSettingsIterative(t *testing.T) {
	opts, err := ivfpqplan.EncodeScanOptions(ivfpqplan.ScanOptions{Iterative: true})
	require.NoError(t, err)
	spec := &plan.IndexSearchScan{AlgoOptions: opts, Index: &plan.IndexDef{IndexAlgoParams: `{"op_type":"vector_l2_ops"}`}}
	settings, err := Hooks{}.ExplainSettings(spec, true)
	require.NoError(t, err)
	require.Contains(t, settings, "Iterative: true")
	settings, err = Hooks{}.ExplainSettings(spec, false)
	require.NoError(t, err)
	require.Empty(t, settings, "compact output keeps its text")
}
