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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/util/gpumode"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/stretchr/testify/require"
)

func TestIvfPreSourceOwnsL2Range(t *testing.T) {
	const probe = "[0,0]"
	const part = 1
	ivf := &ivfIndexContext{
		pushdownEnabled: true, probesAllLists: true,
		vecCtx:       &vectorSortContext{rankOption: &pb.RankOption{Mode: "pre"}},
		origFuncName: metric.DistFn_L2Distance,
		partPos:      part, partType: pb.Type{Id: int32(types.T_array_float32)},
		vecLitArg: &pb.Expr{Expr: &pb.Expr_Lit{Lit: &pb.Literal{Value: &pb.Literal_VecVal{VecVal: probe}}}},
	}
	lower := makeDistFnFilter(">", ivf.origFuncName, 10, part, probe, f32Lit(1))
	upper := makeDistFnFilter("<=", ivf.origFuncName, 10, part, probe, f32Lit(2))
	var b *QueryBuilder
	_, bounds := b.getDistRangeFromFilters([]*pb.Expr{lower, upper}, part, ivf.origFuncName, ivf.vecLitArg)
	// The copied producer has its own non-distance filter and binding tag.
	other := f32Lit(5)
	producer := []*pb.Expr{makeDistFnFilter(">", ivf.origFuncName, 11, part, probe, f32Lit(1)), other,
		makeDistFnFilter("<=", ivf.origFuncName, 11, part, probe, f32Lit(2))}
	original := append([]*pb.Expr(nil), producer...)
	for _, params := range []string{`{}`, `{"quantization":"float32"}`} {
		ivf.params = params
		require.Equal(t, !gpumode.GpuMode, b.ivfPreSourceOwnsL2Range(ivf, producer, bounds, false))
		require.Equal(t, original, producer)
	}
	require.False(t, b.ivfPreSourceOwnsL2Range(ivf, []*pb.Expr{other}, bounds, false))
	require.False(t, b.ivfPreSourceOwnsL2Range(ivf, producer[:2], bounds, false))
	strict := makeDistFnFilter("<", ivf.origFuncName, 11, part, probe, f32Lit(2))
	require.False(t, b.ivfPreSourceOwnsL2Range(ivf, []*pb.Expr{lower, strict}, bounds, false))
	require.False(t, b.ivfPreSourceOwnsL2Range(ivf, producer, bounds, true))
	ivf.probesAllLists = false
	require.False(t, b.ivfPreSourceOwnsL2Range(ivf, producer, bounds, false))
	ivf.params = "{}"
	require.Equal(t, !gpumode.GpuMode, b.ivfPreSourceOwnsL2Range(ivf, producer, bounds, false))
	ivf.probesAllLists = true
	ivf.params = `{"quantization":"f16"}`
	require.False(t, b.ivfPreSourceOwnsL2Range(ivf, producer, bounds, false))
	ivf.params = "{}"
	ivf.partType.Id = int32(types.T_array_float64)
	require.False(t, b.ivfPreSourceOwnsL2Range(ivf, producer, bounds, false))
	ivf.partType.Id = int32(types.T_array_float32)
	ivf.vecCtx.rankOption.Mode = "include"
	require.False(t, b.ivfPreSourceOwnsL2Range(ivf, producer, bounds, false))
}

func TestIvfPreL2RangePlan(t *testing.T) {
	for _, tc := range []struct {
		name         string
		pk           types.T
		quantization string
		historical   bool
		indexed      bool
	}{
		{"lossless", types.T_varchar, "float32", false, !gpumode.GpuMode},
		{"lossy", types.T_varchar, "float16", false, false},
		{"float key", types.T_float32, "float32", false, false},
		{"double key", types.T_float64, "float32", false, false},
		{"historical source", types.T_varchar, "float32", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, _, scan, scanID, index := newIvfIncludeModeTestBuilder(t)
			scan.TableDef.Cols[0].Typ.Id = int32(tc.pk)
			if tc.historical {
				scan.ScanSnapshot = &pb.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 1}}
			}
			for _, def := range index.IndexDefs {
				def.IndexAlgoParams = `{"op_type":"vector_l2_ops","lists":"1","quantization":"` + tc.quantization + `"}`
			}
			scan.FilterList = []*pb.Expr{makeDistFnFilter("<=", metric.DistFn_L2Distance,
				scan.BindingTags[0], 1, "[1,1,1]", f32Lit(2))}
			ctx := newIvfIncludeModeVectorSortContext(scan, scanID, "pre", 0, 2)
			_, err := builder.applyIndicesForSortUsingIvfflat(scanID, ctx, index, nil, nil)
			require.NoError(t, err)
			search := findIvfTableFunctionNode(builder, ctx.projNode.Children[0])
			if !tc.indexed {
				require.Nil(t, search)
				return
			}
			require.NotNil(t, search)
			require.NotNil(t, search.IndexReaderParam)
			require.Nil(t, search.IndexReaderParam.DistRange)
			require.Len(t, search.RuntimeFilterProbeList, 1)
			require.True(t, search.RuntimeFilterProbeList[0].MustApply)
		})
	}
}
