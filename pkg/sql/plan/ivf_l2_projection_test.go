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

	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/gpumode"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/stretchr/testify/require"
)

func TestIvfL2ScoreProjection(t *testing.T) {
	for _, tc := range []struct {
		name         string
		vectorType   types.T
		params       string
		fn           string
		baseRow      bool
		rankMode     string
		idOnly       bool
		protocol     int64
		wantFallback bool
		wantRounded  bool
	}{
		{name: "implicit float32 entries", wantRounded: true},
		{name: "explicit float32 entries with base fetch", params: `,"quantization":"float32"`, baseRow: true, wantRounded: true},
		{name: "float64 entries", vectorType: types.T_array_float64},
		{name: "float64 source downcast to float32", vectorType: types.T_array_float64, params: `,"quantization":"float32"`},
		{name: "float16 entries", params: `,"quantization":"float16"`},
		{name: "asynchronous entries", params: `,"async":"true"`},
		{name: "explicit rank", rankMode: "post"},
		{name: "force keeps relational sort", rankMode: "force", wantFallback: true},
		{name: "ID only", idOnly: true},
		{name: "float64 ID only", vectorType: types.T_array_float64, idOnly: true},
		{name: "squared L2", fn: metric.DistFn_L2sqDistance},
		{name: "float64 squared L2", vectorType: types.T_array_float64, fn: metric.DistFn_L2sqDistance},
		{name: "float64 score before protocol 13", vectorType: types.T_array_float64, protocol: defines.MORPCVersion12, wantFallback: true},
		{name: "float64 ID only before protocol 13", vectorType: types.T_array_float64, idOnly: true, protocol: defines.MORPCVersion12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, _, scan, scanID, index := newIvfIncludeModeTestBuilder(t)
			if tc.protocol != 0 {
				rt := moruntime.ServiceRuntime(builder.compCtx.GetProcess().GetService())
				old, hadOld := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
				rt.SetGlobalVariables(moruntime.MOProtocolVersion, tc.protocol)
				t.Cleanup(func() {
					if hadOld {
						rt.SetGlobalVariables(moruntime.MOProtocolVersion, old)
					} else {
						rt.CompareAndDeleteGlobalVariables(moruntime.MOProtocolVersion, tc.protocol)
					}
				})
			}
			if tc.vectorType != 0 {
				scan.TableDef.Cols[1].Typ.Id = int32(tc.vectorType)
			}
			scan.TableDef.Cols[1].Typ.NotNullable = true
			for _, def := range index.IndexDefs {
				def.IndexAlgoParams = `{"op_type":"vector_l2_ops","lists":"1"` + tc.params + `}`
			}
			ctx := newIvfIncludeModeVectorSortContext(scan, scanID, tc.rankMode, 0)
			if tc.rankMode == "" {
				ctx.rankOption = nil
			}
			fn := metric.DistFn_L2Distance
			if tc.fn != "" {
				fn = tc.fn
			}
			for _, arg := range ctx.distFnExpr.Args {
				arg.Typ = scan.TableDef.Cols[1].Typ
			}
			score, err := BindFuncExprImplByPlanExpr(t.Context(), fn, ctx.distFnExpr.Args)
			require.NoError(t, err)
			ctx.distFnExpr = score.GetF()
			childTag := builder.genNewBindTag()
			ctx.childNode = &pb.Node{NodeType: pb.Node_PROJECT, BindingTags: []int32{childTag}, ProjectList: []*pb.Expr{score}}
			ctx.orderExpr = GetColExpr(score.Typ, childTag, 0)
			if !tc.idOnly {
				ctx.projNode.ProjectList[0] = DeepCopyExpr(ctx.orderExpr)
			}
			if tc.baseRow {
				// note is neither the PK nor an INCLUDE column.
				ctx.projNode.ProjectList = append(ctx.projNode.ProjectList, GetColExpr(scan.TableDef.Cols[4].Typ, scan.BindingTags[0], 4))
			}

			_, err = builder.applyIndicesForSortUsingIvfflat(scanID, ctx, index, nil, nil)
			require.NoError(t, err)
			if tc.wantFallback {
				require.Equal(t, scanID, ctx.projNode.Children[0])
				require.Equal(t, ctx.orderExpr, ctx.projNode.ProjectList[0])
				require.Equal(t, score, ctx.childNode.ProjectList[0])
				return
			}
			sort := builder.qry.Nodes[ctx.projNode.Children[0]]
			search := findIvfTableFunctionNode(builder, sort.NodeId)
			require.NotNil(t, search)
			input := builder.qry.Nodes[sort.Children[0]]
			if tc.baseRow {
				require.Equal(t, pb.Node_JOIN, input.NodeType)
			} else {
				require.Equal(t, pb.Node_FUNCTION_SCAN, input.NodeType)
			}
			scoreColumn := sort.OrderBy[0].Expr
			require.Equal(t, search.BindingTags[0], scoreColumn.GetCol().GetRelPos())
			require.EqualValues(t, 1, scoreColumn.GetCol().GetColPos())
			if tc.idOnly {
				require.EqualValues(t, 0, ctx.projNode.ProjectList[0].GetCol().GetColPos())
				return
			}
			projected := ctx.projNode.ProjectList[0]
			require.EqualValues(t, types.T_float64, projected.Typ.Id)
			if tc.vectorType == types.T_array_float64 {
				require.Zero(t, projected.Typ.Width)
				f := projected.GetF()
				require.NotNil(t, f)
				require.Equal(t, "_ivf_f64_sql_score", f.Func.ObjName)
				require.Equal(t, function.EncodeOverloadID(function.IVF_F32_L2_SCORE, 1), f.Func.Obj)
				require.Equal(t, []*pb.Expr{scoreColumn, makePlan2StringConstExprWithType(fn)}, f.Args)
				return
			}
			if !tc.wantRounded || gpumode.GpuMode {
				require.Equal(t, scoreColumn, projected)
				return
			}
			require.Zero(t, projected.Typ.Width)
			f := projected.GetF()
			require.NotNil(t, f)
			require.Equal(t, function.EncodeOverloadID(function.IVF_F32_L2_SCORE, 0), f.Func.Obj)
			require.Equal(t, []*pb.Expr{scoreColumn}, f.Args)
		})
	}
}
