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
	"encoding/json"
	"math"
	"testing"

	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/gpumode"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/stretchr/testify/require"
)

func TestIvfL2ScoreProjection(t *testing.T) {
	ranked := string(types.ArrayToBytes([]float32{0, 1, 1}))
	signedZero := string(types.ArrayToBytes([]float32{math.Float32frombits(1 << 31), 1, 1}))
	other := string(types.ArrayToBytes([]float32{1, 0, 1}))
	for _, tc := range []struct {
		name         string
		vectorType   types.T
		params       string
		fn           string
		baseRow      bool
		rankMode     string
		boundProbe   string
		reverseBound bool
		swapArgs     bool
		between      bool
		bindProbes   bool
		guarded      bool
		idOnly       bool
		protocol     int64
		wantFallback bool
		wantRounded  bool
		wantRawRank  bool
	}{
		{name: "implicit float32 entries", wantRounded: true},
		{name: "explicit float32 entries with base fetch", params: `,"quantization":"float32"`, baseRow: true, wantRounded: true},
		{name: "float64 entries", vectorType: types.T_array_float64, wantRawRank: true},
		{name: "float64 source downcast to float32", vectorType: types.T_array_float64, params: `,"quantization":"float32"`},
		{name: "float16 entries", params: `,"quantization":"float16"`, wantRawRank: true},
		{name: "asynchronous entries", params: `,"async":"true"`},
		{name: "explicit rank", rankMode: "post"},
		{name: "PRE bound on ranked probe", rankMode: "pre", boundProbe: ranked, wantRounded: true},
		{name: "PRE signed zero", rankMode: "pre", boundProbe: signedZero, wantRounded: true},
		{name: "PRE reversed bound", rankMode: "pre", boundProbe: ranked, reverseBound: true, wantRounded: true},
		{name: "PRE swapped L2 arguments", rankMode: "pre", boundProbe: ranked, swapArgs: true, wantRounded: true},
		{name: "PRE swapped unrelated probe", rankMode: "pre", boundProbe: other, swapArgs: true},
		{name: "PRE bound on another probe", rankMode: "pre", boundProbe: other},
		{name: "PRE BETWEEN", rankMode: "pre", boundProbe: ranked, between: true, swapArgs: true, wantRounded: true},
		{name: "PRE BETWEEN unrelated probe", rankMode: "pre", boundProbe: other, between: true},
		{name: "PRE conditional probe stays guarded", rankMode: "pre", boundProbe: ranked, bindProbes: true, guarded: true},
		{name: "PRE conditional probe with ID only", rankMode: "pre", boundProbe: ranked, bindProbes: true, guarded: true, idOnly: true},
		{name: "PRE independently bound probes", rankMode: "pre", boundProbe: ranked, bindProbes: true, wantRounded: true},
		{name: "PRE lossy entries", rankMode: "pre", boundProbe: ranked, params: `,"quantization":"float16"`},
		{name: "PRE ID only", rankMode: "pre", boundProbe: ranked, idOnly: true},
		{name: "force keeps relational sort", rankMode: "force", wantFallback: true},
		{name: "ID only", idOnly: true},
		{name: "float64 ID only", vectorType: types.T_array_float64, idOnly: true, wantRawRank: true},
		{name: "squared L2", fn: metric.DistFn_L2sqDistance},
		{name: "float64 squared L2", vectorType: types.T_array_float64, fn: metric.DistFn_L2sqDistance},
		{name: "float64 score before protocol 13", vectorType: types.T_array_float64, protocol: defines.MORPCVersion12, wantFallback: true},
		{name: "float64 ID only before protocol 13", vectorType: types.T_array_float64, idOnly: true, protocol: defines.MORPCVersion12, wantRawRank: true},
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
			if tc.boundProbe != "" {
				ctx.distFnExpr.Args[1].GetLit().Value = &pb.Literal_VecVal{VecVal: ranked}
			}
			if tc.bindProbes {
				ctx.distFnExpr.Args[1].Expr = &pb.Expr_P{P: &pb.ParamRef{Pos: 1}}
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

			if tc.boundProbe != "" {
				dist := DeepCopyExpr(score)
				if tc.bindProbes {
					dist.GetF().Args[1].GetP().Pos = 2
				} else {
					dist.GetF().Args[1].GetLit().Value = &pb.Literal_VecVal{VecVal: tc.boundProbe}
				}
				if tc.swapArgs {
					args := dist.GetF().Args
					args[0], args[1] = args[1], args[0]
				}
				param := &pb.Expr{Typ: score.Typ, Expr: &pb.Expr_P{P: &pb.ParamRef{Pos: 0}}}
				args := []*pb.Expr{dist, param}
				if tc.reverseBound {
					args[0], args[1] = args[1], args[0]
				}
				op := "<="
				if tc.between {
					op = "between"
					args = []*pb.Expr{dist, makePlan2Float64ConstExprWithType(0), param}
				}
				pred, err := BindFuncExprImplByPlanExpr(t.Context(), op, args)
				require.NoError(t, err)
				if tc.guarded {
					ctx.childNode.Children = []int32{scanID}
					ctx.sortNode.Children = []int32{builder.appendNode(ctx.childNode, builder.ctxByNode[scanID])}
					setIvfIncludeModeTestPagination(ctx, 2, 1)
					cond, err := BindFuncExprImplByPlanExpr(t.Context(), "isnull", []*pb.Expr{GetColExpr(scan.TableDef.Cols[0].Typ, scan.BindingTags[0], 0)})
					require.NoError(t, err)
					pred, err = BindFuncExprImplByPlanExpr(t.Context(), "if", []*pb.Expr{cond, pred, MakePlan2BoolConstExprWithType(true)})
					require.NoError(t, err)
				}
				scan.FilterList = []*pb.Expr{pred}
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
			if tc.guarded {
				require.Equal(t, pb.Node_SORT, sort.NodeType)
				require.Equal(t, uint64(2), sort.Limit.GetLit().GetU64Val())
				require.Equal(t, uint64(1), sort.Offset.GetLit().GetU64Val())
			}
			if tc.guarded && !gpumode.GpuMode {
				filter := builder.qry.Nodes[sort.Children[0]]
				require.Equal(t, pb.Node_FILTER, filter.NodeType)
				require.Equal(t, ctx.sortNode.Children, filter.Children)
				require.Len(t, filter.FilterList, 1)
				check := filter.FilterList[0].GetF()
				require.Equal(t, "isnotnull", check.Func.ObjName)
				require.Equal(t, ctx.orderExpr, check.Args[0])
				require.Equal(t, score, ctx.childNode.ProjectList[0])
				return
			}
			search := findIvfTableFunctionNode(builder, sort.NodeId)
			require.NotNil(t, search)
			input := builder.qry.Nodes[sort.Children[0]]
			if tc.baseRow || tc.boundProbe != "" {
				require.Equal(t, pb.Node_JOIN, input.NodeType)
			} else {
				require.Equal(t, pb.Node_FUNCTION_SCAN, input.NodeType)
			}
			tag := search.BindingTags[0]
			scoreColumn := GetColExpr(search.TableDef.Cols[1].Typ, tag, 1)
			rankColumn := scoreColumn
			if tc.wantRawRank {
				rawPos := len(search.TableDef.Cols) - 1
				raw := search.TableDef.Cols[rawPos]
				require.Equal(t, "__mo_ivf_raw_score", raw.Name)
				rankColumn = GetColExpr(raw.Typ, tag, int32(rawPos))
			}
			require.Equal(t, rankColumn, sort.OrderBy[0].Expr)
			if tc.boundProbe != "" {
				require.Len(t, sort.OrderBy, 1)
				require.Nil(t, search.IndexReaderParam.DistRange)
				require.Empty(t, search.IndexReaderParam.OrderBy)
				require.NotEmpty(t, search.RuntimeFilterProbeList)
			} else {
				require.Len(t, sort.OrderBy, 2)
				require.Equal(t, GetColExpr(search.TableDef.Cols[0].Typ, tag, 0), sort.OrderBy[1].Expr)
				require.Equal(t, sort.OrderBy, search.GetIndexReaderParam().GetOrderBy())
			}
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
			if tc.bindProbes {
				choice := projected.GetF()
				require.Equal(t, "if", choice.GetFunc().GetObjName())
				require.Len(t, choice.Args, 3)
				eq := choice.Args[0].GetF()
				require.Equal(t, "<=>", eq.GetFunc().GetObjName())
				require.EqualValues(t, 1, eq.Args[0].GetP().Pos)
				require.EqualValues(t, 2, eq.Args[1].GetP().Pos)
				require.Equal(t, scoreColumn, choice.Args[2])
				projected = choice.Args[1]
			}
			require.Zero(t, projected.Typ.Width)
			f := projected.GetF()
			require.NotNil(t, f)
			require.Equal(t, function.EncodeOverloadID(function.IVF_F32_L2_SCORE, 0), f.Func.Obj)
			require.Equal(t, []*pb.Expr{scoreColumn}, f.Args)
		})
	}
}

func TestIvfL2UpperBoundPlan(t *testing.T) {
	for _, tc := range []struct {
		name         string
		quantization string
		mode         string
		strict       bool
		idOnly       bool
		noChildProj  bool
		lower        bool
		twoBounds    bool
		runtimeBound bool
		async        bool
		float64      bool
		floatKey     bool
		historical   bool
		include      bool
		membership   bool
		offset       uint64
		wantBudget   uint64
		readerBound  bool
		dynamicPage  bool
		sequence     bool
		probes       int64
		width        int32
		rows         float64
		wantSearch   bool
	}{
		{name: "PRE wide vectors", mode: "pre", quantization: "implicit", width: 1024, rows: 16384, strict: true, wantSearch: true, wantBudget: 4},
		{name: "PRE sequence before pagination", mode: "pre", quantization: "implicit", width: 1024, rows: 16384, sequence: true},
		{name: "PRE runtime bound", mode: "pre", quantization: "implicit", width: 1024, rows: 16384, runtimeBound: true},
		{name: "PRE near-exhaustive", mode: "pre", quantization: "implicit", width: 1024, rows: 16384, probes: 15},
		{name: "PRE narrow vectors", mode: "pre", quantization: "implicit", width: 128, rows: 16384},
		{name: "PRE small scan", mode: "pre", quantization: "implicit", width: 1024, rows: 100},
		{name: "PRE lower bound", mode: "pre", quantization: "implicit", width: 1024, rows: 16384, lower: true},
		{name: "PRE window 150", mode: "pre", quantization: "implicit", width: 1024, rows: 16384, offset: 147, wantSearch: true, wantBudget: 150},
		{name: "PRE window 151", mode: "pre", quantization: "implicit", width: 1024, rows: 16384, offset: 148, wantSearch: true, wantBudget: 151, readerBound: true},
		{name: "PRE deep strict bound", mode: "pre", quantization: "implicit", width: 1024, rows: 16384, offset: 100000, strict: true, wantSearch: true, wantBudget: 100003, readerBound: true},
		{name: "PRE dynamic offset", mode: "pre", quantization: "implicit", width: 1024, rows: 16384, offset: 148, dynamicPage: true},
		{name: "inclusive upper bound", wantSearch: true},
		{name: "exclusive upper bound", strict: true, wantSearch: true},
		{name: "explicit POST implicit F32 inclusive", quantization: "implicit", wantSearch: true},
		{name: "explicit POST implicit F32 exclusive", quantization: "implicit", strict: true, wantSearch: true},
		{name: "explicit POST implicit F32 ID only", quantization: "implicit", idOnly: true, noChildProj: true, wantSearch: true},
		{name: "explicit POST implicit F32 include index", quantization: "implicit", include: true, wantSearch: true},
		{name: "explicit POST implicit F32 deep page keeps entries bound", quantization: "implicit", offset: 100000, readerBound: true, wantSearch: true},
		{name: "explicit POST implicit F32 lower bound keeps entries bound", quantization: "implicit", lower: true, readerBound: true, wantSearch: true},
		{name: "nprobe-only option implicit F32", mode: "nprobe", quantization: "implicit", wantSearch: true},
		{name: "nprobe-only option explicit F32", mode: "nprobe", wantSearch: true},
		{name: "nprobe-only option include index keeps entries bound", mode: "nprobe", quantization: "implicit", include: true, readerBound: true, wantSearch: true},
		{name: "ordinary upper bound on implicit F32", mode: "ordinary", quantization: "implicit", strict: true, wantSearch: true},
		{name: "ordinary on explicit encoding keeps source sort", mode: "ordinary"},
		{name: "filtered budget 150", offset: 27, wantBudget: 150, wantSearch: true},
		{name: "filtered budget 155", offset: 28},
		{name: "smaller over-fetch factor gives budget 100", offset: 47, wantBudget: 100, wantSearch: true},
		{name: "explicit POST deep page keeps source sort", offset: 100000},
		{name: "ordinary deep page keeps entries bound", mode: "ordinary", quantization: "implicit", offset: 100000, readerBound: true, wantSearch: true},
		{name: "folded runtime offset", dynamicPage: true},
		{name: "distance used only for filtering and sort", idOnly: true, wantSearch: true},
		{name: "lower bound", lower: true},
		{name: "multiple upper bounds", twoBounds: true},
		{name: "runtime-sourced bound", runtimeBound: true},
		{name: "lossy entries", quantization: "float16"},
		{name: "asynchronous entries", async: true},
		{name: "float64 source", float64: true},
		{name: "floating key", floatKey: true},
		{name: "historical source", historical: true},
		{name: "membership", membership: true},
		{name: "include index in POST mode", include: true, wantSearch: true},
		{name: "INCLUDE mode", include: true, mode: "include"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, bindCtx, scan, scanID, index := newIvfIncludeModeTestBuilder(t)
			if tc.mode == "pre" {
				scan.TableDef.Cols[0].Typ.Id = int32(types.T_varchar)
				scan.TableDef.Cols[1].Typ.Width = tc.width
				scan.Stats = &pb.Stats{TableCnt: tc.rows}
			}
			if tc.float64 {
				scan.TableDef.Cols[1].Typ.Id = int32(types.T_array_float64)
			}
			if tc.floatKey {
				scan.TableDef.Cols[0].Typ.Id = int32(types.T_float64)
			}
			if tc.historical {
				scan.ScanSnapshot = &pb.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 1}}
			}
			quantization := "float32"
			if tc.quantization != "" {
				quantization = tc.quantization
			}
			params := map[string]string{"op_type": "vector_l2_ops", "lists": "2", "quantization": quantization}
			if tc.mode == "pre" {
				params["lists"] = "16"
			}
			if tc.quantization == "implicit" {
				delete(params, "quantization")
			}
			if tc.async {
				params["async"] = "true"
			}
			indexParams, err := json.Marshal(params)
			require.NoError(t, err)
			for _, def := range index.IndexDefs {
				def.IndexAlgoParams = string(indexParams)
				if !tc.include {
					def.IncludedColumns = nil
				}
			}
			mode := tc.mode
			if mode == "" {
				mode = "post"
			}
			rankMode := mode
			if mode == "nprobe" {
				rankMode = ""
			}
			ctx := newIvfIncludeModeVectorSortContext(scan, scanID, rankMode, 0)
			wantNprobe := uint(1)
			if mode == "ordinary" {
				ctx.rankOption = nil
				scan.TableDef.Cols[1].Typ.NotNullable = true
				wantNprobe = 10 // session probe_limit
			} else {
				ctx.rankOption.Nprobe = 1
				if tc.probes > 0 {
					ctx.rankOption.Nprobe = tc.probes
				}
			}
			ctx.hasMembership = tc.membership
			offset := tc.offset
			if offset == 0 {
				offset = 1
			}
			setIvfIncludeModeTestPagination(ctx, 3, offset)
			if tc.dynamicPage {
				ctx.resultOffset.GetLit().Src = &pb.Expr{Expr: &pb.Expr_V{V: &pb.VarRef{Name: "start_row"}}}
			}
			for _, arg := range ctx.distFnExpr.Args {
				arg.Typ = scan.TableDef.Cols[1].Typ
			}
			score, err := BindFuncExprImplByPlanExpr(t.Context(), metric.DistFn_L2Distance, ctx.distFnExpr.Args)
			require.NoError(t, err)
			ctx.distFnExpr = score.GetF()
			if tc.noChildProj {
				ctx.childNode = nil
				ctx.orderExpr = score
				ctx.sortNode.Children = []int32{scanID}
				ctx.sortNode.OrderBy = []*pb.OrderBySpec{{Expr: ctx.orderExpr}}
				ctx.projNode.Children[0] = builder.appendNode(ctx.sortNode, bindCtx)
			} else {
				childTag := builder.genNewBindTag()
				ctx.childNode = &pb.Node{
					NodeType: pb.Node_PROJECT, Children: []int32{scanID}, BindingTags: []int32{childTag},
					ProjectList: []*pb.Expr{score},
				}
				ctx.orderExpr = GetColExpr(score.Typ, childTag, 0)
				ctx.sortNode.Children = []int32{builder.appendNode(ctx.childNode, bindCtx)}
				ctx.sortNode.OrderBy = []*pb.OrderBySpec{{Expr: ctx.orderExpr}}
				ctx.projNode.Children[0] = builder.appendNode(ctx.sortNode, bindCtx)
				if !tc.idOnly {
					ctx.projNode.ProjectList = append(ctx.projNode.ProjectList, DeepCopyExpr(ctx.orderExpr))
				}

				if mode == "pre" {
					sibling := GetColExpr(scan.TableDef.Cols[0].Typ, scan.BindingTags[0], 0)
					if tc.sequence {
						sibling, err = BindFuncExprImplByPlanExpr(t.Context(), "nextval", []*pb.Expr{MakePlan2StringConstExprWithType("s")})
						require.NoError(t, err)
					}
					ctx.childNode.ProjectList = append(ctx.childNode.ProjectList, sibling)
					ctx.projNode.ProjectList = append(ctx.projNode.ProjectList, GetColExpr(sibling.Typ, childTag, 1))
				}
			}

			business, err := BindFuncExprImplByPlanExpr(t.Context(), "=", []*pb.Expr{
				GetColExpr(scan.TableDef.Cols[3].Typ, scan.BindingTags[0], 3), MakePlan2Int32ConstExprWithType(7),
			})
			require.NoError(t, err)
			op := "<="
			if tc.strict {
				op = "<"
			}
			if tc.lower {
				op = ">="
			}
			bound := makePlan2Float64ConstExprWithType(1.41421355)
			if tc.runtimeBound {
				bound.GetLit().Src = &pb.Expr{Expr: &pb.Expr_V{V: &pb.VarRef{Name: "radius"}}}
			}
			distance, err := BindFuncExprImplByPlanExpr(t.Context(), op, []*pb.Expr{score, bound})
			require.NoError(t, err)
			scan.FilterList = []*pb.Expr{business, distance}
			if tc.twoBounds {
				additional, err := BindFuncExprImplByPlanExpr(t.Context(), "<", []*pb.Expr{score, makePlan2Float64ConstExprWithType(2)})
				require.NoError(t, err)
				scan.FilterList = append(scan.FilterList, additional)
			}
			if mode == "pre" {
				scan.FilterList = append(scan.FilterList, makeIvfIncludeModeIsNotNullFilter(scan, 1))
			}
			originalFilters := DeepCopyExprList(scan.FilterList)

			_, err = builder.applyIndicesForSortUsingIvfflat(scanID, ctx, index, nil, nil)
			require.NoError(t, err)
			sort := builder.qry.Nodes[ctx.projNode.Children[0]]
			search := findIvfTableFunctionNode(builder, sort.NodeId)
			wantSearch := tc.wantSearch
			if gpumode.GpuMode {
				// GPU builds retain the implicit reader range (including PRE)
				// but fall back to a source sort for explicit encodings.
				wantSearch = tc.quantization == "implicit"
			}
			if !wantSearch {
				require.Nil(t, search)
				require.Equal(t, originalFilters, scan.FilterList)
				return
			}
			require.NotNil(t, search)
			require.EqualValues(t, 3, sort.Limit.GetLit().GetU64Val())
			require.EqualValues(t, offset, sort.Offset.GetLit().GetU64Val())
			if gpumode.GpuMode || tc.readerBound {
				r := search.IndexReaderParam.DistRange
				require.NotNil(t, r)
				if tc.lower {
					require.Equal(t, bound, r.LowerBound)
					require.Equal(t, pb.BoundType_INCLUSIVE, r.LowerBoundType)
				} else {
					require.Equal(t, bound, r.UpperBound)
					kind := pb.BoundType_INCLUSIVE
					if tc.strict {
						kind = pb.BoundType_EXCLUSIVE
					}
					require.Equal(t, kind, r.UpperBoundType)
				}
			} else {
				require.Nil(t, search.IndexReaderParam.DistRange)
			}
			if gpumode.GpuMode || (tc.readerBound && mode != "pre") {
				require.Empty(t, search.FilterList)
				if gpumode.GpuMode {
					if !tc.idOnly {
						require.Equal(t, sort.OrderBy[0].Expr, ctx.projNode.ProjectList[1])
					}
				} else if !tc.idOnly && !tc.float64 && !tc.async {
					// Non-lifted CPU searches still project the SQL F32 score.
					projected := ctx.projNode.ProjectList[1].GetF()
					require.NotNil(t, projected)
					require.Equal(t, function.EncodeOverloadID(function.IVF_F32_L2_SCORE, 0), projected.GetFunc().GetObj())
				}
				return
			}
			wantBudget := tc.wantBudget
			if wantBudget == 0 {
				wantBudget = 20
			}
			require.EqualValues(t, wantBudget, search.IndexReaderParam.Limit.GetLit().GetU64Val())
			var config vectorindex.IndexTableConfig
			require.NoError(t, json.Unmarshal([]byte(search.TblFuncExprList[0].GetLit().GetSval()), &config))
			require.Equal(t, wantNprobe, config.Nprobe)

			require.Equal(t, []*pb.Expr{business}, scan.FilterList)
			join := builder.qry.Nodes[sort.Children[0]]
			require.Equal(t, pb.Node_JOIN, join.NodeType)
			if mode == "pre" {
				require.True(t, config.FixedPreProbe)
				require.Len(t, search.RuntimeFilterProbeList, 1)
				require.True(t, search.RuntimeFilterProbeList[0].MustApply)
				inner := builder.qry.Nodes[join.Children[1]]
				require.Equal(t, search.NodeId, inner.Children[0])
				producer := builder.qry.Nodes[builder.qry.Nodes[inner.Children[1]].Children[0]]
				require.Len(t, producer.FilterList, 1)
				require.Equal(t, "=", producer.FilterList[0].GetF().Func.ObjName)
			} else {
				require.Empty(t, search.RuntimeFilterProbeList)
				require.Contains(t, join.Children, search.NodeId)
			}
			require.Len(t, search.FilterList, 1)
			predicate := search.FilterList[0].GetF()
			require.Equal(t, op, predicate.GetFunc().GetObjName())
			require.Equal(t, bound, predicate.Args[1])
			if tc.idOnly {
				require.Len(t, ctx.projNode.ProjectList, 1)
			} else {
				require.Equal(t, ctx.projNode.ProjectList[1], predicate.Args[0])
			}
			round := predicate.Args[0].GetF()
			require.Equal(t, function.EncodeOverloadID(function.IVF_F32_L2_SCORE, 0), round.GetFunc().GetObj())
			require.Equal(t, []*pb.Expr{sort.OrderBy[0].Expr}, round.Args)
			require.Equal(t, search.BindingTags[0], round.Args[0].GetCol().GetRelPos())
		})
	}
}
