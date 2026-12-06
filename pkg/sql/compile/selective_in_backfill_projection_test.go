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

package compile

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/indexbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestSelectiveInBackfillProbeProjection(t *testing.T) {
	for _, name := range []string{
		"standalone", "join_limit", "parent_projection", "group", "empty_group", "shuffle",
		"remote", "unmarked", "required", "computed_scan_projection", "zero_columns", "partial_results", "scan_aggregates",
	} {
		t.Run(name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			defer proc.Free()
			c := &Compile{proc: proc, addr: "cn1:6001", execType: plan2.ExecTypeTP,
				anal: &AnalyzeModule{curNodeIdx: 7, isFirst: true}}

			key := types.T_int32.ToType().PlanType()
			payload := types.T_varchar.ToType().PlanType()
			left := &plan.Node{NodeType: plan.Node_TABLE_SCAN}
			right := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ExtraOptions: plan2.SelectiveInBackfillOption,
				IndexScanInfo: plan.IndexScanInfo{IsIndexScan: true}}
			spec := &plan.RuntimeFilterSpec{Tag: 9, UpperLimit: 1, MustApply: name == "required"}
			node := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INDEX,
				Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}, RuntimeFilterBuildList: []*plan.RuntimeFilterSpec{spec},
				ProjectList: []*plan.Expr{plan2.GetColExpr(key, 0, 2), plan2.GetColExpr(payload, 0, 0)}}
			scan := table_scan.NewArgument().WithTypes([]plan.Type{key, key, payload})
			scan.SetAnalyzeControl(3, true)
			scan.SetIsLast(true)
			scan.ProjectList = []*plan.Expr{plan2.GetColExpr(payload, 0, 2), plan2.GetColExpr(key, 0, 0), plan2.GetColExpr(key, 0, 1)}
			scan.Attrs = []string{"fake_pk", "k", "payload"}
			scan.OutputAllocation = proc.Mp()
			residual, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, ">", []*plan.Expr{
				plan2.GetColExpr(key, 0, 1), plan2.MakePlan2Int32ConstExprWithType(1),
			})
			require.NoError(t, err)
			scan.FilterExprs = []*plan.Expr{residual}

			addr := c.addr
			switch name {
			case "join_limit":
				node.Limit = plan2.MakePlan2Uint64ConstExprWithType(1)
			case "remote":
				addr = "cn2:6001"
			case "unmarked":
				right.ExtraOptions = ""
			case "computed_scan_projection":
				scan.ProjectList[1] = plan2.MakePlan2Int32ConstExprWithType(42)
			case "zero_columns":
				node.ProjectList = nil
			case "scan_aggregates":
				left.AggList = []*plan.Expr{plan2.MakePlan2Int32ConstExprWithType(1)}
			}
			original := scan.ProjectList
			probe, build := newScope(Remote), newScope(Remote)
			probe.NodeInfo = engine.Node{Addr: addr, Mcpu: 1, CNCNT: 1}
			build.NodeInfo = probe.NodeInfo
			probe.RootOp = scan
			probe.HasPartialResults = name == "partial_results"
			hiddenScan := table_scan.NewArgument()
			build.RootOp = hiddenScan
			scopes := c.compileJoin(node, left, right, []*Scope{probe}, []*Scope{build})
			defer ReleaseScopes(scopes)
			require.Len(t, scopes, 1)
			require.Same(t, probe, scopes[0])
			require.Len(t, probe.PreScopes, 1)
			require.Same(t, build, probe.PreScopes[0])
			require.IsType(t, &indexbuild.IndexBuild{}, build.RootOp)
			require.Same(t, spec, build.RootOp.(*indexbuild.IndexBuild).RuntimeFilterSpec)
			require.Same(t, hiddenScan, build.RootOp.GetOperatorBase().GetChildren(0))
			require.Same(t, residual, scan.FilterExprs[0])
			switch name {
			case "standalone", "join_limit", "parent_projection", "group", "empty_group", "shuffle":
			default:
				require.Equal(t, vm.IndexJoin, probe.RootOp.OpType())
				require.Empty(t, c.anal.fusedBackfillOutputs)
				require.Equal(t, 7, probe.RootOp.GetOperatorBase().GetIdx())
				require.Same(t, scan, probe.RootOp.GetOperatorBase().GetChildren(0))
				require.Equal(t, original, scan.ProjectList)
				return
			}

			require.Same(t, scan, probe.RootOp)
			if name == "join_limit" {
				require.Empty(t, c.anal.fusedBackfillOutputs, "LIMIT owns the join's output")
			} else {
				require.Equal(t, []fusedBackfillOutput{{join: 7, scan: 3}}, c.anal.fusedBackfillOutputs)
			}
			require.Equal(t, 3, scan.GetIdx())
			require.True(t, scan.IsFirst)
			require.True(t, scan.IsLast)
			require.Equal(t, []*plan.Expr{original[2], original[0]}, scan.ProjectList)
			switch name {
			case "parent_projection":
				// The scan already has a physical projection. The next logical
				// projection must stay above it, with positions in the output schema.
				c.compileProjection(&plan.Node{ProjectList: []*plan.Expr{
					plan2.GetColExpr(key, 0, 0), plan2.GetColExpr(payload, 0, 1),
				}}, scopes)
				require.Equal(t, vm.Projection, probe.RootOp.OpType())
			case "group", "empty_group":
				parent := group.NewArgument()
				parent.NeedEval = true
				parent.Aggs = []aggexec.AggFuncExecExpression{
					aggexec.MakeAggFunctionExpression(aggexec.AggIdOfCountStar, false,
						[]*plan.Expr{plan2.MakePlan2Int32ConstExprWithType(1)}, nil),
					aggexec.MakeAggFunctionExpression(aggexec.AggIdOfSum, false,
						[]*plan.Expr{plan2.GetColExpr(key, 0, 0)}, nil),
				}
				probe.setRootOperator(parent)
			case "shuffle":
				parent := shuffle.NewArgument()
				parent.BucketNum = 2
				parent.ShuffleType = int32(plan.ShuffleType_Hash)
				probe.setRootOperator(parent)
			}
			reader := &selectiveProjectionReader{t: t, publish: name == "parent_projection", empty: name == "empty_group"}
			scan.Reader = reader
			root := probe.RootOp
			defer func() {
				if root != scan {
					vm.Reset(root, proc, false, nil)
					vm.Free(root, proc, false, nil)
				}
				vm.Reset(scan, proc, false, nil)
				vm.Free(scan, proc, false, nil)
				require.True(t, reader.closed)
				require.Zero(t, proc.Mp().CurrNB())
			}()
			require.NoError(t, vm.Prepare(root, proc))

			if name == "group" || name == "empty_group" {
				result, err := vm.Exec(root, proc)
				require.NoError(t, err)
				require.Equal(t, 1, result.Batch.RowCount())
				count := vector.GetFixedAtNoTypeCheck[int64](result.Batch.Vecs[0], 0)
				if name == "empty_group" {
					require.Zero(t, count)
					require.True(t, result.Batch.Vecs[1].IsNull(0))
				} else {
					require.EqualValues(t, 2, count)
					require.EqualValues(t, 6, vector.GetFixedAtNoTypeCheck[int64](result.Batch.Vecs[1], 0))
				}
				return
			}
			var keys []int32
			values := make(map[int32]string)
			for call := 0; ; call++ {
				require.Less(t, call, 8, "small scan or shuffle must reach EOF")
				result, err := vm.Exec(root, proc)
				require.NoError(t, err)
				if result.Batch == nil {
					break
				}
				require.False(t, result.Batch.HasSelection(), "the root must publish flat rows")
				if result.Batch.IsEmpty() {
					continue
				}
				if name == "standalone" {
					require.Same(t, reader.payload, result.Batch.Vecs[1], "flat output must not copy the payload")
				}
				for i, key := range vector.MustFixedColNoTypeCheck[int32](result.Batch.Vecs[0]) {
					keys = append(keys, key)
					values[key] = string(result.Batch.Vecs[1].GetBytesAt(i))
				}
			}
			require.ElementsMatch(t, []int32{2, 4}, keys)
			require.Equal(t, map[int32]string{2: strings.Repeat("x", 2048), 4: "last"}, values)
		})
	}
}

func TestFusedBackfillAnalyzeOutput(t *testing.T) {
	a := &AnalyzeModule{fusedBackfillOutputs: []fusedBackfillOutput{{join: 1, scan: 0}}}
	nodes := []*plan.Node{{}, {}}
	a.applyFusedBackfillOutputs(nodes)
	require.Nil(t, nodes[1].AnalyzeInfo, "an unobserved partial scan supplies no counters")

	nodes[0].AnalyzeInfo = &plan.AnalyzeInfo{OutputRows: 3, OutputSize: 522, OutrowsMin: 1, OutrowsMax: 2, ScanBytes: 8192}
	a.applyFusedBackfillOutputs(nodes)
	nodes[1].AnalyzeInfo.InputRows = 7 // independent IndexBuild counters
	a.applyFusedBackfillOutputs(nodes)
	require.Equal(t, &plan.AnalyzeInfo{InputRows: 7, OutputRows: 3, OutputSize: 522, OutrowsMin: 1, OutrowsMax: 2}, nodes[1].AnalyzeInfo)
	require.EqualValues(t, 8192, nodes[0].AnalyzeInfo.ScanBytes)
}

// Exercise reader projection policy and both downstream output shapes while
// the optional PK filter is absent (PASS).
type selectiveProjectionReader struct {
	pipelineAccountReader
	t       *testing.T
	publish bool
	empty   bool
	payload *vector.Vector
}

func (r *selectiveProjectionReader) ReadWithFilter(_ context.Context, _ []string, _ []int, filter *engine.ReaderFilterRequest, mp *mpool.MPool, out *batch.Batch) (bool, error) {
	if r.done {
		return true, nil
	}
	r.done = true
	require.Equal(r.t, r.publish, filter.PublishSelection)
	require.Equal(r.t, engine.ReaderColumnUnused, filter.ColumnUse(0, len(out.Vecs)))
	r.payload = out.Vecs[2]
	keys := []int32{0, 2, 0, 4}
	if r.empty {
		clear(keys)
	}
	require.NoError(r.t, vector.AppendFixedList(out.Vecs[1], keys, nil, mp))
	for _, value := range []string{"excluded", strings.Repeat("x", 2048), "excluded", "last"} {
		require.NoError(r.t, vector.AppendBytes(r.payload, []byte(value), false, mp))
	}
	out.SetRowCount(4)
	if !r.publish {
		_, err := filter.Apply(out, []int{1, 2})
		return false, err
	}
	result, err := filter.Select(out, []int{1, 2})
	if err != nil {
		return false, err
	}
	sel, err := out.OwnSelection(mp, out.RowCount())
	if err != nil {
		return false, err
	}
	for _, row := range filter.RowList(result) {
		sel.Add(uint64(row))
	}
	out.SetSelection(sel)
	return false, nil
}
