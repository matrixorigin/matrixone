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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

func TestIvfFallbackQuantizerBounds(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
	ctx := NewBindContext(builder, nil)
	input := ivfTestJoinNode(builder, ctx, vecType(types.T_array_float32, 2))
	scan := builder.qry.Nodes[input]
	scan.ObjRef.SchemaName = "constraint_test"
	scan.ScanSnapshot = &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 123}}
	meta := &plan.IndexDef{IndexName: "idx_v", IndexTableName: catalog.SecondaryIndexTableNamePrefix + "meta"}

	for _, quant := range []string{"", "float16", "bf16", "float32"} {
		before := len(builder.qry.Nodes)
		root, lo, hi, err := builder.attachIvfFallbackBounds(ctx, input, scan, nil, quant)
		require.NoError(t, err)
		require.Equal(t, input, root)
		require.Len(t, builder.qry.Nodes, before)
		for _, b := range []*plan.Expr{lo, hi} {
			require.True(t, b.GetLit().GetIsnull())
			require.Equal(t, int32(types.T_float64), b.Typ.Id)
		}
	}

	for _, quant := range []string{"int8", "uint8"} {
		root, lo, hi, err := builder.attachIvfFallbackBounds(ctx, input, scan, meta, quant)
		require.NoError(t, err)
		join := builder.qry.Nodes[root]
		require.Equal(t, input, join.Children[0])
		agg := builder.qry.Nodes[join.Children[1]]
		require.Equal(t, plan.Node_AGG, agg.NodeType)
		require.Empty(t, agg.GroupBy, "empty metadata must still supply exactly one row")
		require.Len(t, agg.AggList, 2)
		for i, b := range []*plan.Expr{lo, hi} {
			require.Equal(t, agg.BindingTags[1], b.GetCol().RelPos)
			require.Equal(t, int32(i), b.GetCol().ColPos)
			require.Equal(t, int32(types.T_float64), b.Typ.Id)
		}
		metaScan := builder.qry.Nodes[agg.Children[0]]
		require.Equal(t, scan.ScanSnapshot, metaScan.ScanSnapshot)
		require.Equal(t, scan.ObjRef, metaScan.ParentObjRef)
		require.True(t, metaScan.IndexScanInfo.IsIndexScan)
		require.Equal(t, meta.IndexTableName, metaScan.ObjRef.ObjName)
	}
}
