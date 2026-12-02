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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/quantizer"
)

// attachIvfFallbackBounds reads quantizer training parameters in the same SQL
// statement and at the same snapshot as the base rows. No GROUP BY means the
// right side of the cross join yields exactly one row, even for an older index
// with no training metadata (both bounds NULL, identity mapping).
func (builder *QueryBuilder) attachIvfFallbackBounds(ctx *BindContext, input int32,
	scan *plan.Node, meta *plan.IndexDef, quant string) (int32, *plan.Expr, *plan.Expr, error) {
	qt, _ := quantizer.ToVectorType(quant)
	// typeswitch:partial Only the two integer quantizers have affine training bounds.
	if qt != types.T_array_int8 && qt != types.T_array_uint8 {
		null := makePlan2NullConstExprWithType()
		null.Typ = makePlan2Type(&doubleType)
		return input, null, DeepCopyExpr(null), nil
	}
	ref, def, err := builder.compCtx.ResolveIndexTableByRef(scan.ObjRef, meta.IndexTableName, scan.ScanSnapshot, nil)
	if err != nil {
		return -1, nil, nil, err
	}
	if ref == nil || def == nil || len(def.Cols) < 2 || def.Cols[0].Name != catalog.SystemSI_IVFFLAT_TblCol_Metadata_key ||
		def.Cols[1].Name != catalog.SystemSI_IVFFLAT_TblCol_Metadata_val {
		return -1, nil, nil, moerr.NewInternalErrorf(builder.GetContext(), "invalid IVF metadata table %s", meta.IndexTableName)
	}
	tag := builder.genNewBindTag()
	builder.addNameByColRef(tag, def)
	metaScan := builder.appendNode(&plan.Node{
		NodeType: plan.Node_TABLE_SCAN, ObjRef: ref, TableDef: def, BindingTags: []int32{tag},
		ParentObjRef: DeepCopyObjectRef(scan.ObjRef), ScanSnapshot: DeepCopySnapshot(scan.ScanSnapshot),
		IndexScanInfo: plan.IndexScanInfo{
			IsIndexScan: true, IndexName: meta.IndexName, BelongToTable: scan.ObjRef.ObjName,
			Parts: slices.Clone(meta.Parts), IsUnique: meta.Unique, IndexTableName: meta.IndexTableName,
		},
	}, ctx)

	c := &exprChain{ctx: builder.GetContext()}
	aggs := make([]*plan.Expr, 0, 2)
	for _, key := range []string{catalog.SystemSI_IVFFLAT_Metadata_QuantizeMin, catalog.SystemSI_IVFFLAT_Metadata_QuantizeMax} {
		match := c.bind("=", GetColExpr(def.Cols[0].Typ, tag, 0), MakePlan2StringConstExprWithType(key))
		picked := c.bind("case", match, GetColExpr(def.Cols[1].Typ, tag, 1), makePlan2NullConstExprWithType())
		aggs = append(aggs, c.bind("max", c.cast(picked, makePlan2Type(&doubleType))))
	}
	if c.err != nil {
		return -1, nil, nil, c.err
	}
	groupTag, aggTag := builder.genNewBindTag(), builder.genNewBindTag()
	agg := builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{metaScan}, AggList: aggs,
		BindingTags: []int32{groupTag, aggTag}, SpillMem: builder.aggSpillMem,
	}, ctx)
	root := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{input, agg},
	}, ctx)
	return root, GetColExpr(aggs[0].Typ, aggTag, 0), GetColExpr(aggs[1].Typ, aggTag, 1), nil
}
