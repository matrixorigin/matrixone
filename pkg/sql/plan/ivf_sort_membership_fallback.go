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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
)

// guardIvfMembershipSort keeps a derived Top-K with no projecting parent an
// exact sort. Its SEMI join already qualifies the rows, but a tolerant async
// index must still exclude unrepresentable vectors before non-NULL scoring.
func (builder *QueryBuilder) guardIvfMembershipSort(id int32, sort *plan.Node) (int32, error) {
	if builder.sqlCalcFoundRows || sort.Limit == nil || sort.RankOption != nil || len(sort.OrderBy) != 1 {
		return id, nil
	}
	join, project := builder.resolveJoinNodeForVectorSort(sort)
	if join == nil || join.JoinType != plan.Node_SEMI || len(join.Children) != 2 {
		return id, nil
	}
	vc := builder.buildVectorSortContextThroughMembershipJoin(nil, join, project, sort, sort.OrderBy[0].Expr)
	if vc == nil || vc.distFnExpr.GetFunc() == nil {
		return id, nil
	}
	if _, ok := metric.DistFuncOpTypes[vc.distFnExpr.Func.ObjName]; !ok {
		return id, nil
	}
	for _, arg := range vc.distFnExpr.Args {
		if ContainsVolatileFunction(arg) || ContainsSequenceFunction(arg) {
			return id, nil
		}
	}
	if !builder.vectorPreFilterReplaySafe(vc) {
		return id, nil
	}
	indexes, err := builder.collectVectorIndexes(vc.scanNode)
	// There is no selected ANN path at this anchor; do not choose a storage
	// domain on a table with competing vector indexes.
	if err != nil || len(indexes) != 1 {
		return id, err
	}
	for _, index := range indexes {
		meta := index.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Metadata]
		if !catalog.IsIvfIndexAlgo(index.IndexAlgo) || meta == nil {
			return id, nil
		}
		async, err := catalog.IndexParamAsync(meta.IndexAlgoParams)
		if err != nil || !async {
			return id, err
		}
		budget, err := catalog.IndexParamMaxBadRecords(meta.IndexAlgoParams)
		if err != nil || budget == 0 {
			return id, err
		}
		ivf, err := builder.prepareIvfIndexContext(vc, index)
		if err != nil || ivf == nil {
			return id, err
		}
		root, err := builder.ivfExactFallback(id, ivf, async, ivf.vecLitArg)
		if err == nil && root != id {
			err = builder.recordPreparedPluginDependencies(vc.scanNode)
		}
		return root, err
	}
	return id, nil
}
