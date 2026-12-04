// Copyright 2024 Matrix Origin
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
	ivfpqplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfpq/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
)

type ivfpqIndexContext struct {
	vecCtx       *vectorSortContext
	metaDef      *plan.IndexDef
	idxDef       *plan.IndexDef
	vecLitArg    *plan.Expr
	origFuncName string
	partPos      int32
	partType     plan.Type
	pkPos        int32
	pkType       plan.Type
	nThread      int64
	batchWindow  int64
	nProbe       int64
	gpuMultiSim  int64
}

func (builder *QueryBuilder) prepareIvfpqIndexContext(vecCtx *vectorSortContext, multiTableIndex *MultiTableIndex) (*ivfpqIndexContext, error) {
	if vecCtx == nil || multiTableIndex == nil {
		return nil, nil
	}
	if vecCtx.distFnExpr == nil {
		return nil, nil
	}

	if vecCtx.rankOption != nil && vecCtx.rankOption.Mode == "force" {
		return nil, nil
	}

	rewriteAllowed, err := builder.validateVectorIndexSortRewrite(vecCtx)
	if err != nil || !rewriteAllowed {
		return nil, err
	}

	metaDef := multiTableIndex.IndexDefs[catalog.Ivfpq_TblType_Metadata]
	idxDef := multiTableIndex.IndexDefs[catalog.Ivfpq_TblType_Storage]
	if metaDef == nil || idxDef == nil {
		return nil, nil
	}

	params, err := decodeVectorIndexAlgoParams(metaDef.IndexAlgoParams)
	if err != nil {
		return nil, nil
	}
	opType, ok := vectorIndexStringParam(params, catalog.IndexAlgoParamOpType)
	if !ok {
		return nil, nil
	}

	origFuncName := vecCtx.distFnExpr.Func.ObjName
	// An index serves this distance function when its op_type is metric-equivalent to the
	// query's, not only when it is the canonical one — vector_l2_ops and vector_l2sq_ops
	// build the same index and both answer l2_distance / l2_distance_sq (#25966).
	if !metric.OpTypeServesDistFunc(opType, origFuncName) {
		return nil, nil
	}

	keyPart := idxDef.Parts[0]
	partPos := vecCtx.scanNode.TableDef.Name2ColIndex[keyPart]
	partType := vecCtx.scanNode.TableDef.Cols[partPos].Typ
	_, vecLitArg, found := builder.getArgsFromDistFn(vecCtx.distFnExpr, partPos, nodeBindingTag(vecCtx.scanNode))
	if !found {
		return nil, nil
	}

	pkPos := vecCtx.scanNode.TableDef.Name2ColIndex[vecCtx.scanNode.TableDef.Pkey.PkeyColName]
	pkType := vecCtx.scanNode.TableDef.Cols[pkPos].Typ

	nThread, err := builder.resolveInt64Variable("ivfpq_threads_search", 0)
	if err != nil {
		return nil, err
	}

	batchWindow, err := builder.resolveInt64Variable("ivfpq_batch_window", 0)
	if err != nil {
		return nil, err
	}

	nProbe, err := builder.resolveInt64Variable("probe_limit", 20)
	if err != nil {
		return nil, err
	}
	if vecCtx.rankOption != nil && vecCtx.rankOption.Nprobe > 0 {
		nProbe = int64(vecCtx.rankOption.Nprobe)
	}

	gpuMultiSim, err := builder.resolveInt64Variable("gpu_multi_simulation", 0)
	if err != nil {
		return nil, err
	}

	// Checked once the index is known to serve the query: another index on the table may.
	if err := checkVectorSearchMode(builder.GetContext(), vecCtx, catalog.MoIndexIvfpqAlgo.ToString()); err != nil {
		return nil, err
	}
	return &ivfpqIndexContext{
		vecCtx:       vecCtx,
		metaDef:      metaDef,
		idxDef:       idxDef,
		vecLitArg:    vecLitArg,
		origFuncName: origFuncName,
		partPos:      partPos,
		partType:     partType,
		pkPos:        pkPos,
		pkType:       pkType,
		nThread:      nThread,
		batchWindow:  batchWindow,
		nProbe:       nProbe,
		gpuMultiSim:  gpuMultiSim,
	}, nil
}

func (builder *QueryBuilder) applyIndicesForSortUsingIvfpq(nodeID int32, vecCtx *vectorSortContext, multiTableIndex *MultiTableIndex, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	return builder.applyIndicesForSortUsingIvfpqWithColRefCnt(nodeID, vecCtx, multiTableIndex, nil, idxColMap)
}

func (builder *QueryBuilder) applyIndicesForSortUsingIvfpqWithColRefCnt(nodeID int32, vecCtx *vectorSortContext, multiTableIndex *MultiTableIndex, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {

	if !hasCompleteVectorPagination(vecCtx) || vecCtx.sortNode == nil || vecCtx.scanNode == nil {
		return nodeID, nil
	}

	ivfpqCtx, err := builder.prepareIvfpqIndexContext(vecCtx, multiTableIndex)
	if err != nil || ivfpqCtx == nil {
		return nodeID, err
	}
	if vectorRankMode(vecCtx) == "auto" {
		// pre differs from post with any filter but a distance range predicate: INCLUDE
		// and primary-key filters run in the search, any other through membership. Under
		// a MATCH filter post already runs the PRE shape.
		branch := func(root int32, branchCtx *vectorSortContext, branchMap map[[2]int32]*plan.Expr) (int32, error) {
			return builder.applyIndicesForSortUsingIvfpqWithColRefCnt(root, branchCtx, multiTableIndex, colRefCnt, branchMap)
		}
		withPre := hasNonDistFnFilter(vecCtx.scanNode.FilterList, vecCtx.scanNode.BindingTags[0], ivfpqCtx.partPos, ivfpqCtx.origFuncName, ivfpqCtx.vecLitArg) &&
			!builder.scanHasMatchedFullTextFilter(vecCtx.scanNode)
		return builder.buildAdaptiveModeTop(nodeID, vecCtx, idxColMap, branch, withPre)
	}

	return builder.applyCuvsIndexSearchScan(nodeID, vecCtx, idxColMap, cuvsSearchScan{
		algo:         "IVF-PQ",
		alias:        "mo_ivfpq_alias",
		metaDef:      ivfpqCtx.metaDef,
		idxDef:       ivfpqCtx.idxDef,
		metaRole:     catalog.Ivfpq_TblType_Metadata,
		storageRole:  catalog.Ivfpq_TblType_Storage,
		cols:         ivfpqplan.IVFPQSearchColDefs,
		vecLitArg:    ivfpqCtx.vecLitArg,
		origFuncName: ivfpqCtx.origFuncName,
		partPos:      ivfpqCtx.partPos,
		pkPos:        ivfpqCtx.pkPos,
		pkType:       ivfpqCtx.pkType,
		colRefCnt:    colRefCnt,
		algoOptions: func(filterJSON string, iterative bool) ([]byte, error) {
			return ivfpqplan.EncodeScanOptions(ivfpqplan.ScanOptions{
				ThreadsSearch:      ivfpqCtx.nThread,
				BatchWindow:        ivfpqCtx.batchWindow,
				GpuMultiSimulation: ivfpqCtx.gpuMultiSim,
				Nprobe:             uint(ivfpqCtx.nProbe),
				KeyPartType:        ivfpqCtx.partType.Id,
				FilterJSON:         filterJSON,
				Iterative:          iterative,
			})
		},
	})
}
