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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	catalogplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/catalog"
	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"

	ivfpqrt "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfpq/plugin/runtime"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/quantizer"
)

// ivfpqCatalogHooks is the shared (stateless) catalog-hooks instance used for
// plugin-declared type validation (see pkg/indexplugin/catalog).
var ivfpqCatalogHooks = ivfpqrt.CatalogHooks{}

// BuildSecondaryIndexDefs validates the IVF-PQ index and builds its hidden tables.
func (Hooks) BuildSecondaryIndexDefs(
	ctx planplugin.CompilerContext,
	indexInfo *tree.Index,
	colMap map[string]*plan.ColDef,
	existedIndexes []*plan.IndexDef,
	pkeyName string,
) ([]*plan.IndexDef, []*plan.TableDef, error) {

	if pkeyName == "" || pkeyName == catalog.FakePrimaryKeyColName {
		return nil, nil, moerr.NewInternalErrorNoCtx("primary key cannot be empty for ivfpq index")
	}
	pk, ok := colMap[pkeyName]
	if !ok {
		return nil, nil, moerr.NewInternalErrorNoCtx("primary key column not found for ivfpq index")
	}
	if !catalogplugin.SupportsPrimaryKeyType(ivfpqCatalogHooks, types.T(pk.Typ.Id)) {
		return nil, nil, moerr.NewInternalErrorNoCtx("type of primary key must be int64")
	}

	indexParts := make([]string, 1)

	// Validate: only 1 column of VECF32
	{
		if len(indexInfo.KeyParts) != 1 {
			return nil, nil, moerr.NewNotSupported(ctx.GetContext(), "don't support multi column IVFPQ vector index")
		}
		name := indexInfo.KeyParts[0].ColName.ColName()
		indexParts[0] = name
		if _, ok := colMap[name]; !ok {
			return nil, nil, moerr.NewInvalidInputf(ctx.GetContext(), "column '%s' is not exist", indexInfo.KeyParts[0].ColName.ColNameOrigin())
		}
		if !catalogplugin.SupportsVectorType(ivfpqCatalogHooks, types.T(colMap[name].Typ.Id)) {
			return nil, nil, moerr.NewNotSupported(ctx.GetContext(), "IvfPQ only supports VECF32 / VECF16 base column types")
		}
		// QUANTIZATION is downcast-only: the storage element must be the same width
		// or narrower than the base column (f16 base -> int8/uint8 OK; f16 base ->
		// float32 is an upcast and rejected). Mirrors ivfflat's guard.
		if indexInfo.IndexOption != nil && indexInfo.IndexOption.Quantization != "" {
			if qt, ok := quantizer.ToVectorType(indexInfo.IndexOption.Quantization); ok {
				// bf16 storage does not exist on the GPU (cuVS/cgo has no bfloat16
				// index or quantizer), so reject it explicitly rather than silently
				// falling back to f32 storage. Supported cuvs storage = f16/int8/uint8.
				if qt == types.T_array_bf16 {
					return nil, nil, moerr.NewNotSupportedf(ctx.GetContext(),
						"IvfPQ does not support '%s' quantization (no GPU bfloat16 storage); use 'float16', 'int8', or 'uint8'",
						indexInfo.IndexOption.Quantization)
				}
				if err := quantizer.CheckNoUpcast("IvfPQ", indexInfo.IndexOption.Quantization,
					types.T(colMap[name].Typ.Id)); err != nil {
					return nil, nil, err
				}
				// int8/uint8 quantization is L2-only (the affine quantizer breaks
				// inner-product / cosine geometry). Gated by the per-algo catalog
				// hook — the single home shared with REINDEX
				// (compile/ValidateReindexParams) — so CREATE and REINDEX cannot
				// drift. (bf16 and width/upcast are rejected above with base-column-
				// aware messages before reaching here.)
				if err := ivfpqCatalogHooks.ValidQuantization(
					indexInfo.IndexOption.Quantization, indexInfo.IndexOption.AlgoParamVectorOpType); err != nil {
					return nil, nil, err
				}
			}
		}
		for _, existedIndex := range existedIndexes {
			if existedIndex.IndexAlgo == catalog.MoIndexIvfpqAlgo.ToString() && existedIndex.Parts[0] == name {
				return nil, nil, moerr.NewNotSupported(ctx.GetContext(), "Multiple IVFPQ indexes are not allowed to use the same column")
			}
		}
	}

	if indexInfo.IndexOption != nil {
		if err := planplugin.ValidateIncludeColumns(ctx, indexInfo.IndexOption.IncludeColumns, colMap, indexParts[0], pkeyName, ivfpqCatalogHooks.SupportedIncludeColumnTypes()); err != nil {
			return nil, nil, err
		}
	}

	indexDefs, tableDefs, err := planplugin.BuildVectorIndexTables(ctx, indexInfo, indexParts, planplugin.VectorTableLayout{
		MetadataType: catalog.Ivfpq_TblType_Metadata,
		StorageType:  catalog.Ivfpq_TblType_Storage,
		ExtraTables:  1, // Ignored rows.
		TagInKey:     true,
	})
	if err != nil {
		return nil, nil, err
	}

	// Track rows whose vector the index cannot store.
	{
		indexDef, tableDef, err := planplugin.BuildIgnoredTableDefs(ctx, indexInfo, indexParts, pk)
		if err != nil {
			return nil, nil, err
		}
		indexDefs = append(indexDefs, indexDef)
		tableDefs = append(tableDefs, tableDef)
	}
	return indexDefs, tableDefs, nil
}

// BuildFullTextIndexDefs is unreachable for ivfpq — the plan-build
// dispatch only routes *tree.FullTextIndex parse trees to the fulltext
// plugin. Returning an error here makes any misrouting visible.
func (Hooks) BuildFullTextIndexDefs(
	_ planplugin.CompilerContext,
	_ *tree.FullTextIndex,
	_ map[string]*plan.ColDef,
	_ []*plan.IndexDef,
	_ string,
) ([]*plan.IndexDef, []*plan.TableDef, error) {
	return nil, nil, moerr.NewNotSupportedNoCtx("ivfpq plugin does not build fulltext indexes")
}
