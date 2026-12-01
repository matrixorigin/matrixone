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

// Package compile implements the IVF-PQ index's DDL hooks.
package compile

import (
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	cuvscdc "github.com/matrixorigin/matrixone/pkg/vectorindex/cuvs"
	cuvscompile "github.com/matrixorigin/matrixone/pkg/vectorindex/cuvs/compile"
	ivfpqruntime "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfpq/plugin/runtime"
)

// actionIvfpqReindex mirrors idxcron.Action_*. Inlined to avoid an
// import cycle through pkg/vectorindex/idxcron. Stays in lock-step with
// pkg/vectorindex/ivfpq/plugin/runtime/runtime.go:48.
const actionIvfpqReindex = "ivfpq_reindex"

// Hooks implements the IVF-PQ DDL hooks.
type Hooks struct{}

const threadsBuildVar = "ivfpq_threads_build"

// HandleCreateIndex builds inline by default. ASYNC defers the initial build
// to the CDC job's source snapshot.
func (h Hooks) HandleCreateIndex(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef) error {
	async, err := catalog.IndexParamAsync(indexDefs[catalog.Ivfpq_TblType_Metadata].GetIndexAlgoParams())
	if err != nil {
		return err
	}
	return h.handleCreate(ctx, indexDefs, !async, false)
}

// HandleReindex uses the shared build path. An inline rebuild publishes the
// replacement model before handing off forward changes to CDC.
func (h Hooks) HandleReindex(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef, forceSync bool, _ bool) error {
	return h.handleCreate(ctx, indexDefs, forceSync, true)
}

func (Hooks) RequiresSyncReindex(table *plan.TableDef, index *plan.IndexDef, oldParams, newParams map[string]string) bool {
	return cuvscdc.ReindexChangesStorageType(table, index, oldParams[catalog.Quantization], newParams[catalog.Quantization])
}

// RestoreInitSQL is bypassed for full-source initializers.
func (Hooks) RestoreInitSQL(compileplugin.CompileContext, map[string]*plan.IndexDef) (bool, string, error) {
	return false, "", nil
}

// handleCreate runs the build in the current transaction if forceSync is set.
// Otherwise ISCP builds it from a committed snapshot.
func (h Hooks) handleCreate(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef, forceSync, reindex bool) error {
	logutil.Infof("[plugin] ivfpq handleCreate: isFrontend=%v forceSync=%v defs=%d", ctx.IsFrontend(), forceSync, len(indexDefs))
	// 0. experimental flag gate (mirrors HNSW's check at ddl_index_algo.go:627).
	// Frontend-only: re-entry from background (idxcron ALTER REINDEX,
	// ProcessInitSQL) must not re-check the flag, since (a) it may have
	// been toggled off since the original CREATE INDEX, and (b) the
	// background context's resolver may not surface the user's value.
	if ctx.IsFrontend() {
		if ok, err := ctx.IsExperimentalEnabled(ivfpqruntime.IvfpqIndexFlag); err != nil {
			return err
		} else if !ok {
			return moerr.NewInternalErrorNoCtx("experimental_ivfpq_index is not enabled")
		}
	}

	// 1. static check
	if len(indexDefs) != 2 {
		return moerr.NewInternalErrorNoCtx("invalid ivfpq index table definition")
	}
	metaDef := indexDefs[catalog.Ivfpq_TblType_Metadata]
	if metaDef == nil {
		return moerr.NewInternalErrorNoCtx("ivfpq_meta index definition not found")
	}
	storageDef := indexDefs[catalog.Ivfpq_TblType_Storage]
	if storageDef == nil {
		return moerr.NewInternalErrorNoCtx("ivfpq_index index definition not found")
	}
	if len(metaDef.Parts) != 1 {
		return moerr.NewInternalErrorNoCtx("invalid ivfpq index part must be 1.")
	}

	// 2. create hidden tables
	if info := ctx.IndexInfo(); info != nil {
		for _, table := range info.GetIndexTables() {
			if err := ctx.BuildIndexTable(table); err != nil {
				return err
			}
		}
	}

	// Skip index data population for CCPR tables when this is a CCPR task
	// transaction. The index data will be synced via CCPR data
	// synchronization instead.
	originalTableDef := ctx.OriginalTableDef()
	if ctx.IsCCPRTaskTransaction() && ctx.IsTableFromPublication(originalTableDef) {
		return nil
	}

	if forceSync {
		statements, err := h.SourceSnapshotInitSQL(ctx, indexDefs)
		if err != nil {
			return err
		}
		cache.Cache.RemoveCuvs(storageDef.IndexTableName)
		if reindex {
			if err := cuvscdc.ReplaceSnapshot(ctx.QryDatabase(), originalTableDef, storageDef, statements, ctx.RunSqlWithResult); err != nil {
				return err
			}
		} else {
			for _, sql := range statements {
				if err := ctx.RunSql(sql); err != nil {
					return err
				}
			}
		}
	}
	db := ctx.QryDatabase()
	if err := ctx.DropIndexCdcTask(originalTableDef, db, originalTableDef.Name, metaDef.IndexName); err != nil {
		return err
	}
	sinkerType := ctx.SinkerTypeFromAlgo(catalog.MoIndexIvfpqAlgo.ToString())
	if err := ctx.CreateIndexSnapshotCdcTask(metaDef.IndexName, sinkerType, forceSync, h.SourceSnapshotBuildVars()); err != nil {
		return err
	}
	if err := registerIdxcronUpdate(ctx, metaDef, db, originalTableDef); err != nil {
		return err
	}
	if forceSync && reindex {
		cache.Cache.RemoveCuvsOnCommit(ctx.TxnOperator(), storageDef.IndexTableName)
	}
	return nil
}

func (Hooks) SourceSnapshotBuildVars() []string {
	return []string{threadsBuildVar, cuvscompile.GPUMultiSimulationVar}
}

// SourceSnapshotInitSQL replaces the complete model from a single source snapshot.
func (Hooks) SourceSnapshotInitSQL(ctx compileplugin.SourceSnapshotContext, defs map[string]*plan.IndexDef) ([]string, error) {
	return cuvscompile.SourceSnapshotSQL(ctx, catalog.MoIndexIvfpqAlgo, threadsBuildVar,
		defs[catalog.Ivfpq_TblType_Metadata], defs[catalog.Ivfpq_TblType_Storage])
}

// registerIdxcronUpdate writes the cron task's frozen-metadata row into
// mo_index_update via the BuildIdxcronMetadata + RegisterIdxcronUpdate
// pattern shared with IVF-FLAT (see ivfflat/plugin/compile/compile.go:452).
// BuildIdxcronMetadata returns (nil, nil) for background re-entry — the
// existing row is authoritative, so we skip the write.
func registerIdxcronUpdate(
	ctx compileplugin.CompileContext, indexDef *plan.IndexDef,
	qryDatabase string, originalTableDef *plan.TableDef,
) error {
	metadata, err := Hooks{}.IdxcronMetadata(ctx)
	if err != nil {
		return err
	}
	if len(metadata) == 0 {
		logutil.Infof("[plugin] ivfpq registerIdxcronUpdate: background re-entry, skip")
		return nil
	}
	return ctx.RegisterIdxcronUpdate(
		originalTableDef.TblId,
		qryDatabase,
		originalTableDef.Name,
		indexDef.IndexName,
		actionIvfpqReindex,
		metadata,
	)
}

// ValidateReindexParams is the per-algo arm of the ALTER … REINDEX
// parameter-change validator (originally pkg/sql/compile/ddl.go:929 switch).
// Receive `old` (the current params map for the index) and a
// ReindexParamUpdate carrying the user's new values; return the merged
// params or an error.
//
// IVF-PQ supports updating `lists` at REINDEX time — mirrors IVF-FLAT
// since both algorithms key on the inverted-list count for their build.
func (Hooks) ValidateReindexParams(old map[string]string, alter compileplugin.ReindexParamUpdate) (map[string]string, error) {
	// Merge first, then validate the EFFECTIVE quantization via the per-algo
	// catalog hook (the single home shared with CREATE). The merged map is the
	// index's actual post-reindex config: the value the reindex set, or — when
	// the reindex omitted QUANTIZATION (e.g. the idxcron-issued rebuild) — the
	// value already stored on the index. Validating the merge (not the raw alter
	// delta) means the check is never skipped just because the statement omitted
	// quantization, and quantization and op_type come from one consistent source.
	merged, err := compileplugin.MergeReindexParams(old, alter, "ivfpq",
		catalog.IndexAlgoParamLists,
		catalog.IndexAlgoParamKmeansTrainPercent,
		catalog.IndexAlgoParamKmeansMaxIteration,
		catalog.IndexAlgoParamMaxIndexCapacity,
		catalog.IndexAlgoParamQuantizerTrainLimit,
		catalog.HnswM,
		catalog.BitsPerCode,
		catalog.Quantization,
	)
	if err != nil {
		return nil, err
	}
	if err := (ivfpqruntime.CatalogHooks{}).ValidQuantization(
		merged[catalog.Quantization], merged[catalog.IndexAlgoParamOpType]); err != nil {
		return nil, err
	}
	return merged, nil
}

// HandleDropIndex releases the cached GPU models for the dropped storage table.
func (Hooks) HandleDropIndex(_ compileplugin.CompileContext, defs map[string]*plan.IndexDef) error {
	logutil.Infof("[plugin] ivfpq HandleDropIndex: defs=%d", len(defs))
	// Evict the cached search index so its GPU resources are freed NOW, rather
	// than lingering until the 5-min VectorIndexCacheTTL housekeeping reaps it.
	if storageDef := defs[catalog.Ivfpq_TblType_Storage]; storageDef != nil {
		cache.Cache.RemoveCuvs(storageDef.IndexTableName)
	}
	return nil
}

func (Hooks) HiddenTableDropPriority(_ string) int {
	return 0
}

// IdxcronMetadata captures the session settings used by scheduled rebuilds.
func (Hooks) IdxcronMetadata(ctx compileplugin.CompileContext) ([]byte, error) {
	logutil.Infof("[plugin] ivfpq IdxcronMetadata: isFrontend=%v", ctx.IsFrontend())
	return compileplugin.BuildIdxcronMetadata(ctx, compileplugin.IdxcronVarSpec{
		FrontendProbeVar: "ivfpq_threads_search",
		// kmeans_* / max_index_capacity are NOT captured here — they ride the
		// index's algo_params (set via CREATE INDEX), read directly by the
		// idxcron reindex. The experimental flag is NOT captured either: the
		// background reindex (IsFrontend=false) skips the experimental gate.
		Capture: []string{
			threadsBuildVar,
			"lower_case_table_names",
		},
	})
}

// Compile-time interface check.
var _ compileplugin.Hooks = Hooks{}
