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

// Package compile implements the IVF-FLAT plugin's compile-layer (DDL) hooks.
//
// Lifted from:
//   - pkg/sql/compile/ddl.go:2348              handleVectorIvfFlatIndex
//   - pkg/sql/compile/ddl_index_algo.go:199    handleIndexColCount
//   - pkg/sql/compile/ddl_index_algo.go:221    handleIvfIndexMetaTable
//   - pkg/sql/compile/ddl_index_algo.go:253    handleIvfIndexCentroidsTable
//   - pkg/sql/compile/ddl_index_algo.go:412    handleIvfIndexEntriesTable
//   - pkg/sql/compile/ddl_index_algo.go:507    handleIvfIndexRegisterUpdate
//   - pkg/sql/compile/ddl_index_algo.go:531    logTimestamp
//   - pkg/sql/compile/ddl_index_algo.go:575    handleIvfIndexDeleteOldEntries
//   - pkg/sql/compile/iscp_util.go:267         getIvfflatMetadata
package compile

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/indexplugin/maintenance"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	ivfflatruntime "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/plugin/runtime"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/quantizer"
)

// Kept local so the plugin package stays independent of the cron executor,
// whose tests import the IVF-FLAT idxcron hook directly.
const actionIvfflatReindex = "ivfflat_reindex"

// Compile-time interface check.
var _ compileplugin.Hooks = Hooks{}

// Hooks implements plugin/compile.Hooks for IVF-FLAT.
type Hooks struct{}

// HandleCreateIndex is lifted verbatim from Scope.handleVectorIvfFlatIndex
// (pkg/sql/compile/ddl.go:2348). HandleReindex routes through the same
// body with forceSync threaded.
func (h Hooks) HandleCreateIndex(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef) error {
	return runCreateOrReindex(ctx, indexDefs, false)
}

// HandleReindex runs the same body as HandleCreateIndex with forceSync
// threaded into centroid building. Matches ddl.go:980-987 dispatch.
func (h Hooks) HandleReindex(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef, forceSync bool, _ bool) error {
	return runCreateOrReindex(ctx, indexDefs, forceSync)
}

// RestoreInitSQL — see CAGRA. Rebuilds the IVF-FLAT index post-commit during
// restore (re-derives entries against the restored centroids).
func (Hooks) RestoreInitSQL(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef) (bool, string, error) {
	metaDef, ok := indexDefs[catalog.SystemSI_IVFFLAT_TblType_Metadata]
	if !ok {
		return false, "", moerr.NewInternalErrorNoCtx("ivfflat metadata index definition not found")
	}
	initSQL, err := compileplugin.ReindexInitSQL(ctx.QryDatabase(), ctx.OriginalTableDef().Name, metaDef.IndexName, "ivfflat")
	return err == nil, initSQL, err
}

// AlterCopyInitSQL — ivf-flat clones metadata+centroids and rebuilds entries from the
// CDC ts=0 replay (its per-hidden-table clone policy). With cloned centroids it returns
// (false, ""); with none it returns the REINDEX FORCE_SYNC of RestoreInitSQL (#33280).
func (h Hooks) AlterCopyInitSQL(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef) (bool, string, error) {
	centroidsDef, ok := indexDefs[catalog.SystemSI_IVFFLAT_TblType_Centroids]
	if !ok {
		return false, "", moerr.NewInternalErrorNoCtx("ivfflat centroids index definition not found")
	}
	rs, err := ctx.RunSqlWithResult(fmt.Sprintf("SELECT 1 FROM %s LIMIT 1",
		sqlquote.QualifiedIdent(ctx.QryDatabase(), centroidsDef.IndexTableName)))
	if err != nil {
		return false, "", err
	}
	defer rs.Close()
	cloned := false
	rs.ReadRows(func(rows int, _ []*vector.Vector) bool {
		cloned = cloned || rows > 0
		return !cloned
	})
	if cloned {
		return false, "", nil
	}
	return h.RestoreInitSQL(ctx, indexDefs)
}

// ValidateReindexParams handles the IVF-FLAT `lists` update at ALTER
// REINDEX time. The legacy switch at ddl.go:928 wrote new lists into
// the AlgoParams map and persisted it via UPDATE mo_catalog.mo_indexes
// inline — that persistence stays at the SQL-layer call site, so this
// hook only performs the map merge.
func (Hooks) ValidateReindexParams(old map[string]string, alter compileplugin.ReindexParamUpdate) (map[string]string, error) {
	if err := compileplugin.RejectMerge(alter, "ivfflat"); err != nil {
		return nil, err
	}
	// Merge first, then validate the EFFECTIVE quantization via the per-algo
	// catalog hook (the single home shared with CREATE; the value the reindex
	// set, or the index's stored value when the statement omitted it — e.g. the
	// idxcron-issued rebuild).
	merged, err := compileplugin.MergeReindexParams(old, alter, "ivfflat",
		catalog.IndexAlgoParamLists,
		catalog.IndexAlgoParamKmeansTrainPercent,
		catalog.IndexAlgoParamKmeansMaxIteration,
		catalog.Quantization,
		catalog.IndexAlgoParamMaxBadRecords,
	)
	if err != nil {
		return nil, err
	}
	if err := (ivfflatruntime.CatalogHooks{}).ValidQuantization(
		merged[catalog.Quantization], merged[catalog.IndexAlgoParamOpType]); err != nil {
		return nil, err
	}
	// QUANTIZATION decides the entries (and, for a vecf64 base, centroids) column types, which
	// are set when the hidden tables are created; REINDEX rebuilds into the existing tables.
	if q, changed := compileplugin.ReindexQuantizationChange(old, alter); changed {
		stored := old[catalog.Quantization]
		if stored == "" {
			stored = "none"
		}
		return nil, moerr.NewNotSupportedNoCtxf(
			"ivfflat: ALTER ... REINDEX cannot change QUANTIZATION from '%s' to '%s'; drop and re-create the index",
			stored, catalog.ToLower(q))
	}
	return merged, nil
}

// HandleDropIndex: IVF-FLAT generic hidden-table deletion is performed
// by the SQL layer; CDC tasks and idxcron registrations are torn down
// via DropAllIndexCdcTasks / DropAllIndexUpdateTasks at the same seam
// (pkg/sql/compile/ddl.go DropIndex path). No additional cleanup here.
func (Hooks) HandleDropIndex(_ compileplugin.CompileContext, defs map[string]*plan.IndexDef) error {
	logutil.Infof("[plugin] ivfflat HandleDropIndex: defs=%d", len(defs))
	// Evict the cached search index immediately rather than waiting for the
	// 5-min VectorIndexCacheTTL. Prefix form because the search key carries the
	// meta-table version (and a /cnIdx/cnCnt suffix when the read is split
	// across CNs) — see the create-side RemovePrefix.
	if centroidsDef, ok := defs[catalog.SystemSI_IVFFLAT_TblType_Centroids]; ok {
		cache.Cache.RemovePrefix(fmt.Sprintf("%s:", centroidsDef.IndexTableName))
	}
	return nil
}

func (Hooks) HiddenTableDropPriority(_ string) int {
	return 0
}

// ivfflatIdxcronSpec captures every system / session var the cron-
// triggered ALTER REINDEX needs to mirror the user's CREATE INDEX
// configuration: kmeans tuning, capacity, and the experimental flag.
// Background re-entry is gated by BuildIdxcronMetadata's
// ctx.IsFrontend() check.
var ivfflatIdxcronSpec = compileplugin.IdxcronVarSpec{
	FrontendProbeVar: "ivf_threads_search",
	// kmeans_* are NOT captured here — they ride the index's algo_params
	// (set via CREATE INDEX), which the idxcron reindex reads directly. The
	// experimental flag is NOT captured either: the background reindex
	// (IsFrontend=false) skips the experimental gate.
	Capture: []string{
		"ivf_threads_build",
		"lower_case_table_names",
	},
}

// IdxcronMetadata delegates to the shared declarative helper. The
// previous getIvfflatMetadata function (with its bespoke
// resolve+marshal loop) is replaced by this 3-line spec declaration.
func (Hooks) IdxcronMetadata(ctx compileplugin.CompileContext) ([]byte, error) {
	logutil.Infof("[plugin] ivfflat IdxcronMetadata: isFrontend=%v", ctx.IsFrontend())
	return compileplugin.BuildIdxcronMetadata(ctx, ivfflatIdxcronSpec)
}

// runCreateOrReindex is the shared body for HandleCreateIndex /
// HandleReindex. Lifted from Scope.handleVectorIvfFlatIndex.
//
// Note: unlike HNSW/CAGRA/IVF-PQ, IVF-FLAT is NOT gated by its
// experimental flag at DDL time — the legacy handler on main never
// checked one. The `experimental_ivf_index` variable still flows
// through IdxcronMetadata below for downstream consumers.
func runCreateOrReindex(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef, forceSync bool) error {
	logutil.Infof("[plugin] ivfflat runCreateOrReindex: isFrontend=%v forceSync=%v defs=%d", ctx.IsFrontend(), forceSync, len(indexDefs))
	// 1. static check
	if len(indexDefs) != 3 && len(indexDefs) != 4 {
		return moerr.NewInternalErrorNoCtx("invalid ivf index table definition")
	}
	metaDef, ok := indexDefs[catalog.SystemSI_IVFFLAT_TblType_Metadata]
	if !ok {
		return moerr.NewInternalErrorNoCtx("ivfflat metadata index definition not found")
	}
	centroidsDef, ok := indexDefs[catalog.SystemSI_IVFFLAT_TblType_Centroids]
	if !ok {
		return moerr.NewInternalErrorNoCtx("ivfflat centroids index definition not found")
	}
	entriesDef, ok := indexDefs[catalog.SystemSI_IVFFLAT_TblType_Entries]
	if !ok {
		return moerr.NewInternalErrorNoCtx("ivfflat entries index definition not found")
	}
	if len(metaDef.Parts) != 1 {
		return moerr.NewInternalErrorNoCtx("invalid ivf index table definition")
	}

	// 2. create hidden tables
	if info := ctx.IndexInfo(); info != nil {
		for _, table := range info.GetIndexTables() {
			if err := ctx.BuildIndexTable(table); err != nil {
				return err
			}
		}
	}

	originalTableDef := ctx.OriginalTableDef()
	qryDatabase := ctx.QryDatabase()

	// Skip index data population for CCPR tables when this is a CCPR
	// task transaction. The index data will be synced via CCPR data
	// synchronization instead.
	if ctx.IsCCPRTaskTransaction() && ctx.IsTableFromPublication(originalTableDef) {
		return nil
	}

	async, err := catalog.IndexParamAsync(metaDef.IndexAlgoParams)
	if err != nil {
		return err
	}

	// Drop every cached generation of this index table, not just ":0" — the
	// search key is "<indexTable>:<version>" with the version read from the meta
	// table, so a rebuilt index sits under ":1", ":2", ... and a ":0"-only
	// eviction would leave the live entry behind.
	cache.Cache.RemovePrefix(fmt.Sprintf("%s:", centroidsDef.IndexTableName))

	// 3. count rows in the source table
	totalCnt, err := indexColCount(ctx, metaDef, qryDatabase, originalTableDef)
	if err != nil {
		return err
	}

	// 4.a populate meta table
	if err = ivfIndexMetaTable(ctx, metaDef, qryDatabase); err != nil {
		return err
	}

	// the build, or the CDC replay of an asynchronous build, records the ignored rows again
	ignoredDef, hasIgnored := indexDefs[catalog.IndexIgnored_TblType]
	if hasIgnored {
		if err = ctx.RunSql(fmt.Sprintf("DELETE FROM %s WHERE TRUE",
			sqlquote.QualifiedIdent(qryDatabase, ignoredDef.IndexTableName))); err != nil {
			return err
		}
	}

	// 4.b + 4.c: build the index. Both kmeans (4.b) and entry assignment (4.c)
	// scan the whole source table, while queries read only the candidate rows of
	// it, so run the build and old-generation prune with
	// SkipMemoryCacheWrites. These one-shot reads must not evict the working set
	// the queries hit from the fileservice cache. The optional interface keeps
	// the CompileContext interface (and its plugin mocks) untouched. Non-
	// supporting contexts just run directly.
	buildIndex := func() error {
		if err := ivfIndexCentroidsTable(ctx, centroidsDef, qryDatabase, originalTableDef,
			totalCnt, metaDef.IndexTableName, forceSync); err != nil {
			return err
		}
		if !async || forceSync {
			if err := ivfIndexEntriesTable(ctx, entriesDef, qryDatabase, originalTableDef,
				metaDef.IndexTableName, centroidsDef.IndexTableName, ignoredDef); err != nil {
				return err
			}
			if hasIgnored {
				return compileplugin.CheckIgnoredRows(ctx, ignoredDef, qryDatabase, totalCnt)
			}
		}
		return nil
	}
	// Read the version after the build. The metadata write above has already
	// published the generation that the build inserted. Keeping this read and
	// the old-generation deletes in the same cache-skip scope prevents a
	// REINDEX from filling the query cache with the superseded objects.
	pruneIndex := func() error {
		return ivfIndexDeleteOldEntries(ctx, metaDef.IndexTableName,
			centroidsDef.IndexTableName, entriesDef.IndexTableName, qryDatabase)
	}
	runBuildAndPrune := func() error {
		if err := buildIndex(); err != nil {
			return err
		}
		return pruneIndex()
	}
	if r, ok := ctx.(interface{ RunWithSourceReadCacheSkip(func() error) error }); ok {
		err = r.RunWithSourceReadCacheSkip(runBuildAndPrune)
	} else {
		err = runBuildAndPrune()
	}
	if err != nil {
		return err
	}

	// 4.e register auto index update (reindex)
	return registerIdxcronUpdate(ctx, metaDef, qryDatabase, originalTableDef)
}

// indexColCount is lifted from Scope.handleIndexColCount
// (pkg/sql/compile/ddl_index_algo.go:199).
func indexColCount(ctx compileplugin.CompileContext, indexDef *plan.IndexDef,
	qryDatabase string, originalTableDef *plan.TableDef) (int64, error) {
	sql := fmt.Sprintf("select count(%s) from %s;",
		sqlquote.Ident(indexDef.Parts[0]),
		sqlquote.QualifiedIdent(qryDatabase, originalTableDef.Name))
	rs, err := ctx.RunSqlWithResult(sql)
	if err != nil {
		return 0, err
	}
	defer rs.Close()
	var n int64
	rs.ReadRows(func(_ int, cols []*vector.Vector) bool {
		if len(cols) == 0 {
			return false
		}
		rows := executor.GetFixedRows[int64](cols[0])
		if len(rows) == 0 {
			return false
		}
		n = rows[0]
		return false
	})
	return n, nil
}

// readQuantizeBound reads a scalar DOUBLE metadata value (e.g. quantize_min /
// quantize_max) by key. found=false when the row is absent (e.g. a pre-quantizer
// index), in which case the caller falls back to a raw cast.
func readQuantizeBound(ctx compileplugin.CompileContext, qryDatabase, metaTbl, key string) (val float64, found bool, err error) {
	sql := fmt.Sprintf("SELECT CAST(`%s` AS DOUBLE) FROM `%s`.`%s` WHERE `%s` = '%s'",
		catalog.SystemSI_IVFFLAT_TblCol_Metadata_val, qryDatabase, metaTbl,
		catalog.SystemSI_IVFFLAT_TblCol_Metadata_key, key)
	rs, err := ctx.RunSqlWithResult(sql)
	if err != nil {
		return 0, false, err
	}
	defer rs.Close()
	rs.ReadRows(func(_ int, cols []*vector.Vector) bool {
		if len(cols) == 0 {
			return false
		}
		rows := executor.GetFixedRows[float64](cols[0])
		if len(rows) == 0 {
			return false
		}
		val = rows[0]
		found = true
		return false
	})
	return val, found, nil
}

// ivfIndexMetaTable is lifted from Scope.handleIvfIndexMetaTable
// (pkg/sql/compile/ddl_index_algo.go:221).
func ivfIndexMetaTable(ctx compileplugin.CompileContext, indexDef *plan.IndexDef, qryDatabase string) error {
	insertSQL := fmt.Sprintf("insert into %s (%s, %s) values('version', '0')"+
		"ON DUPLICATE KEY UPDATE %s = CAST( (CAST(%s AS BIGINT) + 1) AS CHAR);",
		sqlquote.QualifiedIdent(qryDatabase, indexDef.IndexTableName),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Metadata_key),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Metadata_val),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Metadata_val),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Metadata_val),
	)
	return ctx.RunSql(insertSQL)
}

// ivfIndexCentroidsTable is lifted from Scope.handleIvfIndexCentroidsTable
// (pkg/sql/compile/ddl_index_algo.go:253).
func ivfIndexCentroidsTable(
	ctx compileplugin.CompileContext, indexDef *plan.IndexDef,
	qryDatabase string, originalTableDef *plan.TableDef,
	totalCnt int64, metadataTableName string, forceSync bool,
) error {
	srcAlias := "src"
	pkColName := srcAlias + "." + originalTableDef.Pkey.PkeyColName

	cfg := vectorindex.IndexTableConfig{
		SourceTableID:     originalTableDef.TblId,
		MetadataTable:     metadataTableName,
		IndexTable:        indexDef.IndexTableName,
		DbName:            qryDatabase,
		SrcTable:          originalTableDef.Name,
		PKey:              pkColName,
		KeyPart:           indexDef.Parts[0],
		DataSize:          totalCnt,
		CountFromBuildTxn: forceSync,
	}

	listsval, err := json.Get([]byte(indexDef.IndexAlgoParams), catalog.IndexAlgoParamLists)
	if err != nil {
		return err
	}
	centroidParamsListsStr, err := listsval.StrictString()
	if err != nil {
		return err
	}
	centroidParamsLists, err := strconv.Atoi(centroidParamsListsStr)
	if err != nil {
		return err
	}

	var sql, initSQL string
	var buildTemplate *compileplugin.InitSQLTemplate
	if totalCnt == 0 || totalCnt < int64(centroidParamsLists) {
		// not enough rows: seed centroids with a single NULL placeholder.
		// Re-running ALTER REINDEX once the table is populated upgrades
		// the centroid quality.
		sql = fmt.Sprintf("INSERT INTO %s (%s, %s, %s) "+
			"SELECT "+
			"(SELECT CAST(%s AS BIGINT) FROM %s WHERE %s = 'version'), "+
			"1, NULL;",
			sqlquote.QualifiedIdent(qryDatabase, indexDef.IndexTableName),
			sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Centroids_version),
			sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Centroids_id),
			sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Centroids_centroid),
			sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Metadata_val),
			sqlquote.QualifiedIdent(qryDatabase, metadataTableName),
			sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Metadata_key),
		)
		initSQL = sql
	} else {
		threads, err := ctx.ResolveVariable("ivf_threads_build", true, false)
		if err != nil {
			return err
		}
		cfg.ThreadsBuild = threads.(int64)

		// kmeans_train_percent / kmeans_max_iteration now ride algo_params as
		// flat keys (written at CREATE INDEX); ivf_create reads them from there.
		buildTemplate, err = ivfCreateTemplate(qryDatabase, originalTableDef, indexDef, cfg)
		if err != nil {
			return err
		}
		if sql, err = renderOne(buildTemplate); err != nil {
			return err
		}
		if initSQL, err = buildTemplate.Encode(); err != nil {
			return err
		}
	}

	async, err := catalog.IndexParamAsync(indexDef.IndexAlgoParams)
	if err != nil {
		return err
	}

	sinkerType := ctx.SinkerTypeFromAlgo(catalog.MoIndexIvfFlatAlgo.ToString())
	indexName := indexDef.IndexName
	runBuild := func() error {
		if totalCnt == 0 || totalCnt < int64(centroidParamsLists) {
			return ctx.RunSql(sql)
		}
		return maintenance.RunSQL(ctx, sql, "ivf_create", indexName)
	}

	if async {
		if forceSync {
			// background reindex: build synchronously inside the txn so
			// the new centroids land before subsequent steps; the CDC
			// task is re-registered to consume only changes from now.
			if err = logTimestamp(ctx, qryDatabase, metadataTableName, "clustering_start"); err != nil {
				return err
			}
			if err = runBuild(); err != nil {
				return err
			}
			if err = logTimestamp(ctx, qryDatabase, metadataTableName, "clustering_end"); err != nil {
				return err
			}
			if err = ctx.DropIndexCdcTask(originalTableDef, qryDatabase, originalTableDef.Name, indexName); err != nil {
				return err
			}
			logutil.Infof("Ivfflat index Async = true, forceSync = true")
			return ctx.CreateIndexCdcTask(qryDatabase, originalTableDef.Name,
				originalTableDef.TblId, indexName, sinkerType, true, "", originalTableDef)
		}
		// async, not forced: defer the actual build to the CDC pipeline,
		// which replays from ts=0.
		if err = ctx.DropIndexCdcTask(originalTableDef, qryDatabase, originalTableDef.Name, indexName); err != nil {
			return err
		}
		logutil.Infof("Ivfflat index Async is true")
		return ctx.CreateIndexCdcTask(qryDatabase, originalTableDef.Name,
			originalTableDef.TblId, indexName, sinkerType, false, initSQL, originalTableDef)
	}

	// synchronous: build now and don't register CDC.
	if err = logTimestamp(ctx, qryDatabase, metadataTableName, "clustering_start"); err != nil {
		return err
	}
	if err = runBuild(); err != nil {
		return err
	}
	return logTimestamp(ctx, qryDatabase, metadataTableName, "clustering_end")
}

// ivfIndexEntriesTable is lifted from Scope.handleIvfIndexEntriesTable
// (pkg/sql/compile/ddl_index_algo.go:412).
func ivfIndexEntriesTable(
	ctx compileplugin.CompileContext, indexDef *plan.IndexDef,
	qryDatabase string, originalTableDef *plan.TableDef,
	metadataTableName, centroidsTableName string, ignoredDef *plan.IndexDef,
) error {
	params, err := catalog.IndexParamsStringToMap(indexDef.IndexAlgoParams)
	if err != nil {
		return err
	}
	optype, ok := params[catalog.IndexAlgoParamOpType]
	if !ok {
		return moerr.NewInternalErrorNoCtx("vector optype not found")
	}

	includeCols := slices.Clone(indexDef.IncludedColumns)
	if len(includeCols) == 0 {
		includeColumns, ok := params[catalog.IncludedColumns]
		if ok && includeColumns != "" {
			includeCols, err = catalog.ParseIncludeColumnsValue(includeColumns)
			if err != nil {
				return err
			}
		}
	}

	// QUANTIZATION: if set, entries are stored as the quantization type (the entry
	// column was created with that type in schema.go), so the SELECT casts the
	// base vectors to it. The CENTROIDX assignment still uses the f32 base column.
	srcAlias := "src"
	centroidsAlias := "centroids_cur"
	indexColName := indexDef.Parts[0]
	entrySelectExpr := sqlquote.Ident(indexColName)
	if qv, qerr := json.Get([]byte(indexDef.IndexAlgoParams), catalog.Quantization); qerr == nil {
		if qstr, serr := qv.String(); serr == nil && qstr != "" {
			if qt, ok := quantizer.ToVectorType(qstr); ok {
				var dim int32
				for _, c := range originalTableDef.Cols {
					if c.Name == indexColName {
						dim = c.Typ.Width
						break
					}
				}
				if qt == types.T_array_int8 || qt == types.T_array_uint8 {
					// cuVS-style asymmetric scalar quantizer: map the trained
					// [min,max] (stored in metadata by ivf_create) onto the full int8
					// range [-128,127] (or uint8 [0,255]) via q(x)=round(x*mul+add).
					// float16 needs no scale.
					qmin, ok1, err := readQuantizeBound(ctx, qryDatabase, metadataTableName, catalog.SystemSI_IVFFLAT_Metadata_QuantizeMin)
					if err != nil {
						return err
					}
					qmax, ok2, err := readQuantizeBound(ctx, qryDatabase, metadataTableName, catalog.SystemSI_IVFFLAT_Metadata_QuantizeMax)
					if err != nil {
						return err
					}
					col := sqlquote.Ident(indexColName)
					if ok1 && ok2 && qt == types.T_array_int8 {
						mul, add := quantizer.Int8Params(qmin, qmax)
						entrySelectExpr = quantizer.Int8EntrySQL(col, mul, add, dim)
					} else if ok1 && ok2 {
						mul, add := quantizer.Uint8Params(qmin, qmax)
						entrySelectExpr = quantizer.Uint8EntrySQL(col, mul, add, dim)
					} else {
						entrySelectExpr = quantizer.CastSQL(col, qt, dim)
					}
				} else {
					entrySelectExpr = quantizer.CastSQL(sqlquote.Ident(indexColName), qt, dim)
				}
			}
		}
	}

	srcTableRef := sqlquote.QualifiedIdent(qryDatabase, originalTableDef.Name)
	// the hidden composite key column holds serial() of the key parts; product_l2 records an
	// ignored row by the key column it projects
	originalTblPkColMaySerial := sqlquote.QualifiedIdent(srcAlias, originalTableDef.Pkey.PkeyColName)

	insertCols := []string{
		catalog.SystemSI_IVFFLAT_TblCol_Entries_version,
		catalog.SystemSI_IVFFLAT_TblCol_Entries_id,
		catalog.SystemSI_IVFFLAT_TblCol_Entries_pk,
		catalog.SystemSI_IVFFLAT_TblCol_Entries_entry,
	}
	selectCols := []string{
		sqlquote.QualifiedIdent(centroidsAlias, catalog.SystemSI_IVFFLAT_TblCol_Centroids_version),
		sqlquote.QualifiedIdent(centroidsAlias, catalog.SystemSI_IVFFLAT_TblCol_Centroids_id),
		originalTblPkColMaySerial,
		entrySelectExpr,
	}
	for _, includeCol := range includeCols {
		insertCols = append(insertCols, catalog.SystemSI_IVFFLAT_IncludeColPrefix+includeCol)
		selectCols = append(selectCols, sqlquote.QualifiedIdent(srcAlias, includeCol))
	}

	insertSQL := fmt.Sprintf("insert into %s (%s) ",
		sqlquote.QualifiedIdent(qryDatabase, indexDef.IndexTableName),
		joinQuotedIdentifiers(insertCols),
	)

	centroidsTableForCurrentVersionSql := fmt.Sprintf("(select * from "+
		"%s where %s = "+
		"(select CAST(%s as BIGINT) from %s where %s = 'version')) as %s",
		sqlquote.QualifiedIdent(qryDatabase, centroidsTableName),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Centroids_version),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Metadata_val),
		sqlquote.QualifiedIdent(qryDatabase, metadataTableName),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Metadata_key),
		sqlquote.Ident(centroidsAlias),
	)

	indexColumnName := indexDef.Parts[0]
	cfg := vectorindex.IndexTableConfig{DbName: qryDatabase, MetadataTable: metadataTableName, PKey: originalTableDef.Pkey.PkeyColName}
	if ignoredDef != nil {
		cfg.IgnoredTable = ignoredDef.IndexTableName
		if cfg.MaxBadRecords, err = catalog.IndexParamMaxBadRecords(ignoredDef.IndexAlgoParams); err != nil {
			return err
		}
	}
	for _, c := range originalTableDef.Cols {
		switch c.Name {
		case cfg.PKey:
			cfg.PKeyType = c.Typ.Id
			if types.T(c.Typ.Id) == types.T_enum {
				cfg.PKeyEnum, err = types.DecodeEnumMembers(c.Typ.Enumvalues, c.Typ.GetEnumEncoding())
				if err != nil {
					return err
				}
			}
		case indexColumnName:
			cfg.KeyPartType = c.Typ.Id
		}
	}
	centroidx, err := vectorindex.CentroidxArgs(optype, indexDef.IndexAlgoParams, cfg)
	if err != nil {
		return err
	}
	centroidsCrossL2JoinTbl := fmt.Sprintf("%s "+
		"SELECT %s"+
		" FROM %s AS %s CENTROIDX (%s) join %s "+
		" using (%s, %s) ",
		insertSQL,
		strings.Join(selectCols, ", "),
		srcTableRef,
		sqlquote.Ident(srcAlias),
		centroidx,
		centroidsTableForCurrentVersionSql,
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Centroids_centroid),
		sqlquote.Ident(indexColumnName),
	)

	if err = logTimestamp(ctx, qryDatabase, metadataTableName, "mapping_start"); err != nil {
		return err
	}
	if err = ctx.RunSql(centroidsCrossL2JoinTbl); err != nil {
		return err
	}
	return logTimestamp(ctx, qryDatabase, metadataTableName, "mapping_end")
}

func joinQuotedIdentifiers(cols []string) string {
	quoted := make([]string, len(cols))
	for i, col := range cols {
		quoted[i] = sqlquote.Ident(col)
	}
	return strings.Join(quoted, ", ")
}

// registerIdxcronUpdate is lifted from Scope.handleIvfIndexRegisterUpdate
// (pkg/sql/compile/ddl_index_algo.go:507). The previous bespoke
// `getIvfflatMetadata(...)` call has been replaced with the shared
// BuildIdxcronMetadata helper — which returns (nil, nil) when the
// frontend probe fails, signalling background re-entry.
func registerIdxcronUpdate(
	ctx compileplugin.CompileContext, indexDef *plan.IndexDef,
	qryDatabase string, originalTableDef *plan.TableDef,
) error {
	metadata, err := compileplugin.BuildIdxcronMetadata(ctx, ivfflatIdxcronSpec)
	if err != nil {
		return err
	}
	if metadata == nil {
		// background invocation (frontend probe failed) — idxcron
		// itself is the caller, skip re-registration.
		logutil.Infof("Background invoke reindex and ignore register index update function call")
		return nil
	}
	return ctx.RegisterIdxcronUpdate(
		originalTableDef.TblId,
		qryDatabase,
		originalTableDef.Name,
		indexDef.IndexName,
		actionIvfflatReindex,
		metadata,
	)
}

// logTimestamp is lifted from Scope.logTimestamp
// (pkg/sql/compile/ddl_index_algo.go:531).
func logTimestamp(ctx compileplugin.CompileContext, qryDatabase, metadataTableName, metric string) error {
	return ctx.RunSql(fmt.Sprintf("INSERT INTO %s (%s, %s) "+
		" VALUES ('%s', NOW()) "+
		" ON DUPLICATE KEY UPDATE %s = NOW();",
		sqlquote.QualifiedIdent(qryDatabase, metadataTableName),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Metadata_key),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Metadata_val),
		sqlquote.EscapeString(metric),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Metadata_val),
	))
}

// ivfIndexDeleteOldEntries is lifted from Scope.handleIvfIndexDeleteOldEntries
// (pkg/sql/compile/ddl_index_algo.go:575).
func ivfIndexDeleteOldEntries(
	ctx compileplugin.CompileContext,
	metadataTableName, centroidsTableName, entriesTableName, qryDatabase string,
) error {
	version, err := readIVFIndexVersion(ctx, qryDatabase, metadataTableName)
	if err != nil {
		return err
	}
	if version < 0 {
		return moerr.NewInternalErrorNoCtxf("ivfflat metadata version cannot be negative: %d", version)
	}
	// Version zero is the first CREATE INDEX generation. No row can have an
	// older generation, so avoid two table scans and their cache effects.
	if version == 0 {
		return nil
	}

	pruneCentroids := fmt.Sprintf("DELETE FROM %s WHERE %s < %d;",
		sqlquote.QualifiedIdent(qryDatabase, centroidsTableName),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Centroids_version),
		version,
	)
	pruneEntries := fmt.Sprintf("DELETE FROM %s WHERE %s < %d;",
		sqlquote.QualifiedIdent(qryDatabase, entriesTableName),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_version),
		version,
	)
	if err := logTimestamp(ctx, qryDatabase, metadataTableName, "pruning_start"); err != nil {
		return err
	}
	if err := ctx.RunSql(pruneCentroids); err != nil {
		return err
	}
	if err := ctx.RunSql(pruneEntries); err != nil {
		return err
	}
	return logTimestamp(ctx, qryDatabase, metadataTableName, "pruning_end")
}

// readIVFIndexVersion reads the single version row that controls generation
// pruning. A missing, NULL, or duplicate row is an invalid metadata state. It
// must fail the DDL rather than silently leaving old generations behind.
func readIVFIndexVersion(ctx compileplugin.CompileContext, qryDatabase, metadataTableName string) (version int64, err error) {
	sql := fmt.Sprintf("SELECT CAST(%s AS BIGINT) FROM %s WHERE %s = 'version'",
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Metadata_val),
		sqlquote.QualifiedIdent(qryDatabase, metadataTableName),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Metadata_key))
	rs, err := ctx.RunSqlWithResult(sql)
	if err != nil {
		return 0, err
	}
	defer rs.Close()
	rowsRead := 0
	invalid := false
	rs.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows == 0 {
			return true
		}
		if len(cols) == 0 {
			invalid = true
			return true
		}
		rowsRead += rows
		if rows != 1 || cols[0].Length() != rows || cols[0].GetType().Oid != types.T_int64 || cols[0].IsNull(0) {
			invalid = true
			return true
		}
		values := executor.GetFixedRows[int64](cols[0])
		if len(values) != rows {
			invalid = true
			return true
		}
		version = values[0]
		return true
	})
	if invalid || rowsRead != 1 {
		return 0, moerr.NewInternalErrorNoCtxf(
			"ivfflat metadata version must contain exactly one non-NULL row, got %d", rowsRead)
	}
	return version, nil
}

// ivfCreateTemplate returns `SELECT * FROM ivf_create('params', 'cfg') AS f;` for the
// index as an InitSQL template.
func ivfCreateTemplate(
	qryDatabase string, originalTableDef *plan.TableDef, indexDef *plan.IndexDef, cfg vectorindex.IndexTableConfig,
) (*compileplugin.InitSQLTemplate, error) {
	var ph compileplugin.Placeholders
	compileplugin.BuildConfigPlaceholders(&ph, &cfg.DbName, &cfg.SrcTable, &cfg.PKey, &cfg.KeyPart, "src")
	cfgText, err := ph.JSON(cfg)
	if err != nil {
		return nil, err
	}
	paramsText, include, renamed := compileplugin.ParamsTemplate(indexDef.IndexAlgoParams)
	if !renamed {
		include = []string{}
	}
	t := compileplugin.NewInitSQLTemplate(qryDatabase, originalTableDef.Name, indexDef.IndexName)
	t.SetColumn("pk", originalTableDef.Pkey.PkeyColName)
	t.SetColumn("part", indexDef.Parts[0])
	t.SetColumnList("include", include)
	t.Templates = map[string]string{"params": paramsText, "cfg": cfgText}
	t.SQL = []string{`SELECT * FROM ivf_create('{{esc (render "params" .)}}', '{{esc (render "cfg" .)}}') AS f;`}
	return t, nil
}

func renderOne(t *compileplugin.InitSQLTemplate) (string, error) {
	stmts, err := t.Render()
	if err != nil {
		return "", err
	}
	return stmts[0], nil
}
