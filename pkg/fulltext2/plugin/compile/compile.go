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

// Package compile holds the fulltext2 index's compile-layer (DDL) hooks.
package compile

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	fulltext2runtime "github.com/matrixorigin/matrixone/pkg/fulltext2/plugin/runtime"
	"github.com/matrixorigin/matrixone/pkg/fulltext2/tokenfilter"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/indexplugin/maintenance"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
)

// parserFromParams extracts the "parser" field from an index's IndexAlgoParams
// JSON (empty → default parser).
func parserFromParams(params string) string {
	if len(params) == 0 {
		return ""
	}
	var p struct {
		Parser string `json:"parser"`
	}
	if err := json.Unmarshal([]byte(params), &p); err != nil {
		return ""
	}
	return p.Parser
}

// tokenFiltersFromParams extracts the token_filter analyzer chain from an index's
// IndexAlgoParams JSON so the build strips the same tokens the query does.
func tokenFiltersFromParams(params string) []string {
	if len(params) == 0 {
		return nil
	}
	var p struct {
		TokenFilter string `json:"token_filter"`
	}
	if err := json.Unmarshal([]byte(params), &p); err != nil {
		return nil
	}
	return tokenfilter.ParseNames(p.TokenFilter)
}

// jsonTermShapeFromParams reads the json word breaker's persisted option. The
// ISCP writer reads the SAME param, so the CREATE build and the incremental
// build emit identical terms; absent means the default (keys on).
func jsonTermShapeFromParams(params string) (noKeys bool) {
	if len(params) == 0 {
		return false
	}
	var p struct {
		IncludeKeys string `json:"include_keys"`
	}
	if err := json.Unmarshal([]byte(params), &p); err != nil {
		return false
	}
	return p.IncludeKeys == "false"
}

var _ compileplugin.Hooks = Hooks{}

type Hooks struct{}

// HandleCreateIndex creates the storage + metadata hidden tables and builds the
// tag=0 base segment from the current source rows (Go-side: SELECT pk,col →
// tokenize → Segment → persist). Step-4 first cut: whole-table read + one base
// segment; CDC-async incremental maintenance follows.
func (Hooks) HandleCreateIndex(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef) error {
	// Gate CREATE FULLTEXT2 INDEX behind experimental_fulltext2_index. Frontend-only:
	// re-checking here (in addition to the framework gate in pkg/sql/compile/util.go
	// via ExperimentalFlag()) catches a flag toggled off since the original CREATE;
	// the background CDC/reindex context may not surface the user's session value, so
	// skip the check there. Mirrors bm25's HandleCreateIndex gate.
	if ctx.IsFrontend() {
		if ok, err := ctx.IsExperimentalEnabled(fulltext2runtime.Fulltext2IndexFlag); err != nil {
			return err
		} else if !ok {
			return moerr.NewInternalErrorNoCtx("experimental_fulltext2_index is not enabled")
		}
	}

	storeDef, ok := indexDefs[catalog.FullText2Index_TblType_Storage]
	if !ok {
		return moerr.NewInternalErrorNoCtx("fulltext2 storage index definition not found")
	}
	metaDef, ok := indexDefs[catalog.FullText2Index_TblType_Metadata]
	if !ok {
		return moerr.NewInternalErrorNoCtx("fulltext2 metadata index definition not found")
	}

	// 1. create the hidden tables.
	if info := ctx.IndexInfo(); info != nil {
		for _, table := range info.GetIndexTables() {
			if err := ctx.BuildIndexTable(table); err != nil {
				return err
			}
		}
	}

	origTable := ctx.OriginalTableDef()
	db := ctx.QryDatabase()
	// CCPR: index data syncs via CCPR on a publication-subscribed table.
	if ctx.IsCCPRTaskTransaction() && ctx.IsTableFromPublication(origTable) {
		return nil
	}

	// Fresh CREATE has no prior tail; build the base + register CDC.
	return buildAndRegisterCDC(ctx, storeDef, metaDef, indexDefs[catalog.IndexIgnored_TblType], origTable, db, false)
}

// buildAndRegisterCDC (re)builds the tag=0 base from source and registers the
// ISCP CDC task from now (startFromNow=true, no InitSQL): the inline build covers
// the current rows, so subsequent INSERT/UPDATE/DELETE flow into the tag=1 tail
// via RunFulltext2. The CDC task is dropped+recreated so a REINDEX re-entry does
// not replay history over the fresh base. On REBUILD (clearTail) the prior tag=1
// tail is discarded first — the fresh base already reflects every committed row.
func buildAndRegisterCDC(ctx compileplugin.CompileContext, storeDef, metaDef, ignoredDef *plan.IndexDef, origTable *plan.TableDef, db string, clearTail bool) error {
	if clearTail {
		cfg := fulltext2.TableConfig{DbName: db, IndexTable: storeDef.IndexTableName, MetadataTable: metaDef.IndexTableName}
		// REBUILD: clear the tail AND the prior tag=0 base(s) here. The create TVF also
		// clears the bases, but it SKIPS that when the rebuild sees zero source rows
		// (empty/all-deleted table) — so without this a REBUILD over an emptied table
		// would keep serving the stale old base. Evict the local cache too, since the
		// create TVF's post-build eviction is likewise skipped on the zero-doc path.
		clearSqls := append(fulltext2.DeleteTailSqls(cfg), fulltext2.DeleteAllBasesSqls(cfg)...)
		for _, s := range clearSqls {
			if err := ctx.RunSql(s); err != nil {
				return err
			}
		}
		cache.Cache.RemoveAllGenerations(storeDef.IndexTableName, "ddl")
		// the rebuild records the ignored rows again
		if ignoredDef != nil {
			if err := ctx.RunSql("DELETE FROM " + sqlquote.QualifiedIdent(db, ignoredDef.IndexTableName) + " WHERE TRUE"); err != nil {
				return err
			}
		}
	}
	// buildFromSource clears the prior tag=0 bases (idempotent) and rebuilds them.
	if err := buildFromSource(ctx, storeDef, metaDef, origTable, db, ignoredDef); err != nil {
		return err
	}
	if ignoredDef != nil {
		rows, err := countTextRows(ctx, storeDef, origTable, db)
		if err != nil {
			return err
		}
		if err = compileplugin.CheckIgnoredRows(ctx, ignoredDef, db, rows); err != nil {
			return err
		}
	}
	sinkerType := ctx.SinkerTypeFromAlgo(catalog.MoIndexFullText2Algo.ToString())
	if err := ctx.DropIndexCdcTask(origTable, db, origTable.Name, storeDef.IndexName); err != nil {
		return err
	}
	if err := ctx.CreateIndexCdcTask(db, origTable.Name, origTable.TblId, storeDef.IndexName, sinkerType, true, "", origTable); err != nil {
		return err
	}
	return registerFulltext2Idxcron(ctx, storeDef, db, origTable)
}

// countTextRows returns the number of source rows with an indexed column that is not NULL.
func countTextRows(ctx compileplugin.CompileContext, storeDef *plan.IndexDef, origTable *plan.TableDef, db string) (int64, error) {
	conds := make([]string, 0, len(storeDef.Parts))
	for _, p := range storeDef.Parts {
		conds = append(conds, sqlquote.Ident(p)+" IS NOT NULL")
	}
	rs, err := ctx.RunSqlWithResult(fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s",
		sqlquote.QualifiedIdent(db, origTable.Name), strings.Join(conds, " OR ")))
	if err != nil {
		return 0, err
	}
	defer rs.Close()
	var n int64
	rs.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows > 0 {
			n = vector.GetFixedAtNoTypeCheck[int64](cols[0], 0)
		}
		return false
	})
	return n, nil
}

// DefaultMaxIndexCapacity caps each tag=0 sub-index's doc count when the
// WITH max_index_capacity option is omitted.
const DefaultMaxIndexCapacity = int64(1000000)

// DefaultMaxPostingsCapacity caps each tag=0 sub-index's posting (term-occurrence)
// count when WITH max_postings_capacity is omitted (~512 MB peak build heap). Bounds
// build memory for long-document corpora that a doc-count cap alone would not.
const DefaultMaxPostingsCapacity = int64(8_000_000)

// buildFromSource builds the index straight from the SOURCE table in one
// statement: SELECT f.* FROM src CROSS APPLY fulltext2_create(params, cfg, pk,
// cols…). The create TVF tokenizes each row in execution (datalink → plain text,
// json → values, ngram/gojieba parser), Add's the tokens to a builder, and at
// end() splits into capacity-bounded tag=0 bases and persists the chunk rows. No
// segment assembly happens in this (compile) layer.
func buildFromSource(ctx compileplugin.CompileContext, storeDef, metaDef *plan.IndexDef, origTable *plan.TableDef, db string, ignoredDef *plan.IndexDef) error {
	if len(storeDef.Parts) == 0 {
		return moerr.NewInternalErrorNoCtx("fulltext2 index has no indexed column")
	}
	capacity, err := resolveFulltext2Capacity(storeDef.IndexAlgoParams)
	if err != nil {
		return err
	}
	postingCap, err := resolveFulltext2PostingCapacity(storeDef.IndexAlgoParams)
	if err != nil {
		return err
	}
	sql, err := genFulltext2BuildFromSourceSQL(origTable, storeDef, metaDef, db, capacity, postingCap, resolveFulltext2ThreadsBuild(ctx), ignoredDef)
	if err != nil {
		return err
	}
	return maintenance.RunSQL(ctx, sql, "fulltext2_create", storeDef.IndexName)
}

// resolveFulltext2ThreadsBuild reads the fulltext2_threads_build session variable. It only
// sizes the build's parallelism, so a context that cannot resolve it builds with the default.
func resolveFulltext2ThreadsBuild(ctx compileplugin.CompileContext) int64 {
	v, err := ctx.ResolveVariable("fulltext2_threads_build", true, false)
	if err != nil {
		return 0
	}
	n, ok := v.(int64)
	if !ok || n < 0 {
		return 0
	}
	return n
}

// resolveFulltext2Capacity reads max_index_capacity from the index's algo_params,
// defaulting when the WITH option was omitted.
func resolveFulltext2Capacity(algoParams string) (int64, error) {
	if algoParams == "" {
		return DefaultMaxIndexCapacity, nil // no WITH options
	}
	flat, err := catalog.IndexParamsStringToMap(algoParams)
	if err != nil {
		return 0, err
	}
	if v, ok := flat[catalog.IndexAlgoParamMaxIndexCapacity]; ok && v != "" {
		n, perr := strconv.ParseInt(v, 10, 64)
		if perr != nil {
			return 0, perr
		}
		if n > 0 {
			return n, nil
		}
	}
	return DefaultMaxIndexCapacity, nil
}

// resolveFulltext2PostingCapacity reads max_postings_capacity from the index's
// algo_params, defaulting when the WITH option was omitted. Mirrors the doc-cap
// resolver; both caps are pinned at CREATE and read back on every build path.
func resolveFulltext2PostingCapacity(algoParams string) (int64, error) {
	if algoParams == "" {
		return DefaultMaxPostingsCapacity, nil
	}
	flat, err := catalog.IndexParamsStringToMap(algoParams)
	if err != nil {
		return 0, err
	}
	if v, ok := flat[catalog.IndexAlgoParamMaxPostingsCapacity]; ok && v != "" {
		n, perr := strconv.ParseInt(v, 10, 64)
		if perr != nil {
			return 0, perr
		}
		if n > 0 {
			return n, nil
		}
	}
	return DefaultMaxPostingsCapacity, nil
}

// resolveFulltext2PositionFree reads position_free from the index's algo_params
// (absence ⇒ false, i.e. a positional/phrase-capable index).
func resolveFulltext2PositionFree(algoParams string) (bool, error) {
	if algoParams == "" {
		return false, nil
	}
	flat, err := catalog.IndexParamsStringToMap(algoParams)
	if err != nil {
		return false, err
	}
	return flat[catalog.IndexAlgoParamPositionFree] == "true", nil
}

// genFulltext2BuildFromSourceSQL emits the CROSS APPLY fulltext2_create build SQL.
func genFulltext2BuildFromSourceSQL(origTable *plan.TableDef, storeDef, metaDef *plan.IndexDef, db string, capacity, postingCap, threadsBuild int64, ignoredDef *plan.IndexDef) (string, error) {
	const srcAlias = "src"
	positionFree, err := resolveFulltext2PositionFree(storeDef.IndexAlgoParams)
	if err != nil {
		return "", err
	}
	jsonNoKeys := jsonTermShapeFromParams(storeDef.IndexAlgoParams)
	cfg := fulltext2.TableConfig{
		DbName:          db,
		SrcTable:        origTable.Name,
		IndexTable:      storeDef.IndexTableName,
		MetadataTable:   metaDef.IndexTableName,
		PKey:            origTable.Pkey.PkeyColName,
		Parser:          parserFromParams(storeDef.IndexAlgoParams),
		TokenFilters:    tokenFiltersFromParams(storeDef.IndexAlgoParams),
		Capacity:        capacity,
		PostingCapacity: postingCap,
		ThreadsBuild:    threadsBuild,
		PositionFree:    positionFree,
		JSONNoKeys:      jsonNoKeys,
		FromSource:      true,
	}
	if ignoredDef != nil {
		cfg.IgnoredTable = ignoredDef.IndexTableName
		if cfg.MaxBadRecords, err = catalog.IndexParamMaxBadRecords(ignoredDef.IndexAlgoParams); err != nil {
			return "", err
		}
	}
	cols := make([]string, 0, len(storeDef.Parts))
	for _, p := range storeDef.Parts {
		cols = append(cols, sqlquote.QualifiedIdent(srcAlias, p))
	}
	// INCLUDE columns: their actual values are stored in the segment docmap (prefilter +
	// coverage). They are passed as the TRAILING fulltext2_create args (after the text
	// columns); cfg.IncludeTypes tells the TVF how many trailing args are INCLUDE values and
	// their types. Resolve names from the first-class field, falling back to algo_params.
	incNames := fulltext2IncludeColumns(storeDef)
	if len(incNames) > 0 {
		incTypes := make([]int32, len(incNames))
		for i, name := range incNames {
			ci, ok := origTable.Name2ColIndex[name]
			if !ok {
				return "", moerr.NewInternalErrorNoCtx("fulltext2 build: INCLUDE column " + name + " not found on source table")
			}
			incTypes[i] = origTable.Cols[ci].Typ.Id
			cols = append(cols, sqlquote.QualifiedIdent(srcAlias, name))
		}
		cfg.IncludeTypes = incTypes
	}
	cfgbytes, err := json.Marshal(cfg)
	if err != nil {
		return "", err
	}
	sql := fmt.Sprintf("SELECT f.* FROM %s AS %s CROSS APPLY fulltext2_create(%s, %s, %s, %s) AS f",
		sqlquote.QualifiedIdent(db, origTable.Name),
		sqlquote.Ident(srcAlias),
		sqlquote.String(storeDef.IndexAlgoParams),
		sqlquote.String(string(cfgbytes)),
		sqlquote.QualifiedIdent(srcAlias, origTable.Pkey.PkeyColName),
		strings.Join(cols, ", "))
	return sql, nil
}

// fulltext2IncludeColumns returns the index's INCLUDE column names, preferring the
// first-class IndexDef field and falling back to the persisted algo_param (reload-safe).
func fulltext2IncludeColumns(def *plan.IndexDef) []string {
	if len(def.IncludedColumns) > 0 {
		return def.IncludedColumns
	}
	m, err := catalog.IndexParamsStringToMap(def.IndexAlgoParams)
	if err != nil {
		return nil
	}
	raw := m[catalog.IncludedColumns]
	if raw == "" {
		return nil
	}
	names, err := catalog.ParseIncludeColumnsValue(raw)
	if err != nil {
		return nil
	}
	return names
}

// HandleReindex runs ALTER … ALTER REINDEX: merge=true compacts the tag=1 tail
// into the tag=0 base (dropping dead docs) via fulltext2_compact; merge=false
// (REBUILD) discards the tail and rebuilds the base from source. Mirrors bm25.
func (Hooks) HandleReindex(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef, _, merge bool) error {
	storeDef, ok := indexDefs[catalog.FullText2Index_TblType_Storage]
	if !ok {
		return moerr.NewInternalErrorNoCtx("fulltext2 storage index definition not found")
	}
	metaDef, ok := indexDefs[catalog.FullText2Index_TblType_Metadata]
	if !ok {
		return moerr.NewInternalErrorNoCtx("fulltext2 metadata index definition not found")
	}
	if merge {
		return handleMergeCompact(ctx, storeDef, metaDef)
	}
	return buildAndRegisterCDC(ctx, storeDef, metaDef, indexDefs[catalog.IndexIgnored_TblType], ctx.OriginalTableDef(), ctx.QryDatabase(), true /* clear tail */)
}

// handleMergeCompact folds the tag=1 CdcTail into the tag=0 base and drops dead
// docs, via the fulltext2_compact TVF (execution-side, one txn) — no re-tokenize.
// Capacity comes from the PERSISTED algo_params (pinned at CREATE) so a manual
// MERGE never depends on the triggering session. Mirrors bm25's handleMergeCompact.
func handleMergeCompact(ctx compileplugin.CompileContext, storeDef, metaDef *plan.IndexDef) error {
	capacity, err := resolveFulltext2Capacity(storeDef.IndexAlgoParams)
	if err != nil {
		return err
	}
	postingCap, err := resolveFulltext2PostingCapacity(storeDef.IndexAlgoParams)
	if err != nil {
		return err
	}
	positionFree, err := resolveFulltext2PositionFree(storeDef.IndexAlgoParams)
	if err != nil {
		return err
	}
	sql := fmt.Sprintf("SELECT * FROM fulltext2_compact(%s, %s, %s, %s, %s, %s) AS f",
		sqlquote.String(ctx.QryDatabase()),
		sqlquote.String(storeDef.IndexTableName),
		sqlquote.String(metaDef.IndexTableName),
		sqlquote.String(strconv.FormatInt(capacity, 10)),
		sqlquote.String(strconv.FormatBool(positionFree)),
		sqlquote.String(strconv.FormatInt(postingCap, 10)))
	return maintenance.RunSQL(ctx, sql, "fulltext2_compact", storeDef.IndexName)
}

// RestoreInitSQL — the clone copies the storage+metadata rows; register CDC from
// the post-clone TS.
func (Hooks) RestoreInitSQL(_ compileplugin.CompileContext, _ map[string]*plan.IndexDef) (bool, string, error) {
	return true, "SELECT 1", nil
}

// AlterCopyInitSQL — a COPY ALTER's cloneUnaffectedIndexes SKIPS this (SkipWholeIndex)
// async index, so unlike RestoreInitSQL the storage/metadata rows are NOT present.
// fulltext2's base (tag=0) + metadata are written only by buildFromSource, and the CDC
// consumer only appends the cdc_tail — so a from-0 CDC alone leaves a queryable-less
// tail with no base and MATCH returns empty (#28837). Returning a REINDEX FORCE_SYNC as
// the InitSQL rebuilds the base from source as the CDC's first iteration (post-commit);
// the replacement then carries the tag=0 base with an empty cdc_tail, not a re-collected
// copy of the rebuilt rows.
func (Hooks) AlterCopyInitSQL(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef) (bool, string, error) {
	var idxName string
	for _, d := range indexDefs {
		if d != nil {
			idxName = d.IndexName
			break
		}
	}
	if idxName == "" {
		return false, "", moerr.NewInternalErrorNoCtx("fulltext2 AlterCopyInitSQL: no index def")
	}
	return true, fmt.Sprintf("ALTER TABLE %s ALTER REINDEX %s FULLTEXT2 FORCE_SYNC",
		sqlquote.QualifiedIdent(ctx.QryDatabase(), ctx.OriginalTableDef().Name),
		sqlquote.Ident(idxName)), nil
}

// ValidateReindexParams — fulltext2 honors position_free on a rebuild (its only
// reindex-time param): POSITION_FREE=TRUE sets it, =FALSE clears it (→ a positional
// rebuild that re-derives positions from source), absence keeps the current setting.
// Other reindex options are ignored. The REBUILD (buildFromSource) then reads the
// merged algo_params. NOTE: changing position_free needs REBUILD (no MERGE) — a MERGE
// cannot re-derive positions when turning position_free OFF.
func (Hooks) ValidateReindexParams(old map[string]string, alter compileplugin.ReindexParamUpdate) (map[string]string, error) {
	pf, hasPF := alter.Params[catalog.IndexAlgoParamPositionFree]
	pc, hasPC := alter.Params[catalog.IndexAlgoParamMaxPostingsCapacity]
	mb, hasMB := alter.Params[catalog.IndexAlgoParamMaxBadRecords]
	if !hasPF && !hasPC && !hasMB {
		return old, nil // nothing fulltext2 honors on a reindex
	}
	merged := make(map[string]string, len(old)+1)
	for k, v := range old {
		merged[k] = v
	}
	if hasPF {
		// A MERGE folds the tag=1 tail into the existing base IN PLACE — it re-serializes the
		// current segments and cannot change their positional format: turning POSITION_FREE OFF has
		// no positions to re-derive (the base dropped them), and CompactSegments deletes the old
		// rows before rebuilding, so a `MERGE POSITION_FREE=FALSE` would commit an EMPTY base even
		// though the source rows are unchanged — data loss. Changing POSITION_FREE requires a full
		// REBUILD (re-derives from the source table). Reject the combination BEFORE the params are
		// persisted, so a MERGE can never mint a format-mismatched base.
		curPF := old[catalog.IndexAlgoParamPositionFree] == "true"
		newPF := pf == "true"
		if alter.Merge && newPF != curPF {
			return nil, moerr.NewInvalidInputNoCtx(
				"fulltext2: changing POSITION_FREE requires a REBUILD (ALTER … REINDEX without MERGE); " +
					"a MERGE compacts the tail into the existing base and cannot re-derive positions")
		}
		if pf == "true" {
			// Only gojieba is meaningful position-free (ngram/json trigrams are noise as
			// bag-of-words). Mirrors the CREATE-time check.
			if old["parser"] != "gojieba" {
				return nil, moerr.NewInvalidInputNoCtxf(
					"fulltext2 POSITION_FREE requires the gojieba parser (this index uses %q); ngram/json need positions", old["parser"])
			}
			merged[catalog.IndexAlgoParamPositionFree] = "true"
		} else {
			// A token_filter index is bag-of-words only — it is BUILT with stopwords stripped,
			// and only the BM25 query strips them back. Turning POSITION_FREE off would leave a
			// positional index whose NL/boolean phrase queries (no longer rejected) cannot match
			// the stripped terms. Reject rather than mint that broken state via REINDEX, which
			// would otherwise bypass the CREATE-time token_filter⇒POSITION_FREE guard.
			if old[catalog.IndexAlgoParamTokenFilter] != "" {
				return nil, moerr.NewInvalidInputNoCtx(
					"fulltext2: cannot turn POSITION_FREE off on a token_filter index (it is bag-of-words only); " +
						"drop and recreate the index without token_filter for a positional index")
			}
			delete(merged, catalog.IndexAlgoParamPositionFree) // false ⇒ positional (param absent)
		}
	}
	// max_postings_capacity override: the grammar already rejected <=0, so a present
	// value is valid; the subsequent REBUILD/MERGE reads it back from the merged
	// algo_params and seals segments at the new posting bound. (max_index_capacity is
	// NOT re-honored on a reindex — a pre-existing fulltext2 limitation, unchanged.)
	if hasPC {
		merged[catalog.IndexAlgoParamMaxPostingsCapacity] = pc
	}
	if hasMB {
		merged[catalog.IndexAlgoParamMaxBadRecords] = mb
	}
	return merged, nil
}

// HandleDropIndex — no algorithm-specific cleanup beyond the generic hidden-table
// deletion the SQL layer performs.
func (Hooks) HandleDropIndex(_ compileplugin.CompileContext, _ map[string]*plan.IndexDef) error {
	return nil
}

// HiddenTableDropPriority: fulltext2's storage and metadata hidden tables have no
// inter-dependency that constrains drop order, so all types drop at the same
// priority (mirrors classic fulltext).
func (Hooks) HiddenTableDropPriority(_ string) int {
	return 0
}

// actionFulltext2Reindex is the idxcron action key for fulltext2's scheduled
// compaction; must match the runtime plugin's SyncDescriptor.IdxcronAction.
const actionFulltext2Reindex = "fulltext2_reindex"

// IdxcronMetadata — the scheduled compaction reads its cadence knobs
// (max_index_capacity, tail thresholds) from the PERSISTED algo_params, so the
// only thing worth pinning in the blob is lower_case_table_names: its VALUE
// matters because the background reindex must fold identifiers in the rebuild
// SQL exactly as the user built under (a mismatch resolves the wrong
// table/column). This mirrors the vector-index plugins' capture list. sql_mode
// is deliberately NOT captured — a background reindex is a system op that runs
// permissive, defaulted at the reindex hook via
// sqlexec.Metadata.ResolveVariableWithSessionDefaults (capturing the user's
// possibly-strict sql_mode would be wrong).
//
// A background re-entry (not frontend) returns nil so the existing task row
// persists. If lower_case_table_names can't be resolved in this context we still
// register with an empty blob (fulltext2 needs only a non-nil blob to register;
// it reads everything else from algo_params). Mirrors bm25.
func (Hooks) IdxcronMetadata(ctx compileplugin.CompileContext) ([]byte, error) {
	if !ctx.IsFrontend() {
		return nil, nil
	}
	blob, err := compileplugin.BuildIdxcronMetadata(ctx, compileplugin.IdxcronVarSpec{
		Capture: []string{"lower_case_table_names"},
	})
	if err != nil {
		return nil, err
	}
	if len(blob) == 0 {
		return []byte("{}"), nil
	}
	return blob, nil
}

// registerFulltext2Idxcron registers the scheduled-compaction task (skipped on a
// background re-entry so the existing task row persists). Mirrors bm25.
func registerFulltext2Idxcron(ctx compileplugin.CompileContext, storeDef *plan.IndexDef, db string, origTable *plan.TableDef) error {
	metadata, err := Hooks{}.IdxcronMetadata(ctx)
	if err != nil {
		return err
	}
	if len(metadata) == 0 {
		return nil
	}
	return ctx.RegisterIdxcronUpdate(origTable.TblId, db, origTable.Name, storeDef.IndexName, actionFulltext2Reindex, metadata)
}

// RenameInitSQL renames the table and its alias-qualified columns in stmts.
func (Hooks) RenameInitSQL(stmts []string, r compileplugin.InitSQLRename) ([]string, error) {
	return compileplugin.RenameInitSQL(stmts, r, nil)
}
