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

// Package compile implements the fulltext plugin's compile-layer (DDL)
// hooks.
//
// Lifted from:
//   - pkg/sql/compile/ddl_index_algo.go:132 (handleFullTextIndexTable)
//   - pkg/sql/compile/util.go:528          (genInsertIndexTableSqlForFullTextIndex)
//   - pkg/sql/compile/util.go:113          (insertIntoFullTextIndexTableFormat)
package compile

import (
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// insertIntoFullTextIndexTableFormat is the populate-SQL template,
// lifted verbatim from pkg/sql/compile/util.go:113.
const insertIntoFullTextIndexTableFormat = "INSERT INTO %s SELECT f.* FROM %s AS %s CROSS APPLY fulltext_index_tokenize(%s, %s, %s) AS f;"

// Compile-time interface check.
var _ compileplugin.Hooks = Hooks{}

// Hooks implements plugin/compile.Hooks for fulltext indexes.
type Hooks struct{}

// HandleCreateIndex is lifted from Scope.handleFullTextIndexTable
// (pkg/sql/compile/ddl_index_algo.go:132). indexDefs is keyed by
// IndexAlgoTableType — fulltext's BuildFullTextIndexDefs sets that to
// the empty string (see plan/schema.go), so the map has exactly one
// entry under the "" key.
func (Hooks) HandleCreateIndex(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef) error {
	if len(indexDefs) != 1 {
		return moerr.NewInternalErrorNoCtx("invalid fulltext index table definition")
	}
	// Single-entry map — grab the sole value regardless of key. The
	// dispatcher keys by catalog.ToLower(IndexAlgoTableType) which is
	// "" for fulltext today, but we don't depend on that here.
	var indexDef *plan.IndexDef
	for _, def := range indexDefs {
		indexDef = def
	}

	// 1. create the hidden table.
	if info := ctx.IndexInfo(); info != nil {
		tables := info.GetIndexTables()
		if len(tables) != 1 {
			return moerr.NewInternalErrorNoCtx("index table count not equal to 1")
		}
		if err := ctx.BuildIndexTable(tables[0]); err != nil {
			return err
		}
	}

	originalTableDef := ctx.OriginalTableDef()
	qryDatabase := ctx.QryDatabase()

	// 2. CCPR: skip data population when this is a CCPR task transaction
	// on a publication-subscribed table. The index data syncs via CCPR
	// instead.
	if ctx.IsCCPRTaskTransaction() && ctx.IsTableFromPublication(originalTableDef) {
		return nil
	}

	async, err := indexplugin.IsAsync(indexDef.IndexAlgo, indexDef.IndexAlgoParams)
	if err != nil {
		return err
	}

	// 3a. async: register a CDC task; data syncs via ISCP.
	if async {
		var checks []string
		for _, part := range indexDef.Parts {
			for _, col := range originalTableDef.Cols {
				if col.Name == catalog.ResolveAlias(part) && col.Typ.Id == int32(types.T_datalink) {
					// Consume every source value while returning one aggregate row;
					// RunSql otherwise retains all discarded per-row check results.
					checks = append(checks, "sum(cast(_check_async_datalink_source("+sqlquote.Ident(col.Name)+",true) as unsigned))")
					break
				}
			}
		}
		if len(checks) > 0 {
			if err := ctx.RunSql("select " + strings.Join(checks, ",") + " from " + sqlquote.QualifiedIdent(qryDatabase, originalTableDef.Name)); err != nil {
				return err
			}
		}
		logutil.Infof("fulltext index Async is true")
		sinkerType := ctx.SinkerTypeFromAlgo(catalog.MOIndexFullTextAlgo.ToString())
		return ctx.CreateIndexCdcTask(qryDatabase, originalTableDef.Name,
			originalTableDef.TblId, indexDef.IndexName, sinkerType, false, "", originalTableDef)
	}

	// 3b. sync: populate the index table inside the txn via
	// CROSS APPLY fulltext_index_tokenize.
	insertSQLs, err := genInsertSQL(originalTableDef, indexDef, qryDatabase)
	if err != nil {
		return err
	}
	for _, sql := range insertSQLs {
		if err = ctx.RunSql(sql); err != nil {
			return err
		}
	}
	return nil
}

// HandleReindex — fulltext does not support ALTER … REINDEX.
func (Hooks) HandleReindex(_ compileplugin.CompileContext, _ map[string]*plan.IndexDef, _ bool, _ bool) error {
	return moerr.NewNotSupportedNoCtx("ALTER ... REINDEX is not supported for fulltext indexes")
}

// RestoreInitSQL seeds async classic fulltext from a snapshot of the clone.
// A tail starting at the DDL snapshot can replay in-memory clone inserts
// (coalescing an early update into a single insert), yet omit inherited
// rows in flushed objects. Neither is a safe delta against copied postings:
// REPLACE uses a synthetic key and cannot remove old words by doc_id.
// Clear the copy once during atomic initialization, preserving the hidden
// table ID, then start at zero so ISCP reads all visible documents.
func (Hooks) RestoreInitSQL(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef) (bool, string, error) {
	var idx *plan.IndexDef
	for _, def := range indexDefs {
		idx = def
	}
	if len(indexDefs) != 1 || idx == nil || idx.IndexTableName == "" {
		return false, "", moerr.NewInternalErrorNoCtx("invalid fulltext index table definition")
	}
	t := compileplugin.NewInitSQLTemplate(ctx.QryDatabase(), ctx.OriginalTableDef().Name, idx.IndexName)
	t.SQL = []string{fmt.Sprintf("DELETE FROM {{qident .db %q}} WHERE TRUE", idx.IndexTableName)}
	payload, err := t.Encode()
	return false, payload, err
}

// AlterCopyInitSQL — classic fulltext's index is row-based (doc-term rows), so a COPY
// ALTER's CDC ts=0 replay inserts those rows and rebuilds it; keep the current no-InitSQL
// behavior. (fulltext2 differs: its base segment is built only by buildFromSource, not CDC,
// which is the #28837 gap.)
func (Hooks) AlterCopyInitSQL(_ compileplugin.CompileContext, _ map[string]*plan.IndexDef) (bool, string, error) {
	return false, "", nil
}

// ValidateReindexParams — no-op; fulltext has no reindex-time params.
func (Hooks) ValidateReindexParams(old map[string]string, _ compileplugin.ReindexParamUpdate) (map[string]string, error) {
	return old, nil
}

// HandleDropIndex — no algorithm-specific cleanup beyond the generic
// hidden-table deletion the SQL layer already performs.
func (Hooks) HandleDropIndex(_ compileplugin.CompileContext, _ map[string]*plan.IndexDef) error {
	return nil
}

func (Hooks) HiddenTableDropPriority(_ string) int {
	return 0
}

// IdxcronMetadata — fulltext has no idxcron action
// (SyncDescriptor().IdxcronAction == ""); this is never invoked.
func (Hooks) IdxcronMetadata(_ compileplugin.CompileContext) ([]byte, error) {
	return nil, nil
}

// genInsertSQL is lifted from pkg/sql/compile/util.go:528
// (genInsertIndexTableSqlForFullTextIndex).
func genInsertSQL(originalTableDef *plan.TableDef, indexDef *plan.IndexDef, qryDatabase string) ([]string, error) {
	const srcAlias = "src"
	pkColName := sqlquote.QualifiedIdent(srcAlias, originalTableDef.Pkey.PkeyColName)
	tblname := indexDef.IndexTableName

	parts := make([]string, 0, len(indexDef.Parts))
	for _, p := range indexDef.Parts {
		parts = append(parts, sqlquote.QualifiedIdent(srcAlias, p))
	}
	concat := strings.Join(parts, ",")

	sql := fmt.Sprintf(insertIntoFullTextIndexTableFormat,
		sqlquote.QualifiedIdent(qryDatabase, tblname),
		sqlquote.QualifiedIdent(qryDatabase, originalTableDef.Name),
		sqlquote.Ident(srcAlias),
		sqlquote.String(indexDef.IndexAlgoParams),
		pkColName,
		concat)

	return []string{sql}, nil
}
