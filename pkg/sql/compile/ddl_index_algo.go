// Copyright 2023 Matrix Origin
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
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func (s *Scope) handleUniqueIndexTable(
	c *Compile,
	mainTableID uint64,
	mainExtra *api.SchemaExtra,
	dbSource engine.Database,
	indexDef *plan.IndexDef,
	qryDatabase string,
	originalTableDef *plan.TableDef,
	indexInfo *plan.CreateTable,
) error {
	if len(indexInfo.GetIndexTables()) != 1 {
		return moerr.NewInternalErrorNoCtx("index table count not equal to 1")
	}

	def := indexInfo.GetIndexTables()[0]
	if err := indexTableBuild(c, mainTableID, mainExtra, def, dbSource); err != nil {
		return err
	}
	// the logic of detecting whether the unique constraint is violated does not need to be done separately,
	// it will be processed when inserting into the hidden table.
	return s.createAndInsertForUniqueOrRegularIndexTable(c, indexDef, qryDatabase, originalTableDef, indexInfo)
}

func (s *Scope) createAndInsertForUniqueOrRegularIndexTable(c *Compile, indexDef *plan.IndexDef,
	qryDatabase string, originalTableDef *plan.TableDef, indexInfo *plan.CreateTable) error {
	// Skip index data population for CCPR tables when this is a CCPR task transaction.
	// The index data will be synced via CCPR data synchronization instead.
	if c.isCCPRTaskTransaction() && isTableFromPublication(originalTableDef) {
		return nil
	}
	insertSQL, err := genInsertIndexTableSql(originalTableDef, indexDef, qryDatabase, indexDef.Unique)
	if err != nil {
		return err
	}
	// Both callers have just created this hidden target in the current DDL
	// transaction. indexTableBuild resolves its actual physical ID, so request
	// one ordinary range lock for that ID rather than preparing every row's
	// key again during backfill. The base-table lock is not used as proof of
	// ownership of the new target's keyspace.
	stmtOpt := executor.StatementOption{}.WithPrePipelineLockTable(indexInfo.GetIndexTables()[0].GetTblId())
	if indexDef.Unique {
		return c.precheckAndInsertUniqueIndexTable(qryDatabase, originalTableDef, indexDef, insertSQL, stmtOpt)
	}
	return c.runSqlWithOptions(insertSQL, stmtOpt)
}

func buildCreateUniqueIndexDuplicateCheckSQL(dbName string, tableDef *plan.TableDef, indexDef *plan.IndexDef) (string, error) {
	prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(indexDef.IndexAlgoParams)
	if err != nil {
		return "", err
	}
	partsExpr := partsToIndexExprStr(indexDef.Parts, prefixLengths)
	keyExpr := partsExpr
	if indexDef.KeyFormat == collation.KeyFormatV1 {
		withPKey := tableDef != nil && tableDef.Pkey != nil && tableDef.Pkey.PkeyColName != ""
		keyExpr = indexBackfillKeyExpr(
			partsExpr,
			indexDef.KeyFormat,
			true,
			len(indexDef.Parts) == 1,
			indexSinglePartNeedsPhysicalKey(tableDef, indexDef),
			withPKey,
		)
	}
	// ENUM uniqueness is the stored ordinal. GROUP BY on the displayed label
	// can collapse distinct members under a case-insensitive collation, even
	// though the index and subsequent writes keep their ordinals separate.
	hasEnum := false
	for _, part := range indexDef.Parts {
		name := catalog.ResolveAlias(part)
		for _, col := range tableDef.Cols {
			if col != nil && strings.EqualFold(col.Name, name) && col.Typ.Id == int32(types.T_enum) {
				hasEnum = true
				break
			}
		}
		if hasEnum {
			break
		}
	}
	if hasEnum && len(indexDef.Parts) == 1 {
		keyExpr = fmt.Sprintf("cast(%s as unsigned)", partsExpr)
	} else if hasEnum && keyExpr == partsExpr {
		// For a composite legacy index the stored key is the serialized tuple.
		keyExpr = fmt.Sprintf("serial(%s)", partsExpr)
	}
	nullCheckExpr := buildUniqueIndexNullCheckExpr(indexDef.Parts, prefixLengths)
	if keyExpr == partsExpr {
		return fmt.Sprintf("SELECT %s FROM %s.%s WHERE %s GROUP BY %s HAVING count(*) > 1 LIMIT 1",
			partsExpr,
			quoteMySQLIdent(dbName),
			quoteMySQLIdent(tableDef.Name),
			nullCheckExpr,
			partsExpr,
		), nil
	}

	// The V1 backfill stores keyExpr, not the source expressions. Grouping by
	// source values here could therefore miss a collation-equivalent collision
	// (or reject values that the backfill would keep distinct). Keep the source
	// expressions in the result for a useful duplicate diagnostic, and use a
	// nested query for the physical-key grouping so the query remains valid with
	// ONLY_FULL_GROUP_BY enabled.
	tableName := fmt.Sprintf("%s.%s", quoteMySQLIdent(dbName), quoteMySQLIdent(tableDef.Name))
	duplicateKeys := fmt.Sprintf(
		"SELECT %s FROM %s WHERE %s GROUP BY %s HAVING count(*) > 1 LIMIT 1",
		keyExpr,
		tableName,
		nullCheckExpr,
		keyExpr,
	)
	return fmt.Sprintf("SELECT %s FROM %s WHERE %s AND %s IN (%s) LIMIT 1",
		partsExpr,
		tableName,
		nullCheckExpr,
		keyExpr,
		duplicateKeys,
	), nil
}

func buildUniqueIndexNullCheckExpr(parts []string, prefixLengths map[string]int) string {
	if len(parts) == 1 {
		partExpr := partsToIndexExprStr(parts, prefixLengths)
		return fmt.Sprintf("%s IS NOT NULL", partExpr)
	}

	nullChecks := make([]string, 0, len(parts))
	for _, rawPart := range parts {
		part := catalog.ResolveAlias(rawPart)
		partExpr := quoteMySQLQualifiedIdent(part)
		if !catalog.IsAlias(rawPart) {
			if length := prefixLengths[part]; length > 0 {
				partExpr = fmt.Sprintf("substring(%s, 1, %d)", partExpr, length)
			}
		}
		nullChecks = append(nullChecks, fmt.Sprintf("%s IS NOT NULL", partExpr))
	}
	return strings.Join(nullChecks, " AND ")
}

func (c *Compile) precheckAndInsertUniqueIndexTable(
	dbName string,
	tableDef *plan.TableDef,
	indexDef *plan.IndexDef,
	insertSQL string,
	stmtOpt executor.StatementOption,
) error {
	// Unique indexes allow NULL keys, so the check mirrors the hidden-index
	// backfill filter and only groups non-NULL keys.
	duplicateCheckSQL, err := buildCreateUniqueIndexDuplicateCheckSQL(dbName, tableDef, indexDef)
	if err != nil {
		return err
	}
	duplicateCheckRes, err := c.runSqlWithResultAndOptions(duplicateCheckSQL, NoAccountId, executor.StatementOption{}.WithDisableLog())
	if err != nil {
		c.proc.Errorf(c.proc.Ctx, "create unique index duplicate check failed, sql is %s", duplicateCheckSQL)
		return err
	}
	defer duplicateCheckRes.Close()

	if values, _, ok := firstAlterCopyResultRow(duplicateCheckRes, len(indexDef.Parts)); ok {
		return moerr.NewDuplicateEntry(c.proc.Ctx, formatAlterCopyPkValue(values), catalog.IndexTableIndexColName)
	}

	// The precheck has already proved source-key uniqueness at this snapshot.
	// Let the hidden-index backfill skip its insert-time PK hash dedup path.
	opt := &plan.AlterCopyOpt{
		TargetTableName: indexDef.IndexTableName,
		SkipPkDedup:     true,
	}
	stmtOpt = stmtOpt.WithAlterCopyOpt(opt)

	restoreCtx := c.proc.Ctx
	if restoreCtx == nil {
		restoreCtx = c.proc.GetTopContext()
		if restoreCtx == nil {
			restoreCtx = context.Background()
		}
	}
	c.proc.Ctx = context.WithValue(restoreCtx, ioutil.PipelineFlushKey, true)
	defer func() {
		c.proc.Ctx = restoreCtx
	}()
	return c.runSqlWithOptions(insertSQL, stmtOpt)
}

func (s *Scope) handleRegularSecondaryIndexTable(
	c *Compile,
	mainTableID uint64,
	mainExtra *api.SchemaExtra,
	dbSource engine.Database,
	indexDef *plan.IndexDef,
	qryDatabase string,
	originalTableDef *plan.TableDef,
	indexInfo *plan.CreateTable,
) error {

	if len(indexInfo.GetIndexTables()) != 1 {
		return moerr.NewInternalErrorNoCtx("index table count not equal to 1")
	}

	def := indexInfo.GetIndexTables()[0]
	if err := indexTableBuild(c, mainTableID, mainExtra, def, dbSource); err != nil {
		return err
	}

	return s.createAndInsertForUniqueOrRegularIndexTable(c, indexDef, qryDatabase, originalTableDef, indexInfo)
}

func (s *Scope) handleMasterIndexTable(
	c *Compile,
	mainTableID uint64,
	mainExtra *api.SchemaExtra,
	dbSource engine.Database,
	indexDef *plan.IndexDef,
	qryDatabase string,
	originalTableDef *plan.TableDef,
	indexInfo *plan.CreateTable,
) error {
	if len(indexInfo.GetIndexTables()) != 1 {
		return moerr.NewInternalErrorNoCtx("index table count not equal to 1")
	}

	def := indexInfo.GetIndexTables()[0]
	err := indexTableBuild(c, mainTableID, mainExtra, def, dbSource)
	if err != nil {
		return err
	}

	// Skip index data population for CCPR tables when this is a CCPR task transaction.
	// The index data will be synced via CCPR data synchronization instead.
	if c.isCCPRTaskTransaction() && isTableFromPublication(originalTableDef) {
		return nil
	}

	return c.populateMasterIndexTable(qryDatabase, originalTableDef, indexDef, executor.StatementOption{})
}

func (c *Compile) populateMasterIndexTable(
	dbName string,
	tableDef *plan.TableDef,
	index *plan.IndexDef,
	options executor.StatementOption,
) error {
	for _, sql := range genInsertIndexTableSqlForMasterIndex(tableDef, index, dbName) {
		if err := c.runSqlWithOptions(sql, options); err != nil {
			return err
		}
	}
	return nil
}

// IsTableClone reports whether this scope executes a `create table … clone` —
// the statement snapshot/restore replays to rebuild a table. Restore-aware
// behavior in the compile/plugin layer keys off this: the experimental-flag
// gate below, and pluginCompileCtx.IsTableClone exposed to index plugins.
func (s *Scope) IsTableClone() bool {
	return s.Magic == TableClone
}

func (s *Scope) isExperimentalEnabled(c *Compile, flag string) (bool, error) {
	if s.IsTableClone() && isPluginExperimentalFlag(flag) {
		// A table-clone scope inherits the source table's index set,
		// which was already created (and gated) when the source went
		// in. Re-checking the experimental gate at clone time would
		// reject existing tables every time the operator demotes the
		// flag back to off — surprising, and not what the legacy
		// behaviour did. Allow any plugin-declared experimental flag
		// to skip the gate at clone; non-plugin flags fall through to
		// the normal resolve.
		return true, nil
	}

	val, err := resolveVariableOrDefault(c.proc, flag, true, false)
	if err != nil {
		return false, err
	}

	if val == nil {
		return false, nil
	}

	return fmt.Sprintf("%v", val) == "1", nil
}

// isPluginExperimentalFlag reports whether flag matches any registered
// plugin's catalog.Hooks.ExperimentalFlag() value. Derives the skip set
// from the plugin registry at call time so a new plugin that declares
// an experimental flag automatically participates in the table-clone
// bypass — no manual update to this file required. Plugins that return
// "" from ExperimentalFlag() (e.g. IVF-FLAT, fulltext) are naturally
// excluded.
func isPluginExperimentalFlag(flag string) bool {
	if flag == "" {
		return false
	}
	for _, p := range indexplugin.All() {
		if p.Catalog().ExperimentalFlag() == flag {
			return true
		}
	}
	return false
}
