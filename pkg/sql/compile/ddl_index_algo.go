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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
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
	return s.createAndInsertForUniqueOrRegularIndexTable(c, mainTableID, indexDef, qryDatabase, originalTableDef, indexInfo)
}

func (s *Scope) createAndInsertForUniqueOrRegularIndexTable(c *Compile, sourceID uint64, indexDef *plan.IndexDef,
	qryDatabase string, originalTableDef *plan.TableDef, indexInfo *plan.CreateTable) error {
	// Skip index data population for CCPR tables when this is a CCPR task transaction.
	// The index data will be synced via CCPR data synchronization instead.
	if c.isCCPRTaskTransaction() && isTableFromPublication(originalTableDef) {
		return nil
	}
	if sourceID == 0 {
		return moerr.NewInternalError(c.proc.Ctx, "index backfill source table ID is missing")
	}
	insertSQL, err := genInsertIndexTableSql(originalTableDef, indexDef, qryDatabase, indexDef.Unique)
	if err != nil {
		return err
	}
	if indexDef.Unique {
		return c.precheckAndInsertUniqueIndexTable(qryDatabase, originalTableDef, indexDef, insertSQL, sourceID)
	}
	return c.runSqlWithOptions(insertSQL, executor.StatementOption{}.WithIndexBackfillSourceID(sourceID))
}

func buildCreateUniqueIndexDuplicateCheckSQL(dbName string, tableDef *plan.TableDef, indexDef *plan.IndexDef) (string, error) {
	partExprs, err := indexPartExpressions(tableDef, indexDef)
	if err != nil {
		return "", err
	}
	nullChecks := make([]string, len(partExprs))
	for i, expr := range partExprs {
		nullChecks[i] = expr + " IS NOT NULL"
	}
	groupExpr := strings.Join(partExprs, ",")
	displayExpr := groupExpr
	if plan2.IndexWeightFunction(indexDef) != "" {
		// Report a conflicting source value, never the binary weight string.
		displayExpr = "min(" + quoteMySQLIdent(indexDef.Parts[0]) + ")"
	}
	return fmt.Sprintf("SELECT %s FROM %s.%s WHERE %s GROUP BY %s HAVING count(*) > 1 LIMIT 1",
		displayExpr,
		quoteMySQLIdent(dbName),
		quoteMySQLIdent(tableDef.Name),
		strings.Join(nullChecks, " AND "),
		groupExpr,
	), nil
}

func (c *Compile) precheckAndInsertUniqueIndexTable(
	dbName string,
	tableDef *plan.TableDef,
	indexDef *plan.IndexDef,
	insertSQL string,
	sourceID uint64,
) error {
	if sourceID == 0 {
		return moerr.NewInternalError(c.proc.Ctx, "index backfill source table ID is missing")
	}
	// The internal source exposes physical values. Group by exactly the
	// non-NULL key parts that the backfill will write.
	duplicateCheckSQL, err := buildCreateUniqueIndexDuplicateCheckSQL(dbName, tableDef, indexDef)
	if err != nil {
		return err
	}
	duplicateCheckRes, err := c.runSqlWithResultAndOptions(duplicateCheckSQL, NoAccountId,
		executor.StatementOption{}.WithDisableLog().WithIndexBackfillSourceID(sourceID))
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
	stmtOpt := executor.StatementOption{}.WithIndexBackfillOpt(dbName, opt).WithIndexBackfillSourceID(sourceID)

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

	return s.createAndInsertForUniqueOrRegularIndexTable(c, mainTableID, indexDef, qryDatabase, originalTableDef, indexInfo)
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
	return c.populateMasterIndexTable(qryDatabase, originalTableDef, indexDef, mainTableID)
}

func (c *Compile) populateMasterIndexTable(dbName string, table *plan.TableDef, index *plan.IndexDef, sourceID uint64) error {
	if sourceID == 0 {
		return moerr.NewInternalError(c.proc.Ctx, "index backfill source table ID is missing")
	}
	opt := executor.StatementOption{}.WithIndexBackfillSourceID(sourceID)
	for _, sql := range genInsertIndexTableSqlForMasterIndex(table, index, dbName) {
		if err := c.runSqlWithOptions(sql, opt); err != nil {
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
	// Only the private ALTER COPY replica is created with index-task
	// registration suppressed. New plugin indexes are checked against the
	// session settings before the replica is created; replay and rebuild can
	// then preserve previously admitted indexes, just as a table clone does.
	copyReplica := s.Magic == CreateTable && c != nil && c.skipIndexTaskRegistration
	copyRebuild := s.Magic == AlterTable && s.Plan.GetDdl().GetAlterTable().GetAlgorithmType() == plan.AlterTable_COPY
	if (s.IsTableClone() || copyReplica || copyRebuild) && isPluginExperimentalFlag(flag) {
		return true, nil
	}

	return c.isExperimentalFlagEnabled(flag)
}

func (c *Compile) isExperimentalFlagEnabled(flag string) (bool, error) {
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
