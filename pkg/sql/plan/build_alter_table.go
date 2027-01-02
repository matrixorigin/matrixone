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

package plan

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/gogo/protobuf/proto"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"go.uber.org/zap"
)

func skipPkDedup(old, new *TableDef, sourceColumns map[string]selectExpr) bool {
	oldPk := old.Pkey
	newPk := new.Pkey

	noOldPk := oldPk == nil || oldPk.PkeyColName == catalog.FakePrimaryKeyColName
	noNewPk := newPk == nil || newPk.PkeyColName == catalog.FakePrimaryKeyColName
	if noNewPk {
		return true
	}

	if noOldPk {
		return false
	}

	// The copy INSERT can skip PK dedup only when every target key value is
	// guaranteed to be identical to its source value. Matching column names are
	// not enough: a type conversion can collapse distinct values during copy.
	if !slices.Equal(oldPk.Names, newPk.Names) {
		return false
	}
	parts := newPk.Names
	if len(parts) == 0 {
		parts = []string{newPk.PkeyColName}
	}
	return alterCopyKeyPartsValueUnchanged(old, new, parts, sourceColumns)
}

func skipUniqueIdxDedup(old, new *TableDef, sourceColumns map[string]selectExpr) map[string]bool {
	var skip map[string]bool
	// In spite of the O(n^2) complexity,
	// it's rare for a table to have enough indexes to cause
	// meaningful performance degradation.
	for _, idx := range new.Indexes {
		if !idx.Unique {
			continue
		}
		for _, oldidx := range old.Indexes {
			if !oldidx.Unique {
				continue
			}
			if oldidx.IndexName == idx.IndexName &&
				slices.Equal(idx.Parts, oldidx.Parts) &&
				oldidx.IndexAlgo == idx.IndexAlgo &&
				oldidx.IndexAlgoParams == idx.IndexAlgoParams &&
				alterCopyKeyPartsValueUnchanged(old, new, idx.Parts, sourceColumns) {
				if skip == nil {
					skip = make(map[string]bool)
				}
				skip[idx.IndexName] = true
				break
			}
		}
	}
	return skip
}

func alterCopyKeyPartsValueUnchanged(
	old, new *TableDef,
	parts []string,
	sourceColumns map[string]selectExpr,
) bool {
	for _, part := range parts {
		name := catalog.ResolveAlias(part)
		source, ok := sourceColumns[name]
		// A same-name DROP/ADD creates a new target column, even when its type is
		// identical to the removed column. The copy INSERT then supplies a default
		// (or generated) value instead of reading the old column. Dedup can only be
		// skipped when the planner's source mapping proves this exact target key is
		// copied from the corresponding old key column.
		if !ok || source.sexprType != exprColumnName || !strings.EqualFold(source.sexprStr, name) {
			return false
		}
		oldCol := FindColumn(old.Cols, name)
		newCol := FindColumn(new.Cols, name)
		if !alterCopyKeyColumnValueUnchanged(oldCol, newCol) {
			return false
		}
	}
	return true
}

func alterCopyPartitionKeyValuesUnchanged(old, new *TableDef, sourceColumns map[string]selectExpr) bool {
	keys := make(map[string]struct{})
	for _, def := range old.GetPartition().GetPartitionDefs() {
		collectPartitionExprColumnNames(def.GetDef(), old, keys)
	}
	if len(keys) == 0 {
		return false
	}
	for key := range keys {
		if !alterCopyKeyPartsValueUnchanged(old, new, []string{key}, sourceColumns) {
			return false
		}
	}
	return true
}

// Signed TINYINT uses Width for JDBC display metadata. ALTER must compare
// the integer domain without losing that metadata from the column definition.
func alterStorageWidth(t *Type) int32 {
	if t.Id == int32(types.T_int8) {
		return types.T_int8.ToType().Width
	}
	return t.Width
}

func alterCopyKeyColumnValueUnchanged(oldCol, newCol *ColDef) bool {
	if oldCol == nil || newCol == nil {
		return false
	}
	// Generated columns are recomputed for the copy INSERT. Even an unchanged
	// generated expression can produce different key values when one of its
	// input columns is altered, so keep target-side dedup enabled.
	if oldCol.GeneratedCol != nil || newCol.GeneratedCol != nil {
		return false
	}
	oldTyp, newTyp := oldCol.Typ, newCol.Typ
	return oldTyp.Id == newTyp.Id &&
		oldTyp.Charset == newTyp.Charset &&
		oldTyp.CollationVersion == newTyp.CollationVersion &&
		oldTyp.NotNullable == newTyp.NotNullable &&
		oldTyp.AutoIncr == newTyp.AutoIncr &&
		alterStorageWidth(&oldTyp) == alterStorageWidth(&newTyp) &&
		oldTyp.Scale == newTyp.Scale &&
		oldTyp.Table == newTyp.Table &&
		oldTyp.Enumvalues == newTyp.Enumvalues &&
		oldTyp.NumericAttributes == newTyp.NumericAttributes
}

func tableHasAutoIncrementColumn(tableDef *TableDef) bool {
	for _, col := range tableDef.Cols {
		if col != nil && col.Typ.AutoIncr && !col.Hidden {
			return true
		}
	}
	return false
}

// TableDefWithIndexVisibility returns a definition with index visibility from
// the same transaction snapshot. Only the index definitions and options need
// to be copied for reconciliation; all other metadata remains read-only.
func TableDefWithIndexVisibility(ctx CompilerContext, tableID uint64, def *TableDef) (*TableDef, error) {
	if def == nil || len(def.Indexes) == 0 {
		return def, nil
	}
	copy := *def
	copy.Indexes = make([]*IndexDef, len(def.Indexes))
	for i, index := range def.Indexes {
		if index != nil {
			copiedIndex := *index
			if index.Option != nil {
				option := *index.Option
				copiedIndex.Option = &option
			}
			copy.Indexes[i] = &copiedIndex
		}
	}
	if err := reconcileIndexVisibility(ctx, tableID, &copy, nil); err != nil {
		return nil, err
	}
	return &copy, nil
}

func reconcileIndexVisibility(
	ctx CompilerContext,
	tableID uint64,
	tableDef *TableDef,
	snapshot *Snapshot,
) error {
	if tableDef == nil || len(tableDef.Indexes) == 0 {
		return nil
	}

	for _, indexDef := range tableDef.Indexes {
		if indexDef == nil {
			return moerr.NewInternalError(ctx.GetContext(), "nil index metadata")
		}
	}
	if catalog.IsSystemTable(tableID) || isSystemDatabase(tableDef.DbName) {
		// System schemas are fixed-visible bootstrap metadata and intentionally
		// have no mo_indexes rows. Their absence is not incomplete user metadata.
		for _, indexDef := range tableDef.Indexes {
			catalog.SetIndexVisibility(indexDef, true)
		}
		return nil
	}

	visibility, err := cloneSnapshotIndexVisibility(ctx, tableDef, snapshot)
	if err != nil {
		return err
	}
	if visibility == nil {
		visibility, err = readIndexVisibility(ctx, snapshot,
			fmt.Sprintf("SELECT name, is_visible FROM mo_catalog.mo_indexes WHERE table_id = %d", tableID), tableID, false)
		if err != nil {
			return err
		}
	}
	var names map[string]bool
	if table := visibility[tableID]; table != nil {
		if table.conflict != nil {
			return table.conflict
		}
		names = table.names
	}

	resolvedVisibility := make([]bool, len(tableDef.Indexes))
	for i, indexDef := range tableDef.Indexes {
		visible, ok := names[indexNameKey(indexDef.IndexName)]
		if !ok {
			return moerr.NewInternalErrorf(ctx.GetContext(),
				"missing visibility metadata for index %q on table %d", indexDef.IndexName, tableID)
		}
		resolvedVisibility[i] = visible
	}
	for i, indexDef := range tableDef.Indexes {
		catalog.SetIndexVisibility(indexDef, resolvedVisibility[i])
	}
	return nil
}

func isSystemDatabase(dbName string) bool {
	return slices.Contains(catalog.SystemDatabases, strings.ToLower(dbName))
}

func autoIncrementValueToOffset(value uint64) uint64 {
	if value > 0 {
		return value - 1
	}
	return 0
}

func buildAlterTableCopy(stmt *tree.AlterTable, cctx CompilerContext, tableDef *TableDef, bindings alterColumnBindings, pureAddColumns bool) (*Plan, error) {
	ctx := cctx.GetContext()
	// 1. get origin table name and Schema name
	schemaName, tableName := string(stmt.Table.Schema()), string(stmt.Table.Name())
	if schemaName == "" {
		schemaName = cctx.DefaultDatabase()
	}

	if tableDef.IsTemporary {
		tableDef = DeepCopyTableDef(tableDef, true)
		tableDef.Name = tableName
	}

	isClusterTable := util.TableIsClusterTable(tableDef.GetTableType())
	accountId, err := cctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	if isClusterTable && accountId != catalog.System_Account {
		return nil, moerr.NewInternalError(ctx, "only the sys account can alter the cluster table")
	}

	// 2. split alter_option list
	// A binary conversion must validate the source identity before MODIFY or
	// CONVERT can erase unsupported persisted collation metadata.
	for _, option := range stmt.Options {
		if charset, ok := option.(*tree.TableOptionCharset); ok && charset.Convert && strings.EqualFold(charset.Charset, "binary") {
			if err := plan.RequireLegacyCollations(tableDef); err != nil {
				return nil, err
			}
		}
	}
	copyTableDef, err := buildCopyTableDef(ctx, tableDef)
	if err != nil {
		return nil, err
	}
	// IndexDef.visible historically used the proto3 false zero value for both
	// default-visible and explicitly invisible indexes. mo_indexes is the
	// authoritative source, so normalize the copied definition before applying
	// the ALTER actions and serializing the temporary CREATE TABLE statement.
	if err := reconcileIndexVisibility(cctx, tableDef.TblId, copyTableDef, nil); err != nil {
		return nil, err
	}
	pendingChecks, err := prepareAlterCopyChecks(cctx, copyTableDef, stmt.Options)
	if err != nil {
		return nil, err
	}
	// The copied definition contains the source allocator's cached offset. It
	// is not a user request and can be far ahead of the actual rows. The copy
	// executor reconciles the explicit request, copied maximum, and source
	// allocator state after the rows are visible in this transaction.
	copyTableDef.AutoIncrOffset = 0
	if err := applyAlterTableCharsetDefault(cctx, copyTableDef, stmt.Options); err != nil {
		return nil, err
	}
	alterTableCtx := initAlterTableContext(tableDef, copyTableDef, schemaName)

	// 3. Apply the clauses in order, keeping pending definitions planner-owned.
	alterTablePlan := &plan.AlterTable{
		Database:       schemaName,
		TableDef:       tableDef,
		CopyTableDef:   copyTableDef,
		IsClusterTable: isClusterTable,
		AlgorithmType:  plan.AlterTable_COPY,
	}

	var (
		pkAffected             bool
		hasAutoIncrementOption bool

		affectedCols             = make([]string, 0, len(tableDef.Cols))
		affectedIndexes          = make([]string, 0, len(tableDef.Indexes))
		rebuildIndexNames        = make(map[string]struct{})
		pairedIndexDrops         = copyIndexDropsPairedWithColumns(ctx, tableDef, stmt.Options, bindings)
		consumedIndexDrops       = make(map[int]struct{})
		pendingAddIndexes        = make([]tree.TableDef, 0)
		generatedDependencySeeds = make(map[string]struct{})
		pendingForeignKeys       []pendingCopyForeignKey
		pendingPrimaryKey        *pendingCopyPrimaryKey
		unsupportedErrorFmt      = "unsupported alter option in copy mode: %s"
		copyFakePKCol            = catalog.IsFakePkName(tableDef.Pkey.PkeyColName)
	)

	affectedAllIdxCols := func() {
		copyFakePKCol = false
		affectedCols = affectedCols[:0]
		for _, colDef := range tableDef.Cols {
			affectedCols = append(affectedCols, colDef.Name)
		}

		affectedIndexes = affectedIndexes[:0]
		for _, idxDef := range tableDef.Indexes {
			affectedIndexes = append(affectedIndexes, idxDef.IndexName)
		}
	}

	for ordinal, spec := range stmt.Options {
		if isIgnoredStorageTableOption(spec) {
			continue
		}
		clausePkAffected := false
		switch option := spec.(type) {
		case *tree.AlterOptionAdd:
			switch optionAdd := option.Def.(type) {
			case *tree.CheckIndex:
				// Names and drops were applied before column mutations. Bind
				// surviving new expressions against the final schema below.
			case *tree.PrimaryKeyIndex:
				if pendingPrimaryKey != nil {
					return nil, moerr.NewErrMultiplePriKey(ctx)
				}
				pendingPrimaryKey, err = preparePendingCopyPrimaryKey(cctx, copyTableDef, optionAdd)
				if err == nil && pendingPrimaryKey == nil {
					err = AddPrimaryKey(cctx, alterTablePlan, optionAdd, alterTableCtx)
				}
				affectedAllIdxCols()
			case *tree.ForeignKey:
				pendingForeignKeys = append(pendingForeignKeys,
					prepareCopyForeignKey(cctx, alterTablePlan, pendingAddIndexes, optionAdd))
			// COPY binds index expressions against the final columns. Own each
			// pending definition once so later renames never mutate the AST.
			case *tree.UniqueIndex:
				index := *optionAdd
				index.KeyParts, index.IndexOption = copyIndexReferences(index.KeyParts, index.IndexOption)
				index.Name = index.GetIndexName()
				pendingAddIndexes = append(pendingAddIndexes, &index)
			case *tree.FullTextIndex:
				index := *optionAdd
				index.KeyParts, index.IndexOption = copyIndexReferences(index.KeyParts, index.IndexOption)
				pendingAddIndexes = append(pendingAddIndexes, &index)
			case *tree.Index:
				index := *optionAdd
				index.KeyParts, index.IndexOption = copyIndexReferences(index.KeyParts, index.IndexOption)
				pendingAddIndexes = append(pendingAddIndexes, &index)
			default:
				// column adding is handled in *tree.AlterAddCol
				return nil, moerr.NewInvalidInputf(ctx,
					unsupportedErrorFmt, formatTreeNode(option))
			}
		case *tree.AlterOptionRenameIndex:
			rename, renameErr := renameIndex(ctx, tableName, copyTableDef.Indexes, option, pendingAddIndexes)
			if renameErr != nil {
				return nil, renameErr
			}
			if rename.OldName != rename.NewName {
				rebuildIndexNames[indexNameKey(rename.OldName)] = struct{}{}
				rebuildIndexNames[indexNameKey(rename.NewName)] = struct{}{}
			}
		case *tree.AlterOptionDrop:
			switch option.Typ {
			case tree.AlterTableDropCheck:
				// Already applied by prepareAlterCopyChecks.
			case tree.AlterTableDropIndex, tree.AlterTableDropKey:
				if _, consumed := consumedIndexDrops[ordinal]; !consumed {
					err = dropAlterCopyIndex(cctx, copyTableDef, alterTableCtx, string(option.Name), pairedIndexDrops[ordinal], rebuildIndexNames)
				}
			case tree.AlterTableDropColumn:
				// Explicitly dropping a dependent index and its source column
				// has the same final schema in either clause order. Retire
				// only that dependency before the column handler sees it.
				if err = dropCopyIndexDependencies(cctx, copyTableDef, alterTableCtx, stmt.Options, ordinal, string(option.Name), pairedIndexDrops, bindings.explicitIndexDrops, consumedIndexDrops, rebuildIndexNames); err != nil {
					return nil, err
				}
				clausePkAffected, err = DropColumn(cctx, alterTablePlan, string(option.Name), alterTableCtx, bindings.clauses[ordinal].preserveIndexes)
				affectedCols = append(affectedCols, string(option.Name))
			case tree.AlterTableDropPrimaryKey:
				// An explicit key transition ends the pending key's lifetime.
				if pendingPrimaryKey != nil {
					if err = pendingPrimaryKey.bind(cctx, alterTablePlan); err != nil {
						return nil, err
					}
					pendingPrimaryKey = nil
				}
				err = DropPrimaryKey(cctx, alterTablePlan, alterTableCtx)
				affectedAllIdxCols()
			default:
				// various indexes\fks dropping are handled in inplace mode.
				return nil, moerr.NewInvalidInputf(ctx,
					unsupportedErrorFmt, formatTreeNode(option))
			}
		case *tree.AlterAddCol:
			clausePkAffected, err = AddColumn(cctx, alterTablePlan, option, alterTableCtx)
			affectedCols = append(affectedCols, option.Column.Name.ColName())
		case *tree.AlterTableModifyColumnClause:
			sourceColumn, hasSource, sourceErr := originalAlterSourceColumn(
				ctx, tableDef, copyTableDef, alterTableCtx, option.NewColumn.Name.ColName(),
			)
			if sourceErr != nil {
				return nil, sourceErr
			}
			clausePkAffected, err = ModifyColumn(cctx, alterTablePlan, option, alterTableCtx)
			if err == nil && hasSource {
				generatedDependencySeeds[sourceColumn] = struct{}{}
			}
			affectedCols = append(affectedCols, option.NewColumn.Name.ColName())
		case *tree.AlterTableChangeColumnClause:
			sourceColumn, hasSource, sourceErr := originalAlterSourceColumn(
				ctx, tableDef, copyTableDef, alterTableCtx, option.OldColumnName.ColName(),
			)
			if sourceErr != nil {
				return nil, sourceErr
			}
			clausePkAffected, err = ChangeColumn(cctx, alterTablePlan, option, alterTableCtx)
			if err == nil {
				renamePendingKeyColumns(copyTableDef.Indexes, pendingAddIndexes, pendingForeignKeys, option.OldColumnName.ColName(), option.NewColumn.Name)
			}
			if err == nil && hasSource {
				generatedDependencySeeds[sourceColumn] = struct{}{}
			}
			affectedCols = appendAffectedAlterColumnNames(
				affectedCols,
				option.OldColumnName.ColName(),
				option.NewColumn.Name.ColName(),
			)
		case *tree.AlterTableRenameColumnClause:
			err = RenameColumn(cctx, alterTablePlan, option, alterTableCtx)
			if err == nil {
				renamePendingKeyColumns(copyTableDef.Indexes, pendingAddIndexes, pendingForeignKeys, option.OldColumnName.ColName(), option.NewColumnName)
			}
			affectedCols = append(affectedCols, option.OldColumnName.ColName())
		case *tree.AlterTableAlterColumnClause:
			clausePkAffected, err = AlterColumn(cctx, alterTablePlan, option, alterTableCtx)
			affectedCols = append(affectedCols, option.ColumnName.String())
		case *tree.TableOptionAutoIncrement:
			hasAutoIncrementOption = true
			copyTableDef.AutoIncrOffset = autoIncrementValueToOffset(option.Value)
			alterTablePlan.Actions = append(alterTablePlan.Actions, &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_AlterAutoIncrement{
					AlterAutoIncrement: &plan.AlterTableAutoIncrement{
						NewOffset: copyTableDef.AutoIncrOffset,
					},
				},
			})
		case *tree.AlterTableOrderByColumnClause:
			err = OrderByColumn(cctx, alterTablePlan, option, alterTableCtx)
			for _, order := range option.AlterOrderByList {
				affectedCols = append(affectedCols, order.Column.ColName())
			}
		case *tree.TableOptionCharset, *tree.TableOptionCollate:
			// Defaults were applied before binding any column. Conversion runs
			// once against the final schema, including columns added by this DDL.
		case *tree.AlterOptionAlgorithm:
			// algorithm hint parsed for compatibility; the actual algorithm
			// is resolved by ResolveAlterTableAlgorithm via the full options list
		case *tree.AlterOptionLock:
			// lock already validated by resolveAndValidateLock; no-op here
		default:
			return nil, moerr.NewInvalidInputf(ctx,
				unsupportedErrorFmt, formatTreeNode(option))
		}
		if err != nil {
			return nil, err
		}
		if pendingPrimaryKey != nil {
			if err = pendingPrimaryKey.validateColumnMutation(cctx, copyTableDef, spec); err != nil {
				return nil, err
			}
			pendingPrimaryKey.observe(spec)
			if len(pendingPrimaryKey.parts) == 0 {
				pendingPrimaryKey = nil
			} else if copyTableDef.Pkey != nil && copyTableDef.Pkey.PkeyColName != catalog.FakePrimaryKeyColName {
				// An inline PRIMARY KEY must not coexist with a pending key.
				return nil, moerr.NewErrMultiplePriKey(ctx)
			}
		}
		pkAffected = pkAffected || clausePkAffected
	}
	if pendingPrimaryKey != nil {
		if err = pendingPrimaryKey.bind(cctx, alterTablePlan); err != nil {
			return nil, err
		}
		affectedAllIdxCols()
	}
	conversion, conversionErr := alterTableCharsetConversion(cctx, stmt.Options)
	if conversionErr != nil {
		return nil, conversionErr
	}
	if conversion != nil {
		if err = convertAlterTableCharacterColumns(cctx, alterTablePlan, alterTableCtx, conversion); err != nil {
			return nil, err
		}
		// Converted values and generated dependents cannot reuse old index
		// bytes, PK dedup proofs, or hidden secondary tables.
		affectedAllIdxCols()
	}
	// Normalize the final COPY definition, after all ALTER clauses. Keeping a
	// table cache policy without a visible auto column would make its internal
	// CREATE invalid; normal SHOW must still faithfully report stored metadata.
	if !tableHasAutoIncrementColumn(copyTableDef) {
		copyTableDef.AutoIdCache = 0
	}
	if err := validateDefaultColumnDependencies(ctx, copyTableDef.Cols); err != nil {
		return nil, err
	}
	reboundGenCols, err := rebindGeneratedColumnsWithDefaultFunc(cctx, tableDef, copyTableDef, schemaName, alterTableCtx)
	if err != nil {
		return nil, err
	}
	for _, colName := range reboundGenCols {
		affectedCols = append(affectedCols, colName)
		generatedDependencySeeds[colName] = struct{}{}
	}
	if err := validateVirtualTimestampExpansion(ctx, copyTableDef); err != nil {
		return nil, err
	}
	if hasAutoIncrementOption && !tableHasAutoIncrementColumn(copyTableDef) {
		return nil, moerr.NewInvalidInputf(ctx,
			"Table '%s' does not have an AUTO_INCREMENT column", tableDef.Name)
	}

	// CHECK expressions retain the original catalog coordinates throughout the
	// schema clauses. Validate them only against the final source-to-target
	// replay, never against a reordered intermediate column slice. The same
	// replay will preserve their bound identity in the internal CREATE.
	var replay *persistedDDLReplay
	for _, check := range copyTableDef.Checks {
		replayErr := retainedCheckReplayError(ctx, check)
		if replayErr == nil {
			continue
		}
		if replay == nil {
			replay = ddlReplayForTable(WithPersistedDDLReplay(ctx, tableDef, copyTableDef), copyTableDef.Name)
		}
		if replay == nil || replay.checks[strings.ToLower(check.Name)] == nil {
			return nil, replayErr
		}
	}

	for _, col := range copyTableDef.Cols {
		if !retainedGeneratedPower(col) {
			continue
		}
		if replay == nil {
			replay = ddlReplayForTable(WithPersistedDDLReplay(ctx, tableDef, copyTableDef), copyTableDef.Name)
		}
		if replay == nil || replay.columns[strings.ToLower(col.Name)] == nil ||
			replay.columns[strings.ToLower(col.Name)].generated == nil {
			return nil, retainedGeneratedPowerReplayError(ctx, col.Name)
		}
	}

	// Generated values are recomputed from the original table rows under the
	// final schema. Rebuild indexes on every generated dependent, not just the
	// directly modified column; otherwise COPY could clone stale index entries.
	// An all-index invalidation already covers these indexes and needs no closure
	// walk.
	if !pkAffected && len(affectedIndexes) == 0 && len(generatedDependencySeeds) > 0 {
		var generatedPrimaryKeyAffected bool
		affectedCols, generatedPrimaryKeyAffected, err = appendAlterGeneratedDependents(
			ctx, tableDef, affectedCols, generatedDependencySeeds,
		)
		if err != nil {
			return nil, err
		}
		if generatedPrimaryKeyAffected {
			// Secondary index entries carry the primary-key value. Recompute all
			// indexes if a changed source can alter a generated primary-key part.
			pkAffected = true
		}
	}

	if pkAffected {
		affectedAllIdxCols()
	} else {
		affectedCols, err = collectAffectedIndexNamesForAlter(tableDef.Indexes, affectedCols)
		if err != nil {
			return nil, err
		}
	}

	// Secondary indexes are bound against the final COPY schema. Keep newly
	// added plugin-index identities separate from affected column/index names:
	// plugin index names and column names share a string namespace otherwise,
	// which can spuriously rebuild an unrelated existing plugin index.
	currentIndexNames := make(map[string]bool, len(copyTableDef.Indexes)+len(pendingAddIndexes))
	for _, indexDef := range copyTableDef.Indexes {
		currentIndexNames[indexNameKey(indexDef.IndexName)] = true
	}
	newPluginIndexes := make(map[string]bool)
	for _, index := range copyTableDef.Indexes {
		if _, renamed := rebuildIndexNames[indexNameKey(index.IndexName)]; renamed && indexplugin.IsPluginAlgo(index.IndexAlgo) {
			newPluginIndexes[index.IndexName] = true
		}
	}
	for _, definition := range pendingAddIndexes {
		addIndex, pluginIndexName, buildErr := buildAlterAddIndex(
			cctx,
			copyTableDef,
			currentIndexNames,
			schemaName,
			tableName,
			definition,
		)
		if buildErr != nil {
			return nil, buildErr
		}
		copyTableDef.Indexes = append(copyTableDef.Indexes, addIndex.IndexInfo.TableDef.Indexes...)
		alterTablePlan.Actions = append(alterTablePlan.Actions, &plan.AlterTable_Action{
			Action: &plan.AlterTable_Action_AddIndex{AddIndex: addIndex},
		})
		if pluginIndexName != "" {
			newPluginIndexes[pluginIndexName] = true
		}
	}
	// A dropped PRIMARY rebinds only once the COPY's final key set exists, so a
	// same-statement ADD UNIQUE on the same columns can supply the surviving
	// key regardless of SQL clause order (review 5691776262).
	if err = applyAlterCopyPrimaryRebind(cctx, copyTableDef, alterTableCtx); err != nil {
		return nil, err
	}
	// A paired UNIQUE removal is also a deferred referenced-key transition.
	// Resolve only after every surviving or newly added index is known.
	if err = applyAlterCopyIndexRebinds(cctx, copyTableDef, alterTableCtx); err != nil {
		return nil, err
	}
	if len(rebuildIndexNames) > 0 {
		rebinds, err := renamedForeignKeyBindings(cctx, tableDef, copyTableDef, nil)
		if err != nil {
			return nil, err
		}
		if err := applyCopyForeignKeyRebinds(cctx, copyTableDef, alterTableCtx, rebinds); err != nil {
			return nil, err
		}
	}
	// Validate against the final schema so forward references can resolve.
	if err = addAlterCopyForeignKeys(
		cctx, alterTablePlan, alterTableCtx, pendingForeignKeys,
	); err != nil {
		return nil, err
	}
	// A surviving constraint must remain executable over the final schema:
	// reject an ALTER that makes a surviving SET NULL child column generated or
	// NOT NULL, or newly turns a surviving mutating FK's child column into a
	// generated column or base column of a STORED generated column.
	droppedFks := droppedFkNames(stmt.Options)
	if err = checkAlterSurvivingFkSetNull(cctx, tableName, droppedFks, tableDef, copyTableDef); err != nil {
		return nil, err
	}
	if err = checkAlterSurvivingFkGeneratedColumns(cctx, tableName, droppedFks, tableDef, copyTableDef); err != nil {
		return nil, err
	}
	for _, check := range pendingChecks {
		if err = appendCheckDef(cctx, copyTableDef, check.ConstraintSymbol, check.Expr, -1, check.GeneratedNameOrdinal); err != nil {
			return nil, err
		}
	}

	if err := validateAlterColumnCount(ctx, tableDef, copyTableDef); err != nil {
		return nil, err
	}
	var allowedAutoIncrementTails map[string]struct{}
	if originalTails := autoIncrementTailColumns(tableDef); len(originalTails) > 0 {
		allowedAutoIncrementTails = make(map[string]struct{}, len(originalTails))
		for name, source := range alterTableCtx.alterColMap {
			if _, allowed := originalTails[source.sexprStr]; source.sexprType == exprColumnName && allowed {
				allowedAutoIncrementTails[name] = struct{}{}
			}
		}
	}
	allowedAutoIncrementTails = allowLegacyCatalogAutoIncrement(cctx, schemaName, tableName, allowedAutoIncrementTails)
	if err := validateAutoIncrementKeys(ctx, copyTableDef, allowedAutoIncrementTails); err != nil {
		return nil, err
	}

	var createTmpDdl string
	createDisplaySql, _, err := constructCreateTableSQL(
		cctx, copyTableDef, nil, true, nil, true, nil,
		false, "", // Internal SQL is parsed in ordinary mode.
		&createTmpDdl, nil, nil,
	)
	if err != nil {
		return nil, err
	}

	// createTmpDdl is the executable replay spelling: the SHOW CREATE display
	// string can carry index spellings the parser cannot replay (SPATIAL KEY),
	// so the internal temporary CREATE must take the replay form instead.
	// Envelope-backed external tables render a valid CREATE on the formatter's
	// early success return without a separate replay spelling; retain that
	// returned DDL there so the copy never consumes an empty CREATE.
	if createTmpDdl == "" {
		createTmpDdl = createDisplaySql
	}
	alterTablePlan.CreateTmpTableSql = createTmpDdl
	alterTablePlan.AffectedCols = affectedCols

	opt := &plan.AlterCopyOpt{
		RenameIndexesOnly:  pureIndexRename(stmt.Options),
		SkipPkDedup:        skipPkDedup(tableDef, copyTableDef, alterTableCtx.alterColMap),
		TargetTableName:    copyTableDef.Name,
		SkipUniqueIdxDedup: skipUniqueIdxDedup(tableDef, copyTableDef, alterTableCtx.alterColMap),
		NewPluginIndexes:   newPluginIndexes,
	}

	opt.SkipIndexesCopy = make(map[string]bool)
	partitionKeysUnchanged := !features.IsPartitioned(tableDef.FeatureFlag) ||
		!slices.ContainsFunc(tableDef.Indexes, func(index *IndexDef) bool {
			return catalog.IsMasterIndexAlgo(index.IndexAlgo)
		}) ||
		alterCopyPartitionKeyValuesUnchanged(tableDef, copyTableDef, alterTableCtx.alterColMap)
	affected := affectedCols
	if len(affectedIndexes) > 0 {
		affected = affectedIndexes
	}
	for _, index := range tableDef.Indexes {
		// DROP INDEX followed by ADD INDEX creates a new logical index
		// even when the name is reused.
		_, recreated := rebuildIndexNames[indexNameKey(index.IndexName)]
		if recreated || !partitionKeysUnchanged && catalog.IsMasterIndexAlgo(index.IndexAlgo) {
			continue
		}
		if !slices.Contains(affected, index.IndexName) {
			opt.SkipIndexesCopy[index.IndexName] = true
		}
	}

	alterTablePlan.Options = opt
	logutil.Info("alter copy option",
		zap.Any("originPk", tableDef.Pkey),
		zap.Any("copyPk", copyTableDef.Pkey),
		zap.Strings("affectedCols", affectedCols),
		zap.Any("option", opt))

	insertTmpDml, err := buildAlterInsertDataSQL(cctx, alterTableCtx, copyTableDef, copyFakePKCol)
	if err != nil {
		return nil, err
	}
	alterTablePlan.InsertTmpDataSql = insertTmpDml

	alterTablePlan.ChangeTblColIdMap = alterTableCtx.changColDefMap
	alterTablePlan.UpdateFkSqls = append(alterTablePlan.UpdateFkSqls, alterTableCtx.UpdateSqls...)
	if pureAddColumns && len(alterTablePlan.Actions) == 0 {
		// COPY markers describe the final layout, not a sequence of engine ADDs.
		// Purity was established from the complete original option list, before
		// constraint resolution can remove no-op clauses.
		for pos, col := range copyTableDef.Cols {
			if FindColumn(tableDef.Cols, col.Name) != nil {
				continue
			}
			previous := ""
			if pos > 0 {
				previous = copyTableDef.Cols[pos-1].Name
			}
			alterTablePlan.Actions = append(alterTablePlan.Actions, &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_AddColumn{AddColumn: &plan.AlterAddColumn{
					Name: col.Name, Type: *DeepCopyType(&col.Typ), Pos: int32(pos), PreName: previous,
				}},
			})
		}
	}
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_ALTER_TABLE,
				Definition: &plan.DataDefinition_AlterTable{
					AlterTable: alterTablePlan,
				},
			},
		},
	}, nil
}

// COPY delays column validation, but a self-reference can already have a
// target at ADD. Keep the planner-owned definition, not its mutable spelling.
type pendingCopyForeignKey struct {
	def   *tree.ForeignKey
	self  bool
	index *IndexDef
	added *tree.UniqueIndex
}

func prepareCopyForeignKey(ctx CompilerContext, alter *plan.AlterTable, pending []tree.TableDef, def *tree.ForeignKey) pendingCopyForeignKey {
	owned := *def
	owned.KeyParts = slices.Clone(def.KeyParts)
	db, name := foreignKeyParent(ctx, def.Refer)
	fk := pendingCopyForeignKey{def: &owned, self: IsFkSelfRefer(db, name, alter.Database, alter.TableDef.Name)}
	if !fk.self {
		return fk
	}
	ref := *def.Refer
	ref.KeyParts = slices.Clone(ref.KeyParts)
	owned.Refer = &ref

	table := alter.CopyTableDef
	cols := foreignKeyReferencedColumns(def.Refer)
	if table.Pkey != nil && foreignKeyReferencedColumnsMatch(table.Pkey.Names, cols) {
		return fk // PRIMARY always wins and cannot be renamed.
	}

	fk.index = selectForeignKeyUniqueIndex(table.Indexes, cols, false)
	if len(pending) == 0 {
		return fk
	}
	namePendingIndexes(table.Indexes, pending)
	best := ""
	if fk.index != nil {
		best = fk.index.IndexName
	}
	for _, candidate := range pending {
		idx, ok := candidate.(*tree.UniqueIndex)
		if ok && (best == "" || idx.Name < best) && pendingUniqueCovers(idx, cols) {
			fk.index, fk.added = nil, idx
			best = idx.Name
		}
	}
	return fk
}

// Pending indexes do not have an IndexDef until all columns are known.
// Only the referenced leading parts must be full-length columns.
func pendingUniqueCovers(idx *tree.UniqueIndex, cols []string) bool {
	if len(idx.KeyParts) < len(cols) {
		return false
	}
	for i, col := range cols {
		part := idx.KeyParts[i]
		if part.ColName == nil || part.Length > 0 || part.ColName.ColName() != col {
			return false
		}
	}
	return true
}

func addAlterCopyForeignKeys(
	cctx CompilerContext,
	alterTablePlan *plan.AlterTable,
	alterTableCtx *AlterTableContext,
	foreignKeys []pendingCopyForeignKey,
) error {
	if len(foreignKeys) == 0 {
		return nil
	}
	ctx := cctx.GetContext()
	if alterTablePlan.CopyTableDef.GetIsTemporary() {
		return moerr.NewNotSupported(ctx, "add foreign key for temporary table")
	}

	// Bind against a planner-owned view of the final schema. Keep the original
	// relation name so self references are recognized even though the physical
	// COPY target has a generated temporary name.
	finalTableDef := DeepCopyTableDef(alterTablePlan.CopyTableDef, true)
	finalTableDef.Name = alterTablePlan.TableDef.Name
	finalTableDef.DbName = alterTablePlan.Database

	foreignKeyNames := make(map[string]struct{}, len(finalTableDef.Fkeys)+len(foreignKeys))
	for _, foreignKey := range finalTableDef.Fkeys {
		if foreignKey != nil && foreignKey.Name != "" {
			foreignKeyNames[strings.ToLower(foreignKey.Name)] = struct{}{}
		}
	}

	for _, pending := range foreignKeys {
		foreignKey := pending.def
		if err := adjustConstraintName(ctx, foreignKey); err != nil {
			return err
		}
		nameKey := strings.ToLower(foreignKey.ConstraintSymbol)
		if _, exists := foreignKeyNames[nameKey]; exists {
			return moerr.NewErrDuplicateKeyName(ctx, foreignKey.ConstraintSymbol)
		}

		fkData, err := getForeignKeyData(
			cctx, alterTablePlan.Database, finalTableDef, foreignKey,
		)
		if err != nil {
			return err
		}
		// #30282: reject ON DELETE/ON UPDATE SET NULL declared over NOT NULL
		// child columns (MySQL error 1830). The check runs against the final
		// schema view so a NOT NULL column introduced by an earlier action of
		// this same ALTER statement is caught as well.
		if err = checkFkSetNullColumnsRequireNullable(ctx, finalTableDef.Cols, fkData.Def, fkData.Cols.Cols); err != nil {
			return err
		}
		if err = checkFkGeneratedColumns(ctx, finalTableDef.Cols, fkData.Def, fkData.Cols.Cols, false); err != nil {
			return err
		}
		if fkData.IsSelfRefer {
			if pending.added != nil {
				fkData.Def.ReferencedIndexName = pending.added.Name
			} else if pending.index != nil && slices.Contains(alterTablePlan.CopyTableDef.Indexes, pending.index) {
				fkData.Def.ReferencedIndexName = pending.index.IndexName
			}
			if err = checkFkColsAreValid(cctx, fkData, finalTableDef); err != nil {
				return err
			}
			fkData.UpdateSql = getSqlForAddFkWithCatalogLayout(
				alterTablePlan.Database,
				alterTablePlan.TableDef.Name,
				fkData,
				fkData.catalogLayout,
			)
		}
		// Match the existing ALTER ADD FOREIGN KEY contract: unlike CREATE TABLE,
		// ALTER does not retain an unresolved parent under foreign_key_checks=0.
		if fkData.ForwardRefer {
			return moerr.NewNoSuchTable(
				ctx, fkData.ParentDbName, fkData.ParentTableName,
			)
		}

		foreignKeyNames[nameKey] = struct{}{}
		finalTableDef.Fkeys = append(finalTableDef.Fkeys, fkData.Def)
		alterTablePlan.CopyTableDef.Fkeys = append(
			alterTablePlan.CopyTableDef.Fkeys, fkData.Def,
		)
		alterTablePlan.Actions = append(alterTablePlan.Actions, &plan.AlterTable_Action{
			Action: &plan.AlterTable_Action_AddFk{
				AddFk: &plan.AlterTableAddFk{
					DbName:    fkData.ParentDbName,
					TableName: fkData.ParentTableName,
					Cols:      slices.Clone(fkData.Cols.Cols),
					Fkey:      fkData.Def,
				},
			},
		})
		alterTableCtx.UpdateSqls = append(alterTableCtx.UpdateSqls, fkData.UpdateSql)
	}
	return buildAlterForeignKeyChecks(cctx, alterTablePlan, finalTableDef.Name, finalTableDef.Cols)
}

// Existing rows are checked after the ALTER. Resolve column IDs against the
// final schema even when the FK was declared before a column or table rename.
func buildAlterForeignKeyChecks(cctx CompilerContext, alter *plan.AlterTable, name string, cols []*ColDef) error {
	first := slices.IndexFunc(alter.Actions, func(a *plan.AlterTable_Action) bool { return a.GetAddFk() != nil })
	if first < 0 {
		return nil
	}
	// With checks disabled the constraint is still installed, but existing
	// rows are exempt. Definition and parent validation have already run.
	enabled, err := IsForeignKeyChecksEnabled(cctx)
	if err != nil || !enabled {
		return err
	}
	ctx := cctx.GetContext()
	for _, action := range alter.Actions[first:] {
		add := action.GetAddFk()
		if add == nil {
			continue
		}
		parentDB, parentName, parentCols := alter.Database, name, cols
		if !IsFkSelfRefer(add.DbName, add.TableName, alter.Database, alter.TableDef.Name) {
			parentDB, parentName = add.DbName, add.TableName
			_, parent, err := cctx.Resolve(parentDB, parentName, nil, nil)
			if err != nil {
				return err
			}
			if parent == nil {
				return moerr.NewNoSuchTable(ctx, parentDB, parentName)
			}
			parentCols = parent.Cols
		}
		sql, err := genSqlForCheckFKConstraints(ctx, add.Fkey, alter.Database, name, cols, parentDB, parentName, parentCols)
		if err != nil {
			return err
		}
		alter.DetectSqls = append(alter.DetectSqls, sql)
	}
	return nil
}

// INPLACE binds each ADD to the current schema. COPY calls this once the
// final columns are known and uses the plugin name to schedule its backfill.
func buildAlterAddIndex(
	ctx CompilerContext,
	table *TableDef,
	currentIndexNames map[string]bool,
	databaseName string,
	tableName string,
	definition tree.TableDef,
) (*plan.AlterTableAddIndex, string, error) {
	if err := checkCreateIndexTableType(ctx.GetContext(), table); err != nil {
		return nil, "", err
	}

	colMap := make(map[string]*ColDef, len(table.Cols)+1)
	for _, col := range table.Cols {
		colMap[col.Name] = col
	}
	if table.Pkey != nil && table.Pkey.CompPkeyCol != nil {
		colMap[table.Pkey.CompPkeyCol.Name] = table.Pkey.CompPkeyCol
	}

	primaryKeyName := getTablePriKeyName(table.Pkey)
	indexInfo := &plan.CreateTable{TableDef: &TableDef{}}
	var indexName string

	switch index := definition.(type) {
	case *tree.UniqueIndex:
		if err := checkIndexKeypartSupportability(ctx.GetContext(), index.KeyParts); err != nil {
			return nil, "", err
		}
		indexName = index.GetIndexName()
		if err := checkDuplicateConstraint(currentIndexNames, indexName, false, ctx.GetContext()); err != nil {
			return nil, "", err
		}
		if indexName == "" {
			setEmptyUniqueIndexName(currentIndexNames, index)
			indexName = index.GetIndexName()
		}
		if err := buildUniqueIndexTable(
			indexInfo, []*tree.UniqueIndex{index}, colMap, primaryKeyName, ctx,
		); err != nil {
			return nil, "", err
		}

	case *tree.FullTextIndex:
		if err := checkIndexKeypartSupportability(ctx.GetContext(), index.KeyParts); err != nil {
			return nil, "", err
		}
		indexName = index.Name
		if err := checkDuplicateConstraint(currentIndexNames, indexName, false, ctx.GetContext()); err != nil {
			return nil, "", err
		}
		if indexName == "" {
			setEmptyFullTextIndexName(currentIndexNames, index)
			indexName = index.Name
		}
		if err := buildFullTextIndexTable(
			indexInfo, []*tree.FullTextIndex{index}, colMap,
			table.Indexes, primaryKeyName, ctx,
		); err != nil {
			return nil, "", err
		}

	case *tree.Index:
		columnCount := len(table.Cols)
		lowered, err := lowerFunctionalIndex(ctx, table, index)
		if err != nil {
			return nil, "", err
		}
		index = lowered
		for _, col := range table.Cols[columnCount:] {
			colMap[col.Name] = col
		}
		if err := checkIndexKeypartSupportability(ctx.GetContext(), index.KeyParts); err != nil {
			return nil, "", err
		}
		indexName = index.Name
		if err := checkDuplicateConstraint(currentIndexNames, indexName, false, ctx.GetContext()); err != nil {
			return nil, "", err
		}
		if indexName == "" {
			setEmptyIndexName(currentIndexNames, index)
			indexName = index.Name
		}
		if err := buildSecondaryIndexDef(
			indexInfo, []*tree.Index{index}, colMap,
			table.Indexes, primaryKeyName, ctx,
		); err != nil {
			return nil, "", err
		}

	default:
		return nil, "", moerr.NewInternalErrorf(
			ctx.GetContext(), "invalid ALTER index definition: %s", formatTreeNode(definition),
		)
	}

	pluginIndexName := ""
	if slices.ContainsFunc(indexInfo.TableDef.Indexes, func(indexDef *plan.IndexDef) bool {
		return indexDef != nil && indexplugin.IsPluginAlgo(indexDef.IndexAlgo)
	}) {
		pluginIndexName = indexName
	}

	return &plan.AlterTableAddIndex{
		DbName:                databaseName,
		TableName:             tableName,
		OriginTablePrimaryKey: primaryKeyName,
		IndexInfo:             indexInfo,
		IndexTableExist:       true,
	}, pluginIndexName, nil
}

func appendAffectedAlterColumnNames(affectedCols []string, oldColName, newColName string) []string {
	affectedCols = append(affectedCols, oldColName)
	if newColName != oldColName {
		affectedCols = append(affectedCols, newColName)
	}
	return affectedCols
}

var ID atomic.Int64

func buildAlterInsertDataSQL(
	ctx CompilerContext,
	alterCtx *AlterTableContext,
	copyTableDef *TableDef,
	copyFakePKCol bool,
) (string, error) {

	schemaName := alterCtx.schemaName
	originTableName := alterCtx.originTableName
	copyTableName := alterCtx.copyTableName

	insertBuffer := bytes.NewBufferString("")
	selectBuffer := bytes.NewBufferString("")

	appendColumn := func(name, expr string) {
		if insertBuffer.Len() > 0 {
			insertBuffer.WriteString(", ")
			selectBuffer.WriteString(", ")
		}
		insertBuffer.WriteString(sqlquote.Ident(name))
		selectBuffer.WriteString(expr)
	}
	for key, value := range alterCtx.alterColMap {
		copyCol := FindColumn(copyTableDef.Cols, key)
		if copyCol != nil && copyCol.GeneratedCol != nil {
			continue
		}
		expr := value.sexprStr
		if value.sexprType == exprColumnName {
			expr = sqlquote.Ident(expr)
		}
		appendColumn(key, expr)
	}

	// A new key part with no source or default has no value for existing
	// rows. Omitting it would fail default lookup even for an empty source.
	// Project NULL so the key constraint is checked only for rows copied.
	for _, name := range copyTableDef.GetPkey().GetNames() {
		if _, mapped := alterCtx.alterColMap[name]; mapped {
			continue
		}
		col := FindColumn(copyTableDef.Cols, name)
		if col == nil || col.Hidden || col.GeneratedCol != nil || col.Typ.AutoIncr || col.Default.GetExpr() != nil {
			continue
		}
		appendColumn(name, "NULL")
	}

	if copyFakePKCol {
		// why select fake pk col here?
		// we want to clone unaffected indexes to avoid deep copy table.
		// but if the primary table has tombstones, the re-generated fake pk column
		// will be mismatched with these index tables, the shallow copy won't work.
		// so we need to select these fake pks into the new table.
		//
		// example:
		// create table t1(a int, b int, index(b));
		// insert into t1 select *, * from generate_series(1,1000*100)g;
		// delete from t1 where a = 1;
		// alter table t1 add column c int;
		// delete from t1 where a = 2;
		// fails, cannot find this row by join index table and the primary table.
		//
		appendColumn(catalog.FakePrimaryKeyColName, sqlquote.Ident(catalog.FakePrimaryKeyColName))
	}

	insertSQL := fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM %s",
		sqlquote.QualifiedIdent(schemaName, copyTableName), insertBuffer.String(),
		selectBuffer.String(), sqlquote.QualifiedIdent(schemaName, originTableName))

	return insertSQL, nil
}

const UnKnownColId uint64 = math.MaxUint64

type AlterTableContext struct {
	// key   --> Copy table column name, letter case: lower
	// value --> Expression used to populate it from the original table
	alterColMap     map[string]selectExpr
	schemaName      string
	originTableName string
	copyTableName   string
	// key oldColId -> new ColDef
	changColDefMap map[uint64]*ColDef
	UpdateSqls     []string
	// pendingPrimaryRebind holds a DROP PRIMARY KEY's key columns until the
	// COPY's final key set is assembled (see applyAlterCopyPrimaryRebind).
	pendingPrimaryRebind []string
	// Retain the key identity and ordered column IDs before an explicit COPY
	// index removal. The columns may subsequently be renamed or dropped.
	pendingIndexRebinds []pendingCopyIndexRebind
}

// originalAlterSourceColumn resolves the original source column currently
// feeding a target column in a COPY ALTER. Added columns may have constant or
// absent source mappings; those must not seed dependency invalidation against
// an original column with the same name.
func originalAlterSourceColumn(
	ctx context.Context,
	originalTableDef, copyTableDef *TableDef,
	alterCtx *AlterTableContext,
	targetColumnName string,
) (string, bool, error) {
	targetCol := FindColumn(copyTableDef.Cols, targetColumnName)
	if targetCol == nil {
		// Let the ALTER option return its normal unknown-column error.
		return "", false, nil
	}

	source, ok := alterCtx.alterColMap[targetCol.Name]
	if !ok || source.sexprType != exprColumnName {
		return "", false, nil
	}

	originalCol := FindColumn(originalTableDef.Cols, source.sexprStr)
	if originalCol == nil {
		return "", false, moerr.NewInternalErrorf(ctx,
			"cannot resolve original source column %q for altered column %q",
			source.sexprStr, targetCol.Name)
	}
	return originalCol.Name, true, nil
}

// AlterCopyAffectedForeignKeyColumns returns the columns whose values or
// comparison semantics can change during ALTER COPY. It includes both direct
// foreign-key endpoints and the stored-generated closure of changed sources.
// The original schema supplies dependency positions; the final copy schema
// supplies the definitions after all ALTER options have been applied.
//
// The returned IDs are original column IDs. COPY remaps those IDs only after
// the temporary relation has been populated, so the live FK guard must inspect
// this set before that boundary.
func AlterCopyAffectedForeignKeyColumns(
	ctx context.Context,
	originalTableDef, copyTableDef *TableDef,
	changeColDefMap map[uint64]*ColDef,
) (map[uint64]string, error) {
	if originalTableDef == nil || copyTableDef == nil {
		return nil, moerr.NewInternalError(ctx, "missing ALTER COPY table definition for foreign-key validation")
	}

	seeds := make(map[string]struct{})
	affected := make(map[uint64]string)
	copyColsByName := make(map[string]*ColDef, len(copyTableDef.Cols))
	for _, copyCol := range copyTableDef.Cols {
		if copyCol != nil {
			copyColsByName[strings.ToLower(copyCol.Name)] = copyCol
		}
	}
	findCopyColumn := func(name string) *ColDef {
		if col := copyColsByName[strings.ToLower(name)]; col != nil {
			return col
		}
		// Keep EqualFold behavior for unusual legacy identifiers that do not
		// normalize through strings.ToLower.
		return FindColumn(copyTableDef.Cols, name)
	}
	hasOriginalGeneratedColumns := false
	hasStoredGeneratedColumns := false
	for _, col := range originalTableDef.Cols {
		if col != nil && col.GeneratedCol != nil {
			hasOriginalGeneratedColumns = true
			break
		}
	}
	for _, tableDef := range []*TableDef{originalTableDef, copyTableDef} {
		for _, col := range tableDef.Cols {
			if col != nil && col.GeneratedCol != nil && col.GeneratedCol.IsStored {
				hasStoredGeneratedColumns = true
				break
			}
		}
		if hasStoredGeneratedColumns {
			break
		}
	}
	for _, originalCol := range originalTableDef.Cols {
		if originalCol == nil || originalCol.Hidden {
			continue
		}
		mappedCol, ok := changeColDefMap[originalCol.ColId]
		if !ok {
			// A removed source can change every generated value that depends on
			// it. Drop validation normally rejects that shape earlier; keeping it
			// in the closure makes the live FK guard fail closed as well.
			seeds[originalCol.Name] = struct{}{}
			affected[originalCol.ColId] = originalCol.Name
			continue
		}
		if mappedCol == nil {
			return nil, moerr.NewInternalErrorf(ctx,
				"nil ALTER COPY column mapping for source column %q", originalCol.Name)
		}
		copyCol := findCopyColumn(mappedCol.Name)
		if copyCol == nil {
			return nil, moerr.NewInternalErrorf(ctx,
				"cannot resolve ALTER COPY target column %q for source column %q",
				mappedCol.Name, originalCol.Name)
		}
		keyValuesMayChange := alterCopyForeignKeyColumnMayChangeValues(originalCol.Typ, copyCol.Typ)
		generatedDefinitionChanged := alterCopyGeneratedDefinitionMayChangeValues(
			originalCol.GeneratedCol, copyCol.GeneratedCol,
		)
		if keyValuesMayChange || (generatedDefinitionChanged &&
			(originalCol.GeneratedCol.GetIsStored() || copyCol.GeneratedCol.GetIsStored())) {
			affected[originalCol.ColId] = originalCol.Name
		}
		// Capacity widening can preserve a direct key while changing the
		// inferred type and result of a dependent generated expression.
		if keyValuesMayChange || alterStorageWidth(&originalCol.Typ) != alterStorageWidth(&copyCol.Typ) || generatedDefinitionChanged {
			seeds[originalCol.Name] = struct{}{}
		}
	}
	if len(seeds) == 0 || !hasOriginalGeneratedColumns || !hasStoredGeneratedColumns {
		// Direct FK endpoints do not need dependency-graph metadata. This is
		// also the normal path for legacy ordinary tables whose Name2ColIndex
		// is absent; do not turn a direct type check into a spurious metadata
		// failure merely because there are no generated dependents to expand.
		return affected, nil
	}

	possiblyChanged, err := collectGeneratedColumnDependents(ctx, originalTableDef, seeds)
	if err != nil {
		return nil, err
	}
	for _, col := range originalTableDef.Cols {
		if col == nil || col.GeneratedCol == nil {
			continue
		}
		if _, changed := possiblyChanged[col.Name]; changed {
			mappedCol := changeColDefMap[col.ColId]
			var copyCol *ColDef
			if mappedCol != nil {
				copyCol = findCopyColumn(mappedCol.Name)
			}
			if col.GeneratedCol.IsStored ||
				(copyCol != nil && copyCol.GeneratedCol != nil && copyCol.GeneratedCol.IsStored) {
				affected[col.ColId] = col.Name
			}
		}
	}
	return affected, nil
}

// alterCopyForeignKeyColumnMayChangeValues tests whether COPY can change a key's
// value or comparison semantics. DECIMAL signedness affects assignment, while
// ZEROFILL on an already unsigned column changes only its display.
func alterCopyForeignKeyColumnMayChangeValues(source, target Type) bool {
	if source.Id != target.Id ||
		source.Scale != target.Scale ||
		source.Enumvalues != target.Enumvalues ||
		source.Charset != target.Charset ||
		source.PadSpace != target.PadSpace ||
		isAttributedDecimalPlanType(source) != isAttributedDecimalPlanType(target) {
		return true
	}
	if alterStorageWidth(&source) == alterStorageWidth(&target) {
		return false
	}
	if source.Width < target.Width {
		if source.Width <= 0 || target.Width <= 0 {
			return true
		}
		switch types.T(source.Id) {
		case types.T_decimal64, types.T_decimal128, types.T_decimal256,
			types.T_char, types.T_varchar, types.T_varbinary:
			// Decimal precision and variable-length capacity widening preserve
			// existing values when all semantic metadata above is unchanged.
			// Ordinary COPY assignment does not pad CHAR; set-operation casts
			// carry their own explicit padding mode and are outside this path.
			return false
		default:
			// BINARY assignment pads with zero bytes; BIT, floating-point display
			// metadata, and internal/array types need a representation-specific
			// proof before they can be treated as value-preserving. Keep the FK
			// guard closed for those conversions.
			return true
		}
	}
	return true
}

func alterCopyGeneratedDefinitionMayChangeValues(source, target *plan.GeneratedCol) bool {
	if source == nil || target == nil {
		return source != target
	}
	if source.IsStored != target.IsStored {
		return true
	}
	// OriginString is the stable expression representation used to recreate
	// generated columns for COPY. Missing text cannot prove the definitions are
	// unchanged, and identical text can still have a different implicit
	// temporal assignment cast or bound expression. In either case validate the live FK endpoints.
	if source.OriginString == "" || target.OriginString == "" ||
		source.OriginString != target.OriginString {
		return true
	}
	if isTemporalBigIntAssignmentWrapper(source.Expr) != isTemporalBigIntAssignmentWrapper(target.Expr) ||
		hasLegacyJSONDecimalCast(source.Expr) != hasLegacyJSONDecimalCast(target.Expr) {
		return true
	}
	// Only generated expressions referencing DEFAULT(...) fold base-column
	// defaults into the bound expression while keeping OriginString unchanged;
	// ordinary column reordering changes ColPos without changing semantics.
	if strings.Contains(strings.ToLower(source.OriginString), "default") {
		return !proto.Equal(source.Expr, target.Expr)
	}
	return false
}

func appendAlterGeneratedDependents(
	ctx context.Context,
	originalTableDef *TableDef,
	affectedCols []string,
	seeds map[string]struct{},
) ([]string, bool, error) {
	if len(seeds) == 0 {
		return affectedCols, false, nil
	}
	// Ordinary tables have no generated dependencies to expand. Keep this path
	// independent of Name2ColIndex, which is not needed for direct index impact
	// and may be absent from legacy table metadata.
	hasGeneratedColumns := false
	for _, col := range originalTableDef.Cols {
		if col != nil && col.GeneratedCol != nil {
			hasGeneratedColumns = true
			break
		}
	}
	if !hasGeneratedColumns {
		return affectedCols, false, nil
	}

	possiblyChangedCols, err := collectGeneratedColumnDependents(ctx, originalTableDef, seeds)
	if err != nil {
		return nil, false, err
	}
	for _, col := range originalTableDef.Cols {
		if col == nil || col.GeneratedCol == nil {
			continue
		}
		if _, changed := possiblyChangedCols[col.Name]; changed {
			affectedCols = append(affectedCols, col.Name)
		}
	}
	return affectedCols, generatedColumnDependenciesAffectPrimaryKey(originalTableDef, possiblyChangedCols), nil
}

func generatedColumnDependenciesAffectPrimaryKey(
	tableDef *TableDef,
	possiblyChangedCols map[string]struct{},
) bool {
	if tableDef == nil || tableDef.Pkey == nil || catalog.IsFakePkName(tableDef.Pkey.PkeyColName) {
		return false
	}

	positions, ok := primaryKeyColumnPositions(tableDef)
	if !ok {
		// Incomplete key metadata is not evidence that the key is unaffected.
		// Conservatively rebuild indexes instead of cloning entries whose
		// primary-key payload may no longer identify the copied base row.
		return true
	}
	for _, pos := range positions {
		if pos < 0 || int(pos) >= len(tableDef.Cols) || tableDef.Cols[pos] == nil {
			return true
		}
		if _, changed := possiblyChangedCols[tableDef.Cols[pos].Name]; changed {
			return true
		}
	}
	return false
}

func (ctx *AlterTableContext) renameColumnSource(oldName, newName string) {
	source, hasSource := ctx.alterColMap[oldName]
	delete(ctx.alterColMap, oldName)
	if hasSource {
		ctx.alterColMap[newName] = source
	}
}

type exprType int

const (
	exprConstValue exprType = iota
	exprColumnName
)

type selectExpr struct {
	sexprType exprType
	sexprStr  string
}

func initAlterTableContext(originTableDef *TableDef, copyTableDef *TableDef, schemaName string) *AlterTableContext {
	alterTblColMap := make(map[string]selectExpr)
	changTblColIdMap := make(map[uint64]*ColDef)
	for _, coldef := range originTableDef.Cols {
		if coldef.Hidden {
			continue
		}

		alterTblColMap[coldef.Name] = selectExpr{
			sexprType: exprColumnName,
			sexprStr:  coldef.Name,
		}

		changTblColIdMap[coldef.ColId] = &plan.ColDef{
			ColId:      UnKnownColId,
			Name:       coldef.Name,
			OriginName: coldef.OriginName,
		}
	}
	return &AlterTableContext{
		alterColMap:     alterTblColMap,
		schemaName:      schemaName,
		originTableName: originTableDef.Name,
		copyTableName:   copyTableDef.Name,
		changColDefMap:  changTblColIdMap,
	}
}

// droppedFkNames collects the FOREIGN KEY constraints the statement drops, so
// surviving-constraint validation does not raise error 1830 for a definition
// this same ALTER is removing anyway.
func droppedFkNames(specs []tree.AlterTableOption) map[string]bool {
	var out map[string]bool
	for _, spec := range specs {
		drop, ok := spec.(*tree.AlterOptionDrop)
		if !ok || drop.Typ != tree.AlterTableDropForeignKey {
			continue
		}
		if out == nil {
			out = make(map[string]bool)
		}
		out[strings.ToLower(string(drop.Name))] = true
	}
	return out
}

func buildCopyTableDef(ctx context.Context, tableDef *TableDef) (*TableDef, error) {
	replicaTableDef := DeepCopyTableDef(tableDef, true)
	replicaTableDef.FeatureFlag &^= features.SchemaEvolved

	id, err := uuid.NewV7()
	if err != nil {
		return nil, moerr.NewInternalError(ctx, "new uuid failed")
	}
	replicaTableDef.Name = replicaTableDef.Name + "_copy_" + id.String()
	if tableDef.IsTemporary {
		// Physical session names can already exceed the SQL identifier limit.
		replicaTableDef.Name = "__mo_alter_copy_" + id.String()
	}
	return replicaTableDef, nil
}

func buildAlterTable(stmt *tree.AlterTable, ctx CompilerContext) (*Plan, error) {
	// ALTER TABLE tbl_name
	//		[alter_option [, alter_option] ...]
	//		[partition_options]
	schemaName, tableName := string(stmt.Table.Schema()), string(stmt.Table.Name())
	if schemaName == "" {
		schemaName = ctx.DefaultDatabase()
	}
	objRef, tableDef, err := ctx.Resolve(schemaName, tableName, nil, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), schemaName, tableName)
	}
	if err := rejectMaterializedViewAlter(tableDef); err != nil {
		return nil, err
	}
	if err := validateTableIndexDefinitions(tableDef); err != nil {
		return nil, err
	}
	if err := validateAlterTableIdentifierDestinations(ctx.GetContext(), stmt.Options); err != nil {
		return nil, err
	}
	if err := validateAlterTableCharsetOptions(ctx, stmt.Options); err != nil {
		return nil, err
	}
	for _, option := range stmt.Options {
		if rename, ok := option.(*tree.AlterOptionTableName); ok {
			if err := rejectCrossDatabaseTableRename(ctx.GetContext(), schemaName, rename); err != nil {
				return nil, err
			}
		}
	}
	isMongoDB, err := IsMongoDBTableDef(ctx.GetContext(), tableDef)
	if err != nil {
		return nil, err
	}
	if isMongoDB {
		return nil, moerr.NewNotSupported(ctx.GetContext(),
			"ALTER TABLE on a MongoDB external table; drop and recreate the external table to change its schema")
	}
	// The copy-based ALTER path cannot work for envelope-backed external
	// tables: it recreates the table from SHOW CREATE output (whose inline
	// config/secret is redacted) and would run the foreign/default query for
	// the data-copy step. Same rationale as the MongoDB guard above.
	if _, isForeign, err := IsForeignTableDef(ctx.GetContext(), tableDef); err != nil {
		return nil, err
	} else if isForeign {
		return nil, moerr.NewNotSupported(ctx.GetContext(),
			"ALTER TABLE on an ESQL/SQL external table; drop and recreate the external table to change its schema")
	}
	if _, isDataStream, err := IsDataStreamTableDef(ctx.GetContext(), tableDef); err != nil {
		return nil, err
	} else if isDataStream {
		return nil, moerr.NewNotSupported(ctx.GetContext(),
			"ALTER TABLE on a datastream external table; drop and recreate the external table to change its schema")
	}
	if _, isKafka, err := IsKafkaTableDef(ctx.GetContext(), tableDef); err != nil {
		return nil, err
	} else if isKafka {
		return nil, moerr.NewNotSupported(ctx.GetContext(),
			"ALTER TABLE on a kafka external table; drop and recreate the external table to change its schema")
	}

	// A read-only file mapping (CSV/JSONLINE/Parquet) cannot take the
	// copy-based ALTER route: the data-copy step fails only later with the
	// generic insert/update/delete error, which misreports an unsupported
	// ALTER as a DML problem (issue #31920). Reject it here so the diagnostic
	// names the ALTER itself; writable file mappings keep their own
	// INSERT/LOAD contract, and their ALTER behavior is unchanged here.
	if IsFileExternalTableDef(tableDef) && !IsWritableFileExternalTableDef(tableDef) {
		if AlterAddsIndexOrConstraint(stmt) {
			// Constraint/index sub-actions keep their dedicated diagnostic:
			// delegate to the established index type rejection. It rejects
			// every external relation, and on an unexpected nil the typed
			// read-only rejection below still fires, so a read-only file
			// mapping is never admitted into the data-copy ALTER route.
			if err := checkCreateIndexTableType(ctx.GetContext(), tableDef); err != nil {
				return nil, err
			}
		}
		return nil, moerr.NewNotSupported(ctx.GetContext(),
			"ALTER TABLE on a read-only external table; drop and recreate the external table to change its schema")
	}

	if tableDef.IsTemporary {
		// Keep unsupported temporary-table DDL (e.g. foreign keys and partitions) closed.
		if !allowTempTableAlter(stmt) {
			return nil, moerr.NewNYI(ctx.GetContext(), "alter table for temporary table")
		}
	}

	if tableDef.ViewSql != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "you should use alter view statemnt for View")
	}
	if IsPropertyGraph(tableDef) {
		return nil, propertyGraphNotTable(ctx.GetContext(), tableDef.DbName, tableDef.Name)
	}
	if objRef.PubInfo != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot alter table in subscription database")
	}
	// Recover generated names before DROP can change their position and COPY
	// can replace the original anonymous declaration with an explicit name.
	tableDef = RecoverGeneratedCheckOrdinals(ctx.GetContext(), tableDef)
	pureAddColumns := pureAlterAddColumns(stmt.Options)
	bindings := analyzeAlterColumnBindings(tableDef, stmt.Options)
	options, err := resolveAlterConstraintOptions(ctx, tableDef, stmt.Options, bindings)
	if err != nil {
		return nil, err
	}
	// Preserve the parser-owned AST: prepared statements may plan it again.
	resolvedStmt := *stmt
	resolvedStmt.Options = options
	stmt = &resolvedStmt
	// Generic CONSTRAINT drops must obey the same physical-key admission
	// as the constraint-specific operations they resolve to.
	if tableDef.KeyFormat == collation.KeyFormatV1 && hasVersionedIndexMutation(stmt.Options) {
		return nil, rejectVersionedIndexMutation(ctx.GetContext(), tableDef)
	}
	isClusterTable := util.TableIsClusterTable(tableDef.GetTableType())
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	if isClusterTable && accountId != catalog.System_Account {
		return nil, moerr.NewInternalError(ctx.GetContext(), "only the sys account can alter the cluster table")
	}

	if stmt.PartitionOption != nil {
		if stmt.Options != nil {
			return nil, moerr.NewParseError(ctx.GetContext(), "Unsupported multi schema change")
		}
		return buildAlterTableInplace(stmt, ctx, tableDef)
	}

	// MODIFY/CHANGE inherit the statement's final default, just as COPY and
	// INPLACE binding do. Admit metadata-only changes against that same domain,
	// without rewriting the resolved source columns or catalog definition.
	if err := checkSchemaEvolvedAlterAddIndexes(ctx, tableDef, stmt.Options); err != nil {
		return nil, err
	}
	effectiveTableDef := *tableDef
	if err := applyAlterTableCharsetDefault(ctx, &effectiveTableDef, stmt.Options); err != nil {
		return nil, err
	}
	instant, rejection, err := canPlanInstantAdd(ctx, objRef, &effectiveTableDef, schemaName, accountId, stmt.Options)
	if err != nil {
		return nil, err
	}
	algorithm, err := resolveAlterTableAlgorithm(tableRuneRemap(ctx, &effectiveTableDef), stmt.Options, &effectiveTableDef, instant, rejection)
	if err != nil {
		return nil, err
	}

	if err := resolveAndValidateLock(ctx.GetContext(), stmt.Options, algorithm, instant); err != nil {
		return nil, err
	}

	if algorithm == plan.AlterTable_COPY {
		return buildAlterTableCopy(stmt, ctx, tableDef, bindings, pureAddColumns)
	}
	if algorithm == plan.AlterTable_INSTANT && instant {
		return buildInstantAddColumn(stmt, ctx, schemaName, tableDef)
	}
	return buildAlterTableInplace(stmt, ctx, tableDef)
}

// An explicit COPY may rebuild a table solely to rename its indexes. A
// mixed ALTER remains an assignment, even for unchanged legacy TEXT columns.
func pureIndexRename(options []tree.AlterTableOption) bool {
	renamed := false
	for _, option := range options {
		switch option.(type) {
		case *tree.AlterOptionRenameIndex:
			renamed = true
		case *tree.AlterOptionAlgorithm, *tree.AlterOptionLock:
		default:
			return false
		}
	}
	return renamed
}

// Only the validated algorithm/lock hints may accompany a pure ADD certificate.
// Call this before filtering or resolving the parser's option list.
func pureAlterAddColumns(options []tree.AlterTableOption) bool {
	added := false
	for _, option := range options {
		switch value := option.(type) {
		case *tree.AlterAddCol:
			if value == nil || value.Column == nil {
				return false
			}
			added = true
		case *tree.AlterOptionAlgorithm:
			if value == nil {
				return false
			}
		case *tree.AlterOptionLock:
			if value == nil {
				return false
			}
		default:
			return false
		}
	}
	return added
}

func hasVersionedIndexMutation(options []tree.AlterTableOption) bool {
	for _, option := range options {
		switch option := option.(type) {
		case *tree.AlterOptionAlterIndex, *tree.AlterOptionAlterReIndex:
			return true
		case *tree.AlterOptionDrop:
			if option.Typ == tree.AlterTableDropIndex ||
				option.Typ == tree.AlterTableDropKey ||
				option.Typ == tree.AlterTableDropPrimaryKey ||
				option.Typ == tree.AlterTableDropColumn {
				return true
			}
		case *tree.AlterOptionAdd:
			switch option.Def.(type) {
			case *tree.PrimaryKeyIndex, *tree.Index, *tree.UniqueIndex, *tree.FullTextIndex:
				return true
			case *tree.ColumnTableDef:
				if columnDefHasIndexAttribute(option.Def.(*tree.ColumnTableDef)) {
					return true
				}
			}
		case *tree.AlterAddCol:
			if columnDefHasIndexAttribute(option.Column) {
				return true
			}
		case *tree.AlterTableAddColumnClause:
			for _, column := range option.NewColumns {
				if columnDefHasIndexAttribute(column) {
					return true
				}
			}
		case *tree.AlterTableModifyColumnClause,
			*tree.AlterTableChangeColumnClause,
			*tree.AlterTableRenameColumnClause:
			// The current in-place column mutation code does not prove that an
			// indexed source column retains the V1 physical-key contract.  Keep
			// every such mutation fail-closed until it can rebind and validate
			// the affected index definitions atomically.
			return true
		case *tree.AlterTableAlterColumnClause:
			return true
		}
	}
	return false
}

func columnDefHasIndexAttribute(column *tree.ColumnTableDef) bool {
	if column == nil {
		return false
	}
	for _, attr := range column.Attributes {
		switch attr.(type) {
		case *tree.AttributePrimaryKey, *tree.AttributeKey,
			*tree.AttributeUnique, *tree.AttributeUniqueKey:
			return true
		}
	}
	return false
}

// Validate both default changes and conversions before algorithm selection.
func validateAlterTableCharsetOptions(ctx CompilerContext, options []tree.AlterTableOption) error {
	_, err := alterTableCharsetConversion(ctx, options)
	if err != nil {
		return err
	}
	defaults := alterTableCharsetDefaultOptions(options)
	if len(defaults) == 0 {
		return nil
	}
	_, err = tableDefaultCharset(ctx, defaults)
	if err != nil {
		return err
	}
	return RequireDatabaseDefaults(ctx.GetContext(), ctx.GetProcess().GetService())
}

func validateAlterTableIdentifierDestinations(ctx context.Context, options []tree.AlterTableOption) error {
	for _, option := range options {
		switch option := option.(type) {
		case *tree.AlterOptionTableName:
			if err := validateIdentifier(ctx, string(option.Name.ToTableName().ObjectName)); err != nil {
				return err
			}
		case *tree.AlterOptionAdd:
			if err := validateTableDefinitionIdentifier(ctx, option.Def); err != nil {
				return err
			}
		case *tree.AlterAddCol:
			if err := validateTableDefinitionIdentifier(ctx, option.Column); err != nil {
				return err
			}
		case *tree.AlterTableAddColumnClause:
			for _, column := range option.NewColumns {
				if err := validateTableDefinitionIdentifier(ctx, column); err != nil {
					return err
				}
			}
		case *tree.AlterTableModifyColumnClause:
			if err := validateTableDefinitionIdentifier(ctx, option.NewColumn); err != nil {
				return err
			}
		case *tree.AlterTableChangeColumnClause:
			if err := validateTableDefinitionIdentifier(ctx, option.NewColumn); err != nil {
				return err
			}
		case *tree.AlterTableRenameColumnClause:
			if err := validateIdentifier(ctx, option.NewColumnName.ColNameOrigin()); err != nil {
				return err
			}
		}
	}
	return nil
}

// Own only the slices whose entries may be replaced by later column
// renames. Key parts and their expressions remain shared until rewritten.
func copyIndexReferences(parts []*tree.KeyPart, opt *tree.IndexOption) ([]*tree.KeyPart, *tree.IndexOption) {
	if opt != nil && len(opt.IncludeColumns) > 0 {
		cloned := *opt
		cloned.IncludeColumns = slices.Clone(opt.IncludeColumns)
		opt = &cloned
	}
	return slices.Clone(parts), opt
}

// A deferred ADD may reference a column that will only be added later.
// Once that column exists, follow it through subsequent RENAME and CHANGE
// clauses, just like an already materialized index.
func renamePendingKeyColumns(indexes []*IndexDef, pending []tree.TableDef, fks []pendingCopyForeignKey, old string, next *tree.UnresolvedName) {
	if old == next.ColName() {
		return
	}
	renameParts := func(parts []*tree.KeyPart) {
		for i, part := range parts {
			if part.Expr != nil {
				visitor := &renameCheckColumnVisitor{oldName: old, newName: next.ColNameOrigin()}
				if expr := rewriteFunctionalIndexExpr(part.Expr, visitor); visitor.changed {
					updated := *part
					updated.Expr = expr
					parts[i] = &updated
				}
			} else if part.ColName != nil && part.ColName.ColName() == old {
				updated := *part
				updated.ColName = next
				parts[i] = &updated
			}
		}
	}
	for _, fk := range fks {
		renameParts(fk.def.KeyParts)
		if fk.self {
			renameParts(fk.def.Refer.KeyParts)
		}
	}
	namePendingIndexes(indexes, pending)
	for _, def := range pending {
		_, parts, opt := alterIndexParts(def)
		renameParts(parts)
		if opt != nil {
			for i, col := range opt.IncludeColumns {
				if col.ColName() == old {
					opt.IncludeColumns[i] = next
				}
			}
		}
	}
}

func alterIndexParts(def tree.TableDef) (*string, []*tree.KeyPart, *tree.IndexOption) {
	switch index := def.(type) {
	case *tree.Index:
		return &index.Name, index.KeyParts, index.IndexOption
	case *tree.UniqueIndex:
		return &index.Name, index.KeyParts, index.IndexOption
	case *tree.FullTextIndex:
		return &index.Name, index.KeyParts, index.IndexOption
	}
	return nil, nil, nil
}

// Fix anonymous names before changing either namespace. Renaming the
// first column of an index must not silently rename the index itself.
func namePendingIndexes(indexes []*IndexDef, pending []tree.TableDef) {
	if !slices.ContainsFunc(pending, func(def tree.TableDef) bool {
		name, _, _ := alterIndexParts(def)
		return *name == ""
	}) {
		return
	}
	names := make(map[string]bool, len(indexes)+len(pending))
	for _, idx := range indexes {
		names[indexNameKey(idx.IndexName)] = true
	}
	for _, def := range pending {
		name, parts, _ := alterIndexParts(def)
		if *name != "" {
			names[indexNameKey(*name)] = true
		} else if !hasFunctionalKey(parts) {
			setEmptyIndexConstraintName(names, name, parts)
		}
	}
}

// Resolve a single logical key at its clause, including deferred COPY adds.
func renameIndex(ctx context.Context, table string, indexes []*IndexDef, opt *tree.AlterOptionRenameIndex, pending []tree.TableDef) (*plan.AlterTableName, error) {
	if IndexNamesEqual(opt.OldName, PrimaryKeyName) {
		return nil, moerr.NewErrWrongNameForIndex(ctx, opt.OldName)
	}
	old, found := resolveIndexName(indexes, opt.OldName)
	next := opt.NewName
	var added *string
	namePendingIndexes(indexes, pending)
	for _, def := range pending {
		name, _, _ := alterIndexParts(def)
		if *name == "" {
			continue
		}
		if IndexNamesEqual(*name, opt.OldName) {
			if found {
				return nil, moerr.NewDuplicateKey(ctx, *name)
			}
			old, found, added = *name, true, name
		} else if IndexNamesEqual(*name, next) {
			return nil, moerr.NewDuplicateKey(ctx, next)
		}
	}
	if !found {
		return nil, moerr.NewErrKeyDoesNotExist(ctx, opt.OldName, table)
	}
	if err := validateIdentifier(ctx, next); err != nil {
		return nil, err
	}
	if IndexNamesEqual(next, PrimaryKeyName) || next == "" || strings.HasSuffix(next, " ") {
		return nil, moerr.NewErrWrongNameForIndex(ctx, next)
	}
	if target, exists := resolveIndexName(indexes, next); exists && target != old {
		return nil, moerr.NewDuplicateKey(ctx, next)
	}
	if added != nil {
		*added = next
	} else {
		ApplyIndexRename(indexes, old, next)
	}
	return &plan.AlterTableName{OldName: old, NewName: next}, nil
}

// ApplyIndexRename changes every physical member in a caller-owned definition.
func ApplyIndexRename(indexes []*plan.IndexDef, old, next string) {
	for _, idx := range indexes {
		if idx.IndexName == old {
			idx.IndexName = next
		}
	}
}

// allowTempTableAlter limits temporary ALTER to supported column, name and index changes.
func allowTempTableAlter(stmt *tree.AlterTable) bool {
	// partition alter is not allowed for temp table
	if stmt.PartitionOption != nil {
		return false
	}
	for _, opt := range stmt.Options {
		switch o := opt.(type) {
		case *tree.AlterOptionAlgorithm, *tree.AlterOptionLock:
			// hints only; validated later by ResolveAlterTableAlgorithm / resolveAndValidateLock
		case *tree.AlterOptionAdd:
			switch o.Def.(type) {
			case *tree.Index, *tree.UniqueIndex, *tree.FullTextIndex:
				// supported add index variants
			default:
				return false
			}
		case *tree.AlterOptionDrop:
			switch o.Typ {
			case tree.AlterTableDropIndex, tree.AlterTableDropKey, tree.AlterTableDropColumn:
				// supported drop index/key/column
			default:
				return false
			}
		case *tree.TableOptionCharset, *tree.TableOptionCollate:
			// Charset ALTER uses the session table's existing DDL/COPY owner.
		case *tree.AlterAddCol, *tree.AlterTableModifyColumnClause,
			*tree.AlterTableRenameColumnClause, *tree.AlterOptionRenameIndex,
			*tree.AlterOptionTableName:
			// supported column and name changes
		default:
			return false
		}
	}
	return true
}

// isIgnoredStorageTableOption reports MySQL storage-engine table options that
// CREATE TABLE accepts and ignores (see buildCreateTable); ALTER TABLE ignores
// them the same way. CHARSET/COLLATE/COMMENT/AUTO_INCREMENT have real effects
// and are handled separately.
func isIgnoredStorageTableOption(option tree.AlterTableOption) bool {
	switch option.(type) {
	case *tree.TableOptionAUTOEXTEND_SIZE, *tree.TableOptionAvgRowLength,
		*tree.TableOptionChecksum, *tree.TableOptionCompression,
		*tree.TableOptionConnection, *tree.TableOptionDataDirectory, *tree.TableOptionIndexDirectory,
		*tree.TableOptionDelayKeyWrite, *tree.TableOptionEncryption, *tree.TableOptionEngine, *tree.TableOptionEngineAttr,
		*tree.TableOptionKeyBlockSize, *tree.TableOptionMaxRows, *tree.TableOptionMinRows, *tree.TableOptionPackKeys,
		*tree.TableOptionPassword, *tree.TableOptionRowFormat, *tree.TableOptionStartTrans, *tree.TableOptionSecondaryEngineAttr,
		*tree.TableOptionStatsAutoRecalc, *tree.TableOptionStatsPersistent, *tree.TableOptionStatsSamplePages,
		*tree.TableOptionTablespace, *tree.TableOptionUnion:
		return true
	}
	return false
}

// An INPLACE backfill reads the pre-ALTER relation. A name introduced by a
// prior column rename can be absent there, or worse, identify a different
// column. Build such indexes from the replacement schema instead.
func addIndexNeedsRenamedColumn(def tree.TableDef, renamed map[string]bool, pk string) bool {
	name, parts, opt := alterIndexParts(def)
	if name == nil {
		return false
	}
	// A single-column primary key is also a part of secondary storage.
	if renamed[pk] {
		return true
	}
	for _, part := range parts {
		if part.ColName != nil && renamed[part.ColName.ColName()] {
			return true
		}
	}
	if opt != nil {
		for _, col := range opt.IncludeColumns {
			if renamed[col.ColName()] {
				return true
			}
		}
	}
	return false
}

func ResolveAlterTableAlgorithm(
	ctx context.Context,
	validAlterSpecs []tree.AlterTableOption,
	tableDef *TableDef,
) (plan.AlterTable_AlgorithmType, error) {
	return resolveAlterTableAlgorithm(ctx, validAlterSpecs, tableDef, false, "")
}

func resolveAlterTableAlgorithm(
	ctx context.Context,
	validAlterSpecs []tree.AlterTableOption,
	tableDef *TableDef,
	instant bool,
	instantRejection string,
) (algorithm plan.AlterTable_AlgorithmType, err error) {
	algorithm = plan.AlterTable_COPY
	functionalCopy := false
	hasTableCharsetOrCollateOption := false
	for _, spec := range validAlterSpecs {
		switch spec.(type) {
		case *tree.TableOptionCharset, *tree.TableOptionCollate:
			hasTableCharsetOrCollateOption = true
		case *tree.AlterTableModifyColumnClause, *tree.AlterTableChangeColumnClause, *tree.AlterTableRenameColumnClause:
			// Even an in-place source widening changes the functional key's
			// inferred type. Rebind and rebuild it together with the base rows.
			for _, index := range tableDef.Indexes {
				if functionalIndexColumn(tableDef, index) != nil {
					functionalCopy = true
				}
			}
		}
		if add, ok := spec.(*tree.AlterOptionAdd); ok {
			if index, ok := add.Def.(*tree.Index); ok && hasFunctionalKey(index.KeyParts) {
				functionalCopy = true
			}
		}
	}
	for _, index := range indexDropOrigins(tableDef, validAlterSpecs) {
		if functionalIndexColumn(tableDef, index) != nil {
			functionalCopy = true
			break
		}
	}

	// First pass: resolve algorithm based on operations, skipping ALGORITHM/LOCK hints.
	var renamedColumns map[string]bool
Loop:
	for _, spec := range validAlterSpecs {
		switch option := spec.(type) {
		case *tree.AlterOptionAlgorithm, *tree.AlterOptionLock:
			continue
		case *tree.AlterOptionAdd:
			if len(renamedColumns) > 0 && addIndexNeedsRenamedColumn(option.Def, renamedColumns, getTablePriKeyName(tableDef.Pkey)) {
				algorithm = plan.AlterTable_COPY
				break Loop
			}
			switch option.Def.(type) {
			case *tree.CheckIndex:
				algorithm = plan.AlterTable_COPY
			case *tree.PrimaryKeyIndex:
				algorithm = plan.AlterTable_COPY
			case *tree.ForeignKey:
				if tableDef != nil && features.IsSchemaEvolved(tableDef.FeatureFlag) {
					algorithm = plan.AlterTable_COPY
				} else {
					algorithm = plan.AlterTable_INPLACE
				}
			case *tree.UniqueIndex:
				algorithm = plan.AlterTable_INPLACE
			case *tree.Index:
				algorithm = plan.AlterTable_INPLACE
			default:
				algorithm = plan.AlterTable_INPLACE
			}
		case *tree.AlterOptionDrop:
			switch option.Typ {
			case tree.AlterTableDropCheck:
				algorithm = plan.AlterTable_COPY
			case tree.AlterTableDropColumn:
				algorithm = plan.AlterTable_COPY
			case tree.AlterTableDropIndex:
				algorithm = plan.AlterTable_INPLACE
			case tree.AlterTableDropKey:
				algorithm = plan.AlterTable_INPLACE
			case tree.AlterTableDropPrimaryKey:
				algorithm = plan.AlterTable_COPY
			case tree.AlterTableDropForeignKey:
				algorithm = plan.AlterTable_INPLACE
			default:
				algorithm = plan.AlterTable_INPLACE
			}
		case *tree.AlterOptionAlterIndex, *tree.AlterOptionRenameIndex:
			algorithm = plan.AlterTable_INPLACE
		case *tree.AlterOptionAlterReIndex:
			algorithm = plan.AlterTable_INPLACE
		case *tree.AlterOptionAlterAutoUpdate:
			algorithm = plan.AlterTable_INPLACE
		case *tree.TableOptionComment:
			algorithm = plan.AlterTable_INPLACE
		case *tree.AlterOptionTableName:
			algorithm = plan.AlterTable_INPLACE
		case *tree.AlterAddCol:
			algorithm = plan.AlterTable_COPY
		case *tree.AlterTableModifyColumnClause:
			algorithm = plan.AlterTable_COPY
			var ok bool
			ok, err = isInplaceModifyColumn(ctx, option, tableDef)
			if err != nil {
				return
			}
			if ok && (!columnChangeAffectsGeneratedDefaultFunc(ctx, tableDef, option.NewColumn.Name.ColName()) ||
				(!hasTableCharsetOrCollateOption && alterColumnPreservesDefaultSemantics(ctx, option.NewColumn.Name.ColName(), option.NewColumn, tableDef))) {
				algorithm = plan.AlterTable_INPLACE
			}
		case *tree.AlterTableChangeColumnClause:
			algorithm = plan.AlterTable_COPY
			var ok bool
			ok, err = isInplaceChangeColumn(ctx, option, tableDef)
			if err != nil {
				return
			}
			if ok && (!columnChangeAffectsGeneratedDefaultFunc(ctx, tableDef, option.OldColumnName.ColName()) ||
				(!hasTableCharsetOrCollateOption && alterColumnPreservesDefaultSemantics(ctx, option.OldColumnName.ColName(), option.NewColumn, tableDef))) {
				algorithm = plan.AlterTable_INPLACE
			}
		case *tree.AlterTableRenameColumnClause:
			old, next := option.OldColumnName.ColName(), option.NewColumnName.ColName()
			if old != next {
				if renamedColumns == nil {
					renamedColumns = make(map[string]bool)
				}
				renamedColumns[old], renamedColumns[next] = true, true
			}
			requiresRebuild, err := renameColumnRequiresPluginIndexRebuild(tableDef, old)
			if err != nil {
				return plan.AlterTable_DEFAULT, err
			}
			if requiresRebuild {
				algorithm = plan.AlterTable_COPY
			} else {
				algorithm = plan.AlterTable_INPLACE
			}
		case *tree.AlterTableAlterColumnClause:
			algorithm = plan.AlterTable_COPY
		case *tree.AlterTableOrderByColumnClause:
			algorithm = plan.AlterTable_COPY
		case *tree.TableOptionCharset:
			algorithm = plan.AlterTable_INPLACE
			if option.Convert {
				algorithm = plan.AlterTable_COPY
			}
		case *tree.TableOptionCollate, *tree.TableOptionAutoIncrement:
			algorithm = plan.AlterTable_INPLACE
		default:
			algorithm = plan.AlterTable_INPLACE
		}
		if algorithm == plan.AlterTable_COPY {
			break Loop
		}
	}

	if functionalCopy {
		algorithm = plan.AlterTable_COPY
	}
	if instant {
		algorithm = plan.AlterTable_INSTANT
	}
	requiredAlgorithm := algorithm // stable baseline for hint validation; algorithm is mutated below

	// Second pass: apply ALGORITHM hint (takes precedence over operation-based resolution).
	for _, spec := range validAlterSpecs {
		alg, ok := spec.(*tree.AlterOptionAlgorithm)
		if !ok {
			continue
		}
		userAlg := resolveAlgorithmHint(alg.Type)
		if userAlg == plan.AlterTable_DEFAULT {
			continue
		}
		if userAlg == plan.AlterTable_INSTANT && requiredAlgorithm == plan.AlterTable_COPY && instantRejection != "" {
			return algorithm, InstantAddUnsupported(ctx, instantRejection)
		}
		if requiredAlgorithm == plan.AlterTable_COPY && userAlg != plan.AlterTable_COPY {
			return algorithm, moerr.NewInvalidInputf(ctx,
				"ALGORITHM=%s is not supported. Reason: this operation requires ALGORITHM=COPY. Try ALGORITHM=COPY.",
				strings.ToUpper(alg.Type))
		}
		algorithm = userAlg
	}

	return
}

func resolveAlgorithmHint(algType string) plan.AlterTable_AlgorithmType {
	switch strings.ToUpper(algType) {
	case "INSTANT":
		return plan.AlterTable_INSTANT
	case "INPLACE":
		return plan.AlterTable_INPLACE
	case "COPY":
		return plan.AlterTable_COPY
	default:
		return plan.AlterTable_DEFAULT
	}
}

func resolveAndValidateLock(
	ctx context.Context,
	options []tree.AlterTableOption,
	algorithm plan.AlterTable_AlgorithmType,
	instantAdd ...bool,
) error {
	// MySQL uses the last LOCK clause if multiple are specified.
	lockType := ""
	for _, opt := range options {
		if lock, ok := opt.(*tree.AlterOptionLock); ok {
			lockType = strings.ToUpper(lock.Type)
		}
	}
	if lockType == "NONE" && algorithm == plan.AlterTable_COPY {
		return moerr.NewInvalidInputf(ctx,
			"LOCK=NONE is not supported. Reason: COPY algorithm requires an exclusive lock. Try LOCK=SHARED.")
	}
	isInstantAdd := len(instantAdd) > 0 && instantAdd[0]
	if lockType == "NONE" && algorithm == plan.AlterTable_INSTANT && isInstantAdd {
		return moerr.NewInvalidInput(ctx,
			"LOCK=NONE is not supported. Reason: INSTANT algorithm requires an exclusive table lock. Try LOCK=DEFAULT.")
	}
	return nil
}

func isInplaceModifyColumn(
	ctx context.Context,
	clause *tree.AlterTableModifyColumnClause,
	tableDef *TableDef,
) (ok bool, err error) {
	return isInplaceColumnDefinition(ctx, clause.NewColumn, clause.Position, tableDef)
}

func isInplaceChangeColumn(
	ctx context.Context,
	clause *tree.AlterTableChangeColumnClause,
	tableDef *TableDef,
) (ok bool, err error) {
	// CHANGE keeps the original spelling for catalog metadata. A case-only
	// rename is therefore not equivalent to MODIFY when identifiers compare
	// case-insensitively: it must use COPY to update foreign-key catalog rows.
	if clause.OldColumnName.ColNameOrigin() != clause.NewColumn.Name.ColNameOrigin() {
		return false, nil
	}
	return isInplaceColumnDefinition(ctx, clause.NewColumn, clause.Position, tableDef)
}

func isInplaceColumnDefinition(
	ctx context.Context,
	column *tree.ColumnTableDef,
	position *tree.ColumnPosition,
	tableDef *TableDef,
) (ok bool, err error) {
	oCol := FindColumn(tableDef.Cols, column.Name.ColName())
	if oCol == nil {
		return false, moerr.NewBadFieldError(
			ctx, column.Name.ColNameOrigin(), tableDef.Name)
	}

	ok, err = positionMatched(ctx, position, tableDef, oCol)
	if err != nil {
		return
	}
	if !ok {
		return
	}

	ok, err = storageAgnosticType(ctx, column, oCol, tableDef.DefaultCharset)
	if err != nil {
		return
	}
	if !ok {
		return
	}

	ok, err = storageAgnosticAttrs(ctx, column, oCol)
	if err != nil {
		return
	}
	if !ok {
		return
	}

	return
}

func positionMatched(
	ctx context.Context,
	nPos *tree.ColumnPosition,
	tableDef *TableDef,
	oCol *ColDef,
) (ok bool, err error) {
	ok = true
	if nPos != nil && nPos.Typ != tree.ColumnPositionNone {
		var newPos int
		newPos, err = findPositionRelativeColumn(ctx, tableDef.Cols, nPos)
		if err != nil {
			ok = false
			return
		}
		if newPos != int(oCol.ColId-1) {
			ok = false
		}
	}
	return
}

// return true for char and varchar with increased width
func storageAgnosticType(
	ctx context.Context,
	nCol *tree.ColumnTableDef,
	oCol *ColDef,
	defaultCharset uint32,
) (ok bool, err error) {

	nTy, err := getColumnTypeFromAst(ctx, nCol, defaultCharset, nil)
	if err != nil {
		return
	}

	oTy := oCol.Typ

	if oTy.Id != nTy.Id ||
		oTy.Scale != nTy.Scale ||
		oTy.Enumvalues != nTy.Enumvalues ||
		oTy.EnumCollation != nTy.EnumCollation ||
		oTy.AutoIncr != nTy.AutoIncr ||
		oTy.Charset != nTy.Charset ||
		oTy.CollationVersion != nTy.CollationVersion ||
		oTy.GetNumericAttributes() != nTy.GetNumericAttributes() {
		// A DECIMAL UNSIGNED/ZEROFILL mask change re-domains the stored values
		// without changing their storage layout: it must take the COPY path so
		// every existing row re-enters through the write-side assignment
		// admission instead of publishing metadata over unchecked data.
		return
	}

	if nTy.Id == int32(types.T_varchar) || nTy.Id == int32(types.T_char) {
		ok = oTy.Width == nTy.Width || types.T(oTy.Id).IsVarlenaWidthIncrease(oTy.Width, nTy.Width)
		return
	}

	// For every other type, only a byte-for-byte identical storage layout can
	// avoid a COPY. Attribute changes are checked separately below.
	ok = alterStorageWidth(&oTy) == alterStorageWidth(&nTy)
	return
}

func storageAgnosticAttrs(
	_ context.Context,
	nCol *tree.ColumnTableDef,
	oCol *ColDef,
) (ok bool, err error) {
	ok = true
	for _, attr := range nCol.Attributes {
		switch a := attr.(type) {
		case *tree.AttributeNull:
			oCanBeNull := oCol.Default != nil && oCol.Default.NullAbility
			nCanBeNull := a.Is
			// ❌ Null -> Not Null: rewrite to check
			// ✅ Not Null -> Null: drop not null is allowed
			// ✅ Not Null -> Not Null
			// ✅ Null -> Null
			if oCanBeNull != nCanBeNull && oCanBeNull {
				ok = false
			}
		case *tree.AttributeOnUpdate:
			oExpr := ""
			if oCol.OnUpdate != nil {
				oExpr = oCol.OnUpdate.OriginString
			}
			nExpr := tree.String(a.Expr, dialect.MYSQL)
			if oExpr != nExpr {
				ok = false
			}
		case *tree.AttributeComment, *tree.AttributeDefault:
			// keep ok true, we don't care about what comment or default is
			ok = true
		default:
			// key, primary key, unique key, auto increment, reference etc.
			// all of these involve third party constraint tables
			// so we don't support them in inplace alter table
			ok = false
		}
		if !ok {
			return
		}
	}
	return
}

func buildNotNullColumnVal(col *ColDef) string {
	// SET uses uint64 physically, and geometry's SQL literal depends on subtype/SRID.
	if isSetPlanType(&col.Typ) {
		return "''"
	}
	if isGeometryPlanType(&col.Typ) {
		return buildGeometryNotNullColumnVal(col)
	}
	if isEnumPlanType(&col.Typ) {
		return "1"
	}
	return types.AlterCopyBackfillLiteral(types.T(col.Typ.Id), col.Typ.Width)
}

func buildGeometryNotNullColumnVal(col *ColDef) string {
	emptyWKT := geometryEmptyWKTForSubtype(geometrySubtypeName(&col.Typ))
	srid, ok := geometrySRIDValue(&col.Typ)
	if ok {
		return fmt.Sprintf("st_geomfromtext('%s', %d)", emptyWKT, srid)
	}
	return fmt.Sprintf("st_geomfromtext('%s')", emptyWKT)
}

func geometryEmptyWKTForSubtype(subtype string) string {
	subtype = normalizeGeometrySubtype(subtype)
	switch subtype {
	case "", "GEOMETRY", "GEOMETRYCOLLECTION":
		return "GEOMETRYCOLLECTION EMPTY"
	case "POINT":
		return "POINT EMPTY"
	case "LINESTRING":
		return "LINESTRING EMPTY"
	case "POLYGON":
		return "POLYGON EMPTY"
	case "MULTIPOINT":
		return "MULTIPOINT EMPTY"
	case "MULTILINESTRING":
		return "MULTILINESTRING EMPTY"
	case "MULTIPOLYGON":
		return "MULTIPOLYGON EMPTY"
	default:
		return subtype + " EMPTY"
	}
}

func sameGeneratedBindingType(before, after Type) bool {
	before.Table, after.Table = "", ""
	return proto.Equal(&before, &after)
}

// sameGeneratedDefaultInput compares the metadata DEFAULT(col) reads, not
// column position, comment or table lineage. Catalog types carry Table, while
// MODIFY builds a fresh type and SET DEFAULT can copy Table into the literal.
func sameGeneratedDefaultInput(old, next *ColDef) bool {
	if old == nil || old.ColId != next.ColId || (old.GeneratedCol == nil) != (next.GeneratedCol == nil) {
		return false
	}
	if !sameGeneratedBindingType(old.Typ, next.Typ) {
		return false
	}
	if proto.Equal(old.Default, next.Default) {
		return true
	}
	// Equivalent literal spellings can produce the same typed value. Keep
	// expression defaults distinct even when constant folding yielded a literal.
	left, right := old.Default.GetExpr(), next.Default.GetExpr()
	if left.GetLit() == nil || right.GetLit() == nil || old.Default.NullAbility != next.Default.NullAbility ||
		isGeneratedExpressionDefault(old.Default) || isGeneratedExpressionDefault(next.Default) {
		return false
	}
	return sameGeneratedBindingType(left.Typ, right.Typ) && proto.Equal(left.GetLit(), right.GetLit())
}

func rebindGeneratedColumnsWithDefaultFunc(cctx CompilerContext, original, tableDef *TableDef, schemaName string, alterCtx *AlterTableContext) ([]string, error) {
	if tableDef == nil {
		return nil, nil
	}
	ctx := cctx.GetContext()
	bindCtx := ddlExpressionContext(cctx, ctx)
	proc := cctx.GetProcess()
	var rebound, changedDefaults []string
	var oldByName map[string]*ColDef
	for _, col := range tableDef.Cols {
		if col == nil || col.GeneratedCol == nil || col.GeneratedCol.OriginString == "" {
			continue
		}
		if !strings.Contains(strings.ToLower(col.GeneratedCol.OriginString), "default") {
			continue
		}
		stmt, expr, ok := parseGeneratedColExprWithDefaultFunc(ctx, col.GeneratedCol.OriginString)
		if !ok {
			continue
		}
		// COPY already remaps ordinary column references and checks their
		// types during persisted DDL replay. Only DEFAULT references disappear
		// from the bound tree. Rebinding an unaffected tree here would replace
		// its original session semantics (for example, decimal division scale).
		if oldByName == nil {
			oldByName = make(map[string]*ColDef, len(original.Cols))
			for _, old := range original.Cols {
				if old != nil {
					oldByName[old.Name] = old
				}
			}
			for _, next := range tableDef.Cols {
				if next != nil && !sameGeneratedDefaultInput(oldByName[next.Name], next) {
					changedDefaults = append(changedDefaults, next.Name)
				}
			}
		}
		// The dependency graph and index names still refer to the source.
		// Follow the COPY mapping through CHANGE/RENAME, including when a
		// later clause reuses the old name for a different column.
		source, retained, err := originalAlterSourceColumn(ctx, original, tableDef, alterCtx, col.Name)
		if err != nil {
			stmt.Free()
			return nil, err
		}
		old := oldByName[source]
		if retained && old != nil && old.ColId == col.ColId && old.GeneratedCol != nil &&
			old.GeneratedCol.OriginString == col.GeneratedCol.OriginString &&
			!slices.ContainsFunc(changedDefaults, func(name string) bool { return astFindDefaultFunc(expr, name) }) {
			stmt.Free()
			continue
		}
		genExpr, err := bindGeneratedExprAST(bindCtx, expr, col.Name, col.Typ, tableDef.Cols, schemaName, proc)
		stmt.Free()
		if err != nil {
			return nil, err
		}
		if err := preserveRetainedJSONDecimalCasts(ctx, col.GeneratedCol.Expr, genExpr); err != nil {
			return nil, err
		}
		if !proto.Equal(col.GeneratedCol.Expr, genExpr) {
			col.GeneratedCol.Expr = genExpr
			if retained {
				rebound = append(rebound, source)
			}
		}
	}
	return rebound, nil
}

func columnChangeAffectsGeneratedDefaultFunc(ctx context.Context, tableDef *TableDef, targetColName string) bool {
	if tableDef == nil || targetColName == "" {
		return false
	}
	for _, col := range tableDef.Cols {
		if col == nil || col.GeneratedCol == nil {
			continue
		}
		if (strings.EqualFold(col.Name, targetColName) && generatedColReferencesDefaultOf(ctx, col.GeneratedCol.OriginString, "")) ||
			generatedColReferencesDefaultOf(ctx, col.GeneratedCol.OriginString, targetColName) {
			return true
		}
	}
	return false
}

// alterColumnPreservesDefaultSemantics returns true only when a MODIFY/CHANGE
// COLUMN on a column referenced by DEFAULT(col) is strictly a metadata-only
// change (e.g. COMMENT) that preserves column name, non-generated status, exact
// type/width/charset/collation/enum/nullability/on-update/auto-incr, and
// equivalent DEFAULT definition.
func alterColumnPreservesDefaultSemantics(
	ctx context.Context,
	oldColName string,
	newColumn *tree.ColumnTableDef,
	tableDef *TableDef,
) bool {
	if tableDef == nil || newColumn == nil || oldColName == "" {
		return false
	}
	if !strings.EqualFold(oldColName, newColumn.Name.ColName()) {
		return false
	}
	oCol := FindColumn(tableDef.Cols, oldColName)
	if oCol == nil || oCol.GeneratedCol != nil {
		return false
	}

	nTy, err := getColumnTypeFromAst(ctx, newColumn, tableDef.DefaultCharset, nil)
	if err != nil {
		return false
	}
	oTy := oCol.Typ
	if oTy.Id != nTy.Id ||
		alterStorageWidth(&oTy) != alterStorageWidth(&nTy) ||
		oTy.Scale != nTy.Scale ||
		oTy.Enumvalues != nTy.Enumvalues ||
		oTy.EnumCollation != nTy.EnumCollation ||
		oTy.AutoIncr != nTy.AutoIncr ||
		oTy.Charset != nTy.Charset ||
		oTy.CollationVersion != nTy.CollationVersion ||
		oTy.GetNumericAttributes() != nTy.GetNumericAttributes() {
		return false
	}

	nNullAbility := true
	hasNullAttr := false
	var nDefaultAttr *tree.AttributeDefault
	nOnUpdate := ""
	hasOnUpdateAttr := false
	for _, attr := range newColumn.Attributes {
		switch a := attr.(type) {
		case *tree.AttributeNull:
			if hasNullAttr {
				return false
			}
			nNullAbility = a.Is
			hasNullAttr = true
		case *tree.AttributeDefault:
			if nDefaultAttr != nil {
				return false
			}
			nDefaultAttr = a
		case *tree.AttributeOnUpdate:
			if hasOnUpdateAttr {
				return false
			}
			nOnUpdate = tree.String(a.Expr, dialect.MYSQL)
			hasOnUpdateAttr = true
		}
	}

	oNullAbility := !oCol.Typ.NotNullable && (oCol.Default == nil || oCol.Default.NullAbility)
	if oNullAbility != nNullAbility {
		return false
	}

	oOnUpdate := ""
	if oCol.OnUpdate != nil {
		oOnUpdate = oCol.OnUpdate.OriginString
	}
	if oOnUpdate != nOnUpdate {
		return false
	}

	oHasDefault := oCol.Default != nil && (oCol.Default.OriginString != "" || oCol.Default.Expr != nil)
	if !oHasDefault {
		return nDefaultAttr == nil
	}
	if nDefaultAttr == nil {
		return false
	}
	return defaultAstExprEquals(ctx, oCol.Default.OriginString, nDefaultAttr.Expr)
}

func formatDefaultAstCanonical(expr tree.Expr) string {
	fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithQuoteIdentifier())
	fmtCtx.PrintExpr(expr, expr, false)
	return fmtCtx.String()
}

func defaultLiteralKind(valType tree.P_TYPE) int {
	switch valType {
	case tree.P_null, tree.P_nulltext:
		return 1
	case tree.P_char, tree.P_ScoreBinary:
		return 2
	case tree.P_bool:
		return 3
	case tree.P_hexnum:
		return 4
	case tree.P_bit:
		return 5
	default:
		return 6
	}
}

func defaultAstLiteralKindsMatch(a, b tree.Expr) bool {
	if a == nil || b == nil {
		return a == b
	}
	switch lhs := a.(type) {
	case *tree.ParenExpr:
		rhs, ok := b.(*tree.ParenExpr)
		return ok && defaultAstLiteralKindsMatch(lhs.Expr, rhs.Expr)
	case *tree.NumVal:
		rhs, ok := b.(*tree.NumVal)
		return ok && defaultLiteralKind(lhs.ValType) == defaultLiteralKind(rhs.ValType)
	case *tree.StrVal:
		_, ok := b.(*tree.StrVal)
		return ok
	case *tree.UnaryExpr:
		rhs, ok := b.(*tree.UnaryExpr)
		return ok && lhs.Op == rhs.Op && defaultAstLiteralKindsMatch(lhs.Expr, rhs.Expr)
	default:
		// If the other side is a literal/paren while lhs is not, fail closed.
		switch b.(type) {
		case *tree.ParenExpr, *tree.NumVal, *tree.StrVal, *tree.UnaryExpr:
			return false
		}
		return true
	}
}

func defaultAstExprEquals(ctx context.Context, oOrigin string, nAstExpr tree.Expr) bool {
	if oOrigin == "" || nAstExpr == nil {
		return false
	}
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "SELECT "+oOrigin, 1)
	if err != nil {
		return false
	}
	defer stmt.Free()
	sel, ok := stmt.(*tree.Select)
	if !ok {
		return false
	}
	sc, ok := sel.Select.(*tree.SelectClause)
	if !ok || len(sc.Exprs) != 1 {
		return false
	}
	oExpr := sc.Exprs[0].Expr
	if !defaultAstLiteralKindsMatch(oExpr, nAstExpr) {
		return false
	}
	return formatDefaultAstCanonical(oExpr) == formatDefaultAstCanonical(nAstExpr)
}

func generatedColReferencesDefaultOf(ctx context.Context, origin string, colName string) bool {
	if origin == "" || !strings.Contains(strings.ToLower(origin), "default") {
		return false
	}
	stmt, expr, ok := parseGeneratedColExprWithDefaultFunc(ctx, origin)
	if !ok {
		return false
	}
	defer stmt.Free()
	return astFindDefaultFunc(expr, colName)
}

func parseGeneratedColExprWithDefaultFunc(ctx context.Context, origin string) (tree.Statement, tree.Expr, bool) {
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "SELECT "+origin, 1)
	if err != nil {
		return nil, nil, false
	}
	sel, ok := stmt.(*tree.Select)
	if !ok {
		stmt.Free()
		return nil, nil, false
	}
	sc, ok := sel.Select.(*tree.SelectClause)
	if !ok || len(sc.Exprs) != 1 {
		stmt.Free()
		return nil, nil, false
	}
	expr := sc.Exprs[0].Expr
	if !astContainsDefaultFunc(expr) {
		stmt.Free()
		return nil, nil, false
	}
	return stmt, expr, true
}

func astContainsDefaultFunc(expr tree.Expr) bool {
	return astFindDefaultFunc(expr, "")
}

func astFindDefaultFunc(expr tree.Expr, targetCol string) bool {
	if expr == nil {
		return false
	}
	switch e := expr.(type) {
	case *tree.DefaultFunc:
		if e.Col == nil {
			return false
		}
		if targetCol == "" {
			return true
		}
		return strings.EqualFold(e.Col.ColName(), targetCol)
	case *tree.ParenExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.BinaryExpr:
		return astFindDefaultFunc(e.Left, targetCol) || astFindDefaultFunc(e.Right, targetCol)
	case *tree.UnaryExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.ComparisonExpr:
		return astFindDefaultFunc(e.Left, targetCol) || astFindDefaultFunc(e.Right, targetCol) || astFindDefaultFunc(e.Escape, targetCol)
	case *tree.AndExpr:
		return astFindDefaultFunc(e.Left, targetCol) || astFindDefaultFunc(e.Right, targetCol)
	case *tree.OrExpr:
		return astFindDefaultFunc(e.Left, targetCol) || astFindDefaultFunc(e.Right, targetCol)
	case *tree.XorExpr:
		return astFindDefaultFunc(e.Left, targetCol) || astFindDefaultFunc(e.Right, targetCol)
	case *tree.NotExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.IsNullExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.IsNotNullExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.IsUnknownExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.IsNotUnknownExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.IsTrueExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.IsNotTrueExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.IsFalseExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.IsNotFalseExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.RangeCond:
		return astFindDefaultFunc(e.Left, targetCol) || astFindDefaultFunc(e.From, targetCol) || astFindDefaultFunc(e.To, targetCol)
	case *tree.CastExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.BitCastExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.CollateExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.SerialExtractExpr:
		return astFindDefaultFunc(e.SerialExpr, targetCol) || astFindDefaultFunc(e.IndexExpr, targetCol)
	case *tree.IntervalExpr:
		return astFindDefaultFunc(e.Expr, targetCol)
	case *tree.FullTextMatchExpr:
		return astFindDefaultFunc(e.Pattern, targetCol)
	case *tree.ExprList:
		for _, item := range e.Exprs {
			if astFindDefaultFunc(item, targetCol) {
				return true
			}
		}
		return false
	case *tree.FuncExpr:
		for _, arg := range e.Exprs {
			if astFindDefaultFunc(arg, targetCol) {
				return true
			}
		}
		return false
	case *tree.CaseExpr:
		if astFindDefaultFunc(e.Expr, targetCol) || astFindDefaultFunc(e.Else, targetCol) {
			return true
		}
		for _, w := range e.Whens {
			if w != nil && (astFindDefaultFunc(w.Cond, targetCol) || astFindDefaultFunc(w.Val, targetCol)) {
				return true
			}
		}
		return false
	case *tree.Tuple:
		for _, item := range e.Exprs {
			if astFindDefaultFunc(item, targetCol) {
				return true
			}
		}
		return false
	default:
		return false
	}
}
