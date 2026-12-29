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
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"go.uber.org/zap"
)

func skipPkDedup(old, new *TableDef, sourceColumns map[string]selectExpr, preservedGenerated map[string]bool) bool {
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
	oldParts := AlterCopyPrimaryKeyParts(oldPk)
	newParts := AlterCopyPrimaryKeyParts(newPk)
	if len(oldParts) == 0 || !slices.Equal(oldParts, newParts) {
		return false
	}
	return alterCopyKeyPartsValueUnchanged(old, new, newParts, sourceColumns, preservedGenerated)
}

// AlterCopyPrimaryKeyParts returns the logical columns of a real primary key.
func AlterCopyPrimaryKeyParts(pk *PrimaryKeyDef) []string {
	if pk == nil || pk.PkeyColName == "" || catalog.IsFakePkName(pk.PkeyColName) {
		return nil
	}
	if len(pk.Names) > 0 {
		return pk.Names
	}
	if pk.PkeyColName == catalog.CPrimaryKeyColName {
		return nil
	}
	return []string{pk.PkeyColName}
}

func skipUniqueIdxDedup(old, new *TableDef, sourceColumns map[string]selectExpr, preservedGenerated map[string]bool) map[string]bool {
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
				alterCopyKeyPartsValueUnchanged(old, new, idx.Parts, sourceColumns, preservedGenerated) {
				needsUpgrade, err := indexNeedsBinaryPrefixBytesV1Upgrade(old, oldidx)
				if err != nil || needsUpgrade {
					break
				}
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
	preservedGenerated map[string]bool,
) bool {
	for _, part := range parts {
		name := catalog.ResolveAlias(part)
		source, ok := sourceColumns[name]
		// A same-name DROP/ADD creates a new target column, even when its type is
		// identical to the removed column. The copy INSERT then supplies a default
		// (or generated) value instead of reading the old column. Dedup can only be
		// skipped when the planner's source mapping proves this exact target key is
		// copied from the corresponding old key column.
		if !ok || source.sexprType != exprColumnName || !SameColumnName(source.sexprStr, name) {
			return false
		}
		oldCol := FindColumn(old.Cols, name)
		newCol := FindColumn(new.Cols, name)
		if oldCol != nil && newCol != nil && oldCol.GeneratedCol != nil && preservedGenerated[newCol.Name] {
			continue
		}
		if !AlterCopyKeyColumnValueUnchanged(oldCol, newCol, true) {
			return false
		}
	}
	return true
}

// AlterCopyKeyColumnValueUnchanged checks whether COPY can preserve a key value.
// Source identity is checked separately by the owner of the COPY mapping.
func AlterCopyKeyColumnValueUnchanged(oldCol, newCol *ColDef, sameNullability bool) bool {
	if oldCol == nil || newCol == nil {
		return false
	}
	// Unless the caller proved a generated value is preserved, recomputation may
	// change it even when the expression is unchanged. Keep dedup enabled.
	if oldCol.GeneratedCol != nil || newCol.GeneratedCol != nil {
		return false
	}
	return alterCopyTypeValueUnchanged(oldCol, newCol, sameNullability)
}

// alterCopyTypeValueUnchanged compares value semantics, not type provenance.
func alterCopyTypeValueUnchanged(oldCol, newCol *ColDef, sameNullability bool) bool {
	oldTyp, newTyp := &oldCol.Typ, &newCol.Typ
	return oldTyp.Id == newTyp.Id &&
		(!sameNullability || AlterCopyColumnNotNull(oldCol) == AlterCopyColumnNotNull(newCol)) &&
		oldTyp.AutoIncr == newTyp.AutoIncr &&
		oldTyp.Width == newTyp.Width &&
		oldTyp.Scale == newTyp.Scale &&
		sameTypeMemberDomain(oldTyp, newTyp)
}

// AlterCopyColumnNotNull reads the DDL constraint used by COPY INSERT and the
// catalog. A new plan column may not carry the catalog's derived Type.NotNullable.
func AlterCopyColumnNotNull(col *ColDef) bool {
	if col.Default != nil {
		return !col.Default.NullAbility
	}
	return col.NotNull || col.Typ.NotNullable
}

func tableHasAutoIncrementColumn(tableDef *TableDef) bool {
	for _, col := range tableDef.Cols {
		if col.Typ.AutoIncr && !col.Hidden {
			return true
		}
	}
	return false
}

// Validate the requested next value before converting it to the predecessor
// offset. An effective offset computed from stored rows may still equal max.
func validateAlterAutoIncrementValue(ctx context.Context, def *TableDef, value uint64) error {
	for _, col := range incrservice.GetUserAutoColumnFromDef(def) {
		if err := incrservice.ValidateAutoColumnOffset(ctx, types.T(def.Cols[col.ColIndex].Typ.Id), value); err != nil {
			return err
		}
	}
	return nil
}

func autoIncrementValueToOffset(value uint64) uint64 {
	if value > 0 {
		return value - 1
	}
	return 0
}

func alterAutoIncrementAction(value uint64) *plan.AlterTable_Action {
	return &plan.AlterTable_Action{
		Action: &plan.AlterTable_Action_AlterAutoIncrement{
			AlterAutoIncrement: &plan.AlterTableAutoIncrement{NewOffset: autoIncrementValueToOffset(value)},
		},
	}
}

// BuildAlterTableCopy finalizes the COPY projection and index policy. The
// execution owner supplies recompute only after checking stored values under
// the source locks.
func BuildAlterTableCopy(stmt *tree.AlterTable, cctx CompilerContext, recompute map[string]bool) (*Plan, error) {
	ctx := cctx.GetContext()
	// 1. get origin table name and Schema name
	schemaName, tableName := string(stmt.Table.Schema()), string(stmt.Table.Name())
	if schemaName == "" {
		schemaName = cctx.DefaultDatabase()
	}

	var snapshot *Snapshot
	var tableDef *TableDef
	var ref *ObjectRef
	var err error
	if resolver, ok := cctx.(interface {
		ResolveForAlterCopy(string, string) (*ObjectRef, *TableDef, error)
	}); ok {
		ref, tableDef, err = resolver.ResolveForAlterCopy(schemaName, tableName)
	} else {
		ref, tableDef, err = cctx.Resolve(schemaName, tableName, snapshot)
		tableDef = CloneTableDefForPlan(tableDef, true)
	}
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx, schemaName, tableName)
	}
	if tableDef.IsTemporary {
		tableDef = DeepCopyTableDef(tableDef, true)
		tableDef.Name = tableName
		if err := checkTempTableAlter(cctx, stmt, schemaName); err != nil {
			return nil, err
		}
	}

	isClusterTable := util.TableIsClusterTable(tableDef.GetTableType())
	accountId, err := cctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	if isClusterTable && accountId != catalog.System_Account {
		return nil, moerr.NewInternalError(ctx, "only the sys account can alter the cluster table")
	}
	if err := validateAlterTableCopyOptions(cctx, stmt, tableDef, schemaName); err != nil {
		return nil, err
	}
	source := *tableDef
	if err := checkAlterColumnCheckDependencies(cctx, &source, stmt.Options); err != nil {
		return nil, err
	}

	return buildAlterTableCopy(stmt, cctx, ref, &source, schemaName, recompute)
}

// Index keys use the same equivalence as CREATE, ADD and index hints.
// Unicode simple folding also equates distinct legal keys such as s and ſ.
func sameIndexName(a, b string) bool {
	return a == b || sqlcompat.ToLower(a) == sqlcompat.ToLower(b)
}

func resolveIndexName(indexes []*plan.IndexDef, name string) (string, bool) {
	var match string
	var ambiguous bool
	for _, idx := range indexes {
		if idx.IndexName == name {
			return name, true
		}
		if sameIndexName(idx.IndexName, name) {
			// Multiple physical members may share one exact logical name.
			ambiguous = ambiguous || match != "" && match != idx.IndexName
			match = idx.IndexName
		}
	}
	if match == "" || ambiguous {
		return name, false
	}
	return match, true
}

// renameIndex changes a logical group, never its hidden tables. The slice
// belongs to the caller but its elements may still belong to the cached plan.
func renameIndex(ctx context.Context, table string, indexes []*plan.IndexDef, opt *tree.AlterOptionRenameIndex) (*plan.AlterTableName, error) {
	if sameIndexName(opt.OldName, PrimaryKeyName) {
		return nil, moerr.NewErrWrongNameForIndex(ctx, opt.OldName)
	}
	old, ok := resolveIndexName(indexes, opt.OldName)
	if !ok {
		return nil, moerr.NewErrKeyDoesNotExist(ctx, opt.OldName, table)
	}
	name := opt.NewName
	if utf8.RuneCountInString(name) > 64 {
		return nil, moerr.NewTooLongIdentifier(ctx, name)
	}
	if sameIndexName(name, PrimaryKeyName) || name == "" || strings.HasSuffix(name, " ") {
		return nil, moerr.NewErrWrongNameForIndex(ctx, name)
	}
	for _, idx := range indexes {
		if idx.IndexName != old && sameIndexName(idx.IndexName, name) {
			return nil, moerr.NewDuplicateKey(ctx, name)
		}
	}
	applyIndexRename(indexes, old, name)
	return &plan.AlterTableName{OldName: old, NewName: name}, nil
}

func applyIndexRename(indexes []*plan.IndexDef, old, name string) {
	for i, idx := range indexes {
		if idx.IndexName == old && name != old {
			copy := *idx
			copy.IndexName = name
			indexes[i] = &copy
		}
	}
}

// validateAlterTableCopyOptions keeps COPY-only execution from reaching the
// replacement builder with an option it cannot apply. New indexes and
// foreign keys bind against the final replacement schema.
func validateAlterTableCopyOptions(
	cctx CompilerContext,
	stmt *tree.AlterTable,
	tableDef *TableDef,
	schemaName string,
) error {
	ctx := cctx.GetContext()
	currentName := tableDef.Name
	for i, spec := range stmt.Options {
		supported := true
		switch option := spec.(type) {
		case *tree.AlterOptionAlgorithm, *tree.AlterOptionLock,
			*tree.AlterOptionRenameIndex,
			*tree.AlterOptionAlterCheck,
			*tree.AlterAddCol,
			*tree.AlterTableModifyColumnClause,
			*tree.AlterTableChangeColumnClause,
			*tree.AlterTableRenameColumnClause,
			*tree.AlterTableAlterColumnClause,
			*tree.AlterTableOrderByColumnClause,
			*tree.TableOptionComment,
			*tree.TableOptionAutoIncrement:
			// handled by buildAlterTableCopy
		case *tree.AlterOptionTableName:
			newName := string(option.Name.ToTableName().ObjectName)
			if newName != currentName {
				_, existing, err := cctx.Resolve(schemaName, newName, nil)
				if err != nil {
					return err
				}
				if existing != nil && (!tableDef.IsTemporary || existing.IsTemporary) {
					return moerr.NewTableAlreadyExists(ctx, newName)
				}
			}
			currentName = newName
		case *tree.AlterOptionAdd:
			switch option.Def.(type) {
			case *tree.PrimaryKeyIndex, *tree.Index, *tree.UniqueIndex, *tree.FullTextIndex, *tree.ForeignKey:
			default:
				supported = false
			}
		case *tree.AlterOptionDrop:
			supported = option.Typ == tree.AlterTableDropColumn ||
				option.Typ == tree.AlterTableDropPrimaryKey ||
				((option.Typ == tree.AlterTableDropIndex || option.Typ == tree.AlterTableDropKey) &&
					dropsLowerIndex(tableDef, stmt.Options[:i], string(option.Name)))
		default:
			supported = false
		}
		if !supported {
			return moerr.NewInvalidInputf(ctx,
				"unsupported alter option in copy mode: %s", formatTreeNode(spec))
		}
	}
	return nil
}

func setAlterCopyTableProperty(tableDef *TableDef, key, value string) {
	for _, def := range tableDef.Defs {
		properties := def.GetProperties()
		if properties == nil {
			continue
		}
		for _, property := range properties.Properties {
			if property.Key == key {
				property.Value = value
				return
			}
		}
	}
	tableDef.Defs = append(tableDef.Defs, &plan.TableDef_DefType{
		Def: &plan.TableDef_DefType_Properties{
			Properties: &plan.PropertiesDef{
				Properties: []*plan.Property{{Key: key, Value: value}},
			},
		},
	})
}

// alterIndexNames is the current logical index namespace, including pending
// claims whose key parts cannot yet be bound to the COPY table.
func alterIndexNames(indexes, pendingIndexes []*plan.IndexDef) map[string]bool {
	names := make(map[string]bool, len(indexes)+len(pendingIndexes))
	for _, idx := range indexes {
		names[sqlcompat.ToLower(idx.IndexName)] = true
	}
	for _, idx := range pendingIndexes {
		names[sqlcompat.ToLower(idx.IndexName)] = true
	}
	return names
}

func buildAlterTableCopy(stmt *tree.AlterTable, cctx CompilerContext, ref *ObjectRef, tableDef *TableDef, schemaName string, recompute map[string]bool) (*Plan, error) {
	ctx := cctx.GetContext()
	tableDef, err := tableDefForSchemaReplay(cctx, tableDef)
	if err != nil {
		return nil, err
	}

	// 2. split alter_option list
	copyTableDef, err := buildCopyTableDef(ctx, tableDef)
	if err != nil {
		return nil, err
	}
	alterTableCtx := initAlterTableContext(tableDef, copyTableDef, schemaName)
	alterTableCtx.recomputeGenerated = recompute

	validAlterSpecs := stmt.Options

	// 4. traverse and handle alter options
	alterTablePlan := &plan.AlterTable{
		Database:       schemaName,
		TableDef:       tableDef,
		CopyTableDef:   copyTableDef,
		IsClusterTable: util.TableIsClusterTable(tableDef.GetTableType()),
		AlgorithmType:  plan.AlterTable_COPY,
		Actions:        make([]*plan.AlterTable_Action, 0, len(validAlterSpecs)),
	}

	const unsupportedErrorFmt = "unsupported alter option in copy mode: %s"
	var autoIncrement *tree.TableOptionAutoIncrement
	var pendingPrimaryKey *pendingCopyPrimaryKey
	var pendingIndexes []tree.TableDef
	// Pending indexes own their names immediately, but their key parts are
	// bound only after all column mutations. Keep them outside CopyTableDef
	// until then so column-alter code sees only materialized definitions.
	var pendingIndexNames []*plan.IndexDef
	var pendingForeignKeys []*tree.ForeignKey
	columnCollations, tableDefault := declaredColumnCollations(ctx, tableDef)
	if columnCollations == nil {
		columnCollations = make(map[string]string)
	}

	for _, spec := range validAlterSpecs {
		switch option := spec.(type) {
		case *tree.AlterOptionAdd:
			switch optionAdd := option.Def.(type) {
			case *tree.PrimaryKeyIndex:
				if pendingPrimaryKey != nil {
					return nil, moerr.NewErrMultiplePriKey(ctx)
				}
				pendingPrimaryKey, err = preparePendingCopyPrimaryKey(cctx, copyTableDef, optionAdd)
				if err == nil && pendingPrimaryKey == nil {
					err = AddPrimaryKey(cctx, alterTablePlan, optionAdd, alterTableCtx)
				}
			case *tree.Index, *tree.UniqueIndex, *tree.FullTextIndex:
				names := alterIndexNames(copyTableDef.Indexes, pendingIndexNames)
				name, err := reserveAlterCopyIndexName(ctx, names, optionAdd)
				if err != nil {
					return nil, err
				}
				pendingIndexes = append(pendingIndexes, optionAdd)
				pendingIndexNames = append(pendingIndexNames, &plan.IndexDef{IndexName: name})
			case *tree.ForeignKey:
				pendingForeignKeys = append(pendingForeignKeys, optionAdd)
			default:
				// column adding is handled in *tree.AlterAddCol
				// Unsupported constraints still require INPLACE.
				return nil, moerr.NewInvalidInputf(ctx,
					unsupportedErrorFmt, formatTreeNode(option))
			}
		case *tree.AlterOptionDrop:
			switch option.Typ {
			case tree.AlterTableDropColumn:
				err = DropColumn(cctx, alterTablePlan, string(option.Name), alterTableCtx)
				delete(columnCollations, sqlcompat.ToLower(string(option.Name)))
			case tree.AlterTableDropIndex, tree.AlterTableDropKey:
				if !dropLowerIndexFromTableDef(copyTableDef, string(option.Name)) {
					return nil, moerr.NewInvalidInputf(ctx, unsupportedErrorFmt, formatTreeNode(option))
				}
			case tree.AlterTableDropPrimaryKey:
				// An explicit key transition ends the pending key's lifetime.
				if pendingPrimaryKey != nil {
					if err = pendingPrimaryKey.bind(cctx, alterTablePlan); err != nil {
						return nil, err
					}
					pendingPrimaryKey = nil
				}
				err = DropPrimaryKey(cctx, alterTablePlan, alterTableCtx)
			default:
				// various indexes\fks dropping are handled in inplace mode.
				return nil, moerr.NewInvalidInputf(ctx,
					unsupportedErrorFmt, formatTreeNode(option))
			}
		case *tree.AlterOptionRenameIndex:
			// Resolve both existing and newly claimed names in clause order.
			// renameIndex copies the renamed group, so copy the results back
			// to their respective slices without publishing pending definitions.
			indexes := append(slices.Clone(copyTableDef.Indexes), pendingIndexNames...)
			_, err = renameIndex(ctx, tableDef.Name, indexes, option)
			if err == nil {
				copy(copyTableDef.Indexes, indexes)
				copy(pendingIndexNames, indexes[len(copyTableDef.Indexes):])
			}
		case *tree.AlterOptionAlterCheck:
			// COPY re-inserts all rows under the DDL lock. A newly enforced
			// predicate must pass before the replacement can be published.
			err = alterCheckEnforcement(ctx, copyTableDef, option)
		case *tree.AlterOptionTableName:
			newName := string(option.Name.ToTableName().ObjectName)
			if newName != tableDef.Name {
				alterTablePlan.Actions = append(alterTablePlan.Actions, &plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AlterName{
						AlterName: &plan.AlterTableName{
							OldName: tableDef.Name,
							NewName: newName,
						},
					},
				})
			}
		case *tree.TableOptionComment:
			if err = validateTableComment(ctx, tableDef.Name, option.Comment); err != nil {
				return nil, err
			}
			setAlterCopyTableProperty(copyTableDef, catalog.SystemRelAttr_Comment, option.Comment)
		case *tree.TableOptionAutoIncrement:
			autoIncrement = option
		case *tree.AlterAddCol:
			err = AddColumn(cctx, alterTablePlan, option, alterTableCtx, pendingIndexNames...)
			columnCollations[option.Column.Name.ColName()] = columnCollationAttribute(option.Column.Attributes)
			if err == nil {
				alterTableCtx.recordGeneratedRedefinition(copyTableDef, option.Column)
			}
		case *tree.AlterTableModifyColumnClause:
			err = ModifyColumn(cctx, alterTablePlan, option, pendingIndexNames...)
			columnCollations[option.NewColumn.Name.ColName()] = columnCollationAttribute(option.NewColumn.Attributes)
			if err == nil {
				alterTableCtx.recordGeneratedRedefinition(copyTableDef, option.NewColumn)
			}
		case *tree.AlterTableChangeColumnClause:
			err = ChangeColumn(cctx, alterTablePlan, option, alterTableCtx, pendingIndexNames...)
			delete(columnCollations, option.OldColumnName.ColName())
			columnCollations[option.NewColumn.Name.ColName()] = columnCollationAttribute(option.NewColumn.Attributes)
			if err == nil {
				alterTableCtx.recordGeneratedRedefinition(copyTableDef, option.NewColumn)
			}
		case *tree.AlterTableRenameColumnClause:
			err = RenameColumn(cctx, alterTablePlan, option, alterTableCtx)
			oldName, newName := option.OldColumnName.ColName(), option.NewColumnName.ColName()
			name := columnCollations[oldName]
			delete(columnCollations, oldName)
			columnCollations[newName] = name
		case *tree.AlterTableAlterColumnClause:
			// Changing a default does not change values already stored in the table.
			err = alterColumnWithPendingKey(cctx, alterTablePlan, option, pendingPrimaryKey.boundPart(option.ColumnName.ColName()) != nil)
		case *tree.AlterTableOrderByColumnClause:
			err = OrderByColumn(cctx, alterTablePlan, option, alterTableCtx)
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
	}
	if pendingPrimaryKey != nil {
		if err = pendingPrimaryKey.bind(cctx, alterTablePlan); err != nil {
			return nil, err
		}
	}
	if autoIncrement != nil && tableHasAutoIncrementColumn(copyTableDef) {
		if err := validateAlterAutoIncrementValue(ctx, copyTableDef, autoIncrement.Value); err != nil {
			return nil, err
		}
		copyTableDef.AutoIncrOffset = autoIncrementValueToOffset(autoIncrement.Value)
		alterTablePlan.Actions = append(alterTablePlan.Actions, alterAutoIncrementAction(autoIncrement.Value))
	}

	// COPY must seed the replacement before INSERT ... SELECT backfills any
	// newly added AUTO_INCREMENT column. The typed action still reconciles the
	// durable predecessor after the copy, while this option controls generation
	// during the copy itself. Emit it structurally in table_option_list_opt
	// before PARTITION BY / CLUSTER BY so comments and Unicode identifiers can
	// never corrupt the rendered DDL.
	var copyAutoIncrement uint64
	if autoIncrement != nil && tableHasAutoIncrementColumn(copyTableDef) &&
		autoIncrementValueToOffset(autoIncrement.Value) < math.MaxUint64 {
		copyAutoIncrement = autoIncrementValueToOffset(autoIncrement.Value) + 1
	}

	// Each partition replays this CREATE before the parent is published.
	// Carry catalog visibility through surviving backing tables only.
	var invisible []string
	if tableDef.Partition != nil {
		names, err := invisibleIndexesForReplay(cctx, ref, tableDef, nil)
		if err != nil {
			return nil, err
		}
		hidden := make(map[string]bool)
		for _, idx := range tableDef.Indexes {
			if idx.IndexTableName != "" && slices.Contains(names, idx.IndexName) {
				hidden[idx.IndexTableName] = true
			}
		}
		for _, idx := range copyTableDef.Indexes {
			if hidden[idx.IndexTableName] {
				invisible = append(invisible, idx.IndexName)
			}
		}
	}

	// Bind new indexes and foreign keys only after the final column definitions
	// have been resolved. Self-references can use a UNIQUE key added in either
	// clause order.
	indexNames := alterIndexNames(copyTableDef.Indexes, nil)
	for i, definition := range pendingIndexes {
		name := pendingIndexNames[i].IndexName
		if err := checkDuplicateConstraint(indexNames, name, false, ctx); err != nil {
			return nil, err
		}
		addIndex, err := buildAlterCopyAddIndex(cctx, copyTableDef, name, schemaName, tableDef.Name, columnCollations, definition)
		if err != nil {
			return nil, err
		}
		for _, idx := range addIndex.IndexInfo.TableDef.Indexes {
			if !idx.Visible && !slices.Contains(invisible, idx.IndexName) {
				invisible = append(invisible, idx.IndexName)
			}
		}
		copyTableDef.Indexes = append(copyTableDef.Indexes, addIndex.IndexInfo.TableDef.Indexes...)
		alterTablePlan.Actions = append(alterTablePlan.Actions, &plan.AlterTable_Action{Action: &plan.AlterTable_Action_AddIndex{AddIndex: addIndex}})
	}
	// CHANGE has renamed index parts by now. Resolve retained weight markers
	// and inline UNIQUE declarations against the final column identity before
	// binding fresh expressions or deciding whether a key can be cloned.
	encoding := uniqueIndexEncoding{
		columnCollations: columnCollations,
		rawUnique:        AlterCopyRawUniqueIndexes(ctx, tableDef, copyTableDef),
	}
	for _, idx := range copyTableDef.Indexes {
		if !idx.Unique || len(idx.Parts) != 1 {
			continue
		}
		if col := FindColumn(copyTableDef.Cols, idx.Parts[0]); col != nil {
			if version, changed := textWeightChange(idx, col.Typ, columnCollations[col.Name]); changed {
				if err := setTextWeightVersion(idx, version); err != nil {
					return nil, err
				}
				continue
			}
			if _, err := encoding.markTextWeightIndex(idx, col.Typ); err != nil {
				return nil, err
			}
		}
	}
	alterTableCtx.columnCollations = columnCollations
	if err := remapAlterCopySchemaExpressions(cctx, tableDef, copyTableDef, alterTableCtx); err != nil {
		return nil, err
	}
	if err = addAlterCopyForeignKeys(cctx, alterTablePlan, alterTableCtx, pendingForeignKeys); err != nil {
		return nil, err
	}

	// COPY executes this SQL with the ordinary-mode internal parser, regardless
	// of the initiating session's SQL mode.
	createTmpDdl, createTmpStmt, err := constructCreateTableSQLWithAutoIncrement(
		cctx, copyTableDef, nil, true, nil, true, false, "", columnCollations, &tableDefault, false, true, true, copyAutoIncrement, invisible...,
	)
	if createTmpStmt != nil {
		defer createTmpStmt.Free()
	}
	if err != nil {
		return nil, err
	}
	alterTablePlan.CreateTmpTableSql = createTmpDdl

	preservedGenerated := alterCopyPreservedGeneratedColumns(tableDef, copyTableDef, alterTableCtx)
	if err = checkAlterCopyReferencedColumns(cctx, tableDef, copyTableDef, alterTableCtx, preservedGenerated); err != nil {
		return nil, err
	}
	// Prove cloning from the final schema and actual source projection,
	// after every clause.
	locatorUnchanged := alterCopyPrimaryKeyUnchanged(tableDef, copyTableDef, alterTableCtx, preservedGenerated)
	copyFakePKCol := catalog.IsFakePkName(tableDef.Pkey.PkeyColName) && locatorUnchanged
	cloneIndexes, err := alterCopyCloneIndexes(tableDef, copyTableDef, alterTableCtx, preservedGenerated, locatorUnchanged)
	if err != nil {
		return nil, err
	}

	opt := &plan.AlterCopyOpt{
		SkipPkDedup:        skipPkDedup(tableDef, copyTableDef, alterTableCtx.alterColMap, preservedGenerated),
		TargetTableName:    copyTableDef.Name,
		SkipUniqueIdxDedup: skipUniqueIdxDedup(tableDef, copyTableDef, alterTableCtx.alterColMap, preservedGenerated),
	}

	opt.SkipIndexesCopy = cloneIndexes

	alterTablePlan.Options = opt
	logutil.Info("alter copy option",
		zap.Any("originPk", tableDef.Pkey),
		zap.Any("copyPk", copyTableDef.Pkey),
		zap.Bool("locatorUnchanged", locatorUnchanged),
		zap.Any("option", opt))

	alterTablePlan.InsertTmpDataSql = buildAlterInsertDataSQL(alterTableCtx, copyTableDef, copyFakePKCol, preservedGenerated)

	alterTablePlan.ChangeTblColIdMap = alterTableCtx.changColDefMap
	alterTablePlan.UpdateFkSqls = append(alterTablePlan.UpdateFkSqls, alterTableCtx.UpdateSqls...)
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

func addAlterCopyForeignKeys(
	cctx CompilerContext,
	alterTablePlan *plan.AlterTable,
	alterTableCtx *AlterTableContext,
	foreignKeys []*tree.ForeignKey,
) error {
	if len(foreignKeys) == 0 {
		return nil
	}
	ctx := cctx.GetContext()
	if alterTablePlan.CopyTableDef.GetIsTemporary() {
		return moerr.NewNotSupported(ctx, "add foreign key for temporary table")
	}
	if IsFkBannedDatabase(alterTablePlan.Database) {
		return moerr.NewInvalidInputf(ctx, "cannot add foreign key in %s", alterTablePlan.Database)
	}

	// Bind against a planner-owned view of the final schema. Keep the original
	// relation name so self references are recognized even though the physical
	// COPY target has a generated temporary name.
	// The column-alter machinery uses one unknown-ID sentinel for newly
	// added columns. Give them distinct statement-local IDs for FK DDL
	// rendering after every column mutation has finished.
	used := make(map[uint64]bool, len(alterTablePlan.CopyTableDef.Cols))
	for _, col := range alterTablePlan.CopyTableDef.Cols {
		used[col.ColId] = true
	}
	candidate := UnKnownColId - 1
	for _, col := range alterTablePlan.CopyTableDef.Cols {
		if col.ColId != UnKnownColId {
			continue
		}
		for used[candidate] {
			candidate--
		}
		col.ColId = candidate
		used[candidate] = true
		candidate--
	}
	finalTableDef := DeepCopyTableDef(alterTablePlan.CopyTableDef, true)
	finalTableDef.Name = alterTablePlan.TableDef.Name
	finalTableDef.DbName = alterTablePlan.Database

	foreignKeyNames := make(map[string]struct{}, len(finalTableDef.Fkeys)+len(foreignKeys))
	for _, foreignKey := range finalTableDef.Fkeys {
		if foreignKey != nil && foreignKey.Name != "" {
			foreignKeyNames[sqlcompat.ToLower(foreignKey.Name)] = struct{}{}
		}
	}

	finalName := alterTablePlan.TableDef.Name
	for _, action := range alterTablePlan.Actions {
		if rename := action.GetAlterName(); rename != nil {
			finalName = rename.NewName
		}
	}
	for _, foreignKey := range foreignKeys {
		if foreignKey.Refer == nil || len(foreignKey.KeyParts) == 0 || len(foreignKey.KeyParts) != len(foreignKey.Refer.KeyParts) {
			return moerr.NewInvalidInput(ctx, "foreign key column count does not match reference")
		}
		if err := checkIndexKeypartSupportability(ctx, foreignKey.KeyParts); err != nil {
			return err
		}
		if err := checkIndexKeypartSupportability(ctx, foreignKey.Refer.KeyParts); err != nil {
			return err
		}
		if err := adjustConstraintName(ctx, foreignKey); err != nil {
			return err
		}
		nameKey := sqlcompat.ToLower(foreignKey.ConstraintSymbol)
		if _, exists := foreignKeyNames[nameKey]; exists {
			return moerr.NewErrDuplicateKeyName(ctx, foreignKey.ConstraintSymbol)
		}

		// The temporary CREATE executes in the altered table's database.
		// Bind unqualified REFERENCES names in that same database, without
		// changing the parsed reference or the session's default database.
		fkData, err := getForeignKeyDataWithReferenceDatabase(
			cctx, alterTablePlan.Database, finalTableDef, foreignKey, alterTablePlan.Database,
		)
		if err != nil {
			return err
		}
		if fkData.IsSelfRefer {
			if err = checkFkColsAreValid(cctx, fkData, finalTableDef); err != nil {
				return err
			}
		}
		// Match the existing ALTER ADD FOREIGN KEY contract: unlike CREATE TABLE,
		// ALTER does not retain an unresolved parent under foreign_key_checks=0.
		if fkData.ForwardRefer {
			return moerr.NewNoSuchTable(
				ctx, fkData.ParentDbName, fkData.ParentTableName,
			)
		}

		foreignKeyNames[nameKey] = struct{}{}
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

		if fkData.IsSelfRefer {
			detectSQLs, err := genSqlsForCheckFKSelfRefer(
				ctx,
				alterTablePlan.Database,
				finalName,
				finalTableDef.Cols,
				[]*plan.ForeignKeyDef{fkData.Def},
			)
			if err != nil {
				return err
			}
			alterTablePlan.DetectSqls = append(alterTablePlan.DetectSqls, detectSQLs...)
			continue
		}

		_, parentTableDef, err := cctx.Resolve(
			fkData.ParentDbName, fkData.ParentTableName, nil,
		)
		if err != nil {
			return err
		}
		if parentTableDef == nil {
			return moerr.NewNoSuchTable(
				ctx, fkData.ParentDbName, fkData.ParentTableName,
			)
		}
		detectSQL, err := genSqlForCheckFKConstraints(
			ctx,
			fkData.Def,
			alterTablePlan.Database,
			finalName,
			finalTableDef.Cols,
			fkData.ParentDbName,
			fkData.ParentTableName,
			parentTableDef.Cols,
		)
		if err != nil {
			return err
		}
		alterTablePlan.DetectSqls = append(alterTablePlan.DetectSqls, detectSQL)
	}
	return nil
}

// reserveAlterCopyIndexName applies the ordinary index namespace rules at the
// ADD clause, using a value copy when generating an anonymous name. Planning
// the same AST again after a transaction conflict must see its original name.
func reserveAlterCopyIndexName(ctx context.Context, names map[string]bool, definition tree.TableDef) (string, error) {
	var name string
	var keyParts []*tree.KeyPart
	switch index := definition.(type) {
	case *tree.Index:
		name, keyParts = index.Name, index.KeyParts
	case *tree.UniqueIndex:
		name, keyParts = index.GetIndexName(), index.KeyParts
	case *tree.FullTextIndex:
		name, keyParts = index.Name, index.KeyParts
	default:
		return "", moerr.NewInternalErrorf(ctx, "invalid COPY ALTER index definition: %s", formatTreeNode(definition))
	}
	if err := checkIndexKeypartSupportability(ctx, keyParts); err != nil {
		return "", err
	}
	if sameIndexName(name, PrimaryKeyName) {
		return "", moerr.NewErrWrongNameForIndex(ctx, name)
	}
	if err := checkDuplicateConstraint(names, name, false, ctx); err != nil {
		return "", err
	}
	if name != "" {
		return name, nil
	}
	switch index := definition.(type) {
	case *tree.Index:
		spec := *index
		setEmptyIndexName(names, &spec)
		name = spec.Name
	case *tree.UniqueIndex:
		spec := *index
		setEmptyUniqueIndexName(names, &spec)
		name = spec.Name
	case *tree.FullTextIndex:
		spec := *index
		setEmptyFullTextIndexName(names, &spec)
		name = spec.Name
	}
	return name, nil
}

// buildAlterCopyAddIndex applies the same index-definition builders used by
// CREATE/INPLACE ALTER to the final COPY schema. The replacement table is
// created with these definitions before data is inserted, so regular and
// UNIQUE hidden tables are populated atomically by that INSERT; plugin indexes
// are populated exactly once by the post-copy rebuild.
func buildAlterCopyAddIndex(
	ctx CompilerContext,
	copyTableDef *TableDef,
	indexName string,
	databaseName string,
	tableName string,
	columnCollations map[string]string,
	definition tree.TableDef,
) (*plan.AlterTableAddIndex, error) {
	if err := checkCreateIndexTableType(ctx.GetContext(), copyTableDef); err != nil {
		return nil, err
	}

	colMap := make(map[string]*ColDef, len(copyTableDef.Cols)+1)
	for _, col := range copyTableDef.Cols {
		colMap[col.Name] = col
	}
	if copyTableDef.Pkey != nil && copyTableDef.Pkey.CompPkeyCol != nil {
		colMap[copyTableDef.Pkey.CompPkeyCol.Name] = copyTableDef.Pkey.CompPkeyCol
	}

	primaryKeyName := getTablePriKeyName(copyTableDef.Pkey)
	if primaryKeyName == "" && copyTableDef.TableType != catalog.SystemExternalRel {
		// CREATE replay supplies the hidden locator after DROP PRIMARY KEY
		// or DROP COLUMN eliminates the explicit key. Index binding needs
		// its type now, but the replacement schema and INSERT must wait for
		// CREATE to generate the locator.
		primaryKeyName = catalog.FakePrimaryKeyColName
		colMap[primaryKeyName] = &ColDef{
			Name: primaryKeyName, Hidden: true, Primary: true, NotNull: true,
			Typ:     Type{Id: int32(types.T_uint64), AutoIncr: true},
			Default: &plan.Default{NullAbility: false},
		}
	}
	indexInfo := &plan.CreateTable{TableDef: &TableDef{}}

	switch index := definition.(type) {
	case *tree.UniqueIndex:
		spec := *index
		spec.Name = indexName
		if err := buildUniqueIndexTable(
			indexInfo, []*tree.UniqueIndex{&spec}, colMap, primaryKeyName, uniqueIndexEncoding{columnCollations: columnCollations}, ctx,
		); err != nil {
			return nil, err
		}
	case *tree.FullTextIndex:
		spec := *index
		spec.Name = indexName
		if err := buildFullTextIndexTable(
			indexInfo, []*tree.FullTextIndex{&spec}, colMap,
			copyTableDef.Indexes, primaryKeyName, ctx,
		); err != nil {
			return nil, err
		}
	case *tree.Index:
		spec := *index
		spec.Name = indexName
		if err := buildSecondaryIndexDef(
			indexInfo, []*tree.Index{&spec}, colMap,
			copyTableDef.Indexes, primaryKeyName, nil, ctx,
		); err != nil {
			return nil, err
		}
	default:
		return nil, moerr.NewInternalErrorf(ctx.GetContext(), "invalid COPY ALTER index definition: %s", formatTreeNode(definition))
	}

	return &plan.AlterTableAddIndex{
		DbName:                databaseName,
		TableName:             tableName,
		OriginTablePrimaryKey: primaryKeyName,
		IndexInfo:             indexInfo,
		IndexTableExist:       true,
	}, nil
}

var ID atomic.Int64

func buildAlterInsertDataSQL(
	alterCtx *AlterTableContext,
	target *TableDef,
	copyFakePK bool,
	preservedGenerated map[string]bool,
) string {
	var columns, expressions bytes.Buffer
	project := func(name, expr string) {
		if columns.Len() > 0 {
			columns.WriteString(", ")
			expressions.WriteString(", ")
		}
		columns.WriteString(sqlquote.Ident(name))
		expressions.WriteString(expr)
	}
	for _, col := range target.Cols {
		src, ok := alterCtx.alterColMap[col.Name]
		if !ok || (col.GeneratedCol != nil && !preservedGenerated[col.Name]) {
			continue
		}
		expr := src.sexprStr
		if src.sexprType == exprColumnName {
			expr = sqlquote.Ident(expr)
		} else if col.Typ.AutoIncr {
			// Allocate new values while preserving existing values, including zero.
			expr = "NULL"
		}
		project(col.Name, expr)
	}

	if copyFakePK {
		// Cloned index entries still address the original hidden keys, including gaps.
		project(catalog.FakePrimaryKeyColName, sqlquote.Ident(catalog.FakePrimaryKeyColName))
	}
	if columns.Len() == 0 {
		// INSERT SELECT still needs one input per source row when every copied
		// column is recomputed. Use an independently produced target value.
		for _, col := range target.Cols {
			if col.Hidden && !catalog.IsFakePkName(col.Name) {
				continue
			}
			expr := col.Default.GetOriginString()
			if gen := col.GeneratedCol; gen != nil {
				if exprHasColRef(gen.Expr) {
					continue
				}
				expr = gen.OriginString
			}
			if expr == "" {
				expr = "NULL"
			}
			project(col.Name, expr)
			break
		}
	}
	return fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM %s",
		sqlquote.QualifiedIdent(alterCtx.schemaName, alterCtx.copyTableName), columns.Bytes(),
		expressions.Bytes(), sqlquote.QualifiedIdent(alterCtx.schemaName, alterCtx.originTableName))
}

const UnKnownColId uint64 = math.MaxUint64

type AlterTableContext struct {
	recomputeGenerated map[string]bool
	// key   --> Copy table column name, letter case: lower
	// value --> Original table column name
	alterColMap     map[string]selectExpr
	schemaName      string
	originTableName string
	copyTableName   string
	// key oldColId -> new ColDef
	changColDefMap    map[uint64]*ColDef
	modifiedGenerated map[uint64]bool
	// Statement-local identities distinguish pending definitions on columns that
	// do not have a catalog ID yet. Only the name lookup moves during RENAME.
	generatedIdentity map[string]int
	nextGeneratedID   int
	pendingGenerated  map[int]tree.Expr
	columnCollations  map[string]string
	UpdateSqls        []string
}

// Resolve original references by catalog ID before rendering the replacement
// CREATE. Alter clauses can move an input or reuse the name of a dropped one.
func remapAlterCopySchemaExpressions(cctx CompilerContext, source, target *TableDef, alterCtx *AlterTableContext) error {
	ctx := cctx.GetContext()
	positions := make(map[uint64]int32, len(target.Cols))
	for i, col := range target.Cols {
		if !col.Hidden && col.ColId != UnKnownColId {
			positions[col.ColId] = int32(i)
		}
	}
	remap := func(bound *Expr, kind, name string) ([]bool, error) {
		changed := make([]bool, len(target.Cols))
		err := visitPlanExprTree(bound, func(expr *Expr) error {
			ref := expr.GetCol()
			if ref == nil {
				return nil
			}
			if ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(source.Cols) {
				return moerr.NewInvalidInputf(ctx, "%s '%s' references an invalid column", kind, name)
			}
			old := source.Cols[ref.ColPos]
			pos, ok := positions[old.ColId]
			if !ok || target.Cols[pos].Name != old.Name {
				return moerr.NewInvalidInputf(ctx, "Cannot rename or drop column '%s': %s '%s' depends on it",
					old.GetOriginCaseName(), kind, name)
			}
			ref.ColPos = pos
			typ := target.Cols[pos].Typ
			changed[pos] = !sameReplayColumnType(old.Typ, typ)
			return nil
		})
		return changed, err
	}
	for _, check := range target.Checks {
		changed, err := remap(check.Check, "CHECK constraint", check.Name)
		if err != nil {
			return err
		}
		if slices.Contains(changed, true) {
			rebound, err := bindCheckExpr(schemaExprRebindContext(ctx, check.Check), target, check.OriginSql, -1)
			if err != nil {
				return err
			}
			check.Check, err = preserveRetypedCheck(ctx, check.Check, rebound, changed, check.Name)
			if err != nil {
				return err
			}
		}
	}
	for _, old := range source.Cols {
		pos, ok := positions[old.ColId]
		if !ok || old.GeneratedCol == nil || alterCtx.modifiedGenerated[old.ColId] {
			continue
		}
		col := target.Cols[pos]
		if col.GeneratedCol == nil {
			continue
		}
		bound := DeepCopyExpr(old.GeneratedCol.Expr)
		changed, err := remap(bound, "generated column", col.GetOriginCaseName())
		if err != nil {
			return err
		}
		if slices.Contains(changed, true) {
			bound, err = retypeAlterCopyGeneratedColumn(ctx, old, col, source.Cols, target.Cols, bound, changed)
			if err != nil {
				return err
			}
		}
		col.GeneratedCol.Expr = bound
	}
	// Bind every explicit definition against the completed column layout.
	for _, col := range target.Cols {
		ast := alterCtx.pendingGenerated[alterCtx.generatedIdentity[col.Name]]
		if ast != nil {
			inputs, bindCtx := freshSchemaColumns(ctx, target, target.Cols, alterCtx.columnCollations)
			bound, err := bindGeneratedExpr(ast, col.Typ, inputs, bindCtx)
			if err != nil {
				return err
			}
			col.GeneratedCol.Expr = bound
		}
	}
	// The completed graph includes freshly bound columns and forward references
	// to base columns. A generated dependency must precede its dependent.
	generated := make([]bool, len(target.Cols))
	for i, col := range target.Cols {
		generated[i] = col.GeneratedCol != nil
	}
	for i, col := range target.Cols {
		if gen := col.GeneratedCol; gen != nil {
			if gen.Expr == nil {
				return moerr.NewInvalidInputf(ctx, "generated column '%s' lacks a bound expression", col.GetOriginCaseName())
			}
			if err := checkGeneratedColCycle(ctx, target, col.Name, gen.Expr); err != nil {
				return err
			}
			if err := validateNoForwardGenRef(ctx, gen.Expr, i, target.Cols, generated); err != nil {
				return err
			}
			if err := checkGeneratedExprReferences(ctx, gen.Expr, col.GetOriginCaseName(), target.Cols, make(map[int32]bool)); err != nil {
				return err
			}
		}
	}
	return nil
}

func retypeAlterCopyGeneratedColumn(
	ctx context.Context, source, target *ColDef, oldCols, newCols []*ColDef, bound *Expr, changed []bool,
) (*Expr, error) {
	bindCtx := schemaExprRebindContext(ctx, source.GeneratedCol.Expr)
	origin, verified := resolveGeneratedColumnOrigin(bindCtx, source, oldCols, true)
	rebound, err := bindGeneratedColumnOrigin(bindCtx, origin, target, newCols, source.GeneratedCol.IsStored)
	if err == nil {
		name := target.GetOriginCaseName()
		switch {
		case verified && bindCtx.Value(legacyStrToDateBindingKey{}) == nil && bindCtx.Value(legacyPeriodBindingKey{}) == nil:
			// The origin reproduces the entire source binding. The new type
			// may select a different lowering, such as expanding BETWEEN.
			target.GeneratedCol.OriginString = rebound.OriginString
			return rebound.Expr, nil
		case !slices.Equal(schemaExprColumnOccurrences(bound), schemaExprColumnOccurrences(rebound.Expr)):
			err = moerr.NewInvalidInputf(ctx, "generated column '%s' changed column dependencies", name)
		default:
			// A released temporal binding can differ from today's binder.
			// Retain unchanged subtrees and prove each changed path.
			if preserved, ok := preserveRetypedSchemaSubtree(bound, rebound.Expr, changed); ok {
				return preserved, nil
			}
			err = moerr.NewInvalidInputf(ctx, "cannot preserve binding of generated column '%s' after changing a column type", name)
		}
	}
	return nil, moerr.NewNotSupportedf(ctx,
		"cannot rebind generated column '%s' after a dependency type change (%v); redefine it with MODIFY COLUMN",
		target.GetOriginCaseName(), err)
}

func (ctx *AlterTableContext) recordGeneratedRedefinition(table *TableDef, spec *tree.ColumnTableDef) {
	col := FindColumn(table.Cols, spec.Name.ColName())
	if col.GetGeneratedCol() == nil {
		ctx.forgetPendingGenerated(spec.Name.ColName())
		return
	}
	for _, attr := range spec.Attributes {
		if gen, ok := attr.(*tree.AttributeGeneratedAlways); ok {
			if ctx.pendingGenerated == nil {
				ctx.generatedIdentity = make(map[string]int)
				ctx.pendingGenerated = make(map[int]tree.Expr)
			}
			id := ctx.generatedIdentity[col.Name]
			if id == 0 {
				ctx.nextGeneratedID++
				id = ctx.nextGeneratedID
				ctx.generatedIdentity[col.Name] = id
			}
			ctx.pendingGenerated[id] = gen.Expr
			break
		}
	}
	if col.ColId != UnKnownColId {
		if ctx.modifiedGenerated == nil {
			ctx.modifiedGenerated = make(map[uint64]bool)
		}
		ctx.modifiedGenerated[col.ColId] = true
	}
}

func (ctx *AlterTableContext) forgetPendingGenerated(name string) {
	delete(ctx.pendingGenerated, ctx.generatedIdentity[name])
	delete(ctx.generatedIdentity, name)
}

func (ctx *AlterTableContext) renameColumnSource(oldName, newName string) {
	source, hasSource := ctx.alterColMap[oldName]
	delete(ctx.alterColMap, oldName)
	if hasSource {
		ctx.alterColMap[newName] = source
	}
	if id := ctx.generatedIdentity[oldName]; id != 0 {
		delete(ctx.generatedIdentity, oldName)
		ctx.generatedIdentity[newName] = id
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

func alterCheckEnforcement(ctx context.Context, table *TableDef, option *tree.AlterOptionAlterCheck) error {
	name, err := resolveCheckName(ctx, table, option)
	if err != nil {
		return err
	}
	table.SetCheckEnforced(name, option.Enforce)
	return nil
}

func resolveCheckName(ctx context.Context, table *TableDef, option *tree.AlterOptionAlterCheck) (string, error) {
	for _, check := range table.Checks {
		if check != nil && sqlcompat.EqualFold(check.Name, string(option.Name)) {
			return check.Name, nil
		}
	}
	return "", moerr.NewCheckConstraintNotFound(ctx, string(option.Name))
}

func buildCopyTableDef(ctx context.Context, tableDef *TableDef) (*TableDef, error) {
	replicaTableDef := DeepCopyTableDef(tableDef, true)

	id, err := uuid.NewV7()
	if err != nil {
		return nil, moerr.NewInternalError(ctx, "new uuid failed")
	}
	replicaTableDef.Name = replicaTableDef.Name + "_copy_" + id.String()
	if tableDef.IsTemporary {
		// A logical alias can already be at the SQL identifier length limit.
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
	objRef, tableDef, err := ctx.Resolve(schemaName, tableName, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), schemaName, tableName)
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

	if tableDef.IsTemporary {
		// Foreign-key, partition, and cross-database rename operations remain unsupported.
		if err := checkTempTableAlter(ctx, stmt, schemaName); err != nil {
			return nil, err
		}
	}

	if tableDef.ViewSql != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "you should use alter view statemnt for View")
	}
	if objRef.PubInfo != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot alter table in subscription database")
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
		return buildAlterTableInplace(stmt, ctx, objRef, tableDef, schemaName, nil)
	}

	// Keep any recovered CHECKs on a private header shared by dependency
	// validation, algorithm selection, and the selected execution plan. Legacy
	// tables may have no structured checks in their catalog header yet.
	source := *tableDef
	for _, option := range stmt.Options {
		if _, ok := option.(*tree.AlterOptionAlterCheck); ok {
			if err := recoverLegacyChecks(ctx, &source); err != nil {
				return nil, err
			}
			break
		}
	}
	if err := checkAlterColumnCheckDependencies(ctx, &source, stmt.Options); err != nil {
		return nil, err
	}
	modifyTypes := make(inplaceModifyTypes)
	algorithm, err := resolveAlterTableAlgorithm(ctx.GetContext(), stmt.Options, &source, modifyTypes)
	if err != nil {
		return nil, err
	}

	if err := resolveAndValidateLock(ctx.GetContext(), stmt.Options, algorithm); err != nil {
		return nil, err
	}

	if algorithm == plan.AlterTable_COPY {
		// An ignored option alone must not cause a rebuild, even with a COPY hint.
		if !tableHasAutoIncrementColumn(tableDef) && onlyAutoIncrementOptions(stmt.Options) {
			return buildAlterTableInplace(stmt, ctx, objRef, &source, schemaName, nil)
		}
		return BuildAlterTableCopy(stmt, ctx, nil)
	} else {
		return buildAlterTableInplace(stmt, ctx, objRef, &source, schemaName, modifyTypes)
	}
}

func onlyAutoIncrementOptions(options []tree.AlterTableOption) bool {
	reset := false
	for _, opt := range options {
		switch opt.(type) {
		case *tree.TableOptionAutoIncrement:
			reset = true
		case *tree.AlterOptionAlgorithm, *tree.AlterOptionLock:
		default:
			return false
		}
	}
	return reset
}

// CHECK SQL is persisted with the original column names. Reject changes that
// would make that SQL resolve differently before either ALTER algorithm runs.
// The caller supplies a private table header for any recovered CHECKs.
func checkAlterColumnCheckDependencies(ctx CompilerContext, table *TableDef, options []tree.AlterTableOption) error {
	for _, option := range options {
		var name string
		switch opt := option.(type) {
		case *tree.AlterTableRenameColumnClause:
			if opt.OldColumnName.ColName() != opt.NewColumnName.ColName() {
				name = opt.OldColumnName.ColName()
			}
		case *tree.AlterTableChangeColumnClause:
			if opt.OldColumnName.ColName() != opt.NewColumn.Name.ColName() {
				name = opt.OldColumnName.ColName()
			}
		case *tree.AlterOptionDrop:
			if opt.Typ == tree.AlterTableDropColumn {
				name = string(opt.Name)
			}
		}
		if name == "" {
			continue
		}
		if len(table.Checks) == 0 {
			if err := recoverLegacyChecks(ctx, table); err != nil {
				return err
			}
			if len(table.Checks) == 0 {
				return nil
			}
		}
		for _, check := range table.Checks {
			if exprReferencesColumn(check.GetCheck(), name, table.Cols) {
				return moerr.NewInvalidInputf(ctx.GetContext(),
					"Cannot rename or drop column '%s': CHECK constraint '%s' depends on it", name, check.Name)
			}
		}
	}
	return nil
}

// allowTempTableAlter limits temporary ALTER to supported schema changes.
func allowTempTableAlter(stmt *tree.AlterTable) bool {
	// partition alter is not allowed for temp table
	if stmt.PartitionOption != nil {
		return false
	}
	rename := false
	for _, opt := range stmt.Options {
		switch o := opt.(type) {
		case *tree.AlterOptionAlgorithm, *tree.AlterOptionLock:
			// hints only; validated later by ResolveAlterTableAlgorithm / resolveAndValidateLock
		case *tree.AlterOptionAdd:
			switch o.Def.(type) {
			case *tree.Index, *tree.UniqueIndex, *tree.FullTextIndex, *tree.PrimaryKeyIndex:
				// supported add index variants
			default:
				return false
			}
		case *tree.AlterOptionDrop:
			switch o.Typ {
			case tree.AlterTableDropIndex, tree.AlterTableDropKey, tree.AlterTableDropColumn, tree.AlterTableDropPrimaryKey:
				// supported drop index/key/column
			default:
				return false
			}
		case *tree.AlterOptionTableName:
			if rename {
				return false
			}
			rename = true
		case *tree.AlterOptionRenameIndex, *tree.AlterAddCol, *tree.AlterTableModifyColumnClause,
			*tree.AlterTableChangeColumnClause, *tree.AlterTableRenameColumnClause,
			*tree.TableOptionAutoIncrement,
			*tree.AlterOptionAlterCheck:
		default:
			return false
		}
	}
	return true
}

func checkTempTableAlter(cctx CompilerContext, stmt *tree.AlterTable, schemaName string) error {
	if !allowTempTableAlter(stmt) {
		return moerr.NewNYI(cctx.GetContext(), "alter table for temporary table")
	}
	for _, opt := range stmt.Options {
		rename, ok := opt.(*tree.AlterOptionTableName)
		if !ok {
			continue
		}
		same, err := sameTemporaryTableSchema(cctx, rename.Name.GetDBName(), schemaName)
		if err != nil {
			return err
		}
		if !same {
			return moerr.NewNYI(cctx.GetContext(), "alter table for temporary table")
		}
	}
	return nil
}

func sameTemporaryTableSchema(cctx CompilerContext, dstSchema, sourceSchema string) (bool, error) {
	if dstSchema == "" || dstSchema == sourceSchema {
		return true, nil
	}
	lower := cctx.GetLowerCaseTableNames()
	if tree.NewCStr(dstSchema, lower).Compare() != tree.NewCStr(sourceSchema, lower).Compare() {
		return false, nil
	}
	dstDBID, err := cctx.GetDatabaseId(dstSchema, nil)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) || moerr.IsMoErrCode(err, moerr.ErrBadDB) {
			return true, nil
		}
		return false, err
	}
	srcDBID, err := cctx.GetDatabaseId(sourceSchema, nil)
	if err != nil {
		return false, err
	}
	return dstDBID == srcDBID, nil
}

func ResolveAlterTableAlgorithm(
	ctx context.Context,
	validAlterSpecs []tree.AlterTableOption,
	tableDef *TableDef,
) (plan.AlterTable_AlgorithmType, error) {
	return resolveAlterTableAlgorithm(ctx, validAlterSpecs, tableDef, nil)
}

// Only INPLACE consumes the types checked during selection. COPY resolves
// against its own source snapshot and the evolving replacement schema.
type inplaceModifyTypes map[*tree.AlterTableModifyColumnClause]Type

func resolveAlterTableAlgorithm(
	ctx context.Context,
	validAlterSpecs []tree.AlterTableOption,
	tableDef *TableDef,
	modifyTypes inplaceModifyTypes,
) (algorithm plan.AlterTable_AlgorithmType, err error) {
	algorithm = plan.AlterTable_INPLACE
	requiresCopy := false
	// Keep compound AUTO_INCREMENT changes on the COPY path when an allocator
	// exists, including CHECK re-enforcement and an explicit allocator reset.
	// A reset option on a table without an auto-increment column is a no-op.
	nonHintOptions := 0
	// INPLACE builds new indexes from the original column names. COPY binds
	// them after all renames, including when ADD precedes RENAME. Track both
	// names so a stale reference cannot bind to the old column either.
	renamed := make(map[string]bool)
	for _, spec := range validAlterSpecs {
		switch opt := spec.(type) {
		case *tree.AlterOptionAlgorithm, *tree.AlterOptionLock:
			continue
		case *tree.AlterTableRenameColumnClause:
			old, newName := opt.OldColumnName.ColName(), opt.NewColumnName.ColName()
			if old != newName {
				renamed[old], renamed[newName] = true, true
			}
		case *tree.AlterTableModifyColumnClause:
			// A MODIFY following a rename needs the evolving schema too.
			if renamed[opt.NewColumn.Name.ColName()] {
				requiresCopy = true
			}
		}
		nonHintOptions++
	}

	// INPLACE still addresses allocator rows by the old column name.
	// COPY seeds a replacement row under the final name after copying data.
	reset := slices.ContainsFunc(validAlterSpecs, func(opt tree.AlterTableOption) bool {
		_, ok := opt.(*tree.TableOptionAutoIncrement)
		return ok
	})
	// First pass: resolve algorithm based on operations, skipping ALGORITHM/LOCK hints.
	for i, spec := range validAlterSpecs {
		if requiresCopy {
			break
		}
		switch option := spec.(type) {
		case *tree.AlterOptionAlgorithm, *tree.AlterOptionLock:
			continue
		case *tree.AlterOptionAdd:
			_, primary := option.Def.(*tree.PrimaryKeyIndex)
			requiresCopy = primary || addedIndexUsesRenamedColumn(option.Def, tableDef.GetPkey(), renamed)
		case *tree.AlterOptionDrop:
			switch option.Typ {
			case tree.AlterTableDropColumn:
				requiresCopy = true
			case tree.AlterTableDropIndex, tree.AlterTableDropKey:
				// LOWER indexes own a private stored generated column. Dropping
				// only the constraint would leave that column in the schema and
				// make a later DROP COLUMN fail, so rebuild the table atomically.
				if dropsLowerIndex(tableDef, validAlterSpecs[:i], string(option.Name)) {
					requiresCopy = true
				}
			case tree.AlterTableDropPrimaryKey:
				requiresCopy = true
			case tree.AlterTableDropForeignKey:
				// INPLACE-only
			default:
				// INPLACE-only
			}
		case *tree.AlterOptionAlterCheck:
			// CHECK enforcement changes remain INPLACE. The executor validates
			// newly enabled predicates against the current table snapshot.
		case *tree.AlterOptionAlterIndex:
			// INPLACE-only
		case *tree.AlterOptionAlterReIndex:
			// INPLACE-only
		case *tree.AlterOptionAlterAutoUpdate:
			// INPLACE-only
		case *tree.TableOptionComment:
			// INPLACE-only unless a CHECK re-enable below requires COPY
		case *tree.AlterOptionTableName:
			// INPLACE-only unless a CHECK re-enable below requires COPY
		case *tree.AlterAddCol:
			requiresCopy = true
		case *tree.AlterTableModifyColumnClause:
			var ok bool
			ok, err = isInplaceModifyColumn(ctx, option, tableDef, modifyTypes)
			if err != nil {
				return
			}
			if !ok {
				requiresCopy = true
			}
		case *tree.AlterTableChangeColumnClause:
			requiresCopy = true
		case *tree.AlterTableRenameColumnClause:
			if option.OldColumnName.ColName() == option.NewColumnName.ColName() {
				break
			}
			if reset && tableDef != nil {
				if col := FindColumn(tableDef.Cols, option.OldColumnName.ColName()); col != nil && col.Typ.AutoIncr && !col.Hidden {
					requiresCopy = true
					break
				}
			}
			requiresRebuild, err := renameColumnRequiresPluginIndexRebuild(tableDef, option.OldColumnName.ColName())
			if err != nil {
				return plan.AlterTable_DEFAULT, err
			}
			if requiresRebuild {
				requiresCopy = true
			}
		case *tree.AlterTableAlterColumnClause:
			requiresCopy = true
		case *tree.AlterTableOrderByColumnClause:
			requiresCopy = true
		case *tree.TableOptionAutoIncrement:
			if nonHintOptions > 1 && (tableDef == nil || tableHasAutoIncrementColumn(tableDef)) {
				requiresCopy = true
			}
		default:
			// INPLACE-only
		}
	}
	// CHECK re-enablement is validated transactionally by the INPLACE
	// executor. Keeping it INPLACE avoids rebuilding the table and, in
	// particular, avoids touching AUTO_INCREMENT allocator state.
	if requiresCopy {
		algorithm = plan.AlterTable_COPY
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
		if requiredAlgorithm == plan.AlterTable_COPY && userAlg != plan.AlterTable_COPY {
			return algorithm, moerr.NewInvalidInputf(ctx,
				"ALGORITHM=%s is not supported. Reason: this operation requires ALGORITHM=COPY. Try ALGORITHM=COPY.",
				strings.ToUpper(alg.Type))
		}
		algorithm = userAlg
	}

	return
}

func addedIndexUsesRenamedColumn(def tree.TableDef, pk *PrimaryKeyDef, renamed map[string]bool) bool {
	if len(renamed) == 0 {
		return false
	}
	var parts []*tree.KeyPart
	var options *tree.IndexOption
	switch idx := def.(type) {
	case *tree.UniqueIndex:
		parts = idx.KeyParts
	case *tree.Index:
		parts, options = idx.KeyParts, idx.IndexOption
	case *tree.FullTextIndex:
		parts, options = idx.KeyParts, idx.IndexOption
	default:
		return false
	}
	// All three builders consume the physical row locator even when it is
	// absent from the SQL. Regular indexes also store its alias in Parts.
	if renamed[getTablePriKeyName(pk)] {
		return true
	}
	// INCLUDE names are bound against the same column map as key parts,
	// regardless of which index syntax supplies the options.
	if options != nil {
		for _, col := range options.IncludeColumns {
			if renamed[col.ColName()] {
				return true
			}
		}
	}
	return slices.ContainsFunc(parts, func(part *tree.KeyPart) bool {
		return part.ColName != nil && renamed[part.ColName.ColName()]
	})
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
	return nil
}

func isInplaceModifyColumn(
	ctx context.Context,
	clause *tree.AlterTableModifyColumnClause,
	tableDef *TableDef,
	modifyTypes inplaceModifyTypes,
) (ok bool, err error) {
	oCol := FindColumn(tableDef.Cols, clause.NewColumn.Name.ColName())
	if oCol == nil {
		err = moerr.NewBadFieldError(
			ctx, clause.NewColumn.Name.ColNameOrigin(), tableDef.Name)
		return
	}

	ok, err = positionMatched(ctx, clause.Position, tableDef, oCol)
	if err != nil {
		return
	}
	if !ok {
		return
	}

	typ, ok, err := storageAgnosticType(ctx, clause.NewColumn, oCol, tableDef)
	if err != nil || !ok {
		return false, err
	}
	ok, err = storageAgnosticAttrs(ctx, clause.NewColumn, oCol)
	if ok && err == nil && modifyTypes != nil {
		modifyTypes[clause] = typ
	}
	return
}

// refreshInplaceCreateSQL publishes the declaration with the replacement column
// definitions. The engine writes rel_createsql from the table properties.
func refreshInplaceCreateSQL(ctx CompilerContext, ref *ObjectRef, alter *plan.AlterTable, collations map[string]string, tableDefault enumDDLDefault) error {
	invisible, err := invisibleIndexesForReplay(ctx, ref, alter.TableDef, nil)
	if err != nil {
		return err
	}
	invisible = slices.Clone(invisible)
	table := alter.CopyTableDef
	// Constraint actions are executed separately from the column replacement.
	// Apply them only to the definition handed to the SQL renderer.
	render := *table
	render.Indexes = slices.Clone(table.Indexes)
	setVisibility := func(name string, visible bool) {
		invisible = slices.DeleteFunc(invisible, func(old string) bool { return sameIndexName(old, name) })
		if !visible {
			invisible = append(invisible, name)
		}
	}
	for _, action := range alter.Actions {
		switch {
		case action.GetAddIndex() != nil:
			for _, index := range action.GetAddIndex().GetIndexInfo().GetTableDef().GetIndexes() {
				render.Indexes = append(render.Indexes, index)
				setVisibility(index.IndexName, index.Visible)
			}
		case action.GetDrop() != nil && action.GetDrop().Typ == plan.AlterTableDrop_INDEX:
			name := action.GetDrop().Name
			render.Indexes = slices.DeleteFunc(render.Indexes, func(index *plan.IndexDef) bool {
				return index.IndexName == name
			})
			setVisibility(name, true)
		case action.GetRenameIndex() != nil:
			rename := action.GetRenameIndex()
			applyIndexRename(render.Indexes, rename.OldName, rename.NewName)
			for i, name := range invisible {
				if sameIndexName(name, rename.OldName) {
					invisible[i] = rename.NewName
				}
			}
		case action.GetAlterIndex() != nil:
			index := action.GetAlterIndex()
			setVisibility(index.IndexName, index.Visible)
		}
	}
	// The replay renderer normally includes the typed ENUM/SET default. Keep
	// the original table declaration so implicit text columns keep their
	// SHOW FULL COLUMNS collation when this metadata is read back.
	sql, stmt, err := constructCreateTableSQLWithFormat(ctx, &render, nil, false, nil, true, false, "", collations, &tableDefault, false, false, true, invisible...)
	if err != nil {
		return err
	}
	stmt.Free()

	table.Createsql = sql
	for _, def := range table.Defs {
		for _, prop := range def.GetProperties().GetProperties() {
			if prop.Key == catalog.SystemRelAttr_CreateSQL {
				prop.Value = sql
				return nil
			}
		}
	}
	table.Defs = append(table.Defs, &plan.TableDef_DefType{
		Def: &plan.TableDef_DefType_Properties{
			Properties: &plan.PropertiesDef{
				Properties: []*plan.Property{{Key: catalog.SystemRelAttr_CreateSQL, Value: sql}},
			},
		},
	})
	return nil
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
	tableDef *TableDef,
) (nTy Type, ok bool, err error) {
	oTy := oCol.Typ
	if oTy.Id != int32(types.T_varchar) && oTy.Id != int32(types.T_char) {
		return
	}
	// Only character types can qualify for an in-place width increase. Leave
	// all other type validation to the COPY planner, which has the effective
	// column and table collation available.
	astType, isBuiltin := nCol.Type.(*tree.T)
	if !isBuiltin {
		return
	}
	switch defines.MysqlType(astType.InternalType.Oid) {
	case defines.MYSQL_TYPE_STRING, defines.MYSQL_TYPE_VAR_STRING, defines.MYSQL_TYPE_VARCHAR:
	default:
		return
	}
	nTy, err = getTypeFromAst(ctx, nCol.Type)
	if err != nil {
		return
	}
	if err = applyAlterColumnType(ctx, tableDef, &nTy, nCol.Attributes); err != nil {
		return
	}
	if !ColumnStorageScalesEqual(&oTy, &nTy) || oTy.Width > nTy.Width {
		return
	}
	// Dropping a binary override can inherit the table's general_ci matcher.
	// It changes comparisons, not CHAR/VARCHAR bytes. Keep the resolved type
	// for execution, but don't change the domain of an existing key in place.
	collation := columnCollationAttribute(nCol.Attributes)
	inheritMatcher := oTy.EnumEncoding == types.EnumCollationLegacy &&
		nTy.EnumEncoding == types.EnumCollationGeneralCI && collation == ""
	if inheritMatcher {
		if slices.Contains(AlterCopyPrimaryKeyParts(tableDef.Pkey), oCol.Name) ||
			util.GetClusterByColumnOrder(tableDef.ClusterBy.GetName(), oCol.Name) >= 0 {
			return
		}
		oTy.EnumEncoding = nTy.EnumEncoding
	}
	if !sameTypeMemberDomain(&oTy, &nTy) {
		return
	}
	// Equal storage types can still use different UNIQUE weights (notably
	// Unicode vs general CI, and PAD SPACE vs unmarked binary text).
	for _, idx := range tableDef.Indexes {
		if inheritMatcher {
			included, err := includedColumnAffected(idx, oCol.Name)
			if err != nil || included || slices.Contains(idx.Parts, oCol.Name) {
				return nTy, false, err
			}
		}
		if len(idx.Parts) == 1 && idx.Parts[0] == oCol.Name {
			if _, changed := textWeightChange(idx, nTy, collation); changed {
				return nTy, false, nil
			}
		}
	}
	return nTy, true, nil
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
		case *tree.AttributeCharset, *tree.AttributeCollate:
			// storageAgnosticType validates supported text declarations.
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
	var defaultValue string
	// SET uses T_uint64 as its underlying OID, so this check must come before
	// the integer branch below to avoid treating SET columns as plain uint64.
	if isSetPlanType(&col.Typ) {
		defaultValue = "''"
	} else if isGeometryPlanType(&col.Typ) {
		defaultValue = buildGeometryNotNullColumnVal(col)
	} else if col.Typ.Id == int32(types.T_int8) ||
		col.Typ.Id == int32(types.T_int16) ||
		col.Typ.Id == int32(types.T_int32) ||
		col.Typ.Id == int32(types.T_int64) ||
		col.Typ.Id == int32(types.T_uint8) ||
		col.Typ.Id == int32(types.T_uint16) ||
		col.Typ.Id == int32(types.T_uint32) ||
		col.Typ.Id == int32(types.T_uint64) ||
		col.Typ.Id == int32(types.T_float32) ||
		col.Typ.Id == int32(types.T_float64) ||
		col.Typ.Id == int32(types.T_decimal64) ||
		col.Typ.Id == int32(types.T_decimal128) ||
		col.Typ.Id == int32(types.T_decimal256) ||
		col.Typ.Id == int32(types.T_bool) ||
		col.Typ.Id == int32(types.T_bit) ||
		col.Typ.Id == int32(types.T_year) {
		defaultValue = "0"
	} else if types.T(col.Typ.Id).IsMySQLString() || col.Typ.Id == int32(types.T_datalink) {
		defaultValue = "''"
	} else if col.Typ.Id == int32(types.T_date) {
		defaultValue = "'0001-01-01'"
	} else if col.Typ.Id == int32(types.T_datetime) {
		defaultValue = "'0001-01-01 00:00:00'"
	} else if col.Typ.Id == int32(types.T_time) {
		defaultValue = "'00:00:00'"
	} else if col.Typ.Id == int32(types.T_timestamp) {
		// A zero timestamp is representable and must still obey the session
		// zero-temporal assignment policy. Year one is outside its domain.
		defaultValue = "'0000-00-00 00:00:00'"
	} else if col.Typ.Id == int32(types.T_uuid) {
		defaultValue = "'00000000-0000-0000-0000-000000000000'"
	} else if col.Typ.Id == int32(types.T_json) {
		//defaultValue = "null"
		defaultValue = "'{}'"
	} else if isEnumPlanType(&col.Typ) {
		defaultValue = "1"
	} else if types.T(col.Typ.Id).IsArrayRelate() {
		// IsArrayRelate covers all six vector types. Enumerating only f32/f64
		// here made ALTER TABLE ... ADD v VECF16(n) NOT NULL fall through to
		// "null" below — an invalid backfill for a NOT NULL column, where the
		// same statement on vecf32 synthesized a zero vector.
		if col.Typ.Width > 0 {
			zerosWithCommas := strings.Repeat("0,", int(col.Typ.Width)-1)
			arrayAsString := zerosWithCommas + "0" // final zero
			defaultValue = fmt.Sprintf("'[%s]'", arrayAsString)
		} else {
			defaultValue = "'[]'"
		}
	} else {
		defaultValue = "null"
	}
	return defaultValue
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
