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
	"context"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

// RenameColumn Can change a column name but not its definition.
// More convenient than CHANGE to rename a column without changing its definition.
func RenameColumn(
	ctx CompilerContext,
	alterPlan *plan.AlterTable,
	spec *tree.AlterTableRenameColumnClause,
	alterCtx *AlterTableContext,
) error {

	oldColName := spec.OldColumnName.ColName()
	oldCol := FindColumn(alterPlan.CopyTableDef.Cols, oldColName)
	if oldCol == nil || oldCol.Hidden {
		return moerr.NewBadFieldError(
			ctx.GetContext(),
			spec.OldColumnName.ColNameOrigin(),
			alterPlan.TableDef.Name,
		)
	}

	if err := addRenameContextToAlterCtx(
		ctx.GetContext(),
		alterCtx,
		oldCol,
		alterPlan.TableDef.Name,
		alterPlan.CopyTableDef,
		spec,
	); err != nil {
		return err
	}

	if _, err := updateRenameColumnInTableDef(
		ctx,
		oldCol,
		alterPlan.CopyTableDef,
		spec,
	); err != nil {
		return err
	}

	return nil
}

// CHANGE and RENAME must check the old name before altering the schema.
// DEFAULT(col) was folded at bind time, so ordinary column references alone
// cannot reveal all generated-column dependencies.
func prepareColumnRenameDependencies(ctx context.Context, table *TableDef, oldName, newName string) error {
	if err := renameFunctionalColumnDependencies(ctx, table, oldName, newName); err != nil {
		return err
	}
	if err := checkColumnWithDefaultDependency(ctx, table, oldName); err != nil {
		return err
	}
	return checkColumnWithGeneratedDefaultDependency(ctx, table, oldName)
}

func updateRenameColumnInTableDef(
	ctx CompilerContext,
	oldCol *ColDef,
	tableDef *plan.TableDef,
	spec *tree.AlterTableRenameColumnClause,
) (sqls []string, err error) {

	// get the old column name
	oldColName := oldCol.Name
	oldColNameOrigin := oldCol.OriginName

	// get the new column name
	newColName := spec.NewColumnName.ColName()
	newColNameOrigin := spec.NewColumnName.ColNameOrigin()

	if oldColNameOrigin == newColNameOrigin {
		return nil, nil
	}

	if err := prepareColumnRenameDependencies(ctx.GetContext(), tableDef, oldColName, newColNameOrigin); err != nil {
		return nil, err
	}

	// Check if the new column name is valid and conflicts with internal hidden columns
	if err := checkColumnNameValid(ctx.GetContext(), newColName); err != nil {
		return nil, err
	}

	// check new name duplicate
	if FindColumn(tableDef.Cols, newColName) != nil &&
		!strings.EqualFold(newColName, oldColName) {
		return nil, moerr.NewErrDupFieldName(ctx.GetContext(), newColNameOrigin)
	}
	if err := requirePrefixIndexesRenameProtocol(
		ctx, tableDef.Indexes, oldColName, newColName,
	); err != nil {
		return nil, err
	}

	// Pre-upgrade tables can have CHECK constraints only in Createsql. Recover
	// them on the planner-owned table copy before rewriting the renamed column,
	// so both COPY and INPLACE ALTER persist the structured definitions.
	if err := recoverLegacyChecks(ctx, tableDef); err != nil {
		return nil, err
	}

	if err := renameColumnInCheckConstraints(
		ctx.GetContext(), tableDef.Checks, oldColName, newColNameOrigin,
	); err != nil {
		return nil, err
	}

	// update index key
	indexAffected := false
	for _, indexInfo := range tableDef.Indexes {
		for j, partCol := range indexInfo.Parts {
			partWasAlias := catalog.IsAlias(partCol)
			if catalog.ResolveAlias(partCol) == oldColName {
				prefixMetadataAffected, err := renameIndexPrefixLengthMetadata(
					indexInfo, oldColName, newColName,
				)
				if err != nil {
					return nil, err
				}
				indexInfo.Parts[j] = newColName
				if partWasAlias {
					indexInfo.Parts[j] = catalog.CreateAlias(newColName)
				}
				indexAffected = true
				if prefixMetadataAffected {
					sqls = append(sqls, fmt.Sprintf(
						"update `mo_catalog`.`mo_indexes` set algo_params = '%s' where table_id = %d and index_table_name = '%s' ; ",
						sqlquote.EscapeString(indexInfo.IndexAlgoParams),
						tableDef.TblId,
						sqlquote.EscapeString(indexInfo.IndexTableName),
					))
				}
			}
		}
	}

	indexFmt := "update `mo_catalog`.`mo_indexes` set column_name = '%s' " +
		"where table_id = %d and column_name = '%s' ; "

	if indexAffected {
		sqls = append(sqls, fmt.Sprintf(
			indexFmt,
			sqlquote.EscapeString(newColNameOrigin),
			tableDef.TblId,
			sqlquote.EscapeString(oldColNameOrigin),
		))
	}

	pluginAlterSQLs, err := handleAlterRenameColumnWithPluginHooks(tableDef, oldColName, newColName)
	if err != nil {
		return nil, err
	}
	sqls = append(sqls, pluginAlterSQLs...)

	// update primary key
	primaryKeyDef := tableDef.Pkey
	primaryKeyPartAffected := false
	singleColumnPrimaryKeyAffected := false
	// Dropping the last materialized key column can leave Pkey nil in an
	// intermediate COPY definition. A pending ADD PRIMARY KEY tracks its
	// own identities; this handler only renames an already materialized key.
	if primaryKeyDef != nil {
		for j, partCol := range primaryKeyDef.Names {
			if partCol == oldColName {
				primaryKeyDef.Names[j] = newColName
				primaryKeyPartAffected = true
				if len(primaryKeyDef.Names) == 1 {
					singleColumnPrimaryKeyAffected = true
					primaryKeyDef.PkeyColName = newColName
				}
				break
			}
		}
	}

	// PRIMARY rows persist user-facing column names. Ordinary index rows use
	// the same representation, while an automatically appended single-column
	// PK part in a secondary index uses the internal alias representation.
	if primaryKeyPartAffected && !indexAffected {
		sqls = append(sqls, fmt.Sprintf(
			indexFmt,
			sqlquote.EscapeString(newColNameOrigin),
			tableDef.TblId,
			sqlquote.EscapeString(oldColNameOrigin),
		))
	}

	if singleColumnPrimaryKeyAffected {
		sqls = append(sqls, fmt.Sprintf(
			indexFmt,
			sqlquote.EscapeString(catalog.CreateAlias(newColName)),
			tableDef.TblId,
			sqlquote.EscapeString(catalog.CreateAlias(oldColName)),
		))
	}

	// update clusterby key
	updateClusterByInTableDef(tableDef, newColName, oldColName)

	// update column name itself
	for i, col := range tableDef.Cols {
		if strings.EqualFold(col.Name, oldColName) {
			colDef := DeepCopyColDef(col)
			colDef.Name = newColName
			colDef.OriginName = newColNameOrigin
			tableDef.Cols[i] = colDef
			if tableDef.Name2ColIndex != nil {
				delete(tableDef.Name2ColIndex, oldColName)
				tableDef.Name2ColIndex[newColName] = int32(i)
			}
			break
		}
	}

	return
}

// renameInplaceCompositeClusterByColumn pairs a logical composite-key rename
// with the same physical column on both CN and TN. The encoded key's member
// values are unchanged; retain the column's position, type, flags and seqnum.
func renameInplaceCompositeClusterByColumn(
	ctx context.Context, tableDef *TableDef, oldKey string,
) (*plan.AlterRenameColumn, error) {
	newKey := tableDef.ClusterBy.GetName()
	if oldKey == newKey || !util.JudgeIsCompositeClusterByColumn(oldKey) {
		return nil, nil
	}

	pos := -1
	for i, col := range tableDef.Cols {
		switch col.Name {
		case oldKey:
			pos = i
		case newKey:
			return nil, moerr.NewErrDupFieldName(ctx, newKey)
		}
	}
	if pos < 0 || !tableDef.Cols[pos].Hidden {
		return nil, moerr.NewInternalErrorf(ctx, "missing hidden column for composite CLUSTER BY key %q", oldKey)
	}

	col := tableDef.Cols[pos]
	action := &plan.AlterRenameColumn{
		OldName:     col.GetOriginCaseName(),
		NewName:     newKey,
		SequenceNum: int32(col.Seqnum),
	}
	col.Name, col.OriginName = newKey, newKey
	tableDef.ClusterBy.CompCbkeyCol = col
	if tableDef.Name2ColIndex != nil {
		delete(tableDef.Name2ColIndex, oldKey)
		tableDef.Name2ColIndex[newKey] = int32(pos)
	}
	return action, nil
}

func requirePrefixIndexesRenameProtocol(ctx CompilerContext, indexes []*plan.IndexDef, oldColName, newColName string) error {
	for _, indexInfo := range indexes {
		if indexInfo == nil {
			continue
		}
		for _, partCol := range indexInfo.Parts {
			if catalog.ResolveAlias(partCol) != oldColName {
				continue
			}
			if err := requirePrefixIndexRenameProtocol(ctx, indexInfo, oldColName, newColName); err != nil {
				return err
			}
			break
		}
	}
	return nil
}

// requireCheckRenameProtocol prevents a new CN from sending CHECK metadata in
// AlterTableRenameCol to an old TN whose generated request type cannot expose
// the unknown protobuf field to its alter handler. During a rolling upgrade,
// the deployment protocol version stays at the oldest live service, so v15
// proves every receiver can persist the rewritten CHECK definitions.
func requireCheckRenameProtocol(ctx CompilerContext, checks []*plan.CheckDef) error {
	if len(checks) == 0 || ctx.GetProcess() == nil {
		return nil
	}
	value, ok := moruntime.ServiceRuntime(ctx.GetProcess().GetService()).
		GetGlobalVariables(moruntime.MOProtocolVersion)
	version, valid := value.(int64)
	if !ok || !valid || version < defines.MORPCVersion15 {
		return moerr.NewNotSupported(
			ctx.GetContext(),
			"renaming a column in a table with CHECK constraints requires all services to support protocol version 15",
		)
	}
	return nil
}

type renameCheckColumnVisitor struct {
	oldName string
	newName string
	changed bool
}

func (v *renameCheckColumnVisitor) Enter(expr tree.Expr) (tree.Expr, bool) {
	name, ok := expr.(*tree.UnresolvedName)
	if !ok {
		return expr, false
	}
	if name.NumParts == 1 && strings.EqualFold(name.ColName(), v.oldName) {
		v.changed = true
		return tree.NewUnresolvedColName(v.newName), true
	}
	return expr, true
}

func (v *renameCheckColumnVisitor) Exit(expr tree.Expr) (tree.Expr, bool) {
	return expr, true
}

func renameColumnInCheckConstraints(
	ctx context.Context,
	checks []*plan.CheckDef,
	oldName string,
	newName string,
) error {
	rewritten := make([]string, len(checks))
	for i, check := range checks {
		if check == nil || check.OriginSql == "" {
			continue
		}
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select "+check.OriginSql, 1)
		if err != nil {
			return err
		}
		selectStmt, ok := stmt.(*tree.Select)
		if !ok {
			stmt.Free()
			return moerr.NewInternalError(ctx, "invalid CHECK constraint expression")
		}
		clause, ok := selectStmt.Select.(*tree.SelectClause)
		if !ok || len(clause.Exprs) != 1 {
			stmt.Free()
			return moerr.NewInternalError(ctx, "invalid CHECK constraint expression")
		}
		visitor := &renameCheckColumnVisitor{oldName: oldName, newName: newName}
		expr, ok := clause.Exprs[0].Expr.Accept(visitor)
		if !ok {
			stmt.Free()
			return moerr.NewInternalError(ctx, "failed to rename CHECK constraint column")
		}
		if visitor.changed {
			rewritten[i] = formatCheckConstraintExpr(expr)
		}
		stmt.Free()
	}
	for i, originSQL := range rewritten {
		if originSQL != "" {
			checks[i].OriginSql = originSQL
		}
	}
	return nil
}

func requirePrefixIndexRenameProtocol(ctx CompilerContext, indexInfo *plan.IndexDef, oldColName, newColName string) error {
	if !catalog.IsRegularIndexAlgo(indexInfo.IndexAlgo) || indexInfo.IndexAlgoParams == "" {
		return nil
	}
	prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(indexInfo.IndexAlgoParams)
	if err != nil {
		return err
	}
	for prefixPart := range prefixLengths {
		if strings.EqualFold(prefixPart, oldColName) {
			return requirePrefixIndexV2Protocol(ctx.GetContext(), ctx.GetProcess(), newColName)
		}
	}
	return nil
}

// renameIndexPrefixLengthMetadata rewrites the column-name keys in regular
// index prefix metadata. Prefix lengths describe the physical hidden-index key,
// so leaving an old logical column name behind causes later DML and reads to
// disagree about whether the key is truncated.
func renameIndexPrefixLengthMetadata(indexInfo *plan.IndexDef, oldColName, newColName string) (bool, error) {
	if !catalog.IsRegularIndexAlgo(indexInfo.IndexAlgo) || indexInfo.IndexAlgoParams == "" {
		return false, nil
	}

	prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(indexInfo.IndexAlgoParams)
	if err != nil {
		return false, err
	}

	oldPrefixName := oldColName
	length, ok := prefixLengths[oldPrefixName]
	if !ok {
		for partName, partLength := range prefixLengths {
			if strings.EqualFold(partName, oldColName) {
				oldPrefixName = partName
				length = partLength
				ok = true
				break
			}
		}
	}
	if !ok {
		return false, nil
	}

	params, err := catalog.IndexParamsStringToMap(indexInfo.IndexAlgoParams)
	if err != nil {
		return false, err
	}
	sessionVars, err := catalog.IndexParamsSessionVars(indexInfo.IndexAlgoParams)
	if err != nil {
		return false, err
	}
	delete(prefixLengths, oldPrefixName)
	prefixLengths[newColName] = length
	if err := catalog.SetIndexPrefixLengthsInParamMap(params, prefixLengths); err != nil {
		return false, err
	}
	indexInfo.IndexAlgoParams, err = catalog.IndexParamsMapToJsonStringWithSessionVars(params, sessionVars)
	if err != nil {
		return false, err
	}
	return true, nil
}

func addRenameContextToAlterCtx(
	_ context.Context,
	alterCtx *AlterTableContext,
	oldCol *ColDef,
	originTblName string,
	tableDef *plan.TableDef,
	spec *tree.AlterTableRenameColumnClause) error {

	oldColName := oldCol.Name
	newColName := spec.NewColumnName.ColName()

	oldColNameOrigin := oldCol.OriginName
	newColNameOrigin := spec.NewColumnName.ColNameOrigin()

	if oldColNameOrigin == newColNameOrigin {
		return nil
	}

	// Rename the target column without changing where its copied data comes
	// from. In particular, a column added earlier in the same ALTER has no
	// source-table column to read from.
	alterCtx.renameColumnSource(oldColName, newColName)

	if tmpCol, ok := alterCtx.changColDefMap[oldCol.ColId]; ok {
		tmpCol.Name = newColName
		tmpCol.OriginName = newColNameOrigin
	}

	// update fk relationships in mo_foreign_keys
	alterCtx.UpdateSqls = append(alterCtx.UpdateSqls,
		getSqlForRenameColumn(tableDef.DbName,
			originTblName,
			oldColName,
			oldColNameOrigin,
			newColNameOrigin)...)

	return nil
}

// AlterColumn ALTER ... SET DEFAULT or ALTER ... DROP DEFAULT specify a new default value for a column or remove the old default value, respectively.
// If the old default is removed and the column can be NULL, the new default is NULL. If the column cannot be NULL, MySQL assigns a default value
func AlterColumn(
	ctx CompilerContext,
	alterPlan *plan.AlterTable,
	spec *tree.AlterTableAlterColumnClause,
	alterCtx *AlterTableContext,
) (bool, error) {

	tableDef := alterPlan.CopyTableDef

	// get the original column name
	originalColName := spec.ColumnName.ColName()

	// Check whether original column has existed.
	originalCol := FindColumn(tableDef.Cols, originalColName)
	if originalCol == nil || originalCol.Hidden {
		return false, moerr.NewBadFieldError(ctx.GetContext(), spec.ColumnName.ColNameOrigin(), alterPlan.TableDef.Name)
	}
	if spec.OptionType == tree.AlterColumnOptionSetVisibility && spec.Visibility == tree.VISIBLE_TYPE_INVISIBLE {
		return false, moerr.NewNotSupported(ctx.GetContext(), "invisible columns")
	}

	for i, col := range tableDef.Cols {
		if strings.EqualFold(col.Name, originalCol.Name) {
			colDef := DeepCopyColDef(col)
			if spec.OptionType == tree.AlterColumnOptionSetDefault {
				if colDef.Typ.AutoIncr {
					return false, moerr.NewErrInvalidDefault(ctx.GetContext(), spec.ColumnName.ColNameOrigin())
				}
				if colDef.GeneratedCol != nil {
					return false, moerr.NewInvalidInputf(ctx.GetContext(),
						"generated column '%s' cannot have a default value", spec.ColumnName.ColNameOrigin())
				}
				tmpColumnDef := tree.NewColumnTableDef(spec.ColumnName, nil, []tree.ColumnAttribute{spec.DefaultExpr})
				defer func() {
					tmpColumnDef.Free()
				}()
				defaultValue, err := buildDefaultExprWithColumns(ddlExpressionContext(ctx, ctx.GetContext()),
					tmpColumnDef, colDef.Typ, ctx.GetProcess(), tableDef.Cols,
				)
				if err != nil {
					return false, err
				}
				defaultValue.NullAbility = colDef.Default.NullAbility
				colDef.Default = defaultValue
			} else if spec.OptionType == tree.AlterColumnOptionDropDefault {
				colDef.Default.Expr = nil
				colDef.Default.OriginString = ""
			}
			tableDef.Cols[i] = colDef
			break
		}
	}
	return originalCol.Primary, nil
}

// OrderByColumn Currently, Mo only performs semantic checks on alter table order by
// and does not implement the function of changing the physical storage order of data in the table
func OrderByColumn(ctx CompilerContext, alterPlan *plan.AlterTable, spec *tree.AlterTableOrderByColumnClause, alterCtx *AlterTableContext) error {
	tableDef := alterPlan.CopyTableDef
	for _, order := range spec.AlterOrderByList {
		// get the original column name
		originalColName := order.Column.ColName()
		// Check whether original column has existed.
		originalCol := FindColumn(tableDef.Cols, originalColName)
		if originalCol == nil || originalCol.Hidden {
			return moerr.NewBadFieldError(ctx.GetContext(), order.Column.ColNameOrigin(), alterPlan.TableDef.Name)
		}
	}
	return nil
}
