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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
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

	if oldCol.OriginName != spec.NewColumnName.ColNameOrigin() {
		if err := checkColumnWithCheckDependency(ctx.GetContext(), alterPlan.TableDef, oldCol); err != nil {
			return err
		}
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

// CHECK predicates retain their original SQL for reconstruction. Reject a
// dependency rename before that SQL can refer to a different column.
func checkColumnWithCheckDependency(ctx context.Context, source *TableDef, col *ColDef) error {
	if col.ColId == UnKnownColId {
		return nil
	}
	for _, check := range source.Checks {
		err := visitPlanExprTree(check.Check, func(expr *Expr) error {
			ref := expr.GetCol()
			if ref != nil && ref.RelPos == 0 && ref.ColPos >= 0 && int(ref.ColPos) < len(source.Cols) &&
				source.Cols[ref.ColPos].ColId == col.ColId {
				return moerr.NewInvalidInputf(ctx, "Cannot rename column '%s': CHECK constraint '%s' depends on it",
					col.GetOriginCaseName(), check.Name)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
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

	// Check if the new column name is valid and conflicts with internal hidden columns
	if err := checkColumnNameValid(ctx.GetContext(), newColName); err != nil {
		return nil, err
	}

	// check new name duplicate
	if target := FindColumn(tableDef.Cols, newColName); target != nil && target != oldCol {
		return nil, moerr.NewErrDupFieldName(ctx.GetContext(), newColNameOrigin)
	}

	// LOWER is bound by relation and slot. Rewrite only the expression
	// that refers to this column in the current working definition.
	for _, col := range tableDef.Cols {
		if col.GeneratedCol == nil {
			continue
		}
		if fn := lowerIndexFunction(col); fn != nil {
			ref := fn.Args[0].GetCol()
			if ref.RelPos == 0 && ref.ColPos >= 0 && int(ref.ColPos) < len(tableDef.Cols) && tableDef.Cols[ref.ColPos] == oldCol {
				ref.Name = newColName
				col.GeneratedCol.OriginString = "lower(" + sqlquote.Ident(newColNameOrigin) + ")"
			}
		} else if exprReferencesColumn(col.GeneratedCol.Expr, oldColName, tableDef.Cols) {
			return nil, moerr.NewInvalidInputf(ctx.GetContext(), "Cannot modify column '%s': generated column '%s' depends on it", oldColName, col.Name)
		}
	}

	// update index key
	indexAffected, updatedIndexes, err := renameIndexColumnParts(tableDef, oldColName, newColName)
	if err != nil {
		return nil, err
	}

	indexFmt := "update `mo_catalog`.`mo_indexes` set column_name = '%s' " +
		"where table_id = %d and column_name = '%s' ; "

	// Primary-key rows in mo_indexes use the visible column name even
	// when no secondary index carries that column as an implicit locator.
	primaryKeyDef := tableDef.Pkey
	if indexAffected || (primaryKeyDef != nil && slices.Contains(primaryKeyDef.Names, oldColName)) {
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
	// These statements run after all INPLACE actions. A logical name
	// can have moved to another index by then. Each prefix belongs to
	// the original physical member, even when its column was renamed.
	for _, index := range updatedIndexes {
		sqls = append(sqls, fmt.Sprintf(
			"update `mo_catalog`.`mo_indexes` set algo_params = %s where table_id = %d and index_table_name = %s ; ",
			sqlquote.String(index.IndexAlgoParams), tableDef.TblId, sqlquote.String(index.IndexTableName)))
	}

	// update primary key
	primaryKeyAffected := false
	if primaryKeyDef != nil {
		for j, partCol := range primaryKeyDef.Names {
			if partCol == oldColName {
				primaryKeyDef.Names[j] = newColName
				if len(primaryKeyDef.Names) == 1 {
					primaryKeyAffected = true
					primaryKeyDef.PkeyColName = newColName
				}
				break
			}
		}
	}

	if primaryKeyAffected {
		sqls = append(sqls, fmt.Sprintf(
			indexFmt,
			sqlquote.EscapeString(catalog.CreateAlias(newColName)),
			tableDef.TblId,
			sqlquote.EscapeString(catalog.CreateAlias(oldColName)),
		))
	}

	// update clusterby key
	updateClusterByInTableDef(ctx.GetContext(), tableDef, newColName, oldColName)

	// update column name itself
	for i, col := range tableDef.Cols {
		if col == oldCol {
			colDef := DeepCopyColDef(col)
			colDef.Name = newColName
			colDef.OriginName = newColNameOrigin
			tableDef.Cols[i] = colDef
			break
		}
	}

	return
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

	// Preserve the column's existing data source under its new name.
	alterCtx.renameColumnSource(oldColName, newColName)

	if tmpCol, ok := alterCtx.changColDefMap[oldCol.ColId]; ok {
		tmpCol.Name = newColName
		tmpCol.OriginName = newColNameOrigin
	}

	// update fk relationships in mo_foreign_keys
	alterCtx.UpdateSqls = append(alterCtx.UpdateSqls,
		getSqlForRenameColumn(tableDef.DbName,
			originTblName,
			oldColNameOrigin,
			newColNameOrigin)...)

	return nil
}

// alterColumn ALTER ... SET DEFAULT or ALTER ... DROP DEFAULT specify a new default value for a column or remove the old default value, respectively.
// If the old default is removed and the column can be NULL, the new default is NULL. If the column cannot be NULL, MySQL assigns a default value
func alterColumn(
	ctx CompilerContext,
	alterPlan *plan.AlterTable,
	spec *tree.AlterTableAlterColumnClause,
) error {
	return alterColumnWithPendingKey(ctx, alterPlan, spec, false)
}

func alterColumnWithPendingKey(
	ctx CompilerContext,
	alterPlan *plan.AlterTable,
	spec *tree.AlterTableAlterColumnClause,
	pendingKeyPart bool,
) error {

	tableDef := alterPlan.CopyTableDef

	// get the original column name
	originalColName := spec.ColumnName.ColName()

	// Check whether original column has existed.
	originalCol := FindColumn(tableDef.Cols, originalColName)
	if originalCol == nil || originalCol.Hidden {
		return moerr.NewBadFieldError(ctx.GetContext(), spec.ColumnName.ColNameOrigin(), alterPlan.TableDef.Name)
	}
	if spec.OptionType == tree.AlterColumnOptionSetVisibility && spec.Visibility == tree.VISIBLE_TYPE_INVISIBLE {
		return moerr.NewNotSupported(ctx.GetContext(), "invisible columns")
	}

	for i, col := range tableDef.Cols {
		if col == originalCol {
			colDef := DeepCopyColDef(col)
			// A resolved deferred key has the same default nullability as
			// an existing primary key; its final type is still deferred.
			canBeNull := colDef.Default.NullAbility && !pendingKeyPart
			if spec.OptionType == tree.AlterColumnOptionSetDefault {
				if !canBeNull && isNullAstExpr(unwrapParenExpr(spec.DefaultExpr.Expr)) {
					return moerr.NewErrInvalidDefault(ctx.GetContext(), spec.ColumnName.ColNameOrigin())
				}
				tmpColumnDef := &tree.ColumnTableDef{
					Name: spec.ColumnName,
					Attributes: []tree.ColumnAttribute{
						spec.DefaultExpr, &tree.AttributeNull{Is: canBeNull},
					},
				}
				defaultValue, err := buildDefaultExpr(tmpColumnDef, colDef.Typ, ctx.GetProcess())
				if err != nil {
					return err
				}
				colDef.Default = defaultValue
			} else if spec.OptionType == tree.AlterColumnOptionDropDefault {
				colDef.Default.DefaultDropped = canBeNull
				colDef.Default.NullAbility = canBeNull
				colDef.Default.Expr = nil
				colDef.Default.OriginString = ""
			}
			tableDef.Cols[i] = colDef
			break
		}
	}
	return nil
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
