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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

// ChangeColumn Can rename a column and change its definition, or both. Has more capability than MODIFY or RENAME COLUMN,
// but at the expense of convenience for some operations. CHANGE requires naming the column twice if not renaming it, and
// requires respecifying the column definition if only renaming it. With FIRST or AFTER, can reorder columns.
func ChangeColumn(
	cctx CompilerContext,
	alterPlan *plan.AlterTable,
	spec *tree.AlterTableChangeColumnClause,
	alterCtx *AlterTableContext,
) (bool, error) {
	tableDef := alterPlan.CopyTableDef

	ctx := cctx.GetContext()
	specNewColumn := spec.NewColumn
	// get the new column name
	newColName := specNewColumn.Name.ColName()
	newColNameOrigin := specNewColumn.Name.ColNameOrigin()

	// Check whether original column has existed.
	oCol := FindColumn(tableDef.Cols, spec.OldColumnName.ColName())
	if oCol == nil || oCol.Hidden {
		return false, moerr.NewBadFieldError(
			ctx,
			spec.OldColumnName.ColNameOrigin(),
			alterPlan.TableDef.Name,
		)
	}

	// Lookup can match a case-fold equivalent spelling. Use the resolved
	// names for metadata changes and the COPY source mapping.
	oldColName := oCol.Name
	oldColNameOrigin := oCol.GetOriginCaseName()

	// An equivalent spelling may resolve to the source column itself.
	if existing := FindColumn(tableDef.Cols, newColName); existing != nil && existing != oCol {
		return false, moerr.NewErrDupFieldName(ctx, newColName)
	}

	// If renaming the column, check if any generated column depends on it
	if newColName != oldColName {
		if err := prepareColumnRenameDependencies(ctx, tableDef, oldColName, newColNameOrigin); err != nil {
			return false, err
		}
		// CHANGE COLUMN renames through the COPY path. Rewrite the CHECK
		// definitions before ConstructCreateTableSQL builds the temporary table,
		// otherwise its constraints still reference the removed column name.
		if err := recoverLegacyChecks(cctx, tableDef); err != nil {
			return false, err
		}
		if err := renameColumnInCheckConstraints(
			ctx, tableDef.Checks, oldColName, newColNameOrigin,
		); err != nil {
			return false, err
		}
	}

	//change the name of the column in the foreign key constraint
	if newColNameOrigin != oldColNameOrigin {
		alterCtx.UpdateSqls = append(alterCtx.UpdateSqls,
			getSqlForRenameColumn(alterPlan.Database,
				alterPlan.TableDef.Name,
				oldColName,
				oldColNameOrigin,
				newColNameOrigin)...)
	}

	pkAffected, err := updateNewColumnInTableDef(
		cctx, tableDef, oCol, specNewColumn, spec.Position,
	)
	if err != nil {
		return false, err
	}

	if oldColName != newColName {
		sqls, err := handleAlterRenameColumnWithPluginHooks(tableDef, oldColName, newColName)
		if err != nil {
			return false, err
		}
		alterCtx.UpdateSqls = append(alterCtx.UpdateSqls, sqls...)
	}

	updateClusterByInTableDef(tableDef, newColName, oldColName)

	// CHANGE may rename the target column, but it must preserve the original
	// copy source (or the absence of one for a column added by this ALTER).
	alterCtx.renameColumnSource(oldColName, newColName)

	if tmpCol, ok := alterCtx.changColDefMap[oCol.ColId]; ok {
		tmpCol.Name = newColName
		tmpCol.OriginName = newColNameOrigin
	}
	return pkAffected, nil
}

// buildColumnAndConstraint Build the changed new column definition, and check its column level integrity constraints,
// and check other table level constraints, such as primary keys, indexes, etc
func buildColumnAndConstraint(
	ctx CompilerContext,
	targetTableDef *plan.TableDef,
	oldCol *ColDef,
	specNewColumn *tree.ColumnTableDef,
	colType plan.Type,
) (*ColDef, error) {
	newColName := specNewColumn.Name.ColName()
	newColNameOrigin := specNewColumn.Name.ColNameOrigin()
	// Check if the new column name is valid and conflicts with internal hidden columns
	err := checkColumnNameValid(ctx.GetContext(), newColName)
	if err != nil {
		return nil, err
	}

	newCol := &ColDef{
		ColId:      oldCol.ColId,
		Seqnum:     oldCol.Seqnum,
		Primary:    oldCol.Primary,
		ClusterBy:  oldCol.ClusterBy,
		Name:       newColName,
		OriginName: newColNameOrigin,
		Typ:        colType,
		Alg:        plan.CompressType_Lz4,
	}
	defaultScope := make([]*ColDef, len(targetTableDef.Cols))
	for i, col := range targetTableDef.Cols {
		if strings.EqualFold(col.Name, oldCol.Name) {
			defaultScope[i] = newCol
		} else {
			defaultScope[i] = col
		}
	}
	for _, col := range targetTableDef.Cols {
		if err := validateLegacyCRC32GeneratedInputs(ctx.GetContext(), col.GetGeneratedCol().GetExpr(), defaultScope); err != nil {
			return nil, err
		}
	}

	preserved, err := charsetConversionExpressions(ctx, targetTableDef.Name, newColName, colType)
	if err != nil {
		return nil, err
	}
	buildColumnDefault := func() (*plan.Default, error) {
		if preserved != nil && preserved.defaultExpr != nil {
			return preserved.defaultExpr, nil
		}
		unchanged, err := unchangedCRC32ColumnClauses(ctx.GetContext(), oldCol, specNewColumn, colType, ctx.GetProcess())
		if err != nil {
			return nil, err
		}
		// CHANGE and MODIFY repeat the DEFAULT even for a rename or comment.
		// Preserve an unchanged folded historical JSON-to-DECIMAL literal when
		// lossless for the destination, or bind fresh and restore surviving
		// historical JSON-to-DECIMAL casts for non-folded defaults.
		bindCtx := ddlExpressionContext(ctx, ctx.GetContext())
		if unchanged.GetDefault() == nil {
			preservedDefault, err := preserveUnchangedFoldedJSONDecimalDefault(
				bindCtx,
				oldCol,
				specNewColumn,
				colType,
				ctx.GetProcess(),
				targetTableDef.Cols,
			)
			if err != nil {
				return nil, err
			}
			if preservedDefault != nil {
				return preservedDefault, nil
			}
		}
		defaultValue, err := buildDefaultExprWithColumns(
			bindCtx,
			specNewColumn,
			colType,
			ctx.GetProcess(),
			defaultScope,
			unchanged,
		)
		if err == nil && unchanged.GetDefault() == nil {
			restoreUnchangedJSONDecimalDefaultCasts(bindCtx, oldCol, specNewColumn, colType, defaultValue)
		}
		return defaultValue, err
	}

	// If the column null property is not specified, it defaults to allowing null
	hasNullFlag := false
	auto_incr := false
	hasDefaultValue := false
	for _, attr := range specNewColumn.Attributes {
		switch attribute := attr.(type) {
		case *tree.AttributePrimaryKey, *tree.AttributeKey:
			err = checkPrimaryKeyPartType(ctx.GetContext(), colType, newColName)
			if err != nil {
				return nil, err
			}
			// If the table already contains a primary key, an `ErrMultiplePriKey` error is reported
			if targetTableDef.Pkey != nil && targetTableDef.Pkey.PkeyColName != catalog.FakePrimaryKeyColName {
				return nil, moerr.NewErrMultiplePriKey(ctx.GetContext())
			} else if targetTableDef.ClusterBy != nil && targetTableDef.ClusterBy.Name != "" {
				return nil, moerr.NewNotSupported(ctx.GetContext(), "cluster by with primary key is not support")
			} else {
				targetTableDef.Pkey = &PrimaryKeyDef{
					Names:       []string{newColName},
					PkeyColName: newColName,
				}
				newCol.Primary = true
			}
		case *tree.AttributeComment:
			comment := attribute.CMT.String()
			if getNumOfCharacters(comment) > maxLengthOfColumnComment {
				return nil, moerr.NewInvalidInputf(ctx.GetContext(), "comment for column '%s' is too long", newColNameOrigin)
			}
			newCol.Comment = comment
		case *tree.AttributeAutoIncrement:
			auto_incr = true
			if !types.T(colType.GetId()).IsInteger() {
				return nil, moerr.NewNotSupported(ctx.GetContext(), "the auto_incr column is only support integer type now")
			}
			newCol.Typ.AutoIncr = true
		case *tree.AttributeUnique, *tree.AttributeUniqueKey:
			err = checkUniqueKeyPartType(ctx.GetContext(), colType, newColName)
			if err != nil {
				return nil, err
			}
			uniqueIndex := newAlterColumnUniqueIndex(targetTableDef, specNewColumn)

			indexDef, err := checkAddColumWithUniqueKey(ctx.GetContext(), targetTableDef, uniqueIndex)
			if err != nil {
				return nil, err
			}
			targetTableDef.Indexes = append(targetTableDef.Indexes, indexDef)
		case *tree.AttributeDefault:
			defaultValue, err := buildColumnDefault()
			if err != nil {
				return nil, err
			}
			newCol.Default = defaultValue
			hasDefaultValue = true
		case *tree.AttributeNull:
			defaultValue, err := buildColumnDefault()
			if err != nil {
				return nil, err
			}
			newCol.Default = defaultValue
			hasNullFlag = defaultValue.NullAbility
		case *tree.AttributeOnUpdate:
			if preserved != nil && preserved.onUpdate != nil {
				newCol.OnUpdate = preserved.onUpdate
			} else {
				newCol.OnUpdate, err = buildOnUpdate(ddlExpressionContext(ctx, ctx.GetProcess().Ctx), specNewColumn, colType, ctx.GetProcess())
				if err != nil {
					return nil, err
				}
			}
		case *tree.AttributeGeneratedAlways:
			if err := validateGeneratedColumnAttributes(ctx.GetContext(), specNewColumn); err != nil {
				return nil, err
			}
			var generatedCol *plan.GeneratedCol
			if preserved != nil && preserved.generated != nil {
				generatedCol = preserved.generated
			} else if crc32Preserved, handled, preserveErr := preserveLegacyCRC32Generated(ctx.GetContext(), oldCol, attribute, colType); handled {
				if preserveErr != nil {
					return nil, preserveErr
				}
				generatedCol = crc32Preserved
			} else {
				bindCtx := ddlExpressionContext(ctx, ctx.GetProcess().Ctx)
				generatedCol, err = buildGeneratedExpr(
					bindCtx,
					specNewColumn,
					colType,
					targetTableDef.Cols,
					ctx.GetProcess(),
				)
				// Repeating the definition for a comment or position change must
				// preserve its bound session settings. COPY checks the final
				// DEFAULT dependencies after all ALTER clauses have been applied.
				if old := oldCol.GeneratedCol; err == nil && old != nil && old.Expr != nil &&
					old.IsStored == generatedCol.IsStored && old.OriginString != "" &&
					old.OriginString == generatedCol.OriginString && sameGeneratedBindingType(oldCol.Typ, colType) &&
					(oldCol.Name == newColName && astContainsDefaultFunc(attribute.Expr) || hasLegacyJSONDecimalCast(old.Expr)) {
					// A renamed output still computes the same value. COPY's replay
					// checks the final input types and remaps column positions.
					generatedCol.Expr = DeepCopyExpr(old.Expr)
				}
				if err == nil {
					err = preserveLegacyTemporalGeneratedAssignment(bindCtx, oldCol.GeneratedCol, generatedCol, targetTableDef.Cols, targetTableDef.Cols)
				}
			}
			if err != nil {
				return nil, err
			}
			// Check for circular dependency (includes self-reference)
			if err := checkGeneratedColCycle(ctx.GetContext(), targetTableDef, oldCol.Name, generatedCol.Expr); err != nil {
				return nil, err
			}
			newCol.GeneratedCol = generatedCol
		case *tree.AttributeCharset, *tree.AttributeCollate:
			// Type metadata was resolved centrally before constructing the column.
		default:
			return nil, moerr.NewNotSupportedf(ctx.GetContext(), "unsupport column definition %v", attribute)
		}
	}
	// Attribute parsing above finalizes AutoIncr. Preserve the early representation
	// check before binding, but do not let COPY retain an illegal final dependency.
	for _, col := range targetTableDef.Cols {
		for _, owner := range []struct {
			subject string
			expr    *plan.Expr
		}{
			{"generated column", col.GetGeneratedCol().GetExpr()},
			{"default expression", col.GetDefault().GetExpr()},
		} {
			expr := owner.expr
			if !containsLegacyCRC32(expr) {
				continue
			}
			if err := validateLegacyCRC32ExprInputs(ctx.GetContext(), expr, defaultScope, owner.subject); err != nil {
				return nil, err
			}
			if owner.subject == "generated column" {
				if err := checkGeneratedExprReferences(ctx.GetContext(), expr, col.GetOriginCaseName(), defaultScope, make(map[int32]bool)); err != nil {
					return nil, err
				}
			}
		}
	}
	if newCol.GeneratedCol != nil {
		// Reject VIRTUAL generated columns as PRIMARY KEY
		if newCol.Primary && !newCol.GeneratedCol.IsStored {
			return nil, moerr.NewNotSupportedf(ctx.GetContext(),
				"defining a virtual generated column '%s' as primary key", newColNameOrigin)
		}
		// Generated columns preserve declared nullability but use no default expr for storage layer compatibility
		newCol.Default = &plan.Default{
			NullAbility:  getColumnNullAbility(specNewColumn),
			Expr:         nil,
			OriginString: "",
		}
	} else {
		if auto_incr && hasDefaultValue {
			return nil, moerr.NewErrInvalidDefault(ctx.GetContext(), newColNameOrigin)
		}
		if !hasDefaultValue {
			defaultValue, err := buildColumnDefault()
			if err != nil {
				return nil, err
			}
			newCol.Default = defaultValue
		}
		if exprReferencesColumn(newCol.Default.Expr, newColName, defaultScope) {
			return nil, moerr.NewInvalidInputf(ctx.GetContext(),
				"default expression for column '%s' cannot refer to itself", newColNameOrigin)
		}
	}

	if err = checkIndexedColumnTypeChange(ctx.GetContext(), targetTableDef, oldCol, newCol); err != nil {
		return nil, err
	}

	// If the column name of the table changes, it is necessary to check if it is associated
	// with the index key. If it is an index key column, column name replacement is required.
	if newColName != oldCol.Name {
		if err := requirePrefixIndexesRenameProtocol(
			ctx, targetTableDef.Indexes, oldCol.Name, newColName,
		); err != nil {
			return nil, err
		}
		for _, indexInfo := range targetTableDef.Indexes {
			for j, partCol := range indexInfo.Parts {
				if catalog.ResolveAlias(partCol) == oldCol.Name {
					if _, err := renameIndexPrefixLengthMetadata(indexInfo, oldCol.Name, newColName); err != nil {
						return nil, err
					}
					indexInfo.Parts[j] = newColName
					if catalog.IsAlias(partCol) {
						indexInfo.Parts[j] = catalog.CreateAlias(newColName)
					}
				}
			}
		}

		primaryKeyDef := targetTableDef.Pkey
		// The COPY schema may temporarily have no materialized key after DROP.
		if primaryKeyDef != nil {
			for j, partCol := range primaryKeyDef.Names {
				if partCol == oldCol.Name {
					primaryKeyDef.Names[j] = newColName
					if primaryKeyDef.PkeyColName == oldCol.Name {
						primaryKeyDef.PkeyColName = newColName
					}
					break
				}
			}
		}
	}

	if targetTableDef.Pkey != nil {
		for _, partCol := range targetTableDef.Pkey.Names {
			if partCol == newColName {
				markPrimaryKeyNotNull(newCol)
				break
			}
		}
	}

	if err = checkPriKeyConstraint(ctx.GetContext(), newCol, hasDefaultValue, hasNullFlag, targetTableDef.Pkey); err != nil {
		return nil, err
	}

	return newCol, nil
}

func checkIndexedColumnTypeChange(ctx context.Context, tableDef *plan.TableDef, oldCol, newCol *ColDef) error {
	if oldCol == nil || newCol == nil || oldCol.Name == "" ||
		(oldCol.Typ.Id == newCol.Typ.Id &&
			oldCol.Typ.Charset == newCol.Typ.Charset &&
			oldCol.Typ.CollationVersion == newCol.Typ.CollationVersion) {
		return nil
	}

	if tableDef != nil && tableDef.Pkey != nil {
		for _, partCol := range tableDef.Pkey.Names {
			if partCol == oldCol.Name || partCol == newCol.Name {
				if err := checkPrimaryKeyPartType(ctx, newCol.Typ, newCol.OriginName); err != nil {
					return err
				}
				break
			}
		}
	}

	if tableDef != nil {
		for _, indexInfo := range tableDef.Indexes {
			for _, partCol := range indexInfo.Parts {
				partCol = catalog.ResolveAlias(partCol)
				if partCol != oldCol.Name && partCol != newCol.Name {
					continue
				}

				if indexInfo.Unique {
					if err := checkUniqueKeyPartType(ctx, newCol.Typ, newCol.OriginName); err != nil {
						return err
					}
				}
				if isGeometryPlanType(&newCol.Typ) {
					return moerr.NewNotSupported(ctx, fmt.Sprintf("GEOMETRY column '%s' cannot be in index", newCol.OriginName))
				}
				if err := lowPrecisionKeyError(ctx, newCol.Typ.Id, newCol.OriginName, "secondary"); err != nil {
					return err
				}
				break
			}
		}
	}

	return nil
}

// Check if the column name is valid and conflicts with internal hidden columns
func checkColumnNameValid(ctx context.Context, colName string) error {
	if _, ok := catalog.InternalColumns[colName]; ok || catalog.IsAlias(colName) {
		return moerr.NewErrWrongColumnName(ctx, colName)
	}
	return nil
}

// updateClusterByInTableDef updates the logical key. COPY can have a
// partially built definition (for example, after DROP of a key member), so
// this does not require the old hidden column to exist.
func updateClusterByInTableDef(tableDef *TableDef, newColName, oldColName string) {
	oldKey := tableDef.ClusterBy.GetName()
	if oldKey == "" || oldColName == newColName {
		return
	}

	newKey := oldKey
	if util.JudgeIsCompositeClusterByColumn(oldKey) {
		members := util.SplitCompositeClusterByColumnName(oldKey)
		changed := false
		for i, name := range members {
			if name == oldColName {
				members[i] = newColName
				changed = true
			}
		}
		if changed {
			newKey = util.BuildCompositeClusterByColumnName(members)
		}
	} else if oldKey == oldColName {
		newKey = newColName
	}
	if newKey != oldKey {
		tableDef.ClusterBy = &plan.ClusterByDef{Name: newKey}
	}
}
