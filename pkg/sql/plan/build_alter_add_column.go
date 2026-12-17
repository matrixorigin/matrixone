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
	"math"
	"slices"
	"strings"

	"github.com/bytedance/sonic"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

// AddColumn will add a new column to the table.
func AddColumn(
	ctx CompilerContext,
	alterPlan *plan.AlterTable,
	spec *tree.AlterAddCol,
	alterCtx *AlterTableContext,
) error {

	tableDef := alterPlan.CopyTableDef

	if len(tableDef.Cols) == TableColumnCountLimit {
		return moerr.NewErrTooManyFields(ctx.GetContext())
	}

	specNewColumn := spec.Column
	// Check whether added column has existed.
	newColName := specNewColumn.Name.ColName()
	if col := FindColumn(tableDef.Cols, newColName); col != nil {
		return moerr.NewErrDupFieldName(ctx.GetContext(), newColName)
	}
	// same reservation as CREATE TABLE: these names are hidden by name in
	// external-scan star expansion and readers.
	if catalog.IsReservedExternalColName(newColName) {
		return moerr.NewInvalidInputf(ctx.GetContext(),
			"column name %s is reserved for external table scans", newColName)
	}

	colType, err := getTableDDLColumnType(ctx, specNewColumn, tableDef)
	if err != nil {
		return err
	}
	if err = applyColumnAttributesToType(ctx.GetContext(), &colType, specNewColumn.Attributes); err != nil {
		return err
	}
	// Preserve the supported declaration while retaining ADD's acceptance of
	// other charset declarations, as with CREATE TABLE.
	if !isEnumOrSetPlanType(&colType) {
		applyColumnCharset(&colType, specNewColumn.Attributes)
	}
	if err = checkTypeCapSize(ctx.GetContext(), &colType, newColName); err != nil {
		return err
	}
	newCol, err := buildAddColumnAndConstraint(ctx, alterPlan, specNewColumn, colType)
	if err != nil {
		return err
	}
	if err = handleAddColumnPosition(ctx.GetContext(), tableDef, newCol, spec.Position); err != nil {
		return err
	}

	for _, attr := range specNewColumn.Attributes {
		check, ok := attr.(*tree.AttributeCheckConstraint)
		if !ok {
			continue
		}
		if err := rejectWindowFunction(ctx, check.Expr); err != nil {
			return err
		}
		if err := appendCheckDef(ctx, tableDef, check.Name, check.Expr, slices.Index(tableDef.Cols, newCol), check.Enforced, nil); err != nil {
			return err
		}
		bound := tableDef.Checks[len(tableDef.Checks)-1]
		if exprReferencesColumn(bound.Check, newCol.Name, tableDef.Cols) {
			if alterCtx.inlineChecks == nil {
				alterCtx.inlineChecks = make(map[string]*plan.CheckDef)
			}
			alterCtx.inlineChecks[newCol.Name] = bound
		}
	}

	if !newCol.Default.NullAbility && len(newCol.Default.OriginString) == 0 {
		alterCtx.alterColMap[newCol.Name] = selectExpr{
			sexprType: exprConstValue,
			sexprStr:  buildNotNullColumnVal(newCol),
		}
	}

	return nil
}

// checkModifyNewColumn Check the position information of the newly formed column and place the new column in the target location
func handleAddColumnPosition(ctx context.Context, tableDef *TableDef, newCol *ColDef, pos *tree.ColumnPosition) error {
	if pos != nil && pos.Typ != tree.ColumnPositionNone {
		targetPos, err := findPositionRelativeColumn(ctx, tableDef.Cols, pos)
		if err != nil {
			return err
		}
		tableDef.Cols = append(tableDef.Cols[:targetPos], append([]*ColDef{newCol}, tableDef.Cols[targetPos:]...)...)
		// Remap ColPos in all generated column expressions after the insertion
		remapGeneratedColExprsAfterInsert(tableDef, int32(targetPos))
	} else {
		tableDef.Cols = append(tableDef.Cols, newCol)
	}
	return nil
}

func buildAddColumnAndConstraint(ctx CompilerContext, alterPlan *plan.AlterTable, specNewColumn *tree.ColumnTableDef, colType plan.Type) (*ColDef, error) {
	newColName := specNewColumn.Name.ColName()
	newColNameOrigin := specNewColumn.Name.ColNameOrigin()
	// Check if the new column name is valid and conflicts with internal hidden columns
	err := checkColumnNameValid(ctx.GetContext(), newColName)
	if err != nil {
		return nil, err
	}

	newCol := &ColDef{
		ColId: math.MaxUint64,
		//Primary: originalCol.Primary,
		//NotNull:  originalCol.NotNull,
		//Default:  originalCol.Default,
		//Comment:  originalCol.Comment,
		//OnUpdate: originalCol.OnUpdate,
		Name:       newColName,
		OriginName: newColNameOrigin,
		Typ:        colType,
		Alg:        plan.CompressType_Lz4,
	}

	hasDefaultValue := false
	auto_incr := false
	for _, attr := range specNewColumn.Attributes {
		switch attribute := attr.(type) {
		case *tree.AttributePrimaryKey, *tree.AttributeKey:
			err = checkPrimaryKeyPartType(ctx.GetContext(), colType, newColName)
			if err != nil {
				return nil, err
			}
			// If the table already contains a primary key, an `ErrMultiplePriKey` error is reported
			if alterPlan.CopyTableDef.Pkey != nil && alterPlan.CopyTableDef.Pkey.PkeyColName != catalog.FakePrimaryKeyColName {
				return nil, moerr.NewErrMultiplePriKey(ctx.GetContext())
			} else if alterPlan.CopyTableDef.ClusterBy != nil && alterPlan.CopyTableDef.ClusterBy.Name != "" {
				return nil, moerr.NewNotSupported(ctx.GetContext(), "cluster by with primary key is not support")
			} else {
				alterPlan.CopyTableDef.Pkey = &PrimaryKeyDef{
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
			uniqueIndex := &tree.UniqueIndex{
				KeyParts: []*tree.KeyPart{{ColName: specNewColumn.Name}},
			}

			constrNames := map[string]bool{}
			// Check not empty constraint name whether is duplicated.
			for _, idx := range alterPlan.CopyTableDef.Indexes {
				nameLower := sqlcompat.ToLower(idx.IndexName)
				constrNames[nameLower] = true
			}
			// set empty constraint names(index and unique index)
			setEmptyUniqueIndexName(constrNames, uniqueIndex)

			indexDef, err := checkAddColumWithUniqueKey(ctx.GetContext(), alterPlan.CopyTableDef, uniqueIndex)
			if err != nil {
				return nil, err
			}
			alterPlan.CopyTableDef.Indexes = append(alterPlan.CopyTableDef.Indexes, indexDef)
		//case *tree.AttributeDefault, *tree.AttributeNull:
		//	defaultValue, err := buildDefaultExpr(specNewColumn, colType, ctx.GetProcess())
		//	if err != nil {
		//		return nil, err
		//	}
		//	newCol.Default = defaultValue
		//	hasDefaultValue = true
		case *tree.AttributeOnUpdate:
			onUpdateExpr, err := buildOnUpdate(specNewColumn, colType, ctx.GetProcess())
			if err != nil {
				return nil, err
			}
			newCol.OnUpdate = onUpdateExpr
		case *tree.AttributeGeneratedAlways:
			generatedCol, err := buildGeneratedExpr(specNewColumn, colType, alterPlan.CopyTableDef.Cols, ctx.GetProcess(), nil)
			if err != nil {
				return nil, err
			}
			newCol.GeneratedCol = generatedCol
			//default:
			//	return nil, moerr.NewNotSupported(ctx.GetContext(), "unsupport column definition %v", attribute)
		}
	}

	if newCol.GeneratedCol != nil {
		// Generated columns preserve declared nullability but use no default expr for storage layer compatibility
		newCol.Default = &plan.Default{
			NullAbility:  getColumnNullAbility(specNewColumn),
			Expr:         nil,
			OriginString: "",
		}
	} else {
		defaultValue, err := buildDefaultExpr(specNewColumn, colType, ctx.GetProcess())
		if err != nil {
			return nil, err
		}
		newCol.Default = defaultValue

		hasDefaultValue = defaultValue.Expr != nil
		if auto_incr && hasDefaultValue {
			return nil, moerr.NewErrInvalidDefault(ctx.GetContext(), newColNameOrigin)
		}
	}
	return newCol, nil
}

// checkTypeCapSize check type for add single column.
func checkTypeCapSize(ctx context.Context, ty *plan.Type, name string) error {
	if ty.Id == int32(types.T_char) ||
		ty.Id == int32(types.T_varchar) ||
		ty.Id == int32(types.T_binary) ||
		ty.Id == int32(types.T_varbinary) {
		if ty.GetWidth() > types.MaxStringSize {
			return moerr.NewInvalidInputf(
				ctx,
				"string width (%d) is too long",
				ty.GetWidth(),
			)
		}
	}

	if ty.Id == int32(types.T_array_float32) ||
		ty.Id == int32(types.T_array_float64) {
		if ty.GetWidth() > types.MaxArrayDimension {
			return moerr.NewInvalidInputf(
				ctx,
				"vector width (%d) is too long",
				ty.GetWidth(),
			)
		}
	}
	return nil
}

func checkPrimaryKeyPartType(ctx context.Context, colType plan.Type, columnName string) error {
	if colType.GetId() == int32(types.T_blob) {
		return moerr.NewNotSupported(ctx, "blob type in primary key")
	}
	if colType.GetId() == int32(types.T_text) {
		return moerr.NewNotSupported(ctx, "text type in primary key")
	}
	if colType.GetId() == int32(types.T_datalink) {
		return moerr.NewNotSupported(ctx, "datalink type in primary key")
	}
	if colType.GetId() == int32(types.T_json) {
		return moerr.NewNotSupported(ctx, fmt.Sprintf("JSON column '%s' cannot be in primary key", columnName))
	}
	if types.T(colType.GetId()).IsArrayRelate() {
		return moerr.NewNotSupported(ctx, fmt.Sprintf("VECTOR column '%s' cannot be in primary key", columnName))
	}
	if isEnumPlanType(&colType) {
		return moerr.NewNotSupported(ctx, fmt.Sprintf("ENUM column '%s' cannot be in primary key", columnName))
	}
	if isSetPlanType(&colType) {
		return moerr.NewNotSupported(ctx, fmt.Sprintf("SET column '%s' cannot be in primary key", columnName))
	}
	if isGeometryPlanType(&colType) {
		return moerr.NewNotSupported(ctx, fmt.Sprintf("GEOMETRY column '%s' cannot be in primary key", columnName))
	}
	return nil
}

func checkUniqueKeyPartType(ctx context.Context, colType plan.Type, columnName string) error {
	if colType.GetId() == int32(types.T_blob) {
		return moerr.NewNotSupported(ctx, "blob type in primary key")
	}
	if colType.GetId() == int32(types.T_text) {
		return moerr.NewNotSupported(ctx, "text type in primary key")
	}
	if colType.GetId() == int32(types.T_datalink) {
		return moerr.NewNotSupported(ctx, "datalink type in primary key")
	}
	if colType.GetId() == int32(types.T_json) {
		return moerr.NewNotSupported(ctx, fmt.Sprintf("JSON column '%s' cannot be in primary key", columnName))
	}
	if isSetPlanType(&colType) {
		return moerr.NewNotSupported(ctx, fmt.Sprintf("SET column '%s' cannot be in unique index", columnName))
	}
	if isGeometryPlanType(&colType) {
		return moerr.NewNotSupported(ctx, fmt.Sprintf("GEOMETRY column '%s' cannot be in unique index", columnName))
	}
	return nil
}

func checkAddColumWithUniqueKey(ctx context.Context, tableDef *TableDef, uniKey *tree.UniqueIndex) (*plan.IndexDef, error) {
	indexName := uniKey.GetIndexName()
	if strings.EqualFold(indexName, PrimaryKeyName) {
		return nil, moerr.NewErrWrongNameForIndex(ctx, indexName)
	}

	indexTableName, err := util.BuildIndexTableName(ctx, true)
	if err != nil {
		return nil, err
	}

	indexParts := make([]string, 0)
	for _, keyPart := range uniKey.KeyParts {
		name := keyPart.ColName.ColName()
		indexParts = append(indexParts, name)
	}
	if len(indexParts) > MaxKeyParts {
		return nil, moerr.NewErrTooManyKeyParts(ctx, MaxKeyParts)
	}

	indexDef := &plan.IndexDef{
		IndexName:      indexName,
		Unique:         true,
		Parts:          indexParts,
		IndexTableName: indexTableName,
		TableExist:     true,
		Comment:        "",
	}

	if uniKey.IndexOption != nil {
		indexDef.Comment = uniKey.IndexOption.Comment
	}
	return indexDef, nil
}

// findPositionRelativeColumn returns a position relative to the position of the add/modify/change column.
func findPositionRelativeColumn(
	ctx context.Context,
	cols []*ColDef,
	pos *tree.ColumnPosition,
) (int, error) {
	position := len(cols)
	// gets the position of the column, which defaults to the length of the column indicating appending.
	if pos == nil {
		return position, nil
	}
	if pos.Typ == tree.ColumnPositionFirst {
		position = 0
	} else if pos.Typ == tree.ColumnPositionAfter {
		relcolIndex := -1
		for i, col := range cols {
			if col.Name == pos.RelativeColumn.ColName() {
				relcolIndex = i
				break
			}
		}
		if relcolIndex == -1 {
			return -1, moerr.NewBadFieldError(
				ctx,
				pos.RelativeColumn.ColNameOrigin(),
				"Columns Set",
			)
		}
		// the insertion position is after the above column.
		position = relcolIndex + 1
	}
	return position, nil
}

// DropColumn removes the column and its COPY source mapping.
func DropColumn(
	ctx CompilerContext,
	alterPlan *plan.AlterTable,
	colName string,
	alterCtx *AlterTableContext,
) error {

	tableDef := alterPlan.CopyTableDef
	// Check whether original column has existed.
	column := FindColumn(tableDef.Cols, colName)
	if column == nil || column.Hidden {
		return moerr.NewErrCantDropFieldOrKey(ctx.GetContext(), colName)
	}

	if err := alterCtx.checkInlineCheckDependency(ctx.GetContext(), column); err != nil {
		return err
	}

	// We only support dropping column with single-value none Primary Key index covered now.
	if err := handleDropColumnWithIndex(ctx.GetContext(), colName, tableDef); err != nil {
		return err
	}
	if err := handleDropColumnWithPrimaryKey(ctx.GetContext(), colName, tableDef); err != nil {
		return err
	}
	// Check the column with foreign key.
	if err := checkDropColumnWithForeignKey(ctx, tableDef, column); err != nil {
		return err
	}
	if err := checkVisibleColumnCnt(ctx.GetContext(), tableDef, 0, 1); err != nil {
		return err
	}

	if err := checkColumnWithGeneratedDependency(ctx.GetContext(), tableDef, colName); err != nil {
		return err
	}

	if err := handleDropColumnPosition(ctx.GetContext(), tableDef, column); err != nil {
		return err
	}

	if err := handleDropColumnWithClusterBy(ctx.GetContext(), tableDef, column); err != nil {
		return err
	}

	delete(alterCtx.alterColMap, colName)
	delete(alterCtx.changColDefMap, column.ColId)
	return nil
}

func checkVisibleColumnCnt(ctx context.Context, tblInfo *TableDef, addCount, dropCount int) error {
	visibleColumCnt := 0
	for _, column := range tblInfo.Cols {
		if !column.Hidden {
			visibleColumCnt++
		}
	}
	if visibleColumCnt+addCount > dropCount {
		return nil
	}
	if len(tblInfo.Cols)-visibleColumCnt > 0 {
		// There are only invisible columns.
		return moerr.NewErrTableMustHaveColumns(ctx)
	}
	return moerr.NewErrCantRemoveAllFields(ctx)
}

// dropIndexColumnPart removes the key and its associated direction and
// prefix metadata. The implicit primary-key alias has no direction.
func dropIndexColumnPart(index *IndexDef, colName string) error {
	isDropped := func(part string) bool {
		return catalog.ResolveAlias(part) == colName
	}
	if !slices.ContainsFunc(index.Parts, isDropped) {
		return nil
	}

	algoParams := []byte(index.IndexAlgoParams)
	orderValue, orderErr := sonic.Get(algoParams, catalog.IndexAlgoParamKeyPartOrder)
	_, legacyPrefixErr := sonic.Get(algoParams, catalog.IndexAlgoParamPrefixLengths)
	_, prefixErr := sonic.Get(algoParams, catalog.IndexAlgoParamPrefixLengthsV2)
	if orderErr == nil || legacyPrefixErr == nil || prefixErr == nil {
		params, err := catalog.IndexParamsStringToMap(index.IndexAlgoParams)
		if err != nil {
			return err
		}
		if orderErr == nil {
			order, err := orderValue.StrictString()
			if err != nil {
				return err
			}
			surviving := make([]byte, 0, len(order))
			ordinal := 0
			for _, part := range index.Parts {
				if catalog.IsAlias(part) {
					continue
				}
				if !isDropped(part) {
					direction := byte('A')
					if ordinal < len(order) {
						direction = order[ordinal]
					}
					surviving = append(surviving, direction)
				}
				ordinal++
			}
			if len(surviving) == 0 {
				delete(params, catalog.IndexAlgoParamKeyPartOrder)
			} else {
				params[catalog.IndexAlgoParamKeyPartOrder] = string(surviving)
			}
		}
		if legacyPrefixErr == nil || prefixErr == nil {
			prefixes, err := catalog.IndexPrefixLengthsFromParamsWithError(index.IndexAlgoParams)
			if err != nil {
				return err
			}
			for name := range prefixes {
				if sqlcompat.EqualFold(name, colName) {
					delete(prefixes, name)
				}
			}
			if err := catalog.SetIndexPrefixLengthsInParamMap(params, prefixes); err != nil {
				return err
			}
		}
		sessionVars, err := catalog.IndexParamsSessionVars(index.IndexAlgoParams)
		if err != nil {
			return err
		}
		if len(params) == 0 && len(sessionVars) == 0 {
			index.IndexAlgoParams = ""
		} else {
			index.IndexAlgoParams, err = catalog.IndexParamsMapToJsonStringWithSessionVars(params, sessionVars)
			if err != nil {
				return err
			}
		}
	}
	index.Parts = RemoveIf(index.Parts, isDropped)
	return nil
}

func handleDropColumnWithIndex(ctx context.Context, colName string, tbInfo *TableDef) error {
	for i := 0; i < len(tbInfo.Indexes); i++ {
		index := tbInfo.Indexes[i]
		if err := dropIndexColumnPart(index, colName); err != nil {
			return err
		}

		dropIndex := len(index.Parts) == 0
		if !index.Unique {
			algo := catalog.ToLower(index.IndexAlgo)
			switch algo {
			case catalog.MoIndexDefaultAlgo.ToString(), catalog.MoIndexBTreeAlgo.ToString(), catalog.MoIndexRTreeAlgo.ToString():
				// Remove regular secondary indexes left with only an implicit key.
				if len(index.Parts) == 1 {
					part := index.Parts[0]
					dropIndex = catalog.IsAlias(part) || part == catalog.FakePrimaryKeyColName || part == catalog.CPrimaryKeyColName
				}
			case catalog.MOIndexMasterAlgo.ToString():
			default:
				// Plugin-registered indexes may span multiple hidden IndexDefs.
				p, ok := indexplugin.Get(algo)
				if !ok {
					continue
				}
				if hooks, ok := p.Plan().(planplugin.AlterColumnHooks); ok {
					affected, err := hooks.HandleAlterDropColumn(tbInfo, index, colName)
					if err != nil {
						return err
					}
					dropIndex = dropIndex || affected
				}
				if dropIndex {
					// Some members of this logical index may already have been visited.
					remaining := tbInfo.Indexes[:0]
					next := 0
					for j, def := range tbInfo.Indexes {
						if def.IndexName != index.IndexName {
							remaining = append(remaining, def)
							if j < i {
								next++
							}
						}
					}
					tbInfo.Indexes = remaining
					i = next - 1
				}
				continue
			}
		}
		if dropIndex {
			tbInfo.Indexes = slices.Delete(tbInfo.Indexes, i, i+1)
			i--
		}
	}
	return nil
}

func handleDropColumnWithPrimaryKey(ctx context.Context, colName string, tbInfo *TableDef) error {
	if tbInfo.Pkey == nil || tbInfo.Pkey.PkeyColName == catalog.FakePrimaryKeyColName {
		return nil
	} else {
		tbInfo.Pkey.Names = RemoveIf[string](tbInfo.Pkey.Names, func(t string) bool {
			return t == colName
		})

		if len(tbInfo.Pkey.Names) == 0 {
			tbInfo.Pkey = nil
		} else if len(tbInfo.Pkey.Names) == 1 {
			tbInfo.Pkey.PkeyColName = tbInfo.Pkey.Names[0]
			for _, coldef := range tbInfo.Cols {
				if coldef.Name == tbInfo.Pkey.PkeyColName {
					coldef.Primary = true
					break
				}
			}
		}

		return nil
	}
}

func checkDropColumnWithForeignKey(ctx CompilerContext, tbInfo *TableDef, targetCol *ColDef) error {
	colName := targetCol.Name
	for _, fkInfo := range tbInfo.Fkeys {
		for _, colId := range fkInfo.Cols {
			referCol := FindColumnByColId(tbInfo.Cols, colId)
			if referCol == nil {
				continue
			}
			if referCol.Name == colName {
				return moerr.NewErrFkColumnCannotDrop(ctx.GetContext(), colName, fkInfo.Name)
			}
		}
	}

	for _, referredTblId := range tbInfo.RefChildTbls {
		_, refTableDef, err := ctx.ResolveById(referredTblId, nil)
		if err != nil {
			return err
		}
		if refTableDef == nil {
			return moerr.NewInternalErrorf(ctx.GetContext(), "The reference foreign key table %d does not exist", referredTblId)
		}
		for _, referredFK := range refTableDef.Fkeys {
			if referredFK.ForeignTbl == tbInfo.TblId {
				for i := 0; i < len(referredFK.Cols); i++ {
					if referredFK.ForeignCols[i] == targetCol.ColId {
						return moerr.NewErrFkColumnCannotDropChild(ctx.GetContext(), colName, referredFK.Name, refTableDef.Name)
					}
				}
			}
		}
	}
	return nil
}

// handleDropColumnPosition removes the column from the table definition and
// remaps ColPos references in generated column expressions.
func handleDropColumnPosition(ctx context.Context, tableDef *TableDef, col *ColDef) error {
	// Find the position of the column being dropped BEFORE removing it
	dropPos := int32(-1)
	for i, c := range tableDef.Cols {
		if c.Name == col.Name {
			dropPos = int32(i)
			break
		}
	}
	tableDef.Cols = RemoveIf[*ColDef](tableDef.Cols, func(t *ColDef) bool {
		return t.Name == col.Name
	})
	if dropPos >= 0 {
		remapGeneratedColExprsAfterDrop(tableDef, dropPos)
	}
	return nil
}

// handleDropColumnWithClusterBy Process the cluster by table. If the cluster by key name is deleted, proceed with the process
func handleDropColumnWithClusterBy(ctx context.Context, copyTableDef *TableDef, originCol *ColDef) error {
	if copyTableDef.ClusterBy != nil && copyTableDef.ClusterBy.Name != "" {
		clusterBy := copyTableDef.ClusterBy
		var clNames []string
		if util.JudgeIsCompositeClusterByColumn(clusterBy.Name) {
			clNames = util.SplitCompositeClusterByColumnName(clusterBy.Name)
		} else {
			clNames = []string{clusterBy.Name}
		}
		clNames = RemoveIf[string](clNames, func(t string) bool {
			return t == originCol.Name
		})

		if len(clNames) == 0 {
			copyTableDef.ClusterBy = nil
		} else if len(clNames) == 1 {
			copyTableDef.ClusterBy = &plan.ClusterByDef{
				Name: clNames[0],
			}
		} else {
			clusterByColName := util.BuildCompositeClusterByColumnName(clNames)
			copyTableDef.ClusterBy = &plan.ClusterByDef{
				Name: clusterByColName,
			}
		}
	}
	return nil
}

// shiftColPosInExpr adjusts ColRef.ColPos values in a generated column expression.
// All positions >= threshold are shifted by delta (+1 for insert, -1 for drop).
func shiftColPosInExpr(expr *plan.Expr, threshold int32, delta int32) {
	if expr == nil {
		return
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		if e.Col.RelPos == 0 && e.Col.ColPos >= threshold {
			e.Col.ColPos += delta
		}
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			shiftColPosInExpr(arg, threshold, delta)
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			shiftColPosInExpr(item, threshold, delta)
		}
	}
}

// remapGeneratedColExprsAfterInsert adjusts all generated column expressions
// after a new column is inserted at insertPos. ColPos >= insertPos shift up by 1.
// The newly inserted column's own expression (if any) is also adjusted.
func remapGeneratedColExprsAfterInsert(tableDef *TableDef, insertPos int32) {
	for _, col := range tableDef.Cols {
		if col.GeneratedCol != nil && col.GeneratedCol.Expr != nil {
			shiftColPosInExpr(col.GeneratedCol.Expr, insertPos, 1)
		}
	}
}

// remapGeneratedColExprsAfterDrop adjusts all generated column expressions
// after a column is removed from dropPos. ColPos > dropPos shift down by 1.
func remapGeneratedColExprsAfterDrop(tableDef *TableDef, dropPos int32) {
	for _, col := range tableDef.Cols {
		if col.GeneratedCol != nil && col.GeneratedCol.Expr != nil {
			shiftColPosInExpr(col.GeneratedCol.Expr, dropPos+1, -1)
		}
	}
}

// A move preserves the identity of the moved column and shifts only the
// intervening ordinals. Treating it as DROP plus ADD loses that identity.
func remapGeneratedColExprsAfterMove(tableDef *TableDef, from, to int32) {
	if from == to {
		return
	}
	for _, col := range tableDef.Cols {
		_ = visitPlanExprTree(col.GetGeneratedCol().GetExpr(), func(expr *plan.Expr) error {
			if ref := expr.GetCol(); ref != nil && ref.RelPos == 0 {
				switch {
				case ref.ColPos == from:
					ref.ColPos = to
				case from < ref.ColPos && ref.ColPos <= to:
					ref.ColPos--
				case to <= ref.ColPos && ref.ColPos < from:
					ref.ColPos++
				}
			}
			return nil
		})
	}
}

// checkColumnWithGeneratedDependency checks if the column is referenced
// by any generated column expression. If so, the operation is rejected.
func checkColumnWithGeneratedDependency(ctx context.Context, tableDef *TableDef, colName string) error {
	for _, col := range tableDef.Cols {
		if col.GeneratedCol != nil && col.GeneratedCol.Expr != nil {
			if exprReferencesColumn(col.GeneratedCol.Expr, colName, tableDef.Cols) {
				return moerr.NewInvalidInputf(ctx,
					"Cannot modify column '%s': generated column '%s' depends on it", colName, col.Name)
			}
		}
	}
	return nil
}

// exprReferencesColumn checks if a plan expression references a column by name.
func exprReferencesColumn(expr *plan.Expr, colName string, cols []*ColDef) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		if e.Col != nil && e.Col.RelPos == 0 && e.Col.ColPos >= 0 && int(e.Col.ColPos) < len(cols) {
			return sqlcompat.EqualFold(cols[e.Col.ColPos].Name, colName)
		}
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			if exprReferencesColumn(arg, colName, cols) {
				return true
			}
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			if exprReferencesColumn(item, colName, cols) {
				return true
			}
		}
	case *plan.Expr_Lit, *plan.Expr_Max, *plan.Expr_Vec:
		// Leaf nodes – nothing to recurse into.
	}
	return false
}

// checkGeneratedColCycle detects circular dependencies when a column is changed
// to a generated column. It checks whether the expression transitively references
// the target column through other generated columns.
func checkGeneratedColCycle(ctx context.Context, tableDef *TableDef, targetColName string, expr *plan.Expr) error {
	visited := make(map[string]bool)
	return checkCycleHelper(ctx, tableDef, targetColName, expr, visited)
}

func checkCycleHelper(ctx context.Context, tableDef *TableDef, targetColName string, expr *plan.Expr, visited map[string]bool) error {
	if expr == nil {
		return nil
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		pos := int(e.Col.ColPos)
		if pos < len(tableDef.Cols) {
			refColName := tableDef.Cols[pos].Name
			if sqlcompat.EqualFold(refColName, targetColName) {
				return moerr.NewInvalidInputf(ctx, "generated column '%s' has a circular dependency", targetColName)
			}
			if !visited[refColName] {
				visited[refColName] = true
				refCol := tableDef.Cols[pos]
				if refCol.GeneratedCol != nil && refCol.GeneratedCol.Expr != nil {
					return checkCycleHelper(ctx, tableDef, targetColName, refCol.GeneratedCol.Expr, visited)
				}
			}
		}
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			if err := checkCycleHelper(ctx, tableDef, targetColName, arg, visited); err != nil {
				return err
			}
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			if err := checkCycleHelper(ctx, tableDef, targetColName, item, visited); err != nil {
				return err
			}
		}
	case *plan.Expr_Lit, *plan.Expr_Max, *plan.Expr_Vec:
		// Leaf nodes – nothing to recurse into.
	}
	return nil
}

//----------------------------------------------------------------------------------------------------------------------
/*
// SetDefaultValue sets the default value of the column.
func SetDefaultValue(ctx context.Context, col *table.Column, option *ast.ColumnOption) (bool, error) {
	hasDefaultValue := false
	value, isSeqExpr, err := getDefaultValue(ctx, col, option)
	if err != nil {
		return false, errors.Trace(err)
	}
	if isSeqExpr {
		if err := checkSequenceDefaultValue(col); err != nil {
			return false, errors.Trace(err)
		}
		col.DefaultIsExpr = isSeqExpr
	}

	if hasDefaultValue, value, err = checkColumnDefaultValue(ctx, col, value); err != nil {
		return hasDefaultValue, errors.Trace(err)
	}
	value, err = convertTimestampDefaultValToUTC(ctx, value, col)
	if err != nil {
		return hasDefaultValue, errors.Trace(err)
	}
	err = setDefaultValueWithBinaryPadding(col, value)
	if err != nil {
		return hasDefaultValue, errors.Trace(err)
	}
	return hasDefaultValue, nil
}

func setDefaultValueWithBinaryPadding(col *table.Column, value interface{}) error {
	err := col.SetDefaultValue(value)
	if err != nil {
		return err
	}
	// https://dev.mysql.com/doc/refman/8.0/en/binary-varbinary.html
	// Set the default value for binary type should append the paddings.
	if value != nil {
		if col.GetType() == mysql.TypeString && types.IsBinaryStr(&col.FieldType) && len(value.(string)) < col.GetFlen() {
			padding := make([]byte, col.GetFlen()-len(value.(string)))
			col.DefaultValue = string(append([]byte(col.DefaultValue.(string)), padding...))
		}
	}
	return nil
}

// checkColumnDefaultValue checks the default value of the column.
// In non-strict SQL mode, if the default value of the column is an empty string, the default value can be ignored.
// In strict SQL mode, TEXT/BLOB/JSON can't have not null default values.
// In NO_ZERO_DATE SQL mode, TIMESTAMP/DATE/DATETIME type can't have zero date like '0000-00-00' or '0000-00-00 00:00:00'.
func checkColumnDefaultValue(ctx CompilerContext, col *table.Column, colType plan.Type, value interface{}) (bool, interface{}, error) {
	hasDefaultValue := true

	hasStrictMode := false
	hasNoZeroDateMode := false

	mode, err := ctx.ResolveVariable("sql_mode", true, false)
	if err == nil {
		if modeStr, ok := mode.(string); ok {
			if strings.Contains(modeStr, "STRICT_TRANS_TABLES") || strings.Contains(modeStr, "STRICT_ALL_TABLES") {
				hasStrictMode = true
			}

			if strings.Contains(modeStr, "NO_ZERO_DATE") {
				hasNoZeroDateMode = true
			}
		}
	}

	if value != nil && (colType.Id == int32(types.T_json) || colType.Id == int32(types.T_blob)) {
		// In non-strict SQL mode.
		if !hasStrictMode && value == "" {
			if colType.Id == int32(types.T_blob) {
				// The TEXT/BLOB default value can be ignored.
				hasDefaultValue = false
			}
			// In non-strict SQL mode, if the column type is json and the default value is null, it is initialized to an empty array.
			if colType.Id == int32(types.T_json) {
				value = `null`
			}
			return hasDefaultValue, value, nil
		}
		// In strict SQL mode or default value is not an empty string.
		return hasDefaultValue, value, moerr.NewErrBlobCantHaveDefault(ctx.GetContext(), col.Name)
	}

	if value != nil && hasNoZeroDateMode && hasStrictMode && IsTypeTime(types.T(colType.Id)) {
		if vv, ok := value.(string); ok {
			timeValue, err := expression.GetTimeValue(ctx, vv, col.GetType(), col.GetDecimal(), nil)
			if err != nil {
				return hasDefaultValue, value, errors.Trace(err)
			}
			if timeValue.GetMysqlTime().CoreTime() == types.ZeroCoreTime {
				return hasDefaultValue, value, moerr.NewErrInvalidDefault(ctx.GetContext(), col.Name)
			}
		}
	}
	return hasDefaultValue, value, nil
}

// IsTypeTime return a boolean value
// whether the typ is time type like datetime, date or timestamp.
func IsTypeTime(typ types.T) bool {
	return typ == types.T_datetime || typ == types.T_date || typ == types.T_timestamp
}
*/
