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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func applyAlterColumnType(ctx context.Context, table *TableDef, typ *Type, attrs []tree.ColumnAttribute) error {
	if err := applyColumnAttributesToType(ctx, typ, attrs); err != nil {
		return err
	}
	if !isEnumOrSetPlanType(typ) && !applyColumnCharset(typ, attrs) {
		return moerr.NewNotSupported(ctx, "only utf8mb4 and utf8mb4_bin are supported on CHAR, VARCHAR and TEXT columns")
	}
	applyAlterTextDefault(ctx, table, typ, attrs)
	return nil
}

func updateNewColumnInTableDef(
	cctx CompilerContext,
	tableDef *TableDef,
	oCol *ColDef,
	nColSpec *tree.ColumnTableDef,
	nPos *tree.ColumnPosition,
	resolved *Type,
	copyMode bool,
	pendingIndexes []*plan.IndexDef,
) error {
	ctx := cctx.GetContext()

	var nTy Type
	var err error
	if resolved != nil {
		nTy = *resolved
	} else {
		nTy, err = getTableDDLColumnType(cctx, nColSpec, tableDef)
		if err != nil {
			return err
		}
		if err = applyAlterColumnType(ctx, tableDef, &nTy, nColSpec.Attributes); err != nil {
			return err
		}
	}

	if err = checkTypeCapSize(ctx, &nTy, nColSpec.Name.ColName()); err != nil {
		return err
	}

	// check if the type of the new column is compatible with the old column
	if err = checkChangeTypeCompatible(ctx, &oCol.Typ, &nTy); err != nil {
		return err
	}

	nCol, err := buildColumnAndConstraint(cctx, tableDef, oCol, nColSpec, nTy, copyMode, pendingIndexes)
	if err != nil {
		return err
	}

	// Check new column foreign key constraints
	if err = checkAlterChildColumnType(cctx, tableDef, oCol, nCol); err != nil {
		return err
	}

	if err = modifyColPosition(ctx, tableDef, oCol, nCol, nPos); err != nil {
		return err
	}

	// Update the detached COPY definition before clone and dedup decisions.
	// CHANGE has not renamed the index parts yet.
	if copyMode {
		version, changed := changedTextWeightIndexes(tableDef, oCol.Name, nTy, columnCollationAttribute(nColSpec.Attributes))
		for _, idx := range changed {
			if err := setTextWeightVersion(idx, version); err != nil {
				return err
			}
		}
	}
	return nil
}

// ModifyColumn Can change a column definition but not its name.
// More convenient than CHANGE to change a column definition without renaming it.
// With FIRST or AFTER, can reorder columns.
func ModifyColumn(
	cctx CompilerContext,
	alterPlan *plan.AlterTable,
	spec *tree.AlterTableModifyColumnClause,
	pendingIndexes ...*plan.IndexDef,
) error {
	return modifyColumn(cctx, alterPlan, spec, nil, pendingIndexes)
}

func modifyColumn(
	cctx CompilerContext,
	alterPlan *plan.AlterTable,
	spec *tree.AlterTableModifyColumnClause,
	resolved *Type,
	pendingIndexes []*plan.IndexDef,
) error {
	tableDef := alterPlan.CopyTableDef
	nColSpec := spec.NewColumn
	nPos := spec.Position
	nColName := nColSpec.Name.ColName()

	// Check whether added column has existed.
	oCol := FindColumn(tableDef.Cols, nColName)
	if oCol == nil || oCol.Hidden {
		return moerr.NewBadFieldError(
			cctx.GetContext(),
			nColSpec.Name.ColNameOrigin(),
			alterPlan.TableDef.Name,
		)
	}

	redefinesGenerated := oCol.GeneratedCol != nil && slices.ContainsFunc(nColSpec.Attributes, func(attr tree.ColumnAttribute) bool {
		_, ok := attr.(*tree.AttributeGeneratedAlways)
		return ok
	})
	if !redefinesGenerated {
		if err := checkColumnWithGeneratedDependency(cctx.GetContext(), tableDef, nColName); err != nil {
			return err
		}
	}

	return updateNewColumnInTableDef(cctx, tableDef, oCol, nColSpec, nPos, resolved, alterPlan.AlgorithmType == plan.AlterTable_COPY, pendingIndexes)
}

// modifyColPosition Check the position information of the newly formed column
// and place the new column in the target location
func modifyColPosition(
	ctx context.Context,
	tableDef *TableDef,
	oCol, nCol *ColDef,
	pos *tree.ColumnPosition,
) error {
	// Callers may supply the original column from outside this detached table.
	oldCols := tableDef.Cols
	oldPos := -1
	for i, col := range oldCols {
		if col == oCol || (col.ColId == oCol.ColId && SameColumnName(col.Name, oCol.Name)) {
			if oldPos != -1 {
				return moerr.NewInternalErrorf(ctx, "duplicate slot for column %s", oCol.Name)
			}
			oldPos = i
		}
	}
	if oldPos == -1 {
		return moerr.NewInternalErrorf(ctx, "missing slot for column %s", oCol.Name)
	}
	if pos != nil && pos.Typ != tree.ColumnPositionNone {
		remaining := make([]*ColDef, 0, len(oldCols)-1)
		remaining = append(remaining, oldCols[:oldPos]...)
		remaining = append(remaining, oldCols[oldPos+1:]...)
		targetPos, err := findPositionRelativeColumn(ctx, remaining, pos)
		if err != nil {
			return err
		}
		tableDef.Cols = slices.Insert(remaining, targetPos, nCol)
		// Later clauses still run dependency guards against the scratch schema.
		remapGeneratedColExprsAfterMove(tableDef, int32(oldPos), int32(targetPos))
	} else {
		tableDef.Cols[oldPos] = nCol
	}
	return nil
}

// checkChangeTypeCompatible checks whether changes column type to another is compatible and can be changed.
func checkChangeTypeCompatible(
	ctx context.Context,
	origin *plan.Type,
	to *plan.Type,
) error {
	// Deal with the same type.
	if origin.Id == to.Id {
		if isGeometryPlanType(origin) && !geometrySubtypeCompatible(geometrySubtypeName(to), geometrySubtypeName(origin)) {
			return moerr.NewNotSupportedf(ctx,
				"currently unsupport change from original geometry subtype %s to %s",
				geometrySubtypeName(origin),
				geometrySubtypeName(to),
			)
		}
		if isGeometryPlanType(origin) {
			originSRID, originHasSRID := geometrySRIDValue(origin)
			targetSRID, targetHasSRID := geometrySRIDValue(to)
			if originHasSRID != targetHasSRID || (originHasSRID && originSRID != targetSRID) {
				return moerr.NewNotSupportedf(ctx,
					"currently unsupport change from original geometry SRID %s to %s",
					formatGeometrySRIDForError(originSRID, originHasSRID),
					formatGeometrySRIDForError(targetSRID, targetHasSRID),
				)
			}
		}
		return nil
	}
	// The enumeration type has an independent cast function to handle it
	if origin.Id == int32(types.T_enum) || to.Id == int32(types.T_enum) || isSetPlanType(origin) || isSetPlanType(to) {
		return nil
	}

	oTy := types.T(origin.GetId())
	nTy := types.T(to.GetId())
	if nTy == types.T_json && !isSupportedDDLTargetJSONCast(oTy) {
		return moerr.NewNotSupportedf(ctx,
			"currently unsupport change from original type %v to %v ",
			oTy.String(),
			nTy.String(),
		)
	}
	if supported := function.IfTypeCastSupported(oTy, nTy); !supported {
		return moerr.NewNotSupportedf(ctx,
			"currently unsupport change from original type %v to %v ",
			oTy.String(),
			nTy.String(),
		)
	}
	return nil
}

// DDL column rewrites intentionally keep the pre-CAST-to-JSON compatibility
// gate. Expression CAST(... AS JSON) can admit more sources than ALTER TABLE
// MODIFY, which still needs dedicated migration-path coverage before widening.
func isSupportedDDLTargetJSONCast(source types.T) bool {
	switch source {
	case types.T_any, types.T_json, types.T_char, types.T_varchar, types.T_blob, types.T_text:
		return true
	default:
		return false
	}
}

// A child column may widen while it still references the same parent type.
// Incoming and self references are checked once against the final COPY schema.
func checkAlterChildColumnType(ctx CompilerContext, table *TableDef, original, target *ColDef) error {
	if len(table.Fkeys) == 0 || alterCopyTypeValueUnchanged(original, target, false) {
		return nil
	}
	for _, fk := range table.Fkeys {
		if fk.ForeignTbl == 0 || fk.ForeignTbl == table.TblId {
			continue
		}
		pos := slices.Index(fk.Cols, original.ColId)
		if pos < 0 {
			continue
		}
		_, parent, err := ctx.ResolveById(fk.ForeignTbl, nil)
		if err != nil {
			return err
		}
		if parent == nil || pos >= len(fk.ForeignCols) {
			return moerr.NewInternalErrorf(ctx.GetContext(), "missing parent column for foreign key %q", fk.Name)
		}
		col := FindColumnByColId(parent.Cols, fk.ForeignCols[pos])
		if col == nil || target.Typ.Id != col.Typ.Id || target.Typ.Width < col.Typ.Width ||
			target.Typ.Width < original.Typ.Width || target.Typ.Scale != original.Typ.Scale ||
			!sameTypeMemberDomain(&target.Typ, &original.Typ) {
			return moerr.NewErrForeignKeyColumnCannotChange(ctx.GetContext(), original.Name, fk.Name)
		}
	}
	return nil
}

// COPY rechecks outgoing references as it inserts the replacement rows. Existing
// children and self-references need their keys to keep the same stored values.
func checkAlterCopyReferencedColumns(ctx CompilerContext, old, target *TableDef, alterCtx *AlterTableContext, preserved map[string]bool) error {
	if len(old.RefChildTbls) == 0 && !slices.ContainsFunc(old.Fkeys, func(fk *ForeignKeyDef) bool {
		return fk.ForeignTbl == 0 || fk.ForeignTbl == old.TblId
	}) {
		return nil
	}
	targetCols := make(map[string]*ColDef, len(target.Cols))
	for _, col := range target.Cols {
		targetCols[col.Name] = col
	}
	changed := make(map[uint64]alterReferencedColumn)
	for _, col := range old.Cols {
		if col.Hidden {
			continue
		}
		dst := targetCols[alterCtx.changColDefMap[col.ColId].GetName()]
		if dst != nil && (preserved[dst.Name] || AlterCopyKeyColumnValueUnchanged(col, dst, false)) {
			continue
		}
		changed[col.ColId] = alterReferencedColumn{source: col, target: dst}
	}
	return checkAlterReferencedColumnChanges(ctx, old, changed)
}

type alterReferencedColumn struct {
	source, target *ColDef
}

// Existing children retain their values across a table-definition change.
func checkAlterReferencedColumnChanges(ctx CompilerContext, old *TableDef, changed map[uint64]alterReferencedColumn) error {
	if len(changed) == 0 {
		return nil
	}
	// Non-self child references are checked by the COPY INSERT against the
	// parent. A self-reference would be checked against the old table, so it
	// must not be allowed to change during the replacement.
	for _, fk := range old.Fkeys {
		if fk.ForeignTbl != 0 && fk.ForeignTbl != old.TblId {
			continue
		}
		for _, id := range fk.Cols {
			if col, ok := changed[id]; ok {
				return moerr.NewErrForeignKeyColumnCannotChange(ctx.GetContext(), col.source.Name, fk.Name)
			}
		}
		for _, id := range fk.ForeignCols {
			if col, ok := changed[id]; ok {
				return moerr.NewErrForeignKeyColumnCannotChange(ctx.GetContext(), col.source.Name, fk.Name)
			}
		}
	}
	for _, tableID := range old.RefChildTbls {
		if tableID == 0 || tableID == old.TblId {
			continue
		}
		obj, child, err := ctx.ResolveById(tableID, nil)
		if err != nil {
			return err
		}
		if child == nil || obj == nil {
			return moerr.NewInternalErrorf(ctx.GetContext(), "foreign key child table %d does not exist", tableID)
		}
		for _, fk := range child.Fkeys {
			if fk.ForeignTbl != old.TblId {
				continue
			}
			for _, id := range fk.ForeignCols {
				if col, ok := changed[id]; ok {
					if col.target != nil && col.target.Name != col.source.Name {
						return moerr.NewErrAlterOperationNotSupportedReasonFkRename(ctx.GetContext())
					}
					return moerr.NewErrForeignKeyColumnCannotChangeChild(ctx.GetContext(), col.source.Name, fk.Name, obj.SchemaName+"."+child.Name)
				}
			}
		}
	}
	return nil
}

// checkPriKeyConstraint check all parts of a PRIMARY KEY must be NOT NULL
func checkPriKeyConstraint(ctx context.Context, col *ColDef, hasDefaultValue, hasNullFlag bool, priKeyDef *plan.PrimaryKeyDef) error {
	hasPriKeyFlag := false
	if col.Primary {
		hasPriKeyFlag = true
	} else if priKeyDef != nil {
		for _, key := range priKeyDef.Names {
			if key == col.Name {
				hasPriKeyFlag = true
				break
			} else {
				continue
			}
		}
	}

	// Primary key should not be null.
	if hasPriKeyFlag && hasDefaultValue {
		if DefaultValueIsNull(col.Default) {
			//return moerr.NewErrInvalidDefault(ctx, col.Name)
			return moerr.NewErrPrimaryCantHaveNull(ctx)
		}
	}

	// Primary key should not be null.
	if hasPriKeyFlag && hasNullFlag {
		return moerr.NewErrPrimaryCantHaveNull(ctx)
	}
	return nil
}

func DefaultValueIsNull(d *plan.Default) bool {
	return d.GetExpr().GetLit().GetIsnull()
}
