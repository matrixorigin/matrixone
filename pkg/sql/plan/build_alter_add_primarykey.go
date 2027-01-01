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
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// AddPrimaryKey applies a primary key to the COPY target.
func AddPrimaryKey(ctx CompilerContext, alterPlan *plan.AlterTable, spec *tree.PrimaryKeyIndex, alterCtx *AlterTableContext) error {
	if err := validateAddPrimaryKeyState(ctx, alterPlan.CopyTableDef); err != nil {
		return err
	}
	names, err := primaryKeyPartNames(ctx, spec)
	if err != nil {
		return err
	}
	return addPrimaryKeyColumns(ctx, alterPlan, names)
}

func primaryKeyPartNames(ctx CompilerContext, spec *tree.PrimaryKeyIndex) ([]string, error) {
	names := make([]string, 0, len(spec.KeyParts))
	for _, part := range spec.KeyParts {
		if part == nil || part.ColName == nil {
			return nil, moerr.NewNotSupported(ctx.GetContext(), "expression in primary key")
		}
		names = append(names, part.ColName.ColName())
	}
	return names, nil
}

func validateAddPrimaryKeyState(ctx CompilerContext, tableDef *TableDef) error {
	if tableDef.Pkey != nil && tableDef.Pkey.PkeyColName != catalog.FakePrimaryKeyColName {
		return moerr.NewErrMultiplePriKey(ctx.GetContext())
	}
	if tableDef.ClusterBy != nil && tableDef.ClusterBy.Name != "" {
		return moerr.NewNotSupported(ctx.GetContext(), "cluster by with primary key is not support")
	}
	return nil
}

func addPrimaryKeyColumns(ctx CompilerContext, alterPlan *plan.AlterTable, names []string) error {
	tableDef := alterPlan.CopyTableDef
	if err := validateAddPrimaryKeyState(ctx, tableDef); err != nil {
		return err
	}

	primaryKeys := make([]string, 0)
	keyCols := make(map[string]*ColDef, len(names))
	for _, colName := range names {
		col := FindColumn(tableDef.Cols, colName)
		if col == nil {
			return moerr.NewErrKeyColumnDoesNotExist(ctx.GetContext(), colName)
		}
		if err := checkColumnNameValid(ctx.GetContext(), colName); err != nil {
			return err
		}
		if err := checkPrimaryKeyPartType(ctx.GetContext(), col.Typ, colName); err != nil {
			return err
		}

		if _, ok := keyCols[colName]; ok {
			return moerr.NewInvalidInputf(ctx.GetContext(), "duplicate column name '%s' in primary key", colName)
		}

		primaryKeys = append(primaryKeys, colName)
		keyCols[colName] = col
	}

	for _, col := range keyCols {
		markPrimaryKeyNotNull(col)
	}
	if len(primaryKeys) == 1 {
		pkeyName := primaryKeys[0]
		keyCols[pkeyName].Primary = true
		tableDef.Pkey = &PrimaryKeyDef{
			Names:       primaryKeys,
			PkeyColName: pkeyName,
		}
	} else {
		pkeyName := catalog.CPrimaryKeyColName
		colDef := MakeHiddenColDefByName(pkeyName)
		colDef.Primary = true
		tableDef.Cols = append(tableDef.Cols, colDef)

		pkeyDef := &PrimaryKeyDef{
			Names:       primaryKeys,
			PkeyColName: pkeyName,
			CompPkeyCol: colDef,
		}
		tableDef.Pkey = pkeyDef
	}
	return nil
}

// A deferred key tracks column identity by observing the ordered schema
// transitions, not by repeatedly resolving its original spellings. A bound
// part follows its column through CHANGE/RENAME; an unbound part is claimed
// by the first later column clause that supplies its name.
type pendingCopyPrimaryKeyPart struct {
	name  string
	bound bool
}
type pendingCopyPrimaryKey struct {
	parts []pendingCopyPrimaryKeyPart
}

// Only keys with a missing part enter the deferred path. Ordinary ADD
// PRIMARY KEY keeps its existing immediate validation and clause ordering.
func preparePendingCopyPrimaryKey(ctx CompilerContext, tableDef *TableDef, spec *tree.PrimaryKeyIndex) (*pendingCopyPrimaryKey, error) {
	// Preserve the existing key-state error precedence before inspecting
	// key parts (which may also contain an unsupported expression).
	if err := validateAddPrimaryKeyState(ctx, tableDef); err != nil {
		return nil, err
	}
	names, err := primaryKeyPartNames(ctx, spec)
	if err != nil {
		return nil, err
	}
	missing := false
	p := &pendingCopyPrimaryKey{parts: make([]pendingCopyPrimaryKeyPart, 0, len(names))}
	for _, name := range names {
		part := pendingCopyPrimaryKeyPart{name: name}
		if col := FindColumn(tableDef.Cols, name); col != nil {
			part.name, part.bound = col.Name, true
		} else {
			missing = true
		}
		p.parts = append(p.parts, part)
	}
	if !missing {
		return nil, nil
	}
	// The declaration itself must not contain duplicate key parts.
	for i, part := range p.parts {
		for _, prior := range p.parts[:i] {
			if strings.EqualFold(prior.name, part.name) {
				return nil, moerr.NewInvalidInputf(ctx.GetContext(), "duplicate column name '%s' in primary key", part.name)
			}
		}
	}
	return p, nil
}

// boundPart identifies the same logical key part before the current
// column clause mutates its name or type.
func (p *pendingCopyPrimaryKey) boundPart(name string) *pendingCopyPrimaryKeyPart {
	if p == nil {
		return nil
	}
	for i := range p.parts {
		if p.parts[i].bound && strings.EqualFold(p.parts[i].name, name) {
			return &p.parts[i]
		}
	}
	return nil
}

// MODIFY and CHANGE of an already resolved part have the same explicit
// NULL/default checks as a materialized primary key. Defer type binding,
// but do not silently normalize an explicitly invalid constraint.
func (p *pendingCopyPrimaryKey) validateColumnMutation(ctx CompilerContext, tableDef *TableDef, spec tree.AlterTableOption) error {
	var oldName string
	var definition *tree.ColumnTableDef
	switch option := spec.(type) {
	case *tree.AlterTableModifyColumnClause:
		oldName, definition = option.NewColumn.Name.ColName(), option.NewColumn
	case *tree.AlterTableChangeColumnClause:
		oldName, definition = option.OldColumnName.ColName(), option.NewColumn
	default:
		return nil
	}
	if p.boundPart(oldName) == nil {
		// The producer of a still unbound part is not a key modification.
		return nil
	}
	col := FindColumn(tableDef.Cols, definition.Name.ColName())
	if col == nil {
		return moerr.NewErrKeyColumnDoesNotExist(ctx.GetContext(), definition.Name.ColName())
	}
	var hasDefaultValue, hasNullFlag bool
	for _, attribute := range definition.Attributes {
		switch attribute.(type) {
		case *tree.AttributeDefault:
			hasDefaultValue = true
		case *tree.AttributeNull:
			hasNullFlag = col.Default.GetNullAbility()
		}
	}
	return checkPriKeyConstraint(ctx.GetContext(), col, hasDefaultValue, hasNullFlag, &plan.PrimaryKeyDef{Names: []string{col.Name}})
}

func (p *pendingCopyPrimaryKey) observe(spec tree.AlterTableOption) {
	var oldName, newName string
	switch option := spec.(type) {
	case *tree.AlterAddCol:
		newName = option.Column.Name.ColName()
	case *tree.AlterTableRenameColumnClause:
		oldName, newName = option.OldColumnName.ColName(), option.NewColumnName.ColName()
	case *tree.AlterTableChangeColumnClause:
		oldName, newName = option.OldColumnName.ColName(), option.NewColumn.Name.ColName()
	case *tree.AlterOptionDrop:
		if option.Typ == tree.AlterTableDropColumn {
			// Normal COPY DROP COLUMN removes that identity from a primary
			// key; reusing the spelling later must not resurrect the part.
			kept := p.parts[:0]
			for _, part := range p.parts {
				if !part.bound || !strings.EqualFold(part.name, string(option.Name)) {
					kept = append(kept, part)
				}
			}
			p.parts = kept
		}
		return
	default:
		return
	}
	for i := range p.parts {
		part := &p.parts[i]
		if part.bound && oldName != "" && strings.EqualFold(part.name, oldName) {
			part.name = newName
		} else if !part.bound && strings.EqualFold(part.name, newName) {
			part.name, part.bound = newName, true
		}
	}
}

func (p *pendingCopyPrimaryKey) bind(ctx CompilerContext, alterPlan *plan.AlterTable) error {
	names := make([]string, 0, len(p.parts))
	for _, part := range p.parts {
		if !part.bound {
			return moerr.NewErrKeyColumnDoesNotExist(ctx.GetContext(), part.name)
		}
		names = append(names, part.name)
	}
	// Validate once against the schema at the explicit key transition or the
	// end of the statement, including the types after any MODIFY/CHANGE.
	return addPrimaryKeyColumns(ctx, alterPlan, names)
}

func DropPrimaryKey(ctx CompilerContext, alterPlan *plan.AlterTable, alterCtx *AlterTableContext) error {
	tableDef := alterPlan.CopyTableDef
	// MySQL equivalent-key transition: dropping the primary key recorded by a
	// child foreign key is allowed when another key covering the same columns
	// survives; the binding moves there through the ALTER's FK catalog
	// updates. The rebind is deferred until the owning ALTER assembles the
	// COPY's final key set (applyAlterCopyPrimaryRebind), so a same-statement
	// ADD UNIQUE on the same columns can supply the surviving key regardless
	// of SQL clause order (review 5691776262). Legacy bindings and keyless
	// survivors keep the 1553 rejection at that point.
	// A preceding DROP COLUMN may have removed the last materialized key.
	// Treat absent metadata like the ordinary keyless/fake-key state.
	if tableDef.Pkey == nil || tableDef.Pkey.PkeyColName == catalog.FakePrimaryKeyColName {
		return moerr.NewErrCantDropFieldOrKey(ctx.GetContext(), "PRIMARY")
	}
	alterCtx.pendingPrimaryRebind = append([]string(nil), tableDef.Pkey.Names...)
	pkey := tableDef.Pkey
	if len(pkey.Names) == 1 {
		for _, coldef := range tableDef.Cols {
			if pkey.PkeyColName == coldef.Name {
				coldef.Primary = false
			}
		}
	} else {
		tableDef.Cols = slices.DeleteFunc(tableDef.Cols, func(coldef *ColDef) bool {
			return coldef.Hidden && pkey.PkeyColName == coldef.Name
		})
	}
	// Keep the intermediate COPY schema in the same keyless form used by
	// CREATE TABLE. Later clauses and index builders require a bound key payload.
	pkeyName := catalog.FakePrimaryKeyColName
	colDef := &ColDef{
		ColId:  nextAlterCopyColumnID(tableDef.Cols),
		Name:   pkeyName,
		Hidden: true,
		Typ: Type{
			Id:       int32(types.T_uint64),
			AutoIncr: true,
		},
		Default: &plan.Default{
			NullAbility: false,
		},
		NotNull: true,
		Primary: true,
	}
	tableDef.Cols = append(tableDef.Cols, colDef)
	tableDef.Pkey = &PrimaryKeyDef{
		Names:       []string{pkeyName},
		PkeyColName: pkeyName,
	}
	return nil
}

// applyAlterCopyPrimaryRebind resolves a DROP PRIMARY KEY's child rebinding
// after the COPY's final key set is assembled (including same-statement ADD
// UNIQUE indexes), then emits the catalog updates this statement carries.
func applyAlterCopyPrimaryRebind(
	cctx CompilerContext,
	copyTableDef *TableDef,
	alterCtx *AlterTableContext,
) error {
	if alterCtx == nil || len(alterCtx.pendingPrimaryRebind) == 0 {
		return nil
	}
	return applyAlterCopyKeyRebind(cctx, copyTableDef, alterCtx, "PRIMARY", alterCtx.pendingPrimaryRebind)
}

// Use the existing referenced-key selection owner for both PRIMARY and
// UNIQUE retirements. Keep the COPY's stored self-FK and catalog row atomic.
func applyAlterCopyKeyRebind(
	cctx CompilerContext,
	copyTableDef *TableDef,
	alterCtx *AlterTableContext,
	name string,
	columns []string,
) error {
	if len(copyTableDef.RefChildTbls) == 0 {
		return nil
	}
	rebinds, err := resolveForeignKeyBoundIndexDrops(
		cctx, copyTableDef, name, columns, true, copyTableDef, nil)
	if err != nil {
		return err
	}
	return applyCopyForeignKeyRebinds(cctx, copyTableDef, alterCtx, rebinds)
}

func applyCopyForeignKeyRebinds(cctx CompilerContext, copyTableDef *TableDef, alterCtx *AlterTableContext, rebinds []foreignKeyBoundIndexRebind) error {
	for _, rebind := range rebinds {
		// Self-referencing children are recorded against the COPY's temporary
		// name, but the rows that survive the relation transfer live under the
		// original table's name: readdress those before emitting the update.
		if alterCtx.copyTableName != "" && rebind.childTable == alterCtx.copyTableName {
			if alterCtx.originTableName == "" {
				return moerr.NewInternalError(cctx.GetContext(), "missing original table name for foreign key rebinding")
			}
			rebind.childTable = alterCtx.originTableName
			// A self-reference persists its constraint through this statement's
			// COPY: rewrite the copy's durable binding too, so the catalog
			// update and the stored ForeignKeyDef commit together
			// (review 5691776262).
			for _, fk := range copyTableDef.Fkeys {
				if fk.Name == rebind.constraintName {
					fk.ReferencedIndexName = rebind.newIndexName
				}
			}
		}
		sql := GetSqlForUpdateFkReferencedIndex(rebind.childDatabase, rebind.childTable, rebind.constraintName, rebind.newIndexName)
		if !slices.Contains(alterCtx.UpdateSqls, sql) {
			alterCtx.UpdateSqls = append(alterCtx.UpdateSqls, sql)
		}
	}
	return nil
}
