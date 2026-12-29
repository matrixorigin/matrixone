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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// AddPrimaryKey promotes the key columns in the COPY target.
func AddPrimaryKey(ctx CompilerContext, alterPlan *plan.AlterTable, spec *tree.PrimaryKeyIndex, alterCtx *AlterTableContext) error {
	if err := validateAddPrimaryKeyState(ctx, alterPlan.CopyTableDef); err != nil {
		return err
	}
	names, err := primaryKeyPartNames(ctx, spec)
	if err != nil {
		return err
	}
	return addPrimaryKeyColumns(ctx, alterPlan, names, nil)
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

func addPrimaryKeyColumns(ctx CompilerContext, alterPlan *plan.AlterTable, names []string, validatedDefaults map[string]bool) error {
	tableDef := alterPlan.CopyTableDef
	if err := validateAddPrimaryKeyState(ctx, tableDef); err != nil {
		return err
	}

	primaryKeys := make([]string, 0, len(names))
	pksMap := make(map[string]*ColDef, len(names))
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

		if _, ok := pksMap[colName]; ok {
			return moerr.NewInvalidInputf(ctx.GetContext(), "duplicate column name '%s' in primary key", colName)
		}

		primaryKeys = append(primaryKeys, colName)
		pksMap[colName] = col
	}

	for name, col := range pksMap {
		col.NotNull = true
		// COPY carries bound defaults into the reconstructed CREATE. A
		// formerly nullable key's DEFAULT NULL no longer applies.
		if col.Default == nil || (DefaultValueIsNull(col.Default) && !validatedDefaults[name]) {
			col.Default = &plan.Default{}
		} else {
			col.Default.NullAbility = false
		}
	}
	if len(primaryKeys) == 1 {
		pkeyName := primaryKeys[0]
		pksMap[pkeyName].Primary = true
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
	// An explicit SET DEFAULT that was validated with key nullability
	// must not be silently discarded by deferred initial promotion.
	validatedDefault bool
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
			if SameColumnName(prior.name, part.name) {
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
		if p.parts[i].bound && SameColumnName(p.parts[i].name, name) {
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
	case *tree.AlterTableModifyColumnClause:
		if part := p.boundPart(option.NewColumn.Name.ColName()); part != nil {
			part.validatedDefault = false
		}
		return
	case *tree.AlterTableChangeColumnClause:
		oldName, newName = option.OldColumnName.ColName(), option.NewColumn.Name.ColName()
		if part := p.boundPart(oldName); part != nil {
			part.validatedDefault = false
		}
	case *tree.AlterTableAlterColumnClause:
		if part := p.boundPart(option.ColumnName.ColName()); part != nil {
			switch option.OptionType {
			case tree.AlterColumnOptionSetDefault:
				part.validatedDefault = true
			case tree.AlterColumnOptionDropDefault:
				part.validatedDefault = false
			}
		}
		return
	case *tree.AlterOptionDrop:
		if option.Typ == tree.AlterTableDropColumn {
			// Normal COPY DROP COLUMN removes that identity from a primary
			// key; reusing the spelling later must not resurrect the part.
			kept := p.parts[:0]
			for _, part := range p.parts {
				if !part.bound || !SameColumnName(part.name, string(option.Name)) {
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
		if part.bound && oldName != "" && SameColumnName(part.name, oldName) {
			part.name = newName
		} else if !part.bound && SameColumnName(part.name, newName) {
			part.name, part.bound = newName, true
		}
	}
}

func (p *pendingCopyPrimaryKey) bind(ctx CompilerContext, alterPlan *plan.AlterTable) error {
	names := make([]string, 0, len(p.parts))
	validatedDefaults := make(map[string]bool)
	for _, part := range p.parts {
		if !part.bound {
			return moerr.NewErrKeyColumnDoesNotExist(ctx.GetContext(), part.name)
		}
		names = append(names, part.name)
		if part.validatedDefault {
			validatedDefaults[part.name] = true
		}
	}
	// Validate once against the schema at the explicit key transition or the
	// end of the statement, including the types after any MODIFY/CHANGE.
	return addPrimaryKeyColumns(ctx, alterPlan, names, validatedDefaults)
}

func DropPrimaryKey(ctx CompilerContext, alterPlan *plan.AlterTable, alterCtx *AlterTableContext) error {
	tableDef := alterPlan.CopyTableDef
	if tableDef.Pkey == nil || tableDef.Pkey.PkeyColName == catalog.FakePrimaryKeyColName {
		return moerr.NewErrCantDropFieldOrKey(ctx.GetContext(), "PRIMARY")
	}
	pkey := tableDef.Pkey
	if len(pkey.Names) == 1 {
		for _, coldef := range tableDef.Cols {
			if pkey.PkeyColName == coldef.Name {
				coldef.Primary = false
			}
		}
	} else if col := FindColumn(tableDef.Cols, pkey.PkeyColName); col != nil && col.Hidden {
		if err := handleDropColumnPosition(ctx.GetContext(), tableDef, col); err != nil {
			return err
		}
	}
	tableDef.Pkey = nil
	return nil
}
