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
	tableDef := alterPlan.CopyTableDef
	if tableDef.Pkey != nil && tableDef.Pkey.PkeyColName != catalog.FakePrimaryKeyColName {
		return moerr.NewErrMultiplePriKey(ctx.GetContext())
	}
	if tableDef.ClusterBy != nil && tableDef.ClusterBy.Name != "" {
		return moerr.NewNotSupported(ctx.GetContext(), "cluster by with primary key is not support")
	}

	primaryKeys := make([]string, 0, len(spec.KeyParts))
	pksMap := make(map[string]*ColDef, len(spec.KeyParts))
	for _, key := range spec.KeyParts {
		colName := key.ColName.ColName() // name of primary key column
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

	for _, col := range pksMap {
		col.NotNull = true
		// COPY carries bound defaults into the reconstructed CREATE. A
		// formerly nullable key's DEFAULT NULL no longer applies.
		if col.Default == nil || DefaultValueIsNull(col.Default) {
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
	} else {
		if col := FindColumn(tableDef.Cols, pkey.PkeyColName); col != nil && col.Hidden {
			if err := handleDropColumnPosition(ctx.GetContext(), tableDef, col); err != nil {
				return err
			}
		}
	}
	tableDef.Pkey = nil
	return nil
}
