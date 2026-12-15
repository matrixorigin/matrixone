// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func (c *Compile) validateCreateSpecialDomains(qry *plan.CreateTable, stmt *tree.CreateTable) error {
	columns := qry.TableDef.Cols
	if qry.SpecialSelectStart == 0 {
		return c.validateCreateSpecialColumns(columns, qry.GetInvalidDefaultColumn())
	}
	start := int(qry.SpecialSelectStart - 1)
	if start > len(columns) {
		return moerr.NewInternalError(c.proc.Ctx, "invalid CREATE TABLE SELECT column boundary")
	}
	byName := make(map[string]*plan.ColDef, len(columns))
	for _, column := range columns {
		byName[column.Name] = column
	}
	ordered := make([]*plan.ColDef, 0, len(stmt.Defs)+len(columns)-start)
	for _, item := range stmt.Defs {
		if column, ok := item.(*tree.ColumnTableDef); ok {
			if bound := byName[sqlcompat.ToLower(column.Name.ColName())]; bound != nil {
				ordered = append(ordered, bound)
			}
		}
	}
	ordered = append(ordered, columns[start:]...)
	return c.validateCreateSpecialColumns(ordered, qry.GetInvalidDefaultColumn())
}

// A rejected default wins over duplicates in its own column, but duplicates
// in preceding columns have already produced their diagnostic.
func (c *Compile) validateCreateSpecialColumns(columns []*plan.ColDef, invalidDefault string) error {
	if invalidDefault == "" {
		return c.validateEnumSetDomains(columns)
	}
	name := sqlcompat.ToLower(invalidDefault)
	for i, column := range columns {
		if sqlcompat.ToLower(column.Name) == name {
			if err := c.validateEnumSetDomains(columns[:i]); err != nil {
				return err
			}
			break
		}
	}
	return moerr.NewErrInvalidDefault(c.proc.Ctx, invalidDefault)
}

func (c *Compile) validateAlterEnumSetDomains(qry *plan.AlterTable) error {
	stmt, ok := c.stmt.(*tree.AlterTable)
	if !ok || (c.proc.IncrStatementDisabled() && features.IsPartition(qry.TableDef.FeatureFlag)) {
		return nil
	}
	if len(stmt.Options) == 1 {
		if _, onlyRename := stmt.Options[0].(*tree.AlterOptionTableName); onlyRename {
			return nil
		}
	}
	table := qry.CopyTableDef
	if table == nil {
		table = qry.TableDef
	}
	return c.validateEnumSetDomains(table.Cols)
}

// validateEnumSetDomains checks the final, ordered domains at execution time. The
// session's SQL mode may differ from the mode when a statement was prepared.
// Released domains have their own identity and retain their existing ordinals.
func (c *Compile) validateEnumSetDomains(columns []*plan.ColDef) error {
	var modeChecked, strict bool
	for _, column := range columns {
		if column.Hidden {
			continue
		}
		err := plan2.WalkEnumSetDuplicates(column.Typ, c.proc.GetQueryContextError, func(member string) (bool, error) {
			if !modeChecked {
				modeErr, isStrict := StrictSqlMode(c.proc)
				if modeErr != nil {
					return false, modeErr
				}
				strict = isStrict
				modeChecked = true
			}
			name := column.GetOriginCaseName()
			typeName := "ENUM"
			if column.Typ.Id == int32(types.T_uint64) {
				typeName = "SET"
			}
			if strict {
				return false, moerr.NewDuplicatedValueInType(c.proc.Ctx, name, member, typeName)
			}
			c.addNote(moerr.ER_DUPLICATED_VALUE_IN_TYPE, func() string {
				return moerr.FormatDuplicatedValueInType(name, member, typeName)
			})
			return false, nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}
