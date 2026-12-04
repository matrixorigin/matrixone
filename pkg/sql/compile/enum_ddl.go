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
)

func (c *Compile) validateCreateEnumDomains(qry *plan.CreateTable, stmt *tree.CreateTable) error {
	columns := qry.TableDef.Cols
	if qry.EnumSelectStart == 0 {
		return c.validateCreateEnumColumns(columns, qry.GetInvalidEnumDefaultColumn())
	}
	start := int(qry.EnumSelectStart - 1)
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
	return c.validateCreateEnumColumns(ordered, qry.GetInvalidEnumDefaultColumn())
}

// A rejected default wins over duplicates in its own column, but duplicates
// in preceding columns have already produced their diagnostic.
func (c *Compile) validateCreateEnumColumns(columns []*plan.ColDef, invalidDefault string) error {
	if invalidDefault == "" {
		return c.validateEnumDomains(columns)
	}
	name := sqlcompat.ToLower(invalidDefault)
	for i, column := range columns {
		if sqlcompat.ToLower(column.Name) == name {
			if err := c.validateEnumDomains(columns[:i]); err != nil {
				return err
			}
			break
		}
	}
	return moerr.NewErrInvalidDefault(c.proc.Ctx, invalidDefault)
}

func (c *Compile) validateAlterEnumDomains(qry *plan.AlterTable) error {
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
	return c.validateEnumDomains(table.Cols)
}

// validateEnumDomains checks the final, ordered domains at execution time. The
// session's SQL mode may differ from the mode when a statement was prepared.
// Released domains have their own identity and retain their existing ordinals.
func (c *Compile) validateEnumDomains(columns []*plan.ColDef) error {
	var modeChecked, strict bool
	for _, column := range columns {
		if column.Hidden || column.Typ.Id != int32(types.T_enum) || column.Typ.EnumCollation == types.EnumCollationLegacy {
			continue
		}
		if err := c.proc.GetQueryContextError(); err != nil {
			return err
		}
		members, err := types.DecodeEnumMembers(column.Typ.Enumvalues, column.Typ.EnumEncoding)
		if err != nil {
			return err
		}
		if err = c.proc.GetQueryContextError(); err != nil {
			return err
		}
		if len(members) < 2 {
			continue
		}
		keys := make([]string, len(members))
		last := make(map[string]int, len(members))
		for i, member := range members {
			if i&255 == 0 {
				if err = c.proc.GetQueryContextError(); err != nil {
					return err
				}
			}
			key, err := types.EnumMemberKey(column.Typ.EnumCollation, member)
			if err != nil {
				return err
			}
			keys[i], last[key] = key, i
		}
		for i, member := range members {
			if i&255 == 0 {
				if err = c.proc.GetQueryContextError(); err != nil {
					return err
				}
			}
			if last[keys[i]] == i {
				continue
			}
			if !modeChecked {
				err, strict = StrictSqlMode(c.proc)
				if err != nil {
					return err
				}
				modeChecked = true
			}
			name := column.GetOriginCaseName()
			if strict {
				return moerr.NewDuplicatedValueInType(c.proc.Ctx, name, member, "ENUM")
			}
			c.addNote(moerr.ER_DUPLICATED_VALUE_IN_TYPE, func() string {
				return moerr.FormatDuplicatedValueInType(name, member, "ENUM")
			})
		}
		if err = c.proc.GetQueryContextError(); err != nil {
			return err
		}
	}
	return nil
}
