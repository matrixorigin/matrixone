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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Validate after the existence check and before publishing any schema. The
// executing session owns SQL mode, including for a prepared CREATE.
func (c *Compile) validateCreateEnumDomains(qry *plan.CreateTable) error {
	if c.proc.IncrStatementDisabled() {
		if qry.InvalidEnumDefaultColumn != "" {
			return moerr.NewErrInvalidDefault(c.proc.Ctx, qry.InvalidEnumDefaultColumn)
		}
		return nil
	}
	var modeChecked, strict bool
	for _, column := range qry.GetTableDef().GetCols() {
		if qry.InvalidEnumDefaultColumn != "" && strings.EqualFold(column.Name, qry.InvalidEnumDefaultColumn) {
			return moerr.NewErrInvalidDefault(c.proc.Ctx, qry.InvalidEnumDefaultColumn)
		}
		if column.Hidden || column.Typ.Id != int32(types.T_enum) {
			continue
		}
		members, err := types.DecodeEnumMembers(column.Typ.Enumvalues, column.Typ.GetEnumEncoding())
		if err != nil {
			return err
		}
		err = members.WalkDuplicates(column.Typ.EnumCollation, c.proc.GetQueryContextError, func(member string) (bool, error) {
			if !modeChecked {
				modeErr, value := StrictSqlMode(c.proc)
				if modeErr != nil {
					return false, modeErr
				}
				strict, modeChecked = value, true
			}
			name := column.GetOriginCaseName()
			if strict {
				return false, moerr.NewDuplicatedValueInType(c.proc.Ctx, name, member, "ENUM")
			}
			message := moerr.FormatDuplicatedValueInType(name, member, "ENUM")
			if sink, ok := c.proc.GetWarningSink().(process.NoteDiagnosticAppender); ok {
				sink.AppendNoteDiagnostic(moerr.ER_DUPLICATED_VALUE_IN_TYPE, message)
			} else {
				process.AppendWarningBatchToSink(c.proc.GetWarningSink(), 1, []uint16{moerr.ER_DUPLICATED_VALUE_IN_TYPE}, []string{message})
			}
			return false, nil
		})
		if err != nil {
			return err
		}
	}
	if qry.InvalidEnumDefaultColumn != "" {
		return moerr.NewErrInvalidDefault(c.proc.Ctx, qry.InvalidEnumDefaultColumn)
	}
	return nil
}
