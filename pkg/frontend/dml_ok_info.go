// Copyright 2021 - 2024 Matrix Origin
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

package frontend

import (
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util"
)

func dmlOKInfo(stmt tree.Statement, result *util.RunResult, warnings uint16) string {
	if result == nil {
		return ""
	}
	switch st := stmt.(type) {
	case *tree.Insert:
		ignore := len(st.OnDuplicateUpdate) == 1 && st.OnDuplicateUpdate[0] == nil
		return insertOKInfo(st.Rows, result, warnings, ignore, false)
	case *tree.Replace:
		return insertOKInfo(st.Rows, result, warnings, false, true)
	case *tree.Load:
		// LOAD uses the insert-only writer and reports accepted input rows.
		return fmt.Sprintf("Records: %d  Deleted: 0  Skipped: 0  Warnings: %d", result.AffectRows, warnings)
	case *tree.Update:
		matched, changed := result.AffectRows, result.AffectRows
		if result.Update != nil {
			matched, changed = result.Update.Matched, result.Update.Changed
		}
		return fmt.Sprintf("Rows matched: %d  Changed: %d  Warnings: %d", matched, changed, warnings)
	}
	return ""
}

func insertOKInfo(rows *tree.Select, result *util.RunResult, warnings uint16, ignore, replace bool) string {
	if rows == nil {
		return ""
	}
	records, duplicates := result.AffectRows, uint64(0)
	if values, ok := rows.Select.(*tree.ValuesClause); ok {
		if len(values.Rows) <= 1 {
			return ""
		}
		records = uint64(len(values.Rows))
		if ignore && records > result.AffectRows {
			duplicates = records - result.AffectRows
		}
		if replace && result.AffectRows > records {
			duplicates = result.AffectRows - records
		}
	}
	if result.Insert != nil {
		records, duplicates = result.Insert.Records, result.Insert.Duplicates
	}
	return fmt.Sprintf("Records: %d  Duplicates: %d  Warnings: %d", records, duplicates, warnings)
}
