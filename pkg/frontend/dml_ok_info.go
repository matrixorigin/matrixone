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

func dmlOKInfo(stmt tree.Statement, result *util.RunResult, warnings uint64) string {
	if result == nil {
		return ""
	}
	switch st := stmt.(type) {
	case *tree.Insert:
		if st.Rows == nil {
			return ""
		}
		records, duplicates := result.AffectRows, uint64(0)
		values, isValues := st.Rows.Select.(*tree.ValuesClause)
		if isValues {
			if len(values.Rows) <= 1 {
				return ""
			}
			records = uint64(len(values.Rows))
			if st.IsIgnore() && records > result.AffectRows {
				duplicates = records - result.AffectRows
			}
		}
		if result.ODKU != nil {
			rows := result.ODKU.Rows
			records, duplicates = rows.Records, rows.Changed
			// MySQL's INSERT ... SELECT info reports changed duplicates
			// regardless of CLIENT_FOUND_ROWS; the OK affected count still
			// includes matched no-ops in that mode.
			if isValues && result.ODKU.FoundRows {
				duplicates += rows.Unchanged
			}
		}
		return fmt.Sprintf("Records: %d  Duplicates: %d  Warnings: %d", records, duplicates, warnings)
	case *tree.Replace:
		if st.Rows == nil {
			return ""
		}
		values, isValues := st.Rows.Select.(*tree.ValuesClause)
		if !isValues || len(values.Rows) <= 1 {
			return ""
		}
		records := uint64(len(values.Rows))
		duplicates := uint64(0)
		if result.AffectRows > records {
			duplicates = result.AffectRows - records
		}
		return fmt.Sprintf("Records: %d  Duplicates: %d  Warnings: %d", records, duplicates, warnings)
	case *tree.Update:
		matched, changed := result.AffectRows, result.AffectRows
		if result.Update != nil {
			matched, changed = result.Update.Matched, result.Update.Changed
		}
		return fmt.Sprintf("Rows matched: %d  Changed: %d  Warnings: %d", matched, changed, warnings)
	}
	return ""
}
