// Copyright 2026 Matrix Origin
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

package util

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// ResolveColumnName finds the column that the name of a ColRef means. The name
// is "column" or "alias.column", and both parts may contain dots themselves. A
// scan has only this name to find a column of the whole table, because ColPos
// counts the columns that the scan reads.
//
// It looks up the part after each dot, from left to right, and takes the first
// column found. The planner keeps dots out of the alias of a table that has a
// dotted column (QueryBuilder.removeAliasDots), so that column is the right one.
//
// The name "a.b" remains ambiguous in a table with the columns `a.b` and `b`:
// it is the unqualified `a.b`, or `b` of the alias a. ok is false then, and
// also when the name is no column. A caller must not use the expression to
// skip data in these cases.
//
// lookup gets each part as written, and then in lower case, which is how
// TableDef.Name2ColIndex stores the names.
func ResolveColumnName(name string, lookup func(string) (int32, bool)) (pos int32, ok bool) {
	find := func(part string) (int32, bool) {
		if pos, ok := lookup(part); ok {
			return pos, true
		}
		if lower := strings.ToLower(part); lower != part {
			return lookup(lower)
		}
		return 0, false
	}

	whole, isColumn := find(name)
	for rest := name; ; {
		_, after, found := strings.Cut(rest, ".")
		if !found {
			return whole, isColumn
		}
		rest = after
		if pos, ok := find(rest); ok {
			if isColumn && pos != whole {
				return 0, false
			}
			return pos, true
		}
	}
}

// ResolveTableColumn finds the column of tableDef that the name of a ColRef
// means, see ResolveColumnName. The result is an index into tableDef.Cols.
func ResolveTableColumn(tableDef *plan.TableDef, name string) (int32, bool) {
	if tableDef == nil {
		return 0, false
	}
	return ResolveColumnName(name, func(part string) (int32, bool) {
		// A few table definitions come without the optional index.
		if len(tableDef.Name2ColIndex) == 0 {
			for i, col := range tableDef.Cols {
				if col != nil && strings.ToLower(col.Name) == part {
					return int32(i), true
				}
			}
			return 0, false
		}
		pos, ok := tableDef.Name2ColIndex[part]
		// The external scan has the index only.
		if !ok || pos < 0 || len(tableDef.Cols) > 0 && (int(pos) >= len(tableDef.Cols) || tableDef.Cols[pos] == nil) {
			return 0, false
		}
		return pos, true
	})
}
