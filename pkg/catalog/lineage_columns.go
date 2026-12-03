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

package catalog

import (
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// FindColumnByName resolves the catalog name without case sensitivity.
func FindColumnByName(tableDef *plan.TableDef, name string) *plan.ColDef {
	for _, colDef := range tableDef.Cols {
		if colDef != nil && sqlcompat.EqualFold(colDef.Name, name) {
			return colDef
		}
	}
	return nil
}

// FindColumnByIdentity resolves a column by its stored identity and sequence number.
func FindColumnByIdentity(tableDef *plan.TableDef, sourceColDef *plan.ColDef) *plan.ColDef {
	if tableDef == nil || sourceColDef == nil || sourceColDef.ColId == 0 {
		return nil
	}
	for _, colDef := range tableDef.Cols {
		if colDef != nil &&
			colDef.ColId == sourceColDef.ColId &&
			colDef.Seqnum == sourceColDef.Seqnum {
			return colDef
		}
	}
	return nil
}

// FindLineageColumnByName resolves the current name and recorded original name.
func FindLineageColumnByName(tableDef *plan.TableDef, sourceColDef *plan.ColDef) *plan.ColDef {
	if tableDef == nil || sourceColDef == nil {
		return nil
	}
	if colDef := FindColumnByName(tableDef, sourceColDef.Name); colDef != nil {
		return colDef
	}
	if originName := sourceColDef.GetOriginCaseName(); !sqlcompat.EqualFold(originName, sourceColDef.Name) {
		if colDef := FindColumnByName(tableDef, originName); colDef != nil {
			return colDef
		}
	}
	for _, colDef := range tableDef.Cols {
		if colDef != nil && !sqlcompat.EqualFold(colDef.GetOriginCaseName(), colDef.Name) &&
			sqlcompat.EqualFold(colDef.GetOriginCaseName(), sourceColDef.Name) {
			return colDef
		}
	}
	return nil
}

// FindRenamedLineageColumn accepts a rename only if the visible schema
// retains a one-to-one identity mapping. COPY can otherwise reuse coordinates.
func FindRenamedLineageColumn(
	previousDef *plan.TableDef,
	currentDef *plan.TableDef,
	currentCol *plan.ColDef,
) *plan.ColDef {
	previousCol := FindColumnByIdentity(previousDef, currentCol)
	if previousCol == nil || sqlcompat.EqualFold(previousCol.Name, currentCol.Name) ||
		FindColumnByName(currentDef, previousCol.Name) != nil {
		return nil
	}

	previousVisible := 0
	currentVisible := 0
	matchedPrevious := make(map[*plan.ColDef]struct{})
	for _, col := range previousDef.Cols {
		if IsUserVisibleColumn(col) {
			previousVisible++
		}
	}
	for _, col := range currentDef.Cols {
		if !IsUserVisibleColumn(col) {
			continue
		}
		currentVisible++
		matched := FindColumnByIdentity(previousDef, col)
		if matched == nil || !IsUserVisibleColumn(matched) {
			return nil
		}
		if _, duplicate := matchedPrevious[matched]; duplicate {
			return nil
		}
		matchedPrevious[matched] = struct{}{}
		if sameName := FindColumnByName(previousDef, col.Name); sameName != nil {
			if sameName != matched {
				return nil
			}
		} else if FindColumnByName(currentDef, matched.Name) != nil {
			return nil
		}
	}
	if previousVisible != currentVisible {
		return nil
	}
	return previousCol
}

// IsUserVisibleColumn excludes hidden row and key columns from schema matching.
func IsUserVisibleColumn(col *plan.ColDef) bool {
	if col == nil {
		return false
	}
	if col.Hidden {
		return false
	}
	switch col.Name {
	case Row_ID, FakePrimaryKeyColName, CPrimaryKeyColName:
		return false
	default:
		return true
	}
}
