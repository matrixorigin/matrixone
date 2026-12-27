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

// Package changebatch describes the rowid-stripped ChangesHandle batches
// shared by CDC and ISCP. Consumers own the projection, ordering and lifetime.
package changebatch

import (
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// IsRowID identifies the column omitted by ChangesHandle when retainRowID is false.
func IsRowID(col *plan.ColDef) bool {
	return col != nil && (col.Name == catalog.Row_ID || types.T(col.Typ.Id) == types.T_Rowid)
}

// InsertColumns resolves the commit-ts and primary-key vector
// indices in a ChangesHandle insert batch (retainRowID=false). ChangesHandle
// outputs every non-__mo_rowid column in tableDef.Cols order (including hidden
// columns like __mo_cpkey_col and __mo_fake_pk_col wherever they sit) followed
// by commit-ts at the end.
func InsertColumns(tableDef *plan.TableDef) (tsIndex int, pkIndex int, err error) {
	if tableDef == nil {
		return 0, 0, moerr.NewInternalErrorNoCtx("table definition is nil")
	}
	if len(tableDef.Cols) == 0 {
		return 0, 0, moerr.NewInternalErrorNoCtx("table definition has no columns")
	}
	if tableDef.Pkey == nil {
		return 0, 0, moerr.NewInternalErrorNoCtx("table definition has no primary key")
	}

	pkColName := tableDef.Pkey.PkeyColName
	if pkColName == "" {
		switch len(tableDef.Pkey.Names) {
		case 0:
			return 0, 0, moerr.NewInternalErrorNoCtx("table definition has empty primary key")
		case 1:
			pkColName = tableDef.Pkey.Names[0]
		default:
			pkColName = catalog.CPrimaryKeyColName
		}
	}
	if pkColName == "" {
		return 0, 0, moerr.NewInternalErrorNoCtx("primary key column name is empty")
	}

	pkIndex = -1
	pkDefIdx := -1
	batchIdx := 0
	rowIDCount := 0
	for i, col := range tableDef.Cols {
		if col == nil {
			return 0, 0, moerr.NewInternalErrorNoCtxf("column %d is nil", i)
		}
		if IsRowID(col) {
			rowIDCount++
			continue
		}
		if col.Name == pkColName {
			if pkIndex >= 0 {
				return 0, 0, moerr.NewInternalErrorNoCtxf("duplicate primary key column %q in table definition", pkColName)
			}
			pkIndex = batchIdx
			pkDefIdx = i
		}
		batchIdx++
	}
	if rowIDCount > 1 {
		return 0, 0, moerr.NewInternalErrorNoCtx("duplicate rowid column in table definition")
	}
	if pkIndex < 0 {
		return 0, 0, moerr.NewInternalErrorNoCtxf("primary key column %q not found in table definition", pkColName)
	}
	if tableDef.Name2ColIndex != nil {
		if mappedIdx, ok := tableDef.Name2ColIndex[pkColName]; ok && int(mappedIdx) != pkDefIdx {
			return 0, 0, moerr.NewInternalErrorNoCtxf(
				"primary key column %q mapping %d does not match column index %d",
				pkColName, mappedIdx, pkDefIdx,
			)
		}
	}

	if rowIDCount > 0 {
		tsIndex = batchIdx
	} else {
		// Preserve the existing final-slot convention for rowid-less definitions.
		tsIndex = len(tableDef.Cols) - 1
	}
	return tsIndex, pkIndex, nil
}

// ValidateKeys checks the ordering columns before an AtomicBatch takes
// ownership of an insert or tombstone batch. One side of a change can be nil.
// The consumers iterate the encoded primary keys and index timestamps by
// that offset. A short key would drop rows, and a partial timestamp column
// would incorrectly reuse its first value.
func ValidateKeys(bat *batch.Batch, tsColIdx, pkColIdx int) error {
	if bat == nil {
		return nil
	}
	if tsColIdx < 0 || tsColIdx >= len(bat.Vecs) {
		return moerr.NewInternalErrorNoCtxf("commit-ts column index %d out of range for batch with %d vectors", tsColIdx, len(bat.Vecs))
	}
	if pkColIdx < 0 || pkColIdx >= len(bat.Vecs) {
		return moerr.NewInternalErrorNoCtxf("primary key column index %d out of range for batch with %d vectors", pkColIdx, len(bat.Vecs))
	}
	if tsColIdx == pkColIdx {
		return moerr.NewInternalErrorNoCtxf("commit-ts and primary key share column %d", tsColIdx)
	}
	ts, pk := bat.Vecs[tsColIdx], bat.Vecs[pkColIdx]
	if ts == nil || ts.GetType().Oid != types.T_TS {
		return moerr.NewInternalErrorNoCtxf("column %d is not a valid commit-ts vector", tsColIdx)
	}
	if pk == nil {
		return moerr.NewInternalErrorNoCtxf("primary key vector at column %d is nil", pkColIdx)
	}
	rows := pk.Length()
	if n := bat.RowCount(); n > 0 && rows != n {
		return moerr.NewInternalErrorNoCtxf("primary key vector %d has %d entries for %d rows", pkColIdx, rows, n)
	}
	if rows == 0 {
		return nil
	}
	// A constant or a single timestamp is broadcast across a commit.
	n := ts.Length()
	if ts.HasNull() || n == 0 || (!ts.IsConst() && n != 1 && n != rows) {
		return moerr.NewInternalErrorNoCtxf("invalid commit-ts vector %d with %d entries for %d keys", tsColIdx, n, rows)
	}
	return nil
}
