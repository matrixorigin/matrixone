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

package incrservice

import "github.com/matrixorigin/matrixone/pkg/txn/client"

// AlterCopyOffset returns the source high-water mark while COPY ALTER holds
// the table's DDL lock. colIndex identifies the source column before COPY
// changes its name or position.
func AlterCopyOffset(
	svc AutoIncrementService,
	tableID uint64,
	epoch uint32,
	colIndex int32,
	persisted uint64,
	txnOp client.TxnOperator,
) uint64 {
	offset, _ := reclaimOffset(svc, tableID, epoch, persisted, txnOp, false, func(table *tableCache, _ []renameColumnOp) *columnCache {
		var match *AutoColumn
		for i := range table.cols {
			col := &table.cols[i]
			if col.isInternal || col.ColIndex != int(colIndex) {
				continue
			}
			if match != nil {
				return nil
			}
			match = col
		}
		if match == nil {
			return nil
		}
		return table.getColumnCache(match.ColName)
	})
	return offset
}

func (col *columnCache) alterCopyOffset(persisted uint64) uint64 {
	offset, _ := col.reclaimUnusedOffset(persisted, false)
	return offset
}
