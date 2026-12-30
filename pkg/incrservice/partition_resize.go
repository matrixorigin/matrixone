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

package incrservice

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

// PartitionResizeOffset reads the locked source allocator while repartitioning.
// It accounts for allocations committed after the DDL's snapshot and reclaims
// only a locally owned unused suffix. No cache is opened or mutated. The
// boolean distinguishes an issued (or zero) residual from an unresolved
// reservation, which matters when a narrow integer type would be exhausted.
func PartitionResizeOffset(ctx context.Context, svc AutoIncrementService, tableID uint64, epoch uint32, cacheSize uint64, colIndex int, txnOp client.TxnOperator) (uint64, bool, error) {
	s, ok := svc.(*service)
	if !ok || txnOp == nil {
		return 0, false, moerr.NewInternalError(ctx, "missing partition AUTO_INCREMENT allocator transaction")
	}
	ctx = WithAutoIDCachePolicy(ctx, tableID, cacheSize)
	cols, err := s.store.GetColumns(ctx, tableID, txnOp)
	if err != nil {
		return 0, false, err
	}
	var source *AutoColumn
	for i := range cols {
		if !cols[i].isInternal && cols[i].ColIndex == colIndex {
			if source != nil {
				return 0, false, moerr.NewInternalError(ctx, "ambiguous partition AUTO_INCREMENT allocator column")
			}
			source = &cols[i]
		}
	}
	if source == nil {
		return 0, false, moerr.NewInternalError(ctx, "missing partition AUTO_INCREMENT allocator column")
	}
	key := privateResetKey{txnID: string(txnOp.Txn().ID), tableID: tableID}
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return 0, false, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	ownedCreate := s.ownsCreateLocked(key.txnID, tableID)
	private := s.mu.private[key] != nil
	s.mu.Unlock()

	persisted := source.Offset
	if !ownedCreate && !private {
		// GetColumnValue uses a logtail read barrier for a committed observation.
		fresh, _, err := s.store.GetColumnValue(ctx, tableID, source.ColName, nil)
		if err != nil {
			return 0, false, err
		}
		persisted = max(persisted, fresh)
	}
	if persisted == 0 {
		return 0, true, nil
	}
	// Demand-only columns have no speculative suffix to reclaim. Their
	// durable watermark is authoritative even when the highest row is gone.
	if source.demandOnly() {
		return persisted, true, nil
	}
	if private {
		return persisted, false, nil
	}

	s.mu.Lock()
	table, ok := s.mu.tables[tableID].(*tableCache)
	if s.mu.closed || !ok || table.epoch() != epoch {
		s.mu.Unlock()
		return persisted, false, nil
	}
	table.acquire()
	s.mu.Unlock()
	defer table.release()
	col := table.getColumnCache(source.ColName)
	if col == nil {
		return persisted, false, nil
	}
	offset, authoritative := col.partitionResizeOffset(persisted, ownedCreate)
	return offset, authoritative, nil
}

func (col *columnCache) partitionResizeOffset(persisted uint64, ownedCreate bool) (uint64, bool) {
	col.RLock()
	defer col.RUnlock()
	if (!col.committed && !ownedCreate) || col.retired || col.allocating || col.overflow || col.col.Step != 1 {
		return persisted, false
	}
	if col.terminal {
		if persisted == 0 || col.terminalValue != persisted {
			return persisted, false
		}
		persisted--
	}
	// The ranges are half-open. A gap is a reservation that may belong to
	// another CN or a manually assigned value and cannot be reclaimed here.
	for i := col.ranges.rangeCount() - 1; i >= 0; i-- {
		start, end := col.ranges.values[2*i], col.ranges.values[2*i+1]
		if start == 0 || start >= end || end-1 != persisted {
			break
		}
		persisted = start - 1
	}
	return persisted, persisted == 0 || persisted == col.lastIssued
}
