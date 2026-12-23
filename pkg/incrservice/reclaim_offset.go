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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

// ReclaimUnusedOffset returns the source high-water mark while a DDL holds the
// source table lock, along with whether local cache state proves that values
// below the returned mark were issued. A cache opened on a CN with no local
// issuance can reclaim its own suffix, but it does not make the lower residual
// authoritative because another CN may still own that reservation.
// It never opens or mutates any cache.
func ReclaimUnusedOffset(
	svc AutoIncrementService,
	tableID uint64,
	epoch uint32,
	colName string,
	colIndex int32,
	persisted uint64,
	txnOp client.TxnOperator,
) (uint64, bool) {
	return reclaimOffset(svc, tableID, epoch, persisted, txnOp, true, func(table *tableCache, renameOps []renameColumnOp) *columnCache {
		targetName := sqlcompat.ToLower(colName)
		if len(renameOps) > 0 {
			resolved, visible := resolveColumnNameForTxn(renameOps, colName)
			if !visible {
				return nil
			}
			targetName = sqlcompat.ToLower(resolved)
		}
		var byPhysical, fallback *columnCache
		for _, col := range table.cols {
			if col.isInternal {
				continue
			}
			if sqlcompat.ToLower(col.sqlName()) == targetName {
				if cache := table.getColumnCache(col.ColName); cache != nil {
					return cache
				}
			}
			if byPhysical == nil && sqlcompat.ToLower(col.ColName) == targetName {
				byPhysical = table.getColumnCache(col.ColName)
			}
			if fallback == nil && col.ColIndex == int(colIndex) {
				fallback = table.getColumnCache(col.ColName)
			}
		}
		if byPhysical != nil {
			return byPhysical
		}
		return fallback
	})
}

// reclaimOffset pins the source cache for the requested epoch and transaction
// while the caller selects its column and inspects the unused suffix.
// Ownership precedence matches DML (acquireTableCacheForEpoch):
//  1. transaction-private reset cache (s.mu.private[key])
//  2. transaction-private rename state (s.mu.renameStates[key])
//  3. creator-owned or committed resident cache (s.mu.tables[tableID])
func reclaimOffset(
	svc AutoIncrementService,
	tableID uint64,
	epoch uint32,
	persisted uint64,
	txnOp client.TxnOperator,
	needRenameOps bool,
	findColumn func(*tableCache, []renameColumnOp) *columnCache,
) (uint64, bool) {
	if persisted == 0 {
		return 0, true
	}
	s, ok := svc.(*service)
	if !ok {
		return persisted, false
	}

	var txnID string
	if txnOp != nil {
		txnID = string(txnOp.Txn().ID)
	}

	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return persisted, false
	}
	if _, dropped := s.mu.destroyed[tableID]; dropped {
		s.mu.Unlock()
		return persisted, false
	}
	var (
		table            *tableCache
		allowUncommitted bool
		renameOps        []renameColumnOp
	)
	if txnOp != nil {
		key := privateResetKey{txnID: txnID, tableID: tableID}
		if private := s.mu.private[key]; private != nil {
			lazy, ok := private.(*lazyPrivateTableCache)
			if !ok {
				s.mu.Unlock()
				return persisted, false
			}
			table = lazy.acquireBuiltForReclaim(epoch)
			if table == nil {
				s.mu.Unlock()
				return persisted, false
			}
			// The transaction-specific key proves ownership of this private cache.
			allowUncommitted = true
		} else if rs := s.mu.renameStates[key]; rs != nil {
			table, allowUncommitted, renameOps = s.acquireRenameForReclaimLocked(tableID, epoch, rs, needRenameOps)
			if table == nil {
				s.mu.Unlock()
				return persisted, false
			}
		} else {
			allowUncommitted = s.ownsCreateLocked(txnID, tableID)
		}
	}
	if table == nil {
		var ok bool
		table, ok = s.mu.tables[tableID].(*tableCache)
		if !ok || !table.acquireForReclaim(epoch) {
			s.mu.Unlock()
			return persisted, false
		}
	}
	s.mu.Unlock()
	defer table.release()

	if col := findColumn(table, renameOps); col != nil {
		return col.reclaimUnusedOffset(persisted, allowUncommitted)
	}
	return persisted, false
}

// acquireRenameForReclaimLocked pins the cache owned by an active
// transaction-private rename state. Returning table == nil fails closed
// without falling through to s.mu.tables because rs owns this txn's view.
func (s *service) acquireRenameForReclaimLocked(
	tableID uint64,
	epoch uint32,
	rs *privateRenameState,
	needRenameOps bool,
) (table *tableCache, allowUncommitted bool, renameOps []renameColumnOp) {
	if rs.ready != nil {
		select {
		case <-rs.ready:
		default:
			return nil, false, nil
		}
	}
	if rs.build != nil {
		return nil, false, nil
	}
	if rs.private != nil {
		if rs.hasEpoch && rs.epoch != epoch {
			return nil, false, nil
		}
		tc, ok := rs.private.(*tableCache)
		if !ok || !tc.acquireForReclaim(epoch) {
			return nil, false, nil
		}
		return tc, true, nil
	}
	if rs.baseSuperseded {
		return nil, false, nil
	}
	if s.mu.generation[tableID] != rs.generation {
		return nil, false, nil
	}
	old, ok := s.mu.tables[tableID].(*tableCache)
	if !ok || old == nil || old != rs.baseCache {
		return nil, false, nil
	}
	minEpoch := s.mu.generationBuilds[tableID].minEpoch
	if rs.hasEpoch {
		if rs.epoch != epoch || rs.epoch < minEpoch {
			return nil, false, nil
		}
		if old.epoch() != epoch && (!rs.transferFromEpoch || old.epoch() > epoch) {
			return nil, false, nil
		}
	} else {
		if minEpoch > rs.baseMinEpoch || old.epoch() != epoch {
			return nil, false, nil
		}
	}
	if !old.acquireForReclaim(old.epoch()) {
		return nil, false, nil
	}
	if needRenameOps {
		renameOps = slices.Clone(rs.ops)
	}
	return old, false, renameOps
}

func (col *columnCache) reclaimUnusedOffset(persisted uint64, allowUncommitted bool) (uint64, bool) {
	col.RLock()
	defer col.RUnlock()
	if (!col.committed && !allowUncommitted) || col.retired || col.allocation != nil || col.pending != nil || col.overflow || col.col.Step != 1 {
		return persisted, false
	}
	orig := persisted
	// The wrapped exclusive bound (math.MaxUint64) is stored separately.
	// Reclaim it first when unissued, then continue through adjacent ranges.
	if col.terminal {
		if persisted == 0 || col.terminalValue != persisted {
			return persisted, false
		}
		persisted--
	}
	// Ranges are half-open [start, end). Walk backwards so any gap owned by
	// another CN or an explicit manual value immediately stops reclamation.
	for i := col.ranges.rangeCount() - 1; i >= 0; i-- {
		start, end := col.ranges.values[i*2], col.ranges.values[i*2+1]
		if start == 0 || start >= end || end-1 != persisted {
			break
		}
		persisted = start - 1
	}
	if persisted > orig {
		return persisted, false
	}
	// A residual is authoritative only when this cache can prove that it handed
	// out that exact value. The equality case covers an exhausted local range.
	// A cache that only prefetched or manually advanced a range has no proof and
	// therefore remains fail-closed.
	authoritative := persisted == 0 || (col.hasIssued && persisted == col.lastIssued)
	return persisted, authoritative
}
