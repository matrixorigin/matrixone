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

package incrservice

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

type statementListsKey struct {
	service *service
	txnID   string
}

type statementCacheKey struct {
	service *service
	owner   privateResetKey
}

// Checkpoint before the first mutation of this table in a statement. The
// workspace owns the checkpoint's lifetime and deduplicates concurrent
// preinsert operators. No transaction or workspace lock is acquired under s.mu.
func (s *service) checkpointStatement(tableID uint64, op client.TxnOperator, trackLists bool) {
	if op == nil {
		return
	}
	workspace, ok := op.GetWorkspace().(client.StatementRollbackRegistrar)
	if !ok {
		return
	}
	key := privateResetKey{txnID: string(op.Txn().ID), tableID: tableID}
	if trackLists {
		// CREATE and DELETE only append to these transaction lists. Capture
		// their shared boundary once, before the first append of the statement.
		workspace.RegisterStatementRollback(statementListsKey{s, key.txnID}, func() func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.mu.closed {
				return nil
			}
			createsLen := len(s.mu.creates[key.txnID])
			deletesLen := len(s.mu.deletes[key.txnID])
			return func() { s.restoreStatementLists(key.txnID, createsLen, deletesLen) }
		})
	}
	workspace.RegisterStatementRollback(statementCacheKey{s, key}, func() func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.mu.closed {
			return nil
		}
		before := s.snapshotStatementLocked(key)
		return func() { s.restoreStatement(key, before) }
	})
}

func (s *service) restoreStatementLists(txnID string, createsLen, deletesLen int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mu.closed {
		return
	}
	// Both slices contain only values, so truncating them requires no
	// element cleanup. The per-table callbacks restore cache ownership.
	if createsLen == 0 {
		delete(s.mu.creates, txnID)
	} else {
		s.mu.creates[txnID] = s.mu.creates[txnID][:createsLen]
	}
	if deletesLen == 0 {
		delete(s.mu.deletes, txnID)
	} else {
		s.mu.deletes[txnID] = s.mu.deletes[txnID][:deletesLen]
	}
}

type statementCacheSnapshot struct {
	creator            bool
	creatorCache       incrTableCache
	creatorReloads     uint64
	createdReset       incrTableCache
	rename             *privateRenameState
	renameBefore       privateRenameState
	registration       *privateResetRegistration
	registrationBefore privateResetRegistration
	private            incrTableCache
}

func (s *service) snapshotStatementLocked(key privateResetKey) statementCacheSnapshot {
	before := statementCacheSnapshot{
		creator:      s.ownsCreateLocked(key.txnID, key.tableID),
		createdReset: snapshotPrivateCache(s.mu.createdResets[key]),
		rename:       s.mu.renameStates[key],
		registration: s.mu.privateCallbacks[key],
		private:      snapshotPrivateCache(s.mu.private[key]),
	}
	if before.creator {
		before.creatorCache = snapshotPrivateCache(s.mu.tables[key.tableID])
		before.creatorReloads = s.mu.creatorReloads[key.tableID]
	}
	if rs := before.rename; rs != nil {
		before.renameBefore = *rs
		before.renameBefore.ops = slices.Clone(rs.ops)
		before.renameBefore.private = snapshotPrivateCache(rs.private)
	}
	if reg := before.registration; reg != nil {
		before.registrationBefore = *reg
		before.registrationBefore.previous = slices.Clone(reg.previous)
		for i := range before.registrationBefore.previous {
			generation := &before.registrationBefore.previous[i]
			generation.cache = snapshotPrivateCache(generation.cache)
		}
	}
	return before
}

// Called after the workspace's durable writes have been rewound. The SQL
// executor has drained this statement's operators, so no caller-txn grant is
// still being written. Preserve callback identities established by earlier
// statements, and withdraw registrations created only by the failed attempt.
func (s *service) restoreStatement(key privateResetKey, before statementCacheSnapshot) {
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return
	}
	id := key.tableID
	var retired []incrTableCache
	creatorReloaded := s.mu.creatorReloads[id] != before.creatorReloads
	if s.ownsCreateLocked(key.txnID, id) {
		retired = append(retired, s.mu.tables[id])
		if before.creator && before.creatorCache != nil && !creatorReloaded {
			s.mu.tables[id] = before.creatorCache
		} else {
			delete(s.mu.tables, id)
		}
		if !before.creator {
			delete(s.mu.creators, id)
			delete(s.mu.creatorReloads, id)
			close(s.mu.creatorReady[id])
			delete(s.mu.creatorReady, id)
		}
		s.bumpGenerationLocked(id)
	}
	retired = append(retired, s.mu.createdResets[key])
	delete(s.mu.createdResets, key)
	if before.createdReset != nil && !creatorReloaded && s.ownsCreateLocked(key.txnID, id) {
		s.mu.createdResets[key] = before.createdReset
	}

	if rs := s.mu.renameStates[key]; rs != nil {
		if before.rename == nil {
			retired = append(retired, rs.private)
			delete(s.mu.renameStates, key)
			s.finishGenerationBuildLocked(id)
		} else if rs == before.rename {
			retired = append(retired, rs.private)
			// ready and the base generation are immutable callback identity.
			rs.ops = before.renameBefore.ops
			rs.private = before.renameBefore.private
			rs.epoch = before.renameBefore.epoch
			rs.hasEpoch = before.renameBefore.hasEpoch
			rs.transferFromEpoch = before.renameBefore.transferFromEpoch
			rs.baseSuperseded = before.renameBefore.baseSuperseded
			// A failed attempt cannot reuse the identity of a builder
			// admitted before rollback.
			rs.resetGen++
			rs.build = nil
		}
	}

	promotion := before.registrationBefore.promotion
	restorePromotion := promotion != nil && !s.staleBuildLocked(*promotion)
	retired = append(retired, s.removePrivateLocked(key))
	retired = append(retired, s.takeSupersededPrivateLocked(key)...)
	if before.registration == nil {
		delete(s.mu.privateCallbacks, key)
	} else if reg := s.mu.privateCallbacks[key]; reg == before.registration {
		reg.resetEpoch = before.registrationBefore.resetEpoch
		reg.previous = before.registrationBefore.previous
		reg.promotion = nil
		if before.private != nil {
			s.mu.private[key] = before.private
			if restorePromotion {
				s.registerPromotionLocked(key, before.private, builtPrivateResetCache(before.private))
			}
		}
	}

	s.mu.Unlock()
	for _, cache := range retired {
		if cache != nil {
			cache.retire()
		}
	}
}

// These copies are inert until restored. In particular, a copy never owns a
// pending promotion or starts a store allocation. Private allocations are
// synchronous and all operators from the preceding statement have drained.
func snapshotPrivateCache(cache incrTableCache) incrTableCache {
	switch c := cache.(type) {
	case nil:
		return nil
	case *tableCache:
		c.mu.RLock()
		defer c.mu.RUnlock()
		snapshot := &tableCache{
			logger:             c.logger,
			tableID:            c.tableID,
			epochID:            c.epochID,
			metadataEpochFloor: c.metadataEpochFloor,
			cols:               slices.Clone(c.cols),
			reserved:           c.reserved,
		}
		snapshot.mu.txnOp = c.mu.txnOp
		snapshot.mu.committed = c.mu.committed
		snapshot.mu.cols = make(map[string]*columnCache, len(c.mu.cols))
		for name, col := range c.mu.cols {
			col.RLock()
			ranges := *col.ranges
			ranges.values = slices.Clone(ranges.values)
			ranges.allocatedAt = slices.Clone(ranges.allocatedAt)
			snapshot.mu.cols[name] = col.copyWithRangesLocked(col.col, &ranges)
			col.RUnlock()
		}
		return snapshot
	case *lazyPrivateTableCache:
		c.mu.Lock()
		defer c.mu.Unlock()
		snapshot := &lazyPrivateTableCache{
			tableID:  c.tableID,
			build:    c.build,
			publish:  c.publish,
			readback: c.readback,
			shutdown: c.shutdown,
		}
		snapshot.mu.cols = slices.Clone(c.mu.cols)
		snapshot.mu.renameOps = slices.Clone(c.mu.renameOps)
		snapshot.mu.cache = snapshotPrivateCache(c.mu.cache)
		snapshot.mu.refresh = c.mu.refresh
		return snapshot
	default:
		panic("unexpected transaction-private auto-increment cache")
	}
}
