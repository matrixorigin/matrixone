// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package disttae

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
)

type pendingInsertSchemaState struct {
	evolved  bool
	nextSeq  uint32
	userCols int
}

type pendingInsertTarget struct {
	tableName     string
	needsUserCols bool
}

func countUserInsertAttrs(attrs []string) int {
	n := 0
	for _, attr := range attrs {
		if objectio.IsPhysicalAddr(attr) || attr == catalog.Row_ID {
			continue
		}
		n++
	}
	return n
}

// validatePendingInsertSchemasLocked detects buffered user-table INSERT entries
// (in-memory or S3-spilled) whose schema predates a concurrent Instant ADD
// COLUMN (or external drop/COPY replacement) visible at the transaction's
// current SnapshotTS. Both Fake-PK tables and optimistic RC transactions can
// advance SnapshotTS across an Instant ADD before committing; returning
// retryable ErrTxnNeedRetryWithDefChanged here prevents TN from rejecting the
// stale batch/object with non-retryable ErrInvalidInput.
//
// Fast paths:
//  1. O(1) timestamp check skips autocommit, SI, and non-advancing RC txns
//     with zero writes scans, allocations, unlocks, or catalog queries.
//  2. In-memory CatalogCache lookup by physical tableID resolves renamed tables
//     and skips ordinary non-evolved tables without unlocking or decoding TableDef.
func (txn *Transaction) validatePendingInsertSchemasLocked(ctx context.Context) error {
	if txn.op == nil || txn.engine == nil || len(txn.writes) == 0 || txn.pendingInsertMinSnapshotTS.IsEmpty() {
		return nil
	}
	curSnap := txn.op.SnapshotTS()
	lastChecked := txn.validatedInsertSnapshotTS
	if lastChecked.IsEmpty() {
		lastChecked = txn.pendingInsertMinSnapshotTS
	}
	if !lastChecked.Less(curSnap) {
		return nil
	}

	var altered map[tombstoneTransferKey]struct{}
	var targets map[tombstoneTransferKey]pendingInsertTarget
	for _, e := range txn.writes {
		if catalog.IsSystemTable(e.tableId) {
			continue
		}
		key := tombstoneTransferKey{e.accountId, e.databaseId, e.tableId}
		if e.typ == ALTER {
			if altered == nil {
				altered = make(map[tombstoneTransferKey]struct{})
			}
			altered[key] = struct{}{}
			continue
		}
		if e.typ != INSERT || e.bat == nil || e.bat.RowCount() == 0 {
			continue
		}
		if targets == nil {
			targets = make(map[tombstoneTransferKey]pendingInsertTarget)
		}
		cur := targets[key]
		if cur.tableName == "" {
			cur.tableName = e.tableName
		}
		if e.fileName == "" && e.writtenNextColSeqnum == 0 {
			cur.needsUserCols = true
		}
		targets[key] = cur
	}
	if len(targets) == 0 {
		txn.validatedInsertSnapshotTS = curSnap
		return nil
	}

	catalogCache := txn.engine.GetLatestCatalogCache()
	if catalogCache == nil {
		// Bare engine mock without an initialized catalog cache (e.g. unit
		// tests exercising other workspace hooks). Real engines always initialize
		// catalogCache in Engine.New.
		return nil
	}

	canServeCache := catalogCache.CanServe(types.TimestampToTS(curSnap))
	var resolved map[tombstoneTransferKey]pendingInsertSchemaState
	var needSlowLookup []tombstoneTransferKey

	applyCacheItem := func(key tombstoneTransferKey, target pendingInsertTarget, item *cache.TableItem) bool {
		evolved := item.ExtraInfo != nil && features.IsSchemaEvolved(item.ExtraInfo.FeatureFlag)
		if !evolved {
			return true
		}
		if !target.needsUserCols && item.ExtraInfo.NextColSeqnum > 0 {
			if resolved == nil {
				resolved = make(map[tombstoneTransferKey]pendingInsertSchemaState)
			}
			resolved[key] = pendingInsertSchemaState{
				evolved: true,
				nextSeq: item.ExtraInfo.NextColSeqnum,
			}
			return true
		}
		return false
	}

	type dbGroupKey struct {
		accountId  uint32
		databaseId uint64
	}
	var dbMisses map[dbGroupKey][]tombstoneTransferKey
	for key, target := range targets {
		if _, selfAltered := altered[key]; selfAltered {
			continue
		}
		if txn.tableOps != nil {
			dname, tname, deleted := txn.tableOps.queryNameByTid(key.tableId)
			if dname != "" || tname != "" || deleted {
				// Table was created or deleted within this transaction.
				continue
			}
		}
		if !canServeCache {
			needSlowLookup = append(needSlowLookup, key)
			continue
		}
		// Stage 1: O(log N) exact snapshot point lookup by cached name, verified
		// against physical tableId so ordinary non-renamed tables never scan.
		if target.tableName != "" {
			probe := cache.TableItem{
				AccountId:  key.accountId,
				DatabaseId: key.databaseId,
				Name:       target.tableName,
				Ts:         curSnap,
			}
			if catalogCache.GetTable(&probe) && probe.Id == key.tableId {
				if !applyCacheItem(key, target, &probe) {
					needSlowLookup = append(needSlowLookup, key)
				}
				continue
			}
		}
		if dbMisses == nil {
			dbMisses = make(map[dbGroupKey][]tombstoneTransferKey)
		}
		gk := dbGroupKey{accountId: key.accountId, databaseId: key.databaseId}
		dbMisses[gk] = append(dbMisses[gk], key)
	}

	// Stage 2: batch resolve Stage-1 misses (same-DB renames first, then
	// cross-DB renames) in one traversal per DB / account via GetTablesByIdAndTime.
	if len(dbMisses) > 0 {
		var acctMisses map[uint32][]tombstoneTransferKey
		for gk, keys := range dbMisses {
			ids := make([]uint64, len(keys))
			for i, k := range keys {
				ids[i] = k.tableId
			}
			items := catalogCache.GetTablesByIdAndTime(gk.accountId, gk.databaseId, ids, curSnap)
			for i, k := range keys {
				if item := items[i]; item != nil {
					if !applyCacheItem(k, targets[k], item) {
						needSlowLookup = append(needSlowLookup, k)
					}
					continue
				}
				if acctMisses == nil {
					acctMisses = make(map[uint32][]tombstoneTransferKey)
				}
				acctMisses[gk.accountId] = append(acctMisses[gk.accountId], k)
			}
		}
		for accountId, keys := range acctMisses {
			ids := make([]uint64, len(keys))
			for i, k := range keys {
				ids[i] = k.tableId
			}
			items := catalogCache.GetTablesByIdAndTime(accountId, 0, ids, curSnap)
			for i, k := range keys {
				if item := items[i]; item != nil {
					if !applyCacheItem(k, targets[k], item) {
						needSlowLookup = append(needSlowLookup, k)
					}
					continue
				}
				needSlowLookup = append(needSlowLookup, k)
			}
		}
	}

	for _, key := range needSlowLookup {
		relCtx := defines.AttachAccountId(ctx, key.accountId)
		_, _, rel, err := func() (string, string, engine.Relation, error) {
			txn.Unlock()
			defer txn.Lock()
			return txn.engine.GetRelationById(relCtx, txn.op, key.tableId)
		}()
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
				// Table was not deleted by this txn; an external DROP or COPY
				// replacement retired this physical tableID. Fail closed with
				// retryable def-changed rather than forwarding stale writes to TN.
				return moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
			return err
		}
		if rel == nil {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		var tbl *txnTable
		if delegate, ok := rel.(*txnTableDelegate); ok {
			tbl = delegate.origin
		} else {
			tbl = rel.(*txnTable)
		}
		if tbl == nil || tbl.tableId != key.tableId {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		latestDef := tbl.GetTableDef(relCtx)
		latestExtra := tbl.GetExtraInfo()
		evolved := (latestDef != nil && features.IsSchemaEvolved(latestDef.FeatureFlag)) ||
			(latestExtra != nil && features.IsSchemaEvolved(latestExtra.FeatureFlag))
		if !evolved {
			continue
		}
		if latestDef == nil {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		var latestNextSeq uint32
		if latestExtra != nil {
			latestNextSeq = latestExtra.NextColSeqnum
		}
		latestUserCols := 0
		for _, col := range latestDef.Cols {
			if objectio.IsPhysicalAddr(col.Name) || col.Seqnum == uint32(objectio.SEQNUM_ROWID) {
				continue
			}
			latestUserCols++
			if col.Seqnum+1 > latestNextSeq {
				latestNextSeq = col.Seqnum + 1
			}
		}
		if resolved == nil {
			resolved = make(map[tombstoneTransferKey]pendingInsertSchemaState)
		}
		resolved[key] = pendingInsertSchemaState{
			evolved:  true,
			nextSeq:  latestNextSeq,
			userCols: latestUserCols,
		}
	}

	if len(resolved) > 0 {
		for _, e := range txn.writes {
			if catalog.IsSystemTable(e.tableId) || e.typ != INSERT || e.bat == nil || e.bat.RowCount() == 0 {
				continue
			}
			key := tombstoneTransferKey{e.accountId, e.databaseId, e.tableId}
			state, ok := resolved[key]
			if !ok || !state.evolved {
				continue
			}
			if e.writtenNextColSeqnum != 0 {
				if e.writtenNextColSeqnum < state.nextSeq {
					return moerr.NewTxnNeedRetryWithDefChanged(ctx)
				}
				continue
			}
			// Entry lacks a sequence stamp: fail closed for S3 objects and compare
			// non-rowid user column count for in-memory batches.
			if e.fileName != "" || state.userCols == 0 || countUserInsertAttrs(e.attrs) < state.userCols {
				return moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
		}
	}

	txn.validatedInsertSnapshotTS = curSnap
	return nil
}

// validateOptimisticWritesLocked bridges the conflict interval removed when RC
// advances SnapshotTS. Pessimistic RC protects this interval with row locks;
// optimistic RC must validate it before transfer can replace physical RowIDs.
// TN still validates the interval after SnapshotTS, closing the concurrent
// commit race. No dependency keys are retained outside the existing workspace.
func (txn *Transaction) validateOptimisticWritesLocked(ctx context.Context) error {
	meta := txn.op.Txn()
	if meta.Mode != pbtxn.TxnMode_Optimistic || !meta.IsRCIsolation() {
		return nil
	}
	end := txn.op.SnapshotTS()
	if txn.optimisticWriteSnapshot.IsEmpty() {
		txn.optimisticWriteSnapshot = end
	}
	if !txn.optimisticWriteSnapshot.Less(end) {
		return nil
	}
	from, to := types.TimestampToTS(txn.optimisticWriteSnapshot), types.TimestampToTS(end)
	// Resolve scalar identities first. Catalog lookup can reenter internal SQL,
	// so no workspace index or batch pointer may survive that unlocked call.
	tables := make(map[tombstoneTransferKey]*txnTable)
	names := make(map[tombstoneTransferKey][2]string)
	for _, e := range txn.writes {
		if (e.typ == INSERT || e.typ == DELETE) && e.bat != nil && e.bat.RowCount() > 0 {
			key := tombstoneTransferKey{e.accountId, e.databaseId, e.tableId}
			names[key] = [2]string{e.databaseName, physicalCatalogTableName(e.databaseId, e.tableId, e.tableName)}
		}
	}
	for key, name := range names {
		rel, err := func() (engine.Relation, error) {
			txn.Unlock()
			defer txn.Lock()
			return txn.getTable(ctx, key.accountId, name[0], name[1])
		}()
		if err != nil {
			return err
		}
		if delegate, ok := rel.(*txnTableDelegate); ok {
			tables[key] = delegate.origin
		} else {
			tables[key] = rel.(*txnTable)
		}
	}
	for _, e := range txn.writes {
		if (e.typ != INSERT && e.typ != DELETE) || e.bat == nil || e.bat.RowCount() == 0 {
			continue
		}
		tbl := tables[tombstoneTransferKey{e.accountId, e.databaseId, e.tableId}]
		if tbl == nil {
			return moerr.NewInternalErrorNoCtx("optimistic RC workspace changed during dependency lookup")
		}
		if err := validateOptimisticWriteEntry(ctx, tbl, e, from, to); err != nil {
			return err
		}

	}
	// On error keep the older fence: retry/COMMIT cannot erase the dependency.
	txn.optimisticWriteSnapshot = end
	return nil
}

func validateOptimisticWriteEntry(ctx context.Context, tbl *txnTable, e Entry, from, to types.TS) error {
	created, err := tbl.isCreatedInTxn(ctx)
	if err != nil {
		return err
	}
	if created {
		return nil
	}

	check := func(keys *vector.Vector) error {
		changed, err := tbl.primaryKeysMayBeChangedWithHistory(ctx, from, to, keys, true, true, true)
		if err != nil {
			return err
		}
		if changed {
			return moerr.NewTxnWWConflictNoCtx(e.tableId, "optimistic RC snapshot advance")
		}
		return nil
	}
	if e.fileName == "" {
		pos := -1
		if e.typ == DELETE {
			pos = 1
		} else {
			pk := tbl.GetTableDef(ctx).Pkey
			if pk != nil {
				for n, attr := range e.attrs {
					if attr == pk.PkeyColName {
						pos = n
						break
					}
				}
			}
		}
		if pos < 0 || pos >= len(e.bat.Vecs) {
			return moerr.NewInternalErrorNoCtx("missing optimistic RC write dependency")
		}
		if err := check(e.bat.Vecs[pos]); err != nil {
			return err
		}
		return nil
	}
	// Spilled writes carry ObjectStats rather than keys. Read only one PK
	// column/block at a time, including persisted tombstones' logical PK column.
	statsPos := 1
	seqnum := uint16(tbl.GetTableDef(ctx).Cols[tbl.primaryIdx].Seqnum)
	if e.typ == DELETE {
		statsPos, seqnum = 0, 1
	}
	for n := 0; n < e.bat.Vecs[statsPos].Length(); n++ {
		stats := objectio.ObjectStats(e.bat.Vecs[statsPos].GetBytesAt(n))
		var checkErr error
		objectio.ForeachBlkInObjStatsList(true, nil, func(blk objectio.BlockInfo, _ objectio.BlockObject) bool {
			cols, release, err := ioutil.LoadColumns2(ctx, []uint16{seqnum}, nil, tbl.eng.(*Engine).fs, blk.MetaLocation(), fileservice.ExactColumnsRead, false, nil)
			if err != nil {
				checkErr = err
				return false
			}
			defer release()
			checkErr = check(cols[0])
			return checkErr == nil
		}, stats)
		if checkErr != nil {
			return checkErr
		}
	}
	return nil
}
