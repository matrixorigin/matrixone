// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package disttae

import (
	"cmp"
	"context"
	"encoding/hex"
	gotrace "runtime/trace"
	"slices"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"go.uber.org/zap"
)

// Keep small tables inline while respecting both original commit budgets.
// The threshold is a trigger for relieving the workspace, not a reason to
// materialize every table once their combined row count reaches the limit.
func (txn *Transaction) retainSmallDeleteTablesLocked(offset int) map[uint64]bool {
	if objectio.CNWorkspaceForceFlushInjected() {
		return nil
	}
	type footprint struct {
		bytes uint64
		rows  int
	}
	byTable := make(map[uint64]footprint)
	for i := offset; i < len(txn.writes); i++ {
		e := &txn.writes[i]
		if e.isCatalog() || e.typ != DELETE || e.fileName != "" || e.bat == nil || e.bat.IsEmpty() {
			continue
		}
		f := byTable[e.tableId]
		f.bytes += inMemEntryDataSize(e)
		f.rows += e.bat.RowCount()
		byTable[e.tableId] = f
	}
	ids := make([]uint64, 0, len(byTable))
	for id := range byTable {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b uint64) int {
		if c := cmp.Compare(byTable[a].bytes, byTable[b].bytes); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	keep := make(map[uint64]bool)
	var bytes uint64
	var rows int
	for _, id := range ids {
		f := byTable[id]
		if rows+f.rows < txn.engine.config.insertEntryMaxCount &&
			bytes+f.bytes < txn.commitWorkspaceThreshold {
			keep[id] = true
			bytes += f.bytes
			rows += f.rows
		}
	}
	return keep
}

// Workers materialize under the existing byte and object-admission bounds;
// the transaction owner records replacements and retires only published sources.
func (txn *Transaction) spillWorkspaceBatchesLocked(
	ctx context.Context,
	fs fileservice.FileService,
	offset int,
	pkCount *int,
	typ int,
	parallel bool,
) (err error) {

	// Only the terminal dump can use several writers. Statement admission
	// retains its existing order and its individual rollback boundaries.
	offset = max(0, offset)

	// Check if force flush is enabled
	forceFlush := objectio.CNWorkspaceForceFlushInjected()

	var skipTable map[uint64]bool
	if typ == INSERT {
		_, _, skipTable = txn.dumpInsertTableSelectionLocked(offset, forceFlush)
	} else {
		skipTable = txn.retainSmallDeleteTablesLocked(offset)
	}

	// Resolve every table that will be flushed BEFORE mutating txn.writes:
	// getTable must never run while this goroutine holds the lock. See
	// resolveDumpTablesLocked for the window contract.
	resolveRegion := gotrace.StartRegion(ctx, "txn spill resolve tables")
	tables, ok, err := txn.resolveDumpTablesLocked(ctx, offset, skipTable, typ)
	resolveRegion.End()
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}

	// Stage the dump candidates WITHOUT retiring them: the sources stay
	// live — they back the staged views the publication below writes out —
	// and each one is retired only after its replacement file entries are
	// recorded (issue #25590). A storage failure mid-publication must
	// leave the earlier successful statements' rows available to the
	// statement rollback the frontend issues on the admission error,
	// instead of having staged them away before the failure.
	mp := make(map[workspaceTableKey][]*batch.Batch)
	mpIdxs := make(map[workspaceTableKey][]int)
	mpRows := make(map[workspaceTableKey]int)
	for i := offset; i < len(txn.writes); i++ {
		if skipTable[txn.writes[i].tableId] {
			continue
		}
		if txn.writes[i].isCatalog() {
			continue
		}
		if txn.writes[i].bat == nil || txn.writes[i].bat.RowCount() == 0 {
			continue
		}
		if txn.writes[i].typ != typ || txn.writes[i].fileName != "" {
			continue
		}

		tbKey := workspaceTableKey{
			tableKey: tableKey{
				accountId:  txn.writes[i].accountId,
				databaseId: txn.writes[i].databaseId,
				dbName:     txn.writes[i].databaseName,
				name:       txn.writes[i].tableName,
			},
			autoIncrEpoch:      txn.writes[i].autoIncrEpoch,
			autoIncrEpochKnown: txn.writes[i].autoIncrEpochKnown,
		}
		// Tables not resolved in the pre-resolution pass were appended
		// to the workspace while the lock was released; keep them in
		// memory for the next dump instead of calling getTable with
		// the lock held.
		if _, ok := tables[tbKey.tableKey]; !ok {
			continue
		}
		bat := txn.writes[i].bat
		vecs := bat.Vecs
		if typ == INSERT {
			vecs = vecs[1:] // data objects omit rowid; tombstones retain it
		}
		newBatch := batch.NewWithSize(len(vecs))
		newBatch.Vecs = vecs
		newBatch.SetRowCount(bat.Vecs[0].Length())
		mp[tbKey] = append(mp[tbKey], newBatch)
		mpIdxs[tbKey] = append(mpIdxs[tbKey], i)
		mpRows[tbKey] += bat.RowCount()
	}
	// Entries appended at or after stagedEnd — the block-info entries a
	// publication records — are not eligible for this dump round and must
	// survive the retirement compaction below.
	stagedEnd := len(txn.writes)

	type spill struct {
		key      workspaceTableKey
		writer   *colexec.CNS3Writer
		table    *txnTable
		batch    *batch.Batch
		location string
		err      error
	}

	// The workers only read their sources and persist objects. Their capacity
	// reservations use the existing per-object ledger. Workspace recording and
	// source retirement are serial and remain under the transaction lock.
	prepare := func(ctx context.Context, candidate *spill) {
		defer func() {
			if failure := recover(); failure != nil {
				candidate.err = moerr.ConvertPanicError(ctx, failure)
			}
		}()
		if err := ctx.Err(); err != nil {
			candidate.err = err
			return
		}
		if typ == INSERT && objectio.CNDumpInsertWriteFailedInjected() {
			candidate.err = moerr.NewInternalErrorNoCtx("fault injection: insert dump write failed")
			return
		}
		if typ == DELETE && objectio.CNDumpDeleteWriteFailedInjected() {
			candidate.err = moerr.NewInternalErrorNoCtx("fault injection: delete dump write failed")
			return
		}
		relation := tables[candidate.key.tableKey]
		candidate.table = cloneSourceTable(relation)
		if typ == INSERT {
			candidate.writer = colexec.NewCNS3DataWriterForService(
				txn.proc.GetService(), txn.proc.GetMPool(), fs, relation.GetTableDef(ctx),
				workspaceDumpWriteS3Threshold, false, txn.dumpSinkerCapacityOption(),
			)
		} else {
			pk := plan2.PkColByTableDef(relation.GetTableDef(ctx))
			candidate.writer = colexec.NewCNS3TombstoneWriterForService(
				txn.proc.GetService(), txn.proc.GetMPool(), fs, plan2.ExprType2Type(&pk.Typ),
				workspaceDumpWriteS3Threshold, txn.dumpSinkerCapacityOption(),
			)
		}
		for _, rows := range mp[candidate.key] {
			if err := candidate.writer.Write(ctx, rows); err != nil {
				candidate.err = err
				return
			}
		}
		if typ == INSERT && objectio.CNDumpInsertSyncFailedInjected() {
			candidate.err = moerr.NewInternalErrorNoCtx("fault injection: insert dump sync failed")
			return
		}
		if typ == DELETE && objectio.CNDumpDeleteSyncFailedInjected() {
			candidate.err = moerr.NewInternalErrorNoCtx("fault injection: delete dump sync failed")
			return
		}
		stats, err := candidate.writer.Sync(ctx)
		if err != nil {
			candidate.err = err
			return
		}
		candidate.location = stats[0].ObjectLocation().String()
		candidate.batch, candidate.err = candidate.writer.FillBlockInfoBat(txn.proc.Mp())
	}

	abandon := func(candidate *spill) {
		if candidate.writer == nil {
			return
		}
		// A writer whose file entry never landed remains the only owner of
		// its files. Move the names and their reservations into the same
		// deferred cleanup used at the statement boundary (issue #25590).
		files := candidate.writer.AbandonAndRetainableNames()
		candidate.writer.Close()
		candidate.writer = nil
		if len(files) == 0 {
			return
		}
		for _, name := range files {
			txn.pendingObjectCleanup = append(txn.pendingObjectCleanup, pendingObjectCleanupItem{name: name})
		}
		if txn.engine != nil {
			txn.convertDumpedReservationsLocked(files)
		}
		logutil.Warn("WORKSPACE-PENDING-CLEANUP-RETAKE",
			zap.Strings("files", files),
			zap.String("reason", "publication failed: the statement path performs no deletion (issue #25590 round-15 review)"),
			zap.String("txn", hex.EncodeToString(txn.op.Txn().ID)),
		)
	}

	published := make(map[int]bool)
	var publishErr error
	writeGroup := func(group []spill) {
		prepareRegion := gotrace.StartRegion(ctx, "txn spill prepare files")
		var prepareErr error
		if len(group) == 1 {
			prepare(ctx, &group[0])
			prepareErr = group[0].err
		} else {
			prepareCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			var firstFailure sync.Once
			var workers sync.WaitGroup
			for i := range group {
				workers.Go(func() {
					prepare(prepareCtx, &group[i])
					if err := group[i].err; err != nil {
						firstFailure.Do(func() {
							// Record before cancellation can wake an earlier peer.
							prepareErr = err
							cancel()
						})
					}
				})
			}
			workers.Wait()
			// Successful writers retain a live context through publication;
			// failed writers have all joined before their resources are reclaimed.
		}
		prepareRegion.End()
		defer gotrace.StartRegion(ctx, "txn spill record files").End()

		// A panic during recording must still release the writers for
		// every file that did not reach the workspace.
		defer func() {
			for i := range group {
				abandon(&group[i])
			}
		}()
		if prepareErr != nil {
			publishErr = prepareErr
			return
		}
		for i := range group {
			candidate := &group[i]
			table, key := candidate.table, candidate.key
			attrs := catalog.ObjectInsertAttrs
			if typ == DELETE {
				attrs = catalog.ObjectDeleteAttrs
			}
			publishErr = txn.writeFileLockedWithAutoIncrEpochKnown(
				typ, table.accountId, table.db.databaseId, table.tableId,
				table.db.databaseName, table.tableName, candidate.location,
				candidate.batch, attrs, table.getTxn().tnStores[0],
				key.autoIncrEpoch, key.autoIncrEpochKnown,
			)
			if publishErr != nil {
				return
			}
			for _, idx := range mpIdxs[key] {
				published[idx] = true
			}
			if typ == INSERT {
				*pkCount += mpRows[key]
			}
			publishErr = candidate.writer.CloseWithCleanup(ctx, nil)
			candidate.writer = nil
			if typ == DELETE && objectio.CNDumpDeleteCloseFailedInjected() {
				publishErr = moerr.NewInternalErrorNoCtx("fault injection: delete dump close failed")
			}
			if publishErr != nil {
				return
			}
		}
	}

	const spillWriters = 16
	group := make([]spill, 0, spillWriters)
	var groupBytes uint64
	for key := range mp {
		// Keep large table spills serial. Across small tables, bound the
		// input bytes simultaneously handed to writers by the existing
		// write workspace threshold.
		var tableBytes uint64
		if parallel {
			for _, idx := range mpIdxs[key] {
				tableBytes += txn.writes[idx].accountedSize
			}
		}
		if len(group) != 0 && (len(group) == spillWriters || groupBytes+tableBytes > txn.engine.config.writeWorkspaceThreshold) {
			writeGroup(group)
			if publishErr != nil {
				break
			}
			group = group[:0]
			groupBytes = 0
		}
		group = append(group, spill{key: key})
		groupBytes += tableBytes
		if !parallel {
			writeGroup(group)
			if publishErr != nil {
				break
			}
			group = group[:0]
		}
	}
	if publishErr == nil && len(group) != 0 {
		writeGroup(group)
	}

	// Retire exactly the published sources, compacting in place: every
	// other entry — an unpublished staging's source, or one a publication
	// appended — stays raw and accounted, so the workspace a failed dump
	// leaves behind is the one the statements actually produced.
	if len(published) > 0 {
		writes := txn.writes
		w := offset
		for i := offset; i < stagedEnd; i++ {
			if published[i] {
				// The published source leaves the workspace entirely:
				// refund its hydrated key index through the same
				// batching-mutation choke point the shrink and entry
				// release paths use before its batch is cleaned
				// (issue #26796 ownership).
				txn.unaccountInsertKeyOffsetsLocked(&writes[i])
				txn.unaccountWorkspaceEntryLocked(&writes[i])
				writes[i].bat.Clean(txn.workspaceMP())
				continue
			}
			writes[w] = writes[i]
			w++
		}
		if drop := stagedEnd - w; drop > 0 {
			copy(writes[w:], writes[stagedEnd:])
			txn.writes = writes[:len(writes)-drop]
			// Drop the vacated tail's stale Entry references through the
			// original full-length slice so the truncated workspace cannot
			// pin retired batches (same contract as clearVacatedWriteSlots
			// callers on main, issue #26796).
			clearVacatedWriteSlots(txn.writes, len(txn.writes), len(writes))
		}
	}

	return publishErr
}
