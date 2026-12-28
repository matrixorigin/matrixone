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

package disttae

import (
	"cmp"
	"context"
	"encoding/hex"
	"runtime"
	gotrace "runtime/trace"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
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
		files    []string
		size     uint64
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
		metadata, err := candidate.writer.FillBlockInfoBat(txn.proc.Mp())
		if err != nil {
			candidate.err = err
			return
		}
		candidate.batch, candidate.err = metadata.Dup(txn.proc.Mp())
		if candidate.err != nil {
			return
		}
		// Sync joined every upload. Keep the publication metadata and the
		// existing per-object reservations, but release the writer's buffers
		// before the next independent table acquires its input-byte budget.
		candidate.files = candidate.writer.PersistedNames()
		candidate.err = candidate.writer.Close()
		candidate.writer = nil
	}

	abandon := func(candidate *spill) {
		if candidate.batch != nil {
			candidate.batch.Clean(txn.proc.Mp())
			candidate.batch = nil
		}
		// A writer whose file entry never landed remains the only owner of
		// its files. Move the names and their reservations into the same
		// deferred cleanup used at the statement boundary (issue #25590).
		files := candidate.files
		candidate.files = nil
		if candidate.writer != nil {
			files = append(files, candidate.writer.AbandonAndRetainableNames()...)
			candidate.writer.Close()
			candidate.writer = nil
		}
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

	jobs := make([]spill, 0, len(mp))
	for key := range mp {
		var size uint64
		for _, idx := range mpIdxs[key] {
			size += txn.writes[idx].accountedSize
		}
		jobs = append(jobs, spill{key: key, size: size})
	}
	defer func() {
		for i := range jobs {
			abandon(&jobs[i])
		}
	}()

	published := make(map[int]bool)
	publish := func(candidate *spill) error {
		defer gotrace.StartRegion(ctx, "txn spill record files").End()
		if err := ctx.Err(); err != nil {
			return err
		}
		table, key := candidate.table, candidate.key
		attrs := catalog.ObjectInsertAttrs
		if typ == DELETE {
			attrs = catalog.ObjectDeleteAttrs
		}
		var spilledSeq uint32
		if typ == INSERT {
			for _, idx := range mpIdxs[key] {
				if seq := txn.writes[idx].writtenNextColSeqnum; seq != 0 && (spilledSeq == 0 || seq < spilledSeq) {
					spilledSeq = seq
				}
			}
			if spilledSeq == 0 {
				spilledSeq = table.effectiveNextColSeqnum()
			}
		}
		if err := txn.writeFileLockedWithAutoIncrEpochAndSeqnum(
			typ, table.accountId, table.db.databaseId, table.tableId,
			table.db.databaseName, table.tableName, candidate.location,
			candidate.batch, attrs, table.getTxn().tnStores[0],
			key.autoIncrEpoch, key.autoIncrEpochKnown, spilledSeq,
		); err != nil {
			return err
		}
		// The workspace record now owns these files and their reservations.
		candidate.files = nil
		candidate.batch.Clean(txn.proc.Mp())
		candidate.batch = nil
		for _, idx := range mpIdxs[key] {
			published[idx] = true
		}
		if typ == INSERT {
			*pkCount += mpRows[key]
		}
		if typ == DELETE && objectio.CNDumpDeleteCloseFailedInjected() {
			return moerr.NewInternalErrorNoCtx("fault injection: delete dump close failed")
		}
		return nil
	}

	prepareJobs := func() error {
		defer gotrace.StartRegion(ctx, "txn spill prepare files").End()
		group, workCtx := errgroup.WithContext(ctx)
		group.SetLimit(min(16, 2*runtime.GOMAXPROCS(0)))
		budget := txn.engine.config.writeWorkspaceThreshold
		bytes := semaphore.NewWeighted(int64(budget))
		var admissionErr error
		for i := range jobs {
			candidate := &jobs[i]
			// An oversized table consumes the whole budget and runs alone.
			weight := int64(min(candidate.size, budget))
			if admissionErr = bytes.Acquire(workCtx, weight); admissionErr != nil {
				break
			}
			group.Go(func() error {
				defer bytes.Release(weight)
				prepare(workCtx, candidate)
				return candidate.err
			})
		}
		if err := group.Wait(); err != nil {
			return err
		}
		return admissionErr
	}
	var publishErr error
	if parallel && txn.engine.config.writeWorkspaceThreshold != 0 {
		publishErr = prepareJobs()
		if publishErr == nil {
			for i := range jobs {
				if publishErr = publish(&jobs[i]); publishErr != nil {
					break
				}
			}
		}
	} else {
		// Statement admission keeps its sequential publication boundaries.
		for i := range jobs {
			prepare(ctx, &jobs[i])
			publishErr = jobs[i].err
			if publishErr == nil {
				publishErr = publish(&jobs[i])
			}
			if publishErr != nil {
				break
			}
		}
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
