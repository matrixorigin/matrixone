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
	"errors"
	"runtime"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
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
		f.bytes += uint64(e.bat.Size())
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

// spillWorkspaceBatchesLocked materializes independent table batches under the
// existing concurrency and byte bounds. Workers only own writers; publication
// into the transaction and cleanup of unpublished outputs remain with the owner.
func (txn *Transaction) spillWorkspaceBatchesLocked(
	ctx context.Context, fs fileservice.FileService, typ int,
	mp map[workspaceTableKey][]*batch.Batch, tables map[tableKey]engine.Relation,
	parallel bool,
) (err error) {
	if len(mp) == 0 {
		return nil
	}
	owner := txn.engine.NewLocalInsertObjectStream()
	if owner == nil {
		return moerr.NewInternalErrorNoCtx("missing object reservation registry for workspace spill")
	}
	if err := owner.Begin(ctx); err != nil {
		return err
	}
	// Reserve before upload, adopt after publication, and retain every other
	// output in the CN cleanup owner after all producers and writers stop.
	defer owner.Finish()
	// Workers own their writers. Only the transaction owner publishes records.
	type dumpJob struct {
		key        workspaceTableKey
		table      *txnTable
		definition *plan.TableDef
		batches    []*batch.Batch
		size       uint64
		writer     *colexec.CNS3Writer
		metadata   *batch.Batch
		fileName   string
		objects    []objectio.ObjectId
	}
	jobs := make([]dumpJob, 0, len(mp))
	for key, batches := range mp {
		relation := tables[key.tableKey]
		table, ok := relation.(*txnTable)
		if !ok {
			table = relation.(*txnTableDelegate).origin
		}
		var size uint64
		for _, bat := range batches {
			size += uint64(bat.Size())
		}
		jobs = append(jobs, dumpJob{key: key, table: table, definition: table.GetTableDef(txn.proc.Ctx), batches: batches, size: size})
	}
	defer func() {
		for i := range jobs {
			job := &jobs[i]
			if job.writer != nil {
				err = errors.Join(err, job.writer.Close())
			}
			if job.metadata != nil {
				job.metadata.Clean(txn.proc.GetMPool())
			}
		}
	}()
	materialize := func(runCtx context.Context, job *dumpJob) (err error) {
		defer func() {
			if failure := recover(); failure != nil {
				err = moerr.ConvertPanicError(runCtx, failure)
			}
		}()
		if err := runCtx.Err(); err != nil {
			return err
		}
		if typ == INSERT {
			job.writer = colexec.NewCNS3DataWriter(txn.proc.GetMPool(), fs, job.definition, -1, false,
				ioutil.WithObjectReservation(owner.Reserve))
		} else {
			pk := plan2.PkColByTableDef(job.definition)
			job.writer = colexec.NewCNS3TombstoneWriter(txn.proc.GetMPool(), fs, plan2.ExprType2Type(&pk.Typ), -1,
				ioutil.WithObjectReservation(owner.Reserve))
		}
		for _, bat := range job.batches {
			if err = job.writer.Write(runCtx, bat); err != nil {
				return err
			}
		}
		stats, err := job.writer.Sync(runCtx)
		if err != nil {
			return err
		}
		job.fileName = stats[0].ObjectLocation().String()
		metadata, err := job.writer.FillBlockInfoBat()
		if err != nil {
			return err
		}
		owned, err := metadata.Dup(txn.proc.GetMPool())
		if err != nil {
			return err
		}
		transferred := false
		defer func() {
			if !transferred {
				owned.Clean(txn.proc.GetMPool())
			}
		}()
		objects := make([]objectio.ObjectId, 0, len(stats))
		for _, stat := range stats {
			objects = append(objects, *stat.ObjectName().ObjectId())
		}
		// Sync has completed every upload. Drop the writer's buffers before
		// releasing its byte reservation; this call then owns only small
		// output metadata and the files until publication or discard.
		if err := job.writer.Close(); err != nil {
			return err
		}
		job.writer = nil
		job.metadata, job.objects = owned, objects
		transferred = true
		return nil
	}
	publish := func(job *dumpJob) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		table := job.table
		if err := txn.writeFileLockedWithAutoIncrEpochKnown(typ, table.accountId, table.db.databaseId,
			table.tableId, table.db.databaseName, table.tableName, job.fileName, job.metadata,
			txn.tnStores[0], job.key.autoIncrEpoch, job.key.autoIncrEpochKnown); err != nil {
			return err
		}
		for _, id := range job.objects {
			owner.Adopt(id)
		}
		job.metadata.Clean(txn.proc.GetMPool())
		job.metadata, job.objects = nil, nil
		return nil
	}
	if !parallel || txn.writeWorkspaceThreshold == 0 {
		for i := range jobs {
			if err := materialize(ctx, &jobs[i]); err != nil {
				return err
			}
			if err := publish(&jobs[i]); err != nil {
				return err
			}
		}
		return nil
	}
	limit := min(16, 2*runtime.GOMAXPROCS(0))
	group, workCtx := errgroup.WithContext(ctx)
	group.SetLimit(limit)
	budget := int64(txn.writeWorkspaceThreshold)
	bytes := semaphore.NewWeighted(budget)
	var admissionErr error
	for i := range jobs {
		job := &jobs[i]
		// An indivisible table larger than the budget still runs alone,
		// exactly as before. Finished jobs hold no writer buffers and may
		// immediately admit another table without waiting for slow peers.
		weight := int64(min(job.size, txn.writeWorkspaceThreshold))
		if admissionErr = bytes.Acquire(workCtx, weight); admissionErr != nil {
			break
		}
		group.Go(func() error {
			defer bytes.Release(weight)
			return materialize(workCtx, job)
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	if admissionErr != nil {
		return admissionErr
	}
	// A failed materialization publishes none of this spill's outputs.
	// Only the owner mutates the transaction, after every producer joined.
	for i := range jobs {
		if err := publish(&jobs[i]); err != nil {
			return err
		}
	}
	return nil
}
