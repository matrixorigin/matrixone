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
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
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

type workspaceDumpJob struct {
	key        workspaceTableKey
	definition *plan.TableDef
	indexes    []int
	size       uint64
	metadata   *batch.Batch
	fileName   string
	persisted  []string
}

// Workers materialize independent groups. The transaction owner stages their
// records at the original anchors after all producers have joined.
func (txn *Transaction) spillWorkspaceBatchesLocked(
	ctx context.Context, fs fileservice.FileService, typ int,
	jobs []workspaceDumpJob, parallel bool,
) (prepared workspaceDumpStage, err error) {
	defer func() {
		for i := range jobs {
			job := &jobs[i]
			if job.metadata != nil {
				job.metadata.Clean(txn.proc.Mp())
			}
		}
		if err != nil {
			prepared.abort(txn)
			err = errors.Join(err, txn.handoffPendingObjectCleanupLocked(false))
		}
	}()
	materialize := func(runCtx context.Context, job *workspaceDumpJob) (err error) {
		defer func() {
			if failure := recover(); failure != nil {
				err = moerr.ConvertPanicError(runCtx, failure)
			}
		}()
		if err := runCtx.Err(); err != nil {
			return err
		}
		var writer *colexec.CNS3Writer
		if typ == INSERT {
			writer = colexec.NewCNS3DataWriter(txn.proc.Mp(), fs, job.definition, -1, false, txn.dumpSinkerCapacityOption())
		} else {
			pk := plan2.PkColByTableDef(job.definition)
			writer = colexec.NewCNS3TombstoneWriter(txn.proc.Mp(), fs, plan2.ExprType2Type(&pk.Typ), -1, txn.dumpSinkerCapacityOption())
		}
		defer func() {
			job.persisted = writer.AbandonAndRetainableNames()
			err = errors.Join(err, writer.Close())
		}()
		for _, index := range job.indexes {
			src := txn.writes[index].bat
			var view batch.Batch
			view.Attrs, view.Vecs = src.Attrs, src.Vecs
			if typ == INSERT {
				view.Attrs, view.Vecs = src.Attrs[1:], src.Vecs[1:]
			}
			view.Recursive, view.ShuffleIDX = src.Recursive, src.ShuffleIDX
			view.SetRowCount(src.RowCount())
			if err := txn.writeWorkspaceSpillBatch(runCtx, writer, &view, txn.batchSelectList[src]); err != nil {
				return err
			}
		}
		stats, err := writer.Sync(runCtx)
		if err != nil {
			return err
		}
		if len(stats) == 0 {
			return nil // Every row was already deleted.
		}
		job.fileName = stats[0].ObjectLocation().String()
		meta, err := writer.FillBlockInfoBat()
		if err != nil {
			return err
		}
		job.metadata, err = meta.Dup(txn.proc.Mp())
		return err
	}
	if !parallel || txn.writeWorkspaceThreshold == 0 || len(jobs) <= 1 {
		for i := range jobs {
			if err = materialize(ctx, &jobs[i]); err != nil {
				break
			}
		}
	} else {
		group, workCtx := errgroup.WithContext(ctx)
		group.SetLimit(min(16, 2*runtime.GOMAXPROCS(0)))
		bytes := semaphore.NewWeighted(int64(txn.writeWorkspaceThreshold))
		for i := range jobs {
			job := &jobs[i]
			weight := int64(min(job.size, txn.writeWorkspaceThreshold))
			if err = bytes.Acquire(workCtx, weight); err != nil {
				break
			}
			group.Go(func() error {
				defer bytes.Release(weight)
				return materialize(workCtx, job)
			})
		}
		if workerErr := group.Wait(); workerErr != nil {
			err = workerErr
		}
	}
	for i := range jobs {
		prepared.persisted = append(prepared.persisted, jobs[i].persisted...)
	}
	if err != nil {
		return prepared, err
	}
	if err := context.Cause(ctx); err != nil {
		return prepared, err
	}
	for i := range jobs {
		job := &jobs[i]
		prepared.retired = append(prepared.retired, job.indexes...)
		if job.metadata == nil {
			continue
		}
		anchor := job.indexes[0]
		e := txn.writes[anchor]
		record, err := txn.stageWorkspaceRecordLocked(typ, e.accountId, e.databaseId, e.tableId,
			e.databaseName, e.tableName, job.fileName, job.metadata, e.tnStore,
			job.key.autoIncrEpoch, job.key.autoIncrEpochKnown, false)
		if err != nil {
			return prepared, err
		}
		prepared.records = append(prepared.records, record)
		prepared.anchors = append(prepared.anchors, anchor)
	}
	return prepared, nil
}

// Pending row deletes are applied to a scratch batch. The original and its
// selections remain available if any table fails to spill.
func (txn *Transaction) writeWorkspaceSpillBatch(
	ctx context.Context, writer *colexec.CNS3Writer, src *batch.Batch, pending []int64,
) error {
	if len(pending) == 0 {
		return writer.Write(ctx, src)
	}
	deleted := slices.Clone(pending)
	slices.Sort(deleted)
	keep := vector.GetSels()
	defer func() { vector.PutSels(keep) }()
	for row := int64(0); row < int64(src.RowCount()); row++ {
		for len(deleted) > 0 && deleted[0] < row {
			deleted = deleted[1:]
		}
		if len(deleted) == 0 || deleted[0] != row {
			keep = append(keep, row)
		}
	}
	if len(keep) == 0 {
		return nil
	}
	dst := batch.New(src.Attrs)
	defer dst.Clean(txn.proc.Mp())
	for i, v := range src.Vecs {
		dst.Vecs[i] = vector.NewVec(*v.GetType())
	}
	if err := dst.Union(src, keep, txn.proc.Mp()); err != nil {
		return err
	}
	return writer.Write(ctx, dst)
}
