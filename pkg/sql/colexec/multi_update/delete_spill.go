// Copyright 2021-2024 Matrix Origin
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

package multi_update

import (
	"context"
	"errors"
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/deletion"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type deleteWriter interface {
	WriteOwned(context.Context, *batch.Batch) (bool, error)
	Sync(context.Context) ([]objectio.ObjectStats, error)
	FillBlockInfoBat() (*batch.Batch, error)
	Close() error
	Discard(context.Context) error
}

// A low cardinality estimate can leave a large DELETE on the table path.
// Count actual rowid/PK bytes after NULL filtering. Keep the prefix in the
// workspace and stage subsequent committed rows as ordinary tombstones.
func (update *MultiUpdate) spillDeleteBatch(proc *process.Process, bat *batch.Batch, idx int) bool {
	ctr := &update.ctr
	if update.Action != UpdateWriteTable || ctr.action != actionDelete || update.delegated || update.IsRemote || proc.Base.ImportMemory != nil {
		return false
	}
	if ctr.deleteWriters == nil {
		if ctr.deleteBytes < DeleteWriteS3Threshold {
			ctr.deleteBytes += uint64(bat.Size())
			if ctr.deleteBytes < DeleteWriteS3Threshold {
				return false
			}
		}
		for _, c := range update.MultiUpdateCtx {
			source := ctr.updateCtxInfos[c.TableDef.Name].Source
			if len(c.InsertCols) != 0 || len(c.DeleteCols) != 2 || len(c.PartitionCols) != 0 ||
				features.IsPartitioned(c.TableDef.FeatureFlag) || source.GetEngineType() != engine.Disttae ||
				catalog.IsSystemTable(source.GetTableID(proc.Ctx)) {
				return false
			}
		}
		ctr.deleteWriters = make([]deleteWriter, len(update.MultiUpdateCtx))
	}
	// A workspace delete must cancel pending inserts or record offsets of
	// flushed CN blocks. Preserve the original path for the entire mixed batch.
	server := colexec.MustGetServer(proc.GetService())
	txnID := proc.GetTxnOperator().Txn().ID
	tableID := ctr.updateCtxInfos[update.MultiUpdateCtx[idx].TableDef.Name].Source.GetTableID(proc.Ctx)
	for _, row := range vector.MustFixedColWithTypeCheck[types.Rowid](bat.Vecs[0]) {
		seg := row.BorrowSegmentID()
		if seg.EQ(&colexec.TxnWorkspaceSegment) || server.GetCnSegmentType(seg, tableID, txnID) == colexec.TxnWorkspaceUnCommitType {
			return false
		}
	}
	return true
}

func (update *MultiUpdate) writeDeleteBatch(proc *process.Process, analyzer process.Analyzer, idx int, bat *batch.Batch) error {
	ctr := &update.ctr
	if ctr.deleteWriters[idx] == nil {
		fs, err := colexec.GetSharedFSFromProc(proc)
		if err != nil {
			return err
		}
		// Share the run budget across the base table and its indexes.
		limit := max(1, int(DeleteWriteS3Threshold)/len(ctr.deleteWriters))
		ctr.deleteWriters[idx] = colexec.NewCNS3TombstoneWriter(proc.Mp(), fs, *bat.Vecs[1].GetType(), limit)
	}
	ctx := perfcounter.AttachS3RequestKey(proc.Ctx, analyzer.GetOpCounterSet())
	owned, err := process.MeasureFilesystemWait(analyzer, func() (bool, error) {
		return ctr.deleteWriters[idx].WriteOwned(ctx, bat)
	})
	if owned {
		// The sinker also owns the batch on a failed spill after handoff.
		ctr.deleteBuf[idx] = nil
	}
	return err
}

func (update *MultiUpdate) flushDeleteWriters(proc *process.Process, analyzer process.Analyzer) error {
	ctx := perfcounter.AttachS3RequestKey(proc.Ctx, analyzer.GetOpCounterSet())
	for i, w := range update.ctr.deleteWriters {
		if w == nil {
			continue
		}
		err := process.MeasureFilesystemWaitErr(analyzer, func() error {
			stats, err := w.Sync(ctx)
			if err != nil {
				return err
			}
			if len(stats) == 0 {
				return moerr.NewInternalError(ctx, "missing DELETE tombstones")
			}
			meta, err := w.FillBlockInfoBat()
			if err != nil {
				return err
			}
			name := fmt.Sprintf("%s|%d", stats[0].ObjectName().ObjectId()[:], deletion.FlushDeltaLoc)
			source := update.ctr.updateCtxInfos[update.MultiUpdateCtx[i].TableDef.Name].Source
			return source.Delete(ctx, meta, name)
		})
		if err != nil {
			return err
		}
		// The transaction owns these objects now, even if Close or a later
		// target fails. Only unpublished writers may be discarded.
		update.ctr.deleteWriters[i] = nil
		if err = w.Close(); err != nil {
			return err
		}
	}
	update.ctr.deleteWriters = nil
	return nil
}

func (update *MultiUpdate) discardDeleteWriters(proc *process.Process) error {
	if update.ctr.deleteWriters == nil {
		return nil
	}
	ctx, cancel := pendingObjectCleanupContext(proc)
	defer cancel()
	var err error
	for _, w := range update.ctr.deleteWriters {
		if w != nil {
			err = errors.Join(err, w.Discard(ctx))
		}
	}
	update.ctr.deleteWriters = nil
	return err
}
