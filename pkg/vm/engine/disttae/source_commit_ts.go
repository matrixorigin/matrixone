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

package disttae

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
)

// SourceCommitTS returns the timestamp an async index watermark must cover for
// this relation's partition state at the transaction snapshot. It is the max of
// outstanding source DML commits and the partition-state retention boundary:
// entries before that boundary may have been truncated from local state.
// Transaction workspace writes intentionally fail closed: they are visible to
// the query but cannot have reached ISCP yet.
func (tbl *txnTable) SourceCommitTS(ctx context.Context, mustExceed types.TS) (types.TS, error) {
	// The workspace write list is guarded by the transaction mutex and re-sliced
	// in place by concurrent dumps/compactions; read it under the lock.
	if tbl.hasTransactionLocalWrites() {
		return types.TS{}, moerr.NewInternalErrorNoCtx("source commit ts is unavailable with transaction-local writes")
	}
	return tbl.sourceCommitTSFromPartitionState(ctx, mustExceed)
}

func (tbl *txnTable) SourceCommitTSAfterCopy(
	ctx context.Context, mustExceed types.TS,
) (types.TS, error) {
	return tbl.sourceCommitTSFromPartitionState(ctx, mustExceed)
}

func (tbl *txnTable) sourceCommitTSFromPartitionState(
	ctx context.Context, mustExceed types.TS,
) (types.TS, error) {
	state, err := tbl.getPartitionState(ctx)
	if err != nil {
		return types.TS{}, err
	}
	proc := tbl.proc.Load()
	if proc == nil {
		return types.TS{}, moerr.NewInternalErrorNoCtx("source commit ts has no process")
	}
	info, err := state.SourceCommitTSAt(
		ctx,
		types.TimestampToTS(tbl.getTxn().op.SnapshotTS()),
		proc.GetFileService(),
		proc.Mp(),
		mustExceed,
	)
	if err != nil {
		return types.TS{}, err
	}
	return info.Max(), nil
}

func (tbl *txnTable) hasTransactionLocalWrites() bool {
	txn := tbl.getTxn()
	txn.Lock()
	defer txn.Unlock()
	for _, entry := range txn.writes {
		if entry.tableId == tbl.tableId && entry.bat != nil && entry.bat.RowCount() > 0 {
			return true
		}
	}
	return false
}

func (tbl *txnTable) SourceVisibleAtSnapshot(ctx context.Context) (bool, error) {
	created, err := tbl.CreatedInCurrentTxn(ctx)
	if err != nil || created {
		return false, err
	}
	return !tbl.hasTransactionLocalWrites(), nil
}

func (tbl *txnTableDelegate) SourceVisibleAtSnapshot(ctx context.Context) (bool, error) {
	if tbl.combined.is {
		return false, moerr.NewNotSupported(ctx, "historical IVF cohorts on partitioned tables")
	}
	return tbl.origin.SourceVisibleAtSnapshot(ctx)
}

func (tbl *txnTableDelegate) SourceCommitTS(ctx context.Context, mustExceed types.TS) (types.TS, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.SourceCommitTS(ctx, mustExceed)
	}
	return tbl.origin.SourceCommitTS(ctx, mustExceed)
}

func (tbl *txnTableDelegate) SourceCommitTSAfterCopy(
	ctx context.Context, mustExceed types.TS,
) (types.TS, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.SourceCommitTSAfterCopy(ctx, mustExceed)
	}
	return tbl.origin.SourceCommitTSAfterCopy(ctx, mustExceed)
}

func (t *combinedTxnTable) SourceCommitTS(ctx context.Context, mustExceed types.TS) (types.TS, error) {
	return t.sourceCommitTS(ctx, mustExceed, false)
}

func (t *combinedTxnTable) SourceCommitTSAfterCopy(
	ctx context.Context, mustExceed types.TS,
) (types.TS, error) {
	return t.sourceCommitTS(ctx, mustExceed, true)
}

func (t *combinedTxnTable) sourceCommitTS(
	ctx context.Context, mustExceed types.TS, excludeTransactionLocalWrites bool,
) (types.TS, error) {
	if t.tablesFunc == nil {
		return types.TS{}, moerr.NewInternalErrorNoCtx("source commit ts has no partitioned members")
	}
	relations, err := t.tablesFunc()
	if err != nil {
		return types.TS{}, err
	}
	maxTS := types.TS{}
	for _, relation := range relations {
		var sourceTS types.TS
		var err error
		if excludeTransactionLocalWrites {
			afterCopy, ok := relation.(engine.SourceCommitTSAfterCopyProvider)
			if !ok {
				return types.TS{}, moerr.NewInternalErrorNoCtx(
					"source commit ts after copy is unavailable for a partition member",
				)
			}
			sourceTS, err = afterCopy.SourceCommitTSAfterCopy(ctx, mustExceed)
		} else {
			provider, ok := relation.(engine.SourceCommitTSProvider)
			if !ok {
				return types.TS{}, moerr.NewInternalErrorNoCtx(
					"source commit ts is unavailable for a partition member",
				)
			}
			sourceTS, err = provider.SourceCommitTS(ctx, mustExceed)
		}
		if err != nil {
			return types.TS{}, err
		}
		if maxTS.IsEmpty() || sourceTS.GT(&maxTS) {
			maxTS = sourceTS
		}
		if !mustExceed.IsEmpty() && maxTS.GT(&mustExceed) {
			return maxTS, nil
		}
	}
	return maxTS, nil
}

// AlterCopyChangedKeys returns a complete set or no keys. Inspect one immutable
// state: a flush between two snapshots could otherwise move a change from the
// row scan into an object we already checked.
func (tbl *txnTable) AlterCopyChangedKeys(ctx context.Context, from, to types.TS) ([]int64, error) {
	if tbl.primarySeqnum < 0 || tbl.hasTransactionLocalWrites() || from.IsEmpty() || !from.LT(&to) ||
		to != types.TimestampToTS(tbl.getTxn().op.SnapshotTS()) {
		return nil, nil
	}
	state, err := tbl.getPartitionState(ctx)
	if err != nil {
		return nil, err
	}
	start := state.GetStart()
	if start.GT(&from) {
		return nil, nil
	}
	keys, err := alterCopyReplayKeys(ctx, state.NewRawReplayRowsIter(), from, to)
	if err != nil || len(keys) == 0 {
		return nil, err
	}
	// Empty mustExceed disables the in-memory short circuit. Even one
	// persisted change makes the replay key set insufficient.
	proc := tbl.proc.Load()
	if proc == nil {
		return nil, nil
	}
	info, err := state.SourceCommitTSAt(ctx, to, proc.GetFileService(), proc.Mp(), types.TS{})
	if err != nil {
		return nil, err
	}
	info.InMemory = types.TS{}
	persisted := info.Max()
	if persisted.GT(&from) {
		return nil, nil
	}
	return keys, nil
}

func (tbl *txnTableDelegate) AlterCopyChangedKeys(ctx context.Context, from, to types.TS) ([]int64, error) {
	if tbl.combined.is || tbl.shard.is {
		return nil, nil
	}
	return tbl.origin.AlterCopyChangedKeys(ctx, from, to)
}

// Both inserts and deletes carry the packed primary key even when replay
// has already dropped the batch payload. Bound history traversal and SQL size.
func alterCopyReplayKeys(ctx context.Context, rows logtailreplay.RowsIter, from, to types.TS) ([]int64, error) {
	defer rows.Close()
	const maxKeys = 256
	seen := make(map[int64]struct{})
	var keys []int64
	for scanned := 0; rows.Next(); scanned++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if scanned >= 65536 {
			return nil, nil
		}
		r := rows.Entry()
		if r.Time.LE(&from) || r.Time.GT(&to) {
			continue
		}
		if len(r.PrimaryIndexBytes) == 0 || len(r.PrimaryIndexBytes) > 10 {
			return nil, nil
		}
		tuple, err := types.Unpack(r.PrimaryIndexBytes)
		if err != nil || len(tuple) != 1 {
			return nil, nil
		}
		var key int64
		switch n := tuple[0].(type) {
		case int8:
			key = int64(n)
		case int16:
			key = int64(n)
		case int32:
			key = int64(n)
		case int64:
			key = n
		default:
			return nil, nil
		}
		if _, ok := seen[key]; !ok {
			if len(keys) >= maxKeys {
				return nil, nil
			}
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
	}
	return keys, nil
}
