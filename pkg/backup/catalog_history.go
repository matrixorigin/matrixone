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

package backup

import (
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
)

// A sys-owned account snapshot can outlive the target account. Read its
// original ID at the same cut as the PITR policies, even if there are none.
func backupHistory(ctx context.Context, exec executor.SQLExecutor, cut types.TS) (*logtail.BackupPITR, error) {
	history, err := backupPITR(ctx, exec, cut)
	if err != nil || cut.IsEmpty() {
		return history, err
	}
	sql := fmt.Sprintf("select ts, obj_id from mo_catalog.mo_snapshots {MO_TS = '%s'} where level = 'account'", cut.ToString())
	res, err := exec.Exec(ctx, sql, executor.Options{}.WithAccountID(0))
	if err != nil {
		return nil, err
	}
	if slices.Contains(res.Batches, nil) {
		res.Batches = slices.DeleteFunc(res.Batches, func(b *batch.Batch) bool { return b == nil })
		res.Close()
		return nil, moerr.NewInternalError(ctx, "missing backup snapshot result")
	}
	defer res.Close()
	var points map[uint32][]types.TS
	for _, b := range res.Batches {
		if b.RowCount() == 0 {
			continue
		}
		if len(b.Vecs) != 2 {
			return nil, moerr.NewInternalError(ctx, "incomplete backup snapshot result")
		}
		for col, oid := range []types.T{types.T_int64, types.T_uint64} {
			v := b.Vecs[col]
			if v == nil || v.GetType().Oid != oid || v.Length() != b.RowCount() || v.HasNull() {
				return nil, moerr.NewInternalError(ctx, "invalid backup snapshot result")
			}
		}
		if points == nil {
			points = make(map[uint32][]types.TS)
		}
		for i := 0; i < b.RowCount(); i++ {
			ts := vector.GetFixedAtNoTypeCheck[int64](b.Vecs[0], i)
			id := vector.GetFixedAtNoTypeCheck[uint64](b.Vecs[1], i)
			if ts <= 0 || ts > cut.Physical() || id > math.MaxUint32 {
				return nil, moerr.NewInternalError(ctx, "invalid backup account snapshot")
			}
			points[uint32(id)] = append(points[uint32(id)], types.BuildTS(ts, 0))
		}
	}
	if len(points) != 0 {
		if history == nil {
			history = logtail.NewBackupPITR(cut, 0)
		}
		history.SetAccountSnapshots(points)
	}
	return history, nil
}

// GC protects the entire catalog at the earliest PITR bound, including the
// history used to resolve table identities. Use policies visible at the
// checkpoint cut, not a later policy state observed during the copy.
func backupPITR(ctx context.Context, exec executor.SQLExecutor, cut types.TS) (*logtail.BackupPITR, error) {
	var history *logtail.BackupPITR
	if cut.IsEmpty() {
		return history, nil
	}
	sql := fmt.Sprintf(`select pitr_length, pitr_unit, level, create_time, pitr_id, obj_id,
        (select rel_id from mo_catalog.mo_tables {MO_TS = '%[1]s'}
         where account_id = 0 and reldatabase = 'mo_catalog' and relname = 'mo_pitr')
        from mo_catalog.mo_pitr {MO_TS = '%[1]s'}`, cut.ToString())
	res, err := exec.Exec(ctx, sql, executor.Options{}.WithAccountID(0))
	if err != nil {
		return nil, err
	}
	if slices.Contains(res.Batches, nil) {
		res.Batches = slices.DeleteFunc(res.Batches, func(b *batch.Batch) bool { return b == nil })
		res.Close()
		return nil, moerr.NewInternalError(ctx, "missing PITR policy result")
	}
	defer res.Close()
	for _, b := range res.Batches {
		if b.RowCount() == 0 {
			continue
		}
		if len(b.Vecs) != 7 {
			return nil, moerr.NewInternalError(ctx, "incomplete PITR policy result")
		}
		for col, oid := range []types.T{types.T_uint8, types.T_varchar, types.T_varchar, types.T_int64, types.T_uuid, types.T_uint64, types.T_uint64} {
			v := b.Vecs[col]
			if v == nil || v.GetType().Oid != oid || v.Length() != b.RowCount() || v.HasNull() {
				return nil, moerr.NewInternalError(ctx, "invalid PITR policy result")
			}
		}
		// Keep the same policy set as SnapshotMeta.GetPITR. In particular,
		// inactive bindings may still be needed for historical replay.
		for i := 0; i < b.RowCount(); i++ {
			length := vector.GetFixedAtNoTypeCheck[uint8](b.Vecs[0], i)
			unit, level := b.Vecs[1].GetStringAt(i), b.Vecs[2].GetStringAt(i)
			if history == nil {
				history = logtail.NewBackupPITR(cut, vector.GetFixedAtNoTypeCheck[uint64](b.Vecs[6], i))
			}
			err := history.AddPolicy(ctx, level, unit, length,
				vector.GetFixedAtNoTypeCheck[int64](b.Vecs[3], i),
				vector.GetFixedAtNoTypeCheck[types.Uuid](b.Vecs[4], i),
				vector.GetFixedAtNoTypeCheck[uint64](b.Vecs[5], i),
			)
			if err != nil {
				return nil, err
			}
		}
	}
	return history, nil
}

// GC starts at the roots selected by normal recovery. PITR also needs
// earlier global checkpoints that a historical reader can still select.
type backupCheckpoints struct {
	entries   []*checkpoint.CheckpointEntry
	compacted ioutil.TSRangeFile
}

// Use the metadata selected and ordered by copyCheckpointDir. The order
// of the destination manifest is independent of checkpoint time.
func splitCheckpointMetadata(copied []ioutil.TSRangeFile) ([]ioutil.TSRangeFile, ioutil.TSRangeFile) {
	var compacted ioutil.TSRangeFile
	metas := make([]ioutil.TSRangeFile, 0, len(copied))
	for _, m := range copied {
		if m.IsCompactExt() {
			compacted = m
		} else if m.IsMetadataFile() {
			metas = append(metas, m)
		}
	}
	return metas, compacted
}

// Filter the replay scratch slice in place. Keep the last global at or
// before the policy floor and all later globals above the compacted prefix.
func filterPITRGlobals(metas []ioutil.TSRangeFile, floor, compacted types.TS) []ioutil.TSRangeFile {
	roots := metas[:0]
	for _, m := range metas {
		if !m.GetStart().IsEmpty() || !m.GetEnd().GT(&compacted) {
			continue
		}
		if m.GetEnd().LE(&floor) {
			roots = roots[:0]
		}
		roots = append(roots, m)
	}
	return roots
}

func readBackupCheckpoints(
	ctx context.Context, sid string, dst fileservice.FileService,
	copied []ioutil.TSRangeFile, cut types.TS, pitr *logtail.BackupPITR,
) (backupCheckpoints, error) {
	metas, compacted := splitCheckpointMetadata(copied)
	entries, _, err := checkpoint.ReadReplayEntries(ctx, sid, ioutil.GetCheckpointDir(), metas, dst)
	if err != nil {
		return backupCheckpoints{}, err
	}
	replay := backupCheckpoints{entries: entries, compacted: compacted}
	if pitr == nil {
		return replay, nil
	}
	roots := filterPITRGlobals(metas, pitr.HistoryStart(), *compacted.GetEnd())
	for i, root := range roots {
		// Recovery already read the newest global and the latest suffix.
		// Only the historical roots require additional metadata reads.
		rows := entries
		if i < len(roots)-1 {
			rows, err = checkpoint.ReadEntriesFromMeta(ctx, sid, ioutil.GetCheckpointDir(), root.GetName(), 0, nil, common.CheckpointAllocator, dst)
			if err != nil {
				return backupCheckpoints{}, err
			}
		}
		for _, e := range rows {
			end := e.GetEnd()
			// A metadata batch can also mention expired globals.
			global := e.IsGlobal() && end.EQ(root.GetEnd())
			if !(e.IsIncremental() || e.IsBackup() || global) || !end.GT(compacted.GetEnd()) || end.GT(&cut) {
				continue
			}
			loc := e.GetLocation()
			if loc.IsEmpty() {
				return backupCheckpoints{}, moerr.NewInternalError(ctx, "missing PITR checkpoint location")
			}
			pitr.AddCheckpoint(loc, e.GetVersion(), nil)
		}
	}
	return replay, nil
}
