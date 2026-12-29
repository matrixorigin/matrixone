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
	"path"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
)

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

// Before the first compaction TN can return the global snapshot and its
// suffix only. The global snapshot omits retired catalog objects. Recover
// those rows from the same pinned roots as checkpoint replay, including
// the original IDs of tables replaced by a full-table DELETE.
func addPITRPrefix(
	ctx context.Context, sid string, dst fileservice.FileService,
	copied []*taeFile, pitr *logtail.BackupPITR, cut types.TS,
) error {
	var latest, global, compacted ioutil.TSRangeFile
	// copyCheckpointDir emits files in end timestamp order.
	for _, f := range copied {
		m := ioutil.DecodeTSRangeFile(path.Base(f.path))
		if m.IsCompactExt() {
			compacted = m
		} else if m.IsMetadataFile() {
			latest = m
			if m.GetStart().IsEmpty() {
				global = m
			}
		}
	}
	if global.GetName() == "" {
		return nil
	}
	roots := []ioutil.TSRangeFile{latest}
	if latest.GetName() != global.GetName() {
		roots = append(roots, global)
	}
	for _, root := range roots {
		entries, err := checkpoint.ReadEntriesFromMeta(ctx, sid, ioutil.GetCheckpointDir(), root.GetName(), 0, nil, engine.CheckpointAllocator, dst)
		if err != nil {
			return err
		}
		for _, e := range entries {
			end := e.GetEnd()
			if !(e.IsIncremental() || e.IsBackup()) || !end.GT(compacted.GetEnd()) || end.GT(&cut) {
				continue
			}
			loc := e.GetLocation()
			if loc.IsEmpty() {
				return moerr.NewInternalError(ctx, "missing PITR checkpoint location")
			}
			pitr.AddCheckpoint(loc, e.GetVersion(), nil)
		}
	}
	return nil
}
