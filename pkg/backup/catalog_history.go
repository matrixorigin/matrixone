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
	"path"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
)

type checkpointRange struct {
	start, end types.TS
}

type backupCatalog struct {
	start, end types.TS
}

type backupCheckpoints struct {
	entries   []*checkpoint.CheckpointEntry
	compacted *checkpoint.CheckpointEntry
	globalEnd types.TS
}

func readBackupCheckpoints(
	ctx context.Context, sid string, dst fileservice.FileService, copied []*taeFile,
) (backupCheckpoints, error) {
	var replay backupCheckpoints
	metas := make([]ioutil.TSRangeFile, 0, len(copied))
	for _, file := range copied {
		meta := ioutil.DecodeCKPMetaName(path.Base(file.path))
		if meta.IsMetadataFile() || meta.IsCompactExt() {
			metas = append(metas, meta)
		}
	}
	slices.SortFunc(metas, func(a, b ioutil.TSRangeFile) int {
		return a.GetEnd().Compare(b.GetEnd())
	})
	seen := make(map[string]struct{})
	for _, meta := range metas {
		entries, err := checkpoint.ReadEntriesFromMeta(
			ctx, sid, ioutil.GetCheckpointDir(), meta.GetName(), 0, nil, engine.CheckpointAllocator, dst,
		)
		if err != nil {
			return backupCheckpoints{}, err
		}
		if meta.IsCompactExt() {
			found := false
			for _, entry := range entries {
				entryEnd := entry.GetEnd()
				if !entry.IsFinished() || !entry.IsCompact() || !entryEnd.EQ(meta.GetEnd()) {
					continue
				}
				found = true
				if replay.compacted == nil {
					replay.compacted = entry
				} else {
					previous := replay.compacted.GetEnd()
					if entryEnd.GT(&previous) {
						replay.compacted = entry
					}
				}
			}
			if !found {
				return backupCheckpoints{}, moerr.NewInternalErrorf(ctx, "missing compacted checkpoint in %s", meta.GetName())
			}
			continue
		}
		for _, entry := range entries {
			if !entry.IsFinished() {
				continue
			}
			if entry.IsGlobal() {
				end := entry.GetEnd()
				if end.GT(&replay.globalEnd) {
					replay.globalEnd = end
				}
				continue
			}
			if !entry.IsIncremental() && !entry.IsBackup() {
				continue
			}
			loc := entry.GetLocation()
			if loc.IsEmpty() {
				return backupCheckpoints{}, moerr.NewInternalError(ctx, "missing checkpoint location for GC replay")
			}
			key := loc.Name().String()
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			replay.entries = append(replay.entries, entry)
		}
	}
	slices.SortFunc(replay.entries, func(a, b *checkpoint.CheckpointEntry) int {
		aEnd, bEnd := a.GetEnd(), b.GetEnd()
		if cmp := aEnd.Compare(&bEnd); cmp != 0 {
			return cmp
		}
		aStart, bStart := a.GetStart(), b.GetStart()
		return aStart.Compare(&bStart)
	})
	return replay, nil
}

func validateBackupCheckpointContinuity(
	ctx context.Context, baseline types.TS, entries []*checkpoint.CheckpointEntry,
) error {
	frontier := baseline
	anchored := !baseline.IsEmpty()
	for _, entry := range entries {
		start, end := entry.GetStart(), entry.GetEnd()
		if !end.GT(&frontier) {
			continue
		}
		if !anchored {
			if !start.IsEmpty() {
				return moerr.NewInternalErrorf(ctx, "GC backup checkpoint history starts at %s without a root", start.ToString())
			}
			anchored = true
		} else {
			next := frontier.Next()
			if start.GT(&next) {
				return moerr.NewInternalErrorf(ctx, "GC backup checkpoint history gap: covered through %s, next starts at %s", frontier.ToString(), start.ToString())
			}
		}
		frontier = end
	}
	return nil
}

func (c backupCatalog) pending(
	ctx context.Context, fs fileservice.FileService, gcFiles []*taeFile,
) ([]objectio.Location, types.TS, error) {
	if c.end.IsEmpty() {
		return nil, types.TS{}, nil
	}
	paths := make(map[string]struct{}, len(gcFiles))
	for _, file := range gcFiles {
		paths[file.path] = struct{}{}
	}
	snapshot := ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(c.start, c.end))
	account := ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(c.start, c.end))
	if _, ok := paths[snapshot]; !ok {
		return nil, types.TS{}, moerr.NewInternalErrorf(ctx, "missing GC snapshot metadata %s", snapshot)
	}
	if _, ok := paths[account]; !ok {
		return nil, types.TS{}, moerr.NewInternalErrorf(ctx, "missing GC account metadata %s", account)
	}
	locations, err := logtail.LoadPendingCatalogLocations(ctx, snapshot, fs)
	if err != nil {
		return nil, types.TS{}, err
	}
	return locations, c.end, nil
}

func (c backupCatalog) addReplayFiles(
	ctx context.Context, src, dst fileservice.FileService,
	checkpoints backupCheckpoints, gcFiles []*taeFile, files logtail.BackupFiles,
) error {
	pending, through, err := c.pending(ctx, dst, gcFiles)
	if err != nil {
		return err
	}
	baseline := through
	if checkpoints.compacted != nil {
		compactedEnd := checkpoints.compacted.GetEnd()
		if compactedEnd.GT(&baseline) {
			baseline = compactedEnd
		}
	}
	if checkpoints.globalEnd.GT(&baseline) {
		baseline = checkpoints.globalEnd
	}
	if err := validateBackupCheckpointContinuity(ctx, baseline, checkpoints.entries); err != nil {
		return err
	}
	for _, loc := range pending {
		files.Require(loc)
	}

	var compactedEnd types.TS
	if checkpoints.compacted != nil {
		compactedEnd = checkpoints.compacted.GetEnd()
		if compactedEnd.GT(&through) {
			loc := checkpoints.compacted.GetLocation()
			if loc.IsEmpty() {
				return moerr.NewInternalError(ctx, "missing compacted checkpoint location for GC replay")
			}
			if err := logtail.VisitGCBackupFiles(
				ctx, src, loc, checkpoints.compacted.GetVersion(), logtail.GCCompactedCatalog, files.Require,
			); err != nil {
				return err
			}
		}
	}
	for _, entry := range checkpoints.entries {
		end := entry.GetEnd()
		if !end.GT(&compactedEnd) {
			continue
		}
		loc := entry.GetLocation()
		if loc.IsEmpty() {
			return moerr.NewInternalError(ctx, "missing checkpoint location for GC replay")
		}
		replayCatalog := end.GT(&through)
		if file := files[loc.Name().String()]; !replayCatalog && file != nil && file.NeedCopy {
			continue
		}
		mode := logtail.GCCheckpointOnly
		if replayCatalog {
			mode = logtail.GCIncrementalCatalog
		}
		if err := logtail.VisitGCBackupFiles(ctx, src, loc, entry.GetVersion(), mode, files.Require); err != nil {
			return err
		}
	}
	return nil
}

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

// Snapshot replay uses the last global at or before the requested time.
// Its entry can disappear from later metadata while its own file is still
// selectable. Include the predecessor of the policy window and every global
// in the window, plus the latest incremental metadata for the suffix.
func pitrRoots(copied []*taeFile, floor, cut types.TS) ([]ioutil.TSRangeFile, types.TS) {
	var latest ioutil.TSRangeFile
	var compacted types.TS
	var globals []ioutil.TSRangeFile
	// The archive listing is ordered by file name, not by end timestamp.
	for _, f := range copied {
		m := ioutil.DecodeTSRangeFile(path.Base(f.path))
		if m.GetEnd().GT(&cut) {
			continue
		}
		if m.IsCompactExt() {
			if m.GetEnd().GT(&compacted) {
				compacted = *m.GetEnd()
			}
		} else if m.IsMetadataFile() {
			if latest.GetName() == "" || m.GetEnd().GT(latest.GetEnd()) {
				latest = m
			}
			if m.GetStart().IsEmpty() {
				globals = append(globals, m)
			}
		}
	}
	slices.SortFunc(globals, func(a, b ioutil.TSRangeFile) int { return a.GetEnd().Compare(b.GetEnd()) })
	for len(globals) > 1 && globals[1].GetEnd().LE(&floor) {
		globals = globals[1:]
	}
	for len(globals) > 0 && globals[0].GetEnd().LE(&compacted) {
		globals = globals[1:]
	}
	if len(globals) > 0 && latest.GetName() != globals[len(globals)-1].GetName() {
		globals = append(globals, latest)
	}
	return globals, compacted
}

func addPITRPrefix(
	ctx context.Context, sid string, dst fileservice.FileService,
	copied []*taeFile, pitr *logtail.BackupPITR, cut types.TS,
) error {
	roots, compacted := pitrRoots(copied, pitr.HistoryStart(), cut)
	for _, root := range roots {
		entries, err := checkpoint.ReadEntriesFromMeta(ctx, sid, ioutil.GetCheckpointDir(), root.GetName(), 0, nil, engine.CheckpointAllocator, dst)
		if err != nil {
			return err
		}
		for _, e := range entries {
			end := e.GetEnd()
			// A metadata batch can also mention older, expired globals.
			global := e.IsGlobal() && root.GetStart().IsEmpty() && end.EQ(root.GetEnd())
			if !(e.IsIncremental() || e.IsBackup() || global) || !end.GT(&compacted) || end.GT(&cut) {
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
