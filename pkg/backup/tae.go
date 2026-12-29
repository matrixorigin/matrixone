// Copyright 2023 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	runtime2 "runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/gc/v3"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/ctl"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
)

const (
	backupProtectionUpdateInterval = 5 * time.Minute
	backupProtectionCleanupTimeout = 30 * time.Second
)

// Both control statements are scalar SELECTs. Decode while the result owns
// the bytes, and never accept just the first cell of a partial response.
func execBackupControl(ctx context.Context, exec executor.SQLExecutor, opts executor.Options, sql string, out any) error {
	res, err := exec.Exec(ctx, sql, opts)
	if err != nil {
		return err
	}
	if len(res.Batches) != 1 || res.Batches[0] == nil {
		// Result.Close expects every batch to be non-nil.
		res.Batches = slices.DeleteFunc(res.Batches, func(b *batch.Batch) bool { return b == nil })
		res.Close()
		return moerr.NewInternalError(ctx, "invalid backup control result")
	}
	defer res.Close()
	b := res.Batches[0]
	if b.RowCount() != 1 || len(b.Vecs) != 1 {
		return moerr.NewInternalError(ctx, "invalid backup control result")
	}
	v := b.Vecs[0]
	if v == nil || v.GetType().Oid != types.T_varchar || v.Length() != 1 || v.IsNull(0) {
		return moerr.NewInternalError(ctx, "invalid backup control value")
	}
	payload, err := v.GetBytesAtChecked(0)
	if err != nil {
		return err
	}
	return json.Unmarshal(payload, out)
}

func getBackupFileNames(ctx context.Context, exec executor.SQLExecutor, opts executor.Options) ([]string, error) {
	var cr ctl.Result
	if err := execBackupControl(ctx, exec, opts, "select mo_ctl('dn','Backup','')", &cr); err != nil {
		return nil, err
	}
	rsSlice, ok := cr.Data.([]interface{})
	if !ok {
		return nil, moerr.NewInternalError(ctx, "invalid ctl result")
	}
	var fileName []string
	for _, rs := range rsSlice {
		str, ok := rs.(string)
		if !ok {
			return nil, moerr.NewInternalError(ctx, "invalid ctl string")
		}

		for _, x := range strings.Split(str, ";") {
			if len(x) == 0 {
				continue
			}
			fileName = append(fileName, x)
		}
	}
	return fileName, nil
}

func BackupData(
	ctx context.Context,
	sid string,
	srcFs, dstFs fileservice.FileService,
	dir string,
	config *Config,
	globalIndex *GlobalFileIndex,
) error {
	v, ok := runtime.ServiceRuntime(sid).GetGlobalVariables(runtime.InternalSQLExecutor)
	if !ok {
		return moerr.NewNotSupported(ctx, "no implement sqlExecutor")
	}
	exec := v.(executor.SQLExecutor)
	opts := executor.Options{}
	return withBackupProtection(ctx, exec, opts, func(ctx context.Context) error {
		fileName, err := getBackupFileNames(ctx, exec, opts)
		if err != nil {
			return err
		}
		return execBackup(ctx, sid, srcFs, dstFs, fileName, int(config.Parallelism), config.BackupTs, config.BackupType, nil, globalIndex, config.copyFiles)
	})
}

func getParallelCount(count int) int {
	if count > 0 && count < 512 {
		return count
	}
	return defaultBackupParallelCount(runtime2.NumCPU())
}

func defaultBackupParallelCount(cpuNum int) int {
	if cpuNum < 8 {
		return 50
	} else if cpuNum < 16 {
		return 80
	} else if cpuNum < 32 {
		return 128
	} else if cpuNum < 64 {
		return 256
	}
	return 512
}

func backupObjectSize(location objectio.Location) int64 {
	extent := location.Extent()
	return int64(extent.Offset()) + int64(extent.Length()) + objectio.FooterSize
}

// parallelCopyData copy data from srcFs to dstFs in parallel
func (c backupFileCopier) parallelCopyData(ctx context.Context, srcFs, dstFs fileservice.FileService,
	files map[string]*objectio.BackupObject,
	parallelCount int,
	gcFileMap map[string]string,
) ([]*taeFile, error) {
	var copyCount, copySize int64
	var printMutex, fileMutex sync.Mutex
	stopPrint := false
	defer func() {
		printMutex.Lock()
		if !stopPrint {
			stopPrint = true
		}
		printMutex.Unlock()
	}()
	// record files
	taeFileList := make([]*taeFile, 0, len(files))
	jobScheduler := tasks.NewParallelJobScheduler(parallelCount)
	defer jobScheduler.Stop()
	copyCtx, cancelCopy := context.WithCancelCause(ctx)
	defer cancelCopy(nil)
	jobDone := make(chan struct{}, len(files))
	go func() {
		for {
			printMutex.Lock()
			if stopPrint {
				printMutex.Unlock()
				break
			}
			printMutex.Unlock()
			fileMutex.Lock()
			logutil.Info("backup", zap.String("operation", "copy file"),
				zap.Any("copy file size", copySize),
				zap.Any("copy file num", copyCount),
				zap.Any("total file num", len(files)))
			fileMutex.Unlock()
			time.Sleep(time.Second * 5)
		}
	}()

	backupJobs := make([]*tasks.Job, len(files))
	getJob := func(srcFs, dstFs fileservice.FileService, backupObject *objectio.BackupObject) *tasks.Job {
		job := new(tasks.Job)
		job.Init(copyCtx, backupObject.Location.Name().String(), tasks.JTAny,
			func(jobCtx context.Context) *tasks.JobResult {
				defer func() {
					jobDone <- struct{}{}
				}()

				name := backupObject.Location.Name().String()
				size := backupObjectSize(backupObject.Location)
				if !backupObject.NeedCopy {
					fileMutex.Lock()
					copyCount++
					copySize += int64(size)
					taeFileList = append(taeFileList, &taeFile{
						path:     name,
						size:     int64(size),
						needCopy: false,
						ts:       backupObject.CrateTS,
					})
					fileMutex.Unlock()
					return &tasks.JobResult{
						Res: nil,
					}
				}
				checksum, err := c.copyFileWithRetry(jobCtx, srcFs, dstFs, backupObject.Location.Name().String(), "")
				if err != nil {
					cancelCopy(err)
					return &tasks.JobResult{
						Err: err,
						Res: nil,
					}
				}
				fileMutex.Lock()
				copyCount++
				copySize += int64(size)
				taeFileList = append(taeFileList, &taeFile{
					path:     name,
					size:     int64(size),
					checksum: checksum,
					needCopy: backupObject.NeedCopy,
					ts:       backupObject.CrateTS,
				})
				fileMutex.Unlock()
				return &tasks.JobResult{
					Res: nil,
				}
			})
		return job
	}

	idx := 0
	for n := range files {
		backupJobs[idx] = getJob(srcFs, dstFs, files[n])
		idx++
	}

	scheduledCount, completedCount, nextJob := 0, 0, 0
	schedule := func(n int) bool {
		if context.Cause(copyCtx) != nil {
			return false
		}
		err := jobScheduler.Schedule(backupJobs[n])
		if err != nil {
			logutil.Infof("schedule job failed %v", err.Error())
			cancelCopy(err)
			return false
		}
		scheduledCount++
		return true
	}
	for nextJob < len(backupJobs) && scheduledCount-completedCount < parallelCount {
		if !schedule(nextJob) {
			break
		}
		nextJob++
	}
	for completedCount < scheduledCount {
		<-jobDone
		completedCount++
		if nextJob < len(backupJobs) && schedule(nextJob) {
			nextJob++
		}
	}

	var firstErr error
	for n := 0; n < scheduledCount; n++ {
		ret := backupJobs[n].WaitDone()
		if ret.Err != nil && firstErr == nil {
			logutil.Infof("wait job done failed %v", ret.Err.Error())
			firstErr = ret.Err
		}
	}
	if cause := context.Cause(copyCtx); cause != nil {
		return nil, cause
	}
	if firstErr != nil {
		return nil, firstErr
	}

	logutil.Info("backup", zap.String("operation", "copy file"),
		zap.Any("copy file size", copySize),
		zap.Any("copy file num", copyCount),
		zap.Any("total file num", len(files)))
	return taeFileList, nil
}

func execBackup(
	ctx context.Context,
	sid string,
	srcFs, dstFs fileservice.FileService,
	names []string,
	count int,
	ts types.TS,
	typ string,
	filesList *[]*taeFile,
	globalIndex *GlobalFileIndex, // Optional: global file index for checking if file already backed up
	copyFiles backupFileCopier,
) error {
	if len(names) < 2 {
		return moerr.NewInternalErrorf(
			ctx,
			"incomplete backup checkpoint response: expected backup time and checkpoint location, got %d field(s)",
			len(names),
		)
	}
	if names[0] == "" {
		return moerr.NewInternalError(ctx, "incomplete backup checkpoint response: backup time is empty")
	}
	if names[1] == "" {
		return moerr.NewInternalError(ctx, "incomplete backup checkpoint response: checkpoint location is empty")
	}

	backupTime := names[0]
	trimString := names[1]
	names = names[1:]
	var files map[string]*objectio.BackupObject
	gcFileMap := make(map[string]string)
	var err error
	var loadDuration, copyDuration, reWriteDuration time.Duration
	var oNames []*objectio.BackupObject
	parallelNum := getParallelCount(count)
	logutil.Info("backup", zap.String("operation", "start backup"),
		zap.Any("backup time", backupTime),
		zap.Any("checkpoint num", len(names)),
		zap.Any("parallel num", parallelNum))

	defer func() {
		logutil.Info("backup", zap.String("operation", "end backup"),
			zap.Any("load checkpoint cost", loadDuration),
			zap.Any("copy file cost", copyDuration),
			zap.Any("rewrite checkpoint cost", reWriteDuration))
	}()
	// The special checkpoint is rewritten to its start timestamp. Objects
	// dropped before that timestamp are absent from the restored snapshot and
	// may already have been collected by GC. Objects dropped at or after it
	// remain live after the rewrite and must still be copied.
	var cnLoc, mergeStart, mergeEnd string
	var end, start types.TS
	var version uint64
	if trimString != "" {
		ckpStr := strings.Split(trimString, ":")
		if len(ckpStr) != 5 {
			return moerr.NewInternalError(ctx, fmt.Sprintf("invalid checkpoint string: %v", ckpStr))
		}
		cnLoc = ckpStr[0]
		mergeEnd = ckpStr[2]
		// tnLoc = ckpStr[3]
		mergeStart = ckpStr[4]
		end = types.StringToTS(mergeEnd)
		start = types.StringToTS(mergeStart)
		if end.Physical() <= 0 {
			return moerr.NewInternalError(ctx, "backup checkpoint end must have a positive physical timestamp")
		}
		version, err = strconv.ParseUint(ckpStr[1], 10, 32)
		if err != nil {
			return err
		}
	}

	startTime := time.Now()
	baseTS := ts
	// When rewriting the checkpoint and trimming the aobject,
	// you need to collect the atombstone in the last checkpoint
	// Before this, only the last special checkpoint needs to be collected
	var lastData *logtail.CKPReader
	catalogByCheckpoint := make(map[string][]objectio.Location, len(names))
	for i, name := range names {
		if len(name) == 0 {
			continue
		}
		ckpStr := strings.Split(name, ":")
		if (i == 0 && len(ckpStr) != 5) || (i > 0 && len(ckpStr) != 2) {
			return moerr.NewInternalError(ctx, fmt.Sprintf("invalid checkpoint string: %v", ckpStr))
		}
		metaLoc := ckpStr[0]
		version, err := strconv.ParseUint(ckpStr[1], 10, 32)
		if err != nil {
			return err
		}
		key, err := objectio.StringToLocation(metaLoc)
		if err != nil {
			return err
		}
		data, err := logtail.GetCheckpointReader(ctx, sid, srcFs, key, uint32(version))
		if err != nil {
			return err
		}
		var refs []objectio.Location
		oneNames, err := data.BackupObjects(ctx, nil, &baseTS, func(loc objectio.Location) {
			refs = append(refs, loc)
		})
		if err != nil {
			return err
		}
		// A present, empty slice also proves that the checkpoint was scanned.
		catalogByCheckpoint[string(key)] = refs
		oNames = append(oNames, oneNames...)
		if i == len(names)-1 {
			lastData = data
		}
	}
	loadDuration += time.Since(startTime)

	startTime = time.Now()
	files = selectBackupObjects(oNames, start, nil, nil)
	// Pin the metadata and copy the exact predecessor's history before the
	// potentially long data copy. These root-level index objects are not part
	// of LoadCheckpointEntriesFromKey or the ckp directory itself.
	checkpointMetaFiles, minTs, err := copyFiles.copyCheckpointDir(ctx, sid, srcFs, dstFs, "ckp", start, files)
	if err != nil {
		return err
	}
	previousTableIDLocation, historyFiles, err := copyFiles.copyBackupTableIDHistory(
		ctx, sid, srcFs, dstFs, start, checkpointMetaFiles,
	)
	if err != nil {
		return err
	}

	gcFiles, catalog, err := copyFiles.copyGCDir(ctx, srcFs, dstFs, "gc", start, minTs)
	if err != nil {
		return err
	}
	if err = catalog.addReplayFiles(ctx, sid, srcFs, dstFs, checkpointMetaFiles, gcFiles, files, catalogByCheckpoint); err != nil {
		return err
	}
	dstHave, err := loadLocalResumeObjects(ctx, dstFs, files, globalIndex)
	if err != nil {
		return err
	}
	markReusableBackupFiles(files, dstHave, globalIndex)

	// copy data
	taeFileList, err := copyFiles.parallelCopyData(ctx, srcFs, dstFs, files, parallelNum, gcFileMap)
	if err != nil {
		return err
	}

	taeFileList = append(taeFileList, checkpointMetaFiles...)
	taeFileList = append(taeFileList, historyFiles...)
	artifactFiles, err := copyFiles.copyPythonArtifactFiles(ctx, srcFs, dstFs, start)
	if err != nil {
		return err
	}
	taeFileList = append(taeFileList, artifactFiles...)
	copyDuration += time.Since(startTime)
	taeFileList = append(taeFileList, gcFiles...)
	startTime = time.Now()
	if trimString != "" {
		cnLocation, err := objectio.StringToLocation(cnLoc)
		if err != nil {
			return err
		}
		var (
			checkpointFiles []string
			tnLocation      objectio.Location
		)
		cnLocation, tnLocation, checkpointFiles, err = logtail.ReWriteCheckpointAndBlockFromKey(ctx, sid, srcFs, dstFs,
			cnLocation, lastData, uint32(version), start)
		if err != nil {
			return err
		}
		for _, name := range checkpointFiles {
			dentry, err := dstFs.StatFile(ctx, name)
			if err != nil {
				return err
			}
			taeFileList = append(taeFileList, &taeFile{
				path:     dentry.Name,
				size:     dentry.Size,
				needCopy: true,
				ts:       start,
			})
		}
		var requiredPreviousEnd types.TS
		if previousTableIDLocation.Len() > 0 {
			requiredPreviousEnd = start.Prev()
		}
		// Preserve the source's retained history, rather than silently applying
		// the backup client's default retention. This makes minTS zero without
		// extending the predecessor's actual coverage marker into the past.
		tableIDLocation, _, _, _, err := logtail.SyncTableIDBatchWithHistory(
			ctx, start, end, time.Duration(end.Physical()), 0,
			cnLocation, uint32(version), previousTableIDLocation,
			requiredPreviousEnd, engine.CheckpointAllocator, dstFs,
		)
		if err != nil {
			return err
		}
		newHistoryFiles, err := collectBackupTableIDFiles(ctx, dstFs, tableIDLocation, start)
		if err != nil {
			return err
		}
		taeFileList = append(taeFileList, newHistoryFiles...)
		file, err := checkpoint.MergeCkpMeta(ctx, sid, dstFs, cnLocation, tnLocation, start, end, tableIDLocation)
		if err != nil {
			return err
		}
		dentry, err := dstFs.StatFile(ctx, file)
		if err != nil {
			return err
		}
		taeFileList = append(taeFileList, &taeFile{
			path:     "ckp/" + dentry.Name,
			size:     dentry.Size,
			needCopy: true,
			ts:       start,
		})
	}
	reWriteDuration += time.Since(startTime)
	for _, file := range taeFileList {
		if dstHave[file.path] {
			file.needCopy = true
		}
	}
	//save tae files size
	err = saveTaeFilesList(ctx, dstFs, taeFileList, backupTime, start.ToString(), typ)
	if err != nil {
		return err
	}
	if filesList != nil && len(taeFileList) > 0 {
		*filesList = append(*filesList, taeFileList...)
	}
	return err
}

func loadLocalResumeObjects(
	ctx context.Context,
	dstFs fileservice.FileService,
	candidates map[string]*objectio.BackupObject,
	globalIndex *GlobalFileIndex,
) (map[string]bool, error) {
	dstObj, err := fileservice.SortedList(dstFs.List(ctx, ""))
	if err != nil {
		return nil, err
	}
	dstHave := make(map[string]bool)
	for _, entry := range dstObj {
		if entry.Name != fileList {
			continue
		}
		data, err := readFile(ctx, dstFs, fileList)
		if err != nil {
			return nil, err
		}
		checked := make(map[string]struct{})
		objects := strings.Split(string(data), "\n")
		for _, object := range objects {
			if _, ok := candidates[object]; !ok {
				// Preserve unrelated manifest entries for the existing caller.
				dstHave[object] = true
				continue
			}
			if _, ok := checked[object]; ok {
				continue
			}
			checked[object] = struct{}{}
			if globalIndex != nil && globalIndex.Has(object) {
				// Global deduplication does not depend on this destination.
				continue
			}
			// A local resume entry is only a hint. Suppress copying a current
			// backup object only when the destination has all its required bytes.
			statEntry, err := dstFs.StatFile(ctx, object)
			if err != nil {
				if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
					continue
				}
				return nil, err
			}
			if statEntry.Size < 0 {
				return nil, moerr.NewInternalErrorf(
					ctx, "negative size for backup resume object %s: %d", object, statEntry.Size,
				)
			}
			if statEntry.Size < backupObjectSize(candidates[object].Location) {
				if !candidates[object].NeedCopy {
					// Incremental selection can intentionally reuse this object
					// without copying it, so the local path has no replacement.
					continue
				}
				// FileService writes create new objects. Remove only the incomplete
				// stale object so the normal copy path can replace it.
				if err := dstFs.Delete(ctx, object); err != nil {
					return nil, err
				}
				continue
			}
			dstHave[object] = true
		}
		break
	}
	return dstHave, nil
}

// copyBackupTableIDHistory selects only the durable boundary immediately before
// the special checkpoint. An older, non-adjacent index must never bridge a gap.
// A legacy boundary with no index remains a partial history after restore.
func (c backupFileCopier) copyBackupTableIDHistory(
	ctx context.Context,
	sid string,
	srcFs, dstFs fileservice.FileService,
	start types.TS,
	copied []*taeFile,
) (objectio.LocationSlice, []*taeFile, error) {
	metaFiles, err := ckputil.ListCKPMetaFiles(ctx, dstFs)
	if err != nil {
		return nil, nil, err
	}
	if len(metaFiles) == 0 {
		return nil, nil, moerr.NewInternalError(ctx, "backup has no checkpoint metadata")
	}
	slices.SortFunc(metaFiles, func(a, b ioutil.TSRangeFile) int {
		return a.GetEnd().Compare(b.GetEnd())
	})
	// Merge reads the newest metadata and replay also opens the newest
	// zero-start file. Neither may come from an earlier attempt, even if
	// the leftover file no longer exists on the source.
	for i := len(metaFiles) - 1; i >= 0; i-- {
		meta := metaFiles[i]
		if i != len(metaFiles)-1 && !meta.GetStart().IsEmpty() {
			continue
		}
		name := meta.GetCKPFullName()
		if !slices.ContainsFunc(copied, func(f *taeFile) bool { return f.path == name }) {
			return nil, nil, moerr.NewInternalErrorf(ctx, "unselected checkpoint %s already in backup", name)
		}
		if meta.GetStart().IsEmpty() {
			break
		}
	}
	entries, err := checkpoint.ReadEntriesFromMeta(
		ctx, sid, ioutil.GetCheckpointDir(), metaFiles[len(metaFiles)-1].GetName(),
		0, nil, engine.CheckpointAllocator, dstFs,
	)
	if err != nil {
		return nil, nil, err
	}
	var predecessor *checkpoint.CheckpointEntry
	previousEnd := start.Prev()
	for _, entry := range entries {
		end := entry.GetEnd()
		if entry.IsGlobal() && end.EQ(&start) {
			location := entry.GetTableIDLocation()
			if location.Len() > 0 {
				predecessor = entry
				break
			}
			if predecessor == nil {
				predecessor = entry
			}
		}
		// An archived backup tail is inclusive just like an ICKP. This also
		// permits backing up an archive again without discarding its history.
		if (entry.IsIncremental() || entry.IsBackup()) && end.EQ(&previousEnd) {
			predecessor = entry
		}
		if entry.IsGlobal() && end.EQ(&previousEnd) && predecessor == nil {
			// Older backup producers advanced the synthetic global end once
			// more. Preserve their legacy empty-index/partial-history behavior,
			// but never carry a non-empty index across that omitted timestamp.
			location := entry.GetTableIDLocation()
			if location.Len() == 0 {
				predecessor = entry
			}
		}
	}
	if predecessor == nil {
		return nil, nil, moerr.NewInternalErrorf(
			ctx, "backup checkpoint %s has no exact predecessor", start.ToString(),
		)
	}
	locations := predecessor.GetTableIDLocation()
	files := make([]*taeFile, 0, locations.Len())
	seen := make(map[string]struct{}, locations.Len())
	for i := 0; i < locations.Len(); i++ {
		name := locations.Get(i).Name().String()
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		// An incremental backup may already contain this immutable name. Check
		// its content against the source; an archive/global-index entry alone
		// does not prove the merge can read the correct object in this dstFs.
		expected, err := checksumFile(ctx, srcFs, name)
		if err != nil {
			return nil, nil, err
		}
		var checksum []byte
		entry, statErr := dstFs.StatFile(ctx, name)
		if statErr == nil {
			checksum, err = checksumFile(ctx, dstFs, name)
		} else if moerr.IsMoErrCode(statErr, moerr.ErrFileNotFound) {
			checksum, err = c.copyFileWithRetry(ctx, srcFs, dstFs, name, "")
			if err == nil {
				entry, err = dstFs.StatFile(ctx, name)
			}
		} else {
			err = statErr
		}
		if err != nil {
			return nil, nil, err
		}
		if !bytes.Equal(expected, checksum) {
			return nil, nil, moerr.NewInternalErrorf(ctx, "backup table-ID object checksum mismatch: %s", name)
		}
		files = append(files, &taeFile{
			path: name, size: entry.Size, checksum: checksum,
			needCopy: true, ts: start,
		})
	}
	return locations, files, nil
}

// collectBackupTableIDFiles owns only freshly generated, unpublished index
// objects. Failure here precedes any metadata publication, so exact cleanup is
// safe. After success the caller owns publication; a failed metadata WriteEnd
// may already be durable and must not cause referenced objects to be deleted.
func collectBackupTableIDFiles(
	ctx context.Context,
	fs fileservice.FileService,
	locations objectio.LocationSlice,
	ts types.TS,
) (files []*taeFile, err error) {
	names := make([]string, 0, locations.Len())
	seen := make(map[string]struct{}, locations.Len())
	for i := 0; i < locations.Len(); i++ {
		name := locations.Get(i).Name().String()
		if _, ok := seen[name]; !ok {
			seen[name] = struct{}{}
			names = append(names, name)
		}
	}
	defer func() {
		if err != nil {
			_, cleanupErr := ioutil.DeleteUnpublishedObjects(ctx, fs, names...)
			err = errors.Join(err, cleanupErr)
		}
	}()
	for _, name := range names {
		var entry *fileservice.DirEntry
		if entry, err = fs.StatFile(ctx, name); err != nil {
			return nil, err
		}
		var checksum []byte
		if checksum, err = checksumFile(ctx, fs, name); err != nil {
			return nil, err
		}
		files = append(files, &taeFile{
			path: name, size: entry.Size, checksum: checksum,
			needCopy: true, ts: ts,
		})
	}
	return files, nil
}

func selectBackupObjects(
	oNames []*objectio.BackupObject,
	restoreTS types.TS,
	dstHave map[string]bool,
	globalIndex *GlobalFileIndex,
) map[string]*objectio.BackupObject {
	files := make(map[string]*objectio.BackupObject, len(oNames))
	for _, oName := range oNames {
		objName := oName.Location.Name().String()
		// A DropTS alone does not prove that an object is absent from the
		// snapshot being restored. The special checkpoint rewrite makes objects
		// dropped at or after restoreTS live again, so only an earlier DropTS is
		// safe to omit.
		if !restoreTS.IsEmpty() && !oName.DropTS.IsEmpty() && oName.DropTS.LT(&restoreTS) {
			continue
		}
		if files[objName] == nil {
			files[objName] = oName
		}
	}
	markReusableBackupFiles(files, dstHave, globalIndex)
	return files
}

// Apply local resume and backup-chain reuse after all required references
// have been collected, including those used only by GC.
func markReusableBackupFiles(files map[string]*objectio.BackupObject, dstHave map[string]bool, globalIndex *GlobalFileIndex) {
	if len(dstHave) == 0 && globalIndex == nil {
		return
	}
	for name, file := range files {
		if dstHave[name] || (globalIndex != nil && globalIndex.Has(name)) {
			file.NeedCopy = false
		}
	}
}

// listBackupMetaFiles takes one directory snapshot. Keep the directory index
// for sizes and for names that aren't encoded timestamp ranges.
func listBackupMetaFiles(
	ctx context.Context, srcFs fileservice.FileService, dir string, backup types.TS,
) ([]ioutil.TSRangeFile, []fileservice.DirEntry, error) {
	files, err := fileservice.SortedList(srcFs.List(ctx, dir))
	if err != nil {
		return nil, nil, err
	}
	metaFiles := make([]ioutil.TSRangeFile, 0, len(files))
	for i, file := range files {
		if file.IsDir {
			// gc/unpublished/ contains durable cleanup intents, not GC metadata.
			continue
		}
		meta := ioutil.DecodeTSRangeFile(file.Name)
		if !backup.IsEmpty() {
			start, end := meta.GetStart(), meta.GetEnd()
			if (!end.IsEmpty() && end.GT(&backup)) || (!start.IsEmpty() && start.GE(&backup)) {
				continue
			}
		}
		meta.SetIdx(i)
		metaFiles = append(metaFiles, meta)
	}
	slices.SortFunc(metaFiles, func(a, b ioutil.TSRangeFile) int {
		return a.GetEnd().Compare(b.GetEnd())
	})
	return metaFiles, files, nil
}

func (c backupFileCopier) copyMetaFile(
	ctx context.Context, srcFs, dstFs fileservice.FileService, dir string, backup types.TS, file fileservice.DirEntry,
) (*taeFile, error) {
	checksum, err := c.copyFileWithRetry(ctx, srcFs, dstFs, file.Name, dir)
	if err != nil {
		return nil, err
	}
	return &taeFile{
		path:     path.Join(dir, file.Name),
		size:     file.Size,
		checksum: checksum,
		needCopy: true,
		ts:       backup,
	}, nil
}

func CopyGCDir(
	ctx context.Context,
	srcFs, dstFs fileservice.FileService,
	dir string,
	backup, min types.TS,
) ([]*taeFile, error) {
	files, _, err := (backupFileCopier{}).copyGCDir(ctx, srcFs, dstFs, dir, backup, min)
	return files, err
}

type backupCatalog struct{ start, end types.TS }

// Startup rebuilds ownership from the same roots as GetAllCheckpointsForBackup.
// Policy changes, in contrast, are consumed only after the saved GC scan.
func (c backupCatalog) history(entries []*checkpoint.CheckpointEntry, root *checkpoint.CheckpointEntry, global types.TS) (h logtail.GCBackupHistory) {
	floor := global
	through := c.end
	if root != nil {
		floor = root.GetEnd()
		h.Parents = append(h.Parents, root)
		if floor.GT(&through) {
			h.Policies = append(h.Policies, root)
			through = floor
		}
	}
	for _, e := range entries {
		end := e.GetEnd()
		suffix := e.IsIncremental() || e.IsBackup()
		if (e.IsGlobal() && end == global) || (suffix && end.GT(&floor)) {
			h.Parents = append(h.Parents, e)
		}
		if suffix && end.GT(&through) {
			h.Policies = append(h.Policies, e)
		}
	}
	return
}

// A copied window may have lost either dependency. In that case GC will
// rebuild from checkpoints and needs all retained catalog objects.
func (c backupCatalog) dependencies(ctx context.Context, src, dst fileservice.FileService, files []*taeFile, replay logtail.GCBackupHistory) ([]objectio.Location, types.TS, error) {
	if c.end.IsEmpty() {
		return nil, types.TS{}, nil
	}
	snap := ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(c.start, c.end))
	acct := ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(c.start, c.end))
	copied := func(name string) bool {
		return slices.ContainsFunc(files, func(f *taeFile) bool { return f.path == name })
	}
	if !copied(snap) || !copied(acct) {
		return nil, types.TS{}, nil
	}
	locations, committed, err := logtail.LoadGCBackupLocations(ctx, snap, acct, src, dst, time.Now(), replay)
	if err != nil || !committed {
		return nil, types.TS{}, err
	}
	return locations, c.end, nil
}

// A full backup selects the global and later checkpoints for database
// replay. Disk GC resumes independently and also needs the intervening
// checkpoint files and the catalog objects needed to rebuild its history.
func (c backupCatalog) addReplayFiles(
	ctx context.Context, sid string, src, dst fileservice.FileService,
	ckpFiles, gcFiles []*taeFile, files map[string]*objectio.BackupObject,
	catalogByCheckpoint map[string][]objectio.Location,
) error {
	add := func(loc objectio.Location) {
		name := loc.Name().String()
		if file := files[name]; file != nil {
			file.NeedCopy = true
		} else {
			files[name] = &objectio.BackupObject{Location: loc, NeedCopy: true}
		}
	}
	var compacted ioutil.TSRangeFile
	// copyCheckpointDir preserves end-timestamp order.
	metas := make([]ioutil.TSRangeFile, 0, len(ckpFiles))
	for _, f := range ckpFiles {
		m := ioutil.DecodeTSRangeFile(path.Base(f.path))
		if m.IsCompactExt() && m.GetEnd().GT(compacted.GetEnd()) {
			compacted = m
		} else if m.IsMetadataFile() {
			metas = append(metas, m)
		}
	}
	entries, global, err := checkpoint.ReadReplayEntries(ctx, sid, ioutil.GetCheckpointDir(), metas, dst)
	if err != nil {
		return err
	}
	var root *checkpoint.CheckpointEntry
	if !compacted.GetEnd().IsEmpty() {
		prefix, err := checkpoint.ReadEntriesFromMeta(
			ctx, sid, ioutil.GetCheckpointDir(), compacted.GetName(), 0, nil, engine.CheckpointAllocator, dst,
		)
		if err != nil {
			return err
		}
		if len(prefix) != 1 || !prefix[0].IsCompact() || prefix[0].GetEnd() != *compacted.GetEnd() {
			return moerr.NewInternalErrorf(ctx, "invalid compacted checkpoint %s", compacted.GetName())
		}
		root = prefix[0]
	}
	replay := c.history(entries, root, global)
	dependencies, through, err := c.dependencies(ctx, src, dst, gcFiles, replay)
	if err != nil {
		return err
	}
	if through.IsEmpty() {
		// A missing dependency or a legacy snapshot invalidates the entire
		// watermark. Replay the full retained prefix just as a cold cleaner does.
		if !c.end.IsEmpty() {
			replay = (backupCatalog{}).history(entries, root, global)
		}
		dependencies, err = replay.RebuildLocations(ctx, src, time.Now())
		if err != nil {
			return err
		}
	}
	for _, loc := range dependencies {
		add(loc)
	}

	if root != nil && compacted.GetEnd().GT(&through) {
		entries = append(entries, root)
	}
	for _, entry := range entries {
		end := entry.GetEnd()
		suffix := (entry.IsIncremental() || entry.IsBackup()) && end.GT(compacted.GetEnd())
		if !entry.IsCompact() && !suffix {
			continue
		}
		loc := entry.GetLocation()
		if loc.IsEmpty() {
			return moerr.NewInternalError(ctx, "missing checkpoint location for GC replay")
		}
		replayCatalog := end.GT(&through)
		// The normal scan caches only appendable rows. A compacted root
		// also needs flushed history, so read its mo_tables ranges directly.
		if refs, scanned := catalogByCheckpoint[string(loc)]; scanned && !entry.IsCompact() {
			if replayCatalog {
				for _, ref := range refs {
					add(ref)
				}
			}
			continue
		}
		mode := logtail.GCCheckpointOnly
		if entry.IsCompact() {
			mode = logtail.GCCompactedCatalog
		} else if replayCatalog {
			mode = logtail.GCIncrementalCatalog
		}
		if err := logtail.VisitGCBackupFiles(ctx, src, loc, entry.GetVersion(), mode, add); err != nil {
			return err
		}
	}
	return nil
}

func (c backupFileCopier) copyGCDir(
	ctx context.Context,
	srcFs, dstFs fileservice.FileService,
	dir string,
	backup, min types.TS,
) ([]*taeFile, backupCatalog, error) {
	var catalog backupCatalog
	var checksum []byte

	metaFiles, files, err := listBackupMetaFiles(ctx, srcFs, dir, backup)
	if err != nil {
		return nil, backupCatalog{}, err
	}
	taeFiles := make([]*taeFile, 0, len(files))
	copyFiles := make([]ioutil.TSRangeFile, 0)
	for _, metaFile := range metaFiles {
		if metaFile.IsAcctExt() || metaFile.IsSnapshotExt() {
			file, err := c.copyMetaFile(ctx, srcFs, dstFs, dir, backup, files[metaFile.GetIdx()])
			if err != nil {
				return nil, backupCatalog{}, err
			}
			taeFiles = append(taeFiles, file)
			continue
		}
		if !metaFile.IsCKPFile() && !metaFile.IsFullGCExt() {
			continue
		}
		window := gc.NewGCWindow(engine.DebugAllocator, srcFs)
		err = window.ReadTable(ctx, metaFile.GetGCFullName(), srcFs)
		if err != nil {
			return nil, backupCatalog{}, err
		}
		defer window.Close()
		objects := window.GetObjectStats()
		filesList := make([]*taeFile, 0)
		needCopy := true
		for _, object := range objects {
			objectName := object.ObjectName().String()
			checksum, err = c.copyFileWithRetry(ctx, srcFs, dstFs, objectName, "")
			if err != nil {
				if !moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
					return nil, backupCatalog{}, err
				}
				logutil.Warnf("[Backup] copy file %v failed", objectName)
				needCopy = false
				break
			}
			entry, err := dstFs.StatFile(ctx, objectName)
			if err != nil {
				return nil, backupCatalog{}, err
			}
			filesList = append(filesList, &taeFile{
				path:     objectName,
				size:     entry.Size,
				checksum: checksum,
				needCopy: true,
				ts:       backup,
			})
		}
		if needCopy {
			start, end := window.CatalogRange()
			if end.GT(&catalog.end) {
				catalog = backupCatalog{start, end}
			}
			copyFiles = append(copyFiles, metaFile)
			taeFiles = append(taeFiles, filesList...)
		}
	}

	for i, metaFile := range copyFiles {
		name := metaFile.GetName()
		if i == len(copyFiles)-1 {
			if !min.IsEmpty() && metaFile.GetEnd().LT(&min) {
				// Preserve the legacy filename watermark. GC replay uses the
				// embedded catalog range to decide which history is still needed.
				name = ioutil.InheritGCMetadataName(name, metaFile.GetEnd(), &min)
			}
		}
		checksum, err = c.copyFileWithRetry(ctx, srcFs, dstFs, metaFile.GetName(), dir, name)
		if err != nil {
			return nil, backupCatalog{}, err
		}
		taeFiles = append(taeFiles, &taeFile{
			path:     dir + string(os.PathSeparator) + name,
			size:     files[metaFile.GetIdx()].Size,
			checksum: checksum,
			needCopy: true,
			ts:       backup,
		})
	}
	return taeFiles, catalog, nil
}

func CopyCheckpointDir(
	ctx context.Context,
	srcFs, dstFs fileservice.FileService,
	dir string, backup types.TS,
) ([]*taeFile, types.TS, error) {
	return (backupFileCopier{}).copyCheckpointDir(ctx, "", srcFs, dstFs, dir, backup, nil)
}

func (c backupFileCopier) copyCheckpointDir(
	ctx context.Context,
	sid string,
	srcFs, dstFs fileservice.FileService,
	dir string, backup types.TS,
	selected map[string]*objectio.BackupObject,
) ([]*taeFile, types.TS, error) {
	metaFiles, files, err := listBackupMetaFiles(ctx, srcFs, dir, backup)
	if err != nil {
		return nil, types.TS{}, err
	}

	if selected != nil {
		metaFiles, err = selectCheckpointMetadata(ctx, sid, srcFs, metaFiles, selected)
		if err != nil {
			return nil, types.TS{}, err
		}
	}
	var minTs types.TS
	taeFiles := make([]*taeFile, 0, len(metaFiles))
	for _, meta := range metaFiles {
		file, err := c.copyMetaFile(ctx, srcFs, dstFs, dir, backup, files[meta.GetIdx()])
		if err != nil {
			return nil, types.TS{}, err
		}
		taeFiles = append(taeFiles, file)
		// GC inherits the last copied full-range checkpoint's end.
		if meta.GetStart().IsEmpty() {
			minTs = *meta.GetEnd()
		}
	}
	return taeFiles, minTs, nil
}

// Replay opens the newest zero-start .ckp independently of the newest ICKP.
// A GCKP published after TN selection can still end at the backup boundary.
// Walk back only as far as the first selected root. Older files are history.
func selectCheckpointMetadata(
	ctx context.Context, sid string, srcFs fileservice.FileService,
	metas []ioutil.TSRangeFile, selected map[string]*objectio.BackupObject,
) ([]ioutil.TSRangeFile, error) {
	for i := len(metas) - 1; i >= 0; i-- {
		meta := metas[i]
		if !meta.IsMetadataFile() || !meta.GetStart().IsEmpty() {
			continue
		}
		ok, err := checkpointRootSelected(ctx, sid, srcFs, meta, selected)
		if err != nil {
			return nil, err
		}
		if ok {
			break
		}
		metas = slices.Delete(metas, i, i+1)
	}
	return metas, nil
}

func checkpointRootSelected(
	ctx context.Context, sid string, srcFs fileservice.FileService,
	meta ioutil.TSRangeFile, selected map[string]*objectio.BackupObject,
) (bool, error) {
	entries, err := checkpoint.ReadEntriesFromMeta(
		ctx, sid, ioutil.GetCheckpointDir(), meta.GetName(), 0, nil, engine.CheckpointAllocator, srcFs,
	)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		start, end := entry.GetStart(), entry.GetEnd()
		if !start.IsEmpty() || !end.EQ(meta.GetEnd()) {
			continue
		}
		// The first ICKP also starts at zero. It is the initial replay
		// boundary if no global checkpoint has been selected yet.
		if entry.IsIncremental() || entry.IsBackup() {
			return true, nil
		}
		loc := entry.GetLocation()
		if !entry.IsGlobal() || loc.IsEmpty() {
			return false, moerr.NewInternalErrorf(ctx, "invalid global checkpoint in %s", meta.GetName())
		}
		// NeedCopy may be false for a validated resume or incremental copy.
		return selected[loc.Name().String()] != nil, nil
	}
	return false, moerr.NewInternalErrorf(ctx, "missing checkpoint entry for %s", meta.GetName())
}

type copiedObjectChecksumError struct {
	err error
}

func (e *copiedObjectChecksumError) Error() string {
	return "checksum copied backup object: " + e.err.Error()
}

func (e *copiedObjectChecksumError) Unwrap() error {
	return e.err
}

func CopyFileWithRetry(ctx context.Context, srcFs, dstFs fileservice.FileService, name, dstDir string, newName ...string) ([]byte, error) {
	return (backupFileCopier{}).copyFileWithRetry(ctx, srcFs, dstFs, name, dstDir, newName...)
}

// Only an explicitly configured MinIO backup opts in. The zero value preserves
// unknown-length streaming for other SDKs and callers such as datasync.
type backupFileCopier struct {
	statSource bool
}

func (c backupFileCopier) copyFileWithRetry(ctx context.Context, srcFs, dstFs fileservice.FileService, name, dstDir string, newName ...string) ([]byte, error) {
	return fileservice.DoWithRetryContext(
		ctx,
		"CopyFile",
		func() ([]byte, error) {
			return c.copyFile(ctx, srcFs, dstFs, name, dstDir, newName...)
		},
		64,
		func(err error) bool {
			var checksumErr *copiedObjectChecksumError
			return !errors.As(err, &checksumErr) && fileservice.IsRetryableError(err)
		},
	)
}

// CopyFile copy file from srcFs to dstFs and return checksum of the written file.
func CopyFile(ctx context.Context, srcFs, dstFs fileservice.FileService, name, dstDir string, newNames ...string) ([]byte, error) {
	return (backupFileCopier{}).copyFile(ctx, srcFs, dstFs, name, dstDir, newNames...)
}

func (c backupFileCopier) copyFile(ctx context.Context, srcFs, dstFs fileservice.FileService, name, dstDir string, newNames ...string) ([]byte, error) {
	newName := name
	if dstDir != "" {
		name = path.Join(dstDir, name)
		if len(newNames) > 0 {
			newName = path.Join(dstDir, newNames[0])
		} else {
			newName = name
		}
	}

	if copier, ok := dstFs.(fileservice.ObjectCopier); ok {
		copied, err := copier.CopyObject(ctx, srcFs, name, newName)
		if err != nil {
			return nil, err
		}
		if copied {
			// Hash the copied object itself. Provider-side copy avoids opening a
			// source response in CN while the destination operation needs an
			// HTTP connection, and the checksum still describes the bytes that
			// were actually written to the backup.
			checksum, err := fileservice.DoWithRetryContext(
				ctx,
				"ChecksumCopiedBackupObject",
				func() ([]byte, error) {
					return checksumFile(ctx, dstFs, newName)
				},
				64,
				fileservice.IsRetryableError,
			)
			if err != nil {
				// CopyFileWithRetry must not repeat a successful provider copy:
				// the destination now exists, so retry only this checksum phase.
				return nil, &copiedObjectChecksumError{err: err}
			}
			return checksum, nil
		}
	}

	return c.streamCopyFile(ctx, srcFs, dstFs, name, newName)
}

func checksumFile(ctx context.Context, fs fileservice.FileService, name string) (checksum []byte, err error) {
	var reader io.ReadCloser
	ioVec := &fileservice.IOVector{
		FilePath: name,
		Entries: []fileservice.IOEntry{
			{
				ReadCloserForRead: &reader,
				Offset:            0,
				Size:              -1,
			},
		},
		Policy: fileservice.SkipAllCache,
	}

	err = fs.Read(ctx, ioVec)
	if err != nil {
		if errors.Is(err, io.EOF) {
			// An object-storage SDK can turn a legitimate zero-length object
			// into a read EOF: MinIO's eager not-found probe reads EOF from
			// an empty response and returns the error without handing over a
			// reader. Prove emptiness on the same fs/name before hashing
			// empty content; every other outcome keeps the original
			// failure.
			return verifyEmptyObjectChecksum(ctx, fs, name, reader, err)
		}
		return nil, err
	}
	defer func() {
		if closeErr := reader.Close(); err == nil {
			err = closeErr
		}
	}()

	hasher := sha256.New()
	if _, err = io.Copy(hasher, reader); err != nil {
		return nil, err
	}
	return hasher.Sum(nil), nil
}

// verifyEmptyObjectChecksum converts a read EOF into the empty-content
// checksum only when the very same fs/name proves to be an existing
// zero-length object. Object-storage SDKs surface such a target as a read
// error instead of a success with an empty reader, yet a zero-length backup
// object is legitimate. Every other outcome keeps checksumFile's original
// semantics: a missing or non-empty object, an unreadable stat, and any
// observed cancellation still fail with their own cause, so only the
// surrounding checksum phase may retry, never the provider copy.
func verifyEmptyObjectChecksum(
	ctx context.Context,
	fs fileservice.FileService,
	name string,
	reader io.ReadCloser,
	readErr error,
) ([]byte, error) {
	// A cancellation carried by the read error itself keeps its causality
	// and must not be erased by a subsequent close failure; the close is
	// still met exactly once before anything is returned.
	readCanceled := errors.Is(readErr, context.Canceled) || errors.Is(readErr, context.DeadlineExceeded)
	var closeErr error
	if reader != nil {
		// A failed Read may still have handed over a reader. Meet the close
		// obligation here exactly once; a close failure must never be
		// reported as a verified checksum.
		closeErr = reader.Close()
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		// A cancellation observed up to and including the close keeps its
		// causality.
		return nil, ctxErr
	}
	if readCanceled {
		if closeErr != nil {
			// Keep both causes: the read cancellation is not replaced by
			// the close failure, and neither becomes a success.
			return nil, errors.Join(readErr, closeErr)
		}
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	entry, statErr := fs.StatFile(ctx, name)
	if statErr != nil {
		// A cancellation observed during the stat keeps its causality
		// instead of being masked by the original EOF. Any other stat
		// failure is the reason this object could not be proven empty; the
		// checksum-phase retry policy already decides which ones retry.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, statErr
	}
	// A cancellation observed up to and including the stat keeps its
	// causality before any substitute read failure or empty success.
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if entry.Size != 0 {
		// EOF on a non-empty object is a read failure, not empty content.
		return nil, readErr
	}
	sum := sha256.Sum256(nil)
	return sum[:], nil
}

func (c backupFileCopier) streamCopyFile(
	ctx context.Context,
	srcFs, dstFs fileservice.FileService,
	name, newName string,
) ([]byte, error) {
	size := int64(-1)
	if c.statSource {
		// Stat before opening the source stream, so HEAD does not wait for a
		// connection held by that stream. FileService reports logical bytes,
		// including for local files with CRC framing.
		entry, err := srcFs.StatFile(ctx, name)
		if err != nil {
			return nil, err
		}
		if entry.Size < 0 {
			return nil, moerr.NewInternalErrorf(ctx, "negative backup source size for %s: %d", name, entry.Size)
		}
		size = entry.Size
	}
	var reader io.ReadCloser
	ioVec := &fileservice.IOVector{
		FilePath: name,
		Entries: []fileservice.IOEntry{
			{
				ReadCloserForRead: &reader,
				Offset:            0,
				Size:              -1,
			},
		},
		Policy: fileservice.SkipAllCache,
	}

	err := srcFs.Read(ctx, ioVec)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	var source io.Reader = reader
	if c.statSource {
		sized := &backupSizeReader{reader: reader, remaining: size}
		// A zero-length destination need not call Read at all.
		if size == 0 {
			if err := sized.checkEOF(); err != nil {
				return nil, err
			}
		}
		source = sized
	}
	hasher := sha256.New()
	hashingReader := io.TeeReader(source, hasher)
	dstIoVec := fileservice.IOVector{
		FilePath: newName,
		Entries: []fileservice.IOEntry{
			{
				ReaderForWrite: hashingReader,
				Offset:         0,
				Size:           size,
			},
		},
		Policy: fileservice.SkipAllCache,
	}

	err = dstFs.Write(ctx, dstIoVec)
	if err != nil {
		return nil, err
	}
	return hasher.Sum(nil), nil
}

// A lease belongs to one backup attempt, including an attempt whose
// registration reached only some TNs. Only removal outlives its parent.
type backupLease struct {
	owner types.Uuid
	exec  executor.SQLExecutor
	opts  executor.Options
}

func (l backupLease) request(ctx context.Context, op string, cancelCopy context.CancelCauseFunc) error {
	// An OK delivered late may describe an already expired 20-minute lease.
	timeout := backupProtectionUpdateInterval
	if op == cmd_util.UnregisterBackupProtection {
		ctx = context.WithoutCancel(ctx)
		timeout = backupProtectionCleanupTimeout
	}
	ctx, stop := context.WithTimeout(ctx, timeout)
	defer stop()
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if cancelCopy != nil {
		// Signal a running copy at renewal expiry even if Exec is still
		// waiting for a response. Disarm before canceling a successful call.
		disarm := context.AfterFunc(ctx, func() { cancelCopy(context.Cause(ctx)) })
		defer disarm()
	}
	sql := fmt.Sprintf("select mo_ctl('dn','DiskCleaner','%s.%s')", op, l.owner.String())
	var response struct {
		Result []struct {
			ReturnStr string `json:"returnStr"`
		} `json:"result"`
	}
	if err := execBackupControl(ctx, l.exec, l.opts, sql, &response); err != nil {
		return err
	}
	if len(response.Result) == 0 {
		return moerr.NewInternalError(ctx, "no TN acknowledged backup protection")
	}
	for _, ack := range response.Result {
		if ack.ReturnStr != "OK" {
			return moerr.NewInternalErrorf(ctx, "backup protection rejected: %s", ack.ReturnStr)
		}
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	// The timer goroutine may not have run yet at the deadline.
	if deadline, _ := ctx.Deadline(); !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// withBackupProtection covers checkpoint selection, resume validation and copy.
// Each invocation owns one TN lease, including retries of the same backup.
func withBackupProtection(ctx context.Context, exec executor.SQLExecutor, opts executor.Options, backup func(context.Context) error) error {
	owner, err := types.BuildUuid()
	if err != nil {
		return err
	}
	lease := backupLease{owner: owner, exec: exec, opts: opts}
	defer func() {
		if err := lease.request(ctx, cmd_util.UnregisterBackupProtection, nil); err != nil {
			logutil.Errorf("backup: failed to remove backup protection %s: %v", owner.String(), err)
		}
	}()
	if err := lease.request(ctx, cmd_util.RegisterBackupProtection, nil); err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	done := make(chan struct{})
	defer func() {
		cancel(nil)
		<-done // Stop renewal before releasing the lease, even on cancellation.
	}()
	go func() {
		defer close(done)
		ticker := time.NewTicker(backupProtectionUpdateInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := lease.request(ctx, cmd_util.RenewBackupProtection, cancel); err != nil {
					cancel(err)
					return
				}
			}
		}
	}()
	err = backup(ctx)
	if cause := context.Cause(ctx); cause != nil && (err == nil || errors.Is(err, context.Canceled)) {
		return cause
	}
	return err
}
