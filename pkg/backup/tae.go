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
	"encoding/json"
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
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/gc/v3"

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
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
)

const backupProtectionUpdateInterval = 5 * time.Minute

// execBackupControl decodes mo_ctl while the result still owns the vector bytes.
func execBackupControl(ctx context.Context, exec executor.SQLExecutor, opts executor.Options, sql string, out any) error {
	res, err := exec.Exec(ctx, sql, opts)
	if err != nil {
		return err
	}
	defer res.Close()
	if len(res.Batches) != 1 || res.Batches[0] == nil || res.Batches[0].RowCount() != 1 || len(res.Batches[0].Vecs) != 1 {
		return moerr.NewInternalError(ctx, "invalid backup control result")
	}
	v := res.Batches[0].Vecs[0]
	if v == nil || v.GetType().Oid != types.T_varchar || v.Length() != 1 || v.IsNull(0) {
		return moerr.NewInternalError(ctx, "invalid backup control value")
	}
	return json.Unmarshal(v.GetBytesAt(0), out)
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
		return execBackup(ctx, exec, sid, srcFs, dstFs, fileName, int(config.Parallelism), config.BackupTs, config.BackupType, nil, globalIndex, config.copyFiles)
	})
}

func getParallelCount(count int) int {
	if count > 0 && count < 512 {
		return count
	}
	cupNum := runtime2.NumCPU()
	if cupNum < 8 {
		return 50
	} else if cupNum < 16 {
		return 80
	} else if cupNum < 32 {
		return 128
	} else if cupNum < 64 {
		return 256
	}
	return 512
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
			logutil.Info("backup", common.OperationField("copy file"),
				common.AnyField("copy file size", copySize),
				common.AnyField("copy file num", copyCount),
				common.AnyField("total file num", len(files)))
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
				size := backupObject.Location.Extent().End() + objectio.FooterSize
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

	logutil.Info("backup", common.OperationField("copy file"),
		common.AnyField("copy file size", copySize),
		common.AnyField("copy file num", copyCount),
		common.AnyField("total file num", len(files)))
	return taeFileList, nil
}

func execBackup(
	ctx context.Context,
	exec executor.SQLExecutor,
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
	logutil.Info("backup", common.OperationField("start backup"),
		common.AnyField("backup time", backupTime),
		common.AnyField("checkpoint num", len(names)),
		common.AnyField("parallel num", parallelNum))

	defer func() {
		logutil.Info("backup", common.OperationField("end backup"),
			common.AnyField("load checkpoint cost", loadDuration),
			common.AnyField("copy file cost", copyDuration),
			common.AnyField("rewrite checkpoint cost", reWriteDuration))
	}()
	// The special checkpoint is rewritten to its start timestamp. Objects
	// dropped before that timestamp may already have been collected by GC,
	// unless retained for historical reads. Objects dropped at or after it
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
	pitr, err := backupHistory(ctx, exec, start)
	if err != nil {
		return err
	}
	baseTS := ts
	// When rewriting the checkpoint and trimming the aobject,
	// you need to collect the atombstone in the last checkpoint
	// Before this, only the last special checkpoint needs to be collected
	var lastData *logtail.CKPReader
	checkpointObjects := make(map[string][]*objectio.BackupObject)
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
		var oneNames []*objectio.BackupObject
		var data *logtail.CKPReader
		oneNames, data, err = logtail.LoadCheckpointEntriesFromKey(
			ctx,
			sid,
			srcFs,
			key,
			uint32(version),
			&baseTS,
		)
		if err != nil {
			return err
		}
		if pitr != nil {
			pitr.AddCheckpoint(key, uint32(version), oneNames)
		}
		oNames = append(oNames, oneNames...)
		checkpointObjects[metaLoc] = oneNames
		if i == len(names)-1 {
			lastData = data
		}
	}
	loadDuration += time.Since(startTime)

	dstObj, err := fileservice.SortedList(dstFs.List(ctx, ""))
	dstHave := make(map[string]bool)
	if err != nil {
		return err
	}
	if len(dstObj) != 0 && dstObj[0].Name == fileList {
		data, err := readFile(ctx, dstFs, fileList)
		if err != nil {
			return err
		}
		objects := strings.Split(string(data), "\n")
		for _, object := range objects {
			dstHave[object] = true
		}
	}
	startTime = time.Now()

	retention, err := loadBackupObjectRetention(ctx, sid, srcFs, start, checkpointObjects)
	if err != nil {
		return err
	}
	files = selectBackupObjects(oNames, start, nil, nil, retention)

	// Pin the metadata and copy the exact predecessor's history before the
	// potentially long data copy. These root-level index objects are not part
	// of LoadCheckpointEntriesFromKey or the ckp directory itself.
	checkpointMetaFiles, minTs, err := copyFiles.copyCheckpointDir(ctx, srcFs, dstFs, "ckp", start)
	if err != nil {
		return err
	}
	previousTableIDLocation, historyFiles, err := copyFiles.copyBackupTableIDHistory(
		ctx, sid, srcFs, dstFs, start,
	)
	if err != nil {
		return err
	}

	if pitr != nil {
		if err := addPITRPrefix(ctx, sid, dstFs, checkpointMetaFiles, pitr, start); err != nil {
			return err
		}
		if err := pitr.AddFiles(ctx, sid, srcFs, files); err != nil {
			return err
		}
	}
	gcFiles, catalog, err := copyFiles.copyGCDir(ctx, srcFs, dstFs, "gc", start, minTs)
	if err != nil {
		return err
	}
	if err = catalog.addReplayFiles(ctx, sid, srcFs, dstFs, checkpointMetaFiles, gcFiles, files); err != nil {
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
			requiredPreviousEnd, common.CheckpointAllocator, dstFs,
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

type backupObjectKey struct {
	tableID    uint64
	objectType int8
	name       objectio.ObjectNameShort
	createTS   types.TS
}

type backupObjectRetention struct {
	start, end types.TS
	retained   map[objectio.ObjectNameShort]struct{}
}

// Only the GC window's persisted scan proof can authorize absence. Its filename
// is a recovery watermark, which CopyGCDir may advance without scanning objects.
// Compacted checkpoint references remain required for historical reads.
func loadBackupObjectRetention(
	ctx context.Context,
	sid string,
	fs fileservice.FileService,
	restoreTS types.TS,
	checkpointObjects map[string][]*objectio.BackupObject,
) (*backupObjectRetention, error) {
	ret := &backupObjectRetention{retained: make(map[objectio.ObjectNameShort]struct{})}
	gcFiles, err := ioutil.ListTSRangeFilesInGCDir(ctx, fs)
	if err != nil {
		return nil, err
	}
	var selectedWindow *gc.GCWindow
	defer func() {
		if selectedWindow != nil {
			selectedWindow.Close()
		}
	}()
	for i := range gcFiles {
		f := &gcFiles[i]
		if (!f.IsCKPFile() && !f.IsFullGCExt()) || f.GetEnd().IsEmpty() || f.GetEnd().GT(&restoreTS) {
			continue
		}
		window := gc.NewGCWindow(common.DebugAllocator, fs)
		if err := window.ReadTable(ctx, f.GetGCFullName(), fs); err != nil {
			window.Close()
			return nil, err
		}
		start, end := window.ScannedRange()
		// Prefer broad older coverage; a scan-only suffix must not displace it.
		// Read remaining rows only for the selected, independently proven census.
		if end.IsEmpty() || (selectedWindow != nil && !(start.LT(&ret.start) || (start.EQ(&ret.start) && ret.end.LT(&end)))) {
			window.Close()
			continue
		}
		if selectedWindow != nil {
			selectedWindow.Close()
		}
		selectedWindow = window
		ret.start, ret.end = start, end
	}
	if selectedWindow != nil {
		data := batch.NewWithSchema(false, gc.ObjectTableAttrs, gc.ObjectTableTypes)
		defer data.Clean(common.DebugAllocator)
		reader := selectedWindow.MakeFilesReader(ctx, fs)
		defer reader.Close()
		for {
			data.CleanOnlyData()
			done, err := reader.Read(ctx, gc.ObjectTableAttrs, nil, common.DebugAllocator, data)
			if err != nil {
				return nil, err
			}
			if done {
				break
			}
			for i := 0; i < data.RowCount(); i++ {
				stats := objectio.ObjectStats(data.Vecs[0].GetBytesAt(i))
				ret.retained[*stats.ObjectName().Short()] = struct{}{}
			}
		}
	}

	metaFiles, err := ioutil.ListTSRangeFiles(ctx, "ckp", fs)
	if err != nil {
		return nil, err
	}
	var selected *ioutil.TSRangeFile
	for i := range metaFiles {
		meta := &metaFiles[i]
		if !meta.IsCompactExt() || meta.GetEnd().GT(&restoreTS) {
			continue
		}
		if selected == nil || selected.GetEnd().LT(meta.GetEnd()) {
			selected = meta
		}
	}
	if selected != nil {
		entries, err := checkpoint.ListSnapshotCheckpoint(ctx, sid, fs, restoreTS,
			map[string]struct{}{selected.GetName(): {}})
		if err != nil {
			return nil, err
		}
		if len(entries) == 0 {
			return nil, moerr.NewInternalError(ctx, "compacted checkpoint metadata has no backup entry")
		}
		for _, entry := range entries {
			objects, ok := checkpointObjects[entry.GetLocation().String()]
			if !ok {
				return nil, moerr.NewInternalError(ctx, "compacted checkpoint absent from backup checkpoint response")
			}
			for _, obj := range objects {
				ret.retained[*obj.Location.Name().Short()] = struct{}{}
			}
		}
	}
	return ret, nil
}

func backupObjectIdentity(obj *objectio.BackupObject) backupObjectKey {
	return backupObjectKey{
		tableID:    obj.TableID,
		objectType: obj.ObjectType,
		name:       *obj.Location.Name().Short(),
		createTS:   obj.CrateTS,
	}
}

// copyBackupTableIDHistory selects only the durable boundary immediately before
// the special checkpoint. An older, non-adjacent index must never bridge a gap.
// A legacy boundary with no index remains a partial history after restore.
func (c backupFileCopier) copyBackupTableIDHistory(
	ctx context.Context,
	sid string,
	srcFs, dstFs fileservice.FileService,
	start types.TS,
) (objectio.LocationSlice, []*taeFile, error) {
	metaFiles, err := ckputil.ListCKPMetaFiles(ctx, dstFs)
	if err != nil {
		return nil, nil, err
	}
	if len(metaFiles) == 0 {
		return nil, nil, nil
	}
	slices.SortFunc(metaFiles, func(a, b ioutil.TSRangeFile) int {
		return a.GetEnd().Compare(b.GetEnd())
	})
	entries, err := checkpoint.ReadEntriesFromMeta(
		ctx, sid, ioutil.GetCheckpointDir(), metaFiles[len(metaFiles)-1].GetName(),
		0, nil, common.CheckpointAllocator, dstFs,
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
	retention *backupObjectRetention,
) map[string]*objectio.BackupObject {
	// Incremental checkpoints can contain separate create/delete rows for one
	// lifecycle. Resolve those before physical-file deduplication: another table
	// (e.g. a clone) may still own a live reference to the same physical file.
	var dropTSByObject map[backupObjectKey]types.TS
	if !restoreTS.IsEmpty() {
		for _, obj := range oNames {
			if obj.TableID == 0 || obj.DropTS.IsEmpty() {
				continue
			}
			if dropTSByObject == nil {
				dropTSByObject = make(map[backupObjectKey]types.TS)
			}
			key := backupObjectIdentity(obj)
			dropTS, exists := dropTSByObject[key]
			// Keep the later timestamp if duplicated records disagree, so an
			// earlier record cannot discard an object still needed at restoreTS.
			if !exists || dropTS.LT(&obj.DropTS) {
				dropTSByObject[key] = obj.DropTS
			}
		}
	}

	files := make(map[string]*objectio.BackupObject, len(oNames))
	for _, oName := range oNames {
		objName := oName.Location.Name().String()
		// A DropTS alone does not prove that an object is absent from the
		// snapshot being restored. The special checkpoint rewrite makes objects
		// dropped at or after restoreTS live again, so only an earlier DropTS is
		// potentially safe to omit. Historical retention must also be excluded.
		dropTS := oName.DropTS
		if !restoreTS.IsEmpty() && oName.TableID != 0 {
			dropTS = dropTSByObject[backupObjectIdentity(oName)]
		}
		if !restoreTS.IsEmpty() && !dropTS.IsEmpty() && dropTS.LT(&restoreTS) &&
			retention != nil && !retention.end.IsEmpty() &&
			oName.CrateTS.GT(&retention.start) && dropTS.LE(&retention.end) {
			if _, retained := retention.retained[*oName.Location.Name().Short()]; !retained {
				continue
			}
		}
		if files[objName] == nil {
			files[objName] = oName
		} else {
			// Any retained reference requiring a copy must override an older
			// reference marked reusable by the incremental-backup watermark.
			files[objName].NeedCopy = files[objName].NeedCopy || oName.NeedCopy
		}
	}
	markReusableBackupFiles(files, dstHave, globalIndex)
	return files
}

// Apply local resume and backup-chain reuse after all required references
// have been collected, including PITR and GC replay dependencies.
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

// CopyCheckpointDir copy checkpoint dir from srcFs to dstFs
// return taeFile list
// doCopy: if doCopy is true,it means not to check the suffix name and doCopy all files.
func (c backupFileCopier) copyFileAndGetMetaFiles(
	ctx context.Context,
	srcFs, dstFs fileservice.FileService,
	dir string,
	backup types.TS,
	decoder func(string) ioutil.TSRangeFile,
	doCopy bool,
) ([]*taeFile, []ioutil.TSRangeFile, []fileservice.DirEntry, error) {
	mFiles, err := fileservice.SortedList(srcFs.List(ctx, dir))
	if err != nil {
		return nil, nil, nil, err
	}
	taeFileList := make([]*taeFile, 0, len(mFiles))
	metaFiles := make([]ioutil.TSRangeFile, 0)
	var checksum []byte
	for i, file := range mFiles {
		if file.IsDir {
			panic("not support dir")
		}
		meta := decoder(file.Name)
		meta.SetIdx(i)

		if !backup.IsEmpty() {
			start := meta.GetStart()
			end := meta.GetEnd()
			// Skip if end timestamp is greater than backup time point
			if !end.IsEmpty() && end.GT(&backup) {
				logutil.Infof("[Backup] skip file %v (end %v > backup %v)", file.Name, end.ToString(), backup.ToString())
				continue
			}
			// Also check start timestamp (original logic)
			if !start.IsEmpty() && start.GE(&backup) {
				logutil.Infof("[Backup] skip file %v (start %v >= backup %v)", file.Name, start.ToString(), backup.ToString())
				continue
			}
		}
		if doCopy || meta.IsAcctExt() || meta.IsSnapshotExt() {
			checksum, err = c.copyFileWithRetry(ctx, srcFs, dstFs, file.Name, dir)
			if err != nil {
				return nil, nil, nil, err
			}
			taeFileList = append(taeFileList, &taeFile{
				path:     dir + string(os.PathSeparator) + file.Name,
				size:     file.Size,
				checksum: checksum,
				needCopy: true,
				ts:       backup,
			})
		}

		if doCopy || meta.IsCKPFile() || meta.IsFullGCExt() {
			metaFiles = append(metaFiles, meta)
		}
	}

	if len(metaFiles) == 0 {
		return taeFileList, metaFiles, mFiles, nil
	}
	slices.SortFunc(metaFiles, func(a, b ioutil.TSRangeFile) int {
		if a.GetEnd().LT(b.GetEnd()) {
			return -1
		}
		if b.GetEnd().LT(a.GetEnd()) {
			return 1
		}
		return 0
	})

	return taeFileList, metaFiles, mFiles, nil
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

// A copied window may have lost either dependency. In that case GC will
// rebuild from checkpoints and needs all retained catalog objects.
func (c backupCatalog) pending(ctx context.Context, fs fileservice.FileService, files []*taeFile) ([]objectio.Location, types.TS, error) {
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
	locations, committed, err := logtail.LoadPendingCatalogLocations(ctx, snap, fs)
	if err != nil || !committed {
		return nil, types.TS{}, err
	}
	return locations, c.end, nil
}

// A full backup selects the global and later checkpoints for database
// replay. Disk GC resumes independently and also needs the intervening
// checkpoint files and catalog objects needed to rebuild its history.
func (c backupCatalog) addReplayFiles(
	ctx context.Context, sid string, src, dst fileservice.FileService,
	ckpFiles, gcFiles []*taeFile, files map[string]*objectio.BackupObject,
) error {
	add := func(loc objectio.Location) {
		name := loc.Name().String()
		if file := files[name]; file != nil {
			file.NeedCopy = true
		} else {
			files[name] = &objectio.BackupObject{Location: loc, NeedCopy: true}
		}
	}
	pending, through, err := c.pending(ctx, dst, gcFiles)
	if err != nil {
		return err
	}
	for _, loc := range pending {
		add(loc)
	}

	var compacted ioutil.TSRangeFile
	metas := make([]ioutil.TSRangeFile, 0, len(ckpFiles))
	for _, f := range ckpFiles {
		m := ioutil.DecodeTSRangeFile(path.Base(f.path))
		if m.IsCompactExt() && m.GetEnd().GT(compacted.GetEnd()) {
			compacted = m
		} else if m.IsMetadataFile() {
			metas = append(metas, m)
		}
	}
	// The backup file list is in directory order, unlike checkpoint replay.
	slices.SortFunc(metas, func(a, b ioutil.TSRangeFile) int {
		return a.GetEnd().Compare(b.GetEnd())
	})
	entries, _, err := checkpoint.ReadReplayEntries(ctx, sid, ioutil.GetCheckpointDir(), metas, dst)
	if err != nil {
		return err
	}
	// Without a usable scan through the compacted prefix, the cleaner
	// rebuilds from this root before consuming the retained increments.
	if compacted.GetEnd().GT(&through) {
		prefix, err := checkpoint.ReadEntriesFromMeta(
			ctx, sid, ioutil.GetCheckpointDir(), compacted.GetName(), 0, nil, common.CheckpointAllocator, dst,
		)
		if err != nil {
			return err
		}
		if len(prefix) != 1 || !prefix[0].IsCompact() || prefix[0].GetEnd() != *compacted.GetEnd() {
			return moerr.NewInternalErrorf(ctx, "invalid compacted checkpoint %s", compacted.GetName())
		}
		entries = append(entries, prefix[0])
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
		if !replayCatalog && files[loc.Name().String()] != nil {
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

	taeFiles, metaFiles, files, err := c.copyFileAndGetMetaFiles(
		ctx, srcFs, dstFs, dir, backup, ioutil.DecodeGCMetadataName, false,
	)
	if err != nil {
		return nil, backupCatalog{}, err
	}

	copyFiles := make([]ioutil.TSRangeFile, 0)

	for _, metaFile := range metaFiles {
		window := gc.NewGCWindow(common.DebugAllocator, srcFs)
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
	return (backupFileCopier{}).copyCheckpointDir(ctx, srcFs, dstFs, dir, backup)
}

func (c backupFileCopier) copyCheckpointDir(
	ctx context.Context,
	srcFs, dstFs fileservice.FileService,
	dir string, backup types.TS,
) ([]*taeFile, types.TS, error) {
	decoder := func(name string) ioutil.TSRangeFile {
		meta := ioutil.DecodeCKPMetaName(name)
		meta.SetExt("")
		return meta
	}
	taeFiles, metaFiles, _, err := c.copyFileAndGetMetaFiles(
		ctx, srcFs, dstFs, dir, backup, decoder, true,
	)
	if err != nil {
		return nil, types.TS{}, err
	}

	// minTs is the end of the last global checkpoint, which is needed when copying gc meta
	minTs := types.TS{}
	for i := len(metaFiles) - 1; i >= 0; i-- {
		ckpStart := metaFiles[i].GetStart()
		if ckpStart.IsEmpty() {
			minTs = *metaFiles[i].GetEnd()
			break
		}
	}
	return taeFiles, minTs, nil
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

func backupProtectionSQL(op string, owner types.Uuid) string {
	return fmt.Sprintf("select mo_ctl('dn','DiskCleaner','%s.%s')", op, owner.String())
}

// execProtectionSQL requires a positive acknowledgement from every TN.
// mo_ctl can succeed with an empty result when no TN shard was found.
func execProtectionSQL(ctx context.Context, exec executor.SQLExecutor, opts executor.Options, sql string) error {
	// A late acknowledgement may refer to an already expired lease.
	ctx, cancel := context.WithTimeout(ctx, backupProtectionUpdateInterval)
	defer cancel()
	var response struct {
		Result []struct {
			ReturnStr string `json:"returnStr"`
		} `json:"result"`
	}
	if err := execBackupControl(ctx, exec, opts, sql, &response); err != nil {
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
	return context.Cause(ctx)
}

// withBackupProtection covers checkpoint selection, resume validation and copy.
// Each invocation owns one TN lease, including retries of the same backup.
func withBackupProtection(ctx context.Context, exec executor.SQLExecutor, opts executor.Options, backup func(context.Context) error) error {
	owner, err := types.BuildUuid()
	if err != nil {
		return err
	}
	// Registration may have succeeded on only a subset of TNs. Removal is
	// owner-scoped and idempotent, so also attempt it on an ambiguous failure.
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer stop()
		if err := execProtectionSQL(cleanup, exec, opts, backupProtectionSQL(cmd_util.UnregisterBackupProtection, owner)); err != nil {
			logutil.Errorf("backup: failed to remove backup protection %s: %v", owner.String(), err)
		}
	}()
	if err := execProtectionSQL(ctx, exec, opts, backupProtectionSQL(cmd_util.RegisterBackupProtection, owner)); err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	done := make(chan struct{})
	defer func() {
		cancel(nil)
		<-done // Stop renewal before releasing the lease, even on cancellation.
	}()
	sql := backupProtectionSQL(cmd_util.RenewBackupProtection, owner)
	go func() {
		defer close(done)
		ticker := time.NewTicker(backupProtectionUpdateInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := execProtectionSQL(ctx, exec, opts, sql); err != nil {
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
