// Copyright 2021 Matrix Origin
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

package gc

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/objectio/mergeutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"go.uber.org/zap"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
)

type ObjectEntry struct {
	stats    *objectio.ObjectStats
	createTS types.TS
	dropTS   types.TS
	db       uint64
	table    uint64
}

type WindowOption func(*GCWindow)

func WithWindowDir(dir string) WindowOption {
	return func(table *GCWindow) {
		table.dir = dir
	}
}

func WithUnpublishedCleanup(
	cleanup func(context.Context, []string) error,
) WindowOption {
	return func(window *GCWindow) {
		window.retainUnpublished = cleanup
	}
}

// WithUnpublishedObjectLifecycle makes object persistence participate in the
// same ownership protocol as checkpoint metadata persistence.
func WithUnpublishedObjectLifecycle(
	prepare func(context.Context, ioutil.UnpublishedObject) (string, error),
	finish func(context.Context, string, string) error,
	abandon func(string),
) WindowOption {
	return func(window *GCWindow) {
		window.prepareUnpublished = prepare
		window.finishUnpublished = finish
		window.abandonUnpublished = abandon
	}
}

// WithCheckpointScanRollback supplies the transaction boundary for snapshot
// updates made by processCkpData. It is invoked when collection of the same
// checkpoint fails after that update has already succeeded.
func WithCheckpointScanRollback(rollback func()) WindowOption {
	return func(window *GCWindow) {
		window.rollbackScan = rollback
	}
}

func NewGCWindow(
	mp *mpool.MPool,
	fs fileservice.FileService,
	opts ...WindowOption,
) *GCWindow {
	window := GCWindow{
		mp: mp,
		fs: fs,
	}
	for _, opt := range opts {
		opt(&window)
	}
	if window.dir == "" {
		window.dir = ioutil.GetGCDir()
	}
	return &window
}

type GCWindow struct {
	dir string
	mp  *mpool.MPool
	fs  fileservice.FileService

	// Zero preserves Sinker's default staging budget. Small fixtures can
	// exercise a real spill without constructing a production-sized batch.
	sinkerMemorySizeThreshold int

	retainUnpublished  func(context.Context, []string) error
	prepareUnpublished func(context.Context, ioutil.UnpublishedObject) (string, error)
	finishUnpublished  func(context.Context, string, string) error
	abandonUnpublished func(string)
	rollbackScan       func()
	prepared           map[string]string
	cleanupID          string

	files                 []objectio.ObjectStats
	tsRange               WindowRange
	metadataCleanupFailed bool
}

// WindowRange tracks the scanned interval. A 4.2 window can also identify
// the last batch's catalog pair, whose start may differ after a merge.
type WindowRange struct {
	start, end      types.TS
	catalogStart    types.TS
	hasCatalogStart bool // Zero is a valid first batch start.
}

func (w *GCWindow) Range() WindowRange {
	if w == nil {
		return WindowRange{}
	}
	return w.tsRange
}

// Merge keeps the catalog identity at the latest scanned end. For equal
// ends prefer an explicit proof, then the latest committed batch start.
func (r *WindowRange) Merge(other WindowRange) {
	if other.end.IsEmpty() {
		return
	}
	if r.end.IsEmpty() || other.start.LT(&r.start) {
		r.start = other.start
	}
	if other.end.GT(&r.end) || (other.end == r.end && other.hasCatalogStart &&
		(!r.hasCatalogStart || other.catalogStart.GT(&r.catalogStart))) {
		r.end = other.end
		r.catalogStart, r.hasCatalogStart = other.catalogStart, other.hasCatalogStart
	}
}

func (w *GCWindow) GetObjectStats() []objectio.ObjectStats {
	return w.files
}

func (w *GCWindow) Clone() GCWindow {
	w2 := *w
	w2.files = make([]objectio.ObjectStats, len(w.files))
	copy(w2.files, w.files)
	if w.prepared != nil {
		w2.prepared = make(map[string]string, len(w.prepared))
		for file, marker := range w.prepared {
			w2.prepared[file] = marker
		}
	}
	return w2
}

func (w *GCWindow) MakeFilesReader(
	ctx context.Context,
	fs fileservice.FileService,
) engine.Reader {
	return readutil.SimpleMultiObjectsReader(
		ctx,
		fs,
		w.files,
		timestamp.Timestamp{},
		readutil.WithColumns(
			ObjectTableSeqnums,
			ObjectTableTypes,
		),
	)
}

// ExecuteGlobalCheckpointBasedGC is to remove objectentry that can be deleted from GCWindow
// it will refresh the files in GCWindow with the files that can not be GC'ed
// it will return the files that could be GC'ed, after deleteFiles has deleted them.
// If that fails, the window does not change.
func (w *GCWindow) ExecuteGlobalCheckpointBasedGC(
	ctx context.Context,
	gCkp *checkpoint.CheckpointEntry,
	tables *logtail.TableSnapshots,
	iscpTables map[uint64]types.TS,
	checkpointCli checkpoint.Runner,
	syncProtection *SyncProtectionManager,
	buffer *batch.FreeList,
	cacheSize int,
	estimateRows int,
	probility float64,
	mp *mpool.MPool,
	fs fileservice.FileService,
	deleteFiles func([]string) error,
) (filesToGC []string, metaFile string, err error) {
	w.cleanupID = uuid.New().String()
	defer func() {
		// A caller publishes the metadata only after WAL/catalog adoption. Any
		// earlier error must release in-memory admission while retaining the
		// durable marker for replay.
		if err != nil {
			w.abandonPrepared()
		}
	}()
	// Record memory usage at start
	v2.GCMemoryObjectsGauge.Set(float64(len(w.files)))

	sourcer := w.MakeFilesReader(ctx, fs)

	gcTS := gCkp.GetEnd()
	job := NewCheckpointBasedGCJob(
		&gcTS,
		gCkp.GetLocation(),
		gCkp.GetVersion(),
		sourcer,
		tables,
		iscpTables,
		checkpointCli,
		syncProtection,
		buffer,
		false,
		mp,
		fs,
		WithGCJobCoarseConfig(estimateRows, probility, cacheSize),
	)
	defer job.Close()

	if err := job.Execute(ctx); err != nil {
		return nil, "", err
	}

	vecToGC, filesNotGC := job.Result()
	defer vecToGC.Free(w.mp)
	var bf *bloomfilter.BloomFilter
	previous := w.files
	defer func() {
		if err != nil {
			w.files = previous
		}
	}()
	w.files = filesNotGC
	sourcer = w.MakeFilesReader(ctx, fs)
	defer sourcer.Close()
	bf, err = BuildBloomfilter(
		ctx,
		estimateRows,
		probility,
		0,
		sourcer.Read,
		ObjectTableAttrs,
		ObjectTableTypes,
		buffer,
		w.mp,
		dataProcess,
	)
	if err != nil {
		return nil, "", err
	}
	defer bf.Free()
	// Use a map to deduplicate file names, as the same object may appear
	// multiple times in vecToGC (e.g., when referenced by multiple tables).
	// This avoids sending duplicate delete requests to S3.
	// Note: We use map instead of bloom filter because bloom filter's false positive
	// could cause file leaks (files that should be deleted but are skipped).
	filesToGCSet := make(map[string]struct{})
	bf.Test(vecToGC,
		func(exists bool, i int) {
			if !exists {
				filesToGCSet[string(vecToGC.GetBytesAt(i))] = struct{}{}
				return
			}
		})
	filesToGC = make([]string, 0, len(filesToGCSet))
	for file := range filesToGCSet {
		filesToGC = append(filesToGC, file)
	}
	// The metadata replaces the last one, which still lists these files. If it was
	// written first, nothing would find the files again after a restart.
	if deleteFiles != nil {
		if err = deleteFiles(filesToGC); err != nil {
			return nil, "", err
		}
	}
	if metaFile, err = w.writeMetaForRemainings(ctx, filesNotGC); err != nil {
		return nil, "", err
	}
	return filesToGC, metaFile, nil
}

// ScanCheckpoints will load data from the `checkpointEntries` one by one and
// update `w.tsRange` and `w.files`
// At the end, it will save the metadata into a specified file as the finish of scan
func (w *GCWindow) ScanCheckpoints(
	ctx context.Context,
	checkpointEntries []*checkpoint.CheckpointEntry,
	getCkpReader func(context.Context, *checkpoint.CheckpointEntry) (*logtail.CKPReader, error),
	processCkpData func(*checkpoint.CheckpointEntry, *logtail.CKPReader) error,
	onScanDone func() error,
	buffer *batch.FreeList,
) (metaFile string, err error) {
	if len(checkpointEntries) == 0 {
		return
	}
	w.cleanupID = uuid.New().String()
	start := checkpointEntries[0].GetStart()
	// GC files have no checkpoint kind. Persist the last included timestamp
	// in both the window and its catalog pair so a restart has the same cut.
	end := checkpointEntries[len(checkpointEntries)-1].GetInclusiveEnd()
	previousTSRange := w.tsRange
	w.tsRange = WindowRange{start: start, end: end}
	getOneBatch := func(cxt context.Context, bat *batch.Batch, mp *mpool.MPool) (bool, error) {
		select {
		case <-cxt.Done():
			return false, context.Cause(cxt)
		default:
		}
		if len(checkpointEntries) == 0 {
			return true, nil
		}
		ckpReader, err := getCkpReader(ctx, checkpointEntries[0])
		if err != nil {
			return false, err
		}
		if processCkpData != nil {
			if err = processCkpData(checkpointEntries[0], ckpReader); err != nil {
				return false, err
			}
		}
		objects := make(map[string]map[uint64]*ObjectEntry)
		if err = collectObjectsFromCheckpointData(ctx, ckpReader, objects); err != nil {
			return false, err
		}
		if err = collectMapData(objects, bat, mp); err != nil {
			return false, err
		}
		checkpointEntries = checkpointEntries[1:]
		return false, nil
	}
	sinker := w.getSinker(0, buffer)
	transferred := false
	defer func() {
		if !transferred {
			w.tsRange = previousTSRange
			w.rollbackScanIfNeeded()
			w.abandonPrepared()
			metaCleanupErr := w.deleteMeta(ctx, metaFile)
			if metaCleanupErr != nil {
				// The metadata object may still be discoverable after an
				// ambiguous delete. Its snapshot/account dependencies must stay
				// available for restart recovery until that ownership is resolved.
				w.metadataCleanupFailed = true
				err = errors.Join(err, metaCleanupErr)
				if w.retainUnpublished != nil && w.prepareUnpublished == nil {
					persisted, _ := sinker.GetResult()
					files := objectStatsNames(persisted)
					files = append(files, sinker.GetUnpublishedFiles()...)
					if metaFile != "" {
						files = append(files, ioutil.MakeFullName(w.dir, metaFile))
					}
					if retainErr := w.retainUnpublished(
						ctx, files,
					); retainErr != nil {
						err = errors.Join(err, retainErr)
					}
				}
			} else {
				files, cleanupErr := sinker.DeletePersisted(ctx)
				if cleanupErr != nil {
					err = errors.Join(err, cleanupErr)
					if w.retainUnpublished != nil && w.prepareUnpublished == nil {
						if retainErr := w.retainUnpublished(ctx, files); retainErr != nil {
							err = errors.Join(err, retainErr)
						}
					}
				}
			}
		}
		if closeErr := sinker.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	if err = readutil.StreamBatchProcess(
		ctx,
		getOneBatch,
		w.sortOneBatch,
		sinker.Write,
		ObjectTableTypes,
		buffer,
		w.mp,
	); err != nil {
		logutil.Error(
			"GCWindow-createInput-SINK-ERROR",
			zap.Error(err),
		)
		return
	}

	if onScanDone != nil {
		if err = onScanDone(); err != nil {
			return
		}
	}

	if err = sinker.Sync(ctx); err != nil {
		return
	}

	newFiles, _ := sinker.GetResult()
	if metaFile, err = w.writeMetaForRemainings(
		ctx, newFiles,
	); err != nil {
		return
	}
	w.files = append(w.files, newFiles...)
	transferred = true
	return metaFile, nil
}

func (w *GCWindow) rollbackScanIfNeeded() {
	if w.rollbackScan != nil {
		w.rollbackScan()
	}
}

func (w *GCWindow) abandonPrepared() {
	if w.abandonUnpublished == nil {
		return
	}
	for file := range w.prepared {
		w.abandonUnpublished(file)
	}
	w.prepared = nil
}

func (w *GCWindow) prepareObject(ctx context.Context, file string) error {
	if w.prepareUnpublished == nil {
		return nil
	}
	object := ioutil.UnpublishedObject{File: file}
	if isGCMetadataFile(file) {
		object.CleanupID = w.cleanupID
	} else if w.cleanupID != "" {
		metadata := ioutil.UnpublishedObject{
			File: ioutil.MakeFullName(
				w.dir,
				ioutil.EncodeGCMetadataName(w.tsRange.start, w.tsRange.end),
			),
			CleanupID: w.cleanupID,
		}
		object.DependsOn = []string{ioutil.UnpublishedObjectCleanupPath(metadata)}
	}
	marker, err := w.prepareUnpublished(ctx, object)
	if err != nil {
		return err
	}
	if w.prepared == nil {
		w.prepared = make(map[string]string)
	}
	w.prepared[file] = marker
	return nil
}

// Publish releases the active write owner after the resulting metadata has
// been adopted by the catalog/replay state. The durable marker remains for
// replay to reconcile with that adopted metadata.
func (w *GCWindow) Publish(ctx context.Context) error {
	if w.finishUnpublished == nil {
		w.prepared = nil
		return nil
	}
	var err error
	for file, marker := range w.prepared {
		err = errors.Join(err, w.finishUnpublished(ctx, marker, file))
	}
	w.prepared = nil
	return err
}

func (w *GCWindow) getSinker(
	tailSize int,
	buffer *batch.FreeList,
) *ioutil.Sinker {
	return ioutil.NewSinker(
		ObjectTablePrimaryKeyIdx,
		ObjectTableAttrs,
		ObjectTableTypes,
		FSinkerFactory,
		w.mp,
		w.fs,
		ioutil.WithTailSizeCap(tailSize),
		ioutil.WithMemorySizeThreshold(w.sinkerMemorySizeThreshold),
		ioutil.WithBuffer(buffer, false),
		ioutil.WithBeforePersist(w.prepareObject),
	)
}

func (w *GCWindow) writeMetaForRemainings(
	ctx context.Context,
	stats []objectio.ObjectStats,
) (string, error) {
	if w.cleanupID == "" {
		w.cleanupID = uuid.New().String()
	}
	select {
	case <-ctx.Done():
		return "", context.Cause(ctx)
	default:
	}
	name := ioutil.EncodeGCMetadataName(w.tsRange.start, w.tsRange.end)
	fullName := ioutil.MakeFullName(w.dir, name)
	if err := w.prepareObject(ctx, fullName); err != nil {
		return name, err
	}
	prepared := true
	defer func() {
		if prepared {
			w.abandonPrepared()
		}
	}()
	ret := batch.NewWithTypes(ObjectTableMetaTypes, w.mp)
	defer ret.Clean(w.mp)
	for _, s := range stats {
		if err := vector.AppendBytes(
			ret.GetVector(0), s[:], false, w.mp,
		); err != nil {
			return "", err
		}
	}
	writer, err := objectio.NewObjectWriterSpecial(
		objectio.WriterGC,
		fullName,
		w.fs,
	)
	if err != nil {
		return "", err
	}
	if _, err := writer.WriteWithoutSeqnum(ret); err != nil {
		return name, err
	}
	_, err = writer.WriteEnd(ctx)
	if err == nil {
		prepared = false
	}
	return name, err
}

func (w *GCWindow) deleteMeta(ctx context.Context, name string) error {
	if name == "" || w.fs == nil {
		return nil
	}
	err := w.fs.Delete(ctx, ioutil.MakeFullName(w.dir, name))
	if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
		return nil
	}
	return err
}

func objectStatsNames(stats []objectio.ObjectStats) []string {
	files := make([]string, 0, len(stats))
	for _, stat := range stats {
		files = append(files, stat.ObjectName().String())
	}
	return files
}

func (w *GCWindow) Merge(o *GCWindow) {
	if o == nil || o.tsRange.end.IsEmpty() {
		return
	}
	w.files = append(w.files, o.files...)
	w.tsRange.Merge(o.tsRange)
}

func collectObjectsFromCheckpointData(ctx context.Context, ckpReader *logtail.CKPReader, objects map[string]map[uint64]*ObjectEntry) error {
	return ckpReader.ForEachRow(
		ctx,
		func(
			account uint32,
			dbid, tid uint64,
			objectType int8,
			stats objectio.ObjectStats,
			createTS, deleteTS types.TS,
			rowID types.Rowid,
		) error {
			name := stats.ObjectName().String()
			if objects[name] == nil {
				objects[name] = make(map[uint64]*ObjectEntry)
			}
			object := &ObjectEntry{
				stats:    &stats,
				createTS: createTS,
				dropTS:   deleteTS,
				db:       dbid,
				table:    tid,
			}
			objects[name][tid] = object
			return nil
		},
	)
}

func (w *GCWindow) Close() {
	// A diagnostic or otherwise abandoned window may have prepared durable
	// cleanup ownership without publishing the resulting metadata. Release
	// only the in-memory active reservation; the durable marker remains for
	// cleanup replay.
	w.abandonPrepared()
	w.files = nil
}

// collectData collects data from memory that can be written to s3
func collectMapData(
	objects map[string]map[uint64]*ObjectEntry,
	bat *batch.Batch,
	mp *mpool.MPool,
) error {
	if len(objects) == 0 {
		return nil
	}
	rows := 0
	for _, tables := range objects {
		for _, entry := range tables {
			err := addObjectToBatch(bat, entry.stats, entry, mp)
			if err != nil {
				return err
			}
			rows++
		}
	}
	batch.SetLength(bat, rows)
	return nil
}

func (w *GCWindow) sortOneBatch(
	ctx context.Context,
	data *batch.Batch,
	mp *mpool.MPool,
) error {
	if err := mergeutil.SortColumnsByIndex(
		data.Vecs,
		ObjectTablePrimaryKeyIdx,
		mp,
	); err != nil {
		return err
	}
	return nil
}

// collectData collects data from memory that can be written to s3
func (w *GCWindow) LoadBatchData(
	ctx context.Context,
	_ []string,
	_ *plan.Expr,
	mp *mpool.MPool,
	bat *batch.Batch,
) (bool, error) {
	if len(w.files) == 0 {
		return true, nil
	}
	bat.CleanOnlyData()
	err := loader(ctx, w.fs, &w.files[0], bat, mp)
	logger := logutil.Info
	if err != nil {
		logger = logutil.Error
	}
	logger(
		"GCWindow-LoadBatchData",
		zap.Int("cnt", len(w.files)),
		zap.String("file", w.files[0].ObjectName().String()),
		zap.Error(err),
	)
	if err != nil {
		return false, err
	}
	w.files = w.files[1:]
	return false, nil
}

func loader(
	cxt context.Context,
	fs fileservice.FileService,
	stats *objectio.ObjectStats,
	bat *batch.Batch,
	mp *mpool.MPool,
) error {
	for id := uint32(0); id < stats.BlkCnt(); id++ {
		location := stats.ObjectLocation()
		location.SetID(uint16(id))
		data, _, err := ioutil.LoadOneBlock(cxt, fs, location, objectio.SchemaData)
		if err != nil {
			return err
		}
		bat.Append(cxt, mp, data)
	}
	return nil

}

func (w *GCWindow) rebuildTable(bat *batch.Batch) {
	for i := 0; i < bat.Vecs[0].Length(); i++ {
		var stats objectio.ObjectStats
		stats.UnMarshal(bat.Vecs[0].GetRawBytesAt(i))
		w.files = append(w.files, stats)
	}
}

// ReadTable loads a persisted window. Native windows use the inclusive
// filename range. A 4.2 backup can widen the name without changing the
// embedded scan range, so the latter takes precedence when present.
func (w *GCWindow) ReadTable(ctx context.Context, name string, fs fileservice.FileService) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	reader, err := ioutil.NewFileReaderNoCache(fs, name)
	if err != nil {
		return err
	}
	blocks, err := reader.LoadAllBlocks(ctx, w.mp)
	if err != nil {
		return err
	}
	if len(blocks) != 1 && len(blocks) != 2 {
		return moerr.NewInternalErrorf(ctx, "invalid GC window block count %d", len(blocks))
	}
	stats, release, err := reader.LoadColumns(ctx, []uint16{0}, nil, blocks[0].GetID(), w.mp)
	if err != nil {
		return err
	}
	defer release()
	meta := ioutil.DecodeGCMetadataName(name)
	if len(blocks) == 1 {
		w.tsRange = WindowRange{start: *meta.GetStart(), end: *meta.GetEnd()}
	} else if err := w.readScanRange(ctx, reader, blocks[1], *meta.GetEnd()); err != nil {
		return err
	}
	w.rebuildTable(stats)
	return nil
}

func (w *GCWindow) readScanRange(
	ctx context.Context, reader *ioutil.BlockReader, block objectio.BlockObject, limit types.TS,
) error {
	const magic = "GCS1"
	n := block.GetColumnCount()
	if n != 1 && n != 2 {
		return moerr.NewInternalError(ctx, "invalid GC scan proof column count")
	}
	proof, release, err := reader.LoadColumns(ctx, []uint16{0, 1}[:n], nil, block.GetID(), w.mp)
	if err != nil {
		return err
	}
	defer release()
	v := proof.Vecs[0]
	if v.Length() != 1 || v.GetType().Oid != types.T_varchar || v.IsNull(0) {
		return moerr.NewInternalError(ctx, "invalid GC scan proof")
	}
	raw := v.GetBytesAt(0)
	var start, end types.TS
	if len(raw) != len(magic)+len(start)+len(end) || string(raw[:len(magic)]) != magic {
		return moerr.NewInternalError(ctx, "invalid GC scan proof encoding")
	}
	copy(start[:], raw[len(magic):])
	copy(end[:], raw[len(magic)+len(start):])
	if end.IsEmpty() || start.GT(&end) || end.GT(&limit) {
		return moerr.NewInternalError(ctx, "invalid GC scan proof range")
	}
	scanned := WindowRange{start: start, end: end}
	if n == 2 {
		catalog := proof.Vecs[1]
		if catalog.Length() != 1 || catalog.GetType().Oid != types.T_TS || catalog.IsNull(0) {
			return moerr.NewInternalError(ctx, "invalid GC catalog start")
		}
		first := vector.GetFixedAtNoTypeCheck[types.TS](catalog, 0)
		if first.GT(&end) {
			return moerr.NewInternalError(ctx, "invalid GC catalog range")
		}
		scanned.catalogStart, scanned.hasCatalogStart = first, true
	}
	w.tsRange = scanned
	return nil
}

// For test

func (w *GCWindow) Compare(
	table *GCWindow,
	buffer *batch.FreeList,
) (
	map[string]*ObjectEntry,
	map[string]*ObjectEntry,
	bool,
) {
	if buffer == nil {
		buffer = MakeGCWindowBuffer(mpool.MB)
		defer buffer.Close(w.mp)
	}
	bat := buffer.Get(ObjectTableTypes, table.mp)
	defer buffer.Put(bat, w.mp)

	objects := make(map[string]*ObjectEntry)
	objects2 := make(map[string]*ObjectEntry)

	buildObjects := func(table *GCWindow,
		objects map[string]*ObjectEntry,
		loadfn func(context.Context, []string, *plan.Expr, *mpool.MPool, *batch.Batch) (bool, error),
	) error {
		for {
			bat.CleanOnlyData()
			done, err := loadfn(context.Background(), nil, nil, w.mp, bat)
			if err != nil {
				logutil.Error(
					"GCWindow-Compre-Err",
					zap.Error(err),
				)
				return err
			}

			if done {
				break
			}

			createTSs := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[1])
			deleteTSs := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[2])
			dbs := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[3])
			tableIDs := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[4])
			for i := 0; i < bat.Vecs[0].Length(); i++ {
				buf := bat.Vecs[0].GetRawBytesAt(i)
				stats := (objectio.ObjectStats)(buf)
				name := stats.ObjectName().String()
				tableID := tableIDs[i]
				createTS := createTSs[i]
				dropTS := deleteTSs[i]
				object := &ObjectEntry{
					createTS: createTS,
					dropTS:   dropTS,
					db:       dbs[i],
					table:    tableID,
				}
				objects[name] = object
			}
		}
		return nil
	}
	buildObjects(w, objects, w.LoadBatchData)
	buildObjects(table, objects2, table.LoadBatchData)
	if !w.compareObjects(objects, objects2) {
		return objects, objects2, false
	}
	return objects, objects2, true
}

func (w *GCWindow) compareObjects(objects, compareObjects map[string]*ObjectEntry) bool {
	for name, entry := range compareObjects {
		object := objects[name]
		if object == nil {
			logutil.Infof("object %s is nil, create %v, drop %v",
				name, entry.createTS.ToString(), entry.dropTS.ToString())
			return false
		}
		if !entry.createTS.Equal(&object.createTS) {
			logutil.Infof("object %s createTS is not equal", name)
			return false
		}
	}

	return len(compareObjects) == len(objects)
}

func (w *GCWindow) String(objects map[string]*ObjectEntry) string {
	if len(objects) == 0 {
		return ""
	}
	var buf bytes.Buffer
	_, _ = buf.WriteString("objects:[\n")
	for name, entry := range objects {
		_, _ = buf.WriteString(fmt.Sprintf("name: %s, createTS: %v dropTS: %v",
			name, entry.createTS.ToString(), entry.dropTS.ToString()))
	}
	_, _ = buf.WriteString("]\n")
	return buf.String()
}

type TableStats struct {
	SharedCnt  uint64
	SharedSize uint64
	TotalCnt   uint64
	TotalSize  uint64
}

func (w *GCWindow) Details(ctx context.Context, tableInfos *logtail.TableSnapshots, mp *mpool.MPool) (map[uint32]*TableStats, error) {
	buffer := MakeGCWindowBuffer(16 * mpool.MB)
	defer buffer.Close(mp)
	bat := buffer.Get(ObjectTableTypes, mp)
	defer buffer.Put(bat, mp)
	sourcer := w.MakeFilesReader(ctx, w.fs)

	details := make(map[uint32]*TableStats)
	objects := make(map[string]map[uint64]*ObjectEntry)
	for {
		bat.CleanOnlyData()
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		default:
		}
		done, err := sourcer.Read(ctx, ObjectTableAttrs, nil, mp, bat)
		if err != nil {
			return nil, err
		}
		if done {
			break
		}
		createTSs := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[1])
		dropTSs := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[2])
		dbs := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[3])
		tableIDs := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[4])
		nameVec := vector.NewVec(types.New(types.T_varchar, types.MaxVarcharLen, 0), mp)
		for i := 0; i < bat.Vecs[0].Length(); i++ {
			stats := objectio.ObjectStats(bat.Vecs[0].GetBytesAt(i))
			name := stats.ObjectName().String()
			if objects[name] == nil {
				objects[name] = make(map[uint64]*ObjectEntry)
			}
			object := &ObjectEntry{
				stats:    &stats,
				createTS: createTSs[i],
				dropTS:   dropTSs[i],
				db:       dbs[i],
				table:    tableIDs[i],
			}
			objects[name][tableIDs[i]] = object
		}
		defer nameVec.Free(mp)
	}

	for _, tables := range objects {
		if len(tables) > 1 {
			shard := false
			for tid, entry := range tables {
				accountID, ok, err := tableInfos.Account(ctx, entry.db, tid)
				if err != nil {
					return nil, err
				}
				if !ok {
					continue
				}
				if details[accountID] == nil {
					details[accountID] = &TableStats{
						SharedCnt:  1,
						SharedSize: uint64(entry.stats.Size()),
						TotalCnt:   1,
						TotalSize:  uint64(entry.stats.Size()),
					}
					shard = true
					continue
				}
				if !shard {
					details[accountID].SharedSize += uint64(entry.stats.Size())
					shard = true
				}
				details[accountID].SharedCnt++
				details[accountID].TotalCnt++
				details[accountID].TotalSize += uint64(entry.stats.Size())
			}

			continue
		}
		for tid, entry := range tables {
			accountID, ok, err := tableInfos.Account(ctx, entry.db, tid)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			if details[accountID] == nil {
				details[accountID] = &TableStats{
					TotalCnt:  1,
					TotalSize: uint64(entry.stats.Size()),
				}
				continue
			}
			details[accountID].TotalCnt++
			details[accountID].TotalSize += uint64(entry.stats.Size())
		}
	}
	return details, nil
}
