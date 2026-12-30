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

package checkpoint

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/sm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
)

const (
	PrefetchData uint16 = iota
	PrefetchMetaIdx
	ReadMetaIdx
	ReadData
)

const (
	DefaultObjectReplayWorkerCount = 10
)

type CkpReplayer struct {
	dir        string
	r          *runner
	ckpEntries []*CheckpointEntry
	ckpReader  *CheckpointReader

	readDuration, applyDuration       time.Duration
	readCount, applyCount, totalCount int

	objectReplayWorker []sm.ContextQueue
	wg                 sync.WaitGroup
	objectCountMap     map[uint64]int
}

func (c *CkpReplayer) Close() {
	for _, worker := range c.objectReplayWorker {
		worker.Stop()
	}
}

// readCheckpointEntries reads the checkpoint entries from the meta files.
// It returns the checkpoint entries and the max global timestamp.
// The checkpoint entries are sorted by the start timestamp.
// steps:
// 1. list all the meta files under the checkpoint directory `ckp/`
// 2. read the compacted entries from the meta files
// 3. read the global entries from the meta files
// 4. sort the entries by the start timestamp
// 5. return the entries and the max global timestamp
func (c *CkpReplayer) readCheckpointEntries() (
	allEntries []*CheckpointEntry, maxGlobalTS types.TS, err error,
) {
	var (
		now   = time.Now()
		files []ioutil.TSRangeFile
	)

	defer func() {
		logger := logutil.Info
		if err != nil {
			logger = logutil.Error
		}
		logger(
			"Read-CKP-From-Meta",
			zap.String("cost", time.Since(now).String()),
			zap.Int("count", len(allEntries)),
			zap.Error(err),
		)
	}()

	if files, err = ioutil.ListTSRangeFiles(
		c.r.ctx,
		c.dir,
		c.r.rt.Fs,
	); err != nil {
		return
	}

	if len(files) == 0 {
		return
	}

	slices.SortFunc(files, func(a, b ioutil.TSRangeFile) int {
		return a.GetEnd().Compare(b.GetEnd())
	})

	var (
		metaFiles        = make([]ioutil.TSRangeFile, 0)
		compactedEntries = make([]ioutil.TSRangeFile, 0)
	)

	// classify the files into metaFiles and compactedEntries
	for _, file := range files {
		c.r.store.AddMetaFile(file.GetName())
		if file.IsCompactExt() {
			compactedEntries = append(compactedEntries, file)
		} else if file.IsMetadataFile() {
			metaFiles = append(metaFiles, file)
		}
	}

	// replay the compactedEntries
	if len(compactedEntries) > 0 {
		maxEntry := compactedEntries[len(compactedEntries)-1]
		var entries []*CheckpointEntry
		if entries, err = ReadEntriesFromMeta(
			c.r.ctx,
			c.r.rt.SID(),
			c.dir,
			maxEntry.GetName(),
			0,
			nil,
			engine.CheckpointAllocator,
			c.r.rt.Fs,
		); err != nil {
			return
		}
		for _, entry := range entries {
			logutil.Info(
				"Read-CKP-COMPACT",
				zap.String("entry", entry.String()),
			)
		}
		for _, e := range entries {
			logutil.Infof("compacted checkpoint entry: %v", e.String())
		}
		if err = c.r.ReplayCKPEntry(entries[0]); err != nil {
			return
		}
	}

	// always replay from the max metaEntry
	if len(metaFiles) > 0 {
		var maxGlobalFile ioutil.TSRangeFile
		for i := len(metaFiles) - 1; i >= 0; i-- {
			start := metaFiles[i].GetStart()
			if start.IsEmpty() {
				maxGlobalFile = metaFiles[i]
				break
			}
		}

		maxFile := metaFiles[len(metaFiles)-1]

		toReadFiles := []ioutil.TSRangeFile{maxFile}
		if maxGlobalFile.GetName() != maxFile.GetName() {
			toReadFiles = append(toReadFiles, maxGlobalFile)
		}

		updateGlobal := func(entry *CheckpointEntry) {
			if entry.GetType() == ET_Global {
				thisEnd := entry.GetEnd()
				if thisEnd.GT(&maxGlobalTS) {
					maxGlobalTS = thisEnd
				}
			}
		}
		var loopEntries []*CheckpointEntry
		for _, oneFile := range toReadFiles {
			if loopEntries, err = ReadEntriesFromMeta(
				c.r.ctx,
				c.r.rt.SID(),
				c.dir,
				oneFile.GetName(),
				0,
				updateGlobal,
				engine.CheckpointAllocator,
				c.r.rt.Fs,
			); err != nil {
				return
			}
			if len(allEntries) == 0 {
				allEntries = loopEntries
			} else {
				allEntries = append(allEntries, loopEntries...)
			}
		}
		allEntries = sortAndDedupEntries(allEntries)
		for _, entry := range allEntries {
			entry.sid = c.r.rt.SID()
			logutil.Info(
				"Read-CKP-META",
				zap.String("entry", entry.String()),
			)
		}
	}
	return
}

// sortAndDedupEntries sorts entries by end and then start, and keeps one of the
// entries with the same range. Ordering by start too puts them next to each
// other.
func sortAndDedupEntries(entries []*CheckpointEntry) []*CheckpointEntry {
	compare := func(a, b *CheckpointEntry) int {
		aEnd, bEnd := a.GetEnd(), b.GetEnd()
		if order := aEnd.Compare(&bEnd); order != 0 {
			return order
		}
		aStart, bStart := a.GetStart(), b.GetStart()
		return aStart.Compare(&bStart)
	}
	slices.SortFunc(entries, compare)
	return slices.CompactFunc(entries, func(a, b *CheckpointEntry) bool {
		return compare(a, b) == 0
	})
}

func (c *CkpReplayer) ReadCkpFiles() (err error) {
	var (
		t0           = time.Now()
		r            = c.r
		ctx          = r.ctx
		maxGlobalEnd types.TS
	)

	if c.ckpEntries, maxGlobalEnd, err = c.readCheckpointEntries(); err != nil {
		return
	}
	c.totalCount = len(c.ckpEntries)

	// step2. read checkpoint data, output is the ckpdatas

	c.ckpReader = NewCheckpointReader(ctx, c.ckpEntries, maxGlobalEnd, engine.CheckpointAllocator, r.rt.Fs)

	// The data of all tables is read only if it is needed.
	if !c.ckpReader.hasTableRanges() {
		if err = c.ckpReader.Prepare(ctx); err != nil {
			return
		}
	}
	c.readDuration += time.Since(t0)

	// step3. Add entries to the runner
	for i, entry := range c.ckpEntries {
		if entry == nil {
			continue
		}
		if entry.IsGlobal() {
			c.ckpReader.globalIdx = i
		}
		if err = r.ReplayCKPEntry(entry); err != nil {
			return
		}
	}

	if len(c.ckpEntries) > 0 {
		select {
		case <-c.r.ctx.Done():
			err = context.Cause(c.r.ctx)
			return
		case <-c.ckpEntries[len(c.ckpEntries)-1].Wait():
		}
	}

	return
}

func (c *CkpReplayer) replayObjectList(
	ctx context.Context,
	forSys bool,
) (maxTS types.TS, maxLsn uint64, err error) {
	tmpBatch := ckputil.MakeDataScanTableIDBatch(engine.CheckpointAllocator)
	defer tmpBatch.Clean(engine.CheckpointAllocator)
	if err = c.ckpReader.Prepare(ctx); err != nil {
		return
	}
	defer c.ckpReader.Reset(ctx)
	for {
		tmpBatch.CleanOnlyData()
		var end bool
		if end, err = c.ckpReader.Read(ctx, tmpBatch); err != nil {
			return
		}
		if end {
			maxTS = c.ckpReader.maxTS
			maxLsn = c.ckpReader.maxLSN
			return
		}
		dbids := vector.MustFixedColNoTypeCheck[uint64](tmpBatch.Vecs[1])
		tableIds := vector.MustFixedColNoTypeCheck[uint64](tmpBatch.Vecs[2])
		objectTypes := vector.MustFixedColNoTypeCheck[int8](tmpBatch.Vecs[3])
		objectStatsVec := tmpBatch.Vecs[4]
		createTSs := vector.MustFixedColNoTypeCheck[types.TS](tmpBatch.Vecs[5])
		deleteTSs := vector.MustFixedColNoTypeCheck[types.TS](tmpBatch.Vecs[6])
		for i, rows := 0, tmpBatch.RowCount(); i < rows; i++ {
			if forSys == pkgcatalog.IsSystemTable(tableIds[i]) {
				c.r.catalog.OnReplayObjectBatch_V2(
					dbids[i],
					tableIds[i],
					objectTypes[i],
					objectio.ObjectStats(objectStatsVec.GetBytesAt(i)),
					createTSs[i],
					deleteTSs[i],
				)
			}
		}
	}
}

// replaySystemTables is replayObjectList for the system tables. It reads only
// their part of the checkpoints.
func (c *CkpReplayer) replaySystemTables(ctx context.Context) (maxTS types.TS, maxLSN uint64, err error) {
	entries := c.ckpReader.entriesInOrder()
	checkpoints := make([]logtail.CheckpointLocation, len(entries))
	for i, entry := range entries {
		checkpoints[i] = logtail.CheckpointLocation{Version: entry.version, Location: entry.GetLocation()}
		c.ckpReader.advance(entry)
	}
	type object struct {
		objectType   int8
		stats        objectio.ObjectStats
		create, drop types.TS
	}
	ids := []uint64{
		pkgcatalog.MO_DATABASE_ID, pkgcatalog.MO_TABLES_ID, pkgcatalog.MO_COLUMNS_ID, pkgcatalog.MO_TABLES_LOGICAL_ID_INDEX_ID,
	}
	objects := make([][]object, len(ids))
	group, groupCtx := errgroup.WithContext(ctx)
	for i, id := range ids {
		group.Go(func() error {
			return logtail.VisitTableInCheckpoints(groupCtx, checkpoints, id, c.r.rt.Fs,
				func(objectType int8, stats objectio.ObjectStats, create, drop types.TS) {
					objects[i] = append(objects[i], object{objectType, stats, create, drop})
				})
		})
	}
	if err = group.Wait(); err != nil {
		return
	}
	for i, id := range ids {
		for _, o := range objects[i] {
			c.r.catalog.OnReplayObjectBatch_V2(pkgcatalog.MO_CATALOG_ID, id, o.objectType, o.stats, o.create, o.drop)
		}
	}
	return c.ckpReader.maxTS, c.ckpReader.maxLSN, nil
}

// ReplayThreeTablesObjectlist replays the object list the three tables, and check the LSN and TS.
func (c *CkpReplayer) ReplayThreeTablesObjectlist(phase string) (
	maxTs types.TS,
	maxLSN uint64,
	err error,
) {
	t0 := time.Now()
	defer func() {
		c.applyDuration += time.Since(t0)
	}()

	if len(c.ckpEntries) == 0 {
		return
	}

	ctx := c.r.ctx

	if c.ckpReader.hasTableRanges() {
		maxTs, maxLSN, err = c.replaySystemTables(ctx)
	} else {
		maxTs, maxLSN, err = c.replayObjectList(ctx, true)
	}
	logger := logutil.Info
	if err != nil {
		logger = logutil.Error
	}
	logger(
		"Replay-3-Table-From-Global",
		zap.String("phase", phase),
		zap.Duration("cost", time.Since(t0)),
		zap.Error(err),
	)
	if err != nil {
		return
	}

	c.wg.Wait()
	return
}

func (c *CkpReplayer) ReplayCatalog(
	ctx context.Context,
	readTxn txnif.AsyncTxn,
	phase string,
) (err error) {
	start := time.Now()

	defer func() {
		logger := logutil.Info
		if err != nil {
			logger = logutil.Error
		}
		logger(
			"Replay-Catalog",
			zap.String("phase", phase),
			zap.Duration("cost", time.Since(start)),
			zap.Error(err),
		)
	}()

	if len(c.ckpEntries) == 0 {
		return
	}

	err = c.r.catalog.ReplayFromSysTableObjects(
		ctx,
		readTxn,
		tables.ScanSysTable,
		c,
	)
	// A cancellation or error may arrive after some tasks were submitted.
	// They own their schemas and must finish before replay returns.
	c.wg.Wait()
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		err = context.Cause(ctx)
		return err
	}
	c.resetObjectCountMap()
	// logutil.Info(c.r.catalog.SimplePPString(common.PPL0))
	return
}

// ReplayDatabases is ReplayCatalog and ReplayObjectlist without the tables. end
// is the end of the last checkpoint.
func (c *CkpReplayer) ReplayDatabases(ctx context.Context, readTxn txnif.AsyncTxn, end types.TS) error {
	c.r.source.Init(end)
	return c.r.catalog.ReplayDatabasesFromSysTable(ctx, readTxn, tables.ScanSysTable)
}

// ReplayObjectlist replays the data part of the checkpoint.
func (c *CkpReplayer) ReplayObjectlist(ctx context.Context, phase string) (err error) {
	if len(c.ckpEntries) == 0 {
		return
	}
	t0 := time.Now()
	r := c.r

	var maxTS types.TS
	if maxTS, _, err = c.replayObjectList(ctx, false); err != nil {
		logutil.Error(
			"Replay-Checkpoints",
			zap.String("phase", phase),
			zap.Duration("cost", time.Since(t0)),
			zap.Error(err),
		)
		return
	}

	c.wg.Wait()
	c.applyDuration += time.Since(t0)
	r.source.Init(maxTS)
	maxTableID, maxObjectCount := uint64(0), 0
	for tid, count := range c.objectCountMap {
		if count > maxObjectCount {
			maxTableID = tid
			maxObjectCount = count
		}
	}
	logutil.Info(
		"Replay-Checkpoints",
		zap.String("phase", phase),
		zap.Uint64("max-table-id", maxTableID),
		zap.Int("object-count", maxObjectCount),
		zap.Duration("apply-cost", c.applyDuration),
		zap.Duration("read-cost", c.readDuration),
		zap.Int("apply-count", c.applyCount),
		zap.Int("total-count", c.totalCount),
		zap.Int("read-count", c.readCount),
	)
	return
}

func (c *CkpReplayer) Submit(ctx context.Context, tid uint64, replayFn func()) error {
	c.wg.Add(1)
	workerOffset := tid % uint64(len(c.objectReplayWorker))
	if _, err := c.objectReplayWorker[workerOffset].EnqueueWithContext(ctx, replayFn); err != nil {
		c.wg.Done()
		return err
	}
	c.objectCountMap[tid] = c.objectCountMap[tid] + 1
	return nil
}

func (c *CkpReplayer) resetObjectCountMap() {
	c.objectCountMap = map[uint64]int{}
}

func (r *runner) BuildReplayer(
	dir string,
) *CkpReplayer {
	replayer := &CkpReplayer{
		r:              r,
		dir:            dir,
		objectCountMap: make(map[uint64]int),
	}
	objectWorker := make([]sm.ContextQueue, DefaultObjectReplayWorkerCount)
	for i := 0; i < DefaultObjectReplayWorkerCount; i++ {
		objectWorker[i] = sm.NewSafeQueue(10000, 100, func(items ...any) {
			for _, item := range items {
				fn := item.(func())
				fn()
				replayer.wg.Done()
			}
		})
		objectWorker[i].Start()
	}
	replayer.objectReplayWorker = objectWorker
	return replayer
}

func MergeCkpMeta(
	ctx context.Context,
	sid string,
	fs fileservice.FileService,
	cnLocation, tnLocation objectio.Location,
	startTs, ts types.TS,
	tableIDLocation objectio.LocationSlice,
) (string, error) {
	var (
		metaFiles []ioutil.TSRangeFile
		err       error
	)
	if metaFiles, err = ckputil.ListCKPMetaFiles(
		ctx, fs,
	); err != nil {
		return "", err
	}

	if len(metaFiles) == 0 {
		return "", nil
	}

	slices.SortFunc(metaFiles, func(a, b ioutil.TSRangeFile) int {
		return a.GetEnd().Compare(b.GetEnd())
	})

	maxFile := metaFiles[len(metaFiles)-1]

	reader, err := ioutil.NewFileReader(fs, maxFile.GetCKPFullName())
	if err != nil {
		return "", err
	}
	bats, closeCB, err := reader.LoadAllColumns(ctx, nil, engine.CheckpointAllocator)
	if err != nil {
		return "", err
	}
	defer func() {
		for i := range bats {
			for j := range bats[i].Vecs {
				bats[i].Vecs[j].Free(engine.CheckpointAllocator)
			}
		}
		if closeCB != nil {
			closeCB()
		}
	}()
	bat := batch.NewBatchWithDeletes(0)
	defer bat.Close()
	colTypes := CheckpointSchema.Types()
	for i := range bats[0].Vecs {
		if len(bats) == 0 {
			continue
		}
		var vec *vector.Vector
		if src := bats[0].Vecs[i]; src.Length() == 0 {
			vec = vector.NewVec(colTypes[i], engine.CheckpointAllocator)
		} else if src.IsReadOnly() {
			// rows are appended below: copy a cache-backed vector first
			if vec, err = src.Dup(engine.CheckpointAllocator); err != nil {
				return "", err
			}
		} else {
			vec = src
		}
		bat.AddVector(vec)
	}
	last := bat.Vecs[0].Length() - 1
	for _, col := range []struct {
		attr string
		val  any
	}{
		{CheckpointAttr_StartTS, startTs},
		{CheckpointAttr_EndTS, ts},
		{CheckpointAttr_MetaLocation, []byte(cnLocation)},
		{CheckpointAttr_EntryType, true},
		{CheckpointAttr_Version, MetadataVector(bat, CheckpointAttr_Version).GetValue(last)},
		{CheckpointAttr_AllLocations, []byte(tnLocation)},
		{CheckpointAttr_CheckpointLSN, MetadataVector(bat, CheckpointAttr_CheckpointLSN).GetValue(last)},
		{CheckpointAttr_TruncateLSN, MetadataVector(bat, CheckpointAttr_TruncateLSN).GetValue(last)},
		{CheckpointAttr_Type, int8(ET_Backup)},
		{CheckpointAttr_TableIDLocation, []byte(tableIDLocation)},
	} {
		vec := MetadataVector(bat, col.attr)
		if err = vector.AppendAny(vec, col.val, false, vec.MPool()); err != nil {
			return "", err
		}
	}
	name := ioutil.EncodeCKPMetadataFullName(startTs, ts)
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterCheckpoint, name, fs)
	if err != nil {
		return "", err
	}
	if _, err = writer.Write(bat.AsBatch()); err != nil {
		return "", err
	}

	// TODO: checkpoint entry should maintain the location
	_, err = writer.WriteEnd(ctx)
	return name, err
}

func ReplayCheckpointEntries(bat *batch.BatchWithDeletes, checkpointVersion int) (entries []*CheckpointEntry, maxGlobalEnd types.TS) {
	entries = make([]*CheckpointEntry, bat.Length())
	for i := 0; i < bat.Length(); i++ {
		start := MetadataVector(bat, CheckpointAttr_StartTS).GetValue(i).(types.TS)
		end := MetadataVector(bat, CheckpointAttr_EndTS).GetValue(i).(types.TS)
		cnLoc := objectio.Location(MetadataVector(bat, CheckpointAttr_MetaLocation).GetValue(i).([]byte))
		typ := ET_Global
		if checkpointVersion > 2 {
			typ = EntryType(MetadataVector(bat, CheckpointAttr_Type).GetValue(i).(int8))
		} else {
			isIncremental := MetadataVector(bat, CheckpointAttr_EntryType).GetValue(i).(bool)
			if isIncremental {
				typ = ET_Incremental
			}
		}
		var tableIDLocation objectio.LocationSlice
		if checkpointVersion > 3 {
			tableIDLocation = objectio.LocationSlice(MetadataVector(bat, CheckpointAttr_TableIDLocation).GetValue(i).([]byte))
		}
		version := MetadataVector(bat, CheckpointAttr_Version).GetValue(i).(uint32)
		tnLoc := objectio.Location(MetadataVector(bat, CheckpointAttr_AllLocations).GetValue(i).([]byte))
		var ckpLSN, truncateLSN uint64
		ckpLSN = MetadataVector(bat, CheckpointAttr_CheckpointLSN).GetValue(i).(uint64)
		truncateLSN = MetadataVector(bat, CheckpointAttr_TruncateLSN).GetValue(i).(uint64)
		checkpointEntry := &CheckpointEntry{
			start:           start,
			end:             end,
			cnLocation:      cnLoc,
			tnLocation:      tnLoc,
			tableIDLocation: tableIDLocation,
			state:           ST_Finished,
			entryType:       typ,
			version:         version,
			ckpLSN:          ckpLSN,
			truncateLSN:     truncateLSN,
			doneC:           make(chan struct{}),
		}
		entries[i] = checkpointEntry
		if typ == ET_Global {
			if end.GT(&maxGlobalEnd) {
				maxGlobalEnd = end
			}
		}
	}
	return
}

type CheckpointReader struct {
	checkpointEntries []*CheckpointEntry
	maxGlobalEnd      types.TS

	readers    []*logtail.CKPReader
	currentIdx int
	globalIdx  int
	globalDone bool
	prepared   bool

	mp *mpool.MPool
	fs fileservice.FileService

	maxTS  types.TS
	maxLSN uint64
}

func NewCheckpointReader(
	ctx context.Context,
	checkpointEntries []*CheckpointEntry,
	maxGlobalEnd types.TS,
	mp *mpool.MPool,
	fs fileservice.FileService,
) *CheckpointReader {
	return &CheckpointReader{
		checkpointEntries: checkpointEntries,
		maxGlobalEnd:      maxGlobalEnd,
		readers:           make([]*logtail.CKPReader, len(checkpointEntries)),
		mp:                mp,
		fs:                fs,
		globalIdx:         -1,
	}
}

// hasTableRanges tells if the part of one table can be read from all checkpoints.
func (reader *CheckpointReader) hasTableRanges() bool {
	return !slices.ContainsFunc(reader.checkpointEntries, func(entry *CheckpointEntry) bool {
		return entry.version <= logtail.CheckpointVersion12
	})
}

// entriesInOrder returns the checkpoints in the order in which Read reads them.
func (reader *CheckpointReader) entriesInOrder() []*CheckpointEntry {
	entries := make([]*CheckpointEntry, 0, len(reader.checkpointEntries))
	if reader.globalIdx != -1 {
		entries = append(entries, reader.checkpointEntries[reader.globalIdx])
	}
	for i, entry := range reader.checkpointEntries {
		if i != reader.globalIdx && !entry.end.LT(&reader.maxGlobalEnd) {
			entries = append(entries, entry)
		}
	}
	return entries
}

// advance is called for each checkpoint after it was read.
func (reader *CheckpointReader) advance(entry *CheckpointEntry) {
	if reader.maxTS.LT(&entry.end) {
		reader.maxTS = entry.end
	}
	// The LSN of a forced checkpoint and of a backup is 0.
	if entry.ckpLSN == 0 {
		return
	}
	if entry.ckpLSN < reader.maxLSN {
		panic(fmt.Sprintf("logic error, current lsn %d, incoming lsn %d", reader.maxLSN, entry.ckpLSN))
	}
	reader.maxLSN = entry.ckpLSN
}

// Prepare opens the checkpoints for Read. A second call does nothing.
func (reader *CheckpointReader) Prepare(ctx context.Context) (err error) {
	if reader.prepared {
		return nil
	}
	for i, entry := range reader.checkpointEntries {
		if entry.end.LT(&reader.maxGlobalEnd) {
			continue
		}
		ioutil.Prefetch(entry.sid, reader.fs, entry.GetLocation())
		reader.readers[i] = logtail.NewCKPReader(
			entry.version,
			entry.GetLocation(),
			reader.mp,
			reader.fs,
		)
	}

	for i, entry := range reader.checkpointEntries {
		if entry.end.LT(&reader.maxGlobalEnd) {
			continue
		}
		if err = reader.readers[i].ReadMeta(ctx); err != nil {
			return
		}
		reader.readers[i].PrefetchData(entry.sid)
	}
	reader.prepared = true
	return
}

func (reader *CheckpointReader) Read(
	ctx context.Context,
	bat *batch.Batch,
) (end bool, err error) {
	if !reader.globalDone && reader.globalIdx != -1 {
		ckpEntry := reader.checkpointEntries[reader.globalIdx]
		if end, err = reader.readers[reader.globalIdx].Read(
			ctx,
			bat,
			reader.mp,
		); err != nil {
			logutil.Error(
				"Read Checkpoint Failed",
				zap.String("checkpoint", ckpEntry.String()),
				zap.Error(err),
			)
			return
		}
		if !end {
			return
		} else {
			logutil.Info(
				"Read Checkpoint",
				zap.String("checkpoint", ckpEntry.String()),
			)
			reader.globalDone = true
			reader.advance(ckpEntry)
		}
	}
	for {
		if reader.currentIdx >= len(reader.readers) {
			return true, nil
		}
		if reader.checkpointEntries[reader.currentIdx] == nil {
			reader.currentIdx++
			continue
		}
		if reader.checkpointEntries[reader.currentIdx].end.LT(&reader.maxGlobalEnd) {
			reader.currentIdx++
			continue
		}
		ckpEntry := reader.checkpointEntries[reader.currentIdx]
		if end, err = reader.readers[reader.currentIdx].Read(
			ctx,
			bat,
			reader.mp,
		); err != nil {
			logutil.Error(
				"Read Checkpoint Failed",
				zap.String("checkpoint", ckpEntry.String()),
				zap.Error(err),
			)
			return
		}
		if !end {
			return
		}
		logutil.Info(
			"Read Checkpoint",
			zap.String("checkpoint", ckpEntry.String()),
		)
		reader.advance(ckpEntry)
		reader.currentIdx++
	}
}

func (reader *CheckpointReader) Reset(ctx context.Context) {
	for i, entry := range reader.checkpointEntries {
		if entry.end.LT(&reader.maxGlobalEnd) {
			continue
		}
		reader.readers[i].Reset(ctx)
	}
	reader.currentIdx = 0
	reader.globalDone = false
	reader.maxLSN = 0
	reader.maxTS = types.TS{}
}
