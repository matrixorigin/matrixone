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

package logtail

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"slices"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
)

// CheckpointLocation is where the data of a finished checkpoint is.
type CheckpointLocation struct {
	Version  uint32
	Location objectio.Location
}

// MergeCheckpoints collects the global checkpoint that ends at end from the
// checkpoints before it, which together cover all changes up to end, oldest
// first. The result has the same rows as GlobalCheckpointDataFactory, but the
// objects are not looked up in the catalog.
//
// Each file of a checkpoint is sorted by (table, type, object, deleted). This
// merges all files, and has one block in memory for each file whose range of
// keys has the current key. After an error, it deletes the files that it wrote.
func MergeCheckpoints(
	ctx context.Context,
	end types.TS,
	versionInterval time.Duration,
	checkpoints []CheckpointLocation,
	c *catalog.Catalog,
	fs fileservice.FileService,
) (_ *CheckpointData_V2, err error) {
	m := checkpointMerger{
		threshold: mergeThreshold(end, versionInterval, c.GetGCTS()),
		catalog:   c,
		tables:    c.NewTableLookup(),
		data:      NewCheckpointData_V2(engine.CheckpointAllocator, 0, fs),
		fs:        fs,
	}
	if err = m.merge(ctx, checkpoints); err != nil {
		if cleanupErr := deletePersistedCheckpointObjects(ctx, m.data.sinker); cleanupErr != nil {
			err = errors.Join(err, cleanupErr)
		}
		m.data.Close()
		return nil, err
	}
	return m.data, nil
}

// mergeThreshold is the time before which dropped objects are left out: the
// beginning of the version interval, or the last catalog GC if that is later.
// The catalog does not have them any more after its GC, so a checkpoint from
// the catalog does not have them either. Disk GC keeps the files of all objects
// in the global checkpoint.
func mergeThreshold(end types.TS, versionInterval time.Duration, catalogGC types.TS) types.TS {
	threshold := types.BuildTS(end.Physical()-versionInterval.Nanoseconds(), end.Logical())
	if catalogGC.GT(&threshold) {
		return catalogGC
	}
	return threshold
}

type checkpointMerger struct {
	threshold types.TS // objects and tables that were dropped before are left out
	catalog   *catalog.Catalog
	tables    *catalog.TableLookup
	fs        fileservice.FileService
	data      *CheckpointData_V2
	packer    *types.Packer
	maxOpen   int // files open at the same time

	// table is the one that writeObject saw last.
	table struct {
		db, id uint64
		skip   bool
	}
}

// objectVisitor visits the objects of checkpoints in the order of their keys.
type objectVisitor struct {
	mp      *mpool.MPool
	fs      fileservice.FileService
	files   []checkpointFile // not opened yet, ordered by first key
	runs    checkpointRuns   // open files, a heap
	maxRuns int
}

// checkpointFile is a file that the merge has not reached.
type checkpointFile struct {
	age   int    // position of the checkpoint
	first []byte // not larger than the first key, may be a prefix of it
	stats objectio.ObjectStats
}

func (m *checkpointMerger) merge(ctx context.Context, checkpoints []CheckpointLocation) error {
	m.packer = types.NewPacker()
	defer m.packer.Close()
	files, maxOpen, err := visitObjects(ctx, checkpoints, m.data.allocator, m.fs, m.writeObject)
	m.maxOpen = maxOpen
	if err == nil {
		logutil.Info("GCKP-Merge", zap.Int("files", files), zap.Int("max-open-files", maxOpen))
	}
	return err
}

// visitObjects calls visit once for each object in the checkpoints, which are
// ordered from the oldest. The row has the current statistics of the object, and
// its deletion if there is one. It returns the number of files, and how many of
// them were open at the same time.
func visitObjects(
	ctx context.Context,
	checkpoints []CheckpointLocation,
	mp *mpool.MPool,
	fs fileservice.FileService,
	visit func(context.Context, checkpointRow) error,
) (files, maxOpen int, err error) {
	v := objectVisitor{mp: mp, fs: fs}
	defer func() {
		for _, run := range v.runs {
			run.close()
		}
	}()
	for age, ckp := range checkpoints {
		if ckp.Version <= CheckpointVersion12 {
			return 0, 0, moerr.NewNotSupportedf(ctx, "merge a checkpoint of version %d", ckp.Version)
		}
		objects, err := readMeta(ctx, ckp.Location, mp, fs)
		if err != nil {
			return 0, 0, err
		}
		for _, stats := range objects {
			file := checkpointFile{age: age, stats: stats}
			if zm := stats.SortKeyZoneMap(); zm.IsInited() {
				file.first = bytes.Clone(zm.GetMinBuf())
			}
			v.files = append(v.files, file)
		}
	}
	slices.SortFunc(v.files, func(a, b checkpointFile) int { return bytes.Compare(a.first, b.first) })
	files = len(v.files)
	for {
		if more, err := v.openRuns(ctx); err != nil || !more {
			return files, v.maxRuns, err
		}
		row, err := v.nextObject(ctx)
		if err == nil {
			err = visit(ctx, row)
		}
		if err != nil {
			return files, v.maxRuns, err
		}
	}
}

// openRuns opens the files that may have the next row, so that the first run
// has it. It returns false if there are no more rows.
func (v *objectVisitor) openRuns(ctx context.Context) (bool, error) {
	for len(v.files) > 0 && (len(v.runs) == 0 || bytes.Compare(v.files[0].first, v.runs[0].key()) <= 0) {
		file := v.files[0]
		v.files = v.files[1:]
		run := &checkpointRun{
			age: file.age, last: file.first,
			reader: newObjectReader(ctx, []objectio.ObjectStats{file.stats}, v.mp, v.fs),
			bat:    ckputil.MakeDataScanTableIDBatch(v.mp), mp: v.mp,
		}
		if ok, err := run.next(ctx); err != nil || !ok {
			run.close()
			if err != nil {
				return false, err
			}
			continue
		}
		heap.Push(&v.runs, run)
		v.maxRuns = max(v.maxRuns, len(v.runs))
	}
	return len(v.runs) > 0, nil
}

// nextObject takes all rows of the next object. The newest one has its current
// statistics.
func (v *objectVisitor) nextObject(ctx context.Context) (row checkpointRow, err error) {
	key := bytes.Clone(v.runs[0].object())
	for len(v.runs) > 0 && bytes.Equal(v.runs[0].object(), key) {
		// Rows of one object are ordered by (deleted, age).
		row = v.runs[0].row()
		ok, err := v.runs[0].next(ctx)
		if err != nil {
			return row, err
		}
		if ok {
			heap.Fix(&v.runs, 0)
		} else {
			heap.Pop(&v.runs).(*checkpointRun).close()
		}
		// A file can begin with the deletion of this object.
		if _, err = v.openRuns(ctx); err != nil {
			return row, err
		}
	}
	return row, nil
}

// writeObject writes the creation of an object, and its deletion if there is one.
func (m *checkpointMerger) writeObject(ctx context.Context, row checkpointRow) error {
	if !row.deleteTS.IsEmpty() && row.deleteTS.LT(&m.threshold) {
		return nil
	}
	if m.table.id != row.table || m.table.db != row.db {
		m.table.db, m.table.id = row.db, row.table
		var err error
		if m.table.skip, err = m.isDropped(ctx, row.db, row.table); err != nil {
			return err
		}
	}
	if m.table.skip {
		return nil
	}
	deleteTS := row.deleteTS
	row.deleteTS = types.TS{}
	if err := m.write(ctx, &row); err != nil || deleteTS.IsEmpty() {
		return err
	}
	row.deleteTS = deleteTS
	return m.write(ctx, &row)
}

// isDropped tells if the table was dropped before the threshold. Such a table
// may be gone from the catalog.
func (m *checkpointMerger) isDropped(ctx context.Context, dbID, tableID uint64) (bool, error) {
	table, exists, err := m.tables.Get(ctx, dbID, tableID)
	if err != nil || !exists {
		return true, err
	}
	dropped := func(entry catalog.BaseEntry) bool {
		entry.RLock()
		defer entry.RUnlock()
		return entry.DeleteBeforeLocked(m.threshold)
	}
	if table != nil && dropped(table.BaseEntryImpl) {
		return true, nil
	}
	db, err := m.catalog.GetDatabaseByID(dbID)
	return err == nil && dropped(db.BaseEntryImpl), nil
}

func (m *checkpointMerger) write(ctx context.Context, row *checkpointRow) (err error) {
	bat, mp := m.data.batch, m.data.allocator
	m.packer.Reset()
	ckputil.EncodeCluser(m.packer, row.table, row.objectType, row.stats.ObjectName().ObjectId(), !row.deleteTS.IsEmpty())
	if err = vector.AppendFixed(bat.Vecs[ckputil.TableObjectsAttr_Accout_Idx], row.account, false, mp); err != nil {
		return
	}
	if err = vector.AppendFixed(bat.Vecs[ckputil.TableObjectsAttr_DB_Idx], row.db, false, mp); err != nil {
		return
	}
	if err = vector.AppendFixed(bat.Vecs[ckputil.TableObjectsAttr_Table_Idx], row.table, false, mp); err != nil {
		return
	}
	if err = vector.AppendFixed(bat.Vecs[ckputil.TableObjectsAttr_ObjectType_Idx], row.objectType, false, mp); err != nil {
		return
	}
	if err = vector.AppendBytes(bat.Vecs[ckputil.TableObjectsAttr_ID_Idx], row.stats[:], false, mp); err != nil {
		return
	}
	if err = vector.AppendFixed(bat.Vecs[ckputil.TableObjectsAttr_CreateTS_Idx], row.createTS, false, mp); err != nil {
		return
	}
	if err = vector.AppendFixed(bat.Vecs[ckputil.TableObjectsAttr_DeleteTS_Idx], row.deleteTS, false, mp); err != nil {
		return
	}
	if err = vector.AppendBytes(bat.Vecs[ckputil.TableObjectsAttr_Cluster_Idx], m.packer.Bytes(), false, mp); err != nil {
		return
	}
	bat.SetRowCount(bat.Vecs[0].Length())
	if bat.Size() >= DefaultCheckpointSize || bat.RowCount() >= DefaultCheckpointBlockRows {
		if err = m.data.sinker.Write(ctx, bat); err != nil {
			return
		}
		bat.CleanOnlyData()
	}
	return
}

type checkpointRow struct {
	account            uint32
	db, table          uint64
	objectType         int8
	stats              objectio.ObjectStats
	createTS, deleteTS types.TS
}

// checkpointRun reads one sorted file.
type checkpointRun struct {
	age    int // position of the checkpoint
	reader *ckpObjectReader
	bat    *batch.Batch
	mp     *mpool.MPool
	pos    int
	last   []byte // the next key must not be smaller
}

func (r *checkpointRun) close() { r.bat.Clean(r.mp) }

func (r *checkpointRun) key() []byte {
	return r.bat.Vecs[ckputil.TableObjectsAttr_Cluster_Idx].GetBytesAt(r.pos)
}

// object is the key without its last field, which tells if the row is a deletion.
func (r *checkpointRun) object() []byte {
	key := r.key()
	return key[:len(key)-1]
}

// next moves to the next row, and returns false at the end of the file.
func (r *checkpointRun) next(ctx context.Context) (bool, error) {
	if r.bat.RowCount() > 0 {
		r.last = append(r.last[:0], r.key()...)
	}
	r.pos++
	for r.pos >= r.bat.RowCount() {
		r.bat.CleanOnlyData()
		r.pos = 0
		if end, err := r.reader.Read(ctx, r.bat, r.mp); err != nil || end {
			return false, err
		}
	}
	if bytes.Compare(r.last, r.key()) > 0 {
		return false, moerr.NewInternalError(ctx, "checkpoint file is not sorted")
	}
	return true, nil
}

func (r *checkpointRun) row() checkpointRow {
	vecs := r.bat.Vecs
	return checkpointRow{
		account:    vector.GetFixedAtNoTypeCheck[uint32](vecs[ckputil.TableObjectsAttr_Accout_Idx], r.pos),
		db:         vector.GetFixedAtNoTypeCheck[uint64](vecs[ckputil.TableObjectsAttr_DB_Idx], r.pos),
		table:      vector.GetFixedAtNoTypeCheck[uint64](vecs[ckputil.TableObjectsAttr_Table_Idx], r.pos),
		objectType: vector.GetFixedAtNoTypeCheck[int8](vecs[ckputil.TableObjectsAttr_ObjectType_Idx], r.pos),
		stats:      objectio.ObjectStats(vecs[ckputil.TableObjectsAttr_ID_Idx].GetBytesAt(r.pos)),
		createTS:   vector.GetFixedAtNoTypeCheck[types.TS](vecs[ckputil.TableObjectsAttr_CreateTS_Idx], r.pos),
		deleteTS:   vector.GetFixedAtNoTypeCheck[types.TS](vecs[ckputil.TableObjectsAttr_DeleteTS_Idx], r.pos),
	}
}

type checkpointRuns []*checkpointRun

func (h checkpointRuns) Len() int      { return len(h) }
func (h checkpointRuns) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h checkpointRuns) Less(i, j int) bool {
	if c := bytes.Compare(h[i].key(), h[j].key()); c != 0 {
		return c < 0
	}
	return h[i].age < h[j].age
}
func (h *checkpointRuns) Push(x any) { *h = append(*h, x.(*checkpointRun)) }
func (h *checkpointRuns) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}
