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
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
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
// merges all files, and has one block of each in memory.
func MergeCheckpoints(
	ctx context.Context,
	end types.TS,
	versionInterval time.Duration,
	checkpoints []CheckpointLocation,
	c *catalog.Catalog,
	fs fileservice.FileService,
) (_ *CheckpointData_V2, err error) {
	m := checkpointMerger{
		threshold: types.BuildTS(end.Physical()-versionInterval.Nanoseconds(), end.Logical()),
		catalog:   c,
		data:      NewCheckpointData_V2(engine.CheckpointAllocator, 0, fs),
		packer:    types.NewPacker(),
	}
	defer m.packer.Close()
	defer func() {
		for _, run := range m.runs {
			run.close()
		}
		if err != nil {
			m.data.Close()
		}
	}()
	if err = m.open(ctx, checkpoints, fs); err != nil {
		return nil, err
	}
	for len(m.runs) > 0 {
		if err = m.mergeObject(ctx); err != nil {
			return nil, err
		}
	}
	return m.data, nil
}

type checkpointMerger struct {
	threshold types.TS // objects and tables that were dropped before are left out
	catalog   *catalog.Catalog
	runs      checkpointRuns // a heap
	data      *CheckpointData_V2
	packer    *types.Packer

	// table is the one that mergeObject saw last.
	table struct {
		db, id uint64
		skip   bool
	}
}

func (m *checkpointMerger) open(ctx context.Context, checkpoints []CheckpointLocation, fs fileservice.FileService) error {
	for age, ckp := range checkpoints {
		if ckp.Version <= CheckpointVersion12 {
			return moerr.NewNotSupportedf(ctx, "merge a checkpoint of version %d", ckp.Version)
		}
		files, err := readMeta(ctx, ckp.Location, m.data.allocator, fs)
		if err != nil {
			return err
		}
		for _, file := range files {
			run := &checkpointRun{
				age: age, reader: newObjectReader(ctx, []objectio.ObjectStats{file}, m.data.allocator, fs),
				bat: ckputil.MakeDataScanTableIDBatch(m.data.allocator), mp: m.data.allocator,
			}
			ok, err := run.next(ctx)
			if err != nil || !ok {
				run.close()
				if err != nil {
					return err
				}
				continue
			}
			m.runs = append(m.runs, run)
		}
	}
	heap.Init(&m.runs)
	return nil
}

// mergeObject takes all rows of the next object, and writes its creation, and
// its deletion if there is one. The newest row has the current statistics.
func (m *checkpointMerger) mergeObject(ctx context.Context) error {
	key := bytes.Clone(m.runs[0].object())
	row := m.runs[0].row()
	for len(m.runs) > 0 && bytes.Equal(m.runs[0].object(), key) {
		// Rows of one object are ordered by (deleted, age).
		row = m.runs[0].row()
		ok, err := m.runs[0].next(ctx)
		if err != nil {
			return err
		}
		if ok {
			heap.Fix(&m.runs, 0)
		} else {
			heap.Pop(&m.runs).(*checkpointRun).close()
		}
	}
	if !row.deleteTS.IsEmpty() && row.deleteTS.LT(&m.threshold) {
		return nil
	}
	if m.table.id != row.table || m.table.db != row.db {
		m.table.db, m.table.id = row.db, row.table
		m.table.skip = m.isDropped(row.db, row.table)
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
func (m *checkpointMerger) isDropped(dbID, tableID uint64) bool {
	db, err := m.catalog.GetDatabaseByID(dbID)
	if err != nil {
		return true
	}
	table, err := db.GetTableEntryByID(tableID)
	if err != nil {
		return true
	}
	dropped := func(entry catalog.BaseEntry) bool {
		entry.RLock()
		defer entry.RUnlock()
		return entry.DeleteBeforeLocked(m.threshold)
	}
	return dropped(db.BaseEntryImpl) || dropped(table.BaseEntryImpl)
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
	last   []byte // key of the last row of the previous block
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
