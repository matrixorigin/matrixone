// Copyright 2025 Matrix Origin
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

package catalog

import (
	"context"
	"encoding/base64"
	"fmt"
	"iter"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"

	"go.uber.org/zap"
)

type MergeNotifierOnCatalog interface {
	// OnCreateTableCommit is called when a table is created and committed.
	// The table is not visible to users until it is committed.
	OnCreateTableCommit(table MergeTable)
	// OnCreateNonAppendObject is called when a non-appendable object is created, committed is not required.
	// Implementations must not block on scheduler capacity: calls may hold catalog
	// locks. Object operations may be coalesced by table, but their count must be
	// preserved. CreateNonAppendObject only triggers merge work; rollback is fine.
	OnCreateNonAppendObject(table MergeTable)
	// OnCreateTableRollback reports terminal rollback of an uncommitted table
	// creation. Implementations must not block on scheduler capacity.
	OnCreateTableRollback(table MergeTable)
	// OnTableNeedsCheck asks to check a table for merges soon, so that it can be
	// unloaded. Implementations must not block.
	OnTableNeedsCheck(table MergeTable)
	// OnUnloadTable is called after the entry was removed from the catalog. The
	// table still exists, and can be open again as another entry. Implementations
	// must not block.
	OnUnloadTable(table MergeTable)
}

type CatalogEventSource interface {
	InitSource() iter.Seq[MergeTable]
	SetMergeNotifier(MergeNotifierOnCatalog)
	GetMergeSettingsBatchFn() func() (*batch.Batch, func())
}

type MergeDataItem interface {
	GetCreatedAt() types.TS
	GetObjectStats() *objectio.ObjectStats
}

type MergeTombstoneItem interface {
	MergeDataItem
	// IO
	ForeachRowid(
		ctx context.Context,
		reuseBatch any,
		each func(rowid types.Rowid, isNull bool, rowIdx int) error,
	) error
	// make a buffer batch for IO, reuse for every tombstone item
	// the second return value is the cleanup function
	MakeBufferBatch() (any, func())
}

type MergeTable interface {
	IterDataItem() iter.Seq[MergeDataItem]
	IterTombstoneItem() iter.Seq[MergeTombstoneItem]
	GetNameDesc() string
	GetBlockMaxRows() uint32
	ID() uint64
	HasDropCommitted() bool
	// IsCreateRolledBack reports terminal rollback of an uncommitted creation.
	// Unlike HasDropCommitted, it needs no committed delete node.
	IsCreateRolledBack() bool

	IsSpecialBigTable() bool // upgrade: old objects in big table is not merged by default
	IsFromPublication() bool // check if table is created by publication, should skip merge

	// Pin keeps the entry in the catalog until Unpin. It returns false if the
	// entry was unloaded.
	Pin() bool
	Unpin()
	// SetMergeIdle tells if the scheduler has nothing to do for the table. Only
	// then it can be unloaded.
	SetMergeIdle(idle bool)
}

type TNTombstoneItem struct {
	*ObjectEntry
}

func (catalog *Catalog) SetMergeNotifier(notifier MergeNotifierOnCatalog) {
	if notifier == nil {
		catalog.mergeNotifier.Store(nil)
		return
	}
	catalog.mergeNotifier.Store(&notifier)
}

func (catalog *Catalog) getMergeNotifier() MergeNotifierOnCatalog {
	notifier := catalog.mergeNotifier.Load()
	if notifier == nil {
		return nil
	}
	return *notifier
}

func (catalog *Catalog) InitSource() iter.Seq[MergeTable] {
	return func(yield func(MergeTable) bool) {
		p := new(LoopProcessor)
		p.TableFn = func(table *TableEntry) error {
			if table.IsActive() {
				yield(ToMergeTable(table))
			}
			return moerr.GetOkStopCurrRecur()
		}
		catalog.RecurLoop(p)
	}
}

func (t TNTombstoneItem) MakeBufferBatch() (any, func()) {
	bat, err := batch.NewBatchWithDeletesFromPool(
		[]types.Type{types.T_Rowid.ToType()}, 8192, t.GetObjectData().GetRuntime().VectorPool.Transient,
	)
	if err != nil {
		panic(err)
	}
	return bat, bat.Close
}

func (t TNTombstoneItem) ForeachRowid(
	ctx context.Context,
	reuseBatch any,
	each func(rowid types.Rowid, isNull bool, rowIdx int) error,
) error {
	bufferBatch := reuseBatch.(*batch.BatchWithDeletes)

	obj := t.GetObjectData()
	for blk := range t.BlockCnt() {
		if err := obj.Scan(
			ctx,
			&bufferBatch,
			txnbase.MockTxnReaderWithNow(),
			t.GetSchema(),
			uint16(blk),
			[]int{0}, // only the rowid column
			engine.MergeAllocator,
		); err != nil {
			return err
		}
		err := vector.ForeachFixed(bufferBatch.Vecs[0], nil, each)
		if err != nil {
			return err
		}

		bufferBatch.CleanOnlyData()
	}
	return nil
}

func ToMergeTable(tbl *TableEntry) MergeTable {
	return TNMergeTable{TableEntry: tbl}
}

type TNMergeTable struct {
	*TableEntry
}

func (t TNMergeTable) ID() uint64 {
	return t.TableEntry.ID
}

func (t TNMergeTable) IsCreateRolledBack() bool {
	return t.TableEntry.createRolledBack.Load()
}

// GetBlockMaxRows returns the configured data and tombstone block capacity.
func (t TNMergeTable) GetBlockMaxRows() uint32 {
	schema := t.GetLastestSchema(false)
	if schema == nil || schema.Extra == nil {
		return 0
	}
	return schema.Extra.BlockMaxRows
}

func (t TNMergeTable) IsSpecialBigTable() bool {
	name := t.GetLastestSchema(false).Name
	dbName := t.GetDB().GetName()
	if (name == "statement_info" || name == "rawlog") && dbName == "system" {
		return true
	}
	if name == "metric" && dbName == "system_metrics" {
		return true
	}
	return false
}

func (t TNMergeTable) Pin() bool { return t.TableEntry.tryPin() }

// Unpin does not mark the table as used: checks for merges must not keep tables
// open that no one else uses. A merge has its own pin.
func (t TNMergeTable) Unpin() { t.TableEntry.unpinUnused() }

func (t TNMergeTable) SetMergeIdle(idle bool) { t.TableEntry.mergeIdle.Store(idle) }

// IsFromPublication checks if the table is created by publication
// This flag is set when parsing properties in DefsToSchema
// It also recursively checks parent tables (for index tables and partition tables)
func (t TNMergeTable) IsFromPublication() bool {
	const no, yes = 1, 2
	if known := t.TableEntry.fromPublication.Load(); known != 0 {
		return known == yes
	}
	from, err := t.isTableFromPublication(t.TableEntry)
	if err != nil {
		// Do not merge while it is not known.
		logutil.Warn("CCPR MergeTable failed to get parent table", zap.Uint64("table", t.TableEntry.ID), zap.Error(err))
		return true
	}
	if from {
		t.TableEntry.fromPublication.Store(yes)
	} else {
		t.TableEntry.fromPublication.Store(no)
	}
	return from
}

// isTableFromPublication recursively checks if the table or any of its parent tables
// is created by publication (CCPR). Index tables and partition tables inherit this property
// from their parent tables.
func (t TNMergeTable) isTableFromPublication(entry *TableEntry) (bool, error) {
	if entry == nil {
		return false, nil
	}

	schema := entry.GetLastestSchema(false)
	if schema == nil {
		return false, nil
	}

	// If this table itself is from publication, return true immediately
	if schema.FromPublication {
		return true, nil
	}

	// Check parent table if exists (for index tables and partition tables)
	if schema.Extra == nil || schema.Extra.ParentTableID == 0 {
		return false, nil
	}

	// Get parent table from the same database
	db := entry.GetDB()
	if db == nil {
		logutil.Warn("CCPR MergeTable failed to get db")
		return false, nil
	}

	parentEntry, err := db.GetTableEntryByID(schema.Extra.ParentTableID)
	if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) && db.catalog.HasUnloadedTables() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if parentEntry, err = db.catalog.OpenTable(ctx, db, schema.AcInfo.TenantID, "", schema.Extra.ParentTableID, types.TS{}); err == nil {
			defer parentEntry.Unpin()
		}
	}
	if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
		logutil.Warn("CCPR MergeTable failed to get parent table", zap.Error(err))
		return false, nil
	}
	if err != nil {
		return false, err
	}

	// Recursively check parent table
	return t.isTableFromPublication(parentEntry)
}

func (t TNMergeTable) IterDataItem() iter.Seq[MergeDataItem] {
	return func(yield func(MergeDataItem) bool) {
		it := t.TableEntry.MakeDataVisibleObjectIt(txnbase.MockTxnReaderWithNow())
		defer it.Release()
		for it.Next() {
			item := it.Item()
			if !ObjectValid(item) {
				continue
			}
			if !yield(item) {
				break
			}
		}
	}
}

func (t TNMergeTable) IterTombstoneItem() iter.Seq[MergeTombstoneItem] {
	return func(yield func(MergeTombstoneItem) bool) {
		it := t.TableEntry.MakeTombstoneVisibleObjectIt(txnbase.MockTxnReaderWithNow())
		defer it.Release()
		for it.Next() {
			item := it.Item()
			if !ObjectValid(item) {
				continue
			}
			if !yield(TNTombstoneItem{ObjectEntry: item}) {
				break
			}
		}
	}
}

func ObjectValid(objectEntry *ObjectEntry) bool {
	if objectEntry.IsAppendable() {
		return false
	}
	if !objectEntry.IsActive() {
		return false
	}
	if !objectEntry.IsCommitted() {
		return false
	}
	if objectEntry.IsCreatingOrAborted() {
		return false
	}
	return true
}

type LevelDist struct {
	Lv               int
	ObjCnt           int     // hitted object count
	ObjCntProportion float64 // hitted object count / total object count
	DelAvg           float64 // average deleted row proportion of hitted objects
	DelVar           float64 // variance of deleted row proportion of hitted objects
}

type levelRaw struct {
	Hit   int
	Total int
	Props []float64
}

func LevelDistToZapFields(levelDist []LevelDist) []zap.Field {
	fields := make([]zap.Field, 0, len(levelDist)*4)
	for i, dist := range levelDist {
		prefix := fmt.Sprintf("l%d", i)
		fields = append(fields,
			zap.Int(prefix+"ObjCnt", dist.ObjCnt),
			zap.Float64(prefix+"ObjCntProportion", dist.ObjCntProportion),
			zap.Float64(prefix+"DelAvg", dist.DelAvg),
			zap.Float64(prefix+"DelVar", dist.DelVar),
		)
	}
	return fields
}

func InputObjectZapFields(
	tid uint64,
	stats *objectio.ObjectStats,
	createTime types.TS,
	isTombstone bool,
) []zap.Field {
	fields := make([]zap.Field, 0, 4)
	fields = append(fields, zap.Uint64("tid", tid))
	fields = append(fields, zap.Bool("isTombstone", isTombstone))
	fields = append(fields, zap.String("stats", base64.StdEncoding.EncodeToString(stats[:])))
	fields = append(fields, zap.String("createTime", createTime.ToString()))
	return fields
}

func LogInputDataObject(
	table *TableEntry,
	stats *objectio.ObjectStats,
	createTime types.TS,
) {
	fields := InputObjectZapFields(table.ID, stats, createTime, false)
	logutil.Info("InputObject", fields...)
}

func LogInputTombstoneObjectWithExistingBatches(
	table *TableEntry,
	stats *objectio.ObjectStats,
	createTime types.TS,
	existingBatches []*batch.Batch,
) {
	rowids := make(map[objectio.ObjectId]int)
	for _, bat := range existingBatches {
		rids := vector.MustFixedColNoTypeCheck[types.Rowid](bat.Vecs[0])
		for i := range len(rids) {
			rowids[*rids[i].BorrowObjectID()]++
		}
	}
	dist := CalcTombstoneDist(table, rowids)
	fields := InputObjectZapFields(table.ID, stats, createTime, true)
	fields = append(fields, LevelDistToZapFields(dist)...)
	logutil.Info("InputObject", fields...)
}

func LogInputTombstoneObjectAsync(
	table *TableEntry,
	stats *objectio.ObjectStats,
	createTime types.TS,
	rt *dbutils.Runtime,
) {
	job := func() error {
		ctx := context.Background()
		rowids := make(map[objectio.ObjectId]int)
		for i := range stats.BlkCnt() {
			loc := stats.BlockLocation(uint16(i), objectio.BlockMaxRows)
			vectors, closeFunc, err := ioutil.LoadColumns2(
				ctx,
				[]uint16{uint16(0)},
				nil,
				rt.Fs,
				loc,
				fileservice.Policy(0),
				false,
				nil,
			)
			if err != nil {
				continue
			}
			cnVec := vectors[0]
			rids := vector.MustFixedColNoTypeCheck[types.Rowid](cnVec)
			for j := range len(rids) {
				rowids[*rids[j].BorrowObjectID()]++
			}
			closeFunc()
		}
		dist := CalcTombstoneDist(table, rowids)
		fields := InputObjectZapFields(table.ID, stats, createTime, true)
		fields = append(fields, LevelDistToZapFields(dist)...)
		logutil.Info("InputObject", fields...)
		return nil
	}
	rt.Scheduler.ScheduleFn(nil, tasks.IOTask, job)
}

func CalcTombstoneDist(
	table *TableEntry,
	rowids map[objectio.ObjectId]int,
) []LevelDist {
	levelDist := make([]LevelDist, 8)
	levelRaw := make([]levelRaw, 8)

	for id, cnt := range rowids {
		meta, _ := table.GetObjectByID(&id, false)
		if meta == nil || meta.IsAppendable() {
			continue
		}

		lv := meta.GetLevel()
		levelRaw[lv].Hit++
		proportion := float64(cnt) / float64(meta.Rows())
		levelRaw[lv].Props = append(levelRaw[lv].Props, proportion)
	}

	it := table.MakeDataVisibleObjectIt(txnbase.MockTxnReaderWithNow())
	defer it.Release()
	for it.Next() {
		item := it.Item()
		if !ObjectValid(item) {
			continue
		}
		lv := item.GetLevel()
		levelRaw[lv].Total++
	}

	for lv := range levelRaw {
		levelDist[lv].Lv = lv
		levelDist[lv].ObjCnt = levelRaw[lv].Hit
		if levelRaw[lv].Total > 0 {
			p := float64(levelRaw[lv].Hit) / float64(levelRaw[lv].Total)
			levelDist[lv].ObjCntProportion = p
		}

		// Calculate average and variance of deleted row proportion
		cnt := len(levelRaw[lv].Props)
		if cnt > 0 {
			// Calculate average
			sum := 0.0
			for _, prop := range levelRaw[lv].Props {
				sum += prop
			}
			avg := sum / float64(cnt)
			levelDist[lv].DelAvg = avg

			// Calculate variance
			if cnt > 1 {
				varSum := 0.0
				for _, prop := range levelRaw[lv].Props {
					diff := prop - avg
					varSum += diff * diff
				}
				levelDist[lv].DelVar = varSum / float64(cnt)
			}
		}
	}
	return levelDist
}

type traceTables struct {
	sync.RWMutex
	m map[uint64]struct{}
}

func AddMergeTrace(id uint64) {
	tarceTablesGlobal.Lock()
	defer tarceTablesGlobal.Unlock()
	tarceTablesGlobal.m[id] = struct{}{}
}

func RemoveMergeTrace(id uint64) {
	tarceTablesGlobal.Lock()
	defer tarceTablesGlobal.Unlock()
	delete(tarceTablesGlobal.m, id)
}

func CheckMergeTrace(id uint64) (in bool) {
	tarceTablesGlobal.RLock()
	defer tarceTablesGlobal.RUnlock()
	_, ok := tarceTablesGlobal.m[id]
	return ok
}

var tarceTablesGlobal *traceTables

func init() {
	tarceTablesGlobal = &traceTables{
		m: make(map[uint64]struct{}),
	}
}
