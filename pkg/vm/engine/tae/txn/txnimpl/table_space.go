// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package txnimpl

import (
	"context"
	"fmt"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
)

type tableSpace struct {
	entry       *catalog.ObjectEntry
	isTombstone bool

	appendable *anode
	//index for primary key
	index TableIndex
	//nodes contains anode and node.
	node         *anode
	table        *txnTable
	rows         uint32
	appends      []*appendCtx
	applied      int
	preparedRows uint32
	frozenRows   uint32
	frozenInfos  int
	nobj         handle.Object

	stats         []objectio.ObjectStats
	statsMap      map[objectio.ObjectNameShort]struct{}
	preparedStats int

	// for tombstone table space
	objs []*objectio.ObjectId
}

func (space *tableSpace) FreezeApply(ctx context.Context) error {
	if err := space.PrepareApply(ctx); err != nil {
		return err
	}
	if err := space.ApplyAppend(); err != nil {
		return err
	}
	space.frozenRows = space.preparedRows
	if space.node != nil {
		space.frozenInfos = len(space.node.appends)
	}
	return nil
}

// ReapplyFrozen overwrites the stable destinations allocated during Freeze.
// Transfer may replace and compact tombstone workspace rows, but it preserves
// their cardinality, so the ordinal mapping remains valid.
func (space *tableSpace) ReapplyFrozen() (err error) {
	if space.node == nil || space.frozenRows == 0 {
		return nil
	}
	infos := space.node.appends
	if len(infos) > space.frozenInfos {
		infos = infos[:space.frozenInfos]
	}
	for _, info := range infos {
		if info.srcOff >= space.frozenRows {
			break
		}
		length := info.srcLen
		if info.srcOff+length > space.frozenRows {
			length = space.frozenRows - info.srcOff
		}
		bat, _ := space.node.Window(info.srcOff, info.srcOff+length)
		tableData := space.table.entry.GetTableData()
		// Use a short-lived handle so patching a known destination cannot make
		// the allocator's handle point back to an older object.
		patchHandle := tableData.GetHandle(space.isTombstone)
		driver := patchHandle.SetAppender(&info.dest)
		err = driver.ApplyAppendAt(bat, info.destOff, space.node.appendSourceSchema())
		driver.Close()
		bat.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func newTableSpace(table *txnTable, isTombstone bool) *tableSpace {
	space := &tableSpace{
		index:       NewSimpleTableIndex(),
		appends:     make([]*appendCtx, 0),
		table:       table,
		isTombstone: isTombstone,
	}
	space.entry = catalog.NewStandaloneObject(
		table.entry,
		table.store.txn.GetStartTS(),
		isTombstone)
	return space
}

// register a non-appendable insertNode.
func (space *tableSpace) registerStats(statsList ...objectio.ObjectStats) {
	if space.stats == nil {
		space.stats = make([]objectio.ObjectStats, 0)
		space.statsMap = make(map[objectio.ObjectNameShort]struct{})
	}

	space.stats = append(space.stats, statsList...)
	for _, stats := range statsList {
		space.statsMap[*stats.ObjectShortName()] = struct{}{}
	}
}

func (space *tableSpace) isStatsExisted(o objectio.ObjectStats) bool {
	_, ok := space.statsMap[*o.ObjectShortName()]
	return ok
}

// register an appendable insertNode.
func (space *tableSpace) registerANode() {
	n := NewANode(
		space.table,
		space.entry,
		space.isTombstone,
	)
	space.appendable = n
	space.node = n
}

func (tbl *txnTable) NeedRollback() bool {
	return tbl.createEntry != nil && tbl.dropEntry != nil
}

// ApplyAppend applies all the anodes into appendable blocks
// and un-reference the appendable blocks which had been referenced when PrepareApply.
func (space *tableSpace) ApplyAppend() (err error) {
	// Freeze may have reserved several destinations before payload application.
	// If one ApplyAppendAt fails, the remaining appenders still own object
	// references; release them on every exit so a failed transaction cannot
	// keep an object permanently non-compactable.
	defer space.CloseAppends()
	for space.applied < len(space.appends) {
		ctx := space.appends[space.applied]
		bat, _ := ctx.node.Window(ctx.start, ctx.start+ctx.count)
		if err = ctx.driver.ApplyAppendAt(
			bat, ctx.dest, ctx.node.appendSourceSchema()); err != nil {
			bat.Close()
			return
		}
		bat.Close()
		id := ctx.driver.GetID()
		ctx.node.AddApplyInfo(
			ctx.start,
			ctx.count,
			ctx.dest,
			ctx.count, id)
		ctx.driver.Close()
		ctx.driver = nil
		space.applied++
	}
	return
}

func (space *tableSpace) PrepareApply(ctx context.Context) (err error) {
	defer func() {
		if err != nil {
			// Close All unclosed Appends: un-reference all the appendable blocks.
			space.CloseAppends()
		}
	}()
	if space.node != nil {
		if err = space.prepareApplyANode(ctx, space.node, space.preparedRows); err != nil {
			return
		}
		space.preparedRows = space.node.Rows()
	}
	for ; space.preparedStats < len(space.stats); space.preparedStats++ {
		stats := space.stats[space.preparedStats]
		if err = space.prepareApplyObjectStats(stats); err != nil {
			return
		}
	}
	return
}

func (space *tableSpace) prepareApplyANode(ctx context.Context, node *anode, startOffset uint32) (err error) {
	if startOffset == 0 {
		node.Compact()
	}
	tableData := space.table.entry.GetTableData()
	appended := startOffset
	var vec *vector.Vector
	if startOffset == 0 {
		vec = space.table.store.rt.VectorPool.Small.GetVector(&objectio.RowidType)
		defer func() {
			if err != nil {
				vector.ReleaseVector(vec)
			}
		}()
	} else {
		vec = node.data.Vecs[space.table.GetLocalSchema(space.isTombstone).PhyAddrKey.Idx]
	}
	for appended < node.Rows() {
		// The table lock owns candidate selection/creation only. A transaction
		// waiting for an object's writer must not block the other object kind.
		tableData.LockAppend()
		if err = ctx.Err(); err != nil {
			tableData.UnlockAppend()
			return err
		}
		if !space.isTombstone {
			bound := space.table.GetLocalSchema(false)
			published := space.table.entry.GetLastestSchemaLocked(false)
			if usesEvolvedLayout(bound, published) {
				if err := validateBoundWriteLayout(bound, published); err != nil {
					tableData.UnlockAppend()
					return err
				}
			}
		}
		tableHandle := tableData.GetHandle(space.isTombstone)
		appender, err := tableHandle.GetAppender()
		if moerr.IsMoErrCode(err, moerr.ErrAppendableObjectNotFound) {
			// A txn-local handle can still point to an object another txn has
			// filled. GetAppender clears that stale cache; retry once to resolve
			// the catalog's current appendable object before creating a new one.
			appender, err = tableHandle.GetAppender()
		}
		if moerr.IsMoErrCode(err, moerr.ErrAppendableObjectNotFound) {
			objH, err2 := space.table.CreateObject(space.isTombstone)
			if err2 != nil {
				tableData.UnlockAppend()
				return err2
			}
			appender = tableHandle.SetAppender(objH.Fingerprint())
			objH.Close()
		} else if err != nil {
			tableData.UnlockAppend()
			return err
		}
		if !appender.IsSameColumns(space.table.GetLocalSchema(space.isTombstone)) {
			appender.Close()
			tableData.UnlockAppend()
			return moerr.NewInternalErrorNoCtx("schema changed, please rollback and retry")
		}

		// Appendable carriers are independently committed. Publish only the
		// non-owning candidate here; the referenced appender and object locks
		// protect the subsequent reservation, not this table-wide mutex.
		tableData.ApplyHandle(tableHandle, space.isTombstone)
		tableData.UnlockAppend()
		if err = ctx.Err(); err != nil {
			appender.Close()
			return err
		}
		// The object MVCC writer lock atomically registers the AppendNode and
		// its row range. It also serializes sealing, so no object admission lock
		// is held while waiting for commit writers or constructing the node.
		anode, created, toAppend, err := appender.PrepareAppend(
			ctx,
			node.isMergeCompact,
			node.Rows()-appended,
			space.table.store.txn)
		if err != nil {
			appender.Close()
			return err
		}
		if toAppend == 0 {
			// Another writer sealed this candidate after GetAppender selected it.
			appender.Close()
			continue
		}
		destOff := anode.GetMaxRow() - toAppend
		// Materialize the reserved range without holding the table allocator
		// locks. The appender reference pins the object until this range has an
		// append context; rollback must retain physical rows even if applying
		// the payload fails. ReserveAppend is monotonic, so a later reservation
		// may materialize first without being overwritten here.
		appender.ReserveAppend(destOff, toAppend)
		/// ------- Attach AppendNode Successfully -----
		appendContext := &appendCtx{
			driver: appender,
			node:   node,
			anode:  anode,
			start:  appended,
			count:  toAppend,
			dest:   destOff,
		}
		space.appends = append(space.appends, appendContext)
		if created {
			space.table.txnEntries.Append(anode)
			if err = space.table.store.IncreateWriteCnt("prepare apply anode"); err != nil {
				return err
			}
		}

		objID := appender.GetMeta().(*catalog.ObjectEntry).ID()
		col := space.table.store.rt.VectorPool.Small.GetVector(&objectio.RowidType)
		blkID := objectio.NewBlockidWithObjectID(objID, 0)
		if err = objectio.ConstructRowidColumnTo(
			col,
			&blkID,
			anode.GetMaxRow()-toAppend,
			toAppend,
			col.MPool(),
		); err != nil {
			vector.ReleaseVector(col)
			return err
		}
		if err = vec.UnionBatch(col, 0, col.Length(), nil, vec.MPool()); err != nil {
			vector.ReleaseVector(col)
			return err
		}
		vector.ReleaseVector(col)
		id := appender.GetID()
		space.table.store.warChecker.Insert(appender.GetMeta().(*catalog.ObjectEntry))
		space.table.store.txn.GetMemo().AddObject(space.table.entry.GetDB().ID,
			id.TableID, id.ObjectID(), space.isTombstone)
		appended += toAppend
		if appended == node.Rows() {
			break
		}
	}
	if startOffset == 0 {
		vector.ReleaseVector(node.data.Vecs[space.table.GetLocalSchema(space.isTombstone).PhyAddrKey.Idx])
		node.data.Vecs[space.table.GetLocalSchema(space.isTombstone).PhyAddrKey.Idx] = vec
	}
	return nil
}

func (space *tableSpace) prepareApplyObjectStats(stats objectio.ObjectStats) (err error) {
	sid := stats.ObjectName().ObjectId()
	shouldCreateNewObj := func() bool {
		if space.nobj == nil {
			return true
		}
		entry := space.nobj.GetMeta().(*catalog.ObjectEntry)
		return !entry.ID().EQ(sid)
	}

	if shouldCreateNewObj() {
		// another site to SetLevel is in committing merge task
		if stats.OriginSize() > options.DefaultMinOsizeQualifiedBytes {
			stats.SetLevel(1)
		}
		if catalog.CheckMergeTrace(space.table.entry.ID) {
			if space.isTombstone {
				catalog.LogInputTombstoneObjectAsync(
					space.table.entry,
					&stats,
					space.table.store.txn.GetStartTS(),
					space.table.store.rt,
				)
			} else {
				catalog.LogInputDataObject(
					space.table.entry,
					&stats,
					space.table.store.txn.GetStartTS(),
				)
			}
		}
		space.nobj, err = space.table.CreateNonAppendableObject(
			&objectio.CreateObjOpt{Stats: &stats, IsTombstone: space.isTombstone})
		if err != nil {
			return
		}
		if space.isTombstone {
			v2.TaskTombstoneInputSizeCounter.Add(float64(stats.OriginSize()))
		} else {
			v2.TaskDataInputSizeCounter.Add(float64(stats.OriginSize()))
		}
	}

	return
}

// CloseAppends un-reference the appendable blocks
func (space *tableSpace) CloseAppends() {
	for _, ctx := range space.appends {
		if ctx.driver != nil {
			ctx.driver.Close()
			ctx.driver = nil
		}
	}
}

// Append appends batch of data into anode.
func (space *tableSpace) Append(data *batch.BatchWithDeletes) (dur float64, err error) {
	if space.appendable == nil {
		space.registerANode()
	}
	appended := uint32(0)
	offset := uint32(0)
	length := uint32(data.Length())
	schema := space.table.GetLocalSchema(space.isTombstone)
	for {
		h := space.appendable
		appended, err = h.Append(data, offset)
		if err != nil {
			return
		}
		dedupType := space.table.store.txn.GetDedupType()
		if schema.HasPK() && !dedupType.SkipWorkSpace() {
			now := time.Now()
			if err = space.index.BatchInsert(
				schema.GetSingleSortKey().Name,
				data.Vecs[schema.GetSingleSortKeyIdx()],
				int(offset),
				int(appended),
				space.rows,
				false); err != nil {
				break
			}
			dur += time.Since(now).Seconds()
		}
		offset += appended
		space.rows += appended
		if offset >= length {
			break
		}
	}
	return
}

// AddDataFiles transfers blocks with meta location into non-appendable nodes
func (space *tableSpace) AddDataFiles(
	pkVecs []*vector.Vector,
	stats objectio.ObjectStats,
) (err error) {
	for i := range pkVecs {
		dedupType := space.table.store.txn.GetDedupType()
		//insert primary keys into space.index
		if pkVecs != nil && !dedupType.SkipWorkSpace() {
			if err = space.index.BatchInsert(
				space.table.GetLocalSchema(space.isTombstone).GetSingleSortKey().Name,
				pkVecs[i],
				0,
				pkVecs[i].Length(),
				space.rows,
				false,
			); err != nil {
				return
			}
			space.rows += uint32(pkVecs[i].Length())
		}
	}
	space.registerStats(stats)
	return nil
}

func (space *tableSpace) DeleteFromIndex(from, to uint32, node *anode) (err error) {
	schema := space.table.GetLocalSchema(space.isTombstone)
	for i := from; i <= to; i++ {
		v, _, err := node.GetValue(schema.GetSingleSortKeyIdx(), i)
		if err != nil {
			return err
		}
		if err = space.index.Delete(v); err != nil {
			return err
		}
	}
	return
}

// RangeDelete delete rows : [start, end]
func (space *tableSpace) RangeDelete(start, end uint32) error {
	err := space.node.RangeDelete(start, end)
	if err != nil {
		return err
	}
	if !space.table.GetLocalSchema(space.isTombstone).HasPK() {
		// If no pk defined
		return err
	}
	err = space.DeleteFromIndex(start, start, space.node)
	return err
}

// CollectCmd collect txnCmd for anode whose data resides in memory.
func (space *tableSpace) CollectCmd(cmdMgr *commandManager) (err error) {
	if space.node == nil {
		return
	}
	csn := uint32(0xffff) // Special cmd
	cmd, err := space.node.MakeCommand(csn)
	if err != nil {
		panic(err)
	}
	if cmd != nil {
		cmdMgr.AddInternalCmd(cmd)
	}
	return
}

func (space *tableSpace) DeletesToString() string {
	var s string
	s = fmt.Sprintf("%s\t<INode>: %s\n", s, space.node.PrintDeletes())
	return s
}

func (space *tableSpace) IsDeleted(row uint32) bool {
	return space.node.IsRowDeleted(row)
}

func (space *tableSpace) Rows() (n uint32) {
	return space.node.Rows()
}

func (space *tableSpace) GetByFilter(filter *handle.Filter) (id *model.ID, offset uint32, err error) {
	if !space.table.GetLocalSchema(space.isTombstone).HasPK() {
		id = space.table.entry.AsCommonID()
		rid := filter.Val.(types.Rowid)
		offset = rid.GetRowOffset()
		id.BlockID = *rid.BorrowBlockID()
		return
	}
	id = space.entry.AsCommonID()
	if v, ok := filter.Val.([]byte); ok {
		offset, err = space.index.Search(string(v))
	} else {
		offset, err = space.index.Search(filter.Val)
	}
	if err != nil {
		return
	}
	return
}

func (space *tableSpace) BatchDedup(key *vector.Vector) error {
	return space.index.BatchDedup(space.table.GetLocalSchema(space.isTombstone).GetSingleSortKey().Name, key)
}

func (space *tableSpace) Scan(
	ctx context.Context, bat **batch.BatchWithDeletes, colIdxes []int, mp *mpool.MPool,
) error {
	return space.node.Scan(ctx, bat, colIdxes, mp)
}

func (space *tableSpace) HybridScan(
	ctx context.Context, bat **batch.BatchWithDeletes, colIdxes []int, mp *mpool.MPool,
) error {
	if err := space.node.Scan(ctx, bat, colIdxes, mp); err != nil {
		return err
	}
	if space.node.data.Deletes.IsEmpty() {
		return nil
	}
	if (*bat).Deletes == nil {
		(*bat).Deletes = &nulls.Nulls{}
		(*bat).Deletes.Init(mp)
	}
	(*bat).Deletes.Or(space.node.data.Deletes)
	return nil
}

func (space *tableSpace) Prefetch(obj *catalog.ObjectEntry) error {
	n := space.node
	return n.Prefetch()
}

func (space *tableSpace) GetValue(row uint32, col uint16) (any, bool, error) {
	return space.node.GetValue(int(col), row)
}

// Close free the resource when transaction commits.
func (space *tableSpace) Close() (err error) {
	if space.node != nil {
		space.node.Close()
	}
	space.index.Close()
	space.index = nil
	space.node = nil
	space.appendable = nil
	return
}
