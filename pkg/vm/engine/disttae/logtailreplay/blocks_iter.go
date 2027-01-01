// Copyright 2023 Matrix Origin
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

package logtailreplay

import (
	"bytes"
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/tidwall/btree"
)

type objectsIter struct {
	onlyVisible bool
	ts          types.TS
	iter        btree.IterG[objectio.ObjectEntry]
}

var _ objectio.ObjectIter = new(objectsIter)

func (b *objectsIter) Next() bool {
	for b.iter.Next() {
		entry := b.iter.Item()
		if b.onlyVisible && !entry.Visible(b.ts) {
			// not visible
			continue
		}
		return true
	}
	return false
}

func (b *objectsIter) Entry() objectio.ObjectEntry {
	return b.iter.Item()
}

func (b *objectsIter) Close() error {
	b.iter.Release()
	return nil
}

type BlocksIter interface {
	Next() bool
	Close() error
	Entry() types.Blockid
}

func (p *PartitionState) ApproxInMemTombstones() int {
	return p.inMemTombstoneRowIdIndex.Len()
}

func (p *PartitionState) ApproxInMemRows() int {
	return p.rows.Len()
}

// ApproxMemory estimates the memory of a subscribed table, in bytes: this state
// and the statistics of the table. It is not exact: rows of a batch share it.
func (p *PartitionState) ApproxMemory() int {
	const table, entry = 8 << 10, 1 << 10
	return table + entry*(p.rows.Len()+p.dataObjectsNameIndex.Len()+p.tombstoneObjectsNameIndex.Len())
}

// ApproxDataObjectsNum not accurate!  only used by stats
func (p *PartitionState) ApproxDataObjectsNum() int {
	return p.dataObjectsNameIndex.Len()
}

// VisibleDataObjectsAtMost reports whether at most limit data objects are
// visible at snapshot. Unlike ApproxDataObjectsNum, it does not count the
// objects a merge has already replaced. It reads no object metadata and stops
// at the first visible object past limit.
func (p *PartitionState) VisibleDataObjectsAtMost(snapshot types.TS, limit int) (bool, error) {
	iter, err := p.NewObjectsIter(snapshot, true, false)
	if err != nil {
		return false, err
	}
	defer iter.Close()
	visible := 0
	for iter.Next() {
		if visible++; visible > limit {
			return false, nil
		}
	}
	return true, nil
}

func (p *PartitionState) ApproxTombstoneObjectsNum() int {
	return p.tombstoneObjectsNameIndex.Len()
}

// TombstoneObjectAt uses the order of NewObjectsIter(ts, false, true).
// Ordinals are valid only on the immutable snapshot that produced them.
func (p *PartitionState) TombstoneObjectAt(ordinal int) (objectio.ObjectEntry, error) {
	entry, ok := p.tombstoneObjectDTSIndex.GetAt(ordinal)
	if !ok {
		return objectio.ObjectEntry{}, moerr.NewInternalErrorNoCtxf("unknown tombstone ordinal %d", ordinal)
	}
	return entry, nil
}

func (p *PartitionState) newTombstoneObjectsIter(
	snapshot types.TS,
	onlyVisible bool) *objectsIter {

	iter := p.tombstoneObjectDTSIndex.Iter()
	if onlyVisible {
		pivot := objectio.ObjectEntry{
			DeleteTime: snapshot,
		}

		iter.Seek(pivot)
		if !iter.Prev() && p.tombstoneObjectDTSIndex.Len() > 0 {
			// reset iter only when seeked to the first item
			iter.Release()
			iter = p.tombstoneObjectDTSIndex.Iter()
		}
	}

	ret := &objectsIter{
		onlyVisible: onlyVisible,
		ts:          snapshot,
		iter:        iter,
	}
	return ret
}

// VisitVisibleTombstoneObjects allows callers to stop a walk even when the
// timestamp filter skips a long run of entries.
func (p *PartitionState) VisitVisibleTombstoneObjects(
	ctx context.Context, snapshot types.TS, visit func(objectio.ObjectEntry),
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.checkObjectSnapshot(snapshot); err != nil {
		return err
	}
	iter := p.newTombstoneObjectsIter(snapshot, true)
	defer iter.Close()
	for iter.iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry := iter.Entry(); entry.Visible(snapshot) {
			visit(entry)
		}
	}
	return ctx.Err()
}

func (p *PartitionState) newDataObjectIter(
	snapshot types.TS,
	onlyVisible bool) (objectio.ObjectIter, error) {

	iter := p.dataObjectsNameIndex.Iter()
	ret := &objectsIter{
		onlyVisible: onlyVisible,
		ts:          snapshot,
		iter:        iter,
	}
	return ret, nil
}

func (p *PartitionState) IsNil() bool {
	return p == nil
}

func (p *PartitionState) NewObjectsIter(
	snapshot types.TS,
	onlyVisible bool,
	visitTombstone bool,
) (objectio.ObjectIter, error) {
	if err := p.checkObjectSnapshot(snapshot); err != nil {
		return nil, err
	}
	if visitTombstone {
		return p.newTombstoneObjectsIter(snapshot, onlyVisible), nil
	}
	return p.newDataObjectIter(snapshot, onlyVisible)
}

func (p *PartitionState) checkObjectSnapshot(snapshot types.TS) error {
	if !p.IsEmpty() && snapshot.LT(&p.start) {
		return moerr.NewTxnStaleNoCtxf(
			"(%s<%s)",
			snapshot.ToString(), p.start.ToString(),
		)
	}
	return nil
}

func (p *PartitionState) NewDirtyBlocksIter() BlocksIter {
	//iter := p.dirtyBlocks.Copy().Iter()

	return nil
}

// In concurrent delete scenario, the following case may happen:
//
// / txn1   cn: write s3 tombstone      dn: commit s3 tombstone
// /	    |                              |
// /	----+---------------------+--------+-----------+---------->
// /	                          |                    |
// / txn2           cn: delete mem row(blocked)        cn: query PrimaryKeysMayBeModified and it returns false, which is wrong
//
// what PrimaryKeysMayBeModified does:
//  1. no mem rows in partition state
//  2. lastFlushTimestamp > from
//  3. it boils down to PKPersistedBetween, where dataobjects are empty and tombstones are ignored
func (p *PartitionState) HasTombstoneChanged(from, to types.TS) (exist bool) {
	if p.tombstoneObjectDTSIndex.Len() == 0 {
		return false
	}
	iter := p.tombstoneObjectDTSIndex.Iter()
	defer iter.Release()

	// Created after from
	if iter.Seek(objectio.ObjectEntry{CreateTime: from}) {
		return true
	}

	iter.First()
	// Deleted after from
	ok := iter.Seek(objectio.ObjectEntry{DeleteTime: from})
	if ok {
		item := iter.Item()
		return !item.DeleteTime.IsEmpty()
	}
	return false
}

// GetChangedTombstoneObjsBetween returns tombstone objects whose CreateTime >= from or DeleteTime >= from.
func (p *PartitionState) GetChangedTombstoneObjsBetween(from types.TS) (objs []objectio.ObjectEntry) {
	if p.tombstoneObjectDTSIndex.Len() == 0 {
		return
	}
	iter := p.tombstoneObjectDTSIndex.Iter()

	// tombstoneObjectDTSIndex is sorted by DeleteTime asc (empty=MaxTs last).
	// Seek to DeleteTime=from, step back one.
	// Live objects (DeleteTime=empty=MaxTs) are always at the end and will be visited.
	pivot := objectio.ObjectEntry{DeleteTime: from}
	iter.Seek(pivot)
	if !iter.Prev() && p.tombstoneObjectDTSIndex.Len() > 0 {
		// Seeked to the first item; reset iter so Next() starts from the beginning.
		iter.Release()
		iter = p.tombstoneObjectDTSIndex.Iter()
	}

	for ok := iter.Next(); ok; ok = iter.Next() {
		entry := iter.Item()
		if entry.CreateTime.GE(&from) {
			objs = append(objs, entry)
		} else if !entry.DeleteTime.IsEmpty() && entry.DeleteTime.GE(&from) {
			objs = append(objs, entry)
		}
	}
	iter.Release()
	return
}

// GetChangedObjsBetween gets object changes in (begin, end]. Objects at begin
// are already part of the transaction snapshot. An object created and deleted
// wholly inside the interval is ignored by this snapshot-based projection.
// In-memory tombstone transfer uses its own projection below because retained
// RowIDs may have already been rewritten into intermediate objects.
func (p *PartitionState) GetChangedObjsBetween(
	begin types.TS,
	end types.TS,
) (
	deleted map[objectio.ObjectNameShort]struct{},
	inserted map[objectio.ObjectNameShort]struct{},
) {
	return p.getChangedObjsBetween(begin, end, false)
}

// VisitChangedDataObjects visits the same committed object projection as
// GetChangedObjsBetween followed by GetObject, without retaining a set whose
// size grows with the change history. Returning false stops the visit.
func (p *PartitionState) VisitChangedDataObjects(
	ctx context.Context, begin, end types.TS,
	visit func(objectio.ObjectEntry, bool) (bool, error),
) error {
	iter := p.dataObjectTSIndex.Iter()
	defer iter.Release()
	for ok := iter.Seek(ObjectIndexByTSEntry{Time: begin}); ok; ok = iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		event := iter.Item()
		if event.Time.GT(&end) {
			break
		}
		if !event.Time.GT(&begin) {
			continue
		}
		obj, ok := p.GetObject(event.ShortObjName)
		if !ok {
			continue
		}

		// Suppress only a create followed by a delete inside the window. The
		// time-index comparator does not distinguish create from delete at the
		// same time, so consult the actual counterpart rather than assuming it
		// exists from the object's lifecycle fields.
		if event.IsDelete && obj.CreateTime.GT(&begin) && obj.CreateTime.LT(&event.Time) {
			other, exists := p.dataObjectTSIndex.Get(ObjectIndexByTSEntry{
				Time: obj.CreateTime, ShortObjName: event.ShortObjName,
			})
			if exists && !other.IsDelete {
				continue
			}
		} else if !event.IsDelete && !obj.DeleteTime.IsEmpty() &&
			obj.DeleteTime.GT(&event.Time) && obj.DeleteTime.LE(&end) {
			other, exists := p.dataObjectTSIndex.Get(ObjectIndexByTSEntry{
				Time: obj.DeleteTime, ShortObjName: event.ShortObjName,
			})
			if exists && other.IsDelete {
				continue
			}
		}
		next, err := visit(obj, event.IsDelete)
		if err != nil {
			return err
		}
		if !next {
			return nil
		}
	}
	return ctx.Err()
}

// GetChangedObjsBetweenForTombstoneTransfer includes deleted intermediate
// objects: in-memory RowIDs can reference them after a statement rollback
// because an earlier transfer rewrites retained batches in place.
func (p *PartitionState) GetChangedObjsBetweenForTombstoneTransfer(
	begin, end types.TS,
) (deleted, inserted map[objectio.ObjectNameShort]struct{}) {
	return p.getChangedObjsBetween(begin, end, true)
}

func (p *PartitionState) getChangedObjsBetween(
	begin, end types.TS, includeIntermediateDeletes bool,
) (deleted, inserted map[objectio.ObjectNameShort]struct{}) {
	inserted = make(map[objectio.ObjectNameShort]struct{})
	deleted = make(map[objectio.ObjectNameShort]struct{})

	iter := p.dataObjectTSIndex.Iter()
	defer iter.Release()

	for ok := iter.Seek(ObjectIndexByTSEntry{
		Time: begin,
	}); ok; ok = iter.Next() {
		entry := iter.Item()

		if entry.Time.GT(&end) {
			break
		}
		if !entry.Time.GT(&begin) {
			continue
		}

		if entry.IsDelete {
			if _, created := inserted[entry.ShortObjName]; !created || includeIntermediateDeletes {
				deleted[entry.ShortObjName] = struct{}{}
			}
			delete(inserted, entry.ShortObjName)
		} else {
			inserted[entry.ShortObjName] = struct{}{}
		}

	}
	return
}

func (p *PartitionState) BlockPersisted(blockID *types.Blockid) bool {
	iter := p.dataObjectsNameIndex.Iter()
	defer iter.Release()

	pivot := objectio.ObjectEntry{}
	objectio.SetObjectStatsShortName(&pivot.ObjectStats, objectio.ShortName(blockID))
	if ok := iter.Seek(pivot); ok {
		e := iter.Item()
		if bytes.Equal(e.ObjectShortName()[:], objectio.ShortName(blockID)[:]) {
			return true
		}
	}
	return false
}

func (p *PartitionState) CollectObjectsBetween(
	start, end types.TS,
) (insertList, deletedList []objectio.ObjectStats) {

	iter := p.dataObjectTSIndex.Iter()
	defer iter.Release()

	if !iter.Seek(ObjectIndexByTSEntry{
		Time: start,
	}) {
		return
	}

	nameIdx := p.dataObjectsNameIndex

	for ok := true; ok; ok = iter.Next() {
		entry := iter.Item()

		if entry.Time.GT(&end) {
			break
		}
		// start is the transaction snapshot already observed by the caller;
		// only object transitions after it require RowID transfer.
		if !entry.Time.GT(&start) {
			continue
		}

		var ss objectio.ObjectStats
		objectio.SetObjectStatsShortName(&ss, &entry.ShortObjName)

		val, exist := nameIdx.Get(objectio.ObjectEntry{
			ObjectStats: ss,
		})

		if !exist {
			continue
		}

		if entry.IsDelete {
			// A source object visible at start and deleted in (start, end]
			// needs its transaction tombstones transferred.
			if val.CreateTime.LE(&start) {
				deletedList = append(deletedList, val.ObjectStats)
			}
		} else if val.DeleteTime.IsEmpty() || val.DeleteTime.GT(&end) {
			// Keep only replacement objects that survive through end. Objects
			// created and deleted wholly inside the interval are not visible to
			// the transaction and cannot be transfer sources or final targets.
			insertList = append(insertList, val.ObjectStats)
		}
	}

	return
}

func (p *PartitionState) GetObject(name objectio.ObjectNameShort) (objectio.ObjectEntry, bool) {
	iter := p.dataObjectsNameIndex.Iter()
	defer iter.Release()

	pivot := objectio.ObjectEntry{}
	objectio.SetObjectStatsShortName(&pivot.ObjectStats, &name)
	if ok := iter.Seek(pivot); ok {
		e := iter.Item()
		if bytes.Equal(e.ObjectShortName()[:], name[:]) {
			return iter.Item(), true
		}
	}
	return objectio.ObjectEntry{}, false
}

// GetVisibleDataObject finds one data object without walking the table's object
// list. Deleted objects remain available until the partition history is GC-ed.
func (p *PartitionState) GetVisibleDataObject(name objectio.ObjectNameShort, snapshot types.TS) (objectio.ObjectEntry, bool, error) {
	if err := p.checkObjectSnapshot(snapshot); err != nil {
		return objectio.ObjectEntry{}, false, err
	}
	obj, ok := p.GetObject(name)
	if !ok || !obj.Visible(snapshot) {
		return objectio.ObjectEntry{}, false, nil
	}
	return obj, true, nil
}

func (p *PartitionState) CollectTombstoneObjects(
	snapshot types.TS,
	appendTo func(stats *objectio.ObjectStats),
) (err error) {

	if p.ApproxTombstoneObjectsNum() == 0 {
		return
	}

	iter, err := p.NewObjectsIter(snapshot, true, true)
	if err != nil {
		return err
	}
	defer iter.Close()

	for iter.Next() {
		item := iter.Entry()
		appendTo(&item.ObjectStats)
	}

	return nil
}
