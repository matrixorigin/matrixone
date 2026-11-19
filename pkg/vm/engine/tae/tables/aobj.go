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

package tables

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/data"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/updates"
)

type aobject struct {
	*baseObject
	frozen     atomic.Bool
	freezelock sync.Mutex
	reserved   atomic.Uint32
}

func newAObject(
	meta *catalog.ObjectEntry,
	rt *dbutils.Runtime,
	isTombstone bool,
) *aobject {
	obj := &aobject{}
	obj.baseObject = newBaseObject(obj, meta, rt)
	dropped := meta.HasDropCommitted()
	if (meta.IsForcePNode() || dropped) && !isUnwrittenAppendable(meta) {
		// A recovered persisted object does not carry the complete in-memory
		// AppendNode history. Its max commit bound must remain unknown.
		obj.appendMVCC.MarkAppendHistoryIncomplete()
		meta.MarkAppendMaxPending()
		pnode := newPersistedNode(obj.baseObject)
		node := NewNode(pnode)
		node.Ref()
		obj.node.Store(node)
	} else {
		mnode := newMemoryNode(obj.baseObject, isTombstone)
		node := NewNode(mnode)
		node.Ref()
		obj.node.Store(node)
		// A live aobject has no safe prefix bound until it is sealed and all
		// of its AppendNodes are terminal.
		meta.MarkAppendMaxPending()
	}
	if dropped || meta.IsForcePNode() {
		// Replayed empty shells still have no file and must stay in memory,
		// but their committed drop must never allow another append.
		obj.FreezeAppend()
	}
	rows, _ := obj.Rows()
	obj.reserved.Store(uint32(rows))
	return obj
}

func (obj *aobject) FreezeAppend() {
	obj.frozen.Store(true)
}

// SealAppend permanently closes the object's AppendNode set. Unlike the
// legacy FreezeAppend flag, sealing also enables a stable max-commit
// timestamp once all already attached append transactions finish.
func (obj *aobject) SealAppend() {
	// AppendNode registration and sealing share the MVCC writer admission.
	// Publishing frozen and sealed under one lock keeps a reservation from
	// landing between the two transitions.
	obj.appendMVCC.LockForAppend()
	obj.frozen.Store(true)
	obj.appendMVCC.SealLocked()
	obj.appendMVCC.UnlockForAppend()
	obj.appendMVCC.NotifyFinalizedMax()
}

func (obj *aobject) GetAppendMaxCommitTS() (types.TS, bool) {
	return obj.appendMVCC.GetMaxCommitTS()
}

func (obj *aobject) IsAppendFrozen() bool {
	return obj.frozen.Load()
}

func (obj *aobject) IsAppendable() bool {
	if obj.IsAppendFrozen() {
		return false
	}
	node := obj.PinNode()
	defer node.Unref()
	if node.IsPersisted() {
		return false
	}
	// Capacity follows reservations, including rollback holes. Materialized
	// vector length can lag a reservation and is protected by the MVCC lock.
	return obj.reserved.Load() < obj.meta.Load().GetSchema().Extra.BlockMaxRows
}

func (obj *aobject) PrepareCompactInfo() (result bool, reason string) {
	if n := obj.RefCount(); n > 0 {
		reason = fmt.Sprintf("entering refcount %d", n)
		return
	}
	obj.SealAppend()
	if !obj.meta.Load().PrepareCompact() || !obj.appendMVCC.PrepareCompact() {
		if !obj.meta.Load().PrepareCompact() {
			reason = "meta preparecomp false"
		} else {
			reason = "mvcc preparecomp false"
		}
		return
	}

	if n := obj.RefCount(); n != 0 {
		reason = fmt.Sprintf("ending refcount %d", n)
		return
	}
	return obj.RefCount() == 0, reason
}

func (obj *aobject) PrepareCompact() bool {
	if obj.RefCount() > 0 {
		if obj.meta.Load().CheckPrintPrepareCompactLocked(1 * time.Second) {
			if !obj.meta.Load().HasPrintedPrepareComapct.Load() {
				logutil.Infof("object ref count is %d", obj.RefCount())
			}
			obj.meta.Load().PrintPrepareCompactDebugLog()
		}
		return false
	}
	// see more notes in flushtabletail.go
	obj.SealAppend()

	droppedCommitted := obj.meta.Load().HasDropCommitted()

	checkDuration := 10 * time.Minute
	if obj.GetRuntime().Options.CheckpointCfg.FlushInterval < 50*time.Millisecond {
		checkDuration = 8 * time.Second
	}
	if droppedCommitted {
		if !obj.meta.Load().PrepareCompactLocked() {
			return false
		}
	} else {
		if !obj.meta.Load().PrepareCompactLocked() {
			return false
		}
		if !obj.appendMVCC.PrepareCompact() /* all appends are committed */ {
			return false
		}
	}
	prepareCompact := obj.RefCount() == 0
	if !prepareCompact && obj.meta.Load().CheckPrintPrepareCompactLocked(checkDuration) {
		logutil.Infof("obj %v, data ref count is %d", obj.meta.Load().ID().String(), obj.RefCount())
	}
	return prepareCompact
}

func (obj *aobject) Pin() *common.PinnedItem[*aobject] {
	obj.Ref()
	return &common.PinnedItem[*aobject]{
		Val: obj,
	}
}

// check if all rows are committed before the specified ts
// here we assume that the ts is greater equal than the block's
// create ts and less than the block's delete ts
// it is a coarse-grained check
func (obj *aobject) CoarseCheckAllRowsCommittedBefore(ts types.TS) bool {
	maxCommit, finalized := obj.GetAppendMaxCommitTS()
	return finalized && maxCommit.LT(&ts)
}

func (obj *aobject) GetDuplicatedRows(
	ctx context.Context,
	txn txnif.TxnReader,
	keys containers.Vector,
	keysZM index.ZM,
	from, to types.TS,
	rowIDs containers.Vector,
	mp *mpool.MPool,
) (err error) {
	defer func() {
		if moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry) {
			logutil.Debugf("BatchDedup obj-%s: %v", obj.meta.Load().ID().String(), err)
		}
	}()
	node := obj.PinNode()
	defer node.Unref()
	if !node.IsPersisted() {
		// The index finds matching rows first. Their AppendNodes are then checked
		// under the object MVCC read lock, without scanning every append in the
		// object to construct a prepare-time row selection.
		// The public dedup window is [from, to]. Use the historical (lower, to]
		// bound so the lower endpoint remains inclusive.
		lower := from
		if !lower.IsEmpty() {
			lower = lower.Prev()
		}
		return node.GetDuplicatedRows(
			ctx,
			txn,
			lower, to,
			keys,
			keysZM,
			rowIDs,
			mp,
		)
	} else {
		return obj.persistedGetDuplicatedRows(
			ctx,
			txn,
			from, to,
			keys,
			keysZM,
			rowIDs,
			true,
			mp,
		)
	}
}

func (obj *aobject) ApplyDebugBatch(bat *batch.BatchWithDeletes, txn txnif.AsyncTxn) (ans []txnif.TxnEntry, err error) {
	node := obj.PinNode()
	defer node.Unref()
	if node.IsPersisted() {
		return
	}
	mnode := node.MustMNode()

	commitTSVec := bat.Vecs[len(bat.Vecs)-1]
	commitTSs := vector.MustFixedColNoTypeCheck[types.TS](commitTSVec)
	prevTS := commitTSs[0]
	anodeStart := 0
	ans = make([]txnif.TxnEntry, 0)
	for i, ts := range commitTSs {
		if !ts.EQ(&prevTS) {
			an, create := obj.appendMVCC.AddAppendNodeLocked(txn, uint32(anodeStart), uint32(i))
			if create {
				ans = append(ans, an)
			}
			anodeStart = i
			prevTS = ts
		}
	}
	an, create := obj.appendMVCC.AddAppendNodeLocked(txn, uint32(anodeStart), uint32(bat.Length()))
	if create {
		ans = append(ans, an)
	}
	// without the commit timestamps
	data := batch.NewBatchWithDeletes(0)
	data.Vecs = bat.Vecs[:len(bat.Vecs)-1]
	_, err = mnode.ApplyAppendLocked(data, nil)
	return
}
func (obj *aobject) Contains(
	ctx context.Context,
	txn txnif.TxnReader,
	keys containers.Vector,
	keysZM index.ZM,
	mp *mpool.MPool,
) (err error) {
	defer func() {
		if moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry) {
			logutil.Debugf("BatchDedup obj-%s: %v", obj.meta.Load().ID().String(), err)
		}
	}()
	node := obj.PinNode()
	defer node.Unref()
	if !node.IsPersisted() {
		return node.Contains(
			ctx,
			keys,
			keysZM,
			txn,
			mp,
		)
	} else {
		return obj.persistedContains(
			ctx,
			txn,
			keys,
			keysZM,
			true,
			mp,
		)
	}
}

func (obj *aobject) OnReplayAppend(node txnif.AppendNode) (err error) {
	obj.Lock()
	defer obj.Unlock()
	an := node.(*updates.AppendNode)
	obj.appendMVCC.OnReplayAppendNode(an)
	if max := an.GetMaxRow(); max > obj.reserved.Load() {
		obj.reserved.Store(max)
	}
	return
}

func (obj *aobject) OnReplayAppendPayload(bat *batch.BatchWithDeletes, attrs []string, offset uint32, writeSchema any) (err error) {
	source, ok := writeSchema.(*catalog.Schema)
	if !ok || source == nil {
		return moerr.NewInternalErrorNoCtx("WAL append requires a source schema")
	}
	// MakeAppender returns a lightweight view and does not acquire an object
	// reference.  Replay owns the appender only for this call, so acquire the
	// matching reference before Close releases it.
	obj.Ref()
	appender, err := obj.MakeAppender()
	if err != nil {
		obj.Unref()
		return
	}
	defer appender.Close()
	ordered, err := schemaOrder(bat, attrs, source)
	if err != nil {
		return err
	}
	normalizeLegacyCatalogWALTypes(obj.meta.Load().GetTable().ID, ordered, source)
	err = appender.ApplyAppendAt(ordered, offset, source)
	if err == nil {
		obj.meta.Load().GetTable().AddRows(uint64(bat.Length()))
	}
	return
}

// The 4.2 catalog used charset zero for its built-in text columns. The
// current bootstrap schema declares an explicit UTF8 identity for these
// columns, but their WAL carries the same bytes and physical vector layout.
// Keep user-column collations and all other type metadata strict.
func normalizeLegacyCatalogWALTypes(tableID uint64, bat *batch.BatchWithDeletes, schema *catalog.Schema) {
	if !pkgcatalog.IsSystemTable(tableID) || len(schema.ColDefs) != len(bat.Vecs) {
		return
	}
	for i, col := range schema.ColDefs {
		if bat.Vecs[i] == nil {
			continue
		}
		expected := col.Type
		if expected.Charset != types.CharsetUTF8 {
			continue
		}
		actual := bat.Vecs[i].GetType()
		if actual.Charset != types.CharsetLegacy {
			continue
		}
		normalized := *actual
		normalized.Charset = types.CharsetUTF8
		if expected.Eq(normalized) {
			*actual = normalized
		}
	}
}

func (obj *aobject) MakeAppender() (appender data.ObjectAppender, err error) {
	if obj == nil {
		err = moerr.GetOkExpectedEOB()
		return
	}
	appender = newAppender(obj)
	return
}

func (obj *aobject) Init() (err error) { return }

func (obj *aobject) EstimateMemSize() int {
	node := obj.PinNode()
	defer node.Unref()
	obj.RLock()
	defer obj.RUnlock()
	size := obj.appendMVCC.EstimateMemSizeLocked()
	if !node.IsPersisted() {
		size += node.MustMNode().EstimateMemSizeLocked()
	}
	return size
}

func (obj *aobject) GetRowsOnReplay() uint64 {
	if obj.meta.Load().HasDropCommitted() {
		return uint64(obj.meta.Load().
			ObjectStats.Rows())
	}
	return uint64(obj.appendMVCC.GetTotalRow())
}
