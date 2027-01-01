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

package updates

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
)

func init() {
	txnNodeSize := int(unsafe.Sizeof(txnbase.TxnMVCCNode{}))
	catalog.AppendNodeApproxSize = int(unsafe.Sizeof(AppendNode{})) + txnNodeSize
}

func mockTxn() *txnbase.Txn {
	txn := new(txnbase.Txn)
	txn.TxnCtx = txnbase.NewTxnCtx(txnbase.NewTxnID(), types.NextGlobalTsForTest(), types.TS{})
	return txn
}

func MockTxnWithStartTS(ts types.TS) *txnbase.Txn {
	txn := mockTxn()
	txn.StartTS = ts
	return txn
}

type AppendMVCCHandle struct {
	*sync.RWMutex
	writerGate priorityWriterGate
	// meta is the latest version. An older one can still have its transaction.
	meta atomic.Pointer[catalog.ObjectEntry]
	// sealed is protected by RWMutex. Once set, the handle must never accept
	// another AppendNode. finalizedCommit is published only after every node
	// present at sealing has reached commit or rollback.
	sealed                bool
	appendHistoryComplete bool
	finalizedCommit       atomic.Pointer[appendFinalizedCommit]
	// rows preserves physical order. rangeIndex separately indexes completed
	// history because concurrent Freeze need not follow prepare timestamp order.
	rows              []*AppendNode
	rangeIndex        appendRangeIndex
	appendListener    func(txnif.AppendNode) error
	appendMaxListener func(types.TS)
	// appendMaxStateListener is called after a seal/terminal transition. The
	// argument is true only when the exact max commit TS is published.
	appendMaxStateListener func(finalized bool)
}

type appendFinalizedCommit struct {
	max types.TS
}

func NewAppendMVCCHandle(meta *catalog.ObjectEntry) *AppendMVCCHandle {
	node := &AppendMVCCHandle{
		RWMutex:               &sync.RWMutex{},
		appendHistoryComplete: true,
		rows:                  make([]*AppendNode, 0),
	}
	node.meta.Store(meta)
	node.writerGate.init()
	return node
}

// LockForCommit gives transaction-finalization writers priority over append
// work waiting for the same object's MVCC lock. The gate must always be
// acquired before the MVCC lock and released after it.
func (n *AppendMVCCHandle) LockForCommit() {
	n.writerGate.acquireCommit()
	n.Lock()
}

func (n *AppendMVCCHandle) UnlockForCommit() {
	n.Unlock()
	n.writerGate.release()
}

// LockForAppend admits Freeze/appender writers only when no commit writer is
// active or waiting. It is intentionally object-scoped so unrelated objects
// remain concurrent.
func (n *AppendMVCCHandle) LockForAppend() {
	n.writerGate.acquireAppend()
	n.Lock()
}

func (n *AppendMVCCHandle) UnlockForAppend() {
	n.Unlock()
	n.writerGate.release()
}

// ==========================================================
// *************** All appends related APIs *****************
// ==========================================================

// NOTE: after this call all appends related APIs should not be called
// ReleaseAppends release all append nodes.
// it is only called when the appendable block is persisted and the
// memory node is released
func (n *AppendMVCCHandle) ReleaseAppends() {
	n.Lock()
	defer n.Unlock()
	if n.finalizedCommit.Load() == nil {
		n.appendHistoryComplete = false
	}
	n.rangeIndex.clear()
	n.rows = nil
}

// MarkAppendHistoryIncomplete disables max-commit publication for an object
// reconstructed without its complete AppendNode history. This is expected
// after restart because the optimization state is deliberately not persisted.
func (n *AppendMVCCHandle) MarkAppendHistoryIncomplete() {
	n.LockForAppend()
	defer n.UnlockForAppend()
	n.appendHistoryComplete = false
}

// SealLocked permanently closes the AppendNode set and tries to publish its
// maximum committed timestamp. It must be called while holding the handle's
// write lock. Publication is deferred while any transaction is still active.
func (n *AppendMVCCHandle) SealLocked() {
	n.MarkSealedLocked()
	n.tryFinalizeCommitLocked()
}

// MarkSealedLocked closes the set without scanning AppendNodes. The final
// reservation's transaction is still active, so its commit or rollback will
// perform the first possible max-commit publication outside freezelock.
func (n *AppendMVCCHandle) MarkSealedLocked() {
	n.sealed = true
}

// Seal permanently closes the AppendNode set. It never waits for an append
// transaction; the last ApplyCommit or ApplyRollback completes publication.
func (n *AppendMVCCHandle) Seal() {
	n.LockForAppend()
	n.SealLocked()
	n.UnlockForAppend()
	n.NotifyFinalizedMax()
}

func (n *AppendMVCCHandle) NotifyFinalizedMax() {
	stateListener := n.appendMaxStateListener
	if stateListener != nil {
		n.RLock()
		sealed := n.sealed
		finalized := n.finalizedCommit.Load() != nil
		n.RUnlock()
		if sealed {
			stateListener(finalized)
		}
	}
	listener := n.appendMaxListener
	if listener == nil {
		return
	}
	if max, ok := n.GetMaxCommitTS(); ok {
		listener(max)
	}
}

func (n *AppendMVCCHandle) tryFinalizeCommitLocked() {
	if !n.sealed || !n.appendHistoryComplete || n.finalizedCommit.Load() != nil || n.rows == nil {
		return
	}
	maxCommit := types.TS{}
	for _, node := range n.rows {
		if !node.IsCommitted() {
			return
		}
		commitTS := node.GetCommitTS()
		if !node.IsAborted() && commitTS.GT(&maxCommit) {
			maxCommit = commitTS
		}
	}
	n.finalizedCommit.Store(&appendFinalizedCommit{max: maxCommit})
}

// GetMaxCommitTS returns a stable maximum only after the AppendNode set is
// sealed and all of its transactions have reached a terminal state. Aborted
// nodes do not contribute to the maximum.
func (n *AppendMVCCHandle) GetMaxCommitTS() (types.TS, bool) {
	state := n.finalizedCommit.Load()
	if state == nil {
		return types.TS{}, false
	}
	return state.max, true
}

func (n *AppendMVCCHandle) insertRowLocked(node *AppendNode) {
	off, _ := slices.BinarySearchFunc(n.rows, node, func(a, b *AppendNode) int {
		if a.startRow < b.startRow {
			return -1
		}
		if a.startRow > b.startRow {
			return 1
		}
		return 0
	})
	n.rows = slices.Insert(n.rows, off, node)
	n.rangeIndex.add(node)
}

// only for internal usage
// given a row, it returns the append node which contains the row
func (n *AppendMVCCHandle) GetAppendNodeByRowLocked(row uint32) (an *AppendNode) {
	off, _ := slices.BinarySearchFunc(n.rows, row, func(node *AppendNode, row uint32) int {
		if node.maxRow <= row {
			return -1
		}
		if node.startRow > row {
			return 1
		}
		return 0
	})
	if off < len(n.rows) && n.rows[off].startRow <= row && row < n.rows[off].maxRow {
		return n.rows[off]
	}
	return nil
}

func (n *AppendMVCCHandle) GetRowSelectionByTSLocked(ts types.TS) RowSelection {
	selection := n.GetRowSelectionInRangeLocked(types.TS{}, ts)
	selection.MakePrefix()
	return selection
}

func (n *AppendMVCCHandle) GetRowSelectionInRangeLocked(start, end types.TS) (selection RowSelection) {
	for _, node := range n.rows {
		if in, _ := node.PreparedIn(start, end); in {
			selection.AddRange(node.startRow, node.maxRow)
		}
	}
	return
}

func (n *AppendMVCCHandle) GetRowSelectionAfter(start, end types.TS) (selection RowSelection) {
	n.RLock()
	defer n.RUnlock()
	return n.GetRowSelectionAfterLocked(start, end)
}

// GetRowSelectionAfterLocked selects prepared nodes in (start, end]. The
// caller must hold the object's MVCC read lock; PrepareCommit and row-range
// extensions mutate these nodes under its write lock.
func (n *AppendMVCCHandle) GetRowSelectionAfterLocked(start, end types.TS) (selection RowSelection) {
	if end.LE(&start) {
		return
	}
	for _, node := range n.rows {
		if node.Prepare.GT(&start) && node.Prepare.LE(&end) {
			selection.AddRange(node.startRow, node.maxRow)
		}
	}
	return
}

// CollectAppendLocked collects [start, end] in physical row order. The caller
// holds the MVCC read lock, which is temporarily released for transaction waits.
func (n *AppendMVCCHandle) CollectAppendLocked(
	start, end types.TS, mp *mpool.MPool,
) (selection RowSelection, commitTSVec, abortVec *vector.Vector, err error) {
	return n.collectAppendLocked(start, end, false, mp)
}

// CollectAppendSnapshotLocked keeps the old object's physical offsets. Slots
// without a selected append node must stay invisible in the persisted prefix.
func (n *AppendMVCCHandle) CollectAppendSnapshotLocked(
	end types.TS, mp *mpool.MPool,
) (selection RowSelection, commitTSVec, abortVec *vector.Vector, err error) {
	return n.collectAppendLocked(types.TS{}, end, true, mp)
}

func (n *AppendMVCCHandle) collectAppendLocked(
	start, end types.TS, preserveOffsets bool, mp *mpool.MPool,
) (selection RowSelection, commitTSVec, abortVec *vector.Vector, err error) {
	if end.LT(&start) {
		return
	}
	// Tiny histories are cheaper to scan once than to enumerate and sort an
	// index. They also need no derived index allocation on their first read.
	useIndex := false
	if len(n.rows) > 128 {
		useIndex = n.refreshAppendRangeIndexLocked()
	}
	var txns []txnif.TxnReader
	checkTxn := func(node *AppendNode) {
		txn := node.GetTxn()
		if txn == nil {
			return
		}
		// A txn gets its prepare timestamp before AppendNode.PrepareCommit
		// copies it into the node. Use the txn timestamp here so a range scan
		// cannot miss that preparing window without waiting for it to close.
		prepare := txn.GetPrepareTS()
		if prepare.GE(&start) && prepare.LE(&end) {
			txns = append(txns, txn)
		}
	}
	if !useIndex {
		for _, node := range n.rows {
			if node.GetTxn() != nil {
				checkTxn(node)
			}
		}
	} else {
		for node := range n.rangeIndex.pending {
			checkTxn(node)
		}
	}
	if len(txns) != 0 {
		n.RUnlock()
		for _, txn := range txns {
			txn.GetTxnState(true)
		}
		n.RLock()
		if useIndex {
			useIndex = n.refreshAppendRangeIndexLocked()
		}
	}
	var first *AppendNode
	var rest []*AppendNode
	dense := !useIndex
	if !dense {
		first, rest, dense = n.rangeIndex.selectNodes(start, end, max(16, len(n.rows)/8))
	}
	// appendRows appends n rows of (ts, aborted).
	appendRows := func(ts types.TS, aborted bool, n int) error {
		if n <= 0 {
			return nil
		}
		if err := vector.AppendMultiFixed(commitTSVec, ts, false, n, commitTSVec.MPool()); err != nil {
			return err
		}
		return vector.AppendMultiFixed(abortVec, aborted, false, n, abortVec.MPool())
	}
	emit := func(node *AppendNode) {
		if err != nil || node.startRow >= node.maxRow {
			return
		}
		if commitTSVec == nil {
			commitTSVec = vector.NewVec(types.T_TS.ToType(), mp)
			abortVec = vector.NewVec(types.T_bool.ToType(), mp)
		}
		if preserveOffsets && selection.MaxRow < node.startRow {
			if err = appendRows(txnif.UncommitTS, true, int(node.startRow-selection.MaxRow)); err != nil {
				return
			}
		}
		selection.AddRange(node.startRow, node.maxRow)
		err = appendRows(node.GetCommitTS(), node.IsAborted(), int(node.maxRow-node.startRow))
	}
	if dense {
		// Sorting most of the history is more expensive than one row-order pass.
		for _, node := range n.rows {
			if in, _ := node.PreparedIn(start, end); in {
				emit(node)
			}
		}
	} else if len(rest) == 0 {
		if first != nil {
			emit(first)
		}
	} else {
		nodes := append(rest, first)
		slices.SortFunc(nodes, func(a, b *AppendNode) int {
			if a.startRow < b.startRow {
				return -1
			}
			if a.startRow > b.startRow {
				return 1
			}
			return 0
		})
		for _, node := range nodes {
			emit(node)
		}
	}
	if err != nil {
		selection.Release()
		selection = RowSelection{}
		vector.ReleaseVector(commitTSVec)
		vector.ReleaseVector(abortVec)
		commitTSVec, abortVec = nil, nil
	}
	return
}

func (n *AppendMVCCHandle) FillInCommitTSVecLocked(commitTSVec *vector.Vector, maxrow uint32, mp *mpool.MPool) error {
	appendTS := func(ts types.TS, from, to uint32) error {
		if from >= to {
			return nil
		}
		return vector.AppendMultiFixed(commitTSVec, ts, false, int(to-from), commitTSVec.MPool())
	}
	var cursor uint32
	for _, node := range n.rows {
		if node.startRow >= maxrow {
			break
		}
		// Freeze may have installed payload rows for a transaction that later
		// fails queue dedup before an AppendNode owns that physical range. Keep
		// the commit-TS vector aligned with physical row offsets; scan selection
		// holes delete these placeholder rows before they become visible.
		if err := appendTS(txnif.UncommitTS, cursor, node.startRow); err != nil {
			return err
		}
		cursor = max(cursor, node.startRow)
		end := min(node.maxRow, maxrow)
		if err := appendTS(node.GetCommitTS(), cursor, end); err != nil {
			return err
		}
		cursor = max(cursor, end)
	}
	return appendTS(txnif.UncommitTS, cursor, maxrow)
}

// it is used to get the visible max row for a txn
// maxrow: is the max row that the txn can see
// visible: is true if the txn can see any row
// holes: is the bitmap of the holes that the txn cannot see
// holes exists only if any append node was rollbacked
// WaitCommittingLocked waits until txn can see all rows of its snapshot. The
// caller holds the read lock, which is released during the wait.
func (n *AppendMVCCHandle) WaitCommittingLocked(txn txnif.TxnReader) {
	if n.finalizedCommit.Load() != nil {
		return // The object is full, and all its transactions have ended.
	}
	var txnToWait []txnif.TxnReader
	for _, an := range n.rows {
		if !an.IsSameTxn(txn) {
			if needWait, waitTxn := an.NeedWaitCommitting(txn.GetStartTS()); needWait {
				txnToWait = append(txnToWait, waitTxn)
			}
		}
	}
	if len(txnToWait) != 0 {
		n.RUnlock()
		for _, waitTxn := range txnToWait {
			waitTxn.GetTxnState(true)
		}
		n.RLock()
	}
}

func (n *AppendMVCCHandle) GetVisibleRowLocked(
	ctx context.Context,
	txn txnif.TxnReader,
) (selection RowSelection, visible bool, err error) {
	n.WaitCommittingLocked(txn)
	for _, an := range n.rows {
		if an.IsVisible(txn) {
			visible = true
			selection.AddRange(an.startRow, an.maxRow)
		}
	}
	selection.MakePrefix()
	return
}

// it collects all append nodes that are prepared before the given ts
// foreachFn is called for each append node that is prepared before the given ts
func (n *AppendMVCCHandle) CollectUncommittedANodesPreparedBeforeLocked(
	ts types.TS,
	foreachFn func(*AppendNode),
) (anyWaitable bool) {
	if len(n.rows) == 0 {
		return
	}
	for i := len(n.rows) - 1; i >= 0; i-- {
		an := n.rows[i]
		needWait, txn := an.NeedWaitCommitting(ts)
		if txn == nil {
			continue
		}
		if needWait {
			foreachFn(an)
			anyWaitable = true
		}
	}
	return
}

func (n *AppendMVCCHandle) OnReplayAppendNode(an *AppendNode) {
	if n.sealed {
		panic("cannot replay append node into sealed append MVCC")
	}
	an.mvcc = n
	n.insertRowLocked(an)
}

// AddAppendNodeLocked add a new appendnode to the list.
func (n *AppendMVCCHandle) AddAppendNodeLocked(
	txn txnif.AsyncTxn,
	startRow uint32,
	maxRow uint32,
) (an *AppendNode, created bool) {
	if n.sealed {
		panic("cannot add append node to sealed append MVCC")
	}
	var last *AppendNode
	if len(n.rows) != 0 {
		last = n.rows[len(n.rows)-1]
	}
	if last == nil || !last.IsSameTxn(txn) || last.maxRow != startRow {
		// if the appends is empty or the last appendnode is not of the same txn,
		// create a new appendnode and append it to the list.
		an = NewAppendNode(txn, startRow, maxRow, n.meta.Load().IsTombstone, n)
		n.insertRowLocked(an)
		created = true
	} else {
		// if the last appendnode is of the same txn, update the maxrow of the last appendnode.
		an = last
		created = false
		an.SetMaxRow(maxRow)
	}
	return
}

// Reschedule until all appendnode is committed.
// Pending appendnode is not visible for compaction txn.
func (n *AppendMVCCHandle) PrepareCompactLocked() bool {
	return n.allAppendsCommittedLocked()
}
func (n *AppendMVCCHandle) PrepareCompact() bool {
	n.RLock()
	defer n.RUnlock()
	return n.allAppendsCommittedLocked()
}

func (n *AppendMVCCHandle) GetLatestAppendPrepareTSLocked() types.TS {
	// Flush retry is cold relative to PrepareCommit. Scan the physical-row
	// index instead of maintaining a second PrepareTS-ordered index.
	latest := types.TS{}
	for _, node := range n.rows {
		if node.Prepare.GT(&latest) {
			latest = node.Prepare
		}
	}
	return latest
}
func (n *AppendMVCCHandle) GetMeta() *catalog.ObjectEntry {
	return n.meta.Load()
}

// SetMeta is called with each new version of the entry.
func (n *AppendMVCCHandle) SetMeta(meta *catalog.ObjectEntry) {
	n.meta.Store(meta)
}

// check if all appendnodes are committed.
func (n *AppendMVCCHandle) allAppendsCommittedLocked() bool {
	if n.rows == nil {
		meta := n.GetMeta()
		logutil.Warnf("[MetadataCheck] append rows are nil, obj %v, has dropped %v, deleted at %v",
			meta.ID().String(),
			meta.HasDropCommitted(),
			meta.GetDeleteAt().ToString())
		return false
	}
	if len(n.rows) == 0 {
		return true
	}
	for _, node := range n.rows {
		if !node.IsCommitted() {
			return false
		}
	}
	return true
}

// DeleteAppendNodeLocked deletes the appendnode from the append list.
// it is called when txn of the appendnode is aborted.
func (n *AppendMVCCHandle) DeleteAppendNodeLocked(node *AppendNode) {
	for i, candidate := range n.rows {
		if candidate == node {
			n.rangeIndex.remove(node)
			n.rows = slices.Delete(n.rows, i, i+1)
			return
		}
	}
}

func (n *AppendMVCCHandle) SetAppendListener(l func(txnif.AppendNode) error) {
	n.appendListener = l
}

func (n *AppendMVCCHandle) SetAppendMaxListener(l func(types.TS)) {
	n.appendMaxListener = l
}

func (n *AppendMVCCHandle) SetAppendMaxStateListener(l func(finalized bool)) {
	n.appendMaxStateListener = l
}

func (n *AppendMVCCHandle) GetAppendListener() func(txnif.AppendNode) error {
	return n.appendListener
}

// AllAppendsCommittedBefore returns true if all appendnode is committed before ts.
func (n *AppendMVCCHandle) AllAppendsCommittedBeforeLocked(ts types.TS) bool {
	// get the latest appendnode
	for _, anode := range n.rows {
		commitTS := anode.GetCommitTS()
		if !anode.IsCommitted() || !commitTS.LT(&ts) {
			return false
		}
	}
	return len(n.rows) != 0
}

func (n *AppendMVCCHandle) StringLocked() string {
	if n.rows == nil {
		return "nil"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "[%d]", len(n.rows))
	for i := len(n.rows) - 1; i >= 0; i-- {
		fmt.Fprintf(&b, " -> \n%s", n.rows[i].String())
	}
	return b.String()
}

func (n *AppendMVCCHandle) EstimateMemSizeLocked() int {
	asize := 0
	if n.rows != nil {
		asize += len(n.rows) * catalog.AppendNodeApproxSize
	}
	asize += n.rangeIndex.estimateMemSize()
	return asize
}

// GetTotalRow is only for replay
func (n *AppendMVCCHandle) GetTotalRow() uint32 {
	if len(n.rows) == 0 {
		return 0
	}
	return n.rows[len(n.rows)-1].maxRow
}

func (n *AppendMVCCHandle) GetID() *model.ID {
	return n.meta.Load().AsCommonID()
}
