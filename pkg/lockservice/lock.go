// Copyright 2022 Matrix Origin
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

package lockservice

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
)

var (
	waitQueuePool = sync.Pool{New: func() any {
		return newWaiterQueue()
	}}
	holdersPool = sync.Pool{New: func() any {
		return newHolders()
	}}
)

const (
	flagLockRow byte = 1 << iota
	flagLockRangeStart
	flagLockRangeEnd
	flagLockExclusiveMode
	flagLockSharedMode
	flagLockTableDefChanged
)

func newRangeLock(
	logger *log.MOLogger,
	c *lockContext,
) (Lock, Lock) {
	l := newLock(logger, c)
	return l.toRangeStartLock(), l.toRangeEndLock()
}

func newRowLock(
	logger *log.MOLogger,
	c *lockContext,
) Lock {
	l := newLock(logger, c)
	return l.toRowLock()
}

func newLock(
	logger *log.MOLogger,
	c *lockContext,
) Lock {
	l := Lock{
		createAt: time.Now(),
		holders:  holdersPool.Get().(*holders),
		waiters:  waitQueuePool.Get().(waiterQueue),
	}
	l.waiters.init(logger)
	l.holders.add(c.waitTxn)
	if c.opts.Mode == pb.LockMode_Exclusive {
		l.value |= flagLockExclusiveMode
	} else {
		l.value |= flagLockSharedMode
	}
	if c.opts.TableDefChanged {
		l.value |= flagLockTableDefChanged
	}
	logHolderAdded(logger, c, l)
	return l
}

func (l Lock) addWaiter(
	logger *log.MOLogger,
	w *waiter,
) {
	l.waiters.put(w)
	logWaitersAdded(logger, l.holders, w)
}

func (l Lock) addHolder(
	logger *log.MOLogger,
	c *lockContext,
) {
	l.holders.add(c.waitTxn)
	l.waiters.removeByTxnID(c.waitTxn.TxnID)
	logHolderAdded(logger, c, l)
	if c.opts.ExactRows && l.isLockRow() && c.opts.Mode == pb.LockMode_Shared {
		l.notifyNextSharedWaiter()
	}
}

// setMode updates the lock's mode to match the requested mode. Returns the
// updated Lock and whether the mode actually changed. Because Lock is a value
// type, the caller must write the returned Lock back to the store when changed.
//
// This must be called when a waiter is promoted to holder, because addHolder
// operates on a value copy and cannot update the mode in the store. Without
// this, the stored mode becomes stale:
//   - Shared lock with Exclusive holder → new Shared requests incorrectly allowed
//   - Exclusive lock with Shared holder → new Shared requests incorrectly blocked
func (l Lock) setMode(mode pb.LockMode) (Lock, bool) {
	if mode == pb.LockMode_Exclusive && l.isShared() {
		l.value &^= flagLockSharedMode
		l.value |= flagLockExclusiveMode
		return l, true
	}
	if mode == pb.LockMode_Shared && !l.isShared() {
		l.value &^= flagLockExclusiveMode
		l.value |= flagLockSharedMode
		return l, true
	}
	return l, false
}

func (l Lock) isEmpty() bool {
	return l.holders.size() == 0 &&
		(l.waiters == nil || l.waiters.size() == 0)
}

func (l Lock) tryHold(
	logger *log.MOLogger,
	c *lockContext,
	beforeAddHolder func() error,
) (bool, bool, error) {
	if l.isEmpty() {
		return false, false, errEmptyLock
	}

	if l.holders.contains(c.txn.txnID) {
		if c.opts.ExactRows && l.isShared() && c.opts.Mode == pb.LockMode_Exclusive {
			if l.holders.size() == 1 {
				if c.w != nil {
					l.waiters.removeByTxnID(c.txn.txnID)
				}
				return true, false, nil
			}
			if !l.isLockRow() || c.opts.Policy == pb.WaitPolicy_FastFail {
				return false, false, moerr.NewLockConflict(c.ctx)
			}
			// A point owner can wait for the other readers without giving up
			// its existing lock. Two holders attempting this would deadlock.
			if pending := l.waitingPromotion(); pending != nil && !pending.isTxn(c.txn.txnID) {
				c.txn.deadlockFound = true
				return false, false, ErrDeadLockDetected
			}
			return false, false, nil
		}
		return true, false, nil
	}

	// A point requester must not inherit another transaction's covering range.
	// The final range holder wakes all waiters and removes both endpoints, so
	// retrying the seek after notification can acquire the actual point.
	if c.opts.ExactRows && !l.isLockRow() {
		return false, false, nil
	}
	if l.canHold(c) {
		// The caller holds both the transaction mutex and the local lock-table
		// mutex. Record the lock in the transaction before making the waiter a
		// visible holder, so a bookkeeping failure leaves the lock state
		// unchanged and the waiter can still be detached from the queue.
		if err := beforeAddHolder(); err != nil {
			return false, false, err
		}
		l.addHolder(logger, c)
		return true, true, nil
	}

	return false, false, nil
}

func (l Lock) canHold(c *lockContext) bool {
	if c.closed {
		panic("BUG: closed context should not call canHold")
	}
	if l.holders.size() == 0 && l.waiters.first().isTxn(c.txn.txnID) {
		return true
	}
	if !l.isLockModeAllowed(c) {
		return false
	}
	// Readers at the front can share the row. New exact readers must
	// wait behind an earlier publisher.
	return !c.opts.ExactRows || !l.isLockRow() || !l.waiters.hasExclusiveWaiterBefore(c.w)
}

func (l Lock) waitingPromotion() *waiter {
	var pending *waiter
	l.waiters.iter(func(w *waiter) bool {
		if w.lockWaitMode == pb.LockMode_Exclusive && w.getStatus() != completed && l.holders.contains(w.txn.TxnID) {
			pending = w
			return false
		}
		return true
	})
	return pending
}

func (l Lock) notifyNextSharedWaiter() {
	if first := l.waiters.first(); first != nil && first.lockWaitMode == pb.LockMode_Shared {
		l.waiters.notifyWaiter(first, l.isLockTableDefChanged())
	}
}

func (l Lock) isLockModeAllowed(c *lockContext) bool {
	if l.isShared() {
		return c.opts.Mode == pb.LockMode_Shared
	}
	return false
}

func (l Lock) close(notify notifyValue) {
	l.waiters.close(notify)
	l.release()
}

func (l Lock) release() {
	l.holders.clear()
	l.waiters.reset()
	waitQueuePool.Put(l.waiters)
	holdersPool.Put(l.holders)
}

func (l Lock) removeWaiter(w *waiter, logger *log.MOLogger) (bool, bool) {
	removed, wasFirst := l.waiters.remove(w)
	if !removed {
		return false, l.isEmpty()
	}
	if wasFirst {
		if l.holders.size() == 0 {
			l.waiters.notify(notifyValue{defChanged: l.isLockTableDefChanged()})
		} else if l.isLockRow() && l.isShared() {
			l.notifyNextSharedWaiter()
		}
	}
	return true, l.isEmpty()
}

func (l Lock) closeTxn(
	txn *activeTxn,
	notify notifyValue) (lockCanRemoved bool) {
	l.holders.remove(txn.txnID)

	// A remaining shared holder will notify waiters later. Preserve this
	// transaction's commit timestamp even if nobody is waiting yet.
	if l.holders.size() > 0 {
		l.waiters.resetCommittedAt(notify.ts)
		if l.isLockRow() && l.isShared() && l.holders.size() == 1 {
			// A waiting promoter is the last shared holder. An earlier
			// publisher cannot go first while that holder is still active.
			if pending := l.waitingPromotion(); pending != nil {
				l.waiters.notifyWaiter(pending, l.isLockTableDefChanged())
			}
		}
		return false
	}

	notify.defChanged = l.isLockTableDefChanged()

	if l.isLockRow() {
		// notify first waiter, skip completed waiters
		l.waiters.notify(notify)
		return l.isEmpty()
	}

	// No holders, and is range lock, the all waiters need to be notified.
	// Because these waiters may be attempting to acquire a non-conflicting
	// row locks or range locks between the current range.
	l.waiters.notifyAll(notify)
	return true
}

func (l Lock) toRowLock() Lock {
	l.value |= flagLockRow
	return l
}

func (l Lock) toRangeStartLock() Lock {
	l.value |= flagLockRangeStart
	return l
}

func (l Lock) toRangeEndLock() Lock {
	l.value |= flagLockRangeEnd
	return l
}

func (l Lock) isLockRow() bool {
	return l.value&flagLockRow != 0
}

func (l Lock) isLockRangeEnd() bool {
	return l.value&flagLockRangeEnd != 0
}

func (l Lock) isLockRangeStart() bool {
	return l.value&flagLockRangeStart != 0
}

func (l Lock) isLockTableDefChanged() bool {
	return l.value&flagLockTableDefChanged != 0
}

func (l Lock) isShared() bool {
	return l.value&flagLockSharedMode != 0
}

// IsRangeLock return true if is range lock
func (l Lock) IsRangeLock() bool {
	return !l.isLockRow()
}

// GetLockMode returns lock mode
func (l Lock) GetLockMode() pb.LockMode {
	if l.value&flagLockExclusiveMode != 0 {
		return pb.LockMode_Exclusive
	}
	return pb.LockMode_Shared
}

// IterHolders iter lock holders, if holders is empty means the last holder is closed
// and the lock is waiting first waiter to get this lock.
func (l Lock) IterHolders(fn func(holder pb.WaitTxn) bool) {
	l.holders.iter(fn)
}

// IterHolders iter which txn is waiting for this lock
func (l Lock) IterWaiters(fn func(waiter pb.WaitTxn) bool) {
	l.waiters.iter(func(w *waiter) bool {
		return !fn(w.txn)
	})
}

// String implement Stringer
func (l Lock) String() string {
	g := "row"
	if !l.isLockRow() {
		g = "range-start"
		if l.isLockRangeEnd() {
			g = "range-end"
		}
	}
	// hold txn: mode-[row|range](waiters)
	var waiters bytes.Buffer
	l.waiters.iter(func(w *waiter) bool {
		waiters.WriteString(fmt.Sprintf("%s ", w))
		return true
	})
	return fmt.Sprintf("%s(%s): holder(%s), waiters(%s)",
		l.GetLockMode().String(),
		g,
		l.holders.String(),
		strings.TrimSpace(waiters.String()))
}

func newHolders() *holders {
	return &holders{}
}

func (h *holders) add(txn pb.WaitTxn) {
	if h.many == nil {
		if !h.hasOne || bytes.Equal(h.one.TxnID, txn.TxnID) {
			h.one, h.hasOne = txn, true
			return
		}
		h.many = map[string]pb.WaitTxn{util.UnsafeBytesToString(h.one.TxnID): h.one}
		h.one, h.hasOne = pb.WaitTxn{}, false
	}
	h.many[util.UnsafeBytesToString(txn.TxnID)] = txn
}

func (h *holders) iter(yield func(pb.WaitTxn) bool) {
	if h.hasOne {
		yield(h.one)
		return
	}
	for _, txn := range h.many {
		if !yield(txn) {
			return
		}
	}
}

func (h *holders) String() string {
	var buf bytes.Buffer
	for txn := range h.iter {
		buf.WriteString(fmt.Sprintf("%x ", txn.TxnID))
	}
	return strings.TrimSpace(buf.String())
}

func (h *holders) size() int {
	if h == nil {
		return 0
	}
	if h.hasOne {
		return 1
	}
	return len(h.many)
}

func (h *holders) contains(txnID []byte) bool {
	if h.hasOne {
		return bytes.Equal(h.one.TxnID, txnID)
	}
	_, ok := h.many[util.UnsafeBytesToString(txnID)]
	return ok
}

func (h *holders) remove(txnID []byte) {
	if h.hasOne {
		if bytes.Equal(h.one.TxnID, txnID) {
			h.clear()
		}
		return
	}
	delete(h.many, util.UnsafeBytesToString(txnID))
}

func (h *holders) replace(from []byte, to pb.WaitTxn) {
	if !h.contains(from) {
		panic("BUG: missing holder")
	}
	h.remove(from)
	h.add(to)
}

func (h *holders) clear() {
	*h = holders{}
}

func (h *holders) getTxnSlice() []pb.WaitTxn {
	values := make([]pb.WaitTxn, 0, h.size())
	for txn := range h.iter {
		values = append(values, txn)
	}
	return values
}
