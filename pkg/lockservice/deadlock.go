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
	"context"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"go.uber.org/zap"
)

var (
	maxWaitingCheckCount         = 10240
	deadlockCheckTaskCount       = 4
	fetchWhoWaitingListTaskCount = 4
)

// Keep one queued/running traversal per transaction. A waiter can move
// to another row while that traversal is reading the old graph.
type activeCheck struct {
	latest  uint64
	pending *deadlockTxn
}

type detector struct {
	logger            *log.MOLogger
	c                 chan deadlockTxn
	waitTxnsFetchFunc func(context.Context, pb.WaitTxn, *waiters) (bool, error)
	waitTxnAbortFunc  func(pb.WaitTxn, error)
	edgeService       waitEdgeReader
	terminal          atomic.Pointer[terminalWait]
	ignoreTxns        sync.Map // txnID -> any
	stopper           *stopper.Stopper
	mu                struct {
		sync.Mutex
		closed         bool
		earlyActive    bool
		activeCheckTxn map[string]activeCheck
		preCheckFunc   func(holdTxnID []byte, txn pb.WaitTxn) error
	}
}

// newDeadlockDetector create a deadlock detector, waitTxnsFetchFun is used to get the waiting txns
// for the given txn. Then the detector will recursively check all txns's waiting txns until deadlock
// is found. When a deadlock is found, waitTxnAbortFunc is used to notify the external abort to drop a
// txn.
func newDeadlockDetector(
	logger *log.MOLogger,
	waitTxnsFetchFunc func(context.Context, pb.WaitTxn, *waiters) (bool, error),
	waitTxnAbortFunc func(pb.WaitTxn, error),
) *detector {
	d := &detector{
		logger:            logger,
		c:                 make(chan deadlockTxn, maxWaitingCheckCount),
		waitTxnsFetchFunc: waitTxnsFetchFunc,
		waitTxnAbortFunc:  waitTxnAbortFunc,
		stopper: stopper.NewStopper("deadlock-detector",
			stopper.WithLogger(logger.RawLogger())),
	}
	d.mu.activeCheckTxn = make(map[string]activeCheck, maxWaitingCheckCount)
	for i := 0; i < deadlockCheckTaskCount; i++ {
		err := d.stopper.RunTask(d.doCheck)
		if err != nil {
			panic("impossible")
		}
	}
	return d
}

func (d *detector) close() {
	d.mu.Lock()
	d.mu.closed = true
	d.mu.Unlock()
	d.stopper.Stop()
	d.mu.Lock()
	clear(d.mu.activeCheckTxn)
	d.terminal.Store(nil)
	d.mu.earlyActive = false
	d.mu.Unlock()
	close(d.c)
}

// Only the service applying the abort is guaranteed to see txnClosed.
// Serialize both operations under the live transaction's lock.
// Concurrent confirmations (including other CNs) may pick the same victim.
// Claim it only where the abort is applied, never before a remote RPC.
func (d *detector) claimAbort(txnID []byte) bool {
	_, loaded := d.ignoreTxns.LoadOrStore(string(txnID), struct{}{})
	return !loaded
}

func (d *detector) txnClosed(txnID []byte) {
	v := util.UnsafeBytesToString(txnID)
	d.ignoreTxns.Delete(v)
}

func (d *detector) enqueue(holdTxnID []byte, txn pb.WaitTxn, seed *waiter, origin string, result *atomic.Uint32) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.mu.closed {
		v2.TxnDeadlockDetectorEnqueueCounter.WithLabelValues("closed").Inc()
		v2.TxnDeadlockDetectorQueueDepthGauge.Set(float64(len(d.c)))
		return ErrDeadlockDetectorClosed
	}

	if d.mu.preCheckFunc != nil {
		if err := d.mu.preCheckFunc(holdTxnID, txn); err != nil {
			return err
		}
	}

	key := util.UnsafeBytesToString(txn.TxnID)
	state, active := d.mu.activeCheckTxn[key]
	if active && txn.WaitGeneration <= state.latest {
		v2.TxnDeadlockDetectorEnqueueCounter.WithLabelValues("dedup_skipped").Inc()
		v2.TxnDeadlockDetectorQueueDepthGauge.Set(float64(len(d.c)))
		return nil
	}

	check := deadlockTxn{holdTxnID: holdTxnID, waitTxn: txn, holderOrigin: origin}
	if seed != nil {
		check.table = seed.lt.Load()
		check.waitKey = seed.conflictKey.Load()
		if check.table == nil || check.waitKey == nil {
			return nil
		}
		// The detector may outlive the caller's row buffer. Copy only after
		// deduplication and never retain the pooled waiter itself.
		check.row = bytes.Clone(*check.waitKey)
		if result != nil {
			// Only this completion word outlives the registration, never the waiter.
			check.result = result
			result.Store(checkRunning)
		}
	}
	if active {
		// Coalesce requeues into one follow-up with the latest wait seed.
		if state.pending != nil {
			state.pending.finishCheck(false)
		}
		pending := check
		d.mu.activeCheckTxn[key] = activeCheck{latest: txn.WaitGeneration, pending: &pending}
		return nil
	}
	return d.queueLocked(key, check)
}

func (d *detector) queueLocked(key string, check deadlockTxn) error {
	select {
	case d.c <- check:
		d.mu.activeCheckTxn[key] = activeCheck{latest: check.waitTxn.WaitGeneration}
		v2.TxnDeadlockDetectorEnqueueCounter.WithLabelValues("queued").Inc()
	default:
		check.finishCheck(true)
		v2.TxnDeadlockDetectorEnqueueCounter.WithLabelValues("busy").Inc()
		v2.TxnDeadlockDetectorQueueDepthGauge.Set(float64(len(d.c)))
		d.logger.Warn("deadlock_detector_enqueue_busy",
			zap.Int("queue-depth", len(d.c)),
			zap.Int("queue-capacity", cap(d.c)),
			zap.String("wait-txn", hex.EncodeToString(check.waitTxn.TxnID)),
			zap.String("hold-txn", hex.EncodeToString(check.holdTxnID)))
		return ErrDeadlockCheckBusy
	}
	v2.TxnDeadlockDetectorQueueDepthGauge.Set(float64(len(d.c)))
	return nil
}

// An early check must never coalesce with the scheduled check. A new
// dependency can appear while this check is already in flight.
func (d *detector) tryEarlyCheck(w *waiter, until time.Time, reverseGeneration uint64) {
	if d.edgeService == nil || !d.mu.TryLock() {
		return
	}
	defer d.mu.Unlock()
	if d.mu.closed || d.mu.earlyActive || len(d.mu.activeCheckTxn) != 0 {
		return
	}
	table, key := w.lt.Load(), w.conflictKey.Load()
	if table == nil || key == nil || w.holderOrigin == "" || len(w.waitFor) != 1 {
		return
	}
	check := deadlockTxn{holdTxnID: w.waitFor[0], holderOrigin: w.holderOrigin, waitTxn: w.waitTxn(),
		table: table, waitKey: key, row: bytes.Clone(*key), earlyUntil: until, reverseGeneration: reverseGeneration}
	select {
	case d.c <- check:
		d.mu.earlyActive = true
	default:
	}
}

func (d *detector) doCheck(ctx context.Context) {
	defer d.logger.InfoAction("dead lock checker")()

	w := &waiters{ignoreTxns: &d.ignoreTxns}
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case txn := <-d.c:
			v2.TxnDeadlockDetectorQueueDepthGauge.Set(float64(len(d.c)))
			cycle, retry, terminal := d.detect(ctx, w, txn)
			if cycle != nil {
				victim := canonicalDeadlockVictim(cycle)
				logDeadLockFound(d.logger, victim, printPathFromRoot(cycle))
				d.waitTxnAbortFunc(victim, ErrDeadLockDetected)
			}
			d.mu.Lock()
			if !txn.earlyUntil.IsZero() {
				d.mu.earlyActive = false
				if terminal != nil && !d.mu.closed && time.Now().Before(terminal.until) {
					d.terminal.Store(terminal)
				}
				d.mu.Unlock()
				continue
			}
			key := util.UnsafeBytesToString(txn.waitTxn.TxnID)
			pending := d.mu.activeCheckTxn[key].pending
			delete(d.mu.activeCheckTxn, key)
			txn.finishCheck(retry)
			if pending != nil && !d.mu.closed {
				// Rejoin at the tail for fairness. The periodic sweep retries on busy.
				_ = d.queueLocked(key, *pending)
			}
			d.mu.Unlock()
		}
	}
}

// setDeadlock trims the traversal prefix. Only a cycle closing on the
// original holder uses the queued seed. A departed reader in the prefix
// must not veto a cycle among the other holders.
func (d *detector) cycleStillWaiting(ctx context.Context, seed deadlockTxn, closing *lockNode) bool {
	usesSeed := bytes.Equal(closing.txn.TxnID, seed.holdTxnID)
	requireGeneration := seed.table != nil
	// Recheck every cached edge from its actual predecessor using the wait
	// generation, not merely whether each transaction is blocked somewhere.
	for child := closing.parent; child.parent != nil; child = child.parent {
		if usesSeed && child.parent.parent == nil {
			break
		}
		if requireGeneration && child.txn.WaitGeneration == 0 {
			return false // an older peer cannot prove this exact wait is still live
		}
		probe := &waiters{target: &child.txn}
		_, err := d.waitTxnsFetchFunc(ctx, child.parent.txn, probe)
		if err != nil {
			logCheckDeadLockFailed(d.logger, child.parent.txn, seed.waitTxn, err)
			return false
		}
		if !probe.matched {
			return false
		}
	}
	if usesSeed && !seed.stillWaiting() {
		return false
	}
	// The closing edge is the newest edge in the candidate cycle. Recheck it
	// last so an intermediate requeue cannot make an expired closing edge look
	// live merely because the same transaction now waits on another lock.
	if requireGeneration && closing.txn.WaitGeneration == 0 {
		return false
	}
	probe := &waiters{target: &closing.txn}
	_, err := d.waitTxnsFetchFunc(ctx, closing.parent.txn, probe)
	if err != nil {
		logCheckDeadLockFailed(d.logger, closing.parent.txn, seed.waitTxn, err)
		return false
	}
	if !probe.matched {
		return false
	}
	return true
}

func (d *detector) checkDeadlock(ctx context.Context, w *waiters) (bool, pb.WaitTxn, error) {
	for {
		if err := ctx.Err(); err != nil {
			return false, pb.WaitTxn{}, err
		}

		current := w.current()
		if !current.fetched {
			txn := current.txn
			added, err := d.waitTxnsFetchFunc(ctx, txn, w)
			if err != nil {
				logCheckDeadLockFailed(d.logger, txn, w.root.startTxn(), err)
				return false, pb.WaitTxn{}, err
			}
			current.fetched = true
			if !added {
				return d.deadlockFound(w)
			}
		}

		cycle, more := w.advance()
		if cycle {
			return d.deadlockFound(w)
		}
		if !more {
			return false, pb.WaitTxn{}, nil
		}
	}
}

func (d *detector) deadlockFound(w *waiters) (bool, pb.WaitTxn, error) {
	return true, canonicalDeadlockVictim(w.deadlockNode()), nil
}

// canonicalDeadlockVictim selects the same victim for every traversal of a
// cycle. Ranking a txn's full ID avoids always favoring one CN's ID prefix; the
// byte comparison makes the result deterministic even if two hashes collide.
func canonicalDeadlockVictim(node *lockNode) pb.WaitTxn {
	if node == nil {
		return pb.WaitTxn{}
	}

	victim := node.txn
	victimRank := deadlockVictimRank(victim.TxnID)
	for current := node.parent; current != nil; current = current.parent {
		// The closing node has the waiter address needed to route a remote
		// abort. Keep it when the duplicated txn ID closes the cycle.
		if bytes.Equal(current.txn.TxnID, victim.TxnID) {
			continue
		}

		rank := deadlockVictimRank(current.txn.TxnID)
		if rank > victimRank ||
			(rank == victimRank && bytes.Compare(current.txn.TxnID, victim.TxnID) > 0) {
			victim = current.txn
			victimRank = rank
		}
	}
	return victim
}

func deadlockVictimRank(txnID []byte) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(txnID)
	return h.Sum64()
}

type txnVisitState uint8

const (
	txnWhite txnVisitState = iota
	txnGray
	txnBlack
)

type waiters struct {
	target     *pb.WaitTxn // non-nil for a single-edge probe, without building a DFS tree
	matched    bool
	ignoreTxns *sync.Map
	root       *lockNode
	stack      []*lockNode
	states     map[string]txnVisitState
	deadlock   *lockNode
}

func (w *waiters) current() *lockNode {
	return w.stack[len(w.stack)-1]
}

func (w *waiters) state(txn pb.WaitTxn) txnVisitState {
	return w.states[util.UnsafeBytesToString(txn.TxnID)]
}

func (w *waiters) setState(txn pb.WaitTxn, state txnVisitState) {
	w.states[util.UnsafeBytesToString(txn.TxnID)] = state
}

func (w *waiters) String() string {
	return fmt.Sprintf("%p", w)
}

func (w *waiters) add(txn pb.WaitTxn, waiterAddress string) bool {
	if w.target != nil {
		w.matched = bytes.Equal(w.target.TxnID, txn.TxnID) &&
			w.target.WaiterAddress == waiterAddress &&
			w.target.WaitGeneration == txn.WaitGeneration
		return !w.matched
	}
	txn.WaiterAddress = waiterAddress
	state := w.state(txn)
	if state == txnGray {
		w.setDeadlock(w.current().addChild(txn))
		return false
	}
	if state == txnBlack {
		return true
	}

	v := util.UnsafeBytesToString(txn.TxnID)
	if _, ok := w.ignoreTxns.Load(v); ok {
		return true
	}

	w.current().addChild(txn)
	return true
}

// add only stages children on the current node until advance visits them.
// A retired holder invalidates that entire fetch, including a closing edge.
func (w *waiters) discardCurrentFetch() {
	if w.target != nil {
		w.matched = false
		return
	}
	w.current().children = nil
	w.deadlock = nil
}

func (w *waiters) reset(txn deadlockTxn) {
	w.root = newLockNode(pb.WaitTxn{TxnID: txn.holdTxnID})
	current := w.root.addChild(txn.waitTxn)
	w.root.fetched = true
	w.root.nextChild = len(w.root.children)
	w.stack = w.stack[:0]
	w.stack = append(w.stack, w.root, current)
	if w.states == nil {
		w.states = make(map[string]txnVisitState)
	} else {
		clear(w.states)
	}
	w.setState(w.root.txn, txnGray)
	w.setState(current.txn, txnGray)
	w.deadlock = nil
}

func (w *waiters) deadlockNode() *lockNode {
	return w.deadlock
}

func (w *waiters) setDeadlock(closing *lockNode) {
	for i, node := range w.stack {
		if !bytes.Equal(node.txn.TxnID, closing.txn.TxnID) {
			continue
		}

		cycle := newLockNode(node.txn)
		for _, node := range w.stack[i+1:] {
			cycle = cycle.addChild(node.txn)
		}
		w.deadlock = cycle.addChild(closing.txn)
		return
	}
	w.deadlock = closing
}

func (w *waiters) advance() (bool, bool) {
	for len(w.stack) > 0 {
		current := w.current()
		for current.nextChild < len(current.children) {
			child := current.children[current.nextChild]
			current.nextChild++
			switch w.state(child.txn) {
			case txnGray:
				w.setDeadlock(child)
				return true, false
			case txnBlack:
				continue
			default:
				w.setState(child.txn, txnGray)
				w.stack = append(w.stack, child)
				return false, true
			}
		}
		w.setState(current.txn, txnBlack)
		w.stack = w.stack[:len(w.stack)-1]
	}
	return false, false
}

type lockNode struct {
	txn       pb.WaitTxn
	children  []*lockNode
	parent    *lockNode
	fetched   bool
	nextChild int
}

func newLockNode(txn pb.WaitTxn) *lockNode {
	return &lockNode{
		txn:      txn,
		children: make([]*lockNode, 0),
	}
}

func (n *lockNode) addChild(txn pb.WaitTxn) *lockNode {
	child := newLockNode(txn)
	child.parent = n
	n.children = append(n.children, child)
	return child
}

func (n *lockNode) startTxn() pb.WaitTxn {
	if len(n.children) > 0 {
		return n.children[0].txn
	}
	return pb.WaitTxn{}
}

// printPathFromRoot prints the path from root to the given node
func printPathFromRoot(node *lockNode) string {
	if node == nil {
		return "<nil>"
	}

	// Build path from current node to root
	path := make([]*lockNode, 0)
	current := node
	for current != nil {
		path = append(path, current)
		current = current.parent
	}

	// Build string representation
	var buf bytes.Buffer
	for i := len(path) - 1; i >= 0; i-- {
		if i < len(path)-1 {
			buf.WriteString(" <= ")
		}
		buf.WriteString(hex.EncodeToString(path[i].txn.TxnID))
	}
	return buf.String()
}

const (
	checkComplete uint32 = iota // also covers a skipped or deduplicated seed
	checkRunning
	checkRetry
)

func (txn *deadlockTxn) finishCheck(retry bool) {
	if txn.result == nil {
		return
	}
	if retry {
		txn.result.Store(checkRetry)
	} else {
		txn.result.Store(checkComplete)
	}
}

type deadlockTxn struct {
	holderOrigin      string // empty for the periodic sweep and complex waits
	earlyUntil        time.Time
	reverseGeneration uint64 // nonzero only for a same-owner reciprocal check
	result            *atomic.Uint32
	holdTxnID         []byte
	waitTxn           pb.WaitTxn
	table             *localLockTable
	waitKey           *[]byte
	row               []byte
}

// The initial edge is not fetched by DFS. Revalidate it after traversal,
// before dispatching an abort, without holding the table lock across RPCs.
func (txn *deadlockTxn) stillWaiting() bool {
	if txn.table == nil {
		return true // synthetic detector graphs have no backing table
	}
	lt := txn.table
	lt.mu.RLock()
	defer lt.mu.RUnlock()
	if lt.mu.closed {
		return false
	}
	// A holder can merge this row into a wider range without waking its
	// waiters. The queue then lives on the covering range's end key.
	key, lock, ok := lt.mu.store.Seek(txn.row)
	if !ok || (!bytes.Equal(key, txn.row) && !lock.isLockRangeEnd()) ||
		!lock.holders.contains(txn.holdTxnID) {
		return false
	}
	found := false
	lock.waiters.iter(func(w *waiter) bool {
		// handleLockConflictLocked publishes a fresh key pointer on each
		// enqueue, even if the same waiter retries the same row.
		found = w.conflictKey.Load() == txn.waitKey && w.getStatus() == blocking
		return !found
	})
	return found
}
