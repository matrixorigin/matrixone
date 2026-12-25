// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lockservice

import (
	"context"
	"sync"
	"testing"
	"time"

	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/stretchr/testify/require"
)

func TestWaiterEventsRemoveBlockedWaiter(t *testing.T) {
	w := newWaiter()
	w.txn = pb.WaitTxn{TxnID: []byte("waiter")}
	require.Equal(t, int32(1), w.ref("test", nil))

	events := &waiterEvents{}
	events.addToLazyCheckDeadlockC(w)
	require.Equal(t, int32(2), w.refCount.Load())

	events.removeBlockedWaiter(w)

	events.mu.RLock()
	require.Empty(t, events.mu.blockedWaiters)
	events.mu.RUnlock()
	require.Equal(t, int32(1), w.refCount.Load())
}

func TestWaiterEventsRemovalKeepsOrphanCursorOnFirstUnsentWaiter(t *testing.T) {
	events := &waiterEvents{}
	waiters := make([]*waiter, 3)
	for i := range waiters {
		w := newWaiter()
		w.txn = pb.WaitTxn{TxnID: []byte{byte(i + 1)}}
		require.Equal(t, int32(1), w.ref("test", nil))
		events.addToLazyCheckDeadlockC(w)
		waiters[i] = w
	}

	events.mu.Lock()
	events.mu.orphanCursor = 2
	events.mu.Unlock()
	events.removeBlockedWaiter(waiters[0])

	events.mu.RLock()
	require.Equal(t, 1, events.mu.orphanCursor)
	require.Equal(t, []*waiter{waiters[1], waiters[2]}, events.mu.blockedWaiters)
	events.mu.RUnlock()

	events.removeBlockedWaiter(waiters[2])
	events.mu.RLock()
	require.Zero(t, events.mu.orphanCursor)
	require.Equal(t, []*waiter{waiters[1]}, events.mu.blockedWaiters)
	events.mu.RUnlock()
}

func TestAdjustOrphanCursorAfterCompaction(t *testing.T) {
	tests := []struct {
		name                  string
		cursor, removed, size int
		want                  int
	}{
		{name: "prefix removal", cursor: 64, removed: 1, size: 99, want: 63},
		{name: "remove at cursor", cursor: 64, removed: 0, size: 99, want: 64},
		{name: "all scanned", cursor: 64, removed: 1, size: 63, want: 0},
		{name: "empty", cursor: 0, removed: 0, size: 0, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, adjustOrphanCursor(tt.cursor, tt.removed, tt.size))
		})
	}
}

func TestWaiterEventsTimeoutDoesNotSendToFullOwnEventChannel(t *testing.T) {
	logger := getLogger("")
	events := &waiterEvents{
		logger:       logger,
		eventC:       make(chan *lockContext, 1),
		checkOrphanC: make(chan checkOrphan, 1),
	}
	events.eventC <- &lockContext{} // make the consumer's own queue full

	// Use a raw waiter rather than the reuse pool: this test exercises check()
	// directly and must not return a pooled object outside RunReuseTests.
	w := newWaiter()
	w.txn = pb.WaitTxn{TxnID: []byte("waiter")}
	w.beforeSwapStatusAdjustFunc = func() {}
	require.Equal(t, int32(1), w.ref("test", logger))
	w.setStatus(blocking)
	w.startWait()
	w.waitAt.Store(time.Now().Add(-time.Second))
	w.lockWaitTimeout = time.Millisecond
	w.lockWaitTimeoutErr = ErrLockTimeout
	conflictKey := []byte{1}
	w.conflictKey.Store(&conflictKey)

	resultC := make(chan error, 1)
	c := &lockContext{
		txn: &activeTxn{RWMutex: &sync.RWMutex{}},
		w:   w,
		lockFunc: func(c *lockContext, _ bool) {
			resultC <- c.w.wait(context.Background(), logger).err
		},
	}
	w.event = event{c: c, queue: events}
	events.addToLazyCheckDeadlockC(w)

	checked := make(chan struct{})
	go func() {
		events.check(time.Hour)
		close(checked)
	}()
	select {
	case <-checked:
	case <-time.After(time.Second):
		t.Fatal("waiterEvents.check blocked sending to its own full event channel")
	}
	require.ErrorIs(t, <-resultC, ErrLockTimeout)
	require.Len(t, events.eventC, 1)
	require.Equal(t, int32(1), w.refCount.Load())
}

func TestWaiterEventsCloseDropsBlockedWaiters(t *testing.T) {
	logger := getLogger("")
	events := newWaiterEvents(0, nil, nil, time.Second, nil, logger)
	w := newWaiter()
	w.txn = pb.WaitTxn{TxnID: []byte("waiter")}
	require.Equal(t, int32(1), w.ref("test", logger))

	events.addToLazyCheckDeadlockC(w)
	require.Equal(t, int32(2), w.refCount.Load())

	events.close()

	events.mu.RLock()
	require.Empty(t, events.mu.blockedWaiters)
	events.mu.RUnlock()
	require.Equal(t, int32(1), w.refCount.Load())

	events.removeBlockedWaiter(w)
	require.Equal(t, int32(1), w.refCount.Load())
}

func TestWaiterEventsCloseDrainsAdmittedContextsWithoutWorkers(t *testing.T) {
	events := newWaiterEvents(0, nil, nil, time.Second, nil, getLogger(""))
	events.eventC = make(chan *lockContext, 1)
	handled := make(chan int, 3)
	notified := make(chan struct{})
	go func() {
		defer close(notified)
		for i := 0; i < cap(handled); i++ {
			events.enqueue(&lockContext{
				txn: &activeTxn{RWMutex: &sync.RWMutex{}},
				lockFunc: func(_ *lockContext, _ bool) {
					handled <- i
				},
			})
		}
	}()
	select {
	case <-notified:
	case <-time.After(time.Second):
		t.Fatal("notification blocked while the event channel was full")
	}

	events.close()
	require.Len(t, handled, 3)
	for i := 0; i < cap(handled); i++ {
		require.Equal(t, i, <-handled)
	}
}

func TestPromptDeadlockCheckBusyKeepsLazyRetry(t *testing.T) {
	logger := getLogger("")
	d := &detector{logger: logger, c: make(chan deadlockTxn, 1)}
	d.mu.activeCheckTxn = make(map[string]activeCheck)
	d.c <- deadlockTxn{}
	attempts := 0
	d.mu.preCheckFunc = func([]byte, pb.WaitTxn) error {
		attempts++
		return nil
	}
	events := newWaiterEvents(0, d, nil, time.Second, nil, logger)
	defer events.close()
	w := newWaiter()
	w.ref("test", logger)
	defer events.removeBlockedWaiter(w)
	w.txn = pb.WaitTxn{TxnID: []byte("waiting")}
	w.waitFor = [][]byte{[]byte("holder")}
	key := []byte("row")
	w.conflictKey.Store(&key)
	w.lt.Store(&localLockTable{})
	w.waitGeneration.Store(42)
	w.setStatus(blocking)
	w.startWait()
	events.addToLazyCheckDeadlockC(w)
	require.Eventually(t, func() bool {
		events.mu.Lock()
		defer events.mu.Unlock()
		return w.prompt.stage == promptInactive
	}, time.Second, time.Millisecond)
	require.Equal(t, 2, attempts)
	require.Empty(t, d.mu.activeCheckTxn)
	<-d.c
	events.check(0)
	require.Len(t, d.c, 1)
	check := <-d.c
	require.Equal(t, uint64(42), check.waitTxn.WaitGeneration)
	require.Equal(t, key, check.row)
	require.Equal(t, w.waitFor[0], check.holdTxnID)
}

// A wakeup can race the batch before the waiter leaves the registry.
// Previously checked waits must not be resubmitted by every new arrival.
func TestPromptDeadlockCheckSkipsCompletedAndOldWaits(t *testing.T) {
	d := &detector{}
	var checked []string
	d.mu.preCheckFunc = func(_ []byte, txn pb.WaitTxn) error {
		checked = append(checked, string(txn.TxnID))
		return ErrDeadlockDetectorClosed
	}
	events := &waiterEvents{detector: d}
	now := time.Now()
	for _, id := range []string{"old", "new", "completed", "young", "late"} {
		w := newWaiter()
		w.txn = pb.WaitTxn{TxnID: []byte(id)}
		w.waitFor = [][]byte{[]byte("holder")}
		if id != "old" {
			w.prompt.stage = promptInitial
		}
		w.waitAt.Store(now.Add(-time.Second))
		if id == "young" {
			w.waitAt.Store(now)
		}
		w.setStatus(blocking)
		if id == "completed" {
			w.setStatus(completed)
		}
		events.mu.blockedWaiters = append(events.mu.blockedWaiters, w)
	}
	require.True(t, events.checkNewWaitersLocked(now))
	require.Equal(t, []string{"new", "late"}, checked)
	require.True(t, events.checkNewWaitersLocked(now.Add(deadlockCheckBatchDelay)))
	require.Equal(t, []string{"new", "late", "young"}, checked)
	require.False(t, events.checkNewWaitersLocked(now.Add(time.Second)))
	require.Equal(t, []string{"new", "late", "young"}, checked)
}

func TestPromptCheckTracksOnlyItsOwnLockProgress(t *testing.T) {
	h := newHolders()
	grants := h.watchGrants()
	events := &waiterEvents{detector: &detector{}}
	var checks []string
	events.detector.mu.preCheckFunc = func(_ []byte, txn pb.WaitTxn) error {
		checks = append(checks, string(txn.TxnID))
		return ErrDeadlockDetectorClosed
	}
	now := time.Now()
	for _, name := range []string{"moving", "stalled"} {
		w := newWaiter()
		w.txn.TxnID = []byte(name)
		w.waitFor = [][]byte{[]byte("holder")}
		w.waitAt.Store(now)
		w.setStatus(blocking)
		w.prompt.stage = promptInitial
		if name == "moving" {
			w.prompt.grants = grants
		}
		events.mu.blockedWaiters = append(events.mu.blockedWaiters, w)
	}
	for age := deadlockCheckBatchDelay; age < maxProgressDelay; age += deadlockCheckBatchDelay {
		grants.Add(1)
		require.True(t, events.checkNewWaitersLocked(now.Add(age)))
		require.Equal(t, []string{"stalled"}, checks)
	}
	grants.Add(1)
	require.True(t, events.checkNewWaitersLocked(now.Add(maxProgressDelay)))
	require.Equal(t, []string{"stalled", "moving"}, checks)
	require.False(t, events.checkNewWaitersLocked(now.Add(time.Second)))
	h.clear()
	require.NotSame(t, grants, h.watchGrants())
}

func TestPromptRetryStartsAfterFailedTraversal(t *testing.T) {
	d := &detector{c: make(chan deadlockTxn, 1)}
	d.mu.activeCheckTxn = make(map[string]activeCheck)
	events := &waiterEvents{detector: d}
	w := newWaiter()
	w.txn.TxnID = []byte("waiter")
	w.waitFor = [][]byte{[]byte("holder")}
	w.prompt.stage = promptInitial
	key := []byte("key")
	w.conflictKey.Store(&key)
	w.lt.Store(&localLockTable{})
	events.advancePrompt(w, deadlockCheckBatchDelay, false)
	check := <-d.c
	events.advancePrompt(w, time.Second, false)
	require.Equal(t, promptInFlight, w.prompt.stage)
	delete(d.mu.activeCheckTxn, "waiter")
	check.finishCheck(true)
	events.advancePrompt(w, time.Second, false)
	require.Equal(t, promptRetry, w.prompt.stage)
	events.advancePrompt(w, time.Second+promptRetryDelay-time.Nanosecond, false)
	require.Empty(t, d.c)
	events.advancePrompt(w, time.Second+promptRetryDelay, false)
	require.Len(t, d.c, 1)
	require.Nil(t, (<-d.c).result)
	require.Equal(t, promptDone, w.prompt.stage)
}
