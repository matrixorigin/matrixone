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
	require.Nil(t, events.ready.head, "timeout completion also queued a notification")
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
	events.checkOrphanC <- checkOrphan{key: []byte("pending")}

	events.close()
	require.Empty(t, events.checkOrphanC)

	events.mu.RLock()
	require.Empty(t, events.mu.blockedWaiters)
	events.mu.RUnlock()
	require.Equal(t, int32(1), w.refCount.Load())

	events.removeBlockedWaiter(w)
	require.Equal(t, int32(1), w.refCount.Load())
}

func TestWaiterEventsDeliverAdmittedContexts(t *testing.T) {
	for _, test := range []struct {
		name    string
		workers int
	}{
		{name: "worker", workers: 1},
		{name: "close", workers: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			events := newWaiterEvents(test.workers, nil, nil, time.Second, nil, getLogger(""))
			events.eventC = make(chan *lockContext, 1)
			closeEvents := sync.OnceFunc(events.close)
			handled := make(chan int, 4)
			timeout := time.NewTimer(5 * time.Second)
			defer timeout.Stop()
			dispatched := make(chan struct{})
			go func() {
				defer close(dispatched)
				for i := range 3 {
					c := &lockContext{
						txn: &activeTxn{RWMutex: &sync.RWMutex{}},
						lockFunc: func(_ *lockContext, _ bool) {
							handled <- i
						},
					}
					event{c: c, queue: events}.notified()
				}
				if test.workers == 0 {
					closeEvents()
				} else {
					events.start()
				}
			}()
			select {
			case <-dispatched:
			case <-timeout.C:
				t.Fatal("notification admission or close did not finish")
			}
			defer closeEvents()

			var received []int
			for range 3 {
				select {
				case i := <-handled:
					received = append(received, i)
				case <-timeout.C:
					t.Fatal("an admitted context was not handled")
				}
			}
			closeEvents()
			require.ElementsMatch(t, []int{0, 1, 2}, received)
			require.Empty(t, handled)
		})
	}
}

func TestWaiterEventsCloseFinishesOrphanCallbacks(t *testing.T) {
	events := newWaiterEvents(1, nil, nil, time.Second, nil, getLogger(""))
	events.start()
	completed := make(chan struct{})
	// A final notification from an exiting maintenance task remains admissible
	// until that task returns. Close must wait for its callback to complete.
	require.NoError(t, events.orphanStopper.RunTask(func(ctx context.Context) {
		<-ctx.Done()
		event{queue: events, c: &lockContext{
			txn: &activeTxn{RWMutex: &sync.RWMutex{}},
			lockFunc: func(_ *lockContext, _ bool) {
				close(completed)
			},
		}}.notified()
	}))
	events.close()
	select {
	case <-completed:
	default:
		t.Fatal("close returned before the final maintenance notification completed")
	}
}
