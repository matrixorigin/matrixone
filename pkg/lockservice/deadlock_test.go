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
	"context"
	"encoding/hex"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// check injects a synthetic graph edge without a local wait queue.
func (d *detector) check(holder []byte, txn pb.WaitTxn) error {
	return d.enqueue(holder, txn, nil, "", nil)
}

func TestCheckWithDeadlock(t *testing.T) {
	reuse.RunReuseTests(func() {
		txn1 := []byte("t1")
		txn2 := []byte("t2")
		txn3 := []byte("t3")
		txn4 := []byte("t4")

		// txn1 - txn2 - txn3 - txn1
		m := map[string][]pb.WaitTxn{
			string(txn1): {{TxnID: txn2}},
			string(txn2): {{TxnID: txn3}},
			string(txn3): {{TxnID: txn1}},
		}
		abortC := make(chan []byte, 1)
		defer close(abortC)

		d := newDeadlockDetector(
			runtime.DefaultRuntime().Logger(),
			func(_ context.Context, txn pb.WaitTxn, w *waiters) (bool, error) {
				for _, v := range m[string(txn.TxnID)] {
					if !w.add(v, "") {
						return false, nil
					}
				}
				return true, nil
			}, func(txn pb.WaitTxn, err error) {
				abortC <- txn.TxnID
			})
		defer d.close()

		// Every traversal of the same cycle must select the same victim.
		assert.NoError(t, d.check(txn4, pb.WaitTxn{TxnID: txn1}))
		victim := <-abortC
		d.txnClosed(victim)

		// txn2 - txn3 - txn1 - txn2
		assert.NoError(t, d.check(nil, pb.WaitTxn{TxnID: txn2}))
		assert.Equal(t, victim, <-abortC)
		d.txnClosed(victim)

		// txn3 - txn1 - txn2 - txn3
		assert.NoError(t, d.check(nil, pb.WaitTxn{TxnID: txn3}))
		assert.Equal(t, victim, <-abortC)
		d.txnClosed(victim)

		assert.NoError(t, d.check(nil, pb.WaitTxn{TxnID: txn4}))
		select {
		case <-abortC:
			assert.Fail(t, "can not found dead lock")
		case <-time.After(time.Millisecond * 100):
		}
	})
}

func TestCheckWithAcyclicBranchReconvergence(t *testing.T) {
	reuse.RunReuseTests(func() {
		root := []byte("root")
		seed := []byte("seed")
		victim := []byte("victim")
		middle := []byte("middle")
		depends := map[string][]pb.WaitTxn{
			string(seed): {
				{TxnID: victim},
				{TxnID: middle},
			},
			string(middle): {
				{TxnID: victim},
			},
		}
		fetchCount := make(map[string]int)

		d := newDeadlockDetector(
			runtime.DefaultRuntime().Logger(),
			func(_ context.Context, txn pb.WaitTxn, w *waiters) (bool, error) {
				fetchCount[string(txn.TxnID)]++
				for _, waiter := range depends[string(txn.TxnID)] {
					if !w.add(waiter, "") {
						return false, nil
					}
				}
				return true, nil
			},
			func(pb.WaitTxn, error) {},
		)
		defer d.close()

		w := &waiters{ignoreTxns: &d.ignoreTxns}
		w.reset(deadlockTxn{
			holdTxnID: root,
			waitTxn:   pb.WaitTxn{TxnID: seed},
		})

		hasDeadlock, deadlockTxn, err := d.checkDeadlock(context.Background(), w)
		require.NoError(t, err)
		require.False(t, hasDeadlock)
		require.Empty(t, deadlockTxn.TxnID)
		require.Equal(t, 1, fetchCount[string(victim)])
	})
}

func TestCheckWithCrossBranchDeadlock(t *testing.T) {
	reuse.RunReuseTests(func() {
		root := []byte("root")
		seed := []byte("seed")
		a := []byte("a")
		b := []byte("b")
		x := []byte("x")
		y := []byte("y")
		depends := map[string][]pb.WaitTxn{
			string(seed): {{TxnID: a}, {TxnID: b}},
			string(a):    {{TxnID: x}},
			string(b):    {{TxnID: y}},
			string(x):    {{TxnID: b}},
			string(y):    {{TxnID: x, WaiterAddress: "closing-service"}},
		}
		fetchCount := make(map[string]int)

		d := newDeadlockDetector(
			runtime.DefaultRuntime().Logger(),
			func(_ context.Context, txn pb.WaitTxn, w *waiters) (bool, error) {
				fetchCount[string(txn.TxnID)]++
				for _, waiter := range depends[string(txn.TxnID)] {
					if !w.add(waiter, waiter.WaiterAddress) {
						return false, nil
					}
				}
				return true, nil
			},
			func(pb.WaitTxn, error) {},
		)
		defer d.close()

		w := &waiters{ignoreTxns: &d.ignoreTxns}
		w.reset(deadlockTxn{
			holdTxnID: root,
			waitTxn:   pb.WaitTxn{TxnID: seed},
		})

		hasDeadlock, deadlockTxn, err := d.checkDeadlock(context.Background(), w)
		require.NoError(t, err)
		require.True(t, hasDeadlock)
		require.Equal(t, x, deadlockTxn.TxnID)
		require.Equal(t, "closing-service", deadlockTxn.WaiterAddress)
		require.Equal(t, "78 <= 62 <= 79 <= 78", printPathFromRoot(w.deadlockNode()))
		require.Equal(t, 1, fetchCount[string(seed)])
		require.Equal(t, 1, fetchCount[string(a)])
		require.Equal(t, 1, fetchCount[string(b)])
		require.Equal(t, 1, fetchCount[string(x)])
		require.Equal(t, 1, fetchCount[string(y)])
	})
}

func TestDeadlockDetectorCloseCancelsCheck(t *testing.T) {
	started := make(chan struct{}, 1)
	aborted := make(chan struct{}, 1)
	d := newDeadlockDetector(
		runtime.DefaultRuntime().Logger(),
		func(ctx context.Context, _ pb.WaitTxn, _ *waiters) (bool, error) {
			select {
			case started <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return false, ctx.Err()
		},
		func(pb.WaitTxn, error) { aborted <- struct{}{} },
	)
	require.NoError(t, d.check([]byte("holder"), pb.WaitTxn{TxnID: []byte("waiter")}))
	<-started
	d.close()
	select {
	case <-aborted:
		t.Fatal("deadlock abort callback ran after detector cancellation")
	default:
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	require.Empty(t, d.mu.activeCheckTxn)
}

func TestCheckWithDeadlockWith2Txn(t *testing.T) {
	reuse.RunReuseTests(func() {
		txn1 := []byte("t1")
		txn2 := []byte("t2")
		txn3 := []byte("t3")

		// txn1 - txn2 - txn1
		depends := map[string][]pb.WaitTxn{
			string(txn1): {{TxnID: txn2}},
			string(txn2): {{TxnID: txn1}},
		}
		abortC := make(chan []byte, 1)
		defer close(abortC)

		d := newDeadlockDetector(
			runtime.DefaultRuntime().Logger(),
			func(_ context.Context, txn pb.WaitTxn, w *waiters) (bool, error) {
				for _, v := range depends[string(txn.TxnID)] {
					if !w.add(v, "") {
						return false, nil
					}
				}
				return true, nil
			}, func(txn pb.WaitTxn, err error) {
				abortC <- txn.TxnID
			})
		defer d.close()

		// Both traversals of the cycle must select the same victim.
		assert.NoError(t, d.check(txn2, pb.WaitTxn{TxnID: txn1}))
		victim := <-abortC
		d.txnClosed(victim)

		assert.NoError(t, d.check(nil, pb.WaitTxn{TxnID: txn2}))
		assert.Equal(t, victim, <-abortC)
		d.txnClosed(victim)

		assert.NoError(t, d.check(nil, pb.WaitTxn{TxnID: txn3}))
		select {
		case <-abortC:
			assert.Fail(t, "can not found dead lock")
		case <-time.After(time.Millisecond * 100):
		}
	})
}

func TestConcurrentChecksSelectOneVictimPerCycle(t *testing.T) {
	reuse.RunReuseTests(func() {
		txn1 := []byte("t1")
		txn2 := []byte("t2")
		depends := map[string][]pb.WaitTxn{
			string(txn1): {{TxnID: txn2}},
			string(txn2): {{TxnID: txn1}},
		}

		cycleFound := make(chan struct{}, 2)
		release := make(chan struct{})
		abortC := make(chan pb.WaitTxn, 2)

		d := newDeadlockDetector(
			runtime.DefaultRuntime().Logger(),
			func(_ context.Context, txn pb.WaitTxn, w *waiters) (bool, error) {
				for _, waiter := range depends[string(txn.TxnID)] {
					if !w.add(waiter, "") {
						// Hold both detector workers after they have independently
						// found the same cycle, but before either can abort a txn.
						cycleFound <- struct{}{}
						<-release
						return false, nil
					}
				}
				return true, nil
			},
			func(txn pb.WaitTxn, _ error) {
				abortC <- txn
			},
		)
		defer d.close()
		// Unblock the workers before close waits for them on a failed assertion.
		released := false
		defer func() {
			if !released {
				close(release)
			}
		}()

		require.NoError(t, d.check(txn2, pb.WaitTxn{TxnID: txn1}))
		require.NoError(t, d.check(txn1, pb.WaitTxn{TxnID: txn2}))
		for range 2 {
			select {
			case <-cycleFound:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "detector workers did not both find the cycle")
			}
		}
		close(release)
		released = true

		require.Eventually(t, func() bool {
			d.mu.Lock()
			defer d.mu.Unlock()
			return len(d.mu.activeCheckTxn) == 0
		}, 5*time.Second, 10*time.Millisecond)
		require.Len(t, abortC, 2)
		victim1 := <-abortC
		victim2 := <-abortC
		require.Equal(t, victim1.TxnID, victim2.TxnID)
		require.Contains(t, []string{string(txn1), string(txn2)}, string(victim1.TxnID))
	})
}

func TestCheckBusyDoesNotLeaveTxnMarkedActive(t *testing.T) {
	reuse.RunReuseTests(func() {
		holdTxn := []byte("holder")
		waitTxn := pb.WaitTxn{TxnID: []byte("waiter")}

		d := &detector{
			logger: runtime.DefaultRuntime().Logger(),
			c:      make(chan deadlockTxn, 1),
		}
		d.mu.activeCheckTxn = make(map[string]activeCheck, 1)
		d.c <- deadlockTxn{}

		assert.ErrorIs(t, d.check(holdTxn, waitTxn), ErrDeadlockCheckBusy)
		_, ok := d.mu.activeCheckTxn[string(waitTxn.TxnID)]
		assert.False(t, ok)

		<-d.c
		assert.NoError(t, d.check(holdTxn, waitTxn))
		_, ok = d.mu.activeCheckTxn[string(waitTxn.TxnID)]
		assert.True(t, ok)
		assert.Len(t, d.c, 1)
	})
}

func TestOwnerLocalDeadlockPathUsesWaitEdges(t *testing.T) {
	reuse.RunReuseTests(func() {
		logger := runtime.DefaultRuntime().Logger()
		txn1 := pb.WaitTxn{TxnID: []byte("txn1"), CreatedOn: "cn1"}
		txn2 := pb.WaitTxn{TxnID: []byte("txn2"), CreatedOn: "cn1"}
		txn3 := pb.WaitTxn{TxnID: []byte("txn3"), CreatedOn: "cn1"}

		w1 := acquireWaiter(txn1, "owner-local-edge-test", logger)
		defer w1.close("owner-local-edge-test", logger)
		w1.setStatus(blocking)
		w2 := acquireWaiter(txn2, "owner-local-edge-test", logger)
		defer w2.close("owner-local-edge-test", logger)
		w2.setStatus(blocking)

		graph := map[ownerLocalTxnKey][]ownerLocalWaitEdge{
			newOwnerLocalTxnKey(txn1): {{
				waiter:  w1,
				waitFor: []ownerLocalTxnKey{newOwnerLocalTxnKey(txn2)},
			}},
			newOwnerLocalTxnKey(txn2): {{
				waiter:  w2,
				waitFor: []ownerLocalTxnKey{newOwnerLocalTxnKey(txn3)},
			}},
		}

		path, found := findOwnerLocalDeadlockPath(
			graph,
			newOwnerLocalTxnKey(txn3),
			[]ownerLocalTxnKey{newOwnerLocalTxnKey(txn1)})
		assert.True(t, found)
		assert.Equal(t, []ownerLocalTxnKey{
			newOwnerLocalTxnKey(txn3),
			newOwnerLocalTxnKey(txn1),
			newOwnerLocalTxnKey(txn2),
			newOwnerLocalTxnKey(txn3),
		}, path)

		w2.setStatus(notified)
		_, found = findOwnerLocalDeadlockPath(
			graph,
			newOwnerLocalTxnKey(txn3),
			[]ownerLocalTxnKey{newOwnerLocalTxnKey(txn1)})
		assert.False(t, found)
	})
}

func TestPrintPathFromRoot(t *testing.T) {
	// Test case 1: nil node
	assert.Equal(t, "<nil>", printPathFromRoot(nil))

	// Test case 2: single node
	txnID1 := []byte("txn1")
	node1 := newLockNode(pb.WaitTxn{TxnID: txnID1})
	expected1 := hex.EncodeToString(txnID1)
	assert.Equal(t, expected1, printPathFromRoot(node1))

	// Test case 3: two nodes (parent and child)
	txnID2 := []byte("txn2")
	node2 := node1.addChild(pb.WaitTxn{TxnID: txnID2})
	expected2 := hex.EncodeToString(txnID1) + " <= " + hex.EncodeToString(txnID2)
	assert.Equal(t, expected2, printPathFromRoot(node2))

	// Test case 4: three nodes (grandparent, parent, and child)
	txnID3 := []byte("txn3")
	node3 := node2.addChild(pb.WaitTxn{TxnID: txnID3})
	expected3 := hex.EncodeToString(txnID1) + " <= " + hex.EncodeToString(txnID2) + " <= " + hex.EncodeToString(txnID3)
	assert.Equal(t, expected3, printPathFromRoot(node3))

	// Test case 5: complex path with multiple branches
	// Create a tree like:
	//     root
	//    /    \
	//   A      B
	//  / \    /
	// C   D  E
	root := newLockNode(pb.WaitTxn{TxnID: []byte("root")})
	nodeA := root.addChild(pb.WaitTxn{TxnID: []byte("A")})
	nodeB := root.addChild(pb.WaitTxn{TxnID: []byte("B")})
	nodeC := nodeA.addChild(pb.WaitTxn{TxnID: []byte("C")})
	nodeD := nodeA.addChild(pb.WaitTxn{TxnID: []byte("D")})
	nodeE := nodeB.addChild(pb.WaitTxn{TxnID: []byte("E")})

	// Test path from root to node C
	expectedC := "726f6f74 <= 41 <= 43" // hex encoded "root <= A <= C"
	assert.Equal(t, expectedC, printPathFromRoot(nodeC))

	// Test path from root to node D
	expectedD := "726f6f74 <= 41 <= 44" // hex encoded "root <= A <= D"
	assert.Equal(t, expectedD, printPathFromRoot(nodeD))

	// Test path from root to node E
	expectedE := "726f6f74 <= 42 <= 45" // hex encoded "root <= B <= E"
	assert.Equal(t, expectedE, printPathFromRoot(nodeE))
}

func TestCheckWithComplexDeadlock(t *testing.T) {
	reuse.RunReuseTests(func() {
		// Create a more complex transaction dependency chain
		// T11 - T1 - T2 - T3 - T4 - T5 - T6 - T7 - T8 - T9 - T10 - T1 (deadlock)
		txn1 := []byte("t1")
		txn2 := []byte("t2")
		txn3 := []byte("t3")
		txn4 := []byte("t4")
		txn5 := []byte("t5")
		txn6 := []byte("t6")
		txn7 := []byte("t7")
		txn8 := []byte("t8")
		txn9 := []byte("t9")
		txn10 := []byte("t10")
		txn11 := []byte("t11")

		// Define the dependency map
		depends := map[string][]pb.WaitTxn{
			string(txn1):  {{TxnID: txn2}},
			string(txn2):  {{TxnID: txn3}},
			string(txn3):  {{TxnID: txn4}},
			string(txn4):  {{TxnID: txn5}},
			string(txn5):  {{TxnID: txn6}},
			string(txn6):  {{TxnID: txn7}},
			string(txn7):  {{TxnID: txn8}},
			string(txn8):  {{TxnID: txn9}},
			string(txn9):  {{TxnID: txn10}},
			string(txn10): {{TxnID: txn1}},
			string(txn11): {{TxnID: txn1}},
		}

		// Channel to receive aborted transactions
		abortC := make(chan []byte, 1)
		defer close(abortC)

		// Create the deadlock detector
		d := newDeadlockDetector(
			runtime.DefaultRuntime().Logger(),
			func(_ context.Context, txn pb.WaitTxn, w *waiters) (bool, error) {
				for _, v := range depends[string(txn.TxnID)] {
					if !w.add(v, "") {
						return false, nil
					}
				}
				return true, nil
			}, func(txn pb.WaitTxn, err error) {
				abortC <- txn.TxnID
			})
		defer d.close()

		// Every entry point into the cycle must select the same victim.
		assert.NoError(t, d.check([]byte("txn0"), pb.WaitTxn{TxnID: txn1}))
		victim := <-abortC
		d.txnClosed(victim)

		assert.NoError(t, d.check([]byte("txn0"), pb.WaitTxn{TxnID: txn5}))
		assert.Equal(t, victim, <-abortC)
		d.txnClosed(victim)

		assert.NoError(t, d.check([]byte("txn0"), pb.WaitTxn{TxnID: txn10}))
		assert.Equal(t, victim, <-abortC)
		d.txnClosed(victim)

		// txn11 is only an entry path and must not affect victim selection.
		assert.NoError(t, d.check([]byte("txn0"), pb.WaitTxn{TxnID: txn11}))
		assert.Equal(t, victim, <-abortC)
		d.txnClosed(victim)

		// Test case 5: Break the cycle by removing txn10's dependency on txn1
		depends[string(txn10)] = []pb.WaitTxn{} // Remove the dependency that creates the cycle

		// Now starting with txn1 should not detect a deadlock
		assert.NoError(t, d.check(nil, pb.WaitTxn{TxnID: txn1}))
		select {
		case <-abortC:
			assert.Fail(t, "should not detect deadlock after breaking the cycle")
		case <-time.After(time.Millisecond * 100):
			// Expected: no deadlock detected
		}
	})
}

func TestCheckDeadlock(t *testing.T) {
	reuse.RunReuseTests(func() {
		txn1 := []byte("t1")
		txn2 := []byte("t2")
		txn3 := []byte("t3")
		txn4 := []byte("t4")
		txn5 := []byte("t5")
		txn6 := []byte("t6")
		txn7 := []byte("t7")
		txn8 := []byte("t8")
		txn9 := []byte("t9")
		txn10 := []byte("t10")

		// Define the dependency map
		// T1 - T2 - T3 - T4 - T5 - T6 - T7 - T8 - T9 - T10 - T2 (deadlock)
		depends := map[string][]pb.WaitTxn{
			string(txn1):  {{TxnID: txn2}},
			string(txn2):  {{TxnID: txn3}},
			string(txn3):  {{TxnID: txn4}},
			string(txn4):  {{TxnID: txn5}},
			string(txn5):  {{TxnID: txn6}},
			string(txn6):  {{TxnID: txn7}},
			string(txn7):  {{TxnID: txn8}},
			string(txn8):  {{TxnID: txn9}},
			string(txn9):  {{TxnID: txn10}},
			string(txn10): {{TxnID: txn2}},
		}

		// Channel to receive aborted transactions
		abortC := make(chan []byte, 1)
		defer close(abortC)

		// Create the deadlock detector
		d := newDeadlockDetector(
			runtime.DefaultRuntime().Logger(),
			func(_ context.Context, txn pb.WaitTxn, w *waiters) (bool, error) {
				for _, v := range depends[string(txn.TxnID)] {
					if !w.add(v, "") {
						return false, nil
					}
				}
				return true, nil
			}, func(txn pb.WaitTxn, err error) {
				abortC <- txn.TxnID
			})
		defer d.close()

		// txn1 leads into, but is not part of, the txn2..txn10 cycle.
		assert.NoError(t, d.check([]byte("txn0"), pb.WaitTxn{TxnID: txn1}))
		victim := <-abortC
		assert.Contains(t, []string{
			string(txn2), string(txn3), string(txn4), string(txn5), string(txn6),
			string(txn7), string(txn8), string(txn9), string(txn10),
		}, string(victim))
		d.txnClosed(victim)
	})
}

func TestDeadlockSeedTracksExactWaitAndHolder(t *testing.T) {
	table := &localLockTable{}
	table.mu.store = newBtreeBasedStorage()
	row := []byte("b")
	holder := pb.WaitTxn{TxnID: []byte("holder")}
	w := newWaiter()
	w.txn = pb.WaitTxn{TxnID: []byte("waiting")}
	w.conflictKey.Store(&row)
	w.setStatus(blocking)
	q := &sliceBasedWaiterQueue{beginChangeIdx: -1, waiters: []*waiter{w}}
	lock := Lock{holders: newHolders(), waiters: q, value: flagLockRow}
	lock.holders.add(holder)
	table.mu.store.Add(row, lock)
	seed := deadlockTxn{holdTxnID: holder.TxnID, waitTxn: w.txn, table: table, waitKey: &row, row: row}
	require.True(t, seed.stillWaiting())

	lock.holders.remove(holder.TxnID)
	require.False(t, seed.stillWaiting(), "the original holder released its share")
	lock.holders.add(holder)
	table.mu.store.Delete(row)
	table.mu.store.Add([]byte("a"), lock.toRangeStartLock())
	table.mu.store.Add([]byte("c"), lock.toRangeEndLock())
	require.True(t, seed.stillWaiting(), "a merge moves the live queue without requeueing the waiter")
	w.setStatus(notified)
	require.False(t, seed.stillWaiting())
	w.setStatus(completed)
	require.False(t, seed.stillWaiting())
	again := row
	w.conflictKey.Store(&again)
	w.setStatus(blocking)
	require.False(t, seed.stillWaiting(), "same transaction, same row, different wait")
	seed.waitKey = &again
	require.True(t, seed.stillWaiting())
	q.waiters = nil
	require.False(t, seed.stillWaiting(), "no longer queued")
}

func TestDeadlockCycleRechecksCachedEdges(t *testing.T) {
	// The prefix is outside A -> B -> C -> A. C -> A was just fetched.
	a := pb.WaitTxn{TxnID: []byte("a"), WaitGeneration: 11}
	b := pb.WaitTxn{TxnID: []byte("b"), WaiterAddress: "owner-b", WaitGeneration: 12}
	c := pb.WaitTxn{TxnID: []byte("c"), WaiterAddress: "owner-c", WaitGeneration: 13}
	closing := newLockNode(a).addChild(b).addChild(c).addChild(a)
	seed := deadlockTxn{holdTxnID: []byte("prefix"), waitTxn: a}
	for _, tc := range []struct {
		name                   string
		address                string
		err                    error
		want                   bool
		holders                []string
		intermediateGeneration uint64
		closingGeneration      uint64
	}{
		{"live", b.WaiterAddress, nil, true, []string{"b", "a", "c"}, b.WaitGeneration, a.WaitGeneration},
		{"moved", "other-owner", nil, false, []string{"b", "a"}, b.WaitGeneration, a.WaitGeneration},
		{"new intermediate wait", b.WaiterAddress, nil, false, []string{"b", "a"}, b.WaitGeneration + 1, a.WaitGeneration},
		{"new closing wait", b.WaiterAddress, nil, false, []string{"b", "a", "c"}, b.WaitGeneration, a.WaitGeneration + 1},
		{"fetch failed", b.WaiterAddress, context.DeadlineExceeded, false, []string{"b", "a"}, b.WaitGeneration, a.WaitGeneration},
	} {
		t.Run(tc.name, func(t *testing.T) {
			closing.txn.WaitGeneration = tc.closingGeneration
			var holders []string
			d := detector{logger: runtime.DefaultRuntime().Logger()}
			d.waitTxnsFetchFunc = func(_ context.Context, holder pb.WaitTxn, w *waiters) (bool, error) {
				holders = append(holders, string(holder.TxnID))
				switch string(holder.TxnID) {
				case "b":
					return w.add(c, c.WaiterAddress), nil
				case "a":
					if tc.err != nil {
						return false, tc.err
					}
					require.True(t, w.add(c, c.WaiterAddress))
					targetB := b
					targetB.WaitGeneration = tc.intermediateGeneration
					return w.add(targetB, tc.address), nil
				case "c":
					return w.add(a, a.WaiterAddress), nil
				default:
					return true, nil
				}
			}
			require.Equal(t, tc.want, d.cycleStillWaiting(t.Context(), seed, closing))
			require.Equal(t, tc.holders, holders)
		})
	}
}

func TestWaitGenerationRoundTrip(t *testing.T) {
	want := pb.WaitTxn{TxnID: []byte("txn"), CreatedOn: "cn", WaiterAddress: "lock-cn", WaitGeneration: 42}
	data, err := want.Marshal()
	require.NoError(t, err)
	var got pb.WaitTxn
	require.NoError(t, got.Unmarshal(data))
	require.Equal(t, want, got)
}

func TestDeadlockCheckCoalescesWaitGenerations(t *testing.T) {
	d := &detector{c: make(chan deadlockTxn, 1)}
	d.mu.activeCheckTxn = make(map[string]activeCheck)
	txn := pb.WaitTxn{TxnID: []byte("waiter")}
	for _, generation := range []uint64{1, 1, 2, 4, 3, 4} {
		txn.WaitGeneration = generation
		require.NoError(t, d.check([]byte{byte(generation)}, txn))
	}
	require.Len(t, d.c, 1)
	require.Equal(t, uint64(1), (<-d.c).waitTxn.WaitGeneration)
	pending := d.mu.activeCheckTxn["waiter"].pending
	require.NotNil(t, pending)
	require.Equal(t, uint64(4), pending.waitTxn.WaitGeneration)
	require.Equal(t, []byte{4}, pending.holdTxnID)
}
